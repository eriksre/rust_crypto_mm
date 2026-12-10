//! Korean spot venues on the Upbit `websocket/v1` wire format: Upbit and Bithumb (v1).
//!
//! Both are `SIGNAL_ONLY`: KRW rails need a Korean resident bank account, so they are public
//! reference feeds (KRW altcoin flow, kimchi basis) and never execution venues.
//!
//! Protocol notes (Squad 4 live capture 2026-12-09, `research/cex/raw/squad4/track1_krw_jpy.json`):
//! - One subscribe frame: `[{"ticket":..},{"type":"trade","codes":[..]},{"type":"orderbook",..}]`.
//!   Market codes are `QUOTE-BASE` (`KRW-BTC`); the canonical symbol is `BASE-QUOTE` (`BTC-KRW`),
//!   so a `BTC-KRW` registry entry subscribes `KRW-BTC` and a `BTC-USDT` entry subscribes Upbit's
//!   `USDT-BTC` market. Prices stay in the quote currency: KRW prices are never mixed into a USDT
//!   symbol.
//! - Frames arrive as binary WebSocket messages holding JSON; numbers are JSON numbers.
//! - `orderbook` is a full top-N snapshot on every push (never a delta): the first unit is the
//!   top of book, emitted as [`MarketEvent::Bbo`]. Upbit `timestamp` is epoch **ms**; Bithumb's
//!   orderbook `timestamp` is epoch **µs** (16 digits) on the same socket whose trades are ms, so
//!   timestamps are normalised by digit count and any other width is an error.
//! - `trade`: `ask_bid` is the aggressor (`ASK` = a sell hit the bid: live, Upbit KRW-BTC printed
//!   at the best bid with `ASK` and KRW-SOL at the best ask with `BID`). `trade_timestamp` is the
//!   match time (ms). `sequential_id` is unique but sparse, so it is the `trade_id` and
//!   `seq = 0` (hash dedup). The `SNAPSHOT` trade sent right after subscribing is the last print
//!   before the connection, up to hours old on a quiet market: history, so a `Control` frame.
//! - A text `PING` is answered with `{"status":"UP"}`; errors are `{"error":{"name","message"}}`.
//! - Upbit answers bursts of connects with HTTP 429 (`limit-by-ip`); the racer's reconnect
//!   backoff applies.

use std::time::Duration;

use mm_core::{
    EventTimings, MarketEvent, NormalizedEvent, Side, SymbolId, SymbolRegistry, VenueId,
    parse_fixed_e8,
};

use crate::adapter::{ParseOutcome, VenueAdapter};
use crate::venues::json_fast::{FastJsonErr, JsonCursor};

const UPBIT_WS: &str = "wss://api.upbit.com/websocket/v1";
/// Bithumb's Upbit-compatible v1 socket: 40.4 Hz live vs 17.7 Hz on the legacy
/// `pubwss.bithumb.com/pub/ws` (Squad 4), and the same wire format as Upbit.
const BITHUMB_WS: &str = "wss://ws-api.bithumb.com/websocket/v1";

/// Which Upbit-format venue an adapter speaks for.
#[derive(Debug, Clone, Copy)]
struct KrwVenue {
    id: VenueId,
    url: &'static str,
    /// Orderbook code suffix capping depth (`.5` verified on Upbit; Bithumb was captured
    /// without one).
    orderbook_suffix: &'static str,
}

const UPBIT: KrwVenue = KrwVenue {
    id: VenueId::UpbitSpot,
    url: UPBIT_WS,
    orderbook_suffix: ".5",
};

const BITHUMB: KrwVenue = KrwVenue {
    id: VenueId::BithumbSpot,
    url: BITHUMB_WS,
    orderbook_suffix: "",
};

/// Upbit KRW/USDT spot (`SIGNAL_ONLY`): `trade` + `orderbook` top of book.
#[derive(Debug, Clone, Copy, Default)]
pub struct UpbitSpotAdapter;

/// Bithumb KRW spot via the v1 socket (`SIGNAL_ONLY`): `trade` + `orderbook` top of book.
#[derive(Debug, Clone, Copy, Default)]
pub struct BithumbSpotAdapter;

/// Canonical `BASE-QUOTE` -> venue market code `QUOTE-BASE`; `None` for a malformed symbol.
fn market_code(canonical: &str) -> Option<String> {
    let (base, quote) = canonical.split_once('-')?;
    Some(format!(
        "{}-{}",
        quote.to_ascii_uppercase(),
        base.to_ascii_uppercase()
    ))
}

fn subscribe_frame(venue: KrwVenue, symbols: &[String]) -> Vec<String> {
    let codes: Vec<String> = symbols.iter().filter_map(|s| market_code(s)).collect();
    if codes.is_empty() {
        return Vec::new();
    }
    let trade_codes: Vec<String> = codes.iter().map(|c| format!("\"{c}\"")).collect();
    let book_codes: Vec<String> = codes
        .iter()
        .map(|c| format!("\"{c}{}\"", venue.orderbook_suffix))
        .collect();
    vec![format!(
        r#"[{{"ticket":"mm-ingest-{}"}},{{"type":"trade","codes":[{}]}},{{"type":"orderbook","codes":[{}]}}]"#,
        venue.id.as_str(),
        trade_codes.join(","),
        book_codes.join(",")
    )]
}

/// Venue market code (`KRW-BTC`) -> registered canonical symbol (`BTC-KRW`), without allocating.
fn resolve_code(registry: &SymbolRegistry, code: &str) -> Option<SymbolId> {
    let (quote, base) = code.split_once('-')?;
    let mut buf = [0u8; 64];
    let len = base.len() + 1 + quote.len();
    if base.is_empty() || quote.is_empty() || len > buf.len() {
        return None;
    }
    buf[..base.len()].copy_from_slice(base.as_bytes());
    buf[base.len()] = b'-';
    buf[base.len() + 1..len].copy_from_slice(quote.as_bytes());
    buf[..len].make_ascii_uppercase();
    registry.get(std::str::from_utf8(&buf[..len]).ok()?)
}

/// Epoch ms (13 digits) or µs (16 digits) -> ns; any other width is a unit change -> `None`.
#[inline]
fn ms_or_us_to_ns(ts: i64) -> Option<i64> {
    match ts {
        1_000_000_000_000..=9_999_999_999_999 => ts.checked_mul(1_000_000),
        1_000_000_000_000_000..=9_999_999_999_999_999 => ts.checked_mul(1_000),
        _ => None,
    }
}

/// Every field of one Upbit-format frame this adapter reads (raw bytes until validated).
#[derive(Default)]
struct RawFrame<'a> {
    msg_type: Option<&'a [u8]>,
    code: Option<&'a str>,
    timestamp: Option<i64>,
    trade_timestamp: Option<i64>,
    trade_price: Option<&'a [u8]>,
    trade_volume: Option<&'a [u8]>,
    ask_bid: Option<&'a [u8]>,
    sequential_id: Option<u64>,
    stream_type: Option<&'a [u8]>,
    /// First orderbook unit: `(ask_price, bid_price, ask_size, bid_size)`.
    top: Option<[Option<&'a [u8]>; 4]>,
    units: usize,
    status: Option<&'a [u8]>,
    error: Option<&'a [u8]>,
}

fn read_frame<'a>(bytes: &'a [u8]) -> Result<RawFrame<'a>, FastJsonErr> {
    let mut f = RawFrame::default();
    let mut cur = JsonCursor::new(bytes);
    cur.read_object(|k, c| {
        match k {
            b"type" => f.msg_type = Some(c.read_raw_str()?),
            b"code" => f.code = Some(c.read_str()?),
            b"timestamp" => f.timestamp = Some(c.read_i64()?),
            b"trade_timestamp" => f.trade_timestamp = Some(c.read_i64()?),
            b"trade_price" => f.trade_price = Some(c.read_num_or_str_bytes()?),
            b"trade_volume" => f.trade_volume = Some(c.read_num_or_str_bytes()?),
            b"ask_bid" => f.ask_bid = Some(c.read_raw_str()?),
            b"sequential_id" => f.sequential_id = Some(c.read_u64()?),
            b"stream_type" => f.stream_type = Some(c.read_raw_str()?),
            b"status" => f.status = Some(c.read_raw_str()?),
            b"error" => f.error = Some(c.read_raw_value()?),
            b"orderbook_units" => {
                let mut units = 0usize;
                let mut top: [Option<&[u8]>; 4] = [None; 4];
                c.read_array(|uc| {
                    if units > 0 {
                        units += 1;
                        return uc.skip_value();
                    }
                    units += 1;
                    uc.read_object(|uk, vc| {
                        let slot = match uk {
                            b"ask_price" => 0,
                            b"bid_price" => 1,
                            b"ask_size" => 2,
                            b"bid_size" => 3,
                            _ => return vc.skip_value(),
                        };
                        top[slot] = Some(vc.read_num_or_str_bytes()?);
                        Ok(())
                    })
                })?;
                f.units = units;
                f.top = Some(top);
            }
            _ => c.skip_value()?,
        }
        Ok(())
    })?;
    cur.expect_eof()?;
    Ok(f)
}

/// Raw field bytes for an error message (`<missing>` when absent).
fn lossy(b: Option<&[u8]>) -> String {
    b.map_or_else(
        || "<missing>".to_string(),
        |v| String::from_utf8_lossy(v).into_owned(),
    )
}

fn parse_krw_frame(
    venue: KrwVenue,
    bytes: &[u8],
    registry: &SymbolRegistry,
    mut timings: EventTimings,
    out: &mut Vec<NormalizedEvent>,
) -> ParseOutcome {
    let name = venue.id.as_str();
    let f = match read_frame(bytes) {
        Ok(f) => f,
        Err(FastJsonErr::NeedsFallback) => {
            return ParseOutcome::Error(format!(
                "{name} frame has an escaped string or nests deeper than expected"
            ));
        }
        Err(FastJsonErr::Syntax) => {
            return ParseOutcome::Error(format!("{name} frame is not valid JSON"));
        }
    };
    if let Some(err) = f.error {
        return ParseOutcome::Error(format!("{name} error: {}", String::from_utf8_lossy(err)));
    }
    if f.msg_type.is_none() {
        return match f.status {
            Some(b"UP") => ParseOutcome::Control,
            Some(other) => ParseOutcome::Error(format!(
                "{name} status '{}'",
                String::from_utf8_lossy(other)
            )),
            None => ParseOutcome::Error(format!("{name} frame has neither type nor status")),
        };
    }
    let Some(code) = f.code else {
        return ParseOutcome::Error(format!("{name} frame missing code"));
    };
    let Some(symbol) = resolve_code(registry, code) else {
        return ParseOutcome::Error(format!("unknown {name} market code '{code}'"));
    };

    match f.msg_type {
        Some(b"orderbook") => {
            let Some(ts_ns) = f.timestamp.and_then(ms_or_us_to_ns) else {
                return ParseOutcome::Error(format!(
                    "{name} orderbook {code} timestamp {:?} is not epoch ms or µs",
                    f.timestamp
                ));
            };
            let Some([ask_px_b, bid_px_b, ask_qty_b, bid_qty_b]) = f.top.filter(|_| f.units > 0)
            else {
                return ParseOutcome::Error(format!("{name} orderbook {code} has no units"));
            };
            let px = |b: Option<&[u8]>| b.and_then(parse_fixed_e8).filter(|&v| v > 0);
            let qty = |b: Option<&[u8]>| b.and_then(parse_fixed_e8).filter(|&v| v >= 0);
            let (Some(bid_px), Some(bid_qty), Some(ask_px), Some(ask_qty)) =
                (px(bid_px_b), qty(bid_qty_b), px(ask_px_b), qty(ask_qty_b))
            else {
                return ParseOutcome::Error(format!(
                    "invalid {name} orderbook {code} top bid={}@{} ask={}@{}",
                    lossy(bid_qty_b),
                    lossy(bid_px_b),
                    lossy(ask_qty_b),
                    lossy(ask_px_b)
                ));
            };
            if bid_px >= ask_px {
                return ParseOutcome::Error(format!(
                    "{name} orderbook {code} top is crossed (bid {bid_px} >= ask {ask_px})"
                ));
            }
            timings.exchange_ts_ns = ts_ns;
            out.push(NormalizedEvent {
                venue: venue.id,
                symbol,
                // A full snapshot per push with no sequence: dedup on (timestamp, payload).
                seq: 0,
                timings,
                payload: MarketEvent::Bbo {
                    bid_px,
                    bid_qty,
                    ask_px,
                    ask_qty,
                },
            });
            ParseOutcome::Events(1)
        }
        Some(b"trade") => {
            if f.stream_type == Some(b"SNAPSHOT") {
                // The last print before this connection: history, not a live trade.
                return ParseOutcome::Control;
            }
            let aggressor_side = match f.ask_bid {
                Some(b"BID") => Side::Bid,
                Some(b"ASK") => Side::Ask,
                other => {
                    return ParseOutcome::Error(format!(
                        "{name} trade {code} ask_bid {}",
                        lossy(other)
                    ));
                }
            };
            let (Some(price), Some(qty)) = (
                f.trade_price.and_then(parse_fixed_e8).filter(|&v| v > 0),
                f.trade_volume.and_then(parse_fixed_e8).filter(|&v| v > 0),
            ) else {
                return ParseOutcome::Error(format!(
                    "invalid {name} trade {code} price={} volume={}",
                    lossy(f.trade_price),
                    lossy(f.trade_volume)
                ));
            };
            let Some(ts_ns) = f.trade_timestamp.and_then(ms_or_us_to_ns) else {
                return ParseOutcome::Error(format!(
                    "{name} trade {code} trade_timestamp {:?} is not epoch ms or µs",
                    f.trade_timestamp
                ));
            };
            let Some(trade_id) = f.sequential_id.filter(|&id| id > 0) else {
                return ParseOutcome::Error(format!("{name} trade {code} missing sequential_id"));
            };
            timings.exchange_ts_ns = ts_ns;
            out.push(NormalizedEvent {
                venue: venue.id,
                symbol,
                seq: 0,
                timings,
                payload: MarketEvent::Trade {
                    price,
                    qty,
                    aggressor_side,
                    trade_id,
                },
            });
            ParseOutcome::Events(1)
        }
        other => ParseOutcome::Error(format!("unexpected {name} type {}", lossy(other))),
    }
}

macro_rules! krw_adapter {
    ($adapter:ty, $venue:expr) => {
        impl VenueAdapter for $adapter {
            fn venue_id(&self) -> VenueId {
                $venue.id
            }

            fn ws_urls(&self, _symbols: &[String]) -> Vec<String> {
                vec![$venue.url.to_string()]
            }

            fn subscribe_messages(&self, symbols: &[String]) -> Vec<String> {
                subscribe_frame($venue, symbols)
            }

            /// Idle sockets are closed after 120 s; a quiet market can go that long without a
            /// push.
            fn heartbeat_interval(&self) -> Option<Duration> {
                Some(Duration::from_secs(60))
            }

            fn ping_message(&self) -> Option<String> {
                Some("PING".to_string())
            }

            fn parse_frame(
                &self,
                bytes: &[u8],
                registry: &SymbolRegistry,
                timings: EventTimings,
                out: &mut Vec<NormalizedEvent>,
            ) -> ParseOutcome {
                parse_krw_frame($venue, bytes, registry, timings, out)
            }
        }
    };
}

krw_adapter!(UpbitSpotAdapter, UPBIT);
krw_adapter!(BithumbSpotAdapter, BITHUMB);

#[cfg(test)]
mod tests {
    use super::{market_code, ms_or_us_to_ns};

    #[test]
    fn market_codes_flip_base_and_quote() {
        assert_eq!(market_code("btc-krw").as_deref(), Some("KRW-BTC"));
        assert_eq!(market_code("BTC-USDT").as_deref(), Some("USDT-BTC"));
        assert_eq!(market_code("BTCKRW"), None);
    }

    #[test]
    fn timestamps_normalise_by_digit_count_only() {
        assert_eq!(
            ms_or_us_to_ns(1_796_826_425_363),
            Some(1_796_826_425_363_000_000)
        );
        assert_eq!(
            ms_or_us_to_ns(1_796_826_431_730_158),
            Some(1_796_826_431_730_158_000)
        );
        // Seconds (10 digits) or ns (19 digits) mean a unit change, never a guess.
        assert_eq!(ms_or_us_to_ns(1_796_826_425), None);
        assert_eq!(ms_or_us_to_ns(1_796_826_431_730_158_000), None);
        assert_eq!(ms_or_us_to_ns(0), None);
    }
}
