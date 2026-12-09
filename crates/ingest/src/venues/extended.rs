use mm_core::{
    EventTimings, MarketEvent, NormalizedEvent, Side, SymbolRegistry, VenueId, parse_fixed_e8,
};
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::adapter::{ParseOutcome, VenueAdapter};
use crate::venues::{canonical_base, resolve_usd_or_base_symbol};

const EXTENDED_STREAM_BASE: &str =
    "wss://api.starknet.extended.exchange/stream.extended.exchange/v1";

/// Per-connection `seq` of the historical trade replay every `publicTrades` socket receives
/// first on (re)connect.
const CONNECT_REPLAY_SEQ: u64 = 1;

/// Extended (ex-x10, Starknet) perpetuals adapter: `orderbooks/<BASE>-USD?depth=1` (BBO) +
/// `publicTrades/<BASE>-USD`.
///
/// Protocol notes (captured live 2026-12-09 UTC, see `docs/venue_ws_specs.md`):
/// - The stream is chosen by URL path; there is no subscribe message. Each symbol therefore needs
///   two URLs, and every URL becomes its own racing group of sockets.
/// - The ALB rejects upgrades without a `User-Agent` (HTTP 403); `crate::ws` always sends one.
/// - An unlisted market upgrades fine and then sends nothing (no error frame).
/// - `?depth=1` pushes a full one-level `SNAPSHOT` (`"d":"1"`) every ~10 ms. Top-level `ts` is
///   epoch **milliseconds**.
/// - Top-level `seq` is a **per-connection** counter starting at 1 (two sockets carried the same
///   `ts`/payload as `seq` 35 and `seq` 1), so it is never a dedup key. Every event emits
///   `seq = 0` and dedups on `(exchange_ts, payload)`, which matched exactly across sockets.
/// - Every `publicTrades` (re)connect first sends the last 50 trades as one frame with `seq` 1,
///   up to minutes old. That frame is a `Control`: emitting it would replay stale prints into
///   strategies and recordings and book minutes of fake "latency saved" when a second socket's
///   replay duplicates trades the first socket already delivered live.
/// - Trades: `S` is the **taker** side (401/410 live prints hit that side's touch; the rest swept
///   several levels). `T` is epoch ms. `i` is a snowflake-style id that jumps by about 2^22 per
///   millisecond, so it cannot serve as `seq` (every print would count as a sequence gap and
///   any reordering across sockets would fall outside the 64-entry window). It is kept as
///   `trade_id`, which the dedup hash includes, so same-millisecond prints with identical
///   price, size and side stay distinct.
/// - `tT = DELEVERAGE` (auto-deleveraging at the bankruptcy price, off the order book) is skipped
///   because it is not a market print; `TRADE` and `LIQUIDATION` are emitted.
/// - Server sends an RFC 6455 ping every 15 s and expects a pong within 10 s (handled by
///   `racer.rs`).
pub struct ExtendedAdapter;

#[derive(Deserialize)]
struct ExtendedEnvelope<'a> {
    /// `SNAPSHOT`/`DELTA` for order books; absent on `publicTrades`.
    #[serde(borrow, rename = "type")]
    msg_type: Option<&'a str>,
    #[serde(borrow)]
    data: &'a RawValue,
    /// Message generation time, epoch milliseconds. Required on order-book frames; trades carry
    /// their own match time `T`.
    ts: Option<i64>,
    /// Per-connection message counter (1 = first frame on this socket). Only used to recognise
    /// the connect-time trade replay; never copied into `NormalizedEvent::seq`.
    seq: Option<u64>,
}

#[derive(Deserialize)]
struct ExtendedLevel<'a> {
    #[serde(borrow)]
    p: &'a str,
    #[serde(borrow)]
    q: &'a str,
}

/// `?depth=1` order-book snapshot. The fixed one-element arrays reject an empty side or a
/// multi-level book instead of silently picking a level.
#[derive(Deserialize)]
struct ExtendedDepth1<'a> {
    #[serde(borrow)]
    m: &'a str,
    #[serde(borrow)]
    b: [ExtendedLevel<'a>; 1],
    #[serde(borrow)]
    a: [ExtendedLevel<'a>; 1],
    /// Book depth marker: `"1"` for `?depth=1`, `"f"` for the full book.
    #[serde(borrow)]
    d: &'a str,
}

#[derive(Deserialize)]
struct ExtendedTrade<'a> {
    i: u64,
    #[serde(borrow)]
    m: &'a str,
    /// Taker side: `BUY` or `SELL`.
    #[serde(borrow, rename = "S")]
    side: &'a str,
    /// `TRADE`, `LIQUIDATION`, or `DELEVERAGE`.
    #[serde(borrow, rename = "tT")]
    trade_type: &'a str,
    /// Match time, epoch milliseconds.
    #[serde(rename = "T")]
    trade_ts_ms: i64,
    #[serde(borrow)]
    p: &'a str,
    #[serde(borrow)]
    q: &'a str,
}

fn canonical_to_extended_market(sym: &str) -> String {
    format!("{}-USD", canonical_base(sym).to_ascii_uppercase())
}

/// Converts a 13-digit epoch-millisecond timestamp to nanoseconds. Any other magnitude means the
/// venue changed units, and a 13-digit value past `i64::MAX / 1e6` (year 2262) is malformed;
/// both surface as a parse error instead of panicking or wrapping negative.
#[inline]
fn epoch_ms_to_ns(ms: i64) -> Option<i64> {
    if (1_000_000_000_000..10_000_000_000_000).contains(&ms) {
        ms.checked_mul(1_000_000)
    } else {
        None
    }
}

impl ExtendedAdapter {
    fn parse_bbo(
        data: &RawValue,
        ts_ms: Option<i64>,
        registry: &SymbolRegistry,
        timings: EventTimings,
        out: &mut Vec<NormalizedEvent>,
    ) -> ParseOutcome {
        let book: ExtendedDepth1<'_> = match serde_json::from_str(data.get()) {
            Ok(v) => v,
            Err(err) => return ParseOutcome::Error(format!("extended depth-1 snapshot: {err}")),
        };
        if book.d != "1" {
            return ParseOutcome::Error(format!(
                "extended SNAPSHOT for {} has depth '{}', adapter only subscribes ?depth=1",
                book.m, book.d
            ));
        }
        let Some(symbol) = resolve_usd_or_base_symbol(registry, book.m) else {
            return ParseOutcome::Error(format!("unknown extended market '{}'", book.m));
        };
        let Some(ts_ms) = ts_ms else {
            return ParseOutcome::Error(format!("extended SNAPSHOT for {} missing ts", book.m));
        };
        let Some(exchange_ts_ns) = epoch_ms_to_ns(ts_ms) else {
            return ParseOutcome::Error(format!("extended ts {ts_ms} is not 13-digit epoch ms"));
        };
        let [bid] = &book.b;
        let [ask] = &book.a;
        let (Some(bid_px), Some(bid_qty), Some(ask_px), Some(ask_qty)) = (
            parse_fixed_e8(bid.p.as_bytes()),
            parse_fixed_e8(bid.q.as_bytes()),
            parse_fixed_e8(ask.p.as_bytes()),
            parse_fixed_e8(ask.q.as_bytes()),
        ) else {
            return ParseOutcome::Error(format!(
                "invalid extended BBO {} bid={}@{} ask={}@{}",
                book.m, bid.q, bid.p, ask.q, ask.p
            ));
        };
        if bid_px <= 0 || bid_qty <= 0 || ask_px <= 0 || ask_qty <= 0 {
            return ParseOutcome::Error(format!(
                "non-positive extended BBO {} bid={}@{} ask={}@{}",
                book.m, bid.q, bid.p, ask.q, ask.p
            ));
        }
        let mut e_timings = timings;
        e_timings.exchange_ts_ns = exchange_ts_ns;
        out.push(NormalizedEvent {
            venue: VenueId::Extended,
            symbol,
            seq: 0,
            timings: e_timings,
            payload: MarketEvent::Bbo {
                bid_px,
                bid_qty,
                ask_px,
                ask_qty,
            },
        });
        ParseOutcome::Events(1)
    }

    fn parse_trades(
        data: &RawValue,
        registry: &SymbolRegistry,
        timings: EventTimings,
        out: &mut Vec<NormalizedEvent>,
    ) -> ParseOutcome {
        let trades: Vec<ExtendedTrade<'_>> = match serde_json::from_str(data.get()) {
            Ok(v) => v,
            Err(err) => return ParseOutcome::Error(format!("extended publicTrades: {err}")),
        };
        if trades.is_empty() {
            return ParseOutcome::Error("extended publicTrades frame with no trades".to_string());
        }
        let start = out.len();
        for tr in &trades {
            if tr.i == 0 {
                out.truncate(start);
                return ParseOutcome::Error(format!("extended trade with id 0 on {}", tr.m));
            }
            match tr.trade_type {
                "TRADE" | "LIQUIDATION" => {}
                "DELEVERAGE" => continue,
                other => {
                    out.truncate(start);
                    return ParseOutcome::Error(format!(
                        "extended trade {} has unknown tT '{other}'",
                        tr.i
                    ));
                }
            }
            let Some(symbol) = resolve_usd_or_base_symbol(registry, tr.m) else {
                out.truncate(start);
                return ParseOutcome::Error(format!("unknown extended market '{}'", tr.m));
            };
            let aggressor_side = match tr.side {
                "BUY" => Side::Bid,
                "SELL" => Side::Ask,
                other => {
                    out.truncate(start);
                    return ParseOutcome::Error(format!(
                        "extended trade {} has side '{other}'",
                        tr.i
                    ));
                }
            };
            let (Some(price), Some(qty)) = (
                parse_fixed_e8(tr.p.as_bytes()),
                parse_fixed_e8(tr.q.as_bytes()),
            ) else {
                out.truncate(start);
                return ParseOutcome::Error(format!(
                    "invalid extended trade {} p={} q={}",
                    tr.i, tr.p, tr.q
                ));
            };
            if price <= 0 || qty <= 0 {
                out.truncate(start);
                return ParseOutcome::Error(format!(
                    "non-positive extended trade {} p={} q={}",
                    tr.i, tr.p, tr.q
                ));
            }
            let Some(exchange_ts_ns) = epoch_ms_to_ns(tr.trade_ts_ms) else {
                out.truncate(start);
                return ParseOutcome::Error(format!(
                    "extended trade {} T {} is not 13-digit epoch ms",
                    tr.i, tr.trade_ts_ms
                ));
            };
            let mut e_timings = timings;
            e_timings.exchange_ts_ns = exchange_ts_ns;
            out.push(NormalizedEvent {
                venue: VenueId::Extended,
                symbol,
                // Snowflake ids are not a contiguous sequence; dedup hashes `(T, payload)`
                // instead, and the payload carries `i` as `trade_id`.
                seq: 0,
                timings: e_timings,
                payload: MarketEvent::Trade {
                    price,
                    qty,
                    aggressor_side,
                    trade_id: tr.i,
                },
            });
        }
        match out.len() - start {
            // Every entry was an off-book DELEVERAGE fill.
            0 => ParseOutcome::Control,
            n => ParseOutcome::Events(n),
        }
    }
}

impl VenueAdapter for ExtendedAdapter {
    fn venue_id(&self) -> VenueId {
        VenueId::Extended
    }

    fn ws_urls(&self, symbols: &[String]) -> Vec<String> {
        // Several canonical symbols (`BTC-USDT`, `BTC-USDC`) map to one Extended market; opening
        // its streams twice would only double the sockets and duplicates.
        let mut markets: Vec<String> = Vec::with_capacity(symbols.len());
        for sym in symbols {
            let market = canonical_to_extended_market(sym);
            if !markets.contains(&market) {
                markets.push(market);
            }
        }
        let mut urls = Vec::with_capacity(markets.len() * 2);
        for market in &markets {
            urls.push(format!(
                "{EXTENDED_STREAM_BASE}/orderbooks/{market}?depth=1"
            ));
            urls.push(format!("{EXTENDED_STREAM_BASE}/publicTrades/{market}"));
        }
        urls
    }

    fn subscribe_messages(&self, _symbols: &[String]) -> Vec<String> {
        Vec::new()
    }

    fn parse_frame(
        &self,
        bytes: &[u8],
        registry: &SymbolRegistry,
        timings: EventTimings,
        out: &mut Vec<NormalizedEvent>,
    ) -> ParseOutcome {
        let env: ExtendedEnvelope<'_> = match serde_json::from_slice(bytes) {
            Ok(e) => e,
            Err(err) => return ParseOutcome::Error(format!("extended envelope: {err}")),
        };
        match env.msg_type {
            Some("SNAPSHOT") => Self::parse_bbo(env.data, env.ts, registry, timings, out),
            None => match env.seq {
                // Connect-time replay of the last 50 trades: history, not live prints.
                // Verify `data` is a JSON array so error/status/non-trade frames with seq=1
                // fail loudly rather than being silently swallowed as Control.
                Some(CONNECT_REPLAY_SEQ) if env.data.get().starts_with('[') => {
                    ParseOutcome::Control
                }
                Some(CONNECT_REPLAY_SEQ) => ParseOutcome::Error(
                    "extended seq=1 frame without type has non-array data payload".to_string(),
                ),
                Some(seq) if seq > CONNECT_REPLAY_SEQ => {
                    Self::parse_trades(env.data, registry, timings, out)
                }
                Some(seq) => ParseOutcome::Error(format!(
                    "extended publicTrades frame has seq {seq}; per-connection seq starts at 1"
                )),
                None => ParseOutcome::Error(
                    "extended publicTrades frame missing seq; cannot tell the connect replay \
                     from live trades"
                        .to_string(),
                ),
            },
            Some(other) => ParseOutcome::Error(format!(
                "unexpected extended message type '{other}' (adapter subscribes depth-1 \
                 snapshots and publicTrades only)"
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::epoch_ms_to_ns;

    #[test]
    fn epoch_ms_to_ns_rejects_values_that_overflow_nanoseconds() {
        assert_eq!(
            epoch_ms_to_ns(1_796_826_496_641),
            Some(1_796_826_496_641_000_000)
        );
        // Largest millisecond value whose nanosecond form still fits in i64.
        assert_eq!(
            epoch_ms_to_ns(9_223_372_036_854),
            Some(9_223_372_036_854_000_000)
        );
        assert_eq!(epoch_ms_to_ns(9_223_372_036_855), None);
        assert_eq!(epoch_ms_to_ns(9_500_000_000_000), None);
        assert_eq!(epoch_ms_to_ns(9_999_999_999_999), None);
        assert_eq!(epoch_ms_to_ns(999_999_999_999), None);
        assert_eq!(epoch_ms_to_ns(-1_796_826_496_641), None);
    }
}
