use mm_core::{
    EventTimings, MarketEvent, NormalizedEvent, Side, SymbolRegistry, VenueId, parse_fixed_e8,
};
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::adapter::{ParseOutcome, VenueAdapter};
use crate::venues::json_fast::{FastJsonErr, JsonCursor};

// Binance USD-M Futures splits public book streams (`/public/stream`) from
// market trade streams (`/market/stream`, required for `@aggTrade`).
const BINANCE_FUTURES_PUBLIC_STREAM_BASE: &str = "wss://fstream.binance.com/public/stream?streams=";
const BINANCE_FUTURES_MARKET_STREAM_BASE: &str = "wss://fstream.binance.com/market/stream?streams=";

/// Binance USD-M Perpetual Futures adapter (`bookTicker` + `aggTrade` combined streams).
pub struct BinanceFuturesAdapter;

#[derive(Deserialize)]
struct CombinedFrame<'a> {
    #[serde(borrow)]
    stream: &'a str,
    data: &'a RawValue,
}

#[derive(Deserialize)]
struct BinanceBookTicker<'a> {
    /// Order book updateId.
    u: u64,
    /// Symbol (e.g. `"BTCUSDT"`).
    #[serde(borrow)]
    s: &'a str,
    /// Best bid price.
    #[serde(borrow)]
    b: &'a str,
    /// Best bid qty.
    #[serde(borrow, rename = "B")]
    bid_qty: &'a str,
    /// Best ask price.
    #[serde(borrow)]
    a: &'a str,
    /// Best ask qty.
    #[serde(borrow, rename = "A")]
    ask_qty: &'a str,
    /// Transaction time (ms).
    #[serde(rename = "T")]
    transact_ms: Option<i64>,
    /// Event time (ms).
    #[serde(rename = "E")]
    event_ms: i64,
}

#[derive(Deserialize)]
struct BinanceAggTrade<'a> {
    /// Aggregate trade ID (monotonically increasing per symbol).
    a: u64,
    #[serde(borrow)]
    s: &'a str,
    #[serde(borrow)]
    p: &'a str,
    #[serde(borrow)]
    q: &'a str,
    /// Trade time (ms).
    #[serde(rename = "T")]
    trade_ms: i64,
    /// True if buyer is market maker (meaning seller is aggressor -> `Side::Ask`).
    m: bool,
}

impl VenueAdapter for BinanceFuturesAdapter {
    fn venue_id(&self) -> VenueId {
        VenueId::BinanceFutures
    }

    fn ws_urls(&self, symbols: &[String]) -> Vec<String> {
        let mut book_streams = Vec::with_capacity(symbols.len());
        let mut trade_streams = Vec::with_capacity(symbols.len());
        for sym in symbols {
            let compact = sym.replace('-', "").to_ascii_lowercase();
            book_streams.push(format!("{compact}@bookTicker"));
            trade_streams.push(format!("{compact}@aggTrade"));
        }
        vec![
            format!(
                "{BINANCE_FUTURES_PUBLIC_STREAM_BASE}{}",
                book_streams.join("/")
            ),
            format!(
                "{BINANCE_FUTURES_MARKET_STREAM_BASE}{}",
                trade_streams.join("/")
            ),
        ]
    }

    fn subscribe_messages(&self, _symbols: &[String]) -> Vec<String> {
        // Binance combined streams subscribe via URL query parameters.
        Vec::new()
    }

    fn parse_frame(
        &self,
        bytes: &[u8],
        registry: &SymbolRegistry,
        timings: EventTimings,
        out: &mut Vec<NormalizedEvent>,
    ) -> ParseOutcome {
        let start_len = out.len();
        match parse_binance_fast(bytes, registry, timings, out) {
            Ok(outcome) => outcome,
            Err(FastJsonErr::NeedsFallback | FastJsonErr::Syntax) => {
                out.truncate(start_len);
                parse_binance_serde(bytes, registry, timings, out)
            }
        }
    }
}

#[inline]
fn parse_binance_fast(
    bytes: &[u8],
    registry: &SymbolRegistry,
    mut timings: EventTimings,
    out: &mut Vec<NormalizedEvent>,
) -> Result<ParseOutcome, FastJsonErr> {
    let mut cur = JsonCursor::new(bytes);
    let mut stream: Option<&[u8]> = None;
    let mut outcome: Option<ParseOutcome> = None;

    cur.read_object(|key, c| match key {
        b"stream" => {
            stream = Some(c.read_raw_str()?);
            Ok(())
        }
        b"data" => {
            let Some(st) = stream else {
                // Out-of-order envelope (`data` before `stream`) -> typed serde_json fallback.
                return Err(FastJsonErr::NeedsFallback);
            };
            if st.ends_with(b"@bookTicker") {
                let mut u: Option<u64> = None;
                let mut s: Option<&str> = None;
                let mut b_bytes: Option<&[u8]> = None;
                let mut bq_bytes: Option<&[u8]> = None;
                let mut a_bytes: Option<&[u8]> = None;
                let mut aq_bytes: Option<&[u8]> = None;
                let mut transact_ms: Option<i64> = None;
                let mut event_ms: Option<i64> = None;

                c.read_object(|dk, dc| match dk {
                    b"u" => {
                        u = Some(dc.read_u64()?);
                        Ok(())
                    }
                    b"s" => {
                        s = Some(dc.read_str()?);
                        Ok(())
                    }
                    b"b" => {
                        b_bytes = Some(dc.read_raw_str()?);
                        Ok(())
                    }
                    b"B" => {
                        bq_bytes = Some(dc.read_raw_str()?);
                        Ok(())
                    }
                    b"a" => {
                        a_bytes = Some(dc.read_raw_str()?);
                        Ok(())
                    }
                    b"A" => {
                        aq_bytes = Some(dc.read_raw_str()?);
                        Ok(())
                    }
                    b"T" => {
                        transact_ms = Some(dc.read_i64()?);
                        Ok(())
                    }
                    b"E" => {
                        event_ms = Some(dc.read_i64()?);
                        Ok(())
                    }
                    _ => dc.skip_value(),
                })?;

                let (Some(u), Some(s), Some(b_b), Some(bq_b), Some(a_b), Some(aq_b), Some(ev_ms)) =
                    (u, s, b_bytes, bq_bytes, a_bytes, aq_bytes, event_ms)
                else {
                    return Err(FastJsonErr::NeedsFallback);
                };

                let Some(symbol) = registry.resolve_venue_symbol(s) else {
                    outcome = Some(ParseOutcome::Error(format!("unknown binance symbol '{s}'")));
                    return Ok(());
                };
                let (Some(bid_px), Some(bid_qty), Some(ask_px), Some(ask_qty)) = (
                    parse_fixed_e8(b_b),
                    parse_fixed_e8(bq_b),
                    parse_fixed_e8(a_b),
                    parse_fixed_e8(aq_b),
                ) else {
                    outcome = Some(ParseOutcome::Error(format!(
                        "invalid binance bookTicker numbers b={} B={} a={} A={}",
                        String::from_utf8_lossy(b_b),
                        String::from_utf8_lossy(bq_b),
                        String::from_utf8_lossy(a_b),
                        String::from_utf8_lossy(aq_b),
                    )));
                    return Ok(());
                };
                let ts_ms = transact_ms.unwrap_or(ev_ms);
                timings.exchange_ts_ns = ts_ms.saturating_mul(1_000_000);
                out.push(NormalizedEvent {
                    venue: VenueId::BinanceFutures,
                    symbol,
                    seq: u,
                    timings,
                    payload: MarketEvent::Bbo {
                        bid_px,
                        bid_qty,
                        ask_px,
                        ask_qty,
                    },
                });
                outcome = Some(ParseOutcome::Events(1));
                Ok(())
            } else if st.ends_with(b"@aggTrade") {
                let mut a_id: Option<u64> = None;
                let mut s: Option<&str> = None;
                let mut p_bytes: Option<&[u8]> = None;
                let mut q_bytes: Option<&[u8]> = None;
                let mut trade_ms: Option<i64> = None;
                let mut is_buyer_maker: Option<bool> = None;

                c.read_object(|dk, dc| match dk {
                    b"a" => {
                        a_id = Some(dc.read_u64()?);
                        Ok(())
                    }
                    b"s" => {
                        s = Some(dc.read_str()?);
                        Ok(())
                    }
                    b"p" => {
                        p_bytes = Some(dc.read_raw_str()?);
                        Ok(())
                    }
                    b"q" => {
                        q_bytes = Some(dc.read_raw_str()?);
                        Ok(())
                    }
                    b"T" => {
                        trade_ms = Some(dc.read_i64()?);
                        Ok(())
                    }
                    b"m" => {
                        is_buyer_maker = Some(dc.read_bool()?);
                        Ok(())
                    }
                    _ => dc.skip_value(),
                })?;

                let (Some(a_id), Some(s), Some(p_b), Some(q_b), Some(t_ms), Some(m)) =
                    (a_id, s, p_bytes, q_bytes, trade_ms, is_buyer_maker)
                else {
                    return Err(FastJsonErr::NeedsFallback);
                };

                let Some(symbol) = registry.resolve_venue_symbol(s) else {
                    outcome = Some(ParseOutcome::Error(format!("unknown binance symbol '{s}'")));
                    return Ok(());
                };
                let (Some(price), Some(qty)) = (parse_fixed_e8(p_b), parse_fixed_e8(q_b)) else {
                    outcome = Some(ParseOutcome::Error(format!(
                        "invalid binance aggTrade numbers p={} q={}",
                        String::from_utf8_lossy(p_b),
                        String::from_utf8_lossy(q_b),
                    )));
                    return Ok(());
                };
                timings.exchange_ts_ns = t_ms.saturating_mul(1_000_000);
                let aggressor_side = if m { Side::Ask } else { Side::Bid };
                out.push(NormalizedEvent {
                    venue: VenueId::BinanceFutures,
                    symbol,
                    seq: a_id,
                    timings,
                    payload: MarketEvent::Trade {
                        price,
                        qty,
                        aggressor_side,
                        trade_id: a_id,
                    },
                });
                outcome = Some(ParseOutcome::Events(1));
                Ok(())
            } else {
                Err(FastJsonErr::NeedsFallback)
            }
        }
        _ => c.skip_value(),
    })?;

    cur.expect_eof()?;
    outcome.ok_or(FastJsonErr::NeedsFallback)
}

#[cold]
fn parse_binance_serde(
    bytes: &[u8],
    registry: &SymbolRegistry,
    mut timings: EventTimings,
    out: &mut Vec<NormalizedEvent>,
) -> ParseOutcome {
    let frame: CombinedFrame<'_> = match serde_json::from_slice(bytes) {
        Ok(f) => f,
        Err(err) => return ParseOutcome::Error(format!("binance envelope: {err}")),
    };

    if frame.stream.ends_with("@bookTicker") {
        let tick: BinanceBookTicker<'_> = match serde_json::from_str(frame.data.get()) {
            Ok(t) => t,
            Err(err) => return ParseOutcome::Error(format!("binance bookTicker: {err}")),
        };
        let Some(symbol) = registry.resolve_venue_symbol(tick.s) else {
            return ParseOutcome::Error(format!("unknown binance symbol '{}'", tick.s));
        };
        let (Some(bid_px), Some(bid_qty), Some(ask_px), Some(ask_qty)) = (
            parse_fixed_e8(tick.b.as_bytes()),
            parse_fixed_e8(tick.bid_qty.as_bytes()),
            parse_fixed_e8(tick.a.as_bytes()),
            parse_fixed_e8(tick.ask_qty.as_bytes()),
        ) else {
            return ParseOutcome::Error(format!(
                "invalid binance bookTicker numbers b={} B={} a={} A={}",
                tick.b, tick.bid_qty, tick.a, tick.ask_qty
            ));
        };
        let ts_ms = tick.transact_ms.unwrap_or(tick.event_ms);
        timings.exchange_ts_ns = ts_ms.saturating_mul(1_000_000);
        out.push(NormalizedEvent {
            venue: VenueId::BinanceFutures,
            symbol,
            seq: tick.u,
            timings,
            payload: MarketEvent::Bbo {
                bid_px,
                bid_qty,
                ask_px,
                ask_qty,
            },
        });
        ParseOutcome::Events(1)
    } else if frame.stream.ends_with("@aggTrade") {
        let tr: BinanceAggTrade<'_> = match serde_json::from_str(frame.data.get()) {
            Ok(t) => t,
            Err(err) => return ParseOutcome::Error(format!("binance aggTrade: {err}")),
        };
        let Some(symbol) = registry.resolve_venue_symbol(tr.s) else {
            return ParseOutcome::Error(format!("unknown binance symbol '{}'", tr.s));
        };
        let (Some(price), Some(qty)) = (
            parse_fixed_e8(tr.p.as_bytes()),
            parse_fixed_e8(tr.q.as_bytes()),
        ) else {
            return ParseOutcome::Error(format!(
                "invalid binance aggTrade numbers p={} q={}",
                tr.p, tr.q
            ));
        };
        timings.exchange_ts_ns = tr.trade_ms.saturating_mul(1_000_000);
        let aggressor_side = if tr.m { Side::Ask } else { Side::Bid };
        out.push(NormalizedEvent {
            venue: VenueId::BinanceFutures,
            symbol,
            seq: tr.a,
            timings,
            payload: MarketEvent::Trade {
                price,
                qty,
                aggressor_side,
                trade_id: tr.a,
            },
        });
        ParseOutcome::Events(1)
    } else {
        ParseOutcome::Error(format!("unexpected binance stream '{}'", frame.stream))
    }
}
