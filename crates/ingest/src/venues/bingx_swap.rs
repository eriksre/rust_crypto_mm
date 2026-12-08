use mm_core::{
    BookLevel, EventTimings, MarketEvent, NormalizedEvent, Side, SymbolRegistry, VenueId,
    parse_fixed_e8,
};
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::adapter::{ParseOutcome, VenueAdapter};
use crate::venues::{parse_or_hash_raw_id, parse_raw_fixed_e8};

const BINGX_SWAP_WS: &str = "wss://open-api-swap.bingx.com/swap-market";

/// BingX Perpetual Swap adapter (`depth5@100ms` + `trade`, GZIP binary, `seq=0` hash dedup on depth5).
pub struct BingxSwapAdapter;

#[derive(Deserialize)]
struct BingxJsonPing<'a> {
    #[serde(borrow)]
    ping: &'a RawValue,
    #[serde(borrow)]
    time: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct BingxEnvelope<'a> {
    code: Option<i64>,
    #[serde(borrow)]
    msg: Option<&'a str>,
    #[serde(borrow, rename = "dataType")]
    data_type: Option<&'a str>,
    ts: Option<i64>,
    data: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct BingxDepth5<'a> {
    #[serde(borrow, default)]
    bids: Vec<[&'a RawValue; 2]>,
    #[serde(borrow, default)]
    asks: Vec<[&'a RawValue; 2]>,
}

#[derive(Deserialize)]
struct BingxBookTicker<'a> {
    u: u64,
    #[serde(rename = "T")]
    transact_ms: Option<i64>,
    #[serde(rename = "E")]
    event_ms: Option<i64>,
    #[serde(borrow)]
    s: &'a str,
    #[serde(borrow)]
    b: &'a str,
    #[serde(borrow, rename = "B")]
    bid_qty: &'a str,
    #[serde(borrow)]
    a: &'a str,
    #[serde(borrow, rename = "A")]
    ask_qty: &'a str,
}

#[derive(Deserialize)]
struct BingxTrade<'a> {
    /// Trade ID (string or int; optional on some BingX frames).
    t: Option<&'a RawValue>,
    p: &'a RawValue,
    q: &'a RawValue,
    #[serde(rename = "T")]
    trade_ms: i64,
    /// True if buyer is maker -> seller is aggressor (`Side::Ask`).
    m: bool,
    #[serde(borrow)]
    s: Option<&'a str>,
}

impl VenueAdapter for BingxSwapAdapter {
    fn venue_id(&self) -> VenueId {
        VenueId::BingxSwap
    }

    fn ws_urls(&self, _symbols: &[String]) -> Vec<String> {
        vec![BINGX_SWAP_WS.to_string()]
    }

    fn subscribe_messages(&self, symbols: &[String]) -> Vec<String> {
        let mut msgs = Vec::with_capacity(symbols.len() * 2);
        for (i, sym) in symbols.iter().enumerate() {
            let bx_sym = sym.to_ascii_uppercase();
            msgs.push(format!(
                r#"{{"id":"d-{i}","reqType":"sub","dataType":"{bx_sym}@depth5@100ms"}}"#
            ));
            msgs.push(format!(
                r#"{{"id":"t-{i}","reqType":"sub","dataType":"{bx_sym}@trade"}}"#
            ));
        }
        msgs
    }

    fn needs_gzip_decompress(&self) -> bool {
        true
    }

    fn pong_response(&self, frame: &[u8]) -> Option<String> {
        if frame == b"Ping" {
            return Some("Pong".to_string());
        }
        if frame.len() < 128 && frame.starts_with(b"{\"ping\"") {
            if let Ok(p) = serde_json::from_slice::<BingxJsonPing<'_>>(frame) {
                return Some(match p.time {
                    Some(t) => format!(r#"{{"pong":{},"time":{}}}"#, p.ping.get(), t.get()),
                    None => format!(r#"{{"pong":{}}}"#, p.ping.get()),
                });
            }
        }
        None
    }

    fn parse_frame(
        &self,
        bytes: &[u8],
        registry: &SymbolRegistry,
        timings: EventTimings,
        out: &mut Vec<NormalizedEvent>,
    ) -> ParseOutcome {
        if bytes == b"Pong" || bytes == b"Ping" {
            return ParseOutcome::Control;
        }

        let env: BingxEnvelope<'_> = match serde_json::from_slice(bytes) {
            Ok(e) => e,
            Err(err) => return ParseOutcome::Error(format!("bingx envelope: {err}")),
        };

        if let Some(code) = env.code {
            if code != 0 {
                return ParseOutcome::Error(format!(
                    "bingx error code={code} msg={}",
                    env.msg.unwrap_or("")
                ));
            }
        }

        let Some(data_type) = env.data_type.filter(|s| !s.is_empty()) else {
            return ParseOutcome::Control;
        };
        let Some(raw_data) = env.data.filter(|d| d.get() != "null") else {
            return ParseOutcome::Control;
        };

        let Some((raw_sym, stream_suffix)) = data_type.split_once('@') else {
            return ParseOutcome::Error(format!("unexpected bingx dataType '{data_type}'"));
        };

        if stream_suffix.starts_with("depth5") {
            let Some(symbol) = registry.resolve_venue_symbol(raw_sym) else {
                return ParseOutcome::Error(format!("unknown bingx symbol '{raw_sym}'"));
            };
            let depth: BingxDepth5<'_> = match serde_json::from_str(raw_data.get()) {
                Ok(d) => d,
                Err(err) => return ParseOutcome::Error(format!("bingx depth5: {err}")),
            };
            let mut bids = Vec::with_capacity(depth.bids.len());
            for [px_raw, qty_raw] in &depth.bids {
                let (Some(price), Some(qty)) =
                    (parse_raw_fixed_e8(px_raw), parse_raw_fixed_e8(qty_raw))
                else {
                    return ParseOutcome::Error(format!(
                        "invalid bingx depth5 bid [{}, {}]",
                        px_raw.get(),
                        qty_raw.get()
                    ));
                };
                bids.push(BookLevel::new(price, qty));
            }
            let mut asks = Vec::with_capacity(depth.asks.len());
            for [px_raw, qty_raw] in &depth.asks {
                let (Some(price), Some(qty)) =
                    (parse_raw_fixed_e8(px_raw), parse_raw_fixed_e8(qty_raw))
                else {
                    return ParseOutcome::Error(format!(
                        "invalid bingx depth5 ask [{}, {}]",
                        px_raw.get(),
                        qty_raw.get()
                    ));
                };
                asks.push(BookLevel::new(price, qty));
            }
            let mut e_timings = timings;
            e_timings.exchange_ts_ns = env.ts.unwrap_or(0).saturating_mul(1_000_000);
            // BingX depth5 omits sequence numbers -> seq=0 triggers (exchange_ts_ns, payload_hash) dedup.
            out.push(NormalizedEvent {
                venue: VenueId::BingxSwap,
                symbol,
                seq: 0,
                timings: e_timings,
                payload: MarketEvent::BookSnapshot { bids, asks },
            });
            ParseOutcome::Events(1)
        } else if stream_suffix == "bookTicker" {
            let tick: BingxBookTicker<'_> = match serde_json::from_str(raw_data.get()) {
                Ok(t) => t,
                Err(err) => return ParseOutcome::Error(format!("bingx bookTicker: {err}")),
            };
            let Some(symbol) = registry.resolve_venue_symbol(tick.s) else {
                return ParseOutcome::Error(format!("unknown bingx symbol '{}'", tick.s));
            };
            let (Some(bid_px), Some(bid_qty), Some(ask_px), Some(ask_qty)) = (
                parse_fixed_e8(tick.b.as_bytes()),
                parse_fixed_e8(tick.bid_qty.as_bytes()),
                parse_fixed_e8(tick.a.as_bytes()),
                parse_fixed_e8(tick.ask_qty.as_bytes()),
            ) else {
                return ParseOutcome::Error(format!(
                    "invalid bingx bookTicker numbers b={} B={} a={} A={}",
                    tick.b, tick.bid_qty, tick.a, tick.ask_qty
                ));
            };
            let ts_ms = tick.transact_ms.or(tick.event_ms).or(env.ts).unwrap_or(0);
            let mut e_timings = timings;
            e_timings.exchange_ts_ns = ts_ms.saturating_mul(1_000_000);
            out.push(NormalizedEvent {
                venue: VenueId::BingxSwap,
                symbol,
                seq: tick.u,
                timings: e_timings,
                payload: MarketEvent::Bbo {
                    bid_px,
                    bid_qty,
                    ask_px,
                    ask_qty,
                },
            });
            ParseOutcome::Events(1)
        } else if stream_suffix == "trade" {
            let raw_str = raw_data.get().trim_start();
            let trades: Vec<BingxTrade<'_>> = if raw_str.starts_with('[') {
                match serde_json::from_str(raw_str) {
                    Ok(t) => t,
                    Err(err) => return ParseOutcome::Error(format!("bingx trade[]: {err}")),
                }
            } else {
                match serde_json::from_str::<BingxTrade<'_>>(raw_str) {
                    Ok(t) => vec![t],
                    Err(err) => return ParseOutcome::Error(format!("bingx trade: {err}")),
                }
            };
            let mut emitted = 0usize;
            for tr in trades {
                let sym_str = tr.s.unwrap_or(raw_sym);
                let Some(symbol) = registry.resolve_venue_symbol(sym_str) else {
                    return ParseOutcome::Error(format!("unknown bingx symbol '{sym_str}'"));
                };
                let (Some(price), Some(qty)) =
                    (parse_raw_fixed_e8(tr.p), parse_raw_fixed_e8(tr.q))
                else {
                    return ParseOutcome::Error(format!(
                        "invalid bingx trade numbers p={} q={}",
                        tr.p.get(),
                        tr.q.get()
                    ));
                };
                let aggressor_side = if tr.m { Side::Ask } else { Side::Bid };
                let trade_id = tr.t.map(parse_or_hash_raw_id).unwrap_or(0);
                let mut e_timings = timings;
                e_timings.exchange_ts_ns = tr.trade_ms.saturating_mul(1_000_000);
                out.push(NormalizedEvent {
                    venue: VenueId::BingxSwap,
                    symbol,
                    seq: trade_id,
                    timings: e_timings,
                    payload: MarketEvent::Trade {
                        price,
                        qty,
                        aggressor_side,
                        trade_id,
                    },
                });
                emitted += 1;
            }
            ParseOutcome::Events(emitted)
        } else {
            ParseOutcome::Error(format!("unexpected bingx dataType '{data_type}'"))
        }
    }
}
