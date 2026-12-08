use mm_core::{
    EventTimings, MarketEvent, NormalizedEvent, Side, SymbolRegistry, VenueId, parse_fixed_e8,
};
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::adapter::{ParseOutcome, VenueAdapter};
use crate::venues::{canonical_base, resolve_usd_or_base_symbol};

const BACKPACK_WS: &str = "wss://ws.backpack.exchange";

/// Backpack Exchange perpetuals adapter (`bookTicker.<SYM>_USDC_PERP` + `trade.<SYM>_USDC_PERP`).
///
/// Protocol notes (verified against live endpoint):
/// - No subscribe ack frame is emitted; market data starts streaming immediately.
/// - Timestamps `T` (matching engine) and `E` (event push) are **microseconds** (16 digits)!
/// - `bookTicker` carries monotonic `u: u64`; `trade` carries monotonic `t: u64`.
/// - `trade.m == true` indicates buyer is maker (sell aggressor -> `Side::Ask`).
/// - Server sends RFC6455 Ping every 60s (handled automatically by `racer.rs`).
pub struct BackpackAdapter;

#[derive(Deserialize)]
struct BackpackEnvelope<'a> {
    #[serde(borrow)]
    stream: Option<&'a str>,
    data: Option<&'a RawValue>,
    error: Option<&'a RawValue>,
    result: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct BackpackBookTicker<'a> {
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
    /// Order book update ID.
    u: u64,
    /// Engine timestamp in **microseconds** (16 digits).
    #[serde(rename = "T")]
    engine_ts_us: Option<i64>,
    /// Event timestamp in **microseconds** (16 digits).
    #[serde(rename = "E")]
    event_ts_us: Option<i64>,
}

#[derive(Deserialize)]
struct BackpackTrade<'a> {
    #[serde(borrow)]
    s: &'a str,
    #[serde(borrow)]
    p: &'a str,
    #[serde(borrow)]
    q: &'a str,
    /// Trade ID.
    t: u64,
    /// `true` if buyer is maker (seller is aggressor).
    m: bool,
    /// Engine timestamp in **microseconds** (16 digits).
    #[serde(rename = "T")]
    engine_ts_us: Option<i64>,
    /// Event timestamp in **microseconds** (16 digits).
    #[serde(rename = "E")]
    event_ts_us: Option<i64>,
}

#[derive(Deserialize)]
struct BackpackDepth<'a> {
    #[serde(borrow)]
    s: &'a str,
    u: u64,
    #[serde(borrow, default)]
    b: Vec<[&'a str; 2]>,
    #[serde(borrow, default)]
    a: Vec<[&'a str; 2]>,
    #[serde(rename = "T")]
    engine_ts_us: Option<i64>,
    #[serde(rename = "E")]
    event_ts_us: Option<i64>,
}

fn canonical_to_backpack_symbol(sym: &str) -> String {
    let base = canonical_base(sym).to_ascii_uppercase();
    format!("{base}_USDC_PERP")
}

#[inline]
fn normalize_backpack_ts_ns(ts: i64) -> i64 {
    if ts <= 0 {
        0
    } else if ts >= 1_000_000_000_000_000_000 {
        ts
    } else if ts >= 1_000_000_000_000_000 {
        // 16-digit microseconds -> nanoseconds
        ts.saturating_mul(1_000)
    } else {
        // fallback ms -> ns
        ts.saturating_mul(1_000_000)
    }
}

impl VenueAdapter for BackpackAdapter {
    fn venue_id(&self) -> VenueId {
        VenueId::Backpack
    }

    fn ws_urls(&self, _symbols: &[String]) -> Vec<String> {
        vec![BACKPACK_WS.to_string()]
    }

    fn subscribe_messages(&self, symbols: &[String]) -> Vec<String> {
        let mut params = Vec::with_capacity(symbols.len() * 2);
        for sym in symbols {
            let bp_sym = canonical_to_backpack_symbol(sym);
            params.push(format!("\"bookTicker.{bp_sym}\""));
            params.push(format!("\"trade.{bp_sym}\""));
        }
        vec![format!(
            r#"{{"method":"SUBSCRIBE","params":[{}]}}"#,
            params.join(",")
        )]
    }

    fn parse_frame(
        &self,
        bytes: &[u8],
        registry: &SymbolRegistry,
        timings: EventTimings,
        out: &mut Vec<NormalizedEvent>,
    ) -> ParseOutcome {
        let env: BackpackEnvelope<'_> = match serde_json::from_slice(bytes) {
            Ok(e) => e,
            Err(err) => return ParseOutcome::Error(format!("backpack envelope: {err}")),
        };

        if let Some(err_raw) = env.error {
            if err_raw.get() != "null" {
                return ParseOutcome::Error(format!("backpack error: {}", err_raw.get()));
            }
        }

        let Some(stream) = env.stream else {
            if env.result.is_some() {
                return ParseOutcome::Control;
            }
            return ParseOutcome::Error("backpack frame missing stream".to_string());
        };
        let Some(raw_data) = env.data else {
            return ParseOutcome::Error(format!("backpack stream '{stream}' missing data"));
        };

        if stream.starts_with("bookTicker.") {
            let tick: BackpackBookTicker<'_> = match serde_json::from_str(raw_data.get()) {
                Ok(v) => v,
                Err(err) => return ParseOutcome::Error(format!("backpack bookTicker: {err}")),
            };
            let Some(symbol) = resolve_usd_or_base_symbol(registry, tick.s) else {
                return ParseOutcome::Error(format!("unknown backpack symbol '{}'", tick.s));
            };
            let (Some(bid_px), Some(bid_qty), Some(ask_px), Some(ask_qty)) = (
                parse_fixed_e8(tick.b.as_bytes()),
                parse_fixed_e8(tick.bid_qty.as_bytes()),
                parse_fixed_e8(tick.a.as_bytes()),
                parse_fixed_e8(tick.ask_qty.as_bytes()),
            ) else {
                return ParseOutcome::Error(format!(
                    "invalid backpack bookTicker b={} B={} a={} A={}",
                    tick.b, tick.bid_qty, tick.a, tick.ask_qty
                ));
            };
            let mut e_timings = timings;
            e_timings.exchange_ts_ns = tick
                .engine_ts_us
                .or(tick.event_ts_us)
                .map(normalize_backpack_ts_ns)
                .unwrap_or(0);
            out.push(NormalizedEvent {
                venue: VenueId::Backpack,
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
            return ParseOutcome::Events(1);
        }

        if stream.starts_with("trade.") {
            let tr: BackpackTrade<'_> = match serde_json::from_str(raw_data.get()) {
                Ok(v) => v,
                Err(err) => return ParseOutcome::Error(format!("backpack trade: {err}")),
            };
            let Some(symbol) = resolve_usd_or_base_symbol(registry, tr.s) else {
                return ParseOutcome::Error(format!("unknown backpack symbol '{}'", tr.s));
            };
            let (Some(price), Some(qty)) = (
                parse_fixed_e8(tr.p.as_bytes()),
                parse_fixed_e8(tr.q.as_bytes()),
            ) else {
                return ParseOutcome::Error(format!(
                    "invalid backpack trade p={} q={}",
                    tr.p, tr.q
                ));
            };
            let aggressor_side = if tr.m { Side::Ask } else { Side::Bid };
            let mut e_timings = timings;
            e_timings.exchange_ts_ns = tr
                .engine_ts_us
                .or(tr.event_ts_us)
                .map(normalize_backpack_ts_ns)
                .unwrap_or(0);
            out.push(NormalizedEvent {
                venue: VenueId::Backpack,
                symbol,
                seq: tr.t,
                timings: e_timings,
                payload: MarketEvent::Trade {
                    price,
                    qty,
                    aggressor_side,
                    trade_id: tr.t,
                },
            });
            return ParseOutcome::Events(1);
        }

        if stream.starts_with("depth.") {
            let depth: BackpackDepth<'_> = match serde_json::from_str(raw_data.get()) {
                Ok(v) => v,
                Err(err) => return ParseOutcome::Error(format!("backpack depth: {err}")),
            };
            let Some(symbol) = resolve_usd_or_base_symbol(registry, depth.s) else {
                return ParseOutcome::Error(format!("unknown backpack symbol '{}'", depth.s));
            };
            let total = depth.b.len() + depth.a.len();
            if total == 0 {
                return ParseOutcome::Control;
            }
            let delta_seq = if total == 1 { depth.u } else { 0 };
            let mut e_timings = timings;
            e_timings.exchange_ts_ns = depth
                .engine_ts_us
                .or(depth.event_ts_us)
                .map(normalize_backpack_ts_ns)
                .unwrap_or(0);
            let mut emitted = 0usize;
            for [px, sz] in depth.b {
                let (Some(price), Some(qty)) =
                    (parse_fixed_e8(px.as_bytes()), parse_fixed_e8(sz.as_bytes()))
                else {
                    return ParseOutcome::Error(format!("invalid backpack depth bid [{px}, {sz}]"));
                };
                emitted += 1;
                out.push(NormalizedEvent {
                    venue: VenueId::Backpack,
                    symbol,
                    seq: delta_seq,
                    timings: e_timings,
                    payload: MarketEvent::BookDelta {
                        side: Side::Bid,
                        price,
                        qty,
                        is_last_in_batch: emitted == total,
                    },
                });
            }
            for [px, sz] in depth.a {
                let (Some(price), Some(qty)) =
                    (parse_fixed_e8(px.as_bytes()), parse_fixed_e8(sz.as_bytes()))
                else {
                    return ParseOutcome::Error(format!("invalid backpack depth ask [{px}, {sz}]"));
                };
                emitted += 1;
                out.push(NormalizedEvent {
                    venue: VenueId::Backpack,
                    symbol,
                    seq: delta_seq,
                    timings: e_timings,
                    payload: MarketEvent::BookDelta {
                        side: Side::Ask,
                        price,
                        qty,
                        is_last_in_batch: emitted == total,
                    },
                });
            }
            return ParseOutcome::Events(emitted);
        }

        ParseOutcome::Error(format!("unexpected backpack stream '{stream}'"))
    }
}
