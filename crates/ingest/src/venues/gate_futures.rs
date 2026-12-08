use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mm_core::{EventTimings, MarketEvent, NormalizedEvent, Side, SymbolRegistry, VenueId};
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::adapter::{ParseOutcome, VenueAdapter};
use crate::venues::parse_raw_fixed_e8;

const GATE_FUTURES_WS: &str = "wss://fx-ws.gateio.ws/v4/ws/usdt";

/// Gate.io USDT Perpetual Futures adapter (`futures.book_ticker` + `futures.trades`).
pub struct GateFuturesAdapter;

#[derive(Deserialize)]
struct GateEnvelope<'a> {
    time_ms: Option<i64>,
    #[serde(borrow)]
    channel: &'a str,
    #[serde(borrow)]
    event: Option<&'a str>,
    error: Option<&'a RawValue>,
    result: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct GateBookTicker<'a> {
    /// Matching timestamp in ms.
    t: i64,
    /// Order book update ID.
    u: u64,
    #[serde(borrow)]
    s: &'a str,
    b: &'a RawValue,
    #[serde(rename = "B")]
    bid_qty: &'a RawValue,
    a: &'a RawValue,
    #[serde(rename = "A")]
    ask_qty: &'a RawValue,
}

#[derive(Deserialize)]
struct GateTrade<'a> {
    id: u64,
    /// Signed integer contracts: positive = buy aggressor, negative = sell aggressor.
    size: &'a RawValue,
    price: &'a RawValue,
    #[serde(borrow)]
    contract: &'a str,
    create_time_ms: Option<i64>,
    create_time: Option<i64>,
}

#[inline]
fn epoch_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

impl VenueAdapter for GateFuturesAdapter {
    fn venue_id(&self) -> VenueId {
        VenueId::GateFutures
    }

    fn ws_urls(&self, _symbols: &[String]) -> Vec<String> {
        vec![GATE_FUTURES_WS.to_string()]
    }

    fn subscribe_messages(&self, symbols: &[String]) -> Vec<String> {
        let contracts: Vec<String> = symbols
            .iter()
            .map(|s| format!("\"{}\"", s.replace('-', "_").to_ascii_uppercase()))
            .collect();
        let payload = contracts.join(",");
        let ts = epoch_secs();
        vec![
            format!(
                r#"{{"time":{ts},"channel":"futures.book_ticker","event":"subscribe","payload":[{payload}]}}"#
            ),
            format!(
                r#"{{"time":{ts},"channel":"futures.trades","event":"subscribe","payload":[{payload}]}}"#
            ),
        ]
    }

    fn heartbeat_interval(&self) -> Option<Duration> {
        Some(Duration::from_secs(15))
    }

    fn ping_message(&self) -> Option<String> {
        let ts = epoch_secs();
        Some(format!(r#"{{"time":{ts},"channel":"futures.ping"}}"#))
    }

    fn parse_frame(
        &self,
        bytes: &[u8],
        registry: &SymbolRegistry,
        timings: EventTimings,
        out: &mut Vec<NormalizedEvent>,
    ) -> ParseOutcome {
        let env: GateEnvelope<'_> = match serde_json::from_slice(bytes) {
            Ok(e) => e,
            Err(err) => return ParseOutcome::Error(format!("gate envelope: {err}")),
        };

        if let Some(err_val) = env.error {
            if err_val.get() != "null" {
                return ParseOutcome::Error(format!("gate error: {}", err_val.get()));
            }
        }

        if env.channel == "futures.pong"
            || matches!(env.event, Some("subscribe") | Some("unsubscribe"))
        {
            return ParseOutcome::Control;
        }

        if env.event != Some("update") {
            return ParseOutcome::Error(format!(
                "unexpected gate event {:?} on channel '{}'",
                env.event, env.channel
            ));
        }

        let Some(raw_result) = env.result else {
            return ParseOutcome::Error(format!("gate channel '{}' missing result", env.channel));
        };

        match env.channel {
            "futures.book_ticker" => {
                let tick: GateBookTicker<'_> = match serde_json::from_str(raw_result.get()) {
                    Ok(t) => t,
                    Err(err) => return ParseOutcome::Error(format!("gate book_ticker: {err}")),
                };
                let Some(symbol) = registry.resolve_venue_symbol(tick.s) else {
                    return ParseOutcome::Error(format!("unknown gate symbol '{}'", tick.s));
                };
                let (Some(bid_px), Some(bid_qty), Some(ask_px), Some(ask_qty)) = (
                    parse_raw_fixed_e8(tick.b),
                    parse_raw_fixed_e8(tick.bid_qty),
                    parse_raw_fixed_e8(tick.a),
                    parse_raw_fixed_e8(tick.ask_qty),
                ) else {
                    return ParseOutcome::Error(format!(
                        "invalid gate book_ticker numbers b={} B={} a={} A={}",
                        tick.b.get(),
                        tick.bid_qty.get(),
                        tick.a.get(),
                        tick.ask_qty.get()
                    ));
                };
                let mut e_timings = timings;
                e_timings.exchange_ts_ns = tick.t.saturating_mul(1_000_000);
                out.push(NormalizedEvent {
                    venue: VenueId::GateFutures,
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
            }
            "futures.trades" => {
                let trades: Vec<GateTrade<'_>> = match serde_json::from_str(raw_result.get()) {
                    Ok(t) => t,
                    Err(err) => return ParseOutcome::Error(format!("gate trades: {err}")),
                };
                let mut emitted = 0usize;
                for tr in trades {
                    let Some(symbol) = registry.resolve_venue_symbol(tr.contract) else {
                        return ParseOutcome::Error(format!(
                            "unknown gate contract '{}'",
                            tr.contract
                        ));
                    };
                    let (Some(price), Some(raw_size)) = (
                        parse_raw_fixed_e8(tr.price),
                        parse_raw_fixed_e8(tr.size),
                    ) else {
                        return ParseOutcome::Error(format!(
                            "invalid gate trade numbers price={} size={}",
                            tr.price.get(),
                            tr.size.get()
                        ));
                    };
                    let (aggressor_side, qty) = if raw_size < 0 {
                        (Side::Ask, raw_size.saturating_abs())
                    } else {
                        (Side::Bid, raw_size)
                    };
                    let ts_ms = tr
                        .create_time_ms
                        .or(env.time_ms)
                        .or_else(|| tr.create_time.map(|s| s.saturating_mul(1_000)))
                        .unwrap_or(0);
                    let mut e_timings = timings;
                    e_timings.exchange_ts_ns = ts_ms.saturating_mul(1_000_000);
                    out.push(NormalizedEvent {
                        venue: VenueId::GateFutures,
                        symbol,
                        seq: tr.id,
                        timings: e_timings,
                        payload: MarketEvent::Trade {
                            price,
                            qty,
                            aggressor_side,
                            trade_id: tr.id,
                        },
                    });
                    emitted += 1;
                }
                ParseOutcome::Events(emitted)
            }
            other => ParseOutcome::Error(format!("unexpected gate channel '{other}'")),
        }
    }
}
