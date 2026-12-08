use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mm_core::{
    EventTimings, MarketEvent, NormalizedEvent, Side, SymbolRegistry, VenueId, parse_fixed_e8,
};
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::adapter::{ParseOutcome, VenueAdapter};
use crate::venues::json_fast::{FastJsonErr, JsonCursor};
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
        let start_len = out.len();
        match parse_gate_bbo_fast(bytes, registry, timings, out) {
            Ok(outcome) => outcome,
            Err(FastJsonErr::NeedsFallback | FastJsonErr::Syntax) => {
                out.truncate(start_len);
                parse_gate_serde(bytes, registry, timings, out)
            }
        }
    }
}

/// Zero-allocation single-pass fast path for Gate.io `futures.book_ticker` update frames.
#[inline]
fn parse_gate_bbo_fast(
    bytes: &[u8],
    registry: &SymbolRegistry,
    mut timings: EventTimings,
    out: &mut Vec<NormalizedEvent>,
) -> Result<ParseOutcome, FastJsonErr> {
    let mut cur = JsonCursor::new(bytes);
    let mut is_book_ticker = false;
    let mut is_update = false;
    let mut saw_result = false;
    let mut outcome: Option<ParseOutcome> = None;

    cur.read_object(|key, c| match key {
        b"channel" => {
            if c.read_raw_str()? != b"futures.book_ticker" {
                return Err(FastJsonErr::NeedsFallback);
            }
            is_book_ticker = true;
            Ok(())
        }
        b"event" => {
            if c.read_raw_str()? != b"update" {
                return Err(FastJsonErr::NeedsFallback);
            }
            is_update = true;
            Ok(())
        }
        b"error" => {
            if !c.try_read_null() {
                return Err(FastJsonErr::NeedsFallback);
            }
            Ok(())
        }
        b"result" => {
            if !is_book_ticker || !is_update {
                return Err(FastJsonErr::NeedsFallback);
            }
            saw_result = true;
            let mut t_ms: Option<i64> = None;
            let mut u_seq: Option<u64> = None;
            let mut s_str: Option<&str> = None;
            let mut b_b: Option<&[u8]> = None;
            let mut bq_b: Option<&[u8]> = None;
            let mut a_b: Option<&[u8]> = None;
            let mut aq_b: Option<&[u8]> = None;

            c.read_object(|rk, rc| match rk {
                b"t" => {
                    t_ms = Some(rc.read_i64()?);
                    Ok(())
                }
                b"u" => {
                    u_seq = Some(rc.read_u64()?);
                    Ok(())
                }
                b"s" => {
                    s_str = Some(rc.read_str()?);
                    Ok(())
                }
                b"b" => {
                    b_b = Some(rc.read_num_or_str_bytes()?);
                    Ok(())
                }
                b"B" => {
                    bq_b = Some(rc.read_num_or_str_bytes()?);
                    Ok(())
                }
                b"a" => {
                    a_b = Some(rc.read_num_or_str_bytes()?);
                    Ok(())
                }
                b"A" => {
                    aq_b = Some(rc.read_num_or_str_bytes()?);
                    Ok(())
                }
                _ => rc.skip_value(),
            })?;

            let (Some(t), Some(u), Some(s), Some(bp), Some(bq), Some(ap), Some(aq)) =
                (t_ms, u_seq, s_str, b_b, bq_b, a_b, aq_b)
            else {
                return Err(FastJsonErr::NeedsFallback);
            };
            let Some(symbol) = registry.resolve_venue_symbol(s) else {
                outcome = Some(ParseOutcome::Error(format!("unknown gate symbol '{s}'")));
                return Ok(());
            };
            let (Some(bid_px), Some(bid_qty), Some(ask_px), Some(ask_qty)) = (
                parse_fixed_e8(bp),
                parse_fixed_e8(bq),
                parse_fixed_e8(ap),
                parse_fixed_e8(aq),
            ) else {
                outcome = Some(ParseOutcome::Error(format!(
                    "invalid gate book_ticker numbers b={} B={} a={} A={}",
                    String::from_utf8_lossy(bp),
                    String::from_utf8_lossy(bq),
                    String::from_utf8_lossy(ap),
                    String::from_utf8_lossy(aq),
                )));
                return Ok(());
            };
            timings.exchange_ts_ns = t.saturating_mul(1_000_000);
            out.push(NormalizedEvent {
                venue: VenueId::GateFutures,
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
        }
        _ => c.skip_value(),
    })?;

    cur.expect_eof()?;
    if !saw_result {
        return Err(FastJsonErr::NeedsFallback);
    }
    outcome.ok_or(FastJsonErr::NeedsFallback)
}

#[cold]
fn parse_gate_serde(
    bytes: &[u8],
    registry: &SymbolRegistry,
    timings: EventTimings,
    out: &mut Vec<NormalizedEvent>,
) -> ParseOutcome {
    let env: GateEnvelope<'_> = match serde_json::from_slice(bytes) {
        Ok(e) => e,
        Err(err) => return ParseOutcome::Error(format!("gate envelope: {err}")),
    };

    if let Some(err_val) = env.error
        && err_val.get() != "null"
    {
        return ParseOutcome::Error(format!("gate error: {}", err_val.get()));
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
