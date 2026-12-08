use std::time::Duration;

use mm_core::{
    EventTimings, MarketEvent, NormalizedEvent, Side, SymbolRegistry, VenueId, parse_fixed_e8,
};
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::adapter::{ParseOutcome, VenueAdapter};
use crate::venues::json_fast::{FastJsonErr, JsonCursor, parse_ascii_i64};

const OKX_PUBLIC_WS: &str = "wss://ws.okx.com/ws/v5/public";

/// OKX v5 Perpetual Swap adapter (`bbo-tbt` + `trades`).
pub struct OkxSwapAdapter;

#[derive(Deserialize)]
struct OkxEnvelope<'a> {
    #[serde(borrow)]
    event: Option<&'a str>,
    #[serde(borrow)]
    code: Option<&'a str>,
    #[serde(borrow)]
    msg: Option<&'a str>,
    arg: Option<OkxArg<'a>>,
    data: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct OkxArg<'a> {
    #[serde(borrow)]
    channel: &'a str,
    #[serde(borrow, rename = "instId")]
    inst_id: &'a str,
}

#[derive(Deserialize)]
struct OkxBboEntry<'a> {
    #[serde(borrow)]
    bids: Vec<[&'a str; 4]>,
    #[serde(borrow)]
    asks: Vec<[&'a str; 4]>,
    #[serde(borrow)]
    ts: &'a str,
    #[serde(rename = "seqId")]
    seq_id: u64,
}

#[derive(Deserialize)]
struct OkxTradeEntry<'a> {
    #[serde(borrow, rename = "instId")]
    inst_id: &'a str,
    #[serde(borrow, rename = "tradeId")]
    trade_id: &'a str,
    #[serde(borrow)]
    px: &'a str,
    #[serde(borrow)]
    sz: &'a str,
    #[serde(borrow)]
    side: &'a str,
    #[serde(borrow)]
    ts: &'a str,
}

impl VenueAdapter for OkxSwapAdapter {
    fn venue_id(&self) -> VenueId {
        VenueId::OkxSwap
    }

    fn ws_urls(&self, _symbols: &[String]) -> Vec<String> {
        vec![OKX_PUBLIC_WS.to_string()]
    }

    fn subscribe_messages(&self, symbols: &[String]) -> Vec<String> {
        let mut args = Vec::with_capacity(symbols.len() * 2);
        for sym in symbols {
            let inst_id = format!("{}-SWAP", sym.to_ascii_uppercase());
            args.push(format!(
                r#"{{"channel":"bbo-tbt","instId":"{inst_id}"}}"#
            ));
            args.push(format!(r#"{{"channel":"trades","instId":"{inst_id}"}}"#));
        }
        vec![format!(
            r#"{{"op":"subscribe","args":[{}]}}"#,
            args.join(",")
        )]
    }

    fn heartbeat_interval(&self) -> Option<Duration> {
        Some(Duration::from_secs(20))
    }

    fn ping_message(&self) -> Option<String> {
        Some("ping".to_string())
    }

    fn pong_response(&self, frame: &[u8]) -> Option<String> {
        if frame == b"ping" {
            Some("pong".to_string())
        } else {
            None
        }
    }

    fn parse_frame(
        &self,
        bytes: &[u8],
        registry: &SymbolRegistry,
        timings: EventTimings,
        out: &mut Vec<NormalizedEvent>,
    ) -> ParseOutcome {
        if bytes == b"pong" {
            return ParseOutcome::Control;
        }
        let start_len = out.len();
        match parse_okx_bbo_fast(bytes, registry, timings, out) {
            Ok(outcome) => outcome,
            Err(FastJsonErr::NeedsFallback | FastJsonErr::Syntax) => {
                out.truncate(start_len);
                parse_okx_serde(bytes, registry, timings, out)
            }
        }
    }
}

/// Zero-allocation single-pass fast path for OKX `bbo-tbt` frames (eliminates 3 Vec allocations).
#[inline]
fn parse_okx_bbo_fast(
    bytes: &[u8],
    registry: &SymbolRegistry,
    timings: EventTimings,
    out: &mut Vec<NormalizedEvent>,
) -> Result<ParseOutcome, FastJsonErr> {
    let mut cur = JsonCursor::new(bytes);
    let mut is_bbo = false;
    let mut inst_id: Option<&str> = None;
    let mut emitted = 0usize;
    let mut early_err: Option<ParseOutcome> = None;
    let mut saw_data = false;

    cur.read_object(|key, c| match key {
        b"event" => Err(FastJsonErr::NeedsFallback),
        b"arg" => c.read_object(|ak, ac| match ak {
            b"channel" => {
                if ac.read_raw_str()? != b"bbo-tbt" {
                    return Err(FastJsonErr::NeedsFallback);
                }
                is_bbo = true;
                Ok(())
            }
            b"instId" => {
                inst_id = Some(ac.read_str()?);
                Ok(())
            }
            _ => ac.skip_value(),
        }),
        b"data" => {
            if !is_bbo {
                return Err(FastJsonErr::NeedsFallback);
            }
            let Some(inst) = inst_id else {
                return Err(FastJsonErr::NeedsFallback);
            };
            let Some(symbol) = registry.resolve_venue_symbol(inst) else {
                early_err = Some(ParseOutcome::Error(format!("unknown okx instId '{inst}'")));
                return c.skip_value();
            };
            saw_data = true;

            c.read_array(|ec| {
                let mut bid_px_b: Option<&[u8]> = None;
                let mut bid_qty_b: Option<&[u8]> = None;
                let mut ask_px_b: Option<&[u8]> = None;
                let mut ask_qty_b: Option<&[u8]> = None;
                let mut ts_b: Option<&[u8]> = None;
                let mut seq_id: Option<u64> = None;

                ec.read_object(|dk, dc| match dk {
                    b"bids" => {
                        let mut first = true;
                        dc.read_array(|lc| {
                            if first {
                                first = false;
                                lc.expect_byte(b'[')?;
                                bid_px_b = Some(lc.read_raw_str()?);
                                lc.expect_byte(b',')?;
                                bid_qty_b = Some(lc.read_raw_str()?);
                                // Consume remaining 2 fields `[px, qty, _, numOrders]` (or any extras)
                                while lc.peek() == Some(b',') {
                                    lc.expect_byte(b',')?;
                                    lc.skip_value()?;
                                }
                                lc.expect_byte(b']')
                            } else {
                                lc.skip_value()
                            }
                        })
                    }
                    b"asks" => {
                        let mut first = true;
                        dc.read_array(|lc| {
                            if first {
                                first = false;
                                lc.expect_byte(b'[')?;
                                ask_px_b = Some(lc.read_raw_str()?);
                                lc.expect_byte(b',')?;
                                ask_qty_b = Some(lc.read_raw_str()?);
                                while lc.peek() == Some(b',') {
                                    lc.expect_byte(b',')?;
                                    lc.skip_value()?;
                                }
                                lc.expect_byte(b']')
                            } else {
                                lc.skip_value()
                            }
                        })
                    }
                    b"ts" => {
                        ts_b = Some(dc.read_raw_str()?);
                        Ok(())
                    }
                    b"seqId" => {
                        seq_id = Some(dc.read_u64()?);
                        Ok(())
                    }
                    _ => dc.skip_value(),
                })?;

                if early_err.is_some() {
                    return Ok(());
                }
                let (Some(ts_raw), Some(seq)) = (ts_b, seq_id) else {
                    return Err(FastJsonErr::NeedsFallback);
                };
                let (Some(bp), Some(bq), Some(ap), Some(aq)) =
                    (bid_px_b, bid_qty_b, ask_px_b, ask_qty_b)
                else {
                    return Ok(());
                };
                let (Some(bid_px), Some(bid_qty), Some(ask_px), Some(ask_qty)) = (
                    parse_fixed_e8(bp),
                    parse_fixed_e8(bq),
                    parse_fixed_e8(ap),
                    parse_fixed_e8(aq),
                ) else {
                    early_err = Some(ParseOutcome::Error(format!(
                        "invalid okx bbo numbers bid=[{}, {}] ask=[{}, {}]",
                        String::from_utf8_lossy(bp),
                        String::from_utf8_lossy(bq),
                        String::from_utf8_lossy(ap),
                        String::from_utf8_lossy(aq),
                    )));
                    return Ok(());
                };
                let Some(ts_ms) = parse_ascii_i64(ts_raw) else {
                    early_err = Some(ParseOutcome::Error(format!(
                        "invalid okx bbo ts '{}'",
                        String::from_utf8_lossy(ts_raw),
                    )));
                    return Ok(());
                };
                let mut e_timings = timings;
                e_timings.exchange_ts_ns = ts_ms.saturating_mul(1_000_000);
                out.push(NormalizedEvent {
                    venue: VenueId::OkxSwap,
                    symbol,
                    seq,
                    timings: e_timings,
                    payload: MarketEvent::Bbo {
                        bid_px,
                        bid_qty,
                        ask_px,
                        ask_qty,
                    },
                });
                emitted += 1;
                Ok(())
            })
        }
        _ => c.skip_value(),
    })?;

    cur.expect_eof()?;
    if let Some(err) = early_err {
        return Ok(err);
    }
    if !saw_data {
        return Err(FastJsonErr::NeedsFallback);
    }
    Ok(ParseOutcome::Events(emitted))
}

#[cold]
fn parse_okx_serde(
    bytes: &[u8],
    registry: &SymbolRegistry,
    timings: EventTimings,
    out: &mut Vec<NormalizedEvent>,
) -> ParseOutcome {
    let env: OkxEnvelope<'_> = match serde_json::from_slice(bytes) {
        Ok(e) => e,
        Err(err) => return ParseOutcome::Error(format!("okx envelope: {err}")),
    };

    if let Some(event) = env.event {
        if event == "error" {
            return ParseOutcome::Error(format!(
                "okx error code={} msg={}",
                env.code.unwrap_or(""),
                env.msg.unwrap_or("")
            ));
        }
        return ParseOutcome::Control;
    }

    let Some(arg) = env.arg else {
        return ParseOutcome::Error("okx frame missing arg".to_string());
    };
    let Some(raw_data) = env.data else {
        return ParseOutcome::Error(format!("okx channel '{}' missing data", arg.channel));
    };

    match arg.channel {
        "bbo-tbt" => {
            let entries: Vec<OkxBboEntry<'_>> = match serde_json::from_str(raw_data.get()) {
                Ok(e) => e,
                Err(err) => return ParseOutcome::Error(format!("okx bbo-tbt: {err}")),
            };
            let Some(symbol) = registry.resolve_venue_symbol(arg.inst_id) else {
                return ParseOutcome::Error(format!("unknown okx instId '{}'", arg.inst_id));
            };
            let mut emitted = 0usize;
            for entry in entries {
                let (Some(bid), Some(ask)) = (entry.bids.first(), entry.asks.first()) else {
                    continue;
                };
                let (Some(bid_px), Some(bid_qty), Some(ask_px), Some(ask_qty)) = (
                    parse_fixed_e8(bid[0].as_bytes()),
                    parse_fixed_e8(bid[1].as_bytes()),
                    parse_fixed_e8(ask[0].as_bytes()),
                    parse_fixed_e8(ask[1].as_bytes()),
                ) else {
                    return ParseOutcome::Error(format!(
                        "invalid okx bbo numbers bid={:?} ask={:?}",
                        bid, ask
                    ));
                };
                let ts_ms = match entry.ts.parse::<i64>() {
                    Ok(v) => v,
                    Err(err) => {
                        return ParseOutcome::Error(format!(
                            "invalid okx bbo ts '{}': {err}",
                            entry.ts
                        ));
                    }
                };
                let mut e_timings = timings;
                e_timings.exchange_ts_ns = ts_ms.saturating_mul(1_000_000);
                out.push(NormalizedEvent {
                    venue: VenueId::OkxSwap,
                    symbol,
                    seq: entry.seq_id,
                    timings: e_timings,
                    payload: MarketEvent::Bbo {
                        bid_px,
                        bid_qty,
                        ask_px,
                        ask_qty,
                    },
                });
                emitted += 1;
            }
            ParseOutcome::Events(emitted)
        }
        "trades" => {
            let entries: Vec<OkxTradeEntry<'_>> = match serde_json::from_str(raw_data.get()) {
                Ok(e) => e,
                Err(err) => return ParseOutcome::Error(format!("okx trades: {err}")),
            };
            let mut emitted = 0usize;
            for tr in entries {
                let Some(symbol) = registry.resolve_venue_symbol(tr.inst_id) else {
                    return ParseOutcome::Error(format!("unknown okx instId '{}'", tr.inst_id));
                };
                let (Some(price), Some(qty)) = (
                    parse_fixed_e8(tr.px.as_bytes()),
                    parse_fixed_e8(tr.sz.as_bytes()),
                ) else {
                    return ParseOutcome::Error(format!(
                        "invalid okx trade numbers px={} sz={}",
                        tr.px, tr.sz
                    ));
                };
                let trade_id = match tr.trade_id.parse::<u64>() {
                    Ok(id) => id,
                    Err(err) => {
                        return ParseOutcome::Error(format!(
                            "invalid okx tradeId '{}': {err}",
                            tr.trade_id
                        ));
                    }
                };
                let ts_ms = match tr.ts.parse::<i64>() {
                    Ok(v) => v,
                    Err(err) => {
                        return ParseOutcome::Error(format!(
                            "invalid okx trade ts '{}': {err}",
                            tr.ts
                        ));
                    }
                };
                let aggressor_side = match tr.side {
                    "buy" => Side::Bid,
                    "sell" => Side::Ask,
                    other => {
                        return ParseOutcome::Error(format!(
                            "unknown okx trade side '{other}'"
                        ));
                    }
                };
                let mut e_timings = timings;
                e_timings.exchange_ts_ns = ts_ms.saturating_mul(1_000_000);
                out.push(NormalizedEvent {
                    venue: VenueId::OkxSwap,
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
        }
        other => ParseOutcome::Error(format!("unexpected okx channel '{other}'")),
    }
}
