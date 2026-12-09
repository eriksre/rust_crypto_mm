use std::time::Duration;

use mm_core::{
    EventTimings, MarketEvent, NormalizedEvent, Side, SymbolRegistry, VenueId, parse_fixed_e8,
};
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::adapter::{ParseOutcome, VenueAdapter};
use crate::venues::json_fast::{FastJsonErr, JsonCursor};

/// `stream.bytick.com` (distinct CloudFront distribution) beat `stream.bybit.com` 91.5% vs 8.5% of
/// contested ticks in a live Tokyo `apne1-az4` IP-fanout race (Squad 2, `tokyo_ws_race_bybit.json`).
const BYBIT_LINEAR_WS: &str = "wss://stream.bytick.com/v5/public/linear";

/// Hosts serving identical `/v5/public/linear` streams, fastest measured first.
const BYBIT_LINEAR_HOST_POOL: &[&str] = &["stream.bytick.com", "stream.bybit.com"];

/// Bybit v5 USDT Linear Perpetuals adapter (`orderbook.1` + `publicTrade`).
pub struct BybitLinearAdapter;

#[derive(Deserialize)]
struct BybitEnvelope<'a> {
    #[serde(borrow)]
    op: Option<&'a str>,
    success: Option<bool>,
    #[serde(borrow)]
    ret_msg: Option<&'a str>,
    #[serde(borrow)]
    topic: Option<&'a str>,
    ts: Option<i64>,
    cts: Option<i64>,
    data: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct BybitOrderbookData<'a> {
    #[serde(borrow)]
    s: &'a str,
    #[serde(borrow, default)]
    b: Vec<[&'a str; 2]>,
    #[serde(borrow, default)]
    a: Vec<[&'a str; 2]>,
    #[serde(default)]
    seq: u64,
    #[serde(default)]
    u: u64,
}

#[derive(Deserialize)]
struct BybitTrade<'a> {
    #[serde(rename = "T")]
    trade_ms: i64,
    #[serde(borrow)]
    s: &'a str,
    #[serde(borrow, rename = "S")]
    side: &'a str,
    #[serde(borrow)]
    v: &'a str,
    #[serde(borrow)]
    p: &'a str,
    #[serde(borrow)]
    i: &'a str,
}

#[inline]
fn parse_or_hash_id(raw: &str) -> u64 {
    if let Ok(n) = raw.parse::<u64>() {
        return n;
    }
    const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const FNV_PRIME: u64 = 0x0100_0000_01b3;
    let mut h = FNV_OFFSET;
    for &b in raw.as_bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(FNV_PRIME);
    }
    h
}

impl VenueAdapter for BybitLinearAdapter {
    fn venue_id(&self) -> VenueId {
        VenueId::BybitLinear
    }

    fn ws_urls(&self, _symbols: &[String]) -> Vec<String> {
        vec![BYBIT_LINEAR_WS.to_string()]
    }

    fn ws_host_pool(&self) -> &'static [&'static str] {
        BYBIT_LINEAR_HOST_POOL
    }

    fn subscribe_messages(&self, symbols: &[String]) -> Vec<String> {
        let mut args = Vec::with_capacity(symbols.len() * 2);
        for sym in symbols {
            let compact = sym.replace('-', "").to_ascii_uppercase();
            args.push(format!("\"orderbook.1.{compact}\""));
            args.push(format!("\"publicTrade.{compact}\""));
        }
        vec![format!(r#"{{"op":"subscribe","args":[{}]}}"#, args.join(","))]
    }

    fn heartbeat_interval(&self) -> Option<Duration> {
        Some(Duration::from_secs(20))
    }

    fn ping_message(&self) -> Option<String> {
        Some(r#"{"op":"ping"}"#.to_string())
    }

    fn parse_frame(
        &self,
        bytes: &[u8],
        registry: &SymbolRegistry,
        timings: EventTimings,
        out: &mut Vec<NormalizedEvent>,
    ) -> ParseOutcome {
        let start_len = out.len();
        match parse_bybit_orderbook1_fast(bytes, registry, timings, out) {
            Ok(outcome) => outcome,
            Err(FastJsonErr::NeedsFallback | FastJsonErr::Syntax) => {
                out.truncate(start_len);
                parse_bybit_serde(bytes, registry, timings, out)
            }
        }
    }
}

/// Zero-allocation single-pass fast path for Bybit `orderbook.1.*` frames.
#[inline]
fn parse_bybit_orderbook1_fast(
    bytes: &[u8],
    registry: &SymbolRegistry,
    mut timings: EventTimings,
    out: &mut Vec<NormalizedEvent>,
) -> Result<ParseOutcome, FastJsonErr> {
    let mut cur = JsonCursor::new(bytes);
    let mut topic: Option<&[u8]> = None;
    let mut ts: Option<i64> = None;
    let mut cts: Option<i64> = None;
    let mut saw_data = false;

    let mut sym_str: Option<&str> = None;
    let mut seq: u64 = 0;
    let mut u_val: u64 = 0;
    let mut best_bid: Option<(i64, i64)> = None;
    let mut first_bid_zero: Option<(i64, i64)> = None;
    let mut best_ask: Option<(i64, i64)> = None;
    let mut first_ask_zero: Option<(i64, i64)> = None;
    let mut num_error: Option<ParseOutcome> = None;

    cur.read_object(|key, c| match key {
        b"op" => Err(FastJsonErr::NeedsFallback),
        b"topic" => {
            let t = c.read_raw_str()?;
            if !t.starts_with(b"orderbook.1.") {
                return Err(FastJsonErr::NeedsFallback);
            }
            topic = Some(t);
            Ok(())
        }
        b"ts" => {
            ts = Some(c.read_i64()?);
            Ok(())
        }
        b"cts" => {
            cts = Some(c.read_i64()?);
            Ok(())
        }
        b"data" => {
            if topic.is_none() {
                return Err(FastJsonErr::NeedsFallback);
            }
            saw_data = true;
            c.read_object(|dk, dc| match dk {
                b"s" => {
                    sym_str = Some(dc.read_str()?);
                    Ok(())
                }
                b"seq" => {
                    seq = dc.read_u64()?;
                    Ok(())
                }
                b"u" => {
                    u_val = dc.read_u64()?;
                    Ok(())
                }
                b"b" => dc.read_array(|ac| {
                    ac.expect_byte(b'[')?;
                    let px_b = ac.read_raw_str()?;
                    ac.expect_byte(b',')?;
                    let qty_b = ac.read_raw_str()?;
                    ac.expect_byte(b']')?;
                    if num_error.is_none() {
                        if let (Some(px), Some(qty)) =
                            (parse_fixed_e8(px_b), parse_fixed_e8(qty_b))
                        {
                            if qty > 0 {
                                best_bid = Some((px, qty));
                            } else if first_bid_zero.is_none() {
                                first_bid_zero = Some((px, qty));
                            }
                        } else {
                            num_error = Some(ParseOutcome::Error(format!(
                                "invalid bybit bid level [{}, {}]",
                                String::from_utf8_lossy(px_b),
                                String::from_utf8_lossy(qty_b),
                            )));
                        }
                    }
                    Ok(())
                }),
                b"a" => dc.read_array(|ac| {
                    ac.expect_byte(b'[')?;
                    let px_b = ac.read_raw_str()?;
                    ac.expect_byte(b',')?;
                    let qty_b = ac.read_raw_str()?;
                    ac.expect_byte(b']')?;
                    if num_error.is_none() {
                        if let (Some(px), Some(qty)) =
                            (parse_fixed_e8(px_b), parse_fixed_e8(qty_b))
                        {
                            if qty > 0 {
                                best_ask = Some((px, qty));
                            } else if first_ask_zero.is_none() {
                                first_ask_zero = Some((px, qty));
                            }
                        } else {
                            num_error = Some(ParseOutcome::Error(format!(
                                "invalid bybit ask level [{}, {}]",
                                String::from_utf8_lossy(px_b),
                                String::from_utf8_lossy(qty_b),
                            )));
                        }
                    }
                    Ok(())
                }),
                _ => dc.skip_value(),
            })
        }
        _ => c.skip_value(),
    })?;

    cur.expect_eof()?;

    if let Some(err) = num_error {
        return Ok(err);
    }
    if !saw_data {
        return Err(FastJsonErr::NeedsFallback);
    }
    let Some(s) = sym_str else {
        return Err(FastJsonErr::NeedsFallback);
    };
    let Some(symbol) = registry.resolve_venue_symbol(s) else {
        return Ok(ParseOutcome::Error(format!("unknown bybit symbol '{s}'")));
    };
    let ts_ms = cts.or(ts).unwrap_or(0);
    timings.exchange_ts_ns = ts_ms.saturating_mul(1_000_000);
    let final_seq = if seq > 0 { seq } else { u_val };

    match (best_bid, best_ask) {
        (Some((bid_px, bid_qty)), Some((ask_px, ask_qty))) => {
            out.push(NormalizedEvent {
                venue: VenueId::BybitLinear,
                symbol,
                seq: final_seq,
                timings,
                payload: MarketEvent::Bbo {
                    bid_px,
                    bid_qty,
                    ask_px,
                    ask_qty,
                },
            });
            Ok(ParseOutcome::Events(1))
        }
        (Some((price, qty)), None) => {
            out.push(NormalizedEvent {
                venue: VenueId::BybitLinear,
                symbol,
                seq: final_seq,
                timings,
                payload: MarketEvent::BookDelta {
                    side: Side::Bid,
                    price,
                    qty,
                    is_last_in_batch: true,
                },
            });
            Ok(ParseOutcome::Events(1))
        }
        (None, Some((price, qty))) => {
            out.push(NormalizedEvent {
                venue: VenueId::BybitLinear,
                symbol,
                seq: final_seq,
                timings,
                payload: MarketEvent::BookDelta {
                    side: Side::Ask,
                    price,
                    qty,
                    is_last_in_batch: true,
                },
            });
            Ok(ParseOutcome::Events(1))
        }
        (None, None) => {
            if let Some((price, qty)) = first_bid_zero {
                out.push(NormalizedEvent {
                    venue: VenueId::BybitLinear,
                    symbol,
                    seq: final_seq,
                    timings,
                    payload: MarketEvent::BookDelta {
                        side: Side::Bid,
                        price,
                        qty,
                        is_last_in_batch: true,
                    },
                });
                Ok(ParseOutcome::Events(1))
            } else if let Some((price, qty)) = first_ask_zero {
                out.push(NormalizedEvent {
                    venue: VenueId::BybitLinear,
                    symbol,
                    seq: final_seq,
                    timings,
                    payload: MarketEvent::BookDelta {
                        side: Side::Ask,
                        price,
                        qty,
                        is_last_in_batch: true,
                    },
                });
                Ok(ParseOutcome::Events(1))
            } else {
                Ok(ParseOutcome::Control)
            }
        }
    }
}

#[cold]
fn parse_bybit_serde(
    bytes: &[u8],
    registry: &SymbolRegistry,
    mut timings: EventTimings,
    out: &mut Vec<NormalizedEvent>,
) -> ParseOutcome {
    let env: BybitEnvelope<'_> = match serde_json::from_slice(bytes) {
        Ok(e) => e,
        Err(err) => return ParseOutcome::Error(format!("bybit envelope: {err}")),
    };

    if let Some(op) = env.op {
        if env.success == Some(false) {
            return ParseOutcome::Error(format!(
                "bybit op '{op}' failed: {}",
                env.ret_msg.unwrap_or("unknown")
            ));
        }
        return ParseOutcome::Control;
    }
    if env.ret_msg == Some("pong") {
        return ParseOutcome::Control;
    }

    let Some(topic) = env.topic else {
        return ParseOutcome::Error("bybit frame missing topic and op".to_string());
    };
    let Some(raw_data) = env.data else {
        return ParseOutcome::Error(format!("bybit topic '{topic}' missing data"));
    };

    if topic.starts_with("orderbook.1.") {
        let ob: BybitOrderbookData<'_> = match serde_json::from_str(raw_data.get()) {
            Ok(d) => d,
            Err(err) => return ParseOutcome::Error(format!("bybit orderbook.1: {err}")),
        };
        let Some(symbol) = registry.resolve_venue_symbol(ob.s) else {
            return ParseOutcome::Error(format!("unknown bybit symbol '{}'", ob.s));
        };
        let ts_ms = env.cts.or(env.ts).unwrap_or(0);
        timings.exchange_ts_ns = ts_ms.saturating_mul(1_000_000);
        let seq = if ob.seq > 0 { ob.seq } else { ob.u };

        let mut best_bid: Option<(i64, i64)> = None;
        let mut first_bid_zero: Option<(i64, i64)> = None;
        for [px_s, qty_s] in &ob.b {
            let (Some(px), Some(qty)) = (
                parse_fixed_e8(px_s.as_bytes()),
                parse_fixed_e8(qty_s.as_bytes()),
            ) else {
                return ParseOutcome::Error(format!("invalid bybit bid level [{px_s}, {qty_s}]"));
            };
            if qty > 0 {
                best_bid = Some((px, qty));
            } else if first_bid_zero.is_none() {
                first_bid_zero = Some((px, qty));
            }
        }

        let mut best_ask: Option<(i64, i64)> = None;
        let mut first_ask_zero: Option<(i64, i64)> = None;
        for [px_s, qty_s] in &ob.a {
            let (Some(px), Some(qty)) = (
                parse_fixed_e8(px_s.as_bytes()),
                parse_fixed_e8(qty_s.as_bytes()),
            ) else {
                return ParseOutcome::Error(format!("invalid bybit ask level [{px_s}, {qty_s}]"));
            };
            if qty > 0 {
                best_ask = Some((px, qty));
            } else if first_ask_zero.is_none() {
                first_ask_zero = Some((px, qty));
            }
        }

        match (best_bid, best_ask) {
            (Some((bid_px, bid_qty)), Some((ask_px, ask_qty))) => {
                out.push(NormalizedEvent {
                    venue: VenueId::BybitLinear,
                    symbol,
                    seq,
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
            (Some((price, qty)), None) => {
                out.push(NormalizedEvent {
                    venue: VenueId::BybitLinear,
                    symbol,
                    seq,
                    timings,
                    payload: MarketEvent::BookDelta {
                        side: Side::Bid,
                        price,
                        qty,
                        is_last_in_batch: true,
                    },
                });
                ParseOutcome::Events(1)
            }
            (None, Some((price, qty))) => {
                out.push(NormalizedEvent {
                    venue: VenueId::BybitLinear,
                    symbol,
                    seq,
                    timings,
                    payload: MarketEvent::BookDelta {
                        side: Side::Ask,
                        price,
                        qty,
                        is_last_in_batch: true,
                    },
                });
                ParseOutcome::Events(1)
            }
            (None, None) => {
                if let Some((price, qty)) = first_bid_zero {
                    out.push(NormalizedEvent {
                        venue: VenueId::BybitLinear,
                        symbol,
                        seq,
                        timings,
                        payload: MarketEvent::BookDelta {
                            side: Side::Bid,
                            price,
                            qty,
                            is_last_in_batch: true,
                        },
                    });
                    ParseOutcome::Events(1)
                } else if let Some((price, qty)) = first_ask_zero {
                    out.push(NormalizedEvent {
                        venue: VenueId::BybitLinear,
                        symbol,
                        seq,
                        timings,
                        payload: MarketEvent::BookDelta {
                            side: Side::Ask,
                            price,
                            qty,
                            is_last_in_batch: true,
                        },
                    });
                    ParseOutcome::Events(1)
                } else {
                    ParseOutcome::Control
                }
            }
        }
    } else if topic.starts_with("publicTrade.") {
        let trades: Vec<BybitTrade<'_>> = match serde_json::from_str(raw_data.get()) {
            Ok(t) => t,
            Err(err) => return ParseOutcome::Error(format!("bybit publicTrade: {err}")),
        };
        let mut emitted = 0usize;
        for tr in trades {
            let Some(symbol) = registry.resolve_venue_symbol(tr.s) else {
                return ParseOutcome::Error(format!("unknown bybit symbol '{}'", tr.s));
            };
            let (Some(price), Some(qty)) = (
                parse_fixed_e8(tr.p.as_bytes()),
                parse_fixed_e8(tr.v.as_bytes()),
            ) else {
                return ParseOutcome::Error(format!(
                    "invalid bybit trade numbers p={} v={}",
                    tr.p, tr.v
                ));
            };
            let aggressor_side = match tr.side {
                "Buy" => Side::Bid,
                "Sell" => Side::Ask,
                other => {
                    return ParseOutcome::Error(format!("unknown bybit trade side '{other}'"));
                }
            };
            let mut t_timings = timings;
            t_timings.exchange_ts_ns = tr.trade_ms.saturating_mul(1_000_000);
            out.push(NormalizedEvent {
                venue: VenueId::BybitLinear,
                symbol,
                seq: 0,
                timings: t_timings,
                payload: MarketEvent::Trade {
                    price,
                    qty,
                    aggressor_side,
                    trade_id: parse_or_hash_id(tr.i),
                },
            });
            emitted += 1;
        }
        ParseOutcome::Events(emitted)
    } else {
        ParseOutcome::Error(format!("unexpected bybit topic '{topic}'"))
    }
}
