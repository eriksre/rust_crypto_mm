use std::time::Duration;

use mm_core::{
    BookLevel, EventTimings, MarketEvent, NormalizedEvent, Side, SymbolRegistry, VenueId,
    parse_fixed_e8,
};
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::adapter::{ParseOutcome, VenueAdapter};

const BITGET_PUBLIC_WS: &str = "wss://ws.bitget.com/v2/ws/public";

/// Bitget v2 USDT-FUTURES adapter (`books1` + `trade`).
pub struct BitgetFuturesAdapter;

#[derive(Deserialize)]
struct BitgetEnvelope<'a> {
    #[serde(borrow)]
    event: Option<&'a str>,
    #[serde(borrow)]
    code: Option<&'a str>,
    #[serde(borrow)]
    msg: Option<&'a str>,
    arg: Option<BitgetArg<'a>>,
    data: Option<&'a RawValue>,
    ts: Option<i64>,
}

#[derive(Deserialize)]
struct BitgetArg<'a> {
    #[serde(borrow)]
    channel: &'a str,
    #[serde(borrow, rename = "instId")]
    inst_id: &'a str,
}

#[derive(Deserialize)]
struct BitgetBookEntry<'a> {
    #[serde(borrow, default)]
    bids: Vec<[&'a str; 2]>,
    #[serde(borrow, default)]
    asks: Vec<[&'a str; 2]>,
    #[serde(borrow)]
    ts: Option<&'a str>,
    #[serde(default)]
    seq: u64,
}

#[derive(Deserialize)]
struct BitgetTradeEntry<'a> {
    #[serde(borrow)]
    ts: &'a str,
    #[serde(borrow)]
    price: &'a str,
    #[serde(borrow)]
    size: &'a str,
    #[serde(borrow)]
    side: &'a str,
    #[serde(borrow, rename = "tradeId")]
    trade_id: &'a str,
}

impl VenueAdapter for BitgetFuturesAdapter {
    fn venue_id(&self) -> VenueId {
        VenueId::BitgetFutures
    }

    fn ws_urls(&self, _symbols: &[String]) -> Vec<String> {
        vec![BITGET_PUBLIC_WS.to_string()]
    }

    fn subscribe_messages(&self, symbols: &[String]) -> Vec<String> {
        let mut args = Vec::with_capacity(symbols.len() * 2);
        for sym in symbols {
            let inst_id = sym.replace('-', "").to_ascii_uppercase();
            args.push(format!(
                r#"{{"instType":"USDT-FUTURES","channel":"books1","instId":"{inst_id}"}}"#
            ));
            args.push(format!(
                r#"{{"instType":"USDT-FUTURES","channel":"trade","instId":"{inst_id}"}}"#
            ));
        }
        vec![format!(
            r#"{{"op":"subscribe","args":[{}]}}"#,
            args.join(",")
        )]
    }

    fn heartbeat_interval(&self) -> Option<Duration> {
        Some(Duration::from_secs(25))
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

        let env: BitgetEnvelope<'_> = match serde_json::from_slice(bytes) {
            Ok(e) => e,
            Err(err) => return ParseOutcome::Error(format!("bitget envelope: {err}")),
        };

        if let Some(event) = env.event {
            if event == "error" {
                return ParseOutcome::Error(format!(
                    "bitget error code={} msg={}",
                    env.code.unwrap_or(""),
                    env.msg.unwrap_or("")
                ));
            }
            return ParseOutcome::Control;
        }

        let Some(arg) = env.arg else {
            return ParseOutcome::Error("bitget frame missing arg".to_string());
        };
        let Some(raw_data) = env.data else {
            return ParseOutcome::Error(format!("bitget channel '{}' missing data", arg.channel));
        };
        let Some(symbol) = registry.resolve_venue_symbol(arg.inst_id) else {
            return ParseOutcome::Error(format!("unknown bitget instId '{}'", arg.inst_id));
        };

        match arg.channel {
            "books1" => {
                let entries: Vec<BitgetBookEntry<'_>> = match serde_json::from_str(raw_data.get()) {
                    Ok(e) => e,
                    Err(err) => return ParseOutcome::Error(format!("bitget books1: {err}")),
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
                            "invalid bitget books1 numbers bid={:?} ask={:?}",
                            bid, ask
                        ));
                    };
                    let ts_ms = match entry.ts {
                        Some(s) => match s.parse::<i64>() {
                            Ok(v) => v,
                            Err(err) => {
                                return ParseOutcome::Error(format!(
                                    "invalid bitget books1 ts '{s}': {err}"
                                ));
                            }
                        },
                        None => env.ts.unwrap_or(0),
                    };
                    let mut e_timings = timings;
                    e_timings.exchange_ts_ns = ts_ms.saturating_mul(1_000_000);
                    out.push(NormalizedEvent {
                        venue: VenueId::BitgetFutures,
                        symbol,
                        seq: entry.seq,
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
            "books5" => {
                let entries: Vec<BitgetBookEntry<'_>> = match serde_json::from_str(raw_data.get()) {
                    Ok(e) => e,
                    Err(err) => return ParseOutcome::Error(format!("bitget books5: {err}")),
                };
                let mut emitted = 0usize;
                for entry in entries {
                    let mut bids = Vec::with_capacity(entry.bids.len());
                    for [px_s, qty_s] in &entry.bids {
                        let (Some(price), Some(qty)) = (
                            parse_fixed_e8(px_s.as_bytes()),
                            parse_fixed_e8(qty_s.as_bytes()),
                        ) else {
                            return ParseOutcome::Error(format!(
                                "invalid bitget books5 bid [{px_s}, {qty_s}]"
                            ));
                        };
                        bids.push(BookLevel::new(price, qty));
                    }
                    let mut asks = Vec::with_capacity(entry.asks.len());
                    for [px_s, qty_s] in &entry.asks {
                        let (Some(price), Some(qty)) = (
                            parse_fixed_e8(px_s.as_bytes()),
                            parse_fixed_e8(qty_s.as_bytes()),
                        ) else {
                            return ParseOutcome::Error(format!(
                                "invalid bitget books5 ask [{px_s}, {qty_s}]"
                            ));
                        };
                        asks.push(BookLevel::new(price, qty));
                    }
                    let ts_ms = match entry.ts {
                        Some(s) => s.parse::<i64>().unwrap_or(env.ts.unwrap_or(0)),
                        None => env.ts.unwrap_or(0),
                    };
                    let mut e_timings = timings;
                    e_timings.exchange_ts_ns = ts_ms.saturating_mul(1_000_000);
                    out.push(NormalizedEvent {
                        venue: VenueId::BitgetFutures,
                        symbol,
                        seq: entry.seq,
                        timings: e_timings,
                        payload: MarketEvent::BookSnapshot { bids, asks },
                    });
                    emitted += 1;
                }
                ParseOutcome::Events(emitted)
            }
            "trade" => {
                let entries: Vec<BitgetTradeEntry<'_>> = match serde_json::from_str(raw_data.get()) {
                    Ok(e) => e,
                    Err(err) => return ParseOutcome::Error(format!("bitget trade: {err}")),
                };
                let mut emitted = 0usize;
                for tr in entries {
                    let (Some(price), Some(qty)) = (
                        parse_fixed_e8(tr.price.as_bytes()),
                        parse_fixed_e8(tr.size.as_bytes()),
                    ) else {
                        return ParseOutcome::Error(format!(
                            "invalid bitget trade numbers price={} size={}",
                            tr.price, tr.size
                        ));
                    };
                    let trade_id = match tr.trade_id.parse::<u64>() {
                        Ok(id) => id,
                        Err(err) => {
                            return ParseOutcome::Error(format!(
                                "invalid bitget tradeId '{}': {err}",
                                tr.trade_id
                            ));
                        }
                    };
                    let ts_ms = match tr.ts.parse::<i64>() {
                        Ok(v) => v,
                        Err(err) => {
                            return ParseOutcome::Error(format!(
                                "invalid bitget trade ts '{}': {err}",
                                tr.ts
                            ));
                        }
                    };
                    let aggressor_side = match tr.side {
                        "buy" => Side::Bid,
                        "sell" => Side::Ask,
                        other => {
                            return ParseOutcome::Error(format!(
                                "unknown bitget trade side '{other}'"
                            ));
                        }
                    };
                    let mut e_timings = timings;
                    e_timings.exchange_ts_ns = ts_ms.saturating_mul(1_000_000);
                    out.push(NormalizedEvent {
                        venue: VenueId::BitgetFutures,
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
            other => ParseOutcome::Error(format!("unexpected bitget channel '{other}'")),
        }
    }
}
