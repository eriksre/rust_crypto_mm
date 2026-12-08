use std::time::Duration;

use mm_core::{
    BookLevel, EventTimings, MarketEvent, NormalizedEvent, Side, SymbolRegistry, VenueId,
};
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::adapter::{ParseOutcome, VenueAdapter};
use crate::venues::{parse_or_hash_raw_id, parse_raw_fixed_e8};

const MEXC_FUTURES_WS: &str = "wss://contract.mexc.com/edge";

/// MEXC Futures adapter (`sub.ticker` + `sub.depth` + `sub.deal`).
pub struct MexcFuturesAdapter;

#[derive(Deserialize)]
struct MexcEnvelope<'a> {
    #[serde(borrow)]
    channel: &'a str,
    #[serde(borrow)]
    symbol: Option<&'a str>,
    data: Option<&'a RawValue>,
    ts: Option<i64>,
}

#[derive(Deserialize)]
struct MexcDepthData<'a> {
    cts: Option<i64>,
    #[serde(borrow, default)]
    bids: Vec<[&'a RawValue; 3]>,
    #[serde(borrow, default)]
    asks: Vec<[&'a RawValue; 3]>,
    #[serde(default)]
    version: u64,
}

#[derive(Deserialize)]
struct MexcDeal<'a> {
    #[serde(borrow)]
    p: &'a RawValue,
    #[serde(borrow)]
    v: &'a RawValue,
    /// `1` = buy aggressor, `2` = sell aggressor.
    #[serde(rename = "T")]
    side: u8,
    /// Trade time (ms).
    t: i64,
    /// Trade ID (string or numeric).
    #[serde(borrow)]
    i: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct MexcTicker<'a> {
    #[serde(borrow)]
    symbol: Option<&'a str>,
    bid1: Option<&'a RawValue>,
    ask1: Option<&'a RawValue>,
    #[serde(rename = "fairPrice")]
    fair_price: Option<&'a RawValue>,
    #[serde(rename = "indexPrice")]
    index_price: Option<&'a RawValue>,
    #[serde(rename = "fundingRate")]
    funding_rate: Option<&'a RawValue>,
    timestamp: Option<i64>,
}

impl VenueAdapter for MexcFuturesAdapter {
    fn venue_id(&self) -> VenueId {
        VenueId::MexcFutures
    }

    fn ws_urls(&self, _symbols: &[String]) -> Vec<String> {
        vec![MEXC_FUTURES_WS.to_string()]
    }

    fn subscribe_messages(&self, symbols: &[String]) -> Vec<String> {
        let mut msgs = Vec::with_capacity(symbols.len() * 3);
        for sym in symbols {
            let mexc_sym = sym.replace('-', "_").to_ascii_uppercase();
            msgs.push(format!(
                r#"{{"method":"sub.ticker","param":{{"symbol":"{mexc_sym}"}}}}"#
            ));
            msgs.push(format!(
                r#"{{"method":"sub.depth.full","param":{{"symbol":"{mexc_sym}","limit":5}}}}"#
            ));
            msgs.push(format!(
                r#"{{"method":"sub.deal","param":{{"symbol":"{mexc_sym}"}}}}"#
            ));
        }
        msgs
    }

    fn heartbeat_interval(&self) -> Option<Duration> {
        Some(Duration::from_secs(15))
    }

    fn ping_message(&self) -> Option<String> {
        Some(r#"{"method":"ping"}"#.to_string())
    }

    fn parse_frame(
        &self,
        bytes: &[u8],
        registry: &SymbolRegistry,
        timings: EventTimings,
        out: &mut Vec<NormalizedEvent>,
    ) -> ParseOutcome {
        let env: MexcEnvelope<'_> = match serde_json::from_slice(bytes) {
            Ok(e) => e,
            Err(err) => return ParseOutcome::Error(format!("mexc envelope: {err}")),
        };

        if env.channel == "pong"
            || env.channel.starts_with("rs.sub.")
            || env.channel.starts_with("rs.unsub.")
        {
            return ParseOutcome::Control;
        }
        if env.channel == "rs.error" {
            let detail = env.data.map(|d| d.get()).unwrap_or("unknown");
            return ParseOutcome::Error(format!("mexc rs.error: {detail}"));
        }

        let Some(raw_data) = env.data else {
            return ParseOutcome::Error(format!("mexc channel '{}' missing data", env.channel));
        };

        match env.channel {
            "push.depth" => {
                let Some(raw_sym) = env.symbol else {
                    return ParseOutcome::Error("mexc push.depth missing symbol".to_string());
                };
                let Some(symbol) = registry.resolve_venue_symbol(raw_sym) else {
                    return ParseOutcome::Error(format!("unknown mexc symbol '{raw_sym}'"));
                };
                let depth: MexcDepthData<'_> = match serde_json::from_str(raw_data.get()) {
                    Ok(d) => d,
                    Err(err) => return ParseOutcome::Error(format!("mexc push.depth: {err}")),
                };
                let ts_ms = depth.cts.or(env.ts).unwrap_or(0);
                let mut e_timings = timings;
                e_timings.exchange_ts_ns = ts_ms.saturating_mul(1_000_000);

                let total = depth.bids.len() + depth.asks.len();
                if total == 0 {
                    return ParseOutcome::Control;
                }

                let mut emitted = 0usize;
                for [px_raw, qty_raw, _cnt] in &depth.bids {
                    let (Some(price), Some(qty)) =
                        (parse_raw_fixed_e8(px_raw), parse_raw_fixed_e8(qty_raw))
                    else {
                        return ParseOutcome::Error(format!(
                            "invalid mexc depth bid [{}, {}]",
                            px_raw.get(),
                            qty_raw.get()
                        ));
                    };
                    emitted += 1;
                    // Multi-level incremental deltas share one version; use seq=0 so each
                    // (side, price, qty) deduplicates cleanly via (exchange_ts_ns, payload_hash).
                    out.push(NormalizedEvent {
                        venue: VenueId::MexcFutures,
                        symbol,
                        seq: 0,
                        timings: e_timings,
                        payload: MarketEvent::BookDelta {
                            side: Side::Bid,
                            price,
                            qty,
                            is_last_in_batch: emitted == total,
                        },
                    });
                }
                for [px_raw, qty_raw, _cnt] in &depth.asks {
                    let (Some(price), Some(qty)) =
                        (parse_raw_fixed_e8(px_raw), parse_raw_fixed_e8(qty_raw))
                    else {
                        return ParseOutcome::Error(format!(
                            "invalid mexc depth ask [{}, {}]",
                            px_raw.get(),
                            qty_raw.get()
                        ));
                    };
                    emitted += 1;
                    out.push(NormalizedEvent {
                        venue: VenueId::MexcFutures,
                        symbol,
                        seq: 0,
                        timings: e_timings,
                        payload: MarketEvent::BookDelta {
                            side: Side::Ask,
                            price,
                            qty,
                            is_last_in_batch: emitted == total,
                        },
                    });
                }
                ParseOutcome::Events(emitted)
            }
            "push.depth.full" => {
                let Some(raw_sym) = env.symbol else {
                    return ParseOutcome::Error("mexc push.depth.full missing symbol".to_string());
                };
                let Some(symbol) = registry.resolve_venue_symbol(raw_sym) else {
                    return ParseOutcome::Error(format!("unknown mexc symbol '{raw_sym}'"));
                };
                let depth: MexcDepthData<'_> = match serde_json::from_str(raw_data.get()) {
                    Ok(d) => d,
                    Err(err) => return ParseOutcome::Error(format!("mexc push.depth.full: {err}")),
                };
                let mut bids = Vec::with_capacity(depth.bids.len());
                for [px_raw, qty_raw, _] in &depth.bids {
                    let (Some(price), Some(qty)) =
                        (parse_raw_fixed_e8(px_raw), parse_raw_fixed_e8(qty_raw))
                    else {
                        return ParseOutcome::Error(format!(
                            "invalid mexc depth.full bid [{}, {}]",
                            px_raw.get(),
                            qty_raw.get()
                        ));
                    };
                    bids.push(BookLevel::new(price, qty));
                }
                let mut asks = Vec::with_capacity(depth.asks.len());
                for [px_raw, qty_raw, _] in &depth.asks {
                    let (Some(price), Some(qty)) =
                        (parse_raw_fixed_e8(px_raw), parse_raw_fixed_e8(qty_raw))
                    else {
                        return ParseOutcome::Error(format!(
                            "invalid mexc depth.full ask [{}, {}]",
                            px_raw.get(),
                            qty_raw.get()
                        ));
                    };
                    asks.push(BookLevel::new(price, qty));
                }
                let ts_ms = depth.cts.or(env.ts).unwrap_or(0);
                let mut e_timings = timings;
                e_timings.exchange_ts_ns = ts_ms.saturating_mul(1_000_000);
                out.push(NormalizedEvent {
                    venue: VenueId::MexcFutures,
                    symbol,
                    seq: depth.version,
                    timings: e_timings,
                    payload: MarketEvent::BookSnapshot { bids, asks },
                });
                ParseOutcome::Events(1)
            }
            "push.deal" => {
                let Some(raw_sym) = env.symbol else {
                    return ParseOutcome::Error("mexc push.deal missing symbol".to_string());
                };
                let Some(symbol) = registry.resolve_venue_symbol(raw_sym) else {
                    return ParseOutcome::Error(format!("unknown mexc symbol '{raw_sym}'"));
                };
                let raw_str = raw_data.get().trim_start();
                let deals: Vec<MexcDeal<'_>> = if raw_str.starts_with('[') {
                    match serde_json::from_str(raw_str) {
                        Ok(d) => d,
                        Err(err) => return ParseOutcome::Error(format!("mexc push.deal[]: {err}")),
                    }
                } else {
                    match serde_json::from_str::<MexcDeal<'_>>(raw_str) {
                        Ok(d) => vec![d],
                        Err(err) => return ParseOutcome::Error(format!("mexc push.deal: {err}")),
                    }
                };
                let mut emitted = 0usize;
                for tr in deals {
                    let (Some(price), Some(qty)) =
                        (parse_raw_fixed_e8(tr.p), parse_raw_fixed_e8(tr.v))
                    else {
                        return ParseOutcome::Error(format!(
                            "invalid mexc deal numbers p={} v={}",
                            tr.p.get(),
                            tr.v.get()
                        ));
                    };
                    let aggressor_side = match tr.side {
                        1 => Side::Bid,
                        2 => Side::Ask,
                        other => {
                            return ParseOutcome::Error(format!("unknown mexc deal side '{other}'"));
                        }
                    };
                    let trade_id = tr.i.map(parse_or_hash_raw_id).unwrap_or(0);
                    let mut e_timings = timings;
                    e_timings.exchange_ts_ns = tr.t.saturating_mul(1_000_000);
                    out.push(NormalizedEvent {
                        venue: VenueId::MexcFutures,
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
            "push.ticker" => {
                let tick: MexcTicker<'_> = match serde_json::from_str(raw_data.get()) {
                    Ok(t) => t,
                    Err(err) => return ParseOutcome::Error(format!("mexc push.ticker: {err}")),
                };
                let Some(raw_sym) = env.symbol.or(tick.symbol) else {
                    return ParseOutcome::Error("mexc push.ticker missing symbol".to_string());
                };
                let Some(symbol) = registry.resolve_venue_symbol(raw_sym) else {
                    return ParseOutcome::Error(format!("unknown mexc symbol '{raw_sym}'"));
                };
                let ts_ms = tick.timestamp.or(env.ts).unwrap_or(0);
                let mut e_timings = timings;
                e_timings.exchange_ts_ns = ts_ms.saturating_mul(1_000_000);

                let mut emitted = 0usize;
                if let (Some(b_raw), Some(a_raw)) = (tick.bid1, tick.ask1) {
                    if let (Some(bid_px), Some(ask_px)) =
                        (parse_raw_fixed_e8(b_raw), parse_raw_fixed_e8(a_raw))
                    {
                        if bid_px > 0 && ask_px > 0 {
                            out.push(NormalizedEvent {
                                venue: VenueId::MexcFutures,
                                symbol,
                                seq: 0,
                                timings: e_timings,
                                payload: MarketEvent::Bbo {
                                    bid_px,
                                    bid_qty: 0,
                                    ask_px,
                                    ask_qty: 0,
                                },
                            });
                            emitted += 1;
                        }
                    }
                }
                if let (Some(mark_raw), Some(idx_raw)) = (tick.fair_price, tick.index_price) {
                    if let (Some(mark_px), Some(index_px)) =
                        (parse_raw_fixed_e8(mark_raw), parse_raw_fixed_e8(idx_raw))
                    {
                        let funding_rate_e8 = tick
                            .funding_rate
                            .and_then(parse_raw_fixed_e8)
                            .unwrap_or(0);
                        out.push(NormalizedEvent {
                            venue: VenueId::MexcFutures,
                            symbol,
                            seq: 0,
                            timings: e_timings,
                            payload: MarketEvent::MarkFunding {
                                mark_px,
                                index_px,
                                funding_rate_e8,
                                next_funding_ts_ns: 0,
                            },
                        });
                        emitted += 1;
                    }
                }
                if emitted > 0 {
                    ParseOutcome::Events(emitted)
                } else {
                    ParseOutcome::Control
                }
            }
            other => ParseOutcome::Error(format!("unexpected mexc channel '{other}'")),
        }
    }
}
