use mm_core::{
    BookLevel, EventTimings, MarketEvent, NormalizedEvent, Side, SymbolRegistry, VenueId,
};
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::adapter::{ParseOutcome, VenueAdapter};
use crate::venues::parse_raw_fixed_e8;

const HTX_LINEAR_WS: &str = "wss://api.hbdm.com/linear-swap-ws";

/// HTX (formerly Huobi) USDT-margined Linear Swap adapter (`bbo` + `trade.detail`, GZIP binary).
pub struct HtxLinearAdapter;

#[derive(Deserialize)]
struct HtxPing {
    ping: i64,
}

#[derive(Deserialize)]
struct HtxEnvelope<'a> {
    #[serde(borrow)]
    ch: Option<&'a str>,
    ts: Option<i64>,
    tick: Option<&'a RawValue>,
    #[serde(borrow)]
    status: Option<&'a str>,
    #[serde(borrow)]
    subbed: Option<&'a str>,
    #[serde(borrow, rename = "err-code")]
    err_code: Option<&'a str>,
    #[serde(borrow, rename = "err-msg")]
    err_msg: Option<&'a str>,
}

#[derive(Deserialize)]
struct HtxBboTick<'a> {
    mrid: Option<u64>,
    version: Option<u64>,
    #[serde(borrow)]
    bid: Option<[&'a RawValue; 2]>,
    #[serde(borrow)]
    ask: Option<[&'a RawValue; 2]>,
    ts: Option<i64>,
}

#[derive(Deserialize)]
struct HtxTradeTick<'a> {
    ts: Option<i64>,
    #[serde(borrow)]
    data: Vec<HtxTradeEntry<'a>>,
}

#[derive(Deserialize)]
struct HtxTradeEntry<'a> {
    id: u64,
    price: &'a RawValue,
    /// Base coin quantity (preferred when present).
    quantity: Option<&'a RawValue>,
    /// Contract count fallback.
    amount: Option<&'a RawValue>,
    #[serde(borrow)]
    direction: &'a str,
    ts: Option<i64>,
}

#[derive(Deserialize)]
struct HtxDepthTick<'a> {
    mrid: Option<u64>,
    version: Option<u64>,
    #[serde(borrow, default)]
    bids: Vec<[&'a RawValue; 2]>,
    #[serde(borrow, default)]
    asks: Vec<[&'a RawValue; 2]>,
    ts: Option<i64>,
}

impl VenueAdapter for HtxLinearAdapter {
    fn venue_id(&self) -> VenueId {
        VenueId::HtxLinear
    }

    fn ws_urls(&self, _symbols: &[String]) -> Vec<String> {
        vec![HTX_LINEAR_WS.to_string()]
    }

    fn subscribe_messages(&self, symbols: &[String]) -> Vec<String> {
        let mut msgs = Vec::with_capacity(symbols.len() * 2);
        for (i, sym) in symbols.iter().enumerate() {
            let htx_sym = sym.to_ascii_uppercase();
            msgs.push(format!(r#"{{"sub":"market.{htx_sym}.bbo","id":"bbo-{i}"}}"#));
            msgs.push(format!(
                r#"{{"sub":"market.{htx_sym}.trade.detail","id":"trd-{i}"}}"#
            ));
        }
        msgs
    }

    fn needs_gzip_decompress(&self) -> bool {
        true
    }

    fn pong_response(&self, frame: &[u8]) -> Option<String> {
        if frame.len() < 64 && frame.starts_with(b"{\"ping\"") {
            if let Ok(p) = serde_json::from_slice::<HtxPing>(frame) {
                return Some(format!(r#"{{"pong":{}}}"#, p.ping));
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
        let env: HtxEnvelope<'_> = match serde_json::from_slice(bytes) {
            Ok(e) => e,
            Err(err) => return ParseOutcome::Error(format!("htx envelope: {err}")),
        };

        if let Some(status) = env.status {
            if status == "ok" {
                return ParseOutcome::Control;
            }
            return ParseOutcome::Error(format!(
                "htx error status={status} code={} msg={}",
                env.err_code.unwrap_or(""),
                env.err_msg.unwrap_or("")
            ));
        }
        if env.subbed.is_some() {
            return ParseOutcome::Control;
        }

        let Some(ch) = env.ch else {
            return ParseOutcome::Error("htx frame missing ch".to_string());
        };
        let Some(raw_tick) = env.tick else {
            return ParseOutcome::Error(format!("htx ch '{ch}' missing tick"));
        };
        let Some(rest) = ch.strip_prefix("market.") else {
            return ParseOutcome::Error(format!("unexpected htx channel '{ch}'"));
        };

        if let Some(raw_sym) = rest.strip_suffix(".bbo") {
            let Some(symbol) = registry.resolve_venue_symbol(raw_sym) else {
                return ParseOutcome::Error(format!("unknown htx symbol '{raw_sym}'"));
            };
            let tick: HtxBboTick<'_> = match serde_json::from_str(raw_tick.get()) {
                Ok(t) => t,
                Err(err) => return ParseOutcome::Error(format!("htx bbo: {err}")),
            };
            let (Some(bid), Some(ask)) = (tick.bid, tick.ask) else {
                return ParseOutcome::Control;
            };
            let (Some(bid_px), Some(bid_qty), Some(ask_px), Some(ask_qty)) = (
                parse_raw_fixed_e8(bid[0]),
                parse_raw_fixed_e8(bid[1]),
                parse_raw_fixed_e8(ask[0]),
                parse_raw_fixed_e8(ask[1]),
            ) else {
                return ParseOutcome::Error(format!(
                    "invalid htx bbo numbers bid=[{},{}] ask=[{},{}]",
                    bid[0].get(),
                    bid[1].get(),
                    ask[0].get(),
                    ask[1].get()
                ));
            };
            let ts_ms = tick.ts.or(env.ts).unwrap_or(0);
            let mut e_timings = timings;
            e_timings.exchange_ts_ns = ts_ms.saturating_mul(1_000_000);
            let seq = tick.mrid.or(tick.version).unwrap_or(0);
            out.push(NormalizedEvent {
                venue: VenueId::HtxLinear,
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
            ParseOutcome::Events(1)
        } else if let Some(raw_sym) = rest.strip_suffix(".trade.detail") {
            let Some(symbol) = registry.resolve_venue_symbol(raw_sym) else {
                return ParseOutcome::Error(format!("unknown htx symbol '{raw_sym}'"));
            };
            let tick: HtxTradeTick<'_> = match serde_json::from_str(raw_tick.get()) {
                Ok(t) => t,
                Err(err) => return ParseOutcome::Error(format!("htx trade.detail: {err}")),
            };
            let mut emitted = 0usize;
            for tr in tick.data {
                let qty_raw = tr.quantity.or(tr.amount);
                let (Some(price), Some(qty)) = (
                    parse_raw_fixed_e8(tr.price),
                    qty_raw.and_then(parse_raw_fixed_e8),
                ) else {
                    return ParseOutcome::Error(format!(
                        "invalid htx trade numbers price={} qty={:?}",
                        tr.price.get(),
                        qty_raw.map(|q| q.get())
                    ));
                };
                let aggressor_side = match tr.direction {
                    "buy" => Side::Bid,
                    "sell" => Side::Ask,
                    other => {
                        return ParseOutcome::Error(format!("unknown htx direction '{other}'"));
                    }
                };
                let ts_ms = tr.ts.or(tick.ts).or(env.ts).unwrap_or(0);
                let mut e_timings = timings;
                e_timings.exchange_ts_ns = ts_ms.saturating_mul(1_000_000);
                out.push(NormalizedEvent {
                    venue: VenueId::HtxLinear,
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
        } else if let Some(raw_sym) = rest.split(".depth.").next().filter(|_| rest.contains(".depth.")) {
            let Some(symbol) = registry.resolve_venue_symbol(raw_sym) else {
                return ParseOutcome::Error(format!("unknown htx depth symbol '{raw_sym}'"));
            };
            let tick: HtxDepthTick<'_> = match serde_json::from_str(raw_tick.get()) {
                Ok(t) => t,
                Err(err) => return ParseOutcome::Error(format!("htx depth: {err}")),
            };
            let mut bids = Vec::with_capacity(tick.bids.len());
            for [px_raw, qty_raw] in &tick.bids {
                let (Some(price), Some(qty)) =
                    (parse_raw_fixed_e8(px_raw), parse_raw_fixed_e8(qty_raw))
                else {
                    return ParseOutcome::Error(format!(
                        "invalid htx depth bid [{}, {}]",
                        px_raw.get(),
                        qty_raw.get()
                    ));
                };
                bids.push(BookLevel::new(price, qty));
            }
            let mut asks = Vec::with_capacity(tick.asks.len());
            for [px_raw, qty_raw] in &tick.asks {
                let (Some(price), Some(qty)) =
                    (parse_raw_fixed_e8(px_raw), parse_raw_fixed_e8(qty_raw))
                else {
                    return ParseOutcome::Error(format!(
                        "invalid htx depth ask [{}, {}]",
                        px_raw.get(),
                        qty_raw.get()
                    ));
                };
                asks.push(BookLevel::new(price, qty));
            }
            let ts_ms = tick.ts.or(env.ts).unwrap_or(0);
            let mut e_timings = timings;
            e_timings.exchange_ts_ns = ts_ms.saturating_mul(1_000_000);
            out.push(NormalizedEvent {
                venue: VenueId::HtxLinear,
                symbol,
                seq: tick.mrid.or(tick.version).unwrap_or(0),
                timings: e_timings,
                payload: MarketEvent::BookSnapshot { bids, asks },
            });
            ParseOutcome::Events(1)
        } else {
            ParseOutcome::Error(format!("unexpected htx channel '{ch}'"))
        }
    }
}
