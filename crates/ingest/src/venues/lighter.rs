use std::collections::HashMap;
use std::time::Duration;

use anyhow::{Context, bail};
use mm_core::{
    BookLevel, EventTimings, MarketEvent, NormalizedEvent, Side, SymbolId, SymbolRegistry, VenueId,
    parse_fixed_e8,
};
use parking_lot::RwLock;
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::adapter::{ConnectionPlan, ParseOutcome, VenueAdapter};
use crate::venues::{canonical_base, resolve_usd_or_base_symbol};

const LIGHTER_WS_URL: &str = "wss://mainnet.zklighter.elliot.ai/stream";
const LIGHTER_ORDER_BOOKS_URL: &str = "https://mainnet.zklighter.elliot.ai/api/v1/orderBooks";
/// Stride used to combine Lighter's monotonic `offset` with an intra-frame delta index so
/// multi-level `update/order_book` batches retain exact monotonic cross-connection sequence dedup
/// without intra-frame collisions or hash-ring eviction on large batches.
const LIGHTER_OFFSET_STRIDE: u64 = 4096;

/// Lighter (zkLighter) DEX Perpetuals adapter (`order_book/{id}` + `trade/{id}`).
///
/// Protocol notes (verified against live endpoint):
/// - Dynamically maps canonical symbols to numeric `market_id` via
///   `GET https://mainnet.zklighter.elliot.ai/api/v1/orderBooks` inside `resolve_connection_plan`.
/// - Subscribe channels use `/` (`"order_book/1"`), inbound frames use `:` (`"order_book:1"`).
/// - `order_book` `last_updated_at` is **microseconds** (16 digits); `trade` timestamps may be
///   seconds, milliseconds, or microseconds -> normalized to UTC nanoseconds at the boundary.
/// - Server pushes `{"type":"ping"}`; reply `{"type":"pong"}`.
pub struct LighterAdapter {
    http: reqwest::Client,
    /// Dynamic `market_id -> canonical symbol` mapping populated by `resolve_connection_plan`.
    markets: RwLock<HashMap<u32, String>>,
}

impl Default for LighterAdapter {
    fn default() -> Self {
        Self::new()
    }
}

impl LighterAdapter {
    pub fn new() -> Self {
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .expect("reqwest client build");
        Self {
            http,
            markets: RwLock::new(HashMap::new()),
        }
    }

    /// Parses Lighter's `/api/v1/orderBooks` JSON payload, updates the internal `market_id` map
    /// for all matching requested canonical symbols, and returns the resolved `(market_id, canonical)` list.
    pub fn apply_order_books_catalog(
        &self,
        body: &[u8],
        symbols: &[String],
    ) -> anyhow::Result<Vec<(u32, String)>> {
        let catalog: LighterOrderBooksResponse<'_> =
            serde_json::from_slice(body).context("Lighter orderBooks JSON decode failed")?;
        if catalog.code != 200 {
            bail!("Lighter orderBooks returned code {}", catalog.code);
        }

        // Index active markets by uppercase base symbol, preferring `perp` over non-perp.
        let mut by_base: HashMap<String, (u32, bool)> =
            HashMap::with_capacity(catalog.order_books.len());
        for entry in catalog.order_books {
            if entry.status != "active" {
                continue;
            }
            let is_perp = entry.market_type.eq_ignore_ascii_case("perp");
            let key = entry.symbol.to_ascii_uppercase();
            match by_base.get(&key) {
                Some(&(_, existing_perp)) if existing_perp && !is_perp => {}
                _ => {
                    by_base.insert(key, (entry.market_id, is_perp));
                }
            }
        }

        let mut resolved = Vec::with_capacity(symbols.len());
        let mut map = self.markets.write();
        for sym in symbols {
            let base = canonical_base(sym).to_ascii_uppercase();
            if let Some(&(market_id, _)) = by_base.get(&base) {
                map.insert(market_id, sym.clone());
                resolved.push((market_id, sym.clone()));
            }
        }
        if resolved.is_empty() {
            bail!("Lighter orderBooks matched 0 requested symbols: {symbols:?}");
        }
        Ok(resolved)
    }

    /// Zero-allocation lookup of `market_id` against the cached catalog + `SymbolRegistry`.
    fn resolve_market_id(&self, registry: &SymbolRegistry, market_id: u32) -> Option<SymbolId> {
        let guard = self.markets.read();
        let sym = guard.get(&market_id)?;
        resolve_usd_or_base_symbol(registry, sym)
    }

    fn subscribe_messages_for_ids(resolved: &[(u32, String)]) -> Vec<String> {
        let mut msgs = Vec::with_capacity(resolved.len() * 2);
        for &(market_id, _) in resolved {
            msgs.push(format!(
                r#"{{"type":"subscribe","channel":"order_book/{market_id}"}}"#
            ));
            msgs.push(format!(
                r#"{{"type":"subscribe","channel":"trade/{market_id}"}}"#
            ));
        }
        msgs
    }
}

#[derive(Deserialize)]
struct LighterOrderBooksResponse<'a> {
    code: i32,
    #[serde(borrow, default)]
    order_books: Vec<LighterOrderBookMeta<'a>>,
}

#[derive(Deserialize)]
struct LighterOrderBookMeta<'a> {
    #[serde(borrow)]
    symbol: &'a str,
    market_id: u32,
    #[serde(borrow, default)]
    market_type: &'a str,
    #[serde(borrow, default)]
    status: &'a str,
}

#[derive(Deserialize)]
struct LighterEnvelope<'a> {
    #[serde(borrow, rename = "type")]
    msg_type: Option<&'a str>,
    #[serde(borrow)]
    channel: Option<&'a str>,
    error: Option<&'a RawValue>,
    offset: Option<u64>,
    last_updated_at: Option<i64>,
    timestamp: Option<i64>,
    order_book: Option<LighterOrderBook<'a>>,
    #[serde(borrow, default)]
    trades: Vec<LighterTrade<'a>>,
    #[serde(borrow, default)]
    liquidation_trades: Vec<LighterTrade<'a>>,
}

#[derive(Deserialize)]
struct LighterOrderBook<'a> {
    offset: Option<u64>,
    #[serde(borrow, default)]
    bids: Vec<LighterLevel<'a>>,
    #[serde(borrow, default)]
    asks: Vec<LighterLevel<'a>>,
}

#[derive(Deserialize)]
struct LighterLevel<'a> {
    #[serde(borrow)]
    price: &'a str,
    #[serde(borrow)]
    size: &'a str,
}

#[derive(Deserialize)]
struct LighterTrade<'a> {
    trade_id: u64,
    market_id: Option<u32>,
    #[serde(borrow)]
    market_symbol: Option<&'a str>,
    #[serde(borrow)]
    price: &'a str,
    #[serde(borrow)]
    size: &'a str,
    /// `true` => maker was ask (so taker/aggressor was Buy); `false` => maker was bid (taker Sell).
    is_maker_ask: Option<bool>,
    #[serde(borrow)]
    side: Option<&'a str>,
    timestamp: Option<i64>,
}

/// Normalizes Lighter timestamps (seconds, ms, µs, or ns) to UTC nanoseconds.
#[inline]
fn normalize_lighter_ts_ns(ts: i64) -> i64 {
    if ts <= 0 {
        0
    } else if ts >= 1_000_000_000_000_000_000 {
        ts
    } else if ts >= 1_000_000_000_000_000 {
        // 16-digit microseconds (e.g. `last_updated_at`: 1796744680251478)
        ts.saturating_mul(1_000)
    } else if ts >= 1_000_000_000_000 {
        // 13-digit milliseconds
        ts.saturating_mul(1_000_000)
    } else {
        // 10-digit seconds
        ts.saturating_mul(1_000_000_000)
    }
}

#[inline]
fn parse_channel_market_id(channel: &str) -> Option<u32> {
    let (_, id_str) = channel.split_once(':')?;
    id_str.parse::<u32>().ok()
}

#[async_trait::async_trait]
impl VenueAdapter for LighterAdapter {
    fn venue_id(&self) -> VenueId {
        VenueId::Lighter
    }

    fn ws_urls(&self, _symbols: &[String]) -> Vec<String> {
        vec![LIGHTER_WS_URL.to_string()]
    }

    fn subscribe_messages(&self, symbols: &[String]) -> Vec<String> {
        let guard = self.markets.read();
        let mut resolved = Vec::new();
        for sym in symbols {
            if let Some((&id, _)) = guard
                .iter()
                .find(|(_, v)| v.eq_ignore_ascii_case(sym))
            {
                resolved.push((id, sym.clone()));
            }
        }
        Self::subscribe_messages_for_ids(&resolved)
    }

    fn pong_response(&self, frame: &[u8]) -> Option<String> {
        // Fast check before deserializing: server sends `{"type":"ping"}`.
        if frame.len() <= 64 && frame.windows(6).any(|w| w == b"\"ping\"") {
            #[derive(Deserialize)]
            struct PingOnly<'a> {
                #[serde(borrow, rename = "type")]
                msg_type: Option<&'a str>,
            }
            if let Ok(p) = serde_json::from_slice::<PingOnly<'_>>(frame) {
                if p.msg_type == Some("ping") {
                    return Some(r#"{"type":"pong"}"#.to_string());
                }
            }
        }
        None
    }

    async fn resolve_connection_plan(&self, symbols: &[String]) -> anyhow::Result<ConnectionPlan> {
        let resp = self
            .http
            .get(LIGHTER_ORDER_BOOKS_URL)
            .send()
            .await
            .context("Lighter orderBooks GET failed")?;
        let status = resp.status();
        if !status.is_success() {
            bail!("Lighter orderBooks returned HTTP {status}");
        }
        let body = resp
            .bytes()
            .await
            .context("Lighter orderBooks body read failed")?;
        let resolved = self.apply_order_books_catalog(&body, symbols)?;
        Ok(ConnectionPlan {
            urls: vec![LIGHTER_WS_URL.to_string()],
            subscribe_messages: Self::subscribe_messages_for_ids(&resolved),
            heartbeat_interval: None,
            ping_message: None,
        })
    }

    fn parse_frame(
        &self,
        bytes: &[u8],
        registry: &SymbolRegistry,
        timings: EventTimings,
        out: &mut Vec<NormalizedEvent>,
    ) -> ParseOutcome {
        let env: LighterEnvelope<'_> = match serde_json::from_slice(bytes) {
            Ok(e) => e,
            Err(err) => return ParseOutcome::Error(format!("lighter envelope: {err}")),
        };

        if let Some(err_raw) = env.error {
            if err_raw.get() != "null" {
                return ParseOutcome::Error(format!("lighter error: {}", err_raw.get()));
            }
        }

        if matches!(env.msg_type, Some("connected" | "pong" | "ping" | "unsubscribed")) {
            return ParseOutcome::Control;
        }
        if env.msg_type == Some("error") {
            return ParseOutcome::Error("lighter error frame".to_string());
        }

        let Some(channel) = env.channel else {
            return ParseOutcome::Error(format!(
                "lighter frame missing channel (type={:?})",
                env.msg_type
            ));
        };

        if channel.starts_with("order_book:") {
            let Some(market_id) = parse_channel_market_id(channel) else {
                return ParseOutcome::Error(format!("invalid lighter channel '{channel}'"));
            };
            let Some(symbol) = self.resolve_market_id(registry, market_id) else {
                return ParseOutcome::Error(format!(
                    "unmapped lighter market_id {market_id} on '{channel}'"
                ));
            };
            let Some(ob) = env.order_book else {
                return ParseOutcome::Control;
            };
            let seq = env.offset.or(ob.offset).unwrap_or(0);
            let ts_ns = env
                .last_updated_at
                .or(env.timestamp)
                .map(normalize_lighter_ts_ns)
                .unwrap_or(0);
            let mut e_timings = timings;
            e_timings.exchange_ts_ns = ts_ns;

            let is_snapshot = env.msg_type == Some("subscribed/order_book");
            if is_snapshot {
                let mut bids = Vec::with_capacity(ob.bids.len());
                for lvl in &ob.bids {
                    let (Some(price), Some(qty)) = (
                        parse_fixed_e8(lvl.price.as_bytes()),
                        parse_fixed_e8(lvl.size.as_bytes()),
                    ) else {
                        return ParseOutcome::Error(format!(
                            "invalid lighter bid price={} size={}",
                            lvl.price, lvl.size
                        ));
                    };
                    bids.push(BookLevel::new(price, qty));
                }
                let mut asks = Vec::with_capacity(ob.asks.len());
                for lvl in &ob.asks {
                    let (Some(price), Some(qty)) = (
                        parse_fixed_e8(lvl.price.as_bytes()),
                        parse_fixed_e8(lvl.size.as_bytes()),
                    ) else {
                        return ParseOutcome::Error(format!(
                            "invalid lighter ask price={} size={}",
                            lvl.price, lvl.size
                        ));
                    };
                    asks.push(BookLevel::new(price, qty));
                }
                let snap_seq = seq.checked_mul(LIGHTER_OFFSET_STRIDE).unwrap_or(seq);
                out.push(NormalizedEvent {
                    venue: VenueId::Lighter,
                    symbol,
                    seq: snap_seq,
                    timings: e_timings,
                    payload: MarketEvent::BookSnapshot { bids, asks },
                });
                return ParseOutcome::Events(1);
            }

            let total = ob.bids.len() + ob.asks.len();
            if total == 0 {
                return ParseOutcome::Control;
            }
            // Encode `(offset, level_idx)` into a strictly monotonic `u64` sequence so every level
            // in a multi-level `update/order_book` batch deduplicates across racing connections in
            // O(1) without intra-frame collisions or hash-ring eviction on large batches.
            let base_seq = if seq > 0 && (total as u64) < LIGHTER_OFFSET_STRIDE {
                seq.checked_mul(LIGHTER_OFFSET_STRIDE)
            } else {
                None
            };
            let mut emitted = 0usize;
            for lvl in &ob.bids {
                let (Some(price), Some(qty)) = (
                    parse_fixed_e8(lvl.price.as_bytes()),
                    parse_fixed_e8(lvl.size.as_bytes()),
                ) else {
                    return ParseOutcome::Error(format!(
                        "invalid lighter delta bid price={} size={}",
                        lvl.price, lvl.size
                    ));
                };
                emitted += 1;
                let level_seq = base_seq.map_or(0, |b| b + emitted as u64);
                out.push(NormalizedEvent {
                    venue: VenueId::Lighter,
                    symbol,
                    seq: level_seq,
                    timings: e_timings,
                    payload: MarketEvent::BookDelta {
                        side: Side::Bid,
                        price,
                        qty,
                        is_last_in_batch: emitted == total,
                    },
                });
            }
            for lvl in &ob.asks {
                let (Some(price), Some(qty)) = (
                    parse_fixed_e8(lvl.price.as_bytes()),
                    parse_fixed_e8(lvl.size.as_bytes()),
                ) else {
                    return ParseOutcome::Error(format!(
                        "invalid lighter delta ask price={} size={}",
                        lvl.price, lvl.size
                    ));
                };
                emitted += 1;
                let level_seq = base_seq.map_or(0, |b| b + emitted as u64);
                out.push(NormalizedEvent {
                    venue: VenueId::Lighter,
                    symbol,
                    seq: level_seq,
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

        if channel.starts_with("trade:") {
            let chan_market_id = parse_channel_market_id(channel);
            let mut emitted = 0usize;
            for tr in env.trades.iter().chain(env.liquidation_trades.iter()) {
                let symbol = tr
                    .market_id
                    .or(chan_market_id)
                    .and_then(|id| self.resolve_market_id(registry, id))
                    .or_else(|| {
                        tr.market_symbol
                            .and_then(|s| resolve_usd_or_base_symbol(registry, s))
                    });
                let Some(symbol) = symbol else {
                    return ParseOutcome::Error(format!(
                        "unmapped lighter trade symbol channel='{channel}' market_id={:?}",
                        tr.market_id
                    ));
                };
                let (Some(price), Some(qty)) = (
                    parse_fixed_e8(tr.price.as_bytes()),
                    parse_fixed_e8(tr.size.as_bytes()),
                ) else {
                    return ParseOutcome::Error(format!(
                        "invalid lighter trade price={} size={}",
                        tr.price, tr.size
                    ));
                };
                let aggressor_side = match (tr.is_maker_ask, tr.side) {
                    (Some(true), _) => Side::Bid,
                    (Some(false), _) => Side::Ask,
                    (None, Some("buy" | "BUY" | "bid")) => Side::Bid,
                    (None, Some("sell" | "SELL" | "ask")) => Side::Ask,
                    _ => Side::Bid,
                };
                let mut e_timings = timings;
                e_timings.exchange_ts_ns = tr
                    .timestamp
                    .or(env.timestamp)
                    .map(normalize_lighter_ts_ns)
                    .unwrap_or(0);
                out.push(NormalizedEvent {
                    venue: VenueId::Lighter,
                    symbol,
                    seq: tr.trade_id,
                    timings: e_timings,
                    payload: MarketEvent::Trade {
                        price,
                        qty,
                        aggressor_side,
                        trade_id: tr.trade_id,
                    },
                });
                emitted += 1;
            }
            if emitted == 0 {
                return ParseOutcome::Control;
            }
            return ParseOutcome::Events(emitted);
        }

        ParseOutcome::Error(format!("unexpected lighter channel '{channel}'"))
    }
}
