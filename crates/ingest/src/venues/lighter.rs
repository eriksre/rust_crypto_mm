use std::collections::HashMap;
use std::time::Duration;

use anyhow::{Context, bail};
use mm_core::{
    BookLevel, EventTimings, LiquidationPriceKind, MarketEvent, NormalizedEvent, Side, SymbolId,
    SymbolRegistry, VenueId, parse_fixed_e8,
};
use parking_lot::RwLock;
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::adapter::{ConnectionPlan, ExtraStreams, ParseOutcome, VenueAdapter};
use crate::venues::deriv::positive_px;
use crate::venues::json_fast::{FastJsonErr, JsonCursor, parse_ascii_u64};
use crate::venues::{canonical_base, epoch_ms_to_ns, resolve_usd_or_base_symbol};

/// Lighter settles funding every hour; `market_stats.funding_timestamp` is the last settlement.
const LIGHTER_FUNDING_INTERVAL_NS: i64 = 3_600 * 1_000_000_000;

const LIGHTER_WS_URL: &str = "wss://mainnet.zklighter.elliot.ai/stream";
const LIGHTER_ORDER_BOOKS_URL: &str = "https://mainnet.zklighter.elliot.ai/api/v1/orderBooks";
/// Stride used to combine Lighter's monotonic `offset` with an intra-frame delta index so
/// multi-level `update/order_book` batches retain exact monotonic cross-connection sequence dedup
/// without intra-frame collisions or hash-ring eviction on large batches.
const LIGHTER_OFFSET_STRIDE: u64 = 4096;

/// Direct-indexed market table for O(1) zero-hash `market_id` resolution on the hot path.
struct LighterMarkets {
    fast: Vec<Option<Box<str>>>,
    overflow: HashMap<u32, String>,
}

impl LighterMarkets {
    fn new() -> Self {
        Self {
            fast: Vec::new(),
            overflow: HashMap::new(),
        }
    }

    fn insert(&mut self, market_id: u32, canonical: String) {
        let idx = market_id as usize;
        if idx < 1024 {
            if idx >= self.fast.len() {
                self.fast.resize(idx + 1, None);
            }
            self.fast[idx] = Some(canonical.into_boxed_str());
        } else {
            self.overflow.insert(market_id, canonical);
        }
    }

    #[inline]
    fn get(&self, market_id: u32) -> Option<&str> {
        let idx = market_id as usize;
        if idx < self.fast.len() {
            self.fast[idx].as_deref()
        } else {
            self.overflow.get(&market_id).map(String::as_str)
        }
    }

    fn find_id_case_insensitive(&self, sym: &str) -> Option<u32> {
        for (idx, slot) in self.fast.iter().enumerate() {
            if let Some(s) = slot.as_deref()
                && s.eq_ignore_ascii_case(sym)
            {
                return Some(idx as u32);
            }
        }
        self.overflow
            .iter()
            .find(|(_, v)| v.eq_ignore_ascii_case(sym))
            .map(|(&id, _)| id)
    }
}

/// Lighter (zkLighter) DEX Perpetuals adapter (`order_book/{id}` + `trade/{id}`).
///
/// Protocol notes (verified against live endpoint):
/// - Dynamically maps canonical symbols to numeric `market_id` via
///   `GET https://mainnet.zklighter.elliot.ai/api/v1/orderBooks` inside `resolve_connection_plan`.
/// - Subscribe channels use `/` (`"order_book/1"`), inbound frames use `:` (`"order_book:1"`).
/// - `order_book` `last_updated_at` is **microseconds** (16 digits); `trade` timestamps may be
///   seconds, milliseconds, or microseconds -> normalized to UTC nanoseconds at the boundary.
/// - Server pushes `{"type":"ping"}`; reply `{"type":"pong"}`.
///
/// Opt-in [`ExtraStreams`]:
/// - `funding`: `market_stats/{id}` (1 Hz) -> [`MarketEvent::MarkFunding`] (`mark_price`,
///   `index_price`, `current_funding_rate`). Lighter quotes rates in **percent** (`"0.0012"` =
///   0.0012 %/h, which matches Binance's ~0.01 %/8h baseline; read as a fraction it would be
///   100x too large), so the rate is divided by 100 (truncating below `1e-8`). The next
///   settlement is `funding_timestamp` (the last hourly settlement) + 1 h. Open interest is not
///   emitted: `open_interest` is exactly half of `open_interest_usd` on every market (a USD
///   figure, not base units), so its unit is unverified.
/// - `liquidations`: each live `liquidation_trades` entry also emits a
///   [`MarketEvent::Liquidation`] (fill price, `trade_id`, side = the liquidated taker's side
///   from `is_maker_ask`; live captures show the taker's position closing). The fill stays on
///   the trade tape as a `Trade` too, as on every CEX tape. The `subscribed/trade` snapshot
///   replays the last 50 liquidations, up to hours old: those are history, not new
///   liquidations, and emit no `Liquidation`.
pub struct LighterAdapter {
    extra: ExtraStreams,
    http: reqwest::Client,
    /// Dynamic `market_id -> canonical symbol` mapping populated by `resolve_connection_plan`.
    markets: RwLock<LighterMarkets>,
}

impl Default for LighterAdapter {
    fn default() -> Self {
        Self::new()
    }
}

impl LighterAdapter {
    pub fn new() -> Self {
        Self::with_extra_streams(ExtraStreams::NONE)
    }

    pub fn with_extra_streams(extra: ExtraStreams) -> Self {
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .expect("reqwest client build");
        Self {
            extra,
            http,
            markets: RwLock::new(LighterMarkets::new()),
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
    #[inline]
    fn resolve_market_id(&self, registry: &SymbolRegistry, market_id: u32) -> Option<SymbolId> {
        let guard = self.markets.read();
        let sym = guard.get(market_id)?;
        // Canonical symbols stored by `apply_order_books_catalog` hit `by_venue` directly.
        registry
            .resolve_venue_symbol(sym)
            .or_else(|| resolve_usd_or_base_symbol(registry, sym))
    }

    fn subscribe_messages_for_ids(&self, resolved: &[(u32, String)]) -> Vec<String> {
        let mut msgs = Vec::with_capacity(resolved.len() * 3);
        for &(market_id, _) in resolved {
            msgs.push(format!(
                r#"{{"type":"subscribe","channel":"order_book/{market_id}"}}"#
            ));
            msgs.push(format!(
                r#"{{"type":"subscribe","channel":"trade/{market_id}"}}"#
            ));
            if self.extra.funding {
                msgs.push(format!(
                    r#"{{"type":"subscribe","channel":"market_stats/{market_id}"}}"#
                ));
            }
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
    #[serde(borrow)]
    market_stats: Option<LighterMarketStats<'a>>,
}

#[derive(Deserialize)]
struct LighterMarketStats<'a> {
    market_id: u32,
    #[serde(borrow)]
    index_price: &'a str,
    #[serde(borrow)]
    mark_price: &'a str,
    /// Running rate for the current hour, in **percent**.
    #[serde(borrow)]
    current_funding_rate: &'a str,
    /// Last hourly settlement, epoch ms.
    funding_timestamp: i64,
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
    /// `trade`, `liquidation`, ... (absent on older frames).
    #[serde(borrow, rename = "type")]
    trade_type: Option<&'a str>,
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
            if let Some(id) = guard.find_id_case_insensitive(sym) {
                resolved.push((id, sym.clone()));
            }
        }
        self.subscribe_messages_for_ids(&resolved)
    }

    fn pong_response(&self, frame: &[u8]) -> Option<String> {
        // Fast check before deserializing: server sends `{"type":"ping"}`.
        if frame.len() <= 64 && frame.windows(6).any(|w| w == b"\"ping\"") {
            #[derive(Deserialize)]
            struct PingOnly<'a> {
                #[serde(borrow, rename = "type")]
                msg_type: Option<&'a str>,
            }
            if let Ok(p) = serde_json::from_slice::<PingOnly<'_>>(frame)
                && p.msg_type == Some("ping")
            {
                return Some(r#"{"type":"pong"}"#.to_string());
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
            subscribe_messages: self.subscribe_messages_for_ids(&resolved),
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
        let start_len = out.len();
        match self.parse_order_book_delta_fast(bytes, registry, timings, out) {
            Ok(outcome) => outcome,
            Err(FastJsonErr::NeedsFallback | FastJsonErr::Syntax) => {
                out.truncate(start_len);
                self.parse_frame_serde(bytes, registry, timings, out)
            }
        }
    }
}

impl LighterAdapter {
    /// Zero-allocation single-pass fast path for `update/order_book` delta frames.
    /// Streams `bids` and `asks` directly into `out` without allocating intermediate `Vec`s.
    #[inline]
    fn parse_order_book_delta_fast(
        &self,
        bytes: &[u8],
        registry: &SymbolRegistry,
        timings: EventTimings,
        out: &mut Vec<NormalizedEvent>,
    ) -> Result<ParseOutcome, FastJsonErr> {
        let mut cur = JsonCursor::new(bytes);
        let mut is_delta_type = false;
        let mut symbol_opt: Option<SymbolId> = None;
        let mut env_offset: Option<u64> = None;
        let mut ob_offset: Option<u64> = None;
        let mut last_updated_at: Option<i64> = None;
        let mut timestamp: Option<i64> = None;
        let mut saw_ob = false;
        let mut early_err: Option<ParseOutcome> = None;
        let start_len = out.len();

        cur.read_object(|key, c| match key {
            b"type" => {
                let t = c.read_raw_str()?;
                if t != b"update/order_book" {
                    return Err(FastJsonErr::NeedsFallback);
                }
                is_delta_type = true;
                Ok(())
            }
            b"error" => {
                if !c.try_read_null() {
                    return Err(FastJsonErr::NeedsFallback);
                }
                Ok(())
            }
            b"channel" => {
                let ch = c.read_raw_str()?;
                let Some(id_bytes) = ch.strip_prefix(b"order_book:") else {
                    return Err(FastJsonErr::NeedsFallback);
                };
                let Some(market_id) = parse_ascii_u64(id_bytes).and_then(|v| u32::try_from(v).ok())
                else {
                    return Err(FastJsonErr::NeedsFallback);
                };
                match self.resolve_market_id(registry, market_id) {
                    Some(sym) => symbol_opt = Some(sym),
                    None => {
                        early_err = Some(ParseOutcome::Error(format!(
                            "unmapped lighter market_id {market_id} on '{}'",
                            String::from_utf8_lossy(ch)
                        )));
                    }
                }
                Ok(())
            }
            b"offset" => {
                env_offset = Some(c.read_u64()?);
                Ok(())
            }
            b"last_updated_at" => {
                last_updated_at = Some(c.read_i64()?);
                Ok(())
            }
            b"timestamp" => {
                timestamp = Some(c.read_i64()?);
                Ok(())
            }
            b"order_book" => {
                if !is_delta_type || early_err.is_some() {
                    if early_err.is_some() {
                        return c.skip_value();
                    }
                    return Err(FastJsonErr::NeedsFallback);
                }
                let Some(symbol) = symbol_opt else {
                    return Err(FastJsonErr::NeedsFallback);
                };
                saw_ob = true;

                c.read_object(|ok, oc| match ok {
                    b"offset" => {
                        ob_offset = Some(oc.read_u64()?);
                        Ok(())
                    }
                    b"bids" => oc.read_array(|lc| {
                        let mut px_b: Option<&[u8]> = None;
                        let mut sz_b: Option<&[u8]> = None;
                        lc.read_object(|lk, lcur| match lk {
                            b"price" => {
                                px_b = Some(lcur.read_raw_str()?);
                                Ok(())
                            }
                            b"size" => {
                                sz_b = Some(lcur.read_raw_str()?);
                                Ok(())
                            }
                            _ => lcur.skip_value(),
                        })?;
                        if early_err.is_some() {
                            return Ok(());
                        }
                        let (Some(pb), Some(sb)) = (px_b, sz_b) else {
                            return Err(FastJsonErr::NeedsFallback);
                        };
                        let (Some(price), Some(qty)) = (parse_fixed_e8(pb), parse_fixed_e8(sb))
                        else {
                            early_err = Some(ParseOutcome::Error(format!(
                                "invalid lighter delta bid price={} size={}",
                                String::from_utf8_lossy(pb),
                                String::from_utf8_lossy(sb),
                            )));
                            return Ok(());
                        };
                        out.push(NormalizedEvent {
                            venue: VenueId::Lighter,
                            symbol,
                            seq: 0,
                            timings,
                            payload: MarketEvent::BookDelta {
                                side: Side::Bid,
                                price,
                                qty,
                                is_last_in_batch: false,
                            },
                        });
                        Ok(())
                    }),
                    b"asks" => oc.read_array(|lc| {
                        let mut px_b: Option<&[u8]> = None;
                        let mut sz_b: Option<&[u8]> = None;
                        lc.read_object(|lk, lcur| match lk {
                            b"price" => {
                                px_b = Some(lcur.read_raw_str()?);
                                Ok(())
                            }
                            b"size" => {
                                sz_b = Some(lcur.read_raw_str()?);
                                Ok(())
                            }
                            _ => lcur.skip_value(),
                        })?;
                        if early_err.is_some() {
                            return Ok(());
                        }
                        let (Some(pb), Some(sb)) = (px_b, sz_b) else {
                            return Err(FastJsonErr::NeedsFallback);
                        };
                        let (Some(price), Some(qty)) = (parse_fixed_e8(pb), parse_fixed_e8(sb))
                        else {
                            early_err = Some(ParseOutcome::Error(format!(
                                "invalid lighter delta ask price={} size={}",
                                String::from_utf8_lossy(pb),
                                String::from_utf8_lossy(sb),
                            )));
                            return Ok(());
                        };
                        out.push(NormalizedEvent {
                            venue: VenueId::Lighter,
                            symbol,
                            seq: 0,
                            timings,
                            payload: MarketEvent::BookDelta {
                                side: Side::Ask,
                                price,
                                qty,
                                is_last_in_batch: false,
                            },
                        });
                        Ok(())
                    }),
                    _ => oc.skip_value(),
                })
            }
            _ => c.skip_value(),
        })?;

        cur.expect_eof()?;
        if let Some(err) = early_err {
            out.truncate(start_len);
            return Ok(err);
        }
        if !is_delta_type || !saw_ob {
            return Err(FastJsonErr::NeedsFallback);
        }

        let total = out.len() - start_len;
        if total == 0 {
            return Ok(ParseOutcome::Control);
        }

        let seq = env_offset.or(ob_offset).unwrap_or(0);
        let ts_ns = last_updated_at
            .or(timestamp)
            .map(normalize_lighter_ts_ns)
            .unwrap_or(0);
        let base_seq = if seq > 0 && (total as u64) < LIGHTER_OFFSET_STRIDE {
            seq.checked_mul(LIGHTER_OFFSET_STRIDE)
        } else {
            None
        };

        let slice = &mut out[start_len..];
        for (i, ev) in slice.iter_mut().enumerate() {
            ev.timings.exchange_ts_ns = ts_ns;
            ev.seq = base_seq.map_or(0, |b| b + (i as u64) + 1);
        }
        if let Some(last) = slice.last_mut()
            && let MarketEvent::BookDelta {
                is_last_in_batch, ..
            } = &mut last.payload
        {
            *is_last_in_batch = true;
        }
        Ok(ParseOutcome::Events(total))
    }

    #[cold]
    fn parse_frame_serde(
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

        if let Some(err_raw) = env.error
            && err_raw.get() != "null"
        {
            return ParseOutcome::Error(format!("lighter error: {}", err_raw.get()));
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
            // The subscribe snapshot replays recent history; only live updates are new events.
            let is_live_update = env.msg_type == Some("update/trade");
            let start = out.len();
            let trades = env.trades.iter().map(|tr| (tr, false));
            let liqs = env.liquidation_trades.iter().map(|tr| (tr, true));
            for (tr, is_liquidation) in trades.chain(liqs) {
                let fail = |out: &mut Vec<NormalizedEvent>, msg: String| {
                    out.truncate(start);
                    ParseOutcome::Error(msg)
                };
                let symbol = tr
                    .market_id
                    .or(chan_market_id)
                    .and_then(|id| self.resolve_market_id(registry, id))
                    .or_else(|| {
                        tr.market_symbol
                            .and_then(|s| resolve_usd_or_base_symbol(registry, s))
                    });
                let Some(symbol) = symbol else {
                    return fail(
                        out,
                        format!(
                            "unmapped lighter trade symbol channel='{channel}' market_id={:?}",
                            tr.market_id
                        ),
                    );
                };
                let (Some(price), Some(qty)) = (
                    parse_fixed_e8(tr.price.as_bytes()),
                    parse_fixed_e8(tr.size.as_bytes()),
                ) else {
                    return fail(
                        out,
                        format!(
                            "invalid lighter trade price={} size={}",
                            tr.price, tr.size
                        ),
                    );
                };
                let aggressor_side = match (tr.is_maker_ask, tr.side) {
                    (Some(true), _) => Side::Bid,
                    (Some(false), _) => Side::Ask,
                    (None, Some("buy" | "BUY" | "bid")) => Side::Bid,
                    (None, Some("sell" | "SELL" | "ask")) => Side::Ask,
                    (None, other) => {
                        return fail(
                            out,
                            format!(
                                "lighter trade {} has no taker side (is_maker_ask missing, side={other:?})",
                                tr.trade_id
                            ),
                        );
                    }
                };
                let mut e_timings = timings;
                e_timings.exchange_ts_ns = tr
                    .timestamp
                    .or(env.timestamp)
                    .map(normalize_lighter_ts_ns)
                    .unwrap_or(0);
                // A trade listed in both arrays of one frame prints once.
                let printed_already = is_liquidation
                    && env.trades.iter().any(|t| t.trade_id == tr.trade_id);
                if !printed_already {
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
                }
                if is_liquidation && is_live_update && self.extra.liquidations {
                    match tr.trade_type {
                        None | Some("liquidation") => {}
                        Some(other) => {
                            return fail(
                                out,
                                format!(
                                    "lighter liquidation_trades entry {} has type '{other}'",
                                    tr.trade_id
                                ),
                            );
                        }
                    }
                    if price <= 0 || qty <= 0 {
                        return fail(
                            out,
                            format!(
                                "non-positive lighter liquidation {} price={} size={}",
                                tr.trade_id, tr.price, tr.size
                            ),
                        );
                    }
                    out.push(NormalizedEvent {
                        venue: VenueId::Lighter,
                        symbol,
                        // Trade ids are global across markets (gaps of ~10^4) and listed newest
                        // first: not a sequence. Dedup hashes the payload, trade id included.
                        seq: 0,
                        timings: e_timings,
                        payload: MarketEvent::Liquidation {
                            // The liquidated account is the taker: its forced order's side.
                            side: aggressor_side,
                            price,
                            price_kind: LiquidationPriceKind::Fill,
                            qty,
                            trade_id: Some(tr.trade_id),
                        },
                    });
                }
            }
            if out.len() == start {
                return ParseOutcome::Control;
            }
            return ParseOutcome::Events(out.len() - start);
        }

        if channel.starts_with("market_stats:") {
            return self.parse_market_stats(channel, env.market_stats, env.timestamp, registry, timings, out);
        }

        ParseOutcome::Error(format!("unexpected lighter channel '{channel}'"))
    }

    fn parse_market_stats(
        &self,
        channel: &str,
        stats: Option<LighterMarketStats<'_>>,
        timestamp_ms: Option<i64>,
        registry: &SymbolRegistry,
        mut timings: EventTimings,
        out: &mut Vec<NormalizedEvent>,
    ) -> ParseOutcome {
        let Some(st) = stats else {
            return ParseOutcome::Error(format!("lighter '{channel}' frame missing market_stats"));
        };
        let Some(symbol) = self.resolve_market_id(registry, st.market_id) else {
            return ParseOutcome::Error(format!(
                "unmapped lighter market_id {} on '{channel}'",
                st.market_id
            ));
        };
        let (Some(mark_px), Some(index_px), Some(rate_pct_e8)) = (
            positive_px(st.mark_price.as_bytes()),
            positive_px(st.index_price.as_bytes()),
            parse_fixed_e8(st.current_funding_rate.as_bytes()),
        ) else {
            return ParseOutcome::Error(format!(
                "invalid lighter market_stats {} mark_price={} index_price={} current_funding_rate={}",
                st.market_id, st.mark_price, st.index_price, st.current_funding_rate
            ));
        };
        let next_funding_ts_ns = epoch_ms_to_ns(st.funding_timestamp)
            .and_then(|last| last.checked_add(LIGHTER_FUNDING_INTERVAL_NS));
        let (Some(next_funding_ts_ns), Some(ts_ns)) =
            (next_funding_ts_ns, timestamp_ms.and_then(epoch_ms_to_ns))
        else {
            return ParseOutcome::Error(format!(
                "lighter market_stats {} funding_timestamp={} timestamp={timestamp_ms:?}: need 13-digit epoch ms",
                st.market_id, st.funding_timestamp
            ));
        };
        timings.exchange_ts_ns = ts_ns;
        out.push(NormalizedEvent {
            venue: VenueId::Lighter,
            symbol,
            seq: 0,
            timings,
            payload: MarketEvent::MarkFunding {
                mark_px,
                index_px,
                // Percent -> fraction.
                funding_rate_e8: rate_pct_e8 / 100,
                next_funding_ts_ns,
            },
        });
        ParseOutcome::Events(1)
    }
}
