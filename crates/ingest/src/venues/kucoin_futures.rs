use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, bail};
use mm_core::{
    BookLevel, EventTimings, MarketEvent, NormalizedEvent, Side, SymbolRegistry, VenueId,
};
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::adapter::{ConnectionPlan, ParseOutcome, VenueAdapter};
use crate::venues::{parse_or_hash_raw_id, parse_raw_fixed_e8};

const KUCOIN_BULLET_PUBLIC_URL: &str = "https://api-futures.kucoin.com/api/v1/bullet-public";
const KUCOIN_PLACEHOLDER_WS: &str = "wss://ws-api-futures.kucoin.com/";

/// KuCoin Futures adapter (`tickerV2` + `execution` with dynamic `bullet-public` token bootstrap).
pub struct KucoinFuturesAdapter {
    http: reqwest::Client,
    connect_seq: AtomicU64,
}

impl Default for KucoinFuturesAdapter {
    fn default() -> Self {
        Self::new()
    }
}

impl KucoinFuturesAdapter {
    pub fn new() -> Self {
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .expect("reqwest client build");
        Self {
            http,
            connect_seq: AtomicU64::new(1),
        }
    }

    fn next_connect_id(&self) -> String {
        let seq = self.connect_seq.fetch_add(1, Ordering::Relaxed);
        let ns = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        format!("mm-{ns}-{seq}")
    }
}

#[derive(Deserialize)]
struct BulletPublicResponse {
    code: String,
    data: Option<BulletPublicData>,
}

#[derive(Deserialize)]
struct BulletPublicData {
    token: String,
    #[serde(rename = "instanceServers")]
    instance_servers: Vec<BulletInstanceServer>,
}

#[derive(Deserialize)]
struct BulletInstanceServer {
    endpoint: String,
    #[serde(rename = "pingInterval", default = "default_ping_interval_ms")]
    ping_interval: u64,
}

fn default_ping_interval_ms() -> u64 {
    18_000
}

#[derive(Deserialize)]
struct KucoinEnvelope<'a> {
    #[serde(borrow, rename = "type")]
    msg_type: &'a str,
    #[serde(borrow)]
    topic: Option<&'a str>,
    #[serde(borrow)]
    subject: Option<&'a str>,
    data: Option<&'a RawValue>,
    code: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct KucoinTickerV2<'a> {
    #[serde(borrow)]
    symbol: &'a str,
    sequence: u64,
    #[serde(rename = "bestBidPrice")]
    best_bid_price: &'a RawValue,
    #[serde(rename = "bestBidSize")]
    best_bid_size: &'a RawValue,
    #[serde(rename = "bestAskPrice")]
    best_ask_price: &'a RawValue,
    #[serde(rename = "bestAskSize")]
    best_ask_size: &'a RawValue,
    /// Nanosecond UTC epoch timestamp (19 digits).
    ts: i64,
}

#[derive(Deserialize)]
struct KucoinExecution<'a> {
    #[serde(borrow)]
    symbol: &'a str,
    sequence: u64,
    #[serde(borrow)]
    side: &'a str,
    size: &'a RawValue,
    price: &'a RawValue,
    #[serde(rename = "tradeId")]
    trade_id: Option<&'a RawValue>,
    /// Nanosecond UTC epoch timestamp (19 digits).
    ts: i64,
}

#[derive(Deserialize)]
struct KucoinDepth5<'a> {
    sequence: u64,
    #[serde(borrow, default)]
    bids: Vec<[&'a RawValue; 2]>,
    #[serde(borrow, default)]
    asks: Vec<[&'a RawValue; 2]>,
    ts: Option<i64>,
    timestamp: Option<i64>,
}

/// Converts canonical symbol (`"BTC-USDT"`) to KuCoin Futures contract (`"XBTUSDTM"`).
fn canonical_to_kucoin_symbol(sym: &str) -> String {
    if let Some((base, quote)) = sym.split_once('-') {
        let base_up = base.to_ascii_uppercase();
        let quote_up = quote.to_ascii_uppercase();
        let k_base = if base_up == "BTC" {
            "XBT"
        } else {
            base_up.as_str()
        };
        format!("{k_base}{quote_up}M")
    } else {
        sym.to_ascii_uppercase()
    }
}

/// Zero-allocation KuCoin Futures symbol resolution (`"XBTUSDTM"` -> `SymbolId` for `"BTC-USDT"`).
fn resolve_kucoin_symbol(registry: &SymbolRegistry, raw: &str) -> Option<mm_core::SymbolId> {
    if let Some(id) = registry.resolve_venue_symbol(raw) {
        return Some(id);
    }
    let stripped = raw.strip_suffix('M').unwrap_or(raw);
    let mut buf = [0u8; 32];
    let bytes = stripped.as_bytes();
    if bytes.len() > buf.len() {
        return None;
    }
    buf[..bytes.len()].copy_from_slice(bytes);
    if bytes.len() >= 3 && &buf[..3] == b"XBT" {
        buf[0] = b'B';
        buf[1] = b'T';
        buf[2] = b'C';
    }
    let mapped = std::str::from_utf8(&buf[..bytes.len()]).ok()?;
    registry.resolve_venue_symbol(mapped)
}

/// Normalizes KuCoin timestamps (usually 19-digit ns; occasionally ms on `timestamp`).
#[inline]
fn normalize_kucoin_ts_ns(ts: i64) -> i64 {
    if ts >= 1_000_000_000_000_000_000 {
        ts
    } else if ts >= 1_000_000_000_000_000 {
        ts.saturating_mul(1_000)
    } else if ts > 0 {
        ts.saturating_mul(1_000_000)
    } else {
        0
    }
}

#[async_trait::async_trait]
impl VenueAdapter for KucoinFuturesAdapter {
    fn venue_id(&self) -> VenueId {
        VenueId::KucoinFutures
    }

    fn ws_urls(&self, _symbols: &[String]) -> Vec<String> {
        vec![KUCOIN_PLACEHOLDER_WS.to_string()]
    }

    fn subscribe_messages(&self, symbols: &[String]) -> Vec<String> {
        let mut msgs = Vec::with_capacity(symbols.len() * 2);
        for (i, sym) in symbols.iter().enumerate() {
            let k_sym = canonical_to_kucoin_symbol(sym);
            msgs.push(format!(
                r#"{{"id":"t-{i}","type":"subscribe","topic":"/contractMarket/tickerV2:{k_sym}","response":true}}"#
            ));
            msgs.push(format!(
                r#"{{"id":"e-{i}","type":"subscribe","topic":"/contractMarket/execution:{k_sym}","response":true}}"#
            ));
        }
        msgs
    }

    fn heartbeat_interval(&self) -> Option<Duration> {
        Some(Duration::from_secs(15))
    }

    fn ping_message(&self) -> Option<String> {
        Some(r#"{"id":"mm-ping","type":"ping"}"#.to_string())
    }

    fn wait_for_welcome_before_subscribe(&self) -> bool {
        true
    }

    async fn resolve_connection_plan(&self, symbols: &[String]) -> anyhow::Result<ConnectionPlan> {
        let resp = self
            .http
            .post(KUCOIN_BULLET_PUBLIC_URL)
            .send()
            .await
            .context("KuCoin bullet-public POST failed")?;
        let status = resp.status();
        if !status.is_success() {
            bail!("KuCoin bullet-public returned HTTP {status}");
        }
        let body: BulletPublicResponse = resp
            .json()
            .await
            .context("KuCoin bullet-public JSON decode failed")?;
        if body.code != "200000" {
            bail!("KuCoin bullet-public returned code '{}'", body.code);
        }
        let data = body
            .data
            .context("KuCoin bullet-public missing data field")?;
        let server = data
            .instance_servers
            .into_iter()
            .next()
            .context("KuCoin bullet-public returned empty instanceServers")?;

        let connect_id = self.next_connect_id();
        let sep = if server.endpoint.contains('?') {
            '&'
        } else {
            '?'
        };
        let url = format!(
            "{}{sep}token={}&connectId={connect_id}",
            server.endpoint, data.token
        );

        let hb_ms = (server.ping_interval.saturating_mul(3) / 4).clamp(5_000, 30_000);
        Ok(ConnectionPlan {
            urls: vec![url],
            subscribe_messages: self.subscribe_messages(symbols),
            heartbeat_interval: Some(Duration::from_millis(hb_ms)),
            ping_message: self.ping_message(),
        })
    }

    fn parse_frame(
        &self,
        bytes: &[u8],
        registry: &SymbolRegistry,
        timings: EventTimings,
        out: &mut Vec<NormalizedEvent>,
    ) -> ParseOutcome {
        let env: KucoinEnvelope<'_> = match serde_json::from_slice(bytes) {
            Ok(e) => e,
            Err(err) => return ParseOutcome::Error(format!("kucoin envelope: {err}")),
        };

        match env.msg_type {
            "welcome" | "ack" | "pong" => return ParseOutcome::Control,
            "error" => {
                let code = env.code.map(|c| c.get()).unwrap_or("");
                let data = env.data.map(|d| d.get()).unwrap_or("");
                return ParseOutcome::Error(format!("kucoin error code={code} data={data}"));
            }
            "message" => {}
            other => {
                return ParseOutcome::Error(format!("unexpected kucoin type '{other}'"));
            }
        }

        let Some(raw_data) = env.data else {
            return ParseOutcome::Error(format!(
                "kucoin message subject={:?} missing data",
                env.subject
            ));
        };

        match env.subject {
            Some("tickerV2") => {
                let tick: KucoinTickerV2<'_> = match serde_json::from_str(raw_data.get()) {
                    Ok(t) => t,
                    Err(err) => return ParseOutcome::Error(format!("kucoin tickerV2: {err}")),
                };
                let Some(symbol) = resolve_kucoin_symbol(registry, tick.symbol) else {
                    return ParseOutcome::Error(format!("unknown kucoin symbol '{}'", tick.symbol));
                };
                let (Some(bid_px), Some(bid_qty), Some(ask_px), Some(ask_qty)) = (
                    parse_raw_fixed_e8(tick.best_bid_price),
                    parse_raw_fixed_e8(tick.best_bid_size),
                    parse_raw_fixed_e8(tick.best_ask_price),
                    parse_raw_fixed_e8(tick.best_ask_size),
                ) else {
                    return ParseOutcome::Error(format!(
                        "invalid kucoin tickerV2 numbers bp={} bs={} ap={} as={}",
                        tick.best_bid_price.get(),
                        tick.best_bid_size.get(),
                        tick.best_ask_price.get(),
                        tick.best_ask_size.get()
                    ));
                };
                let mut e_timings = timings;
                e_timings.exchange_ts_ns = normalize_kucoin_ts_ns(tick.ts);
                out.push(NormalizedEvent {
                    venue: VenueId::KucoinFutures,
                    symbol,
                    seq: tick.sequence,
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
            Some("match") => {
                let tr: KucoinExecution<'_> = match serde_json::from_str(raw_data.get()) {
                    Ok(t) => t,
                    Err(err) => return ParseOutcome::Error(format!("kucoin execution: {err}")),
                };
                let Some(symbol) = resolve_kucoin_symbol(registry, tr.symbol) else {
                    return ParseOutcome::Error(format!("unknown kucoin symbol '{}'", tr.symbol));
                };
                let (Some(price), Some(qty)) =
                    (parse_raw_fixed_e8(tr.price), parse_raw_fixed_e8(tr.size))
                else {
                    return ParseOutcome::Error(format!(
                        "invalid kucoin execution numbers price={} size={}",
                        tr.price.get(),
                        tr.size.get()
                    ));
                };
                let aggressor_side = match tr.side {
                    "buy" => Side::Bid,
                    "sell" => Side::Ask,
                    other => {
                        return ParseOutcome::Error(format!("unknown kucoin side '{other}'"));
                    }
                };
                let trade_id = tr
                    .trade_id
                    .map(parse_or_hash_raw_id)
                    .unwrap_or(tr.sequence);
                let mut e_timings = timings;
                e_timings.exchange_ts_ns = normalize_kucoin_ts_ns(tr.ts);
                out.push(NormalizedEvent {
                    venue: VenueId::KucoinFutures,
                    symbol,
                    seq: tr.sequence,
                    timings: e_timings,
                    payload: MarketEvent::Trade {
                        price,
                        qty,
                        aggressor_side,
                        trade_id,
                    },
                });
                ParseOutcome::Events(1)
            }
            Some("level2") => {
                let raw_sym = env
                    .topic
                    .and_then(|t| t.rsplit_once(':').map(|(_, s)| s))
                    .unwrap_or("");
                let Some(symbol) = resolve_kucoin_symbol(registry, raw_sym) else {
                    return ParseOutcome::Error(format!("unknown kucoin depth symbol '{raw_sym}'"));
                };
                let depth: KucoinDepth5<'_> = match serde_json::from_str(raw_data.get()) {
                    Ok(d) => d,
                    Err(err) => return ParseOutcome::Error(format!("kucoin level2: {err}")),
                };
                let mut bids = Vec::with_capacity(depth.bids.len());
                for [px_raw, qty_raw] in &depth.bids {
                    let (Some(price), Some(qty)) =
                        (parse_raw_fixed_e8(px_raw), parse_raw_fixed_e8(qty_raw))
                    else {
                        return ParseOutcome::Error(format!(
                            "invalid kucoin level2 bid [{}, {}]",
                            px_raw.get(),
                            qty_raw.get()
                        ));
                    };
                    bids.push(BookLevel::new(price, qty));
                }
                let mut asks = Vec::with_capacity(depth.asks.len());
                for [px_raw, qty_raw] in &depth.asks {
                    let (Some(price), Some(qty)) =
                        (parse_raw_fixed_e8(px_raw), parse_raw_fixed_e8(qty_raw))
                    else {
                        return ParseOutcome::Error(format!(
                            "invalid kucoin level2 ask [{}, {}]",
                            px_raw.get(),
                            qty_raw.get()
                        ));
                    };
                    asks.push(BookLevel::new(price, qty));
                }
                let mut e_timings = timings;
                e_timings.exchange_ts_ns = depth
                    .ts
                    .map(normalize_kucoin_ts_ns)
                    .or_else(|| depth.timestamp.map(normalize_kucoin_ts_ns))
                    .unwrap_or(0);
                out.push(NormalizedEvent {
                    venue: VenueId::KucoinFutures,
                    symbol,
                    seq: depth.sequence,
                    timings: e_timings,
                    payload: MarketEvent::BookSnapshot { bids, asks },
                });
                ParseOutcome::Events(1)
            }
            other => ParseOutcome::Error(format!("unexpected kucoin subject {other:?}")),
        }
    }
}
