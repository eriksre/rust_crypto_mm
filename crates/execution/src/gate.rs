use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use hmac::{Hmac, Mac};
use mm_core::{
    CancelRequest, ClientOrderId, ExchangeOrderId, ExecutionGateway, ExecutionReport, Fill,
    GatewayError, MonotonicClock, OrderAck, OrderIntent, OrderStatus, Price, Qty, Side, SymbolId,
    SymbolRegistry, TimeInForce, VenueId, parse_fixed_e8,
};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use sha2::{Digest, Sha512};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, error, info, warn};

use crate::net::{
    connect_ws_with_timeout, jittered_backoff, unix_timestamp_ns, unix_timestamp_secs,
};

type HmacSha512 = Hmac<Sha512>;

/// Futures-dedicated REST host: 0.65 ms warm TTFB from Tokyo vs 14.34 ms for `api.gateio.ws`
/// (`knowledge/measured.md` M-011, Squad 2).
pub const GATE_DEFAULT_REST_BASE: &str = "https://fx-api.gateio.ws";
pub const GATE_DEFAULT_WS_BASE: &str = "wss://fx-ws.gateio.ws/v4/ws";
pub const GATE_DEFAULT_SETTLE: &str = "usdt";

const GATE_CLIENT_ID_MAX_BYTES: usize = 28;
const GATE_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(25);
/// A live socket answers every 25 s `futures.ping` with a pong: two missed pongs plus slack means
/// the socket is silently dead (blackholed) and the supervisor must reconnect.
const GATE_READ_IDLE_TIMEOUT: Duration =
    Duration::from_secs(2 * GATE_HEARTBEAT_INTERVAL.as_secs() + 10);
const MAX_PENDING_REPORTS: usize = 4096;
const MAX_PENDING_FILLS: usize = 4096;
const WS_OUTBOUND_QUEUE_CAP: usize = 512;

/// Pure-Rust SHA-512 hex digest (lowercase).
pub fn sha512_hex(input: &[u8]) -> String {
    let mut hasher = Sha512::new();
    hasher.update(input);
    hex::encode(hasher.finalize())
}

/// Pure-Rust HMAC-SHA512 hex digest (lowercase).
pub fn hmac_sha512_hex(secret: &str, payload: &str) -> String {
    let mut mac =
        HmacSha512::new_from_slice(secret.as_bytes()).expect("HMAC accepts keys of any length");
    mac.update(payload.as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

/// Gate.io v4 REST signature:
/// `hmac_sha512_hex(secret, "{METHOD}\n{PATH}\n{QUERY}\n{sha512_hex(BODY)}\n{TIMESTAMP}")`.
pub fn sign_gate_rest(
    secret: &str,
    method: &str,
    path: &str,
    query: &str,
    body: &str,
    timestamp_secs: u64,
) -> String {
    let body_hash = sha512_hex(body.as_bytes());
    let canonical = format!(
        "{}\n{}\n{}\n{}\n{}",
        method.to_ascii_uppercase(),
        path,
        query,
        body_hash,
        timestamp_secs
    );
    hmac_sha512_hex(secret, &canonical)
}

/// Gate.io WS API `futures.login` signature (`req_param` omitted -> empty string).
pub fn sign_gate_ws_login(secret: &str, timestamp_secs: u64) -> String {
    sign_gate_ws_order(secret, "futures.login", "", timestamp_secs)
}

/// Gate.io WS API request signature (`futures.order_batch_place`, `futures.order_cancel_ids`, etc.):
/// `hmac_sha512_hex(secret, "api\n{channel}\n{req_param_json_or_empty}\n{timestamp_secs}")`.
pub fn sign_gate_ws_order(
    secret: &str,
    channel: &str,
    req_param_json: &str,
    timestamp_secs: u64,
) -> String {
    let canonical = format!("api\n{channel}\n{req_param_json}\n{timestamp_secs}");
    hmac_sha512_hex(secret, &canonical)
}

/// Gate.io WS private channel subscribe signature (`futures.usertrades`):
/// `hmac_sha512_hex(secret, "channel={channel}&event=subscribe&time={timestamp_secs}")`.
pub fn sign_gate_ws_subscribe(secret: &str, channel: &str, timestamp_secs: u64) -> String {
    let canonical = format!("channel={channel}&event=subscribe&time={timestamp_secs}");
    hmac_sha512_hex(secret, &canonical)
}

/// Gate.io API credentials loaded strictly from environment variables and redacted in `Debug`.
#[derive(Clone)]
pub struct GateCredentials {
    api_key: String,
    api_secret: String,
    uid: Option<String>,
}

impl fmt::Debug for GateCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GateCredentials")
            .field("api_key", &"[REDACTED]")
            .field("api_secret", &"[REDACTED]")
            .field("uid", &self.uid)
            .finish()
    }
}

impl GateCredentials {
    /// Loads `GATE_API_KEY`, `GATE_API_SECRET`, and optional `GATE_UID` from the environment.
    pub fn from_env() -> Result<Self, GatewayError> {
        let api_key = std::env::var("GATE_API_KEY")
            .map_err(|_| GatewayError::Auth("missing env var GATE_API_KEY".to_string()))?;
        let api_secret = std::env::var("GATE_API_SECRET")
            .map_err(|_| GatewayError::Auth("missing env var GATE_API_SECRET".to_string()))?;
        let uid = std::env::var("GATE_UID")
            .ok()
            .filter(|s| !s.trim().is_empty());
        Self::new(api_key, api_secret, uid)
    }

    pub fn new(
        api_key: String,
        api_secret: String,
        uid: Option<String>,
    ) -> Result<Self, GatewayError> {
        if api_key.trim().is_empty() || api_secret.trim().is_empty() {
            return Err(GatewayError::Auth(
                "Gate API key and secret must be non-empty".to_string(),
            ));
        }
        Ok(Self {
            api_key,
            api_secret,
            uid,
        })
    }

    #[inline]
    pub fn api_key(&self) -> &str {
        &self.api_key
    }

    #[inline]
    pub fn uid(&self) -> Option<&str> {
        self.uid.as_deref()
    }
}

/// Configuration for [`GateExecutionGateway`].
#[derive(Debug, Clone)]
pub struct GateConfig {
    pub rest_base_url: String,
    pub ws_url: String,
    pub settle: String,
    pub http_timeout: Duration,
    pub connect_timeout: Duration,
    pub ws_request_timeout: Duration,
    pub max_idempotent_retries: u32,
    pub retry_base_delay: Duration,
    pub retry_max_delay: Duration,
    /// First private-WS reconnect delay (doubles per failed attempt, +/-25% jitter).
    pub reconnect_base_delay: Duration,
    /// Cap on the private-WS reconnect delay.
    pub reconnect_max_delay: Duration,
}

impl Default for GateConfig {
    fn default() -> Self {
        Self {
            rest_base_url: GATE_DEFAULT_REST_BASE.to_string(),
            ws_url: format!("{GATE_DEFAULT_WS_BASE}/{GATE_DEFAULT_SETTLE}"),
            settle: GATE_DEFAULT_SETTLE.to_string(),
            http_timeout: Duration::from_secs(5),
            connect_timeout: Duration::from_secs(5),
            ws_request_timeout: Duration::from_secs(5),
            max_idempotent_retries: 3,
            retry_base_delay: Duration::from_millis(150),
            retry_max_delay: Duration::from_secs(2),
            reconnect_base_delay: Duration::from_millis(250),
            reconnect_max_delay: Duration::from_secs(30),
        }
    }
}

impl GateConfig {
    pub fn validate(&self) -> Result<(), GatewayError> {
        if self.rest_base_url.trim().is_empty() || self.ws_url.trim().is_empty() {
            return Err(GatewayError::InvalidRequest(
                "Gate REST and WS URLs must be non-empty".to_string(),
            ));
        }
        if self.settle.trim().is_empty()
            || !self.settle.bytes().all(|b| b.is_ascii_alphanumeric())
        {
            return Err(GatewayError::InvalidRequest(format!(
                "invalid Gate settle currency '{}'",
                self.settle
            )));
        }
        if self.http_timeout.is_zero()
            || self.connect_timeout.is_zero()
            || self.ws_request_timeout.is_zero()
        {
            return Err(GatewayError::InvalidRequest(
                "Gate timeouts must be > 0".to_string(),
            ));
        }
        if self.reconnect_base_delay.is_zero()
            || self.reconnect_max_delay < self.reconnect_base_delay
        {
            return Err(GatewayError::InvalidRequest(
                "Gate reconnect delays must satisfy 0 < base <= max".to_string(),
            ));
        }
        Ok(())
    }
}

// ============================================================================
// Typed Gate.io Wire Schemas (zero `serde_json::Value` on the hot path)
// ============================================================================

#[inline]
fn is_false(v: &bool) -> bool {
    !*v
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct GateOrderParam {
    pub contract: String,
    /// Signed contract count (`+N` for Bid, `-N` for Ask).
    pub size: i64,
    pub price: String,
    pub tif: String,
    /// Client order ID prefixed with `"t-"` (max 28 bytes).
    pub text: String,
    #[serde(default, skip_serializing_if = "is_false")]
    pub reduce_only: bool,
}

#[derive(Debug, Serialize)]
pub struct GateWsApiEnvelope<'a> {
    pub time: u64,
    pub channel: &'a str,
    pub event: &'static str,
    pub payload: GateWsApiPayload<'a>,
}

/// `Debug` redacts `api_key` and `signature`, so a logged envelope never carries credentials.
#[derive(Serialize)]
pub struct GateWsApiPayload<'a> {
    pub req_id: String,
    pub timestamp: String,
    pub api_key: &'a str,
    pub signature: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub req_param: Option<Box<RawValue>>,
}

impl fmt::Debug for GateWsApiPayload<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GateWsApiPayload")
            .field("req_id", &self.req_id)
            .field("timestamp", &self.timestamp)
            .field("api_key", &"[REDACTED]")
            .field("signature", &"[REDACTED]")
            .field("req_param", &self.req_param)
            .finish()
    }
}

#[derive(Debug, Serialize)]
pub struct GateWsSubscribeEnvelope<'a> {
    pub time: u64,
    pub channel: &'a str,
    pub event: &'static str,
    pub payload: [String; 2],
    pub auth: GateWsSubscribeAuth<'a>,
}

/// `Debug` redacts `key` and `sign`, so a logged envelope never carries credentials.
#[derive(Serialize)]
pub struct GateWsSubscribeAuth<'a> {
    pub method: &'static str,
    #[serde(rename = "KEY")]
    pub key: &'a str,
    #[serde(rename = "SIGN")]
    pub sign: String,
}

impl fmt::Debug for GateWsSubscribeAuth<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GateWsSubscribeAuth")
            .field("method", &self.method)
            .field("key", &"[REDACTED]")
            .field("sign", &"[REDACTED]")
            .finish()
    }
}

#[derive(Debug, Serialize)]
pub struct GateWsPing {
    pub time: u64,
    pub channel: &'static str,
    pub event: &'static str,
}

#[derive(Debug, Deserialize)]
pub struct GateWsIncomingFrame {
    #[serde(default)]
    pub channel: Option<String>,
    #[serde(default)]
    pub event: Option<String>,
    #[serde(default)]
    pub ack: Option<bool>,
    #[serde(default)]
    pub request_id: Option<String>,
    #[serde(default)]
    pub header: Option<GateWsResponseHeader>,
    #[serde(default)]
    pub data: Option<GateWsResponseData>,
    #[serde(default)]
    pub result: Option<Box<RawValue>>,
}

#[derive(Debug, Deserialize)]
pub struct GateWsResponseHeader {
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub channel: Option<String>,
    #[serde(default)]
    pub request_id: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct GateWsResponseData {
    #[serde(default)]
    pub result: Option<Box<RawValue>>,
    #[serde(default)]
    pub errs: Option<GateWsErrorDetail>,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct GateWsErrorDetail {
    #[serde(default)]
    pub label: Option<String>,
    #[serde(default)]
    pub message: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct GateWsLoginResult {
    #[serde(default)]
    pub uid: Option<String>,
}

/// One order object from `order_batch_place` replies and `futures.orders` updates.
#[derive(Debug, Clone, Deserialize)]
pub struct GateWsOrderResult {
    #[serde(default)]
    pub id: Option<i64>,
    #[serde(default)]
    pub text: Option<String>,
    #[serde(default)]
    pub contract: Option<String>,
    /// `"open"` or `"finished"` (filled, cancelled, IOC/FOK remainder killed, ...).
    #[serde(default)]
    pub status: Option<String>,
    /// Signed order size in contracts.
    #[serde(default)]
    pub size: Option<i64>,
    /// Contracts never filled (signed like `size`); `0` once fully filled.
    #[serde(default)]
    pub left: Option<i64>,
    /// Why a finished order finished (`filled`, `cancelled`, `ioc`, `reduce_only`, `stp`, ...).
    #[serde(default)]
    pub finish_as: Option<String>,
    #[serde(default)]
    pub succeeded: Option<bool>,
    #[serde(default)]
    pub label: Option<String>,
    #[serde(default)]
    pub message: Option<String>,
}

/// An order id as Gate echoes it: a JSON string (`"t-123"`, `"58123"`) or a bare number.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GateWsOrderId {
    Text(String),
    Number(u64),
}

impl fmt::Display for GateWsOrderId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Text(text) => f.write_str(text),
            Self::Number(n) => write!(f, "{n}"),
        }
    }
}

impl<'de> Deserialize<'de> for GateWsOrderId {
    /// Visits the scalar directly: no intermediate `serde_json::Value` or buffered content.
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct IdVisitor;

        impl serde::de::Visitor<'_> for IdVisitor {
            type Value = GateWsOrderId;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a Gate order id string or non-negative integer")
            }

            fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<Self::Value, E> {
                Ok(GateWsOrderId::Number(v))
            }

            fn visit_i64<E: serde::de::Error>(self, v: i64) -> Result<Self::Value, E> {
                u64::try_from(v)
                    .map(GateWsOrderId::Number)
                    .map_err(|_| E::custom(format!("negative Gate order id {v}")))
            }

            fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Self::Value, E> {
                Ok(GateWsOrderId::Text(v.to_string()))
            }
        }

        deserializer.deserialize_any(IdVisitor)
    }
}

/// One per-order entry of a `futures.order_cancel_ids` reply.
#[derive(Debug, Clone, Deserialize)]
pub struct GateWsCancelResult {
    #[serde(default)]
    pub id: Option<GateWsOrderId>,
    #[serde(default)]
    pub succeeded: Option<bool>,
    #[serde(default)]
    pub label: Option<String>,
    #[serde(default)]
    pub message: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct GateWsUserTrade {
    #[serde(default)]
    pub order_id: Option<String>,
    #[serde(default)]
    pub text: Option<String>,
    #[serde(default)]
    pub contract: Option<String>,
    #[serde(default)]
    pub size: Option<i64>,
    #[serde(default)]
    pub price: Option<String>,
    #[serde(default)]
    pub fee: Option<String>,
    #[serde(default)]
    pub role: Option<String>,
    #[serde(default)]
    pub create_time_ms: Option<i64>,
}

/// Typed REST position record returned by `GET /api/v4/futures/{settle}/positions`.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct GateRestPosition {
    pub contract: String,
    pub size: i64,
    #[serde(default)]
    pub entry_price: String,
    #[serde(default)]
    pub mark_price: String,
    #[serde(default)]
    pub realised_pnl: String,
    #[serde(default)]
    pub unrealised_pnl: String,
}

/// Typed REST open order record returned by `GET /api/v4/futures/{settle}/orders?status=open`.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct GateRestOpenOrder {
    pub id: i64,
    pub contract: String,
    pub size: i64,
    #[serde(default)]
    pub left: i64,
    pub price: String,
    #[serde(default)]
    pub tif: String,
    #[serde(default)]
    pub text: String,
    #[serde(default)]
    pub status: String,
}

/// Futures account balances returned by `GET /api/v4/futures/{settle}/accounts` (decimal strings).
#[derive(Debug, Deserialize)]
struct GateFuturesAccountRaw {
    /// `position_margin + order_margin + available`.
    total: String,
    unrealised_pnl: String,
}

/// Typed REST contract metadata returned by `GET /api/v4/futures/{settle}/contracts/{contract}`.
#[derive(Debug, Clone, Deserialize)]
pub struct GateContractMetaRaw {
    pub name: String,
    pub quanto_multiplier: String,
    #[serde(default)]
    pub order_price_round: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GateContractMeta {
    /// Contract size in base asset `1e-8` fixed-point units.
    pub quanto_multiplier_e8: i64,
}

// ============================================================================
// Pure Protocol Formatting & Conversion Helpers
// ============================================================================

/// Formats `ClientOrderId` into Gate.io's required `"t-<id>"` text field (<= 28 bytes).
pub fn format_gate_client_order_id(cid: ClientOrderId) -> Result<String, GatewayError> {
    let text = format!("t-{}", cid.0);
    if text.len() > GATE_CLIENT_ID_MAX_BYTES {
        return Err(GatewayError::InvalidRequest(format!(
            "Gate client text '{text}' exceeds {GATE_CLIENT_ID_MAX_BYTES} bytes"
        )));
    }
    Ok(text)
}

/// Parses a Gate.io `"t-<u64>"` client text field back into [`ClientOrderId`].
pub fn parse_gate_client_order_id(text: &str) -> Option<ClientOrderId> {
    text.strip_prefix("t-")?.parse::<u64>().ok().map(ClientOrderId)
}

/// Maps [`TimeInForce`] to Gate.io's `tif` wire strings.
pub const fn gate_tif_str(tif: TimeInForce) -> &'static str {
    match tif {
        TimeInForce::PostOnly => "poc",
        TimeInForce::Gtc => "gtc",
        TimeInForce::Ioc => "ioc",
        TimeInForce::Fok => "fok",
    }
}

/// Converts base-unit fixed-point [`Qty`] to signed Gate.io integer contracts using exact `i128`
/// rounding (`round(qty_e8 / quanto_multiplier_e8)`).
pub fn base_qty_to_gate_contracts(
    qty: Qty,
    side: Side,
    quanto_multiplier_e8: i64,
) -> Result<i64, GatewayError> {
    if !qty.is_positive() {
        return Err(GatewayError::InvalidRequest(format!(
            "order qty must be positive, got {}",
            qty
        )));
    }
    if quanto_multiplier_e8 <= 0 {
        return Err(GatewayError::InvalidRequest(format!(
            "invalid Gate quanto_multiplier_e8: {quanto_multiplier_e8}"
        )));
    }
    let q = qty.raw() as i128;
    let mult = quanto_multiplier_e8 as i128;
    let contracts = (q + mult / 2) / mult;
    if contracts <= 0 || contracts > i64::MAX as i128 {
        return Err(GatewayError::InvalidRequest(format!(
            "order qty {qty} rounds to invalid Gate contract count {contracts} (quanto_e8={quanto_multiplier_e8})"
        )));
    }
    let signed = match side {
        Side::Bid => contracts as i64,
        Side::Ask => -(contracts as i64),
    };
    Ok(signed)
}

/// Converts a canonical symbol (`"BTC-USDT"`) to Gate.io's underscore contract (`"BTC_USDT"`).
pub fn symbol_to_gate_contract(
    symbols: &SymbolRegistry,
    symbol: SymbolId,
) -> Result<String, GatewayError> {
    let (base, quote) = symbols.split_base_quote(symbol).ok_or_else(|| {
        GatewayError::InvalidRequest(format!("unknown symbol {symbol} in SymbolRegistry"))
    })?;
    Ok(format!("{base}_{quote}"))
}

/// Builds a signed JSON string for `futures.login`.
pub fn build_gate_login_payload(
    credentials: &GateCredentials,
    req_id: String,
    timestamp_secs: u64,
) -> Result<String, GatewayError> {
    let signature = sign_gate_ws_login(&credentials.api_secret, timestamp_secs);
    let envelope = GateWsApiEnvelope {
        time: timestamp_secs,
        channel: "futures.login",
        event: "api",
        payload: GateWsApiPayload {
            req_id,
            timestamp: timestamp_secs.to_string(),
            api_key: credentials.api_key(),
            signature,
            req_param: None,
        },
    };
    serde_json::to_string(&envelope)
        .map_err(|e| GatewayError::Internal(format!("serialize Gate login envelope: {e}")))
}

/// Builds a signed JSON string for `futures.order_batch_place`, embedding the exact signed
/// `req_param` JSON bytes via `RawValue`.
pub fn build_gate_order_batch_payload(
    credentials: &GateCredentials,
    req_id: String,
    orders: &[GateOrderParam],
    timestamp_secs: u64,
) -> Result<String, GatewayError> {
    let req_param_json = serde_json::to_string(orders)
        .map_err(|e| GatewayError::Internal(format!("serialize Gate order batch params: {e}")))?;
    let signature = sign_gate_ws_order(
        &credentials.api_secret,
        "futures.order_batch_place",
        &req_param_json,
        timestamp_secs,
    );
    let raw_param = RawValue::from_string(req_param_json)
        .map_err(|e| GatewayError::Internal(format!("wrap Gate req_param raw JSON: {e}")))?;
    let envelope = GateWsApiEnvelope {
        time: timestamp_secs,
        channel: "futures.order_batch_place",
        event: "api",
        payload: GateWsApiPayload {
            req_id,
            timestamp: timestamp_secs.to_string(),
            api_key: credentials.api_key(),
            signature,
            req_param: Some(raw_param),
        },
    };
    serde_json::to_string(&envelope)
        .map_err(|e| GatewayError::Internal(format!("serialize Gate order batch envelope: {e}")))
}

/// Builds a signed JSON string for `futures.order_cancel_ids`.
pub fn build_gate_cancel_ids_payload(
    credentials: &GateCredentials,
    req_id: String,
    ids: &[String],
    timestamp_secs: u64,
) -> Result<String, GatewayError> {
    let req_param_json = serde_json::to_string(ids)
        .map_err(|e| GatewayError::Internal(format!("serialize Gate cancel IDs: {e}")))?;
    let signature = sign_gate_ws_order(
        &credentials.api_secret,
        "futures.order_cancel_ids",
        &req_param_json,
        timestamp_secs,
    );
    let raw_param = RawValue::from_string(req_param_json)
        .map_err(|e| GatewayError::Internal(format!("wrap Gate cancel req_param raw JSON: {e}")))?;
    let envelope = GateWsApiEnvelope {
        time: timestamp_secs,
        channel: "futures.order_cancel_ids",
        event: "api",
        payload: GateWsApiPayload {
            req_id,
            timestamp: timestamp_secs.to_string(),
            api_key: credentials.api_key(),
            signature,
            req_param: Some(raw_param),
        },
    };
    serde_json::to_string(&envelope)
        .map_err(|e| GatewayError::Internal(format!("serialize Gate cancel envelope: {e}")))
}

/// Builds a signed JSON string for `futures.usertrades` private subscription.
pub fn build_gate_usertrades_subscribe_payload(
    credentials: &GateCredentials,
    uid: &str,
    timestamp_secs: u64,
) -> Result<String, GatewayError> {
    build_gate_private_subscribe_payload(credentials, "futures.usertrades", uid, timestamp_secs)
}

/// Builds a signed JSON string for `futures.orders` private subscription (order lifecycle:
/// venue-side cancels, IOC remainders, liquidations finish orders that never trade again).
pub fn build_gate_orders_subscribe_payload(
    credentials: &GateCredentials,
    uid: &str,
    timestamp_secs: u64,
) -> Result<String, GatewayError> {
    build_gate_private_subscribe_payload(credentials, "futures.orders", uid, timestamp_secs)
}

fn build_gate_private_subscribe_payload(
    credentials: &GateCredentials,
    channel: &'static str,
    uid: &str,
    timestamp_secs: u64,
) -> Result<String, GatewayError> {
    let sign = sign_gate_ws_subscribe(&credentials.api_secret, channel, timestamp_secs);
    let envelope = GateWsSubscribeEnvelope {
        time: timestamp_secs,
        channel,
        event: "subscribe",
        payload: [uid.to_string(), "!all".to_string()],
        auth: GateWsSubscribeAuth {
            method: "api_key",
            key: credentials.api_key(),
            sign,
        },
    };
    serde_json::to_string(&envelope)
        .map_err(|e| GatewayError::Internal(format!("serialize Gate subscribe envelope: {e}")))
}

/// Evaluates a Gate.io WS API response frame fail-closed.
/// Requires `header.status == "200"` AND `data.errs.is_none()`.
pub fn validate_gate_ws_response(frame: &GateWsIncomingFrame) -> Result<(), GatewayError> {
    let status = frame
        .header
        .as_ref()
        .and_then(|h| h.status.as_deref())
        .unwrap_or("");
    if status != "200" {
        let detail = frame
            .data
            .as_ref()
            .and_then(|d| d.errs.as_ref())
            .map(|e| {
                format!(
                    "{}: {}",
                    e.label.as_deref().unwrap_or("UNKNOWN"),
                    e.message.as_deref().unwrap_or("")
                )
            })
            .unwrap_or_else(|| format!("non-200 WS status '{status}'"));
        return Err(GatewayError::Rejected(detail));
    }
    if let Some(errs) = frame.data.as_ref().and_then(|d| d.errs.as_ref()) {
        return Err(GatewayError::Rejected(format!(
            "{}: {}",
            errs.label.as_deref().unwrap_or("UNKNOWN"),
            errs.message.as_deref().unwrap_or("")
        )));
    }
    Ok(())
}

/// Returns `true` for Gate.io post-only rejection labels.
pub fn is_gate_post_only_reject(label: Option<&str>) -> bool {
    matches!(
        label,
        Some("ORDER_POC_IMMEDIATE" | "ORDER_POST_ONLY_FAILED")
    )
}

// ============================================================================
// GateExecutionGateway
// ============================================================================

const MAX_TRACKED_SUBMITTED_CIDS: usize = 10_000;

/// Cumulative fill state of one submitted order, built from `futures.usertrades` deltas.
#[derive(Debug, Clone, Copy)]
struct GateOrderFills {
    symbol: SymbolId,
    side: Side,
    /// Contracts the order will fill in total: the submitted size, or `size - left` once the venue
    /// finished it (`None` for trades of orders this process did not submit).
    size_contracts: Option<i128>,
    /// Terminal status to report once `filled_contracts` reaches `size_contracts` (`None` while the
    /// order is still open: `Filled` then). Set when the venue reports the order finished.
    finish_status: Option<OrderStatus>,
    filled_contracts: i128,
    /// `sum(qty_e8 * price_e8)` (unscaled `1e-16`) for the exact VWAP.
    notional_e16: i128,
    fee_e8: i128,
}

#[derive(Default)]
struct GateSharedState {
    outbound_tx: Option<mpsc::Sender<String>>,
    pending_reqs: HashMap<String, oneshot::Sender<GateWsIncomingFrame>>,
    reports: VecDeque<ExecutionReport>,
    fills: VecDeque<Fill>,
    submitted_cids: HashSet<ClientOrderId>,
    submitted_cids_fifo: VecDeque<ClientOrderId>,
    order_fills: HashMap<ClientOrderId, GateOrderFills>,
    order_fills_fifo: VecDeque<ClientOrderId>,
    contract_meta: HashMap<SymbolId, GateContractMeta>,
    resolved_uid: Option<String>,
    missing_contract_meta_drops: u64,
    trade_parse_errors: u64,
    order_update_parse_errors: u64,
    fee_parse_errors: u64,
    /// The reports queued when fee accounting degraded were delivered by one `poll_reports()`;
    /// every later poll fails (set only while `fee_parse_errors > 0`).
    fee_error_drained: bool,
    dropped_fills: u64,
    dropped_reports: u64,
    ws_reconnects: u64,
    supervisor_running: bool,
}

/// Asynchronous Gate.io USDT Perpetual Futures execution gateway.
pub struct GateExecutionGateway {
    config: GateConfig,
    credentials: GateCredentials,
    symbols: Arc<SymbolRegistry>,
    clock: MonotonicClock,
    http: reqwest::Client,
    req_seq: Arc<AtomicU64>,
    state: Arc<Mutex<GateSharedState>>,
    /// Dropping the gateway drops this sender, which stops the WS reconnect supervisor.
    shutdown_tx: watch::Sender<()>,
}

/// Everything a (re)connection of the private WebSocket needs, shareable with background tasks.
#[derive(Clone)]
struct GateWsSession {
    config: GateConfig,
    credentials: GateCredentials,
    symbols: Arc<SymbolRegistry>,
    state: Arc<Mutex<GateSharedState>>,
    req_seq: Arc<AtomicU64>,
}

/// One live private-WS connection: its reader/writer tasks and the channel reporting its death.
struct GateWsConn {
    conn_id: u64,
    closed_rx: mpsc::Receiver<String>,
    tasks: [JoinHandle<()>; 2],
}

impl GateWsConn {
    fn abort(&self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

impl GateExecutionGateway {
    pub fn new(
        config: GateConfig,
        credentials: GateCredentials,
        symbols: SymbolRegistry,
        clock: MonotonicClock,
    ) -> Result<Self, GatewayError> {
        config.validate()?;
        let http = reqwest::Client::builder()
            .connect_timeout(config.connect_timeout)
            .timeout(config.http_timeout)
            .build()
            .map_err(|e| GatewayError::Internal(format!("build Gate HTTP client: {e}")))?;

        let initial_uid = credentials.uid().map(ToOwned::to_owned);
        let (shutdown_tx, _) = watch::channel(());
        Ok(Self {
            config,
            credentials,
            symbols: Arc::new(symbols),
            clock,
            http,
            req_seq: Arc::new(AtomicU64::new(1)),
            state: Arc::new(Mutex::new(GateSharedState {
                reports: VecDeque::with_capacity(256),
                resolved_uid: initial_uid,
                ..GateSharedState::default()
            })),
            shutdown_tx,
        })
    }

    /// Registers `quanto_multiplier_e8` for a symbol (either preloaded from config or fetched via
    /// [`Self::fetch_contract_meta`]).
    pub fn register_contract_meta(&self, symbol: SymbolId, quanto_multiplier_e8: i64) {
        self.state
            .lock()
            .contract_meta
            .insert(symbol, GateContractMeta { quanto_multiplier_e8 });
    }

    /// Number of incoming `futures.usertrades` fills dropped because `contract_meta` was missing.
    pub fn missing_contract_meta_drops(&self) -> u64 {
        self.state.lock().missing_contract_meta_drops
    }

    /// Number of `ClientOrderId` entries currently retained in the bounded deduplication set.
    pub fn tracked_submitted_cid_count(&self) -> usize {
        self.state.lock().submitted_cids.len()
    }

    /// `futures.usertrades` entries dropped because a required field was missing or invalid.
    pub fn trade_parse_errors(&self) -> u64 {
        self.state.lock().trade_parse_errors
    }

    /// Trades whose `fee` could not be parsed. While non-zero, `submit()` refuses new orders and
    /// every `poll_reports()` after the one delivering the queued reports fails with `Internal`.
    pub fn fee_parse_errors(&self) -> u64 {
        self.state.lock().fee_parse_errors
    }

    /// `futures.orders` entries dropped because they could not be parsed.
    pub fn order_update_parse_errors(&self) -> u64 {
        self.state.lock().order_update_parse_errors
    }

    /// Execution reports dropped (oldest first) because nobody drained `poll_reports()`.
    pub fn dropped_reports(&self) -> u64 {
        self.state.lock().dropped_reports
    }

    /// Successful private-WS reconnections. Fills during a gap are not replayed by Gate; callers
    /// should reconcile positions over REST whenever this increases.
    pub fn ws_reconnects(&self) -> u64 {
        self.state.lock().ws_reconnects
    }

    /// Drains per-trade venue fills (signed side from the trade size, exact price, fee, role).
    pub fn poll_fills(&self) -> Vec<Fill> {
        self.state.lock().fills.drain(..).collect()
    }

    /// Converts an [`OrderIntent`] into a typed [`GateOrderParam`] using registered contract meta.
    pub fn build_order_param(&self, intent: &OrderIntent) -> Result<GateOrderParam, GatewayError> {
        let st = self.state.lock();
        Self::build_order_param_locked(&self.symbols, &st, intent)
    }

    fn build_order_param_locked(
        symbols: &SymbolRegistry,
        st: &GateSharedState,
        intent: &OrderIntent,
    ) -> Result<GateOrderParam, GatewayError> {
        let contract = symbol_to_gate_contract(symbols, intent.symbol)?;
        let quanto_e8 = st
            .contract_meta
            .get(&intent.symbol)
            .map(|m| m.quanto_multiplier_e8)
            .ok_or_else(|| {
                GatewayError::InvalidRequest(format!(
                    "missing Gate quanto_multiplier for {contract}; call fetch_contract_meta first"
                ))
            })?;
        let size = base_qty_to_gate_contracts(intent.qty, intent.side, quanto_e8)?;
        let text = format_gate_client_order_id(intent.client_order_id)?;
        Ok(GateOrderParam {
            contract,
            size,
            price: intent.price.to_string(),
            tif: gate_tif_str(intent.tif).to_string(),
            text,
            reduce_only: intent.reduce_only,
        })
    }

    fn next_req_id(&self, prefix: &str) -> String {
        next_req_id(&self.req_seq, prefix)
    }

    fn ws_session(&self) -> GateWsSession {
        GateWsSession {
            config: self.config.clone(),
            credentials: self.credentials.clone(),
            symbols: Arc::clone(&self.symbols),
            state: Arc::clone(&self.state),
            req_seq: Arc::clone(&self.req_seq),
        }
    }

    /// Connects the private WebSocket, performs `futures.login`, subscribes `futures.usertrades`
    /// and `futures.orders`, and starts the background reader + 25s ping heartbeat loop. A socket
    /// silent for 60 s is treated as dead. The initial connection fails
    /// loudly to the caller; afterwards a supervisor reconnects with capped exponential backoff +
    /// jitter whenever the connection drops (submits fail with `Connection` while disconnected).
    pub async fn connect(&self) -> Result<(), GatewayError> {
        {
            let mut st = self.state.lock();
            if st.supervisor_running {
                return Err(GatewayError::InvalidRequest(
                    "Gate private WS is already connected and supervised".to_string(),
                ));
            }
            st.supervisor_running = true;
        }
        let session = self.ws_session();
        let conn = match session.establish(1).await {
            Ok(conn) => conn,
            Err(err) => {
                self.state.lock().supervisor_running = false;
                return Err(err);
            }
        };
        tokio::spawn(supervise_gate_ws(session, conn, self.shutdown_tx.subscribe()));
        Ok(())
    }

    fn handle_ws_text(state: &Mutex<GateSharedState>, symbols: &SymbolRegistry, text: &str) {
        let Ok(frame) = serde_json::from_str::<GateWsIncomingFrame>(text) else {
            debug!("ignoring unrecognized Gate WS frame");
            return;
        };

        // Ignore intermediate ack frames per protocol spec.
        if frame.ack == Some(true) {
            return;
        }

        // Route API request responses by request_id.
        let req_id = frame
            .request_id
            .clone()
            .or_else(|| frame.header.as_ref().and_then(|h| h.request_id.clone()));
        if let Some(id) = req_id {
            let waiter = state.lock().pending_reqs.remove(&id);
            if let Some(tx) = waiter {
                let _ = tx.send(frame);
                return;
            }
        }

        if frame.channel.as_deref() == Some("futures.orders")
            && frame.event.as_deref() == Some("update")
        {
            Self::handle_order_updates(state, symbols, text, frame.result.as_deref());
            return;
        }

        // Handle private usertrades stream updates.
        if frame.channel.as_deref() == Some("futures.usertrades")
            && frame.event.as_deref() == Some("update")
        {
            let parsed = frame
                .result
                .as_deref()
                .map(|raw| serde_json::from_str::<Vec<GateWsUserTrade>>(raw.get()));
            let mut st = state.lock();
            match parsed {
                Some(Ok(trades)) => {
                    for trade in &trades {
                        if let Err(reason) = apply_user_trade(&mut st, symbols, trade) {
                            st.trade_parse_errors = st.trade_parse_errors.saturating_add(1);
                            error!(
                                venue = "gate",
                                reason = %reason,
                                order_id = ?trade.order_id,
                                text = ?trade.text,
                                contract = ?trade.contract,
                                parse_errors = st.trade_parse_errors,
                                "dropping invalid Gate futures.usertrades entry"
                            );
                        }
                    }
                }
                Some(Err(err)) => {
                    st.trade_parse_errors = st.trade_parse_errors.saturating_add(1);
                    error!(
                        venue = "gate",
                        error = %err,
                        snippet = %truncate_for_log(text),
                        parse_errors = st.trade_parse_errors,
                        "unparseable Gate futures.usertrades update; fills in this frame are lost"
                    );
                }
                None => {
                    st.trade_parse_errors = st.trade_parse_errors.saturating_add(1);
                    error!(
                        venue = "gate",
                        snippet = %truncate_for_log(text),
                        "Gate futures.usertrades update without result"
                    );
                }
            }
        }
    }

    /// Applies `futures.orders` lifecycle updates: a `finished` order of ours never fills again,
    /// so it gets a terminal report (releasing exposure) once all of its trades have arrived.
    fn handle_order_updates(
        state: &Mutex<GateSharedState>,
        symbols: &SymbolRegistry,
        text: &str,
        result: Option<&RawValue>,
    ) {
        let parsed = result.map(|raw| serde_json::from_str::<Vec<GateWsOrderResult>>(raw.get()));
        let mut st = state.lock();
        let orders = match parsed {
            Some(Ok(orders)) => orders,
            Some(Err(err)) => {
                st.order_update_parse_errors = st.order_update_parse_errors.saturating_add(1);
                error!(
                    venue = "gate",
                    error = %err,
                    snippet = %truncate_for_log(text),
                    parse_errors = st.order_update_parse_errors,
                    "unparseable Gate futures.orders update; order lifecycle in this frame is lost"
                );
                return;
            }
            None => {
                st.order_update_parse_errors = st.order_update_parse_errors.saturating_add(1);
                error!(
                    venue = "gate",
                    snippet = %truncate_for_log(text),
                    "Gate futures.orders update without result"
                );
                return;
            }
        };
        let wall_ns = unix_timestamp_ns();
        for order in &orders {
            if order.status.as_deref() != Some("finished") {
                continue;
            }
            let Some(cid) = order.text.as_deref().and_then(parse_gate_client_order_id) else {
                debug!(venue = "gate", text = ?order.text, "ignoring finished Gate order not placed by this gateway");
                continue;
            };
            let Some(symbol) = order
                .contract
                .as_deref()
                .and_then(|c| symbols.resolve_venue_symbol(c))
            else {
                st.order_update_parse_errors = st.order_update_parse_errors.saturating_add(1);
                error!(
                    venue = "gate",
                    client_order_id = %cid,
                    contract = ?order.contract,
                    "finished Gate order with an unknown contract; its exposure is NOT released"
                );
                continue;
            };
            if let Err(reason) = apply_order_finished(&mut st, cid, symbol, order, wall_ns) {
                st.order_update_parse_errors = st.order_update_parse_errors.saturating_add(1);
                error!(
                    venue = "gate",
                    client_order_id = %cid,
                    reason = %reason,
                    "invalid finished Gate order update; its exposure is NOT released"
                );
            }
        }
    }

    async fn send_ws_request(
        &self,
        req_id: String,
        payload: String,
    ) -> Result<GateWsIncomingFrame, GatewayError> {
        send_ws_request(&self.state, self.config.ws_request_timeout, req_id, payload).await
    }

    // ========================================================================
    // REST Startup Reconciliation & Idempotent Operations (Bounded Jittered Retry)
    // ========================================================================

    /// Fetches contract metadata (`quanto_multiplier`) and caches it for order sizing.
    pub async fn fetch_contract_meta(
        &self,
        contract: &str,
    ) -> Result<GateContractMeta, GatewayError> {
        let path = format!("/api/v4/futures/{}/contracts/{contract}", self.config.settle);
        let raw: GateContractMetaRaw = self
            .rest_idempotent_json(reqwest::Method::GET, &path, "", false)
            .await?;
        let quanto_multiplier_e8 = parse_fixed_e8(raw.quanto_multiplier.as_bytes()).ok_or_else(
            || {
                GatewayError::Internal(format!(
                    "invalid Gate quanto_multiplier '{}' for {contract}",
                    raw.quanto_multiplier
                ))
            },
        )?;
        if quanto_multiplier_e8 <= 0 {
            return Err(GatewayError::Internal(format!(
                "non-positive Gate quanto_multiplier for {contract}"
            )));
        }
        let meta = GateContractMeta {
            quanto_multiplier_e8,
        };
        if let Some(sym) = self.symbols.resolve_venue_symbol(&raw.name) {
            self.register_contract_meta(sym, quanto_multiplier_e8);
        }
        Ok(meta)
    }

    /// Startup/resync REST position reconciliation:
    /// `GET /api/v4/futures/{settle}/positions` (optionally filtered by `contract`).
    pub async fn reconcile_positions(
        &self,
        contract: Option<&str>,
    ) -> Result<Vec<GateRestPosition>, GatewayError> {
        let path = format!("/api/v4/futures/{}/positions", self.config.settle);
        let query = contract
            .map(|c| format!("contract={c}"))
            .unwrap_or_default();
        self.rest_idempotent_json(reqwest::Method::GET, &path, &query, true)
            .await
    }

    /// Startup/resync REST open-order reconciliation:
    /// `GET /api/v4/futures/{settle}/orders?status=open[&contract=...]`.
    pub async fn reconcile_open_orders(
        &self,
        contract: Option<&str>,
    ) -> Result<Vec<GateRestOpenOrder>, GatewayError> {
        let path = format!("/api/v4/futures/{}/orders", self.config.settle);
        let query = match contract {
            Some(c) => format!("status=open&contract={c}"),
            None => "status=open".to_string(),
        };
        self.rest_idempotent_json(reqwest::Method::GET, &path, &query, true)
            .await
    }

    /// Exchange-authoritative futures account equity in settle-currency `1e-8` units:
    /// `total + unrealised_pnl` from `GET /api/v4/futures/{settle}/accounts`. Fails loudly on a
    /// missing or non-decimal field instead of treating it as `0`.
    pub async fn fetch_account_equity_e8(&self) -> Result<i128, GatewayError> {
        let path = format!("/api/v4/futures/{}/accounts", self.config.settle);
        let account: GateFuturesAccountRaw = self
            .rest_idempotent_json(reqwest::Method::GET, &path, "", true)
            .await?;
        let parse = |field: &str, raw: &str| {
            parse_fixed_e8(raw.as_bytes())
                .map(i128::from)
                .ok_or_else(|| {
                    GatewayError::Internal(format!(
                        "Gate futures account {field} {raw:?} is not a decimal"
                    ))
                })
        };
        Ok(parse("total", &account.total)? + parse("unrealised_pnl", &account.unrealised_pnl)?)
    }

    async fn rest_idempotent_json<T: serde::de::DeserializeOwned>(
        &self,
        method: reqwest::Method,
        path: &str,
        query: &str,
        signed: bool,
    ) -> Result<T, GatewayError> {
        let url = if query.is_empty() {
            format!("{}{}", self.config.rest_base_url, path)
        } else {
            format!("{}{}?{}", self.config.rest_base_url, path, query)
        };

        let max_attempts = self.config.max_idempotent_retries.saturating_add(1);
        let mut last_err = None;

        for attempt in 0..max_attempts {
            let mut req = self
                .http
                .request(method.clone(), &url)
                .header("Accept", "application/json")
                .header("Content-Type", "application/json");

            if signed {
                let ts = unix_timestamp_secs();
                let sign = sign_gate_rest(
                    &self.credentials.api_secret,
                    method.as_str(),
                    path,
                    query,
                    "",
                    ts,
                );
                req = req
                    .header("KEY", self.credentials.api_key())
                    .header("Timestamp", ts.to_string())
                    .header("SIGN", sign);
            }

            match req.send().await {
                Ok(resp) => {
                    let status = resp.status();
                    if status.is_success() {
                        return resp.json::<T>().await.map_err(|e| {
                            GatewayError::Internal(format!(
                                "failed to decode Gate REST response for {path}: {e}"
                            ))
                        });
                    }
                    let body = resp.text().await.unwrap_or_default();
                    let transient = status.as_u16() == 429 || status.is_server_error();
                    let err = if status.as_u16() == 429 {
                        GatewayError::RateLimited(format!(
                            "Gate REST {method} {path} returned 429: {body}"
                        ))
                    } else if status.as_u16() == 401 || status.as_u16() == 403 {
                        GatewayError::Auth(format!(
                            "Gate REST {method} {path} auth error {status}: {body}"
                        ))
                    } else {
                        GatewayError::Rejected(format!(
                            "Gate REST {method} {path} failed with {status}: {body}"
                        ))
                    };
                    if !transient || attempt + 1 >= max_attempts {
                        return Err(err);
                    }
                    warn!(
                        method = %method,
                        path = path,
                        status = status.as_u16(),
                        attempt = attempt + 1,
                        "retrying transient Gate idempotent REST call"
                    );
                    last_err = Some(err);
                }
                Err(e) => {
                    let err = if e.is_timeout() {
                        GatewayError::Timeout(format!("Gate REST {method} {path} timed out: {e}"))
                    } else {
                        GatewayError::Connection(format!("Gate REST {method} {path} failed: {e}"))
                    };
                    if attempt + 1 >= max_attempts {
                        return Err(err);
                    }
                    warn!(
                        method = %method,
                        path = path,
                        attempt = attempt + 1,
                        error = %e,
                        "retrying transient Gate idempotent REST error"
                    );
                    last_err = Some(err);
                }
            }

            let delay = jittered_backoff(
                self.config.retry_base_delay,
                attempt,
                self.config.retry_max_delay,
            );
            tokio::time::sleep(delay).await;
        }

        Err(last_err.unwrap_or_else(|| GatewayError::Internal("Gate REST retry exhausted".into())))
    }
}

#[async_trait]
impl ExecutionGateway for GateExecutionGateway {
    async fn submit(&self, intents: &[OrderIntent]) -> Result<Vec<OrderAck>, GatewayError> {
        if intents.is_empty() {
            return Ok(Vec::new());
        }

        // Atomically check historical + intra-batch client_order_id dedup, build order params,
        // and record submitted CIDs into the bounded dedup set under a single lock acquisition.
        // Never blind-retry non-idempotent order submission!
        let params = {
            let mut st = self.state.lock();
            if st.fee_parse_errors > 0 {
                return Err(GatewayError::Rejected(format!(
                    "Gate fee accounting degraded ({} unparseable trade fees); refusing new orders until operator reconciliation",
                    st.fee_parse_errors
                )));
            }
            let mut batch_seen = HashSet::with_capacity(intents.len());
            for intent in intents {
                if st.submitted_cids.contains(&intent.client_order_id)
                    || !batch_seen.insert(intent.client_order_id)
                {
                    return Err(GatewayError::Rejected(format!(
                        "duplicate client_order_id {} already submitted to Gate",
                        intent.client_order_id
                    )));
                }
            }
            let mut built = Vec::with_capacity(intents.len());
            for intent in intents {
                built.push(Self::build_order_param_locked(&self.symbols, &st, intent)?);
            }
            for (intent, param) in intents.iter().zip(&built) {
                if st.submitted_cids.insert(intent.client_order_id) {
                    st.submitted_cids_fifo.push_back(intent.client_order_id);
                    while st.submitted_cids.len() > MAX_TRACKED_SUBMITTED_CIDS {
                        if let Some(oldest) = st.submitted_cids_fifo.pop_front() {
                            st.submitted_cids.remove(&oldest);
                        } else {
                            break;
                        }
                    }
                }
                track_order_fills(
                    &mut st,
                    intent.client_order_id,
                    GateOrderFills {
                        symbol: intent.symbol,
                        side: intent.side,
                        size_contracts: Some(param.size.unsigned_abs() as i128),
                        finish_status: None,
                        filled_contracts: 0,
                        notional_e16: 0,
                        fee_e8: 0,
                    },
                );
            }
            built
        };

        let req_id = self.next_req_id("submit");
        let payload = build_gate_order_batch_payload(
            &self.credentials,
            req_id.clone(),
            &params,
            unix_timestamp_secs(),
        )?;

        let resp = self.send_ws_request(req_id, payload).await?;
        validate_gate_ws_response(&resp)?;

        let (ack_mono_ns, wall_ns) = self.clock.now_pair();
        let results: Vec<GateWsOrderResult> = resp
            .data
            .as_ref()
            .and_then(|d| d.result.as_deref())
            .map(|raw| serde_json::from_str(raw.get()))
            .transpose()
            .map_err(|e| GatewayError::Internal(format!("decode Gate order batch result: {e}")))?
            .unwrap_or_default();

        let mut acks = Vec::with_capacity(intents.len());
        let mut st = self.state.lock();
        for (idx, intent) in intents.iter().enumerate() {
            match results.get(idx) {
                None => {
                    // Fail closed on truncated batch responses instead of assuming success.
                    let reason = format!(
                        "TRUNCATED_BATCH_RESPONSE: missing Gate result at index {idx} (expected {}, got {})",
                        intents.len(),
                        results.len()
                    );
                    error!(
                        client_order_id = %intent.client_order_id,
                        symbol = %intent.symbol,
                        index = idx,
                        expected = intents.len(),
                        actual = results.len(),
                        "Gate order_batch_place response truncated; failing closed as Rejected"
                    );
                    st.order_fills.remove(&intent.client_order_id);
                    push_report(
                        &mut st,
                        ExecutionReport {
                            client_order_id: intent.client_order_id,
                            exchange_order_id: None,
                            venue: VenueId::GateFutures,
                            symbol: intent.symbol,
                            status: OrderStatus::Rejected,
                            filled_qty: Qty::ZERO,
                            avg_fill_price: None,
                            fee_e8: 0,
                            reject_reason: Some(reason),
                            ts_wall_ns: wall_ns,
                        },
                    );
                    acks.push(OrderAck {
                        client_order_id: intent.client_order_id,
                        exchange_order_id: None,
                        ack_mono_ns,
                    });
                }
                Some(item) => {
                    let label = item.label.as_deref();
                    let succeeded = item
                        .succeeded
                        .unwrap_or_else(|| label.is_none() && item.id.is_some());
                    let eid = item.id.map(|id| ExchangeOrderId(id.to_string()));

                    if !succeeded || is_gate_post_only_reject(label) {
                        let reason = format!(
                            "{}: {}",
                            label.unwrap_or("ORDER_REJECTED"),
                            item.message.as_deref().unwrap_or("")
                        );
                        st.order_fills.remove(&intent.client_order_id);
                        push_report(
                            &mut st,
                            ExecutionReport {
                                client_order_id: intent.client_order_id,
                                exchange_order_id: eid.clone(),
                                venue: VenueId::GateFutures,
                                symbol: intent.symbol,
                                status: OrderStatus::Rejected,
                                filled_qty: Qty::ZERO,
                                avg_fill_price: None,
                                fee_e8: 0,
                                reject_reason: Some(reason),
                                ts_wall_ns: wall_ns,
                            },
                        );
                    } else if item.status.as_deref() == Some("finished") {
                        // IOC/FOK (or reduce-only/STP) orders can finish inside the placement
                        // reply and never appear as open: report them terminal now so their
                        // reserved exposure is released instead of leaking as an open order.
                        if let Err(reason) = apply_order_finished(
                            &mut st,
                            intent.client_order_id,
                            intent.symbol,
                            item,
                            wall_ns,
                        ) {
                            error!(
                                venue = "gate",
                                client_order_id = %intent.client_order_id,
                                reason = %reason,
                                "invalid finished Gate order in placement reply; exposure stays reserved until futures.orders or cancel_all"
                            );
                        }
                    } else if !st.order_fills.contains_key(&intent.client_order_id) {
                        // Trades or `futures.orders` already reported it terminal while this reply
                        // was in flight: never report a finished order as open again.
                        debug!(
                            venue = "gate",
                            client_order_id = %intent.client_order_id,
                            "placement reply arrived after the order's terminal report; no New report"
                        );
                    } else {
                        push_report(
                            &mut st,
                            ExecutionReport {
                                client_order_id: intent.client_order_id,
                                exchange_order_id: eid.clone(),
                                venue: VenueId::GateFutures,
                                symbol: intent.symbol,
                                status: OrderStatus::New,
                                filled_qty: Qty::ZERO,
                                avg_fill_price: None,
                                fee_e8: 0,
                                reject_reason: None,
                                ts_wall_ns: wall_ns,
                            },
                        );
                    }

                    acks.push(OrderAck {
                        client_order_id: intent.client_order_id,
                        exchange_order_id: eid,
                        ack_mono_ns,
                    });
                }
            }
        }

        Ok(acks)
    }

    async fn cancel(&self, cancels: &[CancelRequest]) -> Result<(), GatewayError> {
        if cancels.is_empty() {
            return Ok(());
        }
        let ids: Vec<String> = cancels
            .iter()
            .map(|c| format_gate_client_order_id(c.client_order_id))
            .collect::<Result<_, _>>()?;

        // Cancels are idempotent: allow bounded retry on transient timeout/connection error.
        let max_attempts = self.config.max_idempotent_retries.saturating_add(1);
        for attempt in 0..max_attempts {
            let req_id = self.next_req_id("cancel");
            let payload = build_gate_cancel_ids_payload(
                &self.credentials,
                req_id.clone(),
                &ids,
                unix_timestamp_secs(),
            )?;
            match self.send_ws_request(req_id, payload).await {
                Ok(resp) => {
                    validate_gate_ws_response(&resp)?;
                    return check_gate_cancel_results(&resp, &ids);
                }
                Err(err @ (GatewayError::Timeout(_) | GatewayError::Connection(_)))
                    if attempt + 1 < max_attempts =>
                {
                    warn!(attempt = attempt + 1, error = %err, "retrying idempotent Gate WS cancel");
                    let delay = jittered_backoff(
                        self.config.retry_base_delay,
                        attempt,
                        self.config.retry_max_delay,
                    );
                    tokio::time::sleep(delay).await;
                }
                Err(err) => return Err(err),
            }
        }
        error!("Gate WS cancel retry loop unexpectedly exited");
        Err(GatewayError::Internal("Gate cancel retry exhausted".into()))
    }

    async fn cancel_all(&self, _venue: VenueId, symbol: SymbolId) -> Result<(), GatewayError> {
        let contract = symbol_to_gate_contract(&self.symbols, symbol)?;
        let path = format!("/api/v4/futures/{}/orders", self.config.settle);
        let query = format!("contract={contract}");
        let _canceled: Vec<GateRestOpenOrder> = self
            .rest_idempotent_json(reqwest::Method::DELETE, &path, &query, true)
            .await?;
        Ok(())
    }

    /// Drains queued reports. Once a trade fee could not be parsed, the cumulative fees reported
    /// for that order are understated: the one poll after it still delivers the queued reports
    /// (the bad-fee trade's position update must reach the risk ledger), and every poll after
    /// that fails with `Internal` (a risk wrapper halts on it), even when new reports arrived,
    /// until the operator reconciles.
    async fn poll_reports(&self) -> Result<Vec<ExecutionReport>, GatewayError> {
        let mut st = self.state.lock();
        if st.fee_parse_errors > 0 {
            if st.fee_error_drained || st.reports.is_empty() {
                return Err(GatewayError::Internal(format!(
                    "Gate fee accounting degraded: {} trade fee(s) could not be parsed; reported fees and PnL are understated until operator reconciliation",
                    st.fee_parse_errors
                )));
            }
            st.fee_error_drained = true;
        }
        Ok(st.reports.drain(..).collect())
    }
}

/// Confirms every id of a `futures.order_cancel_ids` reply succeeded. A missing result, a
/// missing entry, or `succeeded != true` (e.g. `ORDER_NOT_FOUND`) is an error: the caller must
/// not treat those orders as cancelled (their exposure is released by terminal reports instead).
fn check_gate_cancel_results(
    resp: &GateWsIncomingFrame,
    ids: &[String],
) -> Result<(), GatewayError> {
    let raw = resp
        .data
        .as_ref()
        .and_then(|d| d.result.as_deref())
        .ok_or_else(|| {
            GatewayError::Internal(format!(
                "Gate cancel reply has no per-order result; cannot confirm {} cancel(s)",
                ids.len()
            ))
        })?;
    let results: Vec<GateWsCancelResult> = serde_json::from_str(raw.get())
        .map_err(|e| GatewayError::Internal(format!("decode Gate cancel result: {e}")))?;
    let mut failures = Vec::new();
    for (idx, id) in ids.iter().enumerate() {
        match results.get(idx) {
            Some(item) if item.succeeded == Some(true) => {}
            Some(item) => failures.push(format!(
                "{id}{}: {} {}",
                // The venue's own id for the entry, when it differs from what was sent.
                item.id
                    .as_ref()
                    .map(ToString::to_string)
                    .filter(|venue_id| venue_id != id)
                    .map_or_else(String::new, |venue_id| format!(" (venue id {venue_id})")),
                item.label.as_deref().unwrap_or("NOT_CANCELLED"),
                item.message.as_deref().unwrap_or("")
            )),
            None => failures.push(format!("{id}: missing from cancel reply")),
        }
    }
    if failures.is_empty() {
        return Ok(());
    }
    error!(
        venue = "gate",
        failed = failures.len(),
        requested = ids.len(),
        detail = %failures.join("; "),
        "Gate cancel not confirmed for every order"
    );
    Err(GatewayError::Rejected(format!(
        "Gate cancel not confirmed for {}/{} order(s): {}",
        failures.len(),
        ids.len(),
        failures.join("; ")
    )))
}

fn push_report(state: &mut GateSharedState, report: ExecutionReport) {
    if state.reports.len() >= MAX_PENDING_REPORTS
        && let Some(dropped) = state.reports.pop_front()
    {
        state.dropped_reports = state.dropped_reports.saturating_add(1);
        error!(
            venue = "gate",
            client_order_id = %dropped.client_order_id,
            status = ?dropped.status,
            dropped_reports = state.dropped_reports,
            "Gate report queue full; dropped oldest ExecutionReport (poll_reports is not keeping up)"
        );
    }
    state.reports.push_back(report);
}

/// Applies a venue "order finished" notice (placement reply or `futures.orders`): the order will
/// fill exactly `|size| - |left|` contracts in total. Emits the terminal report (`Filled` when
/// nothing is left, else `Canceled` with the partial fill) now if every trade has arrived,
/// otherwise the last `futures.usertrades` entry emits it.
fn apply_order_finished(
    st: &mut GateSharedState,
    cid: ClientOrderId,
    symbol: SymbolId,
    order: &GateWsOrderResult,
    ts_wall_ns: i64,
) -> Result<(), String> {
    let left = order
        .left
        .ok_or_else(|| "finished order without `left`".to_string())?
        .unsigned_abs() as i128;
    let Some(tracked) = st.order_fills.get_mut(&cid) else {
        // Already terminal (all trades arrived and were reported) or not tracked anymore.
        debug!(venue = "gate", client_order_id = %cid, "finished notice for an order no longer tracked");
        return Ok(());
    };
    if tracked.finish_status.is_some() {
        // Placement reply and `futures.orders` both announce the finish; the first one counts.
        debug!(venue = "gate", client_order_id = %cid, "duplicate finished notice ignored");
        return Ok(());
    }
    if tracked.symbol != symbol {
        return Err(format!(
            "finished notice contract resolves to {symbol}, tracked order is {}",
            tracked.symbol
        ));
    }
    let size = order
        .size
        .map(|s| s.unsigned_abs() as i128)
        .or(tracked.size_contracts)
        .ok_or_else(|| "finished order without `size` and no submitted size".to_string())?;
    if left > size {
        return Err(format!("left {left} exceeds size {size}"));
    }
    let final_filled = size - left;
    let status = if left == 0 {
        OrderStatus::Filled
    } else {
        OrderStatus::Canceled
    };
    tracked.size_contracts = Some(final_filled);
    tracked.finish_status = Some(status);
    if tracked.filled_contracts < final_filled {
        // Trades still in flight: the last one emits the terminal report.
        return Ok(());
    }
    let fills = *tracked;
    let quanto_e8 = if fills.filled_contracts > 0 {
        st.contract_meta
            .get(&symbol)
            .map(|m| m.quanto_multiplier_e8)
            .ok_or_else(|| format!("missing contract_meta for {symbol}"))?
    } else {
        0
    };
    st.order_fills.remove(&cid);
    let reason = (status == OrderStatus::Canceled).then(|| {
        format!(
            "finished as {}",
            order.finish_as.as_deref().unwrap_or("unknown")
        )
    });
    push_report(
        st,
        cumulative_report(
            cid,
            &fills,
            quanto_e8,
            status,
            order.id.map(|id| ExchangeOrderId(id.to_string())),
            reason,
            ts_wall_ns,
        ),
    );
    Ok(())
}

/// Builds the cumulative [`ExecutionReport`] of `fills` (qty, exact VWAP, fees) in `status`.
fn cumulative_report(
    cid: ClientOrderId,
    fills: &GateOrderFills,
    quanto_multiplier_e8: i64,
    status: OrderStatus,
    exchange_order_id: Option<ExchangeOrderId>,
    reject_reason: Option<String>,
    ts_wall_ns: i64,
) -> ExecutionReport {
    let cum_qty_e8 = fills
        .filled_contracts
        .saturating_mul(quanto_multiplier_e8 as i128)
        .min(i64::MAX as i128);
    let avg_fill_price = (cum_qty_e8 > 0)
        .then(|| Price::from_raw((fills.notional_e16 / cum_qty_e8).min(i64::MAX as i128) as i64));
    ExecutionReport {
        client_order_id: cid,
        exchange_order_id,
        venue: VenueId::GateFutures,
        symbol: fills.symbol,
        status,
        filled_qty: Qty::from_raw(cum_qty_e8 as i64),
        avg_fill_price,
        fee_e8: fills.fee_e8.clamp(i64::MIN as i128, i64::MAX as i128) as i64,
        reject_reason,
        ts_wall_ns,
    }
}

fn push_fill(state: &mut GateSharedState, fill: Fill) {
    if state.fills.len() >= MAX_PENDING_FILLS {
        state.fills.pop_front();
        state.dropped_fills = state.dropped_fills.saturating_add(1);
        error!(
            venue = "gate",
            dropped_fills = state.dropped_fills,
            "Gate fill queue full; dropped oldest Fill (cumulative reports still carry the totals)"
        );
    }
    state.fills.push_back(fill);
}

/// Starts tracking cumulative fills for `cid`, evicting the oldest tracked order past the cap.
fn track_order_fills(state: &mut GateSharedState, cid: ClientOrderId, entry: GateOrderFills) {
    if state.order_fills.insert(cid, entry).is_none() {
        state.order_fills_fifo.push_back(cid);
    }
    while state.order_fills.len() > MAX_TRACKED_SUBMITTED_CIDS {
        let Some(oldest) = state.order_fills_fifo.pop_front() else {
            break;
        };
        if state.order_fills.remove(&oldest).is_some() {
            warn!(
                venue = "gate",
                client_order_id = %oldest,
                "evicting oldest tracked Gate order; later trades for it report without a known size"
            );
        }
    }
    if state.order_fills_fifo.len() > MAX_TRACKED_SUBMITTED_CIDS * 2 {
        let live = &state.order_fills;
        state.order_fills_fifo.retain(|cid| live.contains_key(cid));
    }
}

/// Applies one `futures.usertrades` entry: accumulates the order's cumulative fill, then emits a
/// cumulative [`ExecutionReport`] (`PartiallyFilled` until the submitted size is reached) and the
/// per-trade [`Fill`] (side from the trade size sign). Returns `Err(reason)` for invalid entries.
fn apply_user_trade(
    st: &mut GateSharedState,
    symbols: &SymbolRegistry,
    trade: &GateWsUserTrade,
) -> Result<(), String> {
    let cid = trade
        .text
        .as_deref()
        .and_then(parse_gate_client_order_id)
        .ok_or_else(|| "trade text is not a gateway client order id (t-<u64>)".to_string())?;
    let contract = trade
        .contract
        .as_deref()
        .ok_or_else(|| "missing contract".to_string())?;
    let symbol = symbols
        .resolve_venue_symbol(contract)
        .ok_or_else(|| format!("unknown contract {contract}"))?;
    let Some(meta) = st.contract_meta.get(&symbol).copied() else {
        st.missing_contract_meta_drops = st.missing_contract_meta_drops.saturating_add(1);
        error!(
            client_order_id = %cid,
            symbol = %symbol,
            contract = %contract,
            order_id = ?trade.order_id,
            dropped_count = st.missing_contract_meta_drops,
            "dropping Gate futures.usertrades fill: missing contract_meta (quanto_multiplier); refusing to assume 1.0"
        );
        return Ok(());
    };
    let size = trade
        .size
        .filter(|s| *s != 0)
        .ok_or_else(|| "missing or zero trade size".to_string())?;
    // Gate futures trade size is signed: `> 0` buy, `< 0` sell.
    let side = if size > 0 { Side::Bid } else { Side::Ask };
    let contracts = size.unsigned_abs() as i128;
    let qty_e8 = contracts
        .checked_mul(meta.quanto_multiplier_e8 as i128)
        .filter(|q| *q > 0 && *q <= i64::MAX as i128)
        .ok_or_else(|| format!("trade qty overflows: {contracts} contracts x quanto"))?;
    let price = trade
        .price
        .as_deref()
        .and_then(Price::from_str_fast)
        .filter(|p| p.is_positive())
        .ok_or_else(|| format!("invalid trade price {:?}", trade.price))?;
    let fee_e8 = match trade.fee.as_deref().and_then(|f| parse_fixed_e8(f.as_bytes())) {
        Some(fee) => fee,
        None => {
            // The trade's quantity and price still reach the position (dropping them would
            // corrupt it); its unknown fee is excluded and `submit()` now refuses new orders.
            st.fee_parse_errors = st.fee_parse_errors.saturating_add(1);
            error!(
                venue = "gate",
                client_order_id = %cid,
                order_id = ?trade.order_id,
                raw_fee = ?trade.fee,
                fee_parse_errors = st.fee_parse_errors,
                "unparseable Gate trade fee; fee accounting degraded, refusing new orders"
            );
            0
        }
    };
    let ts_wall_ns = trade
        .create_time_ms
        .map_or_else(unix_timestamp_ns, |ms| ms.saturating_mul(1_000_000));

    if !st.order_fills.contains_key(&cid) {
        warn!(
            venue = "gate",
            client_order_id = %cid,
            "trade for an order this gateway did not submit (or evicted); total size unknown"
        );
        // Bounded like submitted orders: tracked through the same FIFO and cap.
        track_order_fills(
            st,
            cid,
            GateOrderFills {
                symbol,
                side,
                size_contracts: None,
                finish_status: None,
                filled_contracts: 0,
                notional_e16: 0,
                fee_e8: 0,
            },
        );
    }
    let Some(order) = st.order_fills.get_mut(&cid) else {
        return Err(format!(
            "order {cid} evicted from fill tracking while applying its trade"
        ));
    };
    if order.symbol != symbol || order.side != side {
        error!(
            venue = "gate",
            client_order_id = %cid,
            order_symbol = %order.symbol,
            trade_symbol = %symbol,
            order_side = ?order.side,
            trade_side = ?side,
            "Gate trade disagrees with the submitted order; venue trade is authoritative"
        );
    }
    order.filled_contracts = order.filled_contracts.saturating_add(contracts);
    order.notional_e16 = order
        .notional_e16
        .saturating_add(qty_e8.saturating_mul(price.raw() as i128));
    order.fee_e8 = order.fee_e8.saturating_add(fee_e8 as i128);
    let complete = order
        .size_contracts
        .is_some_and(|size| order.filled_contracts >= size);
    let status = if complete {
        order.finish_status.unwrap_or(OrderStatus::Filled)
    } else {
        OrderStatus::PartiallyFilled
    };
    let fills = *order;
    if complete {
        st.order_fills.remove(&cid);
    }

    let exchange_order_id = trade.order_id.clone().map(ExchangeOrderId);
    let reason = (status == OrderStatus::Canceled)
        .then(|| "finished before filling its full size".to_string());
    push_report(
        st,
        cumulative_report(
            cid,
            &fills,
            meta.quanto_multiplier_e8,
            status,
            exchange_order_id.clone(),
            reason,
            ts_wall_ns,
        ),
    );
    push_fill(
        st,
        Fill {
            client_order_id: cid,
            exchange_order_id,
            venue: VenueId::GateFutures,
            symbol,
            side,
            price,
            qty: Qty::from_raw(qty_e8 as i64),
            fee_e8,
            is_maker: trade.role.as_deref() == Some("maker"),
            fill_wall_ns: ts_wall_ns,
        },
    );
    Ok(())
}

fn next_req_id(seq: &AtomicU64, prefix: &str) -> String {
    let seq = seq.fetch_add(1, Ordering::Relaxed);
    let ts_ms = unix_timestamp_ns() / 1_000_000;
    format!("{prefix}-{ts_ms}-{seq}")
}

fn truncate_for_log(text: &str) -> &str {
    let mut end = text.len().min(256);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

/// Sends a request on the published (logged-in) connection and awaits its response.
async fn send_ws_request(
    state: &Mutex<GateSharedState>,
    timeout: Duration,
    req_id: String,
    payload: String,
) -> Result<GateWsIncomingFrame, GatewayError> {
    let Some(outbound) = state.lock().outbound_tx.clone() else {
        return Err(GatewayError::Connection(
            "Gate WS is not connected".to_string(),
        ));
    };
    send_ws_request_on(state, &outbound, timeout, req_id, payload).await
}

/// Sends a request on `outbound` (also a connection still logging in, before it is published)
/// and awaits the response the reader routes back by `request_id`.
async fn send_ws_request_on(
    state: &Mutex<GateSharedState>,
    outbound: &mpsc::Sender<String>,
    timeout: Duration,
    req_id: String,
    payload: String,
) -> Result<GateWsIncomingFrame, GatewayError> {
    let (resp_tx, resp_rx) = oneshot::channel();
    state.lock().pending_reqs.insert(req_id.clone(), resp_tx);

    if let Err(err) = outbound.send(payload).await {
        state.lock().pending_reqs.remove(&req_id);
        return Err(GatewayError::Connection(format!(
            "failed to enqueue Gate WS request {req_id}: {err}"
        )));
    }

    match tokio::time::timeout(timeout, resp_rx).await {
        Ok(Ok(frame)) => Ok(frame),
        Ok(Err(_)) => Err(GatewayError::Connection(format!(
            "Gate WS closed waiting for response to {req_id}"
        ))),
        Err(_) => {
            state.lock().pending_reqs.remove(&req_id);
            Err(GatewayError::Timeout(format!(
                "Gate WS request {req_id} timed out after {timeout:?}"
            )))
        }
    }
}

impl GateWsSession {
    /// Opens one private-WS connection: spawns writer (+25s ping) and reader tasks, logs in, and
    /// subscribes `futures.usertrades` + `futures.orders`. The connection is published for
    /// `submit`/`cancel` only after that succeeded; tasks are aborted if any step fails.
    async fn establish(&self, conn_id: u64) -> Result<GateWsConn, GatewayError> {
        let ws = connect_ws_with_timeout(&self.config.ws_url, self.config.connect_timeout).await?;
        let (mut ws_write, mut ws_read) = ws.split();
        let (tx, mut rx) = mpsc::channel::<String>(WS_OUTBOUND_QUEUE_CAP);
        let (closed_tx, closed_rx) = mpsc::channel::<String>(2);

        let writer_closed = closed_tx.clone();
        let writer = tokio::spawn(async move {
            let mut ping_interval = tokio::time::interval(GATE_HEARTBEAT_INTERVAL);
            ping_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            ping_interval.tick().await; // skip immediate first tick

            let reason = loop {
                tokio::select! {
                    maybe_msg = rx.recv() => {
                        match maybe_msg {
                            Some(payload) => {
                                if let Err(err) = ws_write.send(Message::Text(payload.into())).await {
                                    break format!("WS write failed: {err}");
                                }
                            }
                            None => break "outbound queue closed".to_string(),
                        }
                    }
                    _ = ping_interval.tick() => {
                        let ping = GateWsPing {
                            time: unix_timestamp_secs(),
                            channel: "futures.ping",
                            event: "ping",
                        };
                        match serde_json::to_string(&ping) {
                            Ok(json) => {
                                if let Err(err) = ws_write.send(Message::Text(json.into())).await {
                                    break format!("WS heartbeat ping failed: {err}");
                                }
                            }
                            Err(err) => break format!("encode Gate ping: {err}"),
                        }
                    }
                }
            };
            let _ = writer_closed.try_send(reason);
        });

        let reader_state = Arc::clone(&self.state);
        let symbols = Arc::clone(&self.symbols);
        let reader = tokio::spawn(async move {
            let reason = loop {
                let Ok(next) = tokio::time::timeout(GATE_READ_IDLE_TIMEOUT, ws_read.next()).await
                else {
                    break format!(
                        "no frame (not even a pong) for {GATE_READ_IDLE_TIMEOUT:?}; socket is silently dead"
                    );
                };
                match next {
                    Some(Ok(Message::Text(text))) => {
                        GateExecutionGateway::handle_ws_text(&reader_state, &symbols, &text);
                    }
                    Some(Ok(Message::Close(frame))) => break format!("closed by remote: {frame:?}"),
                    Some(Ok(_)) => {}
                    Some(Err(err)) => break format!("WS read error: {err}"),
                    None => break "WS stream ended".to_string(),
                }
            };
            let _ = closed_tx.try_send(reason);
        });

        let conn = GateWsConn {
            conn_id,
            closed_rx,
            tasks: [writer, reader],
        };
        match self.login_and_subscribe(&tx).await {
            Ok(()) => {
                self.state.lock().outbound_tx = Some(tx);
                info!(venue = "gate", conn_id, "Gate private WS connected and subscribed");
                Ok(conn)
            }
            Err(err) => {
                conn.abort();
                self.mark_disconnected();
                Err(err)
            }
        }
    }

    async fn login_and_subscribe(&self, tx: &mpsc::Sender<String>) -> Result<(), GatewayError> {
        let login_req_id = next_req_id(&self.req_seq, "login");
        let login_payload = build_gate_login_payload(
            &self.credentials,
            login_req_id.clone(),
            unix_timestamp_secs(),
        )?;
        let login_resp = send_ws_request_on(
            &self.state,
            tx,
            self.config.ws_request_timeout,
            login_req_id,
            login_payload,
        )
        .await?;
        validate_gate_ws_response(&login_resp)?;

        let uid_from_login = login_resp
            .data
            .as_ref()
            .and_then(|d| d.result.as_deref())
            .and_then(|raw| serde_json::from_str::<GateWsLoginResult>(raw.get()).ok())
            .and_then(|res| res.uid);

        let uid = {
            let mut st = self.state.lock();
            if let Some(u) = uid_from_login {
                st.resolved_uid = Some(u);
            }
            st.resolved_uid.clone()
        };

        let Some(uid_str) = uid else {
            // Without a uid the fill stream cannot be subscribed: trading would be blind.
            return Err(GatewayError::Auth(
                "Gate login returned no uid and GATE_UID is unset; cannot subscribe futures.usertrades"
                    .to_string(),
            ));
        };
        let ts = unix_timestamp_secs();
        for payload in [
            build_gate_usertrades_subscribe_payload(&self.credentials, &uid_str, ts)?,
            build_gate_orders_subscribe_payload(&self.credentials, &uid_str, ts)?,
        ] {
            tx.send(payload)
                .await
                .map_err(|_| GatewayError::Connection("Gate WS closed during subscribe".into()))?;
        }
        Ok(())
    }

    /// Clears the outbound sender and fails every in-flight request of the dead connection.
    fn mark_disconnected(&self) {
        let mut st = self.state.lock();
        st.outbound_tx = None;
        st.pending_reqs.clear();
    }
}

/// Keeps the private WS alive: on every disconnect, reconnects with capped exponential backoff +
/// jitter until the gateway is dropped.
async fn supervise_gate_ws(
    session: GateWsSession,
    mut conn: GateWsConn,
    mut shutdown: watch::Receiver<()>,
) {
    loop {
        let reason = tokio::select! {
            reason = conn.closed_rx.recv() => {
                reason.unwrap_or_else(|| "connection tasks ended".to_string())
            }
            _ = shutdown.changed() => {
                conn.abort();
                session.mark_disconnected();
                session.state.lock().supervisor_running = false;
                return;
            }
        };
        conn.abort();
        session.mark_disconnected();
        error!(
            venue = "gate",
            conn_id = conn.conn_id,
            reason = %reason,
            "Gate private WS disconnected; reconnecting (fills during the gap need REST reconciliation)"
        );

        let mut attempt: u32 = 0;
        let mut conn_id = conn.conn_id;
        conn = loop {
            let delay = jittered_backoff(
                session.config.reconnect_base_delay,
                attempt,
                session.config.reconnect_max_delay,
            );
            conn_id = conn_id.saturating_add(1);
            warn!(
                venue = "gate",
                conn_id,
                attempt = attempt + 1,
                sleep_ms = delay.as_millis() as u64,
                reason = %reason,
                "Gate private WS reconnect scheduled"
            );
            tokio::select! {
                _ = tokio::time::sleep(delay) => {}
                _ = shutdown.changed() => {
                    session.state.lock().supervisor_running = false;
                    return;
                }
            }
            match session.establish(conn_id).await {
                Ok(new_conn) => {
                    let reconnects = {
                        let mut st = session.state.lock();
                        st.ws_reconnects = st.ws_reconnects.saturating_add(1);
                        st.ws_reconnects
                    };
                    info!(venue = "gate", conn_id, reconnects, "Gate private WS reconnected");
                    break new_conn;
                }
                Err(err) => {
                    error!(
                        venue = "gate",
                        conn_id,
                        attempt = attempt + 1,
                        error = %err,
                        "Gate private WS reconnect failed"
                    );
                    attempt = attempt.saturating_add(1);
                }
            }
        };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cancel_reply(result: &str) -> GateWsIncomingFrame {
        serde_json::from_str(&format!(
            r#"{{"channel":"futures.order_cancel_ids","data":{{"result":{result}}}}}"#
        ))
        .unwrap()
    }

    #[test]
    fn cancel_reply_ids_decode_as_text_or_number_and_a_negative_id_fails_closed() {
        let results: Vec<GateWsCancelResult> = serde_json::from_str(
            r#"[{"id":"t-80","succeeded":true},{"id":58123,"succeeded":false},{"succeeded":true}]"#,
        )
        .unwrap();
        let ids: Vec<_> = results.iter().map(|r| r.id.clone()).collect();
        assert_eq!(
            ids,
            vec![
                Some(GateWsOrderId::Text("t-80".into())),
                Some(GateWsOrderId::Number(58_123)),
                None,
            ]
        );

        let refused = check_gate_cancel_results(
            &cancel_reply(r#"[{"id":-5,"succeeded":true}]"#),
            &["t-80".into()],
        );
        assert!(
            matches!(&refused, Err(GatewayError::Internal(msg)) if msg.contains("negative Gate order id")),
            "{refused:?}"
        );
    }

    #[test]
    fn an_unconfirmed_cancel_names_the_venue_id_when_it_differs_from_the_request() {
        let ids = ["t-80".to_string(), "t-81".to_string()];
        let err = check_gate_cancel_results(
            &cancel_reply(
                r#"[{"id":"t-80","succeeded":true},{"id":58123,"succeeded":false,"label":"ORDER_NOT_FOUND"}]"#,
            ),
            &ids,
        )
        .unwrap_err();
        let GatewayError::Rejected(msg) = err else {
            panic!("expected Rejected, got {err:?}");
        };
        assert!(
            msg.contains("t-81 (venue id 58123): ORDER_NOT_FOUND"),
            "{msg}"
        );
        assert!(
            !msg.contains("t-80"),
            "the confirmed cancel is not a failure: {msg}"
        );

        let all_ok =
            cancel_reply(r#"[{"id":"t-80","succeeded":true},{"id":"t-81","succeeded":true}]"#);
        assert!(check_gate_cancel_results(&all_ok, &ids).is_ok());
    }
}
