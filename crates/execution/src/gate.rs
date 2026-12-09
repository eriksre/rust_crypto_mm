use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use hmac::{Hmac, Mac};
use mm_core::{
    CancelRequest, ClientOrderId, ExchangeOrderId, ExecutionGateway, ExecutionReport, GatewayError,
    MonotonicClock, OrderAck, OrderIntent, OrderStatus, Price, Qty, Side, SymbolId,
    SymbolRegistry, TimeInForce, VenueId, parse_fixed_e8,
};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use sha2::{Digest, Sha512};
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, error, info, warn};

use crate::ws_util::{
    connect_ws_with_timeout, jittered_backoff, unix_timestamp_ns, unix_timestamp_secs,
};

type HmacSha512 = Hmac<Sha512>;

pub const GATE_DEFAULT_REST_BASE: &str = "https://api.gateio.ws";
pub const GATE_DEFAULT_WS_BASE: &str = "wss://fx-ws.gateio.ws/v4/ws";
pub const GATE_DEFAULT_SETTLE: &str = "usdt";

const GATE_CLIENT_ID_MAX_BYTES: usize = 28;
const GATE_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(25);
const MAX_PENDING_REPORTS: usize = 4096;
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

#[derive(Debug, Clone, Deserialize)]
pub struct GateWsOrderResult {
    #[serde(default)]
    pub id: Option<i64>,
    #[serde(default)]
    pub text: Option<String>,
    #[serde(default)]
    pub contract: Option<String>,
    #[serde(default)]
    pub status: Option<String>,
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
    let sign = sign_gate_ws_subscribe(&credentials.api_secret, "futures.usertrades", timestamp_secs);
    let envelope = GateWsSubscribeEnvelope {
        time: timestamp_secs,
        channel: "futures.usertrades",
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

struct GateSharedState {
    outbound_tx: Option<mpsc::Sender<String>>,
    pending_reqs: HashMap<String, oneshot::Sender<GateWsIncomingFrame>>,
    reports: VecDeque<ExecutionReport>,
    submitted_cids: HashSet<ClientOrderId>,
    submitted_cids_fifo: VecDeque<ClientOrderId>,
    contract_meta: HashMap<SymbolId, GateContractMeta>,
    resolved_uid: Option<String>,
    missing_contract_meta_drops: u64,
}

/// Asynchronous Gate.io USDT Perpetual Futures execution gateway.
pub struct GateExecutionGateway {
    config: GateConfig,
    credentials: GateCredentials,
    symbols: SymbolRegistry,
    clock: MonotonicClock,
    http: reqwest::Client,
    req_seq: AtomicU64,
    state: Arc<Mutex<GateSharedState>>,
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
        Ok(Self {
            config,
            credentials,
            symbols,
            clock,
            http,
            req_seq: AtomicU64::new(1),
            state: Arc::new(Mutex::new(GateSharedState {
                outbound_tx: None,
                pending_reqs: HashMap::new(),
                reports: VecDeque::with_capacity(256),
                submitted_cids: HashSet::new(),
                submitted_cids_fifo: VecDeque::new(),
                contract_meta: HashMap::new(),
                resolved_uid: initial_uid,
                missing_contract_meta_drops: 0,
            })),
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
        let seq = self.req_seq.fetch_add(1, Ordering::Relaxed);
        let ts_ms = unix_timestamp_ns() / 1_000_000;
        format!("{prefix}-{ts_ms}-{seq}")
    }

    /// Connects the private WebSocket, performs `futures.login`, subscribes `futures.usertrades`,
    /// and starts the background reader + 25s ping heartbeat loop.
    pub async fn connect(&self) -> Result<(), GatewayError> {
        let ws = connect_ws_with_timeout(&self.config.ws_url, self.config.connect_timeout).await?;
        let (mut ws_write, mut ws_read) = ws.split();
        let (tx, mut rx) = mpsc::channel::<String>(WS_OUTBOUND_QUEUE_CAP);

        {
            self.state.lock().outbound_tx = Some(tx.clone());
        }

        // Writer + heartbeat task.
        let writer_state = Arc::clone(&self.state);
        tokio::spawn(async move {
            let mut ping_interval = tokio::time::interval(GATE_HEARTBEAT_INTERVAL);
            ping_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            ping_interval.tick().await; // skip immediate first tick

            loop {
                tokio::select! {
                    maybe_msg = rx.recv() => {
                        match maybe_msg {
                            Some(payload) => {
                                if let Err(err) = ws_write.send(Message::Text(payload.into())).await {
                                    warn!(error = %err, "Gate WS write failed; closing sender");
                                    break;
                                }
                            }
                            None => break,
                        }
                    }
                    _ = ping_interval.tick() => {
                        let ping = GateWsPing {
                            time: unix_timestamp_secs(),
                            channel: "futures.ping",
                            event: "ping",
                        };
                        if let Ok(json) = serde_json::to_string(&ping)
                            && let Err(err) = ws_write.send(Message::Text(json.into())).await
                        {
                            warn!(error = %err, "Gate WS heartbeat ping failed");
                            break;
                        }
                    }
                }
            }
            writer_state.lock().outbound_tx = None;
        });

        // Reader task dispatching pending req_id responses and usertrades fills.
        let reader_state = Arc::clone(&self.state);
        let symbols = self.symbols.clone();
        tokio::spawn(async move {
            while let Some(frame_res) = ws_read.next().await {
                match frame_res {
                    Ok(Message::Text(text)) => {
                        Self::handle_ws_text(&reader_state, &symbols, &text);
                    }
                    Ok(Message::Ping(_)) | Ok(Message::Pong(_)) | Ok(Message::Binary(_)) => {}
                    Ok(Message::Close(_)) => {
                        info!("Gate WS closed by remote");
                        break;
                    }
                    Err(err) => {
                        warn!(error = %err, "Gate WS read error");
                        break;
                    }
                    _ => {}
                }
            }
            let mut st = reader_state.lock();
            st.outbound_tx = None;
            st.pending_reqs.clear();
        });

        // Perform futures.login.
        let login_req_id = self.next_req_id("login");
        let login_payload = build_gate_login_payload(
            &self.credentials,
            login_req_id.clone(),
            unix_timestamp_secs(),
        )?;
        let login_resp = self.send_ws_request(login_req_id, login_payload).await?;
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

        if let Some(uid_str) = uid {
            let sub_payload = build_gate_usertrades_subscribe_payload(
                &self.credentials,
                &uid_str,
                unix_timestamp_secs(),
            )?;
            tx.send(sub_payload)
                .await
                .map_err(|_| GatewayError::Connection("Gate WS closed during subscribe".into()))?;
        } else {
            warn!("Gate login succeeded without uid and GATE_UID is unset; usertrades not subscribed");
        }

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

        // Handle private usertrades stream updates.
        if frame.channel.as_deref() == Some("futures.usertrades")
            && frame.event.as_deref() == Some("update")
            && let Some(raw_res) = frame.result.as_deref()
            && let Ok(trades) = serde_json::from_str::<Vec<GateWsUserTrade>>(raw_res.get())
        {
            let mut st = state.lock();
            for trade in trades {
                let Some(cid) = trade.text.as_deref().and_then(parse_gate_client_order_id) else {
                    continue;
                };
                let Some(symbol) = trade
                    .contract
                    .as_deref()
                    .and_then(|c| symbols.resolve_venue_symbol(c))
                else {
                    continue;
                };
                let Some(meta) = st.contract_meta.get(&symbol) else {
                    st.missing_contract_meta_drops =
                        st.missing_contract_meta_drops.saturating_add(1);
                    error!(
                        client_order_id = %cid,
                        symbol = %symbol,
                        contract = ?trade.contract,
                        order_id = ?trade.order_id,
                        dropped_count = st.missing_contract_meta_drops,
                        "dropping Gate futures.usertrades fill: missing contract_meta (quanto_multiplier); refusing to assume 1.0"
                    );
                    continue;
                };
                let quanto_e8 = meta.quanto_multiplier_e8;
                let contracts = trade.size.unwrap_or(0).abs();
                let filled_qty = Qty::from_raw(contracts.saturating_mul(quanto_e8));
                let avg_fill_price = trade
                    .price
                    .as_deref()
                    .and_then(Price::from_str_fast);
                let fee_e8 = trade
                    .fee
                    .as_deref()
                    .and_then(|f| parse_fixed_e8(f.as_bytes()))
                    .unwrap_or(0);
                let ts_wall_ns = trade
                    .create_time_ms
                    .map_or_else(unix_timestamp_ns, |ms| ms.saturating_mul(1_000_000));

                push_report(
                    &mut st,
                    ExecutionReport {
                        client_order_id: cid,
                        exchange_order_id: trade.order_id.map(ExchangeOrderId),
                        venue: VenueId::GateFutures,
                        symbol,
                        status: OrderStatus::Filled,
                        filled_qty,
                        avg_fill_price,
                        fee_e8,
                        reject_reason: None,
                        ts_wall_ns,
                    },
                );
            }
        }
    }

    async fn send_ws_request(
        &self,
        req_id: String,
        payload: String,
    ) -> Result<GateWsIncomingFrame, GatewayError> {
        let (resp_tx, resp_rx) = oneshot::channel();
        let outbound = {
            let mut st = self.state.lock();
            let Some(tx) = st.outbound_tx.clone() else {
                return Err(GatewayError::Connection(
                    "Gate WS is not connected".to_string(),
                ));
            };
            st.pending_reqs.insert(req_id.clone(), resp_tx);
            tx
        };

        if let Err(err) = outbound.send(payload).await {
            self.state.lock().pending_reqs.remove(&req_id);
            return Err(GatewayError::Connection(format!(
                "failed to enqueue Gate WS request {req_id}: {err}"
            )));
        }

        match tokio::time::timeout(self.config.ws_request_timeout, resp_rx).await {
            Ok(Ok(frame)) => Ok(frame),
            Ok(Err(_)) => Err(GatewayError::Connection(format!(
                "Gate WS closed waiting for response to {req_id}"
            ))),
            Err(_) => {
                self.state.lock().pending_reqs.remove(&req_id);
                Err(GatewayError::Timeout(format!(
                    "Gate WS request {req_id} timed out after {:?}",
                    self.config.ws_request_timeout
                )))
            }
        }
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
            for intent in intents {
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
                    return Ok(());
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

    async fn poll_reports(&self) -> Result<Vec<ExecutionReport>, GatewayError> {
        let mut st = self.state.lock();
        Ok(st.reports.drain(..).collect())
    }
}

fn push_report(state: &mut GateSharedState, report: ExecutionReport) {
    if state.reports.len() >= MAX_PENDING_REPORTS {
        state.reports.pop_front();
    }
    state.reports.push_back(report);
}
