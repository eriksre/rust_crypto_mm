//! Gate.io USDT-margined futures driver for the auth probe (REST v4 + WS order API).
//!
//! Signing reuses `mm_execution::gate` (the live gateway's HMAC-SHA512 functions). Every order is
//! `tif = "poc"` (post-only). REST replies carry `X-In-Time` / `X-Out-Time` (gateway receive and
//! send, microseconds) and the `X-Gate-RateLimit-*` bucket, both recorded per request.

use std::net::SocketAddr;

use async_trait::async_trait;
use mm_core::{Side, VenueId};
use mm_execution::{GateCredentials, build_gate_login_payload, sign_gate_rest, sign_gate_ws_order};
use serde::Deserialize;
use serde_json::value::RawValue;

use super::secrets::ApiKeyPair;
use super::session::{
    RestReply, RestSession, SessionCtx, WsReply, WsSession, quota_from_headers, resolve_addr,
    snippet, status_error_kind,
};
use super::{
    AccountSnapshot, AmendOutcome, AmendTo, AuthError, AuthErrorKind, AuthVenue, Bbo,
    CancelOutcome, Capabilities, Instrument, OpenOrder, OrderRef, OrderSpec, PlaceOutcome,
    PriceRule, QuotaReading, QuotaSource, ServerStamps, Timed, Via, decimal_secs_to_ns, format_e8,
    parse_e8,
};
use crate::endpoints::ProbeContext;

pub const GATE_AUTH_REST_BASE: &str = "https://fx-api.gateio.ws";
pub const GATE_AUTH_WS_URL: &str = "wss://fx-ws.gateio.ws/v4/ws/usdt";
pub const GATE_KEY_ENV: &str = "GATE_API_KEY";
pub const GATE_SECRET_ENV: &str = "GATE_API_SECRET";
/// Documented `batch_orders` maximum is larger; the probe never needs more than this.
const GATE_BATCH_MAX: usize = 10;
const E8: i64 = 100_000_000;

#[derive(Debug, Clone)]
pub struct GateAuthConfig {
    pub rest_base: String,
    pub ws_url: String,
    pub settle: String,
    /// Gate contract name, e.g. `DOGE_USDT`.
    pub contract: String,
}

impl GateAuthConfig {
    /// `BASE-QUOTE` canonical symbol -> Gate contract on the quote's settle currency.
    pub fn for_symbol(symbol: &str) -> Result<Self, AuthError> {
        let (base, quote) = split_symbol(symbol)?;
        Ok(Self {
            rest_base: GATE_AUTH_REST_BASE.into(),
            ws_url: GATE_AUTH_WS_URL.into(),
            settle: quote.to_ascii_lowercase(),
            contract: format!("{base}_{quote}"),
        })
    }
}

pub(crate) fn split_symbol(symbol: &str) -> Result<(String, String), AuthError> {
    let up = symbol.trim().to_ascii_uppercase();
    match up.split_once(['-', '_', '/']) {
        Some((b, q)) if !b.is_empty() && !q.is_empty() => Ok((b.to_string(), q.to_string())),
        _ => Err(AuthError::new(
            "symbol",
            AuthErrorKind::Config,
            format!("'{symbol}' is not BASE-QUOTE"),
        )),
    }
}

pub struct GateAuthVenue {
    cfg: GateAuthConfig,
    keys: ApiKeyPair,
    ctx: SessionCtx,
    rest: RestSession,
    ws_addr: SocketAddr,
    ws: Option<WsSession>,
    req_seq: u64,
}

impl GateAuthVenue {
    /// Resolves both hosts (honouring `--resolve` pins). Opens no connection yet.
    pub async fn new(
        probe: &ProbeContext,
        cfg: GateAuthConfig,
        keys: ApiKeyPair,
    ) -> Result<Self, AuthError> {
        let ctx = SessionCtx::from_probe(probe, keys.redactor());
        let rest_addr = resolve_addr(probe, &cfg.rest_base, "resolve_rest").await?;
        let ws_addr = resolve_addr(probe, &cfg.ws_url, "resolve_ws").await?;
        let rest = RestSession::new(&cfg.rest_base, rest_addr, ctx.clone())?;
        Ok(Self {
            cfg,
            keys,
            ctx,
            rest,
            ws_addr,
            ws: None,
            req_seq: 0,
        })
    }

    fn prefix(&self) -> String {
        format!("/api/v4/futures/{}", self.cfg.settle)
    }

    fn now_secs(&self) -> u64 {
        (self.ctx.clock.now_pair().1 / 1_000_000_000).max(0) as u64
    }

    /// Signed (or public) REST request.
    async fn call(
        &mut self,
        op: &'static str,
        method: &str,
        path: &str,
        query: &str,
        body: &str,
        signed: bool,
    ) -> Result<RestReply, AuthError> {
        let path_and_query = if query.is_empty() {
            path.to_string()
        } else {
            format!("{path}?{query}")
        };
        let ts = self.now_secs().to_string();
        let sign;
        let mut headers: Vec<(&str, &str)> = vec![("Accept", "application/json")];
        if !body.is_empty() {
            headers.push(("Content-Type", "application/json"));
        }
        if signed {
            sign = sign_gate_rest(
                &self.keys.secret,
                method,
                path,
                query,
                body,
                ts.parse().unwrap_or_default(),
            );
            headers.push(("KEY", self.keys.key.as_str()));
            headers.push(("Timestamp", ts.as_str()));
            headers.push(("SIGN", sign.as_str()));
        }
        self.rest
            .send(op, method, &path_and_query, &headers, body.as_bytes())
            .await
    }

    async fn ws(&mut self) -> Result<&mut WsSession, AuthError> {
        if self.ws.as_ref().is_some_and(WsSession::is_idle) {
            self.ws = None;
        }
        if self.ws.is_none() {
            let mut ws =
                WsSession::connect(&self.cfg.ws_url, self.ws_addr, self.ctx.clone()).await?;
            self.req_seq += 1;
            let req_id = format!("mmp-login-{}", self.req_seq);
            let creds = GateCredentials::new(self.keys.key.clone(), self.keys.secret.clone(), None)
                .map_err(|e| AuthError::new("ws_login", AuthErrorKind::Config, e.to_string()))?;
            let login = build_gate_login_payload(&creds, req_id.clone(), self.now_secs())
                .map_err(|e| AuthError::new("ws_login", AuthErrorKind::Config, e.to_string()))?;
            let reply = ws
                .request("ws_login", login, |t| is_reply_to(t, &req_id))
                .await?;
            let frame = parse_frame("ws_login", &reply.text)?;
            frame.require_ok("ws_login")?;
            self.ws = Some(ws);
        }
        Ok(self.ws.as_mut().expect("connected above"))
    }

    /// Signed WS API request; drops the socket on any transport failure.
    async fn ws_call(
        &mut self,
        op: &'static str,
        channel: &'static str,
        req_param: String,
    ) -> Result<(WsReply, WsFrameOwned), AuthError> {
        self.req_seq += 1;
        let req_id = format!("mmp-{}", self.req_seq);
        let ts = self.now_secs();
        let signature = sign_gate_ws_order(&self.keys.secret, channel, &req_param, ts);
        let raw = RawValue::from_string(req_param)
            .map_err(|e| AuthError::new(op, AuthErrorKind::Config, e.to_string()))?;
        let envelope = serde_json::json!({
            "time": ts,
            "channel": channel,
            "event": "api",
            "payload": {
                "req_id": req_id,
                "timestamp": ts.to_string(),
                "api_key": self.keys.key,
                "signature": signature,
                "req_param": raw,
            }
        })
        .to_string();
        let res = {
            let ws = self.ws().await?;
            ws.request(op, envelope, |t| is_reply_to(t, &req_id)).await
        };
        match res {
            Ok(reply) => {
                let frame = parse_frame(op, &reply.text)?;
                Ok((reply, frame))
            }
            Err(e) => {
                self.ws = None;
                Err(e)
            }
        }
    }

    fn order_body(&self, o: &OrderSpec) -> Result<serde_json::Value, AuthError> {
        if o.qty_e8 <= 0 || o.qty_e8 % E8 != 0 {
            return Err(AuthError::new(
                "place",
                AuthErrorKind::Config,
                format!(
                    "Gate size must be whole contracts, got {}",
                    format_e8(o.qty_e8)
                ),
            ));
        }
        let contracts = o.qty_e8 / E8;
        let size = match o.side {
            Side::Bid => contracts,
            Side::Ask => -contracts,
        };
        Ok(serde_json::json!({
            "contract": self.cfg.contract,
            "size": size,
            "price": format_e8(o.price_e8),
            "tif": "poc",
            "text": o.client_id,
        }))
    }
}

/// Matches the final reply (not the interim `ack: true` frame) to `req_id`.
fn is_reply_to(text: &str, req_id: &str) -> bool {
    #[derive(Deserialize)]
    struct Probe<'a> {
        #[serde(borrow, default)]
        request_id: Option<&'a str>,
        #[serde(default)]
        ack: Option<bool>,
    }
    match serde_json::from_str::<Probe>(text) {
        Ok(p) => p.request_id == Some(req_id) && p.ack != Some(true),
        Err(_) => false,
    }
}

#[derive(Debug, Deserialize)]
struct WsHeader {
    #[serde(default)]
    status: Option<String>,
    /// Gateway receive / send, microseconds.
    #[serde(default)]
    x_in_time: Option<i64>,
    #[serde(default)]
    x_out_time: Option<i64>,
}

#[derive(Debug, Deserialize)]
struct WsErrs {
    #[serde(default)]
    label: Option<String>,
    #[serde(default)]
    message: Option<String>,
}

#[derive(Debug, Deserialize)]
struct WsData {
    #[serde(default)]
    result: Option<Box<RawValue>>,
    #[serde(default)]
    errs: Option<WsErrs>,
}

#[derive(Debug, Deserialize)]
struct WsFrameOwned {
    #[serde(default)]
    header: Option<WsHeader>,
    #[serde(default)]
    data: Option<WsData>,
}

impl WsFrameOwned {
    fn error_label(&self) -> Option<(String, String)> {
        let ok = self
            .header
            .as_ref()
            .and_then(|h| h.status.as_deref())
            .is_some_and(|s| s == "200");
        let errs = self.data.as_ref().and_then(|d| d.errs.as_ref());
        if ok && errs.is_none() {
            return None;
        }
        Some(match errs {
            Some(e) => (
                e.label.clone().unwrap_or_else(|| "UNKNOWN".into()),
                e.message.clone().unwrap_or_default(),
            ),
            None => (
                "STATUS".into(),
                format!(
                    "WS status {:?}",
                    self.header.as_ref().and_then(|h| h.status.clone())
                ),
            ),
        })
    }

    fn require_ok(&self, op: &'static str) -> Result<(), AuthError> {
        match self.error_label() {
            None => Ok(()),
            Some((label, msg)) => Err(AuthError::new(
                op,
                label_kind(&label),
                format!("{label}: {msg}"),
            )),
        }
    }

    fn result(&self, op: &'static str) -> Result<&str, AuthError> {
        self.data
            .as_ref()
            .and_then(|d| d.result.as_deref())
            .map(RawValue::get)
            .ok_or_else(|| AuthError::new(op, AuthErrorKind::Parse, "WS reply has no data.result"))
    }

    fn stamps(&self) -> ServerStamps {
        let h = self.header.as_ref();
        ServerStamps {
            in_ns: h
                .and_then(|h| h.x_in_time)
                .map(|us| us.saturating_mul(1_000)),
            out_ns: h
                .and_then(|h| h.x_out_time)
                .map(|us| us.saturating_mul(1_000)),
        }
    }
}

fn parse_frame(op: &'static str, text: &str) -> Result<WsFrameOwned, AuthError> {
    serde_json::from_str(text)
        .map_err(|e| AuthError::new(op, AuthErrorKind::Parse, format!("{e}: {}", snippet(text))))
}

fn label_kind(label: &str) -> AuthErrorKind {
    match label {
        "TOO_MANY_REQUESTS" | "TOO_FAST" => AuthErrorKind::Throttled,
        "INVALID_KEY"
        | "INVALID_SIGNATURE"
        | "MISSING_REQUIRED_HEADER"
        | "FORBIDDEN"
        | "READ_ONLY"
        | "IP_FORBIDDEN"
        | "REQUEST_EXPIRED" => AuthErrorKind::Config,
        _ => AuthErrorKind::Rejected,
    }
}

/// Gate futures order object (REST order replies, WS `data.result`, list items).
#[derive(Debug, Deserialize)]
struct GateOrder<'a> {
    #[serde(default)]
    id: Option<i64>,
    #[serde(borrow, default)]
    create_time: Option<&'a RawValue>,
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    finish_as: Option<String>,
    #[serde(default)]
    text: Option<String>,
    #[serde(default)]
    price: Option<String>,
    #[serde(default)]
    size: Option<i64>,
    #[serde(default)]
    left: Option<i64>,
    #[serde(default)]
    succeeded: Option<bool>,
    #[serde(default)]
    label: Option<String>,
    #[serde(default)]
    message: Option<String>,
}

/// `{ "label": ..., "message": ... }` error body.
#[derive(Debug, Deserialize)]
struct GateErr {
    #[serde(default)]
    label: Option<String>,
    #[serde(default)]
    message: Option<String>,
}

fn raw_secs_to_ns(op: &'static str, raw: &RawValue) -> Result<i64, AuthError> {
    decimal_secs_to_ns(op, "create_time", raw.get().trim_matches('"'))
}

impl GateOrder<'_> {
    fn id(&self, op: &'static str) -> Result<String, AuthError> {
        self.id
            .map(|i| i.to_string())
            .ok_or_else(|| AuthError::new(op, AuthErrorKind::Parse, "order without id"))
    }

    fn create_ts(&self, op: &'static str) -> Result<Option<i64>, AuthError> {
        self.create_time.map(|r| raw_secs_to_ns(op, r)).transpose()
    }

    fn filled(&self) -> bool {
        self.finish_as.as_deref() == Some("filled")
            || matches!((self.size, self.left), (Some(s), Some(l)) if s != l)
    }

    fn place_outcome(&self, client_id: &str, op: &'static str) -> Result<PlaceOutcome, AuthError> {
        if self.succeeded == Some(false) {
            return Ok(PlaceOutcome::Rejected {
                client_id: client_id.to_string(),
                reason: format!(
                    "{}: {}",
                    self.label.as_deref().unwrap_or("UNKNOWN"),
                    self.message.as_deref().unwrap_or("")
                ),
            });
        }
        let id = self.id(op)?;
        if self.filled() {
            return Ok(PlaceOutcome::Filled {
                client_id: client_id.to_string(),
                exchange_id: id,
                detail: format!(
                    "size {:?} left {:?} finish_as {:?}",
                    self.size, self.left, self.finish_as
                ),
            });
        }
        match self.status.as_deref() {
            Some("open") => Ok(PlaceOutcome::Resting {
                client_id: client_id.to_string(),
                exchange_id: id,
                exchange_ts_ns: self.create_ts(op)?,
            }),
            other => Ok(PlaceOutcome::Rejected {
                client_id: client_id.to_string(),
                reason: format!("status {other:?} finish_as {:?}", self.finish_as),
            }),
        }
    }

    fn cancel_outcome(&self, op: &'static str) -> Result<CancelOutcome, AuthError> {
        let id = self.id(op)?;
        if self.filled() {
            return Ok(CancelOutcome::Filled {
                exchange_id: id,
                detail: format!("finish_as {:?}", self.finish_as),
            });
        }
        Ok(match (self.status.as_deref(), self.finish_as.as_deref()) {
            (Some("finished"), Some("cancelled")) => CancelOutcome::Canceled { exchange_id: id },
            (Some("finished"), other) => CancelOutcome::NotOpen {
                exchange_id: id,
                reason: format!("finished as {other:?}"),
            },
            (status, _) => CancelOutcome::Failed {
                exchange_id: id,
                reason: format!("still {status:?} after cancel"),
            },
        })
    }
}

fn parse_json<'a, T: Deserialize<'a>>(op: &'static str, body: &'a str) -> Result<T, AuthError> {
    serde_json::from_str(body)
        .map_err(|e| AuthError::new(op, AuthErrorKind::Parse, format!("{e}: {}", snippet(body))))
}

fn rest_stamps(r: &RestReply) -> ServerStamps {
    let us = |name| r.header(name).and_then(|v| v.trim().parse::<i64>().ok());
    ServerStamps {
        in_ns: us("x-in-time").map(|v| v.saturating_mul(1_000)),
        out_ns: us("x-out-time").map(|v| v.saturating_mul(1_000)),
    }
}

fn rest_timed<T>(r: &RestReply, value: T) -> Timed<T> {
    Timed {
        sent_mono_ns: r.sent_mono_ns,
        ack_mono_ns: r.first_byte_mono_ns,
        server: rest_stamps(r),
        quota: quota_from_headers(&r.rate_limits()),
        value,
    }
}

fn ws_timed<T>(r: &WsReply, f: &WsFrameOwned, value: T) -> Timed<T> {
    Timed {
        sent_mono_ns: r.sent_mono_ns,
        ack_mono_ns: r.recv_mono_ns,
        server: f.stamps(),
        quota: None,
        value,
    }
}

/// A non-2xx order reply: transport-level classes are errors; a labelled 4xx is a rejection.
fn rest_order_error(op: &'static str, r: &RestReply) -> Result<String, AuthError> {
    let kind = status_error_kind(r.status).unwrap_or(AuthErrorKind::Rejected);
    let err: Option<GateErr> = serde_json::from_str(&r.body).ok();
    let label = err.as_ref().and_then(|e| e.label.clone());
    let kind = match (&label, kind) {
        (Some(l), AuthErrorKind::Rejected) => label_kind(l),
        (_, k) => k,
    };
    if kind != AuthErrorKind::Rejected {
        return Err(r.error(op, kind));
    }
    Ok(match err {
        Some(e) => format!(
            "{}: {}",
            e.label.unwrap_or_else(|| "UNKNOWN".into()),
            e.message.unwrap_or_default()
        ),
        None => format!("HTTP {}: {}", r.status, snippet(&r.body)),
    })
}

#[async_trait]
impl AuthVenue for GateAuthVenue {
    fn venue(&self) -> VenueId {
        VenueId::GateFutures
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities {
            rest_batch_max: GATE_BATCH_MAX,
            ws_order_entry: true,
            ws_batch_max: GATE_BATCH_MAX,
            native_amend_rest: true,
            native_amend_ws: true,
            amend_unsupported_reason: None,
            exchange_ts_unit_ns: 1_000_000,
            ts_from_open_orders: false,
            quota_source: QuotaSource::ResponseHeaders,
        }
    }

    fn endpoint(&self) -> (String, Option<SocketAddr>) {
        (self.cfg.rest_base.clone(), Some(self.rest.addr()))
    }

    fn client_id(&self, run_tag: u32, seq: u32) -> String {
        // Gate `text`: `t-` prefix, at most 28 bytes.
        format!("t-mmp{run_tag:08x}{seq:x}")
    }

    async fn instrument(&mut self) -> Result<Instrument, AuthError> {
        #[derive(Deserialize)]
        struct Contract {
            name: String,
            quanto_multiplier: String,
            order_price_round: String,
            order_size_min: i64,
            #[serde(default)]
            in_delisting: bool,
        }
        let path = format!("{}/contracts/{}", self.prefix(), self.cfg.contract);
        let r = self.call("instrument", "GET", &path, "", "", false).await?;
        r.require_success("instrument")?;
        let c: Contract = parse_json("instrument", &r.body)?;
        if c.in_delisting {
            return Err(AuthError::new(
                "instrument",
                AuthErrorKind::Config,
                format!("{} is delisting", c.name),
            ));
        }
        if c.order_size_min <= 0 {
            return Err(AuthError::new(
                "instrument",
                AuthErrorKind::Parse,
                format!("order_size_min {}", c.order_size_min),
            ));
        }
        Ok(Instrument {
            symbol: c.name,
            price_rule: PriceRule::Tick {
                tick_e8: parse_e8("instrument", "order_price_round", &c.order_price_round)?,
            },
            min_qty_e8: c.order_size_min * E8,
            qty_step_e8: E8,
            base_per_unit_e8: parse_e8("instrument", "quanto_multiplier", &c.quanto_multiplier)?,
            min_notional_e8: None,
        })
    }

    async fn bbo(&mut self) -> Result<Bbo, AuthError> {
        #[derive(Deserialize)]
        struct Level {
            p: String,
        }
        #[derive(Deserialize)]
        struct Book<'a> {
            #[serde(borrow)]
            current: Option<&'a RawValue>,
            #[serde(default)]
            bids: Vec<Level>,
            #[serde(default)]
            asks: Vec<Level>,
        }
        let path = format!("{}/order_book", self.prefix());
        let query = format!("contract={}&limit=1", self.cfg.contract);
        let r = self.call("bbo", "GET", &path, &query, "", false).await?;
        r.require_success("bbo")?;
        let b: Book = parse_json("bbo", &r.body)?;
        let px = |l: Option<&Level>, f| l.map(|l| parse_e8("bbo", f, &l.p)).transpose();
        Ok(Bbo {
            bid_e8: px(b.bids.first(), "bids[0].p")?,
            ask_e8: px(b.asks.first(), "asks[0].p")?,
            exchange_ts_ns: b
                .current
                .map(|c| decimal_secs_to_ns("bbo", "current", c.get().trim_matches('"')))
                .transpose()?,
            recv_mono_ns: r.first_byte_mono_ns,
        })
    }

    async fn account(&mut self) -> Result<AccountSnapshot, AuthError> {
        #[derive(Deserialize)]
        struct Fee {
            futures_maker_fee: String,
            futures_taker_fee: String,
            #[serde(default)]
            tier: Option<serde_json::Value>,
        }
        let r = self
            .call(
                "account_fee",
                "GET",
                "/api/v4/wallet/fee",
                &format!("settle={}", self.cfg.settle),
                "",
                true,
            )
            .await?;
        r.require_success("account_fee")?;
        let fee: Fee = parse_json("account_fee", &r.body)?;
        let mut quotas: Vec<QuotaReading> =
            quota_from_headers(&r.rate_limits()).into_iter().collect();
        let mut notes = Vec::new();
        match self
            .call(
                "account_rate_limit",
                "GET",
                "/api/v4/account/rate_limit",
                "",
                "",
                true,
            )
            .await
        {
            Ok(rl) if rl.status == 200 => {
                #[derive(Deserialize)]
                struct Tier {
                    #[serde(default, rename = "type")]
                    kind: Option<String>,
                    #[serde(default)]
                    tier: Option<serde_json::Value>,
                    #[serde(default)]
                    ratio: Option<String>,
                }
                match serde_json::from_str::<Vec<Tier>>(&rl.body) {
                    Ok(tiers) => {
                        for t in tiers {
                            quotas.push(QuotaReading {
                                bucket: format!(
                                    "account/rate_limit {} tier {} fill-ratio {}",
                                    t.kind.unwrap_or_default(),
                                    t.tier.map(|v| v.to_string()).unwrap_or_default(),
                                    t.ratio.unwrap_or_default()
                                ),
                                remaining: None,
                                used: None,
                                limit: None,
                                reset: None,
                            });
                        }
                    }
                    Err(e) => notes.push(format!("/api/v4/account/rate_limit unparsed: {e}")),
                }
            }
            Ok(rl) => notes.push(format!(
                "/api/v4/account/rate_limit HTTP {}: {}",
                rl.status,
                snippet(&rl.body)
            )),
            Err(e) => notes.push(format!("/api/v4/account/rate_limit: {e}")),
        }
        Ok(AccountSnapshot {
            maker_fee_rate_e8: parse_e8(
                "account_fee",
                "futures_maker_fee",
                &fee.futures_maker_fee,
            )?,
            taker_fee_rate_e8: parse_e8(
                "account_fee",
                "futures_taker_fee",
                &fee.futures_taker_fee,
            )?,
            tier: fee.tier.map(|t| t.to_string()),
            quotas,
            notes,
        })
    }

    async fn quota(&mut self) -> Result<QuotaReading, AuthError> {
        Err(AuthError::new(
            "quota",
            AuthErrorKind::Unsupported,
            "Gate reports quota in response headers",
        ))
    }

    async fn open_orders(&mut self) -> Result<Vec<OpenOrder>, AuthError> {
        let path = format!("{}/orders", self.prefix());
        let query = format!("contract={}&status=open", self.cfg.contract);
        let r = self
            .call("open_orders", "GET", &path, &query, "", true)
            .await?;
        r.require_success("open_orders")?;
        let list: Vec<GateOrder> = parse_json("open_orders", &r.body)?;
        list.iter()
            .map(|o| {
                Ok(OpenOrder {
                    exchange_id: o.id("open_orders")?,
                    client_id: o.text.clone(),
                    side: o.size.map(|s| if s > 0 { Side::Bid } else { Side::Ask }),
                    price_e8: o
                        .price
                        .as_deref()
                        .map(|p| parse_e8("open_orders", "price", p))
                        .transpose()?,
                    create_ts_ns: o.create_ts("open_orders")?,
                })
            })
            .collect()
    }

    async fn place(
        &mut self,
        via: Via,
        orders: &[OrderSpec],
    ) -> Result<Timed<Vec<PlaceOutcome>>, AuthError> {
        let bodies = orders
            .iter()
            .map(|o| self.order_body(o))
            .collect::<Result<Vec<_>, _>>()?;
        match (via, orders.len()) {
            (_, 0) => Err(AuthError::new("place", AuthErrorKind::Config, "no orders")),
            (Via::Rest, 1) => {
                let path = format!("{}/orders", self.prefix());
                let r = self
                    .call("place", "POST", &path, "", &bodies[0].to_string(), true)
                    .await?;
                if r.status / 100 != 2 {
                    let reason = rest_order_error("place", &r)?;
                    return Ok(rest_timed(
                        &r,
                        vec![PlaceOutcome::Rejected {
                            client_id: orders[0].client_id.clone(),
                            reason,
                        }],
                    ));
                }
                let o: GateOrder = parse_json("place", &r.body)?;
                let out = o.place_outcome(&orders[0].client_id, "place")?;
                Ok(rest_timed(&r, vec![out]))
            }
            (Via::Rest, n) => {
                let path = format!("{}/batch_orders", self.prefix());
                let body = serde_json::Value::Array(bodies).to_string();
                let r = self
                    .call("place_batch", "POST", &path, "", &body, true)
                    .await?;
                if r.status / 100 != 2 {
                    let reason = rest_order_error("place_batch", &r)?;
                    let out = orders
                        .iter()
                        .map(|o| PlaceOutcome::Rejected {
                            client_id: o.client_id.clone(),
                            reason: reason.clone(),
                        })
                        .collect();
                    return Ok(rest_timed(&r, out));
                }
                let list: Vec<GateOrder> = parse_json("place_batch", &r.body)?;
                if list.len() != n {
                    return Err(r
                        .error("place_batch", AuthErrorKind::Parse)
                        .with_detail(format!(
                            "batch reply has {} entries for {n} orders",
                            list.len()
                        )));
                }
                let out = list
                    .iter()
                    .zip(orders)
                    .map(|(g, o)| g.place_outcome(&o.client_id, "place_batch"))
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(rest_timed(&r, out))
            }
            (Via::Ws, 1) => {
                let (reply, frame) = self
                    .ws_call("ws_place", "futures.order_place", bodies[0].to_string())
                    .await?;
                let out = match frame.error_label() {
                    Some((label, msg)) if label_kind(&label) == AuthErrorKind::Rejected => {
                        PlaceOutcome::Rejected {
                            client_id: orders[0].client_id.clone(),
                            reason: format!("{label}: {msg}"),
                        }
                    }
                    Some(_) => return Err(frame.require_ok("ws_place").unwrap_err()),
                    None => {
                        let o: GateOrder = parse_json("ws_place", frame.result("ws_place")?)?;
                        o.place_outcome(&orders[0].client_id, "ws_place")?
                    }
                };
                Ok(ws_timed(&reply, &frame, vec![out]))
            }
            (Via::Ws, n) => {
                let (reply, frame) = self
                    .ws_call(
                        "ws_place_batch",
                        "futures.order_batch_place",
                        serde_json::Value::Array(bodies).to_string(),
                    )
                    .await?;
                frame.require_ok("ws_place_batch")?;
                let list: Vec<GateOrder> =
                    parse_json("ws_place_batch", frame.result("ws_place_batch")?)?;
                if list.len() != n {
                    return Err(AuthError::new(
                        "ws_place_batch",
                        AuthErrorKind::Parse,
                        format!("batch reply has {} entries for {n} orders", list.len()),
                    ));
                }
                let out = list
                    .iter()
                    .zip(orders)
                    .map(|(g, o)| g.place_outcome(&o.client_id, "ws_place_batch"))
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(ws_timed(&reply, &frame, out))
            }
        }
    }

    async fn cancel(
        &mut self,
        via: Via,
        orders: &[OrderRef],
    ) -> Result<Timed<Vec<CancelOutcome>>, AuthError> {
        #[derive(Deserialize)]
        struct CancelItem {
            #[serde(default)]
            id: Option<serde_json::Value>,
            #[serde(default)]
            succeeded: Option<bool>,
            #[serde(default)]
            label: Option<String>,
            #[serde(default)]
            message: Option<String>,
        }
        fn item_outcome(c: &CancelItem, fallback_id: &str) -> CancelOutcome {
            let id = match &c.id {
                Some(serde_json::Value::String(s)) => s.clone(),
                Some(serde_json::Value::Number(n)) => n.to_string(),
                _ => fallback_id.to_string(),
            };
            match (c.succeeded, c.label.as_deref()) {
                (Some(true), _) => CancelOutcome::Canceled { exchange_id: id },
                (_, Some("ORDER_NOT_FOUND" | "ORDER_FINISHED")) => CancelOutcome::NotOpen {
                    exchange_id: id,
                    reason: c.label.clone().unwrap_or_default(),
                },
                _ => CancelOutcome::Failed {
                    exchange_id: id,
                    reason: format!(
                        "{}: {}",
                        c.label.as_deref().unwrap_or("UNKNOWN"),
                        c.message.as_deref().unwrap_or("")
                    ),
                },
            }
        }
        let ids: Vec<String> = orders.iter().map(|o| o.exchange_id.clone()).collect();
        match (via, orders.len()) {
            (_, 0) => Err(AuthError::new("cancel", AuthErrorKind::Config, "no orders")),
            (Via::Rest, 1) => {
                let path = format!("{}/orders/{}", self.prefix(), ids[0]);
                let r = self.call("cancel", "DELETE", &path, "", "", true).await?;
                if r.status / 100 != 2 {
                    let reason = rest_order_error("cancel", &r)?;
                    let out = if r.status == 404 || reason.starts_with("ORDER_NOT_FOUND") {
                        CancelOutcome::NotOpen {
                            exchange_id: ids[0].clone(),
                            reason,
                        }
                    } else {
                        CancelOutcome::Failed {
                            exchange_id: ids[0].clone(),
                            reason,
                        }
                    };
                    return Ok(rest_timed(&r, vec![out]));
                }
                let o: GateOrder = parse_json("cancel", &r.body)?;
                Ok(rest_timed(&r, vec![o.cancel_outcome("cancel")?]))
            }
            (Via::Rest, n) => {
                let path = format!("{}/batch_cancel_orders", self.prefix());
                let body = serde_json::to_string(&ids).expect("strings serialize");
                let r = self
                    .call("cancel_batch", "POST", &path, "", &body, true)
                    .await?;
                r.require_success("cancel_batch")?;
                let list: Vec<CancelItem> = parse_json("cancel_batch", &r.body)?;
                if list.len() != n {
                    return Err(r.error("cancel_batch", AuthErrorKind::Parse).with_detail(
                        format!(
                            "batch cancel reply has {} entries for {n} orders",
                            list.len()
                        ),
                    ));
                }
                let out = list
                    .iter()
                    .zip(&ids)
                    .map(|(c, id)| item_outcome(c, id))
                    .collect();
                Ok(rest_timed(&r, out))
            }
            (Via::Ws, 1) => {
                let param = serde_json::json!({ "order_id": ids[0] }).to_string();
                let (reply, frame) = self
                    .ws_call("ws_cancel", "futures.order_cancel", param)
                    .await?;
                let out = match frame.error_label() {
                    Some((label, msg)) if label == "ORDER_NOT_FOUND" => CancelOutcome::NotOpen {
                        exchange_id: ids[0].clone(),
                        reason: format!("{label}: {msg}"),
                    },
                    Some((label, msg)) if label_kind(&label) == AuthErrorKind::Rejected => {
                        CancelOutcome::Failed {
                            exchange_id: ids[0].clone(),
                            reason: format!("{label}: {msg}"),
                        }
                    }
                    Some(_) => return Err(frame.require_ok("ws_cancel").unwrap_err()),
                    None => {
                        let o: GateOrder = parse_json("ws_cancel", frame.result("ws_cancel")?)?;
                        o.cancel_outcome("ws_cancel")?
                    }
                };
                Ok(ws_timed(&reply, &frame, vec![out]))
            }
            (Via::Ws, n) => {
                let param = serde_json::to_string(&ids).expect("strings serialize");
                let (reply, frame) = self
                    .ws_call("ws_cancel_batch", "futures.order_cancel_ids", param)
                    .await?;
                frame.require_ok("ws_cancel_batch")?;
                let list: Vec<CancelItem> =
                    parse_json("ws_cancel_batch", frame.result("ws_cancel_batch")?)?;
                if list.len() != n {
                    return Err(AuthError::new(
                        "ws_cancel_batch",
                        AuthErrorKind::Parse,
                        format!(
                            "batch cancel reply has {} entries for {n} orders",
                            list.len()
                        ),
                    ));
                }
                let out = list
                    .iter()
                    .zip(&ids)
                    .map(|(c, id)| item_outcome(c, id))
                    .collect();
                Ok(ws_timed(&reply, &frame, out))
            }
        }
    }

    async fn amend(
        &mut self,
        via: Via,
        order: &OrderRef,
        to: AmendTo,
    ) -> Result<Timed<AmendOutcome>, AuthError> {
        // Gate amends `size` as the new signed total; the probe only amends price or reduces
        // size, so read the side back from the open order.
        let open = self.open_orders().await?;
        let side = open
            .iter()
            .find(|o| o.exchange_id == order.exchange_id)
            .and_then(|o| o.side)
            .ok_or_else(|| {
                AuthError::new(
                    "amend",
                    AuthErrorKind::Rejected,
                    format!("order {} is not open", order.exchange_id),
                )
            })?;
        let contracts = to.qty_e8 / E8;
        let size = if side == Side::Bid {
            contracts
        } else {
            -contracts
        };
        let mut param = serde_json::json!({ "price": format_e8(to.price_e8), "size": size });
        let (timed_reply, o_text): (Timed<()>, String) = match via {
            Via::Rest => {
                let path = format!("{}/orders/{}", self.prefix(), order.exchange_id);
                let r = self
                    .call("amend", "PUT", &path, "", &param.to_string(), true)
                    .await?;
                r.require_success("amend")?;
                (rest_timed(&r, ()), r.body.clone())
            }
            Via::Ws => {
                param["order_id"] = serde_json::Value::String(order.exchange_id.clone());
                let (reply, frame) = self
                    .ws_call("ws_amend", "futures.order_amend", param.to_string())
                    .await?;
                frame.require_ok("ws_amend")?;
                let text = frame.result("ws_amend")?.to_string();
                (ws_timed(&reply, &frame, ()), text)
            }
        };
        let o: GateOrder = parse_json("amend", &o_text)?;
        Ok(Timed {
            sent_mono_ns: timed_reply.sent_mono_ns,
            ack_mono_ns: timed_reply.ack_mono_ns,
            server: timed_reply.server,
            quota: timed_reply.quota,
            value: AmendOutcome {
                exchange_id_after: o.id("amend")?,
            },
        })
    }

    async fn cancel_all(&mut self) -> Result<Timed<Vec<CancelOutcome>>, AuthError> {
        let path = format!("{}/orders", self.prefix());
        let query = format!("contract={}", self.cfg.contract);
        let r = self
            .call("cancel_all", "DELETE", &path, &query, "", true)
            .await?;
        r.require_success("cancel_all")?;
        let list: Vec<GateOrder> = parse_json("cancel_all", &r.body)?;
        let out = list
            .iter()
            .map(|o| o.cancel_outcome("cancel_all"))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rest_timed(&r, out))
    }

    fn reset_connections(&mut self) {
        self.rest.reset();
        self.ws = None;
    }
}

trait WithDetail {
    fn with_detail(self, detail: String) -> Self;
}

impl WithDetail for AuthError {
    fn with_detail(mut self, detail: String) -> Self {
        self.detail = format!("{detail}; {}", self.detail);
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn symbols_map_to_gate_contracts() {
        let c = GateAuthConfig::for_symbol("doge-usdt").unwrap();
        assert_eq!(
            (c.contract.as_str(), c.settle.as_str()),
            ("DOGE_USDT", "usdt")
        );
        assert!(GateAuthConfig::for_symbol("DOGEUSDT").is_err());
    }

    #[test]
    fn order_objects_classify_resting_filled_and_rejected() {
        let o: GateOrder = serde_json::from_str(
            r#"{"id":12,"create_time":1700000000.125,"status":"open","size":1,"left":1,"text":"t-a"}"#,
        )
        .unwrap();
        assert_eq!(
            o.place_outcome("t-a", "t").unwrap(),
            PlaceOutcome::Resting {
                client_id: "t-a".into(),
                exchange_id: "12".into(),
                exchange_ts_ns: Some(1_700_000_000_125_000_000)
            }
        );
        let partial: GateOrder =
            serde_json::from_str(r#"{"id":13,"status":"open","size":3,"left":2}"#).unwrap();
        assert!(matches!(
            partial.place_outcome("x", "t").unwrap(),
            PlaceOutcome::Filled { .. }
        ));
        let rej: GateOrder = serde_json::from_str(
            r#"{"succeeded":false,"label":"ORDER_POC_IMMEDIATE","message":"would take"}"#,
        )
        .unwrap();
        assert!(matches!(
            rej.place_outcome("x", "t").unwrap(),
            PlaceOutcome::Rejected { .. }
        ));
    }

    #[test]
    fn final_ws_reply_skips_the_interim_ack() {
        assert!(!is_reply_to(
            r#"{"request_id":"mmp-1","ack":true}"#,
            "mmp-1"
        ));
        assert!(is_reply_to(
            r#"{"request_id":"mmp-1","ack":false}"#,
            "mmp-1"
        ));
        assert!(is_reply_to(r#"{"request_id":"mmp-1"}"#, "mmp-1"));
        assert!(!is_reply_to(r#"{"request_id":"mmp-2"}"#, "mmp-1"));
    }
}
