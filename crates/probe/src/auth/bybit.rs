//! Bybit v5 linear driver for the auth probe (REST + `/v5/trade` WS order API).
//!
//! Signing: REST `X-BAPI-SIGN = hex(HMAC-SHA256(secret, ts + key + recv_window + payload))`
//! with `payload` = query string (GET) or JSON body (POST); WS auth signs `"GET/realtime" +
//! expires`. Every order is `timeInForce = PostOnly`. Replies carry `X-Bapi-Limit-Status`
//! (remaining in the endpoint's bucket) per request, and batches are documented to cost one unit
//! per order, which the rate-limit scenario measures.
//!
//! Squad 2 measured unauthenticated Bybit order paths terminating in Tokyo but keyed requests
//! jumping to Singapore RTTs; this driver is how that is settled with real acks.

use std::net::SocketAddr;

use async_trait::async_trait;
use hmac::{Hmac, Mac};
use mm_core::{Side, VenueId};
use serde::Deserialize;
use serde_json::value::RawValue;
use sha2::Sha256;

use super::gate::split_symbol;
use super::secrets::ApiKeyPair;
use super::session::{
    RestReply, RestSession, SessionCtx, WsReply, WsSession, quota_from_headers, resolve_addr,
    snippet,
};
use super::{
    AccountSnapshot, AmendOutcome, AmendTo, AuthError, AuthErrorKind, AuthVenue, Bbo,
    CancelOutcome, Capabilities, Instrument, OpenOrder, OrderRef, OrderSpec, PlaceOutcome,
    PriceRule, QuotaReading, QuotaSource, ServerStamps, Timed, Via, format_e8, ms_to_ns, parse_e8,
};
use crate::endpoints::ProbeContext;
use crate::fingerprint::classify_rate_limit;

pub const BYBIT_AUTH_REST_BASE: &str = "https://api.bybit.com";
pub const BYBIT_AUTH_WS_URL: &str = "wss://stream.bybit.com/v5/trade";
pub const BYBIT_KEY_ENV: &str = "BYBIT_API_KEY";
pub const BYBIT_SECRET_ENV: &str = "BYBIT_API_SECRET";
const RECV_WINDOW: &str = "5000";
/// Most orders one `/v5/order/realtime` page returns (Bybit's maximum `limit`).
const OPEN_ORDERS_PAGE: usize = 50;
/// Linear batch place/cancel allow up to 20 per the endpoint docs but the rate-limit page says
/// 1-10; the probe stays at 10.
const BYBIT_BATCH_MAX: usize = 10;
/// `retCode` for an order that no longer exists (or is too late to cancel).
const ORDER_NOT_EXISTS: i64 = 110001;

type HmacSha256 = Hmac<Sha256>;

pub fn bybit_sign(secret: &str, payload: &str) -> String {
    let mut mac =
        HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC accepts keys of any length");
    mac.update(payload.as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

#[derive(Debug, Clone)]
pub struct BybitAuthConfig {
    pub rest_base: String,
    pub ws_url: String,
    pub category: String,
    /// Venue symbol, e.g. `DOGEUSDT`.
    pub symbol: String,
}

impl BybitAuthConfig {
    pub fn for_symbol(symbol: &str) -> Result<Self, AuthError> {
        let (base, quote) = split_symbol(symbol)?;
        Ok(Self {
            rest_base: BYBIT_AUTH_REST_BASE.into(),
            ws_url: BYBIT_AUTH_WS_URL.into(),
            category: "linear".into(),
            symbol: format!("{base}{quote}"),
        })
    }
}

pub struct BybitAuthVenue {
    cfg: BybitAuthConfig,
    keys: ApiKeyPair,
    ctx: SessionCtx,
    rest: RestSession,
    ws_addr: SocketAddr,
    ws: Option<WsSession>,
    req_seq: u64,
}

/// `retCode` -> error class (`None` = success).
fn ret_code_kind(code: i64) -> Option<AuthErrorKind> {
    match code {
        0 => None,
        10006 | 10018 => Some(AuthErrorKind::Throttled),
        10002 | 10003 | 10004 | 10005 | 10007 | 10009 | 10010 | 33004 => {
            Some(AuthErrorKind::Config)
        }
        _ => Some(AuthErrorKind::Rejected),
    }
}

#[derive(Debug, Deserialize)]
struct Envelope<'a> {
    #[serde(rename = "retCode")]
    ret_code: i64,
    #[serde(rename = "retMsg", default)]
    ret_msg: String,
    /// REST replies use `result`; `/v5/trade` WS replies use `data`.
    #[serde(borrow, default, alias = "data")]
    result: Option<&'a RawValue>,
    #[serde(rename = "retExtInfo", borrow, default)]
    ret_ext_info: Option<&'a RawValue>,
}

impl Envelope<'_> {
    fn reason(&self) -> String {
        format!("retCode {}: {}", self.ret_code, self.ret_msg)
    }

    /// Fails on non-zero `retCode` unless it is a plain rejection.
    fn require_transport_ok(&self, op: &'static str) -> Result<(), AuthError> {
        match ret_code_kind(self.ret_code) {
            None | Some(AuthErrorKind::Rejected) => Ok(()),
            Some(kind) => Err(AuthError::new(op, kind, self.reason())),
        }
    }

    fn require_ok(&self, op: &'static str) -> Result<(), AuthError> {
        match ret_code_kind(self.ret_code) {
            None => Ok(()),
            Some(kind) => Err(AuthError::new(op, kind, self.reason())),
        }
    }

    fn result<T: for<'de> Deserialize<'de>>(&self, op: &'static str) -> Result<T, AuthError> {
        let raw = self
            .result
            .ok_or_else(|| AuthError::new(op, AuthErrorKind::Parse, "reply has no result"))?;
        parse_json(op, raw.get())
    }

    fn ext_codes(&self, op: &'static str, n: usize) -> Result<Vec<(i64, String)>, AuthError> {
        #[derive(Deserialize)]
        struct Item {
            code: i64,
            #[serde(default)]
            msg: String,
        }
        #[derive(Deserialize)]
        struct Ext {
            #[serde(default)]
            list: Vec<Item>,
        }
        let ext: Ext = match self.ret_ext_info {
            Some(raw) => parse_json(op, raw.get())?,
            None => Ext { list: Vec::new() },
        };
        if ext.list.len() != n {
            return Err(AuthError::new(
                op,
                AuthErrorKind::Parse,
                format!(
                    "retExtInfo.list has {} entries for {n} orders",
                    ext.list.len()
                ),
            ));
        }
        Ok(ext.list.into_iter().map(|i| (i.code, i.msg)).collect())
    }
}

fn parse_json<T: for<'de> Deserialize<'de>>(op: &'static str, text: &str) -> Result<T, AuthError> {
    serde_json::from_str(text)
        .map_err(|e| AuthError::new(op, AuthErrorKind::Parse, format!("{e}: {}", snippet(text))))
}

fn parse_envelope<'a>(op: &'static str, text: &'a str) -> Result<Envelope<'a>, AuthError> {
    serde_json::from_str(text)
        .map_err(|e| AuthError::new(op, AuthErrorKind::Parse, format!("{e}: {}", snippet(text))))
}

#[derive(Debug, Deserialize)]
struct OrderIds {
    #[serde(rename = "orderId")]
    order_id: String,
    #[serde(rename = "orderLinkId", default)]
    order_link_id: String,
    /// Batch place only: creation time, ms (string).
    #[serde(rename = "createAt", default)]
    create_at: Option<String>,
}

#[derive(Debug, Deserialize)]
struct IdList {
    #[serde(default)]
    list: Vec<OrderIds>,
}

fn ms_text_to_ns(op: &'static str, field: &str, text: &str) -> Result<i64, AuthError> {
    let ms: i64 = text.trim().parse().map_err(|_| {
        AuthError::new(
            op,
            AuthErrorKind::Parse,
            format!("{field} '{}' is not integer ms", snippet(text)),
        )
    })?;
    ms_to_ns(op, field, ms)
}

impl BybitAuthVenue {
    pub async fn new(
        probe: &ProbeContext,
        cfg: BybitAuthConfig,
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

    fn now_ms(&self) -> i64 {
        self.ctx.clock.now_pair().1 / 1_000_000
    }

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
        let ts;
        let sign;
        let mut headers: Vec<(&str, &str)> = vec![("Accept", "application/json")];
        if !body.is_empty() {
            headers.push(("Content-Type", "application/json"));
        }
        if signed {
            ts = self.now_ms().to_string();
            let payload = if method == "GET" { query } else { body };
            sign = bybit_sign(
                &self.keys.secret,
                &format!("{ts}{}{RECV_WINDOW}{payload}", self.keys.key),
            );
            headers.extend([
                ("X-BAPI-API-KEY", self.keys.key.as_str()),
                ("X-BAPI-TIMESTAMP", ts.as_str()),
                ("X-BAPI-RECV-WINDOW", RECV_WINDOW),
                ("X-BAPI-SIGN", sign.as_str()),
                ("X-BAPI-SIGN-TYPE", "2"),
            ]);
        }
        let r = self
            .rest
            .send(op, method, &path_and_query, &headers, body.as_bytes())
            .await?;
        r.require_success(op)?;
        Ok(r)
    }

    async fn post(
        &mut self,
        op: &'static str,
        path: &str,
        body: serde_json::Value,
    ) -> Result<RestReply, AuthError> {
        self.call(op, "POST", path, "", &body.to_string(), true)
            .await
    }

    fn timed<T>(&self, r: &RestReply, value: T) -> Timed<T> {
        Timed {
            sent_mono_ns: r.sent_mono_ns,
            ack_mono_ns: r.first_byte_mono_ns,
            server: ServerStamps::default(),
            quota: quota_from_headers(&r.rate_limits()),
            value,
        }
    }

    async fn ws(&mut self) -> Result<&mut WsSession, AuthError> {
        if self.ws.as_ref().is_some_and(WsSession::is_idle) {
            self.ws = None;
        }
        if self.ws.is_none() {
            let mut ws =
                WsSession::connect(&self.cfg.ws_url, self.ws_addr, self.ctx.clone()).await?;
            let expires = self.now_ms() + 10_000;
            let sig = bybit_sign(&self.keys.secret, &format!("GET/realtime{expires}"));
            let auth = serde_json::json!({"op": "auth", "args": [self.keys.key, expires, sig]})
                .to_string();
            let reply = ws
                .request("ws_auth", auth, |t| {
                    serde_json::from_str::<serde_json::Value>(t).is_ok_and(|v| v["op"] == "auth")
                })
                .await?;
            parse_envelope("ws_auth", &reply.text)?.require_ok("ws_auth")?;
            self.ws = Some(ws);
        }
        Ok(self.ws.as_mut().expect("connected above"))
    }

    async fn ws_call(
        &mut self,
        op: &'static str,
        ws_op: &str,
        args: serde_json::Value,
    ) -> Result<WsReply, AuthError> {
        self.req_seq += 1;
        let req_id = format!("mmp-{}", self.req_seq);
        let req = serde_json::json!({
            "reqId": req_id,
            "header": {"X-BAPI-TIMESTAMP": self.now_ms().to_string(), "X-BAPI-RECV-WINDOW": RECV_WINDOW},
            "op": ws_op,
            "args": [args],
        })
        .to_string();
        let res = {
            let ws = self.ws().await?;
            ws.request(op, req, |t| {
                serde_json::from_str::<serde_json::Value>(t)
                    .is_ok_and(|v| v["reqId"] == req_id.as_str())
            })
            .await
        };
        if res.is_err() {
            self.ws = None;
        }
        res
    }

    fn ws_timed<T>(reply: &WsReply, value: T) -> Timed<T> {
        #[derive(Deserialize)]
        struct H {
            #[serde(default)]
            header: std::collections::HashMap<String, String>,
        }
        let h: H = serde_json::from_str(&reply.text).unwrap_or(H {
            header: Default::default(),
        });
        let rl: Vec<_> = h
            .header
            .iter()
            .filter_map(|(k, v)| classify_rate_limit(&k.to_ascii_lowercase(), v))
            .collect();
        Timed {
            sent_mono_ns: reply.sent_mono_ns,
            ack_mono_ns: reply.recv_mono_ns,
            server: ServerStamps::default(),
            quota: quota_from_headers(&rl),
            value,
        }
    }

    fn order_args(&self, o: &OrderSpec) -> serde_json::Value {
        serde_json::json!({
            "category": self.cfg.category,
            "symbol": self.cfg.symbol,
            "side": if o.side == Side::Bid { "Buy" } else { "Sell" },
            "orderType": "Limit",
            "qty": format_e8(o.qty_e8),
            "price": format_e8(o.price_e8),
            "timeInForce": "PostOnly",
            "orderLinkId": o.client_id,
        })
    }

    fn place_single(
        env: &Envelope<'_>,
        o: &OrderSpec,
        op: &'static str,
    ) -> Result<PlaceOutcome, AuthError> {
        env.require_transport_ok(op)?;
        if env.ret_code != 0 {
            return Ok(PlaceOutcome::Rejected {
                client_id: o.client_id.clone(),
                reason: env.reason(),
            });
        }
        let ids: OrderIds = env.result(op)?;
        Ok(PlaceOutcome::Resting {
            client_id: o.client_id.clone(),
            exchange_id: ids.order_id,
            exchange_ts_ns: None,
        })
    }

    fn place_batch(
        env: &Envelope<'_>,
        orders: &[OrderSpec],
        op: &'static str,
    ) -> Result<Vec<PlaceOutcome>, AuthError> {
        env.require_ok(op)?;
        let list: IdList = env.result(op)?;
        let codes = env.ext_codes(op, orders.len())?;
        if list.list.len() != orders.len() {
            return Err(AuthError::new(
                op,
                AuthErrorKind::Parse,
                format!(
                    "result.list has {} entries for {} orders",
                    list.list.len(),
                    orders.len()
                ),
            ));
        }
        list.list
            .iter()
            .zip(codes)
            .zip(orders)
            .map(|((ids, (code, msg)), o)| {
                if code != 0 || ids.order_id.is_empty() {
                    return Ok(PlaceOutcome::Rejected {
                        client_id: o.client_id.clone(),
                        reason: format!("code {code}: {msg}"),
                    });
                }
                if !ids.order_link_id.is_empty() && ids.order_link_id != o.client_id {
                    return Err(AuthError::new(
                        op,
                        AuthErrorKind::Parse,
                        format!(
                            "batch entry for {} came back as {}",
                            o.client_id, ids.order_link_id
                        ),
                    ));
                }
                Ok(PlaceOutcome::Resting {
                    client_id: o.client_id.clone(),
                    exchange_id: ids.order_id.clone(),
                    exchange_ts_ns: ids
                        .create_at
                        .as_deref()
                        .map(|t| ms_text_to_ns(op, "createAt", t))
                        .transpose()?,
                })
            })
            .collect()
    }

    fn cancel_single(
        env: &Envelope<'_>,
        id: &str,
        op: &'static str,
    ) -> Result<CancelOutcome, AuthError> {
        env.require_transport_ok(op)?;
        Ok(match env.ret_code {
            0 => CancelOutcome::Canceled {
                exchange_id: id.to_string(),
            },
            ORDER_NOT_EXISTS => CancelOutcome::NotOpen {
                exchange_id: id.to_string(),
                reason: env.reason(),
            },
            _ => CancelOutcome::Failed {
                exchange_id: id.to_string(),
                reason: env.reason(),
            },
        })
    }

    fn cancel_batch(
        env: &Envelope<'_>,
        ids: &[String],
        op: &'static str,
    ) -> Result<Vec<CancelOutcome>, AuthError> {
        env.require_ok(op)?;
        let codes = env.ext_codes(op, ids.len())?;
        Ok(codes
            .into_iter()
            .zip(ids)
            .map(|((code, msg), id)| match code {
                0 => CancelOutcome::Canceled {
                    exchange_id: id.clone(),
                },
                ORDER_NOT_EXISTS => CancelOutcome::NotOpen {
                    exchange_id: id.clone(),
                    reason: format!("code {code}: {msg}"),
                },
                _ => CancelOutcome::Failed {
                    exchange_id: id.clone(),
                    reason: format!("code {code}: {msg}"),
                },
            })
            .collect())
    }
}

#[async_trait]
impl AuthVenue for BybitAuthVenue {
    fn venue(&self) -> VenueId {
        VenueId::BybitLinear
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities {
            rest_batch_max: BYBIT_BATCH_MAX,
            ws_order_entry: true,
            ws_batch_max: BYBIT_BATCH_MAX,
            native_amend_rest: true,
            native_amend_ws: true,
            amend_unsupported_reason: None,
            exchange_ts_unit_ns: 1_000_000,
            ts_from_open_orders: true,
            quota_source: QuotaSource::ResponseHeaders,
        }
    }

    fn endpoint(&self) -> (String, Option<SocketAddr>) {
        (self.cfg.rest_base.clone(), Some(self.rest.addr()))
    }

    fn client_id(&self, run_tag: u32, seq: u32) -> String {
        format!("mmp{run_tag:08x}-{seq}")
    }

    async fn instrument(&mut self) -> Result<Instrument, AuthError> {
        #[derive(Deserialize)]
        struct PriceFilter {
            #[serde(rename = "tickSize")]
            tick_size: String,
        }
        #[derive(Deserialize)]
        struct LotFilter {
            #[serde(rename = "minOrderQty")]
            min_order_qty: String,
            #[serde(rename = "qtyStep")]
            qty_step: String,
            #[serde(rename = "minNotionalValue", default)]
            min_notional: Option<String>,
        }
        #[derive(Deserialize)]
        struct Info {
            symbol: String,
            status: String,
            #[serde(rename = "priceFilter")]
            price_filter: PriceFilter,
            #[serde(rename = "lotSizeFilter")]
            lot: LotFilter,
        }
        #[derive(Deserialize)]
        struct List {
            list: Vec<Info>,
        }
        let q = format!("category={}&symbol={}", self.cfg.category, self.cfg.symbol);
        let r = self
            .call(
                "instrument",
                "GET",
                "/v5/market/instruments-info",
                &q,
                "",
                false,
            )
            .await?;
        let env = parse_envelope("instrument", &r.body)?;
        env.require_ok("instrument")?;
        let list: List = env.result("instrument")?;
        let info = list.list.into_iter().next().ok_or_else(|| {
            AuthError::new(
                "instrument",
                AuthErrorKind::Config,
                format!("unknown symbol {}", self.cfg.symbol),
            )
        })?;
        if info.status != "Trading" {
            return Err(AuthError::new(
                "instrument",
                AuthErrorKind::Config,
                format!("{} status {}", info.symbol, info.status),
            ));
        }
        Ok(Instrument {
            symbol: info.symbol,
            price_rule: PriceRule::Tick {
                tick_e8: parse_e8("instrument", "tickSize", &info.price_filter.tick_size)?,
            },
            min_qty_e8: parse_e8("instrument", "minOrderQty", &info.lot.min_order_qty)?,
            qty_step_e8: parse_e8("instrument", "qtyStep", &info.lot.qty_step)?,
            base_per_unit_e8: 100_000_000,
            min_notional_e8: info
                .lot
                .min_notional
                .as_deref()
                .map(|v| parse_e8("instrument", "minNotionalValue", v))
                .transpose()?,
        })
    }

    async fn bbo(&mut self) -> Result<Bbo, AuthError> {
        #[derive(Deserialize)]
        struct Book {
            #[serde(default)]
            b: Vec<[String; 2]>,
            #[serde(default)]
            a: Vec<[String; 2]>,
            #[serde(default)]
            ts: Option<i64>,
        }
        let q = format!(
            "category={}&symbol={}&limit=1",
            self.cfg.category, self.cfg.symbol
        );
        let r = self
            .call("bbo", "GET", "/v5/market/orderbook", &q, "", false)
            .await?;
        let env = parse_envelope("bbo", &r.body)?;
        env.require_ok("bbo")?;
        let book: Book = env.result("bbo")?;
        let px = |l: Option<&[String; 2]>, f| l.map(|l| parse_e8("bbo", f, &l[0])).transpose();
        Ok(Bbo {
            bid_e8: px(book.b.first(), "b[0]")?,
            ask_e8: px(book.a.first(), "a[0]")?,
            exchange_ts_ns: book.ts.map(|t| ms_to_ns("bbo", "ts", t)).transpose()?,
            recv_mono_ns: r.first_byte_mono_ns,
        })
    }

    async fn account(&mut self) -> Result<AccountSnapshot, AuthError> {
        #[derive(Deserialize)]
        struct Fee {
            #[serde(rename = "makerFeeRate")]
            maker: String,
            #[serde(rename = "takerFeeRate")]
            taker: String,
        }
        #[derive(Deserialize)]
        struct Fees {
            list: Vec<Fee>,
        }
        let q = format!("category={}&symbol={}", self.cfg.category, self.cfg.symbol);
        let r = self
            .call("account_fee", "GET", "/v5/account/fee-rate", &q, "", true)
            .await?;
        let env = parse_envelope("account_fee", &r.body)?;
        env.require_ok("account_fee")?;
        let fees: Fees = env.result("account_fee")?;
        let fee = fees.list.into_iter().next().ok_or_else(|| {
            AuthError::new(
                "account_fee",
                AuthErrorKind::Parse,
                "fee-rate list is empty",
            )
        })?;
        let quotas: Vec<QuotaReading> = quota_from_headers(&r.rate_limits()).into_iter().collect();
        let mut notes = Vec::new();
        let mut tier = None;
        match self
            .call("account_key", "GET", "/v5/user/query-api", "", "", true)
            .await
        {
            Ok(k) => {
                #[derive(Deserialize)]
                struct Key {
                    #[serde(rename = "vipLevel", default)]
                    vip: Option<String>,
                    #[serde(rename = "mktMakerLevel", default)]
                    mm: Option<serde_json::Value>,
                }
                match parse_envelope("account_key", &k.body).and_then(|e| {
                    e.require_ok("account_key")?;
                    e.result::<Key>("account_key")
                }) {
                    Ok(key) => {
                        tier = Some(format!(
                            "vip={} mm={}",
                            key.vip.unwrap_or_default(),
                            key.mm.map(|v| v.to_string()).unwrap_or_default()
                        ))
                    }
                    Err(e) => notes.push(format!("/v5/user/query-api: {e}")),
                }
            }
            Err(e) => notes.push(format!("/v5/user/query-api: {e}")),
        }
        Ok(AccountSnapshot {
            maker_fee_rate_e8: parse_e8("account_fee", "makerFeeRate", &fee.maker)?,
            taker_fee_rate_e8: parse_e8("account_fee", "takerFeeRate", &fee.taker)?,
            tier,
            quotas,
            notes,
        })
    }

    async fn quota(&mut self) -> Result<QuotaReading, AuthError> {
        Err(AuthError::new(
            "quota",
            AuthErrorKind::Unsupported,
            "Bybit reports quota in response headers",
        ))
    }

    async fn open_orders(&mut self) -> Result<Vec<OpenOrder>, AuthError> {
        let q = format!(
            "category={}&symbol={}&openOnly=0&limit={OPEN_ORDERS_PAGE}",
            self.cfg.category, self.cfg.symbol
        );
        let r = self
            .call("open_orders", "GET", "/v5/order/realtime", &q, "", true)
            .await?;
        open_orders_page(&r.body)
    }

    async fn place(
        &mut self,
        via: Via,
        orders: &[OrderSpec],
    ) -> Result<Timed<Vec<PlaceOutcome>>, AuthError> {
        let args: Vec<_> = orders.iter().map(|o| self.order_args(o)).collect();
        match (via, orders.len()) {
            (_, 0) => Err(AuthError::new("place", AuthErrorKind::Config, "no orders")),
            (Via::Rest, 1) => {
                let r = self
                    .post("place", "/v5/order/create", args[0].clone())
                    .await?;
                let env = parse_envelope("place", &r.body)?;
                let out = Self::place_single(&env, &orders[0], "place")?;
                Ok(self.timed(&r, vec![out]))
            }
            (Via::Rest, _) => {
                let body = serde_json::json!({"category": self.cfg.category, "request": args});
                let r = self
                    .post("place_batch", "/v5/order/create-batch", body)
                    .await?;
                let env = parse_envelope("place_batch", &r.body)?;
                let out = Self::place_batch(&env, orders, "place_batch")?;
                Ok(self.timed(&r, out))
            }
            (Via::Ws, 1) => {
                let reply = self
                    .ws_call("ws_place", "order.create", args[0].clone())
                    .await?;
                let env = parse_envelope("ws_place", &reply.text)?;
                let out = Self::place_single(&env, &orders[0], "ws_place")?;
                Ok(Self::ws_timed(&reply, vec![out]))
            }
            (Via::Ws, _) => {
                let body = serde_json::json!({"category": self.cfg.category, "request": args});
                let reply = self
                    .ws_call("ws_place_batch", "order.create-batch", body)
                    .await?;
                let env = parse_envelope("ws_place_batch", &reply.text)?;
                let out = Self::place_batch(&env, orders, "ws_place_batch")?;
                Ok(Self::ws_timed(&reply, out))
            }
        }
    }

    async fn cancel(
        &mut self,
        via: Via,
        orders: &[OrderRef],
    ) -> Result<Timed<Vec<CancelOutcome>>, AuthError> {
        let ids: Vec<String> = orders.iter().map(|o| o.exchange_id.clone()).collect();
        let one = |id: &str| serde_json::json!({"category": self.cfg.category, "symbol": self.cfg.symbol, "orderId": id});
        let many = serde_json::json!({
            "category": self.cfg.category,
            "request": ids.iter().map(|id| serde_json::json!({"symbol": self.cfg.symbol, "orderId": id})).collect::<Vec<_>>(),
        });
        match (via, ids.len()) {
            (_, 0) => Err(AuthError::new("cancel", AuthErrorKind::Config, "no orders")),
            (Via::Rest, 1) => {
                let body = one(&ids[0]);
                let r = self.post("cancel", "/v5/order/cancel", body).await?;
                let env = parse_envelope("cancel", &r.body)?;
                let out = Self::cancel_single(&env, &ids[0], "cancel")?;
                Ok(self.timed(&r, vec![out]))
            }
            (Via::Rest, _) => {
                let r = self
                    .post("cancel_batch", "/v5/order/cancel-batch", many)
                    .await?;
                let env = parse_envelope("cancel_batch", &r.body)?;
                let out = Self::cancel_batch(&env, &ids, "cancel_batch")?;
                Ok(self.timed(&r, out))
            }
            (Via::Ws, 1) => {
                let body = one(&ids[0]);
                let reply = self.ws_call("ws_cancel", "order.cancel", body).await?;
                let env = parse_envelope("ws_cancel", &reply.text)?;
                let out = Self::cancel_single(&env, &ids[0], "ws_cancel")?;
                Ok(Self::ws_timed(&reply, vec![out]))
            }
            (Via::Ws, _) => {
                let reply = self
                    .ws_call("ws_cancel_batch", "order.cancel-batch", many)
                    .await?;
                let env = parse_envelope("ws_cancel_batch", &reply.text)?;
                let out = Self::cancel_batch(&env, &ids, "ws_cancel_batch")?;
                Ok(Self::ws_timed(&reply, out))
            }
        }
    }

    async fn amend(
        &mut self,
        via: Via,
        order: &OrderRef,
        to: AmendTo,
    ) -> Result<Timed<AmendOutcome>, AuthError> {
        let body = serde_json::json!({
            "category": self.cfg.category,
            "symbol": self.cfg.symbol,
            "orderId": order.exchange_id,
            "price": format_e8(to.price_e8),
            "qty": format_e8(to.qty_e8),
        });
        let (timed, text) = match via {
            Via::Rest => {
                let r = self.post("amend", "/v5/order/amend", body).await?;
                let env = parse_envelope("amend", &r.body)?;
                env.require_ok("amend")?;
                (self.timed(&r, ()), r.body.clone())
            }
            Via::Ws => {
                let reply = self.ws_call("ws_amend", "order.amend", body).await?;
                parse_envelope("ws_amend", &reply.text)?.require_ok("ws_amend")?;
                (Self::ws_timed(&reply, ()), reply.text.clone())
            }
        };
        let env = parse_envelope("amend", &text)?;
        let ids: OrderIds = env.result("amend")?;
        Ok(Timed {
            sent_mono_ns: timed.sent_mono_ns,
            ack_mono_ns: timed.ack_mono_ns,
            server: timed.server,
            quota: timed.quota,
            value: AmendOutcome {
                exchange_id_after: ids.order_id,
            },
        })
    }

    async fn cancel_all(&mut self) -> Result<Timed<Vec<CancelOutcome>>, AuthError> {
        let body = serde_json::json!({"category": self.cfg.category, "symbol": self.cfg.symbol});
        let r = self
            .post("cancel_all", "/v5/order/cancel-all", body)
            .await?;
        let env = parse_envelope("cancel_all", &r.body)?;
        env.require_ok("cancel_all")?;
        let list: IdList = env.result("cancel_all")?;
        let out = list
            .list
            .into_iter()
            .map(|o| CancelOutcome::Canceled {
                exchange_id: o.order_id,
            })
            .collect();
        Ok(self.timed(&r, out))
    }

    fn reset_connections(&mut self) {
        self.rest.reset();
        self.ws = None;
    }
}

/// One `/v5/order/realtime` page of the probe symbol's open orders. A full page fails closed:
/// orders may follow it unseen. (A shorter page is complete; Bybit returns a `nextPageCursor`
/// on the last page too, so the cursor alone does not mean more orders.)
fn open_orders_page(body: &str) -> Result<Vec<OpenOrder>, AuthError> {
    #[derive(Deserialize)]
    struct O {
        #[serde(rename = "orderId")]
        order_id: String,
        #[serde(rename = "orderLinkId", default)]
        link: String,
        #[serde(default)]
        side: String,
        #[serde(default)]
        price: String,
        #[serde(rename = "orderStatus", default)]
        status: String,
        #[serde(rename = "createdTime", default)]
        created: Option<String>,
    }
    #[derive(Deserialize)]
    struct List {
        list: Vec<O>,
    }
    let env = parse_envelope("open_orders", body)?;
    env.require_ok("open_orders")?;
    let list: List = env.result("open_orders")?;
    if list.list.len() >= OPEN_ORDERS_PAGE {
        return Err(AuthError::new(
            "open_orders",
            AuthErrorKind::Parse,
            format!(
                "{} open orders fill a {OPEN_ORDERS_PAGE}-order page; more may follow unseen",
                list.list.len()
            ),
        ));
    }
    list.list
        .into_iter()
        .filter(|o| {
            !matches!(
                o.status.as_str(),
                "Cancelled" | "Filled" | "Rejected" | "Deactivated"
            )
        })
        .map(|o| {
            Ok(OpenOrder {
                exchange_id: o.order_id,
                client_id: (!o.link.is_empty()).then_some(o.link),
                side: match o.side.as_str() {
                    "Buy" => Some(Side::Bid),
                    "Sell" => Some(Side::Ask),
                    _ => None,
                },
                price_e8: if o.price.is_empty() {
                    None
                } else {
                    Some(parse_e8("open_orders", "price", &o.price)?)
                },
                create_ts_ns: o
                    .created
                    .as_deref()
                    .map(|t| ms_text_to_ns("open_orders", "createdTime", t))
                    .transpose()?,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn realtime_page(n: usize) -> String {
        let list: Vec<_> = (0..n)
            .map(|i| {
                serde_json::json!({"orderId": format!("o{i}"), "orderLinkId": format!("mmp-{i}"),
                    "side": "Sell", "price": "0.12", "orderStatus": "New", "createdTime": "1700000000000"})
            })
            .collect();
        // Bybit sends a cursor on the last page too.
        serde_json::json!({"retCode": 0, "retMsg": "OK",
            "result": {"list": list, "nextPageCursor": "page_args%3Do0%26", "category": "linear"}})
        .to_string()
    }

    #[test]
    fn a_full_open_orders_page_fails_closed_and_a_shorter_one_is_complete() {
        let short = open_orders_page(&realtime_page(OPEN_ORDERS_PAGE - 1)).unwrap();
        assert_eq!(short.len(), OPEN_ORDERS_PAGE - 1);
        assert_eq!(short[0].client_id.as_deref(), Some("mmp-0"));
        let full = open_orders_page(&realtime_page(OPEN_ORDERS_PAGE)).unwrap_err();
        assert_eq!(full.kind, AuthErrorKind::Parse, "{full}");
    }

    #[test]
    fn signature_matches_the_documented_example_shape() {
        // HMAC-SHA256 hex, 64 lowercase chars, deterministic over ts + key + recv + payload.
        let a = bybit_sign("secret", "1700000000000key5000category=linear");
        assert_eq!(a.len(), 64);
        assert_eq!(
            a,
            bybit_sign("secret", "1700000000000key5000category=linear")
        );
        assert_ne!(
            a,
            bybit_sign("secret", "1700000000001key5000category=linear")
        );
    }

    #[test]
    fn batch_replies_align_results_with_ext_codes() {
        let orders: Vec<OrderSpec> = (0..2)
            .map(|i| OrderSpec {
                client_id: format!("c{i}"),
                side: Side::Bid,
                price_e8: 1,
                qty_e8: 1,
            })
            .collect();
        let body = r#"{"retCode":0,"retMsg":"OK","result":{"list":[
            {"orderId":"1","orderLinkId":"c0","createAt":"1700000000001"},
            {"orderId":"","orderLinkId":"c1","createAt":""}]},
            "retExtInfo":{"list":[{"code":0,"msg":"OK"},{"code":110094,"msg":"below min notional"}]},"time":1700000000002}"#;
        let env = parse_envelope("t", body).unwrap();
        let out = BybitAuthVenue::place_batch(&env, &orders, "t").unwrap();
        assert_eq!(
            out[0],
            PlaceOutcome::Resting {
                client_id: "c0".into(),
                exchange_id: "1".into(),
                exchange_ts_ns: Some(1_700_000_000_001_000_000)
            }
        );
        assert!(
            matches!(&out[1], PlaceOutcome::Rejected { reason, .. } if reason.contains("110094"))
        );
        // A truncated retExtInfo fails loudly instead of guessing.
        let short = body.replace(r#",{"code":110094,"msg":"below min notional"}"#, "");
        assert!(
            BybitAuthVenue::place_batch(&parse_envelope("t", &short).unwrap(), &orders, "t")
                .is_err()
        );
    }

    #[test]
    fn ret_codes_classify_throttle_auth_and_rejection() {
        assert_eq!(ret_code_kind(0), None);
        assert_eq!(ret_code_kind(10006), Some(AuthErrorKind::Throttled));
        assert_eq!(ret_code_kind(10003), Some(AuthErrorKind::Config));
        assert_eq!(ret_code_kind(110007), Some(AuthErrorKind::Rejected));
        let env = parse_envelope("t", r#"{"retCode":110001,"retMsg":"order not exists"}"#).unwrap();
        assert!(matches!(
            BybitAuthVenue::cancel_single(&env, "9", "t").unwrap(),
            CancelOutcome::NotOpen { .. }
        ));
    }
}
