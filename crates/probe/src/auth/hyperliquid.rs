//! Hyperliquid perps driver for the auth probe (`/exchange` over REST and WS `post`).
//!
//! Actions are signed with `mm_defi_evm`'s phantom-agent EIP-712 signer (the same codec the
//! DeFi executor uses), so there is no second msgpack encoder here. That codec has no `modify` /
//! `batchModify` action, so native amend is reported as unsupported and only cancel + replace is
//! measured. Every order is `Alo` (add-liquidity-only). Acks carry no timestamps; creation times
//! come from `frontendOpenOrders`. Quota is the address-based `userRateLimit` counter, where a
//! batch of `n` orders is documented to count `n`.
//!
//! Open orders and fees are always read for the trading account (`HL_ACCOUNT_ADDRESS`), never
//! the API agent that signs.

use std::net::SocketAddr;
use std::str::FromStr;

use alloy_primitives::Address;
use async_trait::async_trait;
use mm_core::{Side, VenueId};
use mm_defi_evm::LocalEvmSigner;
use mm_defi_evm::protocols::hyperliquid::{
    HlCancelWire, HlExchangeAction, HlOrderWire, OrderGrouping, TimeInForce, sign_l1_action,
};
use serde::Deserialize;

use super::secrets::{Redactor, required_env};
use super::session::{
    RestReply, RestSession, SessionCtx, WsReply, WsSession, resolve_addr, snippet,
};
use super::{
    AccountSnapshot, AmendOutcome, AmendTo, AuthError, AuthErrorKind, AuthVenue, Bbo,
    CancelOutcome, Capabilities, Instrument, OpenOrder, OrderRef, OrderSpec, PlaceOutcome,
    PriceRule, QuotaReading, QuotaSource, ServerStamps, Timed, Via, ms_to_ns, parse_e8,
};
use crate::endpoints::ProbeContext;

/// `api-ui` wins 70% of WS races against `api` from Tokyo (`M-016`).
pub const HL_AUTH_REST_BASE: &str = "https://api-ui.hyperliquid.xyz";
pub const HL_AUTH_WS_URL: &str = "wss://api-ui.hyperliquid.xyz/ws";
/// The API wallet ("agent") private key, under the name `scripts/secrets/mmkeys.py` writes to
/// `.env.local` and AWS Secrets Manager (and so to `/etc/mm/trading.env`).
pub const HL_API_WALLET_KEY_ENV: &str = "HL_API_WALLET_PRIVATE_KEY";
pub const HL_ACCOUNT_ENV: &str = "HL_ACCOUNT_ADDRESS";
/// IP weight is `1 + floor(n / 40)`; the probe never needs more than 10 per action.
const HL_BATCH_MAX: usize = 10;
/// Minimum order value on Hyperliquid perps (USDC).
const HL_MIN_NOTIONAL_E8: i64 = 10 * 100_000_000;
/// A signed action the venue receives later than this is rejected rather than executed late.
const HL_EXPIRES_AFTER_MS: u64 = 10_000;
/// `cloid` prefix: ASCII `mmp\0`.
const CLOID_TAG: u32 = 0x6d6d_7000;

#[derive(Debug, Clone)]
pub struct HlAuthConfig {
    pub rest_base: String,
    pub ws_url: String,
    /// Perp coin, e.g. `DOGE`.
    pub coin: String,
    pub mainnet: bool,
}

impl HlAuthConfig {
    pub fn for_symbol(symbol: &str) -> Result<Self, AuthError> {
        let (base, quote) = super::gate::split_symbol(symbol)?;
        if !matches!(quote.as_str(), "USDC" | "USD" | "USDT") {
            return Err(AuthError::new(
                "symbol",
                AuthErrorKind::Config,
                format!("Hyperliquid perps settle in USDC; got quote {quote}"),
            ));
        }
        Ok(Self {
            rest_base: HL_AUTH_REST_BASE.into(),
            ws_url: HL_AUTH_WS_URL.into(),
            coin: base,
            mainnet: true,
        })
    }
}

/// Agent signer + trading account, read from the environment.
pub struct HlCredentials {
    signer: LocalEvmSigner,
    account: Address,
    redactor: Redactor,
}

impl HlCredentials {
    pub fn from_env() -> Result<Self, AuthError> {
        let key = required_env(HL_API_WALLET_KEY_ENV)?;
        let account = required_env(HL_ACCOUNT_ENV)?;
        Self::new(&key, &account)
    }

    pub fn new(agent_key_hex: &str, account: &str) -> Result<Self, AuthError> {
        let signer = LocalEvmSigner::from_hex_key(agent_key_hex, None).map_err(|e| {
            AuthError::new(
                "credentials",
                AuthErrorKind::Config,
                format!("{HL_API_WALLET_KEY_ENV}: {e}"),
            )
        })?;
        let account = Address::from_str(account.trim()).map_err(|e| {
            AuthError::new(
                "credentials",
                AuthErrorKind::Config,
                format!("{HL_ACCOUNT_ENV}: {e}"),
            )
        })?;
        let mut redactor = Redactor::new();
        redactor.register(agent_key_hex);
        Ok(Self {
            signer,
            account,
            redactor,
        })
    }
}

pub struct HlAuthVenue {
    cfg: HlAuthConfig,
    creds: HlCredentials,
    ctx: SessionCtx,
    rest: RestSession,
    ws_addr: SocketAddr,
    ws: Option<WsSession>,
    ws_seq: u64,
    last_nonce: u64,
    asset: Option<(u32, u8)>,
}

#[derive(Debug, Deserialize)]
struct ExchangeReply {
    status: String,
    #[serde(default)]
    response: serde_json::Value,
}

#[derive(Debug, Deserialize)]
struct Resting {
    oid: u64,
}

#[derive(Debug, Deserialize)]
struct FilledInfo {
    oid: u64,
    #[serde(rename = "totalSz", default)]
    total_sz: String,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum OrderStatus {
    Resting { resting: Resting },
    Filled { filled: FilledInfo },
    Error { error: String },
    Other(serde_json::Value),
}

#[derive(Debug, Deserialize)]
struct Asset {
    name: String,
    #[serde(rename = "szDecimals")]
    sz_decimals: u8,
    #[serde(rename = "isDelisted", default)]
    delisted: bool,
}

#[derive(Debug, Deserialize)]
struct Meta {
    universe: Vec<Asset>,
}

/// The perp named `coin` in `meta`'s universe, ignoring case: the probe symbol's base is
/// upper-cased (`KPEPE`) while some coins are not (`kPEPE`). Two coins differing only in case
/// are refused rather than guessed between.
fn find_asset<'a>(universe: &'a [Asset], coin: &str) -> Result<(usize, &'a Asset), AuthError> {
    let mut found = universe
        .iter()
        .enumerate()
        .filter(|(_, a)| a.name.eq_ignore_ascii_case(coin));
    match (found.next(), found.next()) {
        (Some(one), None) => Ok(one),
        (None, _) => Err(AuthError::new(
            "instrument",
            AuthErrorKind::Config,
            format!("unknown coin {coin}"),
        )),
        (Some((_, a)), Some((_, b))) => Err(AuthError::new(
            "instrument",
            AuthErrorKind::Config,
            format!("coin {coin} is ambiguous: {} and {}", a.name, b.name),
        )),
    }
}

/// Hyperliquid's address-based request quota is exhausted (`Too many cumulative requests sent
/// ...`). It comes back inside an HTTP 200 `err` reply, a WS `post` error or an order status,
/// not as a 429, and must halt the probe like any throttle.
fn quota_exhausted(op: &'static str, text: &str) -> Option<AuthError> {
    text.to_ascii_lowercase()
        .contains("too many cumulative requests")
        .then(|| AuthError::new(op, AuthErrorKind::Throttled, text.to_string()))
}

fn parse_json<T: for<'de> Deserialize<'de>>(op: &'static str, text: &str) -> Result<T, AuthError> {
    serde_json::from_str(text)
        .map_err(|e| AuthError::new(op, AuthErrorKind::Parse, format!("{e}: {}", snippet(text))))
}

/// `statuses` of an `ok` exchange reply, or the whole-request error text of an `err` reply
/// (an exhausted address quota is a `Throttled` error instead).
fn statuses(
    op: &'static str,
    reply: &ExchangeReply,
) -> Result<Result<Vec<serde_json::Value>, String>, AuthError> {
    if reply.status != "ok" {
        let text = reply
            .response
            .as_str()
            .map(str::to_string)
            .unwrap_or_else(|| reply.response.to_string());
        if let Some(throttled) = quota_exhausted(op, &text) {
            return Err(throttled);
        }
        return Ok(Err(text));
    }
    reply.response["data"]["statuses"]
        .as_array()
        .cloned()
        .map(Ok)
        .ok_or_else(|| {
            AuthError::new(
                op,
                AuthErrorKind::Parse,
                format!("no data.statuses in {}", reply.response),
            )
        })
}

pub fn cloid_for(run_tag: u32, seq: u32) -> String {
    format!("0x{CLOID_TAG:08x}{run_tag:08x}{:016x}", seq as u64)
}

fn cloid_bytes(op: &'static str, cloid: &str) -> Result<[u8; 16], AuthError> {
    let raw = hex::decode(cloid.trim_start_matches("0x"))
        .map_err(|e| AuthError::new(op, AuthErrorKind::Config, format!("cloid {cloid}: {e}")))?;
    raw.try_into().map_err(|_| {
        AuthError::new(
            op,
            AuthErrorKind::Config,
            format!("cloid {cloid} is not 16 bytes"),
        )
    })
}

fn place_outcomes(
    op: &'static str,
    reply: &ExchangeReply,
    orders: &[OrderSpec],
) -> Result<Vec<PlaceOutcome>, AuthError> {
    let list = match statuses(op, reply)? {
        Err(text) => {
            return Ok(orders
                .iter()
                .map(|o| PlaceOutcome::Rejected {
                    client_id: o.client_id.clone(),
                    reason: text.clone(),
                })
                .collect());
        }
        Ok(l) => l,
    };
    if list.len() != orders.len() {
        return Err(AuthError::new(
            op,
            AuthErrorKind::Parse,
            format!("{} statuses for {} orders", list.len(), orders.len()),
        ));
    }
    list.into_iter()
        .zip(orders)
        .map(|(v, o)| {
            let s: OrderStatus = serde_json::from_value(v.clone())
                .map_err(|e| AuthError::new(op, AuthErrorKind::Parse, format!("{e}: {v}")))?;
            Ok(match s {
                OrderStatus::Resting { resting } => PlaceOutcome::Resting {
                    client_id: o.client_id.clone(),
                    exchange_id: resting.oid.to_string(),
                    exchange_ts_ns: None,
                },
                OrderStatus::Filled { filled } => PlaceOutcome::Filled {
                    client_id: o.client_id.clone(),
                    exchange_id: filled.oid.to_string(),
                    detail: format!("filled {}", filled.total_sz),
                },
                OrderStatus::Error { error } => {
                    if let Some(throttled) = quota_exhausted(op, &error) {
                        return Err(throttled);
                    }
                    PlaceOutcome::Rejected {
                        client_id: o.client_id.clone(),
                        reason: error,
                    }
                }
                OrderStatus::Other(v) => PlaceOutcome::Rejected {
                    client_id: o.client_id.clone(),
                    reason: format!("unexpected status {v}"),
                },
            })
        })
        .collect()
}

fn cancel_outcomes(
    op: &'static str,
    reply: &ExchangeReply,
    ids: &[String],
) -> Result<Vec<CancelOutcome>, AuthError> {
    let list = match statuses(op, reply)? {
        Err(text) => {
            return Ok(ids
                .iter()
                .map(|id| CancelOutcome::Failed {
                    exchange_id: id.clone(),
                    reason: text.clone(),
                })
                .collect());
        }
        Ok(l) => l,
    };
    if list.len() != ids.len() {
        return Err(AuthError::new(
            op,
            AuthErrorKind::Parse,
            format!("{} statuses for {} cancels", list.len(), ids.len()),
        ));
    }
    let mut out = Vec::with_capacity(list.len());
    for (v, id) in list.into_iter().zip(ids) {
        let outcome = match (&v, v["error"].as_str()) {
            (serde_json::Value::String(s), _) if s == "success" => CancelOutcome::Canceled {
                exchange_id: id.clone(),
            },
            (_, Some(e)) if e.contains("never placed") || e.contains("already canceled") => {
                CancelOutcome::NotOpen {
                    exchange_id: id.clone(),
                    reason: e.to_string(),
                }
            }
            (_, Some(e)) => {
                if let Some(throttled) = quota_exhausted(op, e) {
                    return Err(throttled);
                }
                CancelOutcome::Failed {
                    exchange_id: id.clone(),
                    reason: e.to_string(),
                }
            }
            _ => CancelOutcome::Failed {
                exchange_id: id.clone(),
                reason: format!("unexpected status {v}"),
            },
        };
        out.push(outcome);
    }
    Ok(out)
}

impl HlAuthVenue {
    pub async fn new(
        probe: &ProbeContext,
        cfg: HlAuthConfig,
        creds: HlCredentials,
    ) -> Result<Self, AuthError> {
        let ctx = SessionCtx::from_probe(probe, creds.redactor.clone());
        let rest_addr = resolve_addr(probe, &cfg.rest_base, "resolve_rest").await?;
        let ws_addr = resolve_addr(probe, &cfg.ws_url, "resolve_ws").await?;
        let rest = RestSession::new(&cfg.rest_base, rest_addr, ctx.clone())?;
        Ok(Self {
            cfg,
            creds,
            ctx,
            rest,
            ws_addr,
            ws: None,
            ws_seq: 0,
            last_nonce: 0,
            asset: None,
        })
    }

    fn asset(&self, op: &'static str) -> Result<(u32, u8), AuthError> {
        self.asset
            .ok_or_else(|| AuthError::new(op, AuthErrorKind::Config, "instrument not read yet"))
    }

    async fn info(
        &mut self,
        op: &'static str,
        body: serde_json::Value,
    ) -> Result<RestReply, AuthError> {
        let r = self
            .rest
            .send(
                op,
                "POST",
                "/info",
                &[("Content-Type", "application/json")],
                body.to_string().as_bytes(),
            )
            .await?;
        r.require_success(op)?;
        Ok(r)
    }

    /// Strictly increasing millisecond nonce.
    fn nonce(&mut self) -> u64 {
        let now = (self.ctx.clock.now_pair().1 / 1_000_000).max(0) as u64;
        self.last_nonce = now.max(self.last_nonce + 1);
        self.last_nonce
    }

    fn signed(&mut self, op: &'static str, action: HlExchangeAction) -> Result<String, AuthError> {
        let nonce = self.nonce();
        let signed = sign_l1_action(
            &self.creds.signer,
            &action,
            None,
            nonce,
            Some(nonce + HL_EXPIRES_AFTER_MS),
            self.cfg.mainnet,
        )
        .map_err(|e| AuthError::new(op, AuthErrorKind::Config, format!("sign: {e}")))?;
        serde_json::to_string(&signed.request)
            .map_err(|e| AuthError::new(op, AuthErrorKind::Config, e.to_string()))
    }

    /// Sends a signed action over REST or WS `post` and returns `(reply, sent, acked)`.
    async fn exchange(
        &mut self,
        op: &'static str,
        via: Via,
        action: HlExchangeAction,
    ) -> Result<(ExchangeReply, u64, u64), AuthError> {
        let payload = self.signed(op, action)?;
        match via {
            Via::Rest => {
                let r = self
                    .rest
                    .send(
                        op,
                        "POST",
                        "/exchange",
                        &[("Content-Type", "application/json")],
                        payload.as_bytes(),
                    )
                    .await?;
                r.require_success(op)?;
                let reply: ExchangeReply = parse_json(op, &r.body)?;
                Ok((reply, r.sent_mono_ns, r.first_byte_mono_ns))
            }
            Via::Ws => {
                let reply = self.ws_post(op, &payload).await?;
                let v: serde_json::Value = parse_json(op, &reply.text)?;
                let resp = &v["data"]["response"];
                if resp["type"] == "error" {
                    let text = resp["payload"].to_string();
                    return Err(quota_exhausted(op, &text)
                        .unwrap_or_else(|| AuthError::new(op, AuthErrorKind::Rejected, text)));
                }
                let payload = resp["payload"].clone();
                let reply_body: ExchangeReply =
                    serde_json::from_value(payload.clone()).map_err(|e| {
                        AuthError::new(op, AuthErrorKind::Parse, format!("{e}: {payload}"))
                    })?;
                Ok((reply_body, reply.sent_mono_ns, reply.recv_mono_ns))
            }
        }
    }

    async fn ws_post(&mut self, op: &'static str, payload: &str) -> Result<WsReply, AuthError> {
        if self.ws.as_ref().is_some_and(WsSession::is_idle) {
            self.ws = None;
        }
        if self.ws.is_none() {
            self.ws =
                Some(WsSession::connect(&self.cfg.ws_url, self.ws_addr, self.ctx.clone()).await?);
        }
        self.ws_seq += 1;
        let id = self.ws_seq;
        let req = format!(
            r#"{{"method":"post","id":{id},"request":{{"type":"action","payload":{payload}}}}}"#
        );
        let ws = self.ws.as_mut().expect("connected above");
        let res = ws
            .request(op, req, |t| {
                serde_json::from_str::<serde_json::Value>(t)
                    .is_ok_and(|v| v["channel"] == "post" && v["data"]["id"] == id)
            })
            .await;
        if res.is_err() {
            self.ws = None;
        }
        res
    }

    fn timed<T>(sent: u64, ack: u64, value: T) -> Timed<T> {
        Timed {
            sent_mono_ns: sent,
            ack_mono_ns: ack,
            server: ServerStamps::default(),
            quota: None,
            value,
        }
    }
}

#[async_trait]
impl AuthVenue for HlAuthVenue {
    fn venue(&self) -> VenueId {
        VenueId::Hyperliquid
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities {
            rest_batch_max: HL_BATCH_MAX,
            ws_order_entry: true,
            ws_batch_max: HL_BATCH_MAX,
            native_amend_rest: false,
            native_amend_ws: false,
            amend_unsupported_reason: Some(
                "mm-defi-evm's Hyperliquid codec has no modify/batchModify action; only cancel + replace is measured",
            ),
            exchange_ts_unit_ns: 1_000_000,
            ts_from_open_orders: true,
            quota_source: QuotaSource::AccountQuery,
        }
    }

    fn endpoint(&self) -> (String, Option<SocketAddr>) {
        (self.cfg.rest_base.clone(), Some(self.rest.addr()))
    }

    fn client_id(&self, run_tag: u32, seq: u32) -> String {
        cloid_for(run_tag, seq)
    }

    async fn instrument(&mut self) -> Result<Instrument, AuthError> {
        let r = self
            .info("instrument", serde_json::json!({"type": "meta"}))
            .await?;
        let meta: Meta = parse_json("instrument", &r.body)?;
        let (idx, a) = find_asset(&meta.universe, &self.cfg.coin)?;
        // Every later read (l2Book, open orders) names the coin exactly as the venue does.
        self.cfg.coin = a.name.clone();
        if a.delisted {
            return Err(AuthError::new(
                "instrument",
                AuthErrorKind::Config,
                format!("{} is delisted", a.name),
            ));
        }
        if a.sz_decimals > 8 {
            return Err(AuthError::new(
                "instrument",
                AuthErrorKind::Parse,
                format!("szDecimals {}", a.sz_decimals),
            ));
        }
        self.asset = Some((idx as u32, a.sz_decimals));
        let step = 10i64.pow(8 - a.sz_decimals as u32);
        Ok(Instrument {
            symbol: a.name.clone(),
            price_rule: PriceRule::HyperliquidPerp {
                sz_decimals: a.sz_decimals,
            },
            min_qty_e8: step,
            qty_step_e8: step,
            base_per_unit_e8: 100_000_000,
            min_notional_e8: Some(HL_MIN_NOTIONAL_E8),
        })
    }

    async fn bbo(&mut self) -> Result<Bbo, AuthError> {
        #[derive(Deserialize)]
        struct Level {
            px: String,
        }
        #[derive(Deserialize)]
        struct Book {
            #[serde(default)]
            time: Option<i64>,
            levels: Vec<Vec<Level>>,
        }
        let r = self
            .info(
                "bbo",
                serde_json::json!({"type": "l2Book", "coin": self.cfg.coin}),
            )
            .await?;
        let b: Book = parse_json("bbo", &r.body)?;
        let side = |i: usize, f| {
            b.levels
                .get(i)
                .and_then(|l| l.first())
                .map(|l| parse_e8("bbo", f, &l.px))
                .transpose()
        };
        Ok(Bbo {
            bid_e8: side(0, "levels[0][0].px")?,
            ask_e8: side(1, "levels[1][0].px")?,
            exchange_ts_ns: b.time.map(|t| ms_to_ns("bbo", "time", t)).transpose()?,
            recv_mono_ns: r.first_byte_mono_ns,
        })
    }

    async fn account(&mut self) -> Result<AccountSnapshot, AuthError> {
        #[derive(Deserialize)]
        struct Fees {
            #[serde(rename = "userAddRate")]
            add: String,
            #[serde(rename = "userCrossRate")]
            cross: String,
            #[serde(rename = "activeReferralDiscount", default)]
            referral: Option<String>,
        }
        let user = format!("{:#x}", self.creds.account);
        let r = self
            .info(
                "account_fee",
                serde_json::json!({"type": "userFees", "user": user}),
            )
            .await?;
        let fees: Fees = parse_json("account_fee", &r.body)?;
        let mut notes = Vec::new();
        let quotas = match self.quota().await {
            Ok(q) => vec![q],
            Err(e) => {
                notes.push(format!("userRateLimit: {e}"));
                Vec::new()
            }
        };
        Ok(AccountSnapshot {
            maker_fee_rate_e8: parse_e8("account_fee", "userAddRate", &fees.add)?,
            taker_fee_rate_e8: parse_e8("account_fee", "userCrossRate", &fees.cross)?,
            tier: fees.referral.map(|d| format!("referral discount {d}")),
            quotas,
            notes,
        })
    }

    async fn quota(&mut self) -> Result<QuotaReading, AuthError> {
        #[derive(Deserialize)]
        struct Rl {
            #[serde(rename = "nRequestsUsed")]
            used: i64,
            #[serde(rename = "nRequestsCap")]
            cap: i64,
        }
        let user = format!("{:#x}", self.creds.account);
        let r = self
            .info(
                "quota",
                serde_json::json!({"type": "userRateLimit", "user": user}),
            )
            .await?;
        let rl: Rl = parse_json("quota", &r.body)?;
        Ok(QuotaReading {
            bucket: "userRateLimit".into(),
            remaining: Some(rl.cap - rl.used),
            used: Some(rl.used),
            limit: Some(rl.cap),
            reset: None,
        })
    }

    async fn open_orders(&mut self) -> Result<Vec<OpenOrder>, AuthError> {
        #[derive(Deserialize)]
        struct O {
            coin: String,
            oid: u64,
            #[serde(rename = "limitPx")]
            limit_px: String,
            side: String,
            timestamp: i64,
            #[serde(default)]
            cloid: Option<String>,
        }
        let user = format!("{:#x}", self.creds.account);
        let r = self
            .info(
                "open_orders",
                serde_json::json!({"type": "frontendOpenOrders", "user": user}),
            )
            .await?;
        let list: Vec<O> = parse_json("open_orders", &r.body)?;
        list.into_iter()
            .filter(|o| o.coin == self.cfg.coin)
            .map(|o| {
                Ok(OpenOrder {
                    exchange_id: o.oid.to_string(),
                    client_id: o.cloid,
                    side: match o.side.as_str() {
                        "B" => Some(Side::Bid),
                        "A" => Some(Side::Ask),
                        _ => None,
                    },
                    price_e8: Some(parse_e8("open_orders", "limitPx", &o.limit_px)?),
                    create_ts_ns: Some(ms_to_ns("open_orders", "timestamp", o.timestamp)?),
                })
            })
            .collect()
    }

    async fn place(
        &mut self,
        via: Via,
        orders: &[OrderSpec],
    ) -> Result<Timed<Vec<PlaceOutcome>>, AuthError> {
        if orders.is_empty() {
            return Err(AuthError::new("place", AuthErrorKind::Config, "no orders"));
        }
        let (asset, sz_decimals) = self.asset("place")?;
        let wires = orders
            .iter()
            .map(|o| {
                HlOrderWire::from_fixed_e8_with_sz_decimals(
                    asset,
                    o.side == Side::Bid,
                    o.price_e8,
                    o.qty_e8,
                    sz_decimals,
                    false,
                    TimeInForce::Alo,
                    Some(cloid_bytes("place", &o.client_id)?),
                )
                .map_err(|e| AuthError::new("place", AuthErrorKind::Config, e.to_string()))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let op = if via == Via::Rest {
            "place"
        } else {
            "ws_place"
        };
        let (reply, sent, ack) = self
            .exchange(
                op,
                via,
                HlExchangeAction::Order {
                    orders: wires,
                    grouping: OrderGrouping::Na,
                },
            )
            .await?;
        Ok(Self::timed(sent, ack, place_outcomes(op, &reply, orders)?))
    }

    async fn cancel(
        &mut self,
        via: Via,
        orders: &[OrderRef],
    ) -> Result<Timed<Vec<CancelOutcome>>, AuthError> {
        if orders.is_empty() {
            return Err(AuthError::new("cancel", AuthErrorKind::Config, "no orders"));
        }
        let (asset, _) = self.asset("cancel")?;
        let ids: Vec<String> = orders.iter().map(|o| o.exchange_id.clone()).collect();
        let cancels = ids
            .iter()
            .map(|id| {
                Ok(HlCancelWire {
                    a: asset,
                    o: id.parse().map_err(|_| {
                        AuthError::new(
                            "cancel",
                            AuthErrorKind::Config,
                            format!("oid '{id}' is not numeric"),
                        )
                    })?,
                })
            })
            .collect::<Result<Vec<_>, AuthError>>()?;
        let op = if via == Via::Rest {
            "cancel"
        } else {
            "ws_cancel"
        };
        let (reply, sent, ack) = self
            .exchange(op, via, HlExchangeAction::Cancel { cancels })
            .await?;
        Ok(Self::timed(sent, ack, cancel_outcomes(op, &reply, &ids)?))
    }

    async fn amend(
        &mut self,
        _via: Via,
        _order: &OrderRef,
        _to: AmendTo,
    ) -> Result<Timed<AmendOutcome>, AuthError> {
        Err(AuthError::new(
            "amend",
            AuthErrorKind::Unsupported,
            "Hyperliquid modify is not in the signing codec",
        ))
    }

    async fn cancel_all(&mut self) -> Result<Timed<Vec<CancelOutcome>>, AuthError> {
        // No symbol-scoped cancel-all action: list this coin's open orders and cancel them.
        let open = self.open_orders().await?;
        if open.is_empty() {
            let now = self.ctx.clock.now_mono_ns();
            return Ok(Self::timed(now, now, Vec::new()));
        }
        let refs: Vec<OrderRef> = open
            .into_iter()
            .map(|o| OrderRef {
                client_id: o.client_id,
                exchange_id: o.exchange_id,
            })
            .collect();
        let mut out = Vec::with_capacity(refs.len());
        let mut first: Option<Timed<()>> = None;
        for chunk in refs.chunks(HL_BATCH_MAX) {
            let t = self.cancel(Via::Rest, chunk).await?;
            first.get_or_insert(Self::timed(t.sent_mono_ns, t.ack_mono_ns, ()));
            out.extend(t.value);
        }
        let f = first.expect("refs is non-empty");
        Ok(Self::timed(f.sent_mono_ns, f.ack_mono_ns, out))
    }

    fn reset_connections(&mut self) {
        self.rest.reset();
        self.ws = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(id: &str) -> OrderSpec {
        OrderSpec {
            client_id: id.into(),
            side: Side::Bid,
            price_e8: 1,
            qty_e8: 1,
        }
    }

    #[test]
    fn cloids_are_16_bytes_and_carry_the_run_tag() {
        let c = cloid_for(0xabcd_ef01, 7);
        assert_eq!(c, "0x6d6d7000abcdef010000000000000007");
        assert_eq!(cloid_bytes("t", &c).unwrap().len(), 16);
    }

    #[test]
    fn order_statuses_map_to_outcomes_and_whole_batch_errors_reject_every_order() {
        let ok: ExchangeReply = serde_json::from_str(
            r#"{"status":"ok","response":{"type":"order","data":{"statuses":[
                {"resting":{"oid":77}},{"error":"Post only order would have immediately matched"},
                {"filled":{"totalSz":"1","avgPx":"0.1","oid":78}}]}}}"#,
        )
        .unwrap();
        let out = place_outcomes("t", &ok, &[spec("a"), spec("b"), spec("c")]).unwrap();
        assert!(
            matches!(&out[0], PlaceOutcome::Resting { exchange_id, .. } if exchange_id == "77")
        );
        assert!(matches!(&out[1], PlaceOutcome::Rejected { .. }));
        assert!(matches!(&out[2], PlaceOutcome::Filled { .. }));
        let err: ExchangeReply =
            serde_json::from_str(r#"{"status":"err","response":"Insufficient margin"}"#).unwrap();
        let out = place_outcomes("t", &err, &[spec("a"), spec("b")]).unwrap();
        assert!(out.iter().all(|o| matches!(o, PlaceOutcome::Rejected { reason, .. } if reason == "Insufficient margin")));
        assert!(
            place_outcomes("t", &ok, &[spec("a")]).is_err(),
            "count mismatch fails loudly"
        );
    }

    #[test]
    fn cancel_statuses_distinguish_gone_from_failed() {
        let r: ExchangeReply = serde_json::from_str(
            r#"{"status":"ok","response":{"type":"cancel","data":{"statuses":["success",
                {"error":"Order was never placed, already canceled, or filled. asset=0"},{"error":"busy"}]}}}"#,
        )
        .unwrap();
        let out = cancel_outcomes("t", &r, &["1".into(), "2".into(), "3".into()]).unwrap();
        assert!(matches!(out[0], CancelOutcome::Canceled { .. }));
        assert!(matches!(out[1], CancelOutcome::NotOpen { .. }));
        assert!(matches!(out[2], CancelOutcome::Failed { .. }));
    }

    #[test]
    fn coins_match_ignoring_case_and_later_reads_use_the_venue_spelling() {
        let meta: Meta = serde_json::from_str(
            r#"{"universe":[{"name":"BTC","szDecimals":5},{"name":"kPEPE","szDecimals":0}]}"#,
        )
        .unwrap();
        let (idx, a) = find_asset(&meta.universe, "KPEPE").unwrap();
        assert_eq!((idx, a.name.as_str()), (1, "kPEPE"));
        assert_eq!(
            find_asset(&meta.universe, "DOGE").unwrap_err().kind,
            AuthErrorKind::Config
        );
        let twins: Meta = serde_json::from_str(
            r#"{"universe":[{"name":"kABC","szDecimals":0},{"name":"KABC","szDecimals":0}]}"#,
        )
        .unwrap();
        assert!(find_asset(&twins.universe, "KABC").is_err(), "never guess");
    }

    #[test]
    fn an_exhausted_address_quota_is_a_throttle_wherever_it_arrives() {
        let text = "Too many cumulative requests sent (10001 > 10000) for cumulative volume traded $0.00. Place taker orders to free up 1 request per USDC traded.";
        let order = |id: &str| OrderSpec {
            client_id: id.into(),
            side: Side::Bid,
            price_e8: 10_000_000,
            qty_e8: 100 * 100_000_000,
        };
        let whole: ExchangeReply =
            serde_json::from_value(serde_json::json!({"status": "err", "response": text})).unwrap();
        let per_order: ExchangeReply = serde_json::from_value(serde_json::json!({
            "status": "ok",
            "response": {"type": "order", "data": {"statuses": [{"error": text}]}}
        }))
        .unwrap();
        for reply in [&whole, &per_order] {
            let err = place_outcomes("place", reply, &[order("a")]).unwrap_err();
            assert_eq!(err.kind, AuthErrorKind::Throttled, "{err}");
        }
        let err = cancel_outcomes("cancel", &whole, &["1".into()]).unwrap_err();
        assert_eq!(err.kind, AuthErrorKind::Throttled);
        // Any other whole-request error stays a per-order rejection.
        let margin: ExchangeReply = serde_json::from_value(
            serde_json::json!({"status": "err", "response": "Insufficient margin"}),
        )
        .unwrap();
        assert!(place_outcomes("place", &margin, &[order("a")]).is_ok());
    }

    #[test]
    fn credentials_errors_name_the_variable_not_the_value() {
        let Err(e) = HlCredentials::new(
            "not-hex-secret-material",
            "0x0000000000000000000000000000000000000001",
        ) else {
            panic!("bad key accepted");
        };
        assert!(
            e.detail.contains("HL_API_WALLET_PRIVATE_KEY")
                && !e.detail.contains("not-hex-secret-material"),
            "{e}"
        );
    }
}
