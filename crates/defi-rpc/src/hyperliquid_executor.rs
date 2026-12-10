use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use alloy_primitives::{Address, B256, Bytes};
use async_trait::async_trait;
use mm_core::{MonotonicClock, parse_fixed_e8};
use mm_defi_core::{
    ChainId, DefiExecError, DefiExecutor, DefiIntent, ExecutionVenue, HyperliquidActionKind,
    HyperliquidOrderAction, SimOutcome, SubmitFill, TxOutcome, TxStatus, TxSubmissionAck, UsdE8,
};
use mm_defi_evm::LocalEvmSigner;
use mm_defi_evm::protocols::hyperliquid::{
    HYPERLIQUID_MIN_SCHEDULE_CANCEL_LEAD_MS, HlCancelWire, HlExchangeAction, sign_l1_action,
};
use parking_lot::Mutex;
use serde::Deserialize;
use tokio::time::timeout;
use tracing::{error, info, warn};

use crate::error::{format_reqwest_error, redact_url};

/// Default Hyperliquid L1 mainnet exchange endpoint, on the same host the market-data racer
/// prefers. Wave 2A's 30 s Tokyo `--cpu 2` run (`research/cex/wave2_adversarial_verify.md` §2C)
/// measured `api-ui` WS pings at 2.55 ms p50 / 7.32 ms max with 0 errors while `api2` (Squad 2's
/// earlier pick) spiked to 143.4 ms p95 / 209.2 ms max; HTTP `/info` p50 / p95 were 26.2 / 72.7 ms
/// on `api-ui` vs 27.8 / 85.1 ms on `api2`. Squad 2 timed `api-ui` `/exchange` at 3.22 ms.
pub const HYPERLIQUID_MAINNET_EXCHANGE_URL: &str = "https://api-ui.hyperliquid.xyz/exchange";

/// Default Hyperliquid L1 mainnet info endpoint (same host as the exchange endpoint).
pub const HYPERLIQUID_MAINNET_INFO_URL: &str = "https://api-ui.hyperliquid.xyz/info";

/// Default Hyperliquid L1 testnet exchange API endpoint.
pub const HYPERLIQUID_TESTNET_EXCHANGE_URL: &str = "https://api.hyperliquid-testnet.xyz/exchange";

/// Default Hyperliquid L1 testnet info API endpoint.
pub const HYPERLIQUID_TESTNET_INFO_URL: &str = "https://api.hyperliquid-testnet.xyz/info";

/// Default `expiresAfter` window: Hyperliquid rejects an action that arrives after
/// `nonce + 15 s`, which is what lets a timed-out order the venue never saw be declared dead.
pub const DEFAULT_HL_EXPIRES_AFTER_MS: u64 = 15_000;

/// Margin past `expiresAfter` before an order the venue does not know is declared never
/// executed (covers clock skew between this host and Hyperliquid).
const EXPIRY_GRACE_MS: u64 = 5_000;

/// Minimum interval between `orderStatus` checks of one order whose outcome is unknown.
const UNRESOLVED_RECHECK_NS: u64 = 1_000_000_000;

/// Orders whose outcome is unknown after a timeout. New orders are refused while it is full.
const MAX_UNRESOLVED_ORDERS: usize = 64;

/// Maximum queued outcomes before explicit warning/bounded drop-oldest.
const MAX_PENDING_HL_OUTCOMES: usize = 1024;

/// Cancel rounds of an emergency cancel before it reports the orders still open. Each round
/// re-reads `/info openOrders`, so success means the venue showed none.
const EMERGENCY_CANCEL_ROUNDS: usize = 3;

/// Pause after a cancel round before `/info openOrders` is read again.
const EMERGENCY_CANCEL_VERIFY_PAUSE: Duration = Duration::from_millis(200);

/// Maximum locally tracked resting `(asset, oid)` pairs. `/info openOrders` stays the
/// authoritative source for emergency cancels, so overflow is logged rather than fatal.
const MAX_TRACKED_RESTING_ORDERS: usize = 4096;

const USD_E8_SCALE_I128: i128 = 100_000_000;

#[derive(Debug, Clone)]
pub struct LiveHyperliquidConfig {
    pub exchange_url: String,
    pub info_url: String,
    /// `true` for mainnet (`Agent.source = "a"`), `false` for testnet (`Agent.source = "b"`).
    pub is_mainnet: bool,
    pub vault_address: Option<Address>,
    /// Trading account (`HL_ACCOUNT_ADDRESS`) whose open orders, positions and order statuses
    /// `/info` reports. This is NOT the API agent signer address. Required for emergency cancels,
    /// live mark-to-market and timeout reconciliation unless `vault_address` is set.
    pub account_address: Option<Address>,
    pub request_timeout: Duration,
    /// `expiresAfter` window (ms) added to every action's nonce (see
    /// [`DEFAULT_HL_EXPIRES_AFTER_MS`]).
    pub expires_after_ms: u64,
    /// Canonical `(dex, coin)` -> Hyperliquid numeric asset ID map (e.g. `("xyz", "NVDA") -> 110_002`).
    pub asset_ids: HashMap<(String, String), u32>,
    /// Asset ID -> `szDecimals` from `/info meta`; orders on an asset without it are refused.
    pub sz_decimals: HashMap<u32, u8>,
}

impl Default for LiveHyperliquidConfig {
    fn default() -> Self {
        Self::for_network(false)
    }
}

impl LiveHyperliquidConfig {
    /// Endpoints and signing source for one network, kept consistent with each other: mainnet
    /// signs the phantom agent with `source = "a"` for `api-ui.hyperliquid.xyz`, testnet with
    /// `source = "b"` for `api.hyperliquid-testnet.xyz`.
    pub fn for_network(testnet: bool) -> Self {
        let (exchange_url, info_url) = if testnet {
            (HYPERLIQUID_TESTNET_EXCHANGE_URL, HYPERLIQUID_TESTNET_INFO_URL)
        } else {
            (HYPERLIQUID_MAINNET_EXCHANGE_URL, HYPERLIQUID_MAINNET_INFO_URL)
        };
        Self {
            exchange_url: exchange_url.to_string(),
            info_url: info_url.to_string(),
            is_mainnet: !testnet,
            vault_address: None,
            account_address: None,
            request_timeout: Duration::from_secs(5),
            expires_after_ms: DEFAULT_HL_EXPIRES_AFTER_MS,
            asset_ids: HashMap::new(),
            sz_decimals: HashMap::new(),
        }
    }

    /// Registers an asset with its `szDecimals` (both required to quantize live orders).
    pub fn with_asset(
        mut self,
        dex: impl Into<String>,
        coin: impl Into<String>,
        asset_id: u32,
        sz_decimals: u8,
    ) -> Self {
        self.asset_ids.insert((dex.into(), coin.into()), asset_id);
        self.sz_decimals.insert(asset_id, sz_decimals);
        self
    }
}

/// One open position from `/info clearinghouseState`, in exact `1e-8` units.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HlVenuePosition {
    pub dex: String,
    /// Coin as Hyperliquid reports it (HIP-3: `"xyz:NVDA"`).
    pub coin: String,
    /// Asset id from this executor's asset map; `None` if the coin is not configured (it can be
    /// marked to market but not traded).
    pub asset_id: Option<u32>,
    /// Signed size (`> 0` long, `< 0` short).
    pub szi_e8: i64,
    pub entry_px_e8: i64,
    /// `|szi| * mark` in USD.
    pub position_value_usd_e8: i64,
    pub unrealized_pnl_usd_e8: i64,
    pub margin_used_usd_e8: i64,
    /// `"isolated"` or `"cross"`.
    pub leverage_type: String,
    pub leverage: u32,
}

impl HlVenuePosition {
    /// Mark price implied by `positionValue / |szi|`.
    pub fn mark_px_e8(&self) -> Option<i64> {
        let size = (self.szi_e8 as i128).abs();
        if size == 0 || self.position_value_usd_e8 <= 0 {
            return None;
        }
        let px = (self.position_value_usd_e8 as i128).checked_mul(USD_E8_SCALE_I128)? / size;
        i64::try_from(px).ok().filter(|p| *p > 0)
    }
}

/// `/info clearinghouseState` of the trading account on one perp dex.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HlClearinghouseState {
    pub dex: String,
    pub account_value_usd_e8: i64,
    /// Open positions only (`szi != 0`).
    pub positions: Vec<HlVenuePosition>,
}

impl HlClearinghouseState {
    pub fn total_unrealized_pnl_usd_e8(&self) -> i128 {
        self.positions
            .iter()
            .map(|p| p.unrealized_pnl_usd_e8 as i128)
            .sum()
    }
}

/// Real Hyperliquid L1 exchange executor implementing [`DefiExecutor`] for
/// [`DefiIntent::HyperliquidAction`] using `reqwest` (`rustls-tls`) + [`LocalEvmSigner`] +
/// `mm_defi_evm::protocols::hyperliquid` EIP-712 phantom-agent signing.
///
/// Money booked per outcome:
/// - realized PnL = price PnL of the part of a fill that closes a position (against this
///   executor's position book, seeded and re-synced from `clearinghouseState`) minus the fee;
/// - inventory delta = notional opened minus the guard's reservation, minus the entry notional
///   of whatever was closed, so an unfilled IOC remainder returns its reservation (M1).
///
/// A request that may have reached Hyperliquid but got no usable reply (timeout, 5xx, cut-off
/// body) is never reported as rejected: orders carry a client order id and their outcome is
/// resolved later through `/info orderStatus` (H-C).
pub struct LiveHyperliquidExecutor {
    cfg: LiveHyperliquidConfig,
    signer: Arc<LocalEvmSigner>,
    client: reqwest::Client,
    clock: MonotonicClock,
    /// Strictly monotonic millisecond nonce required by Hyperliquid L1.
    last_nonce: AtomicU64,
    /// Resting `(asset, oid)` pairs seen in this process's order acknowledgements.
    resting_orders: Mutex<BTreeSet<(u32, u64)>>,
    /// Signed position per configured asset: this process's fills, re-synced from
    /// `clearinghouseState`. Bounded by the configured asset map.
    positions: Mutex<BTreeMap<u32, BookPosition>>,
    /// Orders sent without a usable reply, awaiting `orderStatus` reconciliation.
    unresolved: Mutex<Vec<UnresolvedOrder>>,
    pending_outcomes: Mutex<Vec<TxOutcome>>,
}

impl LiveHyperliquidExecutor {
    pub fn new(
        cfg: LiveHyperliquidConfig,
        signer: Arc<LocalEvmSigner>,
        clock: MonotonicClock,
    ) -> Result<Self, DefiExecError> {
        let client = reqwest::Client::builder()
            .tcp_nodelay(true)
            .connect_timeout(cfg.request_timeout)
            .timeout(cfg.request_timeout)
            .build()
            .map_err(|e| DefiExecError::Rpc(format!("failed to build HL reqwest client: {}", format_reqwest_error(e))))?;
        Ok(Self {
            cfg,
            signer,
            client,
            clock,
            last_nonce: AtomicU64::new(0),
            resting_orders: Mutex::new(BTreeSet::new()),
            positions: Mutex::new(BTreeMap::new()),
            unresolved: Mutex::new(Vec::new()),
            pending_outcomes: Mutex::new(Vec::new()),
        })
    }

    pub fn signer_address(&self) -> Address {
        self.signer.address()
    }

    /// The account `/info` is queried for: the vault when trading for one, else the account.
    pub fn trading_user(&self) -> Option<Address> {
        self.cfg.vault_address.or(self.cfg.account_address)
    }

    pub fn is_mainnet(&self) -> bool {
        self.cfg.is_mainnet
    }

    /// Resting `(asset, oid)` pairs acknowledged to this process and not yet cancelled by it.
    pub fn tracked_resting_orders(&self) -> Vec<(u32, u64)> {
        self.resting_orders.lock().iter().copied().collect()
    }

    /// Orders sent without a usable reply whose outcome is still being reconciled.
    pub fn unresolved_order_count(&self) -> usize {
        self.unresolved.lock().len()
    }

    /// Longest an order can stay unresolved while `/info` answers: once its `expiresAfter` (+
    /// grace) has passed the venue can no longer execute it, and the next `orderStatus` check
    /// settles it either way.
    pub fn max_unresolved_lifetime(&self) -> Duration {
        Duration::from_millis(self.cfg.expires_after_ms.saturating_add(EXPIRY_GRACE_MS))
            .saturating_add(Duration::from_nanos(UNRESOLVED_RECHECK_NS))
    }

    /// Arms Hyperliquid's exchange-side dead-man's switch: every open order is cancelled at
    /// `now + after` unless re-armed first (refresh e.g. every 5 s with `after = 15 s`). Survives
    /// a host power loss. Hyperliquid allows at most 10 triggers per UTC day. Returns the UTC ms
    /// trigger time.
    pub async fn arm_scheduled_cancel(&self, after: Duration) -> Result<u64, DefiExecError> {
        let after_ms = u64::try_from(after.as_millis()).unwrap_or(u64::MAX);
        if after_ms < HYPERLIQUID_MIN_SCHEDULE_CANCEL_LEAD_MS {
            return Err(DefiExecError::InvalidIntent(format!(
                "scheduleCancel lead {after_ms} ms is below Hyperliquid's {HYPERLIQUID_MIN_SCHEDULE_CANCEL_LEAD_MS} ms minimum"
            )));
        }
        let now_ms = self.wall_ms(self.clock.now_mono_ns());
        let time = now_ms.saturating_add(after_ms);
        self.post_action(&HlExchangeAction::ScheduleCancel { time: Some(time) })
            .await?;
        Ok(time)
    }

    /// Removes a previously armed scheduled cancel.
    pub async fn disarm_scheduled_cancel(&self) -> Result<(), DefiExecError> {
        self.post_action(&HlExchangeAction::ScheduleCancel { time: None })
            .await
            .map(|_| ())
    }

    /// Sends one `updateLeverage` setup action (H-K). This is account configuration, not a
    /// trade: it opens no exposure, so it is sent directly rather than through the risk guard
    /// (whose profit floor and rate window are for orders). Any other action kind is refused.
    pub async fn apply_leverage(&self, action: &HyperliquidActionKind) -> Result<(), DefiExecError> {
        let HyperliquidActionKind::UpdateLeverage { dex, coin, .. } = action else {
            return Err(DefiExecError::InvalidIntent(format!(
                "apply_leverage only sends updateLeverage, got {action:?}"
            )));
        };
        let asset_id = self.resolve_asset_id(action)?;
        let wire = HlExchangeAction::from_core_action(action, asset_id)
            .map_err(|e| DefiExecError::InvalidIntent(format!("hyperliquid codec error: {e}")))?;
        let posted = self.post_action(&wire).await?;
        parse_hl_ok_statuses(&posted.response, &wire).map_err(HlReplyError::into_inner)?;
        info!(dex = %dex, coin = %coin, asset_id, "Hyperliquid isolated leverage set");
        Ok(())
    }

    fn wall_ms(&self, now_mono_ns: u64) -> u64 {
        (self.clock.mono_to_wall_ns(now_mono_ns).max(0) as u64) / 1_000_000
    }

    /// Allocates a strictly increasing unique millisecond nonce from calibrated UTC wall time.
    fn next_monotonic_nonce(&self, now_mono_ns: u64) -> u64 {
        let candidate = self.wall_ms(now_mono_ns).max(1);
        let mut prev = self.last_nonce.load(Ordering::SeqCst);
        loop {
            let next = if candidate > prev {
                candidate
            } else {
                prev.saturating_add(1)
            };
            match self.last_nonce.compare_exchange_weak(
                prev,
                next,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => return next,
                Err(actual) => prev = actual,
            }
        }
    }

    fn resolve_asset_id(&self, action: &HyperliquidActionKind) -> Result<u32, DefiExecError> {
        let (dex, coin) = match action {
            HyperliquidActionKind::PlaceOrder { dex, coin, .. }
            | HyperliquidActionKind::CancelOrder { dex, coin, .. }
            | HyperliquidActionKind::UpdateLeverage { dex, coin, .. }
            | HyperliquidActionKind::UpdateIsolatedMargin { dex, coin, .. } => (dex, coin),
        };
        self.cfg
            .asset_ids
            .get(&(dex.clone(), coin.clone()))
            .copied()
            .ok_or_else(|| {
                DefiExecError::InvalidIntent(format!(
                    "no Hyperliquid asset_id registered for dex='{dex}' coin='{coin}'"
                ))
            })
    }

    /// Maps an `/info` coin (`"NVDA"` or HIP-3 `"xyz:NVDA"`) to a configured asset.
    fn asset_for_open_order(&self, queried_dex: &str, coin: &str) -> Option<u32> {
        let (dex, bare) = coin.split_once(':').unwrap_or((queried_dex, coin));
        self.cfg
            .asset_ids
            .get(&(dex.to_string(), coin.to_string()))
            .or_else(|| self.cfg.asset_ids.get(&(dex.to_string(), bare.to_string())))
            .copied()
    }

    /// Position side to top up, taken from the venue-synced position book (M17): a top-up is
    /// only meaningful for an open position, and the venue's side wins over the strategy's.
    fn margin_side_from_book(
        &self,
        act: &HyperliquidOrderAction,
        asset_id: u32,
        requested_is_long: bool,
    ) -> Result<bool, DefiExecError> {
        let szi = self
            .positions
            .lock()
            .get(&asset_id)
            .map_or(0, |p| p.szi_e8);
        if szi == 0 {
            return Err(DefiExecError::InvalidIntent(format!(
                "updateIsolatedMargin intent_id={} on asset {asset_id}: no open position to top up",
                act.intent_id
            )));
        }
        let venue_is_long = szi > 0;
        if venue_is_long != requested_is_long {
            error!(
                strategy = %act.strategy_id,
                intent_id = act.intent_id,
                asset_id,
                requested_is_long,
                venue_is_long,
                "margin top-up side disagrees with the venue position; sending the venue side"
            );
        }
        Ok(venue_is_long)
    }

    fn build_hl_action(
        &self,
        act: &HyperliquidOrderAction,
        cloid: Option<[u8; 16]>,
    ) -> Result<(u32, HlExchangeAction), DefiExecError> {
        let asset_id = self.resolve_asset_id(&act.action)?;
        let core_action = match &act.action {
            HyperliquidActionKind::UpdateIsolatedMargin {
                dex,
                coin,
                is_long,
                delta_usd_e8,
            } => HyperliquidActionKind::UpdateIsolatedMargin {
                dex: dex.clone(),
                coin: coin.clone(),
                is_long: self.margin_side_from_book(act, asset_id, *is_long)?,
                delta_usd_e8: *delta_usd_e8,
            },
            other => other.clone(),
        };
        let sz_decimals = self.cfg.sz_decimals.get(&asset_id).copied();
        let action =
            HlExchangeAction::from_core_action_checked(&core_action, asset_id, sz_decimals, cloid)
                .map_err(|e| {
                    DefiExecError::InvalidIntent(format!(
                        "hyperliquid codec error: {e} (configure sz_decimals via with_asset)"
                    ))
                })?;
        Ok((asset_id, action))
    }

    fn expect_hl_action<'a>(
        &self,
        intent: &'a DefiIntent,
    ) -> Result<&'a HyperliquidOrderAction, DefiExecError> {
        match intent {
            DefiIntent::HyperliquidAction(act) => Ok(act),
            other => Err(DefiExecError::InvalidIntent(format!(
                "LiveHyperliquidExecutor only handles DefiIntent::HyperliquidAction, got venue {}",
                other.venue()
            ))),
        }
    }

    /// Signs `action` with `nonce` and an `expiresAfter` of `nonce + expires_after_ms`.
    fn sign(&self, action: &HlExchangeAction, nonce: u64) -> Result<SignedRequest, DefiExecError> {
        let expires_after_ms = nonce.saturating_add(self.cfg.expires_after_ms);
        let signed = sign_l1_action(
            &self.signer,
            action,
            self.cfg.vault_address,
            nonce,
            Some(expires_after_ms),
            self.cfg.is_mainnet,
        )
        .map_err(|e| DefiExecError::Signer(e.to_string()))?;
        let payload_json = serde_json::to_string(&signed.request)
            .map_err(|e| DefiExecError::InvalidIntent(format!("serialize HL request failed: {e}")))?;
        Ok(SignedRequest {
            payload_json,
            nonce,
            expires_after_ms,
            connection_id: signed.connection_id,
        })
    }

    /// POSTs a signed request to `/exchange` and returns the `response` of an `"ok"` reply.
    async fn send(&self, signed: &SignedRequest) -> Result<serde_json::Value, PostError> {
        let body_text = self
            .post_json(&self.cfg.exchange_url, signed.payload_json.clone())
            .await?;
        let parsed: HlExchangeResponse = serde_json::from_str(&body_text).map_err(|e| {
            PostError::Ambiguous(DefiExecError::Rpc(format!(
                "invalid Hyperliquid /exchange JSON response: {e}"
            )))
        })?;
        if parsed.status != "ok" {
            let reason = parsed
                .response
                .as_str()
                .map(ToString::to_string)
                .unwrap_or_else(|| parsed.response.to_string());
            return Err(PostError::Refused(DefiExecError::Rpc(format!(
                "Hyperliquid rejected action: {reason}"
            ))));
        }
        Ok(parsed.response)
    }

    /// Signs `action` with a fresh nonce and POSTs it. Any failure, definite or not, is an error.
    async fn post_action(&self, action: &HlExchangeAction) -> Result<PostedAction, DefiExecError> {
        let submitted_mono_ns = self.clock.now_mono_ns();
        let signed = self.sign(action, self.next_monotonic_nonce(submitted_mono_ns))?;
        let response = self.send(&signed).await.map_err(PostError::into_inner)?;
        Ok(PostedAction { response })
    }

    async fn post_json(&self, url: &str, body: String) -> Result<String, PostError> {
        let sent = timeout(
            self.cfg.request_timeout,
            self.client
                .post(url)
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(body)
                .send(),
        )
        .await;
        let resp = match sent {
            Err(_) => {
                return Err(PostError::Ambiguous(DefiExecError::Rpc(format!(
                    "Hyperliquid POST timed out after {}ms (endpoint={})",
                    self.cfg.request_timeout.as_millis(),
                    redact_url(url)
                ))));
            }
            Ok(Err(e)) => {
                // A connect or request-build failure provably never reached the venue.
                let never_sent = e.is_connect() || e.is_builder();
                let err = DefiExecError::Rpc(format!(
                    "Hyperliquid HTTP transport error: {}",
                    format_reqwest_error(e)
                ));
                return Err(if never_sent {
                    PostError::Refused(err)
                } else {
                    PostError::Ambiguous(err)
                });
            }
            Ok(Ok(resp)) => resp,
        };

        let status_code = resp.status();
        if !status_code.is_success() {
            let err = DefiExecError::Rpc(format!(
                "Hyperliquid POST {} returned HTTP {}",
                redact_url(url),
                status_code.as_u16()
            ));
            // A gateway 5xx may come after the request was forwarded; a 4xx was refused.
            return Err(if status_code.is_server_error() {
                PostError::Ambiguous(err)
            } else {
                PostError::Refused(err)
            });
        }
        resp.text().await.map_err(|e| {
            PostError::Ambiguous(DefiExecError::Rpc(format!(
                "Hyperliquid response read error: {}",
                format_reqwest_error(e)
            )))
        })
    }

    async fn post_info<T: serde::de::DeserializeOwned>(
        &self,
        body: serde_json::Value,
        what: &str,
    ) -> Result<T, DefiExecError> {
        let text = self
            .post_json(&self.cfg.info_url, body.to_string())
            .await
            .map_err(PostError::into_inner)?;
        serde_json::from_str(&text)
            .map_err(|e| DefiExecError::Rpc(format!("invalid Hyperliquid {what} response: {e}")))
    }

    /// Queries `/info openOrders` for `user` on perp `dex` (`""` = first perp dex).
    async fn fetch_open_orders(
        &self,
        user: Address,
        dex: &str,
    ) -> Result<Vec<HlOpenOrder>, DefiExecError> {
        self.post_info(
            serde_json::json!({ "type": "openOrders", "user": format!("{user:#x}"), "dex": dex }),
            &format!("openOrders (dex '{dex}')"),
        )
        .await
    }

    /// Queries `/info clearinghouseState` for `user` on perp `dex` and parses every open
    /// position in exact `1e-8` units, failing loudly on a missing or malformed field.
    ///
    /// When `user` is this executor's trading account, the position book for `dex` is re-synced
    /// to the reply (the venue is authoritative), so later closing fills realize price PnL
    /// against the venue's entry price.
    pub async fn fetch_clearinghouse_state(
        &self,
        user: Address,
        dex: &str,
    ) -> Result<HlClearinghouseState, DefiExecError> {
        let wire: HlClearinghouseWire = self
            .post_info(
                serde_json::json!({
                    "type": "clearinghouseState",
                    "user": format!("{user:#x}"),
                    "dex": dex,
                }),
                &format!("clearinghouseState (dex '{dex}')"),
            )
            .await?;
        let state = self.parse_clearinghouse(dex, wire)?;
        if Some(user) == self.trading_user() {
            self.resync_book(&state);
        }
        Ok(state)
    }

    fn parse_clearinghouse(
        &self,
        dex: &str,
        wire: HlClearinghouseWire,
    ) -> Result<HlClearinghouseState, DefiExecError> {
        let decimal = |coin: &str, field: &str, raw: &str| -> Result<i64, DefiExecError> {
            parse_fixed_e8(raw.as_bytes()).ok_or_else(|| {
                DefiExecError::Rpc(format!(
                    "clearinghouseState dex '{dex}' coin '{coin}': invalid {field} '{raw}'"
                ))
            })
        };
        let account_value_usd_e8 = decimal("-", "marginSummary.accountValue", &wire.margin_summary.account_value)?;
        let mut positions = Vec::with_capacity(wire.asset_positions.len());
        for entry in wire.asset_positions {
            let p = entry.position;
            let szi_e8 = decimal(&p.coin, "szi", &p.szi)?;
            if szi_e8 == 0 {
                continue;
            }
            let entry_raw = p.entry_px.as_deref().ok_or_else(|| {
                DefiExecError::Rpc(format!(
                    "clearinghouseState dex '{dex}' coin '{}': open position without entryPx",
                    p.coin
                ))
            })?;
            positions.push(HlVenuePosition {
                dex: dex.to_string(),
                asset_id: self.asset_for_open_order(dex, &p.coin),
                szi_e8,
                entry_px_e8: decimal(&p.coin, "entryPx", entry_raw)?,
                position_value_usd_e8: decimal(&p.coin, "positionValue", &p.position_value)?,
                unrealized_pnl_usd_e8: decimal(&p.coin, "unrealizedPnl", &p.unrealized_pnl)?,
                margin_used_usd_e8: decimal(&p.coin, "marginUsed", &p.margin_used)?,
                leverage_type: p.leverage.kind,
                leverage: p.leverage.value,
                coin: p.coin,
            });
        }
        Ok(HlClearinghouseState {
            dex: dex.to_string(),
            account_value_usd_e8,
            positions,
        })
    }

    /// Replaces the book entries of every configured asset on `state.dex` with the venue's,
    /// except assets with an order whose outcome is still unknown (C1). The venue position may
    /// already include that order's fill while this book does not; the reconciled fill is booked
    /// against the book, so re-syncing first would erase a closing fill's realized PnL (or
    /// double an opening one). Those assets re-sync once their orders are settled.
    fn resync_book(&self, state: &HlClearinghouseState) {
        let unsettled: BTreeSet<u32> = self.unresolved.lock().iter().map(|u| u.asset_id).collect();
        let dex_assets: BTreeSet<u32> = self
            .cfg
            .asset_ids
            .iter()
            .filter(|((dex, _), id)| *dex == state.dex && !unsettled.contains(id))
            .map(|(_, id)| *id)
            .collect();
        let mut book = self.positions.lock();
        for asset in &dex_assets {
            book.remove(asset);
        }
        for p in &state.positions {
            if let Some(asset) = p.asset_id
                && dex_assets.contains(&asset)
            {
                book.insert(
                    asset,
                    BookPosition {
                        szi_e8: p.szi_e8 as i128,
                        entry_px_e8: p.entry_px_e8 as i128,
                    },
                );
            }
        }
    }

    /// Queries `/info orderStatus` by client order id.
    async fn fetch_order_status(
        &self,
        user: Address,
        cloid: &str,
    ) -> Result<HlOrderStatusReply, DefiExecError> {
        self.post_info(
            serde_json::json!({ "type": "orderStatus", "user": format!("{user:#x}"), "oid": cloid }),
            &format!("orderStatus (cloid {cloid})"),
        )
        .await
    }

    /// Books one order or setup result: position book, realized PnL, inventory, and the queued
    /// outcome. Returns how much of it executed. Fails before booking anything when a fill
    /// cannot be read.
    fn settle(
        &self,
        act: &HyperliquidOrderAction,
        asset_id: u32,
        status: ParsedHlStatus,
        connection_id: B256,
    ) -> Result<SubmitFill, DefiExecError> {
        let reservation = act
            .inventory_reservation_usd_e8()
            .map_err(|e| DefiExecError::InvalidIntent(format!("inventory reservation: {e}")))?;
        let is_buy = match &act.action {
            HyperliquidActionKind::PlaceOrder { is_buy, .. } => Some(*is_buy),
            _ => None,
        };

        let apply_fills = |fills: &[(i128, i128)]| -> BookedFills {
            let mut booked = BookedFills::default();
            let Some(is_buy) = is_buy else {
                return booked;
            };
            let mut book = self.positions.lock();
            let pos = book.entry(asset_id).or_default();
            for &(sz_e8, px_e8) in fills {
                let effect = pos.apply_fill(is_buy, sz_e8, px_e8);
                booked.realized_pnl_e8 += effect.realized_pnl_e8;
                booked.closed_entry_notional_e8 += effect.closed_entry_notional_e8;
                booked.opened_notional_e8 += effect.opened_notional_e8;
            }
            booked
        };

        let (tx_status, fee, booked, detail, fill, filled_size_e8) = match status {
            ParsedHlStatus::Confirmed {
                charge_fee,
                fills,
                detail,
            } => {
                let mut parsed = Vec::with_capacity(fills.len());
                for fill in &fills {
                    parsed.push(parse_fill(act.intent_id, fill.oid, &fill.total_sz, &fill.avg_px)?);
                }
                let filled_size_e8 = match is_buy {
                    Some(_) => {
                        let total: i128 = parsed.iter().map(|&(sz, _)| sz).sum();
                        Some(i64::try_from(total).map_err(|_| {
                            DefiExecError::Rpc(format!(
                                "intent_id={}: filled size {total} overflows i64",
                                act.intent_id
                            ))
                        })?)
                    }
                    None => None,
                };
                let fee = if charge_fee {
                    act.estimated_fee_usd_e8
                } else {
                    UsdE8::ZERO
                };
                (
                    TxStatus::Confirmed,
                    fee,
                    apply_fills(&parsed),
                    detail,
                    SubmitFill::Full,
                    filled_size_e8,
                )
            }
            ParsedHlStatus::Resting { oid } => {
                {
                    let mut resting = self.resting_orders.lock();
                    if resting.len() >= MAX_TRACKED_RESTING_ORDERS {
                        error!(
                            asset_id,
                            oid,
                            max = MAX_TRACKED_RESTING_ORDERS,
                            "resting order tracker full; emergency cancel relies on /info openOrders for this order"
                        );
                    } else {
                        resting.insert((asset_id, oid));
                    }
                }
                let reason = format!("resting_not_filled oid={oid}");
                warn!(
                    strategy = %act.strategy_id,
                    intent_id = act.intent_id,
                    oid,
                    "Hyperliquid order is resting (not filled); reporting non-confirmed Rejected outcome to prevent naked hedge (C-A)"
                );
                // The order may still fill, so its inventory reservation stays in place.
                let keep_reservation = BookedFills {
                    opened_notional_e8: reservation,
                    ..BookedFills::default()
                };
                (
                    TxStatus::Rejected {
                        reason: reason.clone(),
                    },
                    UsdE8::ZERO,
                    keep_reservation,
                    Some(reason),
                    SubmitFill::Unfilled,
                    Some(0),
                )
            }
            ParsedHlStatus::PartialFill {
                oid,
                filled_sz_raw,
                filled_sz_e8,
                expected_sz_e8,
                avg_px,
            } => {
                let fill = parse_fill(act.intent_id, oid, &filled_sz_raw, &avg_px)?;
                let reason = format!(
                    "partial_fill oid={oid} filled_sz={filled_sz_raw} filled_sz_e8={filled_sz_e8} expected_sz_e8={expected_sz_e8} avg_px={avg_px}"
                );
                let proportional_fee = if expected_sz_e8 > 0 {
                    UsdE8(
                        act.estimated_fee_usd_e8
                            .0
                            .saturating_mul(i128::from(filled_sz_e8))
                            / i128::from(expected_sz_e8),
                    )
                } else {
                    act.estimated_fee_usd_e8
                };
                warn!(
                    strategy = %act.strategy_id,
                    intent_id = act.intent_id,
                    oid,
                    filled_sz = %filled_sz_raw,
                    expected_sz_e8,
                    avg_px = %avg_px,
                    "Hyperliquid IOC order partially filled; reporting non-confirmed Rejected outcome (H-E)"
                );
                (
                    TxStatus::Rejected {
                        reason: reason.clone(),
                    },
                    proportional_fee,
                    apply_fills(&[fill]),
                    Some(reason),
                    SubmitFill::Partial {
                        filled_size_e8: filled_sz_e8,
                    },
                    Some(filled_sz_e8),
                )
            }
            ParsedHlStatus::Unfilled { reason } => (
                TxStatus::Rejected {
                    reason: reason.clone(),
                },
                UsdE8::ZERO,
                BookedFills::default(),
                Some(reason),
                SubmitFill::Unfilled,
                is_buy.map(|_| 0),
            ),
        };

        if let HyperliquidActionKind::CancelOrder { oid, .. } = &act.action {
            self.resting_orders.lock().remove(&(asset_id, *oid));
        }

        let inventory_delta = booked
            .opened_notional_e8
            .saturating_sub(reservation)
            .saturating_sub(booked.closed_entry_notional_e8);
        let is_confirmed = matches!(tx_status, TxStatus::Confirmed);
        self.queue_outcome(TxOutcome {
            intent_id: act.intent_id,
            strategy_id: act.strategy_id.clone(),
            venue: ExecutionVenue::HyperliquidL1,
            tx_hash: connection_id,
            status: tx_status,
            block_number: None,
            gas_used: 0,
            // Hyperliquid fees are trading costs, booked in realized PnL against the loss cap;
            // they are not gas and must not exhaust the daily gas budget.
            realized_gas_cost_usd_e8: UsdE8::ZERO,
            realized_pnl_usd_e8: UsdE8(booked.realized_pnl_e8.saturating_sub(fee.0)),
            inventory_delta_usd_e8: UsdE8(inventory_delta),
            reason: detail,
            filled_size_e8,
        });
        info!(
            strategy = %act.strategy_id,
            intent_id = act.intent_id,
            connection_id = %connection_id,
            confirmed = is_confirmed,
            realized_price_pnl_e8 = booked.realized_pnl_e8,
            "Hyperliquid L1 action settled"
        );
        Ok(fill)
    }

    /// Queues an order whose outcome is unknown for `orderStatus` reconciliation (H-C, H4).
    /// Its guard reservation stays in place until the reconciled outcome books what executed.
    fn track_unresolved(
        &self,
        act: &HyperliquidOrderAction,
        asset_id: u32,
        cloid: &[u8; 16],
        signed: &SignedRequest,
        submitted_mono_ns: u64,
        why: &DefiExecError,
    ) {
        let cloid = cloid_hex(cloid);
        error!(
            strategy = %act.strategy_id,
            intent_id = act.intent_id,
            cloid = %cloid,
            error = %why,
            "Hyperliquid order OUTCOME UNKNOWN; reconciling via /info orderStatus instead of reporting it rejected"
        );
        self.unresolved.lock().push(UnresolvedOrder {
            act: act.clone(),
            asset_id,
            cloid,
            connection_id: signed.connection_id,
            expires_after_ms: signed.expires_after_ms,
            next_check_mono_ns: submitted_mono_ns,
        });
    }

    /// Adds every open order `/info openOrders` reports for `user` on the configured dexes to
    /// `targets`, recording each failed query or unmappable order in `problems`.
    async fn collect_venue_open_orders(
        &self,
        user: Address,
        targets: &mut BTreeSet<(u32, u64)>,
        problems: &mut Vec<String>,
    ) {
        let dexes: BTreeSet<&str> = self.cfg.asset_ids.keys().map(|(dex, _)| dex.as_str()).collect();
        for dex in dexes {
            match self.fetch_open_orders(user, dex).await {
                Ok(orders) => {
                    for order in orders {
                        match self.asset_for_open_order(dex, &order.coin) {
                            Some(asset) => {
                                targets.insert((asset, order.oid));
                            }
                            None => problems.push(format!(
                                "open order oid={} coin={} has no configured asset id; cannot cancel it",
                                order.oid, order.coin
                            )),
                        }
                    }
                }
                Err(err) => problems.push(format!("openOrders dex='{dex}' failed: {err}")),
            }
        }
    }

    /// Sends one batched `cancel` for `targets`. Cancelled and already-gone orders leave local
    /// tracking; every other failure is recorded in `problems`. Returns the number cancelled.
    async fn cancel_batch(
        &self,
        targets: &BTreeSet<(u32, u64)>,
        problems: &mut Vec<String>,
    ) -> usize {
        let ordered: Vec<(u32, u64)> = targets.iter().copied().collect();
        let action = HlExchangeAction::Cancel {
            cancels: ordered.iter().map(|&(a, o)| HlCancelWire { a, o }).collect(),
        };
        let posted = match self.post_action(&action).await {
            Ok(posted) => posted,
            Err(err) => {
                problems.push(format!("batched cancel of {} orders failed: {err}", ordered.len()));
                return 0;
            }
        };
        let mut cancelled = 0;
        let outcomes = parse_cancel_statuses(&posted.response, ordered.len());
        let mut resting = self.resting_orders.lock();
        for (key, outcome) in ordered.iter().zip(outcomes) {
            match outcome {
                Ok(()) => {
                    resting.remove(key);
                    cancelled += 1;
                }
                Err(err) if is_order_already_gone(&err) => {
                    resting.remove(key);
                }
                Err(err) => problems.push(format!(
                    "cancel asset={} oid={} failed: {err}",
                    key.0, key.1
                )),
            }
        }
        cancelled
    }

    fn queue_outcome(&self, outcome: TxOutcome) {
        let mut queue = self.pending_outcomes.lock();
        if queue.len() >= MAX_PENDING_HL_OUTCOMES {
            warn!(
                max = MAX_PENDING_HL_OUTCOMES,
                "LiveHyperliquidExecutor outcome queue full; dropping oldest outcome"
            );
            queue.remove(0);
        }
        queue.push(outcome);
    }

    /// Resolves due unresolved orders through `/info orderStatus`, settling the ones whose fate
    /// is known. An order the venue does not know is declared never executed only once its
    /// `expiresAfter` (+ grace) has passed, because until then it may still arrive.
    async fn reconcile_unresolved(&self) {
        let now_mono_ns = self.clock.now_mono_ns();
        let due: Vec<UnresolvedOrder> = self
            .unresolved
            .lock()
            .iter()
            .filter(|u| u.next_check_mono_ns <= now_mono_ns)
            .cloned()
            .collect();
        if due.is_empty() {
            return;
        }
        let Some(user) = self.trading_user() else {
            error!(
                unresolved = due.len(),
                "orders with unknown outcome cannot be reconciled: no trading account configured"
            );
            return;
        };
        for order in due {
            let resolution = match self.fetch_order_status(user, &order.cloid).await {
                Ok(reply) => resolve_order_status(&reply, &order, self.wall_ms(self.clock.now_mono_ns())),
                Err(err) => {
                    warn!(
                        intent_id = order.act.intent_id,
                        cloid = %order.cloid,
                        error = %err,
                        "orderStatus query failed; outcome still unknown"
                    );
                    None
                }
            };
            let mut unresolved = self.unresolved.lock();
            let Some(pos) = unresolved.iter().position(|u| u.cloid == order.cloid) else {
                continue;
            };
            match resolution {
                Some(status) => {
                    unresolved.remove(pos);
                    drop(unresolved);
                    info!(
                        intent_id = order.act.intent_id,
                        cloid = %order.cloid,
                        status = ?status,
                        "timed-out Hyperliquid order reconciled"
                    );
                    if let Err(err) =
                        self.settle(&order.act, order.asset_id, status, order.connection_id)
                    {
                        error!(
                            intent_id = order.act.intent_id,
                            cloid = %order.cloid,
                            error = %err,
                            "failed to book a reconciled Hyperliquid order"
                        );
                    }
                }
                None => {
                    unresolved[pos].next_check_mono_ns =
                        self.clock.now_mono_ns().saturating_add(UNRESOLVED_RECHECK_NS);
                }
            }
        }
    }
}

/// Client order id for an order: the action nonce (unique per signer across restarts, since it
/// is wall-clock milliseconds) followed by the strategy intent id.
fn cloid_for(nonce: u64, intent_id: u64) -> [u8; 16] {
    let mut c = [0u8; 16];
    c[..8].copy_from_slice(&nonce.to_be_bytes());
    c[8..].copy_from_slice(&intent_id.to_be_bytes());
    c
}

fn cloid_hex(cloid: &[u8; 16]) -> String {
    let mut s = String::with_capacity(34);
    s.push_str("0x");
    for b in cloid {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

/// Maps an `orderStatus` reply for an unresolved order to its settled status, or `None` while
/// the outcome is still unknown.
fn resolve_order_status(
    reply: &HlOrderStatusReply,
    order: &UnresolvedOrder,
    now_wall_ms: u64,
) -> Option<ParsedHlStatus> {
    match reply {
        HlOrderStatusReply::UnknownOid => {
            if now_wall_ms > order.expires_after_ms.saturating_add(EXPIRY_GRACE_MS) {
                Some(ParsedHlStatus::Unfilled {
                    reason: format!(
                        "outcome_reconciled: venue never saw cloid {} before its expiresAfter",
                        order.cloid
                    ),
                })
            } else {
                None
            }
        }
        HlOrderStatusReply::Order { order: entry } => {
            let info = &entry.order;
            let (Some(orig_e8), Some(remaining_e8)) = (
                parse_fixed_e8(info.orig_sz.as_bytes()),
                parse_fixed_e8(info.sz.as_bytes()),
            ) else {
                error!(
                    cloid = %order.cloid,
                    orig_sz = %info.orig_sz,
                    sz = %info.sz,
                    "orderStatus returned unparseable sizes; outcome still unknown"
                );
                return None;
            };
            if matches!(entry.status.as_str(), "open" | "triggered") {
                return Some(ParsedHlStatus::Resting { oid: info.oid });
            }
            let filled_e8 = orig_e8.saturating_sub(remaining_e8);
            // orderStatus carries no average fill price; the limit price bounds it, and the
            // next clearinghouseState re-sync replaces the entry price with the venue's.
            if filled_e8 <= 0 {
                Some(ParsedHlStatus::Unfilled {
                    reason: format!(
                        "outcome_reconciled: order {} {} without a fill",
                        info.oid, entry.status
                    ),
                })
            } else if filled_e8 < orig_e8 {
                Some(ParsedHlStatus::PartialFill {
                    oid: info.oid,
                    filled_sz_raw: format_e8(filled_e8),
                    filled_sz_e8: filled_e8,
                    expected_sz_e8: orig_e8,
                    avg_px: info.limit_px.clone(),
                })
            } else {
                Some(ParsedHlStatus::Confirmed {
                    charge_fee: true,
                    fills: vec![HlFillInfo {
                        oid: info.oid,
                        total_sz: format_e8(filled_e8),
                        avg_px: info.limit_px.clone(),
                    }],
                    detail: Some(format!(
                        "outcome_reconciled: filled oid={} sz={} px<={}",
                        info.oid,
                        format_e8(filled_e8),
                        info.limit_px
                    )),
                })
            }
        }
    }
}

/// Plain decimal rendering of a non-negative `1e-8` value (`150_000_000` -> `"1.5"`).
fn format_e8(v: i64) -> String {
    let whole = v / 100_000_000;
    let frac = (v % 100_000_000).abs();
    if frac == 0 {
        return whole.to_string();
    }
    let frac = format!("{frac:08}");
    format!("{whole}.{}", frac.trim_end_matches('0'))
}

/// `(size_e8, price_e8)` of a fill, failing loudly on a malformed decimal.
fn parse_fill(intent_id: u64, oid: u64, total_sz: &str, avg_px: &str) -> Result<(i128, i128), DefiExecError> {
    let sz = parse_fixed_e8(total_sz.as_bytes()).filter(|v| *v > 0);
    let px = parse_fixed_e8(avg_px.as_bytes()).filter(|v| *v > 0);
    match (sz, px) {
        (Some(sz), Some(px)) => Ok((sz as i128, px as i128)),
        _ => Err(DefiExecError::Rpc(format!(
            "intent_id={intent_id} oid={oid}: unparseable Hyperliquid fill size '{total_sz}' / price '{avg_px}'"
        ))),
    }
}

/// Signed position of one asset: `szi_e8 > 0` long, `< 0` short; `entry_px_e8` is the average
/// entry price of the open size (`0` when flat).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct BookPosition {
    szi_e8: i128,
    entry_px_e8: i128,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct FillEffect {
    realized_pnl_e8: i128,
    closed_entry_notional_e8: i128,
    opened_notional_e8: i128,
}

impl BookPosition {
    /// Applies a fill of `sz_e8` at `px_e8`. The part that reduces the position realizes
    /// `closed * (px - entry)` (sign-adjusted for shorts); the rest opens or adds at `px_e8`.
    fn apply_fill(&mut self, is_buy: bool, sz_e8: i128, px_e8: i128) -> FillEffect {
        let signed_fill = if is_buy { sz_e8 } else { -sz_e8 };
        let reduces = self.szi_e8 != 0 && (self.szi_e8 > 0) != (signed_fill > 0);
        let closed = if reduces {
            self.szi_e8.abs().min(sz_e8)
        } else {
            0
        };
        let opened = sz_e8 - closed;
        let mut effect = FillEffect::default();
        if closed > 0 {
            let per_unit = if self.szi_e8 > 0 {
                px_e8 - self.entry_px_e8
            } else {
                self.entry_px_e8 - px_e8
            };
            effect.realized_pnl_e8 = closed.saturating_mul(per_unit) / USD_E8_SCALE_I128;
            effect.closed_entry_notional_e8 =
                closed.saturating_mul(self.entry_px_e8) / USD_E8_SCALE_I128;
            self.szi_e8 += if self.szi_e8 > 0 { -closed } else { closed };
            if self.szi_e8 == 0 {
                self.entry_px_e8 = 0;
            }
        }
        if opened > 0 {
            let old_abs = self.szi_e8.abs();
            let new_abs = old_abs + opened;
            self.entry_px_e8 = (old_abs.saturating_mul(self.entry_px_e8)
                + opened.saturating_mul(px_e8))
                / new_abs;
            self.szi_e8 += if is_buy { opened } else { -opened };
            effect.opened_notional_e8 = opened.saturating_mul(px_e8) / USD_E8_SCALE_I128;
        }
        effect
    }
}

#[derive(Debug, Default)]
struct BookedFills {
    realized_pnl_e8: i128,
    closed_entry_notional_e8: i128,
    opened_notional_e8: i128,
}

/// A signed `/exchange` request, kept for reconciliation if its reply never arrives.
struct SignedRequest {
    payload_json: String,
    nonce: u64,
    expires_after_ms: u64,
    connection_id: B256,
}

/// `"ok"` reply of a signed `/exchange` action.
struct PostedAction {
    response: serde_json::Value,
}

/// Why a POST failed, split by whether the request could have taken effect.
enum PostError {
    /// The request provably did not take effect: never sent, a 4xx, or an explicit `"err"`.
    Refused(DefiExecError),
    /// The request may have reached the venue: timeout, 5xx, or a cut-off or garbled reply.
    Ambiguous(DefiExecError),
}

impl PostError {
    fn into_inner(self) -> DefiExecError {
        match self {
            Self::Refused(e) | Self::Ambiguous(e) => e,
        }
    }
}

/// An order sent without a usable reply (H-C).
#[derive(Debug, Clone)]
struct UnresolvedOrder {
    act: HyperliquidOrderAction,
    asset_id: u32,
    cloid: String,
    connection_id: B256,
    expires_after_ms: u64,
    next_check_mono_ns: u64,
}

#[derive(Debug, Deserialize)]
struct HlExchangeResponse {
    status: String,
    response: serde_json::Value,
}

/// One entry of `/info openOrders` (unused fields ignored).
#[derive(Debug, Deserialize)]
struct HlOpenOrder {
    coin: String,
    oid: u64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct HlClearinghouseWire {
    asset_positions: Vec<HlAssetPositionWire>,
    margin_summary: HlMarginSummaryWire,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct HlMarginSummaryWire {
    account_value: String,
}

#[derive(Debug, Deserialize)]
struct HlAssetPositionWire {
    position: HlPositionWire,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct HlPositionWire {
    coin: String,
    szi: String,
    entry_px: Option<String>,
    position_value: String,
    unrealized_pnl: String,
    margin_used: String,
    leverage: HlLeverageWire,
}

#[derive(Debug, Deserialize)]
struct HlLeverageWire {
    #[serde(rename = "type")]
    kind: String,
    value: u32,
}

/// `/info orderStatus` reply.
#[derive(Debug, Deserialize)]
#[serde(tag = "status")]
enum HlOrderStatusReply {
    #[serde(rename = "order")]
    Order { order: HlOrderStatusEntry },
    #[serde(rename = "unknownOid")]
    UnknownOid,
}

#[derive(Debug, Deserialize)]
struct HlOrderStatusEntry {
    order: HlOrderStatusInfo,
    status: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct HlOrderStatusInfo {
    limit_px: String,
    /// Remaining (unfilled) size.
    sz: String,
    orig_sz: String,
    oid: u64,
}

/// `true` for a cancel error meaning the order is already gone (cancelled, filled, or unknown).
fn is_order_already_gone(err: &str) -> bool {
    err.contains("already canceled") || err.contains("never placed")
}

#[async_trait]
impl DefiExecutor for LiveHyperliquidExecutor {
    async fn simulate(&self, intent: &DefiIntent) -> Result<SimOutcome, DefiExecError> {
        let act = self.expect_hl_action(intent)?;
        let (_, hl_action) = self.build_hl_action(act, None)?;
        hl_action
            .validate()
            .map_err(|e| DefiExecError::InvalidIntent(e.to_string()))?;
        let net = act
            .expected_gross_profit_usd_e8
            .checked_sub(act.estimated_fee_usd_e8)
            .map_err(|e| DefiExecError::InvalidIntent(e.to_string()))?;
        Ok(SimOutcome {
            success: true,
            gas_used: 0,
            simulated_net_profit_usd_e8: net,
            return_data: Bytes::new(),
            revert_reason: None,
        })
    }

    async fn submit(&self, intent: &DefiIntent) -> Result<TxSubmissionAck, DefiExecError> {
        let act = self.expect_hl_action(intent)?;
        let is_order = matches!(act.action, HyperliquidActionKind::PlaceOrder { .. });
        if is_order && self.unresolved.lock().len() >= MAX_UNRESOLVED_ORDERS {
            return Err(DefiExecError::Other(format!(
                "refusing new Hyperliquid order intent_id={}: {MAX_UNRESOLVED_ORDERS} earlier orders still have an unknown outcome",
                act.intent_id
            )));
        }
        let submitted_mono_ns = self.clock.now_mono_ns();
        let nonce = self.next_monotonic_nonce(submitted_mono_ns);
        let cloid = is_order.then(|| cloid_for(nonce, act.intent_id));
        let (asset_id, hl_action) = self.build_hl_action(act, cloid)?;
        let signed = self.sign(&hl_action, nonce)?;
        let ack = TxSubmissionAck {
            intent_id: act.intent_id,
            venue: ExecutionVenue::HyperliquidL1,
            tx_hash: signed.connection_id,
            nonce: Some(signed.nonce),
            submitted_mono_ns,
            provider_name: "hyperliquid-l1".to_string(),
            fill: SubmitFill::Unknown,
        };
        // Only an order carries a client order id, and only the trading account's orders can be
        // looked up: those are the outcomes that can be reconciled when the reply is unusable.
        let reconcilable = cloid.filter(|_| self.trading_user().is_some());

        let response = match self.send(&signed).await {
            Ok(response) => response,
            Err(PostError::Ambiguous(err)) if let Some(cloid) = &reconcilable => {
                self.track_unresolved(act, asset_id, cloid, &signed, submitted_mono_ns, &err);
                return Ok(ack);
            }
            Err(err) => {
                let err = err.into_inner();
                warn!(
                    strategy = %act.strategy_id,
                    intent_id = act.intent_id,
                    error = %err,
                    "Hyperliquid /exchange rejected action"
                );
                return Err(err);
            }
        };

        // Inspect per-order/cancel statuses inside `response.data.statuses` strictly so empty
        // statuses, order-level rejections, resting orders, and partial fills are NEVER silently
        // misreported as full `TxStatus::Confirmed` (C-A & H-E). An `"ok"` reply that cannot be
        // read may hide an executed order, so it is reconciled, never reported rejected (H4).
        let booked = parse_hl_ok_statuses(&response, &hl_action).and_then(|status| {
            self.settle(act, asset_id, status, signed.connection_id)
                .map_err(HlReplyError::Unreadable)
        });
        match booked {
            Ok(fill) => Ok(TxSubmissionAck { fill, ..ack }),
            Err(HlReplyError::Unreadable(err)) if let Some(cloid) = &reconcilable => {
                self.track_unresolved(act, asset_id, cloid, &signed, submitted_mono_ns, &err);
                Ok(ack)
            }
            Err(err) => Err(err.into_inner()),
        }
    }

    async fn poll_outcomes(&self) -> Result<Vec<TxOutcome>, DefiExecError> {
        self.reconcile_unresolved().await;
        let mut q = self.pending_outcomes.lock();
        Ok(std::mem::take(&mut *q))
    }

    /// Cancels every open Hyperliquid order of the trading account and reports success only
    /// once `/info openOrders` shows none (H2). Each of up to [`EMERGENCY_CANCEL_ROUNDS`] rounds
    /// re-reads `openOrders` on every configured perp dex, adds the resting orders acknowledged
    /// to this process, and cancels them in one batch; orders already gone count as cancelled.
    /// Returns `Err` naming the orders and failures left after the last round, or when no
    /// trading account is configured (then only locally tracked orders can be cancelled and the
    /// venue cannot be checked). `_chain` is ignored: Hyperliquid L1 is not an EVM chain.
    async fn emergency_cancel_pending(&self, _chain: ChainId) -> Result<(), DefiExecError> {
        let Some(user) = self.trading_user() else {
            let tracked = self.resting_orders.lock().clone();
            let mut problems = vec![
                "no LiveHyperliquidConfig.account_address (HL_ACCOUNT_ADDRESS, not the API agent signer) or vault_address: venue open orders could not be queried, only locally tracked resting orders were cancelled".to_string(),
            ];
            let cancelled = if tracked.is_empty() {
                0
            } else {
                self.cancel_batch(&tracked, &mut problems).await
            };
            error!(
                targets = tracked.len(),
                cancelled,
                problems = %problems.join("; "),
                "Hyperliquid emergency cancel INCOMPLETE"
            );
            return Err(DefiExecError::Rpc(format!(
                "Hyperliquid emergency cancel incomplete: {}",
                problems.join("; ")
            )));
        };

        let mut cancelled = 0usize;
        let mut targets = BTreeSet::new();
        let mut problems = Vec::new();
        for round in 0..=EMERGENCY_CANCEL_ROUNDS {
            targets = self.resting_orders.lock().clone();
            problems.clear();
            self.collect_venue_open_orders(user, &mut targets, &mut problems)
                .await;
            if targets.is_empty() && problems.is_empty() {
                info!(
                    user = %format!("{user:#x}"),
                    rounds = round,
                    cancelled,
                    "Hyperliquid emergency cancel verified: the venue shows no open orders"
                );
                return Ok(());
            }
            // The last pass only verifies the previous round's cancels.
            if round == EMERGENCY_CANCEL_ROUNDS {
                break;
            }
            if !targets.is_empty() {
                cancelled += self.cancel_batch(&targets, &mut problems).await;
            }
            tokio::time::sleep(EMERGENCY_CANCEL_VERIFY_PAUSE).await;
        }

        let still_open: Vec<String> = targets
            .iter()
            .map(|(asset, oid)| format!("asset={asset} oid={oid}"))
            .collect();
        error!(
            user = %format!("{user:#x}"),
            rounds = EMERGENCY_CANCEL_ROUNDS,
            cancelled,
            still_open = %still_open.join(", "),
            problems = %problems.join("; "),
            "Hyperliquid emergency cancel INCOMPLETE"
        );
        Err(DefiExecError::Rpc(format!(
            "Hyperliquid emergency cancel incomplete after {EMERGENCY_CANCEL_ROUNDS} rounds: still open [{}]; {}",
            still_open.join(", "),
            problems.join("; ")
        )))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct HlFillInfo {
    oid: u64,
    total_sz: String,
    avg_px: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ParsedHlStatus {
    Confirmed {
        charge_fee: bool,
        fills: Vec<HlFillInfo>,
        detail: Option<String>,
    },
    Resting {
        oid: u64,
    },
    PartialFill {
        oid: u64,
        filled_sz_raw: String,
        filled_sz_e8: i64,
        expected_sz_e8: i64,
        avg_px: String,
    },
    /// Reconciled order that ended without any fill.
    Unfilled {
        reason: String,
    },
}

/// Why an `"ok"` `/exchange` reply could not be booked.
enum HlReplyError {
    /// The venue refused the action in a per-item status (`{"error": ...}`): nothing executed.
    Refused(DefiExecError),
    /// The reply could not be read (missing, empty or unrecognized statuses, a malformed fill):
    /// the action may have executed (H4).
    Unreadable(DefiExecError),
}

impl HlReplyError {
    fn into_inner(self) -> DefiExecError {
        match self {
            Self::Refused(e) | Self::Unreadable(e) => e,
        }
    }
}

/// Parses `response.data.statuses` from an `"status": "ok"` Hyperliquid `/exchange` response.
///
/// Safety invariants (C-A & H-E):
/// - Order and cancel responses MUST contain a non-empty `response.data.statuses` array;
///   missing or empty `statuses` fails loudly (NEVER treated as success!).
/// - `resting` is NEVER reported as `Confirmed`.
/// - `filled.totalSz` is parsed in exact `1e-8` integer scale and checked against the wire
///   order size so partial IOC fills are explicitly reported rather than misreported as full fills.
fn parse_hl_ok_statuses(
    response: &serde_json::Value,
    hl_action: &HlExchangeAction,
) -> Result<ParsedHlStatus, HlReplyError> {
    let unreadable = |msg: String| HlReplyError::Unreadable(DefiExecError::Rpc(msg));
    let refused = |msg: String| HlReplyError::Refused(DefiExecError::Rpc(msg));
    let statuses_opt = response
        .get("data")
        .and_then(|d| d.get("statuses"))
        .and_then(|s| s.as_array());

    match hl_action {
        // `submit` builds actions from `HyperliquidActionKind`, which has no scheduleCancel;
        // `arm_scheduled_cancel` / `disarm_scheduled_cancel` post it without this parser.
        HlExchangeAction::ScheduleCancel { .. } => Err(HlReplyError::Refused(
            DefiExecError::InvalidIntent(
                "scheduleCancel is not a strategy action; use arm_scheduled_cancel".into(),
            ),
        )),
        HlExchangeAction::UpdateLeverage { .. } | HlExchangeAction::UpdateIsolatedMargin { .. } => {
            // `updateLeverage` / `updateIsolatedMargin` normally return `{"type": "default"}`.
            if let Some(statuses) = statuses_opt {
                if statuses.is_empty() {
                    return Err(unreadable(
                        "Hyperliquid response contained empty data.statuses array".into(),
                    ));
                }
                for item in statuses {
                    if let Some(err_msg) = item.get("error").and_then(|e| e.as_str()) {
                        return Err(refused(format!(
                            "Hyperliquid margin/leverage action rejected: {err_msg}"
                        )));
                    }
                }
            }
            Ok(ParsedHlStatus::Confirmed {
                charge_fee: false,
                fills: Vec::new(),
                detail: None,
            })
        }
        HlExchangeAction::Cancel { .. } => {
            let statuses = statuses_opt.ok_or_else(|| {
                unreadable("Hyperliquid cancel response missing required data.statuses array".into())
            })?;
            if statuses.is_empty() {
                return Err(unreadable(
                    "Hyperliquid cancel response returned empty data.statuses array".into(),
                ));
            }
            let mut details = Vec::with_capacity(statuses.len());
            for item in statuses {
                if let Some(err_msg) = item.get("error").and_then(|e| e.as_str()) {
                    return Err(refused(format!("Hyperliquid cancel rejected: {err_msg}")));
                }
                match item.as_str() {
                    Some(s) => details.push(s.to_string()),
                    None => {
                        return Err(unreadable(format!(
                            "Hyperliquid cancel returned unrecognized status item: {item}"
                        )));
                    }
                }
            }
            Ok(ParsedHlStatus::Confirmed {
                charge_fee: false,
                fills: Vec::new(),
                detail: Some(details.join("; ")),
            })
        }
        HlExchangeAction::Order { orders, .. } => {
            let statuses = statuses_opt.ok_or_else(|| {
                unreadable("Hyperliquid order response missing required data.statuses array".into())
            })?;
            if statuses.is_empty() {
                return Err(unreadable(
                    "Hyperliquid order response returned empty data.statuses array".into(),
                ));
            }
            let expected_sz_e8 = orders
                .first()
                .and_then(|o| parse_fixed_e8(o.s.as_bytes()))
                .filter(|&v| v > 0)
                .ok_or_else(|| {
                    HlReplyError::Unreadable(DefiExecError::InvalidIntent(
                        "Hyperliquid order action missing positive wire size".into(),
                    ))
                })?;

            // Inspect every status item; fail loudly on any error or unrecognized item.
            let mut full_fill_details = Vec::new();
            let mut full_fills = Vec::new();
            let mut partial_fill: Option<ParsedHlStatus> = None;
            let mut resting_oid: Option<u64> = None;

            for item in statuses {
                if let Some(err_msg) = item.get("error").and_then(|e| e.as_str()) {
                    return Err(refused(format!("Hyperliquid order rejected: {err_msg}")));
                }
                if let Some(fill_obj) = item.get("filled") {
                    let oid = fill_obj.get("oid").and_then(|v| v.as_u64()).ok_or_else(|| {
                        unreadable(format!(
                            "Hyperliquid filled status missing numeric oid: {fill_obj}"
                        ))
                    })?;
                    let total_sz = fill_obj
                        .get("totalSz")
                        .and_then(|v| v.as_str())
                        .ok_or_else(|| {
                            unreadable(format!(
                                "Hyperliquid filled status missing totalSz: {fill_obj}"
                            ))
                        })?;
                    let filled_sz_e8 = parse_fixed_e8(total_sz.as_bytes())
                        .filter(|&v| v > 0)
                        .ok_or_else(|| {
                            unreadable(format!(
                                "Hyperliquid filled status has invalid totalSz='{total_sz}'"
                            ))
                        })?;
                    let avg_px = fill_obj
                        .get("avgPx")
                        .and_then(|v| v.as_str())
                        .ok_or_else(|| {
                            unreadable(format!(
                                "Hyperliquid filled status missing avgPx: {fill_obj}"
                            ))
                        })?;
                    if filled_sz_e8 < expected_sz_e8 {
                        partial_fill = Some(ParsedHlStatus::PartialFill {
                            oid,
                            filled_sz_raw: total_sz.to_string(),
                            filled_sz_e8,
                            expected_sz_e8,
                            avg_px: avg_px.to_string(),
                        });
                    } else {
                        full_fill_details.push(format!("filled oid={oid} sz={total_sz} px={avg_px}"));
                        full_fills.push(HlFillInfo {
                            oid,
                            total_sz: total_sz.to_string(),
                            avg_px: avg_px.to_string(),
                        });
                    }
                } else if let Some(rest_obj) = item.get("resting") {
                    let oid = rest_obj.get("oid").and_then(|v| v.as_u64()).ok_or_else(|| {
                        unreadable(format!(
                            "Hyperliquid resting status missing numeric oid: {rest_obj}"
                        ))
                    })?;
                    resting_oid = Some(oid);
                } else {
                    return Err(unreadable(format!(
                        "Hyperliquid order returned unrecognized status item: {item}"
                    )));
                }
            }

            if let Some(pf) = partial_fill {
                return Ok(pf);
            }
            if let Some(oid) = resting_oid {
                return Ok(ParsedHlStatus::Resting { oid });
            }
            if full_fill_details.is_empty() {
                return Err(unreadable(
                    "Hyperliquid order response contained no filled or resting status".into(),
                ));
            }
            Ok(ParsedHlStatus::Confirmed {
                charge_fee: true,
                fills: full_fills,
                detail: Some(full_fill_details.join("; ")),
            })
        }
    }
}

/// Parses the per-cancel statuses of a batched `cancel` reply: `Ok(())` for `"success"`,
/// `Err(message)` otherwise. Missing entries are reported as errors.
fn parse_cancel_statuses(response: &serde_json::Value, expected: usize) -> Vec<Result<(), String>> {
    let statuses = response
        .get("data")
        .and_then(|d| d.get("statuses"))
        .and_then(|s| s.as_array());
    (0..expected)
        .map(|idx| match statuses.and_then(|s| s.get(idx)) {
            Some(item) if item.as_str() == Some("success") => Ok(()),
            Some(item) => Err(item
                .get("error")
                .and_then(|e| e.as_str())
                .map(ToString::to_string)
                .unwrap_or_else(|| item.to_string())),
            None => Err(format!("missing cancel status at index {idx}")),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_primitives::{Signature, U256, address};
    use alloy_sol_types::SolStruct;
    use mm_defi_core::{DefiRiskGuard, DefiRiskLimits, GuardedDefiExecutor};
    use mm_defi_evm::protocols::hyperliquid::{
        Agent, HlExchangeRequest, compute_connection_id, hyperliquid_l1_domain,
    };
    use mm_defi_core::ChainId;
    use mm_defi_evm::protocols::hyperliquid::HlCancelWire;
    use wiremock::matchers::{body_string_contains, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    const TEST_KEY_0: &str = "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80";
    const TEST_ADDR_0: Address = address!("0xf39Fd6e51aad88F6F4ce6aB8827279cffFb92266");

    fn sample_hl_intent(intent_id: u64) -> DefiIntent {
        DefiIntent::HyperliquidAction(HyperliquidOrderAction {
            intent_id,
            strategy_id: "hip3_cross_dex".into(),
            action: HyperliquidActionKind::PlaceOrder {
                dex: "xyz".into(),
                coin: "NVDA".into(),
                is_buy: true,
                price_e8: 128_65000000,
                size_e8: 4_00000000,
                post_only: false,
                reduce_only: false,
            },
            expected_gross_profit_usd_e8: UsdE8::from_dollars(4),
            estimated_fee_usd_e8: UsdE8::from_cents(25),
            notional_usd_e8: UsdE8::from_cents(51_460), // $514.60
            slippage_bps: Some(10),
            max_valid_mono_ns: 0,
            is_inventory_expanding: true,
            is_risk_reducing: false,
        })
    }

    #[tokio::test]
    async fn live_hyperliquid_executor_signs_eip712_payload_monotonically_and_parses_fill_and_rejection()
    {
        let server = MockServer::start().await;

        // 1st POST: filled order
        Mock::given(method("POST"))
            .and(path("/exchange"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "status": "ok",
                "response": {
                    "type": "order",
                    "data": {
                        "statuses": [
                            { "filled": { "totalSz": "4", "avgPx": "128.65", "oid": 554433 } }
                        ]
                    }
                }
            })))
            .up_to_n_times(1)
            .mount(&server)
            .await;

        // 2nd POST: resting order
        Mock::given(method("POST"))
            .and(path("/exchange"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "status": "ok",
                "response": {
                    "type": "order",
                    "data": {
                        "statuses": [
                            { "resting": { "oid": 554434 } }
                        ]
                    }
                }
            })))
            .up_to_n_times(1)
            .mount(&server)
            .await;

        // 3rd POST: partial fill (1.5 of 4.0) MUST NOT be reported as Confirmed (H-E)
        Mock::given(method("POST"))
            .and(path("/exchange"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "status": "ok",
                "response": {
                    "type": "order",
                    "data": {
                        "statuses": [
                            { "filled": { "totalSz": "1.5", "avgPx": "128.65", "oid": 554435 } }
                        ]
                    }
                }
            })))
            .up_to_n_times(1)
            .mount(&server)
            .await;

        // 4th POST: empty statuses MUST fail loudly (never treated as success!)
        Mock::given(method("POST"))
            .and(path("/exchange"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "status": "ok",
                "response": {
                    "type": "order",
                    "data": {
                        "statuses": []
                    }
                }
            })))
            .up_to_n_times(1)
            .mount(&server)
            .await;

        // 5th POST: order-level ALO rejection MUST fail loudly
        Mock::given(method("POST"))
            .and(path("/exchange"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "status": "ok",
                "response": {
                    "type": "order",
                    "data": {
                        "statuses": [
                            { "error": "Post only order would have immediately matched" }
                        ]
                    }
                }
            })))
            .mount(&server)
            .await;

        let clock = MonotonicClock::new();
        let signer = Arc::new(LocalEvmSigner::from_hex_key(TEST_KEY_0, Some(TEST_ADDR_0)).unwrap());
        let cfg = LiveHyperliquidConfig {
            exchange_url: format!("{}/exchange", server.uri()),
            is_mainnet: true,
            request_timeout: Duration::from_secs(2),
            ..LiveHyperliquidConfig::default()
        }
        .with_asset("xyz", "NVDA", 110_002, 2);

        let exec = LiveHyperliquidExecutor::new(cfg, signer, clock).unwrap();
        let guard = Arc::new(Mutex::new(DefiRiskGuard::new(DefiRiskLimits::default())));
        guard
            .lock()
            .record_venue_heartbeat(ExecutionVenue::HyperliquidL1, clock.now_mono_ns());
        let guarded = GuardedDefiExecutor::new(exec, Arc::clone(&guard), clock);

        // Submit #1 (full fill), #2 (resting), and #3 (partial fill)
        let ack1 = guarded.submit(&sample_hl_intent(101)).await.unwrap();
        let ack2 = guarded.submit(&sample_hl_intent(102)).await.unwrap();
        let ack3 = guarded.submit(&sample_hl_intent(103)).await.unwrap();
        assert_eq!(ack1.venue, ExecutionVenue::HyperliquidL1);
        assert_eq!(ack1.intent_id, 101);
        assert_eq!(ack2.intent_id, 102);
        assert_eq!(ack3.intent_id, 103);
        // Nonces MUST be strictly monotonic!
        assert!(ack2.nonce.unwrap() > ack1.nonce.unwrap());
        assert!(ack3.nonce.unwrap() > ack2.nonce.unwrap());

        // Poll outcomes:
        // - #1 full fill -> Confirmed with honest fee-only realized PnL
        // - #2 resting -> Rejected (NEVER Confirmed! Prevents C-A naked hedge)
        // - #3 partial fill -> Rejected with partial_fill detail (NEVER misreported as full Confirmed! H-E)
        let outcomes = guarded.poll_outcomes().await.unwrap();
        assert_eq!(outcomes.len(), 3);
        assert_eq!(outcomes[0].intent_id, 101);
        assert_eq!(outcomes[0].venue, ExecutionVenue::HyperliquidL1);
        assert_eq!(outcomes[0].status, TxStatus::Confirmed);
        assert_eq!(outcomes[0].realized_pnl_usd_e8, UsdE8::from_cents(-25));
        assert!(outcomes[0].reason.as_deref().unwrap().contains("554433"));

        assert_eq!(outcomes[1].intent_id, 102);
        assert!(
            matches!(&outcomes[1].status, TxStatus::Rejected { reason } if reason.contains("resting_not_filled") && reason.contains("554434")),
            "resting order MUST NOT report Confirmed, got {:?}",
            outcomes[1].status
        );
        assert_eq!(outcomes[1].realized_pnl_usd_e8, UsdE8::ZERO);

        assert_eq!(outcomes[2].intent_id, 103);
        assert!(
            matches!(&outcomes[2].status, TxStatus::Rejected { reason } if reason.contains("partial_fill") && reason.contains("1.5")),
            "partial IOC fill MUST NOT report full Confirmed, got {:?}",
            outcomes[2].status
        );

        // Submit #4 (empty statuses) -> fails loudly & rolls back inventory reservation!
        let inv_before = guard.lock().open_inventory_usd_e8();
        let empty_err = guarded.submit(&sample_hl_intent(104)).await.unwrap_err();
        assert!(
            empty_err.to_string().contains("empty data.statuses"),
            "expected empty statuses error, got: {empty_err}"
        );
        assert_eq!(guard.lock().open_inventory_usd_e8(), inv_before);

        // Submit #5 (order-level rejection) -> fails loudly & rolls back inventory reservation!
        let err = guarded.submit(&sample_hl_intent(105)).await.unwrap_err();
        assert!(err.to_string().contains("Post only order would have immediately matched"));
        assert_eq!(guard.lock().open_inventory_usd_e8(), inv_before);

        // Cryptographically verify the actual signed JSON payload sent to wiremock!
        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 5);
        let req0: HlExchangeRequest = serde_json::from_slice(&requests[0].body).unwrap();
        assert_eq!(req0.nonce, ack1.nonce.unwrap());
        let conn_id = compute_connection_id(&req0.action, req0.vault_address, req0.nonce, req0.expires_after).unwrap();
        let agent = Agent {
            source: "a".to_string(),
            connectionId: conn_id,
        };
        let digest = agent.eip712_signing_hash(&hyperliquid_l1_domain());
        let r = U256::from_str_radix(req0.signature.r.strip_prefix("0x").unwrap(), 16).unwrap();
        let s = U256::from_str_radix(req0.signature.s.strip_prefix("0x").unwrap(), 16).unwrap();
        assert!(matches!(req0.signature.v, 27 | 28));
        let sig = Signature::new(r, s, req0.signature.v == 28);
        let recovered = sig.recover_address_from_prehash(&digest).unwrap();
        assert_eq!(recovered, TEST_ADDR_0);
    }

    const ACCOUNT: Address = address!("0x1111111111111111111111111111111111111111");

    fn hl_action(intent_id: u64, action: HyperliquidActionKind, risk_reducing: bool) -> DefiIntent {
        DefiIntent::HyperliquidAction(HyperliquidOrderAction {
            intent_id,
            strategy_id: "canary".into(),
            action,
            expected_gross_profit_usd_e8: UsdE8::from_dollars(4),
            estimated_fee_usd_e8: UsdE8::from_cents(25),
            notional_usd_e8: UsdE8::from_cents(51_460),
            slippage_bps: Some(10),
            max_valid_mono_ns: 0,
            is_inventory_expanding: !risk_reducing,
            is_risk_reducing: risk_reducing,
        })
    }

    fn place(price_e8: i64, size_e8: i64, is_buy: bool, reduce_only: bool) -> HyperliquidActionKind {
        HyperliquidActionKind::PlaceOrder {
            dex: "xyz".into(),
            coin: "NVDA".into(),
            is_buy,
            price_e8,
            size_e8,
            post_only: true,
            reduce_only,
        }
    }

    fn executor(server: &MockServer, account: Option<Address>) -> LiveHyperliquidExecutor {
        let cfg = LiveHyperliquidConfig {
            exchange_url: format!("{}/exchange", server.uri()),
            info_url: format!("{}/info", server.uri()),
            account_address: account,
            request_timeout: Duration::from_secs(2),
            ..LiveHyperliquidConfig::default()
        }
        .with_asset("xyz", "NVDA", 110_002, 2);
        let signer = Arc::new(LocalEvmSigner::from_hex_key(TEST_KEY_0, Some(TEST_ADDR_0)).unwrap());
        LiveHyperliquidExecutor::new(cfg, signer, MonotonicClock::new()).unwrap()
    }

    fn ok_statuses(statuses: serde_json::Value) -> ResponseTemplate {
        ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "status": "ok",
            "response": { "type": "order", "data": { "statuses": statuses } }
        }))
    }

    async fn exchange_actions(server: &MockServer) -> Vec<HlExchangeAction> {
        server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .filter(|r| r.url.path() == "/exchange")
            .map(|r| serde_json::from_slice::<HlExchangeRequest>(&r.body).unwrap().action)
            .collect()
    }

    #[test]
    fn defaults_use_the_spike_free_api_ui_host() {
        let cfg = LiveHyperliquidConfig::default();
        assert_eq!(cfg.exchange_url, "https://api-ui.hyperliquid.xyz/exchange");
        assert_eq!(cfg.info_url, "https://api-ui.hyperliquid.xyz/info");
    }

    #[tokio::test]
    async fn emergency_cancel_cancels_every_open_order_from_info_and_local_tracking() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/exchange"))
            .and(body_string_contains(r#""type":"order""#))
            .respond_with(ok_statuses(serde_json::json!([{ "resting": { "oid": 700 } }])))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/info"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([
                { "coin": "xyz:NVDA", "limitPx": "128.0", "oid": 111, "side": "B", "sz": "1.0", "timestamp": 1 },
                { "coin": "xyz:NVDA", "limitPx": "129.0", "oid": 222, "side": "A", "sz": "1.0", "timestamp": 2 }
            ])))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        // After the cancel the venue shows no open orders.
        Mock::given(method("POST"))
            .and(path("/info"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([])))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/exchange"))
            .and(body_string_contains(r#""type":"cancel""#))
            .respond_with(ok_statuses(serde_json::json!([
                "success",
                "success",
                { "error": "Order was never placed, already canceled, or filled. asset=110002" }
            ])))
            .mount(&server)
            .await;

        let exec = executor(&server, Some(ACCOUNT));
        exec.submit(&hl_action(1, place(128_65000000, 4_00000000, true, false), false))
            .await
            .unwrap();
        assert_eq!(exec.tracked_resting_orders(), vec![(110_002, 700)]);

        exec.emergency_cancel_pending(ChainId::Ethereum).await.unwrap();

        let actions = exchange_actions(&server).await;
        assert_eq!(
            actions.last().unwrap(),
            &HlExchangeAction::Cancel {
                cancels: vec![
                    HlCancelWire { a: 110_002, o: 111 },
                    HlCancelWire { a: 110_002, o: 222 },
                    HlCancelWire { a: 110_002, o: 700 },
                ]
            }
        );
        assert!(exec.tracked_resting_orders().is_empty());

        // /info is queried for the trading account, never the API agent signer.
        let info_req = server
            .received_requests()
            .await
            .unwrap()
            .into_iter()
            .find(|r| r.url.path() == "/info")
            .unwrap();
        let info_body: serde_json::Value = serde_json::from_slice(&info_req.body).unwrap();
        assert_eq!(info_body["type"], "openOrders");
        assert_eq!(info_body["user"], format!("{ACCOUNT:#x}"));
        assert_eq!(info_body["dex"], "xyz");
    }

    #[tokio::test]
    async fn emergency_cancel_fails_loudly_instead_of_returning_a_silent_ok() {
        // No trading account configured: error, and nothing is sent.
        let server = MockServer::start().await;
        let exec = executor(&server, None);
        let err = exec.emergency_cancel_pending(ChainId::Ethereum).await.unwrap_err();
        assert!(err.to_string().contains("account_address"), "{err}");
        assert!(server.received_requests().await.unwrap().is_empty());

        // /info unavailable: locally tracked orders are still cancelled, but the call errors.
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/exchange"))
            .and(body_string_contains(r#""type":"order""#))
            .respond_with(ok_statuses(serde_json::json!([{ "resting": { "oid": 900 } }])))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/info"))
            .respond_with(ResponseTemplate::new(503))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/exchange"))
            .and(body_string_contains(r#""type":"cancel""#))
            .respond_with(ok_statuses(serde_json::json!(["success"])))
            .mount(&server)
            .await;
        let exec = executor(&server, Some(ACCOUNT));
        exec.submit(&hl_action(1, place(128_65000000, 4_00000000, true, false), false))
            .await
            .unwrap();
        let err = exec.emergency_cancel_pending(ChainId::Ethereum).await.unwrap_err();
        assert!(err.to_string().contains("openOrders"), "{err}");
        assert_eq!(
            exchange_actions(&server).await.last().unwrap(),
            &HlExchangeAction::Cancel {
                cancels: vec![HlCancelWire { a: 110_002, o: 900 }]
            }
        );
    }

    #[tokio::test]
    async fn orders_are_quantized_and_missing_metadata_fails_before_sending()
     {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/exchange"))
            .respond_with(ok_statuses(serde_json::json!([{ "resting": { "oid": 1 } }])))
            .mount(&server)
            .await;
        let exec = executor(&server, Some(ACCOUNT));

        // szDecimals = 2: 5 sig figs / 4 decimals, buy rounds down; size floors to 2 decimals.
        exec.submit(&hl_action(1, place(128_67890000, 4_56789000, true, false), false))
            .await
            .unwrap();
        let HlExchangeAction::Order { orders, .. } = &exchange_actions(&server).await[0] else {
            panic!("expected order action");
        };
        assert_eq!((orders[0].p.as_str(), orders[0].s.as_str()), ("128.67", "4.56"));

        // Asset registered without szDecimals: refused locally.
        let mut cfg = LiveHyperliquidConfig {
            exchange_url: format!("{}/exchange", server.uri()),
            ..LiveHyperliquidConfig::default()
        };
        cfg.asset_ids.insert(("xyz".into(), "NVDA".into()), 110_002);
        let signer = Arc::new(LocalEvmSigner::from_hex_key(TEST_KEY_0, Some(TEST_ADDR_0)).unwrap());
        let no_meta = LiveHyperliquidExecutor::new(cfg, signer, MonotonicClock::new()).unwrap();
        let err = no_meta
            .submit(&hl_action(2, place(128_65000000, 4_00000000, true, false), false))
            .await
            .unwrap_err();
        assert!(matches!(err, DefiExecError::InvalidIntent(_)), "{err}");

        assert_eq!(exchange_actions(&server).await.len(), 1);
    }

    #[tokio::test]
    async fn emergency_cancel_without_an_account_still_cancels_locally_tracked_orders() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/exchange"))
            .and(body_string_contains(r#""type":"order""#))
            .respond_with(ok_statuses(
                serde_json::json!([{ "resting": { "oid": 901 } }]),
            ))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/exchange"))
            .and(body_string_contains(r#""type":"cancel""#))
            .respond_with(ok_statuses(serde_json::json!(["success"])))
            .mount(&server)
            .await;
        let exec = executor(&server, None);
        exec.submit(&hl_action(
            1,
            place(128_65000000, 4_00000000, true, false),
            false,
        ))
        .await
        .unwrap();

        let err = exec
            .emergency_cancel_pending(ChainId::Ethereum)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("account_address"), "{err}");
        assert_eq!(
            exchange_actions(&server).await.last().unwrap(),
            &HlExchangeAction::Cancel {
                cancels: vec![HlCancelWire { a: 110_002, o: 901 }]
            },
            "the order this process placed is cancelled even without a trading account"
        );
        assert!(exec.tracked_resting_orders().is_empty());
        let info_queries = server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .filter(|r| r.url.path() == "/info")
            .count();
        assert_eq!(
            info_queries, 0,
            "no account: /info openOrders cannot be queried"
        );
    }

    #[tokio::test]
    async fn partial_closing_fill_books_its_fee_and_releases_inventory_in_the_risk_guard() {
        let server = MockServer::start().await;
        // 1st order: opening IOC fully filled 4 @ 128.65.
        Mock::given(method("POST"))
            .and(path("/exchange"))
            .respond_with(ok_statuses(serde_json::json!([
                { "filled": { "totalSz": "4", "avgPx": "128.65", "oid": 11 } }
            ])))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        // 2nd order: reduce-only close only fills 1.5 of 4.
        Mock::given(method("POST"))
            .and(path("/exchange"))
            .respond_with(ok_statuses(serde_json::json!([
                { "filled": { "totalSz": "1.5", "avgPx": "128.65", "oid": 12 } }
            ])))
            .mount(&server)
            .await;
        let clock = MonotonicClock::new();
        let guard = Arc::new(Mutex::new(DefiRiskGuard::new(DefiRiskLimits::default())));
        guard
            .lock()
            .record_venue_heartbeat(ExecutionVenue::HyperliquidL1, clock.now_mono_ns());
        let guarded =
            GuardedDefiExecutor::new(executor(&server, Some(ACCOUNT)), Arc::clone(&guard), clock);

        guarded
            .submit(&hl_action(
                1,
                place(128_65000000, 4_00000000, true, false),
                false,
            ))
            .await
            .unwrap();
        guarded.poll_outcomes().await.unwrap();
        assert_eq!(
            guard.lock().open_inventory_usd_e8(),
            UsdE8::from_cents(51_460)
        );
        assert_eq!(guard.lock().daily_realized_pnl_e8(), UsdE8::from_cents(-25));

        guarded
            .submit(&hl_action(
                2,
                place(128_65000000, 4_00000000, false, true),
                true,
            ))
            .await
            .unwrap();
        let outcomes = guarded.poll_outcomes().await.unwrap();
        assert!(
            matches!(&outcomes[0].status, TxStatus::Rejected { reason } if reason.contains("partial_fill")),
            "a partial fill is never Confirmed, got {:?}",
            outcomes[0].status
        );

        // 1.5 x 128.65 = $192.975 released; fee 25c x 1.5/4 = 9.375c booked as realized loss.
        // Fees are trading costs in the loss cap, never gas: the gas budget stays untouched.
        let g = guard.lock();
        assert_eq!(
            g.open_inventory_usd_e8(),
            UsdE8(51_460_000_000 - 19_297_500_000)
        );
        assert_eq!(g.daily_realized_pnl_e8(), UsdE8(-25_000_000 - 9_375_000));
        assert_eq!(g.daily_gas_burn_usd_e8(), UsdE8::ZERO);
    }

    #[tokio::test]
    async fn closing_fill_releases_open_inventory_in_the_risk_guard() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/exchange"))
            .respond_with(ok_statuses(serde_json::json!([
                { "filled": { "totalSz": "4", "avgPx": "128.65", "oid": 5 } }
            ])))
            .mount(&server)
            .await;
        let clock = MonotonicClock::new();
        let guard = Arc::new(Mutex::new(DefiRiskGuard::new(DefiRiskLimits::default())));
        guard
            .lock()
            .record_venue_heartbeat(ExecutionVenue::HyperliquidL1, clock.now_mono_ns());
        let guarded = GuardedDefiExecutor::new(executor(&server, Some(ACCOUNT)), Arc::clone(&guard), clock);

        // Opening fill: the guard reserved $514.60 of inventory at submit.
        guarded
            .submit(&hl_action(1, place(128_65000000, 4_00000000, true, false), false))
            .await
            .unwrap();
        guarded.poll_outcomes().await.unwrap();
        assert_eq!(guard.lock().open_inventory_usd_e8(), UsdE8::from_cents(51_460));

        // Reduce-only closing fill of 4 @ 128.65 releases exactly that inventory.
        guarded
            .submit(&hl_action(2, place(128_65000000, 4_00000000, false, true), true))
            .await
            .unwrap();
        let outcomes = guarded.poll_outcomes().await.unwrap();
        assert_eq!(outcomes[0].inventory_delta_usd_e8, UsdE8::from_cents(-51_460));
        assert_eq!(guard.lock().open_inventory_usd_e8(), UsdE8::ZERO);
    }

    #[tokio::test]
    async fn scheduled_cancel_arms_a_future_deadline_and_rejects_short_leads() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/exchange"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "status": "ok", "response": { "type": "default" }
            })))
            .mount(&server)
            .await;
        let exec = executor(&server, Some(ACCOUNT));
        let now_ms = exec.wall_ms(exec.clock.now_mono_ns());

        let time = exec.arm_scheduled_cancel(Duration::from_secs(15)).await.unwrap();
        assert!((now_ms + 14_000..=now_ms + 16_000).contains(&time), "{time} vs {now_ms}");
        assert!(exec.arm_scheduled_cancel(Duration::from_secs(1)).await.is_err());
        exec.disarm_scheduled_cancel().await.unwrap();

        assert_eq!(
            exchange_actions(&server).await,
            vec![
                HlExchangeAction::ScheduleCancel { time: Some(time) },
                HlExchangeAction::ScheduleCancel { time: None },
            ]
        );
    }

    fn ioc(price_e8: i64, size_e8: i64, is_buy: bool, reduce_only: bool) -> HyperliquidActionKind {
        HyperliquidActionKind::PlaceOrder {
            dex: "xyz".into(),
            coin: "NVDA".into(),
            is_buy,
            price_e8,
            size_e8,
            post_only: false,
            reduce_only,
        }
    }

    fn fill(sz: &str, px: &str, oid: u64) -> ResponseTemplate {
        ok_statuses(serde_json::json!([{ "filled": { "totalSz": sz, "avgPx": px, "oid": oid } }]))
    }

    fn live_guard(clock: MonotonicClock) -> Arc<Mutex<DefiRiskGuard>> {
        let guard = Arc::new(Mutex::new(DefiRiskGuard::new(DefiRiskLimits::default())));
        guard
            .lock()
            .record_venue_heartbeat(ExecutionVenue::HyperliquidL1, clock.now_mono_ns());
        guard
    }

    /// `clearinghouseState` reply with one xyz:NVDA position.
    fn clearinghouse(szi: &str, entry_px: &str, position_value: &str, upnl: &str) -> ResponseTemplate {
        ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "assetPositions": [{
                "type": "oneWay",
                "position": {
                    "coin": "xyz:NVDA",
                    "szi": szi,
                    "entryPx": entry_px,
                    "positionValue": position_value,
                    "unrealizedPnl": upnl,
                    "marginUsed": "128.0",
                    "returnOnEquity": "0.03",
                    "liquidationPx": null,
                    "maxLeverage": 10,
                    "cumFunding": { "allTime": "0.0", "sinceChange": "0.0", "sinceOpen": "0.0" },
                    "leverage": { "type": "isolated", "value": 2, "rawUsd": "-128.0" }
                }
            }],
            "marginSummary": { "accountValue": "1000.5", "totalNtlPos": "256.0", "totalRawUsd": "744.5", "totalMarginUsed": "128.0" },
            "crossMarginSummary": { "accountValue": "1000.5", "totalNtlPos": "0.0", "totalRawUsd": "1000.5", "totalMarginUsed": "0.0" },
            "crossMaintenanceMarginUsed": "0.0",
            "withdrawable": "872.5",
            "time": 1_796_814_777_000u64
        }))
    }

    #[tokio::test]
    async fn closing_a_losing_position_books_its_price_loss_and_trips_the_35_dollar_cap() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/exchange"))
            .respond_with(fill("4", "128.65", 1))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/exchange"))
            .respond_with(fill("4", "119", 2))
            .mount(&server)
            .await;
        let clock = MonotonicClock::new();
        let guard = live_guard(clock);
        let guarded =
            GuardedDefiExecutor::new(executor(&server, Some(ACCOUNT)), Arc::clone(&guard), clock);

        guarded
            .submit(&hl_action(1, ioc(128_65000000, 4_00000000, true, false), false))
            .await
            .unwrap();
        guarded.poll_outcomes().await.unwrap();
        assert!(!guard.lock().is_halted());

        // Closing 4 @ 119 against a 128.65 entry loses 4 x 9.65 = $38.60, plus the 25c fee.
        guarded
            .submit(&hl_action(2, ioc(119_00000000, 4_00000000, false, true), true))
            .await
            .unwrap();
        let outcomes = guarded.poll_outcomes().await.unwrap();
        assert_eq!(outcomes[0].realized_pnl_usd_e8, UsdE8(-3_860_000_000 - 25_000_000));
        let g = guard.lock();
        assert!(g.is_halted(), "a $38.85 realized loss must trip the $35 daily cap");
        assert_eq!(g.open_inventory_usd_e8(), UsdE8::ZERO);
    }

    #[tokio::test]
    async fn venue_positions_are_marked_to_market_and_seed_the_entry_price_after_a_restart() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/info"))
            .and(body_string_contains("clearinghouseState"))
            .respond_with(clearinghouse("-2.0", "130.0", "256.0", "4.0"))
            .mount(&server)
            .await;
        // A short opened by an earlier process is bought back at 128: +$4 of price PnL.
        Mock::given(method("POST"))
            .and(path("/exchange"))
            .respond_with(fill("2", "128", 9))
            .mount(&server)
            .await;
        let exec = executor(&server, Some(ACCOUNT));

        let state = exec.fetch_clearinghouse_state(ACCOUNT, "xyz").await.unwrap();
        assert_eq!(state.account_value_usd_e8, 100_050_000_000);
        assert_eq!(state.total_unrealized_pnl_usd_e8(), 4_00000000);
        let pos = &state.positions[0];
        assert_eq!(
            (pos.asset_id, pos.szi_e8, pos.entry_px_e8, pos.mark_px_e8()),
            (Some(110_002), -2_00000000, 130_00000000, Some(128_00000000))
        );
        assert_eq!((pos.leverage_type.as_str(), pos.leverage), ("isolated", 2));

        exec.submit(&hl_action(1, ioc(128_00000000, 2_00000000, true, true), true))
            .await
            .unwrap();
        let outcomes = exec.poll_outcomes().await.unwrap();
        assert_eq!(outcomes[0].realized_pnl_usd_e8, UsdE8(4_00000000 - 25_000_000));

        let info_body: serde_json::Value = server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .find(|r| r.url.path() == "/info")
            .map(|r| serde_json::from_slice(&r.body).unwrap())
            .unwrap();
        assert_eq!(info_body["user"], format!("{ACCOUNT:#x}"));
        assert_eq!(info_body["dex"], "xyz");
    }

    #[tokio::test]
    async fn a_partially_filled_opening_ioc_keeps_only_the_filled_inventory_reserved() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/exchange"))
            .respond_with(fill("1.5", "128.65", 3))
            .mount(&server)
            .await;
        let clock = MonotonicClock::new();
        let guard = live_guard(clock);
        let guarded =
            GuardedDefiExecutor::new(executor(&server, Some(ACCOUNT)), Arc::clone(&guard), clock);

        guarded
            .submit(&hl_action(1, ioc(128_65000000, 4_00000000, true, false), false))
            .await
            .unwrap();
        assert_eq!(guard.lock().open_inventory_usd_e8(), UsdE8::from_cents(51_460));
        guarded.poll_outcomes().await.unwrap();
        // 1.5 x 128.65 = $192.975 is open; the unfilled 2.5 returns its reservation (M1).
        assert_eq!(guard.lock().open_inventory_usd_e8(), UsdE8(19_297_500_000));
    }

    #[tokio::test]
    async fn margin_top_ups_go_to_the_venue_position_side_and_need_an_open_position() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/info"))
            .and(body_string_contains("clearinghouseState"))
            .respond_with(clearinghouse("-2.0", "130.0", "256.0", "4.0"))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/exchange"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "status": "ok", "response": { "type": "default" }
            })))
            .mount(&server)
            .await;
        let exec = executor(&server, Some(ACCOUNT));
        let top_up = |is_long| HyperliquidActionKind::UpdateIsolatedMargin {
            dex: "xyz".into(),
            coin: "NVDA".into(),
            is_long,
            delta_usd_e8: UsdE8::from_dollars(10),
        };

        let err = exec.submit(&hl_action(1, top_up(false), true)).await.unwrap_err();
        assert!(err.to_string().contains("no open position"), "{err}");
        assert!(exchange_actions(&server).await.is_empty());

        // The venue holds a short; a top-up the strategy labelled long still goes to the short.
        exec.fetch_clearinghouse_state(ACCOUNT, "xyz").await.unwrap();
        exec.submit(&hl_action(2, top_up(true), true)).await.unwrap();
        assert_eq!(
            exchange_actions(&server).await,
            vec![HlExchangeAction::UpdateIsolatedMargin {
                asset: 110_002,
                is_buy: false,
                ntli: 10_000_000,
            }]
        );
    }

    #[tokio::test]
    async fn a_timed_out_order_is_reconciled_through_order_status_instead_of_reported_rejected() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/exchange"))
            .respond_with(fill("4", "128.65", 77).set_delay(Duration::from_secs(3)))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/info"))
            .and(body_string_contains("orderStatus"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "status": "order",
                "order": {
                    "order": {
                        "coin": "xyz:NVDA", "side": "B", "limitPx": "128.65", "sz": "0.0",
                        "oid": 77, "timestamp": 1, "origSz": "4.0", "cloid": null
                    },
                    "status": "filled",
                    "statusTimestamp": 2
                }
            })))
            .mount(&server)
            .await;
        let mut cfg = LiveHyperliquidConfig {
            exchange_url: format!("{}/exchange", server.uri()),
            info_url: format!("{}/info", server.uri()),
            account_address: Some(ACCOUNT),
            request_timeout: Duration::from_millis(300),
            ..LiveHyperliquidConfig::default()
        };
        cfg = cfg.with_asset("xyz", "NVDA", 110_002, 2);
        let signer = Arc::new(LocalEvmSigner::from_hex_key(TEST_KEY_0, Some(TEST_ADDR_0)).unwrap());
        let clock = MonotonicClock::new();
        let guard = live_guard(clock);
        let guarded = GuardedDefiExecutor::new(
            LiveHyperliquidExecutor::new(cfg, signer, clock).unwrap(),
            Arc::clone(&guard),
            clock,
        );

        let ack = guarded
            .submit(&hl_action(5, ioc(128_65000000, 4_00000000, true, false), false))
            .await
            .expect("a timeout is an unknown outcome, never a rejection");
        assert_eq!(ack.intent_id, 5);
        assert_eq!(guard.lock().open_inventory_usd_e8(), UsdE8::from_cents(51_460));

        let outcomes = guarded.poll_outcomes().await.unwrap();
        assert_eq!(outcomes.len(), 1);
        assert_eq!(outcomes[0].intent_id, 5);
        assert_eq!(outcomes[0].status, TxStatus::Confirmed);
        assert_eq!(guard.lock().open_inventory_usd_e8(), UsdE8::from_cents(51_460));

        // The status was looked up by the client order id the order carried.
        let requests = server.received_requests().await.unwrap();
        let sent: HlExchangeRequest = requests
            .iter()
            .find(|r| r.url.path() == "/exchange")
            .map(|r| serde_json::from_slice(&r.body).unwrap())
            .unwrap();
        let HlExchangeAction::Order { orders, .. } = sent.action else {
            panic!("expected an order");
        };
        let status_query: serde_json::Value = requests
            .iter()
            .find(|r| r.url.path() == "/info")
            .map(|r| serde_json::from_slice(&r.body).unwrap())
            .unwrap();
        assert_eq!(status_query["oid"], orders[0].c.clone().unwrap());
        assert_eq!(status_query["user"], format!("{ACCOUNT:#x}"));
    }

    #[test]
    fn order_status_resolution_waits_for_expiry_before_declaring_an_unknown_order_dead() {
        let unresolved = UnresolvedOrder {
            act: match sample_hl_intent(1) {
                DefiIntent::HyperliquidAction(a) => a,
                _ => unreachable!(),
            },
            asset_id: 110_002,
            cloid: "0x01".into(),
            connection_id: B256::ZERO,
            expires_after_ms: 1_000_000,
            next_check_mono_ns: 0,
        };
        let entry = |status: &str, sz: &str| HlOrderStatusReply::Order {
            order: HlOrderStatusEntry {
                order: HlOrderStatusInfo {
                    limit_px: "128.65".into(),
                    sz: sz.into(),
                    orig_sz: "4".into(),
                    oid: 9,
                },
                status: status.into(),
            },
        };

        // Unknown to the venue: still possibly in flight until expiresAfter + grace.
        let unknown = HlOrderStatusReply::UnknownOid;
        assert_eq!(resolve_order_status(&unknown, &unresolved, 1_000_000), None);
        assert!(matches!(
            resolve_order_status(&unknown, &unresolved, 1_000_000 + EXPIRY_GRACE_MS + 1),
            Some(ParsedHlStatus::Unfilled { .. })
        ));
        assert!(matches!(
            resolve_order_status(&entry("open", "4"), &unresolved, 0),
            Some(ParsedHlStatus::Resting { oid: 9 })
        ));
        assert!(matches!(
            resolve_order_status(&entry("canceled", "4"), &unresolved, 0),
            Some(ParsedHlStatus::Unfilled { .. })
        ));
        assert!(matches!(
            resolve_order_status(&entry("canceled", "2.5"), &unresolved, 0),
            Some(ParsedHlStatus::PartialFill { filled_sz_e8: 1_50000000, expected_sz_e8: 4_00000000, .. })
        ));
        assert!(matches!(
            resolve_order_status(&entry("filled", "0"), &unresolved, 0),
            Some(ParsedHlStatus::Confirmed { .. })
        ));
    }

    #[tokio::test]
    async fn the_testnet_config_targets_testnet_hosts_and_signs_with_source_b() {
        let cfg = LiveHyperliquidConfig::for_network(true);
        assert_eq!(cfg.exchange_url, "https://api.hyperliquid-testnet.xyz/exchange");
        assert_eq!(cfg.info_url, "https://api.hyperliquid-testnet.xyz/info");
        assert!(!cfg.is_mainnet);
        let mainnet = LiveHyperliquidConfig::for_network(false);
        assert_eq!(mainnet.exchange_url, HYPERLIQUID_MAINNET_EXCHANGE_URL);
        assert!(mainnet.is_mainnet);

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/exchange"))
            .respond_with(fill("4", "128.65", 1))
            .mount(&server)
            .await;
        let cfg = LiveHyperliquidConfig {
            exchange_url: format!("{}/exchange", server.uri()),
            ..cfg
        }
        .with_asset("xyz", "NVDA", 110_002, 2);
        let signer = Arc::new(LocalEvmSigner::from_hex_key(TEST_KEY_0, Some(TEST_ADDR_0)).unwrap());
        let exec = LiveHyperliquidExecutor::new(cfg, signer, MonotonicClock::new()).unwrap();
        exec.submit(&hl_action(1, ioc(128_65000000, 4_00000000, true, false), false))
            .await
            .unwrap();

        let req: HlExchangeRequest = serde_json::from_slice(
            &server.received_requests().await.unwrap()[0].body,
        )
        .unwrap();
        let conn_id =
            compute_connection_id(&req.action, req.vault_address, req.nonce, req.expires_after)
                .unwrap();
        let r = U256::from_str_radix(req.signature.r.strip_prefix("0x").unwrap(), 16).unwrap();
        let s = U256::from_str_radix(req.signature.s.strip_prefix("0x").unwrap(), 16).unwrap();
        let sig = Signature::new(r, s, req.signature.v == 28);
        let recover = |source: &str| {
            let digest = Agent {
                source: source.into(),
                connectionId: conn_id,
            }
            .eip712_signing_hash(&hyperliquid_l1_domain());
            sig.recover_address_from_prehash(&digest).unwrap()
        };
        assert_eq!(recover("b"), TEST_ADDR_0, "testnet must sign the phantom agent with source b");
        assert_ne!(recover("a"), TEST_ADDR_0);
        assert_eq!(
            req.expires_after,
            Some(req.nonce + DEFAULT_HL_EXPIRES_AFTER_MS),
            "every action carries expiresAfter so a lost reply can be reconciled"
        );
    }

    #[tokio::test]
    async fn leverage_setup_sends_isolated_update_leverage_and_refuses_anything_else() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/exchange"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "status": "ok", "response": { "type": "default" }
            })))
            .mount(&server)
            .await;
        let exec = executor(&server, Some(ACCOUNT));
        exec.apply_leverage(&HyperliquidActionKind::UpdateLeverage {
            dex: "xyz".into(),
            coin: "NVDA".into(),
            leverage: 2,
            is_cross: false,
        })
        .await
        .unwrap();
        let err = exec
            .apply_leverage(&ioc(128_65000000, 4_00000000, true, false))
            .await
            .unwrap_err();
        assert!(matches!(err, DefiExecError::InvalidIntent(_)), "{err}");
        assert_eq!(
            exchange_actions(&server).await,
            vec![HlExchangeAction::UpdateLeverage {
                asset: 110_002,
                is_cross: false,
                leverage: 2,
            }]
        );
    }

    #[tokio::test]
    async fn emergency_cancel_reports_failure_while_the_venue_still_shows_open_orders() {
        let server = MockServer::start().await;
        // The venue keeps showing the order although every cancel reports success.
        Mock::given(method("POST"))
            .and(path("/info"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([
                { "coin": "xyz:NVDA", "limitPx": "128.0", "oid": 333, "side": "B", "sz": "1.0", "timestamp": 1 }
            ])))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/exchange"))
            .respond_with(ok_statuses(serde_json::json!(["success"])))
            .mount(&server)
            .await;
        let exec = executor(&server, Some(ACCOUNT));

        let err = exec.emergency_cancel_pending(ChainId::HyperEvm).await.unwrap_err();
        assert!(err.to_string().contains("oid=333"), "{err}");
        assert_eq!(
            exchange_actions(&server).await.len(),
            EMERGENCY_CANCEL_ROUNDS,
            "bounded cancel rounds, each re-verified through openOrders"
        );
        let info_queries = server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .filter(|r| r.url.path() == "/info")
            .count();
        assert_eq!(info_queries, EMERGENCY_CANCEL_ROUNDS + 1);
    }

    /// Executor with a short request timeout so a delayed `/exchange` reply is a lost reply.
    fn executor_with_timeout(server: &MockServer, timeout: Duration) -> LiveHyperliquidExecutor {
        let cfg = LiveHyperliquidConfig {
            exchange_url: format!("{}/exchange", server.uri()),
            info_url: format!("{}/info", server.uri()),
            account_address: Some(ACCOUNT),
            request_timeout: timeout,
            ..LiveHyperliquidConfig::default()
        }
        .with_asset("xyz", "NVDA", 110_002, 2);
        let signer = Arc::new(LocalEvmSigner::from_hex_key(TEST_KEY_0, Some(TEST_ADDR_0)).unwrap());
        LiveHyperliquidExecutor::new(cfg, signer, MonotonicClock::new()).unwrap()
    }

    fn order_status_filled(limit_px: &str, orig_sz: &str) -> ResponseTemplate {
        ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "status": "order",
            "order": {
                "order": {
                    "coin": "xyz:NVDA", "side": "A", "limitPx": limit_px, "sz": "0.0",
                    "oid": 78, "timestamp": 1, "origSz": orig_sz, "cloid": null
                },
                "status": "filled",
                "statusTimestamp": 2
            }
        }))
    }

    #[tokio::test]
    async fn a_venue_resync_while_a_closing_fill_is_unresolved_keeps_its_loss() {
        let server = MockServer::start().await;
        // Opening long 4 @ 128.65 fills; the closing sell's reply is lost.
        Mock::given(method("POST"))
            .and(path("/exchange"))
            .respond_with(fill("4", "128.65", 77))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/exchange"))
            .respond_with(fill("4", "119", 78).set_delay(Duration::from_secs(3)))
            .mount(&server)
            .await;
        // The venue already shows the account flat...
        Mock::given(method("POST"))
            .and(path("/info"))
            .and(body_string_contains("clearinghouseState"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "assetPositions": [],
                "marginSummary": { "accountValue": "961.4", "totalNtlPos": "0.0", "totalRawUsd": "961.4", "totalMarginUsed": "0.0" }
            })))
            .mount(&server)
            .await;
        // ...and orderStatus later says the close filled at 119.
        Mock::given(method("POST"))
            .and(path("/info"))
            .and(body_string_contains("orderStatus"))
            .respond_with(order_status_filled("119", "4.0"))
            .mount(&server)
            .await;
        let clock = MonotonicClock::new();
        let guard = live_guard(clock);
        let exec = Arc::new(executor_with_timeout(&server, Duration::from_millis(300)));
        let guarded = GuardedDefiExecutor::new(
            ArcExecutor(Arc::clone(&exec)),
            Arc::clone(&guard),
            clock,
        );

        guarded
            .submit(&hl_action(1, ioc(128_65000000, 4_00000000, true, false), false))
            .await
            .unwrap();
        guarded.poll_outcomes().await.unwrap();
        let ack = guarded
            .submit(&hl_action(2, ioc(119_00000000, 4_00000000, false, true), true))
            .await
            .unwrap();
        assert_eq!(ack.fill, SubmitFill::Unknown);
        assert_eq!(exec.unresolved_order_count(), 1);

        // The 2 s mark-to-market re-sync lands before the reconcile.
        exec.fetch_clearinghouse_state(ACCOUNT, "xyz").await.unwrap();

        let outcomes = guarded.poll_outcomes().await.unwrap();
        assert_eq!(outcomes.len(), 1);
        // 4 x (119 - 128.65) = -$38.60 of price loss plus the 25c fee, never $0.
        assert_eq!(outcomes[0].realized_pnl_usd_e8, UsdE8(-3_860_000_000 - 25_000_000));
        assert_eq!(outcomes[0].filled_size_e8, Some(4_00000000));
        let g = guard.lock();
        assert!(g.is_halted(), "the $38.85 loss must reach the $35 cap");
        assert_eq!(g.open_inventory_usd_e8(), UsdE8::ZERO, "the close releases the long's inventory");
    }

    /// Shares one executor between the guard and the test.
    struct ArcExecutor(Arc<LiveHyperliquidExecutor>);

    #[async_trait]
    impl DefiExecutor for ArcExecutor {
        async fn simulate(&self, intent: &DefiIntent) -> Result<SimOutcome, DefiExecError> {
            self.0.simulate(intent).await
        }
        async fn submit(&self, intent: &DefiIntent) -> Result<TxSubmissionAck, DefiExecError> {
            self.0.submit(intent).await
        }
        async fn poll_outcomes(&self) -> Result<Vec<TxOutcome>, DefiExecError> {
            self.0.poll_outcomes().await
        }
        async fn emergency_cancel_pending(&self, chain: ChainId) -> Result<(), DefiExecError> {
            self.0.emergency_cancel_pending(chain).await
        }
    }

    #[tokio::test]
    async fn a_partial_ioc_fill_on_leg_one_keeps_leg_two_of_the_pair_from_being_sent() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/exchange"))
            .respond_with(fill("1.5", "128.65", 3))
            .mount(&server)
            .await;
        let clock = MonotonicClock::new();
        let guard = live_guard(clock);
        let guarded =
            GuardedDefiExecutor::new(executor(&server, Some(ACCOUNT)), Arc::clone(&guard), clock);
        let leg = |id, is_buy| hl_action(id, ioc(128_65000000, 4_00000000, is_buy, false), false);

        let results = guarded.submit_group(&[leg(1, true), leg(2, false)]).await;

        assert_eq!(
            results[0].as_ref().unwrap().fill,
            SubmitFill::Partial {
                filled_size_e8: 1_50000000
            }
        );
        assert!(results[1].is_err(), "leg 2 must not be sent after a partial leg 1");
        assert_eq!(exchange_actions(&server).await.len(), 1);
        let outcomes = guarded.poll_outcomes().await.unwrap();
        assert_eq!(outcomes[0].filled_size_e8, Some(1_50000000));
        // Only leg 1's filled 1.5 x 128.65 stays reserved.
        assert_eq!(guard.lock().open_inventory_usd_e8(), UsdE8(19_297_500_000));
    }

    #[tokio::test]
    async fn an_unreadable_ok_order_reply_is_reconciled_instead_of_reported_rejected() {
        let server = MockServer::start().await;
        // HTTP 200 "ok", but the fill lacks avgPx: the order may well have executed.
        Mock::given(method("POST"))
            .and(path("/exchange"))
            .respond_with(ok_statuses(serde_json::json!([
                { "filled": { "totalSz": "4", "oid": 78 } }
            ])))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/info"))
            .and(body_string_contains("orderStatus"))
            .respond_with(order_status_filled("128.65", "4.0"))
            .mount(&server)
            .await;
        let clock = MonotonicClock::new();
        let guard = live_guard(clock);
        let guarded =
            GuardedDefiExecutor::new(executor(&server, Some(ACCOUNT)), Arc::clone(&guard), clock);

        let ack = guarded
            .submit(&hl_action(1, ioc(128_65000000, 4_00000000, true, false), false))
            .await
            .expect("an unreadable ok reply is an unknown outcome, never a rejection");
        assert_eq!(ack.fill, SubmitFill::Unknown);
        assert_eq!(
            guard.lock().open_inventory_usd_e8(),
            UsdE8::from_cents(51_460),
            "the reservation stays until the outcome is known"
        );

        let outcomes = guarded.poll_outcomes().await.unwrap();
        assert_eq!(outcomes.len(), 1);
        assert_eq!(outcomes[0].status, TxStatus::Confirmed);
        assert_eq!(outcomes[0].filled_size_e8, Some(4_00000000));
        assert_eq!(guard.lock().open_inventory_usd_e8(), UsdE8::from_cents(51_460));

        // An explicit per-order error is still a definite refusal.
        let refused = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/exchange"))
            .respond_with(ok_statuses(serde_json::json!([
                { "error": "Order could not immediately match against any resting orders." }
            ])))
            .mount(&refused)
            .await;
        let exec = executor(&refused, Some(ACCOUNT));
        exec.submit(&hl_action(2, ioc(128_65000000, 4_00000000, true, false), false))
            .await
            .unwrap_err();
        assert_eq!(exec.unresolved_order_count(), 0);
    }
}
