use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use alloy_primitives::{Address, B256, Bytes};
use async_trait::async_trait;
use mm_core::{MonotonicClock, parse_fixed_e8};
use mm_defi_core::{
    ChainId, DefiExecError, DefiExecutor, DefiIntent, ExecutionVenue, HyperliquidActionKind,
    HyperliquidOrderAction, SimOutcome, TxOutcome, TxStatus, TxSubmissionAck, UsdE8,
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

/// Maximum queued outcomes before explicit warning/bounded drop-oldest.
const MAX_PENDING_HL_OUTCOMES: usize = 1024;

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
    /// Trading account (`HL_ACCOUNT_ADDRESS`) whose open orders `/info` reports. This is NOT the
    /// API agent signer address. Required for `emergency_cancel_pending` unless `vault_address`
    /// is set (vault orders are queried under the vault).
    pub account_address: Option<Address>,
    pub request_timeout: Duration,
    /// Optional `expiresAfter` window added to the action nonce (ms).
    pub expires_after_ms: Option<u64>,
    /// Canonical `(dex, coin)` -> Hyperliquid numeric asset ID map (e.g. `("xyz", "NVDA") -> 110_002`).
    pub asset_ids: HashMap<(String, String), u32>,
    /// Asset ID -> `szDecimals` from `/info meta`; orders on an asset without it are refused.
    pub sz_decimals: HashMap<u32, u8>,
}

impl Default for LiveHyperliquidConfig {
    fn default() -> Self {
        Self {
            exchange_url: HYPERLIQUID_MAINNET_EXCHANGE_URL.to_string(),
            info_url: HYPERLIQUID_MAINNET_INFO_URL.to_string(),
            is_mainnet: true,
            vault_address: None,
            account_address: None,
            request_timeout: Duration::from_secs(5),
            expires_after_ms: None,
            asset_ids: HashMap::new(),
            sz_decimals: HashMap::new(),
        }
    }
}

impl LiveHyperliquidConfig {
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

/// Real Hyperliquid L1 exchange executor implementing [`DefiExecutor`] for
/// [`DefiIntent::HyperliquidAction`] using `reqwest` (`rustls-tls`) + [`LocalEvmSigner`] +
/// `mm_defi_evm::protocols::hyperliquid` EIP-712 phantom-agent signing.
pub struct LiveHyperliquidExecutor {
    cfg: LiveHyperliquidConfig,
    signer: Arc<LocalEvmSigner>,
    client: reqwest::Client,
    clock: MonotonicClock,
    /// Strictly monotonic millisecond nonce required by Hyperliquid L1.
    last_nonce: AtomicU64,
    /// Resting `(asset, oid)` pairs seen in this process's order acknowledgements.
    resting_orders: Mutex<BTreeSet<(u32, u64)>>,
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
            pending_outcomes: Mutex::new(Vec::new()),
        })
    }

    pub fn signer_address(&self) -> Address {
        self.signer.address()
    }

    /// Resting `(asset, oid)` pairs acknowledged to this process and not yet cancelled by it.
    pub fn tracked_resting_orders(&self) -> Vec<(u32, u64)> {
        self.resting_orders.lock().iter().copied().collect()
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

    /// Maps an `/info openOrders` coin (`"NVDA"` or HIP-3 `"xyz:NVDA"`) to a configured asset.
    fn asset_for_open_order(&self, queried_dex: &str, coin: &str) -> Option<u32> {
        let (dex, bare) = coin.split_once(':').unwrap_or((queried_dex, coin));
        self.cfg
            .asset_ids
            .get(&(dex.to_string(), coin.to_string()))
            .or_else(|| self.cfg.asset_ids.get(&(dex.to_string(), bare.to_string())))
            .copied()
    }

    fn build_hl_action(
        &self,
        act: &HyperliquidOrderAction,
    ) -> Result<(u32, HlExchangeAction), DefiExecError> {
        let asset_id = self.resolve_asset_id(&act.action)?;
        let sz_decimals = self.cfg.sz_decimals.get(&asset_id).copied();
        let action = HlExchangeAction::from_core_action_checked(&act.action, asset_id, sz_decimals)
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

    /// Signs `action` with a fresh nonce and POSTs it to `/exchange`. Returns the `response`
    /// object of an `"ok"` reply; any transport, HTTP, or `"err"` reply fails loudly.
    async fn post_action(&self, action: &HlExchangeAction) -> Result<PostedAction, DefiExecError> {
        let now_mono_ns = self.clock.now_mono_ns();
        let nonce = self.next_monotonic_nonce(now_mono_ns);
        let expires_after = self
            .cfg
            .expires_after_ms
            .map(|w| nonce.saturating_add(w));

        let signed = sign_l1_action(
            &self.signer,
            action,
            self.cfg.vault_address,
            nonce,
            expires_after,
            self.cfg.is_mainnet,
        )
        .map_err(|e| DefiExecError::Signer(e.to_string()))?;

        let payload_json = serde_json::to_string(&signed.request)
            .map_err(|e| DefiExecError::InvalidIntent(format!("serialize HL request failed: {e}")))?;
        let body_text = self.post_json(&self.cfg.exchange_url, payload_json).await?;
        let parsed: HlExchangeResponse = serde_json::from_str(&body_text).map_err(|e| {
            DefiExecError::Rpc(format!("invalid Hyperliquid /exchange JSON response: {e}"))
        })?;
        if parsed.status != "ok" {
            let reason = parsed
                .response
                .as_str()
                .map(ToString::to_string)
                .unwrap_or_else(|| parsed.response.to_string());
            return Err(DefiExecError::Rpc(format!(
                "Hyperliquid rejected action: {reason}"
            )));
        }
        Ok(PostedAction {
            response: parsed.response,
            nonce,
            connection_id: signed.connection_id,
            submitted_mono_ns: now_mono_ns,
        })
    }

    async fn post_json(&self, url: &str, body: String) -> Result<String, DefiExecError> {
        let resp = timeout(
            self.cfg.request_timeout,
            self.client
                .post(url)
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(body)
                .send(),
        )
        .await
        .map_err(|_| {
            DefiExecError::Rpc(format!(
                "Hyperliquid POST timed out after {}ms (endpoint={})",
                self.cfg.request_timeout.as_millis(),
                redact_url(url)
            ))
        })?
        .map_err(|e| DefiExecError::Rpc(format!("Hyperliquid HTTP transport error: {}", format_reqwest_error(e))))?;

        let status_code = resp.status();
        if !status_code.is_success() {
            return Err(DefiExecError::Rpc(format!(
                "Hyperliquid POST {} returned HTTP {}",
                redact_url(url),
                status_code.as_u16()
            )));
        }
        resp.text().await.map_err(|e| {
            DefiExecError::Rpc(format!(
                "Hyperliquid response read error: {}",
                format_reqwest_error(e)
            ))
        })
    }

    /// Queries `/info openOrders` for `user` on perp `dex` (`""` = first perp dex).
    async fn fetch_open_orders(
        &self,
        user: Address,
        dex: &str,
    ) -> Result<Vec<HlOpenOrder>, DefiExecError> {
        let body = serde_json::json!({
            "type": "openOrders",
            "user": format!("{user:#x}"),
            "dex": dex,
        })
        .to_string();
        let text = self.post_json(&self.cfg.info_url, body).await?;
        serde_json::from_str(&text).map_err(|e| {
            DefiExecError::Rpc(format!(
                "invalid Hyperliquid openOrders response for dex '{dex}': {e}"
            ))
        })
    }
}

/// `"ok"` reply of a signed `/exchange` action.
struct PostedAction {
    response: serde_json::Value,
    nonce: u64,
    connection_id: B256,
    submitted_mono_ns: u64,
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

/// `true` for a cancel error meaning the order is already gone (cancelled, filled, or unknown).
fn is_order_already_gone(err: &str) -> bool {
    err.contains("already canceled") || err.contains("never placed")
}

#[async_trait]
impl DefiExecutor for LiveHyperliquidExecutor {
    async fn simulate(&self, intent: &DefiIntent) -> Result<SimOutcome, DefiExecError> {
        let act = self.expect_hl_action(intent)?;
        let (_, hl_action) = self.build_hl_action(act)?;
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
        let (asset_id, hl_action) = self.build_hl_action(act)?;
        let posted = match self.post_action(&hl_action).await {
            Ok(posted) => posted,
            Err(err) => {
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
        // misreported as full `TxStatus::Confirmed` (C-A & H-E)!
        let parsed_status = parse_hl_ok_statuses(&posted.response, &hl_action)?;
        let (tx_status, realized_fee, filled_notional_e8, detail) = match parsed_status {
            ParsedHlStatus::Confirmed {
                charge_fee,
                fills,
                detail,
            } => {
                let mut filled_notional_e8: i128 = 0;
                for fill in &fills {
                    match fill_notional_e8(&fill.total_sz, &fill.avg_px) {
                        Some(n) => filled_notional_e8 = filled_notional_e8.saturating_add(n),
                        None => error!(
                            intent_id = act.intent_id,
                            oid = fill.oid,
                            total_sz = %fill.total_sz,
                            avg_px = %fill.avg_px,
                            "unparseable Hyperliquid fill size/price; inventory release skipped (inventory stays over-counted)"
                        ),
                    }
                }
                let fee = if charge_fee {
                    act.estimated_fee_usd_e8
                } else {
                    UsdE8::ZERO
                };
                (TxStatus::Confirmed, fee, filled_notional_e8, detail)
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
                    nonce = posted.nonce,
                    oid,
                    "Hyperliquid order is resting (not filled); reporting non-confirmed Rejected outcome to prevent naked hedge (C-A)"
                );
                (
                    TxStatus::Rejected {
                        reason: reason.clone(),
                    },
                    UsdE8::ZERO,
                    0,
                    Some(reason),
                )
            }
            ParsedHlStatus::PartialFill {
                oid,
                filled_sz_raw,
                filled_sz_e8,
                expected_sz_e8,
                avg_px,
            } => {
                let filled_notional_e8 = match fill_notional_e8(&filled_sz_raw, &avg_px) {
                    Some(n) => n,
                    None => {
                        error!(
                            intent_id = act.intent_id,
                            oid,
                            total_sz = %filled_sz_raw,
                            avg_px = %avg_px,
                            "unparseable Hyperliquid partial fill size/price; inventory release skipped (inventory stays over-counted)"
                        );
                        0
                    }
                };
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
                    nonce = posted.nonce,
                    oid,
                    filled_sz = %filled_sz_raw,
                    filled_sz_e8,
                    expected_sz_e8,
                    avg_px = %avg_px,
                    "Hyperliquid IOC order partially filled; reporting non-confirmed Rejected outcome (H-E)"
                );
                (
                    TxStatus::Rejected {
                        reason: reason.clone(),
                    },
                    proportional_fee,
                    filled_notional_e8,
                    Some(reason),
                )
            }
        };

        if let HyperliquidActionKind::CancelOrder { oid, .. } = &act.action {
            self.resting_orders.lock().remove(&(asset_id, *oid));
        }

        // Closing fills release open inventory; opening fills were reserved by the risk guard.
        let closes_position = matches!(
            act.action,
            HyperliquidActionKind::PlaceOrder {
                reduce_only: true,
                ..
            }
        ) || (act.is_risk_reducing
            && matches!(act.action, HyperliquidActionKind::PlaceOrder { .. }));
        let inventory_delta = if closes_position {
            UsdE8(filled_notional_e8.saturating_neg())
        } else {
            UsdE8::ZERO
        };

        let mut queue = self.pending_outcomes.lock();
        if queue.len() >= MAX_PENDING_HL_OUTCOMES {
            warn!(
                max = MAX_PENDING_HL_OUTCOMES,
                "LiveHyperliquidExecutor outcome queue full; dropping oldest outcome"
            );
            queue.remove(0);
        }
        let is_confirmed = matches!(tx_status, TxStatus::Confirmed);
        queue.push(TxOutcome {
            intent_id: act.intent_id,
            strategy_id: act.strategy_id.clone(),
            venue: ExecutionVenue::HyperliquidL1,
            tx_hash: posted.connection_id,
            status: tx_status,
            block_number: None,
            gas_used: 0,
            realized_gas_cost_usd_e8: realized_fee,
            // Only realize paid fee on fill; trading PnL is realized on close/MTM!
            realized_pnl_usd_e8: UsdE8(-realized_fee.0),
            inventory_delta_usd_e8: inventory_delta,
            reason: detail,
        });
        drop(queue);

        info!(
            strategy = %act.strategy_id,
            intent_id = act.intent_id,
            nonce = posted.nonce,
            connection_id = %posted.connection_id,
            confirmed = is_confirmed,
            "Hyperliquid L1 action processed"
        );

        Ok(TxSubmissionAck {
            intent_id: act.intent_id,
            venue: ExecutionVenue::HyperliquidL1,
            tx_hash: posted.connection_id,
            nonce: Some(posted.nonce),
            submitted_mono_ns: posted.submitted_mono_ns,
            provider_name: "hyperliquid-l1".to_string(),
        })
    }

    async fn poll_outcomes(&self) -> Result<Vec<TxOutcome>, DefiExecError> {
        let mut q = self.pending_outcomes.lock();
        Ok(std::mem::take(&mut *q))
    }

    /// Cancels every open Hyperliquid order of the trading account: the union of `/info
    /// openOrders` on each configured perp dex and the resting orders acknowledged to this
    /// process, in one batched `cancel` action. Orders that are already gone count as cancelled.
    /// Returns `Err` (after attempting everything) if any query or cancel failed, an open order
    /// could not be mapped to a configured asset, or no trading account is configured (then only
    /// the locally tracked resting orders can be cancelled). `_chain` is ignored: Hyperliquid L1
    /// is not an EVM chain.
    async fn emergency_cancel_pending(&self, _chain: ChainId) -> Result<(), DefiExecError> {
        let user = self.cfg.vault_address.or(self.cfg.account_address);
        let mut targets: BTreeSet<(u32, u64)> = self.resting_orders.lock().clone();
        let mut problems: Vec<String> = Vec::new();
        match user {
            Some(user) => {
                let dexes: BTreeSet<&str> =
                    self.cfg.asset_ids.keys().map(|(dex, _)| dex.as_str()).collect();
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
            None => problems.push(
                "no LiveHyperliquidConfig.account_address (HL_ACCOUNT_ADDRESS, not the API agent signer) or vault_address: venue open orders could not be queried, only locally tracked resting orders were cancelled".to_string(),
            ),
        }

        let mut cancelled = 0usize;
        if !targets.is_empty() {
            let ordered: Vec<(u32, u64)> = targets.iter().copied().collect();
            let action = HlExchangeAction::Cancel {
                cancels: ordered
                    .iter()
                    .map(|&(a, o)| HlCancelWire { a, o })
                    .collect(),
            };
            match self.post_action(&action).await {
                Ok(posted) => {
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
                }
                Err(err) => problems.push(format!(
                    "batched cancel of {} orders failed: {err}",
                    ordered.len()
                )),
            }
        }

        let user = user.map_or_else(|| "unknown".to_string(), |u| format!("{u:#x}"));
        if problems.is_empty() {
            info!(
                user = %user,
                targets = targets.len(),
                cancelled,
                "Hyperliquid emergency cancel completed"
            );
            Ok(())
        } else {
            error!(
                user = %user,
                targets = targets.len(),
                cancelled,
                problems = %problems.join("; "),
                "Hyperliquid emergency cancel INCOMPLETE"
            );
            Err(DefiExecError::Rpc(format!(
                "Hyperliquid emergency cancel incomplete: {}",
                problems.join("; ")
            )))
        }
    }
}

/// `total_sz * avg_px` in USD `1e-8` units, or `None` if either decimal string is invalid.
fn fill_notional_e8(total_sz: &str, avg_px: &str) -> Option<i128> {
    let sz = parse_fixed_e8(total_sz.as_bytes()).filter(|v| *v > 0)? as i128;
    let px = parse_fixed_e8(avg_px.as_bytes()).filter(|v| *v > 0)? as i128;
    Some(sz.checked_mul(px)? / USD_E8_SCALE_I128)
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
) -> Result<ParsedHlStatus, DefiExecError> {
    let statuses_opt = response
        .get("data")
        .and_then(|d| d.get("statuses"))
        .and_then(|s| s.as_array());

    match hl_action {
        // `submit` builds actions from `HyperliquidActionKind`, which has no scheduleCancel;
        // `arm_scheduled_cancel` / `disarm_scheduled_cancel` post it without this parser.
        HlExchangeAction::ScheduleCancel { .. } => Err(DefiExecError::InvalidIntent(
            "scheduleCancel is not a strategy action; use arm_scheduled_cancel".into(),
        )),
        HlExchangeAction::UpdateLeverage { .. } | HlExchangeAction::UpdateIsolatedMargin { .. } => {
            // `updateLeverage` / `updateIsolatedMargin` normally return `{"type": "default"}`.
            if let Some(statuses) = statuses_opt {
                if statuses.is_empty() {
                    return Err(DefiExecError::Rpc(
                        "Hyperliquid response contained empty data.statuses array".into(),
                    ));
                }
                for item in statuses {
                    if let Some(err_msg) = item.get("error").and_then(|e| e.as_str()) {
                        return Err(DefiExecError::Rpc(format!(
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
                DefiExecError::Rpc(
                    "Hyperliquid cancel response missing required data.statuses array".into(),
                )
            })?;
            if statuses.is_empty() {
                return Err(DefiExecError::Rpc(
                    "Hyperliquid cancel response returned empty data.statuses array".into(),
                ));
            }
            let mut details = Vec::with_capacity(statuses.len());
            for item in statuses {
                if let Some(err_msg) = item.get("error").and_then(|e| e.as_str()) {
                    return Err(DefiExecError::Rpc(format!(
                        "Hyperliquid cancel rejected: {err_msg}"
                    )));
                }
                if let Some(s) = item.as_str() {
                    details.push(s.to_string());
                } else {
                    return Err(DefiExecError::Rpc(format!(
                        "Hyperliquid cancel returned unrecognized status item: {item}"
                    )));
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
                DefiExecError::Rpc(
                    "Hyperliquid order response missing required data.statuses array".into(),
                )
            })?;
            if statuses.is_empty() {
                return Err(DefiExecError::Rpc(
                    "Hyperliquid order response returned empty data.statuses array".into(),
                ));
            }
            let expected_sz_e8 = orders
                .first()
                .and_then(|o| parse_fixed_e8(o.s.as_bytes()))
                .filter(|&v| v > 0)
                .ok_or_else(|| {
                    DefiExecError::InvalidIntent(
                        "Hyperliquid order action missing positive wire size".into(),
                    )
                })?;

            // Inspect every status item; fail loudly on any error or unrecognized item.
            let mut full_fill_details = Vec::new();
            let mut full_fills = Vec::new();
            let mut partial_fill: Option<ParsedHlStatus> = None;
            let mut resting_oid: Option<u64> = None;

            for item in statuses {
                if let Some(err_msg) = item.get("error").and_then(|e| e.as_str()) {
                    return Err(DefiExecError::Rpc(format!(
                        "Hyperliquid order rejected: {err_msg}"
                    )));
                }
                if let Some(fill_obj) = item.get("filled") {
                    let oid = fill_obj.get("oid").and_then(|v| v.as_u64()).ok_or_else(|| {
                        DefiExecError::Rpc(format!(
                            "Hyperliquid filled status missing numeric oid: {fill_obj}"
                        ))
                    })?;
                    let total_sz = fill_obj
                        .get("totalSz")
                        .and_then(|v| v.as_str())
                        .ok_or_else(|| {
                            DefiExecError::Rpc(format!(
                                "Hyperliquid filled status missing totalSz: {fill_obj}"
                            ))
                        })?;
                    let filled_sz_e8 = parse_fixed_e8(total_sz.as_bytes())
                        .filter(|&v| v > 0)
                        .ok_or_else(|| {
                            DefiExecError::Rpc(format!(
                                "Hyperliquid filled status has invalid totalSz='{total_sz}'"
                            ))
                        })?;
                    let avg_px = fill_obj
                        .get("avgPx")
                        .and_then(|v| v.as_str())
                        .ok_or_else(|| {
                            DefiExecError::Rpc(format!(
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
                        DefiExecError::Rpc(format!(
                            "Hyperliquid resting status missing numeric oid: {rest_obj}"
                        ))
                    })?;
                    resting_oid = Some(oid);
                } else {
                    return Err(DefiExecError::Rpc(format!(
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
                return Err(DefiExecError::Rpc(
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
    async fn orders_are_quantized_missing_metadata_fails_before_sending_and_margin_carries_its_side()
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

        // A short-leg top-up goes out as `isBuy: false` with no prior side registration.
        let margin = HyperliquidActionKind::UpdateIsolatedMargin {
            dex: "xyz".into(),
            coin: "NVDA".into(),
            is_long: false,
            delta_usd_e8: UsdE8::from_dollars(10),
        };
        exec.submit(&hl_action(4, margin, true)).await.unwrap();
        assert_eq!(
            exchange_actions(&server).await.last().unwrap(),
            &HlExchangeAction::UpdateIsolatedMargin {
                asset: 110_002,
                is_buy: false,
                ntli: 10_000_000,
            }
        );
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
        let g = guard.lock();
        assert_eq!(
            g.open_inventory_usd_e8(),
            UsdE8(51_460_000_000 - 19_297_500_000)
        );
        assert_eq!(g.daily_realized_pnl_e8(), UsdE8(-25_000_000 - 9_375_000));
        assert_eq!(g.daily_gas_burn_usd_e8(), UsdE8(25_000_000 + 9_375_000));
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
}
