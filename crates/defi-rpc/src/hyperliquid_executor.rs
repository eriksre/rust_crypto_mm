use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use alloy_primitives::{Address, Bytes};
use async_trait::async_trait;
use mm_core::{MonotonicClock, parse_fixed_e8};
use mm_defi_core::{
    ChainId, DefiExecError, DefiExecutor, DefiIntent, ExecutionVenue, HyperliquidActionKind,
    HyperliquidOrderAction, SimOutcome, TxOutcome, TxStatus, TxSubmissionAck, UsdE8,
};
use mm_defi_evm::LocalEvmSigner;
use mm_defi_evm::protocols::hyperliquid::{HlExchangeAction, sign_l1_action};
use parking_lot::Mutex;
use serde::Deserialize;
use tokio::time::timeout;
use tracing::{info, warn};

use crate::error::{format_reqwest_error, redact_url};

/// Default Hyperliquid L1 mainnet exchange API endpoint.
pub const HYPERLIQUID_MAINNET_EXCHANGE_URL: &str = "https://api.hyperliquid.xyz/exchange";

/// Default Hyperliquid L1 testnet exchange API endpoint.
pub const HYPERLIQUID_TESTNET_EXCHANGE_URL: &str = "https://api.hyperliquid-testnet.xyz/exchange";

/// Maximum queued outcomes before explicit warning/bounded drop-oldest.
const MAX_PENDING_HL_OUTCOMES: usize = 1024;

#[derive(Debug, Clone)]
pub struct LiveHyperliquidConfig {
    pub exchange_url: String,
    /// `true` for mainnet (`Agent.source = "a"`), `false` for testnet (`Agent.source = "b"`).
    pub is_mainnet: bool,
    pub vault_address: Option<Address>,
    pub request_timeout: Duration,
    /// Optional `expiresAfter` window added to the action nonce (ms).
    pub expires_after_ms: Option<u64>,
    /// Canonical `(dex, coin)` -> Hyperliquid numeric asset ID map (e.g. `("xyz", "NVDA") -> 110_002`).
    pub asset_ids: HashMap<(String, String), u32>,
}

impl Default for LiveHyperliquidConfig {
    fn default() -> Self {
        Self {
            exchange_url: HYPERLIQUID_MAINNET_EXCHANGE_URL.to_string(),
            is_mainnet: true,
            vault_address: None,
            request_timeout: Duration::from_secs(5),
            expires_after_ms: None,
            asset_ids: HashMap::new(),
        }
    }
}

impl LiveHyperliquidConfig {
    pub fn with_asset(mut self, dex: impl Into<String>, coin: impl Into<String>, asset_id: u32) -> Self {
        self.asset_ids.insert((dex.into(), coin.into()), asset_id);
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
    /// Optional per-asset position side (`true` = long) used for `UpdateIsolatedMargin`.
    position_is_long: Mutex<HashMap<u32, bool>>,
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
            position_is_long: Mutex::new(HashMap::new()),
            pending_outcomes: Mutex::new(Vec::new()),
        })
    }

    pub fn signer_address(&self) -> Address {
        self.signer.address()
    }

    pub fn set_position_side(&self, asset_id: u32, is_long: bool) {
        self.position_is_long.lock().insert(asset_id, is_long);
    }

    /// Allocates a strictly increasing unique millisecond nonce from calibrated UTC wall time.
    fn next_monotonic_nonce(&self, now_mono_ns: u64) -> u64 {
        let wall_ms = (self.clock.mono_to_wall_ns(now_mono_ns).max(0) as u64) / 1_000_000;
        let candidate = wall_ms.max(1);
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

    fn build_hl_action(&self, act: &HyperliquidOrderAction) -> Result<HlExchangeAction, DefiExecError> {
        let asset_id = self.resolve_asset_id(&act.action)?;
        let is_long = self
            .position_is_long
            .lock()
            .get(&asset_id)
            .copied()
            .unwrap_or(true);
        HlExchangeAction::from_core_action(&act.action, asset_id, is_long)
            .map_err(|e| DefiExecError::InvalidIntent(format!("hyperliquid codec error: {e}")))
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
}

#[derive(Debug, Deserialize)]
struct HlExchangeResponse {
    status: String,
    response: serde_json::Value,
}

#[async_trait]
impl DefiExecutor for LiveHyperliquidExecutor {
    async fn simulate(&self, intent: &DefiIntent) -> Result<SimOutcome, DefiExecError> {
        let act = self.expect_hl_action(intent)?;
        let hl_action = self.build_hl_action(act)?;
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
        let hl_action = self.build_hl_action(act)?;
        let now_mono_ns = self.clock.now_mono_ns();
        let nonce = self.next_monotonic_nonce(now_mono_ns);
        let expires_after = self
            .cfg
            .expires_after_ms
            .map(|w| nonce.saturating_add(w));

        let signed = sign_l1_action(
            &self.signer,
            &hl_action,
            self.cfg.vault_address,
            nonce,
            expires_after,
            self.cfg.is_mainnet,
        )
        .map_err(|e| DefiExecError::Signer(e.to_string()))?;

        let payload_json = serde_json::to_string(&signed.request)
            .map_err(|e| DefiExecError::InvalidIntent(format!("serialize HL request failed: {e}")))?;

        let resp = timeout(
            self.cfg.request_timeout,
            self.client
                .post(&self.cfg.exchange_url)
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(payload_json)
                .send(),
        )
        .await
        .map_err(|_| {
            DefiExecError::Rpc(format!(
                "Hyperliquid /exchange timed out after {}ms (endpoint={})",
                self.cfg.request_timeout.as_millis(),
                redact_url(&self.cfg.exchange_url)
            ))
        })?
        .map_err(|e| DefiExecError::Rpc(format!("Hyperliquid HTTP transport error: {}", format_reqwest_error(e))))?;

        let status_code = resp.status();
        if !status_code.is_success() {
            return Err(DefiExecError::Rpc(format!(
                "Hyperliquid /exchange returned HTTP {}",
                status_code.as_u16()
            )));
        }

        let body_text = resp.text().await.map_err(|e| {
            DefiExecError::Rpc(format!(
                "Hyperliquid response read error: {}",
                format_reqwest_error(e)
            ))
        })?;

        let parsed: HlExchangeResponse = serde_json::from_str(&body_text).map_err(|e| {
            DefiExecError::Rpc(format!("invalid Hyperliquid /exchange JSON response: {e}"))
        })?;

        if parsed.status != "ok" {
            let reason = parsed
                .response
                .as_str()
                .map(ToString::to_string)
                .unwrap_or_else(|| parsed.response.to_string());
            warn!(
                strategy = %act.strategy_id,
                intent_id = act.intent_id,
                nonce,
                reason = %reason,
                "Hyperliquid /exchange rejected action"
            );
            return Err(DefiExecError::Rpc(format!(
                "Hyperliquid rejected action: {reason}"
            )));
        }

        // Inspect per-order/cancel statuses inside `response.data.statuses` strictly so empty
        // statuses, order-level rejections, resting orders, and partial fills are NEVER silently
        // misreported as full `TxStatus::Confirmed` (C-A & H-E)!
        let parsed_status = parse_hl_ok_statuses(&parsed.response, &hl_action)?;
        let (tx_status, realized_fee, detail) = match parsed_status {
            ParsedHlStatus::Confirmed {
                charge_fee,
                detail,
            } => {
                let fee = if charge_fee {
                    act.estimated_fee_usd_e8
                } else {
                    UsdE8::ZERO
                };
                (TxStatus::Confirmed, fee, detail)
            }
            ParsedHlStatus::Resting { oid } => {
                let reason = format!("resting_not_filled oid={oid}");
                warn!(
                    strategy = %act.strategy_id,
                    intent_id = act.intent_id,
                    nonce,
                    oid,
                    "Hyperliquid order is resting (not filled); reporting non-confirmed Rejected outcome to prevent naked hedge (C-A)"
                );
                (
                    TxStatus::Rejected {
                        reason: reason.clone(),
                    },
                    UsdE8::ZERO,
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
                    nonce,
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
                    Some(reason),
                )
            }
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
            tx_hash: signed.connection_id,
            status: tx_status,
            block_number: None,
            gas_used: 0,
            realized_gas_cost_usd_e8: realized_fee,
            // Only realize paid fee on fill; trading PnL is realized on close/MTM!
            realized_pnl_usd_e8: UsdE8(-realized_fee.0),
            inventory_delta_usd_e8: UsdE8::ZERO,
            reason: detail,
        });

        info!(
            strategy = %act.strategy_id,
            intent_id = act.intent_id,
            nonce,
            connection_id = %signed.connection_id,
            confirmed = is_confirmed,
            "Hyperliquid L1 action processed"
        );

        Ok(TxSubmissionAck {
            intent_id: act.intent_id,
            venue: ExecutionVenue::HyperliquidL1,
            tx_hash: signed.connection_id,
            nonce: Some(nonce),
            submitted_mono_ns: now_mono_ns,
            provider_name: "hyperliquid-l1".to_string(),
        })
    }

    async fn poll_outcomes(&self) -> Result<Vec<TxOutcome>, DefiExecError> {
        let mut q = self.pending_outcomes.lock();
        Ok(std::mem::take(&mut *q))
    }

    async fn emergency_cancel_pending(&self, _chain: ChainId) -> Result<(), DefiExecError> {
        // Hyperliquid resting order cancellation requires specific (asset, oid) pairs tracked by
        // strategy state; strategies emit `HyperliquidActionKind::CancelOrder` intents directly.
        info!(
            signer = %self.signer.address(),
            "LiveHyperliquidExecutor emergency_cancel_pending notified"
        );
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ParsedHlStatus {
    Confirmed {
        charge_fee: bool,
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
                detail: Some(full_fill_details.join("; ")),
            })
        }
    }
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
    use wiremock::matchers::{method, path};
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
        .with_asset("xyz", "NVDA", 110_002);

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
}
