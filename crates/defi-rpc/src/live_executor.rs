use std::collections::HashMap;
use std::sync::Arc;

use alloy_consensus::TxEip1559;
use alloy_primitives::{Address, B256, Bytes, TxKind, U256};
use async_trait::async_trait;
use mm_core::MonotonicClock;
use mm_defi_core::{
    BroadcastMode, ChainId, DefiExecError, DefiExecutor, DefiIntent, DefiTxIntent, ExecutionVenue,
    SimOutcome, SubmitFill, TxOutcome, TxStatus, TxSubmissionAck, UsdE8, Wei,
};
use mm_defi_evm::LocalEvmSigner;
use parking_lot::Mutex;
use tracing::{info, warn};

use crate::broadcaster::{NonceLease, NonceManager, TxBroadcaster};
use crate::error::RpcError;
use crate::http_client::{BlockTag, HedgedRpcClient};

/// Default timeout before an unmined in-flight tx is classified as `TxStatus::Dropped` (120s).
const DEFAULT_TX_DROP_TIMEOUT_NS: u64 = 120_000_000_000;

/// Maximum concurrent tracked in-flight transactions across all chains (bounded memory).
const MAX_TRACKED_IN_FLIGHT: usize = 256;

/// Per-chain HTTP read/receipt client and raw-tx broadcaster bundle.
pub struct ChainExecutionEndpoints {
    pub rpc_client: Arc<HedgedRpcClient>,
    pub broadcaster: Arc<TxBroadcaster>,
    /// Optional native gas token USD price (`1e-8`) used to compute exact realized gas cost.
    pub native_price_usd_e8: Option<i64>,
}

struct InFlightEvmTx {
    intent_id: u64,
    strategy_id: String,
    chain: ChainId,
    wallet: Address,
    tx_hash: B256,
    nonce: u64,
    _lease: NonceLease,
    submitted_mono_ns: u64,
    max_fee_per_gas: Wei,
    max_priority_fee_per_gas: Wei,
    expected_gross_profit_usd_e8: UsdE8,
    estimated_gas_cost_usd_e8: UsdE8,
    estimated_flash_fee_usd_e8: UsdE8,
    notional_usd_e8: UsdE8,
    is_inventory_expanding: bool,
    is_risk_reducing: bool,
}

/// Real on-chain EVM executor implementing [`DefiExecutor`] for [`DefiIntent::EvmTx`].
///
/// Key safety invariants:
/// - Multi-wallet signing dispatches strictly by `intent.from` (or `default_wallet` ONLY when
///   `intent.from` is `None`); an unknown `intent.from` ALWAYS fails loudly with `DefiExecError::Signer`.
/// - Holds [`NonceLease`] until terminal receipt or drop, preventing nonce exhaustion or gaps.
/// - Respects `BroadcastMode::MevProtectOnly` vs `PublicFanout` without public fallback.
/// - Never holds a mutex across `.await`.
pub struct LiveEvmExecutor {
    signers: HashMap<Address, Arc<LocalEvmSigner>>,
    default_wallet: Option<Address>,
    chains: HashMap<ChainId, ChainExecutionEndpoints>,
    native_prices_usd_e8: Mutex<HashMap<ChainId, i64>>,
    nonce_manager: Arc<NonceManager>,
    clock: MonotonicClock,
    tx_drop_timeout_ns: u64,
    in_flight: Mutex<Vec<InFlightEvmTx>>,
}

impl LiveEvmExecutor {
    pub fn new(
        signers: HashMap<Address, Arc<LocalEvmSigner>>,
        default_wallet: Option<Address>,
        chains: HashMap<ChainId, ChainExecutionEndpoints>,
        nonce_manager: Arc<NonceManager>,
        clock: MonotonicClock,
    ) -> Result<Self, DefiExecError> {
        if signers.is_empty() {
            return Err(DefiExecError::Signer(
                "LiveEvmExecutor requires at least one configured LocalEvmSigner".into(),
            ));
        }
        if let Some(def) = default_wallet
            && !signers.contains_key(&def)
        {
            return Err(DefiExecError::Signer(format!(
                "default_wallet {def} is not present in configured signers"
            )));
        }
        if chains.is_empty() {
            return Err(DefiExecError::InvalidIntent(
                "LiveEvmExecutor requires at least one configured ChainId endpoint".into(),
            ));
        }
        let mut native_prices = HashMap::new();
        for (&chain, ep) in &chains {
            if let Some(px) = ep.native_price_usd_e8
                && px > 0
            {
                native_prices.insert(chain, px);
            }
        }
        Ok(Self {
            signers,
            default_wallet,
            chains,
            native_prices_usd_e8: Mutex::new(native_prices),
            nonce_manager,
            clock,
            tx_drop_timeout_ns: DEFAULT_TX_DROP_TIMEOUT_NS,
            in_flight: Mutex::new(Vec::new()),
        })
    }

    pub fn with_tx_drop_timeout_ns(mut self, timeout_ns: u64) -> Self {
        self.tx_drop_timeout_ns = timeout_ns.max(1);
        self
    }

    pub fn set_native_price_usd_e8(&self, chain: ChainId, price_usd_e8: i64) {
        if price_usd_e8 > 0 {
            self.native_prices_usd_e8.lock().insert(chain, price_usd_e8);
        }
    }

    pub fn in_flight_count(&self) -> usize {
        self.in_flight.lock().len()
    }

    /// Resolves the signing key strictly by `tx.from`, falling back to `default_wallet` ONLY
    /// when `tx.from` is `None`. Fails loudly if `tx.from` has no loaded key.
    fn select_signer(&self, from: Option<Address>) -> Result<Arc<LocalEvmSigner>, DefiExecError> {
        let target = match from {
            Some(addr) => addr,
            None => self.default_wallet.ok_or_else(|| {
                DefiExecError::Signer(
                    "DefiTxIntent.from is None and LiveEvmExecutor has no default_wallet".into(),
                )
            })?,
        };
        self.signers.get(&target).cloned().ok_or_else(|| {
            DefiExecError::Signer(format!(
                "no signing key loaded for requested sender wallet {target}"
            ))
        })
    }

    fn chain_endpoints(&self, chain: ChainId) -> Result<&ChainExecutionEndpoints, DefiExecError> {
        self.chains.get(&chain).ok_or_else(|| {
            DefiExecError::Rpc(format!("no RPC/broadcaster configured for chain {chain}"))
        })
    }

    fn expect_evm_tx<'a>(&self, intent: &'a DefiIntent) -> Result<&'a DefiTxIntent, DefiExecError> {
        match intent {
            DefiIntent::EvmTx(tx) => Ok(tx),
            other => Err(DefiExecError::InvalidIntent(format!(
                "LiveEvmExecutor only handles DefiIntent::EvmTx, got venue {}",
                other.venue()
            ))),
        }
    }
}

#[async_trait]
impl DefiExecutor for LiveEvmExecutor {
    async fn simulate(&self, intent: &DefiIntent) -> Result<SimOutcome, DefiExecError> {
        let tx = self.expect_evm_tx(intent)?;
        let signer = self.select_signer(tx.from)?;
        let ep = self.chain_endpoints(tx.chain)?;

        match ep
            .rpc_client
            .eth_call_with_tx(
                Some(signer.address()),
                tx.to,
                tx.value_wei,
                Some(tx.gas_limit),
                &tx.calldata,
                BlockTag::Latest,
            )
            .await
        {
            Ok((return_data, _pid, _rtt_ns)) => {
                let net = tx
                    .expected_gross_profit_usd_e8
                    .checked_sub(tx.estimated_gas_cost_usd_e8)
                    .and_then(|v| v.checked_sub(tx.estimated_flash_fee_usd_e8))
                    .map_err(|e| {
                        DefiExecError::InvalidIntent(format!(
                            "simulation net-profit arithmetic error: {e}"
                        ))
                    })?;
                Ok(SimOutcome {
                    success: true,
                    gas_used: tx.gas_limit,
                    simulated_net_profit_usd_e8: net,
                    return_data,
                    revert_reason: None,
                })
            }
            Err(RpcError::JsonRpc { code, message, .. }) => Ok(SimOutcome {
                success: false,
                gas_used: 0,
                simulated_net_profit_usd_e8: UsdE8::ZERO,
                return_data: Bytes::new(),
                revert_reason: Some(format!("eth_call reverted (code={code}): {message}")),
            }),
            Err(err) => Err(DefiExecError::Rpc(err.to_string())),
        }
    }

    async fn submit(&self, intent: &DefiIntent) -> Result<TxSubmissionAck, DefiExecError> {
        let tx = self.expect_evm_tx(intent)?;
        let signer = self.select_signer(tx.from)?;
        let wallet = signer.address();
        let ep = self.chain_endpoints(tx.chain)?;

        if self.in_flight.lock().len() >= MAX_TRACKED_IN_FLIGHT {
            return Err(DefiExecError::Other(format!(
                "in-flight EVM transaction buffer saturated (max={MAX_TRACKED_IN_FLIGHT})"
            )));
        }

        // Seed wallet nonce from on-chain `pending` count if not yet seeded.
        if !self.nonce_manager.is_seeded(tx.chain, wallet) {
            let on_chain = ep
                .rpc_client
                .get_transaction_count(wallet, BlockTag::Pending)
                .await
                .map_err(|e| DefiExecError::Rpc(e.to_string()))?;
            self.nonce_manager.seed_nonce(tx.chain, wallet, on_chain);
        }

        let lease = self
            .nonce_manager
            .try_acquire(tx.chain, wallet)
            .map_err(|_| DefiExecError::NonceExhausted {
                chain: tx.chain,
                max_pending: 1,
            })?;
        let nonce = lease.nonce;

        let eip1559 = TxEip1559 {
            chain_id: tx.chain.chain_id(),
            nonce,
            gas_limit: tx.gas_limit,
            max_fee_per_gas: tx.max_fee_per_gas.0,
            max_priority_fee_per_gas: tx.max_priority_fee_per_gas.0,
            to: TxKind::Call(tx.to),
            value: U256::from(tx.value_wei.0),
            input: tx.calldata.clone(),
            access_list: Default::default(),
        };

        let signed = match signer.sign_eip1559(eip1559) {
            Ok(s) => s,
            Err(err) => {
                self.nonce_manager.rollback_nonce(tx.chain, wallet, nonce);
                drop(lease);
                return Err(DefiExecError::Signer(err.to_string()));
            }
        };

        let submitted_mono_ns = self.clock.now_mono_ns();
        match ep
            .broadcaster
            .broadcast_raw_tx(&signed.raw_tx, tx.broadcast_mode)
            .await
        {
            Ok(receipt) => {
                self.in_flight.lock().push(InFlightEvmTx {
                    intent_id: tx.intent_id,
                    strategy_id: tx.strategy_id.clone(),
                    chain: tx.chain,
                    wallet,
                    tx_hash: receipt.tx_hash,
                    nonce,
                    _lease: lease,
                    submitted_mono_ns: receipt.submitted_mono_ns,
                    max_fee_per_gas: tx.max_fee_per_gas,
                    max_priority_fee_per_gas: tx.max_priority_fee_per_gas,
                    expected_gross_profit_usd_e8: tx.expected_gross_profit_usd_e8,
                    estimated_gas_cost_usd_e8: tx.estimated_gas_cost_usd_e8,
                    estimated_flash_fee_usd_e8: tx.estimated_flash_fee_usd_e8,
                    notional_usd_e8: tx.notional_usd_e8,
                    is_inventory_expanding: tx.is_inventory_expanding,
                    is_risk_reducing: tx.is_risk_reducing,
                });
                Ok(TxSubmissionAck {
                    intent_id: tx.intent_id,
                    venue: ExecutionVenue::Evm(tx.chain),
                    tx_hash: receipt.tx_hash,
                    nonce: Some(nonce),
                    submitted_mono_ns: receipt.submitted_mono_ns,
                    provider_name: receipt.accepted_by.join(","),
                    // A broadcast transaction's result is known only from its receipt.
                    fill: SubmitFill::Unknown,
                })
            }
            Err(RpcError::AlreadyKnown { provider, .. }) => {
                // Exact signed tx is already in the mempool: track it for receipt finality
                // without rolling back or double-spending the nonce!
                self.in_flight.lock().push(InFlightEvmTx {
                    intent_id: tx.intent_id,
                    strategy_id: tx.strategy_id.clone(),
                    chain: tx.chain,
                    wallet,
                    tx_hash: signed.tx_hash,
                    nonce,
                    _lease: lease,
                    submitted_mono_ns,
                    max_fee_per_gas: tx.max_fee_per_gas,
                    max_priority_fee_per_gas: tx.max_priority_fee_per_gas,
                    expected_gross_profit_usd_e8: tx.expected_gross_profit_usd_e8,
                    estimated_gas_cost_usd_e8: tx.estimated_gas_cost_usd_e8,
                    estimated_flash_fee_usd_e8: tx.estimated_flash_fee_usd_e8,
                    notional_usd_e8: tx.notional_usd_e8,
                    is_inventory_expanding: tx.is_inventory_expanding,
                    is_risk_reducing: tx.is_risk_reducing,
                });
                Ok(TxSubmissionAck {
                    intent_id: tx.intent_id,
                    venue: ExecutionVenue::Evm(tx.chain),
                    tx_hash: signed.tx_hash,
                    nonce: Some(nonce),
                    submitted_mono_ns,
                    provider_name: format!("{provider}(already-known)"),
                    // A broadcast transaction's result is known only from its receipt.
                    fill: SubmitFill::Unknown,
                })
            }
            Err(RpcError::NonceTooLow { provider, message }) => {
                self.nonce_manager.rollback_nonce(tx.chain, wallet, nonce);
                drop(lease);
                // Immediately resync wallet nonce from on-chain pending count.
                if let Ok(on_chain) = ep
                    .rpc_client
                    .get_transaction_count(wallet, BlockTag::Pending)
                    .await
                {
                    self.nonce_manager.resync_nonce(tx.chain, wallet, on_chain);
                }
                Err(DefiExecError::Rpc(format!(
                    "nonce too low on {provider} (resynced): {message}"
                )))
            }
            Err(RpcError::MevProtectUnavailable(chain)) => {
                self.nonce_manager.rollback_nonce(tx.chain, wallet, nonce);
                drop(lease);
                Err(DefiExecError::MevProtectUnavailable(chain))
            }
            Err(err) => {
                self.nonce_manager.rollback_nonce(tx.chain, wallet, nonce);
                drop(lease);
                Err(DefiExecError::Rpc(err.to_string()))
            }
        }
    }

    async fn poll_outcomes(&self) -> Result<Vec<TxOutcome>, DefiExecError> {
        let snapshot: Vec<(B256, ChainId, Address, u64, u64)> = {
            let guard = self.in_flight.lock();
            guard
                .iter()
                .map(|t| (t.tx_hash, t.chain, t.wallet, t.nonce, t.submitted_mono_ns))
                .collect()
        };

        let mut completed = Vec::new();
        let now_ns = self.clock.now_mono_ns();

        for (tx_hash, chain, wallet, nonce, submitted_ns) in snapshot {
            let Some(ep) = self.chains.get(&chain) else {
                continue;
            };
            match ep.rpc_client.get_transaction_receipt(tx_hash).await {
                Ok(Some(receipt)) => {
                    let removed = {
                        let mut guard = self.in_flight.lock();
                        guard
                            .iter()
                            .position(|t| t.tx_hash == tx_hash)
                            .map(|idx| guard.swap_remove(idx))
                    };
                    let Some(tx) = removed else {
                        continue;
                    };
                    self.nonce_manager.confirm(chain, wallet, nonce);
                    // Drop `_lease` now that the nonce is confirmed.
                    let native_px = self.native_prices_usd_e8.lock().get(&chain).copied();
                    let realized_gas_cost_usd_e8 = compute_realized_gas_usd_e8(
                        receipt.gas_used,
                        receipt.effective_gas_price_wei,
                        native_px,
                        tx.estimated_gas_cost_usd_e8,
                    );
                    let (status, realized_pnl_usd_e8, inventory_delta_usd_e8, reason) =
                        if receipt.status_success {
                            // Atomic single-tx intents realize expected gross minus actual gas &
                            // flash fee; non-atomic / risk-reducing legs only book realized gas
                            // cost until position close / MTM.
                            let realized_pnl =
                                if !tx.is_inventory_expanding && !tx.is_risk_reducing {
                                    UsdE8(
                                        tx.expected_gross_profit_usd_e8
                                            .0
                                            .saturating_sub(realized_gas_cost_usd_e8.0)
                                            .saturating_sub(tx.estimated_flash_fee_usd_e8.0),
                                    )
                                } else {
                                    UsdE8(-realized_gas_cost_usd_e8.0)
                                };
                            (TxStatus::Confirmed, realized_pnl, UsdE8::ZERO, None)
                        } else {
                            // Reverted tx never acquired inventory; release reserved inventory.
                            let inv_release = if tx.is_inventory_expanding {
                                UsdE8(-tx.notional_usd_e8.0.max(0))
                            } else {
                                UsdE8::ZERO
                            };
                            (
                                TxStatus::Reverted,
                                UsdE8(-realized_gas_cost_usd_e8.0),
                                inv_release,
                                Some("transaction reverted on-chain (receipt status=0)".into()),
                            )
                        };

                    completed.push(TxOutcome {
                        intent_id: tx.intent_id,
                        strategy_id: tx.strategy_id,
                        venue: ExecutionVenue::Evm(chain),
                        tx_hash,
                        status,
                        block_number: Some(receipt.block_number),
                        gas_used: receipt.gas_used,
                        realized_gas_cost_usd_e8,
                        realized_pnl_usd_e8,
                        inventory_delta_usd_e8,
                        reason,
                        filled_size_e8: None,
                    });
                }
                Ok(None) => {
                    if now_ns.saturating_sub(submitted_ns) > self.tx_drop_timeout_ns {
                        let removed = {
                            let mut guard = self.in_flight.lock();
                            guard
                                .iter()
                                .position(|t| t.tx_hash == tx_hash)
                                .map(|idx| guard.swap_remove(idx))
                        };
                        if let Some(tx) = removed {
                            self.nonce_manager.rollback_nonce(chain, wallet, nonce);
                            if let Ok(on_chain) = ep
                                .rpc_client
                                .get_transaction_count(wallet, BlockTag::Pending)
                                .await
                            {
                                self.nonce_manager.resync_nonce(chain, wallet, on_chain);
                            }
                            let inv_release = if tx.is_inventory_expanding {
                                UsdE8(-tx.notional_usd_e8.0.max(0))
                            } else {
                                UsdE8::ZERO
                            };
                            completed.push(TxOutcome {
                                intent_id: tx.intent_id,
                                strategy_id: tx.strategy_id,
                                venue: ExecutionVenue::Evm(chain),
                                tx_hash,
                                status: TxStatus::Dropped,
                                block_number: None,
                                gas_used: 0,
                                realized_gas_cost_usd_e8: UsdE8::ZERO,
                                realized_pnl_usd_e8: UsdE8::ZERO,
                                inventory_delta_usd_e8: inv_release,
                                reason: Some("transaction dropped (receipt timeout)".into()),
                                filled_size_e8: None,
                            });
                        }
                    }
                }
                Err(err) => {
                    warn!(
                        chain = %chain,
                        tx_hash = %tx_hash,
                        error = %err,
                        "receipt poll failed; will retry on next poll"
                    );
                }
            }
        }

        Ok(completed)
    }

    async fn emergency_cancel_pending(&self, chain: ChainId) -> Result<(), DefiExecError> {
        let Some(ep) = self.chains.get(&chain) else {
            return Ok(());
        };
        let to_cancel: Vec<(Address, u64, Wei, Wei)> = {
            let guard = self.in_flight.lock();
            guard
                .iter()
                .filter(|t| t.chain == chain)
                .map(|t| {
                    (
                        t.wallet,
                        t.nonce,
                        t.max_fee_per_gas,
                        t.max_priority_fee_per_gas,
                    )
                })
                .collect()
        };

        for (wallet, nonce, old_max_fee, old_priority) in to_cancel {
            let Some(signer) = self.signers.get(&wallet) else {
                continue;
            };
            // Replace pending tx with 0-value self-transfer at 2x fee bump (min 2 gwei tip).
            let bumped_priority = old_priority
                .0
                .saturating_mul(2)
                .max(Wei::from_gwei(2).0);
            let bumped_max_fee = old_max_fee.0.saturating_mul(2).max(bumped_priority);
            let cancel_tx = TxEip1559 {
                chain_id: chain.chain_id(),
                nonce,
                gas_limit: 21_000,
                max_fee_per_gas: bumped_max_fee,
                max_priority_fee_per_gas: bumped_priority,
                to: TxKind::Call(wallet),
                value: U256::ZERO,
                input: Bytes::new(),
                access_list: Default::default(),
            };
            let signed = signer
                .sign_eip1559(cancel_tx)
                .map_err(|e| DefiExecError::Signer(e.to_string()))?;
            let res = ep
                .broadcaster
                .broadcast_raw_tx(&signed.raw_tx, BroadcastMode::PublicFanout)
                .await;
            match res {
                Ok(r) => info!(
                    chain = %chain,
                    wallet = %wallet,
                    nonce,
                    cancel_tx_hash = %r.tx_hash,
                    "broadcasted emergency replacement cancel tx"
                ),
                Err(err) => warn!(
                    chain = %chain,
                    wallet = %wallet,
                    nonce,
                    error = %err,
                    "emergency cancel broadcast failed"
                ),
            }
        }
        Ok(())
    }
}

fn compute_realized_gas_usd_e8(
    gas_used: u64,
    effective_gas_price_wei: u128,
    native_price_usd_e8: Option<i64>,
    fallback_estimated_gas_usd_e8: UsdE8,
) -> UsdE8 {
    if let Some(px) = native_price_usd_e8
        && effective_gas_price_wei > 0
        && gas_used > 0
        && let Some(total_wei) = effective_gas_price_wei.checked_mul(gas_used as u128)
        && let Ok(usd) = Wei(total_wei).to_usd_e8_ceil(px)
    {
        return usd;
    }
    fallback_estimated_gas_usd_e8
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    use alloy_consensus::Signed;
    use alloy_primitives::address;
    use mm_defi_core::{DefiRiskGuard, DefiRiskLimits, GuardedDefiExecutor};
    use wiremock::matchers::{body_string_contains, method};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    // Standard Hardhat / Anvil well-known public test keys #0 and #1 (NEVER real secrets).
    const TEST_KEY_0: &str = "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80";
    const TEST_ADDR_0: Address = address!("0xf39Fd6e51aad88F6F4ce6aB8827279cffFb92266");
    const TEST_KEY_1: &str = "0x59c6995e998f97a5a0044966f0945389dc9e86dae88c7a8412f4603b6b78690d";
    const TEST_ADDR_1: Address = address!("0x70997970C51812dc3A010C7d01b50e0d17dc79C8");

    use crate::broadcaster::BroadcastConfig;
    use crate::http_client::{HedgedRpcConfig, HttpProviderConfig};

    fn sample_intent(from: Option<Address>, intent_id: u64) -> DefiIntent {
        DefiIntent::EvmTx(DefiTxIntent {
            intent_id,
            strategy_id: "test_live".into(),
            from,
            chain: ChainId::HyperEvm,
            target_block: 100,
            max_valid_block: 105,
            to: Address::repeat_byte(0x42),
            calldata: Bytes::from_static(&[0xde, 0xad, 0xbe, 0xef]),
            value_wei: Wei::ZERO,
            gas_limit: 210_000,
            max_fee_per_gas: Wei::from_gwei(10),
            max_priority_fee_per_gas: Wei::from_gwei(1),
            expected_gross_profit_usd_e8: UsdE8::from_dollars(10),
            estimated_gas_cost_usd_e8: UsdE8::from_dollars(1),
            estimated_flash_fee_usd_e8: UsdE8::ZERO,
            notional_usd_e8: UsdE8::from_dollars(500),
            min_out_guard: None,
            slippage_bps: None,
            broadcast_mode: BroadcastMode::PublicFanout,
            involved_tokens: Vec::new(),
            approval_amount: None,
            is_inventory_expanding: false,
            is_risk_reducing: false,
            waive_eth_call_sim: false,
        })
    }

    #[tokio::test]
    async fn live_evm_executor_dispatches_multi_wallet_signer_and_completes_receipt_lifecycle() {
        let server = MockServer::start().await;
        let tx_hash_hex =
            "0x1111111111111111111111111111111111111111111111111111111111111111";

        Mock::given(method("POST"))
            .and(body_string_contains("eth_call"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "jsonrpc": "2.0",
                "id": 1,
                "result": "0x01"
            })))
            .mount(&server)
            .await;

        Mock::given(method("POST"))
            .and(body_string_contains("eth_getTransactionCount"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "jsonrpc": "2.0",
                "id": 2,
                "result": "0x7"
            })))
            .mount(&server)
            .await;

        Mock::given(method("POST"))
            .and(body_string_contains("eth_sendRawTransaction"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "jsonrpc": "2.0",
                "id": 1,
                "result": tx_hash_hex
            })))
            .mount(&server)
            .await;

        // First receipt poll returns null (pending), second returns confirmed receipt.
        Mock::given(method("POST"))
            .and(body_string_contains("eth_getTransactionReceipt"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "jsonrpc": "2.0",
                "id": 3,
                "result": null
            })))
            .up_to_n_times(1)
            .mount(&server)
            .await;

        Mock::given(method("POST"))
            .and(body_string_contains("eth_getTransactionReceipt"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "jsonrpc": "2.0",
                "id": 4,
                "result": {
                    "blockNumber": "0x65",
                    "status": "0x1",
                    "gasUsed": "0x186a0",
                    "effectiveGasPrice": "0x3b9aca00"
                }
            })))
            .mount(&server)
            .await;

        let clock = MonotonicClock::new();
        let signer0 = Arc::new(LocalEvmSigner::from_hex_key(TEST_KEY_0, Some(TEST_ADDR_0)).unwrap());
        let signer1 = Arc::new(LocalEvmSigner::from_hex_key(TEST_KEY_1, Some(TEST_ADDR_1)).unwrap());
        let mut signers = HashMap::new();
        signers.insert(TEST_ADDR_0, signer0);
        signers.insert(TEST_ADDR_1, signer1);

        let prov = HttpProviderConfig {
            id: 0,
            name: "mock-rpc".into(),
            url: server.uri(),
        };
        let rpc_client = Arc::new(
            HedgedRpcClient::new(
                HedgedRpcConfig::new(ChainId::HyperEvm, vec![prov.clone()]),
                clock,
            )
            .unwrap(),
        );
        let broadcaster = Arc::new(
            TxBroadcaster::new(
                BroadcastConfig {
                    chain: ChainId::HyperEvm,
                    public_rpcs: vec![prov],
                    mev_protect_rpcs: Vec::new(),
                    request_timeout: Duration::from_secs(2),
                },
                clock,
            )
            .unwrap(),
        );
        let mut chains = HashMap::new();
        chains.insert(
            ChainId::HyperEvm,
            ChainExecutionEndpoints {
                rpc_client,
                broadcaster,
                native_price_usd_e8: Some(25 * 100_000_000), // $25 HYPE
            },
        );
        let nonce_mgr = Arc::new(NonceManager::new(1));
        let exec = LiveEvmExecutor::new(signers, Some(TEST_ADDR_0), chains, nonce_mgr, clock)
            .unwrap();

        let guard = Arc::new(Mutex::new(DefiRiskGuard::new(DefiRiskLimits::default())));
        guard
            .lock()
            .record_provider_head_observation(ChainId::HyperEvm, 0, 100, clock.now_mono_ns());
        let guarded = GuardedDefiExecutor::new(exec, Arc::clone(&guard), clock);

        // 1. Unknown `from` wallet MUST fail loudly before touching RPC or leaving a stuck nonce!
        let unknown_intent = sample_intent(Some(Address::repeat_byte(0x99)), 41);
        let err = guarded.submit(&unknown_intent).await.unwrap_err();
        assert!(matches!(err, DefiExecError::Signer(_)));
        assert_eq!(guard.lock().pending_nonces(ChainId::HyperEvm), 0);

        // 2. Explicit `from: Some(TEST_ADDR_1)` signs with wallet #1 (NOT default wallet #0)!
        let intent_w1 = sample_intent(Some(TEST_ADDR_1), 42);
        let ack = guarded.submit(&intent_w1).await.unwrap();
        assert_eq!(ack.intent_id, 42);
        assert_eq!(ack.nonce, Some(7));
        assert_eq!(ack.venue, ExecutionVenue::Evm(ChainId::HyperEvm));

        // Verify raw signed tx sent to wiremock recovers strictly to TEST_ADDR_1!
        let received = server.received_requests().await.unwrap();
        let send_req = received
            .iter()
            .find(|r| std::str::from_utf8(&r.body).unwrap_or("").contains("eth_sendRawTransaction"))
            .expect("eth_sendRawTransaction request must be sent");
        let parsed_body: serde_json::Value = serde_json::from_slice(&send_req.body).unwrap();
        let raw_hex = parsed_body["params"][0].as_str().unwrap();
        let raw_bytes = hex::decode(raw_hex.strip_prefix("0x").unwrap()).unwrap();
        let decoded = Signed::<TxEip1559>::eip2718_decode(&mut raw_bytes.as_slice()).unwrap();
        let recovered = decoded.recover_signer().unwrap();
        assert_eq!(recovered, TEST_ADDR_1);
        assert_eq!(decoded.tx().nonce, 7);

        // 3. First receipt poll returns null -> empty outcomes, nonce still pending
        assert!(guarded.poll_outcomes().await.unwrap().is_empty());
        assert_eq!(guard.lock().pending_nonces(ChainId::HyperEvm), 1);

        // 4. Second receipt poll returns confirmed receipt -> outcome matches intent_id=42 & releases nonce!
        let outcomes = guarded.poll_outcomes().await.unwrap();
        assert_eq!(outcomes.len(), 1);
        assert_eq!(outcomes[0].intent_id, 42);
        assert_eq!(outcomes[0].strategy_id, "test_live");
        assert_eq!(outcomes[0].status, TxStatus::Confirmed);
        assert_eq!(outcomes[0].block_number, Some(101));
        assert_eq!(outcomes[0].gas_used, 100_000);
        assert_eq!(guard.lock().pending_nonces(ChainId::HyperEvm), 0);
    }
}
