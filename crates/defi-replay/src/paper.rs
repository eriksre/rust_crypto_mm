use alloy_primitives::{B256, Bytes, keccak256};
use async_trait::async_trait;
use mm_core::MonotonicClock;
use mm_defi_core::{
    ChainId, DefiExecError, DefiExecutor, DefiIntent, SimOutcome, TxOutcome, TxStatus,
    TxSubmissionAck, UsdE8,
};
use parking_lot::Mutex;
use tracing::info;

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct PaperShadowSummary {
    pub simulated_count: u64,
    pub submitted_count: u64,
    pub confirmed_count: u64,
    pub emergency_cancels: u64,
    pub gross_profit_usd_e8: UsdE8,
    pub gas_and_fee_cost_usd_e8: UsdE8,
    pub net_profit_usd_e8: UsdE8,
}

#[derive(Debug, Default)]
struct PaperShadowState {
    next_nonce: u64,
    pending_outcomes: Vec<TxOutcome>,
    summary: PaperShadowSummary,
}

/// Pure in-memory shadow executor implementing [`DefiExecutor`].
///
/// Accounts simulated executions and emits structured logs with **zero network tx submission**
/// and **zero private keys required**.
pub struct PaperShadowExecutor {
    clock: MonotonicClock,
    state: Mutex<PaperShadowState>,
}

impl PaperShadowExecutor {
    pub fn new(clock: MonotonicClock) -> Self {
        Self {
            clock,
            state: Mutex::new(PaperShadowState::default()),
        }
    }

    pub fn summary(&self) -> PaperShadowSummary {
        self.state.lock().summary.clone()
    }
}

#[async_trait]
impl DefiExecutor for PaperShadowExecutor {
    async fn simulate(&self, intent: &DefiIntent) -> Result<SimOutcome, DefiExecError> {
        let (gas_used, net) = match intent {
            DefiIntent::EvmTx(tx) => {
                let net = tx
                    .expected_gross_profit_usd_e8
                    .checked_sub(tx.estimated_gas_cost_usd_e8)
                    .and_then(|v| v.checked_sub(tx.estimated_flash_fee_usd_e8))
                    .unwrap_or(UsdE8::ZERO);
                (tx.gas_limit, net)
            }
            DefiIntent::HyperliquidAction(act) => {
                let net = act
                    .expected_gross_profit_usd_e8
                    .checked_sub(act.estimated_fee_usd_e8)
                    .unwrap_or(UsdE8::ZERO);
                (0, net)
            }
            DefiIntent::CexOrder(_) => (0, UsdE8::ZERO),
        };
        self.state.lock().summary.simulated_count += 1;
        Ok(SimOutcome {
            success: true,
            gas_used,
            simulated_net_profit_usd_e8: net,
            return_data: Bytes::new(),
            revert_reason: None,
        })
    }

    async fn submit(&self, intent: &DefiIntent) -> Result<TxSubmissionAck, DefiExecError> {
        let now_ns = self.clock.now_mono_ns();
        let mut st = self.state.lock();
        let nonce = st.next_nonce;
        st.next_nonce += 1;
        st.summary.submitted_count += 1;

        let (chain, gross, cost, gas_used, block_number) = match intent {
            DefiIntent::EvmTx(tx) => {
                let cost = UsdE8(
                    tx.estimated_gas_cost_usd_e8
                        .0
                        .saturating_add(tx.estimated_flash_fee_usd_e8.0),
                );
                (
                    tx.chain,
                    tx.expected_gross_profit_usd_e8,
                    cost,
                    tx.gas_limit,
                    Some(tx.target_block),
                )
            }
            DefiIntent::HyperliquidAction(act) => (
                ChainId::HyperEvm,
                act.expected_gross_profit_usd_e8,
                act.estimated_fee_usd_e8,
                0,
                None,
            ),
            DefiIntent::CexOrder(_) => (ChainId::Ethereum, UsdE8::ZERO, UsdE8::ZERO, 0, None),
        };

        let net = UsdE8(gross.0.saturating_sub(cost.0));
        st.summary.gross_profit_usd_e8 =
            UsdE8(st.summary.gross_profit_usd_e8.0.saturating_add(gross.0));
        st.summary.gas_and_fee_cost_usd_e8 = UsdE8(
            st.summary
                .gas_and_fee_cost_usd_e8
                .0
                .saturating_add(cost.0),
        );
        st.summary.net_profit_usd_e8 = UsdE8(st.summary.net_profit_usd_e8.0.saturating_add(net.0));
        st.summary.confirmed_count += 1;

        let mut hash_input = Vec::with_capacity(24);
        hash_input.extend_from_slice(&chain.chain_id().to_le_bytes());
        hash_input.extend_from_slice(&nonce.to_le_bytes());
        hash_input.extend_from_slice(&now_ns.to_le_bytes());
        let tx_hash: B256 = keccak256(&hash_input);

        st.pending_outcomes.push(TxOutcome {
            strategy_id: intent.strategy_id().to_string(),
            chain,
            tx_hash,
            status: TxStatus::Confirmed,
            block_number,
            gas_used,
            realized_gas_cost_usd_e8: cost,
            realized_pnl_usd_e8: net,
            inventory_delta_usd_e8: UsdE8::ZERO,
            reason: None,
        });

        info!(
            mode = "shadow",
            strategy = intent.strategy_id(),
            chain = %chain,
            tx_hash = %tx_hash,
            nonce,
            gross = %gross,
            cost = %cost,
            net = %net,
            "PaperShadowExecutor recorded simulated execution (zero network submission)"
        );

        Ok(TxSubmissionAck {
            chain,
            tx_hash,
            nonce: Some(nonce),
            submitted_mono_ns: now_ns,
            provider_name: "paper-shadow".to_string(),
        })
    }

    async fn poll_outcomes(&self) -> Result<Vec<TxOutcome>, DefiExecError> {
        let mut st = self.state.lock();
        Ok(std::mem::take(&mut st.pending_outcomes))
    }

    async fn emergency_cancel_pending(&self, chain: ChainId) -> Result<(), DefiExecError> {
        let mut st = self.state.lock();
        st.summary.emergency_cancels += 1;
        info!(
            mode = "shadow",
            chain = %chain,
            "PaperShadowExecutor emergency_cancel_pending invoked"
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use alloy_primitives::Address;
    use mm_defi_core::{
        BroadcastMode, DefiRiskGuard, DefiRiskLimits, DefiTxIntent, GuardedDefiExecutor, Wei,
    };

    #[tokio::test]
    async fn guarded_paper_shadow_executor_accounts_pnl_and_releases_nonce_on_poll() {
        let clock = MonotonicClock::new();
        let now_ns = clock.now_mono_ns();
        let guard = Arc::new(Mutex::new(DefiRiskGuard::new(DefiRiskLimits::default())));
        guard
            .lock()
            .record_head_observation(ChainId::HyperEvm, 0, 500, now_ns);

        let paper = PaperShadowExecutor::new(clock);
        let guarded = GuardedDefiExecutor::new(paper, Arc::clone(&guard), clock);

        let tx = DefiIntent::EvmTx(DefiTxIntent {
            strategy_id: "shadow_test".into(),
            chain: ChainId::HyperEvm,
            target_block: 500,
            max_valid_block: 502,
            to: Address::repeat_byte(0x01),
            calldata: Bytes::from_static(&[1, 2, 3, 4]),
            value_wei: Wei::ZERO,
            gas_limit: 200_000,
            max_fee_per_gas: Wei::from_gwei(5),
            max_priority_fee_per_gas: Wei::from_gwei(1),
            expected_gross_profit_usd_e8: UsdE8::from_dollars(10),
            estimated_gas_cost_usd_e8: UsdE8::from_dollars(1),
            estimated_flash_fee_usd_e8: UsdE8::from_cents(50),
            notional_usd_e8: UsdE8::from_dollars(500),
            min_out_guard: None,
            broadcast_mode: BroadcastMode::PublicFanout,
            involved_tokens: Vec::new(),
            approval_amount: None,
            is_inventory_expanding: false,
            waive_eth_call_sim: false,
        });

        let ack = guarded.submit(&tx).await.unwrap();
        assert_eq!(ack.provider_name, "paper-shadow");
        assert_eq!(guard.lock().pending_nonces(ChainId::HyperEvm), 1);

        let outcomes = guarded.poll_outcomes().await.unwrap();
        assert_eq!(outcomes.len(), 1);
        assert_eq!(outcomes[0].status, TxStatus::Confirmed);
        assert_eq!(outcomes[0].realized_pnl_usd_e8, UsdE8::from_cents(850));
        assert_eq!(guard.lock().pending_nonces(ChainId::HyperEvm), 0);
    }
}
