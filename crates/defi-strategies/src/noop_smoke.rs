use alloy_primitives::{Address, Bytes};
use mm_defi_core::{
    BroadcastMode, ChainId, DefiEvent, DefiIntent, DefiPayload, DefiStrategy, DefiTxIntent,
    MulticallReadSpec, TxOutcome, UsdE8, Wei,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NoopSmokeConfig {
    #[serde(default = "default_chain")]
    pub chain: ChainId,
    /// When `true`, emits one deterministic dry-run tx intent per `NewHead` (for replay/shadow smoke tests).
    #[serde(default)]
    pub emit_smoke_intent: bool,
    #[serde(default = "default_max_valid_blocks_ahead")]
    pub max_valid_blocks_ahead: u64,
}

const fn default_chain() -> ChainId {
    ChainId::HyperEvm
}

const fn default_max_valid_blocks_ahead() -> u64 {
    2
}

impl Default for NoopSmokeConfig {
    fn default() -> Self {
        Self {
            chain: default_chain(),
            emit_smoke_intent: false,
            max_valid_blocks_ahead: default_max_valid_blocks_ahead(),
        }
    }
}

/// Minimal deterministic smoke-test strategy verifying the full `DefiStrategy` -> `DefiRiskGuard`
/// -> `DefiExecutor` / `mm defi replay` seam end-to-end.
#[derive(Debug)]
pub struct NoopSmokeStrategy {
    cfg: NoopSmokeConfig,
    chains: [ChainId; 1],
    events_seen: u64,
    outcomes_seen: u64,
}

impl NoopSmokeStrategy {
    pub fn new(cfg: NoopSmokeConfig) -> Self {
        let chains = [cfg.chain];
        Self {
            cfg,
            chains,
            events_seen: 0,
            outcomes_seen: 0,
        }
    }

    pub fn events_seen(&self) -> u64 {
        self.events_seen
    }

    pub fn outcomes_seen(&self) -> u64 {
        self.outcomes_seen
    }
}

impl DefiStrategy for NoopSmokeStrategy {
    fn id(&self) -> &'static str {
        "noop_smoke"
    }

    fn required_chains(&self) -> &[ChainId] {
        &self.chains
    }

    fn state_read_specs(&self, _chain: ChainId) -> &[MulticallReadSpec] {
        &[]
    }

    fn on_event(&mut self, event: &DefiEvent, out: &mut Vec<DefiIntent>) {
        self.events_seen += 1;
        if !self.cfg.emit_smoke_intent || event.chain != self.cfg.chain {
            return;
        }
        if matches!(event.payload, DefiPayload::NewHead { .. }) && event.block_number > 0 {
            out.push(DefiIntent::EvmTx(DefiTxIntent {
                intent_id: self.events_seen,
                strategy_id: self.id().to_string(),
                from: None,
                chain: event.chain,
                target_block: event.block_number,
                max_valid_block: event
                    .block_number
                    .saturating_add(self.cfg.max_valid_blocks_ahead),
                to: Address::repeat_byte(0x01),
                calldata: Bytes::from_static(&[0x00, 0x00, 0x00, 0x00]),
                value_wei: Wei::ZERO,
                gas_limit: 150_000,
                max_fee_per_gas: Wei::from_gwei(5),
                max_priority_fee_per_gas: Wei::from_gwei(1),
                expected_gross_profit_usd_e8: UsdE8::from_dollars(5),
                estimated_gas_cost_usd_e8: UsdE8::from_cents(50),
                estimated_flash_fee_usd_e8: UsdE8::ZERO,
                notional_usd_e8: UsdE8::from_dollars(250),
                min_out_guard: None,
                slippage_bps: None,
                broadcast_mode: BroadcastMode::PublicFanout,
                involved_tokens: Vec::new(),
                approval_amount: None,
                is_inventory_expanding: false,
                is_risk_reducing: false,
                waive_eth_call_sim: false,
            }));
        }
    }

    fn on_tx_outcome(&mut self, _outcome: &TxOutcome) {
        self.outcomes_seen += 1;
    }
}
