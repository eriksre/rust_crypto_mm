use std::collections::{BTreeMap, VecDeque};
use std::path::Path;
use std::sync::Arc;

use alloy_primitives::{Address, U256};
use async_trait::async_trait;
use mm_core::MonotonicClock;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tracing::{error, warn};

use crate::amount::{Bps, ChainId, MathError, RawAmount, UsdE8, Wei};
use crate::events::{
    DefiIntent, DefiTxIntent, HyperliquidActionKind, HyperliquidOrderAction, SimOutcome, TxOutcome,
    TxStatus, TxSubmissionAck,
};
use crate::traits::{DefiExecError, DefiExecutor};

/// ERC-20 `approve(address,uint256)` 4-byte function selector (`0x095ea7b3`).
const ERC20_APPROVE_SELECTOR: [u8; 4] = [0x09, 0x5e, 0xa7, 0xb3];

/// Integer-checked risk configuration matching `config/defi_risk.example.yaml`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DefiRiskLimits {
    /// Maximum single-transaction notional (`UsdE8`).
    pub max_tx_notional_usd_e8: i128,
    /// Maximum open non-atomic strategy inventory (`UsdE8`).
    pub max_strategy_inventory_usd_e8: i128,
    /// Hard daily realized loss kill-switch (`UsdE8`, positive magnitude).
    pub max_daily_loss_e8: i128,
    /// Hard daily gas burn budget across reverts/txs (`UsdE8`).
    pub max_daily_gas_burn_usd_e8: i128,
    /// Maximum estimated gas cost per single transaction (`UsdE8`).
    pub max_gas_usd_per_tx_e8: i128,
    /// Maximum `max_fee_per_gas` allowed per tx (`wei`).
    #[serde(default = "default_max_gas_price_wei")]
    pub max_gas_price_wei: u128,
    /// Maximum `gas_limit` allowed per tx.
    #[serde(default = "default_max_gas_limit")]
    pub max_gas_limit: u64,
    /// Minimum net profit in `UsdE8` after gas and flash fees.
    pub min_net_profit_usd_e8: i128,
    /// Minimum net profit edge in integer basis points relative to notional.
    pub min_net_profit_bps: i32,
    /// Hard slippage collar in integer basis points.
    pub max_slippage_bps: i32,
    /// Latch permanent HALT after this many consecutive reverted transactions.
    pub max_consecutive_reverts: u32,
    /// Strict in-flight pending nonce limit per chain/wallet.
    pub max_pending_nonces: u32,
    /// Maximum transaction submissions within `rate_window_ns`.
    pub max_txs_per_window: u32,
    /// Sliding rate-limit window duration in monotonic nanoseconds.
    pub rate_window_ns: u64,
    /// Maximum age of latest head state before rejecting intents (monotonic ns).
    pub max_state_age_ns: u64,
    /// Dead-man's switch silence timeout without healthy `NewHead` (monotonic ns).
    pub heartbeat_timeout_ns: u64,
    /// Minimum healthy WS providers required before submitting (`1` for single-RPC, `2` for multi).
    #[serde(default = "default_min_healthy_ws_providers")]
    pub min_healthy_ws_providers: u32,
    /// Maximum allowed head block skew across active RPC providers.
    pub max_head_skew_blocks: u64,
    /// Require Gate 7 pre-broadcast `eth_call` simulation.
    pub require_eth_call_sim: bool,
    /// Whether `DefiTxIntent::waive_eth_call_sim` may waive Gate 7 (default `false`).
    #[serde(default)]
    pub allow_sim_waiver: bool,
    /// Explicit allowlist of fee-on-transfer token addresses (default empty).
    #[serde(default)]
    pub allowed_fee_on_transfer_tokens: Vec<Address>,
    /// Explicit allowlist of rebasing token addresses (default empty).
    #[serde(default)]
    pub allowed_rebasing_tokens: Vec<Address>,
}

const fn default_max_gas_price_wei() -> u128 {
    500_000_000_000 // 500 gwei
}

const fn default_max_gas_limit() -> u64 {
    2_000_000
}

const fn default_min_healthy_ws_providers() -> u32 {
    1
}

impl Default for DefiRiskLimits {
    fn default() -> Self {
        Self {
            max_tx_notional_usd_e8: 100_000_000_000,        // $1,000.00
            max_strategy_inventory_usd_e8: 250_000_000_000, // $2,500.00
            max_daily_loss_e8: 10_000_000_000,              // $100.00
            max_daily_gas_burn_usd_e8: 2_500_000_000,       // $25.00
            max_gas_usd_per_tx_e8: 200_000_000,             // $2.00
            max_gas_price_wei: default_max_gas_price_wei(),
            max_gas_limit: default_max_gas_limit(),
            min_net_profit_usd_e8: 50_000_000,              // $0.50
            min_net_profit_bps: 15,
            max_slippage_bps: 30,
            max_consecutive_reverts: 3,
            max_pending_nonces: 1,
            max_txs_per_window: 5,
            rate_window_ns: 60_000_000_000,
            max_state_age_ns: 4_000_000_000,
            heartbeat_timeout_ns: 15_000_000_000,
            min_healthy_ws_providers: default_min_healthy_ws_providers(),
            max_head_skew_blocks: 2,
            require_eth_call_sim: true,
            allow_sim_waiver: false,
            allowed_fee_on_transfer_tokens: Vec::new(),
            allowed_rebasing_tokens: Vec::new(),
        }
    }
}

impl DefiRiskLimits {
    pub fn from_yaml_str(yaml: &str) -> Result<Self, DefiRiskConfigError> {
        let cfg: Self = serde_yaml::from_str(yaml)?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn from_yaml_file(path: &Path) -> Result<Self, DefiRiskConfigError> {
        let content = std::fs::read_to_string(path).map_err(|source| DefiRiskConfigError::Io {
            path: path.display().to_string(),
            source,
        })?;
        Self::from_yaml_str(&content)
    }

    pub fn validate(&self) -> Result<(), DefiRiskConfigError> {
        if self.max_tx_notional_usd_e8 <= 0 {
            return Err(DefiRiskConfigError::Invalid(
                "max_tx_notional_usd_e8 must be > 0".into(),
            ));
        }
        if self.max_strategy_inventory_usd_e8 <= 0 {
            return Err(DefiRiskConfigError::Invalid(
                "max_strategy_inventory_usd_e8 must be > 0".into(),
            ));
        }
        if self.max_daily_loss_e8 <= 0 {
            return Err(DefiRiskConfigError::Invalid(
                "max_daily_loss_e8 must be > 0".into(),
            ));
        }
        if self.max_daily_gas_burn_usd_e8 <= 0 {
            return Err(DefiRiskConfigError::Invalid(
                "max_daily_gas_burn_usd_e8 must be > 0".into(),
            ));
        }
        if self.max_gas_usd_per_tx_e8 < 0 {
            return Err(DefiRiskConfigError::Invalid(
                "max_gas_usd_per_tx_e8 must be >= 0".into(),
            ));
        }
        if self.max_gas_limit == 0 {
            return Err(DefiRiskConfigError::Invalid(
                "max_gas_limit must be > 0".into(),
            ));
        }
        if self.max_consecutive_reverts == 0 {
            return Err(DefiRiskConfigError::Invalid(
                "max_consecutive_reverts must be > 0".into(),
            ));
        }
        if self.max_pending_nonces == 0 {
            return Err(DefiRiskConfigError::Invalid(
                "max_pending_nonces must be > 0".into(),
            ));
        }
        if self.max_txs_per_window == 0 || self.rate_window_ns == 0 {
            return Err(DefiRiskConfigError::Invalid(
                "max_txs_per_window and rate_window_ns must be > 0".into(),
            ));
        }
        if self.max_state_age_ns == 0 || self.heartbeat_timeout_ns == 0 {
            return Err(DefiRiskConfigError::Invalid(
                "max_state_age_ns and heartbeat_timeout_ns must be > 0".into(),
            ));
        }
        if self.max_slippage_bps < 0 || self.max_slippage_bps > 10_000 {
            return Err(DefiRiskConfigError::Invalid(
                "max_slippage_bps must be in 0..=10_000".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Error)]
pub enum DefiRiskConfigError {
    #[error("failed to read risk config '{path}': {source}")]
    Io {
        path: String,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to parse risk YAML: {0}")]
    Yaml(#[from] serde_yaml::Error),
    #[error("invalid risk config: {0}")]
    Invalid(String),
}

/// Explicit named violation across all 10 integer-checked DeFi risk gates.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum DefiRiskViolation {
    // Gate 1: Halt & Dead-Man's Switch
    #[error("gate 1 (halt): risk guard is halted: {reason}")]
    Halted { reason: String },
    #[error("gate 1 (heartbeat): chain {chain} head silent for {silent_ns}ns > limit {limit_ns}ns")]
    HeartbeatTimeout {
        chain: ChainId,
        silent_ns: u64,
        limit_ns: u64,
    },

    // Gate 2: Block Freshness & Expiry
    #[error("gate 2 (expiry): current head {current_block} > max_valid_block {max_valid_block}")]
    BlockExpired {
        current_block: u64,
        max_valid_block: u64,
    },
    #[error("gate 2 (staleness): state age {age_ns}ns > max_state_age_ns {limit_ns}ns")]
    StaleState { age_ns: u64, limit_ns: u64 },
    #[error("gate 2 (expiry): monotonic deadline {max_valid_mono_ns}ns passed at {now_mono_ns}ns")]
    IntentDeadlineExpired {
        now_mono_ns: u64,
        max_valid_mono_ns: u64,
    },

    // Gate 3: RPC Quorum & Divergence
    #[error("gate 3 (quorum): chain {chain} has {healthy} healthy providers < required {required}")]
    InsufficientRpcQuorum {
        chain: ChainId,
        healthy: u32,
        required: u32,
    },
    #[error("gate 3 (skew): chain {chain} RPC head skew {skew_blocks} > limit {limit_blocks}")]
    RpcHeadSkew {
        chain: ChainId,
        skew_blocks: u64,
        limit_blocks: u64,
    },

    // Gate 4: Atomic Net-Profit Floor
    #[error("gate 4 (profit usd): net {net_usd_e8} < min {min_usd_e8}")]
    InsufficientNetProfitUsd { net_usd_e8: UsdE8, min_usd_e8: UsdE8 },
    #[error("gate 4 (profit bps): net {}bps < min {}bps", net_bps.0, min_bps.0)]
    InsufficientNetProfitBps { net_bps: Bps, min_bps: Bps },
    #[error("gate 4 (profit math): {0}")]
    ProfitMathError(#[from] MathError),

    // Gate 5: Gas & Fee Ceiling
    #[error("gate 5 (gas usd): estimated {cost_usd_e8} > max {max_usd_e8}")]
    GasCostExceeded { cost_usd_e8: UsdE8, max_usd_e8: UsdE8 },
    #[error("gate 5 (gas price): max_fee {} wei > limit {} wei", max_fee_wei.0, limit_wei.0)]
    GasPriceExceeded { max_fee_wei: Wei, limit_wei: Wei },
    #[error("gate 5 (gas limit): gas_limit {gas_limit} > max {max_gas_limit}")]
    GasLimitExceeded { gas_limit: u64, max_gas_limit: u64 },
    #[error("gate 5 (priority fee): priority {} wei > max_fee {} wei", priority_wei.0, max_fee_wei.0)]
    PriorityExceedsMaxFee { priority_wei: Wei, max_fee_wei: Wei },

    // Gate 6: Notional & Inventory Caps
    #[error("gate 6 (notional): tx notional {notional_usd_e8} > max {max_usd_e8}")]
    TxNotionalExceeded {
        notional_usd_e8: UsdE8,
        max_usd_e8: UsdE8,
    },
    #[error("gate 6 (inventory): projected open inventory {projected_usd_e8} > max {max_usd_e8}")]
    InventoryExceeded {
        projected_usd_e8: UsdE8,
        max_usd_e8: UsdE8,
    },

    // Gate 7: Pre-Broadcast Simulation Gate
    #[error("gate 7 (sim revert): pre-broadcast simulation failed: {reason}")]
    SimulationFailed { reason: String },
    #[error("gate 7 (sim profit): simulated net {sim_net_usd_e8} < min {min_usd_e8}")]
    SimulationNetProfitBelowFloor {
        sim_net_usd_e8: UsdE8,
        min_usd_e8: UsdE8,
    },

    // Gate 8: Revert-Budget & Consecutive-Failure Circuit Breaker
    #[error("gate 8 (gas burn): daily gas burn {burned_usd_e8} >= max {max_usd_e8}")]
    DailyGasBurnExceeded {
        burned_usd_e8: UsdE8,
        max_usd_e8: UsdE8,
    },
    #[error("gate 8 (reverts): consecutive reverts {count} >= max {max}")]
    ConsecutiveRevertsExceeded { count: u32, max: u32 },
    #[error("gate 8 (daily loss): daily realized loss {loss_usd_e8} >= max {max_usd_e8}")]
    DailyLossExceeded {
        loss_usd_e8: UsdE8,
        max_usd_e8: UsdE8,
    },

    // Gate 9: Tx Rate & Pending Nonce Lock-Out
    #[error("gate 9 (rate limit): {count} txs in {window_ns}ns window >= max {max}")]
    RateLimitExceeded {
        count: usize,
        max: u32,
        window_ns: u64,
    },
    #[error("gate 9 (nonce lockout): chain {chain} pending nonces {pending} >= max {max}")]
    PendingNonceLimitExceeded {
        chain: ChainId,
        pending: u32,
        max: u32,
    },

    // Gate 10: Token & Approval Hygiene
    #[error("gate 10 (token hygiene): fee-on-transfer token {token} rejected")]
    FeeOnTransferTokenRejected { token: Address },
    #[error("gate 10 (token hygiene): rebasing token {token} rejected")]
    RebasingTokenRejected { token: Address },
    #[error("gate 10 (approval hygiene): unlimited U256::MAX approval rejected for {token}")]
    UnlimitedApprovalRejected { token: Address },
    #[error("gate 10 (token hygiene): invalid decimals {decimals} on token {token}")]
    InvalidTokenDecimals { token: Address, decimals: u8 },
}

impl DefiRiskViolation {
    /// Stable short key for replay rejection breakdown tables.
    pub const fn category(&self) -> &'static str {
        match self {
            Self::Halted { .. } => "gate1_halted",
            Self::HeartbeatTimeout { .. } => "gate1_heartbeat_timeout",
            Self::BlockExpired { .. } => "gate2_block_expired",
            Self::StaleState { .. } => "gate2_stale_state",
            Self::IntentDeadlineExpired { .. } => "gate2_deadline_expired",
            Self::InsufficientRpcQuorum { .. } => "gate3_rpc_quorum",
            Self::RpcHeadSkew { .. } => "gate3_rpc_skew",
            Self::InsufficientNetProfitUsd { .. } => "gate4_profit_usd",
            Self::InsufficientNetProfitBps { .. } => "gate4_profit_bps",
            Self::ProfitMathError(_) => "gate4_profit_math",
            Self::GasCostExceeded { .. } => "gate5_gas_usd",
            Self::GasPriceExceeded { .. } => "gate5_gas_price",
            Self::GasLimitExceeded { .. } => "gate5_gas_limit",
            Self::PriorityExceedsMaxFee { .. } => "gate5_priority_gt_max",
            Self::TxNotionalExceeded { .. } => "gate6_notional",
            Self::InventoryExceeded { .. } => "gate6_inventory",
            Self::SimulationFailed { .. } => "gate7_sim_revert",
            Self::SimulationNetProfitBelowFloor { .. } => "gate7_sim_profit",
            Self::DailyGasBurnExceeded { .. } => "gate8_daily_gas_burn",
            Self::ConsecutiveRevertsExceeded { .. } => "gate8_consecutive_reverts",
            Self::DailyLossExceeded { .. } => "gate8_daily_loss",
            Self::RateLimitExceeded { .. } => "gate9_rate_limit",
            Self::PendingNonceLimitExceeded { .. } => "gate9_nonce_lockout",
            Self::FeeOnTransferTokenRejected { .. } => "gate10_fee_on_transfer",
            Self::RebasingTokenRejected { .. } => "gate10_rebasing_token",
            Self::UnlimitedApprovalRejected { .. } => "gate10_unlimited_approval",
            Self::InvalidTokenDecimals { .. } => "gate10_invalid_decimals",
        }
    }
}

#[derive(Debug, Clone, Default)]
struct ProviderHeadState {
    healthy: bool,
    latest_block: u64,
    last_recv_mono_ns: u64,
}

#[derive(Debug, Clone, Default)]
struct ChainHealthState {
    providers: BTreeMap<u8, ProviderHeadState>,
    latest_block: u64,
    latest_wire_recv_mono_ns: u64,
    has_head: bool,
}

/// Point-in-time health snapshot for a single chain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChainHealthSnapshot {
    pub chain: ChainId,
    pub latest_block: u64,
    pub latest_wire_recv_mono_ns: u64,
    pub healthy_providers: u32,
    pub head_skew_blocks: u64,
}

/// Reservation token created when pre-trade gates pass; must be committed or rolled back.
#[derive(Debug, Clone, Copy)]
struct PendingReservation {
    chain: Option<ChainId>,
    inventory_delta_usd_e8: i128,
    rate_ts_mono_ns: u64,
}

/// Pure, synchronous, integer-checked risk engine enforcing all 10 DeFi invariants.
///
/// Used both inside [`GuardedDefiExecutor`] (live/shadow) and directly in deterministic
/// offline replay (`mm-defi-replay`).
#[derive(Debug)]
pub struct DefiRiskGuard {
    limits: DefiRiskLimits,
    halted: bool,
    halt_reason: Option<String>,
    chains: BTreeMap<ChainId, ChainHealthState>,
    pending_nonces: BTreeMap<ChainId, u32>,
    open_inventory_usd_e8: i128,
    daily_realized_pnl_e8: i128,
    daily_gas_burn_usd_e8: i128,
    consecutive_reverts: u32,
    recent_tx_mono_ns: VecDeque<u64>,
    last_any_heartbeat_mono_ns: Option<u64>,
}

impl DefiRiskGuard {
    pub fn new(limits: DefiRiskLimits) -> Self {
        let cap = (limits.max_txs_per_window as usize).saturating_add(1).min(4096);
        Self {
            limits,
            halted: false,
            halt_reason: None,
            chains: BTreeMap::new(),
            pending_nonces: BTreeMap::new(),
            open_inventory_usd_e8: 0,
            daily_realized_pnl_e8: 0,
            daily_gas_burn_usd_e8: 0,
            consecutive_reverts: 0,
            recent_tx_mono_ns: VecDeque::with_capacity(cap),
            last_any_heartbeat_mono_ns: None,
        }
    }

    pub fn limits(&self) -> &DefiRiskLimits {
        &self.limits
    }

    pub fn is_halted(&self) -> bool {
        self.halted
    }

    pub fn halt_reason(&self) -> Option<&str> {
        self.halt_reason.as_deref()
    }

    pub fn halt(&mut self, reason: impl Into<String>) {
        let reason = reason.into();
        if !self.halted {
            error!(reason = %reason, "DefiRiskGuard LATCHED HALT");
        }
        self.halted = true;
        self.halt_reason = Some(reason);
    }

    /// Explicitly resets the halt latch and optionally resets daily loss/gas/revert counters.
    pub fn operator_reset_halt(&mut self, operator_reason: &str, reset_daily_counters: bool) {
        warn!(
            operator_reason = %operator_reason,
            reset_daily_counters,
            "DefiRiskGuard operator reset halt"
        );
        self.halted = false;
        self.halt_reason = None;
        self.consecutive_reverts = 0;
        if reset_daily_counters {
            self.daily_realized_pnl_e8 = 0;
            self.daily_gas_burn_usd_e8 = 0;
        }
    }

    /// Records a newly observed block head from `provider_id` on `chain`.
    pub fn record_head_observation(
        &mut self,
        chain: ChainId,
        provider_id: u8,
        block_number: u64,
        wire_recv_mono_ns: u64,
    ) {
        let st = self.chains.entry(chain).or_default();
        let entry = st.providers.entry(provider_id).or_default();
        entry.healthy = true;
        if block_number >= entry.latest_block {
            entry.latest_block = block_number;
        }
        entry.last_recv_mono_ns = wire_recv_mono_ns;

        if !st.has_head || block_number >= st.latest_block {
            st.latest_block = block_number;
            st.latest_wire_recv_mono_ns = wire_recv_mono_ns;
            st.has_head = true;
        }
        self.last_any_heartbeat_mono_ns = Some(wire_recv_mono_ns);
    }

    /// Marks an RPC provider healthy or unhealthy (disconnected/quarantined).
    pub fn record_provider_health(&mut self, chain: ChainId, provider_id: u8, healthy: bool) {
        let st = self.chains.entry(chain).or_default();
        let entry = st.providers.entry(provider_id).or_default();
        entry.healthy = healthy;
    }

    /// Records a non-EVM feed heartbeat (e.g. Hyperliquid L1 snapshot).
    pub fn record_feed_heartbeat(&mut self, wire_recv_mono_ns: u64) {
        self.last_any_heartbeat_mono_ns = Some(wire_recv_mono_ns);
    }

    pub fn chain_health(&self, chain: ChainId) -> Option<ChainHealthSnapshot> {
        let st = self.chains.get(&chain)?;
        let (healthy, skew) = compute_quorum_and_skew(st);
        Some(ChainHealthSnapshot {
            chain,
            latest_block: st.latest_block,
            latest_wire_recv_mono_ns: st.latest_wire_recv_mono_ns,
            healthy_providers: healthy,
            head_skew_blocks: skew,
        })
    }

    pub fn pending_nonces(&self, chain: ChainId) -> u32 {
        self.pending_nonces.get(&chain).copied().unwrap_or(0)
    }

    pub fn daily_gas_burn_usd_e8(&self) -> UsdE8 {
        UsdE8(self.daily_gas_burn_usd_e8)
    }

    pub fn daily_realized_pnl_e8(&self) -> UsdE8 {
        UsdE8(self.daily_realized_pnl_e8)
    }

    pub fn consecutive_reverts(&self) -> u32 {
        self.consecutive_reverts
    }

    pub fn open_inventory_usd_e8(&self) -> UsdE8 {
        UsdE8(self.open_inventory_usd_e8)
    }

    /// Evaluates Gates 1, 2, 3, 4, 5, 6, 8, 9, and 10 without mutating pending reservations.
    /// Useful for synchronous replay evaluation.
    pub fn check_intent(
        &mut self,
        intent: &DefiIntent,
        now_mono_ns: u64,
    ) -> Result<(), DefiRiskViolation> {
        let _ = self.check_and_maybe_reserve(intent, now_mono_ns, false)?;
        Ok(())
    }

    /// Evaluates all synchronous gates and atomically reserves a pending nonce, inventory delta,
    /// and rate-limit slot when `reserve == true`.
    fn check_and_maybe_reserve(
        &mut self,
        intent: &DefiIntent,
        now_mono_ns: u64,
        reserve: bool,
    ) -> Result<Option<PendingReservation>, DefiRiskViolation> {
        // Gate 1a: Halt latch
        if self.halted {
            return Err(DefiRiskViolation::Halted {
                reason: self
                    .halt_reason
                    .clone()
                    .unwrap_or_else(|| "halted".to_string()),
            });
        }

        // Gate 8: Daily loss, daily gas burn, consecutive reverts circuit breaker
        self.check_gate8_circuit_breakers()?;

        // Gate 9a: Sliding-window rate limit
        self.prune_rate_window(now_mono_ns);
        if self.recent_tx_mono_ns.len() >= self.limits.max_txs_per_window as usize {
            return Err(DefiRiskViolation::RateLimitExceeded {
                count: self.recent_tx_mono_ns.len(),
                max: self.limits.max_txs_per_window,
                window_ns: self.limits.rate_window_ns,
            });
        }

        match intent {
            DefiIntent::EvmTx(tx) => self.check_evm_tx(tx, now_mono_ns, reserve),
            DefiIntent::HyperliquidAction(act) => self.check_hl_action(act, now_mono_ns, reserve),
            DefiIntent::CexOrder(ord) => {
                // Check heartbeat, notional cap, and inventory cap for CEX hedge leg
                if let Some(last_hb) = self.last_any_heartbeat_mono_ns {
                    let silent = now_mono_ns.saturating_sub(last_hb);
                    if silent > self.limits.heartbeat_timeout_ns {
                        self.halt(format!(
                            "feed heartbeat timeout ({silent}ns > {}ns)",
                            self.limits.heartbeat_timeout_ns
                        ));
                        return Err(DefiRiskViolation::HeartbeatTimeout {
                            chain: ChainId::Ethereum,
                            silent_ns: silent,
                            limit_ns: self.limits.heartbeat_timeout_ns,
                        });
                    }
                }
                let notional_e8 = (ord.price.raw() as i128)
                    .checked_mul(ord.qty.raw() as i128)
                    .map(|p| p / crate::amount::USD_E8_SCALE)
                    .ok_or(MathError::Overflow)?;
                if notional_e8 > self.limits.max_tx_notional_usd_e8 {
                    return Err(DefiRiskViolation::TxNotionalExceeded {
                        notional_usd_e8: UsdE8(notional_e8),
                        max_usd_e8: UsdE8(self.limits.max_tx_notional_usd_e8),
                    });
                }
                if reserve {
                    self.recent_tx_mono_ns.push_back(now_mono_ns);
                    Ok(Some(PendingReservation {
                        chain: None,
                        inventory_delta_usd_e8: 0,
                        rate_ts_mono_ns: now_mono_ns,
                    }))
                } else {
                    Ok(None)
                }
            }
        }
    }

    fn check_gate8_circuit_breakers(&mut self) -> Result<(), DefiRiskViolation> {
        if self.daily_gas_burn_usd_e8 >= self.limits.max_daily_gas_burn_usd_e8 {
            let v = DefiRiskViolation::DailyGasBurnExceeded {
                burned_usd_e8: UsdE8(self.daily_gas_burn_usd_e8),
                max_usd_e8: UsdE8(self.limits.max_daily_gas_burn_usd_e8),
            };
            self.halt(v.to_string());
            return Err(v);
        }
        if self.consecutive_reverts >= self.limits.max_consecutive_reverts {
            let v = DefiRiskViolation::ConsecutiveRevertsExceeded {
                count: self.consecutive_reverts,
                max: self.limits.max_consecutive_reverts,
            };
            self.halt(v.to_string());
            return Err(v);
        }
        let loss = -self.daily_realized_pnl_e8;
        if loss >= self.limits.max_daily_loss_e8 {
            let v = DefiRiskViolation::DailyLossExceeded {
                loss_usd_e8: UsdE8(loss),
                max_usd_e8: UsdE8(self.limits.max_daily_loss_e8),
            };
            self.halt(v.to_string());
            return Err(v);
        }
        Ok(())
    }

    fn check_evm_tx(
        &mut self,
        tx: &DefiTxIntent,
        now_mono_ns: u64,
        reserve: bool,
    ) -> Result<Option<PendingReservation>, DefiRiskViolation> {
        // Gate 3: RPC quorum & head skew + Gate 1b heartbeat + Gate 2 freshness/expiry
        let chain_state = self.chains.get(&tx.chain);
        let (healthy_providers, skew_blocks, latest_block, latest_recv_ns, has_head) =
            match chain_state {
                Some(st) => {
                    let (h, skew) = compute_quorum_and_skew(st);
                    (h, skew, st.latest_block, st.latest_wire_recv_mono_ns, st.has_head)
                }
                None => (0, 0, 0, 0, false),
            };

        if healthy_providers < self.limits.min_healthy_ws_providers {
            return Err(DefiRiskViolation::InsufficientRpcQuorum {
                chain: tx.chain,
                healthy: healthy_providers,
                required: self.limits.min_healthy_ws_providers,
            });
        }
        if skew_blocks > self.limits.max_head_skew_blocks {
            return Err(DefiRiskViolation::RpcHeadSkew {
                chain: tx.chain,
                skew_blocks,
                limit_blocks: self.limits.max_head_skew_blocks,
            });
        }

        if has_head {
            let silent_ns = now_mono_ns.saturating_sub(latest_recv_ns);
            // Gate 1b: Dead-man's switch heartbeat timeout
            if silent_ns > self.limits.heartbeat_timeout_ns {
                self.halt(format!(
                    "chain {} head silent for {}ns > {}ns",
                    tx.chain, silent_ns, self.limits.heartbeat_timeout_ns
                ));
                return Err(DefiRiskViolation::HeartbeatTimeout {
                    chain: tx.chain,
                    silent_ns,
                    limit_ns: self.limits.heartbeat_timeout_ns,
                });
            }
            // Gate 2: Block expiry & state staleness
            if latest_block > tx.max_valid_block {
                return Err(DefiRiskViolation::BlockExpired {
                    current_block: latest_block,
                    max_valid_block: tx.max_valid_block,
                });
            }
            if silent_ns > self.limits.max_state_age_ns {
                return Err(DefiRiskViolation::StaleState {
                    age_ns: silent_ns,
                    limit_ns: self.limits.max_state_age_ns,
                });
            }
        }

        // Gate 4: Atomic Net-Profit Floor (integer math only)
        let net_profit = tx
            .expected_gross_profit_usd_e8
            .checked_sub(tx.estimated_gas_cost_usd_e8)?
            .checked_sub(tx.estimated_flash_fee_usd_e8)?;
        if net_profit.0 < self.limits.min_net_profit_usd_e8 {
            return Err(DefiRiskViolation::InsufficientNetProfitUsd {
                net_usd_e8: net_profit,
                min_usd_e8: UsdE8(self.limits.min_net_profit_usd_e8),
            });
        }
        if tx.notional_usd_e8.0 > 0 && self.limits.min_net_profit_bps > 0 {
            let net_bps = UsdE8::ratio_bps_floor(net_profit, tx.notional_usd_e8)?;
            if net_bps.0 < self.limits.min_net_profit_bps {
                return Err(DefiRiskViolation::InsufficientNetProfitBps {
                    net_bps,
                    min_bps: Bps(self.limits.min_net_profit_bps),
                });
            }
        }

        // Gate 5: Gas & Fee Ceiling
        if tx.estimated_gas_cost_usd_e8.0 > self.limits.max_gas_usd_per_tx_e8 {
            return Err(DefiRiskViolation::GasCostExceeded {
                cost_usd_e8: tx.estimated_gas_cost_usd_e8,
                max_usd_e8: UsdE8(self.limits.max_gas_usd_per_tx_e8),
            });
        }
        if tx.max_fee_per_gas.0 > self.limits.max_gas_price_wei {
            return Err(DefiRiskViolation::GasPriceExceeded {
                max_fee_wei: tx.max_fee_per_gas,
                limit_wei: Wei(self.limits.max_gas_price_wei),
            });
        }
        if tx.max_priority_fee_per_gas.0 > tx.max_fee_per_gas.0 {
            return Err(DefiRiskViolation::PriorityExceedsMaxFee {
                priority_wei: tx.max_priority_fee_per_gas,
                max_fee_wei: tx.max_fee_per_gas,
            });
        }
        if tx.gas_limit > self.limits.max_gas_limit {
            return Err(DefiRiskViolation::GasLimitExceeded {
                gas_limit: tx.gas_limit,
                max_gas_limit: self.limits.max_gas_limit,
            });
        }

        // Gate 6: Notional & Inventory Caps
        if tx.notional_usd_e8.0 > self.limits.max_tx_notional_usd_e8 {
            return Err(DefiRiskViolation::TxNotionalExceeded {
                notional_usd_e8: tx.notional_usd_e8,
                max_usd_e8: UsdE8(self.limits.max_tx_notional_usd_e8),
            });
        }
        let inv_delta = if tx.is_inventory_expanding {
            tx.notional_usd_e8.0.max(0)
        } else {
            0
        };
        if inv_delta > 0 {
            let projected = self
                .open_inventory_usd_e8
                .checked_add(inv_delta)
                .ok_or(MathError::Overflow)?;
            if projected > self.limits.max_strategy_inventory_usd_e8 {
                return Err(DefiRiskViolation::InventoryExceeded {
                    projected_usd_e8: UsdE8(projected),
                    max_usd_e8: UsdE8(self.limits.max_strategy_inventory_usd_e8),
                });
            }
        }

        // Gate 9b: Pending nonce lockout per chain
        let pending = self.pending_nonces.get(&tx.chain).copied().unwrap_or(0);
        if pending >= self.limits.max_pending_nonces {
            return Err(DefiRiskViolation::PendingNonceLimitExceeded {
                chain: tx.chain,
                pending,
                max: self.limits.max_pending_nonces,
            });
        }

        // Gate 10: Token & Approval Hygiene
        self.check_gate10_token_hygiene(tx)?;

        if reserve {
            *self.pending_nonces.entry(tx.chain).or_insert(0) += 1;
            self.open_inventory_usd_e8 = self.open_inventory_usd_e8.saturating_add(inv_delta);
            self.recent_tx_mono_ns.push_back(now_mono_ns);
            Ok(Some(PendingReservation {
                chain: Some(tx.chain),
                inventory_delta_usd_e8: inv_delta,
                rate_ts_mono_ns: now_mono_ns,
            }))
        } else {
            Ok(None)
        }
    }

    fn check_hl_action(
        &mut self,
        act: &HyperliquidOrderAction,
        now_mono_ns: u64,
        reserve: bool,
    ) -> Result<Option<PendingReservation>, DefiRiskViolation> {
        // Gate 1b: Heartbeat check if feed has ever ticked
        if let Some(last_hb) = self.last_any_heartbeat_mono_ns {
            let silent = now_mono_ns.saturating_sub(last_hb);
            if silent > self.limits.heartbeat_timeout_ns {
                self.halt(format!(
                    "Hyperliquid feed silent for {silent}ns > {}ns",
                    self.limits.heartbeat_timeout_ns
                ));
                return Err(DefiRiskViolation::HeartbeatTimeout {
                    chain: ChainId::HyperEvm,
                    silent_ns: silent,
                    limit_ns: self.limits.heartbeat_timeout_ns,
                });
            }
            if silent > self.limits.max_state_age_ns {
                return Err(DefiRiskViolation::StaleState {
                    age_ns: silent,
                    limit_ns: self.limits.max_state_age_ns,
                });
            }
        }

        // Gate 2: Monotonic deadline check
        if act.max_valid_mono_ns > 0 && now_mono_ns > act.max_valid_mono_ns {
            return Err(DefiRiskViolation::IntentDeadlineExpired {
                now_mono_ns,
                max_valid_mono_ns: act.max_valid_mono_ns,
            });
        }

        // Risk-reducing actions (Cancel, reduce_only PlaceOrder, positive UpdateIsolatedMargin)
        // bypass profit floor checks so protective actions always succeed.
        let is_risk_reducing = match &act.action {
            HyperliquidActionKind::CancelOrder { .. } => true,
            HyperliquidActionKind::PlaceOrder { reduce_only, .. } => *reduce_only,
            HyperliquidActionKind::UpdateIsolatedMargin { delta_usd_e8, .. } => delta_usd_e8.0 > 0,
            HyperliquidActionKind::UpdateLeverage { .. } => false,
        };

        if !is_risk_reducing {
            // Gate 4: Net profit floor
            let net = act
                .expected_gross_profit_usd_e8
                .checked_sub(act.estimated_fee_usd_e8)?;
            if net.0 < self.limits.min_net_profit_usd_e8 {
                return Err(DefiRiskViolation::InsufficientNetProfitUsd {
                    net_usd_e8: net,
                    min_usd_e8: UsdE8(self.limits.min_net_profit_usd_e8),
                });
            }
            if act.notional_usd_e8.0 > 0 && self.limits.min_net_profit_bps > 0 {
                let bps = UsdE8::ratio_bps_floor(net, act.notional_usd_e8)?;
                if bps.0 < self.limits.min_net_profit_bps {
                    return Err(DefiRiskViolation::InsufficientNetProfitBps {
                        net_bps: bps,
                        min_bps: Bps(self.limits.min_net_profit_bps),
                    });
                }
            }
            // Gate 6: Notional & inventory caps
            if act.notional_usd_e8.0 > self.limits.max_tx_notional_usd_e8 {
                return Err(DefiRiskViolation::TxNotionalExceeded {
                    notional_usd_e8: act.notional_usd_e8,
                    max_usd_e8: UsdE8(self.limits.max_tx_notional_usd_e8),
                });
            }
            if act.is_inventory_expanding {
                let projected = self
                    .open_inventory_usd_e8
                    .checked_add(act.notional_usd_e8.0.max(0))
                    .ok_or(MathError::Overflow)?;
                if projected > self.limits.max_strategy_inventory_usd_e8 {
                    return Err(DefiRiskViolation::InventoryExceeded {
                        projected_usd_e8: UsdE8(projected),
                        max_usd_e8: UsdE8(self.limits.max_strategy_inventory_usd_e8),
                    });
                }
            }
        }

        if reserve {
            let inv_delta = if act.is_inventory_expanding && !is_risk_reducing {
                act.notional_usd_e8.0.max(0)
            } else {
                0
            };
            self.open_inventory_usd_e8 = self.open_inventory_usd_e8.saturating_add(inv_delta);
            self.recent_tx_mono_ns.push_back(now_mono_ns);
            Ok(Some(PendingReservation {
                chain: None,
                inventory_delta_usd_e8: inv_delta,
                rate_ts_mono_ns: now_mono_ns,
            }))
        } else {
            Ok(None)
        }
    }

    fn check_gate10_token_hygiene(&self, tx: &DefiTxIntent) -> Result<(), DefiRiskViolation> {
        for token in &tx.involved_tokens {
            if token.validate().is_err() {
                return Err(DefiRiskViolation::InvalidTokenDecimals {
                    token: token.address,
                    decimals: token.decimals,
                });
            }
            if token.is_fee_on_transfer
                && !self
                    .limits
                    .allowed_fee_on_transfer_tokens
                    .contains(&token.address)
            {
                return Err(DefiRiskViolation::FeeOnTransferTokenRejected {
                    token: token.address,
                });
            }
            if token.is_rebasing
                && !self.limits.allowed_rebasing_tokens.contains(&token.address)
            {
                return Err(DefiRiskViolation::RebasingTokenRejected {
                    token: token.address,
                });
            }
        }

        if tx.approval_amount == Some(RawAmount(U256::MAX)) {
            return Err(DefiRiskViolation::UnlimitedApprovalRejected { token: tx.to });
        }

        // Also inspect raw calldata for ERC-20 `approve(address,uint256)` with `U256::MAX`.
        if tx.calldata.len() == 68 && tx.calldata[0..4] == ERC20_APPROVE_SELECTOR {
            let amount = U256::from_be_slice(&tx.calldata[36..68]);
            if amount == U256::MAX {
                return Err(DefiRiskViolation::UnlimitedApprovalRejected { token: tx.to });
            }
        }
        Ok(())
    }

    fn rollback_reservation(&mut self, res: PendingReservation) {
        if let Some(chain) = res.chain
            && let Some(cnt) = self.pending_nonces.get_mut(&chain)
        {
            *cnt = cnt.saturating_sub(1);
        }
        self.open_inventory_usd_e8 = self
            .open_inventory_usd_e8
            .saturating_sub(res.inventory_delta_usd_e8);
        if let Some(pos) = self
            .recent_tx_mono_ns
            .iter()
            .rposition(|&ts| ts == res.rate_ts_mono_ns)
        {
            self.recent_tx_mono_ns.remove(pos);
        }
    }

    /// Applies a terminal transaction outcome to pending nonces, gas burn, consecutive reverts,
    /// daily PnL, and open inventory. Latches `HALT` if Gate 8 limits are breached.
    pub fn record_tx_outcome(&mut self, outcome: &TxOutcome) {
        if let Some(cnt) = self.pending_nonces.get_mut(&outcome.chain) {
            *cnt = cnt.saturating_sub(1);
        }
        self.daily_gas_burn_usd_e8 = self
            .daily_gas_burn_usd_e8
            .saturating_add(outcome.realized_gas_cost_usd_e8.0.max(0));
        self.daily_realized_pnl_e8 = self
            .daily_realized_pnl_e8
            .saturating_add(outcome.realized_pnl_usd_e8.0);
        self.open_inventory_usd_e8 = self
            .open_inventory_usd_e8
            .saturating_add(outcome.inventory_delta_usd_e8.0)
            .max(0);

        match outcome.status {
            TxStatus::Confirmed => {
                self.consecutive_reverts = 0;
            }
            TxStatus::Reverted => {
                self.consecutive_reverts = self.consecutive_reverts.saturating_add(1);
            }
            TxStatus::Dropped => {}
        }

        // Evaluate Gate 8 immediately so halt latches before the next submission attempt.
        let _ = self.check_gate8_circuit_breakers();
    }

    /// Manually record a submission timestamp (used by synchronous replay harnesses).
    pub fn record_replay_submission(&mut self, now_mono_ns: u64) {
        self.prune_rate_window(now_mono_ns);
        self.recent_tx_mono_ns.push_back(now_mono_ns);
    }

    fn prune_rate_window(&mut self, now_mono_ns: u64) {
        let cutoff = now_mono_ns.saturating_sub(self.limits.rate_window_ns);
        while let Some(&front) = self.recent_tx_mono_ns.front() {
            if front < cutoff {
                self.recent_tx_mono_ns.pop_front();
            } else {
                break;
            }
        }
    }
}

fn compute_quorum_and_skew(st: &ChainHealthState) -> (u32, u64) {
    let mut healthy = 0u32;
    let mut min_block = u64::MAX;
    let mut max_block = 0u64;
    for prov in st.providers.values() {
        if prov.healthy {
            healthy += 1;
            if prov.latest_block > 0 {
                min_block = min_block.min(prov.latest_block);
                max_block = max_block.max(prov.latest_block);
            }
        }
    }
    let skew = if healthy >= 2 && min_block <= max_block {
        max_block - min_block
    } else {
        0
    };
    (healthy, skew)
}

/// Non-bypassable structural risk wrapper around any [`DefiExecutor`].
///
/// The inner executor field is intentionally **private** so no strategy or runner can bypass
/// the 10 pre-trade, simulation, rate-limit, nonce-lockout, and circuit-breaker gates.
pub struct GuardedDefiExecutor<E> {
    inner: E,
    guard: Arc<Mutex<DefiRiskGuard>>,
    clock: MonotonicClock,
}

impl<E: DefiExecutor> GuardedDefiExecutor<E> {
    pub fn new(inner: E, guard: Arc<Mutex<DefiRiskGuard>>, clock: MonotonicClock) -> Self {
        Self {
            inner,
            guard,
            clock,
        }
    }

    pub fn guard(&self) -> Arc<Mutex<DefiRiskGuard>> {
        Arc::clone(&self.guard)
    }

    pub fn record_head_observation(
        &self,
        chain: ChainId,
        provider_id: u8,
        block_number: u64,
        wire_recv_mono_ns: u64,
    ) {
        self.guard
            .lock()
            .record_head_observation(chain, provider_id, block_number, wire_recv_mono_ns);
    }

    pub fn record_provider_health(&self, chain: ChainId, provider_id: u8, healthy: bool) {
        self.guard
            .lock()
            .record_provider_health(chain, provider_id, healthy);
    }

    pub fn record_feed_heartbeat(&self, wire_recv_mono_ns: u64) {
        self.guard.lock().record_feed_heartbeat(wire_recv_mono_ns);
    }

    pub async fn halt_and_cancel_pending(
        &self,
        chain: ChainId,
        reason: impl Into<String>,
    ) -> Result<(), DefiExecError> {
        {
            self.guard.lock().halt(reason);
        }
        self.inner.emergency_cancel_pending(chain).await
    }
}

#[async_trait]
impl<E: DefiExecutor> DefiExecutor for GuardedDefiExecutor<E> {
    async fn simulate(&self, intent: &DefiIntent) -> Result<SimOutcome, DefiExecError> {
        self.inner.simulate(intent).await
    }

    async fn submit(&self, intent: &DefiIntent) -> Result<TxSubmissionAck, DefiExecError> {
        let now_mono_ns = self.clock.now_mono_ns();

        // Scope mutex strictly before any `.await`.
        let (reservation, needs_sim, min_sim_profit_e8) = {
            let mut g = self.guard.lock();
            let res = g.check_and_maybe_reserve(intent, now_mono_ns, true)?;
            let needs_sim = match intent {
                DefiIntent::EvmTx(tx) => {
                    g.limits.require_eth_call_sim
                        && !(g.limits.allow_sim_waiver && tx.waive_eth_call_sim)
                }
                _ => false,
            };
            let min_profit = g.limits.min_net_profit_usd_e8;
            (res, needs_sim, min_profit)
        };

        // Gate 7: Pre-broadcast `eth_call` simulation gate
        if needs_sim {
            let sim_res = self.inner.simulate(intent).await;
            match sim_res {
                Ok(sim) if !sim.success => {
                    if let Some(res) = reservation {
                        self.guard.lock().rollback_reservation(res);
                    }
                    return Err(DefiExecError::RiskRejected(
                        DefiRiskViolation::SimulationFailed {
                            reason: sim
                                .revert_reason
                                .unwrap_or_else(|| "execution reverted".to_string()),
                        },
                    ));
                }
                Ok(sim) if sim.simulated_net_profit_usd_e8.0 < min_sim_profit_e8 => {
                    if let Some(res) = reservation {
                        self.guard.lock().rollback_reservation(res);
                    }
                    return Err(DefiExecError::RiskRejected(
                        DefiRiskViolation::SimulationNetProfitBelowFloor {
                            sim_net_usd_e8: sim.simulated_net_profit_usd_e8,
                            min_usd_e8: UsdE8(min_sim_profit_e8),
                        },
                    ));
                }
                Ok(_) => {}
                Err(err) => {
                    if let Some(res) = reservation {
                        self.guard.lock().rollback_reservation(res);
                    }
                    return Err(err);
                }
            }
        }

        match self.inner.submit(intent).await {
            Ok(ack) => Ok(ack),
            Err(err) => {
                if let Some(res) = reservation {
                    self.guard.lock().rollback_reservation(res);
                }
                Err(err)
            }
        }
    }

    async fn poll_outcomes(&self) -> Result<Vec<TxOutcome>, DefiExecError> {
        let outcomes = self.inner.poll_outcomes().await?;
        let mut cancel_chains = Vec::new();
        {
            let mut g = self.guard.lock();
            let was_halted = g.is_halted();
            for outcome in &outcomes {
                g.record_tx_outcome(outcome);
            }
            if !was_halted && g.is_halted() {
                cancel_chains.extend(g.chains.keys().copied());
            }
        }
        for chain in cancel_chains {
            let _ = self.inner.emergency_cancel_pending(chain).await;
        }
        Ok(outcomes)
    }

    async fn emergency_cancel_pending(&self, chain: ChainId) -> Result<(), DefiExecError> {
        self.inner.emergency_cancel_pending(chain).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::amount::TokenMeta;
    use crate::events::BroadcastMode;
    use alloy_primitives::{B256, Bytes};
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct MockExecutor {
        sim_outcome: Mutex<SimOutcome>,
        submitted_count: AtomicUsize,
        cancel_count: AtomicUsize,
        queued_outcomes: Mutex<Vec<TxOutcome>>,
    }

    impl MockExecutor {
        fn new_passing() -> Self {
            Self {
                sim_outcome: Mutex::new(SimOutcome {
                    success: true,
                    gas_used: 200_000,
                    simulated_net_profit_usd_e8: UsdE8::from_dollars(5),
                    return_data: Bytes::new(),
                    revert_reason: None,
                }),
                submitted_count: AtomicUsize::new(0),
                cancel_count: AtomicUsize::new(0),
                queued_outcomes: Mutex::new(Vec::new()),
            }
        }
    }

    #[async_trait]
    impl DefiExecutor for MockExecutor {
        async fn simulate(&self, _intent: &DefiIntent) -> Result<SimOutcome, DefiExecError> {
            Ok(self.sim_outcome.lock().clone())
        }

        async fn submit(&self, intent: &DefiIntent) -> Result<TxSubmissionAck, DefiExecError> {
            self.submitted_count.fetch_add(1, Ordering::SeqCst);
            let chain = match intent {
                DefiIntent::EvmTx(tx) => tx.chain,
                _ => ChainId::Ethereum,
            };
            Ok(TxSubmissionAck {
                chain,
                tx_hash: B256::repeat_byte(0xAA),
                nonce: Some(1),
                submitted_mono_ns: 1_000,
                provider_name: "mock".to_string(),
            })
        }

        async fn poll_outcomes(&self) -> Result<Vec<TxOutcome>, DefiExecError> {
            let mut q = self.queued_outcomes.lock();
            Ok(std::mem::take(&mut *q))
        }

        async fn emergency_cancel_pending(&self, _chain: ChainId) -> Result<(), DefiExecError> {
            self.cancel_count.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    fn sample_tx() -> DefiTxIntent {
        DefiTxIntent {
            strategy_id: "test_strat".to_string(),
            chain: ChainId::HyperEvm,
            target_block: 100,
            max_valid_block: 102,
            to: Address::repeat_byte(0x11),
            calldata: Bytes::from_static(&[0xde, 0xad, 0xbe, 0xef]),
            value_wei: Wei::ZERO,
            gas_limit: 500_000,
            max_fee_per_gas: Wei::from_gwei(20),
            max_priority_fee_per_gas: Wei::from_gwei(2),
            expected_gross_profit_usd_e8: UsdE8::from_dollars(10),
            estimated_gas_cost_usd_e8: UsdE8::from_dollars(1),
            estimated_flash_fee_usd_e8: UsdE8::from_cents(10),
            notional_usd_e8: UsdE8::from_dollars(500),
            min_out_guard: None,
            broadcast_mode: BroadcastMode::PublicFanout,
            involved_tokens: vec![
                TokenMeta::new(ChainId::HyperEvm, Address::repeat_byte(0x22), 6, false, false)
                    .unwrap(),
            ],
            approval_amount: None,
            is_inventory_expanding: false,
            waive_eth_call_sim: false,
        }
    }

    fn setup_guard(limits: DefiRiskLimits, head_mono_ns: u64) -> DefiRiskGuard {
        let mut g = DefiRiskGuard::new(limits);
        g.record_head_observation(ChainId::HyperEvm, 0, 100, head_mono_ns);
        g.record_head_observation(ChainId::HyperEvm, 1, 100, head_mono_ns);
        g
    }

    #[test]
    fn gate1_halt_and_heartbeat_timeout_reject_and_latch() {
        let mut g = setup_guard(DefiRiskLimits::default(), 1_000_000_000);
        let intent = DefiIntent::EvmTx(sample_tx());

        // 16s silence > 15s heartbeat_timeout_ns => rejects and latches HALT
        let err = g.check_intent(&intent, 17_000_000_001).unwrap_err();
        assert!(matches!(err, DefiRiskViolation::HeartbeatTimeout { .. }));
        assert!(g.is_halted());

        // Subsequent fresh head does NOT clear latched HALT without operator reset
        g.record_head_observation(ChainId::HyperEvm, 0, 101, 18_000_000_000);
        let err2 = g.check_intent(&intent, 18_000_000_100).unwrap_err();
        assert!(matches!(err2, DefiRiskViolation::Halted { .. }));

        g.operator_reset_halt("operator verified feed", false);
        assert!(g.check_intent(&intent, 18_000_000_100).is_ok());
    }

    #[test]
    fn gate2_block_expiry_and_state_staleness_reject() {
        let mut g = setup_guard(DefiRiskLimits::default(), 1_000_000_000);
        let intent = DefiIntent::EvmTx(sample_tx());

        // 5s age > 4s max_state_age_ns (still < 15s heartbeat)
        let err = g.check_intent(&intent, 6_000_000_000).unwrap_err();
        assert!(matches!(err, DefiRiskViolation::StaleState { .. }));

        // Head advanced past max_valid_block (102)
        g.record_head_observation(ChainId::HyperEvm, 0, 103, 6_000_000_000);
        g.record_head_observation(ChainId::HyperEvm, 1, 103, 6_000_000_000);
        let err2 = g.check_intent(&intent, 6_000_000_100).unwrap_err();
        assert!(matches!(err2, DefiRiskViolation::BlockExpired { .. }));
    }

    #[test]
    fn gate3_rpc_quorum_and_head_skew_reject() {
        let limits = DefiRiskLimits {
            min_healthy_ws_providers: 2,
            max_head_skew_blocks: 2,
            ..DefiRiskLimits::default()
        };
        let mut g = setup_guard(limits, 1_000_000_000);
        let intent = DefiIntent::EvmTx(sample_tx());

        // Skew of 3 blocks > limit 2
        g.record_head_observation(ChainId::HyperEvm, 1, 103, 1_000_000_000);
        let err = g.check_intent(&intent, 1_000_000_100).unwrap_err();
        assert!(matches!(err, DefiRiskViolation::RpcHeadSkew { skew_blocks: 3, .. }));

        // Drop provider 1 => healthy = 1 < required 2
        g.record_provider_health(ChainId::HyperEvm, 1, false);
        let err2 = g.check_intent(&intent, 1_000_000_100).unwrap_err();
        assert!(matches!(
            err2,
            DefiRiskViolation::InsufficientRpcQuorum { healthy: 1, required: 2, .. }
        ));
    }

    #[test]
    fn gate4_atomic_net_profit_usd_and_bps_floors() {
        let mut g = setup_guard(DefiRiskLimits::default(), 1_000_000_000);

        // Net profit = $1.40 - $1.00 - $0.10 = $0.30 < $0.50 floor
        let mut low_usd = sample_tx();
        low_usd.expected_gross_profit_usd_e8 = UsdE8::from_cents(140);
        let err = g.check_intent(&DefiIntent::EvmTx(low_usd), 1_000_000_100).unwrap_err();
        assert!(matches!(err, DefiRiskViolation::InsufficientNetProfitUsd { .. }));

        // Net profit = $0.60 on $500 notional = 12 bps < 15 bps floor
        let mut low_bps = sample_tx();
        low_bps.expected_gross_profit_usd_e8 = UsdE8::from_cents(170); // net = $0.60
        let err2 = g.check_intent(&DefiIntent::EvmTx(low_bps), 1_000_000_100).unwrap_err();
        assert!(matches!(
            err2,
            DefiRiskViolation::InsufficientNetProfitBps { net_bps: Bps(12), .. }
        ));
    }

    #[test]
    fn gate5_gas_usd_price_and_limit_ceilings() {
        let mut g = setup_guard(DefiRiskLimits::default(), 1_000_000_000);

        let mut high_gas_usd = sample_tx();
        high_gas_usd.estimated_gas_cost_usd_e8 = UsdE8::from_dollars(3); // > $2 cap
        assert!(matches!(
            g.check_intent(&DefiIntent::EvmTx(high_gas_usd), 1_000_000_100),
            Err(DefiRiskViolation::GasCostExceeded { .. })
        ));

        let mut high_gas_price = sample_tx();
        high_gas_price.max_fee_per_gas = Wei::from_gwei(600); // > 500 gwei
        assert!(matches!(
            g.check_intent(&DefiIntent::EvmTx(high_gas_price), 1_000_000_100),
            Err(DefiRiskViolation::GasPriceExceeded { .. })
        ));

        let mut high_gas_limit = sample_tx();
        high_gas_limit.gas_limit = 2_500_000; // > 2M
        assert!(matches!(
            g.check_intent(&DefiIntent::EvmTx(high_gas_limit), 1_000_000_100),
            Err(DefiRiskViolation::GasLimitExceeded { .. })
        ));
    }

    #[test]
    fn gate6_notional_and_inventory_caps() {
        let mut g = setup_guard(DefiRiskLimits::default(), 1_000_000_000);

        let mut huge_notional = sample_tx();
        huge_notional.notional_usd_e8 = UsdE8::from_dollars(1_500); // > $1,000 cap
        huge_notional.expected_gross_profit_usd_e8 = UsdE8::from_dollars(50);
        assert!(matches!(
            g.check_intent(&DefiIntent::EvmTx(huge_notional), 1_000_000_100),
            Err(DefiRiskViolation::TxNotionalExceeded { .. })
        ));

        // Open inventory = $2,200 + $500 expanding tx = $2,700 > $2,500 cap
        g.open_inventory_usd_e8 = UsdE8::from_dollars(2_200).0;
        let mut inv_tx = sample_tx();
        inv_tx.is_inventory_expanding = true;
        assert!(matches!(
            g.check_intent(&DefiIntent::EvmTx(inv_tx), 1_000_000_100),
            Err(DefiRiskViolation::InventoryExceeded { .. })
        ));
    }

    #[tokio::test]
    async fn gate7_pre_broadcast_simulation_blocks_revert_and_low_profit_and_rolls_back_nonce() {
        let clock = MonotonicClock::new();
        let now_ns = clock.now_mono_ns();
        let limits = DefiRiskLimits::default();
        let guard = Arc::new(Mutex::new(setup_guard(limits, now_ns)));
        let mock = MockExecutor::new_passing();
        mock.sim_outcome.lock().success = false;
        mock.sim_outcome.lock().revert_reason = Some("slippage exceeded".into());

        let guarded = GuardedDefiExecutor::new(mock, Arc::clone(&guard), clock);
        let err = guarded.submit(&DefiIntent::EvmTx(sample_tx())).await.unwrap_err();
        assert!(matches!(
            err,
            DefiExecError::RiskRejected(DefiRiskViolation::SimulationFailed { .. })
        ));
        // Nonce reservation MUST have been rolled back on sim failure!
        assert_eq!(guard.lock().pending_nonces(ChainId::HyperEvm), 0);

        // Now test sim succeeding but below min_net_profit_usd_e8 ($0.50)
        let clock2 = MonotonicClock::new();
        let guard2 = Arc::new(Mutex::new(setup_guard(
            DefiRiskLimits::default(),
            clock2.now_mono_ns(),
        )));
        let mock2 = MockExecutor::new_passing();
        mock2.sim_outcome.lock().simulated_net_profit_usd_e8 = UsdE8::from_cents(10);
        let guarded2 = GuardedDefiExecutor::new(mock2, Arc::clone(&guard2), clock2);
        let err2 = guarded2
            .submit(&DefiIntent::EvmTx(sample_tx()))
            .await
            .unwrap_err();
        assert!(matches!(
            err2,
            DefiExecError::RiskRejected(DefiRiskViolation::SimulationNetProfitBelowFloor { .. })
        ));
        assert_eq!(guard2.lock().pending_nonces(ChainId::HyperEvm), 0);
    }

    #[test]
    fn gate8_reverts_gas_burn_and_daily_loss_latch_halt() {
        let mut g = setup_guard(DefiRiskLimits::default(), 1_000_000_000);
        for _ in 0..3 {
            g.record_tx_outcome(&TxOutcome {
                strategy_id: "test".into(),
                chain: ChainId::HyperEvm,
                tx_hash: B256::ZERO,
                status: TxStatus::Reverted,
                block_number: Some(100),
                gas_used: 200_000,
                realized_gas_cost_usd_e8: UsdE8::from_dollars(1),
                realized_pnl_usd_e8: UsdE8::from_dollars(-1),
                inventory_delta_usd_e8: UsdE8::ZERO,
                reason: Some("revert".into()),
            });
        }
        assert!(g.is_halted());
        assert!(matches!(
            g.check_intent(&DefiIntent::EvmTx(sample_tx()), 1_000_000_100),
            Err(DefiRiskViolation::Halted { .. })
        ));

        // Test daily gas burn trip independently
        let mut g2 = setup_guard(DefiRiskLimits::default(), 1_000_000_000);
        g2.record_tx_outcome(&TxOutcome {
            strategy_id: "test".into(),
            chain: ChainId::HyperEvm,
            tx_hash: B256::ZERO,
            status: TxStatus::Confirmed,
            block_number: Some(100),
            gas_used: 500_000,
            realized_gas_cost_usd_e8: UsdE8::from_dollars(25), // == max_daily_gas_burn
            realized_pnl_usd_e8: UsdE8::from_dollars(10),
            inventory_delta_usd_e8: UsdE8::ZERO,
            reason: None,
        });
        assert!(g2.is_halted());

        // Test daily loss trip independently
        let mut g3 = setup_guard(DefiRiskLimits::default(), 1_000_000_000);
        g3.record_tx_outcome(&TxOutcome {
            strategy_id: "test".into(),
            chain: ChainId::HyperEvm,
            tx_hash: B256::ZERO,
            status: TxStatus::Confirmed,
            block_number: Some(100),
            gas_used: 100_000,
            realized_gas_cost_usd_e8: UsdE8::from_dollars(1),
            realized_pnl_usd_e8: UsdE8::from_dollars(-100), // == max_daily_loss
            inventory_delta_usd_e8: UsdE8::ZERO,
            reason: None,
        });
        assert!(g3.is_halted());
    }

    #[tokio::test]
    async fn gate9_pending_nonce_lockout_and_rate_limit() {
        let clock = MonotonicClock::new();
        let now_ns = clock.now_mono_ns();
        let limits = DefiRiskLimits {
            max_pending_nonces: 1,
            max_txs_per_window: 2,
            ..DefiRiskLimits::default()
        };
        let guard = Arc::new(Mutex::new(setup_guard(limits, now_ns)));
        let mock = MockExecutor::new_passing();
        let guarded = GuardedDefiExecutor::new(mock, Arc::clone(&guard), clock);

        // First tx succeeds and consumes the 1 pending nonce slot.
        guarded.submit(&DefiIntent::EvmTx(sample_tx())).await.unwrap();
        assert_eq!(guard.lock().pending_nonces(ChainId::HyperEvm), 1);

        // Second tx while first is pending MUST fail with PendingNonceLimitExceeded.
        let err = guarded.submit(&DefiIntent::EvmTx(sample_tx())).await.unwrap_err();
        assert!(matches!(
            err,
            DefiExecError::RiskRejected(DefiRiskViolation::PendingNonceLimitExceeded {
                pending: 1,
                max: 1,
                ..
            })
        ));

        // Confirm first tx -> frees nonce slot
        guard.lock().record_tx_outcome(&TxOutcome {
            strategy_id: "test".into(),
            chain: ChainId::HyperEvm,
            tx_hash: B256::repeat_byte(0xAA),
            status: TxStatus::Confirmed,
            block_number: Some(101),
            gas_used: 200_000,
            realized_gas_cost_usd_e8: UsdE8::from_dollars(1),
            realized_pnl_usd_e8: UsdE8::from_dollars(5),
            inventory_delta_usd_e8: UsdE8::ZERO,
            reason: None,
        });
        // Second tx now succeeds (total 2 in rate window)
        guarded.submit(&DefiIntent::EvmTx(sample_tx())).await.unwrap();
        guard.lock().record_tx_outcome(&TxOutcome {
            strategy_id: "test".into(),
            chain: ChainId::HyperEvm,
            tx_hash: B256::repeat_byte(0xAA),
            status: TxStatus::Confirmed,
            block_number: Some(102),
            gas_used: 200_000,
            realized_gas_cost_usd_e8: UsdE8::from_dollars(1),
            realized_pnl_usd_e8: UsdE8::from_dollars(5),
            inventory_delta_usd_e8: UsdE8::ZERO,
            reason: None,
        });
        // Third tx within 60s window hits rate limit (max 2)
        let err2 = guarded.submit(&DefiIntent::EvmTx(sample_tx())).await.unwrap_err();
        assert!(matches!(
            err2,
            DefiExecError::RiskRejected(DefiRiskViolation::RateLimitExceeded { count: 2, max: 2, .. })
        ));
    }

    #[test]
    fn gate10_token_hygiene_and_unlimited_approval_rejected() {
        let mut g = setup_guard(DefiRiskLimits::default(), 1_000_000_000);

        let mut fot_tx = sample_tx();
        fot_tx.involved_tokens = vec![
            TokenMeta::new(ChainId::HyperEvm, Address::repeat_byte(0x33), 18, true, false).unwrap(),
        ];
        assert!(matches!(
            g.check_intent(&DefiIntent::EvmTx(fot_tx), 1_000_000_100),
            Err(DefiRiskViolation::FeeOnTransferTokenRejected { .. })
        ));

        let mut rebasing_tx = sample_tx();
        rebasing_tx.involved_tokens = vec![
            TokenMeta::new(ChainId::HyperEvm, Address::repeat_byte(0x44), 18, false, true).unwrap(),
        ];
        assert!(matches!(
            g.check_intent(&DefiIntent::EvmTx(rebasing_tx), 1_000_000_100),
            Err(DefiRiskViolation::RebasingTokenRejected { .. })
        ));

        // Unlimited approval via calldata even if approval_amount is None
        let mut unlimited_calldata = Vec::with_capacity(68);
        unlimited_calldata.extend_from_slice(&ERC20_APPROVE_SELECTOR);
        unlimited_calldata.extend_from_slice(&[0u8; 32]); // spender
        unlimited_calldata.extend_from_slice(&[0xffu8; 32]); // U256::MAX
        let mut approve_tx = sample_tx();
        approve_tx.calldata = Bytes::from(unlimited_calldata);
        assert!(matches!(
            g.check_intent(&DefiIntent::EvmTx(approve_tx), 1_000_000_100),
            Err(DefiRiskViolation::UnlimitedApprovalRejected { .. })
        ));
    }
}
