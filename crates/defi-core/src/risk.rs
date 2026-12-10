use std::collections::{BTreeMap, VecDeque};
use std::path::Path;
use std::sync::Arc;

use alloy_primitives::{Address, U256, address};
use async_trait::async_trait;
use mm_core::MonotonicClock;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tracing::{error, warn};

use crate::amount::{Bps, ChainId, MathError, RawAmount, UsdE8, Wei};
use crate::events::{
    DefiIntent, DefiTxIntent, ExecutionVenue, HyperliquidActionKind, HyperliquidOrderAction,
    SimOutcome, SubmitFill, TxOutcome, TxStatus, TxSubmissionAck,
};
use crate::traits::{DefiExecError, DefiExecutor};

/// ERC-20 `approve(address,uint256)` 4-byte function selector (`0x095ea7b3`).
const ERC20_APPROVE_SELECTOR: [u8; 4] = [0x09, 0x5e, 0xa7, 0xb3];

/// Seconds per UTC day for deterministic daily counter rollover.
pub const SECS_PER_UTC_DAY: u64 = 86_400;

/// Risk-reducing intents may fill the Gate 9a sliding window up to this multiple of
/// `max_txs_per_window` (entries stop at `1x`), reserving exit capacity after an entry burst.
pub const RISK_REDUCING_RATE_HEADROOM_FACTOR: u32 = 2;

/// Well-known Hardhat / Anvil default dev-chain account addresses (#0..#9 from the public
/// `"test test test test test test test test test test test junk"` mnemonic).
///
/// Their private keys are publicly known and continuously swept by bots on every mainnet;
/// live pre-flight checks and custody configs MUST unconditionally reject them (C-C).
pub const KNOWN_DEV_CHAIN_ADDRESSES: [Address; 10] = [
    address!("0xf39Fd6e51aad88F6F4ce6aB8827279cffFb92266"), // #0
    address!("0x70997970C51812dc3A010C7d01b50e0d17dc79C8"), // #1
    address!("0x3C44CdDdB6a900fa2b585dd299e03d12FA4293BC"), // #2
    address!("0x90F79bf6EB2c4f870365E785982E1f101E93b906"), // #3
    address!("0x15d34AAf54267DB7D7c367839AAf71A00a2C6A65"), // #4
    address!("0x9965507D1a55bcC2695C58ba16FB37d819B0A4dc"), // #5
    address!("0x976EA74026E726554dB657fA54763abd0C3a0aa9"), // #6
    address!("0x14dC79964da2C08b23698B3D3cc7Ca32193d9955"), // #7
    address!("0x23618e81E3f5cdF7f54C3d65f7FBc0aBf5B21E8f"), // #8
    address!("0xa0Ee7A142d267C1f36714E4a8F75612F20a79720"), // #9
];

/// Returns `true` if `addr` is one of the 10 well-known public-key Hardhat/Anvil dev accounts.
#[inline]
pub fn is_known_dev_chain_address(addr: Address) -> bool {
    KNOWN_DEV_CHAIN_ADDRESSES.contains(&addr)
}

/// Integer-checked risk configuration matching `config/defi_risk.example.yaml`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DefiRiskLimits {
    /// Maximum single-transaction notional (`UsdE8`).
    pub max_tx_notional_usd_e8: i128,
    /// Maximum native `msg.value` allowed per single EVM transaction (`wei`).
    #[serde(default = "default_max_tx_value_wei")]
    pub max_tx_value_wei: u128,
    /// Maximum open non-atomic strategy inventory (`UsdE8`).
    pub max_strategy_inventory_usd_e8: i128,
    /// Hard daily loss kill-switch (`UsdE8`, positive magnitude; enforces realized + unrealized loss).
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
    /// Require non-zero `min_out_guard` on all non-risk-reducing EVM transactions.
    #[serde(default)]
    pub require_min_out_guard: bool,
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

const fn default_max_tx_value_wei() -> u128 {
    1_000_000_000_000_000_000_000 // 1,000 native tokens hard wei ceiling (paired with USD value cap)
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
            max_tx_notional_usd_e8: 100_000_000_000,            // $1,000.00
            max_tx_value_wei: default_max_tx_value_wei(),
            max_strategy_inventory_usd_e8: 250_000_000_000,     // $2,500.00
            max_daily_loss_e8: UsdE8::from_usd_cents(3_500).0,  // $35.00 (AGENTS.md $30-$40 cap)
            max_daily_gas_burn_usd_e8: 2_500_000_000,           // $25.00
            max_gas_usd_per_tx_e8: 200_000_000,                 // $2.00
            max_gas_price_wei: default_max_gas_price_wei(),
            max_gas_limit: default_max_gas_limit(),
            min_net_profit_usd_e8: 50_000_000,                  // $0.50
            min_net_profit_bps: 15,
            max_slippage_bps: 30,
            require_min_out_guard: false,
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
    #[error("gate 1 (venue heartbeat): venue {venue} silent for {silent_ns}ns > limit {limit_ns}ns")]
    VenueHeartbeatTimeout {
        venue: ExecutionVenue,
        silent_ns: u64,
        limit_ns: u64,
    },
    #[error("gate 1 (venue heartbeat): no heartbeat observed yet for venue {venue}")]
    NoVenueHeartbeat { venue: ExecutionVenue },

    // Gate 2: Block Freshness & Expiry
    #[error("gate 2 (no head): no block head observed yet for chain {chain}")]
    NoHeadObserved { chain: ChainId },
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

    // Gate 6: Notional, Native Value & Inventory Caps
    #[error("gate 6 (notional): tx notional {notional_usd_e8} > max {max_usd_e8}")]
    TxNotionalExceeded {
        notional_usd_e8: UsdE8,
        max_usd_e8: UsdE8,
    },
    #[error("gate 6 (value wei): tx value {} wei > max {} wei", value_wei.0, max_value_wei.0)]
    TxValueWeiExceeded {
        value_wei: Wei,
        max_value_wei: Wei,
    },
    #[error("gate 6 (value usd): tx native value {value_usd_e8} > max {max_usd_e8}")]
    TxValueUsdExceeded {
        value_usd_e8: UsdE8,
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
    #[error(
        "gate 8 (experiment loss): max(ledger loss {ledger_loss_usd_e8}, equity drawdown {equity_drawdown_usd_e8}) >= max {max_usd_e8}"
    )]
    ExperimentLossExceeded {
        ledger_loss_usd_e8: UsdE8,
        equity_drawdown_usd_e8: UsdE8,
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

    // Gate 10: Token, Approval, Slippage & Min-Out Hygiene
    #[error("gate 10 (token hygiene): fee-on-transfer token {token} rejected")]
    FeeOnTransferTokenRejected { token: Address },
    #[error("gate 10 (token hygiene): rebasing token {token} rejected")]
    RebasingTokenRejected { token: Address },
    #[error("gate 10 (approval hygiene): unlimited U256::MAX approval rejected for {token}")]
    UnlimitedApprovalRejected { token: Address },
    #[error("gate 10 (token hygiene): invalid decimals {decimals} on token {token}")]
    InvalidTokenDecimals { token: Address, decimals: u8 },
    #[error("gate 10 (slippage): slippage {}bps exceeds max {}bps", slippage_bps.0, max_slippage_bps.0)]
    SlippageExceeded {
        slippage_bps: Bps,
        max_slippage_bps: Bps,
    },
    #[error("gate 10 (min_out_guard): {reason}")]
    InvalidMinOutGuard { reason: String },
}

impl DefiRiskViolation {
    /// Stable short key for replay rejection breakdown tables.
    pub const fn category(&self) -> &'static str {
        match self {
            Self::Halted { .. } => "gate1_halted",
            Self::HeartbeatTimeout { .. } => "gate1_heartbeat_timeout",
            Self::VenueHeartbeatTimeout { .. } => "gate1_venue_heartbeat_timeout",
            Self::NoVenueHeartbeat { .. } => "gate1_no_venue_heartbeat",
            Self::NoHeadObserved { .. } => "gate2_no_head_observed",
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
            Self::TxValueWeiExceeded { .. } => "gate6_value_wei",
            Self::TxValueUsdExceeded { .. } => "gate6_value_usd",
            Self::InventoryExceeded { .. } => "gate6_inventory",
            Self::SimulationFailed { .. } => "gate7_sim_revert",
            Self::SimulationNetProfitBelowFloor { .. } => "gate7_sim_profit",
            Self::DailyGasBurnExceeded { .. } => "gate8_daily_gas_burn",
            Self::ConsecutiveRevertsExceeded { .. } => "gate8_consecutive_reverts",
            Self::DailyLossExceeded { .. } => "gate8_daily_loss",
            Self::ExperimentLossExceeded { .. } => "gate8_experiment_loss",
            Self::RateLimitExceeded { .. } => "gate9_rate_limit",
            Self::PendingNonceLimitExceeded { .. } => "gate9_nonce_lockout",
            Self::FeeOnTransferTokenRejected { .. } => "gate10_fee_on_transfer",
            Self::RebasingTokenRejected { .. } => "gate10_rebasing_token",
            Self::UnlimitedApprovalRejected { .. } => "gate10_unlimited_approval",
            Self::InvalidTokenDecimals { .. } => "gate10_invalid_decimals",
            Self::SlippageExceeded { .. } => "gate10_slippage_exceeded",
            Self::InvalidMinOutGuard { .. } => "gate10_invalid_min_out_guard",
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

/// Counters of [`DefiRiskGuard`] that must survive a restart, persisted by
/// [`crate::risk_state::DefiRiskStateStore`] (M2). All money fields are `1e-8` USD integers.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DefiRiskDurableState {
    /// UTC day (`unix_seconds / 86_400`) the daily counters belong to; `None` before the first
    /// day was observed.
    pub utc_day_index: Option<u64>,
    pub daily_realized_pnl_e8: i128,
    pub daily_gas_burn_usd_e8: i128,
    pub consecutive_reverts: u32,
    pub halted: bool,
    pub halt_reason: Option<String>,
    /// Venue account equity when the experiment first saw the account flat; `None` until then.
    /// Files written before this field existed read as `None`.
    #[serde(default)]
    pub start_equity_usd_e8: Option<i128>,
    /// Realized PnL of the whole experiment. Unlike the daily counter it never rolls over at
    /// `00:00 UTC`. Files written before this field existed read as `0`.
    #[serde(default)]
    pub experiment_realized_pnl_e8: i128,
}

/// Whether Gate 9a's sliding-window cap may refuse a submission.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RateGate {
    Enforce,
    /// A reduce-only venue flatten on halt or shutdown (see
    /// [`GuardedDefiExecutor::submit_emergency_flatten`]): counted in the window, never refused
    /// by it, like `emergency_cancel_pending`.
    EmergencyFlatten,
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
    unrealized_pnl_by_strategy: BTreeMap<String, i128>,
    daily_gas_burn_usd_e8: i128,
    consecutive_reverts: u32,
    recent_tx_mono_ns: VecDeque<u64>,
    venue_heartbeats: BTreeMap<ExecutionVenue, u64>,
    native_prices_usd_e8: BTreeMap<ChainId, i64>,
    current_utc_day: Option<u64>,
    /// Realized PnL since the experiment started; never reset by the UTC day rollover.
    experiment_realized_pnl_e8: i128,
    /// Venue equity when the experiment first saw the account flat (persisted).
    start_equity_usd_e8: Option<i128>,
    /// Latest venue equity read this process (re-read on startup, not persisted).
    live_equity_usd_e8: Option<i128>,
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
            unrealized_pnl_by_strategy: BTreeMap::new(),
            daily_gas_burn_usd_e8: 0,
            consecutive_reverts: 0,
            recent_tx_mono_ns: VecDeque::with_capacity(cap),
            venue_heartbeats: BTreeMap::new(),
            native_prices_usd_e8: BTreeMap::new(),
            current_utc_day: None,
            experiment_realized_pnl_e8: 0,
            start_equity_usd_e8: None,
            live_equity_usd_e8: None,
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

    /// Latches HALT. The first reason is kept: a later failure (a cancel or persist during the
    /// halted shutdown) is logged but never replaces the root cause that is persisted.
    ///
    /// There is deliberately no reset: a halted experiment stays halted across restarts until an
    /// operator moves its state file aside after review.
    pub fn halt(&mut self, reason: impl Into<String>) {
        let reason = reason.into();
        if self.halted {
            warn!(
                reason = %reason,
                root_cause = self.halt_reason.as_deref().unwrap_or("none"),
                "DefiRiskGuard already halted; keeping the first halt reason"
            );
            return;
        }
        error!(reason = %reason, "DefiRiskGuard LATCHED HALT");
        self.halted = true;
        self.halt_reason = Some(reason);
    }

    /// Records a block head observation from ANY racing provider (including runner-ups/duplicates)
    /// so per-provider head skew tracking reflects every healthy WS feed, not just `winner_conn_id`.
    pub fn record_provider_head_observation(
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
        self.venue_heartbeats
            .insert(ExecutionVenue::Evm(chain), wire_recv_mono_ns);
    }

    /// Alias for [`Self::record_provider_head_observation`].
    pub fn record_head_observation(
        &mut self,
        chain: ChainId,
        provider_id: u8,
        block_number: u64,
        wire_recv_mono_ns: u64,
    ) {
        self.record_provider_head_observation(chain, provider_id, block_number, wire_recv_mono_ns);
    }

    /// Marks an RPC provider healthy or unhealthy (disconnected/quarantined).
    pub fn record_provider_health(&mut self, chain: ChainId, provider_id: u8, healthy: bool) {
        let st = self.chains.entry(chain).or_default();
        let entry = st.providers.entry(provider_id).or_default();
        entry.healthy = healthy;
    }

    /// Records a venue-specific feed heartbeat (e.g. `ExecutionVenue::HyperliquidL1` or
    /// `ExecutionVenue::Cex`) without sharing liveness across unrelated feeds.
    pub fn record_venue_heartbeat(&mut self, venue: ExecutionVenue, wire_recv_mono_ns: u64) {
        self.venue_heartbeats.insert(venue, wire_recv_mono_ns);
    }

    /// Records the latest positive native gas token USD price (`1e-8`) for `chain` so Gate 6
    /// enforces USD value ceilings on `msg.value` (`value_wei`) alongside the wei cap.
    pub fn record_native_price_usd_e8(&mut self, chain: ChainId, price_usd_e8: i64) {
        if price_usd_e8 > 0 {
            self.native_prices_usd_e8.insert(chain, price_usd_e8);
        }
    }

    /// Records the latest mark-to-market unrealized PnL for `strategy_id` and immediately
    /// enforces Gate 8 combined daily loss (`realized_loss + unrealized_loss < max_daily_loss_e8`).
    pub fn record_unrealized_pnl_e8(&mut self, strategy_id: impl Into<String>, pnl_e8: UsdE8) {
        self.unrealized_pnl_by_strategy
            .insert(strategy_id.into(), pnl_e8.0);
        let _ = self.check_gate8_circuit_breakers();
    }

    /// Sets the experiment's start equity to `equity` unless an earlier run of the same
    /// experiment already recorded one (restored from the risk state file), and returns the
    /// start equity in force. Call it once the account is flat at startup.
    pub fn record_start_equity_if_unset(&mut self, equity: UsdE8) -> UsdE8 {
        let start = *self.start_equity_usd_e8.get_or_insert(equity.0);
        let _ = self.check_gate8_circuit_breakers();
        UsdE8(start)
    }

    /// Records the venue account's live total equity (e.g. the sum of Hyperliquid
    /// `marginSummary.accountValue` over the traded dexes) and immediately enforces the
    /// experiment loss cap against `start equity - live equity`. This catches what no fill
    /// reports: liquidations, ADL, funding and fees above their estimate.
    pub fn record_live_equity_usd_e8(&mut self, equity: UsdE8) {
        self.live_equity_usd_e8 = Some(equity.0);
        let _ = self.check_gate8_circuit_breakers();
    }

    pub fn start_equity_usd_e8(&self) -> Option<UsdE8> {
        self.start_equity_usd_e8.map(UsdE8)
    }

    pub fn experiment_realized_pnl_e8(&self) -> UsdE8 {
        UsdE8(self.experiment_realized_pnl_e8)
    }

    /// Ledger loss of the whole experiment: `max(0, -realized) + max(0, -unrealized)`.
    pub fn experiment_ledger_loss_e8(&self) -> UsdE8 {
        let realized_loss = self.experiment_realized_pnl_e8.saturating_neg().max(0);
        let unrealized_loss = self.total_unrealized_pnl_e8().0.saturating_neg().max(0);
        UsdE8(realized_loss.saturating_add(unrealized_loss))
    }

    /// `max(0, start equity - live equity)`, or `0` until both are known.
    pub fn equity_drawdown_e8(&self) -> UsdE8 {
        match (self.start_equity_usd_e8, self.live_equity_usd_e8) {
            (Some(start), Some(live)) => UsdE8(start.saturating_sub(live).max(0)),
            _ => UsdE8::ZERO,
        }
    }

    /// Experiment loss checked against `max_daily_loss_e8`: the worse of the ledger loss and the
    /// venue equity drawdown (`mm-live-exec-and-loss-cap-contract`).
    pub fn experiment_loss_e8(&self) -> UsdE8 {
        UsdE8(
            self.experiment_ledger_loss_e8()
                .0
                .max(self.equity_drawdown_e8().0),
        )
    }

    /// Advances the deterministic UTC clock (Unix epoch seconds) and resets daily realized PnL
    /// and daily gas burn counters when the UTC day rolls over. Never clears a latched `HALT`,
    /// and never touches the experiment loss, which spans days.
    pub fn advance_utc_timestamp_s(&mut self, utc_timestamp_s: u64) {
        if utc_timestamp_s == 0 {
            return;
        }
        let day = utc_timestamp_s / SECS_PER_UTC_DAY;
        match self.current_utc_day {
            Some(prev) if day > prev => {
                self.current_utc_day = Some(day);
                self.daily_realized_pnl_e8 = 0;
                self.daily_gas_burn_usd_e8 = 0;
            }
            None => {
                self.current_utc_day = Some(day);
            }
            _ => {}
        }
    }

    /// Snapshot of every counter that must survive a process restart (M2). Unrealized PnL and
    /// live equity are excluded: they are re-read from the venue on startup.
    pub fn durable_state(&self) -> DefiRiskDurableState {
        DefiRiskDurableState {
            utc_day_index: self.current_utc_day,
            daily_realized_pnl_e8: self.daily_realized_pnl_e8,
            daily_gas_burn_usd_e8: self.daily_gas_burn_usd_e8,
            consecutive_reverts: self.consecutive_reverts,
            halted: self.halted,
            halt_reason: self.halt_reason.clone(),
            start_equity_usd_e8: self.start_equity_usd_e8,
            experiment_realized_pnl_e8: self.experiment_realized_pnl_e8,
        }
    }

    /// Restores counters persisted by an earlier run into this (fresh) guard at startup.
    ///
    /// - A persisted HALT is always restored, whatever the day: a restart never clears it.
    /// - The consecutive-revert streak, the experiment's realized PnL and its start equity are
    ///   restored whatever the day (none of them is a daily counter).
    /// - Daily realized PnL and gas burn are restored only for the same UTC day (or a later one,
    ///   if the host clock moved backwards); an earlier day means the counters rolled over.
    ///
    /// Gate 8 is re-evaluated immediately, so a restored loss at the cap latches HALT.
    pub fn restore_durable_state(&mut self, saved: &DefiRiskDurableState, now_utc_s: u64) {
        let today = now_utc_s / SECS_PER_UTC_DAY;
        if saved.halted {
            // Kept verbatim: the reason is persisted again, so it must not grow on each restart.
            let reason = saved
                .halt_reason
                .clone()
                .unwrap_or_else(|| "halted by an earlier run (no reason recorded)".to_string());
            error!(reason = %reason, "DefiRiskGuard HALT restored from persisted risk state");
            self.halted = true;
            self.halt_reason = Some(reason);
        }
        self.consecutive_reverts = self.consecutive_reverts.max(saved.consecutive_reverts);
        self.experiment_realized_pnl_e8 = saved.experiment_realized_pnl_e8;
        self.start_equity_usd_e8 = saved.start_equity_usd_e8;
        match saved.utc_day_index {
            Some(day) if day >= today => {
                if day > today {
                    warn!(
                        saved_day = day,
                        today,
                        "risk state is from a later UTC day than the host clock; keeping its daily counters"
                    );
                }
                self.current_utc_day = Some(day);
                self.daily_realized_pnl_e8 = saved.daily_realized_pnl_e8;
                self.daily_gas_burn_usd_e8 = saved.daily_gas_burn_usd_e8;
            }
            _ => {
                if now_utc_s > 0 {
                    self.current_utc_day = Some(today);
                }
            }
        }
        let _ = self.check_gate8_circuit_breakers();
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

    pub fn total_unrealized_pnl_e8(&self) -> UsdE8 {
        let sum = self
            .unrealized_pnl_by_strategy
            .values()
            .fold(0i128, |acc, &v| acc.saturating_add(v));
        UsdE8(sum)
    }

    /// Returns conservative combined daily loss (`max(0, -realized_pnl) + max(0, -unrealized_pnl)`).
    pub fn effective_daily_loss_e8(&self) -> UsdE8 {
        let realized_loss = self.daily_realized_pnl_e8.saturating_neg().max(0);
        let unrealized_loss = self.total_unrealized_pnl_e8().0.saturating_neg().max(0);
        UsdE8(realized_loss.saturating_add(unrealized_loss))
    }

    pub fn consecutive_reverts(&self) -> u32 {
        self.consecutive_reverts
    }

    pub fn open_inventory_usd_e8(&self) -> UsdE8 {
        UsdE8(self.open_inventory_usd_e8)
    }

    /// Evaluates Gates 1, 2, 3, 4, 5, 6, 8, 9, and 10 without mutating pending reservations.
    pub fn check_intent(
        &mut self,
        intent: &DefiIntent,
        now_mono_ns: u64,
    ) -> Result<(), DefiRiskViolation> {
        let _ = self.check_and_maybe_reserve(intent, now_mono_ns, false, RateGate::Enforce)?;
        Ok(())
    }

    /// Evaluates all synchronous gates AND reserves pending nonce, inventory, and rate-limit
    /// capacity identically to [`GuardedDefiExecutor::submit`]. Used by offline replay so Gates
    /// 8 & 9b are exercised genuinely.
    pub fn check_and_reserve(
        &mut self,
        intent: &DefiIntent,
        now_mono_ns: u64,
    ) -> Result<(), DefiRiskViolation> {
        let _ = self.check_and_maybe_reserve(intent, now_mono_ns, true, RateGate::Enforce)?;
        Ok(())
    }

    /// Evaluates all synchronous gates and atomically reserves a pending nonce, inventory delta,
    /// and rate-limit slot when `reserve == true`.
    fn check_and_maybe_reserve(
        &mut self,
        intent: &DefiIntent,
        now_mono_ns: u64,
        reserve: bool,
        rate_gate: RateGate,
    ) -> Result<Option<PendingReservation>, DefiRiskViolation> {
        let is_risk_reducing = intent.is_risk_reducing();

        // Gate 1a: Halt latch.
        // Risk-reducing exits (flattens, unstakes, unlocks, deleverages, cancels) bypass the
        // halt latch so an open position can ALWAYS exit cleanly after a circuit-breaker halt (H-A).
        if !is_risk_reducing && self.halted {
            return Err(DefiRiskViolation::Halted {
                reason: self
                    .halt_reason
                    .clone()
                    .unwrap_or_else(|| "halted".to_string()),
            });
        }

        // Gate 8: Daily loss, daily gas burn, consecutive reverts circuit breaker.
        // Bypassed for `is_risk_reducing == true` so capital recovery / position exits are never
        // stranded by hitting the daily loss or daily gas burn cap (H-A).
        if !is_risk_reducing {
            self.check_gate8_circuit_breakers()?;
        }

        // Gate 9a: Sliding-window rate limit. Entries stop at `max_txs_per_window`; risk-reducing
        // exits share the same window but may use up to `RISK_REDUCING_RATE_HEADROOM_FACTOR`
        // times that cap, so a burst of entries can never starve the flatten that follows (M11)
        // while a looping exit is still bounded. A halt/shutdown venue flatten is never refused
        // by the window (its caller bounds its rounds), but still counts in it.
        self.prune_rate_window(now_mono_ns);
        let window_cap = if is_risk_reducing {
            self.limits
                .max_txs_per_window
                .saturating_mul(RISK_REDUCING_RATE_HEADROOM_FACTOR)
        } else {
            self.limits.max_txs_per_window
        };
        if rate_gate == RateGate::Enforce && self.recent_tx_mono_ns.len() >= window_cap as usize {
            return Err(DefiRiskViolation::RateLimitExceeded {
                count: self.recent_tx_mono_ns.len(),
                max: window_cap,
                window_ns: self.limits.rate_window_ns,
            });
        }

        match intent {
            DefiIntent::EvmTx(tx) => self.check_evm_tx(tx, now_mono_ns, reserve),
            DefiIntent::HyperliquidAction(act) => self.check_hl_action(act, now_mono_ns, reserve),
            DefiIntent::CexOrder(ord) => self.check_cex_order(ord, now_mono_ns, reserve),
        }
    }

    fn check_cex_order(
        &mut self,
        ord: &mm_core::OrderIntent,
        now_mono_ns: u64,
        reserve: bool,
    ) -> Result<Option<PendingReservation>, DefiRiskViolation> {
        // Gate 1b + Gate 2: CEX venue-specific heartbeat check. A reduce-only exit cannot add
        // exposure, so a silent or stale feed never blocks it (H-A).
        match self.venue_heartbeats.get(&ExecutionVenue::Cex).copied() {
            _ if ord.reduce_only => {}
            Some(last_hb) => {
                let silent = now_mono_ns.saturating_sub(last_hb);
                if silent > self.limits.heartbeat_timeout_ns {
                    self.halt(format!(
                        "CEX feed heartbeat timeout ({silent}ns > {}ns)",
                        self.limits.heartbeat_timeout_ns
                    ));
                    return Err(DefiRiskViolation::VenueHeartbeatTimeout {
                        venue: ExecutionVenue::Cex,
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
            None => {
                return Err(DefiRiskViolation::NoVenueHeartbeat {
                    venue: ExecutionVenue::Cex,
                });
            }
        }

        let notional_e8 = (ord.price.raw() as i128)
            .checked_mul(ord.qty.raw() as i128)
            .map(|p| p / crate::amount::USD_E8_SCALE)
            .ok_or(MathError::Overflow)?;
        let inv_delta = if ord.reduce_only {
            0
        } else {
            notional_e8.max(0)
        };

        if !ord.reduce_only {
            if notional_e8 > self.limits.max_tx_notional_usd_e8 {
                return Err(DefiRiskViolation::TxNotionalExceeded {
                    notional_usd_e8: UsdE8(notional_e8),
                    max_usd_e8: UsdE8(self.limits.max_tx_notional_usd_e8),
                });
            }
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
        }

        if reserve {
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

    fn check_gate8_circuit_breakers(&mut self) -> Result<(), DefiRiskViolation> {
        if self.daily_gas_burn_usd_e8 >= self.limits.max_daily_gas_burn_usd_e8 {
            return self.trip(DefiRiskViolation::DailyGasBurnExceeded {
                burned_usd_e8: UsdE8(self.daily_gas_burn_usd_e8),
                max_usd_e8: UsdE8(self.limits.max_daily_gas_burn_usd_e8),
            });
        }
        if self.consecutive_reverts >= self.limits.max_consecutive_reverts {
            return self.trip(DefiRiskViolation::ConsecutiveRevertsExceeded {
                count: self.consecutive_reverts,
                max: self.limits.max_consecutive_reverts,
            });
        }
        let loss = self.effective_daily_loss_e8().0;
        if loss >= self.limits.max_daily_loss_e8 {
            return self.trip(DefiRiskViolation::DailyLossExceeded {
                loss_usd_e8: UsdE8(loss),
                max_usd_e8: UsdE8(self.limits.max_daily_loss_e8),
            });
        }
        if self.experiment_loss_e8().0 >= self.limits.max_daily_loss_e8 {
            return self.trip(DefiRiskViolation::ExperimentLossExceeded {
                ledger_loss_usd_e8: self.experiment_ledger_loss_e8(),
                equity_drawdown_usd_e8: self.equity_drawdown_e8(),
                max_usd_e8: UsdE8(self.limits.max_daily_loss_e8),
            });
        }
        Ok(())
    }

    /// Latches HALT for a Gate 8 breach (once: re-checks while halted do not re-log) and
    /// returns the violation.
    fn trip(&mut self, v: DefiRiskViolation) -> Result<(), DefiRiskViolation> {
        if !self.halted {
            self.halt(v.to_string());
        }
        Err(v)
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

        if !has_head {
            if !tx.is_risk_reducing {
                return Err(DefiRiskViolation::NoHeadObserved { chain: tx.chain });
            }
        } else {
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

        // Gate 4: Atomic Net-Profit Floor (integer math only; bypassed for risk-reducing txs
        // such as unlocks, unstakes, flattens, and deleveraging so capital is never stranded).
        if !tx.is_risk_reducing {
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

        // Gate 6: Notional, Native `value_wei`, & Inventory Caps (bypassed for risk-reducing txs)
        let mut inv_delta = 0i128;
        if !tx.is_risk_reducing {
            if tx.notional_usd_e8.0 > self.limits.max_tx_notional_usd_e8 {
                return Err(DefiRiskViolation::TxNotionalExceeded {
                    notional_usd_e8: tx.notional_usd_e8,
                    max_usd_e8: UsdE8(self.limits.max_tx_notional_usd_e8),
                });
            }
            if tx.value_wei.0 > self.limits.max_tx_value_wei {
                return Err(DefiRiskViolation::TxValueWeiExceeded {
                    value_wei: tx.value_wei,
                    max_value_wei: Wei(self.limits.max_tx_value_wei),
                });
            }
            let mut value_usd_e8 = 0i128;
            if tx.value_wei.0 > 0
                && let Some(&native_px_e8) = self.native_prices_usd_e8.get(&tx.chain)
            {
                let v_usd = tx.value_wei.to_usd_e8_ceil(native_px_e8)?;
                value_usd_e8 = v_usd.0;
                if v_usd.0 > self.limits.max_tx_notional_usd_e8 {
                    return Err(DefiRiskViolation::TxValueUsdExceeded {
                        value_usd_e8: v_usd,
                        max_usd_e8: UsdE8(self.limits.max_tx_notional_usd_e8),
                    });
                }
            }
            inv_delta = if tx.is_inventory_expanding {
                tx.notional_usd_e8.0.max(value_usd_e8).max(0)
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
        // Risk-reducing actions (explicit flag, Cancel, reduce_only PlaceOrder, positive
        // UpdateIsolatedMargin) bypass profit floor and notional/inventory caps so protective
        // actions always succeed.
        let is_risk_reducing = act.is_risk_reducing();

        // Gate 1b + Gate 2: Separate Hyperliquid L1 heartbeat check (never shares EVM/CEX feeds!).
        // Risk-reducing actions skip it: the halt this very check latches on feed silence must
        // not also strand the flatten that follows it (H-A).
        match self
            .venue_heartbeats
            .get(&ExecutionVenue::HyperliquidL1)
            .copied()
        {
            _ if is_risk_reducing => {}
            Some(last_hb) => {
                let silent = now_mono_ns.saturating_sub(last_hb);
                if silent > self.limits.heartbeat_timeout_ns {
                    self.halt(format!(
                        "Hyperliquid L1 feed silent for {silent}ns > {}ns",
                        self.limits.heartbeat_timeout_ns
                    ));
                    return Err(DefiRiskViolation::VenueHeartbeatTimeout {
                        venue: ExecutionVenue::HyperliquidL1,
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
            None => {
                return Err(DefiRiskViolation::NoVenueHeartbeat {
                    venue: ExecutionVenue::HyperliquidL1,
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

        // Gate 10: Slippage ceiling
        if let Some(slip) = act.slippage_bps
            && (slip < 0 || slip > self.limits.max_slippage_bps)
        {
            return Err(DefiRiskViolation::SlippageExceeded {
                slippage_bps: Bps(slip),
                max_slippage_bps: Bps(self.limits.max_slippage_bps),
            });
        }

        // Effective notional = max(explicit field, price * size); the reservation formula is
        // shared with executors that release unfilled remainders.
        let effective_notional = act.effective_notional_usd_e8()?;
        let inv_delta = act.inventory_reservation_usd_e8()?;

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
            if effective_notional.0 > 0 && self.limits.min_net_profit_bps > 0 {
                let bps = UsdE8::ratio_bps_floor(net, effective_notional)?;
                if bps.0 < self.limits.min_net_profit_bps {
                    return Err(DefiRiskViolation::InsufficientNetProfitBps {
                        net_bps: bps,
                        min_bps: Bps(self.limits.min_net_profit_bps),
                    });
                }
            }
            // Gate 6: Notional & inventory caps
            if effective_notional.0 > self.limits.max_tx_notional_usd_e8 {
                return Err(DefiRiskViolation::TxNotionalExceeded {
                    notional_usd_e8: effective_notional,
                    max_usd_e8: UsdE8(self.limits.max_tx_notional_usd_e8),
                });
            }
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
        }

        if reserve {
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

        // Enforce `max_slippage_bps` collar when declared on the intent.
        if let Some(slip) = tx.slippage_bps
            && (slip < 0 || slip > self.limits.max_slippage_bps)
        {
            return Err(DefiRiskViolation::SlippageExceeded {
                slippage_bps: Bps(slip),
                max_slippage_bps: Bps(self.limits.max_slippage_bps),
            });
        }

        // Enforce `min_out_guard` non-zero validity (always if present; required if configured).
        match tx.min_out_guard {
            Some((addr, amt)) => {
                if addr == Address::ZERO {
                    return Err(DefiRiskViolation::InvalidMinOutGuard {
                        reason: "min_out_guard token address must be non-zero".into(),
                    });
                }
                if amt.is_zero() {
                    return Err(DefiRiskViolation::InvalidMinOutGuard {
                        reason: format!(
                            "min_out_guard minimum output for token {addr} must be > 0"
                        ),
                    });
                }
            }
            None if self.limits.require_min_out_guard && !tx.is_risk_reducing => {
                return Err(DefiRiskViolation::InvalidMinOutGuard {
                    reason: "min_out_guard is required for non-risk-reducing EVM transactions"
                        .into(),
                });
            }
            None => {}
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
    ///
    /// Money is booked from the outcome's amounts whatever its status: a `Rejected` outcome can
    /// still carry a partial fill (e.g. a Hyperliquid IOC that filled 1.5 of 4) whose fee, PnL and
    /// released inventory are real. Only nonce and revert-streak bookkeeping depend on status.
    pub fn record_tx_outcome(&mut self, outcome: &TxOutcome) {
        let rejected = matches!(outcome.status, TxStatus::Rejected { .. });
        // Rejected intents never acquired an on-chain nonce. Only EVM chain outcomes release EVM
        // pending nonces; Hyperliquid/CEX outcomes never corrupt EVM chain nonce counters.
        if !rejected
            && let Some(chain) = outcome.venue.evm_chain()
            && let Some(cnt) = self.pending_nonces.get_mut(&chain)
        {
            *cnt = cnt.saturating_sub(1);
        }
        self.daily_gas_burn_usd_e8 = self
            .daily_gas_burn_usd_e8
            .saturating_add(outcome.realized_gas_cost_usd_e8.0.max(0));
        self.daily_realized_pnl_e8 = self
            .daily_realized_pnl_e8
            .saturating_add(outcome.realized_pnl_usd_e8.0);
        self.experiment_realized_pnl_e8 = self
            .experiment_realized_pnl_e8
            .saturating_add(outcome.realized_pnl_usd_e8.0);
        self.open_inventory_usd_e8 = self
            .open_inventory_usd_e8
            .saturating_add(outcome.inventory_delta_usd_e8.0)
            .max(0);

        match &outcome.status {
            TxStatus::Confirmed => {
                self.consecutive_reverts = 0;
            }
            TxStatus::Reverted => {
                self.consecutive_reverts = self.consecutive_reverts.saturating_add(1);
            }
            TxStatus::Dropped | TxStatus::Rejected { .. } => {}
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

    pub fn record_provider_head_observation(
        &self,
        chain: ChainId,
        provider_id: u8,
        block_number: u64,
        wire_recv_mono_ns: u64,
    ) {
        self.guard
            .lock()
            .record_provider_head_observation(chain, provider_id, block_number, wire_recv_mono_ns);
    }

    pub fn record_head_observation(
        &self,
        chain: ChainId,
        provider_id: u8,
        block_number: u64,
        wire_recv_mono_ns: u64,
    ) {
        self.record_provider_head_observation(chain, provider_id, block_number, wire_recv_mono_ns);
    }

    pub fn record_provider_health(&self, chain: ChainId, provider_id: u8, healthy: bool) {
        self.guard
            .lock()
            .record_provider_health(chain, provider_id, healthy);
    }

    pub fn record_venue_heartbeat(&self, venue: ExecutionVenue, wire_recv_mono_ns: u64) {
        self.guard
            .lock()
            .record_venue_heartbeat(venue, wire_recv_mono_ns);
    }

    pub fn record_unrealized_pnl_e8(&self, strategy_id: impl Into<String>, pnl_e8: UsdE8) {
        self.guard
            .lock()
            .record_unrealized_pnl_e8(strategy_id, pnl_e8);
    }

    pub fn record_live_equity_usd_e8(&self, equity: UsdE8) {
        self.guard.lock().record_live_equity_usd_e8(equity);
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

    /// Runs the synchronous gates for `intent` and reserves its nonce, inventory, and rate slot.
    fn reserve(
        &self,
        g: &mut DefiRiskGuard,
        intent: &DefiIntent,
        now_mono_ns: u64,
        rate_gate: RateGate,
    ) -> Result<Reserved, DefiRiskViolation> {
        let reservation = g.check_and_maybe_reserve(intent, now_mono_ns, true, rate_gate)?;
        let needs_sim = match intent {
            DefiIntent::EvmTx(tx) => {
                g.limits.require_eth_call_sim && !(g.limits.allow_sim_waiver && tx.waive_eth_call_sim)
            }
            _ => false,
        };
        Ok(Reserved {
            reservation,
            needs_sim,
            min_sim_profit_e8: g.limits.min_net_profit_usd_e8,
        })
    }

    /// Submits a reduce-only Hyperliquid order that flattens a venue position on halt or
    /// shutdown. Every gate applies except Gate 9a's window cap: an entry burst or a strategy's
    /// flatten retries must not leave the account open at exit, and the caller bounds its own
    /// rounds (as `emergency_cancel_pending` does). The submission still counts in the window.
    ///
    /// Anything other than a reduce-only order is refused, so this path can never open or flip
    /// a position.
    pub async fn submit_emergency_flatten(
        &self,
        intent: &DefiIntent,
    ) -> Result<TxSubmissionAck, DefiExecError> {
        let is_reduce_only_order = matches!(
            intent,
            DefiIntent::HyperliquidAction(HyperliquidOrderAction {
                action: HyperliquidActionKind::PlaceOrder {
                    reduce_only: true,
                    ..
                },
                ..
            })
        );
        if !is_reduce_only_order {
            return Err(DefiExecError::InvalidIntent(format!(
                "emergency flatten intent_id={} must be a reduce-only Hyperliquid order",
                intent.intent_id()
            )));
        }
        let reserved = {
            let mut g = self.guard.lock();
            let now_mono_ns = self.now_and_advance_day(&mut g);
            self.reserve(&mut g, intent, now_mono_ns, RateGate::EmergencyFlatten)?
        };
        self.execute_reserved(intent, reserved).await
    }

    fn now_and_advance_day(&self, g: &mut DefiRiskGuard) -> u64 {
        let now_mono_ns = self.clock.now_mono_ns();
        let wall_s = (self.clock.mono_to_wall_ns(now_mono_ns).max(0) as u64) / 1_000_000_000;
        g.advance_utc_timestamp_s(wall_s);
        now_mono_ns
    }

    /// Submits intents that must open together (e.g. the two legs of a cross-venue pair) with
    /// an all-or-nothing risk check (M11): every intent is gated and reserved under ONE guard
    /// lock, so the guard can never accept leg 1 and then reject leg 2.
    ///
    /// - If any intent fails a gate, every reservation is rolled back and nothing is sent; the
    ///   failing intent gets its own violation, the others a `group rejected` error.
    /// - Intents are then sent in order, each only once the previous one is known to have
    ///   executed in full ([`SubmitFill::Full`]). After a refusal, a partial or no fill, or an
    ///   unknown outcome (a lost reply under reconciliation), the remaining intents are not sent
    ///   (their reservations are rolled back): the strategy handles the one-sided exposure from
    ///   the earlier intents' outcomes instead of doubling it.
    ///
    /// Returns one result per intent, in order.
    pub async fn submit_group(
        &self,
        intents: &[DefiIntent],
    ) -> Vec<Result<TxSubmissionAck, DefiExecError>> {
        let reserved: Result<Vec<Reserved>, (usize, DefiRiskViolation)> = {
            let mut g = self.guard.lock();
            let now_mono_ns = self.now_and_advance_day(&mut g);
            let mut done = Vec::with_capacity(intents.len());
            let mut failure = None;
            for (idx, intent) in intents.iter().enumerate() {
                match self.reserve(&mut g, intent, now_mono_ns, RateGate::Enforce) {
                    Ok(r) => done.push(r),
                    Err(v) => {
                        failure = Some((idx, v));
                        break;
                    }
                }
            }
            match failure {
                None => Ok(done),
                Some(f) => {
                    for r in done {
                        if let Some(res) = r.reservation {
                            g.rollback_reservation(res);
                        }
                    }
                    Err(f)
                }
            }
        };
        let reserved = match reserved {
            Ok(r) => r,
            Err((failed_idx, violation)) => {
                return (0..intents.len())
                    .map(|idx| {
                        if idx == failed_idx {
                            Err(DefiExecError::RiskRejected(violation.clone()))
                        } else {
                            Err(DefiExecError::Other(format!(
                                "group rejected: intent_id={} failed risk gate: {violation}",
                                intents[failed_idx].intent_id()
                            )))
                        }
                    })
                    .collect();
            }
        };

        let mut results = Vec::with_capacity(intents.len());
        let mut aborted_by: Option<String> = None;
        for (intent, r) in intents.iter().zip(reserved) {
            if let Some(cause) = &aborted_by {
                if let Some(res) = r.reservation {
                    self.guard.lock().rollback_reservation(res);
                }
                results.push(Err(DefiExecError::Other(format!(
                    "group aborted: {cause}, so this leg was not sent"
                ))));
                continue;
            }
            let result = self.execute_reserved(intent, r).await;
            match &result {
                Ok(ack) if ack.fill == SubmitFill::Full => {}
                Ok(ack) => {
                    warn!(
                        intent_id = intent.intent_id(),
                        fill = ?ack.fill,
                        "group leg did not fully execute; the remaining legs are not sent"
                    );
                    aborted_by = Some(format!(
                        "intent_id={} did not fully execute ({:?})",
                        intent.intent_id(),
                        ack.fill
                    ));
                }
                Err(_) => {
                    aborted_by = Some(format!("intent_id={} was refused", intent.intent_id()));
                }
            }
            results.push(result);
        }
        results
    }

    /// Gate 7 simulation (when required) and the inner submit; rolls the reservation back on
    /// any failure.
    async fn execute_reserved(
        &self,
        intent: &DefiIntent,
        reserved: Reserved,
    ) -> Result<TxSubmissionAck, DefiExecError> {
        let Reserved {
            reservation,
            needs_sim,
            min_sim_profit_e8,
        } = reserved;
        let is_risk_reducing = intent.is_risk_reducing();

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
                Ok(sim)
                    if !is_risk_reducing
                        && sim.simulated_net_profit_usd_e8.0 < min_sim_profit_e8 =>
                {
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
}

/// Gates passed and capacity reserved for one intent, awaiting simulation and submission.
struct Reserved {
    reservation: Option<PendingReservation>,
    needs_sim: bool,
    min_sim_profit_e8: i128,
}

#[async_trait]
impl<E: DefiExecutor> DefiExecutor for GuardedDefiExecutor<E> {
    async fn simulate(&self, intent: &DefiIntent) -> Result<SimOutcome, DefiExecError> {
        self.inner.simulate(intent).await
    }

    async fn submit(&self, intent: &DefiIntent) -> Result<TxSubmissionAck, DefiExecError> {
        // Scope the mutex strictly before any `.await`.
        let reserved = {
            let mut g = self.guard.lock();
            let now_mono_ns = self.now_and_advance_day(&mut g);
            self.reserve(&mut g, intent, now_mono_ns, RateGate::Enforce)?
        };
        self.execute_reserved(intent, reserved).await
    }

    /// Books every outcome in the guard. When they trip a HALT, cancels resting orders on every
    /// EVM chain with heads and on Hyperliquid L1 if its feed is active. Hyperliquid L1 has no
    /// EVM chain id; its executor ignores the argument, so it is addressed as HyperEVM (the
    /// chain `hip3_cross_dex` declares). A failed cancel is logged; the latched HALT ends the
    /// runner's loop and its shutdown cancel retries and fails loudly.
    async fn poll_outcomes(&self) -> Result<Vec<TxOutcome>, DefiExecError> {
        let outcomes = self.inner.poll_outcomes().await?;
        let mut cancel_chains = std::collections::BTreeSet::new();
        {
            let mut g = self.guard.lock();
            let was_halted = g.is_halted();
            for outcome in &outcomes {
                g.record_tx_outcome(outcome);
            }
            if !was_halted && g.is_halted() {
                cancel_chains.extend(g.chains.keys().copied());
                if g.venue_heartbeats.contains_key(&ExecutionVenue::HyperliquidL1) {
                    cancel_chains.insert(ChainId::HyperEvm);
                }
            }
        }
        for chain in cancel_chains {
            if let Err(err) = self.inner.emergency_cancel_pending(chain).await {
                error!(
                    chain = %chain,
                    error = %err,
                    "emergency_cancel_pending after an outcome-triggered HALT FAILED; orders may still rest on the venue"
                );
            }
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
    use crate::events::{BroadcastMode, HyperliquidActionKind};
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
            Ok(TxSubmissionAck {
                intent_id: intent.intent_id(),
                venue: intent.venue(),
                tx_hash: B256::repeat_byte(0xAA),
                nonce: Some(1),
                submitted_mono_ns: 1_000,
                provider_name: "mock".to_string(),
                fill: SubmitFill::Full,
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
            intent_id: 1,
            strategy_id: "test_strat".to_string(),
            from: Some(Address::repeat_byte(0x01)),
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
            slippage_bps: None,
            broadcast_mode: BroadcastMode::PublicFanout,
            involved_tokens: vec![
                TokenMeta::new(ChainId::HyperEvm, Address::repeat_byte(0x22), 6, false, false)
                    .unwrap(),
            ],
            approval_amount: None,
            is_inventory_expanding: false,
            is_risk_reducing: false,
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

        // A fresh head never clears the latched HALT, and a later failure never replaces the
        // root cause it recorded.
        g.record_head_observation(ChainId::HyperEvm, 0, 101, 18_000_000_000);
        let err2 = g.check_intent(&intent, 18_000_000_100).unwrap_err();
        assert!(matches!(err2, DefiRiskViolation::Halted { .. }));
        let root_cause = g.halt_reason().unwrap().to_string();
        assert!(root_cause.contains("head silent"), "{root_cause}");
        g.halt("shutdown cancel failed");
        assert_eq!(g.halt_reason(), Some(root_cause.as_str()));
        assert!(g.is_halted());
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
        assert_eq!(
            DefiRiskLimits::default().max_daily_loss_e8,
            UsdE8::from_usd_cents(3_500).0
        );
        let mut g = setup_guard(DefiRiskLimits::default(), 1_000_000_000);
        for i in 0..3 {
            g.record_tx_outcome(&TxOutcome {
                intent_id: i,
                strategy_id: "test".into(),
                venue: ExecutionVenue::Evm(ChainId::HyperEvm),
                tx_hash: B256::ZERO,
                status: TxStatus::Reverted,
                block_number: Some(100),
                gas_used: 200_000,
                realized_gas_cost_usd_e8: UsdE8::from_dollars(1),
                realized_pnl_usd_e8: UsdE8::from_dollars(-1),
                inventory_delta_usd_e8: UsdE8::ZERO,
                reason: Some("revert".into()),
                filled_size_e8: None,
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
            intent_id: 1,
            strategy_id: "test".into(),
            venue: ExecutionVenue::Evm(ChainId::HyperEvm),
            tx_hash: B256::ZERO,
            status: TxStatus::Confirmed,
            block_number: Some(100),
            gas_used: 500_000,
            realized_gas_cost_usd_e8: UsdE8::from_dollars(25), // == max_daily_gas_burn
            realized_pnl_usd_e8: UsdE8::from_dollars(10),
            inventory_delta_usd_e8: UsdE8::ZERO,
            reason: None,
            filled_size_e8: None,
        });
        assert!(g2.is_halted());

        // Test daily loss trip independently at AGENTS.md $35.00 default cap
        let mut g3 = setup_guard(DefiRiskLimits::default(), 1_000_000_000);
        g3.record_tx_outcome(&TxOutcome {
            intent_id: 1,
            strategy_id: "test".into(),
            venue: ExecutionVenue::Evm(ChainId::HyperEvm),
            tx_hash: B256::ZERO,
            status: TxStatus::Confirmed,
            block_number: Some(100),
            gas_used: 100_000,
            realized_gas_cost_usd_e8: UsdE8::from_dollars(1),
            realized_pnl_usd_e8: UsdE8::from_usd_cents(-3_500), // == -$35.00 default cap
            inventory_delta_usd_e8: UsdE8::ZERO,
            reason: None,
            filled_size_e8: None,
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

        // Non-EVM outcomes (HyperliquidL1 / CEX) and Rejected outcomes MUST NOT free EVM nonces!
        guard.lock().record_tx_outcome(&TxOutcome {
            intent_id: 99,
            strategy_id: "hl".into(),
            venue: ExecutionVenue::HyperliquidL1,
            tx_hash: B256::ZERO,
            status: TxStatus::Confirmed,
            block_number: None,
            gas_used: 0,
            realized_gas_cost_usd_e8: UsdE8::ZERO,
            realized_pnl_usd_e8: UsdE8::ZERO,
            inventory_delta_usd_e8: UsdE8::ZERO,
            reason: None,
            filled_size_e8: None,
        });
        guard
            .lock()
            .record_tx_outcome(&TxOutcome::rejected(&DefiIntent::EvmTx(sample_tx()), "test"));
        assert_eq!(guard.lock().pending_nonces(ChainId::HyperEvm), 1);

        // Confirm first tx -> frees nonce slot
        guard.lock().record_tx_outcome(&TxOutcome {
            intent_id: 1,
            strategy_id: "test".into(),
            venue: ExecutionVenue::Evm(ChainId::HyperEvm),
            tx_hash: B256::repeat_byte(0xAA),
            status: TxStatus::Confirmed,
            block_number: Some(101),
            gas_used: 200_000,
            realized_gas_cost_usd_e8: UsdE8::from_dollars(1),
            realized_pnl_usd_e8: UsdE8::from_dollars(5),
            inventory_delta_usd_e8: UsdE8::ZERO,
            reason: None,
            filled_size_e8: None,
        });
        // Second tx now succeeds (total 2 in rate window)
        guarded.submit(&DefiIntent::EvmTx(sample_tx())).await.unwrap();
        guard.lock().record_tx_outcome(&TxOutcome {
            intent_id: 2,
            strategy_id: "test".into(),
            venue: ExecutionVenue::Evm(ChainId::HyperEvm),
            tx_hash: B256::repeat_byte(0xAA),
            status: TxStatus::Confirmed,
            block_number: Some(102),
            gas_used: 200_000,
            realized_gas_cost_usd_e8: UsdE8::from_dollars(1),
            realized_pnl_usd_e8: UsdE8::from_dollars(5),
            inventory_delta_usd_e8: UsdE8::ZERO,
            reason: None,
            filled_size_e8: None,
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

    #[test]
    fn h10_unrealized_mtm_loss_and_utc_day_rollover_enforce_35_dollar_cap() {
        let mut g = setup_guard(DefiRiskLimits::default(), 1_000_000_000);
        // Day 1: -$20 realized loss (< $35 cap)
        g.advance_utc_timestamp_s(1_700_000_000);
        g.record_tx_outcome(&TxOutcome {
            intent_id: 1,
            strategy_id: "hip3".into(),
            venue: ExecutionVenue::HyperliquidL1,
            tx_hash: B256::ZERO,
            status: TxStatus::Confirmed,
            block_number: None,
            gas_used: 0,
            realized_gas_cost_usd_e8: UsdE8::from_dollars(5),
            realized_pnl_usd_e8: UsdE8::from_dollars(-20),
            inventory_delta_usd_e8: UsdE8::ZERO,
            reason: None,
            filled_size_e8: None,
        });
        assert!(!g.is_halted());

        // Unrealized paper gain (+$10) does NOT mask -$20 realized loss
        g.record_unrealized_pnl_e8("hip3", UsdE8::from_dollars(10));
        assert_eq!(g.effective_daily_loss_e8(), UsdE8::from_dollars(20));
        assert!(!g.is_halted());

        // Unrealized MTM loss (-$15) pushes combined loss to $20 + $15 = $35 => HALT!
        g.record_unrealized_pnl_e8("hip3", UsdE8::from_dollars(-15));
        assert_eq!(g.effective_daily_loss_e8(), UsdE8::from_dollars(35));
        assert!(g.is_halted());

        // UTC day rollover resets daily realized & gas counters, NEVER clears latched HALT
        g.advance_utc_timestamp_s(1_700_000_000 + 86_400);
        assert_eq!(g.daily_realized_pnl_e8(), UsdE8::ZERO);
        assert_eq!(g.daily_gas_burn_usd_e8(), UsdE8::ZERO);
        assert!(g.is_halted());
    }

    #[tokio::test]
    async fn c6_risk_reducing_evm_tx_bypasses_profit_floor_and_notional_cap_but_still_blocks_revert()
    {
        let clock = MonotonicClock::new();
        let now_ns = clock.now_mono_ns();
        let guard = Arc::new(Mutex::new(setup_guard(DefiRiskLimits::default(), now_ns)));
        let mock = MockExecutor::new_passing();
        // Negative simulated net profit (unlock/unstake pays gas with 0 new arb spread)
        mock.sim_outcome.lock().simulated_net_profit_usd_e8 = UsdE8::from_cents(-50);
        let guarded = GuardedDefiExecutor::new(mock, Arc::clone(&guard), clock);

        let mut unlock_tx = sample_tx();
        unlock_tx.is_risk_reducing = true;
        unlock_tx.expected_gross_profit_usd_e8 = UsdE8::ZERO;
        unlock_tx.estimated_gas_cost_usd_e8 = UsdE8::from_cents(50);
        unlock_tx.notional_usd_e8 = UsdE8::from_dollars(5_000); // > $1k normal notional cap

        // Must succeed so capital is never stranded!
        let ack = guarded
            .submit(&DefiIntent::EvmTx(unlock_tx.clone()))
            .await
            .unwrap();
        assert_eq!(ack.intent_id, 1);

        // Even for risk-reducing tx, a reverting simulation MUST still be blocked.
        let clock2 = MonotonicClock::new();
        let guard2 = Arc::new(Mutex::new(setup_guard(
            DefiRiskLimits::default(),
            clock2.now_mono_ns(),
        )));
        let mock2 = MockExecutor::new_passing();
        mock2.sim_outcome.lock().success = false;
        let guarded2 = GuardedDefiExecutor::new(mock2, Arc::clone(&guard2), clock2);
        let err = guarded2
            .submit(&DefiIntent::EvmTx(unlock_tx))
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            DefiExecError::RiskRejected(DefiRiskViolation::SimulationFailed { .. })
        ));
    }

    #[test]
    fn h10_enforces_no_head_value_wei_slippage_min_out_and_separate_venue_heartbeats() {
        // 1. Reject non-risk-reducing EVM tx before any head has been observed (even if provider connected)
        let mut g = DefiRiskGuard::new(DefiRiskLimits {
            require_min_out_guard: true,
            max_tx_value_wei: 1_000_000_000_000_000_000, // 1 ETH
            ..DefiRiskLimits::default()
        });
        g.record_provider_health(ChainId::HyperEvm, 0, true);
        assert!(matches!(
            g.check_intent(&DefiIntent::EvmTx(sample_tx()), 1_000_000_000),
            Err(DefiRiskViolation::NoHeadObserved {
                chain: ChainId::HyperEvm
            })
        ));

        // 2. Now observe head & native ETH price ($3,000)
        g.record_provider_head_observation(ChainId::HyperEvm, 0, 100, 1_000_000_000);
        g.record_native_price_usd_e8(ChainId::HyperEvm, 3_000 * 100_000_000);

        // Missing min_out_guard rejected when require_min_out_guard=true
        assert!(matches!(
            g.check_intent(&DefiIntent::EvmTx(sample_tx()), 1_000_000_100),
            Err(DefiRiskViolation::InvalidMinOutGuard { .. })
        ));

        // Zero min_out_guard rejected
        let mut zero_min_out = sample_tx();
        zero_min_out.min_out_guard = Some((Address::repeat_byte(0x22), RawAmount::ZERO));
        assert!(matches!(
            g.check_intent(&DefiIntent::EvmTx(zero_min_out), 1_000_000_100),
            Err(DefiRiskViolation::InvalidMinOutGuard { .. })
        ));

        // Excessive slippage rejected (> 30 bps)
        let mut high_slip = sample_tx();
        high_slip.min_out_guard = Some((Address::repeat_byte(0x22), RawAmount::from_u128(100)));
        high_slip.slippage_bps = Some(45);
        assert!(matches!(
            g.check_intent(&DefiIntent::EvmTx(high_slip), 1_000_000_100),
            Err(DefiRiskViolation::SlippageExceeded { .. })
        ));

        // Excessive value_wei (> 1 ETH) rejected
        let mut high_wei = sample_tx();
        high_wei.min_out_guard = Some((Address::repeat_byte(0x22), RawAmount::from_u128(100)));
        high_wei.value_wei = Wei(2_000_000_000_000_000_000);
        assert!(matches!(
            g.check_intent(&DefiIntent::EvmTx(high_wei), 1_000_000_100),
            Err(DefiRiskViolation::TxValueWeiExceeded { .. })
        ));

        // 0.5 ETH = $1,500 > $1,000 max_tx_notional_usd_e8 even though <= 1 ETH wei cap!
        let mut high_val_usd = sample_tx();
        high_val_usd.min_out_guard = Some((Address::repeat_byte(0x22), RawAmount::from_u128(100)));
        high_val_usd.value_wei = Wei(500_000_000_000_000_000);
        assert!(matches!(
            g.check_intent(&DefiIntent::EvmTx(high_val_usd), 1_000_000_100),
            Err(DefiRiskViolation::TxValueUsdExceeded { .. })
        ));

        // 3. Separate Hyperliquid L1 heartbeat: EVM head does NOT satisfy Hyperliquid heartbeat!
        let hl_act = DefiIntent::HyperliquidAction(HyperliquidOrderAction {
            intent_id: 7,
            strategy_id: "hip3".into(),
            action: HyperliquidActionKind::PlaceOrder {
                dex: "xyz".into(),
                coin: "NVDA".into(),
                is_buy: true,
                price_e8: 100 * 100_000_000,
                size_e8: 5 * 100_000_000, // $500 notional
                post_only: false,
                reduce_only: false,
            },
            expected_gross_profit_usd_e8: UsdE8::from_dollars(5),
            estimated_fee_usd_e8: UsdE8::from_cents(20),
            notional_usd_e8: UsdE8::from_dollars(500),
            slippage_bps: Some(10),
            max_valid_mono_ns: 0,
            is_inventory_expanding: true,
            is_risk_reducing: false,
        });
        assert!(matches!(
            g.check_intent(&hl_act, 1_000_000_100),
            Err(DefiRiskViolation::NoVenueHeartbeat {
                venue: ExecutionVenue::HyperliquidL1
            })
        ));
        g.record_venue_heartbeat(ExecutionVenue::HyperliquidL1, 1_000_000_050);
        g.check_and_reserve(&hl_act, 1_000_000_100).unwrap();
        assert_eq!(g.open_inventory_usd_e8(), UsdE8::from_dollars(500));

        // 4. CEX order reserves real inventory (not 0!) and enforces separate CEX heartbeat
        let cex_ord = DefiIntent::CexOrder(mm_core::OrderIntent {
            client_order_id: mm_core::ClientOrderId(8),
            venue: mm_core::VenueId::Hyperliquid,
            symbol: mm_core::SymbolId(1),
            side: mm_core::Side::Bid,
            price: mm_core::Price::from_raw(2_000 * 100_000_000),
            qty: mm_core::Qty::from_raw(25_000_000), // 0.25 ETH = $500
            tif: mm_core::TimeInForce::Ioc,
            reduce_only: false,
            created_mono_ns: 1_000_000_100,
        });
        assert!(matches!(
            g.check_intent(&cex_ord, 1_000_000_100),
            Err(DefiRiskViolation::NoVenueHeartbeat {
                venue: ExecutionVenue::Cex
            })
        ));
        g.record_venue_heartbeat(ExecutionVenue::Cex, 1_000_000_050);
        g.check_and_reserve(&cex_ord, 1_000_000_100).unwrap();
        assert_eq!(g.open_inventory_usd_e8(), UsdE8::from_dollars(1_000));
    }

    #[tokio::test]
    async fn halted_guard_blocks_new_entries_while_still_allowing_risk_reducing_exits_and_blocking_reverts()
    {
        let clock = MonotonicClock::new();
        let now = clock.now_mono_ns();

        let limits = DefiRiskLimits {
            max_daily_loss_e8: 3_500_000_000,         // $35.00
            max_daily_gas_burn_usd_e8: 2_500_000_000, // $25.00
            ..DefiRiskLimits::default()
        };
        let mut g = DefiRiskGuard::new(limits.clone());
        g.record_provider_head_observation(ChainId::HyperEvm, 0, 100, now);
        g.record_venue_heartbeat(ExecutionVenue::HyperliquidL1, now);
        g.record_venue_heartbeat(ExecutionVenue::Cex, now);

        // Breach BOTH daily loss ($40 > $35) AND daily gas burn ($30 > $25) -> latches HALT!
        g.record_tx_outcome(&TxOutcome {
            intent_id: 1,
            strategy_id: "hip3_cross_dex".into(),
            venue: ExecutionVenue::HyperliquidL1,
            tx_hash: alloy_primitives::B256::ZERO,
            status: TxStatus::Confirmed,
            block_number: None,
            gas_used: 0,
            realized_gas_cost_usd_e8: UsdE8::from_dollars(30),
            realized_pnl_usd_e8: UsdE8::from_dollars(-40),
            inventory_delta_usd_e8: UsdE8::ZERO,
            reason: None,
            filled_size_e8: None,
        });
        assert!(g.is_halted(), "daily loss + gas breach must latch halt");

        // 1. Non-risk-reducing entries MUST be blocked by Halted!
        let new_evm_entry = DefiIntent::EvmTx(sample_tx());
        assert!(matches!(
            g.check_intent(&new_evm_entry, now),
            Err(DefiRiskViolation::Halted { .. })
        ));
        let new_hl_entry = DefiIntent::HyperliquidAction(HyperliquidOrderAction {
            intent_id: 2,
            strategy_id: "hip3_cross_dex".into(),
            action: HyperliquidActionKind::PlaceOrder {
                dex: "xyz".into(),
                coin: "NVDA".into(),
                is_buy: true,
                price_e8: 100 * 100_000_000,
                size_e8: 2 * 100_000_000,
                post_only: false,
                reduce_only: false,
            },
            expected_gross_profit_usd_e8: UsdE8::from_dollars(5),
            estimated_fee_usd_e8: UsdE8::from_cents(20),
            notional_usd_e8: UsdE8::from_dollars(200),
            slippage_bps: Some(10),
            max_valid_mono_ns: 0,
            is_inventory_expanding: true,
            is_risk_reducing: false,
        });
        assert!(matches!(
            g.check_intent(&new_hl_entry, now),
            Err(DefiRiskViolation::Halted { .. })
        ));

        // 2. Risk-reducing exits (EVM unlock/unstake, HL reduce-only flatten, CEX reduce-only)
        //    MUST pass through even when halted AND over daily loss / gas burn!
        let mut evm_exit = sample_tx();
        evm_exit.is_risk_reducing = true;
        evm_exit.expected_gross_profit_usd_e8 = UsdE8::ZERO;
        g.check_intent(&DefiIntent::EvmTx(evm_exit.clone()), now)
            .expect("is_risk_reducing EVM exit must bypass halt & Gate 8");

        let hl_flatten = DefiIntent::HyperliquidAction(HyperliquidOrderAction {
            intent_id: 3,
            strategy_id: "hip3_cross_dex".into(),
            action: HyperliquidActionKind::PlaceOrder {
                dex: "xyz".into(),
                coin: "NVDA".into(),
                is_buy: false,
                price_e8: 100 * 100_000_000,
                size_e8: 2 * 100_000_000,
                post_only: false,
                reduce_only: true,
            },
            expected_gross_profit_usd_e8: UsdE8::ZERO,
            estimated_fee_usd_e8: UsdE8::from_cents(20),
            notional_usd_e8: UsdE8::from_dollars(200),
            slippage_bps: Some(10),
            max_valid_mono_ns: 0,
            is_inventory_expanding: false,
            is_risk_reducing: true,
        });
        g.check_intent(&hl_flatten, now)
            .expect("is_risk_reducing HL flatten must bypass halt & Gate 8");

        let cex_exit = DefiIntent::CexOrder(mm_core::OrderIntent {
            client_order_id: mm_core::ClientOrderId(4),
            venue: mm_core::VenueId::Hyperliquid,
            symbol: mm_core::SymbolId(1),
            side: mm_core::Side::Ask,
            price: mm_core::Price::from_raw(2_000 * 100_000_000),
            qty: mm_core::Qty::from_raw(25_000_000),
            tif: mm_core::TimeInForce::Ioc,
            reduce_only: true,
            created_mono_ns: now,
        });
        g.check_intent(&cex_exit, now)
            .expect("reduce_only CEX exit must bypass halt & Gate 8");

        // 3. Even for `is_risk_reducing == true`, invalid structure (priority > max_fee)
        //    and reverting simulations MUST STILL be refused!
        let mut bad_gas_exit = evm_exit.clone();
        bad_gas_exit.max_priority_fee_per_gas = Wei(bad_gas_exit.max_fee_per_gas.0 + 1);
        assert!(matches!(
            g.check_intent(&DefiIntent::EvmTx(bad_gas_exit), now),
            Err(DefiRiskViolation::PriorityExceedsMaxFee { .. })
        ));

        let guard_arc = Arc::new(Mutex::new(g));
        let reverting_exec = MockExecutor::new_passing();
        reverting_exec.sim_outcome.lock().success = false;
        reverting_exec.sim_outcome.lock().revert_reason = Some("execution reverted".into());
        let guarded = GuardedDefiExecutor::new(reverting_exec, guard_arc, clock);
        let sim_err = guarded
            .submit(&DefiIntent::EvmTx(evm_exit))
            .await
            .unwrap_err();
        assert!(matches!(
            sim_err,
            DefiExecError::RiskRejected(DefiRiskViolation::SimulationFailed { .. })
        ));
    }

    fn hl_order(intent_id: u64, notional_dollars: i64, reduce_only: bool) -> DefiIntent {
        DefiIntent::HyperliquidAction(HyperliquidOrderAction {
            intent_id,
            strategy_id: "hip3_cross_dex".into(),
            action: HyperliquidActionKind::PlaceOrder {
                dex: "xyz".into(),
                coin: "NVDA".into(),
                is_buy: !reduce_only,
                price_e8: 100 * 100_000_000,
                size_e8: notional_dollars * 1_000_000,
                post_only: false,
                reduce_only,
            },
            expected_gross_profit_usd_e8: if reduce_only {
                UsdE8::ZERO
            } else {
                UsdE8::from_dollars(notional_dollars / 10)
            },
            estimated_fee_usd_e8: UsdE8::from_cents(5),
            notional_usd_e8: UsdE8::from_dollars(notional_dollars),
            slippage_bps: None,
            max_valid_mono_ns: 0,
            is_inventory_expanding: !reduce_only,
            is_risk_reducing: reduce_only,
        })
    }

    #[test]
    fn an_entry_burst_that_fills_the_rate_window_cannot_starve_the_flatten_that_follows() {
        let limits = DefiRiskLimits {
            max_txs_per_window: 3,
            ..DefiRiskLimits::default()
        };
        let mut g = DefiRiskGuard::new(limits);
        g.record_venue_heartbeat(ExecutionVenue::HyperliquidL1, 1_000);
        for id in 0..3 {
            g.check_and_reserve(&hl_order(id, 100, false), 1_000).unwrap();
        }
        assert!(matches!(
            g.check_intent(&hl_order(10, 100, false), 1_000),
            Err(DefiRiskViolation::RateLimitExceeded { .. })
        ));

        // Exits keep working past the entry cap...
        for id in 20..23 {
            g.check_and_reserve(&hl_order(id, 100, true), 1_000)
                .expect("reduce-only exit must not be starved by the entry burst");
        }
        // ...but a looping exit is still bounded.
        assert!(matches!(
            g.check_intent(&hl_order(30, 100, true), 1_000),
            Err(DefiRiskViolation::RateLimitExceeded { max: 6, .. })
        ));
    }

    #[test]
    fn a_feed_silence_halt_does_not_block_the_flatten_that_follows() {
        let mut g = DefiRiskGuard::new(DefiRiskLimits::default());
        g.record_venue_heartbeat(ExecutionVenue::HyperliquidL1, 1_000);
        let after_silence = 1_000 + DefiRiskLimits::default().heartbeat_timeout_ns + 1;

        assert!(matches!(
            g.check_intent(&hl_order(1, 100, false), after_silence),
            Err(DefiRiskViolation::VenueHeartbeatTimeout { .. })
        ));
        assert!(g.is_halted(), "feed silence latches HALT");
        g.check_and_reserve(&hl_order(2, 100, true), after_silence)
            .expect("the reduce-only flatten must still go out after the silence halt");
    }

    /// Records every intent the inner executor actually sent; refuses the listed intent ids and
    /// acknowledges the listed ones with the given fill (others fill in full).
    struct RecordingExecutor {
        sent: Mutex<Vec<u64>>,
        refuse: Vec<u64>,
        fills: Vec<(u64, SubmitFill)>,
    }

    #[async_trait]
    impl DefiExecutor for RecordingExecutor {
        async fn simulate(&self, _intent: &DefiIntent) -> Result<SimOutcome, DefiExecError> {
            unreachable!("HL actions are never simulated")
        }

        async fn submit(&self, intent: &DefiIntent) -> Result<TxSubmissionAck, DefiExecError> {
            if self.refuse.contains(&intent.intent_id()) {
                return Err(DefiExecError::Rpc("venue refused".into()));
            }
            self.sent.lock().push(intent.intent_id());
            Ok(TxSubmissionAck {
                intent_id: intent.intent_id(),
                venue: intent.venue(),
                tx_hash: B256::ZERO,
                nonce: None,
                submitted_mono_ns: 0,
                provider_name: "recording".into(),
                fill: self
                    .fills
                    .iter()
                    .find(|(id, _)| *id == intent.intent_id())
                    .map_or(SubmitFill::Full, |(_, fill)| *fill),
            })
        }

        async fn poll_outcomes(&self) -> Result<Vec<TxOutcome>, DefiExecError> {
            Ok(Vec::new())
        }

        async fn emergency_cancel_pending(&self, _chain: ChainId) -> Result<(), DefiExecError> {
            Ok(())
        }
    }

    fn guarded_recorder(
        max_inventory_dollars: i64,
        refuse: Vec<u64>,
    ) -> (GuardedDefiExecutor<RecordingExecutor>, Arc<Mutex<DefiRiskGuard>>) {
        let clock = MonotonicClock::new();
        let limits = DefiRiskLimits {
            max_strategy_inventory_usd_e8: UsdE8::from_dollars(max_inventory_dollars).0,
            ..DefiRiskLimits::default()
        };
        let mut g = DefiRiskGuard::new(limits);
        g.record_venue_heartbeat(ExecutionVenue::HyperliquidL1, clock.now_mono_ns());
        let guard = Arc::new(Mutex::new(g));
        let exec = RecordingExecutor {
            sent: Mutex::new(Vec::new()),
            refuse,
            fills: Vec::new(),
        };
        (GuardedDefiExecutor::new(exec, Arc::clone(&guard), clock), guard)
    }

    #[tokio::test]
    async fn a_pair_whose_second_leg_breaches_a_cap_sends_neither_leg() {
        // $150 inventory cap: one $100 leg fits, the pair ($200) does not.
        let (guarded, guard) = guarded_recorder(150, Vec::new());
        let results = guarded
            .submit_group(&[hl_order(1, 100, false), hl_order(2, 100, false)])
            .await;

        assert!(matches!(
            &results[1],
            Err(DefiExecError::RiskRejected(DefiRiskViolation::InventoryExceeded { .. }))
        ));
        assert!(results[0].is_err(), "leg 1 must not go out alone");
        assert!(guarded.inner.sent.lock().is_empty());
        assert_eq!(guard.lock().open_inventory_usd_e8(), UsdE8::ZERO);
    }

    #[tokio::test]
    async fn a_venue_refusal_of_leg_one_keeps_leg_two_from_being_sent() {
        let (guarded, guard) = guarded_recorder(1_000, vec![1]);
        let results = guarded
            .submit_group(&[hl_order(1, 100, false), hl_order(2, 100, false)])
            .await;
        assert!(results[0].is_err() && results[1].is_err());
        assert!(guarded.inner.sent.lock().is_empty());
        assert_eq!(guard.lock().open_inventory_usd_e8(), UsdE8::ZERO);

        // A pair that fits goes out in order, both legs reserved.
        let (guarded, guard) = guarded_recorder(1_000, Vec::new());
        let results = guarded
            .submit_group(&[hl_order(3, 100, false), hl_order(4, 100, false)])
            .await;
        assert!(results.iter().all(Result::is_ok));
        assert_eq!(*guarded.inner.sent.lock(), vec![3, 4]);
        assert_eq!(guard.lock().open_inventory_usd_e8(), UsdE8::from_dollars(200));
    }

    #[tokio::test]
    async fn a_first_leg_that_did_not_fully_execute_keeps_the_second_leg_from_being_sent() {
        for first_leg in [
            SubmitFill::Partial {
                filled_size_e8: 150_000_000,
            },
            SubmitFill::Unknown,
            SubmitFill::Unfilled,
        ] {
            let (mut guarded, guard) = guarded_recorder(1_000, Vec::new());
            guarded.inner.fills = vec![(1, first_leg)];
            let results = guarded
                .submit_group(&[hl_order(1, 100, false), hl_order(2, 100, false)])
                .await;

            assert_eq!(*guarded.inner.sent.lock(), vec![1], "{first_leg:?}: leg 2 must not be sent");
            assert_eq!(results[0].as_ref().unwrap().fill, first_leg);
            let err = results[1].as_ref().unwrap_err().to_string();
            assert!(err.contains("did not fully execute"), "{first_leg:?}: {err}");
            // Leg 1 keeps its reservation until its outcome books what actually filled; leg 2's
            // reservation is rolled back.
            assert_eq!(guard.lock().open_inventory_usd_e8(), UsdE8::from_dollars(100));
        }
    }

    #[test]
    fn a_venue_equity_drawdown_halts_at_the_cap_with_no_fill_reported() {
        let mut g = DefiRiskGuard::new(DefiRiskLimits::default());
        // Equity read before the experiment has a start has nothing to compare against yet.
        g.record_live_equity_usd_e8(UsdE8::from_dollars(1_000));
        assert_eq!(g.equity_drawdown_e8(), UsdE8::ZERO);

        assert_eq!(
            g.record_start_equity_if_unset(UsdE8::from_dollars(1_000)),
            UsdE8::from_dollars(1_000)
        );
        // A later startup (e.g. after a restart) keeps the experiment's original start.
        assert_eq!(
            g.record_start_equity_if_unset(UsdE8::from_dollars(2_000)),
            UsdE8::from_dollars(1_000)
        );

        // Funding, fees and a liquidation shrink the account; no outcome ever reports it.
        g.record_live_equity_usd_e8(UsdE8::from_dollars(966));
        assert!(!g.is_halted(), "a $34 drawdown is under the $35 cap");
        g.record_live_equity_usd_e8(UsdE8::from_dollars(965));
        assert!(g.is_halted(), "a $35 equity drawdown must halt even with a $0 ledger loss");
        assert_eq!(g.experiment_ledger_loss_e8(), UsdE8::ZERO);
        assert!(
            g.halt_reason().unwrap().contains("experiment loss"),
            "{:?}",
            g.halt_reason()
        );
    }

    fn hl_loss(intent_id: u64, dollars: i64) -> TxOutcome {
        TxOutcome {
            realized_pnl_usd_e8: UsdE8::from_dollars(-dollars),
            ..TxOutcome::rejected(&hl_order(intent_id, 100, true), "partial fill")
        }
    }

    #[test]
    fn the_utc_midnight_rollover_resets_daily_counters_but_never_the_experiment_loss() {
        let day_s = 20_000 * SECS_PER_UTC_DAY;
        let mut g = DefiRiskGuard::new(DefiRiskLimits::default());
        g.advance_utc_timestamp_s(day_s - 300); // 23:55 UTC
        g.record_tx_outcome(&hl_loss(1, 34));
        assert!(!g.is_halted());

        g.advance_utc_timestamp_s(day_s + 300); // 00:05 UTC, next day
        assert_eq!(g.daily_realized_pnl_e8(), UsdE8::ZERO, "daily counter rolls over");
        assert_eq!(g.experiment_realized_pnl_e8(), UsdE8::from_dollars(-34));

        g.record_tx_outcome(&hl_loss(2, 1));
        assert_eq!(g.daily_realized_pnl_e8(), UsdE8::from_dollars(-1));
        assert!(g.is_halted(), "$34 before midnight + $1 after is the $35 experiment cap");

        // The experiment loss and start equity are persisted and survive a restart.
        g.record_start_equity_if_unset(UsdE8::from_dollars(1_000));
        let saved = g.durable_state();
        assert_eq!(saved.experiment_realized_pnl_e8, UsdE8::from_dollars(-35).0);
        assert_eq!(saved.start_equity_usd_e8, Some(UsdE8::from_dollars(1_000).0));
        let mut restarted = DefiRiskGuard::new(DefiRiskLimits::default());
        restarted.restore_durable_state(&saved, day_s + 2 * SECS_PER_UTC_DAY);
        assert_eq!(restarted.experiment_realized_pnl_e8(), UsdE8::from_dollars(-35));
        assert_eq!(restarted.start_equity_usd_e8(), Some(UsdE8::from_dollars(1_000)));
    }

    #[tokio::test]
    async fn an_emergency_flatten_is_never_refused_by_the_rate_window_and_takes_only_reduce_only_orders()
    {
        let clock = MonotonicClock::new();
        let limits = DefiRiskLimits {
            max_txs_per_window: 3,
            ..DefiRiskLimits::default()
        };
        let mut g = DefiRiskGuard::new(limits);
        let now = clock.now_mono_ns();
        g.record_venue_heartbeat(ExecutionVenue::HyperliquidL1, now);
        // Entries and a strategy's flatten retries fill the window, exit headroom included.
        for _ in 0..6 {
            g.record_replay_submission(now);
        }
        let guard = Arc::new(Mutex::new(g));
        let guarded = GuardedDefiExecutor::new(
            RecordingExecutor {
                sent: Mutex::new(Vec::new()),
                refuse: Vec::new(),
                fills: Vec::new(),
            },
            Arc::clone(&guard),
            clock,
        );

        let normal = guarded.submit(&hl_order(1, 100, true)).await.unwrap_err();
        assert!(
            matches!(normal, DefiExecError::RiskRejected(DefiRiskViolation::RateLimitExceeded { .. })),
            "{normal}"
        );
        guarded
            .submit_emergency_flatten(&hl_order(2, 100, true))
            .await
            .expect("the halt/shutdown venue flatten must go out with the window full");
        let entry = guarded
            .submit_emergency_flatten(&hl_order(3, 100, false))
            .await
            .unwrap_err();
        assert!(matches!(entry, DefiExecError::InvalidIntent(_)), "{entry}");
        assert_eq!(*guarded.inner.sent.lock(), vec![2]);
    }

    #[tokio::test]
    async fn an_outcome_that_trips_the_halt_cancels_hyperliquid_orders_without_any_evm_chain() {
        let clock = MonotonicClock::new();
        let mut g = DefiRiskGuard::new(DefiRiskLimits::default());
        g.record_venue_heartbeat(ExecutionVenue::HyperliquidL1, clock.now_mono_ns());
        let guard = Arc::new(Mutex::new(g));
        let mock = MockExecutor::new_passing();
        mock.queued_outcomes.lock().push(hl_loss(1, 40));
        let guarded = GuardedDefiExecutor::new(mock, Arc::clone(&guard), clock);

        guarded.poll_outcomes().await.unwrap();

        assert!(guard.lock().is_halted());
        assert_eq!(
            guarded.inner.cancel_count.load(Ordering::SeqCst),
            1,
            "the HALT a Hyperliquid loss trips must cancel Hyperliquid's resting orders"
        );
    }
}
