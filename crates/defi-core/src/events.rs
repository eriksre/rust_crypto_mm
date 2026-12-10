use std::fmt;

use alloy_primitives::{Address, B256, Bytes, U256};
use mm_core::{EventTimings, NormalizedEvent, OrderIntent};
use serde::{Deserialize, Serialize};

use crate::amount::{ChainId, MathError, RawAmount, TokenMeta, UsdE8, Wei};

/// Routing mode for on-chain transaction submission.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum BroadcastMode {
    /// Concurrent multi-RPC fanout (L2s / HyperEVM where private builder relays don't apply).
    PublicFanout,
    /// Strictly requires a configured MEV-protected RPC (e.g. Flashbots Protect); refuses public fallback.
    MevProtectOnly,
}

/// Execution venue for a submitted transaction/order, heartbeat, or terminal outcome.
///
/// Separates EVM chains (which hold per-chain nonces) from non-EVM venues (Hyperliquid L1, CEX)
/// so non-EVM executions never corrupt EVM pending-nonce accounting or EVM strategy filters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum ExecutionVenue {
    Evm(ChainId),
    HyperliquidL1,
    Cex,
}

impl ExecutionVenue {
    #[inline]
    pub const fn evm_chain(self) -> Option<ChainId> {
        match self {
            Self::Evm(chain) => Some(chain),
            Self::HyperliquidL1 | Self::Cex => None,
        }
    }
}

impl fmt::Display for ExecutionVenue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Evm(chain) => write!(f, "{chain}"),
            Self::HyperliquidL1 => f.write_str("hyperliquid-l1"),
            Self::Cex => f.write_str("cex"),
        }
    }
}

/// RPC provider health state transitions propagated to strategies and risk guards.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RpcStatusKind {
    Connected,
    Disconnected,
    Lagging { behind_blocks: u64 },
    Quarantined { cooldown_ms: u64 },
    Recovered,
}

/// Single Multicall3 read call specification requested by a strategy on each new head.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MulticallReadSpec {
    /// Strategy-local tag correlating response items back to logical pool/vault/oracle reads.
    pub tag: u32,
    pub target: Address,
    pub allow_failure: bool,
    pub calldata: Bytes,
}

/// Decoded or raw state update item within `DefiPayload::StateBatch`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum StateUpdate {
    /// Raw Multicall3 `aggregate3` call outcome paired with its [`MulticallReadSpec::tag`].
    RawCallResult {
        tag: u32,
        target: Address,
        success: bool,
        return_data: Bytes,
    },
    UniV2Reserves {
        pool: Address,
        reserve0: U256,
        reserve1: U256,
        block_timestamp_last: u32,
    },
    UniV3Slot0 {
        pool: Address,
        sqrt_price_x96: U256,
        tick: i32,
        liquidity: u128,
        fee_ppm: u32,
    },
    Erc20Balance {
        token: Address,
        owner: Address,
        balance: RawAmount,
    },
    OraclePrice {
        oracle: Address,
        asset: Address,
        price_e8: i64,
        updated_at_s: u64,
    },
    /// Protocol-specific snapshot payload for Wave 3B strategies without altering `defi-core`.
    CustomJson {
        kind: String,
        data_json: String,
    },
}

/// Normalized event payload fed into synchronous [`crate::DefiStrategy::on_event`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum DefiPayload {
    NewHead {
        parent_hash: B256,
        gas_used: u64,
        gas_limit: u64,
    },
    StateBatch {
        updates: Vec<StateUpdate>,
    },
    LogEvent {
        address: Address,
        topics: Vec<B256>,
        data: Bytes,
        tx_hash: B256,
        log_index: u64,
    },
    /// Live or replayed CEX / Hyperliquid reference tick from `mm-ingest`.
    CexRef(NormalizedEvent),
    /// Synchronized Hyperliquid HIP-3 DEX market/funding snapshot (Strategy #2).
    HyperliquidDexSnapshot {
        dex: String,
        coin: String,
        bid_e8: i64,
        ask_e8: i64,
        bid_sz_e8: i64,
        ask_sz_e8: i64,
        oracle_e8: i64,
        funding_hourly_e8: i64,
        growth_mode: bool,
        only_isolated: bool,
    },
    /// deBridge DLN `CreatedOrder` normalized intent (Strategy #4).
    DlnOrderCreated {
        order_id: B256,
        src_chain: ChainId,
        dst_chain: ChainId,
        give_token: Address,
        give_amount: RawAmount,
        take_token: Address,
        take_amount: RawAmount,
        allowed_taker_dst: Option<Address>,
        has_external_call: bool,
        created_ts_s: u64,
        raw_order_data: Bytes,
    },
    RpcHealth {
        provider_id: u8,
        status: RpcStatusKind,
    },
}

/// Normalized DeFi event carrying monotonic `EventTimings` stamped BEFORE JSON parsing.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DefiEvent {
    pub chain: ChainId,
    pub block_number: u64,
    pub block_hash: B256,
    pub block_timestamp_s: u64,
    pub base_fee_wei: Wei,
    pub timings: EventTimings,
    pub payload: DefiPayload,
}

/// Candidate on-chain EVM transaction intent emitted by a strategy.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DefiTxIntent {
    /// Monotonic intent identifier assigned by the strategy or executor for exact outcome matching.
    #[serde(default)]
    pub intent_id: u64,
    pub strategy_id: String,
    /// Explicit sender wallet address; multi-wallet strategies sign strictly with the matching key.
    #[serde(default)]
    pub from: Option<Address>,
    pub chain: ChainId,
    pub target_block: u64,
    /// Expiry block: risk guard rejects unconditionally if `current_head_block > max_valid_block`.
    pub max_valid_block: u64,
    pub to: Address,
    pub calldata: Bytes,
    pub value_wei: Wei,
    pub gas_limit: u64,
    pub max_fee_per_gas: Wei,
    pub max_priority_fee_per_gas: Wei,
    pub expected_gross_profit_usd_e8: UsdE8,
    /// All-in estimated gas cost (L2 execution + L1 data fee + priority tip) rounded UP.
    pub estimated_gas_cost_usd_e8: UsdE8,
    pub estimated_flash_fee_usd_e8: UsdE8,
    pub notional_usd_e8: UsdE8,
    pub min_out_guard: Option<(Address, RawAmount)>,
    /// Optional declared slippage tolerance in bps; checked against `DefiRiskLimits::max_slippage_bps`.
    #[serde(default)]
    pub slippage_bps: Option<i32>,
    pub broadcast_mode: BroadcastMode,
    /// Tokens touched by this transaction; checked by Gate 10 for FoT / rebasing / decimals.
    #[serde(default)]
    pub involved_tokens: Vec<TokenMeta>,
    /// Optional explicit ERC-20 approval amount; Gate 10 rejects `U256::MAX`.
    #[serde(default)]
    pub approval_amount: Option<RawAmount>,
    /// True if this tx adds non-atomic directional/inventory exposure subject to inventory cap.
    #[serde(default)]
    pub is_inventory_expanding: bool,
    /// True for unlocks, unstakes, flattens, margin top-ups, and deleveraging; bypasses Gate 4
    /// profit floor and Gate 6 notional/inventory caps so capital is never stranded.
    #[serde(default)]
    pub is_risk_reducing: bool,
    /// Optional waiver of Gate 7 pre-broadcast `eth_call` sim (honored ONLY if risk config allows).
    #[serde(default)]
    pub waive_eth_call_sim: bool,
}

/// Action kind targeting Hyperliquid L1 exchange API (Strategy #2).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum HyperliquidActionKind {
    PlaceOrder {
        dex: String,
        coin: String,
        is_buy: bool,
        price_e8: i64,
        size_e8: i64,
        post_only: bool,
        reduce_only: bool,
    },
    CancelOrder {
        dex: String,
        coin: String,
        oid: u64,
    },
    UpdateLeverage {
        dex: String,
        coin: String,
        leverage: u32,
        is_cross: bool,
    },
    UpdateIsolatedMargin {
        dex: String,
        coin: String,
        /// Side of the isolated position receiving the margin (`true` = long). Hyperliquid's
        /// `updateIsolatedMargin.isBuy`; the strategy that owns the position always knows it.
        is_long: bool,
        delta_usd_e8: UsdE8,
    },
}

/// Strategy-emitted Hyperliquid L1 action intent (EIP-712 signed by executor).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HyperliquidOrderAction {
    /// Monotonic intent identifier assigned by the strategy or executor for exact outcome matching.
    #[serde(default)]
    pub intent_id: u64,
    pub strategy_id: String,
    pub action: HyperliquidActionKind,
    pub expected_gross_profit_usd_e8: UsdE8,
    pub estimated_fee_usd_e8: UsdE8,
    pub notional_usd_e8: UsdE8,
    /// Optional declared slippage tolerance in bps; checked against `DefiRiskLimits::max_slippage_bps`.
    #[serde(default)]
    pub slippage_bps: Option<i32>,
    /// Optional monotonic expiry deadline (`0` = no extra deadline beyond state freshness).
    pub max_valid_mono_ns: u64,
    #[serde(default)]
    pub is_inventory_expanding: bool,
    /// True for protective actions (cancels, flattens, margin top-ups) bypassing profit/notional caps.
    #[serde(default)]
    pub is_risk_reducing: bool,
}

impl HyperliquidOrderAction {
    /// `true` for protective actions: the explicit flag, any cancel, a `reduce_only` order, or a
    /// positive isolated-margin top-up. These bypass the halt latch and profit/notional caps.
    pub fn is_risk_reducing(&self) -> bool {
        self.is_risk_reducing
            || match &self.action {
                HyperliquidActionKind::CancelOrder { .. } => true,
                HyperliquidActionKind::PlaceOrder { reduce_only, .. } => *reduce_only,
                HyperliquidActionKind::UpdateIsolatedMargin { delta_usd_e8, .. } => {
                    delta_usd_e8.0 > 0
                }
                HyperliquidActionKind::UpdateLeverage { .. } => false,
            }
    }

    /// Notional the risk guard checks against its caps: `max(notional_usd_e8, price * size)`
    /// for an order, `notional_usd_e8` otherwise.
    pub fn effective_notional_usd_e8(&self) -> Result<UsdE8, MathError> {
        let derived = match &self.action {
            HyperliquidActionKind::PlaceOrder {
                price_e8, size_e8, ..
            } if *price_e8 > 0 && *size_e8 > 0 => (*price_e8 as i128)
                .checked_mul(*size_e8 as i128)
                .map(|p| p / crate::amount::USD_E8_SCALE)
                .ok_or(MathError::Overflow)?,
            _ => 0,
        };
        Ok(UsdE8(self.notional_usd_e8.0.max(derived)))
    }

    /// Open inventory the risk guard reserves when it accepts this action: the effective
    /// notional of a non-risk-reducing order that opens exposure, `0` for everything else.
    ///
    /// Executors release the part of this reservation that never filled (an unfilled IOC
    /// remainder) through [`TxOutcome::inventory_delta_usd_e8`], so the two must agree.
    pub fn inventory_reservation_usd_e8(&self) -> Result<i128, MathError> {
        let expands = !self.is_risk_reducing()
            && (self.is_inventory_expanding
                || matches!(
                    self.action,
                    HyperliquidActionKind::PlaceOrder {
                        reduce_only: false,
                        ..
                    }
                ));
        if !expands {
            return Ok(0);
        }
        Ok(self.effective_notional_usd_e8()?.0.max(0))
    }
}

/// Unified intent union emitted by any [`crate::DefiStrategy`].
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum DefiIntent {
    EvmTx(DefiTxIntent),
    CexOrder(OrderIntent),
    HyperliquidAction(HyperliquidOrderAction),
}

impl DefiIntent {
    pub fn strategy_id(&self) -> &str {
        match self {
            Self::EvmTx(tx) => &tx.strategy_id,
            Self::CexOrder(_) => "cex-hedge",
            Self::HyperliquidAction(act) => &act.strategy_id,
        }
    }

    pub fn intent_id(&self) -> u64 {
        match self {
            Self::EvmTx(tx) => tx.intent_id,
            Self::CexOrder(ord) => ord.client_order_id.0,
            Self::HyperliquidAction(act) => act.intent_id,
        }
    }

    pub fn venue(&self) -> ExecutionVenue {
        match self {
            Self::EvmTx(tx) => ExecutionVenue::Evm(tx.chain),
            Self::HyperliquidAction(_) => ExecutionVenue::HyperliquidL1,
            Self::CexOrder(_) => ExecutionVenue::Cex,
        }
    }

    pub fn is_risk_reducing(&self) -> bool {
        match self {
            Self::EvmTx(tx) => tx.is_risk_reducing,
            Self::CexOrder(ord) => ord.reduce_only,
            Self::HyperliquidAction(act) => act.is_risk_reducing(),
        }
    }
}

/// Result of pre-broadcast `eth_call` or shadow simulation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SimOutcome {
    pub success: bool,
    pub gas_used: u64,
    pub simulated_net_profit_usd_e8: UsdE8,
    pub return_data: Bytes,
    pub revert_reason: Option<String>,
}

/// What the venue's reply showed of an intent's execution when `submit` returned.
///
/// [`crate::GuardedDefiExecutor::submit_group`] sends the next leg of a pair only after a
/// [`SubmitFill::Full`] one: anything else may leave the earlier leg exposed on its own.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum SubmitFill {
    /// Executed in full: an order filled completely, or a non-order action was applied.
    Full,
    /// An order filled only `filled_size_e8` (`> 0`, `1e-8` units); the rest will not fill.
    Partial { filled_size_e8: i64 },
    /// Accepted without executing anything yet (e.g. a resting order).
    Unfilled,
    /// Not known yet: an EVM transaction awaiting its receipt, or an order whose reply was lost
    /// or unreadable and is reconciled later. The outcome arrives through `poll_outcomes`.
    #[default]
    Unknown,
}

/// Synchronous acknowledgment returned immediately when an executor accepts/broadcasts an intent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TxSubmissionAck {
    #[serde(default)]
    pub intent_id: u64,
    pub venue: ExecutionVenue,
    pub tx_hash: B256,
    pub nonce: Option<u64>,
    pub submitted_mono_ns: u64,
    pub provider_name: String,
    /// Execution known when `submit` returned.
    #[serde(default)]
    pub fill: SubmitFill,
}

impl TxSubmissionAck {
    #[inline]
    pub const fn chain(&self) -> Option<ChainId> {
        self.venue.evm_chain()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum TxStatus {
    Confirmed,
    Reverted,
    Dropped,
    Rejected { reason: String },
}

/// Final or terminal execution outcome delivered back to `DefiStrategy::on_tx_outcome` and risk ledger.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TxOutcome {
    #[serde(default)]
    pub intent_id: u64,
    pub strategy_id: String,
    pub venue: ExecutionVenue,
    pub tx_hash: B256,
    pub status: TxStatus,
    pub block_number: Option<u64>,
    pub gas_used: u64,
    pub realized_gas_cost_usd_e8: UsdE8,
    pub realized_pnl_usd_e8: UsdE8,
    /// Inventory released (negative) or added (positive) upon finality.
    pub inventory_delta_usd_e8: UsdE8,
    pub reason: Option<String>,
    /// Size an order executed (`1e-8` units) whatever its status, e.g. `1.5` of a `4` IOC that
    /// reports `Rejected`. `Some(0)` for an order that executed nothing; `None` for non-order
    /// actions and EVM transactions.
    #[serde(default)]
    pub filled_size_e8: Option<i64>,
}

impl TxOutcome {
    #[inline]
    pub const fn chain(&self) -> Option<ChainId> {
        self.venue.evm_chain()
    }

    /// Constructs a terminal risk-rejection outcome correlated to `intent` so strategies can
    /// release pending flags / requeue capital-recovery actions cleanly. A rejected order
    /// executed nothing.
    pub fn rejected(intent: &DefiIntent, reason: impl Into<String>) -> Self {
        let reason_str = reason.into();
        let filled_size_e8 = match intent {
            DefiIntent::HyperliquidAction(HyperliquidOrderAction {
                action: HyperliquidActionKind::PlaceOrder { .. },
                ..
            })
            | DefiIntent::CexOrder(_) => Some(0),
            DefiIntent::HyperliquidAction(_) | DefiIntent::EvmTx(_) => None,
        };
        Self {
            intent_id: intent.intent_id(),
            strategy_id: intent.strategy_id().to_string(),
            venue: intent.venue(),
            tx_hash: B256::ZERO,
            status: TxStatus::Rejected {
                reason: reason_str.clone(),
            },
            block_number: None,
            gas_used: 0,
            realized_gas_cost_usd_e8: UsdE8::ZERO,
            realized_pnl_usd_e8: UsdE8::ZERO,
            inventory_delta_usd_e8: UsdE8::ZERO,
            reason: Some(reason_str),
            filled_size_e8,
        }
    }
}
