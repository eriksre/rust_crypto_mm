//! Strategy 4 (`dln_evm_filler`): deBridge DLN Pure-EVM 6-Chain Cross-Chain & Cross-Asset
//! Intent Filler + Instant CEX Perp Delta Hedge + Batched `sendBatchEvmUnlock`.
//!
//! Pure, synchronous, deterministic `DefiStrategy` implementation:
//! - Zero `f64` on hot-path pricing, sizing, profit, or risk math.
//! - Zero `SystemTime::now()` / `Instant::now()` inside `DefiStrategy` methods.
//! - Bounded queues/maps with explicit drop/rejection counters (zero silent drops).
//! - Paired read-only async collector [`fetch_live_dln_events`] for live shadow & fixture capture.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::str::FromStr;
use std::time::Duration;

use alloy_primitives::{Address, B256, Bytes, U256, address, hex};
use mm_core::{
    ClientOrderId, EventTimings, MarketEvent, MonotonicClock, NormalizedEvent, OrderIntent, Price,
    Qty, SCALE, Side, SymbolId, SymbolRegistry, TimeInForce, VenueId, parse_fixed_e8,
};
use mm_defi_core::{
    BroadcastMode, ChainId, DefiEvent, DefiIntent, DefiPayload, DefiStrategy, DefiTxIntent,
    HyperliquidActionKind, HyperliquidOrderAction, MulticallReadSpec, RawAmount, StateUpdate,
    TokenMeta, TxOutcome, TxStatus, UsdE8, Wei,
};
use mm_defi_evm::calculate_tx_gas_cost_usd_e8;
use mm_defi_evm::protocols::dln::{
    CREATED_ORDER_TOPIC0, DLN_DESTINATION_ADDRESS, DLN_PHASE1_CHAINS, DLN_SOURCE_ADDRESS,
    DlnOrder, DlnOrderEvalInput, MAX_BATCH_EVM_UNLOCK_ORDERS, chain_to_dln_chain_id,
    debridge_gate_address, decode_created_order_log, decode_dln_order,
    decode_global_fixed_native_fee_return, decode_take_orders_return, dln_chain_id_to_chain,
    encode_dln_order, encode_fulfill_order_calldata, encode_global_fixed_native_fee_calldata,
    encode_send_batch_evm_unlock_calldata, encode_take_orders_calldata, evaluate_dln_order,
    get_order_id,
};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tracing::{debug, warn};

/// Multicall3 read tag for `IDeBridgeGate.globalFixedNativeFee()`.
pub const TAG_GATE_FIXED_NATIVE_FEE: u32 = 1;

/// Base Multicall3 tag reserved for dynamic `DlnDestination.takeOrders(bytes32)` cross-checks.
pub const TAG_TAKE_ORDER_BASE: u32 = 1_000;

/// Maximum per-chain canonical block hashes retained for reorg detection.
const MAX_BLOCK_HASH_HISTORY: usize = 256;

/// Default maximum unfinalized source-chain exposure (`$20,000.00`).
pub const DEFAULT_MAX_UNFINALIZED_EXPOSURE_USD_E8: i128 = 2_000_000_000_000;

/// Default stablecoin oracle depeg breaker (`50 bps` = `$0.995..$1.005`).
pub const DEFAULT_MAX_STABLE_DEPEG_BPS: u32 = 50;

/// Default maximum retry attempts for a failed post-fill hedge order.
pub const DEFAULT_MAX_HEDGE_RETRIES: u32 = 3;

/// Default maximum CEX reference price age for non-stablecoin fills (`2_000 ms` monotonic).
pub const DEFAULT_MAX_CEX_PRICE_AGE_NS: u64 = 2_000_000_000;

/// Default dust filter floor (`$250.00`).
pub const DEFAULT_MIN_ORDER_NOTIONAL_USD_E8: i128 = 25_000_000_000;

/// Default minimum net profit floor (`$1.50`).
pub const DEFAULT_MIN_NET_PROFIT_USD_E8: i128 = 150_000_000;

/// Default minimum net edge floor (`12 bps`).
pub const DEFAULT_MIN_NET_PROFIT_BPS: u32 = 12;

/// Default reorg-shield threshold for BSC/Polygon (`$5,000.00`).
pub const DEFAULT_REORG_SHIELD_NOTIONAL_USD_E8: i128 = 500_000_000_000;

/// Default batch-unlock age trigger (`900 s` = 15 minutes).
pub const DEFAULT_UNLOCK_MAX_AGE_S: u64 = 900;

/// Default `stats-api.dln.trade` endpoint for read-only live order collection.
pub const DEFAULT_DLN_STATS_API_URL: &str = "https://stats-api.dln.trade/api/Orders/filteredList";

/// Default Hyperliquid Info API endpoint for live CEX mid reference collection.
pub const DEFAULT_HYPERLIQUID_INFO_URL: &str = "https://api.hyperliquid.xyz/info";

/// Fallback Binance Spot ticker endpoint for live CEX mid reference collection.
pub const DEFAULT_BINANCE_TICKER_URL: &str = "https://api.binance.com/api/v3/ticker/bookTicker";

/// Canonical asset buckets recognized by `dln_evm_filler`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DlnAssetKind {
    StableUsd,
    Eth,
    Btc,
    Bnb,
    Avax,
    Hype,
    Pol,
}

impl DlnAssetKind {
    #[inline]
    pub const fn is_stablecoin(self) -> bool {
        matches!(self, Self::StableUsd)
    }

    /// Canonical CEX perp/spot symbol name for delta hedging & reference pricing.
    #[inline]
    pub const fn canonical_cex_symbol(self) -> Option<&'static str> {
        match self {
            Self::StableUsd => None,
            Self::Eth => Some("ETH-USDT"),
            Self::Btc => Some("BTC-USDT"),
            Self::Bnb => Some("BNB-USDT"),
            Self::Avax => Some("AVAX-USDT"),
            Self::Hype => Some("HYPE-USDT"),
            Self::Pol => Some("POL-USDT"),
        }
    }

    /// Hyperliquid `allMids` coin ticker name.
    #[inline]
    pub const fn hyperliquid_coin(self) -> Option<&'static str> {
        match self {
            Self::StableUsd => None,
            Self::Eth => Some("ETH"),
            Self::Btc => Some("BTC"),
            Self::Bnb => Some("BNB"),
            Self::Avax => Some("AVAX"),
            Self::Hype => Some("HYPE"),
            Self::Pol => Some("POL"),
        }
    }

    /// Native gas / `deBridgeGate` fee asset for a Phase-1 chain.
    #[inline]
    pub const fn native_gas_asset(chain: ChainId) -> Option<Self> {
        match chain {
            ChainId::Arbitrum | ChainId::Base => Some(Self::Eth),
            ChainId::Bsc => Some(Self::Bnb),
            ChainId::Polygon => Some(Self::Pol),
            ChainId::Avalanche => Some(Self::Avax),
            ChainId::HyperEvm => Some(Self::Hype),
            _ => None,
        }
    }
}

/// Builds the canonical deterministic [`SymbolRegistry`] used by `dln_evm_filler` and its collector.
///
/// Extends [`SymbolRegistry::with_defaults()`] with `BNB-USDT`, `AVAX-USDT`, `HYPE-USDT`, and
/// `POL-USDT` so `BTC-USDT` (`0`) and `ETH-USDT` (`1`) stay aligned with `mm-core` defaults.
pub fn dln_symbol_registry() -> SymbolRegistry {
    let mut reg = SymbolRegistry::with_defaults();
    for sym in ["BNB-USDT", "AVAX-USDT", "HYPE-USDT", "POL-USDT"] {
        reg.register(sym).expect("canonical DLN symbol is valid");
    }
    reg
}

/// Returns the deterministic [`SymbolId`] for a non-stable [`DlnAssetKind`] in [`dln_symbol_registry`].
pub fn dln_asset_symbol_id(asset: DlnAssetKind) -> Option<SymbolId> {
    let sym = asset.canonical_cex_symbol()?;
    dln_symbol_registry().get(sym)
}

/// Canonical per-chain allowlisted token metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AllowlistedTokenConfig {
    pub chain: ChainId,
    pub address: Address,
    pub symbol: String,
    pub decimals: u8,
    pub asset_kind: DlnAssetKind,
    #[serde(default)]
    pub is_native: bool,
    #[serde(default)]
    pub is_fee_on_transfer: bool,
    #[serde(default)]
    pub is_rebasing: bool,
}

impl AllowlistedTokenConfig {
    pub fn to_token_meta(&self) -> Result<TokenMeta, DlnFillerConfigError> {
        TokenMeta::new(
            self.chain,
            self.address,
            self.decimals,
            self.is_fee_on_transfer,
            self.is_rebasing,
        )
        .map_err(|e| DlnFillerConfigError::Invalid(format!("token {}: {e}", self.symbol)))
    }
}

/// Per-chain gas, relayer execution fee, and broadcast routing configuration.
///
/// Note: `deBridgeGate.globalFixedNativeFee()` and native gas token USD prices MUST come from
/// live on-chain Multicall3 reads and fresh CEX ticks (fail-closed if missing or stale).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChainGasGateConfig {
    /// Non-zero relayer execution fee (`_executionFee`) passed in `sendBatchEvmUnlock` (in `dst_chain`
    /// native wei) so deBridge keepers execute `claimBatchUnlock` on `src_chain`.
    pub unlock_execution_fee_wei: u128,
    /// Conservative gas limit allowance for source-chain `claimBatchUnlock` execution.
    #[serde(default = "default_claim_gas_limit")]
    pub claim_gas_limit: u64,
    /// Conservative fallback base fee in wei when a block header reports `base_fee_wei == 0`.
    pub default_base_fee_wei: u128,
    /// EIP-1559 priority tip in wei.
    pub max_priority_fee_wei: u128,
    /// Conservative L1 data fee allowance in wei (for rollups like Arbitrum / Base).
    pub l1_data_fee_wei: u128,
    /// Transaction broadcast mode for this chain (`MevProtectOnly` on public-mempool chains like
    /// BSC/Polygon/Avalanche; `PublicFanout` on sequencer-ordered L2s like Arbitrum/Base/HyperEVM).
    #[serde(default = "default_broadcast_mode")]
    pub broadcast_mode: BroadcastMode,
}

const fn default_claim_gas_limit() -> u64 {
    180_000
}

const fn default_broadcast_mode() -> BroadcastMode {
    BroadcastMode::PublicFanout
}

/// Strategy configuration loaded from YAML (`config/defi_dln_evm_filler.example.yaml`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DlnEvmFillerConfig {
    /// Explicit filler hot-wallet EOA address (`DefiTxIntent::from`), derived from
    /// `DEFI_DLN_FILLER_PRIVATE_KEY`. Defaults to `Address::ZERO` so unset fields fail loudly
    /// in `validate()` / `validate_for_live()` (C-C).
    #[serde(default)]
    pub filler_wallet: Address,
    /// `_unlockAuthority` passed to `DlnDestination.fulfillOrder`. Verified on-chain
    /// `DlnDestination._prepareOrderStateForUnlock` requires `orderState.takerAddress == msg.sender`,
    /// so `unlock_authority` MUST equal `filler_wallet`. Defaults to `Address::ZERO` (fails loudly).
    #[serde(default)]
    pub unlock_authority: Address,
    /// Filler beneficiary EOA address receiving unlocked `giveAmount` on origin chains.
    /// Defaults to `Address::ZERO` (fails loudly) and MUST equal `filler_wallet` in live mode (C-C).
    #[serde(default)]
    pub unlock_beneficiary: Address,
    /// CEX perp delta-hedge venue for non-stablecoin fills (default `Hyperliquid`).
    #[serde(default = "default_hedge_venue")]
    pub hedge_venue: VenueId,
    /// Dust threshold in `UsdE8` (default `$250.00`).
    #[serde(default = "default_min_order_notional_usd_e8")]
    pub min_order_notional_usd_e8: i128,
    /// Minimum net profit in `UsdE8` (default `$1.50`).
    #[serde(default = "default_min_net_profit_usd_e8")]
    pub min_net_profit_usd_e8: i128,
    /// Minimum net profit edge in integer bps (default `12 bps`).
    #[serde(default = "default_min_net_profit_bps")]
    pub min_net_profit_bps: u32,
    /// All-in CEX perp hedge cost (taker fee + expected slip) in bps (default `5 bps`).
    #[serde(default = "default_cex_hedge_cost_bps")]
    pub cex_hedge_cost_bps: u32,
    /// Protective IOC limit collar on emitted CEX hedge orders in bps (default `25 bps`).
    #[serde(default = "default_cex_hedge_collar_bps")]
    pub cex_hedge_collar_bps: u32,
    /// Periodic CCTP/CEX inventory rebalance reserve in bps (default `3 bps`).
    #[serde(default = "default_rebalance_reserve_bps")]
    pub rebalance_reserve_bps: u32,
    /// Maximum monotonic age of CEX reference price for non-stablecoin & native gas pricing (default `2_000 ms`).
    #[serde(default = "default_max_cex_price_age_ns")]
    pub max_cex_price_age_ns: u64,
    /// Maximum allowed stablecoin oracle depeg deviation from `$1.00` in bps (default `50 bps`).
    #[serde(default = "default_max_stable_depeg_bps")]
    pub max_stable_depeg_bps: u32,
    /// Ticket notional above which BSC/Polygon require `reorg_chain_large_ticket_confirmations` (default `$5,000`).
    #[serde(default = "default_reorg_shield_notional_usd_e8")]
    pub reorg_shield_notional_usd_e8: i128,
    /// Minimum origin confirmations on fast-finality chains (Arb/Base/HyperEVM/Avax) and small tickets (default `1`).
    #[serde(default = "default_fast_chain_confirmations")]
    pub fast_chain_confirmations: u64,
    /// Minimum origin confirmations on BSC/Polygon for tickets `> $5,000` (default `3`).
    #[serde(default = "default_reorg_chain_large_ticket_confirmations")]
    pub reorg_chain_large_ticket_confirmations: u64,
    /// Strict cap on total open exposure across source-chain orders not yet past `finalized_block` (`UsdE8`).
    #[serde(default = "default_max_unfinalized_exposure_usd_e8")]
    pub max_unfinalized_exposure_usd_e8: i128,
    /// When `true`, strictly refuse to fill any order until `src_chain`'s `finalized_block >= origin_block`.
    #[serde(default)]
    pub require_finalized_block: bool,
    /// Conservative amortization divisor used in `evaluate_dln_order` (`1..=50`, default `1` so
    /// even worst-case single-order age-triggered unlocks are strictly profitable).
    #[serde(default = "default_unlock_batch_target")]
    pub unlock_batch_target: u32,
    /// Emit `sendBatchEvmUnlock` when a corridor reaches this many confirmed fills (default `10`).
    #[serde(default = "default_unlock_batch_count_trigger")]
    pub unlock_batch_count_trigger: usize,
    /// Emit `sendBatchEvmUnlock` when locked capital reaches this % of corridor budget (default `20`).
    #[serde(default = "default_unlock_locked_capital_pct")]
    pub unlock_locked_capital_pct: u32,
    /// Emit `sendBatchEvmUnlock` when oldest unclaimed fill exceeds this age in seconds (default `900` = 15m).
    #[serde(default = "default_unlock_max_age_s")]
    pub unlock_max_age_s: u64,
    /// Minimum monotonic backoff interval (ns) before retrying a failed `sendBatchEvmUnlock`
    /// in the same corridor (default `15_000_000_000` = 15s; never depends on block height, H-F).
    #[serde(default = "default_min_unlock_retry_interval_ns")]
    pub min_unlock_retry_interval_ns: u64,
    /// Maximum bounded retries for a failed post-fill hedge intent (default `3`).
    #[serde(default = "default_max_hedge_retries")]
    pub max_hedge_retries: u32,
    /// Default working budget per `(src_chain, dst_chain)` corridor in `UsdE8` (default `$10,000`).
    #[serde(default = "default_corridor_budget_usd_e8")]
    pub default_corridor_budget_usd_e8: i128,
    /// Optional per-corridor budget overrides keyed as `"<src_slug>-><dst_slug>"` (e.g. `"hyperevm->base"`).
    #[serde(default)]
    pub corridor_budgets_usd_e8: BTreeMap<String, i128>,
    /// Block validity window ahead of current destination head for emitted `DefiTxIntent`.
    #[serde(default = "default_max_valid_blocks_ahead")]
    pub max_valid_blocks_ahead: u64,
    /// Gas limit for `DlnDestination.fulfillOrder`.
    #[serde(default = "default_fulfill_gas_limit")]
    pub fulfill_gas_limit: u64,
    /// Base gas limit for `DlnDestination.sendBatchEvmUnlock`.
    #[serde(default = "default_batch_unlock_base_gas")]
    pub batch_unlock_base_gas: u64,
    /// Marginal gas limit per order in `sendBatchEvmUnlock`.
    #[serde(default = "default_batch_unlock_per_order_gas")]
    pub batch_unlock_per_order_gas: u64,
    /// Bounded capacity of pending-finality order queue & in-flight fills map.
    #[serde(default = "default_max_pending_finality_orders")]
    pub max_pending_finality_orders: usize,
    /// Bounded capacity of seen/taken `order_id` tracker.
    #[serde(default = "default_max_tracked_orders")]
    pub max_tracked_orders: usize,
    /// Maximum seconds an unconfirmed origin order may wait in the finality queue before expiring.
    #[serde(default = "default_max_pending_order_age_s")]
    pub max_pending_order_age_s: u64,
    /// Canonical per-chain token allowlist (defaults to verified 6-chain allowlist if empty).
    #[serde(default = "canonical_six_chain_token_allowlist")]
    pub tokens: Vec<AllowlistedTokenConfig>,
    /// Per-chain gas, relayer execution fee, and broadcast defaults (merged with defaults if omitted).
    #[serde(default = "default_chain_gas_gate_configs")]
    pub chain_configs: BTreeMap<ChainId, ChainGasGateConfig>,
}

const fn default_hedge_venue() -> VenueId {
    VenueId::Hyperliquid
}
const fn default_min_order_notional_usd_e8() -> i128 {
    DEFAULT_MIN_ORDER_NOTIONAL_USD_E8
}
const fn default_min_net_profit_usd_e8() -> i128 {
    DEFAULT_MIN_NET_PROFIT_USD_E8
}
const fn default_min_net_profit_bps() -> u32 {
    DEFAULT_MIN_NET_PROFIT_BPS
}
const fn default_cex_hedge_cost_bps() -> u32 {
    5
}
const fn default_cex_hedge_collar_bps() -> u32 {
    25
}
const fn default_rebalance_reserve_bps() -> u32 {
    3
}
const fn default_max_cex_price_age_ns() -> u64 {
    DEFAULT_MAX_CEX_PRICE_AGE_NS
}
const fn default_max_stable_depeg_bps() -> u32 {
    DEFAULT_MAX_STABLE_DEPEG_BPS
}
const fn default_reorg_shield_notional_usd_e8() -> i128 {
    DEFAULT_REORG_SHIELD_NOTIONAL_USD_E8
}
const fn default_fast_chain_confirmations() -> u64 {
    1
}
const fn default_reorg_chain_large_ticket_confirmations() -> u64 {
    3
}
const fn default_max_unfinalized_exposure_usd_e8() -> i128 {
    DEFAULT_MAX_UNFINALIZED_EXPOSURE_USD_E8
}
const fn default_unlock_batch_target() -> u32 {
    1
}
const fn default_unlock_batch_count_trigger() -> usize {
    10
}
const fn default_unlock_locked_capital_pct() -> u32 {
    20
}
const fn default_unlock_max_age_s() -> u64 {
    DEFAULT_UNLOCK_MAX_AGE_S
}
const fn default_min_unlock_retry_interval_ns() -> u64 {
    15_000_000_000 // 15s monotonic backoff between unlock retries (H-F)
}
const fn default_max_hedge_retries() -> u32 {
    DEFAULT_MAX_HEDGE_RETRIES
}
const fn default_corridor_budget_usd_e8() -> i128 {
    1_000_000_000_000 // $10,000.00
}
const fn default_max_valid_blocks_ahead() -> u64 {
    8
}
const fn default_fulfill_gas_limit() -> u64 {
    350_000
}
const fn default_batch_unlock_base_gas() -> u64 {
    180_000
}
const fn default_batch_unlock_per_order_gas() -> u64 {
    15_000
}
const fn default_max_pending_finality_orders() -> usize {
    256
}
const fn default_max_tracked_orders() -> usize {
    4_096
}
const fn default_max_pending_order_age_s() -> u64 {
    60
}

/// Returns `true` for zero, precompile/low-numeric (`0x0000...XXXX` including `0x...d1a0`),
/// repeated-byte (`0x1111...`, `0x2222...`, `0xaaaa...`, `0xffff...`), well-known public-key
/// Hardhat/Anvil dev addresses (#0..#9), or known sentinel placeholder addresses that MUST NEVER
/// be used for custody/unlock authority (C-C).
pub fn is_placeholder_address(addr: Address) -> bool {
    let bytes = addr.as_slice();
    if addr == Address::ZERO {
        return true;
    }
    if mm_defi_core::is_known_dev_chain_address(addr) {
        return true;
    }
    if bytes.iter().all(|&b| b == bytes[0]) {
        return true;
    }
    // Precompiles & vanity low-numeric sentinels like `0x0000...d1a0`
    if bytes[..18].iter().all(|&b| b == 0) {
        return true;
    }
    if addr == address!("0xdead00000000000000000000000000000000beef")
        || addr == address!("0x000000000000000000000000000000000000dead")
    {
        return true;
    }
    false
}

/// Returns `true` for sequential example addresses like `0x1000...0001` that are allowed in
/// offline replay/shadow example configs but MUST NEVER be used in live custody.
fn is_example_sequential_placeholder(addr: Address) -> bool {
    addr.as_slice()[1..18].iter().all(|&b| b == 0)
}

impl Default for DlnEvmFillerConfig {
    fn default() -> Self {
        Self {
            filler_wallet: Address::ZERO,
            unlock_authority: Address::ZERO,
            unlock_beneficiary: Address::ZERO,
            hedge_venue: default_hedge_venue(),
            min_order_notional_usd_e8: default_min_order_notional_usd_e8(),
            min_net_profit_usd_e8: default_min_net_profit_usd_e8(),
            min_net_profit_bps: default_min_net_profit_bps(),
            cex_hedge_cost_bps: default_cex_hedge_cost_bps(),
            cex_hedge_collar_bps: default_cex_hedge_collar_bps(),
            rebalance_reserve_bps: default_rebalance_reserve_bps(),
            max_cex_price_age_ns: default_max_cex_price_age_ns(),
            max_stable_depeg_bps: default_max_stable_depeg_bps(),
            reorg_shield_notional_usd_e8: default_reorg_shield_notional_usd_e8(),
            fast_chain_confirmations: default_fast_chain_confirmations(),
            reorg_chain_large_ticket_confirmations: default_reorg_chain_large_ticket_confirmations(
            ),
            max_unfinalized_exposure_usd_e8: default_max_unfinalized_exposure_usd_e8(),
            require_finalized_block: false,
            unlock_batch_target: default_unlock_batch_target(),
            unlock_batch_count_trigger: default_unlock_batch_count_trigger(),
            unlock_locked_capital_pct: default_unlock_locked_capital_pct(),
            unlock_max_age_s: default_unlock_max_age_s(),
            min_unlock_retry_interval_ns: default_min_unlock_retry_interval_ns(),
            max_hedge_retries: default_max_hedge_retries(),
            default_corridor_budget_usd_e8: default_corridor_budget_usd_e8(),
            corridor_budgets_usd_e8: BTreeMap::new(),
            max_valid_blocks_ahead: default_max_valid_blocks_ahead(),
            fulfill_gas_limit: default_fulfill_gas_limit(),
            batch_unlock_base_gas: default_batch_unlock_base_gas(),
            batch_unlock_per_order_gas: default_batch_unlock_per_order_gas(),
            max_pending_finality_orders: default_max_pending_finality_orders(),
            max_tracked_orders: default_max_tracked_orders(),
            max_pending_order_age_s: default_max_pending_order_age_s(),
            tokens: canonical_six_chain_token_allowlist(),
            chain_configs: default_chain_gas_gate_configs(),
        }
    }
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum DlnFillerConfigError {
    #[error("invalid dln_evm_filler config: {0}")]
    Invalid(String),
}

impl DlnEvmFillerConfig {
    pub fn validate(&self) -> Result<(), DlnFillerConfigError> {
        if is_placeholder_address(self.filler_wallet) {
            return Err(DlnFillerConfigError::Invalid(format!(
                "filler_wallet ({}) must not be zero or a placeholder address",
                self.filler_wallet
            )));
        }
        if is_placeholder_address(self.unlock_authority) {
            return Err(DlnFillerConfigError::Invalid(format!(
                "unlock_authority ({}) must not be zero or a placeholder address",
                self.unlock_authority
            )));
        }
        if is_placeholder_address(self.unlock_beneficiary) {
            return Err(DlnFillerConfigError::Invalid(format!(
                "unlock_beneficiary ({}) must not be zero or a placeholder address",
                self.unlock_beneficiary
            )));
        }
        if self.unlock_authority != self.filler_wallet {
            return Err(DlnFillerConfigError::Invalid(format!(
                "unlock_authority ({}) must equal filler_wallet ({}) because DlnDestination._prepareOrderStateForUnlock requires takerAddress == msg.sender",
                self.unlock_authority, self.filler_wallet
            )));
        }
        if self.min_order_notional_usd_e8 <= 0 {
            return Err(DlnFillerConfigError::Invalid(
                "min_order_notional_usd_e8 must be > 0".into(),
            ));
        }
        if self.min_net_profit_usd_e8 < 0 {
            return Err(DlnFillerConfigError::Invalid(
                "min_net_profit_usd_e8 must be >= 0".into(),
            ));
        }
        if self.max_unfinalized_exposure_usd_e8 <= 0 {
            return Err(DlnFillerConfigError::Invalid(
                "max_unfinalized_exposure_usd_e8 must be > 0".into(),
            ));
        }
        if self.unlock_batch_target == 0
            || (self.unlock_batch_target as usize) > MAX_BATCH_EVM_UNLOCK_ORDERS
        {
            return Err(DlnFillerConfigError::Invalid(format!(
                "unlock_batch_target must be in 1..={MAX_BATCH_EVM_UNLOCK_ORDERS}"
            )));
        }
        if self.unlock_batch_count_trigger == 0
            || self.unlock_batch_count_trigger > MAX_BATCH_EVM_UNLOCK_ORDERS
        {
            return Err(DlnFillerConfigError::Invalid(format!(
                "unlock_batch_count_trigger must be in 1..={MAX_BATCH_EVM_UNLOCK_ORDERS}"
            )));
        }
        if self.unlock_locked_capital_pct == 0 || self.unlock_locked_capital_pct > 100 {
            return Err(DlnFillerConfigError::Invalid(
                "unlock_locked_capital_pct must be in 1..=100".into(),
            ));
        }
        if self.default_corridor_budget_usd_e8 <= 0 {
            return Err(DlnFillerConfigError::Invalid(
                "default_corridor_budget_usd_e8 must be > 0".into(),
            ));
        }
        if self.max_cex_price_age_ns == 0 {
            return Err(DlnFillerConfigError::Invalid(
                "max_cex_price_age_ns must be > 0".into(),
            ));
        }
        if self.max_pending_finality_orders == 0 || self.max_tracked_orders == 0 {
            return Err(DlnFillerConfigError::Invalid(
                "max_pending_finality_orders and max_tracked_orders must be > 0".into(),
            ));
        }
        if self.min_unlock_retry_interval_ns == 0 {
            return Err(DlnFillerConfigError::Invalid(
                "min_unlock_retry_interval_ns must be > 0".into(),
            ));
        }
        for &chain in &DLN_PHASE1_CHAINS {
            let Some(cc) = self.chain_configs.get(&chain) else {
                return Err(DlnFillerConfigError::Invalid(format!(
                    "missing chain_configs entry for Phase-1 chain {chain}"
                )));
            };
            if cc.unlock_execution_fee_wei == 0 {
                return Err(DlnFillerConfigError::Invalid(format!(
                    "chain {chain} unlock_execution_fee_wei must be > 0 so source-chain keepers execute claimBatchUnlock"
                )));
            }
            if cc.claim_gas_limit == 0 {
                return Err(DlnFillerConfigError::Invalid(format!(
                    "chain {chain} claim_gas_limit must be > 0"
                )));
            }
        }
        if self.tokens.is_empty() {
            return Err(DlnFillerConfigError::Invalid(
                "token allowlist must not be empty".into(),
            ));
        }
        for tok in &self.tokens {
            let _ = tok.to_token_meta()?;
            if tok.is_fee_on_transfer || tok.is_rebasing {
                return Err(DlnFillerConfigError::Invalid(format!(
                    "token {} on {} cannot be fee-on-transfer or rebasing",
                    tok.symbol, tok.chain
                )));
            }
        }
        Ok(())
    }

    /// Strict pre-flight validation required before any live execution (C-C):
    /// - Runs full `validate()` (rejecting zero, repeated-byte, precompile, and all 10 Hardhat/Anvil dev addresses)
    /// - Rejects sequential example placeholders (such as `0x1000...0001`)
    /// - Enforces `unlock_beneficiary == filler_wallet` so unlocked principal can NEVER be diverted.
    pub fn validate_for_live(&self) -> Result<(), DlnFillerConfigError> {
        self.validate()?;
        for (name, addr) in [
            ("filler_wallet", self.filler_wallet),
            ("unlock_authority", self.unlock_authority),
            ("unlock_beneficiary", self.unlock_beneficiary),
        ] {
            if is_example_sequential_placeholder(addr) {
                return Err(DlnFillerConfigError::Invalid(format!(
                    "{name} ({addr}) is an example placeholder address and cannot be used live"
                )));
            }
        }
        if self.unlock_beneficiary != self.filler_wallet {
            return Err(DlnFillerConfigError::Invalid(format!(
                "unlock_beneficiary ({}) must equal filler_wallet ({}) in live mode so unlocked principal can never be diverted",
                self.unlock_beneficiary, self.filler_wallet
            )));
        }
        Ok(())
    }
}

/// Verified canonical token allowlist across Arbitrum, Base, BSC, Polygon, Avalanche, and HyperEVM
/// (`USDC`, `USDT`, `USD₮0`, `WETH`/`ETH`, `WBTC`, `HYPE`, `AVAX`, `BNB`).
pub fn canonical_six_chain_token_allowlist() -> Vec<AllowlistedTokenConfig> {
    let tok = |chain: ChainId,
               addr: Address,
               symbol: &str,
               decimals: u8,
               asset_kind: DlnAssetKind,
               is_native: bool| AllowlistedTokenConfig {
        chain,
        address: addr,
        symbol: symbol.to_string(),
        decimals,
        asset_kind,
        is_native,
        is_fee_on_transfer: false,
        is_rebasing: false,
    };

    vec![
        // Arbitrum (42161)
        tok(
            ChainId::Arbitrum,
            address!("0xaf88d065e77c8cc2239327c5edb3a432268e5831"),
            "USDC",
            6,
            DlnAssetKind::StableUsd,
            false,
        ),
        tok(
            ChainId::Arbitrum,
            address!("0xfd086bc7cd5c481dcc9c85ebe478a1c0b69fcbb9"),
            "USD₮0",
            6,
            DlnAssetKind::StableUsd,
            false,
        ),
        tok(
            ChainId::Arbitrum,
            Address::ZERO,
            "ETH",
            18,
            DlnAssetKind::Eth,
            true,
        ),
        tok(
            ChainId::Arbitrum,
            address!("0x82af49447d8a07e3bd95bd0d56f35241523fbab1"),
            "WETH",
            18,
            DlnAssetKind::Eth,
            false,
        ),
        tok(
            ChainId::Arbitrum,
            address!("0x2f2a2543b76a4166549f7aab2e75bef0aefc5b0f"),
            "WBTC",
            8,
            DlnAssetKind::Btc,
            false,
        ),
        // Base (8453)
        tok(
            ChainId::Base,
            address!("0x833589fcd6edb6e08f4c7c32d4f71b54bda02913"),
            "USDC",
            6,
            DlnAssetKind::StableUsd,
            false,
        ),
        tok(
            ChainId::Base,
            address!("0xfde4c96c8593536e31f229ea8f37b2ada2699bb2"),
            "USDT",
            6,
            DlnAssetKind::StableUsd,
            false,
        ),
        tok(
            ChainId::Base,
            Address::ZERO,
            "ETH",
            18,
            DlnAssetKind::Eth,
            true,
        ),
        tok(
            ChainId::Base,
            address!("0x4200000000000000000000000000000000000006"),
            "WETH",
            18,
            DlnAssetKind::Eth,
            false,
        ),
        tok(
            ChainId::Base,
            address!("0x0555e30da8f98308edb960aa94c0db47230d2b9c"),
            "WBTC",
            8,
            DlnAssetKind::Btc,
            false,
        ),
        // BSC (56) — note canonical Binance-Peg USDC & USDT are 18 decimals!
        tok(
            ChainId::Bsc,
            address!("0x8ac76a51cc950d9822d68b83fe1ad97b32cd580d"),
            "USDC",
            18,
            DlnAssetKind::StableUsd,
            false,
        ),
        tok(
            ChainId::Bsc,
            address!("0x55d398326f99059ff775485246999027b3197955"),
            "USDT",
            18,
            DlnAssetKind::StableUsd,
            false,
        ),
        tok(
            ChainId::Bsc,
            Address::ZERO,
            "BNB",
            18,
            DlnAssetKind::Bnb,
            true,
        ),
        tok(
            ChainId::Bsc,
            address!("0xbb4cdb9cbd36b01bd1cbaebf2de08d9173bc095c"),
            "WBNB",
            18,
            DlnAssetKind::Bnb,
            false,
        ),
        tok(
            ChainId::Bsc,
            address!("0x2170ed0880ac9a755fd29b2688956bd959f933f8"),
            "WETH",
            18,
            DlnAssetKind::Eth,
            false,
        ),
        tok(
            ChainId::Bsc,
            address!("0x7130d2a12b9bcbfae4f2634d864a1df1ce3ead9c"),
            "WBTC",
            18,
            DlnAssetKind::Btc,
            false,
        ),
        // Polygon (137)
        tok(
            ChainId::Polygon,
            address!("0x3c499c542cef5e3811e1192ce70d8cc03d5c3359"),
            "USDC",
            6,
            DlnAssetKind::StableUsd,
            false,
        ),
        tok(
            ChainId::Polygon,
            address!("0xc2132d05d31c914a87c6611c10748aeb04b58e8f"),
            "USD₮0",
            6,
            DlnAssetKind::StableUsd,
            false,
        ),
        tok(
            ChainId::Polygon,
            address!("0x7ceb23fd6bc0add59e62ac25578270cff1b9f619"),
            "WETH",
            18,
            DlnAssetKind::Eth,
            false,
        ),
        tok(
            ChainId::Polygon,
            address!("0x1bfd67037b42cf73acf2047067bd4f2c47d9bfd6"),
            "WBTC",
            8,
            DlnAssetKind::Btc,
            false,
        ),
        // Avalanche (43114)
        tok(
            ChainId::Avalanche,
            address!("0xb97ef9ef8734c71904d8002f8b6bc66dd9c48a6e"),
            "USDC",
            6,
            DlnAssetKind::StableUsd,
            false,
        ),
        tok(
            ChainId::Avalanche,
            address!("0x9702230a8ea53601f5cd2dc00fdbc13d4df4a8c7"),
            "USDT",
            6,
            DlnAssetKind::StableUsd,
            false,
        ),
        tok(
            ChainId::Avalanche,
            Address::ZERO,
            "AVAX",
            18,
            DlnAssetKind::Avax,
            true,
        ),
        tok(
            ChainId::Avalanche,
            address!("0xb31f66aa3c1e785363f0875a1b74e27b85fd66c7"),
            "WAVAX",
            18,
            DlnAssetKind::Avax,
            false,
        ),
        tok(
            ChainId::Avalanche,
            address!("0x49d5c2bdffac6ce2bfdb6640f4f80f226bc10bab"),
            "WETH",
            18,
            DlnAssetKind::Eth,
            false,
        ),
        tok(
            ChainId::Avalanche,
            address!("0x152b9d0fdc40c096757f570a51e494bd4b943e50"),
            "WBTC",
            8,
            DlnAssetKind::Btc,
            false,
        ),
        // HyperEVM (999 / DLN 100000022)
        tok(
            ChainId::HyperEvm,
            address!("0xb88339cb7199b77e23db6e890353e22632ba630f"),
            "USDC",
            6,
            DlnAssetKind::StableUsd,
            false,
        ),
        tok(
            ChainId::HyperEvm,
            address!("0xb8ce59fc3717ada4c02eadf9682a9e934f625ebb"),
            "USD₮0",
            6,
            DlnAssetKind::StableUsd,
            false,
        ),
        tok(
            ChainId::HyperEvm,
            Address::ZERO,
            "HYPE",
            18,
            DlnAssetKind::Hype,
            true,
        ),
        tok(
            ChainId::HyperEvm,
            address!("0x5555555555555555555555555555555555555555"),
            "WHYPE",
            18,
            DlnAssetKind::Hype,
            false,
        ),
        tok(
            ChainId::HyperEvm,
            address!("0xbe6727b535545c67d5caa73dea54865b92cf7907"),
            "WETH",
            18,
            DlnAssetKind::Eth,
            false,
        ),
        tok(
            ChainId::HyperEvm,
            address!("0x9fdbda0a5e284c32744d2f17ee5c74b284993463"),
            "WBTC",
            8,
            DlnAssetKind::Btc,
            false,
        ),
    ]
}

/// Verified Wave-2 default gas, relayer execution fee, and broadcast settings for all 6 Phase-1 chains.
///
/// Note: `deBridgeGate.globalFixedNativeFee()` and native token USD prices are NEVER hardcoded here;
/// both must be observed live via Multicall3 (`TAG_GATE_FIXED_NATIVE_FEE`) and fresh CEX ticks.
pub fn default_chain_gas_gate_configs() -> BTreeMap<ChainId, ChainGasGateConfig> {
    let mut map = BTreeMap::new();
    map.insert(
        ChainId::Arbitrum,
        ChainGasGateConfig {
            unlock_execution_fee_wei: 200_000_000_000_000, // 0.0002 ETH relayer fee
            claim_gas_limit: default_claim_gas_limit(),
            default_base_fee_wei: 100_000_000, // 0.1 gwei
            max_priority_fee_wei: 10_000_000,  // 0.01 gwei
            l1_data_fee_wei: 20_000_000_000_000, // 0.00002 ETH
            broadcast_mode: BroadcastMode::PublicFanout,
        },
    );
    map.insert(
        ChainId::Base,
        ChainGasGateConfig {
            unlock_execution_fee_wei: 200_000_000_000_000, // 0.0002 ETH relayer fee
            claim_gas_limit: default_claim_gas_limit(),
            default_base_fee_wei: 50_000_000, // 0.05 gwei
            max_priority_fee_wei: 10_000_000, // 0.01 gwei
            l1_data_fee_wei: 10_000_000_000_000, // 0.00001 ETH
            broadcast_mode: BroadcastMode::PublicFanout,
        },
    );
    map.insert(
        ChainId::Bsc,
        ChainGasGateConfig {
            unlock_execution_fee_wei: 1_000_000_000_000_000, // 0.001 BNB relayer fee
            claim_gas_limit: default_claim_gas_limit(),
            default_base_fee_wei: 1_000_000_000, // 1 gwei
            max_priority_fee_wei: 100_000_000,   // 0.1 gwei
            l1_data_fee_wei: 0,
            broadcast_mode: BroadcastMode::MevProtectOnly,
        },
    );
    map.insert(
        ChainId::Polygon,
        ChainGasGateConfig {
            unlock_execution_fee_wei: 100_000_000_000_000_000, // 0.1 POL relayer fee
            claim_gas_limit: default_claim_gas_limit(),
            default_base_fee_wei: 40_000_000_000, // 40 gwei
            max_priority_fee_wei: 30_000_000_000, // 30 gwei
            l1_data_fee_wei: 0,
            broadcast_mode: BroadcastMode::MevProtectOnly,
        },
    );
    map.insert(
        ChainId::Avalanche,
        ChainGasGateConfig {
            unlock_execution_fee_wei: 20_000_000_000_000_000, // 0.02 AVAX relayer fee
            claim_gas_limit: default_claim_gas_limit(),
            default_base_fee_wei: 25_000_000_000, // 25 gwei
            max_priority_fee_wei: 2_000_000_000,  // 2 gwei
            l1_data_fee_wei: 0,
            broadcast_mode: BroadcastMode::MevProtectOnly,
        },
    );
    map.insert(
        ChainId::HyperEvm,
        ChainGasGateConfig {
            unlock_execution_fee_wei: 10_000_000_000_000_000, // 0.01 HYPE relayer fee
            claim_gas_limit: default_claim_gas_limit(),
            default_base_fee_wei: 1_000_000_000, // 1 gwei
            max_priority_fee_wei: 100_000_000,   // 0.1 gwei
            l1_data_fee_wei: 0,
            broadcast_mode: BroadcastMode::PublicFanout,
        },
    );
    map
}

/// Deterministic counters for every decision, rejection, reorg, and recovery path (zero silent drops).
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct DlnFillerStats {
    pub orders_evaluated: u64,
    pub orders_filled: u64,
    pub fills_confirmed: u64,
    pub fills_failed: u64,
    pub cex_hedges_emitted: u64,
    pub cex_hedges_confirmed: u64,
    pub cex_hedges_failed: u64,
    pub batch_unlocks_emitted: u64,
    pub batch_unlocks_confirmed: u64,
    pub batch_unlocks_failed_requeued: u64,
    pub orders_unlocked_total: u64,
    pub orders_unlocked_confirmed: u64,
    pub queued_for_finality: u64,
    pub deferred_missing_dst_head: u64,
    pub unlock_deferred_missing_head: u64,
    pub reorgs_detected: u64,
    pub dropped_reorged_orders: u64,
    pub rejected_unsupported_chain: u64,
    pub rejected_restricted_taker: u64,
    pub rejected_external_call: u64,
    pub rejected_already_taken: u64,
    pub rejected_unlisted_token: u64,
    pub rejected_stale_cex_price: u64,
    pub rejected_missing_gate_fee: u64,
    pub rejected_stable_depeg: u64,
    pub rejected_dust: u64,
    pub rejected_below_profit_floor: u64,
    pub rejected_invalid_order_data: u64,
    pub rejected_order_id_mismatch: u64,
    pub rejected_unverified_source_block: u64,
    pub rejected_unfinalized_exposure_cap: u64,
    pub rejected_pending_fills_full: u64,
    pub duplicate_unlock_ignored: u64,
    pub unmatched_outcomes: u64,
    pub dropped_expired_finality: u64,
    pub dropped_queue_overflow: u64,
}

#[derive(Debug, Clone, Copy)]
struct CexMidQuote {
    price_e8: i64,
    recv_mono_ns: u64,
}

#[derive(Debug, Clone, Copy)]
struct ChainHeadState {
    block_number: u64,
    block_hash: B256,
    base_fee_wei: Wei,
    block_timestamp_s: u64,
}

#[derive(Debug, Clone)]
struct CandidateOrder {
    order_id: B256,
    src_chain: ChainId,
    dst_chain: ChainId,
    give_token: Address,
    give_amount: RawAmount,
    take_token: Address,
    take_amount: RawAmount,
    allowed_taker_dst: Option<Address>,
    has_external_call: bool,
    origin_block: u64,
    origin_block_hash: B256,
    raw_order_data: Bytes,
}

#[derive(Debug, Clone)]
struct PendingFinalityEntry {
    candidate: CandidateOrder,
    required_confirmations: u64,
    queued_mono_ns: u64,
    missing_dst_head_logged: bool,
}

/// Parameters for a post-fill CEX/Hyperliquid perp delta hedge, emitted ONLY after the
/// corresponding `fulfillOrder` EVM tx confirms on-chain (H5).
#[derive(Debug, Clone)]
struct PendingHedgeSpec {
    order_id: B256,
    asset: DlnAssetKind,
    side: Side,
    raw_amount: RawAmount,
    decimals: u8,
    fill_ref_price_e8: i64,
    attempt: u32,
}

/// In-flight `fulfillOrder` EVM transaction tracked strictly by its unique `intent_id` (C6).
#[derive(Debug, Clone)]
struct PendingFill {
    order_id: B256,
    src_chain: ChainId,
    dst_chain: ChainId,
    origin_block: u64,
    locked_capital_usd_e8: UsdE8,
    filled_ts_s: u64,
    pending_hedges: Vec<PendingHedgeSpec>,
}

/// Confirmed fill waiting in a corridor's `Unclaimed` queue for `sendBatchEvmUnlock`.
#[derive(Debug, Clone)]
struct ConfirmedUnlockEntry {
    order_id: B256,
    origin_block: u64,
    locked_capital_usd_e8: UsdE8,
    filled_ts_s: u64,
}

/// In-flight `sendBatchEvmUnlock` tx holding entries in `UnlockPending(intent_id)` state until
/// `on_tx_outcome` confirms (permanent removal) or fails/rejects (returned to `Unclaimed`).
#[derive(Debug, Clone)]
struct PendingUnlockBatch {
    src_chain: ChainId,
    dst_chain: ChainId,
    entries: Vec<ConfirmedUnlockEntry>,
}

#[derive(Debug, Default, Clone)]
struct CorridorUnlockQueue {
    entries: VecDeque<ConfirmedUnlockEntry>,
    total_locked_usd_e8: UsdE8,
}

#[derive(Debug, Deserialize)]
struct CustomOrderTakenPayload {
    order_id: B256,
    #[serde(default = "default_taken_status")]
    status: u8,
}

const fn default_taken_status() -> u8 {
    1
}

#[derive(Debug, Deserialize)]
struct CustomFillConfirmedPayload {
    order_id: B256,
    src_chain: ChainId,
    dst_chain: ChainId,
    locked_capital_usd_e8: i128,
    #[serde(default)]
    origin_block: u64,
    filled_ts_s: u64,
}

#[derive(Debug, Deserialize)]
struct CustomFinalizedBlockPayload {
    finalized_block: u64,
}

#[derive(Debug, Deserialize)]
struct CustomOrderReorgedPayload {
    order_id: Option<B256>,
    block_hash: Option<B256>,
}

/// Strategy 4: deBridge DLN Pure-EVM 6-Chain Cross-Chain & Cross-Asset Intent Filler.
#[derive(Debug)]
pub struct DlnEvmFiller {
    cfg: DlnEvmFillerConfig,
    allowlist: HashMap<(ChainId, Address), AllowlistedTokenConfig>,
    symbol_to_asset: HashMap<SymbolId, DlnAssetKind>,
    asset_to_symbol: HashMap<DlnAssetKind, SymbolId>,
    read_specs_by_chain: BTreeMap<ChainId, Vec<MulticallReadSpec>>,
    chain_heads: BTreeMap<ChainId, ChainHeadState>,
    chain_block_hashes: BTreeMap<ChainId, BTreeMap<u64, B256>>,
    chain_finalized_blocks: BTreeMap<ChainId, u64>,
    gate_fees_wei: BTreeMap<ChainId, Wei>,
    cex_quotes: HashMap<DlnAssetKind, CexMidQuote>,
    oracle_prices: HashMap<(ChainId, Address), (i64, u64)>,
    taken_or_filled_orders: HashMap<B256, ()>,
    taken_order_ring: VecDeque<B256>,
    pending_take_order_tags: HashMap<u32, B256>,
    next_take_order_tag: u32,
    pending_finality: VecDeque<PendingFinalityEntry>,
    pending_fills: HashMap<u64, PendingFill>,
    pending_unlocks: HashMap<u64, PendingUnlockBatch>,
    pending_hedge_intents: HashMap<u64, PendingHedgeSpec>,
    ready_hedges: VecDeque<PendingHedgeSpec>,
    confirmed_unlocks: BTreeMap<(ChainId, ChainId), CorridorUnlockQueue>,
    last_failed_unlock_mono_ns: BTreeMap<(ChainId, ChainId), u64>,
    last_event_mono_ns: u64,
    unlock_tracked_orders: HashSet<B256>,
    unlocked_orders: HashSet<B256>,
    unlocked_order_ring: VecDeque<B256>,
    next_intent_id: u64,
    stats: DlnFillerStats,
}

impl DlnEvmFiller {
    pub fn new(mut cfg: DlnEvmFillerConfig) -> Result<Self, DlnFillerConfigError> {
        // Fill any omitted chain configs from verified defaults.
        for (chain, def) in default_chain_gas_gate_configs() {
            cfg.chain_configs.entry(chain).or_insert(def);
        }
        if cfg.tokens.is_empty() {
            cfg.tokens = canonical_six_chain_token_allowlist();
        }
        cfg.validate()?;

        let mut allowlist = HashMap::with_capacity(cfg.tokens.len());
        for tok in &cfg.tokens {
            allowlist.insert((tok.chain, tok.address), tok.clone());
        }

        let reg = dln_symbol_registry();
        let mut symbol_to_asset = HashMap::new();
        let mut asset_to_symbol = HashMap::new();
        for asset in [
            DlnAssetKind::Eth,
            DlnAssetKind::Btc,
            DlnAssetKind::Bnb,
            DlnAssetKind::Avax,
            DlnAssetKind::Hype,
            DlnAssetKind::Pol,
        ] {
            if let Some(sym_name) = asset.canonical_cex_symbol()
                && let Some(sym_id) = reg.get(sym_name)
            {
                symbol_to_asset.insert(sym_id, asset);
                asset_to_symbol.insert(asset, sym_id);
            }
        }

        let fee_cd = encode_global_fixed_native_fee_calldata();
        let mut read_specs_by_chain = BTreeMap::new();
        for chain in DLN_PHASE1_CHAINS {
            if let Some(gate) = debridge_gate_address(chain) {
                read_specs_by_chain.insert(
                    chain,
                    vec![MulticallReadSpec {
                        tag: TAG_GATE_FIXED_NATIVE_FEE,
                        target: gate,
                        allow_failure: true,
                        calldata: fee_cd.clone(),
                    }],
                );
            }
        }

        let pending_cap = cfg.max_pending_finality_orders;
        let tracked_cap = cfg.max_tracked_orders;

        Ok(Self {
            cfg,
            allowlist,
            symbol_to_asset,
            asset_to_symbol,
            read_specs_by_chain,
            chain_heads: BTreeMap::new(),
            chain_block_hashes: BTreeMap::new(),
            chain_finalized_blocks: BTreeMap::new(),
            // Live-only gate fees: populated strictly from Multicall3 `TAG_GATE_FIXED_NATIVE_FEE`.
            gate_fees_wei: BTreeMap::new(),
            cex_quotes: HashMap::new(),
            oracle_prices: HashMap::new(),
            taken_or_filled_orders: HashMap::with_capacity(tracked_cap.min(1024)),
            taken_order_ring: VecDeque::with_capacity(tracked_cap.min(1024)),
            pending_take_order_tags: HashMap::new(),
            next_take_order_tag: TAG_TAKE_ORDER_BASE,
            pending_finality: VecDeque::with_capacity(pending_cap.min(256)),
            pending_fills: HashMap::with_capacity(pending_cap.min(256)),
            pending_unlocks: HashMap::new(),
            pending_hedge_intents: HashMap::new(),
            ready_hedges: VecDeque::new(),
            confirmed_unlocks: BTreeMap::new(),
            last_failed_unlock_mono_ns: BTreeMap::new(),
            last_event_mono_ns: 0,
            unlock_tracked_orders: HashSet::new(),
            unlocked_orders: HashSet::with_capacity(tracked_cap.min(1024)),
            unlocked_order_ring: VecDeque::with_capacity(tracked_cap.min(1024)),
            next_intent_id: 1,
            stats: DlnFillerStats::default(),
        })
    }

    #[inline]
    fn alloc_intent_id(&mut self) -> u64 {
        let id = self.next_intent_id;
        self.next_intent_id = self.next_intent_id.saturating_add(1).max(1);
        id
    }

    #[inline]
    pub fn stats(&self) -> &DlnFillerStats {
        &self.stats
    }

    #[inline]
    pub fn pending_finality_len(&self) -> usize {
        self.pending_finality.len()
    }

    #[inline]
    pub fn pending_fills_len(&self) -> usize {
        self.pending_fills.len()
    }

    #[inline]
    pub fn pending_unlocks_len(&self) -> usize {
        self.pending_unlocks.len()
    }

    #[inline]
    pub fn pending_unlock_orders_len(&self) -> usize {
        self.pending_unlocks
            .values()
            .map(|b| b.entries.len())
            .sum()
    }

    #[inline]
    pub fn ready_hedges_len(&self) -> usize {
        self.ready_hedges.len()
    }

    #[inline]
    pub fn corridor_unclaimed_count(&self, src_chain: ChainId, dst_chain: ChainId) -> usize {
        self.confirmed_unlocks
            .get(&(src_chain, dst_chain))
            .map_or(0, |q| q.entries.len())
    }

    #[inline]
    pub fn corridor_locked_capital_usd_e8(&self, src_chain: ChainId, dst_chain: ChainId) -> UsdE8 {
        self.confirmed_unlocks
            .get(&(src_chain, dst_chain))
            .map_or(UsdE8::ZERO, |q| q.total_locked_usd_e8)
    }

    /// Registers a `DlnDestination.takeOrders(order_id)` Multicall3 read spec so its
    /// `StateUpdate::RawCallResult` correlates back to `order_id` and marks already-taken orders.
    pub fn register_take_order_read_spec(&mut self, order_id: B256) -> MulticallReadSpec {
        let tag = self.next_take_order_tag;
        self.next_take_order_tag = self
            .next_take_order_tag
            .checked_add(1)
            .unwrap_or(TAG_TAKE_ORDER_BASE);
        if self.next_take_order_tag < TAG_TAKE_ORDER_BASE {
            self.next_take_order_tag = TAG_TAKE_ORDER_BASE;
        }
        if self.pending_take_order_tags.len() >= self.cfg.max_tracked_orders {
            self.pending_take_order_tags.clear();
            self.stats.dropped_queue_overflow += 1;
        }
        self.pending_take_order_tags.insert(tag, order_id);
        MulticallReadSpec {
            tag,
            target: DLN_DESTINATION_ADDRESS,
            allow_failure: true,
            calldata: encode_take_orders_calldata(order_id),
        }
    }

    /// Marks an `order_id` as already taken on-chain and evicts it from `pending_finality`.
    pub fn mark_order_taken(&mut self, order_id: B256) {
        self.record_tracked_order(order_id);
        self.pending_finality
            .retain(|entry| entry.candidate.order_id != order_id);
    }

    /// Directly registers a confirmed fill for unlock scheduling (deduplicated!).
    ///
    /// Returns `true` if newly queued as `Unclaimed`, `false` if already queued, pending unlock,
    /// or previously confirmed unlocked.
    pub fn record_confirmed_fill_for_unlock(
        &mut self,
        order_id: B256,
        src_chain: ChainId,
        dst_chain: ChainId,
        locked_capital_usd_e8: UsdE8,
        origin_block: u64,
        filled_ts_s: u64,
    ) -> bool {
        self.record_tracked_order(order_id);
        if self.unlock_tracked_orders.contains(&order_id) || self.unlocked_orders.contains(&order_id)
        {
            self.stats.duplicate_unlock_ignored += 1;
            return false;
        }
        self.unlock_tracked_orders.insert(order_id);
        let q = self
            .confirmed_unlocks
            .entry((src_chain, dst_chain))
            .or_default();
        q.entries.push_back(ConfirmedUnlockEntry {
            order_id,
            origin_block,
            locked_capital_usd_e8,
            filled_ts_s,
        });
        q.total_locked_usd_e8 = UsdE8(
            q.total_locked_usd_e8
                .0
                .saturating_add(locked_capital_usd_e8.0.max(0)),
        );
        true
    }

    /// Drains all confirmed post-fill hedge intents ready for emission into `out`.
    ///
    /// Automatically invoked at the start of every `on_event`, and exposed publicly for callers
    /// that want immediate emission right after `on_tx_outcome` confirms a fill.
    pub fn drain_ready_hedges(&mut self, now_mono_ns: u64, out: &mut Vec<DefiIntent>) {
        while let Some(spec) = self.ready_hedges.pop_front() {
            let mid_price_e8 = self
                .resolve_fresh_asset_price_e8(spec.asset, now_mono_ns)
                .unwrap_or_else(|| {
                    warn!(
                        order_id = %spec.order_id,
                        asset = ?spec.asset,
                        "dln_evm_filler CEX quote stale at post-fill hedge time; hedging with confirmed fill reference price"
                    );
                    spec.fill_ref_price_e8
                });
            if let Some((hedge_intent_id, intent)) =
                self.build_hedge_intent(&spec, mid_price_e8, now_mono_ns)
            {
                self.pending_hedge_intents.insert(hedge_intent_id, spec);
                out.push(intent);
                self.stats.cex_hedges_emitted += 1;
            }
        }
    }

    fn record_tracked_order(&mut self, order_id: B256) {
        if self.taken_or_filled_orders.contains_key(&order_id) {
            return;
        }
        if self.taken_order_ring.len() >= self.cfg.max_tracked_orders
            && let Some(evicted) = self.taken_order_ring.pop_front()
        {
            self.taken_or_filled_orders.remove(&evicted);
        }
        self.taken_order_ring.push_back(order_id);
        self.taken_or_filled_orders.insert(order_id, ());
    }

    fn record_unlocked_order(&mut self, order_id: B256) {
        self.unlock_tracked_orders.remove(&order_id);
        if self.unlocked_orders.contains(&order_id) {
            return;
        }
        if self.unlocked_order_ring.len() >= self.cfg.max_tracked_orders
            && let Some(evicted) = self.unlocked_order_ring.pop_front()
        {
            self.unlocked_orders.remove(&evicted);
        }
        self.unlocked_order_ring.push_back(order_id);
        self.unlocked_orders.insert(order_id);
    }

    fn record_block_hash(&mut self, chain: ChainId, block_number: u64, block_hash: B256) {
        if block_number == 0 || block_hash == B256::ZERO {
            return;
        }
        let history = self.chain_block_hashes.entry(chain).or_default();
        history.insert(block_number, block_hash);
        while history.len() > MAX_BLOCK_HASH_HISTORY {
            if let Some(&oldest) = history.keys().next() {
                history.remove(&oldest);
            } else {
                break;
            }
        }
    }

    fn purge_reorged_pending_orders(&mut self, chain: ChainId, fork_block: u64) {
        let mut dropped = 0u64;
        let history = self.chain_block_hashes.get(&chain);
        self.pending_finality.retain(|entry| {
            if entry.candidate.src_chain != chain {
                return true;
            }
            let invalidated_height = entry.candidate.origin_block >= fork_block;
            let mismatched_hash = history
                .and_then(|h| h.get(&entry.candidate.origin_block))
                .is_some_and(|&canon| canon != entry.candidate.origin_block_hash);
            if invalidated_height || mismatched_hash {
                dropped += 1;
                false
            } else {
                true
            }
        });
        if dropped > 0 {
            self.stats.dropped_reorged_orders += dropped;
            warn!(
                chain = %chain,
                fork_block,
                dropped,
                "dln_evm_filler purged reorged pending orders"
            );
        }
    }

    fn handle_new_head(&mut self, event: &DefiEvent, parent_hash: B256) {
        if event.block_number == 0 {
            return;
        }
        let mut reorg_fork_block: Option<u64> = None;

        if let Some(prev) = self.chain_heads.get(&event.chain).copied() {
            let replaced_block_hash = event.block_hash != B256::ZERO
                && self
                    .chain_block_hashes
                    .get(&event.chain)
                    .and_then(|h| h.get(&event.block_number))
                    .is_some_and(|&old_hash| old_hash != event.block_hash);
            if event.block_number < prev.block_number || replaced_block_hash {
                reorg_fork_block = Some(event.block_number);
            } else if event.block_number == prev.block_number.saturating_add(1)
                && parent_hash != B256::ZERO
                && prev.block_hash != B256::ZERO
                && parent_hash != prev.block_hash
            {
                reorg_fork_block = Some(prev.block_number);
            }
        }

        if let Some(fork_block) = reorg_fork_block {
            self.stats.reorgs_detected += 1;
            warn!(
                chain = %event.chain,
                block_number = event.block_number,
                block_hash = %event.block_hash,
                parent_hash = %parent_hash,
                fork_block,
                "dln_evm_filler detected source/chain reorg; invalidating forked blocks"
            );
            if let Some(history) = self.chain_block_hashes.get_mut(&event.chain) {
                history.retain(|&bn, _| bn < fork_block);
            }
            self.record_block_hash(event.chain, event.block_number, event.block_hash);
            self.purge_reorged_pending_orders(event.chain, fork_block);
            self.chain_heads.insert(
                event.chain,
                ChainHeadState {
                    block_number: event.block_number,
                    block_hash: event.block_hash,
                    base_fee_wei: event.base_fee_wei,
                    block_timestamp_s: event.block_timestamp_s,
                },
            );
            return;
        }

        self.record_block_hash(event.chain, event.block_number, event.block_hash);
        let entry = self
            .chain_heads
            .entry(event.chain)
            .or_insert(ChainHeadState {
                block_number: event.block_number,
                block_hash: event.block_hash,
                base_fee_wei: event.base_fee_wei,
                block_timestamp_s: event.block_timestamp_s,
            });
        if event.block_number >= entry.block_number {
            entry.block_number = event.block_number;
            if event.block_hash != B256::ZERO {
                entry.block_hash = event.block_hash;
            }
            if event.base_fee_wei.0 > 0 {
                entry.base_fee_wei = event.base_fee_wei;
            }
            if event.block_timestamp_s > 0 {
                entry.block_timestamp_s = event.block_timestamp_s;
            }
        }
    }

    fn ingest_cex_ref(&mut self, cex: &NormalizedEvent, outer_recv_mono_ns: u64) {
        let Some(&asset) = self.symbol_to_asset.get(&cex.symbol) else {
            return;
        };
        let price_e8 = match &cex.payload {
            MarketEvent::Bbo { bid_px, ask_px, .. } => {
                if *bid_px <= 0 || *ask_px <= 0 || *bid_px > *ask_px {
                    warn!(
                        symbol = %cex.symbol,
                        bid_px,
                        ask_px,
                        "dln_evm_filler ignoring invalid CEX BBO quote"
                    );
                    return;
                }
                // Overflow-safe integer midpoint: bid + (ask - bid) / 2
                *bid_px + (*ask_px - *bid_px) / 2
            }
            MarketEvent::Trade { price, .. } => {
                if *price <= 0 {
                    return;
                }
                *price
            }
            MarketEvent::MarkFunding { mark_px, .. } => {
                if *mark_px <= 0 {
                    return;
                }
                *mark_px
            }
            _ => return,
        };
        let recv_mono_ns = if cex.timings.wire_recv_mono_ns > 0 {
            cex.timings.wire_recv_mono_ns
        } else {
            outer_recv_mono_ns
        };
        self.cex_quotes.insert(
            asset,
            CexMidQuote {
                price_e8,
                recv_mono_ns,
            },
        );
    }

    fn ingest_state_batch(&mut self, chain: ChainId, updates: &[StateUpdate]) {
        for upd in updates {
            match upd {
                StateUpdate::RawCallResult {
                    tag,
                    target,
                    success: true,
                    return_data,
                } => {
                    if *tag == TAG_GATE_FIXED_NATIVE_FEE {
                        match decode_global_fixed_native_fee_return(return_data) {
                            Ok(fee_wei) => {
                                self.gate_fees_wei.insert(chain, fee_wei);
                            }
                            Err(err) => {
                                warn!(
                                    chain = %chain,
                                    error = %err,
                                    "dln_evm_filler failed to decode globalFixedNativeFee"
                                );
                            }
                        }
                    } else if *target == DLN_DESTINATION_ADDRESS && *tag >= TAG_TAKE_ORDER_BASE {
                        match decode_take_orders_return(return_data) {
                            Ok(take_state) => {
                                if let Some(order_id) = self.pending_take_order_tags.remove(tag)
                                    && take_state.is_already_taken()
                                {
                                    debug!(
                                        chain = %chain,
                                        order_id = %order_id,
                                        taker = %take_state.taker_address,
                                        status = ?take_state.status,
                                        "dln_evm_filler marking order taken from takeOrders multicall"
                                    );
                                    self.mark_order_taken(order_id);
                                }
                            }
                            Err(err) => {
                                warn!(
                                    chain = %chain,
                                    tag,
                                    error = %err,
                                    "dln_evm_filler failed to decode takeOrders multicall result"
                                );
                            }
                        }
                    }
                }
                StateUpdate::OraclePrice {
                    asset,
                    price_e8,
                    updated_at_s,
                    ..
                } => {
                    if *price_e8 > 0 {
                        self.oracle_prices
                            .insert((chain, *asset), (*price_e8, *updated_at_s));
                    }
                }
                StateUpdate::CustomJson { kind, data_json } => {
                    if kind == "dln_order_taken" {
                        match serde_json::from_str::<CustomOrderTakenPayload>(data_json) {
                            Ok(p) if p.status != 0 => {
                                self.mark_order_taken(p.order_id);
                            }
                            Ok(_) => {}
                            Err(err) => {
                                warn!(
                                    kind = %kind,
                                    error = %err,
                                    "dln_evm_filler failed to parse dln_order_taken custom payload"
                                );
                            }
                        }
                    } else if kind == "dln_fill_confirmed" {
                        match serde_json::from_str::<CustomFillConfirmedPayload>(data_json) {
                            Ok(p) => {
                                self.record_confirmed_fill_for_unlock(
                                    p.order_id,
                                    p.src_chain,
                                    p.dst_chain,
                                    UsdE8(p.locked_capital_usd_e8),
                                    p.origin_block,
                                    p.filled_ts_s,
                                );
                            }
                            Err(err) => {
                                warn!(
                                    kind = %kind,
                                    error = %err,
                                    "dln_evm_filler failed to parse dln_fill_confirmed custom payload"
                                );
                            }
                        }
                    } else if kind == "dln_finalized_block" {
                        match serde_json::from_str::<CustomFinalizedBlockPayload>(data_json) {
                            Ok(p) => {
                                let entry =
                                    self.chain_finalized_blocks.entry(chain).or_insert(0);
                                if p.finalized_block > *entry {
                                    *entry = p.finalized_block;
                                }
                            }
                            Err(err) => {
                                warn!(
                                    kind = %kind,
                                    error = %err,
                                    "dln_evm_filler failed to parse dln_finalized_block payload"
                                );
                            }
                        }
                    } else if kind == "dln_order_reorged" || kind == "dln_log_removed" {
                        match serde_json::from_str::<CustomOrderReorgedPayload>(data_json) {
                            Ok(p) => {
                                self.stats.reorgs_detected += 1;
                                let before = self.pending_finality.len();
                                self.pending_finality.retain(|entry| {
                                    let match_oid = p
                                        .order_id
                                        .is_some_and(|oid| entry.candidate.order_id == oid);
                                    let match_hash = p.block_hash.is_some_and(|bh| {
                                        entry.candidate.src_chain == chain
                                            && entry.candidate.origin_block_hash == bh
                                    });
                                    !(match_oid || match_hash)
                                });
                                let dropped = before.saturating_sub(self.pending_finality.len());
                                if dropped > 0 {
                                    self.stats.dropped_reorged_orders += dropped as u64;
                                }
                            }
                            Err(err) => {
                                warn!(
                                    kind = %kind,
                                    error = %err,
                                    "dln_evm_filler failed to parse reorg/removed payload"
                                );
                            }
                        }
                    }
                }
                _ => {}
            }
        }
    }

    fn resolve_fresh_asset_price_e8(
        &self,
        asset: DlnAssetKind,
        now_mono_ns: u64,
    ) -> Option<i64> {
        if asset.is_stablecoin() {
            return Some(SCALE);
        }
        let q = self.cex_quotes.get(&asset)?;
        if q.price_e8 <= 0 {
            return None;
        }
        let age_ns = now_mono_ns.saturating_sub(q.recv_mono_ns);
        if age_ns > self.cfg.max_cex_price_age_ns {
            return None;
        }
        Some(q.price_e8)
    }

    /// Resolves token USD price (`1e-8`), checking oracle depeg guard for stablecoins when an
    /// oracle price has been observed for `(chain, token_address)`.
    fn resolve_token_price_e8(
        &self,
        tok: &AllowlistedTokenConfig,
        now_mono_ns: u64,
    ) -> Result<i64, &'static str> {
        if tok.asset_kind.is_stablecoin() {
            if let Some(&(oracle_px, _)) = self.oracle_prices.get(&(tok.chain, tok.address)) {
                let diff = (oracle_px as i128 - SCALE as i128).abs();
                let max_diff =
                    (SCALE as i128).saturating_mul(i128::from(self.cfg.max_stable_depeg_bps))
                        / 10_000;
                if diff > max_diff {
                    return Err("stable_depeg");
                }
                return Ok(oracle_px);
            }
            return Ok(SCALE);
        }
        self.resolve_fresh_asset_price_e8(tok.asset_kind, now_mono_ns)
            .ok_or("stale_cex_price")
    }

    /// Strictly requires a fresh CEX price for `chain`'s native gas token (ZERO static fallbacks!).
    fn resolve_native_gas_price_e8(&self, chain: ChainId, now_mono_ns: u64) -> Option<i64> {
        let gas_asset = DlnAssetKind::native_gas_asset(chain)?;
        self.resolve_fresh_asset_price_e8(gas_asset, now_mono_ns)
    }

    fn compute_gas_params(&self, chain: ChainId) -> Option<(Wei, Wei, Wei, Wei)> {
        let cc = self.cfg.chain_configs.get(&chain)?;
        let base_fee = self
            .chain_heads
            .get(&chain)
            .map(|h| h.base_fee_wei)
            .filter(|w| w.0 > 0)
            .unwrap_or(Wei(cc.default_base_fee_wei));
        let priority = Wei(cc.max_priority_fee_wei);
        // Conservative max_fee = 2 * base_fee + priority so minor base-fee bumps don't stick.
        let max_fee = Wei(base_fee.0.saturating_mul(2).saturating_add(priority.0));
        let l1_data_fee = Wei(cc.l1_data_fee_wei);
        Some((base_fee, max_fee, priority, l1_data_fee))
    }

    fn required_confirmations(&self, src_chain: ChainId, ticket_notional_usd_e8: UsdE8) -> u64 {
        match src_chain {
            ChainId::Bsc | ChainId::Polygon
                if ticket_notional_usd_e8.0 > self.cfg.reorg_shield_notional_usd_e8 =>
            {
                self.cfg.reorg_chain_large_ticket_confirmations
            }
            _ => self.cfg.fast_chain_confirmations,
        }
    }

    fn current_unfinalized_exposure_usd_e8(&self) -> i128 {
        let mut total = 0i128;
        for fill in self.pending_fills.values() {
            let fin = self
                .chain_finalized_blocks
                .get(&fill.src_chain)
                .copied()
                .unwrap_or(0);
            if fill.origin_block > fin {
                total = total.saturating_add(fill.locked_capital_usd_e8.0.max(0));
            }
        }
        for (&(src_chain, _), q) in &self.confirmed_unlocks {
            let fin = self
                .chain_finalized_blocks
                .get(&src_chain)
                .copied()
                .unwrap_or(0);
            for entry in &q.entries {
                if entry.origin_block > fin {
                    total = total.saturating_add(entry.locked_capital_usd_e8.0.max(0));
                }
            }
        }
        for batch in self.pending_unlocks.values() {
            let fin = self
                .chain_finalized_blocks
                .get(&batch.src_chain)
                .copied()
                .unwrap_or(0);
            for entry in &batch.entries {
                if entry.origin_block > fin {
                    total = total.saturating_add(entry.locked_capital_usd_e8.0.max(0));
                }
            }
        }
        total
    }

    fn is_source_block_consistent(&self, src_chain: ChainId, block: u64, block_hash: B256) -> bool {
        if block == 0 || block_hash == B256::ZERO {
            return false;
        }
        if let Some(canon) = self
            .chain_block_hashes
            .get(&src_chain)
            .and_then(|h| h.get(&block))
        {
            return *canon == block_hash;
        }
        true
    }

    fn validate_candidate_order_integrity(&mut self, candidate: &CandidateOrder) -> Option<DlnOrder> {
        let Ok(dln_order) = decode_dln_order(&candidate.raw_order_data) else {
            self.stats.rejected_invalid_order_data += 1;
            return None;
        };
        let Ok(computed_id) = get_order_id(&dln_order) else {
            self.stats.rejected_invalid_order_data += 1;
            return None;
        };
        if computed_id != candidate.order_id {
            self.stats.rejected_order_id_mismatch += 1;
            warn!(
                expected = %computed_id,
                actual = %candidate.order_id,
                src_chain = %candidate.src_chain,
                dst_chain = %candidate.dst_chain,
                "dln_evm_filler rejected order with mismatched local getOrderId"
            );
            return None;
        }
        let Some(expected_give_chain) = chain_to_dln_chain_id(candidate.src_chain) else {
            self.stats.rejected_unsupported_chain += 1;
            return None;
        };
        let Some(expected_take_chain) = chain_to_dln_chain_id(candidate.dst_chain) else {
            self.stats.rejected_unsupported_chain += 1;
            return None;
        };
        if !dln_order.allowedTakerDst.is_empty()
            || !dln_order.externalCall.is_empty()
            || dln_order.giveChainId != U256::from(expected_give_chain)
            || dln_order.takeChainId != U256::from(expected_take_chain)
            || dln_order.giveTokenAddress.as_ref() != candidate.give_token.as_slice()
            || dln_order.takeTokenAddress.as_ref() != candidate.take_token.as_slice()
            || dln_order.giveAmount != candidate.give_amount.0
            || dln_order.takeAmount != candidate.take_amount.0
        {
            self.stats.rejected_invalid_order_data += 1;
            return None;
        }
        Some(dln_order)
    }

    fn handle_candidate_order(
        &mut self,
        candidate: CandidateOrder,
        now_mono_ns: u64,
        out: &mut Vec<DefiIntent>,
    ) {
        self.stats.orders_evaluated += 1;

        // 1. Chain whitelist (6 Phase-1 EVM chains only, strictly cross-chain).
        if !DLN_PHASE1_CHAINS.contains(&candidate.src_chain)
            || !DLN_PHASE1_CHAINS.contains(&candidate.dst_chain)
            || candidate.src_chain == candidate.dst_chain
        {
            self.stats.rejected_unsupported_chain += 1;
            return;
        }

        // 2. Strict permissionless & NoExtCall & already_taken gates.
        if candidate.allowed_taker_dst.is_some() {
            self.stats.rejected_restricted_taker += 1;
            return;
        }
        if candidate.has_external_call {
            self.stats.rejected_external_call += 1;
            return;
        }
        if self.taken_or_filled_orders.contains_key(&candidate.order_id) {
            self.stats.rejected_already_taken += 1;
            return;
        }

        // 3. Require verifiable source block height + block hash (H4).
        if candidate.origin_block == 0 || candidate.origin_block_hash == B256::ZERO {
            self.stats.rejected_unverified_source_block += 1;
            return;
        }
        if !self.is_source_block_consistent(
            candidate.src_chain,
            candidate.origin_block,
            candidate.origin_block_hash,
        ) {
            self.stats.dropped_reorged_orders += 1;
            return;
        }

        // 4. Verify exact local `DlnOrderLib.getOrderId(&order) == event.order_id` BEFORE queuing (H6).
        if self.validate_candidate_order_integrity(&candidate).is_none() {
            return;
        }

        // 5. Canonical per-chain token allowlist.
        let Some(give_tok) = self
            .allowlist
            .get(&(candidate.src_chain, candidate.give_token))
            .cloned()
        else {
            self.stats.rejected_unlisted_token += 1;
            return;
        };
        let Some(take_tok) = self
            .allowlist
            .get(&(candidate.dst_chain, candidate.take_token))
            .cloned()
        else {
            self.stats.rejected_unlisted_token += 1;
            return;
        };

        // 6. Fresh CEX price + stablecoin depeg check.
        let give_price_e8 = match self.resolve_token_price_e8(&give_tok, now_mono_ns) {
            Ok(p) => p,
            Err("stable_depeg") => {
                self.stats.rejected_stable_depeg += 1;
                return;
            }
            Err(_) => {
                self.stats.rejected_stale_cex_price += 1;
                return;
            }
        };
        let take_price_e8 = match self.resolve_token_price_e8(&take_tok, now_mono_ns) {
            Ok(p) => p,
            Err("stable_depeg") => {
                self.stats.rejected_stable_depeg += 1;
                return;
            }
            Err(_) => {
                self.stats.rejected_stale_cex_price += 1;
                return;
            }
        };

        // Estimate notional in integer UsdE8 for dust & reorg-shield confirmation tier.
        let Ok(approx_take_usd) = candidate
            .take_amount
            .to_usd_e8_ceil(take_tok.decimals, take_price_e8)
        else {
            self.stats.rejected_invalid_order_data += 1;
            return;
        };
        let Ok(approx_give_usd) = candidate
            .give_amount
            .to_usd_e8_floor(give_tok.decimals, give_price_e8)
        else {
            self.stats.rejected_invalid_order_data += 1;
            return;
        };

        // 7. Dust filter (< $250).
        if approx_give_usd.0 < self.cfg.min_order_notional_usd_e8
            || approx_take_usd.0 < self.cfg.min_order_notional_usd_e8
        {
            self.stats.rejected_dust += 1;
            return;
        }

        // 8. Origin-chain finality / reorg shield + destination-chain head requirement (C6 + H4).
        let req_confs = self.required_confirmations(candidate.src_chain, approx_take_usd);
        let current_src_head = self
            .chain_heads
            .get(&candidate.src_chain)
            .map_or(0, |h| h.block_number);
        let confs = current_src_head.saturating_sub(candidate.origin_block);
        let finalized_ok = !self.cfg.require_finalized_block
            || self
                .chain_finalized_blocks
                .get(&candidate.src_chain)
                .copied()
                .unwrap_or(0)
                >= candidate.origin_block;
        let dst_head_known = self.chain_heads.contains_key(&candidate.dst_chain);

        if confs < req_confs || !finalized_ok || !dst_head_known {
            if !dst_head_known {
                self.stats.deferred_missing_dst_head += 1;
            }
            self.enqueue_pending_finality(candidate, req_confs, now_mono_ns, !dst_head_known);
            return;
        }

        // Ready: evaluate exact all-in profit and emit ONLY `fulfillOrder` (hedge waits for confirm!).
        self.evaluate_and_emit_fill(
            &candidate,
            &give_tok,
            &take_tok,
            give_price_e8,
            take_price_e8,
            now_mono_ns,
            out,
        );
    }

    fn enqueue_pending_finality(
        &mut self,
        candidate: CandidateOrder,
        required_confirmations: u64,
        queued_mono_ns: u64,
        missing_dst_head_logged: bool,
    ) {
        if self
            .pending_finality
            .iter()
            .any(|p| p.candidate.order_id == candidate.order_id)
        {
            return;
        }
        if self.pending_finality.len() >= self.cfg.max_pending_finality_orders {
            let _ = self.pending_finality.pop_front();
            self.stats.dropped_queue_overflow += 1;
        }
        self.pending_finality.push_back(PendingFinalityEntry {
            candidate,
            required_confirmations,
            queued_mono_ns,
            missing_dst_head_logged,
        });
        self.stats.queued_for_finality += 1;
    }

    fn drain_finalized_orders(
        &mut self,
        updated_chain: ChainId,
        now_mono_ns: u64,
        out: &mut Vec<DefiIntent>,
    ) {
        if self.pending_finality.is_empty() {
            return;
        }
        let max_age_ns = self.cfg.max_pending_order_age_s.saturating_mul(1_000_000_000);
        let mut ready = Vec::new();
        let mut remaining = VecDeque::with_capacity(self.pending_finality.len());
        while let Some(mut entry) = self.pending_finality.pop_front() {
            if self
                .taken_or_filled_orders
                .contains_key(&entry.candidate.order_id)
            {
                self.stats.rejected_already_taken += 1;
                continue;
            }
            if !self.is_source_block_consistent(
                entry.candidate.src_chain,
                entry.candidate.origin_block,
                entry.candidate.origin_block_hash,
            ) {
                self.stats.dropped_reorged_orders += 1;
                continue;
            }
            if max_age_ns > 0
                && now_mono_ns > entry.queued_mono_ns
                && now_mono_ns.saturating_sub(entry.queued_mono_ns) > max_age_ns
            {
                self.stats.dropped_expired_finality += 1;
                continue;
            }
            let touches_chain = entry.candidate.src_chain == updated_chain
                || entry.candidate.dst_chain == updated_chain;
            if !touches_chain {
                remaining.push_back(entry);
                continue;
            }
            let src_head = self
                .chain_heads
                .get(&entry.candidate.src_chain)
                .map_or(0, |h| h.block_number);
            let confs_ok = entry.candidate.origin_block > 0
                && src_head.saturating_sub(entry.candidate.origin_block)
                    >= entry.required_confirmations;
            let finalized_ok = !self.cfg.require_finalized_block
                || self
                    .chain_finalized_blocks
                    .get(&entry.candidate.src_chain)
                    .copied()
                    .unwrap_or(0)
                    >= entry.candidate.origin_block;
            let dst_head_known = self.chain_heads.contains_key(&entry.candidate.dst_chain);

            if confs_ok && finalized_ok && dst_head_known {
                ready.push(entry.candidate);
            } else {
                if confs_ok && finalized_ok && !dst_head_known && !entry.missing_dst_head_logged {
                    self.stats.deferred_missing_dst_head += 1;
                    entry.missing_dst_head_logged = true;
                }
                remaining.push_back(entry);
            }
        }
        self.pending_finality = remaining;

        for candidate in ready {
            if self.taken_or_filled_orders.contains_key(&candidate.order_id) {
                self.stats.rejected_already_taken += 1;
                continue;
            }
            let Some(give_tok) = self
                .allowlist
                .get(&(candidate.src_chain, candidate.give_token))
                .cloned()
            else {
                self.stats.rejected_unlisted_token += 1;
                continue;
            };
            let Some(take_tok) = self
                .allowlist
                .get(&(candidate.dst_chain, candidate.take_token))
                .cloned()
            else {
                self.stats.rejected_unlisted_token += 1;
                continue;
            };
            let give_price_e8 = match self.resolve_token_price_e8(&give_tok, now_mono_ns) {
                Ok(p) => p,
                Err("stable_depeg") => {
                    self.stats.rejected_stable_depeg += 1;
                    continue;
                }
                Err(_) => {
                    self.stats.rejected_stale_cex_price += 1;
                    continue;
                }
            };
            let take_price_e8 = match self.resolve_token_price_e8(&take_tok, now_mono_ns) {
                Ok(p) => p,
                Err("stable_depeg") => {
                    self.stats.rejected_stable_depeg += 1;
                    continue;
                }
                Err(_) => {
                    self.stats.rejected_stale_cex_price += 1;
                    continue;
                }
            };

            self.evaluate_and_emit_fill(
                &candidate,
                &give_tok,
                &take_tok,
                give_price_e8,
                take_price_e8,
                now_mono_ns,
                out,
            );
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn evaluate_and_emit_fill(
        &mut self,
        candidate: &CandidateOrder,
        give_tok: &AllowlistedTokenConfig,
        take_tok: &AllowlistedTokenConfig,
        give_price_e8: i64,
        take_price_e8: i64,
        now_mono_ns: u64,
        out: &mut Vec<DefiIntent>,
    ) {
        // 1. Bounded pending-fills capacity check (fail loudly, never overwrite active fills).
        if self.pending_fills.len() >= self.cfg.max_pending_finality_orders {
            self.stats.rejected_pending_fills_full += 1;
            warn!(
                order_id = %candidate.order_id,
                pending = self.pending_fills.len(),
                "dln_evm_filler pending_fills map full; refusing new fill"
            );
            return;
        }

        // 2. Destination chain head MUST be explicitly observed (never use origin_block or 1!).
        let Some(dst_head) = self.chain_heads.get(&candidate.dst_chain).copied() else {
            self.stats.deferred_missing_dst_head += 1;
            return;
        };

        // 3. Re-verify source block hash consistency & exact local getOrderId.
        if !self.is_source_block_consistent(
            candidate.src_chain,
            candidate.origin_block,
            candidate.origin_block_hash,
        ) {
            self.stats.dropped_reorged_orders += 1;
            return;
        }
        let Some(dln_order) = self.validate_candidate_order_integrity(candidate) else {
            return;
        };

        // 4. Live destination + source gas params, fresh native prices, and live gate fee (fail-closed!).
        let Some(dst_cc) = self.cfg.chain_configs.get(&candidate.dst_chain).cloned() else {
            self.stats.rejected_unsupported_chain += 1;
            return;
        };
        let Some(src_cc) = self.cfg.chain_configs.get(&candidate.src_chain).cloned() else {
            self.stats.rejected_unsupported_chain += 1;
            return;
        };
        let Some((dst_base_fee, dst_max_fee, dst_priority_fee, dst_l1_data_fee)) =
            self.compute_gas_params(candidate.dst_chain)
        else {
            self.stats.rejected_unsupported_chain += 1;
            return;
        };
        let Some((src_base_fee, src_max_fee, src_priority_fee, src_l1_data_fee)) =
            self.compute_gas_params(candidate.src_chain)
        else {
            self.stats.rejected_unsupported_chain += 1;
            return;
        };
        let Some(dst_native_price_e8) =
            self.resolve_native_gas_price_e8(candidate.dst_chain, now_mono_ns)
        else {
            self.stats.rejected_stale_cex_price += 1;
            return;
        };
        let Some(src_native_price_e8) =
            self.resolve_native_gas_price_e8(candidate.src_chain, now_mono_ns)
        else {
            self.stats.rejected_stale_cex_price += 1;
            return;
        };
        let Some(&gate_fix_fee_wei) = self.gate_fees_wei.get(&candidate.dst_chain) else {
            self.stats.rejected_missing_gate_fee += 1;
            return;
        };

        let Ok(dst_gas_cost_usd_e8) = calculate_tx_gas_cost_usd_e8(
            self.cfg.fulfill_gas_limit,
            dst_base_fee,
            dst_max_fee,
            dst_priority_fee,
            dst_l1_data_fee,
            dst_native_price_e8,
        ) else {
            self.stats.rejected_invalid_order_data += 1;
            return;
        };

        // Full unlock tx gas on dst_chain + claim tx gas on src_chain (H7).
        let eval_unlock_gas_limit = self.cfg.batch_unlock_base_gas.saturating_add(
            self.cfg
                .batch_unlock_per_order_gas
                .saturating_mul(u64::from(self.cfg.unlock_batch_target)),
        );
        let Ok(unlock_gas_cost_usd_e8) = calculate_tx_gas_cost_usd_e8(
            eval_unlock_gas_limit,
            dst_base_fee,
            dst_max_fee,
            dst_priority_fee,
            dst_l1_data_fee,
            dst_native_price_e8,
        ) else {
            self.stats.rejected_invalid_order_data += 1;
            return;
        };
        let Ok(claim_gas_cost_usd_e8) = calculate_tx_gas_cost_usd_e8(
            src_cc.claim_gas_limit,
            src_base_fee,
            src_max_fee,
            src_priority_fee,
            src_l1_data_fee,
            src_native_price_e8,
        ) else {
            self.stats.rejected_invalid_order_data += 1;
            return;
        };

        let needs_cex_hedge =
            (!give_tok.asset_kind.is_stablecoin() || !take_tok.asset_kind.is_stablecoin())
                && give_tok.asset_kind != take_tok.asset_kind;
        let cex_hedge_bps = if needs_cex_hedge {
            self.cfg.cex_hedge_cost_bps
        } else {
            0
        };

        let Ok(eval) = evaluate_dln_order(&DlnOrderEvalInput {
            give_amount: candidate.give_amount,
            give_decimals: give_tok.decimals,
            give_price_usd_e8: give_price_e8,
            take_amount: candidate.take_amount,
            take_decimals: take_tok.decimals,
            take_price_usd_e8: take_price_e8,
            dst_gas_cost_usd_e8,
            cex_hedge_bps,
            gate_fix_fee_wei,
            unlock_execution_fee_wei: Wei(dst_cc.unlock_execution_fee_wei),
            dst_native_price_usd_e8: dst_native_price_e8,
            unlock_gas_cost_usd_e8,
            claim_gas_cost_usd_e8,
            unlock_batch_target: self.cfg.unlock_batch_target,
            rebalance_reserve_bps: self.cfg.rebalance_reserve_bps,
        }) else {
            self.stats.rejected_invalid_order_data += 1;
            return;
        };

        // 5. Enforce dust filter, unfinalized exposure cap (H4), & minimum profit floor.
        if eval.give_value_usd_e8.0 < self.cfg.min_order_notional_usd_e8
            || eval.take_value_usd_e8.0 < self.cfg.min_order_notional_usd_e8
        {
            self.stats.rejected_dust += 1;
            return;
        }
        let src_finalized = self
            .chain_finalized_blocks
            .get(&candidate.src_chain)
            .copied()
            .unwrap_or(0);
        if candidate.origin_block > src_finalized {
            let projected_unfinalized = self
                .current_unfinalized_exposure_usd_e8()
                .saturating_add(eval.take_value_usd_e8.0.max(0));
            if projected_unfinalized > self.cfg.max_unfinalized_exposure_usd_e8 {
                self.stats.rejected_unfinalized_exposure_cap += 1;
                return;
            }
        }
        let Ok(min_bps_usd) = eval
            .take_value_usd_e8
            .scale_bps_ceil(self.cfg.min_net_profit_bps)
        else {
            self.stats.rejected_invalid_order_data += 1;
            return;
        };
        let required_profit = UsdE8(self.cfg.min_net_profit_usd_e8.max(min_bps_usd.0));
        if eval.net_profit_usd_e8 < required_profit {
            self.stats.rejected_below_profit_floor += 1;
            return;
        }

        // 6. Compute native msg.value when taking native ETH/BNB/AVAX/HYPE.
        let value_wei = if take_tok.is_native {
            let Ok(wei_u128) = u128::try_from(candidate.take_amount.0) else {
                self.stats.rejected_invalid_order_data += 1;
                return;
            };
            Wei(wei_u128)
        } else {
            Wei::ZERO
        };

        let calldata = encode_fulfill_order_calldata(
            dln_order,
            candidate.take_amount.0,
            candidate.order_id,
            Bytes::new(),
            self.cfg.unlock_authority,
        );

        let target_block = dst_head.block_number;

        // Subtract off-chain/deferred reserves (hedge fee, worst-case single-order unlock bundle,
        // rebalance reserve) from `expected_gross_profit_usd_e8` rather than stuffing them into
        // `estimated_flash_fee_usd_e8`: `fulfillOrder` has zero flash-loan fee, Gate 4 still sees
        // the exact conservative `eval.net_profit_usd_e8`, and realized gas/fee accounting never
        // double-counts hedge or unlock fees when `HyperliquidAction` and `sendBatchEvmUnlock` land.
        let deferred_reserves_usd_e8 = UsdE8(
            eval.cex_hedge_cost_usd_e8
                .0
                .saturating_add(eval.amortized_unlock_fee_usd_e8.0)
                .saturating_add(eval.rebalance_reserve_usd_e8.0),
        );
        let fill_expected_gross_usd_e8 = UsdE8(
            eval.gross_spread_usd_e8
                .0
                .saturating_sub(deferred_reserves_usd_e8.0),
        );

        let mut involved_tokens = Vec::with_capacity(2);
        if let Ok(m) = give_tok.to_token_meta() {
            involved_tokens.push(m);
        }
        if let Ok(m) = take_tok.to_token_meta() {
            involved_tokens.push(m);
        }

        // Destination-chain balance invariant guard: NEVER reference source-chain `give_token` on
        // a destination-chain tx! Guard ERC-20 `take_token` amount on dst_chain (`None` for native
        // where `value_wei == take_amount` enforces the exact native outlay).
        let min_out_guard = if take_tok.is_native || candidate.take_token == Address::ZERO {
            None
        } else {
            Some((candidate.take_token, candidate.take_amount))
        };

        let fill_intent_id = self.alloc_intent_id();

        // Prepare pending hedge spec(s) — NEVER emitted until `on_tx_outcome` confirms `fill_intent_id` (H5)!
        let mut pending_hedges = Vec::new();
        if needs_cex_hedge {
            if !take_tok.asset_kind.is_stablecoin() {
                // Taker delivers volatile take_token on dst -> short take_token -> BUY (Bid) perp hedge.
                pending_hedges.push(PendingHedgeSpec {
                    order_id: candidate.order_id,
                    asset: take_tok.asset_kind,
                    side: Side::Bid,
                    raw_amount: candidate.take_amount,
                    decimals: take_tok.decimals,
                    fill_ref_price_e8: take_price_e8,
                    attempt: 0,
                });
            }
            if !give_tok.asset_kind.is_stablecoin() {
                // Taker claims volatile give_token on src -> long give_token -> SELL (Ask) perp hedge.
                pending_hedges.push(PendingHedgeSpec {
                    order_id: candidate.order_id,
                    asset: give_tok.asset_kind,
                    side: Side::Ask,
                    raw_amount: candidate.give_amount,
                    decimals: give_tok.decimals,
                    fill_ref_price_e8: give_price_e8,
                    attempt: 0,
                });
            }
        }

        // Emit ONLY DlnDestination.fulfillOrder EVM intent!
        out.push(DefiIntent::EvmTx(DefiTxIntent {
            intent_id: fill_intent_id,
            strategy_id: self.id().to_string(),
            from: Some(self.cfg.filler_wallet),
            chain: candidate.dst_chain,
            target_block,
            max_valid_block: target_block.saturating_add(self.cfg.max_valid_blocks_ahead),
            to: DLN_DESTINATION_ADDRESS,
            calldata,
            value_wei,
            gas_limit: self.cfg.fulfill_gas_limit,
            max_fee_per_gas: dst_max_fee,
            max_priority_fee_per_gas: dst_priority_fee,
            expected_gross_profit_usd_e8: fill_expected_gross_usd_e8,
            estimated_gas_cost_usd_e8: eval.dst_gas_cost_usd_e8,
            estimated_flash_fee_usd_e8: UsdE8::ZERO,
            notional_usd_e8: eval.take_value_usd_e8,
            min_out_guard,
            slippage_bps: None,
            broadcast_mode: dst_cc.broadcast_mode,
            involved_tokens,
            approval_amount: None,
            is_inventory_expanding: true,
            is_risk_reducing: false,
            waive_eth_call_sim: false,
        }));

        // Track fill strictly by `fill_intent_id` for exact outcome matching (C6 + H5).
        self.record_tracked_order(candidate.order_id);
        self.stats.orders_filled += 1;
        self.pending_fills.insert(
            fill_intent_id,
            PendingFill {
                order_id: candidate.order_id,
                src_chain: candidate.src_chain,
                dst_chain: candidate.dst_chain,
                origin_block: candidate.origin_block,
                locked_capital_usd_e8: eval.take_value_usd_e8,
                filled_ts_s: dst_head.block_timestamp_s,
                pending_hedges,
            },
        );
    }

    fn build_hedge_intent(
        &mut self,
        spec: &PendingHedgeSpec,
        mid_price_e8: i64,
        now_mono_ns: u64,
    ) -> Option<(u64, DefiIntent)> {
        let qty_rescaled = spec.raw_amount.rescale_floor(spec.decimals, 8).ok()?;
        let qty_i64 = i64::try_from(qty_rescaled.0).ok()?;
        if qty_i64 <= 0 || mid_price_e8 <= 0 {
            return None;
        }
        let collar = i128::from(self.cfg.cex_hedge_collar_bps);
        let mid_i128 = i128::from(mid_price_e8);
        let limit_px_i128 = match spec.side {
            Side::Bid => mid_i128.saturating_mul(10_000 + collar) / 10_000,
            Side::Ask => mid_i128.saturating_mul(10_000i128.saturating_sub(collar)) / 10_000,
        };
        let limit_px = i64::try_from(limit_px_i128).ok()?;
        if limit_px <= 0 {
            return None;
        }

        let hedge_intent_id = self.alloc_intent_id();

        if self.cfg.hedge_venue == VenueId::Hyperliquid {
            let coin = spec.asset.hyperliquid_coin()?.to_string();
            let notional_e8 = (limit_px as i128)
                .checked_mul(qty_i64 as i128)
                .map(|p| UsdE8(p / (SCALE as i128)))
                .unwrap_or(UsdE8::ZERO);
            let fee_e8 = notional_e8
                .scale_bps_ceil(self.cfg.cex_hedge_cost_bps)
                .unwrap_or(UsdE8::ZERO);

            return Some((
                hedge_intent_id,
                DefiIntent::HyperliquidAction(HyperliquidOrderAction {
                    intent_id: hedge_intent_id,
                    strategy_id: self.id().to_string(),
                    action: HyperliquidActionKind::PlaceOrder {
                        dex: String::new(),
                        coin,
                        is_buy: spec.side == Side::Bid,
                        price_e8: limit_px,
                        size_e8: qty_i64,
                        post_only: false, // IOC taker hedge
                        reduce_only: false,
                    },
                    expected_gross_profit_usd_e8: UsdE8::ZERO,
                    estimated_fee_usd_e8: fee_e8,
                    notional_usd_e8: notional_e8,
                    slippage_bps: Some(self.cfg.cex_hedge_collar_bps as i32),
                    max_valid_mono_ns: 0,
                    is_inventory_expanding: false,
                    is_risk_reducing: true,
                }),
            ));
        }

        let symbol = *self.asset_to_symbol.get(&spec.asset)?;
        Some((
            hedge_intent_id,
            DefiIntent::CexOrder(OrderIntent {
                client_order_id: ClientOrderId(hedge_intent_id),
                venue: self.cfg.hedge_venue,
                symbol,
                side: spec.side,
                price: Price::from_raw(limit_px),
                qty: Qty::from_raw(qty_i64),
                tif: TimeInForce::Ioc,
                reduce_only: true,
                created_mono_ns: now_mono_ns,
            }),
        ))
    }

    fn corridor_budget_usd_e8(&self, src_chain: ChainId, dst_chain: ChainId) -> i128 {
        let key = format!("{}->{}", src_chain.slug(), dst_chain.slug());
        self.cfg
            .corridor_budgets_usd_e8
            .get(&key)
            .copied()
            .filter(|&b| b > 0)
            .unwrap_or(self.cfg.default_corridor_budget_usd_e8)
    }

    /// Evaluates every `(src_chain, dst_chain)` corridor and emits `sendBatchEvmUnlock`
    /// (hard-capped at `50` orders/batch) whenever ANY trigger fires:
    /// 1. `batch_len >= unlock_batch_count_trigger` (default `10`)
    /// 2. `locked_capital >= unlock_locked_capital_pct%` (default `20%`) of corridor budget
    /// 3. `oldest_unclaimed_age_s >= unlock_max_age_s` (default `900s` = 15 min)
    ///
    /// C6 invariants:
    /// - Validates ALL prerequisites (known destination head, live gate fee, fresh native price,
    ///   gas & calldata encoding) BEFORE transitioning any entry out of `Unclaimed`.
    /// - Transitions entries into `UnlockPending(intent_id)` — NEVER deletes them until
    ///   `on_tx_outcome` confirms that exact `intent_id`!
    /// - Sets `is_risk_reducing = true` and `expected_gross_profit_usd_e8 = 0` so capital ALWAYS
    ///   comes home without double-counting fill spread or being blocked by Gate 4.
    fn maybe_emit_batch_unlocks(&mut self, now_mono_ns: u64, out: &mut Vec<DefiIntent>) {
        let corridors: Vec<(ChainId, ChainId)> = self.confirmed_unlocks.keys().copied().collect();

        for (src_chain, dst_chain) in corridors {
            let budget = self.corridor_budget_usd_e8(src_chain, dst_chain);
            let capital_threshold = budget
                .saturating_mul(i128::from(self.cfg.unlock_locked_capital_pct))
                / 100;

            loop {
                let Some(dst_head) = self.chain_heads.get(&dst_chain).copied() else {
                    if self
                        .confirmed_unlocks
                        .get(&(src_chain, dst_chain))
                        .is_some_and(|q| !q.entries.is_empty())
                    {
                        self.stats.unlock_deferred_missing_head += 1;
                    }
                    break;
                };
                if self
                    .last_failed_unlock_mono_ns
                    .get(&(src_chain, dst_chain))
                    .is_some_and(|&failed_mono_ns| {
                        now_mono_ns.saturating_sub(failed_mono_ns)
                            < self.cfg.min_unlock_retry_interval_ns
                    })
                {
                    break;
                }
                let dst_now_ts_s = dst_head.block_timestamp_s;

                let (should_fire, preview_ids) = {
                    let Some(q) = self.confirmed_unlocks.get(&(src_chain, dst_chain)) else {
                        break;
                    };
                    if q.entries.is_empty() {
                        break;
                    }
                    let count_hit = q.entries.len() >= self.cfg.unlock_batch_count_trigger;
                    let capital_hit = q.total_locked_usd_e8.0 >= capital_threshold;
                    let age_hit = q.entries.front().is_some_and(|oldest| {
                        dst_now_ts_s >= oldest.filled_ts_s
                            && dst_now_ts_s.saturating_sub(oldest.filled_ts_s)
                                >= self.cfg.unlock_max_age_s
                    });
                    if !(count_hit || capital_hit || age_hit) {
                        (false, Vec::new())
                    } else {
                        let take_n = q.entries.len().min(MAX_BATCH_EVM_UNLOCK_ORDERS);
                        let ids: Vec<B256> =
                            q.entries.iter().take(take_n).map(|e| e.order_id).collect();
                        (true, ids)
                    }
                };

                if !should_fire || preview_ids.is_empty() {
                    break;
                }

                // Validate ALL prerequisites BEFORE moving entries out of `Unclaimed`!
                let Some(dst_cc) = self.cfg.chain_configs.get(&dst_chain).cloned() else {
                    break;
                };
                let Some((base_fee, max_fee, priority_fee, l1_data_fee)) =
                    self.compute_gas_params(dst_chain)
                else {
                    break;
                };
                let Some(dst_native_price_e8) =
                    self.resolve_native_gas_price_e8(dst_chain, now_mono_ns)
                else {
                    break;
                };
                let Some(&gate_fix_fee_wei) = self.gate_fees_wei.get(&dst_chain) else {
                    break;
                };

                let batch_len = preview_ids.len();
                let exec_fee_wei = Wei(dst_cc.unlock_execution_fee_wei);
                let Ok(calldata) = encode_send_batch_evm_unlock_calldata(
                    preview_ids,
                    self.cfg.unlock_beneficiary,
                    U256::from(exec_fee_wei.0),
                ) else {
                    break;
                };

                let gas_limit = self.cfg.batch_unlock_base_gas.saturating_add(
                    self.cfg
                        .batch_unlock_per_order_gas
                        .saturating_mul(batch_len as u64),
                );
                let Ok(unlock_gas_usd_e8) = calculate_tx_gas_cost_usd_e8(
                    gas_limit,
                    base_fee,
                    max_fee,
                    priority_fee,
                    l1_data_fee,
                    dst_native_price_e8,
                ) else {
                    break;
                };

                let Some(total_value_wei_u128) = gate_fix_fee_wei.0.checked_add(exec_fee_wei.0)
                else {
                    break;
                };
                let total_value_wei = Wei(total_value_wei_u128);
                let Ok(gate_and_exec_fee_usd_e8) =
                    total_value_wei.to_usd_e8_ceil(dst_native_price_e8)
                else {
                    break;
                };

                // All prerequisites succeeded: transition entries `Unclaimed` -> `UnlockPending(intent_id)`.
                let mut moved_entries = Vec::with_capacity(batch_len);
                {
                    let q = self
                        .confirmed_unlocks
                        .get_mut(&(src_chain, dst_chain))
                        .expect("corridor present");
                    for _ in 0..batch_len {
                        if let Some(entry) = q.entries.pop_front() {
                            q.total_locked_usd_e8 = UsdE8(
                                q.total_locked_usd_e8
                                    .0
                                    .saturating_sub(entry.locked_capital_usd_e8.0)
                                    .max(0),
                            );
                            moved_entries.push(entry);
                        }
                    }
                }

                let unlock_intent_id = self.alloc_intent_id();
                self.pending_unlocks.insert(
                    unlock_intent_id,
                    PendingUnlockBatch {
                        src_chain,
                        dst_chain,
                        entries: moved_entries,
                    },
                );

                let target_block = dst_head.block_number;
                out.push(DefiIntent::EvmTx(DefiTxIntent {
                    intent_id: unlock_intent_id,
                    strategy_id: self.id().to_string(),
                    from: Some(self.cfg.filler_wallet),
                    chain: dst_chain,
                    target_block,
                    max_valid_block: target_block.saturating_add(self.cfg.max_valid_blocks_ahead),
                    to: DLN_DESTINATION_ADDRESS,
                    calldata,
                    value_wei: total_value_wei,
                    gas_limit,
                    max_fee_per_gas: max_fee,
                    max_priority_fee_per_gas: priority_fee,
                    expected_gross_profit_usd_e8: UsdE8::ZERO,
                    estimated_gas_cost_usd_e8: unlock_gas_usd_e8,
                    estimated_flash_fee_usd_e8: gate_and_exec_fee_usd_e8,
                    notional_usd_e8: UsdE8::ZERO,
                    min_out_guard: None,
                    slippage_bps: None,
                    broadcast_mode: dst_cc.broadcast_mode,
                    involved_tokens: Vec::new(),
                    approval_amount: None,
                    is_inventory_expanding: false,
                    is_risk_reducing: true,
                    waive_eth_call_sim: false,
                }));

                self.stats.batch_unlocks_emitted += 1;
                self.stats.orders_unlocked_total += batch_len as u64;
            }
        }
    }
}

impl DefiStrategy for DlnEvmFiller {
    fn id(&self) -> &'static str {
        "dln_evm_filler"
    }

    fn required_chains(&self) -> &[ChainId] {
        &DLN_PHASE1_CHAINS
    }

    fn state_read_specs(&self, chain: ChainId) -> &[MulticallReadSpec] {
        self.read_specs_by_chain
            .get(&chain)
            .map_or(&[], Vec::as_slice)
    }

    fn on_event(&mut self, event: &DefiEvent, out: &mut Vec<DefiIntent>) {
        let now_mono_ns = event.timings.wire_recv_mono_ns;
        self.last_event_mono_ns = self.last_event_mono_ns.max(now_mono_ns);

        // First: emit any post-confirmation hedges queued by `on_tx_outcome` (H5)!
        self.drain_ready_hedges(now_mono_ns, out);

        match &event.payload {
            DefiPayload::NewHead { parent_hash, .. } => {
                self.handle_new_head(event, *parent_hash);
                self.drain_finalized_orders(event.chain, now_mono_ns, out);
                self.maybe_emit_batch_unlocks(now_mono_ns, out);
            }
            DefiPayload::CexRef(cex) => {
                self.ingest_cex_ref(cex, now_mono_ns);
            }
            DefiPayload::StateBatch { updates } => {
                self.ingest_state_batch(event.chain, updates);
                self.maybe_emit_batch_unlocks(now_mono_ns, out);
            }
            DefiPayload::DlnOrderCreated {
                order_id,
                src_chain,
                dst_chain,
                give_token,
                give_amount,
                take_token,
                take_amount,
                allowed_taker_dst,
                has_external_call,
                raw_order_data,
                ..
            } => {
                let candidate = CandidateOrder {
                    order_id: *order_id,
                    src_chain: *src_chain,
                    dst_chain: *dst_chain,
                    give_token: *give_token,
                    give_amount: *give_amount,
                    take_token: *take_token,
                    take_amount: *take_amount,
                    allowed_taker_dst: *allowed_taker_dst,
                    has_external_call: *has_external_call,
                    origin_block: event.block_number,
                    origin_block_hash: event.block_hash,
                    raw_order_data: raw_order_data.clone(),
                };
                self.handle_candidate_order(candidate, now_mono_ns, out);
                self.maybe_emit_batch_unlocks(now_mono_ns, out);
            }
            DefiPayload::LogEvent {
                address,
                topics,
                data,
                ..
            } => {
                if *address == DLN_SOURCE_ADDRESS
                    && topics.first() == Some(&CREATED_ORDER_TOPIC0)
                {
                    match decode_created_order_log(topics, data) {
                        Ok(decoded) => {
                            let candidate = CandidateOrder {
                                order_id: decoded.order_id,
                                src_chain: decoded.src_chain,
                                dst_chain: decoded.dst_chain,
                                give_token: decoded.give_token,
                                give_amount: RawAmount(decoded.order.giveAmount),
                                take_token: decoded.take_token,
                                take_amount: RawAmount(decoded.order.takeAmount),
                                allowed_taker_dst: decoded.allowed_taker_dst,
                                has_external_call: decoded.has_external_call,
                                origin_block: event.block_number,
                                origin_block_hash: event.block_hash,
                                raw_order_data: encode_dln_order(&decoded.order),
                            };
                            self.handle_candidate_order(candidate, now_mono_ns, out);
                        }
                        Err(mm_defi_evm::protocols::dln::DlnCodecError::OrderIdMismatch {
                            expected,
                            actual,
                        }) => {
                            self.stats.rejected_order_id_mismatch += 1;
                            warn!(
                                chain = %event.chain,
                                expected = %expected,
                                actual = %actual,
                                "dln_evm_filler rejected CreatedOrder log with mismatched getOrderId"
                            );
                        }
                        Err(err) => {
                            self.stats.rejected_invalid_order_data += 1;
                            warn!(
                                chain = %event.chain,
                                error = %err,
                                "dln_evm_filler failed to decode DlnSource CreatedOrder log"
                            );
                        }
                    }
                }
            }
            DefiPayload::HyperliquidDexSnapshot { .. } | DefiPayload::RpcHealth { .. } => {}
        }
    }

    fn on_tx_outcome(&mut self, outcome: &TxOutcome) {
        if outcome.strategy_id != self.id() {
            return;
        }
        if outcome.intent_id == 0 {
            self.stats.unmatched_outcomes += 1;
            warn!(
                tx_hash = %outcome.tx_hash,
                status = ?outcome.status,
                "dln_evm_filler received outcome with intent_id == 0; refusing FIFO fallback"
            );
            return;
        }

        // 1. Exact match against pending `fulfillOrder` intents (C6 + H5).
        if let Some(fill) = self.pending_fills.remove(&outcome.intent_id) {
            match &outcome.status {
                TxStatus::Confirmed => {
                    self.stats.fills_confirmed += 1;
                    self.record_confirmed_fill_for_unlock(
                        fill.order_id,
                        fill.src_chain,
                        fill.dst_chain,
                        fill.locked_capital_usd_e8,
                        fill.origin_block,
                        fill.filled_ts_s,
                    );
                    for hedge in fill.pending_hedges {
                        self.ready_hedges.push_back(hedge);
                    }
                }
                TxStatus::Rejected { reason } => {
                    self.stats.fills_failed += 1;
                    // Risk-rejected before reaching chain: roll back tracked-order marker cleanly
                    // without corrupting any other pending fill or queued unlock!
                    self.taken_or_filled_orders.remove(&fill.order_id);
                    warn!(
                        intent_id = outcome.intent_id,
                        order_id = %fill.order_id,
                        dst_chain = %fill.dst_chain,
                        reason = %reason,
                        "dln_evm_filler fill rejected before broadcast; rolled back pending fill and suppressed hedge/unlock"
                    );
                }
                TxStatus::Reverted | TxStatus::Dropped => {
                    self.stats.fills_failed += 1;
                    warn!(
                        intent_id = outcome.intent_id,
                        order_id = %fill.order_id,
                        dst_chain = %fill.dst_chain,
                        status = ?outcome.status,
                        reason = ?outcome.reason,
                        "dln_evm_filler fill did not confirm on-chain; suppressed hedge and unlock"
                    );
                }
            }
            return;
        }

        // 2. Exact match against pending `sendBatchEvmUnlock` intents (C6).
        if let Some(batch) = self.pending_unlocks.remove(&outcome.intent_id) {
            match &outcome.status {
                TxStatus::Confirmed => {
                    self.last_failed_unlock_mono_ns
                        .remove(&(batch.src_chain, batch.dst_chain));
                    self.stats.batch_unlocks_confirmed += 1;
                    self.stats.orders_unlocked_confirmed += batch.entries.len() as u64;
                    for entry in batch.entries {
                        self.record_unlocked_order(entry.order_id);
                    }
                }
                TxStatus::Reverted | TxStatus::Dropped | TxStatus::Rejected { .. } => {
                    self.last_failed_unlock_mono_ns
                        .insert((batch.src_chain, batch.dst_chain), self.last_event_mono_ns);
                    self.stats.batch_unlocks_failed_requeued += 1;
                    let count = batch.entries.len();
                    let q = self
                        .confirmed_unlocks
                        .entry((batch.src_chain, batch.dst_chain))
                        .or_default();
                    // Requeue to front preserving original FIFO order so age trigger retries cleanly.
                    for entry in batch.entries.into_iter().rev() {
                        q.total_locked_usd_e8 = UsdE8(
                            q.total_locked_usd_e8
                                .0
                                .saturating_add(entry.locked_capital_usd_e8.0.max(0)),
                        );
                        q.entries.push_front(entry);
                    }
                    warn!(
                        intent_id = outcome.intent_id,
                        src_chain = %batch.src_chain,
                        dst_chain = %batch.dst_chain,
                        order_count = count,
                        status = ?outcome.status,
                        reason = ?outcome.reason,
                        "dln_evm_filler sendBatchEvmUnlock failed; returned all order IDs to Unclaimed for retry"
                    );
                }
            }
            return;
        }

        // 3. Exact match against pending post-fill hedge intents (H5).
        if let Some(mut hedge) = self.pending_hedge_intents.remove(&outcome.intent_id) {
            match &outcome.status {
                TxStatus::Confirmed => {
                    self.stats.cex_hedges_confirmed += 1;
                }
                TxStatus::Reverted | TxStatus::Dropped | TxStatus::Rejected { .. } => {
                    self.stats.cex_hedges_failed += 1;
                    hedge.attempt = hedge.attempt.saturating_add(1);
                    if hedge.attempt <= self.cfg.max_hedge_retries {
                        warn!(
                            intent_id = outcome.intent_id,
                            order_id = %hedge.order_id,
                            asset = ?hedge.asset,
                            side = ?hedge.side,
                            attempt = hedge.attempt,
                            status = ?outcome.status,
                            reason = ?outcome.reason,
                            "dln_evm_filler post-fill hedge failed; re-queuing bounded retry"
                        );
                        self.ready_hedges.push_back(hedge);
                    } else {
                        warn!(
                            intent_id = outcome.intent_id,
                            order_id = %hedge.order_id,
                            asset = ?hedge.asset,
                            side = ?hedge.side,
                            attempt = hedge.attempt,
                            status = ?outcome.status,
                            "dln_evm_filler post-fill hedge exhausted max_hedge_retries; manual intervention required"
                        );
                    }
                }
            }
            return;
        }

        self.stats.unmatched_outcomes += 1;
        warn!(
            intent_id = outcome.intent_id,
            tx_hash = %outcome.tx_hash,
            status = ?outcome.status,
            "dln_evm_filler received outcome for unknown intent_id"
        );
    }
}

// ---------------------------------------------------------------------------
// Read-only live DLN + CEX mid collector (async, bounded timeout, zero f64, zero fake placeholders)
// ---------------------------------------------------------------------------

/// Configuration for [`fetch_live_dln_events`] and [`fetch_live_dln_events_with_stats`].
#[derive(Debug, Clone)]
pub struct LiveDlnCollectorConfig {
    pub stats_api_url: String,
    pub hyperliquid_info_url: String,
    pub binance_ticker_url: String,
    /// Optional per-chain HTTP JSON-RPC URLs for live `DlnDestination.takeOrders(orderId)`
    /// cross-checks and `deBridgeGate.globalFixedNativeFee()` reads.
    pub rpc_urls: BTreeMap<ChainId, String>,
    pub take_orders: usize,
    pub http_timeout: Duration,
}

impl Default for LiveDlnCollectorConfig {
    fn default() -> Self {
        Self {
            stats_api_url: DEFAULT_DLN_STATS_API_URL.to_string(),
            hyperliquid_info_url: DEFAULT_HYPERLIQUID_INFO_URL.to_string(),
            binance_ticker_url: DEFAULT_BINANCE_TICKER_URL.to_string(),
            rpc_urls: BTreeMap::new(),
            take_orders: 100,
            http_timeout: Duration::from_secs(12),
        }
    }
}

/// Explicit drop/skip counters from [`fetch_live_dln_events_with_stats`] (zero silent placeholders).
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct LiveDlnCollectStats {
    pub raw_orders_received: u64,
    pub orders_emitted: u64,
    pub skipped_non_created_state: u64,
    pub skipped_missing_or_invalid_field: u64,
    pub skipped_order_id_mismatch: u64,
    pub skipped_already_taken_onchain: u64,
    pub gate_fees_fetched: u64,
}

#[derive(Debug, Error)]
pub enum LiveDlnCollectError {
    #[error("HTTP request to {endpoint} failed: {message}")]
    Http { endpoint: String, message: String },
    #[error("HTTP {status} from {endpoint}")]
    HttpStatus { endpoint: String, status: u16 },
    #[error("invalid JSON response from {endpoint}: {reason}")]
    Parse { endpoint: String, reason: String },
    #[error("invalid collector config: {0}")]
    InvalidConfig(String),
}

fn redact_endpoint_url(url: &str) -> String {
    match url.split_once('?') {
        Some((base, _)) => format!("{base}?<redacted>"),
        None => url.to_string(),
    }
}

fn map_reqwest_err(endpoint: &str, err: reqwest::Error) -> LiveDlnCollectError {
    LiveDlnCollectError::Http {
        endpoint: redact_endpoint_url(endpoint),
        message: err.without_url().to_string(),
    }
}

#[derive(Debug, Deserialize)]
struct FilteredListResp {
    #[serde(default)]
    orders: Vec<ApiDlnOrder>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ApiDlnOrder {
    order_id: Option<ApiStringVal>,
    state: Option<String>,
    creation_timestamp: Option<u64>,
    external_call_state: Option<String>,
    external_call: Option<ApiStringVal>,
    give_offer_with_metadata: Option<ApiOffer>,
    take_offer_with_metadata: Option<ApiOffer>,
    /// Embedded `orderStruct` (when returned inline) OR top-level detail fields (matching
    /// `stats-api.dln.trade/api/Orders/{orderId}`).
    order_struct: Option<ApiOrderStruct>,
    maker_order_nonce: Option<u64>,
    maker_src: Option<ApiStringVal>,
    receiver_dst: Option<ApiStringVal>,
    give_patch_authority_src: Option<ApiStringVal>,
    order_authority_address_dst: Option<ApiStringVal>,
    allowed_taker_dst: Option<ApiStringVal>,
    allowed_cancel_beneficiary_src: Option<ApiStringVal>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ApiOrderStruct {
    maker_order_nonce: Option<u64>,
    maker_src: Option<ApiStringVal>,
    receiver_dst: Option<ApiStringVal>,
    give_patch_authority_src: Option<ApiStringVal>,
    order_authority_address_dst: Option<ApiStringVal>,
    allowed_taker_dst: Option<ApiStringVal>,
    allowed_cancel_beneficiary_src: Option<ApiStringVal>,
    external_call: Option<ApiStringVal>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ApiOffer {
    chain_id: Option<ApiBigIntVal>,
    token_address: Option<ApiStringVal>,
    amount: Option<ApiStringVal>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ApiStringVal {
    string_value: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ApiBigIntVal {
    big_integer_value: Option<u64>,
    string_value: Option<String>,
}

#[derive(Debug, Deserialize)]
struct BinanceBookTicker {
    symbol: String,
    #[serde(rename = "bidPrice")]
    bid_price: String,
    #[serde(rename = "askPrice")]
    ask_price: String,
}

#[derive(Debug, Deserialize)]
struct JsonRpcHexResp {
    result: Option<String>,
}

/// Fetches a live read-only snapshot of 6-chain EVM→EVM DLN orders (strictly filtered to
/// `"orderStates": ["Created"]`, with zero fabricated placeholder fields and local `getOrderId`
/// verification) concurrently with synchronized Hyperliquid/Binance CEX mids.
pub async fn fetch_live_dln_events(
    cfg: &LiveDlnCollectorConfig,
) -> Result<Vec<DefiEvent>, LiveDlnCollectError> {
    let (events, _stats) = fetch_live_dln_events_with_stats(cfg).await?;
    Ok(events)
}

/// Same as [`fetch_live_dln_events`], additionally returning explicit [`LiveDlnCollectStats`]
/// skip/verification counters.
pub async fn fetch_live_dln_events_with_stats(
    cfg: &LiveDlnCollectorConfig,
) -> Result<(Vec<DefiEvent>, LiveDlnCollectStats), LiveDlnCollectError> {
    if cfg.take_orders == 0 || cfg.take_orders > 500 {
        return Err(LiveDlnCollectError::InvalidConfig(
            "take_orders must be in 1..=500".into(),
        ));
    }

    let client = reqwest::Client::builder()
        .timeout(cfg.http_timeout)
        .user_agent("rust-crypto-mm-dln-collector/0.3")
        .build()
        .map_err(|err| map_reqwest_err("reqwest::Client::build", err))?;

    let clock = MonotonicClock::new();

    // Run DLN order fetch and CEX reference mid fetch concurrently.
    let (orders_resp, cex_mids) = tokio::try_join!(
        fetch_dln_filtered_orders(&client, &cfg.stats_api_url, cfg.take_orders),
        fetch_cex_mids_with_fallback(&client, &cfg.hyperliquid_info_url, &cfg.binance_ticker_url),
    )?;

    let mut stats = LiveDlnCollectStats {
        raw_orders_received: orders_resp.orders.len() as u64,
        ..LiveDlnCollectStats::default()
    };

    let mut events = Vec::with_capacity(
        DLN_PHASE1_CHAINS.len() * 3 + cex_mids.len() + orders_resp.orders.len(),
    );
    let now_mono = clock.now_mono_ns();
    let now_wall = clock.mono_to_wall_ns(now_mono);
    let now_ts_s = (now_wall.max(0) / 1_000_000_000) as u64;

    let base_blocks: BTreeMap<ChainId, u64> = BTreeMap::from([
        (ChainId::Arbitrum, 280_000_000),
        (ChainId::Base, 24_000_000),
        (ChainId::Bsc, 45_000_000),
        (ChainId::Polygon, 65_000_000),
        (ChainId::Avalanche, 55_000_000),
        (ChainId::HyperEvm, 51_500_000),
    ]);
    let default_chain_cfgs = default_chain_gas_gate_configs();

    // 1. Seed initial NewHead on every Phase-1 chain with consistent canonical block hashes.
    let mut mono_cursor = now_mono;
    let mut initial_hashes: BTreeMap<ChainId, B256> = BTreeMap::new();
    for (idx, &chain) in DLN_PHASE1_CHAINS.iter().enumerate() {
        mono_cursor = mono_cursor.saturating_add(1_000_000);
        let bn = base_blocks[&chain];
        let bh = B256::repeat_byte((idx as u8).wrapping_add(1));
        initial_hashes.insert(chain, bh);
        let base_fee = default_chain_cfgs
            .get(&chain)
            .map_or(Wei::from_gwei(1), |c| Wei(c.default_base_fee_wei));
        events.push(DefiEvent {
            chain,
            block_number: bn,
            block_hash: bh,
            block_timestamp_s: now_ts_s,
            base_fee_wei: base_fee,
            timings: EventTimings::from_wire(mono_cursor, clock.mono_to_wall_ns(mono_cursor), 0),
            payload: DefiPayload::NewHead {
                parent_hash: B256::ZERO,
                gas_used: 500_000,
                gas_limit: 2_000_000,
            },
        });
    }

    // 1b. Fetch live `deBridgeGate.globalFixedNativeFee()` from any configured RPCs.
    let fee_calldata_hex = format!("0x{}", hex::encode(encode_global_fixed_native_fee_calldata()));
    for (&chain, rpc_url) in &cfg.rpc_urls {
        let Some(gate) = debridge_gate_address(chain) else {
            continue;
        };
        match eth_call_raw(&client, rpc_url, gate, &fee_calldata_hex).await {
            Ok(return_data) => {
                if decode_global_fixed_native_fee_return(&return_data).is_ok() {
                    mono_cursor = mono_cursor.saturating_add(500_000);
                    let bn = base_blocks[&chain];
                    events.push(DefiEvent {
                        chain,
                        block_number: bn,
                        block_hash: initial_hashes[&chain],
                        block_timestamp_s: now_ts_s,
                        base_fee_wei: Wei::ZERO,
                        timings: EventTimings::from_wire(
                            mono_cursor,
                            clock.mono_to_wall_ns(mono_cursor),
                            0,
                        ),
                        payload: DefiPayload::StateBatch {
                            updates: vec![StateUpdate::RawCallResult {
                                tag: TAG_GATE_FIXED_NATIVE_FEE,
                                target: gate,
                                success: true,
                                return_data,
                            }],
                        },
                    });
                    stats.gate_fees_fetched += 1;
                } else {
                    warn!(
                        chain = %chain,
                        "live DLN collector failed to decode globalFixedNativeFee RPC response"
                    );
                }
            }
            Err(err) => {
                warn!(
                    chain = %chain,
                    error = %err,
                    "live DLN collector failed to fetch globalFixedNativeFee from RPC"
                );
            }
        }
    }

    // 2. Emit synchronized CexRef BBO ticks for all tracked non-stable assets.
    let reg = dln_symbol_registry();
    for (seq_idx, (asset, (venue, bid_e8, ask_e8))) in cex_mids.into_iter().enumerate() {
        let Some(sym_name) = asset.canonical_cex_symbol() else {
            continue;
        };
        let Some(symbol_id) = reg.get(sym_name) else {
            continue;
        };
        mono_cursor = mono_cursor.saturating_add(1_000_000);
        let wall_ns = clock.mono_to_wall_ns(mono_cursor);
        let timings = EventTimings::from_wire(mono_cursor, wall_ns, 0);
        events.push(DefiEvent {
            chain: ChainId::Arbitrum,
            block_number: base_blocks[&ChainId::Arbitrum],
            block_hash: B256::ZERO,
            block_timestamp_s: now_ts_s,
            base_fee_wei: Wei::ZERO,
            timings,
            payload: DefiPayload::CexRef(NormalizedEvent {
                venue,
                symbol: symbol_id,
                seq: (seq_idx as u64) + 1,
                timings,
                payload: MarketEvent::Bbo {
                    bid_px: bid_e8,
                    bid_qty: 100 * SCALE,
                    ask_px: ask_e8,
                    ask_qty: 100 * SCALE,
                },
            }),
        });
    }

    // 3. Emit normalized DlnOrderCreated events ONLY for complete, locally-verified orders
    // (zero fabricated placeholders!), optionally cross-checked against `DlnDestination.takeOrders`.
    for api_ord in orders_resp.orders {
        match convert_api_order_to_event(
            api_ord,
            &base_blocks,
            &initial_hashes,
            now_ts_s,
            &mut mono_cursor,
            &clock,
        ) {
            Ok((ev, order_id, dst_chain)) => {
                if let Some(rpc_url) = cfg.rpc_urls.get(&dst_chain) {
                    let take_cd_hex =
                        format!("0x{}", hex::encode(encode_take_orders_calldata(order_id)));
                    match eth_call_raw(&client, rpc_url, DLN_DESTINATION_ADDRESS, &take_cd_hex)
                        .await
                    {
                        Ok(ret) => match decode_take_orders_return(&ret) {
                            Ok(take_state) if take_state.is_already_taken() => {
                                stats.skipped_already_taken_onchain += 1;
                                continue;
                            }
                            Ok(_) => {}
                            Err(err) => {
                                warn!(
                                    order_id = %order_id,
                                    dst_chain = %dst_chain,
                                    error = %err,
                                    "live DLN collector failed to decode takeOrders; skipping order fail-closed"
                                );
                                stats.skipped_missing_or_invalid_field += 1;
                                continue;
                            }
                        },
                        Err(err) => {
                            warn!(
                                order_id = %order_id,
                                dst_chain = %dst_chain,
                                error = %err,
                                "live DLN collector takeOrders RPC call failed; skipping order fail-closed"
                            );
                            stats.skipped_missing_or_invalid_field += 1;
                            continue;
                        }
                    }
                }
                events.push(ev);
                stats.orders_emitted += 1;
            }
            Err(ApiOrderSkipReason::NonCreatedState) => {
                stats.skipped_non_created_state += 1;
            }
            Err(ApiOrderSkipReason::OrderIdMismatch) => {
                stats.skipped_order_id_mismatch += 1;
            }
            Err(ApiOrderSkipReason::MissingOrInvalidField) => {
                stats.skipped_missing_or_invalid_field += 1;
            }
        }
    }

    // 4. Advance NewHead by +3 blocks on all 6 chains with contiguous parent hashes.
    let mut prev_hashes = initial_hashes;
    for step in 1u64..=3 {
        for (idx, &chain) in DLN_PHASE1_CHAINS.iter().enumerate() {
            mono_cursor = mono_cursor.saturating_add(50_000_000); // +50 ms
            let bn = base_blocks[&chain] + step;
            let parent_hash = prev_hashes[&chain];
            let block_hash = B256::repeat_byte(((idx as u8) + (step as u8)).wrapping_add(0x40));
            prev_hashes.insert(chain, block_hash);
            let base_fee = default_chain_cfgs
                .get(&chain)
                .map_or(Wei::from_gwei(1), |c| Wei(c.default_base_fee_wei));
            events.push(DefiEvent {
                chain,
                block_number: bn,
                block_hash,
                block_timestamp_s: now_ts_s + step,
                base_fee_wei: base_fee,
                timings: EventTimings::from_wire(
                    mono_cursor,
                    clock.mono_to_wall_ns(mono_cursor),
                    0,
                ),
                payload: DefiPayload::NewHead {
                    parent_hash,
                    gas_used: 500_000,
                    gas_limit: 2_000_000,
                },
            });
        }
    }

    Ok((events, stats))
}

async fn eth_call_raw(
    client: &reqwest::Client,
    rpc_url: &str,
    to: Address,
    data_hex: &str,
) -> Result<Bytes, LiveDlnCollectError> {
    let body = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "eth_call",
        "params": [{ "to": format!("{to:#x}"), "data": data_hex }, "latest"]
    });
    let resp = client
        .post(rpc_url)
        .json(&body)
        .send()
        .await
        .map_err(|e| map_reqwest_err(rpc_url, e))?;
    if !resp.status().is_success() {
        return Err(LiveDlnCollectError::HttpStatus {
            endpoint: redact_endpoint_url(rpc_url),
            status: resp.status().as_u16(),
        });
    }
    let parsed = resp
        .json::<JsonRpcHexResp>()
        .await
        .map_err(|e| LiveDlnCollectError::Parse {
            endpoint: redact_endpoint_url(rpc_url),
            reason: e.to_string(),
        })?;
    let hex_str = parsed.result.ok_or_else(|| LiveDlnCollectError::Parse {
        endpoint: redact_endpoint_url(rpc_url),
        reason: "missing JSON-RPC result field".into(),
    })?;
    let trimmed = hex_str.trim().strip_prefix("0x").unwrap_or(hex_str.trim());
    let raw = hex::decode(trimmed).map_err(|e| LiveDlnCollectError::Parse {
        endpoint: redact_endpoint_url(rpc_url),
        reason: format!("invalid hex in eth_call result: {e}"),
    })?;
    Ok(Bytes::from(raw))
}

async fn fetch_dln_filtered_orders(
    client: &reqwest::Client,
    url: &str,
    take: usize,
) -> Result<FilteredListResp, LiveDlnCollectError> {
    let dln_chain_ids: Vec<u64> = DLN_PHASE1_CHAINS
        .iter()
        .filter_map(|&c| chain_to_dln_chain_id(c))
        .collect();
    let body = serde_json::json!({
        "skip": 0,
        "take": take,
        "giveChainIds": dln_chain_ids,
        "takeChainIds": dln_chain_ids,
        "orderStates": ["Created"],
    });
    let resp = client
        .post(url)
        .json(&body)
        .send()
        .await
        .map_err(|e| map_reqwest_err(url, e))?;
    if !resp.status().is_success() {
        return Err(LiveDlnCollectError::HttpStatus {
            endpoint: redact_endpoint_url(url),
            status: resp.status().as_u16(),
        });
    }
    resp.json::<FilteredListResp>()
        .await
        .map_err(|e| LiveDlnCollectError::Parse {
            endpoint: redact_endpoint_url(url),
            reason: e.to_string(),
        })
}

async fn fetch_cex_mids_with_fallback(
    client: &reqwest::Client,
    hl_url: &str,
    binance_url: &str,
) -> Result<BTreeMap<DlnAssetKind, (VenueId, i64, i64)>, LiveDlnCollectError> {
    match fetch_hyperliquid_mids(client, hl_url).await {
        Ok(mids) if !mids.is_empty() => Ok(mids),
        Ok(_) => {
            warn!(
                endpoint = %redact_endpoint_url(hl_url),
                fallback = %redact_endpoint_url(binance_url),
                "Hyperliquid allMids returned no matching assets; falling back to Binance bookTicker"
            );
            fetch_binance_mids(client, binance_url).await
        }
        Err(err) => {
            warn!(
                endpoint = %redact_endpoint_url(hl_url),
                fallback = %redact_endpoint_url(binance_url),
                error = %err,
                "Hyperliquid allMids failed; falling back to Binance bookTicker"
            );
            fetch_binance_mids(client, binance_url).await
        }
    }
}

async fn fetch_hyperliquid_mids(
    client: &reqwest::Client,
    url: &str,
) -> Result<BTreeMap<DlnAssetKind, (VenueId, i64, i64)>, LiveDlnCollectError> {
    let resp = client
        .post(url)
        .json(&serde_json::json!({"type": "allMids"}))
        .send()
        .await
        .map_err(|e| map_reqwest_err(url, e))?;
    if !resp.status().is_success() {
        return Err(LiveDlnCollectError::HttpStatus {
            endpoint: redact_endpoint_url(url),
            status: resp.status().as_u16(),
        });
    }
    let raw_map =
        resp.json::<HashMap<String, String>>()
            .await
            .map_err(|e| LiveDlnCollectError::Parse {
                endpoint: redact_endpoint_url(url),
                reason: e.to_string(),
            })?;

    let mut out = BTreeMap::new();
    for asset in [
        DlnAssetKind::Eth,
        DlnAssetKind::Btc,
        DlnAssetKind::Bnb,
        DlnAssetKind::Avax,
        DlnAssetKind::Hype,
        DlnAssetKind::Pol,
    ] {
        let Some(coin) = asset.hyperliquid_coin() else {
            continue;
        };
        if let Some(px_str) = raw_map.get(coin)
            && let Some(mid_e8) = parse_fixed_e8(px_str.as_bytes())
            && mid_e8 > 0
        {
            out.insert(asset, (VenueId::Hyperliquid, mid_e8, mid_e8));
        }
    }
    Ok(out)
}

async fn fetch_binance_mids(
    client: &reqwest::Client,
    url: &str,
) -> Result<BTreeMap<DlnAssetKind, (VenueId, i64, i64)>, LiveDlnCollectError> {
    let resp = client
        .get(url)
        .query(&[(
            "symbols",
            r#"["ETHUSDT","BTCUSDT","BNBUSDT","AVAXUSDT","POLUSDT"]"#,
        )])
        .send()
        .await
        .map_err(|e| map_reqwest_err(url, e))?;
    if !resp.status().is_success() {
        return Err(LiveDlnCollectError::HttpStatus {
            endpoint: redact_endpoint_url(url),
            status: resp.status().as_u16(),
        });
    }
    let tickers =
        resp.json::<Vec<BinanceBookTicker>>()
            .await
            .map_err(|e| LiveDlnCollectError::Parse {
                endpoint: redact_endpoint_url(url),
                reason: e.to_string(),
            })?;

    let mut out = BTreeMap::new();
    for t in tickers {
        let asset = match t.symbol.as_str() {
            "ETHUSDT" => DlnAssetKind::Eth,
            "BTCUSDT" => DlnAssetKind::Btc,
            "BNBUSDT" => DlnAssetKind::Bnb,
            "AVAXUSDT" => DlnAssetKind::Avax,
            "POLUSDT" => DlnAssetKind::Pol,
            _ => continue,
        };
        if let (Some(bid), Some(ask)) = (
            parse_fixed_e8(t.bid_price.as_bytes()),
            parse_fixed_e8(t.ask_price.as_bytes()),
        ) && bid > 0
            && ask >= bid
        {
            out.insert(asset, (VenueId::BinanceSpot, bid, ask));
        }
    }
    Ok(out)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ApiOrderSkipReason {
    NonCreatedState,
    MissingOrInvalidField,
    OrderIdMismatch,
}

fn parse_api_chain_id(v: &ApiBigIntVal) -> Option<ChainId> {
    let raw = v
        .big_integer_value
        .or_else(|| v.string_value.as_deref().and_then(|s| s.parse::<u64>().ok()))?;
    dln_chain_id_to_chain(raw)
}

fn parse_required_hex_address(val: Option<&ApiStringVal>) -> Option<Address> {
    let raw = val?.string_value.as_deref()?.trim();
    if raw.is_empty() || raw == "0x" {
        return None;
    }
    Address::from_str(raw).ok()
}

/// Parses an optional EVM address field fail-closed:
/// - `None` or empty `""` or `"0x"` -> `Ok(None)`
/// - Valid 20-byte hex address -> `Ok(Some(addr))`
/// - Non-empty unparseable string -> `Err(())` (NEVER coerced to `None`!)
fn parse_optional_hex_address_strict(val: Option<&ApiStringVal>) -> Result<Option<Address>, ()> {
    let Some(raw) = val.and_then(|v| v.string_value.as_deref()).map(str::trim) else {
        return Ok(None);
    };
    if raw.is_empty() || raw == "0x" {
        return Ok(None);
    }
    Address::from_str(raw).map(Some).map_err(|_| ())
}

fn parse_optional_hex_bytes_strict(val: Option<&ApiStringVal>) -> Result<Bytes, ()> {
    let Some(raw) = val.and_then(|v| v.string_value.as_deref()).map(str::trim) else {
        return Ok(Bytes::new());
    };
    if raw.is_empty() || raw == "0x" {
        return Ok(Bytes::new());
    }
    let stripped = raw.strip_prefix("0x").ok_or(())?;
    hex::decode(stripped).map(Bytes::from).map_err(|_| ())
}

fn convert_api_order_to_event(
    api: ApiDlnOrder,
    base_blocks: &BTreeMap<ChainId, u64>,
    initial_hashes: &BTreeMap<ChainId, B256>,
    fallback_ts_s: u64,
    mono_cursor: &mut u64,
    clock: &MonotonicClock,
) -> Result<(DefiEvent, B256, ChainId), ApiOrderSkipReason> {
    if let Some(state) = api.state.as_deref()
        && state != "Created"
    {
        return Err(ApiOrderSkipReason::NonCreatedState);
    }

    let order_id_str = api
        .order_id
        .as_ref()
        .and_then(|v| v.string_value.as_deref())
        .ok_or(ApiOrderSkipReason::MissingOrInvalidField)?;
    let order_id =
        B256::from_str(order_id_str.trim()).map_err(|_| ApiOrderSkipReason::MissingOrInvalidField)?;

    let give = api
        .give_offer_with_metadata
        .as_ref()
        .ok_or(ApiOrderSkipReason::MissingOrInvalidField)?;
    let take = api
        .take_offer_with_metadata
        .as_ref()
        .ok_or(ApiOrderSkipReason::MissingOrInvalidField)?;

    let src_chain = give
        .chain_id
        .as_ref()
        .and_then(parse_api_chain_id)
        .ok_or(ApiOrderSkipReason::MissingOrInvalidField)?;
    let dst_chain = take
        .chain_id
        .as_ref()
        .and_then(parse_api_chain_id)
        .ok_or(ApiOrderSkipReason::MissingOrInvalidField)?;

    let give_token = parse_required_hex_address(give.token_address.as_ref())
        .ok_or(ApiOrderSkipReason::MissingOrInvalidField)?;
    let take_token = parse_required_hex_address(take.token_address.as_ref())
        .ok_or(ApiOrderSkipReason::MissingOrInvalidField)?;
    let give_amount_u256 = give
        .amount
        .as_ref()
        .and_then(|a| a.string_value.as_deref())
        .and_then(|s| U256::from_str_radix(s.trim(), 10).ok())
        .ok_or(ApiOrderSkipReason::MissingOrInvalidField)?;
    let take_amount_u256 = take
        .amount
        .as_ref()
        .and_then(|a| a.string_value.as_deref())
        .and_then(|s| U256::from_str_radix(s.trim(), 10).ok())
        .ok_or(ApiOrderSkipReason::MissingOrInvalidField)?;

    // Fail loudly if `externalCallState` is missing — NEVER assume `NoExtCall`!
    let ext_state = api
        .external_call_state
        .as_deref()
        .ok_or(ApiOrderSkipReason::MissingOrInvalidField)?;
    let has_external_call = ext_state != "NoExtCall";

    let os = api.order_struct.as_ref();
    let nonce = os
        .and_then(|s| s.maker_order_nonce)
        .or(api.maker_order_nonce)
        .ok_or_else(|| {
            warn!(order_id = %order_id, "skipping DLN API order missing makerOrderNonce");
            ApiOrderSkipReason::MissingOrInvalidField
        })?;
    let maker_src = parse_required_hex_address(
        os.and_then(|s| s.maker_src.as_ref())
            .or(api.maker_src.as_ref()),
    )
    .ok_or_else(|| {
        warn!(order_id = %order_id, "skipping DLN API order missing/invalid makerSrc");
        ApiOrderSkipReason::MissingOrInvalidField
    })?;
    let receiver_dst = parse_required_hex_address(
        os.and_then(|s| s.receiver_dst.as_ref())
            .or(api.receiver_dst.as_ref()),
    )
    .ok_or_else(|| {
        warn!(order_id = %order_id, "skipping DLN API order missing/invalid receiverDst");
        ApiOrderSkipReason::MissingOrInvalidField
    })?;
    let give_patch_authority_src = parse_required_hex_address(
        os.and_then(|s| s.give_patch_authority_src.as_ref())
            .or(api.give_patch_authority_src.as_ref()),
    )
    .ok_or_else(|| {
        warn!(order_id = %order_id, "skipping DLN API order missing/invalid givePatchAuthoritySrc");
        ApiOrderSkipReason::MissingOrInvalidField
    })?;
    let order_authority_address_dst = parse_required_hex_address(
        os.and_then(|s| s.order_authority_address_dst.as_ref())
            .or(api.order_authority_address_dst.as_ref()),
    )
    .ok_or_else(|| {
        warn!(order_id = %order_id, "skipping DLN API order missing/invalid orderAuthorityAddressDst");
        ApiOrderSkipReason::MissingOrInvalidField
    })?;

    // Unparseable `allowedTakerDst` MUST fail loudly (NEVER coerce to `None`!).
    let allowed_taker_dst = parse_optional_hex_address_strict(
        os.and_then(|s| s.allowed_taker_dst.as_ref())
            .or(api.allowed_taker_dst.as_ref()),
    )
    .map_err(|_| {
        warn!(order_id = %order_id, "skipping DLN API order with unparseable allowedTakerDst");
        ApiOrderSkipReason::MissingOrInvalidField
    })?;
    let allowed_cancel_beneficiary_src = parse_optional_hex_address_strict(
        os.and_then(|s| s.allowed_cancel_beneficiary_src.as_ref())
            .or(api.allowed_cancel_beneficiary_src.as_ref()),
    )
    .map_err(|_| {
        warn!(
            order_id = %order_id,
            "skipping DLN API order with unparseable allowedCancelBeneficiarySrc"
        );
        ApiOrderSkipReason::MissingOrInvalidField
    })?;

    let external_call_bytes = parse_optional_hex_bytes_strict(
        os.and_then(|s| s.external_call.as_ref())
            .or(api.external_call.as_ref()),
    )
    .map_err(|_| {
        warn!(order_id = %order_id, "skipping DLN API order with invalid externalCall hex");
        ApiOrderSkipReason::MissingOrInvalidField
    })?;
    if has_external_call && external_call_bytes.is_empty() {
        // Never invent `0xdeadbeef` for external calls!
        warn!(
            order_id = %order_id,
            external_call_state = ext_state,
            "skipping DLN API order with externalCallState != NoExtCall and missing raw externalCall bytes"
        );
        return Err(ApiOrderSkipReason::MissingOrInvalidField);
    }

    let dln_order = DlnOrder {
        makerOrderNonce: nonce,
        makerSrc: Bytes::copy_from_slice(maker_src.as_slice()),
        giveChainId: U256::from(
            chain_to_dln_chain_id(src_chain).ok_or(ApiOrderSkipReason::MissingOrInvalidField)?,
        ),
        giveTokenAddress: Bytes::copy_from_slice(give_token.as_slice()),
        giveAmount: give_amount_u256,
        takeChainId: U256::from(
            chain_to_dln_chain_id(dst_chain).ok_or(ApiOrderSkipReason::MissingOrInvalidField)?,
        ),
        takeTokenAddress: Bytes::copy_from_slice(take_token.as_slice()),
        takeAmount: take_amount_u256,
        receiverDst: Bytes::copy_from_slice(receiver_dst.as_slice()),
        givePatchAuthoritySrc: Bytes::copy_from_slice(give_patch_authority_src.as_slice()),
        orderAuthorityAddressDst: Bytes::copy_from_slice(order_authority_address_dst.as_slice()),
        allowedTakerDst: allowed_taker_dst
            .map(|a| Bytes::copy_from_slice(a.as_slice()))
            .unwrap_or_default(),
        allowedCancelBeneficiarySrc: allowed_cancel_beneficiary_src
            .map(|a| Bytes::copy_from_slice(a.as_slice()))
            .unwrap_or_default(),
        externalCall: external_call_bytes,
    };

    // Exact cryptographic verification: local `DlnOrderLib.getOrderId(&dln_order) == order_id` (H6).
    let computed_id =
        get_order_id(&dln_order).map_err(|_| ApiOrderSkipReason::MissingOrInvalidField)?;
    if computed_id != order_id {
        warn!(
            computed = %computed_id,
            reported = %order_id,
            "skipping DLN API order failing local getOrderId verification"
        );
        return Err(ApiOrderSkipReason::OrderIdMismatch);
    }

    *mono_cursor = mono_cursor.saturating_add(5_000_000);
    let wall_ns = clock.mono_to_wall_ns(*mono_cursor);
    let created_ts_s = api.creation_timestamp.unwrap_or(fallback_ts_s);
    let origin_block = *base_blocks
        .get(&src_chain)
        .ok_or(ApiOrderSkipReason::MissingOrInvalidField)?;
    let origin_block_hash = *initial_hashes
        .get(&src_chain)
        .ok_or(ApiOrderSkipReason::MissingOrInvalidField)?;
    let base_fee = default_chain_gas_gate_configs()
        .get(&src_chain)
        .map_or(Wei::from_gwei(1), |c| Wei(c.default_base_fee_wei));

    Ok((
        DefiEvent {
            chain: src_chain,
            block_number: origin_block,
            block_hash: origin_block_hash,
            block_timestamp_s: fallback_ts_s,
            base_fee_wei: base_fee,
            timings: EventTimings::from_wire(*mono_cursor, wall_ns, 0),
            payload: DefiPayload::DlnOrderCreated {
                order_id,
                src_chain,
                dst_chain,
                give_token,
                give_amount: RawAmount(give_amount_u256),
                take_token,
                take_amount: RawAmount(take_amount_u256),
                allowed_taker_dst,
                has_external_call,
                created_ts_s,
                raw_order_data: encode_dln_order(&dln_order),
            },
        },
        order_id,
        dst_chain,
    ))
}
