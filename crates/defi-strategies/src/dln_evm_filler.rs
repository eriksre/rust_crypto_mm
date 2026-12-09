//! Strategy 4 (`dln_evm_filler`): deBridge DLN Pure-EVM 6-Chain Cross-Chain & Cross-Asset
//! Intent Filler + Instant CEX Perp Delta Hedge + Batched `sendBatchEvmUnlock`.
//!
//! Pure, synchronous, deterministic `DefiStrategy` implementation:
//! - Zero `f64` on hot-path pricing, sizing, profit, or risk math.
//! - Zero `SystemTime::now()` / `Instant::now()` inside `DefiStrategy` methods.
//! - Bounded queues/maps with explicit drop/rejection counters (zero silent drops).
//! - Paired read-only async collector [`fetch_live_dln_events`] for live shadow & fixture capture.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::str::FromStr;
use std::time::Duration;

use alloy_primitives::{Address, B256, Bytes, U256, address};
use mm_core::{
    ClientOrderId, EventTimings, MarketEvent, MonotonicClock, NormalizedEvent, OrderIntent, Price,
    Qty, SCALE, Side, SymbolId, SymbolRegistry, TimeInForce, VenueId, parse_fixed_e8,
};
use mm_defi_core::{
    BroadcastMode, ChainId, DefiEvent, DefiIntent, DefiPayload, DefiStrategy, DefiTxIntent,
    MulticallReadSpec, RawAmount, StateUpdate, TokenMeta, TxOutcome, TxStatus, UsdE8, Wei,
};
use mm_defi_evm::calculate_tx_gas_cost_usd_e8;
use mm_defi_evm::protocols::dln::{
    CREATED_ORDER_TOPIC0, DLN_DESTINATION_ADDRESS, DLN_PHASE1_CHAINS, DLN_SOURCE_ADDRESS,
    DlnOrder, DlnOrderEvalInput, MAX_BATCH_EVM_UNLOCK_ORDERS, chain_to_dln_chain_id,
    debridge_gate_address, decode_created_order_log, decode_dln_order,
    decode_global_fixed_native_fee_return, decode_take_orders_return,
    default_gate_fixed_native_fee, dln_chain_id_to_chain, encode_dln_order,
    encode_fulfill_order_calldata, encode_global_fixed_native_fee_calldata,
    encode_send_batch_evm_unlock_calldata, evaluate_dln_order,
};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tracing::{debug, warn};

/// Multicall3 read tag for `IDeBridgeGate.globalFixedNativeFee()`.
pub const TAG_GATE_FIXED_NATIVE_FEE: u32 = 1;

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

/// Per-chain gas & `deBridgeGate` configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChainGasGateConfig {
    /// Measured/configured `deBridgeGate.globalFixedNativeFee()` in wei (updated dynamically via Multicall3).
    pub gate_fix_fee_wei: u128,
    /// Conservative fallback base fee in wei when no `NewHead` base fee has been observed yet.
    pub default_base_fee_wei: u128,
    /// EIP-1559 priority tip in wei.
    pub max_priority_fee_wei: u128,
    /// Conservative L1 data fee allowance in wei (for rollups like Arbitrum / Base).
    pub l1_data_fee_wei: u128,
    /// Fallback native gas-token USD price in `1e-8` used ONLY for gas/gate-fee estimation when
    /// no CEX tick for the gas token has arrived yet (NEVER used to value non-stablecoin order legs).
    pub fallback_native_price_usd_e8: i64,
}

/// Strategy configuration loaded from YAML (`config/defi_dln_evm_filler.example.yaml`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DlnEvmFillerConfig {
    /// Filler beneficiary EOA address receiving unlocked `giveAmount` on origin chains.
    #[serde(default = "default_unlock_beneficiary")]
    pub unlock_beneficiary: Address,
    /// CEX perp hedge venue for non-stablecoin fills (default `Hyperliquid`).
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
    /// Maximum monotonic age of CEX reference price for non-stablecoin fills (default `2_000 ms`).
    #[serde(default = "default_max_cex_price_age_ns")]
    pub max_cex_price_age_ns: u64,
    /// Ticket notional above which BSC/Polygon require `reorg_chain_large_ticket_confirmations` (default `$5,000`).
    #[serde(default = "default_reorg_shield_notional_usd_e8")]
    pub reorg_shield_notional_usd_e8: i128,
    /// Minimum origin confirmations on fast-finality chains (Arb/Base/HyperEVM/Avax) and small tickets (default `1`).
    #[serde(default = "default_fast_chain_confirmations")]
    pub fast_chain_confirmations: u64,
    /// Minimum origin confirmations on BSC/Polygon for tickets `> $5,000` (default `3`).
    #[serde(default = "default_reorg_chain_large_ticket_confirmations")]
    pub reorg_chain_large_ticket_confirmations: u64,
    /// Target batch size used to amortize `deBridgeGate` unlock fee in order evaluation (`1..=50`, default `10`).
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
    /// Bounded capacity of pending-finality order queue.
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
    /// Per-chain gas and `deBridgeGate` defaults (merged with verified defaults if omitted).
    #[serde(default = "default_chain_gas_gate_configs")]
    pub chain_configs: BTreeMap<ChainId, ChainGasGateConfig>,
}

const fn default_unlock_beneficiary() -> Address {
    address!("0x000000000000000000000000000000000000d1a0")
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
const fn default_reorg_shield_notional_usd_e8() -> i128 {
    DEFAULT_REORG_SHIELD_NOTIONAL_USD_E8
}
const fn default_fast_chain_confirmations() -> u64 {
    1
}
const fn default_reorg_chain_large_ticket_confirmations() -> u64 {
    3
}
const fn default_unlock_batch_target() -> u32 {
    10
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

impl Default for DlnEvmFillerConfig {
    fn default() -> Self {
        Self {
            unlock_beneficiary: default_unlock_beneficiary(),
            hedge_venue: default_hedge_venue(),
            min_order_notional_usd_e8: default_min_order_notional_usd_e8(),
            min_net_profit_usd_e8: default_min_net_profit_usd_e8(),
            min_net_profit_bps: default_min_net_profit_bps(),
            cex_hedge_cost_bps: default_cex_hedge_cost_bps(),
            cex_hedge_collar_bps: default_cex_hedge_collar_bps(),
            rebalance_reserve_bps: default_rebalance_reserve_bps(),
            max_cex_price_age_ns: default_max_cex_price_age_ns(),
            reorg_shield_notional_usd_e8: default_reorg_shield_notional_usd_e8(),
            fast_chain_confirmations: default_fast_chain_confirmations(),
            reorg_chain_large_ticket_confirmations: default_reorg_chain_large_ticket_confirmations(
            ),
            unlock_batch_target: default_unlock_batch_target(),
            unlock_batch_count_trigger: default_unlock_batch_count_trigger(),
            unlock_locked_capital_pct: default_unlock_locked_capital_pct(),
            unlock_max_age_s: default_unlock_max_age_s(),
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
        if self.unlock_beneficiary == Address::ZERO {
            return Err(DlnFillerConfigError::Invalid(
                "unlock_beneficiary must not be zero address".into(),
            ));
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

/// Verified Wave-2 default gas and `deBridgeGate` native fee settings for all 6 Phase-1 chains.
pub fn default_chain_gas_gate_configs() -> BTreeMap<ChainId, ChainGasGateConfig> {
    let mut map = BTreeMap::new();
    map.insert(
        ChainId::Arbitrum,
        ChainGasGateConfig {
            gate_fix_fee_wei: default_gate_fixed_native_fee(ChainId::Arbitrum).unwrap().0,
            default_base_fee_wei: 100_000_000, // 0.1 gwei
            max_priority_fee_wei: 10_000_000,  // 0.01 gwei
            l1_data_fee_wei: 20_000_000_000_000, // 0.00002 ETH
            fallback_native_price_usd_e8: 150_000_000_000, // $1,500
        },
    );
    map.insert(
        ChainId::Base,
        ChainGasGateConfig {
            gate_fix_fee_wei: default_gate_fixed_native_fee(ChainId::Base).unwrap().0,
            default_base_fee_wei: 50_000_000, // 0.05 gwei
            max_priority_fee_wei: 10_000_000, // 0.01 gwei
            l1_data_fee_wei: 10_000_000_000_000, // 0.00001 ETH
            fallback_native_price_usd_e8: 150_000_000_000,
        },
    );
    map.insert(
        ChainId::Bsc,
        ChainGasGateConfig {
            gate_fix_fee_wei: default_gate_fixed_native_fee(ChainId::Bsc).unwrap().0,
            default_base_fee_wei: 1_000_000_000, // 1 gwei
            max_priority_fee_wei: 100_000_000,   // 0.1 gwei
            l1_data_fee_wei: 0,
            fallback_native_price_usd_e8: 46_000_000_000, // $460
        },
    );
    map.insert(
        ChainId::Polygon,
        ChainGasGateConfig {
            gate_fix_fee_wei: default_gate_fixed_native_fee(ChainId::Polygon).unwrap().0,
            default_base_fee_wei: 40_000_000_000, // 40 gwei
            max_priority_fee_wei: 30_000_000_000, // 30 gwei
            l1_data_fee_wei: 0,
            fallback_native_price_usd_e8: 10_000_000, // $0.10
        },
    );
    map.insert(
        ChainId::Avalanche,
        ChainGasGateConfig {
            gate_fix_fee_wei: default_gate_fixed_native_fee(ChainId::Avalanche).unwrap().0,
            default_base_fee_wei: 25_000_000_000, // 25 gwei
            max_priority_fee_wei: 2_000_000_000,  // 2 gwei
            l1_data_fee_wei: 0,
            fallback_native_price_usd_e8: 600_000_000, // $6.00
        },
    );
    map.insert(
        ChainId::HyperEvm,
        ChainGasGateConfig {
            gate_fix_fee_wei: default_gate_fixed_native_fee(ChainId::HyperEvm).unwrap().0,
            default_base_fee_wei: 1_000_000_000, // 1 gwei
            max_priority_fee_wei: 100_000_000,   // 0.1 gwei
            l1_data_fee_wei: 0,
            fallback_native_price_usd_e8: 6_200_000_000, // $62.00
        },
    );
    map
}

/// Deterministic counters for every decision and rejection path (zero silent drops).
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct DlnFillerStats {
    pub orders_evaluated: u64,
    pub orders_filled: u64,
    pub cex_hedges_emitted: u64,
    pub batch_unlocks_emitted: u64,
    pub orders_unlocked_total: u64,
    pub queued_for_finality: u64,
    pub rejected_unsupported_chain: u64,
    pub rejected_restricted_taker: u64,
    pub rejected_external_call: u64,
    pub rejected_already_taken: u64,
    pub rejected_unlisted_token: u64,
    pub rejected_stale_cex_price: u64,
    pub rejected_dust: u64,
    pub rejected_below_profit_floor: u64,
    pub rejected_invalid_order_data: u64,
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
    raw_order_data: Bytes,
}

#[derive(Debug, Clone)]
struct PendingFinalityEntry {
    candidate: CandidateOrder,
    required_confirmations: u64,
    queued_ts_s: u64,
}

#[derive(Debug, Clone)]
struct InFlightFill {
    order_id: B256,
    src_chain: ChainId,
    dst_chain: ChainId,
    locked_capital_usd_e8: UsdE8,
    claimable_spread_usd_e8: UsdE8,
    filled_ts_s: u64,
}

#[derive(Debug, Clone)]
struct ConfirmedUnlockEntry {
    order_id: B256,
    locked_capital_usd_e8: UsdE8,
    claimable_spread_usd_e8: UsdE8,
    filled_ts_s: u64,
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
    claimable_spread_usd_e8: i128,
    filled_ts_s: u64,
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
    gate_fees_wei: BTreeMap<ChainId, Wei>,
    cex_quotes: HashMap<DlnAssetKind, CexMidQuote>,
    taken_or_filled_orders: HashMap<B256, ()>,
    taken_order_ring: VecDeque<B256>,
    pending_finality: VecDeque<PendingFinalityEntry>,
    in_flight_fills_by_dst: BTreeMap<ChainId, VecDeque<InFlightFill>>,
    confirmed_unlocks: BTreeMap<(ChainId, ChainId), CorridorUnlockQueue>,
    next_client_order_id: u64,
    stats: DlnFillerStats,
}

impl DlnEvmFiller {
    pub fn new(mut cfg: DlnEvmFillerConfig) -> Result<Self, DlnFillerConfigError> {
        // Fill any omitted chain configs from verified Wave-2 defaults.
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
        let mut gate_fees_wei = BTreeMap::new();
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
            if let Some(cc) = cfg.chain_configs.get(&chain) {
                gate_fees_wei.insert(chain, Wei(cc.gate_fix_fee_wei));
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
            gate_fees_wei,
            cex_quotes: HashMap::new(),
            taken_or_filled_orders: HashMap::with_capacity(tracked_cap.min(1024)),
            taken_order_ring: VecDeque::with_capacity(tracked_cap.min(1024)),
            pending_finality: VecDeque::with_capacity(pending_cap.min(256)),
            in_flight_fills_by_dst: BTreeMap::new(),
            confirmed_unlocks: BTreeMap::new(),
            next_client_order_id: 1,
            stats: DlnFillerStats::default(),
        })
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

    /// Marks an `order_id` as already taken on-chain (e.g. from a live `takeOrders` RPC pre-check).
    pub fn mark_order_taken(&mut self, order_id: B256) {
        self.record_tracked_order(order_id);
    }

    /// Directly registers a confirmed fill for unlock scheduling (used by live receipt watchers
    /// or tests verifying batch-unlock triggers).
    pub fn record_confirmed_fill_for_unlock(
        &mut self,
        order_id: B256,
        src_chain: ChainId,
        dst_chain: ChainId,
        locked_capital_usd_e8: UsdE8,
        claimable_spread_usd_e8: UsdE8,
        filled_ts_s: u64,
    ) {
        self.record_tracked_order(order_id);
        let q = self
            .confirmed_unlocks
            .entry((src_chain, dst_chain))
            .or_default();
        q.entries.push_back(ConfirmedUnlockEntry {
            order_id,
            locked_capital_usd_e8,
            claimable_spread_usd_e8,
            filled_ts_s,
        });
        q.total_locked_usd_e8 = UsdE8(
            q.total_locked_usd_e8
                .0
                .saturating_add(locked_capital_usd_e8.0.max(0)),
        );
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

    fn update_chain_head(&mut self, event: &DefiEvent) {
        if event.block_number == 0 {
            return;
        }
        let entry = self
            .chain_heads
            .entry(event.chain)
            .or_insert(ChainHeadState {
                block_number: event.block_number,
                base_fee_wei: event.base_fee_wei,
                block_timestamp_s: event.block_timestamp_s,
            });
        if event.block_number >= entry.block_number {
            entry.block_number = event.block_number;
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
                    } else if *target == DLN_DESTINATION_ADDRESS
                        && let Ok(take_state) = decode_take_orders_return(return_data)
                        && take_state.is_already_taken()
                    {
                        debug!(
                            chain = %chain,
                            taker = %take_state.taker_address,
                            status = ?take_state.status,
                            "dln_evm_filler observed taken order from takeOrders multicall"
                        );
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
                                    UsdE8(p.claimable_spread_usd_e8),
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

    fn resolve_native_gas_price_e8(&self, chain: ChainId, now_mono_ns: u64) -> Option<i64> {
        let gas_asset = DlnAssetKind::native_gas_asset(chain)?;
        if let Some(fresh) = self.resolve_fresh_asset_price_e8(gas_asset, now_mono_ns) {
            return Some(fresh);
        }
        self.cfg
            .chain_configs
            .get(&chain)
            .map(|c| c.fallback_native_price_usd_e8)
            .filter(|&p| p > 0)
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

    fn handle_candidate_order(
        &mut self,
        candidate: CandidateOrder,
        now_mono_ns: u64,
        now_ts_s: u64,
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

        // 3. Canonical per-chain token allowlist.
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

        // 4. Fresh CEX price check (mandatory <= 2_000 ms for any non-stablecoin leg).
        let Some(give_price_e8) =
            self.resolve_fresh_asset_price_e8(give_tok.asset_kind, now_mono_ns)
        else {
            self.stats.rejected_stale_cex_price += 1;
            return;
        };
        let Some(take_price_e8) =
            self.resolve_fresh_asset_price_e8(take_tok.asset_kind, now_mono_ns)
        else {
            self.stats.rejected_stale_cex_price += 1;
            return;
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

        // 5. Dust filter (< $250).
        if approx_give_usd.0 < self.cfg.min_order_notional_usd_e8
            || approx_take_usd.0 < self.cfg.min_order_notional_usd_e8
        {
            self.stats.rejected_dust += 1;
            return;
        }

        // 6. Origin-chain finality / reorg shield.
        let req_confs = self.required_confirmations(candidate.src_chain, approx_take_usd);
        let current_src_head = self
            .chain_heads
            .get(&candidate.src_chain)
            .map_or(0, |h| h.block_number);
        let confs = if candidate.origin_block == 0 {
            0
        } else {
            current_src_head.saturating_sub(candidate.origin_block)
        };

        if confs < req_confs {
            self.enqueue_pending_finality(candidate, req_confs, now_ts_s);
            return;
        }

        // Finalized: evaluate exact all-in profit and emit paired intents!
        self.evaluate_and_emit_fill(
            &candidate,
            &give_tok,
            &take_tok,
            give_price_e8,
            take_price_e8,
            now_mono_ns,
            now_ts_s,
            out,
        );
    }

    fn enqueue_pending_finality(
        &mut self,
        candidate: CandidateOrder,
        required_confirmations: u64,
        queued_ts_s: u64,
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
            queued_ts_s,
        });
        self.stats.queued_for_finality += 1;
    }

    fn drain_finalized_orders(
        &mut self,
        src_chain: ChainId,
        new_head_block: u64,
        now_mono_ns: u64,
        now_ts_s: u64,
        out: &mut Vec<DefiIntent>,
    ) {
        if self.pending_finality.is_empty() {
            return;
        }
        let mut ready = Vec::new();
        let mut remaining = VecDeque::with_capacity(self.pending_finality.len());
        while let Some(entry) = self.pending_finality.pop_front() {
            if self
                .taken_or_filled_orders
                .contains_key(&entry.candidate.order_id)
            {
                self.stats.rejected_already_taken += 1;
                continue;
            }
            if now_ts_s > entry.queued_ts_s
                && now_ts_s.saturating_sub(entry.queued_ts_s) > self.cfg.max_pending_order_age_s
            {
                self.stats.dropped_expired_finality += 1;
                continue;
            }
            if entry.candidate.src_chain == src_chain
                && entry.candidate.origin_block > 0
                && new_head_block.saturating_sub(entry.candidate.origin_block)
                    >= entry.required_confirmations
            {
                ready.push(entry.candidate);
            } else {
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
            let Some(give_price_e8) =
                self.resolve_fresh_asset_price_e8(give_tok.asset_kind, now_mono_ns)
            else {
                self.stats.rejected_stale_cex_price += 1;
                continue;
            };
            let Some(take_price_e8) =
                self.resolve_fresh_asset_price_e8(take_tok.asset_kind, now_mono_ns)
            else {
                self.stats.rejected_stale_cex_price += 1;
                continue;
            };

            self.evaluate_and_emit_fill(
                &candidate,
                &give_tok,
                &take_tok,
                give_price_e8,
                take_price_e8,
                now_mono_ns,
                now_ts_s,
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
        now_ts_s: u64,
        out: &mut Vec<DefiIntent>,
    ) {
        // Validate raw ABI-encoded DlnOrder before risking capital.
        let Ok(dln_order) = decode_dln_order(&candidate.raw_order_data) else {
            self.stats.rejected_invalid_order_data += 1;
            return;
        };
        if !dln_order.allowedTakerDst.is_empty()
            || !dln_order.externalCall.is_empty()
            || dln_order.giveAmount != candidate.give_amount.0
            || dln_order.takeAmount != candidate.take_amount.0
        {
            self.stats.rejected_invalid_order_data += 1;
            return;
        }

        let Some((base_fee, max_fee, priority_fee, l1_data_fee)) =
            self.compute_gas_params(candidate.dst_chain)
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

        let Ok(dst_gas_cost_usd_e8) = calculate_tx_gas_cost_usd_e8(
            self.cfg.fulfill_gas_limit,
            base_fee,
            max_fee,
            priority_fee,
            l1_data_fee,
            dst_native_price_e8,
        ) else {
            self.stats.rejected_invalid_order_data += 1;
            return;
        };

        let gate_fix_fee_wei = self
            .gate_fees_wei
            .get(&candidate.dst_chain)
            .copied()
            .or_else(|| default_gate_fixed_native_fee(candidate.dst_chain))
            .unwrap_or(Wei::ZERO);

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
            dst_native_price_usd_e8: dst_native_price_e8,
            unlock_batch_target: self.cfg.unlock_batch_target,
            rebalance_reserve_bps: self.cfg.rebalance_reserve_bps,
        }) else {
            self.stats.rejected_invalid_order_data += 1;
            return;
        };

        // Enforce dust filter & minimum profit floor: net_profit >= max($1.50, 12 bps)
        if eval.give_value_usd_e8.0 < self.cfg.min_order_notional_usd_e8
            || eval.take_value_usd_e8.0 < self.cfg.min_order_notional_usd_e8
        {
            self.stats.rejected_dust += 1;
            return;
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

        // Compute native msg.value when taking native ETH/BNB/AVAX/HYPE.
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
            self.cfg.unlock_beneficiary,
        );

        let target_block = self
            .chain_heads
            .get(&candidate.dst_chain)
            .map_or(candidate.origin_block, |h| h.block_number);

        let non_gas_fees_usd_e8 = UsdE8(
            eval.cex_hedge_cost_usd_e8
                .0
                .saturating_add(eval.amortized_unlock_fee_usd_e8.0)
                .saturating_add(eval.rebalance_reserve_usd_e8.0),
        );

        let mut involved_tokens = Vec::with_capacity(2);
        if let Ok(m) = give_tok.to_token_meta() {
            involved_tokens.push(m);
        }
        if let Ok(m) = take_tok.to_token_meta() {
            involved_tokens.push(m);
        }

        // Emit DlnDestination.fulfillOrder EVM intent.
        out.push(DefiIntent::EvmTx(DefiTxIntent {
            intent_id: 0,
            strategy_id: self.id().to_string(),
            from: None,
            chain: candidate.dst_chain,
            target_block,
            max_valid_block: target_block.saturating_add(self.cfg.max_valid_blocks_ahead),
            to: DLN_DESTINATION_ADDRESS,
            calldata,
            value_wei,
            gas_limit: self.cfg.fulfill_gas_limit,
            max_fee_per_gas: max_fee,
            max_priority_fee_per_gas: priority_fee,
            expected_gross_profit_usd_e8: eval.gross_spread_usd_e8,
            estimated_gas_cost_usd_e8: eval.dst_gas_cost_usd_e8,
            estimated_flash_fee_usd_e8: non_gas_fees_usd_e8,
            notional_usd_e8: eval.take_value_usd_e8,
            min_out_guard: Some((candidate.give_token, candidate.give_amount)),
            slippage_bps: None,
            broadcast_mode: BroadcastMode::PublicFanout,
            involved_tokens,
            approval_amount: None,
            is_inventory_expanding: true,
            is_risk_reducing: false,
            waive_eth_call_sim: false,
        }));

        // Emit paired instant CEX delta hedge OrderIntent(s) for non-stablecoin exposure.
        if needs_cex_hedge {
            if !take_tok.asset_kind.is_stablecoin() {
                // Taker delivers volatile take_token on dst -> short take_token -> BUY (Bid) perp hedge.
                if let Some(hedge) = self.build_cex_hedge_intent(
                    take_tok.asset_kind,
                    Side::Bid,
                    candidate.take_amount,
                    take_tok.decimals,
                    take_price_e8,
                    now_mono_ns,
                ) {
                    out.push(DefiIntent::CexOrder(hedge));
                    self.stats.cex_hedges_emitted += 1;
                }
            }
            if !give_tok.asset_kind.is_stablecoin() {
                // Taker claims volatile give_token on src -> long give_token -> SELL (Ask) perp hedge.
                if let Some(hedge) = self.build_cex_hedge_intent(
                    give_tok.asset_kind,
                    Side::Ask,
                    candidate.give_amount,
                    give_tok.decimals,
                    give_price_e8,
                    now_mono_ns,
                ) {
                    out.push(DefiIntent::CexOrder(hedge));
                    self.stats.cex_hedges_emitted += 1;
                }
            }
        }

        // Record order as taken & track in-flight fill for on_tx_outcome unlock promotion.
        self.record_tracked_order(candidate.order_id);
        self.stats.orders_filled += 1;
        let fill_q = self
            .in_flight_fills_by_dst
            .entry(candidate.dst_chain)
            .or_default();
        if fill_q.len() >= self.cfg.max_pending_finality_orders {
            let _ = fill_q.pop_front();
        }
        fill_q.push_back(InFlightFill {
            order_id: candidate.order_id,
            src_chain: candidate.src_chain,
            dst_chain: candidate.dst_chain,
            locked_capital_usd_e8: eval.take_value_usd_e8,
            claimable_spread_usd_e8: eval.gross_spread_usd_e8,
            filled_ts_s: now_ts_s,
        });
    }

    fn build_cex_hedge_intent(
        &mut self,
        asset: DlnAssetKind,
        side: Side,
        raw_amount: RawAmount,
        decimals: u8,
        mid_price_e8: i64,
        now_mono_ns: u64,
    ) -> Option<OrderIntent> {
        let symbol = *self.asset_to_symbol.get(&asset)?;
        let qty_rescaled = raw_amount.rescale_floor(decimals, 8).ok()?;
        let qty_i64 = i64::try_from(qty_rescaled.0).ok()?;
        if qty_i64 <= 0 || mid_price_e8 <= 0 {
            return None;
        }
        let collar = i128::from(self.cfg.cex_hedge_collar_bps);
        let mid_i128 = i128::from(mid_price_e8);
        let limit_px_i128 = match side {
            Side::Bid => mid_i128.saturating_mul(10_000 + collar) / 10_000,
            Side::Ask => mid_i128.saturating_mul(10_000i128.saturating_sub(collar)) / 10_000,
        };
        let limit_px = i64::try_from(limit_px_i128).ok()?;
        if limit_px <= 0 {
            return None;
        }

        let cid = ClientOrderId(self.next_client_order_id);
        self.next_client_order_id = self.next_client_order_id.saturating_add(1);

        Some(OrderIntent {
            client_order_id: cid,
            venue: self.cfg.hedge_venue,
            symbol,
            side,
            price: Price::from_raw(limit_px),
            qty: Qty::from_raw(qty_i64),
            tif: TimeInForce::Ioc,
            reduce_only: false,
            created_mono_ns: now_mono_ns,
        })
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
    fn maybe_emit_batch_unlocks(
        &mut self,
        now_mono_ns: u64,
        now_ts_s: u64,
        out: &mut Vec<DefiIntent>,
    ) {
        let corridors: Vec<(ChainId, ChainId)> = self.confirmed_unlocks.keys().copied().collect();

        for (src_chain, dst_chain) in corridors {
            let budget = self.corridor_budget_usd_e8(src_chain, dst_chain);
            let capital_threshold = budget
                .saturating_mul(i128::from(self.cfg.unlock_locked_capital_pct))
                / 100;

            loop {
                let should_fire = {
                    let Some(q) = self.confirmed_unlocks.get(&(src_chain, dst_chain)) else {
                        break;
                    };
                    if q.entries.is_empty() {
                        break;
                    }
                    let count_hit = q.entries.len() >= self.cfg.unlock_batch_count_trigger;
                    let capital_hit = q.total_locked_usd_e8.0 >= capital_threshold;
                    let age_hit = q.entries.front().is_some_and(|oldest| {
                        now_ts_s >= oldest.filled_ts_s
                            && now_ts_s.saturating_sub(oldest.filled_ts_s)
                                >= self.cfg.unlock_max_age_s
                    });
                    count_hit || capital_hit || age_hit
                };

                if !should_fire {
                    break;
                }

                let mut order_ids = Vec::with_capacity(MAX_BATCH_EVM_UNLOCK_ORDERS);
                let mut batch_locked = UsdE8::ZERO;
                let mut batch_spread = UsdE8::ZERO;
                {
                    let q = self
                        .confirmed_unlocks
                        .get_mut(&(src_chain, dst_chain))
                        .expect("corridor present");
                    let take_n = q.entries.len().min(MAX_BATCH_EVM_UNLOCK_ORDERS);
                    for _ in 0..take_n {
                        if let Some(entry) = q.entries.pop_front() {
                            order_ids.push(entry.order_id);
                            batch_locked = UsdE8(
                                batch_locked
                                    .0
                                    .saturating_add(entry.locked_capital_usd_e8.0),
                            );
                            batch_spread = UsdE8(
                                batch_spread
                                    .0
                                    .saturating_add(entry.claimable_spread_usd_e8.0),
                            );
                            q.total_locked_usd_e8 = UsdE8(
                                q.total_locked_usd_e8
                                    .0
                                    .saturating_sub(entry.locked_capital_usd_e8.0)
                                    .max(0),
                            );
                        }
                    }
                }

                if order_ids.is_empty() {
                    break;
                }

                let batch_len = order_ids.len();
                let Ok(calldata) = encode_send_batch_evm_unlock_calldata(
                    order_ids,
                    self.cfg.unlock_beneficiary,
                    U256::ZERO,
                ) else {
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

                let gate_fix_fee_wei = self
                    .gate_fees_wei
                    .get(&dst_chain)
                    .copied()
                    .or_else(|| default_gate_fixed_native_fee(dst_chain))
                    .unwrap_or(Wei::ZERO);
                let Ok(gate_fee_usd_e8) = gate_fix_fee_wei.to_usd_e8_ceil(dst_native_price_e8)
                else {
                    break;
                };

                let target_block = self
                    .chain_heads
                    .get(&dst_chain)
                    .map_or(1, |h| h.block_number);

                out.push(DefiIntent::EvmTx(DefiTxIntent {
                    intent_id: 0,
                    strategy_id: self.id().to_string(),
                    from: None,
                    chain: dst_chain,
                    target_block,
                    max_valid_block: target_block.saturating_add(self.cfg.max_valid_blocks_ahead),
                    to: DLN_DESTINATION_ADDRESS,
                    calldata,
                    value_wei: gate_fix_fee_wei,
                    gas_limit,
                    max_fee_per_gas: max_fee,
                    max_priority_fee_per_gas: priority_fee,
                    expected_gross_profit_usd_e8: batch_spread,
                    estimated_gas_cost_usd_e8: unlock_gas_usd_e8,
                    estimated_flash_fee_usd_e8: gate_fee_usd_e8,
                    notional_usd_e8: UsdE8::ZERO,
                    min_out_guard: None,
                    slippage_bps: None,
                    broadcast_mode: BroadcastMode::PublicFanout,
                    involved_tokens: Vec::new(),
                    approval_amount: None,
                    is_inventory_expanding: false,
                    is_risk_reducing: true,
                    waive_eth_call_sim: false,
                }));

                self.stats.batch_unlocks_emitted += 1;
                self.stats.orders_unlocked_total += batch_len as u64;
                let _ = batch_locked;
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
        self.update_chain_head(event);
        let now_mono_ns = event.timings.wire_recv_mono_ns;
        let now_ts_s = event.block_timestamp_s;

        match &event.payload {
            DefiPayload::NewHead { .. } => {
                self.drain_finalized_orders(
                    event.chain,
                    event.block_number,
                    now_mono_ns,
                    now_ts_s,
                    out,
                );
                self.maybe_emit_batch_unlocks(now_mono_ns, now_ts_s, out);
            }
            DefiPayload::CexRef(cex) => {
                self.ingest_cex_ref(cex, now_mono_ns);
            }
            DefiPayload::StateBatch { updates } => {
                self.ingest_state_batch(event.chain, updates);
                self.maybe_emit_batch_unlocks(now_mono_ns, now_ts_s, out);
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
                    raw_order_data: raw_order_data.clone(),
                };
                self.handle_candidate_order(candidate, now_mono_ns, now_ts_s, out);
                self.maybe_emit_batch_unlocks(now_mono_ns, now_ts_s, out);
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
                                raw_order_data: encode_dln_order(&decoded.order),
                            };
                            self.handle_candidate_order(candidate, now_mono_ns, now_ts_s, out);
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
        let Some(chain) = outcome.chain() else {
            return;
        };
        let Some(q) = self.in_flight_fills_by_dst.get_mut(&chain) else {
            return;
        };
        let Some(fill) = q.pop_front() else {
            return;
        };
        match &outcome.status {
            TxStatus::Confirmed => {
                self.record_confirmed_fill_for_unlock(
                    fill.order_id,
                    fill.src_chain,
                    fill.dst_chain,
                    fill.locked_capital_usd_e8,
                    fill.claimable_spread_usd_e8,
                    fill.filled_ts_s,
                );
            }
            TxStatus::Reverted | TxStatus::Dropped | TxStatus::Rejected { .. } => {
                warn!(
                    order_id = %fill.order_id,
                    chain = %chain,
                    status = ?outcome.status,
                    reason = ?outcome.reason,
                    "dln_evm_filler fill did not confirm; not queuing for unlock"
                );
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Read-only live DLN + CEX mid collector (async, bounded timeout, zero f64)
// ---------------------------------------------------------------------------

/// Configuration for [`fetch_live_dln_events`].
#[derive(Debug, Clone)]
pub struct LiveDlnCollectorConfig {
    pub stats_api_url: String,
    pub hyperliquid_info_url: String,
    pub binance_ticker_url: String,
    pub take_orders: usize,
    pub http_timeout: Duration,
}

impl Default for LiveDlnCollectorConfig {
    fn default() -> Self {
        Self {
            stats_api_url: DEFAULT_DLN_STATS_API_URL.to_string(),
            hyperliquid_info_url: DEFAULT_HYPERLIQUID_INFO_URL.to_string(),
            binance_ticker_url: DEFAULT_BINANCE_TICKER_URL.to_string(),
            take_orders: 100,
            http_timeout: Duration::from_secs(12),
        }
    }
}

#[derive(Debug, Error)]
pub enum LiveDlnCollectError {
    #[error("HTTP request to {endpoint} failed: {source}")]
    Http {
        endpoint: String,
        #[source]
        source: reqwest::Error,
    },
    #[error("HTTP {status} from {endpoint}")]
    HttpStatus { endpoint: String, status: u16 },
    #[error("invalid JSON response from {endpoint}: {reason}")]
    Parse { endpoint: String, reason: String },
    #[error("invalid collector config: {0}")]
    InvalidConfig(String),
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
    creation_timestamp: Option<u64>,
    external_call_state: Option<String>,
    give_offer_with_metadata: Option<ApiOffer>,
    take_offer_with_metadata: Option<ApiOffer>,
    order_struct: Option<ApiOrderStruct>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ApiOrderStruct {
    maker_order_nonce: Option<u64>,
    maker_src: Option<ApiStringVal>,
    receiver_dst: Option<ApiStringVal>,
    allowed_taker_dst: Option<ApiStringVal>,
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
#[serde(rename_all = "camelCase")]
struct BinanceBookTicker {
    symbol: String,
    bid_price: String,
    ask_price: String,
}

/// Fetches a live read-only snapshot of 6-chain EVM→EVM DLN orders from
/// `https://stats-api.dln.trade/api/Orders/filteredList` concurrently with synchronized
/// Hyperliquid (with explicit Binance fallback) CEX mid prices, returning normalized [`DefiEvent`]s
/// ready for shadow replay or fixture export.
pub async fn fetch_live_dln_events(
    cfg: &LiveDlnCollectorConfig,
) -> Result<Vec<DefiEvent>, LiveDlnCollectError> {
    if cfg.take_orders == 0 || cfg.take_orders > 500 {
        return Err(LiveDlnCollectError::InvalidConfig(
            "take_orders must be in 1..=500".into(),
        ));
    }

    let client = reqwest::Client::builder()
        .timeout(cfg.http_timeout)
        .user_agent("rust-crypto-mm-dln-collector/0.2")
        .build()
        .map_err(|source| LiveDlnCollectError::Http {
            endpoint: "reqwest::Client::build".into(),
            source,
        })?;

    let clock = MonotonicClock::new();

    // Run DLN order fetch and CEX reference mid fetch concurrently.
    let (orders_resp, cex_mids) = tokio::try_join!(
        fetch_dln_filtered_orders(&client, &cfg.stats_api_url, cfg.take_orders),
        fetch_cex_mids_with_fallback(&client, &cfg.hyperliquid_info_url, &cfg.binance_ticker_url),
    )?;

    let mut events = Vec::with_capacity(DLN_PHASE1_CHAINS.len() * 2 + cex_mids.len() + orders_resp.orders.len());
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

    // 1. Seed initial NewHead on every Phase-1 chain.
    let mut mono_cursor = now_mono;
    for (idx, &chain) in DLN_PHASE1_CHAINS.iter().enumerate() {
        mono_cursor = mono_cursor.saturating_add(1_000_000);
        let bn = base_blocks[&chain];
        let base_fee = default_chain_gas_gate_configs()
            .get(&chain)
            .map_or(Wei::from_gwei(1), |c| Wei(c.default_base_fee_wei));
        events.push(DefiEvent {
            chain,
            block_number: bn,
            block_hash: B256::repeat_byte((idx as u8).wrapping_add(1)),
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

    // 3. Emit normalized DlnOrderCreated events for every valid 6-chain EVM->EVM order.
    for (idx, api_ord) in orders_resp.orders.into_iter().enumerate() {
        let Some(ev) = convert_api_order_to_event(
            api_ord,
            idx as u64,
            &base_blocks,
            now_ts_s,
            &mut mono_cursor,
            &clock,
        ) else {
            continue;
        };
        events.push(ev);
    }

    // 4. Advance NewHead by +3 blocks on all 6 chains to confirm queued orders.
    for step in 1u64..=3 {
        for (idx, &chain) in DLN_PHASE1_CHAINS.iter().enumerate() {
            mono_cursor = mono_cursor.saturating_add(50_000_000); // +50 ms
            let bn = base_blocks[&chain] + step;
            let base_fee = default_chain_gas_gate_configs()
                .get(&chain)
                .map_or(Wei::from_gwei(1), |c| Wei(c.default_base_fee_wei));
            events.push(DefiEvent {
                chain,
                block_number: bn,
                block_hash: B256::repeat_byte(((idx as u8) + (step as u8)).wrapping_add(0x40)),
                block_timestamp_s: now_ts_s + step,
                base_fee_wei: base_fee,
                timings: EventTimings::from_wire(
                    mono_cursor,
                    clock.mono_to_wall_ns(mono_cursor),
                    0,
                ),
                payload: DefiPayload::NewHead {
                    parent_hash: B256::ZERO,
                    gas_used: 500_000,
                    gas_limit: 2_000_000,
                },
            });
        }
    }

    Ok(events)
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
    });
    let resp = client
        .post(url)
        .json(&body)
        .send()
        .await
        .map_err(|source| LiveDlnCollectError::Http {
            endpoint: url.to_string(),
            source,
        })?;
    if !resp.status().is_success() {
        return Err(LiveDlnCollectError::HttpStatus {
            endpoint: url.to_string(),
            status: resp.status().as_u16(),
        });
    }
    resp.json::<FilteredListResp>()
        .await
        .map_err(|e| LiveDlnCollectError::Parse {
            endpoint: url.to_string(),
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
                endpoint = hl_url,
                fallback = binance_url,
                "Hyperliquid allMids returned no matching assets; falling back to Binance bookTicker"
            );
            fetch_binance_mids(client, binance_url).await
        }
        Err(err) => {
            warn!(
                endpoint = hl_url,
                fallback = binance_url,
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
        .map_err(|source| LiveDlnCollectError::Http {
            endpoint: url.to_string(),
            source,
        })?;
    if !resp.status().is_success() {
        return Err(LiveDlnCollectError::HttpStatus {
            endpoint: url.to_string(),
            status: resp.status().as_u16(),
        });
    }
    let raw_map =
        resp.json::<HashMap<String, String>>()
            .await
            .map_err(|e| LiveDlnCollectError::Parse {
                endpoint: url.to_string(),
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
        .map_err(|source| LiveDlnCollectError::Http {
            endpoint: url.to_string(),
            source,
        })?;
    if !resp.status().is_success() {
        return Err(LiveDlnCollectError::HttpStatus {
            endpoint: url.to_string(),
            status: resp.status().as_u16(),
        });
    }
    let tickers =
        resp.json::<Vec<BinanceBookTicker>>()
            .await
            .map_err(|e| LiveDlnCollectError::Parse {
                endpoint: url.to_string(),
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

fn parse_api_chain_id(v: &ApiBigIntVal) -> Option<ChainId> {
    let raw = v
        .big_integer_value
        .or_else(|| v.string_value.as_deref().and_then(|s| s.parse::<u64>().ok()))?;
    dln_chain_id_to_chain(raw)
}

fn convert_api_order_to_event(
    api: ApiDlnOrder,
    idx: u64,
    base_blocks: &BTreeMap<ChainId, u64>,
    fallback_ts_s: u64,
    mono_cursor: &mut u64,
    clock: &MonotonicClock,
) -> Option<DefiEvent> {
    let order_id_str = api.order_id?.string_value?;
    let order_id = B256::from_str(order_id_str.trim()).ok()?;

    let give = api.give_offer_with_metadata?;
    let take = api.take_offer_with_metadata?;

    let src_chain = parse_api_chain_id(give.chain_id.as_ref()?)?;
    let dst_chain = parse_api_chain_id(take.chain_id.as_ref()?)?;

    let give_token = Address::from_str(give.token_address?.string_value?.trim()).ok()?;
    let take_token = Address::from_str(take.token_address?.string_value?.trim()).ok()?;
    let give_amount_u256 = U256::from_str_radix(give.amount?.string_value?.trim(), 10).ok()?;
    let take_amount_u256 = U256::from_str_radix(take.amount?.string_value?.trim(), 10).ok()?;

    let allowed_taker_dst = api
        .order_struct
        .as_ref()
        .and_then(|os| os.allowed_taker_dst.as_ref())
        .and_then(|s| s.string_value.as_deref())
        .filter(|s| !s.is_empty() && *s != "0x")
        .and_then(|s| Address::from_str(s.trim()).ok());

    let has_external_call = api
        .external_call_state
        .as_deref()
        .is_some_and(|st| st != "NoExtCall");

    let maker_src = api
        .order_struct
        .as_ref()
        .and_then(|os| os.maker_src.as_ref())
        .and_then(|s| s.string_value.as_deref())
        .and_then(|s| Address::from_str(s.trim()).ok())
        .unwrap_or(Address::repeat_byte(0xAA));

    let receiver_dst = api
        .order_struct
        .as_ref()
        .and_then(|os| os.receiver_dst.as_ref())
        .and_then(|s| s.string_value.as_deref())
        .and_then(|s| Address::from_str(s.trim()).ok())
        .unwrap_or(Address::repeat_byte(0xBB));

    let nonce = api
        .order_struct
        .as_ref()
        .and_then(|os| os.maker_order_nonce)
        .unwrap_or(idx + 1);

    let dln_order = DlnOrder {
        makerOrderNonce: nonce,
        makerSrc: Bytes::copy_from_slice(maker_src.as_slice()),
        giveChainId: U256::from(chain_to_dln_chain_id(src_chain)?),
        giveTokenAddress: Bytes::copy_from_slice(give_token.as_slice()),
        giveAmount: give_amount_u256,
        takeChainId: U256::from(chain_to_dln_chain_id(dst_chain)?),
        takeTokenAddress: Bytes::copy_from_slice(take_token.as_slice()),
        takeAmount: take_amount_u256,
        receiverDst: Bytes::copy_from_slice(receiver_dst.as_slice()),
        givePatchAuthoritySrc: Bytes::copy_from_slice(maker_src.as_slice()),
        orderAuthorityAddressDst: Bytes::copy_from_slice(receiver_dst.as_slice()),
        allowedTakerDst: allowed_taker_dst
            .map(|a| Bytes::copy_from_slice(a.as_slice()))
            .unwrap_or_default(),
        allowedCancelBeneficiarySrc: Bytes::new(),
        externalCall: if has_external_call {
            Bytes::from_static(&[0xde, 0xad, 0xbe, 0xef])
        } else {
            Bytes::new()
        },
    };

    *mono_cursor = mono_cursor.saturating_add(5_000_000);
    let wall_ns = clock.mono_to_wall_ns(*mono_cursor);
    let created_ts_s = api.creation_timestamp.unwrap_or(fallback_ts_s);
    let origin_block = *base_blocks.get(&src_chain)?;
    let base_fee = default_chain_gas_gate_configs()
        .get(&src_chain)
        .map_or(Wei::from_gwei(1), |c| Wei(c.default_base_fee_wei));

    Some(DefiEvent {
        chain: src_chain,
        block_number: origin_block,
        block_hash: B256::repeat_byte(((idx % 200) as u8).wrapping_add(0x10)),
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
    })
}
