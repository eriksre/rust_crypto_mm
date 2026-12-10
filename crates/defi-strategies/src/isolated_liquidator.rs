//! Strategy 1 (`isolated_liquidator`): Modular Lending Atomic Liquidator targeting:
//! - HyperEVM (`999`): Morpho Blue (repaid inside Morpho's `onMorphoLiquidate` callback, no flash
//!   loan) + HyperLend Aave-v3 (`4 bps` flashLoanSimple). Both paths pass live-fork tests in
//!   `contracts/test/FlashLiquidator.t.sol`.
//! - Monad (`143`): Morpho Blue + Euler v2 Reverse Dutch Auction (`EVC.batch`; not fork-tested,
//!   gated by `allow_unverified_euler` and refused by `validate_for_live`).
//!
//! Watched borrowers come from YAML plus [`discover_hyperevm_borrowers`] (Morpho API seed +
//! on-chain `Borrow` logs, verified at one pinned block).
//!
//! Hard invariants enforced synchronously on every event (zero `f64`, zero wall/monotonic syscalls):
//! 1. Strict `listed: true` market allowlist (rejects unlisted spam / exploded-IRM markets).
//! 2. Bad-debt rejection (`unwind_out_raw < debt_to_repay + flash_fee + min_profit_raw` or insolvent collateral).
//! 3. Dust floor (`debt_notional_usd_e8 >= $500` by default; eliminates `71%–102%` dust gas overpay).
//! 4. HyperEVM small-block gas cap (`gas_limit <= 1_800_000`, fitting 1s `2M`-gas small blocks).
//! 5. Dynamic gas-to-net-profit cap (`estimated_gas_cost_usd_e8 <= expected_net_profit_usd_e8 * 15 / 100`).
//! 6. Ready-to-sign `DefiIntent::EvmTx` carrying ABI-encoded `IFlashLiquidator` calldata,
//!    strict `min_out_guard`, verified token metadata, and target block expiry.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::hash::{BuildHasherDefault, Hasher};
use std::sync::OnceLock;
use std::time::Duration;

use alloy_primitives::{Address, B256, Bytes, U256, address, b256};
use alloy_sol_types::{SolCall, SolEvent};
use mm_core::{EventTimings, MonotonicClock};
use mm_defi_core::{
    BroadcastMode, ChainId, DefiEvent, DefiIntent, DefiPayload, DefiStrategy, DefiTxIntent,
    MulticallReadSpec, RawAmount, StateUpdate, TokenMeta, TxOutcome, UsdE8, Wei, pow10_u256,
};
use mm_defi_evm::math::{FEE_PPM_DENOM, calculate_tx_gas_cost_usd_e8};
use mm_defi_evm::protocols::lending::{
    EulerLiqParams, HYPEREVM_HYPERLEND_DATA_PROVIDER, HYPEREVM_HYPERLEND_POOL,
    HYPEREVM_HYPERLEND_PRICE_ORACLE, HYPEREVM_MORPHO_BLUE, HYPEREVM_POOL_KHYPE_WHYPE,
    HYPEREVM_POOL_USDC_USDT0, HYPEREVM_POOL_WHYPE_USDC, HYPEREVM_SMALL_BLOCK_GAS_CAP,
    HYPEREVM_TOKEN_KHYPE, HYPEREVM_TOKEN_UBTC, HYPEREVM_TOKEN_USDC, HYPEREVM_TOKEN_USDT0,
    HYPEREVM_TOKEN_WHYPE, HYPEREVM_TOKEN_WSTHYPE, HYPERLEND_FLASHLOAN_PREMIUM_BPS,
    HyperLendLiqParams, HyperLendReserveConfig, IAlgebraIntegralPool, IEulerVault,
    IHyperLendDataProvider, IHyperLendOracle, IHyperLendPool, IMorphoBlue, IMorphoOracle,
    LendingMathError, LendingProtocol, MONAD_EULER_EVC, MONAD_MORPHO_BLUE,
    MORPHO_FLASHLOAN_FEE_BPS, MORPHO_MIN_SEIZED_MIN_TOLERANCE_WEI, MORPHO_MIN_SEIZED_TOLERANCE_BPS,
    MarketParams, MorphoLiqParams, UnwindHopSpec, UnwindPlanParams, UnwindPoolKind,
    compute_morpho_market_id, encode_euler_check_liquidation_call,
    encode_euler_convert_to_shares_call, encode_euler_max_liquidation_discount_call,
    encode_flash_euler_liquidation, encode_flash_hyperlend_liquidation,
    encode_flash_morpho_liquidation, encode_hyperlend_get_configuration_call,
    encode_hyperlend_oracle_price_call, encode_hyperlend_user_account_data_call,
    encode_hyperlend_user_reserve_data_call, encode_morpho_market_call,
    encode_morpho_oracle_price_call, encode_morpho_position_call,
    euler_convert_assets_to_shares_down, euler_convert_shares_to_assets_down,
    euler_liquidation_quote, hyperlend_liquidation_quote, morpho_borrow_shares_to_assets_up,
    morpho_health_factor_wad, morpho_liquidation_quote, morpho_min_seized_collateral_down,
    morpho_repay_for_seized_assets, plan_liquidation_unwind, wad_u256,
};
use mm_defi_evm::{IUniswapV2Pair, IUniswapV3Pool, PoolHop};
use mm_defi_rpc::{
    BlockTag, HedgedRpcClient, RpcError, format_reqwest_error, redact_url, scrub_url_secrets,
};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tracing::{debug, warn};

/// Canonical `StateUpdate::CustomJson::kind` for borrower liquidation snapshots.
pub const BORROWER_SNAPSHOT_KIND: &str = "lending_borrower_snapshot";

/// Hard upper bound on tracked in-flight borrower dedup entries (bounded-memory invariant).
const MAX_IN_FLIGHT_ENTRIES: usize = 4_096;
/// Hard upper bound on cached pool states per strategy instance.
const MAX_CACHED_POOLS: usize = 1_024;
/// Hard upper bound on cached oracle USD prices.
const MAX_CACHED_ORACLES: usize = 1_024;
/// Hard upper bound on `max_watched_borrowers` (each HyperLend borrower costs 3 Multicall3 reads
/// per poll, so 2,000 borrowers is already a ~6,000-call `aggregate3`).
pub const MAX_WATCHED_BORROWERS_HARD_CAP: usize = 2_000;
/// Default HyperEVM Morpho AdaptiveCurveIRM verified on-chain (`idToMarketParams` block 53439683).
pub const HYPEREVM_MORPHO_ADAPTIVE_IRM: Address =
    address!("0xd4a426f010986dcad727e8dd6eed44ca4a9b7483");

// ============================================================================
// Configuration Schema (Zero Secrets)
// ============================================================================

/// Per-chain execution & gas configuration for `IsolatedLiquidator`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LiquidatorChainConfig {
    pub chain: ChainId,
    /// Deployed `contracts/FlashLiquidator.sol` address on this chain.
    pub executor_contract: Address,
    /// Optional per-chain EOA sender wallet override (falls back to `IsolatedLiquidatorConfig::sender_wallet`).
    #[serde(default)]
    pub sender_wallet: Option<Address>,
    /// Optional Morpho Blue singleton address on this chain.
    #[serde(default)]
    pub morpho_blue: Option<Address>,
    /// Optional HyperLend / Aave-v3 Pool address on this chain.
    #[serde(default)]
    pub hyperlend_pool: Option<Address>,
    /// Optional HyperLend / Aave-v3 PriceOracle address on this chain.
    #[serde(default)]
    pub hyperlend_oracle: Option<Address>,
    /// Optional HyperLend / Aave-v3 `AaveProtocolDataProvider` (per-reserve borrower balances).
    #[serde(default)]
    pub hyperlend_data_provider: Option<Address>,
    /// Optional Euler v2 EVC address on this chain.
    #[serde(default)]
    pub euler_evc: Option<Address>,
    /// Fallback native gas token USD price (`1e-8` USD; dynamically refreshed from `OraclePrice` updates).
    pub native_token_price_usd_e8: i64,
    /// Optional token address whose `OraclePrice` updates refresh `native_token_price_usd_e8` (e.g. WHYPE).
    #[serde(default)]
    pub native_price_oracle_token: Option<Address>,
    /// Hard gas limit ceiling on this chain (`<= 1_800_000` on HyperEVM!).
    pub max_gas_limit: u64,
    /// Default estimated gas for Morpho Blue atomic liquidation + unwind.
    #[serde(default = "default_gas_morpho")]
    pub estimated_gas_morpho: u64,
    /// Default estimated gas for HyperLend atomic liquidation + unwind.
    #[serde(default = "default_gas_hyperlend")]
    pub estimated_gas_hyperlend: u64,
    /// Default estimated gas for Euler v2 EVC batch liquidation + unwind.
    #[serde(default = "default_gas_euler")]
    pub estimated_gas_euler: u64,
    /// Maximum `max_fee_per_gas` allowed (wei).
    #[serde(default = "default_max_fee_wei")]
    pub max_fee_per_gas_wei: u128,
    /// Target priority fee (wei) added above `event.base_fee_wei`.
    #[serde(default = "default_priority_fee_wei")]
    pub priority_fee_wei: u128,
    /// Target block expiry window (`max_valid_block = target_block + max_valid_blocks_ahead`).
    #[serde(default = "default_valid_blocks_ahead")]
    pub max_valid_blocks_ahead: u64,
    /// Public/configured WS URLs for operator reference (never embed secrets in YAML).
    #[serde(default)]
    pub ws_urls: Vec<String>,
    /// Public/configured HTTP URLs for operator reference (never embed secrets in YAML).
    #[serde(default)]
    pub http_urls: Vec<String>,
}

const fn default_gas_morpho() -> u64 {
    // Fork-measured 575k–743k tx gas for the 3-hop kHYPE/USDT0 unwind (743k includes idle-market
    // IRM accrual); headroom for extra tick crossings when a crash moves pool prices.
    1_200_000
}

const fn default_gas_hyperlend() -> u64 {
    1_000_000 // fork-measured 621k–630k tx gas for the 1-hop WHYPE/USDC unwind
}

const fn default_gas_euler() -> u64 {
    1_250_000
}

const fn default_max_fee_wei() -> u128 {
    400_000_000_000 // 400 gwei
}

const fn default_priority_fee_wei() -> u128 {
    2_000_000_000 // 2 gwei
}

const fn default_valid_blocks_ahead() -> u64 {
    1
}

/// Explicitly allowlisted lending market (`listed: true` mandatory).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AllowedMarketConfig {
    pub chain: ChainId,
    pub protocol: LendingProtocol,
    /// Morpho Blue `bytes32` market ID, or canonical 32-byte market key for HyperLend / Euler v2.
    pub market_id: B256,
    /// Human-readable label (e.g. `"kHYPE/USDT0-62.5"`).
    pub label: String,
    /// Hard allowlist gate: MUST be `true` to pass strategy evaluation.
    pub listed: bool,
    pub collateral_token: Address,
    pub collateral_decimals: u8,
    pub debt_token: Address,
    pub debt_decimals: u8,
    /// Morpho oracle contract (when `protocol == MorphoBlue`).
    #[serde(default)]
    pub morpho_oracle: Option<Address>,
    /// Morpho IRM contract (when `protocol == MorphoBlue`).
    #[serde(default)]
    pub morpho_irm: Option<Address>,
    /// Morpho LLTV in WAD (`1e18`), e.g. `625_000_000_000_000_000` for 62.5%.
    #[serde(default)]
    pub morpho_lltv_wad: Option<U256>,
    /// HyperLend collateral liquidation bonus in Aave bps (`11_000` = 10%, `12_000` = 20%).
    /// Required for HyperLend markets; every live poll re-reads `getConfiguration(collateral)` and
    /// rejects the market loudly if the on-chain value drifts from this declared one.
    #[serde(default)]
    pub hyperlend_liq_bonus_bps: Option<u32>,
    /// HyperLend collateral liquidation protocol fee in bps of the bonus (`1_000` = 10% of the
    /// bonus goes to the treasury, not the liquidator). Required for HyperLend markets and
    /// drift-checked against `getConfiguration(collateral)` like the bonus.
    #[serde(default)]
    pub hyperlend_liquidation_protocol_fee_bps: Option<u32>,
    /// Euler v2 liability vault address.
    #[serde(default)]
    pub euler_liability_vault: Option<Address>,
    /// Euler v2 collateral vault address.
    #[serde(default)]
    pub euler_collateral_vault: Option<Address>,
    /// Euler v2 maximum reverse Dutch auction discount in bps (e.g. `1_500`).
    #[serde(default)]
    pub euler_max_discount_bps: Option<u32>,
    /// Optional per-market override for valid-blocks-ahead (e.g. `3` for Euler reverse Dutch).
    #[serde(default)]
    pub max_valid_blocks_ahead_override: Option<u64>,
}

/// One configured hop along a deterministic collateral -> debt unwind route.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RouteHopConfig {
    pub pool: Address,
    pub token_in: Address,
    pub token_out: Address,
    pub fee_ppm: u32,
    pub zero_for_one: bool,
    pub pool_kind: UnwindPoolKind,
}

/// Ordered multi-hop unwind route mapping `(chain, collateral_token, debt_token)` -> pools.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UnwindRouteConfig {
    pub chain: ChainId,
    pub collateral_token: Address,
    pub debt_token: Address,
    pub hops: Vec<RouteHopConfig>,
}

/// Watched borrower entry for generating single-RTT Multicall3 `state_read_specs`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct WatchedBorrowerConfig {
    pub chain: ChainId,
    pub protocol: LendingProtocol,
    pub market_id: B256,
    pub borrower: Address,
}

/// Top-level configuration for [`IsolatedLiquidatorStrategy`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IsolatedLiquidatorConfig {
    pub chains: Vec<LiquidatorChainConfig>,
    /// Public EOA sender wallet address matching `DEFI_LIQUIDATOR_PRIVATE_KEY` (never embed private keys).
    #[serde(default)]
    pub sender_wallet: Option<Address>,
    /// Explicitly allow placeholder executor / sender addresses (`0x1111...`, etc.).
    /// Defaults strictly to `false` so unconfigured example configs CANNOT run live.
    /// Set to `true` ONLY in unit tests or offline replay fixtures.
    #[serde(default)]
    pub allow_placeholder_executor: bool,
    /// Explicitly allow Euler v2 liquidation intent emission.
    /// Defaults strictly to `false` until Euler v2 EVC `enableController` + `convertToShares`
    /// passes a forked-chain simulation test.
    #[serde(default)]
    pub allow_unverified_euler: bool,
    /// Minimum debt covered in `UsdE8` (`$500.00` = `50_000_000_000`). Rejects dust gas traps.
    #[serde(default = "default_min_debt_usd_e8")]
    pub min_debt_usd_e8: i128,
    /// Minimum expected net profit in `UsdE8` (`$5.00` = `500_000_000`).
    #[serde(default = "default_min_net_profit_usd_e8")]
    pub min_net_profit_usd_e8: i128,
    /// Maximum gas cost as share of expected net profit in bps (`1_500` = `15%`).
    #[serde(default = "default_max_gas_share_bps")]
    pub max_gas_share_of_net_profit_bps: u32,
    /// Unwind slippage collar in bps (`30` = `0.30%`) declared on every intent; keep it within the
    /// risk YAML's `max_slippage_bps`. Single-tick model uncertainty is haircut from the expected
    /// output instead of widening this collar.
    #[serde(default = "default_slippage_buffer_bps")]
    pub slippage_buffer_bps: u32,
    /// Hard capacity bound on tracked in-flight liquidations (`1..=4_096`).
    /// New submissions are rejected loudly whenever the map is full (never sent untracked).
    #[serde(default = "default_max_in_flight_entries")]
    pub max_in_flight_entries: usize,
    /// Explicitly allowlisted lending markets (`listed: true` required).
    #[serde(default)]
    pub allowed_markets: Vec<AllowedMarketConfig>,
    /// Multi-hop AMM unwind routes (`kHYPE -> WHYPE -> USDC -> USD₮0`, `UBTC -> USDC`, etc.).
    #[serde(default)]
    pub unwind_routes: Vec<UnwindRouteConfig>,
    /// Borrowers read every poll via Multicall3: explicit entries plus whatever
    /// [`discover_hyperevm_borrowers`] merged in (see [`IsolatedLiquidatorConfig::merge_watched_borrowers`]).
    #[serde(default)]
    pub watched_borrowers: Vec<WatchedBorrowerConfig>,
    /// Hard cap on `watched_borrowers` (default `200`, at most [`MAX_WATCHED_BORROWERS_HARD_CAP`]).
    #[serde(default = "default_max_watched_borrowers")]
    pub max_watched_borrowers: usize,
    /// Settings for the live HyperEVM borrower indexer.
    #[serde(default)]
    pub borrower_discovery: BorrowerDiscoveryConfig,
}

const fn default_min_debt_usd_e8() -> i128 {
    50_000_000_000 // $500.00
}

const fn default_min_net_profit_usd_e8() -> i128 {
    500_000_000 // $5.00
}

const fn default_max_gas_share_bps() -> u32 {
    1_500 // 15%
}

const fn default_slippage_buffer_bps() -> u32 {
    30 // 0.30%
}

const fn default_max_watched_borrowers() -> usize {
    200
}

const fn default_max_in_flight_entries() -> usize {
    MAX_IN_FLIGHT_ENTRIES
}

/// Returns `true` if `addr` is zero, a well-known public-key Hardhat/Anvil dev address (#0..#9),
/// a uniform repeated-byte placeholder (`0x1111...`, `0x2222...`, ..., `0xffff...`), or a
/// low-integer sentinel/precompile (`0x0000...0001`, `0x0000...dead`).
#[inline]
pub fn is_placeholder_address(addr: Address) -> bool {
    let bytes = addr.as_slice();
    if addr == Address::ZERO || mm_defi_core::is_known_dev_chain_address(addr) {
        return true;
    }
    let first = bytes[0];
    if bytes.iter().all(|&b| b == first) {
        return true;
    }
    // Leading 16 bytes all zero -> sentinel / precompile address (e.g. 0x000...0001, 0x000...dead)
    if bytes[..16].iter().all(|&b| b == 0) {
        return true;
    }
    false
}

#[derive(Debug, Error)]
pub enum IsolatedLiquidatorConfigError {
    #[error("invalid isolated_liquidator config: {0}")]
    Invalid(String),
}

impl IsolatedLiquidatorConfig {
    /// Validates all hard bounds before constructing the strategy.
    pub fn validate(&self) -> Result<(), IsolatedLiquidatorConfigError> {
        if self.chains.is_empty() {
            return Err(IsolatedLiquidatorConfigError::Invalid(
                "at least one chain must be configured".into(),
            ));
        }
        if self.min_debt_usd_e8 <= 0 {
            return Err(IsolatedLiquidatorConfigError::Invalid(
                "min_debt_usd_e8 must be > 0".into(),
            ));
        }
        if self.min_net_profit_usd_e8 <= 0 {
            return Err(IsolatedLiquidatorConfigError::Invalid(
                "min_net_profit_usd_e8 must be > 0".into(),
            ));
        }
        if self.max_gas_share_of_net_profit_bps == 0
            || self.max_gas_share_of_net_profit_bps > 10_000
        {
            return Err(IsolatedLiquidatorConfigError::Invalid(
                "max_gas_share_of_net_profit_bps must be in 1..=10_000".into(),
            ));
        }
        if self.slippage_buffer_bps >= 10_000 {
            return Err(IsolatedLiquidatorConfigError::Invalid(
                "slippage_buffer_bps must be < 10_000".into(),
            ));
        }
        if self.max_watched_borrowers == 0
            || self.max_watched_borrowers > MAX_WATCHED_BORROWERS_HARD_CAP
        {
            return Err(IsolatedLiquidatorConfigError::Invalid(format!(
                "max_watched_borrowers must be in 1..={MAX_WATCHED_BORROWERS_HARD_CAP}"
            )));
        }
        if self.watched_borrowers.len() > self.max_watched_borrowers {
            return Err(IsolatedLiquidatorConfigError::Invalid(format!(
                "watched_borrowers has {} entries, above max_watched_borrowers {}",
                self.watched_borrowers.len(),
                self.max_watched_borrowers
            )));
        }
        self.borrower_discovery.validate()?;
        if self.max_in_flight_entries == 0 || self.max_in_flight_entries > MAX_IN_FLIGHT_ENTRIES {
            return Err(IsolatedLiquidatorConfigError::Invalid(format!(
                "max_in_flight_entries must be in 1..={MAX_IN_FLIGHT_ENTRIES}"
            )));
        }
        for c in &self.chains {
            if c.executor_contract == Address::ZERO {
                return Err(IsolatedLiquidatorConfigError::Invalid(format!(
                    "chain {} executor_contract cannot be zero address",
                    c.chain
                )));
            }
            if !self.allow_placeholder_executor && is_placeholder_address(c.executor_contract) {
                return Err(IsolatedLiquidatorConfigError::Invalid(format!(
                    "chain {} executor_contract {} is an unverified placeholder address; deploy contracts/FlashLiquidator.sol and configure its real address (or set allow_placeholder_executor: true strictly for offline replay/tests)",
                    c.chain, c.executor_contract
                )));
            }
            let sender = c.sender_wallet.or(self.sender_wallet).ok_or_else(|| {
                IsolatedLiquidatorConfigError::Invalid(format!(
                    "chain {} requires a non-zero sender_wallet (set top-level or per-chain sender_wallet)",
                    c.chain
                ))
            })?;
            if sender == Address::ZERO {
                return Err(IsolatedLiquidatorConfigError::Invalid(format!(
                    "chain {} sender_wallet cannot be zero address",
                    c.chain
                )));
            }
            if !self.allow_placeholder_executor && is_placeholder_address(sender) {
                return Err(IsolatedLiquidatorConfigError::Invalid(format!(
                    "chain {} sender_wallet {} is an unverified placeholder address",
                    c.chain, sender
                )));
            }
            if c.native_token_price_usd_e8 <= 0 {
                return Err(IsolatedLiquidatorConfigError::Invalid(format!(
                    "chain {} native_token_price_usd_e8 must be > 0",
                    c.chain
                )));
            }
            if c.max_gas_limit == 0 {
                return Err(IsolatedLiquidatorConfigError::Invalid(format!(
                    "chain {} max_gas_limit must be > 0",
                    c.chain
                )));
            }
            if c.chain == ChainId::HyperEvm && c.max_gas_limit > HYPEREVM_SMALL_BLOCK_GAS_CAP {
                return Err(IsolatedLiquidatorConfigError::Invalid(format!(
                    "HyperEVM max_gas_limit {} exceeds 1s small-block cap {}",
                    c.max_gas_limit, HYPEREVM_SMALL_BLOCK_GAS_CAP
                )));
            }
        }
        for m in &self.allowed_markets {
            if m.collateral_decimals > mm_defi_core::MAX_TOKEN_DECIMALS
                || m.debt_decimals > mm_defi_core::MAX_TOKEN_DECIMALS
            {
                return Err(IsolatedLiquidatorConfigError::Invalid(format!(
                    "market '{}' has invalid token decimals",
                    m.label
                )));
            }
            match m.protocol {
                LendingProtocol::MorphoBlue => {
                    let oracle = m.morpho_oracle.ok_or_else(|| {
                        IsolatedLiquidatorConfigError::Invalid(format!(
                            "Morpho market '{}' missing morpho_oracle",
                            m.label
                        ))
                    })?;
                    let irm = m.morpho_irm.ok_or_else(|| {
                        IsolatedLiquidatorConfigError::Invalid(format!(
                            "Morpho market '{}' missing morpho_irm",
                            m.label
                        ))
                    })?;
                    let lltv = m.morpho_lltv_wad.ok_or_else(|| {
                        IsolatedLiquidatorConfigError::Invalid(format!(
                            "Morpho market '{}' missing morpho_lltv_wad",
                            m.label
                        ))
                    })?;
                    if oracle == Address::ZERO || irm == Address::ZERO {
                        return Err(IsolatedLiquidatorConfigError::Invalid(format!(
                            "Morpho market '{}' oracle and irm must be non-zero",
                            m.label
                        )));
                    }
                    if !self.allow_placeholder_executor
                        && (is_placeholder_address(oracle) || is_placeholder_address(irm))
                    {
                        return Err(IsolatedLiquidatorConfigError::Invalid(format!(
                            "Morpho market '{}' has unverified placeholder oracle/irm address",
                            m.label
                        )));
                    }
                    if lltv >= wad_u256() {
                        return Err(IsolatedLiquidatorConfigError::Invalid(format!(
                            "Morpho market '{}' morpho_lltv_wad {} must be < 1e18",
                            m.label, lltv
                        )));
                    }
                    let computed = compute_morpho_market_id(&MarketParams {
                        loanToken: m.debt_token,
                        collateralToken: m.collateral_token,
                        oracle,
                        irm,
                        lltv,
                    });
                    if computed != m.market_id {
                        return Err(IsolatedLiquidatorConfigError::Invalid(format!(
                            "Morpho market '{}' market_id {} does not match keccak256(abi.encode(MarketParams)) = {}",
                            m.label, m.market_id, computed
                        )));
                    }
                }
                LendingProtocol::EulerV2 => {
                    let liab = m.euler_liability_vault.ok_or_else(|| {
                        IsolatedLiquidatorConfigError::Invalid(format!(
                            "Euler v2 market '{}' missing euler_liability_vault",
                            m.label
                        ))
                    })?;
                    let collat = m.euler_collateral_vault.ok_or_else(|| {
                        IsolatedLiquidatorConfigError::Invalid(format!(
                            "Euler v2 market '{}' missing euler_collateral_vault",
                            m.label
                        ))
                    })?;
                    if liab == Address::ZERO || collat == Address::ZERO {
                        return Err(IsolatedLiquidatorConfigError::Invalid(format!(
                            "Euler v2 market '{}' vault addresses must be non-zero",
                            m.label
                        )));
                    }
                }
                LendingProtocol::HyperLend => {
                    let bonus = m.hyperlend_liq_bonus_bps.ok_or_else(|| {
                        IsolatedLiquidatorConfigError::Invalid(format!(
                            "HyperLend market '{}' missing hyperlend_liq_bonus_bps",
                            m.label
                        ))
                    })?;
                    let fee = m.hyperlend_liquidation_protocol_fee_bps.ok_or_else(|| {
                        IsolatedLiquidatorConfigError::Invalid(format!(
                            "HyperLend market '{}' missing hyperlend_liquidation_protocol_fee_bps",
                            m.label
                        ))
                    })?;
                    if bonus < 10_000 || fee > 10_000 {
                        return Err(IsolatedLiquidatorConfigError::Invalid(format!(
                            "HyperLend market '{}' needs hyperlend_liq_bonus_bps >= 10_000 and hyperlend_liquidation_protocol_fee_bps <= 10_000",
                            m.label
                        )));
                    }
                    let chain_cfg = self.chains.iter().find(|c| c.chain == m.chain);
                    let wired = chain_cfg.is_some_and(|c| {
                        c.hyperlend_pool.is_some()
                            && c.hyperlend_oracle.is_some()
                            && c.hyperlend_data_provider.is_some()
                    });
                    if !wired {
                        return Err(IsolatedLiquidatorConfigError::Invalid(format!(
                            "HyperLend market '{}' needs chain {} hyperlend_pool, hyperlend_oracle and hyperlend_data_provider",
                            m.label, m.chain
                        )));
                    }
                }
            }
        }
        for route in &self.unwind_routes {
            for hop in &route.hops {
                if hop.fee_ppm >= FEE_PPM_DENOM
                    || alloy_primitives::aliases::U24::try_from(hop.fee_ppm).is_err()
                {
                    return Err(IsolatedLiquidatorConfigError::Invalid(format!(
                        "unwind route hop on pool {} has invalid fee_ppm {} (must be < {})",
                        hop.pool, hop.fee_ppm, FEE_PPM_DENOM
                    )));
                }
            }
        }
        Ok(())
    }

    /// Strict pre-flight validation required before any live broadcasting: unconditionally rejects
    /// `allow_placeholder_executor`, placeholder executor/sender/pool addresses, and unverified Euler.
    pub fn validate_for_live(&self) -> Result<(), IsolatedLiquidatorConfigError> {
        if self.allow_placeholder_executor {
            return Err(IsolatedLiquidatorConfigError::Invalid(
                "allow_placeholder_executor must be false for live trading".into(),
            ));
        }
        // Only the HyperEVM Morpho Blue and HyperLend paths have passed live-fork tests
        // (`contracts/test/FlashLiquidator.t.sol`); the Monad Euler v2 EVC path has not.
        if self.allow_unverified_euler {
            return Err(IsolatedLiquidatorConfigError::Invalid(
                "allow_unverified_euler must be false for live trading: the Euler v2 EVC liquidation path has not passed a forked-chain test".into(),
            ));
        }
        self.validate()?;
        for route in &self.unwind_routes {
            for hop in &route.hops {
                if is_placeholder_address(hop.pool) {
                    return Err(IsolatedLiquidatorConfigError::Invalid(format!(
                        "unwind route on chain {} references placeholder pool {}",
                        route.chain, hop.pool
                    )));
                }
            }
        }
        Ok(())
    }

    /// Sensible verified HyperEVM (`999`) + Monad (`143`) default configuration for offline shadow/replay.
    ///
    /// NOTE: Uses placeholder executor/sender addresses with `allow_placeholder_executor: true`
    /// strictly for offline shadow/replay defaults. YAML configs default `allow_placeholder_executor`
    /// to `false` and `validate_for_live()` unconditionally rejects placeholder addresses.
    pub fn default_hyperevm_monad() -> Self {
        let placeholder_executor = address!("0x1111111111111111111111111111111111111111");
        let placeholder_sender = address!("0x1000000000000000000000000000000000000001");
        let monad_weth = address!("0xEE8c0E9f1BFFb4Eb878d8f15f368A02a35481242");
        let monad_wsteth = address!("0x10Aeaf63194db8d453d4D85a06E5eFE1dd0b5417");
        let monad_eweth3 = address!("0x502e4a0b61deba3015eb9e51116b832003b22c2c");
        let monad_ewsteth2 = address!("0x61788859b923989dfeb995b8de5cbbcd719475e9");
        let monad_pool_wsteth_weth = address!("0x2222222222222222222222222222222222222222");
        let hyperevm_pool_ubtc_usdc = address!("0x3333333333333333333333333333333333333333");
        let hyperevm_pool_wsthype_whype = address!("0x4444444444444444444444444444444444444444");

        Self {
            chains: vec![
                LiquidatorChainConfig {
                    chain: ChainId::HyperEvm,
                    executor_contract: placeholder_executor,
                    sender_wallet: None,
                    morpho_blue: Some(HYPEREVM_MORPHO_BLUE),
                    hyperlend_pool: Some(HYPEREVM_HYPERLEND_POOL),
                    hyperlend_oracle: Some(HYPEREVM_HYPERLEND_PRICE_ORACLE),
                    hyperlend_data_provider: Some(HYPEREVM_HYPERLEND_DATA_PROVIDER),
                    euler_evc: None,
                    native_token_price_usd_e8: 6_266_225_269, // $62.66 live WHYPE oracle
                    native_price_oracle_token: Some(HYPEREVM_TOKEN_WHYPE),
                    max_gas_limit: HYPEREVM_SMALL_BLOCK_GAS_CAP,
                    estimated_gas_morpho: default_gas_morpho(),
                    estimated_gas_hyperlend: default_gas_hyperlend(),
                    estimated_gas_euler: 1_200_000,
                    max_fee_per_gas_wei: 300_000_000_000, // 300 gwei
                    priority_fee_wei: 2_000_000_000,      // 2 gwei
                    max_valid_blocks_ahead: 1,
                    ws_urls: vec![
                        "wss://rpc.purroofgroup.com".into(),
                        "wss://hyperliquid.drpc.org".into(),
                    ],
                    http_urls: vec![
                        "https://rpc.hyperliquid.xyz/evm".into(),
                        "https://rpc.purroofgroup.com".into(),
                    ],
                },
                LiquidatorChainConfig {
                    chain: ChainId::Monad,
                    executor_contract: placeholder_executor,
                    sender_wallet: None,
                    morpho_blue: Some(MONAD_MORPHO_BLUE),
                    hyperlend_pool: None,
                    hyperlend_oracle: None,
                    hyperlend_data_provider: None,
                    euler_evc: Some(MONAD_EULER_EVC),
                    native_token_price_usd_e8: 15_000_000, // $0.15 MON fallback
                    native_price_oracle_token: None,
                    max_gas_limit: 1_800_000,
                    estimated_gas_morpho: 1_100_000,
                    estimated_gas_hyperlend: 950_000,
                    estimated_gas_euler: 1_250_000,
                    max_fee_per_gas_wei: 250_000_000_000, // 250 gwei
                    priority_fee_wei: 1_000_000_000,      // 1 gwei
                    max_valid_blocks_ahead: 3, // Euler v2 reverse Dutch survives multi-block
                    ws_urls: vec![],
                    http_urls: vec![
                        "https://rpc.monad.xyz".into(),
                        "https://monad.drpc.org".into(),
                    ],
                },
            ],
            sender_wallet: Some(placeholder_sender),
            allow_placeholder_executor: true,
            allow_unverified_euler: false,
            min_debt_usd_e8: default_min_debt_usd_e8(),
            min_net_profit_usd_e8: default_min_net_profit_usd_e8(),
            max_gas_share_of_net_profit_bps: default_max_gas_share_bps(),
            slippage_buffer_bps: default_slippage_buffer_bps(),
            max_in_flight_entries: default_max_in_flight_entries(),
            allowed_markets: vec![
                // HyperEVM Morpho Blue kHYPE/USDT0 (62.5% LLTV, 1267 bps LIF) — verified block 51257130
                AllowedMarketConfig {
                    chain: ChainId::HyperEvm,
                    protocol: LendingProtocol::MorphoBlue,
                    market_id: b256!(
                        "78f6b57d825ef01a5dc496ad1f426a6375c685047d07a30cd07ac5107ffc7976"
                    ),
                    label: "HyperEVM Morpho kHYPE/USDT0 62.5%".into(),
                    listed: true,
                    collateral_token: HYPEREVM_TOKEN_KHYPE,
                    collateral_decimals: 18,
                    debt_token: HYPEREVM_TOKEN_USDT0,
                    debt_decimals: 6,
                    morpho_oracle: Some(address!("0x5f5272eCaf3C9ef83697c7A0f560a8B8286108C7")),
                    morpho_irm: Some(HYPEREVM_MORPHO_ADAPTIVE_IRM),
                    morpho_lltv_wad: Some(U256::from(625_000_000_000_000_000u128)),
                    hyperlend_liq_bonus_bps: None,
                    hyperlend_liquidation_protocol_fee_bps: None,
                    euler_liability_vault: None,
                    euler_collateral_vault: None,
                    euler_max_discount_bps: None,
                    max_valid_blocks_ahead_override: Some(1),
                },
                // HyperEVM Morpho Blue kHYPE/USDC (77.0% LLTV, 741 bps LIF)
                AllowedMarketConfig {
                    chain: ChainId::HyperEvm,
                    protocol: LendingProtocol::MorphoBlue,
                    market_id: b256!(
                        "96c47d3797394dd25e33f814216793a89d2e6edcc54d1dac3ab4c2b2d82a73b9"
                    ),
                    label: "HyperEVM Morpho kHYPE/USDC 77%".into(),
                    listed: true,
                    collateral_token: HYPEREVM_TOKEN_KHYPE,
                    collateral_decimals: 18,
                    debt_token: HYPEREVM_TOKEN_USDC,
                    debt_decimals: 6,
                    morpho_oracle: Some(address!("0x3939328B1Ca39683eF2C5EFBbEd14798F58c5283")),
                    morpho_irm: Some(HYPEREVM_MORPHO_ADAPTIVE_IRM),
                    morpho_lltv_wad: Some(U256::from(770_000_000_000_000_000u128)),
                    hyperlend_liq_bonus_bps: None,
                    hyperlend_liquidation_protocol_fee_bps: None,
                    euler_liability_vault: None,
                    euler_collateral_vault: None,
                    euler_max_discount_bps: None,
                    max_valid_blocks_ahead_override: Some(1),
                },
                // HyperEVM HyperLend UBTC/USDC (2,000 bps bonus -> 12_000)
                AllowedMarketConfig {
                    chain: ChainId::HyperEvm,
                    protocol: LendingProtocol::HyperLend,
                    market_id: b256!(
                        "0000000000000000000000000000000000000000000000000000000000000901"
                    ),
                    label: "HyperEVM HyperLend UBTC/USDC".into(),
                    listed: true,
                    collateral_token: HYPEREVM_TOKEN_UBTC,
                    collateral_decimals: 8,
                    debt_token: HYPEREVM_TOKEN_USDC,
                    debt_decimals: 6,
                    morpho_oracle: None,
                    morpho_irm: None,
                    morpho_lltv_wad: None,
                    hyperlend_liq_bonus_bps: Some(12_000),
                    hyperlend_liquidation_protocol_fee_bps: Some(1_000),
                    euler_liability_vault: None,
                    euler_collateral_vault: None,
                    euler_max_discount_bps: None,
                    max_valid_blocks_ahead_override: Some(1),
                },
                // HyperEVM HyperLend WHYPE/USDC (1,000 bps bonus -> 11_000)
                AllowedMarketConfig {
                    chain: ChainId::HyperEvm,
                    protocol: LendingProtocol::HyperLend,
                    market_id: b256!(
                        "0000000000000000000000000000000000000000000000000000000000000902"
                    ),
                    label: "HyperEVM HyperLend WHYPE/USDC".into(),
                    listed: true,
                    collateral_token: HYPEREVM_TOKEN_WHYPE,
                    collateral_decimals: 18,
                    debt_token: HYPEREVM_TOKEN_USDC,
                    debt_decimals: 6,
                    morpho_oracle: None,
                    morpho_irm: None,
                    morpho_lltv_wad: None,
                    hyperlend_liq_bonus_bps: Some(11_000),
                    hyperlend_liquidation_protocol_fee_bps: Some(1_000),
                    euler_liability_vault: None,
                    euler_collateral_vault: None,
                    euler_max_discount_bps: None,
                    max_valid_blocks_ahead_override: Some(1),
                },
                // HyperEVM HyperLend wstHYPE/USDC (1,500 bps bonus -> 11_500)
                AllowedMarketConfig {
                    chain: ChainId::HyperEvm,
                    protocol: LendingProtocol::HyperLend,
                    market_id: b256!(
                        "0000000000000000000000000000000000000000000000000000000000000903"
                    ),
                    label: "HyperEVM HyperLend wstHYPE/USDC".into(),
                    listed: true,
                    collateral_token: HYPEREVM_TOKEN_WSTHYPE,
                    collateral_decimals: 18,
                    debt_token: HYPEREVM_TOKEN_USDC,
                    debt_decimals: 6,
                    morpho_oracle: None,
                    morpho_irm: None,
                    morpho_lltv_wad: None,
                    hyperlend_liq_bonus_bps: Some(11_500),
                    hyperlend_liquidation_protocol_fee_bps: Some(1_000),
                    euler_liability_vault: None,
                    euler_collateral_vault: None,
                    euler_max_discount_bps: None,
                    max_valid_blocks_ahead_override: Some(1),
                },
                // Monad Euler v2 eWETH-3 / ewstETH-2 (1,500 bps max reverse Dutch discount;
                // gated behind `allow_unverified_euler` until forked-chain verification passes).
                AllowedMarketConfig {
                    chain: ChainId::Monad,
                    protocol: LendingProtocol::EulerV2,
                    market_id: b256!(
                        "000000000000000000000000502e4a0b61deba3015eb9e51116b832003b22c2c"
                    ),
                    label: "Monad Euler v2 eWETH-3 / ewstETH-2".into(),
                    listed: true,
                    collateral_token: monad_wsteth,
                    collateral_decimals: 18,
                    debt_token: monad_weth,
                    debt_decimals: 18,
                    morpho_oracle: None,
                    morpho_irm: None,
                    morpho_lltv_wad: None,
                    hyperlend_liq_bonus_bps: None,
                    hyperlend_liquidation_protocol_fee_bps: None,
                    euler_liability_vault: Some(monad_eweth3),
                    euler_collateral_vault: Some(monad_ewsteth2),
                    euler_max_discount_bps: Some(1_500),
                    max_valid_blocks_ahead_override: Some(3),
                },
                // Unverified Monad Morpho Blue markets omitted until real on-chain `idToMarketParams`
                // IRM addresses are verified against `compute_morpho_market_id(params)`.
            ],
            unwind_routes: vec![
                // HyperEVM verified 3-hop: kHYPE -> WHYPE (Algebra) -> USDC (UniV3) -> USDT0 (Algebra)
                UnwindRouteConfig {
                    chain: ChainId::HyperEvm,
                    collateral_token: HYPEREVM_TOKEN_KHYPE,
                    debt_token: HYPEREVM_TOKEN_USDT0,
                    hops: vec![
                        RouteHopConfig {
                            pool: HYPEREVM_POOL_KHYPE_WHYPE,
                            token_in: HYPEREVM_TOKEN_KHYPE,
                            token_out: HYPEREVM_TOKEN_WHYPE,
                            fee_ppm: 100,
                            zero_for_one: false, // token0=WHYPE, token1=kHYPE
                            pool_kind: UnwindPoolKind::Algebra,
                        },
                        RouteHopConfig {
                            pool: HYPEREVM_POOL_WHYPE_USDC,
                            token_in: HYPEREVM_TOKEN_WHYPE,
                            token_out: HYPEREVM_TOKEN_USDC,
                            fee_ppm: 500,
                            zero_for_one: true, // token0=WHYPE, token1=USDC
                            pool_kind: UnwindPoolKind::UniV3,
                        },
                        RouteHopConfig {
                            pool: HYPEREVM_POOL_USDC_USDT0,
                            token_in: HYPEREVM_TOKEN_USDC,
                            token_out: HYPEREVM_TOKEN_USDT0,
                            fee_ppm: 20,
                            zero_for_one: true, // token0=USDC, token1=USDT0
                            pool_kind: UnwindPoolKind::Algebra,
                        },
                    ],
                },
                // HyperEVM verified 2-hop: kHYPE -> WHYPE -> USDC
                UnwindRouteConfig {
                    chain: ChainId::HyperEvm,
                    collateral_token: HYPEREVM_TOKEN_KHYPE,
                    debt_token: HYPEREVM_TOKEN_USDC,
                    hops: vec![
                        RouteHopConfig {
                            pool: HYPEREVM_POOL_KHYPE_WHYPE,
                            token_in: HYPEREVM_TOKEN_KHYPE,
                            token_out: HYPEREVM_TOKEN_WHYPE,
                            fee_ppm: 100,
                            zero_for_one: false,
                            pool_kind: UnwindPoolKind::Algebra,
                        },
                        RouteHopConfig {
                            pool: HYPEREVM_POOL_WHYPE_USDC,
                            token_in: HYPEREVM_TOKEN_WHYPE,
                            token_out: HYPEREVM_TOKEN_USDC,
                            fee_ppm: 500,
                            zero_for_one: true,
                            pool_kind: UnwindPoolKind::UniV3,
                        },
                    ],
                },
                // HyperEVM 1-hop: WHYPE -> USDC
                UnwindRouteConfig {
                    chain: ChainId::HyperEvm,
                    collateral_token: HYPEREVM_TOKEN_WHYPE,
                    debt_token: HYPEREVM_TOKEN_USDC,
                    hops: vec![RouteHopConfig {
                        pool: HYPEREVM_POOL_WHYPE_USDC,
                        token_in: HYPEREVM_TOKEN_WHYPE,
                        token_out: HYPEREVM_TOKEN_USDC,
                        fee_ppm: 500,
                        zero_for_one: true,
                        pool_kind: UnwindPoolKind::UniV3,
                    }],
                },
                // HyperEVM 1-hop: UBTC -> USDC
                UnwindRouteConfig {
                    chain: ChainId::HyperEvm,
                    collateral_token: HYPEREVM_TOKEN_UBTC,
                    debt_token: HYPEREVM_TOKEN_USDC,
                    hops: vec![RouteHopConfig {
                        pool: hyperevm_pool_ubtc_usdc,
                        token_in: HYPEREVM_TOKEN_UBTC,
                        token_out: HYPEREVM_TOKEN_USDC,
                        fee_ppm: 500,
                        zero_for_one: true,
                        pool_kind: UnwindPoolKind::UniV3,
                    }],
                },
                // HyperEVM 2-hop: wstHYPE -> WHYPE -> USDC
                UnwindRouteConfig {
                    chain: ChainId::HyperEvm,
                    collateral_token: HYPEREVM_TOKEN_WSTHYPE,
                    debt_token: HYPEREVM_TOKEN_USDC,
                    hops: vec![
                        RouteHopConfig {
                            pool: hyperevm_pool_wsthype_whype,
                            token_in: HYPEREVM_TOKEN_WSTHYPE,
                            token_out: HYPEREVM_TOKEN_WHYPE,
                            fee_ppm: 100,
                            zero_for_one: false,
                            pool_kind: UnwindPoolKind::Algebra,
                        },
                        RouteHopConfig {
                            pool: HYPEREVM_POOL_WHYPE_USDC,
                            token_in: HYPEREVM_TOKEN_WHYPE,
                            token_out: HYPEREVM_TOKEN_USDC,
                            fee_ppm: 500,
                            zero_for_one: true,
                            pool_kind: UnwindPoolKind::UniV3,
                        },
                    ],
                },
                // Monad 1-hop: wstETH -> WETH
                UnwindRouteConfig {
                    chain: ChainId::Monad,
                    collateral_token: monad_wsteth,
                    debt_token: monad_weth,
                    hops: vec![RouteHopConfig {
                        pool: monad_pool_wsteth_weth,
                        token_in: monad_wsteth,
                        token_out: monad_weth,
                        fee_ppm: 100,
                        zero_for_one: true,
                        pool_kind: UnwindPoolKind::UniV3,
                    }],
                },
            ],
            watched_borrowers: Vec::new(),
            max_watched_borrowers: default_max_watched_borrowers(),
            borrower_discovery: BorrowerDiscoveryConfig::default(),
        }
    }
}

impl Default for IsolatedLiquidatorConfig {
    fn default() -> Self {
        Self::default_hyperevm_monad()
    }
}

// ============================================================================
// Normalized Borrower Snapshot Schema (carried in `StateUpdate::CustomJson`)
// ============================================================================

/// Normalized per-borrower lending position snapshot delivered inside
/// `StateUpdate::CustomJson { kind: "lending_borrower_snapshot", data_json }`.
///
/// Uses stringified `U256` / hex `Address` / `B256` (alloy serde defaults) with zero `f64`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BorrowerPositionSnapshot {
    pub protocol: LendingProtocol,
    pub market_id: B256,
    /// Must be `true` in both snapshot and strategy allowlist; unlisted traps fail closed.
    pub listed: bool,
    pub borrower: Address,
    pub collateral_token: Address,
    pub debt_token: Address,
    pub collateral_raw: U256,
    pub debt_raw: U256,
    /// Morpho Blue oracle `price()` scaled by `1e36` (required for `MorphoBlue`).
    #[serde(default)]
    pub morpho_oracle_price_e36: Option<U256>,
    /// Morpho Blue borrower `borrowShares` from `IMorphoBlue.position(id, user)` (required for `MorphoBlue`).
    #[serde(default)]
    pub morpho_borrow_shares: Option<U256>,
    /// Morpho Blue market `totalBorrowAssets` from `IMorphoBlue.market(id)`.
    #[serde(default)]
    pub morpho_total_borrow_assets: Option<U256>,
    /// Morpho Blue market `totalBorrowShares` from `IMorphoBlue.market(id)`.
    #[serde(default)]
    pub morpho_total_borrow_shares: Option<U256>,
    /// Morpho Blue LLTV in WAD (`1e18`); falls back to allowlisted market config if omitted.
    #[serde(default)]
    pub lltv_wad: Option<U256>,
    /// Pre-computed or on-chain `healthFactor` in WAD (`1e18`) for HyperLend & Euler v2.
    #[serde(default)]
    pub health_factor_wad: Option<U256>,
    /// HyperLend liquidation bonus in bps (`11_000` = 10%, `12_000` = 20%); defaults to the
    /// market's declared `hyperlend_liq_bonus_bps`.
    #[serde(default)]
    pub liq_bonus_bps: Option<u32>,
    /// HyperLend liquidation protocol fee in bps of the bonus; defaults to the market's declared
    /// `hyperlend_liquidation_protocol_fee_bps`.
    #[serde(default)]
    pub hyperlend_protocol_fee_bps: Option<u32>,
    /// Euler v2 `maxLiquidationDiscount` in bps (0 = liquidations disabled zombie vault!).
    #[serde(default)]
    pub max_discount_bps: Option<u32>,
    /// Euler v2 collateral vault `convertToShares(10^collateral_decimals)` exchange rate.
    #[serde(default)]
    pub euler_collateral_shares_per_unit: Option<U256>,
    /// Optional direct on-chain `EVault.checkLiquidation()` `(maxRepay, maxYield)`, with
    /// `maxYield` already converted from collateral-vault shares into collateral ASSET units.
    #[serde(default)]
    pub euler_check_max_repay_raw: Option<U256>,
    #[serde(default)]
    pub euler_check_max_yield_raw: Option<U256>,
    /// Optional explicit gas estimate override (e.g., to test small-block cap `> 1_800_000` rejection).
    #[serde(default)]
    pub estimated_gas_override: Option<u64>,
    /// Optional explicit priority fee override in wei (e.g., replay of high-gwei gas wars).
    #[serde(default)]
    pub priority_fee_override_wei: Option<u128>,
    /// Optional flash-loan fee bps override (defaults: Morpho `0`, HyperLend `4`, Euler via Morpho `0`).
    #[serde(default)]
    pub flash_fee_bps_override: Option<u32>,
}

// ============================================================================
// Runtime Strategy State & Telemetry Counters
// ============================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CachedPoolState {
    UniV3 {
        sqrt_price_x96: U256,
        liquidity: u128,
        fee_ppm: u32,
    },
    UniV2 {
        reserve0: U256,
        reserve1: U256,
    },
}

/// Deterministic strategy evaluation counters for auditability & tests.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct IsolatedLiquidatorStats {
    pub events_processed: u64,
    pub borrower_snapshots_evaluated: u64,
    pub intents_emitted: u64,
    pub rejected_unlisted: u64,
    pub rejected_healthy: u64,
    pub rejected_dust_below_floor: u64,
    pub rejected_gas_limit_cap: u64,
    pub rejected_bad_debt_or_unprofitable: u64,
    /// Morpho intents that seize all collateral by assets because the position is collateral-capped.
    pub morpho_seize_by_assets_intents: u64,
    /// HyperLend borrower whose collateral reserve is disabled as collateral, paused, inactive, or
    /// whose live bonus / protocol fee drifted from the declared market config.
    pub rejected_hyperlend_reserve_config: u64,
    /// Watched-borrower reads that reverted or returned undecodable data (borrower skipped,
    /// rest of the chain snapshot still evaluated).
    pub failed_borrower_reads: u64,
    pub rejected_gas_share_exceeded: u64,
    pub rejected_missing_route_or_state: u64,
    pub rejected_in_flight: u64,
    pub rejected_euler_disabled: u64,
    pub rejected_euler_unverified: u64,
    pub rejected_parse_error: u64,
}

type MarketKey = (ChainId, LendingProtocol, B256);
type RouteKey = (ChainId, Address, Address);
type BorrowerKey = (ChainId, LendingProtocol, B256, Address);

/// Fast non-cryptographic hasher for internal bounded strategy lookup tables (avoids SipHash
/// overhead on the hot path; keys are internal allowlisted addresses/IDs, not untrusted user input).
#[derive(Default)]
struct FastHasher(u64);

impl Hasher for FastHasher {
    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        const K: u64 = 0x517c_c1b7_2722_0a95;
        let mut h = self.0;
        let (chunks, remainder) = bytes.as_chunks::<8>();
        for &c in chunks {
            let word = u64::from_ne_bytes(c);
            h = (h.rotate_left(5) ^ word).wrapping_mul(K);
        }
        for &b in remainder {
            h = (h.rotate_left(5) ^ (b as u64)).wrapping_mul(K);
        }
        self.0 = h;
    }

    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }
}

type FastHashMap<K, V> = HashMap<K, V, BuildHasherDefault<FastHasher>>;

/// Cached Morpho Blue market debt totals from `IMorphoBlue.market(marketId)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct CachedMorphoMarket {
    total_borrow_assets: U256,
    total_borrow_shares: U256,
}

/// How `executeMorphoLiquidation` asks Morpho to size a liquidation (exactly one of Morpho's
/// `seizedAssets` / `repaidShares` inputs is non-zero).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MorphoLiquidationMode {
    /// Repay the borrower's full share balance; Morpho rounds the seize down, so the contract
    /// checks `min_seized_collateral` (downward share math minus a 2 bps / 2 wei tolerance).
    RepayShares {
        repaid_shares: U256,
        min_seized_collateral: U256,
    },
    /// Collateral-capped position: seize all collateral and let Morpho burn the shares that
    /// collateral pays for (the rest is realised as Morpho bad debt, not the liquidator's loss).
    SeizeAssets { seized_assets: U256 },
}

/// Tracked in-flight liquidation lock correlated 1-to-1 with its monotonic `intent_id`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct InFlightEntry {
    intent_id: u64,
    expiry_block: u64,
}

/// Immutable pre-indexed lookup tables built once at startup (zero clones on hot path).
#[derive(Debug)]
struct StrategyLookup {
    chain_cfgs: Vec<LiquidatorChainConfig>,
    allowed_markets: FastHashMap<MarketKey, AllowedMarketConfig>,
    unwind_routes: FastHashMap<RouteKey, Vec<RouteHopConfig>>,
    read_specs_by_chain: BTreeMap<ChainId, Vec<MulticallReadSpec>>,
    poll_meta_by_chain: BTreeMap<ChainId, FastHashMap<u32, PollCallMeta>>,
}

impl StrategyLookup {
    #[inline]
    fn chain_cfg(&self, chain: ChainId) -> Option<&LiquidatorChainConfig> {
        self.chain_cfgs.iter().find(|c| c.chain == chain)
    }

    #[inline]
    fn poll_meta(&self, chain: ChainId, tag: u32) -> Option<&PollCallMeta> {
        self.poll_meta_by_chain
            .get(&chain)
            .and_then(|m| m.get(&tag))
    }
}

/// Mutable runtime caches and counters updated on each event.
#[derive(Debug)]
struct StrategyState {
    pool_states: FastHashMap<(ChainId, Address), CachedPoolState>,
    oracle_prices_e8: FastHashMap<(ChainId, Address), i64>,
    morpho_markets: FastHashMap<(ChainId, B256), CachedMorphoMarket>,
    morpho_oracle_prices: FastHashMap<(ChainId, B256), U256>,
    euler_collat_shares_per_unit: FastHashMap<(ChainId, B256), U256>,
    euler_max_discounts: FastHashMap<(ChainId, B256), u32>,
    /// Live HyperLend `getConfiguration(asset)` of every allowlisted collateral reserve.
    hyperlend_reserve_configs: FastHashMap<(ChainId, Address), HyperLendReserveConfig>,
    in_flight: FastHashMap<BorrowerKey, InFlightEntry>,
    intent_to_borrower: FastHashMap<u64, BorrowerKey>,
    next_intent_id: u64,
    stats: IsolatedLiquidatorStats,
}

impl StrategyState {
    fn record_pool_v3(
        &mut self,
        chain: ChainId,
        pool: Address,
        sqrt_price_x96: U256,
        liquidity: u128,
        fee_ppm: u32,
    ) {
        if self.pool_states.len() >= MAX_CACHED_POOLS
            && !self.pool_states.contains_key(&(chain, pool))
        {
            warn!(
                chain = %chain,
                pool = %pool,
                cap = MAX_CACHED_POOLS,
                "pool state cache reached hard bound; ignoring untracked pool update"
            );
            return;
        }
        self.pool_states.insert(
            (chain, pool),
            CachedPoolState::UniV3 {
                sqrt_price_x96,
                liquidity,
                fee_ppm,
            },
        );
    }

    fn record_pool_v2(&mut self, chain: ChainId, pool: Address, reserve0: U256, reserve1: U256) {
        if self.pool_states.len() >= MAX_CACHED_POOLS
            && !self.pool_states.contains_key(&(chain, pool))
        {
            return;
        }
        self.pool_states
            .insert((chain, pool), CachedPoolState::UniV2 { reserve0, reserve1 });
    }

    fn record_oracle_price(&mut self, chain: ChainId, asset: Address, price_e8: i64) {
        if price_e8 <= 0 {
            return;
        }
        if self.oracle_prices_e8.len() >= MAX_CACHED_ORACLES
            && !self.oracle_prices_e8.contains_key(&(chain, asset))
        {
            return;
        }
        self.oracle_prices_e8.insert((chain, asset), price_e8);
    }

    fn record_morpho_market(
        &mut self,
        chain: ChainId,
        market_id: B256,
        total_borrow_assets: U256,
        total_borrow_shares: U256,
    ) {
        if self.morpho_markets.len() >= MAX_CACHED_ORACLES
            && !self.morpho_markets.contains_key(&(chain, market_id))
        {
            return;
        }
        self.morpho_markets.insert(
            (chain, market_id),
            CachedMorphoMarket {
                total_borrow_assets,
                total_borrow_shares,
            },
        );
    }

    fn record_morpho_oracle_price(&mut self, chain: ChainId, market_id: B256, price_e36: U256) {
        if price_e36.is_zero() {
            return;
        }
        if self.morpho_oracle_prices.len() >= MAX_CACHED_ORACLES
            && !self.morpho_oracle_prices.contains_key(&(chain, market_id))
        {
            return;
        }
        self.morpho_oracle_prices
            .insert((chain, market_id), price_e36);
    }

    fn record_euler_shares_per_unit(
        &mut self,
        chain: ChainId,
        market_id: B256,
        shares_per_unit: U256,
    ) {
        if shares_per_unit.is_zero() {
            return;
        }
        if self.euler_collat_shares_per_unit.len() >= MAX_CACHED_ORACLES
            && !self
                .euler_collat_shares_per_unit
                .contains_key(&(chain, market_id))
        {
            return;
        }
        self.euler_collat_shares_per_unit
            .insert((chain, market_id), shares_per_unit);
    }

    fn record_euler_max_discount(
        &mut self,
        chain: ChainId,
        market_id: B256,
        max_discount_bps: u32,
    ) {
        if self.euler_max_discounts.len() >= MAX_CACHED_ORACLES
            && !self.euler_max_discounts.contains_key(&(chain, market_id))
        {
            return;
        }
        self.euler_max_discounts
            .insert((chain, market_id), max_discount_bps);
    }

    fn record_hyperlend_reserve_config(
        &mut self,
        chain: ChainId,
        asset: Address,
        config: HyperLendReserveConfig,
    ) {
        if self.hyperlend_reserve_configs.len() >= MAX_CACHED_ORACLES
            && !self.hyperlend_reserve_configs.contains_key(&(chain, asset))
        {
            return;
        }
        self.hyperlend_reserve_configs
            .insert((chain, asset), config);
    }

    #[inline]
    fn allocate_intent_id(&mut self) -> u64 {
        let id = self.next_intent_id;
        self.next_intent_id = self.next_intent_id.wrapping_add(1).max(1);
        id
    }

    #[inline]
    fn effective_native_price_e8(&self, chain_cfg: &LiquidatorChainConfig) -> i64 {
        if let Some(tok) = chain_cfg.native_price_oracle_token
            && let Some(&px) = self.oracle_prices_e8.get(&(chain_cfg.chain, tok))
            && px > 0
        {
            return px;
        }
        chain_cfg.native_token_price_usd_e8
    }

    #[inline]
    fn prune_expired_in_flight(&mut self, chain: ChainId, current_block: u64) {
        if !self.in_flight.is_empty() {
            let intent_map = &mut self.intent_to_borrower;
            self.in_flight.retain(|k, entry| {
                let keep = k.0 != chain || entry.expiry_block >= current_block;
                if !keep {
                    intent_map.remove(&entry.intent_id);
                }
                keep
            });
        }
    }
}

/// Pure, synchronous, zero-`f64` modular lending liquidator strategy.
#[derive(Debug)]
pub struct IsolatedLiquidatorStrategy {
    cfg: IsolatedLiquidatorConfig,
    required_chains: Vec<ChainId>,
    lookup: StrategyLookup,
    state: StrategyState,
}

impl IsolatedLiquidatorStrategy {
    pub fn new(cfg: IsolatedLiquidatorConfig) -> Result<Self, IsolatedLiquidatorConfigError> {
        cfg.validate()?;

        let mut required_chains = Vec::with_capacity(cfg.chains.len());
        let mut chain_cfgs: Vec<LiquidatorChainConfig> = Vec::with_capacity(cfg.chains.len());
        for c in &cfg.chains {
            if !required_chains.contains(&c.chain) {
                required_chains.push(c.chain);
                chain_cfgs.push(c.clone());
            } else if let Some(slot) = chain_cfgs.iter_mut().find(|x| x.chain == c.chain) {
                *slot = c.clone();
            }
        }

        let mut allowed_markets =
            FastHashMap::with_capacity_and_hasher(cfg.allowed_markets.len(), Default::default());
        for m in &cfg.allowed_markets {
            allowed_markets.insert((m.chain, m.protocol, m.market_id), m.clone());
        }

        let mut unwind_routes =
            FastHashMap::with_capacity_and_hasher(cfg.unwind_routes.len(), Default::default());
        for r in &cfg.unwind_routes {
            unwind_routes.insert((r.chain, r.collateral_token, r.debt_token), r.hops.clone());
        }

        for wb in &cfg.watched_borrowers {
            if !allowed_markets.contains_key(&(wb.chain, wb.protocol, wb.market_id)) {
                warn!(
                    chain = %wb.chain,
                    protocol = ?wb.protocol,
                    market_id = %wb.market_id,
                    borrower = %wb.borrower,
                    "watched borrower references a market outside allowed_markets; it can never be liquidated (Morpho reads count as rejected_unlisted, HyperLend reads are not issued)"
                );
            }
        }

        let (read_specs_by_chain, poll_meta_by_chain) = build_read_specs_and_meta_by_chain(&cfg);

        Ok(Self {
            cfg,
            required_chains,
            lookup: StrategyLookup {
                chain_cfgs,
                allowed_markets,
                unwind_routes,
                read_specs_by_chain,
                poll_meta_by_chain,
            },
            state: StrategyState {
                pool_states: FastHashMap::with_capacity_and_hasher(64, Default::default()),
                oracle_prices_e8: FastHashMap::with_capacity_and_hasher(64, Default::default()),
                morpho_markets: FastHashMap::with_capacity_and_hasher(16, Default::default()),
                morpho_oracle_prices: FastHashMap::with_capacity_and_hasher(16, Default::default()),
                euler_collat_shares_per_unit: FastHashMap::with_capacity_and_hasher(
                    16,
                    Default::default(),
                ),
                euler_max_discounts: FastHashMap::with_capacity_and_hasher(16, Default::default()),
                hyperlend_reserve_configs: FastHashMap::with_capacity_and_hasher(
                    16,
                    Default::default(),
                ),
                in_flight: FastHashMap::with_capacity_and_hasher(64, Default::default()),
                intent_to_borrower: FastHashMap::with_capacity_and_hasher(64, Default::default()),
                next_intent_id: 1,
                stats: IsolatedLiquidatorStats::default(),
            },
        })
    }

    pub fn stats(&self) -> &IsolatedLiquidatorStats {
        &self.state.stats
    }

    pub fn config(&self) -> &IsolatedLiquidatorConfig {
        &self.cfg
    }

    fn evaluate_borrower(
        &mut self,
        event: &DefiEvent,
        snap: &BorrowerPositionSnapshot,
        out: &mut Vec<DefiIntent>,
    ) {
        self.state.stats.borrower_snapshots_evaluated += 1;

        let Some(chain_cfg) = self.lookup.chain_cfg(event.chain) else {
            self.state.stats.rejected_missing_route_or_state += 1;
            return;
        };

        // Gate 1: Strict `listed: true` allowlist only.
        let Some(market_cfg) =
            self.lookup
                .allowed_markets
                .get(&(event.chain, snap.protocol, snap.market_id))
        else {
            self.state.stats.rejected_unlisted += 1;
            return;
        };
        if !snap.listed || !market_cfg.listed {
            self.state.stats.rejected_unlisted += 1;
            return;
        }
        if snap.collateral_token != market_cfg.collateral_token
            || snap.debt_token != market_cfg.debt_token
        {
            self.state.stats.rejected_unlisted += 1;
            return;
        }

        // Gate 2: Deduplicate while borrower liquidation is already in flight.
        let bkey = (event.chain, snap.protocol, snap.market_id, snap.borrower);
        if let Some(entry) = self.state.in_flight.get(&bkey)
            && event.block_number <= entry.expiry_block
        {
            self.state.stats.rejected_in_flight += 1;
            return;
        }

        let Some(sender_wallet) = chain_cfg.sender_wallet.or(self.cfg.sender_wallet) else {
            self.state.stats.rejected_missing_route_or_state += 1;
            return;
        };

        // Gate 3: Resolve USD prices for collateral, debt, and native gas token.
        let Some(&debt_price_e8) = self
            .state
            .oracle_prices_e8
            .get(&(event.chain, snap.debt_token))
        else {
            self.state.stats.rejected_missing_route_or_state += 1;
            return;
        };
        if debt_price_e8 <= 0 {
            self.state.stats.rejected_missing_route_or_state += 1;
            return;
        }
        let native_price_e8 = self.state.effective_native_price_e8(chain_cfg);

        // Gate 4: Protocol-specific liquidation sizing & health-factor check.
        let mut morpho_mode: Option<MorphoLiquidationMode> = None;
        let mut euler_shares_per_unit: Option<U256> = None;
        let (
            debt_to_repay_raw,
            seized_collateral_raw,
            is_insolvent,
            default_flash_fee_bps,
            default_gas,
        ) = match snap.protocol {
            LendingProtocol::MorphoBlue => {
                let Some(oracle_e36) = snap.morpho_oracle_price_e36.or_else(|| {
                    self.state
                        .morpho_oracle_prices
                        .get(&(event.chain, snap.market_id))
                        .copied()
                }) else {
                    self.state.stats.rejected_missing_route_or_state += 1;
                    return;
                };
                let Some(lltv_wad) = snap.lltv_wad.or(market_cfg.morpho_lltv_wad) else {
                    self.state.stats.rejected_missing_route_or_state += 1;
                    return;
                };
                let Some(borrow_shares) = snap.morpho_borrow_shares else {
                    self.state.stats.rejected_missing_route_or_state += 1;
                    warn!(
                        strategy = self.id(),
                        chain = %event.chain,
                        market_id = %snap.market_id,
                        borrower = %snap.borrower,
                        "Morpho liquidation skipped: missing borrow_shares required for share-based liquidate()"
                    );
                    return;
                };
                if borrow_shares.is_zero() {
                    self.state.stats.rejected_healthy += 1;
                    return;
                }
                let market_totals = match (
                    snap.morpho_total_borrow_assets,
                    snap.morpho_total_borrow_shares,
                ) {
                    (Some(a), Some(s)) => Some((a, s)),
                    _ => self
                        .state
                        .morpho_markets
                        .get(&(event.chain, snap.market_id))
                        .map(|m| (m.total_borrow_assets, m.total_borrow_shares)),
                };
                let Some((total_borrow_assets, total_borrow_shares)) = market_totals else {
                    self.state.stats.rejected_missing_route_or_state += 1;
                    warn!(
                        strategy = self.id(),
                        chain = %event.chain,
                        market_id = %snap.market_id,
                        borrower = %snap.borrower,
                        "Morpho liquidation skipped: missing market totalBorrowAssets/totalBorrowShares"
                    );
                    return;
                };
                let Ok(debt_assets_up) = morpho_borrow_shares_to_assets_up(
                    borrow_shares,
                    total_borrow_assets,
                    total_borrow_shares,
                ) else {
                    self.state.stats.rejected_bad_debt_or_unprofitable += 1;
                    return;
                };
                match morpho_liquidation_quote(
                    snap.collateral_raw,
                    debt_assets_up,
                    oracle_e36,
                    lltv_wad,
                ) {
                    Ok(q) => {
                        if q.is_insolvent_bad_debt {
                            self.state.stats.rejected_bad_debt_or_unprofitable += 1;
                            return;
                        }
                        let (mode, repay_assets, seized_assets) = if q.collateral_capped {
                            // H-H (b): repaying every share would seize more collateral than
                            // exists and underflow Morpho's accounting; seize it all instead.
                            let repay = match morpho_repay_for_seized_assets(
                                snap.collateral_raw,
                                total_borrow_assets,
                                total_borrow_shares,
                                oracle_e36,
                                lltv_wad,
                            ) {
                                Ok(r)
                                    if !r.repaid_shares.is_zero()
                                        && r.repaid_shares <= borrow_shares =>
                                {
                                    r
                                }
                                Ok(r) => {
                                    self.state.stats.rejected_bad_debt_or_unprofitable += 1;
                                    warn!(
                                        strategy = self.id(),
                                        chain = %event.chain,
                                        market_id = %snap.market_id,
                                        borrower = %snap.borrower,
                                        repaid_shares = %r.repaid_shares,
                                        borrow_shares = %borrow_shares,
                                        "Morpho seize-by-assets would burn more shares than the borrower owes; skipping"
                                    );
                                    return;
                                }
                                Err(_) => {
                                    self.state.stats.rejected_bad_debt_or_unprofitable += 1;
                                    return;
                                }
                            };
                            (
                                MorphoLiquidationMode::SeizeAssets {
                                    seized_assets: snap.collateral_raw,
                                },
                                repay.repaid_assets,
                                snap.collateral_raw,
                            )
                        } else {
                            let Ok(min_seized_collateral) = morpho_min_seized_collateral_down(
                                borrow_shares,
                                total_borrow_assets,
                                total_borrow_shares,
                                oracle_e36,
                                lltv_wad,
                                MORPHO_MIN_SEIZED_TOLERANCE_BPS,
                                U256::from(MORPHO_MIN_SEIZED_MIN_TOLERANCE_WEI),
                            ) else {
                                self.state.stats.rejected_bad_debt_or_unprofitable += 1;
                                return;
                            };
                            if min_seized_collateral.is_zero() {
                                self.state.stats.rejected_bad_debt_or_unprofitable += 1;
                                return;
                            }
                            (
                                MorphoLiquidationMode::RepayShares {
                                    repaid_shares: borrow_shares,
                                    min_seized_collateral,
                                },
                                debt_assets_up,
                                q.seized_collateral_raw,
                            )
                        };
                        morpho_mode = Some(mode);
                        (
                            repay_assets,
                            seized_assets,
                            q.is_insolvent_bad_debt,
                            // Repaid inside Morpho's own `onMorphoLiquidate` callback: no flash loan.
                            0,
                            chain_cfg.estimated_gas_morpho,
                        )
                    }
                    Err(LendingMathError::PositionHealthy { .. }) => {
                        self.state.stats.rejected_healthy += 1;
                        return;
                    }
                    Err(_) => {
                        self.state.stats.rejected_bad_debt_or_unprofitable += 1;
                        return;
                    }
                }
            }
            LendingProtocol::HyperLend => {
                let Some(&collat_price_e8) = self
                    .state
                    .oracle_prices_e8
                    .get(&(event.chain, snap.collateral_token))
                else {
                    self.state.stats.rejected_missing_route_or_state += 1;
                    return;
                };
                let Some(hf_wad) = snap.health_factor_wad else {
                    self.state.stats.rejected_missing_route_or_state += 1;
                    return;
                };
                let (Some(liq_bonus_bps), Some(protocol_fee_bps)) = (
                    snap.liq_bonus_bps.or(market_cfg.hyperlend_liq_bonus_bps),
                    snap.hyperlend_protocol_fee_bps
                        .or(market_cfg.hyperlend_liquidation_protocol_fee_bps),
                ) else {
                    self.state.stats.rejected_missing_route_or_state += 1;
                    return;
                };
                if let Some(live) = self
                    .state
                    .hyperlend_reserve_configs
                    .get(&(event.chain, snap.collateral_token))
                    && (!live.liquidatable_collateral()
                        || live.liquidation_bonus_bps != liq_bonus_bps
                        || live.liquidation_protocol_fee_bps != protocol_fee_bps)
                {
                    self.state.stats.rejected_hyperlend_reserve_config += 1;
                    warn!(
                        strategy = self.id(),
                        chain = %event.chain,
                        market = %market_cfg.label,
                        collateral = %snap.collateral_token,
                        live_bonus_bps = live.liquidation_bonus_bps,
                        declared_bonus_bps = liq_bonus_bps,
                        live_protocol_fee_bps = live.liquidation_protocol_fee_bps,
                        declared_protocol_fee_bps = protocol_fee_bps,
                        active = live.active,
                        paused = live.paused,
                        "HyperLend collateral reserve is not liquidatable or its live config drifted from the declared market config; update the YAML after review"
                    );
                    return;
                }
                match hyperlend_liquidation_quote(
                    snap.collateral_raw,
                    snap.debt_raw,
                    market_cfg.collateral_decimals,
                    market_cfg.debt_decimals,
                    collat_price_e8,
                    debt_price_e8,
                    liq_bonus_bps,
                    protocol_fee_bps,
                    hf_wad,
                ) {
                    Ok(q) => (
                        q.debt_to_cover_raw,
                        q.seized_collateral_raw,
                        q.is_insolvent_bad_debt,
                        HYPERLEND_FLASHLOAN_PREMIUM_BPS,
                        chain_cfg.estimated_gas_hyperlend,
                    ),
                    Err(LendingMathError::PositionHealthy { .. }) => {
                        self.state.stats.rejected_healthy += 1;
                        return;
                    }
                    Err(_) => {
                        self.state.stats.rejected_bad_debt_or_unprofitable += 1;
                        return;
                    }
                }
            }
            LendingProtocol::EulerV2 => {
                // H2: Block Euler v2 live intents by default until forked-chain verification passes.
                if !self.cfg.allow_unverified_euler {
                    self.state.stats.rejected_euler_unverified += 1;
                    warn!(
                        strategy = self.id(),
                        chain = %event.chain,
                        market_id = %snap.market_id,
                        borrower = %snap.borrower,
                        "Euler v2 liquidation blocked because allow_unverified_euler=false"
                    );
                    return;
                }
                let Some(&collat_price_e8) = self
                    .state
                    .oracle_prices_e8
                    .get(&(event.chain, snap.collateral_token))
                else {
                    self.state.stats.rejected_missing_route_or_state += 1;
                    return;
                };
                let Some(hf_wad) = snap.health_factor_wad else {
                    self.state.stats.rejected_missing_route_or_state += 1;
                    return;
                };
                let Some(max_disc_bps) = snap
                    .max_discount_bps
                    .or_else(|| {
                        self.state
                            .euler_max_discounts
                            .get(&(event.chain, snap.market_id))
                            .copied()
                    })
                    .or(market_cfg.euler_max_discount_bps)
                else {
                    self.state.stats.rejected_missing_route_or_state += 1;
                    return;
                };
                let Some(shares_rate) = snap.euler_collateral_shares_per_unit.or_else(|| {
                    self.state
                        .euler_collat_shares_per_unit
                        .get(&(event.chain, snap.market_id))
                        .copied()
                }) else {
                    self.state.stats.rejected_missing_route_or_state += 1;
                    warn!(
                        strategy = self.id(),
                        chain = %event.chain,
                        market_id = %snap.market_id,
                        borrower = %snap.borrower,
                        "Euler v2 liquidation skipped: missing collateralVault convertToShares rate"
                    );
                    return;
                };
                euler_shares_per_unit = Some(shares_rate);
                let onchain_check = match (
                    snap.euler_check_max_repay_raw,
                    snap.euler_check_max_yield_raw,
                ) {
                    (Some(r), Some(y)) => Some((r, y)),
                    _ => None,
                };
                match euler_liquidation_quote(
                    snap.collateral_raw,
                    snap.debt_raw,
                    market_cfg.collateral_decimals,
                    market_cfg.debt_decimals,
                    collat_price_e8,
                    debt_price_e8,
                    hf_wad,
                    max_disc_bps,
                    onchain_check,
                ) {
                    Ok(q) => (
                        q.repay_assets_raw,
                        q.seized_collateral_raw,
                        q.is_insolvent_bad_debt,
                        MORPHO_FLASHLOAN_FEE_BPS,
                        chain_cfg.estimated_gas_euler,
                    ),
                    Err(LendingMathError::LiquidationsDisabled) => {
                        self.state.stats.rejected_euler_disabled += 1;
                        return;
                    }
                    Err(LendingMathError::PositionHealthy { .. }) => {
                        self.state.stats.rejected_healthy += 1;
                        return;
                    }
                    Err(_) => {
                        self.state.stats.rejected_bad_debt_or_unprofitable += 1;
                        return;
                    }
                }
            }
        };

        // Explicit bad-debt insolvency short-circuit before DEX unwind.
        if is_insolvent {
            self.state.stats.rejected_bad_debt_or_unprofitable += 1;
            return;
        }

        // Gate 5: Dust floor (`debt_to_repay_usd_e8 >= min_debt_usd_e8`, default $500).
        let Ok(debt_usd_e8) =
            RawAmount(debt_to_repay_raw).to_usd_e8_floor(market_cfg.debt_decimals, debt_price_e8)
        else {
            self.state.stats.rejected_bad_debt_or_unprofitable += 1;
            return;
        };
        if debt_usd_e8.0 < self.cfg.min_debt_usd_e8 {
            self.state.stats.rejected_dust_below_floor += 1;
            return;
        }

        // Gate 6: Gas limit & HyperEVM 1s small-block ceiling (`<= 1_800_000`).
        let gas_limit = snap.estimated_gas_override.unwrap_or(default_gas);
        let hard_gas_cap = if event.chain == ChainId::HyperEvm {
            chain_cfg.max_gas_limit.min(HYPEREVM_SMALL_BLOCK_GAS_CAP)
        } else {
            chain_cfg.max_gas_limit
        };
        if gas_limit == 0 || gas_limit > hard_gas_cap {
            self.state.stats.rejected_gas_limit_cap += 1;
            return;
        }

        // Compute EIP-1559 fee parameters strictly from event base_fee_wei + priority fee.
        let priority_wei = snap
            .priority_fee_override_wei
            .unwrap_or(chain_cfg.priority_fee_wei);
        if event.base_fee_wei.0 > chain_cfg.max_fee_per_gas_wei {
            self.state.stats.rejected_gas_share_exceeded += 1;
            return;
        }
        let max_priority_fee_per_gas = Wei(priority_wei.min(
            chain_cfg
                .max_fee_per_gas_wei
                .saturating_sub(event.base_fee_wei.0),
        ));
        let desired_max_fee = event
            .base_fee_wei
            .0
            .saturating_mul(2)
            .saturating_add(max_priority_fee_per_gas.0);
        let max_fee_per_gas = Wei(desired_max_fee.min(chain_cfg.max_fee_per_gas_wei).max(
            event
                .base_fee_wei
                .0
                .saturating_add(max_priority_fee_per_gas.0),
        ));

        // Gate 7: Resolve live AMM pool states along configured multi-hop unwind route (stack-allocated for <= 4 hops).
        let dummy_hop = UnwindHopSpec {
            pool: Address::ZERO,
            token_in: Address::ZERO,
            token_out: Address::ZERO,
            fee_ppm: 0,
            zero_for_one: false,
            pool_kind: UnwindPoolKind::UniV3,
            math_hop: PoolHop::UniV2 {
                reserve_in: U256::ZERO,
                reserve_out: U256::ZERO,
                fee_ppm: 0,
            },
        };
        let mut hop_stack = [dummy_hop; 4];
        let mut hop_len = 0usize;
        let mut hop_overflow: Vec<UnwindHopSpec> = Vec::new();

        if snap.collateral_token != snap.debt_token {
            let Some(route_hops) = self.lookup.unwind_routes.get(&(
                event.chain,
                snap.collateral_token,
                snap.debt_token,
            )) else {
                self.state.stats.rejected_missing_route_or_state += 1;
                return;
            };
            let use_overflow = route_hops.len() > hop_stack.len();
            if use_overflow {
                hop_overflow.reserve(route_hops.len());
            }
            for rh in route_hops {
                let Some(&cached) = self.state.pool_states.get(&(event.chain, rh.pool)) else {
                    self.state.stats.rejected_missing_route_or_state += 1;
                    return;
                };
                let math_hop = match (rh.pool_kind, cached) {
                    (
                        UnwindPoolKind::UniV3 | UnwindPoolKind::Algebra,
                        CachedPoolState::UniV3 {
                            sqrt_price_x96,
                            liquidity,
                            fee_ppm,
                        },
                    ) => PoolHop::UniV3SingleTick {
                        sqrt_price_x96,
                        liquidity,
                        fee_ppm: if fee_ppm > 0 { fee_ppm } else { rh.fee_ppm },
                        zero_for_one: rh.zero_for_one,
                    },
                    (UnwindPoolKind::UniV2, CachedPoolState::UniV2 { reserve0, reserve1 }) => {
                        let (reserve_in, reserve_out) = if rh.zero_for_one {
                            (reserve0, reserve1)
                        } else {
                            (reserve1, reserve0)
                        };
                        PoolHop::UniV2 {
                            reserve_in,
                            reserve_out,
                            fee_ppm: rh.fee_ppm,
                        }
                    }
                    _ => {
                        self.state.stats.rejected_missing_route_or_state += 1;
                        return;
                    }
                };
                let spec = UnwindHopSpec {
                    pool: rh.pool,
                    token_in: rh.token_in,
                    token_out: rh.token_out,
                    fee_ppm: rh.fee_ppm,
                    zero_for_one: rh.zero_for_one,
                    pool_kind: rh.pool_kind,
                    math_hop,
                };
                if use_overflow {
                    hop_overflow.push(spec);
                } else {
                    hop_stack[hop_len] = spec;
                    hop_len += 1;
                }
            }
        }
        let hop_slice: &[UnwindHopSpec] = if !hop_overflow.is_empty() {
            &hop_overflow
        } else {
            &hop_stack[..hop_len]
        };

        // Compute estimated gas cost in USD BEFORE unwind planning so on-chain `minProfit` floor
        // strictly covers BOTH `min_net_profit_usd_e8` AND `estimated_gas_cost_usd_e8`.
        let Ok(estimated_gas_cost_usd_e8) = calculate_tx_gas_cost_usd_e8(
            gas_limit,
            event.base_fee_wei,
            max_fee_per_gas,
            max_priority_fee_per_gas,
            Wei::ZERO,
            native_price_e8,
        ) else {
            self.state.stats.rejected_bad_debt_or_unprofitable += 1;
            return;
        };
        let Some(min_onchain_profit_usd_e8) = self
            .cfg
            .min_net_profit_usd_e8
            .checked_add(estimated_gas_cost_usd_e8.0)
        else {
            self.state.stats.rejected_bad_debt_or_unprofitable += 1;
            return;
        };

        // Convert `min_net_profit_usd_e8 + estimated_gas_cost_usd_e8` into conservative native debt units (ceil).
        let Ok(min_profit_debt_raw) = RawAmount::from_usd_e8_ceil(
            UsdE8(min_onchain_profit_usd_e8),
            market_cfg.debt_decimals,
            debt_price_e8,
        ) else {
            self.state.stats.rejected_bad_debt_or_unprofitable += 1;
            return;
        };

        let flash_fee_bps = snap.flash_fee_bps_override.unwrap_or(default_flash_fee_bps);

        let plan_params = UnwindPlanParams {
            collateral_token: snap.collateral_token,
            debt_token: snap.debt_token,
            debt_decimals: market_cfg.debt_decimals,
            debt_price_usd_e8: debt_price_e8,
            seized_collateral_raw,
            debt_to_repay_raw,
            flash_fee_bps,
            slippage_buffer_bps: self.cfg.slippage_buffer_bps,
            min_profit_debt_raw: min_profit_debt_raw.0,
            gas_limit,
            base_fee_wei: event.base_fee_wei,
            max_fee_per_gas,
            max_priority_fee_per_gas,
            l1_data_fee_wei: Wei::ZERO,
            native_price_usd_e8: native_price_e8,
        };

        // Gate 8: Pure-Rust exact U256 unwind simulation + bad-debt rejection.
        let plan = match plan_liquidation_unwind(&plan_params, hop_slice) {
            Ok(p) => p,
            Err(LendingMathError::MissingUnwindRoute { .. }) => {
                self.state.stats.rejected_missing_route_or_state += 1;
                return;
            }
            Err(_) => {
                self.state.stats.rejected_bad_debt_or_unprofitable += 1;
                return;
            }
        };

        // Gate 9: Net profit USD floor + strict `gas_cost <= expected_net_profit * 15 / 100`.
        if plan.net_profit_usd_e8.0 < self.cfg.min_net_profit_usd_e8
            || plan.net_profit_usd_e8.0 <= 0
        {
            self.state.stats.rejected_bad_debt_or_unprofitable += 1;
            return;
        }
        let lhs = plan.gas_cost_usd_e8.0.checked_mul(10_000);
        let rhs = plan
            .net_profit_usd_e8
            .0
            .checked_mul(self.cfg.max_gas_share_of_net_profit_bps as i128);
        match (lhs, rhs) {
            (Some(l), Some(r)) if l <= r => {}
            _ => {
                self.state.stats.rejected_gas_share_exceeded += 1;
                return;
            }
        }

        // Gate 10: Encode ready-to-sign `IFlashLiquidator` calldata with checked `uint24` fees.
        let sol_hops = match hop_slice
            .iter()
            .map(UnwindHopSpec::to_sol_hop)
            .collect::<Result<Vec<_>, _>>()
        {
            Ok(hops) => hops,
            Err(err) => {
                self.state.stats.rejected_parse_error += 1;
                warn!(
                    strategy = self.id(),
                    chain = %event.chain,
                    borrower = %snap.borrower,
                    error = %err,
                    "failed to encode unwind swap hop"
                );
                return;
            }
        };
        let calldata = match snap.protocol {
            LendingProtocol::MorphoBlue => {
                let (Some(morpho), Some(oracle), Some(irm), Some(lltv), Some(mode)) = (
                    chain_cfg.morpho_blue,
                    market_cfg.morpho_oracle,
                    market_cfg.morpho_irm,
                    snap.lltv_wad.or(market_cfg.morpho_lltv_wad),
                    morpho_mode,
                ) else {
                    self.state.stats.rejected_missing_route_or_state += 1;
                    return;
                };
                let (seized_assets, repaid_shares, min_seized_collateral) = match mode {
                    MorphoLiquidationMode::RepayShares {
                        repaid_shares,
                        min_seized_collateral,
                    } => (U256::ZERO, repaid_shares, min_seized_collateral),
                    MorphoLiquidationMode::SeizeAssets { seized_assets } => {
                        (seized_assets, U256::ZERO, seized_assets)
                    }
                };
                encode_flash_morpho_liquidation(MorphoLiqParams {
                    morpho,
                    marketParams: MarketParams {
                        loanToken: snap.debt_token,
                        collateralToken: snap.collateral_token,
                        oracle,
                        irm,
                        lltv,
                    },
                    borrower: snap.borrower,
                    seizedAssets: seized_assets,
                    repaidShares: repaid_shares,
                    minSeizedCollateral: min_seized_collateral,
                    minProfitLoanToken: plan.min_profit_debt_raw,
                    swapPath: sol_hops,
                })
            }
            LendingProtocol::HyperLend => {
                let Some(pool) = chain_cfg.hyperlend_pool else {
                    self.state.stats.rejected_missing_route_or_state += 1;
                    return;
                };
                encode_flash_hyperlend_liquidation(HyperLendLiqParams {
                    pool,
                    collateralAsset: snap.collateral_token,
                    debtAsset: snap.debt_token,
                    borrower: snap.borrower,
                    debtToCover: plan.debt_to_repay_raw,
                    minProfitDebtToken: plan.min_profit_debt_raw,
                    swapPath: sol_hops,
                })
            }
            LendingProtocol::EulerV2 => {
                let (
                    Some(evc),
                    Some(flash_lender),
                    Some(liab_vault),
                    Some(collat_vault),
                    Some(shares_per_unit),
                ) = (
                    chain_cfg.euler_evc,
                    chain_cfg.morpho_blue,
                    market_cfg.euler_liability_vault,
                    market_cfg.euler_collateral_vault,
                    euler_shares_per_unit,
                )
                else {
                    self.state.stats.rejected_missing_route_or_state += 1;
                    return;
                };
                let Ok(unit_scale) = pow10_u256(market_cfg.collateral_decimals) else {
                    self.state.stats.rejected_missing_route_or_state += 1;
                    return;
                };
                // H2: Convert asset-denominated min yield into collateral-vault shares rounded DOWN.
                let Ok(min_yield_shares) = euler_convert_assets_to_shares_down(
                    plan.seized_collateral_raw,
                    shares_per_unit,
                    unit_scale,
                ) else {
                    self.state.stats.rejected_bad_debt_or_unprofitable += 1;
                    return;
                };
                if min_yield_shares.is_zero() {
                    self.state.stats.rejected_bad_debt_or_unprofitable += 1;
                    return;
                }
                encode_flash_euler_liquidation(EulerLiqParams {
                    evc,
                    liabilityVault: liab_vault,
                    collateralVault: collat_vault,
                    violator: snap.borrower,
                    flashLender: flash_lender,
                    debtAsset: snap.debt_token,
                    repayAssets: plan.debt_to_repay_raw,
                    minYieldShares: min_yield_shares,
                    minProfitDebtToken: plan.min_profit_debt_raw,
                    swapPath: sol_hops,
                })
            }
        };

        let valid_ahead = market_cfg
            .max_valid_blocks_ahead_override
            .unwrap_or(chain_cfg.max_valid_blocks_ahead);
        let max_valid_block = event.block_number.saturating_add(valid_ahead);

        let Ok(collat_meta) = TokenMeta::new(
            event.chain,
            snap.collateral_token,
            market_cfg.collateral_decimals,
            false,
            false,
        ) else {
            self.state.stats.rejected_missing_route_or_state += 1;
            return;
        };
        let Ok(debt_meta) = TokenMeta::new(
            event.chain,
            snap.debt_token,
            market_cfg.debt_decimals,
            false,
            false,
        ) else {
            self.state.stats.rejected_missing_route_or_state += 1;
            return;
        };

        // Strict bounded in-flight cap: prune expired entries first, and if still full REJECT
        // submission rather than emitting an untracked transaction!
        if self.state.in_flight.len() >= self.cfg.max_in_flight_entries {
            self.state
                .prune_expired_in_flight(event.chain, event.block_number);
        }
        if self.state.in_flight.len() >= self.cfg.max_in_flight_entries {
            self.state.stats.rejected_in_flight += 1;
            warn!(
                strategy = self.id(),
                chain = %event.chain,
                borrower = %snap.borrower,
                cap = self.cfg.max_in_flight_entries,
                "in-flight liquidation map is at hard capacity; refusing to send untracked intent"
            );
            return;
        }

        let intent_id = self.state.allocate_intent_id();
        self.state.in_flight.insert(
            bkey,
            InFlightEntry {
                intent_id,
                expiry_block: max_valid_block,
            },
        );
        self.state.intent_to_borrower.insert(intent_id, bkey);

        self.state.stats.intents_emitted += 1;
        if matches!(morpho_mode, Some(MorphoLiquidationMode::SeizeAssets { .. })) {
            self.state.stats.morpho_seize_by_assets_intents += 1;
        }
        out.push(DefiIntent::EvmTx(DefiTxIntent {
            intent_id,
            strategy_id: self.id().to_string(),
            from: Some(sender_wallet),
            chain: event.chain,
            target_block: event.block_number,
            max_valid_block,
            to: chain_cfg.executor_contract,
            calldata,
            value_wei: Wei::ZERO,
            gas_limit,
            max_fee_per_gas,
            max_priority_fee_per_gas,
            expected_gross_profit_usd_e8: plan.gross_profit_usd_e8,
            estimated_gas_cost_usd_e8: plan.gas_cost_usd_e8,
            estimated_flash_fee_usd_e8: plan.flash_fee_usd_e8,
            notional_usd_e8: plan.debt_notional_usd_e8,
            min_out_guard: Some((snap.debt_token, RawAmount(plan.min_out_debt_raw))),
            slippage_bps: Some(plan.slippage_collar_bps as i32),
            broadcast_mode: BroadcastMode::PublicFanout,
            involved_tokens: vec![collat_meta, debt_meta],
            approval_amount: None,
            is_inventory_expanding: false,
            is_risk_reducing: false,
            waive_eth_call_sim: false,
        }));
    }
}

impl DefiStrategy for IsolatedLiquidatorStrategy {
    fn id(&self) -> &'static str {
        "isolated_liquidator"
    }

    fn required_chains(&self) -> &[ChainId] {
        &self.required_chains
    }

    fn state_read_specs(&self, chain: ChainId) -> &[MulticallReadSpec] {
        self.lookup
            .read_specs_by_chain
            .get(&chain)
            .map(Vec::as_slice)
            .unwrap_or(&[])
    }

    fn on_event(&mut self, event: &DefiEvent, out: &mut Vec<DefiIntent>) {
        self.state.stats.events_processed += 1;

        match &event.payload {
            DefiPayload::NewHead { .. } => {
                self.state
                    .prune_expired_in_flight(event.chain, event.block_number);
            }
            DefiPayload::StateBatch { updates } => {
                self.state
                    .prune_expired_in_flight(event.chain, event.block_number);

                // Pass 1: Ingest all pool, oracle, and market state updates (both typed and raw
                // Multicall3 `RawCallResult`) BEFORE evaluating borrower positions so ordering
                // inside the batch never causes stale reads.
                let mut has_custom = false;
                let mut raw_v3_price: Option<HashMap<Address, (U256, u32)>> = None;
                let mut raw_v3_liq: Option<HashMap<Address, u128>> = None;
                let mut raw_borrower_evals: Vec<RawBorrowerEval> = Vec::new();
                // HyperLend borrowers need three reads each; keep first-seen order for determinism.
                let mut hyperlend_reads: Vec<((B256, Address), HyperLendBorrowerReads)> =
                    Vec::new();
                let mut hyperlend_read_idx: FastHashMap<(B256, Address), usize> =
                    FastHashMap::default();

                for upd in updates {
                    match upd {
                        StateUpdate::UniV3Slot0 {
                            pool,
                            sqrt_price_x96,
                            liquidity,
                            fee_ppm,
                            ..
                        } => {
                            self.state.record_pool_v3(
                                event.chain,
                                *pool,
                                *sqrt_price_x96,
                                *liquidity,
                                *fee_ppm,
                            );
                        }
                        StateUpdate::UniV2Reserves {
                            pool,
                            reserve0,
                            reserve1,
                            ..
                        } => {
                            self.state
                                .record_pool_v2(event.chain, *pool, *reserve0, *reserve1);
                        }
                        StateUpdate::OraclePrice {
                            asset, price_e8, ..
                        } => {
                            self.state
                                .record_oracle_price(event.chain, *asset, *price_e8);
                        }
                        StateUpdate::CustomJson { .. } => {
                            has_custom = true;
                        }
                        StateUpdate::RawCallResult {
                            tag,
                            target,
                            success,
                            return_data,
                        } => {
                            let Some(meta) = self.lookup.poll_meta(event.chain, *tag).cloned()
                            else {
                                self.state.stats.rejected_parse_error += 1;
                                warn!(
                                    strategy = self.id(),
                                    chain = %event.chain,
                                    block = event.block_number,
                                    tag = *tag,
                                    target = %target,
                                    "unknown Multicall3 tag in RawCallResult"
                                );
                                continue;
                            };
                            if !*success {
                                if meta.is_borrower_read() {
                                    self.state.stats.failed_borrower_reads += 1;
                                } else {
                                    self.state.stats.rejected_parse_error += 1;
                                }
                                warn!(
                                    strategy = self.id(),
                                    chain = %event.chain,
                                    block = event.block_number,
                                    tag = *tag,
                                    target = %target,
                                    call = meta.kind_name(),
                                    "Multicall3 call reverted in RawCallResult"
                                );
                                continue;
                            }
                            match meta {
                                PollCallMeta::UniV3Slot0 { pool, fee_ppm, .. } => {
                                    match IUniswapV3Pool::slot0Call::abi_decode_returns(return_data)
                                    {
                                        Ok(s0) => {
                                            raw_v3_price
                                                .get_or_insert_with(HashMap::new)
                                                .insert(pool, (U256::from(s0.sqrtPriceX96), fee_ppm));
                                        }
                                        Err(err) => {
                                            self.state.stats.rejected_parse_error += 1;
                                            warn!(
                                                strategy = self.id(),
                                                chain = %event.chain,
                                                pool = %pool,
                                                error = %err,
                                                "failed to decode UniV3 slot0() RawCallResult"
                                            );
                                        }
                                    }
                                }
                                PollCallMeta::AlgebraGlobalState { pool, fee_ppm, .. } => {
                                    match IAlgebraIntegralPool::globalStateCall::abi_decode_returns(
                                        return_data,
                                    ) {
                                        Ok(gs) => {
                                            let live_fee =
                                                if gs.lastFee > 0 { gs.lastFee as u32 } else { fee_ppm };
                                            raw_v3_price
                                                .get_or_insert_with(HashMap::new)
                                                .insert(pool, (U256::from(gs.price), live_fee));
                                        }
                                        Err(err) => {
                                            self.state.stats.rejected_parse_error += 1;
                                            warn!(
                                                strategy = self.id(),
                                                chain = %event.chain,
                                                pool = %pool,
                                                error = %err,
                                                "failed to decode Algebra globalState() RawCallResult"
                                            );
                                        }
                                    }
                                }
                                PollCallMeta::PoolLiquidity { pool, .. } => {
                                    match IUniswapV3Pool::liquidityCall::abi_decode_returns(
                                        return_data,
                                    ) {
                                        Ok(liq) => {
                                            raw_v3_liq
                                                .get_or_insert_with(HashMap::new)
                                                .insert(pool, liq);
                                        }
                                        Err(err) => {
                                            self.state.stats.rejected_parse_error += 1;
                                            warn!(
                                                strategy = self.id(),
                                                chain = %event.chain,
                                                pool = %pool,
                                                error = %err,
                                                "failed to decode pool liquidity() RawCallResult"
                                            );
                                        }
                                    }
                                }
                                PollCallMeta::UniV2Reserves { pool, .. } => {
                                    match IUniswapV2Pair::getReservesCall::abi_decode_returns(
                                        return_data,
                                    ) {
                                        Ok(res) => {
                                            self.state.record_pool_v2(
                                                event.chain,
                                                pool,
                                                U256::from(res.reserve0),
                                                U256::from(res.reserve1),
                                            );
                                        }
                                        Err(err) => {
                                            self.state.stats.rejected_parse_error += 1;
                                            warn!(
                                                strategy = self.id(),
                                                chain = %event.chain,
                                                pool = %pool,
                                                error = %err,
                                                "failed to decode UniV2 getReserves() RawCallResult"
                                            );
                                        }
                                    }
                                }
                                PollCallMeta::HyperLendOraclePrice { asset, .. } => {
                                    match IHyperLendOracle::getAssetPriceCall::abi_decode_returns(
                                        return_data,
                                    ) {
                                        Ok(px) => match i64::try_from(px) {
                                            Ok(px_i64) if px_i64 > 0 => {
                                                self.state.record_oracle_price(
                                                    event.chain,
                                                    asset,
                                                    px_i64,
                                                );
                                            }
                                            _ => {
                                                self.state.stats.rejected_parse_error += 1;
                                                warn!(
                                                    strategy = self.id(),
                                                    chain = %event.chain,
                                                    asset = %asset,
                                                    price = %px,
                                                    "invalid non-positive/overflowing HyperLend oracle price"
                                                );
                                            }
                                        },
                                        Err(err) => {
                                            self.state.stats.rejected_parse_error += 1;
                                            warn!(
                                                strategy = self.id(),
                                                chain = %event.chain,
                                                asset = %asset,
                                                error = %err,
                                                "failed to decode HyperLend getAssetPrice() RawCallResult"
                                            );
                                        }
                                    }
                                }
                                PollCallMeta::MorphoMarket { market_id, .. } => {
                                    match IMorphoBlue::marketCall::abi_decode_returns(return_data) {
                                        Ok(mkt) => {
                                            self.state.record_morpho_market(
                                                event.chain,
                                                market_id,
                                                U256::from(mkt.totalBorrowAssets),
                                                U256::from(mkt.totalBorrowShares),
                                            );
                                        }
                                        Err(err) => {
                                            self.state.stats.rejected_parse_error += 1;
                                            warn!(
                                                strategy = self.id(),
                                                chain = %event.chain,
                                                market_id = %market_id,
                                                error = %err,
                                                "failed to decode Morpho market() RawCallResult"
                                            );
                                        }
                                    }
                                }
                                PollCallMeta::MorphoOraclePrice { market_id, .. } => {
                                    match IMorphoOracle::priceCall::abi_decode_returns(return_data)
                                    {
                                        Ok(px_e36) if !px_e36.is_zero() => {
                                            self.state.record_morpho_oracle_price(
                                                event.chain,
                                                market_id,
                                                px_e36,
                                            );
                                        }
                                        Ok(_) => {
                                            self.state.stats.rejected_parse_error += 1;
                                            warn!(
                                                strategy = self.id(),
                                                chain = %event.chain,
                                                market_id = %market_id,
                                                "Morpho oracle price() returned zero"
                                            );
                                        }
                                        Err(err) => {
                                            self.state.stats.rejected_parse_error += 1;
                                            warn!(
                                                strategy = self.id(),
                                                chain = %event.chain,
                                                market_id = %market_id,
                                                error = %err,
                                                "failed to decode Morpho oracle price() RawCallResult"
                                            );
                                        }
                                    }
                                }
                                PollCallMeta::MorphoBorrowerPosition {
                                    market_id,
                                    borrower,
                                    ..
                                } => {
                                    match IMorphoBlue::positionCall::abi_decode_returns(return_data)
                                    {
                                        Ok(pos) => {
                                            raw_borrower_evals.push(RawBorrowerEval::Morpho {
                                                market_id,
                                                borrower,
                                                borrow_shares: U256::from(pos.borrowShares),
                                                collateral_raw: U256::from(pos.collateral),
                                            });
                                        }
                                        Err(err) => {
                                            self.state.stats.failed_borrower_reads += 1;
                                            warn!(
                                                strategy = self.id(),
                                                chain = %event.chain,
                                                market_id = %market_id,
                                                borrower = %borrower,
                                                error = %err,
                                                "failed to decode Morpho position() RawCallResult"
                                            );
                                        }
                                    }
                                }
                                PollCallMeta::HyperLendUserAccountData {
                                    market_id,
                                    borrower,
                                    ..
                                } => {
                                    match IHyperLendPool::getUserAccountDataCall::abi_decode_returns(
                                        return_data,
                                    ) {
                                        Ok(acct) => {
                                            let key = (market_id, borrower);
                                            let idx = *hyperlend_read_idx.entry(key).or_insert_with(|| {
                                                hyperlend_reads.push((key, HyperLendBorrowerReads::default()));
                                                hyperlend_reads.len() - 1
                                            });
                                            hyperlend_reads[idx].1.health_factor_wad = Some(acct.healthFactor);
                                        }
                                        Err(err) => {
                                            self.state.stats.failed_borrower_reads += 1;
                                            warn!(
                                                strategy = self.id(),
                                                chain = %event.chain,
                                                market_id = %market_id,
                                                borrower = %borrower,
                                                error = %err,
                                                "failed to decode HyperLend getUserAccountData() RawCallResult"
                                            );
                                        }
                                    }
                                }
                                PollCallMeta::HyperLendUserReserve {
                                    market_id,
                                    borrower,
                                    role,
                                    ..
                                } => {
                                    match IHyperLendDataProvider::getUserReserveDataCall::abi_decode_returns(
                                        return_data,
                                    ) {
                                        Ok(r) => {
                                            let key = (market_id, borrower);
                                            let idx = *hyperlend_read_idx.entry(key).or_insert_with(|| {
                                                hyperlend_reads.push((key, HyperLendBorrowerReads::default()));
                                                hyperlend_reads.len() - 1
                                            });
                                            let reads = &mut hyperlend_reads[idx].1;
                                            match role {
                                                HyperLendReserveRole::Collateral => {
                                                    reads.collateral = Some((
                                                        r.currentATokenBalance,
                                                        r.usageAsCollateralEnabled,
                                                    ));
                                                }
                                                HyperLendReserveRole::Debt => {
                                                    reads.debt_raw = r
                                                        .currentVariableDebt
                                                        .checked_add(r.currentStableDebt);
                                                }
                                            }
                                        }
                                        Err(err) => {
                                            self.state.stats.failed_borrower_reads += 1;
                                            warn!(
                                                strategy = self.id(),
                                                chain = %event.chain,
                                                market_id = %market_id,
                                                borrower = %borrower,
                                                error = %err,
                                                "failed to decode HyperLend getUserReserveData() RawCallResult"
                                            );
                                        }
                                    }
                                }
                                PollCallMeta::HyperLendReserveConfig { asset, .. } => {
                                    match IHyperLendPool::getConfigurationCall::abi_decode_returns(
                                        return_data,
                                    ) {
                                        Ok(raw_cfg) => {
                                            self.state.record_hyperlend_reserve_config(
                                                event.chain,
                                                asset,
                                                HyperLendReserveConfig::decode(raw_cfg),
                                            );
                                        }
                                        Err(err) => {
                                            self.state.stats.rejected_parse_error += 1;
                                            warn!(
                                                strategy = self.id(),
                                                chain = %event.chain,
                                                asset = %asset,
                                                error = %err,
                                                "failed to decode HyperLend getConfiguration() RawCallResult"
                                            );
                                        }
                                    }
                                }
                                PollCallMeta::EulerConvertToShares { market_id, .. } => {
                                    match IEulerVault::convertToSharesCall::abi_decode_returns(
                                        return_data,
                                    ) {
                                        Ok(shares_per_unit) if !shares_per_unit.is_zero() => {
                                            self.state.record_euler_shares_per_unit(
                                                event.chain,
                                                market_id,
                                                shares_per_unit,
                                            );
                                        }
                                        Ok(_) => {
                                            self.state.stats.rejected_parse_error += 1;
                                            warn!(
                                                strategy = self.id(),
                                                chain = %event.chain,
                                                market_id = %market_id,
                                                "Euler collateralVault convertToShares() returned zero"
                                            );
                                        }
                                        Err(err) => {
                                            self.state.stats.rejected_parse_error += 1;
                                            warn!(
                                                strategy = self.id(),
                                                chain = %event.chain,
                                                market_id = %market_id,
                                                error = %err,
                                                "failed to decode Euler convertToShares() RawCallResult"
                                            );
                                        }
                                    }
                                }
                                PollCallMeta::EulerMaxDiscount { market_id, .. } => {
                                    match IEulerVault::maxLiquidationDiscountCall::abi_decode_returns(
                                        return_data,
                                    ) {
                                        Ok(disc) => {
                                            self.state.record_euler_max_discount(
                                                event.chain,
                                                market_id,
                                                disc as u32,
                                            );
                                        }
                                        Err(err) => {
                                            self.state.stats.rejected_parse_error += 1;
                                            warn!(
                                                strategy = self.id(),
                                                chain = %event.chain,
                                                market_id = %market_id,
                                                error = %err,
                                                "failed to decode Euler maxLiquidationDiscount() RawCallResult"
                                            );
                                        }
                                    }
                                }
                                PollCallMeta::EulerTotalBorrows { market_id, .. } => {
                                    if let Err(err) =
                                        IEulerVault::totalBorrowsCall::abi_decode_returns(
                                            return_data,
                                        )
                                    {
                                        self.state.stats.rejected_parse_error += 1;
                                        warn!(
                                            strategy = self.id(),
                                            chain = %event.chain,
                                            market_id = %market_id,
                                            error = %err,
                                            "failed to decode Euler totalBorrows() RawCallResult"
                                        );
                                    }
                                }
                                PollCallMeta::EulerCheckLiquidation {
                                    market_id,
                                    borrower,
                                    ..
                                } => {
                                    match IEulerVault::checkLiquidationCall::abi_decode_returns(
                                        return_data,
                                    ) {
                                        Ok(chk) => {
                                            raw_borrower_evals.push(RawBorrowerEval::Euler {
                                                market_id,
                                                borrower,
                                                max_repay_raw: chk.maxRepay,
                                                max_yield_shares: chk.maxYield,
                                            });
                                        }
                                        Err(err) => {
                                            self.state.stats.failed_borrower_reads += 1;
                                            warn!(
                                                strategy = self.id(),
                                                chain = %event.chain,
                                                market_id = %market_id,
                                                borrower = %borrower,
                                                error = %err,
                                                "failed to decode Euler checkLiquidation() RawCallResult"
                                            );
                                        }
                                    }
                                }
                            }
                        }
                        StateUpdate::Erc20Balance { .. } => {}
                    }
                }

                // Pair any raw V3/Algebra price calls with their companion liquidity() calls.
                if let Some(prices) = raw_v3_price {
                    for (pool, (sqrt_price_x96, fee_ppm)) in prices {
                        let liquidity = raw_v3_liq
                            .as_ref()
                            .and_then(|m| m.get(&pool).copied())
                            .or_else(|| match self.state.pool_states.get(&(event.chain, pool)) {
                                Some(CachedPoolState::UniV3 { liquidity, .. }) => Some(*liquidity),
                                _ => None,
                            });
                        if let Some(liq) = liquidity {
                            self.state.record_pool_v3(
                                event.chain,
                                pool,
                                sqrt_price_x96,
                                liq,
                                fee_ppm,
                            );
                        } else {
                            self.state.stats.rejected_parse_error += 1;
                            warn!(
                                strategy = self.id(),
                                chain = %event.chain,
                                pool = %pool,
                                "missing companion liquidity() for raw V3/Algebra pool update"
                            );
                        }
                    }
                }

                // HyperLend borrowers with all three reads decoded join the evaluation queue;
                // a borrower missing one was already counted in `failed_borrower_reads`.
                for ((market_id, borrower), reads) in hyperlend_reads {
                    if let (
                        Some(health_factor_wad),
                        Some((collateral_raw, collateral_enabled)),
                        Some(debt_raw),
                    ) = (reads.health_factor_wad, reads.collateral, reads.debt_raw)
                    {
                        raw_borrower_evals.push(RawBorrowerEval::HyperLend {
                            market_id,
                            borrower,
                            health_factor_wad,
                            collateral_raw,
                            collateral_enabled,
                            debt_raw,
                        });
                    }
                }

                // Pass 2a: Evaluate every decoded live Multicall3 borrower read.
                for eval in raw_borrower_evals {
                    self.evaluate_raw_borrower(event, eval, out);
                }

                // Pass 2b: Evaluate every JSON borrower liquidation snapshot deterministically.
                if has_custom {
                    for upd in updates {
                        if let StateUpdate::CustomJson { kind, data_json } = upd
                            && kind == BORROWER_SNAPSHOT_KIND
                        {
                            match serde_json::from_str::<BorrowerPositionSnapshot>(data_json) {
                                Ok(snap) => self.evaluate_borrower(event, &snap, out),
                                Err(err) => {
                                    self.state.stats.rejected_parse_error += 1;
                                    warn!(
                                        strategy = self.id(),
                                        chain = %event.chain,
                                        block = event.block_number,
                                        error = %err,
                                        "failed to parse lending_borrower_snapshot JSON"
                                    );
                                }
                            }
                        }
                    }
                }
            }
            DefiPayload::LogEvent { .. }
            | DefiPayload::CexRef(_)
            | DefiPayload::HyperliquidDexSnapshot { .. }
            | DefiPayload::DlnOrderCreated { .. }
            | DefiPayload::RpcHealth { .. } => {}
        }
    }

    fn on_tx_outcome(&mut self, outcome: &TxOutcome) {
        if outcome.strategy_id != self.id() {
            return;
        }
        let Some(chain) = outcome.chain() else {
            return;
        };
        debug!(
            strategy = self.id(),
            chain = %chain,
            intent_id = outcome.intent_id,
            tx_hash = %outcome.tx_hash,
            status = ?outcome.status,
            realized_pnl = %outcome.realized_pnl_usd_e8,
            "isolated_liquidator observed tx outcome"
        );
        if outcome.intent_id == 0 {
            return;
        }
        // Strictly match by `intent_id` and release ONLY that borrower's lock (never wipe the whole chain!).
        if let Some(bkey) = self.state.intent_to_borrower.remove(&outcome.intent_id)
            && let Some(entry) = self.state.in_flight.get(&bkey)
            && entry.intent_id == outcome.intent_id
        {
            self.state.in_flight.remove(&bkey);
        }
    }
}

/// Decoded live borrower read queued from `StateUpdate::RawCallResult` for Pass 2 evaluation.
#[derive(Debug, Clone, Copy)]
enum RawBorrowerEval {
    Morpho {
        market_id: B256,
        borrower: Address,
        borrow_shares: U256,
        collateral_raw: U256,
    },
    /// Per-reserve HyperLend balances for one allowlisted (collateral, debt) market (M16: sizing
    /// from account-wide USD totals mis-sized every multi-asset borrower).
    HyperLend {
        market_id: B256,
        borrower: Address,
        health_factor_wad: U256,
        /// aToken balance of the market's collateral reserve.
        collateral_raw: U256,
        /// `usageAsCollateralEnabled` for that reserve; `liquidationCall` cannot seize it otherwise.
        collateral_enabled: bool,
        /// Variable + stable debt in the market's debt reserve.
        debt_raw: U256,
    },
    Euler {
        market_id: B256,
        borrower: Address,
        max_repay_raw: U256,
        /// `checkLiquidation().maxYield`, in collateral-vault SHARES.
        max_yield_shares: U256,
    },
}

/// The three reads that make up one HyperLend borrower evaluation, assembled across a batch.
#[derive(Debug, Clone, Copy, Default)]
struct HyperLendBorrowerReads {
    health_factor_wad: Option<U256>,
    collateral: Option<(U256, bool)>,
    debt_raw: Option<U256>,
}

impl IsolatedLiquidatorStrategy {
    fn evaluate_raw_borrower(
        &mut self,
        event: &DefiEvent,
        eval: RawBorrowerEval,
        out: &mut Vec<DefiIntent>,
    ) {
        match eval {
            RawBorrowerEval::Morpho {
                market_id,
                borrower,
                borrow_shares,
                collateral_raw,
            } => {
                if borrow_shares.is_zero() {
                    self.state.stats.borrower_snapshots_evaluated += 1;
                    self.state.stats.rejected_healthy += 1;
                    return;
                }
                let Some(market_cfg) = self
                    .lookup
                    .allowed_markets
                    .get(&(event.chain, LendingProtocol::MorphoBlue, market_id))
                    .cloned()
                else {
                    self.state.stats.borrower_snapshots_evaluated += 1;
                    self.state.stats.rejected_unlisted += 1;
                    return;
                };
                let Some(mkt) = self
                    .state
                    .morpho_markets
                    .get(&(event.chain, market_id))
                    .copied()
                else {
                    self.state.stats.borrower_snapshots_evaluated += 1;
                    self.state.stats.rejected_missing_route_or_state += 1;
                    return;
                };
                let Ok(debt_raw) = morpho_borrow_shares_to_assets_up(
                    borrow_shares,
                    mkt.total_borrow_assets,
                    mkt.total_borrow_shares,
                ) else {
                    self.state.stats.borrower_snapshots_evaluated += 1;
                    self.state.stats.rejected_bad_debt_or_unprofitable += 1;
                    return;
                };
                let snap = BorrowerPositionSnapshot {
                    protocol: LendingProtocol::MorphoBlue,
                    market_id,
                    listed: market_cfg.listed,
                    borrower,
                    collateral_token: market_cfg.collateral_token,
                    debt_token: market_cfg.debt_token,
                    collateral_raw,
                    debt_raw,
                    morpho_oracle_price_e36: self
                        .state
                        .morpho_oracle_prices
                        .get(&(event.chain, market_id))
                        .copied(),
                    morpho_borrow_shares: Some(borrow_shares),
                    morpho_total_borrow_assets: Some(mkt.total_borrow_assets),
                    morpho_total_borrow_shares: Some(mkt.total_borrow_shares),
                    lltv_wad: market_cfg.morpho_lltv_wad,
                    health_factor_wad: None,
                    liq_bonus_bps: None,
                    hyperlend_protocol_fee_bps: None,
                    max_discount_bps: None,
                    euler_collateral_shares_per_unit: None,
                    euler_check_max_repay_raw: None,
                    euler_check_max_yield_raw: None,
                    estimated_gas_override: None,
                    priority_fee_override_wei: None,
                    flash_fee_bps_override: None,
                };
                self.evaluate_borrower(event, &snap, out);
            }
            RawBorrowerEval::HyperLend {
                market_id,
                borrower,
                health_factor_wad,
                collateral_raw,
                collateral_enabled,
                debt_raw,
            } => {
                if debt_raw.is_zero() || health_factor_wad >= wad_u256() {
                    self.state.stats.borrower_snapshots_evaluated += 1;
                    self.state.stats.rejected_healthy += 1;
                    return;
                }
                let Some(market_cfg) = self
                    .lookup
                    .allowed_markets
                    .get(&(event.chain, LendingProtocol::HyperLend, market_id))
                    .cloned()
                else {
                    self.state.stats.borrower_snapshots_evaluated += 1;
                    self.state.stats.rejected_unlisted += 1;
                    return;
                };
                if !collateral_enabled || collateral_raw.is_zero() {
                    self.state.stats.borrower_snapshots_evaluated += 1;
                    self.state.stats.rejected_hyperlend_reserve_config += 1;
                    debug!(
                        strategy = self.id(),
                        chain = %event.chain,
                        market = %market_cfg.label,
                        borrower = %borrower,
                        collateral_enabled,
                        "HyperLend borrower holds no seizable collateral in this market's reserve"
                    );
                    return;
                }
                let snap = BorrowerPositionSnapshot {
                    protocol: LendingProtocol::HyperLend,
                    market_id,
                    listed: market_cfg.listed,
                    borrower,
                    collateral_token: market_cfg.collateral_token,
                    debt_token: market_cfg.debt_token,
                    collateral_raw,
                    debt_raw,
                    morpho_oracle_price_e36: None,
                    morpho_borrow_shares: None,
                    morpho_total_borrow_assets: None,
                    morpho_total_borrow_shares: None,
                    lltv_wad: None,
                    health_factor_wad: Some(health_factor_wad),
                    liq_bonus_bps: None,
                    hyperlend_protocol_fee_bps: None,
                    max_discount_bps: None,
                    euler_collateral_shares_per_unit: None,
                    euler_check_max_repay_raw: None,
                    euler_check_max_yield_raw: None,
                    estimated_gas_override: None,
                    priority_fee_override_wei: None,
                    flash_fee_bps_override: None,
                };
                self.evaluate_borrower(event, &snap, out);
            }
            RawBorrowerEval::Euler {
                market_id,
                borrower,
                max_repay_raw,
                max_yield_shares,
            } => {
                if max_repay_raw.is_zero() || max_yield_shares.is_zero() {
                    self.state.stats.borrower_snapshots_evaluated += 1;
                    self.state.stats.rejected_healthy += 1;
                    return;
                }
                let Some(market_cfg) = self
                    .lookup
                    .allowed_markets
                    .get(&(event.chain, LendingProtocol::EulerV2, market_id))
                    .cloned()
                else {
                    self.state.stats.borrower_snapshots_evaluated += 1;
                    self.state.stats.rejected_unlisted += 1;
                    return;
                };
                // M16: `maxYield` is in collateral-vault shares. Convert it to asset units exactly
                // once here; `evaluate_borrower` converts the planned seize back to shares once
                // for `minYieldShares` (the old code converted shares -> shares a second time).
                let shares_per_unit = self
                    .state
                    .euler_collat_shares_per_unit
                    .get(&(event.chain, market_id))
                    .copied();
                let yield_assets =
                    match (shares_per_unit, pow10_u256(market_cfg.collateral_decimals)) {
                        (Some(rate), Ok(unit)) => {
                            euler_convert_shares_to_assets_down(max_yield_shares, rate, unit).ok()
                        }
                        _ => None,
                    };
                let Some(yield_assets) = yield_assets else {
                    self.state.stats.borrower_snapshots_evaluated += 1;
                    self.state.stats.rejected_missing_route_or_state += 1;
                    warn!(
                        strategy = self.id(),
                        chain = %event.chain,
                        market_id = %market_id,
                        borrower = %borrower,
                        "Euler v2 liquidation skipped: missing collateralVault convertToShares rate to convert maxYield shares"
                    );
                    return;
                };
                let snap = BorrowerPositionSnapshot {
                    protocol: LendingProtocol::EulerV2,
                    market_id,
                    listed: market_cfg.listed,
                    borrower,
                    collateral_token: market_cfg.collateral_token,
                    debt_token: market_cfg.debt_token,
                    collateral_raw: yield_assets,
                    debt_raw: max_repay_raw,
                    morpho_oracle_price_e36: None,
                    morpho_borrow_shares: None,
                    morpho_total_borrow_assets: None,
                    morpho_total_borrow_shares: None,
                    lltv_wad: None,
                    // On-chain `checkLiquidation` returned non-zero `(maxRepay, maxYield)`, confirming HF < 1.
                    health_factor_wad: Some(U256::from(900_000_000_000_000_000u128)),
                    liq_bonus_bps: None,
                    hyperlend_protocol_fee_bps: None,
                    max_discount_bps: self
                        .state
                        .euler_max_discounts
                        .get(&(event.chain, market_id))
                        .copied()
                        .or(market_cfg.euler_max_discount_bps),
                    euler_collateral_shares_per_unit: shares_per_unit,
                    euler_check_max_repay_raw: Some(max_repay_raw),
                    euler_check_max_yield_raw: Some(yield_assets),
                    estimated_gas_override: None,
                    priority_fee_override_wei: None,
                    flash_fee_bps_override: None,
                };
                self.evaluate_borrower(event, &snap, out);
            }
        }
    }
}

// ============================================================================
// Single-RTT Multicall3 Read-Spec Builder & Read-Only Live Snapshot Poller
// ============================================================================

/// Tag encoding for correlating `Multicall3` calls between `state_read_specs`,
/// `fetch_live_snapshot_events`, and `IsolatedLiquidatorStrategy::on_event`.
#[derive(Debug, Clone)]
enum PollCallMeta {
    UniV3Slot0 {
        tag: u32,
        pool: Address,
        fee_ppm: u32,
    },
    AlgebraGlobalState {
        tag: u32,
        pool: Address,
        fee_ppm: u32,
    },
    PoolLiquidity {
        tag: u32,
        pool: Address,
    },
    UniV2Reserves {
        tag: u32,
        pool: Address,
    },
    HyperLendOraclePrice {
        tag: u32,
        oracle: Address,
        asset: Address,
    },
    MorphoMarket {
        tag: u32,
        target: Address,
        market_id: B256,
    },
    MorphoOraclePrice {
        tag: u32,
        oracle: Address,
        market_id: B256,
    },
    MorphoBorrowerPosition {
        tag: u32,
        target: Address,
        market_id: B256,
        borrower: Address,
    },
    HyperLendUserAccountData {
        tag: u32,
        target: Address,
        market_id: B256,
        borrower: Address,
    },
    HyperLendUserReserve {
        tag: u32,
        target: Address,
        market_id: B256,
        borrower: Address,
        role: HyperLendReserveRole,
    },
    HyperLendReserveConfig {
        tag: u32,
        pool: Address,
        asset: Address,
    },
    EulerConvertToShares {
        tag: u32,
        vault: Address,
        market_id: B256,
    },
    EulerMaxDiscount {
        tag: u32,
        vault: Address,
        market_id: B256,
    },
    EulerTotalBorrows {
        tag: u32,
        vault: Address,
        market_id: B256,
    },
    EulerCheckLiquidation {
        tag: u32,
        vault: Address,
        market_id: B256,
        borrower: Address,
    },
}

impl PollCallMeta {
    #[inline]
    fn tag(&self) -> u32 {
        match self {
            Self::UniV3Slot0 { tag, .. }
            | Self::AlgebraGlobalState { tag, .. }
            | Self::PoolLiquidity { tag, .. }
            | Self::UniV2Reserves { tag, .. }
            | Self::HyperLendOraclePrice { tag, .. }
            | Self::MorphoMarket { tag, .. }
            | Self::MorphoOraclePrice { tag, .. }
            | Self::MorphoBorrowerPosition { tag, .. }
            | Self::HyperLendUserAccountData { tag, .. }
            | Self::HyperLendUserReserve { tag, .. }
            | Self::HyperLendReserveConfig { tag, .. }
            | Self::EulerConvertToShares { tag, .. }
            | Self::EulerMaxDiscount { tag, .. }
            | Self::EulerTotalBorrows { tag, .. }
            | Self::EulerCheckLiquidation { tag, .. } => *tag,
        }
    }

    #[inline]
    fn kind_name(&self) -> &'static str {
        match self {
            Self::UniV3Slot0 { .. } => "UniV3.slot0",
            Self::AlgebraGlobalState { .. } => "Algebra.globalState",
            Self::PoolLiquidity { .. } => "Pool.liquidity",
            Self::UniV2Reserves { .. } => "UniV2.getReserves",
            Self::HyperLendOraclePrice { .. } => "HyperLendOracle.getAssetPrice",
            Self::MorphoMarket { .. } => "MorphoBlue.market",
            Self::MorphoOraclePrice { .. } => "MorphoOracle.price",
            Self::MorphoBorrowerPosition { .. } => "MorphoBlue.position",
            Self::HyperLendUserAccountData { .. } => "HyperLendPool.getUserAccountData",
            Self::HyperLendUserReserve { .. } => "HyperLendDataProvider.getUserReserveData",
            Self::HyperLendReserveConfig { .. } => "HyperLendPool.getConfiguration",
            Self::EulerConvertToShares { .. } => "EulerVault.convertToShares",
            Self::EulerMaxDiscount { .. } => "EulerVault.maxLiquidationDiscount",
            Self::EulerTotalBorrows { .. } => "EulerVault.totalBorrows",
            Self::EulerCheckLiquidation { .. } => "EulerVault.checkLiquidation",
        }
    }
}

impl PollCallMeta {
    /// Per-borrower reads: a failure skips that borrower (counted) instead of the whole chain.
    #[inline]
    fn is_borrower_read(&self) -> bool {
        matches!(
            self,
            Self::MorphoBorrowerPosition { .. }
                | Self::HyperLendUserAccountData { .. }
                | Self::HyperLendUserReserve { .. }
                | Self::EulerCheckLiquidation { .. }
        )
    }
}

/// Which of a HyperLend market's two reserves a `getUserReserveData` read is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HyperLendReserveRole {
    Collateral,
    Debt,
}

type ReadSpecsByChain = BTreeMap<ChainId, Vec<MulticallReadSpec>>;
type PollMetaByChain = BTreeMap<ChainId, FastHashMap<u32, PollCallMeta>>;

fn build_read_specs_and_meta_by_chain(
    cfg: &IsolatedLiquidatorConfig,
) -> (ReadSpecsByChain, PollMetaByChain) {
    let mut specs_out: BTreeMap<ChainId, Vec<MulticallReadSpec>> = BTreeMap::new();
    let mut metas_out: BTreeMap<ChainId, FastHashMap<u32, PollCallMeta>> = BTreeMap::new();
    for c in &cfg.chains {
        let (specs, metas) = build_chain_multicall_plan(cfg, c.chain);
        let mut by_tag = FastHashMap::with_capacity_and_hasher(metas.len(), Default::default());
        for m in metas {
            by_tag.insert(m.tag(), m);
        }
        specs_out.insert(c.chain, specs);
        metas_out.insert(c.chain, by_tag);
    }
    (specs_out, metas_out)
}

fn build_chain_multicall_plan(
    cfg: &IsolatedLiquidatorConfig,
    chain: ChainId,
) -> (Vec<MulticallReadSpec>, Vec<PollCallMeta>) {
    let mut specs = Vec::new();
    let mut metas = Vec::new();
    let mut next_tag: u32 = 1;

    let Some(chain_cfg) = cfg.chains.iter().find(|c| c.chain == chain) else {
        return (specs, metas);
    };

    // 1. Unique unwind pools on this chain.
    let mut seen_pools: Vec<Address> = Vec::new();
    for route in cfg.unwind_routes.iter().filter(|r| r.chain == chain) {
        for hop in &route.hops {
            if seen_pools.contains(&hop.pool) {
                continue;
            }
            seen_pools.push(hop.pool);
            match hop.pool_kind {
                UnwindPoolKind::UniV3 => {
                    specs.push(MulticallReadSpec {
                        tag: next_tag,
                        target: hop.pool,
                        allow_failure: true,
                        calldata: Bytes::from(IUniswapV3Pool::slot0Call {}.abi_encode()),
                    });
                    metas.push(PollCallMeta::UniV3Slot0 {
                        tag: next_tag,
                        pool: hop.pool,
                        fee_ppm: hop.fee_ppm,
                    });
                    next_tag += 1;

                    specs.push(MulticallReadSpec {
                        tag: next_tag,
                        target: hop.pool,
                        allow_failure: true,
                        calldata: Bytes::from(IUniswapV3Pool::liquidityCall {}.abi_encode()),
                    });
                    metas.push(PollCallMeta::PoolLiquidity {
                        tag: next_tag,
                        pool: hop.pool,
                    });
                    next_tag += 1;
                }
                UnwindPoolKind::Algebra => {
                    specs.push(MulticallReadSpec {
                        tag: next_tag,
                        target: hop.pool,
                        allow_failure: true,
                        calldata: Bytes::from(
                            IAlgebraIntegralPool::globalStateCall {}.abi_encode(),
                        ),
                    });
                    metas.push(PollCallMeta::AlgebraGlobalState {
                        tag: next_tag,
                        pool: hop.pool,
                        fee_ppm: hop.fee_ppm,
                    });
                    next_tag += 1;

                    specs.push(MulticallReadSpec {
                        tag: next_tag,
                        target: hop.pool,
                        allow_failure: true,
                        calldata: Bytes::from(IAlgebraIntegralPool::liquidityCall {}.abi_encode()),
                    });
                    metas.push(PollCallMeta::PoolLiquidity {
                        tag: next_tag,
                        pool: hop.pool,
                    });
                    next_tag += 1;
                }
                UnwindPoolKind::UniV2 => {
                    specs.push(MulticallReadSpec {
                        tag: next_tag,
                        target: hop.pool,
                        allow_failure: true,
                        calldata: Bytes::from(IUniswapV2Pair::getReservesCall {}.abi_encode()),
                    });
                    metas.push(PollCallMeta::UniV2Reserves {
                        tag: next_tag,
                        pool: hop.pool,
                    });
                    next_tag += 1;
                }
            }
        }
    }

    // 2. HyperLend PriceOracle queries for all allowlisted market tokens on this chain.
    if let Some(oracle) = chain_cfg.hyperlend_oracle {
        let mut seen_tokens: Vec<Address> = Vec::new();
        for m in cfg
            .allowed_markets
            .iter()
            .filter(|m| m.chain == chain && m.listed)
        {
            for tok in [m.collateral_token, m.debt_token] {
                if !seen_tokens.contains(&tok) {
                    seen_tokens.push(tok);
                    specs.push(MulticallReadSpec {
                        tag: next_tag,
                        target: oracle,
                        allow_failure: true,
                        calldata: encode_hyperlend_oracle_price_call(tok),
                    });
                    metas.push(PollCallMeta::HyperLendOraclePrice {
                        tag: next_tag,
                        oracle,
                        asset: tok,
                    });
                    next_tag += 1;
                }
            }
        }
        if let Some(native_tok) = chain_cfg.native_price_oracle_token
            && !seen_tokens.contains(&native_tok)
        {
            specs.push(MulticallReadSpec {
                tag: next_tag,
                target: oracle,
                allow_failure: true,
                calldata: encode_hyperlend_oracle_price_call(native_tok),
            });
            metas.push(PollCallMeta::HyperLendOraclePrice {
                tag: next_tag,
                oracle,
                asset: native_tok,
            });
            next_tag += 1;
        }
    }

    // 2b. HyperLend `getConfiguration(collateral)` per allowlisted HyperLend collateral reserve,
    //     drift-checked against the declared bonus / protocol fee on every poll.
    if let Some(pool) = chain_cfg.hyperlend_pool {
        let mut seen_assets: Vec<Address> = Vec::new();
        for m in cfg
            .allowed_markets
            .iter()
            .filter(|m| m.chain == chain && m.listed && m.protocol == LendingProtocol::HyperLend)
        {
            if seen_assets.contains(&m.collateral_token) {
                continue;
            }
            seen_assets.push(m.collateral_token);
            specs.push(MulticallReadSpec {
                tag: next_tag,
                target: pool,
                allow_failure: true,
                calldata: encode_hyperlend_get_configuration_call(m.collateral_token),
            });
            metas.push(PollCallMeta::HyperLendReserveConfig {
                tag: next_tag,
                pool,
                asset: m.collateral_token,
            });
            next_tag += 1;
        }
    }

    // 3. Morpho market() + Morpho oracle price() reads for all allowlisted Morpho markets.
    if let Some(morpho) = chain_cfg.morpho_blue {
        for m in cfg
            .allowed_markets
            .iter()
            .filter(|m| m.chain == chain && m.listed && m.protocol == LendingProtocol::MorphoBlue)
        {
            specs.push(MulticallReadSpec {
                tag: next_tag,
                target: morpho,
                allow_failure: true,
                calldata: encode_morpho_market_call(m.market_id),
            });
            metas.push(PollCallMeta::MorphoMarket {
                tag: next_tag,
                target: morpho,
                market_id: m.market_id,
            });
            next_tag += 1;

            if let Some(oracle) = m.morpho_oracle {
                specs.push(MulticallReadSpec {
                    tag: next_tag,
                    target: oracle,
                    allow_failure: true,
                    calldata: encode_morpho_oracle_price_call(),
                });
                metas.push(PollCallMeta::MorphoOraclePrice {
                    tag: next_tag,
                    oracle,
                    market_id: m.market_id,
                });
                next_tag += 1;
            }
        }
    }

    // 4. Watched borrower reads (Morpho position / HyperLend getUserAccountData / Euler checkLiquidation).
    for wb in cfg.watched_borrowers.iter().filter(|b| b.chain == chain) {
        match wb.protocol {
            LendingProtocol::MorphoBlue => {
                if let Some(morpho) = chain_cfg.morpho_blue {
                    specs.push(MulticallReadSpec {
                        tag: next_tag,
                        target: morpho,
                        allow_failure: true,
                        calldata: encode_morpho_position_call(wb.market_id, wb.borrower),
                    });
                    metas.push(PollCallMeta::MorphoBorrowerPosition {
                        tag: next_tag,
                        target: morpho,
                        market_id: wb.market_id,
                        borrower: wb.borrower,
                    });
                    next_tag += 1;
                }
            }
            LendingProtocol::HyperLend => {
                let market = cfg.allowed_markets.iter().find(|m| {
                    m.chain == chain
                        && m.protocol == LendingProtocol::HyperLend
                        && m.market_id == wb.market_id
                });
                if let (Some(pool), Some(provider), Some(m)) = (
                    chain_cfg.hyperlend_pool,
                    chain_cfg.hyperlend_data_provider,
                    market,
                ) {
                    specs.push(MulticallReadSpec {
                        tag: next_tag,
                        target: pool,
                        allow_failure: true,
                        calldata: encode_hyperlend_user_account_data_call(wb.borrower),
                    });
                    metas.push(PollCallMeta::HyperLendUserAccountData {
                        tag: next_tag,
                        target: pool,
                        market_id: wb.market_id,
                        borrower: wb.borrower,
                    });
                    next_tag += 1;
                    for (role, asset) in [
                        (HyperLendReserveRole::Collateral, m.collateral_token),
                        (HyperLendReserveRole::Debt, m.debt_token),
                    ] {
                        specs.push(MulticallReadSpec {
                            tag: next_tag,
                            target: provider,
                            allow_failure: true,
                            calldata: encode_hyperlend_user_reserve_data_call(asset, wb.borrower),
                        });
                        metas.push(PollCallMeta::HyperLendUserReserve {
                            tag: next_tag,
                            target: provider,
                            market_id: wb.market_id,
                            borrower: wb.borrower,
                            role,
                        });
                        next_tag += 1;
                    }
                }
            }
            LendingProtocol::EulerV2 => {
                if let Some(m) = cfg.allowed_markets.iter().find(|m| {
                    m.chain == chain
                        && m.protocol == LendingProtocol::EulerV2
                        && m.market_id == wb.market_id
                }) && let (Some(liab), Some(collat)) =
                    (m.euler_liability_vault, m.euler_collateral_vault)
                {
                    specs.push(MulticallReadSpec {
                        tag: next_tag,
                        target: liab,
                        allow_failure: true,
                        calldata: encode_euler_check_liquidation_call(
                            chain_cfg.executor_contract,
                            wb.borrower,
                            collat,
                        ),
                    });
                    metas.push(PollCallMeta::EulerCheckLiquidation {
                        tag: next_tag,
                        vault: liab,
                        market_id: wb.market_id,
                        borrower: wb.borrower,
                    });
                    next_tag += 1;
                }
            }
        }
    }

    // 5. Euler vault `totalBorrows`, `maxLiquidationDiscount`, and collateral `convertToShares(10^dec)`.
    for m in cfg
        .allowed_markets
        .iter()
        .filter(|m| m.chain == chain && m.listed && m.protocol == LendingProtocol::EulerV2)
    {
        if let Some(liab) = m.euler_liability_vault {
            specs.push(MulticallReadSpec {
                tag: next_tag,
                target: liab,
                allow_failure: true,
                calldata: Bytes::from(IEulerVault::totalBorrowsCall {}.abi_encode()),
            });
            metas.push(PollCallMeta::EulerTotalBorrows {
                tag: next_tag,
                vault: liab,
                market_id: m.market_id,
            });
            next_tag += 1;

            specs.push(MulticallReadSpec {
                tag: next_tag,
                target: liab,
                allow_failure: true,
                calldata: encode_euler_max_liquidation_discount_call(),
            });
            metas.push(PollCallMeta::EulerMaxDiscount {
                tag: next_tag,
                vault: liab,
                market_id: m.market_id,
            });
            next_tag += 1;
        }
        if let Some(collat_vault) = m.euler_collateral_vault
            && let Ok(unit_scale) = pow10_u256(m.collateral_decimals)
        {
            specs.push(MulticallReadSpec {
                tag: next_tag,
                target: collat_vault,
                allow_failure: true,
                calldata: encode_euler_convert_to_shares_call(unit_scale),
            });
            metas.push(PollCallMeta::EulerConvertToShares {
                tag: next_tag,
                vault: collat_vault,
                market_id: m.market_id,
            });
            next_tag += 1;
        }
    }

    (specs, metas)
}

#[derive(Debug, Error)]
pub enum LiveSnapshotError {
    #[error("RPC error during live snapshot poll: {0}")]
    Rpc(#[from] RpcError),
    #[error("chain {0} is not configured in IsolatedLiquidatorConfig")]
    ChainNotConfigured(ChainId),
    #[error("Multicall3 returned {got} results for {expected} calls")]
    ResultCountMismatch { expected: usize, got: usize },
    #[error("Multicall3 call failed (tag={tag}, kind={kind}, target={target})")]
    CallFailed {
        tag: u32,
        kind: &'static str,
        target: Address,
    },
    #[error("Multicall3 ABI decode failed (tag={tag}, kind={kind}, target={target}): {reason}")]
    Decode {
        tag: u32,
        kind: &'static str,
        target: Address,
        reason: String,
    },
    #[error("incomplete pool state for {pool}: missing companion liquidity() result")]
    IncompletePoolState { pool: Address },
    #[error(
        "failed to fetch/decode eth_getBlockByNumber header for block {block_number}: {reason}"
    )]
    BlockHeaderDecode { block_number: u64, reason: String },
    #[error("HyperLend oracle has no positive price for debt token {token}")]
    MissingDebtPrice { token: Address },
    #[error("borrower discovery failed: {0}")]
    Discovery(String),
}

#[derive(Debug, Clone, Copy)]
struct BlockHeaderInfo {
    block_hash: B256,
    parent_hash: B256,
    timestamp_s: u64,
    gas_used: u64,
    gas_limit: u64,
    base_fee_wei: Wei,
    provider_id: u8,
}

fn shared_block_http_client() -> Result<&'static reqwest::Client, LiveSnapshotError> {
    static CLIENT: OnceLock<Result<reqwest::Client, String>> = OnceLock::new();
    let res = CLIENT.get_or_init(|| {
        reqwest::Client::builder()
            .tcp_nodelay(true)
            .connect_timeout(Duration::from_secs(3))
            .timeout(Duration::from_secs(3))
            .build()
            .map_err(format_reqwest_error)
    });
    match res {
        Ok(c) => Ok(c),
        Err(reason) => Err(LiveSnapshotError::BlockHeaderDecode {
            block_number: 0,
            reason: format!("failed to build HTTP client: {reason}"),
        }),
    }
}

fn parse_hex_u64_strict(s: &str) -> Result<u64, String> {
    let trimmed = s
        .strip_prefix("0x")
        .or_else(|| s.strip_prefix("0X"))
        .ok_or_else(|| format!("missing 0x prefix in '{s}'"))?;
    u64::from_str_radix(trimmed, 16).map_err(|e| format!("invalid hex u64 '{s}': {e}"))
}

fn parse_hex_u128_strict(s: &str) -> Result<u128, String> {
    let trimmed = s
        .strip_prefix("0x")
        .or_else(|| s.strip_prefix("0X"))
        .ok_or_else(|| format!("missing 0x prefix in '{s}'"))?;
    u128::from_str_radix(trimmed, 16).map_err(|e| format!("invalid hex u128 '{s}': {e}"))
}

fn parse_hex_b256_strict(s: &str) -> Result<B256, String> {
    s.parse::<B256>()
        .map_err(|e| format!("invalid hex B256 '{s}': {e}"))
}

/// Fetches the exact block header (`eth_getBlockByNumber(0x{block_number:x}, false)`) to obtain
/// real `baseFeePerGas`, block hash, parent hash, timestamp, and gas fields — zero hardcoded `1 gwei`!
async fn fetch_block_header_by_number(
    client: &HedgedRpcClient,
    block_number: u64,
) -> Result<BlockHeaderInfo, LiveSnapshotError> {
    let http = shared_block_http_client()?;
    let providers = client.providers();
    if providers.is_empty() {
        return Err(LiveSnapshotError::Rpc(RpcError::NoHealthyProviders(
            client.chain(),
        )));
    }

    let req_body = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "eth_getBlockByNumber",
        "params": [format!("0x{block_number:x}"), false]
    })
    .to_string();

    let mut last_err: Option<String> = None;
    let mut candidate_indices: Vec<usize> = (0..providers.len())
        .filter(|&idx| !client.is_provider_quarantined(idx))
        .collect();
    if candidate_indices.is_empty() {
        candidate_indices.extend(0..providers.len());
    }

    for idx in candidate_indices {
        let prov = &providers[idx];
        let resp = match http
            .post(&prov.url)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(req_body.clone())
            .send()
            .await
        {
            Ok(r) => r,
            Err(err) => {
                let sanitized = format_reqwest_error(err);
                warn!(
                    chain = %client.chain(),
                    provider = %prov.name,
                    endpoint = %redact_url(&prov.url),
                    error = %sanitized,
                    "eth_getBlockByNumber transport error"
                );
                last_err = Some(sanitized);
                continue;
            }
        };
        if !resp.status().is_success() {
            last_err = Some(format!(
                "HTTP {} from {}",
                resp.status().as_u16(),
                prov.name
            ));
            continue;
        }
        let text = match resp.text().await {
            Ok(t) => t,
            Err(err) => {
                last_err = Some(format_reqwest_error(err));
                continue;
            }
        };

        #[derive(Deserialize)]
        struct RpcBlockResp {
            id: Option<u64>,
            result: Option<RpcBlockHeader>,
            error: Option<RpcErrObj>,
        }
        #[derive(Deserialize)]
        struct RpcErrObj {
            code: i64,
            message: String,
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct RpcBlockHeader {
            number: String,
            hash: String,
            parent_hash: String,
            timestamp: String,
            gas_used: String,
            gas_limit: String,
            base_fee_per_gas: Option<String>,
        }

        let parsed: RpcBlockResp = match serde_json::from_str(&text) {
            Ok(p) => p,
            Err(e) => {
                last_err = Some(format!("invalid JSON from {}: {e}", prov.name));
                continue;
            }
        };
        if let Some(id) = parsed.id
            && id != 1
        {
            last_err = Some(format!("JSON-RPC id mismatch from {}: got {id}", prov.name));
            continue;
        }
        if let Some(err) = parsed.error {
            last_err = Some(format!(
                "JSON-RPC error {} from {}: {}",
                err.code, prov.name, err.message
            ));
            continue;
        }
        let Some(hdr) = parsed.result else {
            last_err = Some(format!(
                "block 0x{block_number:x} returned null from {}",
                prov.name
            ));
            continue;
        };

        let got_num = parse_hex_u64_strict(&hdr.number).map_err(|reason| {
            LiveSnapshotError::BlockHeaderDecode {
                block_number,
                reason,
            }
        })?;
        if got_num != block_number {
            return Err(LiveSnapshotError::BlockHeaderDecode {
                block_number,
                reason: format!("provider returned block {got_num}, expected {block_number}"),
            });
        }
        let base_fee_hex = hdr.base_fee_per_gas.as_deref().ok_or_else(|| {
            LiveSnapshotError::BlockHeaderDecode {
                block_number,
                reason: "missing EIP-1559 baseFeePerGas in eth_getBlockByNumber response".into(),
            }
        })?;
        let base_fee_wei = Wei(parse_hex_u128_strict(base_fee_hex).map_err(|reason| {
            LiveSnapshotError::BlockHeaderDecode {
                block_number,
                reason,
            }
        })?);
        let block_hash = parse_hex_b256_strict(&hdr.hash).map_err(|reason| {
            LiveSnapshotError::BlockHeaderDecode {
                block_number,
                reason,
            }
        })?;
        let parent_hash = parse_hex_b256_strict(&hdr.parent_hash).map_err(|reason| {
            LiveSnapshotError::BlockHeaderDecode {
                block_number,
                reason,
            }
        })?;
        let timestamp_s = parse_hex_u64_strict(&hdr.timestamp).map_err(|reason| {
            LiveSnapshotError::BlockHeaderDecode {
                block_number,
                reason,
            }
        })?;
        let gas_used = parse_hex_u64_strict(&hdr.gas_used).map_err(|reason| {
            LiveSnapshotError::BlockHeaderDecode {
                block_number,
                reason,
            }
        })?;
        let gas_limit = parse_hex_u64_strict(&hdr.gas_limit).map_err(|reason| {
            LiveSnapshotError::BlockHeaderDecode {
                block_number,
                reason,
            }
        })?;

        return Ok(BlockHeaderInfo {
            block_hash,
            parent_hash,
            timestamp_s,
            gas_used,
            gas_limit,
            base_fee_wei,
            provider_id: prov.id,
        });
    }

    Err(LiveSnapshotError::BlockHeaderDecode {
        block_number,
        reason: last_err.unwrap_or_else(|| "all RPC providers failed eth_getBlockByNumber".into()),
    })
}

/// Read-only live poller using [`HedgedRpcClient`] that fetches the latest HyperEVM/Monad block
/// number, then concurrently fetches the exact pinned block header (`eth_getBlockByNumber` for
/// real `baseFeePerGas`) and executes a block-pinned Multicall3 `aggregate3` read
/// (`BlockTag::Number(block_number)`) of all configured unwind pools, oracle prices, Morpho
/// markets/oracles, and watched borrowers.
///
/// Fails loudly on any failed pool / oracle / market / reserve-config read, corrupt ABI payload,
/// or missing `baseFeePerGas`. Per-borrower reads are forwarded as `RawCallResult` even when they
/// revert, so one bad borrower costs only that borrower (the strategy counts it).
pub async fn fetch_live_snapshot_events(
    client: &HedgedRpcClient,
    cfg: &IsolatedLiquidatorConfig,
    clock: &MonotonicClock,
) -> Result<Vec<DefiEvent>, LiveSnapshotError> {
    let chain = client.chain();
    let _chain_cfg = cfg
        .chains
        .iter()
        .find(|c| c.chain == chain)
        .ok_or(LiveSnapshotError::ChainNotConfigured(chain))?;

    let (block_number, _head_pid, _rtt_ns) = client.eth_block_number().await?;
    let head_mono_ns = clock.now_mono_ns();
    let head_wall_ns = clock.mono_to_wall_ns(head_mono_ns);

    let (specs, metas) = build_chain_multicall_plan(cfg, chain);
    let pinned_block = BlockTag::Number(block_number);

    let header_fut = fetch_block_header_by_number(client, block_number);
    let mc_fut = async {
        if specs.is_empty() {
            Ok::<Vec<(bool, Bytes)>, LiveSnapshotError>(Vec::new())
        } else {
            Ok(client
                .multicall3_aggregate3_at_block(&specs, pinned_block)
                .await?)
        }
    };
    let (header, raw_results) = tokio::try_join!(header_fut, mc_fut)?;

    if raw_results.len() != metas.len() {
        return Err(LiveSnapshotError::ResultCountMismatch {
            expected: metas.len(),
            got: raw_results.len(),
        });
    }

    let batch_mono_ns = clock.now_mono_ns();
    let batch_wall_ns = clock.mono_to_wall_ns(batch_mono_ns);

    // Pair pool price calls (slot0/globalState) with their companion liquidity() calls.
    let mut pool_price_part: HashMap<Address, (U256, i32, u32)> = HashMap::new();
    let mut pool_liq_part: HashMap<Address, u128> = HashMap::new();
    let mut updates: Vec<StateUpdate> = Vec::with_capacity(metas.len());

    for (meta, (success, ret_data)) in metas.into_iter().zip(raw_results) {
        let kind = meta.kind_name();
        match meta {
            PollCallMeta::UniV3Slot0 { tag, pool, fee_ppm } => {
                if !success {
                    return Err(LiveSnapshotError::CallFailed {
                        tag,
                        kind,
                        target: pool,
                    });
                }
                let s0 = IUniswapV3Pool::slot0Call::abi_decode_returns(&ret_data).map_err(|e| {
                    LiveSnapshotError::Decode {
                        tag,
                        kind,
                        target: pool,
                        reason: e.to_string(),
                    }
                })?;
                pool_price_part.insert(
                    pool,
                    (U256::from(s0.sqrtPriceX96), s0.tick.as_i32(), fee_ppm),
                );
            }
            PollCallMeta::AlgebraGlobalState { tag, pool, fee_ppm } => {
                if !success {
                    return Err(LiveSnapshotError::CallFailed {
                        tag,
                        kind,
                        target: pool,
                    });
                }
                let gs = IAlgebraIntegralPool::globalStateCall::abi_decode_returns(&ret_data)
                    .map_err(|e| LiveSnapshotError::Decode {
                        tag,
                        kind,
                        target: pool,
                        reason: e.to_string(),
                    })?;
                let live_fee = if gs.lastFee > 0 {
                    gs.lastFee as u32
                } else {
                    fee_ppm
                };
                pool_price_part.insert(pool, (U256::from(gs.price), gs.tick.as_i32(), live_fee));
            }
            PollCallMeta::PoolLiquidity { tag, pool } => {
                if !success {
                    return Err(LiveSnapshotError::CallFailed {
                        tag,
                        kind,
                        target: pool,
                    });
                }
                let liq =
                    IUniswapV3Pool::liquidityCall::abi_decode_returns(&ret_data).map_err(|e| {
                        LiveSnapshotError::Decode {
                            tag,
                            kind,
                            target: pool,
                            reason: e.to_string(),
                        }
                    })?;
                pool_liq_part.insert(pool, liq);
            }
            PollCallMeta::UniV2Reserves { tag, pool } => {
                if !success {
                    return Err(LiveSnapshotError::CallFailed {
                        tag,
                        kind,
                        target: pool,
                    });
                }
                let res = IUniswapV2Pair::getReservesCall::abi_decode_returns(&ret_data).map_err(
                    |e| LiveSnapshotError::Decode {
                        tag,
                        kind,
                        target: pool,
                        reason: e.to_string(),
                    },
                )?;
                updates.push(StateUpdate::UniV2Reserves {
                    pool,
                    reserve0: U256::from(res.reserve0),
                    reserve1: U256::from(res.reserve1),
                    block_timestamp_last: res.blockTimestampLast,
                });
            }
            PollCallMeta::HyperLendOraclePrice { tag, oracle, asset } => {
                if !success {
                    return Err(LiveSnapshotError::CallFailed {
                        tag,
                        kind,
                        target: oracle,
                    });
                }
                let px = IHyperLendOracle::getAssetPriceCall::abi_decode_returns(&ret_data)
                    .map_err(|e| LiveSnapshotError::Decode {
                        tag,
                        kind,
                        target: oracle,
                        reason: e.to_string(),
                    })?;
                let px_i64 = i64::try_from(px).map_err(|_| LiveSnapshotError::Decode {
                    tag,
                    kind,
                    target: oracle,
                    reason: format!("oracle price {px} overflows i64"),
                })?;
                if px_i64 <= 0 {
                    return Err(LiveSnapshotError::Decode {
                        tag,
                        kind,
                        target: oracle,
                        reason: format!("oracle price for {asset} must be > 0 (got {px_i64})"),
                    });
                }
                updates.push(StateUpdate::OraclePrice {
                    oracle,
                    asset,
                    price_e8: px_i64,
                    updated_at_s: header.timestamp_s,
                });
            }
            PollCallMeta::MorphoMarket { tag, target, .. } => {
                if !success {
                    return Err(LiveSnapshotError::CallFailed { tag, kind, target });
                }
                IMorphoBlue::marketCall::abi_decode_returns(&ret_data).map_err(|e| {
                    LiveSnapshotError::Decode {
                        tag,
                        kind,
                        target,
                        reason: e.to_string(),
                    }
                })?;
                updates.push(StateUpdate::RawCallResult {
                    tag,
                    target,
                    success: true,
                    return_data: ret_data,
                });
            }
            PollCallMeta::MorphoOraclePrice { tag, oracle, .. } => {
                if !success {
                    return Err(LiveSnapshotError::CallFailed {
                        tag,
                        kind,
                        target: oracle,
                    });
                }
                let px_e36 =
                    IMorphoOracle::priceCall::abi_decode_returns(&ret_data).map_err(|e| {
                        LiveSnapshotError::Decode {
                            tag,
                            kind,
                            target: oracle,
                            reason: e.to_string(),
                        }
                    })?;
                if px_e36.is_zero() {
                    return Err(LiveSnapshotError::Decode {
                        tag,
                        kind,
                        target: oracle,
                        reason: "Morpho oracle price() returned 0".into(),
                    });
                }
                updates.push(StateUpdate::RawCallResult {
                    tag,
                    target: oracle,
                    success: true,
                    return_data: ret_data,
                });
            }
            // M16: one watched borrower's revert or malformed return must not discard every
            // other borrower, pool and oracle read on this chain. Forward it verbatim; the
            // strategy decodes it, skips just that borrower and counts `failed_borrower_reads`.
            PollCallMeta::MorphoBorrowerPosition { tag, target, .. }
            | PollCallMeta::HyperLendUserAccountData { tag, target, .. }
            | PollCallMeta::HyperLendUserReserve { tag, target, .. }
            | PollCallMeta::EulerCheckLiquidation {
                tag, vault: target, ..
            } => {
                if !success {
                    warn!(
                        chain = %chain,
                        block = block_number,
                        tag,
                        kind,
                        target = %target,
                        "watched-borrower read reverted; that borrower is skipped this poll"
                    );
                }
                updates.push(StateUpdate::RawCallResult {
                    tag,
                    target,
                    success,
                    return_data: ret_data,
                });
            }
            PollCallMeta::HyperLendReserveConfig { tag, pool, .. } => {
                if !success {
                    return Err(LiveSnapshotError::CallFailed {
                        tag,
                        kind,
                        target: pool,
                    });
                }
                IHyperLendPool::getConfigurationCall::abi_decode_returns(&ret_data).map_err(
                    |e| LiveSnapshotError::Decode {
                        tag,
                        kind,
                        target: pool,
                        reason: e.to_string(),
                    },
                )?;
                updates.push(StateUpdate::RawCallResult {
                    tag,
                    target: pool,
                    success: true,
                    return_data: ret_data,
                });
            }
            PollCallMeta::EulerConvertToShares { tag, vault, .. } => {
                if !success {
                    return Err(LiveSnapshotError::CallFailed {
                        tag,
                        kind,
                        target: vault,
                    });
                }
                let rate = IEulerVault::convertToSharesCall::abi_decode_returns(&ret_data)
                    .map_err(|e| LiveSnapshotError::Decode {
                        tag,
                        kind,
                        target: vault,
                        reason: e.to_string(),
                    })?;
                if rate.is_zero() {
                    return Err(LiveSnapshotError::Decode {
                        tag,
                        kind,
                        target: vault,
                        reason: "Euler convertToShares returned 0".into(),
                    });
                }
                updates.push(StateUpdate::RawCallResult {
                    tag,
                    target: vault,
                    success: true,
                    return_data: ret_data,
                });
            }
            PollCallMeta::EulerMaxDiscount { tag, vault, .. } => {
                if !success {
                    return Err(LiveSnapshotError::CallFailed {
                        tag,
                        kind,
                        target: vault,
                    });
                }
                IEulerVault::maxLiquidationDiscountCall::abi_decode_returns(&ret_data).map_err(
                    |e| LiveSnapshotError::Decode {
                        tag,
                        kind,
                        target: vault,
                        reason: e.to_string(),
                    },
                )?;
                updates.push(StateUpdate::RawCallResult {
                    tag,
                    target: vault,
                    success: true,
                    return_data: ret_data,
                });
            }
            PollCallMeta::EulerTotalBorrows { tag, vault, .. } => {
                if !success {
                    return Err(LiveSnapshotError::CallFailed {
                        tag,
                        kind,
                        target: vault,
                    });
                }
                IEulerVault::totalBorrowsCall::abi_decode_returns(&ret_data).map_err(|e| {
                    LiveSnapshotError::Decode {
                        tag,
                        kind,
                        target: vault,
                        reason: e.to_string(),
                    }
                })?;
                updates.push(StateUpdate::RawCallResult {
                    tag,
                    target: vault,
                    success: true,
                    return_data: ret_data,
                });
            }
        }
    }

    for (pool, (sqrt_price_x96, tick, fee_ppm)) in pool_price_part {
        let Some(&liquidity) = pool_liq_part.get(&pool) else {
            return Err(LiveSnapshotError::IncompletePoolState { pool });
        };
        updates.push(StateUpdate::UniV3Slot0 {
            pool,
            sqrt_price_x96,
            tick,
            liquidity,
            fee_ppm,
        });
    }

    let head_event = DefiEvent {
        chain,
        block_number,
        block_hash: header.block_hash,
        block_timestamp_s: header.timestamp_s,
        base_fee_wei: header.base_fee_wei,
        timings: EventTimings::from_wire(head_mono_ns, head_wall_ns, header.provider_id),
        payload: DefiPayload::NewHead {
            parent_hash: header.parent_hash,
            gas_used: header.gas_used,
            gas_limit: header.gas_limit,
        },
    };

    let state_event = DefiEvent {
        chain,
        block_number,
        block_hash: header.block_hash,
        block_timestamp_s: header.timestamp_s,
        base_fee_wei: header.base_fee_wei,
        timings: EventTimings::from_wire(batch_mono_ns, batch_wall_ns, header.provider_id),
        payload: DefiPayload::StateBatch { updates },
    };

    Ok(vec![head_event, state_event])
}

// ============================================================================
// Live HyperEVM Borrower Discovery (Morpho Blue + HyperLend)
// ============================================================================
//
// Sources, merged and de-duplicated into one bounded candidate set:
// 1. Morpho's GraphQL API (`marketPositions` on chain 999, allowlisted markets, `healthFactor <=`
//    warm tier). It has full history, but Morpho marks it deprecated (fields removed 2027-01-31)
//    and its REST replacement cannot list a market's borrowers, so it is only a seed.
// 2. On-chain `Borrow` logs from Morpho Blue (`topic1` = allowlisted market id) and the HyperLend
//    pool (`topic1` = allowlisted debt reserve) over a recent window, chunked to the log RPC's
//    `eth_getLogs` block-range limit. Logs go to `log_rpc_urls`, not the trading RPCs: measured
//    2026-12-10, rpc.hyperliquid.xyz answered 148 of 150 sequential 1,000-block `eth_getLogs`
//    calls with `-32005 rate limited` (and then rate-limited the Multicall3 reads too), while
//    rpc.purroofgroup.com served 100,000-block chunks in ~1.3 s each.
//
// Every candidate is then re-read at ONE pinned block via Multicall3 and tiered by its exact
// integer health factor; API health factors are never trusted.

/// Default Morpho GraphQL endpoint (seed source; see the module note on its retirement).
pub const MORPHO_BLUE_GRAPHQL_URL: &str = "https://blue-api.morpho.org/graphql";
/// Hard cap on `BorrowerDiscoveryConfig::max_candidates` (bounded memory).
const MAX_DISCOVERY_CANDIDATES_HARD_CAP: usize = 50_000;
/// Attempts per `eth_getLogs` chunk / Morpho API page (first try + 2 retries with backoff).
const DISCOVERY_MAX_ATTEMPTS: u32 = 3;
/// Verification Multicall3 batches in flight at once (bounded load on the shared RPC).
const DISCOVERY_MULTICALL_CONCURRENCY: usize = 4;
const DISCOVERY_BACKOFF_BASE_MS: u64 = 250;
const DISCOVERY_BACKOFF_CAP_MS: u64 = 4_000;

/// Settings for [`discover_hyperevm_borrowers`]. The `$500` debt floor is the strategy's own
/// `min_debt_usd_e8` and the output cap is `max_watched_borrowers`, so they have one owner.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BorrowerDiscoveryConfig {
    /// Morpho GraphQL endpoint used to seed Morpho candidates; `null` disables it.
    #[serde(default = "default_morpho_api_url")]
    pub morpho_api_url: Option<String>,
    /// Maximum Morpho API positions fetched (paged by 500).
    #[serde(default = "default_morpho_api_max_positions")]
    pub morpho_api_max_positions: usize,
    /// RPC endpoints used only for `eth_getLogs`, tried in order (public URLs only; no secrets).
    #[serde(default = "default_log_rpc_urls")]
    pub log_rpc_urls: Vec<String>,
    /// Blocks of `Borrow` logs scanned back from head (HyperEVM produces ~1 block/s).
    #[serde(default = "default_log_lookback_blocks")]
    pub log_lookback_blocks: u64,
    /// Max blocks per `eth_getLogs` request (purroofgroup caps at 100,000; rpc.hyperliquid.xyz at 1,000).
    #[serde(default = "default_max_log_block_range")]
    pub max_log_block_range: u64,
    /// Concurrent `eth_getLogs` requests.
    #[serde(default = "default_max_concurrent_log_requests")]
    pub max_concurrent_log_requests: usize,
    /// Bound on de-duplicated candidates before on-chain verification.
    #[serde(default = "default_max_candidates")]
    pub max_candidates: usize,
    /// Reads per Multicall3 `aggregate3` during verification.
    #[serde(default = "default_multicall_batch_size")]
    pub multicall_batch_size: usize,
    /// Hot tier: health factor below this (WAD, default `1.15e18`).
    #[serde(default = "default_hot_health_factor_wad")]
    pub hot_health_factor_wad: U256,
    /// Warm tier: health factor below this (WAD, default `1.35e18`); healthier borrowers are dropped.
    #[serde(default = "default_warm_health_factor_wad")]
    pub warm_health_factor_wad: U256,
}

fn default_morpho_api_url() -> Option<String> {
    Some(MORPHO_BLUE_GRAPHQL_URL.to_string())
}
const fn default_morpho_api_max_positions() -> usize {
    2_000
}
fn default_log_rpc_urls() -> Vec<String> {
    vec!["https://rpc.purroofgroup.com".to_string()]
}
const fn default_log_lookback_blocks() -> u64 {
    400_000
}
const fn default_max_log_block_range() -> u64 {
    50_000
}
const fn default_max_concurrent_log_requests() -> usize {
    4
}
const fn default_max_candidates() -> usize {
    5_000
}
const fn default_multicall_batch_size() -> usize {
    100
}
fn default_hot_health_factor_wad() -> U256 {
    U256::from(1_150_000_000_000_000_000u128)
}
fn default_warm_health_factor_wad() -> U256 {
    U256::from(1_350_000_000_000_000_000u128)
}

impl Default for BorrowerDiscoveryConfig {
    fn default() -> Self {
        Self {
            morpho_api_url: default_morpho_api_url(),
            morpho_api_max_positions: default_morpho_api_max_positions(),
            log_rpc_urls: default_log_rpc_urls(),
            log_lookback_blocks: default_log_lookback_blocks(),
            max_log_block_range: default_max_log_block_range(),
            max_concurrent_log_requests: default_max_concurrent_log_requests(),
            max_candidates: default_max_candidates(),
            multicall_batch_size: default_multicall_batch_size(),
            hot_health_factor_wad: default_hot_health_factor_wad(),
            warm_health_factor_wad: default_warm_health_factor_wad(),
        }
    }
}

impl BorrowerDiscoveryConfig {
    fn validate(&self) -> Result<(), IsolatedLiquidatorConfigError> {
        let invalid = |msg: &str| {
            Err(IsolatedLiquidatorConfigError::Invalid(format!(
                "borrower_discovery: {msg}"
            )))
        };
        if self.max_log_block_range == 0 {
            return invalid("max_log_block_range must be > 0");
        }
        if self.max_concurrent_log_requests == 0 || self.max_concurrent_log_requests > 32 {
            return invalid("max_concurrent_log_requests must be in 1..=32");
        }
        if self.max_candidates == 0 || self.max_candidates > MAX_DISCOVERY_CANDIDATES_HARD_CAP {
            return invalid("max_candidates must be in 1..=50_000");
        }
        if self.multicall_batch_size == 0 || self.multicall_batch_size > 1_000 {
            return invalid("multicall_batch_size must be in 1..=1_000");
        }
        if self.hot_health_factor_wad.is_zero()
            || self.hot_health_factor_wad > self.warm_health_factor_wad
        {
            return invalid("need 0 < hot_health_factor_wad <= warm_health_factor_wad");
        }
        let is_http = |u: &str| u.starts_with("https://") || u.starts_with("http://");
        if let Some(url) = &self.morpho_api_url
            && !is_http(url)
        {
            return invalid("morpho_api_url must be an http(s) URL");
        }
        if self.log_rpc_urls.is_empty() || !self.log_rpc_urls.iter().all(|u| is_http(u)) {
            return invalid("log_rpc_urls must list at least one http(s) URL");
        }
        Ok(())
    }
}

/// Risk tier of a discovered borrower.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BorrowerTier {
    /// Health factor below `hot_health_factor_wad` (includes already-liquidatable HF < 1).
    Hot,
    /// Health factor below `warm_health_factor_wad`.
    Warm,
}

/// A borrower verified on-chain at the discovery block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiscoveredBorrower {
    pub watched: WatchedBorrowerConfig,
    pub health_factor_wad: U256,
    /// Debt in this market's debt token, valued with the HyperLend oracle (floored).
    pub debt_usd_e8: UsdE8,
    pub tier: BorrowerTier,
}

/// Result of [`discover_hyperevm_borrowers`]: verified borrowers riskiest-first plus every
/// count needed to tell a quiet market from a broken source.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BorrowerDiscoveryReport {
    /// Block every verification read was pinned to (read after the candidate scan).
    pub block_number: u64,
    /// Verified hot/warm borrowers sorted by health factor ascending, capped at `max_watched_borrowers`.
    pub borrowers: Vec<DiscoveredBorrower>,
    pub morpho_api_candidates: usize,
    /// Set when the Morpho API seed failed; discovery still used the on-chain logs.
    pub morpho_api_error: Option<String>,
    pub log_candidates: usize,
    pub log_blocks_scanned: u64,
    /// `eth_getLogs` ranges that failed every attempt (borrowers there may be missing).
    pub failed_log_ranges: Vec<(u64, u64)>,
    /// Candidates beyond `max_candidates` that were never verified.
    pub candidates_over_cap: usize,
    pub candidates_verified: usize,
    pub failed_borrower_reads: usize,
    pub below_min_debt: usize,
    pub at_or_above_warm_health_factor: usize,
    /// Verified hot/warm borrowers left out by `max_watched_borrowers`.
    pub dropped_by_watch_cap: usize,
}

impl BorrowerDiscoveryReport {
    /// `true` when both sources answered in full.
    pub fn is_complete(&self) -> bool {
        self.morpho_api_error.is_none() && self.failed_log_ranges.is_empty()
    }

    pub fn hot_count(&self) -> usize {
        self.borrowers
            .iter()
            .filter(|b| b.tier == BorrowerTier::Hot)
            .count()
    }

    pub fn warm_count(&self) -> usize {
        self.borrowers
            .iter()
            .filter(|b| b.tier == BorrowerTier::Warm)
            .count()
    }

    pub fn watched_borrowers(&self) -> Vec<WatchedBorrowerConfig> {
        self.borrowers.iter().map(|b| b.watched.clone()).collect()
    }
}

/// Outcome of [`IsolatedLiquidatorConfig::merge_watched_borrowers`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WatchedBorrowerMerge {
    pub added: usize,
    pub duplicates: usize,
    pub dropped_at_cap: usize,
}

impl IsolatedLiquidatorConfig {
    /// Appends `discovered` (expected riskiest-first) to `watched_borrowers`, skipping entries
    /// already present and stopping at `max_watched_borrowers`. Call it on a fresh copy of the
    /// YAML-loaded config for each refresh so stale discoveries never pin slots.
    pub fn merge_watched_borrowers(
        &mut self,
        discovered: &[WatchedBorrowerConfig],
    ) -> WatchedBorrowerMerge {
        let mut merge = WatchedBorrowerMerge::default();
        let key = |b: &WatchedBorrowerConfig| (b.chain, b.protocol, b.market_id, b.borrower);
        let mut seen: std::collections::HashSet<_> =
            self.watched_borrowers.iter().map(key).collect();
        for b in discovered {
            if !seen.insert(key(b)) {
                merge.duplicates += 1;
                continue;
            }
            if self.watched_borrowers.len() >= self.max_watched_borrowers {
                merge.dropped_at_cap += 1;
                continue;
            }
            self.watched_borrowers.push(b.clone());
            merge.added += 1;
        }
        merge
    }
}

type DiscoveryKey = (LendingProtocol, B256, Address);

/// Bounded, insertion-ordered candidate set.
struct CandidateSet {
    cap: usize,
    order: Vec<DiscoveryKey>,
    seen: std::collections::HashSet<DiscoveryKey>,
    over_cap: usize,
}

impl CandidateSet {
    fn new(cap: usize) -> Self {
        Self {
            cap,
            order: Vec::new(),
            seen: std::collections::HashSet::new(),
            over_cap: 0,
        }
    }

    /// Returns `true` when `key` was new and stored.
    fn insert(&mut self, key: DiscoveryKey) -> bool {
        if self.seen.contains(&key) {
            return false;
        }
        if self.order.len() >= self.cap {
            self.over_cap += 1;
            return false;
        }
        self.seen.insert(key);
        self.order.push(key);
        true
    }
}

fn shared_discovery_http_client() -> Result<&'static reqwest::Client, LiveSnapshotError> {
    static CLIENT: OnceLock<Result<reqwest::Client, String>> = OnceLock::new();
    let res = CLIENT.get_or_init(|| {
        reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(20))
            .user_agent("mm-defi-borrower-indexer")
            .build()
            .map_err(format_reqwest_error)
    });
    match res {
        Ok(c) => Ok(c),
        Err(reason) => Err(LiveSnapshotError::Discovery(format!(
            "failed to build discovery HTTP client: {reason}"
        ))),
    }
}

/// Exponential backoff with deterministic jitter derived from `seed` (spreads concurrent retries).
fn discovery_backoff(attempt: u32, seed: u64) -> Duration {
    let base = DISCOVERY_BACKOFF_BASE_MS.saturating_mul(1u64 << attempt.min(8));
    let capped = base.min(DISCOVERY_BACKOFF_CAP_MS);
    let jitter = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) % (capped / 2 + 1);
    Duration::from_millis(capped / 2 + jitter)
}

#[derive(Deserialize)]
struct JsonRpcEnvelope<T> {
    result: Option<T>,
    error: Option<JsonRpcErrorObject>,
}

#[derive(Deserialize)]
struct JsonRpcErrorObject {
    code: i64,
    message: String,
}

/// One JSON-RPC call tried against each URL in turn.
async fn discovery_json_rpc<T: serde::de::DeserializeOwned>(
    urls: &[String],
    method: &'static str,
    params: serde_json::Value,
) -> Result<T, String> {
    let http = shared_discovery_http_client().map_err(|e| e.to_string())?;
    let body = serde_json::json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
        .to_string();
    let mut last_err = format!("{method}: no RPC URLs configured");
    for url in urls {
        let name = redact_url(url);
        let resp = match http
            .post(url)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(body.clone())
            .send()
            .await
        {
            Ok(r) => r,
            Err(err) => {
                last_err = format!("{method} via {name}: {}", format_reqwest_error(err));
                continue;
            }
        };
        let status = resp.status();
        if !status.is_success() {
            last_err = format!("{method} via {name}: HTTP {}", status.as_u16());
            continue;
        }
        let parsed: JsonRpcEnvelope<T> = match resp.json().await {
            Ok(p) => p,
            Err(err) => {
                last_err = format!("{method} via {name}: {}", format_reqwest_error(err));
                continue;
            }
        };
        if let Some(e) = parsed.error {
            last_err = format!(
                "{method} via {name}: JSON-RPC error {}: {}",
                e.code, e.message
            );
            continue;
        }
        match parsed.result {
            Some(v) => return Ok(v),
            None => last_err = format!("{method} via {name}: missing result"),
        }
    }
    Err(last_err)
}

#[derive(Deserialize)]
struct RpcLogEntry {
    address: Address,
    topics: Vec<B256>,
    #[serde(default)]
    removed: bool,
}

/// Allowlisted markets the indexer looks for on this chain.
struct DiscoveryTargets {
    morpho: Option<Address>,
    hyperlend_pool: Option<Address>,
    morpho_markets: Vec<AllowedMarketConfig>,
    hyperlend_markets: Vec<AllowedMarketConfig>,
}

impl DiscoveryTargets {
    fn new(cfg: &IsolatedLiquidatorConfig, chain_cfg: &LiquidatorChainConfig) -> Self {
        let listed = |p: LendingProtocol| -> Vec<AllowedMarketConfig> {
            cfg.allowed_markets
                .iter()
                .filter(|m| m.chain == chain_cfg.chain && m.listed && m.protocol == p)
                .cloned()
                .collect()
        };
        Self {
            morpho: chain_cfg.morpho_blue,
            hyperlend_pool: chain_cfg.hyperlend_pool,
            morpho_markets: if chain_cfg.morpho_blue.is_some() {
                listed(LendingProtocol::MorphoBlue)
            } else {
                Vec::new()
            },
            hyperlend_markets: if chain_cfg.hyperlend_pool.is_some() {
                listed(LendingProtocol::HyperLend)
            } else {
                Vec::new()
            },
        }
    }

    /// `eth_getLogs` filter matching `Borrow` on both protocols for allowlisted markets only.
    fn log_filter(&self, from: u64, to: u64) -> Option<serde_json::Value> {
        let mut addresses: Vec<String> = Vec::new();
        let mut topic0: Vec<String> = Vec::new();
        let mut topic1: Vec<String> = Vec::new();
        if let Some(m) = self.morpho
            && !self.morpho_markets.is_empty()
        {
            addresses.push(format!("{m:#x}"));
            topic0.push(format!("{:#x}", IMorphoBlue::Borrow::SIGNATURE_HASH));
            topic1.extend(
                self.morpho_markets
                    .iter()
                    .map(|m| format!("{:#x}", m.market_id)),
            );
        }
        if let Some(p) = self.hyperlend_pool
            && !self.hyperlend_markets.is_empty()
        {
            addresses.push(format!("{p:#x}"));
            topic0.push(format!("{:#x}", IHyperLendPool::Borrow::SIGNATURE_HASH));
            let mut debt_tokens: Vec<Address> = self
                .hyperlend_markets
                .iter()
                .map(|m| m.debt_token)
                .collect();
            debt_tokens.sort();
            debt_tokens.dedup();
            topic1.extend(debt_tokens.iter().map(|t| format!("{:#x}", t.into_word())));
        }
        if addresses.is_empty() {
            return None;
        }
        Some(serde_json::json!({
            "fromBlock": format!("0x{from:x}"),
            "toBlock": format!("0x{to:x}"),
            "address": addresses,
            "topics": [topic0, topic1],
        }))
    }

    /// Maps one `Borrow` log to the allowlisted markets it can belong to.
    fn candidates_from_log(&self, log: &RpcLogEntry) -> Vec<DiscoveryKey> {
        if log.removed || log.topics.len() < 3 {
            return Vec::new();
        }
        let borrower = Address::from_word(log.topics[2]);
        if Some(log.address) == self.morpho && log.topics[0] == IMorphoBlue::Borrow::SIGNATURE_HASH
        {
            let market_id = log.topics[1];
            if self.morpho_markets.iter().any(|m| m.market_id == market_id) {
                return vec![(LendingProtocol::MorphoBlue, market_id, borrower)];
            }
        } else if Some(log.address) == self.hyperlend_pool
            && log.topics[0] == IHyperLendPool::Borrow::SIGNATURE_HASH
        {
            // A HyperLend account is cross-collateral: the debt reserve narrows it to every
            // allowlisted market with that debt token; verification keeps the ones it collateralises.
            let reserve = Address::from_word(log.topics[1]);
            return self
                .hyperlend_markets
                .iter()
                .filter(|m| m.debt_token == reserve)
                .map(|m| (LendingProtocol::HyperLend, m.market_id, borrower))
                .collect();
        }
        Vec::new()
    }
}

/// `true` for an `eth_getLogs` error saying the block range or the result set is too large
/// (e.g. "query exceeds max block range 1000", "query returned more than 10000 results",
/// "Log response size exceeded"). Retrying the same range cannot succeed; a smaller one can.
///
/// Rate limiting is excluded: it needs a backoff, not more requests. So are errors about the
/// blocks themselves ("pruned block range", "requested block range is not available",
/// "invalid block range", "out of range", "missing trie node", "historical state"): a smaller
/// range of the same blocks fails the same way, so splitting would only multiply requests.
fn is_log_range_limit_error(err: &str) -> bool {
    let e = err.to_ascii_lowercase();
    const NOT_A_SIZE_LIMIT: &[&str] = &[
        "rate limit",
        "too many requests",
        "http 429",
        "pruned",
        "not available",
        "invalid block range",
        "out of range",
        "missing trie",
        "history", // also "historical"
    ];
    const SIZE_LIMIT: &[&str] = &[
        "max block range",
        "block range",
        "blocks range", // QuickNode: "limited to a 10,000 blocks range"
        "exceeds",
        "more than",
        "too many results",
        "response size",
        "too large",
        "query returned more than",
    ];
    !NOT_A_SIZE_LIMIT.iter().any(|k| e.contains(k)) && SIZE_LIMIT.iter().any(|k| e.contains(k))
}

/// Most range splits one [`scan_borrow_logs`] call makes. A provider that keeps refusing on
/// size at every span costs at most `chunks + 2 * MAX_LOG_BISECTIONS` requests and leaves at
/// most `chunks + MAX_LOG_BISECTIONS` failed ranges, instead of splitting down to single blocks.
const MAX_LOG_BISECTIONS: usize = 256;
/// A range spanning fewer blocks than this is never split; a size refusal there marks it failed.
const MIN_LOG_SPLIT_SPAN: u64 = 64;

/// Why one `eth_getLogs` chunk produced no logs.
enum LogChunkError {
    /// The provider refused the range as too wide or too many results: split it.
    TooLarge,
    /// Every attempt failed for another reason.
    Failed,
}

/// Fetches the `Borrow` logs of `[lo, hi]` with bounded retries and backoff. A range or
/// result-limit refusal returns at once: `TooLarge` (the caller splits it) when the range spans
/// at least [`MIN_LOG_SPLIT_SPAN`] blocks, else `Failed`, since the same range cannot succeed.
async fn scan_log_chunk(
    chain: ChainId,
    targets: &DiscoveryTargets,
    dcfg: &BorrowerDiscoveryConfig,
    lo: u64,
    hi: u64,
) -> Result<Vec<DiscoveryKey>, LogChunkError> {
    let Some(filter) = targets.log_filter(lo, hi) else {
        return Ok(Vec::new());
    };
    let mut last_err = String::new();
    for attempt in 0..DISCOVERY_MAX_ATTEMPTS {
        match discovery_json_rpc::<Vec<RpcLogEntry>>(
            &dcfg.log_rpc_urls,
            "eth_getLogs",
            serde_json::json!([filter.clone()]),
        )
        .await
        {
            Ok(logs) => {
                return Ok(logs.iter().flat_map(|l| targets.candidates_from_log(l)).collect());
            }
            // Keep the provider's error text; only URL secrets are scrubbed.
            Err(err) => last_err = scrub_url_secrets(&err, ""),
        }
        if is_log_range_limit_error(&last_err) {
            if hi - lo + 1 >= MIN_LOG_SPLIT_SPAN {
                warn!(
                    chain = %chain,
                    from_block = lo,
                    to_block = hi,
                    error = %last_err,
                    "eth_getLogs range refused as too large; asking to split it in half"
                );
                return Err(LogChunkError::TooLarge);
            }
            warn!(
                chain = %chain,
                from_block = lo,
                to_block = hi,
                min_split_span = MIN_LOG_SPLIT_SPAN,
                error = %last_err,
                "eth_getLogs range refused as too large but is below the minimum split span; borrowers in this range may be missing"
            );
            return Err(LogChunkError::Failed);
        }
        if attempt + 1 < DISCOVERY_MAX_ATTEMPTS {
            let sleep = discovery_backoff(attempt, lo);
            warn!(
                chain = %chain,
                from_block = lo,
                to_block = hi,
                attempt = attempt + 1,
                sleep_ms = sleep.as_millis() as u64,
                error = %last_err,
                "eth_getLogs Borrow scan failed; retrying"
            );
            tokio::time::sleep(sleep).await;
        }
    }
    warn!(
        chain = %chain,
        from_block = lo,
        to_block = hi,
        error = %last_err,
        "eth_getLogs Borrow scan failed every attempt; borrowers in this range may be missing"
    );
    Err(LogChunkError::Failed)
}

/// Scans `[from, to]` in `max_log_block_range` chunks with at most
/// `max_concurrent_log_requests` in flight. A chunk the provider refuses as too large (a block
/// range or result-count limit) is split in half and rescanned rather than retried as is, at
/// most [`MAX_LOG_BISECTIONS`] times per scan; past that a refused range is marked failed.
/// Returns the candidates found (in block order) plus every range that failed, which together
/// tile `[from, to]`.
async fn scan_borrow_logs(
    chain: ChainId,
    targets: &DiscoveryTargets,
    dcfg: &BorrowerDiscoveryConfig,
    from: u64,
    to: u64,
) -> (Vec<DiscoveryKey>, Vec<(u64, u64)>) {
    use futures_util::StreamExt;
    use futures_util::stream::FuturesUnordered;

    let mut queue: VecDeque<(u64, u64)> = VecDeque::new();
    let mut start = from;
    while start <= to {
        let end = start.saturating_add(dcfg.max_log_block_range - 1).min(to);
        queue.push_back((start, end));
        if end == u64::MAX {
            break;
        }
        start = end + 1;
    }

    let mut in_flight = FuturesUnordered::new();
    let mut found: Vec<(u64, Vec<DiscoveryKey>)> = Vec::new();
    let mut failed = Vec::new();
    let mut bisections = 0usize;
    loop {
        while in_flight.len() < dcfg.max_concurrent_log_requests
            && let Some((lo, hi)) = queue.pop_front()
        {
            in_flight.push(async move { ((lo, hi), scan_log_chunk(chain, targets, dcfg, lo, hi).await) });
        }
        let Some(((lo, hi), result)) = in_flight.next().await else {
            break;
        };
        match result {
            Ok(keys) => found.push((lo, keys)),
            Err(LogChunkError::TooLarge) if bisections >= MAX_LOG_BISECTIONS => {
                warn!(
                    chain = %chain,
                    from_block = lo,
                    to_block = hi,
                    max_bisections = MAX_LOG_BISECTIONS,
                    "eth_getLogs split budget exhausted; range marked failed, borrowers in it may be missing"
                );
                failed.push((lo, hi));
            }
            Err(LogChunkError::TooLarge) => {
                // The range spans at least `MIN_LOG_SPLIT_SPAN` blocks, so both halves are
                // non-empty and strictly smaller.
                bisections += 1;
                let mid = lo + (hi - lo) / 2;
                queue.push_front((mid + 1, hi));
                queue.push_front((lo, mid));
            }
            Err(LogChunkError::Failed) => failed.push((lo, hi)),
        }
    }
    found.sort_by_key(|(lo, _)| *lo);
    failed.sort_unstable();
    (found.into_iter().flat_map(|(_, keys)| keys).collect(), failed)
}

#[derive(Deserialize)]
struct MorphoGraphqlResponse {
    data: Option<MorphoGraphqlData>,
    errors: Option<Vec<MorphoGraphqlErrorEntry>>,
}

#[derive(Deserialize)]
struct MorphoGraphqlErrorEntry {
    message: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct MorphoGraphqlData {
    market_positions: MorphoGraphqlPositions,
}

#[derive(Deserialize)]
struct MorphoGraphqlPositions {
    items: Vec<MorphoGraphqlPosition>,
}

#[derive(Deserialize)]
struct MorphoGraphqlPosition {
    user: MorphoGraphqlUser,
    market: MorphoGraphqlMarket,
}

#[derive(Deserialize)]
struct MorphoGraphqlUser {
    address: Address,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct MorphoGraphqlMarket {
    market_id: B256,
}

const MORPHO_POSITIONS_QUERY: &str = "query RiskyPositions($chainIds: [Int!], $marketIds: [String!], $hfMax: Float, $first: Int, $skip: Int) { marketPositions(first: $first, skip: $skip, orderBy: HealthFactor, orderDirection: Asc, where: { chainId_in: $chainIds, marketUniqueKey_in: $marketIds, borrowShares_gte: \"1\", healthFactor_lte: $hfMax }) { items { user { address } market { marketId } } } }";
const MORPHO_API_PAGE_SIZE: usize = 500;

/// Pages Morpho's `marketPositions` for allowlisted markets with health factor at or below the
/// warm tier. Only `(market, user)` pairs are taken; amounts are re-read on-chain.
async fn fetch_morpho_api_candidates(
    url: &str,
    chain: ChainId,
    markets: &[AllowedMarketConfig],
    dcfg: &BorrowerDiscoveryConfig,
) -> Result<Vec<DiscoveryKey>, String> {
    if markets.is_empty() {
        return Ok(Vec::new());
    }
    let http = shared_discovery_http_client().map_err(|e| e.to_string())?;
    let market_ids: Vec<String> = markets
        .iter()
        .map(|m| format!("{:#x}", m.market_id))
        .collect();
    // The API filter is a float; this only narrows the request, the on-chain integer HF decides.
    let hf_max = dcfg.warm_health_factor_wad.to::<u128>() as f64 / 1e18;
    let mut out = Vec::new();
    let mut skip = 0usize;
    while skip < dcfg.morpho_api_max_positions {
        let first = MORPHO_API_PAGE_SIZE.min(dcfg.morpho_api_max_positions - skip);
        let body = serde_json::json!({
            "query": MORPHO_POSITIONS_QUERY,
            "variables": {
                "chainIds": [chain.chain_id()],
                "marketIds": market_ids,
                "hfMax": hf_max,
                "first": first,
                "skip": skip,
            }
        });
        let mut page: Option<Vec<MorphoGraphqlPosition>> = None;
        let mut last_err = String::new();
        for attempt in 0..DISCOVERY_MAX_ATTEMPTS {
            let result = async {
                let resp = http
                    .post(url)
                    .json(&body)
                    .send()
                    .await
                    .map_err(format_reqwest_error)?;
                let status = resp.status();
                if !status.is_success() {
                    return Err(format!("HTTP {}", status.as_u16()));
                }
                let parsed: MorphoGraphqlResponse =
                    resp.json().await.map_err(format_reqwest_error)?;
                if let Some(errs) = parsed.errors
                    && !errs.is_empty()
                {
                    let msgs: Vec<String> = errs.into_iter().map(|e| e.message).collect();
                    return Err(format!("GraphQL errors: {}", msgs.join("; ")));
                }
                parsed
                    .data
                    .map(|d| d.market_positions.items)
                    .ok_or_else(|| "GraphQL response has no data".to_string())
            }
            .await;
            match result {
                Ok(items) => {
                    page = Some(items);
                    break;
                }
                Err(err) => last_err = err,
            }
            if attempt + 1 < DISCOVERY_MAX_ATTEMPTS {
                tokio::time::sleep(discovery_backoff(attempt, skip as u64)).await;
            }
        }
        let Some(items) = page else {
            return Err(format!("Morpho API page skip={skip}: {last_err}"));
        };
        let n = items.len();
        out.extend(items.into_iter().map(|p| {
            (
                LendingProtocol::MorphoBlue,
                p.market.market_id,
                p.user.address,
            )
        }));
        if n < first {
            break;
        }
        skip += n;
    }
    Ok(out)
}

/// What one verification read is for.
#[derive(Debug, Clone, Copy)]
enum DiscoveryRead {
    MorphoMarket {
        market_id: B256,
    },
    MorphoOracle {
        market_id: B256,
    },
    HyperLendPrice {
        token: Address,
    },
    MorphoPosition {
        idx: usize,
    },
    HyperLendAccount {
        idx: usize,
    },
    HyperLendReserve {
        idx: usize,
        role: HyperLendReserveRole,
    },
}

/// Runs `specs` as Multicall3 batches pinned to `block`, at most
/// [`DISCOVERY_MULTICALL_CONCURRENCY`] in flight, returning results in input order.
async fn multicall_in_batches(
    client: &HedgedRpcClient,
    specs: &[MulticallReadSpec],
    block: u64,
    batch: usize,
) -> Result<Vec<(bool, Bytes)>, LiveSnapshotError> {
    use futures_util::{StreamExt, TryStreamExt};

    let mut batches: Vec<(usize, Vec<(bool, Bytes)>)> =
        futures_util::stream::iter(specs.chunks(batch).enumerate())
            .map(|(n, chunk)| async move {
                let mut attempt = 0u32;
                let res = loop {
                    match client
                        .multicall3_aggregate3_at_block(chunk, BlockTag::Number(block))
                        .await
                    {
                        Ok(r) => break r,
                        Err(err) if attempt + 1 < DISCOVERY_MAX_ATTEMPTS => {
                            let sleep = discovery_backoff(attempt, n as u64);
                            warn!(
                                chain = %client.chain(),
                                block,
                                batch = n,
                                calls = chunk.len(),
                                attempt = attempt + 1,
                                sleep_ms = sleep.as_millis() as u64,
                                error = %err,
                                "borrower discovery Multicall3 batch failed; retrying"
                            );
                            tokio::time::sleep(sleep).await;
                            attempt += 1;
                        }
                        Err(err) => return Err(LiveSnapshotError::from(err)),
                    }
                };
                if res.len() != chunk.len() {
                    return Err(LiveSnapshotError::ResultCountMismatch {
                        expected: chunk.len(),
                        got: res.len(),
                    });
                }
                Ok((n, res))
            })
            .buffer_unordered(DISCOVERY_MULTICALL_CONCURRENCY)
            .try_collect()
            .await?;
    batches.sort_unstable_by_key(|(n, _)| *n);
    Ok(batches.into_iter().flat_map(|(_, res)| res).collect())
}

/// Discovers risky Morpho Blue and HyperLend borrowers on HyperEVM for the config's allowlisted
/// markets and returns them verified at one pinned block, riskiest first.
///
/// Fails loudly (`Err`) when shared state cannot be read (head block, Morpho market / oracle, debt
/// token prices). A failed Morpho API seed or `eth_getLogs` chunk does not abort discovery; it is
/// logged and recorded in the report (`is_complete() == false`) so the caller can retry.
pub async fn discover_hyperevm_borrowers(
    client: &HedgedRpcClient,
    cfg: &IsolatedLiquidatorConfig,
) -> Result<BorrowerDiscoveryReport, LiveSnapshotError> {
    let chain = client.chain();
    if chain != ChainId::HyperEvm {
        return Err(LiveSnapshotError::Discovery(format!(
            "discover_hyperevm_borrowers needs a HyperEVM client, got {chain}"
        )));
    }
    let chain_cfg = cfg
        .chains
        .iter()
        .find(|c| c.chain == chain)
        .ok_or(LiveSnapshotError::ChainNotConfigured(chain))?;
    let dcfg = &cfg.borrower_discovery;
    let targets = DiscoveryTargets::new(cfg, chain_cfg);
    let mut report = BorrowerDiscoveryReport::default();

    let (head, _, _) = client.eth_block_number().await?;

    // --- Candidate sources (independent, run concurrently) ---
    let api_fut = async {
        match &dcfg.morpho_api_url {
            Some(url) => {
                Some(fetch_morpho_api_candidates(url, chain, &targets.morpho_markets, dcfg).await)
            }
            None => None,
        }
    };
    let from = head.saturating_sub(dcfg.log_lookback_blocks.saturating_sub(1));
    let logs_fut = scan_borrow_logs(chain, &targets, dcfg, from, head);
    let (api_res, (log_keys, failed_ranges)) = tokio::join!(api_fut, logs_fut);
    report.log_blocks_scanned = head - from + 1;
    report.failed_log_ranges = failed_ranges;

    let mut candidates = CandidateSet::new(dcfg.max_candidates);
    match api_res {
        Some(Ok(keys)) => {
            for k in keys {
                // The API filter is the allowlist, but never trust it blindly.
                if targets.morpho_markets.iter().any(|m| m.market_id == k.1) && candidates.insert(k)
                {
                    report.morpho_api_candidates += 1;
                }
            }
        }
        Some(Err(err)) => {
            warn!(chain = %chain, error = %err, "Morpho API borrower seed failed; continuing with on-chain Borrow logs only");
            report.morpho_api_error = Some(err);
        }
        None => {}
    }
    for k in log_keys {
        if candidates.insert(k) {
            report.log_candidates += 1;
        }
    }
    report.candidates_over_cap = candidates.over_cap;
    let keys = candidates.order;

    // --- Verification reads, pinned to one block read after the slow candidate scan ---
    let mut specs: Vec<MulticallReadSpec> = Vec::new();
    let mut reads: Vec<DiscoveryRead> = Vec::new();
    let mut push = |target: Address, calldata: Bytes, read: DiscoveryRead| {
        specs.push(MulticallReadSpec {
            tag: specs.len() as u32,
            target,
            allow_failure: true,
            calldata,
        });
        reads.push(read);
    };
    if let Some(morpho) = targets.morpho {
        for m in &targets.morpho_markets {
            push(
                morpho,
                encode_morpho_market_call(m.market_id),
                DiscoveryRead::MorphoMarket {
                    market_id: m.market_id,
                },
            );
            if let Some(oracle) = m.morpho_oracle {
                push(
                    oracle,
                    encode_morpho_oracle_price_call(),
                    DiscoveryRead::MorphoOracle {
                        market_id: m.market_id,
                    },
                );
            }
        }
    }
    let mut debt_tokens: Vec<Address> = targets
        .morpho_markets
        .iter()
        .chain(targets.hyperlend_markets.iter())
        .map(|m| m.debt_token)
        .collect();
    debt_tokens.sort();
    debt_tokens.dedup();
    if !debt_tokens.is_empty() {
        let oracle = chain_cfg.hyperlend_oracle.ok_or_else(|| {
            LiveSnapshotError::Discovery(
                "borrower discovery values debt with the HyperLend oracle; set hyperlend_oracle"
                    .into(),
            )
        })?;
        for t in &debt_tokens {
            push(
                oracle,
                encode_hyperlend_oracle_price_call(*t),
                DiscoveryRead::HyperLendPrice { token: *t },
            );
        }
    }
    for (idx, (protocol, market_id, borrower)) in keys.iter().enumerate() {
        match protocol {
            LendingProtocol::MorphoBlue => {
                if let Some(morpho) = targets.morpho {
                    push(
                        morpho,
                        encode_morpho_position_call(*market_id, *borrower),
                        DiscoveryRead::MorphoPosition { idx },
                    );
                }
            }
            LendingProtocol::HyperLend => {
                let market = targets
                    .hyperlend_markets
                    .iter()
                    .find(|m| m.market_id == *market_id);
                if let (Some(pool), Some(provider), Some(m)) = (
                    targets.hyperlend_pool,
                    chain_cfg.hyperlend_data_provider,
                    market,
                ) {
                    push(
                        pool,
                        encode_hyperlend_user_account_data_call(*borrower),
                        DiscoveryRead::HyperLendAccount { idx },
                    );
                    push(
                        provider,
                        encode_hyperlend_user_reserve_data_call(m.collateral_token, *borrower),
                        DiscoveryRead::HyperLendReserve {
                            idx,
                            role: HyperLendReserveRole::Collateral,
                        },
                    );
                    push(
                        provider,
                        encode_hyperlend_user_reserve_data_call(m.debt_token, *borrower),
                        DiscoveryRead::HyperLendReserve {
                            idx,
                            role: HyperLendReserveRole::Debt,
                        },
                    );
                }
            }
            LendingProtocol::EulerV2 => {}
        }
    }
    // The scan above can take a minute; a pruning RPC may no longer serve state at `head`.
    let (verify_block, _, _) = client.eth_block_number().await?;
    report.block_number = verify_block;
    let results =
        multicall_in_batches(client, &specs, verify_block, dcfg.multicall_batch_size).await?;

    // --- Decode: shared reads fail loudly, per-borrower reads skip that borrower ---
    let mut market_totals: HashMap<B256, (U256, U256)> = HashMap::new();
    let mut oracle_prices: HashMap<B256, U256> = HashMap::new();
    let mut debt_prices: HashMap<Address, i64> = HashMap::new();
    let mut morpho_positions: HashMap<usize, (U256, U256)> = HashMap::new();
    let mut hl_reads: HashMap<usize, HyperLendBorrowerReads> = HashMap::new();
    let mut failed_borrowers: std::collections::HashSet<usize> = std::collections::HashSet::new();
    for (i, (read, (ok, data))) in reads.iter().zip(results.iter()).enumerate() {
        let spec = &specs[i];
        let shared_err = |kind: &'static str, reason: String| LiveSnapshotError::Decode {
            tag: spec.tag,
            kind,
            target: spec.target,
            reason,
        };
        match *read {
            DiscoveryRead::MorphoMarket { market_id } => {
                if !ok {
                    return Err(LiveSnapshotError::CallFailed {
                        tag: spec.tag,
                        kind: "MorphoBlue.market",
                        target: spec.target,
                    });
                }
                let m = IMorphoBlue::marketCall::abi_decode_returns(data)
                    .map_err(|e| shared_err("MorphoBlue.market", e.to_string()))?;
                market_totals.insert(
                    market_id,
                    (
                        U256::from(m.totalBorrowAssets),
                        U256::from(m.totalBorrowShares),
                    ),
                );
            }
            DiscoveryRead::MorphoOracle { market_id } => {
                if !ok {
                    return Err(LiveSnapshotError::CallFailed {
                        tag: spec.tag,
                        kind: "MorphoOracle.price",
                        target: spec.target,
                    });
                }
                let px = IMorphoOracle::priceCall::abi_decode_returns(data)
                    .map_err(|e| shared_err("MorphoOracle.price", e.to_string()))?;
                if px.is_zero() {
                    return Err(shared_err(
                        "MorphoOracle.price",
                        "price() returned 0".into(),
                    ));
                }
                oracle_prices.insert(market_id, px);
            }
            DiscoveryRead::HyperLendPrice { token } => {
                if !ok {
                    return Err(LiveSnapshotError::CallFailed {
                        tag: spec.tag,
                        kind: "HyperLendOracle.getAssetPrice",
                        target: spec.target,
                    });
                }
                let px = IHyperLendOracle::getAssetPriceCall::abi_decode_returns(data)
                    .map_err(|e| shared_err("HyperLendOracle.getAssetPrice", e.to_string()))?;
                match i64::try_from(px) {
                    Ok(p) if p > 0 => {
                        debt_prices.insert(token, p);
                    }
                    _ => {
                        return Err(LiveSnapshotError::MissingDebtPrice { token });
                    }
                }
            }
            DiscoveryRead::MorphoPosition { idx } => {
                match (ok, IMorphoBlue::positionCall::abi_decode_returns(data)) {
                    (true, Ok(p)) => {
                        morpho_positions
                            .insert(idx, (U256::from(p.borrowShares), U256::from(p.collateral)));
                    }
                    _ => {
                        failed_borrowers.insert(idx);
                    }
                }
            }
            DiscoveryRead::HyperLendAccount { idx } => {
                match (
                    ok,
                    IHyperLendPool::getUserAccountDataCall::abi_decode_returns(data),
                ) {
                    (true, Ok(a)) => {
                        hl_reads.entry(idx).or_default().health_factor_wad = Some(a.healthFactor)
                    }
                    _ => {
                        failed_borrowers.insert(idx);
                    }
                }
            }
            DiscoveryRead::HyperLendReserve { idx, role } => {
                match (
                    ok,
                    IHyperLendDataProvider::getUserReserveDataCall::abi_decode_returns(data),
                ) {
                    (true, Ok(r)) => {
                        let e = hl_reads.entry(idx).or_default();
                        match role {
                            HyperLendReserveRole::Collateral => {
                                e.collateral =
                                    Some((r.currentATokenBalance, r.usageAsCollateralEnabled));
                            }
                            HyperLendReserveRole::Debt => {
                                e.debt_raw = r.currentVariableDebt.checked_add(r.currentStableDebt);
                            }
                        }
                    }
                    _ => {
                        failed_borrowers.insert(idx);
                    }
                }
            }
        }
    }
    report.failed_borrower_reads = failed_borrowers.len();

    // --- Health factor, debt floor and tiering ---
    let mut verified: Vec<DiscoveredBorrower> = Vec::new();
    for (idx, &(protocol, market_id, borrower)) in keys.iter().enumerate() {
        if failed_borrowers.contains(&idx) {
            continue;
        }
        let market = match protocol {
            LendingProtocol::MorphoBlue => targets
                .morpho_markets
                .iter()
                .find(|m| m.market_id == market_id),
            LendingProtocol::HyperLend => targets
                .hyperlend_markets
                .iter()
                .find(|m| m.market_id == market_id),
            LendingProtocol::EulerV2 => None,
        };
        let Some(market) = market else { continue };
        let Some(&debt_px) = debt_prices.get(&market.debt_token) else {
            return Err(LiveSnapshotError::MissingDebtPrice {
                token: market.debt_token,
            });
        };
        let measured: Option<(U256, U256)> = match protocol {
            LendingProtocol::MorphoBlue => {
                let (Some(&(shares, collateral)), Some(&(tba, tbs)), Some(&px), Some(lltv)) = (
                    morpho_positions.get(&idx),
                    market_totals.get(&market_id),
                    oracle_prices.get(&market_id),
                    market.morpho_lltv_wad,
                ) else {
                    continue;
                };
                if shares.is_zero() {
                    None
                } else {
                    morpho_borrow_shares_to_assets_up(shares, tba, tbs)
                        .ok()
                        .and_then(|debt| {
                            morpho_health_factor_wad(collateral, debt, px, lltv)
                                .ok()
                                .map(|hf| (hf, debt))
                        })
                }
            }
            LendingProtocol::HyperLend => {
                let Some(r) = hl_reads.get(&idx) else {
                    continue;
                };
                match (r.health_factor_wad, r.collateral, r.debt_raw) {
                    (Some(hf), Some((collateral, true)), Some(debt))
                        if !collateral.is_zero() && !debt.is_zero() =>
                    {
                        Some((hf, debt))
                    }
                    _ => None,
                }
            }
            LendingProtocol::EulerV2 => None,
        };
        report.candidates_verified += 1;
        let Some((health_factor_wad, debt_raw)) = measured else {
            continue; // no debt, or no seizable collateral in this market's reserve
        };
        let Ok(debt_usd_e8) = RawAmount(debt_raw).to_usd_e8_floor(market.debt_decimals, debt_px)
        else {
            continue;
        };
        if debt_usd_e8.0 < cfg.min_debt_usd_e8 {
            report.below_min_debt += 1;
            continue;
        }
        if health_factor_wad >= dcfg.warm_health_factor_wad {
            report.at_or_above_warm_health_factor += 1;
            continue;
        }
        let tier = if health_factor_wad < dcfg.hot_health_factor_wad {
            BorrowerTier::Hot
        } else {
            BorrowerTier::Warm
        };
        verified.push(DiscoveredBorrower {
            watched: WatchedBorrowerConfig {
                chain,
                protocol,
                market_id,
                borrower,
            },
            health_factor_wad,
            debt_usd_e8,
            tier,
        });
    }
    verified.sort_by(|a, b| {
        a.health_factor_wad
            .cmp(&b.health_factor_wad)
            .then(b.debt_usd_e8.0.cmp(&a.debt_usd_e8.0))
    });
    if verified.len() > cfg.max_watched_borrowers {
        report.dropped_by_watch_cap = verified.len() - cfg.max_watched_borrowers;
        verified.truncate(cfg.max_watched_borrowers);
    }
    report.borrowers = verified;
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::is_log_range_limit_error;

    /// Only a refusal on range or result size may be split into smaller requests. Errors about
    /// the blocks themselves, rate limits and transport failures fail the same way on any span.
    #[test]
    fn only_range_or_result_size_refusals_ask_for_a_split() {
        for size_refusal in [
            "query exceeds max block range 1000",
            "query returned more than 10000 results",
            "Log response size exceeded. You can make eth_getLogs requests with up to a 2K block range",
            "block range is too wide",
            "eth_getLogs and eth_newFilter are limited to a 10,000 blocks range",
            "response too large",
        ] {
            assert!(is_log_range_limit_error(size_refusal), "{size_refusal}");
        }
        for other in [
            "pruned block range",
            "requested block range is not available",
            "invalid block range params",
            "block number out of range",
            "missing trie node 0xabc",
            "historical state not available",
            "-32005 rate limited",
            "HTTP 429 Too Many Requests",
            "HTTP 500",
            "error sending request: connection reset by peer",
        ] {
            assert!(!is_log_range_limit_error(other), "{other}");
        }
    }
}
