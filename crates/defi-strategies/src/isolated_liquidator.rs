//! Strategy 1 (`isolated_liquidator`): Modular Lending Atomic Flash-Loan Liquidator
//! targeting:
//! - HyperEVM (`999`): Morpho Blue (`0 bps` flashLoan) + HyperLend Aave-v3 (`4 bps` flashLoanSimple)
//! - Monad (`143`): Morpho Blue + Euler v2 Reverse Dutch Auction (`EVC.batch`)
//!
//! Hard invariants enforced synchronously on every event (zero `f64`, zero wall/monotonic syscalls):
//! 1. Strict `listed: true` market allowlist (rejects unlisted spam / exploded-IRM markets).
//! 2. Bad-debt rejection (`unwind_out_raw < debt_to_repay + flash_fee + min_profit_raw` or insolvent collateral).
//! 3. Dust floor (`debt_notional_usd_e8 >= $500` by default; eliminates `71%–102%` dust gas overpay).
//! 4. HyperEVM small-block gas cap (`gas_limit <= 1_800_000`, fitting 1s `2M`-gas small blocks).
//! 5. Dynamic gas-to-net-profit cap (`estimated_gas_cost_usd_e8 <= expected_net_profit_usd_e8 * 15 / 100`).
//! 6. Ready-to-sign `DefiIntent::EvmTx` carrying ABI-encoded `IFlashLiquidator` calldata,
//!    strict `min_out_guard`, verified token metadata, and target block expiry.

use std::collections::{BTreeMap, HashMap};
use std::hash::{BuildHasherDefault, Hasher};

use alloy_primitives::{Address, B256, Bytes, U256, address, b256};
use alloy_sol_types::SolCall;
use mm_core::{EventTimings, MonotonicClock};
use mm_defi_core::{
    BroadcastMode, ChainId, DefiEvent, DefiIntent, DefiPayload, DefiStrategy, DefiTxIntent,
    MulticallReadSpec, RawAmount, StateUpdate, TokenMeta, TxOutcome, UsdE8, Wei,
};
use mm_defi_evm::protocols::lending::{
    EulerLiqParams, HYPEREVM_HYPERLEND_POOL, HYPEREVM_HYPERLEND_PRICE_ORACLE, HYPEREVM_MORPHO_BLUE,
    HYPEREVM_POOL_KHYPE_WHYPE, HYPEREVM_POOL_USDC_USDT0, HYPEREVM_POOL_WHYPE_USDC,
    HYPEREVM_SMALL_BLOCK_GAS_CAP, HYPEREVM_TOKEN_KHYPE, HYPEREVM_TOKEN_UBTC, HYPEREVM_TOKEN_USDC,
    HYPEREVM_TOKEN_USDT0, HYPEREVM_TOKEN_WHYPE, HYPEREVM_TOKEN_WSTHYPE,
    HYPERLEND_FLASHLOAN_PREMIUM_BPS, HyperLendLiqParams, IEulerVault, IHyperLendOracle,
    IHyperLendPool, IMorphoBlue, LendingMathError, LendingProtocol, MONAD_EULER_EVC,
    MONAD_MORPHO_BLUE, MORPHO_FLASHLOAN_FEE_BPS, MarketParams, MorphoLiqParams, UnwindHopSpec,
    UnwindPlanParams, UnwindPoolKind, encode_euler_check_liquidation_call,
    encode_flash_euler_liquidation, encode_flash_hyperlend_liquidation,
    encode_flash_morpho_liquidation, encode_hyperlend_oracle_price_call,
    encode_hyperlend_user_account_data_call, encode_morpho_market_call,
    encode_morpho_position_call, euler_liquidation_quote, hyperlend_liquidation_quote,
    morpho_liquidation_quote, plan_liquidation_unwind,
};
use mm_defi_evm::{IAlgebraPool, IUniswapV2Pair, IUniswapV3Pool, PoolHop};
use mm_defi_rpc::{HedgedRpcClient, RpcError};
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
    /// Optional Morpho Blue singleton address on this chain.
    #[serde(default)]
    pub morpho_blue: Option<Address>,
    /// Optional HyperLend / Aave-v3 Pool address on this chain.
    #[serde(default)]
    pub hyperlend_pool: Option<Address>,
    /// Optional HyperLend / Aave-v3 PriceOracle address on this chain.
    #[serde(default)]
    pub hyperlend_oracle: Option<Address>,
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
    1_580_000
}

const fn default_gas_hyperlend() -> u64 {
    950_000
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
    /// HyperLend liquidation bonus in Aave bps (`11_000` = 10%, `12_000` = 20%).
    #[serde(default)]
    pub hyperlend_liq_bonus_bps: Option<u32>,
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

/// Optional watched borrower entry for generating single-RTT Multicall3 `state_read_specs`.
#[derive(Debug, Clone, Serialize, Deserialize)]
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
    /// Minimum debt covered in `UsdE8` (`$500.00` = `50_000_000_000`). Rejects dust gas traps.
    #[serde(default = "default_min_debt_usd_e8")]
    pub min_debt_usd_e8: i128,
    /// Minimum expected net profit in `UsdE8` (`$5.00` = `500_000_000`).
    #[serde(default = "default_min_net_profit_usd_e8")]
    pub min_net_profit_usd_e8: i128,
    /// Maximum gas cost as share of expected net profit in bps (`1_500` = `15%`).
    #[serde(default = "default_max_gas_share_bps")]
    pub max_gas_share_of_net_profit_bps: u32,
    /// Conservative unwind slippage guard in bps (`30` = `0.30%`).
    #[serde(default = "default_slippage_buffer_bps")]
    pub slippage_buffer_bps: u32,
    /// Explicitly allowlisted lending markets (`listed: true` required).
    #[serde(default)]
    pub allowed_markets: Vec<AllowedMarketConfig>,
    /// Multi-hop AMM unwind routes (`kHYPE -> WHYPE -> USDC -> USD₮0`, `UBTC -> USDC`, etc.).
    #[serde(default)]
    pub unwind_routes: Vec<UnwindRouteConfig>,
    /// Optional hot-tier borrowers monitored every block via Multicall3.
    #[serde(default)]
    pub watched_borrowers: Vec<WatchedBorrowerConfig>,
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
        for c in &self.chains {
            if c.executor_contract == Address::ZERO {
                return Err(IsolatedLiquidatorConfigError::Invalid(format!(
                    "chain {} executor_contract cannot be zero address",
                    c.chain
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
        }
        Ok(())
    }

    /// Sensible verified HyperEVM (`999`) + Monad (`143`) default configuration for shadow/replay.
    pub fn default_hyperevm_monad() -> Self {
        let placeholder_executor = address!("0x1111111111111111111111111111111111111111");
        let monad_usdc = address!("0x754704Bc059F8C67012fEd69BC8A327a5aafb603");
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
                    morpho_blue: Some(HYPEREVM_MORPHO_BLUE),
                    hyperlend_pool: Some(HYPEREVM_HYPERLEND_POOL),
                    hyperlend_oracle: Some(HYPEREVM_HYPERLEND_PRICE_ORACLE),
                    euler_evc: None,
                    native_token_price_usd_e8: 6_266_225_269, // $62.66 live WHYPE oracle
                    native_price_oracle_token: Some(HYPEREVM_TOKEN_WHYPE),
                    max_gas_limit: HYPEREVM_SMALL_BLOCK_GAS_CAP,
                    estimated_gas_morpho: 1_580_000,
                    estimated_gas_hyperlend: 900_000,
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
                    morpho_blue: Some(MONAD_MORPHO_BLUE),
                    hyperlend_pool: None,
                    hyperlend_oracle: None,
                    euler_evc: Some(MONAD_EULER_EVC),
                    native_token_price_usd_e8: 15_000_000, // $0.15 MON fallback
                    native_price_oracle_token: None,
                    max_gas_limit: 1_800_000,
                    estimated_gas_morpho: 1_100_000,
                    estimated_gas_hyperlend: 950_000,
                    estimated_gas_euler: 1_250_000,
                    max_fee_per_gas_wei: 250_000_000_000, // 250 gwei
                    priority_fee_wei: 1_000_000_000,      // 1 gwei
                    max_valid_blocks_ahead: 3,            // Euler v2 reverse Dutch survives multi-block
                    ws_urls: vec![],
                    http_urls: vec![
                        "https://rpc.monad.xyz".into(),
                        "https://monad.drpc.org".into(),
                    ],
                },
            ],
            min_debt_usd_e8: default_min_debt_usd_e8(),
            min_net_profit_usd_e8: default_min_net_profit_usd_e8(),
            max_gas_share_of_net_profit_bps: default_max_gas_share_bps(),
            slippage_buffer_bps: default_slippage_buffer_bps(),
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
                    morpho_oracle: Some(address!(
                        "0x5f5272eCaf3C9ef83697c7A0f560a8B8286108C7"
                    )),
                    morpho_irm: Some(HYPEREVM_MORPHO_ADAPTIVE_IRM),
                    morpho_lltv_wad: Some(U256::from(625_000_000_000_000_000u128)),
                    hyperlend_liq_bonus_bps: None,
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
                    morpho_oracle: Some(address!(
                        "0x3939328B1Ca39683eF2C5EFBbEd14798F58c5283"
                    )),
                    morpho_irm: Some(HYPEREVM_MORPHO_ADAPTIVE_IRM),
                    morpho_lltv_wad: Some(U256::from(770_000_000_000_000_000u128)),
                    hyperlend_liq_bonus_bps: None,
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
                    euler_liability_vault: None,
                    euler_collateral_vault: None,
                    euler_max_discount_bps: None,
                    max_valid_blocks_ahead_override: Some(1),
                },
                // Monad Euler v2 eWETH-3 / ewstETH-2 (1,500 bps max reverse Dutch discount)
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
                    euler_liability_vault: Some(monad_eweth3),
                    euler_collateral_vault: Some(monad_ewsteth2),
                    euler_max_discount_bps: Some(1_500),
                    max_valid_blocks_ahead_override: Some(3),
                },
                // Monad Morpho Blue wstETH/WETH (94.5% LLTV)
                AllowedMarketConfig {
                    chain: ChainId::Monad,
                    protocol: LendingProtocol::MorphoBlue,
                    market_id: b256!(
                        "8bdb7d2c5024d349772884afb3c5c409bc8de58ed63d79618bf48fb57b595060"
                    ),
                    label: "Monad Morpho wstETH/WETH 94.5%".into(),
                    listed: true,
                    collateral_token: monad_wsteth,
                    collateral_decimals: 18,
                    debt_token: monad_weth,
                    debt_decimals: 18,
                    morpho_oracle: Some(address!(
                        "0xBB16f6B3c5422209ee1d9b0f63761F159C136694"
                    )),
                    morpho_irm: Some(address!(
                        "0x0000000000000000000000000000000000000001"
                    )),
                    morpho_lltv_wad: Some(U256::from(945_000_000_000_000_000u128)),
                    hyperlend_liq_bonus_bps: None,
                    euler_liability_vault: None,
                    euler_collateral_vault: None,
                    euler_max_discount_bps: None,
                    max_valid_blocks_ahead_override: Some(2),
                },
                // Monad Morpho Blue aHYPER/USDC
                AllowedMarketConfig {
                    chain: ChainId::Monad,
                    protocol: LendingProtocol::MorphoBlue,
                    market_id: b256!(
                        "9e8441e7af65860feac831ebc117473e3033321abf528ebc8fbde1eeaaa3a626"
                    ),
                    label: "Monad Morpho aHYPER/USDC 77%".into(),
                    listed: true,
                    collateral_token: address!("0x7Cd231120a60F500887444a9bAF5e1BD753A5e59"),
                    collateral_decimals: 6,
                    debt_token: monad_usdc,
                    debt_decimals: 6,
                    morpho_oracle: Some(address!(
                        "0x4af4f38164cD7F28653A66aa2255B249a23cFBec"
                    )),
                    morpho_irm: Some(address!(
                        "0x0000000000000000000000000000000000000001"
                    )),
                    morpho_lltv_wad: Some(U256::from(770_000_000_000_000_000u128)),
                    hyperlend_liq_bonus_bps: None,
                    euler_liability_vault: None,
                    euler_collateral_vault: None,
                    euler_max_discount_bps: None,
                    max_valid_blocks_ahead_override: Some(2),
                },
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
    /// Morpho Blue LLTV in WAD (`1e18`); falls back to allowlisted market config if omitted.
    #[serde(default)]
    pub lltv_wad: Option<U256>,
    /// Pre-computed or on-chain `healthFactor` in WAD (`1e18`) for HyperLend & Euler v2.
    #[serde(default)]
    pub health_factor_wad: Option<U256>,
    /// HyperLend liquidation bonus in bps (`11_000` = 10%, `12_000` = 20%).
    #[serde(default)]
    pub liq_bonus_bps: Option<u32>,
    /// Euler v2 `maxLiquidationDiscount` in bps (0 = liquidations disabled zombie vault!).
    #[serde(default)]
    pub max_discount_bps: Option<u32>,
    /// Optional direct on-chain `EVault.checkLiquidation()` `(maxRepay, maxYield)`.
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
    pub rejected_gas_share_exceeded: u64,
    pub rejected_missing_route_or_state: u64,
    pub rejected_in_flight: u64,
    pub rejected_euler_disabled: u64,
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

/// Immutable pre-indexed lookup tables built once at startup (zero clones on hot path).
#[derive(Debug)]
struct StrategyLookup {
    chain_cfgs: Vec<LiquidatorChainConfig>,
    allowed_markets: FastHashMap<MarketKey, AllowedMarketConfig>,
    unwind_routes: FastHashMap<RouteKey, Vec<RouteHopConfig>>,
    read_specs_by_chain: BTreeMap<ChainId, Vec<MulticallReadSpec>>,
}

impl StrategyLookup {
    #[inline]
    fn chain_cfg(&self, chain: ChainId) -> Option<&LiquidatorChainConfig> {
        self.chain_cfgs.iter().find(|c| c.chain == chain)
    }
}

/// Mutable runtime caches and counters updated on each event.
#[derive(Debug)]
struct StrategyState {
    pool_states: FastHashMap<(ChainId, Address), CachedPoolState>,
    oracle_prices_e8: FastHashMap<(ChainId, Address), i64>,
    in_flight: FastHashMap<BorrowerKey, u64>,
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
        self.pool_states.insert(
            (chain, pool),
            CachedPoolState::UniV2 { reserve0, reserve1 },
        );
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
            self.in_flight
                .retain(|k, expiry_blk| k.0 != chain || *expiry_blk >= current_block);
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

        let read_specs_by_chain = build_read_specs_by_chain(&cfg);

        Ok(Self {
            cfg,
            required_chains,
            lookup: StrategyLookup {
                chain_cfgs,
                allowed_markets,
                unwind_routes,
                read_specs_by_chain,
            },
            state: StrategyState {
                pool_states: FastHashMap::with_capacity_and_hasher(64, Default::default()),
                oracle_prices_e8: FastHashMap::with_capacity_and_hasher(64, Default::default()),
                in_flight: FastHashMap::with_capacity_and_hasher(64, Default::default()),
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
        let Some(market_cfg) = self
            .lookup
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
        if let Some(&expiry) = self.state.in_flight.get(&bkey)
            && event.block_number <= expiry
        {
            self.state.stats.rejected_in_flight += 1;
            return;
        }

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
        let (
            debt_to_repay_raw,
            seized_collateral_raw,
            is_insolvent,
            default_flash_fee_bps,
            default_gas,
        ) = match snap.protocol {
            LendingProtocol::MorphoBlue => {
                let Some(oracle_e36) = snap.morpho_oracle_price_e36 else {
                    self.state.stats.rejected_missing_route_or_state += 1;
                    return;
                };
                let Some(lltv_wad) = snap.lltv_wad.or(market_cfg.morpho_lltv_wad) else {
                    self.state.stats.rejected_missing_route_or_state += 1;
                    return;
                };
                match morpho_liquidation_quote(
                    snap.collateral_raw,
                    snap.debt_raw,
                    oracle_e36,
                    lltv_wad,
                ) {
                    Ok(q) => (
                        q.repay_assets_raw,
                        q.seized_collateral_raw,
                        q.is_insolvent_bad_debt,
                        MORPHO_FLASHLOAN_FEE_BPS,
                        chain_cfg.estimated_gas_morpho,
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
                let Some(liq_bonus_bps) =
                    snap.liq_bonus_bps.or(market_cfg.hyperlend_liq_bonus_bps)
                else {
                    self.state.stats.rejected_missing_route_or_state += 1;
                    return;
                };
                match hyperlend_liquidation_quote(
                    snap.collateral_raw,
                    snap.debt_raw,
                    market_cfg.collateral_decimals,
                    market_cfg.debt_decimals,
                    collat_price_e8,
                    debt_price_e8,
                    liq_bonus_bps,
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
                let Some(max_disc_bps) =
                    snap.max_discount_bps.or(market_cfg.euler_max_discount_bps)
                else {
                    self.state.stats.rejected_missing_route_or_state += 1;
                    return;
                };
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
        let Ok(debt_usd_e8) = RawAmount(debt_to_repay_raw)
            .to_usd_e8_floor(market_cfg.debt_decimals, debt_price_e8)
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
        let max_priority_fee_per_gas = Wei(
            priority_wei.min(
                chain_cfg
                    .max_fee_per_gas_wei
                    .saturating_sub(event.base_fee_wei.0),
            ),
        );
        let desired_max_fee = event
            .base_fee_wei
            .0
            .saturating_mul(2)
            .saturating_add(max_priority_fee_per_gas.0);
        let max_fee_per_gas = Wei(desired_max_fee
            .min(chain_cfg.max_fee_per_gas_wei)
            .max(event.base_fee_wei.0.saturating_add(max_priority_fee_per_gas.0)));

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
            let Some(route_hops) = self
                .lookup
                .unwind_routes
                .get(&(event.chain, snap.collateral_token, snap.debt_token))
            else {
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
                    (
                        UnwindPoolKind::UniV2,
                        CachedPoolState::UniV2 { reserve0, reserve1 },
                    ) => {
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

        // Convert configured minimum USD profit floor into conservative native debt units (ceil).
        let Ok(min_profit_debt_raw) = RawAmount::from_usd_e8_ceil(
            UsdE8(self.cfg.min_net_profit_usd_e8),
            market_cfg.debt_decimals,
            debt_price_e8,
        ) else {
            self.state.stats.rejected_bad_debt_or_unprofitable += 1;
            return;
        };

        let flash_fee_bps = snap
            .flash_fee_bps_override
            .unwrap_or(default_flash_fee_bps);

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

        // Gate 10: Encode ready-to-sign `IFlashLiquidator` calldata.
        let sol_hops: Vec<_> = hop_slice.iter().map(UnwindHopSpec::to_sol_hop).collect();
        let calldata = match snap.protocol {
            LendingProtocol::MorphoBlue => {
                let (Some(morpho), Some(oracle), Some(irm), Some(lltv)) = (
                    chain_cfg.morpho_blue,
                    market_cfg.morpho_oracle,
                    market_cfg.morpho_irm,
                    snap.lltv_wad.or(market_cfg.morpho_lltv_wad),
                ) else {
                    self.state.stats.rejected_missing_route_or_state += 1;
                    return;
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
                    repayAssets: plan.debt_to_repay_raw,
                    minSeizedCollateral: plan.seized_collateral_raw,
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
                let (Some(evc), Some(flash_lender), Some(liab_vault), Some(collat_vault)) = (
                    chain_cfg.euler_evc,
                    chain_cfg.morpho_blue,
                    market_cfg.euler_liability_vault,
                    market_cfg.euler_collateral_vault,
                ) else {
                    self.state.stats.rejected_missing_route_or_state += 1;
                    return;
                };
                encode_flash_euler_liquidation(EulerLiqParams {
                    evc,
                    liabilityVault: liab_vault,
                    collateralVault: collat_vault,
                    violator: snap.borrower,
                    flashLender: flash_lender,
                    debtAsset: snap.debt_token,
                    repayAssets: plan.debt_to_repay_raw,
                    minYieldShares: plan.seized_collateral_raw,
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

        if self.state.in_flight.len() >= MAX_IN_FLIGHT_ENTRIES {
            self.state
                .prune_expired_in_flight(event.chain, event.block_number);
        }
        if self.state.in_flight.len() < MAX_IN_FLIGHT_ENTRIES {
            self.state.in_flight.insert(bkey, max_valid_block);
        }

        self.state.stats.intents_emitted += 1;
        out.push(DefiIntent::EvmTx(DefiTxIntent {
            intent_id: 0,
            strategy_id: self.id().to_string(),
            from: None,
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
            slippage_bps: None,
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

                // Pass 1: Ingest all pool & oracle state updates in this batch BEFORE evaluating
                // borrower snapshots so order inside the batch never causes stale reads.
                let mut has_custom = false;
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
                        StateUpdate::RawCallResult { .. } | StateUpdate::Erc20Balance { .. } => {}
                    }
                }

                // Pass 2: Evaluate every borrower liquidation snapshot deterministically.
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
        let Some(chain) = outcome.chain() else {
            return;
        };
        debug!(
            strategy = self.id(),
            chain = %chain,
            tx_hash = %outcome.tx_hash,
            status = ?outcome.status,
            realized_pnl = %outcome.realized_pnl_usd_e8,
            "isolated_liquidator observed tx outcome"
        );
        // Release expired/completed in-flight locks on this chain if tx reverted/dropped.
        if !matches!(outcome.status, mm_defi_core::TxStatus::Confirmed) {
            self.state.in_flight.retain(|k, _| k.0 != chain);
        }
    }
}

// ============================================================================
// Single-RTT Multicall3 Read-Spec Builder & Read-Only Live Snapshot Poller
// ============================================================================

/// Tag encoding for correlating `Multicall3` calls inside `fetch_live_snapshot_events`.
#[derive(Debug, Clone)]
enum PollCallMeta {
    UniV3Slot0 {
        pool: Address,
        fee_ppm: u32,
    },
    AlgebraGlobalState {
        pool: Address,
        fee_ppm: u32,
    },
    PoolLiquidity {
        pool: Address,
    },
    UniV2Reserves {
        pool: Address,
    },
    HyperLendOraclePrice {
        oracle: Address,
        asset: Address,
    },
    RawPassthrough {
        tag: u32,
        target: Address,
    },
}

fn build_read_specs_by_chain(
    cfg: &IsolatedLiquidatorConfig,
) -> BTreeMap<ChainId, Vec<MulticallReadSpec>> {
    let mut out: BTreeMap<ChainId, Vec<MulticallReadSpec>> = BTreeMap::new();
    for c in &cfg.chains {
        let (specs, _) = build_chain_multicall_plan(cfg, c.chain);
        out.insert(c.chain, specs);
    }
    out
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
                    metas.push(PollCallMeta::PoolLiquidity { pool: hop.pool });
                    next_tag += 1;
                }
                UnwindPoolKind::Algebra => {
                    specs.push(MulticallReadSpec {
                        tag: next_tag,
                        target: hop.pool,
                        allow_failure: true,
                        calldata: Bytes::from(IAlgebraPool::globalStateCall {}.abi_encode()),
                    });
                    metas.push(PollCallMeta::AlgebraGlobalState {
                        pool: hop.pool,
                        fee_ppm: hop.fee_ppm,
                    });
                    next_tag += 1;

                    specs.push(MulticallReadSpec {
                        tag: next_tag,
                        target: hop.pool,
                        allow_failure: true,
                        calldata: Bytes::from(IAlgebraPool::liquidityCall {}.abi_encode()),
                    });
                    metas.push(PollCallMeta::PoolLiquidity { pool: hop.pool });
                    next_tag += 1;
                }
                UnwindPoolKind::UniV2 => {
                    specs.push(MulticallReadSpec {
                        tag: next_tag,
                        target: hop.pool,
                        allow_failure: true,
                        calldata: Bytes::from(IUniswapV2Pair::getReservesCall {}.abi_encode()),
                    });
                    metas.push(PollCallMeta::UniV2Reserves { pool: hop.pool });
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
                    metas.push(PollCallMeta::HyperLendOraclePrice { oracle, asset: tok });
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
                oracle,
                asset: native_tok,
            });
            next_tag += 1;
        }
    }

    // 3. Morpho market() & watched borrower reads (position / getUserAccountData / checkLiquidation).
    if let Some(morpho) = chain_cfg.morpho_blue {
        for m in cfg.allowed_markets.iter().filter(|m| {
            m.chain == chain && m.listed && m.protocol == LendingProtocol::MorphoBlue
        }) {
            specs.push(MulticallReadSpec {
                tag: next_tag,
                target: morpho,
                allow_failure: true,
                calldata: encode_morpho_market_call(m.market_id),
            });
            metas.push(PollCallMeta::RawPassthrough {
                tag: next_tag,
                target: morpho,
            });
            next_tag += 1;
        }
    }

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
                    metas.push(PollCallMeta::RawPassthrough {
                        tag: next_tag,
                        target: morpho,
                    });
                    next_tag += 1;
                }
            }
            LendingProtocol::HyperLend => {
                if let Some(pool) = chain_cfg.hyperlend_pool {
                    specs.push(MulticallReadSpec {
                        tag: next_tag,
                        target: pool,
                        allow_failure: true,
                        calldata: encode_hyperlend_user_account_data_call(wb.borrower),
                    });
                    metas.push(PollCallMeta::RawPassthrough {
                        tag: next_tag,
                        target: pool,
                    });
                    next_tag += 1;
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
                    metas.push(PollCallMeta::RawPassthrough {
                        tag: next_tag,
                        target: liab,
                    });
                    next_tag += 1;
                }
            }
        }
    }

    // 4. Keep Euler vault `maxLiquidationDiscount` / `totalBorrows` visible for Monad snapshots.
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
            metas.push(PollCallMeta::RawPassthrough {
                tag: next_tag,
                target: liab,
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
}

/// Read-only live poller using [`HedgedRpcClient`] that fetches the latest HyperEVM/Monad block
/// number and executes a single-RTT Multicall3 `aggregate3` read of all configured unwind pools,
/// oracle prices, and watched markets/borrowers, returning normalized `Vec<DefiEvent>` (`NewHead`
/// + `StateBatch`) ready for live shadow mode or fixture refresh.
pub async fn fetch_live_snapshot_events(
    client: &HedgedRpcClient,
    cfg: &IsolatedLiquidatorConfig,
    clock: &MonotonicClock,
) -> Result<Vec<DefiEvent>, LiveSnapshotError> {
    let chain = client.chain();
    let chain_cfg = cfg
        .chains
        .iter()
        .find(|c| c.chain == chain)
        .ok_or(LiveSnapshotError::ChainNotConfigured(chain))?;

    let (block_number, winner_pid, _rtt_ns) = client.eth_block_number().await?;
    let head_mono_ns = clock.now_mono_ns();
    let head_wall_ns = clock.mono_to_wall_ns(head_mono_ns);
    let block_ts_s = (head_wall_ns.max(0) as u64) / 1_000_000_000;

    let (specs, metas) = build_chain_multicall_plan(cfg, chain);
    let raw_results = if specs.is_empty() {
        Vec::new()
    } else {
        client
            .multicall3_aggregate3(&specs, mm_defi_rpc::BlockTag::Latest)
            .await?
    };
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
        match meta {
            PollCallMeta::UniV3Slot0 { pool, fee_ppm } => {
                if success && let Ok(s0) = IUniswapV3Pool::slot0Call::abi_decode_returns(&ret_data)
                {
                    pool_price_part.insert(
                        pool,
                        (U256::from(s0.sqrtPriceX96), s0.tick.as_i32(), fee_ppm),
                    );
                }
            }
            PollCallMeta::AlgebraGlobalState { pool, fee_ppm } => {
                if success
                    && let Ok(gs) = IAlgebraPool::globalStateCall::abi_decode_returns(&ret_data)
                {
                    let live_fee = if gs.fee > 0 { gs.fee as u32 } else { fee_ppm };
                    pool_price_part.insert(
                        pool,
                        (U256::from(gs.price), gs.tick.as_i32(), live_fee),
                    );
                }
            }
            PollCallMeta::PoolLiquidity { pool } => {
                if success
                    && let Ok(liq) = IUniswapV3Pool::liquidityCall::abi_decode_returns(&ret_data)
                {
                    pool_liq_part.insert(pool, liq);
                }
            }
            PollCallMeta::UniV2Reserves { pool } => {
                if success
                    && let Ok(res) = IUniswapV2Pair::getReservesCall::abi_decode_returns(&ret_data)
                {
                    updates.push(StateUpdate::UniV2Reserves {
                        pool,
                        reserve0: U256::from(res.reserve0),
                        reserve1: U256::from(res.reserve1),
                        block_timestamp_last: res.blockTimestampLast,
                    });
                }
            }
            PollCallMeta::HyperLendOraclePrice { oracle, asset } => {
                if success
                    && let Ok(px) =
                        IHyperLendOracle::getAssetPriceCall::abi_decode_returns(&ret_data)
                    && let Ok(px_i64) = i64::try_from(px)
                    && px_i64 > 0
                {
                    updates.push(StateUpdate::OraclePrice {
                        oracle,
                        asset,
                        price_e8: px_i64,
                        updated_at_s: block_ts_s,
                    });
                }
            }
            PollCallMeta::RawPassthrough { tag, target } => {
                updates.push(StateUpdate::RawCallResult {
                    tag,
                    target,
                    success,
                    return_data: ret_data,
                });
            }
        }
    }

    for (pool, (sqrt_price_x96, tick, fee_ppm)) in pool_price_part {
        if let Some(&liquidity) = pool_liq_part.get(&pool) {
            updates.push(StateUpdate::UniV3Slot0 {
                pool,
                sqrt_price_x96,
                tick,
                liquidity,
                fee_ppm,
            });
        }
    }

    // Use conservative default base_fee (1 gwei) when only eth_blockNumber + Multicall3 were fetched;
    // WS `newHeads` supplies exact per-block base_fee_wei in live racing.
    let default_base_fee = Wei::from_gwei(1);
    let head_event = DefiEvent {
        chain,
        block_number,
        block_hash: B256::ZERO,
        block_timestamp_s: block_ts_s,
        base_fee_wei: default_base_fee,
        timings: EventTimings::from_wire(head_mono_ns, head_wall_ns, winner_pid),
        payload: DefiPayload::NewHead {
            parent_hash: B256::ZERO,
            gas_used: 0,
            gas_limit: chain_cfg.max_gas_limit,
        },
    };

    let state_event = DefiEvent {
        chain,
        block_number,
        block_hash: B256::ZERO,
        block_timestamp_s: block_ts_s,
        base_fee_wei: default_base_fee,
        timings: EventTimings::from_wire(batch_mono_ns, batch_wall_ns, winner_pid),
        payload: DefiPayload::StateBatch { updates },
    };

    // Touch IMorphoBlue / IHyperLendPool symbols so decoders remain wired for live callers.
    let _ = (
        IMorphoBlue::marketCall::SELECTOR,
        IHyperLendPool::getUserAccountDataCall::SELECTOR,
    );

    Ok(vec![head_event, state_event])
}
