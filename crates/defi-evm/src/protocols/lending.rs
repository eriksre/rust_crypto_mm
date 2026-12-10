//! Verified ABI bindings (`sol!`), calldata encoders/decoders, and exact pure-Rust `U256`/`UsdE8`
//! math for modular lending liquidations across:
//! - Morpho Blue (HyperEVM `999`, Monad `143`)
//! - HyperLend Aave-v3 Pool (HyperEVM `999`)
//! - Euler v2 EVC + EVault Reverse Dutch Auction (Monad `143`)
//! - Multi-hop Uniswap V3 / Algebra / V2 collateral unwind planner & exact profit calculator.
//!
//! Zero `f64` is used anywhere in this module. All proceeds/outputs round conservatively DOWN
//! and all costs/fees/repayments round conservatively UP.

use alloy_primitives::aliases::U512;
use alloy_primitives::{Address, B256, Bytes, U256, address, keccak256};
use alloy_sol_types::{SolCall, SolValue};
use mm_defi_core::{
    MathError, RawAmount, UsdE8, Wei, mul_div_ceil, mul_div_floor, pow10_u256, u512_to_u256,
};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::math::{
    FEE_PPM_DENOM, PoolHop, calculate_tx_gas_cost_usd_e8, univ2_get_amount_out_ppm,
    univ3_quote_exact_in_single_tick,
};

// ============================================================================
// Verified Contract & Token Addresses (Wave 2 Live On-Chain Verification)
// ============================================================================

/// HyperEVM (`999`) Morpho Blue singleton (`15,582` bytes verified on-chain).
pub const HYPEREVM_MORPHO_BLUE: Address = address!("0x68e37dE8d93d3496ae143F2E900490f6280C57cD");
/// HyperEVM (`999`) HyperLend Aave-v3 Pool (`FLASHLOAN_PREMIUM_TOTAL = 4 bps`).
pub const HYPEREVM_HYPERLEND_POOL: Address = address!("0x00a89d7a5a02160f20150ebea7a2b5e4879a1a8b");
/// HyperEVM (`999`) HyperLend PoolAddressesProvider.
pub const HYPEREVM_HYPERLEND_ADDRESSES_PROVIDER: Address =
    address!("0x72c98246a98bfe64022a3190e7710e157497170c");
/// HyperEVM (`999`) HyperLend PriceOracle (8-decimal USD prices).
pub const HYPEREVM_HYPERLEND_PRICE_ORACLE: Address =
    address!("0xc9fb4fbe842d57eac1df3e641a281827493a630e");
/// HyperEVM (`999`) HyperLend AaveProtocolDataProvider (`PoolAddressesProvider.getPoolDataProvider()`,
/// verified on-chain 2026-12-10); serves per-reserve `getUserReserveData(asset, user)`.
pub const HYPEREVM_HYPERLEND_DATA_PROVIDER: Address =
    address!("0x4f4d4cA1e0a8A21FE0B460613bEbe917f2eb4326");

/// Monad (`143`) Morpho Blue singleton.
pub const MONAD_MORPHO_BLUE: Address = address!("0xD5D960E8C380B724a48AC59E2DfF1b2CB4a1eAee");
/// Monad (`143`) Euler v2 Ethereum Vault Connector (`22,050` bytes verified on-chain).
pub const MONAD_EULER_EVC: Address = address!("0x7a9324E8f270413fa2E458f5831226d99C7477CD");
/// Monad (`143`) Euler v2 eVaultFactory (`5,631` bytes verified on-chain).
pub const MONAD_EULER_EVAULT_FACTORY: Address =
    address!("0xba4Dd672062dE8FeeDb665DD4410658864483f1E");

/// Verified HyperEVM (`999`) core tokens.
pub const HYPEREVM_TOKEN_KHYPE: Address = address!("0xfD739d4e423301CE9385c1fb8850539D657C296D");
pub const HYPEREVM_TOKEN_WHYPE: Address = address!("0x5555555555555555555555555555555555555555");
pub const HYPEREVM_TOKEN_WSTHYPE: Address = address!("0x94e8396e0869c9F2200760aF0621aFd240E1CF38");
pub const HYPEREVM_TOKEN_UBTC: Address = address!("0x9FDBdA0A5e284c32744D2f17Ee5c74B284993463");
pub const HYPEREVM_TOKEN_UETH: Address = address!("0xBe6727B535545C67d5cAa73dEa54865B92CF7907");
pub const HYPEREVM_TOKEN_USDC: Address = address!("0xb88339cb7199b77e23db6e890353e22632ba630f");
pub const HYPEREVM_TOKEN_USDT0: Address = address!("0xB8CE59FC3717ada4C02eaDF9682A9e934F625ebb");

/// Verified HyperEVM (`999`) deep concentrated-liquidity unwind pools.
pub const HYPEREVM_POOL_KHYPE_WHYPE: Address =
    address!("0xa83d60b1a9ca6dd1d0d2d9275c700114f2f3a8d6");
pub const HYPEREVM_POOL_WHYPE_USDC: Address =
    address!("0x6c9a33e3b592c0d65b3ba59355d5be0d38259285");
pub const HYPEREVM_POOL_USDC_USDT0: Address =
    address!("0x613bc619741354a6171692b04228c9640373e54b");

/// HyperEVM 1-second small-block gas cap (`2,000,000` protocol ceiling; we enforce `<= 1,800,000`).
pub const HYPEREVM_SMALL_BLOCK_GAS_CAP: u64 = 1_800_000;
/// Verified HyperLend `FLASHLOAN_PREMIUM_TOTAL` in basis points (`4 bps`).
pub const HYPERLEND_FLASHLOAN_PREMIUM_BPS: u32 = 4;
/// Morpho Blue `flashLoan` fee (`0 bps`).
pub const MORPHO_FLASHLOAN_FEE_BPS: u32 = 0;

/// Fixed-point 1e18 WAD scale.
pub const WAD_U128: u128 = 1_000_000_000_000_000_000;
/// Morpho Blue LIF cursor (`0.3e18`).
pub const MORPHO_LIF_CURSOR_WAD_U128: u128 = 300_000_000_000_000_000;
/// Morpho Blue maximum LIF (`1.15e18` = 15% max bonus).
pub const MORPHO_MAX_LIF_WAD_U128: u128 = 1_150_000_000_000_000_000;
/// Morpho Blue virtual shares offset (`1e6`).
pub const MORPHO_VIRTUAL_SHARES: u128 = 1_000_000;
/// Morpho Blue virtual assets offset (`1`).
pub const MORPHO_VIRTUAL_ASSETS: u128 = 1;
/// HyperLend / Aave v3 close factor threshold (`0.95e18`): HF < 0.95 allows 100% close, else 50%.
pub const HYPERLEND_CLOSE_FACTOR_HF_THRESHOLD_WAD_U128: u128 = 950_000_000_000_000_000;
/// Standard basis-points denominator (`10_000` = 100%).
pub const BPS_DENOM_U32: u32 = 10_000;
/// Conservative downward tolerance in bps (`2 bps`) applied to Morpho `minSeizedCollateral` so
/// 1-wei downward share-to-assets rounding never causes `FlashLiquidator` to revert (H-H).
pub const MORPHO_MIN_SEIZED_TOLERANCE_BPS: u32 = 2;
/// Minimum absolute wei tolerance subtracted from Morpho `minSeizedCollateral` (`2 wei`).
pub const MORPHO_MIN_SEIZED_MIN_TOLERANCE_WEI: u64 = 2;
/// Single-tick V3 sqrt-price move threshold (bps) above which an extra conservative tick-crossing
/// slippage haircut is applied (`50 bps` sqrtPrice ~= `100 bps` / 1% price move).
pub const UNIV3_SINGLE_TICK_WARN_SQRT_DELTA_BPS: u32 = 50;
/// Hard single-tick V3 sqrt-price move ceiling (bps) above which the unwind is rejected loudly
/// because single-tick constant-`L` math can overstate large multi-tick swaps (`250 bps` ~= 5% price).
pub const UNIV3_SINGLE_TICK_MAX_SQRT_DELTA_BPS: u32 = 250;

/// Returns `1e18` (`WAD`) as `U256`.
#[inline]
pub fn wad_u256() -> U256 {
    U256::from(WAD_U128)
}

/// Returns Morpho Blue `ORACLE_PRICE_SCALE = 1e36` as `U256`.
#[inline]
pub fn morpho_oracle_price_scale() -> U256 {
    U256::from(WAD_U128) * U256::from(WAD_U128)
}

// ============================================================================
// Compile-Time Solidity ABI Bindings (`sol!`)
// ============================================================================

#[allow(clippy::too_many_arguments)]
mod sol_bindings {
    use alloy_sol_types::sol;

    sol! {
    /// Morpho Blue market parameter tuple (`keccak256(abi.encode(MarketParams)) == marketId`).
    #[derive(Debug, PartialEq, Eq)]
    struct MarketParams {
        address loanToken;
        address collateralToken;
        address oracle;
        address irm;
        uint256 lltv;
    }

    /// Morpho Blue core singleton interface (HyperEVM & Monad).
    interface IMorphoBlue {
        function liquidate(
            MarketParams memory marketParams,
            address borrower,
            uint256 seizedAssets,
            uint256 repaidShares,
            bytes memory data
        ) external returns (uint256, uint256);

        function flashLoan(address token, uint256 assets, bytes calldata data) external;

        function position(bytes32 id, address user)
            external
            view
            returns (uint256 supplyShares, uint128 borrowShares, uint128 collateral);

        function market(bytes32 id)
            external
            view
            returns (
                uint128 totalSupplyAssets,
                uint128 totalSupplyShares,
                uint128 totalBorrowAssets,
                uint128 totalBorrowShares,
                uint128 lastUpdate,
                uint128 fee
            );

        function idToMarketParams(bytes32 id)
            external
            view
            returns (
                address loanToken,
                address collateralToken,
                address oracle,
                address irm,
                uint256 lltv
            );

        event Liquidate(
            bytes32 indexed id,
            address indexed caller,
            address indexed borrower,
            uint256 repaidAssets,
            uint256 repaidShares,
            uint256 seizedAssets,
            uint256 badDebtAssets,
            uint256 badDebtShares
        );

        /// Emitted on every borrow; `topic1 = id`, `topic2 = onBehalf` (the borrower).
        event Borrow(
            bytes32 indexed id,
            address caller,
            address indexed onBehalf,
            address indexed receiver,
            uint256 assets,
            uint256 shares
        );
    }

    /// Morpho Blue IOracle interface (`price()` returns collateral/loan price scaled by `1e36`).
    interface IMorphoOracle {
        function price() external view returns (uint256);
    }

    /// HyperLend (Aave v3 fork) Pool interface on HyperEVM (`999`).
    interface IHyperLendPool {
        function liquidationCall(
            address collateralAsset,
            address debtAsset,
            address user,
            uint256 debtToCover,
            bool receiveAToken
        ) external;

        function flashLoanSimple(
            address receiverAddress,
            address asset,
            uint256 amount,
            bytes calldata params,
            uint16 referralCode
        ) external;

        function getUserAccountData(address user)
            external
            view
            returns (
                uint256 totalCollateralBase,
                uint256 totalDebtBase,
                uint256 availableBorrowsBase,
                uint256 currentLiquidationThreshold,
                uint256 ltv,
                uint256 healthFactor
            );

        function getReserveData(address asset)
            external
            view
            returns (
                uint256 configuration,
                uint128 liquidityIndex,
                uint128 currentLiquidityRate,
                uint128 variableBorrowIndex,
                uint128 currentVariableBorrowRate,
                uint128 currentStableBorrowRate,
                uint40 lastUpdateTimestamp,
                uint16 id,
                address aTokenAddress,
                address stableDebtTokenAddress,
                address variableDebtTokenAddress,
                address interestRateStrategyAddress,
                uint128 accruedToTreasury,
                uint128 unbacked,
                uint128 isolationModeTotalDebt
            );

        function FLASHLOAN_PREMIUM_TOTAL() external view returns (uint128);

        /// Aave v3 `ReserveConfigurationMap` bitmap (a single-`uint256` struct, ABI-identical).
        function getConfiguration(address asset) external view returns (uint256);

        /// Emitted on every borrow; `topic1 = reserve` (debt asset), `topic2 = onBehalfOf` (the borrower).
        event Borrow(
            address indexed reserve,
            address user,
            address indexed onBehalfOf,
            uint256 amount,
            uint8 interestRateMode,
            uint256 borrowRate,
            uint16 indexed referralCode
        );

        event LiquidationCall(
            address indexed collateralAsset,
            address indexed debtAsset,
            address indexed user,
            uint256 debtToCover,
            uint256 liquidatedCollateralAmount,
            address liquidator,
            bool receiveAToken
        );
    }

    /// HyperLend / Aave v3 PriceOracle interface (returns 8-decimal USD price).
    interface IHyperLendOracle {
        function getAssetPrice(address asset) external view returns (uint256);
    }

    /// HyperLend / Aave v3 `AaveProtocolDataProvider` per-reserve user balances.
    interface IHyperLendDataProvider {
        function getUserReserveData(address asset, address user)
            external
            view
            returns (
                uint256 currentATokenBalance,
                uint256 currentStableDebt,
                uint256 currentVariableDebt,
                uint256 principalStableDebt,
                uint256 scaledVariableDebt,
                uint256 stableBorrowRate,
                uint256 liquidityRate,
                uint40 stableRateLastUpdated,
                bool usageAsCollateralEnabled
            );
    }

    /// Euler v2 Ethereum Vault Connector (`EVC`) interface on Monad (`143`).
    #[derive(Debug, PartialEq, Eq)]
    struct BatchItem {
        address targetContract;
        address onBehalfOfAccount;
        uint256 value;
        bytes data;
    }

    interface IEulerEvc {
        function enableController(address account, address vault) external;
        function batch(BatchItem[] calldata items) external payable;
    }

    /// Euler v2 EVault liquidation and read interface on Monad (`143`).
    interface IEulerVault {
        function checkLiquidation(address liquidator, address violator, address collateral)
            external
            view
            returns (uint256 maxRepay, uint256 maxYield);

        function liquidate(
            address violator,
            address collateral,
            uint256 repayAssets,
            uint256 minYieldBalance
        ) external;

        function convertToShares(uint256 assets) external view returns (uint256);
        function totalAssets() external view returns (uint256);
        function totalSupply() external view returns (uint256);
        function maxLiquidationDiscount() external view returns (uint16);
        function totalBorrows() external view returns (uint256);
        function asset() external view returns (address);

        event Liquidate(
            address indexed liquidator,
            address indexed violator,
            address collateral,
            uint256 repayAssets,
            uint256 yieldBalance
        );
    }

    /// Algebra Integral pool state (HyperSwap / Project X style pools on HyperEVM). Integral
    /// returns SIX words from `globalState()`; the Algebra v1 layout in `mm_defi_evm::abi`
    /// (`IAlgebraPool`, seven words) fails to decode against these pools.
    interface IAlgebraIntegralPool {
        function globalState() external view returns (
            uint160 price,
            int24 tick,
            uint16 lastFee,
            uint8 pluginConfig,
            uint16 communityFee,
            bool unlocked
        );
        function liquidity() external view returns (uint128);
    }

    /// Swap hop specification shared identically with `contracts/FlashLiquidator.sol`.
    /// `poolKind`: `0` = UniV3, `1` = Algebra, `2` = UniV2.
    #[derive(Debug, PartialEq, Eq)]
    struct SwapHop {
        address pool;
        address tokenIn;
        address tokenOut;
        uint24 feePpm;
        bool zeroForOne;
        uint8 poolKind;
    }

    /// Atomic Morpho Blue liquidation payload for `contracts/FlashLiquidator.sol`. Exactly one of
    /// `seizedAssets` / `repaidShares` is non-zero; the contract unwinds inside Morpho's
    /// `onMorphoLiquidate` callback, so no flash loan or repay buffer is involved.
    #[derive(Debug, PartialEq, Eq)]
    struct MorphoLiqParams {
        address morpho;
        MarketParams marketParams;
        address borrower;
        uint256 seizedAssets;
        uint256 repaidShares;
        uint256 minSeizedCollateral;
        uint256 minProfitLoanToken;
        SwapHop[] swapPath;
    }

    /// Atomic HyperLend flash-loan liquidation payload for `contracts/FlashLiquidator.sol`.
    #[derive(Debug, PartialEq, Eq)]
    struct HyperLendLiqParams {
        address pool;
        address collateralAsset;
        address debtAsset;
        address borrower;
        uint256 debtToCover;
        uint256 minProfitDebtToken;
        SwapHop[] swapPath;
    }

    /// Atomic Euler v2 reverse Dutch auction liquidation payload for `contracts/FlashLiquidator.sol`.
    #[derive(Debug, PartialEq, Eq)]
    struct EulerLiqParams {
        address evc;
        address liabilityVault;
        address collateralVault;
        address violator;
        address flashLender;
        address debtAsset;
        uint256 repayAssets;
        uint256 minYieldShares;
        uint256 minProfitDebtToken;
        SwapHop[] swapPath;
    }

    /// Atomic liquidator interface matching `contracts/FlashLiquidator.sol` (fork-tested on HyperEVM:
    /// 575k–743k gas per Morpho 3-hop liquidation, 621k–630k per HyperLend 1-hop liquidation).
    interface IFlashLiquidator {
        function executeMorphoLiquidation(MorphoLiqParams calldata params) external;
        function executeHyperLendLiquidation(HyperLendLiqParams calldata params) external;
        function executeEulerLiquidation(EulerLiqParams calldata params) external;
        function withdrawToken(address token, address to, uint256 amount) external;
        function withdrawNative(address payable to, uint256 amount) external;
    }
    }
}

pub use sol_bindings::{
    BatchItem, EulerLiqParams, HyperLendLiqParams, IAlgebraIntegralPool, IEulerEvc, IEulerVault,
    IFlashLiquidator, IHyperLendDataProvider, IHyperLendOracle, IHyperLendPool, IMorphoBlue,
    IMorphoOracle, MarketParams, MorphoLiqParams, SwapHop,
};

// ============================================================================
// Calldata Encoders / Decoders
// ============================================================================

/// Computes canonical Morpho Blue `Id = keccak256(abi.encode(marketParams))`.
#[inline]
pub fn compute_morpho_market_id(params: &MarketParams) -> B256 {
    keccak256(params.abi_encode())
}

/// Encodes `IMorphoBlue.market(marketId)` calldata.
pub fn encode_morpho_market_call(market_id: B256) -> Bytes {
    Bytes::from(IMorphoBlue::marketCall { id: market_id }.abi_encode())
}

/// Encodes `IMorphoOracle.price()` calldata.
pub fn encode_morpho_oracle_price_call() -> Bytes {
    Bytes::from(IMorphoOracle::priceCall {}.abi_encode())
}

/// Encodes `IMorphoBlue.position(marketId, borrower)` calldata.
pub fn encode_morpho_position_call(market_id: B256, borrower: Address) -> Bytes {
    Bytes::from(
        IMorphoBlue::positionCall {
            id: market_id,
            user: borrower,
        }
        .abi_encode(),
    )
}

/// Encodes `IMorphoBlue.idToMarketParams(marketId)` calldata.
pub fn encode_morpho_id_to_market_params_call(market_id: B256) -> Bytes {
    Bytes::from(IMorphoBlue::idToMarketParamsCall { id: market_id }.abi_encode())
}

/// Encodes `IHyperLendPool.getUserAccountData(user)` calldata.
pub fn encode_hyperlend_user_account_data_call(user: Address) -> Bytes {
    Bytes::from(IHyperLendPool::getUserAccountDataCall { user }.abi_encode())
}

/// Encodes `IHyperLendPool.getConfiguration(asset)` calldata.
pub fn encode_hyperlend_get_configuration_call(asset: Address) -> Bytes {
    Bytes::from(IHyperLendPool::getConfigurationCall { asset }.abi_encode())
}

/// Encodes `IHyperLendDataProvider.getUserReserveData(asset, user)` calldata.
pub fn encode_hyperlend_user_reserve_data_call(asset: Address, user: Address) -> Bytes {
    Bytes::from(IHyperLendDataProvider::getUserReserveDataCall { asset, user }.abi_encode())
}

/// Encodes `IHyperLendOracle.getAssetPrice(asset)` calldata.
pub fn encode_hyperlend_oracle_price_call(asset: Address) -> Bytes {
    Bytes::from(IHyperLendOracle::getAssetPriceCall { asset }.abi_encode())
}

/// Encodes `IEulerVault.checkLiquidation(liquidator, violator, collateral)` calldata.
pub fn encode_euler_check_liquidation_call(
    liquidator: Address,
    violator: Address,
    collateral: Address,
) -> Bytes {
    Bytes::from(
        IEulerVault::checkLiquidationCall {
            liquidator,
            violator,
            collateral,
        }
        .abi_encode(),
    )
}

/// Encodes `IEulerVault.convertToShares(assets)` calldata.
pub fn encode_euler_convert_to_shares_call(assets: U256) -> Bytes {
    Bytes::from(IEulerVault::convertToSharesCall { assets }.abi_encode())
}

/// Encodes `IEulerVault.maxLiquidationDiscount()` calldata.
pub fn encode_euler_max_liquidation_discount_call() -> Bytes {
    Bytes::from(IEulerVault::maxLiquidationDiscountCall {}.abi_encode())
}

/// Encodes `IFlashLiquidator.executeMorphoLiquidation(params)` calldata.
pub fn encode_flash_morpho_liquidation(params: MorphoLiqParams) -> Bytes {
    Bytes::from(IFlashLiquidator::executeMorphoLiquidationCall { params }.abi_encode())
}

/// Encodes `IFlashLiquidator.executeHyperLendLiquidation(params)` calldata.
pub fn encode_flash_hyperlend_liquidation(params: HyperLendLiqParams) -> Bytes {
    Bytes::from(IFlashLiquidator::executeHyperLendLiquidationCall { params }.abi_encode())
}

/// Encodes `IFlashLiquidator.executeEulerLiquidation(params)` calldata.
pub fn encode_flash_euler_liquidation(params: EulerLiqParams) -> Bytes {
    Bytes::from(IFlashLiquidator::executeEulerLiquidationCall { params }.abi_encode())
}

// ============================================================================
// Pure-Rust Integer Lending & Unwind Math (Zero `f64`)
// ============================================================================

/// Explicit error type for lending liquidation and unwind calculations.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum LendingMathError {
    #[error("math error: {0}")]
    Math(#[from] MathError),
    #[error("invalid LLTV {lltv_wad} (must be < 1e18)")]
    InvalidLltv { lltv_wad: U256 },
    #[error("invalid oracle price (must be > 0)")]
    ZeroOraclePrice,
    #[error("invalid liquidation bonus {bonus_bps} bps (must be >= 10_000)")]
    InvalidLiquidationBonus { bonus_bps: u32 },
    #[error("invalid max discount {max_discount_bps} bps (must be < 10_000)")]
    InvalidMaxDiscount { max_discount_bps: u32 },
    #[error("liquidations disabled on vault (maxLiquidationDiscount == 0)")]
    LiquidationsDisabled,
    #[error("position is healthy (health_factor_wad={health_factor_wad} >= 1e18)")]
    PositionHealthy { health_factor_wad: U256 },
    #[error("missing unwind swap route for non-identical collateral {collateral} -> debt {debt}")]
    MissingUnwindRoute { collateral: Address, debt: Address },
    #[error("bad debt or unprofitable unwind: expected_out={expected_out} < required={required}")]
    BadDebtOrUnprofitable { expected_out: U256, required: U256 },
    #[error("slippage guard erodes profit below floor: min_out={min_out} < required={required}")]
    SlippageErodesProfit { min_out: U256, required: U256 },
    #[error("invalid slippage buffer {slippage_bps} bps (must be < 10_000)")]
    InvalidSlippageBps { slippage_bps: u32 },
    #[error("invalid swap fee {fee_ppm} ppm (must be < 1_000_000 and fit uint24)")]
    InvalidFeePpm { fee_ppm: u32 },
    #[error("invalid ERC-4626 share conversion rate (shares_per_unit and unit_scale must be > 0)")]
    InvalidShareConversionRate,
    #[error(
        "single-tick V3 bound exceeded on pool {pool}: sqrt_delta_bps={sqrt_delta_bps} > max={max_sqrt_delta_bps}"
    )]
    SingleTickLiquidityExceeded {
        pool: Address,
        sqrt_delta_bps: u32,
        max_sqrt_delta_bps: u32,
    },
}

/// Lending protocol identifier for isolated/modular liquidations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LendingProtocol {
    MorphoBlue,
    HyperLend,
    EulerV2,
}

/// AMM pool kind matching `SwapHop.poolKind` in `contracts/FlashLiquidator.sol`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UnwindPoolKind {
    UniV3 = 0,
    Algebra = 1,
    UniV2 = 2,
}

impl UnwindPoolKind {
    #[inline]
    pub const fn as_u8(self) -> u8 {
        self as u8
    }
}

/// Exact integer Morpho Blue liquidation incentive factor (`LIF`) in WAD (`1e18`).
///
/// Mirrors Morpho Blue `Morpho.sol`:
/// `LIF = min(1.15e18, floor(1e18 * 1e18 / (1e18 - floor(0.3e18 * (1e18 - lltv) / 1e18))))`.
pub fn morpho_lif_wad(lltv_wad: U256) -> Result<U256, LendingMathError> {
    let wad = wad_u256();
    if lltv_wad >= wad {
        return Err(LendingMathError::InvalidLltv { lltv_wad });
    }
    let gap = wad.checked_sub(lltv_wad).ok_or(MathError::Underflow)?;
    let cursor_term = mul_div_floor(U256::from(MORPHO_LIF_CURSOR_WAD_U128), gap, wad)?;
    let denom = wad.checked_sub(cursor_term).ok_or(MathError::Underflow)?;
    if denom.is_zero() {
        return Err(MathError::DivisionByZero.into());
    }
    let raw_lif = mul_div_floor(wad, wad, denom)?;
    Ok(raw_lif.min(U256::from(MORPHO_MAX_LIF_WAD_U128)))
}

/// Returns Morpho Blue liquidation bonus above `1.0x` in integer basis points (floored).
pub fn morpho_lif_bonus_bps(lltv_wad: U256) -> Result<u32, LendingMathError> {
    let wad = wad_u256();
    let lif = morpho_lif_wad(lltv_wad)?;
    let bonus_wad = lif.saturating_sub(wad);
    let bps = mul_div_floor(bonus_wad, U256::from(BPS_DENOM_U32), wad)?;
    u32::try_from(bps).map_err(|_| MathError::Overflow.into())
}

/// Converts Morpho Blue `borrowShares` to `borrowAssets` rounding **UP** (exact `SharesMathLib.toAssetsUp`).
pub fn morpho_borrow_shares_to_assets_up(
    borrow_shares: U256,
    total_borrow_assets: U256,
    total_borrow_shares: U256,
) -> Result<U256, LendingMathError> {
    if borrow_shares.is_zero() {
        return Ok(U256::ZERO);
    }
    let num_assets = total_borrow_assets
        .checked_add(U256::from(MORPHO_VIRTUAL_ASSETS))
        .ok_or(MathError::Overflow)?;
    let den_shares = total_borrow_shares
        .checked_add(U256::from(MORPHO_VIRTUAL_SHARES))
        .ok_or(MathError::Overflow)?;
    Ok(mul_div_ceil(borrow_shares, num_assets, den_shares)?)
}

/// Converts Morpho Blue `borrowShares` to `borrowAssets` rounding **DOWN** (exact `SharesMathLib.toAssetsDown`).
/// Used to mirror Morpho Blue's downward seize calculation in `liquidate(..., seizedAssets=0, repaidShares, ...)`.
pub fn morpho_borrow_shares_to_assets_down(
    borrow_shares: U256,
    total_borrow_assets: U256,
    total_borrow_shares: U256,
) -> Result<U256, LendingMathError> {
    if borrow_shares.is_zero() {
        return Ok(U256::ZERO);
    }
    let num_assets = total_borrow_assets
        .checked_add(U256::from(MORPHO_VIRTUAL_ASSETS))
        .ok_or(MathError::Overflow)?;
    let den_shares = total_borrow_shares
        .checked_add(U256::from(MORPHO_VIRTUAL_SHARES))
        .ok_or(MathError::Overflow)?;
    Ok(mul_div_floor(borrow_shares, num_assets, den_shares)?)
}

/// Computes conservative `minSeizedCollateral` for a Morpho Blue share-based liquidation (`repaidShares`)
/// mirroring Morpho's exact downward share-to-assets & seize math, minus `max(min_tolerance_wei, ceil(seized * tolerance_bps / 10_000))`
/// so 1-wei interest or division rounding never reverts on-chain (H-H).
#[allow(clippy::too_many_arguments)]
pub fn morpho_min_seized_collateral_down(
    repaid_shares: U256,
    total_borrow_assets: U256,
    total_borrow_shares: U256,
    oracle_price_e36: U256,
    lltv_wad: U256,
    tolerance_bps: u32,
    min_tolerance_wei: U256,
) -> Result<U256, LendingMathError> {
    if tolerance_bps >= BPS_DENOM_U32 {
        return Err(LendingMathError::InvalidSlippageBps {
            slippage_bps: tolerance_bps,
        });
    }
    if oracle_price_e36.is_zero() {
        return Err(LendingMathError::ZeroOraclePrice);
    }
    if repaid_shares.is_zero() {
        return Ok(U256::ZERO);
    }
    let repaid_assets_down = morpho_borrow_shares_to_assets_down(
        repaid_shares,
        total_borrow_assets,
        total_borrow_shares,
    )?;
    let lif_wad = morpho_lif_wad(lltv_wad)?;
    let seized_quoted_down = mul_div_floor(repaid_assets_down, lif_wad, wad_u256())?;
    let seized_down = mul_div_floor(
        seized_quoted_down,
        morpho_oracle_price_scale(),
        oracle_price_e36,
    )?;
    let bps_tol = mul_div_ceil(
        seized_down,
        U256::from(tolerance_bps),
        U256::from(BPS_DENOM_U32),
    )?;
    let tol = bps_tol.max(min_tolerance_wei);
    Ok(seized_down.saturating_sub(tol))
}

/// Converts Morpho Blue `borrowAssets` to `borrowShares` rounding **DOWN** (exact `SharesMathLib.toSharesDown`).
/// Used when collateral caps a partial share liquidation so seized collateral never overflows borrower balance.
pub fn morpho_assets_to_borrow_shares_down(
    assets: U256,
    total_borrow_assets: U256,
    total_borrow_shares: U256,
) -> Result<U256, LendingMathError> {
    if assets.is_zero() {
        return Ok(U256::ZERO);
    }
    let num_shares = total_borrow_shares
        .checked_add(U256::from(MORPHO_VIRTUAL_SHARES))
        .ok_or(MathError::Overflow)?;
    let den_assets = total_borrow_assets
        .checked_add(U256::from(MORPHO_VIRTUAL_ASSETS))
        .ok_or(MathError::Overflow)?;
    Ok(mul_div_floor(assets, num_shares, den_assets)?)
}

/// Exact Morpho Blue repayment for a seize-by-assets liquidation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MorphoSeizeByAssetsRepay {
    /// Borrow shares Morpho burns from the borrower (`toSharesUp`).
    pub repaid_shares: U256,
    /// Loan-token amount Morpho pulls from the liquidator (`toAssetsUp(repaid_shares)`).
    pub repaid_assets: U256,
}

/// Mirrors Morpho Blue `liquidate(marketParams, borrower, seizedAssets > 0, 0, data)`:
/// `repaidShares = toSharesUp(wDivUp(mulDivUp(seizedAssets, price, 1e36), LIF))` and
/// `repaidAssets = toAssetsUp(repaidShares)`.
///
/// Used for collateral-capped positions (collateral worth less than `debt * LIF`), where
/// liquidating the full share balance would seize more collateral than exists and revert (H-H b).
pub fn morpho_repay_for_seized_assets(
    seized_assets: U256,
    total_borrow_assets: U256,
    total_borrow_shares: U256,
    oracle_price_e36: U256,
    lltv_wad: U256,
) -> Result<MorphoSeizeByAssetsRepay, LendingMathError> {
    if oracle_price_e36.is_zero() {
        return Err(LendingMathError::ZeroOraclePrice);
    }
    let lif_wad = morpho_lif_wad(lltv_wad)?;
    let seized_quoted_up =
        mul_div_ceil(seized_assets, oracle_price_e36, morpho_oracle_price_scale())?;
    let repaid_assets_quoted_up = mul_div_ceil(seized_quoted_up, wad_u256(), lif_wad)?;
    let shares_num = total_borrow_shares
        .checked_add(U256::from(MORPHO_VIRTUAL_SHARES))
        .ok_or(MathError::Overflow)?;
    let assets_den = total_borrow_assets
        .checked_add(U256::from(MORPHO_VIRTUAL_ASSETS))
        .ok_or(MathError::Overflow)?;
    let repaid_shares = mul_div_ceil(repaid_assets_quoted_up, shares_num, assets_den)?;
    let repaid_assets =
        morpho_borrow_shares_to_assets_up(repaid_shares, total_borrow_assets, total_borrow_shares)?;
    Ok(MorphoSeizeByAssetsRepay {
        repaid_shares,
        repaid_assets,
    })
}

/// Converts Euler v2 collateral asset units into collateral-vault ERC-4626 shares rounded **DOWN**,
/// using an on-chain `collateralVault.convertToShares(unit_scale)` exchange rate (`shares_per_unit`).
pub fn euler_convert_assets_to_shares_down(
    assets: U256,
    shares_per_unit: U256,
    unit_scale: U256,
) -> Result<U256, LendingMathError> {
    if shares_per_unit.is_zero() || unit_scale.is_zero() {
        return Err(LendingMathError::InvalidShareConversionRate);
    }
    if assets.is_zero() {
        return Ok(U256::ZERO);
    }
    Ok(mul_div_floor(assets, shares_per_unit, unit_scale)?)
}

/// Converts Euler v2 collateral-vault shares (the unit of `checkLiquidation().maxYield`) into
/// collateral asset units rounded **DOWN**, using the same `convertToShares(unit_scale)` rate.
pub fn euler_convert_shares_to_assets_down(
    shares: U256,
    shares_per_unit: U256,
    unit_scale: U256,
) -> Result<U256, LendingMathError> {
    if shares_per_unit.is_zero() || unit_scale.is_zero() {
        return Err(LendingMathError::InvalidShareConversionRate);
    }
    if shares.is_zero() {
        return Ok(U256::ZERO);
    }
    Ok(mul_div_floor(shares, unit_scale, shares_per_unit)?)
}

/// Computes Morpho Blue position health factor in WAD (`1e18`; `< 1e18` is liquidatable).
///
/// `max_borrow = floor(floor(collateral_raw * oracle_price_e36 / 1e36) * lltv_wad / 1e18)`
/// `health_factor_wad = floor(max_borrow * 1e18 / debt_raw)`.
pub fn morpho_health_factor_wad(
    collateral_raw: U256,
    debt_raw: U256,
    oracle_price_e36: U256,
    lltv_wad: U256,
) -> Result<U256, LendingMathError> {
    let wad = wad_u256();
    if lltv_wad >= wad {
        return Err(LendingMathError::InvalidLltv { lltv_wad });
    }
    if oracle_price_e36.is_zero() {
        return Err(LendingMathError::ZeroOraclePrice);
    }
    if debt_raw.is_zero() {
        return Ok(U256::MAX);
    }
    let collateral_in_loan = mul_div_floor(
        collateral_raw,
        oracle_price_e36,
        morpho_oracle_price_scale(),
    )?;
    let max_borrow = mul_div_floor(collateral_in_loan, lltv_wad, wad)?;
    Ok(mul_div_floor(max_borrow, wad, debt_raw)?)
}

/// Output of Morpho Blue liquidation sizing calculation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MorphoLiquidationQuote {
    pub health_factor_wad: U256,
    pub lif_wad: U256,
    pub lif_bonus_bps: u32,
    pub repay_assets_raw: U256,
    pub seized_collateral_raw: U256,
    pub collateral_value_in_loan_raw: U256,
    /// True if total borrower collateral is worth strictly less than `debt_raw` at oracle price.
    pub is_insolvent_bad_debt: bool,
    /// True if ideal LIF seize exceeded borrower's collateral balance.
    pub collateral_capped: bool,
}

/// Computes exact Morpho Blue liquidation repay & seize amounts in raw token units.
///
/// Fails loudly with [`LendingMathError::PositionHealthy`] if `HF >= 1e18`.
pub fn morpho_liquidation_quote(
    collateral_raw: U256,
    debt_raw: U256,
    oracle_price_e36: U256,
    lltv_wad: U256,
) -> Result<MorphoLiquidationQuote, LendingMathError> {
    let wad = wad_u256();
    let scale = morpho_oracle_price_scale();
    let health_factor_wad =
        morpho_health_factor_wad(collateral_raw, debt_raw, oracle_price_e36, lltv_wad)?;
    if health_factor_wad >= wad {
        return Err(LendingMathError::PositionHealthy { health_factor_wad });
    }
    let lif_wad = morpho_lif_wad(lltv_wad)?;
    let lif_bonus_bps = morpho_lif_bonus_bps(lltv_wad)?;

    let collateral_value_in_loan_raw = mul_div_floor(collateral_raw, oracle_price_e36, scale)?;
    let is_insolvent_bad_debt = collateral_value_in_loan_raw < debt_raw;

    // Exact Morpho order: `seizedAssetsQuoted = wMulDown(repaidAssets, lif)`
    // then `idealSeized = mulDivDown(seizedAssetsQuoted, ORACLE_PRICE_SCALE, oraclePrice)`.
    let repaid_with_lif = mul_div_floor(debt_raw, lif_wad, wad)?;
    let ideal_seized = mul_div_floor(repaid_with_lif, scale, oracle_price_e36)?;

    if ideal_seized <= collateral_raw {
        Ok(MorphoLiquidationQuote {
            health_factor_wad,
            lif_wad,
            lif_bonus_bps,
            repay_assets_raw: debt_raw,
            seized_collateral_raw: ideal_seized,
            collateral_value_in_loan_raw,
            is_insolvent_bad_debt,
            collateral_capped: false,
        })
    } else {
        // Borrower collateral is insufficient to pay full LIF bonus on entire debt.
        // Compute conservative repay required to seize all collateral, or retain full debt if insolvent
        // so downstream bad-debt guard rejects insolvent traps cleanly.
        let repay_for_all_collat = if is_insolvent_bad_debt {
            debt_raw
        } else {
            mul_div_ceil(collateral_value_in_loan_raw, wad, lif_wad)?.min(debt_raw)
        };
        Ok(MorphoLiquidationQuote {
            health_factor_wad,
            lif_wad,
            lif_bonus_bps,
            repay_assets_raw: repay_for_all_collat,
            seized_collateral_raw: collateral_raw,
            collateral_value_in_loan_raw,
            is_insolvent_bad_debt,
            collateral_capped: true,
        })
    }
}

/// HyperLend (Aave v3) close factor in basis points (`0`, `5_000`, or `10_000`).
#[inline]
pub fn hyperlend_close_factor_bps(health_factor_wad: U256) -> u32 {
    if health_factor_wad >= wad_u256() {
        0
    } else if health_factor_wad < U256::from(HYPERLEND_CLOSE_FACTOR_HF_THRESHOLD_WAD_U128) {
        BPS_DENOM_U32
    } else {
        5_000
    }
}

/// HyperLend `flashLoanSimple` fee rounded conservatively **UP**.
#[inline]
pub fn hyperlend_flash_fee(amount: U256, premium_bps: u32) -> Result<U256, LendingMathError> {
    Ok(mul_div_ceil(
        amount,
        U256::from(premium_bps),
        U256::from(BPS_DENOM_U32),
    )?)
}

/// Decoded Aave v3 `ReserveConfigurationMap` fields the liquidator depends on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HyperLendReserveConfig {
    /// Liquidation bonus in Aave bps (`11_000` = 10% bonus).
    pub liquidation_bonus_bps: u32,
    pub decimals: u8,
    pub active: bool,
    pub frozen: bool,
    pub paused: bool,
    /// Share of the liquidation bonus sent to the treasury, in bps of the bonus (`1_000` = 10%).
    pub liquidation_protocol_fee_bps: u32,
}

impl HyperLendReserveConfig {
    /// Decodes the Aave v3 `ReserveConfiguration` bit layout (bonus bits 32-47, decimals 48-55,
    /// active 56, frozen 57, paused 60, liquidation protocol fee 152-167).
    pub fn decode(raw: U256) -> Self {
        let bits = |lo: usize, width: usize| -> u64 {
            let mask = (U256::from(1u64) << width) - U256::from(1u64);
            ((raw >> lo) & mask).to::<u64>()
        };
        Self {
            liquidation_bonus_bps: bits(32, 16) as u32,
            decimals: bits(48, 8) as u8,
            active: bits(56, 1) == 1,
            frozen: bits(57, 1) == 1,
            paused: bits(60, 1) == 1,
            liquidation_protocol_fee_bps: bits(152, 16) as u32,
        }
    }

    /// `true` if `liquidationCall` can seize this reserve as collateral right now.
    #[inline]
    pub fn liquidatable_collateral(&self) -> bool {
        self.active && !self.paused
    }
}

/// Aave v3 `PercentageMath.percentMul` (half-up, `10_000` = 100%).
fn aave_percent_mul(value: U256, percentage: u32) -> Result<U256, LendingMathError> {
    if value.is_zero() || percentage == 0 {
        return Ok(U256::ZERO);
    }
    let num = value
        .checked_mul(U256::from(percentage))
        .and_then(|v| v.checked_add(U256::from(BPS_DENOM_U32 / 2)))
        .ok_or(MathError::Overflow)?;
    Ok(num / U256::from(BPS_DENOM_U32))
}

/// Aave v3 `PercentageMath.percentDiv` (half-up, `10_000` = 100%).
fn aave_percent_div(value: U256, percentage: u32) -> Result<U256, LendingMathError> {
    if percentage == 0 {
        return Err(MathError::DivisionByZero.into());
    }
    let num = value
        .checked_mul(U256::from(BPS_DENOM_U32))
        .and_then(|v| v.checked_add(U256::from(percentage / 2)))
        .ok_or(MathError::Overflow)?;
    Ok(num / U256::from(percentage))
}

/// Output of HyperLend (Aave v3) liquidation sizing calculation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HyperLendLiquidationQuote {
    pub health_factor_wad: U256,
    pub close_factor_bps: u32,
    pub liq_bonus_bps: u32,
    pub debt_to_cover_raw: U256,
    /// Collateral the liquidator actually receives (net of the liquidation protocol fee).
    pub seized_collateral_raw: U256,
    /// Collateral HyperLend sends to its treasury out of the bonus.
    pub protocol_fee_collateral_raw: U256,
    pub is_insolvent_bad_debt: bool,
    pub collateral_capped: bool,
}

/// Computes HyperLend (Aave v3) liquidation `debt_to_cover` and the collateral the liquidator
/// receives, mirroring `LiquidationLogic._calculateAvailableCollateralToLiquidate` exactly
/// (including the liquidation protocol fee, verified against a live HyperEVM fork liquidation).
///
/// `collateral_raw` / `debt_raw` are the borrower's balances in THIS collateral and debt reserve
/// (aToken balance and variable+stable debt), not account-wide totals. `liq_bonus_bps` follows
/// Aave convention (`11_000` = 10% bonus); `liquidation_protocol_fee_bps` is the treasury share
/// of that bonus (`1_000` = 10% of the bonus).
#[allow(clippy::too_many_arguments)]
pub fn hyperlend_liquidation_quote(
    collateral_raw: U256,
    debt_raw: U256,
    collateral_decimals: u8,
    debt_decimals: u8,
    collateral_price_e8: i64,
    debt_price_e8: i64,
    liq_bonus_bps: u32,
    liquidation_protocol_fee_bps: u32,
    health_factor_wad: U256,
) -> Result<HyperLendLiquidationQuote, LendingMathError> {
    if collateral_price_e8 <= 0 || debt_price_e8 <= 0 {
        return Err(LendingMathError::ZeroOraclePrice);
    }
    if liq_bonus_bps < BPS_DENOM_U32 {
        return Err(LendingMathError::InvalidLiquidationBonus {
            bonus_bps: liq_bonus_bps,
        });
    }
    if liquidation_protocol_fee_bps > BPS_DENOM_U32 {
        return Err(LendingMathError::InvalidSlippageBps {
            slippage_bps: liquidation_protocol_fee_bps,
        });
    }
    let close_factor_bps = hyperlend_close_factor_bps(health_factor_wad);
    if close_factor_bps == 0 {
        return Err(LendingMathError::PositionHealthy { health_factor_wad });
    }

    // Floor (Aave rounds half-up), so we never ask for more than the close factor allows.
    let max_debt_to_cover = mul_div_floor(
        debt_raw,
        U256::from(close_factor_bps),
        U256::from(BPS_DENOM_U32),
    )?;
    if max_debt_to_cover.is_zero() {
        return Err(MathError::InsufficientLiquidity.into());
    }

    let collat_unit = pow10_u256(collateral_decimals)?;
    let debt_unit = pow10_u256(debt_decimals)?;
    let debt_px = U256::from(debt_price_e8 as u64);
    let collat_px = U256::from(collateral_price_e8 as u64);

    let collat_usd =
        RawAmount(collateral_raw).to_usd_e8_floor(collateral_decimals, collateral_price_e8)?;
    let debt_cover_usd =
        RawAmount(max_debt_to_cover).to_usd_e8_ceil(debt_decimals, debt_price_e8)?;
    let is_insolvent_bad_debt = collat_usd < debt_cover_usd;

    // baseCollateral = debtPrice * debtToCover * collateralUnit / (collateralPrice * debtUnit)
    let base_num = U512::from(debt_px)
        .checked_mul(U512::from(max_debt_to_cover))
        .and_then(|v| v.checked_mul(U512::from(collat_unit)))
        .ok_or(MathError::Overflow)?;
    let base_den = U512::from(collat_px)
        .checked_mul(U512::from(debt_unit))
        .ok_or(MathError::Overflow)?;
    let base_collateral = u512_to_u256(base_num / base_den)?;
    let max_collateral = aave_percent_mul(base_collateral, liq_bonus_bps)?;

    let (collateral_amount, debt_to_cover_raw, collateral_capped) =
        if max_collateral > collateral_raw {
            // debtAmountNeeded = percentDiv(collateralPrice * collateral * debtUnit / (debtPrice * collateralUnit), bonus)
            let num = U512::from(collat_px)
                .checked_mul(U512::from(collateral_raw))
                .and_then(|v| v.checked_mul(U512::from(debt_unit)))
                .ok_or(MathError::Overflow)?;
            let den = U512::from(debt_px)
                .checked_mul(U512::from(collat_unit))
                .ok_or(MathError::Overflow)?;
            let debt_needed = aave_percent_div(u512_to_u256(num / den)?, liq_bonus_bps)?;
            (collateral_raw, debt_needed, true)
        } else {
            (max_collateral, max_debt_to_cover, false)
        };

    let protocol_fee_collateral_raw = if liquidation_protocol_fee_bps == 0 {
        U256::ZERO
    } else {
        let bonus_collateral = collateral_amount
            .checked_sub(aave_percent_div(collateral_amount, liq_bonus_bps)?)
            .ok_or(MathError::Underflow)?;
        aave_percent_mul(bonus_collateral, liquidation_protocol_fee_bps)?
    };
    let seized_collateral_raw = collateral_amount
        .checked_sub(protocol_fee_collateral_raw)
        .ok_or(MathError::Underflow)?;

    Ok(HyperLendLiquidationQuote {
        health_factor_wad,
        close_factor_bps,
        liq_bonus_bps,
        debt_to_cover_raw,
        seized_collateral_raw,
        protocol_fee_collateral_raw,
        is_insolvent_bad_debt,
        collateral_capped,
    })
}

/// Computes Euler v2 reverse Dutch auction liquidation discount in integer basis points.
///
/// Mirrors Euler v2 `Liquidation.sol`:
/// `discount = min(maxLiquidationDiscount, 1 - healthScore)`.
/// Fails loudly with [`LendingMathError::LiquidationsDisabled`] if `max_discount_bps == 0`.
pub fn euler_reverse_dutch_discount_bps(
    health_factor_wad: U256,
    max_discount_bps: u32,
) -> Result<u32, LendingMathError> {
    if max_discount_bps >= BPS_DENOM_U32 {
        return Err(LendingMathError::InvalidMaxDiscount { max_discount_bps });
    }
    if max_discount_bps == 0 {
        return Err(LendingMathError::LiquidationsDisabled);
    }
    let wad = wad_u256();
    if health_factor_wad >= wad {
        return Err(LendingMathError::PositionHealthy { health_factor_wad });
    }
    let shortfall_wad = wad
        .checked_sub(health_factor_wad)
        .ok_or(MathError::Underflow)?;
    let raw_discount_bps = mul_div_floor(shortfall_wad, U256::from(BPS_DENOM_U32), wad)?;
    let raw_u32 = u32::try_from(raw_discount_bps).map_err(|_| MathError::Overflow)?;
    Ok(raw_u32.min(max_discount_bps))
}

/// Output of Euler v2 reverse Dutch auction liquidation sizing calculation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EulerLiquidationQuote {
    pub health_factor_wad: U256,
    pub discount_bps: u32,
    pub repay_assets_raw: U256,
    pub seized_collateral_raw: U256,
    pub is_insolvent_bad_debt: bool,
    pub collateral_capped: bool,
}

/// Computes exact Euler v2 reverse Dutch auction liquidation repay & seized collateral amounts.
///
/// If on-chain `checkLiquidation()` `(maxRepay, maxYield)` values are available, pass them via
/// `onchain_check`; otherwise the exact reverse Dutch formula `seized = repay / (1 - discount)`
/// is evaluated in 512-bit integer arithmetic.
#[allow(clippy::too_many_arguments)]
pub fn euler_liquidation_quote(
    collateral_raw: U256,
    debt_raw: U256,
    collateral_decimals: u8,
    debt_decimals: u8,
    collateral_price_e8: i64,
    debt_price_e8: i64,
    health_factor_wad: U256,
    max_discount_bps: u32,
    onchain_check: Option<(U256, U256)>,
) -> Result<EulerLiquidationQuote, LendingMathError> {
    if collateral_price_e8 <= 0 || debt_price_e8 <= 0 {
        return Err(LendingMathError::ZeroOraclePrice);
    }
    let discount_bps = euler_reverse_dutch_discount_bps(health_factor_wad, max_discount_bps)?;

    if let Some((max_repay, max_yield)) = onchain_check {
        if max_repay.is_zero() || max_yield.is_zero() {
            return Err(MathError::InsufficientLiquidity.into());
        }
        let collat_usd =
            RawAmount(max_yield).to_usd_e8_floor(collateral_decimals, collateral_price_e8)?;
        let debt_usd = RawAmount(max_repay).to_usd_e8_ceil(debt_decimals, debt_price_e8)?;
        return Ok(EulerLiquidationQuote {
            health_factor_wad,
            discount_bps,
            repay_assets_raw: max_repay,
            seized_collateral_raw: max_yield,
            is_insolvent_bad_debt: collat_usd < debt_usd,
            collateral_capped: max_yield >= collateral_raw,
        });
    }

    if debt_raw.is_zero() {
        return Err(MathError::InsufficientLiquidity.into());
    }

    let collat_scale = pow10_u256(collateral_decimals)?;
    let debt_scale = pow10_u256(debt_decimals)?;
    let debt_px = U256::from(debt_price_e8 as u64);
    let collat_px = U256::from(collateral_price_e8 as u64);
    let denom_factor = BPS_DENOM_U32 - discount_bps; // > 0 guaranteed by discount_bps < 10_000

    let collat_usd =
        RawAmount(collateral_raw).to_usd_e8_floor(collateral_decimals, collateral_price_e8)?;
    let debt_usd = RawAmount(debt_raw).to_usd_e8_ceil(debt_decimals, debt_price_e8)?;
    let is_insolvent_bad_debt = collat_usd < debt_usd;

    // seized = floor(debt_raw * debt_px * 10^collat_dec * 10_000 / (collat_px * 10^debt_dec * (10_000 - discount_bps)))
    let num = U512::from(debt_raw)
        .checked_mul(U512::from(debt_px))
        .and_then(|v| v.checked_mul(U512::from(collat_scale)))
        .and_then(|v| v.checked_mul(U512::from(BPS_DENOM_U32 as u64)))
        .ok_or(MathError::Overflow)?;
    let den = U512::from(collat_px)
        .checked_mul(U512::from(debt_scale))
        .and_then(|v| v.checked_mul(U512::from(denom_factor as u64)))
        .ok_or(MathError::Overflow)?;
    let ideal_seized = u512_to_u256(num / den)?;

    if ideal_seized <= collateral_raw {
        Ok(EulerLiquidationQuote {
            health_factor_wad,
            discount_bps,
            repay_assets_raw: debt_raw,
            seized_collateral_raw: ideal_seized,
            is_insolvent_bad_debt,
            collateral_capped: false,
        })
    } else {
        let repay_assets_raw = if is_insolvent_bad_debt {
            debt_raw
        } else {
            let rev_num = U512::from(collateral_raw)
                .checked_mul(U512::from(collat_px))
                .and_then(|v| v.checked_mul(U512::from(debt_scale)))
                .and_then(|v| v.checked_mul(U512::from(denom_factor as u64)))
                .ok_or(MathError::Overflow)?;
            let rev_den = U512::from(debt_px)
                .checked_mul(U512::from(collat_scale))
                .and_then(|v| v.checked_mul(U512::from(BPS_DENOM_U32 as u64)))
                .ok_or(MathError::Overflow)?;
            let q = rev_num / rev_den;
            let rem = rev_num % rev_den;
            let rounded = if rem.is_zero() {
                q
            } else {
                q.checked_add(U512::from(1u64)).ok_or(MathError::Overflow)?
            };
            u512_to_u256(rounded)?.min(debt_raw)
        };
        Ok(EulerLiquidationQuote {
            health_factor_wad,
            discount_bps,
            repay_assets_raw,
            seized_collateral_raw: collateral_raw,
            is_insolvent_bad_debt,
            collateral_capped: true,
        })
    }
}

/// Complete hop specification pairing on-chain pool routing metadata with exact AMM math state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnwindHopSpec {
    pub pool: Address,
    pub token_in: Address,
    pub token_out: Address,
    pub fee_ppm: u32,
    pub zero_for_one: bool,
    pub pool_kind: UnwindPoolKind,
    pub math_hop: PoolHop,
}

impl UnwindHopSpec {
    /// Converts into Solidity ABI [`SwapHop`] for `IFlashLiquidator`, using checked `uint24`
    /// conversion so invalid fee config values fail loudly instead of panicking.
    pub fn to_sol_hop(&self) -> Result<SwapHop, LendingMathError> {
        if self.fee_ppm >= FEE_PPM_DENOM {
            return Err(LendingMathError::InvalidFeePpm {
                fee_ppm: self.fee_ppm,
            });
        }
        let fee_u24 = alloy_primitives::aliases::U24::try_from(self.fee_ppm).map_err(|_| {
            LendingMathError::InvalidFeePpm {
                fee_ppm: self.fee_ppm,
            }
        })?;
        Ok(SwapHop {
            pool: self.pool,
            tokenIn: self.token_in,
            tokenOut: self.token_out,
            feePpm: fee_u24,
            zeroForOne: self.zero_for_one,
            poolKind: self.pool_kind.as_u8(),
        })
    }
}

/// Exact integer unwind plan and profit breakdown after flash-loan fee and gas.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnwindProfitPlan {
    pub seized_collateral_raw: U256,
    /// Modelled unwind output AFTER the single-tick haircut; every profit check uses this value.
    pub expected_out_debt_raw: U256,
    /// `expected_out_debt_raw` less the slippage collar (`slippage_collar_bps`).
    pub min_out_debt_raw: U256,
    pub debt_to_repay_raw: U256,
    pub flash_fee_raw: U256,
    pub min_profit_debt_raw: U256,
    pub expected_net_profit_debt_raw: U256,
    pub debt_notional_usd_e8: UsdE8,
    pub gross_profit_usd_e8: UsdE8,
    pub flash_fee_usd_e8: UsdE8,
    pub gas_cost_usd_e8: UsdE8,
    pub net_profit_usd_e8: UsdE8,
    /// Slippage collar below `expected_out_debt_raw` (always the configured `slippage_buffer_bps`,
    /// so the intent's declared slippage stays within the risk guard's `max_slippage_bps`).
    pub slippage_collar_bps: u32,
    /// Model-error haircut already taken off `expected_out_debt_raw` because a V3/Algebra hop moved
    /// sqrtPrice more than `UNIV3_SINGLE_TICK_WARN_SQRT_DELTA_BPS` (single-tick constant-`L` math
    /// may overstate output once the swap crosses initialized ticks).
    pub single_tick_haircut_bps: u32,
    /// Maximum sqrt-price impact (bps) observed across any UniV3/Algebra hop in this unwind.
    pub max_v3_sqrt_delta_bps: u32,
}

/// Parameters for [`plan_liquidation_unwind`].
#[derive(Debug, Clone, Copy)]
pub struct UnwindPlanParams {
    pub collateral_token: Address,
    pub debt_token: Address,
    pub debt_decimals: u8,
    pub debt_price_usd_e8: i64,
    pub seized_collateral_raw: U256,
    pub debt_to_repay_raw: U256,
    pub flash_fee_bps: u32,
    pub slippage_buffer_bps: u32,
    pub min_profit_debt_raw: U256,
    pub gas_limit: u64,
    pub base_fee_wei: Wei,
    pub max_fee_per_gas: Wei,
    pub max_priority_fee_per_gas: Wei,
    pub l1_data_fee_wei: Wei,
    pub native_price_usd_e8: i64,
}

/// Simulates a multi-hop V3/Algebra/V2 collateral unwind in pure `U256` math and enforces exact
/// bad-debt rejection (`unwind_out_raw >= debt_to_repay + flash_fee + min_profit_raw`) and
/// conservative integer profit-after-flash-fee-and-gas calculation.
///
/// # Single-Tick Uniswap V3 / Algebra Liquidity Bound
/// Uniswap V3 / Algebra hops are quoted with constant active liquidity `L` (single-tick model).
/// For large swaps that move `sqrtPriceX96` across initialized tick boundaries, single-tick math
/// can overstate output if neighboring ticks hold less liquidity. Therefore this planner:
/// 1. Rejects loudly with [`LendingMathError::SingleTickLiquidityExceeded`] whenever any V3/Algebra
///    hop moves `sqrtPriceX96` by more than [`UNIV3_SINGLE_TICK_MAX_SQRT_DELTA_BPS`] (`250 bps`).
/// 2. Between [`UNIV3_SINGLE_TICK_WARN_SQRT_DELTA_BPS`] (`50 bps`) and that ceiling, haircuts the
///    modelled output by `sqrt_delta_bps - 50` before any profit check. This is a model-error
///    discount on the estimate, not a wider slippage tolerance: the declared collar stays at the
///    configured `slippage_buffer_bps`, so these unwinds still pass the risk guard's
///    `max_slippage_bps` (M16: the old design widened the collar to 80–280 bps, which the
///    30 bps guard always rejected).
pub fn plan_liquidation_unwind(
    params: &UnwindPlanParams,
    hops: &[UnwindHopSpec],
) -> Result<UnwindProfitPlan, LendingMathError> {
    if params.slippage_buffer_bps >= BPS_DENOM_U32 {
        return Err(LendingMathError::InvalidSlippageBps {
            slippage_bps: params.slippage_buffer_bps,
        });
    }
    if params.debt_price_usd_e8 <= 0 || params.native_price_usd_e8 <= 0 {
        return Err(LendingMathError::ZeroOraclePrice);
    }

    let mut extra_tick_slippage_bps: u32 = 0;
    let mut max_v3_sqrt_delta_bps: u32 = 0;

    let expected_out_debt_raw = if params.collateral_token == params.debt_token && hops.is_empty() {
        params.seized_collateral_raw
    } else if hops.is_empty() {
        return Err(LendingMathError::MissingUnwindRoute {
            collateral: params.collateral_token,
            debt: params.debt_token,
        });
    } else {
        if params.seized_collateral_raw.is_zero() {
            return Err(MathError::InsufficientLiquidity.into());
        }
        let mut current = params.seized_collateral_raw;
        for hop in hops {
            current = match hop.math_hop {
                PoolHop::UniV2 {
                    reserve_in,
                    reserve_out,
                    fee_ppm,
                } => univ2_get_amount_out_ppm(current, reserve_in, reserve_out, fee_ppm)?,
                PoolHop::UniV3SingleTick {
                    sqrt_price_x96,
                    liquidity,
                    fee_ppm,
                    zero_for_one,
                } => {
                    let q = univ3_quote_exact_in_single_tick(
                        current,
                        sqrt_price_x96,
                        liquidity,
                        fee_ppm,
                        zero_for_one,
                    )?;
                    let sqrt_delta = sqrt_price_x96.abs_diff(q.sqrt_price_after_x96);
                    let delta_bps_u256 =
                        mul_div_ceil(sqrt_delta, U256::from(BPS_DENOM_U32), sqrt_price_x96)?;
                    let sqrt_delta_bps = u32::try_from(delta_bps_u256).unwrap_or(u32::MAX);
                    max_v3_sqrt_delta_bps = max_v3_sqrt_delta_bps.max(sqrt_delta_bps);
                    if sqrt_delta_bps > UNIV3_SINGLE_TICK_MAX_SQRT_DELTA_BPS {
                        return Err(LendingMathError::SingleTickLiquidityExceeded {
                            pool: hop.pool,
                            sqrt_delta_bps,
                            max_sqrt_delta_bps: UNIV3_SINGLE_TICK_MAX_SQRT_DELTA_BPS,
                        });
                    }
                    if sqrt_delta_bps > UNIV3_SINGLE_TICK_WARN_SQRT_DELTA_BPS {
                        extra_tick_slippage_bps = extra_tick_slippage_bps
                            .saturating_add(sqrt_delta_bps - UNIV3_SINGLE_TICK_WARN_SQRT_DELTA_BPS);
                    }
                    q.amount_out
                }
            };
            if current.is_zero() {
                break;
            }
        }
        current
    };

    if extra_tick_slippage_bps >= BPS_DENOM_U32 {
        return Err(LendingMathError::InvalidSlippageBps {
            slippage_bps: extra_tick_slippage_bps,
        });
    }
    let expected_out_debt_raw = mul_div_floor(
        expected_out_debt_raw,
        U256::from(BPS_DENOM_U32 - extra_tick_slippage_bps),
        U256::from(BPS_DENOM_U32),
    )?;

    let flash_fee_raw = mul_div_ceil(
        params.debt_to_repay_raw,
        U256::from(params.flash_fee_bps),
        U256::from(BPS_DENOM_U32),
    )?;

    let required_min_out = params
        .debt_to_repay_raw
        .checked_add(flash_fee_raw)
        .and_then(|v| v.checked_add(params.min_profit_debt_raw))
        .ok_or(MathError::Overflow)?;

    // Strict bad-debt & profitability rejection in native debt units.
    if expected_out_debt_raw < required_min_out {
        return Err(LendingMathError::BadDebtOrUnprofitable {
            expected_out: expected_out_debt_raw,
            required: required_min_out,
        });
    }

    let retain_bps = BPS_DENOM_U32 - params.slippage_buffer_bps;
    let min_out_debt_raw = mul_div_floor(
        expected_out_debt_raw,
        U256::from(retain_bps),
        U256::from(BPS_DENOM_U32),
    )?;
    if min_out_debt_raw < required_min_out {
        return Err(LendingMathError::SlippageErodesProfit {
            min_out: min_out_debt_raw,
            required: required_min_out,
        });
    }

    // Gross profit in debt token before flash fee and gas.
    let gross_profit_debt_raw = expected_out_debt_raw
        .checked_sub(params.debt_to_repay_raw)
        .ok_or(MathError::Underflow)?;
    let expected_net_profit_debt_raw = gross_profit_debt_raw
        .checked_sub(flash_fee_raw)
        .ok_or(MathError::Underflow)?;

    // Conservative USD conversions: proceeds/notional FLOOR, fees/gas CEIL.
    let debt_notional_usd_e8 = RawAmount(params.debt_to_repay_raw)
        .to_usd_e8_floor(params.debt_decimals, params.debt_price_usd_e8)?;
    let gross_profit_usd_e8 = RawAmount(gross_profit_debt_raw)
        .to_usd_e8_floor(params.debt_decimals, params.debt_price_usd_e8)?;
    let flash_fee_usd_e8 =
        RawAmount(flash_fee_raw).to_usd_e8_ceil(params.debt_decimals, params.debt_price_usd_e8)?;
    let gas_cost_usd_e8 = calculate_tx_gas_cost_usd_e8(
        params.gas_limit,
        params.base_fee_wei,
        params.max_fee_per_gas,
        params.max_priority_fee_per_gas,
        params.l1_data_fee_wei,
        params.native_price_usd_e8,
    )?;

    let net_profit_usd_e8 = gross_profit_usd_e8
        .checked_sub(flash_fee_usd_e8)?
        .checked_sub(gas_cost_usd_e8)?;

    Ok(UnwindProfitPlan {
        seized_collateral_raw: params.seized_collateral_raw,
        expected_out_debt_raw,
        min_out_debt_raw,
        debt_to_repay_raw: params.debt_to_repay_raw,
        flash_fee_raw,
        min_profit_debt_raw: params.min_profit_debt_raw,
        expected_net_profit_debt_raw,
        debt_notional_usd_e8,
        gross_profit_usd_e8,
        flash_fee_usd_e8,
        gas_cost_usd_e8,
        net_profit_usd_e8,
        slippage_collar_bps: params.slippage_buffer_bps,
        single_tick_haircut_bps: extra_tick_slippage_bps,
        max_v3_sqrt_delta_bps,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_primitives::b256;
    use alloy_sol_types::SolEvent;

    #[test]
    fn verified_onchain_selectors_and_event_topics_match_wave2_audit() {
        // Morpho Blue (HyperEVM & Monad)
        assert_eq!(
            IMorphoBlue::liquidateCall::SELECTOR,
            [0xd8, 0xea, 0xbc, 0xb8]
        );
        assert_eq!(
            IMorphoBlue::flashLoanCall::SELECTOR,
            [0xe0, 0x23, 0x2b, 0x42]
        );
        assert_eq!(
            IMorphoBlue::positionCall::SELECTOR,
            [0x93, 0xc5, 0x20, 0x62]
        );
        assert_eq!(IMorphoBlue::marketCall::SELECTOR, [0x5c, 0x60, 0xe3, 0x9a]);
        assert_eq!(
            IMorphoBlue::idToMarketParamsCall::SELECTOR,
            [0x2c, 0x3c, 0x91, 0x57]
        );
        assert_eq!(
            IMorphoBlue::Liquidate::SIGNATURE_HASH,
            b256!("a4946ede45d0c6f06a0f5ce92c9ad3b4751452d2fe0e25010783bcab57a67e41")
        );

        // HyperLend Pool (HyperEVM)
        assert_eq!(
            IHyperLendPool::liquidationCallCall::SELECTOR,
            [0x00, 0xa7, 0x18, 0xa9]
        );
        assert_eq!(
            IHyperLendPool::flashLoanSimpleCall::SELECTOR,
            [0x42, 0xb0, 0xb7, 0x7c]
        );
        assert_eq!(
            IHyperLendPool::getUserAccountDataCall::SELECTOR,
            [0xbf, 0x92, 0x85, 0x7c]
        );
        assert_eq!(
            IHyperLendPool::getReserveDataCall::SELECTOR,
            [0x35, 0xea, 0x6a, 0x75]
        );
        assert_eq!(
            IHyperLendPool::LiquidationCall::SIGNATURE_HASH,
            b256!("e413a321e8681d831f4dbccbca790d2952b56f977908e45be37335533e005286")
        );

        // Euler v2 EVC & EVault (Monad)
        assert_eq!(
            IEulerEvc::enableControllerCall::SELECTOR,
            [0xc3, 0x68, 0x51, 0x6c]
        );
        assert_eq!(IEulerEvc::batchCall::SELECTOR, [0xc1, 0x6a, 0xe7, 0xa4]);
        assert_eq!(
            IEulerVault::checkLiquidationCall::SELECTOR,
            [0x88, 0xaa, 0x6f, 0x12]
        );
        assert_eq!(
            IEulerVault::liquidateCall::SELECTOR,
            [0xc1, 0x34, 0x25, 0x74]
        );
        assert_eq!(
            IEulerVault::convertToSharesCall::SELECTOR,
            [0xc6, 0xe6, 0xf5, 0x92]
        );
        assert_eq!(
            IEulerVault::Liquidate::SIGNATURE_HASH,
            b256!("8246cc71ab01533b5bebc672a636df812f10637ad720797319d5741d5ebb3962")
        );

        // Borrower-discovery reads and log topics (`cast sig` / `cast keccak`, 2026-12-10).
        assert_eq!(
            IHyperLendPool::getConfigurationCall::SELECTOR,
            [0xc4, 0x4b, 0x11, 0xf7]
        );
        assert_eq!(
            IHyperLendDataProvider::getUserReserveDataCall::SELECTOR,
            [0x28, 0xdd, 0x2d, 0x01]
        );
        assert_eq!(
            IMorphoBlue::Borrow::SIGNATURE_HASH,
            b256!("570954540bed6b1304a87dfe815a5eda4a648f7097a16240dcd85c9b5fd42a43")
        );
        assert_eq!(
            IHyperLendPool::Borrow::SIGNATURE_HASH,
            b256!("b3d084820fb1a9decffb176436bd02558d15fac9b0ddfed8c465bc7359d7dce0")
        );
    }

    /// Real `globalState()` return of the HyperEVM kHYPE/WHYPE Algebra Integral pool
    /// (`0xa83d…a8d6`, block 53,480,946): six words, which the Algebra v1 binding cannot decode.
    #[test]
    fn algebra_integral_global_state_decodes_live_hyperevm_pool_bytes() {
        let live = alloy_primitives::hex::decode(concat!(
            "0000000000000000000000000000000000000000fc5d8557d6072759539d0ddf",
            "fffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffee1",
            "0000000000000000000000000000000000000000000000000000000000000064",
            "00000000000000000000000000000000000000000000000000000000000000c1",
            "00000000000000000000000000000000000000000000000000000000000003e8",
            "0000000000000000000000000000000000000000000000000000000000000001",
        ))
        .unwrap();
        let gs = IAlgebraIntegralPool::globalStateCall::abi_decode_returns(&live).unwrap();
        assert_eq!(gs.price.to_string(), "78103282271234412620998839775");
        assert_eq!(gs.tick.as_i32(), -287);
        assert_eq!(gs.lastFee, 100);
        assert_eq!(gs.communityFee, 1_000);
        assert!(gs.unlocked);
        assert!(crate::IAlgebraPool::globalStateCall::abi_decode_returns(&live).is_err());
    }

    /// Selectors of the compiled `contracts/FlashLiquidator.sol` (`forge inspect ... methodIdentifiers`).
    /// A struct-shape drift between the Rust `sol!` bindings and the contract changes these.
    #[test]
    fn flash_liquidator_selectors_match_compiled_contract() {
        assert_eq!(
            IFlashLiquidator::executeMorphoLiquidationCall::SELECTOR,
            [0xe3, 0x5b, 0x28, 0x4d]
        );
        assert_eq!(
            IFlashLiquidator::executeHyperLendLiquidationCall::SELECTOR,
            [0xcc, 0x44, 0x8e, 0x41]
        );
        assert_eq!(
            IFlashLiquidator::executeEulerLiquidationCall::SELECTOR,
            [0x54, 0xdd, 0xb3, 0xfe]
        );
        assert_eq!(
            IFlashLiquidator::withdrawTokenCall::SELECTOR,
            [0x01, 0xe3, 0x36, 0x67]
        );
        assert_eq!(
            IFlashLiquidator::withdrawNativeCall::SELECTOR,
            [0x07, 0xb1, 0x8b, 0xde]
        );
    }

    #[test]
    fn compute_morpho_market_id_matches_verified_hyperevm_markets() {
        let irm = address!("0xd4a426f010986dcad727e8dd6eed44ca4a9b7483");

        let khype_usdt0 = MarketParams {
            loanToken: HYPEREVM_TOKEN_USDT0,
            collateralToken: HYPEREVM_TOKEN_KHYPE,
            oracle: address!("0x5f5272eCaf3C9ef83697c7A0f560a8B8286108C7"),
            irm,
            lltv: U256::from(625_000_000_000_000_000u128),
        };
        assert_eq!(
            compute_morpho_market_id(&khype_usdt0),
            b256!("78f6b57d825ef01a5dc496ad1f426a6375c685047d07a30cd07ac5107ffc7976")
        );

        let khype_usdc = MarketParams {
            loanToken: HYPEREVM_TOKEN_USDC,
            collateralToken: HYPEREVM_TOKEN_KHYPE,
            oracle: address!("0x3939328B1Ca39683eF2C5EFBbEd14798F58c5283"),
            irm,
            lltv: U256::from(770_000_000_000_000_000u128),
        };
        assert_eq!(
            compute_morpho_market_id(&khype_usdc),
            b256!("96c47d3797394dd25e33f814216793a89d2e6edcc54d1dac3ab4c2b2d82a73b9")
        );
    }

    #[test]
    fn morpho_share_rounding_min_seized_tolerance_and_euler_share_conversions() {
        // Non-divisible ratio: 333 shares * (1000 + 1) / (1000 + 1_000_000) -> ceil rounds up.
        let total_assets = U256::from(10_000_000_000u64);
        let total_shares = U256::from(9_777_777_000_000_000u64);
        let borrow_shares = U256::from(1_234_567_890_123_456u64);
        let repay_up =
            morpho_borrow_shares_to_assets_up(borrow_shares, total_assets, total_shares).unwrap();

        // Downward share-to-assets & min_seized_collateral tolerance (H-H):
        let repay_down =
            morpho_borrow_shares_to_assets_down(borrow_shares, total_assets, total_shares).unwrap();
        assert!(repay_down <= repay_up);
        let oracle_e36 = U256::from(1_000_000_000_000_000_000_000_000_000_000_000_000u128);
        let lltv_wad = U256::from(770_000_000_000_000_000u128);
        let lif_wad = morpho_lif_wad(lltv_wad).unwrap();
        let exact_seized_down = mul_div_floor(
            mul_div_floor(repay_down, lif_wad, wad_u256()).unwrap(),
            morpho_oracle_price_scale(),
            oracle_e36,
        )
        .unwrap();
        let min_seized = morpho_min_seized_collateral_down(
            borrow_shares,
            total_assets,
            total_shares,
            oracle_e36,
            lltv_wad,
            MORPHO_MIN_SEIZED_TOLERANCE_BPS,
            U256::from(MORPHO_MIN_SEIZED_MIN_TOLERANCE_WEI),
        )
        .unwrap();
        assert!(min_seized + U256::from(MORPHO_MIN_SEIZED_MIN_TOLERANCE_WEI) <= exact_seized_down);
        assert!(min_seized > U256::ZERO);

        // Round-trip shares -> assets_up -> shares_down never exceeds original borrow_shares.
        let shares_down =
            morpho_assets_to_borrow_shares_down(repay_up, total_assets, total_shares).unwrap();
        assert!(shares_down >= borrow_shares);

        // Euler convertToShares rounds strictly DOWN when 1 share > 1 asset (e.g., 0.92 shares/asset).
        let unit = wad_u256();
        let shares_per_unit = U256::from(920_000_000_000_000_000u128);
        let assets = U256::from(1_000_000_000_000_000_003u128);
        let min_shares =
            euler_convert_assets_to_shares_down(assets, shares_per_unit, unit).unwrap();
        assert_eq!(min_shares, U256::from(920_000_000_000_000_002u128));
        assert!(min_shares < assets);
        assert_eq!(
            euler_convert_assets_to_shares_down(assets, U256::ZERO, unit),
            Err(LendingMathError::InvalidShareConversionRate)
        );

        // M16: `checkLiquidation().maxYield` is in shares. Converting shares -> assets -> shares
        // must never come back larger than the shares Euler will actually transfer.
        let max_yield_shares = U256::from(1_840_000_000_000_000_001u128);
        let yield_assets =
            euler_convert_shares_to_assets_down(max_yield_shares, shares_per_unit, unit).unwrap();
        assert_eq!(yield_assets, U256::from(2_000_000_000_000_000_001u128));
        let back_to_shares =
            euler_convert_assets_to_shares_down(yield_assets, shares_per_unit, unit).unwrap();
        assert!(back_to_shares <= max_yield_shares);
        assert!(max_yield_shares - back_to_shares <= U256::from(1u64));
    }

    /// Golden values from the live HyperEVM fork test
    /// `MorphoCollateralCappedLiquidationForkTest` (2026-12-10): Morpho's on-chain `liquidate`
    /// returned exactly these repaid assets for a 100 kHYPE seize-by-assets liquidation.
    #[test]
    fn morpho_seize_by_assets_repay_matches_onchain_morpho_liquidation() {
        let repay = morpho_repay_for_seized_assets(
            U256::from(100_000_000_000_000_000_000u128),
            U256::from(2_439_584_678_964u64),
            U256::from(2_157_613_373_877_929_865u128),
            U256::from(43_963_581_585_859_899_370_817_536u128),
            U256::from(625_000_000_000_000_000u128),
        )
        .unwrap();
        assert_eq!(repay.repaid_shares, U256::from(3_450_794_966_945_701u128));
        assert_eq!(repay.repaid_assets, U256::from(3_901_767_868u64));
        assert_eq!(
            morpho_repay_for_seized_assets(
                U256::from(1u64),
                U256::from(1u64),
                U256::from(1u64),
                U256::ZERO,
                U256::from(625_000_000_000_000_000u128),
            ),
            Err(LendingMathError::ZeroOraclePrice)
        );
    }

    /// Golden values from the live HyperEVM fork test `HyperLendLiquidationForkTest`
    /// (2026-12-10): HyperLend's `liquidationCall` moved 45.375000013678816081 aWHYPE off the
    /// borrower and 0.412500000124352875 aWHYPE to the treasury (1 wei of aToken index rounding).
    #[test]
    fn hyperlend_quote_matches_onchain_liquidation_net_of_protocol_fee() {
        let q = hyperlend_liquidation_quote(
            U256::from(100_000_000_000_000_000_000u128), // 100 WHYPE collateral
            U256::from(4_128_399_036u64),                // 4,128.399036 USDC debt
            18,
            6,
            5_003_619_480, // mocked WHYPE price
            99_989_997,    // USDC price
            11_000,        // WHYPE liquidation bonus (live config)
            1_000,         // WHYPE liquidation protocol fee (live config)
            U256::from(987_515_151_214_147_365u128),
        )
        .unwrap();
        assert_eq!(q.close_factor_bps, 5_000);
        assert_eq!(q.debt_to_cover_raw, U256::from(2_064_199_518u64));
        assert_eq!(
            q.seized_collateral_raw,
            U256::from(44_962_500_013_554_463_206u128)
        );
        assert_eq!(
            q.protocol_fee_collateral_raw,
            U256::from(412_500_000_124_352_874u128)
        );
        let onchain_total_taken = U256::from(45_375_000_013_678_816_081u128);
        assert!(
            onchain_total_taken - (q.seized_collateral_raw + q.protocol_fee_collateral_raw)
                <= U256::from(1u64)
        );
        assert!(!q.collateral_capped);

        // Ignoring the fee would overstate what the liquidator receives by the full fee.
        let no_fee = hyperlend_liquidation_quote(
            U256::from(100_000_000_000_000_000_000u128),
            U256::from(4_128_399_036u64),
            18,
            6,
            5_003_619_480,
            99_989_997,
            11_000,
            0,
            U256::from(987_515_151_214_147_365u128),
        )
        .unwrap();
        assert_eq!(
            no_fee.seized_collateral_raw - q.seized_collateral_raw,
            q.protocol_fee_collateral_raw
        );
    }

    #[test]
    fn hyperlend_reserve_config_decodes_live_whype_bitmap() {
        // `getConfiguration(WHYPE)` on HyperEVM, 2026-12-10.
        let raw = (U256::from(1_000u64) << 152)
            | (U256::from(1u64) << 63)
            | (U256::from(1u64) << 58)
            | (U256::from(1u64) << 56)
            | (U256::from(18u64) << 48)
            | (U256::from(11_000u64) << 32)
            | (U256::from(8_147u64) << 16)
            | U256::from(6_500u64);
        let cfg = HyperLendReserveConfig::decode(raw);
        assert_eq!(cfg.liquidation_bonus_bps, 11_000);
        assert_eq!(cfg.liquidation_protocol_fee_bps, 1_000);
        assert_eq!(cfg.decimals, 18);
        assert!(cfg.active && !cfg.frozen && !cfg.paused);
        assert!(cfg.liquidatable_collateral());
        let paused = HyperLendReserveConfig::decode(raw | (U256::from(1u64) << 60));
        assert!(!paused.liquidatable_collateral());
    }

    #[test]
    fn to_sol_hop_uses_checked_u24_conversion_and_v3_single_tick_bound_rejects_oversized_swap() {
        let bad_hop = UnwindHopSpec {
            pool: HYPEREVM_POOL_USDC_USDT0,
            token_in: HYPEREVM_TOKEN_USDC,
            token_out: HYPEREVM_TOKEN_USDT0,
            fee_ppm: 1_000_000, // >= FEE_PPM_DENOM
            zero_for_one: true,
            pool_kind: UnwindPoolKind::UniV3,
            math_hop: PoolHop::UniV3SingleTick {
                sqrt_price_x96: crate::math::q96_u256(),
                liquidity: 100_000_000_000_000,
                fee_ppm: 500,
                zero_for_one: true,
            },
        };
        assert_eq!(
            bad_hop.to_sol_hop(),
            Err(LendingMathError::InvalidFeePpm { fee_ppm: 1_000_000 })
        );

        let u24_overflow_hop = UnwindHopSpec {
            fee_ppm: (1u32 << 24) + 5,
            ..bad_hop
        };
        assert_eq!(
            u24_overflow_hop.to_sol_hop(),
            Err(LendingMathError::InvalidFeePpm {
                fee_ppm: (1u32 << 24) + 5
            })
        );

        // Oversized swap on shallow single-tick liquidity (moves sqrtPrice > 250 bps) MUST reject loudly.
        let shallow_hop = UnwindHopSpec {
            pool: HYPEREVM_POOL_USDC_USDT0,
            token_in: HYPEREVM_TOKEN_USDC,
            token_out: HYPEREVM_TOKEN_USDT0,
            fee_ppm: 500,
            zero_for_one: true,
            pool_kind: UnwindPoolKind::UniV3,
            math_hop: PoolHop::UniV3SingleTick {
                sqrt_price_x96: crate::math::q96_u256(),
                liquidity: 100_000_000_000, // $100k virtual reserve -> $11k swap moves sqrtP ~10% (1000 bps > 250 bps!)
                fee_ppm: 500,
                zero_for_one: true,
            },
        };
        let params = UnwindPlanParams {
            collateral_token: HYPEREVM_TOKEN_USDC,
            debt_token: HYPEREVM_TOKEN_USDT0,
            debt_decimals: 6,
            debt_price_usd_e8: 100_000_000,
            seized_collateral_raw: U256::from(11_000_000_000u64),
            debt_to_repay_raw: U256::from(10_000_000_000u64),
            flash_fee_bps: 0,
            slippage_buffer_bps: 30,
            min_profit_debt_raw: U256::from(5_000_000u64),
            gas_limit: 900_000,
            base_fee_wei: Wei::from_gwei(1),
            max_fee_per_gas: Wei::from_gwei(10),
            max_priority_fee_per_gas: Wei::from_gwei(2),
            l1_data_fee_wei: Wei::ZERO,
            native_price_usd_e8: 6_144_495_840,
        };
        assert!(matches!(
            plan_liquidation_unwind(&params, &[shallow_hop]),
            Err(LendingMathError::SingleTickLiquidityExceeded { .. })
        ));

        // Moderate swap moving sqrtPrice ~100 bps (between 50 and 250 bps) adds conservative slippage haircut.
        let medium_hop = UnwindHopSpec {
            math_hop: PoolHop::UniV3SingleTick {
                sqrt_price_x96: crate::math::q96_u256(),
                liquidity: 1_100_000_000_000, // ~1% sqrt move = ~100 bps -> +50 bps extra slippage
                fee_ppm: 500,
                zero_for_one: true,
            },
            ..shallow_hop
        };
        let plan = plan_liquidation_unwind(&params, &[medium_hop]).unwrap();
        assert!(plan.max_v3_sqrt_delta_bps > UNIV3_SINGLE_TICK_WARN_SQRT_DELTA_BPS);
        // M16: the 50–250 bps band now haircuts the estimate but keeps the declared collar at the
        // configured 30 bps, so the risk guard's `max_slippage_bps: 30` no longer rejects it.
        assert_eq!(plan.slippage_collar_bps, params.slippage_buffer_bps);
        let haircut = plan.max_v3_sqrt_delta_bps - UNIV3_SINGLE_TICK_WARN_SQRT_DELTA_BPS;
        assert_eq!(plan.single_tick_haircut_bps, haircut);
        let PoolHop::UniV3SingleTick {
            sqrt_price_x96,
            liquidity,
            fee_ppm,
            zero_for_one,
        } = medium_hop.math_hop
        else {
            unreachable!("medium_hop is a V3 hop")
        };
        let raw_out = univ3_quote_exact_in_single_tick(
            params.seized_collateral_raw,
            sqrt_price_x96,
            liquidity,
            fee_ppm,
            zero_for_one,
        )
        .unwrap()
        .amount_out;
        assert_eq!(
            plan.expected_out_debt_raw,
            mul_div_floor(
                raw_out,
                U256::from(BPS_DENOM_U32 - haircut),
                U256::from(BPS_DENOM_U32)
            )
            .unwrap()
        );
    }

    #[test]
    fn morpho_lif_matches_exact_solidity_curve_across_hyperevm_lltvs() {
        // 62.5% LLTV (kHYPE/USDT0) -> 1267.6 bps -> floor 1267 bps
        let lltv_625 = U256::from(625_000_000_000_000_000u128);
        assert_eq!(morpho_lif_bonus_bps(lltv_625).unwrap(), 1_267);

        // 77.0% LLTV (kHYPE/USDC) -> 741.1 bps -> floor 741 bps
        let lltv_770 = U256::from(770_000_000_000_000_000u128);
        assert_eq!(morpho_lif_bonus_bps(lltv_770).unwrap(), 741);

        // 86.0% LLTV (kHYPE/WHYPE) -> 438.4 bps -> floor 438 bps
        let lltv_860 = U256::from(860_000_000_000_000_000u128);
        assert_eq!(morpho_lif_bonus_bps(lltv_860).unwrap(), 438);

        // 91.5% LLTV (PT-USDat/USDC) -> 261.6 bps -> floor 261 bps
        let lltv_915 = U256::from(915_000_000_000_000_000u128);
        assert_eq!(morpho_lif_bonus_bps(lltv_915).unwrap(), 261);

        // Ultra-low LLTV (30%) clamps strictly to 1.15e18 (1,500 bps max LIF)
        let lltv_300 = U256::from(300_000_000_000_000_000u128);
        assert_eq!(
            morpho_lif_wad(lltv_300).unwrap(),
            U256::from(MORPHO_MAX_LIF_WAD_U128)
        );
        assert_eq!(morpho_lif_bonus_bps(lltv_300).unwrap(), 1_500);

        // Invalid LLTV >= 1.0 fails loudly
        assert!(matches!(
            morpho_lif_wad(wad_u256()),
            Err(LendingMathError::InvalidLltv { .. })
        ));
    }

    #[test]
    fn morpho_health_factor_and_quote_handle_healthy_liquidatable_and_insolvent_positions() {
        // kHYPE (18 dec) / USDT0 (6 dec) at $63.26 -> oracle_price_e36 = 63.26 * 10^(36 + 6 - 18) = 63.26e24
        let oracle_e36 = U256::from(63_260_000u128) * U256::from(10u64).pow(U256::from(18u64));
        let lltv_625 = U256::from(625_000_000_000_000_000u128);
        let debt_raw = U256::from(100_000_000_000u128); // $100,000 USDT0 (6 dec)

        // Healthy: 3,000 kHYPE = $189,780 * 0.625 = $118,612.50 > $100k => HF > 1.0
        let healthy_collat = U256::from(3_000u128) * wad_u256();
        assert!(matches!(
            morpho_liquidation_quote(healthy_collat, debt_raw, oracle_e36, lltv_625),
            Err(LendingMathError::PositionHealthy { .. })
        ));

        // Liquidatable & solvent: 2,500 kHYPE = $158,150; max_borrow = $98,843.75 => HF = 0.9884 < 1.0
        let liq_collat = U256::from(2_500u128) * wad_u256();
        let q = morpho_liquidation_quote(liq_collat, debt_raw, oracle_e36, lltv_625).unwrap();
        assert!(!q.is_insolvent_bad_debt);
        assert!(!q.collateral_capped);
        assert_eq!(q.repay_assets_raw, debt_raw);
        // Seized ~ 100_000 * 1.12676 / 63.26 = 1781.15 kHYPE
        assert!(q.seized_collateral_raw > U256::from(1_780u128) * wad_u256());
        assert!(q.seized_collateral_raw < U256::from(1_782u128) * wad_u256());

        // Insolvent bad debt: 1,000 kHYPE = $63,260 < $100,000 debt
        let bad_collat = U256::from(1_000u128) * wad_u256();
        let bad_q = morpho_liquidation_quote(bad_collat, debt_raw, oracle_e36, lltv_625).unwrap();
        assert!(bad_q.is_insolvent_bad_debt);
        assert!(bad_q.collateral_capped);
        assert_eq!(bad_q.seized_collateral_raw, bad_collat);
    }

    #[test]
    fn hyperlend_close_factor_and_bonus_match_aave_v3_semantics() {
        // HF = 0.97 -> 50% close factor; HF = 0.90 -> 100% close factor; HF = 1.0 -> 0
        assert_eq!(hyperlend_close_factor_bps(wad_u256()), 0);
        assert_eq!(
            hyperlend_close_factor_bps(U256::from(970_000_000_000_000_000u128)),
            5_000
        );
        assert_eq!(
            hyperlend_close_factor_bps(U256::from(940_000_000_000_000_000u128)),
            10_000
        );

        // UBTC (8 dec, $48,666.23) / USDC (6 dec, $1.00), 20% bonus (12_000 bps)
        // Debt = $4,833.33 USDC at HF = 0.96 -> 50% close = $2,416.665 USDC
        let q = hyperlend_liquidation_quote(
            U256::from(20_000_000u64),    // 0.20 UBTC (~$9,733)
            U256::from(4_833_331_470u64), // $4,833.33 USDC
            8,
            6,
            4_866_623_175_640, // $48,666.23175640
            100_000_000,       // $1.00
            12_000,            // 20% bonus
            0,                 // no protocol fee
            U256::from(960_000_000_000_000_000u128),
        )
        .unwrap();
        assert_eq!(q.close_factor_bps, 5_000);
        assert_eq!(q.debt_to_cover_raw, U256::from(2_416_665_735u64));
        assert!(!q.is_insolvent_bad_debt);
        // Seized UBTC ~ 2416.665 * 1.20 / 48666.23175640 = 0.0595895 BTC = 5_958_951 sat
        assert!(q.seized_collateral_raw > U256::from(5_950_000u64));
        assert!(q.seized_collateral_raw < U256::from(5_970_000u64));

        // 4 bps flash loan fee rounds UP
        assert_eq!(
            hyperlend_flash_fee(U256::from(10_001u64), 4).unwrap(),
            U256::from(5u64)
        );
    }

    #[test]
    fn euler_reverse_dutch_discount_ramps_linearly_and_blocks_zero_discount_zombies() {
        // HF = 0.92 with max 1500 bps -> 800 bps discount
        let d = euler_reverse_dutch_discount_bps(U256::from(920_000_000_000_000_000u128), 1_500)
            .unwrap();
        assert_eq!(d, 800);

        // HF = 0.70 with max 1500 bps -> clamped to 1500 bps
        let d_cap =
            euler_reverse_dutch_discount_bps(U256::from(700_000_000_000_000_000u128), 1_500)
                .unwrap();
        assert_eq!(d_cap, 1_500);

        // Avalanche eUSDt-3 zombie vault (maxLiquidationDiscount == 0) MUST fail loudly
        assert_eq!(
            euler_reverse_dutch_discount_bps(U256::from(900_000_000_000_000_000u128), 0),
            Err(LendingMathError::LiquidationsDisabled)
        );
    }

    #[test]
    fn unwind_planner_rejects_bad_debt_and_computes_exact_profit_after_fees_and_gas() {
        // 1:1 pool at price = 1.0 (Q96), deep liquidity, 5 bps fee (500 ppm)
        let hop = UnwindHopSpec {
            pool: HYPEREVM_POOL_USDC_USDT0,
            token_in: HYPEREVM_TOKEN_USDC,
            token_out: HYPEREVM_TOKEN_USDT0,
            fee_ppm: 500,
            zero_for_one: true,
            pool_kind: UnwindPoolKind::UniV3,
            math_hop: PoolHop::UniV3SingleTick {
                sqrt_price_x96: crate::math::q96_u256(),
                liquidity: 100_000_000_000_000,
                fee_ppm: 500,
                zero_for_one: true,
            },
        };

        // Profitable: seize 11_000 USDC (6 dec) to repay 10_000 USDT0 (6 dec) with 4 bps flash fee
        let good = UnwindPlanParams {
            collateral_token: HYPEREVM_TOKEN_USDC,
            debt_token: HYPEREVM_TOKEN_USDT0,
            debt_decimals: 6,
            debt_price_usd_e8: 100_000_000,
            seized_collateral_raw: U256::from(11_000_000_000u64),
            debt_to_repay_raw: U256::from(10_000_000_000u64),
            flash_fee_bps: 4,
            slippage_buffer_bps: 30,
            min_profit_debt_raw: U256::from(5_000_000u64), // $5
            gas_limit: 900_000,
            base_fee_wei: Wei::from_gwei(10),
            max_fee_per_gas: Wei::from_gwei(50),
            max_priority_fee_per_gas: Wei::from_gwei(20),
            l1_data_fee_wei: Wei::ZERO,
            native_price_usd_e8: 6_144_495_840, // $61.44 HYPE
        };
        let plan = plan_liquidation_unwind(&good, &[hop]).unwrap();
        assert!(plan.expected_out_debt_raw > U256::from(10_990_000_000u64));
        assert_eq!(plan.flash_fee_raw, U256::from(4_000_000u64)); // $4.00
        assert!(plan.net_profit_usd_e8 > UsdE8::from_dollars(900));

        // Bad debt trap: seize only 9_000 USDC against 10_000 USDT0 debt -> MUST REJECT!
        let bad = UnwindPlanParams {
            seized_collateral_raw: U256::from(9_000_000_000u64),
            ..good
        };
        assert!(matches!(
            plan_liquidation_unwind(&bad, &[hop]),
            Err(LendingMathError::BadDebtOrUnprofitable { .. })
        ));
    }
}
