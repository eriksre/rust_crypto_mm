//! Protocol ABI bindings, verified Ethereum mainnet addresses, calldata encoders/decoders,
//! and exact zero-`f64` integer math for Strategy #3 (`erc4626_yield_arb`):
//! - Leg A: Tori Finance `StakedTrUSD` (`strUSD`) ERC-4626 7-day Silo cooldown vault
//! - Leg B: Clean Pendle v2 PT <-> Ethereum Morpho Blue carry & kink auto-deleverage

use alloy_primitives::{Address, B256, Bytes, U256, address, b256, keccak256};
use alloy_sol_types::{SolCall, SolValue, sol};
use mm_defi_core::{
    Bps, ChainId, MathError, RawAmount, TokenMeta, UsdE8, mul_div_ceil, mul_div_floor, pow10_u256,
};
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Canonical seconds per calendar day (`24 * 3600`).
pub const SECONDS_PER_DAY: u64 = 86_400;

/// Canonical seconds per 365-day year (`365 * 86_400`).
pub const SECONDS_PER_YEAR: u64 = 31_536_000;

/// Maximum safe `strUSD` cooldown duration (`7 * 86_400 = 604_800` seconds).
pub const STRUSD_MAX_COOLDOWN_DURATION_S: u64 = 604_800;

/// Hard maximum total `strUSD` exposure across all 7 rolling slots (`$20,000.00` in `UsdE8`).
pub const STRUSD_HARD_EXPOSURE_CAP_USD_E8: i128 = 2_000_000_000_000;

/// Basis-point denominator (`10_000 = 100.00%`).
pub const BPS_DENOM_U64: u64 = 10_000;

/// Mandatory Ethereum MEV-protected submission RPC (Flashbots Protect).
pub const FLASHBOTS_PROTECT_RPC_URL: &str = "https://rpc.flashbots.net";

// ── Verified Ethereum Mainnet (Chain 1) Contract Addresses ─────────────────────────────────────

/// Tori Finance `StakedTrUSD` (`strUSD`) proxy (`impl 0x6561272e3ebc9f2e07cdb12b7c474db9132b977a`).
pub const STRUSD_VAULT: Address = address!("0x280839980a7ed0d7717f64125fe241012e5f5815");

/// Tori Finance `StakedTrUSD` Silo holding cooling-down `trUSD`.
pub const STRUSD_SILO: Address = address!("0xf7c0d8853e69dcd37ee7599c6280d2632f3360b4");

/// Tori Finance `TrUSD` underlying ERC-20 (18 decimals).
pub const TRUSD_TOKEN: Address = address!("0xd0580192e98ea6ceb9c7b6191ed2e27560911697");

/// Ethereum canonical USDC (6 decimals).
pub const USDC_ETH: Address = address!("0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48");

/// Ethereum canonical USDT (6 decimals).
pub const USDT_ETH: Address = address!("0xdAC17F958D2ee523a2206206994597C13D831ec7");

/// Ethereum canonical Wrapped Ether (`WETH`, 18 decimals).
pub const WETH_ETH: Address = address!("0xC02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2");

/// KyberSwap MetaAggregationRouterV2 on Ethereum Mainnet.
pub const KYBERSWAP_META_AGGREGATION_ROUTER_V2_ETH: Address =
    address!("0x6131B5fae19EA4f9D964eAc0408E4408b66337b5");

/// Pendle v2 Router V4 on Ethereum Mainnet.
pub const PENDLE_ROUTER_V4_ETH: Address = address!("0x888888888889758F76e7103c6CbF23ABbF58F946");

/// Ethereum Morpho Blue singleton contract.
pub const MORPHO_BLUE_ETH: Address = address!("0xBBBBBbbBBb9cC5e90e3b3Af64bdAF62C37EEFFCb");

/// Ethereum Morpho Blue AdaptiveCurveIRM contract.
pub const MORPHO_ADAPTIVE_CURVE_IRM_ETH: Address =
    address!("0x870aC11D48B15DB9a138Cf899d20F13F79Ba00BC");

// ── Verified Clean Pendle v2 Markets (Ethereum Mainnet) ──────────────────────────────────────

pub const PENDLE_MARKET_REUSD_20MAY2027: Address =
    address!("0x081e16e607d66c87066ec56aa82dc98844bcb411");
pub const PT_REUSD_20MAY2027: Address = address!("0x5fa2b8e778eefc416811cd13322fac6eb36f29e0");
pub const REUSD_UNDERLYING: Address = address!("0x5086bf358635b81d8c47c66d1c8b9e567db70c72");
pub const MORPHO_MARKET_PT_REUSD_20MAY2027_USDT: B256 =
    b256!("0xcafdf03ed1f5eeb2cce2107dd0ba55faa56b86757b8b4737dccc3b0734acf7ec");
pub const MORPHO_ORACLE_PT_REUSD_20MAY2027: Address =
    address!("0x500c08C14004dc62934be8923db02B47bA07E27f");

pub const PENDLE_MARKET_FXSAVE_29APR2027: Address =
    address!("0x9df10b8c99dc1a48dd7048a9a524bff9b54a0a30");
pub const PT_FXSAVE_29APR2027: Address = address!("0xc1ea9419dd1dab4dd54aa13b13a766e4de22ebc3");
pub const FXSAVE_UNDERLYING: Address = address!("0x7743e50f534a7f9f1791dde7dcd89f7783eefc39");
pub const MORPHO_MARKET_PT_FXSAVE_29APR2027_USDC: B256 =
    b256!("0x86f37ab4c094c768b48eab7bce8d478daf52a5c1f5be4e3abd0bdd501f02c09e");
pub const MORPHO_ORACLE_PT_FXSAVE_29APR2027: Address =
    address!("0xcCFCe4BC744584E8745F97927fb5f347876A7cDC");

pub const PENDLE_MARKET_SIUSD_7JAN2027: Address =
    address!("0xd44f2630260ff3805d7cb317d4f6740b0044c408");
pub const PT_SIUSD_7JAN2027: Address = address!("0x76543ac61ba84c6feeee76c6a918127bf0ca5fd1");
pub const SIUSD_UNDERLYING: Address = address!("0xdbdc1ef57537e34680b898e1febd3d68c7389bcb");
pub const MORPHO_MARKET_PT_SIUSD_7JAN2027_USDC: B256 =
    b256!("0x0c93c623fd2a78a2ffa36b019f74c400c3f3d81fcb22851c88e0c96e510f9689");
pub const MORPHO_ORACLE_PT_SIUSD_7JAN2027: Address =
    address!("0xf9c1d6954EB6c59731cd277bc27bbC5239C67570");

// ── Hard-Blocked Assets & Markets (Wave 2 Adversarial Audit) ─────────────────────────────────

/// Apyx `apyUSD` proxy — hard-blocked (off-chain DAT preferred equity backing + pause risk).
pub const BLOCKED_APYUSD_TOKEN: Address = address!("0x38eeb52f0771140d10c4e9a9a72349a329fe8a6a");
/// Apyx `apxUSD` — hard-blocked (`$0.8903`, -11% depeg).
pub const BLOCKED_APXUSD_TOKEN: Address = address!("0x98a878b1cd98131b271883b390f68d2c90674665");
/// 3Jane `USD3` — hard-blocked (`availableWithdrawLimit = $6.12`, credit-lock trap).
pub const BLOCKED_USD3_TOKEN: Address = address!("0x056b269eb1f75477a8666ae8c7fe01b64dd55ecc");
pub const BLOCKED_PT_APYUSD_11FEB2027: Address =
    address!("0x60b1e75ede859e496c281d308bc94b6965ac4847");
pub const BLOCKED_PT_APXUSD_11FEB2027: Address =
    address!("0x70a3b0fd5d7781b759a60398a1e9edb465aa420e");
pub const BLOCKED_PT_USD3_17DEC2026: Address =
    address!("0x7f47c3e6b2c00fc4eb4d5ae50d0ab0ab6888eb4d");

/// Static hard-blocked address set enforced before any Pendle/Morpho evaluation.
pub const HARD_BLOCKED_ADDRESSES: &[Address] = &[
    BLOCKED_APYUSD_TOKEN,
    BLOCKED_APXUSD_TOKEN,
    BLOCKED_USD3_TOKEN,
    BLOCKED_PT_APYUSD_11FEB2027,
    BLOCKED_PT_APXUSD_11FEB2027,
    BLOCKED_PT_USD3_17DEC2026,
];

/// Static hard-blocked symbol substrings (matched case-insensitively).
pub const HARD_BLOCKED_SYMBOLS: &[&str] = &["apyusd", "apxusd", "usd3"];

// ── Compile-Time Solidity Interfaces (`sol!`) ────────────────────────────────────────────────

sol! {
    /// Tori Finance `StakedTrUSD` (`strUSD`) ERC-4626 Silo Cooldown Vault interface.
    /// Verified live against implementation `0x6561272e3ebc9f2e07cdb12b7c474db9132b977a`.
    interface IStakedTrUsd {
        struct UserCooldown {
            uint104 cooldownEnd;
            uint256 underlyingAmount;
        }

        function cooldownShares(uint256 shares) external returns (uint256 assets);
        function cooldownAssets(uint256 assets) external returns (uint256 shares);
        function unstake(address receiver) external;
        function cooldowns(address user) external view returns (UserCooldown memory);
        function cooldownDuration() external view returns (uint24);
        function convertToAssets(uint256 shares) external view returns (uint256);
        function previewRedeem(uint256 shares) external view returns (uint256);
        function totalAssets() external view returns (uint256);
        function remainingDailyLoss() external view returns (uint256);
        function silo() external view returns (address);
        function MAX_DAILY_LOSS_BPS() external view returns (uint256);
    }

    /// Ethereum Morpho Blue (`0xBBBBBbbBBb9cC5e90e3b3Af64bdAF62C37EEFFCb`) core interface.
    interface IMorphoBlue {
        struct MarketParams {
            address loanToken;
            address collateralToken;
            address oracle;
            address irm;
            uint256 lltv;
        }

        function supplyCollateral(
            MarketParams calldata marketParams,
            uint256 assets,
            address onBehalf,
            bytes calldata data
        ) external;

        function borrow(
            MarketParams calldata marketParams,
            uint256 assets,
            uint256 shares,
            address onBehalf,
            address receiver
        ) external returns (uint256 assetsBorrowed, uint256 sharesBorrowed);

        function repay(
            MarketParams calldata marketParams,
            uint256 assets,
            uint256 shares,
            address onBehalf,
            bytes calldata data
        ) external returns (uint256 assetsRepaid, uint256 sharesRepaid);

        function withdrawCollateral(
            MarketParams calldata marketParams,
            uint256 assets,
            address onBehalf,
            address receiver
        ) external;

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

        function idToMarketParams(bytes32 id) external view returns (MarketParams memory);
    }

    /// Canonical Multicall3 block metadata getters (`0xcA11bde05977b3631167028862bE2a173976CA11`).
    interface IMulticall3BlockMeta {
        function getBasefee() external view returns (uint256 basefee);
        function getCurrentBlockTimestamp() external view returns (uint256 timestamp);
    }

    /// Pendle v2 Market token discovery interface.
    interface IPendleMarket {
        function readTokens() external view returns (address sy, address pt, address yt);
    }

    /// Pendle v2 Router V4 interface for 1x unlevered PT swaps and post-maturity PT redemptions.
    interface IPendleRouterV4 {
        struct ApproxParams {
            uint256 guessMin;
            uint256 guessMax;
            uint256 guessOffchain;
            uint256 maxIteration;
            uint256 eps;
        }

        struct SwapData {
            uint8 swapType;
            address extRouter;
            bytes extCalldata;
            bool needScale;
        }

        struct TokenInput {
            address tokenIn;
            uint256 netTokenIn;
            address tokenMintSy;
            address pendleSwap;
            SwapData swapData;
        }

        struct TokenOutput {
            address tokenOut;
            uint256 minTokenOut;
            address tokenRedeemSy;
            address pendleSwap;
            SwapData swapData;
        }

        struct Order {
            uint256 salt;
            uint256 expiry;
            uint256 nonce;
            uint8 orderType;
            address token;
            address yt;
            address maker;
            address receiver;
            uint256 makingAmount;
            uint256 lnImpliedRate;
            uint256 failSafeRate;
            bytes permit;
        }

        struct FillOrderParams {
            Order order;
            bytes signature;
            uint256 makingAmount;
        }

        struct LimitOrderData {
            address limitRouter;
            uint256 epsSkipMarket;
            FillOrderParams[] normalFills;
            FillOrderParams[] flashFills;
            bytes optData;
        }

        function swapExactTokenForPt(
            address receiver,
            address market,
            uint256 minPtOut,
            ApproxParams calldata guessPtOut,
            TokenInput calldata input,
            LimitOrderData calldata limit
        ) external payable returns (uint256 netPtOut, uint256 netSyFee, uint256 netSyInterm);

        function redeemPyToToken(
            address receiver,
            address yt,
            uint256 netPyIn,
            TokenOutput calldata output
        ) external returns (uint256 netTokenOut, uint256 netSyInterm);
    }
}

/// Verified static specification for a clean Ethereum Pendle v2 PT <-> Morpho Blue market.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VerifiedPendleMorphoMarket {
    pub label: &'static str,
    pub pendle_market: Address,
    pub pt_token: Address,
    pub pt_decimals: u8,
    pub underlying_symbol: &'static str,
    pub underlying_address: Address,
    pub loan_symbol: &'static str,
    pub loan_token: Address,
    pub loan_decimals: u8,
    pub morpho_market_id: B256,
    pub morpho_oracle: Address,
    pub morpho_irm: Address,
    pub morpho_lltv_bps: u32,
    pub expiry_ts_s: u64,
}

impl VerifiedPendleMorphoMarket {
    pub fn pt_token_meta(&self) -> TokenMeta {
        TokenMeta {
            chain: ChainId::Ethereum,
            address: self.pt_token,
            decimals: self.pt_decimals,
            is_fee_on_transfer: false,
            is_rebasing: false,
        }
    }

    pub fn loan_token_meta(&self) -> TokenMeta {
        TokenMeta {
            chain: ChainId::Ethereum,
            address: self.loan_token,
            decimals: self.loan_decimals,
            is_fee_on_transfer: false,
            is_rebasing: false,
        }
    }

    pub fn morpho_market_params(&self) -> IMorphoBlue::MarketParams {
        IMorphoBlue::MarketParams {
            loanToken: self.loan_token,
            collateralToken: self.pt_token,
            oracle: self.morpho_oracle,
            irm: self.morpho_irm,
            lltv: U256::from(self.morpho_lltv_bps as u64) * U256::from(100_000_000_000_000u64),
        }
    }
}

/// The three Wave 2 verified clean Ethereum Pendle v2 PT <-> Morpho Blue markets.
pub const VERIFIED_CLEAN_PENDLE_MARKETS: &[VerifiedPendleMorphoMarket] = &[
    VerifiedPendleMorphoMarket {
        label: "PT-reUSD-20MAY2027",
        pendle_market: PENDLE_MARKET_REUSD_20MAY2027,
        pt_token: PT_REUSD_20MAY2027,
        pt_decimals: 18,
        underlying_symbol: "reUSD",
        underlying_address: REUSD_UNDERLYING,
        loan_symbol: "USDT",
        loan_token: USDT_ETH,
        loan_decimals: 6,
        morpho_market_id: MORPHO_MARKET_PT_REUSD_20MAY2027_USDT,
        morpho_oracle: MORPHO_ORACLE_PT_REUSD_20MAY2027,
        morpho_irm: MORPHO_ADAPTIVE_CURVE_IRM_ETH,
        morpho_lltv_bps: 9_150,
        expiry_ts_s: 1_810_771_200, // 2027-05-20T00:00:00Z
    },
    VerifiedPendleMorphoMarket {
        label: "PT-fxSAVE-29APR2027",
        pendle_market: PENDLE_MARKET_FXSAVE_29APR2027,
        pt_token: PT_FXSAVE_29APR2027,
        pt_decimals: 18,
        underlying_symbol: "fxSAVE",
        underlying_address: FXSAVE_UNDERLYING,
        loan_symbol: "USDC",
        loan_token: USDC_ETH,
        loan_decimals: 6,
        morpho_market_id: MORPHO_MARKET_PT_FXSAVE_29APR2027_USDC,
        morpho_oracle: MORPHO_ORACLE_PT_FXSAVE_29APR2027,
        morpho_irm: MORPHO_ADAPTIVE_CURVE_IRM_ETH,
        morpho_lltv_bps: 9_150,
        expiry_ts_s: 1_808_956_800, // 2027-04-29T00:00:00Z
    },
    VerifiedPendleMorphoMarket {
        label: "PT-siUSD-7JAN2027",
        pendle_market: PENDLE_MARKET_SIUSD_7JAN2027,
        pt_token: PT_SIUSD_7JAN2027,
        pt_decimals: 18,
        underlying_symbol: "siUSD",
        underlying_address: SIUSD_UNDERLYING,
        loan_symbol: "USDC",
        loan_token: USDC_ETH,
        loan_decimals: 6,
        morpho_market_id: MORPHO_MARKET_PT_SIUSD_7JAN2027_USDC,
        morpho_oracle: MORPHO_ORACLE_PT_SIUSD_7JAN2027,
        morpho_irm: MORPHO_ADAPTIVE_CURVE_IRM_ETH,
        morpho_lltv_bps: 8_600,
        expiry_ts_s: 1_799_280_000, // 2027-01-07T00:00:00Z
    },
];

/// Returns `true` if `addr` or `symbol_or_label` matches any Wave 2 hard-blocked asset
/// (`apyUSD`, `apxUSD`, `USD3`).
pub fn is_hard_blocked_market(
    pt_addr: Address,
    underlying_addr: Address,
    symbol_or_label: &str,
) -> bool {
    if HARD_BLOCKED_ADDRESSES
        .iter()
        .any(|&b| b == pt_addr || b == underlying_addr)
    {
        return true;
    }
    let lower = symbol_or_label.to_ascii_lowercase();
    HARD_BLOCKED_SYMBOLS
        .iter()
        .any(|blocked| lower.contains(blocked))
}

// ── ABI Decode Error & Typed Decoded Structs ─────────────────────────────────────────────────

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum AbiDecodeError {
    #[error("failed to ABI-decode {call}: {reason}")]
    Decode { call: &'static str, reason: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecodedUserCooldown {
    pub cooldown_end_s: u64,
    pub underlying_amount: U256,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecodedMorphoPosition {
    pub supply_shares: U256,
    pub borrow_shares: u128,
    pub collateral: u128,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecodedMorphoMarket {
    pub total_supply_assets: u128,
    pub total_supply_shares: u128,
    pub total_borrow_assets: u128,
    pub total_borrow_shares: u128,
    pub last_update_s: u64,
    pub fee: u128,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecodedPendleMarketTokens {
    pub sy: Address,
    pub pt: Address,
    pub yt: Address,
}

// ── Calldata Encoders & Return Decoders ──────────────────────────────────────────────────────

/// Computes canonical Morpho Blue `Id = keccak256(abi.encode(marketParams))`.
pub fn compute_morpho_market_id(params: &IMorphoBlue::MarketParams) -> B256 {
    keccak256(params.abi_encode())
}

pub fn encode_strusd_cooldown_shares(shares: U256) -> Bytes {
    Bytes::from(IStakedTrUsd::cooldownSharesCall { shares }.abi_encode())
}

pub fn encode_strusd_unstake(receiver: Address) -> Bytes {
    Bytes::from(IStakedTrUsd::unstakeCall { receiver }.abi_encode())
}

pub fn encode_strusd_cooldowns(user: Address) -> Bytes {
    Bytes::from(IStakedTrUsd::cooldownsCall { user }.abi_encode())
}

pub fn encode_strusd_cooldown_duration() -> Bytes {
    Bytes::from(IStakedTrUsd::cooldownDurationCall {}.abi_encode())
}

pub fn encode_strusd_convert_to_assets(shares: U256) -> Bytes {
    Bytes::from(IStakedTrUsd::convertToAssetsCall { shares }.abi_encode())
}

pub fn encode_strusd_preview_redeem(shares: U256) -> Bytes {
    Bytes::from(IStakedTrUsd::previewRedeemCall { shares }.abi_encode())
}

pub fn encode_strusd_total_assets() -> Bytes {
    Bytes::from(IStakedTrUsd::totalAssetsCall {}.abi_encode())
}

pub fn encode_strusd_remaining_daily_loss() -> Bytes {
    Bytes::from(IStakedTrUsd::remainingDailyLossCall {}.abi_encode())
}

pub fn decode_strusd_cooldowns(raw: &[u8]) -> Result<DecodedUserCooldown, AbiDecodeError> {
    let decoded = IStakedTrUsd::cooldownsCall::abi_decode_returns(raw).map_err(|e| {
        AbiDecodeError::Decode {
            call: "IStakedTrUsd::cooldowns",
            reason: e.to_string(),
        }
    })?;
    let cooldown_end_u128: u128 = decoded.cooldownEnd.to::<u128>();
    let cooldown_end_s = u64::try_from(cooldown_end_u128).map_err(|_| AbiDecodeError::Decode {
        call: "IStakedTrUsd::cooldowns",
        reason: format!("cooldownEnd {cooldown_end_u128} overflows u64"),
    })?;
    Ok(DecodedUserCooldown {
        cooldown_end_s,
        underlying_amount: decoded.underlyingAmount,
    })
}

pub fn decode_strusd_cooldown_duration(raw: &[u8]) -> Result<u64, AbiDecodeError> {
    let dur = IStakedTrUsd::cooldownDurationCall::abi_decode_returns(raw).map_err(|e| {
        AbiDecodeError::Decode {
            call: "IStakedTrUsd::cooldownDuration",
            reason: e.to_string(),
        }
    })?;
    Ok(dur.to::<u64>())
}

pub fn decode_strusd_u256(call: &'static str, raw: &[u8]) -> Result<U256, AbiDecodeError> {
    IStakedTrUsd::totalAssetsCall::abi_decode_returns(raw).map_err(|e| AbiDecodeError::Decode {
        call,
        reason: e.to_string(),
    })
}

pub fn encode_morpho_supply_collateral(
    params: IMorphoBlue::MarketParams,
    assets: U256,
    on_behalf: Address,
    data: Bytes,
) -> Bytes {
    Bytes::from(
        IMorphoBlue::supplyCollateralCall {
            marketParams: params,
            assets,
            onBehalf: on_behalf,
            data,
        }
        .abi_encode(),
    )
}

pub fn encode_morpho_borrow(
    params: IMorphoBlue::MarketParams,
    assets: U256,
    shares: U256,
    on_behalf: Address,
    receiver: Address,
) -> Bytes {
    Bytes::from(
        IMorphoBlue::borrowCall {
            marketParams: params,
            assets,
            shares,
            onBehalf: on_behalf,
            receiver,
        }
        .abi_encode(),
    )
}

pub fn encode_morpho_repay(
    params: IMorphoBlue::MarketParams,
    assets: U256,
    shares: U256,
    on_behalf: Address,
    data: Bytes,
) -> Bytes {
    Bytes::from(
        IMorphoBlue::repayCall {
            marketParams: params,
            assets,
            shares,
            onBehalf: on_behalf,
            data,
        }
        .abi_encode(),
    )
}

pub fn encode_morpho_withdraw_collateral(
    params: IMorphoBlue::MarketParams,
    assets: U256,
    on_behalf: Address,
    receiver: Address,
) -> Bytes {
    Bytes::from(
        IMorphoBlue::withdrawCollateralCall {
            marketParams: params,
            assets,
            onBehalf: on_behalf,
            receiver,
        }
        .abi_encode(),
    )
}

pub fn encode_morpho_position(market_id: B256, user: Address) -> Bytes {
    Bytes::from(
        IMorphoBlue::positionCall {
            id: market_id,
            user,
        }
        .abi_encode(),
    )
}

pub fn encode_morpho_market(market_id: B256) -> Bytes {
    Bytes::from(IMorphoBlue::marketCall { id: market_id }.abi_encode())
}

pub fn decode_morpho_position(raw: &[u8]) -> Result<DecodedMorphoPosition, AbiDecodeError> {
    let r = IMorphoBlue::positionCall::abi_decode_returns(raw).map_err(|e| {
        AbiDecodeError::Decode {
            call: "IMorphoBlue::position",
            reason: e.to_string(),
        }
    })?;
    Ok(DecodedMorphoPosition {
        supply_shares: r.supplyShares,
        borrow_shares: r.borrowShares,
        collateral: r.collateral,
    })
}

pub fn decode_morpho_market(raw: &[u8]) -> Result<DecodedMorphoMarket, AbiDecodeError> {
    let r = IMorphoBlue::marketCall::abi_decode_returns(raw).map_err(|e| {
        AbiDecodeError::Decode {
            call: "IMorphoBlue::market",
            reason: e.to_string(),
        }
    })?;
    let last_update_s = u64::try_from(r.lastUpdate).map_err(|_| AbiDecodeError::Decode {
        call: "IMorphoBlue::market",
        reason: format!("lastUpdate {} overflows u64", r.lastUpdate),
    })?;
    Ok(DecodedMorphoMarket {
        total_supply_assets: r.totalSupplyAssets,
        total_supply_shares: r.totalSupplyShares,
        total_borrow_assets: r.totalBorrowAssets,
        total_borrow_shares: r.totalBorrowShares,
        last_update_s,
        fee: r.fee,
    })
}

pub fn encode_multicall3_get_basefee() -> Bytes {
    Bytes::from(IMulticall3BlockMeta::getBasefeeCall {}.abi_encode())
}

pub fn encode_multicall3_get_block_timestamp() -> Bytes {
    Bytes::from(IMulticall3BlockMeta::getCurrentBlockTimestampCall {}.abi_encode())
}

pub fn decode_multicall3_u256(call: &'static str, raw: &[u8]) -> Result<U256, AbiDecodeError> {
    IMulticall3BlockMeta::getBasefeeCall::abi_decode_returns(raw).map_err(|e| {
        AbiDecodeError::Decode {
            call,
            reason: e.to_string(),
        }
    })
}

pub fn encode_pendle_market_read_tokens() -> Bytes {
    Bytes::from(IPendleMarket::readTokensCall {}.abi_encode())
}

pub fn decode_pendle_market_tokens(
    raw: &[u8],
) -> Result<DecodedPendleMarketTokens, AbiDecodeError> {
    let r = IPendleMarket::readTokensCall::abi_decode_returns(raw).map_err(|e| {
        AbiDecodeError::Decode {
            call: "IPendleMarket::readTokens",
            reason: e.to_string(),
        }
    })?;
    Ok(DecodedPendleMarketTokens {
        sy: r.sy,
        pt: r.pt,
        yt: r.yt,
    })
}

/// Encodes `IPendleRouterV4::swapExactTokenForPt` for 1x unlevered PT acquisition.
pub fn encode_pendle_swap_exact_token_for_pt(
    receiver: Address,
    market: Address,
    min_pt_out: U256,
    token_in: Address,
    net_token_in: U256,
    token_mint_sy: Address,
) -> Bytes {
    let call = IPendleRouterV4::swapExactTokenForPtCall {
        receiver,
        market,
        minPtOut: min_pt_out,
        guessPtOut: IPendleRouterV4::ApproxParams {
            guessMin: min_pt_out,
            guessMax: U256::MAX,
            guessOffchain: U256::ZERO,
            maxIteration: U256::from(256u64),
            eps: U256::from(10_000_000_000_000u64), // 1e13 (0.001% precision)
        },
        input: IPendleRouterV4::TokenInput {
            tokenIn: token_in,
            netTokenIn: net_token_in,
            tokenMintSy: token_mint_sy,
            pendleSwap: Address::ZERO,
            swapData: IPendleRouterV4::SwapData {
                swapType: 0,
                extRouter: Address::ZERO,
                extCalldata: Bytes::new(),
                needScale: false,
            },
        },
        limit: IPendleRouterV4::LimitOrderData {
            limitRouter: Address::ZERO,
            epsSkipMarket: U256::ZERO,
            normalFills: Vec::new(),
            flashFills: Vec::new(),
            optData: Bytes::new(),
        },
    };
    Bytes::from(call.abi_encode())
}

/// Encodes `IPendleRouterV4::redeemPyToToken` for post-maturity PT redemption back to loan/underlying.
pub fn encode_pendle_redeem_py_to_token(
    receiver: Address,
    yt: Address,
    net_py_in: U256,
    token_out: Address,
    min_token_out: U256,
    token_redeem_sy: Address,
) -> Bytes {
    let call = IPendleRouterV4::redeemPyToTokenCall {
        receiver,
        yt,
        netPyIn: net_py_in,
        output: IPendleRouterV4::TokenOutput {
            tokenOut: token_out,
            minTokenOut: min_token_out,
            tokenRedeemSy: token_redeem_sy,
            pendleSwap: Address::ZERO,
            swapData: IPendleRouterV4::SwapData {
                swapType: 0,
                extRouter: Address::ZERO,
                extCalldata: Bytes::new(),
                needScale: false,
            },
        },
    };
    Bytes::from(call.abi_encode())
}

// ── Exact Zero-`f64` Integer Yield, Decimal-Normalization & Carry Math ───────────────────────

/// Computes `ceil(silo_trusd / total_assets * 10_000)` in integer basis points.
/// Rounding **up** guarantees that any ratio marginally above `35.00%` (`3500 bps`) trips
/// the Silo stress circuit breaker.
pub fn silo_ratio_bps_ceil(silo_trusd_raw: U256, total_assets_raw: U256) -> Result<u32, MathError> {
    if total_assets_raw.is_zero() {
        return Err(MathError::DivisionByZero);
    }
    let ratio = mul_div_ceil(silo_trusd_raw, U256::from(BPS_DENOM_U64), total_assets_raw)?;
    u32::try_from(ratio).map_err(|_| MathError::Overflow)
}

/// Computes `ceil(total_borrow / total_supply * 10_000)` in integer basis points.
/// Rounding **up** is conservative for Morpho IRM kink protection (`<= 8950` entry / `>= 9150` deleverage).
pub fn morpho_utilization_bps_ceil(
    total_borrow_assets: U256,
    total_supply_assets: U256,
) -> Result<u32, MathError> {
    if total_supply_assets.is_zero() {
        return Err(MathError::DivisionByZero);
    }
    let util = mul_div_ceil(
        total_borrow_assets,
        U256::from(BPS_DENOM_U64),
        total_supply_assets,
    )?;
    u32::try_from(util).map_err(|_| MathError::Overflow)
}

/// Computes `ceil(|spot_usd_e8 - fair_nav_usd_e8| * 10_000 / fair_nav_usd_e8)` in integer bps.
/// Fails loudly if `spot_usd_e8 <= 0` or `fair_nav_usd_e8 <= 0`.
pub fn peg_deviation_bps_ceil(spot_usd_e8: i64, fair_nav_usd_e8: i64) -> Result<u32, MathError> {
    if spot_usd_e8 <= 0 {
        return Err(MathError::InvalidPrice(spot_usd_e8));
    }
    if fair_nav_usd_e8 <= 0 {
        return Err(MathError::InvalidPrice(fair_nav_usd_e8));
    }
    let diff = (spot_usd_e8 as i128).abs_diff(fair_nav_usd_e8 as i128);
    let bps = mul_div_ceil(
        U256::from(diff),
        U256::from(BPS_DENOM_U64),
        U256::from(fair_nav_usd_e8 as u64),
    )?;
    u32::try_from(bps).map_err(|_| MathError::Overflow)
}

/// Computes signed integer `floor((out - in) * 10_000 / in)` in basis points.
/// Rounding **down** (toward `-inf`) guarantees gross spread is never overstated.
pub fn cycle_gross_bps_floor(amount_in: U256, amount_out: U256) -> Result<Bps, MathError> {
    if amount_in.is_zero() {
        return Err(MathError::DivisionByZero);
    }
    if amount_out >= amount_in {
        let gain = amount_out - amount_in;
        let bps = mul_div_floor(gain, U256::from(BPS_DENOM_U64), amount_in)?;
        let val = i32::try_from(bps).map_err(|_| MathError::Overflow)?;
        Ok(Bps(val))
    } else {
        let loss = amount_in - amount_out;
        let bps = mul_div_ceil(loss, U256::from(BPS_DENOM_U64), amount_in)?;
        let mag = i32::try_from(bps).map_err(|_| MathError::Overflow)?;
        Ok(Bps(-mag))
    }
}

/// Computes opportunity carry cost in basis points for holding capital locked over `duration_s`
/// at `carry_apy_bps` annual rate, rounding **up** (conservative).
pub fn holding_carry_cost_bps_ceil(carry_apy_bps: u32, duration_s: u64) -> Result<u32, MathError> {
    let cost = mul_div_ceil(
        U256::from(carry_apy_bps as u64),
        U256::from(duration_s),
        U256::from(SECONDS_PER_YEAR),
    )?;
    u32::try_from(cost).map_err(|_| MathError::Overflow)
}

/// Annualizes one-way entry/exit swap slippage (`slippage_bps`) over `seconds_to_expiry`,
/// rounding **up** (`ceil(slippage_bps * 31_536_000 / seconds_to_expiry)`) so short-expiry
/// drag (like `PT-USD3` 7.5d) is never understated.
pub fn annualized_slippage_bps_ceil(
    slippage_bps: u32,
    seconds_to_expiry: u64,
) -> Result<u32, MathError> {
    if seconds_to_expiry == 0 {
        return Err(MathError::DivisionByZero);
    }
    let ann = mul_div_ceil(
        U256::from(slippage_bps as u64),
        U256::from(SECONDS_PER_YEAR),
        U256::from(seconds_to_expiry),
    )?;
    u32::try_from(ann).map_err(|_| MathError::Overflow)
}

/// Exact integer net unlevered carry for a Pendle PT <-> Morpho Blue position:
/// `implied_apy_bps - borrow_apy_bps - annualized_slippage_bps_ceil(entry_slippage_bps, seconds_to_expiry)`.
pub fn pendle_net_unlevered_carry_bps(
    implied_apy_bps: i32,
    borrow_apy_bps: i32,
    entry_slippage_bps: u32,
    seconds_to_expiry: u64,
) -> Result<i32, MathError> {
    let ann_slip = annualized_slippage_bps_ceil(entry_slippage_bps, seconds_to_expiry)?;
    let ann_slip_i32 = i32::try_from(ann_slip).map_err(|_| MathError::Overflow)?;
    let gross_spread = implied_apy_bps
        .checked_sub(borrow_apy_bps)
        .ok_or(MathError::Underflow)?;
    gross_spread
        .checked_sub(ann_slip_i32)
        .ok_or(MathError::Underflow)
}

/// Normalizes an arbitrary ERC-20 raw amount (e.g. `6`-dec `PT-USD3` or `18`-dec `PT-reUSD`)
/// to 18-decimal base units, rounding **down** (conservative for collateral/output amounts).
pub fn normalize_to_e18_floor(amount: RawAmount, decimals: u8) -> Result<U256, MathError> {
    amount.rescale_floor(decimals, 18).map(|r| r.0)
}

/// Normalizes an arbitrary ERC-20 raw amount to 18-decimal base units, rounding **up**
/// (conservative for debt/cost amounts).
pub fn normalize_to_e18_ceil(amount: RawAmount, decimals: u8) -> Result<U256, MathError> {
    amount.rescale_ceil(decimals, 18).map(|r| r.0)
}

/// Computes the decimal-normalized implied PT price in loan-token units scaled to `1e-8` (`e8`)
/// from a Pendle SDK swap quote `(loan_in_raw -> pt_out_raw)`.
///
/// Correctly handles mixed decimals:
/// - `6`-dec `USDC` -> `6`-dec `PT-USD3`
/// - `6`-dec `USDT`/`USDC` -> `18`-dec `PT-reUSD` / `PT-fxSAVE` / `PT-siUSD`
///
/// Rounds **up** (`ceil`) so entry cost per PT is never understated.
pub fn pt_entry_price_in_loan_e8_ceil(
    loan_in_raw: RawAmount,
    loan_decimals: u8,
    pt_out_raw: RawAmount,
    pt_decimals: u8,
) -> Result<i64, MathError> {
    if loan_in_raw.is_zero() || pt_out_raw.is_zero() {
        return Err(MathError::InsufficientLiquidity);
    }
    let loan_e18 = normalize_to_e18_ceil(loan_in_raw, loan_decimals)?;
    let pt_e18 = normalize_to_e18_floor(pt_out_raw, pt_decimals)?;
    if pt_e18.is_zero() {
        return Err(MathError::DivisionByZero);
    }
    let px = mul_div_ceil(loan_e18, U256::from(100_000_000u64), pt_e18)?;
    i64::try_from(px).map_err(|_| MathError::Overflow)
}

/// Normalizes a Morpho Blue `IOracle.price()` value (which is scaled by
/// `10^(36 + loan_decimals - collateral_decimals)`) into `1e-8` loan units per 1 PT.
///
/// Prevents the `10^12` scaling bug when comparing `6`-dec PTs (`PT-USD3`, oracle scale `10^36`)
/// against `18`-dec PTs (`PT-reUSD`/`PT-fxSAVE`/`PT-siUSD`, oracle scale `10^24`).
pub fn normalize_morpho_oracle_price_e8_floor(
    oracle_price_raw: U256,
    collateral_decimals: u8,
    loan_decimals: u8,
) -> Result<i64, MathError> {
    if oracle_price_raw.is_zero() {
        return Err(MathError::InvalidPrice(0));
    }
    let _ = pow10_u256(collateral_decimals)?;
    let _ = pow10_u256(loan_decimals)?;
    let scale_exp_i16 = 36i16 + (loan_decimals as i16) - (collateral_decimals as i16);
    if scale_exp_i16 < 0 {
        return Err(MathError::InvalidDecimals(collateral_decimals));
    }
    // We want floor(oracle_price_raw * 10^8 / 10^scale_exp).
    let net_div_exp = scale_exp_i16 - 8;
    let px = if net_div_exp >= 0 {
        let denom = pow10_u256(net_div_exp as u8)?;
        mul_div_floor(oracle_price_raw, U256::from(1u64), denom)?
    } else {
        let mult = pow10_u256((-net_div_exp) as u8)?;
        oracle_price_raw
            .checked_mul(mult)
            .ok_or(MathError::Overflow)?
    };
    i64::try_from(px).map_err(|_| MathError::Overflow)
}

/// Computes expected raw PT output for `loan_amount_usd_e8` normalized to `pt_decimals`,
/// applying a conservative slippage collar (`max_slippage_bps`) rounded **down** for `min_out_guard`.
pub fn compute_pt_min_out_raw(
    loan_in_raw: RawAmount,
    loan_decimals: u8,
    pt_out_quote_raw: RawAmount,
    pt_decimals: u8,
    target_loan_in_raw: RawAmount,
    max_slippage_bps: u32,
) -> Result<RawAmount, MathError> {
    if loan_in_raw.is_zero() || pt_out_quote_raw.is_zero() || target_loan_in_raw.is_zero() {
        return Err(MathError::InsufficientLiquidity);
    }
    if max_slippage_bps > BPS_DENOM_U64 as u32 {
        return Err(MathError::Overflow);
    }
    // Validate decimals explicitly.
    let _ = pow10_u256(loan_decimals)?;
    let _ = pow10_u256(pt_decimals)?;
    // Scale quote linearly to target_loan_in_raw and apply (10_000 - max_slippage_bps) / 10_000 floor.
    let scaled_pt = mul_div_floor(pt_out_quote_raw.0, target_loan_in_raw.0, loan_in_raw.0)?;
    let min_out = mul_div_floor(
        scaled_pt,
        U256::from(BPS_DENOM_U64 - max_slippage_bps as u64),
        U256::from(BPS_DENOM_U64),
    )?;
    Ok(RawAmount(min_out))
}

/// Computes conservative 1x unlevered fixed-yield implied APY directly from a tradable Pendle
/// SDK swap quote `(loan_in_raw -> pt_out_raw)` over `seconds_to_expiry`, in integer basis points.
///
/// Assuming 1 PT redeems to 1 accounting-asset unit at maturity:
/// - Positive discount (`pt_e18 >= loan_e18`): rounds **DOWN** (`floor`), never overstating yield.
/// - Negative premium (`pt_e18 < loan_e18`): rounds **UP** in loss magnitude (`-ceil`), never
///   understating negative yield.
pub fn pt_quote_implied_apy_bps_floor(
    loan_in_raw: RawAmount,
    loan_decimals: u8,
    pt_out_raw: RawAmount,
    pt_decimals: u8,
    seconds_to_expiry: u64,
) -> Result<i32, MathError> {
    if seconds_to_expiry == 0 {
        return Err(MathError::DivisionByZero);
    }
    if loan_in_raw.is_zero() || pt_out_raw.is_zero() {
        return Err(MathError::InsufficientLiquidity);
    }
    let loan_e18 = normalize_to_e18_ceil(loan_in_raw, loan_decimals)?;
    let pt_e18 = normalize_to_e18_floor(pt_out_raw, pt_decimals)?;
    if loan_e18.is_zero() || pt_e18.is_zero() {
        return Err(MathError::DivisionByZero);
    }
    let denom = loan_e18
        .checked_mul(U256::from(seconds_to_expiry))
        .ok_or(MathError::Overflow)?;
    let annual_bps_num = U256::from(BPS_DENOM_U64)
        .checked_mul(U256::from(SECONDS_PER_YEAR))
        .ok_or(MathError::Overflow)?;
    if pt_e18 >= loan_e18 {
        let gain = pt_e18 - loan_e18;
        let bps = mul_div_floor(gain, annual_bps_num, denom)?;
        i32::try_from(bps).map_err(|_| MathError::Overflow)
    } else {
        let loss = loan_e18 - pt_e18;
        let bps = mul_div_ceil(loss, annual_bps_num, denom)?;
        let mag = i32::try_from(bps).map_err(|_| MathError::Overflow)?;
        Ok(-mag)
    }
}

/// Exact integer 1x unlevered Pendle PT fixed yield after annualized swap slippage:
/// `quote_implied_apy_bps - annualized_slippage_bps_ceil(entry_slippage_bps, seconds_to_expiry)`.
pub fn pendle_net_fixed_apy_bps(
    quote_implied_apy_bps: i32,
    entry_slippage_bps: u32,
    seconds_to_expiry: u64,
) -> Result<i32, MathError> {
    let ann_slip = annualized_slippage_bps_ceil(entry_slippage_bps, seconds_to_expiry)?;
    let ann_slip_i32 = i32::try_from(ann_slip).map_err(|_| MathError::Overflow)?;
    quote_implied_apy_bps
        .checked_sub(ann_slip_i32)
        .ok_or(MathError::Underflow)
}

/// Computes conservative holding-period expected gross profit in `UsdE8` for an honest **1x
/// unlevered** Pendle PT fixed-yield carry position over `hold_seconds`, using pure integer math.
///
/// Formula (conservative floor):
/// `holding_profit = floor(equity_usd_e8 * net_fixed_apy_bps * hold_seconds / (10_000 * 31_536_000))`
pub fn pendle_unlevered_holding_gross_profit_usd_e8_floor(
    equity_usd_e8: UsdE8,
    net_fixed_apy_bps: i32,
    hold_seconds: u64,
) -> Result<UsdE8, MathError> {
    if equity_usd_e8.0 <= 0 {
        return Err(MathError::NegativeAmount);
    }
    if net_fixed_apy_bps <= 0 || hold_seconds == 0 {
        return Ok(UsdE8::ZERO);
    }
    let annual_usd = mul_div_floor(
        U256::from(equity_usd_e8.0 as u128),
        U256::from(net_fixed_apy_bps as u64),
        U256::from(BPS_DENOM_U64),
    )?;
    let period_usd = mul_div_floor(
        annual_usd,
        U256::from(hold_seconds),
        U256::from(SECONDS_PER_YEAR),
    )?;
    let as_u128 = u128::try_from(period_usd).map_err(|_| MathError::Overflow)?;
    let as_i128 = i128::try_from(as_u128).map_err(|_| MathError::Overflow)?;
    Ok(UsdE8(as_i128))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn verified_strusd_and_morpho_selectors_match_onchain_keccak() {
        // Measured live in Wave 2 verify_03_erc4626_pendle.json
        assert_eq!(IStakedTrUsd::cooldownSharesCall::SELECTOR, [0x93, 0x43, 0xd9, 0xe1]);
        assert_eq!(IStakedTrUsd::cooldownAssetsCall::SELECTOR, [0xcd, 0xac, 0x52, 0xed]);
        assert_eq!(IStakedTrUsd::unstakeCall::SELECTOR, [0xf2, 0x88, 0x8d, 0xbb]);
        assert_eq!(IStakedTrUsd::cooldownsCall::SELECTOR, [0x01, 0x32, 0x0f, 0xe2]);
        assert_eq!(IStakedTrUsd::cooldownDurationCall::SELECTOR, [0x35, 0x26, 0x93, 0x15]);
        assert_eq!(IStakedTrUsd::convertToAssetsCall::SELECTOR, [0x07, 0xa2, 0xd1, 0x3a]);
        assert_eq!(IStakedTrUsd::previewRedeemCall::SELECTOR, [0x4c, 0xda, 0xd5, 0x06]);
        assert_eq!(IStakedTrUsd::totalAssetsCall::SELECTOR, [0x01, 0xe1, 0xd1, 0x14]);
        assert_eq!(IStakedTrUsd::siloCall::SELECTOR, [0xeb, 0x3b, 0xeb, 0x29]);

        // Morpho Blue verified selectors
        assert_eq!(IMorphoBlue::positionCall::SELECTOR, [0x93, 0xc5, 0x20, 0x62]);
        assert_eq!(IMorphoBlue::marketCall::SELECTOR, [0x5c, 0x60, 0xe3, 0x9a]);
        assert_eq!(IMorphoBlue::idToMarketParamsCall::SELECTOR, [0x2c, 0x3c, 0x91, 0x57]);
    }

    #[test]
    fn verified_clean_pendle_morpho_market_ids_match_keccak_of_params() {
        for m in VERIFIED_CLEAN_PENDLE_MARKETS {
            let computed = compute_morpho_market_id(&m.morpho_market_params());
            assert_eq!(
                computed, m.morpho_market_id,
                "Morpho market ID mismatch for {}",
                m.label
            );
            assert!(
                !is_hard_blocked_market(m.pt_token, m.underlying_address, m.label),
                "clean market {} must not be hard-blocked",
                m.label
            );
        }
        assert!(is_hard_blocked_market(
            BLOCKED_PT_APYUSD_11FEB2027,
            BLOCKED_APYUSD_TOKEN,
            "PT-apyUSD-11FEB2027"
        ));
        assert!(is_hard_blocked_market(
            BLOCKED_PT_APXUSD_11FEB2027,
            BLOCKED_APXUSD_TOKEN,
            "PT-apxUSD-11FEB2027"
        ));
        assert!(is_hard_blocked_market(
            BLOCKED_PT_USD3_17DEC2026,
            BLOCKED_USD3_TOKEN,
            "PT-USD3-17DEC2026"
        ));
    }

    #[test]
    fn decimal_normalization_handles_6dec_and_18dec_pts_identically() {
        // 6-dec USDC (10,000 USDC = 10_000_000_000) -> 6-dec PT-USD3 (10,121.150020 PT = 10_121_150_020)
        // Implied PT price ~ $0.988030
        let px_6dec = pt_entry_price_in_loan_e8_ceil(
            RawAmount::from_u128(10_000_000_000),
            6,
            RawAmount::from_u128(10_121_150_020),
            6,
        )
        .unwrap();
        assert_eq!(px_6dec, 98_803_002); // $0.98803002 (rounded up)

        // 6-dec USDT (10,000 USDT = 10_000_000_000) -> 18-dec PT-reUSD (10,342.614281287280691954 PT)
        // Implied PT price ~ $0.966874
        let px_18dec = pt_entry_price_in_loan_e8_ceil(
            RawAmount::from_u128(10_000_000_000),
            6,
            RawAmount::from_u128(10_342_614_281_287_280_691_954),
            18,
        )
        .unwrap();
        assert_eq!(px_18dec, 96_687_354); // $0.96687354

        // Morpho oracle normalization:
        // 6-dec PT-USD3 / 6-dec USDC -> scale = 10^(36 + 6 - 6) = 10^36
        let oracle_6dec = U256::from(995_875_031_709u128) * pow10_u256(24).unwrap();
        let norm_6dec = normalize_morpho_oracle_price_e8_floor(oracle_6dec, 6, 6).unwrap();
        assert_eq!(norm_6dec, 99_587_503); // $0.99587503

        // 18-dec PT-reUSD / 6-dec USDT -> scale = 10^(36 + 6 - 18) = 10^24
        let oracle_18dec = U256::from(966_255_000_000_000_000_000_000u128);
        let norm_18dec = normalize_morpho_oracle_price_e8_floor(oracle_18dec, 18, 6).unwrap();
        assert_eq!(norm_18dec, 96_625_500); // $0.96625500
    }

    #[test]
    fn annualized_slippage_and_net_carry_catch_short_expiry_trap_and_confirm_clean_carry() {
        // Trap: PT-USD3-17DEC2026 (7.53 days = 650_592s), implied 1537 bps, borrow 1351 bps, slippage 18 bps
        // Annualized slippage = ceil(18 * 31_536_000 / 650_592) = 873 bps -> net carry = 1537 - 1351 - 873 = -687 bps!
        let usd3_net = pendle_net_unlevered_carry_bps(1_537, 1_351, 18, 650_592).unwrap();
        assert_eq!(usd3_net, -687);

        // Clean: PT-reUSD-20MAY2027 (161.53 days = 13_956_192s), implied 807 bps, borrow 404 bps, slippage 15 bps
        // Annualized slippage = ceil(15 * 31_536_000 / 13_956_192) = 34 bps -> net carry = 807 - 404 - 34 = +369 bps!
        let reusd_net = pendle_net_unlevered_carry_bps(807, 404, 15, 13_956_192).unwrap();
        assert_eq!(reusd_net, 369);
    }

    #[test]
    fn silo_ratio_and_peg_deviation_round_up_conservatively() {
        // 35.0001% must ceil to 3501 > 3500
        let ratio = silo_ratio_bps_ceil(U256::from(35_000_100u64), U256::from(100_000_000u64)).unwrap();
        assert_eq!(ratio, 3_501);

        // apxUSD $0.8903 vs $1.0000 => 1097 bps > 50 bps
        let dev = peg_deviation_bps_ceil(89_030_000, 100_000_000).unwrap();
        assert_eq!(dev, 1_097);

        // trUSD $0.9985 vs $1.0000 => 15 bps <= 50 bps
        let clean_dev = peg_deviation_bps_ceil(99_850_000, 100_000_000).unwrap();
        assert_eq!(clean_dev, 15);
    }

    #[test]
    fn quote_implied_apy_and_unlevered_1x_profit_are_conservative_and_decimal_safe() {
        // PT-reUSD: $10,000 USDT (6-dec) -> 10,342.614281287280691954 PT (18-dec) over 161.464 days
        let reusd_apy = pt_quote_implied_apy_bps_floor(
            RawAmount::from_u128(10_000_000_000),
            6,
            RawAmount::from_u128(10_342_614_281_287_280_691_954),
            18,
            13_950_529,
        )
        .unwrap();
        assert_eq!(reusd_apy, 774);

        // Stale/mismatched PT-fxSAVE quote ($10k -> 10,097.967 PT over 140.464 days) implies ~254 bps,
        // NOT 608 bps!
        let fxsave_stale_apy = pt_quote_implied_apy_bps_floor(
            RawAmount::from_u128(10_000_000_000),
            6,
            RawAmount::from_u128(10_097_967_275_758_009_155_500),
            18,
            12_136_129,
        )
        .unwrap();
        assert_eq!(fxsave_stale_apy, 254);

        // 6-dec PT premium (paid $10,000 for 9,900 PT over 90 days) -> negative yield rounded conservatively
        let neg_apy = pt_quote_implied_apy_bps_floor(
            RawAmount::from_u128(10_000_000_000),
            6,
            RawAmount::from_u128(9_900_000_000),
            6,
            90 * SECONDS_PER_DAY,
        )
        .unwrap();
        assert!(neg_apy <= -405);

        // Honest 1x unlevered profit: $2,500 at 740 bps net APY over 30 days = floor($2500 * 0.074 * 30/365) = $15.20547945
        let profit_1x = pendle_unlevered_holding_gross_profit_usd_e8_floor(
            UsdE8::from_dollars(2_500),
            740,
            30 * SECONDS_PER_DAY,
        )
        .unwrap();
        assert_eq!(profit_1x.0, 1_520_547_945);
    }

    #[test]
    fn pendle_router_and_multicall3_meta_encoders_produce_valid_calldata() {
        let swap_cd = encode_pendle_swap_exact_token_for_pt(
            Address::repeat_byte(0x11),
            PENDLE_MARKET_REUSD_20MAY2027,
            U256::from(2_500u64),
            USDT_ETH,
            U256::from(2_500_000_000u64),
            USDT_ETH,
        );
        assert_eq!(&swap_cd[..4], &IPendleRouterV4::swapExactTokenForPtCall::SELECTOR);

        let redeem_cd = encode_pendle_redeem_py_to_token(
            Address::repeat_byte(0x11),
            Address::repeat_byte(0x22),
            U256::from(2_500u64),
            USDT_ETH,
            U256::from(2_490_000_000u64),
            REUSD_UNDERLYING,
        );
        assert_eq!(&redeem_cd[..4], &IPendleRouterV4::redeemPyToTokenCall::SELECTOR);

        // Canonical Multicall3 selectors
        assert_eq!(
            IMulticall3BlockMeta::getBasefeeCall::SELECTOR,
            [0x3e, 0x64, 0xa6, 0x96]
        );
        assert_eq!(
            IMulticall3BlockMeta::getCurrentBlockTimestampCall::SELECTOR,
            [0x0f, 0x28, 0xc9, 0x7d]
        );
    }
}
