use std::fmt;
use std::str::FromStr;

use alloy_primitives::aliases::U512;
use alloy_primitives::{Address, I256, U256};
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Maximum supported ERC-20 token decimals (`10^36` fits comfortably in `U256`).
pub const MAX_TOKEN_DECIMALS: u8 = 36;

/// Fixed-point 1e-8 USD scale matching `mm_core::SCALE`.
pub const USD_E8_SCALE: i128 = 100_000_000;

/// Basis points denominator (`10_000 = 100.00%`).
pub const BPS_DENOM: i128 = 10_000;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ChainIdParseError {
    #[error("unknown chain identifier '{0}'")]
    Unknown(String),
}

/// Supported EVM chains across the DeFi execution engine.
#[repr(u64)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum ChainId {
    Ethereum = 1,
    Bsc = 56,
    Unichain = 130,
    Polygon = 137,
    Monad = 143,
    Sonic = 146,
    HyperEvm = 999,
    Base = 8453,
    Arbitrum = 42161,
    Avalanche = 43114,
}

impl ChainId {
    pub const ALL: &'static [Self] = &[
        Self::Ethereum,
        Self::Bsc,
        Self::Unichain,
        Self::Polygon,
        Self::Monad,
        Self::Sonic,
        Self::HyperEvm,
        Self::Base,
        Self::Arbitrum,
        Self::Avalanche,
    ];

    #[inline]
    pub const fn chain_id(self) -> u64 {
        self as u64
    }

    #[inline]
    pub const fn from_u64(id: u64) -> Option<Self> {
        match id {
            1 => Some(Self::Ethereum),
            56 => Some(Self::Bsc),
            130 => Some(Self::Unichain),
            137 => Some(Self::Polygon),
            143 => Some(Self::Monad),
            146 => Some(Self::Sonic),
            999 => Some(Self::HyperEvm),
            8453 => Some(Self::Base),
            42161 => Some(Self::Arbitrum),
            43114 => Some(Self::Avalanche),
            _ => None,
        }
    }

    #[inline]
    pub const fn slug(self) -> &'static str {
        match self {
            Self::Ethereum => "ethereum",
            Self::Bsc => "bsc",
            Self::Unichain => "unichain",
            Self::Polygon => "polygon",
            Self::Monad => "monad",
            Self::Sonic => "sonic",
            Self::HyperEvm => "hyperevm",
            Self::Base => "base",
            Self::Arbitrum => "arbitrum",
            Self::Avalanche => "avalanche",
        }
    }

    pub fn from_slug(s: &str) -> Result<Self, ChainIdParseError> {
        let lower = s.trim().to_ascii_lowercase();
        match lower.as_str() {
            "ethereum" | "eth" | "mainnet" | "1" => Ok(Self::Ethereum),
            "bsc" | "bnb" | "56" => Ok(Self::Bsc),
            "unichain" | "130" => Ok(Self::Unichain),
            "polygon" | "matic" | "pol" | "137" => Ok(Self::Polygon),
            "monad" | "143" => Ok(Self::Monad),
            "sonic" | "146" => Ok(Self::Sonic),
            "hyperevm" | "hyper_evm" | "999" => Ok(Self::HyperEvm),
            "base" | "8453" => Ok(Self::Base),
            "arbitrum" | "arb" | "arbitrum-one" | "42161" => Ok(Self::Arbitrum),
            "avalanche" | "avax" | "43114" => Ok(Self::Avalanche),
            _ => Err(ChainIdParseError::Unknown(s.to_string())),
        }
    }
}

impl fmt::Display for ChainId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}({})", self.slug(), self.chain_id())
    }
}

impl FromStr for ChainId {
    type Err = ChainIdParseError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::from_slug(s)
    }
}

/// Checked integer arithmetic errors for DeFi pricing, sizing, gas, and risk math.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum MathError {
    #[error("integer overflow")]
    Overflow,
    #[error("integer underflow")]
    Underflow,
    #[error("division by zero")]
    DivisionByZero,
    #[error("invalid token decimals {0}: must be <= {MAX_TOKEN_DECIMALS}")]
    InvalidDecimals(u8),
    #[error("invalid non-positive token price {0}")]
    InvalidPrice(i64),
    #[error("negative amount not allowed in unsigned conversion")]
    NegativeAmount,
    #[error("invalid fee rate {fee_ppm} ppm (must be < 1_000_000)")]
    InvalidFeePpm { fee_ppm: u32 },
    #[error("invalid gas fee parameters: max_fee={max_fee_wei}, base_fee={base_fee_wei}, priority={priority_wei}")]
    InvalidGasParams {
        max_fee_wei: u128,
        base_fee_wei: u128,
        priority_wei: u128,
    },
    #[error("insufficient liquidity or zero input for swap quote")]
    InsufficientLiquidity,
}

/// Computes `10^decimals` as `U256`, failing loudly if `decimals > MAX_TOKEN_DECIMALS`.
#[inline]
pub fn pow10_u256(decimals: u8) -> Result<U256, MathError> {
    if decimals > MAX_TOKEN_DECIMALS {
        return Err(MathError::InvalidDecimals(decimals));
    }
    Ok(U256::from(10u64).pow(U256::from(decimals)))
}

/// Converts a `U512` down to `U256`, returning [`MathError::Overflow`] if any upper limb is non-zero.
#[inline]
pub fn u512_to_u256(val: U512) -> Result<U256, MathError> {
    let limbs = val.as_limbs();
    if (limbs[4] | limbs[5] | limbs[6] | limbs[7]) != 0 {
        return Err(MathError::Overflow);
    }
    Ok(U256::from_limbs([limbs[0], limbs[1], limbs[2], limbs[3]]))
}

/// Exact full-precision `floor(a * b / denom)` using 512-bit intermediate arithmetic.
#[inline]
pub fn mul_div_floor(a: U256, b: U256, denom: U256) -> Result<U256, MathError> {
    if denom.is_zero() {
        return Err(MathError::DivisionByZero);
    }
    let prod: U512 = U512::from(a) * U512::from(b);
    let q: U512 = prod / U512::from(denom);
    u512_to_u256(q)
}

/// Exact full-precision `ceil(a * b / denom)` using 512-bit intermediate arithmetic.
#[inline]
pub fn mul_div_ceil(a: U256, b: U256, denom: U256) -> Result<U256, MathError> {
    if denom.is_zero() {
        return Err(MathError::DivisionByZero);
    }
    let prod: U512 = U512::from(a) * U512::from(b);
    let d: U512 = U512::from(denom);
    let q = prod / d;
    let rem = prod % d;
    let rounded = if rem.is_zero() {
        q
    } else {
        q.checked_add(U512::from(1u64))
            .ok_or(MathError::Overflow)?
    };
    u512_to_u256(rounded)
}

/// Immutable token metadata verified on startup (never assumed!).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TokenMeta {
    pub chain: ChainId,
    pub address: Address,
    pub decimals: u8,
    pub is_fee_on_transfer: bool,
    pub is_rebasing: bool,
}

impl TokenMeta {
    pub fn new(
        chain: ChainId,
        address: Address,
        decimals: u8,
        is_fee_on_transfer: bool,
        is_rebasing: bool,
    ) -> Result<Self, MathError> {
        if decimals > MAX_TOKEN_DECIMALS {
            return Err(MathError::InvalidDecimals(decimals));
        }
        Ok(Self {
            chain,
            address,
            decimals,
            is_fee_on_transfer,
            is_rebasing,
        })
    }

    pub fn validate(&self) -> Result<(), MathError> {
        if self.decimals > MAX_TOKEN_DECIMALS {
            return Err(MathError::InvalidDecimals(self.decimals));
        }
        Ok(())
    }
}

/// Exact unsigned on-chain atomic units (wei / raw ERC-20 base units).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default, Hash, Serialize, Deserialize)]
pub struct RawAmount(pub U256);

impl RawAmount {
    pub const ZERO: Self = Self(U256::ZERO);

    #[inline]
    pub const fn new(raw: U256) -> Self {
        Self(raw)
    }

    #[inline]
    pub fn from_u128(v: u128) -> Self {
        Self(U256::from(v))
    }

    #[inline]
    pub fn is_zero(self) -> bool {
        self.0.is_zero()
    }

    #[inline]
    pub fn checked_add(self, rhs: Self) -> Result<Self, MathError> {
        self.0
            .checked_add(rhs.0)
            .map(Self)
            .ok_or(MathError::Overflow)
    }

    #[inline]
    pub fn checked_sub(self, rhs: Self) -> Result<Self, MathError> {
        self.0
            .checked_sub(rhs.0)
            .map(Self)
            .ok_or(MathError::Underflow)
    }

    /// Converts raw token units to `UsdE8` rounding **down** (conservative for expected proceeds/profit).
    pub fn to_usd_e8_floor(self, decimals: u8, token_price_usd_e8: i64) -> Result<UsdE8, MathError> {
        if token_price_usd_e8 <= 0 {
            return Err(MathError::InvalidPrice(token_price_usd_e8));
        }
        let scale = pow10_u256(decimals)?;
        let usd = mul_div_floor(self.0, U256::from(token_price_usd_e8 as u64), scale)?;
        u256_to_usd_e8(usd)
    }

    /// Converts raw token units to `UsdE8` rounding **up** (conservative for costs, fees, gas, slippage).
    pub fn to_usd_e8_ceil(self, decimals: u8, token_price_usd_e8: i64) -> Result<UsdE8, MathError> {
        if token_price_usd_e8 <= 0 {
            return Err(MathError::InvalidPrice(token_price_usd_e8));
        }
        let scale = pow10_u256(decimals)?;
        let usd = mul_div_ceil(self.0, U256::from(token_price_usd_e8 as u64), scale)?;
        u256_to_usd_e8(usd)
    }

    /// Converts a non-negative `UsdE8` value to raw token units rounding **down**.
    pub fn from_usd_e8_floor(
        usd: UsdE8,
        decimals: u8,
        token_price_usd_e8: i64,
    ) -> Result<Self, MathError> {
        if usd.0 < 0 {
            return Err(MathError::NegativeAmount);
        }
        if token_price_usd_e8 <= 0 {
            return Err(MathError::InvalidPrice(token_price_usd_e8));
        }
        let scale = pow10_u256(decimals)?;
        let raw = mul_div_floor(
            U256::from(usd.0 as u128),
            scale,
            U256::from(token_price_usd_e8 as u64),
        )?;
        Ok(Self(raw))
    }

    /// Converts a non-negative `UsdE8` value to raw token units rounding **up**.
    pub fn from_usd_e8_ceil(
        usd: UsdE8,
        decimals: u8,
        token_price_usd_e8: i64,
    ) -> Result<Self, MathError> {
        if usd.0 < 0 {
            return Err(MathError::NegativeAmount);
        }
        if token_price_usd_e8 <= 0 {
            return Err(MathError::InvalidPrice(token_price_usd_e8));
        }
        let scale = pow10_u256(decimals)?;
        let raw = mul_div_ceil(
            U256::from(usd.0 as u128),
            scale,
            U256::from(token_price_usd_e8 as u64),
        )?;
        Ok(Self(raw))
    }

    /// Rescales between token decimals rounding **down**.
    pub fn rescale_floor(self, from_decimals: u8, to_decimals: u8) -> Result<Self, MathError> {
        let from_scale = pow10_u256(from_decimals)?;
        let to_scale = pow10_u256(to_decimals)?;
        mul_div_floor(self.0, to_scale, from_scale).map(Self)
    }

    /// Rescales between token decimals rounding **up**.
    pub fn rescale_ceil(self, from_decimals: u8, to_decimals: u8) -> Result<Self, MathError> {
        let from_scale = pow10_u256(from_decimals)?;
        let to_scale = pow10_u256(to_decimals)?;
        mul_div_ceil(self.0, to_scale, from_scale).map(Self)
    }
}

/// Exact signed delta in atomic units (PnL / balance diff in native token decimals).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default, Hash, Serialize, Deserialize)]
pub struct SignedAmount(pub I256);

impl SignedAmount {
    pub const ZERO: Self = Self(I256::ZERO);

    #[inline]
    pub fn try_from_raw(raw: RawAmount) -> Result<Self, MathError> {
        I256::try_from(raw.0).map(Self).map_err(|_| MathError::Overflow)
    }

    #[inline]
    pub fn checked_add(self, rhs: Self) -> Result<Self, MathError> {
        self.0
            .checked_add(rhs.0)
            .map(Self)
            .ok_or(MathError::Overflow)
    }

    #[inline]
    pub fn checked_sub(self, rhs: Self) -> Result<Self, MathError> {
        self.0
            .checked_sub(rhs.0)
            .map(Self)
            .ok_or(MathError::Underflow)
    }
}

/// Explicit native gas / ETH / HYPE / MON amount in wei (18 decimals).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default, Hash, Serialize, Deserialize)]
pub struct Wei(pub u128);

impl Wei {
    pub const ZERO: Self = Self(0);

    #[inline]
    pub const fn from_gwei(gwei: u64) -> Self {
        Self((gwei as u128) * 1_000_000_000u128)
    }

    #[inline]
    pub fn checked_add(self, rhs: Self) -> Result<Self, MathError> {
        self.0
            .checked_add(rhs.0)
            .map(Self)
            .ok_or(MathError::Overflow)
    }

    #[inline]
    pub fn checked_sub(self, rhs: Self) -> Result<Self, MathError> {
        self.0
            .checked_sub(rhs.0)
            .map(Self)
            .ok_or(MathError::Underflow)
    }

    #[inline]
    pub fn checked_mul_u64(self, rhs: u64) -> Result<Self, MathError> {
        self.0
            .checked_mul(rhs as u128)
            .map(Self)
            .ok_or(MathError::Overflow)
    }

    /// Converts native wei (18 decimals) to `UsdE8` rounding **up** (conservative for gas costs).
    pub fn to_usd_e8_ceil(self, native_price_usd_e8: i64) -> Result<UsdE8, MathError> {
        RawAmount(U256::from(self.0)).to_usd_e8_ceil(18, native_price_usd_e8)
    }

    /// Converts native wei (18 decimals) to `UsdE8` rounding **down** (conservative for proceeds).
    pub fn to_usd_e8_floor(self, native_price_usd_e8: i64) -> Result<UsdE8, MathError> {
        RawAmount(U256::from(self.0)).to_usd_e8_floor(18, native_price_usd_e8)
    }
}

/// Signed integer basis points (`10_000 = 100.00%`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default, Hash, Serialize, Deserialize)]
pub struct Bps(pub i32);

impl Bps {
    pub const ZERO: Self = Self(0);
    pub const ONE_HUNDRED_PERCENT: Self = Self(10_000);

    /// Applies a non-negative `Bps` multiplier to `amount`, rounding **down**.
    pub fn apply_floor(self, amount: U256) -> Result<U256, MathError> {
        if self.0 < 0 {
            return Err(MathError::NegativeAmount);
        }
        mul_div_floor(amount, U256::from(self.0 as u64), U256::from(10_000u64))
    }

    /// Applies a non-negative `Bps` multiplier to `amount`, rounding **up**.
    pub fn apply_ceil(self, amount: U256) -> Result<U256, MathError> {
        if self.0 < 0 {
            return Err(MathError::NegativeAmount);
        }
        mul_div_ceil(amount, U256::from(self.0 as u64), U256::from(10_000u64))
    }
}

/// USD-denominated exact 1e-8 quote value bridging directly into `mm_core` & `mm_risk`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default, Hash, Serialize, Deserialize)]
pub struct UsdE8(pub i128);

impl UsdE8 {
    pub const ZERO: Self = Self(0);

    #[inline]
    pub const fn from_dollars(dollars: i64) -> Self {
        Self((dollars as i128) * USD_E8_SCALE)
    }

    #[inline]
    pub const fn from_cents(cents: i64) -> Self {
        Self((cents as i128) * (USD_E8_SCALE / 100))
    }

    #[inline]
    pub const fn from_usd_cents(cents: i64) -> Self {
        Self::from_cents(cents)
    }

    #[inline]
    pub fn checked_add(self, rhs: Self) -> Result<Self, MathError> {
        self.0
            .checked_add(rhs.0)
            .map(Self)
            .ok_or(MathError::Overflow)
    }

    #[inline]
    pub fn checked_sub(self, rhs: Self) -> Result<Self, MathError> {
        self.0
            .checked_sub(rhs.0)
            .map(Self)
            .ok_or(MathError::Underflow)
    }

    /// Multiplies `self` by `mult_bps / 10_000` rounding **up** toward `+inf` for non-negative costs.
    pub fn scale_bps_ceil(self, mult_bps: u32) -> Result<Self, MathError> {
        if self.0 < 0 {
            return Err(MathError::NegativeAmount);
        }
        let scaled = mul_div_ceil(
            U256::from(self.0 as u128),
            U256::from(mult_bps as u64),
            U256::from(10_000u64),
        )?;
        u256_to_usd_e8(scaled)
    }

    /// Multiplies `self` by `mult_bps / 10_000` rounding **down** toward `0` for non-negative proceeds.
    pub fn scale_bps_floor(self, mult_bps: u32) -> Result<Self, MathError> {
        if self.0 < 0 {
            return Err(MathError::NegativeAmount);
        }
        let scaled = mul_div_floor(
            U256::from(self.0 as u128),
            U256::from(mult_bps as u64),
            U256::from(10_000u64),
        )?;
        u256_to_usd_e8(scaled)
    }

    /// Computes integer `floor(numerator * 10_000 / denominator)` as `Bps`.
    /// Rounds strictly downward (toward `-inf`) so edge checks are conservative.
    pub fn ratio_bps_floor(numerator: Self, denominator: Self) -> Result<Bps, MathError> {
        if denominator.0 <= 0 {
            return Err(MathError::DivisionByZero);
        }
        let num = numerator
            .0
            .checked_mul(BPS_DENOM)
            .ok_or(MathError::Overflow)?;
        let q = num.div_euclid(denominator.0);
        let bps = i32::try_from(q).map_err(|_| MathError::Overflow)?;
        Ok(Bps(bps))
    }

    /// Display/analytics-only floating point conversion. Never use in risk, pricing, or sizing math.
    #[inline]
    pub fn to_f64(self) -> f64 {
        self.0 as f64 / (USD_E8_SCALE as f64)
    }
}

impl fmt::Display for UsdE8 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let sign = if self.0 < 0 { "-" } else { "" };
        let abs = self.0.unsigned_abs();
        let whole = abs / (USD_E8_SCALE as u128);
        let frac = (abs % (USD_E8_SCALE as u128)) / 1_000_000;
        write!(f, "{sign}${whole}.{frac:02}")
    }
}

#[inline]
fn u256_to_usd_e8(v: U256) -> Result<UsdE8, MathError> {
    let as_u128 = u128::try_from(v).map_err(|_| MathError::Overflow)?;
    let as_i128 = i128::try_from(as_u128).map_err(|_| MathError::Overflow)?;
    Ok(UsdE8(as_i128))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chain_id_round_trips_all_ten_chains() {
        assert_eq!(ChainId::ALL.len(), 10);
        for &chain in ChainId::ALL {
            assert_eq!(ChainId::from_u64(chain.chain_id()), Some(chain));
            assert_eq!(ChainId::from_slug(chain.slug()).unwrap(), chain);
            assert_eq!(chain.slug().parse::<ChainId>().unwrap(), chain);
        }
        assert_eq!(ChainId::from_u64(999_999), None);
        assert!(ChainId::from_slug("unknown-chain").is_err());
    }

    #[test]
    fn conservative_rounding_separates_proceeds_floor_from_costs_ceil() {
        // 1 wei of ETH at $3,000.00000000 => 3_000 * 1e8 / 1e18 = 0.0000003 USD_E8 units.
        // Floor for proceeds MUST be 0; Ceil for costs MUST be 1.
        let one_wei = Wei(1);
        let eth_price_e8 = 3_000 * 100_000_000i64;
        assert_eq!(one_wei.to_usd_e8_floor(eth_price_e8).unwrap(), UsdE8(0));
        assert_eq!(one_wei.to_usd_e8_ceil(eth_price_e8).unwrap(), UsdE8(1));

        // Exact division: 1.0 USDC (6 decimals) at $1.00 = exactly 100_000_000 UsdE8 in both directions.
        let one_usdc = RawAmount::from_u128(1_000_000);
        assert_eq!(
            one_usdc.to_usd_e8_floor(6, 100_000_000).unwrap(),
            UsdE8::from_dollars(1)
        );
        assert_eq!(
            one_usdc.to_usd_e8_ceil(6, 100_000_000).unwrap(),
            UsdE8::from_dollars(1)
        );
    }

    #[test]
    fn overflow_and_invalid_decimals_fail_loudly() {
        assert_eq!(
            TokenMeta::new(ChainId::Ethereum, Address::ZERO, 37, false, false),
            Err(MathError::InvalidDecimals(37))
        );
        assert_eq!(
            RawAmount(U256::MAX).to_usd_e8_floor(18, 100_000_000),
            Err(MathError::Overflow)
        );
        assert_eq!(
            RawAmount(U256::from(100u64)).to_usd_e8_floor(6, 0),
            Err(MathError::InvalidPrice(0))
        );
        assert_eq!(
            RawAmount(U256::from(100u64)).to_usd_e8_ceil(6, -1),
            Err(MathError::InvalidPrice(-1))
        );
        assert_eq!(
            mul_div_floor(U256::from(10u64), U256::from(20u64), U256::ZERO),
            Err(MathError::DivisionByZero)
        );
    }

    #[test]
    fn ratio_bps_floor_rounds_conservatively_toward_negative_infinity() {
        // $0.1499 profit on $100 notional = 14.99 bps -> floor = 14 bps (NOT 15)
        let bps = UsdE8::ratio_bps_floor(UsdE8(14_990_000), UsdE8::from_dollars(100)).unwrap();
        assert_eq!(bps, Bps(14));

        // -$0.01 loss on $100 notional = -1.0 bps -> -1 bps; -$0.005 = -0.5 bps -> floor = -1 bps
        let neg_bps = UsdE8::ratio_bps_floor(UsdE8(-500_000), UsdE8::from_dollars(100)).unwrap();
        assert_eq!(neg_bps, Bps(-1));
    }
}
