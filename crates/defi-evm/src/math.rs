use alloy_primitives::aliases::U512;
use alloy_primitives::U256;
use mm_defi_core::{MathError, UsdE8, Wei, mul_div_floor, u512_to_u256};
use serde::{Deserialize, Serialize};

/// Parts-per-million fee denominator (`1_000_000 = 100%`, `3_000 = 30 bps = 0.30%`).
pub const FEE_PPM_DENOM: u32 = 1_000_000;

/// Uniswap V3 Q96 fixed-point factor (`2^96`).
pub fn q96_u256() -> U256 {
    U256::from(1u64) << 96
}

/// Minimum valid Uniswap V3 `sqrtPriceX96` (`MIN_SQRT_RATIO`).
pub const MIN_SQRT_RATIO_U128: u128 = 4_295_128_739;

/// Exact Uniswap V2 constant-product output quote using fee in basis points (`30` = 0.30%).
/// Uses full 512-bit intermediate arithmetic and floors output conservatively (never overstates output).
pub fn univ2_get_amount_out(
    amount_in: U256,
    reserve_in: U256,
    reserve_out: U256,
    fee_bps: u32,
) -> Result<U256, MathError> {
    let fee_ppm = fee_bps
        .checked_mul(100)
        .ok_or(MathError::InvalidFeePpm { fee_ppm: u32::MAX })?;
    univ2_get_amount_out_ppm(amount_in, reserve_in, reserve_out, fee_ppm)
}

/// Exact Uniswap V2 constant-product output quote with fee in parts-per-million (`3_000` = 0.30%).
pub fn univ2_get_amount_out_ppm(
    amount_in: U256,
    reserve_in: U256,
    reserve_out: U256,
    fee_ppm: u32,
) -> Result<U256, MathError> {
    if fee_ppm >= FEE_PPM_DENOM {
        return Err(MathError::InvalidFeePpm { fee_ppm });
    }
    if amount_in.is_zero() || reserve_in.is_zero() || reserve_out.is_zero() {
        return Err(MathError::InsufficientLiquidity);
    }

    let fee_factor = U512::from((FEE_PPM_DENOM - fee_ppm) as u64);
    let denom_scale = U512::from(FEE_PPM_DENOM as u64);

    let amount_in_with_fee = U512::from(amount_in) * fee_factor;
    let numerator = amount_in_with_fee
        .checked_mul(U512::from(reserve_out))
        .ok_or(MathError::Overflow)?;
    let denominator = U512::from(reserve_in)
        .checked_mul(denom_scale)
        .and_then(|v| v.checked_add(amount_in_with_fee))
        .ok_or(MathError::Overflow)?;

    if denominator.is_zero() {
        return Err(MathError::DivisionByZero);
    }
    let out = numerator / denominator;
    u512_to_u256(out)
}

/// Output of a single-tick Uniswap V3 / Algebra exact-input swap quote.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct UniV3SingleTickQuote {
    pub amount_out: U256,
    pub sqrt_price_after_x96: U256,
    pub fee_amount: U256,
}

/// Exact pure-Rust single-tick Uniswap V3 / Algebra `exactIn` swap quote in Q64.96 arithmetic.
///
/// Mirrors Uniswap V3 `SwapMath.computeSwapStep` + `SqrtPriceMath.getNextSqrtPriceFromInput`
/// with zero `f64` and conservative rounding (fees rounded up, output rounded down).
///
/// Note: Assumes the swap stays within the current initialized tick range (`liquidity` constant).
pub fn univ3_quote_exact_in_single_tick(
    amount_in: U256,
    sqrt_price_x96: U256,
    liquidity: u128,
    fee_ppm: u32,
    zero_for_one: bool,
) -> Result<UniV3SingleTickQuote, MathError> {
    if fee_ppm >= FEE_PPM_DENOM {
        return Err(MathError::InvalidFeePpm { fee_ppm });
    }
    if amount_in.is_zero() || liquidity == 0 || sqrt_price_x96 < U256::from(MIN_SQRT_RATIO_U128) {
        return Err(MathError::InsufficientLiquidity);
    }

    // Deduct fee conservatively: `amount_in_after_fee = floor(amount_in * (1e6 - fee_ppm) / 1e6)`
    // so `fee_amount = amount_in - amount_in_after_fee` is rounded UP.
    let amount_in_after_fee = mul_div_floor(
        amount_in,
        U256::from((FEE_PPM_DENOM - fee_ppm) as u64),
        U256::from(FEE_PPM_DENOM as u64),
    )?;
    let fee_amount = amount_in
        .checked_sub(amount_in_after_fee)
        .ok_or(MathError::Underflow)?;

    if amount_in_after_fee.is_zero() {
        return Ok(UniV3SingleTickQuote {
            amount_out: U256::ZERO,
            sqrt_price_after_x96: sqrt_price_x96,
            fee_amount,
        });
    }

    let q96: U512 = U512::from(1u64) << 96;
    let l: U512 = U512::from(liquidity);
    let sqrt_p: U512 = U512::from(sqrt_price_x96);
    let amt_eff: U512 = U512::from(amount_in_after_fee);

    if zero_for_one {
        // Token0 in -> Token1 out; price decreases.
        // sqrtP_next = ceil(L * Q96 * sqrtP / (L * Q96 + amount_in_after_fee * sqrtP))
        // Rounding sqrtP_next UP yields a strictly smaller price delta (conservative lower amount_out).
        let l_q96: U512 = l * q96; // <= 2^224
        let numerator = l_q96
            .checked_mul(sqrt_p)
            .ok_or(MathError::Overflow)?; // <= 2^384
        let amt_times_p = amt_eff
            .checked_mul(sqrt_p)
            .ok_or(MathError::Overflow)?;
        let denom = l_q96
            .checked_add(amt_times_p)
            .ok_or(MathError::Overflow)?;

        let sqrt_p_next_512 = div_ceil_u512(numerator, denom)?;
        let sqrt_p_next = u512_to_u256(sqrt_p_next_512)?;
        if sqrt_p_next < U256::from(MIN_SQRT_RATIO_U128) {
            return Err(MathError::InsufficientLiquidity);
        }

        // amount_out (token1) = floor(L * (sqrtP - sqrtP_next) / Q96)
        let delta_sqrt = sqrt_price_x96
            .checked_sub(sqrt_p_next)
            .unwrap_or(U256::ZERO);
        let out_512 = (l * U512::from(delta_sqrt)) / q96;
        let amount_out = u512_to_u256(out_512)?;

        Ok(UniV3SingleTickQuote {
            amount_out,
            sqrt_price_after_x96: sqrt_p_next,
            fee_amount,
        })
    } else {
        // Token1 in -> Token0 out; price increases.
        // delta_sqrt = floor(amount_in_after_fee * Q96 / L)
        // Rounding delta_sqrt DOWN yields a conservative lower amount_out.
        let delta_sqrt_512 = (amt_eff
            .checked_mul(q96)
            .ok_or(MathError::Overflow)?)
            / l;
        let sqrt_p_next_512 = sqrt_p
            .checked_add(delta_sqrt_512)
            .ok_or(MathError::Overflow)?;

        // Check uint160 upper bound (`2^160 - 1`).
        let max_u160 = (U512::from(1u64) << 160) - U512::from(1u64);
        if sqrt_p_next_512 > max_u160 {
            return Err(MathError::Overflow);
        }
        let sqrt_p_next = u512_to_u256(sqrt_p_next_512)?;

        // amount_out (token0) = floor(L * Q96 * (sqrtP_next - sqrtP) / (sqrtP_next * sqrtP))
        let l_q96 = l * q96;
        let num = l_q96
            .checked_mul(delta_sqrt_512)
            .ok_or(MathError::Overflow)?;
        let denom = sqrt_p_next_512
            .checked_mul(sqrt_p)
            .ok_or(MathError::Overflow)?;
        if denom.is_zero() {
            return Err(MathError::DivisionByZero);
        }
        let amount_out = u512_to_u256(num / denom)?;

        Ok(UniV3SingleTickQuote {
            amount_out,
            sqrt_price_after_x96: sqrt_p_next,
            fee_amount,
        })
    }
}

/// One hop in a deterministic multi-hop swap path.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PoolHop {
    UniV2 {
        reserve_in: U256,
        reserve_out: U256,
        fee_ppm: u32,
    },
    UniV3SingleTick {
        sqrt_price_x96: U256,
        liquidity: u128,
        fee_ppm: u32,
        zero_for_one: bool,
    },
}

/// Evaluates an ordered sequence of AMM hops using exact pure-Rust `U256` math.
pub fn quote_multi_hop(amount_in: U256, hops: &[PoolHop]) -> Result<U256, MathError> {
    if hops.is_empty() || amount_in.is_zero() {
        return Err(MathError::InsufficientLiquidity);
    }
    let mut current = amount_in;
    for hop in hops {
        current = match *hop {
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
            } => univ3_quote_exact_in_single_tick(
                current,
                sqrt_price_x96,
                liquidity,
                fee_ppm,
                zero_for_one,
            )?
            .amount_out,
        };
        if current.is_zero() {
            return Ok(U256::ZERO);
        }
    }
    Ok(current)
}

/// EIP-1559 effective gas price: `min(max_fee_per_gas, base_fee + max_priority_fee_per_gas)`.
/// Fails loudly if `max_fee_per_gas < base_fee` or `max_priority_fee_per_gas > max_fee_per_gas`.
pub fn effective_gas_price(
    base_fee: Wei,
    max_fee_per_gas: Wei,
    max_priority_fee_per_gas: Wei,
) -> Result<Wei, MathError> {
    if max_fee_per_gas.0 < base_fee.0 || max_priority_fee_per_gas.0 > max_fee_per_gas.0 {
        return Err(MathError::InvalidGasParams {
            max_fee_wei: max_fee_per_gas.0,
            base_fee_wei: base_fee.0,
            priority_wei: max_priority_fee_per_gas.0,
        });
    }
    let base_plus_tip = base_fee.checked_add(max_priority_fee_per_gas)?;
    Ok(Wei(max_fee_per_gas.0.min(base_plus_tip.0)))
}

/// Calculates total EIP-1559 transaction gas cost in wei:
/// `gas_used * effective_gas_price + l1_data_fee`.
pub fn calculate_tx_gas_cost_wei(
    gas_used: u64,
    base_fee: Wei,
    max_fee_per_gas: Wei,
    max_priority_fee_per_gas: Wei,
    l1_data_fee: Wei,
) -> Result<Wei, MathError> {
    let eff = effective_gas_price(base_fee, max_fee_per_gas, max_priority_fee_per_gas)?;
    let exec_fee = eff.checked_mul_u64(gas_used)?;
    exec_fee.checked_add(l1_data_fee)
}

/// Calculates total EIP-1559 transaction gas cost in `UsdE8`, conservatively rounded UP.
pub fn calculate_tx_gas_cost_usd_e8(
    gas_used: u64,
    base_fee: Wei,
    max_fee_per_gas: Wei,
    max_priority_fee_per_gas: Wei,
    l1_data_fee: Wei,
    native_price_usd_e8: i64,
) -> Result<UsdE8, MathError> {
    let total_wei = calculate_tx_gas_cost_wei(
        gas_used,
        base_fee,
        max_fee_per_gas,
        max_priority_fee_per_gas,
        l1_data_fee,
    )?;
    total_wei.to_usd_e8_ceil(native_price_usd_e8)
}

#[inline]
fn div_ceil_u512(num: U512, denom: U512) -> Result<U512, MathError> {
    if denom.is_zero() {
        return Err(MathError::DivisionByZero);
    }
    let q = num / denom;
    let rem = num % denom;
    if rem.is_zero() {
        Ok(q)
    } else {
        q.checked_add(U512::from(1u64)).ok_or(MathError::Overflow)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn univ2_constant_product_matches_exact_solidity_formula_and_never_exceeds_k() {
        // Pool with 1,000,000 token0 and 2,000,000 token1, 30 bps fee (0.30%)
        // Swap 10,000 token0 in:
        // amount_in_with_fee = 10_000 * 997_000 = 9_970_000_000
        // num = 9_970_000_000 * 2_000_000 = 19_940_000_000_000_000
        // den = 1_000_000 * 1_000_000 + 9_970_000_000 = 1_009_970_000_000
        // out = floor(19_940_000_000_000_000 / 1_009_970_000_000) = 19_743
        let r0 = U256::from(1_000_000u64);
        let r1 = U256::from(2_000_000u64);
        let dx = U256::from(10_000u64);
        let out = univ2_get_amount_out(dx, r0, r1, 30).unwrap();
        assert_eq!(out, U256::from(19_743u64));

        // Constant-product invariant: (r0 + dx) * (r1 - out) >= r0 * r1
        assert!((r0 + dx) * (r1 - out) >= r0 * r1);

        // Zero reserve or >=100% fee fails loudly
        assert_eq!(
            univ2_get_amount_out(dx, U256::ZERO, r1, 30),
            Err(MathError::InsufficientLiquidity)
        );
        assert_eq!(
            univ2_get_amount_out_ppm(dx, r0, r1, FEE_PPM_DENOM),
            Err(MathError::InvalidFeePpm {
                fee_ppm: FEE_PPM_DENOM
            })
        );
    }

    #[test]
    fn univ3_single_tick_round_trip_never_creates_free_value_and_matches_price_1_to_1() {
        // At sqrtPriceX96 = 2^96 (price = 1.0), large liquidity L = 1e24, zero fee:
        // Swapping 1e18 of token0 -> ~1e18 token1 (slightly less due to price impact)
        let q96 = q96_u256();
        let liquidity: u128 = 1_000_000_000_000_000_000_000_000; // 1e24
        let amount_in = U256::from(1_000_000_000_000_000_000u128); // 1e18

        let q01 = univ3_quote_exact_in_single_tick(amount_in, q96, liquidity, 3000, true).unwrap();
        // With 0.30% fee on 1e18, max theoretical output < 0.997e18
        assert!(q01.amount_out > U256::from(996_990_000_000_000_000u128));
        assert!(q01.amount_out < U256::from(997_000_000_000_000_000u128));
        assert!(q01.sqrt_price_after_x96 < q96);

        // Swapping back the output at the post-swap price MUST strictly lose fees (no arb from rounding!)
        let q10 = univ3_quote_exact_in_single_tick(
            q01.amount_out,
            q01.sqrt_price_after_x96,
            liquidity,
            3000,
            false,
        )
        .unwrap();
        assert!(q10.amount_out < amount_in);

        // Even with 0 fee, round-trip MUST NOT exceed initial input (conservative rounding invariant)
        let z01 = univ3_quote_exact_in_single_tick(amount_in, q96, liquidity, 0, true).unwrap();
        let z10 = univ3_quote_exact_in_single_tick(
            z01.amount_out,
            z01.sqrt_price_after_x96,
            liquidity,
            0,
            false,
        )
        .unwrap();
        assert!(z10.amount_out <= amount_in);
    }

    #[test]
    fn multi_hop_chains_univ2_and_univ3_deterministically() {
        let hop1 = PoolHop::UniV2 {
            reserve_in: U256::from(10_000_000u64),
            reserve_out: U256::from(10_000_000u64),
            fee_ppm: 3_000,
        };
        let hop2 = PoolHop::UniV3SingleTick {
            sqrt_price_x96: q96_u256(),
            liquidity: 100_000_000_000_000,
            fee_ppm: 500,
            zero_for_one: true,
        };
        let out = quote_multi_hop(U256::from(100_000u64), &[hop1, hop2]).unwrap();
        assert!(out > U256::from(98_000u64));
        assert!(out < U256::from(99_700u64));
    }

    #[test]
    fn eip1559_gas_cost_enforces_effective_cap_l1_fee_and_ceil_usd() {
        // base=10 gwei, max_fee=25 gwei, priority=2 gwei => effective = 12 gwei
        // gas_used = 200_000 => exec = 2_400_000 gwei = 0.0024 ETH
        // l1_data_fee = 100_000 gwei = 0.0001 ETH => total = 0.0025 ETH
        // ETH @ $2,000.00 => exactly $5.00 = 500_000_000 UsdE8
        let cost_usd = calculate_tx_gas_cost_usd_e8(
            200_000,
            Wei::from_gwei(10),
            Wei::from_gwei(25),
            Wei::from_gwei(2),
            Wei::from_gwei(100_000),
            2_000 * 100_000_000,
        )
        .unwrap();
        assert_eq!(cost_usd, UsdE8::from_dollars(5));

        // max_fee < base_fee MUST fail loudly
        assert!(matches!(
            effective_gas_price(Wei::from_gwei(30), Wei::from_gwei(20), Wei::from_gwei(2)),
            Err(MathError::InvalidGasParams { .. })
        ));
    }
}
