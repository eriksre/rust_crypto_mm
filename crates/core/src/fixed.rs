use std::fmt;
use std::ops::{Add, Neg, Sub};

use serde::{Deserialize, Serialize};

/// Fixed-point scale factor (`1e8`, 8 decimal places).
pub const SCALE: i64 = 100_000_000;
pub const SCALE_F64: f64 = 100_000_000.0;
const SCALE_I128: i128 = 100_000_000;
const FRAC_DIGITS: usize = 8;

const POW10_U64: [u64; 19] = [
    1,
    10,
    100,
    1_000,
    10_000,
    100_000,
    1_000_000,
    10_000_000,
    100_000_000,
    1_000_000_000,
    10_000_000_000,
    100_000_000_000,
    1_000_000_000_000,
    10_000_000_000_000,
    100_000_000_000_000,
    1_000_000_000_000_000,
    10_000_000_000_000_000,
    100_000_000_000_000_000,
    1_000_000_000_000_000_000,
];

const POW10_I128: [i128; 39] = {
    let mut table = [1i128; 39];
    let mut i = 1;
    while i < 39 {
        table[i] = table[i - 1] * 10;
        i += 1;
    }
    table
};

/// Maximum integer prefix before multiplying by 10 so that
/// `(int_part * 10 + 9) * 1e8 + 1e8 <= i64::MAX`.
const FAST_INT_LIMIT: u64 = 9_223_372_035;

/// Zero-allocation fast ASCII decimal parser producing fixed-point `i64` at `1e-8` scale.
///
/// Supports optional leading sign (`+`/`-`), integer and fractional digits, and optional
/// scientific notation (`e`/`E` with signed integer exponent). Rejects empty inputs,
/// whitespace, `NaN`, `inf`, malformed decimals, and out-of-range `i64` overflows.
#[inline]
pub fn parse_fixed_e8(bytes: &[u8]) -> Option<i64> {
    let len = bytes.len();
    if len == 0 {
        return None;
    }

    let mut idx = 0usize;
    let first = bytes[0];
    let negative = if first == b'-' {
        idx = 1;
        true
    } else if first == b'+' {
        idx = 1;
        false
    } else {
        false
    };

    if idx >= len {
        return None;
    }

    let mut saw_digit = false;
    let mut int_part: u64 = 0;

    // 1. Parse integer digits in u64 (no i128 math for all values up to ~92 billion).
    while idx < len {
        let b = bytes[idx];
        let d = b.wrapping_sub(b'0');
        if d <= 9 {
            saw_digit = true;
            if int_part <= FAST_INT_LIMIT {
                int_part = int_part * 10 + d as u64;
                idx += 1;
            } else {
                return parse_fixed_e8_wide(bytes);
            }
        } else if b == b'.' {
            idx += 1;
            // 2. Parse fractional digits directly in u64.
            let mut frac_part: u64 = 0;
            let mut frac_digits: usize = 0;
            while idx < len && frac_digits < FRAC_DIGITS {
                let fb = bytes[idx];
                let fd = fb.wrapping_sub(b'0');
                if fd <= 9 {
                    saw_digit = true;
                    frac_part = frac_part * 10 + fd as u64;
                    frac_digits += 1;
                    idx += 1;
                } else if fb == b'e' || fb == b'E' {
                    if !saw_digit {
                        return None;
                    }
                    return parse_fixed_e8_sci_fast(
                        bytes,
                        negative,
                        int_part,
                        frac_part,
                        frac_digits,
                        idx,
                    );
                } else {
                    return None;
                }
            }

            let mut round_up = false;
            if idx < len {
                // Remaining fractional digits beyond 8 (or scientific exponent).
                let mut extra_idx = 0usize;
                while idx < len {
                    let fb = bytes[idx];
                    let fd = fb.wrapping_sub(b'0');
                    if fd <= 9 {
                        saw_digit = true;
                        if extra_idx == 0 && fd >= 5 {
                            round_up = true;
                        }
                        extra_idx += 1;
                        idx += 1;
                    } else if fb == b'e' || fb == b'E' {
                        if !saw_digit {
                            return None;
                        }
                        return parse_fixed_e8_scientific(bytes, negative, idx);
                    } else {
                        return None;
                    }
                }
            }

            if !saw_digit {
                return None;
            }

            let scaled_frac = frac_part * POW10_U64[FRAC_DIGITS - frac_digits];
            let total = int_part * (SCALE as u64) + scaled_frac + u64::from(round_up);
            let signed = if negative {
                -(total as i64)
            } else {
                total as i64
            };
            return Some(signed);
        } else if b == b'e' || b == b'E' {
            if !saw_digit {
                return None;
            }
            return parse_fixed_e8_sci_fast(bytes, negative, int_part, 0, 0, idx);
        } else {
            return None;
        }
    }

    if !saw_digit {
        return None;
    }

    let total = int_part * (SCALE as u64);
    let signed = if negative {
        -(total as i64)
    } else {
        total as i64
    };
    Some(signed)
}

#[inline]
fn parse_exp(exp_bytes: &[u8]) -> Option<i32> {
    if exp_bytes.is_empty() {
        return None;
    }
    let mut e_idx = 0usize;
    let exp_neg = match exp_bytes[0] {
        b'-' => {
            e_idx = 1;
            true
        }
        b'+' => {
            e_idx = 1;
            false
        }
        _ => false,
    };
    if e_idx >= exp_bytes.len() {
        return None;
    }
    let mut exp_abs: i32 = 0;
    while e_idx < exp_bytes.len() {
        let d = exp_bytes[e_idx].wrapping_sub(b'0');
        if d > 9 {
            return None;
        }
        if exp_abs <= 1000 {
            exp_abs = exp_abs * 10 + d as i32;
        }
        e_idx += 1;
    }
    Some(if exp_neg { -exp_abs } else { exp_abs })
}

/// Single-pass fast scientific-notation completion reusing the already-parsed u64 mantissa.
#[inline]
fn parse_fixed_e8_sci_fast(
    bytes: &[u8],
    negative: bool,
    int_part: u64,
    frac_part: u64,
    frac_digits: usize,
    e_pos: usize,
) -> Option<i64> {
    let exp = parse_exp(&bytes[e_pos + 1..])?;
    let mantissa = int_part * POW10_U64[frac_digits] + frac_part;
    if mantissa == 0 {
        return Some(0);
    }

    let net_shift = exp - (frac_digits as i32) + (FRAC_DIGITS as i32);
    let total: u64 = if net_shift >= 0 {
        let shift = net_shift as usize;
        if shift >= POW10_U64.len() {
            return None;
        }
        let scaled = mantissa.checked_mul(POW10_U64[shift])?;
        if scaled > i64::MAX as u64 {
            return parse_fixed_e8_scientific(bytes, negative, e_pos);
        }
        scaled
    } else {
        let div_pow = (-net_shift) as usize;
        if div_pow >= POW10_U64.len() {
            return Some(0);
        }
        let divisor = POW10_U64[div_pow];
        let half = divisor >> 1;
        let q = mantissa / divisor;
        let r = mantissa - q * divisor;
        let rounded = q + u64::from(r >= half);
        if rounded > i64::MAX as u64 {
            return parse_fixed_e8_scientific(bytes, negative, e_pos);
        }
        rounded
    };

    let signed = if negative {
        -(total as i64)
    } else {
        total as i64
    };
    Some(signed)
}

#[cold]
fn parse_fixed_e8_wide(bytes: &[u8]) -> Option<i64> {
    let mut idx = 0usize;
    let negative = match bytes[0] {
        b'-' => {
            idx = 1;
            true
        }
        b'+' => {
            idx = 1;
            false
        }
        _ => false,
    };
    if idx >= bytes.len() {
        return None;
    }

    let mut saw_digit = false;
    let mut saw_dot = false;
    let mut int_part: i128 = 0;
    let mut frac_part: i128 = 0;
    let mut frac_digits: usize = 0;
    let mut round_up = false;
    let mut exp_idx: Option<usize> = None;

    while idx < bytes.len() {
        let b = bytes[idx];
        match b {
            b'0'..=b'9' => {
                saw_digit = true;
                let d = (b - b'0') as i128;
                if !saw_dot {
                    int_part = int_part.checked_mul(10)?.checked_add(d)?;
                } else if frac_digits < FRAC_DIGITS {
                    frac_part = frac_part * 10 + d;
                    frac_digits += 1;
                } else if frac_digits == FRAC_DIGITS {
                    if d >= 5 {
                        round_up = true;
                    }
                    frac_digits += 1;
                } else {
                    frac_digits += 1;
                }
            }
            b'.' => {
                if saw_dot {
                    return None;
                }
                saw_dot = true;
            }
            b'e' | b'E' => {
                exp_idx = Some(idx);
                break;
            }
            _ => return None,
        }
        idx += 1;
    }

    if !saw_digit {
        return None;
    }

    if let Some(e_pos) = exp_idx {
        return parse_fixed_e8_scientific(bytes, negative, e_pos);
    }

    let scaled_frac = frac_part * (POW10_U64[FRAC_DIGITS - frac_digits] as i128);
    let mut total = int_part
        .checked_mul(SCALE_I128)?
        .checked_add(scaled_frac)?;
    if round_up {
        total = total.checked_add(1)?;
    }

    if negative {
        total = total.checked_neg()?;
    }

    i64::try_from(total).ok()
}

#[cold]
fn parse_fixed_e8_scientific(bytes: &[u8], negative: bool, e_pos: usize) -> Option<i64> {
    let exp = parse_exp(&bytes[e_pos + 1..])?;

    // Collect mantissa digits without dot.
    let start = usize::from(bytes[0] == b'-' || bytes[0] == b'+');
    let mantissa_bytes = &bytes[start..e_pos];
    let mut mantissa: i128 = 0;
    let mut frac_count: i32 = 0;
    let mut saw_dot = false;
    let mut sig_digits = 0usize;

    for &b in mantissa_bytes {
        if b == b'.' {
            saw_dot = true;
            continue;
        }
        let d = (b - b'0') as i128;
        if sig_digits < 34 {
            if mantissa != 0 || d != 0 {
                mantissa = mantissa.checked_mul(10)?.checked_add(d)?;
                sig_digits += 1;
                if saw_dot {
                    frac_count += 1;
                }
            } else if saw_dot {
                frac_count += 1;
            }
        } else if !saw_dot {
            // Trailing integer digit beyond 34 significant digits increments exponent.
            frac_count -= 1;
        }
    }

    if mantissa == 0 {
        return Some(0);
    }

    // Desired value = mantissa * 10^(exp - frac_count + 8).
    let net_shift = exp.checked_sub(frac_count)?.checked_add(FRAC_DIGITS as i32)?;
    let mut total = mantissa;
    if net_shift >= 0 {
        if net_shift > 30 {
            return None; // guaranteed i64 overflow for mantissa >= 1
        }
        total = total.checked_mul(POW10_I128[net_shift as usize])?;
    } else {
        let div_pow = (-net_shift) as usize;
        if div_pow >= POW10_I128.len() {
            return Some(0);
        }
        let divisor = POW10_I128[div_pow];
        let half = divisor / 2;
        let rem = total % divisor;
        total /= divisor;
        if rem >= half {
            total = total.checked_add(1)?;
        }
    }

    if negative {
        total = total.checked_neg()?;
    }

    i64::try_from(total).ok()
}

/// Formats a fixed-point `1e-8` integer as a clean decimal string (trimming trailing zeros).
pub fn format_fixed_e8(val: i64, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let neg = val < 0;
    let abs = (val as i128).abs();
    let int_part = abs / SCALE_I128;
    let frac_part = (abs % SCALE_I128) as u64;
    if neg {
        f.write_str("-")?;
    }
    if frac_part == 0 {
        return write!(f, "{int_part}");
    }
    let mut buf = [b'0'; FRAC_DIGITS];
    let mut rem = frac_part;
    for i in (0..FRAC_DIGITS).rev() {
        buf[i] = b'0' + (rem % 10) as u8;
        rem /= 10;
    }
    let mut end = FRAC_DIGITS;
    while end > 0 && buf[end - 1] == b'0' {
        end -= 1;
    }
    let frac_str = std::str::from_utf8(&buf[..end]).expect("ascii digits");
    write!(f, "{int_part}.{frac_str}")
}

/// Fixed-point price at `1e-8` scale (`Price(100_000_000) == 1.0`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize)]
#[repr(transparent)]
pub struct Price(pub i64);

impl Price {
    pub const ZERO: Self = Self(0);

    #[inline]
    pub const fn from_raw(raw: i64) -> Self {
        Self(raw)
    }

    #[inline]
    pub const fn raw(self) -> i64 {
        self.0
    }

    #[inline]
    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        parse_fixed_e8(bytes).map(Self)
    }

    #[inline]
    pub fn from_str_fast(s: &str) -> Option<Self> {
        Self::from_bytes(s.as_bytes())
    }

    /// Analytics/display conversion only — do not use for money math.
    #[inline]
    pub fn to_f64(self) -> f64 {
        self.0 as f64 / SCALE_F64
    }

    /// Config/analytics boundary conversion; rejects NaN, infinities, and overflow.
    #[inline]
    pub fn from_f64_checked(v: f64) -> Option<Self> {
        if !v.is_finite() {
            return None;
        }
        let scaled = (v * SCALE_F64).round();
        if scaled < i64::MIN as f64 || scaled > i64::MAX as f64 {
            return None;
        }
        Some(Self(scaled as i64))
    }

    #[inline]
    pub const fn is_positive(self) -> bool {
        self.0 > 0
    }
}

impl fmt::Display for Price {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        format_fixed_e8(self.0, f)
    }
}

impl Add for Price {
    type Output = Self;
    #[inline]
    fn add(self, rhs: Self) -> Self::Output {
        Self(self.0.saturating_add(rhs.0))
    }
}

impl Sub for Price {
    type Output = Self;
    #[inline]
    fn sub(self, rhs: Self) -> Self::Output {
        Self(self.0.saturating_sub(rhs.0))
    }
}

impl Neg for Price {
    type Output = Self;
    #[inline]
    fn neg(self) -> Self::Output {
        Self(self.0.saturating_neg())
    }
}

/// Fixed-point quantity at `1e-8` scale (`Qty(100_000_000) == 1.0`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize)]
#[repr(transparent)]
pub struct Qty(pub i64);

impl Qty {
    pub const ZERO: Self = Self(0);

    #[inline]
    pub const fn from_raw(raw: i64) -> Self {
        Self(raw)
    }

    #[inline]
    pub const fn raw(self) -> i64 {
        self.0
    }

    #[inline]
    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        parse_fixed_e8(bytes).map(Self)
    }

    #[inline]
    pub fn from_str_fast(s: &str) -> Option<Self> {
        Self::from_bytes(s.as_bytes())
    }

    /// Analytics/display conversion only — do not use for money math.
    #[inline]
    pub fn to_f64(self) -> f64 {
        self.0 as f64 / SCALE_F64
    }

    #[inline]
    pub fn from_f64_checked(v: f64) -> Option<Self> {
        if !v.is_finite() {
            return None;
        }
        let scaled = (v * SCALE_F64).round();
        if scaled < i64::MIN as f64 || scaled > i64::MAX as f64 {
            return None;
        }
        Some(Self(scaled as i64))
    }

    #[inline]
    pub const fn is_zero(self) -> bool {
        self.0 == 0
    }

    #[inline]
    pub const fn is_positive(self) -> bool {
        self.0 > 0
    }

    #[inline]
    pub const fn abs(self) -> Self {
        Self(self.0.saturating_abs())
    }

    /// Exact fixed-point notional `(|qty| * price) / 1e8` in quote-currency `1e-8` units.
    #[inline]
    pub fn notional_e8(self, price: Price) -> Option<i128> {
        let prod = (self.0 as i128).abs().checked_mul((price.0 as i128).abs())?;
        Some(prod / SCALE_I128)
    }
}

impl fmt::Display for Qty {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        format_fixed_e8(self.0, f)
    }
}

impl Add for Qty {
    type Output = Self;
    #[inline]
    fn add(self, rhs: Self) -> Self::Output {
        Self(self.0.saturating_add(rhs.0))
    }
}

impl Sub for Qty {
    type Output = Self;
    #[inline]
    fn sub(self, rhs: Self) -> Self::Output {
        Self(self.0.saturating_sub(rhs.0))
    }
}

impl Neg for Qty {
    type Output = Self;
    #[inline]
    fn neg(self) -> Self::Output {
        Self(self.0.saturating_neg())
    }
}
