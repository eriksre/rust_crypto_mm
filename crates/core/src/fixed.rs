use std::fmt;
use std::ops::{Add, Neg, Sub};

use serde::{Deserialize, Serialize};

/// Fixed-point scale factor (`1e8`, 8 decimal places).
pub const SCALE: i64 = 100_000_000;
pub const SCALE_F64: f64 = 100_000_000.0;
const SCALE_I128: i128 = 100_000_000;
const FRAC_DIGITS: usize = 8;

/// Zero-allocation fast ASCII decimal parser producing fixed-point `i64` at `1e-8` scale.
///
/// Supports optional leading sign (`+`/`-`), integer and fractional digits, and optional
/// scientific notation (`e`/`E` with signed integer exponent). Rejects empty inputs,
/// whitespace, `NaN`, `inf`, malformed decimals, and out-of-range `i64` overflows.
#[inline]
pub fn parse_fixed_e8(bytes: &[u8]) -> Option<i64> {
    if bytes.is_empty() {
        return None;
    }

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

    // Fast path check: scan for exponent while parsing mantissa in i128.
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
                    // 9th fractional digit determines half-away-from-zero rounding when no exponent.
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

    // If scientific notation is present, re-accumulate significant digits accurately with exponent.
    if let Some(e_pos) = exp_idx {
        return parse_fixed_e8_scientific(bytes, negative, e_pos);
    }

    // Scale fractional part to 8 decimal places.
    let mut scaled_frac = frac_part;
    for _ in frac_digits..FRAC_DIGITS {
        scaled_frac *= 10;
    }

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

fn parse_fixed_e8_scientific(bytes: &[u8], negative: bool, e_pos: usize) -> Option<i64> {
    // Parse exponent after 'e'/'E'.
    let exp_bytes = &bytes[e_pos + 1..];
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
        let b = exp_bytes[e_idx];
        if !b.is_ascii_digit() {
            return None;
        }
        exp_abs = exp_abs.checked_mul(10)?.checked_add((b - b'0') as i32)?;
        if exp_abs > 1000 {
            // Avoid huge loops; either overflow or underflow to 0.
            exp_abs = 1001;
        }
        e_idx += 1;
    }
    let exp: i32 = if exp_neg { -exp_abs } else { exp_abs };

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
        for _ in 0..net_shift {
            total = total.checked_mul(10)?;
        }
    } else {
        let div_pow = (-net_shift) as u32;
        if div_pow > 38 {
            return Some(0);
        }
        let divisor = 10_i128.checked_pow(div_pow)?;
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
