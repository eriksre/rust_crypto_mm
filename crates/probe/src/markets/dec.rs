//! JSON decoding helpers for venue REST payloads.
//!
//! Prices, sizes, and volumes go straight from JSON text (string or number) to `1e-8`
//! fixed-point via `parse_fixed_e8`, never through `f64`. 24h USD volumes decode to whole
//! dollars ([`OptWholeUsd`]) so leader markets above the `1e-8` `i64` range (~$92.2B) still fit.
//! Row lists decode each element separately so one malformed contract is skipped and counted
//! instead of failing the venue.

use std::fmt;

use mm_core::parse_fixed_e8;
use serde::de::{DeserializeOwned, Error as _};
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;

/// Required decimal (JSON string or number) as `1e-8` fixed point.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Dec(pub i64);

impl<'de> Deserialize<'de> for Dec {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let raw = Box::<RawValue>::deserialize(d)?;
        match parse_raw(raw.get(), parse_e8) {
            RawDec::Value(v) => Ok(Dec(v)),
            RawDec::Empty => Err(D::Error::custom("required decimal is null/empty")),
            RawDec::Invalid => Err(D::Error::custom(format!(
                "invalid decimal {}",
                truncate(raw.get(), 40)
            ))),
        }
    }
}

/// Optional decimal: missing, `null`, or `""` is `None`; anything else must parse.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct OptDec(pub Option<i64>);

impl<'de> Deserialize<'de> for OptDec {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let raw = Box::<RawValue>::deserialize(d)?;
        match parse_raw(raw.get(), parse_e8) {
            RawDec::Value(v) => Ok(OptDec(Some(v))),
            RawDec::Empty => Ok(OptDec(None)),
            RawDec::Invalid => Err(D::Error::custom(format!(
                "invalid decimal {}",
                truncate(raw.get(), 40)
            ))),
        }
    }
}

/// Optional decimal amount as whole units (integer part, truncated toward zero), without
/// fixed-point scaling: for 24h USD volumes, which exceed the `1e-8` `i64` range on the
/// largest markets. Missing, `null`, or `""` is `None`; anything else must parse.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct OptWholeUsd(pub Option<i64>);

impl<'de> Deserialize<'de> for OptWholeUsd {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let raw = Box::<RawValue>::deserialize(d)?;
        match parse_raw(raw.get(), parse_whole) {
            RawDec::Value(v) => Ok(OptWholeUsd(Some(v))),
            RawDec::Empty => Ok(OptWholeUsd(None)),
            RawDec::Invalid => Err(D::Error::custom(format!(
                "invalid amount {}",
                truncate(raw.get(), 40)
            ))),
        }
    }
}

enum RawDec {
    Value(i64),
    Empty,
    Invalid,
}

fn parse_e8(s: &str) -> Option<i64> {
    parse_fixed_e8(s.as_bytes())
}

/// Integer part of a decimal (`123456789012.55`, `-7.9`, `1.2e11`), truncated toward zero.
fn parse_whole(s: &str) -> Option<i64> {
    let (mantissa, exp) = match s.find(['e', 'E']) {
        Some(i) => (&s[..i], s[i + 1..].parse::<i32>().ok()?),
        None => (s, 0),
    };
    let (negative, unsigned) = match mantissa.as_bytes().first()? {
        b'-' => (true, &mantissa[1..]),
        b'+' => (false, &mantissa[1..]),
        _ => (false, mantissa),
    };
    let (int_part, frac_part) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    if int_part.is_empty() && frac_part.is_empty() {
        return None;
    }
    let digits = || int_part.bytes().chain(frac_part.bytes());
    if !digits().all(|b| b.is_ascii_digit()) {
        return None;
    }
    if digits().all(|b| b == b'0') {
        return Some(0);
    }
    // Digits left of the (exponent-shifted) decimal point form the whole part. A nonzero digit
    // is consumed within 19 multiplications of overflowing, so huge exponents fail fast.
    let point = i64::from(exp) + int_part.len() as i64;
    let mut whole: i64 = 0;
    let mut taken: i64 = 0;
    for b in digits() {
        if taken >= point {
            break;
        }
        whole = whole.checked_mul(10)?.checked_add(i64::from(b - b'0'))?;
        taken += 1;
    }
    while taken < point {
        whole = whole.checked_mul(10)?;
        taken += 1;
    }
    Some(if negative { -whole } else { whole })
}

fn parse_raw(raw: &str, parse: fn(&str) -> Option<i64>) -> RawDec {
    let s = raw.trim();
    if s == "null" {
        return RawDec::Empty;
    }
    let inner = s
        .strip_prefix('"')
        .and_then(|x| x.strip_suffix('"'))
        .unwrap_or(s)
        .trim();
    if inner.is_empty() {
        return RawDec::Empty;
    }
    match parse(inner) {
        Some(v) => RawDec::Value(v),
        None => RawDec::Invalid,
    }
}

/// A JSON array decoded element by element; undecodable elements are counted, not fatal.
///
/// `null` decodes to an empty list marked [`Rows::was_null`], so an exchange error envelope
/// (`{"code":..., "data": null}`) still decodes and reports its API error code.
#[derive(Debug, Clone)]
pub struct Rows<T> {
    pub ok: Vec<T>,
    pub skipped: usize,
    pub first_error: Option<String>,
    pub was_null: bool,
}

impl<T> Default for Rows<T> {
    fn default() -> Self {
        Self {
            ok: Vec::new(),
            skipped: 0,
            first_error: None,
            was_null: false,
        }
    }
}

impl<'de, T: DeserializeOwned> Deserialize<'de> for Rows<T> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let Some(raws) = Option::<Vec<Box<RawValue>>>::deserialize(d)? else {
            return Ok(Rows {
                was_null: true,
                ..Rows::default()
            });
        };
        let mut rows = Rows {
            ok: Vec::with_capacity(raws.len()),
            ..Rows::default()
        };
        for raw in raws {
            match serde_json::from_str::<T>(raw.get()) {
                Ok(v) => rows.ok.push(v),
                Err(e) => {
                    rows.skipped += 1;
                    if rows.first_error.is_none() {
                        rows.first_error = Some(format!("{e} in {}", truncate(raw.get(), 160)));
                    }
                }
            }
        }
        Ok(rows)
    }
}

impl<T> Rows<T> {
    /// Moves rows out, appending a warning when any were skipped or the list was `null`.
    pub fn take(self, what: &str, warnings: &mut Vec<String>) -> Vec<T> {
        if self.was_null {
            warnings.push(format!("{what}: venue returned null instead of a list"));
        }
        if self.skipped > 0 {
            warnings.push(format!(
                "{what}: skipped {} of {} rows (first: {})",
                self.skipped,
                self.skipped + self.ok.len(),
                self.first_error.as_deref().unwrap_or("?")
            ));
        }
        self.ok
    }
}

pub fn truncate(s: &str, max: usize) -> TruncStr<'_> {
    TruncStr(s, max)
}

pub struct TruncStr<'a>(&'a str, usize);

impl fmt::Display for TruncStr<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.0.len() <= self.1 {
            f.write_str(self.0)
        } else {
            let mut cut = self.1;
            while !self.0.is_char_boundary(cut) {
                cut -= 1;
            }
            write!(f, "{}…", &self.0[..cut])
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Deserialize)]
    struct Row {
        p: Dec,
        #[serde(default)]
        q: OptDec,
    }

    #[test]
    fn strings_and_numbers_decode_exactly() {
        let r: Row = serde_json::from_str(r#"{"p":"97423.5","q":0.00012345}"#).unwrap();
        assert_eq!(r.p.0, 9_742_350_000_000);
        assert_eq!(r.q.0, Some(12_345));
        let r: Row = serde_json::from_str(r#"{"p":1e-05}"#).unwrap();
        assert_eq!(r.p.0, 1_000);
        assert_eq!(r.q.0, None);
    }

    #[test]
    fn empty_optional_is_none_but_garbage_is_error() {
        let r: Row = serde_json::from_str(r#"{"p":"1","q":""}"#).unwrap();
        assert_eq!(r.q.0, None);
        let r: Row = serde_json::from_str(r#"{"p":"1","q":null}"#).unwrap();
        assert_eq!(r.q.0, None);
        assert!(serde_json::from_str::<Row>(r#"{"p":"1","q":"-"}"#).is_err());
        assert!(serde_json::from_str::<Row>(r#"{"p":""}"#).is_err());
        assert!(serde_json::from_str::<Row>(r#"{"p":"NaN"}"#).is_err());
    }

    #[test]
    fn whole_usd_keeps_volumes_beyond_the_e8_range() {
        #[derive(Deserialize)]
        struct V {
            #[serde(default)]
            v: OptWholeUsd,
        }
        let v = |json: &str| serde_json::from_str::<V>(json).map(|x| x.v.0);
        // $123.4B does not fit `1e-8` fixed point in an i64 (max ~$92.2B).
        assert_eq!(
            v(r#"{"v":"123456789012.55"}"#).unwrap(),
            Some(123_456_789_012)
        );
        assert_eq!(
            v(r#"{"v":123456789012.99}"#).unwrap(),
            Some(123_456_789_012)
        );
        assert_eq!(v(r#"{"v":"1.25e11"}"#).unwrap(), Some(125_000_000_000));
        assert_eq!(v(r#"{"v":"0.0001e10"}"#).unwrap(), Some(1_000_000));
        assert_eq!(v(r#"{"v":"999.9e-2"}"#).unwrap(), Some(9));
        assert_eq!(v(r#"{"v":"-7.9"}"#).unwrap(), Some(-7));
        assert_eq!(v(r#"{"v":"0e999999"}"#).unwrap(), Some(0));
        assert_eq!(v(r#"{"v":""}"#).unwrap(), None);
        assert_eq!(v(r#"{}"#).unwrap(), None);
        assert!(v(r#"{"v":"1e999999"}"#).is_err(), "overflow is an error");
        assert!(v(r#"{"v":"12a"}"#).is_err());
        assert!(v(r#"{"v":"."}"#).is_err());
        assert!(v(r#"{"v":"NaN"}"#).is_err());
    }

    #[test]
    fn null_list_decodes_empty_and_warns() {
        #[derive(Deserialize)]
        struct Envelope {
            code: i64,
            data: Rows<Row>,
        }
        let e: Envelope = serde_json::from_str(r#"{"code":510,"data":null}"#).unwrap();
        assert_eq!(e.code, 510);
        let mut w = Vec::new();
        assert!(e.data.take("ticker", &mut w).is_empty());
        assert_eq!(w, vec!["ticker: venue returned null instead of a list"]);
    }

    #[test]
    fn rows_skip_and_count_bad_elements() {
        let rows: Rows<Row> =
            serde_json::from_str(r#"[{"p":"1"},{"p":"x"},{"p":"2"},{"nope":1}]"#).unwrap();
        assert_eq!(rows.ok.len(), 2);
        assert_eq!(rows.skipped, 2);
        let mut w = Vec::new();
        let ok = rows.take("tickers", &mut w);
        assert_eq!(ok.len(), 2);
        assert_eq!(w.len(), 1);
        assert!(w[0].starts_with("tickers: skipped 2 of 4 rows"), "{}", w[0]);
    }
}
