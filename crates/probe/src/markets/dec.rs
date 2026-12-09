//! JSON decoding helpers for venue REST payloads.
//!
//! Prices, sizes, and volumes go straight from JSON text (string or number) to `1e-8`
//! fixed-point via `parse_fixed_e8`, never through `f64`. Row lists decode each element
//! separately so one malformed contract is skipped and counted instead of failing the venue.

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
        match parse_raw(raw.get()) {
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
        match parse_raw(raw.get()) {
            RawDec::Value(v) => Ok(OptDec(Some(v))),
            RawDec::Empty => Ok(OptDec(None)),
            RawDec::Invalid => Err(D::Error::custom(format!(
                "invalid decimal {}",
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

fn parse_raw(raw: &str) -> RawDec {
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
    match parse_fixed_e8(inner.as_bytes()) {
        Some(v) => RawDec::Value(v),
        None => RawDec::Invalid,
    }
}

/// A JSON array decoded element by element; undecodable elements are counted, not fatal.
#[derive(Debug, Clone)]
pub struct Rows<T> {
    pub ok: Vec<T>,
    pub skipped: usize,
    pub first_error: Option<String>,
}

impl<T> Default for Rows<T> {
    fn default() -> Self {
        Self {
            ok: Vec::new(),
            skipped: 0,
            first_error: None,
        }
    }
}

impl<'de, T: DeserializeOwned> Deserialize<'de> for Rows<T> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let raws: Vec<Box<RawValue>> = Vec::deserialize(d)?;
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
    /// Moves rows out, appending a warning when any were skipped.
    pub fn take(self, what: &str, warnings: &mut Vec<String>) -> Vec<T> {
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
