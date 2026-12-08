use std::collections::HashMap;
use std::fmt;

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Compact zero-alloc identifier for a canonical trading pair (e.g. `"BTC-USDT"`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Default, Serialize, Deserialize)]
pub struct SymbolId(pub u16);

impl SymbolId {
    #[inline]
    pub const fn as_u16(self) -> u16 {
        self.0
    }
}

impl fmt::Display for SymbolId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "sym#{}", self.0)
    }
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum SymbolError {
    #[error("invalid canonical symbol '{0}': expected BASE-QUOTE (e.g. BTC-USDT)")]
    InvalidFormat(String),
    #[error("symbol registry capacity exceeded (max 65535 symbols)")]
    CapacityExceeded,
}

/// Bidirectional registry mapping canonical symbols (`"BTC-USDT"`) and common compact
/// venue encodings (`"BTCUSDT"`, `"btcusdt"`, `"BTC_USDT"`, `"BTC-USDT-SWAP"`) to `SymbolId`
/// with zero heap allocations on hot-path lookups.
#[derive(Debug, Clone)]
pub struct SymbolRegistry {
    names: Vec<String>,
    by_canonical: HashMap<String, SymbolId>,
    by_compact: HashMap<String, SymbolId>,
}

impl Default for SymbolRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl SymbolRegistry {
    pub const DEFAULT_SYMBOLS: &'static [&'static str] = &[
        "BTC-USDT",
        "ETH-USDT",
        "SOL-USDT",
        "XRP-USDT",
        "DOGE-USDT",
        "XMR-USDT",
    ];

    pub fn new() -> Self {
        Self {
            names: Vec::new(),
            by_canonical: HashMap::new(),
            by_compact: HashMap::new(),
        }
    }

    pub fn with_defaults() -> Self {
        let mut reg = Self::new();
        for sym in Self::DEFAULT_SYMBOLS {
            reg.register(sym).expect("default canonical symbol is valid");
        }
        reg
    }

    pub fn from_symbols<S: AsRef<str>>(symbols: &[S]) -> Result<Self, SymbolError> {
        let mut reg = Self::new();
        for sym in symbols {
            reg.register(sym.as_ref())?;
        }
        Ok(reg)
    }

    /// Registers a canonical `BASE-QUOTE` symbol (case-insensitive, stored uppercase).
    /// Idempotent if already registered.
    pub fn register(&mut self, raw: &str) -> Result<SymbolId, SymbolError> {
        let trimmed = raw.trim();
        let (base, quote) = trimmed
            .split_once('-')
            .ok_or_else(|| SymbolError::InvalidFormat(raw.to_string()))?;
        if base.is_empty()
            || quote.is_empty()
            || quote.contains('-')
            || !base.bytes().all(|b| b.is_ascii_alphanumeric())
            || !quote.bytes().all(|b| b.is_ascii_alphanumeric())
        {
            return Err(SymbolError::InvalidFormat(raw.to_string()));
        }

        let canonical = format!(
            "{}-{}",
            base.to_ascii_uppercase(),
            quote.to_ascii_uppercase()
        );
        if let Some(&id) = self.by_canonical.get(&canonical) {
            return Ok(id);
        }

        let next_idx = self.names.len();
        if next_idx > u16::MAX as usize {
            return Err(SymbolError::CapacityExceeded);
        }
        let id = SymbolId(next_idx as u16);
        let compact = format!("{}{}", base.to_ascii_uppercase(), quote.to_ascii_uppercase());

        self.names.push(canonical.clone());
        self.by_canonical.insert(canonical, id);
        self.by_compact.insert(compact, id);
        Ok(id)
    }

    /// Looks up by exact canonical uppercase name (e.g. `"BTC-USDT"`). Zero allocation.
    #[inline]
    pub fn get(&self, canonical: &str) -> Option<SymbolId> {
        self.by_canonical.get(canonical).copied()
    }

    /// Zero-allocation case-insensitive lookup for compact symbols like `"BTCUSDT"` or `"btcusdt"`,
    /// or underscore/hyphen delimited symbols like `"BTC_USDT"`, `"BTC-USDT-SWAP"`, `"BTC-USDT-PERP"`.
    #[inline]
    pub fn resolve_venue_symbol(&self, raw: &str) -> Option<SymbolId> {
        // Fast path: exact canonical or exact compact uppercase.
        if let Some(&id) = self.by_canonical.get(raw) {
            return Some(id);
        }
        if let Some(&id) = self.by_compact.get(raw) {
            return Some(id);
        }

        // Strip common perp suffixes before normalizing into a small stack buffer.
        let stripped = raw
            .strip_suffix("-SWAP")
            .or_else(|| raw.strip_suffix("-PERP"))
            .or_else(|| raw.strip_suffix("_PERP"))
            .or_else(|| raw.strip_suffix("-swap"))
            .or_else(|| raw.strip_suffix("-perp"))
            .unwrap_or(raw);

        let mut buf = [0u8; 32];
        let mut len = 0usize;
        for b in stripped.bytes() {
            if b == b'-' || b == b'_' || b == b'/' {
                continue;
            }
            if len >= buf.len() {
                return None;
            }
            buf[len] = b.to_ascii_uppercase();
            len += 1;
        }
        // Safe because all bytes are ASCII uppercase or digits copied from valid UTF-8.
        let key = std::str::from_utf8(&buf[..len]).ok()?;
        self.by_compact.get(key).copied()
    }

    /// Returns the canonical `"BASE-QUOTE"` string for a `SymbolId`.
    #[inline]
    pub fn name(&self, id: SymbolId) -> Option<&str> {
        self.names.get(id.0 as usize).map(String::as_str)
    }

    /// Splits a registered `SymbolId` into `(base, quote)` slices (e.g. `("BTC", "USDT")`).
    #[inline]
    pub fn split_base_quote(&self, id: SymbolId) -> Option<(&str, &str)> {
        self.name(id)?.split_once('-')
    }

    #[inline]
    pub fn all_ids(&self) -> Vec<SymbolId> {
        (0..self.names.len()).map(|i| SymbolId(i as u16)).collect()
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.names.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.names.is_empty()
    }
}
