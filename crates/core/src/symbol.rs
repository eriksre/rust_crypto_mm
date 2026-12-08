use std::collections::HashMap;
use std::fmt;
use std::hash::{BuildHasher, Hasher};

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Fast non-cryptographic word-at-a-time FxHasher for trusted internal symbol/stream maps.
#[derive(Debug, Clone, Copy, Default)]
struct FxBuildHasher;

struct FxHasher {
    hash: u64,
}

impl FxHasher {
    const K: u64 = 0x517c_c1b7_2722_0a95;

    #[inline]
    fn add(&mut self, v: u64) {
        self.hash = (self.hash.rotate_left(5) ^ v).wrapping_mul(Self::K);
    }
}

impl Hasher for FxHasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.hash
    }

    #[inline]
    fn write(&mut self, mut bytes: &[u8]) {
        while bytes.len() >= 8 {
            let word = u64::from_ne_bytes([
                bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
            ]);
            self.add(word);
            bytes = &bytes[8..];
        }
        if bytes.len() >= 4 {
            let word = u32::from_ne_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as u64;
            self.add(word);
            bytes = &bytes[4..];
        }
        if bytes.len() >= 2 {
            let word = u16::from_ne_bytes([bytes[0], bytes[1]]) as u64;
            self.add(word);
            bytes = &bytes[2..];
        }
        if let Some(&b) = bytes.first() {
            self.add(b as u64);
        }
    }

    #[inline]
    fn write_usize(&mut self, i: usize) {
        self.add(i as u64);
    }
}

impl BuildHasher for FxBuildHasher {
    type Hasher = FxHasher;

    #[inline]
    fn build_hasher(&self) -> FxHasher {
        FxHasher { hash: 0 }
    }
}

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
    by_canonical: HashMap<Box<[u8]>, SymbolId, FxBuildHasher>,
    by_compact: HashMap<Box<[u8]>, SymbolId, FxBuildHasher>,
    /// Single-lookup hot table pre-populated with exact canonical + standard venue encodings.
    by_venue: HashMap<Box<[u8]>, SymbolId, FxBuildHasher>,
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
            by_canonical: HashMap::with_hasher(FxBuildHasher),
            by_compact: HashMap::with_hasher(FxBuildHasher),
            by_venue: HashMap::with_hasher(FxBuildHasher),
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

        let base_up = base.to_ascii_uppercase();
        let quote_up = quote.to_ascii_uppercase();
        let canonical = format!("{base_up}-{quote_up}");
        if let Some(&id) = self.by_canonical.get(canonical.as_bytes()) {
            return Ok(id);
        }

        let next_idx = self.names.len();
        if next_idx > u16::MAX as usize {
            return Err(SymbolError::CapacityExceeded);
        }
        let id = SymbolId(next_idx as u16);
        let compact = format!("{base_up}{quote_up}");
        let compact_lower = compact.to_ascii_lowercase();
        let underscore = format!("{base_up}_{quote_up}");
        let swap = format!("{canonical}-SWAP");
        let perp = format!("{canonical}-PERP");
        let underscore_perp = format!("{underscore}_PERP");

        self.names.push(canonical.clone());
        self.by_canonical
            .insert(canonical.as_bytes().into(), id);
        self.by_compact.insert(compact.as_bytes().into(), id);

        for alias in [
            canonical.as_bytes(),
            compact.as_bytes(),
            compact_lower.as_bytes(),
            underscore.as_bytes(),
            swap.as_bytes(),
            perp.as_bytes(),
            underscore_perp.as_bytes(),
        ] {
            self.by_venue.insert(alias.into(), id);
        }
        Ok(id)
    }

    /// Looks up by exact canonical uppercase name (e.g. `"BTC-USDT"`). Zero allocation.
    #[inline]
    pub fn get(&self, canonical: &str) -> Option<SymbolId> {
        self.by_canonical.get(canonical.as_bytes()).copied()
    }

    /// Single-lookup fast path against pre-populated canonical and standard venue aliases
    /// (`"BTC-USDT"`, `"BTCUSDT"`, `"btcusdt"`, `"BTC_USDT"`, `"BTC-USDT-SWAP"`, `"BTC-USDT-PERP"`,
    /// `"BTC_USDT_PERP"`). Zero allocation.
    #[inline]
    pub fn resolve_exact_alias(&self, raw: &str) -> Option<SymbolId> {
        self.by_venue.get(raw.as_bytes()).copied()
    }

    /// Zero-allocation case-insensitive lookup for compact symbols like `"BTCUSDT"` or `"btcusdt"`,
    /// or underscore/hyphen delimited symbols like `"BTC_USDT"`, `"BTC-USDT-SWAP"`, `"BTC-USDT-PERP"`.
    #[inline]
    pub fn resolve_venue_symbol(&self, raw: &str) -> Option<SymbolId> {
        // Single-lookup fast path covering canonical, compact upper/lower, underscore, -SWAP, -PERP.
        if let Some(&id) = self.by_venue.get(raw.as_bytes()) {
            return Some(id);
        }
        self.resolve_venue_symbol_slow(raw)
    }

    #[cold]
    fn resolve_venue_symbol_slow(&self, raw: &str) -> Option<SymbolId> {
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
        self.by_compact.get(&buf[..len]).copied()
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
