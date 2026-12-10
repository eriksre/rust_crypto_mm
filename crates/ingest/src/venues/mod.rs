pub mod aevo;
pub mod backpack;
pub mod binance_futures;
pub mod binance_spot;
pub mod bingx_swap;
pub mod bitget_futures;
pub mod bybit_linear;
pub mod coinbase_spot;
pub(crate) mod conn_state;
pub mod deribit;
pub(crate) mod deriv;
pub mod dydx_v4;
pub mod extended;
pub mod gate_futures;
pub mod htx_linear;
pub mod hyperliquid;
pub(crate) mod json_fast;
pub mod kraken_futures;
pub mod krw_spot;
pub mod kucoin_futures;
pub mod lighter;
pub mod mexc_futures;
pub mod okx_swap;
pub mod paradex;
pub mod swissquote;

use std::sync::Arc;

use mm_core::{SymbolId, SymbolRegistry, VenueId, parse_fixed_e8};
use serde_json::value::RawValue;

use crate::adapter::{ExtraStreams, VenueAdapter};

pub use aevo::AevoAdapter;
pub use backpack::BackpackAdapter;
pub use binance_futures::BinanceFuturesAdapter;
pub use binance_spot::BinanceSpotAdapter;
pub use bingx_swap::BingxSwapAdapter;
pub use bitget_futures::BitgetFuturesAdapter;
pub use bybit_linear::BybitLinearAdapter;
pub use coinbase_spot::CoinbaseSpotAdapter;
pub use deribit::DeribitAdapter;
pub use dydx_v4::DydxV4Adapter;
pub use extended::ExtendedAdapter;
pub use gate_futures::GateFuturesAdapter;
pub use htx_linear::HtxLinearAdapter;
pub use hyperliquid::HyperliquidAdapter;
pub use kraken_futures::KrakenFuturesAdapter;
pub use krw_spot::{BithumbSpotAdapter, UpbitSpotAdapter};
pub use kucoin_futures::KucoinFuturesAdapter;
pub use lighter::LighterAdapter;
pub use mexc_futures::MexcFuturesAdapter;
pub use okx_swap::OkxSwapAdapter;
pub use paradex::ParadexAdapter;
pub use swissquote::SwissquoteEcnAdapter;

/// Zero-allocation fixed-point `1e-8` parser accepting either a JSON number (`46589.7`)
/// or a JSON string (`"46589.7"`) without converting through `f64`.
#[inline]
pub(crate) fn parse_raw_fixed_e8(raw: &RawValue) -> Option<i64> {
    let bytes = raw.get().as_bytes();
    let trimmed = if bytes.len() >= 2 && bytes[0] == b'"' && bytes[bytes.len() - 1] == b'"' {
        &bytes[1..bytes.len() - 1]
    } else {
        bytes
    };
    parse_fixed_e8(trimmed)
}

/// Parses an ASCII integer ID or falls back to a deterministic 64-bit FNV-1a hash for UUIDs/hex IDs.
#[inline]
pub(crate) fn parse_or_hash_id(raw: &str) -> u64 {
    if let Ok(n) = raw.parse::<u64>() {
        return n;
    }
    const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const FNV_PRIME: u64 = 0x0100_0000_01b3;
    let mut h = FNV_OFFSET;
    for &b in raw.as_bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(FNV_PRIME);
    }
    h
}

/// Parses a `RawValue` holding either a JSON string or integer trade ID into a `u64`.
#[inline]
pub(crate) fn parse_or_hash_raw_id(raw: &RawValue) -> u64 {
    let s = raw.get();
    let trimmed = s
        .strip_prefix('"')
        .and_then(|v| v.strip_suffix('"'))
        .unwrap_or(s);
    parse_or_hash_id(trimmed)
}

/// Extracts the base asset slice from a canonical pair (`"BTC-USDT"` -> `"BTC"`).
#[inline]
pub(crate) fn canonical_base(sym: &str) -> &str {
    sym.split_once('-').map_or(sym, |(base, _)| base)
}

/// Zero-allocation resolution of USD/USDC/bare-base/PERPETUAL venue symbols
/// (e.g. `"BTC"`, `"BTC-USD"`, `"BTC-USD-PERP"`, `"BTC_USDC_PERP"`, `"BTC-PERPETUAL"`,
/// `"SOL_USDC-PERPETUAL"`) against a [`SymbolRegistry`] holding `BASE-USD`, `BASE-USDC`,
/// or `BASE-USDT`.
#[inline]
pub(crate) fn resolve_usd_or_base_symbol(registry: &SymbolRegistry, raw: &str) -> Option<SymbolId> {
    // Fast 1-lookup path for symbols already matching any pre-populated canonical/venue alias
    // (e.g. "BTC-USD-PERP" if "BTC-USD" is registered, or "BTC-USDT" directly).
    if let Some(id) = registry.resolve_exact_alias(raw) {
        return Some(id);
    }

    // Strip known perp/swap suffixes first.
    let no_suffix = raw
        .strip_suffix("-PERPETUAL")
        .or_else(|| raw.strip_suffix("-PERP"))
        .or_else(|| raw.strip_suffix("_PERP"))
        .or_else(|| raw.strip_suffix("-SWAP"))
        .unwrap_or(raw);

    // Strip explicit USD/USDC/USDT quote suffix if present to isolate the base coin.
    let base = no_suffix
        .strip_suffix("-USDT")
        .or_else(|| no_suffix.strip_suffix("_USDT"))
        .or_else(|| no_suffix.strip_suffix("-USDC"))
        .or_else(|| no_suffix.strip_suffix("_USDC"))
        .or_else(|| no_suffix.strip_suffix("-USD"))
        .or_else(|| no_suffix.strip_suffix("_USD"))
        .unwrap_or(no_suffix);

    let blen = base.len();
    if blen > 0 && blen <= 24 {
        let mut buf = [0u8; 32];
        for (i, b) in base.bytes().enumerate() {
            buf[i] = b.to_ascii_uppercase();
        }

        for quote in [b"USDT".as_slice(), b"USD".as_slice(), b"USDC".as_slice()] {
            let total = blen + quote.len();
            buf[blen..total].copy_from_slice(quote);
            if let Ok(candidate) = std::str::from_utf8(&buf[..total])
                && let Some(id) = registry.resolve_exact_alias(candidate)
            {
                return Some(id);
            }
        }
    }

    registry.resolve_venue_symbol(raw)
}

/// Zero-allocation ISO-8601 UTC timestamp parser returning nanoseconds since Unix epoch.
///
/// Accepts `YYYY-MM-DDTHH:MM:SS[.fractional](Z|+00:00)` with 0..=9+ fractional digits
/// (ms, µs, or ns precision). Returns `None` on malformed dates, non-UTC offsets, or overflow.
#[inline]
pub fn parse_iso8601_utc_ns(s: &str) -> Option<i64> {
    #[inline]
    fn parse_digits(bytes: &[u8]) -> Option<i64> {
        let mut acc: i64 = 0;
        for &b in bytes {
            if !b.is_ascii_digit() {
                return None;
            }
            acc = acc * 10 + (b - b'0') as i64;
        }
        Some(acc)
    }

    #[inline]
    fn days_in_month(year: i64, month: i64) -> i64 {
        match month {
            1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
            4 | 6 | 9 | 11 => 30,
            2 => {
                if (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0) {
                    29
                } else {
                    28
                }
            }
            _ => 0,
        }
    }

    let b = s.as_bytes();
    if b.len() < 20 {
        return None;
    }
    if b[4] != b'-'
        || b[7] != b'-'
        || (b[10] != b'T' && b[10] != b't' && b[10] != b' ')
        || b[13] != b':'
        || b[16] != b':'
    {
        return None;
    }

    let year = parse_digits(&b[0..4])?;
    let month = parse_digits(&b[5..7])?;
    let day = parse_digits(&b[8..10])?;
    let hour = parse_digits(&b[11..13])?;
    let minute = parse_digits(&b[14..16])?;
    let second = parse_digits(&b[17..19])?;

    if !(1..=12).contains(&month)
        || !(0..=23).contains(&hour)
        || !(0..=59).contains(&minute)
        || !(0..=60).contains(&second)
    {
        return None;
    }
    if !(1..=days_in_month(year, month)).contains(&day) {
        return None;
    }

    let mut idx = 19usize;
    let mut frac_ns: i64 = 0;
    if idx < b.len() && b[idx] == b'.' {
        idx += 1;
        let frac_start = idx;
        let mut scale: i64 = 100_000_000;
        while idx < b.len() && b[idx].is_ascii_digit() {
            if scale > 0 {
                frac_ns += ((b[idx] - b'0') as i64) * scale;
                scale /= 10;
            }
            idx += 1;
        }
        if idx == frac_start {
            return None;
        }
    }

    let suffix = &b[idx..];
    if suffix != b"Z"
        && suffix != b"z"
        && suffix != b"+00:00"
        && suffix != b"-00:00"
        && suffix != b"+0000"
    {
        return None;
    }

    // Howard Hinnant's proleptic Gregorian civil-to-days formula.
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = (y - era * 400) as u64;
    let m_adj = if month > 2 { month - 3 } else { month + 9 } as u64;
    let doy = (153 * m_adj + 2) / 5 + (day as u64) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + (doe as i64) - 719_468;

    let secs = days
        .checked_mul(86_400)?
        .checked_add(hour * 3_600 + minute * 60 + second)?;
    secs.checked_mul(1_000_000_000)?.checked_add(frac_ns)
}

/// Converts a 13-digit epoch-millisecond timestamp to nanoseconds. Any other magnitude means the
/// venue changed units, and a 13-digit value past `i64::MAX / 1e6` (year 2262) is malformed;
/// both return `None` (a parse error at the caller) instead of panicking or wrapping negative.
#[inline]
pub(crate) fn epoch_ms_to_ns(ms: i64) -> Option<i64> {
    if (1_000_000_000_000..10_000_000_000_000).contains(&ms) {
        ms.checked_mul(1_000_000)
    } else {
        None
    }
}

/// Converts a 10-digit epoch-second timestamp to nanoseconds (`None` for any other magnitude).
#[inline]
pub(crate) fn epoch_s_to_ns(s: i64) -> Option<i64> {
    if (1_000_000_000..10_000_000_000).contains(&s) {
        s.checked_mul(1_000_000_000)
    } else {
        None
    }
}

/// Returns the registered [`VenueAdapter`] for `venue` with its default streams (BBO + trades).
pub fn adapter_for_venue(venue: VenueId) -> Option<Arc<dyn VenueAdapter>> {
    adapter_for_venue_with(venue, ExtraStreams::NONE)
}

/// Returns the registered [`VenueAdapter`] for `venue`, also subscribing the opt-in `extra`
/// streams it publishes (venues without them ignore the flags; see each adapter's docs).
pub fn adapter_for_venue_with(
    venue: VenueId,
    extra: ExtraStreams,
) -> Option<Arc<dyn VenueAdapter>> {
    match venue {
        VenueId::BinanceFutures => Some(Arc::new(BinanceFuturesAdapter::new(extra))),
        VenueId::BinanceSpot => Some(Arc::new(BinanceSpotAdapter)),
        VenueId::BybitLinear => Some(Arc::new(BybitLinearAdapter::new(extra))),
        VenueId::OkxSwap => Some(Arc::new(OkxSwapAdapter::new(extra))),
        VenueId::GateFutures => Some(Arc::new(GateFuturesAdapter::new(extra))),
        VenueId::MexcFutures => Some(Arc::new(MexcFuturesAdapter)),
        VenueId::BitgetFutures => Some(Arc::new(BitgetFuturesAdapter)),
        VenueId::KucoinFutures => Some(Arc::new(KucoinFuturesAdapter::new())),
        VenueId::HtxLinear => Some(Arc::new(HtxLinearAdapter)),
        VenueId::KrakenFutures => Some(Arc::new(KrakenFuturesAdapter)),
        VenueId::BingxSwap => Some(Arc::new(BingxSwapAdapter)),
        VenueId::CoinbaseSpot => Some(Arc::new(CoinbaseSpotAdapter)),
        VenueId::Hyperliquid => Some(Arc::new(HyperliquidAdapter::new(extra))),
        VenueId::Lighter => Some(Arc::new(LighterAdapter::with_extra_streams(extra))),
        VenueId::DydxV4 => Some(Arc::new(DydxV4Adapter)),
        VenueId::Paradex => Some(Arc::new(ParadexAdapter)),
        VenueId::Backpack => Some(Arc::new(BackpackAdapter)),
        VenueId::Deribit => Some(Arc::new(DeribitAdapter::new(extra))),
        VenueId::Aevo => Some(Arc::new(AevoAdapter)),
        VenueId::Extended => Some(Arc::new(ExtendedAdapter::new(extra))),
        VenueId::UpbitSpot => Some(Arc::new(UpbitSpotAdapter)),
        VenueId::BithumbSpot => Some(Arc::new(BithumbSpotAdapter)),
        VenueId::SwissquoteEcn => Some(Arc::new(SwissquoteEcnAdapter)),
    }
}

/// Lists every venue wired with a live market-data adapter (all of [`VenueId::all`]).
pub fn implemented_venues() -> &'static [VenueId] {
    VenueId::all()
}
