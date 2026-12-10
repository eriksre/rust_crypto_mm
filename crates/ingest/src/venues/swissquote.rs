//! Swissquote bank FX / metals ECN quotes (`SIGNAL_ONLY` reference feed).
//!
//! Swissquote publishes no public WebSocket; the verified free source is the REST quote endpoint
//! `https://forex-data-feed.swissquote.com/public-quotes/bboquotes/instrument/{BASE}/{QUOTE}`
//! (Squad 4, `research/cex/raw/squad4/track4_listings_and_tradfi.json`: unauthenticated, 5/5
//! distinct mids in 6 s, ~230 ms Sydney wall-minus-`ts`). The adapter therefore uses the racer's
//! HTTP poll transport ([`VenueAdapter::http_poll_interval`]): each racing connection polls each
//! instrument once a second, staggered, which stays within the polite 1-2 Hz per pair.
//!
//! Response (captured 2026-12-10): a JSON array with one entry per Swissquote platform, each with
//! `ts` (epoch ms) and `spreadProfilePrices` (`standard`/`premium`/`prime`/`elite`, varying by
//! platform). Every profile is the same mid with a symmetric markup, so the adapter takes the
//! newest entry (the last one listed when several share the newest `ts`) and, within it, the
//! tightest profile: the closest published quote to the raw ECN top of book. An unknown
//! instrument answers `[]` with HTTP 200, reported as an error.
//!
//! Quotes carry no sizes: the [`MarketEvent::Bbo`] sizes are `0`, which every consumer reads as
//! "size unknown" (as with MEXC tickers), never as an executable size.
//!
//! Symbols: canonical `XAU-USD`, `XAG-USD`, `EUR-USD`, `USD-JPY` map to `XAU/USD` etc. A crypto
//! symbol maps to a URL that returns `[]`, so only register this venue's own instruments.

use std::time::Duration;

use mm_core::{EventTimings, MarketEvent, NormalizedEvent, SymbolRegistry, VenueId};
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::adapter::{ParseOutcome, VenueAdapter};
use crate::venues::{epoch_ms_to_ns, parse_raw_fixed_e8};

const SWISSQUOTE_QUOTES_BASE: &str =
    "https://forex-data-feed.swissquote.com/public-quotes/bboquotes/instrument";
/// Per-connection poll period for each instrument.
const POLL_INTERVAL: Duration = Duration::from_secs(1);

/// Swissquote ECN BBO quote poller (`XAU-USD`, `XAG-USD`, `EUR-USD`, `USD-JPY`, ...).
#[derive(Debug, Clone, Copy, Default)]
pub struct SwissquoteEcnAdapter;

#[derive(Deserialize)]
struct SqPlatformQuote<'a> {
    #[serde(borrow, rename = "spreadProfilePrices")]
    profiles: Vec<SqProfile<'a>>,
    ts: i64,
}

#[derive(Deserialize)]
struct SqProfile<'a> {
    #[serde(borrow, rename = "spreadProfile")]
    name: &'a str,
    bid: &'a RawValue,
    ask: &'a RawValue,
}

/// `XAU-USD` -> `XAU/USD`; `None` for a malformed symbol.
fn instrument_path(canonical: &str) -> Option<String> {
    let (base, quote) = canonical.split_once('-')?;
    Some(format!(
        "{}/{}",
        base.to_ascii_uppercase(),
        quote.to_ascii_uppercase()
    ))
}

impl VenueAdapter for SwissquoteEcnAdapter {
    fn venue_id(&self) -> VenueId {
        VenueId::SwissquoteEcn
    }

    /// One HTTPS quote URL per instrument (polled, not a WebSocket).
    fn ws_urls(&self, symbols: &[String]) -> Vec<String> {
        symbols
            .iter()
            .filter_map(|s| instrument_path(s))
            .map(|path| format!("{SWISSQUOTE_QUOTES_BASE}/{path}"))
            .collect()
    }

    fn subscribe_messages(&self, _symbols: &[String]) -> Vec<String> {
        Vec::new()
    }

    fn http_poll_interval(&self) -> Option<Duration> {
        Some(POLL_INTERVAL)
    }

    fn parse_frame(
        &self,
        _bytes: &[u8],
        _registry: &SymbolRegistry,
        _timings: EventTimings,
        _out: &mut Vec<NormalizedEvent>,
    ) -> ParseOutcome {
        ParseOutcome::Error(
            "swissquote quotes are polled over HTTP; a body needs the URL it answers".to_string(),
        )
    }

    fn parse_poll_response(
        &self,
        url: &str,
        body: &[u8],
        registry: &SymbolRegistry,
        mut timings: EventTimings,
        out: &mut Vec<NormalizedEvent>,
    ) -> ParseOutcome {
        // The body never names the instrument: it is the URL's last two path segments.
        let Some(canonical) = url
            .rsplit_once('/')
            .and_then(|(rest, quote)| Some((rest.rsplit_once('/')?.1, quote)))
            .map(|(base, quote)| format!("{base}-{quote}"))
        else {
            return ParseOutcome::Error(format!("swissquote URL '{url}' has no BASE/QUOTE path"));
        };
        let Some(symbol) = registry.get(&canonical) else {
            return ParseOutcome::Error(format!(
                "swissquote symbol '{canonical}' is not registered"
            ));
        };
        let quotes: Vec<SqPlatformQuote<'_>> = match serde_json::from_slice(body) {
            Ok(q) => q,
            Err(err) => return ParseOutcome::Error(format!("swissquote quotes: {err}")),
        };
        let Some(newest) = quotes.iter().max_by_key(|q| q.ts) else {
            return ParseOutcome::Error(format!(
                "swissquote returned no quotes for '{canonical}' (unknown instrument?)"
            ));
        };
        let Some(ts_ns) = epoch_ms_to_ns(newest.ts) else {
            return ParseOutcome::Error(format!(
                "swissquote ts {} is not 13-digit epoch ms",
                newest.ts
            ));
        };
        let mut best: Option<(i64, i64)> = None;
        for p in &newest.profiles {
            let (Some(bid), Some(ask)) = (parse_raw_fixed_e8(p.bid), parse_raw_fixed_e8(p.ask))
            else {
                return ParseOutcome::Error(format!(
                    "invalid swissquote profile '{}' bid={} ask={}",
                    p.name,
                    p.bid.get(),
                    p.ask.get()
                ));
            };
            if bid <= 0 || ask <= 0 || bid > ask {
                return ParseOutcome::Error(format!(
                    "swissquote profile '{}' is not a valid quote (bid {bid}, ask {ask})",
                    p.name
                ));
            }
            if best.is_none_or(|(b, a)| ask - bid < a - b) {
                best = Some((bid, ask));
            }
        }
        let Some((bid_px, ask_px)) = best else {
            return ParseOutcome::Error("swissquote quote has no spread profiles".to_string());
        };
        timings.exchange_ts_ns = ts_ns;
        out.push(NormalizedEvent {
            venue: VenueId::SwissquoteEcn,
            symbol,
            seq: 0,
            timings,
            payload: MarketEvent::Bbo {
                bid_px,
                // No sizes are published: 0 = unknown.
                bid_qty: 0,
                ask_px,
                ask_qty: 0,
            },
        });
        ParseOutcome::Events(1)
    }
}
