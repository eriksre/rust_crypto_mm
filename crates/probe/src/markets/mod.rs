//! `mm probe markets`: direct-from-source long-tail opportunity scanner.
//!
//! Every venue is queried on its own public REST API (no aggregators) concurrently. Each venue
//! produces an explicit outcome: rows plus warnings for partial data, or an error with the
//! failing URL and reason. A venue that fails never disappears from the report.
//!
//! Reference venues (normally the leaders) are scanned alongside so `leader_overlap` means
//! something even when you only rank long-tail venues; they are not ranked unless also listed
//! in `venues`.

pub mod dec;
pub mod model;
pub mod venues;

use std::collections::HashMap;
use std::time::{Duration, Instant};

use mm_core::VenueId;
use serde::Serialize;
use tokio::task::JoinSet;
use tracing::warn;

pub use model::{Flag, MarketMetrics, MarketRow, ScoreParams, compute_metrics};
pub use venues::{FetchError, FetchErrorKind, ScanCtx, default_base_url};

#[derive(Debug, Clone)]
pub struct MarketScanConfig {
    /// Venues whose markets are ranked.
    pub venues: Vec<VenueId>,
    /// Extra venues scanned unranked so overlap is measured against them (normally the leaders).
    pub reference_venues: Vec<VenueId>,
    pub timeout: Duration,
    pub book_limit: usize,
    pub book_concurrency: usize,
    /// Per-venue REST base override (alternate / regional / MM host, or a local mock).
    pub base_urls: HashMap<VenueId, String>,
    pub params: ScoreParams,
}

#[derive(Debug, Clone, Serialize)]
pub struct VenueScan {
    pub venue: VenueId,
    pub base_url: Option<String>,
    pub ranked: bool,
    pub ok: bool,
    pub error: Option<String>,
    pub warnings: Vec<String>,
    pub markets: usize,
    pub elapsed_ms: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct MarketsReport {
    pub params: ScoreParams,
    pub venues: Vec<VenueScan>,
    /// All markets, maker-ranked first (by rank), then the rest by volume.
    pub markets: Vec<MarketMetrics>,
}

/// Validates a REST base override: an absolute `http(s)` URL without credentials. Returns it
/// without a trailing `/` (venue paths are appended to it).
pub fn parse_base_url(raw: &str) -> Result<String, String> {
    let raw = raw.trim();
    let url = url::Url::parse(raw).map_err(|e| format!("not a valid URL: {e}"))?;
    if !url.username().is_empty() || url.password().is_some() {
        return Err("credentials in URLs are not supported".to_string());
    }
    if !matches!(url.scheme(), "http" | "https") || url.host_str().is_none() {
        return Err(format!(
            "'{}' must be an http(s) URL with a host",
            crate::target::redact_url_arg(raw)
        ));
    }
    Ok(raw.trim_end_matches('/').to_string())
}

pub async fn scan_markets(cfg: MarketScanConfig) -> anyhow::Result<MarketsReport> {
    let ctx = std::sync::Arc::new(
        ScanCtx::new(cfg.timeout, cfg.book_limit, cfg.book_concurrency)
            .map_err(|e| anyhow::anyhow!("build HTTP client: {e}"))?,
    );

    let mut scan_set: Vec<VenueId> = cfg.venues.clone();
    for &v in &cfg.reference_venues {
        if !scan_set.contains(&v) {
            scan_set.push(v);
        }
    }

    let mut tasks = JoinSet::new();
    for &venue in &scan_set {
        let base = cfg
            .base_urls
            .get(&venue)
            .cloned()
            .or_else(|| default_base_url(venue).map(str::to_string));
        let ctx = ctx.clone();
        tasks.spawn(async move {
            let started = Instant::now();
            let res = match &base {
                Some(b) => venues::scan(&ctx, venue, b.trim_end_matches('/')).await,
                None => venues::scan(&ctx, venue, "").await,
            };
            (venue, base, res, started.elapsed())
        });
    }

    let mut scans = Vec::with_capacity(scan_set.len());
    let mut rows = Vec::new();
    while let Some(joined) = tasks.join_next().await {
        let (venue, base_url, res, elapsed) = joined.expect("venue scan task panicked");
        let ranked = cfg.venues.contains(&venue);
        let elapsed_ms = elapsed.as_millis() as u64;
        match res {
            Ok(out) => {
                for w in &out.warnings {
                    warn!(venue = %venue, warning = %w, "markets scan partial data");
                }
                scans.push(VenueScan {
                    venue,
                    base_url,
                    ranked,
                    ok: true,
                    error: None,
                    warnings: out.warnings,
                    markets: out.rows.len(),
                    elapsed_ms,
                });
                rows.extend(out.rows);
            }
            Err(e) => {
                warn!(venue = %venue, error = %e, "markets scan failed");
                scans.push(VenueScan {
                    venue,
                    base_url,
                    ranked,
                    ok: false,
                    error: Some(e.to_string()),
                    warnings: Vec::new(),
                    markets: 0,
                    elapsed_ms,
                });
            }
        }
    }
    scans.sort_by_key(|s| scan_set.iter().position(|v| *v == s.venue));

    let mut markets = compute_metrics(rows, &cfg.venues, &cfg.params);
    markets.sort_by(|a, b| match (a.maker_rank, b.maker_rank) {
        (Some(x), Some(y)) => x.cmp(&y),
        (Some(_), None) => std::cmp::Ordering::Less,
        (None, Some(_)) => std::cmp::Ordering::Greater,
        (None, None) => b.row.volume_24h_usd.cmp(&a.row.volume_24h_usd),
    });

    Ok(MarketsReport {
        params: cfg.params,
        venues: scans,
        markets,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base_url_must_be_http_without_credentials() {
        assert_eq!(
            parse_base_url(" https://api.gateio.ws/ ").unwrap(),
            "https://api.gateio.ws"
        );
        assert_eq!(
            parse_base_url("http://127.0.0.1:8080").unwrap(),
            "http://127.0.0.1:8080"
        );
        let err = parse_base_url("https://key:secret@api.example").unwrap_err();
        assert!(
            err.contains("credentials") && !err.contains("secret"),
            "{err}"
        );
        assert!(parse_base_url("wss://api.example").is_err());
        assert!(parse_base_url("api.example").is_err());
    }
}
