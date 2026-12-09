//! DNS search for undocumented hosts: `<word>.<venue apex domain>` for a wordlist of
//! latency-relevant labels (`fstream-mm`, `api-aws`, `ws-fapi`, ...).
//!
//! Only DNS is queried here. Names that resolve are returned so `mm probe endpoints --search`
//! can probe them like any other candidate. Domains with wildcard DNS answer every name, so we
//! resolve a random label first (several rounds, to collect round-robin wildcard pools) and flag
//! hits that return only the wildcard addresses.

use std::collections::HashSet;
use std::net::IpAddr;
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use mm_core::{MonotonicClock, VenueId};
use serde::Serialize;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

use crate::catalog::venue_domains;
use crate::resolve::{AddrFamily, resolve_all};
use crate::stage::FailureKind;

/// Labels commonly used for API, stream, market-maker, regional, and order-entry hosts.
pub const DEFAULT_WORDS: &[&str] = &[
    "api",
    "api1",
    "api2",
    "api3",
    "api4",
    "api5",
    "api-gcp",
    "api-aws",
    "aws",
    "api-mm",
    "mm",
    "mmapi",
    "fapi",
    "fapi-mm",
    "fapi-aws",
    "dapi",
    "fstream",
    "fstream-mm",
    "fstream-auth",
    "dstream",
    "stream",
    "stream-mm",
    "stream-sbe",
    "stream-aws",
    "streams",
    "ws",
    "wss",
    "ws-api",
    "ws-fapi",
    "ws-fapi-mm",
    "ws-mm",
    "wsaws",
    "ws-aws",
    "ws-auth",
    "ws-private",
    "ws-public",
    "ws-trade",
    "wsapi",
    "trade",
    "order",
    "orders",
    "fix",
    "fix-oe",
    "fix-md",
    "fix-dc",
    "colo",
    "jp",
    "tokyo",
    "ap",
    "apne1",
    "sg",
    "hk",
    "fx-ws",
    "fx-api",
    "futures",
    "contract",
    "open-api",
    "open-api-swap",
    "openapi",
    "market",
    "marketdata",
    "md",
    "data",
    "data-api",
    "data-stream",
    "public",
    "private",
    "edge",
    "direct",
    "ws-direct",
    "pro",
    "vip",
    "inst",
    "institutional",
    "api-pub",
    "api-ui",
    "indexer",
    "mainnet",
    "prod",
    "api-futures",
    "ws-api-futures",
];

#[derive(Debug, Clone)]
pub struct SearchConfig {
    pub words: Vec<String>,
    pub concurrency: usize,
    pub timeout: Duration,
    pub family: AddrFamily,
}

#[derive(Debug, Clone, Serialize)]
pub struct SearchHit {
    pub venue: VenueId,
    pub fqdn: String,
    pub ips: Vec<IpAddr>,
    /// All addresses equal the domain's wildcard answer: the name probably does not exist.
    pub wildcard: bool,
    /// Already in the built-in catalog.
    pub known: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct WildcardDomain {
    pub domain: String,
    pub ips: Vec<IpAddr>,
}

#[derive(Debug, Clone, Serialize)]
pub struct SearchReport {
    /// Distinct names looked up.
    pub queried: usize,
    pub misses: usize,
    pub timeouts: usize,
    pub wildcard_domains: Vec<WildcardDomain>,
    pub hits: Vec<SearchHit>,
}

/// DNS rounds for the wildcard probe: a round-robin wildcard pool returns a different subset
/// per answer, and hits are only flagged when all their addresses fall inside the pool.
const WILDCARD_ROUNDS: u32 = 3;

/// Looks up `word.domain` for every venue domain and word (each distinct name once), at most
/// `cfg.concurrency` lookups in flight.
pub async fn dns_search(
    venues: &[VenueId],
    known_hosts: &HashSet<String>,
    cfg: &SearchConfig,
) -> SearchReport {
    let sem = Arc::new(Semaphore::new(cfg.concurrency.max(1)));
    let mut domains: Vec<(VenueId, &'static str)> = Vec::new();
    let mut seen_domains = HashSet::new();
    for &v in venues {
        for &d in venue_domains(v) {
            if seen_domains.insert(d) {
                domains.push((v, d));
            }
        }
    }

    // Wildcard detection with a label that cannot plausibly exist.
    let nonce = MonotonicClock::new().origin_wall_ns() as u64 ^ u64::from(std::process::id());
    let mut wildcard_tasks = JoinSet::new();
    for &(_, domain) in &domains {
        let sem = sem.clone();
        let (timeout, family) = (cfg.timeout, cfg.family);
        wildcard_tasks.spawn(async move {
            let _p = sem.acquire_owned().await.expect("semaphore never closed");
            let name = format!("mmprobe-nx-{nonce:016x}.{domain}");
            let ips = resolve_all(&name, 443, WILDCARD_ROUNDS, timeout, family)
                .await
                .map(|r| r.ips)
                .ok();
            (domain, ips)
        });
    }
    let mut wildcard_domains = Vec::new();
    while let Some(j) = wildcard_tasks.join_next().await {
        let (domain, ips) = j.expect("wildcard task panicked");
        if let Some(ips) = ips {
            wildcard_domains.push(WildcardDomain {
                domain: domain.to_string(),
                ips,
            });
        }
    }

    let names = search_names(&domains, &cfg.words);
    let queried = names.len();
    let (timeout, family) = (cfg.timeout, cfg.family);
    let results: Vec<_> = futures_util::stream::iter(names)
        .map(|(venue, domain, fqdn)| async move {
            let res = resolve_all(&fqdn, 443, 1, timeout, family).await;
            (venue, domain, fqdn, res)
        })
        .buffer_unordered(cfg.concurrency.max(1))
        .collect()
        .await;

    let mut hits = Vec::new();
    let mut misses = 0usize;
    let mut timeouts = 0usize;
    for (venue, domain, fqdn, res) in results {
        match res {
            Ok(r) => {
                let wildcard = wildcard_domains
                    .iter()
                    .find(|w| w.domain == domain)
                    .is_some_and(|w| r.ips.iter().all(|ip| w.ips.contains(ip)));
                hits.push(SearchHit {
                    venue,
                    known: known_hosts.contains(&fqdn),
                    fqdn,
                    ips: r.ips,
                    wildcard,
                });
            }
            Err(e) if e.kind == FailureKind::Timeout => timeouts += 1,
            Err(_) => misses += 1,
        }
    }
    hits.sort_by(|a, b| (a.venue, &a.fqdn).cmp(&(b.venue, &b.fqdn)));
    SearchReport {
        queried,
        misses,
        timeouts,
        wildcard_domains,
        hits,
    }
}

/// Every `word.domain` name, each distinct name once (first venue/domain wins). Words may
/// contain dots, so different (word, domain) pairs can name the same host.
fn search_names(
    domains: &[(VenueId, &'static str)],
    words: &[String],
) -> Vec<(VenueId, &'static str, String)> {
    let mut seen = HashSet::new();
    let mut names = Vec::new();
    for &(venue, domain) in domains {
        for word in words {
            let fqdn = format!("{word}.{domain}");
            if seen.insert(fqdn.clone()) {
                names.push((venue, domain, fqdn));
            }
        }
    }
    names
}

/// Parses a wordlist file: one label per line, `#` comments, validated as DNS labels;
/// duplicates (case-insensitive) are kept once, in first-seen order.
pub fn parse_wordlist(text: &str) -> Result<Vec<String>, String> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for (idx, raw) in text.lines().enumerate() {
        let w = raw
            .split('#')
            .next()
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        if w.is_empty() {
            continue;
        }
        let valid = w.len() <= 63
            && w.split('.').all(|label| {
                !label.is_empty()
                    && !label.starts_with('-')
                    && !label.ends_with('-')
                    && label
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'-')
            });
        if !valid {
            return Err(format!("line {}: '{w}' is not a valid DNS label", idx + 1));
        }
        if seen.insert(w.clone()) {
            out.push(w);
        }
    }
    if out.is_empty() {
        return Err("wordlist is empty".to_string());
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wordlist_validation() {
        assert_eq!(
            parse_wordlist("fstream-mm\n# c\nAPI-AWS\nws.private\n").unwrap(),
            vec!["fstream-mm", "api-aws", "ws.private"]
        );
        assert!(parse_wordlist("bad_label\n").is_err());
        assert!(parse_wordlist("-x\n").is_err());
        assert!(parse_wordlist("# only comments\n").is_err());
        assert_eq!(
            parse_wordlist("api\nAPI\nws\napi # again\n").unwrap(),
            vec!["api", "ws"]
        );
    }

    #[test]
    fn each_distinct_name_is_queried_once() {
        let domains = [
            (VenueId::BinanceFutures, "binance.com"),
            (VenueId::BinanceSpot, "x.binance.com"),
        ];
        let words = vec!["api".to_string(), "api".to_string(), "api.x".to_string()];
        let names: Vec<String> = search_names(&domains, &words)
            .into_iter()
            .map(|(_, _, n)| n)
            .collect();
        assert_eq!(
            names,
            vec![
                "api.binance.com",
                "api.x.binance.com",
                "api.x.x.binance.com"
            ]
        );
    }
}
