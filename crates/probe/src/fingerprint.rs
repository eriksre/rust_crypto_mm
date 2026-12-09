//! Response-header fingerprinting: which edge network answered, where, and what rate-limit
//! state the venue reports.
//!
//! Edge detection keys off headers each provider documents as its own (`cf-ray`,
//! `x-amz-cf-pop`, `x-served-by`, ...). Rate-limit headers are recognised by naming convention
//! and classified into limit / remaining / used / reset so venues can be compared.

use serde::Serialize;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "provider", rename_all = "snake_case")]
pub enum Edge {
    /// `cf-ray: <id>-<COLO>`; colo is the IATA code of the Cloudflare PoP.
    Cloudflare {
        colo: Option<String>,
    },
    /// `x-amz-cf-pop: NRT57-P3`.
    CloudFront {
        pop: Option<String>,
    },
    Akamai,
    /// `x-served-by: cache-nrt-xxx`.
    Fastly {
        pop: Option<String>,
    },
    TencentEdgeOne,
    AwsElb,
    AwsApiGateway,
    /// No known edge signature; `server` header (if any) is reported separately.
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RateLimitField {
    Limit,
    Remaining,
    Used,
    Reset,
    RetryAfter,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RateLimitHeader {
    pub name: String,
    pub value: String,
    pub field: RateLimitField,
    /// Window parsed from a `-<n><unit>` name suffix (`x-mbx-used-weight-1m` -> `1m`).
    pub window: Option<String>,
    pub numeric: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Fingerprint {
    pub edge: Edge,
    pub server: Option<String>,
    pub via: Option<String>,
    /// Edge/cache/request-id headers worth keeping verbatim.
    pub edge_headers: Vec<(String, String)>,
    pub rate_limits: Vec<RateLimitHeader>,
}

const EDGE_HEADER_NAMES: &[&str] = &[
    "cf-ray",
    "cf-cache-status",
    "x-amz-cf-pop",
    "x-amz-cf-id",
    "x-cache",
    "x-served-by",
    "x-cache-hits",
    "x-akamai-request-id",
    "akamai-grn",
    "x-akamai-transformed",
    "eo-log-uuid",
    "eo-cache-status",
    "x-amzn-requestid",
    "x-amz-apigw-id",
    "x-amzn-trace-id",
    "x-envoy-upstream-service-time",
    "x-request-id",
    "x-response-time",
    "alt-svc",
];

/// Fingerprints one response's headers (names must already be lowercase).
pub fn fingerprint(headers: &[(String, String)]) -> Fingerprint {
    let get = |name: &str| {
        headers
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    };
    let server = get("server").map(str::to_string);
    let via = get("via").map(str::to_string);
    let server_lc = server.as_deref().unwrap_or("").to_ascii_lowercase();
    let via_lc = via.as_deref().unwrap_or("").to_ascii_lowercase();

    let edge = if let Some(ray) = get("cf-ray") {
        Edge::Cloudflare {
            colo: ray.rsplit_once('-').map(|(_, c)| c.to_string()),
        }
    } else if server_lc == "cloudflare" {
        Edge::Cloudflare { colo: None }
    } else if let Some(pop) = get("x-amz-cf-pop") {
        Edge::CloudFront {
            pop: Some(pop.to_string()),
        }
    } else if get("x-amz-cf-id").is_some() || via_lc.contains("cloudfront") {
        Edge::CloudFront { pop: None }
    } else if server_lc.starts_with("akamai")
        || get("akamai-grn").is_some()
        || get("x-akamai-request-id").is_some()
    {
        Edge::Akamai
    } else if let Some(sb) = get("x-served-by").filter(|v| v.starts_with("cache-")) {
        Edge::Fastly {
            pop: sb.split(',').next().map(|s| s.trim().to_string()),
        }
    } else if get("eo-log-uuid").is_some()
        || get("eo-cache-status").is_some()
        || server_lc.contains("edgeone")
    {
        Edge::TencentEdgeOne
    } else if get("x-amz-apigw-id").is_some() {
        Edge::AwsApiGateway
    } else if server_lc.starts_with("awselb") {
        Edge::AwsElb
    } else {
        Edge::Unknown
    };

    let edge_headers = headers
        .iter()
        .filter(|(k, _)| EDGE_HEADER_NAMES.contains(&k.as_str()))
        .cloned()
        .collect();

    let rate_limits = headers
        .iter()
        .filter_map(|(k, v)| classify_rate_limit(k, v))
        .collect();

    Fingerprint {
        edge,
        server,
        via,
        edge_headers,
        rate_limits,
    }
}

/// Returns `Some` when `name` (lowercase) is a rate-limit header.
///
/// Conventions covered: IETF `ratelimit-*`, `x-ratelimit-*`, Binance `x-mbx-used-weight-*` /
/// `x-mbx-order-count-*`, Bybit `x-bapi-limit*`, Gate `x-gate-ratelimit-*`, KuCoin
/// `gw-ratelimit-*`, and `retry-after`.
pub fn classify_rate_limit(name: &str, value: &str) -> Option<RateLimitHeader> {
    let is_rl = name == "retry-after"
        || name.contains("ratelimit")
        || name.contains("rate-limit")
        || name.contains("used-weight")
        || name.contains("order-count")
        || name.contains("bapi-limit");
    if !is_rl {
        return None;
    }
    let field = if name == "retry-after" {
        RateLimitField::RetryAfter
    } else if name.contains("remain") || name.ends_with("limit-status") {
        RateLimitField::Remaining
    } else if name.contains("reset") {
        RateLimitField::Reset
    } else if name.contains("used") || name.contains("count") {
        RateLimitField::Used
    } else {
        // Every remaining `is_rl` name contains "limit" (`ratelimit`, `rate-limit`, `bapi-limit`).
        RateLimitField::Limit
    };
    Some(RateLimitHeader {
        name: name.to_string(),
        value: value.to_string(),
        field,
        window: window_suffix(name),
        numeric: value.trim().parse::<i64>().ok(),
    })
}

fn window_suffix(name: &str) -> Option<String> {
    let (_, last) = name.rsplit_once('-')?;
    let unit = last.chars().last()?;
    let digits = &last[..last.len() - unit.len_utf8()];
    if !digits.is_empty()
        && digits.bytes().all(|b| b.is_ascii_digit())
        && matches!(unit, 's' | 'm' | 'h' | 'd')
    {
        Some(last.to_string())
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hs(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_ascii_lowercase(), v.to_string()))
            .collect()
    }

    #[test]
    fn cloudflare_colo_from_cf_ray() {
        let fp = fingerprint(&hs(&[
            ("Server", "cloudflare"),
            ("CF-RAY", "8f1a2b3c4d5e6f70-NRT"),
        ]));
        assert_eq!(
            fp.edge,
            Edge::Cloudflare {
                colo: Some("NRT".into())
            }
        );
        assert!(fp.edge_headers.iter().any(|(k, _)| k == "cf-ray"));
    }

    #[test]
    fn cloudfront_pop_and_via() {
        let fp = fingerprint(&hs(&[
            ("Via", "1.1 abc.cloudfront.net (CloudFront)"),
            ("X-Amz-Cf-Pop", "NRT57-P3"),
            ("X-Cache", "Miss from cloudfront"),
        ]));
        assert_eq!(
            fp.edge,
            Edge::CloudFront {
                pop: Some("NRT57-P3".into())
            }
        );
        let fp = fingerprint(&hs(&[("Via", "1.1 abc.cloudfront.net (CloudFront)")]));
        assert_eq!(fp.edge, Edge::CloudFront { pop: None });
    }

    #[test]
    fn akamai_and_fastly_and_unknown() {
        assert_eq!(
            fingerprint(&hs(&[("Server", "AkamaiGHost")])).edge,
            Edge::Akamai
        );
        assert_eq!(
            fingerprint(&hs(&[("X-Served-By", "cache-nrt-rjtf7700048-NRT")])).edge,
            Edge::Fastly {
                pop: Some("cache-nrt-rjtf7700048-NRT".into())
            }
        );
        let fp = fingerprint(&hs(&[("Server", "nginx")]));
        assert_eq!(fp.edge, Edge::Unknown);
        assert_eq!(fp.server.as_deref(), Some("nginx"));
    }

    #[test]
    fn rate_limit_headers_are_classified_across_venue_conventions() {
        let fp = fingerprint(&hs(&[
            ("X-MBX-USED-WEIGHT-1M", "31"),
            ("X-MBX-ORDER-COUNT-10S", "2"),
            ("X-Bapi-Limit", "100"),
            ("X-Bapi-Limit-Status", "99"),
            ("X-Bapi-Limit-Reset-Timestamp", "1733700000000"),
            ("X-Gate-RateLimit-Requests-Remain", "199"),
            ("gw-ratelimit-limit", "2000"),
            ("x-ratelimit-limit", "20"),
            ("Retry-After", "3"),
            ("Content-Type", "application/json"),
        ]));
        let by_name = |n: &str| fp.rate_limits.iter().find(|r| r.name == n).unwrap();
        let w = by_name("x-mbx-used-weight-1m");
        assert_eq!(
            (w.field, w.window.as_deref(), w.numeric),
            (RateLimitField::Used, Some("1m"), Some(31))
        );
        assert_eq!(
            by_name("x-mbx-order-count-10s").window.as_deref(),
            Some("10s")
        );
        assert_eq!(by_name("x-bapi-limit").field, RateLimitField::Limit);
        assert_eq!(
            by_name("x-bapi-limit-status").field,
            RateLimitField::Remaining
        );
        assert_eq!(
            by_name("x-bapi-limit-reset-timestamp").field,
            RateLimitField::Reset
        );
        assert_eq!(
            by_name("x-gate-ratelimit-requests-remain").field,
            RateLimitField::Remaining
        );
        assert_eq!(by_name("gw-ratelimit-limit").field, RateLimitField::Limit);
        assert_eq!(by_name("retry-after").field, RateLimitField::RetryAfter);
        assert_eq!(
            fp.rate_limits.len(),
            9,
            "content-type must not be classified"
        );
    }
}
