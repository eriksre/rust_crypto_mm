//! Shared client plumbing for the Cloudflare control-plane Worker (`infra/cloudflare/src/index.ts`):
//! strict base-URL / bearer-token validation and a bounded, jittered retrying JSON `POST`.

use std::fmt;
use std::hash::{BuildHasher, RandomState};
use std::time::Duration;

use reqwest::StatusCode;
use url::{Host, Url};

/// Environment variable holding the Worker bearer token. Never accepted from CLI flags or configs.
pub const API_TOKEN_ENV: &str = "MM_API_TOKEN";
/// Worker fails closed (`503`) when its configured token is shorter than this.
pub const MIN_TOKEN_LEN: usize = 16;
/// Worker rejects supplied bearer tokens longer than this.
pub const MAX_TOKEN_LEN: usize = 512;
/// Upper bound on how much of an error response body is kept for logs.
const MAX_ERROR_BODY_CHARS: usize = 512;

#[derive(Debug, thiserror::Error)]
pub enum ControlPlaneConfigError {
    #[error("{API_TOKEN_ENV} is not set; control-plane calls fail closed without a bearer token")]
    TokenMissing,
    #[error(
        "{API_TOKEN_ENV} must be {MIN_TOKEN_LEN}..={MAX_TOKEN_LEN} characters after trimming (got {0})"
    )]
    TokenLength(usize),
    #[error("{API_TOKEN_ENV} must be printable ASCII without whitespace")]
    TokenCharset,
    #[error("invalid control-plane URL '{url}': {reason}")]
    InvalidUrl { url: String, reason: String },
}

/// Bearer token for the control plane. `Debug` never prints the secret.
#[derive(Clone)]
pub struct ApiToken(String);

impl ApiToken {
    /// Reads and validates [`API_TOKEN_ENV`].
    pub fn from_env() -> Result<Self, ControlPlaneConfigError> {
        match std::env::var(API_TOKEN_ENV) {
            Ok(raw) => Self::new(raw),
            Err(std::env::VarError::NotPresent) => Err(ControlPlaneConfigError::TokenMissing),
            Err(std::env::VarError::NotUnicode(_)) => Err(ControlPlaneConfigError::TokenCharset),
        }
    }

    /// Validates a token with the same trimming and length rules the Worker applies.
    pub fn new(raw: impl Into<String>) -> Result<Self, ControlPlaneConfigError> {
        let raw = raw.into();
        let trimmed = raw.trim();
        let len = trimmed.chars().count();
        if !(MIN_TOKEN_LEN..=MAX_TOKEN_LEN).contains(&len) {
            return Err(ControlPlaneConfigError::TokenLength(len));
        }
        if !trimmed.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(ControlPlaneConfigError::TokenCharset);
        }
        Ok(Self(trimmed.to_string()))
    }

    fn bearer(&self) -> String {
        format!("Bearer {}", self.0)
    }
}

impl fmt::Debug for ApiToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ApiToken(<redacted>)")
    }
}

/// Validated Worker base URL (scheme + host [+ port], no path, query, fragment or credentials).
///
/// `https` is required; plain `http` is accepted only for loopback hosts so the bearer token can
/// never cross a network in cleartext.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ControlPlaneEndpoint {
    base: Url,
}

impl ControlPlaneEndpoint {
    pub fn parse(raw: &str) -> Result<Self, ControlPlaneConfigError> {
        let invalid = |reason: &str| ControlPlaneConfigError::InvalidUrl {
            url: raw.to_string(),
            reason: reason.to_string(),
        };
        let url = Url::parse(raw.trim()).map_err(|e| invalid(&e.to_string()))?;
        let loopback = match url.host() {
            Some(Host::Domain(d)) => d.eq_ignore_ascii_case("localhost"),
            Some(Host::Ipv4(ip)) => ip.is_loopback(),
            Some(Host::Ipv6(ip)) => ip.is_loopback(),
            None => return Err(invalid("missing host")),
        };
        match url.scheme() {
            "https" => {}
            "http" if loopback => {}
            "http" => {
                return Err(invalid(
                    "plain http is only allowed for loopback hosts; use https",
                ));
            }
            _ => return Err(invalid("scheme must be https")),
        }
        if !url.username().is_empty() || url.password().is_some() {
            return Err(invalid("credentials must not be embedded in the URL"));
        }
        if url.query().is_some() || url.fragment().is_some() {
            return Err(invalid("query strings and fragments are not allowed"));
        }
        if url.path() != "/" {
            return Err(invalid(
                "pass the Worker base URL only (e.g. https://mm-control-plane.<sub>.workers.dev), not an /api path",
            ));
        }
        Ok(Self { base: url })
    }

    pub fn base(&self) -> &Url {
        &self.base
    }

    pub fn telemetry_url(&self) -> Url {
        self.base
            .join("api/telemetry")
            .expect("static relative path joins onto a validated base")
    }

    pub fn knowledge_sync_url(&self) -> Url {
        self.base
            .join("api/knowledge/sync")
            .expect("static relative path joins onto a validated base")
    }
}

/// Bounded exponential backoff with equal jitter for transient failures.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetryPolicy {
    /// Total attempts including the first (`>= 1`).
    pub max_attempts: u32,
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
}

impl RetryPolicy {
    /// Sleep before retry number `attempt` (1-based count of failures so far):
    /// `min(initial * 2^(attempt-1), max)`, jittered uniformly into `[d/2, d]`.
    fn backoff(&self, attempt: u32) -> Duration {
        let exp = self
            .initial_backoff
            .saturating_mul(1u32 << attempt.saturating_sub(1).min(16));
        let capped = exp.min(self.max_backoff);
        let half = capped / 2;
        half + half.mul_f64(jitter_unit())
    }
}

/// Uniform-ish value in `[0, 1)` from std's randomly keyed SipHash (no extra RNG dependency;
/// jitter only needs to de-synchronise retries, not be cryptographic).
fn jitter_unit() -> f64 {
    let bits = RandomState::new().hash_one(std::time::Instant::now());
    (bits >> 11) as f64 / (1u64 << 53) as f64
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PostSuccess {
    pub status: u16,
    pub attempts: u32,
    pub body: String,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PostError {
    #[error(
        "{op}: control plane rejected request with HTTP {status} after {attempts} attempt(s) (not retryable): {body}"
    )]
    Rejected {
        op: &'static str,
        status: u16,
        attempts: u32,
        body: String,
    },
    #[error("{op}: gave up after {attempts} attempt(s); last error: {last_error}")]
    Exhausted {
        op: &'static str,
        attempts: u32,
        last_error: String,
    },
}

impl PostError {
    pub fn attempts(&self) -> u32 {
        match self {
            Self::Rejected { attempts, .. } | Self::Exhausted { attempts, .. } => *attempts,
        }
    }
}

/// Builds the shared HTTP client: explicit total + connect timeouts and no redirects (a redirected
/// `POST` is a misconfiguration and must not silently re-send the bearer token elsewhere).
pub fn build_http_client(timeout: Duration) -> Result<reqwest::Client, reqwest::Error> {
    reqwest::Client::builder()
        .timeout(timeout)
        .connect_timeout(timeout.min(Duration::from_secs(5)))
        .redirect(reqwest::redirect::Policy::none())
        .user_agent(concat!("mm-telemetry/", env!("CARGO_PKG_VERSION")))
        .build()
}

fn is_transient(status: StatusCode) -> bool {
    status.is_server_error()
        || status == StatusCode::TOO_MANY_REQUESTS
        || status == StatusCode::REQUEST_TIMEOUT
}

fn truncate_chars(s: &str, max: usize) -> String {
    match s.char_indices().nth(max) {
        Some((idx, _)) => format!("{}…", &s[..idx]),
        None => s.to_string(),
    }
}

/// `POST`s a JSON body with bearer auth, retrying only transient failures (timeouts, connect
/// errors, `408`, `429`, `5xx`) under `policy`. Every retry is logged with the operation, attempt,
/// reason and sleep; the token is never logged.
pub async fn post_json(
    client: &reqwest::Client,
    url: &Url,
    token: &ApiToken,
    body: &[u8],
    policy: RetryPolicy,
    op: &'static str,
) -> Result<PostSuccess, PostError> {
    let max_attempts = policy.max_attempts.max(1);
    let mut attempt: u32 = 0;
    loop {
        attempt += 1;
        let result = client
            .post(url.clone())
            .header(reqwest::header::AUTHORIZATION, token.bearer())
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(body.to_vec())
            .send()
            .await;

        let reason = match result {
            Ok(resp) => {
                let status = resp.status();
                let text = resp
                    .text()
                    .await
                    .unwrap_or_else(|e| format!("<unreadable response body: {e}>"));
                if status.is_success() {
                    return Ok(PostSuccess {
                        status: status.as_u16(),
                        attempts: attempt,
                        body: text,
                    });
                }
                let snippet = truncate_chars(&text, MAX_ERROR_BODY_CHARS);
                if !is_transient(status) {
                    return Err(PostError::Rejected {
                        op,
                        status: status.as_u16(),
                        attempts: attempt,
                        body: snippet,
                    });
                }
                format!("HTTP {}: {snippet}", status.as_u16())
            }
            Err(e) if e.is_timeout() => format!("timeout: {e}"),
            Err(e) => format!("transport error: {e}"),
        };

        if attempt >= max_attempts {
            return Err(PostError::Exhausted {
                op,
                attempts: attempt,
                last_error: reason,
            });
        }
        let sleep = policy.backoff(attempt);
        tracing::warn!(
            op,
            url = %url,
            attempt,
            max_attempts,
            reason = %reason,
            sleep_ms = sleep.as_millis() as u64,
            "control-plane POST failed; retrying"
        );
        tokio::time::sleep(sleep).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn endpoint_requires_https_except_loopback_and_bare_base() {
        let ok = ControlPlaneEndpoint::parse("https://mm.example.workers.dev").unwrap();
        assert_eq!(
            ok.telemetry_url().as_str(),
            "https://mm.example.workers.dev/api/telemetry"
        );
        assert_eq!(
            ok.knowledge_sync_url().as_str(),
            "https://mm.example.workers.dev/api/knowledge/sync"
        );
        assert!(ControlPlaneEndpoint::parse("http://127.0.0.1:8787/").is_ok());
        assert!(ControlPlaneEndpoint::parse("http://localhost:8787").is_ok());
        for bad in [
            "http://mm.example.workers.dev",
            "https://mm.example.workers.dev/api/telemetry",
            "https://user:pw@mm.example.workers.dev",
            "https://mm.example.workers.dev/?x=1",
            "ftp://mm.example.workers.dev",
            "not a url",
        ] {
            assert!(
                ControlPlaneEndpoint::parse(bad).is_err(),
                "{bad} must be rejected"
            );
        }
    }

    #[test]
    fn token_fails_closed_and_never_debug_prints() {
        assert!(matches!(
            ApiToken::new("short"),
            Err(ControlPlaneConfigError::TokenLength(5))
        ));
        assert!(matches!(
            ApiToken::new("has space inside token!!"),
            Err(ControlPlaneConfigError::TokenCharset)
        ));
        let token = ApiToken::new("  0123456789abcdef0123  ").unwrap();
        assert_eq!(token.bearer(), "Bearer 0123456789abcdef0123");
        assert!(!format!("{token:?}").contains("0123456789abcdef"));
    }

    #[test]
    fn backoff_is_capped_and_jittered_within_bounds() {
        let p = RetryPolicy {
            max_attempts: 10,
            initial_backoff: Duration::from_millis(100),
            max_backoff: Duration::from_millis(800),
        };
        for attempt in 1..=10 {
            let nominal = Duration::from_millis(100 * (1u64 << (attempt - 1))).min(p.max_backoff);
            let d = p.backoff(attempt);
            assert!(
                d >= nominal / 2 && d <= nominal,
                "attempt {attempt}: {d:?} vs {nominal:?}"
            );
        }
    }
}
