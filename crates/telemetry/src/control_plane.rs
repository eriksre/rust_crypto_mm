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
pub const MAX_ERROR_BODY_CHARS: usize = 512;
/// Upper bound on response bytes read from the Worker; its JSON replies are a few hundred bytes,
/// so anything longer is a proxy or error page and only its head is kept.
pub const MAX_RESPONSE_BYTES: usize = 64 * 1024;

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
    /// `url` is redacted: credentials, query and fragment never reach logs or stderr.
    #[error("invalid control-plane URL '{url}': {reason}")]
    InvalidUrl { url: String, reason: String },
    #[error("control-plane HTTP timeout must be > 0")]
    ZeroTimeout,
    #[error("invalid control-plane retry policy: {0}")]
    InvalidRetry(String),
    #[error("failed to build control-plane HTTP client: {0}")]
    HttpClient(#[from] reqwest::Error),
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

    /// `Authorization` value marked sensitive, so `Debug` of the header or request never shows it.
    fn bearer_header(&self) -> reqwest::header::HeaderValue {
        let mut value = reqwest::header::HeaderValue::from_str(&format!("Bearer {}", self.0))
            .expect("ApiToken::new admits only printable ASCII, which is always a valid header value");
        value.set_sensitive(true);
        value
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
            url: redact_url(raw),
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

/// A rejected URL as it may appear in errors: userinfo, query and fragment removed. Whatever is
/// left is shown only if it no longer contains `@`, `?` or `#` (e.g. `user:pw@host` without a
/// scheme parses with the secret in its path).
fn redact_url(raw: &str) -> String {
    let raw = raw.trim();
    let shown = match Url::parse(raw) {
        Ok(mut url) if !url.cannot_be_a_base() => {
            url.set_query(None);
            url.set_fragment(None);
            // Both only fail for host-less URLs, which carry no userinfo to remove.
            let _ = url.set_username("");
            let _ = url.set_password(None);
            url.to_string()
        }
        _ => raw.to_string(),
    };
    if shown.contains(['@', '?', '#']) {
        "<redacted: URL with credentials, query or fragment>".to_string()
    } else {
        truncate_chars(&shown, 256)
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
    /// `max_attempts >= 1` and `initial_backoff <= max_backoff`.
    pub fn validate(&self) -> Result<(), ControlPlaneConfigError> {
        if self.max_attempts == 0 {
            return Err(ControlPlaneConfigError::InvalidRetry(
                "max_attempts must be >= 1".to_string(),
            ));
        }
        if self.initial_backoff > self.max_backoff {
            return Err(ControlPlaneConfigError::InvalidRetry(format!(
                "initial_backoff {:?} exceeds max_backoff {:?}",
                self.initial_backoff, self.max_backoff
            )));
        }
        Ok(())
    }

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
    /// At most [`MAX_RESPONSE_BYTES`] of the response, lossily decoded as UTF-8.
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
    /// Nothing was sent: the retry policy or the request itself is invalid.
    #[error("{op}: request not sent: {reason}")]
    InvalidRequest { op: &'static str, reason: String },
}

impl PostError {
    pub fn attempts(&self) -> u32 {
        match self {
            Self::Rejected { attempts, .. } | Self::Exhausted { attempts, .. } => *attempts,
            Self::InvalidRequest { .. } => 0,
        }
    }
}

/// Builds the shared HTTP client: explicit total + connect timeouts and no redirects (a redirected
/// `POST` is a misconfiguration and must not silently re-send the bearer token elsewhere).
/// `timeout` covers connect through the last response byte and must be non-zero.
pub fn build_http_client(timeout: Duration) -> Result<reqwest::Client, ControlPlaneConfigError> {
    if timeout.is_zero() {
        return Err(ControlPlaneConfigError::ZeroTimeout);
    }
    Ok(reqwest::Client::builder()
        .timeout(timeout)
        .connect_timeout(timeout.min(Duration::from_secs(5)))
        .redirect(reqwest::redirect::Policy::none())
        .user_agent(concat!("mm-telemetry/", env!("CARGO_PKG_VERSION")))
        .build()?)
}

fn is_transient(status: StatusCode) -> bool {
    status.is_server_error()
        || status == StatusCode::TOO_MANY_REQUESTS
        || status == StatusCode::REQUEST_TIMEOUT
}

/// `s` cut to at most `max` chars, marked with `…` when cut.
pub fn truncate_chars(s: &str, max: usize) -> String {
    match s.char_indices().nth(max) {
        Some((idx, _)) => format!("{}…", &s[..idx]),
        None => s.to_string(),
    }
}

/// Reads at most [`MAX_RESPONSE_BYTES`] of the body (stopping there), as lossy UTF-8.
async fn read_bounded_body(resp: &mut reqwest::Response) -> String {
    let mut body: Vec<u8> = Vec::new();
    loop {
        match resp.chunk().await {
            Ok(Some(chunk)) => {
                let room = MAX_RESPONSE_BYTES - body.len();
                // A chunk that exactly fills the cap is not truncation; only bytes past it are.
                if chunk.len() > room {
                    body.extend_from_slice(&chunk[..room]);
                    let mut text = String::from_utf8_lossy(&body).into_owned();
                    text.push_str("…<truncated>");
                    return text;
                }
                body.extend_from_slice(&chunk);
            }
            Ok(None) => return String::from_utf8_lossy(&body).into_owned(),
            Err(e) => return format!("<unreadable response body: {e}>"),
        }
    }
}

/// The JSON `POST` every attempt clones. Its `Authorization` value is marked sensitive, so the
/// request's `Debug` output (and any header dump built on it) shows `Sensitive`, never the token.
fn build_post_request(
    client: &reqwest::Client,
    url: &Url,
    token: &ApiToken,
    body: Vec<u8>,
) -> Result<reqwest::Request, reqwest::Error> {
    client
        .post(url.clone())
        .header(reqwest::header::AUTHORIZATION, token.bearer_header())
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(body)
        .build()
}

/// `POST`s a JSON body with bearer auth, retrying only transient failures (timeouts, connect
/// errors, `408`, `429`, `5xx`) under `policy`. Every retry is logged with the operation, attempt,
/// reason and sleep; the token is never logged. The body is shared, not copied, across attempts.
pub async fn post_json(
    client: &reqwest::Client,
    url: &Url,
    token: &ApiToken,
    body: Vec<u8>,
    policy: RetryPolicy,
    op: &'static str,
) -> Result<PostSuccess, PostError> {
    let invalid = |reason: String| PostError::InvalidRequest { op, reason };
    policy.validate().map_err(|e| invalid(e.to_string()))?;
    let request = build_post_request(client, url, token, body)
        .map_err(|e| invalid(format!("cannot build request: {e}")))?;
    let max_attempts = policy.max_attempts;
    let mut attempt: u32 = 0;
    loop {
        attempt += 1;
        let this_attempt = request
            .try_clone()
            .expect("an in-memory body is always cloneable");
        let result = client.execute(this_attempt).await;

        let reason = match result {
            Ok(mut resp) => {
                let status = resp.status();
                let text = read_bounded_body(&mut resp).await;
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
    fn rejected_urls_never_echo_credentials_query_or_fragment() {
        for (raw, secret) in [
            ("https://user:pw-secret@mm.example.workers.dev", "pw-secret"),
            (
                "https://mm.example.workers.dev/?token=qs-secret",
                "qs-secret",
            ),
            ("https://mm.example.workers.dev/#frag-secret", "frag-secret"),
            (
                "http://u:pw2-secret@mm.example.workers.dev/?k=v",
                "pw2-secret",
            ),
            ("user:raw-secret@mm.example.workers.dev", "raw-secret"),
            ("not a url ?token=sp-secret", "sp-secret"),
        ] {
            let err = ControlPlaneEndpoint::parse(raw).expect_err(raw);
            let shown = format!("{err} {err:?}");
            assert!(!shown.contains(secret), "{raw} leaked into: {shown}");
        }
        // Without secrets the URL stays visible so the operator can see what was wrong.
        let err = ControlPlaneEndpoint::parse("https://mm.example.workers.dev/api/telemetry")
            .expect_err("path");
        assert!(
            err.to_string()
                .contains("mm.example.workers.dev/api/telemetry"),
            "{err}"
        );
    }

    #[test]
    fn retry_policy_and_timeout_must_allow_a_request() {
        let p = RetryPolicy {
            max_attempts: 0,
            initial_backoff: Duration::from_millis(1),
            max_backoff: Duration::from_millis(2),
        };
        assert!(matches!(
            p.validate(),
            Err(ControlPlaneConfigError::InvalidRetry(_))
        ));
        assert!(matches!(
            build_http_client(Duration::ZERO),
            Err(ControlPlaneConfigError::ZeroTimeout)
        ));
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
        assert_eq!(
            token.bearer_header().to_str().unwrap(),
            "Bearer 0123456789abcdef0123"
        );
        assert!(!format!("{token:?}").contains("0123456789abcdef"));
    }

    #[test]
    fn the_sent_request_never_debug_prints_the_bearer_token() {
        let client = build_http_client(Duration::from_secs(5)).unwrap();
        let url = Url::parse("https://mm.example.workers.dev/api/telemetry").unwrap();
        let token = ApiToken::new("live-bearer-0123456789abcdef").unwrap();
        let request = build_post_request(&client, &url, &token, b"{}".to_vec()).unwrap();

        let auth = &request.headers()[reqwest::header::AUTHORIZATION];
        assert!(auth.is_sensitive());
        assert_eq!(auth.to_str().unwrap(), "Bearer live-bearer-0123456789abcdef");
        let shown = format!("{request:?} {:?}", request.headers());
        assert!(!shown.contains("live-bearer-0123456789abcdef"), "{shown}");
    }

    #[tokio::test]
    async fn a_response_exactly_at_the_cap_is_whole_and_one_byte_over_is_marked_truncated() {
        use wiremock::matchers::path;
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        for (route, len) in [
            ("/exact", MAX_RESPONSE_BYTES),
            ("/over", MAX_RESPONSE_BYTES + 1),
        ] {
            Mock::given(path(route))
                .respond_with(ResponseTemplate::new(200).set_body_string("a".repeat(len)))
                .mount(&server)
                .await;
        }
        let client = build_http_client(Duration::from_secs(5)).unwrap();
        let token = ApiToken::new("0123456789abcdef0123").unwrap();
        let policy = RetryPolicy {
            max_attempts: 1,
            initial_backoff: Duration::from_millis(1),
            max_backoff: Duration::from_millis(1),
        };
        let body_of = |route: &'static str| {
            let url = Url::parse(&format!("{}{route}", server.uri())).unwrap();
            let (client, token) = (&client, &token);
            async move {
                post_json(client, &url, token, b"{}".to_vec(), policy, "test")
                    .await
                    .unwrap()
                    .body
            }
        };

        let cap = "a".repeat(MAX_RESPONSE_BYTES);
        assert_eq!(body_of("/exact").await, cap);
        assert_eq!(body_of("/over").await, format!("{cap}…<truncated>"));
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
