use mm_defi_core::ChainId;
use thiserror::Error;
use url::Url;

/// Well-known non-secret RPC path endpoints preserved verbatim by [`redact_url`].
const SAFE_STATIC_PATHS: &[&str] = &["", "/", "/evm", "/info", "/ws", "/rpc", "/exchange"];

/// Strips basic auth credentials, query parameters, fragments, and potentially secret path
/// segments (such as Alchemy `/v2/<API_KEY>` or Infura `/v3/<PROJECT_ID>`) from an RPC URL.
///
/// Well-known public static paths (`/evm`, `/info`, `/ws`, `/rpc`, `/exchange`) are preserved.
pub fn redact_url(raw_url: &str) -> String {
    let trimmed = raw_url.trim();
    match Url::parse(trimmed) {
        Ok(mut parsed) => {
            let _ = parsed.set_username("");
            let _ = parsed.set_password(None);
            parsed.set_query(None);
            parsed.set_fragment(None);

            let normalized_path = parsed.path().trim_end_matches('/').to_string();
            if SAFE_STATIC_PATHS.contains(&normalized_path.as_str()) {
                if normalized_path.is_empty() {
                    parsed.set_path("");
                } else {
                    parsed.set_path(&normalized_path);
                }
            } else {
                parsed.set_path("/[REDACTED]");
            }
            parsed.to_string()
        }
        Err(_) => {
            // Best-effort fallback for malformed URLs: strip credentials, query, and path.
            let without_query = trimmed.split(['?', '#']).next().unwrap_or("");
            if let Some((scheme, rest)) = without_query.split_once("://") {
                let without_auth = rest.rsplit('@').next().unwrap_or(rest);
                let host = without_auth.split('/').next().unwrap_or("");
                format!("{scheme}://{host}/[REDACTED]")
            } else {
                "[REDACTED_URL]".to_string()
            }
        }
    }
}

/// Scrubs any raw `provider_url` (and embedded `http(s)/ws(s)://...` substrings) from error text
/// so API keys never leak into logs or `RpcError` Display/Debug output.
pub fn scrub_url_secrets(text: &str, provider_url: &str) -> String {
    let redacted_provider = redact_url(provider_url);
    let mut out = if !provider_url.is_empty() {
        text.replace(provider_url, &redacted_provider)
    } else {
        text.to_string()
    };

    // Also scrub any remaining URL tokens that may differ slightly (e.g. trailing slash/port).
    let mut result = String::with_capacity(out.len());
    let mut rest = out.as_str();
    while let Some(pos) = find_url_scheme(rest) {
        result.push_str(&rest[..pos]);
        let after = &rest[pos..];
        let end = after
            .find(|c: char| c.is_whitespace() || matches!(c, '"' | '\'' | ')' | ']' | ',' | ';'))
            .unwrap_or(after.len());
        let candidate = &after[..end];
        result.push_str(&redact_url(candidate));
        rest = &after[end..];
    }
    result.push_str(rest);
    out = result;
    out
}

fn find_url_scheme(s: &str) -> Option<usize> {
    ["https://", "http://", "wss://", "ws://"]
        .into_iter()
        .filter_map(|scheme| s.find(scheme))
        .min()
}

/// Formats a [`reqwest::Error`] strictly via `.without_url()` so embedded RPC API keys NEVER leak.
pub fn format_reqwest_error(err: reqwest::Error) -> String {
    err.without_url().to_string()
}

#[derive(Debug, Error)]
pub enum RpcError {
    #[error("no healthy HTTP RPC providers configured or available for chain {0}")]
    NoHealthyProviders(ChainId),
    #[error("MEV-protected RPC required for chain {0} but none is configured")]
    MevProtectUnavailable(ChainId),
    #[error("all RPC providers quarantined (earliest retry in {retry_after_ms}ms)")]
    AllProvidersQuarantined { retry_after_ms: u64 },
    #[error("HTTP error from provider '{provider}': {reason}")]
    Http { provider: String, reason: String },
    #[error("provider '{provider}' rate-limited (HTTP 429 / JSON-RPC -32005)")]
    RateLimited { provider: String },
    #[error("transaction already known by provider '{provider}': {message}")]
    AlreadyKnown { provider: String, message: String },
    #[error("nonce too low on provider '{provider}': {message}")]
    NonceTooLow { provider: String, message: String },
    #[error("JSON-RPC error from provider '{provider}' (code={code}): {message}")]
    JsonRpc {
        provider: String,
        code: i64,
        message: String,
    },
    #[error("RPC request to '{provider}' timed out after {timeout_ms}ms")]
    Timeout { provider: String, timeout_ms: u64 },
    #[error("failed to decode RPC response from '{provider}': {reason}")]
    Decode { provider: String, reason: String },
    #[error("WebSocket error on '{provider}': {reason}")]
    WebSocket { provider: String, reason: String },
    #[error("all broadcast providers failed on chain {chain}: {details}")]
    AllBroadcastsFailed { chain: ChainId, details: String },
    #[error("invalid configuration: {0}")]
    InvalidConfig(String),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redact_url_strips_api_keys_queries_and_basic_auth_while_keeping_static_paths() {
        assert_eq!(
            redact_url("https://eth-mainnet.g.alchemy.com/v2/SUPER_SECRET_KEY_12345"),
            "https://eth-mainnet.g.alchemy.com/[REDACTED]"
        );
        assert_eq!(
            redact_url("https://mainnet.infura.io/v3/deadbeefcafebabe9876543210"),
            "https://mainnet.infura.io/[REDACTED]"
        );
        assert_eq!(
            redact_url("https://user:s3cr3t@rpc.example.com/evm?apikey=my_secret_token#frag"),
            "https://rpc.example.com/evm"
        );
        assert_eq!(
            redact_url("https://rpc.hyperliquid.xyz/evm"),
            "https://rpc.hyperliquid.xyz/evm"
        );
        assert_eq!(
            redact_url("https://api.hyperliquid.xyz/info"),
            "https://api.hyperliquid.xyz/info"
        );
        assert_eq!(
            redact_url("wss://api.hyperliquid.xyz/ws"),
            "wss://api.hyperliquid.xyz/ws"
        );
        assert_eq!(
            redact_url("https://rpc.monad.xyz/rpc"),
            "https://rpc.monad.xyz/rpc"
        );
    }

    #[test]
    fn scrub_url_secrets_removes_embedded_keys_from_transport_errors() {
        let secret = "ALCH_SECRET_TOKEN_999888777";
        let url = format!("wss://eth-mainnet.g.alchemy.com/v2/{secret}?token=XYZ");
        let raw_err = format!("failed to connect to {url}: connection refused");
        let scrubbed = scrub_url_secrets(&raw_err, &url);
        assert!(!scrubbed.contains(secret));
        assert!(!scrubbed.contains("XYZ"));
        assert!(scrubbed.contains("wss://eth-mainnet.g.alchemy.com/[REDACTED]"));
    }
}
