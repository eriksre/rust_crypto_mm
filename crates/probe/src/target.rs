//! Parsed probe targets (`https://`, `wss://`, `http://`, `ws://`, or a bare `host[:port][/path]`).

use std::fmt;

use serde::Serialize;
use thiserror::Error;
use url::Url;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Scheme {
    Http,
    Https,
    Ws,
    Wss,
}

impl Scheme {
    pub const fn is_tls(self) -> bool {
        matches!(self, Self::Https | Self::Wss)
    }

    pub const fn is_ws(self) -> bool {
        matches!(self, Self::Ws | Self::Wss)
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Http => "http",
            Self::Https => "https",
            Self::Ws => "ws",
            Self::Wss => "wss",
        }
    }
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum TargetError {
    #[error("invalid endpoint '{raw}': {reason}")]
    Invalid { raw: String, reason: String },
}

/// One endpoint to probe. `host` is what goes into SNI and the `Host` header even when the
/// connection is pinned to a specific IP.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize)]
pub struct Target {
    pub url: String,
    pub scheme: Scheme,
    pub host: String,
    pub port: u16,
    pub path_and_query: String,
}

impl Target {
    /// Parses a full URL or a bare `host[:port][/path]` (treated as `https`).
    pub fn parse(raw: &str) -> Result<Self, TargetError> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(TargetError::Invalid {
                raw: raw.to_string(),
                reason: "empty".to_string(),
            });
        }
        let with_scheme = if trimmed.contains("://") {
            trimmed.to_string()
        } else {
            format!("https://{trimmed}")
        };
        let mut url = Url::parse(&with_scheme).map_err(|e| TargetError::Invalid {
            raw: raw.to_string(),
            reason: e.to_string(),
        })?;
        if !url.username().is_empty() || url.password().is_some() {
            // Never echo the credentials back into errors, logs, or reports.
            let _ = url.set_username("");
            let _ = url.set_password(None);
            return Err(TargetError::Invalid {
                raw: url.to_string(),
                reason: "credentials in URLs are not supported".to_string(),
            });
        }
        let scheme = match url.scheme() {
            "http" => Scheme::Http,
            "https" => Scheme::Https,
            "ws" => Scheme::Ws,
            "wss" => Scheme::Wss,
            other => {
                return Err(TargetError::Invalid {
                    raw: raw.to_string(),
                    reason: format!("unsupported scheme '{other}' (use http, https, ws, wss)"),
                });
            }
        };
        let host = url
            .host_str()
            .ok_or_else(|| TargetError::Invalid {
                raw: raw.to_string(),
                reason: "missing host".to_string(),
            })?
            .trim_start_matches('[')
            .trim_end_matches(']')
            .to_string();
        let port = url
            .port_or_known_default()
            .ok_or_else(|| TargetError::Invalid {
                raw: raw.to_string(),
                reason: "missing port".to_string(),
            })?;
        let mut path_and_query = url.path().to_string();
        if let Some(q) = url.query() {
            path_and_query.push('?');
            path_and_query.push_str(q);
        }
        Ok(Self {
            url: url.to_string(),
            scheme,
            host,
            port,
            path_and_query,
        })
    }

    /// `Host` header value (port omitted when it is the scheme default).
    pub fn host_header(&self) -> String {
        let default_port = if self.scheme.is_tls() { 443 } else { 80 };
        let host = if self.host.contains(':') {
            format!("[{}]", self.host)
        } else {
            self.host.clone()
        };
        if self.port == default_port {
            host
        } else {
            format!("{host}:{}", self.port)
        }
    }
}

/// Masks URL credentials and query values in one command-line argument (`URL`, `--flag=URL`,
/// `venue=URL`) so a stored command line cannot leak a key passed inside a URL. Arguments
/// without `://` are returned unchanged.
pub fn redact_url_arg(arg: &str) -> String {
    let Some(sep) = arg.find("://") else {
        return arg.to_string();
    };
    // The scheme starts after the last non-scheme char, which may be multi-byte UTF-8.
    let start = arg[..sep]
        .char_indices()
        .rfind(|&(_, c)| !(c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.')))
        .map_or(0, |(i, c)| i + c.len_utf8());
    let (prefix, raw) = arg.split_at(start);
    let Ok(mut url) = Url::parse(raw) else {
        return format!("{prefix}<unparseable URL redacted>");
    };
    if !url.username().is_empty() || url.password().is_some() {
        let _ = url.set_username("***");
        let _ = url.set_password(None);
    }
    let keys: Vec<String> = url.query_pairs().map(|(k, _)| k.into_owned()).collect();
    if !keys.is_empty() {
        let mut q = url.query_pairs_mut();
        q.clear();
        for k in &keys {
            q.append_pair(k, "***");
        }
    }
    format!("{prefix}{url}")
}

impl fmt::Display for Target {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.url)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bare_host_defaults_to_https_root() {
        let t = Target::parse("fapi-mm.binance.com").unwrap();
        assert_eq!(t.scheme, Scheme::Https);
        assert_eq!(t.port, 443);
        assert_eq!(t.path_and_query, "/");
        assert_eq!(t.host_header(), "fapi-mm.binance.com");
    }

    #[test]
    fn ws_url_keeps_port_path_and_query() {
        let t = Target::parse("wss://stream.binance.com:9443/stream?streams=btcusdt@bookTicker")
            .unwrap();
        assert_eq!(t.scheme, Scheme::Wss);
        assert_eq!(t.port, 9443);
        assert_eq!(t.path_and_query, "/stream?streams=btcusdt@bookTicker");
        assert_eq!(t.host_header(), "stream.binance.com:9443");
    }

    #[test]
    fn rejects_embedded_credentials_without_echoing_them() {
        let err = Target::parse("https://user:hunter2@api.example.com/x").unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("credentials"), "{msg}");
        assert!(!msg.contains("hunter2") && !msg.contains("user"), "{msg}");
    }

    #[test]
    fn stored_command_lines_mask_url_credentials_and_query_values() {
        let r = redact_url_arg("wss://user:hunter2@h.example/ws?listenKey=abc123&x=1");
        assert!(!r.contains("hunter2") && !r.contains("abc123"), "{r}");
        assert!(
            r.contains("h.example/ws") && r.contains("listenKey=***"),
            "{r}"
        );
        let r = redact_url_arg("--base-url=gate-futures=https://u:p@api.example/");
        assert!(
            r.starts_with("--base-url=gate-futures=https://***@api.example"),
            "{r}"
        );
        assert!(!r.contains("u:p"), "{r}");
        assert_eq!(redact_url_arg("--venue"), "--venue");
        assert_eq!(
            redact_url_arg("wss://[::1:/x"),
            "<unparseable URL redacted>"
        );
    }

    #[test]
    fn a_multi_byte_char_before_the_scheme_is_kept_and_the_url_still_redacted() {
        assert_eq!(
            redact_url_arg("éhttps://example.com"),
            "éhttps://example.com/"
        );
        assert_eq!(
            redact_url_arg("--базовый=wss://u:p@h.example/ws?key=s3cret"),
            "--базовый=wss://***@h.example/ws?key=***"
        );
    }

    #[test]
    fn rejects_unsupported_scheme() {
        assert!(Target::parse("ftp://example.com").is_err());
    }
}
