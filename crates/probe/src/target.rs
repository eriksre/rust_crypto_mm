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
        let url = Url::parse(&with_scheme).map_err(|e| TargetError::Invalid {
            raw: raw.to_string(),
            reason: e.to_string(),
        })?;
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
    fn rejects_unsupported_scheme() {
        assert!(Target::parse("ftp://example.com").is_err());
    }
}
