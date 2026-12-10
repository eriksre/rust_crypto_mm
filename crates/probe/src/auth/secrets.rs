//! Credentials for the auth probe, read only from the environment, and the redactor that keeps
//! them out of every error, log line, and report.

use std::fmt;

use super::{AuthError, AuthErrorKind};

/// Replaces every occurrence of a registered secret with `[REDACTED]`.
///
/// Sessions run every byte they read from a venue through [`Redactor::scrub`] before handing it
/// to a parser, so a venue that echoes a key (in a body or a header) cannot leak it further.
#[derive(Clone, Default)]
pub struct Redactor {
    secrets: Vec<String>,
}

impl fmt::Debug for Redactor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Redactor")
            .field("secrets", &self.secrets.len())
            .finish()
    }
}

/// Registered values shorter than this are not scrubbed (they would mangle ordinary text).
const MIN_SECRET_LEN: usize = 8;

impl Redactor {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers `secret` (and its `0x`-less form) for scrubbing.
    pub fn register(&mut self, secret: &str) {
        let s = secret.trim();
        for v in [s, s.strip_prefix("0x").unwrap_or(s)] {
            if v.len() >= MIN_SECRET_LEN && !self.secrets.iter().any(|x| x == v) {
                self.secrets.push(v.to_string());
            }
        }
        // Longest first, so a secret that contains another is replaced whole.
        self.secrets.sort_by_key(|s| std::cmp::Reverse(s.len()));
    }

    pub fn scrub(&self, text: &str) -> String {
        let mut out = text.to_string();
        for s in &self.secrets {
            if out.contains(s.as_str()) {
                out = out.replace(s.as_str(), "[REDACTED]");
            }
        }
        out
    }

    pub fn scrub_bytes(&self, bytes: &[u8]) -> String {
        self.scrub(&String::from_utf8_lossy(bytes))
    }
}

/// API key + secret pair (HMAC venues). `Debug` never prints either.
#[derive(Clone)]
pub struct ApiKeyPair {
    pub key: String,
    pub secret: String,
}

impl fmt::Debug for ApiKeyPair {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ApiKeyPair { key: [REDACTED], secret: [REDACTED] }")
    }
}

impl ApiKeyPair {
    /// Reads `key_var` and `secret_var`. Errors name the variable, never its value.
    pub fn from_env(key_var: &str, secret_var: &str) -> Result<Self, AuthError> {
        Ok(Self {
            key: required_env(key_var)?,
            secret: required_env(secret_var)?,
        })
    }

    pub fn redactor(&self) -> Redactor {
        let mut r = Redactor::new();
        r.register(&self.key);
        r.register(&self.secret);
        r
    }
}

pub fn required_env(var: &str) -> Result<String, AuthError> {
    match std::env::var(var) {
        Ok(v) if !v.trim().is_empty() => Ok(v.trim().to_string()),
        _ => Err(AuthError::new(
            "credentials",
            AuthErrorKind::Config,
            format!("environment variable {var} is missing or empty"),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scrubs_every_occurrence_and_the_bare_hex_form() {
        let mut r = Redactor::new();
        r.register("0xdeadbeefcafebabe");
        r.register("short");
        let out = r.scrub("k=0xdeadbeefcafebabe raw=deadbeefcafebabe short");
        assert_eq!(out, "k=[REDACTED] raw=[REDACTED] short");
    }

    #[test]
    fn debug_never_prints_credentials() {
        let k = ApiKeyPair {
            key: "AKIAEXAMPLEKEY123".into(),
            secret: "SECRETSECRETSECRET".into(),
        };
        let d = format!("{k:?}");
        assert!(!d.contains("AKIA") && !d.contains("SECRET"), "{d}");
    }
}
