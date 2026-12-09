//! Probe stages and attributed failures.
//!
//! Every failure carries the stage it happened in, a coarse kind for aggregation, and the
//! underlying detail, so a report can say "TLS timed out on 13.x.x.x sample 2" instead of
//! a generic "probe failed".

use std::fmt;
use std::io;

use serde::Serialize;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Stage {
    Dns,
    TcpConnect,
    TlsHandshake,
    HttpRequest,
    WsUpgrade,
    ServerTime,
    WsAppPing,
}

impl Stage {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Dns => "dns",
            Self::TcpConnect => "tcp_connect",
            Self::TlsHandshake => "tls_handshake",
            Self::HttpRequest => "http_request",
            Self::WsUpgrade => "ws_upgrade",
            Self::ServerTime => "server_time",
            Self::WsAppPing => "ws_app_ping",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureKind {
    Timeout,
    Refused,
    Reset,
    Unreachable,
    NotFound,
    Tls,
    Protocol,
    HttpStatus,
    Io,
}

/// One attributed probe failure.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct StageError {
    pub stage: Stage,
    pub kind: FailureKind,
    pub detail: String,
}

impl StageError {
    pub fn new(stage: Stage, kind: FailureKind, detail: impl Into<String>) -> Self {
        Self {
            stage,
            kind,
            detail: detail.into(),
        }
    }

    pub fn timeout(stage: Stage, budget_ms: u128) -> Self {
        Self::new(
            stage,
            FailureKind::Timeout,
            format!("timed out after {budget_ms} ms"),
        )
    }

    pub fn from_io(stage: Stage, err: &io::Error) -> Self {
        let kind = match err.kind() {
            io::ErrorKind::ConnectionRefused => FailureKind::Refused,
            io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::BrokenPipe
            | io::ErrorKind::UnexpectedEof => FailureKind::Reset,
            io::ErrorKind::TimedOut => FailureKind::Timeout,
            io::ErrorKind::HostUnreachable | io::ErrorKind::NetworkUnreachable => {
                FailureKind::Unreachable
            }
            _ => FailureKind::Io,
        };
        Self::new(stage, kind, err.to_string())
    }
}

impl fmt::Display for StageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}: {:?}: {}",
            self.stage.as_str(),
            self.kind,
            self.detail
        )
    }
}

/// A failure tied to the sample index it happened on (`None` for one-shot stages).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SampleFailure {
    pub sample: Option<u32>,
    #[serde(flatten)]
    pub error: StageError,
}

/// Truncates untrusted response text for logs and reports.
pub fn snippet(bytes: &[u8], max: usize) -> String {
    let cut = &bytes[..bytes.len().min(max)];
    let mut s = String::from_utf8_lossy(cut).replace(['\r', '\n'], " ");
    if bytes.len() > max {
        s.push('…');
    }
    s
}
