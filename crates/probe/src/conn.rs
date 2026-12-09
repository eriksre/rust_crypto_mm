//! IP-pinned TCP (+TLS) connections with per-stage monotonic timings.
//!
//! TCP uses `mm_ingest::connect_tuned_tcp`, so connect RTT is measured with exactly the socket
//! options production ingest uses. TLS keeps the target hostname for SNI and certificate
//! verification while the socket goes to whichever IP we pin.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use mm_core::MonotonicClock;
use mm_ingest::{SocketConfig, WsError, WsTransport, connect_tuned_tcp};
use rustls::ClientConfig;
use rustls::pki_types::ServerName;
use tokio::time::timeout;
use tokio_rustls::TlsConnector;

use crate::stage::{FailureKind, Stage, StageError};
use crate::target::Target;

/// An open probe connection plus how long each stage took.
pub struct ProbeConn {
    pub stream: WsTransport,
    pub tcp_connect_ns: u64,
    pub tls_handshake_ns: Option<u64>,
}

/// Connects to `addr` and, for TLS schemes, completes the handshake for `target.host`.
pub async fn open_conn(
    target: &Target,
    addr: SocketAddr,
    socket: &SocketConfig,
    tls: &Arc<ClientConfig>,
    clock: &MonotonicClock,
) -> Result<ProbeConn, StageError> {
    let t0 = clock.now_mono_ns();
    let tcp = connect_tuned_tcp(addr, socket)
        .await
        .map_err(|e| map_tcp_error(&e, socket.connect_timeout))?;
    let t1 = clock.now_mono_ns();

    if !target.scheme.is_tls() {
        return Ok(ProbeConn {
            stream: WsTransport::Plain(tcp),
            tcp_connect_ns: t1.saturating_sub(t0),
            tls_handshake_ns: None,
        });
    }

    let server_name = ServerName::try_from(target.host.clone()).map_err(|e| {
        StageError::new(
            Stage::TlsHandshake,
            FailureKind::Tls,
            format!("invalid TLS server name '{}': {e}", target.host),
        )
    })?;
    let connector = TlsConnector::from(tls.clone());
    let tls_stream = timeout(
        socket.handshake_timeout,
        connector.connect(server_name, tcp),
    )
    .await
    .map_err(|_| StageError::timeout(Stage::TlsHandshake, socket.handshake_timeout.as_millis()))?
    .map_err(|e| {
        let mut err = StageError::from_io(Stage::TlsHandshake, &e);
        if err.kind == FailureKind::Io {
            err.kind = FailureKind::Tls;
        }
        err
    })?;
    let t2 = clock.now_mono_ns();

    Ok(ProbeConn {
        stream: WsTransport::Tls(Box::new(tls_stream)),
        tcp_connect_ns: t1.saturating_sub(t0),
        tls_handshake_ns: Some(t2.saturating_sub(t1)),
    })
}

fn map_tcp_error(err: &WsError, budget: Duration) -> StageError {
    match err {
        WsError::ConnectTimeout(_) => StageError::timeout(Stage::TcpConnect, budget.as_millis()),
        WsError::TcpConnect { addr, source } => {
            let mut e = StageError::from_io(Stage::TcpConnect, source);
            e.detail = format!("{addr}: {}", e.detail);
            e
        }
        other => StageError::new(Stage::TcpConnect, FailureKind::Io, other.to_string()),
    }
}

/// Attributes a full WebSocket connect failure (`connect_ws_at`) to the stage it happened in.
pub fn map_ws_connect_error(err: &WsError) -> StageError {
    match err {
        WsError::InvalidUrl { .. } => {
            StageError::new(Stage::WsUpgrade, FailureKind::Protocol, err.to_string())
        }
        WsError::Dns { .. } | WsError::NoAddresses { .. } => {
            StageError::new(Stage::Dns, FailureKind::NotFound, err.to_string())
        }
        WsError::TcpConnect { source, .. } => {
            let mut e = StageError::from_io(Stage::TcpConnect, source);
            e.detail = err.to_string();
            e
        }
        WsError::ConnectTimeout(d) => StageError::timeout(Stage::TcpConnect, d.as_millis()),
        WsError::Tls { source, .. } => {
            let mut e = StageError::from_io(Stage::TlsHandshake, source);
            if e.kind == FailureKind::Io {
                e.kind = FailureKind::Tls;
            }
            e.detail = err.to_string();
            e
        }
        // The same budget covers TLS and the upgrade; the detail says which timed out first.
        WsError::HandshakeTimeout(d) => StageError::timeout(Stage::WsUpgrade, d.as_millis()),
        WsError::WsHandshake { source, .. } => {
            let kind = match source.as_ref() {
                tokio_tungstenite::tungstenite::Error::Http(_) => FailureKind::HttpStatus,
                _ => FailureKind::Protocol,
            };
            StageError::new(Stage::WsUpgrade, kind, err.to_string())
        }
    }
}

/// Socket configuration for probes: production socket options with probe-specific timeouts.
pub fn probe_socket_config(stage_timeout: Duration) -> SocketConfig {
    SocketConfig {
        connect_timeout: stage_timeout,
        handshake_timeout: stage_timeout,
        ..SocketConfig::default()
    }
}
