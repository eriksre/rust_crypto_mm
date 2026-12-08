use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mm_core::GatewayError;
use rustls::pki_types::ServerName;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_rustls::client::TlsStream;
use tokio_tungstenite::{WebSocketStream, client_async};
use url::Url;

pub(crate) enum ExecStream {
    Plain(TcpStream),
    Tls(Box<TlsStream<TcpStream>>),
}

impl AsyncRead for ExecStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_read(cx, buf),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for ExecStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_write(cx, buf),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_flush(cx),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_shutdown(cx),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_shutdown(cx),
        }
    }
}

pub(crate) type ExecWsStream = WebSocketStream<ExecStream>;

/// Connects a WebSocket stream (`ws://` or `wss://`) with explicit timeout and `rustls` +
/// `webpki-roots` TLS verification (no OpenSSL dependency).
pub(crate) async fn connect_ws_with_timeout(
    ws_url: &str,
    timeout: Duration,
) -> Result<ExecWsStream, GatewayError> {
    let parsed = Url::parse(ws_url)
        .map_err(|e| GatewayError::InvalidRequest(format!("invalid WebSocket URL '{ws_url}': {e}")))?;
    let host = parsed
        .host_str()
        .ok_or_else(|| GatewayError::InvalidRequest(format!("WebSocket URL missing host: '{ws_url}'")))?
        .to_string();
    let is_tls = match parsed.scheme() {
        "wss" => true,
        "ws" => false,
        other => {
            return Err(GatewayError::InvalidRequest(format!(
                "unsupported WebSocket scheme '{other}'"
            )));
        }
    };
    let port = parsed
        .port_or_known_default()
        .ok_or_else(|| GatewayError::InvalidRequest(format!("missing port for '{ws_url}'")))?;

    tokio::time::timeout(timeout, async move {
        let tcp = TcpStream::connect((host.as_str(), port))
            .await
            .map_err(|e| GatewayError::Connection(format!("TCP connect {host}:{port} failed: {e}")))?;
        let _ = tcp.set_nodelay(true);

        let stream = if is_tls {
            let mut roots = rustls::RootCertStore::empty();
            roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
            let tls_cfg = rustls::ClientConfig::builder()
                .with_root_certificates(roots)
                .with_no_client_auth();
            let connector = TlsConnector::from(Arc::new(tls_cfg));
            let server_name = ServerName::try_from(host.clone()).map_err(|e| {
                GatewayError::InvalidRequest(format!("invalid TLS server name '{host}': {e}"))
            })?;
            let tls = connector
                .connect(server_name, tcp)
                .await
                .map_err(|e| GatewayError::Connection(format!("TLS handshake failed: {e}")))?;
            ExecStream::Tls(Box::new(tls))
        } else {
            ExecStream::Plain(tcp)
        };

        let (ws, _resp) = client_async(ws_url, stream)
            .await
            .map_err(|e| GatewayError::Connection(format!("WebSocket handshake failed: {e}")))?;
        Ok(ws)
    })
    .await
    .map_err(|_| GatewayError::Timeout(format!("WebSocket connect timed out after {timeout:?}")))?
}

/// Computes bounded exponential backoff with deterministic/time-seeded jitter (`[0.75x, 1.25x]`)
/// for idempotent retries.
pub(crate) fn jittered_backoff(base: Duration, attempt: u32, max_delay: Duration) -> Duration {
    let shift = attempt.min(6);
    let raw_ms = base
        .as_millis()
        .saturating_mul(1u128 << shift)
        .min(max_delay.as_millis());
    let jitter_seed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0u64, |d| d.subsec_nanos() as u64)
        .wrapping_mul(6_364_136_223_846_793_005)
        .wrapping_add(attempt as u64);
    // Factor in [750, 1250] permille (+/- 25% jitter).
    let permille = 750 + (jitter_seed % 501) as u128;
    let jittered_ms = (raw_ms.saturating_mul(permille) / 1000)
        .max(1)
        .min(max_delay.as_millis());
    Duration::from_millis(jittered_ms as u64)
}

/// Returns current UTC Unix timestamp in seconds.
pub(crate) fn unix_timestamp_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// Returns current UTC Unix timestamp in nanoseconds.
pub(crate) fn unix_timestamp_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos().min(i64::MAX as u128) as i64)
}
