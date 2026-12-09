use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use socket2::{Domain, Protocol, Socket, TcpKeepalive, Type};
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpStream, lookup_host};
use tokio::time::{Instant, timeout, timeout_at};
use tokio_rustls::TlsConnector;
use tokio_rustls::client::TlsStream;
use tokio_rustls::rustls::pki_types::ServerName;
use tokio_rustls::rustls::{ClientConfig, RootCertStore};
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::{WebSocketStream, client_async_with_config};
#[cfg(target_os = "linux")]
use tracing::warn;
use url::Url;

/// Low-latency TCP/TLS/WS socket configuration.
#[derive(Debug, Clone)]
pub struct SocketConfig {
    pub tcp_nodelay: bool,
    pub recv_buf_bytes: Option<usize>,
    pub send_buf_bytes: Option<usize>,
    /// Linux-only `SO_BUSY_POLL` duration in microseconds (`None` to disable).
    pub busy_poll_us: Option<u32>,
    pub connect_timeout: Duration,
    pub handshake_timeout: Duration,
    pub max_frame_size: usize,
}

impl Default for SocketConfig {
    fn default() -> Self {
        Self {
            tcp_nodelay: true,
            recv_buf_bytes: Some(1024 * 1024),
            send_buf_bytes: Some(256 * 1024),
            busy_poll_us: Some(50),
            connect_timeout: Duration::from_secs(5),
            handshake_timeout: Duration::from_secs(5),
            max_frame_size: 8 * 1024 * 1024,
        }
    }
}

#[derive(Debug, Error)]
pub enum WsError {
    #[error("invalid websocket URL '{url}': {reason}")]
    InvalidUrl { url: String, reason: String },
    #[error("DNS resolution failed for {host}:{port}: {source}")]
    Dns {
        host: String,
        port: u16,
        #[source]
        source: std::io::Error,
    },
    #[error("no socket addresses resolved for {host}:{port}")]
    NoAddresses { host: String, port: u16 },
    #[error("TCP connect to {addr} failed: {source}")]
    TcpConnect {
        addr: SocketAddr,
        #[source]
        source: std::io::Error,
    },
    #[error("TCP connect timed out after {0:?}")]
    ConnectTimeout(Duration),
    #[error("TLS handshake failed for {host}: {source}")]
    Tls {
        host: String,
        #[source]
        source: std::io::Error,
    },
    #[error("TLS/WS handshake timed out after {0:?}")]
    HandshakeTimeout(Duration),
    #[error("WebSocket handshake failed for {url}: {source}")]
    WsHandshake {
        url: String,
        #[source]
        source: Box<tokio_tungstenite::tungstenite::Error>,
    },
}

/// Transport stream supporting both `ws://` and `wss://` over a `socket2`-tuned `TcpStream`.
pub enum WsTransport {
    Plain(TcpStream),
    Tls(Box<TlsStream<TcpStream>>),
}

impl AsyncRead for WsTransport {
    #[inline]
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_read(cx, buf),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for WsTransport {
    #[inline]
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_write(cx, buf),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_write(cx, buf),
        }
    }

    #[inline]
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_flush(cx),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_flush(cx),
        }
    }

    #[inline]
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_shutdown(cx),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_shutdown(cx),
        }
    }
}

impl WsTransport {
    /// Remote address of the underlying TCP connection.
    pub fn peer_addr(&self) -> std::io::Result<SocketAddr> {
        match self {
            Self::Plain(s) => s.peer_addr(),
            Self::Tls(s) => s.get_ref().0.peer_addr(),
        }
    }
}

pub type WsStream = WebSocketStream<WsTransport>;

/// Total time [`connect_ws`] spends on TCP connects across all resolved addresses, in units of
/// `connect_timeout`. Refused addresses fail fast; blackholed ones each cost up to a full
/// `connect_timeout`, so without a total cap a long DNS answer multiplies the wait.
const CONNECT_BUDGET_TIMEOUTS: u32 = 2;

/// Builds a shared `rustls` client configuration using `webpki-roots` and the `ring` crypto provider.
/// Zero OpenSSL dependency; identical builds on macOS arm64 and AWS Linux x86_64/Graviton.
pub fn default_tls_config() -> Arc<ClientConfig> {
    // Use `ring` to avoid requiring CMake/bindgen (aws-lc-sys) on minimal Linux/macOS hosts.
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    let mut roots = RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let cfg = ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    Arc::new(cfg)
}

/// Opens a low-latency TCP socket via `socket2`, applies `TCP_NODELAY`, socket buffers,
/// TCP keepalive, and Linux `SO_BUSY_POLL`, then completes TLS + WebSocket handshake.
///
/// Why `socket2` + `tokio-rustls` + `tokio-tungstenite`:
/// - Guarantees `TCP_NODELAY` and `SO_BUSY_POLL` are applied before TLS/WS handshake.
/// - Cleanly supports text, binary, gzip-compressed binary frames, and RFC6455 Ping/Pong.
/// - `conn_index` selects among resolved DNS IPs round-robin so multi-connection racers
///   naturally spread across distinct exchange edge IPs when available.
/// - IPv4 addresses are tried first, then IPv6 as a fallback, all within
///   `CONNECT_BUDGET_TIMEOUTS * connect_timeout`.
pub async fn connect_ws(
    url_str: &str,
    cfg: &SocketConfig,
    tls_config: Arc<ClientConfig>,
    conn_index: usize,
) -> Result<WsStream, WsError> {
    let target = parse_ws_url(url_str)?;
    let host = target.host.clone();
    let port = target.port;

    let addrs: Vec<SocketAddr> = timeout(cfg.connect_timeout, lookup_host((host.as_str(), port)))
        .await
        .map_err(|_| WsError::ConnectTimeout(cfg.connect_timeout))?
        .map_err(|source| WsError::Dns {
            host: host.clone(),
            port,
            source,
        })?
        .collect();

    if addrs.is_empty() {
        return Err(WsError::NoAddresses { host, port });
    }

    let budget = cfg.connect_timeout.saturating_mul(CONNECT_BUDGET_TIMEOUTS);
    let deadline = Instant::now() + budget;
    let mut last_err: Option<WsError> = None;
    let mut connected_tcp: Option<TcpStream> = None;
    for addr in connect_order(&addrs, conn_index) {
        match timeout_at(deadline, connect_tuned_tcp(addr, cfg)).await {
            Ok(Ok(stream)) => {
                connected_tcp = Some(stream);
                break;
            }
            Ok(Err(err)) => last_err = Some(err),
            Err(_) => {
                last_err = Some(WsError::ConnectTimeout(budget));
                break;
            }
        }
    }

    let tcp = match connected_tcp {
        Some(s) => s,
        None => return Err(last_err.expect("addrs is non-empty, so at least one connect ran")),
    };

    finish_ws_handshake(url_str, &target, tcp, cfg, tls_config).await
}

/// Connects a WebSocket to one explicit socket address (IP pinning) while keeping the URL host
/// for TLS SNI, certificate verification, and the HTTP `Host` header.
///
/// Used to race distinct edge IPs behind the same hostname (round-robin DNS frequently hides a
/// same-AZ IP next to a cross-AZ one) with byte-identical requests.
pub async fn connect_ws_at(
    url_str: &str,
    addr: SocketAddr,
    cfg: &SocketConfig,
    tls_config: Arc<ClientConfig>,
) -> Result<WsStream, WsError> {
    let target = parse_ws_url(url_str)?;
    let tcp = connect_tuned_tcp(addr, cfg).await?;
    finish_ws_handshake(url_str, &target, tcp, cfg, tls_config).await
}

/// IPv4 first (lower jitter on most AWS VPCs), then IPv6 as a fallback; each family rotated by
/// `conn_index` so N connections hit distinct edge IPs when the exchange advertises several.
fn connect_order(addrs: &[SocketAddr], conn_index: usize) -> Vec<SocketAddr> {
    let rotated = |mut family: Vec<SocketAddr>| {
        if !family.is_empty() {
            let rot = conn_index % family.len();
            family.rotate_left(rot);
        }
        family
    };
    let mut out = rotated(addrs.iter().copied().filter(SocketAddr::is_ipv4).collect());
    out.extend(rotated(
        addrs.iter().copied().filter(SocketAddr::is_ipv6).collect(),
    ));
    out
}

struct WsTarget {
    is_tls: bool,
    host: String,
    port: u16,
}

fn parse_ws_url(url_str: &str) -> Result<WsTarget, WsError> {
    let url = Url::parse(url_str).map_err(|e| WsError::InvalidUrl {
        url: url_str.to_string(),
        reason: e.to_string(),
    })?;

    let is_tls = match url.scheme() {
        "wss" => true,
        "ws" => false,
        other => {
            return Err(WsError::InvalidUrl {
                url: url_str.to_string(),
                reason: format!("unsupported scheme '{other}'"),
            });
        }
    };

    // `host_str` keeps IPv6 literals bracketed (`[::1]`); DNS lookup and SNI need the bare address.
    let host = url.host_str().ok_or_else(|| WsError::InvalidUrl {
        url: url_str.to_string(),
        reason: "missing host".to_string(),
    })?;
    let host = host
        .strip_prefix('[')
        .and_then(|h| h.strip_suffix(']'))
        .unwrap_or(host)
        .to_string();
    let port = url
        .port_or_known_default()
        .ok_or_else(|| WsError::InvalidUrl {
            url: url_str.to_string(),
            reason: "missing port".to_string(),
        })?;
    Ok(WsTarget { is_tls, host, port })
}

async fn finish_ws_handshake(
    url_str: &str,
    target: &WsTarget,
    tcp: TcpStream,
    cfg: &SocketConfig,
    tls_config: Arc<ClientConfig>,
) -> Result<WsStream, WsError> {
    let host = &target.host;
    let transport = if target.is_tls {
        let server_name = ServerName::try_from(host.clone()).map_err(|e| WsError::InvalidUrl {
            url: url_str.to_string(),
            reason: format!("invalid TLS server name '{host}': {e}"),
        })?;
        let connector = TlsConnector::from(tls_config);
        let tls = timeout(cfg.handshake_timeout, connector.connect(server_name, tcp))
            .await
            .map_err(|_| WsError::HandshakeTimeout(cfg.handshake_timeout))?
            .map_err(|source| WsError::Tls {
                host: host.clone(),
                source,
            })?;
        WsTransport::Tls(Box::new(tls))
    } else {
        WsTransport::Plain(tcp)
    };

    let mut ws_cfg = WebSocketConfig::default();
    ws_cfg.max_frame_size = Some(cfg.max_frame_size);
    ws_cfg.max_message_size = Some(cfg.max_frame_size);

    let (ws_stream, _resp) = timeout(
        cfg.handshake_timeout,
        client_async_with_config(url_str, transport, Some(ws_cfg)),
    )
    .await
    .map_err(|_| WsError::HandshakeTimeout(cfg.handshake_timeout))?
    .map_err(|e| WsError::WsHandshake {
        url: url_str.to_string(),
        source: Box::new(e),
    })?;

    Ok(ws_stream)
}

/// Opens one `socket2`-tuned TCP connection (`TCP_NODELAY`, buffers, keepalive, Linux
/// `SO_BUSY_POLL`) to `addr`, bounded by `cfg.connect_timeout`.
///
/// Public so endpoint probes measure connect RTT with exactly the socket options production
/// ingest uses.
pub async fn connect_tuned_tcp(addr: SocketAddr, cfg: &SocketConfig) -> Result<TcpStream, WsError> {
    let domain = match addr {
        SocketAddr::V4(_) => Domain::IPV4,
        SocketAddr::V6(_) => Domain::IPV6,
    };

    let socket = Socket::new(domain, Type::STREAM, Some(Protocol::TCP))
        .map_err(|source| WsError::TcpConnect { addr, source })?;
    socket
        .set_nonblocking(true)
        .map_err(|source| WsError::TcpConnect { addr, source })?;
    socket
        .set_nodelay(cfg.tcp_nodelay)
        .map_err(|source| WsError::TcpConnect { addr, source })?;

    if let Some(rcv) = cfg.recv_buf_bytes {
        let _ = socket.set_recv_buffer_size(rcv);
    }
    if let Some(snd) = cfg.send_buf_bytes {
        let _ = socket.set_send_buffer_size(snd);
    }

    let keepalive = TcpKeepalive::new()
        .with_time(Duration::from_secs(15))
        .with_interval(Duration::from_secs(5));
    let _ = socket.set_tcp_keepalive(&keepalive);

    #[cfg(target_os = "linux")]
    if let Some(busy_poll_us) = cfg.busy_poll_us {
        apply_linux_busy_poll(&socket, busy_poll_us, addr);
    }

    let sock_addr: socket2::SockAddr = addr.into();
    match socket.connect(&sock_addr) {
        Ok(()) => {}
        Err(err) if is_in_progress(&err) => {}
        Err(source) => return Err(WsError::TcpConnect { addr, source }),
    }

    let std_stream: std::net::TcpStream = socket.into();
    let tokio_stream =
        TcpStream::from_std(std_stream).map_err(|source| WsError::TcpConnect { addr, source })?;

    timeout(cfg.connect_timeout, tokio_stream.writable())
        .await
        .map_err(|_| WsError::ConnectTimeout(cfg.connect_timeout))?
        .map_err(|source| WsError::TcpConnect { addr, source })?;

    if let Some(err) = tokio_stream
        .take_error()
        .map_err(|source| WsError::TcpConnect { addr, source })?
    {
        return Err(WsError::TcpConnect { addr, source: err });
    }

    Ok(tokio_stream)
}

#[inline]
fn is_in_progress(err: &std::io::Error) -> bool {
    err.kind() == std::io::ErrorKind::WouldBlock || err.raw_os_error() == Some(libc::EINPROGRESS)
}

#[cfg(target_os = "linux")]
fn apply_linux_busy_poll(socket: &Socket, busy_poll_us: u32, addr: SocketAddr) {
    use std::os::fd::AsRawFd;
    let val: libc::c_int = busy_poll_us as libc::c_int;
    let ret = unsafe {
        libc::setsockopt(
            socket.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_BUSY_POLL,
            (&val as *const libc::c_int).cast(),
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        )
    };
    if ret != 0 {
        let err = std::io::Error::last_os_error();
        warn!(
            addr = %addr,
            busy_poll_us,
            error = %err,
            "SO_BUSY_POLL setsockopt failed (requires CAP_NET_ADMIN or net.core.busy_poll)"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::StreamExt;

    #[test]
    fn ipv6_literal_host_is_unbracketed_for_dns_and_sni() {
        let t = parse_ws_url("wss://[2001:db8::1]:9443/ws").unwrap();
        assert_eq!(
            (t.host.as_str(), t.port, t.is_tls),
            ("2001:db8::1", 9443, true)
        );
        assert!(ServerName::try_from(t.host).is_ok());
        assert_eq!(parse_ws_url("ws://a.example/x").unwrap().host, "a.example");
    }

    #[test]
    fn connect_order_tries_rotated_ipv4_then_rotated_ipv6() {
        let a: Vec<SocketAddr> = [
            "[2001:db8::1]:443",
            "10.0.0.1:443",
            "[2001:db8::2]:443",
            "10.0.0.2:443",
            "10.0.0.3:443",
        ]
        .iter()
        .map(|s| s.parse().unwrap())
        .collect();
        let order = connect_order(&a, 1);
        let s: Vec<String> = order.iter().map(ToString::to_string).collect();
        assert_eq!(
            s,
            [
                "10.0.0.2:443",
                "10.0.0.3:443",
                "10.0.0.1:443",
                "[2001:db8::2]:443",
                "[2001:db8::1]:443"
            ]
        );
    }

    #[tokio::test]
    async fn connects_to_ipv6_literal_url_and_reports_peer() {
        // Hosts without IPv6 loopback cannot run this end to end; the parsing test above still
        // covers the bracket handling.
        let Ok(listener) = tokio::net::TcpListener::bind("[::1]:0").await else {
            eprintln!("skipping: no IPv6 loopback");
            return;
        };
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(sock).await.unwrap();
            while ws.next().await.is_some() {}
        });
        let url = format!("ws://[::1]:{}/stream", addr.port());
        let ws = connect_ws(&url, &SocketConfig::default(), default_tls_config(), 0)
            .await
            .unwrap();
        assert_eq!(ws.get_ref().peer_addr().unwrap(), addr);
    }
}
