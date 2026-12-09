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
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::http::header::USER_AGENT;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::{WebSocketStream, client_async_with_config};
#[cfg(target_os = "linux")]
use tracing::warn;
use url::Url;

pub use crate::ws_deflate::DeflateTransport;
use crate::ws_deflate::PERMESSAGE_DEFLATE_OFFER;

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
    /// Offer RFC 7692 `permessage-deflate` in the upgrade request and inflate compressed server
    /// messages (see [`DeflateTransport`]). Set per adapter from
    /// [`crate::VenueAdapter::requires_permessage_deflate`].
    pub offer_permessage_deflate: bool,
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
            offer_permessage_deflate: false,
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
    #[error("WebSocket handshake failed for {url}: {}", format_ws_handshake_error(.source))]
    WsHandshake {
        url: String,
        #[source]
        source: Box<tokio_tungstenite::tungstenite::Error>,
    },
}

const MAX_HTTP_ERR_BODY_BYTES: usize = 256;

/// `User-Agent` sent on every WebSocket upgrade request. Some venue load balancers reject
/// UA-less upgrades outright: Extended's AWS ALB answers `403 Forbidden` without one and
/// `101 Switching Protocols` with one (measured 2026-12-09 UTC).
pub const WS_USER_AGENT: &str = concat!("mm-ingest/", env!("CARGO_PKG_VERSION"));

impl WsError {
    /// Returns `true` when the server rejected the WebSocket upgrade with HTTP 426 Upgrade
    /// Required (e.g. a Cloudflare POP requiring RFC 7692 `permessage-deflate` from a client that
    /// did not offer it; the adapter must return `true` from `requires_permessage_deflate`).
    pub fn is_upgrade_required_426(&self) -> bool {
        matches!(
            self,
            Self::WsHandshake { source, .. }
                if matches!(
                    source.as_ref(),
                    tokio_tungstenite::tungstenite::Error::Http(resp) if resp.status().as_u16() == 426
                )
        )
    }
}

fn format_ws_handshake_error(err: &tokio_tungstenite::tungstenite::Error) -> String {
    match err {
        tokio_tungstenite::tungstenite::Error::Http(resp) => {
            let status = resp.status();
            let body_snippet = resp.body().as_deref().and_then(|bytes| {
                let text = String::from_utf8_lossy(bytes);
                let normalized: String = text.split_whitespace().collect::<Vec<_>>().join(" ");
                if normalized.is_empty() {
                    None
                } else if normalized.len() > MAX_HTTP_ERR_BODY_BYTES {
                    let mut end = MAX_HTTP_ERR_BODY_BYTES;
                    while !normalized.is_char_boundary(end) {
                        end -= 1;
                    }
                    Some(format!("{}...", &normalized[..end]))
                } else {
                    Some(normalized)
                }
            });

            let mentions_deflate = body_snippet
                .as_deref()
                .is_some_and(|b| b.to_ascii_lowercase().contains("permessage-deflate"));
            let is_426 = status.as_u16() == 426;

            let base = match body_snippet.as_deref() {
                Some(body) => format!("HTTP {status} (body: \"{body}\")"),
                None => format!("HTTP {status}"),
            };

            if is_426 || mentions_deflate {
                format!(
                    "{base}; endpoint requires a WebSocket extension (e.g. RFC 7692 permessage-deflate: set the adapter's requires_permessage_deflate)"
                )
            } else {
                base
            }
        }
        other => other.to_string(),
    }
}

/// Transport stream supporting both `ws://` and `wss://` over a `socket2`-tuned `TcpStream`.
pub enum WsTransport {
    Plain(TcpStream),
    Tls(Box<TlsStream<TcpStream>>),
    /// `Plain` or `Tls` with `permessage-deflate` offered; inflates compressed server messages.
    Deflate(Box<DeflateTransport>),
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
            Self::Deflate(s) => Pin::new(s.as_mut()).poll_read(cx, buf),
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
            Self::Deflate(s) => Pin::new(s.as_mut()).poll_write(cx, buf),
        }
    }

    #[inline]
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_flush(cx),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_flush(cx),
            Self::Deflate(s) => Pin::new(s.as_mut()).poll_flush(cx),
        }
    }

    #[inline]
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_shutdown(cx),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_shutdown(cx),
            Self::Deflate(s) => Pin::new(s.as_mut()).poll_shutdown(cx),
        }
    }
}

impl WsTransport {
    /// Remote address of the underlying TCP connection.
    pub fn peer_addr(&self) -> std::io::Result<SocketAddr> {
        match self {
            Self::Plain(s) => s.peer_addr(),
            Self::Tls(s) => s.get_ref().0.peer_addr(),
            Self::Deflate(s) => s.peer_addr(),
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

    connect_ws_addrs(url_str, &target, &addrs, cfg, tls_config, conn_index).await
}

/// [`connect_ws`] over operator-pinned edge addresses for the URL's host instead of DNS (e.g. a
/// measured same-AZ IP, `M-010`, or several IPs fronting distinct LB shards, `M-011`).
///
/// `conn_index` spreads racing sockets across `addrs` and the remaining addresses are fallbacks
/// within the connect budget, exactly as for resolved A records. TLS SNI, certificate
/// verification, and the HTTP `Host` header still use the URL host.
pub async fn connect_ws_pinned(
    url_str: &str,
    addrs: &[SocketAddr],
    cfg: &SocketConfig,
    tls_config: Arc<ClientConfig>,
    conn_index: usize,
) -> Result<WsStream, WsError> {
    let target = parse_ws_url(url_str)?;
    if addrs.is_empty() {
        return Err(WsError::NoAddresses {
            host: target.host,
            port: target.port,
        });
    }
    connect_ws_addrs(url_str, &target, addrs, cfg, tls_config, conn_index).await
}

async fn connect_ws_addrs(
    url_str: &str,
    target: &WsTarget,
    addrs: &[SocketAddr],
    cfg: &SocketConfig,
    tls_config: Arc<ClientConfig>,
    conn_index: usize,
) -> Result<WsStream, WsError> {
    let budget = cfg.connect_timeout.saturating_mul(CONNECT_BUDGET_TIMEOUTS);
    let deadline = Instant::now() + budget;
    let mut last_err: Option<WsError> = None;
    let mut connected_tcp: Option<TcpStream> = None;
    for addr in connect_order(addrs, conn_index) {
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

    finish_ws_handshake(url_str, target, tcp, cfg, tls_config).await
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

/// IPv4 first (lower jitter on most AWS VPCs), then IPv6 as a fallback.
///
/// Each family is sorted deterministically and deduplicated BEFORE rotating by `conn_index`.
/// Without canonical sorting, round-robin DNS (where each `lookup_host` call returns the same A
/// records in a rotated/shuffled order) can cancel out `conn_index` rotation and pin multiple
/// racing connections onto the same slow edge IP.
pub(crate) fn connect_order(addrs: &[SocketAddr], conn_index: usize) -> Vec<SocketAddr> {
    let canonical_rotated = |mut family: Vec<SocketAddr>| {
        if !family.is_empty() {
            family.sort_unstable();
            family.dedup();
            let rot = conn_index % family.len();
            family.rotate_left(rot);
        }
        family
    };
    let mut out = canonical_rotated(addrs.iter().copied().filter(SocketAddr::is_ipv4).collect());
    out.extend(canonical_rotated(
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

    let handshake_err = |e| WsError::WsHandshake {
        url: url_str.to_string(),
        source: Box::new(e),
    };
    let mut request = url_str.into_client_request().map_err(handshake_err)?;
    request
        .headers_mut()
        .insert(USER_AGENT, HeaderValue::from_static(WS_USER_AGENT));
    let transport = if cfg.offer_permessage_deflate {
        request.headers_mut().insert(
            "Sec-WebSocket-Extensions",
            HeaderValue::from_static(PERMESSAGE_DEFLATE_OFFER),
        );
        WsTransport::Deflate(Box::new(DeflateTransport::new(
            transport,
            cfg.max_frame_size,
        )))
    } else {
        transport
    };

    let (ws_stream, _resp) = timeout(
        cfg.handshake_timeout,
        client_async_with_config(request, transport, Some(ws_cfg)),
    )
    .await
    .map_err(|_| WsError::HandshakeTimeout(cfg.handshake_timeout))?
    .map_err(handshake_err)?;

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

    #[test]
    fn connect_order_sorts_dedups_and_spreads_distinct_ips_across_dns_permutations() {
        // Simulate round-robin DNS returning the same 4 IPv4 + 2 IPv6 records in different orders
        // (plus duplicate entries) across independent `lookup_host` calls for conn_id 0..4.
        let perm0: Vec<SocketAddr> = [
            "54.168.116.56:443",
            "52.69.31.162:443",
            "[2001:db8::2]:443",
            "52.69.31.162:443",
            "18.179.10.2:443",
            "13.112.5.1:443",
            "[2001:db8::1]:443",
        ]
        .iter()
        .map(|s| s.parse().unwrap())
        .collect();
        let perm1: Vec<SocketAddr> = [
            "13.112.5.1:443",
            "54.168.116.56:443",
            "52.69.31.162:443",
            "18.179.10.2:443",
            "[2001:db8::1]:443",
            "[2001:db8::2]:443",
        ]
        .iter()
        .map(|s| s.parse().unwrap())
        .collect();
        let perm2: Vec<SocketAddr> = [
            "18.179.10.2:443",
            "13.112.5.1:443",
            "54.168.116.56:443",
            "52.69.31.162:443",
        ]
        .iter()
        .map(|s| s.parse().unwrap())
        .collect();
        let perm3: Vec<SocketAddr> = [
            "52.69.31.162:443",
            "18.179.10.2:443",
            "13.112.5.1:443",
            "54.168.116.56:443",
        ]
        .iter()
        .map(|s| s.parse().unwrap())
        .collect();

        let o0 = connect_order(&perm0, 0);
        let o1 = connect_order(&perm1, 1);
        let o2 = connect_order(&perm2, 2);
        let o3 = connect_order(&perm3, 3);
        let o4 = connect_order(&perm0, 4);

        // Deduplicated: 4 IPv4 + 2 IPv6 = 6 unique addresses.
        assert_eq!(o0.len(), 6);
        // Canonical sorted IPv4 order: 13.112.5.1, 18.179.10.2, 52.69.31.162, 54.168.116.56.
        let primaries: Vec<String> = [o0[0], o1[0], o2[0], o3[0]]
            .iter()
            .map(ToString::to_string)
            .collect();
        assert_eq!(
            primaries,
            [
                "13.112.5.1:443",
                "18.179.10.2:443",
                "52.69.31.162:443",
                "54.168.116.56:443",
            ]
        );
        // conn_index wraps modulo family length.
        assert_eq!(o4, o0);
        // Fallback order for conn_index = 2 rotates cleanly through remaining IPv4s.
        let o2_str: Vec<String> = o2.iter().map(ToString::to_string).collect();
        assert_eq!(
            o2_str,
            [
                "52.69.31.162:443",
                "54.168.116.56:443",
                "13.112.5.1:443",
                "18.179.10.2:443",
            ]
        );
    }

    #[tokio::test]
    async fn connect_ws_addrs_spreads_connections_and_falls_back_on_refused_port() {
        let listener_a = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let listener_b = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr_a = listener_a.local_addr().unwrap();
        let addr_b = listener_b.local_addr().unwrap();

        for listener in [listener_a, listener_b] {
            tokio::spawn(async move {
                while let Ok((sock, _)) = listener.accept().await {
                    tokio::spawn(async move {
                        if let Ok(mut ws) = tokio_tungstenite::accept_async(sock).await {
                            while ws.next().await.is_some() {}
                        }
                    });
                }
            });
        }

        let target = parse_ws_url("ws://127.0.0.1/stream").unwrap();
        let cfg = SocketConfig {
            connect_timeout: Duration::from_secs(2),
            handshake_timeout: Duration::from_secs(2),
            ..SocketConfig::default()
        };
        let tls = default_tls_config();

        // Even when passed in opposite orders, conn_index 0 and 1 land on distinct servers.
        let ws0 = connect_ws_addrs(
            "ws://127.0.0.1/stream",
            &target,
            &[addr_b, addr_a],
            &cfg,
            tls.clone(),
            0,
        )
        .await
        .unwrap();
        let ws1 = connect_ws_addrs(
            "ws://127.0.0.1/stream",
            &target,
            &[addr_a, addr_b],
            &cfg,
            tls.clone(),
            1,
        )
        .await
        .unwrap();
        let peer0 = ws0.get_ref().peer_addr().unwrap();
        let peer1 = ws1.get_ref().peer_addr().unwrap();
        assert_ne!(
            peer0, peer1,
            "conn_index 0 and 1 must select distinct addresses"
        );

        // Bind and immediately drop a listener to get a closed loopback port for TCP fallback.
        let dead_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dead_addr = dead_listener.local_addr().unwrap();
        drop(dead_listener);

        let mut sorted_pair = [dead_addr, addr_a];
        sorted_pair.sort_unstable();
        let dead_idx = usize::from(sorted_pair[1] == dead_addr);

        // Primary choice points directly at `dead_addr`; must fall back to `addr_a`.
        let ws_fallback = connect_ws_addrs(
            "ws://127.0.0.1/stream",
            &target,
            &[addr_a, dead_addr],
            &cfg,
            tls,
            dead_idx,
        )
        .await
        .unwrap();
        assert_eq!(ws_fallback.get_ref().peer_addr().unwrap(), addr_a);
    }

    #[tokio::test]
    async fn ws_handshake_http_426_surfaces_body_and_permessage_deflate_hint() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut req_buf = [0u8; 1024];
            let _ = sock.read(&mut req_buf).await;
            let body = "This WebSocket endpoint requires permessage-deflate compression";
            let resp = format!(
                "HTTP/1.1 426 Upgrade Required\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = sock.write_all(resp.as_bytes()).await;
            let _ = sock.shutdown().await;
        });

        let url = format!("ws://{addr}/v4/ws");
        let Err(err) = connect_ws(&url, &SocketConfig::default(), default_tls_config(), 0).await
        else {
            panic!("HTTP 426 must fail handshake");
        };
        assert!(err.is_upgrade_required_426());
        let msg = err.to_string();
        assert!(msg.contains("426"), "expected 426 in error: {msg}");
        assert!(
            msg.contains("This WebSocket endpoint requires permessage-deflate compression"),
            "expected HTTP response body in error: {msg}"
        );
        assert!(
            msg.contains("requires_permessage_deflate"),
            "expected the hint to name the adapter opt-in that fixes it: {msg}"
        );
    }

    /// Extended's ALB returns HTTP 403 to UA-less upgrades, so every handshake must carry one.
    #[tokio::test]
    #[allow(clippy::result_large_err)] // tungstenite's `Callback` fixes the error type.
    async fn ws_handshake_sends_user_agent() {
        use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request, Response};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (ua_tx, ua_rx) = tokio::sync::oneshot::channel::<Option<String>>();
        tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            let mut ua_tx = Some(ua_tx);
            let record_ua = |req: &Request, resp: Response| {
                let ua = req
                    .headers()
                    .get(USER_AGENT)
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_string);
                if let Some(tx) = ua_tx.take() {
                    let _ = tx.send(ua);
                }
                Ok::<Response, ErrorResponse>(resp)
            };
            let _ws = tokio_tungstenite::accept_hdr_async(sock, record_ua)
                .await
                .unwrap();
        });

        let url = format!("ws://{addr}/stream.extended.exchange/v1/orderbooks/BTC-USD?depth=1");
        connect_ws(&url, &SocketConfig::default(), default_tls_config(), 0)
            .await
            .expect("local handshake succeeds");
        let ua = ua_rx.await.unwrap();
        assert_eq!(ua.as_deref(), Some(WS_USER_AGENT));
    }
}
