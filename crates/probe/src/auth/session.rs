//! Timed REST and WS transports for the auth probe.
//!
//! Both pin the venue host to one address (a `--resolve` pin or the first DNS answer), keep one
//! connection open, stamp the monotonic clock right before the request is written and when the
//! reply arrives, and scrub every byte they read with the run's [`Redactor`]. Any failure drops
//! the connection, so a late reply can never be read as the answer to the next request.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use mm_core::MonotonicClock;
use mm_ingest::{WsStream, WsTransport, connect_ws_at};
use rustls::ClientConfig;
use tokio::time::{Instant, timeout, timeout_at};
use tokio_tungstenite::tungstenite::Message;
use tracing::debug;

use super::secrets::Redactor;
use super::{AuthError, AuthErrorKind};
use crate::conn::{map_ws_connect_error, open_conn, probe_socket_config};
use crate::endpoints::ProbeContext;
use crate::fingerprint::{RateLimitField, RateLimitHeader, classify_rate_limit};
use crate::http1::{HttpConn, HttpLimits, HttpRequest};
use crate::resolve::resolve_all;
use crate::stage::Stage;
use crate::target::Target;

/// Network settings shared by a venue driver's sessions.
#[derive(Clone)]
pub struct SessionCtx {
    pub clock: MonotonicClock,
    pub tls: Arc<ClientConfig>,
    pub timeout: Duration,
    pub redactor: Arc<Redactor>,
}

impl SessionCtx {
    pub fn from_probe(ctx: &ProbeContext, redactor: Redactor) -> Self {
        Self {
            clock: ctx.clock,
            tls: ctx.tls.clone(),
            timeout: ctx.cfg.stage_timeout,
            redactor: Arc::new(redactor),
        }
    }
}

/// Resolves `url`'s host: the `--resolve` pin when present, else the first DNS answer.
pub async fn resolve_addr(
    ctx: &ProbeContext,
    url: &str,
    op: &'static str,
) -> Result<SocketAddr, AuthError> {
    let target = Target::parse(url)
        .map_err(|e| AuthError::new(op, AuthErrorKind::Config, format!("{url}: {e}")))?;
    if let Some(pin) = ctx.cfg.pinned.get(&target.host).and_then(|p| p.first()) {
        return Ok(SocketAddr::new(pin.ip, pin.port.unwrap_or(target.port)));
    }
    let res = resolve_all(
        &target.host,
        target.port,
        1,
        ctx.cfg.stage_timeout,
        ctx.cfg.family,
    )
    .await
    .map_err(|e| AuthError::new(op, AuthErrorKind::Connect, e.to_string()))?;
    Ok(SocketAddr::new(res.ips[0], target.port))
}

/// One REST reply, already scrubbed.
#[derive(Debug, Clone)]
pub struct RestReply {
    pub status: u16,
    /// Lowercase names.
    pub headers: Vec<(String, String)>,
    pub body: String,
    pub sent_mono_ns: u64,
    pub first_byte_mono_ns: u64,
}

impl RestReply {
    pub fn header(&self, name: &str) -> Option<&str> {
        let lower = name.to_ascii_lowercase();
        self.headers
            .iter()
            .find(|(k, _)| *k == lower)
            .map(|(_, v)| v.as_str())
    }

    pub fn rate_limits(&self) -> Vec<RateLimitHeader> {
        self.headers
            .iter()
            .filter_map(|(k, v)| classify_rate_limit(k, v))
            .collect()
    }

    /// Fails on any non-2xx status, classified by [`status_error_kind`], carrying a snippet.
    pub fn require_success(&self, op: &'static str) -> Result<(), AuthError> {
        match status_error_kind(self.status) {
            None => Ok(()),
            Some(kind) => Err(self.error(op, kind)),
        }
    }

    pub fn error(&self, op: &'static str, kind: AuthErrorKind) -> AuthError {
        AuthError::new(
            op,
            kind,
            format!("HTTP {}: {}", self.status, snippet(&self.body)),
        )
    }
}

/// How a non-2xx status is treated: `401`/`403` mean the credentials or their permissions are
/// wrong (stop), `429`/`418` mean throttled (stop), `5xx` may have been acted on (ambiguous),
/// other `4xx` are rejections.
pub fn status_error_kind(status: u16) -> Option<AuthErrorKind> {
    match status {
        200..=299 => None,
        401 | 403 => Some(AuthErrorKind::Config),
        418 | 429 => Some(AuthErrorKind::Throttled),
        500..=599 => Some(AuthErrorKind::Ambiguous),
        _ => Some(AuthErrorKind::Rejected),
    }
}

pub fn snippet(text: &str) -> String {
    crate::stage::snippet(text.as_bytes(), 300)
}

/// Builds a quota reading from rate-limit headers: the `Remaining` header names the bucket and
/// the matching `Limit`/`Reset` headers complete it.
pub fn quota_from_headers(headers: &[RateLimitHeader]) -> Option<super::QuotaReading> {
    let remaining = headers
        .iter()
        .find(|h| h.field == RateLimitField::Remaining)?;
    let pick = |f: RateLimitField| {
        headers
            .iter()
            .find(|h| h.field == f)
            .and_then(|h| h.numeric)
    };
    Some(super::QuotaReading {
        bucket: remaining.name.clone(),
        remaining: remaining.numeric,
        used: None,
        limit: pick(RateLimitField::Limit),
        reset: pick(RateLimitField::Reset),
    })
}

/// Keep-alive HTTPS (or HTTP, for local doubles) session to one pinned address.
pub struct RestSession {
    base: Target,
    addr: SocketAddr,
    ctx: SessionCtx,
    conn: Option<HttpConn<WsTransport>>,
}

impl RestSession {
    pub fn new(base_url: &str, addr: SocketAddr, ctx: SessionCtx) -> Result<Self, AuthError> {
        let base = Target::parse(base_url).map_err(|e| {
            AuthError::new(
                "rest_base",
                AuthErrorKind::Config,
                format!("{base_url}: {e}"),
            )
        })?;
        if base.scheme.is_ws() {
            return Err(AuthError::new(
                "rest_base",
                AuthErrorKind::Config,
                format!("{base_url} is a WebSocket URL"),
            ));
        }
        Ok(Self {
            base,
            addr,
            ctx,
            conn: None,
        })
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn reset(&mut self) {
        self.conn = None;
    }

    /// Sends one request. `Connect` errors happen before any byte is written; every later
    /// failure is `Ambiguous` (the venue may have acted on the request).
    pub async fn send(
        &mut self,
        op: &'static str,
        method: &str,
        path_and_query: &str,
        headers: &[(&str, &str)],
        body: &[u8],
    ) -> Result<RestReply, AuthError> {
        if self.conn.is_none() {
            let socket = probe_socket_config(self.ctx.timeout);
            let c = open_conn(
                &self.base,
                self.addr,
                &socket,
                &self.ctx.tls,
                &self.ctx.clock,
            )
            .await
            .map_err(|e| {
                AuthError::new(
                    op,
                    AuthErrorKind::Connect,
                    self.ctx.redactor.scrub(&e.to_string()),
                )
            })?;
            self.conn = Some(HttpConn::new(c.stream));
        }
        let host_header = self.base.host_header();
        let req = HttpRequest {
            method,
            path: path_and_query,
            host_header: &host_header,
            extra_headers: headers,
            body,
        };
        let conn = self.conn.as_mut().expect("connected above");
        let res = conn
            .round_trip(
                &req,
                HttpLimits::default(),
                &self.ctx.clock,
                self.ctx.timeout,
                Stage::HttpRequest,
            )
            .await;
        match res {
            Ok((resp, timing)) => {
                if !resp.reusable {
                    self.conn = None;
                }
                let r = &self.ctx.redactor;
                Ok(RestReply {
                    status: resp.status,
                    headers: resp
                        .headers
                        .iter()
                        .map(|(k, v)| (k.clone(), r.scrub(v)))
                        .collect(),
                    body: r.scrub_bytes(&resp.body),
                    sent_mono_ns: timing.sent_mono_ns,
                    first_byte_mono_ns: timing.first_byte_mono_ns,
                })
            }
            Err(e) => {
                self.conn = None;
                Err(AuthError::new(
                    op,
                    AuthErrorKind::Ambiguous,
                    self.ctx.redactor.scrub(&e.to_string()),
                ))
            }
        }
    }
}

type WsSink = SplitSink<WsStream, Message>;
type WsRead = SplitStream<WsStream>;

/// One WS reply, already scrubbed.
#[derive(Debug, Clone)]
pub struct WsReply {
    pub text: String,
    pub sent_mono_ns: u64,
    pub recv_mono_ns: u64,
}

/// WS order-API session to one pinned address.
pub struct WsSession {
    sink: WsSink,
    stream: WsRead,
    ctx: SessionCtx,
    last_used: Instant,
}

const WS_CLOSE_TIMEOUT: Duration = Duration::from_secs(1);
/// A session idle this long is replaced before use: between requests nobody answers the venue's
/// heartbeats, and venues drop sockets silent for 20-30 s.
pub const WS_IDLE_REPLACE: Duration = Duration::from_secs(15);
/// Frames skipped while waiting for one reply (pushes, heartbeats) before giving up.
const MAX_SKIPPED_FRAMES: usize = 256;

impl WsSession {
    pub async fn connect(url: &str, addr: SocketAddr, ctx: SessionCtx) -> Result<Self, AuthError> {
        let socket = probe_socket_config(ctx.timeout);
        let ws = connect_ws_at(url, addr, &socket, ctx.tls.clone())
            .await
            .map_err(|e| {
                AuthError::new(
                    "ws_connect",
                    AuthErrorKind::Connect,
                    ctx.redactor.scrub(&map_ws_connect_error(&e).to_string()),
                )
            })?;
        let (sink, stream) = ws.split();
        Ok(Self {
            sink,
            stream,
            ctx,
            last_used: Instant::now(),
        })
    }

    /// Idle longer than [`WS_IDLE_REPLACE`]; the caller should reconnect.
    pub fn is_idle(&self) -> bool {
        self.last_used.elapsed() > WS_IDLE_REPLACE
    }

    /// Sends `text` and returns the first text frame `is_reply` accepts, within one timeout.
    /// Control frames are answered; other frames are skipped (bounded).
    pub async fn request(
        &mut self,
        op: &'static str,
        text: String,
        is_reply: impl Fn(&str) -> bool,
    ) -> Result<WsReply, AuthError> {
        let budget = self.ctx.timeout;
        self.last_used = Instant::now();
        let deadline = self.last_used + budget;
        let ambiguous = |d: String| AuthError::new(op, AuthErrorKind::Ambiguous, d);
        let sent_mono_ns = self.ctx.clock.now_mono_ns();
        match timeout_at(deadline, self.sink.send(Message::Text(text.into()))).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => return Err(ambiguous(format!("send failed: {e}"))),
            Err(_) => return Err(ambiguous(format!("send timed out after {budget:?}"))),
        }
        let mut skipped = 0usize;
        loop {
            let frame = timeout_at(deadline, self.stream.next()).await;
            let recv_mono_ns = self.ctx.clock.now_mono_ns();
            match frame {
                Err(_) => return Err(ambiguous(format!("no reply within {budget:?}"))),
                Ok(Some(Ok(Message::Text(t)))) => {
                    let t = self.ctx.redactor.scrub(t.as_str());
                    if is_reply(&t) {
                        return Ok(WsReply {
                            text: t,
                            sent_mono_ns,
                            recv_mono_ns,
                        });
                    }
                    skipped += 1;
                }
                Ok(Some(Ok(Message::Ping(p)))) => {
                    match timeout_at(deadline, self.sink.send(Message::Pong(p))).await {
                        Ok(Ok(())) => {}
                        Ok(Err(e)) => return Err(ambiguous(format!("pong failed: {e}"))),
                        Err(_) => return Err(ambiguous("pong send timed out".into())),
                    }
                }
                Ok(Some(Ok(Message::Close(f)))) => {
                    return Err(ambiguous(
                        self.ctx.redactor.scrub(&format!("closed: {f:?}")),
                    ));
                }
                Ok(Some(Ok(_))) => skipped += 1,
                Ok(Some(Err(e))) => {
                    return Err(ambiguous(self.ctx.redactor.scrub(&e.to_string())));
                }
                Ok(None) => return Err(ambiguous("stream ended".into())),
            }
            if skipped > MAX_SKIPPED_FRAMES {
                return Err(ambiguous(format!(
                    "{skipped} unrelated frames while waiting for the reply"
                )));
            }
        }
    }

    /// Best-effort close; the socket is dropped either way.
    pub async fn close(mut self) {
        match timeout(WS_CLOSE_TIMEOUT, self.sink.send(Message::Close(None))).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => debug!(error = %e, "auth WS close not delivered"),
            Err(_) => debug!("auth WS close timed out"),
        }
    }
}
