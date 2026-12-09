//! Minimal bounded HTTP/1.1 client for latency probes.
//!
//! `reqwest` hides connection reuse, DNS and TLS behind one call, so it cannot report TCP vs
//! TLS vs time-to-first-byte separately or pin an IP while keeping SNI. This client runs one
//! request at a time over a connection we opened ourselves, stamps the monotonic clock when the
//! request is written and when the first response byte arrives, and enforces hard limits on
//! header and body size.

use std::time::Duration;

use mm_core::MonotonicClock;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::time::{Instant, timeout_at};

use crate::stage::{FailureKind, Stage, StageError, snippet};

pub const USER_AGENT: &str = concat!("mm-probe/", env!("CARGO_PKG_VERSION"));

/// Hard limits for one response.
#[derive(Debug, Clone, Copy)]
pub struct HttpLimits {
    pub max_head_bytes: usize,
    pub max_body_bytes: usize,
}

impl Default for HttpLimits {
    fn default() -> Self {
        Self {
            max_head_bytes: 64 * 1024,
            max_body_bytes: 2 * 1024 * 1024,
        }
    }
}

pub struct HttpRequest<'a> {
    pub method: &'a str,
    pub path: &'a str,
    pub host_header: &'a str,
    pub extra_headers: &'a [(&'a str, &'a str)],
    pub body: &'a [u8],
}

#[derive(Debug, Clone)]
pub struct HttpResponse {
    pub status: u16,
    /// Header names lowercased, original order.
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
    /// False when the server asked to close or the body was delimited by EOF.
    pub reusable: bool,
}

impl HttpResponse {
    pub fn header(&self, name: &str) -> Option<&str> {
        let lower = name.to_ascii_lowercase();
        self.headers
            .iter()
            .find(|(k, _)| *k == lower)
            .map(|(_, v)| v.as_str())
    }
}

/// Monotonic stamps for one exchange.
#[derive(Debug, Clone, Copy)]
pub struct HttpTiming {
    /// Right before the request bytes were written.
    pub sent_mono_ns: u64,
    /// First response byte read from the socket.
    pub first_byte_mono_ns: u64,
    /// Full response (head + body) parsed.
    pub done_mono_ns: u64,
}

impl HttpTiming {
    pub fn ttfb_ns(&self) -> u64 {
        self.first_byte_mono_ns.saturating_sub(self.sent_mono_ns)
    }
}

/// A connection plus its unread-bytes buffer, so keep-alive requests can be chained.
pub struct HttpConn<S> {
    pub stream: S,
    buf: Vec<u8>,
}

impl<S: AsyncRead + AsyncWrite + Unpin> HttpConn<S> {
    pub fn new(stream: S) -> Self {
        Self {
            stream,
            buf: Vec::with_capacity(16 * 1024),
        }
    }

    /// Sends one request and reads one full response within `budget`.
    pub async fn round_trip(
        &mut self,
        req: &HttpRequest<'_>,
        limits: HttpLimits,
        clock: &MonotonicClock,
        budget: Duration,
        stage: Stage,
    ) -> Result<(HttpResponse, HttpTiming), StageError> {
        let deadline = Instant::now() + budget;
        let wire = encode_request(req);
        self.buf.clear();

        let sent_mono_ns = clock.now_mono_ns();
        with_deadline(deadline, budget, stage, self.stream.write_all(&wire)).await?;
        with_deadline(deadline, budget, stage, self.stream.flush()).await?;

        // Read until the head is complete.
        let mut first_byte_mono_ns: Option<u64> = None;
        let mut chunk = [0u8; 16 * 1024];
        let (status, headers, head_len) = loop {
            if let Some(parsed) = parse_head(&self.buf, stage)? {
                break parsed;
            }
            if self.buf.len() > limits.max_head_bytes {
                return Err(StageError::new(
                    stage,
                    FailureKind::Protocol,
                    format!("response head exceeds {} bytes", limits.max_head_bytes),
                ));
            }
            let n = with_deadline(deadline, budget, stage, self.stream.read(&mut chunk)).await?;
            if first_byte_mono_ns.is_none() && n > 0 {
                first_byte_mono_ns = Some(clock.now_mono_ns());
            }
            if n == 0 {
                return Err(StageError::new(
                    stage,
                    FailureKind::Reset,
                    format!(
                        "connection closed before response head ({} bytes read)",
                        self.buf.len()
                    ),
                ));
            }
            self.buf.extend_from_slice(&chunk[..n]);
        };
        let first_byte_mono_ns = first_byte_mono_ns.expect("head parsed only after a read");
        self.buf.drain(..head_len);

        let header = |name: &str| -> Option<&str> {
            headers
                .iter()
                .find(|(k, _)| k == name)
                .map(|(_, v)| v.as_str())
        };
        let mut reusable =
            !header("connection").is_some_and(|v| v.to_ascii_lowercase().contains("close"));

        let no_body = status == 101
            || status == 204
            || status == 304
            || (100..200).contains(&status)
            || req.method.eq_ignore_ascii_case("HEAD");
        let chunked =
            header("transfer-encoding").is_some_and(|v| v.to_ascii_lowercase().contains("chunked"));
        let content_length = match header("content-length") {
            Some(v) => Some(v.trim().parse::<usize>().map_err(|_| {
                StageError::new(
                    stage,
                    FailureKind::Protocol,
                    format!("invalid content-length '{v}'"),
                )
            })?),
            None => None,
        };

        let body = if no_body {
            Vec::new()
        } else if chunked {
            self.read_chunked(limits, deadline, budget, stage).await?
        } else if let Some(len) = content_length {
            if len > limits.max_body_bytes {
                return Err(StageError::new(
                    stage,
                    FailureKind::Protocol,
                    format!(
                        "content-length {len} exceeds probe limit {}",
                        limits.max_body_bytes
                    ),
                ));
            }
            while self.buf.len() < len {
                let n =
                    with_deadline(deadline, budget, stage, self.stream.read(&mut chunk)).await?;
                if n == 0 {
                    return Err(StageError::new(
                        stage,
                        FailureKind::Reset,
                        format!(
                            "connection closed mid-body ({}/{len} bytes)",
                            self.buf.len()
                        ),
                    ));
                }
                self.buf.extend_from_slice(&chunk[..n]);
            }
            self.buf.drain(..len).collect()
        } else {
            // Body delimited by connection close.
            reusable = false;
            loop {
                let n =
                    with_deadline(deadline, budget, stage, self.stream.read(&mut chunk)).await?;
                if n == 0 {
                    break;
                }
                self.buf.extend_from_slice(&chunk[..n]);
                if self.buf.len() > limits.max_body_bytes {
                    return Err(StageError::new(
                        stage,
                        FailureKind::Protocol,
                        format!(
                            "close-delimited body exceeds {} bytes",
                            limits.max_body_bytes
                        ),
                    ));
                }
            }
            std::mem::take(&mut self.buf)
        };

        let done_mono_ns = clock.now_mono_ns();
        Ok((
            HttpResponse {
                status,
                headers,
                body,
                reusable,
            },
            HttpTiming {
                sent_mono_ns,
                first_byte_mono_ns,
                done_mono_ns,
            },
        ))
    }

    async fn read_chunked(
        &mut self,
        limits: HttpLimits,
        deadline: Instant,
        budget: Duration,
        stage: Stage,
    ) -> Result<Vec<u8>, StageError> {
        let mut body = Vec::new();
        let mut chunk = [0u8; 16 * 1024];
        loop {
            // Chunk-size line.
            let line_end = loop {
                if let Some(pos) = find_crlf(&self.buf) {
                    break pos;
                }
                if self.buf.len() > 1024 {
                    return Err(StageError::new(
                        stage,
                        FailureKind::Protocol,
                        "chunk size line too long",
                    ));
                }
                self.fill(&mut chunk, deadline, budget, stage).await?;
            };
            let line = std::str::from_utf8(&self.buf[..line_end]).map_err(|_| {
                StageError::new(stage, FailureKind::Protocol, "non-UTF8 chunk size line")
            })?;
            let size_hex = line.split(';').next().unwrap_or("").trim();
            let size = usize::from_str_radix(size_hex, 16).map_err(|_| {
                StageError::new(
                    stage,
                    FailureKind::Protocol,
                    format!("invalid chunk size '{size_hex}'"),
                )
            })?;
            self.buf.drain(..line_end + 2);

            if size == 0 {
                // Trailers end with an empty line.
                loop {
                    let pos = loop {
                        if let Some(pos) = find_crlf(&self.buf) {
                            break pos;
                        }
                        self.fill(&mut chunk, deadline, budget, stage).await?;
                    };
                    self.buf.drain(..pos + 2);
                    if pos == 0 {
                        return Ok(body);
                    }
                }
            }

            if body.len() + size > limits.max_body_bytes {
                return Err(StageError::new(
                    stage,
                    FailureKind::Protocol,
                    format!("chunked body exceeds {} bytes", limits.max_body_bytes),
                ));
            }
            while self.buf.len() < size + 2 {
                self.fill(&mut chunk, deadline, budget, stage).await?;
            }
            body.extend_from_slice(&self.buf[..size]);
            if &self.buf[size..size + 2] != b"\r\n" {
                return Err(StageError::new(
                    stage,
                    FailureKind::Protocol,
                    "chunk not terminated by CRLF",
                ));
            }
            self.buf.drain(..size + 2);
        }
    }

    async fn fill(
        &mut self,
        chunk: &mut [u8],
        deadline: Instant,
        budget: Duration,
        stage: Stage,
    ) -> Result<(), StageError> {
        let n = with_deadline(deadline, budget, stage, self.stream.read(chunk)).await?;
        if n == 0 {
            return Err(StageError::new(
                stage,
                FailureKind::Reset,
                "connection closed mid chunked body",
            ));
        }
        self.buf.extend_from_slice(&chunk[..n]);
        Ok(())
    }
}

async fn with_deadline<T>(
    deadline: Instant,
    budget: Duration,
    stage: Stage,
    fut: impl std::future::Future<Output = std::io::Result<T>>,
) -> Result<T, StageError> {
    match timeout_at(deadline, fut).await {
        Ok(Ok(v)) => Ok(v),
        Ok(Err(e)) => Err(StageError::from_io(stage, &e)),
        Err(_) => Err(StageError::timeout(stage, budget.as_millis())),
    }
}

type ParsedHead = (u16, Vec<(String, String)>, usize);

fn parse_head(buf: &[u8], stage: Stage) -> Result<Option<ParsedHead>, StageError> {
    let mut headers = [httparse::EMPTY_HEADER; 96];
    let mut resp = httparse::Response::new(&mut headers);
    match resp.parse(buf) {
        Ok(httparse::Status::Complete(len)) => {
            let status = resp.code.ok_or_else(|| {
                StageError::new(stage, FailureKind::Protocol, "response without status code")
            })?;
            let hs = resp
                .headers
                .iter()
                .map(|h| {
                    (
                        h.name.to_ascii_lowercase(),
                        String::from_utf8_lossy(h.value).trim().to_string(),
                    )
                })
                .collect();
            Ok(Some((status, hs, len)))
        }
        Ok(httparse::Status::Partial) => Ok(None),
        Err(e) => Err(StageError::new(
            stage,
            FailureKind::Protocol,
            format!("malformed response head ({e}): {}", snippet(buf, 120)),
        )),
    }
}

fn find_crlf(buf: &[u8]) -> Option<usize> {
    buf.windows(2).position(|w| w == b"\r\n")
}

fn encode_request(req: &HttpRequest<'_>) -> Vec<u8> {
    let mut out = Vec::with_capacity(256 + req.body.len());
    out.extend_from_slice(req.method.as_bytes());
    out.push(b' ');
    out.extend_from_slice(req.path.as_bytes());
    out.extend_from_slice(b" HTTP/1.1\r\nHost: ");
    out.extend_from_slice(req.host_header.as_bytes());
    out.extend_from_slice(b"\r\nUser-Agent: ");
    out.extend_from_slice(USER_AGENT.as_bytes());
    out.extend_from_slice(b"\r\nAccept: */*\r\n");
    let mut has_connection = false;
    for (k, v) in req.extra_headers {
        if k.eq_ignore_ascii_case("connection") {
            has_connection = true;
        }
        out.extend_from_slice(k.as_bytes());
        out.extend_from_slice(b": ");
        out.extend_from_slice(v.as_bytes());
        out.extend_from_slice(b"\r\n");
    }
    if !has_connection {
        out.extend_from_slice(b"Connection: keep-alive\r\n");
    }
    if !req.body.is_empty() || matches!(req.method, "POST" | "PUT" | "PATCH" | "DELETE") {
        out.extend_from_slice(format!("Content-Length: {}\r\n", req.body.len()).as_bytes());
    }
    out.extend_from_slice(b"\r\n");
    out.extend_from_slice(req.body);
    out
}

/// Headers for an RFC 6455 upgrade request (`101` expected).
pub fn ws_upgrade_headers(key: &str) -> [(&'static str, String); 4] {
    [
        ("Upgrade", "websocket".to_string()),
        ("Connection", "Upgrade".to_string()),
        ("Sec-WebSocket-Key", key.to_string()),
        ("Sec-WebSocket-Version", "13".to_string()),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::duplex;

    async fn serve_once(response: &'static [u8]) -> (HttpResponse, HttpTiming) {
        let (client, mut server) = duplex(64 * 1024);
        tokio::spawn(async move {
            let mut buf = [0u8; 4096];
            let _ = server.read(&mut buf).await.unwrap();
            server.write_all(response).await.unwrap();
        });
        let mut conn = HttpConn::new(client);
        let clock = MonotonicClock::new();
        conn.round_trip(
            &HttpRequest {
                method: "GET",
                path: "/",
                host_header: "x",
                extra_headers: &[],
                body: &[],
            },
            HttpLimits::default(),
            &clock,
            Duration::from_secs(2),
            Stage::HttpRequest,
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn decodes_chunked_body_and_lowercases_headers() {
        let (resp, timing) = serve_once(
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nX-MBX-USED-WEIGHT-1M: 7\r\n\r\n5\r\nhello\r\n6;ext=1\r\n world\r\n0\r\n\r\n",
        )
        .await;
        assert_eq!(resp.status, 200);
        assert_eq!(resp.body, b"hello world");
        assert_eq!(resp.header("x-mbx-used-weight-1m"), Some("7"));
        assert!(resp.reusable);
        assert!(timing.first_byte_mono_ns >= timing.sent_mono_ns);
    }

    #[tokio::test]
    async fn connection_close_marks_not_reusable() {
        let (resp, _) = serve_once(
            b"HTTP/1.1 404 Not Found\r\nContent-Length: 2\r\nConnection: close\r\n\r\nno",
        )
        .await;
        assert_eq!(resp.status, 404);
        assert_eq!(resp.body, b"no");
        assert!(!resp.reusable);
    }
}
