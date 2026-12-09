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
    ///
    /// Interim `1xx` responses (other than `101`) are skipped: they precede the final response
    /// on the same request and carry no body.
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

        // Read until a final response head is complete.
        let mut first_byte_mono_ns: Option<u64> = None;
        let mut chunk = [0u8; 16 * 1024];
        let head = loop {
            if let Some(head) = parse_head(&self.buf, stage)? {
                self.buf.drain(..head.len);
                if head.status != 101 && (100..200).contains(&head.status) {
                    continue;
                }
                break head;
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
        let ParsedHead {
            status,
            version,
            headers,
            ..
        } = head;

        let has_token = |name: &str, token: &str| header_has_token(&headers, name, token);
        // HTTP/1.1 connections persist unless closed; HTTP/1.0 only with explicit keep-alive.
        // A `101` hands the connection to another protocol.
        let mut reusable = status != 101
            && !has_token("connection", "close")
            && (version == Some(1) || has_token("connection", "keep-alive"));

        let no_body = status == 101
            || status == 204
            || status == 304
            || req.method.eq_ignore_ascii_case("HEAD");
        let chunked = has_token("transfer-encoding", "chunked");
        let content_length = if no_body || chunked {
            None
        } else {
            content_length(&headers, stage)?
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
                self.read_trailers(limits, deadline, budget, stage, &mut chunk)
                    .await?;
                return Ok(body);
            }

            let too_large = || {
                StageError::new(
                    stage,
                    FailureKind::Protocol,
                    format!("chunked body exceeds {} bytes", limits.max_body_bytes),
                )
            };
            if size > limits.max_body_bytes.saturating_sub(body.len()) {
                return Err(too_large());
            }
            let framed = size.checked_add(2).ok_or_else(too_large)?;
            while self.buf.len() < framed {
                self.fill(&mut chunk, deadline, budget, stage).await?;
            }
            body.extend_from_slice(&self.buf[..size]);
            if &self.buf[size..framed] != b"\r\n" {
                return Err(StageError::new(
                    stage,
                    FailureKind::Protocol,
                    "chunk not terminated by CRLF",
                ));
            }
            self.buf.drain(..framed);
        }
    }

    /// Consumes the trailer section after the last chunk: header lines ending with an empty
    /// line, capped at `limits.max_head_bytes` like a response head.
    async fn read_trailers(
        &mut self,
        limits: HttpLimits,
        deadline: Instant,
        budget: Duration,
        stage: Stage,
        chunk: &mut [u8],
    ) -> Result<(), StageError> {
        let too_large = || {
            StageError::new(
                stage,
                FailureKind::Protocol,
                format!("chunked trailers exceed {} bytes", limits.max_head_bytes),
            )
        };
        let mut consumed = 0usize;
        loop {
            let pos = loop {
                if let Some(pos) = find_crlf(&self.buf) {
                    break pos;
                }
                if consumed.saturating_add(self.buf.len()) > limits.max_head_bytes {
                    return Err(too_large());
                }
                self.fill(chunk, deadline, budget, stage).await?;
            };
            consumed = consumed.saturating_add(pos + 2);
            if consumed > limits.max_head_bytes {
                return Err(too_large());
            }
            self.buf.drain(..pos + 2);
            if pos == 0 {
                return Ok(());
            }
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

struct ParsedHead {
    status: u16,
    /// Minor version: `Some(1)` for HTTP/1.1, `Some(0)` for HTTP/1.0.
    version: Option<u8>,
    /// Names lowercased, original order.
    headers: Vec<(String, String)>,
    /// Bytes of the head including the terminating empty line.
    len: usize,
}

fn parse_head(buf: &[u8], stage: Stage) -> Result<Option<ParsedHead>, StageError> {
    let mut headers = [httparse::EMPTY_HEADER; 96];
    let mut resp = httparse::Response::new(&mut headers);
    match resp.parse(buf) {
        Ok(httparse::Status::Complete(len)) => {
            let status = resp.code.ok_or_else(|| {
                StageError::new(stage, FailureKind::Protocol, "response without status code")
            })?;
            let headers = resp
                .headers
                .iter()
                .map(|h| {
                    (
                        h.name.to_ascii_lowercase(),
                        String::from_utf8_lossy(h.value).trim().to_string(),
                    )
                })
                .collect();
            Ok(Some(ParsedHead {
                status,
                version: resp.version,
                headers,
                len,
            }))
        }
        Ok(httparse::Status::Partial) => Ok(None),
        Err(e) => Err(StageError::new(
            stage,
            FailureKind::Protocol,
            format!("malformed response head ({e}): {}", snippet(buf, 120)),
        )),
    }
}

/// True when any `name` header (lowercase) lists `token` (comma-separated, case-insensitive).
fn header_has_token(headers: &[(String, String)], name: &str, token: &str) -> bool {
    headers
        .iter()
        .filter(|(k, _)| k == name)
        .flat_map(|(_, v)| v.split(','))
        .any(|t| t.trim().eq_ignore_ascii_case(token))
}

/// The response `Content-Length`; every copy (and every comma-separated value) must agree.
fn content_length(headers: &[(String, String)], stage: Stage) -> Result<Option<usize>, StageError> {
    let mut len: Option<usize> = None;
    for raw in headers
        .iter()
        .filter(|(k, _)| k == "content-length")
        .flat_map(|(_, v)| v.split(','))
    {
        let v = raw.trim().parse::<usize>().map_err(|_| {
            StageError::new(
                stage,
                FailureKind::Protocol,
                format!("invalid content-length '{}'", raw.trim()),
            )
        })?;
        match len {
            Some(prev) if prev != v => {
                return Err(StageError::new(
                    stage,
                    FailureKind::Protocol,
                    format!("conflicting content-length values {prev} and {v}"),
                ));
            }
            _ => len = Some(v),
        }
    }
    Ok(len)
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
    let has = |name: &str| {
        req.extra_headers
            .iter()
            .any(|(k, _)| k.eq_ignore_ascii_case(name))
    };
    for (k, v) in req.extra_headers {
        out.extend_from_slice(k.as_bytes());
        out.extend_from_slice(b": ");
        out.extend_from_slice(v.as_bytes());
        out.extend_from_slice(b"\r\n");
    }
    if !has("connection") {
        out.extend_from_slice(b"Connection: keep-alive\r\n");
    }
    if !has("content-length")
        && (!req.body.is_empty() || matches!(req.method, "POST" | "PUT" | "PATCH" | "DELETE"))
    {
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

    const GET: HttpRequest<'static> = HttpRequest {
        method: "GET",
        path: "/",
        host_header: "x",
        extra_headers: &[],
        body: &[],
    };

    /// Answers each request on one connection with the next canned response, then holds the
    /// connection open (so EOF never ends a read early).
    async fn exchange(
        responses: Vec<Vec<u8>>,
        limits: HttpLimits,
    ) -> Vec<Result<(HttpResponse, HttpTiming), StageError>> {
        let (client, mut server) = duplex(256 * 1024);
        let n = responses.len();
        tokio::spawn(async move {
            let mut buf = [0u8; 4096];
            for response in responses {
                let _ = server.read(&mut buf).await.unwrap();
                server.write_all(&response).await.unwrap();
            }
            std::future::pending::<()>().await;
            drop(server);
        });
        let mut conn = HttpConn::new(client);
        let clock = MonotonicClock::new();
        let mut out = Vec::with_capacity(n);
        for _ in 0..n {
            out.push(
                conn.round_trip(
                    &GET,
                    limits,
                    &clock,
                    Duration::from_secs(2),
                    Stage::HttpRequest,
                )
                .await,
            );
        }
        out
    }

    async fn serve_once(response: &[u8]) -> (HttpResponse, HttpTiming) {
        exchange(vec![response.to_vec()], HttpLimits::default())
            .await
            .remove(0)
            .unwrap()
    }

    async fn fail_once(response: Vec<u8>, limits: HttpLimits) -> StageError {
        exchange(vec![response], limits)
            .await
            .remove(0)
            .unwrap_err()
    }

    #[tokio::test]
    async fn decodes_chunked_body_and_lowercases_headers() {
        let (resp, timing) = serve_once(
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nX-MBX-USED-WEIGHT-1M: 7\r\n\r\n5\r\nhello\r\n6;ext=1\r\n world\r\n0\r\nX-Trailer: t\r\n\r\n",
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

    #[tokio::test]
    async fn huge_chunk_size_is_a_protocol_error_not_a_panic() {
        // After one byte of body, a chunk of usize::MAX would wrap `body.len() + size`.
        let err = fail_once(
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n1\r\na\r\nffffffffffffffff\r\n"
                .to_vec(),
            HttpLimits::default(),
        )
        .await;
        assert_eq!(err.kind, FailureKind::Protocol, "{err}");
    }

    #[tokio::test]
    async fn chunked_body_over_limit_is_rejected() {
        let limits = HttpLimits {
            max_head_bytes: 1024,
            max_body_bytes: 10,
        };
        let err = fail_once(
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n8\r\n12345678\r\n8\r\n12345678\r\n0\r\n\r\n"
                .to_vec(),
            limits,
        )
        .await;
        assert_eq!(err.kind, FailureKind::Protocol);
        assert!(err.detail.contains("chunked body exceeds 10"), "{err}");
    }

    #[tokio::test]
    async fn endless_trailer_bytes_are_capped_not_buffered_until_timeout() {
        let limits = HttpLimits {
            max_head_bytes: 1024,
            max_body_bytes: 1024,
        };
        // One unterminated trailer line, then many short ones: both must hit the head cap
        // well before the 2 s budget runs out.
        let mut no_crlf =
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nok\r\n0\r\n".to_vec();
        no_crlf.extend(std::iter::repeat_n(b'x', 8 * 1024));
        let err = fail_once(no_crlf, limits).await;
        assert_eq!(err.kind, FailureKind::Protocol, "{err}");
        assert!(err.detail.contains("trailers exceed"), "{err}");

        let mut many_lines =
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nok\r\n0\r\n".to_vec();
        for _ in 0..1000 {
            many_lines.extend_from_slice(b"X-T: a\r\n");
        }
        let err = fail_once(many_lines, limits).await;
        assert_eq!(err.kind, FailureKind::Protocol, "{err}");
    }

    #[tokio::test]
    async fn interim_responses_are_skipped_and_connection_stays_in_sync() {
        let results = exchange(
            vec![
                b"HTTP/1.1 103 Early Hints\r\nLink: </a.css>\r\n\r\nHTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok".to_vec(),
                b"HTTP/1.1 201 Created\r\nContent-Length: 3\r\n\r\nnew".to_vec(),
            ],
            HttpLimits::default(),
        )
        .await;
        let (first, _) = results[0].as_ref().unwrap();
        assert_eq!((first.status, first.body.as_slice()), (200, &b"ok"[..]));
        assert!(first.reusable);
        let (second, _) = results[1].as_ref().unwrap();
        assert_eq!((second.status, second.body.as_slice()), (201, &b"new"[..]));
    }

    #[tokio::test]
    async fn http10_is_reusable_only_with_explicit_keep_alive() {
        let (plain, _) = serve_once(b"HTTP/1.0 200 OK\r\nContent-Length: 2\r\n\r\nok").await;
        assert!(!plain.reusable);
        let (ka, _) =
            serve_once(b"HTTP/1.0 200 OK\r\nConnection: Keep-Alive\r\nContent-Length: 2\r\n\r\nok")
                .await;
        assert!(ka.reusable);
    }

    #[tokio::test]
    async fn every_connection_and_transfer_encoding_header_is_honored() {
        let (resp, _) = serve_once(
            b"HTTP/1.1 200 OK\r\nConnection: keep-alive\r\nConnection: close\r\nContent-Length: 2\r\n\r\nok",
        )
        .await;
        assert!(!resp.reusable, "second Connection header says close");

        let (resp, _) = serve_once(
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: gzip\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nok\r\n0\r\n\r\n",
        )
        .await;
        assert_eq!(resp.body, b"ok", "chunked framing from the second header");
    }

    #[tokio::test]
    async fn conflicting_content_lengths_are_rejected() {
        let err = fail_once(
            b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nContent-Length: 3\r\n\r\nokk".to_vec(),
            HttpLimits::default(),
        )
        .await;
        assert_eq!(err.kind, FailureKind::Protocol);
        assert!(err.detail.contains("conflicting"), "{err}");
    }

    #[test]
    fn caller_content_length_is_not_duplicated() {
        let wire = encode_request(&HttpRequest {
            method: "POST",
            path: "/o",
            host_header: "x",
            extra_headers: &[("content-length", "2")],
            body: b"{}",
        });
        let head = String::from_utf8(wire).unwrap().to_ascii_lowercase();
        assert_eq!(head.matches("content-length:").count(), 1, "{head}");

        let wire = encode_request(&HttpRequest {
            method: "POST",
            path: "/o",
            host_header: "x",
            extra_headers: &[],
            body: b"{}",
        });
        let head = String::from_utf8(wire).unwrap();
        assert!(head.contains("Content-Length: 2\r\n"), "{head}");
    }
}
