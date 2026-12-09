//! Receive-side RFC 7692 `permessage-deflate` for `tungstenite`, which implements neither the
//! negotiation nor the codec and rejects any frame with `RSV1` set.
//!
//! [`DeflateTransport`] sits between the TCP/TLS stream and the WebSocket parser. It passes the
//! HTTP upgrade response through untouched, notes whether the server accepted
//! `permessage-deflate`, and then rewrites every compressed server message into an ordinary
//! uncompressed frame (`RSV1` cleared, payload inflated, length re-encoded) before `tungstenite`
//! reads it. Uncompressed messages and control frames pass through byte for byte.
//!
//! The client side never compresses: RFC 7692 lets an endpoint send uncompressed messages after
//! negotiating the extension, and `tungstenite` never sets `RSV1` on what it writes.
//!
//! One inflater lives for the whole connection, so server context takeover (the default, and what
//! Cloudflare grants for `indexer.dydx.trade`) decodes correctly, and a server that resets its
//! context per message decodes the same way.

use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::task::{Context, Poll};

use flate2::{Decompress, FlushDecompress, Status};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tracing::debug;

use crate::ws::WsTransport;

/// Header value offered in the upgrade request.
pub(crate) const PERMESSAGE_DEFLATE_OFFER: &str = "permessage-deflate";

/// Upper bound on the HTTP upgrade response head (status line + headers).
const MAX_HTTP_HEAD_BYTES: usize = 16 * 1024;
const READ_CHUNK_BYTES: usize = 16 * 1024;
/// RFC 7692 §7.2.2: the sender strips this empty stored block; the receiver appends it back.
const DEFLATE_TAIL: [u8; 4] = [0x00, 0x00, 0xff, 0xff];

const OPCODE_CONTINUATION: u8 = 0x0;
const OPCODE_TEXT: u8 = 0x1;
const OPCODE_BINARY: u8 = 0x2;

enum Phase {
    /// Waiting for the end of the `HTTP/1.1 101` (or error) response head.
    HttpResponse,
    /// Server accepted `permessage-deflate`: compressed messages are inflated.
    Inflating,
    /// Server declined the extension (or refused the upgrade): bytes pass through.
    Passthrough,
}

/// Transport that inflates `permessage-deflate` server messages for `tungstenite`.
pub struct DeflateTransport {
    inner: WsTransport,
    phase: Phase,
    /// Bytes read from `inner` that do not yet form a complete frame.
    raw: Vec<u8>,
    /// Rewritten bytes ready for the WebSocket parser.
    out: Vec<u8>,
    out_pos: usize,
    inflater: Decompress,
    /// Inside a fragmented message whose first frame had `RSV1` set.
    in_compressed_message: bool,
    /// Inflated bytes of the current compressed message so far.
    message_bytes: usize,
    max_message_bytes: usize,
    /// Scratch buffer for one inflated frame payload.
    inflated: Vec<u8>,
}

impl DeflateTransport {
    pub(crate) fn new(inner: WsTransport, max_message_bytes: usize) -> Self {
        Self {
            inner,
            phase: Phase::HttpResponse,
            raw: Vec::with_capacity(READ_CHUNK_BYTES),
            out: Vec::with_capacity(READ_CHUNK_BYTES),
            out_pos: 0,
            inflater: Decompress::new(false),
            in_compressed_message: false,
            message_bytes: 0,
            max_message_bytes,
            inflated: Vec::new(),
        }
    }

    pub(crate) fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.inner.peer_addr()
    }

    /// Moves as much of `raw` into `out` as currently possible. Returns `false` when more input
    /// is needed before anything else can be produced.
    fn process(&mut self) -> io::Result<bool> {
        match self.phase {
            Phase::HttpResponse => {
                let Some(end) = find_head_end(&self.raw) else {
                    if self.raw.len() > MAX_HTTP_HEAD_BYTES {
                        return Err(invalid(format!(
                            "HTTP upgrade response head exceeds {MAX_HTTP_HEAD_BYTES} bytes"
                        )));
                    }
                    return Ok(false);
                };
                let accepted = response_accepts_deflate(&self.raw[..end]);
                debug!(accepted, "WS permessage-deflate offer answered");
                self.phase = if accepted {
                    Phase::Inflating
                } else {
                    Phase::Passthrough
                };
                self.out.extend_from_slice(&self.raw[..end]);
                self.raw.drain(..end);
                Ok(true)
            }
            Phase::Passthrough => {
                if self.raw.is_empty() {
                    return Ok(false);
                }
                self.out.append(&mut self.raw);
                Ok(true)
            }
            Phase::Inflating => self.process_frame(),
        }
    }

    fn process_frame(&mut self) -> io::Result<bool> {
        let Some(frame) = FrameHeader::parse(&self.raw)? else {
            return Ok(false);
        };
        if frame.payload_len > self.max_message_bytes {
            return Err(invalid(format!(
                "server frame payload of {} bytes exceeds max_frame_size ({} bytes)",
                frame.payload_len, self.max_message_bytes
            )));
        }
        let total = frame.header_len + frame.payload_len;
        if self.raw.len() < total {
            return Ok(false);
        }

        let compressed = match frame.opcode {
            OPCODE_TEXT | OPCODE_BINARY => frame.rsv1,
            OPCODE_CONTINUATION => self.in_compressed_message,
            // Control frames are never compressed (RFC 7692 §6.1); tungstenite rejects RSV1 on them.
            _ => false,
        };
        if !compressed {
            self.out.extend_from_slice(&self.raw[..total]);
            self.raw.drain(..total);
            return Ok(true);
        }
        if frame.masked {
            return Err(invalid("server sent a masked frame".to_string()));
        }
        if frame.opcode != OPCODE_CONTINUATION {
            self.message_bytes = 0;
        }

        self.inflated.clear();
        let limit = self.max_message_bytes - self.message_bytes;
        inflate_append(
            &mut self.inflater,
            &self.raw[frame.header_len..total],
            &mut self.inflated,
            limit,
        )?;
        if frame.fin {
            inflate_append(&mut self.inflater, &DEFLATE_TAIL, &mut self.inflated, limit)?;
        }
        self.message_bytes += self.inflated.len();
        self.in_compressed_message = !frame.fin;

        // Same FIN and opcode, RSV1 cleared, unmasked, new length.
        self.out.push(self.raw[0] & !0x40);
        push_payload_len(&mut self.out, self.inflated.len());
        self.out.extend_from_slice(&self.inflated);
        self.raw.drain(..total);
        Ok(true)
    }
}

impl AsyncRead for DeflateTransport {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        loop {
            if this.out_pos < this.out.len() {
                let n = buf.remaining().min(this.out.len() - this.out_pos);
                buf.put_slice(&this.out[this.out_pos..this.out_pos + n]);
                this.out_pos += n;
                if this.out_pos == this.out.len() {
                    this.out.clear();
                    this.out_pos = 0;
                }
                return Poll::Ready(Ok(()));
            }
            if this.process()? {
                continue;
            }

            let start = this.raw.len();
            this.raw.resize(start + READ_CHUNK_BYTES, 0);
            let mut read_buf = ReadBuf::new(&mut this.raw[start..]);
            let polled = Pin::new(&mut this.inner).poll_read(cx, &mut read_buf);
            let filled = read_buf.filled().len();
            this.raw.truncate(start + filled);
            match polled {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
                Poll::Ready(Ok(())) if filled == 0 => {
                    if this.raw.is_empty() {
                        return Poll::Ready(Ok(()));
                    }
                    return Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        format!(
                            "connection closed with {} bytes of an incomplete frame",
                            this.raw.len()
                        ),
                    )));
                }
                Poll::Ready(Ok(())) => {}
            }
        }
    }
}

impl AsyncWrite for DeflateTransport {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

struct FrameHeader {
    fin: bool,
    rsv1: bool,
    opcode: u8,
    masked: bool,
    header_len: usize,
    payload_len: usize,
}

impl FrameHeader {
    /// `Ok(None)` until the whole header is buffered.
    fn parse(raw: &[u8]) -> io::Result<Option<Self>> {
        let [b0, b1, ..] = *raw else {
            return Ok(None);
        };
        let masked = b1 & 0x80 != 0;
        let (len_bytes, short_len) = match b1 & 0x7f {
            126 => (2, None),
            127 => (8, None),
            n => (0, Some(n as usize)),
        };
        let header_len = 2 + len_bytes + if masked { 4 } else { 0 };
        if raw.len() < header_len {
            return Ok(None);
        }
        let payload_len = match short_len {
            Some(n) => n,
            None => {
                let mut be = [0u8; 8];
                be[8 - len_bytes..].copy_from_slice(&raw[2..2 + len_bytes]);
                usize::try_from(u64::from_be_bytes(be))
                    .map_err(|_| invalid("frame length overflows usize".to_string()))?
            }
        };
        Ok(Some(Self {
            fin: b0 & 0x80 != 0,
            rsv1: b0 & 0x40 != 0,
            opcode: b0 & 0x0f,
            masked,
            header_len,
            payload_len,
        }))
    }
}

fn push_payload_len(out: &mut Vec<u8>, len: usize) {
    if len < 126 {
        out.push(len as u8);
    } else if let Ok(len16) = u16::try_from(len) {
        out.push(126);
        out.extend_from_slice(&len16.to_be_bytes());
    } else {
        out.push(127);
        out.extend_from_slice(&(len as u64).to_be_bytes());
    }
}

/// Inflates `input` onto the end of `out`, failing once `out` would exceed `limit` bytes.
fn inflate_append(
    d: &mut Decompress,
    mut input: &[u8],
    out: &mut Vec<u8>,
    limit: usize,
) -> io::Result<()> {
    loop {
        if out.len() == out.capacity() {
            if out.len() >= limit {
                return Err(invalid(format!(
                    "inflated message exceeds max_frame_size ({limit} bytes left)"
                )));
            }
            let grow = (input.len() * 4)
                .clamp(4096, 1 << 20)
                .min(limit + 1 - out.len());
            out.reserve(grow);
        }
        let (in_before, out_before) = (d.total_in(), d.total_out());
        let status = d
            .decompress_vec(input, out, FlushDecompress::Sync)
            .map_err(|e| invalid(format!("permessage-deflate inflate failed: {e}")))?;
        let consumed = (d.total_in() - in_before) as usize;
        let produced = d.total_out() - out_before;
        input = &input[consumed..];
        if out.len() > limit {
            return Err(invalid(format!(
                "inflated message exceeds max_frame_size ({limit} bytes left)"
            )));
        }
        if status == Status::StreamEnd {
            // RFC 7692 §7.2.3.3: a block with BFINAL=1 ends the stream; the next message starts
            // a fresh one.
            d.reset(false);
        }
        let output_full = out.len() == out.capacity();
        if input.is_empty() && !output_full {
            return Ok(());
        }
        if consumed == 0 && produced == 0 && !output_full && status != Status::StreamEnd {
            return Err(invalid(
                "permessage-deflate inflate made no progress on a corrupt stream".to_string(),
            ));
        }
    }
}

fn find_head_end(raw: &[u8]) -> Option<usize> {
    raw.windows(4).position(|w| w == b"\r\n\r\n").map(|p| p + 4)
}

/// True for a `101` response whose `Sec-WebSocket-Extensions` accepts `permessage-deflate`.
fn response_accepts_deflate(head: &[u8]) -> bool {
    let text = String::from_utf8_lossy(head);
    let mut lines = text.split("\r\n");
    let switching = lines
        .next()
        .and_then(|status| status.split_whitespace().nth(1))
        == Some("101");
    switching
        && lines.any(|line| {
            line.split_once(':').is_some_and(|(name, value)| {
                name.trim().eq_ignore_ascii_case("sec-websocket-extensions")
                    && value.split(',').any(|ext| {
                        ext.split(';').next().is_some_and(|token| {
                            token.trim().eq_ignore_ascii_case("permessage-deflate")
                        })
                    })
            })
        })
}

fn invalid(msg: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg)
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::{Compress, Compression, FlushCompress};

    #[test]
    fn upgrade_response_detection_requires_101_and_the_deflate_token() {
        assert!(response_accepts_deflate(
            b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nsec-websocket-extensions: permessage-deflate; client_no_context_takeover\r\n\r\n"
        ));
        assert!(!response_accepts_deflate(
            b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n\r\n"
        ));
        assert!(!response_accepts_deflate(
            b"HTTP/1.1 426 Upgrade Required\r\nSec-WebSocket-Extensions: permessage-deflate\r\n\r\n"
        ));
        assert!(!response_accepts_deflate(
            b"HTTP/1.1 101 Switching Protocols\r\nSec-WebSocket-Extensions: x-webkit-deflate-frame\r\n\r\n"
        ));
    }

    #[test]
    fn inflate_rejects_a_deflate_bomb_beyond_the_limit() {
        let mut c = Compress::new(Compression::best(), false);
        let zeros = vec![0u8; 4 * 1024 * 1024];
        let mut bomb = Vec::with_capacity(16 * 1024);
        c.compress_vec(&zeros, &mut bomb, FlushCompress::Sync)
            .unwrap();
        assert!(bomb.len() < 16 * 1024, "expected a high compression ratio");

        let mut out = Vec::new();
        let err = inflate_append(&mut Decompress::new(false), &bomb, &mut out, 64 * 1024)
            .expect_err("4 MiB of output must exceed a 64 KiB limit");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(out.capacity() <= 64 * 1024 + 1 + (1 << 20));
    }
}
