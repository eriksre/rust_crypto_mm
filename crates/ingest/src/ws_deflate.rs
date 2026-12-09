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
/// Buffers a large message grew past this are shrunk back once drained (as `racer.rs` does for its
/// gunzip buffer), so one big snapshot does not pin its peak size for the socket's lifetime.
const MAX_RETAINED_BUF_BYTES: usize = 256 * 1024;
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
    /// Bytes read from `inner`; `raw[raw_pos..]` does not yet form a complete frame.
    raw: Vec<u8>,
    /// Read cursor into `raw`: consuming a frame advances it instead of shifting the tail down.
    raw_pos: usize,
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
            raw_pos: 0,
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

    /// Marks `n` buffered bytes as consumed; a fully drained buffer is reset (and shrunk).
    fn consume(&mut self, n: usize) {
        self.raw_pos += n;
        if self.raw_pos == self.raw.len() {
            self.raw_pos = 0;
            shrink_buf(&mut self.raw);
        }
    }

    /// Moves an unconsumed tail that is no larger than the consumed head to the front, so `raw`
    /// stays within twice the largest pending frame while each byte is moved O(1) times.
    fn compact_raw(&mut self) {
        if self.raw_pos > 0 && self.raw_pos >= self.raw.len() - self.raw_pos {
            self.raw.copy_within(self.raw_pos.., 0);
            self.raw.truncate(self.raw.len() - self.raw_pos);
            self.raw_pos = 0;
        }
    }

    /// Moves as much of `raw` into `out` as currently possible. Returns `false` when more input
    /// is needed before anything else can be produced.
    fn process(&mut self) -> io::Result<bool> {
        match self.phase {
            Phase::HttpResponse => {
                let pending = &self.raw[self.raw_pos..];
                let Some(end) = find_head_end(pending) else {
                    if pending.len() > MAX_HTTP_HEAD_BYTES {
                        return Err(invalid(format!(
                            "HTTP upgrade response head exceeds {MAX_HTTP_HEAD_BYTES} bytes"
                        )));
                    }
                    return Ok(false);
                };
                // The terminator can arrive in the read that carries the head past the limit.
                if end > MAX_HTTP_HEAD_BYTES {
                    return Err(invalid(format!(
                        "HTTP upgrade response head of {end} bytes exceeds {MAX_HTTP_HEAD_BYTES} bytes"
                    )));
                }
                let accepted = response_accepts_deflate(&pending[..end]);
                debug!(accepted, "WS permessage-deflate offer answered");
                self.phase = if accepted {
                    Phase::Inflating
                } else {
                    Phase::Passthrough
                };
                self.out.extend_from_slice(&pending[..end]);
                self.consume(end);
                Ok(true)
            }
            Phase::Passthrough => {
                let pending = self.raw.len() - self.raw_pos;
                if pending == 0 {
                    return Ok(false);
                }
                self.out.extend_from_slice(&self.raw[self.raw_pos..]);
                self.consume(pending);
                Ok(true)
            }
            Phase::Inflating => self.process_frame(),
        }
    }

    fn process_frame(&mut self) -> io::Result<bool> {
        let pending = &self.raw[self.raw_pos..];
        let Some(frame) = FrameHeader::parse(pending)? else {
            return Ok(false);
        };
        if frame.payload_len > self.max_message_bytes {
            return Err(invalid(format!(
                "server frame payload of {} bytes exceeds max_frame_size ({} bytes)",
                frame.payload_len, self.max_message_bytes
            )));
        }
        let total = frame
            .header_len
            .checked_add(frame.payload_len)
            .ok_or_else(|| invalid("frame length overflows usize".to_string()))?;
        if pending.len() < total {
            return Ok(false);
        }

        // RFC 7692 §6.1: only a message's first frame may carry RSV1, and a new data message
        // cannot start inside a fragmented one.
        if frame.opcode == OPCODE_CONTINUATION && frame.rsv1 {
            return Err(invalid(
                "RSV1 set on a continuation frame (RFC 7692 §6.1)".to_string(),
            ));
        }
        if (frame.opcode == OPCODE_TEXT || frame.opcode == OPCODE_BINARY)
            && self.in_compressed_message
        {
            return Err(invalid(
                "new data frame inside a fragmented compressed message".to_string(),
            ));
        }

        let compressed = match frame.opcode {
            OPCODE_TEXT | OPCODE_BINARY => frame.rsv1,
            OPCODE_CONTINUATION => self.in_compressed_message,
            // Control frames are never compressed (RFC 7692 §6.1); tungstenite rejects RSV1 on them.
            _ => false,
        };
        if !compressed {
            self.out.extend_from_slice(&pending[..total]);
            self.consume(total);
            return Ok(true);
        }
        if frame.masked {
            return Err(invalid("server sent a masked frame".to_string()));
        }
        if frame.opcode != OPCODE_CONTINUATION {
            self.message_bytes = 0;
        }

        let first_byte = pending[0];
        self.inflated.clear();
        let limit = self.max_message_bytes.saturating_sub(self.message_bytes);
        inflate_append(
            &mut self.inflater,
            &pending[frame.header_len..total],
            &mut self.inflated,
            limit,
        )?;
        if frame.fin {
            inflate_append(&mut self.inflater, &DEFLATE_TAIL, &mut self.inflated, limit)?;
        }
        self.message_bytes += self.inflated.len();
        self.in_compressed_message = !frame.fin;

        // Same FIN and opcode, RSV1 cleared, unmasked, new length.
        self.out.push(first_byte & !0x40);
        push_payload_len(&mut self.out, self.inflated.len());
        self.out.extend_from_slice(&self.inflated);
        shrink_buf(&mut self.inflated);
        self.consume(total);
        Ok(true)
    }

    /// Appends one read from `inner` to `raw` without zero-filling the spare capacity first.
    fn poll_fill_raw(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<usize>> {
        self.compact_raw();
        self.raw.reserve(READ_CHUNK_BYTES);
        let len = self.raw.len();
        let spare = self.raw.spare_capacity_mut();
        let mut read_buf = ReadBuf::uninit(&mut spare[..READ_CHUNK_BYTES]);
        let base = read_buf.filled().as_ptr();
        let polled = Pin::new(&mut self.inner).poll_read(cx, &mut read_buf);
        let filled = read_buf.filled();
        // `ReadBuf` only lets a reader mark bytes filled after initializing them; this guards
        // against a reader that swapped in a different buffer (as tokio's own `read_buf` does).
        assert_eq!(base, filled.as_ptr(), "AsyncRead swapped the ReadBuf");
        let n = filled.len();
        // SAFETY: the first `n` spare bytes were initialized by the read (see above), and
        // `n <= READ_CHUNK_BYTES <= spare capacity`.
        unsafe { self.raw.set_len(len + n) };
        polled.map_ok(|()| n)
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
                    this.out_pos = 0;
                    shrink_buf(&mut this.out);
                }
                return Poll::Ready(Ok(()));
            }
            if this.process()? {
                continue;
            }
            // Extension declined and nothing left buffered: no rewriting, read straight through.
            if matches!(this.phase, Phase::Passthrough) {
                return Pin::new(&mut this.inner).poll_read(cx, buf);
            }

            match this.poll_fill_raw(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
                Poll::Ready(Ok(0)) => {
                    let pending = this.raw.len() - this.raw_pos;
                    if pending == 0 {
                        return Poll::Ready(Ok(()));
                    }
                    return Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        format!("connection closed with {pending} bytes of an incomplete frame"),
                    )));
                }
                Poll::Ready(Ok(_)) => {}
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

/// Clears `buf`, releasing capacity beyond [`MAX_RETAINED_BUF_BYTES`].
fn shrink_buf(buf: &mut Vec<u8>) {
    buf.clear();
    if buf.capacity() > MAX_RETAINED_BUF_BYTES {
        buf.shrink_to(MAX_RETAINED_BUF_BYTES);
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
///
/// Output exactly `limit` bytes long is valid. Growth stops at `limit + 1` bytes of capacity, so
/// an inflater with more to give always gets room for the one byte that proves the overflow.
fn inflate_append(
    d: &mut Decompress,
    mut input: &[u8],
    out: &mut Vec<u8>,
    limit: usize,
) -> io::Result<()> {
    let exceeded = || {
        invalid(format!(
            "inflated message exceeds max_frame_size ({limit} bytes left)"
        ))
    };
    if out.len() > limit {
        return Err(exceeded());
    }
    loop {
        if out.len() == out.capacity() {
            // `out.len() <= limit` (checked on entry and after every inflate), so headroom >= 1.
            let headroom = (limit - out.len()).saturating_add(1);
            let grow = input
                .len()
                .saturating_mul(4)
                .clamp(4096, 1 << 20)
                .min(headroom);
            out.reserve_exact(grow);
        }
        let (in_before, out_before) = (d.total_in(), d.total_out());
        let status = d
            .decompress_vec(input, out, FlushDecompress::Sync)
            .map_err(|e| invalid(format!("permessage-deflate inflate failed: {e}")))?;
        let consumed = (d.total_in() - in_before) as usize;
        let produced = d.total_out() - out_before;
        input = &input[consumed..];
        if out.len() > limit {
            return Err(exceeded());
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
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    const ACCEPT_101: &[u8] = b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nSec-WebSocket-Extensions: permessage-deflate\r\n\r\n";

    /// Unmasked server frame.
    fn server_frame(fin: bool, rsv1: bool, opcode: u8, payload: &[u8]) -> Vec<u8> {
        let mut f = vec![(u8::from(fin) << 7) | (u8::from(rsv1) << 6) | opcode];
        push_payload_len(&mut f, payload.len());
        f.extend_from_slice(payload);
        f
    }

    /// RFC 7692 message compression with context takeover: sync flush, strip `00 00 ff ff`.
    fn deflate_message(c: &mut Compress, msg: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(msg.len() + 64);
        let before = c.total_in();
        while (c.total_in() - before) < msg.len() as u64 || !out.ends_with(&DEFLATE_TAIL) {
            out.reserve(msg.len() / 2 + 256);
            let consumed = (c.total_in() - before) as usize;
            c.compress_vec(&msg[consumed..], &mut out, FlushCompress::Sync)
                .unwrap();
        }
        out.truncate(out.len() - DEFLATE_TAIL.len());
        out
    }

    async fn transport_pair(max_message_bytes: usize) -> (DeflateTransport, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (server, _) = listener.accept().await.unwrap();
        let transport = DeflateTransport::new(WsTransport::Plain(client), max_message_bytes);
        (transport, server)
    }

    /// Everything the transport hands the WebSocket parser until the server closes.
    async fn read_to_end(t: &mut DeflateTransport) -> io::Result<Vec<u8>> {
        let mut out = Vec::new();
        let mut buf = [0u8; 4096];
        loop {
            let n = t.read(&mut buf).await?;
            if n == 0 {
                return Ok(out);
            }
            out.extend_from_slice(&buf[..n]);
        }
    }

    /// Writes `wire` from a separate task (it may exceed the socket buffers), then closes.
    fn write_and_close(mut server: TcpStream, wire: Vec<u8>) {
        tokio::spawn(async move {
            // The reader may fail the stream early and drop its end.
            let _ = server.write_all(&wire).await;
        });
    }

    /// Serves `wire`, closes, and returns what the transport produced.
    async fn serve(wire: &[u8], max_message_bytes: usize) -> io::Result<Vec<u8>> {
        let (mut t, server) = transport_pair(max_message_bytes).await;
        write_and_close(server, wire.to_vec());
        read_to_end(&mut t).await
    }

    #[tokio::test]
    async fn a_message_inflating_to_exactly_max_frame_size_is_accepted_and_one_byte_more_is_not() {
        const MAX: usize = 4096;
        let pattern = |len: usize| -> Vec<u8> { (0..len).map(|i| b'a' + (i % 26) as u8).collect() };
        let small = br#"{"type":"connected"}"#;
        let exact = pattern(MAX);

        // The small first message leaves the inflate buffer's capacity at exactly MAX, so the
        // exact-size message fills it to the brim before the trailing empty block is flushed.
        let mut c = Compress::new(Compression::default(), false);
        let mut wire = ACCEPT_101.to_vec();
        wire.extend(server_frame(
            true,
            true,
            OPCODE_TEXT,
            &deflate_message(&mut c, small),
        ));
        wire.extend(server_frame(
            true,
            true,
            OPCODE_BINARY,
            &deflate_message(&mut c, &exact),
        ));
        let got = serve(&wire, MAX)
            .await
            .expect("a message of exactly max_frame_size is valid");
        let mut expected = ACCEPT_101.to_vec();
        expected.extend(server_frame(true, false, OPCODE_TEXT, small));
        expected.extend(server_frame(true, false, OPCODE_BINARY, &exact));
        assert_eq!(got, expected);

        let mut c = Compress::new(Compression::default(), false);
        let mut wire = ACCEPT_101.to_vec();
        wire.extend(server_frame(
            true,
            true,
            OPCODE_BINARY,
            &deflate_message(&mut c, &pattern(MAX + 1)),
        ));
        let err = serve(&wire, MAX)
            .await
            .expect_err("max_frame_size + 1 bytes must be rejected");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData, "{err}");
    }

    #[test]
    fn inflate_accepts_output_of_exactly_the_limit_into_a_full_buffer() {
        let msg = vec![7u8; 1000];
        let mut c = Compress::new(Compression::default(), false);
        let z = deflate_message(&mut c, &msg);
        let mut d = Decompress::new(false);
        let mut out = Vec::with_capacity(msg.len());
        inflate_append(&mut d, &z, &mut out, msg.len()).expect("exact limit");
        inflate_append(&mut d, &DEFLATE_TAIL, &mut out, msg.len()).expect("tail flush");
        assert_eq!(out, msg);
    }

    #[tokio::test]
    async fn rsv1_on_a_continuation_or_a_data_frame_inside_a_compressed_message_is_rejected() {
        let mut c = Compress::new(Compression::default(), false);
        let z = deflate_message(&mut c, br#"{"type":"subscribed","contents":{"bids":[]}}"#);
        let (z1, z2) = z.split_at(z.len() / 2);

        let mut wire = ACCEPT_101.to_vec();
        wire.extend(server_frame(false, true, OPCODE_TEXT, z1));
        wire.extend(server_frame(true, true, OPCODE_CONTINUATION, z2));
        let err = serve(&wire, 1 << 20)
            .await
            .expect_err("RSV1 is only valid on a message's first frame");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(err.to_string().contains("continuation"), "{err}");

        let mut wire = ACCEPT_101.to_vec();
        wire.extend(server_frame(false, true, OPCODE_TEXT, z1));
        wire.extend(server_frame(true, false, OPCODE_TEXT, b"{}"));
        let err = serve(&wire, 1 << 20)
            .await
            .expect_err("a data frame cannot interrupt a fragmented compressed message");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(err.to_string().contains("fragmented"), "{err}");
    }

    #[tokio::test]
    async fn an_oversized_upgrade_head_split_across_two_reads_is_rejected() {
        let pad = "a".repeat(10 * 1024);
        let first =
            format!("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nX-Pad-1: {pad}\r\n");
        let second =
            format!("X-Pad-2: {pad}\r\nSec-WebSocket-Extensions: permessage-deflate\r\n\r\n");
        // Each read alone is within the limit; the head is not.
        assert!(first.len() < MAX_HTTP_HEAD_BYTES && second.len() < MAX_HTTP_HEAD_BYTES);
        assert!(first.len() + second.len() > MAX_HTTP_HEAD_BYTES);

        let (mut t, mut server) = transport_pair(1 << 20).await;
        let reader = tokio::spawn(async move { read_to_end(&mut t).await });
        server.write_all(first.as_bytes()).await.unwrap();
        // Let the transport take the first part in its own read before the terminator arrives.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        server.write_all(second.as_bytes()).await.unwrap();
        drop(server);
        let err = reader
            .await
            .unwrap()
            .expect_err("a head over MAX_HTTP_HEAD_BYTES must fail however it is split");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    #[tokio::test]
    async fn many_frames_round_trip_and_a_large_message_does_not_pin_its_buffers() {
        // Incompressible bytes, so the large message is large on the wire as well as inflated.
        let mut x: u64 = 0x9e37_79b9_7f4a_7c15;
        let big: Vec<u8> = (0..2 * 1024 * 1024)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                x as u8
            })
            .collect();

        let mut c = Compress::new(Compression::fast(), false);
        let mut wire = ACCEPT_101.to_vec();
        let mut expected = ACCEPT_101.to_vec();
        for i in 0..300 {
            let msg = format!(r#"{{"type":"channel_data","message_id":{i},"contents":{{}}}}"#);
            if i % 50 == 0 {
                // Uncompressed messages stay legal after negotiation.
                wire.extend(server_frame(true, false, OPCODE_TEXT, msg.as_bytes()));
            } else {
                wire.extend(server_frame(
                    true,
                    true,
                    OPCODE_TEXT,
                    &deflate_message(&mut c, msg.as_bytes()),
                ));
            }
            expected.extend(server_frame(true, false, OPCODE_TEXT, msg.as_bytes()));
            if i == 150 {
                wire.extend(server_frame(
                    true,
                    true,
                    OPCODE_BINARY,
                    &deflate_message(&mut c, &big),
                ));
                expected.extend(server_frame(true, false, OPCODE_BINARY, &big));
            }
        }

        let (mut t, server) = transport_pair(8 * 1024 * 1024).await;
        write_and_close(server, wire);
        let got = read_to_end(&mut t).await.expect("valid stream");
        assert!(
            got == expected,
            "rewritten stream differs from the expected frames"
        );
        for (name, cap) in [
            ("raw", t.raw.capacity()),
            ("out", t.out.capacity()),
            ("inflated", t.inflated.capacity()),
        ] {
            assert!(
                cap <= MAX_RETAINED_BUF_BYTES,
                "{name} kept {cap} bytes of capacity after a 2 MiB message"
            );
        }
    }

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
