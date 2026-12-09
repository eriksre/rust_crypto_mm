#!/usr/bin/env python3
"""Minimal zero-dependency Python 3 stdlib async RFC-6455 WebSocket + HTTP probe helper."""
from __future__ import annotations

import asyncio
import base64
import gzip
import json
import os
import socket
import ssl
import struct
import time
import urllib.error
import urllib.parse
import urllib.request
import zlib
from dataclasses import dataclass, field
from typing import Any, Callable


def utc_iso() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def quantile(vals: list[float], q: float) -> float | None:
    if not vals:
        return None
    s = sorted(vals)
    idx = min(len(s) - 1, max(0, int(round(q * (len(s) - 1)))))
    return round(s[idx], 3)


def stats_summary(vals: list[float]) -> dict[str, Any]:
    if not vals:
        return {"n": 0}
    s = sorted(vals)
    return {
        "n": len(s),
        "min": round(s[0], 3),
        "p50": quantile(s, 0.50),
        "p95": quantile(s, 0.95),
        "max": round(s[-1], 3),
    }


def http_json(
    url: str,
    method: str = "GET",
    body: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    timeout: float = 10.0,
) -> dict[str, Any]:
    """Perform a single HTTP/HTTPS request returning timing, status, headers, and parsed JSON or error."""
    req_headers = {
        "User-Agent": "rust-crypto-mm-probe/1.0",
        "Accept": "application/json",
        "Accept-Encoding": "gzip",
    }
    if headers:
        req_headers.update(headers)
    data = None
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        req_headers.setdefault("Content-Type", "application/json")

    req = urllib.request.Request(url, data=data, headers=req_headers, method=method)
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            dt_ms = (time.perf_counter() - t0) * 1000.0
            enc = (resp.headers.get("Content-Encoding") or "").lower()
            if enc == "gzip":
                raw = gzip.decompress(raw)
            text = raw.decode("utf-8", errors="replace")
            try:
                parsed = json.loads(text)
            except Exception:
                parsed = None
            rl_headers = {
                k.lower(): v
                for k, v in resp.headers.items()
                if any(
                    tok in k.lower()
                    for tok in (
                        "rate",
                        "limit",
                        "remain",
                        "weight",
                        "retry",
                        "cf-",
                        "x-amz-cf",
                        "server",
                        "via",
                        "x-cache",
                    )
                )
            }
            return {
                "ok": True,
                "url": url,
                "status": resp.status,
                "rtt_ms": round(dt_ms, 2),
                "bytes": len(raw),
                "headers": rl_headers,
                "json": parsed,
                "text_preview": text[:300] if parsed is None else None,
            }
    except urllib.error.HTTPError as e:
        dt_ms = (time.perf_counter() - t0) * 1000.0
        try:
            err_body = e.read()[:400].decode("utf-8", errors="replace")
        except Exception:
            err_body = ""
        return {
            "ok": False,
            "url": url,
            "status": e.code,
            "rtt_ms": round(dt_ms, 2),
            "error": f"HTTP {e.code}: {e.reason}",
            "body_preview": err_body,
            "headers": {k.lower(): v for k, v in (e.headers.items() if e.headers else [])},
        }
    except Exception as e:
        dt_ms = (time.perf_counter() - t0) * 1000.0
        return {
            "ok": False,
            "url": url,
            "status": None,
            "rtt_ms": round(dt_ms, 2),
            "error": f"{type(e).__name__}: {e}",
        }


class SimpleAsyncWS:
    """Pure-stdlib asyncio RFC-6455 WebSocket client (supports text, binary, ping/pong, fragments)."""

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        self.reader = reader
        self.writer = writer
        self.closed = False

    @classmethod
    async def connect(
        cls,
        url: str,
        timeout: float = 10.0,
        extra_headers: dict[str, str] | None = None,
    ) -> tuple["SimpleAsyncWS", dict[str, Any]]:
        parsed = urllib.parse.urlparse(url)
        use_tls = parsed.scheme == "wss"
        host = parsed.hostname
        if not host:
            raise ValueError(f"Invalid WS URL: {url}")
        port = parsed.port or (443 if use_tls else 80)
        path = parsed.path or "/"
        if parsed.query:
            path = f"{path}?{parsed.query}"

        ssl_ctx = ssl.create_default_context() if use_tls else None
        t0 = time.perf_counter()
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port, ssl=ssl_ctx, server_hostname=host if use_tls else None, limit=8 * 1024 * 1024),
            timeout=timeout,
        )
        t_conn = time.perf_counter()
        sock = writer.get_extra_info("socket")
        peer = writer.get_extra_info("peername")
        if sock is not None:
            try:
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except OSError:
                pass

        key = base64.b64encode(os.urandom(16)).decode("ascii")
        host_hdr = host if (use_tls and port == 443) or (not use_tls and port == 80) else f"{host}:{port}"
        hdrs = [
            f"GET {path} HTTP/1.1",
            f"Host: {host_hdr}",
            "Upgrade: websocket",
            "Connection: Upgrade",
            f"Sec-WebSocket-Key: {key}",
            "Sec-WebSocket-Version: 13",
            "User-Agent: rust-crypto-mm-probe/1.0",
        ]
        if extra_headers:
            for k, v in extra_headers.items():
                hdrs.append(f"{k}: {v}")
        req = ("\r\n".join(hdrs) + "\r\n\r\n").encode("ascii")
        writer.write(req)
        await asyncio.wait_for(writer.drain(), timeout=timeout)

        raw_hdr = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=timeout)
        t_up = time.perf_counter()
        lines = raw_hdr.decode("latin1").split("\r\n")
        status_line = lines[0] if lines else ""
        parts = status_line.split(" ", 2)
        status_code = int(parts[1]) if len(parts) >= 2 and parts[1].isdigit() else 0
        resp_headers: dict[str, str] = {}
        for line in lines[1:]:
            if ":" in line:
                k, v = line.split(":", 1)
                resp_headers[k.strip().lower()] = v.strip()

        meta = {
            "url": url,
            "peer": f"{peer[0]}:{peer[1]}" if peer else None,
            "tcp_tls_ms": round((t_conn - t0) * 1000.0, 2),
            "ws_upgrade_ms": round((t_up - t_conn) * 1000.0, 2),
            "total_connect_ms": round((t_up - t0) * 1000.0, 2),
            "http_status": status_code,
            "status_line": status_line,
            "headers": {
                k: v
                for k, v in resp_headers.items()
                if any(tok in k for tok in ("server", "via", "cf-", "x-amz", "rate", "limit", "sec-websocket"))
            },
        }
        if status_code != 101:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass
            raise RuntimeError(f"WS upgrade failed ({status_line}) meta={meta}")
        return cls(reader, writer), meta

    async def _send_frame(self, opcode: int, payload: bytes) -> None:
        mask_key = os.urandom(4)
        length = len(payload)
        header = bytearray()
        header.append(0x80 | (opcode & 0x0F))
        if length < 126:
            header.append(0x80 | length)
        elif length < 65536:
            header.append(0x80 | 126)
            header.extend(struct.pack("!H", length))
        else:
            header.append(0x80 | 127)
            header.extend(struct.pack("!Q", length))
        header.extend(mask_key)
        masked = bytes(b ^ mask_key[i & 3] for i, b in enumerate(payload))
        self.writer.write(bytes(header) + masked)
        await self.writer.drain()

    async def send_text(self, text: str) -> None:
        await self._send_frame(0x1, text.encode("utf-8"))

    async def send_pong(self, payload: bytes = b"") -> None:
        await self._send_frame(0xA, payload)

    async def send_ping(self, payload: bytes = b"") -> None:
        await self._send_frame(0x9, payload)

    async def recv(self, timeout: float = 5.0) -> tuple[int, bytes] | None:
        """Read one complete WS message (reassembling fragments, auto-replying to Ping).
        Returns (opcode, payload) where opcode is 1 (text) or 2 (binary), or None on Close/EOF.
        """
        chunks: list[bytes] = []
        msg_opcode: int | None = None
        while True:
            try:
                hdr2 = await asyncio.wait_for(self.reader.readexactly(2), timeout=timeout)
            except asyncio.IncompleteReadError:
                self.closed = True
                return None
            b1, b2 = hdr2[0], hdr2[1]
            fin = (b1 & 0x80) != 0
            opcode = b1 & 0x0F
            masked = (b2 & 0x80) != 0
            length = b2 & 0x7F
            if length == 126:
                ext = await asyncio.wait_for(self.reader.readexactly(2), timeout=timeout)
                length = struct.unpack("!H", ext)[0]
            elif length == 127:
                ext = await asyncio.wait_for(self.reader.readexactly(8), timeout=timeout)
                length = struct.unpack("!Q", ext)[0]
            mask_key = await asyncio.wait_for(self.reader.readexactly(4), timeout=timeout) if masked else None
            payload = await asyncio.wait_for(self.reader.readexactly(length), timeout=timeout) if length > 0 else b""
            if mask_key is not None:
                payload = bytes(b ^ mask_key[i & 3] for i, b in enumerate(payload))

            if opcode == 0x8:  # Close
                self.closed = True
                return None
            if opcode == 0x9:  # Ping
                await self.send_pong(payload)
                continue
            if opcode == 0xA:  # Pong
                continue
            if opcode in (0x1, 0x2):
                msg_opcode = opcode
                chunks = [payload]
            elif opcode == 0x0:  # Continuation
                chunks.append(payload)
            else:
                continue

            if fin and msg_opcode is not None:
                return msg_opcode, b"".join(chunks)

    async def close(self) -> None:
        if not self.closed:
            self.closed = True
            try:
                await self._send_frame(0x8, b"")
            except Exception:
                pass
        self.writer.close()
        try:
            await self.writer.wait_closed()
        except Exception:
            pass


def decode_ws_payload(opcode: int, payload: bytes) -> str:
    """Decode text or binary (UTF-8 or gzip/deflate) WebSocket payload to string."""
    if opcode == 2:
        if payload[:2] == b"\x1f\x8b":
            return gzip.decompress(payload).decode("utf-8", errors="replace")
        try:
            return payload.decode("utf-8")
        except UnicodeDecodeError:
            try:
                return zlib.decompress(payload, -zlib.MAX_WBITS).decode("utf-8", errors="replace")
            except Exception:
                return payload.decode("utf-8", errors="replace")
    return payload.decode("utf-8", errors="replace")


async def capture_ws_stream(
    name: str,
    url: str,
    sub_messages: list[str],
    duration_s: float = 12.0,
    on_frame: Callable[[str, int, float, SimpleAsyncWS], Any] | None = None,
    extra_headers: dict[str, str] | None = None,
    sample_limit: int = 8,
) -> dict[str, Any]:
    """Connect to WS, send subscribe frames, capture for duration_s, return structured telemetry."""
    res: dict[str, Any] = {
        "name": name,
        "url": url,
        "captured_utc": utc_iso(),
        "duration_target_s": duration_s,
    }
    try:
        ws, meta = await SimpleAsyncWS.connect(url, timeout=10.0, extra_headers=extra_headers)
    except Exception as e:
        res["ok"] = False
        res["error"] = str(e)
        return res

    res["ok"] = True
    res["connect"] = meta
    try:
        for msg in sub_messages:
            await ws.send_text(msg)
        t_start = time.perf_counter()
        t_first: float | None = None
        frames = 0
        total_bytes = 0
        opcodes: dict[str, int] = {}
        samples: list[dict[str, Any]] = []
        custom_records: list[Any] = []

        while True:
            rem = duration_s - (time.perf_counter() - t_start)
            if rem <= 0:
                break
            try:
                item = await ws.recv(timeout=min(rem, 3.0))
            except asyncio.TimeoutError:
                continue
            if item is None:
                res["closed_early"] = True
                break
            now_wall_ms = time.time() * 1000.0
            if t_first is None:
                t_first = (time.perf_counter() - t_start) * 1000.0
            op, payload = item
            frames += 1
            total_bytes += len(payload)
            op_key = "text" if op == 1 else "binary"
            opcodes[op_key] = opcodes.get(op_key, 0) + 1
            txt = decode_ws_payload(op, payload)

            if len(samples) < sample_limit:
                samples.append(
                    {
                        "idx": frames,
                        "opcode": op_key,
                        "bytes": len(payload),
                        "wall_ms": round(now_wall_ms, 1),
                        "raw": txt[:900],
                    }
                )
            if on_frame is not None:
                out = on_frame(txt, op, now_wall_ms, ws)
                if asyncio.iscoroutine(out):
                    out = await out
                if out is not None:
                    custom_records.append(out)

        elapsed = max(0.001, time.perf_counter() - t_start)
        res["elapsed_s"] = round(elapsed, 2)
        res["first_msg_ms"] = round(t_first, 2) if t_first is not None else None
        res["frames"] = frames
        res["hz"] = round(frames / elapsed, 2)
        res["bytes_per_sec"] = round(total_bytes / elapsed, 1)
        res["opcodes"] = opcodes
        res["samples"] = samples
        res["custom_count"] = len(custom_records)
        res["_custom_records"] = custom_records
    except Exception as e:
        res["runtime_error"] = f"{type(e).__name__}: {e}"
    finally:
        await ws.close()
    return res
