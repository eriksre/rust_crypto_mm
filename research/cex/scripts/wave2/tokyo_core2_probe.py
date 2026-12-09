#!/usr/bin/env python3
"""
Wave 2A Tokyo EC2 Core-2 Probe — 100% pure Python 3.12 stdlib (no external deps).
Pinned strictly to CPU 2 via `taskset -c 2` (NEVER touches core 1 mm-recorder).
1. GRVT: DNS/IP/CDN/AWS-CIDR check, TCP/TLS/REST RTT (dynamic uncached book/ticker/trade +
   trades create_order with & without dummy auth headers), WS connect + RFC6455 Ping/Pong RTT
   + live BTC book/trade stream PTP exch_ts -> wire_recv one-way delta.
2. Hyperliquid 30s stability check: api.hyperliquid.xyz vs api-ui.hyperliquid.xyz vs api2.hyperliquid.xyz
   (persistent WS {"method":"ping"} + HTTP keep-alive POST /info every 1s for 30s).
"""

import base64
import concurrent.futures
import ipaddress
import json
import os
import socket
import ssl
import statistics
import struct
import time
import urllib.request
from datetime import datetime, timezone
from urllib.parse import urlparse


def pct(vals, p):
    if not vals:
        return None
    s = sorted(vals)
    idx = min(len(s) - 1, max(0, int(round((p / 100.0) * (len(s) - 1)))))
    return round(s[idx], 3)


def summarize(vals):
    if not vals:
        return {"n": 0}
    return {
        "n": len(vals),
        "min": round(min(vals), 3),
        "p50": pct(vals, 50),
        "p95": pct(vals, 95),
        "p99": pct(vals, 99),
        "max": round(max(vals), 3),
        "mean": round(statistics.mean(vals), 3),
    }


def resolve_ips(host):
    try:
        infos = socket.getaddrinfo(host, 443, socket.AF_INET, socket.SOCK_STREAM)
        return sorted({info[4][0] for info in infos})
    except Exception as e:
        return [f"ERR:{e}"]


def load_aws_ranges():
    try:
        req = urllib.request.Request(
            "https://ip-ranges.amazonaws.com/ip-ranges.json",
            headers={"User-Agent": "wave2-probe/1.0"},
        )
        with urllib.request.urlopen(req, timeout=8) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        nets = []
        for p in data.get("prefixes", []):
            nets.append((ipaddress.ip_network(p["ip_prefix"]), p["region"], p["service"]))
        return nets
    except Exception:
        return []


def classify_ip(ip, aws_nets):
    try:
        addr = ipaddress.ip_address(ip)
    except Exception:
        return {"owner": "invalid"}
    cf_cidrs = [
        "104.16.0.0/13",
        "104.24.0.0/14",
        "172.64.0.0/13",
        "162.158.0.0/15",
        "188.114.96.0/20",
        "198.41.128.0/17",
        "108.162.192.0/18",
        "141.101.64.0/18",
        "190.93.240.0/20",
        "197.234.240.0/22",
        "131.0.72.0/22",
    ]
    for c in cf_cidrs:
        if addr in ipaddress.ip_network(c):
            return {"owner": "Cloudflare", "cidr": c}
    for net, region, service in aws_nets:
        if addr in net:
            return {"owner": "AWS", "region": region, "service": service, "cidr": str(net)}
    return {"owner": "other"}


def read_exact(sock, n, buf):
    while len(buf) < n:
        chunk = sock.recv(max(4096, n - len(buf)))
        if not chunk:
            raise EOFError("socket closed")
        buf.extend(chunk)
    out = bytes(buf[:n])
    del buf[:n]
    return out


class SimpleWSS:
    def __init__(self, url, timeout=8.0):
        u = urlparse(url)
        self.host = u.hostname
        self.port = u.port or 443
        self.path = u.path or "/"
        if u.query:
            self.path += "?" + u.query
        self.timeout = timeout
        self.buf = bytearray()
        self.sock = None
        self.ip = None
        self.tcp_ms = None
        self.tls_ms = None
        self.ws_upgrade_ms = None
        self.resp_headers = {}

    def connect(self):
        ips = resolve_ips(self.host)
        if not ips or ips[0].startswith("ERR:"):
            raise RuntimeError(f"DNS failed: {ips}")
        self.ip = ips[0]
        raw_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        raw_sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        raw_sock.settimeout(self.timeout)
        ctx = ssl.create_default_context()
        t0 = time.monotonic_ns()
        raw_sock.connect((self.ip, self.port))
        t1 = time.monotonic_ns()
        self.sock = ctx.wrap_socket(raw_sock, server_hostname=self.host)
        t2 = time.monotonic_ns()
        key = base64.b64encode(os.urandom(16)).decode("ascii")
        req = (
            f"GET {self.path} HTTP/1.1\r\n"
            f"Host: {self.host}\r\n"
            f"Upgrade: websocket\r\n"
            f"Connection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {key}\r\n"
            f"Sec-WebSocket-Version: 13\r\n"
            f"User-Agent: wave2-probe/1.0\r\n\r\n"
        ).encode("ascii")
        self.sock.sendall(req)
        while b"\r\n\r\n" not in self.buf:
            c = self.sock.recv(65536)
            if not c:
                raise EOFError("eof during ws handshake")
            self.buf.extend(c)
        t3 = time.monotonic_ns()
        sep = self.buf.index(b"\r\n\r\n")
        head = bytes(self.buf[:sep]).decode("latin1")
        del self.buf[: sep + 4]
        lines = head.split("\r\n")
        status_line = lines[0]
        for ln in lines[1:]:
            if ":" in ln:
                k, v = ln.split(":", 1)
                self.resp_headers[k.strip().lower()] = v.strip()
        if "101" not in status_line:
            raise RuntimeError(f"WS upgrade failed: {status_line} headers={self.resp_headers}")
        self.tcp_ms = round((t1 - t0) / 1e6, 3)
        self.tls_ms = round((t2 - t1) / 1e6, 3)
        self.ws_upgrade_ms = round((t3 - t2) / 1e6, 3)

    def _send_frame(self, opcode, payload: bytes):
        mask = os.urandom(4)
        n = len(payload)
        head = bytearray([0x80 | opcode])
        if n < 126:
            head.append(0x80 | n)
        elif n < 65536:
            head.append(0x80 | 126)
            head.extend(struct.pack("!H", n))
        else:
            head.append(0x80 | 127)
            head.extend(struct.pack("!Q", n))
        head.extend(mask)
        masked = bytes(b ^ mask[i & 3] for i, b in enumerate(payload))
        self.sock.sendall(bytes(head) + masked)

    def send_text(self, text: str):
        self._send_frame(0x1, text.encode("utf-8"))

    def send_ping(self, payload: bytes = b"ping"):
        self._send_frame(0x9, payload)

    def send_pong(self, payload: bytes = b""):
        self._send_frame(0xA, payload)

    def recv_frame(self, timeout=5.0):
        self.sock.settimeout(timeout)
        hdr = read_exact(self.sock, 2, self.buf)
        b1, b2 = hdr[0], hdr[1]
        opcode = b1 & 0x0F
        masked = (b2 & 0x80) != 0
        length = b2 & 0x7F
        if length == 126:
            length = struct.unpack("!H", read_exact(self.sock, 2, self.buf))[0]
        elif length == 127:
            length = struct.unpack("!Q", read_exact(self.sock, 8, self.buf))[0]
        mask = read_exact(self.sock, 4, self.buf) if masked else None
        payload = read_exact(self.sock, length, self.buf) if length > 0 else b""
        if masked and mask:
            payload = bytes(b ^ mask[i & 3] for i, b in enumerate(payload))
        return opcode, payload

    def close(self):
        try:
            self._send_frame(0x8, b"")
        except Exception:
            pass
        try:
            self.sock.close()
        except Exception:
            pass


def http11_keepalive_probe(host, method, path, body_bytes=b"", extra_headers=None, n_warm=8, timeout=8.0):
    ips = resolve_ips(host)
    if not ips or ips[0].startswith("ERR:"):
        return {"host": host, "error": f"dns_failed:{ips}"}
    ip = ips[0]
    ctx = ssl.create_default_context()
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    sock.settimeout(timeout)

    t0 = time.monotonic_ns()
    try:
        sock.connect((ip, 443))
        t1 = time.monotonic_ns()
        ssock = ctx.wrap_socket(sock, server_hostname=host)
        t2 = time.monotonic_ns()
    except Exception as e:
        try:
            sock.close()
        except Exception:
            pass
        return {"host": host, "ip": ip, "ips": ips, "error": f"connect_tls_err:{e}"}

    tcp_ms = (t1 - t0) / 1e6
    tls_ms = (t2 - t1) / 1e6

    hdrs = {
        "Host": host,
        "User-Agent": "wave2-verify/1.0",
        "Accept": "application/json",
        "Connection": "keep-alive",
    }
    if body_bytes:
        hdrs["Content-Type"] = "application/json"
        hdrs["Content-Length"] = str(len(body_bytes))
    if extra_headers:
        hdrs.update(extra_headers)

    req_head = f"{method} {path} HTTP/1.1\r\n" + "".join(f"{k}: {v}\r\n" for k, v in hdrs.items()) + "\r\n"
    req_raw = req_head.encode("ascii") + body_bytes

    def read_response(s):
        buf = bytearray()
        while b"\r\n\r\n" not in buf:
            chunk = s.recv(65536)
            if not chunk:
                raise EOFError("eof before headers")
            buf.extend(chunk)
        sep = buf.index(b"\r\n\r\n")
        head_bytes = bytes(buf[:sep])
        rest = bytearray(buf[sep + 4 :])
        lines = head_bytes.decode("latin1").split("\r\n")
        status_code = int(lines[0].split()[1])
        resp_hdrs = {}
        for line in lines[1:]:
            if ":" in line:
                k, v = line.split(":", 1)
                resp_hdrs[k.strip().lower()] = v.strip()

        if resp_hdrs.get("transfer-encoding", "").lower() == "chunked":
            body_out = bytearray()
            pos = 0
            while True:
                while b"\r\n" not in rest[pos:]:
                    chunk = s.recv(65536)
                    if not chunk:
                        raise EOFError("eof in chunked size")
                    rest.extend(chunk)
                rn = rest.index(b"\r\n", pos)
                size_hex = rest[pos:rn].split(b";")[0].strip()
                sz = int(size_hex, 16)
                pos = rn + 2
                if sz == 0:
                    while len(rest) - pos < 2:
                        chunk = s.recv(65536)
                        if not chunk:
                            break
                        rest.extend(chunk)
                    break
                while len(rest) - pos < sz + 2:
                    chunk = s.recv(65536)
                    if not chunk:
                        raise EOFError("eof in chunked body")
                    rest.extend(chunk)
                body_out.extend(rest[pos : pos + sz])
                pos += sz + 2
            return status_code, resp_hdrs, bytes(body_out)
        elif "content-length" in resp_hdrs:
            cl = int(resp_hdrs["content-length"])
            while len(rest) < cl:
                chunk = s.recv(65536)
                if not chunk:
                    raise EOFError("eof in cl body")
                rest.extend(chunk)
            return status_code, resp_hdrs, bytes(rest[:cl])
        else:
            return status_code, resp_hdrs, bytes(rest)

    rtts = []
    statuses = []
    sample_hdrs = {}
    sample_body = ""
    err = None
    for i in range(n_warm + 1):
        ts = time.monotonic_ns()
        try:
            ssock.sendall(req_raw)
            code, rh, body = read_response(ssock)
            te = time.monotonic_ns()
            rtts.append((te - ts) / 1e6)
            statuses.append(code)
            if i == 0:
                sample_hdrs = {
                    k: rh[k]
                    for k in ("server", "cf-ray", "cf-cache-status", "x-amz-cf-pop", "x-amz-cf-id", "via", "x-ratelimit-limit", "x-ratelimit-remaining", "date", "age")
                    if k in rh
                }
                sample_body = body[:220].decode("utf-8", errors="replace")
            if rh.get("connection", "").lower() == "close":
                ssock.close()
                sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                sock.settimeout(timeout)
                sock.connect((ip, 443))
                ssock = ctx.wrap_socket(sock, server_hostname=host)
        except Exception as e:
            err = f"req_{i}_err:{e}"
            break
    try:
        ssock.close()
    except Exception:
        pass

    return {
        "host": host,
        "ip": ip,
        "ips": ips,
        "method": method,
        "path": path,
        "tcp_ms": round(tcp_ms, 3),
        "tls_ms": round(tls_ms, 3),
        "first_req_ms": round(rtts[0], 3) if rtts else None,
        "warm_summary_ms": summarize(rtts[1:]) if len(rtts) > 1 else summarize(rtts),
        "all_rtts_ms": [round(x, 3) for x in rtts],
        "statuses": statuses,
        "headers": sample_hdrs,
        "body_snip": sample_body,
        "error": err,
    }


def probe_grvt_ws(url, sub_msg=None, listen_s=8.0, n_pings=10):
    out = {"url": url}
    ws = SimpleWSS(url, timeout=8.0)
    try:
        ws.connect()
        out["ip"] = ws.ip
        out["tcp_ms"] = ws.tcp_ms
        out["tls_ms"] = ws.tls_ms
        out["ws_upgrade_ms"] = ws.ws_upgrade_ms
        out["connect_total_ms"] = round(ws.tcp_ms + ws.tls_ms + ws.ws_upgrade_ms, 3)
        out["resp_headers"] = {k: ws.resp_headers[k] for k in ("server", "cf-ray", "x-amz-cf-pop", "via") if k in ws.resp_headers}

        ping_rtts = []
        ping_errs = []
        for i in range(n_pings):
            tag = f"p{i}".encode("ascii")
            tp0 = time.monotonic_ns()
            ws.send_ping(tag)
            got_pong = False
            deadline = time.monotonic() + 3.0
            while time.monotonic() < deadline:
                try:
                    op, pay = ws.recv_frame(timeout=max(0.1, deadline - time.monotonic()))
                except Exception as e:
                    ping_errs.append(f"p{i}:{e}")
                    break
                if op == 0xA:
                    tp1 = time.monotonic_ns()
                    ping_rtts.append((tp1 - tp0) / 1e6)
                    got_pong = True
                    break
                elif op == 0x9:
                    ws.send_pong(pay)
                elif op == 0x8:
                    ping_errs.append(f"p{i}:closed")
                    break
            if not got_pong and not ping_errs:
                ping_errs.append(f"p{i}:timeout")
            time.sleep(0.1)
        out["ws_ping_rtt_ms"] = summarize(ping_rtts)
        out["ws_ping_raw_ms"] = [round(x, 3) for x in ping_rtts]
        if ping_errs:
            out["ping_errors"] = ping_errs

        if sub_msg:
            ws.send_text(json.dumps(sub_msg))
            deltas_ms = []
            msg_count = 0
            samples = []
            deadline = time.monotonic() + listen_s
            while time.monotonic() < deadline:
                try:
                    op, pay = ws.recv_frame(timeout=max(0.1, deadline - time.monotonic()))
                except socket.timeout:
                    break
                except Exception as e:
                    out["listen_err"] = str(e)
                    break
                recv_wall_ns = time.time_ns()
                if op == 0x9:
                    ws.send_pong(pay)
                    continue
                if op == 0x8:
                    out["listen_closed"] = True
                    break
                if op != 0x1:
                    continue
                msg_count += 1
                txt = pay.decode("utf-8", errors="replace")
                if len(samples) < 3:
                    samples.append(txt[:260])
                try:
                    d = json.loads(txt)
                except Exception:
                    continue
                feed = d.get("feed") or d.get("f") or d.get("result")
                ev_ns = None
                if isinstance(feed, dict):
                    et = feed.get("event_time") or feed.get("et")
                    if et:
                        ev_ns = int(et)
                elif isinstance(d, dict) and ("event_time" in d or "et" in d):
                    ev_ns = int(d.get("event_time") or d.get("et"))
                if ev_ns and ev_ns > 1_700_000_000_000_000_000:
                    deltas_ms.append((recv_wall_ns - ev_ns) / 1e6)
            out["sub_msg_count"] = msg_count
            out["exch_to_wire_ms"] = summarize(deltas_ms)
            out["sample_msgs"] = samples
    except Exception as e:
        out["error"] = str(e)
    finally:
        ws.close()
    return out


def probe_hl_host_30s(host, duration_s=30):
    ips = resolve_ips(host)

    def run_ws():
        ws = SimpleWSS(f"wss://{host}/ws", timeout=8.0)
        rtts = []
        errs = []
        meta = {}
        try:
            ws.connect()
            meta = {
                "ip": ws.ip,
                "tcp_ms": ws.tcp_ms,
                "tls_ms": ws.tls_ms,
                "ws_upgrade_ms": ws.ws_upgrade_ms,
                "headers": {k: ws.resp_headers[k] for k in ("server", "x-amz-cf-pop", "x-amz-cf-id", "via", "cf-ray") if k in ws.resp_headers},
            }
            for i in range(duration_s):
                tp0 = time.monotonic_ns()
                try:
                    ws.send_text('{"method":"ping"}')
                    deadline = time.monotonic() + 5.0
                    got = False
                    while time.monotonic() < deadline:
                        op, pay = ws.recv_frame(timeout=max(0.1, deadline - time.monotonic()))
                        if op == 0x9:
                            ws.send_pong(pay)
                            continue
                        if op == 0x1:
                            txt = pay.decode("utf-8", errors="replace")
                            if "pong" in txt:
                                rtts.append((time.monotonic_ns() - tp0) / 1e6)
                                got = True
                                break
                            else:
                                errs.append(f"i={i}:unexp:{txt[:60]}")
                                break
                        if op == 0x8:
                            errs.append(f"i={i}:closed")
                            break
                    if not got and not errs:
                        errs.append(f"i={i}:timeout")
                except Exception as e:
                    errs.append(f"i={i}:{e}")
                    # reconnect once on error
                    ws.close()
                    try:
                        ws = SimpleWSS(f"wss://{host}/ws", timeout=8.0)
                        ws.connect()
                    except Exception as e2:
                        errs.append(f"reconn_{i}:{e2}")
                        break
                elapsed = (time.monotonic_ns() - tp0) / 1e9
                if elapsed < 1.0:
                    time.sleep(1.0 - elapsed)
        except Exception as e:
            errs.append(f"connect:{e}")
        finally:
            ws.close()
        return {
            **meta,
            "ping_rtt_ms": summarize(rtts),
            "raw_rtts_ms": [round(x, 3) for x in rtts],
            "errors": errs,
        }

    def run_http():
        ip = ips[0]
        ctx = ssl.create_default_context()
        rtts = []
        statuses = {}
        errs = []
        hdrs_sample = {}
        body_bytes = b'{"type":"meta"}'
        req_raw = (
            f"POST /info HTTP/1.1\r\n"
            f"Host: {host}\r\n"
            f"Content-Type: application/json\r\n"
            f"Content-Length: {len(body_bytes)}\r\n"
            f"Connection: keep-alive\r\n"
            f"User-Agent: wave2-hl-stability/1.0\r\n\r\n"
        ).encode("ascii") + body_bytes

        def conn():
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            s.settimeout(8.0)
            t0 = time.monotonic_ns()
            s.connect((ip, 443))
            t1 = time.monotonic_ns()
            ss = ctx.wrap_socket(s, server_hostname=host)
            t2 = time.monotonic_ns()
            return ss, (t1 - t0) / 1e6, (t2 - t1) / 1e6

        try:
            ss, tcp_ms, tls_ms = conn()
        except Exception as e:
            return {"error": str(e)}

        for i in range(duration_s):
            ts = time.monotonic_ns()
            try:
                ss.sendall(req_raw)
                buf = bytearray()
                while b"\r\n\r\n" not in buf:
                    c = ss.recv(65536)
                    if not c:
                        raise EOFError("eof")
                    buf.extend(c)
                sep = buf.index(b"\r\n\r\n")
                lines = bytes(buf[:sep]).decode("latin1").split("\r\n")
                code = int(lines[0].split()[1])
                statuses[str(code)] = statuses.get(str(code), 0) + 1
                rh = {}
                for ln in lines[1:]:
                    if ":" in ln:
                        k, v = ln.split(":", 1)
                        rh[k.strip().lower()] = v.strip()
                if i == 0:
                    hdrs_sample = {k: rh[k] for k in ("server", "x-amz-cf-pop", "x-amz-cf-id", "via", "cf-ray") if k in rh}
                rest = bytearray(buf[sep + 4 :])
                if "content-length" in rh:
                    cl = int(rh["content-length"])
                    while len(rest) < cl:
                        c = ss.recv(65536)
                        if not c:
                            break
                        rest.extend(c)
                elif rh.get("transfer-encoding", "").lower() == "chunked":
                    while b"\r\n0\r\n\r\n" not in rest and not rest.startswith(b"0\r\n\r\n"):
                        c = ss.recv(65536)
                        if not c:
                            break
                        rest.extend(c)
                te = time.monotonic_ns()
                rtts.append((te - ts) / 1e6)
                if rh.get("connection", "").lower() == "close":
                    ss.close()
                    ss, _, _ = conn()
            except Exception as e:
                errs.append(f"i={i}:{e}")
                try:
                    ss.close()
                except Exception:
                    pass
                try:
                    ss, _, _ = conn()
                except Exception as e2:
                    errs.append(f"reconn_{i}:{e2}")
                    break
            elapsed = (time.monotonic_ns() - ts) / 1e9
            if elapsed < 1.0:
                time.sleep(1.0 - elapsed)
        try:
            ss.close()
        except Exception:
            pass
        return {
            "ip": ip,
            "tcp_ms": round(tcp_ms, 3),
            "tls_ms": round(tls_ms, 3),
            "rtt_ms": summarize(rtts),
            "raw_rtts_ms": [round(x, 3) for x in rtts],
            "statuses": statuses,
            "errors": errs,
            "headers": hdrs_sample,
        }

    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as ex:
        f_ws = ex.submit(run_ws)
        f_http = ex.submit(run_http)
        return {
            "host": host,
            "ips": ips,
            "ws": f_ws.result(),
            "http_info": f_http.result(),
        }


def main():
    aws_nets = load_aws_ranges()
    out = {
        "utc": datetime.now(timezone.utc).isoformat(),
        "vantage": "tokyo-apne1-az4-cpu2",
        "grvt": {},
        "hyperliquid_30s": {},
    }

    # 1. GRVT DNS & CIDR
    grvt_hosts = ["market-data.grvt.io", "trades.grvt.io", "edge.grvt.io", "rpc.grvt.io"]
    out["grvt"]["dns"] = {
        h: [{"ip": ip, **classify_ip(ip, aws_nets)} for ip in resolve_ips(h)]
        for h in grvt_hosts
    }

    # 2. GRVT REST Probes
    rest_tests = [
        ("md_all_instruments", "market-data.grvt.io", "POST", "/full/v1/all_instruments", b'{"is_active":true}', None),
        ("md_book_btc", "market-data.grvt.io", "POST", "/full/v1/book", b'{"instrument":"BTC_USDT_Perp","depth":10}', None),
        ("md_ticker_bera", "market-data.grvt.io", "POST", "/full/v1/ticker", b'{"instrument":"BERA_USDT_Perp"}', None),
        ("md_trade_btc", "market-data.grvt.io", "POST", "/full/v1/trade", b'{"instrument":"BTC_USDT_Perp","limit":5}', None),
        ("trades_create_nohdr", "trades.grvt.io", "POST", "/full/v1/create_order", b"{}", None),
        (
            "trades_create_dummy_auth",
            "trades.grvt.io",
            "POST",
            "/full/v1/create_order",
            b'{"order":{"sub_account_id":"12345"}}',
            {"Cookie": "gravity=dummy_session_token_test", "X-Grvt-Account-Id": "12345"},
        ),
        ("edge_root", "edge.grvt.io", "GET", "/", b"", None),
    ]
    out["grvt"]["rest"] = {}
    for name, host, method, path, body, hdrs in rest_tests:
        out["grvt"]["rest"][name] = http11_keepalive_probe(host, method, path, body, hdrs, n_warm=8)

    # 3. GRVT WS Probes
    sub_lite = {
        "jsonrpc": "2.0",
        "method": "subscribe",
        "params": {"stream": "v1.book.s", "selectors": ["BTC_USDT_Perp@500-10"]},
        "id": 1,
    }
    sub_trade_full = {
        "jsonrpc": "2.0",
        "method": "subscribe",
        "params": {"stream": "v1.trade", "selectors": ["BTC_USDT_Perp@10"]},
        "id": 2,
    }
    out["grvt"]["ws"] = {
        "md_lite": probe_grvt_ws("wss://market-data.grvt.io/ws/lite", sub_lite, listen_s=6.0, n_pings=10),
        "md_full": probe_grvt_ws("wss://market-data.grvt.io/ws/full", sub_trade_full, listen_s=6.0, n_pings=10),
        "trades_full": probe_grvt_ws("wss://trades.grvt.io/ws/full", None, listen_s=1.0, n_pings=6),
    }

    # 4. Hyperliquid 30s stability test in parallel across 3 hosts
    hl_hosts = ["api.hyperliquid.xyz", "api-ui.hyperliquid.xyz", "api2.hyperliquid.xyz"]
    with concurrent.futures.ThreadPoolExecutor(max_workers=3) as ex:
        futs = {h: ex.submit(probe_hl_host_30s, h, 30) for h in hl_hosts}
        for h, f in futs.items():
            res = f.result()
            res["ip_classes"] = [classify_ip(ip, aws_nets) for ip in res["ips"]]
            out["hyperliquid_30s"][h] = res

    print(json.dumps(out))


if __name__ == "__main__":
    main()
