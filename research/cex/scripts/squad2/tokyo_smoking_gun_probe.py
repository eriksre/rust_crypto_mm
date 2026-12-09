#!/usr/bin/env python3
"""Surgical Tokyo EC2 follow-up probe for Squad 2 smoking-gun findings.

Checks:
1. Bybit single vs batch vs DCP WITH and WITHOUT dummy X-BAPI-API-KEY (Tokyo vs Singapore routing!).
2. Binance Futures exact IP-weight delta (x-mbx-used-weight-1m) per order endpoint (single vs batch vs amend vs cancel vs dead-man).
3. Hyperliquid all 4 hosts (api, api-ui, api2, rpc) on POST /exchange and WS /ws ping.
4. Gate.io fx-api.gateio.ws per-IP AZ split + data.gate.io / data.gateio.ws order-path check.
5. Bitget stream.bitget.com WS upgrade check + Ethereal User-Agent 503 check + Paradex data.prod.paradex.trade check.
6. AWS official ip-ranges.json region lookup for newly discovered IPs (mm.lighter.xyz, fix-oe.bybit.com, fix.bybit.com, etc.).
"""
import base64
import ipaddress
import json
import os
import socket
import ssl
import sys
import time
import urllib.request
from datetime import datetime, timezone

SSL_CTX = ssl.create_default_context()


def resolve_ips(host: str) -> list[str]:
    try:
        return sorted({i[4][0] for i in socket.getaddrinfo(host, 443, socket.AF_INET, socket.SOCK_STREAM)})
    except Exception:
        return []


def http_req_seq(host: str, ip: str, reqs: list[tuple[str, str, dict, bytes]], timeout: float = 3.0) -> list[dict]:
    """Run a sequence of HTTP/1.1 requests over ONE keep-alive TLS socket (TCP_NODELAY)."""
    results = []
    raw = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    raw.settimeout(timeout)
    raw.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    t0 = time.monotonic_ns()
    raw.connect((ip, 443))
    t1 = time.monotonic_ns()
    sock = SSL_CTX.wrap_socket(raw, server_hostname=host)
    t2 = time.monotonic_ns()
    tcp_ms = round((t1 - t0) / 1e6, 3)
    tls_ms = round((t2 - t1) / 1e6, 3)
    try:
        for method, path, extra_hdrs, body in reqs:
            hdrs = {
                "Host": host,
                "User-Agent": "mm-probe/0.1",
                "Accept": "application/json, */*",
                "Connection": "keep-alive",
            }
            if body:
                hdrs["Content-Type"] = "application/json"
                hdrs["Content-Length"] = str(len(body))
            hdrs.update(extra_hdrs)
            wire = (f"{method} {path} HTTP/1.1\r\n" + "".join(f"{k}: {v}\r\n" for k, v in hdrs.items()) + "\r\n").encode() + body
            s0 = time.monotonic_ns()
            sock.sendall(wire)
            buf = bytearray()
            while b"\r\n\r\n" not in buf:
                ch = sock.recv(8192)
                if not ch:
                    raise EOFError("EOF before headers")
                buf.extend(ch)
            s1 = time.monotonic_ns()
            rtt_ms = round((s1 - s0) / 1e6, 3)
            hend = buf.find(b"\r\n\r\n")
            hraw = bytes(buf[:hend]).decode("latin1", errors="replace")
            rest = bytearray(buf[hend + 4:])
            lines = hraw.split("\r\n")
            st = int(lines[0].split(" ")[1]) if len(lines[0].split(" ")) >= 2 and lines[0].split(" ")[1].isdigit() else None
            rh = {}
            for ln in lines[1:]:
                if ":" in ln:
                    k, v = ln.split(":", 1)
                    rh[k.strip().lower()] = v.strip()
            cl = int(rh["content-length"]) if rh.get("content-length", "").isdigit() else None
            te = rh.get("transfer-encoding", "").lower()
            if cl is not None:
                while len(rest) < cl and len(rest) < 65536:
                    ch = sock.recv(min(8192, cl - len(rest)))
                    if not ch:
                        break
                    rest.extend(ch)
            elif "chunked" in te:
                while not rest.endswith(b"0\r\n\r\n") and len(rest) < 65536:
                    ch = sock.recv(8192)
                    if not ch:
                        break
                    rest.extend(ch)
            rls = {k: v for k, v in rh.items() if any(t in k for t in ("rate", "limit", "weight", "order-count", "x-amz-cf-pop", "cf-ray", "x-bapi", "server"))}
            results.append({
                "method": method, "path": path, "ip": ip, "tcp_ms": tcp_ms, "tls_ms": tls_ms,
                "rtt_ms": rtt_ms, "status": st, "hdrs": rls,
                "body": bytes(rest[:160]).decode("utf-8", errors="replace").replace("\r", " ").replace("\n", " "),
            })
            if rh.get("connection", "").lower() == "close":
                break
    except Exception as e:
        results.append({"error": f"{type(e).__name__}: {str(e)[:120]}"})
    finally:
        try:
            sock.close()
        except Exception:
            pass
    return results


def ws_ping(host: str, path: str, payload: str | None, samples: int = 4) -> dict:
    ips = resolve_ips(host)
    if not ips:
        return {"host": host, "error": "NXDOMAIN"}
    ip = ips[0]
    out = {"host": host, "ip": ip, "path": path, "ws_status": None, "ws101_ms": None, "ping_ms": [], "reply": "", "error": None}
    sock = None
    try:
        raw = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        raw.settimeout(2.5)
        raw.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        t0 = time.monotonic_ns()
        raw.connect((ip, 443))
        out["tcp_ms"] = round((time.monotonic_ns() - t0) / 1e6, 3)
        sock = SSL_CTX.wrap_socket(raw, server_hostname=host)
        key = base64.b64encode(os.urandom(16)).decode()
        req = (
            f"GET {path} HTTP/1.1\r\nHost: {host}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\nUser-Agent: mm-probe/0.1\r\n\r\n"
        ).encode()
        t1 = time.monotonic_ns()
        sock.sendall(req)
        buf = bytearray()
        while b"\r\n\r\n" not in buf:
            ch = sock.recv(4096)
            if not ch:
                raise EOFError("EOF")
            buf.extend(ch)
        out["ws101_ms"] = round((time.monotonic_ns() - t1) / 1e6, 3)
        head = bytes(buf[:buf.find(b"\r\n\r\n")]).decode("latin1", errors="replace")
        parts = head.split("\r\n", 1)[0].split(" ")
        out["ws_status"] = int(parts[1]) if len(parts) >= 2 and parts[1].isdigit() else None
        if out["ws_status"] == 101 and payload:
            def send_txt(m):
                d = m.encode()
                mk = os.urandom(4)
                h = bytearray([0x81, 0x80 | len(d)])
                h.extend(mk)
                sock.sendall(bytes(h) + bytes(b ^ mk[i % 4] for i, b in enumerate(d)))
            def rx():
                def rd(k):
                    b = bytearray()
                    while len(b) < k:
                        c = sock.recv(k - len(b))
                        if not c:
                            raise EOFError("EOF")
                        b.extend(c)
                    return bytes(b)
                b1, b2 = rd(2)
                ln = b2 & 0x7F
                if ln == 126:
                    ln = int.from_bytes(rd(2), "big")
                elif ln == 127:
                    ln = int.from_bytes(rd(8), "big")
                return rd(ln)
            for _ in range(samples):
                p0 = time.monotonic_ns()
                send_txt(payload)
                pl = rx()
                out["ping_ms"].append(round((time.monotonic_ns() - p0) / 1e6, 3))
                if not out["reply"]:
                    out["reply"] = pl.decode("utf-8", errors="replace")[:120]
    except Exception as e:
        out["error"] = f"{type(e).__name__}: {str(e)[:120]}"
    finally:
        try:
            if sock:
                sock.close()
        except Exception:
            pass
    return out


def lookup_aws_ips(ip_map: dict[str, list[str]]) -> dict:
    try:
        req = urllib.request.Request("https://ip-ranges.amazonaws.com/ip-ranges.json", headers={"User-Agent": "mm-probe/0.1"})
        with urllib.request.urlopen(req, timeout=5) as resp:
            data = json.loads(resp.read())
        nets = []
        for p in data.get("prefixes", []):
            nets.append((ipaddress.ip_network(p["ip_prefix"]), p["region"], p["service"]))
        out = {}
        for label, ips in ip_map.items():
            matches = {}
            for ip in ips:
                addr = ipaddress.ip_address(ip)
                found = [f"{reg}:{svc}" for net, reg, svc in nets if addr in net]
                matches[ip] = found[:4] if found else ["non-aws"]
            out[label] = matches
        return out
    except Exception as e:
        return {"error": str(e)}


def main():
    out = {"vantage": "tokyo-apne1a-c7a", "started_utc": datetime.now(timezone.utc).isoformat()}

    # 1. BYBIT TOKYO VS SINGAPORE ROUTING CHECK
    bybit_ip = resolve_ips("api.bybit.com")[0]
    bytick_ip = resolve_ips("api.bytick.com")[0]
    dummy_hdr = {"X-BAPI-API-KEY": "000000000000000000", "X-BAPI-TIMESTAMP": "1700000000000", "X-BAPI-SIGN": "deadbeef"}
    out["bybit_routing"] = {
        "api_bybit_seq": http_req_seq("api.bybit.com", bybit_ip, [
            ("GET", "/v5/market/time", {}, b""),
            ("GET", "/v5/market/time", {}, b""),
            ("POST", "/v5/order/create", {}, b"{}"),
            ("POST", "/v5/order/create", dummy_hdr, b'{"category":"linear","symbol":"BTCUSDT","side":"Buy","orderType":"Limit","qty":"0.001","price":"10000"}'),
            ("POST", "/v5/order/create", dummy_hdr, b'{"category":"linear","symbol":"BTCUSDT","side":"Buy","orderType":"Limit","qty":"0.001","price":"10000"}'),
            ("POST", "/v5/order/cancel", {}, b"{}"),
            ("POST", "/v5/order/cancel", dummy_hdr, b'{"category":"linear","symbol":"BTCUSDT","orderId":"1"}'),
            ("POST", "/v5/order/amend", dummy_hdr, b'{"category":"linear","symbol":"BTCUSDT","orderId":"1"}'),
            ("POST", "/v5/order/create-batch", {}, b"{}"),
            ("POST", "/v5/order/create-batch", dummy_hdr, b'{"category":"linear","request":[]}'),
        ]),
        "api_bytick_seq": http_req_seq("api.bytick.com", bytick_ip, [
            ("GET", "/v5/market/time", {}, b""),
            ("POST", "/v5/order/create", {}, b"{}"),
            ("POST", "/v5/order/create", dummy_hdr, b'{"category":"linear","symbol":"BTCUSDT","side":"Buy","orderType":"Limit","qty":"0.001","price":"10000"}'),
            ("POST", "/v5/order/create", dummy_hdr, b'{"category":"linear","symbol":"BTCUSDT","side":"Buy","orderType":"Limit","qty":"0.001","price":"10000"}'),
            ("POST", "/v5/order/cancel", dummy_hdr, b'{"category":"linear","symbol":"BTCUSDT","orderId":"1"}'),
        ]),
    }

    # 2. BINANCE FUTURES EXACT WEIGHT DELTA PER ORDER ENDPOINT
    fapi_ip = resolve_ips("fapi.binance.com")[0]
    out["binance_weights"] = http_req_seq("fapi.binance.com", fapi_ip, [
        ("GET", "/fapi/v1/time", {}, b""),
        ("POST", "/fapi/v1/order", {}, b""),
        ("GET", "/fapi/v1/time", {}, b""),
        ("PUT", "/fapi/v1/order", {}, b""),
        ("GET", "/fapi/v1/time", {}, b""),
        ("DELETE", "/fapi/v1/order", {}, b""),
        ("GET", "/fapi/v1/time", {}, b""),
        ("POST", "/fapi/v1/batchOrders", {}, b""),
        ("GET", "/fapi/v1/time", {}, b""),
        ("PUT", "/fapi/v1/batchOrders", {}, b""),
        ("GET", "/fapi/v1/time", {}, b""),
        ("DELETE", "/fapi/v1/batchOrders", {}, b""),
        ("GET", "/fapi/v1/time", {}, b""),
        ("DELETE", "/fapi/v1/allOpenOrders", {}, b""),
        ("GET", "/fapi/v1/time", {}, b""),
        ("POST", "/fapi/v1/countdownCancelAll", {}, b""),
        ("GET", "/fapi/v1/time", {}, b""),
    ])

    # 3. HYPERLIQUID ALL 4 HOSTS (POST /exchange + WS /ws ping)
    hl_hosts = ["api.hyperliquid.xyz", "api-ui.hyperliquid.xyz", "api2.hyperliquid.xyz", "rpc.hyperliquid.xyz"]
    out["hyperliquid_hosts"] = {}
    for h in hl_hosts:
        ips = resolve_ips(h)
        if not ips:
            continue
        out["hyperliquid_hosts"][h] = {
            "ips": ips,
            "exchange_post": http_req_seq(h, ips[0], [
                ("POST", "/exchange", {}, b"{}"),
                ("POST", "/exchange", {}, b"{}"),
                ("POST", "/exchange", {}, b"{}"),
                ("POST", "/exchange", {}, b"{}"),
            ]),
            "ws_ping": ws_ping(h, "/ws", '{"method":"ping"}', 4),
        }

    # 4. GATE.IO PER-IP AZ SPLIT ON fx-api.gateio.ws + data.gate.io / data.gateio.ws
    gate_fx_ips = resolve_ips("fx-api.gateio.ws")
    out["gate_fxapi_per_ip"] = {}
    for ip in gate_fx_ips:
        out["gate_fxapi_per_ip"][ip] = http_req_seq("fx-api.gateio.ws", ip, [
            ("GET", "/api/v4/futures/usdt/contracts/BTC_USDT", {}, b""),
            ("POST", "/api/v4/futures/usdt/orders", {}, b"{}"),
            ("POST", "/api/v4/futures/usdt/orders", {}, b"{}"),
            ("POST", "/api/v4/futures/usdt/batch_orders", {}, b"[]"),
        ])
    out["gate_data_hosts"] = {}
    for gh in ["data.gate.io", "data.gateio.ws"]:
        gips = resolve_ips(gh)
        if gips:
            out["gate_data_hosts"][gh] = http_req_seq(gh, gips[0], [
                ("GET", "/api/v4/futures/usdt/contracts/BTC_USDT", {}, b""),
                ("POST", "/api/v4/futures/usdt/orders", {}, b"{}"),
            ])

    # 5. BITGET stream.bitget.com + ETHEREAL UA CHECK + PARADEX data.prod + FIX PORTS CHECK
    out["bitget_stream_ws"] = ws_ping("stream.bitget.com", "/v2/ws/public", "ping", 4)
    eth_ips = resolve_ips("api.ethereal.trade")
    out["ethereal_ua_check"] = http_req_seq("api.ethereal.trade", eth_ips[0], [
        ("GET", "/v1/time", {"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36"}, b""),
        ("GET", "/v1/product", {"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36"}, b""),
    ]) if eth_ips else []
    pdx_ips = resolve_ips("data.prod.paradex.trade")
    out["paradex_data_host"] = http_req_seq("data.prod.paradex.trade", pdx_ips[0], [
        ("GET", "/v1/system/time", {}, b""),
        ("GET", "/", {}, b""),
    ]) if pdx_ips else []

    # 6. AWS IP-RANGE LOOKUP FOR KEY DISCOVERED HOSTS
    ip_lookup = {}
    for label, host in [
        ("mm.lighter.xyz", "mm.lighter.xyz"),
        ("fix-oe.bybit.com", "fix-oe.bybit.com"),
        ("fix.bybit.com", "fix.bybit.com"),
        ("fix-oe.binance.com", "fix-oe.binance.com"),
        ("fix-md.binance.com", "fix-md.binance.com"),
        ("data.prod.paradex.trade", "data.prod.paradex.trade"),
        ("ws-api.asterdex.com", "ws-api.asterdex.com"),
        ("api.apex.exchange", "api.apex.exchange"),
        ("fx-api.gateio.ws", "fx-api.gateio.ws"),
        ("data.gate.io", "data.gate.io"),
        ("data.gateio.ws", "data.gateio.ws"),
        ("api.aevo.xyz", "api.aevo.xyz"),
        ("ws.aevo.xyz", "ws.aevo.xyz"),
        ("api.starknet.extended.exchange", "api.starknet.extended.exchange"),
        ("api.extended.exchange", "api.extended.exchange"),
        ("ws2.ethereal.trade", "ws2.ethereal.trade"),
    ]:
        ips = resolve_ips(host)
        if ips:
            ip_lookup[label] = ips
    out["aws_ip_regions"] = lookup_aws_ips(ip_lookup)

    sys.stdout.write(json.dumps(out, separators=(",", ":")))


if __name__ == "__main__":
    main()
