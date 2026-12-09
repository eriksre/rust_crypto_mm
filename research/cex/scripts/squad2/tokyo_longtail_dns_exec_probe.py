#!/usr/bin/env python3
"""Tokyo EC2 read-only DNS hidden-host hunter + targeted execution-surface probe.

Designed to run on Tokyo EC2 (CPU 2, unprivileged mm-probe user, zero secrets)
and emit compact JSON (<250 KB) with:
1. Wildcard-filtered DNS hunt across 20 long-tail CLOB-DEX / Tier-2 CEX + selected core apex domains
   (expanded wordlist for MM/VIP/SBE/FIX/gRPC/UI/mobile/regional/AWS/direct hosts).
2. Warm TCP+TLS+HTTP TTFB & header fingerprinting for newly discovered non-wildcard hosts.
3. Targeted unsigned execution-path asymmetry checks:
   - Bybit V5 create-batch / cancel-batch / amend-batch with & without dummy X-BAPI-API-KEY header
   - Gate.io fx-api.gateio.ws vs api.gateio.ws full headers + rate-limit headers on GET/POST
   - HTX api-aws.huobi.pro vs api.hbdm.com vs api.hbdm.vn on linear-swap order paths
   - Hyperliquid api-ui.hyperliquid.xyz vs api.hyperliquid.xyz /info + /exchange RTT & WS ping
   - Bitget api.bitget.com single vs batch N=10 check (bimodal vs genuine gap) + WS vs REST
   - Lighter mainnet.zklighter.elliot.ai WS ping RTT & REST sendTx/sendTxBatch headers
   - Tokyo long-tail CLOB-DEX execution surfaces (Aevo, Ethereal, Extended, Pacifica, GRVT, edgeX,
     Orderly, Aster, WOO X, BloFin, Phemex): REST time/order-reject RTT, single vs batch, rate-limit headers.
"""
import concurrent.futures
import json
import random
import socket
import ssl
import string
import sys
import time
import urllib.parse
from datetime import datetime, timezone

# ---------------------------------------------------------------------------
# 1. Long-tail & hidden-host DNS hunt config
# ---------------------------------------------------------------------------
TARGET_DOMAINS = {
    # Top Tokyo & global CLOB-DEXs
    "aevo": "aevo.xyz",
    "ethereal": "ethereal.trade",
    "extended": "extended.exchange",
    "extended_starknet": "starknet.extended.exchange",
    "pacifica": "pacifica.fi",
    "grvt": "grvt.io",
    "edgex": "edgex.exchange",
    "orderly": "orderly.org",
    "aster": "asterdex.com",
    "woox": "woox.io",
    "nado": "nado.xyz",
    "hibachi": "hibachi.xyz",
    "vest": "vestmarkets.com",
    "standx": "standx.com",
    "apex": "apex.exchange",
    "blofin": "blofin.com",
    "phemex": "phemex.com",
    "bullish": "bullish.com",
    "whitebit": "whitebit.com",
    "cube": "cube.exchange",
    # Extra core domains not always covered by default wordlist
    "gate_live": "gateio.live",
    "gate_ws": "gateio.ws",
    "bytick": "bytick.com",
    "hyperliquid": "hyperliquid.xyz",
    "paradex": "paradex.trade",
    "lighter": "elliot.ai",
    "backpack": "backpack.exchange",
}

WORDS = [
    "api", "api1", "api2", "api-mm", "api-vip", "api-aws", "api-gcp", "api-pub", "api-ui",
    "api-evm", "api-pro", "api-v2", "api-v3", "api-futures", "vapi", "fapi", "fapi-mm",
    "fstream", "fstream-mm", "ws", "wss", "ws1", "ws2", "ws-api", "ws-fapi", "ws-mm",
    "ws-vip", "ws-aws", "ws-ui", "ws-pub", "ws-private", "ws-public", "ws-trade", "ws-order",
    "ws-evm", "ws-lite", "ws-direct", "fx-api", "fx-ws", "fx-webws", "webws", "stream",
    "stream1", "stream-mm", "stream-sbe", "streams", "sbe", "grpc", "proto", "protobuf",
    "fix", "fix-oe", "fix-md", "trade", "trades", "order", "orders", "exec", "gateway",
    "edge", "direct", "colo", "mm", "vip", "pro", "inst", "institutional", "lite", "mobile",
    "app", "web", "ui", "rpc", "data", "data-api", "data-stream", "market-data", "marketdata",
    "md", "quote", "quotes", "feed", "feeds", "indexer", "sequencer", "mainnet", "prod",
    "tokyo", "jp", "ap", "apne1", "sg", "apse1", "hk", "eu", "ld4", "us", "aws", "gcp",
    "openapi", "open-api", "futures", "perp", "perps", "spot", "dex", "clob",
    "api.prod", "ws.prod", "ws.api.prod", "gateway.prod", "api.mainnet", "ws.mainnet",
    "api.testnet", "ws.testnet", "zklighter", "mainnet.zklighter", "edge.grvt",
    "market-data.grvt", "trades.grvt", "omni", "quote.omni", "pro.omni",
]

# ---------------------------------------------------------------------------
# 2. Low-level fast TCP + TLS + HTTP/1.1 keepalive prober (monotonic clock)
# ---------------------------------------------------------------------------
SSL_CTX = ssl.create_default_context()


def resolve_ips(host: str) -> list[str]:
    try:
        infos = socket.getaddrinfo(host, 443, socket.AF_INET, socket.SOCK_STREAM)
        return sorted({info[4][0] for info in infos})
    except Exception:
        return []


def check_wildcard(domain: str) -> set[str]:
    ips = set()
    for _ in range(2):
        rand = "".join(random.choices(string.ascii_lowercase + string.digits, k=12))
        ips.update(resolve_ips(f"{rand}.{domain}"))
    return ips


def http1_probe(host: str, ip: str, method: str, path: str, headers: dict | None = None,
                body: bytes = b"", samples: int = 3, timeout: float = 2.5) -> dict:
    """Open 1 TCP+TLS connection with TCP_NODELAY and run `samples` keep-alive requests."""
    out = {
        "host": host, "ip": ip, "method": method, "path": path,
        "tcp_ms": None, "tls_ms": None, "first_ms": None,
        "warm_ms": [], "status": None, "edge": None, "server": None,
        "rate_headers": {}, "body_snip": "", "error": None,
    }
    raw_sock = None
    tls_sock = None
    try:
        raw_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        raw_sock.settimeout(timeout)
        raw_sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        t0 = time.monotonic_ns()
        raw_sock.connect((ip, 443))
        t1 = time.monotonic_ns()
        out["tcp_ms"] = round((t1 - t0) / 1e6, 3)

        tls_sock = SSL_CTX.wrap_socket(raw_sock, server_hostname=host)
        t2 = time.monotonic_ns()
        out["tls_ms"] = round((t2 - t1) / 1e6, 3)

        hdrs = {
            "Host": host,
            "User-Agent": "mm-probe/0.1",
            "Accept": "application/json, */*",
            "Connection": "keep-alive",
        }
        if body:
            hdrs["Content-Type"] = "application/json"
            hdrs["Content-Length"] = str(len(body))
        if headers:
            hdrs.update(headers)
        req_bytes = (
            f"{method} {path} HTTP/1.1\r\n"
            + "".join(f"{k}: {v}\r\n" for k, v in hdrs.items())
            + "\r\n"
        ).encode() + body

        for i in range(samples):
            s0 = time.monotonic_ns()
            tls_sock.sendall(req_bytes)
            buf = bytearray()
            while b"\r\n\r\n" not in buf:
                chunk = tls_sock.recv(8192)
                if not chunk:
                    raise EOFError("EOF before headers")
                buf.extend(chunk)
                if len(buf) > 65536:
                    break
            s1 = time.monotonic_ns()
            rtt_ms = round((s1 - s0) / 1e6, 3)

            head_end = buf.find(b"\r\n\r\n")
            head_raw = bytes(buf[:head_end]).decode("latin1", errors="replace")
            rest = bytes(buf[head_end + 4:])
            lines = head_raw.split("\r\n")
            status_parts = lines[0].split(" ", 2)
            status = int(status_parts[1]) if len(status_parts) >= 2 and status_parts[1].isdigit() else None
            resp_hdrs = {}
            for ln in lines[1:]:
                if ":" in ln:
                    k, v = ln.split(":", 1)
                    resp_hdrs[k.strip().lower()] = v.strip()

            # Drain body if Content-Length or chunked so keep-alive stays clean
            cl = int(resp_hdrs["content-length"]) if resp_hdrs.get("content-length", "").isdigit() else None
            te = resp_hdrs.get("transfer-encoding", "").lower()
            body_bytes = bytearray(rest)
            if method != "HEAD":
                if cl is not None:
                    while len(body_bytes) < cl and len(body_bytes) < 65536:
                        chunk = tls_sock.recv(min(8192, cl - len(body_bytes)))
                        if not chunk:
                            break
                        body_bytes.extend(chunk)
                elif "chunked" in te:
                    while not body_bytes.endswith(b"0\r\n\r\n") and len(body_bytes) < 65536:
                        chunk = tls_sock.recv(8192)
                        if not chunk:
                            break
                        body_bytes.extend(chunk)

            if i == 0:
                out["first_ms"] = rtt_ms
                out["status"] = status
                out["server"] = resp_hdrs.get("server")
                if "x-amz-cf-pop" in resp_hdrs:
                    out["edge"] = f"cloudfront:{resp_hdrs['x-amz-cf-pop']}"
                elif "cf-ray" in resp_hdrs:
                    out["edge"] = f"cloudflare:{resp_hdrs['cf-ray'].split('-')[-1]}"
                elif "x-akamai-transformed" in resp_hdrs or "akamai" in (resp_hdrs.get("server") or "").lower():
                    out["edge"] = "akamai"
                elif "eo-log-uuid" in resp_hdrs or "edgeone" in (resp_hdrs.get("server") or "").lower():
                    out["edge"] = "edgeone"
                elif "x-envoy-upstream-service-time" in resp_hdrs:
                    out["edge"] = f"envoy(up={resp_hdrs['x-envoy-upstream-service-time']}ms)"
                for hk, hv in resp_hdrs.items():
                    if any(tok in hk for tok in ("rate", "limit", "weight", "quota", "retry", "upstream", "via", "x-cache", "x-bapi")):
                        out["rate_headers"][hk] = hv[:120]
                out["body_snip"] = bytes(body_bytes[:140]).decode("utf-8", errors="replace").replace("\r", " ").replace("\n", " ")
            else:
                out["warm_ms"].append(rtt_ms)

            if resp_hdrs.get("connection", "").lower() == "close":
                break
    except Exception as e:
        out["error"] = f"{type(e).__name__}: {str(e)[:120]}"
    finally:
        try:
            if tls_sock:
                tls_sock.close()
            elif raw_sock:
                raw_sock.close()
        except Exception:
            pass
    if out["warm_ms"]:
        ws = sorted(out["warm_ms"])
        out["warm_p50_ms"] = ws[len(ws) // 2]
        out["warm_min_ms"] = ws[0]
    else:
        out["warm_p50_ms"] = out["first_ms"]
        out["warm_min_ms"] = out["first_ms"]
    return out


def ws_ping_probe(host: str, ip: str, path: str, ping_payload: str | None, samples: int = 5, timeout: float = 3.0) -> dict:
    """RFC 6455 WS upgrade + optional JSON app-level ping RTT (monotonic clock)."""
    import base64
    import os
    out = {"host": host, "ip": ip, "path": path, "tcp_ms": None, "tls_ms": None, "ws101_ms": None,
           "ws_status": None, "ping_rtts_ms": [], "first_reply": "", "error": None}
    sock = None
    try:
        raw = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        raw.settimeout(timeout)
        raw.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        t0 = time.monotonic_ns()
        raw.connect((ip, 443))
        t1 = time.monotonic_ns()
        out["tcp_ms"] = round((t1 - t0) / 1e6, 3)
        sock = SSL_CTX.wrap_socket(raw, server_hostname=host)
        t2 = time.monotonic_ns()
        out["tls_ms"] = round((t2 - t1) / 1e6, 3)

        key = base64.b64encode(os.urandom(16)).decode()
        req = (
            f"GET {path} HTTP/1.1\r\n"
            f"Host: {host}\r\n"
            f"Upgrade: websocket\r\n"
            f"Connection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {key}\r\n"
            f"Sec-WebSocket-Version: 13\r\n"
            f"User-Agent: mm-probe/0.1\r\n\r\n"
        ).encode()
        t3 = time.monotonic_ns()
        sock.sendall(req)
        buf = bytearray()
        while b"\r\n\r\n" not in buf:
            ch = sock.recv(4096)
            if not ch:
                raise EOFError("EOF during WS upgrade")
            buf.extend(ch)
        t4 = time.monotonic_ns()
        head = bytes(buf[:buf.find(b"\r\n\r\n")]).decode("latin1", errors="replace")
        st_line = head.split("\r\n", 1)[0]
        parts = st_line.split(" ", 2)
        out["ws_status"] = int(parts[1]) if len(parts) >= 2 and parts[1].isdigit() else None
        out["ws101_ms"] = round((t4 - t3) / 1e6, 3)

        if out["ws_status"] == 101 and ping_payload:
            def send_text(msg: str):
                data = msg.encode()
                mask = os.urandom(4)
                hdr = bytearray([0x81])
                n = len(data)
                if n < 126:
                    hdr.append(0x80 | n)
                elif n < 65536:
                    hdr.append(0x80 | 126)
                    hdr.extend(n.to_bytes(2, "big"))
                else:
                    hdr.append(0x80 | 127)
                    hdr.extend(n.to_bytes(8, "big"))
                hdr.extend(mask)
                masked = bytes(b ^ mask[i % 4] for i, b in enumerate(data))
                sock.sendall(bytes(hdr) + masked)

            def recv_frame():
                def read_exact(k):
                    b = bytearray()
                    while len(b) < k:
                        c = sock.recv(k - len(b))
                        if not c:
                            raise EOFError("EOF in ws frame")
                        b.extend(c)
                    return bytes(b)
                b1, b2 = read_exact(2)
                ln = b2 & 0x7F
                if ln == 126:
                    ln = int.from_bytes(read_exact(2), "big")
                elif ln == 127:
                    ln = int.from_bytes(read_exact(8), "big")
                if b2 & 0x80:
                    m = read_exact(4)
                    pl = read_exact(ln)
                    pl = bytes(x ^ m[i % 4] for i, x in enumerate(pl))
                else:
                    pl = read_exact(ln)
                return b1 & 0x0F, pl

            # Drain any immediate welcome frame briefly? No, keep timeout short for ping/pong loop
            for i in range(samples):
                p0 = time.monotonic_ns()
                send_text(ping_payload)
                op, pl = recv_frame()
                p1 = time.monotonic_ns()
                # If server sent a welcome/connected frame first, read one more
                txt = pl.decode("utf-8", errors="replace")
                if i == 0 and ("connected" in txt.lower() or "welcome" in txt.lower()):
                    op, pl = recv_frame()
                    p1 = time.monotonic_ns()
                    txt = pl.decode("utf-8", errors="replace")
                out["ping_rtts_ms"].append(round((p1 - p0) / 1e6, 3))
                if not out["first_reply"]:
                    out["first_reply"] = txt[:140]
            if out["ping_rtts_ms"]:
                ps = sorted(out["ping_rtts_ms"])
                out["ping_p50_ms"] = ps[len(ps) // 2]
                out["ping_min_ms"] = ps[0]
    except Exception as e:
        out["error"] = f"{type(e).__name__}: {str(e)[:120]}"
    finally:
        try:
            if sock:
                sock.close()
        except Exception:
            pass
    return out


def run_dns_hunt() -> dict:
    wildcards = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=24) as ex:
        futs = {ex.submit(check_wildcard, dom): name for name, dom in TARGET_DOMAINS.items()}
        for f, name in futs.items():
            wildcards[name] = sorted(f.result())

    queries = []
    seen = set()
    for venue, dom in TARGET_DOMAINS.items():
        for w in WORDS:
            fqdn = f"{w}.{dom}"
            if fqdn not in seen:
                seen.add(fqdn)
                queries.append((venue, dom, fqdn))

    hits = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=64) as ex:
        futs = {ex.submit(resolve_ips, fqdn): (venue, dom, fqdn) for venue, dom, fqdn in queries}
        for f, (venue, dom, fqdn) in futs.items():
            ips = f.result()
            if not ips:
                continue
            wc = set(wildcards.get(venue, []))
            if wc and set(ips).issubset(wc):
                continue
            hits.append({"venue": venue, "fqdn": fqdn, "ips": ips})

    # Probe HTTP/1.1 GET / on the first IP of every non-wildcard hit (samples=3, fast)
    probed = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=32) as ex:
        futs = {ex.submit(http1_probe, h["fqdn"], h["ips"][0], "GET", "/", None, b"", 3, 2.0): h for h in hits}
        for f, h in futs.items():
            res = f.result()
            probed.append({
                "venue": h["venue"],
                "fqdn": h["fqdn"],
                "ip_count": len(h["ips"]),
                "ip": h["ips"][0],
                "all_ips": h["ips"][:6],
                "tcp_ms": res["tcp_ms"],
                "tls_ms": res["tls_ms"],
                "warm_p50_ms": res.get("warm_p50_ms"),
                "warm_min_ms": res.get("warm_min_ms"),
                "status": res["status"],
                "edge": res["edge"],
                "server": res["server"],
                "rate_headers": res["rate_headers"],
                "error": res["error"],
            })

    probed.sort(key=lambda x: (x["venue"], x["warm_p50_ms"] if x["warm_p50_ms"] is not None else 99999))
    return {
        "queries_total": len(queries),
        "wildcard_domains": {k: v for k, v in wildcards.items() if v},
        "non_wildcard_hits": len(probed),
        "hosts": probed,
    }


def run_exec_asymmetry_probes() -> dict:
    """Targeted unsigned execution-surface probes for core mysteries + Tokyo long-tail CLOB-DEXs."""
    # (tag, host, method, path, extra_headers, body, samples)
    tests = [
        # --- Core venue execution-surface mysteries ---
        ("bybit_single_nohdr", "api.bybit.com", "POST", "/v5/order/create", {}, b"{}", 5),
        ("bybit_batch_nohdr", "api.bybit.com", "POST", "/v5/order/create-batch", {}, b"{}", 5),
        ("bybit_batch_dummykey", "api.bybit.com", "POST", "/v5/order/create-batch",
         {"X-BAPI-API-KEY": "000000000000000000", "X-BAPI-TIMESTAMP": "1700000000000", "X-BAPI-SIGN": "deadbeef"},
         b'{"category":"linear","request":[]}', 5),
        ("bybit_cancel_batch_dummykey", "api.bybit.com", "POST", "/v5/order/cancel-batch",
         {"X-BAPI-API-KEY": "000000000000000000", "X-BAPI-TIMESTAMP": "1700000000000", "X-BAPI-SIGN": "deadbeef"},
         b'{"category":"linear","request":[]}', 5),
        ("bybit_amend_batch_dummykey", "api.bybit.com", "POST", "/v5/order/amend-batch",
         {"X-BAPI-API-KEY": "000000000000000000", "X-BAPI-TIMESTAMP": "1700000000000", "X-BAPI-SIGN": "deadbeef"},
         b'{"category":"linear","request":[]}', 5),
        ("bybit_dcp_dummykey", "api.bybit.com", "POST", "/v5/order/disconnected-cancel-all",
         {"X-BAPI-API-KEY": "000000000000000000", "X-BAPI-TIMESTAMP": "1700000000000", "X-BAPI-SIGN": "deadbeef"},
         b'{"product":"OPTIONS","timeWindow":10}', 5),
        ("bytick_batch_dummykey", "api.bytick.com", "POST", "/v5/order/create-batch",
         {"X-BAPI-API-KEY": "000000000000000000", "X-BAPI-TIMESTAMP": "1700000000000", "X-BAPI-SIGN": "deadbeef"},
         b'{"category":"linear","request":[]}', 5),

        ("gate_fxapi_time", "fx-api.gateio.ws", "GET", "/api/v4/spot/time", {}, b"", 5),
        ("gate_fxapi_contracts", "fx-api.gateio.ws", "GET", "/api/v4/futures/usdt/contracts/BTC_USDT", {}, b"", 5),
        ("gate_api_contracts", "api.gateio.ws", "GET", "/api/v4/futures/usdt/contracts/BTC_USDT", {}, b"", 5),
        ("gate_fxapi_order", "fx-api.gateio.ws", "POST", "/api/v4/futures/usdt/orders", {}, b"{}", 6),
        ("gate_fxapi_batch", "fx-api.gateio.ws", "POST", "/api/v4/futures/usdt/batch_orders", {}, b"[]", 6),
        ("gate_api_order", "api.gateio.ws", "POST", "/api/v4/futures/usdt/orders", {}, b"{}", 6),

        ("htx_aws_swap_order", "api-aws.huobi.pro", "POST", "/linear-swap-api/v1/swap_cross_order", {}, b"{}", 5),
        ("htx_aws_swap_batch", "api-aws.huobi.pro", "POST", "/linear-swap-api/v1/swap_cross_batchorder", {}, b"{}", 5),
        ("htx_aws_swap_ticker", "api-aws.huobi.pro", "GET", "/linear-swap-ex/market/bbo?contract_code=BTC-USDT", {}, b"", 5),
        ("htx_hbdm_swap_ticker", "api.hbdm.com", "GET", "/linear-swap-ex/market/bbo?contract_code=BTC-USDT", {}, b"", 5),

        ("bitget_single_n10", "api.bitget.com", "POST", "/api/v2/mix/order/place-order", {}, b"{}", 10),
        ("bitget_batch_n10", "api.bitget.com", "POST", "/api/v2/mix/order/batch-place-order", {}, b"{}", 10),
        ("bitget_cancel_n10", "api.bitget.com", "POST", "/api/v2/mix/order/cancel-order", {}, b"{}", 10),
        ("bitget_batch_cancel_n10", "api.bitget.com", "POST", "/api/v2/mix/order/batch-cancel-orders", {}, b"{}", 10),

        ("hl_api_info", "api.hyperliquid.xyz", "POST", "/info", {}, b'{"type":"meta"}', 5),
        ("hl_ui_info", "api-ui.hyperliquid.xyz", "POST", "/info", {}, b'{"type":"meta"}', 5),
        ("hl_api_exchange", "api.hyperliquid.xyz", "POST", "/exchange", {}, b"{}", 6),
        ("hl_ui_exchange", "api-ui.hyperliquid.xyz", "POST", "/exchange", {}, b"{}", 6),

        # --- Tokyo & global long-tail CLOB-DEX execution surfaces ---
        ("aevo_time", "api.aevo.xyz", "GET", "/time", {}, b"", 5),
        ("aevo_order", "api.aevo.xyz", "POST", "/orders", {}, b"{}", 5),
        ("aevo_cancel_all", "api.aevo.xyz", "DELETE", "/orders-all", {}, b"{}", 5),

        ("ethereal_time", "api.ethereal.trade", "GET", "/v1/time", {}, b"", 5),
        ("ethereal_products", "api.ethereal.trade", "GET", "/v1/product", {}, b"", 5),
        ("ethereal_order", "api.ethereal.trade", "POST", "/v1/order", {}, b"{}", 5),
        ("ethereal_cancel", "api.ethereal.trade", "POST", "/v1/order/cancel", {}, b"{}", 5),

        ("extended_markets", "api.starknet.extended.exchange", "GET", "/api/v1/info/markets", {}, b"", 5),
        ("extended_order", "api.starknet.extended.exchange", "POST", "/api/v1/user/order", {}, b"{}", 5),
        ("extended_mass_cancel", "api.starknet.extended.exchange", "POST", "/api/v1/user/order/massCancel", {}, b"{}", 5),

        ("pacifica_info", "api.pacifica.fi", "GET", "/api/v1/info", {}, b"", 5),
        ("pacifica_order", "api.pacifica.fi", "POST", "/api/v1/orders/create", {}, b"{}", 5),
        ("pacifica_batch", "api.pacifica.fi", "POST", "/api/v1/orders/batch", {}, b"{}", 5),

        ("grvt_md_time", "market-data.grvt.io", "POST", "/full/v1/all_instruments", {}, b'{"is_active":true}', 5),
        ("grvt_trades_order", "trades.grvt.io", "POST", "/full/v1/create_order", {}, b"{}", 5),
        ("grvt_trades_bulk", "trades.grvt.io", "POST", "/full/v1/create_bulk_orders", {}, b"{}", 5),

        ("orderly_time", "api-evm.orderly.org", "GET", "/v1/public/system_info", {}, b"", 5),
        ("orderly_order", "api-evm.orderly.org", "POST", "/v1/order", {}, b"{}", 5),
        ("orderly_batch", "api-evm.orderly.org", "POST", "/v1/batch-order", {}, b"{}", 5),

        ("aster_time", "fapi.asterdex.com", "GET", "/fapi/v1/time", {}, b"", 5),
        ("aster_order", "fapi.asterdex.com", "POST", "/fapi/v1/order", {}, b"{}", 5),
        ("aster_batch", "fapi.asterdex.com", "POST", "/fapi/v1/batchOrders", {}, b"{}", 5),

        ("woox_time", "api.woox.io", "GET", "/v1/public/system_info", {}, b"", 5),
        ("woox_pub_time", "api-pub.woox.io", "GET", "/v1/public/system_info", {}, b"", 5),
        ("woox_order", "api.woox.io", "POST", "/v1/order", {}, b"{}", 5),

        ("blofin_time", "openapi.blofin.com", "GET", "/api/v1/public/time", {}, b"", 5),
        ("blofin_order", "openapi.blofin.com", "POST", "/api/v1/trade/order", {}, b"{}", 5),
        ("blofin_batch", "openapi.blofin.com", "POST", "/api/v1/trade/batch-orders", {}, b"{}", 5),

        ("edgex_meta", "pro.edgex.exchange", "GET", "/api/v1/public/meta/getServerTime", {}, b"", 5),
        ("edgex_order", "pro.edgex.exchange", "POST", "/api/v1/private/order/createOrder", {}, b"{}", 5),

        ("phemex_time", "api.phemex.com", "GET", "/public/time", {}, b"", 5),
        ("phemex_order", "api.phemex.com", "POST", "/g-orders", {}, b"{}", 5),
        ("phemex_vapi_time", "vapi.phemex.com", "GET", "/public/time", {}, b"", 5),
    ]

    rest_results = {}
    def run_one(t):
        tag, host, method, path, hdrs, body, samples = t
        ips = resolve_ips(host)
        if not ips:
            return tag, {"host": host, "path": path, "error": "NXDOMAIN"}
        return tag, http1_probe(host, ips[0], method, path, hdrs, body, samples, 2.5)

    with concurrent.futures.ThreadPoolExecutor(max_workers=20) as ex:
        for tag, res in ex.map(run_one, tests):
            rest_results[tag] = res

    # WS app-level ping RTT checks (Lighter, Hyperliquid api vs api-ui, Bybit stream.bybit vs stream.bytick /v5/trade, Paradex, Aevo, Pacifica)
    ws_tests = [
        ("bybit_trade_ws", "stream.bybit.com", "/v5/trade", '{"op":"ping"}'),
        ("bytick_trade_ws", "stream.bytick.com", "/v5/trade", '{"op":"ping"}'),
        ("hl_api_ws", "api.hyperliquid.xyz", "/ws", '{"method":"ping"}'),
        ("hl_ui_ws", "api-ui.hyperliquid.xyz", "/ws", '{"method":"ping"}'),
        ("lighter_ws", "mainnet.zklighter.elliot.ai", "/stream", '{"type":"ping"}'),
        ("paradex_ws", "ws.api.prod.paradex.trade", "/v1?sbeSchemaId=1&sbeSchemaVersion=3", '{"jsonrpc":"2.0","id":1,"method":"ping"}'),
        ("aevo_ws", "ws.aevo.xyz", "/", '{"op":"ping"}'),
        ("pacifica_ws", "ws.pacifica.fi", "/ws", '{"method":"ping"}'),
        ("extended_ws", "api.starknet.extended.exchange", "/stream.extended.exchange/v1/orderbooks/BTC-USD", None),
    ]
    ws_results = {}
    def run_ws(wt):
        tag, host, path, payload = wt
        ips = resolve_ips(host)
        if not ips:
            return tag, {"host": host, "path": path, "error": "NXDOMAIN"}
        return tag, ws_ping_probe(host, ips[0], path, payload, 5, 2.5)

    with concurrent.futures.ThreadPoolExecutor(max_workers=10) as ex:
        for tag, res in ex.map(run_ws, ws_tests):
            ws_results[tag] = res

    return {"rest": rest_results, "ws_ping": ws_results}


def main():
    t0 = time.time()
    out = {
        "vantage": "tokyo-apne1a-c7a",
        "started_utc": datetime.now(timezone.utc).isoformat(),
        "dns_hunt": run_dns_hunt(),
        "exec_asymmetries": run_exec_asymmetry_probes(),
        "elapsed_s": round(time.time() - t0, 2),
    }
    sys.stdout.write(json.dumps(out, separators=(",", ":")))


if __name__ == "__main__":
    main()
