#!/usr/bin/env python3
"""
Wave 2A Follow-Up Deep Probe of Bulk, Ondo Perps, and EVEDEX using their exact live schemas.
Strictly read-only.
"""

import base64
import json
import os
import re
import socket
import ssl
import struct
import time
import urllib.request
import urllib.error
from datetime import datetime, timezone
from urllib.parse import urlparse


def req(url, method="GET", body=None, headers=None, timeout=12):
    hdrs = {"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36", "Accept": "*/*"}
    if headers:
        hdrs.update(headers)
    data = json.dumps(body).encode() if (body is not None and not isinstance(body, (bytes, str))) else (body.encode() if isinstance(body, str) else body)
    if body is not None:
        hdrs.setdefault("Content-Type", "application/json")
    r = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    t0 = time.monotonic_ns()
    try:
        with urllib.request.urlopen(r, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            return {"ok": True, "status": resp.status, "ms": round((time.monotonic_ns() - t0) / 1e6, 2), "text": raw}
    except urllib.error.HTTPError as e:
        eb = ""
        try:
            eb = e.read().decode("utf-8", errors="replace")[:300]
        except Exception:
            pass
        return {"ok": False, "status": e.code, "ms": round((time.monotonic_ns() - t0) / 1e6, 2), "error": str(e), "body": eb}
    except Exception as e:
        return {"ok": False, "status": None, "ms": round((time.monotonic_ns() - t0) / 1e6, 2), "error": str(e)}


def walk_book(bids, asks):
    if not bids or not asks:
        return {"error": "empty_book", "n_bids": len(bids), "n_asks": len(asks)}
    bb, ba = bids[0][0], asks[0][0]
    if bb <= 0 or ba <= 0 or ba < bb:
        return {"error": f"bad_bbo:{bb}/{ba}"}
    mid = 0.5 * (bb + ba)
    spread_bps = (ba - bb) / mid * 1e4
    t5_bid = sum(p * q for p, q in bids[:5])
    t5_ask = sum(p * q for p, q in asks[:5])

    def side_walk(lvls, target, is_buy):
        rem, cost, qty = target, 0.0, 0.0
        for p, q in lvls:
            u = p * q
            if u >= rem:
                qty += rem / p
                cost += rem
                rem = 0.0
                break
            cost += u
            qty += q
            rem -= u
        if rem > 1e-6 or qty <= 0:
            return None
        avg = cost / qty
        return round(((avg - mid) / mid * 1e4) if is_buy else ((mid - avg) / mid * 1e4), 3)

    w500_b, w500_s = side_walk(asks, 500, True), side_walk(bids, 500, False)
    w2k_b, w2k_s = side_walk(asks, 2000, True), side_walk(bids, 2000, False)
    return {
        "best_bid": bb,
        "best_ask": ba,
        "spread_bps": round(spread_bps, 3),
        "t5_bid_usd": round(t5_bid, 2),
        "t5_ask_usd": round(t5_ask, 2),
        "t5_min_usd": round(min(t5_bid, t5_ask), 2),
        "walk_500_rt_bps": round(w500_b + w500_s, 3) if (w500_b is not None and w500_s is not None) else None,
        "walk_2000_rt_bps": round(w2k_b + w2k_s, 3) if (w2k_b is not None and w2k_s is not None) else None,
        "n_bids": len(bids),
        "n_asks": len(asks),
    }


def ws_collect(url, sub_msgs, listen_s=10.0):
    u = urlparse(url)
    host = u.hostname
    port = u.port or 443
    path = (u.path or "/") + (("?" + u.query) if u.query else "")
    buf = bytearray()
    raw_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    raw_sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    raw_sock.settimeout(8.0)
    ctx = ssl.create_default_context()
    try:
        raw_sock.connect((host, port))
        sock = ctx.wrap_socket(raw_sock, server_hostname=host)
        key = base64.b64encode(os.urandom(16)).decode()
        hdrs = (
            f"GET {path} HTTP/1.1\r\nHost: {host}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\nUser-Agent: Mozilla/5.0\r\n\r\n"
        )
        sock.sendall(hdrs.encode())
        while b"\r\n\r\n" not in buf:
            c = sock.recv(65536)
            if not c:
                raise EOFError("eof handshake")
            buf.extend(c)
        sep = buf.index(b"\r\n\r\n")
        head = bytes(buf[:sep]).decode("latin1")
        del buf[: sep + 4]
        if "101" not in head.split("\r\n")[0]:
            return {"ok": False, "error": f"ws_upgrade:{head.split(chr(13))[0]}"}

        def send_frame(op, payload):
            mask = os.urandom(4)
            n = len(payload)
            h = bytearray([0x80 | op])
            if n < 126:
                h.append(0x80 | n)
            elif n < 65536:
                h.append(0x80 | 126)
                h.extend(struct.pack("!H", n))
            else:
                h.append(0x80 | 127)
                h.extend(struct.pack("!Q", n))
            h.extend(mask)
            sock.sendall(bytes(h) + bytes(b ^ mask[i & 3] for i, b in enumerate(payload)))

        def read_exact(n):
            while len(buf) < n:
                c = sock.recv(max(4096, n - len(buf)))
                if not c:
                    raise EOFError("closed")
                buf.extend(c)
            res = bytes(buf[:n])
            del buf[:n]
            return res

        for m in sub_msgs:
            send_frame(0x1, json.dumps(m).encode())

        msgs = []
        deadline = time.monotonic() + listen_s
        while time.monotonic() < deadline and len(msgs) < 80:
            sock.settimeout(max(0.2, deadline - time.monotonic()))
            try:
                h2 = read_exact(2)
            except (socket.timeout, EOFError):
                break
            op = h2[0] & 0x0F
            masked = (h2[1] & 0x80) != 0
            ln = h2[1] & 0x7F
            if ln == 126:
                ln = struct.unpack("!H", read_exact(2))[0]
            elif ln == 127:
                ln = struct.unpack("!Q", read_exact(8))[0]
            mk = read_exact(4) if masked else None
            pay = read_exact(ln) if ln > 0 else b""
            if masked and mk:
                pay = bytes(b ^ mk[i & 3] for i, b in enumerate(pay))
            if op == 0x9:
                send_frame(0xA, pay)
            elif op == 0x1:
                msgs.append(pay.decode("utf-8", errors="replace"))
            elif op == 0x8:
                break
        sock.close()
        return {"ok": True, "msg_count": len(msgs), "msgs": msgs}
    except Exception as e:
        return {"ok": False, "error": str(e)}


def deep_bulk():
    out = {}
    # 1. Check docs for exact REST L2 & trades paths + Terms restricted jurisdictions
    dl2 = req("https://docs.bulk.trade/api-reference/getL2Book.md")
    if dl2["ok"]:
        out["docs_l2_snip"] = dl2["text"][:1000]
    tos = req("https://bulk.trade/terms")
    if tos["ok"]:
        txt = re.sub(r"<script[^>]*>.*?</script>", " ", tos["text"], flags=re.S | re.I)
        txt = re.sub(r"<[^>]+>", " ", txt)
        txt = re.sub(r"\s+", " ", txt)
        idx = txt.lower().find("restricted")
        out["tos_restricted_snip"] = txt[max(0, idx - 100) : idx + 2200] if idx != -1 else txt[:1200]
        out["tos_mentions_australia"] = "australia" in txt.lower()

    # 2. Fetch tickers for top symbols via /api/v1/ticker/{sym}
    ei = req("https://exchange-api.bulk.trade/api/v1/exchangeInfo")
    syms = [m["symbol"] for m in json.loads(ei["text"])] if ei["ok"] else []
    out["total_symbols"] = len(syms)
    sample_syms = ["BTC-USD", "ETH-USD", "SOL-USD", "HYPE-USD", "AAPL-USD", "NVDA-USD", "TSLA-USD", "MU-USD", "LIT-USD", "MON-USD"]
    sample_syms = [s for s in sample_syms if s in syms]
    tickers = {}
    for s in sample_syms:
        r = req(f"https://exchange-api.bulk.trade/api/v1/ticker/{s}")
        if r["ok"]:
            td = json.loads(r["text"])
            tickers[s] = {
                "lastPrice": td.get("lastPrice"),
                "quoteVolume": td.get("quoteVolume"),
                "volume": td.get("volume"),
                "openInterest": td.get("openInterest"),
                "fundingRate": td.get("fundingRate"),
                "bidPrice": td.get("bidPrice"),
                "askPrice": td.get("askPrice"),
            }
    out["sample_tickers"] = tickers

    # 3. Live WebSocket l2Snapshot + trades on wss://mainnet-ws1.bulk.trade
    subs = [
        {
            "method": "subscribe",
            "subscription": [
                {"type": "l2Snapshot", "symbol": "BTC-USD"},
                {"type": "l2Snapshot", "symbol": "SOL-USD"},
                {"type": "l2Snapshot", "symbol": "HYPE-USD"},
                {"type": "l2Snapshot", "symbol": "AAPL-USD"},
                {"type": "l2Snapshot", "symbol": "NVDA-USD"},
                {"type": "trades", "symbol": "BTC-USD"},
                {"type": "trades", "symbol": "SOL-USD"},
                {"type": "trades", "symbol": "HYPE-USD"},
                {"type": "trades", "symbol": "AAPL-USD"},
            ],
        }
    ]
    wsr = ws_collect("wss://mainnet-ws1.bulk.trade", subs, listen_s=12.0)
    out["ws_ok"] = wsr["ok"]
    out["ws_err"] = wsr.get("error")
    out["ws_msg_count"] = wsr.get("msg_count", 0)
    books = {}
    trades = {}
    raw_samples = []
    if wsr["ok"]:
        for m in wsr["msgs"]:
            if len(raw_samples) < 4:
                raw_samples.append(m[:300])
            try:
                d = json.loads(m)
            except Exception:
                continue
            tp = d.get("type")
            data = d.get("data") if isinstance(d.get("data"), dict) else d
            sym = data.get("symbol") or d.get("symbol")
            if tp == "l2Snapshot" and sym:
                lvls = data.get("levels")
                bids_raw = lvls[0] if isinstance(lvls, list) and len(lvls) >= 2 else data.get("bids", [])
                asks_raw = lvls[1] if isinstance(lvls, list) and len(lvls) >= 2 else data.get("asks", [])
                def parse_s(arr):
                    res = []
                    for x in arr:
                        if isinstance(x, dict):
                            res.append((float(x.get("px") or x.get("price")), float(x.get("sz") or x.get("size"))))
                        elif isinstance(x, list):
                            res.append((float(x[0]), float(x[1])))
                    return res
                books[sym] = walk_book(sorted(parse_s(bids_raw), key=lambda x: -x[0]), sorted(parse_s(asks_raw), key=lambda x: x[0]))
            elif tp == "trades":
                tlist = d.get("data") if isinstance(d.get("data"), list) else (data.get("trades") if isinstance(data, dict) else [])
                s_key = sym or (tlist[0].get("symbol") if tlist and isinstance(tlist[0], dict) else "unknown")
                trades.setdefault(s_key, []).extend(tlist[:5] if isinstance(tlist, list) else [])
    out["ws_samples"] = raw_samples
    out["ws_books"] = books
    out["ws_trades_counts"] = {k: len(v) for k, v in trades.items()}
    out["ws_trades_sample"] = {k: v[:2] for k, v in trades.items()}
    return out


def deep_ondo():
    out = {}
    # 1. Inspect markets response in full detail (active vs disabled, fees!)
    mk = req("https://api.ondoperps.xyz/v1/markets")
    if mk["ok"]:
        md = json.loads(mk["text"])["result"]
        perps = md.get("perps", {}).get("tradingPairs", [])
        spots = md.get("spot", {}).get("tradingPairs", [])
        out["perps_total"] = len(perps)
        out["perps_enabled"] = sum(1 for p in perps if not p.get("disabled"))
        out["spots_total"] = len(spots)
        out["spots_enabled"] = sum(1 for p in spots if not p.get("disabled"))
        out["sample_perp_full"] = perps[0] if perps else None
        out["sample_perp_equity"] = next((p for p in perps if any(x in p.get("market", "") for x in ("NVDA", "AAPL", "SPY", "TSLA"))), None)
        out["perp_names_sample"] = [p.get("market") for p in perps[:20]]

    # 2. Try Ondo Perps (Architect/GTX-style!) REST & WS endpoints
    # Notice `.P` suffix (`AAVE-USD.P`) & `result.perps.tradingPairs` — check actual API paths from ondoperps.xyz JS bundle!
    home = req("https://ondoperps.xyz/")
    js_urls = []
    if home["ok"]:
        js_urls = re.findall(r"/_next/static/chunks/[^\"]+\.js", home["text"])
        out["js_chunks_found"] = len(js_urls)

    # Probe common paths on api.ondoperps.xyz AND ws.ondoperps.xyz
    test_paths = [
        "https://api.ondoperps.xyz/v1/market-data/orderbook?market=BTC-USD.P",
        "https://api.ondoperps.xyz/v1/marketdata/orderbook?market=BTC-USD.P",
        "https://api.ondoperps.xyz/v1/l2?market=BTC-USD.P",
        "https://api.ondoperps.xyz/v1/perps/orderbook/BTC-USD.P",
        "https://api.ondoperps.xyz/v1/orderbooks/BTC-USD.P",
        "https://api.ondoperps.xyz/v1/tickers/BTC-USD.P",
        "https://api.ondoperps.xyz/v1/stats",
        "https://api.ondoperps.xyz/v1/perps/stats",
        "https://api.ondoperps.xyz/v1/markets/BTC-USD.P/orderbook",
        "https://api.ondoperps.xyz/v1/markets/BTC-USD.P/trades",
        "https://api.ondoperps.xyz/v1/markets/BTC-USD.P/ticker",
        "https://api.ondoperps.xyz/v1/candles?market=BTC-USD.P",
        "https://api.ondoperps.xyz/v1/perps/summary",
        "https://api.ondoperps.xyz/v1/summary",
    ]
    path_hits = {}
    for u in test_paths:
        r = req(u, timeout=6)
        if r["ok"] or (r.get("status") and r.get("status") != 404):
            path_hits[u] = {"status": r.get("status"), "snip": (r.get("text") or r.get("body", ""))[:300]}
    out["path_hits"] = path_hits

    # Scan first 8 JS chunks for `api.ondoperps` / `wss://` / `/v1/` endpoints and terms URL
    discovered_api = set()
    discovered_ws = set()
    terms_links = set()
    for ju in js_urls[:12]:
        jr = req("https://ondoperps.xyz" + ju, timeout=8)
        if jr["ok"]:
            t = jr["text"]
            for m in re.findall(r"wss://[a-zA-Z0-9._/\-]+", t):
                discovered_ws.add(m)
            for m in re.findall(r"/v1/[a-zA-Z0-9._/\-{}$]+", t):
                if len(m) < 70:
                    discovered_api.add(m)
            for m in re.findall(r"https://[^\s\"']*(?:term|legal|restrict)[^\s\"']*", t, flags=re.I):
                terms_links.add(m)
    out["discovered_ws"] = sorted(discovered_ws)[:15]
    out["discovered_api_paths"] = sorted(discovered_api)[:35]
    out["terms_links"] = sorted(terms_links)[:10]
    return out


def deep_evedex():
    out = {}
    # 1. Inspect raw response of /api/market/{id}/deep and /recent-trades AND /orderbook
    for url in [
        "https://exchange-api.evedex.com/api/market/eth-usd/deep",
        "https://exchange-api.evedex.com/api/market/ETHUSD/deep",
        "https://exchange-api.evedex.com/api/market/eth-usd/recent-trades",
        "https://exchange-api.evedex.com/api/market/ETHUSD/recent-trades",
        "https://exchange-api.evedex.com/api/market/instrument/ETHUSD/deep",
        "https://exchange-api.evedex.com/api/market/order-book?instrument=ETHUSD",
        "https://exchange-api.evedex.com/api/market/ETHUSD/order-book",
    ]:
        r = req(url, timeout=8)
        out["raw_" + url.split("api/")[1]] = {"status": r.get("status"), "len": len(r.get("text", "")), "snip": (r.get("text") or r.get("body", ""))[:400]}

    # 2. Fetch EVEDEX official fees & Terms of Use markdown
    for k, u in [
        ("fees_md", "https://docs.evedex.com/key-features-and-components/trading-fees.md"),
        ("terms_md", "https://docs.evedex.com/legal/global/terms-of-use.md"),
    ]:
        r = req(u, timeout=10)
        if r["ok"]:
            txt = r["text"]
            out[k] = {
                "status": r["status"],
                "len": len(txt),
                "mentions_australia": "australia" in txt.lower(),
                "excerpt": txt[:2200],
            }
            if k == "terms_md":
                idx = txt.lower().find("prohibited")
                if idx == -1:
                    idx = txt.lower().find("restricted")
                if idx != -1:
                    out["terms_restricted_excerpt"] = txt[max(0, idx - 100) : idx + 2000]
        else:
            out[k] = {"status": r.get("status"), "error": r.get("error")}
    return out


def main():
    out = {
        "utc": datetime.now(timezone.utc).isoformat(),
        "bulk": deep_bulk(),
        "ondo_perps": deep_ondo(),
        "evedex": deep_evedex(),
    }
    path = "/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/cex/raw/wave2/probe_2026_clobs_deep.json"
    with open(path, "w", encoding="utf-8") as f:
        json.dump(out, f, indent=2)
    print(f"Saved {path} ({len(json.dumps(out))/1024:.1f} KB)")


if __name__ == "__main__":
    main()
