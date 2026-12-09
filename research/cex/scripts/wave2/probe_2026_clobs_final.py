#!/usr/bin/env python3
"""
Wave 2A Final Surgical Probe for Bulk, EVEDEX, and Ondo Perps (strictly read-only).
1. Bulk: Exact Restricted Jurisdictions clause in bulk.trade/terms (Australia check!),
   live L2 spread/walk on BTC/SOL/ETH/HYPE/AAPL/NVDA via wss://mainnet-ws1.bulk.trade,
   and volume census across all 44 markets.
2. EVEDEX: Live L2 books + recent-trades wash/print audit across 8 markets (majors + alts + equities),
   plus exact primary docs (trading-fees.md, terms-of-use-global.md, terms-of-use-interface.md).
3. Ondo Perps: Extract exact API/WS/ToS URLs from JS chunks + probe live orderbook/trades/WS + ToS.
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


def req(url, timeout=12):
    r = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7)", "Accept": "*/*"})
    try:
        with urllib.request.urlopen(r, timeout=timeout) as resp:
            return {"ok": True, "status": resp.status, "text": resp.read().decode("utf-8", errors="replace")}
    except urllib.error.HTTPError as e:
        return {"ok": False, "status": e.code, "error": str(e)}
    except Exception as e:
        return {"ok": False, "status": None, "error": str(e)}


def walk_book(bids, asks):
    if not bids or not asks:
        return {"error": "empty", "n_bids": len(bids), "n_asks": len(asks)}
    bb, ba = bids[0][0], asks[0][0]
    if bb <= 0 or ba <= 0 or ba < bb:
        return {"error": f"bad_bbo:{bb}/{ba}"}
    mid = 0.5 * (bb + ba)
    spr = (ba - bb) / mid * 1e4
    t5b = sum(p * q for p, q in bids[:5])
    t5a = sum(p * q for p, q in asks[:5])

    def sw(lvls, target, is_buy):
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

    w500b, w500s = sw(asks, 500, True), sw(bids, 500, False)
    w2kb, w2ks = sw(asks, 2000, True), sw(bids, 2000, False)
    return {
        "best_bid": bb,
        "best_ask": ba,
        "spread_bps": round(spr, 3),
        "t5_min_usd": round(min(t5b, t5a), 2),
        "walk_500_rt_bps": round(w500b + w500s, 3) if (w500b is not None and w500s is not None) else None,
        "walk_2000_rt_bps": round(w2kb + w2ks, 3) if (w2kb is not None and w2ks is not None) else None,
        "n_bids": len(bids),
        "n_asks": len(asks),
    }


def ws_bulk_books():
    url = "wss://mainnet-ws1.bulk.trade"
    u = urlparse(url)
    buf = bytearray()
    raw_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    raw_sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    raw_sock.settimeout(8.0)
    sock = ssl.create_default_context().wrap_socket(raw_sock, server_hostname=u.hostname)
    sock.connect((u.hostname, 443))
    key = base64.b64encode(os.urandom(16)).decode()
    sock.sendall(
        f"GET / HTTP/1.1\r\nHost: {u.hostname}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
        f"Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n".encode()
    )
    while b"\r\n\r\n" not in buf:
        buf.extend(sock.recv(65536))
    sep = buf.index(b"\r\n\r\n")
    del buf[: sep + 4]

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

    syms = ["BTC-USD", "ETH-USD", "SOL-USD", "HYPE-USD", "AAPL-USD", "NVDA-USD"]
    sub = {"method": "subscribe", "subscription": [{"type": "l2Snapshot", "symbol": s} for s in syms] + [{"type": "trades", "symbol": s} for s in syms]}
    send_frame(0x1, json.dumps(sub).encode())

    books = {}
    trade_counts = {}
    trade_samples = {}
    deadline = time.monotonic() + 8.0
    while time.monotonic() < deadline:
        sock.settimeout(max(0.2, deadline - time.monotonic()))
        try:
            h2 = read_exact(2)
        except Exception:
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
            continue
        if op != 0x1:
            continue
        try:
            d = json.loads(pay.decode("utf-8", errors="replace"))
        except Exception:
            continue
        if d.get("type") == "l2Snapshot":
            bk = d.get("data", {}).get("book", {})
            sym = bk.get("symbol")
            lvls = bk.get("levels", [[], []])
            if sym and len(lvls) >= 2:
                bids = sorted([(float(x["px"]), float(x["sz"])) for x in lvls[0]], key=lambda x: -x[0])
                asks = sorted([(float(x["px"]), float(x["sz"])) for x in lvls[1]], key=lambda x: x[0])
                books[sym] = walk_book(bids, asks)
        elif d.get("type") == "trades":
            tlist = d.get("data", [])
            if isinstance(tlist, dict):
                tlist = tlist.get("trades", [])
            for t in tlist:
                s = t.get("s") or t.get("symbol") or "unk"
                trade_counts[s] = trade_counts.get(s, 0) + 1
                if s not in trade_samples:
                    trade_samples[s] = t
    try:
        sock.close()
    except Exception:
        pass
    return {"books": books, "trade_counts_8s": trade_counts, "trade_samples": trade_samples}


def run_bulk():
    out = {}
    tos = req("https://bulk.trade/terms")
    if tos["ok"]:
        txt = re.sub(r"<script[^>]*>.*?</script>", " ", tos["text"], flags=re.S | re.I)
        txt = re.sub(r"<[^>]+>", " ", txt)
        txt = re.sub(r"\s+", " ", txt)
        hits = []
        for m in re.finditer(r"(?i)australia", txt):
            hits.append(txt[max(0, m.start() - 250) : m.end() + 350])
        out["australia_contexts"] = hits[:4]
        rj = re.search(r"(?i)restricted jurisdictions[\"”']?\s*(?:means|includes|:).{0,2000}", txt)
        if rj:
            out["restricted_jurisdictions_def"] = rj.group(0)
    # Volume across ALL 44 symbols via /api/v1/stats
    st = req("https://exchange-api.bulk.trade/api/v1/stats")
    if st["ok"]:
        sd = json.loads(st["text"])
        out["stats_total_vol_usd"] = sd.get("volume", {}).get("totalUsd")
        out["stats_total_oi_usd"] = sd.get("openInterest", {}).get("totalUsd")
        # Check per-symbol volume in stats if present
        out["stats_keys"] = list(sd.keys())
        if isinstance(sd.get("volume"), dict):
            out["stats_vol_keys"] = list(sd["volume"].keys())[:10]
    # Check active non-zero tickers across all 44
    ei = req("https://exchange-api.bulk.trade/api/v1/exchangeInfo")
    nonzero = []
    if ei["ok"]:
        for m in json.loads(ei["text"]):
            s = m["symbol"]
            r = req(f"https://exchange-api.bulk.trade/api/v1/ticker/{s}", timeout=6)
            if r["ok"]:
                td = json.loads(r["text"])
                qv = float(td.get("quoteVolume") or 0)
                if qv > 0:
                    nonzero.append({"symbol": s, "quoteVolume": round(qv, 2), "openInterest": td.get("openInterest"), "lastPrice": td.get("lastPrice")})
    out["nonzero_vol_markets"] = sorted(nonzero, key=lambda x: -x["quoteVolume"])
    out["ws_live"] = ws_bulk_books()
    return out


def run_evedex():
    out = {}
    inst = req("https://exchange-api.evedex.com/api/market/instrument")
    arr = json.loads(inst["text"]) if inst["ok"] else []
    # Pick mix: ETHUSD, BTCUSD, SOLUSD, plus mid/tail crypto & equity perps
    by_name = {x["name"]: x for x in arr}
    pick = ["ETHUSD", "BTCUSD", "SOLUSD", "DOGEUSD", "SUIUSD", "1000BONKUSD", "NVDAUSD", "AAPLUSD", "AMDUSD", "TSLAUSD", "OPENAIUSD"]
    pick = [p for p in pick if p in by_name]
    if len(pick) < 8:
        pick += [x["name"] for x in arr if x["name"] not in pick][: 8 - len(pick)]

    markets_audit = {}
    now_s = time.time()
    for nm in pick:
        info = by_name[nm]
        br = req(f"https://exchange-api.evedex.com/api/market/{nm}/deep")
        book = None
        if br["ok"]:
            bd = json.loads(br["text"])
            bids = sorted([(float(x["price"]), float(x["quantity"])) for x in bd.get("bids", [])], key=lambda x: -x[0])
            asks = sorted([(float(x["price"]), float(x["quantity"])) for x in bd.get("asks", [])], key=lambda x: x[0])
            book = walk_book(bids, asks)
        tr = req(f"https://exchange-api.evedex.com/api/market/{nm}/recent-trades")
        t_audit = {}
        if tr["ok"]:
            tl = json.loads(tr["text"])
            if isinstance(tl, list) and tl:
                ts_list = []
                usd_tot = 0.0
                for t in tl:
                    iso = t.get("createdAt", "")
                    try:
                        dt = datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp()
                        ts_list.append(dt)
                    except Exception:
                        pass
                    usd_tot += float(t.get("fillPrice", 0)) * float(t.get("fillQuantity", 0))
                ts_list.sort()
                dts_ms = [(b - a) * 1000.0 for a, b in zip(ts_list, ts_list[1:])]
                span_s = ts_list[-1] - ts_list[0] if len(ts_list) >= 2 else 0
                rep_vol_base = float(info.get("volume") or 0)
                rep_vol_usd = rep_vol_base * float(info.get("lastPrice") or 0)
                obs_24h = (usd_tot / span_s * 86400.0) if span_s > 2 else None
                t_audit = {
                    "n": len(tl),
                    "last_age_s": round(now_s - ts_list[-1], 2) if ts_list else None,
                    "span_s": round(span_s, 1),
                    "prints_per_min": round(len(tl) / span_s * 60.0, 2) if span_s > 1 else None,
                    "zero_ms_dt_pct": round(100.0 * sum(1 for x in dts_ms if x < 1.0) / len(dts_ms), 1) if dts_ms else None,
                    "rep_vol_usd_est": round(rep_vol_usd, 2),
                    "obs_24h_usd": round(obs_24h, 2) if obs_24h else None,
                    "obs_to_rep": round(obs_24h / rep_vol_usd, 3) if (obs_24h and rep_vol_usd > 0) else None,
                }
        markets_audit[nm] = {"book": book, "trades": t_audit, "lastPrice": info.get("lastPrice"), "oi": info.get("openInterest")}
    out["markets_audit"] = markets_audit

    # Fetch exact fees & Terms of Use markdown
    for k, u in [
        ("fees", "https://docs.evedex.com/key-features-and-components/trading-platform-and-matching-engine/trading-fees.md"),
        ("terms_global", "https://docs.evedex.com/legal/global/terms-of-use-global.md"),
        ("terms_interface", "https://docs.evedex.com/legal/global/terms-of-use-interface.md"),
    ]:
        r = req(u)
        if r["ok"]:
            txt = r["text"]
            out[k] = {"len": len(txt), "mentions_australia": "australia" in txt.lower()}
            if k == "fees":
                out[k]["excerpt"] = txt[:2500]
            else:
                m = re.search(r"(?i)(restricted|prohibited)\s+(jurisdiction|territor|countr|person).{0,1800}", txt, flags=re.S)
                out[k]["restricted_excerpt"] = m.group(0) if m else txt[:1200]
    return out


def run_ondo():
    out = {}
    # Scan ALL JS chunks on ondoperps.xyz for websocket URLs, api paths, and legal/terms URLs
    home = req("https://ondoperps.xyz/")
    chunks = re.findall(r"/_next/static/chunks/[^\"]+\.js", home["text"]) if home["ok"] else []
    ws_hits, api_hits, legal_hits = set(), set(), set()
    for ch in chunks[:25]:
        jr = req("https://ondoperps.xyz" + ch, timeout=8)
        if not jr["ok"]:
            continue
        t = jr["text"]
        for m in re.findall(r"wss?://[a-zA-Z0-9._/\-:]+", t):
            ws_hits.add(m)
        for m in re.findall(r"https://api\.ondoperps\.xyz[^\s\"'`]+", t):
            api_hits.add(m)
        for m in re.findall(r"[\"'](/v1/[a-zA-Z0-9_\-/{}.]+)[\"']", t):
            api_hits.add(m)
        for m in re.findall(r"https://[^\s\"']*(?:term|legal|ondo\.finance|ondoperps)[^\s\"']*", t, flags=re.I):
            if any(w in m.lower() for w in ("term", "legal", "restrict", "doc", "api")):
                legal_hits.add(m)
    out["ws_hits"] = sorted(ws_hits)
    out["api_hits"] = sorted(api_hits)[:40]
    out["legal_hits"] = sorted(legal_hits)[:20]

    # Try ws.ondoperps.xyz / stream.ondoperps.xyz / api.ondoperps.xyz/v1/ws
    ws_probes = {}
    for wurl in sorted(ws_hits | {"wss://api.ondoperps.xyz/v1/ws", "wss://ws.ondoperps.xyz/v1/ws", "wss://ws.ondoperps.xyz"}):
        if not wurl.startswith("wss://") or "ondo" not in wurl:
            continue
        u = urlparse(wurl)
        try:
            s = socket.create_connection((u.hostname, 443), timeout=5)
            ss = ssl.create_default_context().wrap_socket(s, server_hostname=u.hostname)
            key = base64.b64encode(os.urandom(16)).decode()
            path = (u.path or "/") + (("?" + u.query) if u.query else "")
            ss.sendall(f"GET {path} HTTP/1.1\r\nHost: {u.hostname}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n".encode())
            resp = ss.recv(1024).decode("latin1", errors="replace").split("\r\n")[0]
            ss.close()
            ws_probes[wurl] = resp
        except Exception as e:
            ws_probes[wurl] = f"ERR:{e}"
    out["ws_probes"] = ws_probes

    # Probe any discovered /v1/... REST endpoints
    rest_probes = {}
    for p in sorted(api_hits):
        if p.startswith("/v1/") and "{" not in p:
            r = req("https://api.ondoperps.xyz" + p, timeout=6)
            rest_probes[p] = {"status": r.get("status"), "snip": (r.get("text") or r.get("error", ""))[:220]}
    out["rest_probes"] = rest_probes
    return out


def main():
    out = {
        "utc": datetime.now(timezone.utc).isoformat(),
        "bulk": run_bulk(),
        "evedex": run_evedex(),
        "ondo_perps": run_ondo(),
    }
    path = "/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/cex/raw/wave2/probe_2026_clobs_final.json"
    with open(path, "w", encoding="utf-8") as f:
        json.dump(out, f, indent=2)
    print(f"Saved {path} ({len(json.dumps(out))/1024:.1f} KB)")


if __name__ == "__main__":
    main()
