#!/usr/bin/env python3
"""
Wave 2A Direct Probe of Newly Discovered 2026 CLOBs: Bulk (bulk.trade), Ondo Perps (ondoperps.xyz), EVEDEX (evedex.com).
Probes live REST + WebSocket L2 orderbooks, recent trade tapes, market volumes, and official ToS/AU restrictions.
100% pure Python stdlib (no external deps).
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


def ws_collect(url, sub_msgs, listen_s=8.0, extra_headers=None):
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
        hdrs = f"GET {path} HTTP/1.1\r\nHost: {host}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\nUser-Agent: Mozilla/5.0\r\n"
        if extra_headers:
            for k, v in extra_headers.items():
                hdrs += f"{k}: {v}\r\n"
        sock.sendall((hdrs + "\r\n").encode())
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
        while time.monotonic() < deadline and len(msgs) < 40:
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


def probe_bulk():
    out = {}
    # 1. Exchange Info + Tickers + REST L2/trades checks
    ei = req("https://exchange-api.bulk.trade/api/v1/exchangeInfo")
    if ei["ok"]:
        mkts = json.loads(ei["text"])
        out["exchange_info_count"] = len(mkts)
        out["symbols_sample"] = [m.get("symbol") for m in mkts[:25]]
    else:
        out["exchange_info_err"] = ei

    # Check Bulk REST endpoints documented in docs.bulk.trade
    for name, url in [
        ("tickers", "https://exchange-api.bulk.trade/api/v1/tickers"),
        ("ticker_btc", "https://exchange-api.bulk.trade/api/v1/ticker/BTC-USD"),
        ("ticker_aapl", "https://exchange-api.bulk.trade/api/v1/ticker/AAPL-USD"),
        ("l2_btc", "https://exchange-api.bulk.trade/api/v1/l2Book/BTC-USD"),
        ("l2_aapl", "https://exchange-api.bulk.trade/api/v1/l2Book/AAPL-USD"),
        ("trades_btc", "https://exchange-api.bulk.trade/api/v1/trades/BTC-USD"),
        ("trades_aapl", "https://exchange-api.bulk.trade/api/v1/trades/AAPL-USD"),
        ("stats", "https://exchange-api.bulk.trade/api/v1/stats"),
        ("tos_terms", "https://bulk.trade/terms"),
        ("docs_ws", "https://docs.bulk.trade/api-reference/websocket.md"),
        ("docs_l2", "https://docs.bulk.trade/api-reference/getL2Book.md"),
    ]:
        r = req(url)
        if r["ok"]:
            out[name] = {"status": r["status"], "len": len(r["text"]), "snip": r["text"][:600]}
        else:
            out[name] = {"status": r.get("status"), "error": r.get("error")}

    # Parse tickers if ok
    if out.get("tickers", {}).get("status") == 200:
        t_raw = req("https://exchange-api.bulk.trade/api/v1/tickers")
        if t_raw["ok"]:
            td = json.loads(t_raw["text"])
            if isinstance(td, list):
                by_vol = sorted(td, key=lambda x: float(x.get("quoteVolume") or x.get("volume") or 0), reverse=True)
                out["top_tickers_by_vol"] = by_vol[:12]
                out["total_vol_usd"] = round(sum(float(x.get("quoteVolume") or x.get("volume") or 0) for x in td), 2)

    # 2. Live WebSocket probe on wss://mainnet-ws1.bulk.trade
    subs = [
        {"method": "subscribe", "subscription": [{"type": "l2Book", "symbol": "BTC-USD"}, {"type": "l2Book", "symbol": "AAPL-USD"}, {"type": "l2Book", "symbol": "SOL-USD"}, {"type": "trades", "symbol": "BTC-USD"}, {"type": "trades", "symbol": "AAPL-USD"}]}
    ]
    wsr = ws_collect("wss://mainnet-ws1.bulk.trade", subs, listen_s=8.0)
    out["ws_mainnet"] = {"ok": wsr["ok"], "error": wsr.get("error"), "msg_count": wsr.get("msg_count", 0)}
    books_parsed = {}
    trades_seen = []
    if wsr["ok"]:
        out["ws_samples"] = [m[:350] for m in wsr["msgs"][:5]]
        for m in wsr["msgs"]:
            try:
                d = json.loads(m)
            except Exception:
                continue
            tp = d.get("type") or d.get("channel")
            data = d.get("data") if isinstance(d.get("data"), dict) else d
            sym = data.get("symbol")
            if tp == "l2Book" or ("levels" in data):
                lvls = data.get("levels", [[], []])
                if len(lvls) >= 2 and sym:
                    def parse_side(arr):
                        res = []
                        for x in arr:
                            if isinstance(x, dict):
                                res.append((float(x.get("px") or x.get("price")), float(x.get("sz") or x.get("size"))))
                            elif isinstance(x, list):
                                res.append((float(x[0]), float(x[1])))
                        return res
                    books_parsed[sym] = walk_book(parse_side(lvls[0]), parse_side(lvls[1]))
            if tp == "trades" or (isinstance(d.get("data"), list) and "trade" in str(tp).lower()):
                trades_seen.append(str(d)[:240])
    out["ws_books_parsed"] = books_parsed
    out["ws_trades_count"] = len(trades_seen)
    out["ws_trades_sample"] = trades_seen[:5]
    return out


def probe_ondo():
    out = {}
    mk = req("https://api.ondoperps.xyz/v1/markets")
    if mk["ok"]:
        md = json.loads(mk["text"])
        out["markets_top_keys"] = list(md.keys())
        res = md.get("result", {})
        out["result_keys"] = list(res.keys()) if isinstance(res, dict) else type(res).__name__
        if isinstance(res, dict):
            for k, v in res.items():
                if isinstance(v, dict):
                    out[f"section_{k}"] = {sk: (len(sv) if isinstance(sv, list) else str(sv)[:120]) for sk, sv in v.items()}
                    for sk, sv in v.items():
                        if isinstance(sv, list) and sv:
                            out[f"sample_{k}_{sk}"] = sv[:3]
                elif isinstance(v, list):
                    out[f"section_{k}_len"] = len(v)
                    out[f"sample_{k}"] = v[:3]
    else:
        out["markets_err"] = mk

    # Probe candidate Ondo Perps book/ticker/trade/perp endpoints + OpenAPI/docs/terms
    for name, url in [
        ("v1_perps_markets", "https://api.ondoperps.xyz/v1/perps/markets"),
        ("v1_tickers", "https://api.ondoperps.xyz/v1/tickers"),
        ("v1_orderbook_spy", "https://api.ondoperps.xyz/v1/orderbook?market=SPYon-USDC"),
        ("v1_orderbook_spyp", "https://api.ondoperps.xyz/v1/perps/orderbook?market=SPY-PERP"),
        ("v1_book_nvda", "https://api.ondoperps.xyz/v1/book?market=NVDA-PERP"),
        ("v1_depth_spy", "https://api.ondoperps.xyz/v1/depth?symbol=SPYon-USDC"),
        ("v1_trades_spy", "https://api.ondoperps.xyz/v1/trades?market=SPYon-USDC"),
        ("v1_openapi", "https://api.ondoperps.xyz/openapi.json"),
        ("v1_docs", "https://api.ondoperps.xyz/docs"),
        ("ondo_terms", "https://ondoperps.xyz/terms"),
        ("ondo_tos", "https://ondoperps.xyz/terms-of-service"),
        ("ondo_home_js", "https://ondoperps.xyz/"),
    ]:
        r = req(url)
        if r["ok"]:
            out[name] = {"status": r["status"], "len": len(r["text"]), "snip": r["text"][:500]}
        else:
            out[name] = {"status": r.get("status"), "error": r.get("error"), "body": r.get("body", "")[:150]}
    return out


def probe_evedex():
    out = {}
    inst = req("https://exchange-api.evedex.com/api/market/instrument")
    if inst["ok"]:
        arr = json.loads(inst["text"])
        out["instrument_count"] = len(arr)
        # Sort by volume if present
        out["sample_instrument"] = arr[0] if arr else None
        vols = []
        for x in arr:
            v = float(x.get("volume") or x.get("volume24h") or x.get("quoteVolume") or 0)
            vols.append((v, x.get("id"), x.get("name"), x.get("lastPrice"), x.get("markPrice"), x.get("openInterest")))
        vols.sort(reverse=True)
        out["top_10_by_vol"] = vols[:10]
        out["bottom_5_by_vol"] = vols[-5:]
        out["total_vol"] = round(sum(x[0] for x in vols), 2)
    else:
        out["inst_err"] = inst

    # Probe L2 orderbook + recent trades on ETH-USD + 3 alt tails
    # Check IDs from sample
    test_ids = ["eth-usd", "btc-usd", "sol-usd", "doge-usd", "bonk-usd", "sui-usd", "xrp-usd", "pepe-usd", "arb-usd"]
    if inst["ok"]:
        avail = [x.get("id") for x in json.loads(inst["text"])]
        test_ids = [x for x in test_ids if x in avail] + [x for x in avail if x not in test_ids][:4]
        test_ids = test_ids[:8]

    books = {}
    trades = {}
    for iid in test_ids:
        # Try exact EVEDEX market depth/trades routes
        br = req(f"https://exchange-api.evedex.com/api/market/{iid}/deep")
        if not br["ok"]:
            br = req(f"https://exchange-api.evedex.com/api/market/{iid}/depth")
        if br["ok"]:
            bd = json.loads(br["text"])
            # EVEDEX /deep schema: {bids: [{price, quantity}], asks: [{price, quantity}]} or list
            def parse_ev(arr):
                res = []
                for x in arr:
                    if isinstance(x, dict):
                        res.append((float(x.get("price") or x.get("p")), float(x.get("quantity") or x.get("q") or x.get("amount") or x.get("size"))))
                    elif isinstance(x, list):
                        res.append((float(x[0]), float(x[1])))
                return res
            bids = sorted(parse_ev(bd.get("bids", [])), key=lambda x: -x[0])
            asks = sorted(parse_ev(bd.get("asks", [])), key=lambda x: x[0])
            books[iid] = walk_book(bids, asks)
        else:
            books[iid] = {"error": br.get("status") or br.get("error")}

        tr = req(f"https://exchange-api.evedex.com/api/market/{iid}/recent-trades")
        if not tr["ok"]:
            tr = req(f"https://exchange-api.evedex.com/api/market/{iid}/trades")
        if tr["ok"]:
            td = json.loads(tr["text"])
            tlist = td if isinstance(td, list) else td.get("list") or td.get("trades") or td.get("data") or []
            if tlist:
                # Inspect timestamps
                t0_sample = tlist[0]
                trades[iid] = {"n": len(tlist), "latest": t0_sample, "oldest": tlist[-1]}
            else:
                trades[iid] = {"n": 0}
        else:
            trades[iid] = {"error": tr.get("status") or tr.get("error")}

    out["books"] = books
    out["trades"] = trades

    # Check EVEDEX docs for terms/restricted countries & fees
    for name, url in [
        ("evedex_fees_md", "https://docs.evedex.com/product/trading-fees.md"),
        ("evedex_terms_api", "https://evedex.com/terms-of-use"),
        ("evedex_legal_md", "https://docs.evedex.com/legal/terms-of-use.md"),
    ]:
        r = req(url)
        out[name] = {"status": r.get("status"), "len": len(r.get("text", "")), "snip": r.get("text", "")[:500]}
    return out


def main():
    out = {
        "utc": datetime.now(timezone.utc).isoformat(),
        "bulk": probe_bulk(),
        "ondo_perps": probe_ondo(),
        "evedex": probe_evedex(),
    }
    path = "/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/cex/raw/wave2/probe_2026_clobs.json"
    with open(path, "w", encoding="utf-8") as f:
        json.dump(out, f, indent=2)
    print(f"Saved {path} ({len(json.dumps(out))/1024:.1f} KB)")


if __name__ == "__main__":
    main()
