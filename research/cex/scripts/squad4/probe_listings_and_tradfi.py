#!/usr/bin/env python3
"""Track 4: Live-probe (A) direct unauthenticated exchange listing/delisting/param-change endpoints
and (B) free direct/near-direct TradFi reference feeds (Pyth Hermes SSE, Swissquote FX/Metals ECN,
Binance TradFi/Gold, Cboe, Yahoo Finance, Alpaca/Finnhub auth checks, Hyperliquid/Lighter oracles).
"""
from __future__ import annotations

import asyncio
import json
import os
import ssl
import sys
import time
import urllib.parse
from collections import Counter
from typing import Any

sys.path.insert(0, os.path.dirname(__file__))
from ws_http_lib import SimpleAsyncWS, capture_ws_stream, http_json, stats_summary, utc_iso

RAW_OUT = "/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/cex/raw/squad4/track4_listings_and_tradfi.json"


def probe_listing_and_param_endpoints() -> dict[str, Any]:
    """Probe direct exchange catalog & announcement APIs for Day-0 listing/delisting/param changes."""
    res: dict[str, Any] = {}

    # 1. Binance Futures exchangeInfo + fundingInfo + CMS announcements
    bf_info = http_json("https://fapi.binance.com/fapi/v1/exchangeInfo", timeout=12.0)
    bf_entry = {k: bf_info.get(k) for k in ("ok", "status", "rtt_ms", "bytes", "headers", "error")}
    if bf_info.get("ok") and isinstance(bf_info.get("json"), dict):
        syms = bf_info["json"].get("symbols") or []
        perps = [s for s in syms if s.get("contractType") == "PERPETUAL"]
        # Sort by onboardDate descending to see newest listings!
        perps_sorted = sorted(perps, key=lambda s: int(s.get("onboardDate") or 0), reverse=True)
        bf_entry["total_symbols"] = len(syms)
        bf_entry["perpetual_count"] = len(perps)
        bf_entry["tradfi_like_symbols"] = [
            s["symbol"]
            for s in syms
            if any(
                tok in s.get("symbol", "")
                for tok in ("XAU", "XAG", "PAXG", "NVDA", "TSLA", "AAPL", "AMZN", "META", "GOOGL", "SPX", "EUR", "JPY", "WTI", "CL", "SILVER", "GOLD")
            )
        ][:25]
        bf_entry["newest_5_listings"] = [
            {
                "symbol": s.get("symbol"),
                "status": s.get("status"),
                "onboardDate": s.get("onboardDate"),
                "deliveryDate": s.get("deliveryDate"),
            }
            for s in perps_sorted[:5]
        ]
    res["binance_fapi_exchangeInfo"] = bf_entry

    bf_fund = http_json("https://fapi.binance.com/fapi/v1/fundingInfo")
    res["binance_fapi_fundingInfo"] = {
        **{k: bf_fund.get(k) for k in ("ok", "status", "rtt_ms", "bytes", "headers", "error")},
        "override_count": len(bf_fund["json"]) if isinstance(bf_fund.get("json"), list) else None,
        "sample": bf_fund["json"][:3] if isinstance(bf_fund.get("json"), list) else None,
    }

    # Binance CMS announcement JSON (official web backend)
    bn_cms = http_json(
        "https://www.binance.com/bapi/composite/v1/public/cms/article/list/query?type=1&catalogId=48&pageNo=1&pageSize=5",
        headers={"User-Agent": "Mozilla/5.0", "clienttype": "web"},
    )
    bn_cms_out = {k: bn_cms.get(k) for k in ("ok", "status", "rtt_ms", "bytes", "headers", "error", "body_preview")}
    if bn_cms.get("ok") and isinstance(bn_cms.get("json"), dict):
        cats = ((bn_cms["json"].get("data") or {}).get("catalogs") or [])
        arts = cats[0].get("articles", []) if cats else []
        bn_cms_out["article_count"] = len(arts)
        bn_cms_out["sample_titles"] = [
            {"id": a.get("id"), "title": a.get("title"), "releaseDate": a.get("releaseDate")} for a in arts[:3]
        ]
    res["binance_cms_announcements"] = bn_cms_out

    # 2. Bybit v5 instruments-info + announcements
    bb_inst = http_json("https://api.bybit.com/v5/market/instruments-info?category=linear&limit=1000")
    bb_out = {k: bb_inst.get(k) for k in ("ok", "status", "rtt_ms", "bytes", "headers", "error")}
    if bb_inst.get("ok") and isinstance(bb_inst.get("json"), dict):
        lst = ((bb_inst["json"].get("result") or {}).get("list") or [])
        lst_sorted = sorted(lst, key=lambda x: int(x.get("launchTime") or 0), reverse=True)
        bb_out["count"] = len(lst)
        bb_out["newest_5_listings"] = [
            {
                "symbol": x.get("symbol"),
                "status": x.get("status"),
                "launchTime": x.get("launchTime"),
                "fundingInterval": x.get("fundingInterval"),
                "upperFundingRate": x.get("upperFundingRate"),
                "maxLeverage": (x.get("leverageFilter") or {}).get("maxLeverage"),
            }
            for x in lst_sorted[:5]
        ]
    res["bybit_v5_instruments"] = bb_out

    bb_ann = http_json("https://api.bybit.com/v5/announcements/index?locale=en-US&type=new_crypto&limit=5")
    bb_ann_out = {k: bb_ann.get(k) for k in ("ok", "status", "rtt_ms", "bytes", "headers", "error")}
    if bb_ann.get("ok") and isinstance(bb_ann.get("json"), dict):
        lst = ((bb_ann["json"].get("result") or {}).get("list") or [])
        bb_ann_out["sample"] = [
            {"title": x.get("title"), "publishTime": x.get("publishTime"), "tags": x.get("tags")} for x in lst[:3]
        ]
    res["bybit_v5_announcements"] = bb_ann_out

    # 3. OKX instruments + support announcements
    okx_inst = http_json("https://www.okx.com/api/v5/public/instruments?instType=SWAP")
    okx_out = {k: okx_inst.get(k) for k in ("ok", "status", "rtt_ms", "bytes", "headers", "error")}
    if okx_inst.get("ok") and isinstance(okx_inst.get("json"), dict):
        lst = okx_inst["json"].get("data") or []
        lst_sorted = sorted(lst, key=lambda x: int(x.get("listTime") or 0), reverse=True)
        okx_out["count"] = len(lst)
        okx_out["newest_5_listings"] = [
            {
                "instId": x.get("instId"),
                "state": x.get("state"),
                "listTime": x.get("listTime"),
                "lever": x.get("lever"),
                "tickSz": x.get("tickSz"),
            }
            for x in lst_sorted[:5]
        ]
    res["okx_v5_instruments"] = okx_out

    okx_ann = http_json("https://www.okx.com/api/v5/support/announcements?annType=announcements-new-listings")
    okx_ann_out = {k: okx_ann.get(k) for k in ("ok", "status", "rtt_ms", "bytes", "headers", "error", "body_preview")}
    if okx_ann.get("ok") and isinstance(okx_ann.get("json"), dict):
        data = okx_ann["json"].get("data") or []
        details = data[0].get("details", []) if data and isinstance(data[0], dict) else []
        okx_ann_out["sample"] = [
            {"title": x.get("title"), "pTime": x.get("pTime"), "annType": x.get("annType")} for x in details[:3]
        ]
    res["okx_v5_announcements"] = okx_ann_out

    # 4. Gate.io futures contracts (fx-api fast Tokyo endpoint!)
    gt_c = http_json("https://fx-api.gateio.ws/api/v4/futures/usdt/contracts")
    gt_out = {k: gt_c.get(k) for k in ("ok", "status", "rtt_ms", "bytes", "headers", "error")}
    if gt_c.get("ok") and isinstance(gt_c.get("json"), list):
        lst = gt_c["json"]
        delisting = [x.get("name") for x in lst if x.get("in_delisting")]
        lst_sorted = sorted(lst, key=lambda x: int(x.get("launch_time") or 0), reverse=True)
        gt_out["count"] = len(lst)
        gt_out["in_delisting_count"] = len(delisting)
        gt_out["in_delisting_sample"] = delisting[:5]
        gt_out["newest_5_listings"] = [
            {
                "name": x.get("name"),
                "launch_time": x.get("launch_time"),
                "funding_interval": x.get("funding_interval"),
                "leverage_max": x.get("leverage_max"),
                "status": x.get("status"),
            }
            for x in lst_sorted[:5]
        ]
    res["gate_fx_contracts"] = gt_out

    # 5. Bitget announcements + contracts
    bg_ann = http_json("https://api.bitget.com/api/v2/public/annoucements?language=en_US&annType=coin_listings")
    bg_ann_out = {k: bg_ann.get(k) for k in ("ok", "status", "rtt_ms", "bytes", "headers", "error", "body_preview")}
    if bg_ann.get("ok") and isinstance(bg_ann.get("json"), dict):
        data = bg_ann["json"].get("data") or []
        bg_ann_out["sample"] = [
            {"title": x.get("annTitle"), "cTime": x.get("cTime")} for x in data[:3]
        ]
    res["bitget_v2_announcements"] = bg_ann_out

    # 6. Paradex markets + Lighter orderBookDetails + Hyperliquid allPerpMetas
    px_m = http_json("https://api.prod.paradex.trade/v1/markets")
    px_out = {k: px_m.get(k) for k in ("ok", "status", "rtt_ms", "bytes", "headers", "error")}
    if px_m.get("ok") and isinstance(px_m.get("json"), dict):
        lst = px_m["json"].get("results") or []
        px_out["count"] = len(lst)
        px_out["asset_kinds"] = dict(Counter(x.get("asset_kind") for x in lst))
        px_out["tradfi_like"] = [x["symbol"] for x in lst if x.get("asset_kind") != "PERP" or any(t in x.get("symbol","") for t in ("XAU","XAG","NVDA","TSLA","EUR","JPY","SPX","US"))][:20]
        px_out["sample"] = lst[:2]
    res["paradex_v1_markets"] = px_out

    lt_m = http_json("https://mainnet.zklighter.elliot.ai/api/v1/orderBookDetails")
    lt_out = {k: lt_m.get(k) for k in ("ok", "status", "rtt_ms", "bytes", "headers", "error")}
    if lt_m.get("ok") and isinstance(lt_m.get("json"), dict):
        lst = lt_m["json"].get("order_book_details") or []
        lt_out["count"] = len(lst)
        lt_out["newest_by_market_id"] = [
            {"market_id": x.get("market_id"), "symbol": x.get("symbol"), "status": x.get("status"), "market_type": x.get("market_type")}
            for x in sorted(lst, key=lambda z: int(z.get("market_id") or 0), reverse=True)[:8]
        ]
    res["lighter_orderBookDetails"] = lt_out

    return res


async def probe_okx_instruments_ws(duration_s: float = 8.0) -> dict[str, Any]:
    """Test OKX public WS 'instruments' & system 'status' push channels for real-time listing/param changes."""
    sub = json.dumps({"op": "subscribe", "args": [{"channel": "instruments", "instType": "SWAP"}]})
    acks: list[Any] = []
    counts: Counter[str] = Counter()

    def on_frame(txt: str, op: int, wall_ms: float, ws: SimpleAsyncWS) -> None:
        try:
            d = json.loads(txt)
        except Exception:
            return
        if "event" in d:
            acks.append(d)
        else:
            counts[(d.get("arg") or {}).get("channel", "other")] += 1

    r = await capture_ws_stream("okx_instruments_ws", "wss://ws.okx.com:443/ws/v5/public", [sub], duration_s=duration_s, on_frame=on_frame, sample_limit=2)
    r.pop("_custom_records", None)
    r["acks"] = acks
    r["counts"] = dict(counts)
    return r


async def probe_pyth_hermes_sse(duration_s: float = 12.0) -> dict[str, Any]:
    """Discover real-time Pyth price feed IDs for NVDA, XAU/USD, XAG/USD, EUR/USD, USD/JPY, WTI/USD
    and live-stream Hermes SSE (/v2/updates/price/stream) to measure Hz, publish_time lag, and confidence."""
    queries = {
        "XAU/USD": ("metal", "Metal.XAU/USD"),
        "XAG/USD": ("metal", "Metal.XAG/USD"),
        "EUR/USD": ("fx", "FX.EUR/USD"),
        "USD/JPY": ("fx", "FX.USD/JPY"),
        "NVDA/USD": ("equity", "Equity.US.NVDA/USD"),
        "TSLA/USD": ("equity", "Equity.US.TSLA/USD"),
        "SPY/USD": ("equity", "Equity.US.SPY/USD"),
        "WTI/USD": ("commodities", "Commodities.USOILSPOT"),
    }
    discovered: dict[str, Any] = {}
    ids_to_stream: list[str] = []
    id_to_label: dict[str, str] = {}

    for label, (asset_type, exact_sym) in queries.items():
        q = urllib.parse.quote(label.split("/")[0])
        r = http_json(f"https://hermes.pyth.network/v2/price_feeds?query={q}&asset_type={asset_type}")
        found = None
        if r.get("ok") and isinstance(r.get("json"), list):
            for item in r["json"]:
                attrs = item.get("attributes") or {}
                if attrs.get("symbol") == exact_sym or attrs.get("display_symbol") == label:
                    found = item
                    break
            if not found and r["json"]:
                found = r["json"][0]
        if found:
            fid = found["id"]
            discovered[label] = {
                "id": fid,
                "symbol": (found.get("attributes") or {}).get("symbol"),
                "description": (found.get("attributes") or {}).get("description"),
                "schedule": (found.get("attributes") or {}).get("schedule"),
            }
            ids_to_stream.append(fid)
            id_to_label[fid] = label
        else:
            discovered[label] = {"error": r.get("error") or "not_found"}

    # Snapshot latest REST
    latest_q = "&".join(f"ids[]={fid}" for fid in ids_to_stream)
    latest_r = http_json(f"https://hermes.pyth.network/v2/updates/price/latest?{latest_q}&parsed=true")
    latest_summary: dict[str, Any] = {}
    now_s = time.time()
    if latest_r.get("ok") and isinstance(latest_r.get("json"), dict):
        for p in latest_r["json"].get("parsed") or []:
            fid = p.get("id", "")
            lbl = id_to_label.get(fid, fid[:10])
            pr = p.get("price") or {}
            expo = int(pr.get("expo") or 0)
            px = int(pr.get("price") or 0) * (10.0 ** expo)
            conf = int(pr.get("conf") or 0) * (10.0 ** expo)
            pub_t = int(pr.get("publish_time") or 0)
            latest_summary[lbl] = {
                "price": round(px, 6),
                "conf_bps": round((conf / px) * 10_000.0, 3) if px > 0 else None,
                "publish_age_s": round(now_s - pub_t, 2),
                "publish_time": pub_t,
            }

    # Live SSE stream via asyncio TLS socket
    sse_out: dict[str, Any] = {"ok": False}
    if ids_to_stream:
        host = "hermes.pyth.network"
        path = f"/v2/updates/price/stream?{latest_q}&parsed=true&encoding=hex"
        ctx = ssl.create_default_context()
        t0 = time.perf_counter()
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(host, 443, ssl=ctx, server_hostname=host, limit=4 * 1024 * 1024),
                timeout=10.0,
            )
            t_conn = time.perf_counter()
            req = (
                f"GET {path} HTTP/1.1\r\n"
                f"Host: {host}\r\n"
                "Accept: text/event-stream\r\n"
                "User-Agent: rust-crypto-mm-probe/1.0\r\n"
                "Connection: keep-alive\r\n\r\n"
            ).encode("ascii")
            writer.write(req)
            await writer.drain()
            hdr = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=10.0)
            status_line = hdr.decode("latin1").split("\r\n")[0]
            t_hdr = time.perf_counter()

            events = 0
            per_sym_updates: Counter[str] = Counter()
            per_sym_px_changes: Counter[str] = Counter()
            last_px: dict[str, str] = {}
            lags_ms: dict[str, list[float]] = {}
            sample_event = None
            t_start = time.perf_counter()
            while (time.perf_counter() - t_start) < duration_s:
                try:
                    line = await asyncio.wait_for(reader.readline(), timeout=2.0)
                except asyncio.TimeoutError:
                    continue
                if not line:
                    break
                s = line.decode("utf-8", errors="replace").strip()
                if not s.startswith("data:"):
                    continue
                payload_s = s[5:].strip()
                try:
                    d = json.loads(payload_s)
                except Exception:
                    continue
                events += 1
                wall_ms = time.time() * 1000.0
                parsed = d.get("parsed") or []
                if sample_event is None and parsed:
                    sample_event = parsed[0]
                for p in parsed:
                    fid = p.get("id", "")
                    lbl = id_to_label.get(fid, fid[:10])
                    per_sym_updates[lbl] += 1
                    pr = p.get("price") or {}
                    px_s = str(pr.get("price"))
                    if lbl in last_px and last_px[lbl] != px_s:
                        per_sym_px_changes[lbl] += 1
                    last_px[lbl] = px_s
                    pt = pr.get("publish_time")
                    if isinstance(pt, (int, float)):
                        lags_ms.setdefault(lbl, []).append(wall_ms - float(pt) * 1000.0)

            elapsed = max(0.001, time.perf_counter() - t_start)
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass
            sse_out = {
                "ok": "200" in status_line,
                "status_line": status_line,
                "tcp_tls_ms": round((t_conn - t0) * 1000.0, 2),
                "headers_ms": round((t_hdr - t_conn) * 1000.0, 2),
                "elapsed_s": round(elapsed, 2),
                "sse_events": events,
                "sse_hz": round(events / elapsed, 2),
                "updates_per_symbol": dict(per_sym_updates),
                "price_changes_per_symbol": dict(per_sym_px_changes),
                "wall_minus_publish_ms": {k: stats_summary(v) for k, v in lags_ms.items()},
                "sample_parsed": sample_event,
            }
        except Exception as e:
            sse_out = {"ok": False, "error": f"{type(e).__name__}: {e}"}

    return {
        "discovered_feeds": discovered,
        "latest_rest_meta": {k: latest_r.get(k) for k in ("ok", "status", "rtt_ms", "bytes", "headers", "error")},
        "latest_prices": latest_summary,
        "sse_stream": sse_out,
    }


def probe_swissquote_ecn() -> dict[str, Any]:
    """Probe Swissquote direct public ECN BBO feed for XAU/USD, XAG/USD, EUR/USD, USD/JPY (5 polls @ 2s)."""
    pairs = [("XAU", "USD"), ("XAG", "USD"), ("EUR", "USD"), ("USD", "JPY")]
    out: dict[str, Any] = {}
    for base, quote in pairs:
        url = f"https://forex-data-feed.swissquote.com/public-quotes/bboquotes/instrument/{base}/{quote}"
        snaps = []
        rtts = []
        lags = []
        distinct_mids = set()
        for i in range(5):
            r = http_json(url, timeout=8.0)
            now_ms = time.time() * 1000.0
            if r.get("ok") and isinstance(r.get("json"), list) and r["json"]:
                rtts.append(r["rtt_ms"])
                # Find prime/standard spreadProfile
                entry = r["json"][0]
                ts = entry.get("ts")
                if isinstance(ts, (int, float)):
                    lags.append(now_ms - float(ts))
                profs = entry.get("spreadProfilePrices") or []
                best = min(profs, key=lambda x: float(x.get("ask", 1e9)) - float(x.get("bid", 0))) if profs else {}
                bid = float(best.get("bid") or 0)
                ask = float(best.get("ask") or 0)
                mid = 0.5 * (bid + ask)
                spd_bps = ((ask - bid) / mid * 10_000.0) if mid > 0 else None
                distinct_mids.add(round(mid, 6))
                if i == 0:
                    snaps.append({"topo": entry.get("topo"), "ts": ts, "best_profile": best, "spread_bps": round(spd_bps, 3) if spd_bps else None, "profile_count": len(profs)})
            else:
                snaps.append({"error": r.get("error"), "status": r.get("status")})
                break
            if i < 4:
                time.sleep(1.5)
        out[f"{base}/{quote}"] = {
            "url": url,
            "polls": 5,
            "rtt_ms": stats_summary(rtts),
            "wall_minus_ts_ms": stats_summary(lags),
            "distinct_mids_in_6s": len(distinct_mids),
            "sample": snaps[0] if snaps else None,
        }
    return out


def probe_other_tradfi_sources() -> dict[str, Any]:
    """Probe Cboe delayed quotes, Yahoo Finance chart, Binance Spot PAXG/XAUT, and Alpaca/Finnhub auth gates."""
    out: dict[str, Any] = {}

    # 1. Cboe delayed quotes JSON
    cb = http_json("https://cdn.cboe.com/api/global/delayed_quotes/quotes/NVDA.json")
    cb_out = {k: cb.get(k) for k in ("ok", "status", "rtt_ms", "bytes", "error")}
    if cb.get("ok") and isinstance(cb.get("json"), dict):
        d = cb["json"].get("data") or {}
        cb_out["sample"] = {
            "symbol": d.get("symbol"),
            "bid": d.get("bid"),
            "ask": d.get("ask"),
            "current_price": d.get("current_price"),
            "last_trade_time": d.get("last_trade_time"),
            "timestamp": cb["json"].get("timestamp"),
        }
    out["cboe_delayed_nvda"] = cb_out

    # 2. Yahoo Finance v8 chart (NVDA & GC=F gold futures)
    for sym in ("NVDA", "GC=F", "EURUSD=X"):
        yf = http_json(
            f"https://query1.finance.yahoo.com/v8/finance/chart/{urllib.parse.quote(sym)}?interval=1m&range=1d",
            headers={"User-Agent": "Mozilla/5.0"},
        )
        y_out = {k: yf.get(k) for k in ("ok", "status", "rtt_ms", "bytes", "headers", "error")}
        if yf.get("ok") and isinstance(yf.get("json"), dict):
            res0 = ((yf["json"].get("chart") or {}).get("result") or [{}])[0]
            meta = res0.get("meta") or {}
            y_out["meta_sample"] = {
                "symbol": meta.get("symbol"),
                "exchangeName": meta.get("exchangeName"),
                "regularMarketPrice": meta.get("regularMarketPrice"),
                "regularMarketTime": meta.get("regularMarketTime"),
                "age_s": round(time.time() - float(meta.get("regularMarketTime") or 0), 1) if meta.get("regularMarketTime") else None,
                "dataGranularity": meta.get("dataGranularity"),
            }
        out[f"yahoo_v8_{sym}"] = y_out

    # 3. Binance Spot PAXGUSDT + Binance Futures XAU/NVDA check
    paxg = http_json("https://api.binance.com/api/v3/ticker/bookTicker?symbol=PAXGUSDT")
    out["binance_spot_paxg"] = {k: paxg.get(k) for k in ("ok", "status", "rtt_ms", "json", "error")}

    # 4. TwelveData / Finnhub / Alpaca unauthenticated probe (verify auth gates!)
    for label, url in [
        ("alpaca_iex_rest_unauth", "https://data.alpaca.markets/v2/stocks/NVDA/quotes/latest"),
        ("finnhub_quote_unauth", "https://finnhub.io/api/v1/quote?symbol=NVDA"),
        ("frankfurter_ecb_fx", "https://api.frankfurter.dev/v1/latest?base=USD&symbols=EUR,JPY,AUD"),
    ]:
        r = http_json(url, timeout=8.0)
        out[label] = {k: r.get(k) for k in ("ok", "status", "rtt_ms", "json", "error", "body_preview")}

    return out


async def probe_yahoo_ws(duration_s: float = 8.0) -> dict[str, Any]:
    """Test Yahoo Finance wss://streamer.finance.yahoo.com/ (base64 protobuf stream) for NVDA, GC=F, EURUSD=X."""
    sub = json.dumps({"subscribe": ["NVDA", "GC=F", "SI=F", "CL=F", "EURUSD=X", "JPY=X", "BTC-USD"]})
    r = await capture_ws_stream(
        "yahoo_streamer_ws",
        "wss://streamer.finance.yahoo.com/",
        [sub],
        duration_s=duration_s,
        sample_limit=4,
    )
    r.pop("_custom_records", None)
    return r


async def main() -> None:
    print("[Track 4] Probing direct exchange listing/delisting/param endpoints...")
    listings = probe_listing_and_param_endpoints()
    print("[Track 4] Probing Swissquote ECN & other TradFi REST references...")
    sq = probe_swissquote_ecn()
    other_tf = probe_other_tradfi_sources()
    print("[Track 4] Probing OKX instruments WS, Pyth Hermes SSE, and Yahoo WS...")
    okx_ws, pyth, y_ws = await asyncio.gather(
        probe_okx_instruments_ws(8.0),
        probe_pyth_hermes_sse(12.0),
        probe_yahoo_ws(8.0),
    )
    out = {
        "captured_utc": utc_iso(),
        "vantage": "Sydney AU (local macOS)",
        "part_a_listings_and_params": {
            "rest": listings,
            "okx_instruments_ws": okx_ws,
        },
        "part_b_tradfi_feeds": {
            "pyth_hermes": pyth,
            "swissquote_ecn": sq,
            "yahoo_ws": y_ws,
            "other_rest": other_tf,
        },
    }
    with open(RAW_OUT, "w") as f:
        json.dump(out, f, indent=2)
    print(f"[Track 4] Saved {RAW_OUT} ({os.path.getsize(RAW_OUT)} bytes)")
    print("  Pyth SSE:", pyth.get("sse_stream", {}).get("ok"), "hz=", pyth.get("sse_stream", {}).get("sse_hz"), "updates=", pyth.get("sse_stream", {}).get("updates_per_symbol"))
    print("  Yahoo WS:", y_ws.get("ok"), "frames=", y_ws.get("frames"), "hz=", y_ws.get("hz"), "err=", y_ws.get("error"))


if __name__ == "__main__":
    asyncio.run(main())
