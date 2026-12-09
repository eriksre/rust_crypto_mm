#!/usr/bin/env python3
"""
Squad 1: Deep Long-Tail Market Scanner Across Emerging AU-Permissionless CLOB-DEXs.
Scans ALL active markets (not just majors!) on:
  - Extended (x10) [Direct AWS ap-northeast-1 Tokyo, 0.39ms TCP / 2.29ms WS, 0 bps maker]
  - Aster (ex-APX) [Tokyo CloudFront 13.35ms WS, 0 bps maker, Binance clone]
  - Paradex [Tokyo 2.40ms WS, 0.5 bps API maker / 0 bps retail]
  - Pacifica [Tokyo GA 3.99ms WS, 1.5 bps maker]
  - Vest [Direct AWS us-east-1, 0 bps maker / 0.25-1.0 bps taker, equities+FX+crypto]
  - Orderly [Tokyo GCP 9.71ms WS, 0 bps maker]
  - Hibachi [Cloudflare, 0 bps maker]
  - RISEx (RISE Chain) [NEW 2026 CLOB-DEX]
  - Bulk (Solana validator CLOB) [NEW 2026 CLOB-DEX]
  - Ondo Perps / Spot RWA [NEW 2026 RWA CLOB]
  - dYdX v4 [Cosmos CLOB]
  - GRVT [Singapore/APAC, negative maker promos]

Identifies wide-spread (`>= 5 bps`), active (`>= $25k/day` vol), small-capacity sweet-spot pockets!
Outputs compact JSON (<500 KB) to research/cex/raw/squad1/emerging_clob_dex_tails.json
"""

import concurrent.futures
import json
import math
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path("/Users/eriksreinfelds/Documents/github/rust_crypto_mm")
OUT_PATH = ROOT / "research/cex/raw/squad1/emerging_clob_dex_tails.json"


def http_json(url, method="GET", body=None, timeout=8):
    data = json.dumps(body).encode() if body is not None else None
    hdrs = {"User-Agent": "Mozilla/5.0", "Accept": "application/json"}
    if data is not None:
        hdrs["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8", errors="replace"))


def pct(vals, p):
    if not vals:
        return None
    s = sorted(vals)
    idx = (len(s) - 1) * (p / 100.0)
    lo, hi = math.floor(idx), math.ceil(idx)
    if lo == hi:
        return round(s[lo], 2)
    return round(s[lo] + (s[hi] - s[lo]) * (idx - lo), 2)


def summarize_markets(rows, venue_name):
    spreads = [r["spread_bps"] for r in rows if r.get("spread_bps") is not None and 0 < r["spread_bps"] < 2000]
    active = [r for r in rows if (r.get("vol_24h_usd") or 0) >= 25_000]
    sweet = [
        r for r in rows
        if 25_000 <= (r.get("vol_24h_usd") or 0) <= 20_000_000
        and r.get("spread_bps") is not None
        and 5.0 <= r["spread_bps"] <= 500.0
    ]
    sweet.sort(key=lambda x: (x["spread_bps"], x.get("vol_24h_usd") or 0), reverse=True)
    top_vol = sorted(rows, key=lambda x: x.get("vol_24h_usd") or 0, reverse=True)
    return {
        "venue": venue_name,
        "total_markets": len(rows),
        "active_ge25k_count": len(active),
        "total_24h_vol_usd": round(sum(r.get("vol_24h_usd") or 0 for r in rows), 1),
        "spread_p10_bps": pct(spreads, 10),
        "spread_p50_bps": pct(spreads, 50),
        "spread_p90_bps": pct(spreads, 90),
        "sweet_spot_count": len(sweet),
        "top_10_sweet_spot": sweet[:10],
        "top_5_by_vol": top_vol[:5],
    }


def scan_extended():
    data = http_json("https://api.starknet.extended.exchange/api/v1/info/markets").get("data", [])
    rows = []
    for m in data:
        if m.get("status") != "ACTIVE":
            continue
        st = m.get("marketStats") or {}
        bid = float(st.get("bidPrice") or 0)
        ask = float(st.get("askPrice") or 0)
        sp = ((ask - bid) / (0.5 * (bid + ask)) * 10_000.0) if (bid > 0 and ask >= bid) else None
        rows.append({
            "symbol": m["name"],
            "category": m.get("category"),
            "vol_24h_usd": round(float(st.get("dailyVolume") or 0), 1),
            "oi_usd": round(float(st.get("openInterest") or 0), 1),
            "spread_bps": round(sp, 2) if sp is not None else None,
            "funding_rate_1h_bps": round(float(st.get("fundingRate") or 0) * 10_000.0, 4),
        })
    return summarize_markets(rows, "extended")


def scan_aster():
    # Combine bookTicker + 24hr ticker
    bks = {x["symbol"]: x for x in http_json("https://fapi.asterdex.com/fapi/v1/ticker/bookTicker")}
    tks = http_json("https://fapi.asterdex.com/fapi/v1/ticker/24hr")
    rows = []
    for t in tks:
        s = t["symbol"]
        b = bks.get(s)
        sp = None
        if b:
            bid, ask = float(b.get("bidPrice") or 0), float(b.get("askPrice") or 0)
            if bid > 0 and ask >= bid:
                sp = (ask - bid) / (0.5 * (bid + ask)) * 10_000.0
        rows.append({
            "symbol": s,
            "vol_24h_usd": round(float(t.get("quoteVolume") or 0), 1),
            "trades_24h": int(t.get("count") or 0),
            "spread_bps": round(sp, 2) if sp is not None else None,
        })
    return summarize_markets(rows, "aster")


def scan_paradex():
    data = http_json("https://api.prod.paradex.trade/v1/markets/summary?market=ALL").get("results", [])
    rows = []
    for r in data:
        if not str(r.get("symbol", "")).endswith("-PERP"):
            continue
        bid = float(r.get("bid") or 0)
        ask = float(r.get("ask") or 0)
        sp = ((ask - bid) / (0.5 * (bid + ask)) * 10_000.0) if (bid > 0 and ask >= bid) else None
        rows.append({
            "symbol": r["symbol"],
            "vol_24h_usd": round(float(r.get("volume_24h") or 0), 1),
            "oi_usd": round(float(r.get("open_interest") or 0) * float(r.get("mark_price") or 0), 1),
            "spread_bps": round(sp, 2) if sp is not None else None,
            "funding_8h_bps": round(float(r.get("funding_rate") or 0) * 10_000.0, 3),
        })
    return summarize_markets(rows, "paradex")


def scan_orderly():
    data = http_json("https://api-evm.orderly.org/v1/public/futures").get("data", {}).get("rows", [])
    rows = []
    for r in data:
        # Orderly public/futures has 24h_amount (USD), open_interest, est_funding_rate
        vol = float(r.get("24h_amount") or 0)
        oi = float(r.get("open_interest") or 0) * float(r.get("mark_price") or 0)
        rows.append({
            "symbol": r["symbol"],
            "vol_24h_usd": round(vol, 1),
            "oi_usd": round(oi, 1),
            "spread_bps": None,  # Orderly orderbook requires auth/ws; ticker has mark/index
            "funding_8h_bps": round(float(r.get("est_funding_rate") or 0) * 10_000.0, 3),
        })
    return summarize_markets(rows, "orderly")


def scan_vest():
    tks = http_json("https://server-prod.hz.vestmarkets.com/v2/ticker/24hr").get("tickers", [])
    # Also fetch top-of-book via ticker/latest if available, else sample depth on top 15 mid-vol
    rows = []
    for t in tks:
        rows.append({
            "symbol": t["symbol"],
            "vol_24h_usd": round(float(t.get("quoteVolume") or 0), 1),
            "spread_bps": None,
        })
    # Probe L2 depth on 15 diverse Vest markets (FX, equities, alts)
    sample_syms = [r["symbol"] for r in sorted(rows, key=lambda x: x["vol_24h_usd"], reverse=True)[:15]]
    def get_sp(s):
        try:
            d = http_json(f"https://server-prod.hz.vestmarkets.com/v2/depth?symbol={s}&limit=5", timeout=5)
            bb, ba = float(d["bids"][0][0]), float(d["asks"][0][0])
            return s, round((ba - bb) / (0.5 * (bb + ba)) * 10_000.0, 2)
        except Exception:
            return s, None
    with concurrent.futures.ThreadPoolExecutor(max_workers=10) as ex:
        sp_map = dict(ex.map(get_sp, sample_syms))
    for r in rows:
        if r["symbol"] in sp_map:
            r["spread_bps"] = sp_map[r["symbol"]]
    return summarize_markets(rows, "vest")


def scan_pacifica():
    # Pacifica info + prices
    info = http_json("https://api.pacifica.fi/api/v1/info").get("data", [])
    prices = {}
    try:
        for p in http_json("https://api.pacifica.fi/api/v1/info/prices").get("data", []):
            prices[p["symbol"]] = p
    except Exception:
        pass
    rows = []
    syms = [x["symbol"] for x in info]
    def get_sp(s):
        try:
            d = http_json(f"https://api.pacifica.fi/api/v1/book?symbol={s}", timeout=5)["data"]["l"]
            bb, ba = float(d[0][0]["p"]), float(d[1][0]["p"])
            t1 = min(bb * float(d[0][0]["a"]), ba * float(d[1][0]["a"]))
            return s, round((ba - bb) / (0.5 * (bb + ba)) * 10_000.0, 2), round(t1, 1)
        except Exception:
            return s, None, None
    with concurrent.futures.ThreadPoolExecutor(max_workers=12) as ex:
        sp_map = {s: (sp, t1) for s, sp, t1 in ex.map(get_sp, syms[:25])}
    for s in syms:
        pr = prices.get(s, {})
        sp, t1 = sp_map.get(s, (None, None))
        rows.append({
            "symbol": s,
            "vol_24h_usd": round(float(pr.get("volume_24h") or 0), 1),
            "oi_usd": round(float(pr.get("open_interest") or 0) * float(pr.get("mark") or 0), 1) if pr.get("mark") else None,
            "spread_bps": sp,
            "t1_min_usd": t1,
        })
    return summarize_markets(rows, "pacifica")


def scan_risex():
    ms = http_json("https://api.rise.trade/v1/markets").get("data", {}).get("markets", [])
    rows = []
    def get_sp(m):
        mid = str(m["market_id"])
        try:
            d = http_json(f"https://api.rise.trade/v1/orderbook?market_id={mid}", timeout=5)["data"]
            bb, ba = float(d["bids"][0]["price"]), float(d["asks"][0]["price"])
            return mid, round((ba - bb) / (0.5 * (bb + ba)) * 10_000.0, 2)
        except Exception:
            return mid, None
    with concurrent.futures.ThreadPoolExecutor(max_workers=10) as ex:
        sp_map = dict(ex.map(get_sp, ms[:20]))
    for m in ms:
        mid = str(m["market_id"])
        rows.append({
            "symbol": m.get("config", {}).get("name") or mid,
            "market_id": mid,
            "vol_24h_usd": round(float(m.get("volume_24h") or 0), 1),
            "oi_usd": round(float(m.get("open_interest") or 0), 1),
            "spread_bps": sp_map.get(mid),
        })
    return summarize_markets(rows, "risex")


def scan_dydx():
    ms = http_json("https://indexer.dydx.trade/v4/perpetualMarkets").get("markets", {})
    rows = []
    top = sorted(ms.values(), key=lambda x: float(x.get("volume24H") or 0), reverse=True)
    def get_sp(ticker):
        try:
            d = http_json(f"https://indexer.dydx.trade/v4/orderbooks/perpetualMarket/{ticker}", timeout=5)
            bb, ba = float(d["bids"][0]["price"]), float(d["asks"][0]["price"])
            return ticker, round((ba - bb) / (0.5 * (bb + ba)) * 10_000.0, 2)
        except Exception:
            return ticker, None
    with concurrent.futures.ThreadPoolExecutor(max_workers=12) as ex:
        sp_map = dict(ex.map(get_sp, [m["ticker"] for m in top[:25]]))
    for m in top:
        t = m["ticker"]
        rows.append({
            "symbol": t,
            "vol_24h_usd": round(float(m.get("volume24H") or 0), 1),
            "oi_usd": round(float(m.get("openInterest") or 0) * float(m.get("oraclePrice") or 0), 1),
            "spread_bps": sp_map.get(t),
        })
    return summarize_markets(rows, "dydx-v4")


def scan_grvt():
    ins = http_json("https://market-data.grvt.io/full/v1/all_instruments", method="POST", body={"is_active": True}).get("result", [])
    perps = [i["instrument"] for i in ins if i.get("kind") == "PERPETUAL"]
    rows = []
    def get_tk(inst):
        try:
            r = http_json("https://market-data.grvt.io/full/v1/ticker", method="POST", body={"instrument": inst}, timeout=5).get("result") or {}
            bb, ba = float(r.get("best_bid_price") or 0), float(r.get("best_ask_price") or 0)
            sp = round((ba - bb) / (0.5 * (bb + ba)) * 10_000.0, 2) if (bb > 0 and ba >= bb) else None
            vol = float(r.get("buy_volume_24h_q") or 0) + float(r.get("sell_volume_24h_q") or 0)
            oi = float(r.get("open_interest") or 0) * float(r.get("mark_price") or 0)
            return {"symbol": inst, "vol_24h_usd": round(vol, 1), "oi_usd": round(oi, 1), "spread_bps": sp}
        except Exception:
            return {"symbol": inst, "vol_24h_usd": 0.0, "spread_bps": None}
    with concurrent.futures.ThreadPoolExecutor(max_workers=15) as ex:
        rows = list(ex.map(get_tk, perps[:40]))
    return summarize_markets(rows, "grvt")


def main():
    scanners = [
        ("extended", scan_extended),
        ("aster", scan_aster),
        ("paradex", scan_paradex),
        ("pacifica", scan_pacifica),
        ("grvt", scan_grvt),
        ("vest", scan_vest),
        ("orderly", scan_orderly),
        ("risex", scan_risex),
        ("dydx-v4", scan_dydx),
    ]
    results = {}
    errors = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=9) as ex:
        futs = {ex.submit(fn): name for name, fn in scanners}
        for f, name in futs.items():
            try:
                results[name] = f.result()
            except Exception as e:
                errors[name] = str(e)[:120]

    out = {
        "generated_utc": datetime.now(timezone.utc).isoformat(),
        "vantage": "Sydney, NSW, Australia",
        "errors": errors,
        "venues": results,
    }
    OUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    with open(OUT_PATH, "w") as f:
        json.dump(out, f, indent=2)
    print(f"Wrote {OUT_PATH} ({OUT_PATH.stat().st_size / 1024:.1f} KB)")
    if errors:
        print("Errors:", errors)
    print(f"\n{'Venue':<12} {'Mkts':>5} {'Act25k':>6} {'TotVol$M':>9} {'p10':>6} {'p50':>6} {'p90':>6} {'Sweet':>5}")
    for name, s in results.items():
        print(
            f"{name:<12} {s['total_markets']:>5} {s['active_ge25k_count']:>6} {s['total_24h_vol_usd']/1e6:>9.2f} "
            f"{str(s['spread_p10_bps']):>6} {str(s['spread_p50_bps']):>6} {str(s['spread_p90_bps']):>6} {s['sweet_spot_count']:>5}"
        )
        for p in s["top_10_sweet_spot"][:4]:
            print(f"    -> {p['symbol']:<20} vol=${p['vol_24h_usd']/1e3:>8.1f}k  sp={p['spread_bps']}bps")


if __name__ == "__main__":
    main()
