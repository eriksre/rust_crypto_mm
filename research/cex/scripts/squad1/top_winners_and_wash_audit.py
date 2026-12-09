#!/usr/bin/env python3
"""
Squad 1: Deep Verification Probe on Top Emerging AU-Permissionless CLOB-DEX Winners
(GRVT, Aster, Extended, Pacifica, Aevo) + Wash-Vol Print Audit on Suspect CEXs.

Runs N=4 live snapshots (0s, +5s, +10s, +15s) on the highest-scoring sweet-spot pairs
discovered in emerging_clob_dex_tails.json, verifying:
  - Spread p10/p50/p90
  - Executable L2 walk cost at $500, $2,000, $5,000
  - 5s BBO refresh rate
  - Live trade prints/min, last_trade_age_sec, observed vs reported 24h volume ratio
  - Aevo 24h statistics check
  - Suspect CEX wash-vol signature check (identical trade sizes / sub-second burst cadence)

Outputs compact JSON (<500 KB) to research/cex/raw/squad1/top_winners_and_wash_audit.json
"""

import concurrent.futures
import json
import math
import statistics
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path("/Users/eriksreinfelds/Documents/github/rust_crypto_mm")
OUT_PATH = ROOT / "research/cex/raw/squad1/top_winners_and_wash_audit.json"


def http_json(url, method="GET", body=None, timeout=7):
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


def walk_cost_bps(levels, mid, target_usd, side):
    if not levels or mid <= 0:
        return None
    rem = target_usd
    qty_acc = 0.0
    cost_acc = 0.0
    for px, qty in levels:
        if px <= 0 or qty <= 0:
            continue
        take = min(rem, px * qty)
        qty_acc += take / px
        cost_acc += take
        rem -= take
        if rem <= 1e-6:
            break
    if rem > target_usd * 0.01 or qty_acc <= 0:
        return None
    vwap = cost_acc / qty_acc
    return round(((vwap - mid) / mid if side == "ask" else (mid - vwap) / mid) * 10_000.0, 2)


def analyze_book(bids, asks):
    if not bids or not asks:
        return None
    bb, bq = bids[0]
    ba, aq = asks[0]
    if bb <= 0 or ba <= 0 or ba < bb:
        return None
    mid = 0.5 * (bb + ba)
    sp = (ba - bb) / mid * 10_000.0
    t1 = min(bb * bq, ba * aq)
    t5 = min(sum(p * q for p, q in bids[:5]), sum(p * q for p, q in asks[:5]))
    out = {"bid": bb, "ask": ba, "mid": mid, "spread_bps": round(sp, 2), "t1_min_usd": round(t1, 1), "t5_min_usd": round(t5, 1)}
    for sz in (500, 2000, 5000):
        wb = walk_cost_bps(bids, mid, sz, "bid")
        wa = walk_cost_bps(asks, mid, sz, "ask")
        out[f"walk_{sz}_bps"] = round(0.5 * (wb + wa), 2) if (wb is not None and wa is not None) else None
    return out


def parse_ts_utc(val):
    if val is None:
        return None
    if isinstance(val, (int, float)):
        v = float(val)
        if v > 1e17:
            return v / 1e9
        if v > 1e14:
            return v / 1e6
        if v > 1e11:
            return v / 1e3
        return v
    s = str(val).strip()
    if s.isdigit():
        return parse_ts_utc(int(s))
    s = s.replace("Z", "+00:00")
    if "." in s:
        h, t = s.split(".", 1)
        i = 0
        while i < len(t) and t[i].isdigit():
            i += 1
        s = f"{h}.{t[:i][:6]}{t[i:]}"
    dt = datetime.fromisoformat(s)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.timestamp()


def summarize_trades(rows, now_ts, vol24h=None):
    valid = [(t, p, q) for t, p, q in rows if t is not None and p > 0 and q > 0]
    if not valid:
        return {"n": 0, "age_s": None, "ppm": 0.0, "obs_usd_min": 0.0, "obs_to_rep": None}
    valid.sort(key=lambda x: x[0], reverse=True)
    newest, oldest = valid[0][0], valid[-1][0]
    age = max(0.0, now_ts - newest)
    eff_span = max(1.0, (newest - oldest) if (len(valid) >= 20 and age < 15) else (now_ts - oldest))
    ppm = len(valid) / (eff_span / 60.0)
    usd_min = sum(p * q for _, p, q in valid) / (eff_span / 60.0)
    ratio = round(usd_min / (vol24h / 1440.0), 3) if (vol24h and vol24h > 0) else None
    sizes = [round(p * q, 2) for _, p, q in valid]
    med_sz = round(statistics.median(sizes), 1) if sizes else None
    return {
        "n": len(valid),
        "age_s": round(age, 1),
        "ppm": round(ppm, 2),
        "obs_usd_min": round(usd_min, 1),
        "obs_to_rep": ratio,
        "median_trade_usd": med_sz,
    }


def main():
    # 1. Load top sweet-spot symbols from emerging_clob_dex_tails.json + check ALL GRVT instruments count
    with open(ROOT / "research/cex/raw/squad1/emerging_clob_dex_tails.json") as f:
        tails = json.load(f)["venues"]

    # Pick concrete top sweet-spot pairs with vol >= $100k where available
    def pick_pairs(vname, min_vol=80_000, limit=5):
        items = tails.get(vname, {}).get("top_10_sweet_spot", [])
        high_vol = [x for x in items if (x.get("vol_24h_usd") or 0) >= min_vol]
        picked = high_vol[:limit]
        if len(picked) < limit:
            seen = {x["symbol"] for x in picked}
            for x in items:
                if x["symbol"] not in seen:
                    picked.append(x)
                    seen.add(x["symbol"])
                if len(picked) >= limit:
                    break
        return picked

    # Also find Aster's highest-volume wide-spread (>8 bps) pairs directly from Aster 24hr + bookTicker
    aster_bks = {x["symbol"]: x for x in http_json("https://fapi.asterdex.com/fapi/v1/ticker/bookTicker")}
    aster_tks = http_json("https://fapi.asterdex.com/fapi/v1/ticker/24hr")
    aster_best = []
    for t in aster_tks:
        s = t["symbol"]
        vol = float(t.get("quoteVolume") or 0)
        b = aster_bks.get(s)
        if not b or not (200_000 <= vol <= 30_000_000):
            continue
        bb, ba = float(b.get("bidPrice") or 0), float(b.get("askPrice") or 0)
        if bb <= 0 or ba <= bb:
            continue
        sp = (ba - bb) / (0.5 * (bb + ba)) * 10_000.0
        if 8.0 <= sp <= 300.0:
            aster_best.append({"symbol": s, "vol_24h_usd": vol, "spread_bps": round(sp, 2), "trades_24h": int(t.get("count") or 0)})
    aster_best.sort(key=lambda x: x["vol_24h_usd"], reverse=True)

    # Also check ALL GRVT instruments count
    grvt_all = http_json("https://market-data.grvt.io/full/v1/all_instruments", method="POST", body={"is_active": True}).get("result", [])
    grvt_perps_total = sum(1 for i in grvt_all if i.get("kind") == "PERPETUAL")

    # Build probe list: (venue, symbol, vol24h)
    targets = []
    for x in pick_pairs("grvt", min_vol=100_000, limit=6):
        targets.append(("grvt", x["symbol"], x["vol_24h_usd"]))
    for x in pick_pairs("extended", min_vol=50_000, limit=5):
        targets.append(("extended", x["symbol"], x["vol_24h_usd"]))
    for x in aster_best[:6]:
        targets.append(("aster", x["symbol"], x["vol_24h_usd"]))
    for x in pick_pairs("pacifica", min_vol=25_000, limit=4):
        targets.append(("pacifica", x["symbol"], x["vol_24h_usd"]))

    # Also check Aevo statistics for ETH, BTC, SOL, WLD, PENDLE
    aevo_stats = {}
    for asset in ("BTC", "ETH", "SOL", "WLD", "PENDLE"):
        try:
            st = http_json(f"https://api.aevo.xyz/statistics?asset={asset}&instrument_type=PERPETUAL", timeout=5)
            aevo_stats[asset] = {
                "daily_volume_usd": float(st.get("daily_volume") or 0),
                "open_interest_usd": float(st.get("open_interest", {}).get("total") or 0) if isinstance(st.get("open_interest"), dict) else st.get("open_interest"),
            }
        except Exception as e:
            aevo_stats[asset] = {"error": str(e)[:80]}

    # Run N=4 snapshots (0s, +5s, +10s, +15s) across all targets
    snaps = {(v, s): [] for v, s, _ in targets}
    errors = {}
    for snap_i in range(4):
        t0 = time.monotonic()
        def fbook(item):
            v, s, _ = item
            try:
                if v == "grvt":
                    j = http_json("https://market-data.grvt.io/full/v1/book", method="POST", body={"instrument": s, "depth": 10}, timeout=6)["result"]
                    bids = [(float(x["price"]), float(x["size"])) for x in j.get("bids", [])]
                    asks = [(float(x["price"]), float(x["size"])) for x in j.get("asks", [])]
                elif v == "extended":
                    j = http_json(f"https://api.starknet.extended.exchange/api/v1/info/markets/{s}/orderbook", timeout=6)["data"]
                    bids = [(float(x["price"]), float(x["qty"])) for x in j.get("bid", [])]
                    asks = [(float(x["price"]), float(x["qty"])) for x in j.get("ask", [])]
                elif v == "aster":
                    j = http_json(f"https://fapi.asterdex.com/fapi/v1/depth?symbol={s}&limit=20", timeout=6)
                    bids = [(float(p), float(q)) for p, q in j.get("bids", [])]
                    asks = [(float(p), float(q)) for p, q in j.get("asks", [])]
                elif v == "pacifica":
                    j = http_json(f"https://api.pacifica.fi/api/v1/book?symbol={s}", timeout=6)["data"]["l"]
                    bids = [(float(x["p"]), float(x["a"])) for x in j[0]]
                    asks = [(float(x["p"]), float(x["a"])) for x in j[1]]
                else:
                    return (v, s), None, "unsupported"
                return (v, s), analyze_book(bids, asks), None
            except Exception as e:
                return (v, s), None, str(e)[:80]

        with concurrent.futures.ThreadPoolExecutor(max_workers=16) as ex:
            for k, b, err in ex.map(fbook, targets):
                if b:
                    snaps[k].append(b)
                elif err and k not in errors:
                    errors[k] = err
        if snap_i < 3:
            time.sleep(max(0.0, 5.0 - (time.monotonic() - t0)))

    # Fetch live trades for every target
    now_ts = time.time()
    trades_map = {}
    def ftrades(item):
        v, s, v24 = item
        try:
            rows = []
            if v == "grvt":
                j = http_json("https://market-data.grvt.io/full/v1/trade", method="POST", body={"instrument": s, "limit": 40}, timeout=6).get("result", [])
                for x in j:
                    rows.append((parse_ts_utc(x.get("event_time")), float(x["price"]), float(x["size"])))
            elif v == "extended":
                j = http_json(f"https://api.starknet.extended.exchange/api/v1/info/markets/{s}/trades", timeout=6).get("data", [])
                for x in j:
                    rows.append((parse_ts_utc(x.get("T")), float(x["p"]), float(x["q"])))
            elif v == "aster":
                j = http_json(f"https://fapi.asterdex.com/fapi/v1/trades?symbol={s}&limit=40", timeout=6)
                for x in j:
                    rows.append((parse_ts_utc(x.get("time")), float(x["price"]), float(x["qty"])))
            elif v == "pacifica":
                j = http_json(f"https://api.pacifica.fi/api/v1/trades?symbol={s}", timeout=6).get("data", [])
                for x in j:
                    rows.append((parse_ts_utc(x.get("created_at")), float(x["price"]), float(x["amount"])))
            return (v, s), summarize_trades(rows, now_ts, v24)
        except Exception as e:
            return (v, s), {"error": str(e)[:80]}

    with concurrent.futures.ThreadPoolExecutor(max_workers=16) as ex:
        for k, res in ex.map(ftrades, targets):
            trades_map[k] = res

    # Aggregate results
    verified_rows = []
    for v, s, v24 in targets:
        ss = snaps[(v, s)]
        if not ss:
            verified_rows.append({"venue": v, "symbol": s, "vol_24h_usd": v24, "error": errors.get((v, s), "no_book")})
            continue
        sps = [x["spread_bps"] for x in ss]
        px_ch = sum(1 for i in range(1, len(ss)) if ss[i]["bid"] != ss[i-1]["bid"] or ss[i]["ask"] != ss[i-1]["ask"])
        verified_rows.append({
            "venue": v,
            "symbol": s,
            "vol_24h_usd": round(v24, 1),
            "spread_p10": pct(sps, 10),
            "spread_p50": pct(sps, 50),
            "spread_p90": pct(sps, 90),
            "walk_500_bps": pct([x["walk_500_bps"] for x in ss if x["walk_500_bps"] is not None], 50),
            "walk_2000_bps": pct([x["walk_2000_bps"] for x in ss if x["walk_2000_bps"] is not None], 50),
            "walk_5000_bps": pct([x["walk_5000_bps"] for x in ss if x["walk_5000_bps"] is not None], 50),
            "t1_min_usd": pct([x["t1_min_usd"] for x in ss], 50),
            "t5_min_usd": pct([x["t5_min_usd"] for x in ss], 50),
            "bbo_px_refresh_5s_pct": round(100.0 * px_ch / max(1, len(ss) - 1), 1),
            "trades": trades_map.get((v, s)),
        })

    # Wash-vol print signature check on Toobit / Ourbit / XT / DigiFinex ETH trades vs Gate/Binance
    wash_signatures = {}
    def audit_prints(label, url, extract_fn):
        try:
            raw = http_json(url, timeout=6)
            pts = extract_fn(raw)  # list of (ts_ms, px, qty)
            if len(pts) < 5:
                return {"n": len(pts), "note": "too_few"}
            ts_list = sorted([p[0] for p in pts])
            dt_ms = [ts_list[i] - ts_list[i-1] for i in range(1, len(ts_list))]
            pxs = [p[1] for p in pts]
            uniq_px = len(set(pxs))
            zero_dt_pct = round(100.0 * sum(1 for d in dt_ms if d == 0) / len(dt_ms), 1)
            return {
                "n": len(pts),
                "span_sec": round((ts_list[-1] - ts_list[0]) / 1000.0, 2),
                "unique_prices": uniq_px,
                "price_range_bps": round((max(pxs) - min(pxs)) / min(pxs) * 10_000.0, 2) if min(pxs) > 0 else 0,
                "median_intertrade_ms": round(statistics.median(dt_ms), 1),
                "zero_dt_pct": zero_dt_pct,
                "median_qty": round(statistics.median([p[2] for p in pts]), 4),
            }
        except Exception as e:
            return {"error": str(e)[:80]}

    wash_signatures["toobit_ETH"] = audit_prints(
        "toobit", "https://api.toobit.com/quote/v1/trades?symbol=ETH-SWAP-USDT&limit=50",
        lambda j: [(int(x["t"]), float(x["p"]), float(x["q"])) for x in j]
    )
    wash_signatures["ourbit_ETH"] = audit_prints(
        "ourbit", "https://futures.ourbit.com/api/v1/contract/deals/ETH_USDT?limit=50",
        lambda j: [(int(x["t"]), float(x["p"]), float(x["v"])) for x in j.get("data", [])]
    )
    wash_signatures["xt_ETH"] = audit_prints(
        "xt", "https://fapi.xt.com/future/market/v1/public/q/deal?symbol=eth_usdt&num=50",
        lambda j: [(int(x["t"]), float(x["p"]), float(x["a"])) for x in j.get("result", [])]
    )
    wash_signatures["digifinex_ETH"] = audit_prints(
        "digifinex", "https://openapi.digifinex.com/v3/trades?symbol=eth_usdt&limit=50",
        lambda j: [(int(x["date"]) * 1000, float(x["price"]), float(x["amount"])) for x in j.get("data", [])]
    )

    out = {
        "generated_utc": datetime.now(timezone.utc).isoformat(),
        "vantage": "Sydney, NSW, Australia",
        "grvt_total_active_perps": grvt_perps_total,
        "aster_high_vol_wide_count": len(aster_best),
        "aevo_24h_stats": aevo_stats,
        "verified_emerging_dex_pockets": verified_rows,
        "wash_vol_print_signatures": wash_signatures,
    }
    OUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    with open(OUT_PATH, "w") as f:
        json.dump(out, f, indent=2)
    print(f"Wrote {OUT_PATH} ({OUT_PATH.stat().st_size / 1024:.1f} KB)")
    print("\n=== AEVO 24H STATS ===")
    print(json.dumps(aevo_stats, indent=2))
    print(f"\n=== VERIFIED EMERGING AU-PERMISSIONLESS CLOB-DEX POCKETS (GRVT total perps={grvt_perps_total}, Aster high-vol wide={len(aster_best)}) ===")
    for r in verified_rows:
        if "error" in r:
            print(f"  {r['venue']:<10} {r['symbol']:<18} ERR: {r['error']}")
            continue
        tr = r.get("trades") or {}
        print(
            f"  {r['venue']:<10} {r['symbol']:<18} vol=${r['vol_24h_usd']/1e3:>8.1f}k  "
            f"sp50={r['spread_p50']:>6}bps  walk500/2k/5k={r['walk_500_bps']}/{r['walk_2000_bps']}/{r['walk_5000_bps']}  "
            f"T5=${r['t5_min_usd']:>7}  ref={r['bbo_px_refresh_5s_pct']:>5}%  "
            f"ppm={tr.get('ppm')}  age={tr.get('age_s')}s  obs/rep={tr.get('obs_to_rep')}"
        )
    print("\n=== WASH-VOL PRINT SIGNATURES ===")
    print(json.dumps(wash_signatures, indent=2))


if __name__ == "__main__":
    main()
