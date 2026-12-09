#!/usr/bin/env python3
"""Wave 2 Verification 02: Hyperliquid Cross-HIP-3 (xyz <-> io <-> para) & Lighter Long-Tail."""
import json, time, urllib.request
from datetime import datetime, timezone

def http_json(url: str, payload=None, timeout=15):
    data = json.dumps(payload).encode() if payload is not None else None
    headers = {"User-Agent": "rust-crypto-mm-wave2/1.0"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers)
    t0 = time.monotonic()
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode()), (time.monotonic() - t0) * 1000.0

def hl_info(payload):
    return http_json("https://api.hyperliquid.xyz/info", payload, timeout=15)[0]

def main():
    out = {
        "utc": datetime.now(timezone.utc).isoformat(),
        "hyperliquid_hip3": {},
        "lighter": {},
    }

    print("[1] Querying Hyperliquid perpDexs, userFees, and metaAndAssetCtxs...")
    dexs = hl_info({"type": "perpDexs"})
    # Record exact perpDexs schemas for active USDC dexs
    active_dex_names = ["xyz", "io", "para", "mkts"]
    dex_meta = {}
    for d in dexs:
        if d and isinstance(d, dict) and d.get("name") in active_dex_names:
            dex_meta[d["name"]] = d
    out["hyperliquid_hip3"]["perpDexs_active"] = dex_meta

    # Query userFees for a zero address to see official base fee schedule & hip3 fee scale fields!
    try:
        uf = hl_info({"type": "userFees", "user": "0x0000000000000000000000000000000000000001"})
        out["hyperliquid_hip3"]["zero_userFees"] = uf
    except Exception as e:
        out["hyperliquid_hip3"]["zero_userFees_error"] = str(e)

    # Pull metaAndAssetCtxs for xyz, io, para, mkts
    dex_books_meta = {}
    for name in active_dex_names:
        res = hl_info({"type": "metaAndAssetCtxs", "dex": name})
        meta, ctxs = res[0], res[1]
        univ = meta["universe"]
        dex_books_meta[name] = {}
        for u, c in zip(univ, ctxs):
            dex_books_meta[name][u["name"]] = {
                "meta": u,
                "ctx": c,
            }
        time.sleep(0.1)

    # Check overlapping pairs & exact fee/margin attributes
    pairs_to_check = [
        ("xyz:NVDA", "io:NVDA"),
        ("xyz:NBIS", "io:NBIS"),
        ("xyz:MU", "io:MU"),
        ("xyz:ANT", "para:ANTH"),
        ("xyz:NET", "para:NET"),
        ("xyz:SKHX", "io:SKHX"),
        ("xyz:SMH", "para:SMH"),
        ("xyz:SMCI", "para:SMCI"),
        ("xyz:TSLA", "io:TSLA"),
        ("xyz:PLTR", "io:PLTR"),
        ("xyz:GOOGL", "io:GOOGL"),
        ("xyz:META", "io:META"),
        ("xyz:AMZN", "io:AMZN"),
    ]

    pair_details = []
    valid_pairs = []
    for a, b in pairs_to_check:
        da = a.split(":")[0]
        db = b.split(":")[0]
        ma = dex_books_meta.get(da, {}).get(a)
        mb = dex_books_meta.get(db, {}).get(b)
        if not ma or not mb:
            continue
        valid_pairs.append((a, b))
        pair_details.append({
            "leg1": a, "leg2": b,
            "leg1_meta": {k: ma["meta"].get(k) for k in ("maxLeverage", "onlyIsolated", "marginMode", "growthMode", "lastGrowthModeChangeTime")},
            "leg2_meta": {k: mb["meta"].get(k) for k in ("maxLeverage", "onlyIsolated", "marginMode", "growthMode", "lastGrowthModeChangeTime")},
            "leg1_ctx": {k: ma["ctx"].get(k) for k in ("funding", "openInterest", "oraclePx", "markPx", "midPx", "dayNtlVlm")},
            "leg2_ctx": {k: mb["ctx"].get(k) for k in ("funding", "openInterest", "oraclePx", "markPx", "midPx", "dayNtlVlm")},
        })
    out["hyperliquid_hip3"]["pair_metadata"] = pair_details

    # Collect 4 snapshots spaced 10s apart (30s span) of live L2 books for valid pairs
    print(f"[2] Taking 4 L2 snapshots across {len(valid_pairs)} overlapping HIP-3 pairs...")
    coins = sorted(set(x for p in valid_pairs for x in p))
    snaps = []
    for s in range(4):
        ts = time.time()
        snap_books = {}
        for coin in coins:
            try:
                bk = hl_info({"type": "l2Book", "coin": coin})
                levels = bk.get("levels", [[], []])
                bids = [(float(x["px"]), float(x["sz"])) for x in levels[0][:5]]
                asks = [(float(x["px"]), float(x["sz"])) for x in levels[1][:5]]
                if bids and asks:
                    snap_books[coin] = {
                        "bid": bids[0][0], "bid_sz": bids[0][1],
                        "ask": asks[0][0], "ask_sz": asks[0][1],
                        "mid": (bids[0][0] + asks[0][0]) / 2.0,
                        "spread_bps": round((asks[0][0] - bids[0][0]) / ((asks[0][0] + bids[0][0]) / 2.0) * 1e4, 2),
                        "bid5_usd": round(sum(p * q for p, q in bids), 1),
                        "ask5_usd": round(sum(p * q for p, q in asks), 1),
                    }
            except Exception as e:
                snap_books[coin] = {"error": str(e)[:80]}
            time.sleep(0.04)
        snaps.append({"snap": s, "ts": round(ts, 2), "books": snap_books})
        if s < 3:
            time.sleep(8.0)

    # Summarize cross-HIP-3 pairs across the 4 live snapshots + 24h fundingHistory
    start_ms = int((time.time() - 24 * 3600) * 1000)
    pair_summary = []
    for a, b in valid_pairs:
        mid_bases = []
        cross_bps_list = []
        spreads_a, spreads_b = [], []
        t5_a, t5_b = [], []
        for sn in snaps:
            ba = sn["books"].get(a, {})
            bb = sn["books"].get(b, {})
            if "bid" in ba and "bid" in bb:
                mb = (bb["mid"] - ba["mid"]) / ba["mid"] * 1e4
                # Executable taker-taker cross: max(sell b buy a, sell a buy b)
                c1 = (bb["bid"] - ba["ask"]) / ba["ask"] * 1e4
                c2 = (ba["bid"] - bb["ask"]) / bb["ask"] * 1e4
                mid_bases.append(round(mb, 2))
                cross_bps_list.append(round(max(c1, c2), 2))
                spreads_a.append(ba["spread_bps"])
                spreads_b.append(bb["spread_bps"])
                t5_a.append(min(ba["bid5_usd"], ba["ask5_usd"]))
                t5_b.append(min(bb["bid5_usd"], bb["ask5_usd"]))
        # 24h funding history
        f_summary = {}
        try:
            fa = hl_info({"type": "fundingHistory", "coin": a, "startTime": start_ms})
            fb = hl_info({"type": "fundingHistory", "coin": b, "startTime": start_ms})
            ma_map = {x["time"]: float(x["fundingRate"]) for x in fa}
            mb_map = {x["time"]: float(x["fundingRate"]) for x in fb}
            common_t = sorted(set(ma_map) & set(mb_map))
            if common_t:
                diffs = [(mb_map[t] - ma_map[t]) * 24 * 365 * 100 for t in common_t]
                mean_diff = sum(diffs) / len(diffs)
                same_sign = sum(1 for d in diffs if (d > 0) == (mean_diff > 0)) / len(diffs) * 100
                f_summary = {
                    "n_hrs": len(common_t),
                    "leg1_mean_ann_pct": round(sum(ma_map[t] for t in common_t)/len(common_t)*24*365*100, 2),
                    "leg2_mean_ann_pct": round(sum(mb_map[t] for t in common_t)/len(common_t)*24*365*100, 2),
                    "diff_mean_ann_pct": round(mean_diff, 2),
                    "sign_persist_pct": round(same_sign, 1),
                }
            time.sleep(0.05)
        except Exception as e:
            f_summary = {"error": str(e)[:80]}

        pair_summary.append({
            "pair": f"{a} vs {b}",
            "mid_basis_4snaps_bps": mid_bases,
            "exec_cross_4snaps_bps": cross_bps_list,
            "spread_a_bps": spreads_a,
            "spread_b_bps": spreads_b,
            "min_t5_a_usd": min(t5_a) if t5_a else 0,
            "min_t5_b_usd": min(t5_b) if t5_b else 0,
            "funding_24h": f_summary,
        })
        print(f"  {a} vs {b}: cross={cross_bps_list}, mid={mid_bases}, fund24h={f_summary.get('diff_mean_ann_pct')}% ({f_summary.get('sign_persist_pct')}%)")

    out["hyperliquid_hip3"]["live_pair_summary"] = pair_summary

    # 3. Lighter Long-Tail Perps verification
    print("[3] Checking Lighter orderBookDetails & top long-tail markets...")
    try:
        details, _ = http_json("https://mainnet.zklighter.elliot.ai/api/v1/orderBookDetails")
        books_list = details.get("order_book_details", [])
        out["lighter"]["total_markets"] = len(books_list)
        # Filter active perps with volume between $20k and $5M
        target_syms = {"BTC", "ETH", "AZTEC", "CASHCAT", "USELESS", "ZK", "CHIP", "NET", "NATGAS", "XMR", "STRK"}
        selected = [b for b in books_list if b.get("symbol") in target_syms]
        # Also add top 5 other $40k-$3M volume active perps
        others = [
            b for b in books_list
            if b.get("symbol") not in target_syms
            and b.get("market_type") == "perp"
            and 40000 <= float(b.get("daily_quote_token_volume", 0) or 0) <= 3000000
        ]
        others.sort(key=lambda x: float(x.get("daily_quote_token_volume", 0) or 0), reverse=True)
        selected.extend(others[:6])

        l_rows = []
        for b in selected:
            mid_id = b["market_id"]
            sym = b["symbol"]
            try:
                ob, _ = http_json(f"https://mainnet.zklighter.elliot.ai/api/v1/orderBookOrders?market_id={mid_id}&limit=25")
                bids = ob.get("bids", [])
                asks = ob.get("asks", [])
                if bids and asks:
                    b0 = float(bids[0]["price"])
                    a0 = float(asks[0]["price"])
                    mid = (b0 + a0) / 2.0
                    spr = (a0 - b0) / mid * 1e4
                    makers = set(o.get("owner_account_index") for o in bids + asks if o.get("owner_account_index") is not None)
                    bbo_makers = set(o.get("owner_account_index") for o in bids[:2] + asks[:2] if o.get("owner_account_index") is not None)
                    t5_bid = sum(float(o["price"]) * float(o["remaining_base_amount"]) for o in bids[:5])
                    t5_ask = sum(float(o["price"]) * float(o["remaining_base_amount"]) for o in asks[:5])
                    l_rows.append({
                        "symbol": sym, "market_id": mid_id,
                        "day_vol_usd": round(float(b.get("daily_quote_token_volume", 0) or 0), 1),
                        "maker_fee": b.get("maker_fee"), "taker_fee": b.get("taker_fee"),
                        "spread_bps": round(spr, 2),
                        "distinct_makers_t25": len(makers),
                        "bbo_makers": len(bbo_makers),
                        "t5_min_usd": round(min(t5_bid, t5_ask), 1),
                    })
                time.sleep(0.08)
            except Exception as e:
                l_rows.append({"symbol": sym, "error": str(e)[:80]})
        out["lighter"]["markets_verified"] = l_rows
        for r in l_rows:
            if "spread_bps" in r:
                print(f"  Lighter {r['symbol']} (id={r['market_id']}): vol=${r['day_vol_usd']:,.0f}, spr={r['spread_bps']}bps, makers={r['distinct_makers_t25']}, t5=${r['t5_min_usd']:,.0f}")
    except Exception as e:
        out["lighter"]["error"] = str(e)

    with open("research/defi/raw/wave2/verify_02_hip3_and_lighter.json", "w") as f:
        json.dump(out, f, indent=2)
    print("Saved research/defi/raw/wave2/verify_02_hip3_and_lighter.json")

if __name__ == "__main__":
    main()
