#!/usr/bin/env python3
"""
Wave 2A Live Market Adversarial Verification for Pockets 1-4 (strictly read-only):
- GRVT (60s, N=7): BERA_USDT_Perp, ATOM_USDT_Perp, ASTS_USDT_Perp, BX_USDT_Perp (L2 walk $500/$2k + trade prints + min sizes)
- Hyperliquid HIP-3 (60s, N=6): xyz <-> io <-> para overlap pairs (live crosses, oraclePx ratio, growthMode fee net edge)
- Lighter (30s, N=4): NET, SOXS, DOGE, ZEC, SOL, AZTEC (resting distinct makers total & BBO, spread, walk, 30s prints)
- Extended / x10 (30s, N=4): XTENSPOT-USD, XTEN-USD, STRK-USD, FTNT-USD (L2 walk $500/$2k, 30s prints, XTEN hedge check)
- AU Domestic CLOBs (90s, N=10 at 0s..90s): CoinJar Exchange, Independent Reserve, BTC Markets on XRP-AUD + CoinJar USDTAUD/USDCAUD/BTCUSDC
All loops run concurrently (~95s total runtime).
"""

import concurrent.futures
import json
import statistics
import time
import urllib.request
import urllib.error
from datetime import datetime, timezone


def req_json(url, method="GET", body=None, headers=None, timeout=10):
    hdrs = {"User-Agent": "wave2-adversarial/1.0", "Accept": "application/json"}
    if headers:
        hdrs.update(headers)
    data = None
    if body is not None:
        data = json.dumps(body).encode("utf-8") if not isinstance(body, (bytes, str)) else (body.encode("utf-8") if isinstance(body, str) else body)
        hdrs.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    t0 = time.monotonic_ns()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            return {"ok": True, "status": resp.status, "ms": round((time.monotonic_ns() - t0) / 1e6, 2), "data": json.loads(raw)}
    except urllib.error.HTTPError as e:
        return {"ok": False, "status": e.code, "ms": round((time.monotonic_ns() - t0) / 1e6, 2), "error": str(e)}
    except Exception as e:
        return {"ok": False, "status": None, "ms": round((time.monotonic_ns() - t0) / 1e6, 2), "error": str(e)}


def walk_book(bids, asks, notionals=(500.0, 2000.0)):
    """bids/asks = list of (price, qty_base) sorted best-first."""
    if not bids or not asks:
        return {"error": "empty_book"}
    bb, ba = bids[0][0], asks[0][0]
    if bb <= 0 or ba <= 0:
        return {"error": "invalid_px"}
    mid = 0.5 * (bb + ba)
    spread_bps = (ba - bb) / mid * 1e4
    t5_bid = sum(p * q for p, q in bids[:5])
    t5_ask = sum(p * q for p, q in asks[:5])

    def side_walk(levels, target_usd, is_buy):
        rem = target_usd
        cost = 0.0
        qty_tot = 0.0
        for p, q in levels:
            lvl_usd = p * q
            if lvl_usd >= rem:
                take_q = rem / p
                cost += rem
                qty_tot += take_q
                rem = 0.0
                break
            else:
                cost += lvl_usd
                qty_tot += q
                rem -= lvl_usd
        if rem > 1e-6 or qty_tot <= 0:
            return None  # insufficient book depth!
        avg_px = cost / qty_tot
        return round(((avg_px - mid) / mid * 1e4) if is_buy else ((mid - avg_px) / mid * 1e4), 3)

    walks = {}
    for n in notionals:
        wb = side_walk(asks, n, True)
        ws = side_walk(bids, n, False)
        walks[f"${int(n)}"] = {
            "buy_slip_bps": wb,
            "sell_slip_bps": ws,
            "rt_walk_bps": round(wb + ws, 3) if (wb is not None and ws is not None) else None,
        }
    return {
        "best_bid": bb,
        "best_ask": ba,
        "mid": round(mid, 8),
        "spread_bps": round(spread_bps, 3),
        "t5_bid_usd": round(t5_bid, 2),
        "t5_ask_usd": round(t5_ask, 2),
        "t5_min_usd": round(min(t5_bid, t5_ask), 2),
        "walks": walks,
    }


def med(vals):
    v = [x for x in vals if x is not None]
    return round(statistics.median(v), 3) if v else None


def probe_grvt_60s():
    """60s live depth + trade print persistence on BERA, ATOM, ASTS, BX."""
    syms = ["BERA_USDT_Perp", "ATOM_USDT_Perp", "ASTS_USDT_Perp", "BX_USDT_Perp"]
    # Fetch instrument specs first
    inst_r = req_json("https://market-data.grvt.io/full/v1/all_instruments", "POST", {"is_active": True})
    specs = {}
    if inst_r["ok"]:
        for it in inst_r["data"].get("result", []):
            if it.get("instrument") in syms:
                specs[it["instrument"]] = {
                    "tick_size": it.get("tick_size"),
                    "min_size": it.get("min_size"),
                    "base_decimals": it.get("base_decimals"),
                    "funding_interval_hours": it.get("funding_interval_hours"),
                }

    snaps = {s: [] for s in syms}
    seen_trades = {s: {} for s in syms}  # key -> trade
    t_start = time.monotonic()
    t_start_wall = time.time()
    n_snaps = 7  # 0, 10, 20, 30, 40, 50, 60s
    for i in range(n_snaps):
        target_t = t_start + i * 10.0
        wait = target_t - time.monotonic()
        if wait > 0:
            time.sleep(wait)
        for s in syms:
            br = req_json("https://market-data.grvt.io/full/v1/book", "POST", {"instrument": s, "depth": 50})
            if br["ok"] and br["data"].get("result"):
                res = br["data"]["result"]
                bids = [(float(x["price"]), float(x["size"])) for x in res.get("bids", [])]
                asks = [(float(x["price"]), float(x["size"])) for x in res.get("asks", [])]
                w = walk_book(bids, asks)
                w["snap_i"] = i
                snaps[s].append(w)
            else:
                snaps[s].append({"snap_i": i, "error": br.get("error") or br.get("status")})

            tr = req_json("https://market-data.grvt.io/full/v1/trade", "POST", {"instrument": s, "limit": 100})
            if tr["ok"] and tr["data"].get("result"):
                for t in tr["data"]["result"]:
                    tid = str(t.get("trade_id") or f"{t.get('event_time')}_{t.get('price')}_{t.get('size')}")
                    seen_trades[s][tid] = {
                        "et_ns": int(t.get("event_time", 0)),
                        "px": float(t.get("price", 0)),
                        "sz": float(t.get("size", 0)),
                        "taker_buy": t.get("is_taker_buyer"),
                    }

    t_end_wall = time.time()
    dur_s = t_end_wall - t_start_wall

    # Also grab 24h ticker once for reported vol
    tickers = {}
    for s in syms:
        tk = req_json("https://market-data.grvt.io/full/v1/ticker", "POST", {"instrument": s})
        if tk["ok"] and tk["data"].get("result"):
            r = tk["data"]["result"]
            tickers[s] = {
                "buy_vol_24h_q": r.get("buy_volume_24h_q"),
                "sell_vol_24h_q": r.get("sell_volume_24h_q"),
                "mark_price": r.get("mark_price"),
                "funding_rate": r.get("funding_rate"),
                "open_interest": r.get("open_interest"),
            }

    summary = {}
    for s in syms:
        ok_snaps = [x for x in snaps[s] if "spread_bps" in x]
        bbo_changes = 0
        for a, b in zip(ok_snaps, ok_snaps[1:]):
            if (a["best_bid"], a["best_ask"]) != (b["best_bid"], b["best_ask"]):
                bbo_changes += 1
        # Trades that occurred DURING our 60s window
        in_win = [t for t in seen_trades[s].values() if t["et_ns"] / 1e9 >= t_start_wall - 1.0]
        all_t = sorted(seen_trades[s].values(), key=lambda x: x["et_ns"])
        last_age_s = round(t_end_wall - all_t[-1]["et_ns"] / 1e9, 2) if all_t else None
        # Compute 0ms dt% on recent trades
        dts_ms = [(b["et_ns"] - a["et_ns"]) / 1e6 for a, b in zip(all_t, all_t[1:])]
        zero_dt_pct = round(100.0 * sum(1 for x in dts_ms if x < 1.0) / len(dts_ms), 1) if dts_ms else None
        in_win_usd = sum(t["px"] * t["sz"] for t in in_win)
        # Span of fetched trades
        span_s = (all_t[-1]["et_ns"] - all_t[0]["et_ns"]) / 1e9 if len(all_t) >= 2 else 0
        tot_usd = sum(t["px"] * t["sz"] for t in all_t)
        rep_vol = float(tickers.get(s, {}).get("buy_vol_24h_q") or 0) + float(tickers.get(s, {}).get("sell_vol_24h_q") or 0)
        obs_24h = (tot_usd / span_s * 86400.0) if span_s > 5 else None
        summary[s] = {
            "spec": specs.get(s),
            "ticker": tickers.get(s),
            "rep_24h_vol_usd": round(rep_vol, 2),
            "snaps_ok": len(ok_snaps),
            "spread_bps_med": med([x["spread_bps"] for x in ok_snaps]),
            "spread_bps_min_max": [round(min(x["spread_bps"] for x in ok_snaps), 3), round(max(x["spread_bps"] for x in ok_snaps), 3)] if ok_snaps else None,
            "t5_min_usd_med": med([x["t5_min_usd"] for x in ok_snaps]),
            "walk_500_rt_med": med([x["walks"]["$500"]["rt_walk_bps"] for x in ok_snaps]),
            "walk_2000_rt_med": med([x["walks"]["$2000"]["rt_walk_bps"] for x in ok_snaps]),
            "bbo_10s_refresh_pct": round(100.0 * bbo_changes / max(1, len(ok_snaps) - 1), 1) if len(ok_snaps) > 1 else None,
            "prints_in_60s": len(in_win),
            "usd_in_60s": round(in_win_usd, 2),
            "last_trade_age_s": last_age_s,
            "recent_tape_n": len(all_t),
            "recent_tape_span_s": round(span_s, 1),
            "zero_ms_dt_pct": zero_dt_pct,
            "obs_to_rep_ratio": round(obs_24h / rep_vol, 3) if (obs_24h and rep_vol > 0) else None,
        }
    return {"duration_s": round(dur_s, 2), "summary": summary}


def probe_hip3_60s():
    """60s (N=6) live cross-DEX overlap verification on Hyperliquid xyz <-> io <-> para."""
    pairs = [
        ("NVDA", "xyz:NVDA", "io:NVDA"),
        ("NBIS", "xyz:NBIS", "io:NBIS"),
        ("MU", "xyz:MU", "io:MU"),
        ("AAPL", "xyz:AAPL", "io:AAPL"),
        ("NET", "xyz:NET", "para:NET"),
        ("SMCI", "xyz:SMCI", "para:SMCI"),
        ("ANT_ANTH", "xyz:ANT", "para:ANTH"),
    ]
    # Use api-ui.hyperliquid.xyz (avoid 429 on api.hyperliquid.xyz!)
    host = "https://api-ui.hyperliquid.xyz/info"

    def get_book(coin):
        r = req_json(host, "POST", {"type": "l2Book", "coin": coin})
        if not r["ok"]:
            return None
        lvls = r["data"].get("levels", [[], []])
        bids = [(float(x["px"]), float(x["sz"])) for x in lvls[0]]
        asks = [(float(x["px"]), float(x["sz"])) for x in lvls[1]]
        return walk_book(bids, asks)

    # Fetch oracle/mark px once
    meta_map = {}
    for dx in ("xyz", "io", "para"):
        r = req_json(host, "POST", {"type": "metaAndAssetCtxs", "dex": dx})
        if r["ok"] and isinstance(r["data"], list) and len(r["data"]) >= 2:
            for u, c in zip(r["data"][0]["universe"], r["data"][1]):
                meta_map[u["name"]] = {
                    "growthMode": u.get("growthMode"),
                    "deployerFeeScale": u.get("deployerFeeScale"),
                    "marginMode": u.get("marginMode"),
                    "oraclePx": float(c.get("oraclePx") or 0),
                    "markPx": float(c.get("markPx") or 0),
                    "dayNtlVlm": float(c.get("dayNtlVlm") or 0),
                    "funding_1h_bps": round(float(c.get("funding") or 0) * 1e4, 4),
                }

    results = {label: [] for label, _, _ in pairs}
    t0 = time.monotonic()
    for i in range(6):
        wait = t0 + i * 10.0 - time.monotonic()
        if wait > 0:
            time.sleep(wait)
        for label, a, b in pairs:
            ba = get_book(a)
            bb = get_book(b)
            if ba and bb and "best_bid" in ba and "best_bid" in bb:
                # Check if contract scale matches (within 5%)
                ratio = ba["mid"] / bb["mid"]
                scale_ok = 0.95 <= ratio <= 1.05
                if scale_ok:
                    # Taker cross A->B (buy B at ask, sell A at bid) or B->A (buy A at ask, sell B at bid)
                    cross_ab = (ba["best_bid"] - bb["best_ask"]) / ba["mid"] * 1e4
                    cross_ba = (bb["best_bid"] - ba["best_ask"]) / ba["mid"] * 1e4
                    best_cross = max(cross_ab, cross_ba)
                    mid_diff = (ba["mid"] - bb["mid"]) / ba["mid"] * 1e4
                else:
                    cross_ab = cross_ba = best_cross = mid_diff = None
                results[label].append({
                    "snap_i": i,
                    "a_spread": ba["spread_bps"],
                    "b_spread": bb["spread_bps"],
                    "a_t5": ba["t5_min_usd"],
                    "b_t5": bb["t5_min_usd"],
                    "price_ratio": round(ratio, 5),
                    "scale_ok": scale_ok,
                    "mid_diff_bps": round(mid_diff, 3) if mid_diff is not None else None,
                    "best_taker_cross_bps": round(best_cross, 3) if best_cross is not None else None,
                })
            else:
                results[label].append({"snap_i": i, "error": "fetch_or_empty"})
            time.sleep(0.15)  # gentle pacing to avoid 429

    summary = {}
    for label, a, b in pairs:
        ok = [x for x in results[label] if "best_taker_cross_bps" in x]
        crosses = [x["best_taker_cross_bps"] for x in ok if x["best_taker_cross_bps"] is not None]
        summary[label] = {
            "a": a,
            "b": b,
            "meta_a": meta_map.get(a),
            "meta_b": meta_map.get(b),
            "snaps_ok": len(ok),
            "scale_ok": ok[0]["scale_ok"] if ok else None,
            "price_ratio": ok[0]["price_ratio"] if ok else None,
            "a_spread_med": med([x["a_spread"] for x in ok]),
            "b_spread_med": med([x["b_spread"] for x in ok]),
            "a_t5_med": med([x["a_t5"] for x in ok]),
            "b_t5_med": med([x["b_t5"] for x in ok]),
            "mid_diff_med_bps": med([x["mid_diff_bps"] for x in ok]),
            "taker_cross_med_bps": med(crosses),
            "taker_cross_max_bps": round(max(crosses), 3) if crosses else None,
            "pos_cross_gt_1p8bps_snaps": sum(1 for c in crosses if c > 1.8),
            "snaps": ok,
        }
    return summary


def probe_lighter_30s():
    """30s live print rate + resting maker count on NET, SOXS, DOGE, ZEC, SOL, AZTEC."""
    wanted = ["NET", "SOXS", "DOGE", "ZEC", "SOL", "AZTEC"]
    det = req_json("https://mainnet.zklighter.elliot.ai/api/v1/orderBookDetails")
    mids = {}
    if det["ok"]:
        for m in det["data"].get("order_book_details", []):
            if m.get("symbol") in wanted:
                mids[m["symbol"]] = m

    snaps = {s: [] for s in wanted}
    seen_trades = {s: {} for s in wanted}
    t0 = time.monotonic()
    t0_wall = time.time()
    for i in range(4):  # 0, 10, 20, 30s
        wait = t0 + i * 10.0 - time.monotonic()
        if wait > 0:
            time.sleep(wait)
        for s in wanted:
            if s not in mids:
                continue
            mid_id = mids[s]["market_id"]
            obr = req_json(f"https://mainnet.zklighter.elliot.ai/api/v1/orderBookOrders?market_id={mid_id}&limit=100")
            if obr["ok"]:
                asks_raw = obr["data"].get("asks", [])
                bids_raw = obr["data"].get("bids", [])
                # Aggregate levels for walk & count unique owner_account_index
                bid_lvl = {}
                ask_lvl = {}
                makers_all = set()
                bbo_bid_makers = set()
                bbo_ask_makers = set()
                best_b = max((float(x["price"]) for x in bids_raw), default=0.0)
                best_a = min((float(x["price"]) for x in asks_raw), default=0.0)
                for x in bids_raw:
                    p = float(x["price"])
                    q = float(x.get("remaining_base_amount", 0))
                    acc = x.get("owner_account_index")
                    if acc is not None:
                        makers_all.add(acc)
                        if abs(p - best_b) < 1e-12:
                            bbo_bid_makers.add(acc)
                    bid_lvl[p] = bid_lvl.get(p, 0.0) + q
                for x in asks_raw:
                    p = float(x["price"])
                    q = float(x.get("remaining_base_amount", 0))
                    acc = x.get("owner_account_index")
                    if acc is not None:
                        makers_all.add(acc)
                        if abs(p - best_a) < 1e-12:
                            bbo_ask_makers.add(acc)
                    ask_lvl[p] = ask_lvl.get(p, 0.0) + q
                bids = sorted(bid_lvl.items(), key=lambda x: -x[0])
                asks = sorted(ask_lvl.items(), key=lambda x: x[0])
                w = walk_book(bids, asks)
                w["total_makers"] = len(makers_all)
                w["bbo_makers"] = len(bbo_bid_makers | bbo_ask_makers)
                w["snap_i"] = i
                snaps[s].append(w)

            trr = req_json(f"https://mainnet.zklighter.elliot.ai/api/v1/recentTrades?market_id={mid_id}&limit=100")
            if trr["ok"]:
                for t in trr["data"].get("trades", []):
                    tid = str(t.get("trade_id"))
                    ts_raw = int(t.get("timestamp", 0))
                    ts_s = ts_raw / 1000.0 if ts_raw > 1e12 else float(ts_raw)
                    seen_trades[s][tid] = {
                        "ts_s": ts_s,
                        "px": float(t.get("price", 0)),
                        "sz": float(t.get("size", 0)),
                        "usd": float(t.get("usd_amount", 0) or (float(t.get("price", 0)) * float(t.get("size", 0)))),
                    }
            time.sleep(0.1)

    t_end_wall = time.time()
    dur_s = t_end_wall - t0_wall
    summary = {}
    for s in wanted:
        ok = [x for x in snaps[s] if "spread_bps" in x]
        in_win = [t for t in seen_trades[s].values() if t["ts_s"] >= t0_wall - 1.0]
        all_t = sorted(seen_trades[s].values(), key=lambda x: x["ts_s"])
        last_age = round(t_end_wall - all_t[-1]["ts_s"], 2) if all_t else None
        span_s = (all_t[-1]["ts_s"] - all_t[0]["ts_s"]) if len(all_t) >= 2 else 0
        summary[s] = {
            "market_id": mids.get(s, {}).get("market_id"),
            "daily_vol_usd": round(float(mids.get(s, {}).get("daily_quote_token_volume") or 0), 2),
            "daily_trades": mids.get(s, {}).get("daily_trades_count"),
            "spread_bps_med": med([x["spread_bps"] for x in ok]),
            "t5_min_usd_med": med([x["t5_min_usd"] for x in ok]),
            "walk_500_rt_med": med([x["walks"]["$500"]["rt_walk_bps"] for x in ok]),
            "walk_2000_rt_med": med([x["walks"]["$2000"]["rt_walk_bps"] for x in ok]),
            "total_makers_med": med([x["total_makers"] for x in ok]),
            "bbo_makers_med": med([x["bbo_makers"] for x in ok]),
            "prints_in_30s": len(in_win),
            "prints_per_min_30s": round(len(in_win) / max(1.0, dur_s) * 60.0, 2),
            "usd_in_30s": round(sum(t["usd"] for t in in_win), 2),
            "last_trade_age_s": last_age,
            "recent_100_span_s": round(span_s, 1),
        }
    return {"duration_s": round(dur_s, 2), "summary": summary}


def probe_extended_30s():
    """30s live print tape + L2 walk ($500/$2k) on XTENSPOT-USD, XTEN-USD, STRK-USD, FTNT-USD + hedge check."""
    syms = ["XTENSPOT-USD", "XTEN-USD", "STRK-USD", "FTNT-USD"]
    # Fetch market specs
    mk = req_json("https://api.starknet.extended.exchange/api/v1/info/markets")
    specs = {}
    if mk["ok"]:
        for m in mk["data"].get("data", []):
            if m.get("name") in syms:
                st = m.get("marketStats", {})
                specs[m["name"]] = {
                    "type": m.get("type"),
                    "category": m.get("category"),
                    "status": m.get("status"),
                    "dailyVolume": st.get("dailyVolume"),
                    "openInterest": st.get("openInterest"),
                    "fundingRate": st.get("fundingRate"),
                    "tradingConfig": m.get("tradingConfig"),
                }

    # Check if XTEN is listed on Binance / Bybit / OKX / Gate / Hyperliquid (hedge check!)
    xten_hedges = {}
    for name, url in [
        ("binance_spot", "https://api.binance.com/api/v3/ticker/price?symbol=XTENUSDT"),
        ("binance_fut", "https://fapi.binance.com/fapi/v1/ticker/price?symbol=XTENUSDT"),
        ("bybit", "https://api.bybit.com/v5/market/tickers?category=linear&symbol=XTENUSDT"),
        ("gate_spot", "https://api.gateio.ws/api/v4/spot/tickers?currency_pair=XTEN_USDT"),
        ("gate_fut", "https://api.gateio.ws/api/v4/futures/usdt/contracts/XTEN_USDT"),
    ]:
        r = req_json(url)
        xten_hedges[name] = {"status": r.get("status"), "ok": r.get("ok"), "snip": str(r.get("data"))[:120] if r.get("ok") else r.get("error")}

    snaps = {s: [] for s in syms}
    seen_trades = {s: {} for s in syms}
    t0 = time.monotonic()
    t0_wall = time.time()
    for i in range(4):  # 0, 10, 20, 30s
        wait = t0 + i * 10.0 - time.monotonic()
        if wait > 0:
            time.sleep(wait)
        for s in syms:
            br = req_json(f"https://api.starknet.extended.exchange/api/v1/info/markets/{s}/orderbook")
            if br["ok"] and br["data"].get("data"):
                d = br["data"]["data"]
                bids = [(float(x["price"]), float(x["qty"])) for x in d.get("bid", [])]
                asks = [(float(x["price"]), float(x["qty"])) for x in d.get("ask", [])]
                w = walk_book(bids, asks)
                w["snap_i"] = i
                snaps[s].append(w)
            else:
                snaps[s].append({"snap_i": i, "error": br.get("status") or br.get("error")})

            tr = req_json(f"https://api.starknet.extended.exchange/api/v1/info/markets/{s}/trades")
            if tr["ok"] and tr["data"].get("data"):
                for t in tr["data"]["data"]:
                    tid = str(t.get("i") or f"{t.get('T')}_{t.get('p')}_{t.get('q')}")
                    ts_ms = int(t.get("T", 0))
                    seen_trades[s][tid] = {
                        "ts_s": ts_ms / 1000.0,
                        "px": float(t.get("p", 0)),
                        "sz": float(t.get("q", 0)),
                    }

    t_end_wall = time.time()
    dur_s = t_end_wall - t0_wall
    summary = {}
    for s in syms:
        ok = [x for x in snaps[s] if "spread_bps" in x]
        in_win = [t for t in seen_trades[s].values() if t["ts_s"] >= t0_wall - 1.0]
        all_t = sorted(seen_trades[s].values(), key=lambda x: x["ts_s"])
        last_age = round(t_end_wall - all_t[-1]["ts_s"], 2) if all_t else None
        span_s = (all_t[-1]["ts_s"] - all_t[0]["ts_s"]) if len(all_t) >= 2 else 0
        tot_usd = sum(t["px"] * t["sz"] for t in all_t)
        rep_vol = float(specs.get(s, {}).get("dailyVolume") or 0)
        obs_24h = (tot_usd / span_s * 86400.0) if span_s > 5 else None
        bbo_changes = sum(1 for a, b in zip(ok, ok[1:]) if (a["best_bid"], a["best_ask"]) != (b["best_bid"], b["best_ask"]))
        summary[s] = {
            "spec": specs.get(s),
            "snaps_ok": len(ok),
            "spread_bps_med": med([x["spread_bps"] for x in ok]),
            "t5_min_usd_med": med([x["t5_min_usd"] for x in ok]),
            "walk_500_rt_med": med([x["walks"]["$500"]["rt_walk_bps"] for x in ok]),
            "walk_2000_rt_med": med([x["walks"]["$2000"]["rt_walk_bps"] for x in ok]),
            "bbo_10s_refresh_pct": round(100.0 * bbo_changes / max(1, len(ok) - 1), 1) if len(ok) > 1 else None,
            "prints_in_30s": len(in_win),
            "usd_in_30s": round(sum(t["px"] * t["sz"] for t in in_win), 2),
            "last_trade_age_s": last_age,
            "recent_tape_n": len(all_t),
            "recent_tape_span_s": round(span_s, 1),
            "obs_to_rep_ratio": round(obs_24h / rep_vol, 3) if (obs_24h and rep_vol > 0) else None,
        }
    return {"duration_s": round(dur_s, 2), "xten_cex_hedges": xten_hedges, "summary": summary}


def probe_au_90s():
    """10 snapshots (0s..90s, every 10s) of XRP-AUD across CoinJar, IR, BTCM + CoinJar USDTAUD/USDCAUD/BTCUSDC."""
    xrp_snaps = []
    cj_extra = {p: [] for p in ("USDTAUD", "USDCAUD", "BTCUSDC", "BTCAUD")}

    def fetch_cj_book(pair):
        r = req_json(f"https://data.exchange.coinjar.com/products/{pair}/book?level=2")
        if not r["ok"]:
            return None
        bids = [(float(p), float(q)) for p, q in r["data"].get("bids", [])]
        asks = [(float(p), float(q)) for p, q in r["data"].get("asks", [])]
        return walk_book(bids, asks)

    def fetch_ir_book(coin="xrp"):
        r = req_json(f"https://api.independentreserve.com/Public/GetOrderBook?primaryCurrencyCode={coin}&secondaryCurrencyCode=aud")
        if not r["ok"]:
            return None
        # Aggregate by price
        bmap, amap = {}, {}
        for x in r["data"].get("BuyOrders", []):
            p, q = float(x["Price"]), float(x["Volume"])
            bmap[p] = bmap.get(p, 0.0) + q
        for x in r["data"].get("SellOrders", []):
            p, q = float(x["Price"]), float(x["Volume"])
            amap[p] = amap.get(p, 0.0) + q
        bids = sorted(bmap.items(), key=lambda x: -x[0])
        asks = sorted(amap.items(), key=lambda x: x[0])
        return walk_book(bids, asks)

    def fetch_btcm_book(pair="XRP-AUD"):
        r = req_json(f"https://api.btcmarkets.net/v3/markets/{pair}/orderbook")
        if not r["ok"]:
            return None
        bids = [(float(p), float(q)) for p, q in r["data"].get("bids", [])]
        asks = [(float(p), float(q)) for p, q in r["data"].get("asks", [])]
        return walk_book(bids, asks)

    t0 = time.monotonic()
    for i in range(10):  # 0, 10, ..., 90s
        wait = t0 + i * 10.0 - time.monotonic()
        if wait > 0:
            time.sleep(wait)
        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as ex:
            fcj = ex.submit(fetch_cj_book, "XRPAUD")
            fir = ex.submit(fetch_ir_book, "xrp")
            fbt = ex.submit(fetch_btcm_book, "XRP-AUD")
            fbin = ex.submit(req_json, "https://api.binance.com/api/v3/ticker/bookTicker?symbol=XRPUSDT")
            cj, ir, bt, bn = fcj.result(), fir.result(), fbt.result(), fbin.result()

        row = {"snap_i": i, "t_s": round(time.monotonic() - t0, 1)}
        for nm, bk in (("coinjar", cj), ("ir", ir), ("btcm", bt)):
            if bk and "best_bid" in bk:
                row[nm] = {
                    "bid": bk["best_bid"],
                    "ask": bk["best_ask"],
                    "mid": bk["mid"],
                    "spread_bps": bk["spread_bps"],
                    "t5_min_aud": bk["t5_min_usd"],
                }
        if bn and bn.get("ok"):
            row["binance_xrpusdt_mid"] = round(0.5 * (float(bn["data"]["bidPrice"]) + float(bn["data"]["askPrice"])), 6)

        # Compute all pairwise taker crosses (buy A ask, sell B bid)
        crosses = {}
        avail = [nm for nm in ("coinjar", "ir", "btcm") if nm in row]
        for a in avail:
            for b in avail:
                if a == b:
                    continue
                cr = (row[b]["bid"] - row[a]["ask"]) / row[a]["mid"] * 1e4
                crosses[f"buy_{a}_sell_{b}"] = round(cr, 2)
        row["taker_crosses_bps"] = crosses
        row["max_cross_bps"] = max(crosses.values()) if crosses else None
        xrp_snaps.append(row)

        # On snaps 0, 3, 6, 9 also sample CoinJar USDTAUD/USDCAUD/BTCUSDC/BTCAUD
        if i in (0, 3, 6, 9):
            for p in cj_extra:
                bk = fetch_cj_book(p)
                if bk and "spread_bps" in bk:
                    cj_extra[p].append({"snap_i": i, "bid": bk["best_bid"], "ask": bk["best_ask"], "spread_bps": bk["spread_bps"], "t5_min": bk["t5_min_usd"]})

    # Also grab CoinJar recent trades on XRPAUD, USDTAUD, BTCUSDC
    cj_trades = {}
    for p in ("XRPAUD", "USDTAUD", "USDCAUD", "BTCUSDC", "BTCAUD"):
        tr = req_json(f"https://data.exchange.coinjar.com/products/{p}/trades?limit=50")
        if tr["ok"] and isinstance(tr["data"], list) and tr["data"]:
            t_list = tr["data"]
            cj_trades[p] = {
                "count": len(t_list),
                "latest": t_list[0],
                "oldest": t_list[-1],
            }

    # Summarize XRP-AUD cross persistence
    max_crosses = [r["max_cross_bps"] for r in xrp_snaps if r.get("max_cross_bps") is not None]
    pos_cross_snaps = sum(1 for c in max_crosses if c > 0)
    gt10_cross_snaps = sum(1 for c in max_crosses if c > 10.0)
    return {
        "xrp_aud_10snap_summary": {
            "n_snaps": len(xrp_snaps),
            "coinjar_spread_med_bps": med([r["coinjar"]["spread_bps"] for r in xrp_snaps if "coinjar" in r]),
            "ir_spread_med_bps": med([r["ir"]["spread_bps"] for r in xrp_snaps if "ir" in r]),
            "btcm_spread_med_bps": med([r["btcm"]["spread_bps"] for r in xrp_snaps if "btcm" in r]),
            "max_cross_med_bps": med(max_crosses),
            "max_cross_min_max_bps": [min(max_crosses), max(max_crosses)] if max_crosses else None,
            "pos_cross_snaps": pos_cross_snaps,
            "gt_10bps_cross_snaps": gt10_cross_snaps,
        },
        "xrp_aud_snaps": xrp_snaps,
        "coinjar_other_pairs": cj_extra,
        "coinjar_recent_trades": cj_trades,
    }


def main():
    t0 = time.monotonic()
    with concurrent.futures.ThreadPoolExecutor(max_workers=5) as ex:
        f_grvt = ex.submit(probe_grvt_60s)
        f_hip3 = ex.submit(probe_hip3_60s)
        f_lt = ex.submit(probe_lighter_30s)
        f_ext = ex.submit(probe_extended_30s)
        f_au = ex.submit(probe_au_90s)
        out = {
            "utc": datetime.now(timezone.utc).isoformat(),
            "vantage": "Sydney_AU_read_only",
            "grvt_60s": f_grvt.result(),
            "hip3_60s": f_hip3.result(),
            "lighter_30s": f_lt.result(),
            "extended_30s": f_ext.result(),
            "au_clobs_90s": f_au.result(),
            "total_elapsed_s": round(time.monotonic() - t0, 2),
        }

    path = "/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/cex/raw/wave2/live_pockets_1_to_4.json"
    with open(path, "w", encoding="utf-8") as f:
        json.dump(out, f, indent=2)
    print(f"Saved {path} ({len(json.dumps(out))/1024:.1f} KB) in {out['total_elapsed_s']}s")


if __name__ == "__main__":
    main()
