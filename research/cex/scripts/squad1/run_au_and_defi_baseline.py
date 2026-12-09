#!/usr/bin/env python3
"""
Squad 1: Live Competition Thermometer — Track A (AU Domestic Spot CLOBs) & Track B
(Hyperliquid HIP-3 Cross-DEX & Lighter Long-Tail Fresh Baseline Check).

Measures across N=4 snapshots (0s, +5s, +10s, +15s) from Sydney AU vantage:
  - Spread p10/p50/p90 (bps)
  - Executable L2 walk cost at $500, $2,000, $5,000 (USD equivalent)
  - BBO price & size refresh rate (%) across 5s intervals
  - Live trade print frequency & observed vs reported 24h volume ratio
  - Cross-exchange executable spreads (AU domestic AUD CLOBs & HIP-3 xyz<->io<->para)

Outputs compact JSON (<500 KB) to research/cex/raw/squad1/au_and_defi_thermometer.json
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
OUT_PATH = ROOT / "research/cex/raw/squad1/au_and_defi_thermometer.json"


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
        return round(s[lo], 3)
    return round(s[lo] + (s[hi] - s[lo]) * (idx - lo), 3)


def walk_cost_bps(levels, mid, target_notional, side):
    """Exact volume-weighted execution cost from mid in bps for target_notional (in quote ccy)."""
    if not levels or mid <= 0:
        return None
    rem = target_notional
    qty_acc = 0.0
    cost_acc = 0.0
    for px, qty in levels:
        if px <= 0 or qty <= 0:
            continue
        lvl_notional = px * qty
        take_n = min(rem, lvl_notional)
        take_q = take_n / px
        cost_acc += take_n
        qty_acc += take_q
        rem -= take_n
        if rem <= 1e-6:
            break
    if rem > target_notional * 0.01 or qty_acc <= 0:
        return None  # Insufficient depth on book
    vwap = cost_acc / qty_acc
    if side == "ask":
        return round((vwap - mid) / mid * 10_000.0, 2)
    else:
        return round((mid - vwap) / mid * 10_000.0, 2)


def analyze_book(bids, asks, fx_to_usd=1.0):
    """bids: list of (px, qty) desc; asks: list of (px, qty) asc. fx_to_usd converts quote->USD."""
    if not bids or not asks:
        return None
    bb, bq = bids[0]
    ba, aq = asks[0]
    if bb <= 0 or ba <= 0 or ba < bb:
        return None
    mid = 0.5 * (bb + ba)
    sp_bps = (ba - bb) / mid * 10_000.0
    t1_bid_usd = bb * bq * fx_to_usd
    t1_ask_usd = ba * aq * fx_to_usd
    t5_bid_usd = sum(p * q for p, q in bids[:5]) * fx_to_usd
    t5_ask_usd = sum(p * q for p, q in asks[:5]) * fx_to_usd
    res = {
        "bid": bb,
        "ask": ba,
        "mid": mid,
        "bid_sz": bq,
        "ask_sz": aq,
        "spread_bps": round(sp_bps, 3),
        "t1_min_usd": round(min(t1_bid_usd, t1_ask_usd), 1),
        "t5_min_usd": round(min(t5_bid_usd, t5_ask_usd), 1),
    }
    for sz_usd in (500, 2000, 5000):
        q_target = sz_usd / fx_to_usd
        wb = walk_cost_bps(bids, mid, q_target, "bid")
        wa = walk_cost_bps(asks, mid, q_target, "ask")
        res[f"walk_{sz_usd}_bps"] = (
            round(0.5 * (wb + wa), 2) if (wb is not None and wa is not None) else None
        )
    return res


def parse_iso_ts(s):
    if not s:
        return None
    s = s.replace("Z", "+00:00")
    # Truncate fractional seconds > 6 digits (IR returns 7 digits)
    if "." in s:
        head, tail = s.split(".", 1)
        frac = ""
        rest = ""
        for i, ch in enumerate(tail):
            if ch.isdigit():
                frac += ch
            else:
                rest = tail[i:]
                break
        s = f"{head}.{frac[:6]}{rest}"
    return datetime.fromisoformat(s).timestamp()


def summarize_trades(trades_list, now_ts, fx_to_usd=1.0, vol_24h_usd=None):
    """trades_list: list of (ts_sec, price, qty_base)."""
    if not trades_list:
        return {"count": 0, "last_trade_age_sec": None, "prints_per_min": 0.0, "obs_usd_per_min": 0.0, "obs_to_reported_ratio": None}
    ts_sorted = sorted(trades_list, key=lambda x: x[0], reverse=True)
    newest = ts_sorted[0][0]
    oldest = ts_sorted[-1][0]
    age = max(0.0, now_ts - newest)
    span_sec = max(60.0, now_ts - oldest) if len(ts_sorted) < 20 else max(10.0, newest - oldest)
    # Use span from now to oldest if trades are sparse so we don't inflate old bursts
    eff_span = max(span_sec, now_ts - oldest)
    prints_per_min = len(ts_sorted) / (eff_span / 60.0) if eff_span > 0 else 0.0
    usd_sum = sum(p * q * fx_to_usd for _, p, q in ts_sorted)
    obs_usd_min = usd_sum / (eff_span / 60.0) if eff_span > 0 else 0.0
    ratio = None
    if vol_24h_usd and vol_24h_usd > 0:
        rep_usd_min = vol_24h_usd / 1440.0
        ratio = round(obs_usd_min / rep_usd_min, 3) if rep_usd_min > 0 else None
    return {
        "count": len(ts_sorted),
        "last_trade_age_sec": round(age, 1),
        "prints_per_min": round(prints_per_min, 2),
        "obs_usd_per_min": round(obs_usd_min, 1),
        "obs_to_reported_ratio": ratio,
    }


def run_au_domestic():
    print("=== Running Track A: AU Domestic Spot CLOBs (N=4, 5s cadence) ===")
    # 1. Get live AUD/USD FX from Vest AUD-USD-PERP & Binance refs
    errors = []
    aud_usd = 0.658  # fallback tagged if Vest fails
    aud_usd_source = "fallback"
    try:
        vt = http_json("https://server-prod.hz.vestmarkets.com/v2/ticker/24hr")
        for row in vt.get("tickers", []):
            if row.get("symbol") == "AUD-USD-PERP":
                aud_usd = float(row["markPrice"])
                aud_usd_source = "vest:AUD-USD-PERP"
                break
    except Exception as e:
        errors.append(f"vest_fx: {e}")

    # 2. Fetch 24h tickers once for BTC Markets, Independent Reserve, CoinJar, Binance
    bin_ref = {}
    try:
        bt = http_json("https://api.binance.com/api/v3/ticker/bookTicker")
        for r in bt:
            bin_ref[r["symbol"]] = 0.5 * (float(r["bidPrice"]) + float(r["askPrice"]))
    except Exception as e:
        errors.append(f"binance_spot_ref: {e}")

    btcm_vols = {}
    try:
        for t in http_json("https://api.btcmarkets.net/v3/markets/tickers"):
            btcm_vols[t["marketId"]] = float(t.get("volume24h") or 0) * float(t.get("lastPrice") or 0) * aud_usd
    except Exception as e:
        errors.append(f"btcm_tickers: {e}")

    au_assets = [
        ("BTC", "BTC-AUD", "xbt", "BTCAUD", "BTCUSDT"),
        ("ETH", "ETH-AUD", "eth", "ETHAUD", "ETHUSDT"),
        ("SOL", "SOL-AUD", "sol", "SOLAUD", "SOLUSDT"),
        ("XRP", "XRP-AUD", "xrp", "XRPAUD", "XRPUSDT"),
        ("DOGE", "DOGE-AUD", "doge", "DOGEAUD", "DOGEUSDT"),
        ("LINK", "LINK-AUD", "link", "LINKAUD", "LINKUSDT"),
        ("AAVE", "AAVE-AUD", "aave", "AAVEAUD", "AAVEUSDT"),
        ("USDT", "USDT-AUD", "usdt", "USDTAUD", None),
    ]

    ir_vols = {}
    def fetch_ir_vol(a):
        try:
            s = http_json(f"https://api.independentreserve.com/Public/GetMarketSummary?primaryCurrencyCode={a[2]}&secondaryCurrencyCode=aud")
            return a[0], float(s.get("DayVolumeXbtInSecondaryCurrrency") or 0) * aud_usd
        except Exception:
            return a[0], None
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
        for k, v in ex.map(fetch_ir_vol, au_assets):
            ir_vols[k] = v

    # Collect N=4 snapshots (0s, +5s, +10s, +15s) across all 3 AU venues
    snaps = {v: {a[0]: [] for a in au_assets} for v in ("btc-markets", "independent-reserve", "coinjar-exchange")}
    for snap_i in range(4):
        t_start = time.monotonic()
        tasks = []
        for sym, btcm_id, ir_id, cj_id, _ in au_assets:
            tasks.append(("btc-markets", sym, f"https://api.btcmarkets.net/v3/markets/{btcm_id}/orderbook"))
            tasks.append(("independent-reserve", sym, f"https://api.independentreserve.com/Public/GetOrderBook?primaryCurrencyCode={ir_id}&secondaryCurrencyCode=aud"))
            tasks.append(("coinjar-exchange", sym, f"https://data.exchange.coinjar.com/products/{cj_id}/book?level=2"))

        def fetch_book(task):
            venue, sym, url = task
            try:
                j = http_json(url, timeout=6)
                if venue == "btc-markets":
                    bids = sorted([(float(p), float(q)) for p, q in j.get("bids", [])], reverse=True)
                    asks = sorted([(float(p), float(q)) for p, q in j.get("asks", [])])
                elif venue == "independent-reserve":
                    bids = sorted([(float(x["Price"]), float(x["Volume"])) for x in j.get("BuyOrders", [])], reverse=True)
                    asks = sorted([(float(x["Price"]), float(x["Volume"])) for x in j.get("SellOrders", [])])
                else:
                    bids = sorted([(float(p), float(q)) for p, q in j.get("bids", [])], reverse=True)
                    asks = sorted([(float(p), float(q)) for p, q in j.get("asks", [])])
                return venue, sym, analyze_book(bids, asks, fx_to_usd=aud_usd), None
            except Exception as e:
                return venue, sym, None, str(e)[:80]

        with concurrent.futures.ThreadPoolExecutor(max_workers=24) as ex:
            for venue, sym, parsed, err in ex.map(fetch_book, tasks):
                if parsed:
                    snaps[venue][sym].append(parsed)
                elif err and snap_i == 0:
                    errors.append(f"{venue}:{sym}: {err}")
        if snap_i < 3:
            time.sleep(max(0.0, 5.0 - (time.monotonic() - t_start)))

    # Fetch recent trades once for print frequency & wash-vol verification
    now_ts = time.time()
    trades_out = {v: {} for v in ("btc-markets", "independent-reserve", "coinjar-exchange")}
    trade_tasks = []
    for sym, btcm_id, ir_id, cj_id, _ in au_assets:
        trade_tasks.append(("btc-markets", sym, f"https://api.btcmarkets.net/v3/markets/{btcm_id}/trades?limit=40", btcm_vols.get(btcm_id)))
        trade_tasks.append(("independent-reserve", sym, f"https://api.independentreserve.com/Public/GetRecentTrades?primaryCurrencyCode={ir_id}&secondaryCurrencyCode=aud&numberOfRecentTradesToRetrieve=40", ir_vols.get(sym)))
        trade_tasks.append(("coinjar-exchange", sym, f"https://data.exchange.coinjar.com/products/{cj_id}/trades?limit=40", None))

    def fetch_tr(task):
        venue, sym, url, v24 = task
        try:
            j = http_json(url, timeout=6)
            rows = []
            if venue == "btc-markets":
                for x in j:
                    ts = parse_iso_ts(x.get("timestamp"))
                    if ts:
                        rows.append((ts, float(x["price"]), float(x["amount"])))
            elif venue == "independent-reserve":
                for x in j.get("Trades", []):
                    ts = parse_iso_ts(x.get("TradeTimestampUtc"))
                    if ts:
                        rows.append((ts, float(x["SecondaryCurrencyTradePrice"]), float(x["PrimaryCurrencyAmount"])))
            else:
                for x in j:
                    ts = parse_iso_ts(x.get("timestamp"))
                    if ts:
                        rows.append((ts, float(x["price"]), float(x["size"])))
            return venue, sym, summarize_trades(rows, now_ts, fx_to_usd=aud_usd, vol_24h_usd=v24)
        except Exception as e:
            return venue, sym, {"error": str(e)[:80]}

    with concurrent.futures.ThreadPoolExecutor(max_workers=24) as ex:
        for venue, sym, tr in ex.map(fetch_tr, trade_tasks):
            trades_out[venue][sym] = tr

    # Compute implied USDT/AUD from AU USDT-AUD mid
    usdt_aud_mids = []
    for v in ("btc-markets", "independent-reserve", "coinjar-exchange"):
        if snaps[v]["USDT"]:
            usdt_aud_mids.append(snaps[v]["USDT"][-1]["mid"])
    usdt_aud_mid = statistics.median(usdt_aud_mids) if usdt_aud_mids else (1.0 / aud_usd)

    # Aggregate per-venue per-asset metrics + direct AUD-to-AUD cross-exchange arbitrage spreads!
    summary = {}
    for venue in ("btc-markets", "independent-reserve", "coinjar-exchange"):
        summary[venue] = {}
        for sym, btcm_id, _, _, bin_sym in au_assets:
            ss = snaps[venue][sym]
            if not ss:
                continue
            spreads = [x["spread_bps"] for x in ss]
            px_changes = sum(1 for i in range(1, len(ss)) if ss[i]["bid"] != ss[i-1]["bid"] or ss[i]["ask"] != ss[i-1]["ask"])
            sz_changes = sum(1 for i in range(1, len(ss)) if ss[i]["bid_sz"] != ss[i-1]["bid_sz"] or ss[i]["ask_sz"] != ss[i-1]["ask_sz"])
            n_int = max(1, len(ss) - 1)
            mid_usd_via_usdt = ss[-1]["mid"] / usdt_aud_mid
            basis_vs_bin = None
            if bin_sym and bin_sym in bin_ref:
                basis_vs_bin = round((mid_usd_via_usdt - bin_ref[bin_sym]) / bin_ref[bin_sym] * 10_000.0, 2)
            v24 = btcm_vols.get(btcm_id) if venue == "btc-markets" else (ir_vols.get(sym) if venue == "independent-reserve" else None)
            summary[venue][sym] = {
                "n_snaps": len(ss),
                "vol_24h_usd": round(v24, 1) if v24 is not None else None,
                "spread_p10": pct(spreads, 10),
                "spread_p50": pct(spreads, 50),
                "spread_p90": pct(spreads, 90),
                "walk_500_bps": pct([x["walk_500_bps"] for x in ss if x["walk_500_bps"] is not None], 50),
                "walk_2000_bps": pct([x["walk_2000_bps"] for x in ss if x["walk_2000_bps"] is not None], 50),
                "walk_5000_bps": pct([x["walk_5000_bps"] for x in ss if x["walk_5000_bps"] is not None], 50),
                "t1_min_usd": pct([x["t1_min_usd"] for x in ss], 50),
                "t5_min_usd": pct([x["t5_min_usd"] for x in ss], 50),
                "bbo_px_refresh_5s_pct": round(100.0 * px_changes / n_int, 1),
                "bbo_sz_refresh_5s_pct": round(100.0 * sz_changes / n_int, 1),
                "basis_vs_binance_via_usdtaud_bps": basis_vs_bin,
                "trades": trades_out[venue].get(sym),
            }

    # Check direct AUD-to-AUD cross-exchange spreads across the 3 AU exchanges
    cross_au = []
    venues_list = ("btc-markets", "independent-reserve", "coinjar-exchange")
    for sym, *_ in au_assets:
        for i in range(len(venues_list)):
            for j in range(i + 1, len(venues_list)):
                v1, v2 = venues_list[i], venues_list[j]
                s1, s2 = snaps[v1][sym], snaps[v2][sym]
                n = min(len(s1), len(s2))
                if n == 0:
                    continue
                mid_diffs = []
                taker_crosses = []
                for k in range(n):
                    m1, m2 = s1[k]["mid"], s2[k]["mid"]
                    mid_diffs.append((m2 - m1) / m1 * 10_000.0)
                    c12 = (s2[k]["bid"] - s1[k]["ask"]) / m1 * 10_000.0
                    c21 = (s1[k]["bid"] - s2[k]["ask"]) / m2 * 10_000.0
                    taker_crosses.append(max(c12, c21))
                cross_au.append({
                    "asset": sym,
                    "pair": f"{v1} vs {v2}",
                    "mid_diff_p50_bps": pct(mid_diffs, 50),
                    "best_taker_cross_p50_bps": pct(taker_crosses, 50),
                    "best_taker_cross_max_bps": round(max(taker_crosses), 2),
                })

    return {
        "aud_usd_fx": aud_usd,
        "aud_usd_source": aud_usd_source,
        "usdt_aud_implied_mid": round(usdt_aud_mid, 5),
        "errors": errors,
        "venues": summary,
        "cross_au_spreads": cross_au,
    }


def run_defi_winners_check():
    print("=== Running Track B: Hyperliquid HIP-3 & Lighter Long-Tail Fresh Check (N=4, 5s) ===")
    errors = []
    # 1. Hyperliquid HIP-3 target markets
    hip3_targets = [
        "xyz:NVDA", "io:NVDA",
        "xyz:NBIS", "io:NBIS",
        "xyz:MU", "io:MU",
        "xyz:NET", "para:NET",
        "xyz:ANT", "para:ANTH",
        "xyz:SMCI", "para:SMCI",
        "xyz:RBLX", "xyz:SHEIN", "io:IONQ", "para:UNITREE",
        "BTC", # HyperCore shark-tank control
    ]
    # 2. Lighter target markets (discover IDs dynamically)
    lighter_map = {}
    try:
        ld = http_json("https://mainnet.zklighter.elliot.ai/api/v1/orderBookDetails", timeout=8)
        for row in ld.get("order_book_details", []):
            lighter_map[row["symbol"]] = {
                "market_id": row["market_id"],
                "vol_24h_usd": float(row.get("daily_quote_token_volume") or 0),
                "trades_24h": int(row.get("daily_trades_count") or 0),
            }
    except Exception as e:
        errors.append(f"lighter_details: {e}")

    lighter_targets = ["BTC", "ETH", "AZTEC", "CASHCAT", "USELESS", "ZK", "CHIP", "NET", "NATGAS", "DRV", "SOXS", "XMR"]
    lighter_targets = [s for s in lighter_targets if s in lighter_map]

    hl_snaps = {s: [] for s in hip3_targets}
    lt_snaps = {s: [] for s in lighter_targets}

    for snap_i in range(4):
        t_start = time.monotonic()

        def fetch_hl(coin):
            try:
                j = http_json("https://api.hyperliquid.xyz/info", method="POST", body={"type": "l2Book", "coin": coin}, timeout=6)
                lvls = j.get("levels", [[], []])
                bids = [(float(x["px"]), float(x["sz"])) for x in lvls[0]]
                asks = [(float(x["px"]), float(x["sz"])) for x in lvls[1]]
                return coin, analyze_book(bids, asks, fx_to_usd=1.0), None
            except Exception as e:
                return coin, None, str(e)[:80]

        def fetch_lt(sym):
            mid_id = lighter_map[sym]["market_id"]
            try:
                j = http_json(f"https://mainnet.zklighter.elliot.ai/api/v1/orderBookOrders?market_id={mid_id}&limit=50", timeout=6)
                # Aggregate resting orders by price & count distinct owner_account_index
                bid_lvls, ask_lvls = {}, {}
                makers = set()
                bbo_makers = set()
                raw_bids = j.get("bids", [])
                raw_asks = j.get("asks", [])
                for idx, o in enumerate(raw_bids):
                    p = float(o["price"])
                    q = float(o["remaining_base_amount"])
                    bid_lvls[p] = bid_lvls.get(p, 0.0) + q
                    if o.get("owner_account_index") is not None:
                        makers.add(o["owner_account_index"])
                        if idx < 3:
                            bbo_makers.add(o["owner_account_index"])
                for idx, o in enumerate(raw_asks):
                    p = float(o["price"])
                    q = float(o["remaining_base_amount"])
                    ask_lvls[p] = ask_lvls.get(p, 0.0) + q
                    if o.get("owner_account_index") is not None:
                        makers.add(o["owner_account_index"])
                        if idx < 3:
                            bbo_makers.add(o["owner_account_index"])
                bids = sorted(bid_lvls.items(), reverse=True)
                asks = sorted(ask_lvls.items())
                parsed = analyze_book(bids, asks, fx_to_usd=1.0)
                if parsed:
                    parsed["distinct_makers"] = len(makers)
                    parsed["bbo_makers"] = len(bbo_makers)
                return sym, parsed, None
            except Exception as e:
                return sym, None, str(e)[:80]

        with concurrent.futures.ThreadPoolExecutor(max_workers=12) as ex:
            f_hl = [ex.submit(fetch_hl, c) for c in hip3_targets]
            f_lt = [ex.submit(fetch_lt, s) for s in lighter_targets]
            for f in f_hl:
                c, p, err = f.result()
                if p:
                    hl_snaps[c].append(p)
                elif err and snap_i == 0:
                    errors.append(f"hl:{c}: {err}")
            for f in f_lt:
                s, p, err = f.result()
                if p:
                    lt_snaps[s].append(p)
                elif err and snap_i == 0:
                    errors.append(f"lt:{s}: {err}")
        if snap_i < 3:
            time.sleep(max(0.0, 5.0 - (time.monotonic() - t_start)))

    def agg(snaps_dict, extra_fn=None):
        out = {}
        for k, ss in snaps_dict.items():
            if not ss:
                continue
            spreads = [x["spread_bps"] for x in ss]
            px_ch = sum(1 for i in range(1, len(ss)) if ss[i]["bid"] != ss[i-1]["bid"] or ss[i]["ask"] != ss[i-1]["ask"])
            n_int = max(1, len(ss) - 1)
            row = {
                "n_snaps": len(ss),
                "spread_p10": pct(spreads, 10),
                "spread_p50": pct(spreads, 50),
                "spread_p90": pct(spreads, 90),
                "walk_500_bps": pct([x["walk_500_bps"] for x in ss if x["walk_500_bps"] is not None], 50),
                "walk_2000_bps": pct([x["walk_2000_bps"] for x in ss if x["walk_2000_bps"] is not None], 50),
                "walk_5000_bps": pct([x["walk_5000_bps"] for x in ss if x["walk_5000_bps"] is not None], 50),
                "t1_min_usd": pct([x["t1_min_usd"] for x in ss], 50),
                "t5_min_usd": pct([x["t5_min_usd"] for x in ss], 50),
                "bbo_px_refresh_5s_pct": round(100.0 * px_ch / n_int, 1),
            }
            if extra_fn:
                row.update(extra_fn(k, ss))
            out[k] = row
        return out

    # Cross-HIP-3 live overlap check
    hip3_pairs = [
        ("xyz:NVDA", "io:NVDA"),
        ("xyz:NBIS", "io:NBIS"),
        ("xyz:MU", "io:MU"),
        ("xyz:NET", "para:NET"),
        ("xyz:ANT", "para:ANTH"),
        ("xyz:SMCI", "para:SMCI"),
    ]
    hip3_cross = []
    for a, b in hip3_pairs:
        sa, sb = hl_snaps.get(a, []), hl_snaps.get(b, [])
        n = min(len(sa), len(sb))
        if n == 0:
            continue
        mid_b = [(sb[i]["mid"] - sa[i]["mid"]) / sa[i]["mid"] * 10_000.0 for i in range(n)]
        tkr_c = [max((sb[i]["bid"] - sa[i]["ask"]) / sa[i]["mid"] * 10_000.0, (sa[i]["bid"] - sb[i]["ask"]) / sb[i]["mid"] * 10_000.0) for i in range(n)]
        hip3_cross.append({
            "pair": f"{a} vs {b}",
            "mid_basis_p50_bps": pct(mid_b, 50),
            "taker_cross_p50_bps": pct(tkr_c, 50),
            "taker_cross_max_bps": round(max(tkr_c), 2),
        })

    return {
        "errors": errors,
        "hyperliquid_hip3": agg(hl_snaps),
        "hyperliquid_hip3_overlaps": hip3_cross,
        "lighter_longtail": agg(
            lt_snaps,
            lambda s, ss: {
                "vol_24h_usd": round(lighter_map[s]["vol_24h_usd"], 1),
                "trades_24h": lighter_map[s]["trades_24h"],
                "prints_per_min_24h_avg": round(lighter_map[s]["trades_24h"] / 1440.0, 2),
                "distinct_makers_p50": pct([x["distinct_makers"] for x in ss], 50),
                "bbo_makers_p50": pct([x["bbo_makers"] for x in ss], 50),
            },
        ),
    }


def main():
    t0 = datetime.now(timezone.utc).isoformat()
    au = run_au_domestic()
    defi = run_defi_winners_check()
    out = {
        "generated_utc": t0,
        "vantage": "Sydney, NSW, Australia",
        "track_a_au_domestic_spot": au,
        "track_b_defi_winners_baseline": defi,
    }
    OUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    with open(OUT_PATH, "w") as f:
        json.dump(out, f, indent=2)
    print(f"\nWrote {OUT_PATH} ({OUT_PATH.stat().st_size / 1024:.1f} KB)")

    print("\n=== TRACK A: AU DOMESTIC SPOT CLOBs (SPREAD & $500/$2k/$5k WALK & PRINTS) ===")
    for v, pairs in au["venues"].items():
        print(f"\n  [{v}]")
        for sym, m in pairs.items():
            tr = m.get("trades") or {}
            print(
                f"    {sym:<5} sp_p50={str(m['spread_p50']):>6}bps  walk500/2k/5k={m['walk_500_bps']}/{m['walk_2000_bps']}/{m['walk_5000_bps']}  "
                f"T5=${m['t5_min_usd']:>7}  ref5s={m['bbo_px_refresh_5s_pct']:>5}%  "
                f"prints/m={tr.get('prints_per_min')}  age={tr.get('last_trade_age_sec')}s  basisBin={m['basis_vs_binance_via_usdtaud_bps']}"
            )
    print("\n=== CROSS-AU AUD ARBITRAGE SPREADS ===")
    for c in sorted(au["cross_au_spreads"], key=lambda x: x["best_taker_cross_max_bps"], reverse=True)[:10]:
        print(f"  {c['asset']:<5} {c['pair']:<42} mid_diff={c['mid_diff_p50_bps']:>6}bps  taker_cross_p50={c['best_taker_cross_p50_bps']:>6}bps (max={c['best_taker_cross_max_bps']})")

    print("\n=== TRACK B: HIP-3 OVERLAPS (FRESH) ===")
    for c in defi["hyperliquid_hip3_overlaps"]:
        print(f"  {c['pair']:<24} mid_basis={c['mid_basis_p50_bps']:>6}bps  taker_cross_p50={c['taker_cross_p50_bps']:>6}bps (max={c['taker_cross_max_bps']})")

    print("\n=== TRACK B: LIGHTER LONG-TAIL (FRESH) ===")
    for s, m in defi["lighter_longtail"].items():
        print(
            f"  {s:<9} vol=${m['vol_24h_usd']/1e6:>6.2f}M  sp_p50={m['spread_p50']:>6}bps  "
            f"walk500/2k/5k={m['walk_500_bps']}/{m['walk_2000_bps']}/{m['walk_5000_bps']}  "
            f"makers={m['distinct_makers_p50']} (bbo={m['bbo_makers_p50']})  ref5s={m['bbo_px_refresh_5s_pct']}%"
        )


if __name__ == "__main__":
    main()
