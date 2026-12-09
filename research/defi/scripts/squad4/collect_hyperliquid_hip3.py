#!/usr/bin/env python3
"""
Squad 4 Track 1: Hyperliquid HIP-3 Permissionless Builder Perps & Long-Tail Native Perps
Read-only live measurement script. Saves compact JSON/JSONL under research/defi/raw/squad4/.
"""
import concurrent.futures
import datetime
import json
import math
import os
import statistics
import time
import urllib.error
import urllib.request

RAW_DIR = "research/defi/raw/squad4"
os.makedirs(RAW_DIR, exist_ok=True)
UA = "rust-crypto-mm-research/0.1"
HL_INFO = "https://api.hyperliquid.xyz/info"


def http_json(url, payload=None, timeout=10, retries=2):
    headers = {"User-Agent": UA, "Accept": "application/json"}
    data = None
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    last_err = None
    for attempt in range(retries + 1):
        req = urllib.request.Request(url, data=data, headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            last_err = f"HTTP {e.code}: {e.read()[:120].decode('utf-8', 'replace')}"
            if e.code in (429, 500, 502, 503, 504) and attempt < retries:
                time.sleep(0.5 * (attempt + 1))
                continue
            raise RuntimeError(last_err)
        except Exception as e:
            last_err = f"{type(e).__name__}: {e}"
            if attempt < retries:
                time.sleep(0.4 * (attempt + 1))
                continue
            raise RuntimeError(last_err)
    raise RuntimeError(last_err)


def hl_info(payload):
    return http_json(HL_INFO, payload=payload, timeout=12)


def safe_float(v):
    if v is None:
        return None
    try:
        x = float(v)
        return x if math.isfinite(x) else None
    except Exception:
        return None


def compute_book_metrics(book):
    """Compute spread, mid, top-1 and top-5 depth ($) from HL l2Book response."""
    levels = book.get("levels", [])
    if len(levels) < 2 or not levels[0] or not levels[1]:
        return {
            "bid_px": None, "ask_px": None, "mid_px": None, "spread_bps": None,
            "top1_bid_usd": 0.0, "top1_ask_usd": 0.0,
            "top5_bid_usd": 0.0, "top5_ask_usd": 0.0,
            "n_bid_levels": len(levels[0]) if len(levels) > 0 else 0,
            "n_ask_levels": len(levels[1]) if len(levels) > 1 else 0,
            "top1_bid_n": 0, "top1_ask_n": 0,
            "book_time_ms": book.get("time"),
        }
    bids, asks = levels[0], levels[1]
    b0_px, b0_sz = float(bids[0]["px"]), float(bids[0]["sz"])
    a0_px, a0_sz = float(asks[0]["px"]), float(asks[0]["sz"])
    mid = 0.5 * (b0_px + a0_px)
    spread_bps = ((a0_px - b0_px) / mid * 1e4) if mid > 0 else None
    top5_bid_usd = sum(float(l["px"]) * float(l["sz"]) for l in bids[:5])
    top5_ask_usd = sum(float(l["px"]) * float(l["sz"]) for l in asks[:5])
    return {
        "bid_px": b0_px,
        "ask_px": a0_px,
        "bid_sz": b0_sz,
        "ask_sz": a0_sz,
        "mid_px": mid,
        "spread_bps": round(spread_bps, 3) if spread_bps is not None else None,
        "top1_bid_usd": round(b0_px * b0_sz, 2),
        "top1_ask_usd": round(a0_px * a0_sz, 2),
        "top5_bid_usd": round(top5_bid_usd, 2),
        "top5_ask_usd": round(top5_ask_usd, 2),
        "n_bid_levels": len(bids),
        "n_ask_levels": len(asks),
        "top1_bid_n": int(bids[0].get("n", 0)),
        "top1_ask_n": int(asks[0].get("n", 0)),
        "book_time_ms": book.get("time"),
    }


def fetch_cex_refs():
    """Fetch Binance Futures & Gate Futures book mids for crypto reference comparison."""
    refs = {"binance_perp": {}, "gate_perp": {}, "errors": []}
    try:
        bf = http_json("https://fapi.binance.com/fapi/v1/ticker/bookTicker", timeout=10)
        for row in bf:
            sym = row.get("symbol", "")
            if sym.endswith("USDT"):
                b = safe_float(row.get("bidPrice"))
                a = safe_float(row.get("askPrice"))
                if b and a and b > 0 and a > 0:
                    refs["binance_perp"][sym[:-4]] = {
                        "bid": b, "ask": a, "mid": 0.5 * (b + a)
                    }
    except Exception as e:
        refs["errors"].append(f"binance_fapi:{e}")
    try:
        gf = http_json("https://api.gateio.ws/api/v4/futures/usdt/tickers", timeout=10)
        for row in gf:
            c = row.get("contract", "")
            if c.endswith("_USDT"):
                b = safe_float(row.get("highest_bid"))
                a = safe_float(row.get("lowest_ask"))
                if b and a and b > 0 and a > 0:
                    refs["gate_perp"][c[:-5]] = {
                        "bid": b, "ask": a, "mid": 0.5 * (b + a)
                    }
    except Exception as e:
        refs["errors"].append(f"gate_futures:{e}")
    return refs


def main():
    t_start_utc = datetime.datetime.now(datetime.timezone.utc).isoformat()
    print(f"[{t_start_utc}] Starting Hyperliquid HIP-3 + HyperCore recon...")

    # 1. Enumerate spotMeta (collateral token names) & perpDexs
    spot_meta = hl_info({"type": "spotMeta"})
    token_map = {t["index"]: t["name"] for t in spot_meta.get("tokens", [])}
    perp_dexs = hl_info({"type": "perpDexs"})

    dex_summaries = []
    all_hip3_markets = []
    dex_names_active = []

    for dex in perp_dexs:
        if dex is None:
            continue
        name = dex["name"]
        try:
            meta, ctxs = hl_info({"type": "metaAndAssetCtxs", "dex": name})
        except Exception as e:
            dex_summaries.append({"name": name, "error": str(e)})
            continue
        col_id = meta.get("collateralToken")
        col_sym = token_map.get(col_id, f"token_{col_id}")
        universe = meta.get("universe", [])
        oi_caps = dict(dex.get("assetToStreamingOiCap", []))
        fund_mults = dict(dex.get("assetToFundingMultiplier", []))

        tot_vol = 0.0
        tot_oi = 0.0
        active_cnt = 0
        delisted_cnt = 0
        for u, c in zip(universe, ctxs):
            coin = u["name"]
            is_delisted = bool(u.get("isDelisted", False))
            if is_delisted:
                delisted_cnt += 1
            vol = safe_float(c.get("dayNtlVlm")) or 0.0
            oi_base = safe_float(c.get("openInterest")) or 0.0
            mark = safe_float(c.get("markPx"))
            oracle = safe_float(c.get("oraclePx"))
            mid = safe_float(c.get("midPx"))
            funding = safe_float(c.get("funding"))
            impact = c.get("impactPxs")
            oi_usd = oi_base * mark if (mark and oi_base) else 0.0
            tot_vol += vol
            tot_oi += oi_usd
            if vol > 0 or oi_usd > 0 or mid is not None:
                active_cnt += 1

            impact_spread_bps = None
            if isinstance(impact, list) and len(impact) == 2:
                ib, ia = safe_float(impact[0]), safe_float(impact[1])
                if ib and ia and (ib + ia) > 0:
                    impact_spread_bps = round((ia - ib) / (0.5 * (ib + ia)) * 1e4, 2)
            mark_vs_oracle_bps = None
            if mark and oracle and oracle > 0:
                mark_vs_oracle_bps = round((mark - oracle) / oracle * 1e4, 2)
            mid_vs_oracle_bps = None
            if mid and oracle and oracle > 0:
                mid_vs_oracle_bps = round((mid - oracle) / oracle * 1e4, 2)

            all_hip3_markets.append({
                "dex": name,
                "collateral": col_sym,
                "coin": coin,
                "ticker": coin.split(":", 1)[1] if ":" in coin else coin,
                "max_leverage": u.get("maxLeverage"),
                "only_isolated": bool(u.get("onlyIsolated", False)),
                "is_delisted": is_delisted,
                "oi_cap_usd": safe_float(oi_caps.get(coin)),
                "funding_mult": safe_float(fund_mults.get(coin)),
                "day_vol_usd": round(vol, 2),
                "oi_usd": round(oi_usd, 2),
                "mark_px": mark,
                "oracle_px": oracle,
                "mid_px": mid,
                "funding_1h": funding,
                "funding_ann_pct": round(funding * 24 * 365 * 100, 2) if funding is not None else None,
                "mark_vs_oracle_bps": mark_vs_oracle_bps,
                "mid_vs_oracle_bps": mid_vs_oracle_bps,
                "impact_spread_bps": impact_spread_bps,
            })

        if tot_vol > 0 or active_cnt > 0:
            dex_names_active.append(name)
        dex_summaries.append({
            "name": name,
            "full_name": dex.get("fullName"),
            "deployer": dex.get("deployer"),
            "collateral_token_id": col_id,
            "collateral_symbol": col_sym,
            "n_assets": len(universe),
            "n_delisted": delisted_cnt,
            "n_active_vol_or_oi": active_cnt,
            "total_day_vol_usd": round(tot_vol, 2),
            "total_oi_usd": round(tot_oi, 2),
        })

    # 2. Enumerate native HyperCore perps
    core_meta, core_ctxs = hl_info({"type": "metaAndAssetCtxs"})
    core_markets = []
    for u, c in zip(core_meta.get("universe", []), core_ctxs):
        coin = u["name"]
        is_delisted = bool(u.get("isDelisted", False))
        vol = safe_float(c.get("dayNtlVlm")) or 0.0
        oi_base = safe_float(c.get("openInterest")) or 0.0
        mark = safe_float(c.get("markPx"))
        oracle = safe_float(c.get("oraclePx"))
        mid = safe_float(c.get("midPx"))
        funding = safe_float(c.get("funding"))
        impact = c.get("impactPxs")
        oi_usd = oi_base * mark if (mark and oi_base) else 0.0
        impact_spread_bps = None
        if isinstance(impact, list) and len(impact) == 2:
            ib, ia = safe_float(impact[0]), safe_float(impact[1])
            if ib and ia and (ib + ia) > 0:
                impact_spread_bps = round((ia - ib) / (0.5 * (ib + ia)) * 1e4, 2)
        mark_vs_oracle_bps = round((mark - oracle) / oracle * 1e4, 2) if (mark and oracle and oracle > 0) else None
        mid_vs_oracle_bps = round((mid - oracle) / oracle * 1e4, 2) if (mid and oracle and oracle > 0) else None
        core_markets.append({
            "dex": "hypercore",
            "collateral": "USDC",
            "coin": coin,
            "ticker": coin,
            "max_leverage": u.get("maxLeverage"),
            "only_isolated": bool(u.get("onlyIsolated", False)),
            "is_delisted": is_delisted,
            "day_vol_usd": round(vol, 2),
            "oi_usd": round(oi_usd, 2),
            "mark_px": mark,
            "oracle_px": oracle,
            "mid_px": mid,
            "funding_1h": funding,
            "funding_ann_pct": round(funding * 24 * 365 * 100, 2) if funding is not None else None,
            "mark_vs_oracle_bps": mark_vs_oracle_bps,
            "mid_vs_oracle_bps": mid_vs_oracle_bps,
            "impact_spread_bps": impact_spread_bps,
        })

    active_core = [m for m in core_markets if not m["is_delisted"] and m["mid_px"] is not None]
    active_hip3 = [m for m in all_hip3_markets if not m["is_delisted"] and m["mid_px"] is not None]

    print(f"Active HIP-3 DEXs: {dex_names_active} | Active HIP-3 markets: {len(active_hip3)} / {len(all_hip3_markets)}")
    print(f"Active HyperCore perps: {len(active_core)} / {len(core_markets)}")

    # Save catalog
    catalog = {
        "timestamp_utc": t_start_utc,
        "endpoint": HL_INFO,
        "dex_summaries": dex_summaries,
        "active_hip3_count": len(active_hip3),
        "active_core_count": len(active_core),
        "active_hip3_markets": sorted(active_hip3, key=lambda x: x["day_vol_usd"], reverse=True),
        "core_summary": {
            "total_day_vol_usd": round(sum(m["day_vol_usd"] for m in active_core), 2),
            "total_oi_usd": round(sum(m["oi_usd"] for m in active_core), 2),
            "top10_by_vol": sorted(active_core, key=lambda x: x["day_vol_usd"], reverse=True)[:10],
            "top20_widest_impact_vol_gt_100k": sorted(
                [m for m in active_core if m["day_vol_usd"] >= 100_000 and m["impact_spread_bps"] is not None],
                key=lambda x: x["impact_spread_bps"],
                reverse=True,
            )[:20],
            "top20_extreme_funding_vol_gt_100k": sorted(
                [m for m in active_core if m["day_vol_usd"] >= 100_000 and m["funding_ann_pct"] is not None],
                key=lambda x: abs(x["funding_ann_pct"]),
                reverse=True,
            )[:20],
        },
    }
    with open(os.path.join(RAW_DIR, "hl_hip3_catalog.json"), "w") as f:
        json.dump(catalog, f, indent=2)

    # 3. Select cohort for 8 consecutive live snapshots (~80s)
    cohort = []
    seen = set()

    def add_coin(c, bucket):
        if c not in seen:
            seen.add(c)
            cohort.append((c, bucket))

    # Control majors
    for c in ["BTC", "ETH", "SOL"]:
        add_coin(c, "control_major")

    # Top liquid + diverse categories from xyz
    xyz_active = sorted([m for m in active_hip3 if m["dex"] == "xyz"], key=lambda x: x["day_vol_usd"], reverse=True)
    for m in xyz_active[:10]:
        add_coin(m["coin"], "hip3_xyz_top")
    # Also pick mid/long-tail xyz with $50k-$5M vol and wide impact spread or FX/commodities/pre-IPO
    xyz_mid_wide = sorted(
        [m for m in xyz_active if 50_000 <= m["day_vol_usd"] <= 10_000_000 and m["impact_spread_bps"] is not None],
        key=lambda x: x["impact_spread_bps"],
        reverse=True,
    )
    for m in xyz_mid_wide[:6]:
        add_coin(m["coin"], "hip3_xyz_longtail")
    # Pick any FX/commodity on xyz if not yet added
    for kw in ["EUR", "JPY", "GOLD", "SILVER", "CL", "NAT", "COPPER", "PLAT"]:
        for m in xyz_active:
            if kw in m["ticker"].upper() and m["day_vol_usd"] > 50_000:
                add_coin(m["coin"], "hip3_xyz_fx_cmdty")
                break

    # Top from io (EntropyIO)
    io_active = sorted([m for m in active_hip3 if m["dex"] == "io"], key=lambda x: x["day_vol_usd"], reverse=True)
    for m in io_active[:8]:
        add_coin(m["coin"], "hip3_io")

    # Top from para (Paragon)
    para_active = sorted([m for m in active_hip3 if m["dex"] == "para"], key=lambda x: x["day_vol_usd"], reverse=True)
    for m in para_active[:6]:
        add_coin(m["coin"], "hip3_para")

    # Active from mkts
    mkts_active = sorted([m for m in active_hip3 if m["dex"] == "mkts"], key=lambda x: x["day_vol_usd"], reverse=True)
    for m in mkts_active[:3]:
        add_coin(m["coin"], "hip3_mkts")

    # Long-tail native HyperCore perps (non-BTC/ETH/SOL): pick mix of wide spread & extreme funding & mid vol
    core_non_major = [m for m in active_core if m["coin"] not in ("BTC", "ETH", "SOL", "HYPE", "XRP", "DOGE") and m["day_vol_usd"] >= 150_000]
    core_by_spread = sorted([m for m in core_non_major if m["impact_spread_bps"] is not None], key=lambda x: x["impact_spread_bps"], reverse=True)
    for m in core_by_spread[:6]:
        add_coin(m["coin"], "core_longtail_spread")
    core_by_fund = sorted([m for m in core_non_major if m["funding_ann_pct"] is not None], key=lambda x: abs(x["funding_ann_pct"]), reverse=True)
    for m in core_by_fund[:5]:
        add_coin(m["coin"], "core_longtail_funding")

    print(f"Selected {len(cohort)} markets for 8 consecutive live snapshots:")
    print(" ", [c for c, _ in cohort])

    # 4. Run 8 snapshots spaced ~10s apart
    N_SNAPS = 8
    INTERVAL_S = 10.0
    snap_path = os.path.join(RAW_DIR, "hl_hip3_snapshots.jsonl")
    snapshots = []

    def fetch_one_book(coin):
        try:
            b = hl_info({"type": "l2Book", "coin": coin})
            return coin, compute_book_metrics(b), None
        except Exception as e:
            return coin, None, str(e)

    def fetch_ctx_map():
        ctx_map = {}
        # core + active hip3 dexs
        def _get(dex):
            payload = {"type": "metaAndAssetCtxs"} if dex is None else {"type": "metaAndAssetCtxs", "dex": dex}
            m, cs = hl_info(payload)
            out = {}
            for u, c in zip(m.get("universe", []), cs):
                out[u["name"]] = {
                    "mark_px": safe_float(c.get("markPx")),
                    "oracle_px": safe_float(c.get("oraclePx")),
                    "mid_px": safe_float(c.get("midPx")),
                    "funding_1h": safe_float(c.get("funding")),
                    "day_vol_usd": safe_float(c.get("dayNtlVlm")),
                    "oi_base": safe_float(c.get("openInterest")),
                }
            return out

        with concurrent.futures.ThreadPoolExecutor(max_workers=6) as ex:
            futs = [ex.submit(_get, None)] + [ex.submit(_get, d) for d in dex_names_active]
            for fut in futs:
                try:
                    ctx_map.update(fut.result())
                except Exception as e:
                    print("  ctx err:", e)
        return ctx_map

    with open(snap_path, "w") as out_f:
        for s_idx in range(N_SNAPS):
            t0 = time.monotonic()
            ts_utc = datetime.datetime.now(datetime.timezone.utc).isoformat()
            # Fetch books, ctxs, and CEX refs concurrently
            books = {}
            book_errs = {}
            with concurrent.futures.ThreadPoolExecutor(max_workers=10) as ex:
                ctx_fut = ex.submit(fetch_ctx_map)
                cex_fut = ex.submit(fetch_cex_refs)
                book_futs = [ex.submit(fetch_one_book, c) for c, _ in cohort]
                for bf in book_futs:
                    coin, bm, err = bf.result()
                    if err:
                        book_errs[coin] = err
                    else:
                        books[coin] = bm
                ctx_map = ctx_fut.result()
                cex_refs = cex_fut.result()

            rows = {}
            for coin, bucket in cohort:
                bm = books.get(coin)
                ctx = ctx_map.get(coin, {})
                oracle = ctx.get("oracle_px")
                mark = ctx.get("mark_px")
                mid = bm["mid_px"] if bm else None
                ticker = coin.split(":", 1)[1] if ":" in coin else coin
                # Strip k-prefix for Binance/Gate lookup if needed (e.g. kPEPE -> 1000PEPE)
                cex_b = cex_refs["binance_perp"].get(ticker)
                cex_g = cex_refs["gate_perp"].get(ticker)
                cex_mid = cex_b["mid"] if cex_b else (cex_g["mid"] if cex_g else None)
                cex_src = "binance_perp" if cex_b else ("gate_perp" if cex_g else None)

                mark_vs_oracle = round((mark - oracle) / oracle * 1e4, 2) if (mark and oracle and oracle > 0) else None
                mid_vs_oracle = round((mid - oracle) / oracle * 1e4, 2) if (mid and oracle and oracle > 0) else None
                mid_vs_cex = round((mid - cex_mid) / cex_mid * 1e4, 2) if (mid and cex_mid and cex_mid > 0) else None

                rows[coin] = {
                    "bucket": bucket,
                    "book": bm,
                    "mark_px": mark,
                    "oracle_px": oracle,
                    "funding_1h": ctx.get("funding_1h"),
                    "day_vol_usd": ctx.get("day_vol_usd"),
                    "oi_usd": round(ctx["oi_base"] * mark, 2) if (ctx.get("oi_base") and mark) else None,
                    "mark_vs_oracle_bps": mark_vs_oracle,
                    "mid_vs_oracle_bps": mid_vs_oracle,
                    "cex_ref_src": cex_src,
                    "cex_ref_mid": cex_mid,
                    "mid_vs_cex_bps": mid_vs_cex,
                }

            snap_rec = {
                "snap_idx": s_idx,
                "timestamp_utc": ts_utc,
                "mono_s": round(time.monotonic(), 3),
                "n_books_ok": len(books),
                "n_books_err": len(book_errs),
                "book_errs": book_errs,
                "cex_errors": cex_refs["errors"],
                "markets": rows,
            }
            out_f.write(json.dumps(snap_rec) + "\n")
            out_f.flush()
            snapshots.append(snap_rec)
            elapsed = time.monotonic() - t0
            print(f"  Snap {s_idx+1}/{N_SNAPS} at {ts_utc} ok={len(books)}/{len(cohort)} elapsed={elapsed:.2f}s")
            if s_idx < N_SNAPS - 1:
                sleep_s = max(0.5, INTERVAL_S - elapsed)
                time.sleep(sleep_s)

    # 5. Fetch 24h fundingHistory for cohort (rate-limit friendly)
    print("Fetching 24h fundingHistory for cohort...")
    start_ms = int((time.time() - 24 * 3600) * 1000)
    funding_24h = {}

    def fetch_fund(coin):
        try:
            fh = hl_info({"type": "fundingHistory", "coin": coin, "startTime": start_ms})
            rates = [safe_float(x.get("fundingRate")) for x in fh if safe_float(x.get("fundingRate")) is not None]
            if not rates:
                return coin, {"n": 0}
            ann = [r * 24 * 365 * 100 for r in rates]
            pos = sum(1 for r in rates if r > 0)
            neg = sum(1 for r in rates if r < 0)
            return coin, {
                "n": len(rates),
                "mean_ann_pct": round(statistics.mean(ann), 2),
                "min_ann_pct": round(min(ann), 2),
                "max_ann_pct": round(max(ann), 2),
                "pct_positive": round(pos / len(rates) * 100, 1),
                "pct_negative": round(neg / len(rates) * 100, 1),
            }
        except Exception as e:
            return coin, {"error": str(e)}

    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as ex:
        for coin, res in ex.map(fetch_fund, [c for c, _ in cohort]):
            funding_24h[coin] = res

    # 6. Aggregate snapshot statistics
    summary_rows = []
    for coin, bucket in cohort:
        spreads, t1_min, t5_min, mvo, mido, midcex = [], [], [], [], [], []
        bid_pxs, ask_pxs, bbo_tuples = [], [], []
        vols, ois, fundings = [], [], []
        top1_orders = []
        for s in snapshots:
            r = s["markets"].get(coin, {})
            bm = r.get("book")
            if bm and bm["spread_bps"] is not None:
                spreads.append(bm["spread_bps"])
                t1_min.append(min(bm["top1_bid_usd"], bm["top1_ask_usd"]))
                t5_min.append(min(bm["top5_bid_usd"], bm["top5_ask_usd"]))
                bid_pxs.append(bm["bid_px"])
                ask_pxs.append(bm["ask_px"])
                bbo_tuples.append((bm["bid_px"], bm["bid_sz"], bm["ask_px"], bm["ask_sz"]))
                top1_orders.append(bm["top1_bid_n"] + bm["top1_ask_n"])
            if r.get("mark_vs_oracle_bps") is not None:
                mvo.append(r["mark_vs_oracle_bps"])
            if r.get("mid_vs_oracle_bps") is not None:
                mido.append(r["mid_vs_oracle_bps"])
            if r.get("mid_vs_cex_bps") is not None:
                midcex.append(r["mid_vs_cex_bps"])
            if r.get("day_vol_usd") is not None:
                vols.append(r["day_vol_usd"])
            if r.get("oi_usd") is not None:
                ois.append(r["oi_usd"])
            if r.get("funding_1h") is not None:
                fundings.append(r["funding_1h"] * 24 * 365 * 100)

        px_changes = sum(1 for i in range(1, len(bid_pxs)) if bid_pxs[i] != bid_pxs[i-1] or ask_pxs[i] != ask_pxs[i-1])
        bbo_changes = sum(1 for i in range(1, len(bbo_tuples)) if bbo_tuples[i] != bbo_tuples[i-1])
        denom = max(1, len(bbo_tuples) - 1)

        summary_rows.append({
            "coin": coin,
            "bucket": bucket,
            "n_snaps": len(spreads),
            "day_vol_usd": round(statistics.median(vols), 0) if vols else None,
            "oi_usd": round(statistics.median(ois), 0) if ois else None,
            "spread_p50_bps": round(statistics.median(spreads), 2) if spreads else None,
            "spread_max_bps": round(max(spreads), 2) if spreads else None,
            "top1_min_side_usd_p50": round(statistics.median(t1_min), 1) if t1_min else None,
            "top5_min_side_usd_p50": round(statistics.median(t5_min), 1) if t5_min else None,
            "top1_orders_p50": round(statistics.median(top1_orders), 1) if top1_orders else None,
            "px_change_rate_pct": round(px_changes / denom * 100, 1) if len(bid_pxs) > 1 else None,
            "bbo_change_rate_pct": round(bbo_changes / denom * 100, 1) if len(bbo_tuples) > 1 else None,
            "mark_vs_oracle_p50_bps": round(statistics.median(mvo), 2) if mvo else None,
            "mid_vs_oracle_p50_bps": round(statistics.median(mido), 2) if mido else None,
            "mid_vs_oracle_max_abs_bps": round(max(abs(x) for x in mido), 2) if mido else None,
            "mid_vs_cex_p50_bps": round(statistics.median(midcex), 2) if midcex else None,
            "mid_vs_cex_max_abs_bps": round(max(abs(x) for x in midcex), 2) if midcex else None,
            "live_funding_ann_pct": round(statistics.median(fundings), 2) if fundings else None,
            "funding_24h": funding_24h.get(coin),
        })

    # Cross-HIP-3 duplicate ticker comparison (e.g., NVDA, ANT/ANTH, etc.)
    cross_pairs = []
    # Find tickers present on multiple active HIP-3 DEXs
    by_norm = {}
    for m in active_hip3:
        t = m["ticker"].upper()
        # normalize known aliases like ANT <-> ANTH
        norm = "ANTHROPIC" if t in ("ANT", "ANTH", "ANTHROPIC") else ("OPENAI" if t in ("OAI", "OPENAI") else t)
        by_norm.setdefault(norm, []).append(m)
    for norm, ms in by_norm.items():
        dexs_set = {m["dex"] for m in ms}
        if len(dexs_set) >= 2:
            # compute snapshot basis if both in cohort, else catalog basis
            coins = [m["coin"] for m in ms]
            mids_cat = {m["coin"]: m["mid_px"] for m in ms}
            oracles_cat = {m["coin"]: m["oracle_px"] for m in ms}
            vols_cat = {m["coin"]: m["day_vol_usd"] for m in ms}
            funds_cat = {m["coin"]: m["funding_ann_pct"] for m in ms}
            # check snapshot series if >=2 coins in cohort
            in_cohort = [c for c in coins if c in seen]
            snap_basis = []
            if len(in_cohort) >= 2:
                c1, c2 = in_cohort[0], in_cohort[1]
                for s in snapshots:
                    b1 = s["markets"].get(c1, {}).get("book")
                    b2 = s["markets"].get(c2, {}).get("book")
                    if b1 and b2 and b1["mid_px"] and b2["mid_px"]:
                        # check scale compatibility (within 5x; e.g. valuation vs per-share!)
                        ratio = b1["mid_px"] / b2["mid_px"]
                        if 0.2 <= ratio <= 5.0:
                            snap_basis.append(round((b2["mid_px"] - b1["mid_px"]) / b1["mid_px"] * 1e4, 2))
            cross_pairs.append({
                "norm_asset": norm,
                "coins": coins,
                "mids_catalog": mids_cat,
                "oracles_catalog": oracles_cat,
                "vols_catalog": vols_cat,
                "funding_ann_pct_catalog": funds_cat,
                "snap_basis_bps_c2_vs_c1": snap_basis if snap_basis else None,
            })

    analysis = {
        "start_utc": t_start_utc,
        "end_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "n_snapshots": N_SNAPS,
        "interval_s": INTERVAL_S,
        "dex_summaries": dex_summaries,
        "cohort_summary": summary_rows,
        "cross_hip3_overlapping_tickers": sorted(cross_pairs, key=lambda x: sum(x["vols_catalog"].values()), reverse=True),
    }
    with open(os.path.join(RAW_DIR, "hl_hip3_analysis.json"), "w") as f:
        json.dump(analysis, f, indent=2)

    print("\n=== TOP COHORT SUMMARY ===")
    print(f"{'COIN':15s} {'BUCKET':20s} {'VOL($M)':>8s} {'SPR_P50':>8s} {'T1_USD':>9s} {'T5_USD':>10s} {'PX_CHG%':>8s} {'MID-ORC':>8s} {'MID-CEX':>8s} {'FUND24%':>8s}")
    for r in summary_rows:
        vol_m = f"{r['day_vol_usd']/1e6:.2f}" if r["day_vol_usd"] is not None else "n/a"
        spr = f"{r['spread_p50_bps']:.1f}" if r["spread_p50_bps"] is not None else "n/a"
        t1 = f"{r['top1_min_side_usd_p50']:.0f}" if r["top1_min_side_usd_p50"] is not None else "n/a"
        t5 = f"{r['top5_min_side_usd_p50']:.0f}" if r["top5_min_side_usd_p50"] is not None else "n/a"
        pxc = f"{r['px_change_rate_pct']:.0f}%" if r["px_change_rate_pct"] is not None else "n/a"
        mo = f"{r['mid_vs_oracle_p50_bps']:+.1f}" if r["mid_vs_oracle_p50_bps"] is not None else "n/a"
        mc = f"{r['mid_vs_cex_p50_bps']:+.1f}" if r["mid_vs_cex_p50_bps"] is not None else "n/a"
        f24 = f"{r['funding_24h'].get('mean_ann_pct'):+.1f}" if (r["funding_24h"] and r["funding_24h"].get("mean_ann_pct") is not None) else "n/a"
        print(f"{r['coin']:15s} {r['bucket']:20s} {vol_m:>8s} {spr:>8s} {t1:>9s} {t5:>10s} {pxc:>8s} {mo:>8s} {mc:>8s} {f24:>8s}")

    print("\nDone Track 1!")


if __name__ == "__main__":
    main()
