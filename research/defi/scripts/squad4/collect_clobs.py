#!/usr/bin/env python3
"""
Squad 4 Track 2: Sui DeepBook v3 & Emerging On-Chain CLOBs
(DeepBook v3, Lighter, Drift/Velocity, Kuru/Monad)
Read-only live measurement against Binance & Gate.io reference mids.
Saves compact JSON/JSONL under research/defi/raw/squad4/.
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


def sf(v):
    if v is None:
        return None
    try:
        x = float(v)
        return x if math.isfinite(x) else None
    except Exception:
        return None


def fetch_cex_refs():
    refs = {"binance_spot": {}, "binance_perp": {}, "gate_spot": {}, "gate_perp": {}, "errors": []}

    def _b_spot():
        d = http_json("https://api.binance.com/api/v3/ticker/bookTicker", timeout=10)
        out = {}
        for r in d:
            s = r.get("symbol", "")
            if s.endswith("USDT"):
                b, a = sf(r.get("bidPrice")), sf(r.get("askPrice"))
                if b and a and b > 0 and a > 0:
                    out[s[:-4]] = 0.5 * (b + a)
        return out

    def _b_perp():
        d = http_json("https://fapi.binance.com/fapi/v1/ticker/bookTicker", timeout=10)
        out = {}
        for r in d:
            s = r.get("symbol", "")
            if s.endswith("USDT"):
                b, a = sf(r.get("bidPrice")), sf(r.get("askPrice"))
                if b and a and b > 0 and a > 0:
                    out[s[:-4]] = 0.5 * (b + a)
        return out

    def _g_spot():
        d = http_json("https://api.gateio.ws/api/v4/spot/tickers", timeout=12)
        out = {}
        for r in d:
            p = r.get("currency_pair", "")
            if p.endswith("_USDT"):
                b, a = sf(r.get("highest_bid")), sf(r.get("lowest_ask"))
                if b and a and b > 0 and a > 0:
                    out[p[:-5]] = 0.5 * (b + a)
        return out

    def _g_perp():
        d = http_json("https://api.gateio.ws/api/v4/futures/usdt/tickers", timeout=12)
        out = {}
        for r in d:
            c = r.get("contract", "")
            if c.endswith("_USDT"):
                b, a = sf(r.get("highest_bid")), sf(r.get("lowest_ask"))
                if b and a and b > 0 and a > 0:
                    out[c[:-5]] = 0.5 * (b + a)
        return out

    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as ex:
        futs = {
            "binance_spot": ex.submit(_b_spot),
            "binance_perp": ex.submit(_b_perp),
            "gate_spot": ex.submit(_g_spot),
            "gate_perp": ex.submit(_g_perp),
        }
        for k, f in futs.items():
            try:
                refs[k] = f.result()
            except Exception as e:
                refs["errors"].append(f"{k}:{e}")
    return refs


def lookup_cex(refs, base_sym, prefer_perp=False):
    sym = base_sym.upper()
    alias_map = {
        "WETH": "ETH", "BWETH": "ETH", "BETH": "ETH",
        "CBBTC": "BTC", "XBTC": "BTC", "LZWBTC": "BTC", "HBTC": "BTC",
        "XAUT0": "XAUT", "1000PEPE": "1000PEPE", "1000BONK": "1000BONK",
    }
    sym = alias_map.get(sym, sym)
    order = (
        ["binance_perp", "gate_perp", "binance_spot", "gate_spot"]
        if prefer_perp
        else ["binance_spot", "gate_spot", "binance_perp", "gate_perp"]
    )
    for src in order:
        if sym in refs[src]:
            return refs[src][sym], src
    return None, None


def main():
    t_start_utc = datetime.datetime.now(datetime.timezone.utc).isoformat()
    print(f"[{t_start_utc}] Starting Track 2: On-Chain CLOBs recon (DeepBook v3, Lighter, Velocity/Drift, Kuru)...")

    # --- 1. Discover catalogs ---
    # DeepBook v3
    db_pools = http_json("https://deepbook-indexer.mainnet.mystenlabs.com/get_pools", timeout=12)
    db_summary = http_json("https://deepbook-indexer.mainnet.mystenlabs.com/summary", timeout=12)
    db_sum_map = {r["trading_pairs"]: r for r in db_summary}
    db_active = sorted(
        [r for r in db_summary if (sf(r.get("quote_volume")) or 0) > 0 or (sf(r.get("highest_bid")) and sf(r.get("lowest_ask")))],
        key=lambda x: sf(x.get("quote_volume")) or 0,
        reverse=True,
    )
    db_cohort = [r["trading_pairs"] for r in db_active if (sf(r.get("quote_volume")) or 0) >= 10][:15]
    print(f"DeepBook v3: {len(db_pools)} pools, {len(db_summary)} in summary, cohort={len(db_cohort)}: {db_cohort}")

    # Lighter
    lt_details = http_json("https://mainnet.zklighter.elliot.ai/api/v1/orderBookDetails", timeout=15).get("order_book_details", [])
    lt_funding_raw = http_json("https://mainnet.zklighter.elliot.ai/api/v1/funding-rates", timeout=12).get("funding_rates", [])
    lt_active = [m for m in lt_details if m.get("status") == "active"]
    lt_active.sort(key=lambda x: sf(x.get("daily_quote_token_volume")) or 0, reverse=True)
    # Build Lighter cohort: BTC/ETH/SOL control + diverse non-majors (top vol alts, mid vol $50k-$5M, RWA/equity/FX if present)
    lt_cohort = []
    lt_seen = set()

    def add_lt(m, tag):
        mid_id = m["market_id"]
        if mid_id not in lt_seen:
            lt_seen.add(mid_id)
            lt_cohort.append((m, tag))

    for sym in ["BTC", "ETH", "SOL"]:
        for m in lt_active:
            if m["symbol"] == sym:
                add_lt(m, "control_major")
                break
    # Top active non-majors
    for m in lt_active:
        if m["symbol"] not in ("BTC", "ETH", "SOL") and len(lt_cohort) < 11:
            add_lt(m, "lighter_top_nonmajor")
    # Mid/long-tail active markets ($50k - $5M vol)
    mid_tail = [m for m in lt_active if 50_000 <= (sf(m.get("daily_quote_token_volume")) or 0) <= 5_000_000 and m["symbol"] not in ("BTC", "ETH", "SOL")]
    for m in mid_tail[:10]:
        add_lt(m, "lighter_mid_tail")
    # Small active markets ($5k - $50k vol)
    small_tail = [m for m in lt_active if 5_000 <= (sf(m.get("daily_quote_token_volume")) or 0) < 50_000]
    for m in small_tail[:5]:
        add_lt(m, "lighter_small_tail")

    print(f"Lighter: {len(lt_active)} active / {len(lt_details)} total markets, cohort={len(lt_cohort)}: {[m['symbol'] for m,_ in lt_cohort]}")

    # Drift / Velocity (all 5 active markets)
    vel_cohort = ["SOL-PERP", "BTC-PERP", "ETH-PERP", "HYPE-PERP", "ZEC-PERP"]

    # Kuru (Monad) (all 10 markets)
    kuru_markets = http_json("https://api.mainnet.kuru.io/api/v1/markets", timeout=12).get("data", [])
    kuru_map = {m["symbol"]: m for m in kuru_markets}
    kuru_cohort = [m["symbol"] for m in kuru_markets]
    print(f"Kuru (Monad): {len(kuru_cohort)} markets: {kuru_cohort}")

    # Save catalog
    catalog = {
        "timestamp_utc": t_start_utc,
        "deepbook": {
            "n_pools": len(db_pools),
            "n_summary": len(db_summary),
            "pools": db_pools,
            "summary": db_summary,
        },
        "lighter": {
            "n_total": len(lt_details),
            "n_active": len(lt_active),
            "active_markets_compact": [
                {
                    "market_id": m["market_id"],
                    "symbol": m["symbol"],
                    "taker_fee": m.get("taker_fee"),
                    "maker_fee": m.get("maker_fee"),
                    "day_vol_usd": round(sf(m.get("daily_quote_token_volume")) or 0, 2),
                    "oi_usd": round(sf(m.get("open_interest_usd")) or 0, 2),
                    "mark_px": sf(m.get("mark_price")),
                    "index_px": sf(m.get("index_price")),
                    "daily_trades": m.get("daily_trades_count"),
                }
                for m in lt_active
            ],
            "funding_rates_count": len(lt_funding_raw),
        },
        "velocity_drift": {
            "endpoint": "https://dlob.velocity.exchange/l2",
            "active_markets": vel_cohort,
            "legacy_drift_trade_dns": "NXDOMAIN (measured)",
        },
        "kuru_monad": {
            "n_markets": len(kuru_markets),
            "markets_compact": [
                {
                    "symbol": m["symbol"],
                    "marketAddress": m["marketAddress"],
                    "base": m["baseToken"]["symbol"],
                    "quote": m["quoteToken"]["symbol"],
                    "pricePrecision": m["pricePrecision"],
                    "sizePrecision": m["sizePrecision"],
                    "takerFeePps": m.get("takerFeePps"),
                    "makerFeePps": m.get("makerFeePps"),
                    "volume24h_usd": round((sf(m.get("volume24h")) or 0) / 1e18, 2),
                    "tradeCount24h": m.get("tradeCount24h"),
                }
                for m in kuru_markets
            ],
        },
    }
    with open(os.path.join(RAW_DIR, "clobs_catalog.json"), "w") as f:
        json.dump(catalog, f, indent=2)

    # --- 2. Snapshot fetch helpers ---
    def fetch_deepbook_one(pair):
        try:
            ob = http_json(f"https://deepbook-indexer.mainnet.mystenlabs.com/orderbook/{pair}?level=2&depth=10", timeout=8)
            bids = ob.get("bids", [])
            asks = ob.get("asks", [])
            if not bids or not asks:
                return pair, {"empty": True, "n_bids": len(bids), "n_asks": len(asks)}, None
            b0_px, b0_sz = float(bids[0][0]), float(bids[0][1])
            a0_px, a0_sz = float(asks[0][0]), float(asks[0][1])
            mid = 0.5 * (b0_px + a0_px)
            spr = (a0_px - b0_px) / mid * 1e4 if mid > 0 else None
            # For quote != USDC (e.g. *_SUI), we convert USD later using SUI mid
            t1_b_q = b0_px * b0_sz
            t1_a_q = a0_px * a0_sz
            t5_b_q = sum(float(x[0]) * float(x[1]) for x in bids[:5])
            t5_a_q = sum(float(x[0]) * float(x[1]) for x in asks[:5])
            return pair, {
                "bid_px": b0_px, "ask_px": a0_px, "mid_px": mid,
                "spread_bps": round(spr, 2) if spr is not None else None,
                "top1_bid_quote": round(t1_b_q, 2), "top1_ask_quote": round(t1_a_q, 2),
                "top5_bid_quote": round(t5_b_q, 2), "top5_ask_quote": round(t5_a_q, 2),
                "ts_ms": ob.get("timestamp"),
            }, None
        except Exception as e:
            return pair, None, str(e)

    def fetch_lighter_one(m_info):
        mid_id = m_info["market_id"]
        sym = m_info["symbol"]
        try:
            ob = http_json(f"https://mainnet.zklighter.elliot.ai/api/v1/orderBookOrders?market_id={mid_id}&limit=25", timeout=8)
            bids = ob.get("bids", [])
            asks = ob.get("asks", [])
            if not bids or not asks:
                return sym, {"empty": True, "n_bids": len(bids), "n_asks": len(asks)}, None
            # Aggregate by price level and count distinct owner_account_index!
            bid_lvls = {}
            ask_lvls = {}
            owners = set()
            top_owners = set()
            for o in bids:
                px = float(o["price"])
                sz = float(o["remaining_base_amount"])
                bid_lvls[px] = bid_lvls.get(px, 0.0) + sz
                if "owner_account_index" in o:
                    owners.add(o["owner_account_index"])
            for o in asks:
                px = float(o["price"])
                sz = float(o["remaining_base_amount"])
                ask_lvls[px] = ask_lvls.get(px, 0.0) + sz
                if "owner_account_index" in o:
                    owners.add(o["owner_account_index"])
            sb = sorted(bid_lvls.items(), key=lambda x: x[0], reverse=True)
            sa = sorted(ask_lvls.items(), key=lambda x: x[0])
            b0_px, b0_sz = sb[0]
            a0_px, a0_sz = sa[0]
            for o in bids:
                if float(o["price"]) == b0_px and "owner_account_index" in o:
                    top_owners.add(o["owner_account_index"])
            for o in asks:
                if float(o["price"]) == a0_px and "owner_account_index" in o:
                    top_owners.add(o["owner_account_index"])
            mid = 0.5 * (b0_px + a0_px)
            spr = (a0_px - b0_px) / mid * 1e4 if mid > 0 else None
            t5_b = sum(p * s for p, s in sb[:5])
            t5_a = sum(p * s for p, s in sa[:5])
            return sym, {
                "market_id": mid_id,
                "bid_px": b0_px, "ask_px": a0_px, "mid_px": mid,
                "spread_bps": round(spr, 2) if spr is not None else None,
                "top1_bid_usd": round(b0_px * b0_sz, 2), "top1_ask_usd": round(a0_px * a0_sz, 2),
                "top5_bid_usd": round(t5_b, 2), "top5_ask_usd": round(t5_a, 2),
                "distinct_makers_top25": len(owners),
                "distinct_makers_bbo": len(top_owners),
                "n_bid_orders": len(bids), "n_ask_orders": len(asks),
            }, None
        except Exception as e:
            return sym, None, str(e)

    def fetch_velocity_one(mname):
        try:
            ob = http_json(f"https://dlob.velocity.exchange/l2?marketName={mname}&depth=10&includeOracle=true&includeVamm=true", timeout=8)
            bids = ob.get("bids", [])
            asks = ob.get("asks", [])
            oracle = sf(ob.get("oracle"))
            if oracle:
                oracle = oracle / 1e6
            if not bids or not asks:
                return mname, {"empty": True, "oracle": oracle}, None
            b0_px = float(bids[0]["price"]) / 1e6
            b0_sz = float(bids[0]["size"]) / 1e9
            a0_px = float(asks[0]["price"]) / 1e6
            a0_sz = float(asks[0]["size"]) / 1e9
            mid = 0.5 * (b0_px + a0_px)
            spr = (a0_px - b0_px) / mid * 1e4 if mid > 0 else None
            t5_b = sum((float(x["price"]) / 1e6) * (float(x["size"]) / 1e9) for x in bids[:5])
            t5_a = sum((float(x["price"]) / 1e6) * (float(x["size"]) / 1e9) for x in asks[:5])
            # Count vamm vs dlob/other sources across top 5 both sides
            vamm_usd = 0.0
            dlob_usd = 0.0
            for x in bids[:5] + asks[:5]:
                px = float(x["price"]) / 1e6
                srcs = x.get("sources", {})
                for k, v in srcs.items():
                    u = px * (float(v) / 1e9)
                    if k == "vamm":
                        vamm_usd += u
                    else:
                        dlob_usd += u
            tot_src = vamm_usd + dlob_usd
            return mname, {
                "bid_px": b0_px, "ask_px": a0_px, "mid_px": mid,
                "oracle_px": oracle,
                "spread_bps": round(spr, 2) if spr is not None else None,
                "mid_vs_oracle_bps": round((mid - oracle) / oracle * 1e4, 2) if (oracle and oracle > 0) else None,
                "top1_bid_usd": round(b0_px * b0_sz, 2), "top1_ask_usd": round(a0_px * a0_sz, 2),
                "top5_bid_usd": round(t5_b, 2), "top5_ask_usd": round(t5_a, 2),
                "vamm_share_pct": round(vamm_usd / tot_src * 100, 1) if tot_src > 0 else None,
                "dlob_usd_top5": round(dlob_usd, 2),
                "slot": ob.get("slot"),
            }, None
        except Exception as e:
            return mname, None, str(e)

    def fetch_kuru_one(sym):
        m = kuru_map[sym]
        p_prec = float(m["pricePrecision"])
        s_prec = float(m["sizePrecision"])
        try:
            res = http_json(f"https://gateway.mainnet.kuru.io/api/depth?symbol={sym}", timeout=8)
            d = res.get("data", {})
            bids = d.get("bids", [])
            asks = d.get("asks", [])
            if not bids or not asks:
                return sym, {"empty": True, "market_seq": d.get("market_seq")}, None
            b0_px = float(bids[0]["price"]) / p_prec
            b0_sz = float(bids[0]["total_base"]) / s_prec
            a0_px = float(asks[0]["price"]) / p_prec
            a0_sz = float(asks[0]["total_base"]) / s_prec
            mid = 0.5 * (b0_px + a0_px)
            spr = (a0_px - b0_px) / mid * 1e4 if mid > 0 else None
            t5_b = sum((float(x["price"]) / p_prec) * (float(x["total_base"]) / s_prec) for x in bids[:5])
            t5_a = sum((float(x["price"]) / p_prec) * (float(x["total_base"]) / s_prec) for x in asks[:5])
            return sym, {
                "bid_px": b0_px, "ask_px": a0_px, "mid_px": mid,
                "spread_bps": round(spr, 2) if spr is not None else None,
                "top1_bid_usd": round(b0_px * b0_sz, 2), "top1_ask_usd": round(a0_px * a0_sz, 2),
                "top5_bid_usd": round(t5_b, 2), "top5_ask_usd": round(t5_a, 2),
                "market_seq": d.get("market_seq"),
                "n_bids": len(bids), "n_asks": len(asks),
            }, None
        except Exception as e:
            return sym, None, str(e)

    # --- 3. Run 7 consecutive snapshots (~70s) ---
    N_SNAPS = 7
    INTERVAL_S = 10.0
    snap_path = os.path.join(RAW_DIR, "clobs_snapshots.jsonl")
    snapshots = []

    with open(snap_path, "w") as out_f:
        for s_idx in range(N_SNAPS):
            t0 = time.monotonic()
            ts_utc = datetime.datetime.now(datetime.timezone.utc).isoformat()
            db_res, lt_res, vel_res, kuru_res = {}, {}, {}, {}
            errs = []

            with concurrent.futures.ThreadPoolExecutor(max_workers=12) as ex:
                cex_fut = ex.submit(fetch_cex_refs)
                db_futs = [ex.submit(fetch_deepbook_one, p) for p in db_cohort]
                lt_futs = [ex.submit(fetch_lighter_one, m) for m, _ in lt_cohort]
                vel_futs = [ex.submit(fetch_velocity_one, m) for m in vel_cohort]
                kuru_futs = [ex.submit(fetch_kuru_one, s) for s in kuru_cohort]

                cex_refs = cex_fut.result()
                sui_usd = cex_refs["binance_spot"].get("SUI") or cex_refs["gate_spot"].get("SUI") or 0.59

                for f in db_futs:
                    k, v, e = f.result()
                    if e:
                        errs.append(f"db:{k}:{e}")
                    else:
                        if not v.get("empty"):
                            base, quote = k.split("_", 1)
                            q_mult = sui_usd if quote == "SUI" else 1.0
                            v["top1_min_usd"] = round(min(v["top1_bid_quote"], v["top1_ask_quote"]) * q_mult, 2)
                            v["top5_min_usd"] = round(min(v["top5_bid_quote"], v["top5_ask_quote"]) * q_mult, 2)
                            mid_usd = v["mid_px"] * q_mult
                            c_px, c_src = lookup_cex(cex_refs, base, prefer_perp=False)
                            if c_px and c_px > 0:
                                v["cex_ref_px"] = c_px
                                v["cex_ref_src"] = c_src
                                v["mid_vs_cex_bps"] = round((mid_usd - c_px) / c_px * 1e4, 2)
                        db_res[k] = v

                for f in lt_futs:
                    k, v, e = f.result()
                    if e:
                        errs.append(f"lt:{k}:{e}")
                    else:
                        if not v.get("empty"):
                            c_px, c_src = lookup_cex(cex_refs, k, prefer_perp=True)
                            if c_px and c_px > 0:
                                v["cex_ref_px"] = c_px
                                v["cex_ref_src"] = c_src
                                v["mid_vs_cex_bps"] = round((v["mid_px"] - c_px) / c_px * 1e4, 2)
                        lt_res[k] = v

                for f in vel_futs:
                    k, v, e = f.result()
                    if e:
                        errs.append(f"vel:{k}:{e}")
                    else:
                        if not v.get("empty"):
                            base = k.replace("-PERP", "")
                            c_px, c_src = lookup_cex(cex_refs, base, prefer_perp=True)
                            if c_px and c_px > 0:
                                v["cex_ref_px"] = c_px
                                v["cex_ref_src"] = c_src
                                v["mid_vs_cex_bps"] = round((v["mid_px"] - c_px) / c_px * 1e4, 2)
                        vel_res[k] = v

                for f in kuru_futs:
                    k, v, e = f.result()
                    if e:
                        errs.append(f"kuru:{k}:{e}")
                    else:
                        if not v.get("empty"):
                            base = kuru_map[k]["baseToken"]["symbol"]
                            c_px, c_src = lookup_cex(cex_refs, base, prefer_perp=False)
                            if c_px and c_px > 0:
                                v["cex_ref_px"] = c_px
                                v["cex_ref_src"] = c_src
                                v["mid_vs_cex_bps"] = round((v["mid_px"] - c_px) / c_px * 1e4, 2)
                        kuru_res[k] = v

            rec = {
                "snap_idx": s_idx,
                "timestamp_utc": ts_utc,
                "deepbook": db_res,
                "lighter": lt_res,
                "velocity": vel_res,
                "kuru": kuru_res,
                "errors": errs,
                "cex_errors": cex_refs["errors"],
            }
            out_f.write(json.dumps(rec) + "\n")
            out_f.flush()
            snapshots.append(rec)
            elapsed = time.monotonic() - t0
            print(f"  Snap {s_idx+1}/{N_SNAPS} at {ts_utc} db={len(db_res)} lt={len(lt_res)} vel={len(vel_res)} kuru={len(kuru_res)} errs={len(errs)} elapsed={elapsed:.2f}s")
            if s_idx < N_SNAPS - 1:
                time.sleep(max(0.5, INTERVAL_S - elapsed))

    # --- 4. Aggregate analysis ---
    def summarize_venue(venue_key, keys, vol_lookup, extra_fn=None):
        rows = []
        for k in keys:
            sprs, t1s, t5s, cex_b, bids, asks = [], [], [], [], [], []
            extras = []
            for s in snapshots:
                v = s[venue_key].get(k)
                if not v or v.get("empty"):
                    continue
                if v.get("spread_bps") is not None:
                    sprs.append(v["spread_bps"])
                    bids.append(v["bid_px"])
                    asks.append(v["ask_px"])
                if "top1_min_usd" in v:
                    t1s.append(v["top1_min_usd"])
                    t5s.append(v["top5_min_usd"])
                elif "top1_bid_usd" in v:
                    t1s.append(min(v["top1_bid_usd"], v["top1_ask_usd"]))
                    t5s.append(min(v["top5_bid_usd"], v["top5_ask_usd"]))
                if v.get("mid_vs_cex_bps") is not None:
                    cex_b.append(v["mid_vs_cex_bps"])
                if extra_fn:
                    extras.append(extra_fn(v))
            px_chg = sum(1 for i in range(1, len(bids)) if bids[i] != bids[i-1] or asks[i] != asks[i-1])
            row = {
                "market": k,
                "n_snaps": len(sprs),
                "day_vol_usd": vol_lookup(k),
                "spread_p50_bps": round(statistics.median(sprs), 2) if sprs else None,
                "spread_max_bps": round(max(sprs), 2) if sprs else None,
                "top1_min_usd_p50": round(statistics.median(t1s), 1) if t1s else None,
                "top5_min_usd_p50": round(statistics.median(t5s), 1) if t5s else None,
                "mid_vs_cex_p50_bps": round(statistics.median(cex_b), 2) if cex_b else None,
                "mid_vs_cex_p90_abs_bps": round(sorted(abs(x) for x in cex_b)[int(0.9 * (len(cex_b)-1))], 2) if cex_b else None,
                "mid_vs_cex_max_abs_bps": round(max(abs(x) for x in cex_b), 2) if cex_b else None,
                "px_chg_rate_pct": round(px_chg / max(1, len(bids) - 1) * 100, 1) if len(bids) > 1 else None,
            }
            if extra_fn and extras:
                for ek in extras[0].keys():
                    vals = [e[ek] for e in extras if e[ek] is not None]
                    if vals:
                        row[ek] = round(statistics.median(vals), 2)
            rows.append(row)
        return rows

    lt_vol_map = {m["symbol"]: round(sf(m.get("daily_quote_token_volume")) or 0, 0) for m, _ in lt_cohort}
    lt_tag_map = {m["symbol"]: tag for m, tag in lt_cohort}

    analysis = {
        "start_utc": t_start_utc,
        "end_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "n_snapshots": N_SNAPS,
        "interval_s": INTERVAL_S,
        "deepbook": summarize_venue("deepbook", db_cohort, lambda k: round(sf(db_sum_map.get(k, {}).get("quote_volume")) or 0, 0)),
        "lighter": summarize_venue(
            "lighter",
            [m["symbol"] for m, _ in lt_cohort],
            lambda k: lt_vol_map.get(k),
            extra_fn=lambda v: {"distinct_makers_top25": v.get("distinct_makers_top25"), "distinct_makers_bbo": v.get("distinct_makers_bbo")},
        ),
        "velocity": summarize_venue(
            "velocity",
            vel_cohort,
            lambda k: None,
            extra_fn=lambda v: {"vamm_share_pct": v.get("vamm_share_pct"), "mid_vs_oracle_bps": v.get("mid_vs_oracle_bps")},
        ),
        "kuru": summarize_venue(
            "kuru",
            kuru_cohort,
            lambda k: round((sf(kuru_map[k].get("volume24h")) or 0) / 1e18, 0),
        ),
    }
    for r in analysis["lighter"]:
        r["bucket"] = lt_tag_map.get(r["market"])

    with open(os.path.join(RAW_DIR, "clobs_analysis.json"), "w") as f:
        json.dump(analysis, f, indent=2)

    for vname in ["deepbook", "lighter", "velocity", "kuru"]:
        print(f"\n=== {vname.upper()} SUMMARY ===")
        for r in analysis[vname]:
            print(
                f"  {r['market']:14s} vol=${str(r['day_vol_usd']):>10s} spr={str(r['spread_p50_bps']):>7s}bps "
                f"t1=${str(r['top1_min_usd_p50']):>8s} t5=${str(r['top5_min_usd_p50']):>9s} "
                f"vsCEX={str(r['mid_vs_cex_p50_bps']):>7s} (max|{str(r['mid_vs_cex_max_abs_bps'])}|) chg={r['px_chg_rate_pct']}%"
                + (f" mkrs={r.get('distinct_makers_top25')}/{r.get('distinct_makers_bbo')}" if "distinct_makers_top25" in r else "")
                + (f" vamm={r.get('vamm_share_pct')}%" if "vamm_share_pct" in r else "")
            )

    print("\nDone Track 2!")


if __name__ == "__main__":
    main()
