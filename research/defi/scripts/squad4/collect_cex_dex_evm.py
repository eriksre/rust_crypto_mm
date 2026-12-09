#!/usr/bin/env python3
"""
Squad 4 Track 3B: Direct On-Chain EVM RPC CEX <-> AMM DEX Dislocation & Exact V3 Impact Recon
Covers Base, Arbitrum, Sonic, and HyperEVM pools discovered via GeckoTerminal (zero search-spam)
+ direct on-chain slot0() / globalState() / liquidity() / fee() / getReserves() reads
+ live Binance & Gate.io L2 orderbook depth across 8 consecutive snapshots (~90s).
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

EVM_RPCS = {
    "base": "https://mainnet.base.org",
    "arbitrum": "https://arb1.arbitrum.io/rpc",
    "sonic": "https://rpc.soniclabs.com",
    "hyperevm": "https://rpc.hyperliquid.xyz/evm",
}

STABLE_SYMS = {"USDC", "USDT", "USDBC", "USDC.E", "USD₮0", "USD0", "DAI", "USDS", "USDE", "USDG", "FTUSD", "USSD", "USDAI"}
WRAP_MAP = {
    "WETH": "ETH", "UETH": "ETH", "FWUETH": "ETH",
    "WBTC": "BTC", "CBBTC": "BTC", "UBTC": "BTC",
    "WS": "S", "WHYPE": "HYPE", "FWWHYPE": "HYPE",
    "NVDAC": "NVDA", "SNDKC": "SNDK", "TSLAC": "TSLA", "AAPLC": "AAPL", "METAC": "META", "AMZNC": "AMZN", "GOOGLC": "GOOGL", "COINC": "COIN",
}
SKIP_BASES = {"USDC", "USDT", "USDBC", "USDC.E", "USD₮0", "DAI", "USDS", "USDE", "USDG", "FTUSD", "USSD", "USDAI", "ETH", "WETH", "BTC", "WBTC", "CBBTC", "UBTC"}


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
                time.sleep(1.2 * (attempt + 1))
                continue
            raise RuntimeError(last_err)
        except Exception as e:
            last_err = f"{type(e).__name__}: {e}"
            if attempt < retries:
                time.sleep(0.5 * (attempt + 1))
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


def evm_call(rpc_url, to_addr, data_hex, timeout=6):
    res = http_json(
        rpc_url,
        payload={"jsonrpc": "2.0", "id": 1, "method": "eth_call", "params": [{"to": to_addr, "data": data_hex}, "latest"]},
        timeout=timeout,
        retries=1,
    )
    if "error" in res or not res.get("result") or res["result"] == "0x":
        return None
    return res["result"]


def evm_gas_price_gwei(rpc_url):
    try:
        res = http_json(rpc_url, payload={"jsonrpc": "2.0", "id": 1, "method": "eth_gasPrice", "params": []}, timeout=6, retries=1)
        return int(res["result"], 16) / 1e9
    except Exception:
        return None


def probe_pool_onchain(chain, pool_addr, base_addr):
    rpc = EVM_RPCS[chain]
    try:
        t0_raw = evm_call(rpc, pool_addr, "0x0dfe1681")
        t1_raw = evm_call(rpc, pool_addr, "0xd21220a7")
        if not t0_raw or not t1_raw or len(t0_raw) < 66 or len(t1_raw) < 66:
            return None
        t0 = "0x" + t0_raw[-40:].lower()
        t1 = "0x" + t1_raw[-40:].lower()
        d0_raw = evm_call(rpc, t0, "0x313ce567")
        d1_raw = evm_call(rpc, t1, "0x313ce567")
        if not d0_raw or not d1_raw:
            return None
        d0, d1 = int(d0_raw, 16), int(d1_raw, 16)
        base_is_t0 = (t0 == base_addr.lower())
        if not base_is_t0 and t1 != base_addr.lower():
            return None

        fee_bps = None
        fee_raw = evm_call(rpc, pool_addr, "0xddca3f43")  # fee()
        if fee_raw and len(fee_raw) >= 66:
            fp = int(fee_raw, 16)
            if 0 < fp <= 100_000:
                fee_bps = round(fp / 100.0, 2)

        # UniV3 / Aerodrome Slipstream slot0()
        s0 = evm_call(rpc, pool_addr, "0x3850c7bd")
        if s0 and len(s0) >= 66 and int(s0[2:66], 16) > 0:
            liq_raw = evm_call(rpc, pool_addr, "0x1a686502")  # liquidity()
            has_liq = bool(liq_raw and len(liq_raw) >= 66 and int(liq_raw[2:66], 16) > 0)
            return {
                "kind": "v3_slot0", "t0": t0, "t1": t1, "d0": d0, "d1": d1,
                "base_is_t0": base_is_t0, "fee_bps_onchain": fee_bps, "has_liquidity": has_liq,
            }

        # Algebra globalState()
        gs = evm_call(rpc, pool_addr, "0xe76c01e4")
        if gs and len(gs) >= 194 and int(gs[2:66], 16) > 0:
            af = int(gs[130:194], 16)
            liq_raw = evm_call(rpc, pool_addr, "0x1a686502")
            has_liq = bool(liq_raw and len(liq_raw) >= 66 and int(liq_raw[2:66], 16) > 0)
            return {
                "kind": "algebra_globalState", "t0": t0, "t1": t1, "d0": d0, "d1": d1,
                "base_is_t0": base_is_t0,
                "fee_bps_onchain": round(af / 100.0, 2) if 0 < af <= 100_000 else fee_bps,
                "has_liquidity": has_liq,
            }

        # V2 getReserves()
        gr = evm_call(rpc, pool_addr, "0x0902f1ac")
        if gr and len(gr) >= 130 and int(gr[2:66], 16) > 0 and int(gr[66:130], 16) > 0:
            return {
                "kind": "v2_reserves", "t0": t0, "t1": t1, "d0": d0, "d1": d1,
                "base_is_t0": base_is_t0, "fee_bps_onchain": fee_bps or 30.0, "has_liquidity": True,
            }
        return None
    except Exception:
        return None


def read_pool_state(chain, pool_addr, meta, quote_usd_px):
    """Return (price_usd, virtual_side_usd) directly from EVM RPC."""
    rpc = EVM_RPCS[chain]
    if not meta or not quote_usd_px:
        return None, None
    try:
        kind = meta["kind"]
        if kind in ("v3_slot0", "algebra_globalState"):
            sel = "0x3850c7bd" if kind == "v3_slot0" else "0xe76c01e4"
            raw = evm_call(rpc, pool_addr, sel, timeout=5)
            if not raw or len(raw) < 66:
                return None, None
            sqrt_p_x96 = int(raw[2:66], 16)
            if sqrt_p_x96 <= 0:
                return None, None
            sqrt_p = sqrt_p_x96 / (2 ** 96)
            p1_per_0 = (sqrt_p ** 2) * (10 ** (meta["d0"] - meta["d1"]))
            px_in_quote = p1_per_0 if meta["base_is_t0"] else (1.0 / p1_per_0)
            px_usd = px_in_quote * quote_usd_px

            v_usd = None
            if meta.get("has_liquidity"):
                lraw = evm_call(rpc, pool_addr, "0x1a686502", timeout=5)
                if lraw and len(lraw) >= 66:
                    L = int(lraw[2:66], 16)
                    if L > 0:
                        # Virtual quote reserve = L * sqrt_p / 10^d1 (if quote is t1) else L / sqrt_p / 10^d0 (if quote is t0)
                        if meta["base_is_t0"]:
                            v_quote = (L * sqrt_p) / (10 ** meta["d1"])
                        else:
                            v_quote = (L / sqrt_p) / (10 ** meta["d0"])
                        v_usd = v_quote * quote_usd_px
            return px_usd, v_usd
        elif kind == "v2_reserves":
            raw = evm_call(rpc, pool_addr, "0x0902f1ac", timeout=5)
            if not raw or len(raw) < 130:
                return None, None
            r0 = int(raw[2:66], 16) / (10 ** meta["d0"])
            r1 = int(raw[66:130], 16) / (10 ** meta["d1"])
            if r0 <= 0 or r1 <= 0:
                return None, None
            p1_per_0 = r1 / r0
            px_in_quote = p1_per_0 if meta["base_is_t0"] else (1.0 / p1_per_0)
            px_usd = px_in_quote * quote_usd_px
            v_quote = r1 if meta["base_is_t0"] else r0
            return px_usd, v_quote * quote_usd_px
    except Exception:
        return None, None
    return None, None


def fetch_cex_universe():
    out = {"binance_spot": {}, "binance_perp": {}, "gate_spot": {}, "gate_perp": {}, "errors": []}

    def _bs():
        d = http_json("https://api.binance.com/api/v3/ticker/bookTicker", timeout=10)
        return {r["symbol"][:-4]: 0.5 * (float(r["bidPrice"]) + float(r["askPrice"])) for r in d if r["symbol"].endswith("USDT") and float(r["bidPrice"]) > 0 and float(r["askPrice"]) > 0}

    def _bp():
        d = http_json("https://fapi.binance.com/fapi/v1/ticker/bookTicker", timeout=10)
        return {r["symbol"][:-4]: 0.5 * (float(r["bidPrice"]) + float(r["askPrice"])) for r in d if r["symbol"].endswith("USDT") and float(r["bidPrice"]) > 0 and float(r["askPrice"]) > 0}

    def _gs():
        d = http_json("https://api.gateio.ws/api/v4/spot/tickers", timeout=12)
        m = {}
        for r in d:
            p = r.get("currency_pair", "")
            if p.endswith("_USDT"):
                b, a = sf(r.get("highest_bid")), sf(r.get("lowest_ask"))
                if b and a and b > 0 and a > 0:
                    m[p[:-5]] = 0.5 * (b + a)
        return m

    def _gp():
        d = http_json("https://api.gateio.ws/api/v4/futures/usdt/tickers", timeout=12)
        m = {}
        for r in d:
            c = r.get("contract", "")
            if c.endswith("_USDT"):
                b, a = sf(r.get("highest_bid")), sf(r.get("lowest_ask"))
                if b and a and b > 0 and a > 0:
                    m[c[:-5]] = 0.5 * (b + a)
        return m

    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as ex:
        futs = {"binance_spot": ex.submit(_bs), "binance_perp": ex.submit(_bp), "gate_spot": ex.submit(_gs), "gate_perp": ex.submit(_gp)}
        for k, f in futs.items():
            try:
                out[k] = f.result()
            except Exception as e:
                out["errors"].append(f"{k}:{e}")
    return out


def fetch_cex_ob_impact(cex_sym, cex_venue):
    """Fetch live L2 book from Binance spot/perp or Gate spot/perp and compute exact $1k/$5k/$10k walk impact."""
    try:
        if cex_venue == "binance_spot":
            ob = http_json(f"https://api.binance.com/api/v3/depth?symbol={cex_sym}USDT&limit=20", timeout=6)
            bids = [(float(p), float(s)) for p, s in ob["bids"]]
            asks = [(float(p), float(s)) for p, s in ob["asks"]]
        elif cex_venue == "binance_perp":
            ob = http_json(f"https://fapi.binance.com/fapi/v1/depth?symbol={cex_sym}USDT&limit=20", timeout=6)
            bids = [(float(p), float(s)) for p, s in ob["bids"]]
            asks = [(float(p), float(s)) for p, s in ob["asks"]]
        elif cex_venue == "gate_spot":
            ob = http_json(f"https://api.gateio.ws/api/v4/spot/order_book?currency_pair={cex_sym}_USDT&limit=20", timeout=6)
            bids = [(float(p), float(s)) for p, s in ob["bids"]]
            asks = [(float(p), float(s)) for p, s in ob["asks"]]
        else:
            return None
        if not bids or not asks:
            return None
        b0, a0 = bids[0][0], asks[0][0]
        mid = 0.5 * (b0 + a0)
        spr = (a0 - b0) / mid * 1e4

        def walk(lvls, side, usd):
            rem, tb, tu = usd, 0.0, 0.0
            for px, sz in lvls:
                lu = px * sz
                take = min(rem, lu)
                tu += take
                tb += take / px
                rem -= take
                if rem <= 1e-6:
                    break
            if rem > usd * 0.05 or tb <= 0:
                return None
            vwap = tu / tb
            return round(((vwap - mid) / mid if side == "buy" else (mid - vwap) / mid) * 1e4, 2)

        return {
            "mid": mid, "spread_bps": round(spr, 2),
            "imp_1k": round(0.5 * ((walk(asks, "buy", 1000) or 999) + (walk(bids, "sell", 1000) or 999)), 2),
            "imp_5k": round(0.5 * ((walk(asks, "buy", 5000) or 999) + (walk(bids, "sell", 5000) or 999)), 2),
            "imp_10k": round(0.5 * ((walk(asks, "buy", 10000) or 999) + (walk(bids, "sell", 10000) or 999)), 2),
        }
    except Exception:
        return None


def main():
    t_start_utc = datetime.datetime.now(datetime.timezone.utc).isoformat()
    print(f"[{t_start_utc}] Starting Track 3B: Direct EVM RPC CEX <-> DEX Recon (Base, Arbitrum, Sonic, HyperEVM)...")

    cex_init = fetch_cex_universe()

    # 1. Discover real liquid pools via GeckoTerminal (polite 2.0s spacing)
    raw_pools = []
    scan_plan = [("base", 1), ("base", 2), ("base", 3), ("arbitrum", 2), ("arbitrum", 3), ("sonic", 1), ("hyperevm", 1), ("hyperevm", 2)]
    for net, page in scan_plan:
        try:
            d = http_json(f"https://api.geckoterminal.com/api/v2/networks/{net}/pools?sort=h24_volume_usd_desc&page={page}&include=base_token,quote_token,dex", timeout=12)
            inc = {}
            for obj in d.get("included") or []:
                inc[(obj["type"], obj["id"])] = obj["attributes"]
            for p in d.get("data") or []:
                a = p["attributes"]
                rel = p.get("relationships") or {}
                bt_id = rel.get("base_token", {}).get("data", {}).get("id")
                qt_id = rel.get("quote_token", {}).get("data", {}).get("id")
                dx_id = rel.get("dex", {}).get("data", {}).get("id")
                bt = inc.get(("token", bt_id), {})
                qt = inc.get(("token", qt_id), {})
                bsym = (bt.get("symbol") or "").upper()
                qsym = (qt.get("symbol") or "").upper()
                vol = sf((a.get("volume_usd") or {}).get("h24")) or 0.0
                liq = sf(a.get("reserve_in_usd")) or 0.0
                px = sf(a.get("base_token_price_usd"))
                fdv = sf(a.get("fdv_usd"))
                mcap = sf(a.get("market_cap_usd"))
                # Sometimes quote is the target token (e.g. USDC / WHYPE or USDC.e / wS!)
                if bsym in STABLE_SYMS and qsym not in STABLE_SYMS:
                    bsym, qsym = qsym, bsym
                    bt, qt = qt, bt
                    px = sf(a.get("quote_token_price_usd"))
                raw_pools.append({
                    "chain": net,
                    "pool_name": a.get("name"),
                    "pair_address": a.get("address"),
                    "dex_id": dx_id or "unknown",
                    "base_symbol": bsym,
                    "base_address": bt.get("address"),
                    "quote_symbol": qsym,
                    "quote_address": qt.get("address"),
                    "vol24_usd": vol,
                    "liq_usd": liq,
                    "gt_px_usd": px,
                    "mcap_usd": mcap or fdv,
                })
        except Exception as e:
            print(f"  GT {net} p{page} ERR: {e}")
        time.sleep(2.1)

    print(f"Scanned {len(raw_pools)} GeckoTerminal EVM pools across Base/Arb/Sonic/HyperEVM.")

    # Filter & match against CEX
    candidates = []
    seen_key = set()
    for p in sorted(raw_pools, key=lambda x: x["vol24_usd"], reverse=True):
        bsym = p["base_symbol"]
        qsym = p["quote_symbol"]
        if not bsym or bsym in SKIP_BASES or not p["base_address"]:
            continue
        if qsym not in STABLE_SYMS and qsym not in ("WETH", "ETH", "WS", "WHYPE"):
            continue
        if p["liq_usd"] < 50_000 or p["vol24_usd"] < 20_000 or not p["gt_px_usd"]:
            continue
        cex_sym = WRAP_MAP.get(bsym, bsym)
        # Find best CEX match
        cex_px, cex_venue = None, None
        for vname in ["binance_spot", "binance_perp", "gate_spot", "gate_perp"]:
            if cex_sym in cex_init[vname]:
                cex_px = cex_init[vname][cex_sym]
                cex_venue = vname
                break
        if not cex_px or abs(p["gt_px_usd"] - cex_px) / cex_px > 0.12:
            continue
        key = (bsym, p["chain"])
        if key in seen_key:
            continue
        seen_key.add(key)
        p["cex_sym"] = cex_sym
        p["cex_venue"] = cex_venue
        p["init_cex_px"] = cex_px
        candidates.append(p)

    # Probe direct EVM RPC on all candidates
    verified = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
        futs = {ex.submit(probe_pool_onchain, c["chain"], c["pair_address"], c["base_address"]): c for c in candidates}
        for fut, c in futs.items():
            oc = fut.result()
            if oc:
                c["onchain_meta"] = oc
                # Parse fee from pool_name if onchain fee() unavailable
                fee_bp = oc.get("fee_bps_onchain")
                fee_src = "onchain_fee()"
                if fee_bp is None:
                    # Try parsing e.g. "0.05%" from pool_name
                    import re
                    m = re.search(r"(\d+(?:\.\d+)?)%", c.get("pool_name") or "")
                    if m:
                        fee_bp = round(float(m.group(1)) * 100.0, 2)
                        fee_src = "pool_name_pct"
                    else:
                        fee_bp = 30.0
                        fee_src = "assumption_30bp"
                c["dex_fee_bps"] = fee_bp
                c["dex_fee_src"] = fee_src
                verified.append(c)

    # Select up to 16 diverse verified EVM pools
    selected = sorted(verified, key=lambda x: x["vol24_usd"], reverse=True)[:16]
    print(f"Verified {len(verified)} direct-RPC EVM pools; selected {len(selected)}:")
    for c in selected:
        print(
            f"  {c['base_symbol']:8s}->{c['cex_sym']:6s} ({c['cex_venue']:12s}) {c['chain']:9s} {c['dex_id']:18s} "
            f"liq=${c['liq_usd']/1e3:7.0f}k vol=${c['vol24_usd']/1e3:7.0f}k fee={c['dex_fee_bps']:5.2f}bp({c['dex_fee_src']}) rpc={c['onchain_meta']['kind']}"
        )

    gas_gwei = {ch: evm_gas_price_gwei(rpc) for ch, rpc in EVM_RPCS.items()}
    with open(os.path.join(RAW_DIR, "cex_dex_evm_pairs.json"), "w") as f:
        json.dump({"timestamp_utc": t_start_utc, "gas_gwei": gas_gwei, "pairs": selected}, f, indent=2)

    # 2. Run 8 consecutive live snapshots (~90s)
    N_SNAPS = 8
    INTERVAL_S = 12.0
    snap_path = os.path.join(RAW_DIR, "cex_dex_evm_snapshots.jsonl")
    snapshots = []

    def get_q_usd(qsym, crefs):
        if qsym in STABLE_SYMS:
            return 1.0
        lk = WRAP_MAP.get(qsym, qsym)
        return crefs["binance_spot"].get(lk) or crefs["gate_spot"].get(lk)

    with open(snap_path, "w") as out_f:
        for s_idx in range(N_SNAPS):
            t0 = time.monotonic()
            ts_utc = datetime.datetime.now(datetime.timezone.utc).isoformat()
            with concurrent.futures.ThreadPoolExecutor(max_workers=12) as ex:
                cex_fut = ex.submit(fetch_cex_universe)
                ob_futs = {ex.submit(fetch_cex_ob_impact, c["cex_sym"], c["cex_venue"]): (c["base_symbol"], c["chain"]) for c in selected}
                crefs = cex_fut.result()
                obs = {k: f.result() for f, k in ob_futs.items()}

                rpc_futs = {}
                for c in selected:
                    q_usd = get_q_usd(c["quote_symbol"], crefs)
                    rpc_futs[ex.submit(read_pool_state, c["chain"], c["pair_address"], c["onchain_meta"], q_usd)] = (c["base_symbol"], c["chain"])
                rpc_res = {k: f.result() for f, k in rpc_futs.items()}

            rows = {}
            for c in selected:
                k = (c["base_symbol"], c["chain"])
                ks = f"{c['base_symbol']}@{c['chain']}"
                ob = obs.get(k)
                cex_mid = ob["mid"] if ob else crefs[c["cex_venue"]].get(c["cex_sym"])
                oc_px, v_usd = rpc_res.get(k, (None, None))
                basis_bps = round((oc_px - cex_mid) / cex_mid * 1e4, 2) if (oc_px and cex_mid and cex_mid > 0) else None
                rows[ks] = {
                    "cex_mid": cex_mid,
                    "cex_ob": ob,
                    "oc_px": oc_px,
                    "active_virtual_usd": round(v_usd, 1) if v_usd else None,
                    "basis_oc_bps": basis_bps,
                }

            rec = {"snap_idx": s_idx, "timestamp_utc": ts_utc, "mono_s": round(time.monotonic(), 3), "rows": rows}
            out_f.write(json.dumps(rec) + "\n")
            out_f.flush()
            snapshots.append(rec)
            elapsed = time.monotonic() - t0
            ok_rpc = sum(1 for r in rows.values() if r["oc_px"] is not None)
            print(f"  Snap {s_idx+1}/{N_SNAPS} at {ts_utc} oc_rpc={ok_rpc}/{len(selected)} elapsed={elapsed:.2f}s")
            if s_idx < N_SNAPS - 1:
                time.sleep(max(0.5, INTERVAL_S - elapsed))

    # 3. Analyze with EXACT V3 active-liquidity impact + CEX L2 book impact + lag/persistence
    eth_px = cex_init["binance_spot"].get("ETH", 1450.0)
    s_px = cex_init["binance_spot"].get("S", 0.15)
    hype_px = cex_init["gate_spot"].get("HYPE", 61.5)
    gas_usd_map = {
        "base": round((gas_gwei.get("base") or 0.01) * 1e-9 * 180_000 * eth_px, 4),
        "arbitrum": round((gas_gwei.get("arbitrum") or 0.02) * 1e-9 * 250_000 * eth_px, 4),
        "sonic": round((gas_gwei.get("sonic") or 55.0) * 1e-9 * 200_000 * s_px, 4),
        "hyperevm": round((gas_gwei.get("hyperevm") or 0.1) * 1e-9 * 200_000 * hype_px, 4),
    }

    def pct(vals, q):
        if not vals:
            return None
        sv = sorted(vals)
        return round(sv[min(len(sv) - 1, max(0, int(round(q * (len(sv) - 1)))))], 2)

    CEX_MAKER_BPS = 2.0
    CEX_TAKER_BPS = 5.0  # Binance perp/VIP1 taker ~4-5bp; Gate spot taker ~10bp [ASSUMPTION]

    stats = []
    impulses = []
    for c in selected:
        ks = f"{c['base_symbol']}@{c['chain']}"
        bs, vusds, c1s, c5s, c10s, csprs = [], [], [], [], [], []
        cex_s, dex_s, t_s = [], [], []
        for s in snapshots:
            r = s["rows"][ks]
            if r["basis_oc_bps"] is not None:
                bs.append(r["basis_oc_bps"])
            if r["active_virtual_usd"] is not None:
                vusds.append(r["active_virtual_usd"])
            ob = r.get("cex_ob")
            if ob:
                csprs.append(ob["spread_bps"])
                if ob["imp_1k"] < 500: c1s.append(ob["imp_1k"])
                if ob["imp_5k"] < 500: c5s.append(ob["imp_5k"])
                if ob["imp_10k"] < 500: c10s.append(ob["imp_10k"])
            cex_s.append(r["cex_mid"])
            dex_s.append(r["oc_px"])
            t_s.append(s["mono_s"])

        abs_b = [abs(x) for x in bs]
        v_usd_p50 = round(statistics.median(vusds), 0) if vusds else None
        # Exact local V3 slippage = clip / v_usd * 1e4 (falls back to 2*clip/liq if v_usd missing)
        def dex_imp(clip):
            if v_usd_p50 and v_usd_p50 > 0:
                return round(clip / v_usd_p50 * 1e4, 2)
            return round(2.0 * clip / max(1.0, c["liq_usd"]) * 1e4, 2)

        d1, d5, d10 = dex_imp(1000), dex_imp(5000), dex_imp(10000)
        c1 = round(statistics.median(c1s), 2) if c1s else None
        c5 = round(statistics.median(c5s), 2) if c5s else None
        c10 = round(statistics.median(c10s), 2) if c10s else None
        g_usd = gas_usd_map[c["chain"]]
        g1, g5, g10 = round(g_usd / 1000 * 1e4, 2), round(g_usd / 5000 * 1e4, 2), round(g_usd / 10000 * 1e4, 2)
        p90 = pct(abs_b, 0.90)
        p50 = pct(abs_b, 0.50)

        hurdle = c["dex_fee_bps"] + CEX_MAKER_BPS
        above = [i for i, b in enumerate(bs) if abs(b) > hurdle]
        pers12 = None
        if above:
            val = [i for i in above if i + 1 < len(bs)]
            if val:
                pers12 = round(sum(1 for i in val if abs(bs[i+1]) > hurdle and bs[i]*bs[i+1] > 0) / len(val) * 100, 1)

        # Impulse catch-up lag
        for i in range(1, len(cex_s)):
            if cex_s[i] and cex_s[i-1] and dex_s[i-1]:
                cret = (cex_s[i] - cex_s[i-1]) / cex_s[i-1] * 1e4
                if abs(cret) >= 10.0:
                    d0 = (dex_s[i] - dex_s[i-1]) / dex_s[i-1] * 1e4 if dex_s[i] else None
                    catch_s = None
                    if d0 is not None and d0 * cret > 0 and abs(d0) >= 0.5 * abs(cret):
                        catch_s = 0.0
                    else:
                        for j in range(i + 1, len(dex_s)):
                            if dex_s[j]:
                                dr = (dex_s[j] - dex_s[i-1]) / dex_s[i-1] * 1e4
                                if dr * cret > 0 and abs(dr) >= 0.5 * abs(cret):
                                    catch_s = round(t_s[j] - t_s[i], 1)
                                    break
                    impulses.append({
                        "pair": ks, "dex_fee_bps": c["dex_fee_bps"], "snap_idx": i,
                        "cex_move_bps": round(cret, 2), "dex_same_snap_bps": round(d0, 2) if d0 is not None else None,
                        "catchup_s": catch_s, "rem_s": round(t_s[-1] - t_s[i], 1),
                    })

        def net(bval, di, ci, gb, cf):
            if bval is None or ci is None:
                return None
            return round(bval - c["dex_fee_bps"] - di - ci - cf - gb, 2)

        stats.append({
            "pair": ks,
            "base_symbol": c["base_symbol"],
            "cex_sym": c["cex_sym"],
            "cex_venue": c["cex_venue"],
            "chain": c["chain"],
            "dex_id": c["dex_id"],
            "pair_address": c["pair_address"],
            "rpc_kind": c["onchain_meta"]["kind"],
            "mcap_usd": round(c["mcap_usd"], 0) if c.get("mcap_usd") else None,
            "dex_liq_usd": round(c["liq_usd"], 0),
            "active_virtual_usd_p50": v_usd_p50,
            "dex_vol24_usd": round(c["vol24_usd"], 0),
            "dex_fee_bps": c["dex_fee_bps"],
            "dex_fee_src": c["dex_fee_src"],
            "n_snaps": len(bs),
            "basis_p50_abs_bps": p50,
            "basis_p90_abs_bps": p90,
            "basis_max_abs_bps": pct(abs_b, 1.0),
            "basis_signed_p50_bps": pct(bs, 0.50),
            "n_above_hurdle": len(above),
            "persist_12s_pct": pers12,
            "cex_spread_p50_bps": round(statistics.median(csprs), 2) if csprs else None,
            "dex_imp_1k_bps": d1, "dex_imp_5k_bps": d5, "dex_imp_10k_bps": d10,
            "cex_imp_1k_bps": c1, "cex_imp_5k_bps": c5, "cex_imp_10k_bps": c10,
            "gas_usd": g_usd,
            "net_p50_1k_maker_bps": net(p50, d1, c1, g1, CEX_MAKER_BPS),
            "net_p90_1k_maker_bps": net(p90, d1, c1, g1, CEX_MAKER_BPS),
            "net_p90_1k_taker_bps": net(p90, d1, c1, g1, CEX_TAKER_BPS),
            "net_p90_5k_maker_bps": net(p90, d5, c5, g5, CEX_MAKER_BPS),
            "net_p90_10k_maker_bps": net(p90, d10, c10, g10, CEX_MAKER_BPS),
        })

    stats.sort(key=lambda x: x["net_p90_1k_maker_bps"] if x["net_p90_1k_maker_bps"] is not None else -9999, reverse=True)
    out_obj = {
        "start_utc": t_start_utc,
        "end_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "n_snapshots": N_SNAPS,
        "interval_s": INTERVAL_S,
        "gas_gwei": gas_gwei,
        "gas_usd_est": gas_usd_map,
        "impulses_gt20": [e for e in impulses if abs(e["cex_move_bps"]) >= 20.0],
        "impulses_gt10": impulses,
        "pair_stats": stats,
    }
    with open(os.path.join(RAW_DIR, "cex_dex_evm_analysis.json"), "w") as f:
        json.dump(out_obj, f, indent=2)

    print("\n=== DIRECT ON-CHAIN EVM RPC CEX <-> DEX SUMMARY ===")
    print(f"{'PAIR':18s} {'FEE':>5s} {'V_LIQ($k)':>10s} {'P50|B|':>7s} {'P90|B|':>7s} {'MAX|B|':>7s} {'D1k':>5s} {'C1k':>5s} {'NET1kM':>7s} {'NET1kT':>7s} {'NET5kM':>7s} {'PERS12':>7s}")
    for r in stats:
        vl = f"{r['active_virtual_usd_p50']/1e3:.0f}" if r["active_virtual_usd_p50"] else "n/a"
        print(
            f"{r['pair']:18s} {r['dex_fee_bps']:5.1f} {vl:>10s} {str(r['basis_p50_abs_bps']):>7s} "
            f"{str(r['basis_p90_abs_bps']):>7s} {str(r['basis_max_abs_bps']):>7s} "
            f"{r['dex_imp_1k_bps']:5.1f} {str(r['cex_imp_1k_bps']):>5s} "
            f"{str(r['net_p90_1k_maker_bps']):>7s} {str(r['net_p90_1k_taker_bps']):>7s} "
            f"{str(r['net_p90_5k_maker_bps']):>7s} {str(r['persist_12s_pct']):>7s}"
        )
    print(f"Impulses >=20bp: {len(out_obj['impulses_gt20'])} | >=10bp: {len(impulses)}")
    for e in impulses[:15]:
        print("  IMP:", e)
    print("\nDone Track 3B!")


if __name__ == "__main__":
    main()
