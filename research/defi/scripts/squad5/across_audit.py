#!/usr/bin/env python3
"""
Squad 5 — Across Protocol Filler Economics & Relayer Competition Audit.
Read-only public API queries:
  - https://app.across.to/api/swap/chains
  - https://app.across.to/api/available-routes
  - https://app.across.to/api/suggested-fees
  - https://app.across.to/api/limits
  - https://app.across.to/api/deposits
  - https://coins.llama.fi/prices/current/... (reference USD prices for ticket sizing)
"""
import concurrent.futures
import json
import math
import ssl
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter, defaultdict
from datetime import datetime, timezone

CTX = ssl.create_default_context()
HEADERS = {"User-Agent": "Mozilla/5.0 (compatible; squad5-research/1.0)", "Accept": "application/json"}

TICKET_SIZES_USD = [1_000, 5_000, 25_000, 100_000]

# Token approximate decimals fallback (verified against suggested-fees inputToken.decimals)
DEFAULT_DECIMALS = {
    "USDC": 6, "USDC.e": 6, "USDbC": 6, "USDT": 6, "USDG": 6, "USDG-MAINNET": 6, "pathUSD": 6,
    "USDC-BNB": 18, "USDT-BNB": 18,
    "WETH": 18, "ETH": 18,
    "WBTC": 8,
}


def http_get_json(url: str, retries: int = 3, timeout: int = 15):
    for attempt in range(retries):
        req = urllib.request.Request(url, headers=HEADERS)
        try:
            with urllib.request.urlopen(req, timeout=timeout, context=CTX) as r:
                return {"ok": True, "status": r.status, "data": json.loads(r.read())}
        except urllib.error.HTTPError as e:
            body = e.read()[:250].decode("utf-8", "replace")
            if e.code in (429, 500, 502, 503, 504) and attempt < retries - 1:
                time.sleep(1.0 * (2 ** attempt))
                continue
            return {"ok": False, "status": e.code, "error": body}
        except Exception as e:
            if attempt < retries - 1:
                time.sleep(0.8 * (2 ** attempt))
                continue
            return {"ok": False, "status": None, "error": f"{type(e).__name__}: {e}"}
    return {"ok": False, "status": None, "error": "exhausted retries"}


def get_spot_prices():
    url = "https://coins.llama.fi/prices/current/coingecko:ethereum,coingecko:wrapped-bitcoin,coingecko:usd-coin,coingecko:tether,coingecko:solana"
    res = http_get_json(url)
    if not res["ok"]:
        raise RuntimeError(f"Failed to fetch spot prices from DefiLlama: {res}")
    coins = res["data"]["coins"]
    return {
        "ETH": coins["coingecko:ethereum"]["price"],
        "WETH": coins["coingecko:ethereum"]["price"],
        "WBTC": coins["coingecko:wrapped-bitcoin"]["price"],
        "USDC": coins["coingecko:usd-coin"]["price"],
        "USDT": coins["coingecko:tether"]["price"],
        "SOL": coins["coingecko:solana"]["price"],
        "fetched_at_utc": datetime.now(timezone.utc).isoformat(),
    }


def token_price(sym: str, prices: dict) -> float:
    if sym in prices:
        return prices[sym]
    if any(k in sym for k in ("USD", "USDC", "USDT")):
        return 1.0
    if "ETH" in sym:
        return prices["ETH"]
    if "BTC" in sym:
        return prices["WBTC"]
    return 1.0


def token_decimals(sym: str, chain_id: int) -> int:
    # BNB Smart Chain (56) uses 18 decimals for USDC/USDT
    if chain_id == 56 and sym in ("USDC", "USDT", "USDC-BNB", "USDT-BNB"):
        return 18
    return DEFAULT_DECIMALS.get(sym, 6)


def pct_1e18_to_bps(val_str) -> float | None:
    if val_str is None:
        return None
    try:
        return int(val_str) / 1e14  # 1e18 = 100%, 1e14 = 1 bps
    except Exception:
        return None


def build_corridor_grid(routes: list[dict]) -> list[dict]:
    """Select a rich, balanced grid spanning Tier-1 majors, Tier-2 L2s, and Tier-3 frontier chains/niche tokens."""
    by_key = {}
    for r in routes:
        k = (r["originChainId"], r["destinationChainId"], r["originTokenSymbol"], r["destinationTokenSymbol"])
        if k not in by_key:
            by_key[k] = r

    selected = []
    seen = set()

    def add(o, d, osym, dsym, tier):
        k = (o, d, osym, dsym)
        if k in by_key and k not in seen:
            seen.add(k)
            r = dict(by_key[k])
            r["tier"] = tier
            selected.append(r)

    # Tier 1: Shark Tank Majors (ETH/Arb/Base/Opt USDC, WETH, WBTC, USDT)
    tier1_pairs = [
        (1, 42161), (42161, 1),
        (1, 8453), (8453, 1),
        (42161, 8453), (8453, 42161),
        (42161, 10), (10, 42161),
        (8453, 10), (10, 8453),
    ]
    for o, d in tier1_pairs:
        for sym in ("USDC", "WETH", "USDT", "WBTC"):
            add(o, d, sym, sym, "T1_major")

    # Tier 2: Established mid-tier L2s / Alt-L1s vs Arb/Eth/Base
    tier2_chains = [137, 59144, 324, 130, 480, 57073, 1868, 56, 43114]
    for ch in tier2_chains:
        for hub in (1, 42161, 8453):
            for sym in ("USDC", "USDT", "WETH", "WBTC"):
                add(hub, ch, sym, sym, "T2_mid_l2")
                add(ch, hub, sym, sym, "T2_mid_l2")
            # Cross-symbol stable pairs (BNB 18-dec, USDC.e, etc.)
            for osym, dsym in (("USDC", "USDC.e"), ("USDC.e", "USDC"), ("USDT", "USDT-BNB"), ("USDT-BNB", "USDT"), ("USDC", "USDC-BNB"), ("USDC-BNB", "USDC")):
                add(hub, ch, osym, dsym, "T2_mid_l2")
                add(ch, hub, osym, dsym, "T2_mid_l2")

    # Tier 3: Frontier / New / Non-standard chains & tokens (MegaETH, HyperEVM, Monad, Plasma, Tempo, Robinhood, ARC, TRON, Solana)
    tier3_chains = [4326, 999, 143, 9745, 4217, 4663, 5042, 728126428, 34268394551451]
    for r in routes:
        o, d = r["originChainId"], r["destinationChainId"]
        if o in tier3_chains or d in tier3_chains:
            # Prefer routes to/from hubs 1, 42161, 8453, 10, 56 so we don't explode N
            if o in (1, 42161, 8453, 56) or d in (1, 42161, 8453, 56):
                add(o, d, r["originTokenSymbol"], r["destinationTokenSymbol"], "T3_frontier")

    # Also sample non-hub to non-hub (e.g., Linea<->Scroll/zkSync/Unichain/Ink/Soneium/World/HyperEVM/Monad)
    l2_cross = [(59144, 324), (324, 59144), (130, 57073), (57073, 1868), (480, 130), (137, 43114), (43114, 56), (999, 143), (143, 4326)]
    for o, d in l2_cross:
        for sym in ("USDC", "USDT", "WETH"):
            add(o, d, sym, sym, "T3_cross_l2")

    # Also sample niche token pairs (pathUSD, USDG, USDbC, WBTC on non-majors)
    for r in routes:
        if r["originTokenSymbol"] in ("pathUSD", "USDG", "USDG-MAINNET", "USDbC", "WBTC") or r["destinationTokenSymbol"] in ("pathUSD", "USDG", "USDbC"):
            if r["originChainId"] in (1, 42161, 8453, 4217, 57073, 137, 10) and r["destinationChainId"] in (1, 42161, 8453, 4217, 57073, 137, 10):
                add(r["originChainId"], r["destinationChainId"], r["originTokenSymbol"], r["destinationTokenSymbol"], "T3_niche_token")

    return selected


def query_route_fees(route: dict, prices: dict) -> dict:
    o = route["originChainId"]
    d = route["destinationChainId"]
    osym = route["originTokenSymbol"]
    dsym = route["destinationTokenSymbol"]
    px = token_price(osym, prices)
    dec = token_decimals(osym, o)

    # First query $5k to discover exact token decimals from API if different
    quotes = {}
    actual_dec = dec
    for usd in TICKET_SIZES_USD:
        amt = int(round((usd / px) * (10 ** actual_dec)))
        if amt <= 0:
            amt = 1
        params = urllib.parse.urlencode({
            "inputToken": route["originToken"],
            "outputToken": route["destinationToken"],
            "originChainId": o,
            "destinationChainId": d,
            "amount": str(amt),
        })
        url = f"https://app.across.to/api/suggested-fees?{params}"
        res = http_get_json(url)
        if not res["ok"]:
            quotes[str(usd)] = {"ok": False, "status": res.get("status"), "error": res.get("error", "")[:160]}
            continue
        data = res["data"]
        api_dec = data.get("inputToken", {}).get("decimals")
        if api_dec is not None and api_dec != actual_dec:
            # Re-query with exact decimals!
            actual_dec = int(api_dec)
            amt = int(round((usd / px) * (10 ** actual_dec)))
            params = urllib.parse.urlencode({
                "inputToken": route["originToken"],
                "outputToken": route["destinationToken"],
                "originChainId": o,
                "destinationChainId": d,
                "amount": str(amt),
            })
            res = http_get_json(f"https://app.across.to/api/suggested-fees?{params}")
            if not res["ok"]:
                quotes[str(usd)] = {"ok": False, "status": res.get("status"), "error": res.get("error", "")[:160]}
                continue
            data = res["data"]

        out_dec = int(data.get("outputToken", {}).get("decimals", actual_dec))
        in_units = amt / (10 ** actual_dec)
        out_amt = int(data.get("outputAmount", "0"))
        out_units = out_amt / (10 ** out_dec)
        implied_spread_bps = ((in_units - out_units) / in_units * 10_000.0) if in_units > 0 else None

        lim = data.get("limits", {})
        max_inst_usd = (int(lim["maxDepositInstant"]) / (10 ** actual_dec) * px) if lim.get("maxDepositInstant") else None
        max_dep_usd = (int(lim["maxDeposit"]) / (10 ** actual_dec) * px) if lim.get("maxDeposit") else None

        quotes[str(usd)] = {
            "ok": True,
            "amount_raw": str(amt),
            "capital_fee_bps": round(pct_1e18_to_bps(data.get("capitalFeePct")) or 0.0, 4),
            "gas_fee_bps": round(pct_1e18_to_bps(data.get("relayGasFeePct")) or 0.0, 4),
            "lp_fee_bps": round(pct_1e18_to_bps(data.get("lpFeePct")) or 0.0, 4),
            "total_relay_fee_bps": round(pct_1e18_to_bps(data.get("relayFeePct")) or 0.0, 4),
            "implied_spread_bps": round(implied_spread_bps, 4) if implied_spread_bps is not None else None,
            "gas_fee_usd": round(int(data.get("relayGasFeeTotal", "0")) / (10 ** actual_dec) * px, 4),
            "capital_fee_usd": round(int(data.get("capitalFeeTotal", "0")) / (10 ** actual_dec) * px, 4),
            "est_fill_sec": data.get("estimatedFillTimeSec"),
            "is_amount_too_low": data.get("isAmountTooLow"),
            "exclusive_relayer": data.get("exclusiveRelayer"),
            "exclusivity_sec": data.get("exclusivityDeadline"),
            "max_instant_usd": round(max_inst_usd, 2) if max_inst_usd is not None else None,
            "max_deposit_usd": round(max_dep_usd, 2) if max_dep_usd is not None else None,
            "quote_ts": data.get("timestamp"),
        }

    return {
        "originChainId": o,
        "destinationChainId": d,
        "originTokenSymbol": osym,
        "destinationTokenSymbol": dsym,
        "originToken": route["originToken"],
        "destinationToken": route["destinationToken"],
        "tier": route["tier"],
        "decimals": actual_dec,
        "quotes": quotes,
    }


def parse_iso_ts(s: str | None) -> float | None:
    if not s:
        return None
    try:
        return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()
    except Exception:
        return None


def fetch_deposits_audit(chain_names: dict[int, str]):
    """Pull 500 global recent deposits + targeted frontier chain deposits to analyze actual relayer competition, latency, & realized bps."""
    all_deposits = {}

    # 1. Global recent 500 deposits (5 pages of 100)
    for skip in range(0, 500, 100):
        res = http_get_json(f"https://app.across.to/api/deposits?limit=100&skip={skip}")
        if res["ok"] and isinstance(res["data"], list):
            for d in res["data"]:
                all_deposits[d["id"]] = d

    # 2. Targeted frontier / long-tail destination & origin deposits (50 each)
    frontier_ids = [4326, 999, 143, 9745, 4217, 4663, 5042, 728126428, 480, 57073, 1868, 130, 324, 59144]
    frontier_counts = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as ex:
        futs = {}
        for cid in frontier_ids:
            futs[ex.submit(http_get_json, f"https://app.across.to/api/deposits?limit=50&destinationChainId={cid}")] = ("dst", cid)
            futs[ex.submit(http_get_json, f"https://app.across.to/api/deposits?limit=50&originChainId={cid}")] = ("src", cid)
        for fut in concurrent.futures.as_completed(futs):
            side, cid = futs[fut]
            res = fut.result()
            n = len(res["data"]) if res["ok"] and isinstance(res["data"], list) else 0
            frontier_counts[f"{side}_{cid}_{chain_names.get(cid, cid)}"] = n
            if res["ok"] and isinstance(res["data"], list):
                for d in res["data"]:
                    all_deposits[d["id"]] = d

    # Analyze all collected deposits
    global_only_ids = set(sorted(all_deposits.keys(), reverse=True)[:500])

    def summarize(dep_list):
        status_cnt = Counter()
        relayer_cnt = Counter()
        excl_cnt = Counter()
        excl_match = 0
        excl_miss = 0
        open_comp = 0
        corridor_stats = defaultdict(lambda: {
            "n": 0, "filled": 0, "unfilled": 0, "relayers": Counter(),
            "latencies": [], "fee_bps": [], "net_usd": [], "vol_usd": 0.0,
            "excl_relayers": Counter(),
        })
        compact = []
        for d in dep_list:
            st = d.get("status")
            status_cnt[st] += 1
            rel = d.get("relayer")
            excl = d.get("exclusiveRelayer")
            zero_addr = "0x0000000000000000000000000000000000000000"
            if rel:
                relayer_cnt[rel] += 1
            if excl and excl != zero_addr:
                excl_cnt[excl] += 1
                if rel:
                    if rel.lower() == excl.lower():
                        excl_match += 1
                    else:
                        excl_miss += 1
            elif rel:
                open_comp += 1

            t_dep = parse_iso_ts(d.get("depositBlockTimestamp"))
            t_fill = parse_iso_ts(d.get("fillBlockTimestamp"))
            lat = (t_fill - t_dep) if (t_dep and t_fill) else None

            o, dst = d.get("originChainId"), d.get("destinationChainId")
            ckey = f"{chain_names.get(o, o)}->{chain_names.get(dst, dst)}"
            cs = corridor_stats[ckey]
            cs["n"] += 1
            if st == "filled":
                cs["filled"] += 1
            else:
                cs["unfilled"] += 1
            if rel:
                cs["relayers"][rel] += 1
            if excl and excl != zero_addr:
                cs["excl_relayers"][excl] += 1
            if lat is not None and -60 <= lat <= 86400:
                cs["latencies"].append(lat)

            bf_usd = d.get("bridgeFeeUsd")
            gf_usd = d.get("fillGasFeeUsd")
            in_px = d.get("inputPriceUsd")
            # Estimate volume USD if possible
            vol_usd = None
            if bf_usd is not None and in_px is not None:
                try:
                    # We may not know exact decimals here, compute from inputAmount/outputAmount ratio
                    in_a = int(d.get("inputAmount") or 0)
                    out_a = int(d.get("outputAmount") or 0)
                    # Check if same-decimal (output within 50%..100% of input)
                    if in_a > 0 and 0.5 <= (out_a / in_a) <= 1.05:
                        fee_frac = (in_a - out_a) / in_a
                        bps = fee_frac * 10_000.0
                        if 0 <= bps <= 5000:
                            cs["fee_bps"].append(bps)
                            if fee_frac > 0 and float(bf_usd) > 0:
                                vol_usd = float(bf_usd) / fee_frac
                                cs["vol_usd"] += vol_usd
                except Exception:
                    pass
            if bf_usd is not None and gf_usd is not None:
                try:
                    cs["net_usd"].append(float(bf_usd) - float(gf_usd))
                except Exception:
                    pass

            compact.append({
                "id": d.get("id"),
                "o": o, "d": dst,
                "status": st,
                "relayer": rel,
                "excl": None if (not excl or excl == zero_addr) else excl,
                "dep_ts": d.get("depositBlockTimestamp"),
                "fill_ts": d.get("fillBlockTimestamp"),
                "lat_s": round(lat, 2) if lat is not None else None,
                "bridge_fee_usd": bf_usd,
                "fill_gas_usd": gf_usd,
                "in_amt": d.get("inputAmount"),
                "out_amt": d.get("outputAmount"),
            })

        total_filled_rel = sum(relayer_cnt.values())
        hhi = sum((c / total_filled_rel) ** 2 for c in relayer_cnt.values()) if total_filled_rel else 0.0

        corr_out = {}
        for k, v in sorted(corridor_stats.items(), key=lambda kv: -kv[1]["n"]):
            lats = sorted(v["latencies"])
            bps_list = sorted(v["fee_bps"])
            corr_out[k] = {
                "n": v["n"],
                "filled": v["filled"],
                "unfilled": v["unfilled"],
                "unique_relayers": len(v["relayers"]),
                "top_relayer_share": round(v["relayers"].most_common(1)[0][1] / sum(v["relayers"].values()), 4) if v["relayers"] else None,
                "top_relayer": v["relayers"].most_common(1)[0][0] if v["relayers"] else None,
                "p50_lat_s": round(lats[len(lats) // 2], 2) if lats else None,
                "p95_lat_s": round(lats[int(len(lats) * 0.95)], 2) if lats else None,
                "p50_fee_bps": round(bps_list[len(bps_list) // 2], 2) if bps_list else None,
                "p90_fee_bps": round(bps_list[int(len(bps_list) * 0.90)], 2) if bps_list else None,
                "est_vol_usd": round(v["vol_usd"], 2),
                "total_net_fee_usd": round(sum(v["net_usd"]), 4) if v["net_usd"] else None,
            }

        return {
            "n_total": len(dep_list),
            "status_counts": dict(status_cnt),
            "unique_relayers": len(relayer_cnt),
            "relayer_hhi": round(hhi, 4),
            "top_10_relayers": relayer_cnt.most_common(10),
            "exclusivity_stats": {
                "exclusive_assigned_and_matched": excl_match,
                "exclusive_assigned_but_other_filled": excl_miss,
                "no_exclusive_open_fill": open_comp,
            },
            "corridors": corr_out,
        }, compact

    all_list = sorted(all_deposits.values(), key=lambda x: x["id"], reverse=True)
    global_list = [d for d in all_list if d["id"] in global_only_ids]
    global_summary, _ = summarize(global_list)
    full_summary, compact_all = summarize(all_list)

    return {
        "fetched_at_utc": datetime.now(timezone.utc).isoformat(),
        "frontier_query_counts": frontier_counts,
        "global_recent_500": global_summary,
        "combined_with_frontier": full_summary,
        "sample_deposits_first_100": compact_all[:100],
    }


def main():
    t0 = time.time()
    print("[1/4] Fetching Across chains, routes, and DefiLlama spot prices...")
    chains_res = http_get_json("https://app.across.to/api/swap/chains")
    routes_res = http_get_json("https://app.across.to/api/available-routes")
    if not chains_res["ok"] or not routes_res["ok"]:
        raise RuntimeError(f"Across metadata fetch failed: {chains_res} {routes_res}")
    chains = chains_res["data"]
    routes = routes_res["data"]
    chain_names = {c["chainId"]: c["name"] for c in chains}
    prices = get_spot_prices()
    print(f"  Chains={len(chains)}, Routes={len(routes)}, ETH=${prices['ETH']:.2f}, WBTC=${prices['WBTC']:.2f}")

    grid = build_corridor_grid(routes)
    print(f"[2/4] Querying suggested-fees across {len(grid)} corridors x {len(TICKET_SIZES_USD)} sizes ({len(grid)*len(TICKET_SIZES_USD)} calls)...")
    fee_results = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=10) as ex:
        futs = [ex.submit(query_route_fees, r, prices) for r in grid]
        for i, fut in enumerate(concurrent.futures.as_completed(futs), 1):
            fee_results.append(fut.result())
            if i % 40 == 0 or i == len(grid):
                print(f"  Progress: {i}/{len(grid)} corridors ({time.time()-t0:.1f}s)")

    # Sort fee results by $25k capital_fee_bps desc
    def sort_key(r):
        q = r["quotes"].get("25000", {})
        return -(q.get("capital_fee_bps", -1) if q.get("ok") else -1)
    fee_results.sort(key=sort_key)

    print("[3/4] Auditing live recent Across deposits & frontier chain fills...")
    dep_audit = fetch_deposits_audit(chain_names)

    print("[4/4] Saving compact JSON artifacts...")
    summary_meta = {
        "fetched_at_utc": datetime.now(timezone.utc).isoformat(),
        "prices": prices,
        "n_chains": len(chains),
        "chains": [{"chainId": c["chainId"], "name": c["name"]} for c in chains],
        "n_available_routes": len(routes),
        "n_corridors_probed": len(fee_results),
        "ticket_sizes_usd": TICKET_SIZES_USD,
    }
    with open("research/defi/raw/squad5/across_routes_summary.json", "w") as f:
        json.dump(summary_meta, f, indent=2)

    with open("research/defi/raw/squad5/across_fee_grid.json", "w") as f:
        json.dump({
            "fetched_at_utc": datetime.now(timezone.utc).isoformat(),
            "endpoint": "https://app.across.to/api/suggested-fees",
            "prices": prices,
            "n_corridors": len(fee_results),
            "corridors": fee_results,
        }, f, indent=2)

    with open("research/defi/raw/squad5/across_deposits_audit.json", "w") as f:
        json.dump(dep_audit, f, indent=2)

    # Print headline findings
    print("\n=== TOP 25 HIGHEST CAPITAL FEE CORRIDORS AT $25,000 ===")
    for r in fee_results[:25]:
        q25 = r["quotes"].get("25000", {})
        q5 = r["quotes"].get("5000", {})
        q100 = r["quotes"].get("100000", {})
        o_n = chain_names.get(r["originChainId"], str(r["originChainId"]))
        d_n = chain_names.get(r["destinationChainId"], str(r["destinationChainId"]))
        if q25.get("ok"):
            print(
                f"  {o_n:15s}->{d_n:15s} {r['originTokenSymbol']:7s}->{r['destinationTokenSymbol']:7s} "
                f"| $5k={q5.get('capital_fee_bps')}/{q5.get('total_relay_fee_bps')}bps "
                f"| $25k cap={q25.get('capital_fee_bps')} lp={q25.get('lp_fee_bps')} gas={q25.get('gas_fee_bps')} tot={q25.get('total_relay_fee_bps')}bps "
                f"| $100k={q100.get('capital_fee_bps')}/{q100.get('total_relay_fee_bps')}bps "
                f"| maxInst=${q25.get('max_instant_usd')} | excl={str(q25.get('exclusive_relayer'))[:10]}"
            )

    print("\n=== TIER-1 SHARK TANK COMPARISON AT $25,000 ===")
    for r in [x for x in fee_results if x["tier"] == "T1_major"][:15]:
        q25 = r["quotes"].get("25000", {})
        o_n = chain_names.get(r["originChainId"], str(r["originChainId"]))
        d_n = chain_names.get(r["destinationChainId"], str(r["destinationChainId"]))
        if q25.get("ok"):
            print(
                f"  {o_n:12s}->{d_n:12s} {r['originTokenSymbol']:5s} "
                f"| cap={q25.get('capital_fee_bps')} lp={q25.get('lp_fee_bps')} gas={q25.get('gas_fee_bps')} tot={q25.get('total_relay_fee_bps')}bps "
                f"| excl={str(q25.get('exclusive_relayer'))[:10]} ({q25.get('exclusivity_sec')}s)"
            )

    g = dep_audit["global_recent_500"]
    print(f"\n=== GLOBAL RECENT {g['n_total']} DEPOSITS ===")
    print("  Statuses:", g["status_counts"])
    print("  Unique relayers:", g["unique_relayers"], "HHI:", g["relayer_hhi"])
    print("  Exclusivity:", g["exclusivity_stats"])
    print("  Top 5 relayers:", g["top_10_relayers"][:5])
    print(f"\nDone in {time.time()-t0:.1f}s")


if __name__ == "__main__":
    main()
