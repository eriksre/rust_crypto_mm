#!/usr/bin/env python3
"""
Squad 1: Live Multi-Pool Price Dislocation & Persistence Scanner.

Stage 1 (Discovery):
  Queries GeckoTerminal public API (/api/v2/networks/{net}/pools?page=1..2)
  across 13 EVM chains (2 baselines: Base, Arbitrum + 11 emerging/mid-tier chains)
  with strict rate-limit spacing (<=28 req/min) to collect active token addresses.

Stage 2 (Multi-Snapshot Persistence via DexScreener):
  Batches discovered token addresses (up to 30/call) against DexScreener
  (/latest/dex/tokens/{addrs}) across 4 snapshots spaced 20 seconds apart
  (T=0s, T+20s, T+40s, T+60s).

Measures per chain:
  - Tokens trading on 2+ DEX pools with >=$10k liquidity each
  - Same-quote vs cross-quote dislocations
  - Gross spread (bps) vs typical swap fees
  - Persistence across +20s, +40s, +60s (same direction!)
  - Explicit trap flags (<$10k liq, zero 24h volume, extreme >500 bps suspect,
    exotic/illiquid quote token, frozen/stale pool).

Saves compact JSON to research/defi/raw/squad1/dislocation_persistence_scan.json.
"""

import json
import time
import urllib.request
import urllib.error
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

RAW_DIR = Path("research/defi/raw/squad1")
RAW_DIR.mkdir(parents=True, exist_ok=True)

HEADERS = {
    "User-Agent": "rust-crypto-mm-research/1.0 (read-only)",
    "Accept": "application/json",
}

# (label, geckoterminal_network_id, expected_dexscreener_chain_ids)
TARGET_CHAINS = [
    ("Base",       "base",      {"base"}),
    ("Arbitrum",   "arbitrum",  {"arbitrum"}),
    ("HyperEVM",   "hyperevm",  {"hyperevm", "hyperliquid"}),
    ("Monad",      "monad",     {"monad"}),
    ("Robinhood",  "robinhood", {"robinhood"}),
    ("Unichain",   "unichain",  {"unichain"}),
    ("Ink",        "ink",       {"ink"}),
    ("Mantle",     "mantle",    {"mantle"}),
    ("Sonic",      "sonic",     {"sonic"}),
    ("Berachain",  "berachain", {"berachain"}),
    ("Sei",        "sei-evm",   {"seiv2", "sei"}),
    ("Flare",      "flare",     {"flare"}),
    ("Gnosis",     "xdai",      {"gnosischain", "gnosis", "xdai"}),
]

# Known liquid quote symbols (case-insensitive) to separate clean vs exotic-quote pairs
LIQUID_QUOTE_SYMBOLS = {
    "usdc", "usdc.e", "usdce", "usdbc", "usdt", "usdt0", "usdt.e", "dai", "sdai",
    "wxdai", "xdai", "eure", "usde", "susde", "honey", "usdm", "frxusd", "frax",
    "crvusd", "gho", "pyusd", "fdusd", "usd0", "usds", "usdg", "ausd", "usdf",
    "weth", "eth", "wsteth", "cbeth", "weeth", "meth", "wbtc", "cbbtc", "tbtc",
    "whype", "hype", "khype", "wmon", "mon", "ws", "s", "wbera", "bera", "ibera",
    "wmnt", "mnt", "wsei", "sei", "wflr", "flr", "sflr", "fxrp", "gno", "arb",
    "op", "uni", "sol", "wsol", "usdr", "usda", "usdx", "usdl", "usd1",
}

def http_get_json(url: str, timeout: int = 15, retries: int = 2):
    last_err = None
    for attempt in range(retries + 1):
        req = urllib.request.Request(url, headers=HEADERS)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8")), resp.status, None
        except urllib.error.HTTPError as e:
            last_err = f"HTTP {e.code}"
            if e.code == 429:
                time.sleep(4.0 * (attempt + 1))
                continue
            return None, e.code, last_err
        except Exception as e:
            last_err = f"{type(e).__name__}: {str(e)[:80]}"
            time.sleep(1.0)
    return None, None, last_err

def discover_tokens_geckoterminal():
    """Fetch top 2 pages of active pools per network from GeckoTerminal."""
    chain_tokens = {}
    gt_discovery_stats = []
    # Also save GT pool snapshots as fallback in case DexScreener misses a chain
    gt_pools_by_chain = defaultdict(list)

    for label, gt_net, ds_ids in TARGET_CHAINS:
        tokens = []
        seen = set()
        pools_found = 0
        errs = []
        for page in (1, 2):
            url = f"https://api.geckoterminal.com/api/v2/networks/{gt_net}/pools?page={page}"
            data, status, err = http_get_json(url, timeout=15)
            time.sleep(2.15)  # Stay <= 28 req/min for GeckoTerminal free tier
            if not data:
                errs.append(f"p{page}:{err}")
                continue
            items = data.get("data") or []
            pools_found += len(items)
            for p in items:
                attr = p.get("attributes") or {}
                rel = p.get("relationships") or {}
                base_id = (rel.get("base_token", {}).get("data", {}).get("id") or "")
                quote_id = (rel.get("quote_token", {}).get("data", {}).get("id") or "")
                dex_id = (rel.get("dex", {}).get("data", {}).get("id") or "")
                # Format is "{network}_{0xaddr}"
                base_addr = base_id.split("_", 1)[1] if "_" in base_id else ""
                quote_addr = quote_id.split("_", 1)[1] if "_" in quote_id else ""
                liq = float(attr.get("reserve_in_usd") or 0.0)
                vol24 = float((attr.get("volume_usd") or {}).get("h24") or 0.0)
                gt_pools_by_chain[label].append({
                    "pool_address": attr.get("address"),
                    "name": attr.get("name"),
                    "dex_id": dex_id,
                    "base_addr": base_addr.lower(),
                    "quote_addr": quote_addr.lower(),
                    "base_price_usd": float(attr.get("base_token_price_usd") or 0.0),
                    "quote_price_usd": float(attr.get("quote_token_price_usd") or 0.0),
                    "reserve_usd": liq,
                    "vol_24h": vol24,
                })
                for addr in (base_addr, quote_addr):
                    al = addr.lower()
                    if al.startswith("0x") and len(al) == 42 and al not in seen:
                        seen.add(al)
                        tokens.append(al)

        chain_tokens[label] = tokens[:30]  # DexScreener batch max = 30 addresses/call
        gt_discovery_stats.append({
            "chain": label,
            "gt_network": gt_net,
            "pools_discovered": pools_found,
            "unique_tokens_selected": len(chain_tokens[label]),
            "errors": errs,
        })
        print(f"  [GT] {label:<11} pools={pools_found:>2} unique_tokens={len(chain_tokens[label]):>2} errs={errs}")

    return chain_tokens, gt_discovery_stats, gt_pools_by_chain

def fetch_dexscreener_snapshot(chain_tokens):
    """Query DexScreener for all chains' discovered token addresses (1 call per chain)."""
    snap_utc = datetime.now(timezone.utc).isoformat()
    snap_mono = time.monotonic()
    pairs_by_chain = {}
    errors = {}

    for label, gt_net, ds_ids in TARGET_CHAINS:
        toks = chain_tokens.get(label) or []
        if not toks:
            pairs_by_chain[label] = []
            continue
        url = f"https://api.dexscreener.com/latest/dex/tokens/{','.join(toks)}"
        data, status, err = http_get_json(url, timeout=15)
        if not data or not isinstance(data, dict):
            errors[label] = err or "empty"
            pairs_by_chain[label] = []
            continue
        raw_pairs = data.get("pairs") or []
        # Filter strictly to this chain's DexScreener chainId
        matched = []
        seen_pair_addr = set()
        for p in raw_pairs:
            cid = (p.get("chainId") or "").lower()
            if cid not in ds_ids:
                continue
            pa = (p.get("pairAddress") or "").lower()
            if not pa or pa in seen_pair_addr:
                continue
            seen_pair_addr.add(pa)
            base = p.get("baseToken") or {}
            quote = p.get("quoteToken") or {}
            liq_usd = float((p.get("liquidity") or {}).get("usd") or 0.0)
            vol_24h = float((p.get("volume") or {}).get("h24") or 0.0)
            vol_1h = float((p.get("volume") or {}).get("h1") or 0.0)
            txns_24h = (p.get("txns") or {}).get("h24") or {}
            tx_cnt_24h = int(txns_24h.get("buys", 0)) + int(txns_24h.get("sells", 0))
            try:
                price_usd = float(p.get("priceUsd")) if p.get("priceUsd") is not None else None
            except (ValueError, TypeError):
                price_usd = None
            try:
                price_native = float(p.get("priceNative")) if p.get("priceNative") is not None else None
            except (ValueError, TypeError):
                price_native = None
            matched.append({
                "chain_ds": cid,
                "dex_id": p.get("dexId") or "",
                "labels": p.get("labels") or [],
                "pair_address": pa,
                "base_addr": (base.get("address") or "").lower(),
                "base_sym": base.get("symbol") or "",
                "quote_addr": (quote.get("address") or "").lower(),
                "quote_sym": quote.get("symbol") or "",
                "price_usd": price_usd,
                "price_native": price_native,
                "liq_usd": liq_usd,
                "vol_24h": vol_24h,
                "vol_1h": vol_1h,
                "txns_24h": tx_cnt_24h,
            })
        pairs_by_chain[label] = matched
        time.sleep(0.15)

    return {
        "utc": snap_utc,
        "mono": snap_mono,
        "pairs_by_chain": pairs_by_chain,
        "errors": errors,
    }

def compute_dislocations_for_snapshot(pairs_by_chain):
    """
    For each chain, group pools by exact base_addr (lowercase).
    Identify all clean multi-pool dislocations AND trap categories.
    """
    per_chain_summary = {}
    opportunities = {}  # key = (chain, base_addr, buy_pair, sell_pair) -> dict

    for label, _, _ in TARGET_CHAINS:
        pairs = pairs_by_chain.get(label) or []
        by_base = defaultdict(list)
        for p in pairs:
            if p["base_addr"] and p["price_usd"] and p["price_usd"] > 0:
                by_base[p["base_addr"]].append(p)

        multi_pool_tokens_all = 0
        multi_pool_tokens_clean = 0
        traps_low_liq = 0
        traps_zero_vol = 0
        traps_exotic_quote = 0
        traps_extreme_gt500 = 0
        clean_gt30 = 0
        clean_gt50 = 0
        clean_gt100 = 0
        same_quote_gt30 = 0

        for base_addr, plist in by_base.items():
            if len(plist) < 2:
                continue
            multi_pool_tokens_all += 1

            # Check clean pools: liq >= $10,000, vol_24h >= $500, liquid quote symbol
            clean_pools = []
            for p in plist:
                if p["liq_usd"] < 10_000:
                    continue
                if p["vol_24h"] < 500 or p["txns_24h"] < 2:
                    continue
                if p["quote_sym"].lower() not in LIQUID_QUOTE_SYMBOLS:
                    continue
                clean_pools.append(p)

            if len(clean_pools) < 2:
                # Classify why it didn't qualify
                if sum(1 for p in plist if p["liq_usd"] >= 10_000) < 2:
                    traps_low_liq += 1
                elif sum(1 for p in plist if p["liq_usd"] >= 10_000 and p["vol_24h"] >= 500) < 2:
                    traps_zero_vol += 1
                else:
                    traps_exotic_quote += 1
                continue

            multi_pool_tokens_clean += 1
            # Compare all pairs of clean pools (or best low vs best high; also check best same-quote pair!)
            # First find overall max spread among clean pools
            clean_sorted = sorted(clean_pools, key=lambda x: x["price_usd"])
            low_p = clean_sorted[0]
            high_p = clean_sorted[-1]
            spread_bps = (high_p["price_usd"] - low_p["price_usd"]) / low_p["price_usd"] * 10_000.0

            # Also check best same-quote pair if different from overall
            candidates_to_record = [(low_p, high_p, spread_bps)]
            by_q = defaultdict(list)
            for p in clean_pools:
                by_q[p["quote_addr"]].append(p)
            for q_addr, qlist in by_q.items():
                if len(qlist) >= 2:
                    qs = sorted(qlist, key=lambda x: x["price_usd"])
                    # Prefer price_native comparison when quote_addr is identical!
                    if qs[0]["price_native"] and qs[-1]["price_native"] and qs[0]["price_native"] > 0:
                        q_sorted_nat = sorted(qlist, key=lambda x: x["price_native"])
                        q_low, q_high = q_sorted_nat[0], q_sorted_nat[-1]
                        q_bps = (q_high["price_native"] - q_low["price_native"]) / q_low["price_native"] * 10_000.0
                    else:
                        q_low, q_high = qs[0], qs[-1]
                        q_bps = (q_high["price_usd"] - q_low["price_usd"]) / q_low["price_usd"] * 10_000.0
                    if (q_low["pair_address"], q_high["pair_address"]) != (low_p["pair_address"], high_p["pair_address"]):
                        candidates_to_record.append((q_low, q_high, q_bps))

            counted_token_30 = False
            counted_token_50 = False
            counted_token_100 = False
            counted_token_sq30 = False

            for lp, hp, bps in candidates_to_record:
                same_quote = (lp["quote_addr"] == hp["quote_addr"])
                is_extreme = bps > 500.0
                if is_extreme:
                    traps_extreme_gt500 += 1
                if bps >= 30.0 and not is_extreme:
                    if not counted_token_30:
                        clean_gt30 += 1
                        counted_token_30 = True
                    if bps >= 50.0 and not counted_token_50:
                        clean_gt50 += 1
                        counted_token_50 = True
                    if bps >= 100.0 and not counted_token_100:
                        clean_gt100 += 1
                        counted_token_100 = True
                    if same_quote and not counted_token_sq30:
                        same_quote_gt30 += 1
                        counted_token_sq30 = True

                if bps >= 20.0:
                    key = f"{label}|{base_addr}|{lp['pair_address']}|{hp['pair_address']}"
                    opportunities[key] = {
                        "chain": label,
                        "base_addr": base_addr,
                        "base_sym": lp["base_sym"],
                        "same_quote": same_quote,
                        "spread_bps": round(bps, 2),
                        "suspect_extreme_gt500": is_extreme,
                        "buy_pool": {
                            "pair_address": lp["pair_address"],
                            "dex_id": lp["dex_id"],
                            "labels": lp["labels"],
                            "quote_sym": lp["quote_sym"],
                            "quote_addr": lp["quote_addr"],
                            "price_usd": lp["price_usd"],
                            "price_native": lp["price_native"],
                            "liq_usd": round(lp["liq_usd"], 2),
                            "vol_24h": round(lp["vol_24h"], 2),
                            "txns_24h": lp["txns_24h"],
                        },
                        "sell_pool": {
                            "pair_address": hp["pair_address"],
                            "dex_id": hp["dex_id"],
                            "labels": hp["labels"],
                            "quote_sym": hp["quote_sym"],
                            "quote_addr": hp["quote_addr"],
                            "price_usd": hp["price_usd"],
                            "price_native": hp["price_native"],
                            "liq_usd": round(hp["liq_usd"], 2),
                            "vol_24h": round(hp["vol_24h"], 2),
                            "txns_24h": hp["txns_24h"],
                        },
                    }

        per_chain_summary[label] = {
            "total_pairs_ds": len(pairs),
            "multi_pool_tokens_all": multi_pool_tokens_all,
            "multi_pool_tokens_clean": multi_pool_tokens_clean,
            "clean_spread_30_500_bps": clean_gt30,
            "clean_spread_50_500_bps": clean_gt50,
            "clean_spread_100_500_bps": clean_gt100,
            "same_quote_spread_30_500_bps": same_quote_gt30,
            "traps_low_liq_lt10k": traps_low_liq,
            "traps_low_vol_lt500": traps_zero_vol,
            "traps_exotic_quote": traps_exotic_quote,
            "traps_extreme_gt500_bps": traps_extreme_gt500,
        }

    return per_chain_summary, opportunities

def main():
    started_utc = datetime.now(timezone.utc).isoformat()
    print("=== Stage 1: GeckoTerminal Pool & Token Discovery (13 chains) ===")
    chain_tokens, gt_stats, gt_pools = discover_tokens_geckoterminal()

    print("\n=== Stage 2: 4x Multi-Snapshot Persistence Scan (DexScreener, 20s spacing) ===")
    snapshots = []
    n_snaps = 4
    interval_s = 20.0

    for i in range(n_snaps):
        t_iter = time.monotonic()
        print(f"  Snapshot {i}/{n_snaps-1} at {datetime.now(timezone.utc).strftime('%H:%M:%S')}Z ...")
        snap = fetch_dexscreener_snapshot(chain_tokens)
        summary, opps = compute_dislocations_for_snapshot(snap["pairs_by_chain"])
        snapshots.append({
            "index": i,
            "utc": snap["utc"],
            "errors": snap["errors"],
            "summary": summary,
            "opportunities": opps,
        })
        n_clean30 = sum(s["clean_spread_30_500_bps"] for s in summary.values())
        n_sq30 = sum(s["same_quote_spread_30_500_bps"] for s in summary.values())
        print(f"    -> total clean 30-500bps tokens={n_clean30} (same-quote={n_sq30}), total tracked opps(>=20bps)={len(opps)}")
        if i < n_snaps - 1:
            elapsed = time.monotonic() - t_iter
            sleep_for = max(1.0, interval_s - elapsed)
            time.sleep(sleep_for)

    # Compute persistence of every opportunity present at T0 (>= 30 bps)
    t0_opps = snapshots[0]["opportunities"]
    persistence_records = []

    # Also build fast lookup for pair prices in each snapshot so we see exact bps even if it drops below 20 bps
    # Wait: compute exact bps trajectory using raw prices if needed — let's track trajectory from opps dict
    for key, opp0 in t0_opps.items():
        if opp0["spread_bps"] < 30.0:
            continue
        bps_series = [opp0["spread_bps"]]
        buy_prices = [opp0["buy_pool"]["price_usd"]]
        sell_prices = [opp0["sell_pool"]["price_usd"]]
        for s_idx in range(1, n_snaps):
            o_next = snapshots[s_idx]["opportunities"].get(key)
            if o_next:
                bps_series.append(o_next["spread_bps"])
                buy_prices.append(o_next["buy_pool"]["price_usd"])
                sell_prices.append(o_next["sell_pool"]["price_usd"])
            else:
                bps_series.append(None)  # Dropped <20 bps or reversed direction
                buy_prices.append(None)
                sell_prices.append(None)

        persisted_20s = bps_series[1] is not None and bps_series[1] >= 30.0
        persisted_40s = persisted_20s and bps_series[2] is not None and bps_series[2] >= 30.0
        persisted_60s = persisted_40s and bps_series[3] is not None and bps_series[3] >= 30.0
        # Check if prices moved at all across the 60s window
        valid_bp = [x for x in buy_prices if x is not None]
        valid_sp = [x for x in sell_prices if x is not None]
        price_moved = (len(set(valid_bp)) > 1) or (len(set(valid_sp)) > 1)

        rec = dict(opp0)
        rec["bps_trajectory_0_20_40_60s"] = bps_series
        rec["persisted_20s"] = persisted_20s
        rec["persisted_40s"] = persisted_40s
        rec["persisted_60s"] = persisted_60s
        rec["price_moved_during_60s"] = price_moved
        persistence_records.append(rec)

    persistence_records.sort(
        key=lambda x: (
            not x["suspect_extreme_gt500"],
            x["same_quote"],
            x["persisted_60s"],
            min(x["buy_pool"]["liq_usd"], x["sell_pool"]["liq_usd"]) >= 25_000,
            x["spread_bps"],
        ),
        reverse=True,
    )

    # Aggregate persistence stats per chain
    chain_persistence = {}
    for label, _, _ in TARGET_CHAINS:
        c_recs = [r for r in persistence_records if r["chain"] == label and not r["suspect_extreme_gt500"]]
        c_sq = [r for r in c_recs if r["same_quote"]]
        chain_persistence[label] = {
            "t0_clean_pairs_30_500bps": len(c_recs),
            "persisted_20s": sum(1 for r in c_recs if r["persisted_20s"]),
            "persisted_40s": sum(1 for r in c_recs if r["persisted_40s"]),
            "persisted_60s": sum(1 for r in c_recs if r["persisted_60s"]),
            "price_moved_count": sum(1 for r in c_recs if r["price_moved_during_60s"]),
            "same_quote_t0": len(c_sq),
            "same_quote_persisted_60s": sum(1 for r in c_sq if r["persisted_60s"]),
            "t0_summary": snapshots[0]["summary"].get(label),
        }

    # Check if any chain returned 0 pairs on DexScreener -> compute GeckoTerminal-only fallback snapshot
    gt_only_fallback = {}
    for label, _, _ in TARGET_CHAINS:
        if snapshots[0]["summary"][label]["total_pairs_ds"] == 0 and gt_pools[label]:
            gt_only_fallback[label] = {
                "note": "DexScreener returned 0 pairs for discovered tokens; showing GeckoTerminal Stage-1 pools",
                "pool_count": len(gt_pools[label]),
                "sample_pools": gt_pools[label][:15],
            }

    out = {
        "script": "research/defi/scripts/squad1/03_dislocation_scanner.py",
        "started_utc": started_utc,
        "finished_utc": datetime.now(timezone.utc).isoformat(),
        "snapshot_timestamps_utc": [s["utc"] for s in snapshots],
        "snapshot_interval_s": interval_s,
        "gt_discovery_stats": gt_stats,
        "chain_persistence_summary": chain_persistence,
        "gt_only_fallback": gt_only_fallback,
        "top_persistent_opportunities": persistence_records[:120],
    }

    p = RAW_DIR / "dislocation_persistence_scan.json"
    p.write_text(json.dumps(out, indent=2))
    print(f"\nSaved {p} ({p.stat().st_size} bytes)")

    print("\n=== PER-CHAIN DISLOCATION & PERSISTENCE SUMMARY (30-500 bps, Liq>=$10k, Vol24h>=$500) ===")
    print(f"{'Chain':<11} {'DS Pairs':>8} {'CleanMulti':>10} {'T0>=30bps':>10} {'+20s':>6} {'+40s':>6} {'+60s':>6} {'SameQ+60s':>10} {'Moved':>6} {'Traps(>500)':>11}")
    print("-" * 98)
    for label, _, _ in TARGET_CHAINS:
        cp = chain_persistence[label]
        s0 = cp["t0_summary"]
        print(
            f"{label:<11} {s0['total_pairs_ds']:>8} {s0['multi_pool_tokens_clean']:>10} "
            f"{cp['t0_clean_pairs_30_500bps']:>10} {cp['persisted_20s']:>6} {cp['persisted_40s']:>6} "
            f"{cp['persisted_60s']:>6} {cp['same_quote_persisted_60s']:>10} {cp['price_moved_count']:>6} "
            f"{s0['traps_extreme_gt500_bps']:>11}"
        )

    print("\n=== TOP 25 CANDIDATE PERSISTENT DISLOCATIONS (Non-Extreme, Sorted by Same-Quote & Persistence) ===")
    shown = 0
    for r in persistence_records:
        if r["suspect_extreme_gt500"]:
            continue
        bp = r["buy_pool"]
        sp = r["sell_pool"]
        sq = "SAME-Q" if r["same_quote"] else "X-Q   "
        mv = "MOVED" if r["price_moved_during_60s"] else "FLAT "
        traj = "/".join(str(x) if x is not None else "<20" for x in r["bps_trajectory_0_20_40_60s"])
        print(
            f"  [{r['chain']:<9}] {r['base_sym'][:10]:<10} {sq} {mv} bps=[{traj:<26}] "
            f"BUY:{bp['dex_id'][:12]}({bp['quote_sym']},liq=${bp['liq_usd']/1e3:.0f}k,v24=${bp['vol_24h']/1e3:.0f}k) -> "
            f"SELL:{sp['dex_id'][:12]}({sp['quote_sym']},liq=${sp['liq_usd']/1e3:.0f}k,v24=${sp['vol_24h']/1e3:.0f}k)"
        )
        shown += 1
        if shown >= 25:
            break

if __name__ == "__main__":
    main()
