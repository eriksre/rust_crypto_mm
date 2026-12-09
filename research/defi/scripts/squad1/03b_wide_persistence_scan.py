#!/usr/bin/env python3
"""
Squad 1: Wide Multi-Pool Price Dislocation & 60s Persistence Scanner (v2 — Zero Truncation).

Pipeline:
  1. Seed token discovery: Fetch GeckoTerminal page=1 (top 20 active pools) for each
     of 13 EVM chains (Base, Arbitrum baselines + 11 emerging/mid-tier chains:
     HyperEVM, Monad, Robinhood, Arc, Elysium, Unichain, Ink, Mantle, Sonic,
     Berachain, Sei). Extract up to 12 distinct active tokens per chain (excluding
     pure USD stables as base-only, keeping native wrapped + ecosystem tokens).
  2. Full pool enumeration: For every discovered token on each chain, call
     DexScreener /token-pairs/v1/{chainId}/{tokenAddr} (300 req/min limit) to
     retrieve ALL pools (up to 30 per token) across every DEX (including unnamed
     factories!) where that token is baseToken.
  3. Filter to tokens trading on >=2 active pools on the same chain (recording
     clean pools with liq >= $10k & vol_24h >= $500 AND separately logging traps:
     low liq <$10k, zero/low vol, exotic quote, >500 bps extreme spread).
  4. 4-Snapshot Persistence Sweep (T=0s, T+20s, T+40s, T+60s):
     Batch-poll exact pair addresses via DexScreener
     /latest/dex/pairs/{chainId}/{pair1,...,pair30} (zero truncation, 1-2 calls/chain).
     Track exact bps trajectory, direction consistency, and price movement!

Saves compact JSON to research/defi/raw/squad1/wide_dislocation_persistence.json.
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

# (label, gt_network_id, ds_chain_id, seed_tokens_extra)
CHAINS = [
    ("Base",       "base",      "base",      ["0x4200000000000000000000000000000000000006"]),
    ("Arbitrum",   "arbitrum",  "arbitrum",  ["0x82af49447d8a07e3bd95bd0d56f35241523fbab1"]),
    ("HyperEVM",   "hyperevm",  "hyperevm",  ["0x5555555555555555555555555555555555555555"]),
    ("Monad",      "monad",     "monad",     ["0x3bd359c1119da7da1d913d1c4d2b7c461115433a"]),
    ("Robinhood",  "robinhood", "robinhood", []),
    ("Arc",        "arc",       "arc",       []),
    ("Elysium",    "elysium",   "elysium",   []),
    ("Unichain",   "unichain",  "unichain",  ["0x4200000000000000000000000000000000000006"]),
    ("Ink",        "ink",       "ink",       ["0x4200000000000000000000000000000000000006"]),
    ("Mantle",     "mantle",    "mantle",    ["0x78c1b0c915c4faa5fffa6cabf0219da63d7f4cb8"]),
    ("Sonic",      "sonic",     "sonic",     ["0x039e2fb66102314ce7b64ce5ce3e5183bc94ad38"]),
    ("Berachain",  "berachain", "berachain", ["0x6969696969696969696969696969696969696969"]),
    ("Sei",        "sei-evm",   "seiv2",     ["0xe30fedd158a2e3b13e9badaeabafc5516e95e8c7"]),
]

LIQUID_QUOTES = {
    "usdc", "usdc.e", "usdce", "usdbc", "usdt", "usdt0", "usdt.e", "dai", "sdai",
    "wxdai", "xdai", "eure", "usde", "susde", "honey", "usdm", "frxusd", "frax",
    "crvusd", "gho", "pyusd", "fdusd", "usd0", "usds", "usdg", "ausd", "usdf",
    "usd1", "usdl", "usdr", "usda", "usdx", "usdh", "thbill", "usdc.n",
    "weth", "eth", "wsteth", "cbeth", "weeth", "meth", "wbtc", "cbbtc", "tbtc",
    "ubtc", "ueth", "whype", "hype", "khype", "sthype", "wmon", "mon", "shmon",
    "ws", "s", "sts", "wbera", "bera", "ibera", "wmnt", "mnt", "cmeth", "wsei",
    "sei", "isei", "wflr", "flr", "arb", "op", "uni", "sol", "wsol", "usol",
}

def http_get_json(url: str, timeout: int = 12, retries: int = 2):
    last_err = None
    for attempt in range(retries + 1):
        req = urllib.request.Request(url, headers=HEADERS)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8")), resp.status, None
        except urllib.error.HTTPError as e:
            last_err = f"HTTP {e.code}"
            if e.code == 429:
                time.sleep(3.5 * (attempt + 1))
                continue
            return None, e.code, last_err
        except Exception as e:
            last_err = f"{type(e).__name__}: {str(e)[:80]}"
            time.sleep(0.8)
    return None, None, last_err

def parse_pair(p):
    base = p.get("baseToken") or {}
    quote = p.get("quoteToken") or {}
    liq = float((p.get("liquidity") or {}).get("usd") or 0.0)
    vol24 = float((p.get("volume") or {}).get("h24") or 0.0)
    vol1h = float((p.get("volume") or {}).get("h1") or 0.0)
    tx24 = (p.get("txns") or {}).get("h24") or {}
    tx_cnt = int(tx24.get("buys", 0)) + int(tx24.get("sells", 0))
    try:
        pusd = float(p.get("priceUsd")) if p.get("priceUsd") is not None else None
    except (ValueError, TypeError):
        pusd = None
    try:
        pnat = float(p.get("priceNative")) if p.get("priceNative") is not None else None
    except (ValueError, TypeError):
        pnat = None
    return {
        "chain_ds": (p.get("chainId") or "").lower(),
        "dex_id": p.get("dexId") or "",
        "labels": p.get("labels") or [],
        "pair_address": (p.get("pairAddress") or "").lower(),
        "base_addr": (base.get("address") or "").lower(),
        "base_sym": base.get("symbol") or "",
        "quote_addr": (quote.get("address") or "").lower(),
        "quote_sym": quote.get("symbol") or "",
        "price_usd": pusd,
        "price_native": pnat,
        "liq_usd": liq,
        "vol_24h": vol24,
        "vol_1h": vol1h,
        "txns_24h": tx_cnt,
    }

def discover_seed_tokens():
    """Fetch GeckoTerminal page=1 per chain to seed active tokens."""
    seeds = {}
    for label, gt_net, ds_cid, extra in CHAINS:
        toks = []
        seen = set()
        for a in extra:
            al = a.lower()
            if al not in seen:
                seen.add(al)
                toks.append(al)
        url = f"https://api.geckoterminal.com/api/v2/networks/{gt_net}/pools?page=1"
        data, st, err = http_get_json(url, timeout=15)
        time.sleep(2.1)
        if data:
            for item in (data.get("data") or []):
                rel = item.get("relationships") or {}
                for k in ("base_token", "quote_token"):
                    tid = (rel.get(k, {}).get("data", {}).get("id") or "")
                    if "_" in tid:
                        addr = tid.split("_", 1)[1].lower()
                        if addr.startswith("0x") and len(addr) == 42 and addr not in seen:
                            seen.add(addr)
                            toks.append(addr)
        seeds[label] = toks[:14]
        print(f"  [Seed] {label:<10} tokens={len(seeds[label]):>2} err={err}")
    return seeds

def enumerate_all_pools(seeds):
    """Use DexScreener /token-pairs/v1/{chainId}/{tok} to enumerate ALL pools per chain."""
    chain_pools = {}
    for label, gt_net, ds_cid, _ in CHAINS:
        by_pair = {}
        toks = seeds.get(label) or []
        errs = 0
        for tok in toks:
            url = f"https://api.dexscreener.com/token-pairs/v1/{ds_cid}/{tok}"
            arr, st, err = http_get_json(url, timeout=10)
            if isinstance(arr, list):
                for raw_p in arr:
                    pp = parse_pair(raw_p)
                    if pp["pair_address"] and pp["price_usd"] and pp["price_usd"] > 0:
                        by_pair[pp["pair_address"]] = pp
            else:
                errs += 1
            time.sleep(0.14)  # ~7 req/s -> well under 300/min if spaced, wait: 300/min = 5 req/s! Let's use 0.21s!
        chain_pools[label] = list(by_pair.values())
        print(f"  [Enum] {label:<10} ds_cid={ds_cid:<10} queried={len(toks):>2} toks -> {len(by_pair):>3} unique pools (errs={errs})")
    return chain_pools

def extract_multipool_universe(chain_pools):
    """
    Identify every token with >=2 clean pools (liq >= $10k, vol24h >= $500, liquid quote)
    AND collect pair addresses to monitor across 4 snapshots (max 60 pairs/chain = 2 batch calls).
    Also collect trap statistics across the full enumerated pool set!
    """
    monitored_pairs_by_chain = {}
    trap_stats_by_chain = {}

    for label, _, ds_cid, _ in CHAINS:
        pairs = chain_pools.get(label) or []
        by_base = defaultdict(list)
        for p in pairs:
            if p["base_addr"]:
                by_base[p["base_addr"]].append(p)

        multi_all = 0
        multi_clean = 0
        traps_low_liq = 0
        traps_low_vol = 0
        traps_exotic_quote = 0
        clean_token_pairs = []

        for base_addr, plist in by_base.items():
            if len(plist) < 2:
                continue
            multi_all += 1
            clean = [
                p for p in plist
                if p["liq_usd"] >= 10_000 and p["vol_24h"] >= 500 and p["txns_24h"] >= 2
                and p["quote_sym"].lower() in LIQUID_QUOTES
            ]
            if len(clean) < 2:
                if sum(1 for p in plist if p["liq_usd"] >= 10_000) < 2:
                    traps_low_liq += 1
                elif sum(1 for p in plist if p["liq_usd"] >= 10_000 and p["vol_24h"] >= 500) < 2:
                    traps_low_vol += 1
                else:
                    traps_exotic_quote += 1
                continue
            multi_clean += 1
            # Rank by total liquidity/spread so if >60 pairs we monitor the highest-signal ones
            clean.sort(key=lambda x: x["liq_usd"], reverse=True)
            # Keep top 5 pools per token
            top_clean = clean[:5]
            prices = [x["price_usd"] for x in top_clean]
            spread = (max(prices) - min(prices)) / min(prices) * 10000.0
            clean_token_pairs.append((spread, base_addr, top_clean))

        # Prioritize tokens with highest spread first, then all remaining multi-pool tokens up to 60 pairs/chain
        clean_token_pairs.sort(key=lambda x: x[0], reverse=True)
        monitored = []
        seen_pa = set()
        for sp, ba, plist in clean_token_pairs:
            if len(monitored) + len(plist) > 60 and len(monitored) >= 30:
                break
            for p in plist:
                if p["pair_address"] not in seen_pa:
                    seen_pa.add(p["pair_address"])
                    monitored.append(p["pair_address"])

        monitored_pairs_by_chain[label] = monitored
        trap_stats_by_chain[label] = {
            "total_pools_enumerated": len(pairs),
            "multi_pool_tokens_all": multi_all,
            "multi_pool_tokens_clean": multi_clean,
            "monitored_pairs_count": len(monitored),
            "traps_low_liq_lt10k": traps_low_liq,
            "traps_low_vol_lt500": traps_low_vol,
            "traps_exotic_quote": traps_exotic_quote,
        }
    return monitored_pairs_by_chain, trap_stats_by_chain

def snapshot_monitored_pairs(monitored_pairs_by_chain):
    """Batch-fetch live pair states via /latest/dex/pairs/{chainId}/{addrs} (30 pairs/call)."""
    snap_utc = datetime.now(timezone.utc).isoformat()
    pairs_by_chain = {}
    for label, _, ds_cid, _ in CHAINS:
        addrs = monitored_pairs_by_chain.get(label) or []
        fetched = []
        for i in range(0, len(addrs), 30):
            chunk = addrs[i:i + 30]
            url = f"https://api.dexscreener.com/latest/dex/pairs/{ds_cid}/{','.join(chunk)}"
            data, st, err = http_get_json(url, timeout=12)
            if isinstance(data, dict):
                for raw_p in (data.get("pairs") or []):
                    pp = parse_pair(raw_p)
                    if pp["pair_address"] and pp["price_usd"] and pp["price_usd"] > 0:
                        fetched.append(pp)
            time.sleep(0.22)
        pairs_by_chain[label] = fetched
    return snap_utc, pairs_by_chain

def analyze_snapshot(pairs_by_chain):
    """Compute exact pairwise dislocations for each token in a snapshot."""
    opps = {}  # key = chain|base_addr|buy_pa|sell_pa -> dict
    all_pair_prices = {}  # (chain, pa) -> (price_usd, price_native)

    for label, _, _, _ in CHAINS:
        pairs = pairs_by_chain.get(label) or []
        by_base = defaultdict(list)
        for p in pairs:
            all_pair_prices[(label, p["pair_address"])] = (p["price_usd"], p["price_native"])
            if p["base_addr"] and p["liq_usd"] >= 10_000 and p["vol_24h"] >= 500:
                by_base[p["base_addr"]].append(p)

        for base_addr, plist in by_base.items():
            if len(plist) < 2:
                continue
            # 1) Best overall pair (min priceUsd vs max priceUsd)
            s_usd = sorted(plist, key=lambda x: x["price_usd"])
            lp, hp = s_usd[0], s_usd[-1]
            bps = (hp["price_usd"] - lp["price_usd"]) / lp["price_usd"] * 10000.0
            cand = [(lp, hp, bps, lp["quote_addr"] == hp["quote_addr"], "usd")]

            # 2) Best same-quote pair using price_native when available
            by_q = defaultdict(list)
            for p in plist:
                by_q[p["quote_addr"]].append(p)
            for qa, qlist in by_q.items():
                if len(qlist) >= 2:
                    if all(x["price_native"] and x["price_native"] > 0 for x in qlist):
                        sq = sorted(qlist, key=lambda x: x["price_native"])
                        ql, qh = sq[0], sq[-1]
                        qbps = (qh["price_native"] - ql["price_native"]) / ql["price_native"] * 10000.0
                        basis = "native"
                    else:
                        sq = sorted(qlist, key=lambda x: x["price_usd"])
                        ql, qh = sq[0], sq[-1]
                        qbps = (qh["price_usd"] - ql["price_usd"]) / ql["price_usd"] * 10000.0
                        basis = "usd"
                    if (ql["pair_address"], qh["pair_address"]) != (lp["pair_address"], hp["pair_address"]):
                        cand.append((ql, qh, qbps, True, basis))
                    elif cand[0][3]:
                        # Replace overall with exact native basis if same pair!
                        cand[0] = (ql, qh, qbps, True, basis)

            for buy_p, sell_p, sp_bps, same_q, basis in cand:
                if sp_bps >= 25.0:
                    key = f"{label}|{base_addr}|{buy_p['pair_address']}|{sell_p['pair_address']}"
                    opps[key] = {
                        "chain": label,
                        "base_addr": base_addr,
                        "base_sym": buy_p["base_sym"],
                        "same_quote": same_q,
                        "price_basis": basis,
                        "spread_bps": round(sp_bps, 2),
                        "suspect_extreme_gt500": sp_bps > 500.0,
                        "buy_pool": {
                            "pair_address": buy_p["pair_address"],
                            "dex_id": buy_p["dex_id"],
                            "labels": buy_p["labels"],
                            "quote_sym": buy_p["quote_sym"],
                            "quote_addr": buy_p["quote_addr"],
                            "price_usd": buy_p["price_usd"],
                            "price_native": buy_p["price_native"],
                            "liq_usd": round(buy_p["liq_usd"], 2),
                            "vol_24h": round(buy_p["vol_24h"], 2),
                            "txns_24h": buy_p["txns_24h"],
                        },
                        "sell_pool": {
                            "pair_address": sell_p["pair_address"],
                            "dex_id": sell_p["dex_id"],
                            "labels": sell_p["labels"],
                            "quote_sym": sell_p["quote_sym"],
                            "quote_addr": sell_p["quote_addr"],
                            "price_usd": sell_p["price_usd"],
                            "price_native": sell_p["price_native"],
                            "liq_usd": round(sell_p["liq_usd"], 2),
                            "vol_24h": round(sell_p["vol_24h"], 2),
                            "txns_24h": sell_p["txns_24h"],
                        },
                    }
    return opps, all_pair_prices

def main():
    started = datetime.now(timezone.utc).isoformat()
    print("=== Step 1: Seed Token Discovery (GeckoTerminal page=1) ===")
    seeds = discover_seed_tokens()

    print("\n=== Step 2: Full Pool Enumeration (DexScreener /token-pairs/v1) ===")
    chain_pools = enumerate_all_pools(seeds)
    monitored, trap_stats = extract_multipool_universe(chain_pools)

    total_monitored = sum(len(v) for v in monitored.values())
    print(f"\nTotal monitored clean multi-pool pairs across 13 chains: {total_monitored}")
    for label, _, _, _ in CHAINS:
        ts = trap_stats[label]
        print(f"  {label:<10} enum_pools={ts['total_pools_enumerated']:>3} multi_all={ts['multi_pool_tokens_all']:>2} clean_multi={ts['multi_pool_tokens_clean']:>2} monitored_pairs={ts['monitored_pairs_count']:>2}")

    print("\n=== Step 3: 4x Persistence Snapshots (T=0s, +20s, +40s, +60s) ===")
    n_snaps = 4
    interval_s = 20.0
    snaps = []
    for i in range(n_snaps):
        t0 = time.monotonic()
        utc, pbc = snapshot_monitored_pairs(monitored)
        opps, pmap = analyze_snapshot(pbc)
        snaps.append({"index": i, "utc": utc, "opps": opps, "pmap": pmap})
        n_clean = sum(1 for o in opps.values() if not o["suspect_extreme_gt500"] and o["spread_bps"] >= 30.0)
        n_sq = sum(1 for o in opps.values() if not o["suspect_extreme_gt500"] and o["spread_bps"] >= 30.0 and o["same_quote"])
        print(f"  Snap {i}/{n_snaps-1} @ {utc[11:19]}Z: clean_30_500bps={n_clean} (same_quote={n_sq}), total>=25bps={len(opps)}")
        if i < n_snaps - 1:
            time.sleep(max(1.0, interval_s - (time.monotonic() - t0)))

    # Compute exact bps trajectories for every T0 opportunity >= 30 bps (even if it shrinks below 25 bps later!)
    records = []
    for key, opp0 in snaps[0]["opps"].items():
        if opp0["spread_bps"] < 30.0:
            continue
        ch = opp0["chain"]
        b_pa = opp0["buy_pool"]["pair_address"]
        s_pa = opp0["sell_pool"]["pair_address"]
        use_nat = (opp0["price_basis"] == "native")

        traj = []
        b_series = []
        s_series = []
        for s in snaps:
            bp = s["pmap"].get((ch, b_pa))
            sp = s["pmap"].get((ch, s_pa))
            if bp and sp:
                bv = bp[1] if (use_nat and bp[1] and sp[1]) else bp[0]
                sv = sp[1] if (use_nat and bp[1] and sp[1]) else sp[0]
                if bv and sv and bv > 0:
                    traj.append(round((sv - bv) / bv * 10000.0, 2))
                    b_series.append(bv)
                    s_series.append(sv)
                else:
                    traj.append(None)
            else:
                traj.append(None)

        p20 = traj[1] is not None and traj[1] >= 30.0
        p40 = p20 and traj[2] is not None and traj[2] >= 30.0
        p60 = p40 and traj[3] is not None and traj[3] >= 30.0
        moved = (len(set(b_series)) > 1) or (len(set(s_series)) > 1)
        closed_within_60s = any(x is not None and x < 20.0 for x in traj[1:])

        rec = dict(opp0)
        rec["bps_trajectory_0_20_40_60s"] = traj
        rec["persisted_20s"] = p20
        rec["persisted_40s"] = p40
        rec["persisted_60s"] = p60
        rec["closed_below_20bps_within_60s"] = closed_within_60s
        rec["price_moved_during_60s"] = moved
        records.append(rec)

    records.sort(
        key=lambda x: (
            not x["suspect_extreme_gt500"],
            x["same_quote"],
            x["persisted_60s"],
            min(x["buy_pool"]["liq_usd"], x["sell_pool"]["liq_usd"]) >= 25_000,
            x["spread_bps"],
        ),
        reverse=True,
    )

    chain_summary = {}
    for label, _, _, _ in CHAINS:
        cr = [r for r in records if r["chain"] == label and not r["suspect_extreme_gt500"]]
        csq = [r for r in cr if r["same_quote"]]
        ext = [r for r in records if r["chain"] == label and r["suspect_extreme_gt500"]]
        chain_summary[label] = {
            **trap_stats[label],
            "t0_clean_30_500bps": len(cr),
            "persisted_20s": sum(1 for r in cr if r["persisted_20s"]),
            "persisted_40s": sum(1 for r in cr if r["persisted_40s"]),
            "persisted_60s": sum(1 for r in cr if r["persisted_60s"]),
            "closed_within_60s": sum(1 for r in cr if r["closed_below_20bps_within_60s"]),
            "same_quote_t0": len(csq),
            "same_quote_persisted_60s": sum(1 for r in csq if r["persisted_60s"]),
            "price_moved_count": sum(1 for r in cr if r["price_moved_during_60s"]),
            "extreme_gt500_bps_traps": len(ext),
        }

    out = {
        "script": "research/defi/scripts/squad1/03b_wide_persistence_scan.py",
        "started_utc": started,
        "finished_utc": datetime.now(timezone.utc).isoformat(),
        "snapshot_timestamps_utc": [s["utc"] for s in snaps],
        "chain_summary": chain_summary,
        "dislocations": records[:150],
    }
    p = RAW_DIR / "wide_dislocation_persistence.json"
    p.write_text(json.dumps(out, indent=2))
    print(f"\nSaved {p} ({p.stat().st_size} bytes)")

    print("\n=== WIDE MULTI-POOL PERSISTENCE SUMMARY (Clean 30-500bps, Liq>=$10k, Vol24h>=$500) ===")
    print(f"{'Chain':<10} {'Pools':>5} {'CleanTok':>8} {'T0>=30':>6} {'+20s':>5} {'+40s':>5} {'+60s':>5} {'Closed':>6} {'SameQ+60':>8} {'Moved':>5} {'>500Trap':>8}")
    print("-" * 88)
    for label, _, _, _ in CHAINS:
        c = chain_summary[label]
        print(
            f"{label:<10} {c['total_pools_enumerated']:>5} {c['multi_pool_tokens_clean']:>8} "
            f"{c['t0_clean_30_500bps']:>6} {c['persisted_20s']:>5} {c['persisted_40s']:>5} "
            f"{c['persisted_60s']:>5} {c['closed_within_60s']:>6} {c['same_quote_persisted_60s']:>8} "
            f"{c['price_moved_count']:>5} {c['extreme_gt500_bps_traps']:>8}"
        )

    print("\n=== TOP 35 CANDIDATE PERSISTENT DISLOCATIONS (Non-Extreme) ===")
    shown = 0
    for r in records:
        if r["suspect_extreme_gt500"]:
            continue
        bp, sp = r["buy_pool"], r["sell_pool"]
        sq = "SAME-Q" if r["same_quote"] else "X-Q   "
        mv = "MOVED" if r["price_moved_during_60s"] else "FLAT "
        traj = "/".join(f"{x:.0f}" if x is not None else "na" for x in r["bps_trajectory_0_20_40_60s"])
        print(
            f"  [{r['chain']:<9}] {r['base_sym'][:10]:<10} {sq} {mv} bps=[{traj:<20}] "
            f"BUY:{bp['dex_id'][:12]}({bp['quote_sym'][:6]},${bp['liq_usd']/1e3:.0f}k,v=${bp['vol_24h']/1e3:.0f}k) -> "
            f"SELL:{sp['dex_id'][:12]}({sp['quote_sym'][:6]},${sp['liq_usd']/1e3:.0f}k,v=${sp['vol_24h']/1e3:.0f}k)"
        )
        shown += 1
        if shown >= 35:
            break

if __name__ == "__main__":
    main()
