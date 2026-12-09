#!/usr/bin/env python3
"""
Squad 1: Live Chain & DEX Protocol Census from DeFiLlama public APIs.
Read-only queries to:
  - https://api.llama.fi/v2/chains
  - https://api.llama.fi/overview/dexs?excludeTotalDataChart=true&excludeTotalDataChartBreakdown=true
  - https://api.llama.fi/protocols
Outputs compact raw JSON artifacts under research/defi/raw/squad1/.
"""

import json
import os
import sys
import time
import urllib.request
import urllib.error
from datetime import datetime, timezone
from pathlib import Path

RAW_DIR = Path("research/defi/raw/squad1")
RAW_DIR.mkdir(parents=True, exist_ok=True)

HEADERS = {
    "User-Agent": "rust-crypto-mm-research/1.0 (read-only)",
    "Accept": "application/json",
}

def fetch_json(url: str, timeout: int = 30):
    req = urllib.request.Request(url, headers=HEADERS)
    t0 = time.monotonic()
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read()
        elapsed_ms = round((time.monotonic() - t0) * 1000, 1)
        data = json.loads(raw.decode("utf-8"))
        return data, {
            "url": url,
            "status": resp.status,
            "bytes": len(raw),
            "elapsed_ms": elapsed_ms,
            "fetched_utc": datetime.now(timezone.utc).isoformat(),
        }

def main():
    meta = {
        "script": "research/defi/scripts/squad1/01_defillama_census.py",
        "started_utc": datetime.now(timezone.utc).isoformat(),
        "endpoints": [],
    }

    print("[1/3] Fetching /v2/chains ...")
    chains_data, m1 = fetch_json("https://api.llama.fi/v2/chains")
    meta["endpoints"].append(m1)
    print(f"  got {len(chains_data)} chains ({m1['bytes']} bytes, {m1['elapsed_ms']} ms)")

    print("[2/3] Fetching /overview/dexs ...")
    dexs_data, m2 = fetch_json(
        "https://api.llama.fi/overview/dexs?excludeTotalDataChart=true&excludeTotalDataChartBreakdown=true"
    )
    meta["endpoints"].append(m2)
    dex_protocols = dexs_data.get("protocols", [])
    print(f"  got {len(dex_protocols)} DEX protocols ({m2['bytes']} bytes, {m2['elapsed_ms']} ms)")

    print("[3/3] Fetching /protocols ...")
    protocols_data, m3 = fetch_json("https://api.llama.fi/protocols")
    meta["endpoints"].append(m3)
    print(f"  got {len(protocols_data)} total protocols ({m3['bytes']} bytes, {m3['elapsed_ms']} ms)")

    # Map protocol slug/name -> /protocols metadata (listedAt, tvl, chainTvls, category, description)
    proto_by_name = {}
    proto_by_slug = {}
    for p in protocols_data:
        name = (p.get("name") or "").lower()
        slug = (p.get("slug") or "").lower()
        if name:
            proto_by_name[name] = p
        if slug:
            proto_by_slug[slug] = p

    # Aggregate DEX volume per chain from overview/dexs breakdown24h or per-chain breakdown
    # overview/dexs protocols have: name, displayName, slug, chains, total24h, total7d, total30d, change_1d, change_7d, breakdown24h
    chain_dex_agg = {}
    def get_chain_agg(c):
        if c not in chain_dex_agg:
            chain_dex_agg[c] = {
                "dex_vol_24h": 0.0,
                "dex_vol_7d_approx": 0.0,
                "dex_protocols": [],
            }
        return chain_dex_agg[c]

    for dp in dex_protocols:
        b24 = dp.get("breakdown24h") or {}
        name = dp.get("displayName") or dp.get("name")
        slug = dp.get("slug") or ""
        t24 = dp.get("total24h") or 0.0
        t7 = dp.get("total7d") or 0.0
        if isinstance(b24, dict) and b24:
            for ch_key, sub in b24.items():
                if isinstance(sub, dict):
                    vol = sum(v for v in sub.values() if isinstance(v, (int, float)))
                elif isinstance(sub, (int, float)):
                    vol = float(sub)
                else:
                    vol = 0.0
                if vol > 0:
                    agg = get_chain_agg(ch_key.lower())
                    agg["dex_vol_24h"] += vol
                    agg["dex_protocols"].append({
                        "name": name,
                        "slug": slug,
                        "vol_24h": round(vol, 2),
                        "total7d_all_chains": round(t7, 2) if t7 else None,
                    })
        else:
            # Fallback if single-chain protocol without breakdown24h
            chs = dp.get("chains") or []
            if len(chs) == 1 and t24 and t24 > 0:
                agg = get_chain_agg(chs[0].lower())
                agg["dex_vol_24h"] += t24
                agg["dex_protocols"].append({
                    "name": name,
                    "slug": slug,
                    "vol_24h": round(t24, 2),
                    "total7d_all_chains": round(t7, 2) if t7 else None,
                })

    # Build chain table: focus on EVM chains (chainId is not None, or known EVM names)
    known_evm_names = {
        "ethereum", "arbitrum", "base", "optimism", "op mainnet", "polygon", "bsc",
        "avalanche", "linea", "scroll", "mantle", "sonic", "berachain", "unichain",
        "ink", "sei", "mode", "monad", "megaeth", "world chain", "soneium", "hyperevm",
        "hyperliquid l1", "blast", "zksync era", "taiko", "gnosis", "celo", "fantom",
        "metis", "manta", "fraxtal", "abstract", "plume", "plume mainnet", "katana",
        "plasma", "hemi", "bob", "corn", "swellchain", "lisk", "zircuit", "flare",
        "cronos", "kava", "rootstock", "core", "bitlayer", "merlin", "b2", "sei",
        "ronin", "apechain", "story", "movement", "berachain", "lens", "katana",
        "monad", "plasma", "hyperliquid", "tac", "etherlink", "peaq", "kaia",
    }

    chain_key_aliases = {
        "hyperliquid l1": "hyperliquid",
        "robinhood chain": "robinhood",
        "avalanche": "avax",
        "op mainnet": "optimism",
        "gnosis": "xdai",
        "zksync era": "era",
        "x layer": "xlayer",
        "bot chain": "bot",
        "pulsechain": "pulse",
        "world chain": "wc",
    }

    evm_chains = []
    all_chains_summary = []
    for c in chains_data:
        name = c.get("name") or ""
        tvl = float(c.get("tvl") or 0.0)
        chain_id = c.get("chainId")
        # Normalize chainId
        is_evm = (chain_id is not None and str(chain_id).isdigit()) or (name.lower() in known_evm_names)
        # Match DEX volume (try exact lowercase, explicit aliases, and string normalizations)
        c_key = name.lower()
        agg = chain_dex_agg.get(c_key)
        if not agg and c_key in chain_key_aliases:
            agg = chain_dex_agg.get(chain_key_aliases[c_key])
        if not agg:
            for alias in [c_key.replace(" ", ""), c_key.replace(" ", "-"), c_key.replace(" mainnet", "")]:
                if alias in chain_dex_agg:
                    agg = chain_dex_agg[alias]
                    break
        vol_24h = round(agg["dex_vol_24h"], 2) if agg else 0.0
        dex_list = sorted(agg["dex_protocols"], key=lambda x: x["vol_24h"], reverse=True) if agg else []

        entry = {
            "name": name,
            "chainId": int(chain_id) if (chain_id is not None and str(chain_id).isdigit()) else chain_id,
            "tokenSymbol": c.get("tokenSymbol"),
            "gecko_id": c.get("gecko_id"),
            "is_evm": is_evm,
            "tvl_usd": round(tvl, 2),
            "dex_vol_24h_usd": vol_24h,
            "vol_to_tvl": round(vol_24h / tvl, 4) if tvl > 0 else None,
            "active_dex_count": len(dex_list),
            "top_dexes": dex_list[:8],
        }
        all_chains_summary.append(entry)
        if is_evm and (tvl >= 1_000_000 or vol_24h >= 100_000):
            evm_chains.append(entry)

    evm_chains.sort(key=lambda x: x["tvl_usd"], reverse=True)

    # Also check keys in chain_dex_agg that didn't match /v2/chains cleanly (e.g. "hyperliquid", "op mainnet", etc.)
    matched_names = {c["name"].lower() for c in chains_data}
    unmatched_dex_chains = []
    for k, v in chain_dex_agg.items():
        if k not in matched_names and v["dex_vol_24h"] > 500_000:
            unmatched_dex_chains.append({
                "dex_chain_key": k,
                "dex_vol_24h_usd": round(v["dex_vol_24h"], 2),
                "active_dex_count": len(v["dex_protocols"]),
                "top_dexes": sorted(v["dex_protocols"], key=lambda x: x["vol_24h"], reverse=True)[:5],
            })
    unmatched_dex_chains.sort(key=lambda x: x["dex_vol_24h_usd"], reverse=True)

    # Identify emerging / mid-tier sweet spot ($5M - $2B TVL) + newly launched / non-standard DEX protocols
    now_ts = int(time.time())
    one_year_ago = now_ts - 365 * 86400
    six_months_ago = now_ts - 180 * 86400

    target_chain_names = {
        c["name"].lower() for c in evm_chains
        if (5_000_000 <= c["tvl_usd"] <= 3_000_000_000) or c["name"].lower() in {
            "hyperevm", "hyperliquid l1", "sonic", "unichain", "berachain", "ink",
            "linea", "scroll", "mantle", "sei", "mode", "monad", "megaeth",
            "world chain", "soneium", "abstract", "katana", "plasma", "plume mainnet",
            "hemi", "taiko", "fraxtal", "bob", "flare", "swellchain", "base", "arbitrum"
        }
    }

    interesting_dexes = []
    nonstandard_keywords = [
        "algebra", "liquidity book", "bin", "solidly", "ve(3,3)", "ve33", "velodrome",
        "aerodrome", "curve", "stableswap", "cryptoswap", "balancer", "weighted",
        "gyro", "maverick", "ambient", "croc", "clob", "orderbook", "order book",
        "dlmm", "meteora", "izumi", "dodo", "pmm", "rfq", "hook", "v4", "kodiak",
        "shadow", "bex", "concentrated", "dynamic fee", "integral", "swapx", "ramses",
        "thena", "pharaoh", "nile", "lynex", "blackhole", "euler", "ekubo", "fluid",
        "kittenswap", "hyperswap", "prjx", "project x", "gliquid", "laminar"
    ]

    for dp in dex_protocols:
        t24 = dp.get("total24h") or 0.0
        t7 = dp.get("total7d") or 0.0
        chs = dp.get("chains") or []
        chs_lower = [x.lower() for x in chs]
        if not any(x in target_chain_names for x in chs_lower):
            continue
        if t24 < 50_000 and (t7 or 0) < 300_000:
            continue

        slug = (dp.get("slug") or "").lower()
        name = dp.get("displayName") or dp.get("name") or ""
        pmeta = proto_by_slug.get(slug) or proto_by_name.get(name.lower()) or {}
        listed_at = pmeta.get("listedAt")
        tvl = pmeta.get("tvl")
        desc = (pmeta.get("description") or "")[:240]
        cat = pmeta.get("category") or dp.get("category") or ""
        haystack = f"{name} {slug} {desc} {cat} {dp.get('methodology', '')}".lower()
        matched_kw = [kw for kw in nonstandard_keywords if kw in haystack]

        is_recent = isinstance(listed_at, (int, float)) and listed_at >= one_year_ago
        interesting_dexes.append({
            "name": name,
            "slug": slug,
            "category": cat,
            "chains": chs[:10],
            "chain_count": len(chs),
            "tvl_usd": round(tvl, 2) if isinstance(tvl, (int, float)) else None,
            "vol_24h_usd": round(t24, 2),
            "vol_7d_usd": round(t7, 2) if isinstance(t7, (int, float)) else None,
            "change_1d": dp.get("change_1d"),
            "change_7d": dp.get("change_7d"),
            "listed_at_utc": datetime.fromtimestamp(listed_at, timezone.utc).strftime("%Y-%m-%d") if isinstance(listed_at, (int, float)) else None,
            "is_recent_12m": is_recent,
            "amm_keywords": matched_kw,
            "description": desc,
        })

    interesting_dexes.sort(key=lambda x: x["vol_24h_usd"], reverse=True)

    chains_out = {
        "meta": meta,
        "total_chains_returned": len(chains_data),
        "evm_chains_count": len(evm_chains),
        "evm_chains": evm_chains,
        "unmatched_dex_chains_gt500k": unmatched_dex_chains,
    }
    dexes_out = {
        "meta": meta,
        "total_dex_protocols_returned": len(dex_protocols),
        "filtered_count": len(interesting_dexes),
        "dex_protocols": interesting_dexes[:250],
    }

    p_chains = RAW_DIR / "defillama_chains_census.json"
    p_dexes = RAW_DIR / "defillama_dex_protocols.json"
    p_chains.write_text(json.dumps(chains_out, indent=2))
    p_dexes.write_text(json.dumps(dexes_out, indent=2))

    print(f"\nSaved {p_chains} ({p_chains.stat().st_size} bytes)")
    print(f"Saved {p_dexes} ({p_dexes.stat().st_size} bytes)")

    # Print clean summary table to stdout
    print("\n=== TOP EVM CHAINS (Sweet Spot $5M-$2.5B + Baselines) ===")
    print(f"{'Chain':<18} {'ChainID':<10} {'TVL ($M)':>10} {'DEX 24h ($M)':>13} {'Vol/TVL':>8} {'DEX#':>5}  Top 3 DEXes")
    print("-" * 105)
    for c in evm_chains:
        if c["tvl_usd"] >= 5_000_000 or c["dex_vol_24h_usd"] >= 5_000_000:
            top3 = ", ".join(f"{d['name']} (${d['vol_24h']/1e6:.1f}M)" for d in c["top_dexes"][:3])
            vt = f"{c['vol_to_tvl']:.2f}" if c["vol_to_tvl"] is not None else "n/a"
            cid = str(c["chainId"]) if c["chainId"] is not None else "-"
            print(f"{c['name'][:17]:<18} {cid:<10} {c['tvl_usd']/1e6:>10.1f} {c['dex_vol_24h_usd']/1e6:>13.2f} {vt:>8} {c['active_dex_count']:>5}  {top3}")

    print("\n=== UNMATCHED DEX CHAIN KEYS (>$500k/24h) ===")
    for u in unmatched_dex_chains[:20]:
        top2 = ", ".join(f"{d['name']} (${d['vol_24h']/1e6:.1f}M)" for d in u["top_dexes"][:2])
        print(f"  {u['dex_chain_key']:<22} ${u['dex_vol_24h_usd']/1e6:>8.2f}M  ({u['active_dex_count']} dexes)  {top2}")

    print("\n=== RECENTLY LISTED (<12m) OR NON-STANDARD DEXES ON MID-TIER EVM (Top 30 by 24h vol) ===")
    shown = 0
    for d in interesting_dexes:
        if d["is_recent_12m"] or d["amm_keywords"]:
            chs_str = ",".join(d["chains"][:3])
            kw_str = ",".join(d["amm_keywords"][:3])
            print(f"  {d['name'][:24]:<25} ${d['vol_24h_usd']/1e6:>8.2f}M/d  TVL=${(d['tvl_usd'] or 0)/1e6:>6.1f}M  listed={d['listed_at_utc']}  chains=[{chs_str}]  kw=[{kw_str}]")
            shown += 1
            if shown >= 30:
                break

if __name__ == "__main__":
    main()
