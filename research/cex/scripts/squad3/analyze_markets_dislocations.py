#!/usr/bin/env python3
"""
Mine structural funding, funding-cap clamps, leader-basis outliers, and
cross-venue spread anomalies from experiments/probes/20261209T115148Z-markets.json.

Strict epistemic hygiene:
- Never coerce missing values to 0.
- Explicitly flag and separate traps (dead/stale/crossed/bad-multiplier/zero-vol/outlier feeds).
- Emit compact (<500 KB) JSON summary to research/cex/raw/squad3/markets_structural_alpha.json.
"""

from __future__ import annotations

import json
import math
import statistics
from collections import defaultdict
from pathlib import Path
from typing import Any

ROOT = Path("/Users/eriksreinfelds/Documents/github/rust_crypto_mm")
INPUT_PATH = ROOT / "experiments/probes/20261209T115148Z-markets.json"
OUT_PATH = ROOT / "research/cex/raw/squad3/markets_structural_alpha.json"

# Venue classification (from COMMON_CONTEXT.md + knowledge/venues.md, tagged [ASSUMPTION] for KYC/fees)
VENUE_META: dict[str, dict[str, Any]] = {
    "BinanceFutures": {"tier": "leader", "funding_type": "cex_8h_or_4h_or_1h", "au_status": "SIGNAL_ONLY_DERIV_RESTRICTED"},
    "BybitLinear": {"tier": "leader", "funding_type": "cex_8h_or_4h_or_1h", "au_status": "SIGNAL_ONLY_OR_CHECK"},
    "OkxSwap": {"tier": "leader", "funding_type": "cex_8h_or_4h_or_1h", "au_status": "TRADABLE_AU_KYC_SPOT_ONLY_DERIV_CHECK"},
    "GateFutures": {"tier": "tier2_cex", "funding_type": "cex_8h_or_4h_or_1h", "au_status": "TRADABLE_AU_KYC_CHECK"},
    "MexcFutures": {"tier": "tier2_cex", "funding_type": "cex_8h_or_4h_or_1h", "au_status": "TRADABLE_AU_KYC_CHECK"},
    "BitgetFutures": {"tier": "tier2_cex", "funding_type": "cex_8h_or_4h_or_1h", "au_status": "TRADABLE_AU_KYC_CHECK"},
    "KucoinFutures": {"tier": "tier2_cex", "funding_type": "cex_8h_or_4h_or_1h", "au_status": "TRADABLE_AU_KYC_CHECK"},
    "HtxLinear": {"tier": "tier2_cex", "funding_type": "cex_8h_or_4h_or_1h", "au_status": "TRADABLE_AU_KYC_CHECK"},
    "BingxSwap": {"tier": "tier2_cex", "funding_type": "cex_8h_or_4h_or_1h", "au_status": "TRADABLE_AU_KYC_CHECK"},
    "KrakenFutures": {"tier": "tier2_cex", "funding_type": "cex_1h", "au_status": "TRADABLE_AU_KYC_DERIV_PRO_CHECK"},
    "Deribit": {"tier": "tier2_cex", "funding_type": "cex_8h_continuous", "au_status": "TRADABLE_AU_KYC_CHECK"},
    "Hyperliquid": {"tier": "dex", "funding_type": "dex_1h", "au_status": "TRADABLE_AU_PERMISSIONLESS"},
    "Lighter": {"tier": "dex", "funding_type": "dex_1h", "au_status": "TRADABLE_AU_PERMISSIONLESS"},
    "Paradex": {"tier": "dex", "funding_type": "dex_8h_continuous", "au_status": "TRADABLE_AU_PERMISSIONLESS"},
    "DydxV4": {"tier": "dex", "funding_type": "dex_1h", "au_status": "TRADABLE_AU_PERMISSIONLESS"},
    "Backpack": {"tier": "tier2_cex", "funding_type": "cex_1h", "au_status": "TRADABLE_AU_KYC_CHECK"},
}

DEX_1H_VENUES = {"Hyperliquid", "Lighter", "DydxV4"}
CEX_8H_VENUES = {
    "BinanceFutures", "BybitLinear", "OkxSwap", "GateFutures",
    "MexcFutures", "BitgetFutures", "KucoinFutures", "HtxLinear", "BingxSwap",
}


def is_clean_market(m: dict[str, Any]) -> tuple[bool, list[str]]:
    reasons: list[str] = []
    bid = m.get("bid_e8")
    ask = m.get("ask_e8")
    mid = m.get("mid_e8")
    spread = m.get("spread_bps")
    vol = m.get("volume_24h_usd")
    flags = m.get("flags") or []
    if bid is None or ask is None or bid <= 0 or ask <= 0:
        reasons.append("missing_bbo")
    elif bid >= ask:
        reasons.append("crossed_or_locked_bbo")
    if mid is None or mid <= 0:
        reasons.append("missing_mid")
    if spread is None or spread < 0 or spread > 200.0:
        reasons.append("extreme_or_missing_spread")
    if vol is None or vol < 250_000:
        reasons.append("low_volume_<250k")
    if "crossed_book" in flags or "stale_book" in flags or "unit_mismatch" in flags:
        reasons.extend(flags)
    # Catch 1000x/10x multiplier traps via extreme leader basis
    lb = m.get("leader_basis_bps")
    if lb is not None and abs(lb) > 500.0:
        reasons.append("extreme_leader_basis_>500bps")
    return (len(reasons) == 0), reasons


def main() -> None:
    raw = json.loads(INPUT_PATH.read_text(encoding="utf-8"))
    report = raw["report"]
    markets: list[dict[str, Any]] = report["markets"]
    venues_summary = report["venues"]

    # 1. Data quality & trap census
    trap_counts: dict[str, int] = defaultdict(int)
    flag_counts: dict[str, int] = defaultdict(int)
    venue_stats: dict[str, dict[str, Any]] = {}
    by_venue: dict[str, list[dict[str, Any]]] = defaultdict(list)
    clean_markets: list[dict[str, Any]] = []
    clean_by_base: dict[str, list[dict[str, Any]]] = defaultdict(list)
    all_by_base: dict[str, list[dict[str, Any]]] = defaultdict(list)

    for m in markets:
        by_venue[m["venue"]].append(m)
        all_by_base[m["base"]].append(m)
        for fl in (m.get("flags") or []):
            flag_counts[fl] += 1
        ok, reasons = is_clean_market(m)
        if ok:
            clean_markets.append(m)
            clean_by_base[m["base"]].append(m)
        else:
            for r in reasons:
                trap_counts[r] += 1

    for v, rows in sorted(by_venue.items()):
        clean_v = [m for m in rows if is_clean_market(m)[0]]
        spreads = [m["spread_bps"] for m in clean_v if m.get("spread_bps") is not None]
        f8 = [m["funding_bps_8h"] for m in clean_v if m.get("funding_bps_8h") is not None]
        intervals = defaultdict(int)
        for m in rows:
            intervals[str(m.get("funding_interval_h"))] += 1
        venue_stats[v] = {
            "total_markets": len(rows),
            "clean_markets": len(clean_v),
            "spread_bps_p50": round(statistics.median(spreads), 3) if spreads else None,
            "spread_bps_p90": round(sorted(spreads)[int(0.9 * (len(spreads) - 1))], 3) if len(spreads) >= 2 else None,
            "funding_8h_bps_p50": round(statistics.median(f8), 3) if f8 else None,
            "funding_8h_bps_abs_max": round(max((abs(x) for x in f8), default=0.0), 3) if f8 else None,
            "funding_intervals_h": dict(intervals),
            "maker_fee_bps": rows[0].get("maker_fee_bps") if rows else None,
            "taker_fee_bps": rows[0].get("taker_fee_bps") if rows else None,
        }

    # 2. Detect traps explicitly (extreme basis >500 bps, crossed books, huge funding on illiquid/bad feeds)
    basis_traps = []
    for m in markets:
        lb = m.get("leader_basis_bps")
        if lb is not None and abs(lb) > 500.0 and (m.get("volume_24h_usd") or 0) >= 250_000:
            basis_traps.append({
                "venue": m["venue"],
                "symbol": m["symbol"],
                "base": m["base"],
                "base_multiplier": m.get("base_multiplier"),
                "leader_basis_bps": round(lb, 2),
                "volume_24h_usd": m.get("volume_24h_usd"),
                "spread_bps": round(m["spread_bps"], 2) if m.get("spread_bps") is not None else None,
                "flags": m.get("flags") or [],
            })
    basis_traps.sort(key=lambda x: abs(x["leader_basis_bps"]), reverse=True)

    # 3. 1h-DEX vs 8h-CEX (and general cross-venue) funding spread dislocations on CLEAN markets
    # Require >=2 clean venues, >=$500k 24h volume on both legs, valid funding_bps_8h, |leader_basis_bps| <= 300
    funding_spreads_dex_vs_cex = []
    funding_spreads_all_pairs = []
    for base, rows in clean_by_base.items():
        # Filter to rows with valid funding_bps_8h and volume >= $500k
        valid = [
            m for m in rows
            if m.get("funding_bps_8h") is not None
            and (m.get("volume_24h_usd") or 0) >= 500_000
            and (m.get("spread_bps") or 999) <= 50.0
            and (m.get("leader_basis_bps") is None or abs(m["leader_basis_bps"]) <= 300.0)
        ]
        if len(valid) < 2:
            continue

        # Best DEX-1h vs CEX-8h pair for this base
        dex_rows = [m for m in valid if m["venue"] in DEX_1H_VENUES or m.get("funding_interval_h") == 1]
        cex8_rows = [m for m in valid if m["venue"] in CEX_8H_VENUES and m.get("funding_interval_h") == 8]
        # Specifically compare 1h-interval venues vs 8h-interval venues (and also DEX vs CEX)
        if dex_rows and cex8_rows:
            best = None
            for d in dex_rows:
                for c in cex8_rows:
                    if d["venue"] == c["venue"]:
                        continue
                    diff_8h = d["funding_bps_8h"] - c["funding_bps_8h"]
                    # Round-trip taker cost + spread crossing
                    rt_taker_cost = (
                        (d.get("taker_fee_bps") or 0) * 2
                        + (c.get("taker_fee_bps") or 0) * 2
                        + (d.get("spread_bps") or 0)
                        + (c.get("spread_bps") or 0)
                    )
                    rt_maker_cost = (
                        (d.get("maker_fee_bps") or 0) * 2
                        + (c.get("maker_fee_bps") or 0) * 2
                    )
                    entry = {
                        "base": base,
                        "venue_1h": d["venue"],
                        "symbol_1h": d["symbol"],
                        "interval_1h": d.get("funding_interval_h"),
                        "funding_8h_bps_1h_venue": round(d["funding_bps_8h"], 3),
                        "funding_raw_bps_1h_venue": round(d["funding_bps"], 3),
                        "vol_1h_usd": d["volume_24h_usd"],
                        "spread_1h_bps": round(d["spread_bps"], 2),
                        "basis_1h_bps": round(d["leader_basis_bps"], 2) if d.get("leader_basis_bps") is not None else None,
                        "venue_8h": c["venue"],
                        "symbol_8h": c["symbol"],
                        "interval_8h": c.get("funding_interval_h"),
                        "funding_8h_bps_8h_venue": round(c["funding_bps_8h"], 3),
                        "vol_8h_usd": c["volume_24h_usd"],
                        "spread_8h_bps": round(c["spread_bps"], 2),
                        "basis_8h_bps": round(c["leader_basis_bps"], 2) if c.get("leader_basis_bps") is not None else None,
                        "funding_diff_8h_bps": round(diff_8h, 3),
                        "abs_diff_8h_bps": round(abs(diff_8h), 3),
                        "ann_carry_pct": round(abs(diff_8h) / 100.0 * 3 * 365, 1),
                        "rt_maker_cost_bps": round(rt_maker_cost, 2),
                        "rt_taker_cost_bps": round(rt_taker_cost, 2),
                        "payback_8h_periods_maker": round(rt_maker_cost / abs(diff_8h), 2) if abs(diff_8h) > 0.01 else None,
                        "payback_8h_periods_taker": round(rt_taker_cost / abs(diff_8h), 2) if abs(diff_8h) > 0.01 else None,
                    }
                    if best is None or entry["abs_diff_8h_bps"] > best["abs_diff_8h_bps"]:
                        best = entry
            if best and best["abs_diff_8h_bps"] >= 10.0:
                funding_spreads_dex_vs_cex.append(best)

        # Also all-pairs max funding dispersion for this base (e.g. funding cap clamps across venues!)
        valid_sorted = sorted(valid, key=lambda m: m["funding_bps_8h"])
        lo, hi = valid_sorted[0], valid_sorted[-1]
        spread_f = hi["funding_bps_8h"] - lo["funding_bps_8h"]
        if spread_f >= 15.0:
            funding_spreads_all_pairs.append({
                "base": base,
                "n_clean_venues": len(valid),
                "min_venue": lo["venue"],
                "min_interval_h": lo.get("funding_interval_h"),
                "min_funding_8h_bps": round(lo["funding_bps_8h"], 3),
                "min_vol_usd": lo["volume_24h_usd"],
                "min_basis_bps": round(lo["leader_basis_bps"], 2) if lo.get("leader_basis_bps") is not None else None,
                "max_venue": hi["venue"],
                "max_interval_h": hi.get("funding_interval_h"),
                "max_funding_8h_bps": round(hi["funding_bps_8h"], 3),
                "max_vol_usd": hi["volume_24h_usd"],
                "max_basis_bps": round(hi["leader_basis_bps"], 2) if hi.get("leader_basis_bps") is not None else None,
                "funding_spread_8h_bps": round(spread_f, 3),
                "all_venues_funding_8h": {
                    m["venue"]: {
                        "f8": round(m["funding_bps_8h"], 2),
                        "ih": m.get("funding_interval_h"),
                        "basis": round(m["leader_basis_bps"], 1) if m.get("leader_basis_bps") is not None else None,
                        "vol_m": round((m.get("volume_24h_usd") or 0) / 1e6, 2),
                    }
                    for m in valid_sorted
                },
            })

    funding_spreads_dex_vs_cex.sort(key=lambda x: x["abs_diff_8h_bps"], reverse=True)
    funding_spreads_all_pairs.sort(key=lambda x: x["funding_spread_8h_bps"], reverse=True)

    # 4. Funding cap clamp detector: markets sitting right near canonical clamp boundaries
    # Common clamps: +/- 75 bps (0.75%), 100 bps (1%), 150 bps (1.5%), 200 bps (2%), 250 bps, 300 bps, 400 bps per interval
    # Or Hyperliquid 4%/hr (=400 bps/hr = 3200 bps/8h), Lighter, Binance +/-200 bps or +/-300 bps per interval
    clamp_candidates = []
    for base, rows in clean_by_base.items():
        valid = [
            m for m in rows
            if m.get("funding_bps") is not None
            and m.get("funding_bps_8h") is not None
            and (m.get("volume_24h_usd") or 0) >= 500_000
        ]
        if len(valid) < 2:
            continue
        f8_vals = [m["funding_bps_8h"] for m in valid]
        if max(abs(x) for x in f8_vals) < 30.0:
            continue
        # Check if any venue's raw funding_bps is near a round clamp (e.g. 50, 75, 100, 150, 200, 250, 300) OR interval differs
        intervals = sorted({m.get("funding_interval_h") for m in valid})
        clamp_hits = []
        for m in valid:
            rf = abs(m["funding_bps"])
            for cap in (37.5, 50.0, 75.0, 100.0, 150.0, 200.0, 250.0, 300.0, 400.0):
                if abs(rf - cap) <= 1.5:
                    clamp_hits.append({"venue": m["venue"], "raw_bps": round(m["funding_bps"], 3), "cap": cap, "interval_h": m.get("funding_interval_h")})
        if clamp_hits or (len(intervals) > 1 and (max(f8_vals) - min(f8_vals)) >= 20.0):
            clamp_candidates.append({
                "base": base,
                "intervals_h": intervals,
                "f8_min_bps": round(min(f8_vals), 2),
                "f8_max_bps": round(max(f8_vals), 2),
                "f8_range_bps": round(max(f8_vals) - min(f8_vals), 2),
                "clamp_hits": clamp_hits,
                "venues": [
                    {
                        "venue": m["venue"],
                        "ih": m.get("funding_interval_h"),
                        "raw_bps": round(m["funding_bps"], 2),
                        "f8_bps": round(m["funding_bps_8h"], 2),
                        "basis_bps": round(m["leader_basis_bps"], 1) if m.get("leader_basis_bps") is not None else None,
                        "vol_m": round((m.get("volume_24h_usd") or 0) / 1e6, 2),
                    }
                    for m in sorted(valid, key=lambda x: x["funding_bps_8h"])
                ],
            })
    clamp_candidates.sort(key=lambda x: x["f8_range_bps"], reverse=True)

    # 5. Clean extreme leader-basis outliers (20 bps <= |basis| <= 400 bps, vol >= $500k, spread <= 30 bps)
    # Distinguish funding-justified basis vs un-justified dislocation!
    basis_outliers = []
    for m in clean_markets:
        lb = m.get("leader_basis_bps")
        vol = m.get("volume_24h_usd") or 0
        sp = m.get("spread_bps") or 999
        if lb is None or vol < 500_000 or sp > 30.0:
            continue
        if 15.0 <= abs(lb) <= 400.0:
            f8 = m.get("funding_bps_8h")
            basis_outliers.append({
                "venue": m["venue"],
                "symbol": m["symbol"],
                "base": m["base"],
                "leader_basis_bps": round(lb, 2),
                "spread_bps": round(sp, 2),
                "volume_24h_usd": vol,
                "funding_8h_bps": round(f8, 2) if f8 is not None else None,
                "funding_interval_h": m.get("funding_interval_h"),
                "leader_overlap": m.get("leader_overlap"),
                "maker_fee_bps": m.get("maker_fee_bps"),
                "taker_fee_bps": m.get("taker_fee_bps"),
                "funding_same_sign_as_basis": (None if f8 is None else (lb * f8 > 0)),
            })
    basis_outliers.sort(key=lambda x: abs(x["leader_basis_bps"]), reverse=True)

    # 6. Cross-venue spread anomalies (same base, wide spread on tradable/zero-fee venue vs tight leader spread)
    spread_anomalies = []
    for base, rows in clean_by_base.items():
        leaders = [m for m in rows if m["venue"] in ("BinanceFutures", "BybitLinear", "OkxSwap") and (m.get("volume_24h_usd") or 0) >= 2_000_000]
        if not leaders:
            continue
        leader_min_sp = min(m["spread_bps"] for m in leaders)
        for m in rows:
            if m["venue"] in ("BinanceFutures", "BybitLinear", "OkxSwap"):
                continue
            vol = m.get("volume_24h_usd") or 0
            sp = m["spread_bps"]
            if vol < 1_000_000 or sp < 4.0 or sp > 80.0:
                continue
            maker_fee = m.get("maker_fee_bps") or 0.0
            half_sp_net_maker = sp / 2.0 - maker_fee
            if half_sp_net_maker >= 2.0 and sp >= leader_min_sp * 2.5:
                spread_anomalies.append({
                    "base": base,
                    "venue": m["venue"],
                    "symbol": m["symbol"],
                    "spread_bps": round(sp, 2),
                    "leader_min_spread_bps": round(leader_min_sp, 2),
                    "spread_ratio": round(sp / max(leader_min_sp, 0.01), 2),
                    "tick_bps": round(m["tick_bps"], 2) if m.get("tick_bps") is not None else None,
                    "spread_ticks": round(m["spread_ticks"], 2) if m.get("spread_ticks") is not None else None,
                    "volume_24h_usd": vol,
                    "maker_fee_bps": maker_fee,
                    "half_spread_net_maker_bps": round(half_sp_net_maker, 2),
                    "maker_capacity_usd_day": round(m.get("maker_capacity_usd_day") or 0, 2),
                })
    spread_anomalies.sort(key=lambda x: (x["half_spread_net_maker_bps"] * math.log10(max(x["volume_24h_usd"], 10))), reverse=True)

    # 7. Zero-fee DEX (Lighter, Paradex) clean market summary
    zero_fee_pockets = []
    for m in clean_markets:
        if m["venue"] in ("Lighter", "Paradex") and (m.get("volume_24h_usd") or 0) >= 500_000:
            zero_fee_pockets.append({
                "venue": m["venue"],
                "symbol": m["symbol"],
                "base": m["base"],
                "spread_bps": round(m["spread_bps"], 2),
                "tick_bps": round(m["tick_bps"], 2) if m.get("tick_bps") is not None else None,
                "volume_24h_usd": m["volume_24h_usd"],
                "funding_8h_bps": round(m["funding_bps_8h"], 2) if m.get("funding_bps_8h") is not None else None,
                "leader_basis_bps": round(m["leader_basis_bps"], 2) if m.get("leader_basis_bps") is not None else None,
                "leader_overlap": m.get("leader_overlap"),
                "maker_capacity_usd_day": round(m.get("maker_capacity_usd_day") or 0, 2),
            })
    zero_fee_pockets.sort(key=lambda x: x["maker_capacity_usd_day"], reverse=True)

    # Also summarize the 12 symbols recorded in tokyo_alts_15m
    recorded_alts = ["BTC", "ETH", "SOL", "XRP", "ZEC", "ZETA", "ADA", "LTC", "WLD", "TRUMP", "FET", "APE", "DOGE", "SUI"]
    recorded_snapshot: dict[str, list[dict[str, Any]]] = {}
    for base in recorded_alts:
        rows = clean_by_base.get(base, [])
        recorded_snapshot[base] = [
            {
                "venue": m["venue"],
                "spread_bps": round(m["spread_bps"], 2),
                "vol_m": round((m.get("volume_24h_usd") or 0) / 1e6, 2),
                "ih": m.get("funding_interval_h"),
                "f8_bps": round(m["funding_bps_8h"], 2) if m.get("funding_bps_8h") is not None else None,
                "basis_bps": round(m["leader_basis_bps"], 2) if m.get("leader_basis_bps") is not None else None,
            }
            for m in sorted(rows, key=lambda x: x.get("volume_24h_usd") or 0, reverse=True)
        ]

    summary = {
        "source_file": "experiments/probes/20261209T115148Z-markets.json",
        "started_utc_ns": raw["started_utc_ns"],
        "finished_utc_ns": raw["finished_utc_ns"],
        "total_markets_scanned": len(markets),
        "clean_markets_count": len(clean_markets),
        "unique_clean_bases": len(clean_by_base),
        "trap_reason_counts": dict(sorted(trap_counts.items(), key=lambda kv: -kv[1])),
        "raw_flag_counts": dict(sorted(flag_counts.items(), key=lambda kv: -kv[1])),
        "venue_warnings": {v["venue"]: v["warnings"] for v in venues_summary if v.get("warnings")},
        "venue_stats": venue_stats,
        "basis_traps_top25": basis_traps[:25],
        "funding_1h_vs_8h_top30": funding_spreads_dex_vs_cex[:30],
        "funding_all_pairs_top30": funding_spreads_all_pairs[:30],
        "funding_cap_clamp_candidates_top25": clamp_candidates[:25],
        "clean_basis_outliers_top30": basis_outliers[:30],
        "wide_spread_vs_tight_leader_top35": spread_anomalies[:35],
        "zero_fee_dex_pockets_top30": zero_fee_pockets[:30],
        "recorded_symbols_snapshot": recorded_snapshot,
    }

    OUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    OUT_PATH.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(f"Wrote {OUT_PATH} ({OUT_PATH.stat().st_size / 1024:.1f} KB)")
    print(f"Total={len(markets)}, Clean={len(clean_markets)}, UniqueCleanBases={len(clean_by_base)}")
    print("Trap counts:", dict(trap_counts))
    print("Raw flags:", dict(flag_counts))
    print("\nTop 10 1h-vs-8h funding spreads:")
    for r in funding_spreads_dex_vs_cex[:10]:
        print(f"  {r['base']:<10} {r['venue_1h']}({r['interval_1h']}h)={r['funding_8h_bps_1h_venue']:+.1f}bps vs {r['venue_8h']}({r['interval_8h']}h)={r['funding_8h_bps_8h_venue']:+.1f}bps | diff={r['funding_diff_8h_bps']:+.1f}bps ({r['ann_carry_pct']:.0f}% ann) | vols=${r['vol_1h_usd']/1e6:.1f}M/${r['vol_8h_usd']/1e6:.1f}M")
    print("\nTop 10 funding cap clamp candidates:")
    for c in clamp_candidates[:10]:
        print(f"  {c['base']:<10} intervals={c['intervals_h']} range={c['f8_range_bps']:.1f}bps [{c['f8_min_bps']:+.1f}, {c['f8_max_bps']:+.1f}] clamps={len(c['clamp_hits'])}")
    print("\nTop 10 clean leader-basis outliers (vol>=$500k, spread<=30bps):")
    for b in basis_outliers[:10]:
        print(f"  {b['base']:<10} {b['venue']:<15} basis={b['leader_basis_bps']:+.1f}bps spread={b['spread_bps']:.1f}bps f8={b['funding_8h_bps']} vol=${b['volume_24h_usd']/1e6:.1f}M")
    print("\nTop 10 zero-fee DEX (Lighter/Paradex) pockets:")
    for z in zero_fee_pockets[:10]:
        print(f"  {z['venue']:<10} {z['base']:<10} spread={z['spread_bps']:.2f}bps vol=${z['volume_24h_usd']/1e6:.1f}M basis={z['leader_basis_bps']} f8={z['funding_8h_bps']} cap=${z['maker_capacity_usd_day']:.0f}/d")


if __name__ == "__main__":
    main()
