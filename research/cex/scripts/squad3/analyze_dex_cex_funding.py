#!/usr/bin/env python3
"""
Supplemental deep-dive on 1h-DEX (Hyperliquid/dYdX) vs CEX funding spreads,
Paradex/Lighter/Backpack scanner coverage gaps, and multi-venue funding matrices
from experiments/probes/20261209T115148Z-markets.json.
"""

from __future__ import annotations

import json
from collections import defaultdict
from pathlib import Path
from typing import Any

ROOT = Path("/Users/eriksreinfelds/Documents/github/rust_crypto_mm")
INPUT_PATH = ROOT / "experiments/probes/20261209T115148Z-markets.json"
OUT_PATH = ROOT / "research/cex/raw/squad3/markets_dex_cex_funding.json"

DEX_VENUES = {"Hyperliquid", "DydxV4", "Paradex", "Lighter"}
CEX_VENUES = {
    "BinanceFutures", "BybitLinear", "OkxSwap", "GateFutures",
    "MexcFutures", "BitgetFutures", "KucoinFutures", "HtxLinear", "BingxSwap",
    "KrakenFutures", "Deribit", "Backpack",
}


def main() -> None:
    raw = json.loads(INPUT_PATH.read_text(encoding="utf-8"))
    markets: list[dict[str, Any]] = raw["report"]["markets"]

    by_base: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for m in markets:
        by_base[m["base"]].append(m)

    # 1. Hyperliquid / dYdX (1h DEX) vs CEX (4h/8h/1h) funding spreads where BOTH have funding_bps_8h and vol >= $500k
    hl_vs_cex = []
    for base, rows in by_base.items():
        dex = [
            m for m in rows
            if m["venue"] in ("Hyperliquid", "DydxV4", "Paradex")
            and m.get("funding_bps_8h") is not None
            and (m.get("volume_24h_usd") or 0) >= 500_000
        ]
        cex = [
            m for m in rows
            if m["venue"] in CEX_VENUES
            and m.get("funding_bps_8h") is not None
            and (m.get("volume_24h_usd") or 0) >= 500_000
            and (m.get("leader_basis_bps") is None or abs(m["leader_basis_bps"]) <= 500.0)
        ]
        if not dex or not cex:
            continue
        best = None
        for d in dex:
            for c in cex:
                diff = d["funding_bps_8h"] - c["funding_bps_8h"]
                rec = {
                    "base": base,
                    "dex": d["venue"],
                    "dex_ih": d.get("funding_interval_h"),
                    "dex_f8_bps": round(d["funding_bps_8h"], 3),
                    "dex_raw_bps": round(d["funding_bps"], 3),
                    "dex_vol_m": round((d.get("volume_24h_usd") or 0) / 1e6, 2),
                    "dex_has_bbo": d.get("spread_bps") is not None,
                    "dex_spread_bps": round(d["spread_bps"], 2) if d.get("spread_bps") is not None else None,
                    "cex": c["venue"],
                    "cex_ih": c.get("funding_interval_h"),
                    "cex_f8_bps": round(c["funding_bps_8h"], 3),
                    "cex_raw_bps": round(c["funding_bps"], 3),
                    "cex_vol_m": round((c.get("volume_24h_usd") or 0) / 1e6, 2),
                    "cex_spread_bps": round(c["spread_bps"], 2) if c.get("spread_bps") is not None else None,
                    "cex_basis_bps": round(c["leader_basis_bps"], 2) if c.get("leader_basis_bps") is not None else None,
                    "diff_8h_bps": round(diff, 3),
                    "abs_diff_8h_bps": round(abs(diff), 3),
                    "ann_carry_pct": round(abs(diff) / 100.0 * 3 * 365, 1),
                    "async_interval": d.get("funding_interval_h") != c.get("funding_interval_h"),
                }
                if best is None or rec["abs_diff_8h_bps"] > best["abs_diff_8h_bps"]:
                    best = rec
        if best and best["abs_diff_8h_bps"] >= 5.0:
            hl_vs_cex.append(best)
    hl_vs_cex.sort(key=lambda x: x["abs_diff_8h_bps"], reverse=True)

    # 2. Audit Paradex, dYdX, Hyperliquid, Lighter market coverage & volume distributions
    dex_audit = {}
    for v in ("Hyperliquid", "Lighter", "Paradex", "DydxV4", "Backpack"):
        vrows = [m for m in markets if m["venue"] == v]
        with_bbo = [m for m in vrows if m.get("bid_e8") and m.get("ask_e8")]
        with_f = [m for m in vrows if m.get("funding_bps_8h") is not None]
        vol_gt_500k = [m for m in vrows if (m.get("volume_24h_usd") or 0) >= 500_000]
        vrows_sorted = sorted(vrows, key=lambda m: m.get("volume_24h_usd") or 0, reverse=True)
        dex_audit[v] = {
            "total": len(vrows),
            "with_bbo": len(with_bbo),
            "with_funding": len(with_f),
            "vol_ge_500k": len(vol_gt_500k),
            "top8_by_vol": [
                {
                    "base": m["base"],
                    "symbol": m["symbol"],
                    "vol_usd": m.get("volume_24h_usd"),
                    "spread_bps": round(m["spread_bps"], 2) if m.get("spread_bps") is not None else None,
                    "f8_bps": round(m["funding_bps_8h"], 2) if m.get("funding_bps_8h") is not None else None,
                    "basis_bps": round(m["leader_basis_bps"], 2) if m.get("leader_basis_bps") is not None else None,
                }
                for m in vrows_sorted[:8]
            ],
        }

    # 3. Full cross-venue matrices for top extreme funding/basis coins
    spotlight_bases = ["ZETA", "IOTX", "KAT", "NMR", "FET", "TRUST", "APE", "EVAA", "ZEC", "TRUMP", "WLD", "RUNE"]
    spotlight = {}
    for base in spotlight_bases:
        rows = [
            m for m in by_base.get(base, [])
            if (m.get("volume_24h_usd") or 0) >= 250_000
        ]
        rows.sort(key=lambda m: (m.get("funding_bps_8h") if m.get("funding_bps_8h") is not None else 999999))
        spotlight[base] = [
            {
                "venue": m["venue"],
                "symbol": m["symbol"],
                "ih": m.get("funding_interval_h"),
                "raw_f_bps": round(m["funding_bps"], 2) if m.get("funding_bps") is not None else None,
                "f8_bps": round(m["funding_bps_8h"], 2) if m.get("funding_bps_8h") is not None else None,
                "basis_bps": round(m["leader_basis_bps"], 2) if m.get("leader_basis_bps") is not None else None,
                "spread_bps": round(m["spread_bps"], 2) if m.get("spread_bps") is not None else None,
                "vol_m": round((m.get("volume_24h_usd") or 0) / 1e6, 2),
                "flags": m.get("flags") or [],
            }
            for m in rows
        ]

    # 4. Dynamic funding interval mismatch census across CEXs (same base, different funding_interval_h!)
    interval_mismatches = []
    for base, rows in by_base.items():
        valid = [
            m for m in rows
            if m.get("funding_interval_h") is not None
            and m.get("funding_bps_8h") is not None
            and (m.get("volume_24h_usd") or 0) >= 500_000
            and (m.get("leader_basis_bps") is None or abs(m["leader_basis_bps"]) <= 500.0)
        ]
        ihs = sorted({m["funding_interval_h"] for m in valid})
        if len(ihs) >= 2:
            f8s = [m["funding_bps_8h"] for m in valid]
            interval_mismatches.append({
                "base": base,
                "intervals_h": ihs,
                "n_venues": len(valid),
                "f8_spread_bps": round(max(f8s) - min(f8s), 2),
                "f8_min_bps": round(min(f8s), 2),
                "f8_max_bps": round(max(f8s), 2),
                "by_interval": {
                    str(ih): [
                        f"{m['venue']}:{m['funding_bps_8h']:+.1f}"
                        for m in valid if m["funding_interval_h"] == ih
                    ]
                    for ih in ihs
                },
            })
    interval_mismatches.sort(key=lambda x: x["f8_spread_bps"], reverse=True)

    out = {
        "source": "experiments/probes/20261209T115148Z-markets.json",
        "dex_vs_cex_funding_top30": hl_vs_cex[:30],
        "dex_coverage_audit": dex_audit,
        "interval_mismatch_count": len(interval_mismatches),
        "interval_mismatches_top25": interval_mismatches[:25],
        "spotlight_matrices": spotlight,
    }
    OUT_PATH.write_text(json.dumps(out, indent=2), encoding="utf-8")
    print(f"Wrote {OUT_PATH} ({OUT_PATH.stat().st_size / 1024:.1f} KB)")
    print(f"Interval-mismatch coins (vol>=$500k): {len(interval_mismatches)}")
    print("\n=== TOP 15 1h-DEX vs CEX FUNDING SPREADS ===")
    for r in hl_vs_cex[:15]:
        print(f"  {r['base']:<8} {r['dex']}({r['dex_ih']}h):{r['dex_f8_bps']:+7.1f} vs {r['cex']}({r['cex_ih']}h):{r['cex_f8_bps']:+7.1f} | diff={r['diff_8h_bps']:+7.1f}bps ({r['ann_carry_pct']:6.0f}% ann) | vols=${r['dex_vol_m']}M/${r['cex_vol_m']}M bbo={r['dex_has_bbo']}")
    print("\n=== DEX COVERAGE AUDIT ===")
    for v, a in dex_audit.items():
        print(f"  {v:<12} tot={a['total']:>3} bbo={a['with_bbo']:>3} funding={a['with_funding']:>3} vol>=500k={a['vol_ge_500k']:>3} top1={a['top8_by_vol'][0] if a['top8_by_vol'] else None}")


if __name__ == "__main__":
    main()
