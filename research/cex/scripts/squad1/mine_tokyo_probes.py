#!/usr/bin/env python3
"""
Squad 1: Mine fresh Tokyo probe dumps on disk:
  1. experiments/probes/20261209T115148Z-markets.json (16 perp venues, 8,216 markets)
  2. experiments/probes/tokyo-long-tail-50.json (178 endpoints across built-in + 50 long-tail venues)

Outputs compact summary JSON (<500 KB) to research/cex/raw/squad1/tokyo_probes_mined.json
"""

import json
import math
import statistics
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path("/Users/eriksreinfelds/Documents/github/rust_crypto_mm")
MARKETS_PATH = ROOT / "experiments/probes/20261209T115148Z-markets.json"
LT50_PATH = ROOT / "experiments/probes/tokyo-long-tail-50.json"
OUT_PATH = ROOT / "research/cex/raw/squad1/tokyo_probes_mined.json"


def pct(vals, p):
    if not vals:
        return None
    s = sorted(vals)
    idx = (len(s) - 1) * (p / 100.0)
    lo = math.floor(idx)
    hi = math.ceil(idx)
    if lo == hi:
        return round(s[lo], 4)
    return round(s[lo] + (s[hi] - s[lo]) * (idx - lo), 4)


def mine_markets():
    with open(MARKETS_PATH) as f:
        raw = json.load(f)
    rep = raw["report"]
    venues_meta = rep["venues"]
    markets = rep["markets"]

    by_venue = defaultdict(list)
    for m in markets:
        by_venue[m["venue"]].append(m)

    venue_summaries = {}
    for vm in venues_meta:
        vname = vm["venue"]
        ms = by_venue.get(vname, [])
        valid_spreads = [
            m["spread_bps"]
            for m in ms
            if m.get("spread_bps") is not None and 0 < m["spread_bps"] < 5000
        ]
        # Active markets ($50k - $10M vol) -> small-capital sweet spot
        sweet_spot = [
            m
            for m in ms
            if (m.get("volume_24h_usd") or 0) >= 50_000
            and (m.get("volume_24h_usd") or 0) <= 10_000_000
            and m.get("spread_bps") is not None
            and 5.0 <= m["spread_bps"] <= 500.0
        ]
        wide_active = [
            m
            for m in ms
            if (m.get("volume_24h_usd") or 0) >= 100_000
            and m.get("spread_bps") is not None
            and 10.0 <= m["spread_bps"] <= 500.0
        ]
        zero_or_broken = [
            m
            for m in ms
            if (m.get("bid_e8") or 0) <= 0
            or (m.get("ask_e8") or 0) <= 0
            or (m.get("spread_bps") or 0) <= 0
            or (m.get("spread_bps") or 0) > 1000
        ]
        high_basis = [
            m
            for m in ms
            if m.get("leader_basis_bps") is not None
            and abs(m["leader_basis_bps"]) >= 15.0
            and abs(m["leader_basis_bps"]) <= 500.0
            and (m.get("volume_24h_usd") or 0) >= 50_000
        ]
        extreme_funding = [
            m
            for m in ms
            if m.get("funding_bps_8h") is not None
            and abs(m["funding_bps_8h"]) >= 15.0
            and (m.get("volume_24h_usd") or 0) >= 50_000
        ]
        # Sort top wide-spread active markets by maker_edge_bps or spread_bps
        sweet_sorted = sorted(
            sweet_spot,
            key=lambda x: (x.get("maker_edge_bps") or 0, x.get("spread_bps") or 0),
            reverse=True,
        )
        basis_sorted = sorted(
            high_basis,
            key=lambda x: abs(x.get("leader_basis_bps") or 0),
            reverse=True,
        )
        venue_summaries[vname] = {
            "ok": vm["ok"],
            "error": vm["error"],
            "warnings": vm["warnings"],
            "base_url": vm["base_url"],
            "elapsed_ms": vm["elapsed_ms"],
            "total_markets": len(ms),
            "valid_spread_count": len(valid_spreads),
            "broken_or_extreme_spread_count": len(zero_or_broken),
            "spread_bps_p10": pct(valid_spreads, 10),
            "spread_bps_p50": pct(valid_spreads, 50),
            "spread_bps_p90": pct(valid_spreads, 90),
            "sweet_spot_50k_10m_5_500bps_count": len(sweet_spot),
            "wide_active_100k_10bps_count": len(wide_active),
            "high_leader_basis_15_500bps_count": len(high_basis),
            "extreme_funding_15bps8h_count": len(extreme_funding),
            "maker_fee_bps_assumed": ms[0].get("maker_fee_bps") if ms else None,
            "taker_fee_bps_assumed": ms[0].get("taker_fee_bps") if ms else None,
            "top_sweet_spot_pairs": [
                {
                    "symbol": x["symbol"],
                    "base": x["base"],
                    "vol_24h_usd": round(x["volume_24h_usd"]),
                    "spread_bps": round(x["spread_bps"], 2),
                    "tick_bps": round(x["tick_bps"], 2) if x.get("tick_bps") else None,
                    "spread_ticks": round(x["spread_ticks"], 1) if x.get("spread_ticks") else None,
                    "leader_basis_bps": round(x["leader_basis_bps"], 2) if x.get("leader_basis_bps") is not None else None,
                    "funding_bps_8h": round(x["funding_bps_8h"], 2) if x.get("funding_bps_8h") is not None else None,
                    "maker_edge_bps": round(x["maker_edge_bps"], 2) if x.get("maker_edge_bps") is not None else None,
                    "venues_listed": x.get("venues_listed"),
                }
                for x in sweet_sorted[:10]
            ],
            "top_basis_outliers": [
                {
                    "symbol": x["symbol"],
                    "base": x["base"],
                    "vol_24h_usd": round(x["volume_24h_usd"]),
                    "spread_bps": round(x["spread_bps"], 2),
                    "leader_basis_bps": round(x["leader_basis_bps"], 2),
                    "funding_bps_8h": round(x["funding_bps_8h"], 2) if x.get("funding_bps_8h") is not None else None,
                }
                for x in basis_sorted[:6]
            ],
        }

    # Global cross-venue top pockets: active ($50k-$15M vol), >= 2 venues listed (hedgeable!), spread >= 8 bps, not broken
    global_pockets = []
    for m in markets:
        vol = m.get("volume_24h_usd") or 0
        sp = m.get("spread_bps")
        if (
            50_000 <= vol <= 15_000_000
            and sp is not None
            and 8.0 <= sp <= 300.0
            and (m.get("venues_listed") or 0) >= 2
            and (m.get("spread_ticks") or 0) >= 2.0  # Not purely tick-size bound
        ):
            global_pockets.append(
                {
                    "venue": m["venue"],
                    "symbol": m["symbol"],
                    "base": m["base"],
                    "vol_24h_usd": round(vol),
                    "spread_bps": round(sp, 2),
                    "spread_ticks": round(m["spread_ticks"], 1),
                    "maker_edge_bps": round(m["maker_edge_bps"], 2) if m.get("maker_edge_bps") is not None else None,
                    "leader_basis_bps": round(m["leader_basis_bps"], 2) if m.get("leader_basis_bps") is not None else None,
                    "funding_bps_8h": round(m["funding_bps_8h"], 2) if m.get("funding_bps_8h") is not None else None,
                    "venues_listed": m.get("venues_listed"),
                }
            )
    global_pockets.sort(key=lambda x: (x["maker_edge_bps"] or 0), reverse=True)

    return {
        "source_file": str(MARKETS_PATH.relative_to(ROOT)),
        "started_utc_ns": raw.get("started_utc_ns"),
        "total_venues": len(venues_meta),
        "total_markets": len(markets),
        "venue_summaries": venue_summaries,
        "top_40_cross_venue_non_tick_bound_pockets": global_pockets[:40],
    }


def mine_lt50():
    with open(LT50_PATH) as f:
        raw = json.load(f)
    eps = raw["report"]["endpoints"]
    by_venue = defaultdict(list)
    for ep in eps:
        vkey = ep.get("venue") or ep.get("note") or ep.get("host") or "unknown"
        by_venue[str(vkey)].append(ep)

    venue_net = {}
    for vname, veps in sorted(by_venue.items()):
        ep_rows = []
        best_tcp_ms = None
        best_ws_ms = None
        regions = set()
        statuses = set()
        for ep in veps:
            dns_err = ep.get("dns_error")
            per_ip = ep.get("per_ip") or []
            ip_tcp = []
            ip_tls = []
            ip_ws = []
            ip_http = []
            ip_regions = set()
            ip_http_codes = set()
            ip_ws_codes = set()
            for p in per_ip:
                if p.get("aws") and p["aws"].get("region"):
                    ip_regions.add(f"AWS:{p['aws']['region']}")
                if p.get("tcp_connect") and p["tcp_connect"].get("p50_ns"):
                    ip_tcp.append(p["tcp_connect"]["p50_ns"] / 1e6)
                if p.get("tls_handshake") and p["tls_handshake"].get("p50_ns"):
                    ip_tls.append(p["tls_handshake"]["p50_ns"] / 1e6)
                if p.get("ws_upgrade") and p["ws_upgrade"].get("p50_ns"):
                    ip_ws.append(p["ws_upgrade"]["p50_ns"] / 1e6)
                if p.get("http_warm") and p["http_warm"].get("p50_ns"):
                    ip_http.append(p["http_warm"]["p50_ns"] / 1e6)
                if p.get("http_status") is not None:
                    ip_http_codes.add(p["http_status"])
                if p.get("ws_upgrade_status") is not None:
                    ip_ws_codes.add(p["ws_upgrade_status"])
            min_tcp = round(min(ip_tcp), 2) if ip_tcp else None
            min_tls = round(min(ip_tls), 2) if ip_tls else None
            min_ws = round(min(ip_ws), 2) if ip_ws else None
            min_http = round(min(ip_http), 2) if ip_http else None
            if min_tcp is not None and (best_tcp_ms is None or min_tcp < best_tcp_ms):
                best_tcp_ms = min_tcp
            if min_ws is not None and (best_ws_ms is None or min_ws < best_ws_ms):
                best_ws_ms = min_ws
            regions.update(ip_regions)
            statuses.update(ip_http_codes)
            ep_rows.append(
                {
                    "host": ep["host"],
                    "url": ep["url"],
                    "role": ep.get("role"),
                    "dns_error": dns_err,
                    "ip_count": len(per_ip),
                    "aws_regions": sorted(ip_regions),
                    "tcp_p50_min_ms": min_tcp,
                    "tls_p50_min_ms": min_tls,
                    "http_warm_min_ms": min_http,
                    "ws_upgrade_min_ms": min_ws,
                    "http_codes": sorted(ip_http_codes),
                    "ws_codes": sorted(ip_ws_codes),
                }
            )
        venue_net[vname] = {
            "endpoint_count": len(veps),
            "best_tcp_p50_ms_tokyo": best_tcp_ms,
            "best_ws_upgrade_ms_tokyo": best_ws_ms,
            "aws_regions_detected": sorted(regions),
            "http_codes": sorted(statuses),
            "endpoints": ep_rows,
        }

    # Rank direct Tokyo (<5ms TCP or WS) and APAC (<60ms)
    ultra_low_tokyo = [
        (v, d["best_tcp_p50_ms_tokyo"], d["best_ws_upgrade_ms_tokyo"], d["aws_regions_detected"])
        for v, d in venue_net.items()
        if d["best_tcp_p50_ms_tokyo"] is not None and d["best_tcp_p50_ms_tokyo"] <= 5.0
    ]
    ultra_low_tokyo.sort(key=lambda x: x[1])

    dead_or_failed = [
        (v, [e["host"] for e in d["endpoints"] if e["dns_error"] or not e["tcp_p50_min_ms"]])
        for v, d in venue_net.items()
        if any(e["dns_error"] or not e["tcp_p50_min_ms"] for e in d["endpoints"])
    ]

    return {
        "source_file": str(LT50_PATH.relative_to(ROOT)),
        "started_utc_ns": raw.get("started_utc_ns"),
        "total_venues": len(venue_net),
        "total_endpoints": len(eps),
        "ultra_low_tokyo_sub5ms_tcp": [
            {"venue": x[0], "tcp_ms": x[1], "ws_ms": x[2], "aws_regions": x[3]}
            for x in ultra_low_tokyo
        ],
        "dead_or_failed_hosts": [{"venue": x[0], "failed_hosts": x[1]} for x in dead_or_failed],
        "venues": venue_net,
    }


def main():
    out = {
        "generated_utc": datetime.now(timezone.utc).isoformat(),
        "markets_16_venue_scan": mine_markets(),
        "tokyo_long_tail_50_endpoints": mine_lt50(),
    }
    OUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    with open(OUT_PATH, "w") as f:
        json.dump(out, f, indent=2)
    size_kb = OUT_PATH.stat().st_size / 1024
    print(f"Wrote {OUT_PATH} ({size_kb:.1f} KB)")

    print("\n=== 16-VENUE TOKYO PERP MARKET SCAN SUMMARY ===")
    print(f"{'Venue':<18} {'Mkts':>5} {'p10':>6} {'p50':>6} {'p90':>6} {'Sweet':>5} {'Wide10':>6} {'Basis15':>7} {'Fund15':>6} {'Broken':>6}")
    for v, s in sorted(
        out["markets_16_venue_scan"]["venue_summaries"].items(),
        key=lambda kv: kv[1]["spread_bps_p50"] or 0,
        reverse=True,
    ):
        print(
            f"{v:<18} {s['total_markets']:>5} "
            f"{str(s['spread_bps_p10']):>6} {str(s['spread_bps_p50']):>6} {str(s['spread_bps_p90']):>6} "
            f"{s['sweet_spot_50k_10m_5_500bps_count']:>5} {s['wide_active_100k_10bps_count']:>6} "
            f"{s['high_leader_basis_15_500bps_count']:>7} {s['extreme_funding_15bps8h_count']:>6} "
            f"{s['broken_or_extreme_spread_count']:>6}"
        )

    print("\n=== ULTRA-LOW LATENCY TOKYO (<5ms TCP) ENDPOINTS ===")
    for row in out["tokyo_long_tail_50_endpoints"]["ultra_low_tokyo_sub5ms_tcp"]:
        print(f"  {row['venue']:<22} tcp={row['tcp_ms']}ms  ws={row['ws_ms']}ms  aws={row['aws_regions']}")

    print("\n=== DEAD / FAILED HOSTS IN TOKYO-50 ===")
    for row in out["tokyo_long_tail_50_endpoints"]["dead_or_failed_hosts"]:
        print(f"  {row['venue']:<22} failed={row['failed_hosts']}")


if __name__ == "__main__":
    main()
