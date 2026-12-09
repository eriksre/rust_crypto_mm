#!/usr/bin/env python3
"""Analyze all Tokyo WS-race captures (Gate, Bybit, OKX, Hyperliquid, Binance Futures)."""
import json
from collections import defaultdict
from pathlib import Path

BASE = Path("/Users/eriksreinfelds/Documents/github/rust_crypto_mm")
FILES = [
    BASE / "experiments/probes/20261209T120538Z-ws-race.json",
    BASE / "research/cex/raw/squad2/tokyo_ws_race_gate.json",
    BASE / "research/cex/raw/squad2/tokyo_ws_race_bybit.json",
    BASE / "research/cex/raw/squad2/tokyo_ws_race_okx.json",
    BASE / "research/cex/raw/squad2/tokyo_ws_race_hyperliquid.json",
]


def fmt_us(v):
    if v is None:
        return "n/a"
    if v >= 10_000:
        return f"{v/1000:.2f}ms"
    return f"{v:.0f}us"


def main():
    for path in FILES:
        if not path.exists():
            print(f"MISSING: {path}")
            continue
        d = json.loads(path.read_text())
        r = d.get("report", d)
        print(
            f"\n==================== {path.name} ({r['venue']}) ====================\n"
            f"  started_utc_ns={d.get('started_utc_ns')} vantage={d.get('vantage')} dur={r['duration_s']:.2f}s "
            f"contested={r['contested_keys']} uncontested={r['uncontested_keys']} tied={r['tied_keys']} "
            f"late={r['late_arrivals']} evict={r['evicted_incomplete']}"
        )
        contenders = r["contenders"]
        # Sort by win_rate descending
        for c in sorted(contenders, key=lambda x: x["race"]["win_rate"] if x["race"]["win_rate"] is not None else -1.0, reverse=True):
            rc = c["race"]
            cn = c["conn"]
            lead = rc.get("lead") or {}
            lag = rc.get("lag") or {}
            wr = rc["win_rate"] * 100 if rc["win_rate"] is not None else 0.0
            print(
                f"  {c['label']:40s} ip={str(c['addr']):20s} "
                f"wins={rc['wins']:5d} ({wr:5.1f}%) seen={rc['keys_seen']:5d} solo={rc['solo']:4d} "
                f"lead50={fmt_us(lead.get('p50_us')):>8s} lag50={fmt_us(lag.get('p50_us')):>8s} "
                f"lag95={fmt_us(lag.get('p95_us')):>9s} err={cn['connect_failures']}/{cn['disconnects']}/{cn['parse_errors']} "
                f"last={cn.get('last_error')}"
            )
        # Same-IP shard comparison
        by_ip = defaultdict(list)
        for c in contenders:
            by_ip[(c["label"].split("@")[0], str(c["addr"]))].append(c)
        print("  --- Same-IP Shard Lottery Check ---")
        for (host, ip), cs in sorted(by_ip.items()):
            if len(cs) < 2:
                continue
            wrs = [(c["race"]["win_rate"] or 0.0) * 100 for c in cs]
            hi, lo = max(wrs), min(wrs)
            ratio = (hi / lo) if lo > 0 else float("inf") if hi > 0 else 1.0
            parts = " | ".join(
                f"#{c['label'].split('#')[-1]}:{(c['race']['win_rate'] or 0.0)*100:.1f}%({c['race']['wins']}w,lag50={fmt_us((c['race'].get('lag') or {}).get('p50_us'))})"
                for c in cs
            )
            print(f"    {host:28s} {ip:20s} ratio={ratio:5.1f}x :: {parts}")
        # Cross-host comparison (if multiple hosts)
        by_host = defaultdict(list)
        for c in contenders:
            by_host[c["label"].split("@")[0]].append(c)
        if len(by_host) > 1:
            print("  --- Cross-Host Aggregate Wins ---")
            tot_wins = sum(c["race"]["wins"] for c in contenders) or 1
            for host, cs in sorted(by_host.items()):
                hw = sum(c["race"]["wins"] for c in cs)
                seen = sum(c["race"]["keys_seen"] for c in cs)
                conns_ok = sum(1 for c in cs if c["race"]["keys_seen"] > 0)
                print(f"    {host:30s} conns={conns_ok}/{len(cs)} total_wins={hw:5d} ({hw/tot_wins*100:5.1f}%) total_seen={seen}")


if __name__ == "__main__":
    main()
