#!/usr/bin/env python3
"""
Squad 6: Live Multi-RPC WebSocket Arrival Race Benchmark.
Races 2-4 distinct public WebSocket RPC endpoints simultaneously on multiple chains
(Base, Arbitrum, Sonic, Ethereum, Unichain) for `eth_subscribe("newHeads")` plus
races 3 independent WS connections to Hyperliquid L1 (`allMids`) to compare:
  - Multi-provider RPC racing (different infra providers on same chain)
  - Multi-connection single-host racing (Hyperliquid L1)

Stamps `time.monotonic_ns()` immediately on frame arrival BEFORE JSON parsing.

Run via:
  uv run --with websockets python3 research/defi/scripts/squad6/bench_ws_race.py
"""

from __future__ import annotations

import asyncio
import json
import math
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import websockets

RAW_DIR = Path("research/defi/raw/squad6")

EVM_RACES: list[dict[str, Any]] = [
    {
        "chain": "base",
        "duration_s": 45,
        "endpoints": [
            ("publicnode", "wss://base-rpc.publicnode.com"),
            ("drpc", "wss://base.drpc.org"),
            ("callstatic", "wss://base.callstaticrpc.com"),
        ],
    },
    {
        "chain": "arbitrum",
        "duration_s": 40,
        "endpoints": [
            ("publicnode", "wss://arbitrum-one-rpc.publicnode.com"),
            ("drpc", "wss://arbitrum.drpc.org"),
            ("offchain-official", "wss://arb1.arbitrum.io/ws"),
        ],
    },
    {
        "chain": "sonic",
        "duration_s": 45,
        "endpoints": [
            ("publicnode", "wss://sonic-rpc.publicnode.com"),
            ("drpc", "wss://sonic.drpc.org"),
            ("soniclabs-official", "wss://rpc.soniclabs.com"),
        ],
    },
    {
        "chain": "ethereum",
        "duration_s": 65,
        "endpoints": [
            ("publicnode", "wss://ethereum-rpc.publicnode.com"),
            ("drpc", "wss://eth.drpc.org"),
            ("callstatic", "wss://ethereum.callstaticrpc.com"),
        ],
    },
    {
        "chain": "unichain",
        "duration_s": 40,
        "endpoints": [
            ("publicnode", "wss://unichain-rpc.publicnode.com"),
            ("drpc", "wss://unichain.drpc.org"),
        ],
    },
]


def percentile(values: list[float], p: float) -> float | None:
    if not values:
        return None
    s = sorted(values)
    k = (len(s) - 1) * (p / 100.0)
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return round(s[int(k)], 3)
    return round(s[f] + (s[c] - s[f]) * (k - f), 3)


async def race_evm_chain(spec: dict[str, Any]) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    chain = spec["chain"]
    duration_s = spec["duration_s"]
    endpoints: list[tuple[str, str]] = spec["endpoints"]

    utc_start = datetime.now(timezone.utc).isoformat()
    origin_mono = time.monotonic_ns()
    origin_wall_ns = time.time_ns()

    # key: (block_num, block_hash) -> {provider: (recv_mono_ns, recv_wall_ns, block_ts_s)}
    arrivals: dict[tuple[int, str], dict[str, tuple[int, int, int]]] = defaultdict(dict)
    ep_status: dict[str, dict[str, Any]] = {}
    stop_event = asyncio.Event()

    async def listener(name: str, url: str) -> None:
        st: dict[str, Any] = {
            "provider": name,
            "url": url,
            "connected": False,
            "connect_ms": None,
            "sub_ack_ms": None,
            "frames_received": 0,
            "heads_received": 0,
            "disconnects": 0,
            "errors": [],
        }
        ep_status[name] = st
        t0 = time.monotonic_ns()
        try:
            async with websockets.connect(
                url,
                open_timeout=8.0,
                ping_interval=20.0,
                ping_timeout=10.0,
                max_size=4 * 1024 * 1024,
            ) as ws:
                st["connect_ms"] = round((time.monotonic_ns() - t0) / 1e6, 3)
                st["connected"] = True
                t_sub = time.monotonic_ns()
                await ws.send(
                    json.dumps(
                        {
                            "jsonrpc": "2.0",
                            "id": 1,
                            "method": "eth_subscribe",
                            "params": ["newHeads"],
                        }
                    )
                )
                while not stop_event.is_set():
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=1.0)
                    except asyncio.TimeoutError:
                        continue
                    recv_mono = time.monotonic_ns()
                    recv_wall = origin_wall_ns + (recv_mono - origin_mono)
                    st["frames_received"] += 1
                    try:
                        msg = json.loads(raw)
                    except Exception as e:
                        st["errors"].append(f"json_err: {e}")
                        continue
                    if msg.get("id") == 1:
                        if "error" in msg:
                            st["errors"].append(f"sub_error: {msg['error']}")
                            return
                        st["sub_ack_ms"] = round((recv_mono - t_sub) / 1e6, 3)
                        continue
                    if msg.get("method") == "eth_subscription":
                        res = msg.get("params", {}).get("result")
                        if isinstance(res, dict) and "number" in res and "hash" in res:
                            bnum = int(res["number"], 16)
                            bhash = str(res["hash"])
                            bts = int(res.get("timestamp", "0x0"), 16)
                            st["heads_received"] += 1
                            key = (bnum, bhash)
                            if name not in arrivals[key]:
                                arrivals[key][name] = (recv_mono, recv_wall, bts)
        except Exception as e:
            st["disconnects"] += 1
            st["errors"].append(f"{type(e).__name__}: {str(e)[:180]}")

    tasks = [asyncio.create_task(listener(n, u)) for n, u in endpoints]
    await asyncio.sleep(duration_s)
    stop_event.set()
    await asyncio.gather(*tasks, return_exceptions=True)

    utc_end = datetime.now(timezone.utc).isoformat()

    # Analyze contested blocks (arrived at >= 2 distinct endpoints)
    provider_names = [n for n, _ in endpoints]
    wins = {n: 0 for n in provider_names}
    leads_over_runner_up_ms: list[float] = []
    leads_over_slowest_ms: list[float] = []
    per_ep_lead_ms: dict[str, list[float]] = {n: [] for n in provider_names}
    per_ep_lag_ms: dict[str, list[float]] = {n: [] for n in provider_names}
    per_ep_prop_ms: dict[str, list[float]] = {n: [] for n in provider_names}
    contested = 0
    total_unique_heads = len(arrivals)
    block_numbers_seen: dict[int, set[str]] = defaultdict(set)
    event_rows: list[dict[str, Any]] = []

    for (bnum, bhash), ep_map in sorted(arrivals.items()):
        block_numbers_seen[bnum].add(bhash)
        ordered = sorted(ep_map.items(), key=lambda kv: kv[1][0])
        winner_name, (win_mono, win_wall, bts) = ordered[0]
        for ep_name, (m_ns, w_ns, ts_s) in ordered:
            if ts_s > 0:
                prop_ms = (w_ns - ts_s * 1_000_000_000) / 1e6
                per_ep_prop_ms[ep_name].append(round(prop_ms, 3))

        row: dict[str, Any] = {
            "chain": chain,
            "block_number": bnum,
            "block_hash_short": bhash[:12],
            "block_ts_s": bts,
            "contenders": len(ordered),
            "winner": winner_name,
            "arrivals_delta_ms": {
                ep_name: round((m_ns - win_mono) / 1e6, 3) for ep_name, (m_ns, _, _) in ordered
            },
        }
        event_rows.append(row)

        if len(ordered) >= 2:
            contested += 1
            wins[winner_name] += 1
            runner_mono = ordered[1][1][0]
            slowest_mono = ordered[-1][1][0]
            lead_2 = round((runner_mono - win_mono) / 1e6, 3)
            lead_last = round((slowest_mono - win_mono) / 1e6, 3)
            leads_over_runner_up_ms.append(lead_2)
            leads_over_slowest_ms.append(lead_last)
            per_ep_lead_ms[winner_name].append(lead_2)
            for ep_name, (m_ns, _, _) in ordered[1:]:
                per_ep_lag_ms[ep_name].append(round((m_ns - win_mono) / 1e6, 3))

    reorg_blocks = sum(1 for hashes in block_numbers_seen.values() if len(hashes) > 1)

    per_provider_summary: dict[str, Any] = {}
    for n in provider_names:
        st = ep_status[n]
        w = wins[n]
        per_provider_summary[n] = {
            **st,
            "wins": w,
            "win_pct": round(100.0 * w / contested, 2) if contested > 0 else 0.0,
            "lead_when_winner_p50_ms": percentile(per_ep_lead_ms[n], 50),
            "lead_when_winner_p95_ms": percentile(per_ep_lead_ms[n], 95),
            "lag_when_loser_p50_ms": percentile(per_ep_lag_ms[n], 50),
            "lag_when_loser_p95_ms": percentile(per_ep_lag_ms[n], 95),
            "prop_from_block_ts_p50_ms": percentile(per_ep_prop_ms[n], 50),
        }

    summary = {
        "chain": chain,
        "utc_start": utc_start,
        "utc_end": utc_end,
        "duration_s": duration_s,
        "total_unique_heads": total_unique_heads,
        "contested_heads": contested,
        "reorg_or_multi_hash_blocks": reorg_blocks,
        "race_lead_over_runner_up_ms": {
            "p50": percentile(leads_over_runner_up_ms, 50),
            "p95": percentile(leads_over_runner_up_ms, 95),
            "max": round(max(leads_over_runner_up_ms), 3) if leads_over_runner_up_ms else None,
        },
        "race_lead_over_slowest_ms": {
            "p50": percentile(leads_over_slowest_ms, 50),
            "p95": percentile(leads_over_slowest_ms, 95),
            "max": round(max(leads_over_slowest_ms), 3) if leads_over_slowest_ms else None,
        },
        "providers": per_provider_summary,
    }
    return summary, event_rows


async def race_hyperliquid_l1(duration_s: int = 30, conns: int = 3) -> dict[str, Any]:
    """Race N independent WS connections to wss://api.hyperliquid.xyz/ws on allMids."""
    url = "wss://api.hyperliquid.xyz/ws"
    utc_start = datetime.now(timezone.utc).isoformat()
    arrivals: dict[str, dict[str, int]] = defaultdict(dict)
    conn_stats: dict[str, dict[str, Any]] = {}
    stop_event = asyncio.Event()

    async def worker(cid: int) -> None:
        name = f"conn-{cid}"
        st: dict[str, Any] = {
            "conn_id": cid,
            "connected": False,
            "connect_ms": None,
            "updates": 0,
            "errors": [],
        }
        conn_stats[name] = st
        t0 = time.monotonic_ns()
        try:
            async with websockets.connect(url, open_timeout=8.0, ping_interval=20.0) as ws:
                st["connect_ms"] = round((time.monotonic_ns() - t0) / 1e6, 3)
                st["connected"] = True
                await ws.send(json.dumps({"method": "subscribe", "subscription": {"type": "allMids"}}))
                while not stop_event.is_set():
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=1.0)
                    except asyncio.TimeoutError:
                        continue
                    recv_mono = time.monotonic_ns()
                    msg = json.loads(raw)
                    if msg.get("channel") == "allMids":
                        mids = msg.get("data", {}).get("mids", {})
                        # Fingerprint key: BTC+ETH+SOL+HYPE mids
                        fp = f"{mids.get('BTC')}|{mids.get('ETH')}|{mids.get('SOL')}|{mids.get('HYPE')}"
                        st["updates"] += 1
                        if name not in arrivals[fp]:
                            arrivals[fp][name] = recv_mono
        except Exception as e:
            st["errors"].append(f"{type(e).__name__}: {str(e)[:150]}")

    tasks = [asyncio.create_task(worker(i)) for i in range(conns)]
    await asyncio.sleep(duration_s)
    stop_event.set()
    await asyncio.gather(*tasks, return_exceptions=True)

    wins = {f"conn-{i}": 0 for i in range(conns)}
    lead_2_ms: list[float] = []
    lead_last_ms: list[float] = []
    contested = 0
    for fp, cmap in arrivals.items():
        if len(cmap) >= 2:
            contested += 1
            ordered = sorted(cmap.items(), key=lambda kv: kv[1])
            wins[ordered[0][0]] += 1
            lead_2_ms.append(round((ordered[1][1] - ordered[0][1]) / 1e6, 3))
            lead_last_ms.append(round((ordered[-1][1] - ordered[0][1]) / 1e6, 3))

    return {
        "chain": "hyperliquid-l1-ws",
        "url": url,
        "subscription": "allMids",
        "conns": conns,
        "utc_start": utc_start,
        "utc_end": datetime.now(timezone.utc).isoformat(),
        "duration_s": duration_s,
        "unique_fingerprints": len(arrivals),
        "contested": contested,
        "wins": wins,
        "race_lead_over_runner_up_ms": {
            "p50": percentile(lead_2_ms, 50),
            "p95": percentile(lead_2_ms, 95),
            "max": round(max(lead_2_ms), 3) if lead_2_ms else None,
        },
        "race_lead_over_slowest_ms": {
            "p50": percentile(lead_last_ms, 50),
            "p95": percentile(lead_last_ms, 95),
            "max": round(max(lead_last_ms), 3) if lead_last_ms else None,
        },
        "connections": conn_stats,
    }


async def main() -> None:
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    utc_start = datetime.now(timezone.utc).isoformat()
    summaries: list[dict[str, Any]] = []
    all_events: list[dict[str, Any]] = []

    # Run EVM races sequentially across chains so we don't collide on publicnode/drpc WS limits
    for spec in EVM_RACES:
        print(f"Racing {spec['chain']} ({spec['duration_s']}s)...", flush=True)
        summary, rows = await race_evm_chain(spec)
        summaries.append(summary)
        all_events.extend(rows)
        print(
            f"  -> {spec['chain']}: unique={summary['total_unique_heads']} "
            f"contested={summary['contested_heads']} "
            f"lead_vs_2nd_p50={summary['race_lead_over_runner_up_ms']['p50']}ms "
            f"lead_vs_2nd_p95={summary['race_lead_over_runner_up_ms']['p95']}ms "
            f"lead_vs_slowest_p50={summary['race_lead_over_slowest_ms']['p50']}ms",
            flush=True,
        )

    print("Racing hyperliquid-l1-ws (30s, 3 conns)...", flush=True)
    hl_summary = await race_hyperliquid_l1(duration_s=30, conns=3)
    print(
        f"  -> hyperliquid-l1-ws: contested={hl_summary['contested']} "
        f"lead_vs_2nd_p50={hl_summary['race_lead_over_runner_up_ms']['p50']}ms "
        f"lead_vs_slowest_p50={hl_summary['race_lead_over_slowest_ms']['p50']}ms",
        flush=True,
    )

    out_summary = {
        "benchmark": "squad6_ws_arrival_race",
        "utc_start": utc_start,
        "utc_end": datetime.now(timezone.utc).isoformat(),
        "evm_races": summaries,
        "hyperliquid_l1_race": hl_summary,
    }
    (RAW_DIR / "ws_race_summary.json").write_text(json.dumps(out_summary, indent=2))
    with (RAW_DIR / "ws_race_events.jsonl").open("w") as f:
        for row in all_events:
            f.write(json.dumps(row) + "\n")
    print(f"Saved summary + {len(all_events)} event rows to {RAW_DIR}")


if __name__ == "__main__":
    asyncio.run(main())
