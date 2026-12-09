#!/usr/bin/env python3
"""
Squad 6: HyperEVM 2-way WS `newHeads` race + Hyperliquid L1 3-conn WS `trades` race.
Run via:
  uv run --with websockets python3 research/defi/scripts/squad6/bench_hyperevm_hl_ws.py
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


def percentile(vals: list[float], p: float) -> float | None:
    if not vals:
        return None
    s = sorted(vals)
    k = (len(s) - 1) * (p / 100.0)
    f, c = math.floor(k), math.ceil(k)
    return round(s[int(k)] if f == c else s[f] + (s[c] - s[f]) * (k - f), 3)


async def race_hyperevm(duration_s: int = 35) -> dict[str, Any]:
    endpoints = [
        ("purroofgroup", "wss://rpc.purroofgroup.com"),
        ("drpc", "wss://hyperliquid.drpc.org"),
    ]
    utc_start = datetime.now(timezone.utc).isoformat()
    origin_mono = time.monotonic_ns()
    origin_wall = time.time_ns()
    arrivals: dict[tuple[int, str], dict[str, tuple[int, int, int]]] = defaultdict(dict)
    ep_status: dict[str, dict[str, Any]] = {}
    stop = asyncio.Event()

    async def listener(name: str, url: str) -> None:
        st: dict[str, Any] = {
            "provider": name,
            "url": url,
            "connected": False,
            "connect_ms": None,
            "sub_ack_ms": None,
            "heads_received": 0,
            "disconnects": 0,
            "errors": [],
        }
        ep_status[name] = st
        t0 = time.monotonic_ns()
        try:
            async with websockets.connect(url, open_timeout=8.0, ping_interval=20.0) as ws:
                st["connect_ms"] = round((time.monotonic_ns() - t0) / 1e6, 3)
                st["connected"] = True
                t_sub = time.monotonic_ns()
                await ws.send(
                    json.dumps({"jsonrpc": "2.0", "id": 1, "method": "eth_subscribe", "params": ["newHeads"]})
                )
                while not stop.is_set():
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=1.0)
                    except asyncio.TimeoutError:
                        continue
                    mono = time.monotonic_ns()
                    wall = origin_wall + (mono - origin_mono)
                    msg = json.loads(raw)
                    if msg.get("id") == 1:
                        if "error" in msg:
                            st["errors"].append(f"sub_error: {msg['error']}")
                            return
                        st["sub_ack_ms"] = round((mono - t_sub) / 1e6, 3)
                        continue
                    if msg.get("method") == "eth_subscription":
                        res = msg.get("params", {}).get("result")
                        if isinstance(res, dict) and "number" in res and "hash" in res:
                            bnum = int(res["number"], 16)
                            bhash = str(res["hash"])
                            bts = int(res.get("timestamp", "0x0"), 16)
                            st["heads_received"] += 1
                            if name not in arrivals[(bnum, bhash)]:
                                arrivals[(bnum, bhash)][name] = (mono, wall, bts)
        except Exception as e:
            st["disconnects"] += 1
            st["errors"].append(f"{type(e).__name__}: {str(e)[:160]}")

    tasks = [asyncio.create_task(listener(n, u)) for n, u in endpoints]
    await asyncio.sleep(duration_s)
    stop.set()
    await asyncio.gather(*tasks, return_exceptions=True)

    wins = {n: 0 for n, _ in endpoints}
    leads: list[float] = []
    per_lead: dict[str, list[float]] = {n: [] for n, _ in endpoints}
    per_lag: dict[str, list[float]] = {n: [] for n, _ in endpoints}
    contested = 0
    for _, emap in sorted(arrivals.items()):
        if len(emap) >= 2:
            contested += 1
            ordered = sorted(emap.items(), key=lambda kv: kv[1][0])
            w_name, (w_mono, _, _) = ordered[0]
            l_name, (l_mono, _, _) = ordered[1]
            dt = round((l_mono - w_mono) / 1e6, 3)
            wins[w_name] += 1
            leads.append(dt)
            per_lead[w_name].append(dt)
            per_lag[l_name].append(dt)

    return {
        "chain": "hyperevm",
        "utc_start": utc_start,
        "utc_end": datetime.now(timezone.utc).isoformat(),
        "duration_s": duration_s,
        "total_unique_heads": len(arrivals),
        "contested_heads": contested,
        "race_lead_over_runner_up_ms": {
            "p50": percentile(leads, 50),
            "p95": percentile(leads, 95),
            "max": round(max(leads), 3) if leads else None,
        },
        "providers": {
            n: {
                **ep_status[n],
                "wins": wins[n],
                "win_pct": round(100.0 * wins[n] / contested, 2) if contested else 0.0,
                "lead_p50_ms": percentile(per_lead[n], 50),
                "lead_p95_ms": percentile(per_lead[n], 95),
                "lag_p50_ms": percentile(per_lag[n], 50),
                "lag_p95_ms": percentile(per_lag[n], 95),
            }
            for n, _ in endpoints
        },
    }


async def race_hl_trades(duration_s: int = 35, conns: int = 3) -> dict[str, Any]:
    url = "wss://api.hyperliquid.xyz/ws"
    utc_start = datetime.now(timezone.utc).isoformat()
    arrivals: dict[int, dict[str, int]] = defaultdict(dict)
    conn_stats: dict[str, dict[str, Any]] = {}
    stop = asyncio.Event()

    async def worker(cid: int) -> None:
        name = f"conn-{cid}"
        st: dict[str, Any] = {
            "conn_id": cid,
            "connected": False,
            "connect_ms": None,
            "trades_received": 0,
            "errors": [],
        }
        conn_stats[name] = st
        t0 = time.monotonic_ns()
        try:
            async with websockets.connect(url, open_timeout=8.0, ping_interval=20.0) as ws:
                st["connect_ms"] = round((time.monotonic_ns() - t0) / 1e6, 3)
                st["connected"] = True
                for coin in ("BTC", "ETH", "SOL", "HYPE"):
                    await ws.send(
                        json.dumps({"method": "subscribe", "subscription": {"type": "trades", "coin": coin}})
                    )
                while not stop.is_set():
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=1.0)
                    except asyncio.TimeoutError:
                        continue
                    mono = time.monotonic_ns()
                    msg = json.loads(raw)
                    if msg.get("channel") == "trades":
                        for tr in msg.get("data", []):
                            tid = tr.get("tid")
                            if tid is not None:
                                st["trades_received"] += 1
                                if name not in arrivals[int(tid)]:
                                    arrivals[int(tid)][name] = mono
        except Exception as e:
            st["errors"].append(f"{type(e).__name__}: {str(e)[:150]}")

    tasks = [asyncio.create_task(worker(i)) for i in range(conns)]
    await asyncio.sleep(duration_s)
    stop.set()
    await asyncio.gather(*tasks, return_exceptions=True)

    wins = {f"conn-{i}": 0 for i in range(conns)}
    lead_2: list[float] = []
    lead_last: list[float] = []
    contested = 0
    for tid, cmap in arrivals.items():
        if len(cmap) >= 2:
            contested += 1
            ordered = sorted(cmap.items(), key=lambda kv: kv[1])
            wins[ordered[0][0]] += 1
            lead_2.append(round((ordered[1][1] - ordered[0][1]) / 1e6, 3))
            lead_last.append(round((ordered[-1][1] - ordered[0][1]) / 1e6, 3))

    return {
        "chain": "hyperliquid-l1-ws-trades",
        "url": url,
        "coins": ["BTC", "ETH", "SOL", "HYPE"],
        "conns": conns,
        "utc_start": utc_start,
        "utc_end": datetime.now(timezone.utc).isoformat(),
        "duration_s": duration_s,
        "unique_trades": len(arrivals),
        "contested": contested,
        "wins": wins,
        "race_lead_over_runner_up_ms": {
            "p50": percentile(lead_2, 50),
            "p95": percentile(lead_2, 95),
            "max": round(max(lead_2), 3) if lead_2 else None,
        },
        "race_lead_over_slowest_ms": {
            "p50": percentile(lead_last, 50),
            "p95": percentile(lead_last, 95),
            "max": round(max(lead_last), 3) if lead_last else None,
        },
        "connections": conn_stats,
    }


async def main() -> None:
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    hevm, hl = await asyncio.gather(race_hyperevm(35), race_hl_trades(35, 3))
    print(
        f"HyperEVM: unique={hevm['total_unique_heads']} contested={hevm['contested_heads']} "
        f"lead_p50={hevm['race_lead_over_runner_up_ms']['p50']}ms p95={hevm['race_lead_over_runner_up_ms']['p95']}ms"
    )
    print(
        f"Hyperliquid L1 trades: unique={hl['unique_trades']} contested={hl['contested']} "
        f"wins={hl['wins']} lead_vs_2nd_p50={hl['race_lead_over_runner_up_ms']['p50']}ms "
        f"lead_vs_slowest_p50={hl['race_lead_over_slowest_ms']['p50']}ms p95={hl['race_lead_over_slowest_ms']['p95']}ms"
    )
    out = {"hyperevm_ws_race": hevm, "hyperliquid_l1_trades_race": hl}
    (RAW_DIR / "hyperevm_and_hl_ws_race.json").write_text(json.dumps(out, indent=2))
    print(f"Saved to {RAW_DIR / 'hyperevm_and_hl_ws_race.json'}")


if __name__ == "__main__":
    asyncio.run(main())
