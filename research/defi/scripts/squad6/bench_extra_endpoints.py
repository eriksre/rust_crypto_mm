#!/usr/bin/env python3
"""
Squad 6: Supplemental HTTP RPC + Sui GraphQL + HyperEVM WS capability probe.
Tests non-overlapping providers (Sui GraphQL, Tenderly public gateways, Merkle,
Flashbots Protect RPC, MeowRPC, HyperEVM WS support).

Run via:
  uv run --with httpx --with websockets python3 research/defi/scripts/squad6/bench_extra_endpoints.py
"""

from __future__ import annotations

import asyncio
import json
import math
import statistics
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx
import websockets

RAW_DIR = Path("research/defi/raw/squad6")
WARM_N = 15
DELAY_S = 0.06
TIMEOUT_S = 8.0


def percentile(vals: list[float], p: float) -> float | None:
    if not vals:
        return None
    s = sorted(vals)
    k = (len(s) - 1) * (p / 100.0)
    f, c = math.floor(k), math.ceil(k)
    return round(s[int(k)] if f == c else s[f] + (s[c] - s[f]) * (k - f), 3)


EXTRA_HTTP = [
    ("sui", "mysten-graphql", "https://graphql.mainnet.sui.io/graphql", "sui_graphql"),
    ("ethereum", "flashbots-rpc", "https://rpc.flashbots.net", "evm"),
    ("ethereum", "merkle", "https://eth.merkle.io", "evm"),
    ("ethereum", "tenderly-gateway", "https://mainnet.gateway.tenderly.co", "evm"),
    ("base", "tenderly-gateway", "https://base.gateway.tenderly.co", "evm"),
    ("base", "meowrpc", "https://base.meowrpc.com", "evm"),
    ("arbitrum", "tenderly-gateway", "https://arbitrum.gateway.tenderly.co", "evm"),
    ("arbitrum", "meowrpc", "https://arbitrum.meowrpc.com", "evm"),
]

HYPEREVM_WS_CANDIDATES = [
    ("hyperliquid-official-ws", "wss://rpc.hyperliquid.xyz/evm"),
    ("hyperliquid-ws-path", "wss://rpc.hyperliquid.xyz/ws"),
    ("purroofgroup-ws", "wss://rpc.purroofgroup.com"),
]


async def probe_http(chain: str, provider: str, url: str, kind: str) -> dict[str, Any]:
    rec: dict[str, Any] = {
        "chain": chain,
        "provider": provider,
        "url": url,
        "kind": kind,
        "utc_start": datetime.now(timezone.utc).isoformat(),
        "cold_ms": None,
        "warm_target_n": WARM_N,
        "warm_ok": 0,
        "warm_fail": 0,
        "http_429_count": 0,
        "warm_p50_ms": None,
        "warm_p95_ms": None,
        "warm_min_ms": None,
        "warm_max_ms": None,
        "last_result": None,
        "cf_ray": None,
        "server": None,
        "errors": [],
    }
    payload = (
        {"query": "{ checkpoint { sequenceNumber } }"}
        if kind == "sui_graphql"
        else {"jsonrpc": "2.0", "id": 1, "method": "eth_blockNumber", "params": []}
    )
    async with httpx.AsyncClient(
        http2=False,
        timeout=httpx.Timeout(TIMEOUT_S),
        headers={"Content-Type": "application/json"},
    ) as client:
        t0 = time.monotonic_ns()
        try:
            r = await client.post(url, json=payload)
            rec["cold_ms"] = round((time.monotonic_ns() - t0) / 1e6, 3)
            rec["cf_ray"] = r.headers.get("cf-ray")
            rec["server"] = r.headers.get("server")
            if r.status_code != 200:
                if r.status_code == 429:
                    rec["http_429_count"] += 1
                rec["errors"].append(f"cold: HTTP {r.status_code} {r.text[:140]}")
                rec["utc_end"] = datetime.now(timezone.utc).isoformat()
                return rec
        except Exception as e:
            rec["errors"].append(f"cold: {type(e).__name__}: {e}")
            rec["utc_end"] = datetime.now(timezone.utc).isoformat()
            return rec

        samples: list[float] = []
        consec = 0
        for i in range(WARM_N):
            await asyncio.sleep(DELAY_S)
            ts = time.monotonic_ns()
            try:
                r = await client.post(url, json=payload)
                dt = round((time.monotonic_ns() - ts) / 1e6, 3)
                if r.status_code == 429:
                    rec["http_429_count"] += 1
                    rec["warm_fail"] += 1
                    consec += 1
                elif r.status_code != 200:
                    rec["warm_fail"] += 1
                    consec += 1
                    if len(rec["errors"]) < 4:
                        rec["errors"].append(f"warm[{i}]: HTTP {r.status_code}")
                else:
                    body = r.json()
                    if kind == "sui_graphql":
                        seq = body.get("data", {}).get("checkpoint", {}).get("sequenceNumber")
                        if seq is not None:
                            rec["warm_ok"] += 1
                            rec["last_result"] = str(seq)
                            samples.append(dt)
                            consec = 0
                        else:
                            rec["warm_fail"] += 1
                            consec += 1
                            if len(rec["errors"]) < 4:
                                rec["errors"].append(f"warm[{i}]: {str(body)[:120]}")
                    else:
                        res = body.get("result")
                        if isinstance(res, str) and res.startswith("0x"):
                            rec["warm_ok"] += 1
                            rec["last_result"] = str(int(res, 16))
                            samples.append(dt)
                            consec = 0
                        else:
                            rec["warm_fail"] += 1
                            consec += 1
                            if len(rec["errors"]) < 4:
                                rec["errors"].append(f"warm[{i}]: {str(body)[:120]}")
            except Exception as e:
                rec["warm_fail"] += 1
                consec += 1
                if len(rec["errors"]) < 4:
                    rec["errors"].append(f"warm[{i}]: {type(e).__name__}: {e}")
            if consec >= 3:
                break
        if samples:
            rec["warm_p50_ms"] = percentile(samples, 50)
            rec["warm_p95_ms"] = percentile(samples, 95)
            rec["warm_min_ms"] = round(min(samples), 3)
            rec["warm_max_ms"] = round(max(samples), 3)
    rec["utc_end"] = datetime.now(timezone.utc).isoformat()
    print(
        f"[{chain:10s}] {provider:18s} ok={rec['warm_ok']}/{WARM_N} "
        f"p50={rec['warm_p50_ms']}ms p95={rec['warm_p95_ms']}ms 429={rec['http_429_count']}",
        flush=True,
    )
    return rec


async def probe_hyperevm_ws(name: str, url: str) -> dict[str, Any]:
    out: dict[str, Any] = {
        "provider": name,
        "url": url,
        "utc": datetime.now(timezone.utc).isoformat(),
        "ws_upgrade_ok": False,
        "new_heads_supported": False,
        "detail": None,
    }
    try:
        async with websockets.connect(url, open_timeout=6.0) as ws:
            out["ws_upgrade_ok"] = True
            await ws.send(
                json.dumps({"jsonrpc": "2.0", "id": 1, "method": "eth_subscribe", "params": ["newHeads"]})
            )
            raw = await asyncio.wait_for(ws.recv(), timeout=5.0)
            msg = json.loads(raw)
            if "result" in msg and not msg.get("error"):
                out["new_heads_supported"] = True
                out["detail"] = f"sub_id={msg['result']}"
            else:
                out["detail"] = str(msg)[:200]
    except Exception as e:
        out["detail"] = f"{type(e).__name__}: {str(e)[:180]}"
    print(f"[hyperevm-ws] {name:24s} upgrade={out['ws_upgrade_ok']} newHeads={out['new_heads_supported']} -> {out['detail']}", flush=True)
    return out


async def main() -> None:
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    http_res = await asyncio.gather(*(probe_http(*row) for row in EXTRA_HTTP))
    ws_res = await asyncio.gather(*(probe_hyperevm_ws(n, u) for n, u in HYPEREVM_WS_CANDIDATES))
    out = {
        "benchmark": "squad6_extra_endpoints_and_hyperevm_ws",
        "utc": datetime.now(timezone.utc).isoformat(),
        "http_results": http_res,
        "hyperevm_ws_probe": ws_res,
    }
    (RAW_DIR / "extra_endpoints_bench.json").write_text(json.dumps(out, indent=2))
    print(f"Saved to {RAW_DIR / 'extra_endpoints_bench.json'}")


if __name__ == "__main__":
    asyncio.run(main())
