#!/usr/bin/env python3
"""
Squad 6: Live Multi-RPC HTTP Keep-Alive Latency & Reliability Benchmark.
Measures cold connect + N>=20 warm keep-alive JSON-RPC latencies + warm eth_call
across public/free endpoints on HyperEVM, Hyperliquid Info, Base, Arbitrum,
Sonic, Unichain, Ethereum, Solana, and Sui.

Run via:
  uv run --with httpx python3 research/defi/scripts/squad6/bench_http_rpc.py
"""

from __future__ import annotations

import asyncio
import json
import math
import socket
import statistics
import time
from collections import defaultdict
from dataclasses import dataclass, asdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import httpx

WARM_SAMPLES = 20
ETH_CALL_SAMPLES = 10
INTER_CALL_DELAY_S = 0.06
TIMEOUT_S = 8.0
MULTICALL3_ADDR = "0xcA11bde05977b3631167028862bE2a173976CA11"
MULTICALL3_GET_BLOCK_NUM_DATA = "0x42cbb15c"  # getBlockNumber()

RAW_DIR = Path("research/defi/raw/squad6")


@dataclass(frozen=True)
class EndpointSpec:
    chain: str
    provider: str
    url: str
    kind: str  # "evm" | "solana" | "sui" | "hyperliquid_info"
    expected_chain_id: int | None = None


ENDPOINTS: list[EndpointSpec] = [
    # HyperEVM (chainId 999)
    EndpointSpec("hyperevm", "hyperliquid-official", "https://rpc.hyperliquid.xyz/evm", "evm", 999),
    EndpointSpec("hyperevm", "hyperlend", "https://rpc.hyperlend.finance", "evm", 999),
    EndpointSpec("hyperevm", "drpc", "https://hyperliquid.drpc.org", "evm", 999),
    EndpointSpec("hyperevm", "purroofgroup", "https://rpc.purroofgroup.com", "evm", 999),
    # Hyperliquid L1 Info API
    EndpointSpec("hyperliquid-l1", "hyperliquid-info", "https://api.hyperliquid.xyz/info", "hyperliquid_info"),
    # Base (chainId 8453)
    EndpointSpec("base", "coinbase-official", "https://mainnet.base.org", "evm", 8453),
    EndpointSpec("base", "publicnode", "https://base-rpc.publicnode.com", "evm", 8453),
    EndpointSpec("base", "llamarpc", "https://base.llamarpc.com", "evm", 8453),
    EndpointSpec("base", "drpc", "https://base.drpc.org", "evm", 8453),
    EndpointSpec("base", "1rpc", "https://1rpc.io/base", "evm", 8453),
    # Arbitrum One (chainId 42161)
    EndpointSpec("arbitrum", "offchain-official", "https://arb1.arbitrum.io/rpc", "evm", 42161),
    EndpointSpec("arbitrum", "publicnode", "https://arbitrum-one-rpc.publicnode.com", "evm", 42161),
    EndpointSpec("arbitrum", "llamarpc", "https://arbitrum.llamarpc.com", "evm", 42161),
    EndpointSpec("arbitrum", "drpc", "https://arbitrum.drpc.org", "evm", 42161),
    EndpointSpec("arbitrum", "1rpc", "https://1rpc.io/arb", "evm", 42161),
    # Sonic (chainId 146)
    EndpointSpec("sonic", "soniclabs-official", "https://rpc.soniclabs.com", "evm", 146),
    EndpointSpec("sonic", "publicnode", "https://sonic-rpc.publicnode.com", "evm", 146),
    EndpointSpec("sonic", "drpc", "https://sonic.drpc.org", "evm", 146),
    # Unichain (chainId 130)
    EndpointSpec("unichain", "uniswap-official", "https://mainnet.unichain.org", "evm", 130),
    EndpointSpec("unichain", "publicnode", "https://unichain-rpc.publicnode.com", "evm", 130),
    EndpointSpec("unichain", "drpc", "https://unichain.drpc.org", "evm", 130),
    # Ethereum (chainId 1)
    EndpointSpec("ethereum", "publicnode", "https://ethereum-rpc.publicnode.com", "evm", 1),
    EndpointSpec("ethereum", "llamarpc", "https://eth.llamarpc.com", "evm", 1),
    EndpointSpec("ethereum", "drpc", "https://eth.drpc.org", "evm", 1),
    EndpointSpec("ethereum", "1rpc", "https://1rpc.io/eth", "evm", 1),
    # Solana
    EndpointSpec("solana", "solana-official", "https://api.mainnet-beta.solana.com", "solana"),
    EndpointSpec("solana", "publicnode", "https://solana-rpc.publicnode.com", "solana"),
    EndpointSpec("solana", "drpc", "https://solana.drpc.org", "solana"),
    # Sui
    EndpointSpec("sui", "mysten-official", "https://fullnode.mainnet.sui.io:443", "sui"),
    EndpointSpec("sui", "publicnode", "https://sui-rpc.publicnode.com", "sui"),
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


def make_payload(spec: EndpointSpec, req_id: int) -> dict[str, Any]:
    if spec.kind == "evm":
        return {"jsonrpc": "2.0", "id": req_id, "method": "eth_blockNumber", "params": []}
    if spec.kind == "solana":
        return {"jsonrpc": "2.0", "id": req_id, "method": "getSlot", "params": [{"commitment": "processed"}]}
    if spec.kind == "sui":
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "method": "sui_getLatestCheckpointSequenceNumber",
            "params": [],
        }
    if spec.kind == "hyperliquid_info":
        return {"type": "allMids"}
    raise ValueError(f"unknown kind: {spec.kind}")


def parse_ok_result(spec: EndpointSpec, data: Any) -> tuple[bool, str | None, str | None]:
    if spec.kind == "hyperliquid_info":
        if isinstance(data, dict) and len(data) > 0 and "BTC" in data:
            return True, f"mids={len(data)},BTC={data['BTC']}", None
        return False, None, f"unexpected allMids shape: {str(data)[:120]}"
    if not isinstance(data, dict):
        return False, None, f"non-object json: {str(data)[:120]}"
    if "error" in data and data["error"] is not None:
        return False, None, f"rpc_error: {str(data['error'])[:160]}"
    if "result" not in data:
        return False, None, f"missing result: {str(data)[:120]}"
    res = data["result"]
    if spec.kind == "evm":
        if isinstance(res, str) and res.startswith("0x"):
            return True, str(int(res, 16)), None
        return False, None, f"bad evm hex result: {res}"
    return True, str(res), None


async def detect_vantage() -> dict[str, str]:
    info: dict[str, str] = {}
    try:
        async with httpx.AsyncClient(timeout=5.0) as client:
            r = await client.get("https://cloudflare.com/cdn-cgi/trace")
            for line in r.text.splitlines():
                if "=" in line:
                    k, v = line.split("=", 1)
                    if k in ("colo", "loc", "warp", "tls", "http"):
                        info[k] = v
    except Exception as e:
        info["error"] = str(e)
    return info


async def probe_one(spec: EndpointSpec, provider_locks: dict[str, asyncio.Lock]) -> dict[str, Any]:
    parsed = urlparse(spec.url)
    host = parsed.hostname or ""
    port = parsed.port or (443 if parsed.scheme == "https" else 80)

    # DNS timing + resolved IPs
    dns_ms: float | None = None
    resolved_ips: list[str] = []
    dns_err: str | None = None
    t0 = time.monotonic_ns()
    try:
        loop = asyncio.get_running_loop()
        infos = await asyncio.wait_for(
            loop.getaddrinfo(host, port, type=socket.SOCK_STREAM), timeout=TIMEOUT_S
        )
        dns_ms = round((time.monotonic_ns() - t0) / 1e6, 3)
        seen = set()
        for fam, _, _, _, sockaddr in infos:
            ip = sockaddr[0]
            if ip not in seen:
                seen.add(ip)
                resolved_ips.append(ip)
    except Exception as e:
        dns_ms = round((time.monotonic_ns() - t0) / 1e6, 3)
        dns_err = f"{type(e).__name__}: {e}"

    rec: dict[str, Any] = {
        "chain": spec.chain,
        "provider": spec.provider,
        "url": spec.url,
        "kind": spec.kind,
        "host": host,
        "resolved_ips": resolved_ips[:8],
        "dns_ms": dns_ms,
        "utc_start": datetime.now(timezone.utc).isoformat(),
        "cold_ms": None,
        "http_version": None,
        "cf_ray": None,
        "server": None,
        "chain_id_verified": None,
        "warm_target_n": WARM_SAMPLES,
        "warm_ok": 0,
        "warm_fail": 0,
        "http_429_count": 0,
        "rpc_error_count": 0,
        "warm_p50_ms": None,
        "warm_p95_ms": None,
        "warm_min_ms": None,
        "warm_max_ms": None,
        "warm_mean_ms": None,
        "warm_samples_ms": [],
        "last_result": None,
        "eth_call_ok": 0,
        "eth_call_fail": 0,
        "eth_call_p50_ms": None,
        "eth_call_p95_ms": None,
        "errors": [],
    }

    if dns_err:
        rec["errors"].append(f"dns: {dns_err}")
        rec["utc_end"] = datetime.now(timezone.utc).isoformat()
        return rec

    lock = provider_locks[spec.provider]
    async with lock:
        limits = httpx.Limits(max_connections=2, max_keepalive_connections=2, keepalive_expiry=30.0)
        headers = {"Content-Type": "application/json", "Accept": "application/json"}
        async with httpx.AsyncClient(
            http2=False,  # Match HTTP/1.1 keep-alive / rust reqwest baseline cleanly
            timeout=httpx.Timeout(TIMEOUT_S),
            limits=limits,
            headers=headers,
        ) as client:
            # 1. Cold call (fresh TCP + TLS + first JSON-RPC)
            payload = make_payload(spec, 1)
            t_start = time.monotonic_ns()
            try:
                resp = await client.post(spec.url, json=payload)
                elapsed_ms = round((time.monotonic_ns() - t_start) / 1e6, 3)
                rec["cold_ms"] = elapsed_ms
                rec["http_version"] = resp.http_version
                rec["cf_ray"] = resp.headers.get("cf-ray")
                rec["server"] = resp.headers.get("server")
                if resp.status_code == 429:
                    rec["http_429_count"] += 1
                    rec["errors"].append(f"cold: HTTP 429")
                elif resp.status_code >= 400:
                    rec["errors"].append(f"cold: HTTP {resp.status_code} {resp.text[:120]}")
                else:
                    ok, val, err = parse_ok_result(spec, resp.json())
                    if ok:
                        rec["last_result"] = val
                    else:
                        rec["rpc_error_count"] += 1
                        rec["errors"].append(f"cold: {err}")
            except Exception as e:
                rec["errors"].append(f"cold: {type(e).__name__}: {e}")
                rec["utc_end"] = datetime.now(timezone.utc).isoformat()
                return rec

            # Optional chainId verification for EVM
            if spec.kind == "evm" and spec.expected_chain_id is not None:
                try:
                    r_cid = await client.post(
                        spec.url,
                        json={"jsonrpc": "2.0", "id": 999, "method": "eth_chainId", "params": []},
                    )
                    if r_cid.status_code == 200:
                        j = r_cid.json()
                        if "result" in j and isinstance(j["result"], str):
                            got_cid = int(j["result"], 16)
                            rec["chain_id_verified"] = (got_cid == spec.expected_chain_id)
                            if got_cid != spec.expected_chain_id:
                                rec["errors"].append(
                                    f"chainId mismatch: expected {spec.expected_chain_id}, got {got_cid}"
                                )
                except Exception as e:
                    rec["errors"].append(f"chainId: {type(e).__name__}: {e}")

            # 2. Warm keep-alive calls
            warm_ms: list[float] = []
            consec_fail = 0
            for i in range(WARM_SAMPLES):
                await asyncio.sleep(INTER_CALL_DELAY_S)
                t_s = time.monotonic_ns()
                try:
                    resp = await client.post(spec.url, json=make_payload(spec, i + 2))
                    dt_ms = round((time.monotonic_ns() - t_s) / 1e6, 3)
                    if resp.status_code == 429:
                        rec["http_429_count"] += 1
                        rec["warm_fail"] += 1
                        consec_fail += 1
                        if len(rec["errors"]) < 5:
                            rec["errors"].append(f"warm[{i}]: HTTP 429")
                    elif resp.status_code >= 400:
                        rec["warm_fail"] += 1
                        consec_fail += 1
                        if len(rec["errors"]) < 5:
                            rec["errors"].append(f"warm[{i}]: HTTP {resp.status_code} {resp.text[:100]}")
                    else:
                        ok, val, err = parse_ok_result(spec, resp.json())
                        if ok:
                            rec["warm_ok"] += 1
                            rec["last_result"] = val
                            warm_ms.append(dt_ms)
                            consec_fail = 0
                        else:
                            rec["rpc_error_count"] += 1
                            rec["warm_fail"] += 1
                            consec_fail += 1
                            if len(rec["errors"]) < 5:
                                rec["errors"].append(f"warm[{i}]: {err}")
                except Exception as e:
                    rec["warm_fail"] += 1
                    consec_fail += 1
                    if len(rec["errors"]) < 5:
                        rec["errors"].append(f"warm[{i}]: {type(e).__name__}: {e}")
                if consec_fail >= 3:
                    rec["errors"].append(f"aborted warm loop after {consec_fail} consecutive failures")
                    break

            rec["warm_samples_ms"] = warm_ms
            if warm_ms:
                rec["warm_p50_ms"] = percentile(warm_ms, 50)
                rec["warm_p95_ms"] = percentile(warm_ms, 95)
                rec["warm_min_ms"] = round(min(warm_ms), 3)
                rec["warm_max_ms"] = round(max(warm_ms), 3)
                rec["warm_mean_ms"] = round(statistics.fmean(warm_ms), 3)

            # 3. Warm eth_call (Multicall3 getBlockNumber) on healthy EVM endpoints
            if spec.kind == "evm" and rec["warm_ok"] >= 10:
                call_ms: list[float] = []
                c_fail = 0
                for j in range(ETH_CALL_SAMPLES):
                    await asyncio.sleep(INTER_CALL_DELAY_S)
                    t_c = time.monotonic_ns()
                    try:
                        resp = await client.post(
                            spec.url,
                            json={
                                "jsonrpc": "2.0",
                                "id": 500 + j,
                                "method": "eth_call",
                                "params": [
                                    {"to": MULTICALL3_ADDR, "data": MULTICALL3_GET_BLOCK_NUM_DATA},
                                    "latest",
                                ],
                            },
                        )
                        dt_ms = round((time.monotonic_ns() - t_c) / 1e6, 3)
                        if resp.status_code == 200:
                            body = resp.json()
                            res = body.get("result")
                            if isinstance(res, str) and res.startswith("0x") and len(res) >= 66:
                                rec["eth_call_ok"] += 1
                                call_ms.append(dt_ms)
                                c_fail = 0
                            else:
                                rec["eth_call_fail"] += 1
                                c_fail += 1
                                if len(rec["errors"]) < 6:
                                    rec["errors"].append(f"eth_call[{j}]: {str(body)[:120]}")
                        else:
                            if resp.status_code == 429:
                                rec["http_429_count"] += 1
                            rec["eth_call_fail"] += 1
                            c_fail += 1
                    except Exception as e:
                        rec["eth_call_fail"] += 1
                        c_fail += 1
                        if len(rec["errors"]) < 6:
                            rec["errors"].append(f"eth_call[{j}]: {type(e).__name__}: {e}")
                    if c_fail >= 2:
                        break
                if call_ms:
                    rec["eth_call_p50_ms"] = percentile(call_ms, 50)
                    rec["eth_call_p95_ms"] = percentile(call_ms, 95)

    rec["utc_end"] = datetime.now(timezone.utc).isoformat()
    return rec


async def main() -> None:
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    utc_start = datetime.now(timezone.utc).isoformat()
    vantage = await detect_vantage()

    # One lock per provider so we never concurrently hammer publicnode/drpc/llamarpc/1rpc
    provider_locks: dict[str, asyncio.Lock] = defaultdict(asyncio.Lock)
    sem = asyncio.Semaphore(6)

    async def guarded(spec: EndpointSpec) -> dict[str, Any]:
        async with sem:
            res = await probe_one(spec, provider_locks)
            status = (
                f"ok={res['warm_ok']}/{res['warm_target_n']} p50={res['warm_p50_ms']}ms "
                f"p95={res['warm_p95_ms']}ms eth_call_p50={res['eth_call_p50_ms']}ms "
                f"429={res['http_429_count']} cf={res['cf_ray']}"
            )
            print(f"[{spec.chain:14s}] {spec.provider:20s} -> {status}", flush=True)
            return res

    results = await asyncio.gather(*(guarded(ep) for ep in ENDPOINTS))
    utc_end = datetime.now(timezone.utc).isoformat()

    out = {
        "benchmark": "squad6_http_rpc_latency",
        "utc_start": utc_start,
        "utc_end": utc_end,
        "vantage": vantage,
        "config": {
            "warm_samples": WARM_SAMPLES,
            "eth_call_samples": ETH_CALL_SAMPLES,
            "inter_call_delay_s": INTER_CALL_DELAY_S,
            "timeout_s": TIMEOUT_S,
            "http_version_forced": "HTTP/1.1",
        },
        "endpoint_count": len(results),
        "results": results,
    }

    out_path = RAW_DIR / "http_rpc_bench.json"
    out_path.write_text(json.dumps(out, indent=2))
    print(f"\nSaved {len(results)} endpoint records to {out_path}")


if __name__ == "__main__":
    asyncio.run(main())
