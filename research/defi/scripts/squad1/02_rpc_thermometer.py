#!/usr/bin/env python3
"""
Squad 1: Live On-Chain RPC Competition Thermometer.
Queries public EVM RPCs (read-only) across control baselines (Base, Arbitrum)
and emerging/mid-tier chains (HyperEVM, Monad, Unichain, Ink, Mantle, Sonic,
Berachain, Sei, Flare, Gnosis, Linea, Plasma, Katana, MegaETH, etc.).

Measures per chain over N consecutive blocks:
  - Actual block time (mean/p50/min/max)
  - Tx density per block
  - Base fee (Gwei) and priority fee / tip distribution (p50/p90/p99/max)
  - Overall tx revert rate, DEX-tx revert rate, top-of-block (idx<5) revert rate
  - Swap event density (V2, V3/Algebra, V4, Curve, Balancer, LB)
  - Candidate private arb/bot contracts (multi-swap atomic txs with <=2 senders,
    or high-frequency repeat contracts with swaps/reverts) & their tip / revert profile.

Saves compact JSON to research/defi/raw/squad1/rpc_competition_thermometer.json.
"""

import json
import math
import statistics
import time
import urllib.request
import urllib.error
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path

RAW_DIR = Path("research/defi/raw/squad1")
RAW_DIR.mkdir(parents=True, exist_ok=True)

HEADERS = {
    "User-Agent": "rust-crypto-mm-research/1.0 (read-only)",
    "Content-Type": "application/json",
    "Accept": "application/json",
}

# Swap event topic0 signatures across major AMM families
SWAP_TOPICS = {
    "0xd78ad95fa46c994b6551d0da85fc275fe613ce37657fb8d5e3d130840159d822": "uni_v2_swap",
    "0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67": "uni_v3_swap",
    "0x40e9cecb9f5f1f1c5b9c97dec2917b7ee92e57ba5563708daca94dd84ad7112f": "uni_v4_swap",
    "0x8b3e96f2b889fa771c53c981b40daf005f63f637f1869f707052d15a3dd97140": "curve_exchange",
    "0xb2e76ae99761dc136e598c4a6297d47cdd2a46bcd7602c4178113290e53d879f": "curve_exchange_underlying",
    "0x2170c741c41531aec20e7c107c24eecfdd15e69c9bb0a8dd37b1840b9e0b207b": "balancer_v2_swap",
    "0xad7d6f97abf51ce18e17a38f4d70e975be9c0708474987bb3e26ad21bd93ca70": "lb_swap",
    "0x19b47279256b2a23a1665c810c8d55a1758940ee09377d4f8d26497a3577dc83": "pcs_v3_swap",
    "0xb3e2773606abfd36b5bd91394b3a54d1398336c65005baf7bf7a05efeffaf75b": "solidly_swap",
}

CHAINS = [
    # Control baselines
    {
        "name": "Base",
        "role": "baseline_shark_tank",
        "expected_chain_id": 8453,
        "rpcs": ["https://mainnet.base.org", "https://base-rpc.publicnode.com"],
        "n_blocks": 25,
        "n_receipt_blocks": 12,
    },
    {
        "name": "Arbitrum",
        "role": "baseline_major_l2",
        "expected_chain_id": 42161,
        "rpcs": ["https://arb1.arbitrum.io/rpc", "https://arbitrum-one-rpc.publicnode.com"],
        "n_blocks": 30,
        "n_receipt_blocks": 15,
    },
    # Emerging / mid-tier targets
    {
        "name": "HyperEVM",
        "role": "emerging_high_vol",
        "expected_chain_id": 999,
        "rpcs": ["https://rpc.hyperliquid.xyz/evm", "https://hyperliquid.drpc.org"],
        "n_blocks": 30,
        "n_receipt_blocks": 15,
    },
    {
        "name": "Monad",
        "role": "emerging_high_vol",
        "expected_chain_id": 143,
        "rpcs": ["https://rpc.monad.xyz", "https://rpc1.monad.xyz", "https://rpc3.monad.xyz", "https://monad-mainnet.drpc.org"],
        "n_blocks": 30,
        "n_receipt_blocks": 15,
    },
    {
        "name": "Unichain",
        "role": "emerging_mid_tier",
        "expected_chain_id": 130,
        "rpcs": ["https://mainnet.unichain.org", "https://unichain-rpc.publicnode.com"],
        "n_blocks": 30,
        "n_receipt_blocks": 15,
    },
    {
        "name": "Ink",
        "role": "emerging_mid_tier",
        "expected_chain_id": 57073,
        "rpcs": ["https://rpc-gel.inkonchain.com", "https://rpc-qnd.inkonchain.com"],
        "n_blocks": 30,
        "n_receipt_blocks": 15,
    },
    {
        "name": "Mantle",
        "role": "mid_tier_l2",
        "expected_chain_id": 5000,
        "rpcs": ["https://rpc.mantle.xyz", "https://mantle-rpc.publicnode.com"],
        "n_blocks": 30,
        "n_receipt_blocks": 15,
    },
    {
        "name": "Sonic",
        "role": "mid_tier_alt_l1",
        "expected_chain_id": 146,
        "rpcs": ["https://rpc.soniclabs.com", "https://sonic-rpc.publicnode.com"],
        "n_blocks": 30,
        "n_receipt_blocks": 15,
    },
    {
        "name": "Berachain",
        "role": "mid_tier_alt_l1",
        "expected_chain_id": 80094,
        "rpcs": ["https://rpc.berachain.com", "https://berachain-rpc.publicnode.com"],
        "n_blocks": 30,
        "n_receipt_blocks": 15,
    },
    {
        "name": "Sei",
        "role": "mid_tier_alt_l1",
        "expected_chain_id": 1329,
        "rpcs": ["https://evm-rpc.sei-apis.com", "https://sei-evm-rpc.publicnode.com"],
        "n_blocks": 30,
        "n_receipt_blocks": 15,
    },
    {
        "name": "Flare",
        "role": "mid_tier_alt_l1",
        "expected_chain_id": 14,
        "rpcs": ["https://flare-api.flare.network/ext/C/rpc", "https://rpc.ankr.com/flare"],
        "n_blocks": 30,
        "n_receipt_blocks": 15,
    },
    {
        "name": "Gnosis",
        "role": "mid_tier_sidechain",
        "expected_chain_id": 100,
        "rpcs": ["https://rpc.gnosischain.com", "https://gnosis-rpc.publicnode.com"],
        "n_blocks": 25,
        "n_receipt_blocks": 15,
    },
    {
        "name": "Linea",
        "role": "mid_tier_zk_l2",
        "expected_chain_id": 59144,
        "rpcs": ["https://rpc.linea.build", "https://linea-rpc.publicnode.com"],
        "n_blocks": 25,
        "n_receipt_blocks": 12,
    },
    {
        "name": "Plasma",
        "role": "emerging_mid_tier",
        "expected_chain_id": 9745,
        "rpcs": ["https://rpc.plasma.to"],
        "n_blocks": 30,
        "n_receipt_blocks": 15,
    },
]

def rpc_call(url: str, payload, timeout: int = 15):
    body = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(url, data=body, headers=HEADERS, method="POST")
    t0 = time.monotonic()
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read()
        elapsed_ms = round((time.monotonic() - t0) * 1000, 1)
        return json.loads(raw.decode("utf-8")), elapsed_ms

def hex_to_int(v, default=None):
    if v is None:
        return default
    if isinstance(v, int):
        return v
    if isinstance(v, str) and v.startswith("0x"):
        return int(v, 16)
    return int(v)

def percentile(vals, p):
    if not vals:
        return None
    s = sorted(vals)
    k = (len(s) - 1) * (p / 100.0)
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return s[int(k)]
    return s[f] + (s[c] - s[f]) * (k - f)

def probe_rpc(chain_cfg):
    errors = []
    for url in chain_cfg["rpcs"]:
        try:
            res, ms = rpc_call(url, [
                {"jsonrpc": "2.0", "id": 1, "method": "eth_chainId", "params": []},
                {"jsonrpc": "2.0", "id": 2, "method": "eth_blockNumber", "params": []},
            ], timeout=10)
            if isinstance(res, list) and len(res) == 2:
                by_id = {r.get("id"): r for r in res if isinstance(r, dict)}
                cid = hex_to_int(by_id.get(1, {}).get("result"))
                bn = hex_to_int(by_id.get(2, {}).get("result"))
                if cid is not None and bn is not None:
                    return url, cid, bn, ms, True, errors
        except Exception as e:
            errors.append(f"{url} batch: {type(e).__name__}: {str(e)[:100]}")
        # Try single calls if batch rejected
        try:
            r1, ms1 = rpc_call(url, {"jsonrpc": "2.0", "id": 1, "method": "eth_chainId", "params": []}, timeout=10)
            r2, ms2 = rpc_call(url, {"jsonrpc": "2.0", "id": 2, "method": "eth_blockNumber", "params": []}, timeout=10)
            cid = hex_to_int(r1.get("result"))
            bn = hex_to_int(r2.get("result"))
            if cid is not None and bn is not None:
                return url, cid, bn, ms1, False, errors
        except Exception as e:
            errors.append(f"{url} single: {type(e).__name__}: {str(e)[:100]}")
    return None, None, None, None, False, errors

def fetch_blocks(url: str, start_block: int, count: int, use_batch: bool):
    blocks = []
    block_nums = list(range(start_block - count + 1, start_block + 1))
    if use_batch:
        chunk_size = 10
        for i in range(0, len(block_nums), chunk_size):
            chunk = block_nums[i:i + chunk_size]
            payload = [
                {"jsonrpc": "2.0", "id": idx + 1, "method": "eth_getBlockByNumber", "params": [hex(bn), True]}
                for idx, bn in enumerate(chunk)
            ]
            try:
                res, _ = rpc_call(url, payload, timeout=20)
                if isinstance(res, list):
                    res_sorted = sorted(res, key=lambda r: r.get("id", 0))
                    for r in res_sorted:
                        if isinstance(r, dict) and r.get("result"):
                            blocks.append(r["result"])
                else:
                    use_batch = False
                    break
            except Exception:
                use_batch = False
                break
            time.sleep(0.08)
    if not use_batch:
        blocks = []
        for bn in block_nums:
            try:
                r, _ = rpc_call(url, {"jsonrpc": "2.0", "id": 1, "method": "eth_getBlockByNumber", "params": [hex(bn), True]}, timeout=15)
                if isinstance(r, dict) and r.get("result"):
                    blocks.append(r["result"])
            except Exception:
                pass
            time.sleep(0.05)
    blocks.sort(key=lambda b: hex_to_int(b["number"], 0))
    return blocks

def fetch_receipts_for_blocks(url: str, blocks: list, max_receipt_blocks: int, use_batch: bool):
    target_blocks = blocks[-max_receipt_blocks:]
    receipts_by_hash = {}
    method_used = "eth_getBlockReceipts"
    blocks_covered = 0

    # Test eth_getBlockReceipts on latest block first
    if not target_blocks:
        return receipts_by_hash, "none", 0

    test_bn = target_blocks[-1]["number"]
    block_receipts_ok = False
    try:
        r, _ = rpc_call(url, {"jsonrpc": "2.0", "id": 1, "method": "eth_getBlockReceipts", "params": [test_bn]}, timeout=15)
        if isinstance(r, dict) and isinstance(r.get("result"), list):
            block_receipts_ok = True
            blocks_covered += 1
            for rc in r["result"]:
                if isinstance(rc, dict) and rc.get("transactionHash"):
                    receipts_by_hash[rc["transactionHash"].lower()] = rc
    except Exception:
        block_receipts_ok = False

    if block_receipts_ok:
        rem = target_blocks[:-1]
        if use_batch:
            for i in range(0, len(rem), 5):
                chunk = rem[i:i + 5]
                payload = [
                    {"jsonrpc": "2.0", "id": idx + 1, "method": "eth_getBlockReceipts", "params": [b["number"]]}
                    for idx, b in enumerate(chunk)
                ]
                try:
                    res, _ = rpc_call(url, payload, timeout=20)
                    if isinstance(res, list):
                        for item in res:
                            if isinstance(item, dict) and isinstance(item.get("result"), list):
                                blocks_covered += 1
                                for rc in item["result"]:
                                    if isinstance(rc, dict) and rc.get("transactionHash"):
                                        receipts_by_hash[rc["transactionHash"].lower()] = rc
                except Exception:
                    # Fallback single calls for remaining chunk
                    for b in chunk:
                        try:
                            r, _ = rpc_call(url, {"jsonrpc": "2.0", "id": 1, "method": "eth_getBlockReceipts", "params": [b["number"]]}, timeout=15)
                            if isinstance(r, dict) and isinstance(r.get("result"), list):
                                blocks_covered += 1
                                for rc in r["result"]:
                                    if isinstance(rc, dict) and rc.get("transactionHash"):
                                        receipts_by_hash[rc["transactionHash"].lower()] = rc
                        except Exception:
                            pass
                time.sleep(0.08)
        else:
            for b in rem:
                try:
                    r, _ = rpc_call(url, {"jsonrpc": "2.0", "id": 1, "method": "eth_getBlockReceipts", "params": [b["number"]]}, timeout=15)
                    if isinstance(r, dict) and isinstance(r.get("result"), list):
                        blocks_covered += 1
                        for rc in r["result"]:
                            if isinstance(rc, dict) and rc.get("transactionHash"):
                                receipts_by_hash[rc["transactionHash"].lower()] = rc
                except Exception:
                    pass
                time.sleep(0.05)
        return receipts_by_hash, method_used, blocks_covered

    # Fallback: batched eth_getTransactionReceipt up to 250 txs from most recent blocks
    method_used = "eth_getTransactionReceipt_capped250"
    tx_hashes = []
    for b in reversed(target_blocks):
        txs = b.get("transactions") or []
        if not txs:
            blocks_covered += 1
            continue
        if len(tx_hashes) + len(txs) <= 250 or blocks_covered == 0:
            for tx in txs[:250 - len(tx_hashes)]:
                if isinstance(tx, dict) and tx.get("hash"):
                    tx_hashes.append(tx["hash"])
            blocks_covered += 1
        if len(tx_hashes) >= 250:
            break

    if use_batch:
        for i in range(0, len(tx_hashes), 25):
            chunk = tx_hashes[i:i + 25]
            payload = [
                {"jsonrpc": "2.0", "id": idx + 1, "method": "eth_getTransactionReceipt", "params": [h]}
                for idx, h in enumerate(chunk)
            ]
            try:
                res, _ = rpc_call(url, payload, timeout=20)
                if isinstance(res, list):
                    for item in res:
                        rc = item.get("result") if isinstance(item, dict) else None
                        if isinstance(rc, dict) and rc.get("transactionHash"):
                            receipts_by_hash[rc["transactionHash"].lower()] = rc
            except Exception:
                pass
            time.sleep(0.08)
    else:
        for h in tx_hashes[:100]:
            try:
                r, _ = rpc_call(url, {"jsonrpc": "2.0", "id": 1, "method": "eth_getTransactionReceipt", "params": [h]}, timeout=10)
                rc = r.get("result") if isinstance(r, dict) else None
                if isinstance(rc, dict) and rc.get("transactionHash"):
                    receipts_by_hash[rc["transactionHash"].lower()] = rc
            except Exception:
                pass
    return receipts_by_hash, method_used, blocks_covered

def analyze_chain(chain_cfg):
    t_start = datetime.now(timezone.utc).isoformat()
    url, cid, head_bn, probe_ms, use_batch, probe_errors = probe_rpc(chain_cfg)
    if not url:
        return {
            "chain": chain_cfg["name"],
            "role": chain_cfg["role"],
            "status": "unreachable",
            "fetched_utc": t_start,
            "errors": probe_errors,
        }

    # Step 2 blocks back from tip so receipts are finalized
    start_bn = max(1, head_bn - 2)
    blocks = fetch_blocks(url, start_bn, chain_cfg["n_blocks"], use_batch)
    if len(blocks) < 2:
        return {
            "chain": chain_cfg["name"],
            "role": chain_cfg["role"],
            "status": "insufficient_blocks",
            "rpc_url": url,
            "chain_id": cid,
            "head_block": head_bn,
            "blocks_fetched": len(blocks),
            "fetched_utc": t_start,
        }

    receipts, rc_method, rc_blocks = fetch_receipts_for_blocks(
        url, blocks, chain_cfg["n_receipt_blocks"], use_batch
    )

    # Compute block-level metrics
    timestamps = [hex_to_int(b.get("timestamp"), 0) for b in blocks]
    block_times = [timestamps[i] - timestamps[i - 1] for i in range(1, len(timestamps))]
    # Also compute exact average block time across span (handles sub-second blocks where integer timestamps repeat)
    total_span_s = timestamps[-1] - timestamps[0]
    avg_block_time_s = round(total_span_s / (len(blocks) - 1), 3) if len(blocks) > 1 else None

    base_fees_gwei = []
    tx_counts = []
    gas_used_pcts = []
    block_base_fee_by_num = {}

    for b in blocks:
        bn = hex_to_int(b.get("number"), 0)
        bf = hex_to_int(b.get("baseFeePerGas"))
        if bf is not None:
            base_fees_gwei.append(bf / 1e9)
            block_base_fee_by_num[bn] = bf
        txs = b.get("transactions") or []
        tx_counts.append(len(txs))
        gu = hex_to_int(b.get("gasUsed"), 0)
        gl = hex_to_int(b.get("gasLimit"), 0)
        if gl > 0:
            gas_used_pcts.append(round(100.0 * gu / gl, 2))

    # Tx & receipt level analysis
    all_txs_count = sum(tx_counts)
    receipt_count = 0
    revert_count = 0
    top5_count = 0
    top5_revert_count = 0
    swap_tx_count = 0
    multi_swap_tx_count = 0
    swap_family_counts = Counter()

    all_tips_gwei = []
    swap_tips_gwei = []
    multi_swap_tips_gwei = []
    revert_tips_gwei = []

    # Track per-contract (to) stats
    contract_stats = defaultdict(lambda: {
        "txs": 0,
        "reverts": 0,
        "swap_txs": 0,
        "multi_swap_txs": 0,
        "total_swaps": 0,
        "senders": set(),
        "tips_gwei": [],
        "tx_indices": [],
        "gas_used": [],
    })

    for b in blocks:
        bn = hex_to_int(b.get("number"), 0)
        bf_wei = block_base_fee_by_num.get(bn, 0)
        txs = b.get("transactions") or []
        for idx, tx in enumerate(txs):
            if not isinstance(tx, dict):
                continue
            txh = (tx.get("hash") or "").lower()
            rc = receipts.get(txh)
            if not rc:
                continue

            receipt_count += 1
            status = hex_to_int(rc.get("status"), 1)
            is_revert = (status == 0)
            if is_revert:
                revert_count += 1

            if idx < 5:
                top5_count += 1
                if is_revert:
                    top5_revert_count += 1

            # Effective priority fee (tip)
            eff_gp = hex_to_int(rc.get("effectiveGasPrice"))
            if eff_gp is None:
                eff_gp = hex_to_int(tx.get("gasPrice"), 0)
            max_prio = hex_to_int(tx.get("maxPriorityFeePerGas"))
            if eff_gp is not None and bf_wei is not None and eff_gp >= bf_wei:
                tip_wei = eff_gp - bf_wei
            elif max_prio is not None:
                tip_wei = max_prio
            else:
                tip_wei = 0
            tip_gwei = tip_wei / 1e9
            all_tips_gwei.append(tip_gwei)
            if is_revert:
                revert_tips_gwei.append(tip_gwei)

            # Inspect logs for DEX swap events
            logs = rc.get("logs") or []
            n_swaps = 0
            for lg in logs:
                topics = lg.get("topics") or []
                if topics:
                    t0 = topics[0].lower()
                    fam = SWAP_TOPICS.get(t0)
                    if fam:
                        n_swaps += 1
                        swap_family_counts[fam] += 1

            if n_swaps >= 1:
                swap_tx_count += 1
                swap_tips_gwei.append(tip_gwei)
            if n_swaps >= 2:
                multi_swap_tx_count += 1
                multi_swap_tips_gwei.append(tip_gwei)

            to_addr = (tx.get("to") or "contract_creation").lower()
            from_addr = (tx.get("from") or "").lower()
            st = contract_stats[to_addr]
            st["txs"] += 1
            if is_revert:
                st["reverts"] += 1
            if n_swaps >= 1:
                st["swap_txs"] += 1
                st["total_swaps"] += n_swaps
            if n_swaps >= 2:
                st["multi_swap_txs"] += 1
            if from_addr:
                st["senders"].add(from_addr)
            st["tips_gwei"].append(tip_gwei)
            st["tx_indices"].append(idx)
            st["gas_used"].append(hex_to_int(rc.get("gasUsed"), 0))

    # Classify candidate bots:
    # Private bot / arb contract heuristic:
    #   - <= 3 distinct senders AND (multi_swap_txs >= 1 OR (swap_txs >= 2) OR (reverts >= 2 and txs >= 3))
    # Shared routers:
    #   - > 3 distinct senders AND swap_txs >= 2
    candidate_bots = []
    shared_routers = []
    for addr, st in contract_stats.items():
        if addr == "contract_creation":
            continue
        n_senders = len(st["senders"])
        entry = {
            "contract": addr,
            "txs": st["txs"],
            "distinct_senders": n_senders,
            "swap_txs": st["swap_txs"],
            "multi_swap_txs": st["multi_swap_txs"],
            "total_swaps": st["total_swaps"],
            "reverts": st["reverts"],
            "revert_pct": round(100.0 * st["reverts"] / st["txs"], 1) if st["txs"] else 0.0,
            "tip_p50_gwei": round(percentile(st["tips_gwei"], 50), 6) if st["tips_gwei"] else None,
            "tip_max_gwei": round(max(st["tips_gwei"]), 6) if st["tips_gwei"] else None,
            "median_tx_idx": round(statistics.median(st["tx_indices"]), 1) if st["tx_indices"] else None,
            "median_gas": int(statistics.median(st["gas_used"])) if st["gas_used"] else None,
        }
        if n_senders <= 3 and (st["multi_swap_txs"] >= 1 or st["swap_txs"] >= 2 or (st["reverts"] >= 2 and st["txs"] >= 3)):
            candidate_bots.append(entry)
        elif n_senders > 3 and st["swap_txs"] >= 2:
            shared_routers.append(entry)

    candidate_bots.sort(key=lambda x: (x["multi_swap_txs"], x["swap_txs"], x["txs"]), reverse=True)
    shared_routers.sort(key=lambda x: x["swap_txs"], reverse=True)

    def fmt_dist(vals):
        if not vals:
            return None
        return {
            "n": len(vals),
            "p50": round(percentile(vals, 50), 6),
            "p90": round(percentile(vals, 90), 6),
            "p99": round(percentile(vals, 99), 6),
            "max": round(max(vals), 6),
        }

    return {
        "chain": chain_cfg["name"],
        "role": chain_cfg["role"],
        "status": "ok",
        "rpc_url": url,
        "chain_id": cid,
        "expected_chain_id": chain_cfg["expected_chain_id"],
        "probe_latency_ms": probe_ms,
        "fetched_utc": t_start,
        "block_range": [hex_to_int(blocks[0]["number"]), hex_to_int(blocks[-1]["number"])],
        "n_blocks": len(blocks),
        "avg_block_time_s": avg_block_time_s,
        "block_time_min_max_s": [min(block_times), max(block_times)] if block_times else None,
        "total_txs_in_blocks": all_txs_count,
        "txs_per_block_mean": round(statistics.mean(tx_counts), 2) if tx_counts else 0,
        "txs_per_block_max": max(tx_counts) if tx_counts else 0,
        "gas_util_pct_mean": round(statistics.mean(gas_used_pcts), 2) if gas_used_pcts else None,
        "base_fee_gwei": fmt_dist(base_fees_gwei),
        "receipt_method": rc_method,
        "receipt_blocks_covered": rc_blocks,
        "n_receipts": receipt_count,
        "revert_count": revert_count,
        "revert_rate_pct": round(100.0 * revert_count / receipt_count, 2) if receipt_count else None,
        "top5_tx_count": top5_count,
        "top5_revert_rate_pct": round(100.0 * top5_revert_count / top5_count, 2) if top5_count else None,
        "swap_tx_count": swap_tx_count,
        "swap_tx_share_pct": round(100.0 * swap_tx_count / receipt_count, 2) if receipt_count else None,
        "multi_swap_tx_count": multi_swap_tx_count,
        "swap_families": dict(swap_family_counts),
        "priority_fee_gwei_all": fmt_dist(all_tips_gwei),
        "priority_fee_gwei_swaps": fmt_dist(swap_tips_gwei),
        "priority_fee_gwei_multi_swaps": fmt_dist(multi_swap_tips_gwei),
        "priority_fee_gwei_reverts": fmt_dist(revert_tips_gwei),
        "candidate_bot_count": len(candidate_bots),
        "top_candidate_bots": candidate_bots[:12],
        "shared_router_count": len(shared_routers),
        "top_shared_routers": shared_routers[:5],
    }

def main():
    started = datetime.now(timezone.utc).isoformat()
    results = []
    with ThreadPoolExecutor(max_workers=6) as ex:
        futs = {ex.submit(analyze_chain, cfg): cfg["name"] for cfg in CHAINS}
        for fut in as_completed(futs):
            cname = futs[fut]
            try:
                res = fut.result()
                results.append(res)
                st = res.get("status")
                if st == "ok":
                    print(
                        f"[OK] {cname:<12} blk={res['avg_block_time_s']}s  tx/blk={res['txs_per_block_mean']:>5.1f}  "
                        f"rcpts={res['n_receipts']:>4}  rev={res['revert_rate_pct']:>5}% (top5={res['top5_revert_rate_pct']}%)  "
                        f"swaps={res['swap_tx_count']:>4} (multi={res['multi_swap_tx_count']:>3})  "
                        f"bots={res['candidate_bot_count']:>2}  tip_p50/p99={res['priority_fee_gwei_all']['p50'] if res['priority_fee_gwei_all'] else '-'}/"
                        f"{res['priority_fee_gwei_all']['p99'] if res['priority_fee_gwei_all'] else '-'} gwei"
                    )
                else:
                    print(f"[FAIL] {cname:<12} status={st} errors={res.get('errors', [])[:1]}")
            except Exception as e:
                print(f"[ERR] {cname}: {e}")
                results.append({"chain": cname, "status": "exception", "error": str(e)})

    # Preserve input order
    order = {c["name"]: i for i, c in enumerate(CHAINS)}
    results.sort(key=lambda r: order.get(r["chain"], 999))

    out = {
        "script": "research/defi/scripts/squad1/02_rpc_thermometer.py",
        "started_utc": started,
        "finished_utc": datetime.now(timezone.utc).isoformat(),
        "chains_attempted": len(CHAINS),
        "chains_ok": sum(1 for r in results if r.get("status") == "ok"),
        "results": results,
    }
    p = RAW_DIR / "rpc_competition_thermometer.json"
    p.write_text(json.dumps(out, indent=2))
    print(f"\nSaved {p} ({p.stat().st_size} bytes)")

if __name__ == "__main__":
    main()
