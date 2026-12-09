#!/usr/bin/env python3
"""
Squad 1: RPC Competition Thermometer for Newest 2026 Emerging EVM Chains
(Robinhood Chain, Arc, Elysium, MegaETH, Katana, Soneium, World Chain).
Saves compact JSON to research/defi/raw/squad1/rpc_emerging_2026_forensics.json.
"""

import json
import math
import statistics
import time
import urllib.request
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

SWAP_TOPICS = {
    "0xd78ad95fa46c994b6551d0da85fc275fe613ce37657fb8d5e3d130840159d822": "uni_v2_swap",
    "0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67": "uni_v3_or_algebra_swap",
    "0x40e9cecb9f5f1f1c5b9c97dec2917b7ee92e57ba5563708daca94dd84ad7112f": "uni_v4_swap",
    "0x8b3e96f2b889fa771c53c981b40daf005f63f637f1869f707052d15a3dd97140": "curve_exchange",
    "0x2170c741c41531aec20e7c107c24eecfdd15e69c9bb0a8dd37b1840b9e0b207b": "balancer_v2_swap",
    "0xad7d6f97abf51ce18e17a38f4d70e975be9c0708474987bb3e26ad21bd93ca70": "lb_swap",
    "0x19b47279256b2a23a1665c810c8d55a1758940ee09377d4f8d26497a3577dc83": "pcs_v3_swap",
    "0xb3e2773606abfd36b5bd91394b3a54d1398336c65005baf7bf7a05efeffaf75b": "solidly_swap",
    "0xcd3829a3813dc3cdd188fd3d01dcf3268c16be2fdd2dd21d0665418816e46062": "algebra_integral_swap",
}

CHAINS = [
    {"name": "Robinhood",   "rpcs": ["https://rpc.mainnet.chain.robinhood.com", "https://robinhood-rpc.publicnode.com"], "gas_sym": "ETH", "gas_usd": 1446.31, "n_blks": 35},
    {"name": "Arc",         "rpcs": ["https://rpc.mainnet.arc.io", "https://rpc.drpc.mainnet.arc.io"],                   "gas_sym": "USDC","gas_usd": 1.00,    "n_blks": 35},
    {"name": "Elysium",     "rpcs": ["https://rpc.elysium.kinetiq.xyz"],                                                 "gas_sym": "ETH", "gas_usd": 1446.31, "n_blks": 35},
    {"name": "MegaETH",     "rpcs": ["https://mainnet.megaeth.com/rpc"],                                                 "gas_sym": "ETH", "gas_usd": 1446.31, "n_blks": 35},
    {"name": "Katana",      "rpcs": ["https://rpc.katana.network", "https://rpc.katanarpc.com/"],                        "gas_sym": "ETH", "gas_usd": 1446.31, "n_blks": 35},
    {"name": "Soneium",     "rpcs": ["https://rpc.soneium.org"],                                                         "gas_sym": "ETH", "gas_usd": 1446.31, "n_blks": 35},
    {"name": "WorldChain",  "rpcs": ["https://worldchain-mainnet.g.alchemy.com/public", "https://480.rpc.thirdweb.com"], "gas_sym": "ETH", "gas_usd": 1446.31, "n_blks": 30},
]

def rpc_call(url, payload, timeout=15):
    req = urllib.request.Request(url, data=json.dumps(payload).encode(), headers=HEADERS, method="POST")
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode())

def h2i(v, d=0):
    if v is None: return d
    return int(v, 16) if isinstance(v, str) and v.startswith("0x") else int(v)

def pct(vals, p):
    if not vals: return None
    s = sorted(vals)
    k = (len(s) - 1) * (p / 100.0)
    f, c = math.floor(k), math.ceil(k)
    return s[int(k)] if f == c else s[f] + (s[c] - s[f]) * (k - f)

def probe_and_scan(cfg):
    t_utc = datetime.now(timezone.utc).isoformat()
    url, cid, head = None, None, None
    errs = []
    for u in cfg["rpcs"]:
        try:
            r1 = rpc_call(u, {"jsonrpc": "2.0", "id": 1, "method": "eth_chainId", "params": []}, timeout=10)
            r2 = rpc_call(u, {"jsonrpc": "2.0", "id": 2, "method": "eth_blockNumber", "params": []}, timeout=10)
            cid = h2i(r1.get("result"), None)
            head = h2i(r2.get("result"), None)
            if cid and head:
                url = u
                break
        except Exception as e:
            errs.append(f"{u}: {type(e).__name__}: {str(e)[:80]}")
    if not url:
        return {"chain": cfg["name"], "status": "unreachable", "errors": errs, "fetched_utc": t_utc}

    end_bn = max(1, head - 2)
    bns = list(range(end_bn - cfg["n_blks"] + 1, end_bn + 1))

    blocks = {}
    for i in range(0, len(bns), 10):
        chunk = bns[i:i + 10]
        pl = [{"jsonrpc": "2.0", "id": idx + 1, "method": "eth_getBlockByNumber", "params": [hex(bn), True]} for idx, bn in enumerate(chunk)]
        try:
            res = rpc_call(url, pl, timeout=20)
            if isinstance(res, list):
                for item in res:
                    b = item.get("result") if isinstance(item, dict) else None
                    if b and b.get("number"):
                        blocks[h2i(b["number"])] = b
        except Exception:
            for bn in chunk:
                try:
                    r = rpc_call(url, {"jsonrpc": "2.0", "id": 1, "method": "eth_getBlockByNumber", "params": [hex(bn), True]}, timeout=10)
                    if r.get("result"):
                        blocks[h2i(r["result"]["number"])] = r["result"]
                except Exception:
                    pass
        time.sleep(0.06)

    receipts = {}
    rc_method = "eth_getBlockReceipts"
    rc_blocks = 0
    # Test eth_getBlockReceipts on latest fetched block
    sorted_bns = sorted(blocks.keys())
    if len(sorted_bns) < 2:
        return {"chain": cfg["name"], "status": "too_few_blocks", "rpc_url": url, "chain_id": cid}

    br_ok = False
    try:
        r = rpc_call(url, {"jsonrpc": "2.0", "id": 1, "method": "eth_getBlockReceipts", "params": [hex(sorted_bns[-1])]}, timeout=15)
        if isinstance(r, dict) and isinstance(r.get("result"), list):
            br_ok = True
            rc_blocks += 1
            for rc in r["result"]:
                if isinstance(rc, dict) and rc.get("transactionHash"):
                    receipts[rc["transactionHash"].lower()] = rc
    except Exception:
        br_ok = False

    if br_ok:
        rem = sorted_bns[-20:-1]
        for i in range(0, len(rem), 5):
            chunk = rem[i:i + 5]
            pl = [{"jsonrpc": "2.0", "id": idx + 1, "method": "eth_getBlockReceipts", "params": [hex(bn)]} for idx, bn in enumerate(chunk)]
            try:
                res = rpc_call(url, pl, timeout=20)
                if isinstance(res, list):
                    for item in res:
                        rlist = item.get("result") if isinstance(item, dict) else None
                        if isinstance(rlist, list):
                            rc_blocks += 1
                            for rc in rlist:
                                if isinstance(rc, dict) and rc.get("transactionHash"):
                                    receipts[rc["transactionHash"].lower()] = rc
            except Exception:
                pass
            time.sleep(0.06)
    else:
        rc_method = "eth_getTransactionReceipt_capped150"
        tx_hs = []
        for bn in reversed(sorted_bns):
            for tx in (blocks[bn].get("transactions") or []):
                if isinstance(tx, dict) and tx.get("hash") and len(tx_hs) < 150:
                    tx_hs.append(tx["hash"])
            rc_blocks += 1
            if len(tx_hs) >= 150:
                break
        for i in range(0, len(tx_hs), 25):
            chunk = tx_hs[i:i + 25]
            pl = [{"jsonrpc": "2.0", "id": idx + 1, "method": "eth_getTransactionReceipt", "params": [h]} for idx, h in enumerate(chunk)]
            try:
                res = rpc_call(url, pl, timeout=20)
                if isinstance(res, list):
                    for item in res:
                        rc = item.get("result") if isinstance(item, dict) else None
                        if isinstance(rc, dict) and rc.get("transactionHash"):
                            receipts[rc["transactionHash"].lower()] = rc
            except Exception:
                pass

    ts0 = h2i(blocks[sorted_bns[0]].get("timestamp"))
    ts1 = h2i(blocks[sorted_bns[-1]].get("timestamp"))
    span_s = max(1, ts1 - ts0)
    avg_bt = round(span_s / (len(sorted_bns) - 1), 3)
    tx_counts = [len(blocks[bn].get("transactions") or []) for bn in sorted_bns]

    n_rc, n_rev, n_top3, n_top3_rev, n_swp, n_multi = 0, 0, 0, 0, 0, 0
    swap_fams = Counter()
    tips_gwei, tip_usd_swaps = [], []
    bots_map = defaultdict(lambda: {"txs": 0, "reverts": 0, "swp": 0, "multi": 0, "senders": set(), "tips_gwei": [], "idxs": []})

    for bn in sorted_bns:
        bf = h2i(blocks[bn].get("baseFeePerGas"), 0)
        for idx, tx in enumerate(blocks[bn].get("transactions") or []):
            if not isinstance(tx, dict): continue
            rc = receipts.get((tx.get("hash") or "").lower())
            if not rc: continue
            n_rc += 1
            is_rev = (h2i(rc.get("status"), 1) == 0)
            if is_rev: n_rev += 1
            if idx < 3:
                n_top3 += 1
                if is_rev: n_top3_rev += 1
            gu = h2i(rc.get("gasUsed"), 0)
            egp = h2i(rc.get("effectiveGasPrice"), h2i(tx.get("gasPrice"), 0))
            tip_wei = max(0, egp - bf) if egp >= bf else h2i(tx.get("maxPriorityFeePerGas"), 0)
            tip_g = tip_wei / 1e9
            tips_gwei.append(tip_g)
            swp = 0
            for lg in (rc.get("logs") or []):
                ts = lg.get("topics") or []
                if ts and ts[0].lower() in SWAP_TOPICS:
                    swp += 1
                    swap_fams[SWAP_TOPICS[ts[0].lower()]] += 1
            if swp >= 1:
                n_swp += 1
                tip_usd_swaps.append((tip_wei * gu / 1e18) * cfg["gas_usd"])
            if swp >= 2:
                n_multi += 1
            to_a = (tx.get("to") or "deploy").lower()
            fr_a = (tx.get("from") or "").lower()
            st = bots_map[to_a]
            st["txs"] += 1
            if is_rev: st["reverts"] += 1
            if swp >= 1: st["swp"] += 1
            if swp >= 2: st["multi"] += 1
            if fr_a: st["senders"].add(fr_a)
            st["tips_gwei"].append(tip_g)
            st["idxs"].append(idx)

    bots = []
    for a, st in bots_map.items():
        if a == "deploy": continue
        if len(st["senders"]) <= 3 and (st["multi"] >= 1 or st["swp"] >= 2):
            bots.append({
                "contract": a, "txs": st["txs"], "senders": len(st["senders"]),
                "swap_txs": st["swp"], "multi_swap_txs": st["multi"], "reverts": st["reverts"],
                "revert_pct": round(100.0 * st["reverts"] / st["txs"], 1),
                "tip_p50_gwei": round(pct(st["tips_gwei"], 50), 6),
                "tip_max_gwei": round(max(st["tips_gwei"]), 6),
                "median_idx": round(statistics.median(st["idxs"]), 1),
            })
    bots.sort(key=lambda x: (x["multi_swap_txs"], x["swap_txs"], x["txs"]), reverse=True)

    return {
        "chain": cfg["name"], "status": "ok", "rpc_url": url, "chain_id": cid,
        "fetched_utc": t_utc, "block_range": [sorted_bns[0], sorted_bns[-1]],
        "n_blocks": len(sorted_bns), "wall_span_s": span_s, "avg_block_time_s": avg_bt,
        "txs_per_block_mean": round(statistics.mean(tx_counts), 2),
        "receipt_method": rc_method, "receipt_blocks": rc_blocks, "n_receipts": n_rc,
        "revert_rate_pct": round(100.0 * n_rev / n_rc, 2) if n_rc else None,
        "top3_revert_rate_pct": round(100.0 * n_top3_rev / n_top3, 2) if n_top3 else None,
        "swap_txs": n_swp, "swaps_per_min": round(n_swp * 60.0 / span_s, 1),
        "multi_swap_txs": n_multi, "swap_families": dict(swap_fams),
        "tip_gwei_p50_p99": [round(pct(tips_gwei, 50), 6), round(pct(tips_gwei, 99), 6)] if tips_gwei else None,
        "tip_usd_swaps_p50_max": [round(pct(tip_usd_swaps, 50), 6), round(max(tip_usd_swaps), 6)] if tip_usd_swaps else None,
        "private_bot_count": len(bots), "top_bots": bots[:8],
    }

def main():
    results = []
    with ThreadPoolExecutor(max_workers=5) as ex:
        futs = {ex.submit(probe_and_scan, c): c["name"] for c in CHAINS}
        for fut in as_completed(futs):
            r = fut.result()
            results.append(r)
            if r.get("status") == "ok":
                print(
                    f"[OK] {r['chain']:<11} cid={r['chain_id']:<6} blk={r['avg_block_time_s']}s tx/b={r['txs_per_block_mean']:>5.1f} "
                    f"rcpts={r['n_receipts']:>4} rev={r['revert_rate_pct']:>5}% top3rev={r['top3_revert_rate_pct']:>5}% "
                    f"swp={r['swap_txs']:>3}({r['swaps_per_min']:>6.1f}/m) multi={r['multi_swap_txs']:>2} bots={r['private_bot_count']:>2} "
                    f"swpTipUSD={r['tip_usd_swaps_p50_max']}"
                )
            else:
                print(f"[FAIL] {r['chain']:<11} {r.get('status')} {r.get('errors', [])[:1]}")

    out = {"script": "research/defi/scripts/squad1/02c_rpc_emerging_2026.py", "finished_utc": datetime.now(timezone.utc).isoformat(), "results": results}
    p = RAW_DIR / "rpc_emerging_2026_forensics.json"
    p.write_text(json.dumps(out, indent=2))
    print(f"Saved {p} ({p.stat().st_size} bytes)")

if __name__ == "__main__":
    main()
