#!/usr/bin/env python3
"""
Squad 1: Deep 50-block RPC Competition Forensics + USD Tip Calibration.

Pulls 50 consecutive blocks + full eth_getBlockReceipts across key emerging/mid-tier
chains + Base/Arbitrum baselines, fetches live native gas-token USD prices from
DeFiLlama (coins.llama.fi), and measures:
  - Exact gas cost & priority tip in USD (p50/p90/p99/max) for all txs and DEX txs
  - Expanded Swap/CLOB topic0 detection (including Algebra, UniV2/V3/V4, Curve,
    Balancer V2/V3, TraderJoe/MerchantMoe LB, Aero/Solidly, plus top unknown topic0s)
  - Repeat private bot contracts: tx count, multi-swap count, revert rate,
    median/max USD tip, median block position (tx_index).

Saves compact JSON to research/defi/raw/squad1/rpc_deep_forensics_50blk.json.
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
    "0xb2e76ae99761dc136e598c4a6297d47cdd2a46bcd7602c4178113290e53d879f": "curve_exchange_underlying",
    "0x2170c741c41531aec20e7c107c24eecfdd15e69c9bb0a8dd37b1840b9e0b207b": "balancer_v2_swap",
    "0x0874b2d545cb271cdbda4e093020c452328b24af12382ed62c4d00f5c26709db": "balancer_v3_swap",
    "0xad7d6f97abf51ce18e17a38f4d70e975be9c0708474987bb3e26ad21bd93ca70": "lb_swap",
    "0x19b47279256b2a23a1665c810c8d55a1758940ee09377d4f8d26497a3577dc83": "pcs_v3_swap",
    "0xb3e2773606abfd36b5bd91394b3a54d1398336c65005baf7bf7a05efeffaf75b": "solidly_swap",
    "0xcd3829a3813dc3cdd188fd3d01dcf3268c16be2fdd2dd21d0665418816e46062": "algebra_integral_swap",
    "0x60250451492539604a334572172f29500263458807c01d534a5d6126f6c4435d": "izumi_swap",
    "0x04a5d3f5d80d2289342d81a809c6f89b6e0d1d4a7a7c2c13e02d1d7913d22c1a": "velodrome_v2_swap",
}

ERC20_TRANSFER = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"

# Target chains with native gas token CoinGecko IDs for USD conversion
CHAINS = [
    {"name": "Base",      "rpc": "https://mainnet.base.org",                    "gas_sym": "ETH",  "cg": "coingecko:ethereum",     "n_blks": 30},
    {"name": "Arbitrum",  "rpc": "https://arb1.arbitrum.io/rpc",                "gas_sym": "ETH",  "cg": "coingecko:ethereum",     "n_blks": 50},
    {"name": "HyperEVM",  "rpc": "https://rpc.hyperliquid.xyz/evm",             "gas_sym": "HYPE", "cg": "coingecko:hyperliquid",  "n_blks": 50},
    {"name": "Monad",     "rpc": "https://rpc.monad.xyz",                       "gas_sym": "MON",  "cg": "coingecko:monad",        "n_blks": 50},
    {"name": "Unichain",  "rpc": "https://mainnet.unichain.org",                "gas_sym": "ETH",  "cg": "coingecko:ethereum",     "n_blks": 50},
    {"name": "Ink",       "rpc": "https://rpc-gel.inkonchain.com",              "gas_sym": "ETH",  "cg": "coingecko:ethereum",     "n_blks": 40},
    {"name": "Mantle",    "rpc": "https://rpc.mantle.xyz",                      "gas_sym": "MNT",  "cg": "coingecko:mantle",       "n_blks": 50},
    {"name": "Sonic",     "rpc": "https://rpc.soniclabs.com",                   "gas_sym": "S",    "cg": "coingecko:sonic-3",      "n_blks": 50},
    {"name": "Berachain", "rpc": "https://rpc.berachain.com",                   "gas_sym": "BERA", "cg": "coingecko:berachain-bera","n_blks": 50},
    {"name": "Flare",     "rpc": "https://flare-api.flare.network/ext/C/rpc",   "gas_sym": "FLR",  "cg": "coingecko:flare-networks","n_blks": 50},
    {"name": "Gnosis",    "rpc": "https://rpc.gnosischain.com",                 "gas_sym": "xDAI", "cg": "coingecko:dai",          "n_blks": 30},
]

def fetch_native_prices():
    cgs = sorted(set(c["cg"] for c in CHAINS))
    url = "https://coins.llama.fi/prices/current/" + ",".join(cgs)
    req = urllib.request.Request(url, headers={"User-Agent": "rust-crypto-mm-research/1.0"})
    with urllib.request.urlopen(req, timeout=15) as r:
        data = json.loads(r.read().decode("utf-8"))
    prices = {}
    for k, v in (data.get("coins") or {}).items():
        prices[k] = float(v.get("price"))
    return prices, url

def rpc_call(url: str, payload, timeout: int = 20):
    body = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(url, data=body, headers=HEADERS, method="POST")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))

def hex_to_int(v, default=0):
    if v is None:
        return default
    if isinstance(v, int):
        return v
    if isinstance(v, str) and v.startswith("0x"):
        return int(v, 16)
    return int(v)

def pct(vals, p):
    if not vals:
        return None
    s = sorted(vals)
    k = (len(s) - 1) * (p / 100.0)
    f, c = math.floor(k), math.ceil(k)
    return s[int(k)] if f == c else s[f] + (s[c] - s[f]) * (k - f)

def run_chain(cfg, gas_usd):
    url = cfg["rpc"]
    n_blks = cfg["n_blks"]
    t_utc = datetime.now(timezone.utc).isoformat()
    try:
        r = rpc_call(url, {"jsonrpc": "2.0", "id": 1, "method": "eth_blockNumber", "params": []}, timeout=10)
        head = hex_to_int(r.get("result"), 0)
        if head <= 0:
            return {"chain": cfg["name"], "status": "no_head"}
    except Exception as e:
        return {"chain": cfg["name"], "status": "err", "error": str(e)[:120]}

    end_bn = head - 2
    bns = list(range(end_bn - n_blks + 1, end_bn + 1))

    # Fetch blocks in batches of 10
    blocks = {}
    for i in range(0, len(bns), 10):
        chunk = bns[i:i + 10]
        pl = [{"jsonrpc": "2.0", "id": idx + 1, "method": "eth_getBlockByNumber", "params": [hex(bn), True]} for idx, bn in enumerate(chunk)]
        try:
            res = rpc_call(url, pl, timeout=25)
            if isinstance(res, list):
                for item in res:
                    b = item.get("result") if isinstance(item, dict) else None
                    if b and b.get("number"):
                        blocks[hex_to_int(b["number"])] = b
        except Exception:
            pass
        time.sleep(0.06)

    # Fetch block receipts in batches of 5
    receipts = {}
    rc_blocks = 0
    for i in range(0, len(bns), 5):
        chunk = bns[i:i + 5]
        pl = [{"jsonrpc": "2.0", "id": idx + 1, "method": "eth_getBlockReceipts", "params": [hex(bn)]} for idx, bn in enumerate(chunk)]
        try:
            res = rpc_call(url, pl, timeout=25)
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

    sorted_bns = sorted(blocks.keys())
    if len(sorted_bns) < 2:
        return {"chain": cfg["name"], "status": "too_few_blocks", "n_blks": len(sorted_bns)}

    ts_start = hex_to_int(blocks[sorted_bns[0]].get("timestamp"))
    ts_end = hex_to_int(blocks[sorted_bns[-1]].get("timestamp"))
    span_s = max(1, ts_end - ts_start)
    avg_bt = round(span_s / (len(sorted_bns) - 1), 3)

    n_rc = 0
    n_rev = 0
    n_top3 = 0
    n_top3_rev = 0
    n_swap_tx = 0
    n_multi_swap = 0
    n_multi_transfer_nonswap = 0  # Catches CLOB/custom AMM trades with >=2 ERC20 transfers
    swap_fams = Counter()

    tip_usd_all = []
    gas_usd_all = []
    tip_usd_swaps = []
    tip_usd_multi = []
    tip_gwei_swaps = []
    contract_stats = defaultdict(lambda: {
        "txs": 0, "reverts": 0, "swap_txs": 0, "multi_swap_txs": 0,
        "multi_xfer_txs": 0, "senders": set(), "tip_usd": [], "gas_usd": [], "idxs": []
    })

    for bn in sorted_bns:
        b = blocks[bn]
        bf_wei = hex_to_int(b.get("baseFeePerGas"), 0)
        for idx, tx in enumerate(b.get("transactions") or []):
            if not isinstance(tx, dict):
                continue
            rc = receipts.get((tx.get("hash") or "").lower())
            if not rc:
                continue
            n_rc += 1
            is_rev = (hex_to_int(rc.get("status"), 1) == 0)
            if is_rev:
                n_rev += 1
            if idx < 3:
                n_top3 += 1
                if is_rev:
                    n_top3_rev += 1

            gas_used = hex_to_int(rc.get("gasUsed"), 0)
            eff_gp = hex_to_int(rc.get("effectiveGasPrice"), hex_to_int(tx.get("gasPrice"), 0))
            tip_wei = max(0, eff_gp - bf_wei) if eff_gp >= bf_wei else hex_to_int(tx.get("maxPriorityFeePerGas"), 0)

            t_usd = (tip_wei * gas_used / 1e18) * gas_usd if gas_usd else None
            g_usd = (eff_gp * gas_used / 1e18) * gas_usd if gas_usd else None
            if t_usd is not None:
                tip_usd_all.append(t_usd)
                gas_usd_all.append(g_usd)

            logs = rc.get("logs") or []
            swp = 0
            xfers = 0
            for lg in logs:
                topics = lg.get("topics") or []
                if not topics:
                    continue
                t0 = topics[0].lower()
                if t0 in SWAP_TOPICS:
                    swp += 1
                    swap_fams[SWAP_TOPICS[t0]] += 1
                elif t0 == ERC20_TRANSFER:
                    xfers += 1

            if swp >= 1:
                n_swap_tx += 1
                tip_gwei_swaps.append(tip_wei / 1e9)
                if t_usd is not None:
                    tip_usd_swaps.append(t_usd)
            if swp >= 2:
                n_multi_swap += 1
                if t_usd is not None:
                    tip_usd_multi.append(t_usd)
            if swp == 0 and xfers >= 2:
                n_multi_transfer_nonswap += 1

            to_a = (tx.get("to") or "deploy").lower()
            fr_a = (tx.get("from") or "").lower()
            st = contract_stats[to_a]
            st["txs"] += 1
            if is_rev:
                st["reverts"] += 1
            if swp >= 1:
                st["swap_txs"] += 1
            if swp >= 2:
                st["multi_swap_txs"] += 1
            if swp == 0 and xfers >= 2:
                st["multi_xfer_txs"] += 1
            if fr_a:
                st["senders"].add(fr_a)
            if t_usd is not None:
                st["tip_usd"].append(t_usd)
                st["gas_usd"].append(g_usd)
            st["idxs"].append(idx)

    # Candidate private bots
    bots = []
    for addr, st in contract_stats.items():
        if addr == "deploy":
            continue
        ns = len(st["senders"])
        if ns <= 3 and (st["multi_swap_txs"] >= 1 or st["swap_txs"] >= 2 or (st["multi_xfer_txs"] >= 3 and st["txs"] >= 3)):
            bots.append({
                "contract": addr,
                "txs": st["txs"],
                "senders": ns,
                "swap_txs": st["swap_txs"],
                "multi_swap_txs": st["multi_swap_txs"],
                "multi_xfer_txs": st["multi_xfer_txs"],
                "reverts": st["reverts"],
                "revert_pct": round(100.0 * st["reverts"] / st["txs"], 1),
                "tip_usd_p50": round(pct(st["tip_usd"], 50), 6) if st["tip_usd"] else None,
                "tip_usd_max": round(max(st["tip_usd"]), 6) if st["tip_usd"] else None,
                "gas_usd_p50": round(pct(st["gas_usd"], 50), 6) if st["gas_usd"] else None,
                "median_idx": round(statistics.median(st["idxs"]), 1),
            })
    bots.sort(key=lambda x: (x["multi_swap_txs"], x["swap_txs"], x["txs"]), reverse=True)

    def dsum(v):
        if not v:
            return None
        return {
            "n": len(v),
            "p50": round(pct(v, 50), 6),
            "p90": round(pct(v, 90), 6),
            "p99": round(pct(v, 99), 6),
            "max": round(max(v), 6),
        }

    return {
        "chain": cfg["name"],
        "rpc_url": url,
        "gas_token": cfg["gas_sym"],
        "gas_token_usd": gas_usd,
        "status": "ok",
        "fetched_utc": t_utc,
        "block_range": [sorted_bns[0], sorted_bns[-1]],
        "n_blocks": len(sorted_bns),
        "wall_span_s": span_s,
        "avg_block_time_s": avg_bt,
        "receipt_blocks": rc_blocks,
        "n_receipts": n_rc,
        "revert_rate_pct": round(100.0 * n_rev / n_rc, 2) if n_rc else None,
        "top3_revert_rate_pct": round(100.0 * n_top3_rev / n_top3, 2) if n_top3 else None,
        "swap_txs": n_swap_tx,
        "swaps_per_min": round(n_swap_tx * 60.0 / span_s, 1),
        "multi_swap_txs": n_multi_swap,
        "multi_xfer_nonswap_txs": n_multi_transfer_nonswap,
        "swap_families": dict(swap_fams),
        "tip_usd_all": dsum(tip_usd_all),
        "gas_usd_all": dsum(gas_usd_all),
        "tip_usd_swaps": dsum(tip_usd_swaps),
        "tip_usd_multi_swaps": dsum(tip_usd_multi),
        "tip_gwei_swaps": dsum(tip_gwei_swaps),
        "private_bot_count": len(bots),
        "top_bots": bots[:10],
    }

def main():
    started = datetime.now(timezone.utc).isoformat()
    prices, price_url = fetch_native_prices()
    print("Native gas token USD prices:", prices)

    results = []
    with ThreadPoolExecutor(max_workers=6) as ex:
        futs = {ex.submit(run_chain, cfg, prices.get(cfg["cg"])): cfg["name"] for cfg in CHAINS}
        for fut in as_completed(futs):
            res = fut.result()
            results.append(res)
            if res.get("status") == "ok":
                ts = res["tip_usd_swaps"] or {}
                ga = res["gas_usd_all"] or {}
                print(
                    f"[OK] {res['chain']:<10} span={res['wall_span_s']:>3}s ({res['n_blocks']}blks) rcpts={res['n_receipts']:>4} "
                    f"rev={res['revert_rate_pct']:>5}% top3rev={res['top3_revert_rate_pct']:>5}% "
                    f"swp={res['swap_txs']:>3}({res['swaps_per_min']:>6.1f}/m) multi={res['multi_swap_txs']:>3} "
                    f"bots={res['private_bot_count']:>2} gas50=${ga.get('p50',0):.5f} swpTip50/max=${ts.get('p50',0):.5f}/${ts.get('max',0):.4f}"
                )
            else:
                print(f"[FAIL] {res['chain']}: {res}")

    order = {c["name"]: i for i, c in enumerate(CHAINS)}
    results.sort(key=lambda r: order.get(r["chain"], 99))

    out = {
        "script": "research/defi/scripts/squad1/02b_rpc_deep_forensics.py",
        "started_utc": started,
        "finished_utc": datetime.now(timezone.utc).isoformat(),
        "price_endpoint": price_url,
        "native_prices_usd": prices,
        "results": results,
    }
    p = RAW_DIR / "rpc_deep_forensics_50blk.json"
    p.write_text(json.dumps(out, indent=2))
    print(f"\nSaved {p} ({p.stat().st_size} bytes)")

if __name__ == "__main__":
    main()
