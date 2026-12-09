#!/usr/bin/env python3
"""
Squad 1: Direct On-Chain eth_call Verification of Persistent Multi-Pool Dislocations.

Reads top candidate dislocations from:
  - research/defi/raw/squad1/wide_dislocation_persistence.json
  - research/defi/raw/squad1/dislocation_persistence_scan.json

For every candidate pool pair on reachable EVM chains, calls the live public RPC
directly via eth_call to read:
  - token0(), token1(), decimals()
  - V3/CLMM: slot0() or globalState() (Algebra), fee(), liquidity(), tickSpacing()
  - V2/Solidly: getReserves(), stable()
  - Pool ERC20 token balances via balanceOf(pool)

Computes:
  - Exact on-chain spot price (token1 per token0, and normalized quote-per-base)
  - Exact on-chain same-quote gross spread (bps) vs DexScreener reported spread
  - Exact on-chain swap fee tier on each pool -> Net spread (bps) after fees!
  - Active in-range liquidity check (flags L==0 out-of-range V3 price traps!)
  - Re-reads all verified pools +20 seconds later via eth_call to confirm TRUE
    on-chain persistence (not DexScreener cache lag!).

Saves compact JSON to research/defi/raw/squad1/onchain_verified_dislocations.json.
"""

import json
import math
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

RAW_DIR = Path("research/defi/raw/squad1")
HEADERS = {
    "User-Agent": "rust-crypto-mm-research/1.0 (read-only)",
    "Content-Type": "application/json",
}

CHAIN_RPCS = {
    "Base":      "https://mainnet.base.org",
    "Arbitrum":  "https://arb1.arbitrum.io/rpc",
    "HyperEVM":  "https://rpc.hyperliquid.xyz/evm",
    "Monad":     "https://rpc.monad.xyz",
    "Robinhood": "https://rpc.mainnet.chain.robinhood.com",
    "Arc":       "https://rpc.mainnet.arc.io",
    "Elysium":   "https://rpc.elysium.kinetiq.xyz",
    "Unichain":  "https://mainnet.unichain.org",
    "Ink":       "https://rpc-gel.inkonchain.com",
    "Mantle":    "https://rpc.mantle.xyz",
    "Sonic":     "https://rpc.soniclabs.com",
    "Berachain": "https://rpc.berachain.com",
    "Sei":       "https://evm-rpc.sei-apis.com",
}

# Selectors
SEL_TOKEN0       = "0x0dfe1681"
SEL_TOKEN1       = "0xd21220a7"
SEL_DECIMALS     = "0x313ce567"
SEL_SLOT0        = "0x3850c7bd"
SEL_GLOBAL_STATE = "0xe76c01e4"  # Algebra V1/V2/Integral
SEL_FEE          = "0xddca3f43"
SEL_LIQUIDITY    = "0x1a686502"
SEL_TICK_SPACING = "0xd0c93a7c"
SEL_GET_RESERVES = "0x0902f1ac"
SEL_STABLE       = "0x22be3de1"
SEL_BALANCE_OF   = "0x70a08231"
SEL_FEE_BPS_ALT  = "0x24a9d853"  # Some solidly/algebra forks

def rpc_batch(url: str, calls: list, timeout: int = 15):
    payload = [
        {"jsonrpc": "2.0", "id": i + 1, "method": "eth_call", "params": [{"to": to, "data": data}, "latest"]}
        for i, (to, data) in enumerate(calls)
    ]
    req = urllib.request.Request(url, data=json.dumps(payload).encode(), headers=HEADERS, method="POST")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        res = json.loads(resp.read().decode())
    if not isinstance(res, list):
        return [None] * len(calls)
    by_id = {r.get("id"): r.get("result") for r in res if isinstance(r, dict)}
    return [by_id.get(i + 1) for i in range(len(calls))]

def rpc_block_number(url: str):
    req = urllib.request.Request(
        url,
        data=json.dumps({"jsonrpc": "2.0", "id": 1, "method": "eth_blockNumber", "params": []}).encode(),
        headers=HEADERS,
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=10) as resp:
        r = json.loads(resp.read().decode())
    return int(r["result"], 16) if r.get("result") else None

def word(hex_str: str, idx: int):
    if not hex_str or not hex_str.startswith("0x"):
        return None
    s = hex_str[2:]
    start = idx * 64
    if len(s) < start + 64:
        return None
    return int(s[start:start + 64], 16)

def signed_int(val: int, bits: int = 24):
    if val is None:
        return None
    val = val & ((1 << bits) - 1)
    if val >= (1 << (bits - 1)):
        val -= (1 << bits)
    return val

def addr_from_word(hex_str: str):
    w = word(hex_str, 0)
    if w is None or w == 0:
        return None
    return "0x" + f"{w:040x}"[-40:]

def pad_addr(addr: str):
    return addr.lower().replace("0x", "").rjust(64, "0")

def inspect_pool(rpc_url: str, pool_addr: str, base_addr: str, quote_addr: str):
    if len(pool_addr) == 66:
        return {"pool_address": pool_addr, "pool_type": "uniswap_v4_pool_id_bytes32", "verified": False,
                "note": "32-byte PoolId (Uniswap V4 singleton PoolManager; requires StateView extsload)"}
    if len(pool_addr) != 42:
        return {"pool_address": pool_addr, "pool_type": "invalid_address", "verified": False}

    calls = [
        (pool_addr, SEL_TOKEN0),
        (pool_addr, SEL_TOKEN1),
        (pool_addr, SEL_SLOT0),
        (pool_addr, SEL_GLOBAL_STATE),
        (pool_addr, SEL_FEE),
        (pool_addr, SEL_LIQUIDITY),
        (pool_addr, SEL_GET_RESERVES),
        (pool_addr, SEL_STABLE),
        (pool_addr, SEL_TICK_SPACING),
    ]
    try:
        res = rpc_batch(rpc_url, calls)
    except Exception as e:
        return {"pool_address": pool_addr, "verified": False, "error": str(e)[:100]}

    t0 = addr_from_word(res[0])
    t1 = addr_from_word(res[1])
    if not t0 or not t1:
        return {"pool_address": pool_addr, "pool_type": "non_standard_or_vault", "verified": False,
                "note": "token0()/token1() reverted or returned empty (likely Balancer/Curve/CLOB/V4 hook)"}

    # Fetch decimals and pool balances for t0 & t1
    try:
        dres = rpc_batch(rpc_url, [
            (t0, SEL_DECIMALS),
            (t1, SEL_DECIMALS),
            (t0, SEL_BALANCE_OF + pad_addr(pool_addr)),
            (t1, SEL_BALANCE_OF + pad_addr(pool_addr)),
        ])
    except Exception as e:
        return {"pool_address": pool_addr, "verified": False, "error": f"decimals/bal: {str(e)[:80]}"}

    dec0 = word(dres[0], 0)
    dec1 = word(dres[1], 0)
    bal0 = word(dres[2], 0)
    bal1 = word(dres[3], 0)
    if dec0 is None or dec1 is None:
        return {"pool_address": pool_addr, "verified": False, "error": "missing decimals"}

    bal0_hr = bal0 / (10 ** dec0) if bal0 is not None else None
    bal1_hr = bal1 / (10 ** dec1) if bal1 is not None else None

    slot0_raw = res[2]
    gstate_raw = res[3]
    fee_raw = res[4]
    liq_raw = res[5]
    reserves_raw = res[6]
    stable_raw = res[7]
    ts_raw = res[8]

    pool_type = None
    price_t1_per_t0 = None
    fee_bps = None
    active_liq = None
    tick = None
    sqrt_p = None
    res0_hr, res1_hr = None, None
    is_stable_v2 = None

    # Check V3 slot0()
    if slot0_raw and len(slot0_raw) >= 130:
        sqrt_p = word(slot0_raw, 0)
        tick = signed_int(word(slot0_raw, 1), 24)
        if sqrt_p and sqrt_p > 0:
            pool_type = "clmm_v3"
            price_t1_per_t0 = ((sqrt_p / (2 ** 96)) ** 2) * (10 ** (dec0 - dec1))
            active_liq = word(liq_raw, 0)
            fee_u = word(fee_raw, 0)
            if fee_u is not None and fee_u < 1_000_000:
                fee_bps = round(fee_u / 100.0, 2)
    # Check Algebra globalState()
    elif gstate_raw and len(gstate_raw) >= 194:
        sqrt_p = word(gstate_raw, 0)
        tick = signed_int(word(gstate_raw, 1), 24)
        fee_u = word(gstate_raw, 2)  # Algebra stores current dynamic fee in word 2 (1e-6)
        if sqrt_p and sqrt_p > 0:
            pool_type = "clmm_algebra"
            price_t1_per_t0 = ((sqrt_p / (2 ** 96)) ** 2) * (10 ** (dec0 - dec1))
            active_liq = word(liq_raw, 0)
            if fee_u is not None and fee_u < 1_000_000:
                fee_bps = round(fee_u / 100.0, 2)
            else:
                fee_u2 = word(fee_raw, 0)
                if fee_u2 is not None and fee_u2 < 1_000_000:
                    fee_bps = round(fee_u2 / 100.0, 2)
    # Check V2 / Solidly getReserves()
    elif reserves_raw and len(reserves_raw) >= 130:
        r0 = word(reserves_raw, 0)
        r1 = word(reserves_raw, 1)
        if r0 and r1 and r0 > 0 and r1 > 0:
            res0_hr = r0 / (10 ** dec0)
            res1_hr = r1 / (10 ** dec1)
            is_stable_v2 = bool(word(stable_raw, 0)) if stable_raw and len(stable_raw) >= 66 else False
            pool_type = "solidly_stable" if is_stable_v2 else "amm_v2"
            price_t1_per_t0 = res1_hr / res0_hr
            fee_bps = 2.0 if is_stable_v2 else 30.0  # Standard V2/Solidly defaults if no fee() getter
            fee_u = word(fee_raw, 0)
            if fee_u is not None and 0 < fee_u < 100_000:
                # Some V2 forks expose fee in bps or 1e-6
                fee_bps = round(fee_u / 100.0, 2) if fee_u >= 100 else float(fee_u)

    if price_t1_per_t0 is None or price_t1_per_t0 <= 0:
        return {"pool_address": pool_addr, "pool_type": "unreadable_state", "token0": t0, "token1": t1, "verified": False}

    # Normalize to quote_per_base (how many quote tokens per 1 base token)
    base_l = base_addr.lower()
    quote_l = quote_addr.lower()
    quote_per_base = None
    orientation = None
    if t0 == base_l and t1 == quote_l:
        quote_per_base = price_t1_per_t0
        orientation = "t0=base,t1=quote"
    elif t1 == base_l and t0 == quote_l:
        quote_per_base = 1.0 / price_t1_per_t0
        orientation = "t1=base,t0=quote"
    elif t0 == base_l:
        quote_per_base = price_t1_per_t0
        orientation = "t0=base,t1=other"
    elif t1 == base_l:
        quote_per_base = 1.0 / price_t1_per_t0
        orientation = "t1=base,t0=other"

    return {
        "pool_address": pool_addr,
        "verified": True,
        "pool_type": pool_type,
        "token0": t0,
        "token1": t1,
        "dec0": dec0,
        "dec1": dec1,
        "orientation": orientation,
        "quote_per_base": quote_per_base,
        "fee_bps": fee_bps,
        "tick": tick,
        "tick_spacing": word(ts_raw, 0) if ts_raw and len(ts_raw) >= 66 else None,
        "active_liquidity_L": str(active_liq) if active_liq is not None else None,
        "zero_active_liq_trap": (pool_type in ("clmm_v3", "clmm_algebra") and active_liq == 0),
        "pool_bal0": round(bal0_hr, 4) if bal0_hr is not None else None,
        "pool_bal1": round(bal1_hr, 4) if bal1_hr is not None else None,
        "res0_v2": round(res0_hr, 4) if res0_hr is not None else None,
        "res1_v2": round(res1_hr, 4) if res1_hr is not None else None,
    }

def main():
    wide = json.loads((RAW_DIR / "wide_dislocation_persistence.json").read_text())
    v1 = json.loads((RAW_DIR / "dislocation_persistence_scan.json").read_text())

    # Combine unique candidate dislocations (prioritize same-quote first, plus interesting X-Q)
    candidates = []
    seen = set()
    for src, items in [("wide", wide.get("dislocations", [])), ("v1", v1.get("top_persistent_opportunities", []))]:
        for d in items:
            if d.get("suspect_extreme_gt500"):
                continue
            k = (d["chain"], d["base_addr"], d["buy_pool"]["pair_address"], d["sell_pool"]["pair_address"])
            if k in seen:
                continue
            seen.add(k)
            candidates.append(d)

    print(f"Loaded {len(candidates)} candidate persistent dislocations for direct on-chain eth_call verification.\n")

    t0_utc = datetime.now(timezone.utc).isoformat()
    verified_results = []

    for d in candidates:
        ch = d["chain"]
        rpc = CHAIN_RPCS.get(ch)
        if not rpc:
            continue
        bp = d["buy_pool"]
        sp = d["sell_pool"]
        bn = None
        try:
            bn = rpc_block_number(rpc)
        except Exception:
            pass

        b_state = inspect_pool(rpc, bp["pair_address"], d["base_addr"], bp["quote_addr"])
        s_state = inspect_pool(rpc, sp["pair_address"], d["base_addr"], sp["quote_addr"])

        onchain_spread_bps = None
        total_fee_bps = None
        net_spread_bps = None
        verdict = "UNVERIFIED"

        if b_state.get("verified") and s_state.get("verified"):
            fb = b_state.get("fee_bps")
            fs = s_state.get("fee_bps")
            if fb is not None and fs is not None:
                total_fee_bps = round(fb + fs, 2)

            if d["same_quote"] and b_state.get("quote_per_base") and s_state.get("quote_per_base"):
                pb = b_state["quote_per_base"]
                ps = s_state["quote_per_base"]
                onchain_spread_bps = round((ps - pb) / pb * 10000.0, 2)
                if b_state.get("zero_active_liq_trap") or s_state.get("zero_active_liq_trap"):
                    verdict = "TRAP_ZERO_ACTIVE_LIQUIDITY"
                elif abs(onchain_spread_bps) < 15.0:
                    verdict = "STALE_INDEXER_NO_ONCHAIN_SPREAD"
                elif total_fee_bps is not None:
                    net_spread_bps = round(abs(onchain_spread_bps) - total_fee_bps, 2)
                    if net_spread_bps > 5.0:
                        verdict = "GENUINE_NET_POSITIVE_ONCHAIN"
                    else:
                        verdict = "FEE_BAND_EQUILIBRIUM_NO_ARB"
                else:
                    verdict = "ONCHAIN_SPREAD_UNKNOWN_FEE"
            else:
                # Cross-quote: check if either pool is zero-liquidity or wide-fee
                if b_state.get("zero_active_liq_trap") or s_state.get("zero_active_liq_trap"):
                    verdict = "TRAP_ZERO_ACTIVE_LIQUIDITY"
                else:
                    verdict = "CROSS_QUOTE_POOLS_VERIFIED_CHECK_HEDGE"
        else:
            if b_state.get("pool_type") == "uniswap_v4_pool_id_bytes32" or s_state.get("pool_type") == "uniswap_v4_pool_id_bytes32":
                verdict = "UNISWAP_V4_SINGLETON_POOLID"
            else:
                verdict = "NON_STANDARD_CONTRACT"

        rec = {
            "chain": ch,
            "rpc_url": rpc,
            "block_t0": bn,
            "base_sym": d["base_sym"],
            "base_addr": d["base_addr"],
            "same_quote": d["same_quote"],
            "ds_spread_bps_t0": d["spread_bps"],
            "ds_trajectory_60s": d.get("bps_trajectory_0_20_40_60s"),
            "buy_dex": bp["dex_id"],
            "buy_quote": bp["quote_sym"],
            "buy_liq_usd": bp["liq_usd"],
            "buy_vol24_usd": bp["vol_24h"],
            "sell_dex": sp["dex_id"],
            "sell_quote": sp["quote_sym"],
            "sell_liq_usd": sp["liq_usd"],
            "sell_vol24_usd": sp["vol_24h"],
            "buy_onchain_t0": b_state,
            "sell_onchain_t0": s_state,
            "onchain_spread_bps_t0": onchain_spread_bps,
            "total_fee_bps": total_fee_bps,
            "net_spread_bps_t0": net_spread_bps,
            "verdict_t0": verdict,
        }
        verified_results.append(rec)

        print(
            f"[{ch:<9}] {d['base_sym'][:9]:<9} {'SQ' if d['same_quote'] else 'XQ'} "
            f"ds={d['spread_bps']:>6.1f}bps | onchain={str(onchain_spread_bps):>7}bps | "
            f"fees={str(b_state.get('fee_bps'))}+{str(s_state.get('fee_bps'))}={str(total_fee_bps)}bps | "
            f"net={str(net_spread_bps):>7}bps | {verdict}"
        )

    # Re-verify all GENUINE_NET_POSITIVE_ONCHAIN and FEE_BAND/SAME_Q pairs +20s later directly via eth_call!
    to_recheck = [r for r in verified_results if r["same_quote"] and r["buy_onchain_t0"].get("verified") and r["sell_onchain_t0"].get("verified")]
    if to_recheck:
        print(f"\nWaiting 20s to re-verify {len(to_recheck)} same-quote on-chain pool pairs via eth_call...")
        time.sleep(20.0)
        t1_utc = datetime.now(timezone.utc).isoformat()
        for r in to_recheck:
            rpc = r["rpc_url"]
            bn1 = None
            try:
                bn1 = rpc_block_number(rpc)
            except Exception:
                pass
            b1 = inspect_pool(rpc, r["buy_onchain_t0"]["pool_address"], r["base_addr"], r["buy_onchain_t0"]["token1"] if r["buy_onchain_t0"]["token0"] == r["base_addr"] else r["buy_onchain_t0"]["token0"])
            s1 = inspect_pool(rpc, r["sell_onchain_t0"]["pool_address"], r["base_addr"], r["sell_onchain_t0"]["token1"] if r["sell_onchain_t0"]["token0"] == r["base_addr"] else r["sell_onchain_t0"]["token0"])
            sp1 = None
            net1 = None
            if b1.get("verified") and s1.get("verified") and b1.get("quote_per_base") and s1.get("quote_per_base"):
                sp1 = round((s1["quote_per_base"] - b1["quote_per_base"]) / b1["quote_per_base"] * 10000.0, 2)
                if r["total_fee_bps"] is not None:
                    net1 = round(abs(sp1) - r["total_fee_bps"], 2)
            r["block_t20"] = bn1
            r["onchain_spread_bps_t20"] = sp1
            r["net_spread_bps_t20"] = net1
            r["onchain_persisted_20s"] = (net1 is not None and net1 > 5.0)
            print(
                f"  [+20s] [{r['chain']:<9}] {r['base_sym'][:9]:<9} blk={r['block_t0']}->{bn1} "
                f"onchain_bps: {r['onchain_spread_bps_t0']} -> {sp1} | net: {r['net_spread_bps_t0']} -> {net1} bps"
            )
    else:
        t1_utc = None

    out = {
        "script": "research/defi/scripts/squad1/04_onchain_verify_dislocations.py",
        "t0_utc": t0_utc,
        "t20_utc": t1_utc,
        "total_candidates_checked": len(verified_results),
        "results": verified_results,
    }
    p = RAW_DIR / "onchain_verified_dislocations.json"
    p.write_text(json.dumps(out, indent=2))
    print(f"\nSaved {p} ({p.stat().st_size} bytes)")

if __name__ == "__main__":
    main()
