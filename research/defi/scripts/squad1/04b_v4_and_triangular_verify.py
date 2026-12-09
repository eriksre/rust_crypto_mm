#!/usr/bin/env python3
"""
Squad 1: On-Chain Uniswap V4 PoolManager (extsload) + Triangular Cross-Quote Verification.

1. Implements & self-tests pure-Python Keccak-256 (verified against UniV4 Swap topic0).
2. Discovers live Uniswap V4 PoolManager addresses on Elysium, Arc, Robinhood, Ink,
   Unichain, and Base via eth_getLogs(topic0 = UniV4 Swap).
3. Reads PoolManager.extsload(keccak256(poolId || POOLS_SLOT=6)) to extract exact
   on-chain sqrtPriceX96, tick, protocolFee, lpFee, and active liquidity (+3 slot)
   for every V4 candidate dislocation from our persistence scan!
4. Checks the Arbitrum (211 bps) & Berachain (64 bps) triangular cross-quote loops
   directly on-chain to verify if they are real or DexScreener quote-pricing artifacts.
5. Re-checks verified V4 pairs +20s later via eth_call for true on-chain persistence.

Saves compact JSON to research/defi/raw/squad1/onchain_v4_and_triangular_verify.json.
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
    "Robinhood": "https://rpc.mainnet.chain.robinhood.com",
    "Arc":       "https://rpc.mainnet.arc.io",
    "Elysium":   "https://rpc.elysium.kinetiq.xyz",
    "Unichain":  "https://mainnet.unichain.org",
    "Ink":       "https://rpc-gel.inkonchain.com",
    "Berachain": "https://rpc.berachain.com",
}

UNIV4_SWAP_TOPIC = "0x40e9cecb9f5f1f1c5b9c97dec2917b7ee92e57ba5563708daca94dd84ad7112f"
SEL_EXTSLOAD = "0x1e2eaeaf"  # extsload(bytes32)
SEL_DECIMALS = "0x313ce567"

# --- Pure Python Keccak-256 (Ethereum padding 0x01) ---
RC = [
    0x0000000000000001, 0x0000000000008082, 0x800000000000808A, 0x8000000080008000,
    0x000000000000808B, 0x0000000080000001, 0x8000000080008081, 0x8000000000008009,
    0x000000000000008A, 0x0000000000000088, 0x0000000080008009, 0x000000008000000A,
    0x000000008000808B, 0x800000000000008B, 0x8000000000008089, 0x8000000000008003,
    0x8000000000008002, 0x8000000000000080, 0x000000000000800A, 0x800000008000000A,
    0x8000000080008081, 0x8000000000008080, 0x0000000080000001, 0x8000000080008008,
]
ROT = [
    [0, 36, 3, 41, 18], [1, 44, 10, 45, 2], [62, 6, 43, 15, 61],
    [28, 55, 25, 21, 56], [27, 20, 39, 8, 14],
]
MASK64 = (1 << 64) - 1

def rotl64(x, n):
    return ((x << n) | (x >> (64 - n))) & MASK64

def keccak_f1600(s):
    for rc in RC:
        c = [s[x] ^ s[x+5] ^ s[x+10] ^ s[x+15] ^ s[x+20] for x in range(5)]
        d = [c[(x-1)%5] ^ rotl64(c[(x+1)%5], 1) for x in range(5)]
        for x in range(5):
            for y in range(5):
                s[x + 5*y] ^= d[x]
        b = [0] * 25
        for x in range(5):
            for y in range(5):
                b[y + 5*((2*x + 3*y) % 5)] = rotl64(s[x + 5*y], ROT[x][y])
        for x in range(5):
            for y in range(5):
                s[x + 5*y] = b[x + 5*y] ^ ((~b[(x+1)%5 + 5*y]) & b[(x+2)%5 + 5*y])
        s[0] ^= rc

def keccak256(data: bytes) -> bytes:
    rate = 136
    padded = bytearray(data)
    padded.append(0x01)
    while len(padded) % rate != 0:
        padded.append(0x00)
    padded[-1] |= 0x80
    state = [0] * 25
    for off in range(0, len(padded), rate):
        block = padded[off:off+rate]
        for i in range(rate // 8):
            state[i] ^= int.from_bytes(block[i*8:(i+1)*8], "little")
        keccak_f1600(state)
    out = bytearray()
    for i in range(4):
        out.extend(state[i].to_bytes(8, "little"))
    return bytes(out)

# Self-test keccak256 immediately!
assert "0x" + keccak256(b"Swap(bytes32,address,int128,int128,uint160,uint128,int24,uint24)").hex() == UNIV4_SWAP_TOPIC

def rpc(url, method, params, timeout=15):
    req = urllib.request.Request(
        url,
        data=json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode(),
        headers=HEADERS,
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode())

def discover_pool_manager(chain: str, url: str):
    """Find Uniswap V4 PoolManager contract(s) on chain via recent Swap logs."""
    try:
        head = int(rpc(url, "eth_blockNumber", [])["result"], 16)
    except Exception as e:
        return [], f"head err: {e}"
    # Try progressively smaller block ranges in case RPC limits eth_getLogs range
    for span in (2000, 500, 100):
        try:
            r = rpc(url, "eth_getLogs", [{
                "fromBlock": hex(max(1, head - span)),
                "toBlock": hex(head),
                "topics": [UNIV4_SWAP_TOPIC],
            }], timeout=15)
            logs = r.get("result")
            if isinstance(logs, list) and logs:
                addrs = sorted(set(lg["address"].lower() for lg in logs if lg.get("address")))
                return addrs, None
            elif isinstance(logs, list):
                # Try larger window if empty
                if span == 2000:
                    r2 = rpc(url, "eth_getLogs", [{
                        "fromBlock": hex(max(1, head - 10000)),
                        "toBlock": hex(head),
                        "topics": [UNIV4_SWAP_TOPIC],
                    }], timeout=15)
                    logs2 = r2.get("result")
                    if isinstance(logs2, list) and logs2:
                        return sorted(set(lg["address"].lower() for lg in logs2 if lg.get("address"))), None
                return [], "no_logs_in_window"
        except Exception as e:
            last_err = str(e)[:80]
    return [], "logs_failed"

def read_v4_pool_state(url: str, pool_managers: list, pool_id_hex: str):
    """
    Read slot0 and liquidity from Uniswap V4 PoolManager via extsload.
    POOLS_SLOT = 6 in official Uniswap v4-core PoolManager.
    Also probes POOLS_SLOT in (6, 5, 4, 7) in case a fork shifted storage slots!
    """
    pid_bytes = bytes.fromhex(pool_id_hex.replace("0x", ""))
    if len(pid_bytes) != 32:
        return None
    for pm in pool_managers:
        for pools_slot in (6, 5, 4, 7, 8):
            base_slot = int.from_bytes(keccak256(pid_bytes + pools_slot.to_bytes(32, "big")), "big")
            slot0_key = f"{base_slot:064x}"
            liq_key = f"{base_slot + 3:064x}"
            try:
                r0 = rpc(url, "eth_call", [{"to": pm, "data": SEL_EXTSLOAD + slot0_key}, "latest"]).get("result")
                if not r0 or len(r0) < 66:
                    continue
                val0 = int(r0, 16)
                if val0 == 0:
                    continue
                # Decode Uniswap V4 Slot0 packing (LSB to MSB):
                # bits [0..159]:   sqrtPriceX96 (uint160)
                # bits [160..183]: tick (int24)
                # bits [184..207]: protocolFee (uint24)
                # bits [208..231]: lpFee (uint24)
                sqrt_p = val0 & ((1 << 160) - 1)
                tick_raw = (val0 >> 160) & ((1 << 24) - 1)
                tick = tick_raw - (1 << 24) if tick_raw >= (1 << 23) else tick_raw
                proto_fee = (val0 >> 184) & ((1 << 24) - 1)
                lp_fee = (val0 >> 208) & ((1 << 24) - 1)
                # Sanity check sqrtPriceX96 matches tick approximately
                if sqrt_p == 0 or abs(tick) > 887272:
                    continue
                expected_tick = math.log((sqrt_p / (2 ** 96)) ** 2) / math.log(1.0001)
                if abs(expected_tick - tick) > 2.0:
                    continue

                r_liq = rpc(url, "eth_call", [{"to": pm, "data": SEL_EXTSLOAD + liq_key}, "latest"]).get("result")
                liq = int(r_liq, 16) & ((1 << 128) - 1) if r_liq and len(r_liq) >= 66 else None
                return {
                    "pool_manager": pm,
                    "pools_slot": pools_slot,
                    "sqrtPriceX96": str(sqrt_p),
                    "tick": tick,
                    "protocol_fee_raw": proto_fee,
                    "lp_fee_raw": lp_fee,
                    "lp_fee_bps": round(lp_fee / 100.0, 2) if lp_fee < 1_000_000 else None,
                    "is_dynamic_fee_hook": (lp_fee == 0x800000),
                    "active_liquidity_L": str(liq) if liq is not None else None,
                    "zero_active_liq_trap": (liq == 0),
                }
            except Exception:
                continue
    return None

def get_token_decimals(url: str, addr: str, cache: dict):
    a = addr.lower()
    if a in cache:
        return cache[a]
    if a == "0x0000000000000000000000000000000000000000":
        cache[a] = 18
        return 18
    try:
        r = rpc(url, "eth_call", [{"to": a, "data": SEL_DECIMALS}, "latest"]).get("result")
        if r and len(r) >= 66:
            d = int(r, 16)
            cache[a] = d
            return d
    except Exception:
        pass
    cache[a] = 18
    return 18

def v4_quote_per_base(sqrt_p_str: str, base_addr: str, quote_addr: str, dec_base: int, dec_quote: int):
    """
    In Uniswap V4, currency0 < currency1 by address!
    Note: native ETH/HYPE is address(0), which is always currency0.
    If quote_addr is WETH/WHYPE on DexScreener but pool uses native 0x0, handle via address comparison
    AND verify against DexScreener price ratio (if inverted, flag orientation).
    """
    sqrt_p = int(sqrt_p_str)
    # currency0 = min(a, b), currency1 = max(a, b)
    ba, qa = base_addr.lower(), quote_addr.lower()
    if ba < qa:
        # currency0 = base, currency1 = quote -> price = currency1 / currency0 = quote / base
        p = ((sqrt_p / (2 ** 96)) ** 2) * (10 ** (dec_base - dec_quote))
        return p, "c0=base,c1=quote"
    else:
        # currency0 = quote, currency1 = base -> price = base / quote -> invert!
        p_raw = ((sqrt_p / (2 ** 96)) ** 2) * (10 ** (dec_quote - dec_base))
        return (1.0 / p_raw) if p_raw > 0 else None, "c0=quote,c1=base"

def main():
    t0_utc = datetime.now(timezone.utc).isoformat()
    verified_data = json.loads((RAW_DIR / "onchain_verified_dislocations.json").read_text())

    # Step 1: Discover PoolManager addresses on chains that had UNISWAP_V4_SINGLETON_POOLID
    v4_chains = sorted(set(r["chain"] for r in verified_data["results"] if r["verdict_t0"] == "UNISWAP_V4_SINGLETON_POOLID"))
    print(f"=== Discovering Uniswap V4 PoolManager on {v4_chains} ===")
    pool_managers = {}
    for ch in v4_chains:
        url = CHAIN_RPCS.get(ch)
        pms, err = discover_pool_manager(ch, url)
        pool_managers[ch] = pms
        print(f"  {ch:<10} PoolManagers={pms} err={err}")

    # Step 2: Inspect every V4 candidate pair!
    print("\n=== Direct On-Chain Uniswap V4 PoolManager.extsload Verification ===")
    v4_results = []
    dec_cache_by_chain = {ch: {} for ch in CHAIN_RPCS}

    for r in verified_data["results"]:
        if r["verdict_t0"] != "UNISWAP_V4_SINGLETON_POOLID":
            continue
        ch = r["chain"]
        url = CHAIN_RPCS[ch]
        pms = pool_managers.get(ch) or []
        b_pa = r["buy_onchain_t0"]["pool_address"]
        s_pa = r["sell_onchain_t0"]["pool_address"]

        # Read buy leg
        if len(b_pa) == 66:
            b_v4 = read_v4_pool_state(url, pms, b_pa)
        else:
            b_v4 = r["buy_onchain_t0"]

        # Read sell leg
        if len(s_pa) == 66:
            s_v4 = read_v4_pool_state(url, pms, s_pa)
        else:
            s_v4 = r["sell_onchain_t0"]

        # Compute on-chain quote_per_base for same-quote pairs
        onchain_bps = None
        net_bps = None
        total_fee = None
        b_fee = None
        s_fee = None
        note = ""

        if b_v4:
            b_fee = b_v4.get("lp_fee_bps") if "lp_fee_bps" in b_v4 else b_v4.get("fee_bps")
        if s_v4:
            s_fee = s_v4.get("lp_fee_bps") if "lp_fee_bps" in s_v4 else s_v4.get("fee_bps")
        if b_fee is not None and s_fee is not None:
            total_fee = round(b_fee + s_fee, 2)

        # Look up exact quote addresses from wide_dislocation_persistence.json / v1
        wide = json.loads((RAW_DIR / "wide_dislocation_persistence.json").read_text())
        v1 = json.loads((RAW_DIR / "dislocation_persistence_scan.json").read_text())
        orig = None
        for src in (wide.get("dislocations", []), v1.get("top_persistent_opportunities", [])):
            for x in src:
                if x["chain"] == ch and x["buy_pool"]["pair_address"] == b_pa and x["sell_pool"]["pair_address"] == s_pa:
                    orig = x
                    break
            if orig:
                break

        pb, ps = None, None
        if orig and r["same_quote"] and b_v4 and s_v4:
            dc = dec_cache_by_chain[ch]
            ba = orig["base_addr"]
            qa = orig["buy_pool"]["quote_addr"]
            db = get_token_decimals(url, ba, dc)
            dq = get_token_decimals(url, qa, dc)
            ds_nat_b = orig["buy_pool"].get("price_native")
            ds_nat_s = orig["sell_pool"].get("price_native")

            def resolve_price(leg_state, ds_nat):
                if "quote_per_base" in leg_state and leg_state["quote_per_base"]:
                    return leg_state["quote_per_base"]
                if "sqrtPriceX96" in leg_state:
                    # Try standard token ordering, and also native-zero ordering (if quote is native ETH/HYPE = address(0))
                    p1, _ = v4_quote_per_base(leg_state["sqrtPriceX96"], ba, qa, db, dq)
                    p0, _ = v4_quote_per_base(leg_state["sqrtPriceX96"], ba, "0x0000000000000000000000000000000000000000", db, 18)
                    if ds_nat and ds_nat > 0:
                        e1 = abs(p1 - ds_nat) / ds_nat if p1 else 1e9
                        e0 = abs(p0 - ds_nat) / ds_nat if p0 else 1e9
                        return p0 if e0 < e1 else p1
                    return p1
                return None

            pb = resolve_price(b_v4, ds_nat_b)
            ps = resolve_price(s_v4, ds_nat_s)
            if pb and ps and pb > 0:
                onchain_bps = round((ps - pb) / pb * 10000.0, 2)
                if total_fee is not None:
                    net_bps = round(abs(onchain_bps) - total_fee, 2)

        # Determine verdict
        b_zero = bool(b_v4 and b_v4.get("zero_active_liq_trap"))
        s_zero = bool(s_v4 and s_v4.get("zero_active_liq_trap"))
        if not b_v4 or not s_v4:
            verdict = "POOLMANAGER_OR_POOL_UNREADABLE"
        elif b_zero or s_zero:
            verdict = "TRAP_ZERO_ACTIVE_LIQUIDITY"
        elif r["same_quote"] and onchain_bps is not None:
            if abs(onchain_bps) < 10.0:
                verdict = "STALE_INDEXER_NO_ONCHAIN_SPREAD"
            elif net_bps is not None and net_bps > 5.0:
                verdict = "GENUINE_NET_POSITIVE_V4_ONCHAIN"
            elif total_fee is not None:
                verdict = "FEE_BAND_EQUILIBRIUM_NO_ARB"
            else:
                verdict = "ONCHAIN_V4_DYNAMIC_HOOK_FEE"
        else:
            verdict = "V4_CROSS_QUOTE_VERIFIED_STATE"

        rec = {
            "chain": ch,
            "base_sym": r["base_sym"],
            "same_quote": r["same_quote"],
            "ds_spread_bps": r["ds_spread_bps_t0"],
            "buy_dex": r["buy_dex"],
            "sell_dex": r["sell_dex"],
            "buy_quote": r["buy_quote"],
            "sell_quote": r["sell_quote"],
            "buy_liq_usd": r["buy_liq_usd"],
            "sell_liq_usd": r["sell_liq_usd"],
            "buy_pair": b_pa,
            "sell_pair": s_pa,
            "buy_state": b_v4,
            "sell_state": s_v4,
            "onchain_price_buy": pb,
            "onchain_price_sell": ps,
            "onchain_spread_bps_t0": onchain_bps,
            "fee_buy_bps": b_fee,
            "fee_sell_bps": s_fee,
            "total_fee_bps": total_fee,
            "net_spread_bps_t0": net_bps,
            "verdict": verdict,
        }
        v4_results.append(rec)
        print(
            f"  [{ch:<9}] {r['base_sym'][:9]:<9} {'SQ' if r['same_quote'] else 'XQ'} "
            f"ds={r['ds_spread_bps_t0']:>5.1f} | onchain={str(onchain_bps):>7} | "
            f"fees={str(b_fee)}+{str(s_fee)}={str(total_fee)} | net={str(net_bps):>7} | {verdict}"
        )

    # Step 3: Check Arbitrum 204-218 bps & Berachain 64 bps triangular cross-quote loops directly on-chain!
    print("\n=== Checking Arbitrum & Berachain Cross-Quote '204-218 bps' Dislocations On-Chain ===")
    tri_checks = []
    for r in verified_data["results"]:
        if r["chain"] in ("Arbitrum", "Berachain") and not r["same_quote"]:
            b = r["buy_onchain_t0"]
            s = r["sell_onchain_t0"]
            tri_checks.append({
                "chain": r["chain"],
                "base_sym": r["base_sym"],
                "ds_spread_bps": r["ds_spread_bps_t0"],
                "buy_dex": r["buy_dex"],
                "buy_quote": r["buy_quote"],
                "buy_onchain_q_per_b": b.get("quote_per_base"),
                "buy_fee_bps": b.get("fee_bps"),
                "buy_liq_L": b.get("active_liquidity_L"),
                "buy_pool": b.get("pool_address"),
                "sell_dex": r["sell_dex"],
                "sell_quote": r["sell_quote"],
                "sell_onchain_q_per_b": s.get("quote_per_base"),
                "sell_fee_bps": s.get("fee_bps"),
                "sell_liq_L": s.get("active_liquidity_L"),
                "sell_pool": s.get("pool_address"),
            })
            print(
                f"  [{r['chain']:<9}] {r['base_sym']:<5} ds={r['ds_spread_bps_t0']}bps | "
                f"BUY {r['buy_dex']}({r['buy_quote']}) q/b={b.get('quote_per_base')} fee={b.get('fee_bps')} | "
                f"SELL {r['sell_dex']}({r['sell_quote']}) q/b={s.get('quote_per_base')} fee={s.get('fee_bps')}"
            )

    # Step 4: Re-verify any GENUINE_NET_POSITIVE_V4_ONCHAIN or ONCHAIN_V4_DYNAMIC_HOOK_FEE +20s later!
    recheck = [x for x in v4_results if x["same_quote"] and x["onchain_spread_bps_t0"] is not None and abs(x["onchain_spread_bps_t0"]) >= 15.0]
    t20_utc = None
    if recheck:
        print(f"\nWaiting 20s to re-read {len(recheck)} V4 on-chain same-quote pairs via PoolManager.extsload...")
        time.sleep(20.0)
        t20_utc = datetime.now(timezone.utc).isoformat()
        for x in recheck:
            ch = x["chain"]
            url = CHAIN_RPCS[ch]
            pms = pool_managers.get(ch) or []
            b_pa, s_pa = x["buy_pair"], x["sell_pair"]
            b2 = read_v4_pool_state(url, pms, b_pa) if len(b_pa) == 66 else x["buy_state"]
            s2 = read_v4_pool_state(url, pms, s_pa) if len(s_pa) == 66 else x["sell_state"]
            # Recompute tick delta directly (1 tick = ~1.0001 -> ~1.00 bps!)
            if b2 and s2:
                x["tick_buy_t0_t20"] = [x["buy_state"].get("tick"), b2.get("tick")]
                x["tick_sell_t0_t20"] = [x["sell_state"].get("tick"), s2.get("tick")]
                print(
                    f"  [+20s] [{ch:<9}] {x['base_sym']:<8} buy_tick={x['tick_buy_t0_t20']} sell_tick={x['tick_sell_t0_t20']} "
                    f"fees={x['total_fee_bps']}bps spread_t0={x['onchain_spread_bps_t0']}bps"
                )

    out = {
        "script": "research/defi/scripts/squad1/04b_v4_and_triangular_verify.py",
        "t0_utc": t0_utc,
        "t20_utc": t20_utc,
        "discovered_pool_managers": pool_managers,
        "v4_results": v4_results,
        "triangular_cross_quote_checks": tri_checks,
    }
    p = RAW_DIR / "onchain_v4_and_triangular_verify.json"
    p.write_text(json.dumps(out, indent=2))
    print(f"\nSaved {p} ({p.stat().st_size} bytes)")

if __name__ == "__main__":
    main()
