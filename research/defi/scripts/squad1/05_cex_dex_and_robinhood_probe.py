#!/usr/bin/env python3
"""
Squad 1: Live CEX/HyperCore-to-On-Chain-DEX Spread & Lag Probe + Robinhood Chain Pool Census.

1. Fetches top 20 active pools on Robinhood Chain (chainId=4663) from GeckoTerminal
   (closing the Step 1 429 gap from 03b) and verifies top pools.
2. Takes 4 synchronized snapshots spaced 10s apart (T=0, +10s, +20s, +30s) comparing
   live Hyperliquid L1 reference mids (POST https://api.hyperliquid.xyz/info {"type":"allMids"})
   against direct on-chain eth_call pool prices on:
     - Flare: FXRP/USDT0 (SparkDEX V4, 10 bps fee, $1.22M liq) vs XRP mid
     - Flare: USDT0/WFLR (SparkDEX V4, 10 bps fee, $948k liq)
     - Elysium: USDC/HYPE (Uniswap V4 PoolManager.extsload) vs HYPE mid
     - Sonic: WETH/USDC (Shadow CLMM, ~13.6 bps fee) vs ETH mid
     - HyperEVM (control): WHYPE/USDT0 (top pool slot0) vs HYPE mid
     - Arbitrum (control): WETH/USDC (Uniswap V3, 5 bps fee) vs ETH mid

Saves compact JSON to research/defi/raw/squad1/cex_dex_lag_and_robinhood.json.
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
    "Accept": "application/json",
}

def http_json(url, payload=None, timeout=12):
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(url, data=data, headers=HEADERS, method="POST" if data else "GET")
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode())

def eth_call(rpc_url, to, data):
    r = http_json(rpc_url, {"jsonrpc": "2.0", "id": 1, "method": "eth_call", "params": [{"to": to, "data": data}, "latest"]})
    return r.get("result")

def w(hex_s, idx=0):
    if not hex_s or not hex_s.startswith("0x"): return None
    s = hex_s[2:]
    if len(s) < (idx + 1) * 64: return None
    return int(s[idx*64:(idx+1)*64], 16)

# Pure-Python Keccak-256 (for V4 extsload)
RC = [
    0x0000000000000001, 0x0000000000008082, 0x800000000000808A, 0x8000000080008000,
    0x000000000000808B, 0x0000000080000001, 0x8000000080008081, 0x8000000000008009,
    0x000000000000008A, 0x0000000000000088, 0x0000000080008009, 0x000000008000000A,
    0x000000008000808B, 0x000000000000008B, 0x8000000000008089, 0x8000000000008003,
    0x8000000000008002, 0x8000000000000080, 0x000000000000800A, 0x800000008000000A,
    0x8000000080008081, 0x8000000000008080, 0x0000000080000001, 0x8000000080008008,
]
ROT = [[0,36,3,41,18],[1,44,10,45,2],[62,6,43,15,61],[28,55,25,21,56],[27,20,39,8,14]]
M64 = (1 << 64) - 1
def rotl64(x, n): return ((x << n) | (x >> (64 - n))) & M64
def keccak256(data: bytes) -> bytes:
    padded = bytearray(data); padded.append(0x01)
    while len(padded) % 136 != 0: padded.append(0)
    padded[-1] |= 0x80
    s = [0] * 25
    for off in range(0, len(padded), 136):
        blk = padded[off:off+136]
        for i in range(17): s[i] ^= int.from_bytes(blk[i*8:(i+1)*8], "little")
        for rc in RC:
            c = [s[x]^s[x+5]^s[x+10]^s[x+15]^s[x+20] for x in range(5)]
            d = [c[(x-1)%5]^rotl64(c[(x+1)%5], 1) for x in range(5)]
            for x in range(5):
                for y in range(5): s[x+5*y] ^= d[x]
            b = [0]*25
            for x in range(5):
                for y in range(5): b[y+5*((2*x+3*y)%5)] = rotl64(s[x+5*y], ROT[x][y])
            for x in range(5):
                for y in range(5): s[x+5*y] = b[x+5*y] ^ ((~b[(x+1)%5+5*y]) & b[(x+2)%5+5*y])
            s[0] ^= rc
    return b"".join(s[i].to_bytes(8, "little") for i in range(4))

def read_v3_price(rpc_url, pool, dec0, dec1, invert=False, algebra=False):
    sel = "0xe76c01e4" if algebra else "0x3850c7bd"
    res = eth_call(rpc_url, pool, sel)
    sp = w(res, 0)
    if not sp: return None
    p = ((sp / 2**96) ** 2) * (10 ** (dec0 - dec1))
    return (1.0 / p) if invert else p

def read_v4_price(rpc_url, pm, pool_id_hex, pools_slot, dec0, dec1, invert=False):
    pid = bytes.fromhex(pool_id_hex.replace("0x", ""))
    slot = int.from_bytes(keccak256(pid + pools_slot.to_bytes(32, "big")), "big")
    res = eth_call(rpc_url, pm, "0x1e2eaeaf" + f"{slot:064x}")
    val = int(res, 16) if res and len(res) >= 66 else 0
    sp = val & ((1 << 160) - 1)
    if not sp: return None
    p = ((sp / 2**96) ** 2) * (10 ** (dec0 - dec1))
    return (1.0 / p) if invert else p

def main():
    t_start = datetime.now(timezone.utc).isoformat()

    # 1. Robinhood Chain Top 20 Pools Census from GeckoTerminal
    print("=== 1. Robinhood Chain Top 20 Pools (GeckoTerminal) ===")
    rh_pools = []
    rh_err = None
    try:
        gt = http_json("https://api.geckoterminal.com/api/v2/networks/robinhood/pools?page=1")
        for p in (gt.get("data") or []):
            a = p.get("attributes") or {}
            rel = p.get("relationships") or {}
            dex = rel.get("dex", {}).get("data", {}).get("id", "")
            rh_pools.append({
                "name": a.get("name"),
                "dex": dex,
                "address": a.get("address"),
                "liq_usd": round(float(a.get("reserve_in_usd") or 0), 2),
                "vol_24h_usd": round(float((a.get("volume_usd") or {}).get("h24") or 0), 2),
                "txns_24h": (a.get("transactions") or {}).get("h24"),
            })
        for x in rh_pools[:12]:
            print(f"  {x['dex']:<24} {x['name']:<26} liq=${x['liq_usd']/1e3:>7.1f}k  vol24=${x['vol_24h_usd']/1e3:>8.1f}k")
    except Exception as e:
        rh_err = str(e)
        print(f"  Robinhood GT error: {e}")

    # Load exact pool addresses we already verified in previous runs!
    v_flr = json.loads((RAW_DIR / "onchain_elysium_ink_flare_verify.json").read_text())
    v_all = json.loads((RAW_DIR / "onchain_verified_dislocations.json").read_text())
    v_v4  = json.loads((RAW_DIR / "onchain_v4_and_triangular_verify.json").read_text())

    # Locate exact pools to track against Hyperliquid live mids
    targets = []

    # A) Flare FXRP / USDT0 on SparkDEX V4 (fee=10 bps, $1.22M liq)
    for f in v_flr.get("flare", []):
        for leg in (f["low_pool"], f["high_pool"]):
            if "FXRP" in leg["name"] and "USD" in leg["name"] and "sparkdex" in leg["dex"]:
                try:
                    t0 = "0x" + f"{w(eth_call('https://flare-api.flare.network/ext/C/rpc', leg['address'], '0x0dfe1681')):040x}"[-40:]
                    t1 = "0x" + f"{w(eth_call('https://flare-api.flare.network/ext/C/rpc', leg['address'], '0xd21220a7')):040x}"[-40:]
                    d0 = w(eth_call('https://flare-api.flare.network/ext/C/rpc', t0, '0x313ce567'))
                    d1 = w(eth_call('https://flare-api.flare.network/ext/C/rpc', t1, '0x313ce567'))
                    p_no = read_v3_price('https://flare-api.flare.network/ext/C/rpc', leg['address'], d0, d1, invert=False, algebra=False)
                    alg = False
                    if p_no is None:
                        p_no = read_v3_price('https://flare-api.flare.network/ext/C/rpc', leg['address'], d0, d1, invert=False, algebra=True)
                        alg = True
                    inv = (p_no < 0.2 or p_no > 20.0) if p_no else False
                    targets.append({
                        "label": "Flare_SparkDEXV4_FXRP_USDT0",
                        "chain": "Flare", "rpc": "https://flare-api.flare.network/ext/C/rpc",
                        "type": "v3", "algebra": alg, "pool": leg["address"],
                        "dec0": d0, "dec1": d1, "invert": inv, "fee_bps": leg["fee_bps"],
                        "hl_sym": "XRP", "liq_usd": leg["liq_usd"],
                    })
                except Exception as e:
                    print(f"  [skip Flare setup: {e}]")
                break

    # A2) Robinhood Chain WETH/USDG pools (UniV3 1bps, Ramses 1bps, Aero 5.5bps) + NVDA triangular check!
    rh_rpc = "https://rpc.mainnet.chain.robinhood.com"
    rh_nvda_pools = {}
    for x in rh_pools:
        nm = (x["name"] or "")
        addr_p = (x["address"] or "").lower()
        if len(addr_p) != 42:
            continue
        if ("WETH / USDG" in nm or "USDG / WETH" in nm) and x["dex"] in ("uniswap-v3-robinhood", "ramses-v3-robinhood", "aero-slipstream-robinhood") and x["liq_usd"] >= 300_000:
            try:
                t0 = "0x" + f"{w(eth_call(rh_rpc, addr_p, '0x0dfe1681')):040x}"[-40:]
                t1 = "0x" + f"{w(eth_call(rh_rpc, addr_p, '0xd21220a7')):040x}"[-40:]
                d0 = w(eth_call(rh_rpc, t0, '0x313ce567'))
                d1 = w(eth_call(rh_rpc, t1, '0x313ce567'))
                fee_u = w(eth_call(rh_rpc, addr_p, '0xddca3f43'))
                fee_bps = round(fee_u / 100.0, 2) if (fee_u and fee_u < 1_000_000) else None
                p_no = read_v3_price(rh_rpc, addr_p, d0, d1, invert=False, algebra=False)
                inv = (p_no < 100.0) if p_no else False
                lbl = f"Robinhood_{x['dex'].split('-')[0]}_{int(fee_bps or 0)}bps_WETH_USDG"
                if not any(t["pool"] == addr_p for t in targets):
                    targets.append({
                        "label": lbl, "chain": "Robinhood", "rpc": rh_rpc,
                        "type": "v3", "algebra": False, "pool": addr_p,
                        "dec0": d0, "dec1": d1, "invert": inv, "fee_bps": fee_bps,
                        "hl_sym": "ETH", "liq_usd": x["liq_usd"],
                    })
                    if x["dex"] == "uniswap-v3-robinhood" and fee_bps == 1.0:
                        rh_nvda_pools["WETH_USDG"] = (addr_p, d0, d1, inv, fee_bps)
            except Exception as e:
                print(f"  [skip RH {nm}: {e}]")
        elif ("NVDA / WETH" in nm or "NVDA / USDG" in nm) and x["liq_usd"] >= 500_000:
            try:
                t0 = "0x" + f"{w(eth_call(rh_rpc, addr_p, '0x0dfe1681')):040x}"[-40:]
                t1 = "0x" + f"{w(eth_call(rh_rpc, addr_p, '0xd21220a7')):040x}"[-40:]
                d0 = w(eth_call(rh_rpc, t0, '0x313ce567'))
                d1 = w(eth_call(rh_rpc, t1, '0x313ce567'))
                fee_u = w(eth_call(rh_rpc, addr_p, '0xddca3f43'))
                fee_bps = round(fee_u / 100.0, 2) if (fee_u and fee_u < 1_000_000) else None
                p_no = read_v3_price(rh_rpc, addr_p, d0, d1, invert=False, algebra=False)
                key = "NVDA_WETH" if "WETH" in nm else "NVDA_USDG"
                rh_nvda_pools[key] = (addr_p, d0, d1, p_no, fee_bps, t0, t1)
            except Exception as e:
                print(f"  [skip RH NVDA {nm}: {e}]")

    if {"WETH_USDG", "NVDA_WETH", "NVDA_USDG"}.issubset(rh_nvda_pools.keys()):
        print("\n  [Robinhood NVDA Triangular Pool Check]")
        print("   pools:", {k: (v[0], v[4]) for k, v in rh_nvda_pools.items()})

    # B) Sonic WETH/USDC on Shadow CLMM (fee ~13.6 bps, $75k liq)
    for r in v_all.get("results", []):
        if r["chain"] == "Sonic" and r["base_sym"] == "WETH":
            b = r["buy_onchain_t0"]
            inv = (b["orientation"].startswith("t1=base"))
            targets.append({
                "label": "Sonic_ShadowCLMM_WETH_USDC",
                "chain": "Sonic", "rpc": r["rpc_url"],
                "type": "v3", "algebra": (b["pool_type"] == "clmm_algebra"), "pool": b["pool_address"],
                "dec0": b["dec0"], "dec1": b["dec1"], "invert": inv, "fee_bps": b["fee_bps"],
                "hl_sym": "ETH", "liq_usd": r["buy_liq_usd"],
            })
            break

    # C) Elysium HYPE/USDC on Uniswap V4 (from v4_results USDC/HYPE)
    for r in v_v4.get("v4_results", []):
        if r["chain"] == "Elysium" and r["base_sym"] == "USDC":
            for side, key, fee_k in [("buy", "buy_state", "fee_buy_bps"), ("sell", "sell_state", "fee_sell_bps")]:
                st = r.get(key) or {}
                if st.get("pool_manager"):
                    # In USDC/HYPE V4 pool, currency0 = native HYPE (0x0, 18 dec), currency1 = USDC (6 dec) -> price t1/t0 = USDC per HYPE!
                    targets.append({
                        "label": f"Elysium_UniV4_{side}_HYPE_USDC",
                        "chain": "Elysium", "rpc": "https://rpc.elysium.kinetiq.xyz",
                        "type": "v4", "pm": st["pool_manager"], "pools_slot": st["pools_slot"],
                        "pool": r[f"{side}_pair"], "dec0": 18, "dec1": 6, "invert": False,
                        "fee_bps": r[fee_k], "hl_sym": "HYPE", "liq_usd": r[f"{side}_liq_usd"],
                    })
            break

    # D) Arbitrum baseline: Uniswap V3 WETH/USDC (5 bps fee)
    for r in v_all.get("results", []):
        if r["chain"] == "Arbitrum" and r["base_sym"] == "WETH" and r["sell_onchain_t0"].get("fee_bps") == 5.0:
            s = r["sell_onchain_t0"]
            inv = (s["orientation"].startswith("t1=base"))
            targets.append({
                "label": "Arbitrum_UniV3_5bps_WETH_USDC",
                "chain": "Arbitrum", "rpc": r["rpc_url"],
                "type": "v3", "algebra": False, "pool": s["pool_address"],
                "dec0": s["dec0"], "dec1": s["dec1"], "invert": inv, "fee_bps": s["fee_bps"],
                "hl_sym": "ETH", "liq_usd": r["sell_liq_usd"],
            })
            break

    # E) Berachain Kodiak V3 WETH/USDC.e (5 bps fee, $94k liq)
    for r in v_all.get("results", []):
        if r["chain"] == "Berachain" and r["base_sym"] == "WETH":
            b = r["buy_onchain_t0"]
            inv = (b["orientation"].startswith("t1=base"))
            targets.append({
                "label": "Berachain_KodiakV3_5bps_WETH_USDCe",
                "chain": "Berachain", "rpc": r["rpc_url"],
                "type": "v3", "algebra": False, "pool": b["pool_address"],
                "dec0": b["dec0"], "dec1": b["dec1"], "invert": inv, "fee_bps": b["fee_bps"],
                "hl_sym": "ETH", "liq_usd": r["buy_liq_usd"],
            })
            break

    print(f"\n=== 2. 4x Live CEX/HyperCore vs On-Chain eth_call Spread Probe ({len(targets)} pools, 10s spacing) ===")
    snaps = []
    for i in range(4):
        t0 = time.monotonic()
        utc = datetime.now(timezone.utc).isoformat()
        mids = http_json("https://api.hyperliquid.xyz/info", {"type": "allMids"})
        row = {"snap": i, "utc": utc, "readings": []}
        for tg in targets:
            ref = float(mids.get(tg["hl_sym"], 0))
            try:
                if tg["type"] == "v3":
                    px = read_v3_price(tg["rpc"], tg["pool"], tg["dec0"], tg["dec1"], tg["invert"], tg["algebra"])
                else:
                    px = read_v4_price(tg["rpc"], tg["pm"], tg["pool"], tg["pools_slot"], tg["dec0"], tg["dec1"], tg["invert"])
                    # Handle if inverted vs ref
                    if px and ref and abs(1.0 / px - ref) < abs(px - ref):
                        px = 1.0 / px
            except Exception:
                px = None
            diff_bps = round((px - ref) / ref * 10000.0, 2) if (px and ref) else None
            net_vs_fee = round(abs(diff_bps) - tg["fee_bps"], 2) if (diff_bps is not None and tg["fee_bps"] is not None) else None
            row["readings"].append({
                "label": tg["label"], "chain": tg["chain"], "hl_sym": tg["hl_sym"],
                "hl_mid": ref, "dex_px": round(px, 6) if px else None,
                "dex_minus_cex_bps": diff_bps, "pool_fee_bps": tg["fee_bps"],
                "net_after_pool_fee_bps": net_vs_fee,
            })
        snaps.append(row)
        print(f"  Snap {i} @ {utc[11:19]}Z:")
        for rd in row["readings"]:
            print(f"    {rd['label']:<36} HL={rd['hl_mid']:<10} DEX={str(rd['dex_px']):<10} diff={str(rd['dex_minus_cex_bps']):>7}bps fee={rd['pool_fee_bps']} net={rd['net_after_pool_fee_bps']}bps")
        if i < 3:
            time.sleep(max(1.0, 10.0 - (time.monotonic() - t0)))

    out = {
        "script": "research/defi/scripts/squad1/05_cex_dex_and_robinhood_probe.py",
        "started_utc": t_start,
        "finished_utc": datetime.now(timezone.utc).isoformat(),
        "robinhood_gt_error": rh_err,
        "robinhood_top_pools": rh_pools,
        "cex_dex_targets": targets,
        "cex_dex_snapshots": snaps,
    }
    p = RAW_DIR / "cex_dex_lag_and_robinhood.json"
    p.write_text(json.dumps(out, indent=2))
    print(f"\nSaved {p} ({p.stat().st_size} bytes)")

if __name__ == "__main__":
    main()
