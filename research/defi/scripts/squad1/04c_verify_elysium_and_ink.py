#!/usr/bin/env python3
"""
Squad 1: Laser-Focused On-Chain Verification of:
  1. Elysium V4 (native HYPE) vs Ramses/Aero (WHYPE) & triangular legs
     (YTR 287bps, LiquidV 268bps, LONGCAT 353bps, KNTQ $875k/$852k, MONTRA 90bps)
  2. Ink wAAPLx (tokenized equity) cross-quote dislocation (37bps)
  3. Flare & Gnosis multi-pool check via GeckoTerminal + direct eth_call.

Saves compact JSON to research/defi/raw/squad1/onchain_elysium_ink_flare_verify.json.
"""

import json
import math
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

RAW_DIR = Path("research/defi/raw/squad1")
HEADERS = {"User-Agent": "rust-crypto-mm-research/1.0", "Content-Type": "application/json"}

ELYSIUM_RPC = "https://rpc.elysium.kinetiq.xyz"
INK_RPC     = "https://rpc-gel.inkonchain.com"
FLARE_RPC   = "https://flare-api.flare.network/ext/C/rpc"

def rpc(url, method, params, timeout=12):
    req = urllib.request.Request(
        url, data=json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode(),
        headers=HEADERS, method="POST"
    )
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode())

def eth_call(url, to, data):
    try:
        r = rpc(url, "eth_call", [{"to": to, "data": data}, "latest"])
        res = r.get("result")
        return res if (res and res != "0x") else None
    except Exception:
        return None

def w(hex_s, idx=0):
    if not hex_s or not hex_s.startswith("0x"): return None
    s = hex_s[2:]
    if len(s) < (idx + 1) * 64: return None
    return int(s[idx*64:(idx+1)*64], 16)

def s24(v):
    if v is None: return None
    v &= 0xFFFFFF
    return v - 0x1000000 if v >= 0x800000 else v

def addr(hex_s, idx=0):
    v = w(hex_s, idx)
    return ("0x" + f"{v:040x}"[-40:]) if (v and v != 0) else None

# Probe ALL possible fee/state getters on non-standard / Ramses / Aero / Calamari pools
PROBES = {
    "token0":       "0x0dfe1681",
    "token1":       "0xd21220a7",
    "slot0":        "0x3850c7bd",
    "globalState":  "0xe76c01e4",
    "getReserves":  "0x0902f1ac",
    "fee":          "0xddca3f43",
    "currentFee":   "0x7c025200",  # wait: verify keccak if needed; also check custom getters
    "swapFee":      "0x54cf2aeb",
    "tickSpacing":  "0xd0c93a7c",
    "liquidity":    "0x1a686502",
    "factory":      "0xc45a0155",
    "stable":       "0x22be3de1",
    "unstakedFee":  "0x284e01c2",
}

def inspect_any_pool(url, pool_addr):
    info = {"pool": pool_addr, "len": len(pool_addr)}
    if len(pool_addr) != 42:
        info["type"] = "v4_pool_id_bytes32"
        return info
    for name, sel in PROBES.items():
        res = eth_call(url, pool_addr, sel)
        if res:
            if name in ("token0", "token1", "factory"):
                info[name] = addr(res, 0)
            elif name == "slot0":
                info["slot0_sqrtPriceX96"] = str(w(res, 0))
                info["slot0_tick"] = s24(w(res, 1))
                info["slot0_words"] = len(res[2:]) // 64
                # Some forks (Ramses V2/CL, Aero Slipstream) put feeProtocol or fee in later words
                info["slot0_w2_w6"] = [w(res, i) for i in range(2, min(7, len(res[2:]) // 64))]
            elif name == "globalState":
                info["gs_sqrtPriceX96"] = str(w(res, 0))
                info["gs_tick"] = s24(w(res, 1))
                info["gs_fee_w2"] = w(res, 2)
            elif name == "getReserves":
                info["res0"] = str(w(res, 0))
                info["res1"] = str(w(res, 1))
            else:
                info[name] = w(res, 0)
    # Also fetch decimals for token0/token1
    for tk in ("token0", "token1"):
        if info.get(tk):
            d = eth_call(url, info[tk], "0x313ce567")
            info[tk + "_dec"] = w(d, 0) if d else None
    return info

def main():
    v4_data = json.loads((RAW_DIR / "onchain_v4_and_triangular_verify.json").read_text())
    wide_data = json.loads((RAW_DIR / "wide_dislocation_persistence.json").read_text())

    # 1. Inspect Elysium's high-spread candidates in full detail!
    print("=== 1. ELYSIUM DEEP ON-CHAIN INSPECTION ===")
    elysium_targets = ["YTR", "LiquidV", "LONGCAT", "KNTQ", "MONTRA", "USDC"]
    elysium_report = []

    # First find Elysium HYPE/USDC reference price directly from wide_data / on-chain
    for item in wide_data["dislocations"]:
        if item["chain"] != "Elysium":
            continue
        if item["base_sym"] not in elysium_targets:
            continue
        bp = item["buy_pool"]
        sp = item["sell_pool"]
        b_pa, s_pa = bp["pair_address"], sp["pair_address"]

        # Find matching V4 state from v4_data if already read
        v4_match = None
        for vr in v4_data["v4_results"]:
            if vr["chain"] == "Elysium" and vr["buy_pair"] == b_pa and vr["sell_pair"] == s_pa:
                v4_match = vr
                break

        b_info = inspect_any_pool(ELYSIUM_RPC, b_pa) if len(b_pa) == 42 else (v4_match["buy_state"] if v4_match else {"type": "v4"})
        s_info = inspect_any_pool(ELYSIUM_RPC, s_pa) if len(s_pa) == 42 else (v4_match["sell_state"] if v4_match else {"type": "v4"})

        # Compute exact on-chain price for non-V4 leg and V4 leg
        def calc_price_q_per_b(st, base_a, quote_a, ds_nat):
            if not isinstance(st, dict):
                return None, None
            # V4 state from extsload
            if "sqrtPriceX96" in st:
                sp96 = int(st["sqrtPriceX96"])
                db = w(eth_call(ELYSIUM_RPC, base_a, "0x313ce567"), 0) or 18
                dq = 18 if quote_a == "0x0000000000000000000000000000000000000000" else (w(eth_call(ELYSIUM_RPC, quote_a, "0x313ce567"), 0) or 18)
                # Try both native address(0) and ERC20 quote_a ordering; match closest to ds_nat
                cands = []
                for qa_try, dq_try in [(quote_a.lower(), dq), ("0x0000000000000000000000000000000000000000", 18)]:
                    if base_a.lower() < qa_try:
                        p = ((sp96 / 2**96) ** 2) * (10 ** (db - dq_try))
                    else:
                        p_raw = ((sp96 / 2**96) ** 2) * (10 ** (dq_try - db))
                        p = 1.0 / p_raw if p_raw > 0 else 0
                    if p > 0:
                        cands.append(p)
                if ds_nat and cands:
                    p = min(cands, key=lambda x: abs(x - ds_nat) / ds_nat)
                else:
                    p = cands[0] if cands else None
                return p, st.get("lp_fee_bps")
            # V3 / Algebra / Ramses / Aero contract
            sp96 = int(st["slot0_sqrtPriceX96"]) if st.get("slot0_sqrtPriceX96") else (int(st["gs_sqrtPriceX96"]) if st.get("gs_sqrtPriceX96") else None)
            if sp96 and st.get("token0") and st.get("token1"):
                d0 = st.get("token0_dec") or 18
                d1 = st.get("token1_dec") or 18
                p10 = ((sp96 / 2**96) ** 2) * (10 ** (d0 - d1))
                p = p10 if st["token0"].lower() == base_a.lower() else (1.0 / p10 if p10 > 0 else None)
                fee = None
                if st.get("fee") is not None and st["fee"] < 1_000_000:
                    fee = round(st["fee"] / 100.0, 2)
                elif st.get("gs_fee_w2") is not None and st["gs_fee_w2"] < 1_000_000:
                    fee = round(st["gs_fee_w2"] / 100.0, 2)
                return p, fee
            if st.get("res0") and st.get("res1") and st.get("token0"):
                d0 = st.get("token0_dec") or 18
                d1 = st.get("token1_dec") or 18
                p10 = (int(st["res1"]) / 10**d1) / (int(st["res0"]) / 10**d0)
                p = p10 if st["token0"].lower() == base_a.lower() else (1.0 / p10 if p10 > 0 else None)
                return p, 30.0
            return None, None

        pb, fb = calc_price_q_per_b(b_info, item["base_addr"], bp["quote_addr"], bp.get("price_native"))
        ps, fs = calc_price_q_per_b(s_info, item["base_addr"], sp["quote_addr"], sp.get("price_native"))

        # Check if quotes are effectively identical (same address OR HYPE <-> WHYPE 1:1!)
        q_pair = {bp["quote_sym"].upper(), sp["quote_sym"].upper()}
        effective_same_quote = item["same_quote"] or (q_pair == {"HYPE", "WHYPE"})
        onchain_bps = None
        net_bps = None
        if effective_same_quote and pb and ps and pb > 0:
            onchain_bps = round((ps - pb) / pb * 10000.0, 2)
            if fb is not None and fs is not None:
                net_bps = round(abs(onchain_bps) - (fb + fs), 2)

        row = {
            "base_sym": item["base_sym"],
            "base_addr": item["base_addr"],
            "ds_spread_bps": item["spread_bps"],
            "effective_same_quote": effective_same_quote,
            "buy_dex": bp["dex_id"], "buy_quote": bp["quote_sym"], "buy_pair": b_pa,
            "buy_liq": bp["liq_usd"], "buy_vol24": bp["vol_24h"],
            "sell_dex": sp["dex_id"], "sell_quote": sp["quote_sym"], "sell_pair": s_pa,
            "sell_liq": sp["liq_usd"], "sell_vol24": sp["vol_24h"],
            "buy_price_onchain": pb, "buy_fee_bps": fb, "buy_raw": b_info,
            "sell_price_onchain": ps, "sell_fee_bps": fs, "sell_raw": s_info,
            "onchain_spread_bps": onchain_bps,
            "net_spread_bps": net_bps,
        }
        elysium_report.append(row)
        print(
            f"  {item['base_sym']:<8} ({bp['dex_id'][:7]}/{bp['quote_sym']} -> {sp['dex_id'][:7]}/{sp['quote_sym']}) "
            f"effSQ={str(effective_same_quote):<5} ds={item['spread_bps']:>5.1f} | "
            f"onchain={str(onchain_bps):>7} | fees={fb}+{fs} | net={net_bps}"
        )

    # 2. Check Ink wAAPLx on-chain!
    print("\n=== 2. INK wAAPLx DEEP ON-CHAIN INSPECTION ===")
    ink_report = []
    for item in wide_data["dislocations"]:
        if item["chain"] == "Ink" and item["base_sym"] in ("wAAPLx", "kBTC"):
            bp, sp = item["buy_pool"], item["sell_pool"]
            b_info = inspect_any_pool(INK_RPC, bp["pair_address"])
            s_info = inspect_any_pool(INK_RPC, sp["pair_address"])
            ink_report.append({
                "base_sym": item["base_sym"], "ds_spread_bps": item["spread_bps"],
                "buy_dex": bp["dex_id"], "buy_quote": bp["quote_sym"], "buy_info": b_info,
                "sell_dex": sp["dex_id"], "sell_quote": sp["quote_sym"], "sell_info": s_info,
            })
            print(f"  Ink {item['base_sym']} ds={item['spread_bps']}bps BUY={bp['dex_id']}({bp['quote_sym']}) info={b_info.get('fee', b_info.get('type'))} | SELL={sp['dex_id']}({sp['quote_sym']}) info={s_info.get('fee', s_info.get('type'))}")

    # 3. Flare direct multi-pool check via GeckoTerminal page=1 + eth_call on any multi-pool token!
    print("\n=== 3. FLARE MULTI-POOL CHECK (GeckoTerminal + Direct eth_call) ===")
    flare_report = []
    try:
        req = urllib.request.Request(
            "https://api.geckoterminal.com/api/v2/networks/flare/pools?page=1",
            headers={"User-Agent": "rust-crypto-mm-research/1.0", "Accept": "application/json"},
        )
        with urllib.request.urlopen(req, timeout=15) as r:
            gt_flr = json.loads(r.read().decode())
        from collections import defaultdict
        by_pair_key = defaultdict(list)
        for p in (gt_flr.get("data") or []):
            attr = p.get("attributes") or {}
            rel = p.get("relationships") or {}
            ba = (rel.get("base_token", {}).get("data", {}).get("id") or "").split("_", 1)[-1].lower()
            qa = (rel.get("quote_token", {}).get("data", {}).get("id") or "").split("_", 1)[-1].lower()
            dex = (rel.get("dex", {}).get("data", {}).get("id") or "")
            liq = float(attr.get("reserve_in_usd") or 0)
            vol = float((attr.get("volume_usd") or {}).get("h24") or 0)
            if liq >= 10_000:
                key = tuple(sorted([ba, qa]))
                by_pair_key[key].append({
                    "address": attr.get("address").lower(),
                    "name": attr.get("name"),
                    "dex": dex,
                    "base": ba, "quote": qa,
                    "liq_usd": round(liq, 2), "vol_24h": round(vol, 2),
                    "gt_base_price_usd": float(attr.get("base_token_price_usd") or 0),
                })
        for pair_key, plist in by_pair_key.items():
            if len(plist) >= 2:
                # Inspect on-chain via Flare RPC!
                inspected = []
                for p in plist[:4]:
                    st = inspect_any_pool(FLARE_RPC, p["address"])
                    # compute price t1/t0
                    sp96 = int(st["slot0_sqrtPriceX96"]) if st.get("slot0_sqrtPriceX96") else (int(st["gs_sqrtPriceX96"]) if st.get("gs_sqrtPriceX96") else None)
                    p10 = None
                    fee = None
                    if sp96 and st.get("token0"):
                        d0, d1 = st.get("token0_dec") or 18, st.get("token1_dec") or 18
                        p10 = ((sp96 / 2**96) ** 2) * (10 ** (d0 - d1))
                        if st.get("fee") is not None and st["fee"] < 1_000_000:
                            fee = round(st["fee"] / 100.0, 2)
                        elif st.get("gs_fee_w2") is not None and st["gs_fee_w2"] < 1_000_000:
                            fee = round(st["gs_fee_w2"] / 100.0, 2)
                    elif st.get("res0") and st.get("res1"):
                        d0, d1 = st.get("token0_dec") or 18, st.get("token1_dec") or 18
                        p10 = (int(st["res1"]) / 10**d1) / (int(st["res0"]) / 10**d0)
                        fee = 30.0
                    inspected.append({**p, "onchain_p10": p10, "fee_bps": fee, "liq_L": st.get("liquidity")})
                valid = [x for x in inspected if x["onchain_p10"] and x["onchain_p10"] > 0]
                if len(valid) >= 2:
                    valid.sort(key=lambda x: x["onchain_p10"])
                    sp_bps = round((valid[-1]["onchain_p10"] - valid[0]["onchain_p10"]) / valid[0]["onchain_p10"] * 10000.0, 2)
                    fb, fs = valid[0]["fee_bps"], valid[-1]["fee_bps"]
                    net = round(sp_bps - (fb + fs), 2) if (fb is not None and fs is not None) else None
                    flare_report.append({
                        "pair_tokens": list(pair_key),
                        "low_pool": valid[0],
                        "high_pool": valid[-1],
                        "onchain_spread_bps": sp_bps,
                        "total_fee_bps": round(fb + fs, 2) if (fb is not None and fs is not None) else None,
                        "net_spread_bps": net,
                    })
                    print(
                        f"  [Flare] {valid[0]['name'][:22]:<22} ({valid[0]['dex']} vs {valid[-1]['dex']}) "
                        f"onchain={sp_bps:>6.2f}bps | fees={fb}+{fs} | net={net}bps | liq=${valid[0]['liq_usd']/1e3:.0f}k/${valid[-1]['liq_usd']/1e3:.0f}k"
                    )
    except Exception as e:
        print(f"  Flare check error: {e}")

    out = {
        "script": "research/defi/scripts/squad1/04c_verify_elysium_and_ink.py",
        "fetched_utc": datetime.now(timezone.utc).isoformat(),
        "elysium": elysium_report,
        "ink": ink_report,
        "flare": flare_report,
    }
    p = RAW_DIR / "onchain_elysium_ink_flare_verify.json"
    p.write_text(json.dumps(out, indent=2))
    print(f"\nSaved {p} ({p.stat().st_size} bytes)")

if __name__ == "__main__":
    main()
