#!/usr/bin/env python3
"""
Step 5b: Final contract-math verification for strUSD/trUSD, apyUSD/UnlockToken, USD3, and osETH.
Reads live on-chain addresses dynamically and saves clean JSON audit to research/defi/raw/squad3/contract_math_audit.json.
"""
import json
import time
import urllib.request
from datetime import datetime, timezone

UA = "Mozilla/5.0 (compatible; Squad3Recon/1.0)"
ETH = "https://ethereum-rpc.publicnode.com"
USDC = "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48"
STRUSD = "0x280839980a7ed0d7717f64125fe241012e5f5815"
APYUSD = "0x38eeb52f0771140d10c4e9a9a72349a329fe8a6a"
USD3 = "0x056b269eb1f75477a8666ae8c7fe01b64dd55ecc"
OSETH = "0xf1c9acdc66974dfb6decb12aa385b9cd01190e38"
OSETH_CTRL = "0x2a261e60fb14586b474c208b1b7ac6d0f5000306"

from Crypto.Hash import keccak


def sel(sig):
    k = keccak.new(digest_bits=256)
    k.update(sig.encode())
    return "0x" + k.hexdigest()[:8]


assert sel("asset()") == "0x38d52e0f"


def get_json(u):
    return json.loads(urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": UA}), timeout=15).read())


def post_json(u, b):
    req = urllib.request.Request(u, data=json.dumps(b).encode(), headers={"User-Agent": UA, "Content-Type": "application/json"}, method="POST")
    return json.loads(urllib.request.urlopen(req, timeout=15).read())


def call(to, sig, arg=""):
    for rpc in (ETH, "https://eth.llamarpc.com"):
        try:
            r = post_json(rpc, {"jsonrpc": "2.0", "id": 1, "method": "eth_call", "params": [{"to": to, "data": sel(sig) + arg}, "latest"]})
            if "error" in r:
                return {"err": r["error"].get("message", "")[:100]}
            h = r.get("result", "0x")
            return int(h, 16) if len(h) == 66 else h
        except Exception as e:
            last_e = str(e)
            time.sleep(0.2)
    return {"err": last_e}


def main():
    out = {"ts_utc": datetime.now(timezone.utc).isoformat()}

    # 1. strUSD -> dynamically read trUSD asset() and run FULL USDC -> strUSD -> 7d cooldown -> trUSD -> USDC cycle!
    trusd_int = call(STRUSD, "asset()")
    trusd_addr = "0x" + f"{trusd_int:040x}"
    c2a_str = call(STRUSD, "convertToAssets(uint256)", f"{10**18:064x}") / 1e18
    pr_str = call(STRUSD, "previewRedeem(uint256)", f"{10**18:064x}") / 1e18
    cd_str = call(STRUSD, "cooldownDuration()")
    # Check trUSD <-> USDC and trUSD -> strUSD -> 7d -> trUSD across $10k, $25k, $50k, $100k!
    str_cycles = {}
    for sz in (10_000, 25_000, 50_000, 100_000):
        # Leg 1A: Direct trUSD -> strUSD (if holding trUSD or looping in trUSD)
        q_t2s = get_json(f"https://aggregator-api.kyberswap.com/ethereum/api/v1/routes?tokenIn={trusd_addr}&tokenOut={STRUSD}&amountIn={int(sz*1e18)}&excludedSources=erc4626")
        s_from_t = int(q_t2s["data"]["routeSummary"]["amountOut"]) / 1e18
        trusd_cycle_bps = round((s_from_t * pr_str / sz - 1.0) * 10_000.0, 2)

        # Leg 1B: Full USDC -> strUSD -> redeem to trUSD -> sell trUSD -> USDC
        q_u2s = get_json(f"https://aggregator-api.kyberswap.com/ethereum/api/v1/routes?tokenIn={USDC}&tokenOut={STRUSD}&amountIn={int(sz*1e6)}&excludedSources=erc4626")
        s_from_u = int(q_u2s["data"]["routeSummary"]["amountOut"]) / 1e18
        trusd_red = s_from_u * pr_str
        q_t2u = get_json(f"https://aggregator-api.kyberswap.com/ethereum/api/v1/routes?tokenIn={trusd_addr}&tokenOut={USDC}&amountIn={int(trusd_red*1e18)}&excludedSources=erc4626")
        usdc_out = int(q_t2u["data"]["routeSummary"]["amountOut"]) / 1e6
        usdc_cycle_bps = round((usdc_out / sz - 1.0) * 10_000.0, 2)
        gas_tot = round(float(q_u2s["data"]["routeSummary"].get("gasUsd") or 0) + float(q_t2u["data"]["routeSummary"].get("gasUsd") or 0), 3)
        str_cycles[f"${sz//1000}k"] = {
            "trUSD_to_trUSD_gross_bps": trusd_cycle_bps,
            "usdc_to_usdc_gross_bps": usdc_cycle_bps,
            "usdc_out": round(usdc_out, 2),
            "dex_gas_usd": gas_tot,
            "u2s_exchanges": list(dict.fromkeys(h["exchange"] for p in q_u2s["data"]["routeSummary"]["route"] for h in p)),
            "t2u_exchanges": list(dict.fromkeys(h["exchange"] for p in q_t2u["data"]["routeSummary"]["route"] for h in p)),
        }
        time.sleep(0.15)
    out["strUSD"] = {
        "proxy": STRUSD,
        "impl": "0x6561272e3ebc9f2e07cdb12b7c474db9132b977a",
        "asset_trUSD": trusd_addr,
        "convertToAssets": round(c2a_str, 8),
        "previewRedeem": round(pr_str, 8),
        "redeemFee_bps": 0.0,
        "cooldownDuration_sec": cd_str,
        "cooldownDuration_days": round(cd_str / 86400.0, 2),
        "cycles": str_cycles,
    }
    print("1. strUSD verified cycles:", json.dumps(out["strUSD"], indent=2))

    # 2. apyUSD UnlockToken: check EIP-1967 / actual source & state of unlockToken
    ut_int = call(APYUSD, "unlockToken()")
    ut_addr = "0x" + f"{ut_int:040x}"
    # Check UnlockToken via Blockscout source code (including additional_sources)
    bs_ut = get_json(f"https://eth.blockscout.com/api/v2/smart-contracts/{ut_addr}")
    all_src_ut = bs_ut.get("source_code", "") + "\n".join(x.get("source_code", "") for x in (bs_ut.get("additional_sources") or []))
    # Look for unlockingDelay / cooldown / redeem in UnlockToken source
    ut_abi = [f"{x['name']}({','.join(i.get('type','') for i in x.get('inputs',[]))})" for x in (bs_ut.get("abi") or []) if x.get("type") == "function"]
    # Try calling ALL zero-arg view functions on UnlockToken!
    ut_vals = {}
    for x in (bs_ut.get("abi") or []):
        if x.get("type") == "function" and x.get("stateMutability") in ("view", "pure") and len(x.get("inputs") or []) == 0:
            fn = x["name"] + "()"
            v = call(ut_addr, fn)
            ut_vals[fn] = v
    # Also check ApyUSD zero-arg views!
    bs_apy = get_json("https://eth.blockscout.com/api/v2/smart-contracts/0xfd616567ecc1607f61073951a1e822f7315bb112")
    apy_vals = {}
    for x in (bs_apy.get("abi") or []):
        if x.get("type") == "function" and x.get("stateMutability") in ("view", "pure") and len(x.get("inputs") or []) == 0:
            fn = x["name"] + "()"
            apy_vals[fn] = call(APYUSD, fn)
    out["apyUSD"] = {
        "proxy": APYUSD,
        "unlockToken": ut_addr,
        "apyUSD_views": {k: str(v)[:80] for k, v in apy_vals.items()},
        "unlockToken_views": {k: str(v)[:80] for k, v in ut_vals.items()},
    }
    print("\n2. apyUSD views:", json.dumps(out["apyUSD"]["apyUSD_views"], indent=2))
    print("   UnlockToken views:", json.dumps(out["apyUSD"]["unlockToken_views"], indent=2))

    # 3. USD3 source snippet around availableWithdrawLimit
    bs_u3 = get_json("https://eth.blockscout.com/api/v2/smart-contracts/0xd1f1c3f485063712873285bf4ef25ab068f13893")
    u3_src = bs_u3.get("source_code", "") + "\n".join(x.get("source_code", "") for x in (bs_u3.get("additional_sources") or []))
    idx = u3_src.find("function availableWithdrawLimit")
    u3_snip = u3_src[idx:idx + 600] if idx != -1 else "not_found"
    out["USD3_availableWithdrawLimit_src"] = u3_snip
    print("\n3. USD3 availableWithdrawLimit src:\n", u3_snip)

    # 4. StakeWise osETH: check Genesis Vault & StakeWise V3 Vault redeemOsToken / burnOsToken mechanics
    bs_os = get_json(f"https://eth.blockscout.com/api/v2/smart-contracts/{OSETH_CTRL}")
    os_src = bs_os.get("source_code", "") + "\n".join(x.get("source_code", "") for x in (bs_os.get("additional_sources") or []))
    idx_o = os_src.find("function burnShares")
    os_snip = os_src[idx_o:idx_o + 550] if idx_o != -1 else "not_found"
    # Check StakeWise V3 Vault impl for redeemOsToken()!
    gv_impl_r = post_json(ETH, {"jsonrpc": "2.0", "id": 1, "method": "eth_getStorageAt", "params": ["0xAC0F906E433d58FA868F936E8A43230473652885", "0x360894a13ba1a3210667c828492db98dca3e2076cc3735a920a3ca505d382bbc", "latest"]})["result"]
    gv_impl = "0x" + gv_impl_r[-40:].lower() if int(gv_impl_r, 16) else "0xAC0F906E433d58FA868F936E8A43230473652885"
    bs_gv = get_json(f"https://eth.blockscout.com/api/v2/smart-contracts/{gv_impl}")
    gv_src = bs_gv.get("source_code", "") + "\n".join(x.get("source_code", "") for x in (bs_gv.get("additional_sources") or []))
    idx_g = gv_src.find("function redeemOsToken")
    gv_snip = gv_src[idx_g:idx_g + 650] if idx_g != -1 else "not_found"
    # Also check Genesis Vault exit queue & redemption fee!
    gv_funcs = [x["name"] for x in (bs_gv.get("abi") or []) if x.get("type") == "function" and any(k in x["name"].lower() for k in ("redeem", "os", "exit", "fee", "burn"))]
    out["osETH"] = {
        "controller": OSETH_CTRL,
        "genesis_vault": "0xAC0F906E433d58FA868F936E8A43230473652885",
        "genesis_impl": gv_impl,
        "burnShares_src": os_snip,
        "redeemOsToken_src": gv_snip,
        "genesis_funcs": sorted(set(gv_funcs)),
    }
    print("\n4. osETH burnShares src:\n", os_snip)
    print("   Genesis Vault redeemOsToken src:\n", gv_snip)
    print("   Genesis Vault funcs:", out["osETH"]["genesis_funcs"][:25])

    with open("research/defi/raw/squad3/contract_math_audit.json", "w") as f:
        json.dump(out, f, indent=2)
    print("\nSaved research/defi/raw/squad3/contract_math_audit.json")


if __name__ == "__main__":
    main()
