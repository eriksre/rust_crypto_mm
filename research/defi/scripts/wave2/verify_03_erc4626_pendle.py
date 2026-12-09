#!/usr/bin/env python3
"""Wave 2 Verification 03: strUSD, trUSD, apyUSD/apxUSD, osETH & Pendle-Morpho live audit."""
import json, time, urllib.request, urllib.parse
from datetime import datetime, timezone

# Reuse keccak256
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
    [28, 55, 25, 21, 56], [27, 20, 39, 8, 14]
]
MASK64 = (1 << 64) - 1

def rotl64(x, n): return ((x << n) | (x >> (64 - n))) & MASK64

def keccak256(data: bytes) -> bytes:
    rate = 136
    padded = bytearray(data) + b"\x01"
    while len(padded) % rate != rate - 1: padded.append(0)
    padded.append(0x80)
    state = [0] * 25
    for off in range(0, len(padded), rate):
        for i in range(rate // 8):
            state[i] ^= int.from_bytes(padded[off + i*8 : off + (i+1)*8], "little")
        for r in range(24):
            C = [state[x]^state[x+5]^state[x+10]^state[x+15]^state[x+20] for x in range(5)]
            D = [C[(x-1)%5] ^ rotl64(C[(x+1)%5], 1) for x in range(5)]
            for x in range(5):
                for y in range(5): state[x+5*y] ^= D[x]
            B = [0]*25
            for x in range(5):
                for y in range(5): B[y+5*((2*x+3*y)%5)] = rotl64(state[x+5*y], ROT[x][y])
            for x in range(5):
                for y in range(5): state[x+5*y] = B[x+5*y] ^ ((~B[(x+1)%5+5*y]) & B[(x+2)%5+5*y])
            state[0] ^= RC[r]
    return b"".join(state[i].to_bytes(8, "little") for i in range(4))

def sel(sig: str) -> str: return "0x" + keccak256(sig.encode()).hex()[:8]
def topic(sig: str) -> str: return "0x" + keccak256(sig.encode()).hex()
def pad_u256(n: int) -> str: return f"{n:064x}"
def pad_addr(a: str) -> str: return a.lower().replace("0x", "").zfill(64)

ETH_RPCS = ["https://ethereum-rpc.publicnode.com", "https://mainnet.gateway.tenderly.co", "https://eth.drpc.org"]

def http_json(url: str, payload=None, timeout=15):
    data = json.dumps(payload).encode() if payload is not None else None
    headers = {"User-Agent": "rust-crypto-mm-wave2/1.0"}
    if data is not None: headers["Content-Type"] = "application/json"
    last_err = None
    for attempt in range(3):
        try:
            req = urllib.request.Request(url, data=data, headers=headers)
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode())
        except Exception as e:
            last_err = e
            time.sleep(0.4 * (attempt + 1))
    raise last_err

def eth_rpc(method: str, params: list):
    last_err = None
    for rpc_url in ETH_RPCS:
        try:
            res = http_json(rpc_url, {"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
            if "error" in res:
                last_err = RuntimeError(str(res["error"]))
                continue
            return res["result"]
        except Exception as e:
            last_err = e
    raise last_err

def eth_call_u256(to: str, data: str):
    r = eth_rpc("eth_call", [{"to": to, "data": data}, "latest"])
    return int(r, 16) if r and r != "0x" else None

def kyber_quote(token_in, token_out, amount_in_wei, exclude_primary=True):
    params = {
        "tokenIn": token_in,
        "tokenOut": token_out,
        "amountIn": str(amount_in_wei),
    }
    if exclude_primary:
        params["excludedSources"] = "erc4626,maple-syrup,sky-psm,maker-psm,lido,ethena,etherfi,rocketpool,frax,origin"
    url = "https://aggregator-api.kyberswap.com/ethereum/api/v1/routes?" + urllib.parse.urlencode(params)
    res = http_json(url, timeout=15)
    rs = res.get("data", {}).get("routeSummary", {})
    amt_out = int(rs.get("amountOut", 0))
    venues = []
    for path in rs.get("route", []):
        for hop in path:
            venues.append(hop.get("exchange", "?"))
    return {
        "amountOut": amt_out,
        "amountInUsd": float(rs.get("amountInUsd", 0) or 0),
        "amountOutUsd": float(rs.get("amountOutUsd", 0) or 0),
        "gasUsd": float(rs.get("gasUsd", 0) or 0),
        "venues": sorted(set(venues)),
    }

def main():
    out = {"utc": datetime.now(timezone.utc).isoformat()}
    bn = int(eth_rpc("eth_blockNumber", []), 16)
    out["eth_block"] = bn

    USDC = "0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48"
    WETH = "0xC02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2"
    STRUSD = "0x280839980a7ed0d7717f64125fe241012e5f5815"
    TRUSD = "0xd0580192e98ea6ceb9c7b6191ed2e27560911697"
    APYUSD = "0x38eeb52f0771140d10c4e9a9a72349a329fe8a6a"
    APXUSD = "0x98a878b1cd98131b271883b390f68d2c90674665"
    UNLOCK = "0x93775e2dfa4e716c361a1f53f212c7ae031bf4e6"
    OSETH = "0xf1c9acdc66974dfb6decb12aa385b9cd01190e38"
    GENESIS_VAULT = "0xAC0F906E433d58FA868F936E8A43230473652885"

    # 1. strUSD & trUSD deep on-chain + Blockscout audit
    print("[1] Auditing strUSD & trUSD on-chain + Blockscout...")
    silo_raw = eth_rpc("eth_call", [{"to": STRUSD, "data": sel("silo()")}, "latest"])
    silo_addr = "0x" + silo_raw[-40:]
    cd_dur = eth_call_u256(STRUSD, sel("cooldownDuration()"))
    conv_assets = eth_call_u256(STRUSD, sel("convertToAssets(uint256)") + pad_u256(10**18))
    prev_redeem = eth_call_u256(STRUSD, sel("previewRedeem(uint256)") + pad_u256(10**18))
    str_total_assets = eth_call_u256(STRUSD, sel("totalAssets()"))
    str_total_supply = eth_call_u256(STRUSD, sel("totalSupply()"))
    tr_total_supply = eth_call_u256(TRUSD, sel("totalSupply()"))
    tr_in_str = eth_call_u256(TRUSD, sel("balanceOf(address)") + pad_addr(STRUSD))
    tr_in_silo = eth_call_u256(TRUSD, sel("balanceOf(address)") + pad_addr(silo_addr))
    owner_str = "0x" + eth_rpc("eth_call", [{"to": STRUSD, "data": sel("owner()")}, "latest"])[-40:]

    # Check if paused() exists on strUSD or trUSD
    str_paused = None
    tr_paused = None
    try: str_paused = eth_call_u256(STRUSD, sel("paused()"))
    except Exception: pass
    try: tr_paused = eth_call_u256(TRUSD, sel("paused()"))
    except Exception: pass

    # Check trUSD EIP-1967 implementation & Blockscout source
    EIP1967_IMPL = "0x360894a13ba1a3210667c828492db98dca3e2076cc3735a920a3ca505d382bbc"
    tr_impl_slot = eth_rpc("eth_getStorageAt", [TRUSD, EIP1967_IMPL, "latest"])
    tr_impl = "0x" + tr_impl_slot[-40:]
    tr_bs_info = {}
    try:
        bs_tr = http_json(f"https://eth.blockscout.com/api/v2/smart-contracts/{tr_impl if int(tr_impl,16) else TRUSD}")
        src = bs_tr.get("source_code", "") or ""
        tr_bs_info = {
            "name": bs_tr.get("name"),
            "is_verified": bs_tr.get("is_verified"),
            "impl_addr": tr_impl,
            "has_blacklist": "blacklist" in src.lower() or "restrict" in src.lower() or "freeze" in src.lower(),
            "has_pause": "pause" in src.lower(),
            "has_burn_from": "burn" in src.lower(),
            "has_redistribute": "redistribute" in src.lower(),
            "abi_functions": [x.get("name") for x in (bs_tr.get("abi") or []) if x.get("type") == "function"],
        }
    except Exception as e:
        tr_bs_info = {"error": str(e)[:120]}

    # Check strUSD impl ABI & risky admin functions on Blockscout
    str_impl_slot = eth_rpc("eth_getStorageAt", [STRUSD, EIP1967_IMPL, "latest"])
    str_impl = "0x" + str_impl_slot[-40:]
    str_bs_info = {}
    try:
        bs_str = http_json(f"https://eth.blockscout.com/api/v2/smart-contracts/{str_impl}")
        src = bs_str.get("source_code", "") or ""
        str_bs_info = {
            "name": bs_str.get("name"),
            "impl_addr": str_impl,
            "has_redistributeLockedAmount": "redistributeLockedAmount" in src,
            "has_setCooldownDuration": "setCooldownDuration" in src,
            "has_MAX_COOLDOWN": "MAX_COOLDOWN" in src,
            "has_pause": "pause" in src.lower(),
            "abi_functions": [x.get("name") for x in (bs_str.get("abi") or []) if x.get("type") == "function"],
        }
    except Exception as e:
        str_bs_info = {"error": str(e)[:120]}

    # Scan recent Transfer logs of trUSD into silo_addr over last 50,000 blocks (~7 days!)
    transfer_t0 = topic("Transfer(address,address,uint256)")
    silo_inflows = []
    for i in range(5):
        to_b = bn - i * 10000
        from_b = to_b - 9999
        try:
            lgs = eth_rpc("eth_getLogs", [{
                "address": TRUSD,
                "fromBlock": hex(from_b),
                "toBlock": hex(to_b),
                "topics": [transfer_t0, "0x" + pad_addr(STRUSD), "0x" + pad_addr(silo_addr)],
            }])
            silo_inflows.extend(lgs)
            time.sleep(0.1)
        except Exception as e:
            out["strusd_silo_log_err"] = str(e)[:100]
            break

    silo_amts = [int(x["data"], 16) / 1e18 for x in silo_inflows]
    out["strusd"] = {
        "proxy": STRUSD, "impl": str_impl, "silo": silo_addr, "owner": owner_str,
        "trusd": TRUSD, "trusd_info": tr_bs_info, "strusd_info": str_bs_info,
        "cooldown_duration_s": cd_dur,
        "convertToAssets_1e18": conv_assets / 1e18,
        "previewRedeem_1e18": prev_redeem / 1e18,
        "str_total_assets": round(str_total_assets / 1e18, 2),
        "str_total_supply": round(str_total_supply / 1e18, 2),
        "tr_total_supply": round(tr_total_supply / 1e18, 2),
        "tr_in_strusd": round(tr_in_str / 1e18, 2),
        "tr_in_silo_currently_cooling": round(tr_in_silo / 1e18, 2),
        "silo_pct_of_strusd_tvl": round((tr_in_silo / max(str_total_assets, 1)) * 100, 3),
        "str_paused": str_paused, "tr_paused": tr_paused,
        "last_50k_blks_silo_cooldowns_count": len(silo_amts),
        "last_50k_blks_silo_total_trusd": round(sum(silo_amts), 2),
        "last_50k_blks_silo_max_single_trusd": round(max(silo_amts), 2) if silo_amts else 0,
        "selectors": {
            "cooldownShares": sel("cooldownShares(uint256)"),
            "cooldownAssets": sel("cooldownAssets(uint256)"),
            "unstake": sel("unstake(address)"),
            "cooldowns": sel("cooldowns(address)"),
            "silo": sel("silo()"),
            "cooldownDuration": sel("cooldownDuration()"),
            "convertToAssets": sel("convertToAssets(uint256)"),
            "previewRedeem": sel("previewRedeem(uint256)"),
        }
    }
    print(f"  strUSD: TVL=${str_total_assets/1e18:,.0f}, in_silo=${tr_in_silo/1e18:,.0f} ({out['strusd']['silo_pct_of_strusd_tvl']}%), 7d cooldowns={len(silo_amts)} (${sum(silo_amts):,.0f})")

    # 2. Fresh 3-snapshot persistence of strUSD & apyUSD & osETH via KyberSwap
    print("[2] Measuring fresh live spreads (strUSD, apyUSD, apxUSD peg, osETH)...")
    # strUSD $25k USDC -> strUSD -> redeem trUSD -> USDC
    str_snaps = []
    for s in range(3):
        q_buy = kyber_quote(USDC, STRUSD, 25_000 * 10**6)
        str_out = q_buy["amountOut"]
        tr_redeemed = (str_out * prev_redeem) // 10**18
        q_sell = kyber_quote(TRUSD, USDC, tr_redeemed)
        usdc_out = q_sell["amountOut"] / 1e6
        gross_bps = (usdc_out - 25_000.0) / 25_000.0 * 1e4
        # Also trUSD -> strUSD direct
        q_direct = kyber_quote(TRUSD, STRUSD, 25_000 * 10**18)
        tr_back = (q_direct["amountOut"] * prev_redeem) / 1e36
        direct_bps = (tr_back - 25_000.0) / 25_000.0 * 1e4
        str_snaps.append({
            "snap": s, "ts": round(time.time(), 1),
            "usdc_cycle_out": round(usdc_out, 2),
            "usdc_cycle_gross_bps": round(gross_bps, 2),
            "trusd_direct_gross_bps": round(direct_bps, 2),
            "buy_venues": q_buy["venues"], "sell_venues": q_sell["venues"],
        })
        if s < 2: time.sleep(10.0)
    out["strusd"]["live_3snap_25k"] = str_snaps
    print("  strUSD live 3-snap $25k USDC-cycle gross bps:", [x["usdc_cycle_gross_bps"] for x in str_snaps])

    # 3. apyUSD / apxUSD solvency & live spread check
    apy_conv = eth_call_u256(APYUSD, sel("convertToAssets(uint256)") + pad_u256(10**18))
    apy_prev = eth_call_u256(APYUSD, sel("previewRedeem(uint256)") + pad_u256(10**18))
    apy_assets = eth_call_u256(APYUSD, sel("totalAssets()"))
    apy_paused = eth_call_u256(APYUSD, sel("paused()"))
    unlock_paused = eth_call_u256(UNLOCK, sel("paused()"))
    unlock_supply = eth_call_u256(UNLOCK, sel("totalSupply()"))
    unlock_delay = eth_call_u256(UNLOCK, sel("unlockingDelay()"))
    q_apx_usdc = kyber_quote(APXUSD, USDC, 25_000 * 10**18, exclude_primary=False)
    apx_px = (q_apx_usdc["amountOut"] / 1e6) / 25_000.0
    q_apx_apy = kyber_quote(APXUSD, APYUSD, 25_000 * 10**18)
    apx_redeemed = (q_apx_apy["amountOut"] * apy_prev) / 1e36
    apy_net_fee_bps = (apx_redeemed - 25_000.0) / 25_000.0 * 1e4
    out["apyusd"] = {
        "apxusd_spot_usd": round(apx_px, 4),
        "apy_total_assets_apxusd": round(apy_assets / 1e18, 2),
        "apy_paused": apy_paused, "unlock_paused": unlock_paused,
        "unlock_supply_apxusd": round(unlock_supply / 1e18, 2),
        "unlock_delay_days": round(unlock_delay / 86400.0, 2),
        "convertToAssets": round(apy_conv / 1e18, 6),
        "previewRedeem": round(apy_prev / 1e18, 6),
        "live_25k_apx_to_apy_after_unlockfee_bps": round(apy_net_fee_bps, 2),
        "venues": q_apx_apy["venues"],
    }
    print(f"  apyUSD: apxUSD=${apx_px:.4f}, unlock_supply={unlock_supply/1e18:.1f}, live 25k spread (after 10bp fee)={apy_net_fee_bps:.2f} bps")

    # 4. osETH Genesis Vault exit queue & redemption audit
    print("[3] Auditing osETH & StakeWise Genesis Vault...")
    try:
        bs_gv = http_json(f"https://eth.blockscout.com/api/v2/smart-contracts/{GENESIS_VAULT}")
        # check proxy
        gv_impl_slot = eth_rpc("eth_getStorageAt", [GENESIS_VAULT, EIP1967_IMPL, "latest"])
        gv_impl = "0x" + gv_impl_slot[-40:]
        if int(gv_impl, 16):
            bs_gv = http_json(f"https://eth.blockscout.com/api/v2/smart-contracts/{gv_impl}")
        gv_funcs = [x.get("name") for x in (bs_gv.get("abi") or []) if x.get("type") == "function"]
        src_gv = bs_gv.get("source_code", "") or ""
        # Check live osETH/WETH discount via KyberSwap
        os_ctrl = "0x2a261e60fb14586b474c208b1b7ac6d0f5000306"
        os_rate = eth_call_u256(os_ctrl, sel("convertToAssets(uint256)") + pad_u256(10**18))
        q_os = kyber_quote(WETH, OSETH, 20 * 10**18)
        weth_back = (q_os["amountOut"] * os_rate) / 1e36
        os_bps = (weth_back - 20.0) / 20.0 * 1e4
        # Check redeemOsToken & exit queue view functions
        withdrawable = None
        total_assets_gv = None
        try: total_assets_gv = eth_call_u256(GENESIS_VAULT, sel("totalAssets()")) / 1e18
        except Exception: pass
        try: withdrawable = eth_call_u256(GENESIS_VAULT, sel("withdrawableAssets()")) / 1e18
        except Exception: pass
        out["oseth"] = {
            "genesis_vault_impl": gv_impl,
            "genesis_name": bs_gv.get("name"),
            "has_redeemOsToken": "redeemOsToken" in gv_funcs,
            "has_enterExitQueue": "enterExitQueue" in gv_funcs,
            "has_getExitQueueIndex": "getExitQueueIndex" in gv_funcs,
            "redeem_snippet_found": "function redeemOsToken" in src_gv,
            "os_rate": round(os_rate / 1e18, 6),
            "live_20weth_gross_bps": round(os_bps, 2),
            "venues": q_os["venues"],
            "genesis_total_assets_eth": round(total_assets_gv, 2) if total_assets_gv else None,
            "genesis_withdrawable_eth": round(withdrawable, 2) if withdrawable else None,
        }
        print(f"  osETH: live 20 WETH gross={os_bps:.2f} bps, GenesisVault impl={gv_impl}, has_redeemOsToken={'redeemOsToken' in gv_funcs}")
    except Exception as e:
        out["oseth"] = {"error": str(e)[:150]}

    # 5. Fresh Pendle v2 + Morpho Blue check for top 3 clean loops
    print("[4] Re-verifying top Pendle-Morpho loops...")
    try:
        pmkts = http_json("https://api-v2.pendle.finance/core/v1/1/markets/active").get("markets", [])
        target_names = ["reUSD", "fxSAVE", "siUSD", "apxUSD", "apyUSD"]
        pm_out = []
        for m in pmkts:
            nm = m.get("name", "")
            if any(t in nm for t in target_names):
                pm_out.append({
                    "name": nm,
                    "address": m.get("address"),
                    "pt": m.get("pt"),
                    "expiry": m.get("expiry"),
                    "impliedApy": round(float(m.get("details", {}).get("impliedApy", 0) or 0) * 100, 2),
                    "liquidityUsd": round(float(m.get("details", {}).get("liquidity", 0) or 0), 1),
                    "underlyingApy": round(float(m.get("details", {}).get("underlyingApy", 0) or 0) * 100, 2),
                })
        out["pendle_live"] = pm_out
        for p in pm_out:
            print(f"  Pendle {p['name']} ({p['expiry'][:10]}): implied={p['impliedApy']}%, liq=${p['liquidityUsd']:,.0f}")
    except Exception as e:
        out["pendle_error"] = str(e)[:120]

    with open("research/defi/raw/wave2/verify_03_erc4626_pendle.json", "w") as f:
        json.dump(out, f, indent=2)
    print("Saved research/defi/raw/wave2/verify_03_erc4626_pendle.json")

if __name__ == "__main__":
    main()
