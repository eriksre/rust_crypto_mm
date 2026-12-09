#!/usr/bin/env python3
"""Wave 2 Verification 05: Base B20 allowlist/KYC check, Monad Kuru fee scale, Flare FXRP & Across SpokePool."""
import json, time, urllib.request
from datetime import datetime, timezone

# Pure-Python Keccak-256
RC = [
    0x0000000000000001, 0x0000000000008082, 0x800000000000808A, 0x8000000080008000,
    0x000000000000808B, 0x0000000080000001, 0x8000000080008081, 0x8000000000008009,
    0x000000000000008A, 0x0000000000000088, 0x0000000080008009, 0x000000008000000A,
    0x000000008000808B, 0x800000000000008B, 0x8000000000008089, 0x8000000000008003,
    0x8000000000008002, 0x8000000000000080, 0x000000000000800A, 0x800000008000000A,
    0x8000000080008081, 0x8000000000008080, 0x0000000080000001, 0x8000000080008008,
]
ROT = [[0,36,3,41,18],[1,44,10,45,2],[62,6,43,15,61],[28,55,25,21,56],[27,20,39,8,14]]
MASK64 = (1<<64)-1
def rotl64(x,n): return ((x<<n)|(x>>(64-n)))&MASK64
def keccak256(data: bytes) -> bytes:
    rate = 136
    padded = bytearray(data) + b"\x01"
    while len(padded)%rate != rate-1: padded.append(0)
    padded.append(0x80)
    state = [0]*25
    for off in range(0, len(padded), rate):
        for i in range(rate//8): state[i] ^= int.from_bytes(padded[off+i*8:off+(i+1)*8], "little")
        for r in range(24):
            C = [state[x]^state[x+5]^state[x+10]^state[x+15]^state[x+20] for x in range(5)]
            D = [C[(x-1)%5]^rotl64(C[(x+1)%5],1) for x in range(5)]
            for x in range(5):
                for y in range(5): state[x+5*y] ^= D[x]
            B = [0]*25
            for x in range(5):
                for y in range(5): B[y+5*((2*x+3*y)%5)] = rotl64(state[x+5*y], ROT[x][y])
            for x in range(5):
                for y in range(5): state[x+5*y] = B[x+5*y]^((~B[(x+1)%5+5*y])&B[(x+2)%5+5*y])
            state[0] ^= RC[r]
    return b"".join(state[i].to_bytes(8, "little") for i in range(4))

def sel(sig: str) -> str: return "0x" + keccak256(sig.encode()).hex()[:8]
def topic(sig: str) -> str: return "0x" + keccak256(sig.encode()).hex()
def pad_addr(a: str) -> str: return a.lower().replace("0x", "").zfill(64)
def pad_u256(n: int) -> str: return f"{n:064x}"

def http_json(url, payload=None, timeout=15):
    data = json.dumps(payload).encode() if payload is not None else None
    headers = {"User-Agent": "rust-crypto-mm-wave2/1.0"}
    if data is not None: headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode())

def rpc(url, method, params):
    res = http_json(url, {"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
    if "error" in res: raise RuntimeError(str(res["error"]))
    return res["result"]

def main():
    out = {"utc": datetime.now(timezone.utc).isoformat()}
    BASE_RPC = "https://base-rpc.publicnode.com"
    MONAD_RPC = "https://rpc.monad.xyz"
    FLARE_RPC = "https://flare-api.flare.network/ext/C/rpc"
    EIP1967_IMPL = "0x360894a13ba1a3210667c828492db98dca3e2076cc3735a920a3ca505d382bbc"

    # 1. Base B20 Tokenized Equities (NVDAc & TSLAc) transfer allowlist check!
    print("[1] Auditing Base B20 NVDAc transferability & allowlist/KYC...")
    NVDAC = "0xb20000000000000000000078ee7ce2fe4908108c"
    NVDAC_POOL = "0xf668e21993f0acd7ab00bb1cfbaed0df28a3c8ec"
    RANDOM_EOA = "0x1111111111111111111111111111111111111111"
    b20 = {"nvdac": NVDAC, "pool": NVDAC_POOL}
    try:
        impl_slot = rpc(BASE_RPC, "eth_getStorageAt", [NVDAC, EIP1967_IMPL, "latest"])
        impl = "0x" + impl_slot[-40:]
        b20["eip1967_impl"] = impl
        # Inspect Base Blockscout for NVDAc (or its impl)
        bs_target = impl if int(impl, 16) else NVDAC
        try:
            bs = http_json(f"https://base.blockscout.com/api/v2/smart-contracts/{bs_target}")
            src = bs.get("source_code", "") or ""
            b20["blockscout_name"] = bs.get("name")
            b20["is_verified"] = bs.get("is_verified")
            b20["abi_funcs"] = [x.get("name") for x in (bs.get("abi") or []) if x.get("type") == "function"]
            b20["src_keywords"] = {
                kw: (kw.lower() in src.lower())
                for kw in ["whitelist", "allowlist", "kyc", "attest", "blacklist", "freeze", "restrict", "compliance", "sanction", "paused"]
            }
            # Pull _update or transfer snippet
            for fn in ["function _update(", "function _beforeTokenTransfer(", "function transfer("]:
                i = src.find(fn)
                if i != -1:
                    b20["transfer_hook_snippet"] = src[i:i+1000]
                    break
        except Exception as e:
            b20["blockscout_err"] = str(e)[:120]

        # Test eth_call transfer from the Aerodrome pool (which holds NVDAc!) to RANDOM_EOA
        pool_bal = int(rpc(BASE_RPC, "eth_call", [{"to": NVDAC, "data": sel("balanceOf(address)") + pad_addr(NVDAC_POOL)}, "latest"]), 16)
        b20["pool_nvdac_balance_raw"] = str(pool_bal)
        if pool_bal > 0:
            transfer_data = sel("transfer(address,uint256)") + pad_addr(RANDOM_EOA) + pad_u256(1000)
            try:
                res = rpc(BASE_RPC, "eth_call", [{"from": NVDAC_POOL, "to": NVDAC, "data": transfer_data}, "latest"])
                b20["sim_transfer_pool_to_random_eoa"] = {"ok": True, "result": res}
            except Exception as e:
                b20["sim_transfer_pool_to_random_eoa"] = {"ok": False, "revert": str(e)[:200]}
        # Also test recent Transfer logs on NVDAc to find a regular EOA holder and simulate transfer to RANDOM_EOA
        bn = int(rpc(BASE_RPC, "eth_blockNumber", []), 16)
        try:
            lgs = rpc(BASE_RPC, "eth_getLogs", [{
                "address": NVDAC,
                "fromBlock": hex(bn - 2000),
                "toBlock": hex(bn),
                "topics": [topic("Transfer(address,address,uint256)")],
            }])
            b20["recent_2k_blks_transfers"] = len(lgs)
            uniq_to = list(set("0x" + l["topics"][2][-40:] for l in lgs))
            b20["recent_unique_receivers"] = len(uniq_to)
            # Find a non-pool holder with balance > 0 and test transfer to RANDOM_EOA
            for cand in uniq_to[:10]:
                if cand.lower() == NVDAC_POOL.lower(): continue
                bal = int(rpc(BASE_RPC, "eth_call", [{"to": NVDAC, "data": sel("balanceOf(address)") + pad_addr(cand)}, "latest"]), 16)
                if bal > 1000:
                    code = rpc(BASE_RPC, "eth_getCode", [cand, "latest"])
                    try:
                        r2 = rpc(BASE_RPC, "eth_call", [{"from": cand, "to": NVDAC, "data": transfer_data}, "latest"])
                        b20["sim_transfer_holder_to_random_eoa"] = {"holder": cand, "is_contract": len(code) > 2, "ok": True, "result": r2}
                    except Exception as e:
                        b20["sim_transfer_holder_to_random_eoa"] = {"holder": cand, "is_contract": len(code) > 2, "ok": False, "revert": str(e)[:200]}
                    break
        except Exception as e:
            b20["logs_err"] = str(e)[:120]
    except Exception as e:
        b20["error"] = str(e)[:150]
    out["base_b20"] = b20
    print("  Base B20 NVDAc:", {k: b20.get(k) for k in ("blockscout_name", "src_keywords", "sim_transfer_pool_to_random_eoa", "sim_transfer_holder_to_random_eoa")})

    # 2. Monad Kuru CLOB exact fee denominator & NVDAX/ANTX check
    print("[2] Auditing Monad Kuru CLOB fee scaling & NVDAX/ANTX tokens...")
    kuru = {}
    try:
        km = http_json("https://api.mainnet.kuru.io/api/v1/markets")
        mkts = km.get("data", {}).get("data", []) if isinstance(km.get("data"), dict) else (km.get("data") or km)
        kuru["sample_markets"] = []
        for m in (mkts[:8] if isinstance(mkts, list) else []):
            kuru["sample_markets"].append({
                "market": m.get("market") or m.get("address"),
                "symbol": m.get("symbol") or f"{m.get('basetoken',{}).get('ticker')}/{m.get('quotetoken',{}).get('ticker')}",
                "takerFeePps": m.get("takerFeePps") or m.get("taker_fee_bps"),
                "makerFeePps": m.get("makerFeePps") or m.get("maker_fee_bps"),
                "keys": list(m.keys())[:20],
            })
        # Call getMarketParams() on Kuru MONUSDC 0xc9de998e272d59a19cea3783c8dd44f87a86405d
        MONUSDC = "0xc9de998e272d59a19cea3783c8dd44f87a86405d"
        raw_mp = rpc(MONAD_RPC, "eth_call", [{"to": MONUSDC, "data": sel("getMarketParams()")}, "latest"])
        words = [int(raw_mp[2+i*64:2+(i+1)*64], 16) for i in range((len(raw_mp)-2)//64)]
        kuru["monusdc_getMarketParams_words"] = words
        print("  Kuru MONUSDC getMarketParams() words:", words)
    except Exception as e:
        kuru["error"] = str(e)[:150]
    out["monad_kuru"] = kuru

    # 3. Flare SparkDEX V4 FXRP/USDT0 live check
    print("[3] Checking Flare SparkDEX V4 FXRP/USDT0...")
    flare = {}
    try:
        # Read SparkDEX V4 FXRP/USDT0 pool address from squad1 raw file
        with open("research/defi/raw/squad1/cex_dex_lag_and_robinhood.json") as f:
            sq1 = json.load(f)
        flare["sq1_sample_keys"] = list(sq1.keys())
        # Check Flare RPC health & block
        bn = int(rpc(FLARE_RPC, "eth_blockNumber", []), 16)
        flare["block"] = bn
    except Exception as e:
        flare["error"] = str(e)[:150]
    out["flare"] = flare

    # 4. Across v3 SpokePool repaymentChainId & lpFee audit on Base Blockscout
    print("[4] Checking Across v3 SpokePool fillV3Relay on Ethereum Blockscout...")
    across = {}
    try:
        # Ethereum Across v3 SpokePool: 0x5c7BCd6E7De5423a257D81B442095A1a6ced35C5
        SPOKE = "0x5c7BCd6E7De5423a257D81B442095A1a6ced35C5"
        impl_slot = rpc("https://ethereum-rpc.publicnode.com", "eth_getStorageAt", [SPOKE, EIP1967_IMPL, "latest"])
        impl = "0x" + impl_slot[-40:]
        bs = http_json(f"https://eth.blockscout.com/api/v2/smart-contracts/{impl}")
        src = bs.get("source_code", "") or ""
        idx = src.find("function fillV3Relay(")
        across["eth_spokepool_impl"] = impl
        across["name"] = bs.get("name")
        across["fillV3Relay_snippet"] = src[idx:idx+1200] if idx != -1 else "not_found"
        # Also re-check MegaETH -> Base Across fee right now!
        q = http_json("https://app.across.to/api/suggested-fees?originChainId=4326&destinationChainId=8453&token=0x4200000000000000000000000000000000000006&amount=17000000000000000000")
        across["megaeth_to_base_live_fee"] = {
            "totalRelayFee_pct": q.get("totalRelayFee", {}).get("pct"),
            "lpFee_pct": q.get("lpFee", {}).get("pct"),
            "relayerCapitalFee_pct": q.get("relayerCapitalFee", {}).get("pct"),
            "exclusiveRelayer": q.get("exclusiveRelayer"),
        }
        print("  Across MegaETH->Base live fee:", across["megaeth_to_base_live_fee"])
    except Exception as e:
        across["error"] = str(e)[:150]
    out["across"] = across

    with open("research/defi/raw/wave2/verify_05_b20_kuru_flare_cow.json", "w") as f:
        json.dump(out, f, indent=2)
    print("Saved research/defi/raw/wave2/verify_05_b20_kuru_flare_cow.json")

if __name__ == "__main__":
    main()
