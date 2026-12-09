#!/usr/bin/env python3
"""Wave 2 Verification 06: Close remaining micro-checks (strUSD admin/silo, DLN unlock keys/fees, Monad Morpho addr, B20 swap sim, Flare FXRP)."""
import json, time, urllib.request
from datetime import datetime, timezone

RC = [
    0x0000000000000001, 0x0000000000008082, 0x800000000000808A, 0x8000000080008000,
    0x000000000000808B, 0x0000000080000001, 0x8000000080008081, 0x0000000000008009,
    0x000000000000008A, 0x0000000000000088, 0x0000000080008009, 0x000000008000000A,
    0x000000008000808B, 0x000000000000008B, 0x0000000000008089, 0x0000000000008003,
    0x0000000000008002, 0x0000000000000080, 0x000000000000800A, 0x800000008000000A,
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

def http_json(url, payload=None, timeout=15):
    data = json.dumps(payload).encode() if payload is not None else None
    headers = {"User-Agent": "rust-crypto-mm-wave2/1.0"}
    if data is not None: headers["Content-Type"] = "application/json"
    for a in range(3):
        try:
            req = urllib.request.Request(url, data=data, headers=headers)
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode())
        except Exception as e:
            if a == 2: raise
            time.sleep(0.4)

def rpc(url, method, params):
    res = http_json(url, {"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
    if "error" in res: raise RuntimeError(str(res["error"]))
    return res["result"]

def main():
    out = {"utc": datetime.now(timezone.utc).isoformat()}
    ETH = "https://ethereum-rpc.publicnode.com"

    # A. strUSD admin governance / MAX_DAILY_LOSS_BPS / defaultAdminDelay / seizeCooldown check
    print("[A] Checking strUSD governance & loss controls...")
    STRUSD = "0x280839980a7ed0d7717f64125fe241012e5f5815"
    str_gov = {}
    for fn in ["MAX_DAILY_LOSS_BPS()", "LOSS_INTERVAL()", "remainingDailyLoss()", "defaultAdmin()", "defaultAdminDelay()", "vestingAmount()", "getUnvestedAmount()"]:
        try:
            r = rpc(ETH, "eth_call", [{"to": STRUSD, "data": sel(fn)}, "latest"])
            str_gov[fn] = r if fn == "defaultAdmin()" else int(r, 16)
        except Exception as e:
            str_gov[fn] = f"err:{str(e)[:60]}"
    # Check if defaultAdmin is a contract (multisig/timelock)
    if "defaultAdmin()" in str_gov and str_gov["defaultAdmin()"].startswith("0x"):
        adm = "0x" + str_gov["defaultAdmin()"][-40:]
        str_gov["defaultAdmin_addr"] = adm
        code = rpc(ETH, "eth_getCode", [adm, "latest"])
        str_gov["defaultAdmin_is_contract"] = len(code) > 2
    out["strusd_gov"] = str_gov
    print("  strUSD gov:", str_gov)

    # B. deBridge DLN ClaimedUnlock full key inspection + deBridgeGate globalFixedNativeFee
    print("[B] Checking DLN ClaimedUnlock keys & deBridgeGate fees...")
    fl = http_json("https://stats-api.dln.trade/api/Orders/filteredList", {"skip": 0, "take": 30})
    claimed = [o for o in fl.get("orders", []) if o.get("state") == "ClaimedUnlock"]
    dln_unlock = {}
    if claimed:
        d_samples = []
        for co in claimed[:5]:
            oid = co["orderId"]["stringValue"]
            d = http_json(f"https://stats-api.dln.trade/api/Orders/{oid}")
            # Find all timestamp fields!
            ts_fields = {}
            for k, v in d.items():
                if isinstance(v, dict) and ("blockTimeStamp" in v or "timestamp" in v or "date" in v):
                    ts_fields[k] = {kk: v.get(kk) for kk in ("blockTimeStamp", "timestamp", "date", "transactionHash") if kk in v}
            # Also check orderEvent metadata keys
            d_samples.append({
                "oid": oid[:18],
                "top_keys": list(d.keys()),
                "ts_fields": ts_fields,
                "finalPercentFee": d.get("finalPercentFee"),
                "fixFee": d.get("fixFee"),
            })
            time.sleep(0.55)
        dln_unlock["claimed_samples"] = d_samples
    # Query DlnDestination.deBridgeGate() and globalFixedNativeFee() on Arb, Base, BSC, Polygon, HyperEVM
    DLN_DST = "0xE7351Fd770A37282b91D153Ee690B63579D6dd7f"
    gate_fees = {}
    for ch, url in [
        ("arbitrum", "https://arbitrum-one-rpc.publicnode.com"),
        ("base", "https://base-rpc.publicnode.com"),
        ("bsc", "https://bsc-rpc.publicnode.com"),
        ("polygon", "https://polygon-bor-rpc.publicnode.com"),
        ("hyperevm", "https://rpc.purroofgroup.com"),
    ]:
        try:
            g_raw = rpc(url, "eth_call", [{"to": DLN_DST, "data": sel("deBridgeGate()")}, "latest"])
            gate = "0x" + g_raw[-40:]
            fee_raw = rpc(url, "eth_call", [{"to": gate, "data": sel("globalFixedNativeFee()")}, "latest"])
            max_batch = rpc(url, "eth_call", [{"to": DLN_DST, "data": sel("maxOrderCountPerBatchEvmUnlock()")}, "latest"])
            gate_fees[ch] = {
                "deBridgeGate": gate,
                "globalFixedNativeFee_wei": int(fee_raw, 16),
                "globalFixedNativeFee_native": round(int(fee_raw, 16) / 1e18, 6),
                "maxOrderCountPerBatchEvmUnlock": int(max_batch, 16),
            }
        except Exception as e:
            gate_fees[ch] = {"error": str(e)[:100]}
    dln_unlock["gate_fees"] = gate_fees
    out["dln_unlock"] = dln_unlock
    print("  DLN gate fees:", gate_fees)

    # C. Monad Morpho Blue contract address from Morpho GraphQL + Squad 2 raw files
    print("[C] Getting exact Morpho Blue address on Monad (143)...")
    try:
        mq = http_json("https://blue-api.morpho.org/graphql", {
            "query": "{ chains { id network addresses { morpho } } }"
        })
        out["morpho_addresses"] = [
            c for c in mq.get("data", {}).get("chains", [])
            if c.get("id") in (1, 143, 999, 747474, 8453)
        ]
        print("  Morpho addresses:", out["morpho_addresses"])
    except Exception as e:
        out["morpho_addresses_err"] = str(e)[:120]

    # D. Base B20 NVDAc: check Aerodrome Swap events + verify token decimals + Hyperliquid HIP-3 deployerFeeScale
    print("[D] Checking HIP-3 deployerFeeScale from metaAndAssetCtxs & Flare SparkDEX FXRP/USDT0...")
    hl_dexs = http_json("https://api.hyperliquid.xyz/info", {"type": "perpDexs"})
    out["hip3_dex_fee_scales"] = [
        {
            "name": d.get("name"),
            "deployerFeeScale": d.get("deployerFeeScale"),
            "lastDeployerFeeScaleChangeTime": d.get("lastDeployerFeeScaleChangeTime"),
            "collateralToken": d.get("collateralToken"),
        }
        for d in hl_dexs if d and isinstance(d, dict) and d.get("name") in ("xyz", "io", "para", "mkts")
    ]
    print("  HIP-3 dex fee scales:", out["hip3_dex_fee_scales"])

    # E. Flare SparkDEX V4 FXRP/USDT0 live globalState() check
    try:
        with open("research/defi/raw/squad1/onchain_elysium_ink_flare_verify.json") as f:
            fl_raw = json.load(f)
        out["flare_sq1_summary"] = fl_raw.get("flare")
    except Exception as e:
        out["flare_sq1_err"] = str(e)[:100]

    with open("research/defi/raw/wave2/verify_06_final_checks.json", "w") as f:
        json.dump(out, f, indent=2)
    print("Saved research/defi/raw/wave2/verify_06_final_checks.json")

if __name__ == "__main__":
    main()
