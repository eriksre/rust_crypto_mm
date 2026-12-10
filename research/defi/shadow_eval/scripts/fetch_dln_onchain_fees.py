#!/usr/bin/env python3
"""
Fetch live on-chain deBridgeGate.globalFixedNativeFee(), maxOrderCountPerBatchEvmUnlock(),
and current gas / baseFeePerGas across all 6 EVM chains. Read-only eth_call only.
"""
import json
import os
import urllib.request
from datetime import datetime, timezone

RC = [
    0x0000000000000001, 0x0000000000008082, 0x800000000000808A, 0x8000000080008000,
    0x000000000000808B, 0x0000000080000001, 0x8000000080008081, 0x8000000000008009,
    0x000000000000008A, 0x0000000000000088, 0x0000000080008009, 0x000000008000000A,
    0x000000008000808B, 0x800000000000008B, 0x8000000000008089, 0x8000000000008003,
    0x8000000000008002, 0x8000000000000080, 0x000000000000800A, 0x800000008000000A,
    0x8000000080008081, 0x8000000000008080, 0x0000000080000001, 0x8000000080008008,
]
ROT = [[0,36,3,41,18],[1,44,10,45,2],[62,6,43,15,61],[28,55,25,21,56],[27,20,39,8,14]]
MASK64 = (1 << 64) - 1


def rotl64(x, n):
    return ((x << n) | (x >> (64 - n))) & MASK64


def keccak256(data: bytes) -> bytes:
    rate = 136
    padded = bytearray(data) + b"\x01"
    while len(padded) % rate != rate - 1:
        padded.append(0)
    padded.append(0x80)
    state = [0] * 25
    for off in range(0, len(padded), rate):
        for i in range(rate // 8):
            state[i] ^= int.from_bytes(padded[off + i * 8 : off + (i + 1) * 8], "little")
        for r in range(24):
            C = [state[x] ^ state[x + 5] ^ state[x + 10] ^ state[x + 15] ^ state[x + 20] for x in range(5)]
            D = [C[(x - 1) % 5] ^ rotl64(C[(x + 1) % 5], 1) for x in range(5)]
            for x in range(5):
                for y in range(5):
                    state[x + 5 * y] ^= D[x]
            B = [0] * 25
            for x in range(5):
                for y in range(5):
                    B[y + 5 * ((2 * x + 3 * y) % 5)] = rotl64(state[x + 5 * y], ROT[x][y])
            for x in range(5):
                for y in range(5):
                    state[x + 5 * y] = B[x + 5 * y] ^ ((~B[(x + 1) % 5 + 5 * y]) & B[(x + 2) % 5 + 5 * y])
            state[0] ^= RC[r]
    out = bytearray()
    for i in range(4):
        out.extend(state[i].to_bytes(8, "little"))
    return bytes(out)


def sel(sig: str) -> str:
    return "0x" + keccak256(sig.encode()).hex()[:8]


def rpc(url: str, method: str, params: list):
    req = urllib.request.Request(
        url,
        data=json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode(),
        headers={"Content-Type": "application/json", "User-Agent": "rust-crypto-mm-shadow-eval/1.0"},
    )
    with urllib.request.urlopen(req, timeout=12) as r:
        res = json.loads(r.read().decode())
    if "error" in res:
        raise RuntimeError(str(res["error"]))
    return res["result"]


DLN_DST = "0xE7351Fd770A37282b91D153Ee690B63579D6dd7f"
CHAINS = {
    "Arbitrum": (42161, "ETH", ["https://arbitrum-one-rpc.publicnode.com", "https://arb1.arbitrum.io/rpc"]),
    "Base": (8453, "ETH", ["https://base-rpc.publicnode.com", "https://mainnet.base.org"]),
    "Bsc": (56, "BNB", ["https://bsc-rpc.publicnode.com", "https://bsc-dataseed.binance.org"]),
    "Polygon": (137, "POL", ["https://polygon-bor-rpc.publicnode.com", "https://1rpc.io/matic"]),
    "Avalanche": (43114, "AVAX", ["https://avalanche-c-chain-rpc.publicnode.com", "https://api.avax.network/ext/bc/C/rpc"]),
    "HyperEvm": (100000022, "HYPE", ["https://rpc.hyperliquid.xyz/evm", "https://rpc.purroofgroup.com"]),
}

def main():
    s_gate = sel("deBridgeGate()")
    s_fee = sel("globalFixedNativeFee()")
    s_batch = sel("maxOrderCountPerBatchEvmUnlock()")
    print(f"Selectors: deBridgeGate()={s_gate}, globalFixedNativeFee()={s_fee}, maxBatch={s_batch}")

    out = {"utc": datetime.now(timezone.utc).isoformat(), "selectors": {"deBridgeGate": s_gate, "globalFixedNativeFee": s_fee, "maxOrderCountPerBatchEvmUnlock": s_batch}, "chains": {}}
    for name, (cid, native, rpcs) in CHAINS.items():
        rec = {"chain_id": cid, "native": native}
        for url in rpcs:
            try:
                g_raw = rpc(url, "eth_call", [{"to": DLN_DST, "data": s_gate}, "latest"])
                gate = "0x" + g_raw[-40:]
                fee_raw = rpc(url, "eth_call", [{"to": gate, "data": s_fee}, "latest"])
                batch_raw = rpc(url, "eth_call", [{"to": DLN_DST, "data": s_batch}, "latest"])
                gp_raw = rpc(url, "eth_gasPrice", [])
                blk = rpc(url, "eth_getBlockByNumber", ["latest", False])
                rec.update({
                    "rpc_used": url,
                    "deBridgeGate": gate,
                    "global_fixed_native_fee_wei": int(fee_raw, 16),
                    "global_fixed_native_fee_native": int(fee_raw, 16) / 1e18,
                    "max_batch_unlock": int(batch_raw, 16),
                    "gas_price_wei": int(gp_raw, 16),
                    "gas_price_gwei": round(int(gp_raw, 16) / 1e9, 4),
                    "base_fee_wei": int(blk["baseFeePerGas"], 16) if blk.get("baseFeePerGas") else None,
                    "block_number": int(blk["number"], 16),
                })
                break
            except Exception as e:
                rec["last_error"] = f"{url}: {str(e)[:120]}"
        out["chains"][name] = rec
        print(f"  {name}: gate={rec.get('deBridgeGate')} fee={rec.get('global_fixed_native_fee_native')} {native} gas={rec.get('gas_price_gwei')} gwei maxBatch={rec.get('max_batch_unlock')}")

    out_path = "research/defi/shadow_eval/raw/dln_onchain_fees_verified.json"
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    with open(out_path, "w") as f:
        json.dump(out, f, indent=2)
    print(f"Saved {out_path}")

if __name__ == "__main__":
    main()
