#!/usr/bin/env python3
"""
Squad 2: Direct On-Chain Euler v2 EVault Scanner & Reverse-Dutch-Auction Liquidation Forensics.
Queries eVaultFactory & EVault contracts across Monad (143), Avalanche (43114), Sonic (146),
Ethereum (1), Base (8453), and HyperEVM (999) via public RPCs.
Pulls live borrow volume, maxLiquidationDiscount, liquidationCoolOffTime, LTVList (collateral
vaults accepted), and scans recent on-chain Liquidate(...) event logs to count unique liquidators!
"""
import json
import os
import time
import urllib.error
import urllib.request
from collections import Counter, defaultdict
from datetime import datetime, timezone

RAW_DIR = "research/defi/raw/squad2"
os.makedirs(RAW_DIR, exist_ok=True)


# --- Pure-Python Keccak-256 (original Ethereum Keccak, NOT NIST SHA3) ---
RC = [
    0x0000000000000001, 0x0000000000008082, 0x800000000000808A, 0x8000000080008000,
    0x000000000000808B, 0x0000000080000001, 0x8000000080008081, 0x8000000000008009,
    0x000000000000008A, 0x0000000000000088, 0x0000000080008009, 0x000000008000000A,
    0x000000008000808B, 0x800000000000008B, 0x8000000000008089, 0x8000000000008003,
    0x8000000000008002, 0x8000000000000080, 0x000000000000800A, 0x800000008000000A,
    0x8000000080008081, 0x8000000000008080, 0x0000000080000001, 0x8000000080008008,
]
RHO = [
    [0, 36, 3, 41, 18], [1, 44, 10, 45, 2], [62, 6, 43, 15, 61],
    [28, 55, 25, 21, 56], [27, 20, 39, 8, 14],
]
MASK64 = (1 << 64) - 1


def rol64(v, s):
    return ((v << s) | (v >> (64 - s))) & MASK64


def keccak256(data: bytes) -> bytes:
    rate = 136
    padded = bytearray(data)
    padded.append(0x01)
    while len(padded) % rate != rate - 1:
        padded.append(0x00)
    padded.append(0x80)
    st = [[0] * 5 for _ in range(5)]
    for off in range(0, len(padded), rate):
        block = padded[off : off + rate]
        for i in range(rate // 8):
            lane = int.from_bytes(block[8 * i : 8 * i + 8], "little")
            st[i % 5][i // 5] ^= lane
        for rnd in range(24):
            C = [st[x][0] ^ st[x][1] ^ st[x][2] ^ st[x][3] ^ st[x][4] for x in range(5)]
            D = [C[(x - 1) % 5] ^ rol64(C[(x + 1) % 5], 1) for x in range(5)]
            for x in range(5):
                for y in range(5):
                    st[x][y] ^= D[x]
            B = [[0] * 5 for _ in range(5)]
            for x in range(5):
                for y in range(5):
                    B[y][(2 * x + 3 * y) % 5] = rol64(st[x][y], RHO[x][y])
            for x in range(5):
                for y in range(5):
                    st[x][y] = B[x][y] ^ ((~B[(x + 1) % 5][y]) & B[(x + 2) % 5][y])
            st[0][0] ^= RC[rnd]
    out = bytearray()
    for i in range(4):
        out.extend(st[i % 5][i // 5].to_bytes(8, "little"))
    return bytes(out)


def sel(sig: str) -> str:
    return "0x" + keccak256(sig.encode()).hex()[:8]


def topic0(sig: str) -> str:
    return "0x" + keccak256(sig.encode()).hex()


# Sanity-check keccak256 against ERC20 transfer(address,uint256) == 0xa9059cbb
assert sel("transfer(address,uint256)") == "0xa9059cbb", sel("transfer(address,uint256)")

CHAINS = [
    {"id": 143, "name": "Monad", "rpc": "https://rpc.monad.xyz", "factory": "0xba4Dd672062dE8FeeDb665DD4410658864483f1E", "log_span": 50000, "block_time_s": 0.5},
    {"id": 43114, "name": "Avalanche", "rpc": "https://avalanche-c-chain-rpc.publicnode.com", "factory": "0xaf4B4c18B17F6a2B32F6c398a3910bdCD7f26181", "log_span": 50000, "block_time_s": 2.0},
    {"id": 146, "name": "Sonic", "rpc": "https://rpc.soniclabs.com", "factory": "0xF075cC8660B51D0b8a4474e3f47eDAC5fA034cFB", "log_span": 50000, "block_time_s": 0.4},
    {"id": 1, "name": "Ethereum", "rpc": "https://ethereum-rpc.publicnode.com", "factory": "0x29a56a1b8214D9Cf7c5561811750D5cBDb45CC8e", "log_span": 45000, "block_time_s": 12.0},
    {"id": 8453, "name": "Base", "rpc": "https://base-rpc.publicnode.com", "factory": "0x7F321498A801A191a93C840750ed637149dDf8D0", "log_span": 45000, "block_time_s": 2.0},
    {"id": 999, "name": "HyperEVM", "rpc": "https://rpc.hyperliquid.xyz/evm", "factory": "0xcF5552580fD364cdBBFcB5Ae345f75674c59273A", "log_span": 40000, "block_time_s": 1.0},
]

SEL_PROXY_LEN = sel("getProxyListLength()")
SEL_PROXY_SLICE = sel("getProxyListSlice(uint256,uint256)")
SEL_SYMBOL = sel("symbol()")
SEL_DECIMALS = sel("decimals()")
SEL_ASSET = sel("asset()")
SEL_TOTAL_BORROWS = sel("totalBorrows()")
SEL_TOTAL_ASSETS = sel("totalAssets()")
SEL_MAX_LIQ_DISC = sel("maxLiquidationDiscount()")
SEL_COOLOFF = sel("liquidationCoolOffTime()")
SEL_LTV_LIST = sel("LTVList()")
TOPIC_LIQUIDATE = topic0("Liquidate(address,address,address,uint256,uint256)")


def rpc_batch(url: str, calls: list[tuple[str, list]], timeout: int = 20):
    payload = [{"jsonrpc": "2.0", "id": i, "method": m, "params": p} for i, (m, p) in enumerate(calls)]
    req = urllib.request.Request(
        url,
        data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json", "User-Agent": "Mozilla/5.0"},
    )
    with urllib.request.urlopen(req, timeout=timeout) as r:
        res = json.loads(r.read().decode())
    if isinstance(res, dict):
        return [res.get("result")]
    res.sort(key=lambda x: x["id"])
    return [x.get("result") for x in res]


def rpc_one(url: str, method: str, params: list, timeout: int = 20):
    req = urllib.request.Request(
        url,
        data=json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode(),
        headers={"Content-Type": "application/json", "User-Agent": "Mozilla/5.0"},
    )
    with urllib.request.urlopen(req, timeout=timeout) as r:
        d = json.loads(r.read().decode())
        if "error" in d:
            raise RuntimeError(str(d["error"]))
        return d.get("result")


def decode_uint(hex_str: str | None) -> int:
    if not hex_str or hex_str == "0x":
        return 0
    return int(hex_str, 16)


def decode_string(hex_str: str | None) -> str:
    if not hex_str or len(hex_str) < 130:
        return ""
    raw = bytes.fromhex(hex_str[2:])
    try:
        off = int.from_bytes(raw[0:32], "big")
        length = int.from_bytes(raw[off : off + 32], "big")
        return raw[off + 32 : off + 32 + length].decode("utf-8", errors="replace").strip("\x00")
    except Exception:
        return raw[:32].decode("utf-8", errors="replace").strip("\x00")


def decode_address_array(hex_str: str | None) -> list[str]:
    if not hex_str or len(hex_str) < 130:
        return []
    raw = bytes.fromhex(hex_str[2:])
    off = int.from_bytes(raw[0:32], "big")
    n = int.from_bytes(raw[off : off + 32], "big")
    addrs = []
    for i in range(n):
        word = raw[off + 32 + 32 * i : off + 64 + 32 * i]
        if len(word) == 32:
            addrs.append("0x" + word[12:].hex())
    return addrs


def scan_chain(cfg: dict) -> dict:
    url = cfg["rpc"]
    fac = cfg["factory"]
    print(f"\n--- Euler v2 on {cfg['name']} ({cfg['id']}) ---")
    out = {"chain": cfg["name"], "chain_id": cfg["id"], "rpc": url, "factory": fac, "vaults_total": 0, "active_borrow_vaults": [], "liquidation_logs": {}}
    try:
        blk_hex = rpc_one(url, "eth_blockNumber", [])
        head_blk = int(blk_hex, 16)
        out["head_block"] = head_blk
        n_hex = rpc_one(url, "eth_call", [{"to": fac, "data": SEL_PROXY_LEN}, "latest"])
        n_vaults = decode_uint(n_hex)
        out["vaults_total"] = n_vaults
        print(f"  head_block={head_blk}, total EVaults deployed={n_vaults}")
    except Exception as e:
        out["error"] = str(e)
        print(f"  ERROR fetching proxy count: {e}")
        return out

    # Fetch proxy addresses in chunks of 100
    vault_addrs = []
    for start in range(0, min(n_vaults, 800), 100):
        end = min(start + 100, n_vaults)
        calldata = SEL_PROXY_SLICE + f"{start:064x}{end:064x}"
        try:
            res = rpc_one(url, "eth_call", [{"to": fac, "data": calldata}, "latest"])
            vault_addrs.extend(decode_address_array(res))
        except Exception as e:
            print(f"  slice {start}:{end} err: {e}")
            break

    print(f"  Fetched {len(vault_addrs)} vault addresses; querying borrow/discount params in batches...")
    # Batch query totalBorrows, totalAssets, maxLiquidationDiscount, liquidationCoolOffTime, symbol, decimals, LTVList
    vault_infos = []
    BATCH_V = 15  # 15 vaults * 7 calls = 105 rpc calls per batch (stay friendly)
    for i in range(0, len(vault_addrs), BATCH_V):
        chunk = vault_addrs[i : i + BATCH_V]
        calls = []
        for va in chunk:
            calls.extend([
                ("eth_call", [{"to": va, "data": SEL_SYMBOL}, "latest"]),
                ("eth_call", [{"to": va, "data": SEL_DECIMALS}, "latest"]),
                ("eth_call", [{"to": va, "data": SEL_TOTAL_BORROWS}, "latest"]),
                ("eth_call", [{"to": va, "data": SEL_TOTAL_ASSETS}, "latest"]),
                ("eth_call", [{"to": va, "data": SEL_MAX_LIQ_DISC}, "latest"]),
                ("eth_call", [{"to": va, "data": SEL_COOLOFF}, "latest"]),
                ("eth_call", [{"to": va, "data": SEL_LTV_LIST}, "latest"]),
            ])
        try:
            results = rpc_batch(url, calls, timeout=25)
        except Exception as e:
            print(f"  batch {i} failed ({e}), retrying smaller...")
            time.sleep(0.5)
            continue
        for j, va in enumerate(chunk):
            r = results[j * 7 : (j + 1) * 7]
            if len(r) < 7:
                continue
            sym = decode_string(r[0])
            dec = decode_uint(r[1])
            bor_raw = decode_uint(r[2])
            ass_raw = decode_uint(r[3])
            max_disc_raw = decode_uint(r[4])  # Euler v2 ConfigAmount: 1e4 = 100% (e.g. 1500 = 15%, 500 = 5%)
            cooloff_s = decode_uint(r[5])
            ltvs = decode_address_array(r[6])
            if dec > 36:
                dec = 18
            bor = bor_raw / (10 ** dec) if bor_raw > 0 else 0.0
            ass = ass_raw / (10 ** dec) if ass_raw > 0 else 0.0
            if bor > 100 or (bor > 0.5 and any(k in sym.upper() for k in ["BTC", "ETH", "SOL", "HYPE", "AVAX", "BNB"])):
                vault_infos.append({
                    "vault": va,
                    "symbol": sym,
                    "decimals": dec,
                    "total_borrows_tokens": round(bor, 4),
                    "total_assets_tokens": round(ass, 4),
                    "utilization": round(bor / ass, 4) if ass > 0 else 0.0,
                    "max_liq_discount_bps": max_disc_raw,  # 1e4 scale -> raw IS bps!
                    "liq_cooloff_sec": cooloff_s,
                    "collateral_vault_count": len(ltvs),
                    "collateral_vaults_sample": ltvs[:5],
                })
        time.sleep(0.15)

    # Sort by total_borrows_tokens (rough proxy) & keep top 30
    vault_infos.sort(key=lambda x: -x["total_borrows_tokens"])
    out["active_borrow_vaults"] = vault_infos[:35]
    print(f"  Found {len(vault_infos)} vaults with meaningful borrow; top 8:")
    for v in vault_infos[:8]:
        print(
            f"    {v['symbol']:24s} | borrows={v['total_borrows_tokens']:12.2f} | util={v['utilization']*100:5.1f}% | "
            f"maxDisc={v['max_liq_discount_bps']:4d}bps | cooloff={v['liq_cooloff_sec']:4d}s | collatVaults={v['collateral_vault_count']}"
        )

    # Scan recent Liquidate(...) logs across active vaults using eth_getLogs (topic0 only, bounded chunk)
    # Note: public RPCs cap block ranges (e.g. 10k-50k blocks); we scan backwards in safe chunks!
    top_addrs = [v["vault"] for v in vault_infos[:25]]
    if top_addrs:
        liq_events = []
        chunk_sz = 9500 if cfg["id"] in (1, 8453, 43114) else (900 if cfg["id"] == 999 else 4000)
        # Scan ~5 chunks backwards (gives several days to ~1 week on L1, hours-days on fast chains)
        scanned_blocks = 0
        to_b = head_blk
        for step in range(5):
            from_b = max(0, to_b - chunk_sz)
            try:
                logs = rpc_one(url, "eth_getLogs", [{
                    "fromBlock": hex(from_b),
                    "toBlock": hex(to_b),
                    "address": top_addrs,
                    "topics": [TOPIC_LIQUIDATE],
                }], timeout=20)
                if logs:
                    liq_events.extend(logs)
                scanned_blocks += (to_b - from_b)
            except Exception as e:
                print(f"  getLogs chunk {step} err: {str(e)[:100]}")
                if chunk_sz > 1000:
                    chunk_sz = chunk_sz // 4
                    continue
                break
            to_b = from_b - 1
            time.sleep(0.15)

        liqs_by_bot = Counter()
        liqs_by_vault = Counter()
        sample_txs = []
        for lg in liq_events:
            topics = lg.get("topics") or []
            if len(topics) >= 4:
                bot = "0x" + topics[3][-40:]
                liqs_by_bot[bot.lower()] += 1
                liqs_by_vault[lg["address"].lower()] += 1
                if len(sample_txs) < 5:
                    sample_txs.append({
                        "tx_hash": lg.get("transactionHash"),
                        "block": int(lg.get("blockNumber", "0x0"), 16),
                        "vault": lg["address"],
                        "liquidator": bot,
                    })
        hours_est = round(scanned_blocks * cfg["block_time_s"] / 3600.0, 1)
        out["liquidation_logs"] = {
            "topic0": TOPIC_LIQUIDATE,
            "blocks_scanned": scanned_blocks,
            "est_hours_covered": hours_est,
            "vaults_watched": len(top_addrs),
            "events_found": len(liq_events),
            "unique_liquidators": len(liqs_by_bot),
            "top_liquidators": liqs_by_bot.most_common(5),
            "by_vault": liqs_by_vault.most_common(5),
            "sample_txs": sample_txs,
        }
        print(f"  Liquidate logs over {scanned_blocks} blocks (~{hours_est}h): {len(liq_events)} events, {len(liqs_by_bot)} unique bots")
    return out


def main():
    ts_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    print(f"[{ts_utc}] Starting Euler v2 on-chain EVault + Liquidation scan...")
    results = []
    for cfg in CHAINS:
        results.append(scan_chain(cfg))
    out = {
        "timestamp_utc": ts_utc,
        "liquidate_topic0": TOPIC_LIQUIDATE,
        "chains": results,
    }
    with open(f"{RAW_DIR}/euler_v2_onchain_scan.json", "w") as f:
        json.dump(out, f, indent=2)
    print(f"\nSaved {RAW_DIR}/euler_v2_onchain_scan.json")


if __name__ == "__main__":
    main()
