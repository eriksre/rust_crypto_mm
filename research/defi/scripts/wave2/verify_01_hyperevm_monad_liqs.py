#!/usr/bin/env python3
"""Wave 2 Verification 01: HyperEVM (Morpho + HyperLend) & Monad (Morpho + Euler v2) liquidations."""
import json, time, urllib.request, urllib.error, hashlib
from datetime import datetime, timezone

# Pure-Python Keccak-256 (standard Ethereum)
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

def rotl64(x, n):
    return ((x << n) | (x >> (64 - n))) & MASK64

def keccak256(data: bytes) -> bytes:
    rate = 136
    padded = bytearray(data)
    padded.append(0x01)
    while len(padded) % rate != rate - 1:
        padded.append(0x00)
    padded.append(0x80)
    state = [0] * 25
    for off in range(0, len(padded), rate):
        for i in range(rate // 8):
            lane = int.from_bytes(padded[off + i*8 : off + (i+1)*8], "little")
            state[i] ^= lane
        for r in range(24):
            C = [state[x] ^ state[x+5] ^ state[x+10] ^ state[x+15] ^ state[x+20] for x in range(5)]
            D = [C[(x-1)%5] ^ rotl64(C[(x+1)%5], 1) for x in range(5)]
            for x in range(5):
                for y in range(5):
                    state[x + 5*y] ^= D[x]
            B = [0] * 25
            for x in range(5):
                for y in range(5):
                    B[y + 5*((2*x + 3*y)%5)] = rotl64(state[x + 5*y], ROT[x][y])
            for x in range(5):
                for y in range(5):
                    state[x + 5*y] = B[x + 5*y] ^ ((~B[(x+1)%5 + 5*y]) & B[(x+2)%5 + 5*y])
            state[0] ^= RC[r]
    out = bytearray()
    for i in range(4):
        out.extend(state[i].to_bytes(8, "little"))
    return bytes(out)

def sel(sig: str) -> str:
    return "0x" + keccak256(sig.encode()).hex()[:8]

def topic(sig: str) -> str:
    return "0x" + keccak256(sig.encode()).hex()

def http_json(url: str, payload=None, timeout=15):
    data = json.dumps(payload).encode() if payload is not None else None
    headers = {"User-Agent": "rust-crypto-mm-wave2/1.0"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers)
    t0 = time.monotonic()
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        body = resp.read()
        ms = (time.monotonic() - t0) * 1000.0
        return json.loads(body.decode()), ms

def rpc(url: str, method: str, params: list, timeout=15):
    res, ms = http_json(url, {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}, timeout=timeout)
    if "error" in res:
        raise RuntimeError(f"RPC error {res['error']}")
    return res["result"], ms

def main():
    out = {
        "utc": datetime.now(timezone.utc).isoformat(),
        "hyperevm": {},
        "monad": {},
    }

    # 1. HyperLend API inspect to get exact Pool / addresses
    print("[1] Fetching HyperLend markets API...")
    try:
        hl_api, ms = http_json("https://api.hyperlend.finance/data/markets?chain=hyperEvm", timeout=15)
        out["hyperevm"]["hyperlend_api_ms"] = round(ms, 1)
        out["hyperevm"]["hyperlend_api_keys"] = list(hl_api.keys()) if isinstance(hl_api, dict) else type(hl_api).__name__
        # Extract pool address or reserve addresses
        reserves = hl_api.get("reserves", hl_api) if isinstance(hl_api, dict) else hl_api
        if isinstance(reserves, list) and reserves:
            out["hyperevm"]["hyperlend_reserve_count"] = len(reserves)
            out["hyperevm"]["hyperlend_sample_keys"] = list(reserves[0].keys())
            out["hyperevm"]["hyperlend_top_reserves"] = [
                {
                    "symbol": r.get("symbol"),
                    "underlyingAsset": r.get("underlyingAsset"),
                    "aTokenAddress": r.get("aTokenAddress"),
                    "variableDebtTokenAddress": r.get("variableDebtTokenAddress"),
                    "reserveLiquidationBonus": r.get("reserveLiquidationBonus"),
                    "reserveLiquidationThreshold": r.get("reserveLiquidationThreshold"),
                    "priceInMarketReferenceCurrency": r.get("priceInMarketReferenceCurrency"),
                    "totalScaledVariableDebt": r.get("totalScaledVariableDebt"),
                }
                for r in reserves[:10]
            ]
            # Try reading POOL() from first aToken!
            first_atoken = reserves[0].get("aTokenAddress")
            out["hyperevm"]["first_atoken"] = first_atoken
        if isinstance(hl_api, dict):
            for k, v in hl_api.items():
                if k != "reserves" and not isinstance(v, (list, dict)):
                    out["hyperevm"][f"api_{k}"] = v
    except Exception as e:
        out["hyperevm"]["hyperlend_api_error"] = str(e)

    # 2. HyperEVM RPC verification
    hevm_rpcs = [
        ("purroofgroup", "https://rpc.purroofgroup.com"),
        ("hyperliquid_official", "https://rpc.hyperliquid.xyz/evm"),
        ("drpc", "https://hyperliquid.drpc.org"),
    ]
    hevm_rpc_status = {}
    working_rpc = None
    head_block = None
    for name, url in hevm_rpcs:
        try:
            bn_hex, ms = rpc(url, "eth_blockNumber", [])
            bn = int(bn_hex, 16)
            cid_hex, _ = rpc(url, "eth_chainId", [])
            hevm_rpc_status[name] = {"ok": True, "block": bn, "chainId": int(cid_hex, 16), "ms": round(ms, 1)}
            if working_rpc is None:
                working_rpc = (name, url)
                head_block = bn
        except Exception as e:
            hevm_rpc_status[name] = {"ok": False, "error": str(e)}
    out["hyperevm"]["rpcs"] = hevm_rpc_status
    print("HyperEVM RPCs:", hevm_rpc_status)

    if working_rpc:
        wname, wurl = working_rpc
        # Verify Morpho Blue 0x68e37dE8d93d3496ae143F2E900490f6280C57cD
        morpho_addr = "0x68e37dE8d93d3496ae143F2E900490f6280C57cD"
        try:
            code, _ = rpc(wurl, "eth_getCode", [morpho_addr, "latest"])
            owner_raw, _ = rpc(wurl, "eth_call", [{"to": morpho_addr, "data": sel("owner()")}, "latest"])
            out["hyperevm"]["morpho_blue"] = {
                "address": morpho_addr,
                "bytecode_len": (len(code) - 2) // 2,
                "owner": "0x" + owner_raw[-40:],
                "selectors": {
                    "liquidate": sel("liquidate((address,address,address,address,uint256),address,uint256,uint256,bytes)"),
                    "flashLoan": sel("flashLoan(address,uint256,bytes)"),
                    "position": sel("position(bytes32,address)"),
                    "market": sel("market(bytes32)"),
                    "idToMarketParams": sel("idToMarketParams(bytes32)"),
                    "Liquidate_topic0": topic("Liquidate(bytes32,address,address,uint256,uint256,uint256,uint256,uint256)"),
                }
            }
        except Exception as e:
            out["hyperevm"]["morpho_blue_error"] = str(e)

        # Discover HyperLend Pool via aToken.POOL()
        hl_pool = None
        first_atoken = out["hyperevm"].get("first_atoken")
        if first_atoken:
            try:
                pool_raw, _ = rpc(wurl, "eth_call", [{"to": first_atoken, "data": sel("POOL()")}, "latest"])
                hl_pool = "0x" + pool_raw[-40:]
                code, _ = rpc(wurl, "eth_getCode", [hl_pool, "latest"])
                ap_raw, _ = rpc(wurl, "eth_call", [{"to": hl_pool, "data": sel("ADDRESSES_PROVIDER()")}, "latest"])
                fl_prem_raw, _ = rpc(wurl, "eth_call", [{"to": hl_pool, "data": sel("FLASHLOAN_PREMIUM_TOTAL()")}, "latest"])
                addr_provider = "0x" + ap_raw[-40:]
                oracle_raw, _ = rpc(wurl, "eth_call", [{"to": addr_provider, "data": sel("getPriceOracle()")}, "latest"])
                out["hyperevm"]["hyperlend_pool"] = {
                    "address": hl_pool,
                    "bytecode_len": (len(code) - 2) // 2,
                    "addresses_provider": addr_provider,
                    "price_oracle": "0x" + oracle_raw[-40:],
                    "flashloan_premium_total_bps": int(fl_prem_raw, 16),
                    "selectors": {
                        "liquidationCall": sel("liquidationCall(address,address,address,uint256,bool)"),
                        "flashLoanSimple": sel("flashLoanSimple(address,address,uint256,bytes,uint16)"),
                        "getUserAccountData": sel("getUserAccountData(address)"),
                        "getReserveData": sel("getReserveData(address)"),
                        "LiquidationCall_topic0": topic("LiquidationCall(address,address,address,uint256,uint256,address,bool)"),
                    }
                }
                print("Verified HyperLend Pool:", hl_pool, "flashloan prem bps:", int(fl_prem_raw, 16))
            except Exception as e:
                out["hyperevm"]["hyperlend_pool_error"] = str(e)

        # Scan HyperLend LiquidationCall logs across multiple RPCs (find widest allowed range)
        liq_topic = topic("LiquidationCall(address,address,address,uint256,uint256,address,bool)")
        morpho_liq_topic = topic("Liquidate(bytes32,address,address,uint256,uint256,uint256,uint256,uint256)")
        if hl_pool:
            log_scan_results = {}
            for name, url in hevm_rpcs:
                if not hevm_rpc_status.get(name, {}).get("ok"):
                    continue
                bn = hevm_rpc_status[name]["block"]
                # Probe max block range: try 50000, 10000, 5000, 1000
                best_chunk = None
                for chunk in [50000, 10000, 5000, 1000]:
                    try:
                        logs, ms = rpc(url, "eth_getLogs", [{
                            "address": hl_pool,
                            "fromBlock": hex(bn - chunk),
                            "toBlock": hex(bn),
                            "topics": [liq_topic],
                        }], timeout=15)
                        best_chunk = chunk
                        log_scan_results[name] = {"max_chunk_tested": chunk, "initial_logs": len(logs), "ms": round(ms, 1)}
                        break
                    except Exception as e:
                        log_scan_results[name] = {"chunk_failed": chunk, "error": str(e)[:120]}
                if best_chunk:
                    # Scan up to 15 chunks backwards (up to 750k blocks = ~8.6 days if 50k chunks!)
                    all_hl_logs = []
                    all_m_logs = []
                    chunks_scanned = 0
                    cur_to = bn
                    max_chunks = 16 if best_chunk >= 10000 else 12
                    for i in range(max_chunks):
                        cur_from = max(0, cur_to - best_chunk + 1)
                        try:
                            hl_l, _ = rpc(url, "eth_getLogs", [{
                                "address": hl_pool,
                                "fromBlock": hex(cur_from),
                                "toBlock": hex(cur_to),
                                "topics": [liq_topic],
                            }], timeout=15)
                            all_hl_logs.extend(hl_l)
                            m_l, _ = rpc(url, "eth_getLogs", [{
                                "address": morpho_addr,
                                "fromBlock": hex(cur_from),
                                "toBlock": hex(cur_to),
                                "topics": [morpho_liq_topic],
                            }], timeout=15)
                            all_m_logs.extend(m_l)
                            chunks_scanned += 1
                            cur_to = cur_from - 1
                            time.sleep(0.15)
                        except Exception as e:
                            log_scan_results[name]["stopped_at_chunk"] = i
                            log_scan_results[name]["stop_error"] = str(e)[:120]
                            break
                    span_blocks = bn - cur_to
                    log_scan_results[name]["chunks_scanned"] = chunks_scanned
                    log_scan_results[name]["span_blocks"] = span_blocks
                    log_scan_results[name]["approx_hours"] = round(span_blocks / 3600.0, 2)
                    log_scan_results[name]["hyperlend_liq_count"] = len(all_hl_logs)
                    log_scan_results[name]["morpho_liq_count"] = len(all_m_logs)

                    # Fetch receipts for up to 25 HyperLend liqs and 15 Morpho liqs
                    hl_txs = []
                    seen_tx = set()
                    for lg in all_hl_logs:
                        txh = lg["transactionHash"]
                        if txh in seen_tx:
                            continue
                        seen_tx.add(txh)
                        if len(hl_txs) >= 30:
                            break
                        try:
                            rcpt, _ = rpc(url, "eth_getTransactionReceipt", [txh], timeout=12)
                            tx, _ = rpc(url, "eth_getTransactionByHash", [txh], timeout=12)
                            data_hex = lg["data"][2:]
                            debt_covered = int(data_hex[0:64], 16)
                            liq_collat = int(data_hex[64:128], 16)
                            liquidator = "0x" + data_hex[128+24:192]
                            gas_used = int(rcpt["gasUsed"], 16)
                            eff_gp = int(rcpt.get("effectiveGasPrice", "0x0"), 16)
                            prio_fee = int(tx.get("maxPriorityFeePerGas", "0x0"), 16)
                            hl_txs.append({
                                "tx": txh,
                                "block": int(lg["blockNumber"], 16),
                                "tx_index": int(rcpt["transactionIndex"], 16),
                                "from": rcpt["from"],
                                "to": rcpt["to"],
                                "liquidator_arg": liquidator,
                                "collateral": "0x" + lg["topics"][1][-40:],
                                "debt": "0x" + lg["topics"][2][-40:],
                                "debt_covered_raw": str(debt_covered),
                                "collat_seized_raw": str(liq_collat),
                                "gas_used": gas_used,
                                "eff_gas_price_gwei": round(eff_gp / 1e9, 4),
                                "max_prio_gwei": round(prio_fee / 1e9, 4),
                                "gas_cost_hype": round((gas_used * eff_gp) / 1e18, 6),
                            })
                            time.sleep(0.08)
                        except Exception as e:
                            hl_txs.append({"tx": txh, "error": str(e)[:100]})

                    unique_hl_from = sorted(set(x["from"] for x in hl_txs if "from" in x))
                    unique_hl_to = sorted(set(x["to"] for x in hl_txs if "to" in x))
                    log_scan_results[name]["hyperlend_unique_from"] = len(unique_hl_from)
                    log_scan_results[name]["hyperlend_unique_to"] = len(unique_hl_to)
                    log_scan_results[name]["hyperlend_sample_txs"] = hl_txs
                    print(f"HyperEVM {name}: scanned {span_blocks} blks (~{span_blocks/3600:.1f}h): HL liqs={len(all_hl_logs)} (uniq from={len(unique_hl_from)}, uniq to={len(unique_hl_to)}), Morpho liqs={len(all_m_logs)}")
                    if len(all_hl_logs) > 0 or span_blocks >= 50000:
                        break
            out["hyperevm"]["liq_log_scan"] = log_scan_results

    # 3. Monad RPC & Morpho + Euler v2 verification
    print("[3] Checking Monad RPCs & Euler v2 / Morpho...")
    monad_rpcs = [
        ("monad_official", "https://rpc.monad.xyz"),
        ("monad_drpc", "https://monad.drpc.org"),
        ("monad_publicnode", "https://monad-rpc.publicnode.com"),
        ("monad_rpc1", "https://rpc1.monad.xyz"),
        ("monad_rpc3", "https://rpc3.monad.xyz"),
    ]
    monad_status = {}
    m_work = None
    for name, url in monad_rpcs:
        try:
            bn_hex, ms = rpc(url, "eth_blockNumber", [], timeout=10)
            cid_hex, _ = rpc(url, "eth_chainId", [], timeout=10)
            monad_status[name] = {"ok": True, "block": int(bn_hex, 16), "chainId": int(cid_hex, 16), "ms": round(ms, 1)}
            if m_work is None:
                m_work = (name, url, int(bn_hex, 16))
        except Exception as e:
            monad_status[name] = {"ok": False, "error": str(e)[:120]}
    out["monad"]["rpcs"] = monad_status
    print("Monad RPCs:", monad_status)

    # Also query Morpho REST API /v0/chains or GraphQL for Monad Morpho Blue contract address
    try:
        m_chains, _ = http_json("https://api.morpho.org/v0/chains", timeout=12)
        out["monad"]["morpho_v0_chains_sample"] = [c for c in m_chains if c.get("id") in (143, 999, 1, 8453)] if isinstance(m_chains, list) else str(m_chains)[:300]
    except Exception as e:
        out["monad"]["morpho_v0_chains_error"] = str(e)[:120]

    # Query Morpho GraphQL for Monad Morpho address + Euler Monad Liqudate logs
    if m_work:
        mname, murl, mbn = m_work
        evc = "0x7a9324E8f270413fa2E458f5831226d99C7477CD"
        efac = "0xba4Dd672062dE8FeeDb665DD4410658864483f1E"
        try:
            c_evc, _ = rpc(murl, "eth_getCode", [evc, "latest"])
            c_fac, _ = rpc(murl, "eth_getCode", [efac, "latest"])
            out["monad"]["euler_v2"] = {
                "EVC": evc,
                "EVC_bytecode_len": (len(c_evc) - 2) // 2,
                "eVaultFactory": efac,
                "eVaultFactory_bytecode_len": (len(c_fac) - 2) // 2,
                "selectors": {
                    "liquidate": sel("liquidate(address,address,uint256,uint256)"),
                    "checkLiquidation": sel("checkLiquidation(address,address,address)"),
                    "EVC_batch": sel("batch((address,address,uint256,bytes)[])"),
                    "Liquidate_topic0": topic("Liquidate(address,address,address,uint256,uint256)"),
                }
            }
            # Try scanning Euler Liquidate logs across Monad vaults (no address filter, just topic0!)
            euler_liq_topic = topic("Liquidate(address,address,address,uint256,uint256)")
            euler_logs = []
            chunk_ok = None
            for chunk in [10000, 2000, 1000, 500]:
                try:
                    lgs, ms = rpc(murl, "eth_getLogs", [{
                        "fromBlock": hex(mbn - chunk),
                        "toBlock": hex(mbn),
                        "topics": [euler_liq_topic],
                    }], timeout=12)
                    chunk_ok = chunk
                    euler_logs.extend(lgs)
                    break
                except Exception as e:
                    out["monad"][f"euler_log_chunk_{chunk}_err"] = str(e)[:100]
            if chunk_ok:
                cur_to = mbn - chunk_ok - 1
                for i in range(10):
                    cur_from = max(0, cur_to - chunk_ok + 1)
                    try:
                        lgs, _ = rpc(murl, "eth_getLogs", [{
                            "fromBlock": hex(cur_from),
                            "toBlock": hex(cur_to),
                            "topics": [euler_liq_topic],
                        }], timeout=12)
                        euler_logs.extend(lgs)
                        cur_to = cur_from - 1
                        time.sleep(0.1)
                    except Exception:
                        break
                out["monad"]["euler_liq_scan"] = {
                    "chunk_size": chunk_ok,
                    "span_blocks": mbn - cur_to,
                    "approx_hours": round((mbn - cur_to) * 0.31 / 3600.0, 2),
                    "total_logs": len(euler_logs),
                    "sample": euler_logs[:5],
                }
                print(f"Monad Euler scan: {mbn - cur_to} blks (~{(mbn-cur_to)*0.31/3600:.1f}h): {len(euler_logs)} Liquidate logs")
        except Exception as e:
            out["monad"]["euler_error"] = str(e)[:150]

    with open("research/defi/raw/wave2/verify_01_hyperevm_monad_liqs.json", "w") as f:
        json.dump(out, f, indent=2)
    print("Saved research/defi/raw/wave2/verify_01_hyperevm_monad_liqs.json")

if __name__ == "__main__":
    main()
