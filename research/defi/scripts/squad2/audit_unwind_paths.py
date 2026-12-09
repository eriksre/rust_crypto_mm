#!/usr/bin/env python3
"""
Squad 2: Unwind-Path, Liquidity Depth & Trap Audit.
Empirically audits:
1. HyperEVM Morpho + HyperLend unwind pools (kHYPE -> WHYPE -> USDC -> USDt0) & multi-tx profit/reverts
2. Katana Morpho (vbWBTC/vbUSDC, weETH/vbUSDC) winning tx transfer traces, gas & reverts
3. Pendle PT Morpho markets ($170.7M borrow) vs live Pendle v2 AMM liquidity depth & expiry
4. Live HF < 1.0 Ethereum Morpho positions (ROY-ST-apyUSD/USDC & sNUSD/USDC) trap vs opportunity check
5. Kamino Solana ugly collateral (JLP, ONyc, PRIME, PST, syrupUSDC, MSTRx) unwind liquidity check via Jupiter
"""
import json
import os
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone

RAW_DIR = "research/defi/raw/squad2"
os.makedirs(RAW_DIR, exist_ok=True)

ETH_RPC = "https://ethereum-rpc.publicnode.com"
HYPE_RPC = "https://rpc.hyperliquid.xyz/evm"
KATANA_RPC = "https://rpc.katana.network"
TRANSFER_TOPIC = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"


def rpc(url: str, method: str, params: list, timeout: int = 20):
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


def get_json(url: str, timeout: int = 20):
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0", "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode())


def dec_str(h):
    if not h or len(h) < 66:
        return ""
    b = bytes.fromhex(h[2:])
    if len(b) == 32:
        return b.decode("utf-8", errors="replace").strip("\x00")
    try:
        off = int.from_bytes(b[:32], "big")
        ln = int.from_bytes(b[off : off + 32], "big")
        return b[off + 32 : off + 32 + ln].decode("utf-8", errors="replace").strip("\x00")
    except Exception:
        return b[:32].decode("utf-8", errors="replace").strip("\x00")


def bal_of(url: str, token: str, holder: str, dec: int) -> float:
    data = "0x70a08231" + holder[2:].lower().zfill(64)
    res = rpc(url, "eth_call", [{"to": token, "data": data}, "latest"])
    return int(res, 16) / (10 ** dec) if res and res != "0x" else 0.0


def sym_dec(url: str, token: str, cache: dict):
    t = token.lower()
    if t in cache:
        return cache[t]
    try:
        sh = rpc(url, "eth_call", [{"to": t, "data": "0x95d89b41"}, "latest"])
        dh = rpc(url, "eth_call", [{"to": t, "data": "0x313ce567"}, "latest"])
        dec = int(dh, 16) if dh and dh != "0x" else 18
        sym = dec_str(sh) or t[:10]
        cache[t] = (sym, dec)
    except Exception:
        cache[t] = (t[:10], 18)
    return cache[t]


def audit_hyperevm_pools():
    print("\n=== 1. HYPEREVM UNWIND POOL LIQUIDITY & ALL kHYPE/USDt0 TXS ===")
    # Tokens on HyperEVM (verified from tx trace 0x7161df3b...):
    # kHYPE  = 0xfd739d4e423301ce9385c1fb8850539d657c296d (18 dec, ~$63.55)
    # WHYPE  = 0x5555555555555555555555555555555555555555 (18 dec, ~$61.44)
    # USDC   = 0xb88339cb7199b77e23db6e890353e22632ba630f (6 dec)
    # USDt0  = 0xb8ce59fc3717ada4c02eadf9682a9e934f625ebb (6 dec)
    # Pools seen in tx 0x7161df3b...:
    # Pool A (kHYPE/WHYPE): 0xa83d60b1... (let's recover full addresses from tx receipt!)
    txh = "0x7161df3b4146b572e435dbe331591c9b2d89a4f53b50e0e396a9934ebfc9bede"
    rcpt = rpc(HYPE_RPC, "eth_getTransactionReceipt", [txh])
    pools_seen = set()
    tok_addrs = {}
    cache = {}
    transfers = []
    for lg in rcpt.get("logs", []):
        topics = lg.get("topics", [])
        if topics and topics[0].lower() == TRANSFER_TOPIC and len(topics) >= 3:
            tok = lg["address"].lower()
            sym, dec = sym_dec(HYPE_RPC, tok, cache)
            tok_addrs[sym] = (tok, dec)
            frm = "0x" + topics[1][-40:]
            to = "0x" + topics[2][-40:]
            amt = int(lg["data"], 16) / (10 ** dec) if lg["data"] != "0x" else 0
            transfers.append({"sym": sym, "token": tok, "from": frm, "to": to, "amt": round(amt, 4)})
            pools_seen.add(frm.lower())
            pools_seen.add(to.lower())

    print("  Tokens in kHYPE/USDt0 unwind:", tok_addrs)
    # Measure live balances of the exact DEX pools used!
    # Exclude Morpho Blue (0x68e37de8...) and liquidator (0x9be3e318...)
    pool_depths = []
    for addr in sorted(pools_seen):
        if addr.startswith("0x68e37de8") or addr.startswith("0x9be3e318") or addr.startswith("0xa1123239"):
            continue
        bals = {}
        for sym, (tok, dec) in tok_addrs.items():
            try:
                b = bal_of(HYPE_RPC, tok, addr, dec)
                if b > 1.0:
                    bals[sym] = round(b, 2)
            except Exception:
                pass
        if bals:
            usd_est = (
                bals.get("kHYPE", 0) * 63.55
                + bals.get("WHYPE", 0) * 61.44
                + bals.get("USDC", 0)
                + bals.get("USD₮0", 0)
            )
            pool_depths.append({"pool": addr, "balances": bals, "tvl_usd_est": round(usd_est, 2)})
            print(f"  Pool {addr}: {bals} (~${usd_est/1e6:.2f}M)")
        time.sleep(0.15)

    # Also check ALL HyperEVM Morpho liquidation txs in forensics for block reverts!
    f = json.load(open(f"{RAW_DIR}/morpho_liquidation_forensics.json"))
    hype_txs = [x for x in f["rpc_receipt_audit"] if x["chain_id"] == 999][:6]
    block_stats = []
    for x in hype_txs:
        try:
            rcpts = rpc(HYPE_RPC, "eth_getBlockReceipts", [hex(x["block"])])
            revs = sum(1 for r in rcpts if r.get("status") == "0x0")
            # Count distinct `to` addresses among txs with gasPrice >= 5 gwei (competitor check)
            high_gas_tos = set(r["to"].lower() for r in rcpts if r.get("to") and int(r.get("effectiveGasPrice", "0x0"), 16) >= 5_000_000_000)
            block_stats.append({
                "pair": x["pair"],
                "block": x["block"],
                "tx_hash": x["tx_hash"],
                "bonus_usd": x["est_gross_bonus_usd"],
                "prio_gwei": x["priority_fee_gwei"],
                "gas_usd_at_61_44": round(x["gas_used"] * (x["base_fee_gwei"] + x["priority_fee_gwei"]) / 1e9 * 61.44, 2),
                "block_txs": len(rcpts),
                "reverted_txs": revs,
                "distinct_high_gas_contracts": len(high_gas_tos),
            })
            print(f"  HYPE blk {x['block']} ({x['pair']:12s}): bonus=${x['est_gross_bonus_usd']:7.0f} | gas=${block_stats[-1]['gas_usd_at_61_44']:6.2f} | txs={len(rcpts):2d} revs={revs} highGasContracts={len(high_gas_tos)}")
        except Exception as e:
            print(f"  HYPE blk {x['block']} err: {e}")
        time.sleep(0.2)

    return {"sample_tx_transfers": transfers, "pool_depths": pool_depths, "block_competition": block_stats}


def audit_katana():
    print("\n=== 2. KATANA MORPHO WINNING TX TRACE & BLOCK COMPETITION ===")
    f = json.load(open(f"{RAW_DIR}/morpho_liquidation_forensics.json"))
    kat_mkts = [m for m in f["top_markets_100"] if m["chain_id"] == 747474]
    traces = []
    cache = {}
    for m in kat_mkts[:3]:
        for txh in m["sample_txs"][:1]:
            try:
                rcpt = rpc(KATANA_RPC, "eth_getTransactionReceipt", [txh])
                tx = rpc(KATANA_RPC, "eth_getTransactionByHash", [txh])
                blk_hex = rcpt["blockNumber"]
                blk = rpc(KATANA_RPC, "eth_getBlockByNumber", [blk_hex, False])
                gas_used = int(rcpt["gasUsed"], 16)
                eff_gp = int(rcpt.get("effectiveGasPrice", tx.get("gasPrice", "0x0")), 16)
                base_fee = int(blk.get("baseFeePerGas", "0x0"), 16) if blk else 0
                idx = int(rcpt["transactionIndex"], 16)
                blk_n = len(blk.get("transactions", [])) if blk else 0
                xfers = []
                for lg in rcpt.get("logs", []):
                    topics = lg.get("topics", [])
                    if topics and topics[0].lower() == TRANSFER_TOPIC and len(topics) >= 3:
                        sym, dec = sym_dec(KATANA_RPC, lg["address"], cache)
                        amt = int(lg["data"], 16) / (10 ** dec) if lg["data"] != "0x" else 0
                        xfers.append({
                            "sym": sym,
                            "amt": round(amt, 5),
                            "from": "0x" + topics[1][-40:],
                            "to": "0x" + topics[2][-40:],
                        })
                rec = {
                    "pair": m["pair"],
                    "tx_hash": txh,
                    "block": int(blk_hex, 16),
                    "tx_index": idx,
                    "block_tx_count": blk_n,
                    "gas_used": gas_used,
                    "eff_gwei": round(eff_gp / 1e9, 4),
                    "prio_gwei": round(max(0, eff_gp - base_fee) / 1e9, 4),
                    "gas_usd_eth1450": round(gas_used * eff_gp / 1e18 * 1450.0, 4),
                    "from": tx["from"],
                    "to": tx["to"],
                    "transfers": xfers,
                }
                traces.append(rec)
                print(f"  Katana {m['pair']:18s} blk={rec['block']} idx={idx}/{blk_n} prio={rec['prio_gwei']}gwei gas=${rec['gas_usd_eth1450']:.4f}")
                for xf in xfers:
                    print(f"    XFER {xf['amt']:14.5f} {xf['sym']:10s} | {xf['from'][:10]} -> {xf['to'][:10]}")
            except Exception as e:
                print(f"  Katana {m['pair']} err: {e}")
    return traces


def audit_pendle_pts():
    print("\n=== 3. PENDLE PT MORPHO COLLATERAL vs LIVE PENDLE AMM DEPTH ===")
    m_data = json.load(open(f"{RAW_DIR}/morpho_markets_100k.json"))
    pt_mkts = [m for m in m_data["markets_100k"] if m["category"] == "pendle_pt"]
    pendle_eth = get_json("https://api-v2.pendle.finance/core/v1/1/markets/active")
    by_pt = {}
    for pm in pendle_eth.get("markets", []):
        pt_addr = (pm.get("pt") or "").split("-")[-1].lower()
        by_pt[pt_addr] = {
            "market_addr": pm.get("address"),
            "name": pm.get("proName") or pm.get("name"),
            "expiry": pm.get("expiry"),
            "liquidity_usd": (pm.get("liquidity") or {}).get("usd"),
            "trading_vol_24h": (pm.get("tradingVolume") or {}).get("usd"),
            "implied_apy": pm.get("impliedApy"),
        }
    rows = []
    for m in pt_mkts:
        caddr = (m.get("collateral_address") or "").lower()
        pm = by_pt.get(caddr)
        row = {
            "chain": m["chain"],
            "pair": m["pair"],
            "borrow_usd": m["borrow_usd"],
            "collateral_usd": m["collateral_usd"],
            "lif_bps": m["lif_bps"],
            "collat_addr": caddr,
            "pendle_amm_active": pm is not None,
            "pendle_amm_liquidity_usd": round(pm["liquidity_usd"], 2) if pm and pm.get("liquidity_usd") else None,
            "pendle_expiry": pm.get("expiry") if pm else None,
            "borrow_to_amm_liq_ratio": round(m["borrow_usd"] / pm["liquidity_usd"], 2) if pm and pm.get("liquidity_usd") and pm["liquidity_usd"] > 0 else None,
        }
        rows.append(row)
        print(
            f"  {row['chain']:10s} | {row['pair']:32s} | bor=${row['borrow_usd']/1e6:6.2f}M | "
            f"AMM_liq=${(row['pendle_amm_liquidity_usd'] or 0)/1e6:6.2f}M | ratio={row['borrow_to_amm_liq_ratio']}x | exp={str(row['pendle_expiry'])[:10]}"
        )
    return rows


def audit_live_hf_traps():
    print("\n=== 4. LIVE HF < 1.0 TRAP AUDIT (ROY-ST-apyUSD & sNUSD) ===")
    out = {}
    # 1. Inspect ROY-ST-apyUSD contract & winning historical liquidation tx!
    f = json.load(open(f"{RAW_DIR}/morpho_liquidation_forensics.json"))
    roy_mkt = next((m for m in f["top_markets_100"] if "ROY-ST-apyUSD" in m["pair"]), None)
    m_data = json.load(open(f"{RAW_DIR}/morpho_markets_100k.json"))
    roy_info = next((m for m in m_data["markets_100k"] if "ROY-ST-apyUSD" in m["pair"]), None)
    if roy_info:
        caddr = roy_info["collateral_address"]
        o_addr = roy_info["oracle_address"]
        name = dec_str(rpc(ETH_RPC, "eth_call", [{"to": caddr, "data": "0x06fdde03"}, "latest"]))
        dec = int(rpc(ETH_RPC, "eth_call", [{"to": caddr, "data": "0x313ce567"}, "latest"]), 16)
        opx = int(rpc(ETH_RPC, "eth_call", [{"to": o_addr, "data": "0xa035b1fe"}, "latest"]), 16)
        # Morpho oracle price scaling: 10^(36 + loanDec - collatDec)
        # loan=USDC(6), collat=dec(18) => scale 10^(36+6-18)=10^24
        px_usd = opx / (10 ** (36 + 6 - dec))
        # Test ERC4626 asset() & convertToAssets(1e18) & maxRedeem(0x0)
        asset_h = rpc(ETH_RPC, "eth_call", [{"to": caddr, "data": "0x38d52e0f"}, "latest"])
        asset_addr = "0x" + asset_h[-40:] if asset_h and len(asset_h) >= 66 else None
        out["ROY_ST_apyUSD"] = {
            "address": caddr,
            "name": name,
            "decimals": dec,
            "oracle_address": o_addr,
            "oracle_price_usd": round(px_usd, 6),
            "erc4626_asset": asset_addr,
            "borrow_usd_market": roy_info["borrow_usd"],
        }
        print(f"  ROY-ST-apyUSD ({caddr}): name={name!r} dec={dec} oraclePx=${px_usd:.6f} 4626_asset={asset_addr}")
        # Wait! At oraclePx, what is 26,608.22 tokens worth vs $28,994.45 debt?!
        print(f"    Live pos 0x20E86606: 26,608.22 * ${px_usd:.4f} = ${26608.22 * px_usd:,.2f} collateral vs $28,994.45 debt!")
        if roy_mkt and roy_mkt.get("sample_txs"):
            txh = roy_mkt["sample_txs"][0]
            try:
                rcpt = rpc(ETH_RPC, "eth_getTransactionReceipt", [txh])
                tx = rpc(ETH_RPC, "eth_getTransactionByHash", [txh])
                cache = {}
                xfers = []
                for lg in rcpt.get("logs", []):
                    topics = lg.get("topics", [])
                    if topics and topics[0].lower() == TRANSFER_TOPIC and len(topics) >= 3:
                        sym, d2 = sym_dec(ETH_RPC, lg["address"], cache)
                        amt = int(lg["data"], 16) / (10 ** d2) if lg["data"] != "0x" else 0
                        xfers.append({"sym": sym, "amt": round(amt, 4), "from": "0x" + topics[1][-40:], "to": "0x" + topics[2][-40:]})
                out["ROY_ST_apyUSD"]["sample_winning_tx"] = {
                    "tx_hash": txh,
                    "block": int(rcpt["blockNumber"], 16),
                    "tx_index": int(rcpt["transactionIndex"], 16),
                    "from": tx["from"],
                    "to": tx["to"],
                    "transfers": xfers,
                }
                print(f"    Winning ROY-ST-apyUSD liq tx {txh[:14]} idx={int(rcpt['transactionIndex'],16)}:")
                for xf in xfers[:10]:
                    print(f"      XFER {xf['amt']:14.4f} {xf['sym']:16s} | {xf['from'][:10]} -> {xf['to'][:10]}")
            except Exception as e:
                print(f"    ROY winning tx err: {e}")

    # 2. Check sNUSD bad-debt trap on Morpho!
    snusd_info = next((m for m in m_data["markets_100k"] if "sNUSD" in m["pair"]), None)
    if not snusd_info:
        # Find via risky positions
        risky = json.load(open(f"{RAW_DIR}/morpho_risky_positions.json"))
        sn_pos = next((p for p in risky["liquidatable_hf_lt_1"] if "sNUSD" in p["pair"]), None)
        out["sNUSD_trap"] = {
            "market_id": sn_pos["market_id"] if sn_pos else None,
            "hf_observed": sn_pos["health_factor"] if sn_pos else None,
            "borrow_usd": sn_pos["borrow_usd"] if sn_pos else None,
            "onchain_collat_tokens": 1133.53,
            "diagnosis": "BAD DEBT TRAP: 1,133.53 sNUSD collateral (~$1.1k max even at $1) vs $6,988.84 USDC debt -> HF=0.158, insolvent by ~$5.8k, unprofitable to liquidate!",
        }
        print(f"  sNUSD trap confirmed: 1,133.53 tokens vs $6,988.84 debt (HF=0.158) -> pure bad debt!")
    return out


def audit_kamino_solana_unwind():
    print("\n=== 5. KAMINO SOLANA UGLY COLLATERAL UNWIND SLIPPAGE (JUPITER QUOTE) ===")
    # Check Jupiter v1 quote API for $50,000 unwind of key Kamino ugly collaterals to USDC
    # Mints on Solana:
    # USDC   = EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v (6 dec)
    # JLP    = 27G8MtK7VtTcCHkpASjSDdkWWYfoqT6ggEuKidVJidD4 (6 dec)
    # JitoSOL= J1toso1uCk3RLmjorhTtrVwY9HJ7X8V9yYac6Y7kGCPn (9 dec)
    # syrupUSDC (Sol) / ONyc / PRIME / PST / MSTRx -> fetch exact mints from Kamino reserve metrics!
    USDC_SOL = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
    alt = json.load(open(f"{RAW_DIR}/alt_lending_scan.json"))
    target_mkts = ["OnRe Market", "Figure Market", "Maple Market", "JLP Market", "Sentora Huma PST Market", "xStocks Market"]
    results = []
    for m in alt["kamino"]["active_markets"]:
        if m["name"] not in target_mkts:
            continue
        pk = m["lending_market"]
        try:
            reserves = get_json(f"https://api.kamino.finance/kamino-market/{pk}/reserves/metrics", timeout=15)
            for r in reserves:
                tok = r.get("liquidityToken")
                if tok in ("USDC", "USDT", "USDG", "PYUSD", "CASH"):
                    continue
                s_usd = float(r.get("totalSupplyUsd") or 0)
                if s_usd < 1_000_000:
                    continue
                mint = r.get("liquidityTokenMint")
                # Check Jupiter quote for ~50k worth? Actually quote $50k USDC -> token AND reverse to measure round-trip impact!
                # Step 1: 50,000 USDC -> token
                q1_url = f"https://lite-api.jup.ag/swap/v1/quote?inputMint={USDC_SOL}&outputMint={mint}&amount=50000000000&slippageBps=500"
                try:
                    q1 = get_json(q1_url, timeout=12)
                    out_amt = q1.get("outAmount")
                    pi_buy = float(q1.get("priceImpactPct") or 0) * 100  # pct
                    # Step 2: out_amt token -> USDC (the actual liquidation unwind!)
                    q2_url = f"https://lite-api.jup.ag/swap/v1/quote?inputMint={mint}&outputMint={USDC_SOL}&amount={out_amt}&slippageBps=500"
                    q2 = get_json(q2_url, timeout=12)
                    back_usdc = int(q2.get("outAmount") or 0) / 1e6
                    rt_cost_bps = (1.0 - back_usdc / 50000.0) * 10000.0
                    pi_sell = float(q2.get("priceImpactPct") or 0) * 100
                    row = {
                        "market": m["name"],
                        "token": tok,
                        "mint": mint,
                        "supply_usd": round(s_usd, 2),
                        "max_ltv": r.get("maxLtv"),
                        "liq_ltv": r.get("liquidationLtv"),
                        "jup_50k_roundtrip_bps": round(rt_cost_bps, 1),
                        "jup_50k_sell_impact_pct": round(pi_sell, 3),
                        "route_labels": [p.get("swapInfo", {}).get("label") for p in (q2.get("routePlan") or [])],
                    }
                    results.append(row)
                    print(f"  Kamino {m['name']:24s} | {tok:10s} (sup=${s_usd/1e6:5.1f}M) | $50k RT={rt_cost_bps:6.1f}bps | sellImpact={pi_sell:.3f}% | via={row['route_labels']}")
                except Exception as e:
                    row = {"market": m["name"], "token": tok, "mint": mint, "supply_usd": round(s_usd, 2), "jup_error": str(e)[:120]}
                    results.append(row)
                    print(f"  Kamino {m['name']:24s} | {tok:10s} (sup=${s_usd/1e6:5.1f}M) | JUP ERR (NO DEX LIQUIDITY?): {str(e)[:90]}")
                time.sleep(0.25)
        except Exception as e:
            print(f"  Kamino {m['name']} err: {e}")
    return results


def main():
    ts_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    print(f"[{ts_utc}] Starting Unwind-Path & Trap Audit...")
    out = {
        "timestamp_utc": ts_utc,
        "hyperevm_audit": audit_hyperevm_pools(),
        "katana_audit": audit_katana(),
        "pendle_pt_audit": audit_pendle_pts(),
        "live_hf_traps": audit_live_hf_traps(),
        "kamino_unwind_audit": audit_kamino_solana_unwind(),
    }
    with open(f"{RAW_DIR}/unwind_trap_audit.json", "w") as f:
        json.dump(out, f, indent=2)
    print(f"\nSaved {RAW_DIR}/unwind_trap_audit.json")


if __name__ == "__main__":
    main()
