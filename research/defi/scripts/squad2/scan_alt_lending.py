#!/usr/bin/env python3
"""
Squad 2: Alt-Chain & Isolated Lending Scanner (Kamino Solana, HyperLend HyperEVM, Suilend & Navi Sui, DeFiLlama comparison).
Read-only queries to public protocol APIs + HyperEVM public RPC for HyperLend LiquidationCall event forensics!
"""
import json
import os
import time
import urllib.error
import urllib.request
from collections import Counter
from datetime import datetime, timezone

RAW_DIR = "research/defi/raw/squad2"
os.makedirs(RAW_DIR, exist_ok=True)


def get_json(url: str, timeout: int = 20):
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0", "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode())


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


def scan_kamino():
    print("\n=== KAMINO LEND (SOLANA) ===")
    mkts = get_json("https://api.kamino.finance/v2/kamino-market")
    print(f"  Found {len(mkts)} Kamino isolated markets; fetching reserve metrics...")
    out_mkts = []
    tot_supply = 0.0
    tot_borrow = 0.0
    for idx, m in enumerate(mkts):
        pk = m["lendingMarket"]
        name = m.get("name", pk[:8])
        try:
            reserves = get_json(f"https://api.kamino.finance/kamino-market/{pk}/reserves/metrics", timeout=15)
            sup = 0.0
            bor = 0.0
            res_list = []
            for r in reserves:
                s_usd = float(r.get("totalSupplyUsd") or 0)
                b_usd = float(r.get("totalBorrowUsd") or 0)
                sup += s_usd
                bor += b_usd
                if s_usd >= 100_000 or b_usd >= 50_000:
                    res_list.append({
                        "token": r.get("liquidityToken"),
                        "supply_usd": round(s_usd, 2),
                        "borrow_usd": round(b_usd, 2),
                        "ltv_max": r.get("maxLtv"),
                        "liq_thresh": r.get("liquidationLtv"),
                    })
            tot_supply += sup
            tot_borrow += bor
            if sup >= 500_000 or bor >= 100_000:
                out_mkts.append({
                    "name": name,
                    "lending_market": pk,
                    "is_primary": m.get("isPrimary"),
                    "is_curated": m.get("isCurated"),
                    "supply_usd": round(sup, 2),
                    "borrow_usd": round(bor, 2),
                    "reserve_count": len(reserves),
                    "top_reserves": sorted(res_list, key=lambda x: -(x["borrow_usd"] + x["supply_usd"]))[:8],
                })
        except Exception as e:
            print(f"    err {name}: {str(e)[:80]}")
        if idx % 10 == 9:
            time.sleep(0.2)

    out_mkts.sort(key=lambda x: -x["borrow_usd"])
    print(f"  Kamino total across {len(mkts)} markets: Supply=${tot_supply/1e6:.2f}M | Borrow=${tot_borrow/1e6:.2f}M")
    print(f"  Active markets (borrow>=$100k or supply>=$500k): {len(out_mkts)}; top 15:")
    for m in out_mkts[:15]:
        toks = [r["token"] for r in m["top_reserves"][:4]]
        print(f"    {m['name']:32s} | supply=${m['supply_usd']/1e6:7.2f}M | borrow=${m['borrow_usd']/1e6:7.2f}M | toks={toks}")
    return {
        "endpoint": "https://api.kamino.finance/v2/kamino-market",
        "total_markets": len(mkts),
        "total_supply_usd": round(tot_supply, 2),
        "total_borrow_usd": round(tot_borrow, 2),
        "active_markets": out_mkts,
    }


def scan_hyperlend():
    print("\n=== HYPERLEND (HYPEREVM) ===")
    d = get_json("https://api.hyperlend.finance/data/markets?chain=hyperEvm")
    reserves = d.get("reserves", [])
    rows = []
    tot_sup = 0.0
    tot_bor = 0.0
    for r in reserves:
        dec = int(r.get("decimals") or 18)
        px = int(r.get("priceInMarketReferenceCurrency") or 0) / 1e8  # Aave V3 8-dec USD oracle
        avail = int(r.get("availableLiquidity") or 0) / (10 ** dec)
        scaled_debt = int(r.get("totalScaledVariableDebt") or 0) / (10 ** dec)
        v_idx = int(r.get("variableBorrowIndex") or 10**27) / 1e27
        bor_tok = scaled_debt * v_idx
        sup_tok = avail + bor_tok
        bor_usd = bor_tok * px
        sup_usd = sup_tok * px
        tot_sup += sup_usd
        tot_bor += bor_usd
        liq_bonus_raw = int(r.get("reserveLiquidationBonus") or 0)
        liq_bonus_bps = max(0, liq_bonus_raw - 10000) if liq_bonus_raw > 0 else 0
        rows.append({
            "symbol": r.get("symbol"),
            "underlying": r.get("underlyingAsset"),
            "decimals": dec,
            "price_usd": round(px, 4),
            "ltv_bps": int(r.get("baseLTVasCollateral") or 0),
            "liq_threshold_bps": int(r.get("reserveLiquidationThreshold") or 0),
            "liq_bonus_bps": liq_bonus_bps,
            "supply_usd": round(sup_usd, 2),
            "borrow_usd": round(bor_usd, 2),
            "is_frozen": r.get("isFrozen"),
            "usage_as_collateral": r.get("usageAsCollateralEnabled"),
        })
    rows.sort(key=lambda x: -(x["borrow_usd"] + x["supply_usd"]))
    print(f"  HyperLend total across {len(rows)} reserves: Supply=${tot_sup/1e6:.2f}M | Borrow=${tot_bor/1e6:.2f}M")
    for r in rows[:15]:
        print(
            f"    {r['symbol']:14s} | sup=${r['supply_usd']/1e6:6.2f}M | bor=${r['borrow_usd']/1e6:6.2f}M | "
            f"LTV={r['ltv_bps']/100:4.1f}% | LT={r['liq_threshold_bps']/100:4.1f}% | BONUS={r['liq_bonus_bps']:4d} bps"
        )

    # Also check HyperLend Pool contract on-chain LiquidationCall logs on HyperEVM!
    # Aave V3 LiquidationCall(address indexed collateralAsset, address indexed debtAsset, address indexed user, uint256 debtToCover, uint256 liquidatedCollateralAmount, address liquidator, bool receiveAToken)
    # Topic0 = 0xe413a321e8681d831f4dbccbca790d2952b56f977908e45be37335533e005286
    TOPIC_AAVE_LIQ = "0xe413a321e8681d831f4dbccbca790d2952b56f977908e45be37335533e005286"
    rpc_url = "https://rpc.hyperliquid.xyz/evm"
    liq_forensics = {}
    try:
        head = int(rpc_one(rpc_url, "eth_blockNumber", []), 16)
        # Scan last ~25,000 blocks in chunks of 900 (HyperEVM small blocks are ~1s, so ~7 hours — or test larger span!)
        logs = []
        span = 900
        to_b = head
        chunks_ok = 0
        for _ in range(15):
            from_b = max(0, to_b - span)
            try:
                batch_logs = rpc_one(rpc_url, "eth_getLogs", [{
                    "fromBlock": hex(from_b),
                    "toBlock": hex(to_b),
                    "topics": [TOPIC_AAVE_LIQ],
                }])
                if batch_logs:
                    logs.extend(batch_logs)
                chunks_ok += 1
            except Exception as e:
                print(f"    HyperEVM getLogs err: {str(e)[:90]}")
                break
            to_b = from_b - 1
            time.sleep(0.1)

        bots = Counter()
        pools = Counter()
        sample = []
        for lg in logs:
            data = bytes.fromhex(lg["data"][2:])
            # debtToCover (0:32), liquidatedCollateralAmount (32:64), liquidator (64:96), receiveAToken (96:128)
            if len(data) >= 96:
                liq = "0x" + data[76:96].hex()
                bots[liq.lower()] += 1
                pools[lg["address"].lower()] += 1
                if len(sample) < 8:
                    sample.append({
                        "tx_hash": lg.get("transactionHash"),
                        "block": int(lg.get("blockNumber", "0x0"), 16),
                        "pool": lg["address"],
                        "liquidator": liq,
                        "collateral": "0x" + lg["topics"][1][-40:],
                        "debt": "0x" + lg["topics"][2][-40:],
                    })
        liq_forensics = {
            "rpc": rpc_url,
            "head_block": head,
            "blocks_scanned": chunks_ok * span,
            "events_found": len(logs),
            "unique_liquidators": len(bots),
            "top_liquidators": bots.most_common(5),
            "pools_seen": pools.most_common(5),
            "sample_events": sample,
        }
        print(f"  HyperEVM Aave-fork LiquidationCall logs ({chunks_ok * span} blks): {len(logs)} events, {len(bots)} unique bots, pools={pools.most_common(3)}")
    except Exception as e:
        liq_forensics = {"error": str(e)}
        print(f"  HyperEVM RPC scan err: {e}")

    return {
        "endpoint": "https://api.hyperlend.finance/data/markets?chain=hyperEvm",
        "total_supply_usd": round(tot_sup, 2),
        "total_borrow_usd": round(tot_bor, 2),
        "reserves": rows,
        "onchain_liquidation_forensics": liq_forensics,
    }


def scan_sui_lending():
    print("\n=== SUILEND & NAVI (SUI) ===")
    suilend_mkts = get_json("https://api.suilend.fi/markets")
    sl_summary = [{"name": m.get("name"), "id": m.get("id"), "type": m.get("type"), "reserve_count": len(m.get("reserveOrder") or []), "is_hidden": m.get("isHidden")} for m in suilend_mkts]
    print(f"  Suilend markets ({len(sl_summary)}): {[(m['name'], m['reserve_count']) for m in sl_summary]}")

    navi = get_json("https://open-api.naviprotocol.io/api/navi/pools")
    pools = navi.get("data", [])
    nv_rows = []
    tot_sup = 0.0
    tot_bor = 0.0
    for p in pools:
        t = p.get("token") or {}
        sym = t.get("symbol") or p.get("coinType", "").split("::")[-1]
        dec = int(t.get("decimals") or 9)
        px = float(p.get("oracle", {}).get("price") or t.get("price") or 0)
        # Navi API stores totalSupplyAmount/borrowedAmount in 9-decimal normalized scale (verify with leftSupply!)
        # Actually check if totalSupply / borrowedAmount already has decimals or 9-dec:
        sup_raw = float(p.get("totalSupplyAmount") or 0)
        bor_raw = float(p.get("borrowedAmount") or 0)
        # Navi normalized internal amounts use 9 decimals regardless of coin decimals
        sup_tok = sup_raw / 1e9
        bor_tok = bor_raw / 1e9
        sup_usd = sup_tok * px
        bor_usd = bor_tok * px
        tot_sup += sup_usd
        tot_bor += bor_usd
        liq_fac = p.get("liquidationFactor") or {}
        nv_rows.append({
            "id": p.get("id"),
            "symbol": sym,
            "is_isolated": p.get("isIsolated"),
            "price_usd": round(px, 6),
            "supply_usd": round(sup_usd, 2),
            "borrow_usd": round(bor_usd, 2),
            "ltv": round(int(p.get("ltv") or 0) / 1e27, 4),
            "liq_bonus": liq_fac.get("bonus"),
            "liq_threshold": liq_fac.get("threshold"),
            "liq_ratio": liq_fac.get("ratio"),
        })
    nv_rows.sort(key=lambda x: -(x["borrow_usd"] + x["supply_usd"]))
    print(f"  Navi total across {len(nv_rows)} pools: Supply=${tot_sup/1e6:.2f}M | Borrow=${tot_bor/1e6:.2f}M")
    for r in nv_rows[:12]:
        print(
            f"    {r['symbol']:14s} | iso={str(r['is_isolated']):5s} | sup=${r['supply_usd']/1e6:6.2f}M | "
            f"bor=${r['borrow_usd']/1e6:6.2f}M | LTV={r['ltv']*100:4.1f}% | liqBonus={r['liq_bonus']} | liqThresh={r['liq_threshold']}"
        )
    return {
        "suilend_endpoint": "https://api.suilend.fi/markets",
        "suilend_markets": sl_summary,
        "navi_endpoint": "https://open-api.naviprotocol.io/api/navi/pools",
        "navi_total_supply_usd": round(tot_sup, 2),
        "navi_total_borrow_usd": round(tot_bor, 2),
        "navi_pools": nv_rows,
    }


def main():
    ts_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    print(f"[{ts_utc}] Starting Alt-Lending Multi-Chain Scan...")
    out = {
        "timestamp_utc": ts_utc,
        "kamino": scan_kamino(),
        "hyperlend": scan_hyperlend(),
        "sui": scan_sui_lending(),
    }
    with open(f"{RAW_DIR}/alt_lending_scan.json", "w") as f:
        json.dump(out, f, indent=2)
    print(f"\nSaved {RAW_DIR}/alt_lending_scan.json")


if __name__ == "__main__":
    main()
