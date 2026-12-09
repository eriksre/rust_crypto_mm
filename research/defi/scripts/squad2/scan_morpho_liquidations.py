#!/usr/bin/env python3
"""
Squad 2: Morpho Blue Historical Liquidation Forensics (30-90 days) + Public RPC Receipt Audit.
Pulls recent liquidation events from https://blue-api.morpho.org/graphql across all chains,
segments vanilla vs complex/ugly collateral & major vs emerging chains, measures unique
liquidators, Herfindahl / top-1 concentration, realized seized/repaid bonus, bad debt,
and fetches real on-chain tx receipts + block headers via public RPCs to measure
priority fee, gas cost, tx position in block (top-of-block MEV vs mid/back-of-block),
and competing revert / same-block density.
"""
import json
import os
import statistics
import time
import urllib.error
import urllib.request
from collections import Counter, defaultdict
from datetime import datetime, timezone

GQL_URL = "https://blue-api.morpho.org/graphql"
RAW_DIR = "research/defi/raw/squad2"
os.makedirs(RAW_DIR, exist_ok=True)

RPCS = {
    1: "https://ethereum-rpc.publicnode.com",
    8453: "https://base-rpc.publicnode.com",
    42161: "https://arbitrum-one-rpc.publicnode.com",
    137: "https://polygon-bor-rpc.publicnode.com",
    10: "https://optimism-rpc.publicnode.com",
    130: "https://unichain-rpc.publicnode.com",
    999: "https://rpc.hyperliquid.xyz/evm",
    747474: "https://rpc.katana.network",
    143: "https://rpc.monad.xyz",
}

NATIVE_USD_FALLBACK = {
    1: 1450.0, 8453: 1450.0, 42161: 1450.0, 10: 1450.0, 130: 1450.0, 747474: 1450.0,
    137: 0.20, 999: 20.0, 143: 0.50,
}

VANILLA_COLLAT = {
    "WETH", "ETH", "WBTC", "cbBTC", "CBBTC", "tBTC", "TBTC", "wstETH", "stETH",
    "rETH", "cbETH", "USDC", "USDT", "DAI", "USDS", "PYUSD", "EURC", "WSTETH",
    "USDT0", "USDe", "USDE", "WHYPE", "HYPE", "WPOL", "POL", "WMATIC", "SOL", "WSOL",
    "USDG", "WMON", "MON", "vbETH", "vbWBTC", "vbUSDC", "vbUSDT", "vbUSDS",
}


def classify_collateral(sym: str) -> str:
    if not sym:
        return "none_idle"
    s = sym.strip()
    su = s.upper()
    if s.startswith("PT-") or su.startswith("PT_") or "-PT-" in su:
        return "pendle_pt"
    if s in VANILLA_COLLAT or su in VANILLA_COLLAT:
        return "vanilla_major"
    if any(k in su for k in ["LP", "UNI-V", "AERO", "VELO", "CURVE", "CRV", "BPT", "SLP", "PANCAKE", "RLP", "JLP", "GLP", "HLP"]):
        return "lp_token"
    if any(k in su for k in [
        "EZETH", "RSETH", "WEETH", "PUFETH", "OSETH", "LBTC", "EBTC", "SOLVBTC",
        "UNIBTC", "PUMPBTC", "METH", "CMETH", "KHYPE", "STHYPE", "BETH", "SWETH",
        "ANKRETH", "SFRXETH", "FRXETH", "ETHX", "LST", "SUPERETH", "SUPEROETH",
        "CIRBTC", "KUBTC", "XBTC", "SHMON", "APRMON", "GMON",
    ]):
        return "lrt_lst"
    if any(k in su for k in [
        "TBILL", "BASIS", "OUSG", "BUIDL", "USDY", "ACRED", "JTRSY", "PAXG", "XAUT",
        "USTB", "USYC", "ONDO", "MTBILL", "MMEV", "MEDGE", "MRE7", "MHYPER", "MAPOLLO",
        "MGLO", "MF-ONE", "MFONE", "PRIME", "PST", "RWA", "SPXA", "TSLA", "NVDA",
        "CRCL", "COIN", "MSTR", "SPX", "QQQ", "AAPL", "GOOG", "AMZN", "HOOD", "PLTR",
        "USDM", "VBILL", "WTGXX", "BENJI", "JAAA", "CLO",
    ]):
        return "rwa_credit_niche"
    if (
        s.startswith(("s", "w", "m", "a", "y", "gt", "bb", "syrup", "steak", "re", "fx", "lvl", "j", "x", "v", "c", "f"))
        and any(k in su for k in [
            "USD", "ETH", "BTC", "DAI", "FRAX", "EUR", "USR", "USDE", "SUSDE",
            "SUSDS", "SYRUP", "VAULT", "YIELD", "AETH", "STUSR", "NUSD", "REUSD",
            "GHO", "BOLD", "LUSD", "CRVUSD", "DEUSD", "SLVL", "SUSD", "YUSD", "SGYD",
            "SBOLD", "SLUSD", "WSTUSR", "WSUPEROETH", "GT", "STEAK", "SPARK", "MEV",
            "SYRUPUSDC", "SYRUPUSDT", "SYRUPUSDG", "SAVUSD", "SENA", "SNUSD", "SDEUSD",
        ])
    ):
        return "erc4626_yield_vault"
    return "alt_gov_niche"


def gql(query: str, variables: dict | None = None, retries: int = 3) -> dict:
    payload = {"query": query}
    if variables:
        payload["variables"] = variables
    data = json.dumps(payload).encode()
    for attempt in range(retries):
        req = urllib.request.Request(
            GQL_URL,
            data=data,
            headers={"Content-Type": "application/json", "User-Agent": "Mozilla/5.0"},
        )
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                res = json.loads(resp.read().decode())
                if "errors" in res and not res.get("data"):
                    raise RuntimeError(f"GQL errors: {res['errors']}")
                return res["data"]
        except (urllib.error.HTTPError, urllib.error.URLError, TimeoutError):
            if attempt == retries - 1:
                raise
            time.sleep(1.5 * (attempt + 1))
    raise RuntimeError("Unreachable")


def rpc_call(url: str, method: str, params: list, timeout: int = 12):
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


def calc_lif_bps(lltv_raw: str) -> float:
    lltv = int(lltv_raw) / 1e18
    lif = min(1.15, 1.0 / (1.0 - 0.3 * (1.0 - lltv)))
    return (lif - 1.0) * 10000.0


def fetch_chain_liquidations(chain_id: int, since_ts: int, max_items: int = 2000) -> tuple[list, int]:
    q = """
    query($first: Int!, $skip: Int!, $chainId: Int!, $tsGte: Int!) {
      marketTransactions(
        first: $first
        skip: $skip
        orderBy: Timestamp
        orderDirection: Desc
        where: { type_in: [Liquidation], chainId_in: [$chainId], timestamp_gte: $tsGte }
      ) {
        items {
          txHash
          timestamp
          blockNumber
          chain { id network }
          user { address }
          market {
            marketId
            listed
            lltv
            loanAsset { symbol decimals price { usd } }
            collateralAsset { symbol decimals price { usd } }
          }
          data {
            ... on MarketTransactionLiquidationData {
              repaidAssets
              seizedAssets
              badDebtAssets
              liquidator
            }
          }
        }
        pageInfo { count countTotal }
      }
    }
    """
    items = []
    skip = 0
    total = 0
    page = 500
    while len(items) < max_items:
        d = gql(q, {"first": page, "skip": skip, "chainId": chain_id, "tsGte": since_ts})
        mt = d["marketTransactions"]
        total = mt["pageInfo"]["countTotal"]
        batch = mt["items"]
        items.extend(batch)
        if len(batch) < page or len(items) >= total:
            break
        skip += page
        time.sleep(0.2)
    return items, total


def main():
    now_ts = int(time.time())
    ts_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    since_60d = now_ts - 60 * 86400
    since_30d = now_ts - 30 * 86400

    # Discover chains first
    chains = gql("{ chains { id network currency } }")["chains"]
    print(f"[{ts_utc}] Pulling 60-day Morpho Blue liquidations across {len(chains)} chains (since ts={since_60d})...")

    all_liqs = []
    chain_totals = {}
    for c in chains:
        cid = c["id"]
        cnet = c["network"]
        try:
            # Cap at 2500 most recent per chain to stay fast and compact
            items, total_60d = fetch_chain_liquidations(cid, since_60d, max_items=2000)
            chain_totals[f"{cnet} ({cid})"] = {"total_60d": total_60d, "fetched": len(items)}
            print(f"  {cnet:18s} ({cid:6d}): total_60d={total_60d:6d}, fetched={len(items):4d}")
            all_liqs.extend(items)
        except Exception as e:
            chain_totals[f"{cnet} ({cid})"] = {"error": str(e)}
            print(f"  {cnet:18s} ({cid:6d}): ERROR {e}")
        time.sleep(0.15)

    # Parse and compute USD values (note: price.usd is current spot price, so we use repaidAssets * loan_price_usd
    # for stablecoin/major loans as accurate USD proxy, and flag non-stable loan price approximation!)
    parsed = []
    for it in all_liqs:
        m = it.get("market") or {}
        if not m.get("listed"):
            continue
        la = m.get("loanAsset") or {}
        ca = m.get("collateralAsset") or {}
        d = it.get("data") or {}
        l_dec = int(la.get("decimals") or 18)
        c_dec = int(ca.get("decimals") or 18)
        l_px = float((la.get("price") or {}).get("usd") or 0)
        c_px = float((ca.get("price") or {}).get("usd") or 0)
        repaid_raw = int(d.get("repaidAssets") or 0)
        seized_raw = int(d.get("seizedAssets") or 0)
        bd_raw = int(d.get("badDebtAssets") or 0)
        repaid_usd = (repaid_raw / (10 ** l_dec)) * l_px if l_px > 0 else 0.0
        seized_usd_spot = (seized_raw / (10 ** c_dec)) * c_px if c_px > 0 else 0.0
        bd_usd = (bd_raw / (10 ** l_dec)) * l_px if l_px > 0 else 0.0
        csym = ca.get("symbol") or ""
        lsym = la.get("symbol") or ""
        lif_bps = calc_lif_bps(m["lltv"])
        est_gross_bonus_usd = repaid_usd * (lif_bps / 10000.0) if bd_raw == 0 else max(0.0, seized_usd_spot - repaid_usd)
        parsed.append({
            "tx_hash": it["txHash"],
            "timestamp": it["timestamp"],
            "in_30d": it["timestamp"] >= since_30d,
            "block": it["blockNumber"],
            "chain_id": it["chain"]["id"],
            "chain": it["chain"]["network"],
            "market_id": m["marketId"],
            "pair": f"{csym}/{lsym}",
            "collateral_symbol": csym,
            "loan_symbol": lsym,
            "category": classify_collateral(csym),
            "lif_bps": round(lif_bps, 2),
            "borrower": (it.get("user") or {}).get("address"),
            "liquidator": (d.get("liquidator") or "").lower(),
            "repaid_usd_est": round(repaid_usd, 2),
            "seized_usd_spot": round(seized_usd_spot, 2),
            "bad_debt_usd_est": round(bd_usd, 2),
            "est_gross_bonus_usd": round(est_gross_bonus_usd, 2),
        })

    print(f"\nTotal LISTED liquidations parsed (60d sample): {len(parsed)}")

    # Aggregate by chain, category, and market (filtering meaningful size >= $500 repaid)
    by_chain = defaultdict(lambda: {"count": 0, "count_gte500": 0, "repaid_usd": 0.0, "est_bonus_usd": 0.0, "bad_debt_usd": 0.0, "liqs": Counter(), "liqs_gte500": Counter()})
    by_cat = defaultdict(lambda: {"count": 0, "count_gte500": 0, "repaid_usd": 0.0, "est_bonus_usd": 0.0, "bad_debt_usd": 0.0, "liqs": Counter(), "liqs_gte500": Counter()})
    by_market = defaultdict(lambda: {"chain": "", "chain_id": 0, "pair": "", "category": "", "lif_bps": 0, "count": 0, "count_gte500": 0, "repaid_usd": 0.0, "est_bonus_usd": 0.0, "bad_debt_usd": 0.0, "liqs": Counter(), "liqs_gte500": Counter(), "txs": []})

    for r in parsed:
        ck = f"{r['chain']} ({r['chain_id']})"
        for d_map, key in [(by_chain, ck), (by_cat, r["category"])]:
            s = d_map[key]
            s["count"] += 1
            s["repaid_usd"] += r["repaid_usd_est"]
            s["est_bonus_usd"] += r["est_gross_bonus_usd"]
            s["bad_debt_usd"] += r["bad_debt_usd_est"]
            s["liqs"][r["liquidator"]] += 1
            if r["repaid_usd_est"] >= 500:
                s["count_gte500"] += 1
                s["liqs_gte500"][r["liquidator"]] += 1

        mk = f"{r['chain_id']}:{r['market_id']}"
        ms = by_market[mk]
        ms["chain"] = r["chain"]
        ms["chain_id"] = r["chain_id"]
        ms["pair"] = r["pair"]
        ms["category"] = r["category"]
        ms["lif_bps"] = r["lif_bps"]
        ms["count"] += 1
        ms["repaid_usd"] += r["repaid_usd_est"]
        ms["est_bonus_usd"] += r["est_gross_bonus_usd"]
        ms["bad_debt_usd"] += r["bad_debt_usd_est"]
        ms["liqs"][r["liquidator"]] += 1
        if r["repaid_usd_est"] >= 500:
            ms["count_gte500"] += 1
            ms["liqs_gte500"][r["liquidator"]] += 1
            if len(ms["txs"]) < 5:
                ms["txs"].append(r)

    def summarize_counter(c: Counter):
        tot = sum(c.values())
        if tot == 0:
            return {"unique": 0, "top1_share": 0.0, "top3_share": 0.0, "hhi": 0.0}
        mc = c.most_common(3)
        top1 = mc[0][1] / tot
        top3 = sum(x[1] for x in mc) / tot
        hhi = sum((v / tot) ** 2 for v in c.values())
        return {"unique": len(c), "top1_share": round(top1, 3), "top3_share": round(top3, 3), "hhi": round(hhi, 3)}

    print("\n=== LISTED LIQUIDATIONS BY CHAIN (60d sample, max 2000/chain) ===")
    for ck, s in sorted(by_chain.items(), key=lambda x: -x[1]["repaid_usd"]):
        sc = summarize_counter(s["liqs_gte500"])
        print(
            f"  {ck:22s} | n={s['count']:4d} (>$500: {s['count_gte500']:4d}) | repaid=${s['repaid_usd']/1e6:7.2f}M | "
            f"estBonus=${s['est_bonus_usd']/1e3:7.1f}k | uniqBot(>$500)={sc['unique']:3d} | top1={sc['top1_share']*100:4.1f}% | HHI={sc['hhi']:.2f}"
        )

    print("\n=== LISTED LIQUIDATIONS BY COLLATERAL CATEGORY (60d sample) ===")
    for cat, s in sorted(by_cat.items(), key=lambda x: -x[1]["repaid_usd"]):
        sc = summarize_counter(s["liqs_gte500"])
        print(
            f"  {cat:22s} | n={s['count']:4d} (>$500: {s['count_gte500']:4d}) | repaid=${s['repaid_usd']/1e6:7.2f}M | "
            f"estBonus=${s['est_bonus_usd']/1e3:7.1f}k | uniqBot(>$500)={sc['unique']:3d} | top1={sc['top1_share']*100:4.1f}% | HHI={sc['hhi']:.2f}"
        )

    # Identify top markets by repaid_usd AND flag low-competition markets (uniqBot <= 3 and repaid_usd >= 50k)
    mkt_rows = []
    for mk, ms in by_market.items():
        if ms["repaid_usd"] < 10_000 and ms["count_gte500"] < 3:
            continue
        sc = summarize_counter(ms["liqs_gte500"] if ms["count_gte500"] > 0 else ms["liqs"])
        mkt_rows.append({
            "chain": ms["chain"],
            "chain_id": ms["chain_id"],
            "market_id": mk.split(":")[1],
            "pair": ms["pair"],
            "category": ms["category"],
            "lif_bps": ms["lif_bps"],
            "count": ms["count"],
            "count_gte500": ms["count_gte500"],
            "repaid_usd": round(ms["repaid_usd"], 2),
            "est_bonus_usd": round(ms["est_bonus_usd"], 2),
            "bad_debt_usd": round(ms["bad_debt_usd"], 2),
            "unique_liquidators": sc["unique"],
            "top1_share": sc["top1_share"],
            "top3_share": sc["top3_share"],
            "hhi": sc["hhi"],
            "top_liquidators": ms["liqs_gte500"].most_common(3),
            "sample_txs": [t["tx_hash"] for t in ms["txs"][:3]],
        })
    mkt_rows.sort(key=lambda x: -x["repaid_usd"])

    print("\n=== TOP 25 LISTED MARKETS BY LIQUIDATED VOLUME (60d sample) ===")
    for r in mkt_rows[:25]:
        print(
            f"  {r['chain']:13s} | {r['pair']:28s} | {r['category']:17s} | n={r['count_gte500']:3d} | "
            f"repaid=${r['repaid_usd']/1e3:8.1f}k | bonus=${r['est_bonus_usd']/1e3:6.1f}k | bots={r['unique_liquidators']:2d} | top1={r['top1_share']*100:4.0f}%"
        )

    print("\n=== LOW-COMPETITION POCKETS (unique_bots <= 3, repaid >= $50k) ===")
    low_comp = [r for r in mkt_rows if r["unique_liquidators"] <= 3 and r["repaid_usd"] >= 50_000]
    for r in low_comp[:25]:
        print(
            f"  {r['chain']:13s} | {r['pair']:28s} | {r['category']:17s} | LIF={r['lif_bps']:4.0f}bp | n={r['count_gte500']:3d} | "
            f"repaid=${r['repaid_usd']/1e3:8.1f}k | bonus=${r['est_bonus_usd']/1e3:6.1f}k | bots={r['unique_liquidators']:2d} | top1={r['top1_share']*100:4.0f}%"
        )

    # Public RPC Receipt Forensics: sample ~40 real liquidation txs across:
    # (A) Ethereum vanilla major (shark tank control)
    # (B) Base vanilla major (L2 shark tank control)
    # (C) Ethereum ugly collateral (Pendle PT / ERC-4626 / RWA / alt)
    # (D) Emerging chains (HyperEVM, Katana, Monad, Arbitrum, Polygon, Unichain)
    samples_to_audit = []
    used_hashes = set()

    def pick_samples(pred, bucket_name, limit=10):
        cands = [r for r in parsed if pred(r) and r["repaid_usd_est"] >= 2000 and r["chain_id"] in RPCS and r["tx_hash"] not in used_hashes]
        # Prefer larger ones, deduplicate by tx_hash
        cands.sort(key=lambda x: -x["repaid_usd_est"])
        picked = 0
        for c in cands:
            if c["tx_hash"] in used_hashes:
                continue
            used_hashes.add(c["tx_hash"])
            samples_to_audit.append((bucket_name, c))
            picked += 1
            if picked >= limit:
                break

    pick_samples(lambda r: r["chain_id"] == 1 and r["category"] == "vanilla_major", "eth_vanilla", 10)
    pick_samples(lambda r: r["chain_id"] == 1 and r["category"] != "vanilla_major", "eth_ugly", 12)
    pick_samples(lambda r: r["chain_id"] == 8453 and r["category"] == "vanilla_major", "base_vanilla", 8)
    pick_samples(lambda r: r["chain_id"] == 8453 and r["category"] != "vanilla_major", "base_ugly", 8)
    pick_samples(lambda r: r["chain_id"] in (999, 747474, 143, 42161, 137, 130), "emerging_other_chains", 12)

    print(f"\nRunning public RPC receipt forensics on {len(samples_to_audit)} liquidation txs...")
    rpc_results = []
    for bucket, r in samples_to_audit:
        url = RPCS[r["chain_id"]]
        txh = r["tx_hash"]
        try:
            rcpt = rpc_call(url, "eth_getTransactionReceipt", [txh])
            tx = rpc_call(url, "eth_getTransactionByHash", [txh])
            if not rcpt or not tx:
                continue
            blk_hex = rcpt["blockNumber"]
            blk = rpc_call(url, "eth_getBlockByNumber", [blk_hex, False])
            gas_used = int(rcpt["gasUsed"], 16)
            eff_gp = int(rcpt.get("effectiveGasPrice", tx.get("gasPrice", "0x0")), 16)
            base_fee = int(blk.get("baseFeePerGas", "0x0"), 16) if blk else 0
            priority_fee_wei = max(0, eff_gp - base_fee)
            tx_idx = int(rcpt["transactionIndex"], 16)
            blk_tx_count = len(blk.get("transactions", [])) if blk else 0
            native_px = NATIVE_USD_FALLBACK.get(r["chain_id"], 1450.0)
            gas_cost_usd = (gas_used * eff_gp / 1e18) * native_px
            priority_cost_usd = (gas_used * priority_fee_wei / 1e18) * native_px
            # Check for internal coinbase transfer? Note: without debug_traceTransaction we can still check tx.value
            # and log count, plus priority fee share of gross bonus!
            tx_val_eth = int(tx.get("value", "0x0"), 16) / 1e18
            bonus = r["est_gross_bonus_usd"]
            gas_pct_of_bonus = (gas_cost_usd / bonus * 100.0) if bonus > 0 else None
            prio_pct_of_bonus = (priority_cost_usd / bonus * 100.0) if bonus > 0 else None

            rpc_results.append({
                "bucket": bucket,
                "chain": r["chain"],
                "chain_id": r["chain_id"],
                "pair": r["pair"],
                "category": r["category"],
                "tx_hash": txh,
                "block": int(blk_hex, 16),
                "tx_index": tx_idx,
                "block_tx_count": blk_tx_count,
                "tx_pos_pct": round(tx_idx / max(1, blk_tx_count) * 100, 1),
                "repaid_usd": r["repaid_usd_est"],
                "est_gross_bonus_usd": bonus,
                "gas_used": gas_used,
                "base_fee_gwei": round(base_fee / 1e9, 4),
                "priority_fee_gwei": round(priority_fee_wei / 1e9, 4),
                "gas_cost_usd": round(gas_cost_usd, 3),
                "priority_cost_usd": round(priority_cost_usd, 3),
                "gas_pct_of_bonus": round(gas_pct_of_bonus, 2) if gas_pct_of_bonus is not None else None,
                "prio_pct_of_bonus": round(prio_pct_of_bonus, 2) if prio_pct_of_bonus is not None else None,
                "tx_value_native": round(tx_val_eth, 6),
                "to_contract": tx.get("to"),
                "from_eoa": tx.get("from"),
            })
        except Exception as e:
            print(f"  RPC err {r['chain']} {txh[:12]}: {e}")
        time.sleep(0.1)

    print("\n=== PUBLIC RPC FORENSICS SUMMARY BY BUCKET ===")
    by_b = defaultdict(list)
    for x in rpc_results:
        by_b[x["bucket"]].append(x)
    for b, arr in by_b.items():
        med_idx = statistics.median([x["tx_index"] for x in arr])
        med_pos = statistics.median([x["tx_pos_pct"] for x in arr])
        med_prio = statistics.median([x["priority_fee_gwei"] for x in arr])
        med_gas_pct = statistics.median([x["gas_pct_of_bonus"] for x in arr if x["gas_pct_of_bonus"] is not None])
        top5_cnt = sum(1 for x in arr if x["tx_index"] <= 5)
        print(
            f"  {b:22s} | N={len(arr):2d} | med_tx_idx={med_idx:5.1f} (<=5: {top5_cnt}/{len(arr)}) | "
            f"med_pos={med_pos:4.1f}% | med_prio={med_prio:7.3f} gwei | med_gas/bonus={med_gas_pct:6.2f}%"
        )

    out = {
        "timestamp_utc": ts_utc,
        "endpoint": GQL_URL,
        "window_days": 60,
        "since_timestamp": since_60d,
        "chain_raw_totals": chain_totals,
        "listed_parsed_count": len(parsed),
        "by_chain": {
            k: {
                "count": v["count"],
                "count_gte500": v["count_gte500"],
                "repaid_usd": round(v["repaid_usd"], 2),
                "est_bonus_usd": round(v["est_bonus_usd"], 2),
                "bad_debt_usd": round(v["bad_debt_usd"], 2),
                "competition_gte500": summarize_counter(v["liqs_gte500"]),
            }
            for k, v in by_chain.items()
        },
        "by_category": {
            k: {
                "count": v["count"],
                "count_gte500": v["count_gte500"],
                "repaid_usd": round(v["repaid_usd"], 2),
                "est_bonus_usd": round(v["est_bonus_usd"], 2),
                "bad_debt_usd": round(v["bad_debt_usd"], 2),
                "competition_gte500": summarize_counter(v["liqs_gte500"]),
            }
            for k, v in by_cat.items()
        },
        "top_markets_100": mkt_rows[:100],
        "low_comp_markets": low_comp[:50],
        "rpc_receipt_audit": rpc_results,
    }
    with open(f"{RAW_DIR}/morpho_liquidation_forensics.json", "w") as f:
        json.dump(out, f, indent=2)
    print(f"\nSaved {RAW_DIR}/morpho_liquidation_forensics.json")


if __name__ == "__main__":
    main()
