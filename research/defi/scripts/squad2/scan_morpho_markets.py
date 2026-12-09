#!/usr/bin/env python3
"""
Squad 2: Morpho Blue Multi-Chain Market & Near-Liquidation Position Scanner.
Read-only queries to https://blue-api.morpho.org/graphql.
Filters `listed: true` for real curated/whitelisted markets while also recording
the unlisted permissionless spam/bad-debt count as a trap audit metric.
Saves compact raw JSON outputs to research/defi/raw/squad2/.
"""
import json
import os
import time
import urllib.error
import urllib.request
from collections import defaultdict
from datetime import datetime, timezone

GQL_URL = "https://blue-api.morpho.org/graphql"
RAW_DIR = "research/defi/raw/squad2"
os.makedirs(RAW_DIR, exist_ok=True)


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
        except (urllib.error.HTTPError, urllib.error.URLError, TimeoutError) as e:
            if attempt == retries - 1:
                raise
            time.sleep(1.5 * (attempt + 1))
    raise RuntimeError("Unreachable")


def calc_morpho_lif(lltv_raw: str) -> tuple[float, float]:
    """Morpho Blue LIF = min(1.15, 1 / (1 - 0.3 * (1 - LLTV))). Returns (lltv_float, lif_bps)."""
    lltv = int(lltv_raw) / 1e18
    lif = min(1.15, 1.0 / (1.0 - 0.3 * (1.0 - lltv)))
    return lltv, (lif - 1.0) * 10000.0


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
        "CIRBTC", "KUBTC", "XBTC", "WSTETH", "WETH+", "SHMON", "APRMON", "GMON",
    ]):
        return "lrt_lst"
    if any(k in su for k in [
        "TBILL", "BASIS", "OUSG", "BUIDL", "USDY", "ACRED", "JTRSY", "PAXG", "XAUT",
        "USTB", "USYC", "ONDO", "MTBILL", "MMEV", "MEDGE", "MRE7", "MHYPER", "MAPOLLO",
        "MGLO", "MF-ONE", "MFONE", "PRIME", "PST", "RWA", "SPXA", "TSLA", "NVDA",
        "CRCL", "COIN", "MSTR", "SPX", "QQQ", "AAPL", "GOOG", "AMZN", "HOOD", "PLTR",
        "USDM", "BUIDL", "VBILL", "WTGXX", "BENJI", "JAAA", "CLO",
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


def main():
    ts_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    print(f"[{ts_utc}] Starting Morpho Blue multi-chain LISTED market scan...")

    chains_data = gql("{ chains { id network currency } }")
    chains = chains_data["chains"]

    # Count unlisted markets >= $100k as a trap diagnostic
    unlisted_check = gql("""
    {
      markets(first: 1, where: { listed: false, borrowAssetsUsd_gte: 100000 }) {
        pageInfo { countTotal }
      }
    }
    """)
    unlisted_100k_count = unlisted_check["markets"]["pageInfo"]["countTotal"]
    print(f"Trap metric: {unlisted_100k_count} UNLISTED markets report borrowAssetsUsd >= $100k (permissionless spam/exploded-IRM traps)")

    # Fetch ALL listed markets (773 total)
    all_listed = []
    skip = 0
    page_size = 500
    q_markets = """
    query($first: Int!, $skip: Int!) {
      markets(
        first: $first
        skip: $skip
        orderBy: BorrowAssetsUsd
        orderDirection: Desc
        where: { listed: true }
      ) {
        items {
          marketId
          listed
          lltv
          irmAddress
          oracle { address type }
          morphoBlue { chain { id network } address }
          loanAsset { address symbol decimals price { usd } }
          collateralAsset { address symbol decimals price { usd } }
          state {
            borrowAssetsUsd
            supplyAssetsUsd
            collateralAssetsUsd
            utilization
            liquidityAssetsUsd
          }
          badDebt { usd }
          realizedBadDebt { usd }
        }
        pageInfo { count countTotal }
      }
    }
    """
    total_listed = None
    while True:
        data = gql(q_markets, {"first": page_size, "skip": skip})
        items = data["markets"]["items"]
        if total_listed is None:
            total_listed = data["markets"]["pageInfo"]["countTotal"]
        all_listed.extend(items)
        if len(items) < page_size or len(all_listed) >= total_listed:
            break
        skip += page_size
        time.sleep(0.2)

    print(f"Fetched {len(all_listed)}/{total_listed} LISTED Morpho Blue markets across {len(chains)} chains.")

    chain_stats = defaultdict(lambda: {
        "listed_total": 0, "markets_100k": 0, "borrow_usd": 0.0, "supply_usd": 0.0,
        "collat_usd": 0.0, "bad_debt_usd": 0.0, "ugly_markets_100k": 0, "ugly_borrow_usd": 0.0,
    })
    cat_stats = defaultdict(lambda: {"markets_100k": 0, "borrow_usd": 0.0, "bad_debt_usd": 0.0, "lif_bps_list": []})

    markets_100k = []
    for m in all_listed:
        chain_net = m["morphoBlue"]["chain"]["network"]
        chain_id = m["morphoBlue"]["chain"]["id"]
        st = m["state"] or {}
        borrow = float(st.get("borrowAssetsUsd") or 0)
        supply = float(st.get("supplyAssetsUsd") or 0)
        collat = float(st.get("collateralAssetsUsd") or 0)
        bd = float((m.get("badDebt") or {}).get("usd") or 0)
        rbd = float((m.get("realizedBadDebt") or {}).get("usd") or 0)
        lltv, lif_bps = calc_morpho_lif(m["lltv"])
        csym = (m.get("collateralAsset") or {}).get("symbol") or ""
        lsym = (m.get("loanAsset") or {}).get("symbol") or ""
        cat = classify_collateral(csym)

        ck = f"{chain_net} ({chain_id})"
        cs = chain_stats[ck]
        cs["listed_total"] += 1
        cs["borrow_usd"] += borrow
        cs["supply_usd"] += supply
        cs["collat_usd"] += collat
        cs["bad_debt_usd"] += bd + rbd

        if borrow >= 100_000:
            cs["markets_100k"] += 1
            if cat != "vanilla_major":
                cs["ugly_markets_100k"] += 1
                cs["ugly_borrow_usd"] += borrow
            cat_s = cat_stats[cat]
            cat_s["markets_100k"] += 1
            cat_s["borrow_usd"] += borrow
            cat_s["bad_debt_usd"] += bd + rbd
            cat_s["lif_bps_list"].append(lif_bps)

            markets_100k.append({
                "chain_id": chain_id,
                "chain": chain_net,
                "morpho_address": m["morphoBlue"]["address"],
                "market_id": m["marketId"],
                "pair": f"{csym}/{lsym}",
                "collateral_symbol": csym,
                "collateral_address": (m.get("collateralAsset") or {}).get("address"),
                "collateral_decimals": (m.get("collateralAsset") or {}).get("decimals"),
                "loan_symbol": lsym,
                "loan_address": (m.get("loanAsset") or {}).get("address"),
                "loan_decimals": (m.get("loanAsset") or {}).get("decimals"),
                "category": cat,
                "lltv": round(lltv, 4),
                "lif_bps": round(lif_bps, 2),
                "oracle_address": (m.get("oracle") or {}).get("address"),
                "oracle_type": (m.get("oracle") or {}).get("type"),
                "borrow_usd": round(borrow, 2),
                "supply_usd": round(supply, 2),
                "collateral_usd": round(collat, 2),
                "liquidity_usd": round(float(st.get("liquidityAssetsUsd") or 0), 2),
                "utilization": round(float(st.get("utilization") or 0), 4),
                "bad_debt_usd": round(bd, 2),
                "realized_bad_debt_usd": round(rbd, 2),
            })

    # Scan live near-liquidation positions on LISTED markets
    # Query per-chain or top borrow shares where marketListed: true and healthFactor <= 1.12
    q_pos = """
    query($first: Int!, $skip: Int!, $hfLte: Float!, $hfGte: Float!) {
      marketPositions(
        first: $first
        skip: $skip
        orderBy: BorrowShares
        orderDirection: Desc
        where: { marketListed: true, healthFactor_lte: $hfLte, healthFactor_gte: $hfGte }
      ) {
        items {
          user { address }
          healthFactor
          priceVariationToLiquidationPrice
          market {
            marketId
            lltv
            morphoBlue { chain { id network } }
            loanAsset { symbol address decimals }
            collateralAsset { symbol address decimals }
          }
          state {
            borrowAssetsUsd
            collateralUsd
            borrowAssets
            collateral
          }
        }
        pageInfo { count countTotal }
      }
    }
    """
    risky_all = []
    # 1) HF in [0.50, 1.12], top 1000 by BorrowShares (2 pages of 500)
    pos_total_112 = 0
    for skip in [0, 500]:
        d = gql(q_pos, {"first": 500, "skip": skip, "hfLte": 1.12, "hfGte": 0.50})
        pos_total_112 = d["marketPositions"]["pageInfo"]["countTotal"]
        items = d["marketPositions"]["items"]
        risky_all.extend(items)
        if len(items) < 500:
            break
        time.sleep(0.2)

    # 2) Also query specifically HF in [0.0001, 1.02] (near/past liquidation) ordered by HealthFactor Asc & BorrowShares Desc
    q_liq_now = """
    query($first: Int!, $orderBy: MarketPositionOrderBy!, $dir: OrderDirection!) {
      marketPositions(
        first: $first
        orderBy: $orderBy
        orderDirection: $dir
        where: { marketListed: true, healthFactor_lte: 1.02, healthFactor_gte: 0.0001 }
      ) {
        items {
          user { address }
          healthFactor
          priceVariationToLiquidationPrice
          market {
            marketId
            lltv
            morphoBlue { chain { id network } }
            loanAsset { symbol address decimals }
            collateralAsset { symbol address decimals }
          }
          state {
            borrowAssetsUsd
            collateralUsd
          }
        }
        pageInfo { countTotal }
      }
    }
    """
    d_liq = gql(q_liq_now, {"first": 500, "orderBy": "BorrowShares", "dir": "Desc"})
    total_hf_102 = d_liq["marketPositions"]["pageInfo"]["countTotal"]

    def fmt_pos(p):
        st = p["state"] or {}
        busd = float(st.get("borrowAssetsUsd") or 0)
        cusd = float(st.get("collateralUsd") or 0)
        mkt = p["market"]
        lltv, lif_bps = calc_morpho_lif(mkt["lltv"])
        csym = (mkt.get("collateralAsset") or {}).get("symbol") or ""
        lsym = (mkt.get("loanAsset") or {}).get("symbol") or ""
        hf = float(p["healthFactor"]) if p.get("healthFactor") is not None else None
        return {
            "chain_id": mkt["morphoBlue"]["chain"]["id"],
            "chain": mkt["morphoBlue"]["chain"]["network"],
            "market_id": mkt["marketId"],
            "pair": f"{csym}/{lsym}",
            "category": classify_collateral(csym),
            "user": p["user"]["address"],
            "health_factor": round(hf, 5) if hf is not None else None,
            "price_var_to_liq": round(float(p["priceVariationToLiquidationPrice"]), 5) if p.get("priceVariationToLiquidationPrice") is not None else None,
            "borrow_usd": round(busd, 2),
            "collateral_usd": round(cusd, 2),
            "lltv": round(lltv, 4),
            "lif_bps": round(lif_bps, 2),
            "underwater_bad_debt": (cusd < busd and busd > 10),
        }

    # Deduplicate by (chain_id, market_id, user)
    seen = set()
    risky_clean = []
    for p in risky_all + d_liq["marketPositions"]["items"]:
        rec = fmt_pos(p)
        key = (rec["chain_id"], rec["market_id"], rec["user"])
        if key in seen:
            continue
        seen.add(key)
        if rec["borrow_usd"] >= 1000:
            risky_clean.append(rec)
    risky_clean.sort(key=lambda x: -x["borrow_usd"])

    liq_now_clean = [r for r in risky_clean if r["health_factor"] is not None and r["health_factor"] <= 1.02]
    liq_below_1 = [r for r in risky_clean if r["health_factor"] is not None and r["health_factor"] < 1.0]

    print("\n=== MORPHO BLUE LISTED MARKETS BY CHAIN ===")
    for ck, st in sorted(chain_stats.items(), key=lambda x: -x[1]["borrow_usd"]):
        print(
            f"  {ck:22s} | listed: {st['listed_total']:3d} | >=100k: {st['markets_100k']:3d} (ugly: {st['ugly_markets_100k']:3d}) | "
            f"borrow: ${st['borrow_usd']/1e6:7.2f}M (ugly: ${st['ugly_borrow_usd']/1e6:7.2f}M) | "
            f"badDebt: ${st['bad_debt_usd']/1e3:7.1f}k"
        )

    print("\n=== MORPHO BLUE LISTED MARKETS >=$100k BY COLLATERAL CATEGORY ===")
    for cat, st in sorted(cat_stats.items(), key=lambda x: -x[1]["borrow_usd"]):
        avg_lif = sum(st["lif_bps_list"]) / len(st["lif_bps_list"]) if st["lif_bps_list"] else 0
        max_lif = max(st["lif_bps_list"]) if st["lif_bps_list"] else 0
        print(
            f"  {cat:22s} | mkts: {st['markets_100k']:3d} | borrow: ${st['borrow_usd']/1e6:7.2f}M | "
            f"avg LIF: {avg_lif:5.0f} bps (max {max_lif:5.0f}) | badDebt: ${st['bad_debt_usd']/1e3:7.1f}k"
        )

    print(f"\n=== NEAR-LIQUIDATION LISTED POSITIONS ===")
    print(f"  Total HF <= 1.12 (0.5..1.12): {pos_total_112} | Total HF <= 1.02: {total_hf_102}")
    print(f"  Sampled borrow >= $1k: {len(risky_clean)} (of which HF <= 1.02: {len(liq_now_clean)}, HF < 1.0: {len(liq_below_1)})")
    print("  Top 15 largest risky positions (HF <= 1.12):")
    for r in risky_clean[:15]:
        print(f"    {r['chain']:13s} | {r['pair']:26s} | cat={r['category']:19s} | HF={r['health_factor']:.4f} | borrow=${r['borrow_usd']/1e6:6.2f}M | LIF={r['lif_bps']:.0f}bps")
    print("  Top 15 positions with HF < 1.0 (live liquidatable or bad debt right now):")
    for r in liq_below_1[:15]:
        print(f"    {r['chain']:13s} | {r['pair']:26s} | cat={r['category']:19s} | HF={r['health_factor']:.4f} | borrow=${r['borrow_usd']:10.2f} | collat=${r['collateral_usd']:10.2f} | badDebt={r['underwater_bad_debt']}")

    summary_out = {
        "timestamp_utc": ts_utc,
        "endpoint": GQL_URL,
        "chains": chains,
        "total_listed_markets": total_listed,
        "unlisted_markets_borrow_gte_100k_trap_count": unlisted_100k_count,
        "listed_markets_borrow_gte_100k_count": len(markets_100k),
        "chain_summary": dict(chain_stats),
        "category_summary": {
            k: {
                "markets_100k": v["markets_100k"],
                "borrow_usd": round(v["borrow_usd"], 2),
                "bad_debt_usd": round(v["bad_debt_usd"], 2),
                "avg_lif_bps": round(sum(v["lif_bps_list"]) / len(v["lif_bps_list"]), 2) if v["lif_bps_list"] else 0,
                "max_lif_bps": round(max(v["lif_bps_list"]), 2) if v["lif_bps_list"] else 0,
            }
            for k, v in cat_stats.items()
        },
        "markets_100k": markets_100k,
    }
    with open(f"{RAW_DIR}/morpho_markets_100k.json", "w") as f:
        json.dump(summary_out, f, indent=2)

    risky_out = {
        "timestamp_utc": ts_utc,
        "endpoint": GQL_URL,
        "total_listed_hf_0_5_to_1_12": pos_total_112,
        "total_listed_hf_lte_1_02": total_hf_102,
        "sampled_borrow_gte_1k_count": len(risky_clean),
        "risky_positions_top200": risky_clean[:200],
        "liquidatable_hf_lt_1": liq_below_1[:100],
    }
    with open(f"{RAW_DIR}/morpho_risky_positions.json", "w") as f:
        json.dump(risky_out, f, indent=2)

    print(f"\nSaved clean listed scan to {RAW_DIR}/morpho_markets_100k.json and {RAW_DIR}/morpho_risky_positions.json")


if __name__ == "__main__":
    main()
