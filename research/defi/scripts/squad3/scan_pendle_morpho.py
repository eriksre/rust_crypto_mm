#!/usr/bin/env python3
"""
Pillar 2: Pendle v2 PT/YT vs Morpho Blue / DeFiLlama / Aave Lending Dislocations Scanner.
- Fetches all active Pendle v2 markets across all supported chains (1, 56, 143, 196, 999, 4663, 8453, 9745, 42161, 10, 146, 5000, 80094).
- Fetches Morpho Blue markets (exact PT-collateral markets + base borrow benchmarks) across Morpho chains.
- Fetches DeFiLlama yields pools for Aave v3 / Compound v3 / Spark / Fluid / Euler borrow benchmarks.
- Calls Pendle hosted SDK swap quote endpoint on top candidate markets ($10k and $50k) to measure exact AMM fee + price impact!
- Checks PT+YT parity, fixed PT vs Morpho borrow carry (exact matched PT collateral & generic asset borrow), and cross-chain yield curve dislocations.
"""
import json
import time
import urllib.request
import urllib.error
from datetime import datetime, timezone

UA = "Mozilla/5.0 (compatible; Squad3Recon/1.0)"
CHAIN_NAMES = {
    1: "ethereum",
    10: "optimism",
    56: "bsc",
    143: "monad",
    146: "sonic",
    196: "xlayer",
    999: "hyperevm",
    4663: "unknown_4663",
    5000: "mantle",
    8453: "base",
    9745: "plasma",
    42161: "arbitrum",
    80094: "berachain",
}


def get_json(url, timeout=20):
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode())


def post_json(url, body, timeout=20):
    req = urllib.request.Request(
        url,
        data=json.dumps(body).encode(),
        headers={"User-Agent": UA, "Content-Type": "application/json", "Accept": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode())


def main():
    now_utc = datetime.now(timezone.utc)
    ts_utc = now_utc.isoformat()

    # 1. Discover Pendle chains & fetch all active markets
    chains_resp = get_json("https://api-v2.pendle.finance/core/v1/chains")
    chain_ids = chains_resp.get("chainIds", [])
    print(f"Pendle active chains ({len(chain_ids)}): {chain_ids}")

    all_markets = []
    chain_counts = {}
    for cid in chain_ids:
        try:
            # Fetch paginated active markets (limit=100)
            url = f"https://api-v2.pendle.finance/core/v1/{cid}/markets?limit=100&is_active=true"
            d = get_json(url)
            results = d.get("results", [])
            chain_counts[cid] = len(results)
            for m in results:
                liq = (m.get("liquidity") or {}).get("usd") or 0.0
                if liq < 25_000:
                    continue
                exp_str = m.get("expiry")
                try:
                    exp_dt = datetime.fromisoformat(exp_str.replace("Z", "+00:00"))
                    days_to_exp = (exp_dt - now_utc).total_seconds() / 86400.0
                except Exception:
                    days_to_exp = None
                if days_to_exp is None or days_to_exp <= 1.0:
                    continue

                pt = m.get("pt") or {}
                yt = m.get("yt") or {}
                sy = m.get("sy") or {}
                acc = m.get("accountingAsset") or {}
                und = m.get("underlyingAsset") or {}
                pt_px = (pt.get("price") or {}).get("usd") or 0.0
                yt_px = (yt.get("price") or {}).get("usd") or 0.0
                acc_px = (acc.get("price") or {}).get("usd") or 0.0
                parity_bps = None
                if pt_px > 0 and yt_px > 0 and acc_px > 0:
                    parity_bps = ((pt_px + yt_px) / acc_px - 1.0) * 10_000.0

                all_markets.append({
                    "chain_id": cid,
                    "chain": CHAIN_NAMES.get(cid, str(cid)),
                    "market": (m.get("address") or "").lower(),
                    "pro_symbol": m.get("proSymbol") or m.get("symbol"),
                    "protocol": m.get("protocol"),
                    "expiry": exp_str,
                    "days_to_exp": round(days_to_exp, 2),
                    "liquidity_usd": round(liq, 2),
                    "vol_24h_usd": round((m.get("tradingVolume") or {}).get("usd") or 0.0, 2),
                    "implied_apy": m.get("impliedApy"),
                    "underlying_apy": m.get("underlyingApy"),
                    "underlying_interest_apy": m.get("underlyingInterestApy"),
                    "underlying_reward_apy": m.get("underlyingRewardApy"),
                    "pt_discount": m.get("ptDiscount"),
                    "swap_fee_apy": m.get("swapFeeApy"),
                    "pt_addr": (pt.get("address") or "").lower(),
                    "pt_symbol": pt.get("symbol"),
                    "pt_price_usd": pt_px,
                    "yt_addr": (yt.get("address") or "").lower(),
                    "yt_price_usd": yt_px,
                    "sy_addr": (sy.get("address") or "").lower(),
                    "acc_symbol": acc.get("proSymbol") or acc.get("symbol"),
                    "acc_addr": (acc.get("address") or "").lower(),
                    "acc_price_usd": acc_px,
                    "und_symbol": und.get("proSymbol") or und.get("symbol"),
                    "und_addr": (und.get("address") or "").lower(),
                    "parity_bps": round(parity_bps, 2) if parity_bps is not None else None,
                    "categories": m.get("categoryIds") or [],
                })
            time.sleep(0.15)
        except Exception as e:
            print(f"  Chain {cid} err: {e}")

    print(f"Total Pendle active markets (>=$25k liq, >1d expiry): {len(all_markets)}")
    print("Per-chain counts (raw):", chain_counts)

    # Index Pendle markets by (chain_id, pt_addr)
    pt_lookup = {(m["chain_id"], m["pt_addr"]): m for m in all_markets if m["pt_addr"]}

    # 2. Query Morpho Blue markets across all chains (whitelisted + high liquidity + PT collateral!)
    # Fetch top 500 whitelisted markets by supplyAssetsUsd AND specifically search PT collateral markets
    morpho_query = """
    query($first: Int!, $skip: Int!) {
      markets(
        first: $first,
        skip: $skip,
        where: { listed: true },
        orderBy: SupplyAssetsUsd,
        orderDirection: Desc
      ) {
        items {
          marketId
          lltv
          irmAddress
          oracle { address }
          morphoBlue { chain { id network } }
          loanAsset { symbol address decimals }
          collateralAsset { symbol address decimals }
          state {
            borrowApy
            netBorrowApy
            weeklyNetBorrowApy
            monthlyNetBorrowApy
            supplyApy
            supplyAssetsUsd
            borrowAssetsUsd
            liquidityAssetsUsd
            utilization
          }
        }
      }
    }
    """
    morpho_markets = []
    for skip in (0, 250, 500):
        try:
            r = post_json("https://blue-api.morpho.org/graphql", {"query": morpho_query, "variables": {"first": 250, "skip": skip}})
            items = ((r.get("data") or {}).get("markets") or {}).get("items") or []
            if not items:
                break
            morpho_markets.extend(items)
        except Exception as e:
            print(f"Morpho query skip={skip} err: {e}")
            break
    print(f"Fetched {len(morpho_markets)} whitelisted Morpho Blue markets")

    # Match Morpho PT-collateral markets directly to live Pendle markets!
    pt_morpho_loops = []
    # Also track lowest-cost liquid Morpho borrow rates by (chain_id, loan_symbol)
    morpho_base_borrow = {}

    for mm in morpho_markets:
        cid = mm["morphoBlue"]["chain"]["id"]
        loan = mm.get("loanAsset") or {}
        coll = mm.get("collateralAsset") or {}
        st = mm.get("state") or {}
        liq_usd = float(st.get("liquidityAssetsUsd") or 0.0)
        supply_usd = float(st.get("supplyAssetsUsd") or 0.0)
        borrow_apy = st.get("netBorrowApy")
        if borrow_apy is None:
            borrow_apy = st.get("borrowApy")
        if borrow_apy is None:
            continue
        util = float(st.get("utilization") or 0.0)
        lltv = int(mm["lltv"]) / 1e18 if mm.get("lltv") else 0.0

        # Track liquid base borrow benchmarks (>$500k available liquidity, util < 0.92)
        lsym = (loan.get("symbol") or "").upper()
        if liq_usd >= 500_000 and util < 0.92 and lsym:
            key = (cid, lsym)
            if key not in morpho_base_borrow or borrow_apy < morpho_base_borrow[key]["borrow_apy"]:
                morpho_base_borrow[key] = {
                    "borrow_apy": borrow_apy,
                    "weekly_borrow_apy": st.get("weeklyNetBorrowApy"),
                    "monthly_borrow_apy": st.get("monthlyNetBorrowApy"),
                    "liq_usd": round(liq_usd, 0),
                    "util": round(util, 4),
                    "coll_sym": coll.get("symbol"),
                    "market_id": mm["marketId"],
                }

        # Direct PT-collateral match!
        coll_addr = (coll.get("address") or "").lower()
        pm = pt_lookup.get((cid, coll_addr))
        if pm and liq_usd >= 25_000:
            imp = pm["implied_apy"] or 0.0
            weekly_b = st.get("weeklyNetBorrowApy") if st.get("weeklyNetBorrowApy") is not None else borrow_apy
            monthly_b = st.get("monthlyNetBorrowApy") if st.get("monthlyNetBorrowApy") is not None else borrow_apy
            spread_now_bps = (imp - borrow_apy) * 10_000.0
            spread_7d_bps = (imp - weekly_b) * 10_000.0
            # Check if loan asset matches Pendle accounting asset (no FX/peg mismatch vs basis risk)
            acc_s = (pm["acc_symbol"] or "").upper()
            same_denom = (lsym == acc_s) or (lsym in ("USDC", "USDT", "USDS", "DAI", "USDE") and acc_s in ("USDC", "USDT", "USDS", "DAI", "USDE", "USD"))
            # Conservative leverage = 80% of LLTV (e.g., if LLTV=0.915, LTV=0.73 -> 3.7x; at LTV=0.80 -> 5x)
            safe_ltv = max(0.0, lltv - 0.08)
            lev = 1.0 / (1.0 - safe_ltv) if safe_ltv < 0.95 else 1.0
            gross_roe_now = lev * imp - (lev - 1.0) * borrow_apy
            gross_roe_7d = lev * imp - (lev - 1.0) * weekly_b
            # Check Morpho collateralAsset.priceUsd vs Pendle pt_price_usd
            m_pt_px = coll.get("priceUsd")
            px_diff_bps = ((pm["pt_price_usd"] / m_pt_px - 1.0) * 10_000.0) if (m_pt_px and m_pt_px > 0 and pm["pt_price_usd"] > 0) else None

            pt_morpho_loops.append({
                "chain": pm["chain"],
                "chain_id": cid,
                "pt_symbol": pm["pt_symbol"],
                "pendle_market": pm["market"],
                "pt_addr": pm["pt_addr"],
                "morpho_market_id": mm["marketId"],
                "oracle": (mm.get("oracle") or {}).get("address"),
                "loan_symbol": loan.get("symbol"),
                "acc_symbol": pm["acc_symbol"],
                "same_denom": same_denom,
                "days_to_exp": pm["days_to_exp"],
                "lltv": round(lltv, 4),
                "safe_ltv": round(safe_ltv, 4),
                "safe_lev": round(lev, 2),
                "pendle_liq_usd": pm["liquidity_usd"],
                "morpho_supply_usd": round(supply_usd, 0),
                "morpho_avail_liq_usd": round(liq_usd, 0),
                "morpho_util": round(util, 4),
                "implied_apy_pct": round(imp * 100.0, 3),
                "underlying_apy_pct": round((pm["underlying_apy"] or 0.0) * 100.0, 3),
                "borrow_apy_now_pct": round(borrow_apy * 100.0, 3),
                "borrow_apy_7d_pct": round(weekly_b * 100.0, 3),
                "borrow_apy_30d_pct": round(monthly_b * 100.0, 3),
                "carry_spread_now_bps": round(spread_now_bps, 1),
                "carry_spread_7d_bps": round(spread_7d_bps, 1),
                "gross_roe_now_pct": round(gross_roe_now * 100.0, 2),
                "gross_roe_7d_pct": round(gross_roe_7d * 100.0, 2),
                "pendle_pt_px": round(pm["pt_price_usd"], 6),
                "morpho_pt_px": round(m_pt_px, 6) if m_pt_px else None,
                "pt_px_diff_bps": round(px_diff_bps, 1) if px_diff_bps is not None else None,
            })

    pt_morpho_loops.sort(key=lambda x: -x["carry_spread_7d_bps"])
    print(f"\nDirect Pendle PT <-> Morpho Blue collateral markets (>=$25k avail liq): {len(pt_morpho_loops)}")
    for row in pt_morpho_loops[:25]:
        print(
            f"  [{row['chain']:9s}] {row['pt_symbol']:26s} / {row['loan_symbol']:6s} "
            f"| exp={row['days_to_exp']:5.1f}d | imp={row['implied_apy_pct']:6.2f}% "
            f"| borNow={row['borrow_apy_now_pct']:5.2f}% bor7d={row['borrow_apy_7d_pct']:5.2f}% "
            f"| spr7d={row['carry_spread_7d_bps']:+6.0f}b | LLTV={row['lltv']:.2f} ({row['safe_lev']:.1f}x ROE7d={row['gross_roe_7d_pct']:5.1f}%) "
            f"| util={row['morpho_util']*100:4.1f}% avail=${row['morpho_avail_liq_usd']:9,.0f} pLiq=${row['pendle_liq_usd']:9,.0f}"
        )

    # 3. Also query Pendle hosted SDK swap quote on the top 15 PT-Morpho markets to measure REAL entry swap fee + price impact at $10k and $50k!
    print("\nMeasuring real Pendle AMM swap entry cost ($10k & $50k) via Pendle SDK quote API...")
    for row in pt_morpho_loops[:15]:
        cid = row["chain_id"]
        mkt = row["pendle_market"]
        pm = pt_lookup[(cid, row["pt_addr"])]
        # Swap accountingAsset (or underlyingAsset) -> PT via Pendle v2 SDK
        # Actually, let's check both USDC/acc_addr or sy_addr -> pt_addr
        token_in = pm["und_addr"] or pm["acc_addr"]
        if not token_in:
            continue
        # Estimate decimals from symbol (6 for USDC/USDT, 8 for WBTC/LBTC, 18 default)
        und_s = (pm["und_symbol"] or "").upper()
        dec = 6 if und_s in ("USDC", "USDT", "USDT0") else (8 if "BTC" in und_s else 18)
        und_px = pm["acc_price_usd"] if pm["acc_price_usd"] > 0 else 1.0
        for sz_label, usd_sz in (("10k", 10_000), ("50k", 50_000)):
            amt_in = int((usd_sz / und_px) * (10 ** dec))
            qurl = (
                f"https://api-v2.pendle.finance/core/v1/sdk/{cid}/markets/{mkt}/swap"
                f"?receiver=0x0000000000000000000000000000000000000001&slippage=0.01"
                f"&tokenIn={token_in}&tokenOut={pm['pt_addr']}&amountIn={amt_in}"
            )
            try:
                qr = get_json(qurl, timeout=15)
                data = qr.get("data") or {}
                pi = data.get("priceImpact")  # negative fraction usually
                row[f"pendle_impact_{sz_label}_bps"] = round(abs(float(pi)) * 10_000.0, 2) if pi is not None else None
                # Annualize entry cost over days_to_exp
                if pi is not None and row["days_to_exp"] > 0:
                    ann_drag_bps = abs(float(pi)) * 10_000.0 * (365.0 / row["days_to_exp"])
                    row[f"entry_drag_ann_{sz_label}_bps"] = round(ann_drag_bps, 1)
                    row[f"net_carry_7d_{sz_label}_bps"] = round(row["carry_spread_7d_bps"] - ann_drag_bps, 1)
            except Exception as e:
                row[f"pendle_impact_{sz_label}_err"] = str(e)[:100]
            time.sleep(0.12)

    # 4. DeFiLlama yields pools: get Aave v3 / Spark / Compound v3 borrow rates by chain + asset
    llama_pools = get_json("https://yields.llama.fi/pools").get("data", [])
    aave_borrow = {}
    for lp in llama_pools:
        proj = (lp.get("project") or "").lower()
        if proj not in ("aave-v3", "compound-v3", "spark", "euler-v2", "fluid-lending", "hyperlend", "felix", "silo-v2"):
            continue
        b_apy = lp.get("apyBaseBorrow")
        if b_apy is None:
            continue
        tvl = lp.get("tvlUsd") or 0
        if tvl < 500_000:
            continue
        ch = (lp.get("chain") or "").lower()
        sym = (lp.get("symbol") or "").upper()
        key = (ch, sym)
        cur = aave_borrow.get(key)
        if cur is None or b_apy < cur["borrow_apy_pct"]:
            aave_borrow[key] = {
                "project": proj,
                "chain": ch,
                "symbol": sym,
                "borrow_apy_pct": round(float(b_apy), 3),
                "borrow_reward_pct": round(float(lp.get("apyRewardBorrow") or 0.0), 3),
                "tvl_usd": round(tvl, 0),
                "ltv": lp.get("ltv"),
            }

    # 5. Cross-chain & non-Morpho Pendle dislocations (e.g. HyperEVM, Sonic, Plasma, Berachain, Arbitrum, Base)
    # Find high implied APY markets where impliedApy >> underlyingApy AND compare to chain borrow benchmarks
    non_eth_interesting = []
    for m in all_markets:
        if m["implied_apy"] is None or m["liquidity_usd"] < 100_000:
            continue
        imp_pct = m["implied_apy"] * 100.0
        und_pct = (m["underlying_apy"] or 0.0) * 100.0
        acc_s = (m["acc_symbol"] or "").upper()
        # Look up matching chain borrow rate on Aave/Morpho/HyperLend/etc
        ch_name = m["chain"]
        b_ref = None
        for cand_sym in (acc_s, "USDC", "USDT", "USDT0", "WETH", "WHYPE", "WS"):
            if acc_s in ("USDC", "USDT", "USDS", "DAI", "USDE", "USD", "USDT0", "USDH", "FEUSD") and cand_sym in ("WETH", "WHYPE", "WS"):
                continue
            if acc_s in ("ETH", "WETH", "STETH", "WSTETH") and cand_sym not in ("WETH", "ETH"):
                continue
            if (ch_name, cand_sym) in aave_borrow:
                b_ref = aave_borrow[(ch_name, cand_sym)]
                break
        if b_ref is None and (m["chain_id"], acc_s) in morpho_base_borrow:
            mb = morpho_base_borrow[(m["chain_id"], acc_s)]
            b_ref = {"project": "morpho-blue", "symbol": acc_s, "borrow_apy_pct": round(mb["borrow_apy"] * 100.0, 3)}

        spread_vs_und_bps = (imp_pct - und_pct) * 100.0
        spread_vs_bor_bps = ((imp_pct - b_ref["borrow_apy_pct"]) * 100.0) if b_ref else None
        non_eth_interesting.append({
            "chain": ch_name,
            "pt_symbol": m["pt_symbol"],
            "market": m["market"],
            "acc_symbol": acc_s,
            "days_to_exp": m["days_to_exp"],
            "liq_usd": m["liquidity_usd"],
            "vol_24h_usd": m["vol_24h_usd"],
            "implied_apy_pct": round(imp_pct, 2),
            "underlying_apy_pct": round(und_pct, 2),
            "imp_minus_und_bps": round(spread_vs_und_bps, 0),
            "bench_borrow": b_ref,
            "imp_minus_borrow_bps": round(spread_vs_bor_bps, 0) if spread_vs_bor_bps is not None else None,
            "parity_bps": m["parity_bps"],
        })

    # Print top PT+YT parity anomalies & top non-Ethereum high-spread Pendle markets
    parity_sorted = sorted([m for m in all_markets if m["parity_bps"] is not None and m["liquidity_usd"] >= 100_000], key=lambda x: -abs(x["parity_bps"]))
    print("\nTop PT+YT Parity Deviations (>=$100k liq):")
    for m in parity_sorted[:12]:
        print(f"  [{m['chain']:9s}] {m['pt_symbol']:26s} parity={m['parity_bps']:+7.1f}bps (PT={m['pt_price_usd']:.5f}, YT={m['yt_price_usd']:.5f}, Acc={m['acc_price_usd']:.5f}) liq=${m['liquidity_usd']:,.0f}")

    print("\nTop Pendle Markets by Implied APY - Borrow Benchmark (all chains, >=$100k liq):")
    by_bor = sorted([x for x in non_eth_interesting if x["imp_minus_borrow_bps"] is not None], key=lambda x: -x["imp_minus_borrow_bps"])
    for x in by_bor[:20]:
        br = x["bench_borrow"]
        print(
            f"  [{x['chain']:9s}] {x['pt_symbol']:26s} exp={x['days_to_exp']:5.1f}d "
            f"| imp={x['implied_apy_pct']:6.2f}% und={x['underlying_apy_pct']:5.2f}% "
            f"| bor={br['borrow_apy_pct']:5.2f}% ({br['project']}:{br['symbol']}) "
            f"| spr={x['imp_minus_borrow_bps']:+6.0f}b | liq=${x['liq_usd']:10,.0f}"
        )

    out = {
        "ts_utc": ts_utc,
        "chain_counts": chain_counts,
        "total_active_markets_ge25k": len(all_markets),
        "morpho_whitelisted_fetched": len(morpho_markets),
        "pt_morpho_loops": pt_morpho_loops,
        "top_parity_deviations": parity_sorted[:20],
        "top_implied_vs_borrow": by_bor[:40],
        "aave_borrow_benchmarks": {f"{k[0]}:{k[1]}": v for k, v in aave_borrow.items()},
    }
    with open("research/defi/raw/squad3/pendle_morpho_scan.json", "w") as f:
        json.dump(out, f, indent=2)
    print("\nSaved research/defi/raw/squad3/pendle_morpho_scan.json")


if __name__ == "__main__":
    main()
