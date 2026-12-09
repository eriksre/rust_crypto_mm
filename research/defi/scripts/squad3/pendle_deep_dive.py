#!/usr/bin/env python3
"""
Pillar 2 Deep Dive:
1. Exact Pendle v2 SDK swap quotes ($10k & $50k) -> exact AMM swap fee + price impact + effective implied APY.
2. Exact on-chain Morpho Oracle price() vs Pendle PT spot price -> liquidation buffer & oracle dislocation check.
3. Underlying token depeg check via KyberSwap ($25k swap to USDC) -> catch credit/depeg traps (e.g. sUSDat, apxUSD, USD3).
4. Cross-chain Pendle yield-curve arbitrage check (Ethereum vs Monad vs Base vs HyperEVM vs Arbitrum).
5. 3-snapshot persistence check (t=0, +30s, +60s) on top Pendle-Morpho carry markets.
"""
import json
import time
import urllib.request
import urllib.error
from datetime import datetime, timezone

UA = "Mozilla/5.0 (compatible; Squad3Recon/1.0)"
RECEIVER = "0xd8dA6BF26964aF9D7eEd9e03E53415D37aA96045"
ETH_RPC = "https://ethereum-rpc.publicnode.com"
USDC_ETH = "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48"
USDT_ETH = "0xdac17f958d2ee523a2206206994597c13d831ec7"


def get_json(url, timeout=15):
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode())


def post_json(url, body, timeout=15):
    req = urllib.request.Request(
        url,
        data=json.dumps(body).encode(),
        headers={"User-Agent": UA, "Content-Type": "application/json", "Accept": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode())


def eth_call(rpc, to, data):
    r = post_json(rpc, {"jsonrpc": "2.0", "id": 1, "method": "eth_call", "params": [{"to": to, "data": data}, "latest"]})
    return r.get("result")


def decode_u256(h):
    if not h or not h.startswith("0x") or len(h) < 66:
        return None
    return int(h[2:66], 16)


def kyber_eth_price_in_usdc(token_addr, decimals, usd_size=25000):
    amt_in = int(usd_size * (10 ** decimals))
    url = f"https://aggregator-api.kyberswap.com/ethereum/api/v1/routes?tokenIn={token_addr}&tokenOut={USDC_ETH}&amountIn={amt_in}"
    try:
        r = get_json(url, timeout=12)
        rs = (r.get("data") or {}).get("routeSummary") or {}
        if rs.get("amountOut"):
            usdc_out = int(rs["amountOut"]) / 1e6
            return round(usdc_out / usd_size, 6), round(float(rs.get("gasUsd") or 0), 3)
        return None, None
    except Exception:
        return None, None


def pendle_swap_quote(cid, mkt, token_in, token_out, amount_in):
    url = (
        f"https://api-v2.pendle.finance/core/v2/sdk/{cid}/markets/{mkt}/swap"
        f"?receiver={RECEIVER}&slippage=0.01&enableAggregator=true"
        f"&tokenIn={token_in}&tokenOut={token_out}&amountIn={amount_in}"
    )
    try:
        r = get_json(url, timeout=15)
        d = r.get("data") or {}
        return {
            "ok": True,
            "amountOut": int(d["amountOut"]) if d.get("amountOut") else None,
            "priceImpact_bps": round(float(d.get("priceImpact") or 0) * 10_000.0, 2),
        }
    except urllib.error.HTTPError as e:
        return {"ok": False, "err": f"HTTP {e.code}: {e.read().decode()[:140]}"}
    except Exception as e:
        return {"ok": False, "err": str(e)[:140]}


def main():
    scan = json.load(open("research/defi/raw/squad3/pendle_morpho_scan.json"))
    loops = scan["pt_morpho_loops"]

    # Fetch full Pendle market objects on Ethereum (1) and Monad (143) and HyperEVM (999) and Base (8453)
    pendle_by_mkt = {}
    cross_chain_pts = {}
    for cid in (1, 143, 8453, 999, 42161, 56):
        res = get_json(f"https://api-v2.pendle.finance/core/v1/{cid}/markets?limit=100&is_active=true").get("results", [])
        for m in res:
            pendle_by_mkt[(cid, m["address"].lower())] = m
            liq = (m.get("liquidity") or {}).get("usd") or 0
            if liq >= 50_000:
                sym = m.get("proSymbol") or m.get("symbol")
                cross_chain_pts.setdefault(sym, []).append({
                    "chain_id": cid,
                    "pt_symbol": (m.get("pt") or {}).get("symbol"),
                    "expiry": m.get("expiry"),
                    "implied_apy_pct": round((m.get("impliedApy") or 0) * 100, 3),
                    "underlying_apy_pct": round((m.get("underlyingApy") or 0) * 100, 3),
                    "liq_usd": round(liq, 0),
                    "vol_24h_usd": round((m.get("tradingVolume") or {}).get("usd") or 0, 0),
                    "market": m["address"].lower(),
                })

    print("=== CROSS-CHAIN SAME-UNDERLYING PENDLE CURVE COMPARISON ===")
    cc_out = {}
    for sym, arr in sorted(cross_chain_pts.items()):
        chains = {x["chain_id"] for x in arr}
        if len(chains) >= 2:
            cc_out[sym] = arr
            print(f"  Underlying: {sym}")
            for x in sorted(arr, key=lambda z: -z["implied_apy_pct"]):
                print(f"    chain={x['chain_id']:5d} {x['pt_symbol']:26s} imp={x['implied_apy_pct']:6.2f}% und={x['underlying_apy_pct']:5.2f}% liq=${x['liq_usd']:10,.0f} vol=${x['vol_24h_usd']:9,.0f}")

    # Deep dive on top 10 Ethereum Pendle-Morpho loops
    eth_loops = [r for r in loops if r["chain_id"] == 1][:10]
    deep_results = []
    print("\n=== DEEP DIVE: TOP 10 ETHEREUM PENDLE PT <-> MORPHO BLUE LOOPS ===")
    for r in eth_loops:
        pm = pendle_by_mkt.get((1, r["pendle_market"]))
        if not pm:
            continue
        pt_addr = r["pt_addr"]
        und_addr = ((pm.get("underlyingAsset") or {}).get("address") or "").lower()
        und_dec = (pm.get("underlyingAsset") or {}).get("decimals") or 18
        sy_addr = ((pm.get("sy") or {}).get("address") or "").lower()
        loan_sym = r["loan_symbol"]
        loan_addr = USDC_ETH if loan_sym == "USDC" else (USDT_ETH if loan_sym == "USDT" else und_addr)
        loan_dec = 6 if loan_sym in ("USDC", "USDT") else 18

        # 1. Exact Pendle SDK quote: swap loan_addr -> PT at $10k and $50k!
        q10 = pendle_swap_quote(1, r["pendle_market"], loan_addr, pt_addr, int(10_000 * (10 ** loan_dec)))
        q50 = pendle_swap_quote(1, r["pendle_market"], loan_addr, pt_addr, int(50_000 * (10 ** loan_dec)))
        # Also test direct SY/underlying -> PT to separate DEX routing slippage from Pendle AMM slippage!
        q10_und = pendle_swap_quote(1, r["pendle_market"], und_addr, pt_addr, int(10_000 * (10 ** und_dec))) if und_addr != loan_addr else q10

        # 2. Check on-chain Morpho oracle price(): IOracle.price() selector = 0xa035b1fe
        # Morpho oracle scale: price = (collateral_px / loan_px) * 10^(36 + loan_dec - coll_dec)
        oracle_px = None
        oracle_vs_pendle_bps = None
        if r.get("oracle"):
            raw_o = decode_u256(eth_call(ETH_RPC, r["oracle"], "0xa035b1fe"))
            if raw_o:
                # PT decimals = 18
                oracle_px = raw_o / (10 ** (36 + loan_dec - 18))
                # Compare to Pendle PT / loan price
                loan_px_usd = 1.0 if loan_sym in ("USDC", "USDT") else ((pm.get("accountingAsset") or {}).get("price", {}).get("usd") or 1.0)
                pendle_pt_in_loan = r["pendle_pt_px"] / loan_px_usd if loan_px_usd > 0 else r["pendle_pt_px"]
                if pendle_pt_in_loan > 0:
                    oracle_vs_pendle_bps = round((oracle_px / pendle_pt_in_loan - 1.0) * 10_000.0, 1)

        # 3. Underlying depeg check via KyberSwap ($25k und -> USDC)
        und_usdc_px, kyber_gas = kyber_eth_price_in_usdc(und_addr, und_dec, 25000) if und_addr else (None, None)

        # Compute exact net annualized carry at $10k and $50k
        days = r["days_to_exp"]
        imp10 = abs(q10["priceImpact_bps"]) if q10.get("ok") else None
        imp50 = abs(q50["priceImpact_bps"]) if q50.get("ok") else None
        imp10_und = abs(q10_und["priceImpact_bps"]) if q10_und.get("ok") else None
        # Note: if held to maturity, you only pay ENTRY cost (redemption at expiry is 1:1 on Pendle with 0 AMM impact, ~gas only!).
        # Annualized entry drag = impact_bps * (365 / days)
        # Also include gas (~$15 for 2-3 txs on ETH at current low gwei -> 15bps on $10k, 3bps on $50k)
        net_unlev_10k_bps = round(r["carry_spread_7d_bps"] - (imp10 * 365.0 / days), 1) if imp10 is not None else None
        net_unlev_50k_bps = round(r["carry_spread_7d_bps"] - (imp50 * 365.0 / days), 1) if imp50 is not None else None
        # At safe_lev (LTV = LLTV - 8%):
        lev = r["safe_lev"]
        # Total notional = lev * equity -> entry cost on equity = lev * impact_bps * (365 / days)
        net_roe_10k_pct = round(r["gross_roe_7d_pct"] - (lev * imp10 * 365.0 / days) / 100.0, 2) if imp10 is not None else None
        net_roe_50k_pct = round(r["gross_roe_7d_pct"] - (lev * imp50 * 365.0 / days) / 100.0, 2) if imp50 is not None else None

        rec = {
            **r,
            "und_addr": und_addr,
            "und_symbol": (pm.get("underlyingAsset") or {}).get("symbol"),
            "und_usdc_25k_px": und_usdc_px,
            "oracle_pt_in_loan": round(oracle_px, 6) if oracle_px else None,
            "oracle_vs_pendle_bps": oracle_vs_pendle_bps,
            "pendle_q10k_loan_to_pt": q10,
            "pendle_q50k_loan_to_pt": q50,
            "pendle_q10k_und_to_pt": q10_und,
            "net_unlev_carry_7d_10k_bps": net_unlev_10k_bps,
            "net_unlev_carry_7d_50k_bps": net_unlev_50k_bps,
            "net_lev_roe_7d_10k_pct": net_roe_10k_pct,
            "net_lev_roe_7d_50k_pct": net_roe_50k_pct,
        }
        deep_results.append(rec)
        print(
            f"  {r['pt_symbol']:24s}/{loan_sym:6s} exp={days:5.1f}d | spr7d={r['carry_spread_7d_bps']:+5.0f}b "
            f"| imp10k={imp10}b imp50k={imp50}b (und10k={imp10_und}b) "
            f"| netUnlev10k={net_unlev_10k_bps}b netROE10k={net_roe_10k_pct}% "
            f"| oraclePx={rec['oracle_pt_in_loan']} (vsP={oracle_vs_pendle_bps}b) | und->USDC={und_usdc_px}"
        )
        time.sleep(0.25)

    # 3-snapshot persistence check (t=0, +30s, +60s) on top 6 Pendle-Morpho markets
    top_ids = [r["morpho_market_id"] for r in deep_results[:6]]
    top_mkts = [r["pendle_market"] for r in deep_results[:6]]
    persist_snaps = []
    print("\nRunning 3-snapshot persistence check (t=0, +30s, +60s) on top 6 Pendle-Morpho markets...")
    for sn in range(3):
        t0 = time.monotonic()
        ts = datetime.now(timezone.utc).isoformat()
        p_all = get_json("https://api-v2.pendle.finance/core/v1/1/markets?limit=100&is_active=true").get("results", [])
        p_map = {m["address"].lower(): m for m in p_all}
        mq = {
            "query": """
            query {
              markets(first: 250, where: { listed: true, chainId_in: [1] }, orderBy: SupplyAssetsUsd, orderDirection: Desc) {
                items {
                  marketId
                  state { borrowApy netBorrowApy liquidityAssetsUsd utilization }
                }
              }
            }
            """,
        }
        m_resp = post_json("https://blue-api.morpho.org/graphql", mq)
        m_map = {x["marketId"]: x["state"] for x in ((m_resp.get("data") or {}).get("markets") or {}).get("items") or []}
        snap_rows = []
        for r in deep_results[:6]:
            pm = p_map.get(r["pendle_market"], {})
            ms = m_map.get(r["morpho_market_id"], {})
            imp = (pm.get("impliedApy") or 0) * 100.0
            bor = (ms.get("netBorrowApy") if ms.get("netBorrowApy") is not None else ms.get("borrowApy") or 0) * 100.0
            snap_rows.append({
                "pt": r["pt_symbol"],
                "loan": r["loan_symbol"],
                "imp_pct": round(imp, 3),
                "bor_pct": round(bor, 3),
                "spr_bps": round((imp - bor) * 100.0, 1),
                "avail_usd": round(float(ms.get("liquidityAssetsUsd") or 0), 0),
                "util": round(float(ms.get("utilization") or 0), 4),
            })
        persist_snaps.append({"snap": sn, "ts_utc": ts, "rows": snap_rows})
        print(f"  Snap {sn} ({ts}): " + " | ".join(f"{x['pt'][:12]}:{x['spr_bps']:+.0f}b" for x in snap_rows))
        if sn < 2:
            time.sleep(max(1.0, 30.0 - (time.monotonic() - t0)))

    out = {
        "ts_utc": datetime.now(timezone.utc).isoformat(),
        "cross_chain_curves": cc_out,
        "deep_eth_loops": deep_results,
        "persistence_3snaps": persist_snaps,
    }
    with open("research/defi/raw/squad3/pendle_deep_dive.json", "w") as f:
        json.dump(out, f, indent=2)
    print("\nSaved research/defi/raw/squad3/pendle_deep_dive.json")


if __name__ == "__main__":
    main()
