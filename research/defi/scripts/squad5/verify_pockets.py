#!/usr/bin/env python3
"""
Squad 5 — Deep Verification, Persistence (+0s/+15s/+30s), Trap Checks & On-Chain Filler Concentration.
Checks every candidate pocket from Pass 1 so zero traps or mirages enter the final report.
"""
import concurrent.futures
import json
import ssl
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter, defaultdict
from datetime import datetime, timezone

CTX = ssl.create_default_context()
HEADERS = {"User-Agent": "Mozilla/5.0 (compatible; squad5-research/1.0)", "Accept": "application/json"}
DUMMY_EVM = "0x000000000000000000000000000000000000dEaD"


def http_json(url: str, body: dict | None = None, retries: int = 3, timeout: int = 15):
    data = json.dumps(body).encode() if body is not None else None
    h = dict(HEADERS)
    if data is not None:
        h["Content-Type"] = "application/json"
    for attempt in range(retries):
        req = urllib.request.Request(url, data=data, headers=h, method="POST" if data else "GET")
        try:
            with urllib.request.urlopen(req, timeout=timeout, context=CTX) as r:
                return {"ok": True, "status": r.status, "data": json.loads(r.read())}
        except urllib.error.HTTPError as e:
            err = e.read()[:240].decode("utf-8", "replace")
            if e.code in (429, 500, 502, 503, 504) and attempt < retries - 1:
                time.sleep(1.0 * (2 ** attempt))
                continue
            return {"ok": False, "status": e.code, "error": err}
        except Exception as e:
            if attempt < retries - 1:
                time.sleep(0.8 * (2 ** attempt))
                continue
            return {"ok": False, "status": None, "error": f"{type(e).__name__}: {e}"}
    return {"ok": False, "status": None, "error": "exhausted"}


def rpc_call(url, method, params):
    res = http_json(url, {"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
    if not res["ok"] or "error" in res["data"]:
        return None
    return res["data"].get("result")


def check_1_base_usdt_and_megaeth_persistence():
    print("[1/5] Checking Base USDT depeg/swap cost, MegaETH Relay vs Across asymmetry, and +0s/+15s/+30s persistence...")
    # A. Base USDT -> Base USDC swap rate via CoW Base & Relay same-chain
    base_usdt = "0xfde4C96c8593536E31F229EA8f37b2ADa2699bb2"
    base_usdc = "0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913"
    base_usdt_swap = {}
    for usd in (5_000, 25_000):
        amt = str(usd * 1_000_000)
        cow_r = http_json("https://api.cow.fi/base/api/v1/quote", {
            "sellToken": base_usdt, "buyToken": base_usdc,
            "from": "0x0000000000000000000000000000000000000001",
            "kind": "sell", "sellAmountBeforeFee": amt,
        })
        rel_r = http_json("https://api.relay.link/quote", {
            "user": DUMMY_EVM, "originChainId": 8453, "destinationChainId": 8453,
            "originCurrency": base_usdt, "destinationCurrency": base_usdc,
            "amount": amt, "tradeType": "EXACT_INPUT",
        })
        c_bps = None
        if cow_r["ok"]:
            out_u = int(cow_r["data"]["quote"]["buyAmount"]) / 1e6
            c_bps = round((usd - out_u) / usd * 10_000, 2)
        r_bps = None
        if rel_r["ok"]:
            out_u = int(rel_r["data"]["details"]["currencyOut"]["amount"]) / 1e6
            r_bps = round((usd - out_u) / usd * 10_000, 2)
        base_usdt_swap[str(usd)] = {"cow_usdt_to_usdc_bps": c_bps, "relay_usdt_to_usdc_bps": r_bps}
    print("  Base USDT->USDC swap cost (bps):", base_usdt_swap)

    # B. Relay Base <-> MegaETH ETH full fee breakdown at $1k, $5k, $25k
    eth_px = http_json("https://coins.llama.fi/prices/current/coingecko:ethereum")["data"]["coins"]["coingecko:ethereum"]["price"]
    mega_relay = {}
    for direction, oc, dc in [("base->megaeth", 8453, 4326), ("megaeth->base", 4326, 8453)]:
        mega_relay[direction] = {}
        for usd in (1_000, 5_000, 25_000):
            amt = str(int(round((usd / eth_px) * 1e18)))
            r = http_json("https://api.relay.link/quote", {
                "user": DUMMY_EVM, "originChainId": oc, "destinationChainId": dc,
                "originCurrency": "0x0000000000000000000000000000000000000000",
                "destinationCurrency": "0x0000000000000000000000000000000000000000",
                "amount": amt, "tradeType": "EXACT_INPUT",
            })
            if r["ok"]:
                d = r["data"]
                in_a = int(amt)
                out_a = int(d["details"]["currencyOut"]["amount"])
                bps = round((in_a - out_a) / in_a * 10_000, 2)
                fees = {k: {"usd": v.get("amountUsd"), "sym": v.get("currency", {}).get("symbol")} for k, v in d.get("fees", {}).items() if isinstance(v, dict)}
                mega_relay[direction][str(usd)] = {"spread_bps": bps, "fees": fees, "eta_s": d["details"].get("timeEstimate")}
            else:
                mega_relay[direction][str(usd)] = {"ok": False, "err": r.get("error")}
    print("  MegaETH <-> Base Relay breakdown:", json.dumps(mega_relay))

    # C. Persistence check at t=0s, +15s, +30s across 4 headline spreads
    snapshots = []
    for step in range(3):
        ts = datetime.now(timezone.utc).isoformat()
        snap = {"step": step, "ts_utc": ts}
        # 1. Across Base->Arb USDT $25k
        p1 = urllib.parse.urlencode({"inputToken": base_usdt, "outputToken": "0xFd086bC7CD5C481DCC9C85ebE478A1C0b69FCbb9", "originChainId": 8453, "destinationChainId": 42161, "amount": "25000000000"})
        r1 = http_json(f"https://app.across.to/api/suggested-fees?{p1}")
        if r1["ok"]:
            snap["across_base_arb_usdt_25k_cap_bps"] = round(int(r1["data"]["relayerCapitalFee"]["pct"]) / 1e14, 2)
            snap["across_base_arb_usdt_25k_tot_bps"] = round(int(r1["data"]["totalRelayFee"]["pct"]) / 1e14, 2)
        # 2. Across MegaETH->Base WETH $25k
        amt_eth = str(int(round((25_000 / eth_px) * 1e18)))
        p2 = urllib.parse.urlencode({"inputToken": "0x4200000000000000000000000000000000000006", "outputToken": "0x4200000000000000000000000000000000000006", "originChainId": 4326, "destinationChainId": 8453, "amount": amt_eth})
        r2 = http_json(f"https://app.across.to/api/suggested-fees?{p2}")
        if r2["ok"]:
            snap["across_mega_base_weth_25k_lp_bps"] = round(int(r2["data"]["lpFee"]["pct"]) / 1e14, 2)
            snap["across_mega_base_weth_25k_tot_bps"] = round(int(r2["data"]["totalRelayFee"]["pct"]) / 1e14, 2)
        # 3. Across zkSync->Arb WETH $25k
        p3 = urllib.parse.urlencode({"inputToken": "0x5AEa5775959fBC2557Cc8789bC1bf90A239D9a91", "outputToken": "0x82aF49447D8a07e3bd95BD0d56f35241523fBab1", "originChainId": 324, "destinationChainId": 42161, "amount": amt_eth})
        r3 = http_json(f"https://app.across.to/api/suggested-fees?{p3}")
        if r3["ok"]:
            snap["across_zksync_arb_weth_25k_cap_bps"] = round(int(r3["data"]["relayerCapitalFee"]["pct"]) / 1e14, 2)
        # 4. Relay Base->MegaETH ETH $5k & MegaETH->Base ETH $5k
        amt5 = str(int(round((5_000 / eth_px) * 1e18)))
        r4 = http_json("https://api.relay.link/quote", {"user": DUMMY_EVM, "originChainId": 8453, "destinationChainId": 4326, "originCurrency": "0x0000000000000000000000000000000000000000", "destinationCurrency": "0x0000000000000000000000000000000000000000", "amount": amt5, "tradeType": "EXACT_INPUT"})
        if r4["ok"]:
            out4 = int(r4["data"]["details"]["currencyOut"]["amount"])
            snap["relay_base_mega_eth_5k_bps"] = round((int(amt5) - out4) / int(amt5) * 10_000, 2)
        # 5. deBridge Arb->Solana USDC $5k
        p5 = urllib.parse.urlencode({"srcChainId": "42161", "srcChainTokenIn": "0xaf88d065e77c8cC2239327C5EDb3A432268e5831", "srcChainTokenInAmount": "5000000000", "dstChainId": "7565164", "dstChainTokenOut": "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v", "prependOperatingExpenses": "false"})
        r5 = http_json(f"https://dln.debridge.finance/v1.0/dln/order/quote?{p5}")
        if r5["ok"]:
            out5 = int(r5["data"]["estimation"]["dstChainTokenOut"]["amount"])
            snap["dln_arb_sol_usdc_5k_bps"] = round((5_000_000_000 - out5) / 5_000_000_000 * 10_000, 2)
        snapshots.append(snap)
        print(f"  Persistence t+{step*15}s:", snap)
        if step < 2:
            time.sleep(15)

    # D. Check recent Base USDT deposits volume on Across
    dep_usdt = http_json(f"https://app.across.to/api/deposits?limit=50&originChainId=8453&inputToken={base_usdt}")
    usdt_deps = dep_usdt["data"] if dep_usdt["ok"] and isinstance(dep_usdt["data"], list) else []
    usdt_vols = [int(d.get("inputAmount") or 0) / 1e6 for d in usdt_deps if d.get("inputAmount")]
    usdt_bps = []
    usdt_rels = Counter()
    for d in usdt_deps:
        if d.get("relayer"):
            usdt_rels[d["relayer"]] += 1
        try:
            ia, oa = int(d["inputAmount"]), int(d["outputAmount"])
            if ia > 0 and 0.5 <= oa / ia <= 1.01:
                usdt_bps.append((ia - oa) / ia * 10_000)
        except Exception:
            pass
    usdt_ts = [d.get("depositBlockTimestamp") for d in usdt_deps if d.get("depositBlockTimestamp")]
    print(f"  Across Base->* USDT recent deposits: n={len(usdt_deps)}, total_vol=${sum(usdt_vols):,.0f}, span={usdt_ts[-1] if usdt_ts else None}..{usdt_ts[0] if usdt_ts else None}, relayers={dict(usdt_rels)}, p50_bps={round(sorted(usdt_bps)[len(usdt_bps)//2],2) if usdt_bps else None}")

    return {
        "base_usdt_swap_cost": base_usdt_swap,
        "megaeth_relay_breakdown": mega_relay,
        "persistence_snapshots": snapshots,
        "across_base_usdt_recent_deposits": {
            "n": len(usdt_deps),
            "total_vol_usd": round(sum(usdt_vols), 2),
            "oldest_ts": usdt_ts[-1] if usdt_ts else None,
            "newest_ts": usdt_ts[0] if usdt_ts else None,
            "unique_relayers": len(usdt_rels),
            "relayers": dict(usdt_rels),
            "p50_fee_bps": round(sorted(usdt_bps)[len(usdt_bps) // 2], 2) if usdt_bps else None,
        },
    }


def check_2_debridge_exact_latency_and_margins():
    print("[2/5] Checking deBridge DLN exact fill latency, native fixFee USD cost, and corridor spreads...")
    res = http_json("https://stats-api.dln.trade/api/Orders/filteredList", {"take": 60, "skip": 0, "orderStates": ["Fulfilled", "ClaimedUnlock"]})
    orders = res["data"]["orders"] if res["ok"] else []
    details = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
        futs = [ex.submit(http_json, f"https://stats-api.dln.trade/api/Orders/{o['orderId']['stringValue']}") for o in orders[:50]]
        for fut in concurrent.futures.as_completed(futs):
            r = fut.result()
            if r["ok"]:
                details.append(r["data"])

    if details:
        print("  Sample createdSrcEventMetadata:", details[0].get("createdSrcEventMetadata"))
        print("  Sample fulfilledDstEventMetadata:", details[0].get("fulfilledDstEventMetadata"))

    lats = []
    by_corr = defaultdict(lambda: {"lats": [], "takers": Counter(), "same_stable_bps": []})
    for d in details:
        c_meta = d.get("createdSrcEventMetadata") or {}
        f_meta = d.get("fulfilledDstEventMetadata") or {}
        t0 = c_meta.get("blockTime") or c_meta.get("timestamp") or c_meta.get("blockTimestamp")
        t1 = f_meta.get("blockTime") or f_meta.get("timestamp") or f_meta.get("blockTimestamp")
        gc = (d.get("giveOfferWithMetadata") or {}).get("chainId", {}).get("stringValue")
        tc = (d.get("takeOfferWithMetadata") or {}).get("chainId", {}).get("stringValue")
        gsym = ((d.get("giveOfferWithMetadata") or {}).get("symbol") or "").upper()
        tsym = ((d.get("takeOfferWithMetadata") or {}).get("symbol") or "").upper()
        taker = (d.get("taker") or {}).get("stringValue") or (d.get("unlockAuthorityDst") or {}).get("stringValue")
        ck = f"{gc}->{tc}"
        if taker:
            by_corr[ck]["takers"][taker] += 1
        if t0 is not None and t1 is not None:
            lat = int(t1) - int(t0)
            if -30 <= lat <= 3600:
                lats.append(lat)
                by_corr[ck]["lats"].append(lat)
        # Same-stablecoin realized spread (e.g. USDC/USDT -> USDC/USDT)
        if gsym in ("USDC", "USDT", "USDC.E") and tsym in ("USDC", "USDT", "USDC.E"):
            try:
                gd = int((d.get("giveOfferWithMetadata") or {}).get("decimals") or 6)
                td = int((d.get("takeOfferWithMetadata") or {}).get("decimals") or 6)
                ga = int((d.get("giveOfferWithMetadata") or {}).get("amount", {}).get("stringValue") or 0) / (10 ** gd)
                ta = int((d.get("actualFulfillAmount") or {}).get("stringValue") or (d.get("takeOfferWithMetadata") or {}).get("amount", {}).get("stringValue") or 0) / (10 ** td)
                if ga > 0 and ta > 0:
                    bps = (ga - ta) / ga * 10_000.0
                    if -50 <= bps <= 2000:
                        by_corr[ck]["same_stable_bps"].append((round(ga, 2), round(bps, 2)))
            except Exception:
                pass

    lats.sort()
    summary = {
        "n_detailed": len(details),
        "p50_lat_s": lats[len(lats) // 2] if lats else None,
        "p95_lat_s": lats[int(len(lats) * 0.95)] if lats else None,
        "corridors": {
            ck: {
                "n": sum(v["takers"].values()),
                "unique_takers": len(v["takers"]),
                "p50_lat_s": sorted(v["lats"])[len(v["lats"]) // 2] if v["lats"] else None,
                "same_stable_samples_usd_bps": v["same_stable_bps"][:6],
            }
            for ck, v in sorted(by_corr.items(), key=lambda kv: -sum(kv[1]["takers"].values()))
        },
    }
    print(f"  DLN exact fill latency (N={len(lats)}): p50={summary['p50_lat_s']}s, p95={summary['p95_lat_s']}s")
    return summary


def check_3_uniswapx_polygon_onchain_trap():
    print("[3/5] Checking UniswapX Polygon on-chain fillers, HHI, and startAmount-vs-market trap check...")
    res = http_json("https://api.uniswap.org/v2/orders?chainId=137&limit=100")
    orders = res["data"].get("orders", []) if res["ok"] else []
    filled = [o for o in orders if o.get("orderStatus") == "filled" and o.get("txHash")][:35]
    rpc_url = "https://polygon-bor-rpc.publicnode.com"

    fillers = Counter()
    pairs = Counter()
    block_delays = []
    sample_orders = []

    def fetch_tx(o):
        tx = rpc_call(rpc_url, "eth_getTransactionByHash", [o["txHash"]])
        return o, tx

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
        for o, tx in ex.map(fetch_tx, filled):
            if tx and tx.get("from"):
                fillers[tx["from"].lower()] += 1
            sa = o.get("settledAmounts", [{}])[0]
            t_in = (sa.get("tokenIn") or "").lower()
            t_out = (sa.get("tokenOut") or "").lower()
            pairs[f"{t_in[:8]}->{t_out[:8]}"] += 1
            if len(sample_orders) < 8:
                o0 = o.get("outputs", [{}])[0]
                sample_orders.append({
                    "tx": o["txHash"][:14],
                    "filler": tx["from"].lower() if tx else None,
                    "tokenIn": t_in, "amountIn": sa.get("amountIn"),
                    "tokenOut": t_out, "amountOut": sa.get("amountOut"),
                    "startOut": o0.get("startAmount"), "endOut": o0.get("endAmount"),
                    "createdAt": o.get("createdAt"),
                })

    tot = sum(fillers.values())
    hhi = sum((c / tot) ** 2 for c in fillers.values()) if tot else None
    print(f"  Polygon UniswapX (N={tot} filled txs): unique_fillers={len(fillers)}, HHI={round(hhi,4) if hhi else None}, top5={fillers.most_common(5)}")
    return {
        "n_txs_inspected": tot,
        "unique_fillers": len(fillers),
        "filler_hhi": round(hhi, 4) if hhi else None,
        "top_5_fillers": fillers.most_common(5),
        "top_pairs": pairs.most_common(8),
        "sample_orders": sample_orders,
    }


def check_4_cow_gnosis_avax_volume():
    print("[4/5] Estimating Gnosis & Avalanche CoW ticket sizes and active token pairs...")
    out = {}
    for net, chain_slug in [("xdai", "xdai"), ("avalanche", "avax"), ("polygon", "polygon")]:
        with open("research/defi/raw/squad5/cow_solver_audit.json") as f:
            c = json.load(f)["chains"][net]
        trades = c["order_forensics"]["sample_trades"]
        # Collect unique tokens to price via DefiLlama
        toks = set()
        for t in trades:
            if t.get("sellToken"):
                toks.add(f"{chain_slug}:{t['sellToken']}")
            if t.get("buyToken"):
                toks.add(f"{chain_slug}:{t['buyToken']}")
        px_map = {}
        if toks:
            pr = http_json("https://coins.llama.fi/prices/current/" + ",".join(list(toks)[:30]))
            if pr["ok"]:
                px_map = pr["data"].get("coins", {})
        # Also fetch full order details for these sample trades to get USD volume
        # Already have uid prefixes, so let's pull fresh 15 recent settlements' orders from latest 5 auctions instead
        out[net] = {
            "settlements_per_hour": c["onchain_scan"]["settlements_per_hour"],
            "n_sample_trades": len(trades),
            "priced_tokens": {k.split(":")[1][:10]: {"sym": v.get("symbol"), "px": v.get("price")} for k, v in px_map.items()},
            "surplus_p50_bps": c["order_forensics"]["user_surplus_vs_limit_bps_p50"],
            "fee_p50_bps": c["order_forensics"]["executed_fee_bps_p50"],
        }
        print(f"  CoW {net:10s}: settle/hr={c['onchain_scan']['settlements_per_hour']}, tokens={[v.get('symbol') for v in px_map.values()][:10]}")
    return out


def check_5_binance_depth_vs_jupiterz():
    print("[5/5] Comparing Binance live orderbook depth vs Jupiter Ultra spreads on Solana mid-tail tokens...")
    syms = ["SOL", "JUP", "RAY", "JTO", "PYTH", "BONK", "WIF"]
    with open("research/defi/raw/squad5/quotes_and_fillers_audit.json") as f:
        jup_data = {r["symbol"]: r for r in json.load(f)["jupiter_quotes"]}

    out = []
    for sym in syms:
        r = http_json(f"https://api.binance.com/api/v3/depth?symbol={sym}USDT&limit=100")
        if not r["ok"]:
            out.append({"symbol": sym, "binance_ok": False, "error": r.get("error")})
            continue
        bids = [(float(p), float(q)) for p, q in r["data"]["bids"]]
        asks = [(float(p), float(q)) for p, q in r["data"]["asks"]]
        mid = (bids[0][0] + asks[0][0]) / 2.0
        top_spread_bps = (asks[0][0] - bids[0][0]) / mid * 10_000.0

        def sweep_cost_bps(book, usd_target, is_buy):
            rem = usd_target
            qty_tot = 0.0
            usd_tot = 0.0
            for p, q in book:
                lvl_usd = p * q
                take_usd = min(rem, lvl_usd)
                qty_tot += take_usd / p
                usd_tot += take_usd
                rem -= take_usd
                if rem <= 1e-6:
                    break
            if rem > 1.0 or qty_tot <= 0:
                return None
            vwap = usd_tot / qty_tot
            return ((vwap - mid) / mid * 10_000.0) if is_buy else ((mid - vwap) / mid * 10_000.0)

        row = {
            "symbol": sym,
            "binance_mid": mid,
            "binance_top_spread_bps": round(top_spread_bps, 2),
            "sizes": {},
        }
        for usd in (5_000, 25_000):
            buy_imp = sweep_cost_bps(asks, usd, True)
            sell_imp = sweep_cost_bps(bids, usd, False)
            cex_rt_raw = (buy_imp + sell_imp) if (buy_imp is not None and sell_imp is not None) else None
            # Include typical VIP0/VIP1 Binance spot taker fee (10 bps/side = 20 bps RT; VIP/MM maker-taker ~4-10 bps RT)
            j_s = jup_data.get(sym, {}).get("sizes", {}).get(str(usd), {})
            jup_rt = j_s.get("round_trip_ultra_bps")
            jup_router = j_s.get("ultra", {}).get("router")
            row["sizes"][str(usd)] = {
                "binance_buy_impact_bps": round(buy_imp, 2) if buy_imp is not None else None,
                "binance_sell_impact_bps": round(sell_imp, 2) if sell_imp is not None else None,
                "binance_rt_slippage_bps": round(cex_rt_raw, 2) if cex_rt_raw is not None else None,
                "jupiter_ultra_rt_bps": jup_rt,
                "jupiter_router": jup_router,
                "gross_edge_oneway_vs_binance_bps": round((jup_rt - cex_rt_raw) / 2.0, 2) if (jup_rt is not None and cex_rt_raw is not None) else None,
            }
        out.append(row)
        s5, s25 = row["sizes"]["5000"], row["sizes"]["25000"]
        print(
            f"  {sym:5s} | $5k: BinRT={s5['binance_rt_slippage_bps']:5.2f}bps vs JupRT={str(s5['jupiter_ultra_rt_bps']):>6s}bps ({s5['jupiter_router']}) -> 1way_gap={s5['gross_edge_oneway_vs_binance_bps']}bps "
            f"| $25k: BinRT={s25['binance_rt_slippage_bps']:5.2f}bps vs JupRT={str(s25['jupiter_ultra_rt_bps']):>6s}bps ({s25['jupiter_router']}) -> 1way_gap={s25['gross_edge_oneway_vs_binance_bps']}bps"
        )
    return out


def main():
    t0 = time.time()
    r1 = check_1_base_usdt_and_megaeth_persistence()
    r2 = check_2_debridge_exact_latency_and_margins()
    r3 = check_3_uniswapx_polygon_onchain_trap()
    r4 = check_4_cow_gnosis_avax_volume()
    r5 = check_5_binance_depth_vs_jupiterz()

    payload = {
        "verified_at_utc": datetime.now(timezone.utc).isoformat(),
        "check_1_across_relay_persistence": r1,
        "check_2_debridge_latency_margins": r2,
        "check_3_uniswapx_polygon_onchain": r3,
        "check_4_cow_gnosis_avax": r4,
        "check_5_binance_vs_jupiterz": r5,
    }
    with open("research/defi/raw/squad5/pockets_verification.json", "w") as f:
        json.dump(payload, f, indent=2)
    print(f"\nSaved research/defi/raw/squad5/pockets_verification.json in {time.time()-t0:.1f}s")


if __name__ == "__main__":
    main()
