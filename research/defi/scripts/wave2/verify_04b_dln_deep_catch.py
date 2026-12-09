#!/usr/bin/env python3
"""Wave 2 Verification 04b: Adversarial deep audit of deBridge DLN real orderStruct, PreSwap/AfterSwap, taker margin, and unlock latency."""
import json, time, urllib.request, urllib.parse
from datetime import datetime, timezone

def http_json(url: str, payload=None, timeout=15):
    data = json.dumps(payload).encode() if payload is not None else None
    headers = {"User-Agent": "rust-crypto-mm-wave2/1.0"}
    if data is not None: headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode())

def main():
    out = {"utc": datetime.now(timezone.utc).isoformat()}

    # 1. Inspect FULL quote response for Arb:USDC->Base:WETH and Base:USDC->HyperEVM:HYPE
    # Specifically compare srcChainTokenIn/dstChainTokenOut vs order.giveOffer/takeOffer (if create-tx or estimation shows it)!
    print("[1] Inspecting deBridge quote estimation fields (srcChainTokenOut vs dstChainTokenIn vs dstChainTokenOut)...")
    tests = [
        ("Arb:WETH->Opt:WETH", 42161, "0x82aF49447D8a07e3bd95BD0d56f35241523fBab1", str(int(3.45 * 10**18)), 10, "0x4200000000000000000000000000000000000006"),
        ("Arb:USDC->Base:WETH", 42161, "0xaf88d065e77c8cC2239327C5EDb3A432268e5831", str(5000 * 10**6), 8453, "0x4200000000000000000000000000000000000006"),
        ("Base:USDC->HyperEVM:HYPE", 8453, "0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913", str(5000 * 10**6), 100000022, "0x0000000000000000000000000000000000000000"),
        ("Poly:USDC->Avax:AVAX", 137, "0x3c499c542cEF5E3811e1192ce70d8cC03d5c3359", str(5000 * 10**6), 43114, "0x0000000000000000000000000000000000000000"),
    ]
    quote_decomp = []
    for label, sc, st, amt, dc, dt in tests:
        qurl = "https://dln.debridge.finance/v1.0/dln/order/quote?" + urllib.parse.urlencode({
            "srcChainId": sc, "srcChainTokenIn": st, "srcChainTokenInAmount": amt,
            "dstChainId": dc, "dstChainTokenOut": dt, "prependOperatingExpenses": "false",
        })
        q = http_json(qurl)
        est = q.get("estimation", {})
        # Extract ALL token legs in estimation!
        legs = {}
        for k in ("srcChainTokenIn", "srcChainTokenOut", "dstChainTokenOut"):
            if k in est and est[k]:
                legs[k] = {
                    "symbol": est[k].get("symbol"),
                    "address": est[k].get("address"),
                    "amount": est[k].get("amount"),
                    "recommendedAmount": est[k].get("recommendedAmount"),
                    "usd": est[k].get("approximateUsdValue"),
                    "recommendedUsd": est[k].get("recommendedApproximateUsdValue"),
                }
        quote_decomp.append({
            "label": label,
            "legs": legs,
            "costsDetails": est.get("costsDetails"),
        })
        print(f"  {label}:")
        print(f"    srcIn={legs.get('srcChainTokenIn',{}).get('symbol')} (${legs.get('srcChainTokenIn',{}).get('usd')}) -> srcOut(giveOffer)={legs.get('srcChainTokenOut',{}).get('symbol')} (${legs.get('srcChainTokenOut',{}).get('usd')}) -> dstOut={legs.get('dstChainTokenOut',{}).get('symbol')} (${legs.get('dstChainTokenOut',{}).get('recommendedUsd')})")
        for c in (est.get("costsDetails") or []):
            print(f"      cost: {c.get('type')} tokenOut={c.get('tokenOut')} amtOut={c.get('amountOut')} bps={c.get('payload',{}).get('feeBps')}")
        time.sleep(0.2)
    out["quote_decomposition"] = quote_decomp

    # 2. Inspect ACTUAL live orders in stats-api.dln.trade/api/Orders/filteredList
    print("\n[2] Inspecting ACTUAL live DLN orders (exact schema + giveOffer vs takeOffer)...")
    fl = http_json("https://stats-api.dln.trade/api/Orders/filteredList", {"skip": 0, "take": 100})
    orders = fl.get("orders", [])
    if orders:
        out["sample_order_raw"] = orders[0]
        print("  Sample order keys:", list(orders[0].keys()))
        print("  Sample giveOffer keys:", list(orders[0].get("giveOfferWithMetadata", {}).keys()))
        print("  Sample takeOffer keys:", list(orders[0].get("takeOfferWithMetadata", {}).keys()))

    # Analyze all 100 orders' ACTUAL giveOffer and takeOffer tokens & amounts
    evm_ids = {1, 10, 56, 137, 8453, 42161, 43114, 59144, 4663, 100000022, 146, 143}
    # Fetch live spot prices from coins.llama.fi for accurate USD valuation
    token_pairs = []
    evm_orders = []
    for o in orders:
        g = o.get("giveOfferWithMetadata", {})
        t = o.get("takeOfferWithMetadata", {})
        g_ch = g.get("chainId", {}).get("bigIntegerValue")
        t_ch = t.get("chainId", {}).get("bigIntegerValue")
        g_sym = g.get("metadata", {}).get("symbol", "?")
        t_sym = t.get("metadata", {}).get("symbol", "?")
        g_dec = g.get("metadata", {}).get("decimals", 18)
        t_dec = t.get("metadata", {}).get("decimals", 18)
        g_amt = int(g.get("amount", {}).get("stringValue", "0")) / (10 ** g_dec) if g_dec is not None else 0
        t_amt = int(t.get("amount", {}).get("stringValue", "0")) / (10 ** t_dec) if t_dec is not None else 0
        g_usd = float(g.get("approximateUsdValue", 0) or 0)
        t_usd = float(t.get("approximateUsdValue", 0) or 0)
        token_pairs.append((g_ch, g_sym, round(g_amt, 4), t_ch, t_sym, round(t_amt, 4), o.get("state")))
        if g_ch in evm_ids and t_ch in evm_ids:
            evm_orders.append({
                "oid": o["orderId"]["stringValue"],
                "g_ch": g_ch, "g_sym": g_sym, "g_amt": round(g_amt, 6), "g_usd": g_usd,
                "t_ch": t_ch, "t_sym": t_sym, "t_amt": round(t_amt, 6), "t_usd": t_usd,
                "state": o.get("state"),
                "creation_ts": o.get("creationTimestamp"),
                "ext_call": bool(o.get("externalCallState") and o.get("externalCallState") != "NoExtCall"),
                "externalCallState": o.get("externalCallState"),
            })

    # Count actual give->take symbol pairs across ALL 100 orders
    from collections import Counter
    sym_pairs = Counter(f"{x[1]}->{x[4]}" for x in token_pairs)
    evm_sym_pairs = Counter(f"{x['g_ch']}:{x['g_sym']}->{x['t_ch']}:{x['t_sym']} (ext={x['ext_call']})" for x in evm_orders)
    out["all_100_symbol_pairs_top15"] = sym_pairs.most_common(15)
    out["evm_orders_count"] = len(evm_orders)
    out["evm_symbol_pairs_top15"] = evm_sym_pairs.most_common(15)
    print("  All 100 orders ACTUAL on-chain give->take token pairs:", sym_pairs.most_common(10))
    print("  EVM->EVM orders count:", len(evm_orders), "top pairs:", evm_sym_pairs.most_common(10))

    # Fetch 15 detailed EVM orders (especially ClaimedUnlock ones!) to check REAL taker margin, allowedTakerDst, and unlock settlement latency!
    detailed = []
    # Pick mix of ClaimedUnlock & Fulfilled EVM orders with largest amounts
    evm_orders_sorted = sorted(evm_orders, key=lambda x: (1 if x["state"] == "ClaimedUnlock" else 0, x["g_amt"]), reverse=True)
    for eo in evm_orders_sorted[:15]:
        try:
            d = http_json(f"https://stats-api.dln.trade/api/Orders/{eo['oid']}", timeout=12)
            c_ts = (d.get("createdSrcEventMetadata") or {}).get("blockTimeStamp")
            f_ts = (d.get("fulfilledDstEventMetadata") or {}).get("blockTimeStamp")
            su_ts = (d.get("sentUnlockDstEventMetadata") or {}).get("blockTimeStamp")
            cu_ts = (d.get("claimedUnlockSrcEventMetadata") or {}).get("blockTimeStamp")
            g = d.get("giveOfferWithMetadata", {})
            t = d.get("takeOfferWithMetadata", {})
            g_dec = g.get("metadata", {}).get("decimals", 18)
            t_dec = t.get("metadata", {}).get("decimals", 18)
            g_amt = int(g.get("amount", {}).get("stringValue", "0")) / (10 ** g_dec)
            t_amt = int(t.get("amount", {}).get("stringValue", "0")) / (10 ** t_dec)
            same_stable = g.get("metadata", {}).get("symbol") in ("USDC", "USDT", "USDC.e", "USD₮0", "USDG") and t.get("metadata", {}).get("symbol") in ("USDC", "USDT", "USDC.e", "USD₮0", "USDG")
            same_token = (g.get("metadata", {}).get("symbol") == t.get("metadata", {}).get("symbol")) or same_stable
            margin_bps = round((g_amt - t_amt) / g_amt * 1e4, 2) if (same_token and g_amt > 0) else None
            allowed = ((d.get("orderStruct") or {}).get("allowedTakerDst") or {}).get("stringValue")
            taker = ((d.get("fulfilledDstEventMetadata") or {}).get("takerAddress") or {}).get("stringValue")
            rec = {
                "oid": eo["oid"][:18],
                "corridor": f"{eo['g_ch']}:{eo['g_sym']}({round(g_amt,4)})->{eo['t_ch']}:{eo['t_sym']}({round(t_amt,4)})",
                "state": d.get("state"),
                "ext_call": eo["externalCallState"],
                "same_unit_margin_bps": margin_bps,
                "allowedTakerDst": allowed,
                "taker": taker,
                "fill_sec": (f_ts - c_ts) if (f_ts and c_ts) else None,
                "send_unlock_sec": (su_ts - f_ts) if (su_ts and f_ts) else None,
                "claim_unlock_sec": (cu_ts - f_ts) if (cu_ts and f_ts) else None,
                "fixFee_raw": (d.get("fixFee") or {}).get("stringValue"),
            }
            detailed.append(rec)
            print(f"    {rec['corridor']} | state={rec['state']} | margin={margin_bps}bps | fill={rec['fill_sec']}s | unlock_send={rec['send_unlock_sec']}s | unlock_claim={rec['claim_unlock_sec']}s | allowed={allowed}")
            time.sleep(0.55)
        except Exception as e:
            detailed.append({"oid": eo["oid"][:18], "error": str(e)[:80]})
    out["evm_detailed_15"] = detailed

    with open("research/defi/raw/wave2/verify_04b_dln_deep_catch.json", "w") as f:
        json.dump(out, f, indent=2)
    print("Saved research/defi/raw/wave2/verify_04b_dln_deep_catch.json")

if __name__ == "__main__":
    main()
