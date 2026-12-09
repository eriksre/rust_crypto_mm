#!/usr/bin/env python3
"""Wave 2 Verification 04: deBridge DLN contract permissionlessness, unlock math & realized orderflow."""
import json, time, urllib.request, urllib.parse
from datetime import datetime, timezone

def http_json(url: str, payload=None, timeout=15):
    data = json.dumps(payload).encode() if payload is not None else None
    headers = {"User-Agent": "rust-crypto-mm-wave2/1.0"}
    if data is not None: headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode())

def rpc(url, method, params):
    res = http_json(url, {"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
    if "error" in res: raise RuntimeError(str(res["error"]))
    return res["result"]

def main():
    out = {"utc": datetime.now(timezone.utc).isoformat()}

    DLN_DST = "0xE7351Fd770A37282b91D153Ee690B63579D6dd7f"
    DLN_SRC = "0xeF4fB24aD0916217251F553c0596F8Edc630EB66"

    # 1. Verify DlnDestination & DlnSource across EVM chains via RPC eth_getCode
    print("[1] Checking DlnDestination & DlnSource bytecode across EVM chains...")
    chains = {
        "ethereum": "https://ethereum-rpc.publicnode.com",
        "arbitrum": "https://arbitrum-one-rpc.publicnode.com",
        "base": "https://base-rpc.publicnode.com",
        "bsc": "https://bsc-rpc.publicnode.com",
        "polygon": "https://polygon-bor-rpc.publicnode.com",
        "avalanche": "https://avalanche-c-chain-rpc.publicnode.com",
        "hyperevm": "https://rpc.purroofgroup.com",
        "robinhood": "https://rpc.mainnet.chain.robinhood.com",
    }
    contracts = {}
    for ch, url in chains.items():
        try:
            c_dst = rpc(url, "eth_getCode", [DLN_DST, "latest"])
            c_src = rpc(url, "eth_getCode", [DLN_SRC, "latest"])
            contracts[ch] = {
                "dln_dst_len": (len(c_dst) - 2) // 2,
                "dln_src_len": (len(c_src) - 2) // 2,
            }
        except Exception as e:
            contracts[ch] = {"error": str(e)[:100]}
    out["contracts_deployed"] = contracts
    print("  Bytecode check:", contracts)

    # 2. Verify DlnDestination source code & permissionlessness on Ethereum Blockscout
    print("[2] Inspecting DlnDestination proxy/impl source on Blockscout...")
    EIP1967_IMPL = "0x360894a13ba1a3210667c828492db98dca3e2076cc3735a920a3ca505d382bbc"
    try:
        impl_slot = rpc(chains["ethereum"], "eth_getStorageAt", [DLN_DST, EIP1967_IMPL, "latest"])
        impl_addr = "0x" + impl_slot[-40:]
        bs = http_json(f"https://eth.blockscout.com/api/v2/smart-contracts/{impl_addr}")
        src = bs.get("source_code", "") or ""
        # Extract fulfillOrder signature and check for modifiers / allowedTakerDst
        idx = src.find("function fulfillOrder(")
        snippet = src[idx:idx+1800] if idx != -1 else ""
        idx_u = src.find("function sendBatchUnlock(")
        snippet_u = src[idx_u:idx_u+1500] if idx_u != -1 else ""
        out["dln_destination_audit"] = {
            "proxy": DLN_DST,
            "impl": impl_addr,
            "name": bs.get("name"),
            "is_verified": bs.get("is_verified"),
            "fulfillOrder_has_onlyRole": "onlyRole" in snippet,
            "fulfillOrder_has_whenNotPaused": "whenNotPaused" in snippet,
            "fulfillOrder_checks_allowedTakerDst": "allowedTakerDst" in snippet,
            "fulfillOrder_snippet": snippet[:1200],
            "sendBatchUnlock_snippet": snippet_u[:1000],
            "abi_functions": [x.get("name") for x in (bs.get("abi") or []) if x.get("type") == "function"],
        }
        print(f"  DlnDestination impl={impl_addr} ({bs.get('name')}), onlyRole={out['dln_destination_audit']['fulfillOrder_has_onlyRole']}, checks_allowedTakerDst={out['dln_destination_audit']['fulfillOrder_checks_allowedTakerDst']}")
    except Exception as e:
        out["dln_destination_audit_error"] = str(e)[:150]

    # 3. Check deBridge official quote API for live create-tx addresses & cross-asset spreads NOW
    print("[3] Re-checking live deBridge cross-asset quotes...")
    quote_tests = [
        ("Arb:WETH->Opt:WETH $5k", 42161, "0x82aF49447D8a07e3bd95BD0d56f35241523fBab1", str(int(3.45 * 10**18)), 10, "0x4200000000000000000000000000000000000006"),
        ("Arb:USDC->Base:WETH $5k", 42161, "0xaf88d065e77c8cC2239327C5EDb3A432268e5831", str(5000 * 10**6), 8453, "0x4200000000000000000000000000000000000006"),
        ("Base:USDC->HyperEVM:HYPE $5k", 8453, "0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913", str(5000 * 10**6), 100000022, "0x0000000000000000000000000000000000000000"),
        ("Poly:USDC->Avax:AVAX $5k", 137, "0x3c499c542cEF5E3811e1192ce70d8cC03d5c3359", str(5000 * 10**6), 43114, "0x0000000000000000000000000000000000000000"),
        ("Arb:USDC->BSC:USDT $5k", 42161, "0xaf88d065e77c8cC2239327C5EDb3A432268e5831", str(5000 * 10**6), 56, "0x55d398326f99059fF775485246999027B3197955"),
        ("Arb:USDC->Base:USDC $5k", 42161, "0xaf88d065e77c8cC2239327C5EDb3A432268e5831", str(5000 * 10**6), 8453, "0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913"),
    ]
    live_quotes = []
    for label, sc, st, amt, dc, dt in quote_tests:
        try:
            qurl = "https://dln.debridge.finance/v1.0/dln/order/quote?" + urllib.parse.urlencode({
                "srcChainId": sc, "srcChainTokenIn": st, "srcChainTokenInAmount": amt,
                "dstChainId": dc, "dstChainTokenOut": dt, "prependOperatingExpenses": "false",
            })
            q = http_json(qurl, timeout=15)
            est = q.get("estimation", {})
            src_in_usd = float(est.get("srcChainTokenIn", {}).get("approximateUsdValue", 0) or 0)
            dst_out_usd = float(est.get("dstChainTokenOut", {}).get("recommendedApproximateUsdValue", 0) or 0)
            spread_bps = (src_in_usd - dst_out_usd) / src_in_usd * 1e4 if src_in_usd > 0 else 0
            costs = est.get("costsDetails", [])
            live_quotes.append({
                "label": label,
                "src_usd": round(src_in_usd, 2),
                "dst_usd": round(dst_out_usd, 2),
                "taker_spread_bps": round(spread_bps, 2),
                "fixFee": q.get("fixFee"),
                "costs_summary": [{"type": c.get("type"), "bps": c.get("payload", {}).get("feeBps")} for c in costs],
            })
            print(f"  {label}: src=${src_in_usd:.2f} -> dst=${dst_out_usd:.2f}, spread={spread_bps:.2f} bps")
            time.sleep(0.2)
        except Exception as e:
            live_quotes.append({"label": label, "error": str(e)[:120]})
    out["live_quotes"] = live_quotes

    # 4. Realized orderflow distribution from stats-api.dln.trade (100 recent orders + 15 detailed unlock-latency checks!)
    print("[4] Auditing realized DLN orderflow (size, cross-asset %, allowedTakerDst, unlock latency)...")
    try:
        fl = http_json("https://stats-api.dln.trade/api/Orders/filteredList", {
            "skip": 0, "take": 100, "giveChainIds": [], "takeChainIds": []
        }, timeout=15)
        orders = fl.get("orders", [])
        evm_chain_ids = {1, 10, 56, 137, 8453, 42161, 43114, 59144, 4663, 100000022, 146, 143}
        stables = {"USDC", "USDT", "USDC.e", "USDT0", "USD₮0", "DAI", "USDG", "USDe", "USDbC"}

        stats = {
            "total": len(orders),
            "evm_to_evm": 0,
            "cross_asset_all": 0,
            "cross_asset_evm_to_evm": 0,
            "size_buckets": {"lt_100": 0, "100_1k": 0, "1k_10k": 0, "gt_10k": 0},
            "evm_size_buckets": {"lt_100": 0, "100_1k": 0, "1k_10k": 0, "gt_10k": 0},
            "total_usd_vol": 0.0,
            "evm_to_evm_usd_vol": 0.0,
            "cross_asset_evm_usd_vol": 0.0,
            "time_span_sec": 0,
        }
        timestamps = []
        evm_sample_ids = []
        realized_margins = []

        for o in orders:
            g_ch = o.get("giveOfferWithMetadata", {}).get("chainId", {}).get("bigIntegerValue")
            t_ch = o.get("takeOfferWithMetadata", {}).get("chainId", {}).get("bigIntegerValue")
            g_sym = o.get("giveOfferWithMetadata", {}).get("metadata", {}).get("symbol", "")
            t_sym = o.get("takeOfferWithMetadata", {}).get("metadata", {}).get("symbol", "")
            g_usd = float(o.get("giveOfferWithMetadata", {}).get("approximateUsdValue", 0) or 0)
            t_usd = float(o.get("takeOfferWithMetadata", {}).get("approximateUsdValue", 0) or 0)
            ts = o.get("creationTimestamp")
            if ts: timestamps.append(int(ts))

            is_evm = (g_ch in evm_chain_ids) and (t_ch in evm_chain_ids)
            is_both_stable = (g_sym in stables) and (t_sym in stables)
            is_same_asset = (g_sym.upper() == t_sym.upper()) or is_both_stable
            is_cross = not is_same_asset

            stats["total_usd_vol"] += g_usd
            bkt = "lt_100" if g_usd < 100 else ("100_1k" if g_usd < 1000 else ("1k_10k" if g_usd < 10000 else "gt_10k"))
            stats["size_buckets"][bkt] += 1
            if is_cross: stats["cross_asset_all"] += 1
            if is_evm:
                stats["evm_to_evm"] += 1
                stats["evm_to_evm_usd_vol"] += g_usd
                stats["evm_size_buckets"][bkt] += 1
                if is_cross:
                    stats["cross_asset_evm_to_evm"] += 1
                    stats["cross_asset_evm_usd_vol"] += g_usd
                if g_usd >= 200 and len(evm_sample_ids) < 16:
                    evm_sample_ids.append((o["orderId"]["stringValue"], g_ch, t_ch, g_sym, t_sym, g_usd, t_usd, o.get("state")))
                if g_usd > 50 and t_usd > 0:
                    realized_margins.append({
                        "corridor": f"{g_ch}:{g_sym}->{t_ch}:{t_sym}",
                        "give_usd": round(g_usd, 2),
                        "take_usd": round(t_usd, 2),
                        "margin_bps": round((g_usd - t_usd) / g_usd * 1e4, 2),
                        "is_cross": is_cross,
                    })

        if len(timestamps) >= 2:
            stats["time_span_sec"] = max(timestamps) - min(timestamps)
            stats["extrapolated_daily_usd_vol"] = round(stats["total_usd_vol"] * (86400.0 / max(stats["time_span_sec"], 1)), 0)
            stats["extrapolated_daily_evm_usd_vol"] = round(stats["evm_to_evm_usd_vol"] * (86400.0 / max(stats["time_span_sec"], 1)), 0)
        stats["total_usd_vol"] = round(stats["total_usd_vol"], 2)
        stats["evm_to_evm_usd_vol"] = round(stats["evm_to_evm_usd_vol"], 2)
        stats["cross_asset_evm_usd_vol"] = round(stats["cross_asset_evm_usd_vol"], 2)
        out["realized_orderflow_100"] = stats
        out["evm_realized_margins"] = realized_margins[:25]
        print(f"  100 orders in {stats['time_span_sec']}s: total=${stats['total_usd_vol']:,.0f}, EVM->EVM={stats['evm_to_evm']} (${stats['evm_to_evm_usd_vol']:,.0f}), cross-asset EVM={stats['cross_asset_evm_to_evm']} (${stats['cross_asset_evm_usd_vol']:,.0f})")

        # Fetch detailed order records to check allowedTakerDst & unlock settlement time!
        details = []
        for oid, g_ch, t_ch, g_sym, t_sym, g_usd, t_usd, state in evm_sample_ids[:12]:
            try:
                d = http_json(f"https://stats-api.dln.trade/api/Orders/{oid}", timeout=12)
                c_ts = d.get("createdSrcEventMetadata", {}).get("blockTimeStamp")
                f_ts = d.get("fulfilledDstEventMetadata", {}).get("blockTimeStamp")
                su_ts = d.get("sentUnlockDstEventMetadata", {}).get("blockTimeStamp")
                cu_ts = d.get("claimedUnlockSrcEventMetadata", {}).get("blockTimeStamp")
                taker = d.get("fulfilledDstEventMetadata", {}).get("takerAddress", {}).get("stringValue")
                allowed = d.get("orderStruct", {}).get("allowedTakerDst", {}).get("stringValue")
                details.append({
                    "oid": oid[:18], "corridor": f"{g_ch}:{g_sym}->{t_ch}:{t_sym}",
                    "give_usd": round(g_usd, 2), "take_usd": round(t_usd, 2),
                    "margin_bps": round((g_usd - t_usd) / g_usd * 1e4, 2) if g_usd else 0,
                    "state": d.get("state"),
                    "allowedTakerDst": allowed,
                    "taker": taker,
                    "fill_sec": (f_ts - c_ts) if (f_ts and c_ts) else None,
                    "unlock_send_sec": (su_ts - f_ts) if (su_ts and f_ts) else None,
                    "unlock_claim_sec": (cu_ts - f_ts) if (cu_ts and f_ts) else None,
                })
                time.sleep(0.55)
            except Exception as e:
                details.append({"oid": oid[:18], "error": str(e)[:80]})
        out["evm_detailed_orders"] = details
        for dt in details:
            if "state" in dt:
                print(f"    {dt['corridor']} ${dt['give_usd']} margin={dt['margin_bps']}bps fill={dt['fill_sec']}s unlock_claim={dt['unlock_claim_sec']}s allowedTaker={dt['allowedTakerDst']}")
    except Exception as e:
        out["realized_orderflow_error"] = str(e)[:150]

    with open("research/defi/raw/wave2/verify_04_debridge_dln.json", "w") as f:
        json.dump(out, f, indent=2)
    print("Saved research/defi/raw/wave2/verify_04_debridge_dln.json")

if __name__ == "__main__":
    main()
