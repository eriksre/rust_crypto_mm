#!/usr/bin/env python3
"""
Track 1: Live Synchronized deBridge DLN 6-Chain EVM Shadow Collector (Solving H13).
Read-only public API polling (zero capital, zero private keys).
Polls stats-api.dln.trade/api/Orders/filteredList simultaneously with Hyperliquid allMids
and Binance spot bookTicker every ~12s for ~22.5 min, embedding exact contemporaneous
spot prices inside EVERY live order row + fetching /api/Orders/{oid} for allowedTakerDst,
taker address, and exact fill/unlock timestamps.
"""
import concurrent.futures
import json
import os
import sys
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone

DLN_LIST_URL = "https://stats-api.dln.trade/api/Orders/filteredList"
DLN_ORDER_URL = "https://stats-api.dln.trade/api/Orders/{oid}"
HL_INFO_URL = "https://api.hyperliquid.xyz/info"
BINANCE_TICKER_URL = (
    "https://api.binance.com/api/v3/ticker/bookTicker?symbols="
    + urllib.parse.quote('["ETHUSDT","BTCUSDT","BNBUSDT","AVAXUSDT","POLUSDT","USDCUSDT"]')
)

TARGET_CHAINS = {
    42161: "Arbitrum",
    8453: "Base",
    56: "Bsc",
    137: "Polygon",
    43114: "Avalanche",
    100000022: "HyperEvm",
}
HL_KEYS = ["ETH", "BTC", "BNB", "AVAX", "HYPE", "POL"]

# Live on-chain RPCs + deBridgeGate contracts for globalFixedNativeFee() (selector 0x6280d7e3)
CHAIN_RPC_CFG = {
    "Arbitrum": {
        "chain_id": 42161,
        "rpcs": ["https://arbitrum-one-rpc.publicnode.com", "https://arb1.arbitrum.io/rpc"],
        "gate": "0x43de2d77bf8027e25dbd179b491e8d64f38398aa",
        "native": "ETH",
    },
    "Base": {
        "chain_id": 8453,
        "rpcs": ["https://base-rpc.publicnode.com", "https://mainnet.base.org"],
        "gate": "0xc1656b63d9eeba6d114f6be19565177893e5bcbf",
        "native": "ETH",
    },
    "Bsc": {
        "chain_id": 56,
        "rpcs": ["https://bsc-rpc.publicnode.com", "https://bsc-dataseed.binance.org"],
        "gate": "0x43de2d77bf8027e25dbd179b491e8d64f38398aa",
        "native": "BNB",
    },
    "Polygon": {
        "chain_id": 137,
        "rpcs": ["https://polygon-bor-rpc.publicnode.com", "https://polygon-rpc.com"],
        "gate": "0x43de2d77bf8027e25dbd179b491e8d64f38398aa",
        "native": "POL",
    },
    "Avalanche": {
        "chain_id": 43114,
        "rpcs": ["https://avalanche-c-chain-rpc.publicnode.com", "https://api.avax.network/ext/bc/C/rpc"],
        "gate": "0x43de2d77bf8027e25dbd179b491e8d64f38398aa",
        "native": "AVAX",
    },
    "HyperEvm": {
        "chain_id": 100000022,
        "rpcs": ["https://rpc.hyperliquid.xyz/evm", "https://rpc.purroofgroup.com"],
        "gate": "0x43de2d77bf8027e25dbd179b491e8d64f38398aa",
        "native": "HYPE",
    },
}

OUT_DIR = "research/defi/shadow_eval/raw"
POLLS_PATH = os.path.join(OUT_DIR, "dln_shadow_polls.jsonl")
LIVE_ORDERS_PATH = os.path.join(OUT_DIR, "dln_shadow_orders_live.jsonl")
BASELINE_ORDERS_PATH = os.path.join(OUT_DIR, "dln_shadow_orders_baseline.jsonl")
FEES_PATH = os.path.join(OUT_DIR, "dln_onchain_fees.json")
META_PATH = os.path.join(OUT_DIR, "dln_shadow_meta.json")


def http_json(url: str, payload=None, timeout: float = 15.0):
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"User-Agent": "rust-crypto-mm-shadow-eval/1.0"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers)
    t0 = time.monotonic()
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        body = json.loads(resp.read().decode("utf-8"))
    return body, round((time.monotonic() - t0) * 1000.0, 2)


def parse_float_strict(val):
    if val is None or val == "":
        return None
    try:
        f = float(val)
        return f if f == f else None
    except (ValueError, TypeError):
        return None


def fetch_hl_mids():
    body, lat_ms = http_json(HL_INFO_URL, {"type": "allMids"}, timeout=10.0)
    mids = {k: parse_float_strict(body.get(k)) for k in HL_KEYS}
    return mids, lat_ms


def fetch_binance_tickers():
    body, lat_ms = http_json(BINANCE_TICKER_URL, None, timeout=10.0)
    out = {}
    for row in body:
        sym = row.get("symbol")
        bid = parse_float_strict(row.get("bidPrice"))
        ask = parse_float_strict(row.get("askPrice"))
        if sym and bid is not None and ask is not None:
            out[sym] = {
                "bid": bid,
                "ask": ask,
                "mid": round((bid + ask) / 2.0, 8),
                "spread_bps": round((ask - bid) / ((bid + ask) / 2.0) * 1e4, 3),
            }
    return out, lat_ms


def fetch_dln_list(take: int = 100, chain_filter: bool = False):
    payload = {"skip": 0, "take": take}
    if chain_filter:
        cids = list(TARGET_CHAINS.keys())
        payload["giveChainIds"] = cids
        payload["takeChainIds"] = cids
    return http_json(DLN_LIST_URL, payload, timeout=25.0)


def fetch_dln_detail(oid: str):
    return http_json(DLN_ORDER_URL.format(oid=oid), None, timeout=12.0)


def extract_str(obj):
    if isinstance(obj, dict):
        return obj.get("stringValue")
    return obj


def summarize_order(o: dict, det: dict | None):
    g = o.get("giveOfferWithMetadata") or {}
    t = o.get("takeOfferWithMetadata") or {}
    g_ch = (g.get("chainId") or {}).get("bigIntegerValue")
    t_ch = (t.get("chainId") or {}).get("bigIntegerValue")
    g_meta = g.get("metadata") or {}
    t_meta = t.get("metadata") or {}
    g_dec = g_meta.get("decimals") if g_meta.get("decimals") is not None else g.get("decimals")
    t_dec = t_meta.get("decimals") if t_meta.get("decimals") is not None else t.get("decimals")
    g_amt_raw = extract_str(g.get("amount"))
    t_amt_raw = extract_str(t.get("amount"))
    g_amt = int(g_amt_raw) / (10 ** g_dec) if (g_amt_raw and g_dec is not None) else None
    t_amt = int(t_amt_raw) / (10 ** t_dec) if (t_amt_raw and t_dec is not None) else None

    rec = {
        "order_id": extract_str(o.get("orderId")),
        "creation_ts": o.get("creationTimestamp"),
        "state": (det.get("state") if det else o.get("state")),
        "external_call_state": (det.get("externalCallState") if det else o.get("externalCallState")),
        "give_chain_id": g_ch,
        "give_chain": TARGET_CHAINS.get(g_ch),
        "give_token_addr": (extract_str(g.get("tokenAddress")) or "").lower(),
        "give_symbol": g_meta.get("symbol") or g.get("symbol"),
        "give_decimals": g_dec,
        "give_amount_raw": g_amt_raw,
        "give_amount": g_amt,
        "take_chain_id": t_ch,
        "take_chain": TARGET_CHAINS.get(t_ch),
        "take_token_addr": (extract_str(t.get("tokenAddress")) or "").lower(),
        "take_symbol": t_meta.get("symbol") or t.get("symbol"),
        "take_decimals": t_dec,
        "take_amount_raw": t_amt_raw,
        "take_amount": t_amt,
        "fix_fee_raw": extract_str((det or o).get("fixFee")),
        "final_percent_fee_raw": extract_str((det or o).get("finalPercentFee")),
        "affiliate_fee_raw": extract_str((det or o).get("affiliateFee")),
        "unlock_authority_dst": extract_str((det or o).get("unlockAuthorityDst")),
        "has_preswap": bool((det or o).get("preswapData")),
    }
    if det:
        # Check BOTH top-level and orderStruct (handles both API schemas cleanly!)
        os_dict = det.get("orderStruct") or {}
        allowed = extract_str(det.get("allowedTakerDst")) or extract_str(os_dict.get("allowedTakerDst"))
        rec["allowed_taker_dst"] = allowed.lower() if isinstance(allowed, str) and allowed else None
        taker = extract_str(det.get("taker"))
        rec["taker"] = taker.lower() if isinstance(taker, str) and taker else None
        rec["actual_fulfill_amount_raw"] = extract_str(det.get("actualFulfillAmount"))
        rec["referral_code"] = det.get("referralCode")
        c_meta = det.get("createdSrcEventMetadata") or {}
        f_meta = det.get("fulfilledDstEventMetadata") or {}
        su_info = det.get("sentUnlockDstEventInfo") or det.get("sentUnlockDstEventMetadata") or {}
        cu_info = det.get("claimedUnlockSrcEventInfo") or det.get("claimedUnlockSrcEventMetadata") or {}
        rec["created_block_ts"] = c_meta.get("blockTimeStamp")
        rec["created_block_num"] = c_meta.get("blockNumber")
        rec["created_tx_hash"] = extract_str(c_meta.get("transactionHash"))
        rec["fulfilled_block_ts"] = f_meta.get("blockTimeStamp")
        rec["fulfilled_block_num"] = f_meta.get("blockNumber")
        rec["fulfilled_tx_hash"] = extract_str(f_meta.get("transactionHash"))
        rec["fulfilled_initiator"] = (extract_str(f_meta.get("initiator")) or "").lower() or None
        rec["sent_unlock_ts"] = su_info.get("blockTimeStamp")
        rec["claimed_unlock_ts"] = cu_info.get("blockTimeStamp")
        rec["detail_fetched"] = True
    else:
        rec["detail_fetched"] = False
    return rec


def fetch_onchain_fees():
    # globalFixedNativeFee() selector = 0x6280d7e3
    results = {"utc": datetime.now(timezone.utc).isoformat(), "chains": {}}
    for name, cfg in CHAIN_RPC_CFG.items():
        chain_res = {"chain_id": cfg["chain_id"], "gate": cfg["gate"], "native": cfg["native"]}
        for rpc in cfg["rpcs"]:
            try:
                r1, _ = http_json(
                    rpc,
                    {
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "eth_call",
                        "params": [{"to": cfg["gate"], "data": "0x6280d7e3"}, "latest"],
                    },
                    timeout=10.0,
                )
                r2, _ = http_json(
                    rpc,
                    {"jsonrpc": "2.0", "id": 2, "method": "eth_gasPrice", "params": []},
                    timeout=10.0,
                )
                r3, _ = http_json(
                    rpc,
                    {"jsonrpc": "2.0", "id": 3, "method": "eth_getBlockByNumber", "params": ["latest", False]},
                    timeout=10.0,
                )
                if "result" in r1 and r1["result"] and r1["result"] != "0x":
                    fee_wei = int(r1["result"], 16)
                    gas_wei = int(r2["result"], 16) if r2.get("result") else None
                    blk = r3.get("result") or {}
                    base_fee_wei = int(blk["baseFeePerGas"], 16) if blk.get("baseFeePerGas") else None
                    chain_res.update(
                        {
                            "rpc_used": rpc,
                            "global_fixed_native_fee_wei": fee_wei,
                            "global_fixed_native_fee_native": fee_wei / 1e18,
                            "gas_price_wei": gas_wei,
                            "base_fee_wei": base_fee_wei,
                            "block_number": int(blk["number"], 16) if blk.get("number") else None,
                        }
                    )
                    break
            except Exception as e:
                chain_res["last_error"] = f"{rpc}: {str(e)[:100]}"
        results["chains"][name] = chain_res
    return results


def main():
    duration_s = float(sys.argv[1]) if len(sys.argv) > 1 else 1350.0
    interval_s = float(sys.argv[2]) if len(sys.argv) > 2 else 12.0
    os.makedirs(OUT_DIR, exist_ok=True)

    for p in (POLLS_PATH, LIVE_ORDERS_PATH, BASELINE_ORDERS_PATH):
        if os.path.exists(p):
            os.remove(p)

    start_utc = datetime.now(timezone.utc).isoformat()
    start_epoch = time.time()
    start_mono = time.monotonic()
    print(f"[dln] Starting synchronized 6-chain shadow capture: duration={duration_s}s, interval={interval_s}s, utc={start_utc}", flush=True)

    # 1. Live on-chain globalFixedNativeFee() + gas prices across all 6 EVM chains
    fees_start = fetch_onchain_fees()
    print("[dln] Live on-chain gate fees fetched:", {k: v.get("global_fixed_native_fee_native") for k, v in fees_start["chains"].items()}, flush=True)
    with open(FEES_PATH, "w", encoding="utf-8") as f:
        json.dump({"start": fees_start}, f, indent=2)

    # 2. One-time baseline pull of recent 6-chain EVM->EVM orders (for large-N allowedTakerDst & HHI stats; strictly tagged pre-window!)
    baseline_orders = {}
    try:
        fl_base, base_ms = fetch_dln_list(take=100, chain_filter=True)
        base_list = fl_base.get("orders", [])
        print(f"[dln] Baseline 6-chain filteredList returned {len(base_list)} orders in {base_ms}ms", flush=True)
        # Fetch details for all 100 baseline orders concurrently (bounded concurrency=6)
        hl_base_mids, _ = fetch_hl_mids()
        bn_base_ticks, _ = fetch_binance_tickers()
        with concurrent.futures.ThreadPoolExecutor(max_workers=6) as ex:
            futs = {ex.submit(fetch_dln_detail, extract_str(o["orderId"])): o for o in base_list}
            for fut in concurrent.futures.as_completed(futs):
                o = futs[fut]
                oid = extract_str(o["orderId"])
                try:
                    det, _ = fut.result()
                except Exception:
                    det = None
                rec = summarize_order(o, det)
                rec["is_baseline"] = True
                rec["snapshot_hl_mids_at_pull"] = hl_base_mids
                rec["snapshot_binance_at_pull"] = bn_base_ticks
                baseline_orders[oid] = rec
        with open(BASELINE_ORDERS_PATH, "w", encoding="utf-8") as bf:
            for rec in sorted(baseline_orders.values(), key=lambda x: x.get("creation_ts") or 0):
                bf.write(json.dumps(rec, separators=(",", ":")) + "\n")
        print(f"[dln] Saved {len(baseline_orders)} baseline 6-chain orders with full details", flush=True)
    except Exception as e:
        print(f"[dln] Baseline pull warning: {e}", flush=True)

    # Reset live window start right AFTER baseline pull so EVERY live order has true contemporaneous prices!
    live_window_start_utc = datetime.now(timezone.utc).isoformat()
    live_window_start_epoch = time.time()
    live_window_start_mono = time.monotonic()

    seen_live_orders = {}  # oid -> order record
    detail_refresh_counts = {}
    poll_idx = 0
    total_errors = 0

    with open(POLLS_PATH, "a", encoding="utf-8") as pf:
        while True:
            elapsed = time.monotonic() - live_window_start_mono
            if elapsed >= duration_s and poll_idx >= 90:
                break
            loop_t0 = time.monotonic()
            poll_utc = datetime.now(timezone.utc).isoformat()
            poll_epoch = time.time()
            poll_mono_ns = time.monotonic_ns()

            hl_mids = None
            bn_ticks = None
            dln_orders = None
            poll_errors = {}
            hl_ms = bn_ms = dln_ms = None

            with concurrent.futures.ThreadPoolExecutor(max_workers=4) as ex:
                f_hl = ex.submit(fetch_hl_mids)
                f_bn = ex.submit(fetch_binance_tickers)
                f_dln = ex.submit(fetch_dln_list, 100, False)

                try:
                    hl_mids, hl_ms = f_hl.result()
                except Exception as e:
                    poll_errors["hl"] = str(e)[:120]
                    total_errors += 1
                try:
                    bn_ticks, bn_ms = f_bn.result()
                except Exception as e:
                    poll_errors["binance"] = str(e)[:120]
                    total_errors += 1
                try:
                    dln_res, dln_ms = f_dln.result()
                    dln_orders = dln_res.get("orders", [])
                except Exception as e:
                    poll_errors["dln"] = str(e)[:120]
                    total_errors += 1

            new_live_oids = []
            if dln_orders:
                for o in dln_orders:
                    g_ch = ((o.get("giveOfferWithMetadata") or {}).get("chainId") or {}).get("bigIntegerValue")
                    t_ch = ((o.get("takeOfferWithMetadata") or {}).get("chainId") or {}).get("bigIntegerValue")
                    if g_ch not in TARGET_CHAINS or t_ch not in TARGET_CHAINS:
                        continue
                    oid = extract_str(o.get("orderId"))
                    cts = o.get("creationTimestamp") or 0
                    # Strict live-window criterion: created after live_window_start_epoch - 15s (and not in baseline)
                    if oid in seen_live_orders:
                        # Update state if changed
                        if o.get("state") != seen_live_orders[oid].get("state"):
                            seen_live_orders[oid]["state"] = o.get("state")
                        continue
                    if cts < (live_window_start_epoch - 15) and oid in baseline_orders:
                        continue
                    if cts < (live_window_start_epoch - 20):
                        continue

                    # Brand new live-window 6-chain EVM order! Fetch detail immediately.
                    det = None
                    try:
                        det, _ = fetch_dln_detail(oid)
                    except Exception as e:
                        poll_errors[f"det_{oid[:10]}"] = str(e)[:80]
                    rec = summarize_order(o, det)
                    rec["is_live_window"] = True
                    rec["first_seen_poll_idx"] = poll_idx
                    rec["first_seen_utc"] = poll_utc
                    rec["first_seen_epoch"] = round(poll_epoch, 3)
                    rec["discovery_lag_s"] = round(poll_epoch - cts, 2) if cts else None
                    # Embed EXACT contemporaneous spot prices inside EVERY order row!
                    rec["contemporaneous_hl_mids"] = hl_mids
                    rec["contemporaneous_binance"] = bn_ticks
                    seen_live_orders[oid] = rec
                    detail_refresh_counts[oid] = 0
                    new_live_oids.append(oid)

            # Periodically refresh live orders that don't yet have fulfilled_block_ts or claimed_unlock_ts
            to_refresh = [
                oid
                for oid, rec in seen_live_orders.items()
                if (rec.get("fulfilled_block_ts") is None or rec.get("claimed_unlock_ts") is None or not rec.get("detail_fetched"))
                and detail_refresh_counts.get(oid, 0) < 5
                and (poll_epoch - rec.get("first_seen_epoch", poll_epoch)) >= 15.0
            ][:4]
            for oid in to_refresh:
                try:
                    det, _ = fetch_dln_detail(oid)
                    detail_refresh_counts[oid] = detail_refresh_counts.get(oid, 0) + 1
                    updated = summarize_order(det, det)
                    # Preserve original contemporaneous prices & discovery metadata!
                    orig = seen_live_orders[oid]
                    for k in (
                        "is_live_window",
                        "first_seen_poll_idx",
                        "first_seen_utc",
                        "first_seen_epoch",
                        "discovery_lag_s",
                        "contemporaneous_hl_mids",
                        "contemporaneous_binance",
                    ):
                        updated[k] = orig[k]
                    seen_live_orders[oid] = updated
                except Exception:
                    detail_refresh_counts[oid] = detail_refresh_counts.get(oid, 0) + 1

            poll_row = {
                "poll_idx": poll_idx,
                "utc": poll_utc,
                "epoch_s": round(poll_epoch, 3),
                "mono_ns": poll_mono_ns,
                "hl_ms": hl_ms,
                "bn_ms": bn_ms,
                "dln_ms": dln_ms,
                "hl_mids": hl_mids,
                "binance": bn_ticks,
                "dln_batch_len": len(dln_orders) if dln_orders is not None else None,
                "new_live_6chain_oids": new_live_oids,
                "total_live_6chain_seen": len(seen_live_orders),
                "errors": poll_errors,
            }
            pf.write(json.dumps(poll_row, separators=(",", ":")) + "\n")
            pf.flush()

            # Rewrite live orders snapshot periodically so partial state is always on disk
            if new_live_oids or poll_idx % 10 == 0:
                with open(LIVE_ORDERS_PATH, "w", encoding="utf-8") as lf:
                    for rec in sorted(seen_live_orders.values(), key=lambda x: x.get("creation_ts") or 0):
                        lf.write(json.dumps(rec, separators=(",", ":")) + "\n")

            if poll_idx % 10 == 0 or new_live_oids:
                print(
                    f"[dln] poll={poll_idx:03d} elapsed={elapsed:6.1f}s dln={dln_ms}ms hl={hl_ms}ms bn={bn_ms}ms live_6ch={len(seen_live_orders)} (+{len(new_live_oids)} new) errs={len(poll_errors)}",
                    flush=True,
                )

            poll_idx += 1
            if (time.monotonic() - live_window_start_mono) >= duration_s and poll_idx >= 90:
                break
            sleep_s = max(0.5, interval_s - (time.monotonic() - loop_t0))
            time.sleep(sleep_s)

    # Final sweep of all live orders to capture final Fulfilled / ClaimedUnlock timestamps
    print(f"[dln] Final detail refresh for {len(seen_live_orders)} live orders...", flush=True)
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as ex:
        futs = {ex.submit(fetch_dln_detail, oid): oid for oid in seen_live_orders}
        for fut in concurrent.futures.as_completed(futs):
            oid = futs[fut]
            try:
                det, _ = fut.result()
                updated = summarize_order(det, det)
                orig = seen_live_orders[oid]
                for k in (
                    "is_live_window",
                    "first_seen_poll_idx",
                    "first_seen_utc",
                    "first_seen_epoch",
                    "discovery_lag_s",
                    "contemporaneous_hl_mids",
                    "contemporaneous_binance",
                ):
                    updated[k] = orig[k]
                seen_live_orders[oid] = updated
            except Exception:
                pass

    with open(LIVE_ORDERS_PATH, "w", encoding="utf-8") as lf:
        for rec in sorted(seen_live_orders.values(), key=lambda x: x.get("creation_ts") or 0):
            lf.write(json.dumps(rec, separators=(",", ":")) + "\n")

    fees_end = fetch_onchain_fees()
    with open(FEES_PATH, "w", encoding="utf-8") as f:
        json.dump({"start": fees_start, "end": fees_end}, f, indent=2)

    meta_doc = {
        "script_start_utc": start_utc,
        "live_window_start_utc": live_window_start_utc,
        "live_window_start_epoch": live_window_start_epoch,
        "end_utc": datetime.now(timezone.utc).isoformat(),
        "end_epoch": time.time(),
        "actual_live_duration_s": round(time.monotonic() - live_window_start_mono, 2),
        "polls_captured": poll_idx,
        "live_6chain_orders_captured": len(seen_live_orders),
        "baseline_6chain_orders_captured": len(baseline_orders),
        "total_poll_errors": total_errors,
    }
    with open(META_PATH, "w", encoding="utf-8") as f:
        json.dump(meta_doc, f, indent=2)

    print(
        f"[dln] DONE: {poll_idx} polls in {meta_doc['actual_live_duration_s']}s, {len(seen_live_orders)} live 6-chain orders, {len(baseline_orders)} baseline orders",
        flush=True,
    )


if __name__ == "__main__":
    main()
