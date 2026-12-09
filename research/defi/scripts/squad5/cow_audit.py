#!/usr/bin/env python3
"""
Squad 5 — CoW Protocol Multi-Chain Solver Competition, Order Expiration & Surplus Forensics.
Read-only public RPC + CoW Orderbook API across all 9 live chains:
  mainnet, arbitrum_one, base, polygon, bnb, xdai, avalanche, linea, plasma
"""
import concurrent.futures
import json
import ssl
import time
import urllib.error
import urllib.request
from collections import Counter, defaultdict
from datetime import datetime, timezone

CTX = ssl.create_default_context()
HEADERS = {"User-Agent": "Mozilla/5.0 (compatible; squad5-research/1.0)", "Accept": "application/json"}

SETTLEMENT_CONTRACT = "0x9008d19f58aabd9ed0d60971565aa8510560ab41"
SETTLEMENT_TOPIC = "0x40338ce1a7c49204f0099533b1e9a7ee0a3d261f84974ab7af36105b8c4e9db4"

# Verified working public RPCs + approximate block time (seconds) and safe eth_getLogs chunk size
CHAINS = {
    "mainnet":      {"rpc": "https://ethereum-rpc.publicnode.com",          "block_s": 12.0, "chunk": 4000,  "max_chunks": 10},
    "arbitrum_one": {"rpc": "https://arb1.arbitrum.io/rpc",                 "block_s": 0.25, "chunk": 40000, "max_chunks": 10},
    "base":         {"rpc": "https://base-rpc.publicnode.com",              "block_s": 2.0,  "chunk": 8000,  "max_chunks": 10},
    "polygon":      {"rpc": "https://polygon-bor-rpc.publicnode.com",       "block_s": 2.0,  "chunk": 8000,  "max_chunks": 12},
    "bnb":          {"rpc": "https://bsc-rpc.publicnode.com",               "block_s": 0.75, "chunk": 10000, "max_chunks": 15},
    "xdai":         {"rpc": "https://gnosis-rpc.publicnode.com",            "block_s": 5.0,  "chunk": 15000, "max_chunks": 12},
    "avalanche":    {"rpc": "https://avalanche-c-chain-rpc.publicnode.com", "block_s": 2.0,  "chunk": 15000, "max_chunks": 14},
    "linea":        {"rpc": "https://rpc.linea.build",                      "block_s": 2.0,  "chunk": 20000, "max_chunks": 14},
    "plasma":       {"rpc": "https://rpc.plasma.to",                        "block_s": 1.0,  "chunk": 20000, "max_chunks": 14},
}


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
            err = e.read()[:200].decode("utf-8", "replace")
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


def rpc_call(url: str, method: str, params: list):
    res = http_json(url, {"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
    if not res["ok"]:
        return None, res.get("error")
    d = res["data"]
    if "error" in d:
        return None, str(d["error"])
    return d.get("result"), None


def fetch_settlement_logs(net: str, cfg: dict, target_logs: int = 80):
    head_hex, err = rpc_call(cfg["rpc"], "eth_blockNumber", [])
    if err or not head_hex:
        return {"error": f"blockNumber failed: {err}"}
    head = int(head_hex, 16)
    head_blk, _ = rpc_call(cfg["rpc"], "eth_getBlockByNumber", [head_hex, False])
    head_ts = int(head_blk["timestamp"], 16) if head_blk and "timestamp" in head_blk else None

    logs = []
    cur_to = head
    earliest_from = head
    chunk = cfg["chunk"]
    for _ in range(cfg["max_chunks"]):
        cur_from = max(0, cur_to - chunk + 1)
        res, lerr = rpc_call(cfg["rpc"], "eth_getLogs", [{
            "address": SETTLEMENT_CONTRACT,
            "topics": [SETTLEMENT_TOPIC],
            "fromBlock": hex(cur_from),
            "toBlock": hex(cur_to),
        }])
        if lerr:
            # Shrink chunk if RPC complains about range/limit
            chunk = max(1000, chunk // 3)
            cur_from = max(0, cur_to - chunk + 1)
            res, lerr = rpc_call(cfg["rpc"], "eth_getLogs", [{
                "address": SETTLEMENT_CONTRACT,
                "topics": [SETTLEMENT_TOPIC],
                "fromBlock": hex(cur_from),
                "toBlock": hex(cur_to),
            }])
            if lerr:
                break
        earliest_from = cur_from
        if res:
            logs.extend(res)
        if len(logs) >= target_logs or cur_from == 0:
            break
        cur_to = cur_from - 1

    # Compute exact span in hours via earliest block timestamp
    early_blk, _ = rpc_call(cfg["rpc"], "eth_getBlockByNumber", [hex(earliest_from), False])
    early_ts = int(early_blk["timestamp"], 16) if early_blk and "timestamp" in early_blk else None
    span_hours = ((head_ts - early_ts) / 3600.0) if (head_ts and early_ts and head_ts > early_ts) else ((head - earliest_from) * cfg["block_s"] / 3600.0)

    # Sort logs newest first
    logs.sort(key=lambda x: int(x["blockNumber"], 16), reverse=True)
    return {
        "head_block": head,
        "from_block": earliest_from,
        "span_hours": round(span_hours, 3),
        "n_logs": len(logs),
        "settlements_per_hour": round(len(logs) / span_hours, 2) if span_hours > 0 else None,
        "logs": logs,
    }


def audit_chain(net: str, cfg: dict):
    t0 = time.time()
    log_info = fetch_settlement_logs(net, cfg, target_logs=80)
    if "error" in log_info:
        return {"network": net, "error": log_info["error"]}

    logs = log_info["logs"]
    # On-chain winner distribution across ALL captured logs
    onchain_winners = Counter()
    tx_hashes = []
    seen_tx = set()
    for lg in logs:
        if len(lg.get("topics", [])) >= 2:
            solver = "0x" + lg["topics"][1][-40:].lower()
            onchain_winners[solver] += 1
        txh = lg.get("transactionHash")
        if txh and txh not in seen_tx:
            seen_tx.add(txh)
            tx_hashes.append(txh)

    tot_w = sum(onchain_winners.values())
    onchain_hhi = sum((c / tot_w) ** 2 for c in onchain_winners.values()) if tot_w else None

    # Fetch CoW v2 solver_competition for up to 35 most recent settlement txs
    sample_txs = tx_hashes[:35]
    auctions = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as ex:
        futs = {ex.submit(http_json, f"https://api.cow.fi/{net}/api/v2/solver_competition/by_tx_hash/{tx}"): tx for tx in sample_txs}
        for fut in concurrent.futures.as_completed(futs):
            res = fut.result()
            if res["ok"] and isinstance(res["data"], dict):
                auctions.append(res["data"])

    # Also grab latest if auctions empty
    if not auctions:
        res = http_json(f"https://api.cow.fi/{net}/api/v2/solver_competition/latest")
        if res["ok"] and isinstance(res["data"], dict):
            auctions.append(res["data"])

    sol_counts = []
    unique_bidders = Counter()
    unique_winners_api = Counter()
    monopoly_cnt = 0
    le2_cnt = 0
    le3_cnt = 0
    score_gaps_pct = []
    zero_ref_score_cnt = 0
    orderbook_sizes = []
    cleared_orders_per_auction = []

    # Collect order UIDs from older auctions (to test filled vs expired!)
    candidate_order_uids = []
    cleared_order_uids = []

    auctions.sort(key=lambda a: a.get("auctionId", 0), reverse=True)
    for idx, a in enumerate(auctions):
        sols = a.get("solutions", [])
        n_sol = len(sols)
        sol_counts.append(n_sol)
        if n_sol == 1:
            monopoly_cnt += 1
        if n_sol <= 2:
            le2_cnt += 1
        if n_sol <= 3:
            le3_cnt += 1

        ob = a.get("auction", {}).get("orders", [])
        orderbook_sizes.append(len(ob))

        # Collect some order UIDs from the older half of auctions so we can inspect settlement/expiry outcomes
        if idx >= len(auctions) // 2 and ob:
            candidate_order_uids.extend(ob[:8])

        valid_scores = []
        win_orders_n = 0
        for s in sols:
            addr = (s.get("solverAddress") or "").lower()
            if addr:
                unique_bidders[addr] += 1
            if s.get("isWinner"):
                if addr:
                    unique_winners_api[addr] += 1
                win_orders_n += len(s.get("orders", []))
                for o in s.get("orders", []):
                    if o.get("id"):
                        cleared_order_uids.append(o["id"])
                ref_sc = s.get("referenceScore")
                if ref_sc is None or str(ref_sc) == "0":
                    zero_ref_score_cnt += 1
            try:
                sc_val = int(s.get("score") or 0)
                if sc_val > 0:
                    valid_scores.append((s.get("ranking", 999), sc_val))
            except Exception:
                pass
        cleared_orders_per_auction.append(win_orders_n)
        valid_scores.sort(key=lambda x: (-x[1], x[0]))
        if len(valid_scores) >= 2 and valid_scores[0][1] > 0:
            gap = (valid_scores[0][1] - valid_scores[1][1]) / valid_scores[0][1] * 100.0
            score_gaps_pct.append(gap)

    # Sample up to 35 unique order UIDs from older auctions + 20 cleared orders to inspect status/surplus/fees
    uniq_cand = list(dict.fromkeys(candidate_order_uids))[:35]
    uniq_cleared = list(dict.fromkeys(cleared_order_uids))[:25]

    order_status_counts = Counter()
    order_class_counts = Counter()
    expired_market_or_limit = 0
    surplus_bps_list = []
    fee_bps_list = []

    def inspect_orders(uids):
        out = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=6) as ex:
            futs = [ex.submit(http_json, f"https://api.cow.fi/{net}/api/v1/orders/{u}") for u in uids]
            for fut in concurrent.futures.as_completed(futs):
                r = fut.result()
                if r["ok"] and isinstance(r["data"], dict):
                    out.append(r["data"])
        return out

    cand_details = inspect_orders(uniq_cand)
    for o in cand_details:
        st = o.get("status")
        cl = o.get("class")
        order_status_counts[st] += 1
        order_class_counts[f"{cl}:{st}"] += 1
        if st == "expired" and cl in ("market", "limit"):
            expired_market_or_limit += 1

    cleared_details = inspect_orders(uniq_cleared)
    sample_trades = []
    for o in cleared_details:
        try:
            lim_sell = int(o.get("sellAmount") or 0)
            lim_buy = int(o.get("buyAmount") or 0)
            ex_sell = int(o.get("executedSellAmountBeforeFees") or o.get("executedSellAmount") or 0)
            ex_buy = int(o.get("executedBuyAmount") or 0)
            ex_fee = int(o.get("executedFee") or 0)
            # Compute surplus vs limit price (for sell orders: ex_buy / (lim_buy * ex_sell / lim_sell) - 1)
            surp_bps = None
            if lim_sell > 0 and lim_buy > 0 and ex_sell > 0 and ex_buy > 0:
                if o.get("kind") == "sell":
                    expected_min_buy = lim_buy * (ex_sell / lim_sell)
                    surp_bps = (ex_buy - expected_min_buy) / expected_min_buy * 10_000.0
                else:
                    expected_max_sell = lim_sell * (ex_buy / lim_buy)
                    surp_bps = (expected_max_sell - ex_sell) / expected_max_sell * 10_000.0
                if -500 <= surp_bps <= 5000:
                    surplus_bps_list.append(surp_bps)
            fee_bps = (ex_fee / ex_sell * 10_000.0) if (ex_sell > 0 and ex_fee >= 0 and o.get("executedFeeToken", "").lower() == o.get("sellToken", "").lower()) else None
            if fee_bps is not None and 0 <= fee_bps <= 5000:
                fee_bps_list.append(fee_bps)
            sample_trades.append({
                "uid": o.get("uid", "")[:18],
                "class": o.get("class"),
                "kind": o.get("kind"),
                "sellToken": o.get("sellToken"),
                "buyToken": o.get("buyToken"),
                "surplus_bps": round(surp_bps, 2) if surp_bps is not None else None,
                "fee_bps": round(fee_bps, 2) if fee_bps is not None else None,
                "status": o.get("status"),
            })
        except Exception:
            pass

    sol_counts_s = sorted(sol_counts)
    gaps_s = sorted(score_gaps_pct)
    surp_s = sorted(surplus_bps_list)
    fee_s = sorted(fee_bps_list)
    n_auc = len(auctions)

    res = {
        "network": net,
        "rpc_used": cfg["rpc"],
        "onchain_scan": {
            "head_block": log_info["head_block"],
            "from_block": log_info["from_block"],
            "span_hours": log_info["span_hours"],
            "n_settlements": log_info["n_logs"],
            "settlements_per_hour": log_info["settlements_per_hour"],
            "unique_winning_solvers": len(onchain_winners),
            "winner_hhi": round(onchain_hhi, 4) if onchain_hhi is not None else None,
            "top_5_winners": onchain_winners.most_common(5),
        },
        "auction_competition": {
            "n_auctions_sampled": n_auc,
            "solvers_per_auction_min": sol_counts_s[0] if sol_counts_s else None,
            "solvers_per_auction_p50": sol_counts_s[len(sol_counts_s) // 2] if sol_counts_s else None,
            "solvers_per_auction_mean": round(sum(sol_counts_s) / len(sol_counts_s), 2) if sol_counts_s else None,
            "solvers_per_auction_max": sol_counts_s[-1] if sol_counts_s else None,
            "pct_monopoly_1_solver": round(monopoly_cnt / n_auc * 100, 1) if n_auc else None,
            "pct_le_2_solvers": round(le2_cnt / n_auc * 100, 1) if n_auc else None,
            "pct_le_3_solvers": round(le3_cnt / n_auc * 100, 1) if n_auc else None,
            "pct_zero_reference_score": round(zero_ref_score_cnt / n_auc * 100, 1) if n_auc else None,
            "unique_bidding_solvers": len(unique_bidders),
            "top_5_bidders": unique_bidders.most_common(5),
            "rank1_vs_rank2_score_gap_pct_p50": round(gaps_s[len(gaps_s) // 2], 3) if gaps_s else None,
            "rank1_vs_rank2_score_gap_pct_p90": round(gaps_s[int(len(gaps_s) * 0.9)], 3) if gaps_s else None,
            "median_open_orderbook_size": sorted(orderbook_sizes)[len(orderbook_sizes) // 2] if orderbook_sizes else None,
            "mean_cleared_orders_per_auction": round(sum(cleared_orders_per_auction) / n_auc, 2) if n_auc else None,
        },
        "order_forensics": {
            "n_older_orderbook_sampled": len(cand_details),
            "status_counts": dict(order_status_counts),
            "class_status_counts": dict(order_class_counts),
            "n_cleared_orders_inspected": len(cleared_details),
            "user_surplus_vs_limit_bps_p50": round(surp_s[len(surp_s) // 2], 2) if surp_s else None,
            "user_surplus_vs_limit_bps_p90": round(surp_s[int(len(surp_s) * 0.9)], 2) if surp_s else None,
            "executed_fee_bps_p50": round(fee_s[len(fee_s) // 2], 2) if fee_s else None,
            "executed_fee_bps_p90": round(fee_s[int(len(fee_s) * 0.9)], 2) if fee_s else None,
            "sample_trades": sample_trades[:10],
        },
        "elapsed_s": round(time.time() - t0, 1),
    }
    print(
        f"  {net:13s} | settle/hr={str(res['onchain_scan']['settlements_per_hour']):>6s} (n={log_info['n_logs']:3d} in {log_info['span_hours']:5.2f}h) "
        f"| onchain_winners={len(onchain_winners):2d} HHI={res['onchain_scan']['winner_hhi']} "
        f"| sols/auc p50={res['auction_competition']['solvers_per_auction_p50']} mean={res['auction_competition']['solvers_per_auction_mean']} "
        f"1-sol={res['auction_competition']['pct_monopoly_1_solver']}% <=3={res['auction_competition']['pct_le_3_solvers']}% "
        f"| gap_p50={res['auction_competition']['rank1_vs_rank2_score_gap_pct_p50']}% "
        f"| surp_p50={res['order_forensics']['user_surplus_vs_limit_bps_p50']}bps fee_p50={res['order_forensics']['executed_fee_bps_p50']}bps"
    )
    return res


def probe_cow_quotes():
    """Probe live CoW /api/v1/quote across chains on USDC->WETH/WBTC/native-wrapped to measure quoted spread vs DefiLlama spot."""
    px_res = http_json("https://coins.llama.fi/prices/current/coingecko:ethereum,coingecko:wrapped-bitcoin,coingecko:usd-coin,coingecko:binancecoin,coingecko:avalanche-2,coingecko:matic-network,coingecko:xdai")
    coins = px_res["data"]["coins"] if px_res["ok"] else {}
    prices = {
        "WETH": coins.get("coingecko:ethereum", {}).get("price"),
        "WBTC": coins.get("coingecko:wrapped-bitcoin", {}).get("price"),
        "USDC": coins.get("coingecko:usd-coin", {}).get("price", 1.0),
        "WBNB": coins.get("coingecko:binancecoin", {}).get("price"),
        "WAVAX": coins.get("coingecko:avalanche-2", {}).get("price"),
        "WPOL": coins.get("coingecko:matic-network", {}).get("price"),
        "WXDAI": 1.0,
    }

    # (network, label, sellToken, sellDec, sellSym, buyToken, buyDec, buySym)
    pairs = [
        ("mainnet",      "ETH USDC->WETH",     "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48", 6,  "USDC", "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2", 18, "WETH"),
        ("mainnet",      "ETH USDC->WBTC",     "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48", 6,  "USDC", "0x2260fac5e5542a773aa44fbcfedf7c193bc2c599", 8,  "WBTC"),
        ("arbitrum_one", "ARB USDC->WETH",     "0xaf88d065e77c8cc2239327c5edb3a432268e5831", 6,  "USDC", "0x82af49447d8a07e3bd95bd0d56f35241523fbab1", 18, "WETH"),
        ("arbitrum_one", "ARB USDC->WBTC",     "0xaf88d065e77c8cc2239327c5edb3a432268e5831", 6,  "USDC", "0x2f2a2543b76a4166549f7aab2e75bef0aefc5b0f", 8,  "WBTC"),
        ("base",         "BASE USDC->WETH",    "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913", 6,  "USDC", "0x4200000000000000000000000000000000000006", 18, "WETH"),
        ("polygon",      "POL USDC->WETH",     "0x3c499c542cef5e3811e1192ce70d8cc03d5c3359", 6,  "USDC", "0x7ceb23fd6bc0add59e62ac25578270cff1b9f619", 18, "WETH"),
        ("polygon",      "POL USDC->WBTC",     "0x3c499c542cef5e3811e1192ce70d8cc03d5c3359", 6,  "USDC", "0x1bfd67037b42cf73acf2047067bd4f2c47d9bfd6", 8,  "WBTC"),
        ("bnb",          "BNB USDC->WBNB",     "0x8ac76a51cc950d9822d68b83fe1ad97b32cd580d", 18, "USDC", "0xbb4cdb9cbd36b01bd1cbaebf2de08d9173bc095c", 18, "WBNB"),
        ("bnb",          "BNB USDC->WETH",     "0x8ac76a51cc950d9822d68b83fe1ad97b32cd580d", 18, "USDC", "0x2170ed0880ac9a755fd29b2688956bd959f933f8", 18, "WETH"),
        ("avalanche",    "AVAX USDC->WAVAX",   "0xb97ef9ef8734c71904d8002f8b6bc66dd9c48a6e", 6,  "USDC", "0xb31f66aa3c1e785363f0875a1b74e27b85fd66c7", 18, "WAVAX"),
        ("avalanche",    "AVAX USDC->WETH.e",  "0xb97ef9ef8734c71904d8002f8b6bc66dd9c48a6e", 6,  "USDC", "0x49d5c2bdffac6ce2bfdb6640f4f80f226bc10bab", 18, "WETH"),
        ("xdai",         "GNO WXDAI->WETH",    "0xe91d153e0b41518a2ce8dd3d7944fa863463a97d", 18, "WXDAI","0x6a023ccd1ff6f2045c3309768ead9e68f978f6e1", 18, "WETH"),
        ("xdai",         "GNO USDC->WETH",     "0xddafbb505ad214d7b80b1f830fccc89b60fb7a83", 6,  "USDC", "0x6a023ccd1ff6f2045c3309768ead9e68f978f6e1", 18, "WETH"),
        ("linea",        "LINEA USDC->WETH",   "0x176211869ca2b568f2a7d4ee941e073a821ee1ff", 6,  "USDC", "0xe5d7c2a44ffddf6b295a15c148167daaaf5cf34f", 18, "WETH"),
    ]

    out = []
    for net, label, st, sdec, ssym, bt, bdec, bsym in pairs:
        row = {"network": net, "label": label, "quotes": {}}
        for usd in (1_000, 5_000, 25_000):
            amt = int(usd * (10 ** sdec))
            res = http_json(f"https://api.cow.fi/{net}/api/v1/quote", {
                "sellToken": st,
                "buyToken": bt,
                "from": "0x0000000000000000000000000000000000000001",
                "kind": "sell",
                "sellAmountBeforeFee": str(amt),
            })
            if not res["ok"]:
                row["quotes"][str(usd)] = {"ok": False, "error": res.get("error", "")[:120]}
                continue
            q = res["data"]["quote"]
            buy_units = int(q["buyAmount"]) / (10 ** bdec)
            fee_units = int(q["feeAmount"]) / (10 ** sdec)
            sell_usd = usd * (prices.get(ssym) or 1.0)
            buy_px = prices.get(bsym)
            buy_usd = buy_units * buy_px if buy_px else None
            spread_bps = ((sell_usd - buy_usd) / sell_usd * 10_000.0) if buy_usd else None
            fee_bps = (fee_units / usd * 10_000.0)
            row["quotes"][str(usd)] = {
                "ok": True,
                "buy_units": round(buy_units, 6),
                "buy_usd_at_spot": round(buy_usd, 2) if buy_usd else None,
                "all_in_spread_vs_spot_bps": round(spread_bps, 2) if spread_bps is not None else None,
                "quoted_gas_fee_bps": round(fee_bps, 2),
                "verified": res["data"].get("verified"),
            }
        out.append(row)
    return {"prices": prices, "quotes": out}


def main():
    t0 = time.time()
    print("=== CoW Protocol 9-Chain Solver Competition & Order Forensics ===")
    results = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=5) as ex:
        futs = {ex.submit(audit_chain, net, cfg): net for net, cfg in CHAINS.items()}
        for fut in concurrent.futures.as_completed(futs):
            net = futs[fut]
            results[net] = fut.result()

    print("\n=== Probing live CoW /api/v1/quote spreads vs spot ===")
    quote_audit = probe_cow_quotes()
    for r in quote_audit["quotes"]:
        q1 = r["quotes"].get("1000", {})
        q5 = r["quotes"].get("5000", {})
        q25 = r["quotes"].get("25000", {})
        print(
            f"  {r['label']:18s} | $1k={q1.get('all_in_spread_vs_spot_bps')}bps (fee={q1.get('quoted_gas_fee_bps')}) "
            f"| $5k={q5.get('all_in_spread_vs_spot_bps')}bps | $25k={q25.get('all_in_spread_vs_spot_bps')}bps"
        )

    payload = {
        "fetched_at_utc": datetime.now(timezone.utc).isoformat(),
        "chains": results,
        "quote_spread_audit": quote_audit,
    }
    with open("research/defi/raw/squad5/cow_solver_audit.json", "w") as f:
        json.dump(payload, f, indent=2)
    print(f"\nSaved research/defi/raw/squad5/cow_solver_audit.json in {time.time()-t0:.1f}s")


if __name__ == "__main__":
    main()
