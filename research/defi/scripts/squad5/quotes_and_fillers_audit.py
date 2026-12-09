#!/usr/bin/env python3
"""
Squad 5 — Comparative Cross-Chain & Intent Quote Audit + Live Filler Forensics.
Read-only public APIs:
  1. Relay (POST https://api.relay.link/quote)
  2. deBridge DLN (GET https://dln.debridge.finance/v1.0/dln/order/quote + stats-api.dln.trade)
  3. Mayan Finance (GET https://price-api.mayan.finance/v3/tokens & /v3/quote)
  4. UniswapX Orderbook (GET https://api.uniswap.org/v2/orders)
  5. Jupiter Ultra & Swap v1 (GET https://lite-api.jup.ag/ultra/v1/order & /swap/v1/quote)
  6. DefiLlama spot prices (GET https://coins.llama.fi/prices/current/...)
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
DUMMY_SOL = "11111111111111111111111111111111"
DUMMY_SOL_USER = "vines1vzrYbzLMRdu58ou5XTby4qAqVRLmqo36NKPTg"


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


def fetch_spot_prices():
    ids = [
        "coingecko:ethereum", "coingecko:wrapped-bitcoin", "coingecko:usd-coin", "coingecko:tether",
        "coingecko:solana", "coingecko:binancecoin", "coingecko:avalanche-2", "coingecko:matic-network",
        "coingecko:sui", "coingecko:hyperliquid",
        "coingecko:jupiter-exchange-solana", "coingecko:raydium", "coingecko:bonk",
        "coingecko:dogwifcoin", "coingecko:jito-governance-token", "coingecko:pyth-network",
        "coingecko:fartcoin", "coingecko:popcat",
    ]
    res = http_json("https://coins.llama.fi/prices/current/" + ",".join(ids))
    if not res["ok"]:
        raise RuntimeError(f"DefiLlama failed: {res}")
    c = res["data"]["coins"]
    def p(k, default=None):
        return c.get(k, {}).get("price", default)
    return {
        "ETH": p("coingecko:ethereum"), "WETH": p("coingecko:ethereum"),
        "WBTC": p("coingecko:wrapped-bitcoin"), "CBBTC": p("coingecko:wrapped-bitcoin"),
        "USDC": p("coingecko:usd-coin", 1.0), "USDT": p("coingecko:tether", 1.0),
        "SOL": p("coingecko:solana"), "BNB": p("coingecko:binancecoin"),
        "AVAX": p("coingecko:avalanche-2"), "POL": p("coingecko:matic-network"),
        "SUI": p("coingecko:sui"), "HYPE": p("coingecko:hyperliquid"),
        "JUP": p("coingecko:jupiter-exchange-solana"), "RAY": p("coingecko:raydium"),
        "BONK": p("coingecko:bonk"), "WIF": p("coingecko:dogwifcoin"),
        "JTO": p("coingecko:jito-governance-token"), "PYTH": p("coingecko:pyth-network"),
        "FARTCOIN": p("coingecko:fartcoin"), "POPCAT": p("coingecko:popcat"),
        "fetched_at_utc": datetime.now(timezone.utc).isoformat(),
    }


# Canonical chain / token registry for cross-chain comparative quote audit
# Chain IDs: Relay uses 792703809 for Solana, deBridge uses 7565164 for Solana, Mayan uses names
CHAIN_META = {
    "ethereum":  {"relay": 1,         "dln": 1,        "mayan": "ethereum",  "is_sol": False},
    "arbitrum":  {"relay": 42161,     "dln": 42161,    "mayan": "arbitrum",  "is_sol": False},
    "base":      {"relay": 8453,      "dln": 8453,     "mayan": "base",      "is_sol": False},
    "optimism":  {"relay": 10,        "dln": 10,       "mayan": "optimism",  "is_sol": False},
    "polygon":   {"relay": 137,       "dln": 137,      "mayan": "polygon",   "is_sol": False},
    "bnb":       {"relay": 56,        "dln": 56,       "mayan": "bsc",       "is_sol": False},
    "avalanche": {"relay": 43114,     "dln": 43114,    "mayan": "avalanche", "is_sol": False},
    "linea":     {"relay": 59144,     "dln": 59144,    "mayan": "linea",     "is_sol": False},
    "unichain":  {"relay": 130,       "dln": None,     "mayan": "unichain",  "is_sol": False},
    "hyperevm":  {"relay": 999,       "dln": 100000022,"mayan": "hyperevm",  "is_sol": False},
    "monad":     {"relay": 143,       "dln": 100000030,"mayan": "monad",     "is_sol": False},
    "megaeth":   {"relay": 4326,      "dln": None,     "mayan": None,        "is_sol": False},
    "solana":    {"relay": 792703809, "dln": 7565164,  "mayan": "solana",    "is_sol": True},
    "sui":       {"relay": None,      "dln": None,     "mayan": "sui",       "is_sol": False},
}

TOKENS = {
    ("ethereum",  "USDC"): ("0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48", 6),
    ("ethereum",  "USDT"): ("0xdAC17F958D2ee523a2206206994597C13D831ec7", 6),
    ("ethereum",  "WETH"): ("0xC02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2", 18),
    ("ethereum",  "ETH"):  ("0x0000000000000000000000000000000000000000", 18),
    ("arbitrum",  "USDC"): ("0xaf88d065e77c8cC2239327C5EDb3A432268e5831", 6),
    ("arbitrum",  "USDT"): ("0xFd086bC7CD5C481DCC9C85ebE478A1C0b69FCbb9", 6),
    ("arbitrum",  "WETH"): ("0x82aF49447D8a07e3bd95BD0d56f35241523fBab1", 18),
    ("arbitrum",  "ETH"):  ("0x0000000000000000000000000000000000000000", 18),
    ("arbitrum",  "WBTC"): ("0x2f2a2543B76A4166549F7aaB2e75Bef0aefC5B0f", 8),
    ("base",      "USDC"): ("0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913", 6),
    ("base",      "WETH"): ("0x4200000000000000000000000000000000000006", 18),
    ("base",      "ETH"):  ("0x0000000000000000000000000000000000000000", 18),
    ("optimism",  "USDC"): ("0x0b2C639c533813f4Aa9D7837CAf62653d097Ff85", 6),
    ("optimism",  "WETH"): ("0x4200000000000000000000000000000000000006", 18),
    ("polygon",   "USDC"): ("0x3c499c542cEF5E3811e1192ce70d8cC03d5c3359", 6),
    ("polygon",   "USDT"): ("0xc2132D05D31c914a87C6611C10748AEb04B58e8F", 6),
    ("bnb",       "USDC"): ("0x8AC76a51cc950d9822D68b83fE1Ad97B32Cd580d", 18),
    ("bnb",       "USDT"): ("0x55d398326f99059fF775485246999027B3197955", 18),
    ("avalanche", "USDC"): ("0xB97EF9Ef8734C71904D8002F8b6Bc66Dd9c48a6E", 6),
    ("avalanche", "AVAX"): ("0x0000000000000000000000000000000000000000", 18),
    ("linea",     "USDC"): ("0x176211869cA2b568f2A7D4EE941E073a821EE1ff", 6),
    ("unichain",  "USDC"): ("0x078D782b760474a361dDA0AF3839290b0EF57AD6", 6),
    ("hyperevm",  "USDC"): ("0xb88339CB7199b77E23DB6E890353E22632Ba630f", 6),
    ("hyperevm",  "USDT"): ("0xB8CE59FC3717ada4C02eaDF9682A9e934F625ebb", 6),
    ("hyperevm",  "HYPE"): ("0x0000000000000000000000000000000000000000", 18),
    ("monad",     "USDC"): ("0x754704Bc059F8C67012fEd69BC8A327a5aafb603", 6),
    ("megaeth",   "ETH"):  ("0x0000000000000000000000000000000000000000", 18),
    ("solana",    "USDC"): ("EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v", 6),
    ("solana",    "SOL"):  ("11111111111111111111111111111111", 9),
    ("sui",       "USDC"): ("0xdba34672e30cb065b1f93e3ab55318768fd6fef66c15942c9f7cb846e2f900e7::usdc::USDC", 6),
}

# 20 diverse corridors (Shark Tanks vs Cross-VM vs Frontier EVM vs Cross-Asset Intents)
CORRIDORS = [
    # Tier 1 Shark Tanks
    ("T1_major",      "arbitrum",  "USDC", "base",      "USDC"),
    ("T1_major",      "ethereum",  "USDC", "arbitrum",  "USDC"),
    ("T1_major",      "arbitrum",  "WETH", "optimism",  "WETH"),
    # Cross-VM (EVM <-> Solana)
    ("T2_solana",     "arbitrum",  "USDC", "solana",    "USDC"),
    ("T2_solana",     "base",      "USDC", "solana",    "USDC"),
    ("T2_solana",     "solana",    "USDC", "arbitrum",  "USDC"),
    ("T2_solana",     "solana",    "USDC", "ethereum",  "USDC"),
    ("T2_solana",     "bnb",       "USDT", "solana",    "USDC"),
    ("T2_solana",     "polygon",   "USDC", "solana",    "USDC"),
    # Frontier EVM chains (HyperEVM, Monad, MegaETH, Unichain, Linea, Avax)
    ("T3_frontier",   "arbitrum",  "USDC", "hyperevm",  "USDC"),
    ("T3_frontier",   "hyperevm",  "USDC", "arbitrum",  "USDC"),
    ("T3_frontier",   "base",      "USDC", "hyperevm",  "HYPE"),
    ("T3_frontier",   "arbitrum",  "USDC", "monad",     "USDC"),
    ("T3_frontier",   "monad",     "USDC", "arbitrum",  "USDC"),
    ("T3_frontier",   "base",      "ETH",  "megaeth",   "ETH"),
    ("T3_frontier",   "megaeth",   "ETH",  "base",      "ETH"),
    ("T3_frontier",   "arbitrum",  "USDC", "unichain",  "USDC"),
    ("T3_frontier",   "linea",     "USDC", "base",      "USDC"),
    ("T3_frontier",   "avalanche", "USDC", "arbitrum",  "USDC"),
    # Cross-asset cross-chain swaps (where intent fillers bundle FX + bridge!)
    ("T3_xasset",     "arbitrum",  "USDC", "solana",    "SOL"),
    ("T3_xasset",     "base",      "WETH", "solana",    "USDC"),
    ("T3_xasset",     "arbitrum",  "WBTC", "base",      "USDC"),
    ("T3_xasset",     "polygon",   "USDC", "avalanche", "AVAX"),
    ("T3_xasset",     "arbitrum",  "USDC", "sui",       "USDC"),
]


def query_relay(oc, osym, dc, dsym, usd, prices):
    om, dm = CHAIN_META[oc], CHAIN_META[dc]
    if not om["relay"] or not dm["relay"]:
        return {"ok": False, "reason": "unsupported_chain"}
    oaddr, odec = TOKENS[(oc, osym)]
    daddr, ddec = TOKENS[(dc, dsym)]
    # Relay uses 11111111111111111111111111111111 for native SOL
    px_in = prices[osym]
    px_out = prices[dsym]
    amt_raw = int(round((usd / px_in) * (10 ** odec)))
    user = DUMMY_SOL_USER if om["is_sol"] else DUMMY_EVM
    recip = DUMMY_SOL_USER if dm["is_sol"] else DUMMY_EVM
    body = {
        "user": user,
        "recipient": recip,
        "originChainId": om["relay"],
        "destinationChainId": dm["relay"],
        "originCurrency": oaddr,
        "destinationCurrency": daddr,
        "amount": str(amt_raw),
        "tradeType": "EXACT_INPUT",
    }
    res = http_json("https://api.relay.link/quote", body)
    if not res["ok"]:
        return {"ok": False, "status": res.get("status"), "error": res.get("error", "")[:120]}
    d = res["data"]
    det = d.get("details", {})
    fees = d.get("fees", {})
    out_raw = int(det.get("currencyOut", {}).get("amount", "0"))
    in_units = amt_raw / (10 ** odec)
    out_units = out_raw / (10 ** ddec)
    in_usd = in_units * px_in
    out_usd = out_units * px_out
    spread_bps = (in_usd - out_usd) / in_usd * 10_000.0 if in_usd > 0 else None
    relayer_fee_usd = float(fees.get("relayer", {}).get("amountUsd", 0) or 0)
    gas_fee_usd = float(fees.get("gas", {}).get("amountUsd", 0) or 0)
    app_fee_usd = float(fees.get("app", {}).get("amountUsd", 0) or 0)
    return {
        "ok": True,
        "spread_vs_spot_bps": round(spread_bps, 2) if spread_bps is not None else None,
        "relayer_fee_usd": round(relayer_fee_usd, 4),
        "relayer_fee_bps": round(relayer_fee_usd / in_usd * 10_000.0, 2) if in_usd else None,
        "gas_fee_usd": round(gas_fee_usd, 4),
        "relay_reported_impact_pct": det.get("totalImpact", {}).get("percent"),
        "eta_s": det.get("timeEstimate"),
    }


def query_debridge(oc, osym, dc, dsym, usd, prices, dln_chain_ids):
    om, dm = CHAIN_META[oc], CHAIN_META[dc]
    if not om["dln"] or not dm["dln"] or om["dln"] not in dln_chain_ids or dm["dln"] not in dln_chain_ids:
        return {"ok": False, "reason": "unsupported_chain"}
    oaddr, odec = TOKENS[(oc, osym)]
    daddr, ddec = TOKENS[(dc, dsym)]
    px_in = prices[osym]
    px_out = prices[dsym]
    amt_raw = int(round((usd / px_in) * (10 ** odec)))
    p = urllib.parse.urlencode({
        "srcChainId": str(om["dln"]),
        "srcChainTokenIn": oaddr,
        "srcChainTokenInAmount": str(amt_raw),
        "dstChainId": str(dm["dln"]),
        "dstChainTokenOut": daddr,
        "prependOperatingExpenses": "false",
    })
    res = http_json(f"https://dln.debridge.finance/v1.0/dln/order/quote?{p}")
    if not res["ok"]:
        return {"ok": False, "status": res.get("status"), "error": res.get("error", "")[:120]}
    est = res["data"].get("estimation", {})
    out_info = est.get("dstChainTokenOut", {})
    in_info = est.get("srcChainTokenIn", {})
    out_raw = int(out_info.get("amount", "0"))
    in_units = amt_raw / (10 ** odec)
    out_units = out_raw / (10 ** ddec)
    in_usd = in_units * px_in
    out_usd = out_units * px_out
    # Also add fixed protocol fee (in native src token!) from res["data"]["fixFee"]
    spread_bps = (in_usd - out_usd) / in_usd * 10_000.0 if in_usd > 0 else None
    op_exp_raw = int(in_info.get("approximateOperatingExpense", "0") or "0")
    op_exp_usd = op_exp_raw / (10 ** odec) * px_in
    return {
        "ok": True,
        "spread_vs_spot_bps": round(spread_bps, 2) if spread_bps is not None else None,
        "op_expense_usd": round(op_exp_usd, 4),
        "op_expense_bps": round(op_exp_usd / in_usd * 10_000.0, 2) if in_usd else None,
        "dln_fix_fee_raw": res["data"].get("fixFee"),
        "eta_s": res["data"].get("order", {}).get("approximateFulfillmentDelay"),
    }


def query_mayan(oc, osym, dc, dsym, usd, prices, mayan_tokens):
    om, dm = CHAIN_META[oc], CHAIN_META[dc]
    mc_o, mc_d = om["mayan"], dm["mayan"]
    if not mc_o or not mc_d or mc_o not in mayan_tokens or mc_d not in mayan_tokens:
        return {"ok": False, "reason": "unsupported_chain"}
    # Lookup exact contract from mayan_tokens by symbol
    def find_tok(chain_key, sym):
        toks = mayan_tokens.get(chain_key, [])
        for t in toks:
            if (t.get("symbol") or "").upper() == sym.upper():
                return t
        # Fallback ETH/WETH
        if sym == "WETH":
            for t in toks:
                if (t.get("symbol") or "").upper() == "ETH":
                    return t
        return None
    to_in = find_tok(mc_o, osym)
    to_out = find_tok(mc_d, dsym)
    if not to_in or not to_out:
        return {"ok": False, "reason": "token_not_in_mayan_list"}
    px_in = prices[osym]
    px_out = prices[dsym]
    in_units = usd / px_in
    in_raw = int(round(in_units * (10 ** int(to_in["decimals"]))))
    p = urllib.parse.urlencode({
        "amountIn64": str(in_raw),
        "fromToken": to_in["contract"],
        "fromChain": mc_o,
        "toToken": to_out["contract"],
        "toChain": mc_d,
        "slippageBps": "auto",
        "sdkVersion": "11_0_0",
        "swift": "true",
        "mctp": "true",
        "fastMctp": "true",
    })
    res = http_json(f"https://price-api.mayan.finance/v3/quote?{p}")
    if not res["ok"]:
        return {"ok": False, "status": res.get("status"), "error": res.get("error", "")[:120]}
    qs = res["data"].get("quotes", [])
    if not qs:
        return {"ok": False, "reason": "empty_quotes"}
    # Pick best expectedAmountOut
    best = max(qs, key=lambda q: float(q.get("expectedAmountOut", 0) or 0))
    out_units = float(best.get("expectedAmountOut", 0) or 0)
    in_usd = in_units * px_in
    out_usd = out_units * px_out
    spread_bps = (in_usd - out_usd) / in_usd * 10_000.0 if in_usd > 0 else None
    return {
        "ok": True,
        "type": best.get("type"),
        "spread_vs_spot_bps": round(spread_bps, 2) if spread_bps is not None else None,
        "bridge_fee": best.get("bridgeFee"),
        "relayer_fee_usd": best.get("clientRelayerFeeSuccess"),
        "eta_s": best.get("etaSeconds"),
        "n_quotes": len(qs),
    }


def audit_cross_chain_quotes(prices):
    print("[1/4] Auditing cross-chain quotes (Relay, deBridge DLN, Mayan) across 24 corridors x 3 sizes...")
    dln_chains_res = http_json("https://dln.debridge.finance/v1.0/supported-chains-info")
    dln_chain_ids = {c["chainId"] for c in dln_chains_res["data"]["chains"]} if dln_chains_res["ok"] else set()
    mayan_res = http_json("https://price-api.mayan.finance/v3/tokens")
    mayan_tokens = mayan_res["data"] if mayan_res["ok"] else {}

    rows = []
    def run_corridor(item):
        tier, oc, osym, dc, dsym = item
        row = {"tier": tier, "route": f"{oc}:{osym}->{dc}:{dsym}", "sizes": {}}
        for usd in (1_000, 5_000, 25_000):
            row["sizes"][str(usd)] = {
                "relay": query_relay(oc, osym, dc, dsym, usd, prices),
                "debridge": query_debridge(oc, osym, dc, dsym, usd, prices, dln_chain_ids),
                "mayan": query_mayan(oc, osym, dc, dsym, usd, prices, mayan_tokens),
            }
        return row

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
        for r in ex.map(run_corridor, CORRIDORS):
            rows.append(r)

    print("  Cross-chain quote summary at $5,000 (spread vs spot in bps):")
    for r in rows:
        s5 = r["sizes"]["5000"]
        rl = s5["relay"].get("spread_vs_spot_bps") if s5["relay"].get("ok") else f"ERR({s5['relay'].get('reason') or s5['relay'].get('status')})"
        db = s5["debridge"].get("spread_vs_spot_bps") if s5["debridge"].get("ok") else f"ERR({s5['debridge'].get('reason') or s5['debridge'].get('status')})"
        my = s5["mayan"].get("spread_vs_spot_bps") if s5["mayan"].get("ok") else f"ERR({s5['mayan'].get('reason') or s5['mayan'].get('status')})"
        print(f"    {r['route']:30s} | Relay={str(rl):>10s} | deBridge={str(db):>10s} | Mayan={str(my):>10s}")
    return rows


def audit_debridge_live_orders(prices):
    print("[2/4] Auditing live deBridge DLN orders & fulfiller competition (N=250 recent orders + 75 detailed fills)...")
    # Pull 250 recent orders across all states
    all_orders = []
    for skip in (0, 100, 200):
        res = http_json("https://stats-api.dln.trade/api/Orders/filteredList", {"take": 100 if skip < 200 else 50, "skip": skip})
        if res["ok"] and isinstance(res["data"].get("orders"), list):
            all_orders.extend(res["data"]["orders"])

    state_cnt = Counter(o.get("state") for o in all_orders)
    pair_cnt = Counter()
    for o in all_orders:
        gc = o.get("giveOfferWithMetadata", {}).get("chainId", {}).get("stringValue")
        tc = o.get("takeOfferWithMetadata", {}).get("chainId", {}).get("stringValue")
        pair_cnt[f"{gc}->{tc}"] += 1

    # Fetch detail for 75 recent fulfilled orders to get taker (fulfiller), fill latency, & implied spread
    fulfilled_ids = [o["orderId"]["stringValue"] for o in all_orders if o.get("state") in ("Fulfilled", "SentUnlock", "ClaimedUnlock")][:75]
    details = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
        futs = [ex.submit(http_json, f"https://stats-api.dln.trade/api/Orders/{oid}") for oid in fulfilled_ids]
        for fut in concurrent.futures.as_completed(futs):
            r = fut.result()
            if r["ok"] and isinstance(r["data"], dict):
                details.append(r["data"])

    taker_cnt = Counter()
    corridor_takers = defaultdict(Counter)
    corridor_lats = defaultdict(list)
    corridor_op_bps = defaultdict(list)
    all_lats = []

    for d in details:
        taker = (d.get("taker") or {}).get("stringValue") or (d.get("unlockAuthorityDst") or {}).get("stringValue")
        gc = (d.get("giveOfferWithMetadata") or {}).get("chainId", {}).get("stringValue")
        tc = (d.get("takeOfferWithMetadata") or {}).get("chainId", {}).get("stringValue")
        gsym = (d.get("giveOfferWithMetadata") or {}).get("symbol")
        tsym = (d.get("takeOfferWithMetadata") or {}).get("symbol")
        ckey = f"{gc}->{tc}"
        if taker:
            taker_cnt[taker] += 1
            corridor_takers[ckey][taker] += 1
        t_src = (d.get("createdSrcEventMetadata") or {}).get("blockTimestamp")
        t_dst = (d.get("fulfilledDstEventMetadata") or {}).get("blockTimestamp")
        if t_src and t_dst:
            lat = int(t_dst) - int(t_src)
            if -30 <= lat <= 3600:
                all_lats.append(lat)
                corridor_lats[ckey].append(lat)
        # Operating expense bps from orderMetadata
        try:
            om = d.get("orderMetadata") or {}
            op_amt = int(om.get("operatingExpensesAmount") or 0)
            give_amt = int((d.get("giveOfferWithMetadata") or {}).get("amount", {}).get("stringValue") or 0)
            if give_amt > 0 and op_amt > 0:
                op_bps = op_amt / give_amt * 10_000.0
                if op_bps <= 5000:
                    corridor_op_bps[ckey].append(op_bps)
        except Exception:
            pass

    tot_t = sum(taker_cnt.values())
    hhi = sum((c / tot_t) ** 2 for c in taker_cnt.values()) if tot_t else None
    all_lats.sort()
    corr_summary = {}
    for ck, cnts in sorted(corridor_takers.items(), key=lambda kv: -sum(kv[1].values())):
        ls = sorted(corridor_lats[ck])
        obs = sorted(corridor_op_bps[ck])
        corr_summary[ck] = {
            "n": sum(cnts.values()),
            "unique_fulfillers": len(cnts),
            "top_fulfiller_share": round(cnts.most_common(1)[0][1] / sum(cnts.values()), 3),
            "p50_lat_s": ls[len(ls) // 2] if ls else None,
            "p95_lat_s": ls[int(len(ls) * 0.95)] if ls else None,
            "p50_op_expense_bps": round(obs[len(obs) // 2], 2) if obs else None,
        }

    print(f"  DLN N={len(all_orders)} states={dict(state_cnt)} | detailed={len(details)} unique_fulfillers={len(taker_cnt)} HHI={round(hhi,4) if hhi else None} p50_lat={all_lats[len(all_lats)//2] if all_lats else None}s")
    print("  Top 5 DLN fulfillers:", taker_cnt.most_common(5))
    return {
        "n_orders_scanned": len(all_orders),
        "state_counts": dict(state_cnt),
        "top_chain_corridors": pair_cnt.most_common(15),
        "n_detailed_fulfilled": len(details),
        "unique_fulfillers": len(taker_cnt),
        "fulfiller_hhi": round(hhi, 4) if hhi else None,
        "top_10_fulfillers": taker_cnt.most_common(10),
        "p50_fill_latency_s": all_lats[len(all_lats) // 2] if all_lats else None,
        "p95_fill_latency_s": all_lats[int(len(all_lats) * 0.95)] if all_lats else None,
        "corridors": corr_summary,
    }


def audit_uniswapx():
    print("[3/4] Auditing UniswapX orderbooks across Ethereum (1), Arbitrum (42161), Base (8453), Unichain (130), Polygon (137)...")
    chains = [(1, "Ethereum"), (42161, "Arbitrum"), (8453, "Base"), (130, "Unichain"), (137, "Polygon")]
    out = {}
    for cid, name in chains:
        res = http_json(f"https://api.uniswap.org/v2/orders?chainId={cid}&limit=100")
        if not res["ok"]:
            out[name] = {"ok": False, "error": res.get("error")}
            continue
        orders = res["data"].get("orders", [])
        st_cnt = Counter(o.get("orderStatus") for o in orders)
        type_cnt = Counter(o.get("type") for o in orders)
        decay_width_bps = []
        fill_decay_bps = []
        for o in orders:
            outs = o.get("outputs", [])
            if not outs:
                continue
            o0 = outs[0]
            try:
                sa = int(o0.get("startAmount") or 0)
                ea = int(o0.get("endAmount") or o0.get("minAmount") or 0)
                if sa > 0 and ea > 0 and ea <= sa:
                    w = (sa - ea) / sa * 10_000.0
                    if w <= 5000:
                        decay_width_bps.append(w)
                if o.get("orderStatus") == "filled" and o.get("settledAmounts"):
                    settled_out = int(o["settledAmounts"][0].get("amountOut") or 0)
                    if sa > 0 and settled_out > 0:
                        fd = (sa - settled_out) / sa * 10_000.0
                        if -500 <= fd <= 5000:
                            fill_decay_bps.append(fd)
            except Exception:
                pass
        dw = sorted(decay_width_bps)
        fd = sorted(fill_decay_bps)
        n = len(orders)
        exp_rate = round(st_cnt["expired"] / n * 100, 1) if n else None
        fill_rate = round(st_cnt["filled"] / n * 100, 1) if n else None
        out[name] = {
            "chainId": cid,
            "n_orders": n,
            "status_counts": dict(st_cnt),
            "type_counts": dict(type_cnt),
            "fill_rate_pct": fill_rate,
            "expired_rate_pct": exp_rate,
            "decay_width_bps_p50": round(dw[len(dw) // 2], 2) if dw else None,
            "decay_width_bps_p90": round(dw[int(len(dw) * 0.9)], 2) if dw else None,
            "fill_decay_from_start_bps_p50": round(fd[len(fd) // 2], 2) if fd else None,
            "fill_decay_from_start_bps_p90": round(fd[int(len(fd) * 0.9)], 2) if fd else None,
        }
        print(f"  UX {name:10s} n={n:3d} fill={fill_rate}% exp={exp_rate}% types={dict(type_cnt)} | decay_width p50={out[name]['decay_width_bps_p50']}bps | fill_decay p50={out[name]['fill_decay_from_start_bps_p50']}bps p90={out[name]['fill_decay_from_start_bps_p90']}bps")
    return out


def audit_jupiter(prices):
    print("[4/4] Auditing Jupiter Ultra (JupiterZ RFQ vs AMM) & Swap v1 across Solana major vs long-tail tokens...")
    USDC_SOL = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
    tokens = [
        ("SOL",      "So11111111111111111111111111111111111111112", 9),
        ("CBBTC",    "cbbtcf3aa214zXHbiAZQwf4122FBYbraNdFqgw4iMij", 8),
        ("JUP",      "JUPyiwrYJFskUPiHa7hkeR8VUtAeFoSYbKedZNsDvCN", 6),
        ("RAY",      "4k3Dyjzvzp8eMZWUXbBCjEvwSkkk59S5iCNLY3QrkX6R", 6),
        ("JTO",      "jtojtomepa8beP8AuQc6eXt5FriJwfFMwQx2v2f9mCL", 9),
        ("PYTH",     "HZ1JovNiVvGrGNiiYvEozEVgZ58xaU3RKwX8eACQBCt3", 6),
        ("BONK",     "DezXAZ8z7PnrnRJjz3wXBoRgixCa6xjnB7YaB1pPB263", 5),
        ("WIF",      "EKpQGSJtjMFqKZ9KQanSqYXRcF8fBopzLHYxdM65zcjm", 6),
        ("POPCAT",   "7GCihgDB8fe6KNjn2MYtkzZcRjQy3t9GHdC8uHYmW2hr", 9),
        ("FARTCOIN", "9BB6NFEcjBCtnNLFko2FqVQBq8HHM13kCyYcdQbgpump", 6),
    ]
    rows = []
    for sym, mint, dec in tokens:
        px = prices.get(sym)
        row = {"symbol": sym, "mint": mint, "spot_usd": px, "sizes": {}}
        for usd in (1_000, 5_000, 25_000):
            amt = str(int(usd * 1_000_000))
            u_res = http_json(f"https://lite-api.jup.ag/ultra/v1/order?inputMint={USDC_SOL}&outputMint={mint}&amount={amt}")
            s_res = http_json(f"https://lite-api.jup.ag/swap/v1/quote?inputMint={USDC_SOL}&outputMint={mint}&amount={amt}")
            entry = {}
            for label, r in (("ultra", u_res), ("swap_v1", s_res)):
                if not r["ok"]:
                    entry[label] = {"ok": False, "status": r.get("status"), "error": r.get("error", "")[:100]}
                    continue
                d = r["data"]
                out_units = int(d.get("outAmount", "0")) / (10 ** dec)
                out_usd = out_units * px if px else None
                spread_bps = ((usd - out_usd) / usd * 10_000.0) if out_usd else None
                amms = [leg.get("swapInfo", {}).get("label") for leg in d.get("routePlan", [])]
                entry[label] = {
                    "ok": True,
                    "router": d.get("router"),
                    "amms": amms,
                    "spread_vs_spot_bps": round(spread_bps, 2) if spread_bps is not None else None,
                    "price_impact_pct": d.get("priceImpactPct"),
                    "in_usd": d.get("inUsdValue") or d.get("swapUsdValue"),
                    "out_usd_jup": d.get("outUsdValue"),
                }
            # Round-trip spread check via Ultra (USDC -> token -> USDC)
            if u_res["ok"]:
                out_raw = u_res["data"].get("outAmount")
                rev = http_json(f"https://lite-api.jup.ag/ultra/v1/order?inputMint={mint}&outputMint={USDC_SOL}&amount={out_raw}")
                if rev["ok"]:
                    back_usd = int(rev["data"].get("outAmount", "0")) / 1_000_000.0
                    entry["round_trip_ultra_bps"] = round((usd - back_usd) / usd * 10_000.0, 2)
                    entry["rev_router"] = rev["data"].get("router")
            row["sizes"][str(usd)] = entry
        rows.append(row)
        s5 = row["sizes"]["5000"]
        s25 = row["sizes"]["25000"]
        print(
            f"  JUP USDC->{sym:8s} | $5k RT={s5.get('round_trip_ultra_bps')}bps router={s5.get('ultra',{}).get('router')} amms={s5.get('ultra',{}).get('amms')[:2]} "
            f"| $25k RT={s25.get('round_trip_ultra_bps')}bps router={s25.get('ultra',{}).get('router')}"
        )
    return rows


def main():
    t0 = time.time()
    prices = fetch_spot_prices()
    xc = audit_cross_chain_quotes(prices)
    dln = audit_debridge_live_orders(prices)
    ux = audit_uniswapx()
    jup = audit_jupiter(prices)

    payload = {
        "fetched_at_utc": datetime.now(timezone.utc).isoformat(),
        "prices": prices,
        "cross_chain_quotes": xc,
        "debridge_live_orders": dln,
        "uniswapx_orderbooks": ux,
        "jupiter_quotes": jup,
    }
    with open("research/defi/raw/squad5/quotes_and_fillers_audit.json", "w") as f:
        json.dump(payload, f, indent=2)
    print(f"\nSaved research/defi/raw/squad5/quotes_and_fillers_audit.json in {time.time()-t0:.1f}s")


if __name__ == "__main__":
    main()
