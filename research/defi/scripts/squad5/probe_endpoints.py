#!/usr/bin/env python3
"""Probe public read-only endpoints for Squad 5 (Intents, RFQ, Bridges) to verify reachability and schemas."""
import json
import ssl
import urllib.request
import urllib.error
from datetime import datetime, timezone

CTX = ssl.create_default_context()
HEADERS = {
    "User-Agent": "Mozilla/5.0 (compatible; squad5-research/1.0)",
    "Accept": "application/json",
}

def fetch(url: str, method: str = "GET", body: dict | None = None, timeout: int = 12):
    data = json.dumps(body).encode() if body is not None else None
    headers = dict(HEADERS)
    if data is not None:
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout, context=CTX) as resp:
            raw = resp.read()
            date_hdr = resp.headers.get("Date")
            try:
                parsed = json.loads(raw)
                preview = (
                    f"list(len={len(parsed)}, first_keys={list(parsed[0].keys())[:10] if parsed and isinstance(parsed[0], dict) else type(parsed[0]).__name__ if parsed else None})"
                    if isinstance(parsed, list)
                    else f"dict(keys={list(parsed.keys())[:15]})"
                    if isinstance(parsed, dict)
                    else str(type(parsed))
                )
            except Exception:
                preview = f"non-json len={len(raw)}: {raw[:120]!r}"
            return {"status": resp.status, "date": date_hdr, "bytes": len(raw), "preview": preview}
    except urllib.error.HTTPError as e:
        err_body = e.read()[:200].decode("utf-8", errors="replace")
        return {"status": e.code, "error": err_body}
    except Exception as e:
        return {"status": None, "error": f"{type(e).__name__}: {e}"}

ENDPOINTS = [
    ("across_routes", "GET", "https://app.across.to/api/available-routes", None),
    ("across_swap_chains", "GET", "https://app.across.to/api/swap/chains", None),
    ("across_deposits", "GET", "https://app.across.to/api/deposits?limit=5", None),
    ("cow_mainnet_auction", "GET", "https://api.cow.fi/mainnet/api/v1/auction", None),
    ("cow_mainnet_solver_latest", "GET", "https://api.cow.fi/mainnet/api/v1/solver_competition/latest", None),
    ("cow_arb_solver_latest", "GET", "https://api.cow.fi/arbitrum_one/api/v1/solver_competition/latest", None),
    ("cow_base_solver_latest", "GET", "https://api.cow.fi/base/api/v1/solver_competition/latest", None),
    ("cow_xdai_solver_latest", "GET", "https://api.cow.fi/xdai/api/v1/solver_competition/latest", None),
    ("cow_polygon_solver_latest", "GET", "https://api.cow.fi/polygon/api/v1/solver_competition/latest", None),
    ("cow_avax_solver_latest", "GET", "https://api.cow.fi/avalanche/api/v1/solver_competition/latest", None),
    ("cow_bnb_solver_latest", "GET", "https://api.cow.fi/bnb/api/v1/solver_competition/latest", None),
    ("cow_linea_solver_latest", "GET", "https://api.cow.fi/linea/api/v1/solver_competition/latest", None),
    ("cow_lens_solver_latest", "GET", "https://api.cow.fi/lens/api/v1/solver_competition/latest", None),
    ("relay_chains", "GET", "https://api.relay.link/chains", None),
    ("relay_requests", "GET", "https://api.relay.link/requests/v2?limit=5", None),
    ("debridge_chains", "GET", "https://dln.debridge.finance/v1.0/supported-chains-info", None),
    ("debridge_stats_orders", "POST", "https://stats-api.dln.trade/api/Orders/filteredList", {"take": 5, "skip": 0}),
    ("mayan_tokens", "GET", "https://price-api.mayan.finance/v3/tokens", None),
    ("uniswapx_orders_eth", "GET", "https://api.uniswap.org/v2/orders?chainId=1&limit=5", None),
    ("uniswapx_orders_arb", "GET", "https://api.uniswap.org/v2/orders?chainId=42161&limit=5", None),
    ("uniswapx_orders_base", "GET", "https://api.uniswap.org/v2/orders?chainId=8453&limit=5", None),
    ("uniswapx_orders_uni", "GET", "https://api.uniswap.org/v2/orders?chainId=130&limit=5", None),
    ("jup_lite_quote", "GET", "https://lite-api.jup.ag/swap/v1/quote?inputMint=EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v&outputMint=So11111111111111111111111111111111111111112&amount=1000000000", None),
    ("defillama_prices", "GET", "https://coins.llama.fi/prices/current/coingecko:ethereum,coingecko:bitcoin,coingecko:solana,coingecko:usd-coin", None),
    ("binance_ticker", "GET", "https://api.binance.com/api/v3/ticker/price?symbol=ETHUSDT", None),
]

def main():
    results = {"probed_at_local_utc": datetime.now(timezone.utc).isoformat(), "endpoints": {}}
    for name, method, url, body in ENDPOINTS:
        res = fetch(url, method, body)
        results["endpoints"][name] = res
        print(f"{name:28s} status={res.get('status')} date={res.get('date')} {res.get('preview') or res.get('error','')[:100]}")
    with open("research/defi/raw/squad5/endpoint_probe.json", "w") as f:
        json.dump(results, f, indent=2)

if __name__ == "__main__":
    main()
