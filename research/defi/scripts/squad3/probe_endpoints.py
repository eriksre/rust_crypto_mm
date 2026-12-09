#!/usr/bin/env python3
"""Probe connectivity, schemas, and server UTC timestamps across target public APIs and RPCs."""
import json
import time
import urllib.request
import urllib.error

UA = "Mozilla/5.0 (compatible; Squad3Recon/1.0)"


def fetch(url, method="GET", body=None, timeout=15):
    data = json.dumps(body).encode() if body is not None else None
    headers = {"User-Agent": UA, "Accept": "application/json"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    t0 = time.monotonic()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            dt = (time.monotonic() - t0) * 1000
            return {
                "ok": True,
                "status": resp.status,
                "date_hdr": resp.headers.get("Date"),
                "ms": round(dt, 1),
                "bytes": len(raw),
                "body": json.loads(raw.decode("utf-8", errors="replace")),
            }
    except urllib.error.HTTPError as e:
        raw = e.read()[:300]
        return {"ok": False, "status": e.code, "err": raw.decode("utf-8", errors="replace")}
    except Exception as e:
        return {"ok": False, "err": str(e)}


def main():
    probes = {}

    # 1. Hyperliquid Spot Meta
    r = fetch("https://api.hyperliquid.xyz/info", "POST", {"type": "spotMetaAndAssetCtxs"})
    if r["ok"]:
        meta, ctxs = r["body"][0], r["body"][1]
        probes["hl_spot"] = {
            "ok": True, "ms": r["ms"], "date_hdr": r["date_hdr"],
            "tokens": len(meta.get("tokens", [])),
            "universe": len(meta.get("universe", [])),
            "ctxs": len(ctxs),
            "sample_tokens": [t.get("name") for t in meta.get("tokens", [])[:15]],
        }
    else:
        probes["hl_spot"] = r

    # 2. Hyperliquid Perp Meta
    r = fetch("https://api.hyperliquid.xyz/info", "POST", {"type": "metaAndAssetCtxs"})
    if r["ok"]:
        meta, ctxs = r["body"][0], r["body"][1]
        probes["hl_perp"] = {
            "ok": True, "ms": r["ms"],
            "universe": len(meta.get("universe", [])),
            "sample": [u.get("name") for u in meta.get("universe", [])[:10]],
        }
    else:
        probes["hl_perp"] = r

    # 3. HyperEVM RPC
    r = fetch("https://rpc.hyperliquid.xyz/evm", "POST", {"jsonrpc": "2.0", "id": 1, "method": "eth_blockNumber", "params": []})
    probes["hyperevm_rpc"] = r

    # 4. GeckoTerminal networks check (hyperevm / sonic / etc)
    r = fetch("https://api.geckoterminal.com/api/v2/networks/hyperevm/pools?page=1")
    if r["ok"]:
        data = r["body"].get("data", [])
        probes["gecko_hyperevm"] = {
            "ok": True, "ms": r["ms"], "pools": len(data),
            "sample": [(p["attributes"]["name"], p["attributes"]["address"], p["relationships"]["dex"]["data"]["id"], p["attributes"].get("reserve_in_usd")) for p in data[:8]],
        }
    else:
        probes["gecko_hyperevm"] = r

    # 5. DexScreener search hyperevm
    r = fetch("https://api.dexscreener.com/latest/dex/search?q=WHYPE")
    if r["ok"]:
        pairs = r["body"].get("pairs", [])
        hevm = [p for p in pairs if p.get("chainId") == "hyperevm"]
        probes["dexscreener_whype"] = {
            "ok": True, "ms": r["ms"], "total": len(pairs), "hyperevm": len(hevm),
            "sample": [(p.get("dexId"), p.get("pairAddress"), p.get("baseToken", {}).get("symbol"), p.get("quoteToken", {}).get("symbol"), p.get("liquidity", {}).get("usd")) for p in hevm[:6]],
        }
    else:
        probes["dexscreener_whype"] = r

    # 6. Pendle v2 chains
    r = fetch("https://api-v2.pendle.finance/core/v1/chains")
    probes["pendle_chains"] = r if not r["ok"] else {"ok": True, "ms": r["ms"], "chains": r["body"]}

    # 7. Morpho Blue GraphQL
    r = fetch("https://blue-api.morpho.org/graphql", "POST", {
        "query": "{ chains { id network } markets(first: 3, orderBy: SupplyAssetsUsd, orderDirection: Desc) { items { uniqueKey loanAsset { symbol } collateralAsset { symbol } lltv state { borrowApy supplyApy supplyAssetsUsd borrowAssetsUsd liquidityAssetsUsd } } } }"
    })
    probes["morpho"] = r if not r["ok"] else {"ok": True, "ms": r["ms"], "data": r["body"].get("data")}

    # 8. DeFiLlama yields
    r = fetch("https://yields.llama.fi/pools")
    if r["ok"]:
        pools = r["body"].get("data", [])
        probes["llama_yields"] = {"ok": True, "ms": r["ms"], "pool_count": len(pools)}
    else:
        probes["llama_yields"] = r

    # 9. Public EVM RPCs for ETH, Arbitrum, Base, Sonic
    rpcs = {
        "ethereum": "https://ethereum-rpc.publicnode.com",
        "arbitrum": "https://arbitrum-one-rpc.publicnode.com",
        "base": "https://base-rpc.publicnode.com",
        "sonic": "https://rpc.soniclabs.com",
    }
    probes["rpcs"] = {}
    for name, url in rpcs.items():
        rr = fetch(url, "POST", {"jsonrpc": "2.0", "id": 1, "method": "eth_blockNumber", "params": []})
        probes["rpcs"][name] = {"ok": rr["ok"], "ms": rr.get("ms"), "res": rr.get("body", {}).get("result") if rr["ok"] else rr.get("err")}

    # 10. KyberSwap / Odos quote API check
    r = fetch("https://aggregator-api.kyberswap.com/ethereum/api/v1/routes?tokenIn=0x7f39C581F595B53c5cb19bD0b3f8dA6c935E2Ca0&tokenOut=0xC02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2&amountIn=10000000000000000000")
    if r["ok"]:
        rs = r["body"].get("data", {}).get("routeSummary", {})
        probes["kyberswap_eth"] = {"ok": True, "ms": r["ms"], "amountOut": rs.get("amountOut"), "gasUsd": rs.get("gasUsd")}
    else:
        probes["kyberswap_eth"] = r

    print(json.dumps(probes, indent=2))


if __name__ == "__main__":
    main()
