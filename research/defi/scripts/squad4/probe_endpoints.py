#!/usr/bin/env python3
"""Quick read-only schema & reachability probe for Squad 4 endpoints."""
import json
import urllib.request
import urllib.error
import time

UA = "rust-crypto-mm-research/0.1"

def fetch(url, payload=None, timeout=10):
    headers = {"User-Agent": UA, "Accept": "application/json"}
    data = None
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers)
    t0 = time.monotonic()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            dt = (time.monotonic() - t0) * 1000
            return resp.status, dt, raw
    except urllib.error.HTTPError as e:
        dt = (time.monotonic() - t0) * 1000
        return e.code, dt, e.read()[:300]
    except Exception as e:
        dt = (time.monotonic() - t0) * 1000
        return f"ERR:{type(e).__name__}:{e}", dt, b""

probes = [
    ("HL_perpDexs", "https://api.hyperliquid.xyz/info", {"type": "perpDexs"}),
    ("HL_metaAndAssetCtxs", "https://api.hyperliquid.xyz/info", {"type": "metaAndAssetCtxs"}),
    ("DeepBook_pools", "https://deepbook-indexer.mainnet.mystenlabs.com/get_pools", None),
    ("DeepBook_summary", "https://deepbook-indexer.mainnet.mystenlabs.com/summary", None),
    ("Lighter_orderBooks", "https://mainnet.zklighter.elliot.ai/api/v1/orderBooks", None),
    ("Lighter_orderBookDetails", "https://mainnet.zklighter.elliot.ai/api/v1/orderBookDetails", None),
    ("Drift_velocity_l2_SOL", "https://dlob.velocity.exchange/l2?marketName=SOL-PERP&depth=5&includeOracle=true&includeVamm=true", None),
    ("Drift_data_contracts", "https://data.api.drift.trade/contracts", None),
    ("Drift_velocity_contracts", "https://dlob.velocity.exchange/markets", None),
    ("Kuru_markets_api", "https://api.mainnet.kuru.io/api/v2/markets", None),
    ("Kuru_markets_v1", "https://api.mainnet.kuru.io/markets", None),
    ("Kuru_gw_markets", "https://gateway.mainnet.kuru.io/api/v1/markets", None),
    ("Gate_spot_tickers_head", "https://api.gateio.ws/api/v4/spot/tickers?currency_pair=AERO_USDT", None),
    ("Binance_bookTicker_BTC", "https://api.binance.com/api/v3/ticker/bookTicker?symbol=BTCUSDT", None),
    ("MEXC_bookTicker_BTC", "https://api.mexc.com/api/v3/ticker/bookTicker?symbol=BTCUSDT", None),
    ("GeckoTerminal_networks", "https://api.geckoterminal.com/api/v2/networks?page=1", None),
    ("DexScreener_search_AERO", "https://api.dexscreener.com/latest/dex/search?q=AERO%20USDC", None),
]

for name, url, payload in probes:
    st, dt, raw = fetch(url, payload)
    snippet = raw[:280].decode("utf-8", errors="replace").replace("\n", " ")
    print(f"[{name}] status={st} rtt={dt:.0f}ms len={len(raw)} :: {snippet}")
