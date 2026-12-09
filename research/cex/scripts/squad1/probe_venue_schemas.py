#!/usr/bin/env python3
"""
Squad 1: Fast parallel endpoint reachability & public REST schema probe
across 50+ CEXs and CLOB-DEXs (AU-local, newly discovered 2026 DEXs, Tier-2/3 CEXs, wash-vol suspects).
Strictly read-only, bounded 6s timeouts, logs exact HTTP status/errors loudly.
"""

import concurrent.futures
import json
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path("/Users/eriksreinfelds/Documents/github/rust_crypto_mm")
OUT_PATH = ROOT / "research/cex/raw/squad1/api_reachability_probe.json"

PROBES = [
    # --- AU Local Spot CEXs ---
    ("btc-markets", "https://api.btcmarkets.net/v3/markets"),
    ("btc-markets-book", "https://api.btcmarkets.net/v3/markets/BTC-AUD/orderbook"),
    ("independent-reserve", "https://api.independentreserve.com/Public/GetMarketSummary?primaryCurrencyCode=xbt&secondaryCurrencyCode=aud"),
    ("independent-reserve-book", "https://api.independentreserve.com/Public/GetOrderBook?primaryCurrencyCode=xbt&secondaryCurrencyCode=aud"),
    ("coinjar-exchange", "https://data.exchange.coinjar.com/products"),
    ("coinjar-exchange-book", "https://data.exchange.coinjar.com/products/BTCAUD/book?level=2"),
    # --- Emerging & 2026 CLOB-DEXs ---
    ("extended", "https://api.starknet.extended.exchange/api/v1/info/markets"),
    ("ethereal", "https://api.ethereal.trade/v1/product"),
    ("aevo", "https://api.aevo.xyz/markets"),
    ("grvt", "https://market-data.grvt.io/full/v1/all_instruments"),
    ("orderly", "https://api-evm.orderly.org/v1/public/futures"),
    ("aster", "https://fapi.asterdex.com/fapi/v1/ticker/24hr"),
    ("pacifica", "https://api.pacifica.fi/api/v1/info"),
    ("standx", "https://perps.standx.com/api/query_symbol_info"),
    ("hibachi", "https://data-api.hibachi.xyz/market/exchange-info"),
    ("vest", "https://server-prod.hz.vestmarkets.com/v2/ticker/24hr"),
    ("apex-omni", "https://omni.apex.exchange/api/v3/symbols"),
    ("edgex", "https://pro.edgex.exchange/api/v1/public/meta/getMetaData"),
    ("derive", "https://api.lyra.finance/public/get_all_instruments"),
    ("nado", "https://gateway.prod.nado.xyz/v2/tickers"),
    ("reya", "https://api.reya.xyz/v2/markets"),
    ("cube-exchange", "https://api.cube.exchange/md/v0/parsed/tickers"),
    ("paradex", "https://api.prod.paradex.trade/v1/markets/summary?market=ALL"),
    ("dydx-v4", "https://indexer.dydx.trade/v4/perpetualMarkets"),
    ("dexalot", "https://api.dexalot.com/privapi/trading/pairs"),
    ("evedex", "https://exchange-api.evedex.com/api/market/instrument"),
    ("evedex-alt", "https://api.evedex.com/api/v1/markets"),
    ("bulk", "https://exchange-api.bulk.trade/api/v1/exchangeInfo"),
    ("bulk-alt", "https://api.bulk.trade/api/v1/markets"),
    ("decibel", "https://api.decibel.trade/api/v1/markets"),
    ("risex", "https://api.rise.trade/v1/markets"),
    ("qfex", "https://api.qfex.com/v1/markets"),
    ("sodex", "https://api.sodex.com/api/v1/markets"),
    ("antarctic", "https://api.antarctic.exchange/api/v1/markets"),
    ("ondo-perps", "https://api.ondoperps.xyz/v1/markets"),
    ("demex", "https://api.carbon.network/carbon/market/v1/markets"),
    ("bluefin", "https://dapi.api.sui-prod.bluefin.io/exchangeInfo"),
    ("helix-injective", "https://sentry.lcd.injective.network/injective/exchange/v1beta1/derivative/markets"),
    # --- Tier-2/3 & Wash-Vol Suspect Global CEXs ---
    ("blofin", "https://openapi.blofin.com/api/v1/market/tickers?instType=SWAP"),
    ("phemex", "https://api.phemex.com/md/v3/ticker/24hr/all"),
    ("coinex", "https://api.coinex.com/v2/futures/ticker"),
    ("woox", "https://api.woox.io/v1/public/futures"),
    ("whitebit", "https://whitebit.com/api/v4/public/futures"),
    ("bitfinex", "https://api-pub.bitfinex.com/v2/tickers?symbols=ALL"),
    ("xt-futures", "https://fapi.xt.com/future/market/v1/public/q/tickers"),
    ("lbank-spot", "https://api.lbkex.com/v2/ticker/24hr.do?symbol=all"),
    ("bitrue-spot", "https://openapi.bitrue.com/api/v1/ticker/24hr"),
    ("bitrue-futures", "https://fapi.bitrue.com/fapi/v1/ticker/24hr"),
    ("pionex", "https://api.pionex.com/api/v1/market/tickers"),
    ("toobit-futures", "https://api.toobit.com/quote/v1/contract/ticker/24hr"),
    ("zoomex", "https://openapi.zoomex.com/v5/market/tickers?category=linear"),
    ("poloniex-futures", "https://api.poloniex.com/v3/market/tickers"),
    ("ascendex-futures", "https://ascendex.com/api/pro/v2/futures/ticker"),
    ("bitunix-futures", "https://fapi.bitunix.com/api/v1/futures/market/tickers"),
    ("weex-futures", "https://api-contract.weex.com/capi/v2/market/tickers"),
    ("btse-futures", "https://api.btse.com/futures/api/v2.1/market_summary"),
    ("coinw-futures", "https://api.coinw.com/v1/perpum/instruments"),
    ("digifinex-spot", "https://openapi.digifinex.com/v3/ticker"),
    ("probit-spot", "https://api.probit.com/api/exchange/v1/ticker"),
    ("valr", "https://api.valr.com/v1/public/marketsummary"),
    ("nonkyc", "https://api.nonkyc.io/api/v2/tickers"),
    ("cryptocom", "https://api.crypto.com/exchange/v1/public/get-tickers"),
    ("bitmex", "https://www.bitmex.com/api/v1/instrument/active"),
    ("coincall", "https://api.coincall.com/open/public/summary/v1"),
    ("kcex-futures", "https://contract.kcex.com/api/v1/contract/ticker"),
    ("ourbit-futures", "https://futures.ourbit.com/api/v1/contract/ticker"),
    ("tapbit-futures", "https://openapi.tapbit.com/api/v1/usdt/ticker/list"),
    ("bydfi-futures", "https://quote.bydfi.com/mkpai/depth-v2?businessType=BTC-USDT"),
    ("biconomy-spot", "https://api.biconomy.com/api/v1/tickers"),
    ("hotcoin-spot", "https://api.hotcoinfin.com/v1/market/ticker"),
    ("bigone-spot", "https://big.one/api/v3/asset_pairs/tickers"),
    ("cex-io", "https://trade.cex.io/api/spot/rest-public/get_ticker"),
    ("luno", "https://api.luno.com/api/1/tickers"),
    ("bitvavo", "https://api.bitvavo.com/v2/ticker/book"),
    ("flipster", "https://api.flipster.io/api/v1/market/tickers"),
    ("deepcoin", "https://api.deepcoin.com/deepcoin/market/tickers?instType=SWAP"),
    ("hashkey-global", "https://api-glb.hashkey.com/quote/v1/ticker/24hr"),
]


def probe_one(item):
    name, url = item
    t0 = time.monotonic()
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36",
            "Accept": "application/json",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=6) as resp:
            raw = resp.read(200_000).decode("utf-8", errors="replace")
            ms = round((time.monotonic() - t0) * 1000, 1)
            is_json = False
            snippet = raw[:220].replace("\n", " ")
            try:
                j = json.loads(raw)
                is_json = True
                if isinstance(j, dict):
                    snippet = f"dict keys={list(j.keys())[:8]} sample={str(j)[:160]}"
                elif isinstance(j, list):
                    snippet = f"list len={len(j)} sample={str(j[0])[:160] if j else '[]'}"
            except Exception:
                # Truncated read of huge JSON still starts with { or [
                if raw.lstrip().startswith(("{", "[")):
                    is_json = True
            return {
                "name": name,
                "url": url,
                "ok": True,
                "status": resp.status,
                "ms": ms,
                "is_json": is_json,
                "snippet": snippet,
            }
    except urllib.error.HTTPError as e:
        ms = round((time.monotonic() - t0) * 1000, 1)
        body = ""
        try:
            body = e.read(300).decode("utf-8", errors="replace").replace("\n", " ")
        except Exception:
            pass
        return {
            "name": name,
            "url": url,
            "ok": False,
            "status": e.code,
            "ms": ms,
            "error": f"HTTP {e.code}: {e.reason}",
            "body_snippet": body[:160],
        }
    except Exception as e:
        ms = round((time.monotonic() - t0) * 1000, 1)
        return {
            "name": name,
            "url": url,
            "ok": False,
            "status": None,
            "ms": ms,
            "error": str(e)[:160],
        }


def main():
    results = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=24) as ex:
        for res in ex.map(probe_one, PROBES):
            results.append(res)

    ok_cnt = sum(1 for r in results if r["ok"] and r.get("is_json"))
    out = {
        "generated_utc": datetime.now(timezone.utc).isoformat(),
        "vantage": "Sydney, NSW, Australia",
        "total_probed": len(results),
        "json_200_count": ok_cnt,
        "results": results,
    }
    OUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    with open(OUT_PATH, "w") as f:
        json.dump(out, f, indent=2)
    print(f"Probed {len(results)} endpoints -> {ok_cnt} returned live JSON 200. Saved {OUT_PATH}")
    print("\n=== LIVE JSON 200 ===")
    for r in results:
        if r["ok"] and r.get("is_json"):
            print(f"  OK   {r['name']:<26} {r['ms']:>6.1f}ms  {r['snippet'][:95]}")
    print("\n=== FAILED / NON-200 / GEO-BLOCKED ===")
    for r in results:
        if not (r["ok"] and r.get("is_json")):
            err = r.get("error") or f"status={r.get('status')} non-json"
            print(f"  FAIL {r['name']:<26} {r['ms']:>6.1f}ms  {err[:80]} | {r.get('body_snippet','')[:60]}")


if __name__ == "__main__":
    main()
