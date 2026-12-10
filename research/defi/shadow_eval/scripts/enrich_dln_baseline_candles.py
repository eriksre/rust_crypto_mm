#!/usr/bin/env python3
"""
Enrich the 100 consecutive 6-chain EVM->EVM DLN baseline orders (12.81h window)
with exact creation-minute (1m candle) Binance spot & Hyperliquid perp reference prices
so cross-asset margins are valued at exact creation-time prices (solving H13).
"""
import json
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone

IN_PATH = "research/defi/shadow_eval/raw/dln_baseline_100_verified.json"
OUT_PATH = "research/defi/shadow_eval/raw/dln_baseline_100_priced.json"

BINANCE_SYMS = {
    "ETH": "ETHUSDT",
    "BTC": "BTCUSDT",
    "BNB": "BNBUSDT",
    "AVAX": "AVAXUSDT",
    "POL": "POLUSDT",
    "USDC": "USDCUSDT",
}
HL_SYMS = ["ETH", "BTC", "BNB", "AVAX", "HYPE", "POL"]


def http_json(url: str, payload=None, timeout=15):
    data = json.dumps(payload).encode() if payload is not None else None
    headers = {"User-Agent": "rust-crypto-mm-shadow-eval/1.0"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode())


def fetch_binance_1m_series(symbol: str, start_ms: int, end_ms: int):
    # Fetch in chunks of 1000 1m candles (~16.6h, covers entire 12.81h in 1 call!)
    url = "https://api.binance.com/api/v3/klines?" + urllib.parse.urlencode(
        {"symbol": symbol, "interval": "1m", "startTime": start_ms, "endTime": end_ms, "limit": 1000}
    )
    rows = http_json(url)
    out = {}
    for k in rows:
        t_min = int(k[0]) // 60000
        # Store open, high, low, close, and mid=(o+c)/2
        o, h, l, c = float(k[1]), float(k[2]), float(k[3]), float(k[4])
        out[t_min] = {"o": o, "h": h, "l": l, "c": c, "mid": round((o + c) / 2.0, 8)}
    return out


def fetch_hl_1m_series(coin: str, start_ms: int, end_ms: int):
    rows = http_json(
        "https://api.hyperliquid.xyz/info",
        {"type": "candleSnapshot", "req": {"coin": coin, "interval": "1m", "startTime": start_ms, "endTime": end_ms}},
    )
    out = {}
    for k in rows:
        t_min = int(k["t"]) // 60000
        o, h, l, c = float(k["o"]), float(k["h"]), float(k["l"]), float(k["c"])
        out[t_min] = {"o": o, "h": h, "l": l, "c": c, "mid": round((o + c) / 2.0, 8)}
    return out


def main():
    orders = json.load(open(IN_PATH))
    ts_list = [o["creation_ts"] for o in orders if o.get("creation_ts")]
    min_ts = min(ts_list) - 120
    max_ts = max(ts_list) + 120
    start_ms = int(min_ts * 1000)
    end_ms = int(max_ts * 1000)
    print(f"Fetching 1m candles for {len(orders)} orders spanning {min_ts}..{max_ts} ({(max_ts-min_ts)/3600:.2f}h)...")

    bn_series = {}
    for k, sym in BINANCE_SYMS.items():
        bn_series[k] = fetch_binance_1m_series(sym, start_ms, end_ms)
        print(f"  Binance {sym}: {len(bn_series[k])} 1m candles")
        time.sleep(0.1)

    hl_series = {}
    for coin in HL_SYMS:
        hl_series[coin] = fetch_hl_1m_series(coin, start_ms, end_ms)
        print(f"  Hyperliquid {coin}: {len(hl_series[coin])} 1m candles")
        time.sleep(0.1)

    for o in orders:
        cts = o.get("creation_ts")
        t_min = int(cts) // 60 if cts else None
        bn_px = {}
        hl_px = {}
        if t_min is not None:
            for k, ser in bn_series.items():
                c = ser.get(t_min) or ser.get(t_min - 1) or ser.get(t_min + 1)
                if c:
                    bn_px[k] = c
            for k, ser in hl_series.items():
                c = ser.get(t_min) or ser.get(t_min - 1) or ser.get(t_min + 1)
                if c:
                    hl_px[k] = c
        o["creation_min_binance_1m"] = bn_px
        o["creation_min_hl_1m"] = hl_px

    with open(OUT_PATH, "w") as f:
        json.dump(
            {
                "utc": datetime.now(timezone.utc).isoformat(),
                "window_start_ts": min(ts_list),
                "window_end_ts": max(ts_list),
                "window_hours": round((max(ts_list) - min(ts_list)) / 3600.0, 4),
                "order_count": len(orders),
                "orders": orders,
            },
            f,
            indent=2,
        )
    print(f"Saved {OUT_PATH}")


if __name__ == "__main__":
    main()
