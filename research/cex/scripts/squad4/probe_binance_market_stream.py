#!/usr/bin/env python3
"""Follow-up verification: Binance Futures /market/stream vs /stream (M-002 split) for !forceOrder@arr & markPrice@1s,
plus Bybit allLiquidation across top-20 active alts and Gate.io liquidation channel verification.
"""
from __future__ import annotations

import asyncio
import json
import os
import sys
import time
from collections import Counter
from typing import Any

sys.path.insert(0, os.path.dirname(__file__))
from ws_http_lib import SimpleAsyncWS, capture_ws_stream, stats_summary, utc_iso

RAW_OUT = "/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/cex/raw/squad4/track2b_binance_market_stream.json"


async def probe_binance_market_stream(duration_s: float = 20.0) -> dict[str, Any]:
    # Per M-002: forceOrder and markPrice live on /market/stream (and /ws), NOT /public/stream or /stream!
    url = "wss://fstream.binance.com/market/stream?streams=!forceOrder@arr/btcusdt@markPrice@1s/ethusdt@markPrice@1s/!markPrice@arr@1s"
    counts: Counter[str] = Counter()
    samples: dict[str, Any] = {}
    lags_ms: dict[str, list[float]] = {}
    force_orders: list[dict[str, Any]] = []

    def on_frame(txt: str, op: int, wall_ms: float, ws: SimpleAsyncWS) -> None:
        try:
            d = json.loads(txt)
        except Exception:
            return
        st = d.get("stream", "unknown")
        counts[st] += 1
        data = d.get("data")
        if st == "!forceOrder@arr" and isinstance(data, dict):
            ev_ts = data.get("E")
            if isinstance(ev_ts, (int, float)):
                lags_ms.setdefault(st, []).append(wall_ms - float(ev_ts))
            if len(force_orders) < 5:
                force_orders.append(data)
        elif st.endswith("@markPrice@1s") and isinstance(data, dict):
            ev_ts = data.get("E")
            if isinstance(ev_ts, (int, float)):
                lags_ms.setdefault("markPrice@1s", []).append(wall_ms - float(ev_ts))
            if st not in samples:
                samples[st] = data
        elif st == "!markPrice@arr@1s" and isinstance(data, list):
            if data and isinstance(data[0], dict) and isinstance(data[0].get("E"), (int, float)):
                lags_ms.setdefault("!markPrice@arr@1s", []).append(wall_ms - float(data[0]["E"]))
            if st not in samples:
                samples[st] = {"array_len": len(data), "elem_0": data[0] if data else None}

    r = await capture_ws_stream("binance_market_stream", url, [], duration_s=duration_s, on_frame=on_frame, sample_limit=2)
    r.pop("_custom_records", None)
    r["counts_by_stream"] = dict(counts)
    r["force_order_count"] = counts.get("!forceOrder@arr", 0)
    r["force_order_samples"] = force_orders
    r["samples_by_stream"] = samples
    r["lags_ms"] = {k: stats_summary(v) for k, v in lags_ms.items()}
    return r


async def probe_binance_public_stream_negative(duration_s: float = 5.0) -> dict[str, Any]:
    """Explicit negative control: confirm /public/stream silently drops !forceOrder@arr & markPrice@1s."""
    url = "wss://fstream.binance.com/public/stream?streams=!forceOrder@arr/btcusdt@markPrice@1s"
    r = await capture_ws_stream("binance_public_stream_neg_ctrl", url, [], duration_s=duration_s, sample_limit=2)
    r.pop("_custom_records", None)
    return r


async def probe_bybit_all_liq_wide(duration_s: float = 20.0) -> dict[str, Any]:
    """Subscribe to allLiquidation across 20 high-activity linear perps to capture live frames."""
    syms = [
        "BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "DOGEUSDT", "SUIUSDT", "PEPEUSDT",
        "1000PEPEUSDT", "WIFUSDT", "LINKUSDT", "AVAXUSDT", "ADAUSDT", "HYPEUSDT",
        "TRUMPUSDT", "TAOUSDT", "ZETAUSDT", "IOTXUSDT", "NEARUSDT", "LTCUSDT", "BNBUSDT",
    ]
    sub = json.dumps({"op": "subscribe", "args": [f"allLiquidation.{s}" for s in syms]})
    acks: list[Any] = []
    liqs: list[Any] = []
    counts: Counter[str] = Counter()
    lags: list[float] = []

    def on_frame(txt: str, op: int, wall_ms: float, ws: SimpleAsyncWS) -> None:
        try:
            d = json.loads(txt)
        except Exception:
            return
        if "success" in d:
            acks.append(d)
            return
        topic = d.get("topic", "other")
        counts[topic] += 1
        if isinstance(d.get("ts"), (int, float)):
            lags.append(wall_ms - float(d["ts"]))
        if len(liqs) < 5:
            liqs.append(d)

    r = await capture_ws_stream("bybit_allLiquidation_20syms", "wss://stream.bybit.com/v5/public/linear", [sub], duration_s=duration_s, on_frame=on_frame, sample_limit=3)
    r.pop("_custom_records", None)
    r["acks"] = acks
    r["counts"] = dict(counts)
    r["liq_samples"] = liqs
    r["lags_ms"] = stats_summary(lags)
    return r


async def main() -> None:
    bn_mkt, bn_pub, bb_liq = await asyncio.gather(
        probe_binance_market_stream(20.0),
        probe_binance_public_stream_negative(5.0),
        probe_bybit_all_liq_wide(20.0),
    )
    out = {
        "captured_utc": utc_iso(),
        "vantage": "Sydney AU (local macOS)",
        "binance_market_stream": bn_mkt,
        "binance_public_stream_negative_control": bn_pub,
        "bybit_allLiquidation_20syms": bb_liq,
    }
    with open(RAW_OUT, "w") as f:
        json.dump(out, f, indent=2)
    print(f"[Track 2B] Saved {RAW_OUT} ({os.path.getsize(RAW_OUT)} bytes)")
    print("  binance /market/stream:", bn_mkt.get("frames"), "counts=", bn_mkt.get("counts_by_stream"), "forceOrders=", bn_mkt.get("force_order_count"))
    print("  binance /public/stream (neg ctrl):", bn_pub.get("frames"))
    print("  bybit allLiquidation (20 syms):", bb_liq.get("frames"), "counts=", bb_liq.get("counts"))


if __name__ == "__main__":
    asyncio.run(main())
