#!/usr/bin/env python3
"""Track 2: Live-probe native liquidation (forceOrder), open interest, mark/index/funding WS & REST feeds
across Binance Futures, Bybit Linear, OKX Swap, Gate.io Futures, Hyperliquid, and Lighter.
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
from ws_http_lib import SimpleAsyncWS, capture_ws_stream, http_json, stats_summary, utc_iso

RAW_OUT = "/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/cex/raw/squad4/track2_liq_oi_funding.json"


def probe_rest_oi_funding() -> dict[str, Any]:
    out: dict[str, Any] = {}
    endpoints = {
        "binance_oi_btc": ("GET", "https://fapi.binance.com/fapi/v1/openInterest?symbol=BTCUSDT", None),
        "binance_oi_hist_5m": ("GET", "https://fapi.binance.com/futures/data/openInterestHist?symbol=BTCUSDT&period=5m&limit=3", None),
        "binance_premium_index_all": ("GET", "https://fapi.binance.com/fapi/v1/premiumIndex", None),
        "binance_funding_info": ("GET", "https://fapi.binance.com/fapi/v1/fundingInfo", None),
        "bybit_tickers_btc": ("GET", "https://api.bybit.com/v5/market/tickers?category=linear&symbol=BTCUSDT", None),
        "bybit_oi_5m": ("GET", "https://api.bybit.com/v5/market/open-interest?category=linear&symbol=BTCUSDT&intervalTime=5min&limit=3", None),
        "okx_liq_orders_swap": ("GET", "https://www.okx.com/api/v5/public/liquidation-orders?instType=SWAP&uly=BTC-USDT&state=filled&limit=3", None),
        "okx_oi_btc": ("GET", "https://www.okx.com/api/v5/public/open-interest?instType=SWAP&instId=BTC-USDT-SWAP", None),
        "okx_funding_btc": ("GET", "https://www.okx.com/api/v5/public/funding-rate?instId=BTC-USDT-SWAP", None),
        "gate_fx_liq_orders_btc": ("GET", "https://fx-api.gateio.ws/api/v4/futures/usdt/liq_orders?contract=BTC_USDT&limit=3", None),
        "gate_fx_contract_btc": ("GET", "https://fx-api.gateio.ws/api/v4/futures/usdt/contracts/BTC_USDT", None),
        "hyperliquid_predicted_fundings": ("POST", "https://api.hyperliquid.xyz/info", {"type": "predictedFundings"}),
        "lighter_funding_rates": ("GET", "https://mainnet.zklighter.elliot.ai/api/v1/funding-rates", None),
    }
    for name, (method, url, body) in endpoints.items():
        r = http_json(url, method=method, body=body, timeout=10.0)
        entry: dict[str, Any] = {k: r.get(k) for k in ("ok", "status", "rtt_ms", "bytes", "headers", "error", "body_preview")}
        j = r.get("json")
        if isinstance(j, list):
            entry["item_count"] = len(j)
            entry["sample"] = j[:2]
        elif isinstance(j, dict):
            # Compact large dicts
            if name == "lighter_funding_rates" and isinstance(j.get("funding_rates"), list):
                entry["item_count"] = len(j["funding_rates"])
                entry["sample"] = j["funding_rates"][:3]
            else:
                entry["sample"] = j
        out[name] = entry
    return out


async def probe_binance_ws(duration_s: float = 20.0) -> dict[str, Any]:
    # Test BOTH /stream (combined) and /market/stream (M-002 split!)
    url = "wss://fstream.binance.com/stream?streams=!forceOrder@arr/btcusdt@markPrice@1s/ethusdt@markPrice@1s/solusdt@markPrice@1s/!markPrice@arr@1s"
    counts: Counter[str] = Counter()
    samples_by_stream: dict[str, Any] = {}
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
            if st not in samples_by_stream:
                samples_by_stream[st] = data
        elif st == "!markPrice@arr@1s" and isinstance(data, list):
            if data and isinstance(data[0], dict) and isinstance(data[0].get("E"), (int, float)):
                lags_ms.setdefault("!markPrice@arr@1s", []).append(wall_ms - float(data[0]["E"]))
            if st not in samples_by_stream:
                samples_by_stream[st] = {"array_len": len(data), "elem_0": data[0] if data else None}

    res = await capture_ws_stream("binance_futures_liq_mark", url, [], duration_s=duration_s, on_frame=on_frame, sample_limit=3)
    res.pop("_custom_records", None)
    res["counts_by_stream"] = dict(counts)
    res["force_order_count"] = counts.get("!forceOrder@arr", 0)
    res["force_order_samples"] = force_orders
    res["samples_by_stream"] = samples_by_stream
    res["lags_ms"] = {k: stats_summary(v) for k, v in lags_ms.items()}
    return res


async def probe_bybit_ws(duration_s: float = 20.0) -> dict[str, Any]:
    # Test both allLiquidation (v5 replacement) and legacy liquidation topic to see exact exchange behavior
    subs = [
        json.dumps(
            {
                "op": "subscribe",
                "args": [
                    "allLiquidation.BTCUSDT",
                    "allLiquidation.ETHUSDT",
                    "allLiquidation.SOLUSDT",
                    "allLiquidation.DOGEUSDT",
                    "allLiquidation.XRPUSDT",
                    "tickers.BTCUSDT",
                    "tickers.ETHUSDT",
                    "tickers.SOLUSDT",
                ],
            }
        ),
        json.dumps({"op": "subscribe", "args": ["liquidation.BTCUSDT"]}),
    ]
    counts: Counter[str] = Counter()
    acks: list[dict[str, Any]] = []
    samples: dict[str, Any] = {}
    lags_ms: dict[str, list[float]] = {}
    liq_samples: list[dict[str, Any]] = []

    def on_frame(txt: str, op: int, wall_ms: float, ws: SimpleAsyncWS) -> None:
        try:
            d = json.loads(txt)
        except Exception:
            return
        if "success" in d or d.get("op") == "subscribe":
            acks.append(d)
            return
        topic = d.get("topic", "other")
        counts[topic] += 1
        ts = d.get("ts")
        if isinstance(ts, (int, float)):
            bucket = "allLiquidation" if topic.startswith("allLiquidation") else "tickers"
            lags_ms.setdefault(bucket, []).append(wall_ms - float(ts))
        if topic.startswith("allLiquidation") and len(liq_samples) < 5:
            liq_samples.append(d)
        if topic not in samples:
            samples[topic] = d

    res = await capture_ws_stream("bybit_linear_liq_tickers", "wss://stream.bybit.com/v5/public/linear", subs, duration_s=duration_s, on_frame=on_frame, sample_limit=3)
    res.pop("_custom_records", None)
    res["acks"] = acks
    res["counts_by_topic"] = dict(counts)
    res["liq_samples"] = liq_samples
    res["samples_by_topic"] = samples
    res["lags_ms"] = {k: stats_summary(v) for k, v in lags_ms.items()}
    return res


async def probe_okx_ws(duration_s: float = 20.0) -> dict[str, Any]:
    subs = [
        json.dumps(
            {
                "op": "subscribe",
                "args": [
                    {"channel": "liquidation-orders", "instType": "SWAP"},
                    {"channel": "open-interest", "instId": "BTC-USDT-SWAP"},
                    {"channel": "open-interest", "instId": "ETH-USDT-SWAP"},
                    {"channel": "funding-rate", "instId": "BTC-USDT-SWAP"},
                    {"channel": "mark-price", "instId": "BTC-USDT-SWAP"},
                    {"channel": "index-tickers", "instId": "BTC-USDT"},
                ],
            }
        )
    ]
    counts: Counter[str] = Counter()
    acks: list[dict[str, Any]] = []
    samples: dict[str, Any] = {}
    lags_ms: dict[str, list[float]] = {}
    liq_samples: list[dict[str, Any]] = []

    def on_frame(txt: str, op: int, wall_ms: float, ws: SimpleAsyncWS) -> None:
        try:
            d = json.loads(txt)
        except Exception:
            return
        if "event" in d:
            acks.append(d)
            return
        ch = (d.get("arg") or {}).get("channel", "other")
        counts[ch] += 1
        data = d.get("data") or []
        if data and isinstance(data[0], dict):
            ts_raw = data[0].get("ts")
            if ts_raw and str(ts_raw).isdigit():
                lags_ms.setdefault(ch, []).append(wall_ms - float(ts_raw))
        if ch == "liquidation-orders" and len(liq_samples) < 5:
            liq_samples.append(d)
        if ch not in samples:
            samples[ch] = d

    res = await capture_ws_stream("okx_swap_liq_oi_funding", "wss://ws.okx.com:443/ws/v5/public", subs, duration_s=duration_s, on_frame=on_frame, sample_limit=3)
    res.pop("_custom_records", None)
    res["acks"] = acks
    res["counts_by_channel"] = dict(counts)
    res["liq_samples"] = liq_samples
    res["samples_by_channel"] = samples
    res["lags_ms"] = {k: stats_summary(v) for k, v in lags_ms.items()}
    return res


async def probe_gate_ws(duration_s: float = 15.0) -> dict[str, Any]:
    now_s = int(time.time())
    subs = [
        json.dumps({"time": now_s, "channel": "futures.tickers", "event": "subscribe", "payload": ["BTC_USDT", "ETH_USDT", "SOL_USDT"]}),
        # Test whether Gate has a public liquidation WS channel
        json.dumps({"time": now_s, "channel": "futures.public_liquidates", "event": "subscribe", "payload": ["BTC_USDT"]}),
    ]
    counts: Counter[str] = Counter()
    acks: list[dict[str, Any]] = []
    samples: dict[str, Any] = {}
    lags_ms: list[float] = []

    def on_frame(txt: str, op: int, wall_ms: float, ws: SimpleAsyncWS) -> None:
        try:
            d = json.loads(txt)
        except Exception:
            return
        ch = d.get("channel", "other")
        ev = d.get("event", "")
        if ev == "subscribe":
            acks.append(d)
            return
        counts[f"{ch}:{ev}"] += 1
        tms = d.get("time_ms")
        if isinstance(tms, (int, float)):
            lags_ms.append(wall_ms - float(tms))
        if ch not in samples:
            samples[ch] = d

    res = await capture_ws_stream("gate_futures_tickers_liq", "wss://fx-ws.gateio.ws/v4/ws/usdt", subs, duration_s=duration_s, on_frame=on_frame, sample_limit=3)
    res.pop("_custom_records", None)
    res["acks"] = acks
    res["counts_by_channel"] = dict(counts)
    res["samples_by_channel"] = samples
    res["lags_ms"] = stats_summary(lags_ms)
    return res


async def probe_hyperliquid_ws(duration_s: float = 15.0) -> dict[str, Any]:
    subs = [
        json.dumps({"method": "subscribe", "subscription": {"type": "activeAssetCtx", "coin": "BTC"}}),
        json.dumps({"method": "subscribe", "subscription": {"type": "activeAssetCtx", "coin": "ETH"}}),
        json.dumps({"method": "subscribe", "subscription": {"type": "activeAssetCtx", "coin": "SOL"}}),
        json.dumps({"method": "subscribe", "subscription": {"type": "activeAssetCtx", "coin": "xyz:NVDA"}}),
        json.dumps({"method": "subscribe", "subscription": {"type": "trades", "coin": "BTC"}}),
    ]
    counts: Counter[str] = Counter()
    samples: dict[str, Any] = {}
    inter_arrival_ms: dict[str, list[float]] = {}
    last_ts: dict[str, float] = {}

    def on_frame(txt: str, op: int, wall_ms: float, ws: SimpleAsyncWS) -> None:
        try:
            d = json.loads(txt)
        except Exception:
            return
        ch = d.get("channel", "other")
        data = d.get("data")
        key = ch
        if ch == "activeAssetCtx" and isinstance(data, dict):
            key = f"activeAssetCtx:{data.get('coin')}"
        counts[key] += 1
        if key in last_ts:
            inter_arrival_ms.setdefault(key, []).append(wall_ms - last_ts[key])
        last_ts[key] = wall_ms
        if key not in samples and ch != "subscriptionResponse":
            samples[key] = d

    res = await capture_ws_stream("hyperliquid_activeAssetCtx", "wss://api.hyperliquid.xyz/ws", subs, duration_s=duration_s, on_frame=on_frame, sample_limit=3)
    res.pop("_custom_records", None)
    res["counts_by_key"] = dict(counts)
    res["inter_arrival_ms"] = {k: stats_summary(v) for k, v in inter_arrival_ms.items()}
    res["samples_by_key"] = samples
    return res


async def probe_lighter_ws(duration_s: float = 15.0) -> dict[str, Any]:
    subs = [
        json.dumps({"type": "subscribe", "channel": "market_stats/1"}),  # BTC
        json.dumps({"type": "subscribe", "channel": "market_stats/0"}),  # ETH
        json.dumps({"type": "subscribe", "channel": "market_stats/all"}),
        json.dumps({"type": "subscribe", "channel": "trade/1"}),
        json.dumps({"type": "subscribe", "channel": "trade/0"}),
    ]
    counts: Counter[str] = Counter()
    samples: dict[str, Any] = {}
    liq_trade_hits = 0
    trade_frames_with_liq_key = 0
    inter_arrival_ms: dict[str, list[float]] = {}
    last_ts: dict[str, float] = {}

    async def on_frame(txt: str, op: int, wall_ms: float, ws: SimpleAsyncWS) -> None:
        nonlocal liq_trade_hits, trade_frames_with_liq_key
        try:
            d = json.loads(txt)
        except Exception:
            return
        t = d.get("type", "other")
        if t == "ping":
            await ws.send_text(json.dumps({"type": "pong"}))
            return
        ch = d.get("channel") or t
        key = f"{t}:{ch}"
        counts[key] += 1
        if key in last_ts:
            inter_arrival_ms.setdefault(key, []).append(wall_ms - last_ts[key])
        last_ts[key] = wall_ms
        if "liquidation_trades" in d:
            trade_frames_with_liq_key += 1
            lt = d.get("liquidation_trades") or []
            if lt:
                liq_trade_hits += len(lt)
                samples["liquidation_trade_sample"] = d
        if key not in samples:
            # Trim huge market_stats/all payloads
            if isinstance(d.get("market_stats"), dict) and len(d["market_stats"]) > 15:
                # Could be dict of market_id -> stats or single market_stats object
                first_val = next(iter(d["market_stats"].values()))
                if isinstance(first_val, dict):
                    first_k = next(iter(d["market_stats"].keys()))
                    samples[key] = {
                        "type": t,
                        "channel": ch,
                        "market_count": len(d["market_stats"]),
                        "sample_entry": {first_k: first_val},
                    }
                else:
                    samples[key] = d
            else:
                samples[key] = {k: (v[:2] if isinstance(v, list) and len(v) > 2 else v) for k, v in d.items()}

    res = await capture_ws_stream("lighter_market_stats_trades", "wss://mainnet.zklighter.elliot.ai/stream", subs, duration_s=duration_s, on_frame=on_frame, sample_limit=3)
    res.pop("_custom_records", None)
    res["counts_by_key"] = dict(counts)
    res["trade_frames_with_liquidation_trades_key"] = trade_frames_with_liq_key
    res["liquidation_trade_hits"] = liq_trade_hits
    res["inter_arrival_ms"] = {k: stats_summary(v) for k, v in inter_arrival_ms.items()}
    res["samples_by_key"] = samples
    return res


async def main() -> None:
    print("[Track 2] Probing REST OI/Funding/Liq endpoints...")
    rest = probe_rest_oi_funding()
    print("[Track 2] Probing 6 exchange WS feeds in parallel (15-20s)...")
    bn, bb, okx, gate, hl, lt = await asyncio.gather(
        probe_binance_ws(20.0),
        probe_bybit_ws(20.0),
        probe_okx_ws(20.0),
        probe_gate_ws(15.0),
        probe_hyperliquid_ws(15.0),
        probe_lighter_ws(15.0),
    )
    out = {
        "captured_utc": utc_iso(),
        "vantage": "Sydney AU (local macOS)",
        "rest_probes": rest,
        "ws_probes": {
            "binance_futures": bn,
            "bybit_linear": bb,
            "okx_swap": okx,
            "gate_futures": gate,
            "hyperliquid": hl,
            "lighter": lt,
        },
    }
    with open(RAW_OUT, "w") as f:
        json.dump(out, f, indent=2)
    print(f"[Track 2] Saved {RAW_OUT} ({os.path.getsize(RAW_OUT)} bytes)")
    for k, v in out["ws_probes"].items():
        print(f"  {k:18s} ok={v.get('ok')} frames={v.get('frames')} hz={v.get('hz')} err={v.get('error')}")


if __name__ == "__main__":
    asyncio.run(main())
