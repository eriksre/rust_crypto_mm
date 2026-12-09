#!/usr/bin/env python3
"""Track 4B follow-up:
1. Isolate Pyth Hermes 401 behavior per asset class (BTC/USD vs XAU/USD vs EUR/USD vs NVDA/USD vs WTI).
2. Decode Yahoo Finance protobuf WS frames (live during US market open 14:30 UTC!) to measure exact quote freshness.
3. Verify Binance Futures TradFi perps (XAUUSDT, XAGUSDT, NVDAUSDT, TSLAUSDT, CLUSDT) live spreads/prices vs Swissquote & Hyperliquid.
4. Re-verify Bybit allLiquidation with valid symbols only (confirming single-bad-topic batch rejection trap).
"""
from __future__ import annotations

import asyncio
import base64
import json
import os
import struct
import sys
import time
from collections import Counter
from typing import Any

sys.path.insert(0, os.path.dirname(__file__))
from ws_http_lib import SimpleAsyncWS, capture_ws_stream, http_json, stats_summary, utc_iso

RAW_OUT = "/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/cex/raw/squad4/track4b_followups.json"


def decode_yahoo_pricing_proto(raw_b64: str) -> dict[str, Any]:
    """Minimal protobuf wire decoder for Yahoo Finance PricingData message.
    Known field tags: 1=id(str), 2=price(float), 3=time(sint64), 4=currency(str), 5=exchange(str),
    6=quoteType(varint), 7=marketHours(varint), 8=changePercent(float), 9=dayVolume(sint64),
    12=change(float), 23=bid(float), 24=bidSize(sint64), 25=ask(float), 26=askSize(sint64).
    """
    buf = base64.b64decode(raw_b64)
    i = 0
    n = len(buf)
    out: dict[str, Any] = {}

    def read_varint() -> int:
        nonlocal i
        shift = 0
        val = 0
        while i < n:
            b = buf[i]
            i += 1
            val |= (b & 0x7F) << shift
            if not (b & 0x80):
                break
            shift += 7
        return val

    def unzigzag(v: int) -> int:
        return (v >> 1) ^ -(v & 1)

    while i < n:
        tag = read_varint()
        field = tag >> 3
        wt = tag & 7
        if wt == 0:
            v = read_varint()
            if field == 3:
                out["time_ms"] = unzigzag(v)
            elif field == 7:
                out["marketHours"] = v
            elif field == 9:
                out["dayVolume"] = unzigzag(v)
            elif field == 24:
                out["bidSize"] = unzigzag(v)
            elif field == 26:
                out["askSize"] = unzigzag(v)
        elif wt == 1:
            i += 8
        elif wt == 2:
            ln = read_varint()
            s = buf[i : i + ln].decode("utf-8", errors="replace")
            i += ln
            if field == 1:
                out["id"] = s
            elif field == 4:
                out["currency"] = s
            elif field == 5:
                out["exchange"] = s
        elif wt == 5:
            val_f = struct.unpack("<f", buf[i : i + 4])[0]
            i += 4
            if field == 2:
                out["price"] = round(val_f, 5)
            elif field == 23:
                out["bid"] = round(val_f, 5)
            elif field == 25:
                out["ask"] = round(val_f, 5)
        else:
            break
    return out


def probe_pyth_isolation() -> dict[str, Any]:
    # Well-known Pyth feed IDs + discovered IDs from Track 4
    feeds = {
        "BTC/USD": "e62df6c8b4a85fe1a67db44dc12de5db330f7ac66b72dc658afedf0f4a415b43",
        "XAU/USD": "765d2ba906dbc32ca17cc11f5310a89e9ee1f6420508c63861f2f8ba4ee34bb2",
        "XAG/USD": "f2fb02c32b055c805e7238d628e5e9dadef274376114eb1f012337cabe93871e",
        "EUR/USD": "a995d00bb36a63cef7fd2c287dc105fc8f3d93779f062f09551b0af3e81ec30b",
        "NVDA/USD": "b1073854ed24cbc755dc527418f52b7d271f6cc967bbf8d8129112b18860a593",
        "WTI1M/USD": "a995d00bb36a63cef7fd2c287dc105fc8f3d93779f062f09551b0af3e81ec30b",  # will override from query
    }
    # Discover exact NVDA & WTI IDs via price_feeds
    for lbl, q, at in [("NVDA/USD", "NVDA", "equity"), ("XAU/USD", "XAU", "metal"), ("EUR/USD", "EUR", "fx"), ("WTI1M/USD", "WTI", "commodities")]:
        r = http_json(f"https://hermes.pyth.network/v2/price_feeds?query={q}&asset_type={at}")
        if r.get("ok") and isinstance(r.get("json"), list) and r["json"]:
            feeds[lbl] = r["json"][0]["id"]

    out: dict[str, Any] = {}
    now_s = time.time()
    for lbl, fid in feeds.items():
        r = http_json(f"https://hermes.pyth.network/v2/updates/price/latest?ids[]={fid}&parsed=true")
        entry = {k: r.get(k) for k in ("ok", "status", "rtt_ms", "error", "body_preview")}
        if r.get("ok") and isinstance(r.get("json"), dict):
            parsed = (r["json"].get("parsed") or [])
            if parsed:
                pr = parsed[0].get("price") or {}
                expo = int(pr.get("expo") or 0)
                px = int(pr.get("price") or 0) * (10.0 ** expo)
                conf = int(pr.get("conf") or 0) * (10.0 ** expo)
                pt = int(pr.get("publish_time") or 0)
                entry["price"] = round(px, 6)
                entry["conf_bps"] = round((conf / px) * 10_000.0, 3) if px > 0 else None
                entry["publish_age_s"] = round(now_s - pt, 2)
        out[lbl] = entry
    return out


def probe_binance_tradfi_perps() -> dict[str, Any]:
    syms = ["XAUUSDT", "XAGUSDT", "NVDAUSDT", "TSLAUSDT", "AMZNUSDT", "METAUSDT", "GOOGLUSDT", "AAPLUSDT", "CLUSDT", "SPXUSDT"]
    out: dict[str, Any] = {}
    for sym in syms:
        bt = http_json(f"https://fapi.binance.com/fapi/v1/ticker/bookTicker?symbol={sym}")
        tk = http_json(f"https://fapi.binance.com/fapi/v1/ticker/24hr?symbol={sym}")
        if bt.get("ok") and isinstance(bt.get("json"), dict):
            b = float(bt["json"].get("bidPrice") or 0)
            a = float(bt["json"].get("askPrice") or 0)
            mid = 0.5 * (b + a)
            spd = ((a - b) / mid * 10_000.0) if mid > 0 else None
            t24 = tk.get("json") if tk.get("ok") and isinstance(tk.get("json"), dict) else {}
            out[sym] = {
                "bid": b,
                "ask": a,
                "spread_bps": round(spd, 3) if spd is not None else None,
                "quote_vol_24h_m": round(float(t24.get("quoteVolume") or 0) / 1e6, 2),
                "trades_24h": t24.get("count"),
                "time_age_ms": round(time.time() * 1000.0 - float(bt["json"].get("time") or 0), 1),
            }
        else:
            out[sym] = {"error": bt.get("error")}
    return out


async def probe_yahoo_ws_decoded(duration_s: float = 12.0) -> dict[str, Any]:
    sub = json.dumps({"subscribe": ["NVDA", "TSLA", "SPY", "GC=F", "SI=F", "CL=F", "EURUSD=X", "JPY=X"]})
    by_sym: Counter[str] = Counter()
    lags_by_sym: dict[str, list[float]] = {}
    samples_by_sym: dict[str, Any] = {}

    def on_frame(txt: str, op: int, wall_ms: float, ws: SimpleAsyncWS) -> None:
        try:
            dec = decode_yahoo_pricing_proto(txt.strip())
        except Exception:
            return
        sym = dec.get("id", "unknown")
        by_sym[sym] += 1
        tms = dec.get("time_ms")
        if isinstance(tms, int) and tms > 1_000_000_000_000:
            lags_by_sym.setdefault(sym, []).append(wall_ms - float(tms))
        if sym not in samples_by_sym:
            samples_by_sym[sym] = dec

    r = await capture_ws_stream("yahoo_ws_decoded", "wss://streamer.finance.yahoo.com/", [sub], duration_s=duration_s, on_frame=on_frame, sample_limit=2)
    r.pop("_custom_records", None)
    r["counts_by_symbol"] = dict(by_sym)
    r["lags_ms_by_symbol"] = {k: stats_summary(v) for k, v in lags_by_sym.items()}
    r["decoded_samples"] = samples_by_sym
    return r


async def probe_bybit_all_liq_valid(duration_s: float = 20.0) -> dict[str, Any]:
    syms = [
        "BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "DOGEUSDT", "SUIUSDT",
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

    r = await capture_ws_stream("bybit_allLiquidation_valid", "wss://stream.bybit.com/v5/public/linear", [sub], duration_s=duration_s, on_frame=on_frame, sample_limit=2)
    r.pop("_custom_records", None)
    r["acks"] = acks
    r["counts"] = dict(counts)
    r["liq_samples"] = liqs
    r["lags_ms"] = stats_summary(lags)
    return r


async def main() -> None:
    pyth_iso = probe_pyth_isolation()
    bn_tf = probe_binance_tradfi_perps()
    y_ws, bb_liq = await asyncio.gather(
        probe_yahoo_ws_decoded(12.0),
        probe_bybit_all_liq_valid(20.0),
    )
    out = {
        "captured_utc": utc_iso(),
        "vantage": "Sydney AU (local macOS)",
        "pyth_per_feed_isolation": pyth_iso,
        "binance_tradfi_perps": bn_tf,
        "yahoo_ws_decoded": y_ws,
        "bybit_allLiquidation_valid": bb_liq,
    }
    with open(RAW_OUT, "w") as f:
        json.dump(out, f, indent=2)
    print(f"[Track 4B] Saved {RAW_OUT} ({os.path.getsize(RAW_OUT)} bytes)")
    print("  Pyth isolation:", {k: (v.get("ok"), v.get("status"), v.get("price"), v.get("publish_age_s"), v.get("body_preview")) for k, v in pyth_iso.items()})
    print("  Binance TradFi:", {k: (v.get("bid"), v.get("spread_bps"), v.get("quote_vol_24h_m")) for k, v in bn_tf.items()})
    print("  Yahoo WS decoded:", y_ws.get("counts_by_symbol"), "lags=", y_ws.get("lags_ms_by_symbol"))
    print("  Bybit valid allLiq:", bb_liq.get("acks"), "counts=", bb_liq.get("counts"), "samples=", len(bb_liq.get("liq_samples", [])))


if __name__ == "__main__":
    asyncio.run(main())
