#!/usr/bin/env python3
"""Track 1: Live-probe Korean KRW (Upbit, Bithumb) & Japanese JPY (bitFlyer, bitbank) direct spot WS/REST feeds.
Also cross-matches KRW top-volume altcoins against AU-tradable perp venues from our Tokyo scan.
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

RAW_OUT = "/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/cex/raw/squad4/track1_krw_jpy.json"
MARKETS_REF = "/Users/eriksreinfelds/Documents/github/rust_crypto_mm/experiments/probes/20261209T115148Z-markets.json"


def load_au_perp_bases() -> dict[str, set[str]]:
    """Load symbol sets by venue from our existing Tokyo 16-venue perp market scan."""
    out: dict[str, set[str]] = {}
    if not os.path.exists(MARKETS_REF):
        return out
    with open(MARKETS_REF) as f:
        data = json.load(f)
    rep = data.get("report", data)
    # Explore structure flexibly
    markets = rep.get("markets") or rep.get("venues") or []
    if isinstance(markets, list):
        for m in markets:
            if isinstance(m, dict) and "symbol" in m and "venue" in m:
                base = m["symbol"].split("-")[0].split("_")[0].replace("USDT", "").replace("USDC", "").upper()
                out.setdefault(m["venue"], set()).add(base)
            elif isinstance(m, dict) and "venue" in m and "markets" in m:
                v = m["venue"]
                for mk in m["markets"]:
                    sym = mk.get("canonical") or mk.get("symbol") or ""
                    base = sym.split("-")[0].split("_")[0].upper()
                    if base:
                        out.setdefault(v, set()).add(base)
    return out


def fetch_krw_jpy_rest_catalogs() -> dict[str, Any]:
    res: dict[str, Any] = {}
    # 1. Upbit markets + all KRW tickers
    up_mkts = http_json("https://api.upbit.com/v1/market/all?isDetails=true")
    res["upbit_markets_meta"] = {k: up_mkts.get(k) for k in ("ok", "status", "rtt_ms", "bytes", "headers", "error")}
    krw_codes: list[str] = []
    upbit_warnings: list[dict[str, Any]] = []
    if up_mkts.get("ok") and isinstance(up_mkts.get("json"), list):
        for m in up_mkts["json"]:
            code = m.get("market", "")
            if code.startswith("KRW-"):
                krw_codes.append(code)
                ev = m.get("market_event") or {}
                if ev.get("warning") or any((ev.get("caution") or {}).values()):
                    upbit_warnings.append({"market": code, "event": ev})
    res["upbit_krw_count"] = len(krw_codes)
    res["upbit_caution_warning_count"] = len(upbit_warnings)
    res["upbit_caution_samples"] = upbit_warnings[:5]

    up_tickers = http_json("https://api.upbit.com/v1/ticker/all?quote_currencies=KRW")
    res["upbit_ticker_all_meta"] = {k: up_tickers.get(k) for k in ("ok", "status", "rtt_ms", "bytes", "headers", "error")}
    upbit_top: list[dict[str, Any]] = []
    if up_tickers.get("ok") and isinstance(up_tickers.get("json"), list):
        rows = sorted(up_tickers["json"], key=lambda x: float(x.get("acc_trade_price_24h") or 0), reverse=True)
        for r in rows[:30]:
            upbit_top.append(
                {
                    "market": r.get("market"),
                    "base": (r.get("market") or "").replace("KRW-", ""),
                    "trade_price_krw": r.get("trade_price"),
                    "vol_24h_krw_b": round(float(r.get("acc_trade_price_24h") or 0) / 1e9, 2),
                    "vol_24h_usd_m_est": round(float(r.get("acc_trade_price_24h") or 0) / 1400.0 / 1e6, 2),
                    "chg_24h_pct": round(float(r.get("signed_change_rate") or 0) * 100.0, 2),
                }
            )
    res["upbit_top30_krw"] = upbit_top

    # 2. Bithumb v1 market/all + public ticker ALL_KRW
    bt_mkts = http_json("https://api.bithumb.com/v1/market/all?isDetails=true")
    res["bithumb_v1_markets_meta"] = {k: bt_mkts.get(k) for k in ("ok", "status", "rtt_ms", "bytes", "headers", "error")}
    bt_krw_codes: list[str] = []
    if bt_mkts.get("ok") and isinstance(bt_mkts.get("json"), list):
        bt_krw_codes = [m["market"] for m in bt_mkts["json"] if str(m.get("market", "")).startswith("KRW-")]
    res["bithumb_krw_count"] = len(bt_krw_codes)

    bt_tick = http_json("https://api.bithumb.com/public/ticker/ALL_KRW")
    res["bithumb_ticker_meta"] = {k: bt_tick.get(k) for k in ("ok", "status", "rtt_ms", "bytes", "headers", "error")}
    bt_top: list[dict[str, Any]] = []
    if bt_tick.get("ok") and isinstance(bt_tick.get("json"), dict):
        data = bt_tick["json"].get("data") or {}
        rows = []
        for sym, v in data.items():
            if sym == "date" or not isinstance(v, dict):
                continue
            val = float(v.get("acc_trade_value_24H") or 0)
            rows.append((val, sym, v))
        rows.sort(reverse=True)
        for val, sym, v in rows[:25]:
            bt_top.append(
                {
                    "base": sym,
                    "close_krw": v.get("closing_price"),
                    "vol_24h_usd_m_est": round(val / 1400.0 / 1e6, 2),
                    "chg_24h_pct": v.get("fluctate_rate_24H"),
                }
            )
    res["bithumb_top25_krw"] = bt_top

    # 3. bitFlyer + bitbank REST catalogs
    bf_mkts = http_json("https://api.bitflyer.com/v1/getmarkets")
    res["bitflyer_markets_meta"] = {k: bf_mkts.get(k) for k in ("ok", "status", "rtt_ms", "bytes", "error")}
    if bf_mkts.get("ok") and isinstance(bf_mkts.get("json"), list):
        res["bitflyer_market_count"] = len(bf_mkts["json"])
        res["bitflyer_markets_sample"] = bf_mkts["json"][:12]

    bb_ticks = http_json("https://public.bitbank.cc/tickers_jpy")
    res["bitbank_tickers_meta"] = {k: bb_ticks.get(k) for k in ("ok", "status", "rtt_ms", "bytes", "error")}
    if bb_ticks.get("ok") and isinstance(bb_ticks.get("json"), dict):
        items = bb_ticks["json"].get("data") or []
        res["bitbank_jpy_count"] = len(items)
        # Approximate JPY vol = vol * last
        scored = []
        for it in items:
            try:
                jpy_v = float(it.get("vol") or 0) * float(it.get("last") or 0)
            except Exception:
                jpy_v = 0.0
            scored.append((jpy_v, it.get("pair"), it.get("last")))
        scored.sort(reverse=True)
        res["bitbank_top10_jpy"] = [
            {"pair": p, "last_jpy": l, "vol_24h_usd_m_est": round(v / 150.0 / 1e6, 2)} for v, p, l in scored[:10]
        ]

    # 4. Overlap with AU-tradable perps
    perp_by_venue = load_au_perp_bases()
    res["perp_ref_venue_counts"] = {v: len(s) for v, s in sorted(perp_by_venue.items())}
    all_perp_bases = set().union(*perp_by_venue.values()) if perp_by_venue else set()
    up_bases = [x["base"] for x in upbit_top]
    bt_bases = [x["base"] for x in bt_top]
    overlap_details = []
    for item in upbit_top[:25]:
        b = item["base"]
        venues_with = sorted([v for v, s in perp_by_venue.items() if b in s])
        overlap_details.append(
            {
                "base": b,
                "upbit_vol_usd_m": item["vol_24h_usd_m_est"],
                "chg_24h_pct": item["chg_24h_pct"],
                "perp_venue_count": len(venues_with),
                "perp_venues": venues_with[:10],
            }
        )
    res["upbit_top25_perp_overlap"] = overlap_details
    res["upbit_all_krw_perp_overlap_count"] = sum(
        1 for c in krw_codes if c.replace("KRW-", "") in all_perp_bases
    )
    res["bithumb_all_krw_perp_overlap_count"] = sum(
        1 for c in bt_krw_codes if c.replace("KRW-", "") in all_perp_bases
    )
    return res


async def probe_upbit_ws(codes: list[str], duration_s: float = 12.0) -> dict[str, Any]:
    sub = json.dumps(
        [
            {"ticket": "mm-squad4-probe"},
            {"type": "trade", "codes": codes},
            {"type": "orderbook", "codes": [f"{c}.5" for c in codes[:5]]},
            {"format": "DEFAULT"},
        ]
    )
    counts_by_type: Counter[str] = Counter()
    counts_by_code: Counter[str] = Counter()
    lags_ms: list[float] = []
    sample_by_type: dict[str, dict[str, Any]] = {}

    def on_frame(txt: str, op: int, wall_ms: float, ws: SimpleAsyncWS) -> None:
        try:
            d = json.loads(txt)
        except Exception:
            return
        t = d.get("type", "unknown")
        code = d.get("code", "unknown")
        counts_by_type[t] += 1
        counts_by_code[f"{t}:{code}"] += 1
        ts = d.get("trade_timestamp") or d.get("timestamp")
        if isinstance(ts, (int, float)) and ts > 1_000_000_000_000:
            lags_ms.append(wall_ms - float(ts))
        if t not in sample_by_type:
            sample_by_type[t] = {k: v for k, v in d.items() if k != "orderbook_units"}
            if "orderbook_units" in d:
                sample_by_type[t]["orderbook_units_len"] = len(d["orderbook_units"])
                sample_by_type[t]["orderbook_unit_0"] = d["orderbook_units"][0] if d["orderbook_units"] else None

    res = await capture_ws_stream(
        "upbit_ws_v1",
        "wss://api.upbit.com/websocket/v1",
        [sub],
        duration_s=duration_s,
        on_frame=on_frame,
        sample_limit=4,
    )
    res.pop("_custom_records", None)
    res["subscribed_codes"] = codes
    res["counts_by_type"] = dict(counts_by_type)
    res["counts_by_code_top15"] = dict(counts_by_code.most_common(15))
    res["wire_minus_exchange_ms"] = stats_summary(lags_ms)
    res["parsed_samples_by_type"] = sample_by_type
    return res


async def probe_bithumb_legacy_ws(bases: list[str], duration_s: float = 12.0) -> dict[str, Any]:
    syms = [f"{b}_KRW" for b in bases]
    subs = [
        json.dumps({"type": "transaction", "symbols": syms}),
        json.dumps({"type": "orderbookdepth", "symbols": syms[:5]}),
    ]
    counts: Counter[str] = Counter()
    sym_counts: Counter[str] = Counter()
    sample_by_type: dict[str, Any] = {}

    def on_frame(txt: str, op: int, wall_ms: float, ws: SimpleAsyncWS) -> None:
        try:
            d = json.loads(txt)
        except Exception:
            return
        t = d.get("type") or d.get("status") or "other"
        counts[str(t)] += 1
        c = d.get("content")
        if isinstance(c, dict):
            lst = c.get("list") or []
            if lst and isinstance(lst[0], dict):
                s = lst[0].get("symbol", "?")
                sym_counts[f"{t}:{s}"] += len(lst)
        if str(t) not in sample_by_type and t not in ("0000",):
            sample_by_type[str(t)] = txt[:600]

    res = await capture_ws_stream(
        "bithumb_legacy_pubwss",
        "wss://pubwss.bithumb.com/pub/ws",
        subs,
        duration_s=duration_s,
        on_frame=on_frame,
        sample_limit=4,
    )
    res.pop("_custom_records", None)
    res["subscribed_symbols"] = syms
    res["counts_by_type"] = dict(counts)
    res["event_counts_by_sym_top15"] = dict(sym_counts.most_common(15))
    res["parsed_samples_by_type"] = sample_by_type
    return res


async def probe_bithumb_v1_ws(codes: list[str], duration_s: float = 12.0) -> dict[str, Any]:
    sub = json.dumps(
        [
            {"ticket": "mm-squad4-bt"},
            {"type": "trade", "codes": codes},
            {"type": "orderbook", "codes": codes[:5]},
        ]
    )
    counts_by_type: Counter[str] = Counter()
    counts_by_code: Counter[str] = Counter()
    lags_ms: list[float] = []
    sample_by_type: dict[str, Any] = {}

    def on_frame(txt: str, op: int, wall_ms: float, ws: SimpleAsyncWS) -> None:
        try:
            d = json.loads(txt)
        except Exception:
            return
        t = d.get("type", "unknown")
        code = d.get("code", "unknown")
        counts_by_type[t] += 1
        counts_by_code[f"{t}:{code}"] += 1
        ts = d.get("trade_timestamp") or d.get("timestamp")
        if isinstance(ts, (int, float)) and ts > 1_000_000_000_000:
            lags_ms.append(wall_ms - float(ts))
        if t not in sample_by_type:
            sample_by_type[t] = {k: v for k, v in d.items() if k != "orderbook_units"}
            if "orderbook_units" in d:
                sample_by_type[t]["orderbook_units_len"] = len(d["orderbook_units"])
                sample_by_type[t]["orderbook_unit_0"] = d["orderbook_units"][0] if d["orderbook_units"] else None

    res = await capture_ws_stream(
        "bithumb_ws_v1",
        "wss://ws-api.bithumb.com/websocket/v1",
        [sub],
        duration_s=duration_s,
        on_frame=on_frame,
        sample_limit=4,
    )
    res.pop("_custom_records", None)
    res["subscribed_codes"] = codes
    res["counts_by_type"] = dict(counts_by_type)
    res["counts_by_code_top15"] = dict(counts_by_code.most_common(15))
    res["wire_minus_exchange_ms"] = stats_summary(lags_ms)
    res["parsed_samples_by_type"] = sample_by_type
    return res


async def probe_bitflyer_ws(duration_s: float = 10.0) -> dict[str, Any]:
    channels = [
        "lightning_ticker_BTC_JPY",
        "lightning_executions_BTC_JPY",
        "lightning_board_BTC_JPY",
        "lightning_executions_ETH_JPY",
        "lightning_executions_XRP_JPY",
        "lightning_ticker_FX_BTC_JPY",
    ]
    subs = [
        json.dumps({"jsonrpc": "2.0", "id": i + 1, "method": "subscribe", "params": {"channel": ch}})
        for i, ch in enumerate(channels)
    ]
    counts: Counter[str] = Counter()
    sample_by_ch: dict[str, Any] = {}

    def on_frame(txt: str, op: int, wall_ms: float, ws: SimpleAsyncWS) -> None:
        try:
            d = json.loads(txt)
        except Exception:
            return
        params = d.get("params") or {}
        ch = params.get("channel") or ("rpc_ack" if "result" in d else "other")
        counts[ch] += 1
        if ch not in sample_by_ch and ch != "rpc_ack":
            sample_by_ch[ch] = txt[:600]

    res = await capture_ws_stream(
        "bitflyer_ws",
        "wss://ws.lightstream.bitflyer.com/json-rpc",
        subs,
        duration_s=duration_s,
        on_frame=on_frame,
        sample_limit=4,
    )
    res.pop("_custom_records", None)
    res["counts_by_channel"] = dict(counts)
    res["sample_by_channel"] = sample_by_ch
    return res


async def probe_bitbank_ws(duration_s: float = 10.0) -> dict[str, Any]:
    rooms = [
        "ticker_btc_jpy",
        "transactions_btc_jpy",
        "depth_diff_btc_jpy",
        "transactions_xrp_jpy",
        "ticker_xrp_jpy",
    ]
    counts: Counter[str] = Counter()
    sample_by_room: dict[str, Any] = {}
    lags_ms: list[float] = []

    async def on_frame(txt: str, op: int, wall_ms: float, ws: SimpleAsyncWS) -> None:
        if txt.startswith("0"):
            await ws.send_text("40")
            return
        if txt.startswith("40"):
            for r in rooms:
                await ws.send_text(f'42["join-room","{r}"]')
            return
        if txt == "2":
            await ws.send_text("3")
            return
        if txt.startswith("42"):
            try:
                arr = json.loads(txt[2:])
                if isinstance(arr, list) and len(arr) >= 2 and isinstance(arr[1], dict):
                    rn = arr[1].get("room_name", "unknown")
                    counts[rn] += 1
                    msg_data = (arr[1].get("message") or {}).get("data") or {}
                    ts = msg_data.get("timestamp") or msg_data.get("t")
                    if isinstance(ts, (int, float)) and ts > 1_000_000_000_000:
                        lags_ms.append(wall_ms - float(ts))
                    if rn not in sample_by_room:
                        sample_by_room[rn] = txt[:600]
            except Exception:
                pass

    res = await capture_ws_stream(
        "bitbank_socketio_ws",
        "wss://stream.bitbank.cc/socket.io/?EIO=4&transport=websocket",
        [],
        duration_s=duration_s,
        on_frame=on_frame,
        sample_limit=4,
    )
    res.pop("_custom_records", None)
    res["counts_by_room"] = dict(counts)
    res["wire_minus_exchange_ms"] = stats_summary(lags_ms)
    res["sample_by_room"] = sample_by_room
    return res


async def main() -> None:
    print("[Track 1] Fetching KRW/JPY REST catalogs...")
    rest = fetch_krw_jpy_rest_catalogs()

    # Pick BTC, ETH, SOL, XRP, DOGE + top 5 non-major high-beta KRW alts from Upbit
    majors = ["BTC", "ETH", "SOL", "XRP", "DOGE"]
    top_alts = [
        x["base"]
        for x in rest.get("upbit_top30_krw", [])
        if x["base"] not in set(majors) and x["base"] not in ("USDT", "USDC")
    ][:5]
    krw_bases = majors + top_alts
    krw_codes = [f"KRW-{b}" for b in krw_bases]
    print(f"[Track 1] Probing WS streams for KRW bases={krw_bases} + JPY bitFlyer/bitbank...")

    up_ws, bt_leg_ws, bt_v1_ws, bf_ws, bb_ws = await asyncio.gather(
        probe_upbit_ws(krw_codes, duration_s=12.0),
        probe_bithumb_legacy_ws(krw_bases, duration_s=12.0),
        probe_bithumb_v1_ws(krw_codes, duration_s=12.0),
        probe_bitflyer_ws(duration_s=10.0),
        probe_bitbank_ws(duration_s=10.0),
    )

    out = {
        "captured_utc": utc_iso(),
        "vantage": "Sydney AU (local macOS)",
        "rest_catalogs": rest,
        "ws_probes": {
            "upbit_ws_v1": up_ws,
            "bithumb_legacy_pubwss": bt_leg_ws,
            "bithumb_ws_v1": bt_v1_ws,
            "bitflyer_ws": bf_ws,
            "bitbank_ws": bb_ws,
        },
    }
    with open(RAW_OUT, "w") as f:
        json.dump(out, f, indent=2)

    print(f"[Track 1] Saved {RAW_OUT} ({os.path.getsize(RAW_OUT)} bytes)")
    for k, v in out["ws_probes"].items():
        print(
            f"  {k:24s} ok={v.get('ok')} frames={v.get('frames')} hz={v.get('hz')} "
            f"conn_ms={v.get('connect',{}).get('total_connect_ms')} lag_p50={v.get('wire_minus_exchange_ms',{}).get('p50')} "
            f"err={v.get('error')}"
        )


if __name__ == "__main__":
    asyncio.run(main())
