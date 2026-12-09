#!/usr/bin/env python3
"""Track 3: Live-probe Deribit public REST & WS options IV, 25-delta skew, DVOL, and perp-quarterly basis."""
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

RAW_OUT = "/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/cex/raw/squad4/track3_deribit_options.json"


def probe_deribit_rest() -> dict[str, Any]:
    out: dict[str, Any] = {}
    for ccy in ("BTC", "ETH"):
        opt = http_json(f"https://www.deribit.com/api/v2/public/get_book_summary_by_currency?currency={ccy}&kind=option")
        fut = http_json(f"https://www.deribit.com/api/v2/public/get_book_summary_by_currency?currency={ccy}&kind=future")
        inst_opt = http_json(f"https://www.deribit.com/api/v2/public/get_instruments?currency={ccy}&kind=option&expired=false")
        inst_fut = http_json(f"https://www.deribit.com/api/v2/public/get_instruments?currency={ccy}&kind=future&expired=false")

        opt_rows = (opt.get("json") or {}).get("result") or []
        fut_rows = (fut.get("json") or {}).get("result") or []
        inst_opt_map = {x["instrument_name"]: x for x in ((inst_opt.get("json") or {}).get("result") or [])}
        inst_fut_map = {x["instrument_name"]: x for x in ((inst_fut.get("json") or {}).get("result") or [])}

        # Extract perp & dated futures basis
        perp_row = next((r for r in fut_rows if r.get("instrument_name") == f"{ccy}-PERPETUAL"), None)
        perp_mid = float(perp_row.get("mark_price") or 0) if perp_row else 0.0
        now_ms = time.time() * 1000.0
        futures_term: list[dict[str, Any]] = []
        for r in fut_rows:
            name = r.get("instrument_name", "")
            meta = inst_fut_map.get(name, {})
            exp_ms = meta.get("expiration_timestamp")
            if name.endswith("-PERPETUAL") or not exp_ms:
                continue
            dte_days = (float(exp_ms) - now_ms) / 86_400_000.0
            if dte_days <= 0:
                continue
            mp = float(r.get("mark_price") or 0)
            basis_bps = ((mp - perp_mid) / perp_mid * 10_000.0) if perp_mid > 0 else 0.0
            ann_basis_pct = (basis_bps / 100.0) * (365.0 / dte_days) if dte_days > 0 else 0.0
            futures_term.append(
                {
                    "instrument": name,
                    "dte_days": round(dte_days, 2),
                    "mark_price": mp,
                    "oi_usd": round(float(r.get("open_interest") or 0), 1),
                    "vol_24h": round(float(r.get("volume_usd") or 0), 1),
                    "basis_vs_perp_bps": round(basis_bps, 2),
                    "ann_basis_pct": round(ann_basis_pct, 2),
                }
            )
        futures_term.sort(key=lambda x: x["dte_days"])

        # Group options by expiry to compute ATM IV and approximate OTM put/call skew (no delta in book_summary -> fetch ticker for top expiry!)
        by_exp: dict[int, list[dict[str, Any]]] = {}
        for r in opt_rows:
            name = r.get("instrument_name", "")
            meta = inst_opt_map.get(name)
            if not meta:
                continue
            exp_ms = int(meta["expiration_timestamp"])
            dte_days = (exp_ms - now_ms) / 86_400_000.0
            if dte_days < 0.5:
                continue
            by_exp.setdefault(exp_ms, []).append(
                {
                    "instrument": name,
                    "strike": float(meta["strike"]),
                    "opt_type": meta["option_type"],
                    "dte_days": dte_days,
                    "mark_iv": float(r.get("mark_iv") or 0),
                    "bid_px": r.get("bid_price"),
                    "ask_px": r.get("ask_price"),
                    "oi": float(r.get("open_interest") or 0),
                    "underlying_px": float(r.get("underlying_price") or perp_mid),
                }
            )

        term_iv: list[dict[str, Any]] = []
        ws_candidates: dict[str, str] = {}
        for exp_ms in sorted(by_exp.keys())[:6]:
            rows = by_exp[exp_ms]
            spot = rows[0]["underlying_px"]
            dte = rows[0]["dte_days"]
            calls = [x for x in rows if x["opt_type"] == "call" and x["mark_iv"] > 0]
            puts = [x for x in rows if x["opt_type"] == "put" and x["mark_iv"] > 0]
            if not calls or not puts:
                continue
            atm_c = min(calls, key=lambda x: abs(x["strike"] - spot))
            atm_p = min(puts, key=lambda x: abs(x["strike"] - spot))
            atm_iv = 0.5 * (atm_c["mark_iv"] + atm_p["mark_iv"])
            # ~5-10% OTM strikes as proxy for 25-delta wings (exact greeks fetched below via /ticker for nearest 5-14d expiry)
            wing_pct = max(0.03, min(0.12, 0.67 * (atm_iv / 100.0) * ((dte / 365.0) ** 0.5)))
            otm_c = min(calls, key=lambda x: abs(x["strike"] - spot * (1.0 + wing_pct)))
            otm_p = min(puts, key=lambda x: abs(x["strike"] - spot * (1.0 - wing_pct)))
            rr25_approx = otm_c["mark_iv"] - otm_p["mark_iv"]
            bf25_approx = 0.5 * (otm_c["mark_iv"] + otm_p["mark_iv"]) - atm_iv
            term_iv.append(
                {
                    "dte_days": round(dte, 2),
                    "atm_strike": atm_c["strike"],
                    "atm_iv_pct": round(atm_iv, 2),
                    "approx_25d_call": otm_c["instrument"],
                    "approx_25d_call_iv": round(otm_c["mark_iv"], 2),
                    "approx_25d_put": otm_p["instrument"],
                    "approx_25d_put_iv": round(otm_p["mark_iv"], 2),
                    "rr25_approx_iv_pts": round(rr25_approx, 2),
                    "bf25_approx_iv_pts": round(bf25_approx, 2),
                    "total_oi_contracts": round(sum(x["oi"] for x in rows), 1),
                }
            )
            if not ws_candidates and dte >= 3.0:
                ws_candidates = {
                    "atm_call": atm_c["instrument"],
                    "otm_call": otm_c["instrument"],
                    "otm_put": otm_p["instrument"],
                }

        # Verify exact greeks on selected options via public/ticker
        greeks_check: dict[str, Any] = {}
        for role, inst_name in ws_candidates.items():
            tk = http_json(f"https://www.deribit.com/api/v2/public/ticker?instrument_name={inst_name}")
            tr = (tk.get("json") or {}).get("result") or {}
            greeks_check[role] = {
                "instrument": inst_name,
                "rtt_ms": tk.get("rtt_ms"),
                "mark_iv": tr.get("mark_iv"),
                "bid_iv": tr.get("bid_iv"),
                "ask_iv": tr.get("ask_iv"),
                "greeks": tr.get("greeks"),
                "open_interest": tr.get("open_interest"),
            }

        out[ccy] = {
            "book_summary_option_meta": {k: opt.get(k) for k in ("ok", "status", "rtt_ms", "bytes", "headers", "error")},
            "book_summary_future_meta": {k: fut.get(k) for k in ("ok", "status", "rtt_ms", "bytes", "headers", "error")},
            "active_options_count": len(opt_rows),
            "active_futures_count": len(fut_rows),
            "perp_snapshot": perp_row,
            "futures_term_structure": futures_term[:6],
            "options_iv_term_and_skew": term_iv,
            "selected_ws_options": ws_candidates,
            "exact_greeks_sample": greeks_check,
            "nearest_quarterly_future": futures_term[1]["instrument"] if len(futures_term) > 1 else (futures_term[0]["instrument"] if futures_term else None),
        }
    return out


async def probe_deribit_ws(rest_info: dict[str, Any], duration_s: float = 15.0) -> dict[str, Any]:
    btc_opts = rest_info["BTC"].get("selected_ws_options") or {}
    btc_qfut = rest_info["BTC"].get("nearest_quarterly_future")
    channels = [
        "deribit_volatility_index.btc_usd",
        "deribit_volatility_index.eth_usd",
        "markprice.options.btc_usd",
        "ticker.BTC-PERPETUAL.100ms",
        "ticker.ETH-PERPETUAL.100ms",
    ]
    if btc_qfut:
        channels.append(f"ticker.{btc_qfut}.100ms")
    for inst in btc_opts.values():
        channels.append(f"ticker.{inst}.100ms")

    subs = [
        json.dumps({"jsonrpc": "2.0", "id": 1, "method": "public/set_heartbeat", "params": {"interval": 30}}),
        json.dumps({"jsonrpc": "2.0", "id": 2, "method": "public/subscribe", "params": {"channels": channels}}),
    ]
    counts: Counter[str] = Counter()
    bytes_by_ch: Counter[str] = Counter()
    samples: dict[str, Any] = {}
    acks: list[dict[str, Any]] = []
    lags_ms: dict[str, list[float]] = {}

    async def on_frame(txt: str, op: int, wall_ms: float, ws: SimpleAsyncWS) -> None:
        try:
            d = json.loads(txt)
        except Exception:
            return
        if "result" in d or "error" in d:
            acks.append(d)
            return
        if d.get("method") == "heartbeat":
            if (d.get("params") or {}).get("type") == "test_request":
                await ws.send_text(json.dumps({"jsonrpc": "2.0", "id": 999, "method": "public/test", "params": {}}))
            return
        params = d.get("params") or {}
        ch = params.get("channel", "other")
        counts[ch] += 1
        bytes_by_ch[ch] += len(txt)
        data = params.get("data")
        if isinstance(data, dict) and isinstance(data.get("timestamp"), (int, float)):
            lags_ms.setdefault(ch, []).append(wall_ms - float(data["timestamp"]))
        if ch not in samples:
            if isinstance(data, list) and len(data) > 5:
                samples[ch] = {"list_len": len(data), "elem_0": data[0], "elem_1": data[1]}
            else:
                samples[ch] = data

    res = await capture_ws_stream("deribit_options_dvol_basis_ws", "wss://www.deribit.com/ws/api/v2", subs, duration_s=duration_s, on_frame=on_frame, sample_limit=3)
    res.pop("_custom_records", None)
    res["requested_channels"] = channels
    res["rpc_acks"] = acks
    res["counts_by_channel"] = dict(counts)
    res["bytes_per_sec_by_channel"] = {
        ch: round(b / max(0.1, res.get("elapsed_s", 1.0)), 1) for ch, b in bytes_by_ch.items()
    }
    res["lags_ms"] = {k: stats_summary(v) for k, v in lags_ms.items()}
    res["samples_by_channel"] = samples
    return res


async def main() -> None:
    print("[Track 3] Probing Deribit REST options surface & futures term structure...")
    rest = probe_deribit_rest()
    print("[Track 3] Probing Deribit public WS (DVOL, markprice.options, ticker.100ms)...")
    ws = await probe_deribit_ws(rest, duration_s=15.0)
    out = {
        "captured_utc": utc_iso(),
        "vantage": "Sydney AU (local macOS)",
        "rest": rest,
        "ws": ws,
    }
    with open(RAW_OUT, "w") as f:
        json.dump(out, f, indent=2)
    print(f"[Track 3] Saved {RAW_OUT} ({os.path.getsize(RAW_OUT)} bytes)")
    print("  WS ok=", ws.get("ok"), "frames=", ws.get("frames"), "hz=", ws.get("hz"), "channels=", ws.get("counts_by_channel"))


if __name__ == "__main__":
    asyncio.run(main())
