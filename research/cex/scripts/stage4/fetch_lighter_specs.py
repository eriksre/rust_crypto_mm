#!/usr/bin/env python3
"""Fetch real Lighter instrument specs (tick_size, lot_size, min_notional) from public REST API."""

import json
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

TARGETS = ["BTC", "ETH", "SOL", "DOGE", "XRP", "SUI", "ZEC", "TRUMP", "FET", "NET", "SOXS"]
OUT_PATH = Path("research/cex/raw/stage4/lighter_specs.json")


def fetch_json(url: str) -> dict:
    req = urllib.request.Request(url, headers={"User-Agent": "rust_crypto_mm-stage4"})
    with urllib.request.urlopen(req, timeout=20) as resp:
        return json.loads(resp.read().decode("utf-8"))


def fmt_step(decimals: int) -> str:
    if decimals <= 0:
        return "1"
    return f"0.{'0' * (decimals - 1)}1"


def main() -> None:
    books_raw = fetch_json("https://mainnet.zklighter.elliot.ai/api/v1/orderBooks")
    books = books_raw.get("order_books", books_raw) if isinstance(books_raw, dict) else books_raw
    by_sym = {b.get("symbol"): b for b in books}

    details_raw = fetch_json("https://mainnet.zklighter.elliot.ai/api/v1/orderBookDetails")
    details_list = (
        details_raw.get("order_book_details", details_raw)
        if isinstance(details_raw, dict)
        else details_raw
    )
    details_by_sym = {d.get("symbol"): d for d in details_list}

    specs = {}
    missing = []
    for sym in TARGETS:
        b = by_sym.get(sym)
        if not b:
            missing.append(sym)
            continue
        d = details_by_sym.get(sym, {})
        p_dec = int(b["supported_price_decimals"])
        s_dec = int(b["supported_size_decimals"])
        specs[sym] = {
            "symbol": sym,
            "pair": f"{sym}-USDT",
            "market_id": int(b["market_id"]),
            "market_type": b.get("market_type"),
            "status": b.get("status"),
            "supported_price_decimals": p_dec,
            "supported_size_decimals": s_dec,
            "supported_quote_decimals": int(b.get("supported_quote_decimals", 6)),
            "tick_size": fmt_step(p_dec),
            "lot_size": fmt_step(s_dec),
            "min_base_amount": b.get("min_base_amount"),
            "min_quote_amount": b.get("min_quote_amount"),
            "last_trade_price": d.get("last_trade_price"),
            "daily_quote_token_volume": d.get("daily_quote_token_volume"),
            "daily_trades_count": d.get("daily_trades_count"),
            "open_interest_usd": b.get("open_interest_usd"),
            "api_maker_fee": b.get("maker_fee"),
            "api_taker_fee": b.get("taker_fee"),
        }

    # Check if any symbol contains FET or ASI
    related = [
        {"symbol": b.get("symbol"), "market_id": b.get("market_id"), "status": b.get("status")}
        for b in books
        if any(tok in (b.get("symbol") or "").upper() for tok in ("FET", "ASI"))
    ]

    out = {
        "fetched_utc": datetime.now(timezone.utc).isoformat(),
        "source_endpoints": [
            "https://mainnet.zklighter.elliot.ai/api/v1/orderBooks",
            "https://mainnet.zklighter.elliot.ai/api/v1/orderBookDetails",
        ],
        "total_lighter_books": len(books),
        "missing_targets": missing,
        "related_missing_matches": related,
        "specs": specs,
    }
    OUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    OUT_PATH.write_text(json.dumps(out, indent=2) + "\n")
    print(f"Wrote {OUT_PATH} ({len(specs)} matched, missing={missing}, related={related})")


if __name__ == "__main__":
    main()
