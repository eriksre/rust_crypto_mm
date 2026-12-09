#!/usr/bin/env python3
"""
Squad 1: Global Long-Tail CEX & Emerging CLOB-DEX Competition Thermometer + Wash-Vol Audit.

Probes 30+ live venues DIRECTLY FROM SOURCE across N=4 snapshots (0s, +5s, +10s, +15s):
  - Emerging & newly discovered 2026 CLOB-DEXs:
      extended, aevo, aster, pacifica, standx, hibachi, vest, paradex, dydx-v4,
      risex, evedex, dexalot, orderly, grvt, kuru, deepbook
  - Tier-2/3 & obscure global CEXs + wash-vol suspects:
      kucoin-futures, mexc-futures, gate-futures, blofin, phemex, whitebit, valr,
      btse-futures, bitunix-futures, ourbit-futures, xt-futures, toobit-futures,
      poloniex-futures, nonkyc, pionex, bitfinex, digifinex-spot, hotcoin-spot,
      bigone-spot, bitvavo, luno, cex-io

Measures:
  - Spread p10/p50/p90 (bps)
  - Exact L2 walk cost at $500, $2,000, $5,000 (USD)
  - 5s BBO price & size refresh rate (%)
  - Live trade print rate (prints/min), last trade age (sec), observed $/min vs reported 24h $/min
  - Cross-venue mid basis vs live Binance Futures/Spot reference

Outputs compact JSON (<500 KB) to research/cex/raw/squad1/global_competition_thermometer.json
"""

import concurrent.futures
import json
import math
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path("/Users/eriksreinfelds/Documents/github/rust_crypto_mm")
OUT_PATH = ROOT / "research/cex/raw/squad1/global_competition_thermometer.json"


def http_json(url, method="GET", body=None, timeout=7):
    data = json.dumps(body).encode() if body is not None else None
    hdrs = {"User-Agent": "Mozilla/5.0", "Accept": "application/json"}
    if data is not None:
        hdrs["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8", errors="replace"))


def pct(vals, p):
    if not vals:
        return None
    s = sorted(vals)
    idx = (len(s) - 1) * (p / 100.0)
    lo, hi = math.floor(idx), math.ceil(idx)
    if lo == hi:
        return round(s[lo], 3)
    return round(s[lo] + (s[hi] - s[lo]) * (idx - lo), 3)


def walk_cost_bps(levels, mid, target_usd, side):
    if not levels or mid <= 0:
        return None
    rem = target_usd
    qty_acc = 0.0
    cost_acc = 0.0
    for px, qty_base in levels:
        if px <= 0 or qty_base <= 0:
            continue
        lvl_usd = px * qty_base
        take_usd = min(rem, lvl_usd)
        qty_acc += take_usd / px
        cost_acc += take_usd
        rem -= take_usd
        if rem <= 1e-6:
            break
    if rem > target_usd * 0.01 or qty_acc <= 0:
        return None
    vwap = cost_acc / qty_acc
    return round(((vwap - mid) / mid if side == "ask" else (mid - vwap) / mid) * 10_000.0, 2)


def analyze_book(bids, asks):
    if not bids or not asks:
        return None
    bb, bq = bids[0]
    ba, aq = asks[0]
    if bb <= 0 or ba <= 0 or ba < bb:
        return None
    mid = 0.5 * (bb + ba)
    sp = (ba - bb) / mid * 10_000.0
    t1_b, t1_a = bb * bq, ba * aq
    t5_b = sum(p * q for p, q in bids[:5])
    t5_a = sum(p * q for p, q in asks[:5])
    out = {
        "bid": bb,
        "ask": ba,
        "mid": mid,
        "bid_sz": bq,
        "ask_sz": aq,
        "spread_bps": round(sp, 3),
        "t1_min_usd": round(min(t1_b, t1_a), 1),
        "t5_min_usd": round(min(t5_b, t5_a), 1),
    }
    for sz in (500, 2000, 5000):
        wb = walk_cost_bps(bids, mid, sz, "bid")
        wa = walk_cost_bps(asks, mid, sz, "ask")
        out[f"walk_{sz}_bps"] = round(0.5 * (wb + wa), 2) if (wb is not None and wa is not None) else None
    return out


def parse_ts_any(val):
    if val is None:
        return None
    if isinstance(val, (int, float)):
        v = float(val)
        if v > 1e17:
            return v / 1e9
        if v > 1e14:
            return v / 1e6
        if v > 1e11:
            return v / 1e3
        return v
    s = str(val).strip()
    if s.isdigit():
        return parse_ts_any(int(s))
    s = s.replace("Z", "+00:00")
    if "." in s:
        h, t = s.split(".", 1)
        i = 0
        while i < len(t) and t[i].isdigit():
            i += 1
        frac = t[:i][:6]
        rest = t[i:]
        s = f"{h}.{frac}{rest}"
    try:
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.timestamp()
    except Exception:
        return None


def summarize_trades(trades, now_ts, reported_24h_usd=None):
    """trades: list of (ts_sec, price, base_qty)"""
    valid = [(t, p, q) for t, p, q in trades if t is not None and p > 0 and q > 0]
    if not valid:
        return {
            "sample_n": 0,
            "last_trade_age_sec": None,
            "prints_per_min": 0.0,
            "obs_usd_per_min": 0.0,
            "reported_usd_per_min": round(reported_24h_usd / 1440.0, 1) if reported_24h_usd else None,
            "obs_to_reported_ratio": None,
        }
    valid.sort(key=lambda x: x[0], reverse=True)
    newest = valid[0][0]
    oldest = valid[-1][0]
    age = max(0.0, now_ts - newest)
    # Effective span accounts for both recent batch span and staleness
    eff_span = max(1.0, now_ts - oldest)
    if len(valid) >= 20 and age < 15.0:
        eff_span = max(1.0, newest - oldest)
    ppm = len(valid) / (eff_span / 60.0)
    usd_sum = sum(p * q for _, p, q in valid)
    obs_min = usd_sum / (eff_span / 60.0)
    rep_min = (reported_24h_usd / 1440.0) if (reported_24h_usd and reported_24h_usd > 0) else None
    ratio = round(obs_min / rep_min, 4) if (rep_min and rep_min > 0) else None
    return {
        "sample_n": len(valid),
        "last_trade_age_sec": round(age, 1),
        "prints_per_min": round(ppm, 2),
        "obs_usd_per_min": round(obs_min, 1),
        "reported_usd_per_min": round(rep_min, 1) if rep_min is not None else None,
        "obs_to_reported_ratio": ratio,
    }


def fetch_contract_multipliers_and_vols():
    """Fetch exact contract sizes & reported 24h volumes from source APIs (never guess!)."""
    meta = {}  # (venue, symbol) -> {"mult": float, "vol24h_usd": float}
    errors = []

    def safe(name, fn):
        try:
            fn()
        except Exception as e:
            errors.append(f"{name}: {str(e)[:100]}")

    # 1. Binance Futures reference mids
    bin_ref = {}
    def load_bin():
        for r in http_json("https://fapi.binance.com/fapi/v1/ticker/bookTicker"):
            bin_ref[r["symbol"]] = 0.5 * (float(r["bidPrice"]) + float(r["askPrice"]))
    safe("binance_ref", load_bin)

    # 2. KuCoin Futures contracts (multiplier + 24h turnoverOf24h)
    def load_kucoin():
        j = http_json("https://api-futures.kucoin.com/api/v1/contracts/active")
        for c in j.get("data", []):
            meta[("kucoin-futures", c["symbol"])] = {
                "mult": float(c.get("multiplier") or 1.0),
                "vol24h_usd": float(c.get("turnoverOf24h") or 0.0),
            }
    safe("kucoin_meta", load_kucoin)

    # 3. MEXC Futures contracts + tickers
    def load_mexc():
        cs = http_json("https://contract.mexc.com/api/v1/contract/detail").get("data", [])
        mults = {c["symbol"]: float(c.get("contractSize") or 1.0) for c in cs}
        ts = http_json("https://contract.mexc.com/api/v1/contract/ticker").get("data", [])
        for t in ts:
            s = t["symbol"]
            meta[("mexc-futures", s)] = {
                "mult": mults.get(s, 1.0),
                "vol24h_usd": float(t.get("amount24") or 0.0),
            }
    safe("mexc_meta", load_mexc)

    # 4. Ourbit Futures (MEXC-clone API)
    def load_ourbit():
        cs = http_json("https://futures.ourbit.com/api/v1/contract/detail").get("data", [])
        mults = {c["symbol"]: float(c.get("contractSize") or 1.0) for c in cs}
        ts = http_json("https://futures.ourbit.com/api/v1/contract/ticker").get("data", [])
        for t in ts:
            s = t["symbol"]
            meta[("ourbit-futures", s)] = {
                "mult": mults.get(s, 1.0),
                "vol24h_usd": float(t.get("amount24") or 0.0),
            }
    safe("ourbit_meta", load_ourbit)

    # 5. Gate Futures contracts + tickers
    def load_gate():
        cs = http_json("https://api.gateio.ws/api/v4/futures/usdt/contracts")
        mults = {c["name"]: float(c.get("quanto_multiplier") or 1.0) for c in cs}
        ts = http_json("https://api.gateio.ws/api/v4/futures/usdt/tickers")
        for t in ts:
            s = t["contract"]
            meta[("gate-futures", s)] = {
                "mult": mults.get(s, 1.0),
                "vol24h_usd": float(t.get("volume_24h_settle") or 0.0),
            }
    safe("gate_meta", load_gate)

    # 6. BloFin instruments + tickers
    def load_blofin():
        ins = http_json("https://openapi.blofin.com/api/v1/market/instruments?instType=SWAP").get("data", [])
        mults = {i["instId"]: float(i.get("contractValue") or 1.0) for i in ins}
        ts = http_json("https://openapi.blofin.com/api/v1/market/tickers?instType=SWAP").get("data", [])
        for t in ts:
            s = t["instId"]
            meta[("blofin", s)] = {
                "mult": mults.get(s, 1.0),
                "vol24h_usd": float(t.get("volCurrency24h") or 0.0) * float(t.get("last") or 0.0),
            }
    safe("blofin_meta", load_blofin)

    # 7. XT Futures symbol config + tickers
    def load_xt():
        cs = http_json("https://fapi.xt.com/future/market/v1/public/symbol/list").get("result", [])
        mults = {c["symbol"]: float(c.get("contractSize") or 1.0) for c in cs}
        ts = http_json("https://fapi.xt.com/future/market/v1/public/q/tickers").get("result", [])
        for t in ts:
            s = t["s"]
            meta[("xt-futures", s)] = {
                "mult": mults.get(s, 1.0),
                "vol24h_usd": float(t.get("v") or 0.0),
            }
    safe("xt_meta", load_xt)

    # 8. Toobit Futures exchangeInfo + tickers
    def load_toobit():
        ei = http_json("https://api.toobit.com/api/v1/exchangeInfo")
        mults = {}
        for c in ei.get("contracts", []):
            mults[c["symbol"]] = float(c.get("contractMultiplier") or 1.0)
        ts = http_json("https://api.toobit.com/quote/v1/contract/ticker/24hr")
        for t in ts:
            s = t["s"]
            meta[("toobit-futures", s)] = {
                "mult": mults.get(s, 1.0),
                "vol24h_usd": float(t.get("qv") or 0.0),
            }
    safe("toobit_meta", load_toobit)

    # 9. Poloniex Futures instruments + tickers
    def load_poloniex():
        cs = http_json("https://api.poloniex.com/v3/market/allInstruments").get("data", [])
        mults = {c["symbol"]: float(c.get("ctVal") or 1.0) for c in cs}
        ts = http_json("https://api.poloniex.com/v3/market/tickers").get("data", [])
        for t in ts:
            s = t["s"]
            meta[("poloniex-futures", s)] = {
                "mult": mults.get(s, 1.0),
                "vol24h_usd": float(t.get("amt") or 0.0),
            }
    safe("poloniex_meta", load_poloniex)

    # 10. BTSE Futures market_summary
    def load_btse():
        for m in http_json("https://api.btse.com/futures/api/v2.1/market_summary"):
            meta[("btse-futures", m["symbol"])] = {
                "mult": float(m.get("contractSize") or 0.001),
                "vol24h_usd": float(m.get("volume") or 0.0),
            }
    safe("btse_meta", load_btse)

    # 11. WhiteBIT Futures
    def load_whitebit():
        for m in http_json("https://whitebit.com/api/v4/public/futures").get("result", []):
            meta[("whitebit", m["ticker_id"])] = {
                "mult": 1.0,
                "vol24h_usd": float(m.get("target_volume") or 0.0),
            }
    safe("whitebit_meta", load_whitebit)

    # 12. VALR
    def load_valr():
        for m in http_json("https://api.valr.com/v1/public/marketsummary"):
            meta[("valr", m["currencyPair"])] = {
                "mult": 1.0,
                "vol24h_usd": float(m.get("quoteVolume") or 0.0),
            }
    safe("valr_meta", load_valr)

    # 13. Extended (x10)
    def load_extended():
        for m in http_json("https://api.starknet.extended.exchange/api/v1/info/markets").get("data", []):
            st = m.get("marketStats") or {}
            meta[("extended", m["name"])] = {
                "mult": 1.0,
                "vol24h_usd": float(st.get("dailyVolume") or 0.0),
            }
    safe("extended_meta", load_extended)

    # 14. Aevo
    def load_aevo():
        for m in http_json("https://api.aevo.xyz/markets"):
            # Fetch stats separately not needed if not present; store mult=1
            meta[("aevo", m["instrument_name"])] = {"mult": 1.0, "vol24h_usd": None}
    safe("aevo_meta", load_aevo)

    # 15. Aster
    def load_aster():
        for t in http_json("https://fapi.asterdex.com/fapi/v1/ticker/24hr"):
            meta[("aster", t["symbol"])] = {
                "mult": 1.0,
                "vol24h_usd": float(t.get("quoteVolume") or 0.0),
            }
    safe("aster_meta", load_aster)

    # 16. Paradex
    def load_paradex():
        for r in http_json("https://api.prod.paradex.trade/v1/markets/summary?market=ALL").get("results", []):
            meta[("paradex", r["symbol"])] = {
                "mult": 1.0,
                "vol24h_usd": float(r.get("volume_24h") or 0.0),
            }
    safe("paradex_meta", load_paradex)

    # 17. dYdX v4
    def load_dydx():
        for k, v in http_json("https://indexer.dydx.trade/v4/perpetualMarkets").get("markets", {}).items():
            meta[("dydx-v4", k)] = {
                "mult": 1.0,
                "vol24h_usd": float(v.get("volume24H") or 0.0),
            }
    safe("dydx_meta", load_dydx)

    # 18. Vest
    def load_vest():
        for t in http_json("https://server-prod.hz.vestmarkets.com/v2/ticker/24hr").get("tickers", []):
            meta[("vest", t["symbol"])] = {
                "mult": 1.0,
                "vol24h_usd": float(t.get("quoteVolume") or 0.0),
            }
    safe("vest_meta", load_vest)

    # 19. Bitunix
    def load_bitunix():
        for t in http_json("https://fapi.bitunix.com/api/v1/futures/market/tickers").get("data", []):
            meta[("bitunix-futures", t["symbol"])] = {
                "mult": 1.0,
                "vol24h_usd": float(t.get("quoteVol") or 0.0),
            }
    safe("bitunix_meta", load_bitunix)

    # 20. DigiFinex, Hotcoin, BigONE, NonKYC, Pionex, Bitfinex
    def load_digifinex():
        for t in http_json("https://openapi.digifinex.com/v3/ticker").get("ticker", []):
            meta[("digifinex-spot", t["symbol"])] = {"mult": 1.0, "vol24h_usd": float(t.get("base_vol") or 0.0)}
    safe("digifinex_meta", load_digifinex)

    def load_hotcoin():
        for t in http_json("https://api.hotcoinfin.com/v1/market/ticker").get("ticker", []):
            meta[("hotcoin-spot", t["symbol"])] = {"mult": 1.0, "vol24h_usd": float(t.get("vol") or 0.0) * float(t.get("last") or 0.0)}
    safe("hotcoin_meta", load_hotcoin)

    def load_bigone():
        for t in http_json("https://big.one/api/v3/asset_pairs/tickers").get("data", []):
            meta[("bigone-spot", t["asset_pair_name"])] = {"mult": 1.0, "vol24h_usd": float(t.get("volume") or 0.0) * float(t.get("close") or 0.0)}
    safe("bigone_meta", load_bigone)

    def load_nonkyc():
        for t in http_json("https://api.nonkyc.io/api/v2/tickers"):
            meta[("nonkyc", t["ticker_id"])] = {"mult": 1.0, "vol24h_usd": float(t.get("target_volume") or 0.0)}
    safe("nonkyc_meta", load_nonkyc)

    def load_pionex():
        for t in http_json("https://api.pionex.com/api/v1/market/tickers").get("data", {}).get("tickers", []):
            meta[("pionex", t["symbol"])] = {"mult": 1.0, "vol24h_usd": float(t.get("amount") or 0.0)}
    safe("pionex_meta", load_pionex)

    def load_risex():
        for m in http_json("https://api.rise.trade/v1/markets").get("data", {}).get("markets", []):
            mid = str(m["market_id"])
            meta[("risex", mid)] = {
                "mult": 1.0,
                "vol24h_usd": float(m.get("volume_24h") or 0.0),
                "name": m.get("config", {}).get("name"),
            }
    safe("risex_meta", load_risex)

    return bin_ref, meta, errors


# Define target (venue, symbol, ref_binance_symbol, tier0_maker_bps_est, tier0_taker_bps_est, au_class)
TARGETS = [
    # --- Emerging & 2026 CLOB-DEXs (Permissionless / AU-accessible) ---
    ("extended", "ETH-USD", "ETHUSDT", 0.0, 2.5, "TRADABLE_AU_PERMISSIONLESS"),
    ("extended", "STRK-USD", "STRKUSDT", 0.0, 2.5, "TRADABLE_AU_PERMISSIONLESS"),
    ("extended", "ENA-USD", "ENAUSDT", 0.0, 2.5, "TRADABLE_AU_PERMISSIONLESS"),
    ("aevo", "ETH-PERP", "ETHUSDT", 3.0, 5.0, "TRADABLE_AU_PERMISSIONLESS"),
    ("aevo", "WLD-PERP", "WLDUSDT", 3.0, 5.0, "TRADABLE_AU_PERMISSIONLESS"),
    ("aevo", "PENDLE-PERP", "PENDLEUSDT", 3.0, 5.0, "TRADABLE_AU_PERMISSIONLESS"),
    ("aster", "ETHUSDT", "ETHUSDT", 1.0, 3.5, "TRADABLE_AU_PERMISSIONLESS"),
    ("aster", "STRKUSDT", "STRKUSDT", 1.0, 3.5, "TRADABLE_AU_PERMISSIONLESS"),
    ("aster", "PENDLEUSDT", "PENDLEUSDT", 1.0, 3.5, "TRADABLE_AU_PERMISSIONLESS"),
    ("pacifica", "ETH", "ETHUSDT", 1.0, 3.5, "TRADABLE_AU_PERMISSIONLESS"),
    ("pacifica", "SOL", "SOLUSDT", 1.0, 3.5, "TRADABLE_AU_PERMISSIONLESS"),
    ("standx", "ETH-USD", "ETHUSDT", 1.0, 4.0, "TRADABLE_AU_PERMISSIONLESS"),
    ("standx", "BTC-USD", "BTCUSDT", 1.0, 4.0, "TRADABLE_AU_PERMISSIONLESS"),
    ("hibachi", "ETH/USDT-P", "ETHUSDT", 0.0, 3.5, "TRADABLE_AU_PERMISSIONLESS"),
    ("hibachi", "SOL/USDT-P", "SOLUSDT", 0.0, 3.5, "TRADABLE_AU_PERMISSIONLESS"),
    ("vest", "ETH-PERP", "ETHUSDT", 0.0, 1.0, "TRADABLE_AU_PERMISSIONLESS"),
    ("vest", "SOL-PERP", "SOLUSDT", 0.0, 1.0, "TRADABLE_AU_PERMISSIONLESS"),
    ("paradex", "ETH-USD-PERP", "ETHUSDT", 0.0, 0.0, "TRADABLE_AU_PERMISSIONLESS"),
    ("paradex", "STRK-USD-PERP", "STRKUSDT", 0.0, 0.0, "TRADABLE_AU_PERMISSIONLESS"),
    ("paradex", "AAPL-USD-PERP", None, 0.0, 0.0, "TRADABLE_AU_PERMISSIONLESS"),
    ("dydx-v4", "ETH-USD", "ETHUSDT", 1.0, 5.0, "TRADABLE_AU_PERMISSIONLESS"),
    ("dydx-v4", "SOL-USD", "SOLUSDT", 1.0, 5.0, "TRADABLE_AU_PERMISSIONLESS"),
    ("dydx-v4", "XRP-USD", "XRPUSDT", 1.0, 5.0, "TRADABLE_AU_PERMISSIONLESS"),
    ("risex", "1", "BTCUSDT", 0.0, 3.0, "TRADABLE_AU_PERMISSIONLESS"),
    ("risex", "2", "ETHUSDT", 0.0, 3.0, "TRADABLE_AU_PERMISSIONLESS"),
    ("evedex", "BTCUSD", "BTCUSDT", 2.0, 5.0, "TRADABLE_AU_PERMISSIONLESS"),
    ("evedex", "ETHUSD", "ETHUSDT", 2.0, 5.0, "TRADABLE_AU_PERMISSIONLESS"),
    # --- Tier-2/3 Global CEXs + Wash-Vol Audit Targets ---
    ("kucoin-futures", "ETHUSDTM", "ETHUSDT", 2.0, 6.0, "TRADABLE_AU_KYC_UNLICENSED_DERIV"),
    ("kucoin-futures", "STRKUSDTM", "STRKUSDT", 2.0, 6.0, "TRADABLE_AU_KYC_UNLICENSED_DERIV"),
    ("kucoin-futures", "BANUSDTM", "BANUSDT", 2.0, 6.0, "TRADABLE_AU_KYC_UNLICENSED_DERIV"),
    ("mexc-futures", "ETH_USDT", "ETHUSDT", 0.0, 2.0, "TRADABLE_AU_KYC_UNLICENSED_DERIV"),
    ("mexc-futures", "STRK_USDT", "STRKUSDT", 0.0, 2.0, "TRADABLE_AU_KYC_UNLICENSED_DERIV"),
    ("mexc-futures", "ZK_USDT", "ZKUSDT", 0.0, 2.0, "TRADABLE_AU_KYC_UNLICENSED_DERIV"),
    ("gate-futures", "ETH_USDT", "ETHUSDT", 2.0, 5.0, "TRADABLE_AU_KYC_UNLICENSED_DERIV"),
    ("gate-futures", "STRK_USDT", "STRKUSDT", 2.0, 5.0, "TRADABLE_AU_KYC_UNLICENSED_DERIV"),
    ("blofin", "ETH-USDT", "ETHUSDT", 2.0, 6.0, "TRADABLE_AU_KYC_UNLICENSED_DERIV"),
    ("blofin", "STRK-USDT", "STRKUSDT", 2.0, 6.0, "TRADABLE_AU_KYC_UNLICENSED_DERIV"),
    ("phemex", "ETHUSDT", "ETHUSDT", 1.0, 6.0, "TRADABLE_AU_KYC_UNLICENSED_DERIV"),
    ("whitebit", "ETH_PERP", "ETHUSDT", 1.0, 3.5, "TRADABLE_AU_KYC_SPOT_ONLY_AUSTRAC"),
    ("whitebit", "SOL_PERP", "SOLUSDT", 1.0, 3.5, "TRADABLE_AU_KYC_SPOT_ONLY_AUSTRAC"),
    ("valr", "BTCUSDC", "BTCUSDT", -1.0, 8.0, "TRADABLE_AU_KYC"),
    ("valr", "SOLUSDC", "SOLUSDT", -1.0, 8.0, "TRADABLE_AU_KYC"),
    ("btse-futures", "ETH-PERP", "ETHUSDT", 2.0, 6.0, "TRADABLE_AU_KYC_UNLICENSED_DERIV"),
    ("bitunix-futures", "ETHUSDT", "ETHUSDT", 2.0, 6.0, "TRADABLE_AU_KYC_UNLICENSED_DERIV"),
    ("ourbit-futures", "ETH_USDT", "ETHUSDT", 0.0, 2.0, "WASH_AUDIT_SUSPECT"),
    ("ourbit-futures", "SOL_USDT", "SOLUSDT", 0.0, 2.0, "WASH_AUDIT_SUSPECT"),
    ("xt-futures", "eth_usdt", "ETHUSDT", 2.0, 6.0, "WASH_AUDIT_SUSPECT"),
    ("xt-futures", "sol_usdt", "SOLUSDT", 2.0, 6.0, "WASH_AUDIT_SUSPECT"),
    ("toobit-futures", "ETH-SWAP-USDT", "ETHUSDT", 2.0, 6.0, "WASH_AUDIT_SUSPECT"),
    ("poloniex-futures", "ETH_USDT_PERP", "ETHUSDT", 1.0, 4.0, "TRADABLE_AU_KYC_UNLICENSED_DERIV"),
    ("nonkyc", "ETH_USDT", "ETHUSDT", 20.0, 20.0, "TRADABLE_AU_PERMISSIONLESS_SPOT"),
    ("nonkyc", "SOL_USDT", "SOLUSDT", 20.0, 20.0, "TRADABLE_AU_PERMISSIONLESS_SPOT"),
    ("pionex", "ETH_USDT", "ETHUSDT", 5.0, 5.0, "TRADABLE_AU_KYC"),
    ("bitfinex", "tETHF0:USTF0", "ETHUSDT", 2.0, 6.5, "TRADABLE_AU_KYC"),
    ("digifinex-spot", "eth_usdt", "ETHUSDT", 20.0, 20.0, "WASH_AUDIT_SUSPECT"),
    ("hotcoin-spot", "eth_usdt", "ETHUSDT", 20.0, 20.0, "WASH_AUDIT_SUSPECT"),
    ("bigone-spot", "ETH-USDT", "ETHUSDT", 10.0, 10.0, "WASH_AUDIT_SUSPECT"),
]


def fetch_book_for(venue, sym, mult):
    try:
        if venue == "extended":
            j = http_json(f"https://api.starknet.extended.exchange/api/v1/info/markets/{sym}/orderbook")["data"]
            bids = [(float(x["price"]), float(x["qty"]) * mult) for x in j.get("bid", [])]
            asks = [(float(x["price"]), float(x["qty"]) * mult) for x in j.get("ask", [])]
        elif venue == "aevo":
            j = http_json(f"https://api.aevo.xyz/orderbook?instrument_name={sym}")
            bids = [(float(p), float(q) * mult) for p, q in j.get("bids", [])]
            asks = [(float(p), float(q) * mult) for p, q in j.get("asks", [])]
        elif venue == "aster":
            j = http_json(f"https://fapi.asterdex.com/fapi/v1/depth?symbol={sym}&limit=20")
            bids = [(float(p), float(q) * mult) for p, q in j.get("bids", [])]
            asks = [(float(p), float(q) * mult) for p, q in j.get("asks", [])]
        elif venue == "pacifica":
            j = http_json(f"https://api.pacifica.fi/api/v1/book?symbol={sym}")["data"]["l"]
            bids = [(float(x["p"]), float(x["a"]) * mult) for x in j[0]]
            asks = [(float(x["p"]), float(x["a"]) * mult) for x in j[1]]
        elif venue == "standx":
            j = http_json(f"https://perps.standx.com/api/query_depth_book?symbol={sym}")
            bids = sorted([(float(p), float(q) * mult) for p, q in j.get("bids", [])], reverse=True)
            asks = sorted([(float(p), float(q) * mult) for p, q in j.get("asks", [])])
        elif venue == "hibachi":
            gran = "0.01" if "ETH" in sym or "SOL" in sym else "0.1"
            j = http_json(f"https://data-api.hibachi.xyz/market/data/orderbook?symbol={sym}&depth=20&granularity={gran}")
            bids = [(float(x["price"]), float(x["quantity"]) * mult) for x in j.get("bid", {}).get("levels", [])]
            asks = [(float(x["price"]), float(x["quantity"]) * mult) for x in j.get("ask", {}).get("levels", [])]
        elif venue == "vest":
            j = http_json(f"https://server-prod.hz.vestmarkets.com/v2/depth?symbol={sym}&limit=20")
            bids = [(float(p), float(q) * mult) for p, q in j.get("bids", [])]
            asks = [(float(p), float(q) * mult) for p, q in j.get("asks", [])]
        elif venue == "paradex":
            j = http_json(f"https://api.prod.paradex.trade/v1/orderbook/{sym}")
            bids = [(float(p), float(q) * mult) for p, q in j.get("bids", [])]
            asks = [(float(p), float(q) * mult) for p, q in j.get("asks", [])]
        elif venue == "dydx-v4":
            j = http_json(f"https://indexer.dydx.trade/v4/orderbooks/perpetualMarket/{sym}")
            bids = [(float(x["price"]), float(x["size"]) * mult) for x in j.get("bids", [])]
            asks = [(float(x["price"]), float(x["size"]) * mult) for x in j.get("asks", [])]
        elif venue == "risex":
            j = http_json(f"https://api.rise.trade/v1/orderbook?market_id={sym}")["data"]
            bids = [(float(x["price"]), float(x["quantity"]) * mult) for x in j.get("bids", [])]
            asks = [(float(x["price"]), float(x["quantity"]) * mult) for x in j.get("asks", [])]
        elif venue == "evedex":
            j = http_json(f"https://exchange-api.evedex.com/api/market/{sym}/deep")
            bids = sorted([(float(x["price"]), float(x["quantity"]) * mult) for x in j.get("bids", [])], reverse=True)
            asks = sorted([(float(x["price"]), float(x["quantity"]) * mult) for x in j.get("asks", [])])
        elif venue == "kucoin-futures":
            j = http_json(f"https://api-futures.kucoin.com/api/v1/level2/depth20?symbol={sym}")["data"]
            bids = [(float(p), float(q) * mult) for p, q in j.get("bids", [])]
            asks = [(float(p), float(q) * mult) for p, q in j.get("asks", [])]
        elif venue in ("mexc-futures", "ourbit-futures"):
            host = "contract.mexc.com" if venue == "mexc-futures" else "futures.ourbit.com"
            j = http_json(f"https://{host}/api/v1/contract/depth/{sym}?limit=20")["data"]
            bids = [(float(x[0]), float(x[1]) * mult) for x in j.get("bids", [])]
            asks = [(float(x[0]), float(x[1]) * mult) for x in j.get("asks", [])]
        elif venue == "gate-futures":
            j = http_json(f"https://api.gateio.ws/api/v4/futures/usdt/order_book?contract={sym}&limit=20")
            bids = [(float(x["p"]), float(x["s"]) * mult) for x in j.get("bids", [])]
            asks = [(float(x["p"]), float(x["s"]) * mult) for x in j.get("asks", [])]
        elif venue == "blofin":
            j = http_json(f"https://openapi.blofin.com/api/v1/market/books?instId={sym}&size=20")["data"][0]
            bids = [(float(x[0]), float(x[1]) * mult) for x in j.get("bids", [])]
            asks = [(float(x[0]), float(x[1]) * mult) for x in j.get("asks", [])]
        elif venue == "phemex":
            j = http_json(f"https://api.phemex.com/md/v2/orderbook?symbol={sym}")["result"]["orderbook_p"]
            bids = [(float(x[0]), float(x[1]) * mult) for x in j.get("bids", [])]
            asks = [(float(x[0]), float(x[1]) * mult) for x in j.get("asks", [])]
        elif venue == "whitebit":
            j = http_json(f"https://whitebit.com/api/v4/public/orderbook/{sym}?limit=20")
            bids = [(float(p), float(q) * mult) for p, q in j.get("bids", [])]
            asks = [(float(p), float(q) * mult) for p, q in j.get("asks", [])]
        elif venue == "valr":
            j = http_json(f"https://api.valr.com/v1/public/{sym}/orderbook")
            bids = [(float(x["price"]), float(x["quantity"]) * mult) for x in j.get("Bids", [])]
            asks = [(float(x["price"]), float(x["quantity"]) * mult) for x in j.get("Asks", [])]
        elif venue == "btse-futures":
            j = http_json(f"https://api.btse.com/futures/api/v2.1/orderbook/L2?symbol={sym}&depth=20")
            bids = sorted([(float(x["price"]), float(x["size"]) * mult) for x in j.get("buyQuote", [])], reverse=True)
            asks = sorted([(float(x["price"]), float(x["size"]) * mult) for x in j.get("sellQuote", [])])
        elif venue == "bitunix-futures":
            j = http_json(f"https://fapi.bitunix.com/api/v1/futures/market/depth?symbol={sym}&limit=15")["data"]
            bids = [(float(x[0]), float(x[1]) * mult) for x in j.get("bids", [])]
            asks = [(float(x[0]), float(x[1]) * mult) for x in j.get("asks", [])]
        elif venue == "xt-futures":
            j = http_json(f"https://fapi.xt.com/future/market/v1/public/q/depth?symbol={sym}&level=20")["result"]
            bids = [(float(x[0]), float(x[1]) * mult) for x in j.get("b", [])]
            asks = [(float(x[0]), float(x[1]) * mult) for x in j.get("a", [])]
        elif venue == "toobit-futures":
            j = http_json(f"https://api.toobit.com/quote/v1/depth?symbol={sym}&limit=20")
            bids = [(float(x[0]), float(x[1]) * mult) for x in j.get("b", [])]
            asks = [(float(x[0]), float(x[1]) * mult) for x in j.get("a", [])]
        elif venue == "poloniex-futures":
            j = http_json(f"https://api.poloniex.com/v3/market/orderBook?symbol={sym}&limit=20")["data"]
            bids = [(float(x[0]), float(x[1]) * mult) for x in j.get("bids", [])]
            asks = [(float(x[0]), float(x[1]) * mult) for x in j.get("asks", [])]
        elif venue == "nonkyc":
            j = http_json(f"https://api.nonkyc.io/api/v2/orderbook?ticker_id={sym}&depth=20")
            bids = [(float(p), float(q) * mult) for p, q in j.get("bids", [])]
            asks = [(float(p), float(q) * mult) for p, q in j.get("asks", [])]
        elif venue == "pionex":
            j = http_json(f"https://api.pionex.com/api/v1/market/depth?symbol={sym}&limit=20")["data"]
            bids = [(float(p), float(q) * mult) for p, q in j.get("bids", [])]
            asks = [(float(p), float(q) * mult) for p, q in j.get("asks", [])]
        elif venue == "bitfinex":
            j = http_json(f"https://api-pub.bitfinex.com/v2/book/{sym}/P0?len=25")
            bids = sorted([(float(x[0]), float(x[2])) for x in j if float(x[2]) > 0], reverse=True)
            asks = sorted([(float(x[0]), abs(float(x[2]))) for x in j if float(x[2]) < 0])
        elif venue == "digifinex-spot":
            j = http_json(f"https://openapi.digifinex.com/v3/order_book?symbol={sym}&limit=20")
            bids = sorted([(float(p), float(q)) for p, q in j.get("bids", [])], reverse=True)
            asks = sorted([(float(p), float(q)) for p, q in j.get("asks", [])])
        elif venue == "hotcoin-spot":
            j = http_json(f"https://api.hotcoinfin.com/v1/depth?symbol={sym}")["data"]["depth"]
            bids = sorted([(float(p), float(q)) for p, q in j.get("bids", [])], reverse=True)
            asks = sorted([(float(p), float(q)) for p, q in j.get("asks", [])])
        elif venue == "bigone-spot":
            j = http_json(f"https://big.one/api/v3/asset_pairs/{sym}/depth?limit=20")["data"]
            bids = [(float(x["price"]), float(x["quantity"])) for x in j.get("bids", [])]
            asks = [(float(x["price"]), float(x["quantity"])) for x in j.get("asks", [])]
        else:
            return None, f"unsupported venue {venue}"
        return analyze_book(bids, asks), None
    except Exception as e:
        return None, str(e)[:100]


def fetch_trades_for(venue, sym, mult, now_ts, vol24h):
    try:
        rows = []
        if venue == "extended":
            for x in http_json(f"https://api.starknet.extended.exchange/api/v1/info/markets/{sym}/trades").get("data", []):
                rows.append((parse_ts_any(x.get("T")), float(x["p"]), float(x["q"]) * mult))
        elif venue == "aster":
            for x in http_json(f"https://fapi.asterdex.com/fapi/v1/trades?symbol={sym}&limit=40"):
                rows.append((parse_ts_any(x.get("time")), float(x["price"]), float(x["qty"]) * mult))
        elif venue == "pacifica":
            for x in http_json(f"https://api.pacifica.fi/api/v1/trades?symbol={sym}").get("data", []):
                rows.append((parse_ts_any(x.get("created_at")), float(x["price"]), float(x["amount"]) * mult))
        elif venue == "standx":
            for x in http_json(f"https://perps.standx.com/api/query_recent_trades?symbol={sym}"):
                rows.append((parse_ts_any(x.get("time")), float(x["price"]), float(x["qty"]) * mult))
        elif venue == "hibachi":
            for x in http_json(f"https://data-api.hibachi.xyz/market/data/trades?symbol={sym}").get("trades", []):
                rows.append((parse_ts_any(x.get("timestamp")), float(x["price"]), float(x["quantity"]) * mult))
        elif venue == "vest":
            for x in http_json(f"https://server-prod.hz.vestmarkets.com/v2/trades?symbol={sym}&limit=40"):
                rows.append((parse_ts_any(x.get("time")), float(x["price"]), abs(float(x["qty"])) * mult))
        elif venue == "paradex":
            for x in http_json(f"https://api.prod.paradex.trade/v1/trades?market={sym}&page_size=40").get("results", []):
                rows.append((parse_ts_any(x.get("created_at")), float(x["price"]), float(x["size"]) * mult))
        elif venue == "dydx-v4":
            for x in http_json(f"https://indexer.dydx.trade/v4/trades/perpetualMarket/{sym}?limit=40").get("trades", []):
                rows.append((parse_ts_any(x.get("createdAt")), float(x["price"]), float(x["size"]) * mult))
        elif venue == "kucoin-futures":
            for x in http_json(f"https://api-futures.kucoin.com/api/v1/trade/history?symbol={sym}").get("data", []):
                rows.append((parse_ts_any(x.get("ts")), float(x["price"]), float(x["size"]) * mult))
        elif venue in ("mexc-futures", "ourbit-futures"):
            host = "contract.mexc.com" if venue == "mexc-futures" else "futures.ourbit.com"
            for x in http_json(f"https://{host}/api/v1/contract/deals/{sym}?limit=40").get("data", []):
                rows.append((parse_ts_any(x.get("t")), float(x["p"]), float(x["v"]) * mult))
        elif venue == "gate-futures":
            for x in http_json(f"https://api.gateio.ws/api/v4/futures/usdt/trades?contract={sym}&limit=40"):
                rows.append((parse_ts_any(x.get("create_time_ms") or x.get("create_time")), float(x["price"]), abs(float(x["size"])) * mult))
        elif venue == "blofin":
            for x in http_json(f"https://openapi.blofin.com/api/v1/market/trades?instId={sym}&limit=40").get("data", []):
                rows.append((parse_ts_any(x.get("ts")), float(x["price"]), float(x["size"]) * mult))
        elif venue == "phemex":
            for x in http_json(f"https://api.phemex.com/md/v2/trade?symbol={sym}").get("result", {}).get("trades_p", []):
                rows.append((parse_ts_any(x[0]), float(x[2]), float(x[3]) * mult))
        elif venue == "whitebit":
            for x in http_json(f"https://whitebit.com/api/v4/public/trades/{sym}"):
                rows.append((parse_ts_any(x.get("trade_timestamp")), float(x["price"]), float(x["base_volume"]) * mult))
        elif venue == "valr":
            for x in http_json(f"https://api.valr.com/v1/public/{sym}/trades?limit=40"):
                rows.append((parse_ts_any(x.get("tradedAt")), float(x["price"]), float(x["quantity"]) * mult))
        elif venue == "btse-futures":
            for x in http_json(f"https://api.btse.com/futures/api/v2.1/trades?symbol={sym}&count=40"):
                rows.append((parse_ts_any(x.get("timestamp")), float(x["price"]), float(x["size"]) * mult))
        elif venue == "xt-futures":
            for x in http_json(f"https://fapi.xt.com/future/market/v1/public/q/deal?symbol={sym}&num=40").get("result", []):
                rows.append((parse_ts_any(x.get("t")), float(x["p"]), float(x["a"]) * mult))
        elif venue == "toobit-futures":
            for x in http_json(f"https://api.toobit.com/quote/v1/trades?symbol={sym}&limit=40"):
                rows.append((parse_ts_any(x.get("t")), float(x["p"]), float(x["q"]) * mult))
        elif venue == "poloniex-futures":
            for x in http_json(f"https://api.poloniex.com/v3/market/trades?symbol={sym}&limit=40").get("data", []):
                rows.append((parse_ts_any(x.get("cT")), float(x["px"]), float(x["qty"]) * mult))
        elif venue == "pionex":
            for x in http_json(f"https://api.pionex.com/api/v1/market/trades?symbol={sym}&limit=40").get("data", {}).get("trades", []):
                rows.append((parse_ts_any(x.get("timestamp")), float(x["price"]), float(x["size"]) * mult))
        elif venue == "bitfinex":
            for x in http_json(f"https://api-pub.bitfinex.com/v2/trades/{sym}/hist?limit=40"):
                rows.append((parse_ts_any(x[1]), float(x[3]), abs(float(x[2]))))
        elif venue == "digifinex-spot":
            for x in http_json(f"https://openapi.digifinex.com/v3/trades?symbol={sym}&limit=40").get("data", []):
                rows.append((parse_ts_any(x.get("date")), float(x["price"]), float(x["amount"])))
        elif venue == "hotcoin-spot":
            for x in http_json(f"https://api.hotcoinfin.com/v1/trade?symbol={sym}&count=40").get("data", {}).get("trades", []):
                rows.append((parse_ts_any(x.get("time")), float(x["price"]), float(x["amount"])))
        elif venue == "bigone-spot":
            for x in http_json(f"https://big.one/api/v3/asset_pairs/{sym}/trades?limit=40").get("data", []):
                rows.append((parse_ts_any(x.get("inserted_at")), float(x["price"]), float(x["amount"])))
        else:
            return {"note": "public_trades_not_exposed"}
        return summarize_trades(rows, now_ts, reported_24h_usd=vol24h)
    except Exception as e:
        return {"error": str(e)[:100]}


def main():
    t0_iso = datetime.now(timezone.utc).isoformat()
    print("Loading contract multipliers, reported 24h volumes & Binance reference mids...")
    bin_ref, meta, meta_errors = fetch_contract_multipliers_and_vols()
    print(f"Loaded {len(meta)} market specs, {len(bin_ref)} Binance refs, {len(meta_errors)} meta errors.")

    snaps = {(v, s): [] for v, s, *_ in TARGETS}
    book_errors = {}

    for snap_i in range(4):
        t_start = time.monotonic()
        def job(t):
            v, s, *_ = t
            mult = meta.get((v, s), {}).get("mult", 1.0)
            b, err = fetch_book_for(v, s, mult)
            return (v, s), b, err

        with concurrent.futures.ThreadPoolExecutor(max_workers=24) as ex:
            for key, b, err in ex.map(job, TARGETS):
                if b:
                    snaps[key].append(b)
                elif err and key not in book_errors:
                    book_errors[key] = err
        print(f"  Snapshot {snap_i+1}/4 complete ({sum(1 for v in snaps.values() if len(v) > snap_i)}/{len(TARGETS)} ok)")
        if snap_i < 3:
            time.sleep(max(0.0, 5.0 - (time.monotonic() - t_start)))

    print("Fetching live recent trade prints across all targets...")
    now_ts = time.time()
    trades_res = {}
    def tjob(t):
        v, s, *_ = t
        m = meta.get((v, s), {})
        return (v, s), fetch_trades_for(v, s, m.get("mult", 1.0), now_ts, m.get("vol24h_usd"))

    with concurrent.futures.ThreadPoolExecutor(max_workers=24) as ex:
        for key, res in ex.map(tjob, TARGETS):
            trades_res[key] = res

    rows = []
    for v, s, ref_sym, mkr_est, tkr_est, au_cls in TARGETS:
        ss = snaps[(v, s)]
        m = meta.get((v, s), {})
        tr = trades_res.get((v, s), {})
        if not ss:
            rows.append({
                "venue": v,
                "symbol": s,
                "au_class": au_cls,
                "error": book_errors.get((v, s), "no_snapshots"),
            })
            continue
        spreads = [x["spread_bps"] for x in ss]
        px_ch = sum(1 for i in range(1, len(ss)) if ss[i]["bid"] != ss[i-1]["bid"] or ss[i]["ask"] != ss[i-1]["ask"])
        sz_ch = sum(1 for i in range(1, len(ss)) if ss[i]["bid_sz"] != ss[i-1]["bid_sz"] or ss[i]["ask_sz"] != ss[i-1]["ask_sz"])
        n_int = max(1, len(ss) - 1)
        basis = None
        if ref_sym and ref_sym in bin_ref:
            basis = round((ss[-1]["mid"] - bin_ref[ref_sym]) / bin_ref[ref_sym] * 10_000.0, 2)
        sp50 = pct(spreads, 50)
        vol24 = m.get("vol24h_usd")
        # Wash-vol / zombie flags
        flags = []
        if tr.get("last_trade_age_sec") is not None and tr["last_trade_age_sec"] > 3600:
            flags.append("ZOMBIE_STALE_TRADES_>1H")
        if vol24 and vol24 > 50_000_000 and tr.get("obs_to_reported_ratio") is not None and tr["obs_to_reported_ratio"] < 0.05:
            flags.append("WASH_VOL_SUSPECT_LOW_OBS_RATIO")
        if vol24 and vol24 > 200_000_000 and pct([x["t1_min_usd"] for x in ss], 50) < 5000:
            flags.append("THIN_T1_VS_HUGE_VOL")
        if sp50 is not None and sp50 < 1.5 and px_ch == n_int:
            flags.append("SHARK_TANK")

        rows.append({
            "venue": v,
            "symbol": s,
            "display_name": m.get("name"),
            "au_class": au_cls,
            "contract_mult": m.get("mult", 1.0),
            "vol_24h_usd_reported": round(vol24, 1) if vol24 is not None else None,
            "n_snaps": len(ss),
            "spread_p10": pct(spreads, 10),
            "spread_p50": sp50,
            "spread_p90": pct(spreads, 90),
            "walk_500_bps": pct([x["walk_500_bps"] for x in ss if x["walk_500_bps"] is not None], 50),
            "walk_2000_bps": pct([x["walk_2000_bps"] for x in ss if x["walk_2000_bps"] is not None], 50),
            "walk_5000_bps": pct([x["walk_5000_bps"] for x in ss if x["walk_5000_bps"] is not None], 50),
            "t1_min_usd": pct([x["t1_min_usd"] for x in ss], 50),
            "t5_min_usd": pct([x["t5_min_usd"] for x in ss], 50),
            "bbo_px_refresh_5s_pct": round(100.0 * px_ch / n_int, 1),
            "bbo_sz_refresh_5s_pct": round(100.0 * sz_ch / n_int, 1),
            "basis_vs_binance_bps": basis,
            "tier0_maker_bps_est": mkr_est,
            "tier0_taker_bps_est": tkr_est,
            "est_half_spread_minus_maker_bps": round(sp50 / 2.0 - mkr_est, 2) if sp50 is not None else None,
            "trades": tr,
            "flags": flags,
        })

    out = {
        "generated_utc": t0_iso,
        "vantage": "Sydney, NSW, Australia",
        "meta_errors": meta_errors,
        "targets_total": len(TARGETS),
        "targets_ok": sum(1 for r in rows if "error" not in r),
        "results": rows,
    }
    OUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    with open(OUT_PATH, "w") as f:
        json.dump(out, f, indent=2)
    print(f"\nWrote {OUT_PATH} ({OUT_PATH.stat().st_size / 1024:.1f} KB)")

    print(f"\n{'Venue':<17} {'Symbol':<15} {'Vol24hM':>8} {'Sp50':>6} {'W500/2k/5k':<17} {'T5$':>8} {'Ref%':>5} {'P/m':>6} {'AgeS':>7} {'Obs/Rep':>7} {'Basis':>7} {'Flags'}")
    for r in rows:
        if "error" in r:
            print(f"{r['venue']:<17} {r['symbol']:<15} ERROR: {r['error']}")
            continue
        vm = f"{r['vol_24h_usd_reported']/1e6:.1f}" if r['vol_24h_usd_reported'] is not None else "-"
        tr = r.get("trades") or {}
        wk = f"{r['walk_500_bps']}/{r['walk_2000_bps']}/{r['walk_5000_bps']}"
        print(
            f"{r['venue']:<17} {r['symbol']:<15} {vm:>8} {str(r['spread_p50']):>6} {wk:<17} "
            f"{str(r['t5_min_usd']):>8} {str(r['bbo_px_refresh_5s_pct']):>5} "
            f"{str(tr.get('prints_per_min','-')):>6} {str(tr.get('last_trade_age_sec','-')):>7} "
            f"{str(tr.get('obs_to_reported_ratio','-')):>7} {str(r['basis_vs_binance_bps']):>7} {','.join(r['flags'])}"
        )


if __name__ == "__main__":
    main()
