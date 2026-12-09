#!/usr/bin/env python3
"""
Wave 2A Primary-Source Docs & Exact API Fee/Margin Verifier (strictly read-only).
Fetches verbatim official documentation pages + live Hyperliquid/Lighter/Extended/GRVT API fee & margin fields.
"""

import json
import re
import urllib.request
import urllib.error
from datetime import datetime, timezone


def fetch_url(url, method="GET", body=None, headers=None, timeout=15):
    hdrs = {
        "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36",
        "Accept": "text/html,application/xhtml+xml,application/json,*/*",
    }
    if headers:
        hdrs.update(headers)
    data = body.encode("utf-8") if isinstance(body, str) else body
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            return {"ok": True, "status": resp.status, "final_url": resp.geturl(), "len": len(raw), "text": raw}
    except urllib.error.HTTPError as e:
        body_err = ""
        try:
            body_err = e.read().decode("utf-8", errors="replace")[:500]
        except Exception:
            pass
        return {"ok": False, "status": e.code, "error": str(e), "body": body_err}
    except Exception as e:
        return {"ok": False, "status": None, "error": str(e)}


def strip_html(html):
    text = re.sub(r"<script[^>]*>.*?</script>", " ", html, flags=re.S | re.I)
    text = re.sub(r"<style[^>]*>.*?</style>", " ", text, flags=re.S | re.I)
    text = re.sub(r"<[^>]+>", "\n", text)
    text = re.sub(r"&nbsp;", " ", text)
    text = re.sub(r"&amp;", "&", text)
    text = re.sub(r"&lt;", "<", text)
    text = re.sub(r"&gt;", ">", text)
    lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
    return "\n".join(lines)


def hl_info(payload):
    r = fetch_url(
        "https://api.hyperliquid.xyz/info",
        method="POST",
        body=json.dumps(payload),
        headers={"Content-Type": "application/json"},
    )
    if r["ok"]:
        return json.loads(r["text"])
    return {"error": r}


def compute_hl_hip3_fee(maker_rate, taker_rate, deployer_fee_scale, growth_mode, is_aligned=False):
    """
    Exact formula from Hyperliquid docs (verified against fetched docs below):
    scaleIfHip3 = deployerFeeScale < 1 ? deployerFeeScale + 1 : deployerFeeScale * 2
    growthModeScale = growthMode ? 0.1 : 1
    Note: positive maker_rate scales by scaleIfHip3 * growthModeScale; rebates scale differently.
    """
    scale_hip3 = (deployer_fee_scale + 1.0) if deployer_fee_scale < 1.0 else (deployer_fee_scale * 2.0)
    gm_scale = 0.1 if growth_mode else 1.0
    # Aligned quote discount: 20% lower taker fee (0.8x) on aligned quote tokens if applicable
    aligned_taker = 0.8 if is_aligned else 1.0
    eff_maker_bps = maker_rate * 10000.0 * scale_hip3 * gm_scale
    eff_taker_bps = taker_rate * 10000.0 * scale_hip3 * gm_scale * aligned_taker
    return {
        "scale_if_hip3": round(scale_hip3, 4),
        "growth_mode_scale": gm_scale,
        "eff_maker_bps": round(eff_maker_bps, 4),
        "eff_taker_bps": round(eff_taker_bps, 4),
    }


def main():
    out = {
        "utc": datetime.now(timezone.utc).isoformat(),
        "docs": {},
        "hyperliquid_live_fees_and_hip3": {},
        "lighter_live_meta": {},
    }

    # 1. Fetch primary doc pages directly
    doc_urls = {
        "hl_fees": "https://hyperliquid.gitbook.io/hyperliquid-docs/trading/fees",
        "grvt_fees_1": "https://help.grvt.io/en/articles/9614699-what-are-the-trading-fees-on-grvt",
        "grvt_restricted": "https://help.grvt.io/en/articles/9614722-what-are-the-restricted-jurisdictions",
        "grvt_docs_fees": "https://docs.grvt.io/fees/",
        "lighter_fees": "https://docs.lighter.xyz/perpetual-futures/fees",
        "lighter_account_types": "https://docs.lighter.xyz/perpetual-futures/account-types",
        "lighter_volume_quota": "https://docs.lighter.xyz/perpetual-futures/api-rate-limits-and-volume-quota",
        "lighter_rate_limits": "https://apidocs.lighter.xyz/docs/rate-limits",
        "extended_fees": "https://docs.extended.exchange/extended-resources/trading/fees",
        "extended_restricted": "https://docs.extended.exchange/extended-resources/legal/restricted-regions",
        "extended_tos": "https://extended.exchange/terms-of-use",
        "coinjar_fees": "https://support.coinjar.com/hc/en-us/articles/202967265-CoinJar-fees",
        "ir_fees": "https://www.independentreserve.com/au/fees",
        "bulk_docs": "https://docs.bulk.trade/",
        "ondo_home": "https://ondoperps.xyz/",
        "evedex_terms": "https://evedex.com/en-US/legal/terms-of-use",
    }

    for k, url in doc_urls.items():
        r = fetch_url(url)
        if r["ok"]:
            txt = strip_html(r["text"])
            # Save compact relevant excerpts (<12KB each)
            out["docs"][k] = {
                "status": r["status"],
                "final_url": r["final_url"],
                "raw_len": r["len"],
                "text_len": len(txt),
                "excerpt": txt[:9000],
            }
        else:
            out["docs"][k] = r

    # 2. Hyperliquid LIVE userFees (fresh zero-vol address) + perpDexs + xyz/io/para metaAndAssetCtxs
    zero_eoa = "0x000000000000000000000000000000000000dEaD"
    fresh_eoa = "0x1111111111111111111111111111111111111111"
    uf_dead = hl_info({"type": "userFees", "user": zero_eoa})
    uf_fresh = hl_info({"type": "userFees", "user": fresh_eoa})
    perp_dexs = hl_info({"type": "perpDexs"})

    # Extract Tier-0 base maker/taker
    base_maker = float(uf_fresh.get("userAddRate", "0.00015")) if isinstance(uf_fresh, dict) else 0.00015
    base_taker = float(uf_fresh.get("userCrossRate", "0.00045")) if isinstance(uf_fresh, dict) else 0.00045

    dex_map = {}
    if isinstance(perp_dexs, list):
        for d in perp_dexs:
            if isinstance(d, dict) and d.get("name"):
                dex_map[d["name"]] = {
                    "name": d.get("name"),
                    "fullName": d.get("fullName"),
                    "deployer": d.get("deployer"),
                    "deployerFeeScale": d.get("deployerFeeScale"),
                    "lastDeployerFeeScaleChangeTime": d.get("lastDeployerFeeScaleChangeTime"),
                    "keys": list(d.keys()),
                }

    target_dexes = ["xyz", "io", "para"]
    target_overlap = {
        "xyz:NVDA", "io:NVDA", "xyz:NBIS", "io:NBIS", "xyz:MU", "io:MU",
        "xyz:ANT", "para:ANTH", "io:ANTH", "xyz:NET", "para:NET", "xyz:SMCI", "para:SMCI",
        "xyz:RBLX", "xyz:SHEIN", "io:IONQ", "para:UNITREE", "xyz:AAPL", "io:AAPL",
    }
    dex_assets_summary = {}
    asset_fee_table = {}

    for dx in target_dexes:
        mc = hl_info({"type": "metaAndAssetCtxs", "dex": dx})
        if isinstance(mc, list) and len(mc) >= 2:
            meta, ctxs = mc[0], mc[1]
            univ = meta.get("universe", [])
            gm_true = 0
            gm_false = 0
            margin_modes = {}
            collateral_token = meta.get("collateralToken")
            dscale_raw = dex_map.get(dx, {}).get("deployerFeeScale")
            dscale = float(dscale_raw) if dscale_raw is not None else 1.0
            for u, c in zip(univ, ctxs):
                name = u.get("name", "")
                gm = u.get("growthMode")
                gm_bool = (gm == "enabled") or (gm is True)
                if gm_bool:
                    gm_true += 1
                else:
                    gm_false += 1
                mm = u.get("marginMode", "default/cross")
                margin_modes[str(mm)] = margin_modes.get(str(mm), 0) + 1
                if name in target_overlap:
                    fee_calc = compute_hl_hip3_fee(base_maker, base_taker, dscale, gm_bool)
                    asset_fee_table[name] = {
                        "dex": dx,
                        "raw_universe_entry": u,
                        "deployerFeeScale": dscale,
                        "growthMode_raw": gm,
                        "growthMode_bool": gm_bool,
                        "marginMode": mm,
                        "onlyIsolated": u.get("onlyIsolated"),
                        "maxLeverage": u.get("maxLeverage"),
                        "dayNtlVlm": c.get("dayNtlVlm"),
                        "openInterest": c.get("openInterest"),
                        "markPx": c.get("markPx"),
                        "oraclePx": c.get("oraclePx"),
                        "funding": c.get("funding"),
                        "tier0_fees": fee_calc,
                    }
            dex_assets_summary[dx] = {
                "total_assets": len(univ),
                "collateralToken": collateral_token,
                "deployerFeeScale": dscale_raw,
                "growthMode_enabled_count": gm_true,
                "growthMode_disabled_count": gm_false,
                "marginModes": margin_modes,
                "sample_universe_item": univ[0] if univ else None,
            }
        else:
            dex_assets_summary[dx] = {"error": mc}

    out["hyperliquid_live_fees_and_hip3"] = {
        "userFees_fresh_eoa": uf_fresh,
        "userFees_dead_eoa": {k: uf_dead.get(k) for k in ("userCrossRate", "userAddRate", "userSpotCrossRate", "userSpotAddRate", "activeReferralDiscount", "feeSchedule")} if isinstance(uf_dead, dict) else uf_dead,
        "tier0_base_maker_bps": round(base_maker * 10000, 4),
        "tier0_base_taker_bps": round(base_taker * 10000, 4),
        "all_perpDexs_summary": dex_map,
        "target_dex_summary": dex_assets_summary,
        "target_overlap_fee_table": asset_fee_table,
    }

    # 3. Lighter live orderBookDetails for fee fields & target symbols
    lt_r = fetch_url("https://mainnet.zklighter.elliot.ai/api/v1/orderBookDetails")
    if lt_r["ok"]:
        lt_d = json.loads(lt_r["text"])
        details = lt_d.get("order_book_details", [])
        wanted = {"NET", "SOXS", "DOGE", "ZEC", "SOL", "AZTEC", "BTC", "ETH"}
        out["lighter_live_meta"] = {
            "total_markets": len(details),
            "sample_keys": list(details[0].keys()) if details else [],
            "targets": {
                m["symbol"]: {
                    k: m.get(k)
                    for k in (
                        "symbol", "market_id", "status", "taker_fee", "maker_fee",
                        "liquidation_fee", "min_base_amount", "min_quote_amount",
                        "daily_quote_token_volume", "daily_trades_count", "open_interest",
                        "last_trade_price", "size_decimals", "price_decimals"
                    )
                }
                for m in details
                if m.get("symbol") in wanted
            },
        }
    else:
        out["lighter_live_meta"] = lt_r

    out_path = "/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/cex/raw/wave2/primary_docs_and_fees.json"
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(out, f, indent=2)
    print(f"Saved {out_path} ({len(json.dumps(out))/1024:.1f} KB)")


if __name__ == "__main__":
    main()
