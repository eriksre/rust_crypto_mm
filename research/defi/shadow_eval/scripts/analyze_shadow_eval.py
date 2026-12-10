#!/usr/bin/env python3
"""
Track 1 Comprehensive Quantitative Analyzer for hip3_cross_dex and dln_evm_filler.
Reads ONLY raw captures under research/defi/shadow_eval/raw/ and writes
research/defi/shadow_eval/raw/shadow_eval_summary.json + prints audit tables.
"""
import collections
import json
import math
import os
from datetime import datetime, timezone

RAW_DIR = "research/defi/shadow_eval/raw"
SUMMARY_PATH = os.path.join(RAW_DIR, "shadow_eval_summary.json")

# Canonical token addresses (lowercase) matching config/defi_dln_evm_filler.example.yaml (+ Polygon native POL)
CANONICAL_TOKENS = {
    # Arbitrum (42161)
    (42161, "0xaf88d065e77c8cc2239327c5edb3a432268e5831"): ("USDC", "stable"),
    (42161, "0xfd086bc7cd5c481dcc9c85ebe478a1c0b69fcbb9"): ("USDT0", "stable"),
    (42161, "0x0000000000000000000000000000000000000000"): ("ETH", "ETH"),
    (42161, "0x82af49447d8a07e3bd95bd0d56f35241523fbab1"): ("WETH", "ETH"),
    (42161, "0x2f2a2543b76a4166549f7aab2e75bef0aefc5b0f"): ("WBTC", "BTC"),
    # Base (8453)
    (8453, "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913"): ("USDC", "stable"),
    (8453, "0xfde4c96c8593536e31f229ea8f37b2ada2699bb2"): ("USDT", "stable"),
    (8453, "0x0000000000000000000000000000000000000000"): ("ETH", "ETH"),
    (8453, "0x4200000000000000000000000000000000000006"): ("WETH", "ETH"),
    (8453, "0x0555e30da8f98308edb960aa94c0db47230d2b9c"): ("WBTC", "BTC"),
    # BSC (56)
    (56, "0x8ac76a51cc950d9822d68b83fe1ad97b32cd580d"): ("USDC", "stable"),
    (56, "0x55d398326f99059ff775485246999027b3197955"): ("USDT", "stable"),
    (56, "0x0000000000000000000000000000000000000000"): ("BNB", "BNB"),
    (56, "0xbb4cdb9cbd36b01bd1cbaebf2de08d9173bc095c"): ("WBNB", "BNB"),
    (56, "0x2170ed0880ac9a755fd29b2688956bd959f933f8"): ("WETH", "ETH"),
    (56, "0x7130d2a12b9bcbfae4f2634d864a1df1ce3ead9c"): ("WBTC", "BTC"),
    # Polygon (137)
    (137, "0x3c499c542cef5e3811e1192ce70d8cc03d5c3359"): ("USDC", "stable"),
    (137, "0xc2132d05d31c914a87c6611c10748aeb04b58e8f"): ("USDT0", "stable"),
    (137, "0x7ceb23fd6bc0add59e62ac25578270cff1b9f619"): ("WETH", "ETH"),
    (137, "0x1bfd67037b42cf73acf2047067bd4f2c47d9bfd6"): ("WBTC", "BTC"),
    (137, "0x0000000000000000000000000000000000000000"): ("POL", "POL"),  # tracked, noted vs config
    # Avalanche (43114)
    (43114, "0xb97ef9ef8734c71904d8002f8b6bc66dd9c48a6e"): ("USDC", "stable"),
    (43114, "0x9702230a8ea53601f5cd2dc00fdbc13d4df4a8c7"): ("USDT", "stable"),
    (43114, "0x0000000000000000000000000000000000000000"): ("AVAX", "AVAX"),
    (43114, "0xb31f66aa3c1e785363f0875a1b74e27b85fd66c7"): ("WAVAX", "AVAX"),
    (43114, "0x49d5c2bdffac6ce2bfdb6640f4f80f226bc10bab"): ("WETH", "ETH"),
    (43114, "0x152b9d0fdc40c096757f570a51e494bd4b943e50"): ("WBTC", "BTC"),
    # HyperEVM (100000022)
    (100000022, "0xb88339cb7199b77e23db6e890353e22632ba630f"): ("USDC", "stable"),
    (100000022, "0xb8ce59fc3717ada4c02eadf9682a9e934f625ebb"): ("USDT0", "stable"),
    (100000022, "0x0000000000000000000000000000000000000000"): ("HYPE", "HYPE"),
    (100000022, "0x5555555555555555555555555555555555555555"): ("WHYPE", "HYPE"),
    (100000022, "0xbe6727b535545c67d5caa73dea54865b92cf7907"): ("WETH", "ETH"),
    (100000022, "0x9fdbda0a5e284c32744d2f17ee5c74b284993463"): ("WBTC", "BTC"),
}

# Config-matched unlock_execution_fee_wei & L1 data fee (wei) from config/defi_dln_evm_filler.example.yaml
CHAIN_EXEC_CFG = {
    "Arbitrum": {"native": "ETH", "unlock_exec_fee_wei": 200_000_000_000_000, "l1_data_fee_wei": 20_000_000_000_000},
    "Base": {"native": "ETH", "unlock_exec_fee_wei": 200_000_000_000_000, "l1_data_fee_wei": 10_000_000_000_000},
    "Bsc": {"native": "BNB", "unlock_exec_fee_wei": 1_000_000_000_000_000, "l1_data_fee_wei": 0},
    "Polygon": {"native": "POL", "unlock_exec_fee_wei": 100_000_000_000_000_000, "l1_data_fee_wei": 0},
    "Avalanche": {"native": "AVAX", "unlock_exec_fee_wei": 20_000_000_000_000_000, "l1_data_fee_wei": 0},
    "HyperEvm": {"native": "HYPE", "unlock_exec_fee_wei": 10_000_000_000_000_000, "l1_data_fee_wei": 0},
}


def pct(vals, p):
    if not vals:
        return None
    s = sorted(vals)
    k = (len(s) - 1) * (p / 100.0)
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return s[int(k)]
    return s[f] + (s[c] - s[f]) * (k - f)


def stats_summary(vals):
    if not vals:
        return {"n": 0}
    return {
        "n": len(vals),
        "mean": round(sum(vals) / len(vals), 3),
        "p50": round(pct(vals, 50), 3),
        "p90": round(pct(vals, 90), 3),
        "p95": round(pct(vals, 95), 3),
        "max": round(max(vals), 3),
        "min": round(min(vals), 3),
    }


def analyze_hip3():
    meta = json.load(open(os.path.join(RAW_DIR, "hip3_shadow_meta.json")))
    snaps = [json.loads(l) for l in open(os.path.join(RAW_DIR, "hip3_shadow_snaps.jsonl"))]

    # Fee scenarios (bps)
    # Scenario A: Tier-0 measured base fees (4.5 taker / 1.5 maker)
    #   TT round-trip = 2 * (4.5 + 4.5) = 18.0 bps
    #   MT entry + TT exit = (1.5 + 4.5) + (4.5 + 4.5) = 15.0 bps (MT both ways = 12.0 bps)
    # Scenario B: growthMode assumed fees (0.9 taker / 0.3 maker)
    #   TT round-trip = 2 * (0.9 + 0.9) = 3.6 bps
    #   MT entry + TT exit = (0.3 + 0.9) + (0.9 + 0.9) = 3.0 bps (MT both ways = 2.4 bps)
    SCEN_A_TT_RT = 18.0
    SCEN_A_MT_RT = 15.0
    SCEN_A_MT_OPT = 12.0
    SCEN_B_TT_RT = 3.6
    SCEN_B_MT_RT = 3.0
    SCEN_B_MT_OPT = 2.4

    # Use funding_history_end if present else funding_history_start
    fhist = meta.get("funding_history_end") or meta.get("funding_history_start") or {}

    # Compute actual snapshot spacing
    epochs = [s["epoch_s"] for s in snaps]
    dt_list = [epochs[i + 1] - epochs[i] for i in range(len(epochs) - 1)]
    med_dt = pct(dt_list, 50) if dt_list else 13.0

    # Find indices for +10..15s (~1 snap), +30s (~2 snaps), +60s (~5 snaps)
    def find_future_idx(i, target_s):
        t0 = snaps[i]["epoch_s"]
        best_j = None
        best_err = 9999.0
        for j in range(i + 1, len(snaps)):
            dt = snaps[j]["epoch_s"] - t0
            err = abs(dt - target_s)
            if err < best_err and dt >= target_s * 0.65 and dt <= target_s * 1.45:
                best_err = err
                best_j = j
            if dt > target_s * 1.5:
                break
        return best_j

    pair_results = []
    # Aggregate delay decay across ALL qualifying pairs
    decay_tt_all = {15: [], 30: [], 60: []}
    decay_tt_scenB = {15: [], 30: [], 60: []}  # conditioned on gross_cross(t) > 3.6 bps
    decay_mt_scenB = {15: [], 30: [], 60: []}  # conditioned on mt_gross(t) > 3.0 bps

    for p in meta["tracked_pairs"]:
        a, b = p["leg_a"], p["leg_b"]
        # 24h funding history spread (B - A: long A / short B receives funding_B - funding_A)
        fa = {x["time"]: x["fundingRate"] for x in fhist.get(a, []) if x.get("fundingRate") is not None}
        fb = {x["time"]: x["fundingRate"] for x in fhist.get(b, []) if x.get("fundingRate") is not None}
        common_t = sorted(set(fa) & set(fb))[-24:]
        if common_t:
            # Hourly diff: (fb - fa) > 0 means Long A / Short B earns positive funding
            hr_diffs = [fb[t] - fa[t] for t in common_t]
            mean_hr_diff = sum(hr_diffs) / len(hr_diffs)
            daily_bps_longA_shortB = mean_hr_diff * 24.0 * 1e4  # bps per 24h
            ann_pct_longA_shortB = mean_hr_diff * 24.0 * 365.0 * 100.0
            abs_daily_bps = abs(daily_bps_longA_shortB)
            abs_ann_pct = abs(ann_pct_longA_shortB)
            fund_dir = 1 if daily_bps_longA_shortB >= 0 else -1  # +1: Long A / Short B; -1: Long B / Short A
            persist_pct = sum(1 for d in hr_diffs if (d >= 0) == (mean_hr_diff >= 0)) / len(hr_diffs) * 100.0
            leg_a_ann = sum(fa[t] for t in common_t) / len(common_t) * 24 * 365 * 100
            leg_b_ann = sum(fb[t] for t in common_t) / len(common_t) * 24 * 365 * 100
        else:
            daily_bps_longA_shortB = ann_pct_longA_shortB = abs_daily_bps = abs_ann_pct = persist_pct = 0.0
            leg_a_ann = leg_b_ann = 0.0
            fund_dir = 1

        # Per-snapshot metrics (strictly gating per snapshot: oracle <= 15 bps, growthMode == enabled, feeScale <= 1.0)
        valid_snaps = 0
        oracle_diffs = []
        tt_gross_list = []
        tt_dir_list = []  # (snap_idx, dir: +1=LongA/ShortB, -1=LongB/ShortA, gross_bps, mt_gross_bps, mt_dir)
        mt_gross_list = []
        spread_a_list, spread_b_list = [], []
        tob_a_list, tob_b_list = [], []
        t5_a_list, t5_b_list = [], []
        day_vol_a, day_vol_b = [], []
        snap_fund_daily_bps = []

        # Track quote update frequency (BBO changes & book time_ms changes)
        prev_bbo_a = prev_bbo_b = None
        bbo_chg_a = bbo_chg_b = 0
        bbo_obs = 0
        prev_tms_a = prev_tms_b = None
        tms_chg_a = tms_chg_b = 0

        # Store directed TT/MT series by snap_idx for exact delay decay
        snap_dir_data = {}  # snap_idx -> {tt_ab, tt_ba, mt_ab, mt_ba}

        for idx, sn in enumerate(snaps):
            ca = sn["ctx"].get(a)
            cb = sn["ctx"].get(b)
            ba = sn["books"].get(a)
            bb = sn["books"].get(b)
            if not (ca and cb and ba and bb):
                continue
            if not (ba.get("bids") and ba.get("asks") and bb.get("bids") and bb.get("asks")):
                continue
            oa, ob = ca.get("oraclePx"), cb.get("oraclePx")
            if not (oa and ob and min(oa, ob) > 0):
                continue
            odiff = abs(oa - ob) / min(oa, ob) * 1e4
            oracle_diffs.append(odiff)
            # Strict gate per prompt: |oraclePx_A - oraclePx_B| <= 15 bps AND growthMode == "enabled"
            if odiff > 15.0:
                continue
            if ca.get("growthMode") != "enabled" or cb.get("growthMode") != "enabled":
                continue
            if ca.get("isDelisted") or cb.get("isDelisted"):
                continue
            # Check deployerFeeScale <= 1.0 if present
            fsa = float(ca.get("deployerFeeScale") or 1.0)
            fsb = float(cb.get("deployerFeeScale") or 1.0)
            if fsa > 1.0 or fsb > 1.0:
                continue

            valid_snaps += 1
            a_bid, a_bid_sz = ba["bids"][0][0], ba["bids"][0][1]
            a_ask, a_ask_sz = ba["asks"][0][0], ba["asks"][0][1]
            b_bid, b_bid_sz = bb["bids"][0][0], bb["bids"][0][1]
            b_ask, b_ask_sz = bb["asks"][0][0], bb["asks"][0][1]
            a_mid = (a_bid + a_ask) / 2.0
            b_mid = (b_bid + b_ask) / 2.0

            sp_a = (a_ask - a_bid) / a_mid * 1e4
            sp_b = (b_ask - b_bid) / b_mid * 1e4
            spread_a_list.append(sp_a)
            spread_b_list.append(sp_b)

            tob_a = min(a_bid * a_bid_sz, a_ask * a_ask_sz)
            tob_b = min(b_bid * b_bid_sz, b_ask * b_ask_sz)
            tob_a_list.append(tob_a)
            tob_b_list.append(tob_b)

            t5_a = min(sum(px * sz for px, sz, _ in ba["bids"]), sum(px * sz for px, sz, _ in ba["asks"]))
            t5_b = min(sum(px * sz for px, sz, _ in bb["bids"]), sum(px * sz for px, sz, _ in bb["asks"]))
            t5_a_list.append(t5_a)
            t5_b_list.append(t5_b)

            if ca.get("dayNtlVlm") is not None:
                day_vol_a.append(ca["dayNtlVlm"])
            if cb.get("dayNtlVlm") is not None:
                day_vol_b.append(cb["dayNtlVlm"])
            if ca.get("funding") is not None and cb.get("funding") is not None:
                snap_fund_daily_bps.append((cb["funding"] - ca["funding"]) * 24.0 * 1e4)

            # Taker-Taker executable cross:
            # +1 (Long A / Short B): buy A at a_ask, sell B at b_bid -> (b_bid - a_ask) / a_ask * 1e4
            # -1 (Long B / Short A): buy B at b_ask, sell A at a_bid -> (a_bid - b_ask) / b_ask * 1e4
            tt_ab = (b_bid - a_ask) / a_ask * 1e4
            tt_ba = (a_bid - b_ask) / b_ask * 1e4
            tt_best = max(tt_ab, tt_ba)
            tt_dir = 1 if tt_ab >= tt_ba else -1
            tt_gross_list.append(tt_best)

            # Passive Maker-Taker spread (post ALO at BBO on leg B [io/para], IOC hedge on deep leg A [xyz]):
            # +1 (Maker Sell B at b_ask, Taker Buy A at a_ask): Long A / Short B -> (b_ask - a_ask) / a_ask * 1e4
            # -1 (Maker Buy B at b_bid, Taker Sell A at a_bid): Long B / Short A -> (a_bid - b_bid) / b_bid * 1e4
            mt_ab = (b_ask - a_ask) / a_ask * 1e4
            mt_ba = (a_bid - b_bid) / b_bid * 1e4
            mt_best = max(mt_ab, mt_ba)
            mt_dir = 1 if mt_ab >= mt_ba else -1
            mt_gross_list.append(mt_best)

            snap_dir_data[idx] = {"tt_ab": tt_ab, "tt_ba": tt_ba, "mt_ab": mt_ab, "mt_ba": mt_ba}
            tt_dir_list.append((idx, tt_dir, tt_best, mt_dir, mt_best))

            # Quote update frequency
            cur_bbo_a = (a_bid, a_ask)
            cur_bbo_b = (b_bid, b_ask)
            if prev_bbo_a is not None:
                bbo_obs += 1
                if cur_bbo_a != prev_bbo_a:
                    bbo_chg_a += 1
                if cur_bbo_b != prev_bbo_b:
                    bbo_chg_b += 1
            prev_bbo_a, prev_bbo_b = cur_bbo_a, cur_bbo_b
            tms_a, tms_b = ba.get("time_ms"), bb.get("time_ms")
            if prev_tms_a is not None and tms_a != prev_tms_a:
                tms_chg_a += 1
            if prev_tms_b is not None and tms_b != prev_tms_b:
                tms_chg_b += 1
            prev_tms_a, prev_tms_b = tms_a, tms_b

        if valid_snaps == 0:
            continue

        # Basis + 24h funding combined edge (in the exact trade direction!)
        tt_plus_fund_list = []
        mt_plus_fund_list = []
        for idx, tt_dir, tt_best, mt_dir, mt_best in tt_dir_list:
            # Check both directions with funding attached
            sd = snap_dir_data[idx]
            f_ab = daily_bps_longA_shortB
            f_ba = -daily_bps_longA_shortB
            tt_plus_fund_list.append(max(sd["tt_ab"] + f_ab, sd["tt_ba"] + f_ba))
            mt_plus_fund_list.append(max(sd["mt_ab"] + f_ab, sd["mt_ba"] + f_ba))

        # Per-pair delay decay (+15s, +30s, +60s)
        pair_decay_tt = {15: [], 30: [], 60: []}
        for idx, tt_dir, tt_best, mt_dir, mt_best in tt_dir_list:
            for horizon in (15, 30, 60):
                j = find_future_idx(idx, horizon)
                if j is None or j not in snap_dir_data:
                    continue
                fut = snap_dir_data[j]
                fut_tt = fut["tt_ab"] if tt_dir == 1 else fut["tt_ba"]
                fut_mt = fut["mt_ab"] if mt_dir == 1 else fut["mt_ba"]
                if tt_best > 0:
                    decay_tt_all[horizon].append((tt_best, fut_tt))
                if tt_best > SCEN_B_TT_RT:
                    decay_tt_scenB[horizon].append((tt_best, fut_tt))
                    pair_decay_tt[horizon].append((tt_best, fut_tt))
                if mt_best > SCEN_B_MT_RT:
                    decay_mt_scenB[horizon].append((mt_best, fut_mt))

        # Scenario A & B profitability rates
        def pct_gt(arr, thr):
            return round(sum(1 for x in arr if x > thr) / len(arr) * 100.0, 1) if arr else 0.0

        # Funding-only hold-to-breakeven days
        be_days_scenA_tt = round(SCEN_A_TT_RT / abs_daily_bps, 1) if abs_daily_bps > 0.01 else None
        be_days_scenB_tt = round(SCEN_B_TT_RT / abs_daily_bps, 1) if abs_daily_bps > 0.01 else None
        # Net APR for 14-day hold (funding carry only, 1x notional)
        net_apr_14d_scenA = round(abs_ann_pct - (SCEN_A_TT_RT / 100.0) * (365.0 / 14.0), 2)
        net_apr_14d_scenB = round(abs_ann_pct - (SCEN_B_TT_RT / 100.0) * (365.0 / 14.0), 2)
        # Net APR for 30-day hold
        net_apr_30d_scenA = round(abs_ann_pct - (SCEN_A_TT_RT / 100.0) * (365.0 / 30.0), 2)
        net_apr_30d_scenB = round(abs_ann_pct - (SCEN_B_TT_RT / 100.0) * (365.0 / 30.0), 2)

        pair_results.append({
            "pair": f"{a} <-> {b}",
            "canonical": p["canonical"],
            "leg_a": a,
            "leg_b": b,
            "valid_snaps": valid_snaps,
            "only_isolated": [p.get("only_isolated_a"), p.get("only_isolated_b")],
            "margin_mode": [p.get("margin_mode_a"), p.get("margin_mode_b")],
            "oracle_diff_bps_p50": round(pct(oracle_diffs, 50), 2),
            "oracle_diff_bps_max": round(max(oracle_diffs), 2),
            "tt_gross_bps": stats_summary(tt_gross_list),
            "mt_gross_bps": stats_summary(mt_gross_list),
            "tt_plus_24h_fund_bps": stats_summary(tt_plus_fund_list),
            "mt_plus_24h_fund_bps": stats_summary(mt_plus_fund_list),
            "spread_a_p50_bps": round(pct(spread_a_list, 50), 2),
            "spread_b_p50_bps": round(pct(spread_b_list, 50), 2),
            "tob_a_p50_usd": round(pct(tob_a_list, 50), 1),
            "tob_b_p50_usd": round(pct(tob_b_list, 50), 1),
            "tob_min_leg_p50_usd": round(min(pct(tob_a_list, 50), pct(tob_b_list, 50)), 1),
            "t5_a_p50_usd": round(pct(t5_a_list, 50), 1),
            "t5_b_p50_usd": round(pct(t5_b_list, 50), 1),
            "day_vol_a_usd": round(pct(day_vol_a, 50), 0) if day_vol_a else 0,
            "day_vol_b_usd": round(pct(day_vol_b, 50), 0) if day_vol_b else 0,
            "bbo_chg_rate_a_pct": round(bbo_chg_a / max(1, bbo_obs) * 100.0, 1),
            "bbo_chg_rate_b_pct": round(bbo_chg_b / max(1, bbo_obs) * 100.0, 1),
            "funding_24h": {
                "n_hrs": len(common_t),
                "leg_a_ann_pct": round(leg_a_ann, 2),
                "leg_b_ann_pct": round(leg_b_ann, 2),
                "diff_ann_pct_longA_shortB": round(ann_pct_longA_shortB, 2),
                "abs_ann_pct": round(abs_ann_pct, 2),
                "abs_daily_bps": round(abs_daily_bps, 3),
                "sign_persist_pct": round(persist_pct, 1),
                "snap_inst_daily_bps_mean": round(sum(snap_fund_daily_bps) / len(snap_fund_daily_bps), 3) if snap_fund_daily_bps else None,
            },
            "scenario_a_base_45_15": {
                "tt_basis_only_prof_pct": pct_gt(tt_gross_list, SCEN_A_TT_RT),
                "tt_basis_plus_24h_fund_prof_pct": pct_gt(tt_plus_fund_list, SCEN_A_TT_RT),
                "mt_basis_only_prof_pct_15bps": pct_gt(mt_gross_list, SCEN_A_MT_RT),
                "mt_basis_only_prof_pct_12bps": pct_gt(mt_gross_list, SCEN_A_MT_OPT),
                "mt_basis_plus_24h_fund_prof_pct": pct_gt(mt_plus_fund_list, SCEN_A_MT_RT),
                "fund_only_breakeven_days_tt": be_days_scenA_tt,
                "fund_only_net_apr_14d_pct": net_apr_14d_scenA,
                "fund_only_net_apr_30d_pct": net_apr_30d_scenA,
            },
            "scenario_b_growth_09_03": {
                "tt_basis_only_prof_pct": pct_gt(tt_gross_list, SCEN_B_TT_RT),
                "tt_basis_plus_24h_fund_prof_pct": pct_gt(tt_plus_fund_list, SCEN_B_TT_RT),
                "mt_basis_only_prof_pct_3bps": pct_gt(mt_gross_list, SCEN_B_MT_RT),
                "mt_basis_only_prof_pct_24bps": pct_gt(mt_gross_list, SCEN_B_MT_OPT),
                "mt_basis_plus_24h_fund_prof_pct": pct_gt(mt_plus_fund_list, SCEN_B_MT_RT),
                "fund_only_breakeven_days_tt": be_days_scenB_tt,
                "fund_only_net_apr_14d_pct": net_apr_14d_scenB,
                "fund_only_net_apr_30d_pct": net_apr_30d_scenB,
            },
        })

    # Summarize aggregate delay decay
    def summarize_decay(bucket_dict, fee_thr):
        out = {}
        for h, pairs in bucket_dict.items():
            if not pairs:
                out[f"+{h}s"] = {"n": 0}
                continue
            t0_vals = [x[0] for x in pairs]
            tf_vals = [x[1] for x in pairs]
            mean0 = sum(t0_vals) / len(t0_vals)
            meanf = sum(tf_vals) / len(tf_vals)
            out[f"+{h}s"] = {
                "n": len(pairs),
                "t0_mean_bps": round(mean0, 3),
                "tf_mean_bps": round(meanf, 3),
                "t0_p50_bps": round(pct(t0_vals, 50), 3),
                "tf_p50_bps": round(pct(tf_vals, 50), 3),
                "retention_pct": round((meanf / mean0) * 100.0, 1) if mean0 != 0 else None,
                "still_gt_0_pct": round(sum(1 for x in tf_vals if x > 0) / len(tf_vals) * 100.0, 1),
                "still_gt_fee_pct": round(sum(1 for x in tf_vals if x > fee_thr) / len(tf_vals) * 100.0, 1),
            }
        return out

    pair_results.sort(key=lambda r: r["funding_24h"]["abs_ann_pct"], reverse=True)
    return {
        "window_utc": [meta["start_utc"], meta.get("end_utc")],
        "actual_duration_s": meta.get("actual_duration_s"),
        "snaps_captured": len(snaps),
        "median_snap_interval_s": round(med_dt, 2),
        "total_book_errors": meta.get("total_book_errors"),
        "total_meta_errors": meta.get("total_meta_errors"),
        "zero_user_fees": {
            "userCrossRate": (meta.get("zero_user_fees") or {}).get("userCrossRate"),
            "userAddRate": (meta.get("zero_user_fees") or {}).get("userAddRate"),
        },
        "total_overlaps_discovered": len(meta.get("all_overlaps", [])),
        "valid_qualifying_pairs_count": len(pair_results),
        "pairs": pair_results,
        "delay_decay": {
            "tt_conditioned_gt_0bps": summarize_decay(decay_tt_all, 0.0),
            "tt_conditioned_gt_3.6bps_scenB": summarize_decay(decay_tt_scenB, SCEN_B_TT_RT),
            "mt_conditioned_gt_3.0bps_scenB": summarize_decay(decay_mt_scenB, SCEN_B_MT_RT),
        },
    }


def evaluate_dln_order_economics(o: dict, prices: dict, onchain_fees: dict):
    """
    Compute exact gross & net margin in bps and USD under batch=1 and batch=10,
    using exact contemporaneous prices + measured on-chain gate fees + live gas.
    """
    g_ch_id = o.get("give_chain_id")
    t_ch_id = o.get("take_chain_id")
    g_addr = (o.get("give_token_addr") or "").lower()
    t_addr = (o.get("take_token_addr") or "").lower()
    g_amt = o.get("give_amount")
    t_amt = o.get("take_amount")

    g_canon = CANONICAL_TOKENS.get((g_ch_id, g_addr))
    t_canon = CANONICAL_TOKENS.get((t_ch_id, t_addr))
    if not (g_canon and t_canon and g_amt and t_amt):
        return None

    g_sym, g_kind = g_canon
    t_sym, t_kind = t_canon
    is_config_strict_canonical = (g_kind != "POL" and t_kind != "POL")

    def px_for(kind):
        if kind == "stable":
            return 1.0
        return prices.get(kind)

    g_px = px_for(g_kind)
    t_px = px_for(t_kind)
    if not (g_px and t_px and g_px > 0 and t_px > 0):
        return None

    g_usd = g_amt * g_px
    t_usd = t_amt * t_px
    if g_usd <= 0 or t_usd <= 0:
        return None

    gross_usd = g_usd - t_usd
    gross_bps = (gross_usd / g_usd) * 1e4
    is_cross_asset = (g_kind != t_kind)

    src_chain = o.get("give_chain")
    dst_chain = o.get("take_chain")
    src_fee_rec = onchain_fees["chains"].get(src_chain)
    dst_fee_rec = onchain_fees["chains"].get(dst_chain)
    src_cfg = CHAIN_EXEC_CFG.get(src_chain)
    dst_cfg = CHAIN_EXEC_CFG.get(dst_chain)
    if not (src_fee_rec and dst_fee_rec and src_cfg and dst_cfg):
        return None

    src_nat_px = prices.get(src_cfg["native"])
    dst_nat_px = prices.get(dst_cfg["native"])
    if not (src_nat_px and dst_nat_px):
        return None

    # (a) Destination fulfill gas (350k gas * live gas_price + L1 data fee)
    dst_gp = dst_fee_rec.get("gas_price_wei") or 0
    src_gp = src_fee_rec.get("gas_price_wei") or 0
    dst_fulfill_gas_usd = ((350_000 * dst_gp) + dst_cfg["l1_data_fee_wei"]) / 1e18 * dst_nat_px

    # (b) CEX perp hedge taker fee + half-spread (5 bps for cross-asset, 0 for same-asset)
    cex_hedge_bps = 5.0 if is_cross_asset else 0.0
    cex_hedge_usd = t_usd * (cex_hedge_bps / 1e4)

    # (d-part2) Rebalance reserve = 3 bps (matching config)
    rebalance_bps = 3.0
    rebalance_usd = t_usd * (rebalance_bps / 1e4)

    # (c) + (d-part1) Gate fixed native fee + unlock_execution_fee + unlock gas + claim gas amortized by batch size
    gate_fee_usd = (dst_fee_rec["global_fixed_native_fee_wei"] / 1e18) * dst_nat_px
    unlock_exec_fee_usd = (dst_cfg["unlock_exec_fee_wei"] / 1e18) * dst_nat_px
    claim_gas_usd = ((180_000 * src_gp) + src_cfg["l1_data_fee_wei"]) / 1e18 * src_nat_px

    batch_evals = {}
    for b in (1, 10):
        unlock_gas_usd = (((180_000 + 15_000 * b) * dst_gp) + dst_cfg["l1_data_fee_wei"]) / 1e18 * dst_nat_px
        amort_unlock_total_usd = (gate_fee_usd + unlock_exec_fee_usd + unlock_gas_usd + claim_gas_usd) / b
        total_cost_usd = dst_fulfill_gas_usd + cex_hedge_usd + rebalance_usd + amort_unlock_total_usd
        net_usd = gross_usd - total_cost_usd
        net_bps = (net_usd / g_usd) * 1e4
        batch_evals[f"batch_{b}"] = {
            "amort_unlock_usd": round(amort_unlock_total_usd, 4),
            "total_cost_usd": round(total_cost_usd, 4),
            "total_cost_bps": round(total_cost_usd / g_usd * 1e4, 2),
            "net_usd": round(net_usd, 4),
            "net_bps": round(net_bps, 2),
            "passes_floor_12bps_1p5usd": (g_usd >= 250.0 and net_usd >= max(1.50, t_usd * 0.0012)),
        }

    c_ts = o.get("created_block_ts") or o.get("creation_ts")
    f_ts = o.get("fulfilled_block_ts")
    su_ts = o.get("sent_unlock_ts")
    cu_ts = o.get("claimed_unlock_ts")

    return {
        "order_id": o["order_id"],
        "corridor": f"{src_chain}:{g_sym}->{dst_chain}:{t_sym}",
        "src_chain": src_chain,
        "dst_chain": dst_chain,
        "give_kind": g_kind,
        "take_kind": t_kind,
        "is_cross_asset": is_cross_asset,
        "is_config_strict_canonical": is_config_strict_canonical,
        "is_permissionless": (o.get("allowed_taker_dst") is None),
        "allowed_taker_dst": o.get("allowed_taker_dst"),
        "taker": o.get("taker"),
        "fulfilled_initiator": o.get("fulfilled_initiator"),
        "ext_call": o.get("external_call_state"),
        "give_usd": round(g_usd, 2),
        "take_usd": round(t_usd, 2),
        "gross_usd": round(gross_usd, 4),
        "gross_bps": round(gross_bps, 2),
        "dst_fulfill_gas_usd": round(dst_fulfill_gas_usd, 5),
        "gate_fee_usd": round(gate_fee_usd, 4),
        "unlock_exec_fee_usd": round(unlock_exec_fee_usd, 4),
        "cex_hedge_usd": round(cex_hedge_usd, 4),
        "rebalance_usd": round(rebalance_usd, 4),
        "fill_latency_s": (f_ts - c_ts) if (f_ts and c_ts and f_ts >= c_ts) else None,
        "unlock_send_s": (su_ts - f_ts) if (su_ts and f_ts and su_ts >= f_ts) else None,
        "unlock_claim_s": (cu_ts - f_ts) if (cu_ts and f_ts and cu_ts >= f_ts) else None,
        **batch_evals,
    }


def compute_hhi(counter_dict):
    total = sum(counter_dict.values())
    if total == 0:
        return None
    return round(sum((v / total) ** 2 for v in counter_dict.values()), 4)


def analyze_dln():
    meta = json.load(open(os.path.join(RAW_DIR, "dln_shadow_meta.json")))
    polls = [json.loads(l) for l in open(os.path.join(RAW_DIR, "dln_shadow_polls.jsonl"))]
    live_orders = [json.loads(l) for l in open(os.path.join(RAW_DIR, "dln_shadow_orders_live.jsonl"))]
    baseline_doc = json.load(open(os.path.join(RAW_DIR, "dln_baseline_100_priced.json")))
    baseline_orders = baseline_doc["orders"]
    onchain_fees = json.load(open(os.path.join(RAW_DIR, "dln_onchain_fees_verified.json")))

    # Cross-check HL vs Binance contemporaneous price divergence across polls
    hl_bn_diffs = collections.defaultdict(list)
    for p in polls:
        hm = p.get("hl_mids") or {}
        bn = p.get("binance") or {}
        for k, bsym in [("ETH", "ETHUSDT"), ("BTC", "BTCUSDT"), ("BNB", "BNBUSDT"), ("AVAX", "AVAXUSDT"), ("POL", "POLUSDT")]:
            if hm.get(k) and bn.get(bsym) and bn[bsym].get("mid"):
                diff_bps = abs(hm[k] - bn[bsym]["mid"]) / bn[bsym]["mid"] * 1e4
                hl_bn_diffs[k].append(diff_bps)

    # Build sorted list of valid synchronized price polls for nearest-poll fallback (<= 30s)
    valid_price_polls = [
        p for p in polls if (p.get("hl_mids") and p["hl_mids"].get("ETH")) or (p.get("binance") and p["binance"].get("ETHUSDT"))
    ]

    def nearest_poll_prices(target_epoch):
        best_p, best_dt = None, 9999.0
        for p in valid_price_polls:
            dt = abs(p["epoch_s"] - target_epoch)
            if dt < best_dt:
                best_dt = dt
                best_p = p
        return best_p, round(best_dt, 2) if best_p else None

    # Evaluate LIVE-WINDOW orders using exact contemporaneous HL mids (and cross-check with Binance)
    live_evals = []
    for o in live_orders:
        if o.get("external_call_state") != "NoExtCall":
            continue
        hm = o.get("contemporaneous_hl_mids") or {}
        bn = o.get("contemporaneous_binance") or {}
        price_src = "same_poll"
        price_offset_s = 0.0
        if not hm.get("ETH") and not (bn.get("ETHUSDT") or {}).get("mid"):
            np, dt = nearest_poll_prices(o.get("first_seen_epoch") or o.get("creation_ts") or 0)
            if np and dt is not None and dt <= 90.0:
                hm = np.get("hl_mids") or {}
                bn = np.get("binance") or {}
                price_src = f"nearest_poll_{dt}s"
                price_offset_s = dt
        # Prefer HL mid (covers HYPE too), fallback to Binance mid
        prices = {}
        for k, bsym in [("ETH", "ETHUSDT"), ("BTC", "BTCUSDT"), ("BNB", "BNBUSDT"), ("AVAX", "AVAXUSDT"), ("POL", "POLUSDT")]:
            prices[k] = hm.get(k) or (bn.get(bsym) or {}).get("mid")
        prices["HYPE"] = hm.get("HYPE")
        ev = evaluate_dln_order_economics(o, prices, onchain_fees)
        if ev:
            ev["discovery_lag_s"] = o.get("discovery_lag_s")
            ev["price_sync_source"] = price_src
            ev["price_sync_offset_s"] = price_offset_s
            ev["spot_prices_used"] = {k: prices.get(k) for k in ("ETH", "BTC", "BNB", "AVAX", "HYPE", "POL") if prices.get(k)}
            # Also compute Binance-only gross_bps cross-check if not HYPE
            bn_prices = {k: (bn.get(bsym) or {}).get("mid") for k, bsym in [("ETH", "ETHUSDT"), ("BTC", "BTCUSDT"), ("BNB", "BNBUSDT"), ("AVAX", "AVAXUSDT"), ("POL", "POLUSDT")]}
            bn_prices["HYPE"] = hm.get("HYPE")
            ev_bn = evaluate_dln_order_economics(o, bn_prices, onchain_fees)
            ev["binance_crosscheck_gross_bps"] = ev_bn["gross_bps"] if ev_bn else None
            live_evals.append(ev)

    # Evaluate 12.81h N=100 baseline orders using exact creation-minute 1m candles (HL + Binance)
    base_evals = []
    for o in baseline_orders:
        if o.get("external_call_state") != "NoExtCall":
            continue
        hm = o.get("creation_min_hl_1m") or {}
        bn = o.get("creation_min_binance_1m") or {}
        prices = {}
        for k in ("ETH", "BTC", "BNB", "AVAX", "POL"):
            prices[k] = (bn.get(k) or {}).get("mid") or (hm.get(k) or {}).get("mid")
        prices["HYPE"] = (hm.get("HYPE") or {}).get("mid")
        ev = evaluate_dln_order_economics(o, prices, onchain_fees)
        if ev:
            # Also compute candle range uncertainty (high-low half-width in bps) for cross-asset orders
            unc_bps = 0.0
            for k in (ev["give_kind"], ev["take_kind"]):
                if k != "stable":
                    c = bn.get(k) or hm.get(k)
                    if c and c["mid"] > 0:
                        unc_bps = max(unc_bps, (c["h"] - c["l"]) / c["mid"] * 1e4 / 2.0)
            ev["candle_1m_half_range_bps"] = round(unc_bps, 2)
            base_evals.append(ev)

    # Combine unique orders (baseline + live) for overall multi-hour arrival & HHI stats
    by_oid = {o["order_id"]: o for o in baseline_orders}
    for o in live_orders:
        by_oid[o["order_id"]] = o
    all_orders = list(by_oid.values())
    all_ts = [o["creation_ts"] for o in all_orders if o.get("creation_ts")]
    total_hours = (max(all_ts) - min(all_ts)) / 3600.0 if len(all_ts) >= 2 else 1.0

    # Fulfiller & exclusivity stats across ALL unique 6-chain orders with detail_fetched=True
    detailed_all = [o for o in all_orders if o.get("detail_fetched")]
    atd_counts = collections.Counter(o.get("allowed_taker_dst") for o in detailed_all)
    taker_counts = collections.Counter(o.get("taker") for o in detailed_all if o.get("taker"))
    init_counts = collections.Counter(o.get("fulfilled_initiator") for o in detailed_all if o.get("fulfilled_initiator"))
    fill_lats = [
        o["fulfilled_block_ts"] - (o.get("created_block_ts") or o.get("creation_ts"))
        for o in detailed_all
        if o.get("fulfilled_block_ts") and (o.get("created_block_ts") or o.get("creation_ts"))
        and o["fulfilled_block_ts"] >= (o.get("created_block_ts") or o.get("creation_ts"))
    ]
    claim_lats = [
        o["claimed_unlock_ts"] - o["fulfilled_block_ts"]
        for o in detailed_all
        if o.get("claimed_unlock_ts") and o.get("fulfilled_block_ts")
        and o["claimed_unlock_ts"] >= o["fulfilled_block_ts"]
    ]

    def summarize_eval_group(evals):
        if not evals:
            return {"n": 0}
        b1_prof = [e for e in evals if e["batch_1"]["passes_floor_12bps_1p5usd"]]
        b10_prof = [e for e in evals if e["batch_10"]["passes_floor_12bps_1p5usd"]]
        return {
            "n": len(evals),
            "total_usd": round(sum(e["give_usd"] for e in evals), 2),
            "gross_bps": stats_summary([e["gross_bps"] for e in evals]),
            "batch1_net_bps": stats_summary([e["batch_1"]["net_bps"] for e in evals]),
            "batch1_net_usd_sum_all": round(sum(e["batch_1"]["net_usd"] for e in evals), 2),
            "batch1_profitable_count": len(b1_prof),
            "batch1_profitable_net_usd_sum": round(sum(e["batch_1"]["net_usd"] for e in b1_prof), 2),
            "batch1_profitable_vol_usd": round(sum(e["give_usd"] for e in b1_prof), 2),
            "batch10_net_bps": stats_summary([e["batch_10"]["net_bps"] for e in evals]),
            "batch10_net_usd_sum_all": round(sum(e["batch_10"]["net_usd"] for e in evals), 2),
            "batch10_profitable_count": len(b10_prof),
            "batch10_profitable_net_usd_sum": round(sum(e["batch_10"]["net_usd"] for e in b10_prof), 2),
            "batch10_profitable_vol_usd": round(sum(e["give_usd"] for e in b10_prof), 2),
        }

    # Combine unique evaluated orders across baseline + live
    ev_by_oid = {e["order_id"]: e for e in base_evals}
    for e in live_evals:
        ev_by_oid[e["order_id"]] = e
    all_evals = list(ev_by_oid.values())

    return {
        "live_window_utc": [meta["live_window_start_utc"], meta["end_utc"]],
        "live_duration_s": meta["actual_live_duration_s"],
        "polls_captured": len(polls),
        "live_6chain_orders_count": len(live_orders),
        "live_6chain_canonical_evals": live_evals,
        "hl_vs_binance_divergence_bps": {k: stats_summary(v) for k, v in hl_bn_diffs.items()},
        "onchain_fees_verified": onchain_fees["chains"],
        "combined_window_hours": round(total_hours, 3),
        "combined_unique_6chain_orders": len(all_orders),
        "combined_detailed_orders": len(detailed_all),
        "arrival_rate_all_6chain_per_hr": round(len(all_orders) / total_hours, 2),
        "exclusivity_audit": {
            "permissionless_count": atd_counts.get(None, 0),
            "permissionless_pct": round(atd_counts.get(None, 0) / max(1, len(detailed_all)) * 100.0, 2),
            "exclusive_count": len(detailed_all) - atd_counts.get(None, 0),
            "exclusive_pct": round((len(detailed_all) - atd_counts.get(None, 0)) / max(1, len(detailed_all)) * 100.0, 2),
            "allowed_taker_dst_breakdown": atd_counts.most_common(10),
        },
        "fulfiller_competition": {
            "unique_takers": len(taker_counts),
            "taker_hhi": compute_hhi(taker_counts),
            "taker_breakdown": taker_counts.most_common(10),
            "unique_initiators": len(init_counts),
            "initiator_hhi": compute_hhi(init_counts),
            "initiator_breakdown": init_counts.most_common(10),
        },
        "fill_latency_s": stats_summary(fill_lats),
        "unlock_claim_latency_s": stats_summary(claim_lats),
        "economics_combined_canonical": {
            "all_canonical": summarize_eval_group(all_evals),
            "strict_permissionless_only": summarize_eval_group([e for e in all_evals if e["is_permissionless"]]),
            "cross_asset_all": summarize_eval_group([e for e in all_evals if e["is_cross_asset"]]),
            "same_asset_stable_all": summarize_eval_group([e for e in all_evals if not e["is_cross_asset"]]),
            "cross_asset_ge250": summarize_eval_group([e for e in all_evals if e["is_cross_asset"] and e["give_usd"] >= 250.0]),
            "same_asset_ge250": summarize_eval_group([e for e in all_evals if not e["is_cross_asset"] and e["give_usd"] >= 250.0]),
        },
        "top_15_orders_by_batch10_net_usd": sorted(all_evals, key=lambda e: e["batch_10"]["net_usd"], reverse=True)[:15],
        "all_cross_asset_orders": sorted([e for e in all_evals if e["is_cross_asset"]], key=lambda e: e["give_usd"], reverse=True),
    }


def main():
    hip3 = analyze_hip3()
    dln = analyze_dln()
    summary = {
        "generated_utc": datetime.now(timezone.utc).isoformat(),
        "hip3": hip3,
        "dln": dln,
    }
    with open(SUMMARY_PATH, "w") as f:
        json.dump(summary, f, indent=2)
    print(f"=== SAVED {SUMMARY_PATH} ===")
    print(f"\n[HIP-3] Snaps={hip3['snaps_captured']} dur={hip3['actual_duration_s']}s qualifying_pairs={hip3['valid_qualifying_pairs_count']}")
    print("  Delay Decay (TT > 3.6 bps):", json.dumps(hip3["delay_decay"]["tt_conditioned_gt_3.6bps_scenB"]))
    print("  Delay Decay (MT > 3.0 bps):", json.dumps(hip3["delay_decay"]["mt_conditioned_gt_3.0bps_scenB"]))
    print("  Top 15 HIP-3 pairs (sorted by |24h funding APR|):")
    for r in hip3["pairs"][:15]:
        print(
            f"    {r['pair']:24s} N={r['valid_snaps']:3d} TT(p50/p95/max)={r['tt_gross_bps']['p50']:5.2f}/{r['tt_gross_bps']['p95']:5.2f}/{r['tt_gross_bps']['max']:5.2f} "
            f"MT(p50/p95)={r['mt_gross_bps']['p50']:5.2f}/{r['mt_gross_bps']['p95']:5.2f} "
            f"Fund24h={r['funding_24h']['diff_ann_pct_longA_shortB']:+6.1f}%({r['funding_24h']['sign_persist_pct']:4.0f}%) "
            f"ScenA(TT/MT)={r['scenario_a_base_45_15']['tt_basis_only_prof_pct']:4.1f}%/{r['scenario_a_base_45_15']['mt_basis_only_prof_pct_15bps']:4.1f}% "
            f"ScenB(TT/MT)={r['scenario_b_growth_09_03']['tt_basis_only_prof_pct']:4.1f}%/{r['scenario_b_growth_09_03']['mt_basis_only_prof_pct_3bps']:4.1f}% "
            f"TOBmin=${r['tob_min_leg_p50_usd']:7.0f}"
        )

    print(f"\n[DLN] Live={dln['live_6chain_orders_count']} orders in {dln['live_duration_s']}s | Combined={dln['combined_unique_6chain_orders']} orders over {dln['combined_window_hours']}h ({dln['arrival_rate_all_6chain_per_hr']} ord/hr)")
    print("  Exclusivity:", json.dumps(dln["exclusivity_audit"]))
    print("  Fulfillers:", json.dumps(dln["fulfiller_competition"]))
    print("  Fill latency (s):", json.dumps(dln["fill_latency_s"]))
    print("  Unlock claim latency (s):", json.dumps(dln["unlock_claim_latency_s"]))
    print("  Economics (Canonical):", json.dumps(dln["economics_combined_canonical"], indent=2))
    print("  Live Window Evaluated Orders:", json.dumps(dln["live_6chain_canonical_evals"], indent=2))


if __name__ == "__main__":
    main()
