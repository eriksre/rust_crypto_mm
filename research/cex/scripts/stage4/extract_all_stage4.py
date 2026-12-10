#!/usr/bin/env python3
"""Extract compact Stage 4 artifacts (<500KB each) from /tmp/stage4_out on Tokyo EC2."""

import gzip
import base64
import json
import sys
from pathlib import Path

OUT_DIR = Path(sys.argv[1]) if len(sys.argv) > 1 else Path("/tmp/stage4_out")
SHADOW_DIR = Path(sys.argv[2]) if len(sys.argv) > 2 else Path("/tmp/stage4_shadow_cal")


def rnum(v, n=4):
    if v is None:
        return None
    try:
        return round(float(v), n)
    except Exception:
        return None


def extract_replay_run(r: dict) -> dict:
    s = r["scorecard"]
    sim = r["stats"]["sim"]
    fills = r.get("fills", [])
    nm = sum(1 for x in fills if x.get("is_maker"))
    nt = sum(1 for x in fills if not x.get("is_maker"))
    not_m = sum(abs(x["price"] * x["qty"]) / 1e16 for x in fills if x.get("is_maker"))
    not_t = sum(abs(x["price"] * x["qty"]) / 1e16 for x in fills if not x.get("is_maker"))
    prem_fee_usd = not_m * 0.40e-4 + not_t * 2.80e-4
    gross_usd = s["gross_pnl_e8"] / 1e8
    net_usd = s["net_pnl_e8"] / 1e8
    fees_usd = s["total_fees_e8"] / 1e8
    turnover_usd = s["turnover_e8"] / 1e8
    prem_net_usd = gross_usd - prem_fee_usd
    # Weighted round-trip fee bps on turnover (turnover = entry + exit notional, so 2x one-side trade notional)
    # Exact fee bps per round-trip dollar = prem_fee_usd / (turnover_usd / 2) * 1e4
    prem_fee_rt_bps = (prem_fee_usd / (turnover_usd / 2.0) * 1e4) if turnover_usd > 0 else 0.0
    # Effective dollar-weighted return bps = gross_usd / (turnover_usd / 2) * 1e4
    vw_gross_bps = (gross_usd / (turnover_usd / 2.0) * 1e4) if turnover_usd > 0 else 0.0
    vw_prem_net_bps = (prem_net_usd / (turnover_usd / 2.0) * 1e4) if turnover_usd > 0 else 0.0
    mean_bps_raw = s.get("mean_trade_return_bps") or 0.0
    prem_mean_bps = mean_bps_raw - prem_fee_rt_bps if s["trade_count"] > 0 else 0.0

    mk_overall = {}
    for m in r.get("markout", {}).get("overall", []):
        mk_overall[str(m["horizon_ms"])] = {
            "n": m["sample_count"],
            "gross_edge_bps": rnum(m.get("mean_gross_edge_bps"), 4),
            "adv_sel_bps": rnum(m.get("mean_adverse_selection_bps"), 4),
            "raw_mk_bps": rnum(m.get("mean_raw_markout_bps"), 4),
            "net_mk_bps": rnum(m.get("mean_net_markout_bps"), 4),
            "w_net_mk_bps": rnum(m.get("weighted_net_markout_bps"), 4),
            "t_stat": rnum(m.get("t_stat"), 3),
            "win_rate": rnum(m.get("win_rate"), 4),
        }

    wf_raw = r.get("walk_forward", {})
    wf_summary = None
    if isinstance(wf_raw, dict) and "evaluated" in wf_raw:
        ev = wf_raw["evaluated"]
        wf_summary = {
            "verdict": ev.get("verdict"),
            "purge_gap_s": ev.get("purge_gap_ns", 0) / 1e9,
            "purged_trades": ev.get("purged_trade_count", 0),
        }
        for sp in ("train", "val", "holdout"):
            sp_d = ev.get(sp, {})
            sc_d = sp_d.get("scorecard", {})
            wf_summary[sp] = {
                "trades": sc_d.get("trade_count", 0),
                "fills": sc_d.get("fill_count", 0),
                "net_usd": rnum((sc_d.get("net_pnl_e8") or 0) / 1e8, 4),
                "gross_usd": rnum((sc_d.get("gross_pnl_e8") or 0) / 1e8, 4),
                "turnover_usd": rnum((sc_d.get("turnover_e8") or 0) / 1e8, 2),
                "mean_bps": rnum(sc_d.get("mean_trade_return_bps"), 4),
                "t_stat": rnum(sc_d.get("return_t_stat"), 3),
                "sharpe": rnum(sc_d.get("annualized_sharpe"), 2),
                "pf": rnum(sc_d.get("profit_factor"), 3),
                "win_rate": rnum(sc_d.get("win_rate"), 4),
                "max_dd_pct": rnum(sc_d.get("max_drawdown_pct"), 4),
                "span_s": rnum(sc_d.get("span_seconds"), 1),
            }
        # Exact holdout maker/taker fee from fills timestamped in holdout window!
        ho_start = ev.get("holdout", {}).get("start_ns")
        ho_end = ev.get("holdout", {}).get("end_ns")
        if ho_start and ho_end:
            ho_m = sum(abs(x["price"] * x["qty"]) / 1e16 for x in fills if x.get("is_maker") and ho_start <= x["fill_wall_ns"] <= ho_end)
            ho_t = sum(abs(x["price"] * x["qty"]) / 1e16 for x in fills if not x.get("is_maker") and ho_start <= x["fill_wall_ns"] <= ho_end)
            ho_prem_fee = ho_m * 0.40e-4 + ho_t * 2.80e-4
        else:
            ho_to = wf_summary["holdout"]["turnover_usd"] or 0.0
            m_share = not_m / (not_m + not_t) if (not_m + not_t) > 0 else 0.0
            t_share = not_t / (not_m + not_t) if (not_m + not_t) > 0 else 0.0
            ho_prem_fee = ho_to * (m_share * 0.40 + t_share * 2.80) * 1e-4
        ho_to = wf_summary["holdout"]["turnover_usd"] or 0.0
        ho_fee_rt_bps = (ho_prem_fee / (ho_to / 2.0) * 1e4) if ho_to > 0 else 0.0
        wf_summary["holdout"]["posthoc_prem_fee_usd"] = rnum(ho_prem_fee, 4)
        wf_summary["holdout"]["posthoc_prem_net_usd"] = rnum((wf_summary["holdout"]["gross_usd"] or 0.0) - ho_prem_fee, 4)
        wf_summary["holdout"]["posthoc_prem_vw_bps"] = rnum(
            (((wf_summary["holdout"]["gross_usd"] or 0.0) - ho_prem_fee) / (ho_to / 2.0) * 1e4) if ho_to > 0 else 0.0, 4
        )
        if wf_summary["holdout"]["mean_bps"] is not None:
            wf_summary["holdout"]["posthoc_prem_mean_bps"] = rnum(wf_summary["holdout"]["mean_bps"] - ho_fee_rt_bps, 4)
    elif isinstance(wf_raw, dict) and "skipped" in wf_raw:
        wf_summary = {"skipped": wf_raw["skipped"]}

    return {
        "events_processed": r["stats"]["events_processed"],
        "orders_submitted": sim["orders_submitted"],
        "orders_accepted": sim["orders_accepted"],
        "orders_canceled": sim["orders_canceled"],
        "orders_rejected_risk": sim["orders_rejected_risk"],
        "orders_rejected_post_only": sim["orders_rejected_post_only"],
        "orders_rejected_instrument": sim["orders_rejected_instrument"],
        "orders_rejected_reduce_only": sim["orders_rejected_reduce_only"],
        "total_fills": sim["total_fills"],
        "maker_fills": nm,
        "taker_fills": nt,
        "maker_notional_usd": rnum(not_m, 2),
        "taker_notional_usd": rnum(not_t, 2),
        "trades": s["trade_count"],
        "win_rate": rnum(s.get("win_rate"), 4),
        "gross_pnl_usd": rnum(gross_usd, 4),
        "engine_fees_usd": rnum(fees_usd, 4),
        "engine_net_pnl_usd": rnum(net_usd, 4),
        "final_total_pnl_usd": rnum(r["final_total_pnl_e8"] / 1e8, 4),
        "posthoc_prem_fee_usd": rnum(prem_fee_usd, 4),
        "posthoc_prem_net_usd": rnum(prem_net_usd, 4),
        "vw_gross_bps": rnum(vw_gross_bps, 4),
        "vw_prem_net_bps": rnum(vw_prem_net_bps, 4),
        "mean_trade_bps": rnum(s.get("mean_trade_return_bps"), 4),
        "posthoc_prem_mean_bps": rnum(prem_mean_bps, 4),
        "t_stat": rnum(s.get("return_t_stat"), 3),
        "sharpe": rnum(s.get("annualized_sharpe"), 2),
        "pf": rnum(s.get("profit_factor"), 3),
        "max_dd_pct": rnum(s.get("max_drawdown_pct"), 4),
        "turnover_usd": rnum(turnover_usd, 2),
        "avg_hold_ms": rnum(s.get("avg_hold_time_ms"), 1),
        "span_s": rnum(s.get("span_seconds"), 1),
        "risk_halted": r["risk_halted"],
        "risk_halt_reason": r["risk_halt_reason"],
        "markout": mk_overall,
        "walk_forward": wf_summary,
    }


def extract_replays() -> list:
    out = []
    for p in sorted(OUT_DIR.glob("replay_*.json")):
        d = json.loads(p.read_text())
        if "baseline" in d:
            out.append({
                "file": p.name,
                "mode": "stress",
                "strategy_name": d.get("strategy_name"),
                "verdict": d.get("verdict"),
                "stress_gate_verdict": d.get("stress_gate", {}).get("verdict"),
                "stress_gate_stressed_net_usd": rnum((d.get("stress_gate", {}).get("stressed", {}).get("net_pnl_e8") or 0) / 1e8, 4),
                "stress_gate_stressed_bps": rnum(d.get("stress_gate", {}).get("stressed", {}).get("mean_trade_return_bps"), 4),
                "baseline": extract_replay_run(d["baseline"]),
                "fee_2x": extract_replay_run(d["fee_2x"]),
                "latency_50ms": extract_replay_run(d["latency_50ms"]),
                "combined": extract_replay_run(d["combined"]),
            })
        else:
            out.append({
                "file": p.name,
                "mode": "single",
                "strategy_name": d.get("strategy_name"),
                "baseline": extract_replay_run(d),
            })
    return out


def extract_signal_mines() -> dict:
    out = {}
    for p in sorted(OUT_DIR.glob("sigmine_*.json")):
        d = json.loads(p.read_text())
        sym = d["symbol_name"]
        horizons_out = []
        for h in d.get("horizons", []):
            lb = h.get("leaderboard", [])
            top_lb = lb[:8] if isinstance(lb, list) else []
            ridge = h.get("ridge")
            if isinstance(ridge, dict):
                ridge_compact = {k: v for k, v in ridge.items() if k != "weights"}
                if "weights" in ridge and isinstance(ridge["weights"], list):
                    ridge_compact["top_weights"] = sorted(
                        ridge["weights"],
                        key=lambda w: abs(w.get("weight", 0.0) if isinstance(w, dict) else 0.0),
                        reverse=True,
                    )[:10]
            else:
                ridge_compact = ridge

            horizons_out.append({
                "horizon_ms": h.get("horizon_ms"),
                "nw_lags": h.get("nw_lags"),
                "valid_samples": h.get("valid_samples"),
                "dropped_stale_samples": h.get("dropped_stale_samples"),
                "dropped_tail_samples": h.get("dropped_tail_samples"),
                "dropped_embargo_samples": h.get("dropped_embargo_samples"),
                "target_test_std_bps": rnum(h.get("target_test_std_bps"), 4),
                "best_single_signal": h.get("best_single_signal"),
                "top_leaderboard": top_lb,
                "ridge": ridge_compact,
                "greedy": h.get("greedy"),
                "primary_ensemble_kind": h.get("primary_ensemble_kind"),
                "stacking_lift_ic": rnum(h.get("stacking_lift_ic"), 5),
                "stacking_oos_tstat": rnum(h.get("stacking_oos_tstat"), 3),
                "feature_weights": h.get("feature_weights"),
            })

        out[sym] = {
            "target_venue": d["target_venue"],
            "symbol_name": sym,
            "maker_fee_bps": d["maker_fee_bps"],
            "taker_fee_bps": d["taker_fee_bps"],
            "sample_ms": d["sample_ms"],
            "horizons_ms": d["horizons_ms"],
            "excluded_horizons": d["excluded_horizons"],
            "embargo_ms": d["embargo_ms"],
            "observed_leaders_count": len(d.get("observed_leaders", [])),
            "diagnostics": d["diagnostics"],
            "splits": d["splits"],
            "verdict": d["verdict"],
            "horizons": horizons_out,
        }
    return out


def extract_shadow() -> dict:
    res = {}
    sess_p = SHADOW_DIR / "shadow_session.json"
    if sess_p.exists():
        res["shadow_session"] = json.loads(sess_p.read_text())
    fills_p = SHADOW_DIR / "shadow_fills.jsonl"
    if fills_p.exists():
        res["shadow_fills"] = [json.loads(line) for line in fills_p.read_text().splitlines() if line.strip()]
    cal = {}
    for tag in ("pess_15ms", "pess_0ms", "touch_0ms"):
        p = OUT_DIR / f"shadow_cal_{tag}.json"
        if p.exists():
            d = json.loads(p.read_text())
            cal[tag] = {
                "calibration": d.get("calibration"),
                "replay_summary": extract_replay_run(d["replay"]) if "replay" in d else None,
            }
    res["calibrations"] = cal
    return res


def main() -> None:
    part = sys.argv[3] if len(sys.argv) > 3 else "all"
    if part == "replays":
        obj = extract_replays()
    elif part == "signal_mines":
        obj = extract_signal_mines()
    elif part == "shadow_calibration":
        obj = extract_shadow()
    else:
        obj = {
            "replays": extract_replays(),
            "signal_mines": extract_signal_mines(),
            "shadow_calibration": extract_shadow(),
        }
    raw = json.dumps(obj).encode("utf-8")
    comp = gzip.compress(raw, compresslevel=9)
    print(f"PART={part} RAW_BYTES={len(raw)} GZ_BYTES={len(comp)}", file=sys.stderr)
    print(base64.b64encode(comp).decode("ascii"))


if __name__ == "__main__":
    main()
