#!/usr/bin/env python3
"""Compact extractor for Stage 4 replay, signal-mine, and shadow calibration JSONs on Tokyo EC2."""

import glob
import json
import os
import sys
from pathlib import Path

OUT_DIR = Path(sys.argv[1]) if len(sys.argv) > 1 else Path("/tmp/stage4_out")


def rnum(v, n=4):
    if v is None:
        return None
    try:
        return round(float(v), n)
    except Exception:
        return None


def summarize_replay(path: Path) -> dict:
    d = json.loads(path.read_text())

    def extract_run(r: dict) -> dict:
        s = r["scorecard"]
        sim = r["stats"]["sim"]
        fills = r.get("fills", [])
        nm = sum(1 for x in fills if x.get("is_maker"))
        nt = sum(1 for x in fills if not x.get("is_maker"))
        not_m = sum(abs(x["price"] * x["qty"]) / 1e16 for x in fills if x.get("is_maker"))
        not_t = sum(abs(x["price"] * x["qty"]) / 1e16 for x in fills if not x.get("is_maker"))
        # Lighter Premium fees: 0.40 bps maker, 2.80 bps taker
        prem_fee_usd = not_m * 0.40e-4 + not_t * 2.80e-4
        gross_usd = s["gross_pnl_e8"] / 1e8
        net_usd = s["net_pnl_e8"] / 1e8
        fees_usd = s["total_fees_e8"] / 1e8
        turnover_usd = s["turnover_e8"] / 1e8
        prem_net_usd = gross_usd - prem_fee_usd
        prem_fee_bps_per_trade = (prem_fee_usd / (turnover_usd / 2.0) * 1e4) if turnover_usd > 0 else 0.0
        mean_bps_raw = s.get("mean_trade_return_bps") or 0.0
        prem_mean_bps = mean_bps_raw - prem_fee_bps_per_trade if s["trade_count"] > 0 else 0.0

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
            ho_to = wf_summary["holdout"]["turnover_usd"] or 0.0
            if ho_to > 0 and (not_m + not_t) > 0:
                m_share = not_m / (not_m + not_t)
                t_share = not_t / (not_m + not_t)
                eff_oneway_bps = m_share * 0.40 + t_share * 2.80
                ho_prem_fee = ho_to * eff_oneway_bps * 1e-4
                wf_summary["holdout"]["posthoc_prem_fee_usd"] = rnum(ho_prem_fee, 4)
                wf_summary["holdout"]["posthoc_prem_net_usd"] = rnum(
                    (wf_summary["holdout"]["gross_usd"] or 0.0) - ho_prem_fee, 4
                )
                if wf_summary["holdout"]["mean_bps"] is not None:
                    wf_summary["holdout"]["posthoc_prem_mean_bps"] = rnum(
                        wf_summary["holdout"]["mean_bps"] - 2.0 * eff_oneway_bps, 4
                    )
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
            "posthoc_prem_mean_bps": rnum(prem_mean_bps, 4),
            "mean_trade_bps": rnum(s.get("mean_trade_return_bps"), 4),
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

    return {
        "file": path.name,
        "strategy_name": d.get("strategy_name"),
        "verdict": d.get("verdict"),
        "stress_gate_verdict": d.get("stress_gate", {}).get("verdict"),
        "stress_gate_stressed_net_usd": rnum(
            (d.get("stress_gate", {}).get("stressed", {}).get("net_pnl_e8") or 0) / 1e8, 4
        ),
        "stress_gate_stressed_bps": rnum(
            d.get("stress_gate", {}).get("stressed", {}).get("mean_trade_return_bps"), 4
        ),
        "baseline": extract_run(d["baseline"]),
        "fee_2x": extract_run(d["fee_2x"]),
        "latency_50ms": extract_run(d["latency_50ms"]),
        "combined": extract_run(d["combined"]),
    }


def main() -> None:
    replays = []
    for p in sorted(OUT_DIR.glob("replay_*.json")):
        replays.append(summarize_replay(p))

    if "--json" in sys.argv:
        print(json.dumps(replays, indent=2))
        return

    print(f"Found {len(replays)} replay stress files:")
    for r in replays:
        b = r["baseline"]
        l = r["latency_50ms"]
        wf = b["walk_forward"] or {}
        ho = wf.get("holdout", {})
        v = r["verdict"]
        vs = "PASS" if v == "Pass" else f"REJECT({len(v.get('Reject', []))})"
        print(
            f"{r['file']:48s} | {vs:10s} | fills={b['total_fills']:4d}(m={b['maker_fills']}/t={b['taker_fills']}) "
            f"| gross={b['gross_pnl_usd']:+8.3f} prem_net={b['posthoc_prem_net_usd']:+8.3f} "
            f"| bps={b['mean_trade_bps']:+6.2f} prem_bps={b['posthoc_prem_mean_bps']:+6.2f} t={b['t_stat']:+5.2f} "
            f"| ho_bps={ho.get('mean_bps', 0):+6.2f} ho_t={ho.get('t_stat', 0):+5.2f} ho_sh={ho.get('sharpe', 0):+7.1f} "
            f"| lat50={l['final_total_pnl_usd']:+7.3f}"
        )
        if v != "Pass":
            for reason in v.get("Reject", [])[:3]:
                print(f"    REJECT: {reason}")


if __name__ == "__main__":
    main()
