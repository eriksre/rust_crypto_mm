#!/usr/bin/env python3
"""Parse and summarize Tokyo `mm probe exec-model --reject-probes` output."""
import json
from pathlib import Path

PATH = Path("/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/cex/raw/squad2/tokyo_exec_model_reject.json")


def ms(ns):
    return f"{ns/1e6:.2f}ms" if ns is not None else "n/a"


def main():
    data = json.loads(PATH.read_text())
    venues = data.get("report", [])
    print(f"Vantage: {data.get('vantage')} | Venues: {len(venues)} | Started: {data.get('started_utc_ns')}")
    for v in venues:
        name = v.get("venue")
        rmw = v.get("rest_minus_ws_us")
        rmw_s = f"{rmw/1000:+.2f}ms" if rmw is not None else "n/a"
        print(f"\n==================== {name} (REST-WS={rmw_s}, throttled={v.get('throttled')}) ====================")
        rest = v.get("rest_time") or {}
        per_ip = rest.get("per_ip") or []
        best_rest = None
        for ipr in per_ip:
            w = (ipr.get("http_warm") or {}).get("p50_ns")
            if w is not None and (best_rest is None or w < best_rest[0]):
                best_rest = (w, ipr)
        if best_rest:
            w, ipr = best_rest
            clk = ipr.get("clock") or {}
            rls = (ipr.get("fingerprint") or {}).get("rate_limits") or []
            rl_list = [f"{r.get('name')}={r.get('value')}" for r in rls]
            print(
                f"  REST time: host={rest.get('host')} ips={len(per_ip)} best_ip={ipr.get('addr')} "
                f"tcp_p50={ms((ipr.get('tcp_connect') or {}).get('p50_ns'))} "
                f"warm_p50={ms(w)} warm_min={ms((ipr.get('http_warm') or {}).get('min_ns'))} "
                f"st={ipr.get('http_status')} "
                f"clk_off={ms(clk.get('offset_ns'))} res={ms(clk.get('effective_resolution_ns'))} "
                f"rls={rl_list}"
            )
        ws = v.get("ws_api")
        if ws:
            rtt = ws.get("app_rtt") or {}
            hs = ws.get("handshake_us")
            hs_s = f"{hs/1000:.2f}ms" if hs is not None else "n/a"
            print(
                f"  WS-API:    url={ws.get('url')} addr={ws.get('addr')} hs={hs_s} "
                f"rtt_min={ms(rtt.get('min_ns'))} rtt_p50={ms(rtt.get('p50_ns'))} rtt_p95={ms(rtt.get('p95_ns'))} "
                f"n={rtt.get('n')} fails={len(ws.get('failures') or [])}"
            )
        svb = v.get("single_vs_batch")
        if svb:
            print(f"  Single vs Batch: {json.dumps(svb)}")
        for s in v.get("surfaces") or []:
            obs = s.get("observed")
            if not obs:
                continue
            rtt = obs.get("rtt") or {}
            rls = obs.get("rate_limits") or []
            rl_str = ",".join(f"{r.get('name')}={r.get('value')}" for r in rls)
            body = (obs.get("body_snippet") or "").replace("\n", " ")[:75]
            print(
                f"  [{s.get('kind'):12s}] {s.get('method'):6s} {s.get('url'):60s} "
                f"st={obs.get('status')}({obs.get('verdict'):6s}) ip={str(obs.get('addr')):21s} "
                f"p50={ms(rtt.get('p50_ns')):7s} min={ms(rtt.get('min_ns')):7s} "
                f"rls=[{rl_str}] body={body!r}"
            )


if __name__ == "__main__":
    main()
