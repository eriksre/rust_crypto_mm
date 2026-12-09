#!/usr/bin/env python3
"""Summarize Tokyo long-tail DNS hunt + execution-surface asymmetry probes."""
import json
from pathlib import Path

P = Path("/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/cex/raw/squad2/tokyo_longtail_dns_exec.json")


def main():
    d = json.loads(P.read_text())
    print(f"Vantage: {d['vantage']} | Started: {d['started_utc']} | Elapsed: {d['elapsed_s']}s")
    dh = d["dns_hunt"]
    print(f"\n================ DNS HUNT: {dh['non_wildcard_hits']} non-wildcard hits / {dh['queries_total']} queries ================")
    print("Wildcards:", dh["wildcard_domains"])
    for h in dh["hosts"]:
        # Print interesting hits (skip broken/None unless interesting name)
        print(
            f"  {h['venue']:18s} {h['fqdn']:42s} ips={h['ip_count']:2d} {h['ip']:15s} "
            f"tcp={str(h['tcp_ms']):>6s} warm={str(h['warm_p50_ms']):>7s} st={str(h['status']):>4s} "
            f"edge={str(h['edge']):22s} srv={str(h['server'])[:18]:18s} err={h['error']}"
        )

    print("\n================ TARGETED EXEC-SURFACE ASYMMETRIES (REST) ================")
    for tag, r in d["exec_asymmetries"]["rest"].items():
        rls = ",".join(f"{k}={v}" for k, v in (r.get("rate_headers") or {}).items())
        print(
            f"  {tag:28s} {r.get('host',''):32s} st={str(r.get('status')):>4s} "
            f"tcp={str(r.get('tcp_ms')):>6s} 1st={str(r.get('first_ms')):>7s} "
            f"p50={str(r.get('warm_p50_ms')):>7s} min={str(r.get('warm_min_ms')):>7s} "
            f"edge={str(r.get('edge')):20s} rls=[{rls[:60]}] body={r.get('body_snip','')[:60]!r} err={r.get('error')}"
        )

    print("\n================ WS APP-LEVEL PING RTT ================")
    for tag, r in d["exec_asymmetries"]["ws_ping"].items():
        print(
            f"  {tag:20s} {r.get('host',''):32s} ws_st={str(r.get('ws_status')):>4s} "
            f"tcp={str(r.get('tcp_ms')):>6s} ws101={str(r.get('ws101_ms')):>7s} "
            f"ping_min={str(r.get('ping_min_ms')):>7s} ping_p50={str(r.get('ping_p50_ms')):>7s} "
            f"rtts={r.get('ping_rtts_ms')} reply={r.get('first_reply','')[:60]!r} err={r.get('error')}"
        )


if __name__ == "__main__":
    main()
