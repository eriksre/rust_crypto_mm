#!/usr/bin/env python3
"""Analyze existing Tokyo probe JSON artifacts on disk for Squad 2."""
import json
from pathlib import Path
from collections import defaultdict

REPO = Path("/Users/eriksreinfelds/Documents/github/rust_crypto_mm")
PROBES = REPO / "experiments" / "probes"
OUT_DIR = REPO / "research" / "cex" / "raw" / "squad2"
OUT_DIR.mkdir(parents=True, exist_ok=True)


def ns_to_ms(val):
    return round(val / 1e6, 3) if val is not None else None


def edge_str(fp):
    if not fp:
        return ""
    e = fp.get("edge") or {}
    prov = e.get("provider") or "unknown"
    pop = e.get("pop") or e.get("colo") or e.get("detail") or ""
    if prov == "unknown":
        srv = fp.get("server") or ""
        return f"srv:{srv}" if srv else ""
    return f"{prov}:{pop}" if pop else prov


def analyze_endpoints(path: Path, label: str):
    data = json.loads(path.read_text())
    report = data.get("report", data)
    endpoints = report.get("endpoints", [])
    rows = []
    for ep in endpoints:
        venue = ep.get("venue") or "custom"
        host = ep.get("host", "")
        url = ep.get("url", "")
        role = ep.get("role", "")
        note = ep.get("note", "")
        per_ip = ep.get("per_ip", [])
        if not per_ip:
            rows.append({
                "venue": venue, "host": host, "url": url, "role": role,
                "status": "DNS_FAIL", "dns_error": ep.get("dns_error"),
            })
            continue
        best = None
        ip_summaries = []
        for ipr in per_ip:
            addr = ipr.get("addr", "")
            aws = ipr.get("aws") or {}
            fp = ipr.get("fingerprint") or {}
            tcp = (ipr.get("tcp_connect") or {}).get("p50_ns")
            tcp_min = (ipr.get("tcp_connect") or {}).get("min_ns")
            tls = (ipr.get("tls_handshake") or {}).get("p50_ns")
            first = (ipr.get("http_first_request") or {}).get("p50_ns")
            warm = (ipr.get("http_warm") or {}).get("p50_ns")
            warm_min = (ipr.get("http_warm") or {}).get("min_ns")
            ws = (ipr.get("ws_upgrade") or {}).get("p50_ns")
            ws_min = (ipr.get("ws_upgrade") or {}).get("min_ns")
            be = ipr.get("behind_edge_ns")
            http_status = ipr.get("http_status")
            ws_status = ipr.get("ws_upgrade_status")
            fails = ipr.get("failures") or []
            clock = ipr.get("clock") or {}
            rls = fp.get("rate_limits") or []
            s = {
                "addr": addr,
                "aws_region": aws.get("region"),
                "aws_services": aws.get("services"),
                "edge": edge_str(fp),
                "server": fp.get("server"),
                "tcp_p50_ms": ns_to_ms(tcp),
                "tcp_min_ms": ns_to_ms(tcp_min),
                "tls_p50_ms": ns_to_ms(tls),
                "first_p50_ms": ns_to_ms(first),
                "warm_p50_ms": ns_to_ms(warm),
                "warm_min_ms": ns_to_ms(warm_min),
                "ws_p50_ms": ns_to_ms(ws),
                "ws_min_ms": ns_to_ms(ws_min),
                "behind_edge_ms": ns_to_ms(be),
                "http_status": http_status,
                "ws_status": ws_status,
                "clock_offset_ms": ns_to_ms(clock.get("offset_ns")),
                "clock_res_ms": ns_to_ms(clock.get("effective_resolution_ns")),
                "rate_limits": [f"{r.get('name')}={r.get('value')}" for r in rls],
                "fail_count": len(fails),
                "first_fail": fails[0] if fails else None,
            }
            ip_summaries.append(s)
            score_val = warm if warm is not None else (ws if ws is not None else (tcp if tcp is not None else 1e18))
            if best is None or score_val < best[0]:
                best = (score_val, s)
        warm_vals = [x["warm_p50_ms"] for x in ip_summaries if x["warm_p50_ms"] is not None]
        tcp_vals = [x["tcp_p50_ms"] for x in ip_summaries if x["tcp_p50_ms"] is not None]
        ws_vals = [x["ws_p50_ms"] for x in ip_summaries if x["ws_p50_ms"] is not None]
        regions = sorted({x["aws_region"] for x in ip_summaries if x["aws_region"]})
        edges = sorted({x["edge"] for x in ip_summaries if x["edge"]})
        entry = {
            "venue": venue,
            "host": host,
            "url": url,
            "role": role,
            "note": note,
            "ip_count": len(ip_summaries),
            "aws_regions": regions,
            "edges": edges,
            "best": best[1] if best else None,
            "tcp_min_ms": min(tcp_vals) if tcp_vals else None,
            "tcp_max_ms": max(tcp_vals) if tcp_vals else None,
            "warm_min_ms": min(warm_vals) if warm_vals else None,
            "warm_max_ms": max(warm_vals) if warm_vals else None,
            "ws_min_ms": min(ws_vals) if ws_vals else None,
            "ws_max_ms": max(ws_vals) if ws_vals else None,
        }
        rows.append(entry)

    out = {
        "source": str(path),
        "label": label,
        "started_utc_ns": data.get("started_utc_ns"),
        "finished_utc_ns": data.get("finished_utc_ns"),
        "endpoint_count": len(endpoints),
        "rows": rows,
    }
    out_file = OUT_DIR / f"existing_{label}_summary.json"
    out_file.write_text(json.dumps(out, indent=2))
    print(f"\n================ {label}: {len(endpoints)} endpoints -> {out_file.name} ================")

    # 1. Fastest endpoints (warm < 15ms or ws < 15ms or direct aws)
    fast = []
    for r in rows:
        b = r.get("best")
        if not b:
            continue
        t = b["warm_p50_ms"] if b["warm_p50_ms"] is not None else (b["ws_p50_ms"] if b["ws_p50_ms"] is not None else b["tcp_p50_ms"])
        if t is not None:
            fast.append((t, r))
    fast.sort(key=lambda x: x[0])
    print("Top 40 fastest endpoints (by best warm / ws / tcp p50 ms):")
    for t, r in fast[:40]:
        b = r["best"]
        print(
            f"  {r['venue']:16s} {r['role']:12s} {r['host']:36s} ips={r['ip_count']:2d} "
            f"tcp={str(b['tcp_p50_ms']):6s} warm={str(b['warm_p50_ms']):6s} ws={str(b['ws_p50_ms']):6s} "
            f"beh={str(b['behind_edge_ms']):7s} st={str(b['http_status']):4s}/{str(b['ws_status']):4s} "
            f"aws={','.join(r['aws_regions']):15s} edge={','.join(r['edges'])[:24]}"
        )

    # 2. DNS failures / dead hosts
    dead = [r for r in rows if r.get("status") == "DNS_FAIL"]
    if dead:
        print(f"\nDNS_FAIL ({len(dead)}):")
        for r in dead:
            print(f"  {r['venue']:16s} {r['role']:12s} {r['host']:36s} err={r.get('dns_error')}")

    # 3. Intra-host IP spread (same host has IPs with >=0.5ms TCP diff or >=4ms warm diff)
    print("\nLarge intra-host IP latency spreads (TCP spread >= 0.5ms or Warm spread >= 4ms):")
    spreads = []
    for r in rows:
        if not r.get("best") or r["ip_count"] < 2:
            continue
        tcp_diff = (r["tcp_max_ms"] - r["tcp_min_ms"]) if (r["tcp_max_ms"] is not None and r["tcp_min_ms"] is not None) else 0
        warm_diff = (r["warm_max_ms"] - r["warm_min_ms"]) if (r["warm_max_ms"] is not None and r["warm_min_ms"] is not None) else 0
        ws_diff = (r["ws_max_ms"] - r["ws_min_ms"]) if (r["ws_max_ms"] is not None and r["ws_min_ms"] is not None) else 0
        if tcp_diff >= 0.5 or warm_diff >= 4.0 or ws_diff >= 4.0:
            spreads.append((max(warm_diff, ws_diff, tcp_diff), tcp_diff, warm_diff, ws_diff, r))
    spreads.sort(key=lambda x: -x[0])
    for _, td, wd, wsd, r in spreads[:25]:
        print(
            f"  {r['venue']:16s} {r['host']:36s} ips={r['ip_count']:2d} "
            f"tcp=[{r['tcp_min_ms']}..{r['tcp_max_ms']}] (d={td:.2f}) "
            f"warm=[{r['warm_min_ms']}..{r['warm_max_ms']}] (d={wd:.2f}) "
            f"ws=[{r['ws_min_ms']}..{r['ws_max_ms']}] (d={wsd:.2f})"
        )

    # 4. Distant origins (behind_edge >= 30ms or ws >= 40ms or non-ap-northeast-1 AWS region)
    print("\nNon-Tokyo / distant origins (behind_edge >= 30ms, ws >= 40ms, or non-ap-northeast-1 AWS):")
    distant = []
    for r in rows:
        b = r.get("best")
        if not b:
            continue
        be = b["behind_edge_ms"]
        ws = b["ws_p50_ms"]
        non_tyo_aws = [reg for reg in r["aws_regions"] if reg not in ("ap-northeast-1", "GLOBAL")]
        metric = be if be is not None else (ws if ws is not None else (b["tcp_p50_ms"] or 0))
        if (be is not None and be >= 30.0) or (ws is not None and ws >= 40.0) or non_tyo_aws:
            distant.append((metric, r))
    distant.sort(key=lambda x: x[0])
    for _, r in distant:
        b = r["best"]
        print(
            f"  {r['venue']:16s} {r['host']:36s} tcp={str(b['tcp_p50_ms']):6s} warm={str(b['warm_p50_ms']):6s} "
            f"ws={str(b['ws_p50_ms']):6s} beh={str(b['behind_edge_ms']):7s} st={b['http_status']}/{b['ws_status']} "
            f"aws={','.join(r['aws_regions']):15s} edge={','.join(r['edges'])[:20]}"
        )


def analyze_ws_race(path: Path):
    data = json.loads(path.read_text())
    rep = data["report"]
    print(f"\n================ WS-RACE: {path.name} ================")
    print(f"venue={rep['venue']} duration={rep['duration_s']:.2f}s contested={rep['contested_keys']} uncontested={rep['uncontested_keys']}")
    by_ip = defaultdict(list)
    for c in rep["contenders"]:
        r = c["race"]
        ip = c["addr"]
        by_ip[ip].append((c["label"], r["win_rate"] * 100, r["wins"], (r["lead"] or {}).get("p50_us"), (r["lag"] or {}).get("p50_us")))
    for ip, items in sorted(by_ip.items()):
        line = " | ".join(f"{lbl.split('#')[-1]}: {wp:5.1f}% ({w} wins, lag={lg:.0f}us)" for lbl, wp, w, ld, lg in items)
        print(f"  {ip:20s} -> {line}")


if __name__ == "__main__":
    analyze_endpoints(PROBES / "20261209T115138Z-endpoints.json", "tokyo_builtin_18")
    analyze_endpoints(PROBES / "tokyo-long-tail-50.json", "tokyo_long_tail_50")
    analyze_ws_race(PROBES / "20261209T120538Z-ws-race.json")
