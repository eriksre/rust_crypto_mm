#!/usr/bin/env python3
"""Read-only git history audit classifying recurring agent/review bug patterns in rust_crypto_mm.

Outputs compact JSON to research/cex/raw/squad6/git_mistake_taxonomy.json.
"""

from __future__ import annotations

import datetime as dt
import json
import subprocess
from pathlib import Path

REVIEW_FIX_COMMITS = [
    "b2a699d",
    "2ab96c8",
    "72a0776",
    "2662591",
    "4eb19d2",
    "ce9cece",
    "b6a4f98",
    "9202fc9",
    "3188868",
]

PATTERNS = {
    "unbounded_state_or_missing_timeouts_and_caps": [
        "cap", "bound", "limit", "timeout", "time-bound", "pre-allocation",
        "413", "MAX_", "overflow", "saturat", "truncate", "1 MiB", "64 KiB",
    ],
    "silent_defaults_and_time_ordering_bugs": [
        "NULL", "null", "missing", "reorder", "late", "negative", "zero",
        "stale", "unseeded", "re-anchor", "backward", "outage", "tie",
        "clock", "epoch", "microsecond",
    ],
    "shell_env_quoting_secrets_and_schema_drift": [
        "redact", "secret", "token", "newline", "glob", "tfvars", "symlink",
        "MiningVerdict", "probe_to_api", "double-encoding", "UTF-16",
        "seccomp", "ProtectKernelTunables", "sysctls", "credentials",
    ],
    "execution_accounting_and_risk_bypass": [
        "risk", "nonce", "inventory", "accounting", "reconcil", "rollback",
        "halt", "pnl", "markout", "fill", "cancel", "heartbeat",
    ],
}


def main() -> None:
    now_utc = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    commits_data = []
    category_hits: dict[str, list[dict]] = {k: [] for k in PATTERNS}

    for sha in REVIEW_FIX_COMMITS:
        msg = subprocess.check_output(
            ["git", "show", "--no-patch", "--format=%H%n%ad%n%s%n%b", "--date=iso-strict", sha],
            text=True,
        )
        lines = msg.splitlines()
        full_sha = lines[0]
        date = lines[1]
        subject = lines[2]
        body = "\n".join(lines[3:]).strip()
        numstat = subprocess.check_output(
            ["git", "show", "--numstat", "--format=", sha], text=True
        ).strip().splitlines()
        files_changed = len([ln for ln in numstat if ln.strip()])

        combined_lower = (subject + "\n" + body).lower()
        matched_cats = []
        for cat, kws in PATTERNS.items():
            hits = [kw for kw in kws if kw.lower() in combined_lower]
            if hits:
                matched_cats.append(cat)
                category_hits[cat].append({"sha": sha, "subject": subject, "matched_keywords": hits[:6]})

        commits_data.append(
            {
                "sha": sha,
                "full_sha": full_sha,
                "date": date,
                "subject": subject,
                "files_changed": files_changed,
                "matched_categories": matched_cats,
            }
        )

    out = {
        "measured_utc": now_utc,
        "review_fix_commits_audited": len(commits_data),
        "commits": commits_data,
        "category_summary": {
            cat: {"commit_count": len(rows), "commits": rows}
            for cat, rows in category_hits.items()
        },
    }
    out_path = Path("research/cex/raw/squad6/git_mistake_taxonomy.json")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(out, indent=2) + "\n")
    print(f"Wrote {out_path} ({out_path.stat().st_size} bytes)")
    for cat, rows in category_hits.items():
        print(f"  {cat:<48} {len(rows)}/{len(commits_data)} commits")


if __name__ == "__main__":
    main()
