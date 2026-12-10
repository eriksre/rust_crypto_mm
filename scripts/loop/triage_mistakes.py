#!/usr/bin/env python3
"""Twice-weekly mistake triage collector (docs/agent_research_loop.md section 4, Track B).

Collects recent failure evidence and groups it by structural keys, then keeps only groups that
recur in at least --min-occurrences independent units (distinct commits, runs or sessions):

  git      review-fix commits (the subject matches --commit-pattern, merges excluded), grouped by
           the area their files touch (crates/<name>, infra/<name>, scripts, ...)
  ledger   experiments/ledger.jsonl: `invalid` runs by failing steps, report warnings by text,
           `refuted` runs by strategy and by strategy/venue/symbol and hypothesis
  logs     --logs-dir: Claude Code JSONL transcripts modified inside the window; tool results
           flagged is_error, grouped by their normalized first output line, counted per session file

Each group gets a suggested route the reviewer confirms by reading the evidence:
  mechanical  fix it in code, a test, a lint or a script (review fixes that landed without a test
              change, failing steps, report warnings, recurring tool errors)
  judgment    candidate rule for a project skill (an area that keeps drawing review fixes although
              each fix came with tests)
  research    not a code mistake: apply the kill rule (R-XXX in knowledge/refuted.md, leaf status)
Git groups also list the project skills covering their area: each skill declares its areas in its
frontmatter as `metadata:` / `  areas: crates/ingest crates/recorder ...`.

The output is a reviewable brief (markdown, or --json). It never edits skills or knowledge files;
--out may not point inside .claude/skills or .agents/skills.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Tuple

DEFAULT_COMMIT_PATTERN = r"\b(review(ed|er|ers)?|findings?|revert(ed|s)?)\b"
TEST_PATH_RE = re.compile(r"(^|/)tests?/|(^|/)test_[^/]+$|_tests?\.rs$|\.(test|spec)\.[jt]s$")
# A source file whose diff adds one of these gained a test (Rust keeps many tests inline).
ADDED_TEST_RE = re.compile(r"^\+.*(#\[(tokio::)?test\b|#\[cfg\(test\)\]|\b(it|test)\(\s*['\"])")
CODE_EXT = {".rs", ".sh", ".py", ".ts", ".js", ".jq", ".sql", ".tf", ".service"}
HYP_ID_RE = re.compile(r"\bH-\d{3,}\b")
EVIDENCE_LINES = 3
BULLET_RE = re.compile(r"^\s*(?:[-*]|[A-Z]{1,2}\d+[:.)])\s+(.*\S)")
ROUTE_TEXT = {
    "mechanical": "Fix it in code, a test, a lint or the script; do not write skill prose for it.",
    "judgment": "Skill candidate: name the root cause from the evidence, then add or tighten one general "
                "rule in .claude/skills/ (check the skills listed first; prefer tightening).",
    "research": "Not a code mistake: apply the kill rule (3 REJECTs on fresh data -> R-XXX in "
                "knowledge/refuted.md and the leaf's status in knowledge/idea_tree.yaml).",
}


class InputError(Exception):
    pass


def short(text: str, limit: int) -> str:
    text = " ".join(str(text).split())
    return text if len(text) <= limit else text[: limit - 1] + "…"


def area_of(path: str) -> str:
    parts = path.split("/")
    if len(parts) >= 2 and parts[0] in ("crates", "infra", "libs", "research"):
        return f"{parts[0]}/{parts[1]}"
    if len(parts) >= 2 and parts[0] == ".claude":
        return f".claude/{parts[1]}"
    return parts[0] if len(parts) > 1 else "(repo root)"


# --- git ----------------------------------------------------------------------------------------


def git_review_commits(repo: Path, since_days: int, subject_re: re.Pattern) -> List[Dict[str, Any]]:
    """Non-merge commits in the window whose subject matches subject_re. The body is not matched: a
    feature commit can mention review without being a fix for one."""
    cmd = ["git", "-C", str(repo), "log", "--no-merges", f"--since={since_days} days ago",
           "--date=short", "--name-only", "--format=%x1e%H%x1f%h%x1f%ad%x1f%s%x1f%b%x1f"]
    try:
        out = subprocess.run(cmd, capture_output=True, text=True, timeout=60, check=True).stdout
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired, FileNotFoundError) as exc:
        raise InputError(f"git log failed in {repo}: {short(getattr(exc, 'stderr', '') or exc, 200)}") from exc
    commits = []
    for record in out.split("\x1e"):
        if not record.strip():
            continue
        fields = record.split("\x1f")
        if len(fields) < 6:
            raise InputError(f"unexpected git log record: {short(record, 120)}")
        full, sha, date, subject, body, files_blob = fields[:6]
        if not subject_re.search(subject):
            continue
        files = [f for f in files_blob.splitlines() if f.strip()]
        bullets = [m.group(1) for m in (BULLET_RE.match(ln) for ln in body.splitlines()) if m]
        commits.append({"sha": sha, "full_sha": full, "date": date, "subject": subject,
                        "files": files, "bullets": bullets, "tested_files": files_adding_tests(repo, full)})
    return commits


def files_adding_tests(repo: Path, sha: str) -> set:
    try:
        diff = subprocess.run(["git", "-C", str(repo), "show", "--format=", "-U0", "--no-color", sha],
                              capture_output=True, text=True, timeout=60, check=True, errors="replace").stdout
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as exc:
        raise InputError(f"git show {sha} failed: {short(getattr(exc, 'stderr', '') or exc, 200)}") from exc
    tested, current = set(), None
    for line in diff.splitlines():
        if line.startswith("+++ "):
            current = line[6:] if line.startswith("+++ b/") else None
        elif current and ADDED_TEST_RE.match(line):
            tested.add(current)
    return tested


def is_code(path: str) -> bool:
    return bool(TEST_PATH_RE.search(path)) or Path(path).suffix in CODE_EXT


def cluster_commits(commits: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    by_area: Dict[str, List[Dict[str, Any]]] = {}
    for c in commits:
        areas: Dict[str, List[str]] = {}
        for f in c["files"]:
            if is_code(f):  # docs and example configs follow a fix; they are not where it happened
                areas.setdefault(area_of(f), []).append(f)
        for area, files in areas.items():
            by_area.setdefault(area, []).append({
                "sha": c["sha"], "date": c["date"], "subject": c["subject"], "files": files,
                "test_change": any(TEST_PATH_RE.search(f) or f in c["tested_files"] for f in files),
                "bullets": c["bullets"][:3],
            })
    clusters = []
    for area, rows in by_area.items():
        untested = [r["sha"] for r in rows if not r["test_change"]]
        clusters.append({
            "source": "git", "key": area, "occurrences": len(rows), "unit": "commits",
            "route": "mechanical" if untested else "judgment",
            "why": (f"{len(untested)} of {len(rows)} fix commits changed no test in {area}: add the regression tests"
                    if untested else f"every fix came with tests, yet {area} keeps drawing review fixes"),
            "evidence": rows,
        })
    return clusters


# --- ledger -------------------------------------------------------------------------------------


def parse_ts(value: Any) -> Optional[dt.datetime]:
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=dt.timezone.utc)


def ledger_clusters(path: Path, since: dt.datetime) -> Tuple[List[Dict[str, Any]], Dict[str, int]]:
    stats = {"entries": 0, "in_window": 0, "invalid": 0, "refuted": 0, "with_warnings": 0}
    if not path.is_file():
        return [], stats
    groups: Dict[Tuple[str, str], Dict[str, Any]] = {}

    def add(source_key: Tuple[str, str], route: str, why: str, row: Dict[str, Any]) -> None:
        group = groups.setdefault(source_key, {"source": "ledger", "key": source_key[1], "unit": "runs",
                                               "route": route, "why": why, "evidence": []})
        if all(e["run_id"] != row["run_id"] for e in group["evidence"]):
            group["evidence"].append(row)

    with path.open(encoding="utf-8") as fh:
        for lineno, line in enumerate(fh, 1):
            if not line.strip():
                continue
            try:
                entry = json.loads(line)
            except json.JSONDecodeError as exc:
                raise InputError(f"{path}:{lineno}: not JSON ({exc.msg})") from exc
            stats["entries"] += 1
            ts = parse_ts(entry.get("ts_utc"))
            if ts is None:
                raise InputError(f"{path}:{lineno}: ts_utc missing or unparseable")
            if ts < since:
                continue
            stats["in_window"] += 1
            metrics = entry.get("metrics_json") if isinstance(entry.get("metrics_json"), dict) else {}
            row = {"run_id": entry.get("run_id"), "ts_utc": entry.get("ts_utc"),
                   "venue": entry.get("venue"), "symbol": entry.get("symbol"),
                   "reason": short((metrics.get("verdict_reasons") or [""])[0], 160) or None}
            verdict = entry.get("verdict")
            if verdict == "invalid":
                stats["invalid"] += 1
                failed = sorted(k for k, v in (metrics.get("steps") or {}).items() if v != "ok")
                key = "invalid: failed step(s) " + (",".join(failed) or "unknown")
                add(("invalid", key), "mechanical", "ERROR cycles stop the loop: fix the step or its input", row)
            for warning in metrics.get("warnings") or []:
                stats["with_warnings"] += 1
                add(("warning", f"warning: {short(warning, 120)}"), "mechanical",
                    "a report lacked an expected field: add a schema round-trip test", row)
            if verdict == "refuted":
                stats["refuted"] += 1
                replay = (metrics.get("metrics") or {}).get("replay_stress") or {}
                strategy = replay.get("strategy") or "unknown-strategy"
                why = "the same idea keeps failing; check the kill rule before another run"
                add(("refuted", f"refuted: {strategy}"), "research", why, row)
                add(("refuted", f"refuted: {strategy} {row['venue']}/{row['symbol']}"), "research", why, row)
                for hyp in sorted(set(HYP_ID_RE.findall(str(entry.get("notes") or "")))):
                    add(("refuted", f"refuted: {hyp}"), "research", why, row)
    clusters = []
    for group in groups.values():
        group["occurrences"] = len(group["evidence"])
        clusters.append(group)
    return clusters, stats


# --- transcripts --------------------------------------------------------------------------------


def _error_results(node: Any) -> Iterable[Dict[str, Any]]:
    if isinstance(node, dict):
        if node.get("is_error") is True:
            yield node
        for value in node.values():
            yield from _error_results(value)
    elif isinstance(node, list):
        for value in node:
            yield from _error_results(value)


def _text_of(content: Any) -> str:
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        return "\n".join(_text_of(c.get("text", "")) if isinstance(c, dict) else _text_of(c) for c in content)
    return ""


def error_signature(text: str) -> Optional[str]:
    lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
    if lines and re.fullmatch(r"Exit code \d+", lines[0]):
        lines = lines[1:]
    if not lines:
        return None
    # A Python traceback names its exception on the last line; the first line is always the same.
    head = lines[-1] if lines[0].startswith("Traceback (most recent call last)") else lines[0]
    sig = re.sub(r"</?[a-z_]+>", "", head)
    sig = re.sub(r"(?:~|\.{1,2})?(?:/[\w.@+-]+)+", lambda m: "…/" + m.group(0).rsplit("/", 1)[-1], sig)
    sig = re.sub(r"\b[0-9a-f]{7,}\b", "<hex>", sig)
    sig = re.sub(r"\d+", "N", sig)
    return short(sig, 140)


def log_clusters(dirs: List[Path], since: dt.datetime) -> Tuple[List[Dict[str, Any]], Dict[str, int]]:
    stats = {"files": 0, "files_before_window": 0, "errors": 0, "errors_without_output": 0,
             "unparseable_lines": 0}
    groups: Dict[str, Dict[str, Any]] = {}
    for root in dirs:
        if not root.is_dir():
            raise InputError(f"--logs-dir {root} is not a directory")
        for path in sorted(root.rglob("*.jsonl")):
            mtime = dt.datetime.fromtimestamp(path.stat().st_mtime, dt.timezone.utc)
            if mtime < since:  # transcripts only grow, so nothing in this one is newer than its mtime
                stats["files_before_window"] += 1
                continue
            stats["files"] += 1
            with path.open(encoding="utf-8", errors="replace") as fh:
                for line in fh:
                    try:
                        record = json.loads(line)
                    except json.JSONDecodeError:
                        stats["unparseable_lines"] += 1
                        continue
                    ts = parse_ts(record.get("timestamp") if isinstance(record, dict) else None) or mtime
                    if ts < since:
                        continue
                    for result in _error_results(record):
                        stats["errors"] += 1
                        text = _text_of(result.get("content"))
                        sig = error_signature(text)
                        if sig is None:
                            stats["errors_without_output"] += 1
                            continue
                        group = groups.setdefault(sig, {
                            "source": "logs", "key": sig, "unit": "sessions", "route": "mechanical",
                            "why": "the same tool error recurs across sessions: fix the command, script or "
                                   "doc that leads agents into it", "evidence": [], "_sessions": set()})
                        if str(path) not in group["_sessions"]:
                            group["_sessions"].add(str(path))
                            group["evidence"].append({"session": path.name, "ts_utc": ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
                                                      "first_line": short(text, 160)})
    clusters = []
    for group in groups.values():
        group["occurrences"] = len(group.pop("_sessions"))
        clusters.append(group)
    return clusters, stats


# --- report -------------------------------------------------------------------------------------


def skill_areas(repo: Path) -> Dict[str, List[str]]:
    """The code areas (area_of keys) each project skill declares in its frontmatter:

        metadata:
          areas: crates/ingest crates/recorder
    """
    areas: Dict[str, List[str]] = {}
    for skill_md in sorted((repo / ".claude" / "skills").glob("*/SKILL.md")):
        front = re.match(r"---\n(.*?)\n---\n", skill_md.read_text(encoding="utf-8"), re.DOTALL)
        if not front:
            raise InputError(f"{skill_md}: no YAML frontmatter")
        declared: List[str] = []
        in_metadata = False
        for line in front.group(1).splitlines():
            if not line[:1].isspace():
                in_metadata = line.rstrip() == "metadata:"
            key = re.match(r"\s+areas:\s*(.*)$", line)
            if key and in_metadata:
                declared = key.group(1).strip().strip("\"'").split()
            elif re.match(r"\s*areas:", line):
                raise InputError(f"{skill_md}: 'areas:' must sit under 'metadata:' as one space-separated "
                                 f"string, got {short(line, 80)}")
        areas[skill_md.parent.name] = declared
    return areas


def render(report: Dict[str, Any]) -> str:
    out = [f"# Mistake triage since {report['since_utc'][:10]} ({report['since_days']} days; "
           f"recurring = >= {report['min_occurrences']} independent occurrences)",
           "Read-only brief: nothing was edited. Confirm each route against the evidence before acting.",
           "Sources: " + "; ".join(f"{k}: " + ", ".join(f"{n}={v}" for n, v in s.items())
                                   for k, s in report["sources"].items())]
    titles = {"mechanical": "Mechanical fixes (code, tests, lints, scripts)",
              "judgment": "Judgment rules (project skill candidates)",
              "research": "Research actions"}
    for route, title in titles.items():
        items = [c for c in report["recurring"] if c["route"] == route]
        out.append(f"\n## {title}: {len(items)}")
        if items:
            out.append(ROUTE_TEXT[route])
        for i, c in enumerate(items, 1):
            out.append(f"### {route[0].upper()}{i}. [{c['source']}] {c['key']} ({c['occurrences']} {c['unit']})")
            out.append(f"- why: {c['why']}")
            if c.get("skills"):
                out.append(f"- skills covering this area: {', '.join(c['skills'])}")
            for e in c["evidence"][:EVIDENCE_LINES]:
                if c["source"] == "git":
                    files = ", ".join(sorted({Path(f).name for f in e["files"]})[:3])
                    out.append(f"- {e['sha']} {short(e['subject'], 64)} [{files}]"
                               f"{'' if e['test_change'] else ' (no test change)'}")
                elif c["source"] == "ledger":
                    out.append(f"- {e['run_id'][:13]} {e['ts_utc'][:10]} {e['venue']}/{e['symbol']}"
                               + (f": {short(e['reason'], 90)}" if e.get("reason") else ""))
                else:
                    out.append(f"- {e['session']} {e['ts_utc'][:16]}: {e['first_line']}")
            if len(c["evidence"]) > EVIDENCE_LINES:
                out.append(f"- … {len(c['evidence']) - EVIDENCE_LINES} more in --json")
    out.append(f"\n## Below threshold: {report['below_threshold']} group(s) with a single occurrence (see --json)")
    return "\n".join(out) + "\n"


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--repo", type=Path, default=Path(__file__).resolve().parents[2])
    parser.add_argument("--experiments-dir", type=Path, help="default: $MM_EXPERIMENTS_DIR or <repo>/experiments")
    parser.add_argument("--since-days", type=int, default=7)
    parser.add_argument("--min-occurrences", type=int, default=2)
    parser.add_argument("--commit-pattern", default=DEFAULT_COMMIT_PATTERN,
                        help="case-insensitive Python regex matched against review-fix commit subjects "
                             f"(default: {DEFAULT_COMMIT_PATTERN})")
    parser.add_argument("--logs-dir", type=Path, action="append", default=[],
                        help="directory of Claude Code JSONL transcripts (repeatable)")
    parser.add_argument("--json", action="store_true")
    parser.add_argument("--out", type=Path, help="write the brief here instead of stdout")
    args = parser.parse_args(argv)
    if args.since_days < 1 or args.min_occurrences < 1:
        parser.error("--since-days and --min-occurrences must be >= 1")
    try:
        subject_re = re.compile(args.commit_pattern, re.IGNORECASE)
    except re.error as exc:
        parser.error(f"--commit-pattern is not a valid regex: {exc}")

    repo = args.repo.resolve()
    if args.out is not None:
        out_resolved = args.out.resolve()
        for protected in (repo / ".claude" / "skills", repo / ".agents" / "skills"):
            if out_resolved == protected or protected in out_resolved.parents:
                parser.error(f"--out may not write inside {protected}: skills change only by reviewed edits")

    since = dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=args.since_days)
    experiments = Path(args.experiments_dir or os.environ.get("MM_EXPERIMENTS_DIR") or repo / "experiments")
    try:
        commits = git_review_commits(repo, args.since_days, subject_re)
        clusters = cluster_commits(commits)
        led, led_stats = ledger_clusters(experiments / "ledger.jsonl", since)
        logs, log_stats = log_clusters(args.logs_dir, since) if args.logs_dir else ([], None)
        areas = skill_areas(repo)
    except InputError as exc:
        print(f"triage_mistakes: ERROR {exc}", file=sys.stderr)
        return 1
    clusters += led + logs
    for c in clusters:
        if c["source"] == "git":
            c["skills"] = sorted(name for name, covered in areas.items() if c["key"] in covered)
    recurring = sorted((c for c in clusters if c["occurrences"] >= args.min_occurrences),
                       key=lambda c: (-c["occurrences"], c["source"], c["key"]))
    sources: Dict[str, Dict[str, Any]] = {"git": {"review_fix_commits": len(commits)}, "ledger": led_stats}
    if log_stats is not None:
        sources["logs"] = log_stats
    report = {
        "generated_utc": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "since_utc": since.strftime("%Y-%m-%dT%H:%M:%SZ"), "since_days": args.since_days,
        "min_occurrences": args.min_occurrences, "commit_pattern": args.commit_pattern,
        "sources": sources, "recurring": recurring,
        "below_threshold": sum(1 for c in clusters if c["occurrences"] < args.min_occurrences),
    }
    text = json.dumps(report, indent=1) + "\n" if args.json else render(report)
    if args.out is not None:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(text, encoding="utf-8")
        print(f"triage_mistakes: wrote {args.out} ({len(recurring)} recurring group(s))", file=sys.stderr)
    else:
        sys.stdout.write(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
