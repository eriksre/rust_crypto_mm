#!/usr/bin/env python3
"""Twice-weekly mistake triage collector (docs/agent_research_loop.md section 4, Track B).

Collects recent failure evidence and groups it by structural keys, then keeps only groups that
recur in at least --min-occurrences independent units (distinct commits, runs or sessions):

  git      review-fix commits (the subject matches --commit-pattern, merges excluded), grouped by
           the area their files touch (crates/<name>, infra/<name>, scripts, ...)
  ledger   experiments/ledger.jsonl: `invalid` runs by failing steps, report warnings by text,
           `refuted` runs by strategy and by strategy/venue/symbol and hypothesis
  logs     --logs-dir: transcripts modified inside the window (and containing --session-filter),
           counted per session:
           - Claude Code JSONL (`<session>.jsonl`): tool results flagged is_error
           - Antigravity / T3 (`<session>/.system_generated/logs/transcript.jsonl`): steps with
             status ERROR or INVALID, and commands that exited non-zero
           grouped by the first output line that says something (not a bare number); output with
           no words is grouped by the failing command's programs when the transcript names them

Each group gets a suggested route the reviewer confirms by reading the evidence:
  mechanical  fix it in code, a test, a lint or a script (review fixes that landed without a test
              change, failing steps, report warnings, recurring tool errors)
  judgment    candidate rule for a project skill (an area that keeps drawing review fixes although
              each fix came with tests)
  research    not a code mistake: apply the kill rule (R-XXX in knowledge/refuted.md, leaf status)
Git groups also list the project skills whose frontmatter description names the area's topics:
words from the area's path, its Cargo.toml description and lib.rs docs, and the touched file names.

The output is a reviewable brief (markdown, or --json). It never edits skills or knowledge files;
--out may not point inside .claude/skills or .agents/skills.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import re
import shlex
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

# A line names what went wrong only if it holds a word; "0", "42" or "---" are command output.
WORD_RE = re.compile(r"[A-Za-z]{2,}")
# Lines that start by naming a failure, preferred over progress output printed before them (cargo's
# "Compiling ...", a SyntaxError's echoed source line). A strong marker beats a bare "fail...", so a
# failing cargo test keys on its panic, not on the "failures:" heading above it.
ERROR_HEAD_RE = re.compile(r"^(?:[\w.]*(?:error|exception)\b|fatal\b|panic|thread '.*' panicked"
                           r"|\S+: .*(?:command not found|no such file or directory|permission denied))",
                           re.IGNORECASE)
WEAK_ERROR_HEAD_RE = re.compile(r"^fail", re.IGNORECASE)
CC_EXIT_RE = re.compile(r"Exit code (\d+)")
AGY_EXIT_RE = re.compile(r"Command exited with code (\d+)\.\s*")
# Lines Antigravity puts above a tool's own result; a command's exit line comes right after them.
AGY_HEADER_RE = re.compile(r"(?:Created At:|Completed At:|The tool's output was truncated|Here is a preview)")
AGY_OUTPUT_RE = re.compile(r"^Command output:[ \t]*\n", re.MULTILINE)
SHELL_OPERATORS = {";", "|", "||", "&", "&&", "|&", ";;", "(", ")"}
REDIRECT_RE = re.compile(r"\d*[<>]&\d*-?|&>>?")  # 2>&1, >&2, &>file: not command separators
HEREDOC_RE = re.compile(r"<<-?[ \t]*(['\"]?)(\w+)\1([^\n]*)\n.*?^[ \t]*\2[ \t]*$", re.DOTALL | re.MULTILINE)
ENV_ASSIGN_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*=.*", re.DOTALL)
# Wrappers that run the next word as the program, with their flags that take a value.
SHELL_WRAPPERS = {"sudo": {"-u", "-g", "-C"}, "env": {"-u", "-C", "-S"}, "nice": {"-n"}, "nohup": set(),
                  "command": set(), "exec": set(), "time": set(), "xargs": {"-I", "-n", "-P", "-L", "-d", "-E", "-s"},
                  "timeout": {"-s", "-k", "--signal", "--kill-after"}}
SHELL_PREFIX_KEYWORDS = {"if", "then", "elif", "else", "while", "until", "do", "!", "{"}
SHELL_NOT_PROGRAMS = {"cd", "pushd", "popd", "set", "export", "local", "declare", "true", ":", "fi", "done",
                      "esac", "}", "for", "case", "select", "function"}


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


def _shell_segments(command: str) -> List[List[str]]:
    """Words of each simple command, split on unquoted operators (shlex; whitespace if quotes are
    unbalanced). Newlines separate commands; inside quotes they stay part of the word."""
    text = HEREDOC_RE.sub(lambda m: m.group(3), command)  # a heredoc body is input, not commands
    text = REDIRECT_RE.sub(" ", text).replace("\n", " ; ")
    try:
        lexer = shlex.shlex(text, posix=True, punctuation_chars=";|&()")
        lexer.whitespace_split = True
        tokens = list(lexer)
    except ValueError:
        tokens = text.split()
    segments, current = [], []
    for token in tokens:
        if token in SHELL_OPERATORS:
            segments.append(current)
            current = []
        else:
            current.append(token)
    return [seg for seg in segments + [current] if seg]


def command_programs(command: str) -> str:
    """The programs a shell command line runs, in order, e.g. `cd x && grep -c "a|b" f | wc -l` ->
    `grep+wc`. A label for grouping output that carries no words; not a full shell parser."""
    programs: List[str] = []
    for words in _shell_segments(command):
        i = 0
        while i < len(words):
            word = words[i]
            if word in SHELL_PREFIX_KEYWORDS or ENV_ASSIGN_RE.fullmatch(word):
                i += 1
            elif word in SHELL_WRAPPERS:
                takes_value, i = SHELL_WRAPPERS[word], i + 1
                while i < len(words) and words[i].startswith("-"):
                    i += 2 if words[i] in takes_value else 1
                if word == "timeout" and i < len(words) and re.fullmatch(r"\d+(?:\.\d+)?[smhd]?", words[i]):
                    i += 1
            else:
                break
        if i == len(words):
            continue
        program = words[i].rsplit("/", 1)[-1]
        if program and program not in SHELL_NOT_PROGRAMS and program not in programs:
            programs.append(program)
    return "+".join(programs[:4]) or "?"


def error_signature(text: str, exit_code: Optional[str] = None, tool: Optional[str] = None) -> Optional[str]:
    """Normalized key for one failed tool result.

    The key is the first output line that names a failure (a Python traceback's last line), else the
    first line holding a word, with paths, hex ids and numbers normalized. Errors from a non-shell
    tool are prefixed with the tool (`read_file: file does not exist`); shell output is not, so the
    same compiler error groups whichever command line printed it. Output without any word, such as
    `grep -c` printing `0`, cannot say what failed: it is keyed by the failing command's programs
    when known, else None (counted, not grouped), so unrelated numeric outputs never share a key.
    """
    lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
    if lines:
        header = CC_EXIT_RE.fullmatch(lines[0])
        if header:
            exit_code = exit_code or header.group(1)
            lines = lines[1:]
    if lines and lines[0].startswith("Traceback (most recent call last)"):
        worded = [lines[-1]] if WORD_RE.search(lines[-1]) else []
    else:
        worded = [ln for ln in lines if WORD_RE.search(ln)]
        failing = ([i for i, ln in enumerate(worded) if ERROR_HEAD_RE.match(ln)]
                   or [i for i, ln in enumerate(worded) if WEAK_ERROR_HEAD_RE.match(ln)])
        if failing:
            worded = worded[failing[0]:]
    if not worded:
        if tool is None:
            return None
        return short(f"{tool}: exit {exit_code or '?'} with no text output", 140)
    head = worded[0]
    # A heading such as "invalid arguments:" names its detail on the next line that is not a heading.
    if head.endswith(":"):
        detail = next((ln for ln in worded[1:] if not ln.endswith(":")), None)
        if detail is not None:
            head = f"{head} {detail}"
    sig = re.sub(r"</?[a-z_]+>", "", head)
    # Absolute and relative paths to the same file normalize alike: crates/x/sim.rs and /a/b/sim.rs.
    sig = re.sub(r"(?:~|\.{1,2}|[\w.@+-]+)?(?:/[\w.@+-]+)+", lambda m: "…/" + m.group(0).rsplit("/", 1)[-1], sig)
    sig = re.sub(r"\b[0-9a-f]{7,}\b", "<hex>", sig)
    sig = re.sub(r"\d+", "N", sig)
    if tool is not None and not tool.startswith("$ "):
        sig = f"{tool}: {sig}"
    return short(sig, 140)


def _json_arg(value: Any) -> Any:
    """Antigravity tool-call args hold JSON-encoded strings (`"\"git log\""`)."""
    if isinstance(value, str) and value.startswith('"'):
        try:
            return json.loads(value)
        except json.JSONDecodeError:
            return value
    return value


def _tool_label(name: Any, args: Any) -> Optional[str]:
    if not isinstance(name, str):
        return None
    if isinstance(args, dict):
        command = args.get("command") or _json_arg(args.get("CommandLine"))
        if isinstance(command, str) and command.strip():
            # Shell commands are labelled by their programs alone, so Claude Code's Bash and
            # Antigravity's run_command failing the same way share one group.
            return f"$ {command_programs(command)}"
    return name


def _claude_errors(records: List[Dict[str, Any]]) -> Iterable[Tuple[Dict[str, Any], str, Optional[str], Optional[str]]]:
    """(record, text, exit code, command label) per tool result flagged is_error."""
    tools: Dict[str, str] = {}
    for record in records:
        for item in _items(record):
            if item.get("type") == "tool_use" and isinstance(item.get("id"), str):
                label = _tool_label(item.get("name"), item.get("input"))
                if label:
                    tools[item["id"]] = label
        for result in _error_results(record):
            yield record, _text_of(result.get("content")), None, tools.get(str(result.get("tool_use_id")))


def _items(record: Dict[str, Any]) -> Iterable[Dict[str, Any]]:
    message = record.get("message")
    content = message.get("content") if isinstance(message, dict) else None
    if isinstance(content, list):
        yield from (c for c in content if isinstance(c, dict))


def _agy_exit_code(content: str) -> Optional[str]:
    """The exit code of a command step: the line right after Antigravity's own header lines. A
    `Command exited ...` line further down is output (a log or file being read), not this step."""
    for line in content.splitlines():
        if not line.strip() or AGY_HEADER_RE.match(line):
            continue
        exited = AGY_EXIT_RE.fullmatch(line)
        return exited.group(1) if exited else None
    return None


def _agy_output(content: str) -> str:
    parts = AGY_OUTPUT_RE.split(content, maxsplit=1)
    return parts[1] if len(parts) == 2 else ""


def _agy_errors(records: List[Dict[str, Any]], stats: Dict[str, int], since: dt.datetime, mtime: dt.datetime
                ) -> Iterable[Tuple[Dict[str, Any], str, Optional[str], Optional[str]]]:
    """Antigravity steps: a PLANNER_RESPONSE's tool_calls are answered, in order, by the GENERIC
    model steps before the next planner or user step. Labels are assigned only when the counts agree."""
    labels: Dict[int, Optional[str]] = {}
    block_calls: List[Any] = []
    block_steps: List[int] = []

    def close_block() -> None:
        if block_calls and len(block_calls) == len(block_steps):
            for idx, call in zip(block_steps, block_calls):
                labels[idx] = _tool_label(call.get("name"), call.get("args")) if isinstance(call, dict) else None

    for idx, record in enumerate(records):
        kind = record.get("type")
        if kind in ("PLANNER_RESPONSE", "USER_INPUT"):
            close_block()
            calls = record.get("tool_calls") if kind == "PLANNER_RESPONSE" else None
            block_calls = calls if isinstance(calls, list) else []
            block_steps = []
        elif kind == "GENERIC" and record.get("source") == "MODEL":
            block_steps.append(idx)
    close_block()

    for idx, record in enumerate(records):
        kind, status = record.get("type"), record.get("status")
        if kind == "ERROR_MESSAGE":  # the model provider's API failing, not the agent's mistake
            if (parse_ts(record.get("created_at")) or mtime) >= since:
                stats["provider_errors"] += 1
            continue
        if kind != "GENERIC" or record.get("source") != "MODEL":
            continue
        content = record.get("content") if isinstance(record.get("content"), str) else ""
        exit_code = _agy_exit_code(content)
        if status in ("ERROR", "INVALID"):
            text = record.get("error") or (_agy_output(content) if exit_code else content)
            yield record, str(text), exit_code, labels.get(idx)
        elif exit_code not in (None, "0"):
            yield record, _agy_output(content), exit_code, labels.get(idx)


def transcript_files(root: Path, stats: Dict[str, int]) -> List[Path]:
    """Every *.jsonl transcript under root, one per session. Antigravity writes each session's steps
    several times under `.system_generated/logs/`: transcript.jsonl, transcript_full.jsonl and
    byte-split copies in chunks/. Only transcript.jsonl is read (transcript_full.jsonl when it is the
    only one); the copies are skipped and counted."""
    files = []
    for path in sorted(root.rglob("*.jsonl")):
        if ".system_generated" in path.parts:
            only_full = path.name == "transcript_full.jsonl" and not (path.parent / "transcript.jsonl").is_file()
            if path.name != "transcript.jsonl" and not only_full:
                stats["duplicate_transcripts_skipped"] += 1
                continue
        files.append(path)
    return files


def session_label(path: Path) -> str:
    if path.name in ("transcript.jsonl", "transcript_full.jsonl"):
        owner = next((p for p in reversed(path.parent.parts) if p not in ("logs", ".system_generated")), path.name)
        return f"{owner} (antigravity)"
    return path.name


def log_clusters(dirs: List[Path], since: dt.datetime, session_filter: Optional[str] = None
                 ) -> Tuple[List[Dict[str, Any]], Dict[str, int]]:
    stats = {"files": 0, "files_before_window": 0, "duplicate_transcripts_skipped": 0,
             "files_filtered_out": 0, "errors": 0, "errors_without_output": 0, "provider_errors": 0,
             "unparseable_lines": 0}
    groups: Dict[str, Dict[str, Any]] = {}
    for root in dirs:
        if not root.is_dir():
            raise InputError(f"--logs-dir {root} is not a directory")
        # Resolved, so a relative dir inside .system_generated/ is still seen as one.
        for path in transcript_files(root.resolve(), stats):
            mtime = dt.datetime.fromtimestamp(path.stat().st_mtime, dt.timezone.utc)
            if mtime < since:  # transcripts only grow, so nothing in this one is newer than its mtime
                stats["files_before_window"] += 1
                continue
            raw = path.read_text(encoding="utf-8", errors="replace")
            if session_filter is not None and session_filter not in raw:
                stats["files_filtered_out"] += 1  # another project's session
                continue
            stats["files"] += 1
            records: List[Dict[str, Any]] = []
            for line in raw.splitlines():
                if not line.strip():
                    continue
                try:
                    record = json.loads(line)
                except json.JSONDecodeError:
                    stats["unparseable_lines"] += 1
                    continue
                if isinstance(record, dict):
                    records.append(record)
            antigravity = any("step_index" in r and "source" in r for r in records[:5])
            errors = _agy_errors(records, stats, since, mtime) if antigravity else _claude_errors(records)
            for record, text, exit_code, label in errors:
                ts = parse_ts(record.get("created_at" if antigravity else "timestamp")) or mtime
                if ts < since:
                    continue
                stats["errors"] += 1
                sig = error_signature(text, exit_code, label)
                if sig is None:
                    stats["errors_without_output"] += 1
                    continue
                group = groups.setdefault(sig, {
                    "source": "logs", "key": sig, "unit": "sessions", "route": "mechanical",
                    "why": "the same tool error recurs across sessions: fix the command, script or "
                           "doc that leads agents into it", "evidence": [], "_sessions": set()})
                if str(path) not in group["_sessions"]:
                    group["_sessions"].add(str(path))
                    first = short(text, 160) or f"(no output; {label or 'unknown tool'})"
                    group["evidence"].append({"session": session_label(path),
                                              "ts_utc": ts.strftime("%Y-%m-%dT%H:%M:%SZ"), "first_line": first})
    clusters = []
    for group in groups.values():
        group["occurrences"] = len(group.pop("_sessions"))
        clusters.append(group)
    return clusters, stats


# --- report -------------------------------------------------------------------------------------


# Words that name no topic: grammar, the repo itself, and verbs every description uses.
TOPIC_STOPWORDS = {
    "the", "and", "for", "with", "from", "into", "onto", "that", "this", "its", "any", "all", "also",
    "such", "use", "when", "what", "which", "each", "every", "one", "two", "new", "not", "only", "via",
    "before", "after", "about", "than", "them", "they", "their", "there", "here", "your", "our",
    "can", "under", "end", "type", "value", "zero", "missing", "negative", "live",
    "rust", "crypto", "mm", "repo", "workspace", "project", "skill", "agent", "code", "file", "crate",
    "src", "lib", "mod", "main", "rs", "test", "fixture", "util", "tool", "tooling", "command",
    "add", "change", "edit", "write", "read", "review", "fix", "run", "build", "make", "keep", "call",
    "check", "look", "find", "compute", "consume", "propose", "more", "better", "anything",
    "something", "thing",
}
STEM_SUFFIXES = ("ations", "ation", "ings", "ing", "ions", "ion", "ers", "er", "ors", "or", "ies", "es",
                 "ed", "s")


def stem(word: str) -> str:
    word = word.lower()
    for suffix in STEM_SUFFIXES:
        if word.endswith(suffix) and len(word) - len(suffix) >= 3:
            word = word[: -len(suffix)] + ("y" if suffix == "ies" else "")
            break
    return word[:-1] if word.endswith("e") and len(word) > 3 else word


TOPIC_STOP_STEMS = {stem(word) for word in TOPIC_STOPWORDS}


def topic_words(text: str) -> Dict[str, str]:
    """stem -> first word seen, for words that name a topic (camelCase and snake_case split)."""
    text = re.sub(r"([a-z0-9])([A-Z])", r"\1 \2", text)
    words: Dict[str, str] = {}
    for word in re.findall(r"[A-Za-z][A-Za-z0-9]*", text):
        key = stem(word)
        if len(key) >= 3 and key not in TOPIC_STOP_STEMS:
            words.setdefault(key, word.lower())
    return words


def skill_descriptions(repo: Path) -> Dict[str, Dict[str, str]]:
    """Each project skill's topic words, from its frontmatter description: the description is what
    decides whether an agent loads the skill, so it is what must name the code it covers."""
    skills: Dict[str, Dict[str, str]] = {}
    for skill_md in sorted((repo / ".claude" / "skills").glob("*/SKILL.md")):
        front = re.match(r"---\n(.*?)\n---\n", skill_md.read_text(encoding="utf-8"), re.DOTALL)
        if not front:
            raise InputError(f"{skill_md}: no YAML frontmatter")
        description = next((m.group(1) for m in (re.match(r"description:\s*(.*)$", ln)
                                                  for ln in front.group(1).splitlines()) if m), "")
        description = description.strip().strip("\"'")
        if not description or description[0] in ">|":
            raise InputError(f"{skill_md}: frontmatter needs a one-line description (no YAML block scalar)")
        skills[skill_md.parent.name] = topic_words(description)
    return skills


def area_topics(repo: Path, area: str, files: Iterable[str]) -> Dict[str, str]:
    """Words naming what an area is: its path, its crate description and lib.rs docs (first
    paragraph), and the names of the files the fixes touched."""
    texts = [area.replace("/", " ")]
    cargo = repo / area / "Cargo.toml"
    if cargo.is_file():
        found = re.search(r'^description\s*=\s*"([^"]*)"', cargo.read_text(encoding="utf-8"), re.MULTILINE)
        if found:
            texts.append(found.group(1))
    lib = repo / area / "src" / "lib.rs"
    if lib.is_file():
        docs = []
        for line in lib.read_text(encoding="utf-8").splitlines():
            if not line.startswith("//!") or (docs and not line[3:].strip()):
                break
            docs.append(line[3:])
        texts.append(" ".join(docs))
    texts.extend(Path(f).stem for f in files)
    words: Dict[str, str] = {}
    for text in texts:
        for key, word in topic_words(text).items():
            words.setdefault(key, word)
    return words


def covering_skills(skills: Dict[str, Dict[str, str]], topics: Dict[str, str]) -> Dict[str, List[str]]:
    """skill -> the description words it shares with the area's topics, best match first."""
    shared = {name: sorted({words[key] for key in words.keys() & topics.keys()}) for name, words in skills.items()}
    return dict(sorted(((n, w) for n, w in shared.items() if w), key=lambda item: (-len(item[1]), item[0])))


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
            if c["source"] == "git":
                matches = c.get("skill_matches") or {}
                out.append("- skills whose description covers this area: "
                           + (", ".join(f"{n} ({', '.join(w)})" for n, w in matches.items())
                              or "none; widen the closest skill's description or add one"))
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
                        help="directory of Claude Code JSONL transcripts or Antigravity/T3 "
                             "brain dirs with <session>/.system_generated/logs/transcript.jsonl (repeatable)")
    parser.add_argument("--session-filter", metavar="TEXT",
                        help="read only transcripts containing TEXT, such as rust_crypto_mm (Antigravity "
                             "keeps every project's sessions in one brain dir)")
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
        logs, log_stats = (log_clusters(args.logs_dir, since, args.session_filter) if args.logs_dir
                           else ([], None))
        skills = skill_descriptions(repo)
    except InputError as exc:
        print(f"triage_mistakes: ERROR {exc}", file=sys.stderr)
        return 1
    clusters += led + logs
    for c in clusters:
        if c["source"] == "git":
            files = {f for e in c["evidence"] for f in e["files"]}
            c["skill_matches"] = covering_skills(skills, area_topics(repo, c["key"], files))
            c["skills"] = list(c["skill_matches"])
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
