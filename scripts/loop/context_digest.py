#!/usr/bin/env python3
"""Explore -> Context gate for research and hygiene loops (docs/agent_research_loop.md, section 4).

Prints a compact digest of what the repo already knows, so a loop never re-tests a REFUTED idea or
ignores the ledger denominator:

  * last git commits
  * experiments/ledger.jsonl: recent verdicts and attempt counts N per hypothesis and venue/symbol
  * knowledge/refuted.md IDs, active knowledge/hypotheses.md IDs
  * knowledge/idea_tree.yaml active and refuted leaves
  * newest experiments/probes/*.meta.json

Optional gates (exit 3 when blocked, before any compute is spent):

  --check-pre-reg H-XXX INDEX    H-XXX must be pre-registered in knowledge/hypotheses.md with status
                                 HYPOTHESIS and a Falsification Criterion, and the dataset in INDEX
                                 (a run_research_cycle.sh dataset_index.txt) must not already be in
                                 the ledger for the same hypothesis or the same --venue/--symbol
                                 (that would be re-tuning on seen data). A dataset matches a ledger
                                 run by its index SHA-256, or by its segment names and sizes wherever
                                 --input pointed. --exploratory lets a reused dataset run, never
                                 promotable.
  --leaf ID                      ID must be an active leaf of knowledge/idea_tree.yaml.

Exit codes: 0 ok, 1 unreadable input (fail loudly), 2 usage, 3 gate blocked.
Stdlib only; reads files and runs `git log`. Never writes outside --json-out.
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional

HYP_ID_RE = re.compile(r"\bH-\d{3,}\b")
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
# Ledger dataset hashes: the full index SHA-256, or the 12-character prefix of the dataset label.
SHA_PREFIX_RE = re.compile(r"^[0-9a-f]{12,64}$")
LABEL_SHA_RE = re.compile(r"index sha256:([^\s)]*)")
# track_a_cycle.sh tags its ledger notes with the dataset's segment key (see dataset_keys).
FILES_TAG_RE = re.compile(r"\bdataset_files_sha256=(\S*)")
INDEX_LINE_RE = re.compile(r"^(.+) (\d+)$")
HEADING_RE = re.compile(r"^###\s+([HR]-\d{3,}):\s*(.*?)\s*$")
STATUS_RE = re.compile(r"^\s*-\s+\*\*Status:\*\*\s*`?([A-Za-z_]+)`?")
KILL_RE = re.compile(r"^\s*-\s+\*\*Falsification Criterion:\*\*\s*\S")
IDEA_TREE_SCHEMA = 1


class InputError(Exception):
    """A source file is missing or malformed: the digest refuses to guess."""


def short(text: str, limit: int) -> str:
    text = " ".join(text.split())
    return text if len(text) <= limit else text[: limit - 1] + "…"


# --- knowledge/*.md -----------------------------------------------------------------------------


def parse_entries(path: Path, prefix: str) -> Dict[str, Dict[str, Any]]:
    """`### X-NNN: Title` blocks with their Status line and whether a kill threshold is present."""
    if not path.is_file():
        raise InputError(f"{path} not found")
    entries: Dict[str, Dict[str, Any]] = {}
    current: Optional[Dict[str, Any]] = None
    for lineno, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        heading = HEADING_RE.match(line)
        if heading:
            current = None
            if heading.group(1).startswith(prefix):
                entry_id = heading.group(1)
                if entry_id in entries:
                    raise InputError(f"{path}: {entry_id} is defined twice")
                current = {"id": entry_id, "title": heading.group(2), "status": None, "kill_threshold": False}
                entries[entry_id] = current
            continue
        if line.startswith("#"):
            current = None
            continue
        if current is None:
            continue
        status = STATUS_RE.match(line)
        if status:
            if current["status"] is not None:
                raise InputError(f"{path}:{lineno}: {current['id']} has a second Status line; keep exactly one")
            current["status"] = status.group(1).upper()
        if KILL_RE.match(line):
            current["kill_threshold"] = True
    return entries


# --- knowledge/idea_tree.yaml -------------------------------------------------------------------


def _yaml_scalar(raw: str) -> str:
    value = re.sub(r"\s+#.*$", "", raw).strip()
    if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
        value = value[1:-1]
    return value


def parse_idea_tree(path: Path) -> Dict[str, Dict[str, Any]]:
    """Reads `id` and `status` of every item under `categories:`.

    Only the documented schema (schema_version 1: dotted ids, one status per item) is accepted;
    anything else fails loudly instead of being half-read.
    """
    if not path.is_file():
        raise InputError(f"{path} not found")
    lines = path.read_text(encoding="utf-8").splitlines()
    schema = next((m.group(1) for m in (re.match(r"^schema_version:\s*(\d+)", ln) for ln in lines) if m), None)
    if schema is None or int(schema) != IDEA_TREE_SCHEMA:
        raise InputError(f"{path}: schema_version {schema!r} is not {IDEA_TREE_SCHEMA}; update parse_idea_tree")
    items: Dict[str, Dict[str, Any]] = {}
    open_items: List[Dict[str, Any]] = []  # items whose keys may still follow, with their key indent
    in_categories = False
    for lineno, line in enumerate(lines, 1):
        if re.match(r"^\S", line):
            in_categories = line.startswith("categories:")
            continue
        if not in_categories or not line.strip() or line.lstrip().startswith("#"):
            continue
        item = re.match(r"^(\s*)-\s+id:\s*(.+)$", line)
        if item:
            key_indent = len(item.group(1)) + 2
            item_id = _yaml_scalar(item.group(2))
            if item_id in items:
                raise InputError(f"{path}:{lineno}: duplicate id {item_id}")
            record = {"id": item_id, "status": None, "line": lineno, "key_indent": key_indent}
            open_items = [o for o in open_items if o["key_indent"] < key_indent] + [record]
            items[item_id] = record
            continue
        if re.match(r"^\s*-(\s|$)", line):
            raise InputError(f"{path}:{lineno}: list item under categories is not '- id: ...': "
                             f"{short(line.strip(), 60)}")
        status = re.match(r"^(\s*)status:\s*(.+)$", line)
        if status:
            indent = len(status.group(1))
            owner = next((o for o in reversed(open_items) if o["key_indent"] == indent), None)
            if owner is None:
                raise InputError(f"{path}:{lineno}: status line belongs to no item")
            owner["status"] = _yaml_scalar(status.group(2))
    for record in items.values():
        if not record["status"]:
            raise InputError(f"{path}:{record['line']}: item {record['id']} has no status")
    for item_id in items:
        parent = item_id.rsplit(".", 1)[0] if "." in item_id else None
        if parent is not None and parent not in items:
            raise InputError(f"{path}: {item_id} has no parent item {parent}")
    return items


def leaf_view(items: Dict[str, Dict[str, Any]]) -> Dict[str, Any]:
    leaves = [i for i in items if not any(other.startswith(i + ".") for other in items)]

    def effective_status(item_id: str) -> str:
        parts = item_id.split(".")
        for depth in range(1, len(parts) + 1):
            status = items[".".join(parts[:depth])]["status"]
            if status != "active":
                return status
        return "active"

    active = sorted(i for i in leaves if effective_status(i) == "active")
    inactive = {i: effective_status(i) for i in sorted(leaves) if effective_status(i) != "active"}
    return {"active": active, "inactive": inactive, "effective_status": effective_status}


# --- experiments/ledger.jsonl -------------------------------------------------------------------


def read_ledger(path: Path) -> List[Dict[str, Any]]:
    if not path.is_file():
        return []
    entries = []
    with path.open(encoding="utf-8") as fh:
        for lineno, line in enumerate(fh, 1):
            if not line.strip():
                continue
            try:
                raw = json.loads(line)
            except json.JSONDecodeError as exc:
                raise InputError(f"{path}:{lineno}: not JSON ({exc.msg}); the ledger is append-only, inspect it by hand") from exc
            if not isinstance(raw, dict) or not raw.get("run_id"):
                raise InputError(f"{path}:{lineno}: ledger entry without run_id")
            metrics = raw.get("metrics_json") if isinstance(raw.get("metrics_json"), dict) else {}
            dataset_sha = metrics.get("dataset_index_sha256")
            source = "metrics_json.dataset_index_sha256"
            if dataset_sha in (None, ""):
                label = LABEL_SHA_RE.search(str(raw.get("dataset") or ""))
                dataset_sha = label.group(1) if label else None
                source = "dataset label index sha256"
            if dataset_sha is not None and not (isinstance(dataset_sha, str) and SHA_PREFIX_RE.match(dataset_sha)):
                raise InputError(f"{path}:{lineno}: {source} {short(repr(dataset_sha), 80)} is not 12-64 "
                                 "lowercase hex; a short or malformed hash would match unrelated datasets")
            replay = (metrics.get("metrics") or {}).get("replay_stress") or {}
            notes = str(raw.get("notes") or "")
            files_tag = FILES_TAG_RE.search(notes)
            if files_tag and not SHA256_RE.match(files_tag.group(1)):
                raise InputError(f"{path}:{lineno}: notes tag dataset_files_sha256={short(files_tag.group(1), 70)} "
                                 "is not 64 lowercase hex")
            entries.append({
                "run_id": raw["run_id"],
                "ts_utc": raw.get("ts_utc"),
                "verdict": raw.get("verdict"),
                "cycle_verdict": metrics.get("cycle_verdict"),
                "venue": raw.get("venue") or None,
                "symbol": raw.get("symbol") or None,
                "strategy": replay.get("strategy"),
                "dataset_sha": dataset_sha,
                "files_sha": files_tag.group(1) if files_tag else None,
                "run_dir": str(metrics.get("run_dir") or "") or None,
                "hypotheses": sorted(set(HYP_ID_RE.findall(notes))),
                "git_sha": raw.get("git_sha"),
            })
    return entries


def ledger_counts(entries: List[Dict[str, Any]]) -> Dict[str, Dict[str, int]]:
    by_hyp: Dict[str, int] = {}
    by_target: Dict[str, int] = {}
    for e in entries:
        for h in e["hypotheses"]:
            by_hyp[h] = by_hyp.get(h, 0) + 1
        target = f"{e['venue'] or '-'}/{e['symbol'] or '-'}"
        by_target[target] = by_target.get(target, 0) + 1
    return {"by_hypothesis": dict(sorted(by_hyp.items())), "by_venue_symbol": by_target}


# --- dataset identity ---------------------------------------------------------------------------


def dataset_keys(index: Path) -> Dict[str, str]:
    """Both identities of a run_research_cycle.sh dataset index ("<relative path> <bytes>" per segment).

    index_sha256 is the cycle's own fingerprint (the file's SHA-256), which depends on where --input
    pointed. files_sha256 hashes the sorted "<file name> <bytes>" lines instead, so pointing --input
    one directory up or down over the same segments keeps it.
    """
    try:
        data = index.read_bytes()
        text = data.decode("utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        raise InputError(f"cannot read dataset index {index}: {exc}") from exc
    segments = []
    for lineno, line in enumerate(text.splitlines(), 1):
        match = INDEX_LINE_RE.match(line)
        if not match:
            raise InputError(f"{index}:{lineno}: not '<relative path> <bytes>': {short(line, 80)}")
        segments.append(f"{match.group(1).rsplit('/', 1)[-1]} {match.group(2)}")
    if not segments:
        raise InputError(f"{index}: dataset index lists no segments")
    canonical = "".join(f"{s}\n" for s in sorted(segments)).encode("utf-8")
    return {"index_sha256": hashlib.sha256(data).hexdigest(), "files_sha256": hashlib.sha256(canonical).hexdigest()}


def ledger_files_sha(entry: Dict[str, Any], repo: Path) -> Optional[str]:
    """The segment key of a ledger run: its notes tag, else its run dir's index when that is on disk."""
    if entry["files_sha"]:
        return entry["files_sha"]
    if not entry["run_dir"]:
        return None
    index = Path(entry["run_dir"])
    index = (index if index.is_absolute() else repo / index) / "dataset_index.txt"
    return dataset_keys(index)["files_sha256"] if index.is_file() else None


# --- gates --------------------------------------------------------------------------------------


def check_pre_reg(hyp_id: str, dataset: Dict[str, str], venue: Optional[str], symbol: Optional[str],
                  exploratory: bool, hypotheses: Dict[str, Dict[str, Any]],
                  ledger: List[Dict[str, Any]], repo: Path) -> Dict[str, Any]:
    reasons: List[str] = []
    entry = hypotheses.get(hyp_id)
    if entry is None:
        reasons.append(f"{hyp_id} is not pre-registered in knowledge/hypotheses.md: add mechanism, horizon "
                       "and a numeric Falsification Criterion before the first run")
    else:
        if entry["status"] != "HYPOTHESIS":
            reasons.append(f"{hyp_id} has status {entry['status'] or 'missing'}, not HYPOTHESIS: a refuted or "
                           "promoted idea gets a new H-XXX that states what structurally changed")
        if not entry["kill_threshold"]:
            reasons.append(f"{hyp_id} has no Falsification Criterion (kill threshold) in knowledge/hypotheses.md")

    index_sha, files_sha = dataset["index_sha256"], dataset["files_sha256"]
    prior = []
    files_unknown = 0  # related runs whose segment key is neither tagged nor on disk
    for e in ledger:
        same_hyp = hyp_id in e["hypotheses"]
        same_target = venue is not None and symbol is not None and e["venue"] == venue and e["symbol"] == symbol
        if not (same_hyp or same_target):
            continue
        if e["dataset_sha"] and index_sha.startswith(e["dataset_sha"]):
            dataset_match = "index"
        else:
            prior_files = ledger_files_sha(e, repo)
            if prior_files is None:
                files_unknown += 1
                continue
            if prior_files != files_sha:
                continue
            dataset_match = "files"
        prior.append({"run_id": e["run_id"], "ts_utc": e["ts_utc"], "verdict": e["verdict"],
                      "venue": e["venue"], "symbol": e["symbol"], "hypotheses": e["hypotheses"],
                      "match": "hypothesis" if same_hyp else "venue_symbol", "dataset_match": dataset_match})
    if prior and not exploratory:
        reasons.append(f"dataset {index_sha[:12]} (segments {files_sha[:12]}) was already used by {len(prior)} "
                       f"ledger run(s) for {hyp_id} or {venue}/{symbol} (first {prior[0]['run_id']}): re-testing "
                       "on seen data is re-tuning. Use fresh post-commit segments, or --exploratory (never promotable)")
    return {
        "hypothesis": hyp_id,
        "registered": entry is not None,
        "status": entry["status"] if entry else None,
        "kill_threshold": bool(entry and entry["kill_threshold"]),
        "dataset_index_sha256": index_sha,
        "dataset_files_sha256": files_sha,
        "prior_dataset_uses": prior,
        "related_runs_without_segment_key": files_unknown,
        "exploratory": exploratory,
        "ledger_n_hypothesis": sum(1 for e in ledger if hyp_id in e["hypotheses"]),
        "reasons": reasons,
    }


def check_leaf(leaf: str, items: Dict[str, Dict[str, Any]], view: Dict[str, Any]) -> Dict[str, Any]:
    reasons: List[str] = []
    status = None
    if leaf not in items:
        reasons.append(f"leaf {leaf} is not in knowledge/idea_tree.yaml")
    else:
        children = sorted(i for i in items if i.startswith(leaf + "."))
        status = view["effective_status"](leaf)
        if children:
            reasons.append(f"{leaf} is a category, not a leaf; pick one of: {', '.join(children)}")
        elif status != "active":
            reasons.append(f"leaf {leaf} is {status}; mine an active leaf or split a new one off")
    return {"leaf": leaf, "status": status, "reasons": reasons}


# --- assembly -----------------------------------------------------------------------------------


def git_log(repo: Path, n: int) -> List[Dict[str, str]]:
    try:
        out = subprocess.run(
            ["git", "-C", str(repo), "log", "-n", str(n), "--format=%h%x09%ad%x09%s", "--date=short"],
            capture_output=True, text=True, timeout=15, check=True,
        ).stdout
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired, FileNotFoundError) as exc:
        detail = getattr(exc, "stderr", "") or str(exc)
        raise InputError(f"git log failed in {repo}: {short(str(detail), 200)}") from exc
    commits = []
    for line in out.splitlines():
        sha, date, subject = line.split("\t", 2)
        commits.append({"sha": sha, "date": date, "subject": subject})
    return commits


def recent_probes(probes_dir: Path, n: int) -> List[Dict[str, Any]]:
    if not probes_dir.is_dir():
        return []
    rows = []
    for meta in sorted(probes_dir.glob("*.meta.json"), reverse=True)[:n]:
        try:
            data = json.loads(meta.read_text(encoding="utf-8"))
            rows.append({"file": meta.name, "kind": data.get("kind"), "host": data.get("host"),
                         "region": data.get("aws_region")})
        except (OSError, json.JSONDecodeError) as exc:
            rows.append({"file": meta.name, "error": f"unreadable meta: {short(str(exc), 80)}"})
    return rows


def build(args: argparse.Namespace) -> Dict[str, Any]:
    repo = args.repo.resolve()
    knowledge = repo / "knowledge"
    experiments = Path(args.experiments_dir or os.environ.get("MM_EXPERIMENTS_DIR") or repo / "experiments")
    ledger_path = experiments / "ledger.jsonl"

    hypotheses = parse_entries(knowledge / "hypotheses.md", "H-")
    refuted = parse_entries(knowledge / "refuted.md", "R-")
    items = parse_idea_tree(knowledge / "idea_tree.yaml")
    view = leaf_view(items)
    ledger = read_ledger(ledger_path)
    commits = git_log(repo, args.git_n)

    digest: Dict[str, Any] = {
        "generated_utc": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "repo_head": commits[0]["sha"] if commits else None,
        "git_log": commits,
        "ledger": {
            "path": str(ledger_path),
            "present": ledger_path.is_file(),
            "runs": len(ledger),
            **ledger_counts(ledger),
            "recent": [
                {k: e[k] for k in ("run_id", "ts_utc", "verdict", "venue", "symbol", "hypotheses")}
                | {"dataset": (e["dataset_sha"] or "")[:12] or None}
                for e in ledger[-args.ledger_n:]
            ] if args.ledger_n > 0 else [],
        },
        "refuted": [{"id": r["id"], "title": r["title"]} for r in refuted.values()],
        "hypotheses_active": sorted(h for h, e in hypotheses.items() if e["status"] == "HYPOTHESIS"),
        "idea_tree": {"active_leaves": view["active"], "inactive_leaves": view["inactive"]},
        "probes": recent_probes(experiments / "probes", args.probes_n),
    }

    gate: Dict[str, Any] = {"checked": False, "blocked": False, "reasons": [], "promotable": None}
    if args.check_pre_reg:
        hyp_id, index = args.check_pre_reg
        pre_reg = check_pre_reg(hyp_id, dataset_keys(Path(index)), args.venue, args.symbol, args.exploratory,
                                hypotheses, ledger, repo)
        gate["pre_registration"] = pre_reg
        gate["reasons"] += pre_reg["reasons"]
    if args.leaf:
        leaf = check_leaf(args.leaf, items, view)
        gate["leaf"] = leaf
        gate["reasons"] += leaf["reasons"]
    if args.check_pre_reg or args.leaf:
        gate["checked"] = True
        gate["blocked"] = bool(gate["reasons"])
        if args.check_pre_reg:
            pre_reg = gate["pre_registration"]
            gate["promotable"] = (not gate["blocked"] and not pre_reg["exploratory"]
                                  and not pre_reg["prior_dataset_uses"])
    digest["gate"] = gate
    return digest


def render_markdown(d: Dict[str, Any], max_bytes: int) -> str:
    """Full detail when it fits in max_bytes, else a compact form; a hard cut is marked, never silent."""
    text = _render(d, compact=False)
    if len(text.encode("utf-8")) > max_bytes:
        text = _render(d, compact=True)
    data = text.encode("utf-8")
    if len(data) <= max_bytes:
        return text
    marker = f"[digest truncated: {len(data)} bytes > --max-bytes {max_bytes}; read the sources or raise the cap]\n"
    keep = data[: max(0, max_bytes - len(marker.encode("utf-8")))].decode("utf-8", errors="ignore")
    return keep[: keep.rfind("\n") + 1] + marker


def _render(d: Dict[str, Any], compact: bool) -> str:
    out: List[str] = [f"# Context digest @{d['repo_head']} ({d['generated_utc']})"]
    gate = d["gate"]
    if gate["checked"]:
        state = "BLOCKED" if gate["blocked"] else "OK"
        parts = []
        if "pre_registration" in gate:
            p = gate["pre_registration"]
            unknown = p["related_runs_without_segment_key"]
            parts.append(f"{p['hypothesis']} N={p['ledger_n_hypothesis']} dataset {p['dataset_index_sha256'][:12]}"
                         f" prior_uses={len(p['prior_dataset_uses'])}" + (" exploratory" if p["exploratory"] else "")
                         + (f" ({unknown} related run(s) checked by index only)" if unknown else ""))
        if "leaf" in gate:
            parts.append(f"leaf {gate['leaf']['leaf']} ({gate['leaf']['status'] or 'missing'})")
        promotable = "" if gate["promotable"] is None else f" promotable={str(gate['promotable']).lower()}"
        out.append(f"## Gate: {state} — {'; '.join(parts)}{promotable}")
        out += [f"- {short(r, 320)}" for r in gate["reasons"]]

    led = d["ledger"]
    if not led["present"]:
        out.append(f"## Ledger: none at {led['path']}")
    else:
        out.append(f"## Ledger: {led['runs']} runs (N is the denominator; every run counts)")
        hyp = ", ".join(f"{h} {n}" for h, n in led["by_hypothesis"].items()) or "none tagged"
        out.append(f"- N by hypothesis: {hyp}")
        top = sorted(led["by_venue_symbol"].items(), key=lambda kv: (-kv[1], kv[0]))
        shown = 3 if compact else 5
        more = f" (+{len(top) - shown} more)" if len(top) > shown else ""
        out.append("- N by venue/symbol: " + ", ".join(f"{t} {n}" for t, n in top[:shown]) + more)
        recent = led["recent"][-3:] if compact else led["recent"]
        for e in reversed(recent):
            hyps = "/".join(e["hypotheses"]) or "-"
            out.append(f"- {(e['ts_utc'] or '?')[5:16].replace('T', ' ')} {e['verdict']} "
                       f"{e['venue'] or '-'}/{e['symbol'] or '-'} {hyps} ds {(e['dataset'] or '-')[:8]}")

    out.append(f"## Refuted ({len(d['refuted'])}): never re-test without a new H-XXX")
    title_len = 0 if compact else 30  # compact keeps every ID; the titles are in knowledge/refuted.md
    out.append("; ".join(r["id"] + (f" {short(r['title'], title_len)}" if title_len else "")
                         for r in d["refuted"]) or "none")
    out.append(f"## Active hypotheses ({len(d['hypotheses_active'])}): " + (" ".join(d["hypotheses_active"]) or "none"))

    out.append("## Git")
    git_log = d["git_log"][:5] if compact else d["git_log"]
    out += [f"- {c['sha']} {c['date'][5:]} {short(c['subject'], 48 if compact else 72)}" for c in git_log]

    tree = d["idea_tree"]
    out.append(f"## Idea tree: {len(tree['active_leaves'])} active leaves, {len(tree['inactive_leaves'])} inactive")
    if tree["inactive_leaves"] and compact:
        # Grouped by status, each leaf by its last segment; the full ids are in idea_tree.yaml.
        by_status: Dict[str, List[str]] = {}
        for leaf, status in tree["inactive_leaves"].items():
            by_status.setdefault(status, []).append(leaf.rsplit(".", 1)[-1])
        out += [f"- {status}: {' '.join(leaves)}" for status, leaves in by_status.items()]
    elif tree["inactive_leaves"]:
        out.append("- inactive: " + ", ".join(f"{k} ({v})" for k, v in tree["inactive_leaves"].items()))
    groups: Dict[str, List[str]] = {}
    for leaf in tree["active_leaves"]:
        head, _, rest = leaf.partition(".")
        groups.setdefault(head, []).append(rest or head)
    if compact:
        out.append("- active per category: " + ", ".join(f"{h} {len(v)}" for h, v in groups.items()))
    else:
        out += [f"- {head}: {' '.join(leaves)}" for head, leaves in groups.items()]

    if d["probes"]:
        out.append("## Probes")
        out += [f"- {p['file']}: " + (p.get("error") or f"{p['kind']} {p['host']} {p['region']}") for p in d["probes"]]
    return "\n".join(out) + "\n"


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--repo", type=Path, default=Path(__file__).resolve().parents[2])
    parser.add_argument("--experiments-dir", type=Path, help="default: $MM_EXPERIMENTS_DIR or <repo>/experiments")
    parser.add_argument("--json", action="store_true", help="print JSON instead of markdown")
    parser.add_argument("--json-out", type=Path, help="also write the JSON digest to this file")
    parser.add_argument("--max-bytes", type=int, default=2048, help="markdown size cap (default 2048)")
    parser.add_argument("--check-pre-reg", nargs=2, metavar=("H-XXX", "DATASET_INDEX"),
                        help="DATASET_INDEX: the '<relative path> <bytes>' index the cycle will hash")
    parser.add_argument("--venue")
    parser.add_argument("--symbol")
    parser.add_argument("--exploratory", action="store_true", help="allow a reused dataset; never promotable")
    parser.add_argument("--leaf", help="require an active idea_tree.yaml leaf")
    parser.add_argument("--git-n", type=int, default=10)
    parser.add_argument("--ledger-n", type=int, default=5)
    parser.add_argument("--probes-n", type=int, default=3)
    args = parser.parse_args(argv)

    if args.check_pre_reg:
        hyp_id = args.check_pre_reg[0]
        if not re.fullmatch(r"H-\d{3,}", hyp_id):
            parser.error(f"hypothesis id {hyp_id!r} must look like H-042")
    if (args.venue is None) != (args.symbol is None):
        parser.error("--venue and --symbol go together")
    if args.max_bytes < 256:
        parser.error("--max-bytes must be at least 256")

    try:
        digest = build(args)
    except InputError as exc:
        print(f"context_digest: ERROR {exc}", file=sys.stderr)
        return 1

    if args.json_out:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(json.dumps(digest, indent=1) + "\n", encoding="utf-8")
    if args.json:
        print(json.dumps(digest, separators=(",", ":")))
    else:
        sys.stdout.write(render_markdown(digest, args.max_bytes))
    if digest["gate"]["blocked"]:
        for reason in digest["gate"]["reasons"]:
            print(f"context_digest: BLOCKED {reason}", file=sys.stderr)
        return 3
    return 0


if __name__ == "__main__":
    sys.exit(main())
