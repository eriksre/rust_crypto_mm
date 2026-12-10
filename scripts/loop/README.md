# Dual-track loop harness

Small, daemon-free entry points for the Mac research loop (`docs/agent_research_loop.md`, section 4).
Run them from the main checkout so the ledger and `experiments/loops/` land somewhere durable.
Nothing here places orders.

| Script | When | Writes | Exit |
|---|---|---|---|
| `context_digest.py` | Start of every loop run (Explore → Context) | stdout; `--json-out` | 0 ok, 1 unreadable input, 3 gate blocked |
| `track_a_cycle.sh` | One alpha cycle for one idea-tree leaf and one pre-registered `H-XXX` | `experiments/loops/track_a-*/verdict.json` (+ the cycle's run dir and one ledger entry) | 0 result, 1 error, 3 blocked, 4 holdout failed |
| `track_b_hygiene.sh` | Daily code health (clippy, tests, optional Criterion baseline check) | `experiments/loops/track_b-*/summary.json` + step logs | 0 OK, 1 FAIL |
| `triage_mistakes.py` | Twice a week | stdout or `--out` (never inside `.claude/skills`) | 0, 1 unreadable input |

```bash
python3 scripts/loop/context_digest.py                       # <2 KB brief
scripts/loop/track_a_cycle.sh --leaf lead_lag_microstructure.multi_leader_to_long_tail \
  --hypothesis H-001 --input recordings/r2/ticks/mm-tokyo-1 --venue lighter --symbol ZETA-USDT \
  --require-post-commit
scripts/loop/track_b_hygiene.sh --bench m009                  # baseline saved with --save-baseline m009
logs=(); for d in ~/.claude/projects/*rust-crypto-mm*; do [[ -d "$d" ]] && logs+=(--logs-dir "$d"); done  # incl. T3 worktrees
for d in ~/.t3/userdata/providers/antigravity/*/antigravity-acp/brain; do [[ -d "$d" ]] && logs+=(--logs-dir "$d"); done
python3 scripts/loop/triage_mistakes.py --since-days 4 --session-filter rust_crypto_mm "${logs[@]}"
```

Track A rules the scripts enforce:

- The hypothesis must be in `knowledge/hypotheses.md` with status `HYPOTHESIS` and a Falsification
  Criterion; the leaf must be active in `knowledge/idea_tree.yaml`.
- Segments already in the ledger for the same hypothesis or venue/symbol are re-tuning: blocked, or
  with `--exploratory` run but never promotable. They match by the dataset index hash, or by segment
  file names and sizes (the `dataset_files_sha256=` tag in track_a's ledger notes, or a run dir's
  `dataset_index.txt`), so pointing `--input` one directory up or down does not make them new.
- `PROMOTION_CANDIDATE` needs a `PASS`, never-used segments, no uncommitted or untracked code (the
  ledger, `knowledge/`, `docs/` and prose don't count), a `--risk-config` (if any) committed in this
  repo, and `min_wire_wall_ns` at or after the first whole second after the run's commit (git keeps
  commit times to the second). It only makes the run eligible for adversarial review and
  `mm shadow`; live needs Eriks's sign-off.
- The commit checked is the checkout's HEAD. Rebuild `mm` from that commit before a holdout run;
  the ledger cannot tell which commit a binary was built from.

Triage groups evidence by structure (code area of review fixes, failing step, warning text, refuted
target, normalized tool error) and only reports groups with at least two independent occurrences.
A review fix is a commit whose subject matches `--commit-pattern`. Each code-area group lists the
project skills whose frontmatter description shares a topic word with the area (its path, crate
description, `lib.rs` docs and touched file names), with the shared words, so a skill covers code by
saying so where agents decide to load it. Tool errors come from Claude Code transcripts and from
Antigravity/T3 `transcript.jsonl` files (pass the `brain/` directory with `--session-filter`); output
with no words (a bare number, or nothing) is counted but never grouped. Its route is a suggestion:
read the evidence, then fix mechanically (code, test, lint, script) or add one general rule to a
project skill in `.claude/skills/<name>/SKILL.md` with a matching `.agents/skills/<name>` symlink.

Track B runs each Criterion bench target with its own `CRITERION_HOME` under the pass's work dir,
seeded with the saved baselines, so `target/criterion` is only read. Ctrl-C stops the running step.

Tests: `scripts/tests/test_loop_harness.sh`.
