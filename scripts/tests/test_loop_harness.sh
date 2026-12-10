#!/usr/bin/env bash
# Behavioral tests for scripts/loop/ and the project skills. No network: each case runs the real
# scripts inside a throwaway git repo (a copy of scripts/ plus fixture knowledge/ and ledger), with
# the mm CLI replaced by scripts/tests/fakes/mm and cargo by a local double.
#
#   scripts/tests/test_loop_harness.sh
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SCRIPTS="$(cd "$HERE/.." && pwd)"
REPO="$(cd "$SCRIPTS/.." && pwd)"
# A failed mktemp must stop the script here: resolving "" would point T (and the EXIT
# trap's rm -rf) at the current directory.
T="$(mktemp -d "${TMPDIR:-/tmp}/mm-loop-tests.XXXXXX")"
T="$(cd "$T" && pwd)"
trap '[[ -n "${KEEP_TMP:-}" ]] || rm -rf "$T"' EXIT
unset MM_CONTROL_PLANE_URL MM_TELEMETRY_URL MM_API_TOKEN MM_EXPERIMENTS_DIR MM_RECORDINGS_DIR

passed=0
failed=0
ok() { passed=$((passed + 1)); printf 'ok     %s\n' "$1"; }
not_ok() { failed=$((failed + 1)); printf 'NOT OK %s\n' "$1"; }
check() { # check <description> <command...>
  local desc="$1"; shift
  if "$@"; then ok "$desc"; else not_ok "$desc"; fi
}
jq_true() { jq -e "$@" >/dev/null; }
sha_of() { if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1"; else shasum -a 256 "$1"; fi | awk '{print $1}'; }
count_lines() { if [[ -f "$1" ]]; then wc -l < "$1" | tr -d ' '; else echo 0; fi; }
git_quiet() { git -c user.name=test -c user.email=test@example.invalid -c commit.gpgsign=false "$@" >/dev/null; }

# ================================================================================================
# Fixture repo: real scripts, fixture knowledge base, one commit at a known time
# ================================================================================================
R="$T/repo"
mkdir -p "$R/scripts" "$R/knowledge" "$R/experiments"
cp -R "$SCRIPTS/lib" "$SCRIPTS/loop" "$R/scripts/"
cp "$SCRIPTS/run_research_cycle.sh" "$R/scripts/"

cat > "$R/knowledge/hypotheses.md" <<'EOF'
# Hypotheses

### H-101: Leader impulse follow on thin perps
- **Status:** `HYPOTHESIS`
- **Mechanism:** slower makers re-quote late.
- **Falsification Criterion:** net markout 95% CI lower bound <= 0 bps on >= 300 events -> REFUTE.

### H-102: Naive passive MM on majors
- **Status:** `REFUTED`
- **Falsification Criterion:** Sharpe < 1.

### H-103: Funding drift with no kill threshold yet
- **Status:** `HYPOTHESIS`
- **Mechanism:** settlement flows.
EOF
cat > "$R/knowledge/refuted.md" <<'EOF'
# Refuted

### R-001: Heavy EWMA smoothing on fair value
- **Status:** `REFUTED`
EOF
cat > "$R/knowledge/idea_tree.yaml" <<'EOF'
schema_version: 1
operator_constraints:
  status: "not an item"   # outside categories: ignored
categories:
  - id: lead_lag
    name: "Lead-lag"
    status: active
    subcategories:
      - id: lead_lag.multi_leader
        name: "Multi-leader consensus"
        status: active
      - id: lead_lag.dead_end
        name: "Killed branch"
        status: refuted   # see R-001
  - id: funding
    name: "Funding"
    status: refuted
    subcategories:
      - id: funding.drift
        name: "Settlement drift"
        status: active
EOF
mkdir -p "$R/crates/strategy/src" "$R/config"
echo 'pub const EDGE_BPS: i64 = 4;' > "$R/crates/strategy/src/lib.rs"
echo 'max_daily_loss_usd: 35' > "$R/config/risk.yaml"
echo 'max_daily_loss_usd: 35' > "$R/experiments/risk_tuned.yaml"
LEDGER="$R/experiments/ledger.jsonl"
# Dataset indexes as run_research_cycle.sh writes them ("<path relative to --input> <bytes>").
mkdir -p "$T/idx"
index_file() { # index_file <name> <line...>: writes $T/idx/<name>.txt and prints its path
  local name="$1"; shift
  printf '%s\n' "$@" > "$T/idx/$name.txt"
  echo "$T/idx/$name.txt"
}
IDX_USED_H101="$(index_file used_h101 "host/seg_a.mmtick.zst 10")"
IDX_USED_TARGET="$(index_file used_target "host/seg_b.mmtick.zst 20")"
IDX_FRESH="$(index_file fresh "host/seg_c.mmtick.zst 30")"
IDX_NEW="$(index_file new "host/seg_d.mmtick.zst 40")"
# The H-101 segments again, with --input one directory higher: another path index, same segments.
IDX_H101_MOVED="$(index_file h101_moved "ticks/host/seg_a.mmtick.zst 10")"
SHA_USED_H101="$(sha_of "$IDX_USED_H101")" SHA_USED_TARGET="$(sha_of "$IDX_USED_TARGET")" SHA_FRESH="$(sha_of "$IDX_FRESH")"
# Only the first run left its run dir (with its dataset index) on disk.
mkdir -p "$R/experiments/runs/h101"
cp "$IDX_USED_H101" "$R/experiments/runs/h101/dataset_index.txt"
ledger_entry() { # ledger_entry <ts> <verdict> <venue> <symbol> <dataset sha> <notes> [run dir]
  jq -nc --arg ts "$1" --arg v "$2" --arg venue "$3" --arg symbol "$4" --arg sha "$5" --arg notes "$6" \
    --arg run_dir "${7:-}" \
    '{run_id: "run-\($sha[0:6])-\($ts)", ts_utc: $ts, git_sha: "abc", git_dirty: false, command: "x",
      dataset: "d (1 segments, index sha256:\($sha[0:12]))", venue: $venue, symbol: $symbol,
      metrics_json: ({cycle_verdict: "REJECT", dataset_index_sha256: $sha,
                      metrics: {replay_stress: {strategy: "lead-lag-maker"}}}
                     + (if $run_dir == "" then {} else {run_dir: $run_dir} end)),
      verdict: $v, notes: $notes}'
}
{
  ledger_entry 2026-12-01T00:00:00Z refuted gate-futures ETH-USDT "$SHA_USED_H101" "H-101 first look | run_dir=x" experiments/runs/h101
  ledger_entry 2026-12-01T01:00:00Z refuted lighter BTC-USDT "$SHA_USED_TARGET" "untagged baseline | run_dir=y"
  ledger_entry 2026-12-01T02:00:00Z refuted gate-futures SOL-USDT "$SHA_FRESH" "H-101/H-103 second look"
} > "$LEDGER"
# IDX_FRESH was used, but only for gate-futures SOL-USDT under H-101/H-103: fresh for others.
# The ledger is committed, as in the real repo, so every later run leaves it modified.
COMMIT_S=1796000000
COMMIT_NS=1796000000000000000
# git keeps commit times to the second: the first instant certainly after the commit.
HOLDOUT_FROM_NS=1796000001000000000
(cd "$R" && git init -q && git_quiet add -A \
  && GIT_AUTHOR_DATE="@$COMMIT_S +0000" GIT_COMMITTER_DATE="@$COMMIT_S +0000" git_quiet commit -m "fixture")

DIGEST="$R/scripts/loop/context_digest.py"
digest() { python3 "$DIGEST" "$@" > "$T/digest.out" 2> "$T/digest.err"; }

# ================================================================================================
# context_digest.py
# ================================================================================================
digest && rc=0 || rc=$?
check "digest: plain run exits 0 and stays under the 2 KB default" \
  test "$rc" -eq 0 -a "$(wc -c < "$T/digest.out" | tr -d ' ')" -le 2048
check "digest: names refuted IDs, active hypotheses and the per-hypothesis ledger N" \
  bash -c "grep -q 'R-001' '$T/digest.out' && grep -q 'Active hypotheses (2): H-101 H-103' '$T/digest.out' \
    && grep -q 'N by hypothesis: H-101 2, H-103 1' '$T/digest.out'"
digest --json && rc=0 || rc=$?
check "digest: idea-tree leaves under a refuted category or refuted themselves are not active" \
  test "$(jq -c '[.idea_tree.active_leaves, .idea_tree.inactive_leaves]' "$T/digest.out")" = \
    '[["lead_lag.multi_leader"],{"funding.drift":"refuted","lead_lag.dead_end":"refuted"}]'

digest --check-pre-reg H-999 "$IDX_NEW" && rc=0 || rc=$?
check "digest gate: an unregistered hypothesis is blocked (exit 3) by name" \
  bash -c "[[ $rc -eq 3 ]] && grep -q 'H-999 is not pre-registered' '$T/digest.err'"
digest --check-pre-reg H-102 "$IDX_NEW" && rc=0 || rc=$?
check "digest gate: a REFUTED hypothesis is blocked until a new H-XXX replaces it" \
  bash -c "[[ $rc -eq 3 ]] && grep -q 'H-102 has status REFUTED' '$T/digest.err'"
digest --check-pre-reg H-103 "$IDX_NEW" && rc=0 || rc=$?
check "digest gate: a hypothesis without a kill threshold is blocked" \
  bash -c "[[ $rc -eq 3 ]] && grep -q 'H-103 has no Falsification Criterion' '$T/digest.err'"
digest --json --check-pre-reg H-101 "$IDX_USED_H101" && rc=0 || rc=$?
check "digest gate: a dataset hash already in the ledger for the same hypothesis is blocked as re-tuning" \
  bash -c "[[ $rc -eq 3 ]] && grep -q 're-testing on seen data is re-tuning' '$T/digest.err' \
    && [[ \$(jq -r '.gate.pre_registration.prior_dataset_uses[0].match' '$T/digest.out') == hypothesis ]]"
digest --json --check-pre-reg H-101 "$IDX_H101_MOVED" && rc=0 || rc=$?
check "digest gate: the same segments indexed from a parent --input are still a reuse (matched by name and size)" \
  test "$rc:$(jq -c '[.gate.pre_registration.prior_dataset_uses[] | .dataset_match]' "$T/digest.out")" = '3:["files"]'
digest --check-pre-reg H-101 "$IDX_USED_TARGET" --venue lighter --symbol BTC-USDT && rc=0 || rc=$?
check "digest gate: a dataset already used on the same venue/symbol under another label is blocked" \
  bash -c "[[ $rc -eq 3 ]] && grep -q 'already used by 1 ledger run' '$T/digest.err'"
digest --check-pre-reg H-101 "$IDX_USED_TARGET" --venue lighter --symbol ETH-USDT && rc=0 || rc=$?
check "digest gate: the same dataset on another venue/symbol and hypothesis is not a reuse" test "$rc" -eq 0
digest --json --check-pre-reg H-101 "$IDX_USED_H101" --exploratory && rc=0 || rc=$?
check "digest gate: --exploratory lets a reused dataset run but never as promotable" \
  test "$rc:$(jq -c '[.gate.blocked, .gate.promotable]' "$T/digest.out")" = '0:[false,false]'
digest --json --check-pre-reg H-101 "$IDX_NEW" --venue lighter --symbol BTC-USDT --leaf lead_lag.multi_leader && rc=0 || rc=$?
check "digest gate: a registered hypothesis on a never-used dataset and an active leaf passes as promotable" \
  test "$rc:$(jq -c '[.gate.blocked, .gate.promotable, .gate.pre_registration.ledger_n_hypothesis]' "$T/digest.out")" = '0:[false,true,2]'
check "digest gate: related runs with neither a segment tag nor a run dir on disk are counted, not assumed fresh" \
  test "$(jq '.gate.pre_registration.related_runs_without_segment_key' "$T/digest.out")" -eq 2
leaf_rcs=""
for leaf in lead_lag.dead_end funding.drift lead_lag no.such.leaf; do
  digest --leaf "$leaf" && rc=0 || rc=$?
  leaf_rcs="$leaf_rcs$rc"
done
check "digest gate: refuted leaves, leaves under a refuted category, categories and unknown ids are blocked" \
  test "$leaf_rcs" = 3333

cp "$LEDGER" "$T/ledger.bak"
# A ledger run tagged by track_a carries its segment key in the notes; no run dir needed.
ledger_entry 2026-12-01T03:00:00Z refuted lighter SOL-USDT "$(sha_of "$IDX_NEW")" \
  "H-101 leaf=x track_a dataset_files_sha256=$(python3 -c 'import sys, hashlib; print(hashlib.sha256(b"seg_e.mmtick.zst 50\n").hexdigest())')" >> "$LEDGER"
digest --json --check-pre-reg H-101 "$(index_file tagged_moved "a/b/seg_e.mmtick.zst 50")" && rc=0 || rc=$?
check "digest gate: a ledger run's dataset_files_sha256 notes tag matches the same segments without its run dir" \
  test "$rc:$(jq -c '[.gate.pre_registration.prior_dataset_uses[] | .dataset_match]' "$T/digest.out")" = '3:["files"]'
cp "$T/ledger.bak" "$LEDGER"
printf '{"run_id": "half-written\n' >> "$LEDGER"
digest && rc=0 || rc=$?
check "digest: a malformed ledger line fails loudly (exit 1) with its line number" \
  bash -c "[[ $rc -eq 1 ]] && grep -q 'ledger.jsonl:4: not JSON' '$T/digest.err'"
sha_rcs=""
for bad_sha in 12345 '"abc"'; do
  cp "$T/ledger.bak" "$LEDGER"
  jq -nc --argjson sha "$bad_sha" '{run_id: "r", ts_utc: "2026-12-01T04:00:00Z", metrics_json: {dataset_index_sha256: $sha}}' >> "$LEDGER"
  digest --check-pre-reg H-101 "$IDX_NEW" && rc=0 || rc=$?
  grep -q 'ledger.jsonl:4: metrics_json.dataset_index_sha256 .* is not 12-64 lowercase hex' "$T/digest.err" && sha_rcs="$sha_rcs$rc"
done
check "digest: a non-string or short ledger dataset hash fails loudly instead of crashing or matching by prefix" \
  test "$sha_rcs" = 11
cp "$T/ledger.bak" "$LEDGER"
cp "$R/knowledge/hypotheses.md" "$T/hyp.bak"
# shellcheck disable=SC2016  # literal markdown backticks
printf '\n### H-104: Contradictory status\n- **Status:** `HYPOTHESIS`\n- **Status:** `REFUTED`\n' >> "$R/knowledge/hypotheses.md"
digest && rc=0 || rc=$?
check "digest: a hypothesis with two Status lines fails loudly instead of using the first" \
  bash -c "[[ $rc -eq 1 ]] && grep -q 'H-104 has a second Status line' '$T/digest.err'"
cp "$T/hyp.bak" "$R/knowledge/hypotheses.md"
cp "$R/knowledge/idea_tree.yaml" "$T/tree.bak"
printf '      - id: lead_lag.no_status\n        name: "x"\n' >> "$R/knowledge/idea_tree.yaml"
digest && rc=0 || rc=$?
check "digest: an idea-tree item without a status fails loudly instead of counting as active" \
  bash -c "[[ $rc -eq 1 ]] && grep -q 'item lead_lag.no_status has no status' '$T/digest.err'"
cp "$T/tree.bak" "$R/knowledge/idea_tree.yaml"
printf '      - lead_lag.bare_child\n' >> "$R/knowledge/idea_tree.yaml"
digest && rc=0 || rc=$?
check "digest: a list item under categories that is not '- id:' fails loudly instead of being skipped" \
  bash -c "[[ $rc -eq 1 ]] && grep -q \"list item under categories is not '- id: ...'\" '$T/digest.err'"
cp "$T/tree.bak" "$R/knowledge/idea_tree.yaml"

# A long history must still fit the cap, and a hard cut must say so.
BIG="$T/big"
mkdir -p "$BIG/knowledge"
cp "$R/knowledge/hypotheses.md" "$R/knowledge/idea_tree.yaml" "$BIG/knowledge/"
{ echo "# Refuted"; for i in $(seq 100 399); do printf '### R-%s: A long refuted idea title number %s\n' "$i" "$i"; done; } > "$BIG/knowledge/refuted.md"
(cd "$BIG" && git init -q && git_quiet add -A && git_quiet commit -m "$(printf 'x%.0s' $(seq 1 200))")
python3 "$DIGEST" --repo "$BIG" --experiments-dir "$BIG/experiments" > "$T/big.out" 2>/dev/null && rc=0 || rc=$?
check "digest: an oversized digest is cut to --max-bytes with an explicit truncation marker" \
  bash -c "[[ $rc -eq 0 && \$(wc -c < '$T/big.out' | tr -d ' ') -le 2048 ]] && tail -n 1 '$T/big.out' | grep -q '^\[digest truncated'"

# ================================================================================================
# track_a_cycle.sh
# ================================================================================================
cat > "$T/mm" <<EOF
#!/usr/bin/env bash
# fakes/mm plus the inspect field the holdout reads.
set -euo pipefail
if [[ "\${1:-}" == inspect && " \$* " != *" --help "* ]]; then
  "$HERE/fakes/mm" "\$@" | jq -c --argjson w "\${FAKE_MIN_WIRE_WALL_NS:-null}" '. + {min_wire_wall_ns: \$w}'
else
  exec "$HERE/fakes/mm" "\$@"
fi
EOF
chmod +x "$T/mm"
export FAKE_MM_LOG="$T/mm.log"
: > "$FAKE_MM_LOG"
TRACK_A="$R/scripts/loop/track_a_cycle.sh"
new_input() { # new_input <name>: a recording tree whose dataset hash (segment names + sizes) is new
  mkdir -p "$T/rec/$1/ticks/host"
  printf 'MMTICK01a' > "$T/rec/$1/ticks/host/seg_$1_000001.mmtick.zst"
  printf 'MMTICK01bb' > "$T/rec/$1/ticks/host/seg_$1_000002.mmtick.zst"
  echo "$T/rec/$1"
}
track_a() { # track_a <input> [extra args...]; verdict JSON -> $T/a.json
  local input="$1"; shift
  "$TRACK_A" --leaf lead_lag.multi_leader --hypothesis H-101 --input "$input" --venue lighter \
    --symbol BTC-USDT --mm-bin "$T/mm" "$@" > "$T/a.json" 2> "$T/a.err"
}
verdict() { jq -r '.verdict' "$T/a.json"; }

ledger_before="$(count_lines "$LEDGER")"
"$TRACK_A" --leaf lead_lag.multi_leader --hypothesis H-999 --input "$(new_input blocked)" --venue lighter \
  --symbol BTC-USDT --mm-bin "$T/mm" > "$T/a.json" 2> "$T/a.err" && rc=0 || rc=$?
check "track_a: an unregistered hypothesis is BLOCKED (exit 3) before mm runs or the ledger grows" \
  test "$rc:$(verdict):$(count_lines "$FAKE_MM_LOG"):$(count_lines "$LEDGER")" = "3:BLOCKED:0:$ledger_before"
"$TRACK_A" --leaf lead_lag.dead_end --hypothesis H-101 --input "$(new_input deadleaf)" --venue lighter \
  --symbol BTC-USDT --mm-bin "$T/mm" > "$T/a.json" 2> "$T/a.err" && rc=0 || rc=$?
check "track_a: a refuted idea-tree leaf is BLOCKED" \
  bash -c "[[ $rc -eq 3 && \$(jq -r '.reasons[0]' '$T/a.json') == *'lead_lag.dead_end is refuted'* ]]"

FAKE_MM_VERDICT=reject FAKE_MIN_WIRE_WALL_NS=$HOLDOUT_FROM_NS track_a "$(new_input reject)" && rc=0 || rc=$?
check "track_a: a REJECT is reported as REJECT with exit 0" test "$rc:$(verdict)" = "0:REJECT"
check "track_a: the verdict printed is the one kept in experiments/loops/<loop>/verdict.json" \
  bash -c "diff <(jq -S . '$T/a.json') <(jq -S . \"$R/experiments/loops/\$(jq -r .loop_id '$T/a.json')/verdict.json\") >/dev/null"

# The ledger is now modified (tracked), a hypothesis is being drafted and review notes sit untracked
# next to the code: none of them is code.
printf '\n<!-- H-104 draft -->\n' >> "$R/knowledge/hypotheses.md"
echo 'scratch' > "$R/knowledge/h104_scratch.txt"
echo 'notes' > "$R/review-notes.md"
FRESH_INPUT="$(new_input fresh)"
FAKE_MM_VERDICT=pass FAKE_MIN_WIRE_WALL_NS=$HOLDOUT_FROM_NS track_a "$FRESH_INPUT" --require-post-commit && rc=0 || rc=$?
check "track_a: PASS on a never-used dataset starting at the first whole second after the commit is PROMOTION_CANDIDATE" \
  test "$rc:$(verdict):$(jq -c '.holdout | [.post_commit, .commit_ts_ns, .holdout_from_ns, .code_dirty]' "$T/a.json"):$(jq .dataset.fresh "$T/a.json")" = \
    "0:PROMOTION_CANDIDATE:[true,$COMMIT_NS,$HOLDOUT_FROM_NS,false]:true"
check "track_a: the ledger entry is tagged with the hypothesis and leaf, and N counts every run" \
  bash -c "tail -n 1 '$LEDGER' | jq -e '.notes | startswith(\"H-101 leaf=lead_lag.multi_leader track_a\")' >/dev/null \
    && [[ \$(jq -c '.ledger_n | [.hypothesis, .venue_symbol]' '$T/a.json') == '[4,3]' ]]"
check "track_a: the gate's dataset hash matches the one the cycle froze" \
  test "$(jq -r '.dataset.index_sha256 == .dataset.cycle_index_sha256' "$T/a.json")" = true
check "track_a: only offline analysis subcommands ran (no trade, shadow or defi path)" \
  bash -c "! awk '{print \$1}' '$FAKE_MM_LOG' | grep -vxE 'inspect|profile|zoom|lead-lag|signal-mine|replay|ledger' >/dev/null"

FAKE_MM_VERDICT=pass FAKE_MIN_WIRE_WALL_NS=$HOLDOUT_FROM_NS track_a "$FRESH_INPUT" && rc=0 || rc=$?
check "track_a: re-running the same dataset for the same hypothesis is BLOCKED as re-tuning" \
  bash -c "[[ $rc -eq 3 && \$(jq -r .verdict '$T/a.json') == BLOCKED ]] && grep -q 're-tuning' '$T/a.json'"
# The same segments seen from one directory lower, with the run dirs gone (a ledger pulled into
# another checkout): only the ledger's notes tag can recognise them.
mv "$R/experiments/runs" "$T/runs.moved"
: > "$FAKE_MM_LOG"
FAKE_MM_VERDICT=pass FAKE_MIN_WIRE_WALL_NS=$HOLDOUT_FROM_NS track_a "$FRESH_INPUT/ticks" --require-post-commit && rc=0 || rc=$?
check "track_a: the same segments under another --input root are still BLOCKED as re-tuning, before mm runs" \
  bash -c "[[ $rc -eq 3 && \$(jq -r .verdict '$T/a.json') == BLOCKED && ! -s '$FAKE_MM_LOG' ]] \
    && [[ \$(jq -r '.gate.pre_registration.prior_dataset_uses[0].dataset_match' \"\$(jq -r .digest '$T/a.json')\") == files ]]"
mv "$T/runs.moved" "$R/experiments/runs"
FAKE_MM_VERDICT=pass FAKE_MIN_WIRE_WALL_NS=$HOLDOUT_FROM_NS track_a "$FRESH_INPUT" --exploratory && rc=0 || rc=$?
check "track_a: --exploratory on that dataset runs, but the PASS is not promotable" \
  bash -c "[[ $rc -eq 0 && \$(jq -r .verdict '$T/a.json') == PASS_NOT_PROMOTABLE ]] \
    && jq -e '.reasons | index(\"exploratory run\") != null' '$T/a.json' >/dev/null"

FAKE_MM_VERDICT=pass FAKE_MIN_WIRE_WALL_NS=$(( COMMIT_NS + 999999999 )) track_a "$(new_input in_commit_second)" --require-post-commit && rc=0 || rc=$?
check "track_a: --require-post-commit fails (exit 4) for data starting inside the commit's whole second" \
  test "$rc:$(verdict):$(jq -r '.holdout.post_commit' "$T/a.json")" = "4:HOLDOUT_FAIL:false"
FAKE_MM_VERDICT=pass FAKE_MIN_WIRE_WALL_NS=$(( COMMIT_NS - 1 )) track_a "$(new_input pre_commit)" && rc=0 || rc=$?
check "track_a: without --require-post-commit, a PASS on pre-commit data is PASS_NOT_PROMOTABLE (exit 0)" \
  test "$rc:$(verdict)" = "0:PASS_NOT_PROMOTABLE"

echo 'pub const EDGE_BPS: i64 = 5; // tuned' > "$R/crates/strategy/src/lib.rs"
: > "$FAKE_MM_LOG"
FAKE_MM_VERDICT=pass FAKE_MIN_WIRE_WALL_NS=$HOLDOUT_FROM_NS track_a "$(new_input dirty)" --require-post-commit && rc=0 || rc=$?
check "track_a: uncommitted code fails --require-post-commit (exit 4) before the cycle runs" \
  bash -c "[[ $rc -eq 4 && \$(jq -r .verdict '$T/a.json') == HOLDOUT_FAIL && ! -s '$FAKE_MM_LOG' ]] \
    && jq -r '.reasons[0]' '$T/a.json' | grep -q 'crates/strategy/src/lib.rs'"
FAKE_MM_VERDICT=pass FAKE_MIN_WIRE_WALL_NS=$HOLDOUT_FROM_NS track_a "$(new_input dirty_soft)" && rc=0 || rc=$?
check "track_a: uncommitted code makes a PASS not promotable even on post-commit data" \
  bash -c "[[ $rc -eq 0 && \$(jq -r .verdict '$T/a.json') == PASS_NOT_PROMOTABLE ]] \
    && [[ \$(jq -c '.holdout | [.post_commit, .code_dirty]' '$T/a.json') == '[null,true]' ]]"
git -C "$R" checkout -q -- crates/strategy/src/lib.rs
echo 'pub fn tuned_filter() {}' > "$R/crates/strategy/src/tuned_filter.rs"
: > "$FAKE_MM_LOG"
FAKE_MM_VERDICT=pass FAKE_MIN_WIRE_WALL_NS=$HOLDOUT_FROM_NS track_a "$(new_input untracked)" --require-post-commit && rc=0 || rc=$?
check "track_a: an untracked source file fails --require-post-commit (exit 4) before the cycle runs" \
  bash -c "[[ $rc -eq 4 && \$(jq -r .verdict '$T/a.json') == HOLDOUT_FAIL && ! -s '$FAKE_MM_LOG' ]] \
    && jq -r '.reasons[0]' '$T/a.json' | grep -q 'tuned_filter.rs'"
rm "$R/crates/strategy/src/tuned_filter.rs"

# --risk-config is tuned with the strategy: the holdout needs it committed in this repo.
echo 'max_daily_loss_usd: 40' > "$T/risk_outside.yaml"
: > "$FAKE_MM_LOG"
FAKE_MM_VERDICT=pass FAKE_MIN_WIRE_WALL_NS=$HOLDOUT_FROM_NS track_a "$(new_input risk_outside)" --require-post-commit \
  --risk-config "$T/risk_outside.yaml" && rc=0 || rc=$?
check "track_a: a --risk-config outside the repo fails --require-post-commit (exit 4) before the cycle runs" \
  bash -c "[[ $rc -eq 4 && \$(jq -r .verdict '$T/a.json') == HOLDOUT_FAIL && ! -s '$FAKE_MM_LOG' ]] \
    && jq -r '.reasons[0]' '$T/a.json' | grep -q 'outside'"
echo 'max_daily_loss_usd: 41' >> "$R/experiments/risk_tuned.yaml"
FAKE_MM_VERDICT=pass FAKE_MIN_WIRE_WALL_NS=$HOLDOUT_FROM_NS track_a "$(new_input risk_dirty)" --require-post-commit \
  --risk-config "$R/experiments/risk_tuned.yaml" && rc=0 || rc=$?
check "track_a: an edited --risk-config in a directory the code check skips fails --require-post-commit" \
  bash -c "[[ $rc -eq 4 ]] && jq -r '.reasons[0]' '$T/a.json' | grep -q 'experiments/risk_tuned.yaml has uncommitted changes'"
FAKE_MM_VERDICT=pass FAKE_MIN_WIRE_WALL_NS=$HOLDOUT_FROM_NS track_a "$(new_input risk_dirty_soft)" \
  --risk-config "$R/experiments/risk_tuned.yaml" && rc=0 || rc=$?
check "track_a: an uncommitted --risk-config makes a PASS on post-commit data not promotable" \
  test "$rc:$(verdict):$(jq -c '.holdout | [.post_commit, .risk_config.committed]' "$T/a.json")" = "0:PASS_NOT_PROMOTABLE:[null,false]"
git -C "$R" checkout -q -- experiments/risk_tuned.yaml
FAKE_MM_VERDICT=pass FAKE_MIN_WIRE_WALL_NS=$HOLDOUT_FROM_NS track_a "$(new_input risk_committed)" --require-post-commit \
  --risk-config "$R/config/risk.yaml" && rc=0 || rc=$?
check "track_a: a committed --risk-config keeps the run a PROMOTION_CANDIDATE" \
  test "$rc:$(verdict):$(jq -c '.holdout | [.post_commit, .risk_config.committed]' "$T/a.json")" = "0:PROMOTION_CANDIDATE:[true,true]"

track_a "$(new_input no_inspect)" --require-post-commit --steps replay-stress && rc=0 || rc=$?
check "track_a: --require-post-commit without the inspect step is refused before running" \
  bash -c "[[ $rc -eq 1 ]] && grep -q 'needs the inspect step' '$T/a.err'"
FAKE_MM_FAIL=signal-mine FAKE_MIN_WIRE_WALL_NS=$HOLDOUT_FROM_NS track_a "$(new_input error)" && rc=0 || rc=$?
check "track_a: a failed step makes the verdict ERROR (exit 1) with the step's reason" \
  bash -c "[[ $rc -eq 1 && \$(jq -r .verdict '$T/a.json') == ERROR ]] && jq -r '.reasons[0]' '$T/a.json' | grep -q 'step signal-mine failed'"

# ================================================================================================
# track_b_hygiene.sh (cargo double: metadata, clippy, test, bench with Criterion estimates)
# ================================================================================================
# Two crates with a bench target of the same name. Like Criterion, `bench` writes
# <id>/new/estimates.json under $CRITERION_HOME (default target/criterion) and refuses to compare
# against a baseline missing there.
{ printf '#!/usr/bin/env bash\nT=%q\n' "$T"; cat <<'EOF'
set -euo pipefail
echo "$*" >> "$T/cargo.log"
case "$1" in
  metadata)
    jq -nc --arg t "$T/target" '{target_directory: $t, packages: [
      {name: "mm-core", targets: [{name: "mm_core", kind: ["lib"]}, {name: "hotpath", kind: ["bench"]}]},
      {name: "mm-risk", targets: [{name: "mm_risk", kind: ["lib"]}, {name: "hotpath", kind: ["bench"]}]}]}' ;;
  clippy) [[ ",${FAKE_CARGO_FAIL:-}," != *",clippy,"* ]] || { echo "error: unused variable"; exit 101; } ;;
  test)
    if [[ -n "${FAKE_CARGO_HANG:-}" ]]; then
      ps -o pgid= -p $$ | tr -d ' ' > "$T/cargo_test.pgid"
      sleep 120
    fi
    [[ ",${FAKE_CARGO_FAIL:-}," != *",test,"* ]] || { echo "test result: FAILED. 1 failed"; exit 101; } ;;
  bench) # bench -p PKG --bench TARGET -- ... --baseline NAME
    home="${CRITERION_HOME:-$T/target/criterion}" baseline="${*: -1}"
    case "$3" in
      mm-core) ids="parse_fixed_e8/typical l2_book/apply_delta" ;;
      mm-risk) ids="risk_guard/check" ;;
    esac
    for id in $ids; do
      [[ -d "$home/$id/$baseline" ]] || { echo "Baseline '$baseline' must exist before comparison is allowed"; exit 101; }
      mkdir -p "$home/$id/new"
      case "$id" in
        parse_fixed_e8/typical) median="${FAKE_BENCH_NEW_NS:-100.0}" ;;
        l2_book/apply_delta) median=101.0 ;;
        *) median=100.0 ;;
      esac
      if [[ "$id" == parse_fixed_e8/typical && -n "${FAKE_BENCH_NEW_RAW:-}" ]]; then
        printf '%s\n' "$FAKE_BENCH_NEW_RAW" > "$home/$id/new/estimates.json"
      else
        printf '{"median": {"point_estimate": %s}}\n' "$median" > "$home/$id/new/estimates.json"
      fi
      # A filesystem clock too coarse to tell this write from the start of the pass.
      [[ -z "${FAKE_BENCH_OLD_MTIME:-}" ]] || touch -t 200001010000 "$home/$id/new/estimates.json"
    done ;;
esac
EOF
} > "$T/cargo"
chmod +x "$T/cargo"
# Baselines saved earlier with --save-baseline m009, plus a result an older bench run left behind:
# 5x slower and with a future mtime, so only reading this pass's own output keeps it out.
for b in parse_fixed_e8/typical l2_book/apply_delta risk_guard/check stale/old_fn; do
  mkdir -p "$T/target/criterion/$b/m009"
  echo '{"median": {"point_estimate": 100.0}}' > "$T/target/criterion/$b/m009/estimates.json"
done
mkdir -p "$T/target/criterion/stale/old_fn/new"
echo '{"median": {"point_estimate": 500.0}}' > "$T/target/criterion/stale/old_fn/new/estimates.json"
touch -t 203001010000 "$T/target/criterion/stale/old_fn/new/estimates.json"
TRACK_B="$R/scripts/loop/track_b_hygiene.sh"
track_b() { "$TRACK_B" --cargo "$T/cargo" "$@" > "$T/b.json" 2> "$T/b.err"; }
bench_logs() { jq -r '[.steps[] | select(.name | startswith("bench")) | .log] | map(sub(".*/"; "")) | join(" ")' "$T/b.json"; }

track_b --crates mm-core && rc=0 || rc=$?
check "track_b: clean clippy and tests give status OK (exit 0) scoped to the named crate" \
  bash -c "[[ $rc -eq 0 && \$(jq -r .status '$T/b.json') == OK ]] && grep -q '^clippy -p mm-core --all-targets -- -D warnings$' '$T/cargo.log'"
FAKE_CARGO_FAIL=clippy track_b && rc=0 || rc=$?
check "track_b: a clippy failure fails the pass but the tests still run and are reported" \
  test "$rc:$(jq -c '[.status, [.steps[] | [.name, .status]]]' "$T/b.json")" = '1:["FAIL",[["clippy","failed"],["test","ok"]]]'
track_b --crates mm-nope && rc=0 || rc=$?
check "track_b: an unknown --crates name is rejected before any step" \
  bash -c "[[ $rc -eq 1 ]] && grep -q \"'mm-nope' is not a workspace package\" '$T/b.err'"

FAKE_BENCH_NEW_NS=120.0 track_b --bench m009 --bench-threshold 15 && rc=0 || rc=$?
check "track_b: a bench median 20% slower than the baseline fails, a 1% drift does not" \
  test "$rc:$(jq -c '[.bench.regressions[] | [.target, .bench, .change_pct]]' "$T/b.json")" = '1:[["mm-core/hotpath","parse_fixed_e8/typical",20]]'
check "track_b: two crates' same-named bench targets each run, log and compare separately" \
  test "$(jq -c '[.bench.results[] | [.target, .bench, .change_pct]]' "$T/b.json") $(bench_logs)" = \
    '[["mm-core/hotpath","l2_book/apply_delta",1],["mm-core/hotpath","parse_fixed_e8/typical",20],["mm-risk/hotpath","risk_guard/check",0]] bench-mm-core-hotpath.log bench-mm-risk-hotpath.log'
check "track_b: a stale Criterion result left in target/criterion is never read as this pass's" \
  test "$(jq '[.bench.results[], .bench.errors[] | select(.bench == "stale/old_fn")] | length' "$T/b.json")" -eq 0
check "track_b: benches run per bench target with the named baseline" \
  grep -q '^bench -p mm-core --bench hotpath -- .*--baseline m009$' "$T/cargo.log"
FAKE_BENCH_NEW_NS=110.0 track_b --bench m009 && rc=0 || rc=$?
check "track_b: a regression within the threshold passes" test "$rc:$(jq -r .status "$T/b.json")" = "0:OK"
FAKE_BENCH_OLD_MTIME=1 FAKE_BENCH_NEW_NS=120.0 track_b --bench m009 --crates mm-core && rc=0 || rc=$?
check "track_b: a result whose mtime does not postdate the pass start is still compared" \
  test "$rc:$(jq -c '[.bench.regressions[] | .change_pct]' "$T/b.json")" = '1:[20]'
cp "$T/target/criterion/l2_book/apply_delta/m009/estimates.json" "$T/baseline.bak"
echo '{"median": {"point_estimate": 0}}' > "$T/target/criterion/l2_book/apply_delta/m009/estimates.json"
track_b --bench m009 --crates mm-core && rc=0 || rc=$?
check "track_b: a zero baseline median is a reported error in summary.json, not a jq abort" \
  test "$rc:$(jq -c '[.status, .bench.compared, [.bench.errors[] | [.bench, .error]]]' "$T/b.json")" = \
    '1:["FAIL",1,[["l2_book/apply_delta","baseline median is 0, not a positive number"]]]'
cp "$T/baseline.bak" "$T/target/criterion/l2_book/apply_delta/m009/estimates.json"
FAKE_BENCH_NEW_RAW='not json' track_b --bench m009 --crates mm-core && rc=0 || rc=$?
check "track_b: unreadable new estimates are a reported error and the summary is still written" \
  test "$rc:$(jq -c '[.status, [.bench.errors[] | .bench, (.error | startswith("unreadable estimates"))]]' "$T/b.json")" = \
    '1:["FAIL",["parse_fixed_e8/typical",true]]'
mv "$T/target/criterion/risk_guard/check/m009" "$T/m009.moved"
track_b --bench m009 --crates mm-risk && rc=0 || rc=$?
check "track_b: a bench target without the saved baseline fails the pass and says it wrote nothing" \
  bash -c "[[ $rc -eq 1 ]] && jq -e '.failures | index(\"step bench-mm-risk-hotpath failed (exit 101)\") != null
    and index(\"bench mm-risk/hotpath: wrote no Criterion estimates\") != null' '$T/b.json' >/dev/null"
mv "$T/m009.moved" "$T/target/criterion/risk_guard/check/m009"

FAKE_CARGO_HANG=1 track_b --step-timeout 2 --crates mm-risk && rc=0 || rc=$?
check "track_b: a step over its time cap is killed and reported as timeout" \
  test "$rc:$(jq -c '[.status, [.steps[] | select(.name == "test") | .status][0]]' "$T/b.json")" = '1:["FAIL","timeout"]'
# Ctrl-C reaches track_b's own process group, not the step's: track_b must stop the step's group.
# (Job control gives the background track_b default signal handling, as in a terminal.)
for sig in INT TERM; do
  rm -f "$T/cargo_test.pgid"
  set -m
  FAKE_CARGO_HANG=1 "$TRACK_B" --cargo "$T/cargo" --crates mm-risk > "$T/b.json" 2> "$T/b.err" &
  tb_pid=$!
  set +m
  waited=0
  until [[ -s "$T/cargo_test.pgid" ]] || (( waited >= 100 )); do sleep 0.1; waited=$((waited + 1)); done
  step_pgid="$(cat "$T/cargo_test.pgid" 2>/dev/null || echo none)"
  kill -"$sig" "$tb_pid"
  wait "$tb_pid" && rc=0 || rc=$?
  orphans=yes waited=0
  while (( waited < 50 )); do
    kill -0 -- "-$step_pgid" 2>/dev/null || { orphans=no; break; }
    sleep 0.1; waited=$((waited + 1))
  done
  [[ "$step_pgid" == none ]] || kill -KILL -- "-$step_pgid" 2>/dev/null || true
  expected_rc=130; [[ "$sig" == TERM ]] && expected_rc=143
  step_seen=yes; [[ "$step_pgid" =~ ^[0-9]+$ ]] || step_seen=no
  check "track_b: SIG$sig stops the running step's whole process group (no orphaned cargo) and exits $expected_rc" \
    test "$step_seen:$rc:$orphans" = "yes:$expected_rc:no"
done

# ================================================================================================
# triage_mistakes.py
# ================================================================================================
TR="$T/triage"
mkdir -p "$TR/experiments" "$TR/.claude/skills" "$TR/logs/a" "$TR/logs/b"
# The real project skills, so their descriptions are what the triage maps clusters to.
cp -R "$REPO/.claude/skills/." "$TR/.claude/skills/"
# A fixture skill whose description names its topic (benches) and whose body names a path it does
# not cover (crates/ingest): coverage comes from the description, never from paths in the body.
mkdir -p "$TR/.claude/skills/demo-bench"
printf '%s\n' '---' 'name: demo-bench' 'description: Use when changing Criterion benches or their saved baselines.' \
  '---' 'Bench code under crates/ingest/benches/ follows these rules.' > "$TR/.claude/skills/demo-bench/SKILL.md"
commit_file() { # commit_file <message> <path> <content> [more paths...]
  local message="$1" path="$2" content="$3"
  shift 3
  for path in "$path" "$@"; do
    mkdir -p "$(dirname "$TR/$path")"
    printf '%s\n' "$content" >> "$TR/$path"
  done
  (cd "$TR" && git_quiet add -A && git_quiet commit -m "$message")
}
(cd "$TR" && git init -q)
commit_file "base" README.md "base"
commit_file "ingest: fix review findings in parser" crates/ingest/tests/parser.rs "#[test] fn gap() {}"
mkdir -p "$TR/crates/ingest/src" && printf 'fn b() {}\n#[test]\nfn inline() {}\n' > "$TR/crates/ingest/src/b.rs"
(cd "$TR" && git_quiet add -A && git_quiet commit -m "Fix Review 2 findings in ingest dedup")
commit_file "scripts: fix review finding in sync" scripts/sync.sh "echo a"
commit_file "Fix cross-model review findings in probe script" scripts/probe.sh "echo b"
commit_file "execution: fix review findings in cancel path" crates/execution/src/cancel.rs "fn c() {}" crates/risk/src/guard.rs
commit_file "risk: fix review finding in the loss latch" crates/risk/src/latch.rs "fn l() {}" crates/execution/src/fill.rs
commit_file "probe: fix one review finding" crates/probe/src/race.rs "fn r() {}"
commit_file "bench: fix review findings in the latency bench" crates/benchkit/src/bench.rs "fn b1() {}"
commit_file "bench: fix review finding in bench baselines" crates/benchkit/src/bench.rs "fn b2() {}"
commit_file "ingest: new venue adapter" crates/ingest/src/c.rs "fn c() {}"
# Feature commits that only mention review: not review fixes, so their missing tests count nowhere.
commit_file "ingest: make the depth parser reviewable" crates/ingest/src/d.rs "fn d() {}"
(cd "$TR" && mkdir -p crates/ingest/src && echo 'fn e() {}' > crates/ingest/src/e.rs && git_quiet add -A \
  && git_quiet commit -m "ingest: cap snapshot depth" -m "Split out so the review stays small.")
commit_file "docs: fix review findings in docs" docs/a.md "text"
commit_file "docs: more review findings" docs/b.md "text"
recent="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
tr_entry() { # tr_entry <run_id> <verdict> <failed step or -> <warning or -> <venue>
  jq -nc --arg id "$1" --arg ts "$recent" --arg v "$2" --arg step "$3" --arg warn "$4" --arg venue "$5" \
    '{run_id: $id, ts_utc: $ts, verdict: $v, venue: $venue, symbol: "BTC-USDT", notes: "H-101 x",
      metrics_json: {steps: ({inspect: "ok"} + (if $step == "-" then {} else {($step): "failed"} end)),
                     verdict_reasons: ["step \($step) failed (exit 2): insufficient samples"],
                     warnings: (if $warn == "-" then [] else [$warn] end),
                     metrics: {replay_stress: {strategy: "lead-lag-maker"}}}}'
}
{
  tr_entry inv-1 invalid signal-mine - lighter
  tr_entry inv-2 invalid signal-mine "signal-mine report lacks .verdict.x" lighter
  tr_entry inv-3 invalid zoom "signal-mine report lacks .verdict.x" lighter
  tr_entry ref-1 refuted - - gate-futures
  tr_entry ref-2 refuted - - gate-futures
  jq -nc '{run_id: "old", ts_utc: "2020-01-01T00:00:00Z", verdict: "invalid", metrics_json: {steps: {zoom: "failed"}}}'
} > "$TR/experiments/ledger.jsonl"
tool_error() { # tool_error <ts> <text>: a failed Claude Code tool result
  jq -nc --arg ts "$1" --arg text "$2" \
    '{type: "user", timestamp: $ts, cwd: "/work/rust_crypto_mm",
      message: {content: [{type: "tool_result", is_error: true, content: $text}]}}'
}
cc_bash() { # cc_bash <ts> <id> <command> <result text>: a Claude Code Bash call and its failed result
  jq -nc --arg ts "$1" --arg id "$2" --arg cmd "$3" \
    '{type: "assistant", timestamp: $ts, cwd: "/work/rust_crypto_mm",
      message: {content: [{type: "tool_use", id: $id, name: "Bash", input: {command: $cmd}}]}}'
  jq -nc --arg ts "$1" --arg id "$2" --arg text "$4" \
    '{type: "user", timestamp: $ts, cwd: "/work/rust_crypto_mm",
      message: {content: [{type: "tool_result", tool_use_id: $id, is_error: true, content: $text}]}}'
}
tool_error "$recent" $'Exit code 2\nerror: unknown flag --sinc at /Users/a/repo/scripts/sync.sh line 12' > "$TR/logs/a/s1.jsonl"
tool_error "$recent" 'Exit code 1' >> "$TR/logs/a/s1.jsonl"
tool_error "$recent" $'Exit code 2\nerror: unknown flag --sinc at /tmp/wt/scripts/sync.sh line 99' > "$TR/logs/b/s2.jsonl"
tool_error "$recent" $'Exit code 2\nerror: unknown flag --sinc at /tmp/wt/scripts/sync.sh line 7' >> "$TR/logs/b/s2.jsonl"
tool_error "$recent" 'error: only once' >> "$TR/logs/b/s2.jsonl"
# Two different Python exceptions share only the traceback header: not one mistake.
tool_error "$recent" $'Traceback (most recent call last):\n  File "a.py", line 3\nKeyError: \'venue\'' >> "$TR/logs/a/s1.jsonl"
tool_error "$recent" $'Traceback (most recent call last):\n  File "b.py", line 9\nValueError: bad symbol' >> "$TR/logs/b/s2.jsonl"
# A transcript last written before the window is skipped unread, whatever its records claim.
tool_error "$recent" $'Exit code 2\nerror: unknown flag --sinc at /old/scripts/sync.sh line 1' > "$TR/logs/b/s0_old.jsonl"
touch -t 202001010000 "$TR/logs/b/s0_old.jsonl"
# Output that is only a number says nothing about what failed (grep -c with no match prints 0 and
# exits 1): it is counted, never grouped, so unrelated commands never share one "N" group.
cc_bash "$recent" t1 "cd /repo && grep -c TODO src/a.rs" $'Exit code 1\n0' >> "$TR/logs/a/s1.jsonl"
cc_bash "$recent" t2 "grep -c FIXME src/b.rs" $'Exit code 1\n0' >> "$TR/logs/b/s2.jsonl"
cc_bash "$recent" t3 "python3 count.py" $'Exit code 1\n42' >> "$TR/logs/b/s2.jsonl"
# The same wordless failure in a third session is still only counted.
cc_bash "$recent" t4 'grep -cE "foo|bar; baz" src/d.rs' $'Exit code 1\n0' > "$TR/logs/a/s3.jsonl"
tool_error "$recent" $'Exit code 1\n7' >> "$TR/logs/a/s1.jsonl"
# The key is the line that names the failure, not progress printed before it or a source line a
# SyntaxError echoes.
tool_error "$recent" $'Exit code 101\n   Compiling mm-core v0.2.0 (/a/crates/core)\nwarning: unused import\nerror[E0425]: cannot find value `x` in this scope' >> "$TR/logs/a/s1.jsonl"
tool_error "$recent" $'Exit code 101\n   Compiling mm-risk v0.2.0 (/b/crates/risk)\nerror[E0425]: cannot find value `x` in this scope' >> "$TR/logs/b/s2.jsonl"
tool_error "$recent" $'Exit code 1\n  File "<string>", line 6\n    print(v.get("error"))\n          ^\nSyntaxError: unexpected character after line continuation character' >> "$TR/logs/a/s1.jsonl"
tool_error "$recent" $'Exit code 1\n  File "<string>", line 2\n    x = \\\nSyntaxError: unexpected character after line continuation character' >> "$TR/logs/b/s2.jsonl"
# A failing cargo test keys on its panic, not on the "failures:" headings around it.
cargo_fail=$'Exit code 101\nrunning 2 tests\ntest tests::quotes ... ok\ntest tests::fills ... FAILED\n\nfailures:\n\n---- tests::fills stdout ----\nthread \'tests::fills\' panicked at crates/replay/src/sim.rs:812:9:\nassertion failed: fills == 1\n\nfailures:\n    tests::fills\n\ntest result: FAILED. 1 passed; 1 failed'
tool_error "$recent" "$cargo_fail" >> "$TR/logs/a/s1.jsonl"
tool_error "$recent" "${cargo_fail/812:9/815:13}" >> "$TR/logs/b/s2.jsonl"

# Antigravity/T3 transcripts: <brain>/<session>/.system_generated/logs/transcript.jsonl. A planner
# step's tool_calls are answered in order by the following GENERIC model steps.
AG="$TR/logs/brain"
agy_dir() { mkdir -p "$AG/$1/.system_generated/logs" && printf '%s' "$AG/$1/.system_generated/logs"; }
agy_user() { jq -nc --arg ts "$1" --arg c "$2" \
  '{step_index: 0, source: "USER_EXPLICIT", type: "USER_INPUT", status: "DONE", created_at: $ts, content: $c}'; }
agy_plan() { # agy_plan <ts> <tool> <command line or ->
  jq -nc --arg ts "$1" --arg tool "$2" --arg cmd "$3" \
    '{step_index: 1, source: "MODEL", type: "PLANNER_RESPONSE", status: "DONE", created_at: $ts,
      tool_calls: [{name: $tool, args: (if $cmd == "-" then {} else {CommandLine: ($cmd | tojson)} end)}]}'
}
agy_result() { # agy_result <ts> <status> <content> [error]
  jq -nc --arg ts "$1" --arg st "$2" --arg c "$3" --arg err "${4:-}" \
    '{step_index: 2, source: "MODEL", type: "GENERIC", status: $st, created_at: $ts, content: $c}
     + (if $err == "" then {} else {error: $err} end)'
}
A1="$(agy_dir sess-1)" A2="$(agy_dir sess-2)" A3="$(agy_dir other-project)"
agy_read_log=$'Created At: x\nCompleted At: y\nContents of steps/12/output.txt:\nCommand exited with code 1.\n\nCommand output:\nerror: from an old log being read\n'
agy_two_calls_one_result() { # two tool calls answered by one step: which tool failed is unknown
  jq -nc --arg ts "$recent" '{step_index: 5, source: "MODEL", type: "PLANNER_RESPONSE", status: "DONE", created_at: $ts,
    tool_calls: [{name: "read_file", args: {}}, {name: "edit_file", args: {}}]}'
  agy_result "$recent" ERROR 'Encountered error in step execution' 'target content not found'
}
{
  agy_user "$recent" "work in rust_crypto_mm"
  agy_plan "$recent" run_command "scripts/sync.sh --sinc"
  agy_result "$recent" DONE $'Created At: x\nCompleted At: y\nCommand exited with code 2.\n\nCommand output:\nerror: unknown flag --sinc at /Users/b/wt/scripts/sync.sh line 3\n'
  agy_plan "$recent" run_command "git status"
  agy_result "$recent" DONE $'Created At: x\nCommand exited with code 0.\n\nCommand output:\nerror: printed by a command that passed\n'
  agy_plan "$recent" delegate_task -
  agy_result "$recent" INVALID 'Error invalid tool call: unknown tool' 'unknown tool: "delegate_task"'
  jq -nc --arg ts "$recent" '{step_index: 9, source: "SYSTEM", type: "ERROR_MESSAGE", status: "DONE", created_at: $ts,
    error: "API error (attempt 1): stream reading error"}'
  # A provider error from before the window, in a session still being written: not counted.
  jq -nc '{step_index: 10, source: "SYSTEM", type: "ERROR_MESSAGE", status: "DONE", created_at: "2020-01-01T00:00:00Z",
    error: "API error (attempt 1): old"}'
  # A file being read that contains an exit line is output, not this step failing.
  agy_plan "$recent" read_file -
  agy_result "$recent" DONE "$agy_read_log"
  agy_plan "$recent" read_file -
  agy_result "$recent" ERROR 'Encountered error in step execution: file does not exist' 'file does not exist'
  agy_two_calls_one_result
} > "$A1/transcript.jsonl"
# Antigravity writes the same steps again to transcript_full.jsonl and byte-split chunks/: one
# session, read once.
cp "$A1/transcript.jsonl" "$A1/transcript_full.jsonl"
mkdir -p "$A1/chunks/transcript" && head -c 300 "$A1/transcript.jsonl" > "$A1/chunks/transcript/00000000.jsonl"
{
  agy_user "$recent" "work in rust_crypto_mm"
  agy_plan "$recent" delegate_task -
  agy_result "$recent" INVALID 'Error invalid tool call: unknown tool' 'unknown tool: "delegate_task"'
  agy_plan "$recent" run_command "grep -c TODO src/c.rs"
  agy_result "$recent" DONE $'Created At: x\nCommand exited with code 1.\n\nCommand output:\n0\n'
  agy_plan "$recent" read_file -
  agy_result "$recent" DONE "$agy_read_log"
  agy_plan "$recent" read_file -
  agy_result "$recent" ERROR 'Encountered error in step execution: file does not exist' 'file does not exist'
  agy_two_calls_one_result
} > "$A2/transcript.jsonl"
# Another project's session in the same brain dir: --session-filter leaves it unread.
{
  agy_user "$recent" "work in another repo"
  agy_plan "$recent" delegate_task -
  agy_result "$recent" INVALID 'Error invalid tool call: unknown tool' 'unknown tool: "delegate_task"'
} > "$A3/transcript.jsonl"

sha256_lines() { if command -v sha256sum >/dev/null 2>&1; then sha256sum "$@"; else shasum -a 256 "$@"; fi; }
skills_tree() { (cd "$TR/.claude" && find . -type f | LC_ALL=C sort | while IFS= read -r f; do sha256_lines "$f"; done | sha256_lines); }
skills_before="$(skills_tree)"
triage() { python3 "$TR/../repo/scripts/loop/triage_mistakes.py" --repo "$TR" "$@" > "$T/t.out" 2> "$T/t.err"; }
triage --json --logs-dir "$TR/logs" --session-filter rust_crypto_mm && rc=0 || rc=$?
check "triage: exits 0 and reports only groups with >= 2 independent occurrences" \
  test "$rc:$(jq '[.recurring[] | select(.occurrences < 2)] | length' "$T/t.out")" = "0:0"
check "triage: review fixes cluster by code area; docs and one-off areas are not clusters" \
  test "$(jq -c '[.recurring[] | select(.source == "git") | .key] | sort' "$T/t.out")" = \
    '["crates/benchkit","crates/execution","crates/ingest","crates/risk","scripts"]'
check "triage: fixes that came with tests (test dir or inline #[test]) route to judgment, untested ones to mechanical" \
  test "$(jq -c '[.recurring[] | select(.source == "git") | [.key, .route]] | sort' "$T/t.out")" = \
    '[["crates/benchkit","mechanical"],["crates/execution","mechanical"],["crates/ingest","judgment"],["crates/risk","mechanical"],["scripts","mechanical"]]'
check "triage: only commit subjects that name a review fix count; 'reviewable' or a body mention does not" \
  test "$(jq -c '[.sources.git.review_fix_commits, ([.recurring[] | select(.key == "crates/ingest") | .occurrences][0])]' "$T/t.out")" = '[11,2]'
check "triage: each cluster lists the skills whose description names its topic, not skills that only mention its path" \
  test "$(jq -c '[.recurring[] | select(.source == "git") | [.key, .skills]] | sort' "$T/t.out")" = \
    '[["crates/benchkit",["demo-bench"]],["crates/execution",["mm-live-exec-and-loss-cap-contract"]],["crates/ingest",["mm-fail-closed-streaming-and-time"]],["crates/risk",["mm-live-exec-and-loss-cap-contract"]],["scripts",["mm-infra-scripts-and-worker-sync"]]]'
check "triage: a skill match carries the description words it shares with the area" \
  test "$(jq -c '[.recurring[] | select(.key == "crates/benchkit") | .skill_matches][0]' "$T/t.out")" = '{"demo-bench":["benches"]}'
check "triage: invalid runs cluster by failing step and repeated report warnings by text, both mechanical" \
  test "$(jq -c '[.recurring[] | select(.source == "ledger" and .route == "mechanical") | [.key, .occurrences]] | sort' "$T/t.out")" = \
    '[["invalid: failed step(s) signal-mine",2],["warning: signal-mine report lacks .verdict.x",2]]'
check "triage: repeated refuted runs route to research (kill rule), not to code or skills" \
  test "$(jq -c '[.recurring[] | select(.route == "research") | .key] | sort' "$T/t.out")" = \
    '["refuted: H-101","refuted: lead-lag-maker","refuted: lead-lag-maker gate-futures/BTC-USDT"]'
# shellcheck disable=SC2016  # literal backticks in the expected keys
check "triage: one tool error clusters across Claude Code and Antigravity sessions despite paths, line numbers and progress output before it; different tracebacks do not" \
  test "$(jq -c '[.recurring[] | select(.source == "logs") | [.key, .occurrences]] | sort' "$T/t.out")" = \
    '[["SyntaxError: unexpected character after line continuation character",2],["delegate_task: unknown tool: \"delegate_task\"",2],["error: unknown flag --sinc at …/sync.sh line N",3],["error[EN]: cannot find value `x` in this scope",2],["read_file: file does not exist",2],["target content not found",2],["thread '\''tests::fills'\'' panicked at …/sim.rs:N:N: assertion failed: fills == N",2]]'
check "triage: output that is only a number never forms its own group (was: unrelated outputs collapsed into one group 'N')" \
  test "$(jq '[.recurring[] | select(.source == "logs") | .key | select(test("[A-Za-z]") | not)] | length' "$T/t.out")" -eq 0
check "triage: a non-shell tool's error carries the tool it answered; when calls and results do not line up, no tool is guessed" \
  test "$(jq -c '[.recurring[] | select(.key | test("file does not exist|target content")) | [.key, (.evidence | map(.session) | sort)]] | sort' "$T/t.out")" = \
    '[["read_file: file does not exist",["sess-1 (antigravity)","sess-2 (antigravity)"]],["target content not found",["sess-1 (antigravity)","sess-2 (antigravity)"]]]'
check "triage: errors whose output has no words are counted, never clustered; provider API errors are only counted" \
  test "$(jq -c '.sources.logs | [.errors, .errors_without_output, .provider_errors]' "$T/t.out")" = '[26,7,1]'
check "triage: an Antigravity command that exited 0, or a file read that contains an exit line, is not an error" \
  test "$(jq '[.recurring[] | select(.key | test("passed|old log"))] | length' "$T/t.out")" -eq 0
check "triage: one session per transcript (transcript_full.jsonl and chunks/ skipped), other projects filtered, stale transcripts unread" \
  test "$(jq -c '.sources.logs | [.files, .duplicate_transcripts_skipped, .files_filtered_out, .files_before_window]' "$T/t.out")" = '[5,2,1,1]'
triage --json --logs-dir "$TR/logs" && rc=0 || rc=$?
check "triage: without --session-filter every project's sessions count" \
  test "$(jq -c '[.recurring[] | select(.key == "delegate_task: unknown tool: \"delegate_task\"") | .occurrences][0]' "$T/t.out")" = 3
triage --json --logs-dir "$TR/logs" --session-filter rust_crypto_mm --min-occurrences 5 && rc=0 || rc=$?
check "triage: --min-occurrences raises the recurrence bar" test "$(jq '.recurring | length' "$T/t.out")" -eq 0
triage --logs-dir "$TR/logs" && rc=0 || rc=$?
check "triage: the markdown brief separates mechanical fixes, judgment rules and research actions, and names covering skills" \
  bash -c "grep -q '^## Mechanical fixes' '$T/t.out' && grep -q '^## Judgment rules (project skill candidates): 1' '$T/t.out' \
    && grep -q '^## Research actions' '$T/t.out' && grep -q 'skills whose description covers this area: demo-bench (benches)' '$T/t.out'"
triage --out "$TR/.claude/skills/demo/triage.md" && rc=0 || rc=$?
check "triage: --out inside .claude/skills is refused" \
  bash -c "[[ $rc -eq 2 && ! -e '$TR/.claude/skills/demo/triage.md' ]] && grep -q 'skills change only by reviewed edits' '$T/t.err'"
check "triage: no run changed any skill file" test "$(skills_tree)" = "$skills_before"
(cd "$A1" && python3 "$TR/../repo/scripts/loop/triage_mistakes.py" --repo "$TR" --json --logs-dir . > "$T/t.out" 2> "$T/t.err") \
  && rc=0 || rc=$?
check "triage: a relative --logs-dir inside an Antigravity session still reads one transcript" \
  test "$rc:$(jq -c '.sources.logs | [.files, .duplicate_transcripts_skipped]' "$T/t.out")" = '0:[1,2]'
mkdir -p "$TR/.claude/skills/demo-block"
printf '%s\n' '---' 'name: demo-block' 'description: >' '  Use when wrapping a description.' '---' > "$TR/.claude/skills/demo-block/SKILL.md"
triage --json && rc=0 || rc=$?
check "triage: a skill whose description is a YAML block scalar fails loudly instead of matching nothing" \
  bash -c "[[ $rc -eq 1 ]] && grep -q 'needs a one-line description' '$T/t.err'"
rm "$TR/.claude/skills/demo-block/SKILL.md" && rmdir "$TR/.claude/skills/demo-block"

# ================================================================================================
# Project skills: valid frontmatter, short, and mirrored for Codex/Antigravity via .agents/skills
# ================================================================================================
skill_count=0
for skill_md in "$REPO"/.claude/skills/*/SKILL.md; do
  [[ -f "$skill_md" ]] || continue
  skill_count=$((skill_count + 1))
  dir="$(dirname "$skill_md")"
  name="$(basename "$dir")"
  if command -v ruby >/dev/null 2>&1; then
    ruby -ryaml -rjson -e 'm = File.read(ARGV[0]).match(/\A---\n(.*?)\n---\n/m) or abort "no frontmatter"
      puts JSON.dump(YAML.safe_load(m[1]))' "$skill_md" > "$T/fm.json" 2> "$T/yaml.err" || echo null > "$T/fm.json"
    check "skill $name: frontmatter is YAML with exactly name and description" \
      jq_true 'type == "object" and (keys == ["description","name"])' "$T/fm.json"
    # shellcheck disable=SC2016  # $n is a jq variable
    check "skill $name: name matches its directory; description is 1..1024 chars without angle brackets" \
      jq_true --arg n "$name" '.name == $n and ($n | test("^[a-z0-9]+(-[a-z0-9]+)*$"))
        and (.description | type == "string" and length > 0 and length <= 1024 and (test("[<>]") | not))' "$T/fm.json"
    # Two sentences at most, so the description says when to load the skill and nothing else.
    check "skill $name: description is at most two sentences" \
      jq_true '[.description | scan("[.!?](?:\\s|$)")] | length <= 2' "$T/fm.json"
  else
    printf 'SKIP   skill %s frontmatter YAML checks (ruby not found)\n' "$name"
  fi
  check "skill $name: under 80 lines" test "$(wc -l < "$skill_md" | tr -d ' ')" -lt 80
  link="$REPO/.agents/skills/$name"
  check "skill $name: .agents/skills/$name is a relative symlink to the same directory" \
    bash -c "[[ -L '$link' && \$(readlink '$link') != /* && \$(cd '$link' && pwd -P) == \$(cd '$dir' && pwd -P) ]]"
done
check "skills: the six repo skills exist" test "$skill_count" -ge 6
dangling=0
for link in "$REPO"/.agents/skills/*; do
  [[ -e "$link/SKILL.md" ]] || dangling=$((dangling + 1))
done
check "skills: every .agents/skills entry resolves to a SKILL.md" test "$dangling" -eq 0

printf '\n%d passed, %d failed\n' "$passed" "$failed"
(( failed == 0 ))
