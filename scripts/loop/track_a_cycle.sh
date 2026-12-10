#!/usr/bin/env bash
# Track A: one bounded research cycle for one knowledge/idea_tree.yaml leaf and one pre-registered
# hypothesis (docs/agent_research_loop.md section 4):
#   context gate (context_digest.py) -> scripts/run_research_cycle.sh -> dataset, holdout and
#   ledger-N checks -> one verdict JSON on stdout and in experiments/loops/.
# Offline only: it runs analysis subcommands through run_research_cycle.sh and places no orders.
#
# Verdicts (exit code):
#   BLOCKED              the gate refused before any compute: hypothesis not pre-registered or not
#                        active, leaf not active, or the same segments were already used (3)
#   ERROR                the cycle was ERROR, or a check could not be established (1)
#   HOLDOUT_FAIL         --require-post-commit and the data does not start after the run's commit,
#                        or code or the --risk-config is not committed (checked before the run) (4)
#   REJECT | UNGATED     the cycle's verdict (0)
#   PASS_NOT_PROMOTABLE  PASS, but exploratory, a reused dataset, or no post-commit holdout (0)
#   PROMOTION_CANDIDATE  PASS on never-used segments recorded after a clean commit: eligible for
#                        adversarial review and shadow, never for live without sign-off (0)
# A cycle whose --post failed keeps its verdict and exits 1.
set -euo pipefail

# shellcheck disable=SC2034  # read by mm_log in lib/common.sh
MM_SCRIPT_NAME="track_a"
# shellcheck source-path=SCRIPTDIR source=../lib/common.sh
source "$(dirname "${BASH_SOURCE[0]}")/../lib/common.sh"
LOOP_DIR_SCRIPTS="$MM_SCRIPTS_DIR/loop"

usage() {
  cat <<EOF
Usage: scripts/loop/track_a_cycle.sh --leaf ID --hypothesis H-XXX --input DIR --venue VENUE --symbol SYMBOL [options]

Options:
  --leaf ID               Active leaf of knowledge/idea_tree.yaml this cycle mines
  --hypothesis H-XXX      Pre-registered hypothesis (knowledge/hypotheses.md); tagged into the ledger notes
  --input DIR             Recording tree for run_research_cycle.sh (one host's subtree)
  --venue VENUE           Target venue (e.g. gate-futures)
  --symbol SYMBOL         Canonical symbol (e.g. BTC-USDT)
  --strategy NAME         Replay strategy (default: run_research_cycle.sh's)
  --steps CSV             run_research_cycle.sh --steps (inspect is needed for the holdout check)
  --jobs N                run_research_cycle.sh --jobs
  --risk-config PATH      run_research_cycle.sh --risk-config (a holdout needs it committed in this repo)
  --notes TEXT            Extra ledger notes
  --require-post-commit   Fail (HOLDOUT_FAIL) unless the data starts after the run's commit
  --exploratory           Allow a dataset already used for this hypothesis or venue/symbol;
                          the result is never promotable
  --sync                  Run scripts/sync_from_r2.sh before freezing the dataset
  --post                  run_research_cycle.sh --post
  --mm-bin PATH           mm binary passed to run_research_cycle.sh
  -h, --help              Show this help
EOF
}

LEAF="" HYPOTHESIS="" INPUT="" VENUE="" SYMBOL="" STRATEGY="" STEPS_CSV="" JOBS="" RISK_CONFIG=""
NOTES="" MM_BIN_ARG="" REQUIRE_POST_COMMIT=0 EXPLORATORY=0 DO_SYNC=0 DO_POST=0
while (( $# > 0 )); do
  case "$1" in
    --leaf) LEAF="${2:?--leaf needs a value}"; shift 2 ;;
    --hypothesis) HYPOTHESIS="${2:?--hypothesis needs a value}"; shift 2 ;;
    --input) INPUT="${2:?--input needs a value}"; shift 2 ;;
    --venue) VENUE="${2:?--venue needs a value}"; shift 2 ;;
    --symbol) SYMBOL="${2:?--symbol needs a value}"; shift 2 ;;
    --strategy) STRATEGY="${2:?--strategy needs a value}"; shift 2 ;;
    --steps) STEPS_CSV="${2:?--steps needs a value}"; shift 2 ;;
    --jobs) JOBS="${2:?--jobs needs a value}"; shift 2 ;;
    --risk-config) RISK_CONFIG="${2:?--risk-config needs a value}"; shift 2 ;;
    --notes) NOTES="${2:?--notes needs a value}"; shift 2 ;;
    --mm-bin) MM_BIN_ARG="${2:?--mm-bin needs a value}"; shift 2 ;;
    --require-post-commit) REQUIRE_POST_COMMIT=1; shift ;;
    --exploratory) EXPLORATORY=1; shift ;;
    --sync) DO_SYNC=1; shift ;;
    --post) DO_POST=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) usage >&2; mm_die "unknown argument: $1" ;;
  esac
done

# --- Validate before any work ------------------------------------------------------------------
for required in LEAF HYPOTHESIS INPUT VENUE SYMBOL; do
  [[ -n "${!required}" ]] || mm_die "--$(tr '[:upper:]' '[:lower:]' <<< "$required") is required"
done
[[ "$HYPOTHESIS" =~ ^H-[0-9]{3,}$ ]] || mm_die "--hypothesis must look like H-042 (got '$HYPOTHESIS')"
for value in "$LEAF" "$VENUE" "$SYMBOL" "$STRATEGY"; do
  [[ -z "$value" ]] || mm_is_token "$value" || mm_die "'$value' contains unsupported characters"
done
if (( REQUIRE_POST_COMMIT == 1 )) && [[ -n "$STEPS_CSV" && ",$STEPS_CSV," != *",inspect,"* ]]; then
  mm_die "--require-post-commit needs the inspect step (it reports min_wire_wall_ns)"
fi
[[ -z "$RISK_CONFIG" || -f "$RISK_CONFIG" ]] || mm_die "--risk-config $RISK_CONFIG is not a file"
mm_require_cmd python3 jq git find

EXPERIMENTS_DIR="${MM_EXPERIMENTS_DIR:-$MM_REPO_ROOT/experiments}"
LOOP_ID="track_a-$(mm_utc_stamp)-$(mm_random_hex 3)"
WORK_DIR="$EXPERIMENTS_DIR/loops/$LOOP_ID"
mkdir -p "$WORK_DIR"
VERDICT_FILE="$WORK_DIR/verdict.json"
DIGEST_JSON="$WORK_DIR/digest.json"
INDEX_FILE="$WORK_DIR/dataset_index.txt"

# emit <verdict> <exit-code> [reason...]: writes the verdict JSON (from the state gathered so far)
# to stdout and $WORK_DIR/verdict.json, then exits. Every exit after argument checks goes through it.
CYCLE_JSON="null" DATASET_JSON="null" HOLDOUT_JSON="null" LEDGER_N_JSON="null"
emit() {
  local verdict="$1" code="$2"
  shift 2
  local reasons_json
  reasons_json="$(printf '%s\n' ${@+"$@"} | jq -R . | jq -sc 'map(select(. != ""))')"
  jq -n --arg loop_id "$LOOP_ID" --arg ts "$(date -u +%Y-%m-%dT%H:%M:%SZ)" --arg leaf "$LEAF" \
    --arg hypothesis "$HYPOTHESIS" --arg venue "$VENUE" --arg symbol "$SYMBOL" \
    --arg strategy "$STRATEGY" --argjson exploratory "$EXPLORATORY" \
    --argjson require_post_commit "$REQUIRE_POST_COMMIT" --arg verdict "$verdict" \
    --argjson exit_code "$code" --argjson reasons "$reasons_json" --argjson cycle "$CYCLE_JSON" \
    --argjson dataset "$DATASET_JSON" --argjson holdout "$HOLDOUT_JSON" \
    --argjson ledger_n "$LEDGER_N_JSON" --arg digest "$DIGEST_JSON" \
    '{track: "track_a", loop_id: $loop_id, ts_utc: $ts, leaf: $leaf, hypothesis: $hypothesis,
      venue: $venue, symbol: $symbol,
      strategy: (if $strategy == "" then ($cycle.strategy // null) else $strategy end),
      exploratory: ($exploratory == 1), require_post_commit: ($require_post_commit == 1),
      verdict: $verdict, exit_code: $exit_code, reasons: $reasons, cycle: $cycle,
      dataset: $dataset, holdout: $holdout, ledger_n: $ledger_n, digest: $digest}' \
    | tee "$VERDICT_FILE"
  mm_log "verdict $verdict -> $VERDICT_FILE"
  exit "$code"
}

# --- Optional sync, then the dataset index the cycle will freeze --------------------------------
if (( DO_SYNC == 1 )); then
  "$MM_SCRIPTS_DIR/sync_from_r2.sh" || emit ERROR 1 "R2 sync failed; fix it before researching on partial data"
fi
[[ -d "$INPUT" ]] || emit ERROR 1 "--input $INPUT is not a directory"
INPUT="$(cd "$INPUT" && pwd)"

# The same "<relative path> <bytes>" index run_research_cycle.sh hashes into dataset_index_sha256.
# The gate hashes it before the run (context_digest.py also keys the segments by name and size, so
# moving --input up or down a directory does not make used data look new); after the run the
# cycle's own hash must equal the gate's, so a drift between the two copies (or segments arriving
# mid-run) fails loudly.
find "$INPUT" -name '.quarantine' -prune -o \( -type f -o -type l \) -name '*.mmtick.zst' -print \
  | LC_ALL=C sort > "$WORK_DIR/dataset_files.txt"
[[ -s "$WORK_DIR/dataset_files.txt" ]] || emit ERROR 1 "no *.mmtick.zst segments under $INPUT"
: > "$INDEX_FILE"
while IFS= read -r file; do
  [[ -f "$file" ]] || emit ERROR 1 "dataset segment $file is a dangling symlink or not a regular file"
  printf '%s %s\n' "${file#"$INPUT"/}" "$(mm_file_size "$file")" >> "$INDEX_FILE"
done < "$WORK_DIR/dataset_files.txt"

# --- Explore -> Context gate -------------------------------------------------------------------
gate_args=(--leaf "$LEAF" --check-pre-reg "$HYPOTHESIS" "$INDEX_FILE" --venue "$VENUE" --symbol "$SYMBOL"
  --json-out "$DIGEST_JSON")
(( EXPLORATORY == 1 )) && gate_args+=(--exploratory)
set +e
python3 "$LOOP_DIR_SCRIPTS/context_digest.py" "${gate_args[@]}" >&2
gate_rc=$?
set -e
case "$gate_rc" in
  0) ;;
  3)
    reasons=()
    while IFS= read -r line; do reasons+=("$line"); done < <(jq -r '.gate.reasons[]' "$DIGEST_JSON")
    emit BLOCKED 3 ${reasons[@]+"${reasons[@]}"}
    ;;
  *) emit ERROR 1 "context_digest.py failed (exit $gate_rc); the context gate must pass before a cycle" ;;
esac
PRIOR_USES="$(jq '.gate.pre_registration.prior_dataset_uses | length' "$DIGEST_JSON")"
DATASET_SHA="$(jq -r '.gate.pre_registration.dataset_index_sha256' "$DIGEST_JSON")"
DATASET_FILES_SHA="$(jq -r '.gate.pre_registration.dataset_files_sha256' "$DIGEST_JSON")"
for sha in "$DATASET_SHA" "$DATASET_FILES_SHA"; do
  [[ "$sha" =~ ^[0-9a-f]{64}$ ]] || emit ERROR 1 "context_digest.py returned dataset hash '$sha', not 64 hex characters"
done
DATASET_JSON="$(jq -nc --arg sha "$DATASET_SHA" --arg files "$DATASET_FILES_SHA" --argjson prior "$PRIOR_USES" \
  '{index_sha256: $sha, files_sha256: $files, prior_uses: $prior, fresh: ($prior == 0),
    cycle_index_sha256: null}')"

# --- Code state the cycle runs on --------------------------------------------------------------
# Uncommitted code means the tuning time is unknown, so no holdout can be claimed. The ledger, the
# knowledge base and prose change on every research run and do not count; any other modified or
# untracked (not ignored) file does, since a new source file changes the build as much as an edit.
CODE_DIRTY_FILES="$(git -C "$MM_REPO_ROOT" status --porcelain -- . \
  ':(exclude)experiments' ':(exclude)knowledge' ':(exclude)docs' ':(exclude)research' \
  ':(exclude).claude' ':(exclude).agents' ':(exclude,glob)**/*.md')" \
  || emit ERROR 1 "git status failed in $MM_REPO_ROOT"
CODE_DIRTY=false
[[ -z "$CODE_DIRTY_FILES" ]] || CODE_DIRTY=true
if (( REQUIRE_POST_COMMIT == 1 )) && [[ "$CODE_DIRTY" == true ]]; then
  HOLDOUT_JSON="$(jq -nc '{post_commit: null, code_dirty: true}')"
  emit HOLDOUT_FAIL 4 "post-commit holdout required, but code has uncommitted changes; commit them before the run: $(head -n 3 <<< "$CODE_DIRTY_FILES" | tr '\n' ' ')"
fi

# The risk limits are tuned alongside the strategy, so the commit must pin the --risk-config too. The
# check above cannot see a file outside the repo, an ignored one or one under the excluded directories.
# risk_config_problem <path>: prints why <path> is not a clean tracked file of this repo, else nothing.
risk_config_problem() {
  local path="$1" repo real rel status
  if [[ -L "$path" ]]; then
    echo "--risk-config $path is a symlink; a commit pins the link, not the config"
    return
  fi
  repo="$(cd "$MM_REPO_ROOT" && pwd -P)"
  real="$(cd "$(dirname "$path")" && pwd -P)/$(basename "$path")"
  rel="${real#"$repo"/}"
  if [[ "$rel" == "$real" ]]; then
    echo "--risk-config $path is outside $MM_REPO_ROOT, so no commit pins it"
  elif ! git -C "$MM_REPO_ROOT" ls-files --error-unmatch -- "$rel" >/dev/null 2>&1; then
    echo "--risk-config $rel is not tracked by git"
  elif ! status="$(git -C "$MM_REPO_ROOT" status --porcelain -- "$rel")"; then
    echo "git status failed for --risk-config $rel"
  elif [[ -n "$status" ]]; then
    echo "--risk-config $rel has uncommitted changes"
  fi
}
RISK_CONFIG_PROBLEM=""
[[ -z "$RISK_CONFIG" ]] || RISK_CONFIG_PROBLEM="$(risk_config_problem "$RISK_CONFIG")"
RISK_CONFIG_JSON="$(jq -nc --arg path "$RISK_CONFIG" --arg problem "$RISK_CONFIG_PROBLEM" \
  'if $path == "" then null else {path: $path, committed: ($problem == "")} end')"
if (( REQUIRE_POST_COMMIT == 1 )) && [[ -n "$RISK_CONFIG_PROBLEM" ]]; then
  HOLDOUT_JSON="$(jq -nc --argjson dirty "$CODE_DIRTY" --argjson risk "$RISK_CONFIG_JSON" \
    '{post_commit: null, code_dirty: $dirty, risk_config: $risk}')"
  emit HOLDOUT_FAIL 4 "post-commit holdout required, but $RISK_CONFIG_PROBLEM; commit it in this repo before the run"
fi

# --- The research cycle ------------------------------------------------------------------------
# The segment key rides in the ledger notes so later gates can match these segments under any --input.
cycle_notes="$HYPOTHESIS leaf=$LEAF track_a dataset_files_sha256=$DATASET_FILES_SHA"
(( EXPLORATORY == 1 )) && cycle_notes="$cycle_notes exploratory"
[[ -n "$NOTES" ]] && cycle_notes="$cycle_notes | $NOTES"
cycle_args=(--input "$INPUT" --venue "$VENUE" --symbol "$SYMBOL" --notes "$cycle_notes")
[[ -n "$STRATEGY" ]] && cycle_args+=(--strategy "$STRATEGY")
[[ -n "$STEPS_CSV" ]] && cycle_args+=(--steps "$STEPS_CSV")
[[ -n "$JOBS" ]] && cycle_args+=(--jobs "$JOBS")
[[ -n "$RISK_CONFIG" ]] && cycle_args+=(--risk-config "$RISK_CONFIG")
[[ -n "$MM_BIN_ARG" ]] && cycle_args+=(--mm-bin "$MM_BIN_ARG")
(( DO_POST == 1 )) && cycle_args+=(--post)

set +e
"$MM_SCRIPTS_DIR/run_research_cycle.sh" "${cycle_args[@]}" > "$WORK_DIR/cycle.out"
cycle_rc=$?
set -e
SUMMARY="$(tail -n 1 "$WORK_DIR/cycle.out")"
if [[ "$SUMMARY" != */summary.json || ! -f "$SUMMARY" ]]; then
  emit ERROR 1 "run_research_cycle.sh exited $cycle_rc without a summary; see its log above"
fi
RUN_DIR="$(dirname "$SUMMARY")"
CYCLE_VERDICT="$(jq -r '.verdict' "$SUMMARY")"
GIT_SHA="$(jq -r '.git_sha' "$SUMMARY")"
CYCLE_JSON="$(jq -c --argjson rc "$cycle_rc" --arg run_dir "$RUN_DIR" \
  '{verdict, run_id, git_sha, strategy, run_dir: $run_dir, exit_code: $rc}' "$SUMMARY")"

# --- Ledger denominator (context_digest.py owns hypothesis attribution) -------------------------
python3 "$LOOP_DIR_SCRIPTS/context_digest.py" --json > "$WORK_DIR/digest_after.json" \
  || emit ERROR 1 "context_digest.py could not re-read the ledger after the cycle"
LEDGER_N_JSON="$(jq -c --arg h "$HYPOTHESIS" --arg t "$VENUE/$SYMBOL" \
  '{hypothesis: (.ledger.by_hypothesis[$h] // 0), venue_symbol: (.ledger.by_venue_symbol[$t] // 0),
    total: .ledger.runs}' "$WORK_DIR/digest_after.json")"

if [[ "$CYCLE_VERDICT" == "ERROR" ]]; then
  reasons=()
  while IFS= read -r line; do reasons+=("$line"); done < <(jq -r '.verdict_reasons[]' "$SUMMARY")
  emit ERROR 1 ${reasons[@]+"${reasons[@]}"}
fi
CYCLE_SHA="$(jq -r '.dataset_index_sha256' "$SUMMARY")"
DATASET_JSON="$(jq -c --arg c "$CYCLE_SHA" '.cycle_index_sha256 = $c' <<< "$DATASET_JSON")"
if [[ "$CYCLE_SHA" != "$DATASET_SHA" ]]; then
  emit ERROR 1 "the cycle froze dataset $CYCLE_SHA but the gate checked $DATASET_SHA: segments changed mid-run or the dataset index format drifted from run_research_cycle.sh"
fi

# --- Post-commit forward-clock holdout ---------------------------------------------------------
# The data must start after the commit the cycle ran on, and that commit must hold all the code and
# the --risk-config, otherwise the strategy may have been tuned on this very data. git keeps commit
# times to the second, so the commit happened somewhere in [commit_s, commit_s + 1): only data from
# the next whole second on is certainly later.
holdout_reason=""
min_wire_ns="null" commit_ts_ns="null" holdout_from_ns="null" post_commit="null"
if [[ "$(jq -r '[.steps[] | select(.name == "inspect" and .status == "ok")] | length' "$SUMMARY")" != 1 ]]; then
  holdout_reason="the inspect step did not run, so min_wire_wall_ns is unknown"
else
  min_wire_ns="$(jq -r '.min_wire_wall_ns // "null"' "$RUN_DIR/inspect.json")"
  commit_s="$(git -C "$MM_REPO_ROOT" show -s --format=%ct "$GIT_SHA" 2>/dev/null || true)"
  if [[ ! "$min_wire_ns" =~ ^[0-9]+$ ]]; then
    holdout_reason="inspect.json has no min_wire_wall_ns"
    min_wire_ns="null"
  elif [[ ! "$commit_s" =~ ^[0-9]+$ ]]; then
    holdout_reason="cannot read the commit time of $GIT_SHA"
  else
    commit_ts_ns=$(( commit_s * 1000000000 ))
    holdout_from_ns=$(( (commit_s + 1) * 1000000000 ))
    if [[ "$CODE_DIRTY" == true ]]; then
      holdout_reason="the cycle ran with uncommitted code changes, so the tuning time is unknown"
    elif [[ -n "$RISK_CONFIG_PROBLEM" ]]; then
      holdout_reason="$RISK_CONFIG_PROBLEM, so the tuning time is unknown"
    elif (( min_wire_ns >= holdout_from_ns )); then
      post_commit="true"
    else
      post_commit="false"
      holdout_reason="data starts at $min_wire_ns ns, before $holdout_from_ns ns, the first whole second after commit $GIT_SHA (git keeps commit times to the second)"
    fi
  fi
fi
HOLDOUT_JSON="$(jq -nc --argjson post_commit "$post_commit" --argjson min_wire "$min_wire_ns" \
  --argjson commit_ts "$commit_ts_ns" --argjson from "$holdout_from_ns" --argjson dirty "$CODE_DIRTY" \
  --argjson risk "$RISK_CONFIG_JSON" --arg reason "$holdout_reason" \
  '{post_commit: $post_commit, min_wire_wall_ns: $min_wire, commit_ts_ns: $commit_ts,
    holdout_from_ns: $from, code_dirty: $dirty, risk_config: $risk,
    reason: (if $reason == "" then null else $reason end)}')"

# --- Verdict -----------------------------------------------------------------------------------
post_note=""
if (( cycle_rc != 0 )); then
  post_note="the cycle exited $cycle_rc after logging its verdict (control-plane POST failed; payload kept in $RUN_DIR)"
fi
final_code=0
[[ -n "$post_note" ]] && final_code=1
if (( REQUIRE_POST_COMMIT == 1 )) && [[ "$post_commit" != "true" ]]; then
  emit HOLDOUT_FAIL 4 "post-commit holdout required: $holdout_reason" "$post_note"
fi
case "$CYCLE_VERDICT" in
  PASS)
    not_promotable=()
    (( EXPLORATORY == 1 )) && not_promotable+=("exploratory run")
    (( PRIOR_USES > 0 )) && not_promotable+=("dataset already used by $PRIOR_USES ledger run(s)")
    [[ "$post_commit" == "true" ]] || not_promotable+=("no post-commit holdout: $holdout_reason")
    if (( ${#not_promotable[@]} == 0 )); then
      emit PROMOTION_CANDIDATE "$final_code" \
        "PASS on a fresh post-commit dataset: next is an independent adversarial review and mm shadow; live needs Eriks's sign-off" \
        "$post_note"
    fi
    emit PASS_NOT_PROMOTABLE "$final_code" "${not_promotable[@]}" "$post_note"
    ;;
  REJECT|UNGATED) emit "$CYCLE_VERDICT" "$final_code" "$post_note" ;;
  *) emit ERROR 1 "unknown cycle verdict '$CYCLE_VERDICT' in $SUMMARY" ;;
esac
