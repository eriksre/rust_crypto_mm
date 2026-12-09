#!/usr/bin/env bash
# Track B: one bounded engineering-hygiene pass (docs/agent_research_loop.md section 4).
#   cargo clippy --all-targets -- -D warnings   (dead code is a warning, so it fails here too)
#   cargo test --quiet
#   optional Criterion benches against a saved baseline; a median regression above the threshold fails
# Each step has a wall-clock cap. Every step runs even after an earlier one fails, and the summary
# (experiments/loops/track_b-<stamp>-<rand>/summary.json, also printed) lists them all.
# Exit 0 when every step passed, 1 otherwise.
set -euo pipefail

# shellcheck disable=SC2034  # read by mm_log in lib/common.sh
MM_SCRIPT_NAME="track_b"
# shellcheck source-path=SCRIPTDIR source=../lib/common.sh
source "$(dirname "${BASH_SOURCE[0]}")/../lib/common.sh"

usage() {
  cat <<EOF
Usage: scripts/loop/track_b_hygiene.sh [options]

Options:
  --crates CSV            Limit every step to these workspace packages (default: --workspace)
  --bench BASELINE        Also run each Criterion bench target in scope against the saved baseline
                          BASELINE (save one first: cargo bench -p PKG --bench TARGET -- --save-baseline BASELINE)
  --bench-threshold PCT   Fail when a bench median is more than PCT% slower than BASELINE (default: 15)
  --step-timeout SEC      Wall-clock cap per step in seconds (default: 3600)
  --cargo PATH            cargo binary (default: cargo on PATH)
  -h, --help              Show this help
EOF
}

CRATES_CSV="" BENCH_BASELINE="" BENCH_THRESHOLD=15 STEP_TIMEOUT_S=3600 CARGO="cargo"
while (( $# > 0 )); do
  case "$1" in
    --crates) CRATES_CSV="${2:?--crates needs a value}"; shift 2 ;;
    --bench) BENCH_BASELINE="${2:?--bench needs a baseline name}"; shift 2 ;;
    --bench-threshold) BENCH_THRESHOLD="${2:?--bench-threshold needs a value}"; shift 2 ;;
    --step-timeout) STEP_TIMEOUT_S="${2:?--step-timeout needs a value}"; shift 2 ;;
    --cargo) CARGO="${2:?--cargo needs a value}"; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) usage >&2; mm_die "unknown argument: $1" ;;
  esac
done

if [[ ! "$BENCH_THRESHOLD" =~ ^[0-9]+$ ]] || (( BENCH_THRESHOLD < 1 )); then
  mm_die "--bench-threshold must be a whole percentage >= 1"
fi
if [[ ! "$STEP_TIMEOUT_S" =~ ^[0-9]+$ ]] || (( STEP_TIMEOUT_S < 1 || STEP_TIMEOUT_S > 36000 )); then
  mm_die "--step-timeout must be 1..36000 seconds"
fi
[[ -z "$BENCH_BASELINE" ]] || mm_is_token "$BENCH_BASELINE" || mm_die "--bench baseline '$BENCH_BASELINE' contains unsupported characters"
mm_require_cmd jq git find "$CARGO"
cd "$MM_REPO_ROOT"

# Workspace facts come from cargo itself: package names and bench targets, the target directory.
METADATA="$("$CARGO" metadata --format-version 1 --no-deps)" || mm_die "cargo metadata failed"
CRATES=()
SCOPE=(--workspace)
if [[ -n "$CRATES_CSV" ]]; then
  IFS=',' read -r -a CRATES <<< "$CRATES_CSV"
  SCOPE=()
  for crate in ${CRATES[@]+"${CRATES[@]}"}; do
    jq -e --arg c "$crate" '[.packages[].name] | index($c) != null' <<< "$METADATA" >/dev/null \
      || mm_die "--crates: '$crate' is not a workspace package"
    SCOPE+=(-p "$crate")
  done
  (( ${#SCOPE[@]} > 0 )) || mm_die "--crates selected nothing"
fi

LOOP_ID="track_b-$(mm_utc_stamp)-$(mm_random_hex 3)"
WORK_DIR="${MM_EXPERIMENTS_DIR:-$MM_REPO_ROOT/experiments}/loops/$LOOP_ID"
mkdir -p "$WORK_DIR"
GIT_SHA="$(git rev-parse HEAD)"
GIT_DIRTY=false
[[ -z "$(git status --porcelain --untracked-files=no)" ]] || GIT_DIRTY=true
: > "$WORK_DIR/steps.jsonl"
STARTED="$(date -u +%Y-%m-%dT%H:%M:%SZ)"

# run_step <name> <command...>: runs one step in its own process group with the wall-clock cap
# (the whole group is killed on timeout, so cargo's rustc children go too) and records it.
run_step() {
  local name="$1" log="$WORK_DIR/$1.log" limit_ds=$(( STEP_TIMEOUT_S * 10 )) waited=0 pid rc status
  shift
  local started ended
  started="$(date +%s)"
  mm_log "step $name: $*"
  set -m
  "$@" > "$log" 2>&1 < /dev/null &
  pid=$!
  set +m
  rc=""
  while kill -0 "$pid" 2>/dev/null; do
    if (( waited >= limit_ds )); then
      kill -TERM -- "-$pid" 2>/dev/null || true
      sleep 2
      kill -KILL -- "-$pid" 2>/dev/null || true
      { wait "$pid" || true; } 2>/dev/null
      rc=124
      break
    fi
    sleep 0.2
    waited=$(( waited + 2 ))
  done
  if [[ -z "$rc" ]]; then
    if wait "$pid"; then rc=0; else rc=$?; fi
  fi
  ended="$(date +%s)"
  status="ok"
  if (( rc == 124 )); then
    status="timeout"
    echo "track_b: step exceeded ${STEP_TIMEOUT_S}s and was killed" >> "$log"
  elif (( rc != 0 )); then
    status="failed"
  fi
  [[ "$status" == ok ]] || mm_warn "step $name $status (exit $rc); log $log"
  jq -nc --arg name "$name" --arg command "$*" --arg status "$status" --argjson exit_code "$rc" \
    --argjson duration_s "$(( ended - started ))" --arg log "$log" \
    --arg tail "$(if [[ "$status" == ok ]]; then :; else tail -n 8 "$log" | cut -c1-200; fi)" \
    '{name: $name, command: $command, status: $status, exit_code: $exit_code,
      duration_s: $duration_s, log: $log, tail: (if $tail == "" then null else $tail end)}' \
    >> "$WORK_DIR/steps.jsonl"
}

run_step clippy "$CARGO" clippy "${SCOPE[@]}" --all-targets -- -D warnings
run_step test "$CARGO" test "${SCOPE[@]}" --quiet

BENCH_JSON="null"
if [[ -n "$BENCH_BASELINE" ]]; then
  TARGET_DIR="$(jq -r '.target_directory' <<< "$METADATA")"
  CRITERION_DIR="$TARGET_DIR/criterion"
  mkdir -p "$CRITERION_DIR"
  # Criterion rewrites <bench>/new/estimates.json on every run; only files newer than this marker
  # belong to this pass.
  BENCH_MARKER="$WORK_DIR/bench.started"
  touch "$BENCH_MARKER"
  bench_targets="$(jq -r --arg scope "$CRATES_CSV" '
    ($scope | split(",") | map(select(. != ""))) as $only
    | .packages[] | select(($only | length) == 0 or (.name as $n | $only | index($n) != null))
    | .name as $pkg | .targets[] | select(.kind | index("bench")) | "\($pkg) \(.name)"' <<< "$METADATA")"
  [[ -n "$bench_targets" ]] || mm_die "--bench: no Criterion bench targets in scope"
  while read -r pkg target; do
    run_step "bench-$target" "$CARGO" bench -p "$pkg" --bench "$target" -- \
      --warm-up-time 1 --measurement-time 2 --sample-size 50 --noplot --baseline "$BENCH_BASELINE"
  done <<< "$bench_targets"

  : > "$WORK_DIR/bench.jsonl"
  while IFS= read -r new_est; do
    bench_dir="$(dirname "$(dirname "$new_est")")"
    base_est="$bench_dir/$BENCH_BASELINE/estimates.json"
    bench_id="${bench_dir#"$CRITERION_DIR"/}"
    if [[ ! -f "$base_est" ]]; then
      jq -nc --arg id "$bench_id" '{bench: $id, error: "no baseline estimates"}' >> "$WORK_DIR/bench.jsonl"
      continue
    fi
    jq -nc --arg id "$bench_id" --slurpfile new "$new_est" --slurpfile base "$base_est" \
      '{bench: $id, baseline_median_ns: $base[0].median.point_estimate,
        new_median_ns: $new[0].median.point_estimate}
       | .change_pct = ((.new_median_ns - .baseline_median_ns) / .baseline_median_ns * 100
                        | . * 100 | round / 100)' >> "$WORK_DIR/bench.jsonl"
  done < <(find "$CRITERION_DIR" -path '*/new/estimates.json' -newer "$BENCH_MARKER" | LC_ALL=C sort)
  BENCH_JSON="$(jq -sc --arg baseline "$BENCH_BASELINE" --argjson threshold "$BENCH_THRESHOLD" '
    {baseline: $baseline, threshold_pct: $threshold, compared: ([.[] | select(.error == null)] | length),
     regressions: [.[] | select(.error == null and .change_pct > $threshold)],
     missing_baseline: [.[] | select(.error != null) | .bench]}' "$WORK_DIR/bench.jsonl")"
fi

SUMMARY="$WORK_DIR/summary.json"
jq -s --arg loop_id "$LOOP_ID" --arg started "$STARTED" --arg git_sha "$GIT_SHA" \
  --argjson git_dirty "$GIT_DIRTY" --arg crates "$CRATES_CSV" --argjson bench "$BENCH_JSON" '
  . as $steps
  | ([$steps[] | select(.status != "ok") | "step \(.name) \(.status) (exit \(.exit_code))"]
     + (if $bench == null then [] else
          [$bench.regressions[] | "bench \(.bench) median \(.change_pct)% slower than \($bench.baseline)"]
          + [$bench.missing_baseline[] | "bench \(.) has no \($bench.baseline) baseline"]
          + (if $bench.compared == 0 then ["no Criterion estimates were written by this pass"] else [] end)
        end)) as $failures
  | {track: "track_b_hygiene", loop_id: $loop_id, started_utc: $started, git_sha: $git_sha,
     git_dirty: $git_dirty,
     scope: (if $crates == "" then "workspace" else ($crates | split(",")) end),
     status: (if ($failures | length) == 0 then "OK" else "FAIL" end), failures: $failures,
     steps: $steps, bench: $bench}' "$WORK_DIR/steps.jsonl" > "$SUMMARY"
cat "$SUMMARY"
STATUS="$(jq -r .status "$SUMMARY")"
mm_log "status $STATUS -> $SUMMARY"
[[ "$STATUS" == OK ]]
