#!/usr/bin/env bash
# Track B: one bounded engineering-hygiene pass (docs/agent_research_loop.md section 4).
#   cargo clippy --all-targets -- -D warnings   (dead code is a warning, so it fails here too)
#   cargo test --quiet
#   optional Criterion benches against a saved baseline; a median regression above the threshold fails
# Each step has a wall-clock cap. Every step runs even after an earlier one fails, and the summary
# (experiments/loops/track_b-<stamp>-<rand>/summary.json, also printed) lists them all.
# Exit 0 when every step passed, 1 otherwise; 130/143 when interrupted (the running step is stopped
# and no summary is written).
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
case "$BENCH_BASELINE" in
  new|base|change|report) mm_die "--bench baseline '$BENCH_BASELINE' is one of Criterion's own directory names" ;;
  */*) mm_die "--bench baseline '$BENCH_BASELINE' must be a single directory name" ;;
esac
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

# Each step runs in its own process group so a timeout can kill cargo together with its rustc
# children. That group is also outside the terminal's Ctrl-C, so when track_b is interrupted or exits
# early, the traps stop the running step's group rather than leave cargo building on its own.
ACTIVE_PGID=""
kill_group() { # kill_group <pgid>: TERM the whole group, then KILL whatever is left after 2 s
  local waited=0
  kill -TERM -- "-$1" 2>/dev/null || return 0
  while kill -0 -- "-$1" 2>/dev/null && (( waited < 20 )); do
    sleep 0.1
    waited=$(( waited + 1 ))
  done
  kill -KILL -- "-$1" 2>/dev/null || true
}
stop_active_step() {
  [[ -n "$ACTIVE_PGID" ]] || return 0
  mm_warn "stopping the running step (process group $ACTIVE_PGID)"
  kill_group "$ACTIVE_PGID"
  ACTIVE_PGID=""
}
trap stop_active_step EXIT
trap 'mm_warn "interrupted (SIGINT); no summary written"; stop_active_step; exit 130' INT
trap 'mm_warn "terminated (SIGTERM); no summary written"; stop_active_step; exit 143' TERM

# run_step <name> <command...>: runs one step in its own process group with the wall-clock cap
# and records it.
run_step() {
  local name="$1" log="$WORK_DIR/$1.log" limit_ds=$(( STEP_TIMEOUT_S * 10 )) waited=0 pid rc status
  shift
  local started ended
  started="$(date +%s)"
  mm_log "step $name: $*"
  set -m
  "$@" > "$log" 2>&1 < /dev/null &
  pid=$!
  ACTIVE_PGID="$pid"
  set +m
  rc=""
  while kill -0 "$pid" 2>/dev/null; do
    if (( waited >= limit_ds )); then
      kill_group "$pid"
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
  ACTIVE_PGID=""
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
  CRITERION_DIR="$(jq -r '.target_directory' <<< "$METADATA")/criterion"
  bench_targets="$(jq -r --arg scope "$CRATES_CSV" '
    ($scope | split(",") | map(select(. != ""))) as $only
    | .packages[] | select(($only | length) == 0 or (.name as $n | $only | index($n) != null))
    | .name as $pkg | .targets[] | select(.kind | index("bench")) | "\($pkg) \(.name)"' <<< "$METADATA")"
  [[ -n "$bench_targets" ]] || mm_die "--bench: no Criterion bench targets in scope"

  # Each bench target writes into its own Criterion home (CRITERION_HOME) seeded with only the saved
  # baselines, so every new/estimates.json there is that target's result from this pass: no mtime
  # comparison, no stale result from an earlier run, and two crates with the same benchmark ids or
  # bench target name cannot overwrite each other. target/criterion itself is only read.
  seed_baselines() { # seed_baselines <home>: copies every saved $BENCH_BASELINE dir into <home>
    local home="$1" est dir rel
    mkdir -p "$home"
    [[ -d "$CRITERION_DIR" ]] || return 0
    while IFS= read -r est; do
      dir="$(dirname "$est")"
      rel="${dir#"$CRITERION_DIR"/}"
      mkdir -p "$home/$(dirname "$rel")"
      cp -R "$dir" "$home/$rel"
    done < <(find "$CRITERION_DIR" -path "*/$BENCH_BASELINE/estimates.json" -type f)
  }
  # One bench.jsonl line per benchmark: medians and change_pct, or an error that fails the pass.
  # shellcheck disable=SC2016  # $base, $new, $t and $id are jq variables
  compare_jq='
    def median_ns($doc): [$doc[0] | .median? | .point_estimate?] | .[0];
    median_ns($base) as $b | median_ns($new) as $n
    | {target: $t, bench: $id, baseline_median_ns: $b, new_median_ns: $n}
    | if ($b | type) != "number" or $b <= 0 then . + {error: "baseline median is \($b | tojson), not a positive number"}
      elif ($n | type) != "number" or $n <= 0 then . + {error: "new median is \($n | tojson), not a positive number"}
      else . + {change_pct: (($n - $b) / $b * 100 * 100 | round / 100)}
      end'
  compare_target() { # compare_target <pkg/target> <home>: compares everything the target wrote
    local label="$1" home="$2" new_est bench_dir bench_id line wrote=0
    while IFS= read -r new_est; do
      wrote=1
      bench_dir="$(dirname "$(dirname "$new_est")")"
      bench_id="${bench_dir#"$home"/}"
      if ! line="$(jq -nc --arg t "$label" --arg id "$bench_id" --slurpfile new "$new_est" \
          --slurpfile base "$bench_dir/$BENCH_BASELINE/estimates.json" "$compare_jq" 2>&1)"; then
        line="$(jq -nc --arg t "$label" --arg id "$bench_id" --arg e "$line" \
          '{target: $t, bench: $id, error: ("unreadable estimates: " + ($e | .[0:200]))}')"
      fi
      printf '%s\n' "$line"
    done < <(find "$home" -path '*/new/estimates.json' -type f | LC_ALL=C sort)
    if (( wrote == 0 )); then
      jq -nc --arg t "$label" '{target: $t, bench: null, error: "wrote no Criterion estimates"}'
    fi
  }

  : > "$WORK_DIR/bench.jsonl"
  while read -r pkg target; do
    home="$WORK_DIR/criterion/$pkg/$target"
    seed_baselines "$home"
    run_step "bench-$pkg-$target" env CRITERION_HOME="$home" "$CARGO" bench -p "$pkg" --bench "$target" -- \
      --warm-up-time 1 --measurement-time 2 --sample-size 50 --noplot --baseline "$BENCH_BASELINE"
    compare_target "$pkg/$target" "$home" >> "$WORK_DIR/bench.jsonl"
  done <<< "$bench_targets"
  BENCH_JSON="$(jq -sc --arg baseline "$BENCH_BASELINE" --argjson threshold "$BENCH_THRESHOLD" '
    {baseline: $baseline, threshold_pct: $threshold, compared: ([.[] | select(.error == null)] | length),
     regressions: [.[] | select(.error == null and .change_pct > $threshold)],
     errors: [.[] | select(.error != null)], results: [.[] | select(.error == null)]}' "$WORK_DIR/bench.jsonl")"
fi

SUMMARY="$WORK_DIR/summary.json"
jq -s --arg loop_id "$LOOP_ID" --arg started "$STARTED" --arg git_sha "$GIT_SHA" \
  --argjson git_dirty "$GIT_DIRTY" --arg crates "$CRATES_CSV" --argjson bench "$BENCH_JSON" '
  . as $steps
  | ([$steps[] | select(.status != "ok") | "step \(.name) \(.status) (exit \(.exit_code))"]
     + (if $bench == null then [] else
          [$bench.regressions[] | "bench \(.target) \(.bench) median \(.change_pct)% slower than \($bench.baseline)"]
          + [$bench.errors[] | "bench \(.target)\(if .bench then " " + .bench else "" end): \(.error)"]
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
