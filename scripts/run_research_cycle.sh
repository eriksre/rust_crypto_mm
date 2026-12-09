#!/usr/bin/env bash
# One repeatable offline research cycle on the M4 Pro:
#   [sync from R2] -> inspect -> profile -> zoom --anomalies -> lead-lag -> signal-mine -> replay --stress
# Writes every report to experiments/runs/<stamp>/, logs exactly one entry to the append-only
# experiment ledger via `mm ledger log`, and optionally pushes the summary to the control plane.
#
# Verdict of a cycle (mirrors mm_metrics::PromotionVerdict where a gate ran):
#   ERROR    any step failed              -> ledger verdict "invalid"
#   PASS     replay --stress gate passed  -> ledger verdict "confirmed"
#   REJECT   replay --stress gate failed  -> ledger verdict "refuted"
#   UNGATED  no replay-stress step ran    -> ledger verdict "inconclusive"
# Only PASS may ever be considered for shadow/live promotion (docs/agent_research_loop.md).
set -euo pipefail

# shellcheck disable=SC2034  # read by mm_log in lib/common.sh
MM_SCRIPT_NAME="research_cycle"
# shellcheck source=lib/common.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib/common.sh"

ALL_STEPS="inspect,profile,zoom,lead-lag,signal-mine,replay-stress"

usage() {
  cat <<EOF
Usage: scripts/run_research_cycle.sh --input DIR --venue VENUE --symbol SYMBOL [options]

Options:
  --input DIR           Recording tree; every *.mmtick.zst below it is used (default:
                        \$MM_RECORDINGS_DIR/r2 or <repo>/recordings/r2). Point it at one host's
                        subtree: segments from different hosts overlap in time. An earlier run's
                        frozen view (experiments/runs/<run>/dataset) works too.
  --venue VENUE         Target venue for signal-mine and replay (e.g. gate-futures)
  --symbol SYMBOL       Canonical symbol (e.g. BTC-USDT)
  --strategy NAME       Replay strategy (default: lead-lag-maker)
  --risk-config PATH    Risk limits YAML for replay
  --steps CSV           Subset of: $ALL_STEPS (default: all)
  --jobs N              Steps run concurrently (default: 3)
  --sync                Run scripts/sync_from_r2.sh first (aborts the cycle if the sync fails)
  --post                POST the summary to the control plane (needs MM_CONTROL_PLANE_URL, or
                        MM_TELEMETRY_URL, and MM_API_TOKEN in the environment)
  --notes TEXT          Free-text hypothesis / context stored with the ledger entry
  --mm-bin PATH         mm binary (default: \$MM_BIN, <repo>/target/release/mm, then mm on PATH)
  -h, --help            Show this help
EOF
}

INPUT="${MM_RECORDINGS_DIR:-$MM_REPO_ROOT/recordings}/r2"
VENUE=""
SYMBOL=""
STRATEGY="lead-lag-maker"
RISK_CONFIG=""
STEPS_CSV="$ALL_STEPS"
JOBS=3
DO_SYNC=0
DO_POST=0
NOTES=""
MM="${MM_BIN:-}"
ORIGINAL_ARGS=("$@")

while (( $# > 0 )); do
  case "$1" in
    --input) INPUT="${2:?--input needs a value}"; shift 2 ;;
    --venue) VENUE="${2:?--venue needs a value}"; shift 2 ;;
    --symbol) SYMBOL="${2:?--symbol needs a value}"; shift 2 ;;
    --strategy) STRATEGY="${2:?--strategy needs a value}"; shift 2 ;;
    --risk-config) RISK_CONFIG="${2:?--risk-config needs a value}"; shift 2 ;;
    --steps) STEPS_CSV="${2:?--steps needs a value}"; shift 2 ;;
    --jobs) JOBS="${2:?--jobs needs a value}"; shift 2 ;;
    --sync) DO_SYNC=1; shift ;;
    --post) DO_POST=1; shift ;;
    --notes) NOTES="${2:?--notes needs a value}"; shift 2 ;;
    --mm-bin) MM="${2:?--mm-bin needs a value}"; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) usage >&2; mm_die "unknown argument: $1" ;;
  esac
done

# --- Validate inputs before doing any work ------------------------------------------------------
[[ "$JOBS" =~ ^[0-9]+$ ]] && (( JOBS >= 1 && JOBS <= 8 )) || mm_die "--jobs must be in 1..8"
STEPS=()
IFS=',' read -r -a requested_steps <<< "$STEPS_CSV"
for step in ${requested_steps[@]+"${requested_steps[@]}"}; do
  case ",$ALL_STEPS," in
    *",$step,"*) ;;
    *) mm_die "unknown step '$step' (valid: $ALL_STEPS)" ;;
  esac
  case " ${STEPS[*]+"${STEPS[*]}"} " in
    *" $step "*) mm_die "step '$step' listed twice in --steps" ;;
  esac
  STEPS+=("$step")
done
(( ${#STEPS[@]} > 0 )) || mm_die "--steps selected nothing"
has_step() {
  case ",$STEPS_CSV," in *",$1,"*) return 0 ;; *) return 1 ;; esac
}
if has_step lead-lag || has_step signal-mine || has_step replay-stress; then
  [[ -n "$SYMBOL" ]] || mm_die "--symbol is required for lead-lag, signal-mine and replay-stress"
fi
if has_step signal-mine || has_step replay-stress; then
  [[ -n "$VENUE" ]] || mm_die "--venue is required for signal-mine and replay-stress"
fi
for value in "$VENUE" "$SYMBOL" "$STRATEGY"; do
  [[ -z "$value" ]] || mm_is_token "$value" || mm_die "'$value' contains unsupported characters"
done
if [[ -n "$RISK_CONFIG" ]]; then
  [[ -f "$RISK_CONFIG" ]] || mm_die "--risk-config $RISK_CONFIG does not exist"
fi
if (( DO_POST == 1 )); then
  mm_require_control_plane_env  # checked before running anything
fi
mm_require_cmd jq git find

if [[ -z "$MM" ]]; then
  if [[ -x "$MM_REPO_ROOT/target/release/mm" ]]; then
    MM="$MM_REPO_ROOT/target/release/mm"
  elif command -v mm >/dev/null 2>&1; then
    MM="$(command -v mm)"
  else
    mm_die "no mm binary: build with 'cargo build --release -p mm-cli' or pass --mm-bin"
  fi
fi
[[ -x "$MM" ]] || mm_die "mm binary '$MM' is not executable"

# Fail before running anything if this build lacks a selected subcommand.
subcommand_for() {
  case "$1" in
    replay-stress) echo "replay" ;;
    *) echo "$1" ;;
  esac
}
for step in "${STEPS[@]}"; do
  "$MM" "$(subcommand_for "$step")" --help >/dev/null 2>&1 \
    || mm_die "this mm build has no '$(subcommand_for "$step")' subcommand (needed by step '$step'); rebuild or drop it with --steps"
done
"$MM" ledger log --help >/dev/null 2>&1 \
  || mm_die "this mm build has no 'ledger log' subcommand; the cycle must log to the experiment ledger"

# --- Optional sync -----------------------------------------------------------------------------
if (( DO_SYNC == 1 )); then
  mm_log "syncing from R2 before the cycle"
  "$MM_SCRIPTS_DIR/sync_from_r2.sh" || mm_die "R2 sync failed; fix it (or rerun without --sync) before researching on partial data"
fi

# --- Freeze the dataset ------------------------------------------------------------------------
[[ -d "$INPUT" ]] || mm_die "--input $INPUT is not a directory"
INPUT="$(cd "$INPUT" && pwd)"
EXPERIMENTS_DIR="${MM_EXPERIMENTS_DIR:-$MM_REPO_ROOT/experiments}"
mkdir -p "$EXPERIMENTS_DIR/runs"
EXPERIMENTS_DIR="$(cd "$EXPERIMENTS_DIR" && pwd)"
LEDGER="$EXPERIMENTS_DIR/ledger.jsonl"
STAMP="$(mm_utc_stamp)"
RUN_DIR="$EXPERIMENTS_DIR/runs/${STAMP}-$(mm_random_hex 3)"
mkdir "$RUN_DIR"
DATASET_DIR="$RUN_DIR/dataset"
mkdir "$DATASET_DIR"
STARTED_MS="$(mm_now_ms)"

# SegmentDirReader reads only direct children, so the run gets a flat view of symlinks. The view
# also pins the segment list: segments synced mid-run are not half-included. Symlinks are segments
# too, so an earlier run's frozen view can be the input; a link must resolve to a regular file.
find "$INPUT" -name '.quarantine' -prune -o \( -type f -o -type l \) -name '*.mmtick.zst' -print \
  | LC_ALL=C sort > "$RUN_DIR/dataset_files.txt"
segment_count="$(wc -l < "$RUN_DIR/dataset_files.txt" | tr -d ' ')"
(( segment_count > 0 )) || mm_die "no *.mmtick.zst segments under $INPUT"
: > "$RUN_DIR/dataset_index.txt"
while IFS= read -r file; do
  [[ -f "$file" ]] || mm_die "dataset segment $file is a dangling symlink or not a regular file"
  rel="${file#"$INPUT"/}"
  link="$DATASET_DIR/${rel//\//__}"
  [[ ! -e "$link" ]] || mm_die "segment name collision in dataset view: $rel"
  ln -s "$file" "$link"
  printf '%s %s\n' "$rel" "$(mm_file_size "$file")" >> "$RUN_DIR/dataset_index.txt"
done < "$RUN_DIR/dataset_files.txt"
DATASET_FP="$(mm_sha256_file "$RUN_DIR/dataset_index.txt")"
dataset_root="${INPUT#"$MM_REPO_ROOT"/}"
DATASET_LABEL="${dataset_root} (${segment_count} segments, index sha256:${DATASET_FP:0:12})"
mm_log "run dir $RUN_DIR; dataset $DATASET_LABEL"

# --- Run steps (bounded parallelism) -----------------------------------------------------------
run_step() {
  local step="$1" out="$RUN_DIR/$1.json" err="$RUN_DIR/$1.stderr.log" started ended rc
  local replay_extra=()
  [[ -n "$RISK_CONFIG" ]] && replay_extra=(--risk-config "$RISK_CONFIG")
  local zoom_extra=()
  [[ -n "$SYMBOL" ]] && zoom_extra=(--symbol "$SYMBOL")
  started="$(date +%s)"
  set +e
  case "$step" in
    inspect) "$MM" inspect --input "$DATASET_DIR" --json ;;
    profile) "$MM" profile --input "$DATASET_DIR" --json ;;
    zoom) "$MM" zoom --input "$DATASET_DIR" --anomalies --json ${zoom_extra[@]+"${zoom_extra[@]}"} ;;
    lead-lag) "$MM" lead-lag --input "$DATASET_DIR" --symbol "$SYMBOL" --json ;;
    signal-mine) "$MM" signal-mine --input "$DATASET_DIR" --target-venue "$VENUE" --symbol "$SYMBOL" --json ;;
    replay-stress)
      "$MM" replay --input "$DATASET_DIR" --venue "$VENUE" --symbol "$SYMBOL" \
        --strategy "$STRATEGY" --stress --json ${replay_extra[@]+"${replay_extra[@]}"}
      ;;
  esac > "$out" 2> "$err" < /dev/null
  rc=$?
  set -e
  ended="$(date +%s)"
  if (( rc == 0 )) && ! jq -e 'type == "object" or type == "array"' "$out" >/dev/null 2>&1; then
    echo "research_cycle: step output is not a JSON document" >> "$err"
    rc=65
  fi
  printf '%s %s\n' "$rc" "$(( ended - started ))" > "$RUN_DIR/$step.status"
}

pids=()
wait_batch() {
  local pid
  for pid in ${pids[@]+"${pids[@]}"}; do
    wait "$pid" || true
  done
  pids=()
}
for step in "${STEPS[@]}"; do
  mm_log "starting step $step"
  run_step "$step" &
  pids+=("$!")
  (( ${#pids[@]} >= JOBS )) && wait_batch
done
wait_batch

# --- Collect step results ----------------------------------------------------------------------
: > "$RUN_DIR/steps.jsonl"
failed_steps=0
for step in "${STEPS[@]}"; do
  rc=70 duration=0 err_tail="no status recorded (step runner crashed)"
  if [[ -f "$RUN_DIR/$step.status" ]]; then
    read -r rc duration < "$RUN_DIR/$step.status"
    err_tail="$(tail -n 1 "$RUN_DIR/$step.stderr.log" 2>/dev/null | cut -c1-300)"
  fi
  if [[ "$rc" == "0" ]]; then
    status="ok"
  else
    status="failed"
    failed_steps=$(( failed_steps + 1 ))
    mm_warn "step $step failed (exit $rc): $err_tail"
  fi
  jq -nc --arg name "$step" --arg status "$status" --argjson exit_code "$rc" \
    --argjson duration_s "$duration" --arg report "$step.json" --arg stderr_tail "$err_tail" \
    '{name: $name, status: $status, exit_code: $exit_code, duration_s: $duration_s,
      report: $report, stderr_tail: (if $status == "ok" then null else $stderr_tail end)}' \
    >> "$RUN_DIR/steps.jsonl"
done

report_or_null() {
  if jq -e --arg n "$1" 'select(.name == $n and .status == "ok")' "$RUN_DIR/steps.jsonl" >/dev/null; then
    echo "$RUN_DIR/$1.json"
  else
    echo /dev/null
  fi
}

# Headline metrics; full reports stay in the run dir. Missing expected fields become null plus an
# explicit warning, never a silent default.
jq -n \
  --slurpfile steps "$RUN_DIR/steps.jsonl" \
  --slurpfile ins "$(report_or_null inspect)" \
  --slurpfile sig "$(report_or_null signal-mine)" \
  --slurpfile rep "$(report_or_null replay-stress)" \
  --arg replay_selected "$(has_step replay-stress && echo 1 || echo 0)" '
  def first_or_null: if length > 0 then .[0] else null end;
  ($ins | first_or_null) as $i
  | ($sig | first_or_null) as $s
  | ($rep | first_or_null) as $r
  | {
      inspect: (if $i == null then null else
        {segments: $i.segments, total_events: $i.total_events,
         compressed_bytes: $i.compressed_bytes, compression_ratio: $i.compression_ratio} end),
      signal_mine: (if $s == null then null else ($s.verdict // {}) |
        {primary_horizon_ms, best_single_signal, best_single_oos_ic, stacked_kind, stacked_oos_ic,
         stacked_oos_tstat, stacked_gross_edge_bps, stacked_gross_pnl_nw_tstat, test_mean_spread_bps,
         stacked_maker_upper_bound_bps, stacked_taker_edge_bps, stacked_taker_net_nw_tstat,
         stacking_lift_ic, stacking_helps, taker_viable, summary} end),
      replay_stress: (if $r == null then null else {
        promotion_verdict: ($r.verdict |
          if . == "Pass" then "PASS"
          elif type == "object" and has("Reject") then "REJECT"
          else error("unrecognized PromotionVerdict \(tojson)") end),
        reasons: ($r.verdict | if type == "object" then (.Reject // []) else [] end),
        strategy: $r.strategy_name,
        baseline_trade_count: $r.stress_gate.baseline.trade_count,
        baseline_mean_trade_bps: $r.stress_gate.baseline.mean_trade_return_bps,
        stressed_mean_trade_bps: $r.stress_gate.stressed.mean_trade_return_bps,
        baseline_net_pnl_e8: $r.stress_gate.baseline.net_pnl_e8,
        stressed_net_pnl_e8: $r.stress_gate.stressed.net_pnl_e8,
        baseline_sharpe: $r.stress_gate.baseline.annualized_sharpe,
        baseline_max_drawdown_pct: $r.stress_gate.baseline.max_drawdown_pct} end)
    } as $m
  | ([$steps[] | select(.status != "ok")
      | "step \(.name) failed (exit \(.exit_code)): \(.stderr_tail // "no stderr")"]) as $failures
  | (if ($failures | length) > 0 then {verdict: "ERROR", reasons: $failures}
     elif $replay_selected == "1" then
       {verdict: $m.replay_stress.promotion_verdict,
        reasons: (if $m.replay_stress.promotion_verdict == "REJECT" then
                    (if ($m.replay_stress.reasons | length) > 0 then $m.replay_stress.reasons
                     else ["PromotionVerdict::Reject reported no reasons"] end)
                  else [] end)}
     else {verdict: "UNGATED", reasons: []} end) as $v
  # Every selected signal-mine field is checked, so a renamed MiningVerdict field warns instead
  # of silently becoming null.
  | ([ ($m.signal_mine // {} | to_entries[] | select(.value == null) | "signal-mine report lacks .verdict.\(.key)"),
       (if $m.replay_stress != null and $m.replay_stress.stressed_mean_trade_bps == null then "replay report lacks .stress_gate.stressed.mean_trade_return_bps" else empty end),
       (if $m.inspect != null and $m.inspect.total_events == null then "inspect report lacks .total_events" else empty end)
     ]) as $warnings
  | {verdict: $v.verdict, verdict_reasons: $v.reasons,
     steps: [$steps[] | {name, status, exit_code, duration_s, report}],
     metrics: $m, warnings: $warnings}
' > "$RUN_DIR/headline.json"

CYCLE_VERDICT="$(jq -r '.verdict' "$RUN_DIR/headline.json")"
jq -r '.warnings[]' "$RUN_DIR/headline.json" | while IFS= read -r w; do mm_warn "$w"; done

case "$CYCLE_VERDICT" in
  PASS) LEDGER_VERDICT="confirmed" ;;
  REJECT) LEDGER_VERDICT="refuted" ;;
  UNGATED) LEDGER_VERDICT="inconclusive" ;;
  ERROR) LEDGER_VERDICT="invalid" ;;
  *) mm_die "internal error: unknown cycle verdict '$CYCLE_VERDICT'" ;;
esac

# --- Ledger (the only writer of ledger.jsonl is `mm ledger log`) -------------------------------
cycle_cmd="scripts/run_research_cycle.sh"
for arg in ${ORIGINAL_ARGS[@]+"${ORIGINAL_ARGS[@]}"}; do
  cycle_cmd="$cycle_cmd $(printf '%q' "$arg")"
done
run_dir_rel="${RUN_DIR#"$MM_REPO_ROOT"/}"
ledger_metrics="$(jq -c --arg run_dir "$run_dir_rel" --arg fp "$DATASET_FP" \
  '{cycle_verdict: .verdict, verdict_reasons, steps: (.steps | map({(.name): .status}) | add),
    metrics, warnings, run_dir: $run_dir, dataset_index_sha256: $fp}' "$RUN_DIR/headline.json")"
ledger_args=(ledger log --ledger "$LEDGER" --command "$cycle_cmd" --verdict "$LEDGER_VERDICT"
  --dataset "$DATASET_LABEL" --metrics-json "$ledger_metrics"
  --notes "${NOTES:+$NOTES | }run_dir=$run_dir_rel")
[[ -n "$VENUE" ]] && ledger_args+=(--venue "$VENUE")
[[ -n "$SYMBOL" ]] && ledger_args+=(--symbol "$SYMBOL")
# Run from the repo root so the ledger records this checkout's git SHA and dirty state.
if ! (cd "$MM_REPO_ROOT" && "$MM" "${ledger_args[@]}") > "$RUN_DIR/ledger_entry.json" 2> "$RUN_DIR/ledger.stderr.log"; then
  cat "$RUN_DIR/ledger.stderr.log" >&2
  mm_die "mm ledger log failed; run reports are kept in $RUN_DIR"
fi
LEDGER_RUN_ID="$(jq -r '.run_id' "$RUN_DIR/ledger_entry.json")"
GIT_SHA="$(jq -r '.git_sha' "$RUN_DIR/ledger_entry.json")"
mm_is_token "$LEDGER_RUN_ID" || mm_die "mm ledger log returned an unusable run_id '$LEDGER_RUN_ID'"

jq --arg run_id "$LEDGER_RUN_ID" --arg git_sha "$GIT_SHA" --arg run_dir "$run_dir_rel" \
  --arg dataset "$DATASET_LABEL" --arg dataset_fp "$DATASET_FP" --argjson started_ms "$STARTED_MS" \
  --arg venue "$VENUE" --arg symbol "$SYMBOL" --arg strategy "$STRATEGY" --arg notes "$NOTES" \
  --arg command "$cycle_cmd" \
  '{run_id: $run_id, started_ms: $started_ms, git_sha: $git_sha, command: $command,
    venue: (if $venue == "" then null else $venue end),
    symbol: (if $symbol == "" then null else $symbol end), strategy: $strategy,
    dataset: $dataset, dataset_index_sha256: $dataset_fp, run_dir: $run_dir,
    notes: (if $notes == "" then null else $notes end)} + .' \
  "$RUN_DIR/headline.json" > "$RUN_DIR/summary.json"
mm_log "ledger run $LEDGER_RUN_ID verdict=$CYCLE_VERDICT ($LEDGER_VERDICT) -> $RUN_DIR/summary.json"

# --- Optional publish ---------------------------------------------------------------------------
post_failed=0
if (( DO_POST == 1 )); then
  jq '
    . as $c
    | ($c.metrics.signal_mine) as $s
    | ($c.metrics.replay_stress) as $r
    | {runs: (
        [{run_id: $c.run_id, ts_ms: $c.started_ms, git_sha: $c.git_sha, kind: "research_cycle",
          venue: $c.venue, symbol: $c.symbol, dataset: $c.dataset,
          oos_ic: ($s.stacked_oos_ic // null), net_bps: ($r.stressed_mean_trade_bps // null),
          verdict: $c.verdict, verdict_reasons: $c.verdict_reasons,
          summary: {steps: $c.steps, warnings: $c.warnings, run_dir: $c.run_dir,
                    strategy: $c.strategy, notes: $c.notes}}]
        + (if $s == null then [] else
            [{run_id: "\($c.run_id).signal_mine", ts_ms: $c.started_ms, git_sha: $c.git_sha,
              kind: "signal_mine", venue: $c.venue, symbol: $c.symbol, dataset: $c.dataset,
              oos_ic: ($s.stacked_oos_ic // null), net_bps: ($s.stacked_taker_edge_bps // null),
              verdict: "UNGATED", verdict_reasons: [],
              summary: ($s + {net_bps_basis: "stacked_taker_edge_bps"})}] end)
        + (if $r == null then [] else
            [{run_id: "\($c.run_id).replay_stress", ts_ms: $c.started_ms, git_sha: $c.git_sha,
              kind: "replay_stress", venue: $c.venue, symbol: $c.symbol, dataset: $c.dataset,
              oos_ic: null, net_bps: ($r.stressed_mean_trade_bps // null),
              verdict: $r.promotion_verdict,
              verdict_reasons: (if $r.promotion_verdict == "REJECT" then
                                  (if ($r.reasons | length) > 0 then $r.reasons
                                   else ["PromotionVerdict::Reject reported no reasons"] end)
                                else [] end),
              summary: ($r + {net_bps_basis: "stress_gate.stressed.mean_trade_return_bps"})}] end)
      )}' "$RUN_DIR/summary.json" > "$RUN_DIR/post_experiments.json"
  if mm_cf_post_json /api/experiments "$RUN_DIR/post_experiments.json" "$RUN_DIR/post_response.json"; then
    mm_log "posted to /api/experiments: $(jq -c '{received, inserted, duplicates}' "$RUN_DIR/post_response.json")"
  else
    mm_warn "posting to the control plane failed; payload kept at $RUN_DIR/post_experiments.json (re-POST is idempotent)"
    post_failed=1
  fi
fi

printf '%s\n' "$RUN_DIR/summary.json"
if [[ "$CYCLE_VERDICT" == "ERROR" ]] || (( post_failed == 1 )); then
  exit 1
fi
