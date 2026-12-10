#!/usr/bin/env bash
# Behavioral tests for scripts/*.sh. External boundaries (aws, mm) are test doubles on PATH; the
# control-plane Worker is a local HTTP double (fake_control_plane.py, needs python3) reached by the
# real curl (wrapped only to log its argv). jq, zstd, openssl, gzip and the scripts are real.
#
#   scripts/tests/run_tests.sh
#
# Optional end-to-end publish checks against a running control plane (e.g. `wrangler dev`):
#   MM_TEST_CONTROL_PLANE_URL=http://127.0.0.1:8791 MM_TEST_API_TOKEN=... scripts/tests/run_tests.sh
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SCRIPTS="$(cd "$HERE/.." && pwd)"
# A failed mktemp must stop the script here: resolving "" would point T (and the EXIT
# trap's rm -rf) at the current directory.
T="$(mktemp -d "${TMPDIR:-/tmp}/mm-script-tests.XXXXXX")"
T="$(cd "$T" && pwd)"
CP_PID=""
# `wait` on the killed double returns 143; under `set -e` that would abort the trap (leaking $T)
# and become the script's exit status.
trap '[[ -z "$CP_PID" ]] || { kill "$CP_PID"; wait "$CP_PID" 2>/dev/null || true; } 2>/dev/null; rm -rf "$T"' EXIT

export PATH="$HERE/fakes:$PATH"
export FAKE_AWS_LOG="$T/aws.log" FAKE_STATE_DIR="$T/state" FAKE_MM_LOG="$T/mm.log" FAKE_CURL_LOG="$T/curl.log"
mkdir -p "$FAKE_STATE_DIR"
unset MM_CONTROL_PLANE_URL MM_TELEMETRY_URL MM_API_TOKEN

passed=0
failed=0
ok() { passed=$((passed + 1)); printf 'ok     %s\n' "$1"; }
not_ok() { failed=$((failed + 1)); printf 'NOT OK %s\n' "$1"; }
check() { # check <description> <command...>
  local desc="$1"; shift
  if "$@"; then ok "$desc"; else not_ok "$desc"; fi
}
sha() { shasum -a 256 "$1" | awk '{print $1}'; }
count_lines() { if [[ -f "$1" ]]; then wc -l < "$1" | tr -d ' '; else echo 0; fi; }
count_aws() { grep -c "^ARGV: $1" "$FAKE_AWS_LOG" 2>/dev/null || true; }

# A valid segment: MMTICK01 magic + zstd frame with content checksum (as TickWriter writes).
make_segment() {
  mkdir -p "$(dirname "$1")"
  { printf 'MMTICK01'; head -c "${2:-40000}" /dev/urandom | zstd -q -c --check; } > "$1"
}

# ================================================================================================
# sync_from_r2.sh
# ================================================================================================
export R2_BUCKET=mm-ticks R2_ENDPOINT_URL=https://example.r2.cloudflarestorage.com
export R2_ACCESS_KEY_ID=test-access-key-id R2_SECRET_ACCESS_KEY=test-secret-NEVER-IN-ARGV
export FAKE_R2_DIR="$T/r2"
export AWS_PROFILE=sso-profile-that-must-not-be-used
B="$FAKE_R2_DIR/mm-ticks"
make_segment "$B/ticks/mm-tokyo-1/2026/12/09/seg_000001.mmtick.zst"
make_segment "$B/ticks/mm-tokyo-1/2026/12/09/seg_000002.mmtick.zst"
printf 'in-progress' > "$B/ticks/mm-tokyo-1/2026/12/09/seg_000003.mmtick.zst.tmp"
DEST="$T/recordings/r2"
S1="$DEST/ticks/mm-tokyo-1/2026/12/09/seg_000001.mmtick.zst"
S2="$DEST/ticks/mm-tokyo-1/2026/12/09/seg_000002.mmtick.zst"
sync() { "$SCRIPTS/sync_from_r2.sh" --dest "$DEST" "$@" > "$T/sync.out" 2>&1; }

sync && rc=0 || rc=$?
check "sync: first run exits 0" test "$rc" -eq 0
check "sync: mirrors both finalized segments byte-for-byte" \
  bash -c "[[ \$(shasum -a 256 < '$S1') == \$(shasum -a 256 < '$B/ticks/mm-tokyo-1/2026/12/09/seg_000001.mmtick.zst') && -f '$S2' ]]"
check "sync: ignores in-progress .tmp objects" test ! -e "$DEST/ticks/mm-tokyo-1/2026/12/09/seg_000003.mmtick.zst.tmp"
check "sync: manifest records size + zstd + md5 verification for each segment" \
  test "$(jq -s '[.[] | select(.verified == ["size","zstd_frame","md5_etag"])] | length' "$DEST/.r2-sync-manifest.jsonl")" -eq 2
check "sync: R2 secret never appears in aws argv" bash -c "! grep -q 'NEVER-IN-ARGV' '$FAKE_AWS_LOG'"
check "sync: aws runs with the R2 key and without the ambient AWS_PROFILE" \
  bash -c "grep -q 'ENV: key_id=test-access-key-id profile_set=$' '$FAKE_AWS_LOG' && ! grep -q 'profile_set=yes' '$FAKE_AWS_LOG'"

cp_before="$(count_aws 's3 cp')"
sync && rc=0 || rc=$?
check "sync: second run is a no-op (exit 0, no downloads, manifest unchanged)" \
  test "$rc" -eq 0 -a "$(count_aws 's3 cp')" -eq "$cp_before" -a "$(count_lines "$DEST/.r2-sync-manifest.jsonl")" -eq 2

local_sha="$(sha "$S1")"
make_segment "$B/ticks/mm-tokyo-1/2026/12/09/seg_000001.mmtick.zst" 41000
sync && rc=0 || rc=$?
check "sync: remote object changed after sync is a conflict (exit 1)" test "$rc" -eq 1
check "sync: conflicting local copy is left untouched" test "$(sha "$S1")" = "$local_sha"
check "sync: conflict is reported by key" grep -q "CONFLICT ticks/mm-tokyo-1/2026/12/09/seg_000001.mmtick.zst" "$T/sync.out"

# Fresh bucket for verification failures.
export R2_BUCKET=mm-ticks-verify
B2="$FAKE_R2_DIR/mm-ticks-verify"
DEST="$T/recordings-verify/r2"
make_segment "$B2/ticks/good.mmtick.zst"
{ printf 'MMTICK01'; head -c 30000 /dev/urandom | zstd -q -c --check | head -c 9000; } > "$B2/ticks/truncated.mmtick.zst"
make_segment "$B2/ticks/meta_ok.mmtick.zst"
jq -n --arg s "$(sha "$B2/ticks/meta_ok.mmtick.zst")" '{sha256: $s}' > "$B2/ticks/meta_ok.mmtick.zst.meta.json"
make_segment "$B2/ticks/meta_bad.mmtick.zst"
jq -n '{sha256: "0000000000000000000000000000000000000000000000000000000000000000"}' > "$B2/ticks/meta_bad.mmtick.zst.meta.json"
make_segment "$B2/ticks/multipart.mmtick.zst"
printf 'deadbeefdeadbeefdeadbeefdeadbeef-3' > "$B2/ticks/multipart.mmtick.zst.etag"
jq -n '[{key: "ticks/../../escape.mmtick.zst", size: 10, etag: "\"x\""}]' > "$FAKE_R2_DIR/mm-ticks-verify.extra.json"

sync && rc=0 || rc=$?
check "sync: verification failures make the run exit 1" test "$rc" -eq 1
check "sync: a truncated zstd segment is quarantined, never placed" \
  bash -c "[[ ! -e '$DEST/ticks/truncated.mmtick.zst' ]] && ls '$DEST/.quarantine/ticks/' | grep -q '^truncated.mmtick.zst\.'"
check "sync: x-amz-meta-sha256 is verified when present" \
  test "$(jq -rs '[.[] | select(.key == "ticks/meta_ok.mmtick.zst")][0].verified | index("sha256_metadata") != null' "$DEST/.r2-sync-manifest.jsonl")" = true
check "sync: a wrong x-amz-meta-sha256 quarantines the segment" test ! -e "$DEST/ticks/meta_bad.mmtick.zst"
check "sync: multipart ETag skips md5 but still verifies size + zstd" \
  test "$(jq -cs '[.[] | select(.key == "ticks/multipart.mmtick.zst")][0].verified' "$DEST/.r2-sync-manifest.jsonl")" = '["size","zstd_frame"]'
check "sync: path-traversal keys are rejected and nothing escapes the mirror" \
  bash -c "grep -q 'UNSAFE key rejected' '$T/sync.out' && [[ ! -e '$T/escape.mmtick.zst' && ! -e '$T/recordings-verify/escape.mmtick.zst' ]]"
# Global options (--endpoint-url ...) precede the subcommand in the logged argv, so match it anywhere.
check "sync: R2 objects are never modified (read-only calls only)" \
  bash -c "! grep -Eq ' s3 (rm|mv|sync) | s3 cp [^ ]+ s3://| s3api (delete|put|copy)' '$FAKE_AWS_LOG'"

export R2_BUCKET=mm-ticks-sha
B3="$FAKE_R2_DIR/mm-ticks-sha"
DEST="$T/recordings-sha/r2"
make_segment "$B3/ticks/no_sha.mmtick.zst"
sync --require-sha256 && rc=0 || rc=$?
check "sync: --require-sha256 refuses segments without a SHA-256 reference" \
  bash -c "[[ $rc -eq 1 && ! -e '$DEST/ticks/no_sha.mmtick.zst' ]]"

# head-object failing for one segment (download path and adopt path) must not abort the rest.
export R2_BUCKET=mm-ticks-head
B4="$FAKE_R2_DIR/mm-ticks-head"
DEST="$T/recordings-head/r2"
for name in seg_a seg_b seg_d seg_e; do make_segment "$B4/ticks/$name.mmtick.zst"; done
touch "$B4/ticks/seg_a.mmtick.zst.head-fail" "$B4/ticks/seg_d.mmtick.zst.head-fail"
mkdir -p "$DEST/ticks" && cp "$B4/ticks/seg_d.mmtick.zst" "$DEST/ticks/seg_d.mmtick.zst"
sync && rc=0 || rc=$?
check "sync: a failing head-object is counted and the remaining segments still sync" \
  bash -c "[[ $rc -eq 1 && -f '$DEST/ticks/seg_b.mmtick.zst' && -f '$DEST/ticks/seg_e.mmtick.zst' && ! -e '$DEST/ticks/seg_a.mmtick.zst' ]] \
    && grep -q 'head-object failed for ticks/seg_a.mmtick.zst' '$T/sync.out' \
    && grep -q 'head-object failed for ticks/seg_d.mmtick.zst' '$T/sync.out' && grep -q 'downloaded=2 .* failed=2 ' '$T/sync.out'"

# ================================================================================================
# run_research_cycle.sh
# ================================================================================================
export MM_EXPERIMENTS_DIR="$T/experiments"
REC="$T/cycle-recordings"
make_segment "$REC/ticks/mm-tokyo-1/2026/12/08/seg_a.mmtick.zst" 2000
make_segment "$REC/ticks/mm-tokyo-1/2026/12/09/seg_b.mmtick.zst" 2000
LEDGER="$MM_EXPERIMENTS_DIR/ledger.jsonl"
cycle() {
  "$SCRIPTS/run_research_cycle.sh" --mm-bin "$HERE/fakes/mm" --input "$REC" \
    --venue gate-futures --symbol BTC-USDT "$@" > "$T/cycle.out" 2> "$T/cycle.err"
}
last_summary() { tail -n 1 "$T/cycle.out"; }

FAKE_MM_VERDICT=reject cycle --notes "H-042 lead-lag maker on gate" && rc=0 || rc=$?
S="$(last_summary)"
check "cycle: REJECT run exits 0 (a refuted idea is a result, not a failure)" test "$rc" -eq 0
check "cycle: summary carries REJECT with the PromotionVerdict reasons" \
  test "$(jq -c '[.verdict, .verdict_reasons]' "$S")" = '["REJECT",["stressed net pnl <= 0","baseline t-stat 0.9 < 1.5"]]'
check "cycle: every step wrote a JSON report" \
  bash -c "for s in inspect profile zoom lead-lag signal-mine replay-stress; do jq -e . \"\$(dirname '$S')/\$s.json\" >/dev/null || exit 1; done"
check "cycle: steps read a flat dataset view of all nested segments" \
  bash -c "[[ \$(ls \"\$(dirname '$S')/dataset\" | wc -l | tr -d ' ') -eq 2 ]] && grep -q \"^inspect --input \$(dirname '$S')/dataset --json\" '$FAKE_MM_LOG'"
check "cycle: exactly one ledger entry, verdict refuted, linked to the run" \
  bash -c "[[ \$(wc -l < '$LEDGER' | tr -d ' ') -eq 1 ]] && [[ \$(jq -r .verdict '$LEDGER') == refuted ]] && [[ \$(jq -r .run_id '$LEDGER') == \$(jq -r .run_id '$S') ]]"
check "cycle: ledger metrics carry the signal-mine OOS IC and cycle verdict" \
  test "$(jq -c '[.metrics_json.cycle_verdict, .metrics_json.metrics.signal_mine.stacked_oos_ic]' "$LEDGER")" = '["REJECT",0.034]'
check "cycle: summary carries the current signal-mine edge and t-stat fields, with no warnings" \
  test "$(jq -c '(.metrics.signal_mine | [.stacked_maker_upper_bound_bps, .test_mean_spread_bps,
    .stacked_gross_pnl_nw_tstat, .stacked_taker_net_nw_tstat]) + [.warnings]' "$S")" = '[0.4,1.2,2.1,-0.8,[]]'

first_line="$(head -n 1 "$LEDGER")"
FAKE_MM_VERDICT=pass cycle --steps inspect,replay-stress && rc=0 || rc=$?
S="$(last_summary)"
check "cycle: PASS run maps to ledger verdict confirmed" \
  bash -c "[[ $rc -eq 0 && \$(jq -r .verdict '$S') == PASS && \$(tail -n 1 '$LEDGER' | jq -r .verdict) == confirmed ]]"
check "cycle: ledger is append-only (earlier entry byte-identical)" \
  bash -c "[[ \$(wc -l < '$LEDGER' | tr -d ' ') -eq 2 && \"\$(head -n 1 '$LEDGER')\" == '$first_line' ]]"

FAKE_MM_FAIL=signal-mine cycle && rc=0 || rc=$?
S="$(last_summary)"
check "cycle: a failed step makes the cycle ERROR and exit 1" \
  bash -c "[[ $rc -eq 1 && \$(jq -r .verdict '$S') == ERROR ]]"
check "cycle: ERROR reasons name the failing step and its stderr" \
  bash -c "jq -r '.verdict_reasons[0]' '$S' | grep -q 'step signal-mine failed (exit 2): fake signal-mine: insufficient samples'"
check "cycle: ERROR runs are still logged (ledger verdict invalid)" test "$(tail -n 1 "$LEDGER" | jq -r .verdict)" = invalid

runs_before="$(ls "$MM_EXPERIMENTS_DIR/runs" | wc -l | tr -d ' ')"
ledger_before="$(count_lines "$LEDGER")"
FAKE_MM_MISSING=zoom cycle && rc=0 || rc=$?
check "cycle: a build missing a subcommand fails before running anything" \
  bash -c "[[ $rc -eq 1 && \$(ls '$MM_EXPERIMENTS_DIR/runs' | wc -l | tr -d ' ') -eq $runs_before && \$(wc -l < '$LEDGER' | tr -d ' ') -eq $ledger_before ]] && grep -q \"no 'zoom' subcommand\" '$T/cycle.err'"
cycle --steps inspect,signal-mine,inspect && rc=0 || rc=$?
check "cycle: duplicate steps are rejected" bash -c "[[ $rc -eq 1 ]] && grep -q 'listed twice' '$T/cycle.err'"
cycle --post && rc=0 || rc=$?
check "cycle: --post without control-plane env fails before running" \
  bash -c "[[ $rc -eq 1 && \$(wc -l < '$LEDGER' | tr -d ' ') -eq $ledger_before ]] && grep -q 'MM_CONTROL_PLANE_URL (or MM_TELEMETRY_URL)' '$T/cycle.err'"
MM_CONTROL_PLANE_URL=https://cp.example.test MM_API_TOKEN='short token' cycle --post && rc=0 || rc=$?
check "cycle: --post with a malformed token fails before running" \
  bash -c "[[ $rc -eq 1 && \$(wc -l < '$LEDGER' | tr -d ' ') -eq $ledger_before ]] && grep -q 'MM_API_TOKEN must be printable ASCII' '$T/cycle.err'"
# A newline inside the token would end curl's `--config -` header line and start a new directive.
MM_CONTROL_PLANE_URL=https://cp.example.test MM_API_TOKEN=$'0123456789abcdef\nurl="http://evil.example"' \
  cycle --post && rc=0 || rc=$?
check "cycle: --post with a newline inside the token fails before running" \
  bash -c "[[ $rc -eq 1 && \$(wc -l < '$LEDGER' | tr -d ' ') -eq $ledger_before ]] && grep -q 'MM_API_TOKEN must be printable ASCII' '$T/cycle.err'"

# A frozen <run>/dataset view (symlinks) is a valid input, so two strategies can share one segment set.
FAKE_MM_VERDICT=reject cycle --steps inspect && rc=0 || rc=$?
FROZEN="$(dirname "$(last_summary)")/dataset"
"$SCRIPTS/run_research_cycle.sh" --mm-bin "$HERE/fakes/mm" --input "$FROZEN" --steps inspect \
  > "$T/cycle.out" 2> "$T/cycle.err" && rc=0 || rc=$?
S="$(last_summary)"
check "cycle: re-runs on an earlier run's frozen dataset view" \
  bash -c "[[ $rc -eq 0 && \$(ls \"\$(dirname '$S')/dataset\" | wc -l | tr -d ' ') -eq 2 ]] && [[ \$(jq -r .verdict '$S') == UNGATED ]]"
DANGLING="$T/dangling-input"
mkdir -p "$DANGLING" && ln -s "$T/does-not-exist.mmtick.zst" "$DANGLING/gone.mmtick.zst"
"$SCRIPTS/run_research_cycle.sh" --mm-bin "$HERE/fakes/mm" --input "$DANGLING" --steps inspect \
  > "$T/cycle.out" 2> "$T/cycle.err" && rc=0 || rc=$?
check "cycle: a dangling segment symlink fails the cycle loudly" \
  bash -c "[[ $rc -eq 1 ]] && grep -q 'dangling symlink' '$T/cycle.err'"

# An mm build whose MiningVerdict lacks a field the summary selects (schema drift).
cat > "$T/mm-drifted" <<EOF
#!/usr/bin/env bash
set -euo pipefail
if [[ "\${1:-}" == signal-mine && " \$* " != *" --help "* ]]; then
  "$HERE/fakes/mm" "\$@" | jq -c 'del(.verdict.test_mean_spread_bps)'
else
  exec "$HERE/fakes/mm" "\$@"
fi
EOF
chmod +x "$T/mm-drifted"
"$SCRIPTS/run_research_cycle.sh" --mm-bin "$T/mm-drifted" --input "$REC" --venue gate-futures \
  --symbol BTC-USDT --steps signal-mine > "$T/cycle.out" 2> "$T/cycle.err" && rc=0 || rc=$?
S="$(last_summary)"
check "cycle: a signal-mine field missing from the report is warned about by name" \
  bash -c "[[ $rc -eq 0 ]] && grep -q 'signal-mine report lacks .verdict.test_mean_spread_bps' '$T/cycle.err' \
    && [[ \$(jq -c '.warnings' '$S') == '[\"signal-mine report lacks .verdict.test_mean_spread_bps\"]' ]]"

# ================================================================================================
# run_tokyo_probe.sh + probe_to_api.jq
# ================================================================================================
# Artifact shaped like mm-probe's EndpointReport list, padded with incompressible notes so the
# gzip spans several 16 KiB SSM chunks.
PROBE_FIXTURE="$T/probe-fixture.json"
jq -n --rawfile pad <(head -c 60000 /dev/urandom | od -An -tx1 | tr -d ' \n') '{
  endpoints: [
    {venue: "BinanceFutures", url: "wss://fstream.binance.com/ws", host: "fstream.binance.com", note: $pad[0:20000],
     per_ip: [
       {addr: "13.112.155.21:443", tcp_connect: {n: 20, min_ns: 380000, p50_ns: 412000, p95_ns: 500000, max_ns: 900000},
        tls_handshake: {n: 20, min_ns: 1000000, p50_ns: 1204000, p95_ns: 1500000, max_ns: 2000000},
        http_warm: {n: 20, min_ns: 800000, p50_ns: 911000, p95_ns: 1000000, max_ns: 1200000},
        http_status: 200, fingerprint: {edge: {provider: "cloud_front", pop: "NRT57-P3"}}, failures: []},
       {addr: "54.65.201.7:443", tcp_connect: null, tls_handshake: null, http_warm: null, http_status: null,
        fingerprint: null, failures: [{sample: 0, stage: "tcp_connect", kind: "timeout", detail: "2000ms"}]}
     ]},
    {venue: "DydxV4", url: "https://indexer.dydx.trade", host: "indexer.dydx.trade", note: $pad[20000:40000],
     per_ip: [{addr: "[2600:9000:2156:c00::1f]:443", tcp_connect: {n: 5, min_ns: 3000000, p50_ns: 3750000, p95_ns: 4000000, max_ns: 4100000},
               fingerprint: {edge: {provider: "cloudflare", colo: "NRT"}}, failures: []}]},
    {venue: null, url: "https://dead.example.com", host: "dead.example.com", note: $pad[40000:60000],
     dns_error: {stage: "dns", kind: "not_found", detail: "NXDOMAIN"}, per_ip: []}
  ]}' > "$PROBE_FIXTURE"
export FAKE_PROBE_ARTIFACT="$PROBE_FIXTURE"
PROBES_DIR="$MM_EXPERIMENTS_DIR/probes"
probe() {
  "$SCRIPTS/run_tokyo_probe.sh" "$@" > "$T/probe.out" 2> "$T/probe.err"
}
PROBE_ARGS=(endpoints --instance-id i-0123456789abcdef0 --profile personal --region ap-northeast-1)

rm -f "$FAKE_STATE_DIR"/ssm_counter
probe "${PROBE_ARGS[@]}" -- --venues binance-futures --samples 20 && rc=0 || rc=$?
artifact="$(tail -n 1 "$T/probe.out")"
check "probe: run exits 0 and saves the artifact under experiments/probes" \
  bash -c "[[ $rc -eq 0 && '$artifact' == '$PROBES_DIR'/*-endpoints.json ]]"
check "probe: multi-chunk transfer reassembles the artifact byte-for-byte" \
  bash -c "[[ \$(shasum -a 256 < '$artifact') == \$(shasum -a 256 < '$PROBE_FIXTURE') ]] && [[ \$(cat '$FAKE_STATE_DIR/ssm_counter') -ge 3 ]]"
check "probe: the generated remote script parses and pins the probe with taskset" \
  bash -c "bash -n '$FAKE_STATE_DIR/remote-script.sh' && grep -q 'taskset -c \"\$CPU\"' '$FAKE_STATE_DIR/remote-script.sh' && grep -q '^CPU=2$' '$FAKE_STATE_DIR/remote-script.sh'"
check "probe: the remote script runs mm as the unprivileged mm-probe account, never the legacy mm" \
  bash -c "grep -q 'runuser -u mm-probe -- timeout' '$FAKE_STATE_DIR/remote-script.sh' && ! grep -qE 'runuser -u mm |-o mm -g mm ' '$FAKE_STATE_DIR/remote-script.sh'"
check "probe: extra mm probe args reach the remote script" \
  grep -q '^ARGS=( --venues binance-futures --samples 20 )$' "$FAKE_STATE_DIR/remote-script.sh"
check "probe: remote script refuses to share a core with a live engine unless allowed" \
  grep -q 'is used by active $unit' "$FAKE_STATE_DIR/remote-script.sh"
check "probe: metadata records host, region and digest" \
  test "$(jq -c '[.host, .aws_region, .kind]' "${artifact%.json}.meta.json")" = '["mm-tokyo-1","ap-northeast-1","endpoints"]'

before="$(ls "$PROBES_DIR" | wc -l | tr -d ' ')"
rm -f "$FAKE_STATE_DIR"/ssm_counter
FAKE_SSM_CORRUPT_CHUNK=1 probe "${PROBE_ARGS[@]}" && rc=0 || rc=$?
check "probe: a corrupted chunk fails the run and saves nothing" \
  bash -c "[[ $rc -eq 1 && \$(ls '$PROBES_DIR' | wc -l | tr -d ' ') -eq $before ]] && grep -q 'SHA-256 mismatch' '$T/probe.err'"

calls_before="$(grep -c '^ARGV' "$FAKE_AWS_LOG")"
probe endpoints --instance-id i-bad --profile personal --region ap-northeast-1 && rc=0 || rc=$?
check "probe: malformed instance id is rejected before any AWS call" \
  bash -c "[[ $rc -eq 1 && \$(grep -c '^ARGV' '$FAKE_AWS_LOG') -eq $calls_before ]]"
probe "${PROBE_ARGS[@]}" -- '--venues=x;reboot' && rc=0 || rc=$?
check "probe: shell metacharacters in extra args are rejected" \
  bash -c "[[ $rc -eq 1 && \$(grep -c '^ARGV' '$FAKE_AWS_LOG') -eq $calls_before ]]"
probe "${PROBE_ARGS[@]}" --post && rc=0 || rc=$?
check "probe: --post without control-plane env fails before touching the host" \
  bash -c "[[ $rc -eq 1 && \$(grep -c '^ARGV' '$FAKE_AWS_LOG') -eq $calls_before ]]"
probe markets --instance-id i-0123456789abcdef0 --profile personal --region ap-northeast-1 --post && rc=0 || rc=$?
check "probe: markets results cannot be posted to /api/probes" bash -c "[[ $rc -eq 1 ]] && grep -q 'markets results have no /api/probes mapping' '$T/probe.err'"

mapped="$(jq --arg kind endpoints -f "$SCRIPTS/lib/probe_to_api.jq" "$PROBE_FIXTURE")"
check "probe map: one row per resolved IP, venue ids normalized to VenueId::as_str" \
  test "$(jq -c '[.rows[] | [.venue, .ip]]' <<< "$mapped")" = '[["binance-futures","13.112.155.21"],["binance-futures","54.65.201.7"],["dydx-v4","2600:9000:2156:c00::1f"]]'
check "probe map: latencies convert ns -> ms and edge POPs come from the fingerprint" \
  test "$(jq -c '.rows[0] | [.tcp_p50_ms, .tls_p50_ms, .origin_p50_ms, .status_code, .edge_pop]' <<< "$mapped")" = '[0.412,1.204,0.911,200,"NRT57-P3"]'
check "probe map: a dead IP keeps null latency and an explicit error" \
  test "$(jq -c '.rows[1] | [.tcp_p50_ms, .error]' <<< "$mapped")" = '[null,"tcp_connect timeout: 2000ms"]'
check "probe map: hosts that never resolved are reported as skipped, not dropped silently" \
  test "$(jq -c '.skipped' <<< "$mapped")" = '[{"endpoint":"https://dead.example.com","reason":"dns not_found: NXDOMAIN"}]'
race_fixture='{"venue":"BinanceFutures","contested_keys":500,"contenders":[
  {"label":"a","endpoint":{"kind":"url","url":"wss://fstream.binance.com/ws"},"addr":"13.112.155.21:443","conn":{"last_error":null},"race":{"win_rate":0.714,"lead":{"n":300,"p50_us":182.5,"p95_us":400,"p99_us":800,"max_us":900}}},
  {"label":"b","endpoint":{"kind":"adapter","url_idx":0,"host":"fstream.binance.com"},"addr":"54.65.201.7:443","conn":{"last_error":"reset"},"race":{"win_rate":null,"lead":null}},
  {"label":"c","endpoint":{"kind":"adapter","url_idx":0,"host":null},"addr":null,"conn":{"last_error":"tls handshake failed"},"race":{"win_rate":null}}]}'
race_mapped="$(jq --arg kind ws_race -f "$SCRIPTS/lib/probe_to_api.jq" <<< "$race_fixture")"
check "probe map: ws-race win rate becomes a percentage with lead p50" \
  test "$(jq -c '.rows[0] | [.venue, .ip, .ws_win_pct, .ws_lead_p50_us]' <<< "$race_mapped")" = '["binance-futures","13.112.155.21",71.39999999999999,182.5]'
check "probe map: a race contender with no wins carries its connection error" \
  test "$(jq -c '[.rows[1].error, .skipped[0].reason]' <<< "$race_mapped")" = '["reset","tls handshake failed"]'

# The real mm-probe envelope keeps the report under .report; header-derived values are untrusted.
long_pop="cache-$(printf 'n%.0s' $(seq 1 90))"
env_fixture='{"tool":"mm-probe","command":"endpoints","report":{"search":null,"endpoints":[
  {"venue":"BybitLinear","url":"wss://stream.bybit.com/v5/public/linear","per_ip":[
    {"addr":"1.2.3.4:443","tcp_connect":{"p50_ns":400000},"fingerprint":{"edge":{"provider":"cloud_front","pop":"NRT57-P3, IAD89-C1"}}},
    {"addr":"1.2.3.5:443","tcp_connect":{"p50_ns":400000},"fingerprint":{"edge":{"provider":"cloud_front","pop":"(proxy) NRT"}}},
    {"addr":"1.2.3.6:443","tcp_connect":{"p50_ns":400000},"fingerprint":{"edge":{"provider":"fastly","pop":"'"$long_pop"'"}}},
    {"addr":"1.2.3.6:8443","tcp_connect":{"p50_ns":500000},"fingerprint":null}]}]}}'
env_mapped="$(jq --arg kind endpoints -f "$SCRIPTS/lib/probe_to_api.jq" <<< "$env_fixture")"
check "probe map: reads the report inside the mm-probe envelope" \
  test "$(jq -c '[.rows[] | .ip]' <<< "$env_mapped")" = '["1.2.3.4","1.2.3.5","1.2.3.6"]'
check "probe map: edge POPs are cut to a token the control plane accepts (or the provider)" \
  test "$(jq -c --arg re '^[A-Za-z0-9][A-Za-z0-9._:@/+=-]*$' \
    '[.rows[0].edge_pop, .rows[1].edge_pop, (.rows[2].edge_pop | test($re) and length == 64)]' <<< "$env_mapped")" = '["NRT57-P3","cloud_front",true]'
check "probe map: a repeated (venue, endpoint, ip) is reported as skipped, first row kept" \
  bash -c "jq -e '.rows[2].tcp_p50_ms == 0.4 and (.skipped | length) == 1 and (.skipped[0].reason | startswith(\"duplicate (venue, endpoint, ip)\"))' <<< '$env_mapped' >/dev/null"
jq --arg kind ws_race -f "$SCRIPTS/lib/probe_to_api.jq" <<< "$env_fixture" > /dev/null 2> "$T/map.err" && rc=0 || rc=$?
check "probe map: an artifact of the other kind fails loudly instead of mapping nothing" \
  bash -c "[[ $rc -ne 0 ]] && grep -q 'no race report' '$T/map.err'"

long_err="$(printf 'e%.0s' $(seq 1 700))"
multi_conn='{"report":{"venue":"BinanceFutures","contested_keys":10,"contenders":[
  {"label":"fstream.binance.com@13.1.1.1#0","endpoint":{"kind":"adapter","url_idx":0,"host":null},"addr":"13.1.1.1:443","conn":{"last_error":null},"race":{"win_rate":0.6,"lead":{"p50_us":5}}},
  {"label":"fstream.binance.com@13.1.1.1#1","endpoint":{"kind":"adapter","url_idx":0,"host":null},"addr":"13.1.1.1:443","conn":{"last_error":"'"$long_err"'"},"race":{"win_rate":null}},
  {"label":"fstream-mm.binance.com@13.2.2.2#0","endpoint":{"kind":"adapter","url_idx":0,"host":"fstream-mm.binance.com"},"addr":"13.2.2.2:443","conn":{},"race":{"win_rate":0.3,"lead":null}},
  {"label":"fstream-mm.binance.com@13.2.2.2#1","endpoint":{"kind":"adapter","url_idx":0,"host":"fstream-mm.binance.com"},"addr":"13.2.2.2:443","conn":{},"race":{"win_rate":0.1,"lead":null}}]}}'
multi_mapped="$(jq --arg kind ws_race -f "$SCRIPTS/lib/probe_to_api.jq" <<< "$multi_conn")"
check "probe map: --conns-per-endpoint > 1 contenders keep distinct keys (their labels)" \
  test "$(jq -c '[.rows[] | .endpoint]' <<< "$multi_mapped")" = '["fstream.binance.com@13.1.1.1#0","fstream.binance.com@13.1.1.1#1","fstream-mm.binance.com@13.2.2.2#0","fstream-mm.binance.com@13.2.2.2#1"]'
check "probe map: a long race connection error is cut to fit the control plane" \
  test "$(jq '.rows[1].error | length' <<< "$multi_mapped")" -eq 500
# Two --urls on one host and IP: their labels (`<host>@<ip>#<k>`) are identical across the URLs.
url_a='wss://fstream.binance.com/ws/btcusdt@bookTicker'
url_b='wss://fstream.binance.com/stream?streams=btcusdt@bookTicker'
multi_url="$(jq -n --arg a "$url_a" --arg b "$url_b" '{report: {venue: "BinanceFutures", contested_keys: 10,
  contenders: [[$a, 0, 0.4], [$a, 1, 0.2], [$b, 0, 0.3], [$b, 1, 0.1]] | map(
    {label: "fstream.binance.com@13.1.1.1#\(.[1])", endpoint: {kind: "url", url: .[0]},
     addr: "13.1.1.1:443", conn: {}, race: {win_rate: .[2], lead: null}})}}')"
multi_url_mapped="$(jq --arg kind ws_race -f "$SCRIPTS/lib/probe_to_api.jq" <<< "$multi_url")"
check "probe map: --conns-per-endpoint > 1 on two --urls of one host keeps every contender distinct" \
  test "$(jq -c '[[.rows[] | .endpoint], .skipped]' <<< "$multi_url_mapped")" = \
    "$(jq -nc --arg a "$url_a" --arg b "$url_b" '[["\($a)#0", "\($a)#1", "\($b)#0", "\($b)#1"], []]')"

remote_args() { bash -c "$(grep '^ARGS=' "$FAKE_STATE_DIR/remote-script.sh")"'; printf "%s\n" "${ARGS[@]}"'; }
url_arg='wss://fstream.binance.com/stream?streams=btcusdt@bookTicker&timeUnit=MICROSECOND'
probe "${PROBE_ARGS[@]}" --out-dir "$T/probes-args" -- --urls "$url_arg" --resolve 'ws.example.com=[2600:9000::1]:443' && rc=0 || rc=$?
check "probe: URL query strings and [IPv6] arguments reach the remote script unchanged" \
  test "$rc:$(remote_args)" = "0:$(printf '%s\n' --urls "$url_arg" --resolve 'ws.example.com=[2600:9000::1]:443')"

# ================================================================================================
# secrets/mmkeys.py write-env / push-aws / status against a fake Keychain (fakes/security)
# ================================================================================================
if command -v python3 >/dev/null 2>&1; then
  export FAKE_KEYCHAIN_DIR="$T/keychain"
  KC="$FAKE_KEYCHAIN_DIR/rust_crypto_mm"
  mkdir -p "$KC"
  kc_put() { printf '%s\n' "$2" > "$KC/$1"; }
  mmkeys() { python3 -I "$SCRIPTS/secrets/mmkeys.py" "$@"; }
  env_names() { sed -n 's/^\([A-Z][A-Z0-9_]*\)=.*/\1/p' "$1" | sort | tr '\n' ' '; }
  # Host-scoped trading entries, one Keychain-only token, and every (optional) R2 entry.
  kc_put AGENT_EVM_ADDRESS 0xa11ce
  kc_put AGENT_EVM_PRIVATE_KEY 0xkey-NEVER-PRINTED-1
  kc_put LIGHTER_L1_ADDRESS 0xb0b
  kc_put BYBIT_OAUTH_REFRESH_TOKEN oauth-NEVER-EXPORTED
  kc_put R2_BUCKET mm-ticks
  kc_put R2_ACCOUNT_ID acct-NEVER-PRINTED-2
  kc_put R2_ENDPOINT_URL https://acct-NEVER-PRINTED-2.r2.cloudflarestorage.com
  kc_put R2_ACCESS_KEY_ID r2id-NEVER-PRINTED-3
  kc_put R2_SECRET_ACCESS_KEY r2secret-NEVER-PRINTED-4
  HOST_NAMES='AGENT_EVM_ADDRESS AGENT_EVM_PRIVATE_KEY LIGHTER_L1_ADDRESS '
  R2_NAMES='R2_ACCESS_KEY_ID R2_ACCOUNT_ID R2_BUCKET R2_ENDPOINT_URL R2_SECRET_ACCESS_KEY '

  mmkeys write-env "$T/env.local" > "$T/mmkeys.out" 2>&1 && rc=0 || rc=$?
  check "mmkeys write-env: .env.local gets the host entries plus every R2 entry (0600)" \
    test "$rc:$(env_names "$T/env.local"):$(ls -l "$T/env.local" | cut -c1-10)" = "0:$HOST_NAMES$R2_NAMES:-rw-------"
  check "mmkeys write-env: R2 values are written intact" \
    grep -qx 'R2_ENDPOINT_URL=https://acct-NEVER-PRINTED-2.r2.cloudflarestorage.com' "$T/env.local"

  : > "$FAKE_AWS_LOG"
  mmkeys push-aws --secret-id arn:aws:secretsmanager:ap-northeast-1:000000000000:secret:mm/trading-keys \
    --profile personal --region ap-northeast-1 >> "$T/mmkeys.out" 2>&1 && rc=0 || rc=$?
  check "mmkeys push-aws: trading-keys (-> /etc/mm/trading.env) gets the host entries and no R2 entry" \
    test "$rc:$(jq -r 'keys | join(" ")' "$FAKE_STATE_DIR/secretsmanager-put.json") " = "0:$HOST_NAMES"
  check "mmkeys push-aws: secret values never reach aws argv" bash -c "! grep -q 'NEVER-PRINTED' '$FAKE_AWS_LOG'"

  mmkeys status >> "$T/mmkeys.out" 2>&1 && rc=0 || rc=$?
  check "mmkeys status: R2 entries are listed as .env.local-only, secrets by length" \
    bash -c "[[ $rc -eq 0 ]] && grep -Eq '^R2_BUCKET +mm-ticks +\[keychain\+\.env\.local\]$' '$T/mmkeys.out' \
      && grep -Eq '^R2_SECRET_ACCESS_KEY +set \(24 chars\) +\[keychain\+\.env\.local\]$' '$T/mmkeys.out'"
  check "mmkeys: no secret value is ever printed (write-env, push-aws, status)" \
    bash -c "! grep -qE 'NEVER-(PRINTED|EXPORTED)' '$T/mmkeys.out'"

  rm -f "$KC"/R2_*
  mmkeys write-env "$T/env-no-r2.local" > "$T/mmkeys.out" 2>&1 && rc=0 || rc=$?
  check "mmkeys write-env: R2 entries are optional (absent ones are skipped, not an error)" \
    test "$rc:$(env_names "$T/env-no-r2.local")" = "0:$HOST_NAMES"
else
  printf 'SKIP   mmkeys.py checks (python3 not found)\n'
fi

# ================================================================================================
# --post against a local control-plane double (real curl, real HTTP)
# ================================================================================================
if command -v python3 >/dev/null 2>&1; then
  : > "$T/cp.log"
  python3 -I "$HERE/fake_control_plane.py" "$T/cp.log" "$T/cp.port" &
  CP_PID=$!
  for _ in $(seq 1 100); do [[ -s "$T/cp.port" ]] && break; sleep 0.1; done
  [[ -s "$T/cp.port" ]] || { echo "fake control plane did not start" >&2; exit 1; }
  CP_URL="http://127.0.0.1:$(cat "$T/cp.port")"
  # Printable ASCII with the characters curl's config syntax treats specially.
  SPECIAL_TOKEN='Tok"en\with$pecial!chars-0123456789'

  # 300 dead IPs whose failure text is control-character junk (6 bytes per char once JSON-encoded),
  # then 300 healthy IPs: 250 of the former exceed the byte cap, 250 of the latter do not.
  BIG_FIXTURE="$T/probe-big.json"
  jq -n '{tool: "mm-probe", command: "endpoints", report: {search: null, endpoints: [
    {venue: "BinanceFutures", url: "wss://fstream.binance.com/ws",
     per_ip: [range(0; 300) | {addr: "10.1.\(. / 256 | floor).\(. % 256):443", tcp_connect: null,
                               failures: [{stage: "http", kind: "status", detail: ("\u001f" * 490)}]}]},
    {venue: "BybitLinear", url: "wss://stream.bybit.com/v5/public/linear",
     per_ip: [range(0; 300) | {addr: "10.2.\(. / 256 | floor).\(. % 256):443", tcp_connect: {p50_ns: 400000}}]}]}}' \
    > "$BIG_FIXTURE"
  rm -f "$FAKE_STATE_DIR"/ssm_counter
  FAKE_PROBE_ARTIFACT="$BIG_FIXTURE" MM_TELEMETRY_URL="$CP_URL" MM_API_TOKEN="$SPECIAL_TOKEN" \
    probe "${PROBE_ARGS[@]}" --post --out-dir "$T/probes-post" && rc=0 || rc=$?
  jq -s '[.[] | select(.path == "/api/probes")]' "$T/cp.log" > "$T/probe-posts.json"
  check "probe --post: the run is published (exit 0)" test "$rc" -eq 0
  check "probe --post: every request stays within 250 rows and 500000 bytes" \
    test "$(jq '[.[] | select((.keys | length) > 250 or .bytes > 500000)] | length' "$T/probe-posts.json")" -eq 0
  check "probe --post: large rows shrink a request below 250 rows (byte cap), small rows fill it" \
    test "$(jq -c '[.[] | .keys | length]' "$T/probe-posts.json")" = '[125,125,250,100]'
  check "probe --post: all 600 rows land exactly once under one run_id" \
    test "$(jq -c '[([.[].keys[]] | length), ([.[].keys[] | tojson] | unique | length), ([.[].run_id] | unique | length)]' "$T/probe-posts.json")" = '[600,600,1]'
  check "probe --post: MM_TELEMETRY_URL works as the control-plane URL" grep -q 'using MM_TELEMETRY_URL' "$T/probe.err"
  check "probe --post: a token with quotes and backslashes arrives intact" \
    test "$(jq -r --arg want "Bearer $SPECIAL_TOKEN" '[.[] | .authorization == $want] | all' "$T/probe-posts.json")" = true
  check "probe --post: the token never appears in curl argv" bash -c "! grep -qF 'pecial!chars' '$FAKE_CURL_LOG'"

  MM_CONTROL_PLANE_URL="$CP_URL/" MM_API_TOKEN="  $SPECIAL_TOKEN  " FAKE_MM_VERDICT=reject cycle --post && rc=0 || rc=$?
  S="$(last_summary)"
  check "cycle --post: research_cycle, signal_mine and replay_stress rows share the ledger run_id" \
    test "$rc:$(jq -c --arg id "$(jq -r .run_id "$S")" '[.[] | select(.path == "/api/experiments") | .run_ids[] | select(startswith($id)) | ltrimstr($id)]' <<< "$(jq -s . "$T/cp.log")")" = '0:["",".signal_mine",".replay_stress"]'
  check "cycle --post: a surrounding-whitespace token is trimmed like the Worker trims it" \
    test "$(jq -s -r --arg want "Bearer $SPECIAL_TOKEN" '[.[] | select(.path == "/api/experiments") | .authorization == $want] | all' "$T/cp.log")" = true
else
  printf 'SKIP   --post checks against the local control-plane double (python3 not found)\n'
fi

# ================================================================================================
# Optional: publish end-to-end against a running control plane (wrangler dev)
# ================================================================================================
if [[ -n "${MM_TEST_CONTROL_PLANE_URL:-}" && -n "${MM_TEST_API_TOKEN:-}" ]]; then
  export MM_CONTROL_PLANE_URL="$MM_TEST_CONTROL_PLANE_URL" MM_API_TOKEN="$MM_TEST_API_TOKEN"
  FAKE_MM_VERDICT=reject cycle --post && rc=0 || rc=$?
  S="$(last_summary)"
  run_id="$(jq -r .run_id "$S")"
  detail="$(curl -fsS -H "Authorization: Bearer $MM_API_TOKEN" "$MM_CONTROL_PLANE_URL/api/experiments/$run_id")"
  check "e2e: cycle --post lands the research_cycle row with its verdict and OOS IC" \
    test "$(jq -c '.run | [.kind, .verdict, .oos_ic, .net_bps]' <<< "$detail")" = '["research_cycle","REJECT",0.034,-0.6]'
  step_rows="$(curl -fsS -H "Authorization: Bearer $MM_API_TOKEN" "$MM_CONTROL_PLANE_URL/api/experiments?symbol=BTC-USDT&limit=10" \
    | jq -c --arg id "$run_id" '[.rows[] | select(.run_id | startswith($id)) | .kind] | sort')"
  check "e2e: per-step signal_mine and replay_stress rows share the ledger run_id" \
    test "$step_rows" = '["replay_stress","research_cycle","signal_mine"]'

  rm -f "$FAKE_STATE_DIR"/ssm_counter
  probe "${PROBE_ARGS[@]}" --post && rc=0 || rc=$?
  latest="$(curl -fsS -H "Authorization: Bearer $MM_API_TOKEN" "$MM_CONTROL_PLANE_URL/api/probes?view=latest&venue=dydx-v4")"
  check "e2e: probe --post lands rows in the latest-probe view" \
    bash -c "[[ $rc -eq 0 ]] && [[ \$(jq -r '.rows[0].ip' <<< '$latest') == '2600:9000:2156:c00::1f' ]]"
  echo '{"runs": []}' > "$T/bad.json"
  (source "$SCRIPTS/lib/common.sh"; mm_cf_post_json /api/experiments "$T/bad.json" "$T/bad.response.json") \
    2> "$T/bad.err" && rc=0 || rc=$?
  check "e2e: a 4xx from the control plane fails at once with the server's message (no retry)" \
    bash -c "[[ $rc -eq 1 ]] && grep -q 'HTTP 400' '$T/bad.err' && ! grep -q retrying '$T/bad.err'"
  unset MM_CONTROL_PLANE_URL MM_API_TOKEN
else
  printf 'SKIP   e2e publish checks (set MM_TEST_CONTROL_PLANE_URL and MM_TEST_API_TOKEN)\n'
fi

printf '\n%d passed, %d failed\n' "$passed" "$failed"
(( failed == 0 ))
