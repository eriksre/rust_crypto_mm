#!/usr/bin/env bash
# Runs `mm probe <endpoints|markets|ws-race>` on the Tokyo EC2 host over AWS SSM (zero SSH),
# pinned to one core with taskset as the unprivileged mm-probe account, and pulls the JSON artifact
# back to experiments/probes/.
#
#   - The remote command contains no secrets: the host needs none to probe, and the optional
#     POST to the Cloudflare control plane happens locally with MM_API_TOKEN from this shell's env.
#   - The artifact is gzipped on the host and fetched in 16 KiB base64 chunks (SSM stdout is capped
#     at 24,000 characters); the reassembled file must match the host's SHA-256 before it is kept.
#   - Nothing is deleted on either side; the host keeps its copy under /var/lib/mm/probes/.
set -euo pipefail

# shellcheck disable=SC2034  # read by mm_log in lib/common.sh
MM_SCRIPT_NAME="tokyo_probe"
# shellcheck source=lib/common.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib/common.sh"

usage() {
  cat <<EOF
Usage: scripts/run_tokyo_probe.sh <endpoints|markets|ws-race> --instance-id i-... --profile AWS_PROFILE
                                  --region REGION [options] [-- <extra mm probe args>]

Options:
  --cpu N               Core to pin the probe to with taskset (default: 2)
  --allow-shared-core   Run even if an active mm-engine/mm-recorder unit is pinned to --cpu
                        (default: refuse, so probing never steals cycles from the hot path)
  --timeout-sec N       Wall-clock limit for the probe on the host (default: 900)
  --host-tag NAME       Probing host name recorded with results (default: the host's hostname -s)
  --post                POST the results to the control plane (endpoints and ws-race only);
                        needs MM_CONTROL_PLANE_URL (or MM_TELEMETRY_URL) and MM_API_TOKEN in this
                        shell's environment
  --out-dir DIR         Local artifact directory (default: \$MM_EXPERIMENTS_DIR/probes or
                        <repo>/experiments/probes)
  -h, --help            Show this help

Examples:
  scripts/run_tokyo_probe.sh endpoints --instance-id i-0abc... --profile personal --region ap-northeast-1 \\
    --post -- --venues binance-futures,bybit-linear --samples 20
  scripts/run_tokyo_probe.sh ws-race --instance-id i-0abc... --profile personal --region ap-northeast-1 \\
    --post -- --venue binance-futures --symbols BTC-USDT --fanout-ips --seconds 60
EOF
}

(( $# > 0 )) || { usage >&2; exit 64; }
case "$1" in
  -h|--help) usage; exit 0 ;;
  endpoints|markets|ws-race) PROBE_KIND="$1"; shift ;;
  *) usage >&2; mm_die "first argument must be endpoints, markets or ws-race (got '$1')" ;;
esac

INSTANCE_ID=""
AWS_PROFILE_NAME=""
AWS_REGION_NAME=""
CPU=2
ALLOW_SHARED=0
TIMEOUT_SEC=900
HOST_TAG=""
POST=0
OUT_DIR="${MM_EXPERIMENTS_DIR:-$MM_REPO_ROOT/experiments}/probes"
EXTRA_ARGS=()

while (( $# > 0 )); do
  case "$1" in
    --instance-id) INSTANCE_ID="${2:?--instance-id needs a value}"; shift 2 ;;
    --profile) AWS_PROFILE_NAME="${2:?--profile needs a value}"; shift 2 ;;
    --region) AWS_REGION_NAME="${2:?--region needs a value}"; shift 2 ;;
    --cpu) CPU="${2:?--cpu needs a value}"; shift 2 ;;
    --allow-shared-core) ALLOW_SHARED=1; shift ;;
    --timeout-sec) TIMEOUT_SEC="${2:?--timeout-sec needs a value}"; shift 2 ;;
    --host-tag) HOST_TAG="${2:?--host-tag needs a value}"; shift 2 ;;
    --post) POST=1; shift ;;
    --out-dir) OUT_DIR="${2:?--out-dir needs a value}"; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    --) shift; EXTRA_ARGS=("$@"); break ;;
    *) usage >&2; mm_die "unknown argument: $1 (pass mm probe flags after --)" ;;
  esac
done

[[ "$INSTANCE_ID" =~ ^i-[0-9a-f]{8,17}$ ]] || mm_die "--instance-id must look like i-0123456789abcdef0"
[[ "$AWS_PROFILE_NAME" =~ ^[A-Za-z0-9._-]+$ ]] || mm_die "--profile is required (AWS CLI profile name)"
[[ "$AWS_REGION_NAME" =~ ^[a-z]{2}(-[a-z]+)+-[0-9]$ ]] || mm_die "--region must be an AWS region like ap-northeast-1"
[[ "$CPU" =~ ^[0-9]+$ ]] || mm_die "--cpu must be a core index"
[[ "$TIMEOUT_SEC" =~ ^[0-9]+$ ]] && (( TIMEOUT_SEC >= 10 && TIMEOUT_SEC <= 7200 )) \
  || mm_die "--timeout-sec must be an integer in 10..7200"
if [[ -n "$HOST_TAG" ]] && ! mm_is_token "$HOST_TAG"; then
  mm_die "--host-tag contains unsupported characters"
fi
# Extra args are %q-quoted into the remote shell script; as defense in depth they are still limited
# to URL/host/IP characters (query strings, percent-encoding and [IPv6] included). Shell
# metacharacters (; | $ ` \ quotes, spaces, control characters) are refused.
safe_arg_re='^[]A-Za-z0-9._:,=/@+?&%~[-]+$'
for arg in ${EXTRA_ARGS[@]+"${EXTRA_ARGS[@]}"}; do
  [[ "$arg" =~ $safe_arg_re ]] || mm_die "extra mm probe argument '$arg' has characters outside [A-Za-z0-9._:,=/@+?&%~[]-]"
  case "$arg" in
    --json|--out|--out=*) mm_die "do not pass $arg: this script captures the JSON artifact itself" ;;
  esac
done

API_KIND=""
case "$PROBE_KIND" in
  endpoints) API_KIND="endpoints" ;;
  ws-race) API_KIND="ws_race" ;;
  markets) API_KIND="" ;;
esac
if (( POST == 1 )); then
  [[ -n "$API_KIND" ]] || mm_die "--post supports endpoints and ws-race; markets results have no /api/probes mapping"
  mm_require_control_plane_env  # checked before touching the host
fi

mm_require_cmd aws jq gzip openssl

STAMP="$(mm_utc_stamp)"
mkdir -p "$OUT_DIR"
OUT_DIR="$(cd "$OUT_DIR" && pwd)"
ARTIFACT="$OUT_DIR/${STAMP}-${PROBE_KIND}.json"
META="$OUT_DIR/${STAMP}-${PROBE_KIND}.meta.json"
[[ ! -e "$ARTIFACT" ]] || mm_die "$ARTIFACT already exists; refusing to overwrite"
WORK="$(mktemp -d "${TMPDIR:-/tmp}/mm-tokyo-probe.XXXXXX")"
trap 'rm -rf "$WORK"' EXIT

aws_ssm() {
  AWS_RETRY_MODE=standard AWS_MAX_ATTEMPTS=5 \
    aws --profile "$AWS_PROFILE_NAME" --region "$AWS_REGION_NAME" \
      --cli-connect-timeout 10 --cli-read-timeout 60 ssm "$@" </dev/null
}

# ssm_run <shell-command> <execution-timeout-sec> <comment> <stdout-file>
# Runs one AWS-RunShellScript command and waits for a terminal status (polling, not retrying).
ssm_run() {
  local command="$1" exec_timeout="$2" comment="$3" stdout_file="$4"
  local params="$WORK/params.json" inv="$WORK/invocation.json" inv_err="$WORK/invocation.err"
  local command_id status deadline

  jq -n --arg c "$command" --arg t "$exec_timeout" '{commands: [$c], executionTimeout: [$t]}' > "$params"
  command_id="$(aws_ssm send-command --instance-ids "$INSTANCE_ID" --document-name AWS-RunShellScript \
    --timeout-seconds 60 --comment "$comment" --parameters "file://$params" \
    --query 'Command.CommandId' --output text)"
  [[ "$command_id" =~ ^[0-9a-f-]{36}$ ]] || mm_die "unexpected SSM CommandId '$command_id'"

  deadline=$(( $(date +%s) + exec_timeout + 120 ))
  while :; do
    if aws_ssm get-command-invocation --command-id "$command_id" --instance-id "$INSTANCE_ID" \
         --output json > "$inv" 2> "$inv_err"; then
      status="$(jq -r '.Status' "$inv")"
      case "$status" in
        Success)
          jq -r '.StandardOutputContent' "$inv" > "$stdout_file"
          return 0
          ;;
        Pending|InProgress|Delayed) ;;
        *)
          mm_log "SSM command $command_id ($comment) ended with status=$status exit=$(jq -r '.ResponseCode' "$inv")"
          jq -r '.StandardErrorContent' "$inv" | tail -c 3000 >&2
          mm_die "remote step failed: $comment"
          ;;
      esac
    elif ! grep -q 'InvocationDoesNotExist' "$inv_err"; then
      cat "$inv_err" >&2
      mm_die "get-command-invocation failed for $command_id"
    fi
    (( $(date +%s) < deadline )) || mm_die "timed out waiting for SSM command $command_id ($comment)"
    sleep 2
  done
}

# --- 1. Build the remote script (validated values only; body is a literal heredoc) -------------
remote_script="$WORK/remote.sh"
{
  printf 'KIND=%q\nCPU=%q\nTIMEOUT_SEC=%q\nALLOW_SHARED=%q\nSTAMP=%q\nHOST_TAG=%q\n' \
    "$PROBE_KIND" "$CPU" "$TIMEOUT_SEC" "$ALLOW_SHARED" "$STAMP" "$HOST_TAG"
  printf 'ARGS=('
  for arg in ${EXTRA_ARGS[@]+"${EXTRA_ARGS[@]}"}; do printf ' %q' "$arg"; done
  printf ' )\n'
  cat <<'REMOTE'
set -euo pipefail
MM_BIN=/opt/mm/bin/mm
OUT_DIR=/var/lib/mm/probes
die() { echo "MM_PROBE_ERROR $*" >&2; exit 1; }

[[ -x "$MM_BIN" ]] || die "mm binary not found at $MM_BIN (deploy with infra/aws/deploy_binary.sh)"
command -v taskset >/dev/null || die "taskset is not installed"
(( CPU < $(nproc --all) )) || die "core $CPU does not exist on this host ($(nproc --all) cores)"

# Refuse to share a core with the live engine/recorder unless explicitly allowed.
cpu_in_list() {
  local cpu="$1" item lo hi
  for item in ${2//,/ }; do
    if [[ "$item" == *-* ]]; then
      lo="${item%-*}"; hi="${item#*-}"
      (( cpu >= lo && cpu <= hi )) && return 0
    elif [[ "$item" == "$cpu" ]]; then
      return 0
    fi
  done
  return 1
}
for unit in mm-engine.service mm-recorder.service; do
  systemctl is-active --quiet "$unit" || continue
  affinity="$(systemctl show -p CPUAffinity --value "$unit")"
  if [[ -n "$affinity" ]] && cpu_in_list "$CPU" "$affinity"; then
    [[ "$ALLOW_SHARED" == 1 ]] || die "core $CPU is used by active $unit (CPUAffinity=$affinity); choose another --cpu or pass --allow-shared-core"
    echo "MM_PROBE_WARN sharing core $CPU with active $unit (CPUAffinity=$affinity)" >&2
  fi
done

# The probe runs as mm-probe (infra/aws/host_accounts.sh): no access to the recordings, engine
# state or /etc/mm secrets, and fenced off the instance metadata service like every mm account.
id -u mm-probe >/dev/null 2>&1 \
  || die "account mm-probe missing; run infra/aws/deploy_binary.sh --sync-scripts (host_accounts.sh) on this host first"
install -d -o mm-probe -g mm-probe -m 0750 "$OUT_DIR"
OUT="$OUT_DIR/$STAMP-$KIND.json"
ERR_LOG="$OUT_DIR/$STAMP-$KIND.stderr.log"
[[ ! -e "$OUT" ]] || die "artifact $OUT already exists"

set +e
taskset -c "$CPU" runuser -u mm-probe -- timeout --kill-after=15 "$TIMEOUT_SEC" \
  "$MM_BIN" probe "$KIND" ${ARGS[@]+"${ARGS[@]}"} --json > "$OUT.partial" 2> "$ERR_LOG" < /dev/null
rc=$?
set -e
if (( rc != 0 )); then
  tail -c 3000 "$ERR_LOG" >&2
  die "mm probe $KIND exited with $rc (stderr kept at $ERR_LOG)"
fi
[[ -s "$OUT.partial" ]] || die "mm probe $KIND produced no output"
mv "$OUT.partial" "$OUT"
gzip -9 -c "$OUT" > "$OUT.gz"
echo "MM_PROBE_ARTIFACT path=$OUT.gz bytes=$(stat -c%s "$OUT") sha256=$(sha256sum "$OUT" | cut -d' ' -f1) gz_bytes=$(stat -c%s "$OUT.gz") gz_sha256=$(sha256sum "$OUT.gz" | cut -d' ' -f1) host=${HOST_TAG:-$(hostname -s)}"
REMOTE
} > "$remote_script"
bash -n "$remote_script" || mm_die "internal error: generated remote script does not parse"
remote_b64="$(base64 < "$remote_script" | tr -d '\n')"

# --- 2. Run the probe on the host --------------------------------------------------------------
mm_log "running mm probe $PROBE_KIND on $INSTANCE_ID ($AWS_REGION_NAME) pinned to core $CPU (timeout ${TIMEOUT_SEC}s)"
ssm_run "printf '%s' '$remote_b64' | base64 -d | bash -s" "$(( TIMEOUT_SEC + 60 ))" \
  "mm probe $PROBE_KIND $STAMP" "$WORK/run.out"

artifact_line="$(grep '^MM_PROBE_ARTIFACT ' "$WORK/run.out" | tail -n 1 || true)"
[[ -n "$artifact_line" ]] || { cat "$WORK/run.out" >&2; mm_die "remote run printed no MM_PROBE_ARTIFACT line"; }
field() { printf '%s\n' "$artifact_line" | tr ' ' '\n' | sed -n "s/^$1=//p"; }
REMOTE_GZ="$(field path)"
RAW_BYTES="$(field bytes)"
RAW_SHA="$(field sha256)"
GZ_BYTES="$(field gz_bytes)"
GZ_SHA="$(field gz_sha256)"
REMOTE_HOST="$(field host)"
[[ "$REMOTE_GZ" =~ ^/var/lib/mm/probes/[A-Za-z0-9._-]+\.json\.gz$ ]] || mm_die "unexpected remote artifact path '$REMOTE_GZ'"
[[ "$GZ_BYTES" =~ ^[0-9]+$ && "$RAW_BYTES" =~ ^[0-9]+$ ]] || mm_die "bad artifact sizes in: $artifact_line"
[[ "$GZ_SHA" =~ ^[0-9a-f]{64}$ && "$RAW_SHA" =~ ^[0-9a-f]{64}$ ]] || mm_die "bad artifact digests in: $artifact_line"
mm_is_token "$REMOTE_HOST" || mm_die "bad host tag in: $artifact_line"

# --- 3. Fetch the gzip in chunks and verify ----------------------------------------------------
CHUNK=16384
chunks=$(( (GZ_BYTES + CHUNK - 1) / CHUNK ))
mm_log "fetching $REMOTE_GZ ($GZ_BYTES B gzip, $RAW_BYTES B json) in $chunks chunk(s)"
: > "$WORK/artifact.json.gz"
i=0
while (( i < chunks )); do
  ssm_run "dd if='$REMOTE_GZ' bs=$CHUNK skip=$i count=1 status=none | base64 -w0" 120 \
    "mm probe fetch $STAMP chunk $((i + 1))/$chunks" "$WORK/chunk.b64"
  tr -d '\n\r ' < "$WORK/chunk.b64" | openssl base64 -d -A >> "$WORK/artifact.json.gz"
  i=$(( i + 1 ))
done
[[ "$(mm_sha256_file "$WORK/artifact.json.gz")" == "$GZ_SHA" ]] \
  || mm_die "reassembled gzip SHA-256 mismatch (remote copy kept at $REMOTE_GZ)"
gzip -dc "$WORK/artifact.json.gz" > "$WORK/artifact.json"
[[ "$(mm_sha256_file "$WORK/artifact.json")" == "$RAW_SHA" ]] || mm_die "decompressed artifact SHA-256 mismatch"
jq -e 'type == "object" or type == "array"' "$WORK/artifact.json" >/dev/null \
  || mm_die "artifact is not a JSON document (remote copy kept at ${REMOTE_GZ%.gz})"

mv -n "$WORK/artifact.json" "$ARTIFACT" || true  # no-clobber; outcome checked below
[[ ! -e "$WORK/artifact.json" ]] || mm_die "$ARTIFACT appeared during the run; refusing to overwrite"
PROBED_AT_MS="$(mm_now_ms)"
RUN_ID="probe-${REMOTE_HOST}-${STAMP}-${PROBE_KIND}"
# Extra args start with "--", so they go through jq -R (validated above: no newlines) rather than
# as jq positionals, which jq would parse as its own options.
extra_args_json="$(printf '%s\n' ${EXTRA_ARGS[@]+"${EXTRA_ARGS[@]}"} | jq -R . | jq -sc 'map(select(. != ""))')"
jq -n --arg run_id "$RUN_ID" --arg kind "$PROBE_KIND" --arg instance "$INSTANCE_ID" \
  --arg region "$AWS_REGION_NAME" --arg host "$REMOTE_HOST" --arg remote "${REMOTE_GZ%.gz}" \
  --arg sha "$RAW_SHA" --argjson bytes "$RAW_BYTES" --argjson cpu "$CPU" \
  --argjson probed_at_ms "$PROBED_AT_MS" --argjson extra_args "$extra_args_json" \
  '{run_id: $run_id, kind: $kind, instance_id: $instance, aws_region: $region, host: $host,
    cpu: $cpu, remote_path: $remote, sha256: $sha, bytes: $bytes, probed_at_ms: $probed_at_ms,
    extra_args: $extra_args}' > "$META"
mm_log "saved $ARTIFACT (sha256 $RAW_SHA)"

# --- 4. Optionally publish to the control plane ------------------------------------------------
if (( POST == 1 )); then
  jq --arg kind "$API_KIND" -f "$MM_SCRIPTS_DIR/lib/probe_to_api.jq" "$ARTIFACT" > "$WORK/mapped.json"
  jq -r '.skipped[] | "not posted: \(.endpoint): \(.reason)"' "$WORK/mapped.json" | while IFS= read -r line; do
    mm_warn "$line"
  done
  row_count="$(jq '.rows | length' "$WORK/mapped.json")"
  (( row_count > 0 )) || mm_die "no probe rows mapped from $ARTIFACT; check scripts/lib/probe_to_api.jq against the mm probe output"
  # Each request stays within the Worker's limits (500 rows, 512 KiB body): at most MAX_POST_ROWS
  # rows, halved until the body fits MAX_POST_BYTES (long failure texts can make rows large).
  MAX_POST_ROWS=250
  MAX_POST_BYTES=500000
  inserted_total=0
  posts=0
  offset=0
  while (( offset < row_count )); do
    take=$MAX_POST_ROWS
    while :; do
      jq --arg run_id "$RUN_ID" --arg kind "$API_KIND" --arg host "$REMOTE_HOST" \
        --arg region "$AWS_REGION_NAME" --argjson probed_at_ms "$PROBED_AT_MS" \
        --argjson offset "$offset" --argjson take "$take" \
        '{run_id: $run_id, kind: $kind, host: $host, aws_region: $region, probed_at_ms: $probed_at_ms,
          probes: .rows[$offset:($offset + $take)]}' "$WORK/mapped.json" > "$WORK/post.json"
      body_bytes="$(mm_file_size "$WORK/post.json")"
      (( body_bytes <= MAX_POST_BYTES )) && break
      (( take > 1 )) || mm_die "probe row $offset alone is $body_bytes bytes (> $MAX_POST_BYTES); check scripts/lib/probe_to_api.jq truncation"
      take=$(( take / 2 ))
    done
    mm_cf_post_json /api/probes "$WORK/post.json" "$WORK/post.response.json" \
      || mm_die "posting probe rows failed (artifact kept at $ARTIFACT; rerunning the POST is idempotent)"
    inserted_total=$(( inserted_total + $(jq '.inserted' "$WORK/post.response.json") ))
    posts=$(( posts + 1 ))
    offset=$(( offset + take ))
  done
  mm_log "posted $row_count row(s) to /api/probes as $RUN_ID in $posts request(s) ($inserted_total new)"
fi

printf '%s\n' "$ARTIFACT"
