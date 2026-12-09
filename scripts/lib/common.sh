# shellcheck shell=bash
# Shared helpers for scripts/*.sh. Source it; do not execute it.
# Must stay compatible with macOS /bin/bash 3.2 (no associative arrays, no mapfile, no ${x,,}),
# and every array expansion under `set -u` must use the ${a[@]+"${a[@]}"} form.

MM_REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
# shellcheck disable=SC2034  # used by the scripts that source this file
MM_SCRIPTS_DIR="$MM_REPO_ROOT/scripts"

mm_log() {
  printf '[%s] %s %s\n' "${MM_SCRIPT_NAME:-mm}" "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*" >&2
}

mm_warn() {
  mm_log "WARN $*"
}

mm_die() {
  mm_log "ERROR $*"
  exit 1
}

mm_require_cmd() {
  local cmd
  for cmd in "$@"; do
    command -v "$cmd" >/dev/null 2>&1 || mm_die "required command '$cmd' not found in PATH"
  done
}

mm_utc_stamp() {
  date -u +%Y%m%dT%H%M%SZ
}

# Second resolution is enough for ledger/probe/experiment timestamps (not latency measurement).
mm_now_ms() {
  echo $(( $(date -u +%s) * 1000 ))
}

mm_random_hex() {
  od -An -N"${1:-4}" -tx1 /dev/urandom | tr -d ' \n'
}

mm_sha256_file() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | awk '{print $1}'
  else
    shasum -a 256 "$1" | awk '{print $1}'
  fi
}

mm_md5_file() {
  if command -v md5sum >/dev/null 2>&1; then
    md5sum "$1" | awk '{print $1}'
  else
    md5 -q "$1"
  fi
}

mm_file_size() {
  wc -c < "$1" | tr -d ' '
}

# Identifier-like values that end up in SQL rows, file names or remote shell scripts.
mm_is_token() {
  local re='^[A-Za-z0-9][A-Za-z0-9._:@/+=-]*$'
  [[ "$1" =~ $re ]]
}

# mm_cf_post_json <api-path> <json-body-file> <response-file>
#
# POSTs to the Cloudflare control plane (MM_CONTROL_PLANE_URL) with MM_API_TOKEN from the
# environment. The token is handed to curl through a stdin config, so it never appears in argv,
# `ps`, logs or error messages. Only transient failures (network, 429, 5xx) are retried, with
# capped exponential backoff plus jitter; the control-plane POST routes are idempotent per run_id,
# so a retry after an ambiguous failure cannot duplicate rows. 4xx responses fail immediately.
mm_cf_post_json() {
  local api_path="$1" body_file="$2" response_file="$3"
  local base="${MM_CONTROL_PLANE_URL:-}"
  local token_re='^[A-Za-z0-9._~+/=-]+$'
  [[ -n "$base" ]] || mm_die "MM_CONTROL_PLANE_URL must be set (e.g. https://mm-control-plane.<subdomain>.workers.dev)"
  [[ -n "${MM_API_TOKEN:-}" ]] || mm_die "MM_API_TOKEN must be set in the environment to post to the control plane"
  (( ${#MM_API_TOKEN} >= 16 )) || mm_die "MM_API_TOKEN is shorter than 16 characters"
  [[ "$MM_API_TOKEN" =~ $token_re ]] || mm_die "MM_API_TOKEN contains characters outside [A-Za-z0-9._~+/=-]"
  case "$base" in
    https://*|http://127.0.0.1:*|http://localhost:*) ;;
    *) mm_die "MM_CONTROL_PLANE_URL must use https:// (plain http only for 127.0.0.1/localhost dev)" ;;
  esac
  base="${base%/}"

  local attempt=1 max_attempts=5 status delay jitter_ms
  while :; do
    status="$(
      printf 'header = "Authorization: Bearer %s"\n' "$MM_API_TOKEN" |
        curl --silent --show-error --config - \
          --connect-timeout 10 --max-time 60 \
          -X POST -H 'Content-Type: application/json' \
          --data-binary "@$body_file" \
          -o "$response_file" -w '%{http_code}' \
          "$base$api_path"
    )" || status="000"
    case "$status" in
      2??) return 0 ;;
      000|429|5??) ;;
      *)
        mm_log "control plane POST $api_path rejected: HTTP $status: $(head -c 600 "$response_file" 2>/dev/null)"
        return 1
        ;;
    esac
    if (( attempt >= max_attempts )); then
      mm_log "control plane POST $api_path gave up after $attempt attempts (last HTTP $status): $(head -c 300 "$response_file" 2>/dev/null)"
      return 1
    fi
    delay=$(( 1 << attempt ))
    (( delay > 30 )) && delay=30
    jitter_ms=$(( RANDOM % 1000 ))
    mm_warn "control plane POST $api_path attempt $attempt/$max_attempts got HTTP $status; retrying in ${delay}.$(printf '%03d' "$jitter_ms")s"
    sleep "${delay}.$(printf '%03d' "$jitter_ms")"
    attempt=$(( attempt + 1 ))
  done
}
