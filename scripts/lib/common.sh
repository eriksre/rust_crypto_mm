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

# mm_require_control_plane_env
#
# Validates the control-plane settings and sets MM_CP_BASE and MM_CP_TOKEN. Scripts call it before
# doing any work, so a bad setting fails in seconds rather than after a long probe or cycle.
#   URL:   MM_CONTROL_PLANE_URL, else MM_TELEMETRY_URL (the same Worker base URL the mm CLI reads).
#   Token: MM_API_TOKEN, with the Worker's and mm's rules: surrounding whitespace trimmed, then
#          16..512 printable ASCII characters (no spaces or control characters).
mm_require_control_plane_env() {
  local base token rest
  if [[ -n "${MM_CONTROL_PLANE_URL:-}" ]]; then
    base="$MM_CONTROL_PLANE_URL"
  elif [[ -n "${MM_TELEMETRY_URL:-}" ]]; then
    base="$MM_TELEMETRY_URL"
    mm_log "MM_CONTROL_PLANE_URL is unset; using MM_TELEMETRY_URL ($base)"
  else
    mm_die "set MM_CONTROL_PLANE_URL (or MM_TELEMETRY_URL) to the control-plane Worker URL, e.g. https://mm-control-plane.<subdomain>.workers.dev"
  fi
  case "$base" in
    https://*|http://127.0.0.1:*|http://localhost:*) ;;
    *) mm_die "the control-plane URL must use https:// (plain http only for 127.0.0.1/localhost dev)" ;;
  esac

  token="${MM_API_TOKEN:-}"
  token="${token#"${token%%[![:space:]]*}"}"
  token="${token%"${token##*[![:space:]]}"}"
  [[ -n "$token" ]] || mm_die "MM_API_TOKEN must be set in the environment to post to the control plane"
  # The token reaches tr on stdin (printf is a builtin), never through argv. The `x` sentinel
  # stops $(...) from stripping trailing newlines, so an embedded newline (which would end curl's
  # `--config -` header line) is caught even when it is all that remains.
  rest="$(printf '%s' "$token" | LC_ALL=C tr -d '!-~'; printf x)"
  [[ "$rest" == "x" ]] || mm_die "MM_API_TOKEN must be printable ASCII without spaces or control characters"
  (( ${#token} >= 16 && ${#token} <= 512 )) || mm_die "MM_API_TOKEN must be 16..512 characters (got ${#token})"

  MM_CP_BASE="${base%/}"
  MM_CP_TOKEN="$token"
}

# mm_cf_post_json <api-path> <json-body-file> <response-file>
#
# POSTs to the Cloudflare control plane (see mm_require_control_plane_env). The token is handed to
# curl through a stdin config, so it never appears in argv, `ps`, logs or error messages. Only
# transient failures (network, 429, 5xx) are retried, with capped exponential backoff plus jitter;
# the control-plane POST routes are idempotent per run_id, so a retry after an ambiguous failure
# cannot duplicate rows. 4xx responses fail immediately.
mm_cf_post_json() {
  local api_path="$1" body_file="$2" response_file="$3"
  local header attempt=1 max_attempts=5 status delay jitter_ms
  [[ -n "${MM_CP_BASE:-}" && -n "${MM_CP_TOKEN:-}" ]] || mm_require_control_plane_env
  # In a curl config file a double-quoted value treats backslash as an escape, so escape \ and ".
  header="$(printf 'Authorization: Bearer %s' "$MM_CP_TOKEN" | sed 's/[\\"]/\\&/g')"

  while :; do
    status="$(
      printf 'header = "%s"\n' "$header" |
        curl --silent --show-error --config - \
          --connect-timeout 10 --max-time 60 \
          -X POST -H 'Content-Type: application/json' \
          --data-binary "@$body_file" \
          -o "$response_file" -w '%{http_code}' \
          "$MM_CP_BASE$api_path"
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
