# shellcheck shell=bash
# Shared helpers for the infra/aws operator scripts (provision_host.sh, deploy_binary.sh).
# Sourced, never executed. Callers set MM_LOG_TAG before sourcing and fill MM_AWS_PROFILE_ARGS.

MM_AWS_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MM_PROFILES_DIR="${MM_AWS_DIR}/profiles"

# Explicit network timeouts on every AWS API call (AGENTS.md rule 6).
MM_AWS_TIMEOUTS=(--cli-connect-timeout 10 --cli-read-timeout 60)
MM_AWS_PROFILE_ARGS=()

# Input formats accepted at the CLI boundary. Values that pass these checks are safe to embed in
# single-quoted shell assignments sent over SSM.
MM_RE_HOST_PROFILE='^[a-z0-9][a-z0-9-]{1,62}[a-z0-9]$'
MM_RE_REGION='^[a-z]{2}(-[a-z]+)+-[0-9]+$'
# shellcheck disable=SC2034 # used by the scripts that source this file
MM_RE_AWS_PROFILE='^[A-Za-z0-9._-]+$'
# shellcheck disable=SC2034 # used by the scripts that source this file
MM_RE_INSTANCE_ID='^i-[0-9a-f]{8,17}$'

log() {
  printf '[%s] %s %s\n' "$MM_LOG_TAG" "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*" >&2
}

warn() {
  printf '[%s] WARN %s %s\n' "$MM_LOG_TAG" "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*" >&2
}

die() {
  printf '[%s] ERROR: %s\n' "$MM_LOG_TAG" "$*" >&2
  exit 1
}

# Bad invocation: exit 2 so callers can tell usage errors from runtime failures.
usage_error() {
  printf '[%s] ERROR: %s (see --help)\n' "$MM_LOG_TAG" "$*" >&2
  exit 2
}

# need_value <flag> <value-or-empty>: guards `--flag` given as the last argument.
need_value() {
  [[ -n "${2:-}" && "${2}" != --* ]] || usage_error "$1 requires a value"
}

require_cmds() {
  local cmd
  for cmd in "$@"; do
    command -v "$cmd" >/dev/null 2>&1 || die "required command '${cmd}' not found in PATH"
  done
}

aws_api() {
  # ${arr[@]+...} keeps an empty array legal under `set -u` on macOS bash 3.2.
  aws ${MM_AWS_PROFILE_ARGS[@]+"${MM_AWS_PROFILE_ARGS[@]}"} "${MM_AWS_TIMEOUTS[@]}" "$@"
}

# tfvars_string <file> <key>: value of a top-level `key = "value"` line, or empty.
tfvars_string() {
  sed -nE "s/^[[:space:]]*$2[[:space:]]*=[[:space:]]*\"([^\"]*)\"[[:space:]]*(#.*)?$/\\1/p" "$1" | head -n 1
}

profile_path() {
  [[ "$1" =~ $MM_RE_HOST_PROFILE ]] || usage_error "invalid host profile name '$1'"
  local path="${MM_PROFILES_DIR}/$1.tfvars"
  [[ -f "$path" ]] || usage_error "no host profile '$1' (expected ${path}). Available: $(list_profiles | tr '\n' ' ')"
  printf '%s\n' "$path"
}

list_profiles() {
  local f
  for f in "${MM_PROFILES_DIR}"/*.tfvars; do
    [[ -f "$f" ]] || continue
    basename "$f" .tfvars
  done
}

# profile_region <name>: the profile's aws_region, validated.
profile_region() {
  local path region
  path="$(profile_path "$1")"
  region="$(tfvars_string "$path" aws_region)"
  [[ "$region" =~ $MM_RE_REGION ]] || die "profile '$1' has no valid aws_region (got '${region}')"
  printf '%s\n' "$region"
}

# ssm_script_text <bash-body>: the exact command text sent to AWS-RunShellScript.
# The SSM agent executes the command file directly, so the shebang selects bash. The guard
# re-executes under bash if the file is ever run as `sh <file>` (dash on Ubuntu).
ssm_script_text() {
  # shellcheck disable=SC2016 # $0/$@ must expand on the host, not here.
  printf '#!/bin/bash\nif [ -z "${BASH_VERSION:-}" ]; then exec /bin/bash "$0" "$@"; fi\n%s\n' "$1"
}

# ssm_run <region> <instance-id> <comment> <execution-timeout-seconds> <bash-body>
# Runs the body as root through AWS-RunShellScript, waits for a terminal status, prints the
# command's stdout on stdout and its stderr on stderr. Returns 0 only on SSM status Success.
ssm_run() {
  local region="$1" instance_id="$2" comment="$3" exec_timeout="$4" body="$5"
  local params command_id resp status="" deadline

  params="$(jq -cn --arg cmd "$(ssm_script_text "$body")" --arg t "$exec_timeout" \
    '{commands: [$cmd], executionTimeout: [$t]}')"

  if ! command_id="$(aws_api ssm send-command \
      --region "$region" \
      --instance-ids "$instance_id" \
      --document-name AWS-RunShellScript \
      --comment "${comment:0:100}" \
      --timeout-seconds 60 \
      --parameters "$params" \
      --query 'Command.CommandId' \
      --output text)"; then
    warn "ssm send-command failed (instance=${instance_id}, region=${region})"
    return 1
  fi
  log "SSM CommandId=${command_id} -> ${instance_id} (${region}); waiting up to $((exec_timeout + 90))s"

  # Delivery (60s) + execution timeout + slack, so a running command is never reported as failed.
  deadline=$((SECONDS + exec_timeout + 90))
  while :; do
    if resp="$(aws_api ssm get-command-invocation \
        --region "$region" \
        --command-id "$command_id" \
        --instance-id "$instance_id" \
        --output json 2>&1)"; then
      status="$(jq -r '.Status' <<<"$resp")"
      case "$status" in
        Success|Failed|Cancelled|TimedOut) break ;;
      esac
    elif [[ "$resp" != *InvocationDoesNotExist* ]]; then
      # InvocationDoesNotExist is expected for a few seconds after send-command; anything else is real.
      warn "ssm get-command-invocation failed (CommandId=${command_id}, instance=${instance_id}): ${resp}"
      return 1
    fi
    if ((SECONDS >= deadline)); then
      warn "gave up waiting for SSM CommandId=${command_id} on ${instance_id} (last status: ${status:-not yet visible})"
      return 1
    fi
    sleep 3
  done

  jq -r '.StandardOutputContent // ""' <<<"$resp"
  jq -r '.StandardErrorContent // ""' <<<"$resp" >&2
  if [[ "$status" != "Success" ]]; then
    warn "SSM CommandId=${command_id} on ${instance_id} ended with status ${status}"
    return 1
  fi
}
