#!/usr/bin/env bash
# Push trading credentials from the operator's macOS Keychain to a host's Secrets Manager secret,
# then (over SSM) have the host fetch it with its own instance role and render
# /etc/mm/trading.env (0600 root:root), and check the keys from the host's IP.
#
# Secret values never travel in argv, SSM command text, Terraform state or logs:
#   Keychain --(0600 temp file, file://)--> Secrets Manager --(instance role)--> /etc/mm/trading.env
# The SSM command only carries the secret ARN and region.
#
# Runs on macOS bash 3.2.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
MM_LOG_TAG="trading-secrets"
# shellcheck source=lib/common.sh
source "${SCRIPT_DIR}/lib/common.sh"

MMKEYS_PY="${MMKEYS_PY:-${HOME}/.local/share/rust_crypto_mm/venv/bin/python}"
WORKSPACE=""
AWS_PROFILE_NAME=""
SKIP_PUSH=false
SKIP_HOST=false

usage() {
  cat <<'EOF'
Usage: sync_trading_secrets.sh --profile <aws-profile> (--host <profile> | --default) [--skip-push] [--skip-host]

Pushes the exportable entries of `scripts/secrets/mmkeys.py status` to the host's
`trading_secret_arn` (Terraform output) and renders them on the host as /etc/mm/trading.env.

  --profile <aws-profile>  AWS CLI profile that owns the host (e.g. personal)
  --host <profile>         Host profile / Terraform workspace (infra/aws/profiles/<profile>.tfvars)
  --default                The pre-profile host in the `default` workspace (terraform.tfvars)
  --skip-push              Do not write Secrets Manager; only re-render and check on the host
  --skip-host              Only write Secrets Manager; do not touch the host
  -h, --help               Show this help

Environment:
  MMKEYS_PY   Python with eth-account installed (default ~/.local/share/rust_crypto_mm/venv/bin/python)
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --profile) need_value "$1" "${2:-}"; AWS_PROFILE_NAME="$2"; shift 2 ;;
    --host) need_value "$1" "${2:-}"; WORKSPACE="$2"; shift 2 ;;
    --default) WORKSPACE="default"; shift ;;
    --skip-push) SKIP_PUSH=true; shift ;;
    --skip-host) SKIP_HOST=true; shift ;;
    -h|--help) usage; exit 0 ;;
    *) usage_error "unknown argument '$1'" ;;
  esac
done

[[ -n "$AWS_PROFILE_NAME" ]] || usage_error "--profile is required"
[[ "$AWS_PROFILE_NAME" =~ $MM_RE_AWS_PROFILE ]] || usage_error "invalid --profile '${AWS_PROFILE_NAME}'"
[[ -n "$WORKSPACE" ]] || usage_error "choose a host with --host <profile> or --default"
if [[ "$WORKSPACE" != "default" ]]; then
  profile_path "$WORKSPACE" >/dev/null
fi
require_cmds terraform aws jq
MM_AWS_PROFILE_ARGS=(--profile "$AWS_PROFILE_NAME")
unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN
export AWS_PROFILE="$AWS_PROFILE_NAME"

outputs="$(TF_WORKSPACE="$WORKSPACE" terraform -chdir="$SCRIPT_DIR" output -json)" \
  || die "terraform output failed for workspace '${WORKSPACE}'"
SECRET_ARN="$(jq -r '.trading_secret_arn.value // empty' <<<"$outputs")"
INSTANCE_ID="$(jq -r '.instance_id.value // empty' <<<"$outputs")"
REGION="$(jq -r '.aws_region.value // empty' <<<"$outputs")"
if [[ -z "$REGION" && "$SECRET_ARN" == arn:aws*:secretsmanager:* ]]; then
  REGION="$(cut -d: -f4 <<<"$SECRET_ARN")"
fi

[[ -n "$SECRET_ARN" ]] || die "workspace '${WORKSPACE}' has no trading_secret_arn output; apply Terraform with create_trading_secret = true first"
[[ "$SECRET_ARN" =~ ^arn:aws[a-z-]*:secretsmanager:[a-z0-9-]+:[0-9]{12}:secret:[A-Za-z0-9/_+=.@-]+$ ]] \
  || die "unexpected trading_secret_arn '${SECRET_ARN}'"
[[ "$REGION" =~ $MM_RE_REGION ]] || die "could not determine a valid region (got '${REGION}')"
[[ "$INSTANCE_ID" =~ $MM_RE_INSTANCE_ID ]] || die "unexpected instance_id '${INSTANCE_ID}'"

if [[ "$SKIP_PUSH" == false ]]; then
  [[ -x "$MMKEYS_PY" ]] || die "MMKEYS_PY '${MMKEYS_PY}' is not executable; see scripts/secrets/README.md"
  log "Pushing Keychain credentials to ${SECRET_ARN}"
  "$MMKEYS_PY" -I "${REPO_ROOT}/scripts/secrets/mmkeys.py" push-aws \
    --secret-id "$SECRET_ARN" --profile "$AWS_PROFILE_NAME" --region "$REGION" \
    || die "push to Secrets Manager failed"
fi

[[ "$SKIP_HOST" == true ]] && exit 0

# Remote body: values are validated above, so single-quoted embedding is safe.
remote_body="$(cat <<EOF
set -euo pipefail
SECRET_ARN='${SECRET_ARN}'
REGION='${REGION}'
EOF
)"
remote_body+=$'\n'"$(cat "${SCRIPT_DIR}/remote/render_trading_env.sh")"

log "Rendering /etc/mm/trading.env on ${INSTANCE_ID} (${REGION}) from the instance role"
ssm_run "$REGION" "$INSTANCE_ID" "rust_crypto_mm trading.env refresh" 120 "$remote_body" \
  || die "host refresh failed on ${INSTANCE_ID}"
log "Done. mm-engine.service reads /etc/mm/trading.env after its next restart (unit from --sync-scripts)."
