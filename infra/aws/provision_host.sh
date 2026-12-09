#!/usr/bin/env bash
# Repeatable, isolated lifecycle for rust_crypto_mm hosts: one Terraform workspace per host profile
# (profiles/<name>.tfvars), so bringing up, moving or tearing down a host in any AZ or region never
# touches another host's state. `plan` is the default and is read-only.
#
# The workspace is selected with TF_WORKSPACE for this process only, so the operator's own selected
# workspace (e.g. `default` for a pre-profile host) is never switched behind their back.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
MM_LOG_TAG="provision"
# shellcheck source=lib/common.sh
source "${SCRIPT_DIR}/lib/common.sh"

HOST=""
AWS_PROFILE_NAME=""
ACTION="plan"
ASSUME_YES=false
ALLOW_REPLACE=false
ALLOW_DATA_LOSS=false

usage() {
  cat <<'EOF'
Usage: provision_host.sh --host <profile> --profile <aws-profile> [--action plan|apply|destroy|output]
       provision_host.sh --list

Provision, update or tear down one host from infra/aws/profiles/<profile>.tfvars. Each host profile
has its own Terraform workspace (same name), so its state is isolated from every other host.

  --host <profile>         Host profile name, e.g. tokyo-1a-c7a (see --list)
  --profile <aws-profile>  AWS CLI profile (required for plan, apply and destroy; static
                           AWS_ACCESS_KEY_ID/AWS_SESSION_TOKEN env credentials are ignored)
  --action <action>        plan     (default) read-only diff of the host against its profile
                           apply    plan, confirm, then apply exactly the reviewed plan
                           destroy  verify no unshipped recordings, confirm, then destroy the host
                                    (instance, data volume, VPC, IAM role, EIP)
                           output   print the host's Terraform outputs (no AWS calls)
                           list     list host profiles and whether each has a workspace
  --list                   Same as --action list
  --yes                    Skip the typed confirmation for apply/destroy (automation)
  --allow-replace          Permit an apply that destroys or replaces the instance or its data volume
  --allow-data-loss        Destroy even if unshipped .mmtick segments remain or cannot be checked
  -h, --help               Show this help

Examples:
  ./provision_host.sh --list
  ./provision_host.sh --host tokyo-1c-c7a --profile personal                  # plan
  ./provision_host.sh --host tokyo-1c-c7a --profile personal --action apply
  ./provision_host.sh --host tokyo-1c-c7a --profile personal --action destroy
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --host)
      need_value "$1" "${2:-}"; HOST="$2"; shift 2 ;;
    --profile)
      need_value "$1" "${2:-}"; AWS_PROFILE_NAME="$2"; shift 2 ;;
    --action)
      need_value "$1" "${2:-}"; ACTION="$2"; shift 2 ;;
    --list)
      ACTION="list"; shift ;;
    --yes)
      ASSUME_YES=true; shift ;;
    --allow-replace)
      ALLOW_REPLACE=true; shift ;;
    --allow-data-loss)
      ALLOW_DATA_LOSS=true; shift ;;
    -h|--help)
      usage; exit 0 ;;
    *)
      usage_error "unknown argument: $1" ;;
  esac
done

case "$ACTION" in
  plan|apply|destroy|output|list) ;;
  *) usage_error "--action must be plan, apply, destroy, output or list (got '${ACTION}')" ;;
esac

require_cmds terraform jq

tf() {
  terraform -chdir="$SCRIPT_DIR" "$@"
}

tf_init() {
  local out
  if ! out="$(tf init -input=false 2>&1)"; then
    printf '%s\n' "$out" >&2
    die "terraform init failed in ${SCRIPT_DIR}"
  fi
}

workspace_exists() {
  local workspaces
  workspaces="$(tf workspace list)" || die "terraform workspace list failed"
  # Lines look like "* default" or "  tokyo-1a-c7a"; names are validated [a-z0-9-] so regex-safe.
  grep -qE "^[* ] *${1}\$" <<<"$workspaces"
}

# TF_WORKSPACE from the caller's shell would silently redirect every command below.
unset TF_WORKSPACE

if [[ "$ACTION" == "list" ]]; then
  tf_init
  printf '%-22s %-15s %-11s %-13s %s\n' "PROFILE" "REGION" "AZ ID" "INSTANCE" "WORKSPACE"
  for name in $(list_profiles); do
    path="$(profile_path "$name")"
    if workspace_exists "$name"; then ws="yes"; else ws="-"; fi
    printf '%-22s %-15s %-11s %-13s %s\n' "$name" "$(tfvars_string "$path" aws_region)" \
      "$(tfvars_string "$path" availability_zone_id)" "$(tfvars_string "$path" instance_type)" "$ws"
  done
  exit 0
fi

# ------------------------------------------------------------------------------
# Validate the host profile before touching Terraform or AWS
# ------------------------------------------------------------------------------
[[ -n "$HOST" ]] || usage_error "--host is required"
PROFILE_FILE="$(profile_path "$HOST")"
VAR_FILE="profiles/${HOST}.tfvars"

declared="$(tfvars_string "$PROFILE_FILE" host_profile)"
[[ "$declared" == "$HOST" ]] || die "${VAR_FILE} declares host_profile='${declared}'; it must equal the file name '${HOST}'"
REGION="$(profile_region "$HOST")"
AZ_ID="$(tfvars_string "$PROFILE_FILE" availability_zone_id)"
# An unpinned AZ would let Terraform pick a different AZ later and plan to replace the host and its
# data volume, so every profile must pin the physical AZ.
[[ -n "$AZ_ID" ]] || die "${VAR_FILE} must set availability_zone_id (the physical AZ to colocate in)"

# Terraform auto-loads these files from infra/aws before any -var-file. A leftover pre-profile
# terraform.tfvars would silently give every host profile its VPC, volume, EIP and IAM settings
# for each variable the profile does not set, so refuse to plan while one exists.
if [[ "$ACTION" == "plan" || "$ACTION" == "apply" || "$ACTION" == "destroy" ]]; then
  autoloaded=""
  for f in "${SCRIPT_DIR}"/terraform.tfvars "${SCRIPT_DIR}"/terraform.tfvars.json \
           "${SCRIPT_DIR}"/*.auto.tfvars "${SCRIPT_DIR}"/*.auto.tfvars.json; do
    [[ -e "$f" ]] && autoloaded="${autoloaded} $(basename "$f")"
  done
  [[ -z "$autoloaded" ]] || die "Terraform would auto-load${autoloaded} from ${SCRIPT_DIR} into host profile '${HOST}'. Host settings belong in ${VAR_FILE} only: finish 'Migrating the pre-profile Tokyo host' in infra/aws/README.md, then move the file(s) out of infra/aws/ (for example to ~/Documents/) and rerun"
fi

if [[ "$ACTION" != "output" ]]; then
  [[ -n "$AWS_PROFILE_NAME" ]] || usage_error "--profile is required for --action ${ACTION}"
  [[ "$AWS_PROFILE_NAME" =~ $MM_RE_AWS_PROFILE ]] || usage_error "invalid --profile '${AWS_PROFILE_NAME}'"
  require_cmds aws
  MM_AWS_PROFILE_ARGS=(--profile "$AWS_PROFILE_NAME")
  # Static env credentials take precedence over AWS_PROFILE in the Terraform AWS provider.
  unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN
  export AWS_PROFILE="$AWS_PROFILE_NAME"
fi

tf_init

if ! workspace_exists "$HOST"; then
  case "$ACTION" in
    plan|apply)
      log "Creating Terraform workspace '${HOST}' (isolated state for this host)"
      previous="$(tf workspace show)"
      tf workspace new "$HOST" >/dev/null
      tf workspace select "$previous" >/dev/null
      ;;
    *)
      die "no Terraform workspace '${HOST}': nothing has been provisioned from ${VAR_FILE}"
      ;;
  esac
fi
export TF_WORKSPACE="$HOST"
[[ "$(tf workspace show)" == "$HOST" ]] || die "could not select Terraform workspace '${HOST}'"

if [[ "$ACTION" == "output" ]]; then
  tf output
  exit 0
fi

# Refuse to run a workspace's state against a different AWS account: a refresh there would find
# nothing and plan to create a duplicate host while orphaning the real one.
CURRENT_ACCOUNT="$(aws_api sts get-caller-identity --query Account --output text)" \
  || die "cannot authenticate with AWS profile '${AWS_PROFILE_NAME}' (expired SSO? aws sso login --profile ${AWS_PROFILE_NAME})"
STATE_ACCOUNT="$(tf output -json | jq -r '.aws_account_id.value // empty')" \
  || die "cannot read Terraform outputs for workspace '${HOST}'"
if [[ -n "$STATE_ACCOUNT" && "$STATE_ACCOUNT" != "$CURRENT_ACCOUNT" ]]; then
  die "workspace '${HOST}' belongs to AWS account ${STATE_ACCOUNT}, but --profile ${AWS_PROFILE_NAME} is account ${CURRENT_ACCOUNT}"
fi

log "host=${HOST} region=${REGION} az_id=${AZ_ID} account=${CURRENT_ACCOUNT} action=${ACTION}"

PLAN_DIR="${SCRIPT_DIR}/.terraform/mm-plans"
PLAN_FILE="${PLAN_DIR}/${HOST}.tfplan"
PLAN_ARGS=(-input=false -lock-timeout=60s "-var-file=${VAR_FILE}")
mkdir -p "$PLAN_DIR"

confirm() {
  local answer
  if [[ "$ASSUME_YES" == "true" ]]; then
    log "--yes given; skipping confirmation"
    return 0
  fi
  [[ -t 0 ]] || die "refusing to ${ACTION} without a terminal for confirmation; pass --yes for automation"
  read -r -p "Type the host profile name '${HOST}' to ${ACTION} it: " answer
  [[ "$answer" == "$HOST" ]] || die "confirmation did not match; nothing changed"
}

# plan_to_file <extra terraform plan args...>: returns 0 = no changes, 2 = changes; dies on error.
plan_to_file() {
  local rc=0
  tf plan "${PLAN_ARGS[@]}" -detailed-exitcode -out="$PLAN_FILE" "$@" || rc=$?
  case "$rc" in
    0|2) return "$rc" ;;
    *) die "terraform plan failed for ${HOST} (exit ${rc})" ;;
  esac
}

print_host_summary() {
  local outputs
  outputs="$(tf output -json)" || die "cannot read Terraform outputs for ${HOST}"
  jq -r '"instance_id=\(.instance_id.value) az=\(.availability_zone.value) (\(.availability_zone_id.value)) type=\(.instance_type.value) arch=\(.architecture.value) public_ip=\(.public_ip.value)"' <<<"$outputs"
  printf 'SSM shell: TMPDIR=/tmp aws ssm start-session --profile %s --region %s --target %s\n' \
    "$AWS_PROFILE_NAME" "$REGION" "$(jq -r '.instance_id.value' <<<"$outputs")"
}

case "$ACTION" in
  plan)
    tf plan "${PLAN_ARGS[@]}"
    log "Read-only plan for ${HOST}. Apply with: $0 --host ${HOST} --profile ${AWS_PROFILE_NAME} --action apply"
    ;;

  apply)
    rc=0
    plan_to_file || rc=$?
    if [[ "$rc" -eq 0 ]]; then
      log "No changes: ${HOST} already matches ${VAR_FILE}"
      exit 0
    fi
    destructive="$(tf show -json "$PLAN_FILE" | jq -r '
      .resource_changes[]
      | select(.type == "aws_instance" or .type == "aws_ebs_volume" or .type == "aws_volume_attachment")
      | select(.change.actions | index("delete"))
      | "\(.address) (\(.change.actions | join("+")))"')" \
      || die "cannot inspect plan ${PLAN_FILE}"
    if [[ -n "$destructive" ]]; then
      warn "this plan destroys or replaces the host or its /var/lib/mm data volume:"
      printf '  %s\n' "$destructive" >&2
      [[ "$ALLOW_REPLACE" == "true" ]] \
        || die "refusing to replace the host/data volume without --allow-replace (ship or snapshot /var/lib/mm first)"
    fi
    confirm
    tf apply -input=false -lock-timeout=60s "$PLAN_FILE"
    print_host_summary
    log "Applied ${HOST}. First boot runs cloud-init tuning and one automatic reboot (~2-3 min)."
    ;;

  destroy)
    # `terraform show -json` also handles a workspace that was planned but never applied (no state file).
    managed="$(tf show -json | jq '[.values.root_module.resources // [] | .[] | select(.mode == "managed")] | length')" \
      || die "cannot read Terraform state for workspace '${HOST}'"
    [[ "$managed" -gt 0 ]] || die "workspace '${HOST}' has no resources; nothing to destroy"
    if [[ "$ALLOW_DATA_LOSS" == "true" ]]; then
      warn "--allow-data-loss: skipping the unshipped-recordings check"
    else
      instance_id="$(tf output -json | jq -r '.instance_id.value // empty')" || die "cannot read outputs for ${HOST}"
      [[ -n "$instance_id" ]] || die "no instance_id in ${HOST} state; cannot check for unshipped recordings (--allow-data-loss to override)"
      log "Checking ${instance_id} for unshipped .mmtick segments before destroying its data volume"
      # SSM keeps only the first 24,000 characters of stdout, so the host prints the exact count and
      # at most MAX_LISTED names. A failed count exits before MM_CHECK_DONE, which fails closed below.
      # shellcheck disable=SC2016 # expands on the host
      check_body='set -o pipefail
d=/var/lib/mm/recordings/finalized
if [[ -d "$d" ]]; then
  count="$(find "$d" -maxdepth 1 -type f -name "*.mmtick.zst*" | wc -l | tr -d " ")" || exit 1
  echo "SEGMENT_COUNT=${count}"
  find "$d" -maxdepth 1 -type f -name "*.mmtick.zst*" | LC_ALL=C sort | head -n 50 | while IFS= read -r f; do
    echo "SEGMENT ${f##*/} $(wc -c < "$f" | tr -d " ") bytes"
  done || true
else
  echo "SEGMENT_COUNT=0"
fi
echo MM_CHECK_DONE'
      if ! check_out="$(ssm_run "$REGION" "$instance_id" "rust_crypto_mm pre-destroy recording check" 60 "$check_body")" \
        || [[ "$check_out" != *MM_CHECK_DONE* ]]; then
        die "could not verify ${instance_id} has no unshipped recordings (stopped or SSM offline?). Start it, or pass --allow-data-loss"
      fi
      segment_count="$(sed -n 's/^SEGMENT_COUNT=\([0-9][0-9]*\)$/\1/p' <<<"$check_out" | tail -n 1)"
      [[ -n "$segment_count" ]] \
        || die "the recording check on ${instance_id} printed no SEGMENT_COUNT; cannot verify (--allow-data-loss overrides)"
      if (( segment_count > 0 )); then
        grep '^SEGMENT ' <<<"$check_out" >&2 || true
        (( segment_count <= 50 )) || warn "listed the first 50 of ${segment_count} segments"
        die "${segment_count} unshipped segment(s) in /var/lib/mm/recordings/finalized. Stop mm-recorder, let mm-r2-shipper drain them (or snapshot the data volume), then retry; --allow-data-loss overrides"
      fi
      log "No unshipped segments on ${instance_id}"
    fi
    rc=0
    plan_to_file -destroy || rc=$?
    confirm
    tf apply -input=false -lock-timeout=60s "$PLAN_FILE"
    log "Destroyed ${HOST}. Its (now empty) workspace is kept; re-create the host with --action apply."
    ;;
esac
