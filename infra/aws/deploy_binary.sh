#!/usr/bin/env bash
# Build `mm` for Linux, ship a SHA-256 verified bundle through Cloudflare R2 (or S3), and install it
# over AWS SSM on one or many EC2 hosts across AZs and regions. Zero SSH, zero inbound ports.
# Hosts are updated one at a time and the rollout stops at the first host that fails.
# `--patch` uses the same targeting and rollout to install OS security updates instead.
# Runs on macOS bash 3.2 (no associative arrays, guarded empty-array expansion).

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
MM_LOG_TAG="deploy"
# shellcheck source=lib/common.sh
source "${SCRIPT_DIR}/lib/common.sh"
# shellcheck source=lib/bundle.sh
source "${SCRIPT_DIR}/lib/bundle.sh"
# shellcheck source=lib/build.sh
source "${SCRIPT_DIR}/lib/build.sh"

SELECT_MODE=""   # instance-ids | host-profiles | tag
SELECT_VALUE=""
REGIONS_CSV=""
AWS_PROFILE_NAME=""
ARCH_REQUEST="auto"
BUILD_TOOL="auto"
DOCKER_IMAGE="rust:1-bookworm"
SKIP_BUILD=false
SYNC_SCRIPTS=false
SCRIPTS_ONLY=false
RETUNE=false
PATCH=false
RESTART_SERVICES=""
TRANSPORT="r2"
R2_BUCKET="${R2_BUCKET:-mm-ticks}"
R2_PREFIX="${R2_RELEASE_PREFIX:-releases}"
R2_ENDPOINT_URL="${R2_ENDPOINT_URL:-}"
R2_ACCESS_KEY_ID="${R2_ACCESS_KEY_ID:-}"
R2_SECRET_ACCESS_KEY="${R2_SECRET_ACCESS_KEY:-}"
S3_BUCKET=""
S3_PREFIX="releases"
S3_REGION=""
DRY_RUN=false
SSM_EXEC_TIMEOUT_SEC=600
SSM_PATCH_TIMEOUT_SEC=1800

RE_BUCKET='^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$'
RE_PREFIX='^[A-Za-z0-9_-][A-Za-z0-9._-]*(/[A-Za-z0-9_-][A-Za-z0-9._-]*)*$'  # no "." or ".." segments
RE_SERVICES='^(none|[A-Za-z0-9@_.-]+(,[A-Za-z0-9@_.-]+)*)$'

usage() {
  cat <<'EOF'
Usage: deploy_binary.sh <targets> --profile <aws-profile> [options]

Build mm for Linux, ship it as a SHA-256 verified bundle through Cloudflare R2 (or S3), and install
it over AWS SSM. Hosts are updated one at a time; the rollout stops at the first failing host.

Targets (choose one):
  --instance-id <id>          One EC2 instance
  --instance-ids <id,...>     Several EC2 instances (may span regions)
  --host-profile <name,...>   Hosts provisioned from infra/aws/profiles/<name>.tfvars (tag HostProfile)
  --all-tagged                Every instance tagged Project=rust_crypto_mm
  --tag-filter <Key=Value>    Every instance carrying this tag

Required:
  --profile <aws-profile>     AWS CLI profile for EC2/SSM calls (AWS_PROFILE from the environment
                              is deliberately not used)

Where to look:
  --region <r[,r...]>         Regions to search. Default: the aws_region of the selected host
                              profiles, or of every profile in infra/aws/profiles/ otherwise.

What to ship:
  (default)                   The mm binary (+ Lighter signer .so)
  --sync-scripts              Also tune_linux.sh, ship_r2.sh, host_accounts.sh and
                              systemd/mm-*.service. host_accounts.sh and the IMDS fence run before
                              the units are installed; systemd is reloaded when a unit changed.
                              A unit that moves a running service to a new account needs that
                              service in --restart.
  --scripts-only              Only the scripts and units; nothing is built
  --retune                    Re-run /opt/mm/scripts/tune_linux.sh with the host's own core layout
                              after installing. Briefly resets ENA NIC queues; reports hosts that
                              need a reboot for new kernel boot arguments.
  --restart <svc,...|none>    Services to restart and health-check (default: mm-recorder, or none
                              with --scripts-only)

Maintenance (instead of shipping anything):
  --patch                     Install pending Ubuntu security updates (unattended-upgrade) on
                              housekeeping core 0 at nice 19 / idle I/O, one host at a time. Run it
                              in a quiet window. Never restarts services or reboots: prints the
                              services needrestart lists and the hosts that need a reboot.

Build:
  --arch <auto|x86_64|arm64>  auto (default) builds every architecture the targets need. An explicit
                              value fails if any target has a different architecture.
  --build-tool <tool>         auto | zigbuild | cross | docker | cargo. auto picks cargo on a
                              same-arch Linux host, else cargo-zigbuild, cross, then docker.
  --docker-image <image>      Image for --build-tool docker (default: rust:1-bookworm)
  --skip-build                Reuse target/<triple>/release/mm as is (bundle is still labelled with HEAD)

Transport:
  --transport <r2|s3>         r2 (default) or s3
  --r2-bucket <bucket>        Default: $R2_BUCKET or mm-ticks
  --r2-prefix <prefix>        Default: $R2_RELEASE_PREFIX or releases
  --s3-bucket <bucket>        Required for --transport s3. Hosts read it with their instance role, so
                              add its ARN to allowed_s3_bucket_arns in Terraform.
  --s3-prefix <prefix>        Default: releases

  --dry-run                   Resolve and print the targets, then stop (no build, upload or SSM)
  -h, --help                  Show this help

Environment for --transport r2 (the laptop uploads with these; hosts download with the
credentials in their own /etc/mm/r2-shipper.env):
  R2_ENDPOINT_URL             https://<cf-account-id>.r2.cloudflarestorage.com
  R2_ACCESS_KEY_ID            Cloudflare R2 S3-compatible access key ID
  R2_SECRET_ACCESS_KEY        Cloudflare R2 S3-compatible secret access key
EOF
}

set_selector() {
  [[ -z "$SELECT_MODE" ]] || usage_error "choose exactly one of --instance-id(s), --host-profile, --all-tagged, --tag-filter"
  SELECT_MODE="$1"
  SELECT_VALUE="$2"
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --instance-id|--instance-ids)
      need_value "$1" "${2:-}"; set_selector instance-ids "$2"; shift 2 ;;
    --host-profile)
      need_value "$1" "${2:-}"; set_selector host-profiles "$2"; shift 2 ;;
    --all-tagged)
      set_selector tag "Project=rust_crypto_mm"; shift ;;
    --tag-filter)
      need_value "$1" "${2:-}"; set_selector tag "$2"; shift 2 ;;
    --region)
      need_value "$1" "${2:-}"; REGIONS_CSV="$2"; shift 2 ;;
    --profile)
      need_value "$1" "${2:-}"; AWS_PROFILE_NAME="$2"; shift 2 ;;
    --arch)
      need_value "$1" "${2:-}"; ARCH_REQUEST="$2"; shift 2 ;;
    --build-tool)
      need_value "$1" "${2:-}"; BUILD_TOOL="$2"; shift 2 ;;
    --docker-image)
      need_value "$1" "${2:-}"; DOCKER_IMAGE="$2"; shift 2 ;;
    --skip-build)
      SKIP_BUILD=true; shift ;;
    --sync-scripts)
      SYNC_SCRIPTS=true; shift ;;
    --scripts-only)
      SCRIPTS_ONLY=true; SYNC_SCRIPTS=true; shift ;;
    --retune)
      RETUNE=true; shift ;;
    --patch)
      PATCH=true; shift ;;
    --restart)
      need_value "$1" "${2:-}"; RESTART_SERVICES="$2"; shift 2 ;;
    --transport)
      need_value "$1" "${2:-}"; TRANSPORT="$2"; shift 2 ;;
    --r2-bucket)
      need_value "$1" "${2:-}"; R2_BUCKET="$2"; shift 2 ;;
    --r2-prefix)
      need_value "$1" "${2:-}"; R2_PREFIX="$2"; shift 2 ;;
    --s3-bucket)
      need_value "$1" "${2:-}"; S3_BUCKET="$2"; shift 2 ;;
    --s3-prefix)
      need_value "$1" "${2:-}"; S3_PREFIX="$2"; shift 2 ;;
    --dry-run)
      DRY_RUN=true; shift ;;
    -h|--help)
      usage; exit 0 ;;
    *)
      usage_error "unknown argument: $1" ;;
  esac
done

# ------------------------------------------------------------------------------
# Validate the invocation (everything that can be checked without AWS)
# ------------------------------------------------------------------------------
[[ -n "$SELECT_MODE" ]] || usage_error "choose targets: --instance-id(s), --host-profile, --all-tagged or --tag-filter"
[[ -n "$AWS_PROFILE_NAME" ]] || usage_error "--profile is required"
[[ "$AWS_PROFILE_NAME" =~ $MM_RE_AWS_PROFILE ]] || usage_error "invalid --profile '${AWS_PROFILE_NAME}'"
MM_AWS_PROFILE_ARGS=(--profile "$AWS_PROFILE_NAME")

REQUESTED=()
case "$SELECT_MODE" in
  instance-ids)
    IFS=',' read -r -a REQUESTED <<<"$SELECT_VALUE"
    for id in "${REQUESTED[@]}"; do
      [[ "$id" =~ $MM_RE_INSTANCE_ID ]] || usage_error "invalid EC2 instance ID '${id}'"
    done
    ;;
  host-profiles)
    IFS=',' read -r -a REQUESTED <<<"$SELECT_VALUE"
    for name in "${REQUESTED[@]}"; do
      profile_path "$name" >/dev/null
    done
    ;;
  tag)
    [[ "$SELECT_VALUE" =~ ^[^=]+=.+$ ]] || usage_error "--tag-filter must be Key=Value (got '${SELECT_VALUE}')"
    ;;
esac
[[ ${#REQUESTED[@]} -gt 0 || "$SELECT_MODE" == "tag" ]] || usage_error "empty target list"

case "$ARCH_REQUEST" in
  auto) ;;
  x86_64|amd64) ARCH_REQUEST="x86_64" ;;
  arm64|aarch64) ARCH_REQUEST="arm64" ;;
  *) usage_error "--arch must be auto, x86_64 or arm64 (got '${ARCH_REQUEST}')" ;;
esac

case "$BUILD_TOOL" in
  auto|zigbuild|cross|docker|cargo) ;;
  *) usage_error "--build-tool must be auto, zigbuild, cross, docker or cargo (got '${BUILD_TOOL}')" ;;
esac

if [[ "$SCRIPTS_ONLY" == "true" && "$SKIP_BUILD" == "true" ]]; then
  usage_error "--skip-build has no meaning with --scripts-only (nothing is built)"
fi

if [[ "$PATCH" == "true" ]]; then
  if [[ "$SYNC_SCRIPTS" == "true" || "$RETUNE" == "true" || "$SKIP_BUILD" == "true" || -n "$RESTART_SERVICES" || "$ARCH_REQUEST" != "auto" ]]; then
    usage_error "--patch ships nothing and restarts nothing; it cannot be combined with --sync-scripts, --scripts-only, --retune, --skip-build, --arch or --restart"
  fi
  RESTART_SERVICES="none"
  PATCH_BODY="$(cat "${MM_AWS_DIR}/remote/patch_host.sh")" || die "cannot read ${MM_AWS_DIR}/remote/patch_host.sh"
fi

if [[ -z "$RESTART_SERVICES" ]]; then
  if [[ "$SCRIPTS_ONLY" == "true" ]]; then RESTART_SERVICES="none"; else RESTART_SERVICES="mm-recorder"; fi
fi
[[ "$RESTART_SERVICES" =~ $RE_SERVICES ]] || usage_error "--restart must be 'none' or comma-separated unit names (got '${RESTART_SERVICES}')"

case "$TRANSPORT" in
  r2)
    [[ "$R2_BUCKET" =~ $RE_BUCKET ]] || usage_error "invalid --r2-bucket '${R2_BUCKET}'"
    [[ "$R2_PREFIX" =~ $RE_PREFIX ]] || usage_error "invalid --r2-prefix '${R2_PREFIX}'"
    ;;
  s3)
    [[ -n "$S3_BUCKET" ]] || usage_error "--transport s3 requires --s3-bucket"
    [[ "$S3_BUCKET" =~ $RE_BUCKET ]] || usage_error "invalid --s3-bucket '${S3_BUCKET}'"
    [[ "$S3_PREFIX" =~ $RE_PREFIX ]] || usage_error "invalid --s3-prefix '${S3_PREFIX}'"
    ;;
  *)
    usage_error "--transport must be r2 or s3 (got '${TRANSPORT}')"
    ;;
esac

REGIONS=()
if [[ -n "$REGIONS_CSV" ]]; then
  IFS=',' read -r -a REGIONS <<<"$REGIONS_CSV"
elif [[ "$SELECT_MODE" == "host-profiles" ]]; then
  for name in "${REQUESTED[@]}"; do
    region="$(profile_region "$name")"
    REGIONS+=("$region")
  done
else
  for name in $(list_profiles); do
    region="$(profile_region "$name")"
    REGIONS+=("$region")
  done
fi
[[ ${#REGIONS[@]} -gt 0 ]] || usage_error "no regions to search (no profiles in ${MM_PROFILES_DIR}; pass --region)"
# Unique, sorted (also validates each entry).
REGIONS_SORTED="$(printf '%s\n' "${REGIONS[@]}" | sort -u)"
REGIONS=()
# One region per line, read verbatim: an unquoted expansion would glob a typo like '*' into file names.
while IFS= read -r region; do
  [[ "$region" =~ $MM_RE_REGION ]] || usage_error "invalid region '${region}'"
  REGIONS+=("$region")
done <<<"$REGIONS_SORTED"

require_cmds aws jq
[[ "$PATCH" == "true" ]] || require_cmds tar git

# ------------------------------------------------------------------------------
# Resolve targets: (region, instance, architecture) for every host to update
# ------------------------------------------------------------------------------
T_REGION=() T_ID=() T_STATE=() T_ARCH=() T_AZ=() T_AZID=() T_NAME=() T_PROFILE=()

ec2_filters_json() {
  case "$SELECT_MODE" in
    instance-ids)
      jq -cn --arg v "$SELECT_VALUE" '[{Name: "instance-id", Values: ($v | split(","))}]'
      ;;
    host-profiles)
      jq -cn --arg v "$SELECT_VALUE" '[{Name: "tag:HostProfile", Values: ($v | split(","))}]'
      ;;
    tag)
      jq -cn --arg k "${SELECT_VALUE%%=*}" --arg v "${SELECT_VALUE#*=}" '[{Name: ("tag:" + $k), Values: [$v]}]'
      ;;
  esac
}

FILTERS_JSON="$(jq -c '. + [{Name: "instance-state-name", Values: ["pending", "running", "stopping", "stopped"]}]' <<<"$(ec2_filters_json)")"

for region in "${REGIONS[@]}"; do
  log "Looking up targets in ${region}"
  # shellcheck disable=SC2016 # backticks are JMESPath literals
  rows="$(aws_api ec2 describe-instances \
    --region "$region" \
    --filters "$FILTERS_JSON" \
    --query 'Reservations[].Instances[].[InstanceId, State.Name, Architecture, Placement.AvailabilityZone, Placement.AvailabilityZoneId, Tags[?Key==`Name`] | [0].Value, Tags[?Key==`HostProfile`] | [0].Value]' \
    --output json | jq -r '.[] | map(. // "-") | @tsv')" || die "describe-instances failed in ${region}"
  while IFS=$'\t' read -r id state arch az azid name hp; do
    [[ -n "$id" ]] || continue
    T_REGION+=("$region"); T_ID+=("$id"); T_STATE+=("$state"); T_ARCH+=("$arch")
    T_AZ+=("$az"); T_AZID+=("$azid"); T_NAME+=("$name"); T_PROFILE+=("$hp")
  done <<<"$rows"
done

TARGET_COUNT=${#T_ID[@]}
[[ "$TARGET_COUNT" -gt 0 ]] || die "no instances match ${SELECT_MODE}=${SELECT_VALUE} in: ${REGIONS[*]}"

# Every explicitly requested instance/profile must resolve to exactly one host.
if [[ "$SELECT_MODE" != "tag" ]]; then
  for want in "${REQUESTED[@]}"; do
    matches=0
    for ((i = 0; i < TARGET_COUNT; i++)); do
      if [[ "${T_ID[i]}" == "$want" || "${T_PROFILE[i]}" == "$want" ]]; then
        matches=$((matches + 1))
      fi
    done
    [[ "$matches" -gt 0 ]] || die "'${want}' not found in: ${REGIONS[*]} (wrong --profile account, or pass --region)"
    [[ "$matches" -eq 1 ]] || die "host profile '${want}' matches ${matches} instances; a profile must be exactly one host"
  done
fi

# Stopped hosts are never skipped silently: explicit targets fail, tag sweeps fail too, because a
# fleet deploy that leaves a host behind is drift.
for ((i = 0; i < TARGET_COUNT; i++)); do
  [[ "${T_STATE[i]}" == "running" ]] || die "${T_ID[i]} (${T_NAME[i]}, ${T_REGION[i]}) is ${T_STATE[i]}; start it or narrow the target selection"
  [[ "${T_ARCH[i]}" == "x86_64" || "${T_ARCH[i]}" == "arm64" ]] || die "${T_ID[i]} has unsupported architecture '${T_ARCH[i]}'"
  if [[ "$SCRIPTS_ONLY" != "true" && "$ARCH_REQUEST" != "auto" && "${T_ARCH[i]}" != "$ARCH_REQUEST" ]]; then
    die "--arch ${ARCH_REQUEST} but ${T_ID[i]} (${T_NAME[i]}) is ${T_ARCH[i]}; use --arch auto for mixed fleets"
  fi
done

# Every target must be reachable over SSM before anything is built or uploaded.
for region in "${REGIONS[@]}"; do
  ids=()
  for ((i = 0; i < TARGET_COUNT; i++)); do
    [[ "${T_REGION[i]}" == "$region" ]] && ids+=("${T_ID[i]}")
  done
  [[ ${#ids[@]} -gt 0 ]] || continue
  # shellcheck disable=SC2016 # backticks are JMESPath literals
  online="$(aws_api ssm describe-instance-information \
    --region "$region" \
    --filters "Key=InstanceIds,Values=$(IFS=','; echo "${ids[*]}")" \
    --query 'InstanceInformationList[?PingStatus==`Online`].InstanceId' \
    --output json)" || die "ssm describe-instance-information failed in ${region}"
  for id in "${ids[@]}"; do
    jq -e --arg id "$id" 'index($id) != null' <<<"$online" >/dev/null \
      || die "${id} (${region}) is not Online in SSM; check the SSM agent and the instance role"
  done
done

# ------------------------------------------------------------------------------
# Plan
# ------------------------------------------------------------------------------
# --patch ships nothing from this checkout, so it neither needs nor labels a git revision.
if [[ "$PATCH" != "true" ]]; then
  GIT_LABEL="$(git -C "$REPO_ROOT" rev-parse --short=10 HEAD)" || die "cannot read git HEAD in ${REPO_ROOT}"
  if [[ -n "$(git -C "$REPO_ROOT" status --porcelain --untracked-files=no)" ]]; then
    GIT_LABEL="${GIT_LABEL}-dirty"
  fi
fi

NEEDED_ARCHES=()
if [[ "$SCRIPTS_ONLY" != "true" && "$PATCH" != "true" ]]; then
  for arch in x86_64 arm64; do
    for ((i = 0; i < TARGET_COUNT; i++)); do
      if [[ "${T_ARCH[i]}" == "$arch" ]]; then
        NEEDED_ARCHES+=("$arch")
        break
      fi
    done
  done
fi

if [[ "$PATCH" == "true" ]]; then
  PAYLOAD="security-patch"
elif [[ "$SCRIPTS_ONLY" == "true" ]]; then
  PAYLOAD="scripts+units"
elif [[ "$SYNC_SCRIPTS" == "true" ]]; then
  PAYLOAD="binary(${NEEDED_ARCHES[*]})+scripts+units"
else
  PAYLOAD="binary(${NEEDED_ARCHES[*]})"
fi

if [[ "$PATCH" == "true" ]]; then
  log "Patch plan: payload=${PAYLOAD} (security updates only; no restarts, no reboot)"
else
  log "Deploy plan: git=${GIT_LABEL} payload=${PAYLOAD} retune=${RETUNE} restart=${RESTART_SERVICES} transport=${TRANSPORT}"
fi
printf '  %-3s %-15s %-30s %-20s %-7s %-20s %s\n' "#" "REGION" "AZ (AZ ID)" "INSTANCE" "ARCH" "HOST PROFILE" "NAME" >&2
for ((i = 0; i < TARGET_COUNT; i++)); do
  printf '  %-3s %-15s %-30s %-20s %-7s %-20s %s\n' "$((i + 1))" "${T_REGION[i]}" "${T_AZ[i]} (${T_AZID[i]})" \
    "${T_ID[i]}" "${T_ARCH[i]}" "${T_PROFILE[i]}" "${T_NAME[i]}" >&2
done

if [[ "$DRY_RUN" == "true" ]]; then
  log "Dry run: stopping before build, upload and SSM"
  exit 0
fi

# ------------------------------------------------------------------------------
# Transport preflight, build, bundle, upload (none of it for --patch)
# ------------------------------------------------------------------------------
if [[ "$PATCH" == "true" ]]; then
  log "Patch mode: nothing is built or uploaded"
elif [[ "$TRANSPORT" == "r2" ]]; then
  [[ -n "$R2_ENDPOINT_URL" && -n "$R2_ACCESS_KEY_ID" && -n "$R2_SECRET_ACCESS_KEY" ]] \
    || die "R2_ENDPOINT_URL, R2_ACCESS_KEY_ID and R2_SECRET_ACCESS_KEY must be set for --transport r2"
else
  location="$(aws_api s3api get-bucket-location --bucket "$S3_BUCKET" --query LocationConstraint --output text)" \
    || die "cannot read the region of s3://${S3_BUCKET}"
  case "$location" in
    None|null|"") S3_REGION="us-east-1" ;;
    EU) S3_REGION="eu-west-1" ;;
    *) S3_REGION="$location" ;;
  esac
fi

STAGE_DIR="$(mktemp -d)"
trap 'rm -rf "${STAGE_DIR}"' EXIT
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"

upload_bundle() {
  local path="$1" key="$2"
  case "$TRANSPORT" in
    r2)
      log "Uploading $(basename "$path") -> r2://${R2_BUCKET}/${key}"
      # R2 keys must not be mixed with an AWS profile or session token from the environment.
      env -u AWS_PROFILE -u AWS_DEFAULT_PROFILE -u AWS_SESSION_TOKEN \
        AWS_ACCESS_KEY_ID="$R2_ACCESS_KEY_ID" AWS_SECRET_ACCESS_KEY="$R2_SECRET_ACCESS_KEY" \
        aws "${MM_AWS_TIMEOUTS[@]}" s3 cp "$path" "s3://${R2_BUCKET}/${key}" \
          --endpoint-url "$R2_ENDPOINT_URL" --region auto --only-show-errors \
        || die "R2 upload of ${key} failed"
      ;;
    s3)
      log "Uploading $(basename "$path") -> s3://${S3_BUCKET}/${key} (${S3_REGION})"
      aws_api s3 cp "$path" "s3://${S3_BUCKET}/${key}" --region "$S3_REGION" --only-show-errors \
        || die "S3 upload of ${key} failed"
      ;;
  esac
}

if [[ "$TRANSPORT" == "r2" ]]; then
  BUCKET="$R2_BUCKET"; PREFIX="$R2_PREFIX"
else
  BUCKET="$S3_BUCKET"; PREFIX="$S3_PREFIX"
fi

# One bundle per architecture (or a single arch-independent bundle for --scripts-only).
B_ARCH=() B_KEY=() B_SHA=()
if [[ "$PATCH" == "true" ]]; then
  :
elif [[ "$SCRIPTS_ONLY" == "true" ]]; then
  name="mm-scripts-${STAMP}-${GIT_LABEL}.tar.gz"
  path="$(make_bundle "$STAGE_DIR" "$name" "" "" true)"
  sha="$(sha256_file "$path")"
  B_ARCH+=("any"); B_KEY+=("${PREFIX}/${name}"); B_SHA+=("$sha")
  upload_bundle "$path" "${PREFIX}/${name}"
else
  for arch in "${NEEDED_ARCHES[@]}"; do
    target="$(rust_target "$arch")"
    if [[ "$SKIP_BUILD" != "true" ]]; then
      build_binary "$arch"
    fi
    bin="${REPO_ROOT}/target/${target}/release/mm"
    [[ -f "$bin" ]] || die "compiled binary not found at ${bin}"
    check_elf_arch "$bin" "$arch"

    if [[ "$arch" == "x86_64" ]]; then signer="${REPO_ROOT}/libs/lighter/signer-amd64.so"; else signer="${REPO_ROOT}/libs/lighter/signer-arm64.so"; fi
    if [[ ! -f "$signer" ]]; then
      warn "${signer} not found; bundling without the Lighter native signer"
      signer=""
    fi

    name="mm-${STAMP}-${GIT_LABEL}-${arch}.tar.gz"
    path="$(make_bundle "$STAGE_DIR" "$name" "$bin" "$signer" "$SYNC_SCRIPTS")"
    sha="$(sha256_file "$path")"
    B_ARCH+=("$arch"); B_KEY+=("${PREFIX}/${name}"); B_SHA+=("$sha")
    upload_bundle "$path" "${PREFIX}/${name}"
  done
fi

# ------------------------------------------------------------------------------
# Rolling install (or patch), one host at a time
# ------------------------------------------------------------------------------
DONE_IDS=()
REBOOT_IDS=()
FAILED_INDEX=-1

for ((i = 0; i < TARGET_COUNT; i++)); do
  if [[ "$PATCH" == "true" ]]; then
    body="$PATCH_BODY" comment="rust_crypto_mm security patch" exec_timeout="$SSM_PATCH_TIMEOUT_SEC"
    log "[$((i + 1))/${TARGET_COUNT}] Patching ${T_ID[i]} (${T_NAME[i]}, ${T_AZ[i]}/${T_AZID[i]})"
  else
    # Bundle for this host: the arch-independent one, or the one built for its architecture.
    for ((b = 0; b < ${#B_ARCH[@]}; b++)); do
      [[ "${B_ARCH[b]}" == "any" || "${B_ARCH[b]}" == "${T_ARCH[i]}" ]] && break
    done
    body="$(render_fetch_script "$TRANSPORT" "$BUCKET" "${B_KEY[b]}" "${B_SHA[b]}" "$S3_REGION" "$RESTART_SERVICES" "$RETUNE")"
    comment="rust_crypto_mm deploy ${GIT_LABEL} ${B_ARCH[b]}" exec_timeout="$SSM_EXEC_TIMEOUT_SEC"
    log "[$((i + 1))/${TARGET_COUNT}] Installing ${B_KEY[b]} on ${T_ID[i]} (${T_NAME[i]}, ${T_AZ[i]}/${T_AZID[i]})"
  fi
  if output="$(ssm_run "${T_REGION[i]}" "${T_ID[i]}" "$comment" "$exec_timeout" "$body")" \
     && [[ "$PATCH" != "true" || "$output" == *"MM_PATCH_DONE"* ]]; then
    printf '%s\n' "$output"
    DONE_IDS+=("${T_ID[i]}")
    if [[ "$output" == *"MM_REBOOT_REQUIRED=1"* ]]; then
      REBOOT_IDS+=("${T_ID[i]} (${T_REGION[i]})")
    fi
  else
    printf '%s\n' "$output"
    [[ "$PATCH" != "true" || "$output" == *"MM_PATCH_DONE"* ]] \
      || warn "${T_ID[i]} did not report MM_PATCH_DONE; treating the patch as failed"
    FAILED_INDEX=$i
    break
  fi
done

log "Rollout: ${#DONE_IDS[@]}/${TARGET_COUNT} host(s) updated"
if [[ ${#REBOOT_IDS[@]} -gt 0 ]]; then
  if [[ "$PATCH" == "true" ]]; then
    warn "reboot required to finish the security updates (kernel/libc) on: ${REBOOT_IDS[*]}"
  else
    warn "reboot required to activate new kernel boot arguments on: ${REBOOT_IDS[*]}"
  fi
fi
if [[ "$FAILED_INDEX" -ge 0 ]]; then
  not_attempted=()
  for ((i = FAILED_INDEX + 1; i < TARGET_COUNT; i++)); do
    not_attempted+=("${T_ID[i]}")
  done
  if [[ "$PATCH" == "true" ]]; then step="patch"; else step="install"; fi
  die "${step} failed on ${T_ID[FAILED_INDEX]} (${T_REGION[FAILED_INDEX]}); stopped the rollout. Not attempted: ${not_attempted[*]:-none}"
fi
if [[ "$PATCH" == "true" ]]; then
  log "Patching succeeded (services were not restarted; see MM_NEEDRESTART lines above)"
else
  log "Deployment succeeded"
fi
