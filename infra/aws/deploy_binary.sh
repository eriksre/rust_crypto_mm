#!/usr/bin/env bash
# Zero-SSH release build, Cloudflare R2 upload, and AWS SSM deploy helper for rust_crypto_mm.
# Cross-compiles `mm` for Linux x86_64 or arm64, uploads a SHA-256 verified tarball to R2,
# and triggers an atomic install + systemd restart via AWS SSM SendCommand.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

INSTANCE_ID=""
AWS_REGION="${AWS_REGION:-ap-northeast-1}"
AWS_PROFILE_ARG=()
ARCH="x86_64"
BUILD_TOOL="auto"
SKIP_BUILD=false
RESTART_SERVICES="mm-recorder"
R2_BUCKET="${R2_BUCKET:-mm-ticks}"
R2_PREFIX="${R2_RELEASE_PREFIX:-releases}"
R2_ENDPOINT_URL="${R2_ENDPOINT_URL:-}"
R2_ACCESS_KEY_ID="${R2_ACCESS_KEY_ID:-}"
R2_SECRET_ACCESS_KEY="${R2_SECRET_ACCESS_KEY:-}"

usage() {
  cat <<'EOF'
Usage: deploy_binary.sh --instance-id <i-...> [options]

Required:
  --instance-id <id>       Target EC2 instance ID (managed by AWS SSM).

Required environment variables for R2 artifact transfer:
  R2_ENDPOINT_URL          https://<cf-account-id>.r2.cloudflarestorage.com
  R2_ACCESS_KEY_ID         Cloudflare R2 S3-compatible access key ID
  R2_SECRET_ACCESS_KEY     Cloudflare R2 S3-compatible secret access key

Options:
  --region <region>        AWS region (default: ap-northeast-1)
  --profile <profile>      AWS CLI profile name (optional)
  --arch <x86_64|arm64>    Target Linux architecture (default: x86_64; use arm64 for c7g.*)
  --build-tool <tool>      auto | zigbuild | cross | cargo (default: auto)
  --skip-build             Reuse already-built release binary in target/<triple>/release/mm
  --r2-bucket <bucket>     Cloudflare R2 bucket name (default: mm-ticks)
  --r2-prefix <prefix>     R2 object key prefix (default: releases)
  --restart <services>     Comma-separated systemd services to restart (default: mm-recorder; pass 'none' to skip)
  -h, --help               Show this help message
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --instance-id)
      INSTANCE_ID="$2"
      shift 2
      ;;
    --region)
      AWS_REGION="$2"
      shift 2
      ;;
    --profile)
      AWS_PROFILE_ARG=(--profile "$2")
      shift 2
      ;;
    --arch)
      ARCH="$2"
      shift 2
      ;;
    --build-tool)
      BUILD_TOOL="$2"
      shift 2
      ;;
    --skip-build)
      SKIP_BUILD=true
      shift
      ;;
    --r2-bucket)
      R2_BUCKET="$2"
      shift 2
      ;;
    --r2-prefix)
      R2_PREFIX="$2"
      shift 2
      ;;
    --restart)
      RESTART_SERVICES="$2"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "[deploy] ERROR: unknown argument: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

if [[ -z "$INSTANCE_ID" ]]; then
  echo "[deploy] ERROR: --instance-id is required" >&2
  usage >&2
  exit 2
fi

if [[ ! "$INSTANCE_ID" =~ ^i-[0-9a-f]{8,17}$ ]]; then
  echo "[deploy] ERROR: invalid EC2 instance ID format: ${INSTANCE_ID}" >&2
  exit 2
fi

case "$ARCH" in
  x86_64|amd64)
    ARCH="x86_64"
    RUST_TARGET="x86_64-unknown-linux-gnu"
    SIGNER_SO="signer-amd64.so"
    ;;
  arm64|aarch64)
    ARCH="arm64"
    RUST_TARGET="aarch64-unknown-linux-gnu"
    SIGNER_SO="signer-arm64.so"
    ;;
  *)
    echo "[deploy] ERROR: --arch must be x86_64 or arm64 (got '${ARCH}')" >&2
    exit 2
    ;;
esac

if [[ -z "$R2_ENDPOINT_URL" || -z "$R2_ACCESS_KEY_ID" || -z "$R2_SECRET_ACCESS_KEY" ]]; then
  echo "[deploy] ERROR: R2_ENDPOINT_URL, R2_ACCESS_KEY_ID, and R2_SECRET_ACCESS_KEY must be set in environment" >&2
  exit 2
fi

for cmd in aws jq tar; do
  if ! command -v "$cmd" >/dev/null 2>&1; then
    echo "[deploy] ERROR: required command '${cmd}' not found in PATH" >&2
    exit 1
  fi
done

log() {
  printf '[deploy] %s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*"
}

sha256_file() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | awk '{print $1}'
  else
    shasum -a 256 "$1" | awk '{print $1}'
  fi
}

select_build_tool() {
  if [[ "$BUILD_TOOL" != "auto" ]]; then
    printf '%s\n' "$BUILD_TOOL"
    return 0
  fi
  if [[ "$(uname -s)" == "Linux" ]]; then
    printf 'cargo\n'
  elif command -v cargo-zigbuild >/dev/null 2>&1; then
    printf 'zigbuild\n'
  elif command -v cross >/dev/null 2>&1; then
    printf 'cross\n'
  else
    printf 'cargo\n'
  fi
}

if [[ "$SKIP_BUILD" != "true" ]]; then
  tool="$(select_build_tool)"
  log "Building release binary 'mm' for ${RUST_TARGET} using '${tool}'"
  (
    cd "$REPO_ROOT"
    case "$tool" in
      zigbuild)
        cargo zigbuild --release --target "${RUST_TARGET}.2.39" -p mm-cli --bin mm
        ;;
      cross)
        cross build --release --target "${RUST_TARGET}" -p mm-cli --bin mm
        ;;
      cargo)
        cargo build --release --target "${RUST_TARGET}" -p mm-cli --bin mm
        ;;
      *)
        echo "[deploy] ERROR: unknown --build-tool '${tool}'" >&2
        exit 2
        ;;
    esac
  )
fi

BIN_PATH="${REPO_ROOT}/target/${RUST_TARGET}/release/mm"
if [[ ! -f "$BIN_PATH" ]]; then
  echo "[deploy] ERROR: compiled binary not found at ${BIN_PATH}" >&2
  exit 1
fi

GIT_SHA="$(git -C "$REPO_ROOT" rev-parse --short=10 HEAD 2>/dev/null || date -u +%Y%m%d%H%M%S)"
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
BUNDLE_NAME="mm-${STAMP}-${GIT_SHA}-${ARCH}.tar.gz"
STAGE_DIR="$(mktemp -d)"
trap 'rm -rf "${STAGE_DIR}"' EXIT

mkdir -p "${STAGE_DIR}/bin" "${STAGE_DIR}/lib"
cp "$BIN_PATH" "${STAGE_DIR}/bin/mm"
chmod 0755 "${STAGE_DIR}/bin/mm"

SIGNER_SRC="${REPO_ROOT}/libs/lighter/${SIGNER_SO}"
if [[ -f "$SIGNER_SRC" ]]; then
  cp "$SIGNER_SRC" "${STAGE_DIR}/lib/${SIGNER_SO}"
  chmod 0755 "${STAGE_DIR}/lib/${SIGNER_SO}"
else
  log "WARN: ${SIGNER_SRC} not found; packaging binary without Lighter native signer"
fi

TARBALL="${STAGE_DIR}/${BUNDLE_NAME}"
tar -C "$STAGE_DIR" -czf "$TARBALL" bin lib
BUNDLE_SHA256="$(sha256_file "$TARBALL")"
R2_KEY="${R2_PREFIX}/${BUNDLE_NAME}"

log "Uploading ${BUNDLE_NAME} (sha256=${BUNDLE_SHA256}) -> s3://${R2_BUCKET}/${R2_KEY}"
AWS_ACCESS_KEY_ID="$R2_ACCESS_KEY_ID" \
AWS_SECRET_ACCESS_KEY="$R2_SECRET_ACCESS_KEY" \
aws s3 cp "$TARBALL" "s3://${R2_BUCKET}/${R2_KEY}" \
  --endpoint-url "$R2_ENDPOINT_URL" \
  --region auto \
  --only-show-errors

# Remote EC2 pulls the artifact using credentials already stored in /etc/mm/r2-shipper.env
# so R2 secrets are NEVER passed in SSM command parameters or CloudTrail logs!
REMOTE_CMD="$(cat <<EOF
set -euo pipefail
if [[ ! -f /etc/mm/r2-shipper.env ]]; then
  echo "ERROR: /etc/mm/r2-shipper.env not found on host; configure R2 credentials before deploying" >&2
  exit 1
fi
set -a
# shellcheck disable=SC1091
source /etc/mm/r2-shipper.env
set +a
WORKDIR="\$(mktemp -d /opt/mm/releases/deploy.XXXXXX)"
trap 'rm -rf "\${WORKDIR}"' EXIT
AWS_ACCESS_KEY_ID="\${R2_ACCESS_KEY_ID:?}" \
AWS_SECRET_ACCESS_KEY="\${R2_SECRET_ACCESS_KEY:?}" \
aws s3 cp "s3://${R2_BUCKET}/${R2_KEY}" "\${WORKDIR}/${BUNDLE_NAME}" \
  --endpoint-url "\${R2_ENDPOINT_URL:?}" \
  --region auto \
  --only-show-errors
ACTUAL_SHA="\$(sha256sum "\${WORKDIR}/${BUNDLE_NAME}" | awk '{print \$1}')"
if [[ "\${ACTUAL_SHA}" != "${BUNDLE_SHA256}" ]]; then
  echo "ERROR: SHA-256 mismatch (expected=${BUNDLE_SHA256}, actual=\${ACTUAL_SHA})" >&2
  exit 1
fi
tar -C "\${WORKDIR}" -xzf "\${WORKDIR}/${BUNDLE_NAME}"
if [[ -f /opt/mm/bin/mm ]]; then
  cp -f /opt/mm/bin/mm /opt/mm/bin/mm.prev
fi
install -m 0755 -o root -g mm "\${WORKDIR}/bin/mm" /opt/mm/bin/mm.new
mv -f /opt/mm/bin/mm.new /opt/mm/bin/mm
if [[ -d "\${WORKDIR}/lib" ]]; then
  for so in "\${WORKDIR}/lib"/*.so; do
    [[ -f "\${so}" ]] || continue
    install -m 0755 -o root -g mm "\${so}" "/opt/mm/lib/\$(basename "\${so}")"
  done
fi
/opt/mm/bin/mm --version
if [[ "${RESTART_SERVICES}" != "none" ]]; then
  IFS=',' read -r -a svcs <<< "${RESTART_SERVICES}"
  for svc in "\${svcs[@]}"; do
    [[ -z "\${svc}" ]] && continue
    if systemctl is-enabled "\${svc}.service" >/dev/null 2>&1 || systemctl is-active "\${svc}.service" >/dev/null 2>&1; then
      systemctl restart "\${svc}.service"
      systemctl is-active "\${svc}.service"
    else
      echo "Service \${svc}.service is not enabled/active; binary updated without starting it"
    fi
  done
fi
EOF
)"

PARAMS_JSON="$(jq -cn --arg cmd "$REMOTE_CMD" '{commands: [$cmd]}')"

log "Sending SSM deploy command to ${INSTANCE_ID} (${AWS_REGION})"
COMMAND_ID="$(
  aws ssm send-command \
    "${AWS_PROFILE_ARG[@]}" \
    --region "$AWS_REGION" \
    --instance-ids "$INSTANCE_ID" \
    --document-name "AWS-RunShellScript" \
    --comment "Deploy rust_crypto_mm ${GIT_SHA} (${ARCH})" \
    --timeout-seconds 300 \
    --parameters "$PARAMS_JSON" \
    --query 'Command.CommandId' \
    --output text
)"

log "SSM CommandId=${COMMAND_ID}; waiting for completion..."

STATUS="Pending"
for _ in $(seq 1 60); do
  STATUS="$(
    aws ssm get-command-invocation \
      "${AWS_PROFILE_ARG[@]}" \
      --region "$AWS_REGION" \
      --command-id "$COMMAND_ID" \
      --instance-id "$INSTANCE_ID" \
      --query 'Status' \
      --output text 2>/dev/null || echo "Pending"
  )"
  case "$STATUS" in
    Success|Failed|Cancelled|TimedOut|Cancelling)
      break
      ;;
    *)
      sleep 3
      ;;
  esac
done

STDOUT="$(
  aws ssm get-command-invocation \
    "${AWS_PROFILE_ARG[@]}" \
    --region "$AWS_REGION" \
    --command-id "$COMMAND_ID" \
    --instance-id "$INSTANCE_ID" \
    --query 'StandardOutputContent' \
    --output text 2>/dev/null || true
)"
STDERR="$(
  aws ssm get-command-invocation \
    "${AWS_PROFILE_ARG[@]}" \
    --region "$AWS_REGION" \
    --command-id "$COMMAND_ID" \
    --instance-id "$INSTANCE_ID" \
    --query 'StandardErrorContent' \
    --output text 2>/dev/null || true
)"

log "SSM final status: ${STATUS}"
if [[ -n "$STDOUT" && "$STDOUT" != "None" ]]; then
  printf '%s\n' "$STDOUT"
fi
if [[ -n "$STDERR" && "$STDERR" != "None" ]]; then
  printf '%s\n' "$STDERR" >&2
fi

if [[ "$STATUS" != "Success" ]]; then
  echo "[deploy] ERROR: SSM deploy failed with status '${STATUS}' (CommandId=${COMMAND_ID})" >&2
  exit 1
fi

log "Deployment succeeded (${BUNDLE_NAME}, sha256=${BUNDLE_SHA256})"
