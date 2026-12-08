#!/usr/bin/env bash
# Ships finalized zstd .mmtick.zst segments from /var/lib/mm/recordings/finalized to Cloudflare R2.
# Runs strictly on housekeeping core 0 (via mm-r2-shipper.service) so hot trading cores are untouched.
# NEVER deletes tick segments on a timer — shipped files are moved locally to /var/lib/mm/recordings/shipped.

set -euo pipefail

FINALIZED_DIR="${MM_FINALIZED_DIR:-/var/lib/mm/recordings/finalized}"
SHIPPED_DIR="${MM_SHIPPED_DIR:-/var/lib/mm/recordings/shipped}"
POLL_INTERVAL_SEC="${MM_SHIP_POLL_SEC:-15}"
R2_PREFIX="${R2_PREFIX:-ticks}"
HOST_TAG="${MM_HOST_TAG:-$(hostname -s)}"

: "${R2_BUCKET:?R2_BUCKET must be set in /etc/mm/r2-shipper.env}"
: "${R2_ENDPOINT_URL:?R2_ENDPOINT_URL must be set in /etc/mm/r2-shipper.env}"
: "${R2_ACCESS_KEY_ID:?R2_ACCESS_KEY_ID must be set in /etc/mm/r2-shipper.env}"
: "${R2_SECRET_ACCESS_KEY:?R2_SECRET_ACCESS_KEY must be set in /etc/mm/r2-shipper.env}"

mkdir -p "$FINALIZED_DIR" "$SHIPPED_DIR"

log() {
  printf '[r2-shipper] %s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*"
}

warn() {
  printf '[r2-shipper] WARN %s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*" >&2
}

ship_one() {
  local src="$1"
  local base date_part remote_key local_size remote_size
  base="$(basename "$src")"
  date_part="$(date -u -r "$src" +%Y/%m/%d 2>/dev/null || date -u +%Y/%m/%d)"
  remote_key="${R2_PREFIX}/${HOST_TAG}/${date_part}/${base}"
  local_size="$(stat -c%s "$src")"

  if [[ "$local_size" -le 0 ]]; then
    warn "Skipping zero-byte segment ${src}"
    return 0
  fi

  # Idempotent check: if the exact object size already exists in R2, skip re-upload.
  remote_size="$(
    AWS_ACCESS_KEY_ID="$R2_ACCESS_KEY_ID" \
    AWS_SECRET_ACCESS_KEY="$R2_SECRET_ACCESS_KEY" \
    aws s3api head-object \
      --endpoint-url "$R2_ENDPOINT_URL" \
      --region auto \
      --bucket "$R2_BUCKET" \
      --key "$remote_key" \
      --query 'ContentLength' \
      --output text 2>/dev/null || true
  )"

  if [[ "$remote_size" == "$local_size" ]]; then
    log "Already present in R2 (size=${local_size}): s3://${R2_BUCKET}/${remote_key}"
    mv -f "$src" "${SHIPPED_DIR}/${base}"
    return 0
  fi

  log "Uploading ${base} (${local_size} bytes) -> s3://${R2_BUCKET}/${remote_key}"
  if AWS_ACCESS_KEY_ID="$R2_ACCESS_KEY_ID" \
     AWS_SECRET_ACCESS_KEY="$R2_SECRET_ACCESS_KEY" \
     aws s3 cp "$src" "s3://${R2_BUCKET}/${remote_key}" \
       --endpoint-url "$R2_ENDPOINT_URL" \
       --region auto \
       --only-show-errors; then
    remote_size="$(
      AWS_ACCESS_KEY_ID="$R2_ACCESS_KEY_ID" \
      AWS_SECRET_ACCESS_KEY="$R2_SECRET_ACCESS_KEY" \
      aws s3api head-object \
        --endpoint-url "$R2_ENDPOINT_URL" \
        --region auto \
        --bucket "$R2_BUCKET" \
        --key "$remote_key" \
        --query 'ContentLength' \
        --output text 2>/dev/null || echo ""
    )"
    if [[ "$remote_size" == "$local_size" ]]; then
      mv -f "$src" "${SHIPPED_DIR}/${base}"
      log "Verified & moved ${base} to ${SHIPPED_DIR}"
    else
      warn "Size verification mismatch for ${base} (local=${local_size}, remote=${remote_size}); retaining in ${FINALIZED_DIR} for retry"
    fi
  else
    warn "Upload failed for ${base}; retaining in ${FINALIZED_DIR} for retry on next cycle"
  fi
}

log "Starting R2 shipper loop (finalized=${FINALIZED_DIR}, bucket=${R2_BUCKET}, prefix=${R2_PREFIX}/${HOST_TAG})"

while true; do
  shopt -s nullglob
  files=("${FINALIZED_DIR}"/*.mmtick.zst)
  shopt -u nullglob

  for f in "${files[@]}"; do
    # Skip any in-progress temporary files (AsyncTickRecorder writes *.mmtick.zst.tmp before atomic rename).
    [[ "$f" == *.tmp ]] && continue
    [[ -f "$f" ]] || continue
    ship_one "$f"
  done

  sleep "$POLL_INTERVAL_SEC"
done
