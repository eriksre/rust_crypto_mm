#!/usr/bin/env bash
# Ships finalized zstd .mmtick.zst segments from /var/lib/mm/recordings/finalized to Cloudflare R2.
# Runs strictly on housekeeping core 0 (via mm-r2-shipper.service) so hot trading cores are untouched.
# NEVER deletes tick segments on a timer — shipped files are moved locally to /var/lib/mm/recordings/shipped.
# A segment moves only once R2 reports its size and x-amz-meta-sha256 (sync_from_r2.sh --require-sha256);
# a different R2 object is never overwritten. Disk usage >= MM_DISK_WARN_PCT only logs a WARN.

set -euo pipefail

FINALIZED_DIR="${MM_FINALIZED_DIR:-/var/lib/mm/recordings/finalized}"
SHIPPED_DIR="${MM_SHIPPED_DIR:-/var/lib/mm/recordings/shipped}"
POLL_INTERVAL_SEC="${MM_SHIP_POLL_SEC:-15}"
R2_PREFIX="${R2_PREFIX:-ticks}"
HOST_TAG="${MM_HOST_TAG:-$(hostname -s)}"
DISK_WARN_PCT="${MM_DISK_WARN_PCT:-80}"
DISK_WARN_EVERY_SEC="${MM_DISK_WARN_EVERY_SEC:-900}"

: "${R2_BUCKET:?R2_BUCKET must be set in /etc/mm/r2-shipper.env}"
: "${R2_ENDPOINT_URL:?R2_ENDPOINT_URL must be set in /etc/mm/r2-shipper.env}"
: "${R2_ACCESS_KEY_ID:?R2_ACCESS_KEY_ID must be set in /etc/mm/r2-shipper.env}"
: "${R2_SECRET_ACCESS_KEY:?R2_SECRET_ACCESS_KEY must be set in /etc/mm/r2-shipper.env}"
[[ "$DISK_WARN_PCT" =~ ^(100|[1-9]?[0-9])$ && "$DISK_WARN_EVERY_SEC" =~ ^(0|[1-9][0-9]*)$ ]] \
  || { echo "MM_DISK_WARN_PCT must be 0-100, MM_DISK_WARN_EVERY_SEC whole seconds" >&2; exit 1; }
for tool in aws jq sha256sum; do command -v "$tool" >/dev/null || { echo "${tool} is required" >&2; exit 1; }; done

mkdir -p "$FINALIZED_DIR" "$SHIPPED_DIR"
ERR="$(mktemp)"
trap 'rm -f "$ERR"' EXIT

log() {
  printf '[r2-shipper] %s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*"
}

warn() {
  printf '[r2-shipper] WARN %s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*" >&2
}

r2() {
  AWS_ACCESS_KEY_ID="$R2_ACCESS_KEY_ID" AWS_SECRET_ACCESS_KEY="$R2_SECRET_ACCESS_KEY" \
    aws "$@" --endpoint-url "$R2_ENDPOINT_URL" --region auto --cli-connect-timeout 10 --cli-read-timeout 120
}

# r2_head <key>: prints "<ContentLength> <x-amz-meta-sha256 or ->"
r2_head() {
  r2 s3api head-object --bucket "$R2_BUCKET" --key "$1" --output json \
    | jq -r '"\(.ContentLength) \(.Metadata.sha256 // "-")"'
}

ship_one() {
  local src="$1"
  local base date_part remote_key dest size sha remote
  base="$(basename "$src")"
  date_part="$(date -u -r "$src" +%Y/%m/%d 2>/dev/null || date -u +%Y/%m/%d)"
  remote_key="${R2_PREFIX}/${HOST_TAG}/${date_part}/${base}"
  dest="s3://${R2_BUCKET}/${remote_key}"
  size="$(wc -c < "$src" | tr -d ' ')"

  if [[ "$size" -le 0 ]]; then
    warn "Skipping zero-byte segment ${src}"
    return 0
  fi
  sha="$(sha256sum "$src" | awk '{print $1}')"

  # Skip if R2 holds this exact segment. One without sha256 metadata (older shipper; segment names
  # are unique per host) is re-uploaded to gain it.
  if remote="$(r2_head "$remote_key" 2>"$ERR")"; then
    case "$remote" in
      "$size $sha")
        log "Already present in R2 (size=${size} sha256=${sha}): ${dest}"
        mv -f "$src" "${SHIPPED_DIR}/${base}"
        return 0
        ;;
      *" -") ;;
      *)
        warn "R2 object differs (remote size/sha256: ${remote}; local: ${size} ${sha}); not overwriting, retaining ${src}: ${dest}"
        return 0
        ;;
    esac
  elif ! grep -q '(404)' "$ERR"; then
    warn "head-object failed for ${dest}; retaining ${base} for retry: $(tr '\n' ' ' < "$ERR" | cut -c1-300)"
    return 0
  fi

  log "Uploading ${base} (${size} bytes, sha256=${sha}) -> ${dest}"
  if ! r2 s3 cp "$src" "$dest" --metadata "sha256=${sha}" --only-show-errors; then
    warn "Upload failed for ${base}; retaining in ${FINALIZED_DIR} for retry on next cycle"
    return 0
  fi
  remote="$(r2_head "$remote_key" 2>"$ERR")" || remote="head-object failed: $(tr '\n' ' ' < "$ERR" | cut -c1-300)"
  if [[ "$remote" == "$size $sha" ]]; then
    mv -f "$src" "${SHIPPED_DIR}/${base}"
    log "Verified size+sha256 & moved ${base} to ${SHIPPED_DIR}"
  else
    warn "Verification mismatch for ${base} (local: ${size} ${sha}; remote: ${remote}); retaining in ${FINALIZED_DIR} for retry"
  fi
}

count_segments() {
  find "$1" -maxdepth 1 -type f -name '*.mmtick.zst' | wc -l | tr -d ' '
}

# Warns only; never deletes a segment.
last_disk_warn=0
check_disk() {
  local row pct avail now
  row="$(df -Pk "$FINALIZED_DIR" | awk 'NR == 2 { sub(/%$/, "", $5); print $5, $4 }')" || row=""
  read -r pct avail <<< "$row" || true
  if [[ ! "$pct" =~ ^[0-9]+$ || ! "$avail" =~ ^[0-9]+$ ]]; then
    warn "disk_check_failed path=${FINALIZED_DIR} df_row='${row}'"
    return 0
  fi
  now="$(date +%s)"
  (( pct >= DISK_WARN_PCT && now - last_disk_warn >= DISK_WARN_EVERY_SEC )) || return 0
  last_disk_warn="$now"
  warn "disk_usage_high path=${FINALIZED_DIR} usage_pct=${pct} threshold_pct=${DISK_WARN_PCT}" \
    "free_gib=$(awk -v k="$avail" 'BEGIN { printf "%.1f", k / 1048576 }')" \
    "finalized_segments=$(count_segments "$FINALIZED_DIR") shipped_segments=$(count_segments "$SHIPPED_DIR")"
}

log "Starting R2 shipper loop (finalized=${FINALIZED_DIR}, bucket=${R2_BUCKET}, prefix=${R2_PREFIX}/${HOST_TAG}, disk_warn_pct=${DISK_WARN_PCT})"

while true; do
  check_disk

  # Never matches in-progress *.mmtick.zst.tmp files; -f skips the literal pattern when nothing matches.
  for f in "${FINALIZED_DIR}"/*.mmtick.zst; do
    [[ -f "$f" ]] || continue
    ship_one "$f"
  done

  sleep "$POLL_INTERVAL_SEC"
done
