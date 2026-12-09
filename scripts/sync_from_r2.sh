#!/usr/bin/env bash
# Incrementally mirrors finalized .mmtick.zst segments from Cloudflare R2 into local recordings/.
#
# Guarantees:
#   - Never deletes or overwrites anything, locally or in R2 (read-only S3 calls only).
#   - Each segment downloads to <path>.partial, is verified, and only then is moved into place
#     with a no-clobber rename. Failed verifications are moved to <dest>/.quarantine/ as evidence.
#   - Already-synced segments (same key, size and ETag in the local manifest) are skipped.
#   - A remote object that changed after it was synced is a conflict: reported, local copy kept.
set -euo pipefail

# shellcheck disable=SC2034  # read by mm_log in lib/common.sh
MM_SCRIPT_NAME="sync_from_r2"
# shellcheck source=lib/common.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib/common.sh"

usage() {
  cat <<EOF
Usage: scripts/sync_from_r2.sh [options]

Mirror finalized .mmtick.zst segments from R2 to <dest>/<object key>.

Options:
  --dest DIR          Local mirror root (default: \$MM_RECORDINGS_DIR/r2 or <repo>/recordings/r2)
  --prefix PREFIX     R2 key prefix to mirror (default: \$R2_PREFIX or "ticks/")
  --max-files N       Download at most N segments this run (default: no limit)
  --require-sha256    Fail segments whose R2 object carries no SHA-256 reference
                      (x-amz-meta-sha256 or ChecksumSHA256)
  --dry-run           List what would be downloaded; write nothing
  -h, --help          Show this help

Environment (never pass these as arguments):
  R2_BUCKET, R2_ACCESS_KEY_ID, R2_SECRET_ACCESS_KEY      required
  R2_ENDPOINT_URL  or  R2_ACCOUNT_ID                      one required

Verification per segment (recorded in <dest>/.r2-sync-manifest.jsonl):
  size              always: local bytes == R2 ContentLength
  zstd_frame        always: MMTICK01 magic + zstd content checksum (zstd -t)
  md5_etag          single-part uploads (ETag is the MD5 of the object)
  sha256_metadata   when the object has x-amz-meta-sha256
  sha256_checksum   when R2 returns a full-object ChecksumSHA256
EOF
}

DEST="${MM_RECORDINGS_DIR:-$MM_REPO_ROOT/recordings}/r2"
PREFIX="${R2_PREFIX:-ticks/}"
MAX_FILES=0
REQUIRE_SHA256=0
DRY_RUN=0

while (( $# > 0 )); do
  case "$1" in
    --dest) DEST="${2:?--dest needs a value}"; shift 2 ;;
    --prefix) PREFIX="${2:?--prefix needs a value}"; shift 2 ;;
    --max-files) MAX_FILES="${2:?--max-files needs a value}"; shift 2 ;;
    --require-sha256) REQUIRE_SHA256=1; shift ;;
    --dry-run) DRY_RUN=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) usage >&2; mm_die "unknown argument: $1" ;;
  esac
done

[[ "$MAX_FILES" =~ ^[0-9]+$ ]] || mm_die "--max-files must be a non-negative integer"
mm_require_cmd aws jq zstd openssl od

: "${R2_BUCKET:?R2_BUCKET must be set}"
: "${R2_ACCESS_KEY_ID:?R2_ACCESS_KEY_ID must be set}"
: "${R2_SECRET_ACCESS_KEY:?R2_SECRET_ACCESS_KEY must be set}"
if [[ -n "${R2_ENDPOINT_URL:-}" ]]; then
  R2_ENDPOINT="$R2_ENDPOINT_URL"
elif [[ -n "${R2_ACCOUNT_ID:-}" ]]; then
  R2_ENDPOINT="https://${R2_ACCOUNT_ID}.r2.cloudflarestorage.com"
  mm_log "R2_ENDPOINT_URL unset; using account endpoint derived from R2_ACCOUNT_ID"
else
  mm_die "set R2_ENDPOINT_URL (or R2_ACCOUNT_ID) to reach the R2 S3 API"
fi

# Scoped credentials: R2 keys go to this aws process only; any AWS SSO profile is ignored.
r2_aws() {
  env -u AWS_PROFILE -u AWS_DEFAULT_PROFILE -u AWS_SESSION_TOKEN \
    AWS_ACCESS_KEY_ID="$R2_ACCESS_KEY_ID" \
    AWS_SECRET_ACCESS_KEY="$R2_SECRET_ACCESS_KEY" \
    AWS_RETRY_MODE=standard AWS_MAX_ATTEMPTS=5 \
    aws --endpoint-url "$R2_ENDPOINT" --region auto \
      --cli-connect-timeout 10 --cli-read-timeout 120 "$@" </dev/null
}

mkdir -p "$DEST"
DEST="$(cd "$DEST" && pwd)"
MANIFEST="$DEST/.r2-sync-manifest.jsonl"
QUARANTINE="$DEST/.quarantine"
LOCK_DIR="$DEST/.r2-sync.lock"

if ! mkdir "$LOCK_DIR" 2>/dev/null; then
  mm_die "another sync holds $LOCK_DIR (if no sync is running, a previous run crashed: remove that directory and rerun)"
fi
# Scratch space for listings and head responses only; segment data never lives here.
WORK="$(mktemp -d "${TMPDIR:-/tmp}/mm-r2-sync.XXXXXX")"
cleanup() {
  rmdir "$LOCK_DIR" 2>/dev/null || true
  rm -rf "$WORK"
}
trap cleanup EXIT

# --- 1. List remote segments and diff against the manifest -------------------------------------
mm_log "listing s3://${R2_BUCKET}/${PREFIX} (dest=$DEST)"
r2_aws s3api list-objects-v2 --bucket "$R2_BUCKET" --prefix "$PREFIX" --output json \
  --query 'Contents[].{key: Key, size: Size, etag: ETag}' > "$WORK/listing.json"

manifest_src="/dev/null"
[[ -f "$MANIFEST" ]] && manifest_src="$MANIFEST"

# state: new | synced | changed (latest manifest line per key wins).
jq -r --slurpfile manifest "$manifest_src" '
  ($manifest | map({key: .key, value: .}) | from_entries) as $m
  | (. // [])[]
  | select(.key | endswith(".mmtick.zst"))
  | (.etag | gsub("\""; "")) as $etag
  | $m[.key] as $prev
  | [ (if $prev == null then "new"
       elif $prev.size_bytes == .size and $prev.etag == $etag then "synced"
       else "changed" end),
      .key, (.size | tostring), $etag ]
  | @tsv' "$WORK/listing.json" > "$WORK/plan.tsv"

listed="$(wc -l < "$WORK/plan.tsv" | tr -d ' ')"
mm_log "found $listed finalized segment(s) under ${PREFIX}"

# --- 2. Per-segment download + verification ----------------------------------------------------
downloaded=0 restored=0 adopted=0 skipped=0 conflicts=0 failed=0 unsafe=0 deferred=0

append_manifest() {
  # append_manifest <key> <size> <etag> <sha256> <state> <checks-csv>
  jq -nc --arg key "$1" --argjson size "$2" --arg etag "$3" --arg sha "$4" \
    --arg state "$5" --arg checks "$6" --arg local_path "$DEST/$1" \
    --arg synced_at "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
    '{key: $key, size_bytes: $size, etag: $etag, sha256_hex: $sha, state: $state,
      verified: ($checks | split(",")), local_path: $local_path, synced_at_utc: $synced_at}' \
    >> "$MANIFEST"
}

quarantine() {
  # quarantine <file> <key> <reason>
  local target
  target="$QUARANTINE/$2.$(mm_utc_stamp)"
  mkdir -p "$(dirname "$target")"
  mv "$1" "$target"
  mm_warn "verification failed for $2: $3 (moved to $target)"
}

# verify_segment <file> <key> <size> <etag> <head-json>; prints "<sha256> <checks-csv>" or returns 1
# with the failure reason on stderr.
verify_segment() {
  local file="$1" key="$2" size="$3" etag="$4" head_json="$5"
  local checks="size" actual_size sha magic meta_sha checksum_b64 checksum_hex md5

  actual_size="$(mm_file_size "$file")"
  if [[ "$actual_size" != "$size" ]]; then
    echo "size mismatch: local=$actual_size remote=$size" >&2
    return 1
  fi

  magic="$(head -c 8 "$file")"
  if [[ "$magic" != "MMTICK01" ]]; then
    echo "missing MMTICK01 magic header" >&2
    return 1
  fi
  if ! tail -c +9 "$file" | zstd -t -q 2>/dev/null; then
    echo "zstd frame/content checksum verification failed" >&2
    return 1
  fi
  checks="$checks,zstd_frame"

  if [[ "$etag" =~ ^[0-9a-f]{32}$ ]]; then
    md5="$(mm_md5_file "$file")"
    if [[ "$md5" != "$etag" ]]; then
      echo "md5 $md5 != single-part ETag $etag" >&2
      return 1
    fi
    checks="$checks,md5_etag"
  fi

  sha="$(mm_sha256_file "$file")"
  meta_sha="$(jq -r '(.Metadata // {}) | (.sha256 // ."sha256-hex" // empty) | ascii_downcase' "$head_json")"
  if [[ -n "$meta_sha" ]]; then
    if [[ "$meta_sha" != "$sha" ]]; then
      echo "sha256 $sha != x-amz-meta-sha256 $meta_sha" >&2
      return 1
    fi
    checks="$checks,sha256_metadata"
  fi
  checksum_b64="$(jq -r '.ChecksumSHA256 // empty' "$head_json")"
  if [[ -n "$checksum_b64" && "$checksum_b64" != *-* ]]; then
    checksum_hex="$(printf '%s' "$checksum_b64" | openssl base64 -d -A | od -An -tx1 | tr -d ' \n')"
    if [[ "$checksum_hex" != "$sha" ]]; then
      echo "sha256 $sha != ChecksumSHA256 $checksum_hex" >&2
      return 1
    fi
    checks="$checks,sha256_checksum"
  fi
  if (( REQUIRE_SHA256 == 1 )) && [[ "$checks" != *sha256_* ]]; then
    echo "--require-sha256: object has no SHA-256 reference (x-amz-meta-sha256 / ChecksumSHA256)" >&2
    return 1
  fi

  printf '%s %s\n' "$sha" "$checks"
}

# head_object <key> <out-json>: one segment's metadata. A failure (after the CLI's own retries) is
# reported and returns 1 so the caller counts it and moves on to the remaining segments.
head_object() {
  if ! r2_aws s3api head-object --bucket "$R2_BUCKET" --key "$1" --checksum-mode ENABLED \
       --output json > "$2" 2> "$WORK/head.err"; then
    mm_warn "head-object failed for $1; retry next run: $(tr '\n' ' ' < "$WORK/head.err" | cut -c1-300)"
    return 1
  fi
}

download_segment() {
  # download_segment <key> <size> <etag> <state-label>
  local key="$1" size="$2" etag="$3" state="$4"
  local final="$DEST/$key" partial="$DEST/$key.partial" head_json="$WORK/head.json"
  local head_size verdict_out reason

  mkdir -p "$(dirname "$final")"
  if ! head_object "$key" "$head_json"; then
    failed=$(( failed + 1 ))
    return 0
  fi
  head_size="$(jq -r '.ContentLength' "$head_json")"
  if [[ "$head_size" != "$size" ]]; then
    mm_warn "$key changed between listing ($size B) and head ($head_size B); retry next run"
    failed=$(( failed + 1 ))
    return 0
  fi

  # .partial files are this script's own scratch output; a crashed run's leftover is replaced.
  if ! r2_aws s3 cp "s3://${R2_BUCKET}/${key}" "$partial" --only-show-errors; then
    mm_warn "download failed for $key; retry next run"
    failed=$(( failed + 1 ))
    return 0
  fi

  if ! verdict_out="$(verify_segment "$partial" "$key" "$size" "$etag" "$head_json" 2>"$WORK/verify.err")"; then
    reason="$(cat "$WORK/verify.err")"
    quarantine "$partial" "$key" "$reason"
    failed=$(( failed + 1 ))
    return 0
  fi

  mv -n "$partial" "$final" || true  # no-clobber; outcome checked below (GNU mv -n may exit 1 on skip)
  if [[ -e "$partial" ]]; then
    quarantine "$partial" "$key" "a different file appeared at $final during download; kept the local file"
    conflicts=$(( conflicts + 1 ))
    return 0
  fi
  append_manifest "$key" "$size" "$etag" "${verdict_out%% *}" "$state" "${verdict_out#* }"
  mm_log "synced $key ($size B, verified: ${verdict_out#* })"
  if [[ "$state" == "restored" ]]; then
    restored=$(( restored + 1 ))
  else
    downloaded=$(( downloaded + 1 ))
  fi
}

adopt_existing() {
  # A file already sits at the mirror path but the manifest does not know it (e.g. a crash between
  # rename and manifest append). Verify it in place instead of downloading or overwriting.
  local key="$1" size="$2" etag="$3" final="$DEST/$1" head_json="$WORK/head.json" verdict_out
  if [[ "$(mm_file_size "$final")" != "$size" ]]; then
    mm_warn "CONFLICT $key: local file exists with a different size than R2; keeping local file untouched"
    conflicts=$(( conflicts + 1 ))
    return 0
  fi
  if ! head_object "$key" "$head_json"; then
    failed=$(( failed + 1 ))
    return 0
  fi
  if ! verdict_out="$(verify_segment "$final" "$key" "$size" "$etag" "$head_json" 2>"$WORK/verify.err")"; then
    mm_warn "CONFLICT $key: existing local file fails verification ($(cat "$WORK/verify.err")); keeping it untouched"
    conflicts=$(( conflicts + 1 ))
    return 0
  fi
  append_manifest "$key" "$size" "$etag" "${verdict_out%% *}" "adopted" "${verdict_out#* }"
  mm_log "adopted existing $key (verified: ${verdict_out#* })"
  adopted=$(( adopted + 1 ))
}

safe_key_re='^[A-Za-z0-9._/-]+$'
budget_left() {
  (( MAX_FILES == 0 || downloaded + restored < MAX_FILES ))
}

while IFS=$'\t' read -r -u 3 state key size etag; do
  if ! [[ "$key" =~ $safe_key_re ]] || [[ "$key" == /* ]] || [[ "/$key/" == */../* ]] \
     || [[ "/$key/" == */./* ]] || [[ "$key" == *//* ]]; then
    mm_warn "UNSAFE key rejected (not written): $key"
    unsafe=$(( unsafe + 1 ))
    continue
  fi
  final="$DEST/$key"

  case "$state" in
    synced)
      if [[ -f "$final" && "$(mm_file_size "$final")" == "$size" ]]; then
        skipped=$(( skipped + 1 ))
        continue
      fi
      if (( DRY_RUN == 1 )); then
        mm_log "[dry-run] would restore missing local copy of $key"
        continue
      fi
      if [[ -e "$final" ]]; then
        mm_warn "CONFLICT $key: local file differs from the synced copy; keeping it untouched"
        conflicts=$(( conflicts + 1 ))
        continue
      fi
      budget_left || { deferred=$(( deferred + 1 )); continue; }
      download_segment "$key" "$size" "$etag" "restored"
      ;;
    changed)
      mm_warn "CONFLICT $key: R2 object changed since it was synced (size/ETag differ); local copy kept, resolve manually"
      conflicts=$(( conflicts + 1 ))
      ;;
    new)
      if [[ -e "$final" ]]; then
        (( DRY_RUN == 1 )) && { mm_log "[dry-run] would verify and adopt existing $key"; continue; }
        adopt_existing "$key" "$size" "$etag"
        continue
      fi
      if (( DRY_RUN == 1 )); then
        mm_log "[dry-run] would download $key ($size B)"
        continue
      fi
      budget_left || { deferred=$(( deferred + 1 )); continue; }
      download_segment "$key" "$size" "$etag" "downloaded"
      ;;
    *)
      mm_die "internal error: unknown plan state '$state' for $key"
      ;;
  esac
done 3< "$WORK/plan.tsv"

mm_log "summary: listed=$listed downloaded=$downloaded restored=$restored adopted=$adopted skipped=$skipped deferred=$deferred conflicts=$conflicts failed=$failed unsafe_keys=$unsafe"
if (( deferred > 0 )); then
  mm_log "$deferred segment(s) deferred by --max-files $MAX_FILES; rerun to continue"
fi
if (( conflicts + failed + unsafe > 0 )); then
  exit 1
fi
