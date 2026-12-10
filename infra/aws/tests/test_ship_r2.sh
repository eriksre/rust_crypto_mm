#!/usr/bin/env bash
# Behavioural tests for ship_r2.sh: SHA-256 metadata on upload and its verification, segments that R2
# cannot confirm staying in finalized/, never overwriting a different R2 object, and the disk WARN.
#
# Runs the real shipper loop with scripts/tests/fakes/aws (R2 as a local directory, the same double
# the sync_from_r2.sh tests use) and a fake `sleep` that ends the loop after a set number of polls.
# The real scripts/sync_from_r2.sh --require-sha256 then pulls what was shipped. df, jq, sha256sum
# and zstd are real; nothing reaches AWS or Cloudflare.
#
# Usage: infra/aws/tests/test_ship_r2.sh

set -euo pipefail

TESTS_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
AWS_DIR="$(cd "${TESTS_DIR}/.." && pwd)"
REPO="$(cd "${AWS_DIR}/../.." && pwd)"
# A failed mktemp must stop the script here: resolving "" would point W (and the EXIT
# trap's rm -rf) at the current directory.
W="$(mktemp -d "${TMPDIR:-/tmp}/mm-ship-r2-test.XXXXXX")"
W="$(cd "$W" && pwd)"
trap 'rm -rf "$W"' EXIT

mkdir -p "$W/bin" "$W/state"
export PATH="$W/bin:$REPO/scripts/tests/fakes:$PATH"
export FAKE_AWS_LOG="$W/aws.log" FAKE_STATE_DIR="$W/state" FAKE_R2_DIR="$W/r2"
export R2_BUCKET=mm-ticks R2_ENDPOINT_URL=https://example.r2.cloudflarestorage.com
export R2_ACCESS_KEY_ID=test-access-key-id R2_SECRET_ACCESS_KEY=test-secret
export R2_PREFIX=ticks MM_HOST_TAG=mm-test-host MM_SHIP_POLL_SEC=0
export MM_FINALIZED_DIR="$W/finalized" MM_SHIPPED_DIR="$W/shipped"
unset MM_DISK_WARN_PCT MM_DISK_WARN_EVERY_SEC FAKE_R2_DROP_METADATA AWS_PROFILE
FIN="$MM_FINALIZED_DIR" SHP="$MM_SHIPPED_DIR"
KEY_DIR="ticks/mm-test-host/2026/12/09"   # <prefix>/<host>/<UTC date of the segment's mtime>
R2="$FAKE_R2_DIR/mm-ticks/$KEY_DIR"

# The shipper's poll clock: returns at once and ends the run (exit 99) at poll number $FAKE_POLLS.
cat > "$W/bin/sleep" <<'EOF'
#!/usr/bin/env bash
n=$(( $(cat "$FAKE_STATE_DIR/polls" 2>/dev/null || echo 0) + 1 ))
echo "$n" > "$FAKE_STATE_DIR/polls"
(( n < ${FAKE_POLLS:?} )) || exit 99
EOF
chmod +x "$W/bin/sleep"

passed=0
failed=0
check() { # check <description> <command...>
  local desc="$1"; shift
  if "$@"; then passed=$((passed + 1)); printf 'ok     %s\n' "$desc"; else failed=$((failed + 1)); printf 'NOT OK %s\n' "$desc"; fi
}
sha() { shasum -a 256 "$1" | awk '{print $1}'; }
uploads() { grep -c ' s3 cp [^ ]* s3://' "$FAKE_AWS_LOG" || true; }
reset() { rm -rf "$FIN" "$SHP" "$FAKE_R2_DIR"; mkdir -p "$FIN" "$SHP" "$R2"; }
# A valid segment (MMTICK01 magic + zstd frame with content checksum, as TickWriter writes) dated
# 2026-12-09 UTC.
make_segment() {
  { printf 'MMTICK01'; head -c 20000 /dev/urandom | zstd -q -c --check; } > "$1"
  TZ=UTC touch -t 202612091015.00 "$1"
}
put_r2_meta() { jq -n --arg s "$2" '{sha256: $s}' > "$1.meta.json"; }
# ship <polls> [VAR=value...]: run the real shipper for <polls> polls. rc 99 = stopped by the fake
# clock after its last poll, i.e. the loop survived every poll.
ship() {
  local polls="$1"; shift
  rm -f "$FAKE_STATE_DIR/polls"
  : > "$FAKE_AWS_LOG"
  env FAKE_POLLS="$polls" "$@" "$AWS_DIR/ship_r2.sh" > "$W/out" 2> "$W/err" && rc=0 || rc=$?
}

# --- New segment: upload with sha256 metadata, verify, move ----------------------------------------
reset
make_segment "$FIN/seg_a.mmtick.zst"
cp -p "$FIN/seg_a.mmtick.zst" "$W/seg_a.orig"
ship 1
check "the shipper completes its poll (stopped only by the fake clock)" test "$rc" -eq 99
check "a new segment is uploaded to <prefix>/<host>/<mtime UTC date>/ byte for byte" cmp -s "$R2/seg_a.mmtick.zst" "$W/seg_a.orig"
check "the R2 object carries x-amz-meta-sha256 equal to the segment's SHA-256" \
  test "$(jq -r .sha256 "$R2/seg_a.mmtick.zst.meta.json" 2>/dev/null)" = "$(sha "$W/seg_a.orig")"
check "once R2 reports its size and SHA-256 the segment moves finalized/ -> shipped/" \
  bash -c "[[ ! -e '$FIN/seg_a.mmtick.zst' ]] && cmp -s '$SHP/seg_a.mmtick.zst' '$W/seg_a.orig'"

"$REPO/scripts/sync_from_r2.sh" --dest "$W/mirror" --require-sha256 > "$W/sync.out" 2>&1 && rc=0 || rc=$?
check "sync_from_r2.sh --require-sha256 accepts the shipped segment, verified against its sha256 metadata" \
  bash -c "[[ $rc -eq 0 ]] && cmp -s '$W/mirror/$KEY_DIR/seg_a.mmtick.zst' '$W/seg_a.orig' \
    && jq -se '[.[] | select(.key == \"$KEY_DIR/seg_a.mmtick.zst\")][0].verified | index(\"sha256_metadata\") != null' '$W/mirror/.r2-sync-manifest.jsonl' >/dev/null"

# --- Already in R2 ----------------------------------------------------------------------------------
reset
make_segment "$FIN/seg_b.mmtick.zst"
cp -p "$FIN/seg_b.mmtick.zst" "$R2/"
put_r2_meta "$R2/seg_b.mmtick.zst" "$(sha "$FIN/seg_b.mmtick.zst")"
ship 1
check "a segment R2 already holds (same size and sha256) is not uploaded again and moves to shipped/" \
  bash -c "[[ $rc -eq 99 && $(uploads) -eq 0 && -f '$SHP/seg_b.mmtick.zst' && ! -e '$FIN/seg_b.mmtick.zst' ]]"

reset
make_segment "$FIN/seg_c.mmtick.zst"
cp -p "$FIN/seg_c.mmtick.zst" "$R2/"
sha_c="$(sha "$FIN/seg_c.mmtick.zst")"
ship 1
check "an R2 copy without sha256 metadata (older shipper) is re-uploaded with it, then the segment moves" \
  bash -c "[[ $rc -eq 99 && $(uploads) -eq 1 && \$(jq -r .sha256 '$R2/seg_c.mmtick.zst.meta.json') == '$sha_c' && -f '$SHP/seg_c.mmtick.zst' ]]"

# --- Segments R2 cannot confirm stay in finalized/ --------------------------------------------------
reset
make_segment "$FIN/seg_d.mmtick.zst"
make_segment "$R2/seg_d.mmtick.zst"
put_r2_meta "$R2/seg_d.mmtick.zst" "$(sha "$R2/seg_d.mmtick.zst")"
cp -p "$R2/seg_d.mmtick.zst" "$W/seg_d.remote"
cp -p "$R2/seg_d.mmtick.zst.meta.json" "$W/seg_d.remote.meta.json"
ship 2
check "an R2 object with a different sha256 is never overwritten" \
  bash -c "[[ $rc -eq 99 && $(uploads) -eq 0 ]] && cmp -s '$R2/seg_d.mmtick.zst' '$W/seg_d.remote' && cmp -s '$R2/seg_d.mmtick.zst.meta.json' '$W/seg_d.remote.meta.json'"
check "the conflicting local segment stays in finalized/ with a WARN on each poll" \
  bash -c "[[ -f '$FIN/seg_d.mmtick.zst' && ! -e '$SHP/seg_d.mmtick.zst' && \$(grep -c 'WARN .*R2 object differs.*not overwriting' '$W/err') -eq 2 ]]"

reset
make_segment "$FIN/seg_e.mmtick.zst"
ship 3 FAKE_R2_DROP_METADATA=1
check "when R2 does not keep the sha256 metadata the segment stays in finalized/ on every poll, never moved on size alone" \
  bash -c "[[ $rc -eq 99 && -f '$FIN/seg_e.mmtick.zst' && ! -e '$SHP/seg_e.mmtick.zst' && $(uploads) -eq 3 \
    && \$(grep -c 'WARN .*Verification mismatch for seg_e.mmtick.zst' '$W/err') -eq 3 ]]"

reset
make_segment "$FIN/seg_f.mmtick.zst"
make_segment "$R2/seg_f.mmtick.zst"
: > "$R2/seg_f.mmtick.zst.head-fail"
ship 1
check "a head-object error other than 404 uploads nothing and keeps the segment for the next poll" \
  bash -c "[[ $rc -eq 99 && $(uploads) -eq 0 && -f '$FIN/seg_f.mmtick.zst' ]] && grep -q 'WARN .*head-object failed.*InternalError' '$W/err'"

# --- Disk usage WARN ----------------------------------------------------------------------------------
# Thresholds of 1% and 100% make the real filesystem's usage cross or not cross them (the test assumes
# the disk running it is neither empty nor completely full).
reset
make_segment "$FIN/seg_g1.mmtick.zst"
make_segment "$FIN/seg_g2.mmtick.zst"
printf 'in progress' > "$FIN/seg_g3.mmtick.zst.tmp"
for i in 1 2 3; do make_segment "$SHP/old_$i.mmtick.zst"; done
on_disk() { (cd "$W" && find finalized shipped -type f -exec shasum -a 256 {} + | awk '{print $1}' | sort); }
before="$(on_disk)"
ship 3 MM_DISK_WARN_PCT=1
check "usage at or above MM_DISK_WARN_PCT logs one WARN per MM_DISK_WARN_EVERY_SEC (default 900 s), not one per poll" \
  bash -c "[[ $rc -eq 99 && \$(grep -c 'disk_usage_high' '$W/err') -eq 1 ]]"
check "the WARN reports usage %, threshold, free GiB and the segment counts in finalized/ and shipped/" \
  grep -Eq "WARN .* disk_usage_high path=$FIN usage_pct=([1-9][0-9]?|100) threshold_pct=1 free_gib=[0-9]+\.[0-9] finalized_segments=2 shipped_segments=3$" "$W/err"
after="$(on_disk)"
check "no file is ever deleted: the same bytes are on disk afterwards (shipped segments moved, .tmp untouched)" \
  bash -c "[[ '$before' == '$after' && -f '$FIN/seg_g3.mmtick.zst.tmp' && -f '$SHP/seg_g1.mmtick.zst' ]]"

ship 3 MM_DISK_WARN_PCT=1 MM_DISK_WARN_EVERY_SEC=0
check "MM_DISK_WARN_EVERY_SEC=0 warns on every poll" test "$(grep -c 'disk_usage_high' "$W/err")" -eq 3
ship 2 MM_DISK_WARN_PCT=100
check "usage below MM_DISK_WARN_PCT logs no disk WARN" bash -c "[[ $rc -eq 99 ]] && ! grep -q 'disk_usage_high' '$W/err'"

for bad in 80% 101 abc; do
  ship 1 MM_DISK_WARN_PCT="$bad"
  check "MM_DISK_WARN_PCT=$bad is refused at startup, before any R2 call" \
    bash -c "[[ $rc -eq 1 && ! -s '$FAKE_AWS_LOG' ]] && grep -q 'MM_DISK_WARN_PCT must be 0-100' '$W/err'"
done

printf '\n%d passed, %d failed\n' "$passed" "$failed"
(( failed == 0 ))
