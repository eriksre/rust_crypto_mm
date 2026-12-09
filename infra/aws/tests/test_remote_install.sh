#!/usr/bin/env bash
# Behavioural test for the host half of deploy_binary.sh.
#
# Builds real bundles with lib/bundle.sh, renders the exact SSM command text deploy_binary.sh sends,
# and runs it as root in an Ubuntu 24.04 container laid out like a bootstrapped host. Only the AWS
# CLI (serves objects from a local "bucket") and systemd/journald (record calls) are faked.
#
# Usage: infra/aws/tests/test_remote_install.sh        (requires a running Docker daemon)

set -euo pipefail

TESTS_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
MM_LOG_TAG="test-remote-install"
# shellcheck source=../lib/common.sh
source "${TESTS_DIR}/../lib/common.sh"
# shellcheck source=../lib/bundle.sh
source "${TESTS_DIR}/../lib/bundle.sh"

IMAGE="${MM_TEST_IMAGE:-ubuntu:24.04}"
require_cmds docker
docker info >/dev/null 2>&1 || die "Docker daemon not reachable (start Docker Desktop or 'colima start')"

# Under $HOME: colima only shares the home directory into its VM (macOS mktemp uses /var/folders).
mkdir -p "${HOME}/.cache"
WORK="$(mktemp -d "${HOME}/.cache/mm-remote-install-test.XXXXXX")"
trap 'rm -rf "${WORK}"' EXIT
mkdir -p "${WORK}/bucket/releases" "${WORK}/fakes" "${WORK}/scripts" "${WORK}/stage"

fake_mm() {
  printf '#!/bin/sh\necho "mm %s"\n' "$2" >"${WORK}/$1"
  chmod 0755 "${WORK}/$1"
}
fake_mm mm-v1 "1.0.0-test"
fake_mm mm-v2 "2.0.0-test"
fake_mm mm-v3 "3.0.0-test"
printf '#!/bin/sh\necho "cannot execute binary file: Exec format error" >&2\nexit 126\n' >"${WORK}/mm-broken"
chmod 0755 "${WORK}/mm-broken"

# bundle <name> <binary> <with-scripts>: build into the fake bucket, print its sha256.
bundle() {
  local path
  path="$(make_bundle "${WORK}/stage" "$1" "${WORK}/$2" "" "$3")"
  cp "$path" "${WORK}/bucket/releases/$1"
  sha256_file "$path"
}
SHA_V2="$(bundle mm-v2.tar.gz mm-v2 true)"
SHA_V3="$(bundle mm-v3.tar.gz mm-v3 false)"
SHA_BROKEN="$(bundle mm-broken.tar.gz mm-broken false)"

# render <file> <key> <sha256> <restart> <retune>: the exact text deploy_binary.sh hands to SSM.
render() {
  ssm_script_text "$(render_fetch_script r2 mm-ticks "releases/$2" "$3" "" "$4" "$5")" >"${WORK}/scripts/$1"
  chmod 0755 "${WORK}/scripts/$1"
}
render deploy-v2.sh mm-v2.tar.gz "$SHA_V2" mm-recorder false
render deploy-v3.sh mm-v3.tar.gz "$SHA_V3" mm-recorder false
render deploy-broken.sh mm-broken.tar.gz "$SHA_BROKEN" mm-recorder false
render deploy-badsha.sh mm-v3.tar.gz "$(printf '0%.0s' {1..64})" mm-recorder false
render retune-v3.sh mm-v3.tar.gz "$SHA_V3" none true

cat >"${WORK}/fakes/aws" <<'EOF'
#!/bin/bash
# Fake AWS CLI: `aws s3 cp s3://<bucket>/<key> <dest> ...` copies /fixtures/<bucket>/<key>.
set -euo pipefail
[[ "${1:-} ${2:-}" == "s3 cp" ]] || { echo "fake aws: unsupported call: $*" >&2; exit 2; }
[[ "$AWS_ACCESS_KEY_ID" == "fake-r2-id" && "$AWS_SECRET_ACCESS_KEY" == "fake-r2-secret" ]] \
  || { echo "fake aws: R2 credentials from /etc/mm/r2-shipper.env were not used" >&2; exit 3; }
[[ " $* " == *" --endpoint-url https://fake.r2.cloudflarestorage.com "* ]] \
  || { echo "fake aws: R2 endpoint not passed" >&2; exit 4; }
cp "/fixtures/${3#s3://}" "$4"
EOF
cat >"${WORK}/fakes/systemctl" <<'EOF'
#!/bin/bash
# Fake systemctl: records calls. Only mm-recorder is enabled. MainPID is stable unless
# /etc/fake-crashloop exists, in which case it changes on every query (a crash-looping service).
echo "$*" >>/var/log/fake-systemctl.log
case "$1" in
  is-enabled|is-active) [[ "${*: -1}" == "mm-recorder" ]] ;;
  show)
    if [[ -f /etc/fake-crashloop ]]; then
      n="$(cat /tmp/fake-pid 2>/dev/null || echo 100)"; echo $((n + 1)) >/tmp/fake-pid; echo "$n"
    else
      echo 4242
    fi
    ;;
  *) exit 0 ;;
esac
EOF
printf '#!/bin/sh\necho "fake journal for $*"\n' >"${WORK}/fakes/journalctl"
cat >"${WORK}/fakes/tune_linux.sh" <<'EOF'
#!/bin/bash
echo "$*" >>/var/log/fake-tune.log
touch /var/run/mm-reboot-required
EOF
chmod 0755 "${WORK}/fakes/"*

cat >"${WORK}/run_in_container.sh" <<'EOF'
#!/bin/bash
set -uo pipefail
FAILS=0
pass() { printf 'PASS  %s\n' "$1"; }
fail() { printf 'FAIL  %s\n' "$1"; FAILS=$((FAILS + 1)); }
check() { if eval "$2"; then pass "$1"; else fail "$1"; fi; }
run() { OUT="$("$@" 2>&1)"; RC=$?; }
reloads() { grep -c '^daemon-reload' /var/log/fake-systemctl.log || true; }

# A host as user_data.sh.tftpl leaves it.
install -m 0755 /fakes/aws /fakes/systemctl /fakes/journalctl /usr/local/bin/
useradd --system --user-group --no-create-home mm
install -d -m 0755 /opt/mm/bin /opt/mm/lib /opt/mm/scripts /opt/mm/releases /etc/systemd/system
install -d -m 0750 /etc/mm
install -m 0755 /work/mm-v1 /opt/mm/bin/mm
printf 'R2_BUCKET=mm-ticks\nR2_ENDPOINT_URL=https://fake.r2.cloudflarestorage.com\nR2_ACCESS_KEY_ID=fake-r2-id\nR2_SECRET_ACCESS_KEY=fake-r2-secret\n' >/etc/mm/r2-shipper.env
printf 'MM_ARCH=x86_64\nMM_NPROC=8\nMM_HOUSEKEEPING_CORES=0-1\nMM_ISOLATED_CPUS=2-7\n' >/etc/mm/cpu-layout.env
touch /var/log/fake-systemctl.log

echo "--- 1. binary + scripts + units, executed like the SSM agent (shebang)"
run /scripts/deploy-v2.sh
check "deploy succeeds" '[[ $RC -eq 0 ]]'
check "new binary live" '[[ "$(/opt/mm/bin/mm --version)" == "mm 2.0.0-test" ]]'
check "previous binary kept as mm.prev" '[[ "$(/opt/mm/bin/mm.prev --version)" == "mm 1.0.0-test" ]]'
check "binary owned root:mm 0755" '[[ "$(stat -c %U:%G:%a /opt/mm/bin/mm)" == "root:mm:755" ]]'
check "tune_linux.sh synced" 'cmp -s /opt/mm/scripts/tune_linux.sh /repo/tune_linux.sh'
check "ship_r2.sh synced" 'cmp -s /opt/mm/scripts/ship_r2.sh /repo/ship_r2.sh'
check "all units synced" '( for u in /repo/systemd/*.service; do cmp -s "$u" "/etc/systemd/system/$(basename "$u")" || exit 1; done )'
check "daemon-reload once after unit change" '[[ "$(reloads)" -eq 1 ]]'
check "mm-recorder restarted" 'grep -qx "restart mm-recorder" /var/log/fake-systemctl.log'
check "work dir cleaned up" '[[ -z "$(ls -A /opt/mm/releases)" ]]'

echo "--- 2. same bundle again, executed as 'sh <file>' (dash) to exercise the bash re-exec guard"
run sh /scripts/deploy-v2.sh
check "re-deploy succeeds under sh" '[[ $RC -eq 0 ]]'
check "unchanged files reported" '[[ "$OUT" == *"unchanged /opt/mm/bin/mm"* ]]'
check "no daemon-reload when units unchanged" '[[ "$(reloads)" -eq 1 ]]'

echo "--- 3. binary that cannot run on this host"
run /scripts/deploy-broken.sh
check "deploy fails" '[[ $RC -ne 0 ]]'
check "failure names the cause" '[[ "$OUT" == *"does not run on this host"* ]]'
check "live binary untouched" '[[ "$(/opt/mm/bin/mm --version)" == "mm 2.0.0-test" ]]'

echo "--- 4. bundle whose SHA-256 does not match"
run /scripts/deploy-badsha.sh
check "deploy fails" '[[ $RC -ne 0 ]]'
check "failure names the cause" '[[ "$OUT" == *"SHA-256 mismatch"* ]]'
check "live binary untouched" '[[ "$(/opt/mm/bin/mm --version)" == "mm 2.0.0-test" ]]'

echo "--- 5. service crash-loops after restart"
touch /etc/fake-crashloop
run /scripts/deploy-v3.sh
rm -f /etc/fake-crashloop
check "deploy fails" '[[ $RC -ne 0 ]]'
check "failure names the service" '[[ "$OUT" == *"mm-recorder did not stay up"* ]]'
check "rollback copy is the last good binary" '[[ "$(/opt/mm/bin/mm.prev --version)" == "mm 2.0.0-test" ]]'

echo "--- 6. retune with the host's own core layout"
install -m 0755 /fakes/tune_linux.sh /opt/mm/scripts/tune_linux.sh
run /scripts/retune-v3.sh
check "retune deploy succeeds" '[[ $RC -eq 0 ]]'
check "tune_linux.sh got housekeeping cores from cpu-layout.env" 'grep -qx -- "--housekeeping-cores 0-1" /var/log/fake-tune.log'
check "reboot-required marker reported" '[[ "$OUT" == *"MM_REBOOT_REQUIRED=1"* ]]'

echo "--- 7. host without R2 credentials"
rm -f /etc/mm/r2-shipper.env
run /scripts/deploy-v3.sh
check "deploy fails" '[[ $RC -ne 0 ]]'
check "failure names the missing file" '[[ "$OUT" == *"/etc/mm/r2-shipper.env not found"* ]]'

echo "--- ${FAILS} failure(s)"
[[ "$FAILS" -eq 0 ]]
EOF
chmod 0755 "${WORK}/run_in_container.sh"

log "Running host install scenarios in ${IMAGE}"
docker run --rm \
  -v "${WORK}:/work:ro" \
  -v "${WORK}/bucket:/fixtures/mm-ticks:ro" \
  -v "${WORK}/scripts:/scripts:ro" \
  -v "${WORK}/fakes:/fakes:ro" \
  -v "${MM_AWS_DIR}:/repo:ro" \
  "$IMAGE" /work/run_in_container.sh
