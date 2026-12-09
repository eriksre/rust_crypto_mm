#!/usr/bin/env bash
# Behavioural test for the host half of deploy_binary.sh (deploys and --patch).
#
# Builds real bundles with lib/bundle.sh, renders the exact SSM command text deploy_binary.sh sends,
# and runs it as root in an Ubuntu 24.04 container laid out like a host bootstrapped before the
# per-service accounts existed (legacy `mm` account, /var/lib/mm a real mount). Real: bash, coreutils,
# useradd, host_accounts.sh, tune_linux.sh --imds-only with kernel policy routing (NET_ADMIN), file
# permissions checked by acting as each account, systemd-analyze verify. Faked: the AWS CLI (serves
# objects from a local "bucket"), systemctl/journalctl (record calls), apt-get, unattended-upgrade
# and needrestart (record argv, CPU affinity, nice and I/O class).
#
# Usage: infra/aws/tests/test_remote_install.sh        (requires a running Docker daemon)

set -euo pipefail

TESTS_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
MM_LOG_TAG="test-remote-install"
# shellcheck source=../lib/common.sh
source "${TESTS_DIR}/../lib/common.sh"
# shellcheck source=../lib/bundle.sh
source "${TESTS_DIR}/../lib/bundle.sh"

BASE_IMAGE="${MM_TEST_IMAGE:-ubuntu:24.04}"
IMAGE="mm-remote-install-test:$(printf '%s' "$BASE_IMAGE" | tr -c 'A-Za-z0-9_.-' '-')"
require_cmds docker
docker info >/dev/null 2>&1 || die "Docker daemon not reachable (start Docker Desktop or 'colima start')"

# Under $HOME: colima only shares the home directory into its VM (macOS mktemp uses /var/folders).
mkdir -p "${HOME}/.cache"
WORK="$(mktemp -d "${HOME}/.cache/mm-remote-install-test.XXXXXX")"
trap 'rm -rf "${WORK}"' EXIT
mkdir -p "${WORK}/bucket/releases" "${WORK}/fakes" "${WORK}/scripts" "${WORK}/stage"

# The host image plus what the real host has and the base image lacks: iproute2 (`ip rule`) and
# systemd (`systemd-analyze verify`). Docker caches it after the first run.
log "Building ${IMAGE} from ${BASE_IMAGE} (cached after the first run)"
printf 'FROM %s\nRUN apt-get update -qq && apt-get install -y -qq --no-install-recommends iproute2 systemd >/dev/null && rm -rf /var/lib/apt/lists/*\n' \
  "$BASE_IMAGE" | docker build -q -t "$IMAGE" - >/dev/null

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
render deploy-v2-migrate.sh mm-v2.tar.gz "$SHA_V2" mm-recorder,mm-engine false
render deploy-v3.sh mm-v3.tar.gz "$SHA_V3" mm-recorder false
render deploy-broken.sh mm-broken.tar.gz "$SHA_BROKEN" mm-recorder false
render deploy-badsha.sh mm-v3.tar.gz "$(printf '0%.0s' {1..64})" mm-recorder false
render retune-v3.sh mm-v3.tar.gz "$SHA_V3" none true
# What `deploy_binary.sh --patch` hands to SSM.
ssm_script_text "$(cat "${MM_AWS_DIR}/remote/patch_host.sh")" >"${WORK}/scripts/patch.sh"
chmod 0755 "${WORK}/scripts/patch.sh"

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
# Fake systemctl: records calls. mm-recorder is enabled and active, and so is any unit <u> with
# /etc/fake-active-<u>. MainPID is /etc/fake-mainpid-<u> when present, else a stable 4242, unless
# /etc/fake-crashloop exists, in which case it changes on every query (a crash-looping service).
echo "$*" >>/var/log/fake-systemctl.log
unit="${*: -1}"
case "$1" in
  is-enabled|is-active) [[ "$unit" == "mm-recorder" || -f "/etc/fake-active-${unit}" ]] ;;
  show)
    if [[ -f /etc/fake-crashloop ]]; then
      n="$(cat /tmp/fake-pid 2>/dev/null || echo 100)"; echo $((n + 1)) >/tmp/fake-pid; echo "$n"
    elif [[ -f "/etc/fake-mainpid-${unit}" ]]; then
      cat "/etc/fake-mainpid-${unit}"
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
if [[ "$*" != "--imds-only" ]]; then touch /var/run/mm-reboot-required; fi
EOF
# Package tools for --patch: record what ran, on which cores, at which nice level and I/O class.
cat >"${WORK}/fakes/fake-apt-tool" <<'EOF'
#!/bin/bash
name="$(basename "$0")"
printf '%s argv=[%s] cpus=%s nice=%s io=%s frontend=%s needrestart=%s\n' "$name" "$*" \
  "$(taskset -cp $$ | sed 's/.*: //')" "$(nice)" "$(ionice -p $$ | cut -d: -f1)" \
  "${DEBIAN_FRONTEND:-}" "${NEEDRESTART_MODE:-}" >>/var/log/fake-apt.log
case "$name" in
  unattended-upgrade)
    [[ ! -f /etc/fake-uu-fail ]] || { echo "E: dpkg was interrupted"; exit 1; }
    echo "Packages that will be upgraded: libc6 openssl"
    echo "All upgrades installed"
    ;;
  needrestart) echo "NEEDRESTART-VER: 3.6"; echo "NEEDRESTART-SVC: mm-engine.service" ;;
esac
EOF
chmod 0755 "${WORK}/fakes/"*

cat >"${WORK}/run_in_container.sh" <<'EOF'
#!/bin/bash
set -uo pipefail
FAILS=0
pass() { printf 'PASS  %s\n' "$1"; }
fail() { printf 'FAIL  %s\n' "$1"; FAILS=$((FAILS + 1)); }
# Subshell: a failing `exit 1` inside a check's loop fails that check, not the whole run.
check() { if ( eval "$2" ); then pass "$1"; else fail "$1"; fi; }
run() { OUT="$("$@" 2>&1)"; RC=$?; }
reloads() { grep -c '^daemon-reload' /var/log/fake-systemctl.log || true; }
# as <account> <cmd...>: run with that account's uid, gid and supplementary groups (like systemd).
as() { local u="$1"; shift; setpriv --reuid="$u" --regid="$u" --init-groups "$@"; }
mode() { stat -c %U:%G:%a "$1"; }
imds_rules() { ip -4 rule show | grep -c 'to 169.254.169.254 uidrange' || true; }
fenced() { ! ip route get 169.254.169.254 uid "$(id -u "$1")" >/dev/null 2>&1; }

# A host as the pre-split user_data.sh.tftpl left it: one `mm` account owning everything.
install -m 0755 /fakes/aws /fakes/systemctl /fakes/journalctl /usr/local/bin/
mountpoint -q /var/lib/mm || { echo "FAIL  /var/lib/mm is not a mount in this container"; exit 1; }
useradd --system --user-group --no-create-home mm
install -d -m 0755 /opt/mm/bin /opt/mm/lib /opt/mm/scripts /opt/mm/releases /etc/systemd/system
install -d -m 0750 -o root -g mm /etc/mm
install -m 0755 -o root -g mm /work/mm-v1 /opt/mm/bin/mm
printf 'R2_BUCKET=mm-ticks\nR2_ENDPOINT_URL=https://fake.r2.cloudflarestorage.com\nR2_ACCESS_KEY_ID=fake-r2-id\nR2_SECRET_ACCESS_KEY=fake-r2-secret\n' >/etc/mm/r2-shipper.env
printf 'MM_ARCH=x86_64\nMM_NPROC=8\nMM_HOUSEKEEPING_CORES=0-1\nMM_ISOLATED_CPUS=2-7\n' >/etc/mm/cpu-layout.env
printf 'MM_ENGINE_ARGS=ingest\n' >/etc/mm/engine.env
chown root:mm /etc/mm/*.env && chmod 0640 /etc/mm/*.env
install -d -m 0750 -o mm -g mm /var/lib/mm/recordings /var/lib/mm/recordings/finalized \
  /var/lib/mm/recordings/shipped /var/lib/mm/state /var/lib/mm/logs
install -m 0640 -o mm -g mm /dev/null /var/lib/mm/recordings/finalized/seg_legacy.mmtick.zst
install -m 0640 -o mm -g mm /dev/null /var/lib/mm/state/engine.state
touch /var/log/fake-systemctl.log

echo "--- 0. migration bundle while the engine still runs as legacy mm and is not restarted"
setpriv --reuid=mm --regid=mm --init-groups sleep 600 &
LEGACY_ENGINE_PID=$!
echo "$LEGACY_ENGINE_PID" >/etc/fake-mainpid-mm-engine
touch /etc/fake-active-mm-engine
run /scripts/deploy-v2.sh
check "deploy refused" '[[ $RC -ne 0 ]]'
check "refusal names the service and both accounts" '[[ "$OUT" == *"mm-engine (runs as mm; the new unit runs it as mm-engine)"* ]]'
check "nothing changed: binary, accounts, /etc/mm" '[[ "$(/opt/mm/bin/mm --version)" == "mm 1.0.0-test" ]] && ! id mm-engine >/dev/null 2>&1 && [[ "$(mode /etc/mm)" == "root:mm:750" ]]'

echo "--- 1. same bundle restarting every moved service: binary + scripts + accounts + units"
run /scripts/deploy-v2-migrate.sh
check "deploy succeeds" '[[ $RC -eq 0 ]]'
[[ $RC -eq 0 ]] || printf '%s\n' "$OUT"
check "new binary live" '[[ "$(/opt/mm/bin/mm --version)" == "mm 2.0.0-test" ]]'
check "previous binary kept as mm.prev" '[[ "$(/opt/mm/bin/mm.prev --version)" == "mm 1.0.0-test" ]]'
check "binary owned root:root 0755" '[[ "$(mode /opt/mm/bin/mm)" == "root:root:755" ]]'
check "host scripts synced (incl. host_accounts.sh)" 'for s in tune_linux.sh ship_r2.sh host_accounts.sh; do cmp -s "/opt/mm/scripts/$s" "/repo/$s" || exit 1; done'
check "all units synced" '( for u in /repo/systemd/*.service; do cmp -s "$u" "/etc/systemd/system/$(basename "$u")" || exit 1; done )'
check "daemon-reload once after unit change" '[[ "$(reloads)" -eq 1 ]]'
check "mm-recorder and mm-engine restarted" 'grep -qx "restart mm-recorder" /var/log/fake-systemctl.log && grep -qx "restart mm-engine" /var/log/fake-systemctl.log'
check "work dir cleaned up" '[[ -z "$(ls -A /opt/mm/releases)" ]]'

check "accounts: recorder and shipper share mm-rec, engine and probe do not" \
  '[[ " $(id -nG mm-recorder) " == *" mm-rec "* && " $(id -nG mm-shipper) " == *" mm-rec "* && " $(id -nG mm-engine) " != *" mm-rec "* && " $(id -nG mm-probe) " != *" mm-rec "* ]]'
check "accounts have no login shell" '[[ "$(getent passwd mm-engine | cut -d: -f7)" == /usr/sbin/nologin ]]'
check "/etc/mm is 0700 root:root and every *.env 0600 root:root" \
  '[[ "$(mode /etc/mm)" == "root:root:700" ]] && for f in /etc/mm/*.env; do [[ "$(mode "$f")" == "root:root:600" ]] || exit 1; done'
check "no service account can read a secret" 'for u in mm mm-recorder mm-shipper mm-engine mm-probe; do ! as "$u" cat /etc/mm/r2-shipper.env >/dev/null 2>&1 || exit 1; done'
check "recordings dirs are 2770 root:mm-rec" 'for d in /var/lib/mm/recordings /var/lib/mm/recordings/finalized /var/lib/mm/recordings/shipped; do [[ "$(mode "$d")" == "root:mm-rec:2770" ]] || exit 1; done'
check "legacy segment joins mm-rec, group-readable, not world-readable" '[[ "$(mode /var/lib/mm/recordings/finalized/seg_legacy.mmtick.zst)" == "mm:mm-rec:640" ]]'
check "recorder writes a segment that inherits group mm-rec (umask 0007 -> 0660)" \
  'as mm-recorder bash -c "umask 0007; echo tick > /var/lib/mm/recordings/finalized/seg_new.mmtick.zst" && [[ "$(mode /var/lib/mm/recordings/finalized/seg_new.mmtick.zst)" == "mm-recorder:mm-rec:660" ]]'
check "shipper reads both segments and moves them to shipped/" \
  'as mm-shipper bash -c "cat /var/lib/mm/recordings/finalized/seg_new.mmtick.zst /var/lib/mm/recordings/finalized/seg_legacy.mmtick.zst >/dev/null && mv /var/lib/mm/recordings/finalized/seg_*.mmtick.zst /var/lib/mm/recordings/shipped/" && [[ -f /var/lib/mm/recordings/shipped/seg_legacy.mmtick.zst ]]'
check "engine owns state/ and logs/engine/ (0700) and can write there" \
  '[[ "$(mode /var/lib/mm/state)" == "mm-engine:mm-engine:700" && "$(mode /var/lib/mm/state/engine.state)" == "mm-engine:mm-engine:640" && "$(mode /var/lib/mm/logs/engine)" == "mm-engine:mm-engine:700" ]] && as mm-engine touch /var/lib/mm/logs/engine/engine.jsonl'
check "recorder owns logs/recorder/ (0700), can write there, and engine/recorder cannot cross-read logs" \
  '[[ "$(mode /var/lib/mm/logs/recorder)" == "mm-recorder:mm-recorder:700" ]] && as mm-recorder touch /var/lib/mm/logs/recorder/recorder.jsonl && ! as mm-recorder ls /var/lib/mm/logs/engine >/dev/null 2>&1 && ! as mm-engine ls /var/lib/mm/logs/recorder >/dev/null 2>&1'
check "engine cannot read recordings; recorder, shipper and probe cannot read state" \
  '! as mm-engine ls /var/lib/mm/recordings >/dev/null 2>&1 && for u in mm-recorder mm-shipper mm-probe; do ! as "$u" ls /var/lib/mm/state >/dev/null 2>&1 || exit 1; done'
check "legacy mm keeps nothing: no recordings, no state" '! as mm ls /var/lib/mm/recordings >/dev/null 2>&1 && ! as mm ls /var/lib/mm/state >/dev/null 2>&1'
check "probe dir is 0750 mm-probe" '[[ "$(mode /var/lib/mm/probes)" == "mm-probe:mm-probe:750" ]]'

check "IMDS fence: one rule per mm account (mm + 4 mm-*)" '[[ "$(imds_rules)" -eq 5 ]]'
check "IMDS fence: every mm account is refused a route to 169.254.169.254" 'for u in mm mm-recorder mm-shipper mm-engine mm-probe; do fenced "$u" || exit 1; done'
check "IMDS fence: root keeps its route (SSM agent, deploys)" 'ip route get 169.254.169.254 >/dev/null'
# Refused at route lookup: an immediate EACCES, not a timeout (unfenced, the SYN just hangs here).
check "IMDS fence: an mm account's connect is refused at once" \
  '[[ "$(timeout 5 setpriv --reuid=mm-engine --regid=mm-engine --init-groups bash -c "exec 3<>/dev/tcp/169.254.169.254/80" 2>&1)" == *"Permission denied"* ]]'
check "systemd-networkd keeps the fence rules across restarts" 'grep -qx "ManageForeignRoutingPolicyRules=no" /etc/systemd/networkd.conf.d/99-mm-keep-imds-rules.conf'
kill "$LEGACY_ENGINE_PID" 2>/dev/null; wait "$LEGACY_ENGINE_PID" 2>/dev/null
rm -f /etc/fake-mainpid-mm-engine /etc/fake-active-mm-engine

echo "--- 2. same bundle again as 'sh <file>' (dash): re-exec guard, idempotent accounts and fence"
ip rule add pref 1050 to 169.254.169.254/32 uidrange 4000-4000 prohibit
run sh /scripts/deploy-v2.sh
check "re-deploy succeeds under sh" '[[ $RC -eq 0 ]]'
check "unchanged files reported" '[[ "$OUT" == *"unchanged /opt/mm/bin/mm"* ]]'
check "no daemon-reload when units unchanged" '[[ "$(reloads)" -eq 1 ]]'
check "host_accounts.sh re-run changes nothing" '[[ "$OUT" != *"re-owned"* && "$OUT" != *"created system user"* ]]'
check "fence rules not duplicated; stale rule in the fence range removed" \
  '[[ "$(imds_rules)" -eq 5 ]] && ! ip -4 rule show | grep -q "uidrange 4000-4000" && [[ "$OUT" == *"removed stale policy rule"* ]]'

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
check "rollback hint keeps root:root ownership" '[[ "$OUT" == *"install -m 0755 -o root -g root /opt/mm/bin/mm.prev /opt/mm/bin/mm"* ]]'
check "rollback copy is the last good binary" '[[ "$(/opt/mm/bin/mm.prev --version)" == "mm 2.0.0-test" ]]'

echo "--- 6. retune with the host's own core layout"
install -m 0755 /fakes/tune_linux.sh /opt/mm/scripts/tune_linux.sh
run /scripts/retune-v3.sh
check "retune deploy succeeds" '[[ $RC -eq 0 ]]'
check "tune_linux.sh got housekeeping cores from cpu-layout.env" 'grep -qx -- "--housekeeping-cores 0-1" /var/log/fake-tune.log'
check "reboot-required marker reported" '[[ "$OUT" == *"MM_REBOOT_REQUIRED=1"* ]]'

echo "--- 7. --patch: security updates on core 0, nice 19, idle I/O; nothing restarted"
for tool in apt-get unattended-upgrade needrestart; do install -m 0755 /fakes/fake-apt-tool "/usr/local/bin/${tool}"; done
install -d /var/crash
printf 'core' >/var/crash/_opt_mm_bin_mm.999.crash
rm -f /var/run/mm-reboot-required
printf 'linux-image-aws\nlibc6\n' >/var/run/reboot-required.pkgs
touch /var/run/reboot-required /etc/fake-active-apt-daily.timer
: >/var/log/fake-tune.log
: >/var/log/fake-systemctl.log
run /scripts/patch.sh
check "patch succeeds and reports completion" '[[ $RC -eq 0 && "$OUT" == *"MM_PATCH_DONE"* ]]'
[[ $RC -eq 0 ]] || printf '%s\n' "$OUT"
check "apt-get update then unattended-upgrade, both on core 0 at nice 19 in the idle I/O class" \
  '[[ "$(sed -n 1p /var/log/fake-apt.log)" == "apt-get argv=["*" update] cpus=0 nice=19 io=idle "* && "$(sed -n 2p /var/log/fake-apt.log)" == "unattended-upgrade argv=[-v] cpus=0 nice=19 io=idle "* ]]'
check "non-interactive, and needrestart only lists" 'grep "^unattended-upgrade" /var/log/fake-apt.log | grep -q "frontend=noninteractive needrestart=l$"'
check "upgraded packages summarised" '[[ "$OUT" == *"Packages that will be upgraded: libc6 openssl"* ]]'
check "services needing a restart listed, none restarted" '[[ "$OUT" == *"MM_NEEDRESTART NEEDRESTART-SVC: mm-engine.service"* ]] && ! grep -q "^restart" /var/log/fake-systemctl.log'
check "reboot-required reported with its packages" '[[ "$OUT" == *"MM_REBOOT_REQUIRED=1"* && "$OUT" == *"reboot required by: libc6,linux-image-aws"* ]]'
check "IMDS fence re-applied after patching" 'grep -qx -- "--imds-only" /var/log/fake-tune.log'
check "a re-enabled apt timer is disabled again" 'grep -qx "disable --now apt-daily.timer" /var/log/fake-systemctl.log && [[ "$OUT" == *"apt-daily.timer was enabled after patching"* ]]'
check "crash reports removed, each named first" '[[ ! -e /var/crash/_opt_mm_bin_mm.999.crash && "$OUT" == *"removing crash report /var/crash/_opt_mm_bin_mm.999.crash (4 bytes)"* ]]'
check "full apt output kept under /var/log/mm-patch (root:adm 0750)" '[[ "$(mode /var/log/mm-patch)" == "root:adm:750" ]] && grep -q "All upgrades installed" /var/log/mm-patch/*.log'

touch /etc/fake-uu-fail
run /scripts/patch.sh
rm -f /etc/fake-uu-fail
check "a failed unattended-upgrade fails the patch without a completion marker" \
  '[[ $RC -ne 0 && "$OUT" != *"MM_PATCH_DONE"* && "$OUT" == *"unattended-upgrade failed"* && "$OUT" == *"dpkg was interrupted"* ]]'

echo "--- 8. host without R2 credentials"
rm -f /etc/mm/r2-shipper.env
run /scripts/deploy-v3.sh
check "deploy fails" '[[ $RC -ne 0 ]]'
check "failure names the missing file" '[[ "$OUT" == *"/etc/mm/r2-shipper.env not found"* ]]'

echo "--- 9. unit files"
install -m 0755 /repo/tune_linux.sh /opt/mm/scripts/tune_linux.sh
run systemd-analyze verify /repo/systemd/*.service
check "systemd 255 accepts every directive (no warnings)" '[[ $RC -eq 0 && -z "$OUT" ]]'
[[ -z "$OUT" ]] || printf '%s\n' "$OUT"
# Directives that attach a seccomp program (checked on every syscall) or a cgroup BPF program
# (checked on every packet), plus W^X denial, which the Go Lighter signer cannot run under. The
# latency-critical units must carry none of them; only mm-r2-shipper may.
PER_EVENT='^(SystemCallFilter|SystemCallArchitectures|SystemCallLog|RestrictAddressFamilies|RestrictNamespaces|RestrictRealtime|RestrictSUIDSGID|LockPersonality|ProtectClock|ProtectKernelTunables|ProtectKernelModules|ProtectKernelLogs|ProtectHostname|PrivateDevices|MemoryDenyWriteExecute|IPAddressDeny|IPAddressAllow|IPIngressFilterPath|IPEgressFilterPath|SocketBindAllow|SocketBindDeny|RestrictNetworkInterfaces|RestrictFileSystems)='
check "mm-engine and mm-recorder carry no per-syscall or per-packet filters" \
  '! grep -hE "$PER_EVENT" /repo/systemd/mm-engine.service /repo/systemd/mm-recorder.service'
check "mm-r2-shipper does take the seccomp-backed restrictions" 'grep -qx "RestrictAddressFamilies=AF_INET AF_INET6 AF_UNIX" /repo/systemd/mm-r2-shipper.service'

echo "--- ${FAILS} failure(s)"
[[ "$FAILS" -eq 0 ]]
EOF
chmod 0755 "${WORK}/run_in_container.sh"

log "Running host install scenarios in ${IMAGE}"
# NET_ADMIN: the IMDS fence installs real policy-routing rules in the container's network namespace.
# tmpfs: host_accounts.sh refuses to lay out /var/lib/mm unless it is a mount (the data volume).
docker run --rm \
  --cap-add NET_ADMIN \
  --tmpfs /var/lib/mm:rw,exec,mode=0755 \
  -v "${WORK}:/work:ro" \
  -v "${WORK}/bucket:/fixtures/mm-ticks:ro" \
  -v "${WORK}/scripts:/scripts:ro" \
  -v "${WORK}/fakes:/fakes:ro" \
  -v "${MM_AWS_DIR}:/repo:ro" \
  "$IMAGE" /work/run_in_container.sh
