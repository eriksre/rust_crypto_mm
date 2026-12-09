# shellcheck shell=bash
# MM_PATCH_HOST: host half of `deploy_binary.sh --patch`; runs as root on an EC2 host via SSM
# AWS-RunShellScript, one host at a time, in a quiet window the operator picks.
#
# Installs pending Ubuntu security updates (unattended-upgrade's security-only origins) on
# housekeeping core 0 at the lowest CPU and I/O priority, so the isolated trading cores are never
# used. tune_linux.sh keeps core 0 outside the isolated set on every host. The apt timers stay
# disabled: patching happens only when this runs. Services are never restarted here: needrestart
# only lists them, and the operator restarts trading services in their own window.
#
# SSM returns only the first 24,000 characters of stdout, so apt's output goes to a log file on the
# host and stdout carries a short summary plus these lines for deploy_binary.sh and the operator:
#   MM_NEEDRESTART <line>   each needrestart batch-mode line (services or kernel needing a restart)
#   MM_REBOOT_REQUIRED=1    when /var/run/reboot-required exists
#   MM_PATCH_DONE           last line, only when every step succeeded

set -euo pipefail

say() {
  printf '[mm-patch] %s\n' "$*"
}

die() {
  printf '[mm-patch] ERROR: %s\n' "$*" >&2
  exit 1
}

[[ "${EUID}" -eq 0 ]] || die "must run as root"
command -v unattended-upgrade >/dev/null || die "unattended-upgrade is not installed (apt-get install unattended-upgrades)"
if ! command -v taskset >/dev/null || ! command -v ionice >/dev/null; then
  die "taskset/ionice (util-linux) missing"
fi

export DEBIAN_FRONTEND=noninteractive
# needrestart (Ubuntu 24.04 default: restart services automatically) must only list.
export NEEDRESTART_MODE=l

install -d -m 0750 -o root -g adm /var/log/mm-patch
LOG="/var/log/mm-patch/$(date -u +%Y%m%dT%H%M%SZ).log"
say "full apt output: ${LOG}"

# low_priority <step> <cmd...>: runs on core 0 at nice 19 in the idle I/O class (children such as
# dpkg and maintainer scripts inherit all three), appending output to $LOG.
low_priority() {
  local step="$1"
  shift
  if ! taskset -c 0 nice -n 19 ionice -c3 "$@" >>"$LOG" 2>&1; then
    tail -n 40 "$LOG" >&2
    die "${step} failed (full log: ${LOG})"
  fi
}

say "refreshing package lists"
low_priority "apt-get update" apt-get -q -o DPkg::Lock::Timeout=300 -o Acquire::Retries=3 \
  -o Acquire::http::Timeout=30 -o Acquire::https::Timeout=30 update

# Ubuntu's stock 50unattended-upgrades allows only the security pockets (and the frozen release
# pocket), keeps local conffiles, and never reboots on its own.
say "installing security updates (unattended-upgrade)"
low_priority "unattended-upgrade" unattended-upgrade -v
grep -E '^(Packages that (will be|were) upgraded|No packages found that can be upgraded|All upgrades installed)' "$LOG" \
  | cut -c1-2000 | while IFS= read -r line; do say "$line"; done || true

# A package upgrade may restart systemd-networkd or add accounts; re-assert the IMDS fence.
if [[ -x /opt/mm/scripts/tune_linux.sh ]]; then
  /opt/mm/scripts/tune_linux.sh --imds-only || die "IMDS fence (tune_linux.sh --imds-only) failed after patching"
else
  say "WARN /opt/mm/scripts/tune_linux.sh missing; IMDS fence not re-checked (deploy with --sync-scripts)"
fi

# Background apt must stay off on trading hosts (tune_linux.sh disables these units). An upgrade of
# apt or unattended-upgrades must not have turned them back on.
for unit in apt-daily.timer apt-daily-upgrade.timer unattended-upgrades.service; do
  if systemctl is-enabled --quiet "$unit" 2>/dev/null; then
    systemctl disable --now "$unit"
    say "WARN ${unit} was enabled after patching; disabled it again"
  fi
done

# Crash reports hold process memory (possibly keys); apport is masked, so anything here is stale.
# Each file is listed before it is removed.
shopt -s nullglob
for crash in /var/crash/*; do
  [[ -f "$crash" ]] || continue
  say "removing crash report ${crash} ($(stat -c %s "$crash") bytes)"
  rm -f -- "$crash"
done
shopt -u nullglob

if command -v needrestart >/dev/null; then
  while IFS= read -r line; do
    say "MM_NEEDRESTART ${line}"
  done < <(needrestart -b -r l 2>/dev/null | grep -E '^NEEDRESTART-(SVC|KSTA|KCUR|KEXP):' || true)
fi

if [[ -f /var/run/reboot-required ]]; then
  echo "MM_REBOOT_REQUIRED=1"
  if [[ -f /var/run/reboot-required.pkgs ]]; then
    say "reboot required by: $(sort -u /var/run/reboot-required.pkgs | paste -sd, -)"
  fi
fi
echo "MM_PATCH_DONE"
