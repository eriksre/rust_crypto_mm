#!/usr/bin/env bash
# Creates the per-service system accounts and enforces who may read and write /etc/mm, /opt/mm and
# /var/lib/mm. Idempotent and quiet on re-runs: only entries that differ are changed, so a deploy
# never rewrites metadata on every recorded segment. Runs as root from user_data.sh.tftpl at first
# boot and from install.sh whenever a deploy bundle carries host scripts, always before units that
# name these accounts are installed or restarted.
#
#   account      writes                                         used by
#   mm-recorder  /var/lib/mm/recordings/** (group mm-rec),      mm-recorder.service
#                /var/lib/mm/logs/recorder
#   mm-shipper   /var/lib/mm/recordings/** (group mm-rec)       mm-r2-shipper.service
#   mm-engine    /var/lib/mm/state, /var/lib/mm/logs/engine     mm-engine.service
#   mm-probe     /var/lib/mm/probes                             scripts/run_tokyo_probe.sh
#
# No account can read another's directories. /etc/mm holds the secrets (*.env); systemd reads
# EnvironmentFile= as root before dropping privileges, so /etc/mm is 0700 root:root and every
# *.env 0600 root:root. The pre-split `mm` account, if present, is left in place but owns nothing.
# tune_linux.sh fences every mm and mm-* account off the instance metadata service (IMDS).

set -euo pipefail

log() {
  printf '[host_accounts] %s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*"
}

die() {
  printf '[host_accounts] ERROR: %s\n' "$*" >&2
  exit 1
}

[[ "${EUID}" -eq 0 ]] || die "must run as root"
# Laying the tree out on the root disk would hide a missing data volume until the disk filled up.
mountpoint -q /var/lib/mm || die "/var/lib/mm is not a mount point (data volume missing?); refusing to lay out directories on the root disk"

# ensure_account <user> [supplementary-group]: nologin system user with its own primary group.
ensure_account() {
  local user="$1" extra_group="${2:-}"
  if ! id -u "$user" >/dev/null 2>&1; then
    useradd --system --user-group --no-create-home --home-dir /nonexistent --shell /usr/sbin/nologin "$user"
    log "created system user ${user} (uid $(id -u "$user"))"
  fi
  if [[ -n "$extra_group" ]] && ! grep -qx "$extra_group" < <(id -nG "$user" | tr ' ' '\n'); then
    usermod --append --groups "$extra_group" "$user"
    log "added ${user} to group ${extra_group}"
  fi
}

# own_tree <dir> <user> <group>: owner and group of everything under <dir> (symlinks themselves,
# never their targets), touching only entries that differ.
own_tree() {
  local dir="$1" user="$2" group="$3" changed
  changed="$(find "$dir" \( ! -user "$user" -o ! -group "$group" \) -print -exec chown -h "${user}:${group}" {} + | wc -l)"
  if [[ "$changed" -gt 0 ]]; then
    log "re-owned ${changed} entr(y/ies) under ${dir} to ${user}:${group}"
  fi
}

if ! getent group mm-rec >/dev/null; then
  groupadd --system mm-rec
  log "created group mm-rec (recordings handoff between mm-recorder and mm-shipper)"
fi
ensure_account mm-recorder mm-rec
ensure_account mm-shipper mm-rec
ensure_account mm-engine
ensure_account mm-probe

# Secrets: root only.
install -d -m 0700 -o root -g root /etc/mm
find /etc/mm -maxdepth 1 -type f -name '*.env' \( ! -user root -o ! -group root -o -perm /0177 \) \
  -exec chown root:root {} + -exec chmod 0600 {} +

# Binaries and libraries: world-executable, writable only by root (the pre-split layout used group mm).
install -d -m 0755 -o root -g root /opt/mm /opt/mm/bin /opt/mm/lib /opt/mm/scripts
own_tree /opt/mm/bin root root
own_tree /opt/mm/lib root root
own_tree /opt/mm/scripts root root

install -d -m 0755 -o root -g root /var/lib/mm

# Recordings: shared by mm-recorder and mm-shipper through group mm-rec. Segments the pre-split `mm`
# account left keep their owner but join group mm-rec and become group-readable; nothing is
# world-readable. setgid keeps every new segment in group mm-rec; the units' UMask=0007 keeps it
# group-readable. The shipper moves segments, which needs write on the directories only.
install -d /var/lib/mm/recordings /var/lib/mm/recordings/finalized /var/lib/mm/recordings/shipped
find /var/lib/mm/recordings ! -group mm-rec -exec chgrp -h mm-rec {} +
find /var/lib/mm/recordings -type f \( ! -perm -g=r -o -perm /o=rwx \) -exec chmod g+r,o-rwx {} +
find /var/lib/mm/recordings -type d \( ! -perm -g=rwx -o -perm /o=rwx \) -exec chmod g+rwx,o-rwx {} +
install -d -m 2770 -o root -g mm-rec \
  /var/lib/mm/recordings /var/lib/mm/recordings/finalized /var/lib/mm/recordings/shipped

install -d -m 0755 -o root -g root /var/lib/mm/logs
install -d -m 0700 -o mm-engine -g mm-engine /var/lib/mm/state /var/lib/mm/logs/engine
own_tree /var/lib/mm/state mm-engine mm-engine
own_tree /var/lib/mm/logs/engine mm-engine mm-engine

install -d -m 0700 -o mm-recorder -g mm-recorder /var/lib/mm/logs/recorder
own_tree /var/lib/mm/logs/recorder mm-recorder mm-recorder

install -d -m 0750 -o mm-probe -g mm-probe /var/lib/mm/probes
own_tree /var/lib/mm/probes mm-probe mm-probe

log "accounts and permissions in place (mm-recorder, mm-shipper, mm-engine, mm-probe; group mm-rec)"
