#!/usr/bin/env bash
# Installs an extracted deploy bundle on an EC2 host. Shipped inside every bundle as install.sh and
# run as root by fetch_bundle.sh. Installs whichever parts the bundle carries (see lib/bundle.sh).
#
# Promises:
#   - /opt/mm/bin/mm is only replaced by a binary that already ran `mm --version` on this host.
#   - Every file is swapped in with an atomic rename; the previous binary stays at /opt/mm/bin/mm.prev.
#   - systemd is reloaded only when a unit file changed.
#   - A restarted service must stay active with the same PID for 4s, or the install fails loudly.

set -euo pipefail

BUNDLE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RESTART="none"
RETUNE=false

log() {
  printf '[mm-install] %s\n' "$*"
}

die() {
  printf '[mm-install] ERROR: %s\n' "$*" >&2
  exit 1
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --restart)
      RESTART="${2:?--restart requires a value}"
      shift 2
      ;;
    --retune)
      RETUNE=true
      shift
      ;;
    *)
      die "unknown argument: $1"
      ;;
  esac
done

[[ "${EUID}" -eq 0 ]] || die "must run as root"
getent group mm >/dev/null || die "group 'mm' missing; host was not bootstrapped by user_data.sh.tftpl"

SWAPPED=false
# swap_in <src> <dest> <mode> <owner> <group>: atomically replace dest; sets SWAPPED.
swap_in() {
  local src="$1" dest="$2" mode="$3" owner="$4" group="$5"
  SWAPPED=false
  if [[ -f "$dest" ]] && cmp -s "$src" "$dest"; then
    log "unchanged ${dest}"
    return 0
  fi
  install -m "$mode" -o "$owner" -g "$group" "$src" "${dest}.new" || die "could not stage ${dest}.new"
  mv -f "${dest}.new" "$dest" || die "could not rename ${dest}.new into place"
  SWAPPED=true
  log "updated ${dest}"
}

install_binary() {
  local new_version so
  [[ -f "${BUNDLE_DIR}/bin/mm" ]] || return 0

  if ! new_version="$(LD_LIBRARY_PATH="${BUNDLE_DIR}/lib:/opt/mm/lib" "${BUNDLE_DIR}/bin/mm" --version 2>&1)"; then
    die "new mm binary does not run on this host ($(uname -m)): ${new_version}. Live /opt/mm/bin/mm untouched."
  fi
  log "new binary reports: ${new_version}"

  install -d -m 0755 /opt/mm/bin /opt/mm/lib
  # Libraries first, so the new binary never starts without them.
  for so in "${BUNDLE_DIR}"/lib/*.so; do
    [[ -f "$so" ]] || continue
    swap_in "$so" "/opt/mm/lib/$(basename "$so")" 0755 root mm
  done

  if [[ -f /opt/mm/bin/mm ]] && ! cmp -s "${BUNDLE_DIR}/bin/mm" /opt/mm/bin/mm; then
    cp -p /opt/mm/bin/mm /opt/mm/bin/mm.prev.new || die "could not back up /opt/mm/bin/mm"
    mv -f /opt/mm/bin/mm.prev.new /opt/mm/bin/mm.prev
    log "previous binary kept at /opt/mm/bin/mm.prev"
  fi
  swap_in "${BUNDLE_DIR}/bin/mm" /opt/mm/bin/mm 0755 root mm
}

install_scripts_and_units() {
  local script unit units_changed=0
  for script in "${BUNDLE_DIR}"/scripts/*.sh; do
    [[ -f "$script" ]] || continue
    install -d -m 0755 /opt/mm/scripts
    swap_in "$script" "/opt/mm/scripts/$(basename "$script")" 0755 root root
  done
  for unit in "${BUNDLE_DIR}"/systemd/*.service; do
    [[ -f "$unit" ]] || continue
    swap_in "$unit" "/etc/systemd/system/$(basename "$unit")" 0644 root root
    if [[ "$SWAPPED" == "true" ]]; then
      units_changed=$((units_changed + 1))
    fi
  done
  if [[ "$units_changed" -gt 0 ]]; then
    log "${units_changed} unit file(s) changed; running systemctl daemon-reload"
    systemctl daemon-reload
  fi
}

retune() {
  local housekeeping=""
  [[ -x /opt/mm/scripts/tune_linux.sh ]] || die "/opt/mm/scripts/tune_linux.sh missing; deploy with --sync-scripts"
  if [[ -r /etc/mm/cpu-layout.env ]]; then
    housekeeping="$(sed -n 's/^MM_HOUSEKEEPING_CORES=//p' /etc/mm/cpu-layout.env)"
  fi
  [[ -n "$housekeeping" ]] || die "/etc/mm/cpu-layout.env has no MM_HOUSEKEEPING_CORES; refusing to guess this host's core layout"

  log "re-running tune_linux.sh --housekeeping-cores ${housekeeping}"
  /opt/mm/scripts/tune_linux.sh --housekeeping-cores "$housekeeping"
  if [[ -f /var/run/mm-reboot-required ]]; then
    # deploy_binary.sh looks for this marker and reports which hosts need a reboot.
    echo "MM_REBOOT_REQUIRED=1"
    log "kernel boot arguments changed; reboot this host to activate them"
  fi
}

restart_and_verify() {
  local svc="$1" pid_before pid_after
  if ! systemctl is-enabled --quiet "$svc" && ! systemctl is-active --quiet "$svc"; then
    log "${svc} is neither enabled nor active; installed without starting it"
    return 0
  fi

  systemctl restart "$svc" || die "systemctl restart ${svc} failed"
  sleep 1
  pid_before="$(systemctl show -p MainPID --value "$svc")"
  sleep 4
  pid_after="$(systemctl show -p MainPID --value "$svc")"
  if ! systemctl is-active --quiet "$svc" || [[ "$pid_before" == "0" || "$pid_before" != "$pid_after" ]]; then
    # Diagnostic only; the die below is the failure.
    journalctl -u "$svc" -n 40 --no-pager >&2 || true
    die "${svc} did not stay up after restart (MainPID ${pid_before} -> ${pid_after}). Roll back with: install -m 0755 -o root -g mm /opt/mm/bin/mm.prev /opt/mm/bin/mm && systemctl restart ${svc}"
  fi
  log "${svc} active (MainPID ${pid_after})"
}

install_binary
install_scripts_and_units
if [[ "$RETUNE" == "true" ]]; then
  retune
fi
if [[ "$RESTART" != "none" ]]; then
  IFS=',' read -r -a services <<<"$RESTART"
  for svc in "${services[@]}"; do
    [[ -n "$svc" ]] || continue
    restart_and_verify "$svc"
  done
fi
log "install complete"
