#!/usr/bin/env bash
# Installs an extracted deploy bundle on an EC2 host. Shipped inside every bundle as install.sh and
# run as root by fetch_bundle.sh. Installs whichever parts the bundle carries (see lib/bundle.sh).
#
# Promises:
#   - /opt/mm/bin/mm is only replaced by a binary that already ran `mm --version` on this host.
#   - Every file is swapped in with an atomic rename; the previous binary stays at /opt/mm/bin/mm.prev.
#   - A bundle carrying host scripts runs host_accounts.sh (accounts + permissions) and the IMDS
#     fence before any unit naming those accounts is installed or restarted.
#   - A bundle that moves a running service to another account is refused, before anything changes,
#     unless --restart includes that service (its old process would lose its directories).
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

restart_requested() {
  local svc requested=()
  IFS=',' read -r -a requested <<<"$RESTART"
  for svc in "${requested[@]}"; do
    [[ "$svc" == "$1" || "$svc" == "$1.service" ]] && return 0
  done
  return 1
}

# A running service whose unit moves it to another account (e.g. the pre-split `mm` to
# mm-recorder) loses access to its directories the moment host_accounts.sh re-owns them, so the
# install must restart it. Checked before anything on the host changes.
refuse_unrestarted_account_moves() {
  local unit svc new_user pid running_user moves=()
  for unit in "${BUNDLE_DIR}"/systemd/*.service; do
    [[ -f "$unit" ]] || continue
    svc="$(basename "$unit" .service)"
    new_user="$(sed -n 's/^User=//p' "$unit" | tail -n 1)"
    [[ -n "$new_user" ]] || continue
    systemctl is-active --quiet "$svc" || continue
    pid="$(systemctl show -p MainPID --value "$svc")"
    [[ "$pid" =~ ^[1-9][0-9]*$ ]] || continue
    # The process may exit between the two calls; then there is nothing left to cut off.
    running_user="$(ps -o user:32= -p "$pid" | tr -d ' ')" || continue
    [[ -n "$running_user" && "$running_user" != "$new_user" ]] || continue
    restart_requested "$svc" || moves+=("${svc} (runs as ${running_user}; the new unit runs it as ${new_user})")
  done
  if [[ ${#moves[@]} -gt 0 ]]; then
    die "this bundle moves running services to new accounts and host_accounts.sh would cut their current processes off their directories: ${moves[*]}. Nothing was changed. Redeploy in a quiet window with --restart naming every service listed (plus any others you want restarted)."
  fi
}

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

  install -d -m 0755 -o root -g root /opt/mm/bin /opt/mm/lib
  # Libraries first, so the new binary never starts without them.
  for so in "${BUNDLE_DIR}"/lib/*.so; do
    [[ -f "$so" ]] || continue
    swap_in "$so" "/opt/mm/lib/$(basename "$so")" 0755 root root
  done

  if [[ -f /opt/mm/bin/mm ]] && ! cmp -s "${BUNDLE_DIR}/bin/mm" /opt/mm/bin/mm; then
    cp -p /opt/mm/bin/mm /opt/mm/bin/mm.prev.new || die "could not back up /opt/mm/bin/mm"
    mv -f /opt/mm/bin/mm.prev.new /opt/mm/bin/mm.prev
    log "previous binary kept at /opt/mm/bin/mm.prev"
  fi
  swap_in "${BUNDLE_DIR}/bin/mm" /opt/mm/bin/mm 0755 root root
}

install_scripts() {
  local script
  for script in "${BUNDLE_DIR}"/scripts/*.sh; do
    [[ -f "$script" ]] || continue
    install -d -m 0755 -o root -g root /opt/mm/scripts
    swap_in "$script" "/opt/mm/scripts/$(basename "$script")" 0755 root root
  done
}

# Accounts and permissions, then the IMDS fence for any account just created, before units that
# name those accounts are installed or restarted. Only for bundles that carry host scripts.
apply_host_accounts() {
  [[ -f "${BUNDLE_DIR}/scripts/host_accounts.sh" ]] || return 0
  /opt/mm/scripts/host_accounts.sh || die "host_accounts.sh failed; units not installed"
  /opt/mm/scripts/tune_linux.sh --imds-only || die "IMDS fence (tune_linux.sh --imds-only) failed; units not installed"
}

install_units() {
  local unit units_changed=0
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
    die "${svc} did not stay up after restart (MainPID ${pid_before} -> ${pid_after}). Roll back with: install -m 0755 -o root -g root /opt/mm/bin/mm.prev /opt/mm/bin/mm && systemctl restart ${svc}"
  fi
  log "${svc} active (MainPID ${pid_after})"
}

refuse_unrestarted_account_moves
install_binary
install_scripts
apply_host_accounts
install_units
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
