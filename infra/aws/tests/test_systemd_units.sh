#!/usr/bin/env bash
# Static checks on infra/aws/systemd/*.service: the promises the units make to the hot path and to
# the loss-cap contract. No Docker and no systemd needed; `systemd-analyze verify` of the same files
# runs in tests/test_remote_install.sh.
#
#   - mm-engine and mm-recorder carry no per-syscall or per-packet filter (seccomp / cgroup BPF) and
#     no W^X denial (the Lighter signer's Go runtime needs writable+executable memory)
#   - mm-engine never restarts on the experiment halt exit code (mm_risk::RISK_HALT_EXIT_CODE)
#   - no unit enables a systemd watchdog while mm sends no sd_notify heartbeats
#   - only mm-engine loads the trading credentials, and every env file sits in root-only /etc/mm
#
# Each check also runs against a copy of the units with one violation planted, so a check that can
# no longer fail is caught as well.
#
# Usage: infra/aws/tests/test_systemd_units.sh

set -euo pipefail

TESTS_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
AWS_DIR="$(cd "${TESTS_DIR}/.." && pwd)"
REPO="$(cd "${AWS_DIR}/../.." && pwd)"
UNITS="${AWS_DIR}/systemd"
# A failed mktemp must stop the script here: resolving "" would point W (and the EXIT
# trap's rm -rf) at the current directory.
W="$(mktemp -d "${TMPDIR:-/tmp}/mm-units-test.XXXXXX")"
W="$(cd "$W" && pwd)"
trap 'rm -rf "$W"' EXIT

HOT_UNITS="mm-engine.service mm-recorder.service"
PER_EVENT='^(SystemCallFilter|SystemCallArchitectures|SystemCallLog|RestrictAddressFamilies|RestrictNamespaces|RestrictRealtime|RestrictSUIDSGID|LockPersonality|ProtectClock|ProtectKernelTunables|ProtectKernelModules|ProtectKernelLogs|ProtectHostname|PrivateDevices|MemoryDenyWriteExecute|IPAddressDeny|IPAddressAllow|IPIngressFilterPath|IPEgressFilterPath|SocketBindAllow|SocketBindDeny|RestrictNetworkInterfaces|RestrictFileSystems)='

HALT_EXIT="$(sed -nE 's/^pub const RISK_HALT_EXIT_CODE: i32 = ([0-9]+);.*/\1/p' "${REPO}/crates/risk/src/experiment.rs")"
if [[ ! "$HALT_EXIT" =~ ^[0-9]+$ ]]; then
  echo "FAIL: RISK_HALT_EXIT_CODE not found in crates/risk/src/experiment.rs" >&2
  exit 1
fi
SENDS_HEARTBEATS=no
if grep -rqE 'sd_notify|NOTIFY_SOCKET' "${REPO}/crates"; then SENDS_HEARTBEATS=yes; fi

directives() { # directives <unit file>: active directive lines, comments and blank lines dropped
  grep -Ev '^[[:space:]]*([#;]|$)' "$1" || true
}

violations() { # violations <units dir>: one line per broken promise; nothing when all hold
  local dir="$1" unit file name path got
  for unit in $HOT_UNITS; do
    directives "${dir}/${unit}" | grep -E "$PER_EVENT" | sed "s|^|${unit}: per-event filter |" || true
  done
  got="$(directives "${dir}/mm-engine.service" | sed -nE 's/^RestartPreventExitStatus=//p' | tr '\n' ' ')"
  [[ " ${got} " == *" ${HALT_EXIT} "* ]] \
    || echo "mm-engine.service: RestartPreventExitStatus='${got% }' does not hold halt exit ${HALT_EXIT}"
  for file in "${dir}"/*.service; do
    name="$(basename "$file")"
    if [[ "$SENDS_HEARTBEATS" == no ]] && grep -qE '^WatchdogSec=' <<<"$(directives "$file")"; then
      echo "${name}: WatchdogSec= is set but mm sends no sd_notify heartbeats"
    fi
    while IFS= read -r path; do
      [[ -n "$path" ]] || continue
      [[ "$path" == /etc/mm/*.env ]] || echo "${name}: EnvironmentFile ${path} is outside root-only /etc/mm"
      if [[ "$path" == /etc/mm/trading.env && "$name" != mm-engine.service ]]; then
        echo "${name}: loads the trading credentials"
      fi
    done < <(directives "$file" | sed -nE 's/^EnvironmentFile=-?//p')
  done
}

passed=0
failed=0
check() { # check <description> <command...>
  local desc="$1"; shift
  if "$@"; then passed=$((passed + 1)); printf 'ok     %s\n' "$desc"
  else failed=$((failed + 1)); printf 'NOT OK %s\n' "$desc"; fi
}

planted() { # planted <name> <unit> <line to add, or "-key" to drop that directive>: copy with one change
  local dir="${W}/$1"
  mkdir -p "$dir"
  cp "${UNITS}"/*.service "$dir/"
  if [[ "$3" == -* ]]; then
    grep -v "^${3#-}=" "${UNITS}/$2" > "${dir}/$2" || true
  else
    printf '%s\n' "$3" >> "${dir}/$2"
  fi
  printf '%s' "$dir"
}
caught() { # caught <expected text> <units dir>
  grep -qF "$1" <<<"$(violations "$2")"
}

real="$(violations "$UNITS")"
[[ -z "$real" ]] || printf '%s\n' "$real"
check "the shipped units keep every promise (commented-out directives do not count)" test -z "$real"

check "a seccomp filter on mm-engine is caught" \
  caught "mm-engine.service: per-event filter SystemCallFilter=" "$(planted seccomp mm-engine.service 'SystemCallFilter=@system-service')"
check "W^X denial on mm-recorder is caught" \
  caught "mm-recorder.service: per-event filter MemoryDenyWriteExecute=" "$(planted wx mm-recorder.service 'MemoryDenyWriteExecute=yes')"
check "a per-packet IP filter on mm-engine is caught" \
  caught "mm-engine.service: per-event filter IPAddressDeny=" "$(planted ipdeny mm-engine.service 'IPAddressDeny=any')"
check "mm-engine restarting on the halt exit code is caught" \
  caught "does not hold halt exit ${HALT_EXIT}" "$(planted restart mm-engine.service '-RestartPreventExitStatus')"
if [[ "$SENDS_HEARTBEATS" == no ]]; then
  check "a watchdog without sd_notify heartbeats is caught" \
    caught "mm-recorder.service: WatchdogSec=" "$(planted watchdog mm-recorder.service 'WatchdogSec=15s')"
else
  printf 'SKIP   watchdog check: mm sends sd_notify heartbeats, so WatchdogSec= is allowed\n'
fi
check "trading credentials loaded by a unit other than mm-engine are caught" \
  caught "mm-recorder.service: loads the trading credentials" "$(planted creds mm-recorder.service 'EnvironmentFile=-/etc/mm/trading.env')"
check "an env file outside /etc/mm is caught" \
  caught "mm-r2-shipper.service: EnvironmentFile /home/ubuntu/r2.env is outside" "$(planted envpath mm-r2-shipper.service 'EnvironmentFile=/home/ubuntu/r2.env')"

printf '\n%d passed, %d failed\n' "$passed" "$failed"
(( failed == 0 ))
