#!/usr/bin/env bash
# Idempotent low-latency Linux host tuner for AWS Nitro EC2 (Ubuntu 24.04 LTS, x86_64 & arm64).
# Safe to re-run at any time; use `--nic-only` from mm-nic-tune.service on boot.

set -euo pipefail

NIC_ONLY=false
HOUSEKEEPING_CORES="${MM_HOUSEKEEPING_CORES:-${MM_HOUSEKEEPING_CPUS:-0}}"
TARGET_NIC="${MM_NIC:-}"
GRUB_CHANGED=false

usage() {
  cat <<'EOF'
Usage: tune_linux.sh [--nic-only] [--housekeeping-cores <0|0-1>] [--nic <iface>]

Options:
  --nic-only                     Only apply runtime NIC IRQ pinning & ethtool tuning (used at boot).
  --housekeeping-cores <range>   Cores reserved for OS/IRQs/R2 shipper (default: 0).
  --nic <iface>                  Override primary ENA interface name (auto-detected from default route).
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --nic-only)
      NIC_ONLY=true
      shift
      ;;
    --housekeeping-cores)
      HOUSEKEEPING_CORES="$2"
      shift 2
      ;;
    --nic)
      TARGET_NIC="$2"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "[tune_linux] ERROR: unknown argument: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

if [[ "${EUID}" -ne 0 ]]; then
  echo "[tune_linux] ERROR: must be run as root" >&2
  exit 1
fi

log() {
  printf '[tune_linux] %s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*"
}

warn() {
  printf '[tune_linux] WARN %s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*" >&2
}

# Convert a CPU range like "0" or "0-1" into a hex SMP affinity bitmask (e.g. 1 or 3).
cpu_range_to_hex_mask() {
  local range="$1"
  local start end cpu mask=0
  if [[ "$range" =~ ^([0-9]+)-([0-9]+)$ ]]; then
    start="${BASH_REMATCH[1]}"
    end="${BASH_REMATCH[2]}"
  elif [[ "$range" =~ ^([0-9]+)$ ]]; then
    start="${BASH_REMATCH[1]}"
    end="${BASH_REMATCH[1]}"
  else
    echo "invalid"
    return 1
  fi
  for ((cpu = start; cpu <= end; cpu++)); do
    mask=$((mask | (1 << cpu)))
  done
  printf '%x\n' "$mask"
}

detect_primary_nic() {
  if [[ -n "$TARGET_NIC" ]]; then
    printf '%s\n' "$TARGET_NIC"
    return 0
  fi
  ip -o -4 route show to default | awk '{print $5; exit}'
}

configure_chrony() {
  log "Configuring chrony against AWS Time Sync (169.254.169.123 + /dev/ptp0 if present)"
  mkdir -p /etc/chrony/conf.d

  # Persist kernel modules across reboots so /dev/ptp0 and BBR load before chrony & sysctl
  mkdir -p /etc/modules-load.d
  cat > /etc/modules-load.d/99-mm-low-latency.conf <<'EOF'
# Managed by tune_linux.sh
ptp_kvm
tcp_bbr
EOF
  chmod 0644 /etc/modules-load.d/99-mm-low-latency.conf

  # Best-effort load of PTP KVM driver if not already active on Nitro
  if [[ ! -e /dev/ptp0 ]]; then
    modprobe ptp_kvm 2>/dev/null || true
  fi

  local conf="/etc/chrony/conf.d/99-aws-time.conf"
  {
    echo "# Managed by tune_linux.sh — AWS Nitro sub-100us UTC clock synchronization"
    echo "server 169.254.169.123 prefer iburst minpoll 4 maxpoll 4"
    if [[ -c /dev/ptp0 ]]; then
      echo "refclock PHC /dev/ptp0 poll 0 dpoll -2 offset 0 prefer"
    else
      echo "# /dev/ptp0 not present at tune time; using link-local AWS NTP 169.254.169.123"
    fi
    echo "makestep 0.1 3"
  } > "${conf}.tmp"

  if [[ -c /dev/ptp0 ]]; then
    log "Detected Nitro hardware PTP clock /dev/ptp0 — enabled PHC refclock"
  else
    warn "/dev/ptp0 not detected; using AWS Time Sync NTP 169.254.169.123"
  fi

  if ! cmp -s "${conf}.tmp" "$conf" 2>/dev/null; then
    mv "${conf}.tmp" "$conf"
    chmod 0644 "$conf"
    if systemctl list-unit-files chrony.service >/dev/null 2>&1; then
      systemctl enable --now chrony.service
      systemctl restart chrony.service
    elif systemctl list-unit-files chronyd.service >/dev/null 2>&1; then
      systemctl enable --now chronyd.service
      systemctl restart chronyd.service
    else
      warn "chrony/chronyd systemd unit not found; install chrony package"
    fi
  else
    rm -f "${conf}.tmp"
    log "chrony config unchanged"
  fi
}

configure_sysctl() {
  log "Writing persistent low-latency sysctl config /etc/sysctl.d/99-mm-low-latency.conf"
  local conf="/etc/sysctl.d/99-mm-low-latency.conf"
  cat > "${conf}.tmp" <<'EOF'
# Managed by tune_linux.sh — Low-latency crypto market-data & execution networking
# Note on TCP_NODELAY: Linux does not expose a global `net.ipv4.tcp_nodelay` sysctl.
# TCP_NODELAY and TCP_QUICKACK are enforced per-socket in Rust (`mm-ingest` via socket2).

# Busy-polling: spin in kernel socket read for 50 us before sleeping (eliminates wakeup latency)
net.core.busy_poll = 50
net.core.busy_read = 50

# Larger socket buffers to absorb multi-venue burst snapshots (150 KB+ L2 snapshots) without drops
net.core.rmem_max = 16777216
net.core.wmem_max = 16777216
net.core.rmem_default = 1048576
net.core.wmem_default = 1048576
net.ipv4.tcp_rmem = 4096 1048576 16777216
net.ipv4.tcp_wmem = 4096 1048576 16777216
net.core.netdev_max_backlog = 16384
net.core.netdev_budget = 600
net.core.netdev_budget_usecs = 8000
net.core.optmem_max = 65536
net.core.somaxconn = 4096

# Low-latency TCP stack (leading '-' tells systemd-sysctl to skip cleanly if removed on newer kernels)
-net.ipv4.tcp_low_latency = 1
net.ipv4.tcp_slow_start_after_idle = 0
net.ipv4.tcp_sack = 1
net.ipv4.tcp_timestamps = 1
net.ipv4.tcp_fastopen = 3
net.ipv4.tcp_tw_reuse = 1
net.ipv4.tcp_fin_timeout = 15
net.ipv4.tcp_keepalive_time = 15
net.ipv4.tcp_keepalive_intvl = 5
net.ipv4.tcp_keepalive_probes = 3
net.core.default_qdisc = fq
net.ipv4.tcp_congestion_control = bbr

# Scheduler, VM, and profiling hygiene (reduce background jitter; enable perf/eBPF profiling)
vm.swappiness = 1
vm.dirty_background_ratio = 3
vm.dirty_ratio = 10
vm.stat_interval = 10
-kernel.numa_balancing = 0
-kernel.sched_autogroup_enabled = 0
kernel.perf_event_paranoid = -1
kernel.kptr_restrict = 0
EOF

  if ! cmp -s "${conf}.tmp" "$conf" 2>/dev/null; then
    mv "${conf}.tmp" "$conf"
    chmod 0644 "$conf"
  else
    rm -f "${conf}.tmp"
  fi

  # Ensure BBR kernel module is loaded before sysctl applies tcp_congestion_control=bbr
  modprobe tcp_bbr 2>/dev/null || true

  # Apply with -e so kernel-removed optional knobs (like tcp_low_latency on Linux 6.8) do not abort
  sysctl -e -p "$conf"
}

configure_grub_cpu_isolation() {
  local nproc_count arch hk_end iso_start iso_range extra_x86_args grub_args
  # Use `nproc --all` so re-running tune_linux.sh on an already-isolated host
  # (where unpinned shells only see housekeeping core 0) still detects all physical CPUs.
  nproc_count="$(nproc --all)"
  arch="$(uname -m)"

  if [[ "$nproc_count" -lt 2 ]]; then
    warn "Host has only ${nproc_count} vCPU(s); skipping isolcpus/nohz_full configuration"
    return 0
  fi

  if [[ "$HOUSEKEEPING_CORES" =~ ^0-([0-9]+)$ ]]; then
    hk_end="${BASH_REMATCH[1]}"
  elif [[ "$HOUSEKEEPING_CORES" == "0" ]]; then
    hk_end=0
  else
    warn "Unsupported MM_HOUSEKEEPING_CORES='${HOUSEKEEPING_CORES}'; defaulting to core 0"
    HOUSEKEEPING_CORES="0"
    hk_end=0
  fi

  iso_start=$((hk_end + 1))
  if [[ "$iso_start" -ge "$nproc_count" ]]; then
    warn "Housekeeping range '${HOUSEKEEPING_CORES}' consumes all ${nproc_count} cores; falling back to core 0"
    HOUSEKEEPING_CORES="0"
    iso_start=1
  fi

  if [[ "$iso_start" -eq $((nproc_count - 1)) ]]; then
    iso_range="${iso_start}"
  else
    iso_range="${iso_start}-$((nproc_count - 1))"
  fi

  extra_x86_args=""
  if [[ "$arch" == "x86_64" ]]; then
    extra_x86_args=" intel_idle.max_cstate=1 processor.max_cstate=1"
  fi

  grub_args="isolcpus=managed_irq,domain,${iso_range} nohz_full=${iso_range} rcu_nocbs=${iso_range} rcu_nocb_poll irqaffinity=${HOUSEKEEPING_CORES} transparent_hugepage=madvise${extra_x86_args}"

  log "Computed CPU topology (arch=${arch}, nproc=${nproc_count}): housekeeping=${HOUSEKEEPING_CORES}, isolated=${iso_range}"

  mkdir -p /etc/mm
  cat > /etc/mm/cpu-layout.env <<EOF
# Auto-generated by tune_linux.sh
MM_ARCH=${arch}
MM_NPROC=${nproc_count}
MM_HOUSEKEEPING_CORES=${HOUSEKEEPING_CORES}
MM_ISOLATED_CPUS=${iso_range}
EOF
  chmod 0644 /etc/mm/cpu-layout.env

  mkdir -p /etc/default/grub.d
  local grub_file="/etc/default/grub.d/99-mm-low-latency.cfg"
  cat > "${grub_file}.tmp" <<EOF
# Managed by tune_linux.sh — CPU isolation & tickless kernel boot arguments
GRUB_CMDLINE_LINUX_DEFAULT="\${GRUB_CMDLINE_LINUX_DEFAULT} ${grub_args}"
EOF

  if ! cmp -s "${grub_file}.tmp" "$grub_file" 2>/dev/null; then
    mv "${grub_file}.tmp" "$grub_file"
    chmod 0644 "$grub_file"
    if command -v update-grub >/dev/null 2>&1; then
      log "Updating GRUB configuration (reboot required for new kernel args to take effect)"
      update-grub
      GRUB_CHANGED=true
    else
      warn "update-grub not found; GRUB file written to ${grub_file} but bootloader was not regenerated"
    fi
  else
    rm -f "${grub_file}.tmp"
    log "GRUB isolation config unchanged"
  fi
}

configure_systemd_and_ulimits() {
  log "Configuring LimitNOFILE=1048576 and LimitMEMLOCK=infinity for systemd and mm user"
  mkdir -p /etc/systemd/system.conf.d
  local sysd_conf="/etc/systemd/system.conf.d/99-mm-limits.conf"
  cat > "${sysd_conf}.tmp" <<'EOF'
# Managed by tune_linux.sh
[Manager]
DefaultLimitNOFILE=1048576
DefaultLimitMEMLOCK=infinity
EOF
  if ! cmp -s "${sysd_conf}.tmp" "$sysd_conf" 2>/dev/null; then
    mv "${sysd_conf}.tmp" "$sysd_conf"
    chmod 0644 "$sysd_conf"
    systemctl daemon-reexec || systemctl daemon-reload
  else
    rm -f "${sysd_conf}.tmp"
  fi

  mkdir -p /etc/security/limits.d
  cat > /etc/security/limits.d/99-mm.conf <<'EOF'
# Managed by tune_linux.sh
mm soft nofile 1048576
mm hard nofile 1048576
mm soft memlock unlimited
mm hard memlock unlimited
EOF
  chmod 0644 /etc/security/limits.d/99-mm.conf
}

disable_background_jitter_services() {
  log "Disabling noisy background OS timers/services that cause CPU/IO jitter"
  local units=(
    apt-daily.timer
    apt-daily-upgrade.timer
    unattended-upgrades.service
    man-db.timer
    motd-news.timer
    fwupd-refresh.timer
    e2scrub_all.timer
    fstrim.timer
  )
  local unit
  for unit in "${units[@]}"; do
    if systemctl list-unit-files "$unit" >/dev/null 2>&1; then
      systemctl disable --now "$unit" 2>/dev/null || true
    fi
  done

  # Set THP to madvise / defrag=never immediately and persist across reboots via systemd-tmpfiles
  mkdir -p /etc/tmpfiles.d
  cat > /etc/tmpfiles.d/99-mm-thp.conf <<'EOF'
# Managed by tune_linux.sh — avoid synchronous khugepaged compaction stalls
w /sys/kernel/mm/transparent_hugepage/enabled - - - - madvise
w /sys/kernel/mm/transparent_hugepage/defrag  - - - - never
EOF
  chmod 0644 /etc/tmpfiles.d/99-mm-thp.conf
  if [[ -w /sys/kernel/mm/transparent_hugepage/enabled ]]; then
    echo madvise > /sys/kernel/mm/transparent_hugepage/enabled 2>/dev/null || true
  fi
  if [[ -w /sys/kernel/mm/transparent_hugepage/defrag ]]; then
    echo never > /sys/kernel/mm/transparent_hugepage/defrag 2>/dev/null || true
  fi
}

configure_nic_irqs_and_coalescing() {
  if systemctl list-unit-files irqbalance.service >/dev/null 2>&1; then
    log "Disabling irqbalance so OS never migrates NIC IRQs onto isolated trading cores"
    systemctl disable --now irqbalance.service || true
  fi

  local nic
  nic="$(detect_primary_nic)"
  if [[ -z "$nic" ]]; then
    warn "Could not detect primary default-route NIC; skipping IRQ pinning and ethtool tuning"
    return 0
  fi

  if command -v ethtool >/dev/null 2>&1; then
    # IMPORTANT: Apply ring resize (-G) FIRST, then coalescing (-C), then IRQ affinity!
    # On AWS ENA, `ethtool -G` resets the interface queues, which re-enables adaptive-rx
    # and can re-allocate queue IRQs if run after `-C` or `smp_affinity`.
    local ethtool_err=""
    if ethtool_err="$(ethtool -G "$nic" rx 4096 tx 1024 2>&1)"; then
      log "Applied ethtool -G ${nic} rx 4096 tx 1024"
    else
      warn "ethtool -G ring resize skipped on '${nic}' (${ethtool_err})"
    fi

    log "Disabling adaptive RX/TX interrupt coalescing on '${nic}' (best-effort)"
    if ethtool_err="$(ethtool -C "$nic" adaptive-rx off rx-usecs 0 tx-usecs 0 2>&1)"; then
      log "Applied ethtool -C ${nic} adaptive-rx off rx-usecs 0 tx-usecs 0"
    else
      warn "ethtool -C full disable unsupported on '${nic}' (${ethtool_err}); trying rx-usecs/tx-usecs only"
      if ethtool_err="$(ethtool -C "$nic" rx-usecs 0 tx-usecs 0 2>&1)"; then
        log "Applied ethtool -C ${nic} rx-usecs 0 tx-usecs 0"
      else
        warn "ethtool -C coalescing override unsupported by current ENA driver/instance (${ethtool_err})"
      fi
    fi
  else
    warn "ethtool not installed; skipping NIC coalescing and ring tuning"
  fi

  local mask
  mask="$(cpu_range_to_hex_mask "$HOUSEKEEPING_CORES")"
  log "Pinning NIC '${nic}' IRQs to housekeeping cores '${HOUSEKEEPING_CORES}' (smp_affinity mask=0x${mask})"

  local pinned=0
  local skipped=0
  local irq
  while IFS= read -r irq; do
    [[ -z "$irq" ]] && continue
    local aff_path="/proc/irq/${irq}/smp_affinity"
    if [[ -w "$aff_path" ]]; then
      if printf '%s\n' "$mask" > "$aff_path" 2>/dev/null; then
        pinned=$((pinned + 1))
      else
        # Managed IRQs on some kernels reject manual writes; report explicitly rather than aborting.
        skipped=$((skipped + 1))
        warn "IRQ ${irq} (${nic}) rejected smp_affinity write (likely kernel-managed IRQ)"
      fi
    fi
  done < <(awk -v nic="$nic" '$0 ~ nic || $0 ~ /ena-mgmnt/ { gsub(":", "", $1); if ($1 ~ /^[0-9]+$/) print $1 }' /proc/interrupts)

  log "NIC '${nic}' IRQ pinning complete: pinned=${pinned}, skipped=${skipped}"
}

main() {
  if [[ "$NIC_ONLY" == "true" ]]; then
    configure_nic_irqs_and_coalescing
    log "NIC-only tuning complete"
    exit 0
  fi

  configure_chrony
  configure_sysctl
  configure_grub_cpu_isolation
  configure_systemd_and_ulimits
  disable_background_jitter_services
  configure_nic_irqs_and_coalescing

  if [[ "$GRUB_CHANGED" == "true" ]]; then
    log "Tuning complete — GRUB updated; reboot required to activate CPU isolation"
    touch /var/run/mm-reboot-required
  else
    log "Tuning complete — no reboot required"
  fi
}

main
