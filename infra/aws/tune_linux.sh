#!/usr/bin/env bash
# Idempotent low-latency Linux host tuner for AWS Nitro EC2 (Ubuntu 24.04 LTS, x86_64 & arm64).
# Safe to re-run at any time; use `--nic-only` from mm-nic-tune.service on boot.
#
# Every hardening setting here costs the hot path nothing: sysctls and unit masking are read only
# when their event happens (a ptrace, a core dump, an ICMP redirect), and the IMDS fence is a
# policy-routing rule that established TCP sockets never consult (see configure_imds_isolation).

set -euo pipefail

MODE="full"   # full | nic-only | imds-only
HOUSEKEEPING_CORES="${MM_HOUSEKEEPING_CORES:-${MM_HOUSEKEEPING_CPUS:-0}}"
TARGET_NIC="${MM_NIC:-}"
GRUB_CHANGED=false

usage() {
  cat <<'EOF'
Usage: tune_linux.sh [--nic-only | --imds-only] [--housekeeping-cores <0|0-1>] [--nic <iface>]

Options:
  --nic-only                     Only apply runtime NIC IRQ pinning & ethtool tuning and the IMDS
                                 fence (used at boot by mm-nic-tune.service).
  --imds-only                    Only (re)apply the IMDS fence for mm/mm-* accounts. Never touches
                                 the NIC, so it is safe while trading (used by deploys and --patch).
  --housekeeping-cores <range>   Cores reserved for OS/IRQs/R2 shipper (default: 0).
  --nic <iface>                  Override primary ENA interface name (auto-detected from default route).
EOF
}

set_mode() {
  if [[ "$MODE" != "full" && "$MODE" != "$1" ]]; then
    echo "[tune_linux] ERROR: --${MODE} and --$1 are mutually exclusive" >&2
    exit 2
  fi
  MODE="$1"
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --nic-only)
      set_mode nic-only
      shift
      ;;
    --imds-only)
      set_mode imds-only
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

  local changed=false
  if ! cmp -s "${conf}.tmp" "$conf" 2>/dev/null; then
    mv "${conf}.tmp" "$conf"
    chmod 0644 "$conf"
    changed=true
  else
    rm -f "${conf}.tmp"
  fi

  # Sync strictly from the PHC and the link-local AWS Time Sync Service (which security groups never
  # filter). Ubuntu's stock sources poll public ntp.ubuntu.com pools over the internet; comment them
  # out in place, so a chrony upgrade keeps the edited conffiles (dpkg --force-confold) instead of
  # restoring a deleted one.
  local src
  for src in /etc/chrony/chrony.conf /etc/chrony/sources.d/*.sources; do
    [[ -f "$src" ]] || continue
    if grep -qE '^[[:space:]]*(pool|server|peer)[[:space:]]' "$src"; then
      sed -i -E 's/^([[:space:]]*(pool|server|peer)[[:space:]])/# disabled by tune_linux.sh (AWS Time Sync only): \1/' "$src"
      log "Disabled public NTP sources in ${src}"
      changed=true
    fi
  done

  if [[ "$changed" != "true" ]]; then
    log "chrony config unchanged"
    return 0
  fi
  if systemctl list-unit-files chrony.service >/dev/null 2>&1; then
    systemctl enable --now chrony.service
    systemctl restart chrony.service
  elif systemctl list-unit-files chronyd.service >/dev/null 2>&1; then
    systemctl enable --now chronyd.service
    systemctl restart chronyd.service
  else
    warn "chrony/chronyd systemd unit not found; install chrony package"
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

# Scheduler and VM hygiene (reduce background jitter)
vm.swappiness = 1
vm.dirty_background_ratio = 3
vm.dirty_ratio = 10
vm.stat_interval = 10
-kernel.numa_balancing = 0
-kernel.sched_autogroup_enabled = 0

# Security hardening. None of these is on a packet or scheduler path: each is read only when its
# event happens (perf_event_open, a ptrace attach, a core dump, an ICMP redirect, a SYN flood).
# Root keeps `perf`, `bpftrace` and kernel symbols (CAP_PERFMON / CAP_SYSLOG / CAP_SYS_PTRACE).
kernel.perf_event_paranoid = 2
kernel.kptr_restrict = 1
kernel.dmesg_restrict = 1
kernel.yama.ptrace_scope = 2
-kernel.unprivileged_bpf_disabled = 2
# One-way switch until reboot: no kexec into another kernel (and so no kdump).
-kernel.kexec_load_disabled = 1
fs.protected_symlinks = 1
fs.protected_hardlinks = 1
fs.protected_fifos = 2
fs.protected_regular = 2
fs.suid_dumpable = 0
kernel.core_pattern = |/bin/false
net.ipv4.tcp_syncookies = 1

# Not a router: ignore ICMP redirects and source routes, never send redirects. `all`/`default`
# cover interfaces created after boot-time sysctl; the globs also reach interfaces that already
# existed then (the ENA NIC), which `all` does not override for these keys.
net.ipv4.conf.all.accept_redirects = 0
net.ipv4.conf.default.accept_redirects = 0
net.ipv4.conf.*.accept_redirects = 0
net.ipv4.conf.all.send_redirects = 0
net.ipv4.conf.default.send_redirects = 0
net.ipv4.conf.*.send_redirects = 0
net.ipv4.conf.all.accept_source_route = 0
net.ipv4.conf.default.accept_source_route = 0
net.ipv4.conf.*.accept_source_route = 0
net.ipv6.conf.all.accept_redirects = 0
net.ipv6.conf.default.accept_redirects = 0
net.ipv6.conf.*.accept_redirects = 0
EOF

  if ! cmp -s "${conf}.tmp" "$conf" 2>/dev/null; then
    mv "${conf}.tmp" "$conf"
    chmod 0644 "$conf"
  else
    rm -f "${conf}.tmp"
  fi

  # Ensure BBR kernel module is loaded before sysctl applies tcp_congestion_control=bbr
  modprobe tcp_bbr 2>/dev/null || true

  # Apply with systemd-sysctl, the same parser that applies this file at every boot: it expands the
  # per-interface globs (procps `sysctl -p` does not) and skips `-` keys the kernel lacks (like
  # tcp_low_latency on Linux 6.8).
  /usr/lib/systemd/systemd-sysctl "$conf"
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

  # /etc/mm and its *.env files are root-only (host_accounts.sh); keep this one consistent.
  install -d -m 0700 -o root -g root /etc/mm
  cat > /etc/mm/cpu-layout.env <<EOF
# Auto-generated by tune_linux.sh
MM_ARCH=${arch}
MM_NPROC=${nproc_count}
MM_HOUSEKEEPING_CORES=${HOUSEKEEPING_CORES}
MM_ISOLATED_CPUS=${iso_range}
EOF
  chown root:root /etc/mm/cpu-layout.env
  chmod 0600 /etc/mm/cpu-layout.env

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
  log "Configuring LimitNOFILE=1048576 and LimitMEMLOCK=infinity for systemd and the mm-probe user"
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

  # The services take their limits from their units; this covers PAM sessions, i.e. the
  # `runuser -u mm-probe` that scripts/run_tokyo_probe.sh uses for wide ws-race fan-outs.
  mkdir -p /etc/security/limits.d
  cat > /etc/security/limits.d/99-mm.conf <<'EOF'
# Managed by tune_linux.sh
mm-probe soft nofile 1048576
mm-probe hard nofile 1048576
mm-probe soft memlock unlimited
mm-probe hard memlock unlimited
EOF
  chmod 0644 /etc/security/limits.d/99-mm.conf
}

disable_unused_remote_access_services() {
  # The security group has no ingress and operators use SSM Session Manager, so sshd is only attack
  # surface; apport writes crash reports (core contents) to /var/crash. Masking also stops a package
  # upgrade from starting them again. ModemManager has no modem to manage on EC2.
  log "Disabling and masking ssh and apport; disabling ModemManager"
  local unit
  for unit in ssh.socket ssh.service apport.socket apport.service; do
    systemctl list-unit-files "$unit" >/dev/null 2>&1 || continue
    systemctl disable --now "$unit" 2>/dev/null || warn "could not disable/stop ${unit}; masking it anyway"
    systemctl mask "$unit" >/dev/null
  done
  if systemctl list-unit-files ModemManager.service >/dev/null 2>&1; then
    systemctl disable --now ModemManager.service 2>/dev/null || warn "could not disable/stop ModemManager.service"
  fi
}

# Fences every service account (mm and mm-*) off the instance metadata service, so a compromised
# mm process cannot fetch the instance role's credentials. Root, and with it the SSM agent and
# deploys, keeps access. One `prohibit` rule per account at preference IMDS_RULE_PREF; preferences
# IMDS_RULE_RANGE belong to this function, and anything else found there is removed.
#
# Latency: the kernel consults policy rules only on a route lookup (connect(), unconnected sends).
# An established TCP socket transmits on its cached route and receives through early demux, so
# market-data and order sockets never evaluate them. Rules do not survive a reboot:
# mm-nic-tune.service re-applies them at boot, before the mm services start.
IMDS_ADDR="169.254.169.254"
IMDS_RULE_PREF=1000
IMDS_RULE_RANGE="1000-1099"

configure_imds_isolation() {
  local user uid line pref rest want have found spec added=0 removed=0
  local desired=() current=()

  while IFS=: read -r user _ uid _; do
    [[ "$user" == "mm" || "$user" == mm-* ]] || continue
    if [[ "$uid" == "0" ]]; then
      # Fencing uid 0 would cut root and the SSM agent off IMDS (no instance-role credentials).
      warn "account '${user}' has uid 0; NOT fencing it off IMDS. Fix the account."
      continue
    fi
    desired+=("${IMDS_RULE_PREF}: from all to ${IMDS_ADDR} uidrange ${uid}-${uid} prohibit")
  done < <(getent passwd)

  while IFS= read -r line; do
    pref="${line%%:*}"
    [[ "$pref" =~ ^[0-9]+$ ]] || continue
    (( pref >= ${IMDS_RULE_RANGE%-*} && pref <= ${IMDS_RULE_RANGE#*-} )) || continue
    rest="${line#*:}"
    rest="$(printf '%s' "$rest" | tr -s '[:space:]' ' ' | sed 's/^ //; s/ $//')"
    current+=("${pref}: ${rest}")
  done < <(ip -4 rule show)

  # Add before removing, so an account never goes unfenced while its rule is replaced.
  for want in ${desired[@]+"${desired[@]}"}; do
    found=false
    for have in ${current[@]+"${current[@]}"}; do
      [[ "$have" == "$want" ]] && { found=true; break; }
    done
    [[ "$found" == "true" ]] && continue
    uid="${want##*uidrange }"; uid="${uid%%-*}"
    ip rule add pref "$IMDS_RULE_PREF" to "${IMDS_ADDR}/32" uidrange "${uid}-${uid}" prohibit
    added=$((added + 1))
  done
  for have in ${current[@]+"${current[@]}"}; do
    found=false
    for want in ${desired[@]+"${desired[@]}"}; do
      [[ "$have" == "$want" ]] && { found=true; break; }
    done
    [[ "$found" == "true" ]] && continue
    pref="${have%%:*}"
    read -r -a spec <<<"${have#*: }"
    ip rule del pref "$pref" "${spec[@]}"
    warn "removed stale policy rule '${have}' from the IMDS fence range ${IMDS_RULE_RANGE}"
    removed=$((removed + 1))
  done

  # systemd-networkd deletes routing policy rules it did not create whenever it (re)starts, e.g.
  # when a security update restarts it. Keep ours.
  local networkd_conf=/etc/systemd/networkd.conf.d/99-mm-keep-imds-rules.conf
  mkdir -p "$(dirname "$networkd_conf")"
  printf '%s\n' "# Managed by tune_linux.sh: keep the IMDS fence rules (ip rule pref ${IMDS_RULE_RANGE})" \
    "[Network]" "ManageForeignRoutingPolicyRules=no" > "${networkd_conf}.tmp"
  if cmp -s "${networkd_conf}.tmp" "$networkd_conf" 2>/dev/null; then
    rm -f "${networkd_conf}.tmp"
  else
    mv "${networkd_conf}.tmp" "$networkd_conf"
    chmod 0644 "$networkd_conf"
    log "Wrote ${networkd_conf} (systemd-networkd keeps foreign policy rules from its next start)"
  fi

  log "IMDS fence: ${#desired[@]} account(s) blocked from ${IMDS_ADDR} (added=${added}, removed=${removed})"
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
  case "$MODE" in
    nic-only)
      # NIC first: a failure in the IMDS fence then fails this unit loudly without leaving the NIC
      # untuned. Both finish before the mm services start (they are ordered After= this unit).
      configure_nic_irqs_and_coalescing
      configure_imds_isolation
      log "NIC-only tuning complete"
      exit 0
      ;;
    imds-only)
      configure_imds_isolation
      exit 0
      ;;
  esac

  configure_chrony
  # Disable/mask apport BEFORE applying sysctls: stopping apport.service resets kernel.core_pattern
  # back to "core", which would clobber our `kernel.core_pattern = |/bin/false`.
  disable_unused_remote_access_services
  configure_sysctl
  configure_grub_cpu_isolation
  configure_systemd_and_ulimits
  disable_background_jitter_services
  configure_imds_isolation
  configure_nic_irqs_and_coalescing

  if [[ "$GRUB_CHANGED" == "true" ]]; then
    log "Tuning complete — GRUB updated; reboot required to activate CPU isolation"
    touch /var/run/mm-reboot-required
  else
    log "Tuning complete — no reboot required"
  fi
}

main
