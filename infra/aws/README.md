# AWS EC2 Low-Latency Trading & Recording Infrastructure (`infra/aws/`)

Repeatable Terraform IaC, kernel/NIC/clock low-latency tuning, systemd services, and zero-SSH SSM deployment for running `rust_crypto_mm` next to the venues it trades, in any AZ or region.

Architecture and pricing tradeoffs are documented in [`docs/aws_linux_topology.md`](../../docs/aws_linux_topology.md); measured Tokyo results are `M-010` in [`knowledge/measured.md`](../../knowledge/measured.md).

## Key Design Decisions

- **Colocate by AZ ID, not AZ name.** AWS shuffles AZ names per account (`ap-northeast-1a` in one account can be a different building in another); AZ IDs (`apne1-az4`) name the physical data center. Every host profile pins `availability_zone_id`, Terraform resolves it to this account's AZ name, and plan fails loudly if the ID does not exist in the region, disagrees with an explicit `availability_zone`, or the AZ does not sell the instance type.
- **One host = one profile = one Terraform workspace.** `profiles/<name>.tfvars` is the whole definition of a host; `provision_host.sh` runs it in a workspace of the same name, so every host has isolated state. A `host_profile` precondition refuses to apply a profile in any other workspace (that would move or replace another host).
- **Instance sizing:** `c7a.xlarge` (4 physical 3.7 GHz AMD Genoa cores, no SMT) is the default. Graviton (`c7g`/`c8g`, no SMT) where scale or region availability calls for it. Burstable (`t*`) and flex (`*-flex`) types are rejected by variable validation.
- **Automatic architecture AMI lookup:** Canonical Ubuntu 24.04 LTS `gp3` AMI for `x86_64` or `arm64`, picked from the instance family.
- **Zero-SSH:** the security group has no inbound rules and no key pair, and `tune_linux.sh` disables and masks `ssh.socket`/`ssh.service`. Shells and deploys go through **AWS Systems Manager** with IMDSv2 enforced (hop limit 1, instance tags not exposed in IMDS).
- **Narrow egress:** HTTPS/WSS (443) and any `extra_egress_tcp_ports` to anywhere, HTTP (80) for Ubuntu apt mirrors, ICMP for diagnostics, and DNS (53) only to the VPC resolver (`<VPC CIDR base>+2`). There is no NTP rule: chrony syncs only from `/dev/ptp0` and the link-local AWS Time Sync Service `169.254.169.123`, and its stock internet pools are commented out. (Security groups never filter the VPC resolver, Time Sync or IMDS; the DNS rules exist to close every other port-53 destination.)
- **One account per service, zero hot-path cost:** see [Host accounts & sandboxing](#host-accounts--sandboxing). Every setting is applied once when a service starts or is read only when its event happens; the engine and recorder carry no seccomp or per-packet BPF filters.
- **Dedicated encrypted tick volume, no TTL:** separate `gp3` volume at `/var/lib/mm` for `.mmtick.zst` segments before R2 shipping. Nothing is deleted on a timer, and `provision_host.sh --action destroy` refuses while unshipped segments remain.
- **Core isolation & NIC tuning (`tune_linux.sh`):** chrony on AWS Time Sync + `/dev/ptp0`, persistent low-latency sysctls, `isolcpus`/`nohz_full`/`rcu_nocbs` computed from `nproc`, `irqbalance` off, ENA IRQs pinned to housekeeping core 0, ring resize then coalescing off on every boot (`mm-nic-tune.service`).
- **Kernel hardening that never touches a packet or the scheduler:** `perf_event_paranoid=2`, `kptr_restrict=1`, `dmesg_restrict=1`, `yama.ptrace_scope=2`, `unprivileged_bpf_disabled=2`, `kexec_load_disabled=1` (no kdump), protected symlinks/hardlinks/FIFOs/regular files, no core dumps (`suid_dumpable=0`, `core_pattern=|/bin/false`, apport masked), no ICMP redirects or source routes, SYN cookies. Root keeps `perf`, `bpftrace`, `strace -p` and kernel symbols.
- **Linux settings are code, applied the same way everywhere.** New hosts get `host_accounts.sh`, `tune_linux.sh` and the systemd units through `user_data` at first boot (embedded as plain text so the gzipped `user_data` fits EC2's 16 KB cap; `terraform plan` fails loudly if it ever does not). Running hosts get the same files through `deploy_binary.sh --sync-scripts --retune`. Terraform ignores later `user_data` changes on purpose: changing it would make the AWS provider stop/start a live host, and cloud-init would not re-run it anyway.

## Host Profiles (`profiles/`)

| Profile | Region | AZ ID (name in the M-010 account) | Instance | Purpose | On-Demand |
|---|---|---|---|---|---:|
| `tokyo-1a-c7a` | `ap-northeast-1` | `apne1-az4` (`1a`) | `c7a.xlarge` | Same AZ as Binance Spot/Futures (0.20–0.36 ms TCP, M-010) | $188.6/mo |
| `tokyo-1c-c7a` | `ap-northeast-1` | `apne1-az1` (`1c`) | `c7a.xlarge` | AZ sweep for Gate.io / Backpack / Bybit | $188.6/mo |
| `tokyo-1d-c7a` | `ap-northeast-1` | `apne1-az2` (`1d`) | `c7a.xlarge` | AZ sweep for Gate.io / Backpack / Bybit | $188.6/mo |
| `tokyo-1a-c7g-scale` | `ap-northeast-1` | `apne1-az4` (`1a`) | `c7g.2xlarge` (arm64) | Scale phase: 8 physical cores next to Binance | $265.6/mo |
| `singapore-c7a` | `ap-southeast-1` | `apse1-az1` (placeholder) | `c7a.xlarge` | Singapore-hosted venues (BingX origin) | $172.8/mo |
| `seoul-c8g` | `ap-northeast-2` | `apne2-az1` (placeholder) | `c8g.xlarge` (arm64) | KRW venues. Seoul sells no `c7a`; `c8g` keeps 4 physical cores, no SMT | $131.0/mo |
| `dublin-c7a` | `eu-west-1` | `euw1-az1` (placeholder) | `c7a.xlarge` | Dublin-hosted EU venues | $160.8/mo |
| `london-c7a` | `eu-west-2` | `euw2-az1` (placeholder) | `c7a.xlarge` | London-hosted venues (Deribit LD4, Kraken Futures per M-010) | $178.1/mo |

"Placeholder" AZs are not venue-measured. Before trading from one, measure venue RTT from each AZ in that region and pin the AZ ID that sits with the venue's matching engine. To add a host, copy a profile, rename it, and set `host_profile` to the new file name.

Prices are AWS On-Demand Linux list prices (December 2026) × 730 h, excluding EBS and data transfer.

## Provision, Move and Tear Down Hosts (`provision_host.sh`)

```bash
cd infra/aws
env -u BROWSER aws login --profile <aws-profile>        # or: aws sso login --profile <aws-profile>

./provision_host.sh --list                                         # profiles, regions, AZ IDs, workspaces
./provision_host.sh --host tokyo-1c-c7a --profile <aws-profile>     # plan (default, read-only)
./provision_host.sh --host tokyo-1c-c7a --profile <aws-profile> --action apply
./provision_host.sh --host tokyo-1c-c7a --profile <aws-profile> --action output
./provision_host.sh --host tokyo-1c-c7a --profile <aws-profile> --action destroy
```

Safety rails:
- `apply` saves the plan, asks you to type the host name, and applies exactly that plan. Plans that delete or replace the instance or its data volume are refused without `--allow-replace`.
- `destroy` first counts `/var/lib/mm/recordings/finalized` over SSM (printing the first 50 names) and refuses while unshipped segments remain (or if the host cannot be checked); `--allow-data-loss` overrides.
- `plan`, `apply` and `destroy` refuse to run while `terraform.tfvars`, `terraform.tfvars.json` or any `*.auto.tfvars[.json]` sits in `infra/aws/`: Terraform would auto-load it into every host profile.
- Each workspace records its AWS account; using a profile for a different account is refused instead of planning a duplicate host.
- `--yes` skips the typed confirmation for automation.
- The workspace is passed through `TF_WORKSPACE` for that run only, so your own selected workspace (for example `default`) never changes.

First boot runs cloud-init (packages, tuning, one automatic reboot for `isolcpus`/`nohz_full`), about 2–3 minutes.

**Moving a host to another AZ or region** is a new host, never an in-place edit: apply the target profile, deploy to it, verify it, then destroy the old one. The default R2 transport downloads the bundle with the new host's own `/etc/mm/r2-shipper.env`, so fill that in over SSM first ([R2 Credentials & Services on a New Host](#r2-credentials--services-on-a-new-host), step 1), or deploy with `--transport s3`.

```bash
./provision_host.sh --host tokyo-1c-c7a --profile <aws-profile> --action apply
# over SSM on the new host: fill in /etc/mm/r2-shipper.env (0600 root:root; see "Entering secrets")
./deploy_binary.sh --host-profile tokyo-1c-c7a --profile <aws-profile> --sync-scripts
./provision_host.sh --host tokyo-1a-c7a --profile <aws-profile> --action destroy
```

### Migrating the pre-profile Tokyo host

The original Tokyo host lives in the `default` workspace with a hand-written `terraform.tfvars`. `tokyo-1a-c7a` uses the same `name_prefix` (`mm-tokyo`) and tags, so moving its state only adds the `HostProfile` tag. Do not apply `tokyo-1a-c7a` before migrating, or you get a second host in `apne1-az4`.

Terraform auto-loads `terraform.tfvars` into every workspace, so once the state is copied, move it out of `infra/aws/` (`provision_host.sh` refuses to plan while it is there). Keep the copy: if the plan below shows more than tag changes, the profile is missing a value that `terraform.tfvars` set, and that value belongs in `profiles/tokyo-1a-c7a.tfvars`.

```bash
cd infra/aws
terraform workspace select default
terraform state pull > ~/Documents/mm-tokyo-default-$(date +%Y%m%d).tfstate          # backup
terraform workspace new -state="$HOME/Documents/mm-tokyo-default-$(date +%Y%m%d).tfstate" tokyo-1a-c7a
terraform workspace select default
mv terraform.tfvars ~/Documents/mm-tokyo-default-$(date +%Y%m%d).tfvars              # no longer auto-loaded
./provision_host.sh --host tokyo-1a-c7a --profile <aws-profile>   # expect only tag updates (+ HostProfile)
```

Once that plan shows only tag changes, apply it, then make `default` forget the host (forget, not destroy) so two workspaces never own it:

```bash
terraform workspace select default
terraform state list | while IFS= read -r addr; do terraform state rm "$addr"; done
```

### Limits to know

- **VPC quota:** each profile creates its own VPC, and AWS allows 5 VPCs per region by default, including the default VPC. Running all four Tokyo profiles at once needs a quota increase or `create_vpc = false`.
- **State is local** (`terraform.tfstate.d/<workspace>/`, gitignored) on the machine that ran `provision_host.sh`. To run it from more than one machine, add an S3 backend with locking; workspaces map onto it unchanged.
- **Elastic IPs belong to their host's workspace.** Set `associate_eip = true` in a profile when a venue API key needs an IP allowlist; destroying that host releases the address.

## Fleet Deploy (`deploy_binary.sh`)

Builds `mm` for Linux, packs it (plus the Lighter signer and optionally the host scripts and units) into a SHA-256 verified bundle, uploads it to Cloudflare R2, and installs it over SSM. Hosts update one at a time; the rollout stops at the first failure and lists the hosts it did not reach.

```bash
export R2_ENDPOINT_URL="https://<cf-account-id>.r2.cloudflarestorage.com"
export R2_ACCESS_KEY_ID="<r2-access-key>"
export R2_SECRET_ACCESS_KEY="<r2-secret-key>"

# One host by profile (region comes from the profile)
./infra/aws/deploy_binary.sh --host-profile tokyo-1a-c7a --profile <aws-profile>

# Every Project=rust_crypto_mm host in every profile region; x86_64 and arm64 are built as needed
./infra/aws/deploy_binary.sh --all-tagged --profile <aws-profile> --dry-run    # show targets only
./infra/aws/deploy_binary.sh --all-tagged --profile <aws-profile> --sync-scripts

# Push a Linux tuning change (edit tune_linux.sh / systemd/*.service first) to the whole fleet
./infra/aws/deploy_binary.sh --all-tagged --profile <aws-profile> --scripts-only --retune

# Install Ubuntu security updates (quiet window; see "Security Patching")
./infra/aws/deploy_binary.sh --all-tagged --profile <aws-profile> --patch

# Explicit instances, other tags, other services
./infra/aws/deploy_binary.sh --instance-ids i-aaa,i-bbb --profile <aws-profile> --restart mm-recorder,mm-engine
./infra/aws/deploy_binary.sh --tag-filter Environment=prod --profile <aws-profile>
```

On each host the installer:
- refuses, before changing anything, a bundle whose units move a **running** service to another account unless `--restart` names that service (its old process would lose access to its directories the moment they are re-owned);
- runs the new `mm --version` **before** touching `/opt/mm/bin/mm` (wrong architecture or missing libraries leave the live binary in place);
- swaps every file in with an atomic rename (`root:root`) and keeps the previous binary at `/opt/mm/bin/mm.prev`;
- for bundles carrying host scripts, runs `host_accounts.sh` and `tune_linux.sh --imds-only` before installing units that name those accounts;
- runs `systemctl daemon-reload` only when a unit changed;
- with `--retune`, re-runs `tune_linux.sh` with the host's own `/etc/mm/cpu-layout.env` and reports hosts that need a reboot for new kernel boot arguments. Re-running it resizes ENA rings, which briefly resets NIC queues, so retune trading hosts in a quiet window;
- restarts the `--restart` services and fails if one is not still running with the same PID 4 seconds later (the error prints the rollback command).

Before building, the script checks that every target exists, is running, has the expected architecture and is Online in SSM. Stopped hosts are never skipped silently.

**Build tools** (`--build-tool`, default `auto`): `cargo` on a same-architecture Linux host, else `cargo-zigbuild`, `cross`, then `docker`. Every path builds with `--locked`.

The Docker path needs only Docker. It builds on the Docker daemon's own architecture and cross-compiles to the target, so an Apple Silicon Mac builds `x86_64` and `arm64` at native speed with no emulation. It derives a small `mm-linux-builder:<arch>` image from the official `rust:1-bookworm` (`--docker-image` to change it) that adds the gcc cross toolchain and both rustup targets; Docker caches it after the first run. The repository is mounted read-only, and named volumes (`mm-cargo-registry`, `mm-cargo-git`, `mm-cargo-target`) keep the cargo registry and build output between runs. bookworm's glibc (2.36) is older than Ubuntu 24.04's (2.39), so the binaries run on the hosts. An emulated `--platform linux/amd64` build was tried and rejected: under QEMU, gcc segfaulted compiling `ring`.

**Transport:** R2 is the default. The laptop uploads with the `R2_*` variables above; hosts download with the credentials already in their `/etc/mm/r2-shipper.env`, so no secret travels in SSM parameters or CloudTrail. `--transport s3 --s3-bucket <bucket>` uses an S3 bucket instead; hosts read it with their instance role, so add the bucket ARN to `allowed_s3_bucket_arns` in the profile.

## Host Accounts & Sandboxing

`host_accounts.sh` creates one nologin system account per service and sets who may touch what. It is idempotent and only changes entries that differ. It runs at first boot and on every deploy that carries host scripts.

| Account | Writes | Reads | Runs |
|---|---|---|---|
| `mm-recorder` (+ group `mm-rec`) | `/var/lib/mm/recordings/**`, `/var/lib/mm/logs/recorder` (`0700`) | — | `mm-recorder.service` (`UMask=0007`) |
| `mm-shipper` (+ group `mm-rec`) | moves segments `finalized/` → `shipped/` | segments | `mm-r2-shipper.service` (`UMask=0007`) |
| `mm-engine` | `/var/lib/mm/state`, `/var/lib/mm/logs/engine` (`0700`) | — | `mm-engine.service` (`UMask=0077`) |
| `mm-probe` | `/var/lib/mm/probes` (`0750`) | — | `scripts/run_tokyo_probe.sh` (`runuser -u mm-probe`) |
| `mm` (pre-split hosts only) | nothing | nothing | nothing; left in place, still fenced off IMDS |

- **Secrets are root-only:** `/etc/mm` is `0700 root:root` and every `/etc/mm/*.env` (including `trading.env`) is `0600 root:root`. systemd reads `EnvironmentFile=` as root before dropping to the service account, so no account can read another service's secrets, or its own from disk.
- **Recordings** are `2770 root:mm-rec` (setgid): new segments stay in group `mm-rec`, and the units' `UMask=0007` keeps them group-readable so the shipper can read and move them. Nothing under `/var/lib/mm` is world-readable.
- **Binaries and scripts** under `/opt/mm` are `root:root`, writable only by root.
- **IMDS fence:** `tune_linux.sh` adds one `ip rule … to 169.254.169.254 uidrange <uid> prohibit` (pref 1000; prefs 1000–1099 are reserved for it) for every `mm`/`mm-*` account, so a compromised service cannot fetch the instance role's credentials; root (the SSM agent, deploys, `render_trading_env.sh`) keeps access. The kernel consults policy rules only on a route lookup. Established TCP sockets transmit on their cached route and receive through early demux, so market-data and order sockets never evaluate them. Rules are re-applied at every boot by `mm-nic-tune.service`, after each deploy that carries scripts, and after `--patch`; a networkd drop-in (`ManageForeignRoutingPolicyRules=no`) stops `systemd-networkd` from deleting them when it restarts.
- **Unit sandboxing:** `mm-engine` and `mm-recorder` add only settings systemd applies once at start: `ProtectSystem=strict`, `ReadWritePaths=` limited to their own directories, `InaccessiblePaths=` for everyone else's, `ProtectProc=invisible`, `ProcSubset=pid`, `ProtectControlGroups`, empty `CapabilityBoundingSet=`/`AmbientCapabilities=`, `RemoveIPC`, `LimitCORE=0`. They deliberately carry **no** `SystemCallFilter=`/`RestrictAddressFamilies=`/`ProtectKernelTunables=` (all attach a seccomp program evaluated on every syscall — non-root + empty `CapabilityBoundingSet=` already denies `/proc/sys` writes), `IPAddressDeny=` (a BPF program on every packet) or `MemoryDenyWriteExecute=` (the Go runtime in the Lighter signer needs W+X mappings). `mm-r2-shipper` (core 0, polls every 15 s) also takes the seccomp-backed `RestrictAddressFamilies=AF_INET AF_INET6 AF_UNIX`, `RestrictNamespaces`, `RestrictRealtime`, `RestrictSUIDSGID`, `LockPersonality`, `ProtectClock`, `ProtectKernelTunables`, `ProtectKernelModules`, `ProtectKernelLogs` and `PrivateDevices`. `tests/test_systemd_units.sh` fails if a per-syscall or per-packet filter appears in the engine or recorder unit.

### Migrating a running pre-split host

Hosts bootstrapped before the per-service accounts run every service as `mm`. The first `--sync-scripts` deploy migrates them: it creates the accounts, re-owns `/etc/mm`, `/opt/mm` and `/var/lib/mm`, installs the IMDS fence and the new units. Because re-owning cuts the old `mm` processes off their directories, the installer refuses unless every **active** service whose account changes is in `--restart`. Do it in a quiet window:

```bash
./infra/aws/deploy_binary.sh --instance-id <id> --profile <aws-profile> --sync-scripts --retune \
  --restart mm-recorder,mm-r2-shipper,mm-engine      # list exactly the services active on that host
```

`--retune` applies the new sysctls, chrony sources and ssh/apport masking. It also re-runs the ENA ring resize, which briefly resets the NIC queues. No reboot is needed (GRUB arguments are unchanged).

## Security Patching (`deploy_binary.sh --patch`)

Background apt timers stay disabled on trading hosts (`tune_linux.sh`), so security updates are installed on demand, in a quiet window you pick:

```bash
./infra/aws/deploy_binary.sh --host-profile tokyo-1a-c7a --profile <aws-profile> --patch
./infra/aws/deploy_binary.sh --all-tagged --profile <aws-profile> --patch           # one host at a time
```

It uses the same targeting, SSM checks and one-host-at-a-time rollout as a deploy, and builds and uploads nothing. On each host, `remote/patch_host.sh`:
- runs `apt-get update` and `unattended-upgrade` (Ubuntu's stock origins: the security pockets only; local conffiles kept; never reboots) pinned to housekeeping core 0 at `nice 19` and the idle I/O class, so the isolated trading cores are never used;
- sets `NEEDRESTART_MODE=l`, so needrestart only **lists** services that use upgraded libraries (`MM_NEEDRESTART` lines) and nothing is restarted;
- re-applies the IMDS fence, re-disables any apt timer an upgrade re-enabled, and removes stale `/var/crash` reports (each named first);
- keeps the full apt output in `/var/log/mm-patch/<timestamp>.log` (SSM returns only the first 24,000 characters of stdout) and prints `MM_REBOOT_REQUIRED=1` when `/var/run/reboot-required` exists. `deploy_binary.sh` lists those hosts. A host that does not print `MM_PATCH_DONE` stops the rollout.

Restart the listed services (or reboot) yourself, in the same window.

## Post-Boot Verification (over SSM)

```bash
TMPDIR=/tmp aws ssm start-session --profile <aws-profile> --region ap-northeast-1 \
  --target "$(TF_WORKSPACE=tokyo-1a-c7a terraform -chdir=infra/aws output -raw instance_id)"
```

```bash
chronyc tracking                                   # sub-microsecond PHC lock
chronyc sources                                    # only PHC0 and 169.254.169.123, no ntp.ubuntu.com
cat /sys/devices/system/cpu/isolated /sys/devices/system/cpu/nohz_full /etc/mm/cpu-layout.env
NIC=$(ip -o -4 route show to default | awk '{print $5; exit}')
grep "$NIC" /proc/interrupts; ethtool -c "$NIC"; ethtool -g "$NIC"
sysctl net.core.busy_poll net.core.busy_read net.ipv4.tcp_slow_start_after_idle
sysctl kernel.perf_event_paranoid kernel.yama.ptrace_scope "net.ipv4.conf.${NIC}.accept_redirects"
ip rule show | grep 169.254.169.254                # one prohibit rule per mm/mm-* account
runuser -u mm-engine -- timeout 3 bash -c 'exec 3<>/dev/tcp/169.254.169.254/80'   # Permission denied
systemctl is-enabled ssh.socket ssh.service apport.service   # masked
stat -c '%U:%G %a %n' /etc/mm /etc/mm/*.env /var/lib/mm/*    # root-only secrets, per-service dirs
df -h /var/lib/mm
```

## R2 Credentials & Services on a New Host

1. Over SSM, fill in `/etc/mm/r2-shipper.env` (bucket, endpoint, access key, secret; `0600 root:root`), as in [Entering secrets](#entering-secrets-over-ssm).
2. Deploy: `./infra/aws/deploy_binary.sh --host-profile <name> --profile <aws-profile> --sync-scripts`.
3. Enable recording and shipping:
   ```bash
   sudo systemctl enable --now mm-r2-shipper.service mm-recorder.service
   journalctl -u mm-recorder -u mm-r2-shipper -f
   ```

### Entering secrets over SSM

Type secrets only into an interactive `aws ssm start-session` shell, never into `aws ssm send-command` (its parameters are kept in SSM command history and CloudTrail). Keep them out of shell history and the terminal:

```bash
sudo -i
set +o history; unset HISTFILE                       # nothing typed below reaches ~/.bash_history
read -rsp 'R2 secret access key: ' R2_SECRET; echo   # -s: not echoed, so not in session logs either
umask 077
{ printf 'R2_BUCKET=mm-ticks\nR2_ENDPOINT_URL=https://<cf-account-id>.r2.cloudflarestorage.com\n'
  printf 'R2_ACCESS_KEY_ID=%s\nR2_SECRET_ACCESS_KEY=%s\n' '<r2-access-key-id>' "$R2_SECRET"
  printf 'R2_PREFIX=ticks\nMM_SHIP_POLL_SEC=15\nMM_DISK_WARN_PCT=80\n'; } > /etc/mm/r2-shipper.env.new
chown root:root /etc/mm/r2-shipper.env.new && chmod 0600 /etc/mm/r2-shipper.env.new
mv /etc/mm/r2-shipper.env.new /etc/mm/r2-shipper.env && unset R2_SECRET
exit
```

Venue trading keys never need typing on the host: `infra/aws/sync_trading_secrets.sh` renders `/etc/mm/trading.env` (`0600 root:root`) from Secrets Manager with the instance role.

## Tests

```bash
for f in infra/aws/*.sh infra/aws/lib/*.sh infra/aws/remote/*.sh; do bash -n "$f" || echo "syntax: $f"; done  # bash -n checks only its first file
terraform -chdir=infra/aws validate
infra/aws/tests/test_provision_host.sh     # fake terraform/aws; no AWS or Docker needed
infra/aws/tests/test_ship_r2.sh            # fake aws (R2 as a local directory); no AWS or Docker needed
infra/aws/tests/test_systemd_units.sh      # static unit-file promises; no AWS, Docker or systemd needed
infra/aws/tests/test_remote_install.sh     # needs Docker
```

`tests/test_ship_r2.sh` runs the real `ship_r2.sh` loop against `scripts/tests/fakes/aws` and pulls the result with the real `scripts/sync_from_r2.sh --require-sha256`. It covers the `x-amz-meta-sha256` upload and size+SHA-256 check before a segment moves to `shipped/`, the skip for segments already in R2, re-uploading pre-SHA-256 objects so they gain the metadata, keeping a segment in `finalized/` when R2 holds a different object (never overwritten), drops the metadata, or `head-object` fails with anything but 404, and the rate-limited `disk_usage_high` WARN (`MM_DISK_WARN_PCT`, default 80; `MM_DISK_WARN_EVERY_SEC`, default 900) that deletes nothing.

`tests/test_provision_host.sh` drives `provision_host.sh` and `deploy_binary.sh` with fake `terraform` and `aws` binaries (the fake SSM runs the host check script against a local directory and keeps only the first 24,000 characters of stdout, as SSM does). It covers the auto-loaded tfvars guard, the pre-destroy segment check with more segments than SSM can print, an empty host proceeding to destroy, a globbing region argument, and `--patch` (refused with shipping options, sends the patch script with the 30-minute timeout, uploads nothing, reports reboot-required hosts, fails a host that never reports completion).

`tests/test_remote_install.sh` builds real bundles, renders the exact SSM commands `deploy_binary.sh` sends (deploys and `--patch`), and runs them as root in an Ubuntu 24.04 container laid out like a pre-split host (legacy `mm` account, `/var/lib/mm` a real mount, `NET_ADMIN` for policy routing). Only the AWS CLI, systemctl/journalctl and the apt tools are faked. It covers:
- the account-move refusal;
- the migration: accounts, root-only secrets, and the recordings/state/probe permissions checked by acting as each account;
- the real IMDS fence (each account refused, root not, stale rules removed, no duplicates);
- install and rollback copy, unchanged re-deploys, the bash guard when run as `sh`, a binary that cannot execute, a SHA-256 mismatch, a crash-looping service, `--retune`, and a host without R2 credentials;
- `--patch` (core 0 / nice 19 / idle I/O, list-only needrestart, reboot marker, failure without completion marker);
- `systemd-analyze verify` with no warnings.

`tests/test_systemd_units.sh` reads the unit files directly (no Docker or systemd) and checks the promises they make: no per-syscall or per-packet filter and no W^X denial on `mm-engine` or `mm-recorder`, the shipper's address-family filter, `RestartPreventExitStatus=` holding `mm_risk::RISK_HALT_EXIT_CODE`, no `WatchdogSec=` or `Type=notify` while `mm` sends no heartbeats, trading credentials loaded only by `mm-engine`, and every env file under `/etc/mm`. Each check also runs against a copy with that promise broken.

## Teardown

```bash
./infra/aws/provision_host.sh --host <name> --profile <aws-profile> --action destroy
```

This terminates the instance and deletes its data volume, VPC, IAM role and any Elastic IP, so nothing keeps billing. Stop `mm-recorder` and let `mm-r2-shipper` drain `finalized/` first; the script refuses otherwise.
