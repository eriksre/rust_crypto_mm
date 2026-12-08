# AWS EC2 Low-Latency Trading & Recording Infrastructure (`infra/aws/`)

Repeatable Terraform IaC, kernel/NIC/clock low-latency tuning, systemd services, and zero-SSH SSM deployment for running `rust_crypto_mm` in **`ap-northeast-1` (Tokyo)**.

Architecture and pricing tradeoffs are documented in [`docs/aws_linux_topology.md`](../../docs/aws_linux_topology.md).

## Key Design Decisions

- **Region & Sizing ($100–$200/mo target):**
  - Default region: **`ap-northeast-1` (Tokyo)** — `<3 ms` AWS-internal peering to Binance Futures/Spot, Gate.io Futures, and Backpack, with zero US geo-blocks.
  - Default instance: **`c7a.xlarge`** (4 dedicated physical 3.7 GHz AMD EPYC Genoa cores, no SMT, `$188.6/mo` On-Demand / `$124.4/mo` 1-yr SP).
  - ARM64 scale option: **`c7g.2xlarge`** (8 dedicated physical Graviton3 cores, 16 GiB RAM, no SMT, `$175.1/mo` 1-yr SP).
  - Intel option: **`c7i.xlarge`** (`$164.0/mo` On-Demand / `$108.2/mo` 1-yr SP).
  - Burstable (`t*`) and flex (`*-flex`) types are **rejected by Terraform variable validation** to prevent CPU credit throttling and tail-latency spikes.
- **Automatic Architecture AMI Lookup:** Canonical's official Ubuntu 24.04 LTS (`noble`) `gp3` AMI is resolved automatically for `x86_64` (`c7a`/`c7i`) or `arm64` (`c7g`).
- **Zero-SSH Security Posture:** Security Group has **zero inbound rules** (no port 22, no SSH keypair). All interactive shells and binary deployments run strictly over **AWS Systems Manager (SSM) Session Manager** with IMDSv2 enforced (`http_tokens = "required"`).
- **Dedicated Encrypted Tick Volume (Zero TTL):** Separate `150 GiB` `gp3` volume (`3000 IOPS`, `250 MB/s`) mounted at `/var/lib/mm` for zstd `.mmtick.zst` segments before R2 shipping. Nothing is auto-deleted on a timer.
- **Core Isolation & NIC Tuning (`tune_linux.sh`):**
  - Locks `chrony` onto AWS Time Sync (`169.254.169.123` + `/dev/ptp0` PHC if present).
  - Configures persistent `/etc/sysctl.d/99-mm-low-latency.conf` (`busy_poll=50`, `busy_read=50`, 16 MiB socket buffers, BBR + `fq`, `swappiness=1`).
  - Computes `isolcpus`, `nohz_full`, `rcu_nocbs`, and `irqaffinity` dynamically from `nproc` (core `0` housekeeping, cores `1..(nproc-1)` isolated; adds x86 cstate caps on `x86_64` only).
  - Disables `irqbalance`, pins ENA NIC IRQs to core `0`, and disables adaptive interrupt coalescing (`ethtool -C` best-effort) on every boot via `mm-nic-tune.service`.

## Provisioning Workflow

1. **Authenticate AWS CLI** (use your dedicated target AWS profile, e.g. `sandbox` or personal account — never commit credentials):
   ```bash
   env -u BROWSER aws sso login --profile <your-profile>
   aws sts get-caller-identity --profile <your-profile>
   ```
2. **Create `terraform.tfvars`** (gitignored):
   ```bash
   cd infra/aws
   cp terraform.tfvars.example terraform.tfvars
   # Edit instance_type / tags / associate_eip as needed
   ```
3. **Initialize, plan, and apply:**
   ```bash
   AWS_PROFILE=<your-profile> terraform init
   AWS_PROFILE=<your-profile> terraform plan -out=tfplan
   AWS_PROFILE=<your-profile> terraform apply tfplan
   ```
   *(Optional: add a remote S3 backend block in `backend.tf` once you have a dedicated Terraform state bucket.)*
4. **Wait ~2 minutes** for cloud-init package install, kernel tuning, and the one-time automatic reboot that activates GRUB `isolcpus`/`nohz_full`.

## Post-Boot Verification (over SSM — Zero SSH)

Connect using the Terraform output command (`TMPDIR=/tmp` avoids macOS `session-manager-plugin` temp-path quirks):

```bash
TMPDIR=/tmp AWS_PROFILE=<your-profile> aws ssm start-session \
  --target "$(terraform output -raw instance_id)" \
  --region "$(terraform output -raw availability_zone | sed 's/[a-z]$//')"
```

Run these checks on the host:

```bash
# 1. Confirm sub-100 us UTC clock lock
chronyc tracking
chronyc sources -v

# 2. Confirm CPU isolation & tickless cores
cat /sys/devices/system/cpu/isolated
cat /sys/devices/system/cpu/nohz_full
cat /etc/mm/cpu-layout.env

# 3. Confirm NIC IRQ pinning & coalescing
NIC=$(ip -o -4 route show to default | awk '{print $5; exit}')
grep "$NIC" /proc/interrupts
ethtool -c "$NIC"
sysctl net.core.busy_poll net.core.busy_read net.ipv4.tcp_slow_start_after_idle

# 4. Confirm dedicated /var/lib/mm mount
df -h /var/lib/mm
```

## Configure R2 Credentials & Deploy the `mm` Binary

1. On the host (via SSM), populate `/etc/mm/r2-shipper.env` with your Cloudflare R2 bucket, endpoint, and S3-compatible access key/secret (`chmod 0640`, owned `root:mm`).
2. From your local machine, build and deploy with **zero SSH keys**:
   ```bash
   # Requires cargo-zigbuild (macOS -> Linux cross-compile) or cross, plus R2 env vars
   export R2_ENDPOINT_URL="https://<cf-account-id>.r2.cloudflarestorage.com"
   export R2_ACCESS_KEY_ID="<r2-access-key>"
   export R2_SECRET_ACCESS_KEY="<r2-secret-key>"

   ./infra/aws/deploy_binary.sh \
     --instance-id "$(terraform -chdir=infra/aws output -raw instance_id)" \
     --region ap-northeast-1 \
     --profile <your-profile> \
     --arch x86_64 \
     --restart mm-recorder
   ```
   Use `--arch arm64` when targeting `c7g.2xlarge`.
3. Enable recording and R2 shipping on the host:
   ```bash
   sudo systemctl enable --now mm-r2-shipper.service
   sudo systemctl enable --now mm-recorder.service
   journalctl -u mm-recorder -u mm-r2-shipper -f
   ```

## Clean Teardown Checklist

Before destroying a host, ensure any finalized segments in `/var/lib/mm/recordings/` have shipped to R2 (or snapshot the EBS data volume). Then run:

```bash
AWS_PROFILE=<your-profile> terraform -chdir=infra/aws destroy
```

This terminates the EC2 instance, detaches and deletes the EBS data volume, and releases any Elastic IP so zero orphaned charges remain.
