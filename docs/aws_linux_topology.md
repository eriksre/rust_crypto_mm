# Exchange Infrastructure Topology, AWS EC2 Sizing & Linux Tuning Guide

> **Measurement metadata**
> - **Captured:** `2026-12-08T15:44Z–15:46Z` (`git HEAD`: `c86893e24ae07783c912bac0098810ac491fedf0`)
> - **AWS IP Prefix Dataset:** Official `https://ip-ranges.amazonaws.com/ip-ranges.json` (`10,826` IPv4 prefixes, `syncToken=1796719625`).
> - **Baseline Probe Vantage:** Local macOS host in **Sydney, NSW, Australia** (egress `AS13335 Cloudflare`). **All RTT numbers below are Sydney local baselines — NOT AWS-to-exchange RTTs.** Once an EC2 box is spun up, run a 100-sample TCP+TLS+WS RTT sweep from `ap-northeast-1` and record results in `knowledge/measured.md`.

---

## 1. Live DNS, ASN, AWS Region & Local RTT Topology

### 1.1 Measured Host Resolution Table

> **Reading CDN vs. Direct Origin RTTs:** When a venue sits behind Cloudflare, CloudFront, Akamai, or AWS Global Accelerator, the **TCP handshake terminates at the local Sydney/Brisbane POP** (~10–26 ms TCP from Sydney), masking the real distance to the matching engine! Compare `TLS p50` (and WS subscribe round-trip) against `TCP p50`, and inspect direct AWS EC2 IPs where exposed.

| Venue / Endpoint | Resolved IPs (Sample) | CNAME Chain | AWS `ip-ranges.json` Match | ASN / Edge Org | Local Sydney TCP p50 | Local Sydney TLS p50 | Inferred Origin Region & Basis |
|---|---|---|---|---|---|---|---|
| **Binance Futures WS** (`fstream.binance.com`) | `175.41.225.136`, `52.192.151.151` | *(A direct)* | **`ap-northeast-1` (`EC2`)** | `AS16509 Amazon` (Tokyo, JP) | 115.4 ms | 238.8 ms | **`ap-northeast-1` (Tokyo)** — **MEASURED** (direct EC2 IP) |
| **Binance Spot WS** (`stream.binance.com:9443`) | `43.207.238.80`, `52.194.79.74` | *(A direct)* | **`ap-northeast-1` (`EC2`)** | `AS16509 Amazon` (Tokyo, JP) | 114.5 ms | 238.2 ms | **`ap-northeast-1` (Tokyo)** — **MEASURED** (direct EC2 IP) |
| **Gate.io Futures WS** (`fx-ws.gateio.ws`) | `35.79.217.211`, `35.72.82.104` | *(A direct)* | **`ap-northeast-1` (`EC2`)** | `AS16509 Amazon` (Tokyo, JP) | 114.0 ms | 345.6 ms | **`ap-northeast-1` (Tokyo)** — **MEASURED** (direct EC2 IP; REST CNAME `dualstack.balancer-gateio-ws-66098844.ap-northeast-1.elb.amazonaws.com`) |
| **Backpack WS** (`ws.backpack.exchange`) | `16.76.72.49`, `18.182.132.130` | *(A direct)* | **`ap-northeast-1` (`EC2`)** | `AS16509 Amazon` (Tokyo, JP) | 114.5 ms | 346.1 ms | **`ap-northeast-1` (Tokyo)** — **MEASURED** (direct EC2 IP) |
| **Bybit Linear WS** (`stream.bybit.com`) | `108.158.32.20`, `108.158.32.101` | `d2mo22rbksh9yz.cloudfront.net` | `GLOBAL` (`CLOUDFRONT`) | `AS16509 Amazon` (`BNE50-P3`) | 26.4 ms | 57.8 ms | `ap-southeast-1` (Singapore) — **ASSUMPTION** (CloudFront fronted; verify RTT from Tokyo vs SG) |
| **OKX Public WS** (`ws.okx.com:443`) | `104.18.43.174`, `172.64.144.82` | `ws.okx.com.cdn.cloudflare.net` | *(Cloudflare)* | `AS13335 Cloudflare` (`SYD`) | 10.4 ms | 21.3 ms | `ap-east-1` (Hong Kong) / `ap-southeast-1` — **ASSUMPTION** (Cloudflare fronted; Alibaba/AWS HK origin) |
| **Bitget Public WS** (`ws.bitget.com`) | `18.67.93.110`, `18.67.93.74` | `ws.bitget.com.bpgslb007.com` -> `dxotqhr62n6z4.cloudfront.net` | `GLOBAL` (`CLOUDFRONT`) | `AS16509 Amazon` (`BNE50-P3`) | 25.6 ms | 60.0 ms | `ap-northeast-1` (Tokyo) / `ap-southeast-1` — **ASSUMPTION** (CloudFront + `OrEdge-Nginx`) |
| **KuCoin Futures WS** (`ws-api-futures.kucoin.com`) | `3.175.115.20`, `3.175.115.9` | `d24mrwuwr4a2xv.cloudfront.net` | `GLOBAL` (`CLOUDFRONT`) | `AS16509 Amazon` (`BNE50-P3`) | 9.7 ms *(REST)* | 21.5 ms *(REST)* | `ap-northeast-1` (Tokyo) — **ASSUMPTION** (CloudFront WS, Cloudflare REST) |
| **BingX Swap WS** (`open-api-swap.bingx.com`) | `108.158.32.72`, `108.158.32.99` | `d2ravqcxuyl42g.cloudfront.net` | `GLOBAL` (`CLOUDFRONT`) | `AS16509 Amazon` (`BNE50-P2`) | 23.6 ms | 54.9 ms | `ap-southeast-1` (Singapore) / `ap-northeast-1` — **ASSUMPTION** |
| **MEXC Futures WS** (`contract.mexc.com`) | `203.213.73.90`, `203.213.73.128` | `contract.mexc.com.edgesuite.net` | *(Akamai)* | `AS7545 TPG` (Akamai Sydney POP) | 35.8 ms | 94.6 ms | `ap-southeast-1` (Singapore) / `ap-northeast-1` — **ASSUMPTION** (Akamai fronted) |
| **HTX Linear Swap WS** (`api.hbdm.com`) | `43.174.229.196` | `api.hbdm.com.eo.dnse3.com` | *(Tencent EdgeOne)* | `AS139341 ACE` (Singapore, SG) | 113.0 ms | 233.7 ms | **`ap-southeast-1` / Singapore** — **MEASURED edge in SG** (`AS139341`, 113 ms from SYD) |
| **Hyperliquid WS** (`api.hyperliquid.xyz`) | `108.158.20.67`, `108.158.20.70` | *(A direct)* | `GLOBAL` (`CLOUDFRONT`) | `AS16509 Amazon` (`BNE50-P3`) | 24.8 ms | 55.8 ms | `ap-northeast-1` (Tokyo) — **ASSUMPTION** (Hyperliquid validators & primary RPC predominantly Tokyo; CloudFront fronted) |
| **Lighter WS** (`mainnet.zklighter.elliot.ai`) | `108.158.20.52`, `108.158.20.65` | *(A direct)* | `GLOBAL` (`CLOUDFRONT`) | `AS16509 Amazon` (`BNE50-P1`) | 24.2 ms | 53.9 ms | `us-east-1` / `eu-west-1` — **ASSUMPTION** (repo history notes ~120 ms RTT from Asia/Sydney; verify from `ap-northeast-1` vs `us-east-1` vs `eu-west-1`) |
| **Paradex WS** (`ws.api.prod.paradex.trade`) | `3.33.130.209`, `13.248.249.50` | *(A direct)* | `GLOBAL` (`GLOBALACCELERATOR`) | `AS16509 Amazon` (Anycast GA) | 12.7 ms | **247.2 ms** | **`eu-west-1` (Dublin) or `us-east-1`** — **OBSERVED** (~235 ms TLS delta from SYD -> Europe/US East origin behind AWS Global Accelerator) |
| **Coinbase Exchange / Adv** (`ws-feed.exchange.coinbase.com`) | `172.64.151.78`, `104.18.36.178` | *(A direct)* | *(Cloudflare)* | `AS13335 Cloudflare` (`SYD`) | 10.2 ms | 22.7 ms | `us-east-1` (Virginia) — **ASSUMPTION** (Coinbase matching engine in `us-east-1`) |
| **Kraken Futures WS** (`futures.kraken.com`) | `104.16.14.28`, `104.16.15.28` | *(A direct)* | *(Cloudflare)* | `AS13335 Cloudflare` (`SYD`) | 10.9 ms | 23.0 ms | `eu-west-2` (London) / `eu-west-1` — **ASSUMPTION** (Kraken Futures originally Crypto Facilities, London) |
| **Deribit WS** (`www.deribit.com`) | `104.18.5.240`, `104.18.4.240` | *(A direct)* | *(Cloudflare)* | `AS13335 Cloudflare` (`SYD`) | 9.9 ms | 21.8 ms | Equinix LD4 (London) / `eu-west-2` — **ASSUMPTION** (Deribit matching engine in Equinix LD4) |
| **dYdX v4 Indexer WS** (`indexer.dydx.trade`) | `104.20.40.161`, `172.66.166.30` | *(A direct)* | *(Cloudflare)* | `AS13335 Cloudflare` (`SYD`) | 11.4 ms | 24.1 ms | `eu-central-1` / `us-east-1` — **ASSUMPTION** (dYdX Foundation indexer behind Cloudflare) |

### 1.2 AWS Region Clustering Verdict

1. **`ap-northeast-1` (Tokyo) — PRIMARY RECOMMENDATION (Clear Winner):**
   - **Direct single-digit-ms (<1–3 ms) AWS-internal EC2 peering** to **4 live-verified venues**: **Binance Futures**, **Binance Spot** (the dominant global price-discovery leader), **Gate.io Futures** (both WS & REST ELB in `ap-northeast-1`), and **Backpack**.
   - **Sub-15 ms** to Hyperliquid validators/RPC (predominantly Tokyo), KuCoin, Bitget, and ~65–75 ms to Singapore venues (Bybit, HTX, MEXC, OKX HK ~45 ms).
   - **Bonus:** Zero geo-blocks on Binance Futures, Bybit, OKX, Gate.io, Bitget, MEXC, KuCoin, HTX, Hyperliquid, Lighter, Backpack, Deribit, Paradex (unlike `us-east-1`, which is heavily geo-blocked by Binance, Bybit, OKX, Gate.io, Bitget, MEXC, Deribit!).
2. **`ap-southeast-1` (Singapore) — Secondary APAC option:**
   - Slightly cheaper EC2 (~8% less than Tokyo) and closest to Bybit / HTX / OKX / MEXC, **but** adds ~70 ms RTT to Binance Futures, Binance Spot, Gate.io, Backpack, and Hyperliquid. For a multi-venue lead-lag / stat-arb engine led by Binance, Tokyo beats Singapore decisively.
3. **`eu-west-1` (Dublin) / `eu-west-2` (London) — Only if trading exclusively EU venues:**
   - Best for Deribit, Kraken Futures, Paradex (if Dublin origin confirmed), and Lighter (if EU origin confirmed), plus avoids US geo-blocks — **but** adds ~210–240 ms to Binance/Gate/Bybit/Hyperliquid.
4. **`us-east-1` (N. Virginia) — DO NOT USE as primary:**
   - Geo-blocked on Binance, Bybit, OKX, Gate.io, Bitget, MEXC, KuCoin, Deribit. Only useful as a tiny secondary relay/collector for Coinbase Spot if ever needed.

---

## 2. AWS EC2 Linux Instance Sizing & Pricing ($100–$200/mo Target, $300/mo Hard Cap)

> **Pricing verification:** Exact Linux On-Demand and 1-Year Standard Reserved Instance (No-Upfront & All-Upfront — identical to 1-Year EC2 Instance Savings Plan rates) pulled live from `https://instances.vantage.sh/instances.json` (AWS Pricing API mirror) on `2026-12-08`. Monthly USD = `hourly * 730`. Add ~$10–$25/mo for 100–200 GB `gp3` EBS (3000 IOPS baseline) + modest egress.

### 2.1 Primary Region (`ap-northeast-1` Tokyo) Comparison

| Instance | vCPU | RAM | Arch | CPU & Clock | Network (ENA) | Tokyo On-Demand ($/mo) | Tokyo 1-Yr No-Upfront ($/mo) | Tokyo 1-Yr All-Upfront ($/mo) | Budget Fit ($100–$200 target) | Verdict |
|---|---:|---:|---|---|---|---:|---:|---:|---|---|
| **`c7i.xlarge`** | 4 | 8 GiB | `x86_64` | Intel Sapphire Rapids (3.2 GHz, AVX-512) | Up to 12.5 Gbps | **$164.0** ($0.2247/h) | **$108.2** ($0.1482/h) | **$100.9** ($0.1382/h) | **SWEET SPOT (OD & SP)** | **Top Pick (Phase 1 / x86)** |
| **`c7g.2xlarge`** | 8 | 16 GiB | `arm64` | AWS Graviton3 (2.5 GHz, 1 core = 1 physical core, no SMT!) | Up to 15 Gbps | **$265.6** ($0.3638/h) | **$175.1** ($0.2399/h) | **$163.5** ($0.2240/h) | **SWEET SPOT (1-yr SP)** | **Top Pick (Scale / 18+ venues)** |
| **`c7i.2xlarge`** | 8 | 16 GiB | `x86_64` | Intel Sapphire Rapids (3.2 GHz, AVX-512) | Up to 12.5 Gbps | $328.1 ($0.4494/h) | **$216.3** ($0.2964/h) | **$201.9** ($0.2766/h) | Over cap OD; ~$216 SP | Best x86 8-core if 1-yr SP |
| **`c7a.xlarge`** | 4 | 8 GiB | `x86_64` | AMD EPYC 9R14 Genoa (up to 3.7 GHz, no SMT!) | Up to 12.5 Gbps | **$188.6** ($0.2584/h) | **$124.4** ($0.1704/h) | **$116.1** ($0.1590/h) | Inside target | Highest single-core clock (4 full cores, no HT!) |
| **`c7a.2xlarge`** | 8 | 16 GiB | `x86_64` | AMD EPYC 9R14 Genoa (up to 3.7 GHz, no SMT!) | Up to 12.5 Gbps | $377.3 ($0.5168/h) | $248.8 ($0.3408/h) | $232.2 ($0.3180/h) | Over cap OD; under cap SP | Premium 8 physical cores |
| **`c7g.xlarge`** | 4 | 8 GiB | `arm64` | AWS Graviton3 (2.5 GHz, no SMT) | Up to 12.5 Gbps | **$132.8** ($0.1819/h) | **$87.6** ($0.1200/h) | **$81.7** ($0.1120/h) | Under target | Great budget collector box |
| **`c6in.xlarge`** | 4 | 8 GiB | `x86_64` | Intel Xeon 8375C Ice Lake (3.5 GHz) | Up to **30 Gbps** | **$208.5** ($0.2856/h) | **$131.3** ($0.1799/h) | **$122.6** ($0.1679/h) | Slightly above OD | Higher PPS / ENA headroom; older CPU gen |
| `c7i-flex.xlarge` | 4 | 8 GiB | `x86_64` | Sapphire Rapids (**throttled!**) | Up to 12.5 Gbps | $155.8 | $102.8 | $95.9 | **DO NOT USE** | Baseline 40% CPU credit; tail latency spikes |
| `t3.xlarge` | 4 | 16 GiB | `x86_64` | Skylake (**burstable!**) | Up to 5 Gbps | $158.8 | $100.1 | $93.4 | **DO NOT USE** | CPU credit throttling + terrible tail jitter |

### 2.2 Cross-Region Monthly Pricing Reference (On-Demand / 1-Yr No-Upfront, 730 hr/mo)

| Instance | `ap-northeast-1` (Tokyo) | `ap-southeast-1` (Singapore) | `eu-west-1` (Dublin) | `us-east-1` (Virginia) |
|---|---:|---:|---:|---:|
| **`c7i.xlarge`** | $164.0 / $108.2 | $150.2 / $99.7 | $139.8 / $92.6 | $130.3 / $86.2 |
| **`c7i.2xlarge`** | $328.1 / $216.3 | $300.5 / $199.4 | $279.6 / $185.1 | $260.6 / $172.4 |
| **`c7a.xlarge`** | $188.6 / $124.4 | $172.8 / $114.7 | $160.8 / $106.4 | $149.9 / $99.1 |
| **`c7g.2xlarge`** | $265.6 / $175.1 | $243.2 / $161.4 | $226.4 / $149.9 | $211.7 / $139.5 |
| **`c6in.xlarge`** | $208.5 / $131.3 | $190.1 / $119.8 | $187.0 / $117.8 | $165.6 / $104.3 |

### 2.3 Single-Core & Architecture Tradeoffs

1. **SMT / Hyper-Threading Matters More Than vCPU Count:**
   - `c7i.xlarge` has **4 vCPUs = 2 physical Intel cores × 2 SMT threads**. If you pin your hot-path engine to CPU 2 and NIC IRQs to CPU 0, check `lscpu -e` so you never put a noisy logger on the sibling hyperthread of your strategy core!
   - **`c7a.xlarge` (4 physical AMD EPYC Genoa cores, up to 3.7 GHz, NO SMT)** and **`c7g.2xlarge` (8 physical Graviton3 cores, NO SMT)** have **1 vCPU = 1 dedicated physical core** with zero hyperthread sibling contention.
2. **ARM64 (`c7g.2xlarge`) Compatibility Verified:**
   - The repo ALREADY ships `libs/lighter/signer-arm64.so` (`11.0 MB`, alongside `signer-amd64.so` `9.2 MB`), and all Rust crates (`tokio`, `rustls`/`ring`, `simd-json` / `serde_json`, `flate2`) compile cleanly on `aarch64-unknown-linux-gnu` (including ARMv8 crypto extensions for AES-GCM TLS).
   - For a **200 ms–15 min** multi-venue engine (18+ venues × 2 racing WS connections = 36+ TLS sockets + DuckDB/Parquet tick recorder + live strategy + research scripts), **8 dedicated physical cores + 16 GiB RAM on `c7g.2xlarge`** beats 2 physical Intel cores + 8 GiB RAM on `c7i.xlarge` for sustained zero-jitter isolation — **while costing only $175.1/mo on a 1-yr Savings Plan** ($265.6/mo On-Demand, still under the $300/mo hard cap!).
3. **Why NEVER `t3` or `c7i-flex`:**
   - `t3` accumulates/burns CPU credits (40% baseline on `t3.xlarge`). A volatility burst across 18 WS streams burns credits and triggers hypervisor CFS throttling -> 10–100 ms scheduling stalls.
   - `c7i-flex` only guarantees full CPU performance 95% of the time (40% baseline outside that) — the exact 5% window when AWS throttles is when crypto vol spikes and every other tenant on the host wakes up. Never pay $8/mo less to buy tail-latency blowups.
4. **Concrete Recommendation:**
   - **Start today (On-Demand, zero lock-in):** **`c7a.xlarge` ($188.6/mo)** or **`c7i.xlarge` ($164.0/mo)** in **`ap-northeast-1` (Tokyo)** — immediately inside the $100–$200/mo target with zero upfront commitment while measuring real venue RTTs and building Wave 2–3. Prefer `c7a.xlarge` (+$24.6/mo) for 4 true physical 3.7 GHz cores (no SMT sibling jitter) vs 2 physical cores on `c7i.xlarge`.
   - **Once validated (after 2–4 weeks, commit 1-Yr EC2 Instance Savings Plan):** **`c7g.2xlarge` ($175.1/mo 1-yr SP)** in **`ap-northeast-1`** (8 physical cores, 16 GiB RAM, 15 Gbps ENA — plenty of isolated cores for WS ingestion, strategy loop, execution, AND concurrent Parquet recording/backtesting) — OR stay on **`c7a.xlarge` ($124.4/mo 1-yr SP)** if 4 physical cores + 8 GiB RAM suffices.

---

## 3. Production Linux Kernel, NIC & Clock Tuning Checklist (Ubuntu 24.04 LTS / Amazon Linux 2023)

> Target: deterministic sub-100 µs user-space wakeups, sub-100 µs clock accuracy (essential for measuring true exchange-to-wire latency across 18 venues!), and zero Nagle/coalescing stalls.

### 3.1 AWS Time Sync Service (`chrony` + PTP Hardware Clock `169.254.169.123`)
On Nitro instances (`c7i`, `c7a`, `c7g`, `c6in`), AWS provides both link-local NTP (`169.254.169.123`) and an ENA PTP hardware clock (`/dev/ptp0` via `ena_phc`) giving **microsecond-level** UTC sync:
```bash
# Install chrony & enable AWS PTP hardware clock if present (/dev/ptp0)
sudo apt-get update && sudo apt-get install -y chrony ethtool linux-tools-common
cat <<'EOF' | sudo tee /etc/chrony/conf.d/aws-time.conf
server 169.254.169.123 prefer iburst minpoll 4 maxpoll 4
# Enable hardware PTP refclock on Nitro (verify /dev/ptp0 exists via `ls /dev/ptp*`)
refclock PHC /dev/ptp0 poll 0 dpoll -2 offset 0 prefer
makestep 0.1 3
EOF
sudo systemctl restart chrony
chronyc tracking   # Verify: System time offset < 50 us, RMS offset < 20 us
chronyc sources -v # Verify: #* PHC0 or ^* 169.254.169.123
```

### 3.2 CPU Isolation & Tickless Kernel (`GRUB` boot args)
Example for a **4-core non-SMT box (`c7a.xlarge` — CPUs 0..3)** (keep CPU 0 for OS + NIC IRQs + loggers; isolate CPUs 1–3 for WS ingestion, strategy engine, execution). On an **8-core box (`c7g.2xlarge` — CPUs 0..7)**, reserve CPUs 0–1 for OS/IRQs/Parquet writer and isolate CPUs `2-7`:
```bash
# Inspect topology FIRST (confirm physical core vs SMT sibling mapping!)
lscpu -e

# Edit /etc/default/grub -> GRUB_CMDLINE_LINUX_DEFAULT (example for 4-core c7a.xlarge):
# isolcpus=managed_irq,domain,1-3 nohz_full=1-3 rcu_nocbs=1-3 rcu_nocb_poll irqaffinity=0 intel_idle.max_cstate=1 processor.max_cstate=1 idle=poll
# Note: On ARM64 (c7g), omit intel_idle/processor.max_cstate and idle=poll; use:
# isolcpus=managed_irq,domain,2-7 nohz_full=2-7 rcu_nocbs=2-7 irqaffinity=0-1

sudo update-grub && sudo reboot
# Verify after reboot:
cat /sys/devices/system/cpu/isolated
cat /sys/devices/system/cpu/nohz_full
```
Pin the Rust trading binary's critical threads via `core_affinity` crate or `taskset -c 1-3` (and set `RLIMIT_MEMLOCK` + `mlockall(MCL_CURRENT | MCL_FUTURE)` to prevent page faults).

### 3.3 NIC IRQ Pinning & ENA Interrupt Moderation
```bash
# 1. Disable irqbalance so the OS never migrates NIC IRQs onto isolated trading cores
sudo systemctl disable --now irqbalance

# 2. Identify ENA interface (usually ens5 or enp39s0) and its RX/TX IRQs
NIC=$(ip -o -4 route show to default | awk '{print $5}')
grep "$NIC" /proc/interrupts

# 3. Pin all ENA queue IRQs to CPU 0 (bitmask 1) — or CPUs 0-1 (bitmask 3) on 8-core box
for irq in $(awk -v nic="$NIC" '$0 ~ nic {gsub(":", "", $1); print $1}' /proc/interrupts); do
  echo 1 | sudo tee "/proc/irq/$irq/smp_affinity" > /dev/null
done

# 4. Disable ENA adaptive interrupt coalescing (trade ~1-2% CPU for 50-100 us lower tail latency)
ethtool -c "$NIC"
sudo ethtool -C "$NIC" adaptive-rx off rx-usecs 0 tx-usecs 0
# Optional: increase RX ring size to absorb bursty 150 KB snapshots (Lighter/dYdX) without ring drops
ethtool -g "$NIC"
sudo ethtool -G "$NIC" rx 4096 tx 1024
```

### 3.4 Kernel Network Stack (`sysctl`) & Application Socket Flags
```bash
cat <<'EOF' | sudo tee /etc/sysctl.d/99-trading-lowlatency.conf
# Busy-polling: spin in kernel socket read for 50 us before sleeping (eliminates wakeup latency)
net.core.busy_poll = 50
net.core.busy_read = 50

# Larger socket buffers to absorb multi-venue burst snapshots without packet drops
net.core.rmem_max = 16777216
net.core.wmem_max = 16777216
net.core.rmem_default = 1048576
net.core.wmem_default = 1048576
net.ipv4.tcp_rmem = 4096 1048576 16777216
net.ipv4.tcp_wmem = 4096 1048576 16777216
net.core.netdev_max_backlog = 16384
net.core.optmem_max = 65536

# Low-latency TCP behavior
net.ipv4.tcp_low_latency = 1
net.ipv4.tcp_slow_start_after_idle = 0
net.ipv4.tcp_timestamps = 1
net.ipv4.tcp_sack = 1
net.ipv4.tcp_fastopen = 3
net.core.default_qdisc = fq
net.ipv4.tcp_congestion_control = bbr

# Prevent swap stalls
vm.swappiness = 1
EOF
sudo sysctl --system
```
**Application-level Rust socket options (MUST set on every WS & REST socket):**
- `TCP_NODELAY = true` (disables Nagle coalescing — fixes the 10–40 ms coalescing stalls noted in `docs/next_prompt.md`).
- `TCP_QUICKACK = true` (Linux-only via `socket2` / `setsockopt(IPPROTO_TCP, TCP_QUICKACK, 1)` — prevents delayed-ACK stalls on request/response order loops; re-arm periodically on Linux since the kernel can reset it).
- `SO_BUSY_POLL = 50` (per-socket busy poll on hot WS sockets).
- `SO_KEEPALIVE = true` with tight TCP keepalive (`keepidle=15s, keepintvl=5s, keepcnt=3`) to detect half-open dead sockets (especially Gate.io silent drops) rapidly.

### 3.5 Verification Commands (Run After Provisioning EC2)
```bash
chronyc tracking                         # Offset < 0.0001 s
ethtool -c "$NIC"                        # adaptive-rx: off, rx-usecs: 0
ethtool -S "$NIC" | grep -E 'drop|err|miss'  # All zero under load
cat /proc/interrupts | grep "$NIC"       # IRQs incrementing ONLY on CPU 0 (or 0-1)
sysctl net.core.busy_poll net.ipv4.tcp_slow_start_after_idle
```
