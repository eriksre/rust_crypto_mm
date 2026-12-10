# Measured Facts (`MEASURED`)

> Every entry here was directly observed via live probes, official datasets, or reproducible repo experiments. Do not add unverified assumptions here — put those in [`assumptions.md`](assumptions.md).

---

### M-001: Public WebSocket Reachability & Live Framing Across 18 Venues (Sydney AU Vantage)
- **Status:** `MEASURED`
- **Date (UTC):** 2026-12-08
- **Git SHA:** `c86893e24ae07783c912bac0098810ac491fedf0`
- **Command / Probe:** Pure-stdlib Python RFC6455 TLS WebSocket probes (`Probe 1`, `Probe 2`, `Probe 3`, Binance path check) against all 18 target venues (19 endpoints).
- **Dataset / Vantage:** Live public endpoints from Sydney, NSW, Australia (`AS13335 Cloudflare` egress).
- **Sample Size (N):** 19 endpoints, 2–10 frames captured per endpoint (100+ raw frames inspected).
- **Finding:** **18/18 venues (19/19 endpoints) reachable with zero geo-blocks** on public market data. Exact raw schemas, encoding, dedup keys, and timestamp units recorded in [`docs/venue_ws_specs.md`](../docs/venue_ws_specs.md).
- **Implication:** Local Mac development & protocol verification works for all 18 venues without VPNs or proxies.

### M-002: Binance USD-M Futures Splits `/public/stream` vs `/market/stream`
- **Status:** `MEASURED`
- **Date (UTC):** 2026-12-08
- **Git SHA:** `c86893e24ae07783c912bac0098810ac491fedf0`
- **Command / Probe:** Live WS probe comparing `wss://fstream.binance.com/{stream,public/stream,market/stream}?streams=btcusdt@aggTrade`, `btcusdt@bookTicker`, `btcusdt@depth5@100ms`, `btcusdt@markPrice@1s`.
- **Dataset / Vantage:** Live `fstream.binance.com` (`175.41.225.136`, `ap-northeast-1`).
- **Sample Size (N):** 6 distinct stream/path combinations (3s–8s observation each).
- **Finding:**
  - `/stream?streams=btcusdt@aggTrade` -> HTTP 101, **0 frames (TimeoutError)**.
  - `/public/stream?streams=btcusdt@aggTrade` -> HTTP 101, **0 frames (TimeoutError)**.
  - `/market/stream?streams=btcusdt@aggTrade` -> HTTP 101, immediate live `aggTrade` frames (`a=3611305061`, etc.).
  - `/market/stream?streams=btcusdt@markPrice@1s` -> HTTP 101, immediate 1s `markPriceUpdate` frames.
  - `/public/stream?streams=btcusdt@bookTicker` & `btcusdt@depth5@100ms` -> HTTP 101, immediate live BBO/depth frames.
- **Implication:** Existing `src/exchanges/endpoints.rs` (`/stream?streams=...`) silently drops Binance Futures `aggTrade` and `markPrice`. Wave 2 MUST split Binance Futures into `/public/stream` (book/BBO) and `/market/stream` (trades/markPrice).

### M-003: OKX WebSocket Port 8443 Deprecation Notice
- **Status:** `MEASURED`
- **Date (UTC):** 2026-12-08
- **Git SHA:** `c86893e24ae07783c912bac0098810ac491fedf0`
- **Command / Probe:** Live WS connect to `wss://ws.okx.com:8443/ws/v5/public` vs `wss://ws.okx.com/ws/v5/public`.
- **Dataset / Vantage:** Live OKX public WS via Cloudflare SYD.
- **Sample Size (N):** 2 connections, 8 frames each.
- **Finding:** Port `8443` returns `{"event":"notice","msg":"WebSocket port 8443 will be retired soon. Please migrate to port 443.","code":"64010"}`. Port `443` connects cleanly (`48.5 ms` local TLS) with identical `bbo-tbt`/`books5`/`trades` frames and no warning.
- **Implication:** Migrate all OKX WS endpoints to port `443` (`wss://ws.okx.com/ws/v5/public`).

### M-004: Paradex `/v1` WebSocket Mandates SBE Binary Encoding
- **Status:** `MEASURED`
- **Date (UTC):** 2026-12-08
- **Git SHA:** `c86893e24ae07783c912bac0098810ac491fedf0`
- **Command / Probe:** Live WS connect to `wss://ws.api.prod.paradex.trade/v1` vs `wss://ws.api.prod.paradex.trade/v1?sbeSchemaId=1&sbeSchemaVersion=3`.
- **Dataset / Vantage:** Live Paradex production endpoint via AWS Global Accelerator.
- **Sample Size (N):** 2 connections (1 rejected, 1 accepted with 3 JSON-RPC acks + 7 binary SBE frames).
- **Finding:** Plain `/v1` fails with HTTP 400 `code: 40301`. With `?sbeSchemaId=1&sbeSchemaVersion=3`, control/subscribe frames are JSON-RPC 2.0 text (`usDiff: 35–90 µs`) and market data frames are raw little-endian binary SBE (`blockLength=89, templateId=3, schemaId=1, version=3`, 1062–1126 bytes).
- **Implication:** Paradex cannot share a JSON market-data parser; Wave 2 requires an SBE schema decoder (`schemaId=1, version=3`).

### M-005: Direct AWS `ap-northeast-1` (Tokyo) Hosting of 4 Key Venues
- **Status:** `MEASURED`
- **Date (UTC):** 2026-12-08
- **Git SHA:** `c86893e24ae07783c912bac0098810ac491fedf0`
- **Command / Probe:** `dig +noall +answer <host> A` cross-matched against official `https://ip-ranges.amazonaws.com/ip-ranges.json` (`10,826` IPv4 prefixes, `syncToken=1796719625`).
- **Dataset / Vantage:** Live DNS from Sydney AU + AWS official prefix table.
- **Sample Size (N):** 35 WS + REST hosts resolved; 5 TCP/TLS RTT probes per WS host.
- **Finding:** Direct `ap-northeast-1` (`EC2`) IPs confirmed for **Binance Futures WS**, **Binance Spot WS**, **Gate.io Futures WS & REST ELB** (`dualstack.balancer-gateio-ws-66098844.ap-northeast-1.elb.amazonaws.com`), and **Backpack WS**. Local Sydney TCP p50 to all four is `114.0–115.4 ms` (Tokyo subsea cable floor). All other 14 venues sit behind CDNs (CloudFront, Cloudflare, Akamai, Tencent EdgeOne, AWS Global Accelerator).
- **Implication:** **`ap-northeast-1` (Tokyo)** is the empirically optimal single AWS region for multi-venue ingestion and execution.

### M-006: Verified AWS EC2 Tokyo Linux Pricing & ARM64 Signer Readiness
- **Status:** `MEASURED`
- **Date (UTC):** 2026-12-08
- **Git SHA:** `c86893e24ae07783c912bac0098810ac491fedf0`
- **Command / Probe:** Queried `https://instances.vantage.sh/instances.json` (AWS Pricing API mirror) + `ls -la libs/lighter/`.
- **Dataset / Vantage:** AWS Linux Shared Tenancy pricing (`730 hr/mo`) & local repo filesystem.
- **Sample Size (N):** 9 instance types × 4 regions; 3 signer binaries verified on disk.
- **Finding:** In `ap-northeast-1`:
  - `c7i.xlarge` (4 vCPU / 2 phys cores, 8 GiB): `$164.0/mo` OD, `$108.2/mo` 1-yr No-Upfront.
  - `c7a.xlarge` (4 phys cores no-SMT, 8 GiB, 3.7 GHz): `$188.6/mo` OD, `$124.4/mo` 1-yr No-Upfront.
  - `c7g.2xlarge` (8 phys ARM64 cores no-SMT, 16 GiB): `$265.6/mo` OD, `$175.1/mo` 1-yr No-Upfront.
  - `c7i.2xlarge` (8 vCPU / 4 phys cores, 16 GiB): `$328.1/mo` OD, `$216.3/mo` 1-yr No-Upfront.
  - Repo ships both `libs/lighter/signer-amd64.so` (`9.2 MB`) and `libs/lighter/signer-arm64.so` (`11.0 MB`).
- **Implication:** `c7a.xlarge` (On-Demand) and `c7g.2xlarge` (1-yr SP) both sit squarely inside Eriks's `$100–$200/mo` compute budget with zero SMT contention and full Lighter native signer support.

### M-007: Per-Feed De-Meaning + Conservative Weighting Outperforms Raw `gate_bbo` Slightly, While Heavy Smoothing Lags
- **Status:** `MEASURED` *(historical repo experiment — needs fresh OOS re-verification on Parquet data)*
- **Date (UTC):** Prior to `2026-12-08` (recorded in `docs/fair_value_learnings.md`)
- **Git SHA:** `c86893e24ae07783c912bac0098810ac491fedf0`
- **Command / Probe:** Historical fair-value evaluation pipeline in `rust_crypto_mm` (`docs/fair_value_learnings.md`).
- **Dataset / Vantage:** Historical Gate.io + Binance/Bybit/OKX/Bitget CSV recordings (`all_exchanges.csv`).
- **Sample Size (N):** Not explicitly logged in `docs/fair_value_learnings.md` (flag for re-measurement with N & CI on clean Parquet).
- **Finding:**
  - Cross-exchange feeds exhibit persistent static basis offsets (e.g., Binance mids `~+20 bps` vs Gate at the time).
  - Capped-weight `demeaned_lead` (rolling 20s per-feed de-mean) narrowly beat `gate_bbo` baseline RMSE (`~0.00918` vs `0.00919`), whereas uncalibrated `lead_lag_edge` trailed by `~7 bps` and un-capped `demeaned_lead` degraded to `~0.0109`.
  - Trade prints often arrive ahead of book updates (<200 ms recency window).
- **Implication:** Any cross-venue fair-value estimator MUST maintain per-venue rolling basis offsets (not raw mids) and avoid heavy final EWMA smoothing.

### M-008: Historical Repo Engine Bottlenecks Identified in Live Runs
- **Status:** `MEASURED` *(logged operational failures in `docs/next_prompt.md` & git log)*
- **Date (UTC):** Prior to `2026-12-08`
- **Git SHA:** `c86893e24ae07783c912bac0098810ac491fedf0` (`dabeda5`, `1c920e4`)
- **Command / Probe:** Live Gate.io & Lighter runs recorded in `docs/next_prompt.md`.
- **Dataset / Vantage:** Live runs on prior Rust engine.
- **Sample Size (N):** Qualitative / operational logs (`p90` internal latency reported at `~1 ms` after MEXC addition; bimodal Gate submit latency `10 ms` vs `20 ms`).
- **Finding:**
  - `std::sync::Mutex` locked inside Tokio async tasks + `serde_json::Value` allocation + `SystemTime::now()` syscalls + missing `TCP_NODELAY` contributed to ~1 ms p90 internal latency and 10–20 ms submission jitter.
  - Hard 30s WS reconnect sleeps caused prolonged feed blindness on Gate.io abrupt TCP resets.
  - Lighter `sendtx` quota blocks order-spamming passive MM loops (`dabeda5`).
- **Implication:** Wave 1A/2 architecture must eliminate blocking mutexes on the hot path, use typed zero-copy/minimal parsing, enforce `TCP_NODELAY`, use fast dual-WS racing reconnects, and design strategies around rate-limited execution budgets.

### M-009: Wave 4C Hot-Path Criterion Microbenchmarks (BEFORE vs AFTER Allocation & Optimization Blitz)
- **Status:** `MEASURED`
- **Date (UTC):** 2026-12-08
- **Git SHA:** Base `2caf0c94bcc7f788cbe52cd405af2674a6d2d8f2` (Wave 4C working tree)
- **Hardware / Toolchain:** Apple M5 Pro (18 cores, 48 GiB RAM, macOS ARM64), `rustc 1.100.1`, `criterion 0.5.1` (`[profile.bench]`: `opt-level = 3`, `lto = "thin"`, `codegen-units = 1`).
- **Command:**
  ```bash
  cargo bench -p mm-core --bench core_hotpath -- --warm-up-time 1 --measurement-time 2 --sample-size 50 --noplot --baseline before && \
  cargo bench -p mm-ingest --bench ingest_hotpath -- --warm-up-time 1 --measurement-time 2 --sample-size 50 --noplot --baseline before && \
  cargo bench -p mm-pricing --bench pricing_hotpath -- --warm-up-time 1 --measurement-time 2 --sample-size 50 --noplot --baseline before
  ```
- **Dataset:** Real captured public exchange frames from [`docs/venue_ws_specs.md`](../docs/venue_ws_specs.md), 10-level BTC orderbooks, warm 8-venue `FairValueEstimator`, and warm 8-feature RLS/RollingOLS states.
- **Sample Size (N):** 33 benchmarks × 50 Criterion samples each (1s warmup, 2s measurement per benchmark); all 33 improvements statistically significant at `p < 0.05`.
- **Finding (median `ns/iter`, BEFORE vs AFTER):**

  | Crate | Benchmark | BEFORE (ns/iter) | AFTER (ns/iter) | Speedup | Delta |
  |---|---|---:|---:|---:|---:|
  | `mm-core` | `parse_fixed_e8/typical_97423_50` | 8.85 | 3.15 | **2.81x** | -64.9% |
  | `mm-core` | `parse_fixed_e8/small_0_00012345` | 7.25 | 3.54 | **2.05x** | -50.8% |
  | `mm-core` | `parse_fixed_e8/scientific_1_5e_minus_5` | 8.90 | 3.41 | **2.61x** | -61.5% |
  | `mm-core` | `l2_book_10/apply_snapshot` | 72.13 | 12.51 | **5.76x** | -81.4% |
  | `mm-core` | `l2_book_10/apply_delta_update_top` | 2.27 | 1.91 | **1.19x** | -15.8% |
  | `mm-core` | `l2_book_10/apply_delta_update_mid` | 3.08 | 2.61 | **1.18x** | -18.1% |
  | `mm-core` | `l2_book_10/apply_delta_update_deep` | 5.09 | 4.23 | **1.20x** | -14.4% |
  | `mm-core` | `l2_book_10/apply_delta_insert_delete_top` | 9.13 | 8.31 | **1.10x** | -8.1% |
  | `mm-core` | `l2_book_10/apply_delta_insert_delete_mid` | 6.45 | 5.98 | **1.08x** | -8.1% |
  | `mm-core` | `l2_book_10/apply_delta_insert_delete_deep` | 7.19 | 6.47 | **1.11x** | -8.7% |
  | `mm-core` | `symbol_registry/resolve_canonical_BTC-USDT` | 7.82 | 2.96 | **2.65x** | -62.0% |
  | `mm-core` | `symbol_registry/resolve_compact_BTCUSDT` | 16.84 | 3.78 | **4.45x** | -76.9% |
  | `mm-core` | `symbol_registry/resolve_lowercase_btcusdt` | 30.88 | 3.77 | **8.20x** | -87.7% |
  | `mm-core` | `symbol_registry/resolve_underscore_BTC_USDT` | 32.96 | 2.97 | **11.08x** | -90.5% |
  | `mm-core` | `symbol_registry/resolve_suffixed_BTC-USDT-SWAP` | 29.43 | 3.15 | **9.35x** | -89.3% |
  | `mm-ingest` | `packet_dedup/fresh_monotonic_seq` | 47.41 | 5.86 | **8.09x** | -87.6% |
  | `mm-ingest` | `packet_dedup/duplicate_seq` | 28.32 | 6.60 | **4.29x** | -76.7% |
  | `mm-ingest` | `packet_dedup/fresh_hash_seq_zero` | 59.44 | 6.07 | **9.79x** | -89.8% |
  | `mm-ingest` | `packet_dedup/duplicate_hash_seq_zero` | 39.26 | 7.17 | **5.47x** | -83.1% |
  | `mm-ingest` | `venue_parse_frame/binance_futures_bookTicker` | 507.49 | 113.71 | **4.46x** | -77.5% |
  | `mm-ingest` | `venue_parse_frame/binance_futures_aggTrade` | 491.05 | 112.64 | **4.36x** | -77.0% |
  | `mm-ingest` | `venue_parse_frame/bybit_linear_orderbook_1` | 450.00 | 160.16 | **2.81x** | -64.3% |
  | `mm-ingest` | `venue_parse_frame/okx_swap_bbo_tbt` | 558.92 | 118.97 | **4.70x** | -78.5% |
  | `mm-ingest` | `venue_parse_frame/gate_futures_book_ticker` | 428.69 | 112.02 | **3.83x** | -73.8% |
  | `mm-ingest` | `venue_parse_frame/lighter_update_order_book` | 469.26 | 188.08 | **2.50x** | -62.3% |
  | `mm-ingest` | `venue_parse_frame/paradex_sbe_bbo_event` | 63.45 | 20.20 | **3.14x** | -67.8% |
  | `mm-ingest` | `venue_parse_frame/paradex_sbe_book_event` | 80.23 | 35.04 | **2.29x** | -56.7% |
  | `mm-pricing` | `rank_one_forgetting_ols_8/update_and_predict` | 51.81 | 44.72 | **1.16x** | -13.9% |
  | `mm-pricing` | `rank_one_forgetting_ols_8/predict_only` | 1.72 | 1.68 | **1.02x** | -2.7% |
  | `mm-pricing` | `rolling_ols_8/update_and_betas` | 157.58 | 141.30 | **1.12x** | -10.7% |
  | `mm-pricing` | `rolling_ols_8/betas_only` | 131.50 | 125.77 | **1.05x** | -4.6% |
  | `mm-pricing` | `fair_value_8_venues/estimate_at` | 131.54 | 115.70 | **1.14x** | -11.1% |
  | `mm-pricing` | `fair_value_8_venues/on_event_leader` | 174.69 | 135.60 | **1.29x** | -22.5% |

- **Implication:** End-to-end hot-path compute per tick (JSON parse ~115 ns + O(1) dedup ~6 ns + 8-venue fair-value update ~136 ns) now executes in **~257 ns (~0.26 µs)** — over **3,800x below** the historical 1 ms p90 bottleneck (`M-008`), with SBE binary venues (Paradex) at **~20 ns** parse latency.

### M-010: Live AWS Tokyo `c7a.xlarge` (`ap-northeast-1a` / `apne1-az4`) Perf Tuning, Clock Lock & 18-Venue RTT Sweep
- **Status:** `MEASURED`
- **Date (UTC):** 2026-12-09
- **Git SHA:** `b2a699d` + `infra/aws/` tuning updates
- **Host:** `i-01c6e07671a8d4668` (`c7a.xlarge`, 4 physical AMD EPYC Genoa cores with no SMT, 8 GiB RAM, `ap-northeast-1a` / `apne1-az4`, Ubuntu 24.04 LTS kernel `7.0.0-1021-aws`, ENA `enp39s0`, 150 GiB `gp3` `/var/lib/mm`).
- **Command / Probe:**
  - Verified post-reboot kernel/clock/NIC via SSM: `chronyc tracking`, `ethtool -c/-g`, `/proc/interrupts`, `/sys/devices/system/cpu/{isolated,nohz_full}`.
  - Wakeup latency: `taskset -c 1-3 cyclictest -t 3 -p 80 -i 200 -d 0 -D 10s -a 1-3 -m -q` (50k samples/core) vs core 0 housekeeping.
  - Exchange RTT: 15-sample TCP+TLS connect sweep (`TCP_NODELAY=1`, pinned to isolated core 2) + 10-sample warm keep-alive HTTPS origin RTT sweep across 18 venues.
- **Sample Size (N):** `cyclictest` 50,000 wakeups per isolated core (cores 1–3, 10 s @ 200 µs); exchange RTT 15 TCP+TLS connects + 10 warm HTTPS origin requests per venue × 18 venues (270 + 180 samples); single host, single session.
- **Finding — Host Tuning & Kernel Wakeup Latency:**
  - **UTC Clock:** Nitro hardware PTP `/dev/ptp0` (`PHC0`, Stratum 1) locked at **15–76 ns** system offset (`RMS offset: 116–282 ns`, `Root dispersion: 1.24 µs`, `clocksource=tsc`).
  - **CPU Isolation & IRQs:** `isolated=1-3`, `nohz_full=1-3`, `rcu_nocbs=1-3`, `irqaffinity=0`; all 5 ENA MSI-X IRQs (`ena-mgmnt` + `enp39s0-Tx-Rx-0..3`) pinned strictly to CPU 0 (`0` interrupts on cores 1–3).
  - **ENA Quirk Discovered:** Running `ethtool -G` (ring resize `rx 4096 tx 1024`) **after** `ethtool -C` resets the ENA interface and silently re-enables `Adaptive RX: on`. Fixed in `infra/aws/tune_linux.sh` to apply `-G` -> `-C` -> IRQ `smp_affinity`, verified live as `Adaptive RX: off`, `rx-usecs: 0`, `tx-usecs: 0`, `TX Push: on`.
  - **Idempotency Quirk Discovered:** Re-running `tune_linux.sh` inside an isolated host returned `nproc=1` (shell affinity mask = core 0); fixed to `nproc --all`.
  - **`cyclictest` (50,000 samples/core @ 200 µs interval):** Isolated cores 1–3 averaged **4–5 µs** (`Min 2–3 µs`, single Nitro hypervisor tail spikes `301–435 µs` under synchronized `-d 0` wakeups; staggered run saw `Max 10 µs` on core 2 and `Max 16 µs` on core 3). Housekeeping core 0 averaged **5 µs** (`Max 28 µs` while idle).
- **Finding — Live Tokyo (`ap-northeast-1a` / `apne1-az4`) RTT Matrix:**

  | Venue | WS TCP min | WS TCP p50 | WS TLS p50 | Warm Origin Min | Warm Origin p50 | Origin Notes |
  |---|---:|---:|---:|---:|---:|---|
  | **Binance Futures** | **0.29 ms** | **0.36 ms** | 2.24 ms | **1.68 ms** | **2.17 ms** | Same AZ (`apne1-az4`), `fapi.binance.com` HTTP 200 |
  | **Binance Spot** | **0.20 ms** | **0.23 ms** | 2.17 ms | **2.97 ms** | **3.28 ms** | Same AZ (`apne1-az4`), `api.binance.com` HTTP 200 |
  | **Paradex** | **0.21 ms** | **0.27 ms** | 6.26 ms | **3.60 ms** | **4.15 ms** | Tokyo origin/GA confirmed (`/v1/system/time` HTTP 200) |
  | **Gate.io Futures** | 1.21 ms | 1.25 ms | 5.56 ms | **5.02 ms** | **5.72 ms** | Tokyo cross-AZ (`api.gateio.ws` HTTP 200; p95 31.7 ms) |
  | **Bybit Linear** | **0.20 ms** | **0.24 ms** | 2.96 ms | **5.90 ms** | **7.33 ms** | Tokyo API origin (`api.bybit.com` HTTP 200 — refutes prior SG-only assumption) |
  | **Backpack** | 1.29 ms | 1.38 ms | 4.26 ms | **6.16 ms** | **7.96 ms** | Tokyo cross-AZ (`api.backpack.exchange` HTTP 200) |
  | **HTX Swap** | 1.35 ms | 1.77 ms | 6.24 ms | 9.83 ms | 12.02 ms | Tokyo/near-Tokyo (`api.hbdm.com` HTTP 200) |
  | **KuCoin Futures** | 1.68 ms | 1.79 ms | 5.57 ms | 12.31 ms | 13.03 ms | Tokyo (`api-futures.kucoin.com` HTTP 200) |
  | **Bitget** | 1.21 ms | 1.74 ms | 5.72 ms | 11.68 ms | 14.69 ms | Tokyo (`api.bitget.com` HTTP 200) |
  | **dYdX v4 Indexer** | 1.43 ms | 1.91 ms | 7.62 ms | 13.29 ms | 15.09 ms | APAC/Tokyo indexer (`indexer.dydx.trade` HTTP 200) |
  | **Hyperliquid** | 1.07 ms | 1.59 ms | 6.12 ms | 14.63 ms | 15.60 ms | Tokyo (`POST /info meta` HTTP 200) |
  | **OKX** | 1.44 ms | 2.14 ms | 7.58 ms | 15.03 ms* | 17.37 ms* | `*` HTTP 429 burst throttle on `/api/v5/public/time` (CF NRT edge) |
  | **MEXC** | 1.55 ms | 1.97 ms | 8.88 ms | 25.51 ms | 30.49 ms | `contract.mexc.com` HTTP 200 |
  | **BingX** | 1.08 ms | 1.43 ms | 5.44 ms | 77.73 ms | 80.85 ms | Singapore origin (`open-api.bingx.com` HTTP 200) |
  | **Coinbase** | 1.23 ms | 1.91 ms | 7.41 ms | 167.00 ms | 181.53 ms | US East origin (`api.exchange.coinbase.com` HTTP 200) |
  | **Deribit** | 1.39 ms | 1.81 ms | 7.24 ms | 227.03 ms | 233.70 ms | London LD4 origin (`www.deribit.com` HTTP 200) |
  | **Kraken Futures** | 1.41 ms | 1.96 ms | 8.07 ms | 261.83 ms | 316.29 ms | London origin (`futures.kraken.com` HTTP 200) |
  | **Lighter** | 1.08 ms | 1.70 ms | 5.46 ms | *(edge 403)* | *(edge 403)* | CloudFront WAF returned HTTP 403 at 2.75 ms — measure origin via WS ping instead |

- **Implication:** `ap-northeast-1a` (`apne1-az4`) puts us in the **same AWS AZ as Binance Spot & Futures (`0.20–0.36 ms` TCP)** and within **4–16 ms warm origin RTT of 12 of our 18 venues** (including Bybit at 5.9 ms and Paradex at 3.6 ms, both much closer to Tokyo than previously assumed from Sydney probes). Remaining work: measure Lighter's true origin RTT via live WS subscription/ping rather than REST.

### M-011: Live Tokyo Per-IP Hidden Endpoint Wins & Same-IP WebSocket Load-Balancer Shard Lottery
- **Status:** `MEASURED`
- **Date (UTC):** 2026-12-09
- **Git SHA:** `74db8df`
- **Command / Probe:**
  - `./scripts/run_tokyo_probe.sh endpoints --instance-id i-01c6e07671a8d4668 --profile personal --region ap-northeast-1 --cpu 2 --post -- --venues all --samples 5 --aws-ranges download`
  - `./scripts/run_tokyo_probe.sh ws-race --instance-id i-01c6e07671a8d4668 --profile personal --region ap-northeast-1 --cpu 2 --post -- --venue binance-futures --symbols BTC-USDT --fanout-ips --conns-per-endpoint 2 --seconds 15`
- **Dataset / Vantage:** Live Tokyo `c7a.xlarge` (`ap-northeast-1a` / `apne1-az4`), isolated core 2, PTP `/dev/ptp0` locked. Artifacts: `experiments/probes/20261209T115138Z-endpoints.json` and `20261209T120538Z-ws-race.json`.
- **Sample Size (N):** 284 resolved IPs × 5 samples across 18 venues + alternates; 16 simultaneous Binance Futures WS contenders (8 IPs × 2 conns), `12,925` contested `BTC-USDT` frames (`0` uncontested) over 15s.
- **Finding:**
  - **Alternate/hidden endpoint wins from `apne1-az4`:**
    - Gate.io `fx-api.gateio.ws` (`52.69.217.12`, `ap-northeast-1`): **0.35 ms TCP / 0.65 ms warm TTFB** vs `api.gateio.ws` at **1.90 ms TCP / 14.34 ms warm TTFB** (**22× faster**).
    - Gate.io `ws.gateio.ws` (`54.92.117.155`, `ap-northeast-1`): **0.36 ms TCP / 2.02 ms WS upgrade** (same AZ).
    - Binance Spot `ws-api.binance.com` (`13.192.145.160`, `ap-northeast-1`): **0.20 ms TCP / 0.93 ms warm TTFB / 1.68 ms WS upgrade**.
    - Hyperliquid `api.hyperliquid.xyz` (`99.86.195.44`, `NRT57-P7`): **1.37–1.67 ms TCP / 3.34 ms warm TTFB / 5.29 ms WS upgrade**.
    - HTX `api-aws.huobi.pro` (`54.230.175.92`, `NRT57-P9`): **5.99 ms warm TTFB** (`HTTP 200`) vs `api.hbdm.com` **16.30 ms** (~2.7× faster).
    - Lighter `mainnet.zklighter.elliot.ai` (`18.65.207.83`, `NRT57-P3`): **1.88 ms TCP / 13.14 ms warm TTFB / 14.36 ms WS upgrade** (confirms APAC/Tokyo origin, refuting prior EU/US guess).
  - **Same-IP backend LB shard lottery on `fstream.binance.com` (`N=12,925` contested frames):**
    - On the **exact same IP (`57.182.107.41`)**, `#0` won **27.9% (3,608 wins, 147 µs lag p50)** while `#1` won **0.7% (91 wins, 274 µs lag p50)** — a **40× win-rate gap** from backend LB routing alone.
    - Across all 16 contenders, win rates spanned **27.9% (`147 µs` lag p50)** down to **0.6% (`296 µs` lag p50)**.
- **Implication:** Static 2-connection racing is vulnerable to landing on slow backend LB shards; `MultiConnRacer` should add **adaptive slow-shard churn** (periodically reconnecting the lowest-win-rate loser while pinning proven winners) and allow explicit alternate-host/IP pools per venue.

### M-012: Live Tokyo 17-Venue Recorder Telemetry & 50-Venue Long-Tail Direct Colo Probe
- **Status:** `MEASURED`
- **Date (UTC):** 2026-12-09
- **Git SHA:** `ec6f350`
- **Command / Probe:**
  - Enabled `mm-recorder.service` (`MM_VENUES=all`, `BTC/ETH/SOL/DOGE/XRP/SUI`, `--conns 2`, isolated core 1, live Cloudflare telemetry every 10s) and queried `GET /api/overview`.
  - Probed 100 primary WS + REST URLs from `config/long_tail_candidates.yaml` on isolated core 2 (`mm probe endpoints --candidates ... --samples 3 --timeout-ms 2500 --concurrency 24 --aws-ranges download --json`), artifact `experiments/probes/tokyo-long-tail-50.json`.
- **Dataset / Vantage:** Live Tokyo `c7a.xlarge` (`ap-northeast-1a` / `apne1-az4`), PTP `/dev/ptp0` locked.
- **Sample Size (N):** >1.1M accepted events across 17 live venues in initial ~2 min capture (0 parse errors); 178 endpoints (100 long-tail + built-in) × 3 samples/stage/IP.
- **Finding:**
  - **Live Tokyo Recorder Telemetry (`17/18` venues active, `0` parse errors; `dydx-v4` returned `426 Upgrade Required` on `wss://indexer.dydx.trade/v4/ws` from Tokyo AWS):**
    - Parse p50: `0.4 µs` (Binance Futures, Paradex SBE), `0.6 µs` (Binance Spot), `0.8 µs` (OKX, Kraken), `1.0 µs` (Gate, Backpack).
    - One-way exchange-to-wire lag p50 (vs PTP): Binance Futures `1.7 ms`, Binance Spot `1.7 ms`, Backpack `2.4 ms`, KuCoin `3.1 ms`, HTX `5.2 ms`, Bybit `5.5 ms`, OKX `6.1 ms`, Bitget `10.0 ms`, Lighter `16.1 ms`.
    - 2-way WS connection racing p95 savings: Binance Futures `0.61 ms`, Bybit/OKX/KuCoin/Backpack `3.2–9.6 ms`, HTX/Bitget/Paradex `40–60 ms`, Lighter/BingX/Hyperliquid/Gate/MEXC `95–972 ms`.
  - **Same-AZ (`apne1-az4`) & Tokyo-metro long-tail venues confirmed live from Tokyo:**
    - **Aevo** (`ws.aevo.xyz` / `api.aevo.xyz`, `ap-northeast-1`): **0.28 ms TCP / 1.27 ms warm TTFB / 1.30 ms WS upgrade** (same AZ!).
    - **Ethereal** (`ws.ethereal.trade` / `api.ethereal.trade`, `ap-northeast-1`): **0.30–0.66 ms TCP / 1.38 ms warm TTFB** (same AZ!).
    - **Extended / x10** (`api.starknet.extended.exchange`, `ap-northeast-1`): **0.41–0.54 ms TCP / 1.65–2.41 ms warm TTFB / 3.37 ms WS upgrade** (same AZ!).
    - **Pacifica** (`ws.pacifica.fi` / `api.pacifica.fi`): **1.46–1.64 ms TCP / 2.55–3.13 ms warm TTFB / 3.99 ms WS upgrade** (Tokyo origin).
    - **bitFlyer** (`ws.lightstream.bitflyer.com`): **2.99 ms TCP / 7.55 ms WS upgrade**; **WOO X** (`api.woox.io` HTTP 200): **2.28 ms TCP / 9.02 ms warm TTFB**; **Orderly** (`api-evm.orderly.org` HTTP 200): **2.84 ms TCP / 9.45 ms warm TTFB**; **GRVT** (`market-data.grvt.io`): **10.0 ms warm TTFB**; **CoinEx** (`socket.coinex.com` HTTP 200): **8.76 ms / 13.6 ms WS**; **Poloniex** (`ws.poloniex.com` 101): **14.6 ms WS**.
    - *(Note: `vapi.phemex.com`, `api.exchange.bullish.com`, `gateway.prod.nado.xyz`, `dapi.api.sui-prod.bluefin.io` returned HTTP 403 at `NRT` CDN WAF edge — origin RTT unmeasured.)*
- **Implication:** **Aevo, Ethereal, Extended/x10, and Pacifica** sit in our exact Tokyo AZ/metro (`0.28–3.99 ms`) right beside Binance Spot/Futures (`1.7 ms` one-way lag), making them the highest-leverage next long-tail adapters; fix `dydx-v4`'s `426` WS handshake header/path in `crates/ingest/src/venues/dydx_v4.rs`.

### M-013: First Live Tokyo Offline Research Sweeps (30m Majors + 15m Long-Tail Alts, 29.6M Events)
- **Status:** `MEASURED`
- **Date (UTC):** 2026-12-09
- **Git SHA:** `f44ad24`
- **Command / Probe:**
  - Pulled two live Tokyo `c7a.xlarge` (`ap-northeast-1a`) multi-venue captures: `recordings/tokyo-20261209-run2` (`20` contiguous finalized segments `000010–000029`, `367 MB`, `14,767,899` events, `30.05 min`, 17 venues, 6 majors) and `recordings/tokyo-alts-15m` (`tokyo_alts_15m_20261209T124216Z`, `20` segments from `000000`, `343 MB`, `14,802,458` events, `15.0 min`, 17 venues, 12 symbols incl. `TRUMP`, `ZETA`, `ZEC`, `WLD`, `FET`, `APE`, `ADA`, `LTC`).
  - Swept `mm lead-lag`, `mm profile`, `mm zoom --anomalies`, `mm signal-mine --horizons-ms 100,250,500,1000,2000,5000`, and `scripts/run_research_cycle.sh` (`7` logged ledger runs in `experiments/ledger.jsonl`).
- **Sample Size (N):** `29,570,357` live Tokyo events across 2 captures (`47` valid major pairs + `37` valid alt pairs in `signal-mine`; `7` full `replay --stress` ledger runs).
- **Finding:**
  - **2-Conn LB-Shard Lottery Confirmed Across All 17 Live Venues (`30m` capture):** `BybitLinear` `92.4% / 7.6%`, `Deribit` `91.8% / 8.2%`, `Hyperliquid` `86.0% / 14.0%`, `KrakenFutures` `81.7% / 18.3%`, `Backpack` `77.9% / 22.1%`, `BinanceSpot` `71.4% / 28.6%`, `BitgetFutures` `70.1% / 29.9%`, `BinanceFutures` `68.5% / 31.5%`, `Lighter` `63.9% / 36.1%`.
  - **Majors vs. Long-Tail Alts Edge Gap (Unconditional `signal-mine` OOS):**
    - On top-6 majors (`47` pairs), cross-venue predictability is strong (`Hyperliquid` `StkIC +0.73–0.78`, `BingX` `+0.61–0.88`, `MEXC` `+0.47–0.78`, `Lighter` `+0.22–0.55` with `+0.06–0.21` stacking lift), but unconditional gross edge is only `+0.08–0.97 bps`; every unconditional taker edge is negative (`-0.38` to `-14.94 bps`), and all 3 logged major `replay --stress` runs (`lighter BTC`, `mexc SOL`, `lighter SOL`) returned `REJECT` (though `mexc SOL` `+$3.07` and `lighter SOL` `+$1.47` were positive before the stress haircut).
    - On wide-spread long-tail alts (`37` valid pairs, `15m`), unconditional gross edge jumps **5–15×**: `hyperliquid ZETA-USDT` (`1000ms`, `StkIC +0.754`, **`+9.44 bps` gross / `+6.44 bps` MkrUB**, `16.07 bps` spread), `bingx ZETA-USDT` (`500ms`, `StkIC +0.785`, **`+7.10 bps` gross / `+3.10 bps` MkrUB**), `mexc ZETA-USDT` (`500ms`, `StkIC +0.689`, **`+4.59 bps` gross / `+4.59 bps` MkrUB**), `bingx APE-USDT` (`5000ms`, `StkIC +0.591`, **`+5.36 bps` gross / `+1.36 bps` MkrUB**).
    - **Exploratory Stress-Replay Results (`15m` alt capture — NOT promotion-grade, needs multi-day holdout):** `hyperliquid TRUMP-USDT` (`01a25b3c`, `N=26` trades, `StkIC +0.757`, `3.99 bps` spread) achieved `PromotionVerdict::Pass` (`+11.27 bps/trade` baseline, `+1.77 bps/trade` stressed; `+$2.09` base / `+$1.82` 2× fee / `+$2.67` +50ms / `+$2.44` combined). `lighter ZEC-USDT` (`+$2.95` base / `-$0.13` +50ms), `mexc ZETA-USDT` (`+$1.69` base / `-$0.36` +50ms), and `bingx ZETA-USDT` (`+$6.15` base / `+$4.97` 2× fee / `+$2.58` +50ms / `+$1.72` combined) were baseline-positive but `REJECT`ed under the combined stress gate.
  - **Three Concrete Pipeline / Recording Defects Surfaced:**
    1. **Kraken bloat:** `kraken-futures` alone generated `5,033,747` events (**34.1%** of the entire 17-venue 30m recording, more than `binance-futures` at `3.85M`).
    2. **`lead_lag.rs` silent truncation:** `max_samples_per_venue: 500_000` silently stops recording high-frequency venues after ~11 min (`BinanceFutures` BTC `36.2%` and ETH `49.7%` coverage despite `0` stalls and `1.75M` events).
    3. **Segment-rotation snapshot gap:** `mm record` does not emit synthetic `BookSnapshot`s on segment rotation, producing `2,592,569` `unseeded_book_deltas` and `~35%` Lighter coverage when analyzing mid-run slices (`000010–000029`) without segment `000000`.
    4. **Paradex tape reality:** Live SBE spreads on Paradex are genuinely wide (`7–24 bps` on BTC, `11 bps` on ETH, `90–1492 bps` on SOL/DOGE/SUI) with very thin prints (`143` trades across 6 symbols in 30 min).
- **Implication:** Shift continuous Tokyo recording + research priority toward wide-spread AU-tradable long-tail altcoins (not tight majors), prune/throttle Kraken full-depth bloat before R2 shipping, fix `lead_lag.rs`'s `500k` raw-tick cap (downsample onto grid), and emit periodic/rotation `BookSnapshot`s in `mm record`.

### M-014: Aevo, Extended & Ethereal Public WS Wire Schemas (Read-Only Live Capture)
- **Status:** `MEASURED`
- **Date (UTC):** 2026-12-09 (14:26Z–14:47Z)
- **Git SHA:** `45f8430` (adapters land in the commit that adds this entry)
- **Command / Probe:** read-only Node 26 `WebSocket` capture script + `curl` upgrade checks
  (`~/Documents/rust_crypto_mm_probes/ws_schema_2026-12-10/`), then the 2-socket racer suite
  `cargo test -p mm-ingest --test dex_and_global_venues live_tokyo_perp_dex_venues -- --ignored`.
- **Dataset / Vantage:** Sydney macOS host (not Tokyo; latencies here are not colo numbers). BTC/ETH/SOL perps.
- **Sample Size (N):** Aevo 2,204 frames / 120 s + 2-socket 314/195-frame comparison + 15 trades; Extended 2,402 BBO
  frames / 90 s + 410 trades + 2-socket 70/30-frame comparison + 630 full-book frames; racer suite 20 s × 2 sockets.
- **Finding:**
  - **Extended's ALB rejects WS upgrades without `User-Agent` (`HTTP 403`, `awselb/2.0`)** and accepts them with one
    (`101`). With the header removed from `crates/ingest/src/ws.rs`, the live suite got **0** Extended events; with it,
    **1,993 accepted (1,757 BBO, 236 trades), 0 parse errors**.
  - **Extended top-level `seq` is per connection** (same `ts`+payload = `seq` 35 on one socket, `seq` 1 on the other);
    `(ts, payload)` matched on 30/30 shared frames. Every (re)connect replays the last 50 trades first.
  - **Extended `S` and Aevo `side` are the taker side** (401/410 and 15/15 prints at the prior touch on that side).
  - **Aevo `book-ticker` timestamps are identical across sockets** (193/193 shared updates), so hash dedup is exact;
    timestamps are 19-digit **ns** strings. A subscribe batch containing one unknown channel is rejected whole
    (`CHANNEL_NOT_FOUND`); unthrottled `orderbook:`/`ticker:` do not exist.
  - **Ethereal endpoints all return `HTTP 503`** (`R-008`); the product continues as Meridian
    (`wss://ws.meridian.xyz/v1/stream`, AWS `ap-northeast-1`, live schema in `docs/venue_ws_specs.md` §3.4).
  - Racer suite from Sydney: Aevo 620 accepted (611 BBO, 9 trades), Extended 1,993 accepted; both **0 parse errors**,
    ~50% duplicates dropped (2 sockets), parse p50 42.5 µs / 34.3 µs (debug test build).
- **Implication:** `aevo` and `extended` are wired as live long-tail venues (`VenueId` 18/19). Re-measure exchange-to-wire
  lag and race savings from the Tokyo node before ranking them. Meridian needs a book-snapshot design decision before an
  adapter (no BBO stream; `L2Book` every ~200–300 ms, `Ticker` ~1/s).

### M-015: dYdX `426` Is a Per-POP `permessage-deflate` Gate; Bybit `orderbook.1` Is Snapshot-Only; `bytick` Mirrors `bybit`; `ws.gateio.ws` Has No Futures
- **Status:** `MEASURED`
- **Date (UTC):** 2026-12-09
- **Git SHA:** `1d2a889` (probes + live `mm ingest` runs on `t3/adaptive-shard-churn-bybit-dydx`)
- **Command / Probe:**
  - Tokyo host `i-01c6e07671a8d4668` via read-only SSM `curl --http1.1` WS upgrades to `https://indexer.dydx.trade/v4/ws` with and without `Sec-WebSocket-Extensions: permessage-deflate`, plus `GET /v4/height` for geo headers; the same `curl`s from Sydney.
  - Node read-only WS probes from Sydney: Bybit `orderbook.1` frame-type census (45 s × 2 hosts × 6 symbols; 240 s × 18 symbols incl. illiquid), concurrent `stream.bybit.com` vs `stream.bytick.com` seq/payload diff (20 s), Gate `futures.book_ticker`/`futures.trades` subscribe on `fx-ws.gateio.ws` and three `ws.gateio.ws` paths.
  - `mm ingest --venues bybit-linear,dydx-v4,binance-futures,gate-futures --conns 2 --seconds 25` from Sydney with deflate support and Bybit alternate-host racing.
- **Dataset / Vantage:** Tokyo `c7a.xlarge` (`apne1-az4`, Cloudflare `NRT`); Sydney Mac (Cloudflare `SYD`).
- **Sample Size (N):** dYdX: 2 upgrades per vantage. Bybit: 105,511 `orderbook.1` frames; 3,887 shared seqs + 3,669 shared trades across hosts. Gate: 4 endpoints.
- **Finding:**
  - **dYdX:** From Tokyo (`CF-RAY …-NRT`), an upgrade without the extension gets `HTTP/1.1 426 Upgrade Required` (`Content-Length: 401`, `Server: cloudflare`) with body `"This WebSocket endpoint requires permessage-deflate compression. Enable it in your WebSocket client and reconnect: …"`; the same upgrade offering `permessage-deflate` gets `101` with `Sec-WebSocket-Extensions: permessage-deflate; client_no_context_takeover`. REST geo headers: `geo-origin-country: JP`, `geo-origin-status: ok` (not a geo block). From Sydney (`SYD`) both upgrades get `101`. With deflate offered and inflated client-side, `mm ingest` streamed `dydx-v4` with `0` parse errors (13,665 events / 25 s), and Cloudflare accepted the offer on both sockets.
  - **Bybit `orderbook.1` (linear):** 100% of 105,511 frames were `type: "snapshot"` with both sides; `0` deltas, `0` one-sided frames, `0` zero-size levels. 13 of 85,591 frames repeated a `seq` (the documented 3 s no-change re-push).
  - **`stream.bytick.com`:** byte-identical feed to `stream.bybit.com`: `0` payload mismatches over 3,887 shared `orderbook.1` seqs, identical trade sets; first arrival from Sydney split 1,977 (`bybit`) / 1,910 (`bytick`). Live 2-host racing: `0` parse errors, 46.6% dedup ratio.
  - **Gate:** `fx-ws.gateio.ws/v4/ws/usdt` serves `futures.book_ticker` + `futures.trades`; `ws.gateio.ws` (`/v4/ws/usdt`, `/v4/ws/futures/usdt`, `/v4/`) answers every subscribe with legacy JSON-RPC `{"error":{"code":2,"message":"Unknown method "}}` — it is not a futures endpoint.
- **Implication:** `DydxV4Adapter` opts into `requires_permessage_deflate` (receive-side RFC 7692 inflate in `crates/ingest/src/ws_deflate.rs`). `BybitLinearAdapter` races `stream.bytick.com` on odd connections. Gate keeps `fx-ws.gateio.ws` only. The Bybit one-sided-delta carry-forward is defensive today (no deltas observed). Whether `bytick` wins more often from Tokyo remains unmeasured there.

### M-016: Hyperliquid `api-ui` Wins the WS Race and Holds Flat Pings; `api2` Has Tail Spikes
- **Status:** `MEASURED`
- **Date (UTC):** 2026-12-09
- **Git SHA:** `53ce853` (Squad 2 WS race data), `86eb1e9` (Wave 2A host stability data)
- **Command / Probe:**
  - Squad 2 race: `mm probe ws-race --venue hyperliquid --symbols BTC-USDT --fanout-ips --conns-per-endpoint 2 --alt-hosts api-ui.hyperliquid.xyz --seconds 15` ([`tokyo_ws_race_hyperliquid.json`](../research/cex/raw/squad2/tokyo_ws_race_hyperliquid.json)).
  - Wave 2A host stability: concurrent 1 Hz WS `{"method":"ping"}` + keep-alive HTTP `POST /info` against `api`, `api-ui` and `api2` for 30 s on a `--cpu 2` Tokyo host ([`tokyo_core2_grvt_hl.json`](../research/cex/raw/wave2/tokyo_core2_grvt_hl.json); write-up in `research/cex/wave2_adversarial_verify.md` §2C).
- **Dataset / Vantage:** Tokyo `apne1-az4` (`tokyo-apne1a-c7a` for the race, `tokyo-apne1-az4-cpu2` for the stability run). All three hosts are separate CloudFront distributions in front of `nginx/1.30.6` (`api` `NRT57-P7`, `api-ui` `NRT20-P9`, `api2` `NRT12-P8`).
- **Sample Size (N):** Race: 374 contested BTC keys over 15 s, 8 sockets per host. Stability: 30 WS pings + 30 HTTP `/info` per host.
- **Finding:**
  - **WS race:** `api-ui` delivered first on 262 / 374 contested keys (70.1%), `api` on 112 (29.9%).
  - **WS ping RTT (min / p50 / p95 / max):** `api-ui` 2.35 / 2.55 / 5.90 / 7.32 ms; `api` 3.43 / 4.21 / 14.61 / 30.40 ms; `api2` 2.47 / 6.25 / 143.38 / 209.22 ms (its top four pings were 82.8, 100.2, 143.4 and 209.2 ms). 0 WS errors on any host.
  - **HTTP `/info` RTT (p50 / p95 / max):** `api-ui` 26.17 / 72.74 / 125.55 ms; `api` 23.09 / 64.99 / 128.72 ms; `api2` 27.83 / 85.10 / 94.39 ms. All 30 / 30 `200` on each host, so REST alone does not separate the hosts in this sample.
  - This refutes Squad 2's pick of `api2` as the spike-free host, which rested on a handful of `/exchange` timings.
- **Implication:** The ingest `HyperliquidAdapter` dials `api-ui` with `api` as its raced alternate host, and `LiveHyperliquidConfig` defaults to `https://api-ui.hyperliquid.xyz/{exchange,info}`. `api2` is not raced or used for orders. Both samples are small (one symbol, 15–30 s); re-measure `/exchange` latency per host with live ALO submits before treating the REST choice as settled.

### M-017: HyperEVM Liquidations Are Contested but Cheap to Win; HyperLend Keeps 10% of the Bonus; Pools Are Algebra Integral
- **Status:** `MEASURED`
- **Date (UTC):** 2026-12-09 (Wave 2 RPC audit) and 2026-12-10 (Track 3 fork tests)
- **Git SHA:** `a87e91b` (Wave 2 audit), `337cd53` (fork tests + borrower indexer), `6a613f7` (re-run, runbook)
- **Command / Probe:**
  - Read-only `eth_call` / `eth_getLogs` / `eth_getCode` over 350,000 HyperEVM blocks via `rpc.purroofgroup.com` (`research/defi/scripts/wave2/`, raw `research/defi/raw/wave2/verify_01_hyperevm_monad_liqs.json`).
  - `forge test -vv --fork-url https://rpc.purroofgroup.com` on `contracts/FlashLiquidator.sol` against live HyperEVM state ([`docs/defi_runbook.md`](../docs/defi_runbook.md) §3.5, §5.3).
- **Dataset / Vantage:** HyperEVM mainnet (chain `999`) and Monad (`143`) public RPCs from Sydney; forked latest HyperEVM block.
- **Sample Size (N):** 17 HyperLend `LiquidationCall` + 19 Morpho `Liquidate` events (97.2 h); 13 fork tests; 60-day Morpho `>$500` forensics in the runbook (36 bots).
- **Finding:**
  - Contested, not empty: 7 HyperLend executor contracts in 4 days; 60d Morpho `>$500` liquidations had 36 unique bots, top-1 share 11.1%, HHI 0.049.
  - Gas is cheap on real tickets: winners paid 0.44%–6.70% of the bonus on the 6 liquidations `>$500` (16–240 gwei), but 71%–102% of the bonus on two `<$150` dust fills. Every winning HyperLend tx used 512k–1.64M gas (HyperEVM small block caps at 2M).
  - HyperLend: `FLASHLOAN_PREMIUM_TOTAL = 4 bps`, and the reserve's `getConfiguration` liquidation protocol fee takes 10% of the bonus (fork-matched to Aave math ±1 wei).
  - Morpho: a flash loan sized to debt + 25 bps reverts once an idle market accrues more (120 idle days ≈ 135 bps); repaying the exact amount inside `onMorphoLiquidate` passes. Collateral-capped positions need seize-by-assets; share mode reverts.
  - HyperEVM Algebra pools are Algebra Integral: `globalState()` returns 6 words; the 7-word v1 ABI cannot decode them.
  - `rpc.hyperliquid.xyz/evm` throttles `eth_getLogs` with `-32005` and caps ranges at 1,000 blocks; `rpc.monad.xyz` rejects `eth_getLogs` ranges `>= 500` blocks (`-32602`).
  - Fork tx gas: Morpho 3-hop 668k–710k, capped 686k, HyperLend 621k (re-run 2026-12-10); startup discovery found 34 hot/warm borrowers.
- **Implication:** Keep the `>$500` dust floor and the gas cap tied to expected profit; size HyperLend net of the 10% protocol fee; repay Morpho inside its callback; decode Algebra Integral only; scan logs via `rpc.purroofgroup.com` in chunks. Edge is execution speed plus a clean unwind, not an empty field (`H-012`).

### M-018: Hyperliquid HIP-3 Cross-DEX Shadow (27 Pairs): Taker Basis Needs the Growth-Mode Fee, Funding Carry Survives a 5× Higher Fee; AU Access Is HTTP 200 With Zero KYC
- **Status:** `MEASURED`
- **Date (UTC):** 2026-12-09 (23:04Z–23:28Z capture; Wave 2A fee census 15:02Z)
- **Git SHA:** `53c94fb` (Track 1 capture), `86eb1e9` (Wave 2A census)
- **Command / Probe:** `research/defi/shadow_eval/scripts/capture_hip3_shadow.py` + `analyze_shadow_eval.py` (`metaAndAssetCtxs`, `l2Book`, `fundingHistory`, `userFees`); Wave 2A `research/cex/scripts/wave2/primary_docs_and_fees.py` (fee formula + per-asset `growthMode` census).
- **Dataset / Vantage:** Sydney AU (`cloudflare trace loc=AU, colo=SYD`); raw `research/defi/shadow_eval/raw/hip3_shadow_snaps.jsonl`, `research/cex/raw/wave2/primary_docs_and_fees.json`.
- **Sample Size (N):** 85 snapshots over 24.5 min (63 clean), 27 qualifying pairs of 40 overlaps (31–65 snapshots each); 223 assets in the fee census.
- **Finding:**
  - Tier-0 core `userFees` is `4.5 bps` taker / `1.5 bps` maker. The shadow eval's "Scenario A" charged these unscaled core rates (`18 bps` taker-taker round trip); that is a stress case, not a HIP-3 rate: by the fee formula below, the 27 growth-mode pairs pay `0.9 / 0.3 bps` and a pair without growth mode `9.0 / 3.0 bps` (`36 bps` round trip).
  - At `18 bps`, taker-taker basis was profitable on 0% of snapshots on 26/27 pairs (1.6% on `MU`), while funding carry on the 100%-persistence pairs (`ANT/ANTH` 50.5%, `EWY` 25.6%, `NBIS` 24.6%, `NVDA` 22.7%, `MU` 21.7% 24h APR) broke even in 1.3–3.0 days (`CRCL`, 92% persistence, 3.3 days).
  - At the documented growth-mode rate (`0.9 / 0.3 bps`, unverified, `A-009`), taker-taker crosses clear fees on 25%–59% of snapshots on `MU`, `EWY`, `NBIS`, `NVDA` and `SNDK`, but on 0% of `io:DRAM` and 12.5% of `io:AAPL` snapshots; conditioned edge keeps 50%–61% after +15–60 s. Thin `para` books refresh BBO on only 22%–30% of 13 s snapshots.
  - Of 40 overlaps, 11 fail a `<= 50 bps` oracle-parity or `growthMode` gate at startup (for example `xyz:ANT` vs `io:ANTH` is a 17.6× price-scale mismatch) and 2 (`RDDT`, `SKHX`) never reached `<= 15 bps` parity, leaving 27.
  - Fee formula from Hyperliquid's `feeRates()` source: `deployerFeeScale = 1.0` doubles base rates, `growthMode` multiplies by `0.1`. 191/223 assets are `growthMode = "enabled"`; 32 (including `xyz:GOLD`, `xyz:MSTR`, `para:DRV`) are not and pay `3.0 / 9.0 bps`.
  - `api.hyperliquid.xyz/info`, `app.hyperliquid.xyz` and `trade.xyz` return `HTTP 200` from an AU IP; core and the `xyz`/`io`/`para` DEXs need no KYC and expose no allowlist. Australia is not named in either restricted-territory list (ASIC licensing caveat in `docs/defi_runbook.md` §5.1).
- **Implication:** Funding carry clears even the `18 bps` stress fee; active taker basis needs the growth-mode rate, so enable it only after a `$10` live fill proves that rate. A pair that loses growth mode pays `36 bps` round trip and roughly doubles carry break-even. Gate every pair on per-asset `growthMode`, `deployerFeeScale <= 1.0` and oracle parity (`H-011`).

### M-019: deBridge DLN EVM Orders Are 99.07% Exclusive (`allowedTakerDst`); Permissionless Flow Is ~1.9 Orders/Day
- **Status:** `MEASURED`
- **Date (UTC):** 2026-12-09 (10:11Z–23:28Z)
- **Git SHA:** `53c94fb`
- **Command / Probe:** `research/defi/shadow_eval/scripts/capture_dln_shadow.py` (`stats-api.dln.trade` `filteredList` + `/api/Orders/{oid}`), `fetch_dln_onchain_fees.py` (`deBridgeGate.globalFixedNativeFee()`, `maxOrderCountPerBatchEvmUnlock()`), `enrich_dln_baseline_candles.py`; one unsigned `dln/order/create-tx` call.
- **Dataset / Vantage:** Sydney AU; 6 EVM chains (Arbitrum, Base, BSC, Polygon, Avalanche, HyperEVM); raw `research/defi/shadow_eval/raw/dln_*.json*`.
- **Sample Size (N):** 107 EVM→EVM orders over 12.81 h, all detail-fetched; 87 canonical-token orders priced at their creation minute.
- **Finding:**
  - 106/107 (99.07%) orders set a non-empty top-level `allowedTakerDst` (90.65% to EIP-7702 account `0x555ce236…`); `DlnDestination` reverts `Unauthorized()` for any other filler. Confirmed three ways: the API records, a Base `CreatedOrder` log encoding `0x555ce236…`, and `create-tx` injecting it when no taker is given.
  - The earlier "permissionless" reading came from `orderStruct.allowedTakerDst`, a path that is always `None`.
  - Cross-asset margins are real (`+46.5` to `+111.8 bps` gross), but the single permissionless order in 12.81 h was `$312` (`+$2.16` net). Fill latency p50 3.0 s, p95 7.7 s.
- **Implication:** Permissionless DLN filling is worth `$0–$15/mo` (`R-009`); `mm defi run --strategy dln_evm_filler` stays refused. Read an API field at the nesting the live payload uses, and check it against a receipt.

### M-020: Wave 2A Long-Tail CLOB Live Census: Lighter Tails Split, GRVT Is Tokyo, Extended Tails Dried Up, CoinJar Stable Pairs Have Flow
- **Status:** `MEASURED`
- **Date (UTC):** 2026-12-09 (14:55Z–15:08Z)
- **Git SHA:** `86eb1e9`
- **Command / Probe:** `research/cex/scripts/wave2/probe_live_pockets_1_to_4.py`, `tokyo_core2_probe.py` (Tokyo core 2), `fetch_primary_tos_and_fees.py`; raw `research/cex/raw/wave2/live_pockets_1_to_4.json`, `tokyo_core2_grvt_hl.json`, `primary_tos_and_fees_exact.json`.
- **Dataset / Vantage:** Tokyo `apne1-az4` (read-only, `taskset -c 2`) and Sydney AU.
- **Sample Size (N):** Lighter 4 snapshots / 30 s × 6 symbols; GRVT 7 snapshots / 60 s × 4 symbols + 8 REST and 10 WS pings per host; Extended 4 snapshots / 30 s × 4 symbols; CoinJar / IR / BTC Markets 10 snapshots / 90 s.
- **Finding:**
  - Lighter: `NET` (15.5 bps spread, 19.8 prints/min, 12.5 distinct makers) and `SOXS` (18.1 bps, 7.2 prints/min) trade; `AZTEC` printed nothing for 885 s. Both have `market_id > 255` (`NET 14793`, `SOXS 14073`; count in `M-023`).
  - GRVT: all hosts sit behind Cloudflare `NRT`; warm WS ping p50 5.20 ms and `/full/v1/book` p50 11.85 ms from Tokyo, so the backend is Tokyo, not Singapore. Its fee page lists the Tier-1 maker at `-0.0001%` (`-0.01 bps`; documented, not yet seen on a fill, `A-003`). 0–1 prints per 60 s on `BERA`/`ATOM`/`ASTS`/`BX`.
  - Extended: Tokyo direct (0.39 ms TCP), `0 bps` maker per its fee page (documented, `A-003`); but `XTENSPOT`, `XTEN`, `STRK` and `FTNT` printed 0–1 times per 30 s (`FTNT` last trade 5.9 h earlier) and `XTEN` is hedgeable only on Gate spot.
  - CoinJar: fee page lists `0.00% / 0.001%` on `USDCAUD`/`USDTAUD` (documented, `A-003`); measured flow is 11.8 prints/min and `$115k` top-5 depth on `USDCAUD`; `XRPAUD` sat at 114.6 bps spread with 0.17 prints/min.
- **Implication:** Long-tail means active tails with prints, not quoted spreads: require `>= 5` prints/min and real flow before building (`H-014`, `H-015`). GRVT and Extended stay conditional; `R-015`, `R-016` record the mirages.

### M-021: Squad 2 Unsigned Execution Surfaces from Tokyo: Bybit Auth Routes to Singapore, Gate `fx-api@52.69.217.12` Is Sub-Millisecond, Batch Requests Answer Faster on Paradex/HTX/OKX
- **Status:** `MEASURED`
- **Date (UTC):** 2026-12-09 (11:51Z–14:38Z)
- **Git SHA:** `53ce853`
- **Command / Probe:** `mm probe exec-model --reject-probes` (11 venues), `mm probe ws-race --fanout-ips` (5 venues), `mm probe endpoints --search`, `research/cex/scripts/squad2/tokyo_smoking_gun_probe.py`; raw `research/cex/raw/squad2/`.
- **Dataset / Vantage:** Tokyo `c7a.xlarge` `apne1-az4`, unprivileged `mm-probe` on core 2, PTP locked; unsigned or dummy-key requests only.
- **Sample Size (N):** 55+ order/cancel/amend/batch surfaces; Bybit dummy-key routing N=15; Gate 3-IP N=12; WS races 374–12,925 contested events per venue.
- **Finding:**
  - Bybit: `POST /v5/order/create` without a key answers in 5.6–7.9 ms (Tokyo edge); with a dummy `X-BAPI-API-KEY`, create/cancel/amend/DCP take 76.6–85.7 ms (Tokyo→Singapore; `create-batch` `404`s at 87.1 ms), and `fix.bybit.com` resolves to `ap-southeast-1`. `stream.bytick.com` won 91.5% of WS races and pings `/v5/trade` in 2.80 ms vs 5.36 ms.
  - Gate: `fx-api.gateio.ws` pinned to `52.69.217.12` gives 0.224 ms TCP and 0.671 ms single / 0.675 ms batch warm POST (N=1 each; the cold first POST took 4.28 ms), 4.3–5.7× faster than its cross-AZ IPs (2.87–3.88 ms).
  - Unsigned batch vs single: Paradex batch 4.24 ms vs single 4.88 ms on a 500 req/s order bucket; HTX batch rejects at auth in 9.34 ms vs single at payload validation in 21.70 ms p50 (different gateway paths, not a proven authenticated speedup); OKX batch 15.07 ms vs single 21.38 ms (min), private WS 7.65 ms p50.
  - Binance Futures single `POST`/`PUT /fapi/v1/order` report `x-mbx-used-weight-1m: -1` (no IP weight); `batchOrders` +5, `countdownCancelAll` +10. WS-API 0.76 ms vs REST 1.55 ms.
  - `mm.lighter.xyz` resolves to a Tokyo ALB (`54.250.225.12`, 0.37 ms TCP) and answers `403` (allowlist); `api-aws.huobi.pro` answers `404` on every linear-swap path.
  - Same-IP WS shard lottery holds on all 5 venues (OKX 400×, Bybit 1,424:0 wins on one IP; Gate sockets stall 2.0–3.1 s p95).
- **Implication:** Bybit execution needs a Singapore node or a verified Tokyo trade WS (`R-018`); pin Gate futures REST to `52.69.217.12`; prefer batch/WS order paths where measured faster; keep shard churn on. Unsigned timings bound the edge path only; authenticated acks are still unmeasured.

### M-022: Free Direct External Feeds: Upbit/Bithumb KRW at ~40 Hz, Deribit DVOL on the Existing Socket, Swissquote ECN Unauthenticated
- **Status:** `MEASURED`
- **Date (UTC):** 2026-12-09 (14:27Z–14:31Z)
- **Git SHA:** `53ce853` (report; probes ran at `6ab045c`)
- **Command / Probe:** `research/cex/scripts/squad4/probe_krw_jpy.py`, `probe_deribit_options.py`, `probe_listings_and_tradfi.py`, `probe_followups_4b.py`; raw `research/cex/raw/squad4/track1_krw_jpy.json`, `track3_deribit_options.json`, `track4_listings_and_tradfi.json`, `track4b_followups.json`.
- **Dataset / Vantage:** Sydney AU (stdlib RFC 6455 client); Tokyo latencies from existing Tokyo probe files.
- **Sample Size (N):** 1,325 KRW/JPY WS frames over 5 sockets (10–12 s each); 14 Deribit REST calls + 226 WS frames over 9 public channels (15 s); 6 Pyth feeds; 5 Swissquote polls per pair; 156 Yahoo protobuf frames.
- **Finding:**
  - Upbit lists 306 KRW markets (258 = 84.3% overlap with our AU-tradable perps) and Bithumb v1 488 (380 = 77.9%); both stream ~40 Hz unauthenticated. Bithumb v1 sends `trade` stamps in ms and `orderbook` stamps in µs on the same socket; Upbit answers `429` to burst WS connects.
  - Deribit DVOL (`deribit_volatility_index.*`, 1 Hz), option mark prices and `ticker.*.100ms` work unauthenticated on the existing `DeribitAdapter` socket.
  - Swissquote `forex-data-feed.swissquote.com` serves unauthenticated bank ECN BBO (`XAU/USD` 1.33 bps, `EUR/USD` 0.184 bps) with ~230 ms Sydney freshness.
  - Pyth Hermes returns `401` on every price endpoint (`R-017`); Cboe delayed JSON `403`; Yahoo WS lags 1.1–2.3 s p50.
- **Implication:** KRW flow, DVOL/skew and Swissquote are free `SIGNAL_ONLY` inputs (never execution venues for an AU operator). Normalize Bithumb stamps by digit count and keep one Upbit socket per host.

### M-023: Stage 3A/3B Milestones: `mm trade` $35-Capped Canary Runner and the Dual-Track Loop Harness Pass Their Offline Suites
- **Status:** `MEASURED`
- **Date (UTC):** 2026-12-10
- **Git SHA:** `e570583`, `2e9a0b5`, `26322bd` (Stage 3A); `8799817`, `bc6e660`, `cee146c` (Stage 3B)
- **Command / Probe:** Stage 3A: the behavior described in the commit bodies of `e570583` and `2e9a0b5` (they record no test counts). Stage 3B: `scripts/tests/test_loop_harness.sh` and `scripts/tests/run_tests.sh` as reported in `bc6e660`.
- **Dataset / Vantage:** Local Mac; offline doubles only. No live order was placed.
- **Sample Size (N):** Stage 3B: loop harness 89 checks, script suite 74 checks (at `bc6e660`; the harness count grows with later changes). Stage 3A: not recorded.
- **Finding:**
  - `mm trade` (Lighter or Gate) refuses live unless both `--i-accept-live-trading` and `MM_LIVE_TRADING_APPROVED=1` are set and `--max-loss-usd` is within `$30..=$40`; a halted experiment exits 42 before any credential loads; startup cancels resting orders, refuses an open venue position and checks venue equity against the latch.
  - Client order ids are per run (`startup_unix_ms << 20` + local id), so a restart cannot collide with ids a venue still reports; ambiguous submit errors keep the order and retry `cancel_all` until confirmed.
  - Lighter can sign takers with a separate API key so a 140 ms taker never queues ahead of 0 ms cancels; `market_id` widened to `u16` because the live catalog has 21 perps above 255 (`NET 14793`, `SOXS 14073`).
  - Loop harness: context gate, Track A post-commit holdout, Track B hygiene and the mistake triage pass all 89 behavioral checks.
- **Implication:** The canary path exists but has not run live; it still needs Eriks's sign-off and the per-venue fee check (`A-003`).

### M-024: Reference-Stream Wire Facts: Swissquote Answers `[]` for Unknown Instruments, Aevo Parses Clean From Sydney, Lighter `market_stats` Units
- **Status:** `MEASURED`
- **Date (UTC):** 2026-12-10 (01:20Z–02:00Z; Swissquote unknown-instrument recheck 02:40Z)
- **Git SHA:** `bc3a6e2` (adapters and live runs); recheck on `t3/wave-integration-polish`
- **Command / Probe:** `mm ingest --venues aevo --symbols BTC-USDT,DOGE-USDT,XRP-USDT,SUI-USDT,SOL-USDT,ETH-USDT --conns 2 --seconds 90`; `research/cex/scripts/streamc/aevo_capture.py` (raw `book-ticker` + `trades`, DOGE/XRP/SUI/XMR/SOL perps, 120 s; needs `research/cex/scripts/squad4/ws_http_lib.py`); `mm ingest --venues swissquote-ecn --symbols XAU-USD,XAG-USD,EUR-USD,USD-JPY --conns 2 --seconds 20`; `curl https://forex-data-feed.swissquote.com/public-quotes/bboquotes/instrument/ZZZ/QQQ`. Lighter: the Squad 4 `market_stats` capture (`research/cex/raw/squad4/track2_liq_oi_funding.json`, fixture in `crates/ingest/tests/reference_streams.rs`). Raw: `research/cex/raw/streamc/`.
- **Dataset / Vantage:** Sydney AU Mac (not Tokyo).
- **Sample Size (N):** Aevo 1,582 accepted BBO over 90 s (2 conns) plus 1,186 raw `book-ticker` frames over 119.7 s (no trade printed); Swissquote 140 quotes over 20 s plus 1 unknown-instrument request; Lighter one `market_stats` frame per market.
- **Finding:**
  - Aevo: `0` parse errors in both captures; the 102 Aevo parse errors reported earlier did not reproduce. An empty `book-ticker` side now parses as a one-sided quote (no two-sided BBO) instead of an error (`bc3a6e2`).
  - Swissquote answers an unknown instrument with HTTP `200` and body `[]` (2 bytes), not a 4xx; the adapter counts `[]` as a parse error. A quote body lists several platforms (`SwissquoteLtd`, `AT`, …), each with its own spread profiles around one mid. The 20 s run: 140 quotes, `0` parse errors.
  - Lighter `market_stats` rates are small decimals (`current_funding_rate "0.0012"`, `base_interest_rate "0.0100"`, `funding_clamp_small "0.0500"`). Read as percent per hour, `0.0012` is about Binance's default `0.01%` per 8 h (`0.00125%`/h); read as a fraction it would be about 100× that. The adapter divides by 100; the unit is inferred, not documented (`A-010`). `open_interest` is exactly half of `open_interest_usd` on every market (ETH `52,875,099.866268` vs `105,750,199.732536`), so its unit is unknown and OI is not emitted.
- **Implication:** A Swissquote HTTP 200 does not prove the symbol exists: check for `[]`. Aevo needs no parser work unless the racer's raw-frame warning shows a new failure. Use Lighter funding only after `A-010` is checked.
