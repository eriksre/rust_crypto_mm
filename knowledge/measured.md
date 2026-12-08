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
