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
