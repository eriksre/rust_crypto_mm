# Squad 6: Rust DeFi Execution Architecture & Live RPC/WS Latency Benchmark

**Squad:** `squad6-rust-arch-rpc-bench`  
**Date (UTC):** `2026-12-09` (`11:11:25Z` – `11:19:02Z`)  
**Git SHA:** `316b49c`  
**Local Toolchain (`[MEASURED]`):** `rustc 1.100.1`, `cargo 1.100.1` (workspace edition `2024`, resolver `3`), `uv`, `jq`, `curl`; **`forge` and `anvil` are NOT installed**.  
**Measurement Vantage (`[MEASURED]`):** Sydney, Australia (`loc=AU`, Cloudflare `colo=SYD`, `warp=on`, via `https://cloudflare.com/cdn-cgi/trace`).

---

## 1. Executive Summary & Architectural Verdict

1. **Multi-RPC WebSocket Racing Saves 49–440 ms (p50) and Prevents Silent Dropouts (`[MEASURED]`):**
   - Across 6 live EVM `eth_subscribe("newHeads")` races and 1 Hyperliquid L1 3-connection trade race, racing 2–3 distinct public RPCs delivers massive real latency wins and failover:
     - **HyperEVM** (`N=35` contested blocks, 1.0s cadence): `purroofgroup` beat `drpc` on **100%** of blocks by **440.4 ms p50 / 638.7 ms p95 / 721.2 ms max**.
     - **Arbitrum One** (`N=146` contested blocks, ~270ms cadence): `publicnode` won **58.9%** and `drpc` won **41.1%** — neither provider dominates, so 2-way racing cuts arrival time by **83.7 ms p50 / 486.0 ms p95 / 741.1 ms max** (~1.8 full Arbitrum blocks saved at p95).
     - **Base** (`N=139` contested / `223` unique heads, **200 ms block time observed!**): `publicnode` won **99.3%** by **49.1 ms p50 / 111.3 ms p95**, AND `drpc` silently dropped the WebSocket mid-run (missing 84 consecutive heads) with zero close frame.
     - **Unichain** (`N=39`, 1.0s cadence): `publicnode` won **100%** by **76.6 ms p50 / 93.1 ms p95** (total block-timestamp-to-SYD propagation only **195.3 ms p50**).
     - **Sonic** (`N=17`, 3 live providers): `publicnode` (**52.9%**) and `soniclabs-official` (**47.1%**) split wins tightly even though `soniclabs-official` had **2.3x slower HTTP RTT** (`367.9 ms` vs `157.2 ms`), proving HTTP ping ranking ≠ WS push ranking.
     - **Ethereum** (`N=6`, 12s slots): `publicnode` won 5/6 (**108.3 ms p50** lead), `drpc` won 1/6 by **876.0 ms** (combined race lead **121.4 ms p50 / 715.9 ms p95**).
     - **Hyperliquid L1 WS** (`N=545` contested trades, 3 parallel connections to `wss://api.hyperliquid.xyz/ws`): 3-way connection racing saved **13.1 ms p50 / 45.9 ms p95** vs runner-up and **25.6 ms p50 / 99.3 ms p95** vs slowest connection.
2. **Never Rank EVM RPCs by `eth_blockNumber` Alone (`[MEASURED]`):**
   - `drpc` returned fast `eth_blockNumber` (`138.0–165.4 ms p50`) across Base, Sonic, Unichain, and Ethereum, yet its warm Multicall3 `eth_call` jumped by **+172 ms to +226 ms** (`337.3–385.4 ms p50`) — consistent with edge-cached tip metadata vs distant full-node EVM execution. By contrast, `publicnode` and `hyperliquid-official` executed `eth_call` within **-10 ms to +28 ms** of `eth_blockNumber`.
3. **Avoid `alloy` Meta-Crate / `alloy-provider` / `alloy-transport-ws` Defaults (`[MEASURED]` via crates.io API):**
   - `alloy-provider 2.8.0` and `alloy-transport-http 2.8.0` enable `reqwest-default-tls` by default (**pulls `native-tls` / OpenSSL on Linux** — violating the zero-OpenSSL rule).
   - `alloy-transport-ws 2.8.0` enables `aws-lc-rs` by default (**pulls `aws-lc-sys` / CMake** — explicitly avoided by [`crates/ingest/src/ws.rs`](../../crates/ingest/src/ws.rs#L156)).
   - `revm 43.0.3` enables `secp256k1`, `c-kzg`, and `blst` C/ASM libraries by default.
   - **Recommended Lean Stack:** Use only the modular pure-Rust Alloy core crates (`alloy-primitives = "1.7"`, `alloy-sol-types = "1.7"`, `alloy-rlp = "0.3"`, `k256 = "0.13"`, plus optional `alloy-consensus = { version = "2.8", default-features = false, features = ["std", "k256"] }`) and build `crates/defi-rpc` directly on this workspace's existing `socket2` + `tokio-rustls` (`ring`) + `tokio-tungstenite` + `reqwest` (`rustls-tls`) transport seam. Zero OpenSSL, zero CMake, zero duplicate `k256` versions, full `TCP_NODELAY`/`SO_BUSY_POLL` and `MonotonicClock` wire-read stamping before JSON parsing.
4. **Shared Seam for Zero-Conflict Wave 3 Parallelism:**
   - Split into `crates/defi-core`, `crates/defi-rpc`, `crates/defi-evm`, `crates/defi-replay`, and `crates/defi-strategies`, with one thin `mm defi` CLI dispatcher (`crates/cli/src/commands/defi.rs`). Each Wave 3 strategy builder works in an isolated worktree owning only `crates/defi-strategies/src/<strategy>.rs` + `config/defi_<strategy>.example.yaml`.

---

## 2. Method & Provenance

All live measurements were collected from this workspace (`SHA 316b49c`) in read-only mode (zero private keys, zero live transactions, zero paid RPC keys) using bounded concurrency and per-provider locking to avoid artificial self-throttling:

| Probe | Script | Raw Artifact | UTC Window | Sample Size (`N`) |
|---|---|---|---|---|
| Primary HTTP RPC + Multicall3 `eth_call` (30 endpoints, 9 chains) | [`bench_http_rpc.py`](scripts/squad6/bench_http_rpc.py) | [`http_rpc_bench.json`](raw/squad6/http_rpc_bench.json) (43 KB) | `2026-12-09T11:11:25Z` – `11:12:40Z` | `N=20` warm `eth_blockNumber`/`getSlot`/`allMids` + `N=10` warm `eth_call` per healthy EVM RPC |
| Supplemental HTTP RPC, Sui GraphQL & HyperEVM WS capability (8 HTTP + 3 WS) | [`bench_extra_endpoints.py`](scripts/squad6/bench_extra_endpoints.py) | [`extra_endpoints_bench.json`](raw/squad6/extra_endpoints_bench.json) (5.9 KB) | `2026-12-09T11:13:36Z` – `11:13:52Z` | `N=15` warm HTTP/GraphQL calls per endpoint |
| Multi-Chain WS `newHeads` Race (Base, Arbitrum, Sonic, Ethereum, Unichain) + HL `allMids` | [`bench_ws_race.py`](scripts/squad6/bench_ws_race.py) | [`ws_race_summary.json`](raw/squad6/ws_race_summary.json) (12 KB), [`ws_race_events.jsonl`](raw/squad6/ws_race_events.jsonl) (86 KB) | `2026-12-09T11:12:55Z` – `11:17:28Z` | `40–65s` per chain; `N=139` (Base), `146` (Arb), `17` (Sonic), `6` (Eth), `39` (Unichain) contested heads |
| HyperEVM 2-Way WS `newHeads` Race + Hyperliquid L1 3-Conn `trades` Race | [`bench_hyperevm_hl_ws.py`](scripts/squad6/bench_hyperevm_hl_ws.py) | [`hyperevm_and_hl_ws_race.json`](raw/squad6/hyperevm_and_hl_ws_race.json) (2.4 KB) | `2026-12-09T11:18:26Z` – `11:19:02Z` | `35s` each; `N=35` HyperEVM contested heads, `N=545` Hyperliquid L1 contested trades |
| Crates.io Dependency & Feature Audit (21 crates + `k256`/`ruint` pins) | [`audit_crates.py`](scripts/squad6/audit_crates.py) | [`crates_io_audit.json`](raw/squad6/crates_io_audit.json) (26 KB) | `2026-12-09T11:11:33Z` – `11:12:16Z` | 21 crates live API metadata + dependency endpoints |

> **Vantage Note (`[MEASURED]`):** All network RTTs below were measured from Sydney, AU (`colo=SYD`, Cloudflare WARP active), which introduces a ~140–250 ms trans-Pacific floor to US/EU/JP RPC nodes. Absolute RTTs will drop substantially on AWS `ap-northeast-1` or `us-east-1` (`[ASSUMPTION]`), whereas **inter-provider race deltas**, **`eth_call` vs `eth_blockNumber` execution hops**, **429 thresholds**, and **protocol deprecations/errors** are structural properties of the RPC endpoints themselves.

---

## 3. Shark Tanks, Broken Endpoints & Dead Ends Ruled Out (`REFUTED` / Avoid)

| Candidate / Pattern | Status | `[MEASURED]` Evidence (2026-12-09 UTC) | Architectural Implication |
|---|---|---|---|
| **Sui public JSON-RPC** (`fullnode.mainnet.sui.io:443`, `sui-rpc.publicnode.com`) | `REFUTED` (Deprecated) | `0/20` OK (`11:12:10Z`–`11:12:12Z`): Mysten returned `-32601 Method not found. JSON-RPC on public fullnodes has been deprecated. Please migrate to gRPC or GraphQL`; PublicNode returned `-32000` pointing to `https://sui-grpc.publicnode.com:443`. | Do **not** build a Sui JSON-RPC client. Use Sui GraphQL (`https://graphql.mainnet.sui.io/graphql`, `[MEASURED]` `15/15` OK, `250.9 ms p50`) or gRPC if a Sui strategy is selected. |
| **LlamaRPC public endpoints** (`base.llamarpc.com`, `eth.llamarpc.com`, `arbitrum.llamarpc.com`) | `REFUTED` (Down) | `0/20` OK (`11:11:34Z`–`11:12:02Z`): `base` and `eth` returned **Cloudflare HTTP 525 (SSL Handshake Failed)**; `arbitrum` returned **DNS NXDOMAIN**. | Never hardcode a single public RPC; require startup health probe + runtime circuit breaker. |
| **Official WS on HyperEVM & Arbitrum** (`wss://rpc.hyperliquid.xyz/evm`, `wss://arb1.arbitrum.io/ws`) | `REFUTED` (No EVM WS) | `rpc.hyperliquid.xyz/evm` rejected WS upgrade with **HTTP 405** (`11:13:37Z`); `rpc.hyperliquid.xyz/ws` is Hyperliquid L1 native WS (not EVM JSON-RPC); `arb1.arbitrum.io/ws` rejected with **HTTP 404** (`11:13:42Z`). | HyperEVM WS requires community/paid nodes (`wss://rpc.purroofgroup.com`, `wss://hyperliquid.drpc.org`, or self-hosted node); Arbitrum WS requires third-party WS or Sequencer Feed. |
| **Free-tier aggressive 429 RPCs** (`rpc.hyperlend.finance`, `eth.merkle.io`, `meowrpc`, `1rpc.io`, `solana.drpc.org`) | `REFUTED` (Throttled / Blocked) | `hyperlend`: `5/20` OK (`8` HTTP 429s); `eth.merkle.io`: `0/15` (`-32005` 429 on 1st request); `meowrpc`: `6–7/15` OK (`8–9` 429s); `1rpc.io/arb`: `770.4 ms` blockNum / **`2103.5 ms` `eth_call` p50** + 429s; `solana.drpc.org`: `HTTP 400 code 35` ("chain is not available on free plan"). | Exclude from hot path; enforce per-endpoint token-bucket rate limiter + 429 backoff quarantine in `defi-rpc`. |
| **Ranking RPCs by `eth_blockNumber` latency alone** | `REFUTED` | On Sonic (`11:11:51Z`–`58Z`), `drpc` beat `publicnode` on `eth_blockNumber` (`138.0` vs `157.2 ms p50`), yet lost by **212.6 ms** on `eth_call` (`359.4` vs `146.8 ms p50`) and won **0/17** WS `newHeads`! Same pattern on Base (`drpc` `eth_call` `363.8 ms` vs `publicnode` `179.6 ms`) and Unichain (`385.4 ms` vs `150.6 ms`). | `mm defi probe-rpc` MUST score endpoints separately on **(a) WS `newHeads` race win%**, **(b) warm Multicall3 `eth_call` p50/p95**, and **(c) `eth_sendRawTransaction` acceptance**. |
| **Full `alloy` meta-crate / `alloy-provider` / `alloy-transport-ws` defaults** | `REFUTED` (Violates workspace rules) | `[MEASURED]` crates.io API (`11:11:33Z`–`11:12:16Z`): `alloy-provider 2.8.0` & `alloy-transport-http 2.8.0` default to `reqwest-default-tls` (OpenSSL/`native-tls`), `alloy-transport-ws 2.8.0` defaults to `aws-lc-rs` (CMake), and `alloy-provider` adds 30 direct deps without `socket2`/`MonotonicClock`/N-way dedup. | Ban `alloy` meta-crate & `alloy-provider`; use modular pure-Rust Alloy core + workspace-native `defi-rpc`. |
| **Remote public-RPC latency wars on 200–250ms chains** (Base 200ms, Arbitrum 250ms) | `REFUTED` (Shark Tank) | Base emits **5 blocks/sec (200 ms)** (`blocks 68122007..68122011` all within `ts=1796814777`); remote Sydney-to-RPC propagation is `406 ms p50` on Base and `915 ms p50` on Arbitrum — **2–4 full blocks behind sequencer**. | Do **not** build pure 1-block CEX-DEX mempool backrunning from remote public RPCs. Target multi-block/structural pockets (funding/vault/oracle/long-tail/cross-domain inefficiencies) OR deploy co-located AWS nodes (`us-east-1` for Base/Arb, `ap-northeast-1` for HyperEVM/HL) once a pocket is validated. |

---

## 4. Live Multi-RPC Latency & Arrival Race Benchmarks (`[MEASURED]`)

### 4.1 HTTP Keep-Alive & Warm Multicall3 `eth_call` Latency (38 Endpoints, 9 Chains)

Measured `2026-12-09T11:11:25Z`–`11:12:40Z` (`N=20` warm calls + `N=10` warm Multicall3 `0xcA11bde05977b3631167028862bE2a173976CA11::getBlockNumber()` calls) and supplemental probe `11:13:36Z`–`11:13:52Z` (`N=15` warm calls). All numbers are `[MEASURED]` from `SYD/AU`:

| Chain | Provider | Endpoint URL | OK / N | Cold (ms) | Warm p50 (ms) | Warm p95 (ms) | `eth_call` p50 (ms) | `eth_call` p95 (ms) | 429s | Notes / Edge |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---|
| **HyperEVM** (999) | `purroofgroup` | `https://rpc.purroofgroup.com` | 20/20 | 691.1 | **148.5** | 284.2 | 158.9 | 248.2 | 0 | Clean, `chainId=999` ok |
| **HyperEVM** (999) | `hyperliquid-official` | `https://rpc.hyperliquid.xyz/evm` | 20/20 | 351.7 | **153.3** | 297.1 | **144.6** | 257.9 | 0 | Fastest `eth_call`; HTTP only (no WS) |
| **HyperEVM** (999) | `drpc` | `https://hyperliquid.drpc.org` | 20/20 | 323.9 | 177.4 | **217.3** | 191.5 | 249.8 | 0 | CF-SYD |
| **HyperEVM** (999) | `hyperlend` | `https://rpc.hyperlend.finance` | 5/20 | 1591.1 | 178.1 | 204.2 | — | — | **8** | Aborted after 3 consec 429s |
| **Hyperliquid L1** | `hyperliquid-info` | `https://api.hyperliquid.xyz/info` | 20/20 | 467.6 | **207.8** | 358.4 | n/a | n/a | 0 | `{"type":"allMids"}` full mid map |
| **Base** (8453) | `publicnode` | `https://base-rpc.publicnode.com` | 20/20 | 296.9 | **151.9** | 346.7 | **179.6** | 299.0 | 0 | Best Base read + `eth_call` |
| **Base** (8453) | `drpc` | `https://base.drpc.org` | 20/20 | 219.2 | 156.6 | **216.6** | 363.8 | 442.8 | 0 | `+207ms` `eth_call` penalty |
| **Base** (8453) | `tenderly-gateway` | `https://base.gateway.tenderly.co` | 15/15 | — | 256.8 | 287.3 | — | — | 0 | Clean backup (`11:13:36Z`) |
| **Base** (8453) | `coinbase-official` | `https://mainnet.base.org` | 20/20 | 381.0 | 258.9 | 320.3 | 253.5 | 318.8 | 0 | Consistent `eth_call` |
| **Base** (8453) | `1rpc` | `https://1rpc.io/base` | 20/20 | 402.2 | 357.0 | 849.3 | 810.2 | 1154.9 | **2** | 8/10 `eth_call` failed/429 |
| **Base** (8453) | `meowrpc` | `https://base.meowrpc.com` | 7/15 | — | 500.4 | 613.3 | — | — | **8** | Heavy 429 (`11:13:36Z`) |
| **Base** (8453) | `llamarpc` | `https://base.llamarpc.com` | 0/20 | 748.8 | — | — | — | — | 0 | **Cloudflare HTTP 525** |
| **Arbitrum** (42161) | `publicnode` | `https://arbitrum-one-rpc.publicnode.com` | 20/20 | 280.3 | **152.8** | **182.8** | **174.6** | **227.5** | 0 | Best overall Arbitrum RPC |
| **Arbitrum** (42161) | `drpc` | `https://arbitrum.drpc.org` | 20/20 | 248.3 | 163.4 | 213.0 | 187.7 | 412.1 | 0 | Good `eth_call` p50, tail 412ms |
| **Arbitrum** (42161) | `offchain-official` | `https://arb1.arbitrum.io/rpc` | 20/20 | 338.9 | 255.7 | 277.1 | 265.2 | 301.8 | 0 | Stable, zero 429s |
| **Arbitrum** (42161) | `tenderly-gateway` | `https://arbitrum.gateway.tenderly.co` | 15/15 | — | 262.9 | 287.7 | — | — | 0 | Clean backup (`11:13:36Z`) |
| **Arbitrum** (42161) | `meowrpc` | `https://arbitrum.meowrpc.com` | 6/15 | — | 357.9 | 437.9 | — | — | **9** | Heavy 429 (`11:13:36Z`) |
| **Arbitrum** (42161) | `1rpc` | `https://1rpc.io/arb` | 20/20 | 1527.5 | 770.4 | 1389.8 | 2103.5 | 3041.8 | **1** | Unusable latency |
| **Arbitrum** (42161) | `llamarpc` | `https://arbitrum.llamarpc.com` | 0/20 | — | — | — | — | — | 0 | **DNS NXDOMAIN** |
| **Sonic** (146) | `drpc` | `https://sonic.drpc.org` | 20/20 | 233.3 | **138.0** | **202.8** | 359.4 | 450.7 | 0 | `+221ms` `eth_call` penalty |
| **Sonic** (146) | `publicnode` | `https://sonic-rpc.publicnode.com` | 20/20 | 243.5 | 157.2 | 390.5 | **146.8** | **188.9** | 0 | Best Sonic `eth_call` |
| **Sonic** (146) | `soniclabs-official` | `https://rpc.soniclabs.com` | 20/20 | 1203.7 | 367.9 | 682.8 | 364.8 | 684.9 | 0 | Slow HTTP, fast WS push |
| **Unichain** (130) | `publicnode` | `https://unichain-rpc.publicnode.com` | 20/20 | 218.0 | **147.8** | **194.6** | **150.6** | **239.0** | 0 | Fastest Unichain HTTP + `eth_call` |
| **Unichain** (130) | `drpc` | `https://unichain.drpc.org` | 20/20 | 202.6 | 159.0 | 217.4 | 385.4 | 412.1 | 0 | `+226ms` `eth_call` penalty |
| **Unichain** (130) | `uniswap-official` | `https://mainnet.unichain.org` | 20/20 | 1214.8 | 248.3 | 287.7 | 251.9 | 460.0 | 0 | Stable official fallback |
| **Ethereum** (1) | `publicnode` | `https://ethereum-rpc.publicnode.com` | 20/20 | 263.2 | **148.2** | 425.5 | **146.5** | **269.9** | 0 | Best free Eth HTTP + `eth_call` |
| **Ethereum** (1) | `drpc` | `https://eth.drpc.org` | 19/20 | 255.6 | 165.4 | **208.4** | 337.3 | 432.3 | **1** | 1x 429 + `+172ms` `eth_call` |
| **Ethereum** (1) | `tenderly-gateway` | `https://mainnet.gateway.tenderly.co` | 15/15 | — | 239.6 | 276.5 | — | — | 0 | Clean backup (`11:13:36Z`) |
| **Ethereum** (1) | `flashbots-rpc` | `https://rpc.flashbots.net` | 15/15 | — | 247.0 | 277.6 | — | — | 0 | MEV-protected tx submission |
| **Ethereum** (1) | `1rpc` | `https://1rpc.io/eth` | 20/20 | 477.3 | 317.7 | 808.8 | 356.1 | 412.9 | **2** | 6/10 `eth_call` failed/429 |
| **Ethereum** (1) | `merkle` | `https://eth.merkle.io` | 0/15 | 648.2 | — | — | — | — | **1** | `-32005` 429 on cold request |
| **Ethereum** (1) | `llamarpc` | `https://eth.llamarpc.com` | 0/20 | 728.2 | — | — | — | — | 0 | **Cloudflare HTTP 525** |
| **Solana** | `publicnode` | `https://solana-rpc.publicnode.com` | 20/20 | 249.3 | **151.1** | **227.6** | n/a | n/a | 0 | `getSlot(processed)` clean |
| **Solana** | `solana-official` | `https://api.mainnet-beta.solana.com` | 20/20 | 572.6 | 174.2 | 336.5 | n/a | n/a | 0 | `getSlot(processed)` clean |
| **Solana** | `drpc` | `https://solana.drpc.org` | 0/20 | 473.2 | — | — | n/a | n/a | 0 | `HTTP 400 code 35` paid only |
| **Sui** | `mysten-graphql` | `https://graphql.mainnet.sui.io/graphql` | 15/15 | — | **250.9** | 881.0 | n/a | n/a | 0 | GraphQL checkpoint query OK (`11:13:36Z`) |
| **Sui** | `mysten-official` | `https://fullnode.mainnet.sui.io:443` | 0/20 | 490.8 | — | — | n/a | n/a | 0 | **`-32601` JSON-RPC deprecated** |
| **Sui** | `publicnode` | `https://sui-rpc.publicnode.com` | 0/20 | 437.0 | — | — | n/a | n/a | 0 | **`-32000` JSON-RPC deprecated -> gRPC** |

### 4.2 Live Multi-RPC WebSocket Arrival Races (`[MEASURED]`)

All arrival timestamps stamped via `time.monotonic_ns()` immediately on WebSocket frame receive **before** JSON parsing (`2026-12-09T11:12:55Z`–`11:19:02Z`). Zero reorgs (`reorg_or_multi_hash_blocks = 0`) observed across all 466 EVM blocks:

| Chain (Cadence) | Window (UTC) | Contenders (Live / Attempted) | Contested `N` (Unique) | Winner Split | Race Lead vs Runner-Up p50 / p95 / Max (ms) | Race Lead vs Slowest p50 / p95 / Max (ms) | Operational Findings |
|---|---|---|---|---|---:|---:|---|
| **HyperEVM** (~1.0s) | `11:18:26Z`–`11:19:02Z` (35s) | 2 / 2 (`purroofgroup`, `drpc`) | **35** (36) | `purroofgroup` **100.0%** (35/35) vs `drpc` 0% | **440.4 / 638.7 / 721.2** | **440.4 / 638.7 / 721.2** | Massive 440ms lead; `rpc.hyperliquid.xyz/evm` has no WS (HTTP 405). |
| **Arbitrum One** (~270ms) | `11:13:42Z`–`11:14:23Z` (40s) | 2 / 3 (`publicnode`, `drpc`; `arb1.arbitrum.io/ws` HTTP 404) | **146** (146) | `publicnode` **58.9%** (86) vs `drpc` **41.1%** (60) | **83.7 / 486.0 / 741.1** | **83.7 / 486.0 / 741.1** | True 60/40 coin-flip! Racing saves **~1.8 full blocks at p95** (`drpc` wins had `92.1ms p50 / 587.0ms p95` lead). |
| **Base** (**200ms!**) | `11:12:55Z`–`11:13:42Z` (45s) | 2 / 3 (`publicnode`, `drpc`; `callstatic` NXDOMAIN) | **139** (223) | `publicnode` **99.3%** (138) vs `drpc` **0.7%** (1) | **49.0 / 111.3 / 152.3** | **49.0 / 111.3 / 152.3** | `drpc` **silently disconnected mid-run** (missed 84 heads); `publicnode` zero drops, `prop_p50=406.1ms`. |
| **Unichain** (1.0s) | `11:16:16Z`–`11:16:58Z` (40s) | 2 / 2 (`publicnode`, `drpc`) | **39** (39) | `publicnode` **100.0%** (39/39) vs `drpc` 0% | **76.6 / 93.1 / 99.8** | **76.6 / 93.1 / 99.8** | Ultra-tight propagation (`195.3ms p50` block-ts to SYD on `publicnode`). |
| **Sonic** (~2.6s during sample) | `11:14:23Z`–`11:15:10Z` (45s) | **3 / 3** (`publicnode`, `soniclabs-official`, `drpc`) | **17** (17) | `publicnode` **52.9%** (9), `soniclabs` **47.1%** (8), `drpc` 0% | **5.3 / 26.0 / 26.2** | **25.5 / 104.3 / 366.3** | `soniclabs-official` won 47% of blocks despite 368ms HTTP RTT! |
| **Ethereum** (12.0s) | `11:15:10Z`–`11:16:16Z` (65s) | 2 / 3 (`publicnode`, `drpc`; `callstatic` NXDOMAIN) | **6** (6) | `publicnode` **83.3%** (5) vs `drpc` **16.7%** (1) | **121.4 / 715.9 / 876.0** | **121.4 / 715.9 / 876.0** | `drpc` beat `publicnode` by **876.0 ms** on the 1 slot `publicnode` lagged. |
| **Hyperliquid L1 WS** (`trades` BTC/ETH/SOL/HYPE) | `11:18:26Z`–`11:19:01Z` (35s) | 3 / 3 conns to `wss://api.hyperliquid.xyz/ws` | **545** (545) | `conn-0` **69.0%** (376), `conn-1` **27.0%** (147), `conn-2` **4.0%** (22) | **13.1 / 45.9 / 87.6** | **25.6 / 99.3 / 153.6** | Even single-host multi-conn racing trims **25.6ms p50 / 99.3ms p95** tail jitter! |

### 4.3 Concrete Engineering Conclusions from the RPC Benchmark

1. **Always Separate Three RPC Roles in `defi-rpc`:**
   - **Head / Event Subscription Pool (N-way WS Racing):** Connect simultaneously to `2–3` independent providers (e.g., `publicnode` + `drpc` + official/dedicated paid WS). Deduplicate on `(chain_id, block_number, block_hash)` using an O(1) fixed ring buffer (modeled directly on [`crates/ingest/src/dedup.rs`](../../crates/ingest/src/dedup.rs)), emit immediately on first arrival, and track per-provider win% + disconnect counts.
   - **State Read Pool (Hedged Multicall3 `eth_call`):** Batch all pool/vault/oracle reads for a block into **one Multicall3 `aggregate3` call** (1 HTTP RTT instead of 10–30 sequential RTTs!) and hedge to the top-2 `eth_call`-ranked providers (e.g., send to #1; if no reply in `hedge_delay_ms = p50_best * 1.15`, fire backup to #2 and take first valid response matching `block_number >= target_block`).
   - **Tx Broadcast Pool (Fanout + Private/MEV-Protected Path):** Never send live signed transactions through only one public RPC. For Ethereum mainnet, route through MEV-protected RPCs (`https://rpc.flashbots.net`, `[MEASURED]` `247.0 ms p50`, 0 errors) or builder bundles; for L2s/HyperEVM (where Flashbots doesn't apply), fan out identical signed raw tx bytes concurrently to 2–3 healthy RPCs (same nonce = idempotent on-chain, first inclusion wins).
2. **Explicit Health Scoring & 429 Quarantine:** Any provider returning HTTP `429`, HTTP `5xx` (e.g. Cloudflare `525`), JSON-RPC `-32005`, or lagging >`max_head_lag_blocks` behind the fastest peer enters exponential cooldown (`5s -> 15s -> 60s`) with structured metrics counters — never silent fallback or zero-substituted state.

---

## 5. Rust Crate & Dependency Compatibility Audit

Workspace environment: `rustc 1.100.1`, `edition = "2024"`, `resolver = "3"`, **zero OpenSSL** in `Cargo.lock` (uses `rustls 0.23` + `ring` + `webpki-roots 0.26` + `reqwest 0.12` with `default-features = false, features = ["json", "rustls-tls"]` + `tokio-tungstenite 0.26` + `socket2 0.5`).

### 5.1 Live crates.io Audit Results (`[MEASURED]` `2026-12-09T11:11:33Z`–`11:12:40Z`)

Full raw output in [`crates_io_audit.json`](raw/squad6/crates_io_audit.json):

| Crate | Latest Stable | MSRV | Ed. | Direct Req Deps | Default Features | TLS / Native C Traps Found (`[MEASURED]`) | Verdict |
|---|---:|---:|---:|---:|---|---|---|
| `alloy-primitives` | `1.7.3` | `1.85` | `2024` | 8 | `std, map, map-foldhash` | **Clean** (pure Rust: `ruint ^1.16`, `sha3 ^0.11`, optional `k256 ^0.13`) | **USE** (`"1.7"`) |
| `alloy-sol-types` | `1.7.3` | `1.85` | `2024` | 2 | `std` | **Clean** (compile-time `sol!` ABI + EIP-712 `SolStruct`, zero runtime JSON ABI) | **USE** (`"1.7"`) |
| `alloy-rlp` | `0.3.17` | `1.71` | `2021` | 1 | `std` | **Clean** (`bytes` only; EIP-1559 RLP encoding) | **USE** (`"0.3"`) |
| `k256` | `0.14.0` (note!) | `1.85` | `2024` | 3 | `arithmetic, ecdsa, pkcs8, ...` | **Version mismatch trap:** `alloy-primitives 1.7.3` & `alloy-consensus 2.8.0` require **`k256 ^0.13`**! Pin `"0.13"` to avoid duplicate crypto crates. | **USE `"0.13"`** (pure Rust ECDSA) |
| `alloy-eips` | `2.8.0` | `1.94.1` | `2021` | 10 | `std, kzg-sidecar` | Clean if `default-features = false, features = ["std"]` (optional `c-kzg` avoided) | **OPTIONAL** (via `alloy-consensus`) |
| `alloy-consensus` | `2.8.0` | `1.94.1` | `2021` | 10 | `std` | Clean if `default-features = false, features = ["std", "k256"]` (gives `TxEip1559`, `SignableTransaction`, `Signed`) | **USE** (slim tx signing) |
| `alloy-signer` | `2.8.0` | `1.94.1` | `2021` | 7 | `[]` | Clean (`k256`, `elliptic-curve`), small convenience trait | Optional (or direct `k256` 30-line signer) |
| `alloy-signer-local` | `2.8.0` | `1.94.1` | `2021` | 8 | `[]` | Pulls `alloy-network` (18 deps) + `alloy-rpc-types-eth` (9 deps) | **SKIP** (unnecessary bloat for raw env-var key) |
| `alloy-provider` | `2.8.0` | `1.94.1` | `2021` | **30** | **`reqwest, reqwest-default-tls`** | **TRAP:** defaults pull `native-tls` / OpenSSL; `ws` feature pulls `aws-lc-rs`; adds `tower`/`dashmap`/`lru`/etc. and lacks `socket2` + `MonotonicClock` | **BAN** |
| `alloy-transport-http` | `2.8.0` | `1.94.1` | `2021` | 3 (+15 opt) | **`reqwest, reqwest-default-tls, traceparent`** | **TRAP:** defaults pull `native-tls` / OpenSSL | **BAN** (use workspace `reqwest`) |
| `alloy-transport-ws` | `2.8.0` | `1.94.1` | `2021` | 11 | **`aws-lc-rs`** | **TRAP:** defaults pull `aws-lc-sys` (CMake/C toolchain) | **BAN** (use `mm-ingest::ws`) |
| `alloy` (meta-crate) | `2.8.0` | `1.94.1` | `2021` | 1 (+26 opt) | `std, reqwest, reqwest-rustls-tls, essentials` | Heavy compile tree (provider + RPC types + ENS + pubsub); `provider-ws` still pulls `aws-lc-rs` | **BAN** |
| `ruint` | `1.21.1` | `1.90` | `2024` | 1 | `std` | Already re-exported as `alloy_primitives::U256` (`Uint<256, 4>`) | Via `alloy-primitives` |
| `tiny-keccak` | `2.0.2` | None | `2018` | 1 | `[]` | Unnecessary (`alloy-primitives::keccak256` already includes `sha3 ^0.11`) | **SKIP** |
| `revm` | `43.0.3` | `1.91.0` | `2021` | 11 | **`std, secp256k1, portable, tracer, c-kzg, blst`** | **TRAP:** defaults pull 3 C/ASM libs (`secp256k1-sys`, `c-kzg`, `blst`)! Only pure Rust with `default-features = false, features = ["std", "k256"]` | **OPTIONAL FEATURE ONLY** (`revm-sim` in `defi-replay`, never in hot path) |
| `ed25519-dalek` / `bs58` | `3.0.0` / `0.5.1` | `1.85` / None | `2024`/`2021` | 4 / 0 | `fast, zeroize` / `std` | **Clean** (pure Rust, zero OpenSSL) | Only if a Solana/Sui strategy is selected |
| `blake2` | `0.11.0` | `1.85` | `2024` | 1 | `alloc` | **Clean** (pure Rust; Sui tx digest) | Only if a Sui strategy is selected |

### 5.2 Recommended Minimal Cargo Dependency Additions (Zero OpenSSL, Zero C/CMake)

When Wave 2/3 begins, `[workspace.dependencies]` in `Cargo.toml` only needs **5 pure-Rust EVM crates** (using semver ranges per `AGENTS.md` Rule 7):

```toml
# DeFi / EVM core (pure Rust, zero OpenSSL, zero aws-lc-sys, edition 2024 compatible)
alloy-primitives = { version = "1.7", default-features = false, features = ["std", "serde", "k256"] }
alloy-sol-types  = { version = "1.7", default-features = false, features = ["std"] }
alloy-rlp        = { version = "0.3", default-features = false, features = ["std"] }
alloy-consensus  = { version = "2.8", default-features = false, features = ["std", "k256"] }
k256             = { version = "0.13", default-features = false, features = ["ecdsa", "arithmetic", "std"] }

# Strictly optional — ONLY behind `defi-replay/revm-sim` feature, NEVER in default builds:
# revm = { version = "43.0", default-features = false, features = ["std", "k256"], optional = true }
```

**Why this exact sweet spot beats both extremes:**
- **vs. Full `alloy` / `alloy-provider`:** Saves ~80–120 transitive crates (`[ASSUMPTION]` based on `alloy-provider`'s 30 direct deps + `tower`/`hyper`/`alloy-pubsub`/`alloy-rpc-types-*`), guarantees **zero OpenSSL / zero `aws-lc-sys`**, and lets `crates/defi-rpc` reuse `crates/ingest/src/ws.rs`'s `socket2` (`TCP_NODELAY`, `SO_BUSY_POLL`, `1 MiB` recv buffer, DNS IP fanout) + `MonotonicClock::now_mono_ns()` stamped *before* JSON parsing.
- **vs. 100% Hand-Rolled ABI/RLP/Keccak:** Hand-rolling Solidity dynamic tuple ABI encoding, EIP-712 domain/struct hashing, and EIP-1559 RLP encoding is bug-prone and creates subtle security/money risks. `alloy-primitives` + `alloy-sol-types` + `alloy-rlp` + `alloy-consensus` add only ~18 tiny pure-Rust crates (`[MEASURED]` direct dep overlap) while giving battle-tested `sol! { interface IUniswapV3Pool { ... } }` compile-time type-safe codecs and EIP-712 `SolStruct::eip712_signing_hash()`.

### 5.3 Deterministic Offline Replay & Simulation Without `forge` / `anvil`

Because `forge` and `anvil` are **not installed** on this host (and shouldn't be required in CI or on AWS Linux boxes), our testing & replay stack uses a **two-tier pure-Rust verification architecture**:

1. **Tier 1 (Default, Zero External Binaries — `crates/defi-replay`):**
   - **Recorded Snapshot Tape (`.defitick.zst`):** Reuses the exact zstd-framed binary pattern of `crates/recorder` (`bincode` + `zstd` framing + schema version header) to record live on-chain state snapshots (`BlockHeader`, `PoolSnapshot` with exact `U256` reserves / `sqrtPriceX96` / `tick` / liquidity / lending reserve indices / oracle answers / baseFee / priorityFee + `EventTimings`).
   - **Exact Pure-Rust Protocol Math Models (`crates/defi-evm::math`):** Deterministic `U256`/`I256` implementations of Uniswap V2 (`x*y=k` with exact fee numerator), Uniswap V3 / Algebra / Slipstream tick-crossing swap math (`mul_div` / Q64.96), Curve StableSwap `get_dy`, ERC-4626 `previewDeposit`/`previewRedeem`, and Aave V3 / Morpho / Euler health-factor & liquidation bonus math — verified bit-for-bit against live `eth_call` quoter outputs captured in golden fixtures during Wave 2/3!
   - **Pessimistic Execution & Stress Simulator:** Mirrors `crates/replay` (`submit_latency_blocks` +1/+2 block delay, gas-price spike stress, partial liquidity drift, revert gas burn accounting, L1 data fee on OP-Stack/Arbitrum). Runs thousands of recorded blocks in milliseconds in `cargo test`.
2. **Tier 2 (Optional Bytecode-Exact EVM Verification — `cargo test --features revm-sim`):**
   - When a strategy deploys a custom atomic executor contract or interacts with quirky/closed-source pool bytecode (fee-on-transfer checks, custom hooks), `crates/defi-replay` can optionally compile `revm` (`default-features = false, features = ["std", "k256"]`) backed by a recorded JSON/bincode **StateCacheDB** (contract bytecode + storage slots fetched once via `eth_getCode`/`eth_getStorageAt` during fixture capture, then replayed 100% offline with zero RPC calls and zero `anvil`!).

---

## 6. Shared Seam Blueprint (`crates/defi-*`) for Parallel Wave 3 Builders

### 6.1 Crate Layout & Zero-Merge-Conflict Ownership Map

```text
crates/
  defi-core/        # Pure domain types, U256/RawAmount fixed-point math, ChainId, TokenMeta,
                    # normalized DefiEvent, TxIntent, AtomicProfitGuard, DefiRiskGuard, core traits
  defi-rpc/         # Pure-Rust N-way WS newHeads/logs racer (reusing mm-ingest socket2/rustls),
                    # hedged Multicall3 HTTP client (reqwest rustls-tls), 429 quarantine,
                    # multi-RPC tx fanout + MEV-protect routing, nonce manager
  defi-evm/         # sol! ABI bindings (ERC20, Multicall3, UniV2/V3, ERC4626, Aave/Morpho),
                    # exact U256 AMM/lending math, EIP-1559 & EIP-712 k256 env-var signer
  defi-replay/      # Zstd-framed .defitick.zst recorder/reader, deterministic offline block-delay
                    # & gas-stress simulator, optional `revm-sim` feature (cached StateDB)
  defi-strategies/  # Strategy registry + one isolated module file per strategy:
                    #   src/lib.rs        (registry enum + factory, 1 line per strategy)
                    #   src/<strat_a>.rs  (Wave 3 Builder A owns exclusively)
                    #   src/<strat_b>.rs  (Wave 3 Builder B owns exclusively)
                    #   src/<strat_c>.rs  (Wave 3 Builder C owns exclusively)
                    #   src/<strat_d>.rs  (Wave 3 Builder D owns exclusively)
  cli/src/commands/
    defi.rs         # Single thin `mm defi <probe-rpc|record|replay|shadow|run>` dispatcher
```

**Why this eliminates Wave 3 merge conflicts across 3–4 parallel worktrees:**
- **Wave 2 (Foundation PR, lands first):** Lands `defi-core`, `defi-rpc`, `defi-evm`, `defi-replay`, skeleton `defi-strategies`, and `crates/cli/src/commands/defi.rs` (wired to `defi_strategies::build_strategy(&name, &cfg)`).
- **Wave 3 (3–4 parallel builder worktrees):**
  - Each builder touches **ONLY**:
    1. `crates/defi-strategies/src/<their_strategy>.rs` (new file)
    2. `crates/defi-strategies/tests/<their_strategy>_replay.rs` (new file)
    3. `config/defi_<their_strategy>.example.yaml` (new file)
    4. Optional protocol-specific ABI/math file `crates/defi-evm/src/protocols/<protocol>.rs` (new file)
    5. A 2-line registration entry in `crates/defi-strategies/src/lib.rs` (alphabetical `mod` + `match` arm — trivial 1-second rebase if needed, zero overlap with `crates/cli`, `defi-core`, `defi-rpc`, or `Cargo.toml`!).
- **CLI Decision (`mm defi ...` vs separate binary):** Use **`mm defi <subcommand>`** inside the existing `mm` binary (one thin `crates/cli/src/commands/defi.rs` file) so Eriks has one unified CLI, shared structured logging (`observability.rs`), shared `knowledge/` & `ledger` tooling, and zero duplicate CLI boilerplate. Add an optional Cargo feature `default = ["defi"]` on `mm-cli` so CEX-only builds can still opt out with `--no-default-features`.

### 6.2 Exact Fixed-Point & Token Precision Types (`crates/defi-core/src/amount.rs`)

`mm_core::Price` and `mm_core::Qty` (`i64` at `1e-8`) overflow above `~$92.2B` and lose precision on 18-decimal wei tokens (`1 wei = 1e-18`) or Q64.96 `sqrtPriceX96` (`2^160`). Therefore `defi-core` enforces a **strict two-layer integer money boundary** with **zero `f64`** in pricing, sizing, gas, or risk math:

```rust
use alloy_primitives::{Address, I256, U256};

#[repr(u64)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ChainId {
    Ethereum = 1,
    Sonic = 146,
    Unichain = 130,
    Base = 8453,
    HyperEvm = 999,
    Arbitrum = 42161,
}

/// Immutable token metadata verified on startup (never assumed!).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TokenMeta {
    pub chain: ChainId,
    pub address: Address,
    pub decimals: u8,              // 6 (USDC), 8 (WBTC), 18 (WETH/HYPE) — strictly validated <= 36
    pub is_fee_on_transfer: bool,  // Hard-rejected by default unless strategy explicitly opts in
    pub is_rebasing: bool,         // Hard-rejected by default (e.g., stETH)
}

/// Exact unsigned on-chain atomic units (wei / raw ERC-20 base units).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default, Serialize, Deserialize)]
pub struct RawAmount(pub U256);

/// Exact signed delta in atomic units (PnL / balance diff in native token decimals).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default, Serialize, Deserialize)]
pub struct SignedAmount(pub I256);

/// Explicit native gas & fee types (wei / gwei).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default, Serialize, Deserialize)]
pub struct Wei(pub u128);

/// Signed integer basis points (`10_000 = 100.00%`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default, Serialize, Deserialize)]
pub struct Bps(pub i32);

/// USD-denominated exact 1e-8 quote value bridging directly into `mm_core` & `mm_risk::HardRiskGuard`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default, Serialize, Deserialize)]
pub struct UsdE8(pub i128);
```

**Non-negotiable conversion invariants (`defi-core`):**
- `RawAmount::to_usd_e8_checked(decimals: u8, token_price_usd_e8: i64) -> Result<UsdE8, MathError>`: uses `U256` full-width multiplication then divides by `10^decimals` (rounding **down** for expected proceeds/profit and **up** for cost/slippage/gas — conservative rounding in both directions!).
- Never silently truncate `U256 -> i64`/`i128` (`try_into()` fails loudly with `MathError::Overflow`).
- Never mix two `RawAmount` values with different `TokenMeta.decimals` without explicit normalization.

### 6.3 Core Shared Traits (`crates/defi-core/src/traits.rs`)

```rust
/// Normalized on-chain event stamped with `mm_core::EventTimings`
/// (`wire_recv_mono_ns` stamped BEFORE JSON parsing).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DefiEvent {
    pub chain: ChainId,
    pub block_number: u64,
    pub block_hash: B256,
    pub block_timestamp_s: u64,
    pub base_fee_wei: Wei,
    pub timings: mm_core::EventTimings,
    pub payload: DefiPayload,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum DefiPayload {
    NewHead { parent_hash: B256, gas_used: u64, gas_limit: u64 },
    StateBatch { updates: Vec<StateUpdate> }, // Decoded Multicall3 pool/vault/oracle snapshots
    LogEvent { address: Address, topics: Vec<B256>, data: Bytes, tx_hash: B256, log_index: u64 },
    CexRef(mm_core::NormalizedEvent),         // Optional CEX/Hyperliquid L1 reference tick!
    RpcHealth { provider_id: u8, status: RpcStatusKind },
}

/// Strategy-emitted execution intent (either atomic on-chain tx or cross-domain leg pair).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DefiTxIntent {
    pub strategy_id: &'static str,
    pub chain: ChainId,
    pub target_block: u64,
    pub max_valid_block: u64,           // Expiry block: never land stale tx!
    pub to: Address,
    pub calldata: Bytes,
    pub value_wei: Wei,
    pub gas_limit: u64,
    pub max_fee_per_gas: Wei,
    pub max_priority_fee_per_gas: Wei,
    pub expected_gross_profit_usd_e8: UsdE8,
    pub estimated_gas_cost_usd_e8: UsdE8,   // L2 execution + L1 data fee + priority fee
    pub estimated_flash_fee_usd_e8: UsdE8,
    pub notional_usd_e8: UsdE8,
    pub min_out_guard: Option<(Address, RawAmount)>,
    pub broadcast_mode: BroadcastMode,  // PublicFanout | MevProtectOnly | FlashbotsBundle
}

/// Pure, synchronous, deterministic strategy trait (zero I/O, zero `SystemTime::now()`).
/// Identical code runs in `mm defi replay`, `mm defi shadow`, and `mm defi run`!
pub trait DefiStrategy: Send {
    fn id(&self) -> &'static str;
    fn required_chains(&self) -> &'static [ChainId];
    /// Multicall3 read specs needed whenever a new head arrives on `chain`.
    fn state_read_specs(&self, chain: ChainId) -> &[MulticallReadSpec];
    /// Evaluates normalized event + current monotonic time; pushes zero or more candidate intents.
    fn on_event(&mut self, event: &DefiEvent, out: &mut Vec<DefiTxIntent>);
    /// Receives confirmation, revert receipt, or dropped-tx notification.
    fn on_tx_outcome(&mut self, outcome: &TxOutcome);
}

/// Async execution seam (PaperShadowExecutor, RevmShadowExecutor, LiveEvmExecutor).
#[async_trait]
pub trait DefiExecutor: Send + Sync {
    async fn simulate(&self, intent: &DefiTxIntent) -> Result<SimOutcome, DefiExecError>;
    async fn submit(&self, intent: &DefiTxIntent) -> Result<TxSubmissionAck, DefiExecError>;
    async fn poll_outcomes(&self) -> Result<Vec<TxOutcome>, DefiExecError>;
    async fn emergency_cancel_pending(&self, chain: ChainId) -> Result<(), DefiExecError>;
}
```

> Notice `DefiPayload::CexRef(mm_core::NormalizedEvent)`! This lets any DeFi strategy (e.g., HyperEVM <-> Hyperliquid L1 basis, or CEX-oracle lag) consume live deduplicated feeds from existing `crates/ingest` (`MultiConnRacer`) through the exact same synchronous `on_event` seam!

### 6.4 `HardRiskGuard` + `AtomicProfitGuard` Structural Invariants

Just as [`crates/execution/src/guarded.rs`](../../crates/execution/src/guarded.rs) wraps any `ExecutionGateway` in a non-bypassable `RiskGuardedGateway`, `crates/defi-core` wraps any `DefiExecutor` in **`GuardedDefiExecutor<E>`** (private inner executor so no strategy can bypass risk!). Every `DefiTxIntent` MUST pass all 10 integer-checked gates before signing or broadcast:

1. **Halt / Dead-Man's Switch Latch:** Reject unconditionally if `is_halted()` OR monotonic age since last healthy `NewHead` on `intent.chain` exceeds `heartbeat_timeout_ns` (reusing `mm_risk::HardRiskGuard` kill-switch semantics).
2. **Block Freshness & Expiry Gate:** Reject if `current_head_block > intent.max_valid_block` OR `now_mono_ns - head_wire_recv_mono_ns > max_state_age_ns`.
3. **RPC Quorum / Divergence Gate:** Require at least `min_healthy_ws_providers` (default 1 for single-provider chains, 2 for multi-provider) and reject if active RPCs diverge in head height by `> max_head_skew_blocks` (default 2).
4. **Atomic Net-Profit Floor (`AtomicProfitGuard`):**
   $$\text{net\_profit\_e8} = \text{expected\_gross\_profit\_usd\_e8} - \text{estimated\_gas\_cost\_usd\_e8} - \text{estimated\_flash\_fee\_usd\_e8} \ge \text{min\_net\_profit\_usd\_e8}$$
   AND `net_profit_bps >= min_net_profit_bps` (all integer math; conservative rounding!).
5. **Gas & Fee Ceiling:** `estimated_gas_cost_usd_e8 <= max_gas_usd_per_tx_e8`, `max_fee_per_gas <= max_gas_price_wei`, and `gas_limit <= max_gas_limit`.
6. **Notional & Inventory Caps (bridged to `mm_risk::RiskLimits`):** `intent.notional_usd_e8 <= max_tx_notional_usd_e8`, plus cumulative open inventory across non-atomic legs `<= max_strategy_inventory_usd_e8`.
7. **Pre-Broadcast `eth_call` Simulation Gate (Mandatory unless explicitly waived for pure-atomic on-chain revert-guarded contract):** Simulate against `latest` (or `pending`) and verify zero revert + simulated balance delta `>= min_net_profit_usd_e8`.
8. **Revert-Budget & Consecutive-Failure Circuit Breaker:** Track realized gas burned on reverted transactions (`daily_gas_burn_usd_e8 <= max_daily_gas_burn_usd_e8`) and latch `HALT` permanently (requiring operator reset) after `max_consecutive_reverts` (default `3`) or `daily_realized_loss_e8 >= max_daily_loss_e8`.
9. **Tx Rate & Nonce Lock-Out:** Sliding-window tx cap (`max_txs_per_window` in `rate_window_ns`) AND **strict in-flight nonce semaphore** (`max_pending_nonces = 1` per hot wallet by default) so a stuck/underpriced tx can never queue up cascading nonces or double-spend gas.
10. **Token & Approval Hygiene:** Reject tokens flagged `is_fee_on_transfer` or `is_rebasing` unless explicitly allow-listed in strategy config; never issue unlimited `U256::MAX` ERC-20 approvals automatically (exact-amount or bounded allowance caps only).

### 6.5 Config Schema & Per-Strategy Account / Env-Var Isolation

No private keys, RPC API keys, or wallet seeds ever appear in YAML configs, CLI args, logs, or error strings (enforced by `Zeroize` + custom `Debug` redaction on `LocalEvmSigner`).

#### Example Config: `config/defi_engine.example.yaml`
```yaml
# No secrets here. Private keys & paid RPC API keys come strictly from env vars.
mode: shadow # replay | shadow | live
strategy: <strategy_name>
chain: hyperevm # ethereum | base | arbitrum | sonic | unichain | hyperevm

# Env var name holding the 32-byte hex private key for THIS strategy's isolated hot wallet.
# Ignored in `replay` and `shadow` modes (zero key required to test/shadow!).
signer_key_env: DEFI_STRAT_EXAMPLE_PRIVATE_KEY
# Optional expected public address check: startup fails loudly if derived address != expected.
expected_wallet_address: "0x0000000000000000000000000000000000000000"

rpc:
  # Env var overrides (comma-separated) take precedence over public defaults below:
  ws_urls_env: DEFI_HYPEREVM_WS_URLS
  http_urls_env: DEFI_HYPEREVM_HTTP_URLS
  ws_urls:
    - "wss://rpc.purroofgroup.com"
    - "wss://hyperliquid.drpc.org"
  http_urls:
    - "https://rpc.hyperliquid.xyz/evm"
    - "https://rpc.purroofgroup.com"
    - "https://hyperliquid.drpc.org"
  connect_timeout_ms: 5000
  request_timeout_ms: 3000
  eth_call_hedge_delay_ms: 180
  max_429_cooldown_ms: 60000
  tcp_nodelay: true
  busy_poll_us: 50

risk_config: config/defi_risk.example.yaml
recording_dir: ./recordings/defi
```

#### Example Risk Config: `config/defi_risk.example.yaml`
```yaml
# Exact fixed-point 1e-8 USD units ($1.00 = 100_000_000) and monotonic nanoseconds.
max_tx_notional_usd_e8: 100000000000         # $1,000.00 max single tx notional
max_strategy_inventory_usd_e8: 250000000000  # $2,500.00 max open non-atomic inventory
max_daily_loss_e8: 10000000000               # $100.00 hard daily loss kill-switch
max_daily_gas_burn_usd_e8: 2500000000        # $25.00 max daily gas burned on reverts/txs
max_gas_usd_per_tx_e8: 200000000             # $2.00 max gas per tx
min_net_profit_usd_e8: 50000000              # $0.50 minimum net profit after ALL fees
min_net_profit_bps: 15                       # 15 bps minimum net edge
max_slippage_bps: 30                         # 30 bps hard slippage collar
max_consecutive_reverts: 3                   # Latch HALT after 3 consecutive reverts
max_pending_nonces: 1                        # Strict 1-in-flight nonce per hot wallet
max_txs_per_window: 5
rate_window_ns: 60000000000                  # 5 txs / 60s
max_state_age_ns: 4000000000                 # Reject if head snapshot > 4s old
heartbeat_timeout_ns: 15000000000            # Dead-man's switch at 15s silence
max_head_skew_blocks: 2                      # Halt if racing RPCs diverge > 2 blocks
require_eth_call_sim: true                   # Mandatory pre-broadcast eth_call check
```

#### Account & Operational Isolation Model (What Eriks Needs to Create Later)
- **One Dedicated Hot Wallet Per Strategy:** Strategy A uses `DEFI_STRAT_A_PRIVATE_KEY`, Strategy B uses `DEFI_STRAT_B_PRIVATE_KEY`, etc.
  - **Why:** Eliminates cross-strategy EVM nonce collisions, isolates blast radius to the funded wallet balance (e.g., `$500–$2,500` initial pilot cap per strategy), and makes on-chain PnL attribution trivial via wallet address!
- **Zero Keys Required for Replay & Shadow:** `mm defi record`, `mm defi replay`, and `mm defi shadow` operate 100% read-only with **zero private keys**.
- **Optional Paid RPC Keys (Tiered Upgrade Path):** Free public RPCs (`publicnode`, `purroofgroup`, `rpc.hyperliquid.xyz/evm`, `drpc`, `tenderly-gateway`, `rpc.flashbots.net`) are sufficient for Wave 2/3 recording, replay, and shadow verification. Before flipping any strategy from `shadow` to `live`, Eriks only needs to fund the strategy's isolated hot wallet and optionally set `DEFI_<CHAIN>_WS_URLS` / `DEFI_<CHAIN>_HTTP_URLS` with a dedicated Alchemy/QuickNode/Helius/dedicated-node key to eliminate public-tier 429 risk.

---

## 7. Raw Data & Script Inventory

All files strictly contained inside `research/defi/scripts/squad6/`, `research/defi/raw/squad6/`, and this report:

- **Scripts:**
  - [`research/defi/scripts/squad6/bench_http_rpc.py`](scripts/squad6/bench_http_rpc.py) — 30-endpoint warm HTTP keep-alive + Multicall3 `eth_call` benchmark.
  - [`research/defi/scripts/squad6/bench_extra_endpoints.py`](scripts/squad6/bench_extra_endpoints.py) — Supplemental HTTP RPCs, Sui GraphQL, and HyperEVM WS upgrade probe.
  - [`research/defi/scripts/squad6/bench_ws_race.py`](scripts/squad6/bench_ws_race.py) — Multi-provider WS `newHeads` race (Base, Arbitrum, Sonic, Ethereum, Unichain) + HL `allMids`.
  - [`research/defi/scripts/squad6/bench_hyperevm_hl_ws.py`](scripts/squad6/bench_hyperevm_hl_ws.py) — HyperEVM 2-way WS `newHeads` race + Hyperliquid L1 3-connection `trades` race.
  - [`research/defi/scripts/squad6/audit_crates.py`](scripts/squad6/audit_crates.py) — Crates.io API dependency, MSRV, edition, and TLS/C-dep audit across 21 crates.
- **Raw Artifacts (all compact, `< 90 KB` each):**
  - [`research/defi/raw/squad6/http_rpc_bench.json`](raw/squad6/http_rpc_bench.json) (43 KB)
  - [`research/defi/raw/squad6/extra_endpoints_bench.json`](raw/squad6/extra_endpoints_bench.json) (5.9 KB)
  - [`research/defi/raw/squad6/ws_race_summary.json`](raw/squad6/ws_race_summary.json) (12 KB)
  - [`research/defi/raw/squad6/ws_race_events.jsonl`](raw/squad6/ws_race_events.jsonl) (86 KB)
  - [`research/defi/raw/squad6/hyperevm_and_hl_ws_race.json`](raw/squad6/hyperevm_and_hl_ws_race.json) (2.4 KB)
  - [`research/defi/raw/squad6/crates_io_audit.json`](raw/squad6/crates_io_audit.json) (26 KB)
