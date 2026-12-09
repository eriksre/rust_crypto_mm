# Squad 6: Execution Hardening, `$30–$40` Risk Cap, Zero-Lock-In Hosting & Dual-Track Loop Architecture ("The Operators")

**Date (UTC):** 2026-12-09 (local 2026-12-10 AEDT)  
**Git HEAD Audited:** `6ab045c` (including `3188868` DeFi Wave 4A & `33be10b` pricing/replay/ingest overhaul)  
**Scope:** Strictly read-only audit of execution/risk/CLI/infra/telemetry crates, live public cloud pricing APIs, local zstd tick compression benchmarks, and git review-fix history. Zero Rust crates, configs, `knowledge/*.md`, or EC2 hosts modified.

---

## 1. Method & Provenance

| Artifact / Check | Command / Source | UTC Timestamp | Vantage | Sample Size (`N`) | Saved Raw Evidence |
|---|---|---|---|---|---|
| **Execution, Risk & CLI Code Audit** | Direct line-by-line read of `crates/execution/src/{gate,lighter,guarded,paper,ws_util}.rs`, `crates/risk/src/{guard,ledger,limits}.rs`, `crates/core/src/{traits,order}.rs`, `crates/defi-rpc/src/{hyperliquid_executor,live_executor}.rs`, `crates/defi-evm/src/protocols/hyperliquid.rs`, `crates/defi-core/src/{risk,events}.rs`, `crates/cli/src/{main,observability,commands/{shadow,defi,record,ship}}.rs`, `infra/aws/{main.tf,systemd/*,host_accounts.sh,ship_r2.sh}`, `infra/cloudflare/{migrations/*,src/index.ts}`, `scripts/{run_research_cycle,sync_from_r2,run_tokyo_probe}.sh`, `scripts/secrets/README.md` | 2026-12-09T14:23Z | Local checkout (`6ab045c`) | 30+ source files | Cited by exact `path:line` below |
| **Live Cloud Pricing Sweep** | `python3 research/cex/scripts/squad6/fetch_cloud_pricing.py` querying: (1) AWS Price List API (`aws pricing get-products`, Linux Shared On-Demand) across 5 instance types × 7 regions; (2) Vultr Public API v2 (`/v2/plans`, `/v2/plans-metal`, `/v2/regions`); (3) Azure Retail Prices API (`prices.azure.com/api/retail/prices`) across 3 SKUs × 6 regions | 2026-12-09T14:27:12Z | Sydney AU -> Public Cloud APIs | 34 AWS region-SKUs, 14 Vultr VPS plans, 5 Vultr bare-metal plans, 17 Azure region-SKUs (`errors=0`) | [`research/cex/raw/squad6/cloud_pricing_measured.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/cex/raw/squad6/cloud_pricing_measured.json) (20.5 KB) |
| **Non-API Cloud Pricing & EOL Check** | Public web search for Hetzner Cloud (`CCX23`/`CCX33`), DigitalOcean CPU-Optimized 4 vCPU, GCP (`c3-standard-4`/`c4-standard-4`), and Equinix Metal EOL status (`Hetzner /v1/server_types` returned HTTP 401 `unauthorized: token is required` — recorded loudly, not coerced) | 2026-12-09T14:27Z | Sydney AU -> Web | 4 providers (tagged `[ASSUMPTION]` except confirmed Equinix EOL) | Summarized in §3.2 |
| **Zstd Compression & AWS Egress Benchmark** | `python3 research/cex/scripts/squad6/benchmark_egress_compression.py` + `target/release/mm inspect --input recordings/live_proof --json` on real binary tick capture `recordings/live_proof/ticks_01796749010401999000_000000.mmtick.zst` (24.643s, 18 venues, 3 symbols) + exact math on Tokyo 6-symbol baseline (`19.16 MiB / 90s`, `kraken-futures` = 38.5%) | 2026-12-09T14:27:28Z | Local Apple Silicon Mac | 164,438 real ticks (`14.90 MB` uncompressed) × 7 zstd levels (`1,3,6,9,12,15,19`) + 8 egress scenarios | [`research/cex/raw/squad6/egress_compression_measured.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/cex/raw/squad6/egress_compression_measured.json) (5.4 KB) |
| **Git Review-Fix Mistake Audit** | `python3 research/cex/scripts/squad6/audit_git_mistakes.py` over all 9 adversarial review/hardening commits (`b2a699d`, `2ab96c8`, `72a0776`, `2662591`, `4eb19d2`, `ce9cece`, `b6a4f98`, `9202fc9`, `3188868`) | 2026-12-09T14:28Z | Local git repo | 9 review-fix commits (~100+ individual review findings) | [`research/cex/raw/squad6/git_mistake_taxonomy.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/cex/raw/squad6/git_mistake_taxonomy.json) (9.4 KB) |

**Explicit API / Access Failures Recorded Loudly:**
- `GET https://api.hetzner.cloud/v1/server_types` -> `401 unauthorized: {"error":{"code":"unauthorized","message":"token is required"}}`. Hetzner prices below are therefore explicitly tagged `[ASSUMPTION]` from public price tables.
- `c7a.xlarge` returned **0 offers** in `ap-northeast-2` (Seoul) from AWS Price List API — confirming `infra/aws/profiles/seoul-c8g.tfvars` (`c7a` is unavailable in Seoul).
- `.claude/` and `.agents/` do **not** exist in the repo yet (`ls` returned `No such file or directory`).

---

## 2. Traps, Dead Ends & Unsafe Paths Ruled Out (`REFUTED`)

| Trap / Assumption | Verdict | Concrete `[MEASURED]` Evidence & Why It Fails |
|---|---|---|
| **1. Deploying existing `GateExecutionGateway`, `LighterExecutionGateway`, or `LiveHyperliquidExecutor` to a `$30–$40` live canary as-is** | **`REFUTED` (UNSAFE — CAPITAL LOSS BUG)** | **`RiskGuardedGateway::poll_reports()`** ([guarded.rs:250-252](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/crates/execution/src/guarded.rs:250)) NEVER calls `guard.on_fill()`, **`LighterExecutionGateway`** ([lighter.rs:1601-1666](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/crates/execution/src/lighter.rs:1601)) has **ZERO fill parsing** (`update/account_orders` is subscribed and discarded!), and **`LiveHyperliquidExecutor::emergency_cancel_pending()`** ([hyperliquid_executor.rs:338-346](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/crates/defi-rpc/src/hyperliquid_executor.rs:338)) is an empty **`Ok(())` no-op** while passive `Alo` resting fills are never tracked! Running any of the three live today would leave the `$30–$40` kill-switch blind or unable to cancel resting quotes. |
| **2. Relying on in-memory `max_daily_loss_e8` + `mm-engine.service` `Restart=on-failure` for a `$30–$40` experiment cap** | **`REFUTED`** | `HardRiskGuard` ([guard.rs:170-182](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/crates/risk/src/guard.rs:170)) defaults `max_daily_loss_e8` to **`$250`** ([limits.rs:92](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/crates/risk/src/limits.rs:92)) and holds zero on-disk state. `mm-engine.service` ([mm-engine.service:42](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/infra/aws/systemd/mm-engine.service:42)) sets `Restart=on-failure` (`StartLimitBurst=5` / 120s). A crash/restart or UTC midnight rollover ([risk.rs:592-608](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/crates/defi-core/src/risk.rs:592)) resets loss to `$0`, letting a broken strategy lose **`5 × $35 = $175+`** in 2 minutes. |
| **3. Relying on `HardRiskGuard::check_batch_detailed` to cap resting open-order exposure across sequential `submit()` calls** | **`REFUTED`** | `pending_buys` and `pending_sells` ([guard.rs:435-436](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/crates/risk/src/guard.rs:435)) are local `HashMap`s created fresh per `check_batch_detailed()` call. Ten separate `$500` bids submitted one-by-one each see `base_pos = 0` and pass a `$500` symbol cap, stacking `$5,000` of resting exposure. |
| **4. Bumping `zstd_level` alone (or dropping Kraken alone) to fit 24/7 AWS Tokyo capture under 100 GB/mo free egress** | **`REFUTED`** | `[MEASURED]` On 164,438 real ticks (`14.90 MB` raw), `zstd-3` -> `zstd-9` saves only **5.28%** (`82.6 MiB/s`), `zstd-15` saves only **6.10%** (`14.0 MiB/s`), and `zstd-19` saves **14.44%** at an unusable `4.8 MiB/s`. On the Tokyo `19.16 MiB / 90s` baseline (**578.6 GB/mo**, `$54.56/mo` egress), pruning `kraken-futures` (38.5%) + `zstd-9` still emits **337.1 GB/mo** (`$27.03/mo` egress) — **3.4× over** AWS's 100 GB free tier. |
| **5. Using Equinix Metal for non-AWS bare-metal colocation** | **`REFUTED` (DEAD PROVIDER)** | Equinix Metal reached hard End-of-Life on **June 30, 2026** (all servers/APIs permanently terminated; support ended Sept 30, 2026). Do not plan or architect around Equinix Metal. |
| **6. Picking AWS `c7i.xlarge` (Intel) over `c7a.xlarge` / `c8g.xlarge` to save ~$25/mo** | **`REFUTED` (SMT TRAP)** | `c7i.xlarge` exposes 4 vCPUs backed by **2 physical cores × 2 hyperthreads (SMT)**, putting hot trading cores on SMT siblings of housekeeping core 0 (NIC IRQs + R2 shipper). Both `c7a.xlarge` (AMD Genoa) and `c7g`/`c8g.xlarge` (Graviton3/4) provide **4 physical cores with zero SMT**, and `c8g.xlarge` (`$146.09/mo` Tokyo) is even cheaper than `c7i.xlarge` (`$164.03/mo`)! |
| **7. Running `GateExecutionGateway` against its current default REST URL** | **`REFUTED` (22× SLOWER)** | `GATE_DEFAULT_REST_BASE` ([gate.rs:29](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/crates/execution/src/gate.rs:29)) points to `https://api.gateio.ws` (`14.34 ms` warm TTFB from Tokyo per `M-011`) instead of `https://fx-api.gateio.ws` (`0.65 ms` warm TTFB — **22× faster**). |

---

## 3. Top Findings & Concrete Operational Architecture

### 3.1 Live Execution & Risk Audit (Commits `3188868` & `33be10b`)

#### A. What Can Be Reused Directly (High-Leverage Assets Already Built)
1. **Hyperliquid L1 EIP-712 Signer & Executor (`mm_defi_evm::protocols::hyperliquid` + `mm_defi_rpc::hyperliquid_executor::LiveHyperliquidExecutor`):**
   - **Direct reuse for BOTH HyperCore (`asset_id` `0..9999`) AND HIP-3 (`100_000 + perp_dex_index * 10_000 + asset_index`)** — Hyperliquid L1 uses the exact same MessagePack + `keccak256` `connectionId` + EIP-712 `Agent` (`chainId = 1337`, `source = "a"` mainnet / `"b"` testnet) signing protocol across HyperCore and HIP-3!
   - Pure-Rust, zero-`f64` wire formatting ([hyperliquid.rs:100-125](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/crates/defi-evm/src/protocols/hyperliquid.rs:100)), RFC 6979 deterministic ECDSA verified with address recovery tests, `AtomicU64` strictly monotonic ms nonces, `vault_address` + `expires_after_ms`, and wiremock tests covering fills, resting orders, and ALO rejections ([hyperliquid_executor.rs:436-553](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/crates/defi-rpc/src/hyperliquid_executor.rs:436)).
   - **Credentials already live & trade-only:** [`scripts/secrets/README.md`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/scripts/secrets/README.md) confirms `HL_API_WALLET_PRIVATE_KEY` (valid until `2027-06-07`, cannot withdraw) + `HL_ACCOUNT_ADDRESS` AND `BYBIT_API_KEY`/`BYBIT_API_SECRET`/`BYBIT_SUB_UID` (AI sub-account, cannot withdraw, valid until `2027-03-09`) are already stored in macOS Keychain -> `.env.local` -> AWS Secrets Manager -> `/etc/mm/trading.env`.
2. **Non-Bypassable Structural Risk Wrappers:**
   - `RiskGuardedGateway<G, HardRiskGuard>` ([guarded.rs:23-253](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/crates/execution/src/guarded.rs:23)) keeps `inner: G` private, enforces strict lock order (`self.guard -> self.state`), never holds mutexes across `.await`, and uses exact `i64`/`i128` `1e-8` fixed-point math in `PositionLedger` ([ledger.rs:23-319](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/crates/risk/src/ledger.rs:23)).
   - `DefiRiskGuard` ([risk.rs:103-132](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/crates/defi-core/src/risk.rs:103)) already defaults `max_daily_loss_e8` to **`$35.00`** (`3_500_000_000`), enforces combined realized + MTM unrealized loss, isolates per-venue heartbeats (`ExecutionVenue::HyperliquidL1`, `Cex`, `Evm(chain)`), and rolls back reservations on failure.
3. **Gate & Lighter Cryptographic/Transport Foundations:**
   - `GateExecutionGateway` ([gate.rs](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/crates/execution/src/gate.rs)): typed `RawValue` HMAC-SHA512 WS API signing, bounded CID dedup (`10_000`), fail-closed `quanto_multiplier` checks, REST position/order reconciliation helpers.
   - `LighterExecutionGateway` ([lighter.rs](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/crates/execution/src/lighter.rs)): all 3 native signer binaries (`signer-amd64.so`, `signer-arm64.so`, `signer-arm64.dylib`) present in `libs/lighter/`, ELF/Mach-O magic validation, dedicated OS FFI worker thread, commit-on-confirm `NonceManager`, integer monotonic `SendTxRateLimiter` with code `23000` cooldown, rate-limit-bypassing chunked `cancel_all`.
4. **Host & Secrets Security (`1721bb6`, `6b880f4`, `9202fc9`, `f2689ce`):**
   - Per-service nologin accounts (`mm-engine` owns `/var/lib/mm/state` `0700` exclusively), IMDSv2 `ip rule uidrange` fence, zero hot-path seccomp/BPF overhead, zero-SSH SSM deploy pipeline.

#### B. Exact Blockers to Fix Before ANY `$30–$40` Live Canary Run

| # | Venue / Component | Exact Code Location | Concrete Bug / Gap | Mandatory Fix Before Live Canary |
|---|---|---|---|---|
| **B1** | **CLI (`mm trade` & `mm defi run`)** | [`crates/cli/src/main.rs:25-62`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/crates/cli/src/main.rs:25); [`crates/cli/src/commands/defi.rs:467-471`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/crates/cli/src/commands/defi.rs:467) | No `mm trade` CEX/CLOB-DEX live command exists; `mm defi run` unconditionally `bail!`s after preflight validation. | Implement `mm trade` (wrapping `RiskGuardedGateway`) AND wire `LiveHyperliquidExecutor` into both `mm defi run` (for HIP-3) and an `ExecutionGateway` adapter (for HyperCore CEX/DEX strategies). Require `--i-accept-live-risk --experiment-id <id> --signoff-file <path>`. |
| **B2** | **Core Trait & `RiskGuardedGateway`** | [`crates/core/src/order.rs:103-114`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/crates/core/src/order.rs:103); [`crates/execution/src/guarded.rs:233,250-252`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/crates/execution/src/guarded.rs:250) | (1) `RiskGuardedGateway::poll_reports()` forwards reports without feeding fills into `HardRiskGuard::on_fill()`, so live position & PnL stay `0`! (2) `ExecutionReport` lacks `side`, `is_maker`, and `last_fill_qty`/`last_fill_price` (only has cumulative `filled_qty`). (3) `let _ = self.dispatch_cancel_all(...)` ignores `cancel_all` errors while latching `cancel_all_dispatched = true`, preventing retry! | Add `async fn poll_fills(&self) -> Result<Vec<Fill>, GatewayError>` to `ExecutionGateway` (or enrich `ExecutionReport` with `Option<Fill>`). Make `RiskGuardedGateway::poll_fills()` / `poll_reports()` atomically apply every `Fill` to `HardRiskGuard::on_fill()`, check the loss latch immediately, and retry failed `cancel_all` on a 1s background timer until confirmed 0 open orders. |
| **B3** | **`HardRiskGuard` & `DefiRiskGuard` (`$30–$40` Cap)** | [`crates/risk/src/limits.rs:92`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/crates/risk/src/limits.rs:92); [`crates/risk/src/guard.rs:170-182,435-436`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/crates/risk/src/guard.rs:435); [`crates/defi-core/src/risk.rs:592-608`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/crates/defi-core/src/risk.rs:592); [`mm-engine.service:42`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/infra/aws/systemd/mm-engine.service:42) | (1) Default `max_daily_loss_e8 = $250` (not `$35`). (2) No cross-restart or cross-midnight **cumulative experiment loss cap**. (3) `Restart=on-failure` auto-restarts into a fresh `$0` PnL guard. (4) Resting open-order exposure is not tracked across separate `submit()` calls (`pending_buys`/`pending_sells` are batch-local). (5) No venue-equity reconciliation cross-check. | See **§3.1.C** below for exact persistent Experiment Loss-Cap Latch + Venue Equity Cross-Check + Open-Order Reservation design. |
| **B4** | **Hyperliquid (`LiveHyperliquidExecutor` + `hyperliquid.rs`)** | [`hyperliquid_executor.rs:158,284-312,338-346`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/crates/defi-rpc/src/hyperliquid_executor.rs:338); [`hyperliquid.rs:305-318`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/crates/defi-evm/src/protocols/hyperliquid.rs:305); [`risk.rs:1501`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/crates/defi-core/src/risk.rs:1501) | (1) `emergency_cancel_pending()` is a **no-op** (`Ok(())`) AND `GuardedDefiExecutor::poll_outcomes()` only iterates EVM `g.chains.keys()`. (2) Zero resting fill tracking (`userFills`/`orderUpdates` WS unimplemented — passive `Alo` fills are invisible!). (3) Uses `estimated_fee_usd_e8` and `inventory_delta = 0`, never releasing `open_inventory_usd_e8` on close! (4) No `scheduleCancel` exchange-side dead-man's switch. (5) No 5-sig-fig / `szDecimals` tick quantization, no `cloid`, no `Gtc` mapping. (6) `position_is_long` silently defaults to `true` (`unwrap_or(true)`). (7) Must query `/info` using `HL_ACCOUNT_ADDRESS` (hot wallet), NOT `signer.address()` (API agent wallet), and verify perp USDC balance vs spot balance. | (1) Track live resting `(asset_id, oid/cloid)` + fetch `/info openOrders` in `emergency_cancel_pending()` and send batch `Cancel` + `scheduleCancel` (refreshed every 5s with `time = now + 15s`!). (2) Add private WS subscriber for `userFills` + `orderUpdates` keyed by `HL_ACCOUNT_ADDRESS`. (3) Compute actual fill PnL/fees + release `open_inventory_usd_e8` on closing fills. (4) Add dynamic startup loader for `/info meta` + `perpDexs` + `szDecimals` + 5-sig-fig price rounder. (5) Fail loudly if `position_is_long` is unknown on `UpdateIsolatedMargin`. |
| **B5** | **Lighter (`LighterExecutionGateway`)** | [`crates/execution/src/lighter.rs:497-503,1435-1549,1601-1666,2063-2067`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/crates/execution/src/lighter.rs:1601) | (1) **ZERO fill parsing**: subscribes to `account_orders` but `handle_ws_frame()` drops it and never emits `Filled`/`PartiallyFilled` or `Fill`s! (2) One-shot WS connection with no reconnect loop and no refresh of the 600s auth token. (3) `TimeInForce::Fok` silently mapped to `Ioc` (`0`). (4) `cancel()` silently falls back to `client_order_id` when `order_index` hasn't arrived yet. (5) Startup `reconcile_positions()` / `reconcile_active_orders()` not wired into `HardRiskGuard`. | (1) Parse `update/account_orders` + subscribe `account_all_trades/{acct}` -> emit exact `Fill`s + terminal/partial `ExecutionReport`s. (2) Add supervised WS reconnect loop with auth-token refresh every 300s + post-reconnect `reconcile_nonce()` & `reconcile_active_orders()`. (3) Return `GatewayError::InvalidRequest` for unsupported `Fok` (fail loud, never coerce). (4) Fail loud or queue-until-ack if `order_index` is unknown on `cancel()`. |
| **B6** | **Gate.io (`GateExecutionGateway`)** | [`crates/execution/src/gate.rs:29,430,774,840-860,959-987`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/crates/execution/src/gate.rs:959) | (1) Default REST URL is `api.gateio.ws` (14.34 ms) instead of `fx-api.gateio.ws` (0.65 ms, 22× faster). (2) One-shot WS reader/writer with no reconnect loop. (3) Every `futures.usertrades` frame is unconditionally marked `OrderStatus::Filled` (terminal) even for partial fills, strips sign from `trade.size.abs()`, and silently defaults bad `fee` via `.unwrap_or(0)`! (4) `order_price_round` tick size is parsed then discarded — prices are not quantized. (5) No `futures.orders` WS subscription (external cancels/liquidations invisible). | (1) Default `GATE_DEFAULT_REST_BASE` to `https://fx-api.gateio.ws`. (2) Add supervised WS reconnect + re-login + REST reconciliation on reconnect. (3) Subscribe `futures.orders` alongside `futures.usertrades`, preserve signed `side` (`size > 0` => `Bid`, `< 0` => `Ask`), emit `Fill`s with exact incremental qty and fail-closed fee parse error counter. (4) Store `order_price_round_e8` in `GateContractMeta` and quantize prices safely (floor bids, ceil asks or reject off-tick). |
| **B7** | **Bybit (Missing Gateway)** | `crates/execution/src/` (absent) vs [`scripts/secrets/README.md:12`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/scripts/secrets/README.md:12) | `BYBIT_API_KEY` / `BYBIT_API_SECRET` / `BYBIT_SUB_UID` (AI sub-account) are already provisioned, yet no `BybitExecutionGateway` exists in `crates/execution/`. | Note: Check AU derivatives eligibility with Squad 1 before building Bybit perp execution (spot vs perp split; Bybit AI sub-account may be spot-only or restricted for AU residents `[ASSUMPTION]`). Prioritize **Hyperliquid (permissionless AU)** first, then **Gate / Lighter** once B1–B6 land. |

#### C. Concrete Design: Crash-Safe Cumulative `$30–$40` Experiment Loss Cap (`HardRiskGuard` + `mm trade`)

To enforce Eriks's hard **`$30–$40` max loss cap per experiment** across crashes, systemd restarts, UTC midnight rollovers, missed WS fills, and hidden funding/ADL charges, add a **3-layer defense** inside `mm-risk` + `mm-execution` + `mm-engine.service`:

1. **Persistent Atomic Experiment State File (`/var/lib/mm/state/exp_<experiment_id>.risk.json`, `0600 mm-engine:mm-engine`):**
   - Schema (all monetary fields integer `i128` at `1e-8` scale, zero `f64`):
     ```json
     {
       "schema_version": 1,
       "experiment_id": "exp-20261215-hl-xyz-01",
       "signoff_id": "eriks-20261215-approved",
       "max_experiment_loss_e8": 3500000000,
       "start_venue_equity_e8": 100000000000,
       "cumulative_realized_pnl_e8": 0,
       "cumulative_fees_e8": 0,
       "latest_unrealized_pnl_e8": 0,
       "latest_venue_equity_e8": 100000000000,
       "halted": false,
       "halt_reason": null,
       "updated_utc_ms": 1796800000000
     }
     ```
   - **Startup invariant:** `mm trade` MUST load `exp_<id>.risk.json` (or initialize it on first run ONLY when `--signoff-file` matches `experiment_id`, venue, strategy, capital ceiling, and `max_experiment_loss_e8 <= 40_00000000`). If `halted == true` on disk, **`mm trade` refuses to start (exit code `42`)** — even after reboot or manual restart! Only a **new `experiment_id` with new explicit Eriks sign-off** (or explicit `mm risk clear-latch --experiment-id ... --reason ...`) can run again.
   - **Write protocol:** fsync temp file + atomic `rename()` on EVERY fill, every venue-equity reconciliation tick (5–10s), and immediately on `latch_halt()` BEFORE calling `cancel_all` or exiting.
2. **Dual-Source Loss Latch (Un-cheat-able by Missed Fills or Hidden Funding):**
   - On every fill, MTM update, AND periodic 5s REST equity poll (`clearinghouseState.marginSummary.accountValue` on HL, `futures/{settle}/accounts` on Gate, `/api/v1/account` on Lighter):
     - `ledger_loss_e8 = -(cumulative_realized_pnl_e8 - cumulative_fees_e8 + latest_unrealized_pnl_e8)`
     - `venue_equity_loss_e8 = start_venue_equity_e8 - latest_venue_equity_e8` (fails closed if equity poll errors for `> 30s`!)
     - `effective_experiment_loss_e8 = max(ledger_loss_e8, venue_equity_loss_e8)`
   - If `effective_experiment_loss_e8 >= max_experiment_loss_e8` (e.g., `$35.00`):
     1. Atomically persist `halted = true` to disk (`fsync` + `rename`).
     2. Dispatch `cancel_all` (retried every 1s up to 10× until REST confirms 0 open orders).
     3. Optional emergency flatten (`AllowReduceOnly` IOC unwind if open position notional `> $20` and `halt_policy` permits, capped at fat-finger collar).
     4. Publish final `RiskState` (`halted: true`) to Cloudflare Worker `/api/telemetry`.
     5. Exit with **status code `42` (`EXIT_RISK_HALTED`)**.
3. **Systemd Non-Restartable Halt + Resting Open-Order Exposure Ledger:**
   - In `infra/aws/systemd/mm-engine.service`, add **`RestartPreventExitStatus=42`** (and for live canaries, prefer `Restart=no` or `StartLimitBurst=2` so a crash-loop never burns fees).
   - In `HardRiskGuard`, add a persistent `open_orders: HashMap<ClientOrderId, OpenOrderExposure>` updated on `submit` (pre-reserved before `.await`, rolled back on reject) and cleared on terminal `ExecutionReport` (`Filled`/`Canceled`/`Rejected`/`Expired`) — closing the sequential-submit exposure bypass in `guard.rs:435`.
   - **Capital Blast-Radius Defense in Depth (Venue Side):** Fund the HL hot wallet / Gate sub-account / Lighter account with **only the single experiment's margin** (e.g., `$500–$1,000` with `<= 2x` isolated leverage), and arm Hyperliquid's native **`scheduleCancel`** (15s exchange-side dead-man's switch) so even a total host power-loss cancels all resting orders automatically.

---

### 3.2 Global Zero-Lock-In Compute & AWS Egress Cost Model

All constraints enforced: **`<= $300/mo` total spend**, **ZERO lock-in** (strictly On-Demand / hourly / monthly cancel-anytime — no Savings Plans or RIs), **not locked to Tokyo or AWS**, minimal egress via Cloudflare R2 (free read egress).

#### A. Live Measured Cloud & Non-AWS Hosting Comparison (Zero Lock-In, 730 h/mo)

All **AWS**, **Vultr**, and **Azure** rows below are **`[MEASURED]`** live via public pricing APIs on `2026-12-09T14:27Z` ([`cloud_pricing_measured.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/cex/raw/squad6/cloud_pricing_measured.json)). **Hetzner**, **DigitalOcean**, and **GCP** rows are **`[ASSUMPTION]`** from public list prices (no anonymous JSON API).

| Provider & SKU | Cores / Arch / SMT | Included Egress | Tokyo | Singapore | Seoul | London | Dublin | Frankfurt | US East (VA/NJ) | Tag & Notes |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---|
| **AWS `c7a.xlarge`** | 4 phys AMD Genoa, **no SMT**, 8 GiB | 100 GB/mo free acct-wide, then `$0.09–$0.114/GB` | **$188.63** | **$172.78** | *N/A* | **$178.06** | **$160.78** | **$171.01** | **$149.85** | `[MEASURED]` Same-AZ Binance (`apne1-az4`, 0.20 ms); add ~$21/mo EBS(180 GiB)+IPv4 |
| **AWS `c8g.xlarge`** | 4 phys Graviton4 ARM, **no SMT**, 8 GiB | 100 GB/mo free, then `$0.09–$0.114/GB` | **$146.09** | **$133.79** | **$131.05** | **$137.88** | **$124.51** | **$132.42** | **$116.45** | `[MEASURED]` **Best AWS $/core value**; saves **$42.54/mo** vs `c7a.xlarge` in Tokyo! |
| **AWS `c7g.xlarge`** | 4 phys Graviton3 ARM, **no SMT**, 8 GiB | 100 GB/mo free, then `$0.09–$0.114/GB` | **$132.79** | **$121.62** | **$119.14** | **$125.34** | **$113.15** | **$120.38** | **$105.85** | `[MEASURED]` Saves **$55.84/mo** vs `c7a.xlarge` in Tokyo; `signer-arm64.so` ready |
| **AWS `c7g.2xlarge`** | 8 phys Graviton3 ARM, **no SMT**, 16 GiB | 100 GB/mo free, then `$0.09–$0.114/GB` | **$265.57** | **$243.24** | **$238.27** | **$250.68** | **$226.37** | **$240.75** | **$211.70** | `[MEASURED]` Scale box (8 isolated cores); +$21 EBS/IPv4 = `$287/mo` Tokyo (leaves `$0` for egress!) |
| **AWS `c7i.xlarge`** | 4 vCPU Intel (2 phys × **SMT**), 8 GiB | 100 GB/mo free | $164.03 | $150.23 | $147.17 | $154.83 | $139.81 | $148.70 | $130.31 | `[MEASURED]` **Avoid** (`REFUTED`: SMT sibling jitter + costlier than `c8g.xlarge`) |
| **Vultr `voc-c-4c-8gb-150s-amd`** | **4 dedicated AMD vCPU**, 8 GiB, 150 GB NVMe | **6 TB/mo included!** | **$90.00** | **$90.00** | **$90.00** | **$90.00** | *N/A* | **$90.00** | **$90.00** (NJ) | `[MEASURED]` **Flat global price, cancel anytime, $0 egress for 578 GB/mo R2 ticks!** |
| **Vultr `vhp-4c-8gb-amd`** | 4 High-Perf shared AMD vCPU, 8 GiB, 180 GB NVMe | **6 TB/mo included!** | **$48.00** | **$48.00** | **$48.00** | **$48.00** | *N/A* | **$48.00** | **$48.00** (NJ) | `[MEASURED]` Ultra-cheap 24/7 recorder/prober box (not for sub-ms live trading) |
| **Vultr Bare Metal `vbm-6c-32gb`** | **6 phys cores / 12t** Xeon E-2286G, 32 GiB | **5 TB/mo included!** | **$185.00** | **$185.00** | **$185.00** | **$185.00** | *N/A* | **$185.00** | **$185.00** (NJ) | `[MEASURED]` True bare metal (zero hypervisor Nitro jitter!), hourly cancel-anytime |
| **Vultr Bare Metal `vbm-6c-32gb-amd`** | **6 phys cores / 12t** EPYC 4245P, 32 GiB | **10 TB/mo included!** | *N/A* | **$295.00** | *N/A* | **$295.00** | *N/A* | **$295.00** | **$295.00** (NJ) | `[MEASURED]` Modern EPYC bare metal in SG/LON/FRA/NJ (`<= $300` cap) |
| **Azure `Standard_D4ps_v5`** | 4 phys ARM Neoverse, 16 GiB | 100 GB/mo free, then `$0.087–$0.12/GB` | **$144.54** | **$140.16** | *N/A* | **$129.94** | *N/A* | **$134.32** | **$112.42** | `[MEASURED]` Comparable to AWS `c8g.xlarge`; lacks AWS same-AZ colo to Binance/Aevo |
| **Azure `Standard_F4s_v2`** | 4 vCPU Intel (SMT), 8 GiB | 100 GB/mo free | $156.22 | $143.08 | $140.16 | $147.46 | *N/A* | $141.62 | $123.37 | `[MEASURED]` Older Cascade/Skylake gen |
| **Hetzner `CCX23`** | **4 dedicated AMD vCPU**, 16 GiB, 160 GB NVMe | **20 TB EU** / 1–8 TB SG & US | *N/A* | ~$126 | *N/A* | *N/A* | *N/A* | **~$94** (€86) | ~$100 (VA) | `[ASSUMPTION]` Hourly billed up to monthly cap; unbeatable for EU/US East |
| **DigitalOcean CPU-Opt 4vCPU** | 4 dedicated vCPU, 8 GiB, 50–160 GB NVMe | **5 TB/mo included** | *N/A* | $84–$109 | *N/A* | $84–$109 | *N/A* | $84–$109 | $84–$109 (NY) | `[ASSUMPTION]` No Tokyo; good SG/LON/FRA/NY backup |
| **GCP `c3`/`c4-standard-4`** | 4 vCPU Intel (SMT), 15–16 GiB | 1 GB/mo free (Standard/Premium egress `$0.085–$0.12/GB`) | ~$185–$197 | ~$175–$182 | *N/A* | ~$160–$168 | *N/A* | ~$168–$175 | ~$144–$147 | `[ASSUMPTION]` Poorer egress free tier than AWS + SMT |

**Hidden AWS Overhead (Often Forgotten!):** On our current Tokyo `c7a.xlarge` (`infra/aws/main.tf`), non-compute fixed costs add **`~$21.0/mo`**: `150 GiB gp3` data volume (`~$14.40/mo` at `$0.096/GB` Tokyo) + `30 GiB gp3` root (`~$2.88/mo`) + 1 public IPv4 (`$0.005/hr × 730h = $3.65/mo`). Total current Tokyo host burn with unpruned 24/7 R2 shipping = **`$188.63 + $21.00 + $54.56 = $264.19/mo`** (88% of the `$300/mo` cap on a single box!).

#### B. Exact AWS Egress Math & Measured Zstd Level Curve

**Baseline (`[MEASURED]`):**
- Tokyo 6-symbol 17-venue recorder (`zstd-3`): **`19.16 MiB / 90s`** = `218.0 KiB/s` = `19.29 GB/day` (decimal) = **`578.61 GB/month`** (30d).
- AWS Tokyo internet egress (`ap-northeast-1`): **100 GB/mo free**, then **`$0.114/GB`** -> `(578.61 - 100) × $0.114` = **`$54.56/mo`** purely in AWS egress to R2!
- Local 18-venue 3-symbol capture (`recordings/live_proof/`, 24.643s, 164,438 ticks): `kraken-futures` = **32.06%** of events (`52,711`), `lighter` = **18.81%** (`30,926`), `binance-futures` = **20.05%** (`32,977`); `book_delta` = **56.10%** (`92,248`) of all events!

**Measured Zstd Level Curve on Real `.mmtick.zst` Segment (`14,901,874 B` raw, `N = 164,438` ticks):**

| Zstd Level | Compressed Bytes | Ratio | Savings vs L3 | Encode Speed (M4/M5) | Verdict |
|---:|---:|---:|---:|---:|---|
| `1` | 4,136,134 B | 3.60× | -7.85% (worse) | 243.6 MiB/s | Too bloated |
| **`3` (current)** | **3,834,913 B** | **3.89×** | **0.00%** | **217.8 MiB/s** | Good live capture default on core 1 |
| `6` | 3,663,670 B | 4.07× | **+4.47%** | 163.6 MiB/s | Low-cost minor win |
| **`9`** | **3,632,480 B** | **4.10×** | **+5.28%** | **82.6 MiB/s** | Best ship-time core-0 recompress knee |
| `12` | 3,621,395 B | 4.12× | +5.57% | 46.5 MiB/s | Diminishing returns |
| `15` | 3,601,156 B | 4.14× | +6.10% | 14.0 MiB/s | Not worth 15× CPU for +0.8% |
| `19` | 3,281,191 B | 4.54× | +14.44% | 4.8 MiB/s | Too slow (`~14s` per 64 MiB seg) |

**Exact Monthly AWS Tokyo Egress Scenarios (30-day month, decimal GB):**

| Scenario | GB/day | GB/month | Inside 100 GB Free Tier? | AWS Tokyo Egress Cost/mo | Operational Trade-Off |
|---|---:|---:|:---:|---:|---|
| 1. Current baseline (`all` 17 venues, 6 sym, `zstd-3`, 24/7) | 19.29 | **578.6** | NO | **$54.56** | Unsustainable bloat (`kraken-futures` = 38.5%) |
| 2. Drop `kraken-futures` only (`zstd-3`, 24/7) | 11.86 | 355.9 | NO | $29.17 | Immediate 38.5% cut (`kraken` is London 316 ms anyway) |
| 3. Drop `kraken-futures` + core-0 `zstd-9` recompress | 11.24 | 337.1 | NO | $27.03 | Still 3.4× over free tier |
| 4. Drop `kraken` + **BBO+Trade only on signal feeds** (drop 56.1% L2 `book_delta` bloat) + `zstd-9` | 8.02 | 240.6 | NO | $16.03 | Preserves all 16 Tokyo venues' BBO/trades/funding 24/7 |
| 5. Scenario 4 + **12h/day duty cycle** (Asia+US active hours + funding boundaries) | 4.01 | 120.3 | Almost | **$2.31** | Virtually free while keeping wide venue coverage |
| **6. Drop `kraken` + `zstd-9` + 6h/day targeted windows** | **2.81** | **84.3** | **YES** | **$0.00** | Stays strictly inside 100 GB free tier |
| **7. Focused 6-venue 24/7 (3 leaders + 3 target venues, BBO+Trades, `zstd-9`)** | **2.56** | **76.7** | **YES** | **$0.00** | **Best pure-AWS 24/7 config** (`<= 100 GB/mo`, zero egress!) |
| **8. Hybrid Split: Offload 24/7 18-venue wide recorder to Vultr `vhp-4c-8gb-amd` ($48/mo, 6 TB egress!)** | 19.29 | **578.6 (on Vultr)** | **YES (6 TB free!)** | **$0.00 AWS** | **Best overall!** Keep AWS Tokyo `c8g.xlarge` (`$146/mo`) strictly for live execution + targeted sub-ms captures (`<50 GB/mo`), record 18–30 venues 24/7 to R2 from Vultr for `$0` egress! |

#### C. Recommended Zero-Lock-In Hosting Topologies (`<= $300/mo`)

| Topology | Exact Monthly Cost (All-In) | Best For |
|---|---:|---|
| **Option 1 (Immediate Lean — Single AWS Box):** Migrate Tokyo `c7a.xlarge` (`$188.63`) -> **`c8g.xlarge` Graviton4** (`$146.09`, 4 phys cores no SMT) + EBS/IPv4 (`$21`) + Scenario 7 egress (`$0`) | **`$167.09/mo`** (`$133/mo` headroom!) | Live canary on HL / Lighter / Gate / Aevo / Extended from `apne1-az4` with zero lock-in and zero egress |
| **Option 2 (Best Dual-Region / Zero-Egress Fleet — Recommended for Wave 2+):** **AWS Tokyo `c8g.xlarge`** (`$167/mo` all-in, live exec + sub-ms Binance/Aevo/Extended/HL) **+ Vultr `voc-c-4c-8gb-150s-amd`** (`$90/mo`, 4 dedicated AMD cores, **6 TB egress**) in **Singapore, London, OR Tokyo** for 24/7 25-venue R2 recording & regional arb | **`$257.09/mo`** (strictly `<= $300/mo`, zero lock-in!) | Unlocks 24/7 multi-venue recording with `$0` egress + simultaneous second geographic region (e.g., London for Deribit/Kraken or Singapore for BingX/Bybit/OKX!) |
| **Option 3 (Non-AWS Bare-Metal Execution Experiment):** **Vultr Bare Metal `vbm-6c-32gb` Tokyo** (`$185/mo`, 6 phys cores, 5 TB egress, zero Nitro hypervisor spikes) + **Vultr `vhp-4c-8gb-amd` London/SG** (`$48/mo`, 6 TB egress) | **`$233.00/mo`** | Only after probing Vultr Tokyo RTT to Binance/HL/Gate/Lighter (Wave 2 test — if Vultr `nrt` is `>3 ms` to Binance/Aevo vs AWS `0.20 ms`, keep AWS `apne1-az4` for latency-sensitive strategies and use Vultr for 200 ms–15 min pockets + recording) |

---

### 3.3 Dual-Track Self-Improving Agent Loop & 2×/Week Skill Triage Architecture

#### A. Audit of Existing Loop Plumbing (`scripts/`, `crates/telemetry/`, `infra/cloudflare/`)
- **Already rock-solid (reuse untouched):**
  - `scripts/sync_from_r2.sh`: lockfile, manifest, zstd frame checksum + ETag MD5 + quarantine, never deletes.
  - `scripts/run_tokyo_probe.sh`: CPU-affinity collision guard, `mm-probe` isolation, chunked SHA-256 SSM pull, `/api/probes` chunked POST.
  - `scripts/run_research_cycle.sh`: frozen symlink dataset view + `dataset_index_sha256`, bounded parallel steps (`--jobs 3`), single `mm ledger log` writer, idempotent `/api/experiments` POST, explicit `warnings[]` on missing schema fields.
  - `crates/telemetry/src/ledger.rs`: `flock` + `fsync` + partial-line rollback + UUIDv7.
- **Exact gaps for autonomous dual-track operation:**
  1. **No automated Explore → Context → Execute preflight script:** Every agent currently re-reads files ad-hoc and can still accidentally test a `REFUTED` idea or re-tune on the same `dataset_index_sha256`.
  2. **No post-commit holdout verifier:** Nothing checks that a `PASS` run's recording `min_wire_wall_ns` is strictly *after* the commit timestamp of `git_sha` AND uses a `dataset_index_sha256` never previously seen in `experiments/ledger.jsonl` for that strategy/venue!
  3. **No Track B automation:** Neither `cargo clippy`/dead-code hygiene nor `cargo bench` regression checks against `M-009` run on a schedule, and there is no 2×/week mistake triage script reading T3 threads + failed runs.
  4. **Cloudflare dashboard misses live canary `$30–$40` cap & loop health:** `latest_host_risk` only tracks `daily_pnl_usd` (no `experiment_id`, no `max_loss_cap_usd`, no `venue_equity_drift_usd`), and there is no single "What happened while I was away + what needs my sign-off?" view for Eriks.

#### B. Minimum-Viable Dual-Track Orchestrator on Eriks's Mac (Zero Bloat)

Keep it to **3 small, deterministic, zero-daemon scripts** under `scripts/loop/` triggered by macOS `launchd` (or T3 `/schedule`) — no Postgres, no Celery, no Docker control plane:

```text
Mac (M4/M5 Pro)
 ├── scripts/loop/context_digest.py      [Explore -> Context gate (<2 KB JSON/MD digest)]
 ├── scripts/loop/track_a_cycle.sh       [Idea-tree leaf -> sync R2 -> run_research_cycle.sh
 │                                        -> holdout & ledger-N anti-cheat gate -> POST D1]
 ├── scripts/loop/track_b_hygiene.sh     [Daily: clippy + test + bench vs M-009 baseline]
 └── scripts/loop/triage_mistakes.py     [2x/wk (Wed/Sun): scan T3 logs + ledger invalid
                                          + git review-fixes -> mechanical fix OR repo skill]
```

1. **Mandatory Entry Gate (`scripts/loop/context_digest.py`):**
   - Runs at the start of EVERY Track A and Track B agent invocation.
   - Reads: (a) `git log -n 15 --oneline`, (b) last 15 lines of `experiments/ledger.jsonl` + count of runs per `(strategy, venue, symbol)` (the **Deflated Sharpe denominator `N`**), (c) all `R-XXX` titles from `knowledge/refuted.md`, (d) active `H-XXX` from `knowledge/hypotheses.md`, (e) `knowledge/idea_tree.yaml` active leaves, (f) `GET /api/overview` (latest host risk + venue lag/parse errors), (g) last 5 T3 thread summaries for `rust_crypto_mm`.
   - Emits a compact `<2 KB` markdown brief + machine-checked JSON. **Hard preflight gate:** Track A refuses to launch if `--hypothesis H-XXX` is missing from `knowledge/hypotheses.md`, references a `REFUTED` ID without a new `H-XXX`, or re-runs tuning on an already-used `dataset_index_sha256` without flagging `--exploratory` (`UNGATED`).
2. **Track A — Recursive `idea_tree.yaml` Alpha Loop (`track_a_cycle.sh`):**
   - Picks 1 active leaf from `knowledge/idea_tree.yaml` (e.g., `funding_and_basis.async_settlement_1h_vs_8h`).
   - Runs `sync_from_r2.sh` -> `run_research_cycle.sh --post`.
   - **Anti-Cheat Holdout Lock (automated):** Computes `commit_ts_ns = git show -s --format=%ct <git_sha> * 1e9`. A cycle is eligible for `PROMOTION_CANDIDATE` ONLY IF:
     1. `verdict == PASS` (`PromotionVerdict::Pass` from `mm replay --stress`),
     2. `inspect.min_wire_wall_ns > commit_ts_ns` (**strict post-commit holdout**),
     3. `dataset_index_sha256` has **0 prior entries** in `experiments/ledger.jsonl` for that `(strategy, venue, symbol)`,
     4. Deflated Sharpe `DSR(sharpe, N = total_ledger_runs_for_leaf) > 0.95`.
   - **Recursive Tree Mutation Rules:**
     - **3 consecutive `REJECT`s on fresh data** -> append `R-XXX` to `knowledge/refuted.md`, mark leaf `status: refuted` in `idea_tree.yaml`, move to next leaf.
     - **Anomaly / partial hit (`UNGATED` with `NW t-stat > 2.5` or single-regime win)** -> split leaf into 2–3 narrower sub-leaves (e.g., split `new_listing_days_0_14` into `days_0_3_initial_spread` vs `days_4_14_funding_normalization`) for dedicated subagents.
     - **`PROMOTION_CANDIDATE` + `mm shadow` calibration (`|shadow_markout - replay_markout| <= 1.5 bps`)** -> enqueue in Cloudflare D1 `signoff_queue` for Eriks!
3. **Track B — Daily Code Health/Perf + 2×/Week Mistake Triage (`track_b_hygiene.sh` & `triage_mistakes.py`):**
   - **Daily Hygiene & Perf Guard (`track_b_hygiene.sh`):**
     - `cargo clippy --workspace --all-targets -- -D warnings` + `cargo test --workspace` + dead-code check.
     - Runs Criterion hot-path subset (`parse_fixed_e8`, `l2_book_10`, `packet_dedup`, `fair_value_8_venues`) against saved `M-009` baseline; fails loudly if any median regresses `> 15%`.
     - Posts compact `track_b_hygiene` summary row to Cloudflare Worker.
   - **2×/Week Mistake Triage Harness (`triage_mistakes.py`, Wed + Sun AEST):**
     - Scans 3 sources since `.triage_cursor.json`:
       1. Local T3 Code / Antigravity / Claude / Codex transcripts referencing `rust_crypto_mm` (`~/.t3/userdata/` transcripts, `~/.claude/`, `~/.codex/`) for tool failures, user corrections, and adversarial review rejections.
       2. `experiments/ledger.jsonl` entries with `verdict == "invalid"` or non-empty `warnings[]`.
       3. Recent `git log` review-fix commits (`fix`, `review`, `harden`, `revert`).
     - **Strict anti-bloat rule:** Clusters by root cause and requires **`>= 2` independent occurrences** before proposing action. Then applies a **2-way router**:
       - **Mechanical fix possible (type, clippy lint, unit/integration test, script assertion)?** -> Emit a concrete code-hardening task (NEVER add prose to a skill for something the compiler or a test can enforce!).
       - **Judgment / domain / cross-repo workflow rule?** -> Draft/update a concise (`<= 80 lines`) project skill under **`.claude/skills/<name>/SKILL.md`** and symlink **`.agents/skills/<name> -> ../../.claude/skills/<name>`** (keeps Claude Code, Codex, and Antigravity 100% synced with zero duplication!).

#### C. Minimal Cloudflare Worker / D1 Additions for Eriks's 30-Second Check-In View
Keep `infra/cloudflare/` tiny — **1 migration (`0004_canary_and_loops.sql`) + 2 routes + 1 compact top strip / 4th tab**:
1. **D1 Migration `0004_canary_and_loops.sql` (2 small tables, append-only):**
   - `live_canaries` (`experiment_id PK`, `host`, `venue`, `symbol`, `strategy`, `capital_usd`, `loss_cap_usd`, `cumulative_pnl_usd`, `venue_equity_drift_usd`, `open_notional_usd`, `halted`, `halt_reason`, `signoff_ref`, `updated_at_ms`) — gives Eriks an instant **red/green `$loss / $35` progress bar** and equity-drift alarm!
   - `loop_runs` (`run_id PK`, `track` [`track_a` | `track_b_hygiene` | `track_b_triage`], `ts_ms`, `git_sha`, `leaf_id`, `status` [`OK` | `WARN` | `FAIL` | `NEEDS_SIGNOFF`], `ledger_n`, `fresh_holdout`, `summary_json`).
2. **Worker Endpoints (`index.ts`):**
   - `POST /api/canary` (allowed for `MM_INGEST_TOKEN` too!) + included in `GET /api/overview` (O(1) query!).
   - `POST /api/loop-runs` (`MM_API_TOKEN` only, Mac orchestrator) + `GET /api/loop-runs?limit=50`.
3. **Dashboard UI Addition:**
   - Top of **Overview** tab: **Live Canary Loss-Cap Banner** (`exp-id`, `-$X.XX / -$35.00 cap`, `equity_drift`, `HALTED` badge) + **Pending Sign-Off Badge** (count of fresh-holdout `PASS` + shadow-calibrated candidates awaiting Eriks).
   - 4th tab **`Ops & Loops`**: Last Track A leaf verdict & Deflated Sharpe `N`, last Track B clippy/bench delta vs `M-009`, last 2×/week skill triage diff & open mechanical-fix queue.

---

### 3.4 First 3 Repo-Specific Skills Already Justified by Empirical Git History (`[MEASURED]`)

Our audit of the 9 adversarial review-fix commits (`b2a699d`, `2ab96c8`, `72a0776`, `2662591`, `4eb19d2`, `ce9cece`, `b6a4f98`, `9202fc9`, `3188868` — [`git_mistake_taxonomy.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/cex/raw/squad6/git_mistake_taxonomy.json)) shows **4 mistake classes repeating across 4–5 separate waves each**! Three concise skills under `.claude/skills/<name>/SKILL.md` (symlinked to `.agents/skills/<name>`) directly target them:

| Proposed Repo Skill | Empirical Evidence in Repo (`[MEASURED]`) | Core Rules in Skill (Non-Mechanical Judgment Only) | Mechanical Fixes to Pair With It |
|---|---|---|---|
| **1. `mm-fail-closed-streaming-and-time`** | **5/9** review commits (`72a0776`, `4eb19d2`, `ce9cece`, `b6a4f98`, `3188868`): unseeded L2 deltas building phantom quotes, out-of-order `wire_recv_ns` causing negative durations/fake 0ns leads, `>24h` outage anchors, `.unwrap_or(0)` on fees/prices, unbounded HTTP/WS reads/queues, missing `sink.send` timeouts. | Checklist whenever writing parsers, recorders, probes, or streaming analyzers: (a) reorder window before time-diff math, (b) separate `seeded` vs BBO precedence, (c) distinguish `None`/`unknown` from `0`, (d) bound every buffer, read, and `sink.send`. | Add clippy lint / grep test banning `.unwrap_or(0)` on `parse_fixed_e8` in `crates/execution` & `crates/ingest`; enforce `reorder_window` test fixtures. |
| **2. `mm-live-exec-and-loss-cap-contract`** | **4/9** review commits (`b2a699d`, `4eb19d2`, `3188868`, `6ab045c`) + **Squad 6 audit (B2–B6)**: missing fill streams (`lighter.rs`, `hyperliquid_executor.rs`), no-op `emergency_cancel_pending`, ignored `cancel_all` failures, missing cross-call open-order exposure, in-memory-only daily loss vs `Restart=on-failure`, wrong Gate REST host, HL agent vs account address confusion. | Mandatory 8-point pre-merge checklist for any new or modified `ExecutionGateway` / `DefiExecutor`: real fill stream wired into guard, `emergency_cancel_pending` tested via wiremock, reconnect + post-reconnect REST reconciliation, tick/lot quantization, persistent experiment loss latch + venue-equity check, trade-only key vs account address split. | Trait-level integration test suite (`tests/gateway_contract.rs`) every live gateway must pass (mock fill -> guard PnL -> $35 halt -> `cancel_all` verified!). |
| **3. `mm-infra-scripts-and-worker-sync`** | **5/9** review commits (`2662591`, `4eb19d2`, `b6a4f98`, `9202fc9`, `72a0776`): macOS bash 3.2 pitfalls, curl `--config` newline injection in tokens, URL credential leakage in logs/argv, `ProtectKernelTunables` seccomp on hot-path systemd units, `terraform.tfvars` workspace collision, D1 `json_each` 1 MB limit & UTF-16 `length()` mismatch, `MiningVerdict`/`probe_to_api.jq` schema drift. | Checklist when touching `scripts/`, `infra/aws/`, `infra/cloudflare/`, or CLI JSON outputs: check single-owner jq mappers, verify Worker UTF-16/byte limits, never add seccomp/BPF to hot-path systemd units (`mm-engine`, `mm-recorder`), test macOS bash 3.2 + secret redaction. | Extend `scripts/tests/run_tests.sh` + `infra/aws/tests/test_remote_install.sh` + add Rust->Worker schema round-trip test for `MiningVerdict` and `RiskState`. |

---

### 3.5 Wave 2 Verification Plan & Anti-Cheat Kill Criteria (Before Any Live Order)

1. **Gate 1 — Execution Contract Test Suite (Offline Wiremock, Zero Capital):**
   - Implement B1–B6 fixes (prioritizing **Hyperliquid first** since `HL_API_WALLET_PRIVATE_KEY` is live and AU-permissionless, then Gate/Lighter).
   - Run automated contract test: simulated fills losing `$35.01` -> verify atomic disk latch written -> verify `cancel_all` (and HL `scheduleCancel`) dispatched -> kill & restart process -> verify exit code **`42`** and **0 orders sent** on restart.
   - **Kill criterion:** Any single order escaping after `$35.00` loss, any missed fill on passive ALO/resting limit, or any failed `cancel_all` left unretried blocks live launch unconditionally.
2. **Gate 2 — Live Shadow Calibration + Egress Budget Verification (Zero Capital, 24h on Tokyo Host):**
   - Run `mm shadow` on chosen Wave 1 winner for 24h while measuring `|shadow_markout_10s - replay_markout_10s|` on the exact same recorded ticks (anti-cheat lock from `idea_tree.yaml`).
   - Verify pruned R2 upload volume stays `<= 3.2 GB/day` (`<= 96 GB/month`, `$0.00` AWS egress) OR verify Vultr Tokyo (`nrt`) RTT to Binance/HL/Lighter/Gate via a 1-hour `$0.12` trial before deciding Option 1 vs Option 2 hosting.
   - **Kill criterion:** `|shadow - replay| > 2.0 bps` OR unexplainable fill-rate divergence `> 25%` -> fix simulator before live canary.
3. **Gate 3 — Eriks Sign-Off & Micro-Canary (`$500` Funded, `$35` Hard Cap):**
   - Explicit Eriks sign-off file (`--signoff-file`) specifying `experiment_id`, venue, symbol, capital (`$500`), and `max_experiment_loss_usd = 35`.
   - Start with `max_order_notional = $50–$100`, `max_symbol_position_notional = $250`, `max_experiment_loss = $35`.
   - **Kill criterion:** Realized net PnL (from exchange equity delta!) `<= -$35.00` OR `> 3` consecutive order rejections/reverts OR venue equity drift `> $2.00` vs local ledger -> hard latch halt (`exit 42`) and full fill autopsy in `mm zoom`.

---

## 4. Proposed New Sub-Categories for `knowledge/idea_tree.yaml`

Add these 5 sharper sub-categories under `tooling_and_sim_realism` and `exec_asymmetries` for Wave 2+ subagents:

1. **`tooling_and_sim_realism.persistent_loss_cap_and_equity_reconcile`** — Cross-restart atomic `$30–$40` experiment loss latch, exchange-authoritative equity polling (catching funding/ADL/missed fills), resting open-order exposure ledger, and `RestartPreventExitStatus=42` systemd integration.
2. **`tooling_and_sim_realism.gateway_contract_and_hl_core_bridge`** — Unified `ExecutionGateway` contract test harness + bridging `LiveHyperliquidExecutor` (HyperCore + HIP-3) with `userFills`/`orderUpdates` WS, `scheduleCancel` dead-man's switch, and 5-sig-fig/`szDecimals` quantization.
3. **`tooling_and_sim_realism.columnar_delta_tick_v2_and_zero_egress`** — Pruning L2 `book_delta` bloat on signal feeds + evaluating v2 columnar delta-encoded tick format (or Vultr 6 TB-egress wide recorder split) to lock AWS egress strictly `< 100 GB/mo` (`$0/mo`).
4. **`exec_asymmetries.non_aws_colo_and_graviton4_rtt_bench`** — Live RTT & `cyclictest` jitter comparison of AWS Tokyo `c8g.xlarge` (`$146/mo`, Graviton4) vs Vultr Tokyo/Singapore/London dedicated AMD (`$90/mo`) & bare metal (`$185/mo`, 5–6 TB free egress).
5. **`tooling_and_sim_realism.automated_t3_skill_triage_and_holdout_gate`** — Minimal Mac orchestrator (`context_digest.py`, post-commit holdout & Deflated Sharpe `N` verifier, 2×/week T3/ledger/git mistake triage -> `.claude/skills/` + `.agents/skills/`, and D1 `0004_canary_and_loops.sql` check-in view).

---

## 5. Raw Data & Script Inventory

| Path | Size | Purpose |
|---|---:|---|
| [`research/cex/squad6_execution_ops_loop.md`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/cex/squad6_execution_ops_loop.md) | This report | Full Squad 6 audit, hosting/egress cost model, and dual-track loop spec |
| [`research/cex/scripts/squad6/fetch_cloud_pricing.py`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/cex/scripts/squad6/fetch_cloud_pricing.py) | 6.5 KB | Reusable live fetcher for AWS Price List API, Vultr v2 API, and Azure Retail Prices API |
| [`research/cex/scripts/squad6/benchmark_egress_compression.py`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/cex/scripts/squad6/benchmark_egress_compression.py) | 7.3 KB | Benchmarks zstd levels `1..19` on real `.mmtick.zst` segments and computes 8 AWS egress scenarios |
| [`research/cex/scripts/squad6/audit_git_mistakes.py`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/cex/scripts/squad6/audit_git_mistakes.py) | 3.3 KB | Read-only git review-fix commit classifier for empirical repo mistake triage |
| [`research/cex/raw/squad6/cloud_pricing_measured.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/cex/raw/squad6/cloud_pricing_measured.json) | 20.5 KB | Raw `[MEASURED]` AWS, Vultr, and Azure zero-lock-in pricing (`2026-12-09T14:27:12Z`, `errors=0`) |
| [`research/cex/raw/squad6/egress_compression_measured.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/cex/raw/squad6/egress_compression_measured.json) | 5.4 KB | Raw `[MEASURED]` zstd-1..19 curve on 164,438 real ticks + 8 monthly egress/cost scenarios |
| [`research/cex/raw/squad6/git_mistake_taxonomy.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/cex/raw/squad6/git_mistake_taxonomy.json) | 9.4 KB | Raw `[MEASURED]` classification of 9 repo review-fix commits backing the first 3 repo skills |
