# rust_crypto_mm — Workspace Architecture & Engineering Rules

High-performance Rust crypto market-making and multi-venue market data engine (edition 2024), built to run on Linux AWS hosts with low-latency socket tuning, N-way WebSocket connection racing + O(1) packet deduplication across 23 venue adapters (3 of them `SIGNAL_ONLY` reference feeds), binary tick recording/replay, a pure-Rust DeFi engine (HyperEVM, Ethereum, Hyperliquid HIP-3), and diagnostic tooling.

## Workspace Layout

```
crates/
  core/       Zero-alloc hot-path domain types: VenueId (23 venues, 3 SIGNAL_ONLY), SymbolId/SymbolRegistry,
              fixed-point Price/Qty (1e-8), flat L2Book<DEPTH>, MonotonicClock,
              EventTimings, NormalizedEvent, OrderIntent, ExecutionReport, shared traits
  ingest/     Low-latency WS connector (socket2 TCP_NODELAY / SO_BUSY_POLL),
              MultiConnRacer (N independent WS connections per venue),
              PacketDeduplicator (seq ring + hash fallback + race latency savings),
              VenueAdapter trait & 23 per-venue typed parsers (src/venues/), opt-in
              `--funding` / `--liquidations` reference streams
  recorder/   Binary tick recording format v1 (zstd-framed) & TickWriter / TickReader
  replay/     Deterministic event-loop replay simulator & fill model
  risk/       Pre-trade & runtime HardRiskGuard (max notional, daily loss, rate, fat-finger)
  metrics/    HdrHistogram latency summaries, per-venue race telemetry, markout tracker,
              streaming microstructure `microscope` & anomaly scanner (`mm zoom`)
  pricing/    Online OLS fair-value estimator, cross-venue features & zero-lookahead
              weak-signal miner / orthogonal stacker (`mm signal-mine`)
  execution/  ExecutionGateway implementations (PaperGateway, Gate.io, Lighter) + RiskGuardedGateway
  telemetry/  Non-blocking JSONL logging, bounded Cloudflare TelemetryPublisher,
              knowledge-base validator/sync (`mm kb`), append-only ledger (`mm ledger`)
  probe/      Direct-from-source endpoint/IP discovery, multi-IP WS racer,
              16-venue market scanner & exec-surface modeler (`mm probe`)
  defi-core/  DeFi domain types, exact integer money math, strategy/executor traits,
              GuardedDefiExecutor risk enforcement, durable DefiRiskStateStore
  defi-evm/   sol! ABI bindings, U256 AMM/gas math, env-only EVM signer, protocol seams
              (Morpho Blue, HyperLend, Algebra Integral, Pendle, ERC-4626)
  defi-rpc/   N-way newHeads/logs WS racer, HTTP/Multicall3 client, broadcaster,
              Hyperliquid /exchange executor
  defi-replay/ .defitick.zst recording, fixture replay, delay/gas stress, PaperShadowExecutor
  defi-strategies/ isolated_liquidator, hip3_cross_dex, erc4626_yield_arb, dln_evm_filler (NO-GO)
  cli/        Unified `mm` CLI (`venues`, `ingest`, `record`, `ship-r2`, `inspect`, `export`,
              `profile`, `lead-lag`, `zoom`, `signal-mine`, `replay`, `shadow`, `probe`, `kb`, `ledger`,
              `trade` ($30–$40-capped Lighter/Gate canary), `defi` (list/probe-rpc/replay/shadow/run))
config/       Example YAML configs + 50-venue `long_tail_candidates.yaml` (no secrets)
contracts/    FlashLiquidator.sol + live-HyperEVM Foundry fork tests (`forge test --fork-url ...`)
docs/         Architecture, Linux topology, venue WS specs, probe toolkit, agent research loop, DeFi runbook
infra/        Repeatable multi-AZ AWS Terraform + Linux tuner (`aws/`), Cloudflare D1/R2/Worker UI (`cloudflare/`)
knowledge/    Epistemic knowledge base (`measured.md`, `assumptions.md`, `hypotheses.md`, `refuted.md`, `venues.md`, `long_tail_venues.md`, `idea_tree.yaml`)
research/     Squad/wave research reports with raw evidence (`cex/`, `defi/`); facts graduate into `knowledge/`
scripts/      Local <-> R2 <-> Tokyo SSM research-loop scripts (`sync_from_r2.sh`, `run_tokyo_probe.sh`, `run_research_cycle.sh`),
              dual-track loop harness (`scripts/loop/`), credential tooling (`scripts/secrets/`)
.claude/skills/ Project skills (mirrored as `.agents/skills/` symlinks); load the matching one before editing its area
libs/lighter/ Native Lighter signer shared libraries (.so / .dylib)
```

## Critical Measured Nuggets (Compact Index — Check Before Changing Networking, Venues, or Research)

> **Discoverability rule:** Whenever you measure a non-obvious latency, AZ, LB, protocol, or market-structure finding (or refute an assumption), record full evidence in `knowledge/` AND add a **single ≤15-word nugget + pointer** below so every future agent sees it before editing code.

- **Same-AZ Tokyo colo:** `ap-northeast-1a` (`apne1-az4`) is 0.20–0.36 ms TCP to Binance Spot/Futures (`M-010`).
- **Same-IP WS LB lottery:** Two sockets on identical `fstream.binance.com` IP had 27.9% vs 0.7% win rate (`M-011`); `RacerConfig::shard_churn` redraws the loser.
- **Gate.io alternate hosts:** `fx-api.gateio.ws` (0.65 ms) beats `api.gateio.ws` (14.34 ms) 22× (`M-011`); `ws.gateio.ws` is legacy RPC, no futures (`M-015`).
- **HTX & Bybit alternates:** `api-aws.huobi.pro` is spot-only, `404`s linear swaps (`R-019`); `stream.bytick.com` mirrors `stream.bybit.com` (`M-015`).
- **Tokyo APAC origins:** Paradex (3.95 ms WS), Bybit market data (5.9 ms), Hyperliquid (5.3 ms WS), Lighter (14.4 ms WS) are Tokyo/APAC (`M-010`, `M-011`).
- **Binance Futures WS split:** Book/BBO lives on `/public/stream`; `aggTrade`/`markPrice` silently drop unless on `/market/stream` (`M-002`).
- **OKX & Paradex wire quirks:** Use OKX port `443` (`8443` retiring, `M-003`); Paradex `/v1` mandates SBE `?sbeSchemaId=1&sbeSchemaVersion=3` (`M-004`).
- **AWS ENA tuning order:** `ethtool -G` resets ENA queues and re-enables `Adaptive RX`; always run `-G` → `-C` → IRQ pinning (`M-010`).
- **Host isolation idempotency:** Re-running scripts under `isolcpus` sees `nproc=1`; always use `nproc --all` (`M-010`).
- **Basis de-meaning required:** Cross-venue mids carry persistent basis offsets; always de-mean per feed, never raw mids (`M-007`).
- **Multi-conn out-of-order writes:** Recordings arrive slightly out of `wire_recv_ns` order across tasks; reorder/clamp, never drop deltas (`M-010`, `signal_miner.rs`).
- **Direct-Tokyo long-tail DEXs:** Aevo (0.28 ms), Ethereal (0.30 ms), Extended/x10 (0.41 ms), Pacifica (3.99 ms WS) live in Tokyo (`M-012`).
- **2-way WS race savings:** Live Tokyo racing saves 0.6 ms (Binance) to 95–972 ms p95 (Lighter/Gate/MEXC) (`M-012`).
- **Alts vs majors & Kraken bloat:** Long-tail alts give 5–15× major OOS edge (`ZETA` +4.6–9.4 bps); Kraken is 34% of tick volume (`M-013`).
- **Recorder/lead-lag caveats:** `mm lead-lag` caps ticks/venue (`--max-samples`, default 500k); mid-run slices miss initial `BookSnapshot` (`M-013`).
- **Extended needs User-Agent:** ALB 403s UA-less WS upgrades; its `seq` is per-connection, never dedup on it (`M-014`).
- **Ethereal is dead:** all hosts 503; successor Meridian `ws.meridian.xyz` is Tokyo, not yet wired (`R-008`).
- **dYdX `426` from Tokyo:** Cloudflare NRT demands `permessage-deflate`; adapters opt in via `requires_permessage_deflate` (`M-015`).
- **Hyperliquid hosts:** `api-ui` wins 70% of WS races vs `api`; `api2` pings spike to 209 ms (`M-016`).
- **HyperEVM RPC & Algebra:** pools are Algebra Integral (6-word `globalState`); official RPC throttles `eth_getLogs` (`-32005`) (`M-017`).
- **HyperEVM liquidations:** HyperLend takes `10%` of the bonus; Morpho repays exactly inside `onMorphoLiquidate`, no buffer (`M-017`).
- **deBridge DLN is exclusive:** `99.07%` of orders set an exclusive `allowedTakerDst`; permissionless filling earns `$0–$15/mo` (`M-019`, `R-009`).
- **Bybit auth is Singapore:** keyed order calls take 77–86 ms from Tokyo (`R-018`).
- **HIP-3:** taker basis needs the unverified growth-mode fee; AU HTTP 200, no KYC (`M-018`, `A-009`).
- **Fee pages in percent:** GRVT `-0.0001%` is `-0.01 bps`; convert before modelling (`R-016`).
- **SIGNAL_ONLY feeds:** `upbit-spot`, `bithumb-spot`, `swissquote-ecn` never join presets; Swissquote unknown symbol = HTTP 200 `[]` (`M-024`).
- **Lighter `market_stats`:** funding read as percent/hour by magnitude only; OI unit unknown (`A-010`, `M-024`).

## Operator & Trading Constraints (Hard Rules)

- **Australian Resident / Passport Only:** The operator is an Australian resident with an Australian passport only. Every venue proposed for live execution must be legal under Australian law and physically accessible/KYC-able with an Australian passport. Venues unreachable for AU execution (for example, resident-only KRW/JPY fiat rails or US-only venues) may still be used as `SIGNAL_ONLY` public data feeds — never build execution gateways for them.
- **No New Cloud Boxes Without Need:** No new cloud boxes spun up unless needed for testing (temporary box, torn down right after) or live trading with Eriks's explicit sign-off.
- **No Artificial Region or Cloud Lock-In:** Do not restrict research or hosting to Tokyo or AWS. Colocate in whichever region or provider (AWS or non-AWS datacenter/VPS) offers the best edge, subject to `<= $300/mo` compute budget, **zero long-term lock-in** (On-Demand / cancel-anytime only; no Savings Plans or Reserved Instances), and minimal egress spend (Cloudflare R2 for free read egress; compress before upload).
- **Live Trading Sign-Off & Loss Cap:** Explicit operator (Eriks) sign-off is required before any live trading runs. Early live experiments use small test size (`$500–$5,000` starting capital pool) with a hard **$30–$40 max loss cap** per experiment in `HardRiskGuard`; size up only after live proof.
- **No Funding-Carry, Passive Yield, or Capital-Intensive Strategies For Now (Operator Verdict `2026-12-10`):** Do not pitch or prioritize funding-rate carry (`hip3_cross_dex` Scenario A), passive yield / cooldown locking (`erc4626_yield_arb`, `strUSD`, Pendle PT carry), or any strategy that ties up large capital for `~20%` APR unless Eriks explicitly asks to build a dedicated funding/yield system. Reasons (his words: *"ideally I don't wanna do funding. funding is it's own beast, that if we do funding, I wanna build a full on funding strategy, with proper balancing across different accounts, checks to make sure that we don't get liquidated, etc etc. it's very capital intensive as well. lets avoid funding for now for something that doesn't require a ton of capital just to make 20% apr. 50% apr is real, but my bet is that it's gonna be very very short lived, espesh cause it's ant."* and *"yep, same thing. I don't wanna do passive yield stuff. I don't wanna do capital intensive stuff"*). Strictly prioritize **`$0`-principal atomic / flash-loan** or **small-capital (`$1k–$5k`), fast-turn (seconds-to-minutes)** strategies instead.

## Non-Negotiable Engineering Rules

1. **Fail loudly — no silent failures or hidden defaults**
   - Missing required fields, invalid values, unexpected states, channel closures, or poisoned locks must emit structured context and return an error or increment an explicit drop/error counter.
   - Never silently coerce missing or invalid prices/quantities/timestamps into `0`, `""`, or `f64::NAN`.
   - Every parse failure must return `ParseOutcome::Error` (counted + rate-limited warning with venue, conn_id, reason, truncated raw snippet).

2. **Fixed-point integer money, prices, and quantities**
   - Hot-path prices and quantities use fixed-point `i64` at `1e-8` scale (`SCALE = 100_000_000`) parsed directly from ASCII bytes (`parse_fixed_e8`).
   - Do not use `f64` for order prices, quantities, balances, PnL, or notional checks. Use `to_f64()` strictly for analytics, regressions, and display summaries.

3. **Monotonic clocks for latency measurement**
   - Stamp `wire_recv_mono_ns` immediately after socket read, **before** decompression or JSON parsing, using `MonotonicClock::now_mono_ns()` (`std::time::Instant`).
   - Convert monotonic timestamps to wall-clock UTC nanoseconds via startup calibration (`mono_to_wall_ns`) rather than calling `SystemTime::now()` on the hot path.

4. **Bounded queues and explicit backpressure**
   - Every channel, ring buffer, and in-memory map driven by network traffic must have a fixed capacity and explicit overflow policy (bounded `mpsc`, fixed ring buffer, drop-oldest or backpressure with counters).

5. **Async safety & hot-path discipline**
   - Never hold `std::sync::Mutex` or `parking_lot::Mutex` across `.await`.
   - Never run blocking FFI, disk sync, or heavy CPU loops directly on Tokio I/O worker threads.
   - Avoid `serde_json::Value` on hot-path market data adapters; use zero-copy or typed `serde::Deserialize` structs borrowing `&str` where possible.

6. **Explicit network timeouts & bounded retries**
   - Every connect, handshake, subscribe, and HTTP call must have an explicit timeout.
   - Reconnects use exponential backoff with cap and jitter, logging venue, `conn_id`, reason, attempt, and sleep duration.

7. **Dependencies & hygiene**
   - Use version ranges in `Cargo.toml` (never exact `=` pins).
   - Secrets come strictly from environment variables or a secret store — never committed configs, logs, or errors.
   - Keep tests focused on behavioral promises and invariants (fixed-point edge cases, L2Book invariants, deduplicator invariants, risk guard invariants), not brittle implementation details.
