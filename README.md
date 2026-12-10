# `rust_crypto_mm`

Ultra-low-latency multi-venue crypto market data, segmented binary tick recording, deterministic replay, and shadow/live market-making engine written in Rust (edition 2024).

Designed around a strict **2-plane architecture**:
- **Hot Execution & Capture Plane (AWS `ap-northeast-1` Tokyo EC2):** `c7a.xlarge` / `c7g.2xlarge` with isolated tickless cores (`isolcpus`, `nohz_full`), ENA NIC IRQ pinning, `SO_BUSY_POLL`, `chrony` AWS Time Sync, N-way WebSocket connection racing + O(1) deduplication, and zero-block zstd `.mmtick.zst` recording.
- **Research & Control Plane (Local Apple M4 Pro + Cloudflare R2/D1/Workers):** Streaming R2 archive ingestion, deterministic stress-suite replay, cross-venue lead-lag discovery, Polars/DuckDB exports, and an auth-gated Cloudflare Worker operator dashboard — keeping analytics and dashboards completely off the trading host.

---

## Workspace Architecture

| Crate | Responsibility |
|---|---|
| [`crates/core`](crates/core) | Zero-alloc hot-path domain types: `VenueId` (23 venues, 3 of them `SIGNAL_ONLY` reference feeds), `SymbolId`/`SymbolRegistry`, exact `1e-8` fixed-point `Price`/`Qty`, flat `L2Book`, `MonotonicClock`, `EventTimings`, `NormalizedEvent`, `OrderIntent`, `ExecutionReport`, shared traits. |
| [`crates/ingest`](crates/ingest) | Low-latency WebSocket connector (`socket2` `TCP_NODELAY` / `SO_BUSY_POLL`), `MultiConnRacer` (1–4 raced connections per venue, adaptive slow-shard churn, alternate-host racing, receive-side `permessage-deflate`), O(1) `PacketDeduplicator` + race savings histograms, and 20 typed `VenueAdapter` implementations. |
| [`crates/recorder`](crates/recorder) | `MMTICK01` v1 zstd-framed binary tick archive (`TickWriter`/`TickReader`), non-blocking `AsyncTickRecorder` with size/duration rotation + atomic fsync rename, streaming `SegmentDirReader`, CSV/NDJSON exporters, and pure-Rust SigV4 `R2Shipper` (never deletes data). |
| [`crates/metrics`](crates/metrics) | `StageProfiler` (wire→parse, parse→dedup, signed clock skew, race winner splits, stalls), `LeadLagAnalyzer` (binned + Hayashi-Yoshida cross-venue price discovery), `MarkoutEngine` (symmetric long/short markout decomposition), and `WalkForwardEvaluator` + `StressGate`. |
| [`crates/pricing`](crates/pricing) | Stack-allocated exact incremental/rolling/forgetting OLS regressors, multi-venue `FairValueEstimator`, and stateful microstructure `FeatureExtractor` (OBI, microprice, TFI, EWMA vol, basis z-score). |
| [`crates/risk`](crates/risk) | Fail-closed fixed-point `HardRiskGuard` (`RiskLimits` YAML loader, order/symbol/portfolio notional caps, sliding-window rate limit, fat-finger collar, stale data gate, daily-loss kill-switch latch, dead-man's switch). |
| [`crates/execution`](crates/execution) | `ExecutionGateway` implementations: `PaperGateway` (pessimistic shadow simulator), `GateExecutionGateway`, `LighterExecutionGateway` (native FFI signer), and structural `RiskGuardedGateway` decorator. |
| [`crates/replay`](crates/replay) | Deterministic tick-by-tick `ReplayEngine`, latency/jitter/rate-limit `SimExchange` (`Pessimistic` vs `Touch` fill models), 4-scenario stress suite (`Baseline`, `2x Fee`, `+50ms Latency`, `Combined`), and low-DOF baseline strategies (`lead-lag-maker`, `lead-lag-taker`, `mean-reversion-fade`). |
| [`crates/probe`](crates/probe) | Direct-from-source probes: all-IP endpoint discovery & fingerprinting (TCP/TLS/TTFB/WS upgrade, CDN PoP, AWS region, rate limits, clock offset), live multi-endpoint/IP WS racing, long-tail market scanner, read-only execution-surface model. See [`docs/probe_toolkit.md`](docs/probe_toolkit.md). |
| [`crates/telemetry`](crates/telemetry) | Non-blocking JSONL logging, bounded Cloudflare telemetry publisher, knowledge-base validator/sync (`mm kb`), append-only experiment ledger (`mm ledger`). |
| [`crates/defi-core`](crates/defi-core) | DeFi domain types, exact integer money math, strategy/executor traits, non-bypassable `GuardedDefiExecutor`, durable `DefiRiskStateStore` (`$35` halt survives restarts). |
| [`crates/defi-evm`](crates/defi-evm) | Compile-time `sol!` ABI bindings, exact `U256`/`I256` AMM & gas math, env-only EVM signer, protocol seams (Morpho Blue, HyperLend, Algebra Integral, Pendle, ERC-4626). |
| [`crates/defi-rpc`](crates/defi-rpc) | N-way `newHeads`/logs WS racer, HTTP/Multicall3 client, raw-tx broadcaster, Hyperliquid `/exchange` executor. |
| [`crates/defi-replay`](crates/defi-replay) | `.defitick.zst` recording/reading, fixture loading, delay & gas stress replay, `PaperShadowExecutor`. |
| [`crates/defi-strategies`](crates/defi-strategies) | `isolated_liquidator` (HyperEVM/Monad), `hip3_cross_dex` (Hyperliquid HIP-3), `erc4626_yield_arb` (Ethereum), `dln_evm_filler` (research only, `NO-GO`). |
| [`crates/cli`](crates/cli) | Unified `mm` operator binary wiring all workspace crates, including the `$30–$40`-capped `mm trade` canary and `mm defi`. |

Supporting directories:
- [`config/`](config/) — Clean YAML config templates (`risk.example.yaml`, `risk.canary.example.yaml`, `probe_candidates.example.yaml`, `long_tail_candidates.yaml`, `defi_*.example.yaml`; zero secrets).
- [`contracts/`](contracts/) — `FlashLiquidator.sol` and its live-HyperEVM Foundry fork tests.
- [`infra/aws/`](infra/aws/) — Terraform IaC, `tune_linux.sh`, systemd units, and zero-SSH SSM deployment scripts.
- [`infra/cloudflare/`](infra/cloudflare/) — Cloudflare Worker + D1 + R2 telemetry/knowledge/probe/experiment control plane and dark-mode operator UI.
- [`scripts/`](scripts/) — Repeatable research-loop scripts: `sync_from_r2.sh`, `run_tokyo_probe.sh`, `run_research_cycle.sh` (tests: `scripts/tests/run_tests.sh`); dual-track loop harness in [`scripts/loop/`](scripts/loop/README.md) (tests: `scripts/tests/test_loop_harness.sh`); credential tooling in [`scripts/secrets/`](scripts/secrets/README.md).
- [`knowledge/`](knowledge/) — Epistemic Knowledge Base (`MEASURED`, `ASSUMPTION`, `HYPOTHESIS`, `REFUTED`) and the research idea tree (`idea_tree.yaml`).
- [`research/`](research/) — Squad and wave research reports with raw evidence (`cex/`, `defi/`); verified facts graduate into `knowledge/`.
- [`docs/`](docs/) — AWS Linux topology, venue WS wire specs, probe toolkit, research loop, [DeFi runbook](docs/defi_runbook.md), fair-value learnings.
- [`.claude/skills/`](.claude/skills/) — Project skills for agents (mirrored as `.agents/skills/` symlinks).

---

## Implemented Venues (23 Adapters: 20 Market Venues + 3 `SIGNAL_ONLY` Feeds)

Run `mm venues` at any time to inspect the full table, categories, and default retail fees:

- **Tier-1 Price-Discovery Leaders (`--venues leaders`, 7 venues):**
  `binance-futures`, `binance-spot`, `bybit-linear`, `okx-swap`, `coinbase-spot`, `hyperliquid`, `deribit`
- **Long-Tail / Regional / DEX Venues (`--venues long-tail`, 13 venues):**
  `gate-futures`, `mexc-futures`, `bitget-futures`, `kucoin-futures`, `htx-linear`, `kraken-futures`, `bingx-swap`, `lighter`, `dydx-v4`, `paradex`, `backpack`, `aevo`, `extended`
- **`SIGNAL_ONLY` reference feeds (never in a preset, never executed; name them explicitly, 3 venues):**
  `upbit-spot`, `bithumb-spot` (KRW spot, e.g. `BTC-KRW`), `swissquote-ecn` (bank FX/metals quotes over REST, e.g. `XAU-USD`)

`mm ingest` and `mm record` add mark/index/funding, open interest and liquidation streams on the venues that publish them with `--funding` and `--liquidations` (off by default; [`docs/venue_ws_specs.md`](docs/venue_ws_specs.md) §3.5).

Hyperliquid's HIP-3 DEXs (`xyz`, `io`, `para`) are traded through `mm defi` (`hip3_cross_dex`), not as a `VenueId`. Venue facts and quirks: [`knowledge/venues.md`](knowledge/venues.md).

All `--venues` flags accept `all`, `leaders`, `long-tail`, or any comma-separated combination (e.g. `leaders,gate-futures,lighter`); `all` means the 20 market venues.

---

## Building

```bash
cargo build --release --bin mm
./target/release/mm --help
```

---

## `mm` CLI Reference

### 1. List Venues & Default Fees
```bash
./target/release/mm venues
./target/release/mm venues --json
```

### 2. Live Multi-WS Ingest & Connection Racing
```bash
# Race 2 independent WS connections per venue across all 20 market venues for 15s
./target/release/mm ingest \
  --venues all \
  --symbols BTC-USDT,ETH-USDT,SOL-USDT \
  --conns 2 \
  --seconds 15

# Tier-1 leaders only, running until Ctrl-C / SIGTERM
./target/release/mm ingest --venues leaders --symbols BTC-USDT,SOL-USDT --conns 2 --seconds 0
```

### 3. Segmented Binary Tick Recording (`.mmtick.zst`)
```bash
# Record rotated zstd segments (64 MiB or 300s rotation). Use --seconds 0 to run until SIGINT/SIGTERM.
./target/release/mm record \
  --venues all \
  --symbols BTC-USDT,ETH-USDT,SOL-USDT \
  --conns 2 \
  --out-dir ./recordings \
  --segment-mb 64 \
  --segment-secs 300 \
  --seconds 30
```

### 4. Ship Finalized Segments to Cloudflare R2
Credentials are read strictly from environment variables (`R2_ACCOUNT_ID`, `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY`, `R2_BUCKET`, optional `R2_ENDPOINT`). Local and remote segments are **never** deleted.

```bash
export R2_ACCOUNT_ID="<cf-account-id>"
export R2_ACCESS_KEY_ID="<r2-access-key>"
export R2_SECRET_ACCESS_KEY="<r2-secret-key>"
export R2_BUCKET="mm-ticks"

# One-shot upload pass
./target/release/mm ship-r2 --dir ./recordings

# Continuous watch daemon (sweeps every 30s + final sweep on SIGINT/SIGTERM)
./target/release/mm ship-r2 --dir ./recordings --watch --interval-secs 30
```

### 5. Inspect Recordings
```bash
./target/release/mm inspect --input ./recordings
./target/release/mm inspect --input ./recordings --json
```

### 6. Export to CSV or NDJSON (DuckDB / Polars / Python)
Prices and quantities are emitted in exact integer `1e-8` units (never floats).
```bash
./target/release/mm export --input ./recordings --format csv --out ./ticks.csv
./target/release/mm export --input ./recordings --format ndjson --out ./ticks.ndjson
```

### 7. Profile Pipeline Latency, Clock Skew, Race Wins & Stalls
```bash
./target/release/mm profile --input ./recordings --stall-ms 1000
./target/release/mm profile --input ./recordings --stall-ms 1000 --json
```

### 8. Cross-Venue Lead-Lag & Price-Discovery Leaderboard
```bash
./target/release/mm lead-lag --input ./recordings --symbol BTC-USDT --step-ms 100
./target/release/mm lead-lag --input ./recordings --symbol BTC-USDT --step-ms 100 --json
# Each venue keeps its first 500k samples by default; --json reports truncated / dropped_samples
./target/release/mm lead-lag --input ./recordings --symbol BTC-USDT --step-ms 100 --max-samples 2000000
```

### 9. Deterministic Historical Replay & 4-Scenario Stress Suite
Strategies: `lead-lag-maker` | `lead-lag-taker` | `mean-reversion-fade` | `stacked-signal-maker` | `stacked-signal-taker` (the stacked two need `--model <PATH>`, a `SignalModelArtifact` from `mm signal-mine --model-out`, in `mm replay`, `mm shadow` and `mm trade` alike).
Fill models: `pessimistic` (default conservative trade-through) | `touch` (optimistic upper bound).

```bash
# Single deterministic replay
./target/release/mm replay \
  --input ./recordings \
  --venue gate-futures \
  --symbol BTC-USDT \
  --strategy lead-lag-maker \
  --fill-model pessimistic \
  --submit-ms 15 \
  --cancel-ms 15 \
  --risk-config config/risk.example.yaml

# Full 4-scenario stress suite (Baseline, 2x Fee, +50ms Latency, Combined) with PromotionVerdict
./target/release/mm replay \
  --input ./recordings \
  --venue gate-futures \
  --symbol BTC-USDT \
  --strategy lead-lag-maker \
  --fill-model pessimistic \
  --submit-ms 15 \
  --cancel-ms 15 \
  --risk-config config/risk.example.yaml \
  --stress
```

### 10. Live Shadow Trading (Paper Execution + HardRiskGuard + Live Markouts)
```bash
./target/release/mm shadow \
  --venues all \
  --target-venue gate-futures \
  --symbol BTC-USDT \
  --strategy lead-lag-maker \
  --conns 2 \
  --seconds 60 \
  --risk-config config/risk.example.yaml
```

### 11. Structured Logs & Live Control-Plane Telemetry
```bash
# Global flags (any subcommand): JSONL logs appended via a non-blocking background writer.
# Also settable as MM_LOG_FORMAT / MM_LOG_FILE; RUST_LOG sets the filter (default warn).
./target/release/mm --log-format json --log-file /var/lib/mm/logs/ingest.jsonl ingest ...

# ingest / record / shadow: ship venue health (+ risk & markouts for shadow) to the Worker's
# POST /api/telemetry every 10s. Needs MM_API_TOKEN (>= 16 chars) in the env; misconfiguration
# fails before any socket opens. The queue is bounded: when full, records are dropped and counted
# rather than stalling the market-data loop.
MM_API_TOKEN=... ./target/release/mm record --venues leaders --symbols BTC-USDT \
  --telemetry-url https://mm-control-plane.<sub>.workers.dev --host mm-tokyo-1
```

### 12. Knowledge Base & Experiment Ledger
```bash
./target/release/mm kb status [--json]           # counts per status + most recent IDs
./target/release/mm kb validate [--json]         # non-zero exit on any malformed entry
./target/release/mm kb sync --dry-run            # print the exact /api/knowledge/sync payload
MM_API_TOKEN=... ./target/release/mm kb sync --url https://mm-control-plane.<sub>.workers.dev

# Append-only JSONL ledger (experiments/ledger.jsonl); git SHA + dirty flag auto-detected.
./target/release/mm ledger log --command "mm replay --stress ..." --verdict refuted \
  --dataset "tokyo 2026-12-10..17" --venue gate-futures --symbol BTC-USDT \
  --metrics-json '{"net_bps":-0.4,"n":4310}' --notes "fails 2x fee stress"
./target/release/mm ledger list --limit 20 --verdict refuted [--json]
```

### 13. Endpoint, Race, Market & Execution-Surface Probes

```bash
mm probe endpoints --venues all --aws-ranges download --out ~/probe-runs/
mm probe ws-race --venue binance-futures --fanout-ips --alt-hosts fstream-mm.binance.com --seconds 300
mm probe markets --venues long-tail --book-limit 200
mm probe exec-model --venues gate,binance-futures,okx,hyperliquid   # add --reject-probes for unsigned order-path probes
```

Column meanings, gates, and limitations: [`docs/probe_toolkit.md`](docs/probe_toolkit.md).

### 14. `$30–$40`-Capped Live Canary (`mm trade`)

Live orders need Eriks's explicit sign-off (`AGENTS.md`). `mm trade` runs one strategy on Lighter or Gate under a persisted experiment loss latch: live requires both `--i-accept-live-trading` and `MM_LIVE_TRADING_APPROVED=1`, `--max-loss-usd` must be within `$30..=$40`, and any halt cancels all orders and exits `42`. `--dry-run` runs the same loop on paper fills.

```bash
./target/release/mm trade --help
```

### 15. DeFi Engine (`mm defi`)

`list`, `probe-rpc`, `replay`, `shadow` (read-only, zero keys) and `run` (live, needs `--i-accept-live-risk` and sign-off) for `isolated_liquidator`, `hip3_cross_dex`, `erc4626_yield_arb` and `dln_evm_filler` (`NO-GO`, live refused). Commands, readiness gates and fork tests: [`docs/defi_runbook.md`](docs/defi_runbook.md).

---

## 2-Plane Infrastructure Setup (EC2 Tokyo + M4 Pro + Cloudflare)

1. **Provision & tune Tokyo EC2 (`ap-northeast-1`)** — zero-SSH SSM access, isolated CPU cores, AWS Time Sync, dedicated encrypted `/var/lib/mm` tick volume:
   - See [`infra/aws/README.md`](infra/aws/README.md) and [`docs/aws_linux_topology.md`](docs/aws_linux_topology.md).
   - Cross-compile from Apple Silicon M4 Pro via `infra/aws/deploy_binary.sh` (`--arch x86_64` for `c7a.xlarge` or `--arch arm64` for `c7g.2xlarge`).
2. **Deploy Cloudflare Telemetry & Knowledge Control Plane** — Worker + D1 (`mm-telemetry`) + R2 (`mm-ticks`) with fail-closed Bearer auth and dark-mode operator dashboard:
   - See [`infra/cloudflare/README.md`](infra/cloudflare/README.md).
3. **Run heavy offline research locally on M4 Pro** — pull `.mmtick.zst` segments from R2, run `mm profile`, `mm lead-lag`, `mm replay --stress`, or `mm export` into DuckDB/Polars without ever contending with the live EC2 trading host.
   - The repeatable loop (R2 sync → zoom → signal-mine → stress replay → ledger → dashboard) and its anti-overfitting and capital-gate rules are in [`docs/agent_research_loop.md`](docs/agent_research_loop.md).

---

## Epistemic Knowledge Base Workflow (`knowledge/`)

Every empirical observation, belief, candidate alpha signal, and dead-end is tracked strictly in [`knowledge/`](knowledge/README.md):

| File | State | Rule |
|---|---|---|
| [`knowledge/measured.md`](knowledge/measured.md) | `MEASURED` | Directly observed with exact command, dataset/vantage, Git SHA, sample size `N`, and uncertainty/CI. |
| [`knowledge/assumptions.md`](knowledge/assumptions.md) | `ASSUMPTION` | Unverified claim (docs/intuition) with explicit risk-if-wrong and falsification test. |
| [`knowledge/hypotheses.md`](knowledge/hypotheses.md) | `HYPOTHESIS` | Candidate signal/mechanism with expected gross vs net edge and numeric OOS kill rule. |
| [`knowledge/refuted.md`](knowledge/refuted.md) | `REFUTED` | Disproven ideas/endpoints/regimes. **Never deleted** so dead ends are never re-tested blindly. |
| [`knowledge/venues.md`](knowledge/venues.md) | Reference | Venue-specific behavior where every claim is tagged `[MEASURED]` or `[ASSUMPTION]`. |

No hypothesis promotes to live capital without passing `mm replay --stress` (`PromotionVerdict::Pass` across walk-forward holdout, 2× fees, +50 ms latency, and combined stress) followed by live shadow attribution via `mm shadow`.
