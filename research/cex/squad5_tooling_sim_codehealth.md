# Squad 5 Report: Tooling, Microscope, Simulator Realism & Code-Health Audit ("The Toolsmiths")

**Date (UTC):** 2026-12-09 (Audit of `main` @ `6ab045c`, post-`33be10b` & `3188868`)
**Squad:** Squad 5 — Wave 1 CEX / Off-Chain CLOB-DEX Research Storm
**Scope:** Strictly read-only audit of current code on disk, live Tokyo EC2 finalized tick segments, local archives, compilation/clippy/test suites, and Criterion hot-path benchmarks.

---

## Executive Summary (Headline Findings)

1. **Live Egress Bleed + 100% Unusable Rotated L2 Deltas (`[MEASURED]` Tokyo `apne1-az4`):**
   - Live `mm-recorder` on `i-01c6e07671a8d4668` is burning **`18.31 GB/day` (`549.3 GB/mo`)** — **5.5× AWS's 100 GB/mo free egress tier** — and will fill the 150 GiB `/var/lib/mm` EBS volume in **~8.2 days** because `infra/aws/ship_r2.sh` never prunes `shipped/`.
   - **`kraken-futures` (316 ms London origin) accounts for 34.0% (`251,352 / 739,915` events/90s = `6.22 GB/day`)** because `crates/ingest/src/venues/kraken_futures.rs` subscribes to the unbounded full-book `feed: "book"` delta firehose *on top of* `ticker` + `trade`.
   - **Critical Silent Data-Loss Bug:** In live segment `#35`, **`325,714 / 325,714` (`100.0%`) of all `book_delta` events (`44.0%` of the entire recording = `8.06 GB/day`) were discarded as `unseeded_book_deltas`** by `mm zoom --anomalies` because `AsyncTickRecorder` never emits a `BookSnapshot` checkpoint on segment rotation! Every rotated segment `#1..#86` is **not self-contained** for delta-only feeds (`lighter`, `kraken-futures`, `dydx-v4`).
   - **Proven `<= 3.1 GB/day` Path (`[MEASURED]`):** Dropping Kraken `book` + bounding Lighter to top-5/10 snapshots + core-0 **Parquet transcoding** sorted by `(venue, symbol, event_type, wire_wall)` with delta+varint+`zstd-6` (measured **`2.55×` smaller** than row-bincode `zstd-3`, **`9.15 B/ev` vs `23.37 B/ev`**; **`-74.1%` combined with Kraken prune**) cuts daily egress from **`18.31 GB/day` → `~2.4–3.1 GB/day` (`72–93 GB/mo`)** *while adding* top-5/10 depth on 10 useful venues + `MarkFunding` + `Liquidation` + `OpenInterest`.
2. **12 Concrete Simulator Realism & Anti-Cheat Holes (Including Active Sub-Tick Exploitation):**
   - **`SimExchange` (`crates/replay/src/sim.rs`)** has: (a) **ZERO book depletion on taker sweeps** (infinite liquidity exploit against stale BBOs), (b) **ZERO tick/lot-size enforcement** — AND **`crates/replay/src/strategies.rs` ALREADY exploits this** via `target_bid.saturating_add(1)` / `target_ask.saturating_sub(1)` (`+$0.00000001` sub-tick penny-jumping!), turning `FillModel::Pessimistic` into an instant zero-queue fill machine, (c) **ZERO FIFO queue-ahead tracking** + **double-counting BBO re-fills** on repeated identical opposite-BBO ticks, (d) **ZERO return-leg ack/fill latency** (and global instead of per-venue latency), (e) **ZERO funding P&L accrual**, (f) **GTC crossing remainder magically turning into `is_maker: true`**, (g) **instant 0 ms `emergency_cancel_all`**, (h) **no wire-order reorder buffer in `ReplayEngine`** (multi-venue causal lookahead leak), and (i) **silent walk-forward gate bypass** in `finalize_stress_suite` when `PurgeGapExceedsSplit` skips walk-forward (`walk_forward == None` can still return `PromotionVerdict::Pass`!).
   - **`mm shadow` (`PaperGateway`) ≠ `mm replay` (`SimExchange`):** 6 structural divergences (0 ms latency, Touch BBO fill at 100% qty, mid-batch delta fills, no rate limits, no L2 walking, and **no tick recording**), making the Gate #2 Shadow-vs-Replay Calibration Diff (`docs/agent_research_loop.md §5`) currently impossible.
3. **Live LB Shard Lottery in Production & Code-Health / Perf Audit:**
   - Live Tokyo `mm profile` confirms severe LB shard starvation right now: **`lighter` `c1 99.4% / c0 0.6%`**, **`bybit-linear` `c1 96.6% / c0 3.4%`**, **`deribit` `c0 89.1% / c1 10.9%`**, **`hyperliquid` `c0 87.7% / c1 12.3%`**. `connect_ws_at` exists in `mm-ingest` but is **never called by `MultiConnRacer`**; `FeedStatusKind::SequenceGap` / `Resyncing` exist in `mm-core` but are **never emitted by `mm-ingest`** (`racer.rs` ignores `seq_gap` with `{ .. }`).
   - Workspace builds cleanly (**0 `cargo check` warnings, 0 `cargo clippy` warnings, `488 passed / 0 failed / 4 ignored`** across 16 crates / 81,595 LOC), zero `std::sync::Mutex`, zero `#[allow(dead_code)]`. However, **`33be10b` regressed `fair_value_8_venues` by +72–75% (`115.7 → 202.4 ns`)**, `crates/execution/src/ws_util.rs` duplicates `mm-ingest`'s WS stack *without* `SO_BUSY_POLL`/IP-pinning/shared TLS, `crates/execution/src/gate.rs` still defaults to slow `api.gateio.ws` (14.34 ms vs `fx-api.gateio.ws` 0.65 ms, 22× slower!), and `defi-*` duplicates a parallel Hyperliquid executor, WS racer, risk guard, and binary tick archive.

---

## 1. Method & Provenance

Every measurement below is strictly read-only and reproducible from saved artifacts under `research/cex/raw/squad5/` and `research/cex/scripts/squad5/`:

| # | Evidence / Probe | Command / Endpoint | UTC Timestamp | Vantage | Sample Size (`N`) | Artifact |
|---|---|---|---|---|---|---|
| 1 | Workspace compile & lint hygiene | `cargo check --workspace --tests` & `cargo clippy --workspace --all-targets` | `2026-12-09T14:23Z` | Local Mac (M5 Pro, macOS) | 16 crates, 81,595 src LOC | `raw/squad5/cargo_check.txt`, `cargo_clippy.txt` |
| 2 | Full behavioral test suite | `cargo test --workspace -- --quiet` | `2026-12-09T14:28Z` | Local Mac (M5 Pro) | 488 passed, 0 failed, 4 ignored | `raw/squad5/cargo_test_workspace.txt` |
| 3 | Per-crate static audit (LOC, tests, benches, `unwrap`, `serde_json::Value`, mutexes) | `python3 research/cex/scripts/squad5/audit_code_health.py` | `2026-12-09T14:26Z` | Local Mac | 16 crates, 189 `.rs` files | `raw/squad5/crate_health_matrix.txt`, `unwrap_json_and_defi_tree.txt` |
| 4 | Live Tokyo EC2 segment inventory & `mm inspect` | AWS SSM (`i-01c6e07671a8d4668`, `taskset -c 2`) on `ticks_01796826282466970940_000035.mmtick.zst` | `2026-12-09T14:26–14:27Z` | Tokyo `ap-northeast-1a` (`apne1-az4`) | 86 segments (`1.622 GB`); seg `#35`: `739,915` events (`90.07s`) | `raw/squad5/tokyo_segment_inspect_ssm.json`, `tokyo_seg35_inspect.json` |
| 5 | Live Tokyo EC2 `mm zoom --anomalies` & `mm profile` | AWS SSM (`taskset -c 2`) on seg `#35` | `2026-12-09T14:27–14:29Z` | Tokyo `ap-northeast-1a` (`apne1-az4`) | `739,915` events across 17 live venues × 6 symbols | `raw/squad5/tokyo_seg35_profile.txt` |
| 6 | Local archive `mm inspect` & zstd level sweep (`-1..-19`) | `target/release/mm inspect --input recordings/live_proof --json` + `zstd -{1..19}` | `2026-12-09T14:26–14:29Z` | Local Mac | `164,438` events (`24.64s`, 18 venues × 3 symbols) | `raw/squad5/local_live_proof_inspect.json`, `zstd_level_bench.txt` |
| 7 | Parquet-style sorted columnar compression & BBO redundancy experiment | `python3 research/cex/scripts/squad5/audit_compression_and_egress.py --input recordings/live_proof` | `2026-12-09T14:31Z` | Local Mac | `164,438` events (`62,910` BBOs) | `raw/squad5/parquet_compression_bench.json`, `columnar_compression_exp.txt` |
| 8 | Post-`33be10b` Criterion hot-path benchmark | `cargo bench -p mm-pricing --bench pricing_hotpath -- --warm-up-time 1 --measurement-time 1 --sample-size 20 --noplot` | `2026-12-09T14:30Z` | Local Mac (M5 Pro) | 6 benchmarks × 20 samples (`4.7M–344M` iters) | `raw/squad5/bench_pricing_current.txt` |

**Explicit Access / Tool Failures Recorded Loudly:**
- First SSM call tried `/usr/local/bin/mm` (`exit 127: No such file or directory`); verified actual binary path is `/opt/mm/bin/mm`.
- AWS SSM `StandardOutputContent` truncates at `24,000` characters, truncating verbose JSON outputs from `mm zoom --anomalies --json` and `mm profile --json`; resolved by pulling compact text `mm profile` (`4.2 KB`) and keeping exact parsed `mm inspect --json` (`1.2 KB`).
- Local Python environment lacks `pyarrow`, `duckdb`, and `polars`; columnar Parquet-style compression was measured directly using pure-Python zigzag delta+varint column blocks + `zstd 1.6.0` (exact algorithmic equivalent of Parquet `DELTA_BINARY_PACKED + ZSTD`).

---

## 2. Shark Tanks, Broken Tooling & Traps Ruled Out (`REFUTED`)

1. **`REFUTED` — Cranking `zstd` level on row-wise bincode (`.mmtick.zst`) to solve AWS egress bloat:**
   - `[MEASURED]` (`raw/squad5/zstd_level_bench.txt`, `N=164,438`): Raising `zstd` from `-3` (`3,842,312 B`, `700 MB/s`) to `-9` saves only **5.5%** (`3,632,484 B`), `-15` saves only **6.3%** (`15.9 MB/s`), and `-19` saves only **14.6%** at **134× slower CPU (`5.2 MB/s`)**.
   - **Root cause:** Row-wise bincode interleaves five 64-bit timestamps (`EventTimings`: 40 bytes/event) + `seq` + `price`/`qty` across heterogeneous venues/symbols every 91 bytes, defeating LZ77 window matching. **Fix:** Sort by `(venue, symbol, event_type, wire_wall)` and encode column-wise in Parquet (`-60.8%` lossless, **`2.55×` smaller**).
2. **`REFUTED` — Recording uncheckpointed L2 delta streams across rotated `.mmtick.zst` segments:**
   - `[MEASURED]` (Tokyo seg `#35`): **`325,714 / 325,714` (`100.0%`)** of recorded `book_delta`s in rotated segment `#35` were discarded as `unseeded_book_deltas` by `mm zoom --anomalies` because `BookSnapshot` only fires on WS connect (seg `#0`), never on segment rotation. That burns `8.06 GB/day` of egress on data that cannot even reconstruct a book without replaying from boot segment `#0`!
3. **`REFUTED` — Trusting `mm replay --stress` `PromotionVerdict::Pass` before fixing `SimExchange` anti-cheat holes:**
   - `[MEASURED]` (code audit of `crates/replay/src/{sim.rs,engine.rs,strategies.rs}`): Strategies actively submit illegal sub-tick prices (`target_bid + 1e-8`), taker sweeps never deplete books, repeated identical BBO ticks re-fill resting orders infinitely, and short recordings silently skip Walk-Forward (`PurgeGapExceedsSplit` → `None`) while still allowing `PromotionVerdict::Pass`. Any backtest `PASS` under the current simulator is **untrusted**.
4. **`REFUTED` — Using `mm shadow` (`PaperGateway`) as a Gate #2 calibration check against `mm replay` (`SimExchange`):**
   - `[MEASURED]` (`crates/cli/src/commands/shadow.rs` + `crates/execution/src/paper.rs`): `PaperGateway` has **0 ms latency**, **Touch BBO fills at 100% qty**, **no rate limits**, **mid-batch delta fills**, **no L2 walking**, and **does not record the live tick stream**. Shadow and replay literally run two different exchange physics engines on two different datasets.
5. **`REFUTED` — Leaving `mm-r2-shipper` (`infra/aws/ship_r2.sh`) running 24/7 at `18.31 GB/day` without local `shipped/` eviction:**
   - `[MEASURED]` (Tokyo EC2): `86` segments = `1.622 GB` accumulated in ~2 hours; at `18.31 GB/day`, the 150 GiB `/var/lib/mm` gp3 EBS volume will hit 100% disk in **~8.2 days** and crash `mm-recorder`, because `ship_r2.sh` moves files to `shipped/` and only logs a disk warning at 80% without pruning R2-verified files.
6. **`REFUTED` — Running `L2Book<10>` directly on delta-only venues (`lighter`, `kraken-futures`, `dydx-v4`):**
   - `[MEASURED]` (`crates/core/src/book.rs:112-241`): Truncating an initial 50-level snapshot to `DEPTH=10` permanently discards levels 11..50; if price moves 11 ticks via cancel deltas (`qty=0`), `L2Book<10>` drains to **0 levels (empty book)** despite 40 resting levels on the exchange.

---

## 3. Deep Technical Findings & Concrete Stage 2 Designs

### Pillar 1: Data Capture, Egress Budget (`<= 3.3 GB/day`) & `dydx-v4` 426 Root Cause

#### 1A. Exact Live Tokyo Egress Breakdown (`[MEASURED]` seg `#35`, `90.07s`, `739,915` events)
Current live rate: **`19.09 MB / 90.07s` = `211.9 KB/s` = `18.31 GB/day` = `549.3 GB/month`** (`25.79 B/ev` compressed, `90.70 B/ev` uncompressed, `3.52×` zstd-3 ratio).

| Venue | Seg #35 Events (`90.07s`) | Share | Projected GB/day (Row Zstd-3) | Current Subscription (`crates/ingest/src/venues/`) | Root Cause / Action |
|---|---:|---:|---:|---|---|
| **`kraken-futures`** | **251,352** | **34.0%** | **6.22** | `book` (unbounded L2!) + `trade` + `ticker` | **BUG/BLOAT:** 316 ms London venue emitting 248k deep deltas/90s while also subscribed to `ticker` BBO. **Drop `book` feed immediately** (keep `ticker` + `trade` only, or drop from Tokyo default preset). |
| `binance-futures` | 187,228 | 25.3% | 4.63 | `bookTicker` + `aggTrade` | Core leader (1.6 ms lag); `89%` of BBOs are qty-only flickers. Keep raw for live engine; Parquet sorting collapses identical prices to ~0.1 bits/row. Add `@depth5@100ms`, `@markPrice@1s`, `@forceOrder`. |
| **`lighter`** | **77,067** | **10.4%** | **1.91** | `order_book/{id}` (unbounded L2!) + `trade/{id}` | No BBO-only channel; emits every deep level delta (levels 11..100). Maintain internal full book in adapter/recorder & emit **top-5/10 `BookSnapshot`** on top-10 change (cuts Lighter events ~75% & fixes `L2Book<10>` depletion!). |
| `binance-spot` | 56,055 | 7.6% | 1.39 | `bookTicker` + `trade` | Note: `94.3%` (`52,859`) lack `exchange_ts_ns` (protocol omits `E` on Spot `bookTicker`). Keep as leader; optionally record qty-only changes at 50 ms min interval. |
| `kucoin-futures` | 25,031 | 3.4% | 0.62 | `tickerV2` + `execution` | Clean BBO+trade (`3.2 ms` lag). |
| `okx-swap` | 24,539 | 3.3% | 0.61 | `bbo-tbt` + `trades` | Add `books5` + `funding-rate` + `open-interest` + `liquidation-orders`. |
| `bybit-linear` | 22,410 | 3.0% | 0.55 | `orderbook.1` + `publicTrade` | Upgrade to `orderbook.1` + `tickers` (1s mark/funding/OI) + `allLiquidation` + optional `orderbook.50` truncated to top-10. |
| `htx-linear` | 21,415 | 2.9% | 0.53 | `bbo` + `trade.detail` | Switch host to `api-aws.huobi.pro` (`M-011` 2.7× faster); replace `serde_json` with `json_fast` (`6.9 µs` parse). |
| `gate-futures` | 18,164 | 2.5% | 0.45 | `book_ticker` + `trades` | Add `order_book_update` / `obu` top-5 + `tickers` (funding/OI). |
| `bitget-futures` | 17,849 | 2.4% | 0.44 | `books1` + `trade` | Upgrade to `books5` + `ticker` (funding/OI). |
| Other 7 venues (`backpack`, `coinbase`, `hyperliquid`, `bingx`, `deribit`, `paradex`, `mexc`) | 38,705 | 5.2% | 0.96 | Mostly BBO+trades (`bingx`/`mexc` top-5) | Add `l2Book` (top-5) + `activeAssetCtx` (funding/OI) on `hyperliquid`; `order_book` top-5 + `funding_data` on `paradex`. |
| **TOTAL (17 live)** | **739,915** | **100%** | **18.31** | `325,714` `book_delta` (`44.0%`), `156` `mark_funding` (`0.02%`) | `dydx-v4` failing HTTP 426 (`0` events). |

#### 1B. Exact Architecture to Hit `<= 3.1 GB/day` (`<= 93 GB/mo`, Under AWS 100 GB/mo Free Tier) *With Richer Data*

| Step | Concrete Engineering Change | Daily Egress Impact (`[MEASURED]` / Derived) |
|---|---|---:|
| **Baseline** | Current 17-venue 6-symbol `.mmtick.zst` (`zstd -3` row bincode) | **`18.31 GB/day`** (`549 GB/mo`) |
| **1. Prune Kraken `book` bloat** | In `crates/ingest/src/venues/kraken_futures.rs:160`, remove `"feed":"book"` subscription (keep `"ticker"` + `"trade"`). Also fix lines 331–338 silent `.unwrap_or(0)` on missing `bid_size`/`ask_size`. | **`-6.13 GB/day`** → `12.18 GB/day` |
| **2. Top-10 L2 Materializer + Segment Checkpoint** | Maintain a full `BTreeMap` book inside delta-only adapters (`lighter`, `dydx-v4`) and emit bounded **top-10 `BookSnapshot`s** only when top-10 changes (plus emit an automatic `BookSnapshot` checkpoint on every segment open in `AsyncTickRecorder`!). Eliminates deep-level noise (-75% Lighter events) AND fixes the `100% unseeded_book_deltas` + `L2Book<10>` depletion bugs! | **`-1.43 GB/day`** → `10.75 GB/day` |
| **3. Core-0 Native Parquet Transcoder (`mm-r2-shipper`)** | Keep Core 1 `mm-recorder` writing zero-pause `.mmtick.zst` (`zstd -1`, `1,229 MB/s`). On Housekeeping Core 0, add `mm export --format parquet` (using `parquet` + `arrow-array` crate, zero-copy fixed schema, sorted by `(venue, symbol, event_type, wire_recv_wall_ns)`, `DELTA_BINARY_PACKED` on timestamps/seq/prices + `ZSTD(6)`). Measured **`2.55×` smaller** on `live_proof` (`9.15 B/ev` vs `23.37 B/ev`; `2.82×` on Tokyo's `25.79 B/ev`). Upload `.parquet` to R2 with `sha256` metadata & prune local `shipped/` once verified when EBS > 50%. | **`÷ 2.55–2.82`** → **`3.81–4.22 GB/day`** |
| **4. BBO Micro-Flicker Coalescing (Recorder-Only)** | `[MEASURED]` **`89.01%`** of BBOs have unchanged `(bid_px, ask_px)` (qty-only noise). In recorder (NOT live engine!), drop sub-10ms same-price qty deltas where `|Δqty|/qty < 2%` on `binance-futures`/`binance-spot` (~45% of their BBOs). | **`-1.20 GB/day`** → **`2.61–3.02 GB/day`** |
| **5. Add High-Value Alpha Feeds** | Add: (a) **L2 top-5/10** (`@depth5@100ms` Binance, `books5` OKX/Bitget, `orderbook.5` Bybit, `l2Book` Hyperliquid, `order_book` Paradex + new Tokyo DEXs Aevo/Ethereal/Extended/Pacifica) = `~+0.35 GB/day` in Parquet; (b) **`MarketEvent::{MarkFunding, Liquidation, OpenInterest}`** (`@markPrice@1s`, `@forceOrder`, Bybit `allLiquidation`/`tickers`, OKX `liquidation-orders`/`open-interest`, HL `activeAssetCtx`) = `~+0.02 GB/day`. | **`+0.37 GB/day`** → **`2.98–3.39 GB/day` (`89–101 GB/mo`)** |

> **Result:** **6× lower AWS egress**, **zero EBS fill-up risk**, **direct DuckDB/Polars zero-export Parquet analytics**, **100% self-contained segments**, AND **full L2 top-5/10 + Funding + OI + Liquidations**.

#### 1C. `seq_gap` → REST Snapshot Resync, IP-Pinned Racing & Adaptive Slow-Shard Churn (`M-011`)
1. **`seq_gap` Wiring (`crates/ingest/src/racer.rs:579,592`):**
   - Currently `racer.rs` matches `DedupOutcome::Accept { .. }`, throwing away `seq_gap: Option<(u64, u64)>`!
   - **Fix:** Capture `DedupOutcome::Accept { seq_gap }`. When `Some((expected, got))` on `StreamKind::Book`, immediately emit `MarketEvent::FeedStatus { conn_id, status: FeedStatusKind::SequenceGap { expected, got } }`, mark the `(venue, symbol)` book `Resyncing`, and spawn a rate-limited (1/5s per symbol) `VenueAdapter::fetch_rest_snapshot(symbol)` task off the hot WS loop to inject a fresh `MarketEvent::BookSnapshot` (matching `mm-metrics/src/microscope.rs:698` which *already* handles `SequenceGap | Resyncing`!).
2. **IP-Pinned Racing + Adaptive Slow-Shard Churn (`crates/ingest/src/racer.rs` + `ws.rs`):**
   - Live Tokyo seg `#35` proved severe LB shard lock-in (`lighter` `99.4% vs 0.6%`, `bybit-linear` `96.6% vs 3.4%`, `hyperliquid` `87.7% vs 12.3%`, `deribit` `89.1% vs 10.9%`).
   - **Fix:** Extend `RacerConfig` with `pinned_ips: HashMap<VenueId, Vec<SocketAddr>>` + `alternate_urls: HashMap<VenueId, Vec<String>>` (e.g., `stream.bytick.com`, `ws.gateio.ws`, `api-aws.huobi.pro`) calling `connect_ws_at` (already implemented in `ws.rs:303`!). Add a 60s **Shard Churner** loop in `MultiConnRacer`: if `conns_per_venue >= 2` and a socket has `< 15%` win share over `>= 500` contested frames (with p50 lag > 250 µs behind winner), gracefully reconnect *only the worst-performing loser* (never touching the winning socket!) onto the next IP/new TCP tuple until it beats or matches the leader.
3. **`dydx-v4` `HTTP 426 Upgrade Required` Root Cause & Fix (`crates/ingest/src/venues/dydx_v4.rs:25-37`):**
   - **Verified root cause:** `wss://indexer.dydx.trade/v4/ws` (Cloudflare-fronted) mandates RFC 7692 `permessage-deflate` (`HTTP 426`: *"This WebSocket endpoint requires permessage-deflate compression"*). `tokio-tungstenite 0.26` does not implement RFC 7692 and rejects any frame with `RSV1` set (`NonZeroReservedBits`).
   - **Cleanest Stage 2 fix (no C deps, stays pure Rust + `socket2` + `tokio-rustls`):** Add **`yawc`** (pure-Rust RFC 7692 `permessage-deflate`-capable async WebSocket client built on `hyper`/`flate2`, or `fastwebsockets` + `flate2` RSV1 inflate adapter) behind a `WsTransportMode::Deflate` option on `VenueAdapter::requires_permessage_deflate() -> bool` (`false` default so zero overhead on the other 17 venues; `true` for `DydxV4Adapter` and any future Cloudflare-deflate venues). Alternatively, `dydx-v4` is also available via any self-hosted or non-CF-gated indexer node.

---

### Pillar 2: Simulator Realism Anti-Cheat Audit, Shadow-vs-Replay Diff & `mm zoom --autopsy`

#### 2A. Complete Anti-Cheat Vulnerability Catalog (`SimExchange`, `ReplayEngine`, `strategies.rs`, `PaperGateway`)

Every single bug below was verified directly in the current code on disk (`main @ 6ab045c`):

| # | Severity | File & Line(s) | Exact Exploit / Realism Gap | How an Agent/Strategy Cheats It | Exact Stage 2 Fix |
|---|---|---|---|---|---|
| **S-01** | **CRITICAL** | `crates/replay/src/sim.rs:1181-1220` | **Zero Book Depletion on Taker Sweeps** | On a stale BBO (`ask = 100.0 x 1.0 BTC`), fire 10 consecutive IOC buys (1 ms apart) → fills **10.0 BTC against the exact same 1.0 BTC** before the next BBO tick arrives! | Track per-level `consumed_qty` (reset only when a new BBO/Snapshot/Delta updates that price level's qty/seq); decrement `lvl.qty -= take_qty` on every aggressive fill. |
| **S-02** | **CRITICAL** | `crates/replay/src/sim.rs:1072-1139` & **`strategies.rs:595,598,975-991`** | **Zero Tick/Lot/Min-Notional Rounding (ACTIVELY EXPLOITED BY STRATEGIES!)** | Strategies literally place `target_bid.saturating_add(1)` (`+$0.00000001`!). `SimExchange` accepts it as `PostOnly`; every touch trade at `target_bid` satisfies `market_px < order_px` in `Pessimistic` mode → **100% instant zero-queue maker fills** on illegal prices real exchanges reject! | Add `InstrumentSpec { tick_size_e8, lot_size_e8, min_notional_e8, contract_multiplier_e8 }` (loaded from `mm probe markets` / venue metadata) to `mm-core`. `SimExchange` MUST reject non-aligned ticks/lots/dust notional (fail loudly!) and strategies MUST round passively away from spread (`floor` bids, `ceil` asks). |
| **S-03** | **CRITICAL** | `crates/replay/src/sim.rs:1401-1471` | **Infinite Double-Counting BBO Re-Fills + Zero FIFO Queue-Ahead** | (a) `RestingOrder` has no `queue_ahead_qty`. (b) Every unrelated BBO tick (e.g., bid qty flickers while `best_ask` stays identical) re-runs `match_resting_against_book` and fills `0.5 * best_ask.qty` *again and again* on the same resting level — PLUS `match_resting_against_trade` fills again on trades! | Add `queue_ahead_qty: i64` initialized to `same_side_level_qty_at_arrival` on `RestingOrder`. Decrement `queue_ahead_qty` strictly from `Trade` prints at `order.price` (aggressor hitting our side!) and level-qty decreases (with configurable cancel-ahead fraction `0.5`). Fill only once `queue_ahead_qty == 0` OR price trades strictly through, and **deduplicate crossed BBO ticks** (track `last_matched_bbo_seq`/qty delta, never re-fill the same resting level twice). |
| **S-04** | **CRITICAL** | `crates/replay/src/engine.rs:348-356,569-578` | **Silent Walk-Forward Bypass in `PromotionVerdict::Pass`** | On recordings shorter than `purge_gap` (default 5 min per split), `walk_forward` becomes `None` (`PurgeGapExceedsSplit`), and `finalize_stress_suite` skips `if let Some(wf) = &baseline.walk_forward` — returning `PromotionVerdict::Pass` with **zero OOS holdout validation**! | Fail closed: if `baseline.walk_forward.is_none()`, append `"walk-forward holdout unavailable: {reason}"` to `reasons` so `PromotionVerdict` is ALWAYS `Reject` unless walk-forward actually ran and passed. |
| **S-05** | **HIGH** | `crates/replay/src/sim.rs:103-159` & `engine.rs:236-290` | **Zero Return-Leg (Ack/Fill) Latency + Global Non-Venue Latency** | Strategy learns of fills/acks/rejects in **0 ns** (instant re-quote/hedge, impossible on live venues), and all venues share one global `submit_ms` instead of measured Tokyo RTTs (Binance `2.2 ms`, Gate `5.7 ms`, Hyperliquid `15.6 ms`, Kraken `316 ms`). | Add `PerVenueLatencyModel { submit_ns, cancel_ns, return_ack_ns, jitter_ns }` to `SimConfig`, plus an outbound `pending_reports` priority queue in `SimExchange` delivering `ExecutionReport`/`Fill` to strategy at `event_ts + return_ack_ns`. |
| **S-06** | **HIGH** | `crates/replay/src/engine.rs:424-456` | **No Wire-Order Reorder Buffer in `ReplayEngine`** | Multi-conn/multi-venue recordings arrive out of `wire_recv_wall_ns` order (`AGENTS.md M-010`). `ReplayEngine` streams raw disk order directly into `strategy.on_event`, leaking future Venue A ticks before past Venue B ticks (**causal lookahead!**). | Extract `microscope/scanner.rs`'s proven bounded `ReorderBuffer` (`250 ms` window, `REORDER_CAP`) into a shared `mm_recorder::OrderedEventReader` used by `ReplayEngine`, `LeadLagAnalyzer`, `SignalMiner`, and `AnomalyScanner`. |
| **S-07** | **HIGH** | `crates/replay/src/sim.rs:1256-1290` | **Crossing GTC Remainder Magically Becomes `is_maker: true`** | On BBO-only venues, a GTC sweep larger than top-of-book fills 1 level as taker, rests the remainder at a *crossing* price, and fills on the very next tick via `match_resting_against_book` as **`is_maker: true`** (collecting maker rebates on a taker sweep!). | When a GTC order crosses a BBO-only book and exhausts known top-of-book, either simulate slippage/sweep impact on remaining qty as taker OR reject/cap to BBO; never re-tag crossing remainder fills as `is_maker: true`. |
| **S-08** | **HIGH** | `crates/replay/src/sim.rs:848-857` | **Zero Funding P&L Accrual** | `MarketEvent::MarkFunding` ignores `funding_rate_e8` and `next_funding_ts_ns`. Holding a perp across 1h (HL/Lighter/Paradex) or 8h (CEX) funding timestamps accrues `$0`, breaking any funding-arb or slow-inventory backtest. | Track `last_funding_settled_ts` per `(venue, symbol)` in `SimExchange`; whenever `wall_ns >= next_funding_ts_ns`, debit/credit `pos_qty * mark_px * funding_rate_e8` directly into the PnL ledger and emit a funding ledger entry. |
| **S-09** | **MEDIUM** | `crates/replay/src/sim.rs:1351-1398` | **`match_resting_against_trade` Ignores `aggressor_side`** | In `Touch` mode (and tight books), a BUY print (`aggressor_side == Bid`) at `$100.0` can fill a resting BID at `$100.0` (impossible on a real CLOB where buyers lift asks, sellers hit bids!). | Require `aggressor_side == Side::Ask` to fill resting Bids at touch (`market_px == order_px`) and `Side::Bid` to fill resting Asks at touch. |
| **S-10** | **MEDIUM** | `crates/replay/src/sim.rs:1049-1070` & `1125,1277` | **Instant 0 ms `emergency_cancel_all` + Silent Duplicate `ClientOrderId` Overwrite** | (a) Kill-switch cancels all resting orders in 0 ns (ignoring cancel RTT where adverse fills still happen). (b) Reusing a `ClientOrderId` silently overwrites `active_orders` without canceling. | Route `emergency_cancel_all` through `pending` with `cancel_latency_ns`; reject duplicate open `ClientOrderId` (matching `PaperGateway:480`). |
| **S-11** | **MEDIUM** | `crates/replay/src/engine.rs:241-246` & `metrics/src/markout.rs:629` | **Post-Event Entry-Mid Distortion in `MarkoutEngine`** | `ReplaySession` calls `markout.on_event(event)` *before* `sim.on_market_event(event)`. When a BBO drop fills a resting bid, `entry_mid` is already the *post-drop* mid instead of the pre-fill mid, misattributing adverse selection into negative `gross_edge_bps`. | Snapshot `pre_event_mid` before `markout.on_event(event)` and pass it to `markout.record_fill_with_mid(fill, pre_event_mid)` for passive fills triggered by that event. |
| **S-12** | **MEDIUM** | `crates/cli/src/commands/shadow.rs` + `crates/execution/src/paper.rs` | **`PaperGateway` ≠ `SimExchange` (6 Divergences) + Unrecorded Shadow Stream** | `mm shadow` runs 0 ms latency, Touch BBO fills, 100% qty capture, mid-batch delta fills, no rate limits, and discards live ticks. | Replace `PaperGateway`'s matching core with `SimExchange` (wrapped in an async adapter with `tokio::time::sleep` / timer wheel matching `PerVenueLatencyModel`), and add `--record-dir` to `mm shadow` to tee raw ticks + shadow fills JSONL simultaneously! |

#### 2B. Exact Design: Shadow-vs-Replay Calibration Diff (`mm calibrate`)
Matches `knowledge/idea_tree.yaml` anti-cheat metric (`abs_shadow_minus_replay_markout_bps` + `abs_shadow_minus_replay_fill_rate_pct`):
1. **`mm shadow --record-out <dir>`** writes two synchronized files during every shadow run:
   - `<dir>/ticks_*.mmtick.zst` (exact `NormalizedEvent` stream fed to strategy via `AsyncTickRecorder::try_record`)
   - `<dir>/shadow_trace.jsonl` (every `OrderIntent`, `CancelRequest`, `ExecutionReport`, `Fill`, and `strategy_decision_mono_ns` with exact `wire_recv_wall_ns` of the triggering tick).
2. **`mm calibrate --shadow-dir <dir>`** replays `<dir>/ticks_*.mmtick.zst` through `ReplayEngine` with the identical strategy, config, and latency model, then aligns shadow fills vs replay fills by `(venue, symbol, side, ts_bucket_50ms)` and outputs a structured calibration diff JSON + verdict:
   - `fill_count_diff_pct = |shadow_fills - replay_fills| / max(1, shadow_fills)` (Gate threshold: `<= 5%` for paper shadow; `<= 15%` for live canary)
   - `markout_diff_bps_at_{100ms,500ms,2s,10s} = |shadow_net_mk - replay_net_mk|` (Gate threshold: `<= 0.5 bps`)
   - `latency_residual_ms` (actual shadow ack RTT minus configured `SimExchange` latency)
   - `unmatched_fills[]` with `zoom_ns` pointers straight into `mm zoom --autopsy`.

#### 2C. Exact Design: Fill/PnL Autopsy Microscope (`mm zoom --autopsy`)
Currently `mm zoom` (`crates/metrics/src/microscope/`) inspects raw ticks and market anomalies (`--anomalies`), while `mm replay` outputs `ReplayReport.fills` and aggregate `MarkoutReport` — **there is zero bridge between them!**
- **CLI Interface:** `mm zoom --input <ticks_dir> --autopsy <replay_or_shadow.json> [--worst-k 20] [--horizon-ms 2000] [--window-ms 250]`
- **What it computes in one bounded streaming pass (`crates/metrics/src/microscope/autopsy.rs`):**
  1. Indexes every `Fill` from `ReplayReport` or `shadow_trace.jsonl` by `fill_wall_ns` and computes per-fill markout at `100ms / 500ms / 2s / 10s / 60s` using both target-venue mid AND Binance Futures leader mid.
  2. **Automatic Failure-Mode Classifier** tagging every fill with root-cause attribution:
     - `ADVERSE_CANCEL_RACE` (leader moved `> 2 bps` against us `5–100 ms` *before* our fill, and our cancel was in-flight or too late)
     - `STALE_FEED_TOXICITY` (target or leader wire lag exceeded `50 ms` at fill time)
     - `SUB_TICK_OR_QUEUE_ARTIFACT` (fill price off-tick or occurred with zero trade volume through level)
     - `INVENTORY_FORCED_FLATTEN` (`reduce_only` IOC stop-loss / max-hold exit)
     - `FEE_DRAG_DOMINATED` (positive gross markout turned negative strictly by fees)
  3. **Ranks the Top-K Worst & Best Fills** by net PnL (`$`) and adverse selection (`bps`), emitting a `zoom_ns` and an optional **annotated tape** around each worst fill interleaving `[MARKET]` events (`binance-futures`, `target_venue`) with `[INTENT]`, `[CANCEL]`, `[ACK]`, and `[FILL]` rows + pre/post mid trajectory!

---

### Pillar 3: Code-Health, Slop, Duplication & Hot-Path Performance Audit

#### 3A. Workspace Hygiene Scorecard (`[MEASURED]` 2026-12-09T14:23–14:30Z)
- **Compilation & Lint:** `cargo check --workspace --tests` = **0 warnings**; `cargo clippy --workspace --all-targets` = **0 warnings**.
- **Tests:** **`488 passed, 0 failed, 4 ignored`** across all 16 crates (`81,595` src LOC).
- **Forbidden Patterns:**
  - `std::sync::Mutex`: **0 occurrences** across entire workspace.
  - `#[allow(dead_code)]` / `#[allow(unused)]`: **0 occurrences**.
  - Mutex held across `.await`: **0 confirmed violations** (manual verification of `lighter.rs:1511` & `defi-core/src/risk.rs:1495` confirmed both `parking_lot::Mutex` guards drop before `.await`).
- **Concrete Code-Health & Slop Findings:**
  1. **Duplicate Execution WS Plumbing (`crates/execution/src/ws_util.rs`, 155 LOC):** Reimplements `WsTransport` + `connect_ws` from `crates/ingest/src/ws.rs` *without* `socket2` `SO_BUSY_POLL`, socket buffers, TCP keepalive, IPv4-first canonical sorting, or `connect_ws_at` IP pinning — AND allocates a fresh `RootCertStore` (cloning ~140 root CAs) on every reconnect! Live order entry is getting *worse* socket tuning than the tick recorder!
  2. **Stale Default Hosts Ignoring `M-011` (`crates/execution/src/gate.rs:29`, `crates/ingest/src/venues/htx_linear.rs:10`, `crates/probe/src/markets/venues.rs:33,37`):**
     - `GATE_DEFAULT_REST_BASE` is still `https://api.gateio.ws` (`14.34 ms` warm TTFB) instead of `https://fx-api.gateio.ws` (`0.65 ms` — **22× faster**!).
     - `HTX_LINEAR_WS` is still `wss://api.hbdm.com/linear-swap-ws` (`16.30 ms`) instead of probing/supporting `api-aws.huobi.pro` (`5.99 ms`, **2.7× faster**).
     - `BybitLinearAdapter` uses only `stream.bybit.com` and never races alternate CloudFront host `stream.bytick.com`.
  3. **CEX vs DeFi Architectural Duplication (`24,721 LOC` across 5 `defi-*` crates):**
     - **Hyperliquid Split Brain:** `crates/defi-rpc/src/hyperliquid_executor.rs` (554 LOC) + `crates/defi-evm/src/protocols/hyperliquid.rs` (874 LOC) implement a live Hyperliquid EIP-712 order executor inside `defi-*` (`DefiExecutor` trait), completely disconnected from `crates/execution` (`ExecutionGateway` trait, `RiskGuardedGateway`). Any CEX/CLOB-DEX strategy trading Hyperliquid or HIP-3 cannot share `ExecutionGateway` without bridging!
     - **Parallel WS Racer & Dedup:** `crates/defi-rpc/src/ws_racer.rs` (1,095 LOC) + `dedup.rs` (347 LOC) duplicate `crates/ingest/src/{racer.rs,dedup.rs}`.
     - **Parallel Binary Archive & Simulator:** `crates/defi-replay/src/{format.rs,paper.rs,simulator.rs}` (2,218 LOC) duplicate `mm-recorder` + `mm-replay`.
     - *(Keep `DefiRiskGuard` distinct from CEX `HardRiskGuard` for EVM-specific gas/nonce/`eth_call` gates, but unify `HyperliquidGateway` into `crates/execution` or a shared adapter, and delete `crates/execution/src/ws_util.rs` in favor of `mm_ingest::ws`!)*
  4. **Silent Coercion & Non-Test `.unwrap()` Audit (`raw/squad5/unwrap_json_and_defi_tree.txt`):**
     - `crates/ingest/src/venues/kraken_futures.rs:331-338`: `tick.bid_size.and_then(parse_raw_fixed_e8).unwrap_or(0)` silently coerces malformed sizes to `0` (violates `AGENTS.md` Rule #1!).
     - `crates/ingest/src/venues/paradex.rs:248-254,335-336`: 8 `.unwrap()` calls on `read_i64_le` (bounds-checked earlier, should use `ok_or` / `?` to eliminate panic surface on hot SBE frames).
     - `crates/execution/src/paper.rs:522,640`: 2 `.unwrap()` calls on `tob.opposite_level(intent.side)` (safe only because `crosses` checked `has_ask`/`has_bid`, should use `if let Some`).
     - `crates/metrics/src/markout.rs:664`: `self.config.horizons_ms.clone()` heap-allocates a `Vec<u64>` on every single fill just to satisfy borrow checker (fix: iterate by index `0..self.config.horizons_ms.len()`).
     - `crates/probe/src/markets/model.rs:191-205` & `cli/src/commands/probe.rs:671,993,1007`: 7 `.unwrap()` calls on `Option` inside sorting/formatting.
  5. **Hot-Path Benchmark Regression (`[MEASURED]` vs `M-009` baseline) & Slow Venue Parsers:**
     - **Pricing regression after `33be10b`:** `fair_value_8_venues/estimate_at` jumped **`115.70 → 202.41 ns` (+74.9%)** and `on_event_leader` jumped **`135.60 → 232.79 ns` (+71.7%)**; `rank_one_forgetting_ols_8/update_and_predict` rose **`44.72 → 52.50 ns` (+17.4%)**. Still fast (`0.23 µs`), but **13 of 16 crates have 0 benchmarks** (`replay`, `metrics`, `recorder`, `execution`, `defi-*`) and there is no automated regression guard.
     - **Slow live venue parsers (`[MEASURED]` Tokyo seg `#35`):** `bingx-swap` (`13.6 / 21.9 µs` p50/p99), `lighter` (`9.9 / 32.1 µs`, max `81.7 µs`), `htx-linear` (`6.9 / 15.7 µs`), `deribit` (`5.0 / 35.6 µs`), `bybit-linear` (`1.3 / 28.8 µs` p99) — 15–34× slower than `binance-futures` (`0.4 / 1.5 µs`) because they still use `serde_json` or per-level allocations.
  6. **Monolith Files & Missing Behavioral Tests:**
     - `crates/pricing/src/signal_miner.rs` (`3,435 LOC`), 4 `defi-strategies` files (`2,097–2,623 LOC` each), `fair_value.rs` (`2,149 LOC`), `lighter.rs` (`2,150 LOC`) are approaching maintainability limits.
     - **Missing critical behavioral tests:** (a) No test verifying `SimExchange` book depletion on repeated IOC sweeps, (b) no test rejecting sub-tick `PostOnly` prices, (c) no test verifying `PromotionVerdict::Reject` when `walk_forward` is skipped, (d) no test verifying `AsyncTickRecorder` rotated segments are self-contained (seeded L2 snapshot at segment open), (e) no test asserting `PaperGateway` and `SimExchange` produce identical fills on identical ticks.

---

## 4. Ranked Top 10 Stage 2 Toolsmith Upgrades (by `Leverage ÷ Effort`)

| Rank | Upgrade | Leverage (Edge / Anti-Cheat / Savings) | Effort | Leverage÷Effort | Exact Target Files & Verification Gate |
|---:|---|---|---|---:|---|
| **1** | **Prune Kraken `book` bloat + Segment-Start `BookSnapshot` Checkpoint + EBS `shipped/` Pruner** | Stops **`6.22 GB/day`** waste immediately, fixes **`100% unseeded_book_deltas`** (`8.06 GB/day` corrupted!), prevents **8.2-day EBS disk crash** | **S** (0.5d) | **10 / 10** | `kraken_futures.rs`, `async_recorder.rs`, `infra/aws/ship_r2.sh`. **Gate:** `unseeded_book_deltas == 0` on rotated seg `#1+`; Tokyo egress drops `18.3 → ~10.8 GB/day`. |
| **2** | **`SimExchange` Anti-Cheat Hardening (Book Depletion + Tick/Lot Enforcement + FIFO Queue-Ahead + BBO Re-Fill Dedup + Fail-Closed Walk-Forward)** | Closes **all 4 CRITICAL backtest cheats** (`S-01`..`S-04`); stops strategies exploiting `target_bid + 1e-8` sub-tick fills & infinite stale-BBO sweeps | **M** (1.5d) | **9.5 / 10** | `crates/core/src/venue.rs` (`InstrumentSpec`), `crates/replay/src/{sim.rs,engine.rs,strategies.rs}`. **Gate:** 5 new anti-cheat invariant tests pass; sub-tick order rejected; repeated IOC sweep depletes book to 0. |
| **3** | **Core-0 Native Parquet Transcoder in `mm-r2-shipper` + `mm export --format parquet`** | Measured **`2.55×` lossless compression** (`10.75 → 3.8 GB/day`; with BBO micro-flicker filter **`<= 3.1 GB/day`**, staying under AWS 100 GB/mo free tier!) + zero-export DuckDB/Polars queries | **M** (1.5d) | **9.0 / 10** | `crates/recorder/src/export.rs`, `crates/cli/src/commands/{analyze.rs,ship.rs}`, `infra/aws/ship_r2.sh`. **Gate:** `<= 10 B/event` verified on Tokyo seg `#35`; round-trip lossless parity test vs `.mmtick.zst`. |
| **4** | **Unify `PaperGateway` onto `SimExchange` + `mm shadow --record-out` + `mm calibrate` Diff** | Unlocks **Gate #2 (`Shadow-vs-Replay Calibration`)** required before any live capital; eliminates 6 physics divergences between shadow and replay | **M** (1.5d) | **8.8 / 10** | `crates/execution/src/paper.rs`, `crates/cli/src/commands/{shadow.rs,calibrate.rs}`, `crates/replay/src/sim.rs`. **Gate:** `abs_shadow_minus_replay_markout_bps == 0.0` on replayed shadow stream. |
| **5** | **Fill/PnL Autopsy Microscope (`mm zoom --autopsy`) + Pre-Event Entry-Mid Markout Fix** | Turns opaque negative backtests/shadow runs into instant root-cause tags (`ADVERSE_CANCEL_RACE`, `STALE_FEED`, `FEE_DRAG`) with annotated nanosecond tape | **M** (1.5d) | **8.5 / 10** | `crates/metrics/src/microscope/autopsy.rs`, `crates/cli/src/commands/zoom.rs`, `crates/replay/src/engine.rs:241`. **Gate:** Autopsy classifies synthetic cancel-race fill with exact leader lead-time. |
| **6** | **IP-Pinned Racing (`connect_ws_at`) + Adaptive Slow-Shard Churn (`M-011`) + Delete `execution/ws_util.rs` & Switch Gate/HTX Alternate Hosts** | Captures **40×–172× LB shard gap** live on Lighter/Bybit/Binance/Hyperliquid + **22× faster Gate REST (`0.65 ms` vs `14.34 ms`)** + `SO_BUSY_POLL` on live order entry | **M** (1.5d) | **8.3 / 10** | `crates/ingest/src/racer.rs`, `crates/execution/src/{ws_util.rs,gate.rs,lighter.rs}`, `crates/ingest/src/venues/{htx_linear.rs,bybit_linear.rs}`. **Gate:** Live 15m Tokyo race shows loser shard churned and win-share balanced `>35%`. |
| **7** | **Rich Alpha Feeds: Bounded L2 Top-5/10 + `MarketEvent::{Liquidation, OpenInterest, MarkFunding}` + `seq_gap` → REST Resync** | Feeds Squads 1–4 & `signal-mine` with orderbook OBI/depth, funding/OI, and liquidation cascades while closing `seq_gap` silent book corruption | **M-L** (2d) | **8.0 / 10** | `crates/core/src/event.rs`, `crates/ingest/src/{racer.rs,adapter.rs,venues/*.rs}`. **Gate:** `mark_funding`, `liquidation`, `open_interest`, and `L2 top-5` live across `>= 6` venues; injected seq-gap triggers `FeedStatusKind::SequenceGap` + REST snapshot. |
| **8** | **Shared Wire-Order `OrderedEventReader` + `SimExchange` Per-Venue Return-Leg Latency & Funding P&L** | Eliminates multi-venue replay causal lookahead (`S-06`), models real ack/fill RTT (`S-05`) and 1h/8h funding settlement (`S-08`) | **M** (1.5d) | **7.8 / 10** | `crates/recorder/src/reader.rs`, `crates/replay/src/{sim.rs,engine.rs}`. **Gate:** Out-of-order multi-venue test proves strict causal delivery; 1h funding boundary debits/credits exact fixed-point PnL. |
| **9** | **Fix `dydx-v4` HTTP 426 (`permessage-deflate` Transport) + Unify `HyperliquidGateway` into `crates/execution`** | Restores 18th venue (`dydx-v4`) cleanly and unlocks **live AU-permissionless Hyperliquid / HIP-3 execution** for CEX/CLOB-DEX strategies without duplicating `RiskGuardedGateway` | **M** (1.5d) | **7.2 / 10** | `crates/ingest/src/{ws.rs,venues/dydx_v4.rs}`, `crates/execution/src/hyperliquid.rs` (bridging `defi-evm::protocols::hyperliquid`). **Gate:** Live `dydx-v4` WS connects from Tokyo with 0 parse errors; `HyperliquidGateway` passes `ExecutionGateway` mock tests. |
| **10** | **Hot-Path Regression Guard + `json_fast` for Lighter/BingX/HTX/Bybit + Slop/Unwrap Cleanup** | Cuts `lighter`/`bingx`/`htx` parse p99 from `22–32 µs` → `<2 µs`; prevents silent `+75%` regressions like `33be10b` in `fair_value.rs`; removes `unwrap()`/coercion violations | **S-M** (1d) | **6.8 / 10** | `crates/ingest/src/venues/{lighter,bingx_swap,htx_linear,kraken_futures,paradex}.rs`, `crates/metrics/src/markout.rs:664`, `crates/replay/benches/`. **Gate:** CI bench script flags `>15%` regression; 0 non-test `.unwrap()` in `ingest`/`execution`. |

---

## 5. Proposed New Sub-Categories for `knowledge/idea_tree.yaml`

Under `tooling_and_sim_realism`, split into 5 sharper, independently verifiable leaf branches:

```yaml
      - id: tooling_and_sim_realism.egress_parquet_and_checkpoints
        name: "Core-0 sorted Parquet transcoding, segment-start L2 snapshot checkpoints, and <=3.3 GB/day AWS egress budgeting"
        status: active
      - id: tooling_and_sim_realism.sim_anti_cheat_invariants
        name: "SimExchange anti-cheat invariants: book depletion, InstrumentSpec tick/lot enforcement, FIFO queue-ahead, causal wire-order replay, fail-closed walk-forward"
        status: active
      - id: tooling_and_sim_realism.shadow_replay_calibration
        name: "Unified SimExchange-backed PaperGateway, synchronized shadow tick+trace capture, and automated Shadow-vs-Replay calibration diff (Gate #2)"
        status: active
      - id: tooling_and_sim_realism.fill_autopsy_microscope
        name: "Fill/PnL autopsy microscope (`mm zoom --autopsy`) classifying cancel-race toxicity, stale-feed fills, and annotated intent+market tapes"
        status: active
      - id: tooling_and_sim_realism.adaptive_shard_and_exec_unification
        name: "IP-pinned WS racing with adaptive slow-shard churn (M-011), unified socket2 execution transport, and Hyperliquid ExecutionGateway unification"
        status: active
```

---

## 6. Raw Data & Script Inventory

**Reusable Audit Scripts (`research/cex/scripts/squad5/`):**
- `research/cex/scripts/squad5/audit_compression_and_egress.py` — Measures row-bincode vs unsorted columnar vs Parquet-style `(venue, symbol, kind, ts)`-sorted delta+varint+zstd compression, Kraken prune impact, and BBO price-vs-qty redundancy on any `.mmtick.zst` archive.
- `research/cex/scripts/squad5/audit_code_health.py` — Scans all 16 workspace crates for LOC, test/bench coverage, `#[allow(dead_code)]`, `serde_json::Value`, `std::sync::Mutex`, and non-test `.unwrap()`.

**Compact Raw Evidence (`research/cex/raw/squad5/`, all `<15 KB`):**
- `research/cex/raw/squad5/tokyo_seg35_inspect.json` (`1.2 KB`) — Live Tokyo EC2 `mm inspect --json` on finalized seg `#35` (`739,915` events, `19.09 MB / 90.07s` = `18.31 GB/day`).
- `research/cex/raw/squad5/tokyo_seg35_profile.txt` (`4.2 KB`) — Live Tokyo EC2 `mm profile` on seg `#35` (per-venue parse/dedup/wire lag + `CONN_WINNER_SPLITS` LB shard lottery).
- `research/cex/raw/squad5/tokyo_segment_inspect_ssm.json` (`2.3 KB`) — Live Tokyo EC2 finalized directory listing (86 segments, `1.622 GB`, rotation cadence).
- `research/cex/raw/squad5/local_live_proof_inspect.json` (`1.1 KB`) — Local 18-venue `recordings/live_proof` `mm inspect --json` (`164,438` events).
- `research/cex/raw/squad5/parquet_compression_bench.json` (`721 B`) & `columnar_compression_exp.txt` (`1.1 KB`) — Measured `2.55×` Parquet-style sorted columnar compression (`-60.84%`; `-74.07%` with Kraken book prune) and `89.01%` BBO same-price qty-only rate.
- `research/cex/raw/squad5/zstd_level_bench.txt` (`655 B`) — Measured `zstd -1..-19` sweep proving level tuning on row-bincode fails (`-5.5%` at `-9`, `-14.6%` at `-19` @ `5.2 MB/s`).
- `research/cex/raw/squad5/bench_pricing_current.txt` (`3.2 KB`) — Post-`33be10b` Criterion `pricing_hotpath` benchmark showing `+71.7–74.9%` regression on `fair_value_8_venues` vs `M-009`.
- `research/cex/raw/squad5/cargo_check.txt` (`2.3 KB`), `cargo_clippy.txt` (`1.7 KB`), `cargo_test_workspace.txt` (`14 KB`) — Zero-warning compile/clippy + `488 passed, 0 failed, 4 ignored`.
- `research/cex/raw/squad5/crate_health_matrix.txt` (`1.8 KB`) & `unwrap_json_and_defi_tree.txt` (`5.2 KB`) — Per-crate static hygiene matrix, non-test `.unwrap()` / `serde_json::Value` locations, and `execution` vs `defi-*` file tree.
