# rust_crypto_mm — Workspace Architecture & Engineering Rules

High-performance Rust crypto market-making and multi-venue market data engine (edition 2024), built to run on Linux AWS hosts with low-latency socket tuning, N-way WebSocket connection racing + O(1) packet deduplication, binary tick recording/replay, and diagnostic tooling.

## Workspace Layout

```
crates/
  core/       Zero-alloc hot-path domain types: VenueId, SymbolId/SymbolRegistry,
              fixed-point Price/Qty (1e-8), flat L2Book<DEPTH>, MonotonicClock,
              EventTimings, NormalizedEvent, OrderIntent, ExecutionReport, shared traits
  ingest/     Low-latency WS connector (socket2 TCP_NODELAY / SO_BUSY_POLL),
              MultiConnRacer (N independent WS connections per venue),
              PacketDeduplicator (seq ring + hash fallback + race latency savings),
              VenueAdapter trait & per-venue typed parsers (src/venues/)
  recorder/   Binary tick recording format v1 (zstd-framed) & TickWriter / TickReader
  replay/     Deterministic event-loop replay simulator & fill model
  risk/       Pre-trade & runtime HardRiskGuard (max notional, daily loss, rate, fat-finger)
  metrics/    HdrHistogram latency summaries, per-venue race telemetry, markout tracker
  pricing/    Online OLS fair-value estimator & cross-venue lead-lag signals
  execution/  ExecutionGateway implementations (PaperGateway, Gate.io, Lighter)
  cli/        Unified `mm` CLI (`ingest`, `record`, `replay`, `profile`, `lead-lag`, `markouts`)
config/       Clean example YAML configs (no secrets)
docs/         Architecture, Linux topology, venue WS specs, fair value learnings, legacy notes
libs/lighter/ Native Lighter signer shared libraries (.so / .dylib)
```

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
