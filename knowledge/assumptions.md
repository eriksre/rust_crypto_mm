# Unverified Assumptions (`ASSUMPTION`)

> Every assumption below currently underpins our infrastructure, venue selection, or strategy modeling. **Priority High** items MUST be tested in the first 48 hours after spinning up the `ap-northeast-1` (Tokyo) EC2 box and promoted to [`measured.md`](measured.md) or moved to [`refuted.md`](refuted.md).

---

### A-001: Origin AWS Regions & Real Tokyo-to-Exchange RTTs for CDN-Fronted Venues
- **Status:** `ASSUMPTION` (Priority: **High**)
- **Claim:** From `ap-northeast-1` (Tokyo), WS wire-to-exchange latency (and order-entry RTT) is `<15 ms` for Hyperliquid, Bitget, and KuCoin; `40–75 ms` for Bybit, OKX, HTX, MEXC, and BingX; and `180–240 ms` for Coinbase, Kraken Futures, Deribit, Paradex, and dYdX v4.
- **Basis:** Public vendor architecture notes + CDN POP observations from Sydney (`docs/aws_linux_topology.md`).
- **Risk If Wrong:** If a target execution venue (e.g., Lighter, Paradex, or Hyperliquid) actually has much lower RTT from `eu-west-1` or `ap-southeast-1`, or if a "leader" feed arrives *after* our execution venue due to CDN detour, lead-lag signals will be inverted or stale.
- **Falsification Test:** Run a 5-minute `chrony`-synced (`<50 µs` offset) probe from Tokyo EC2 measuring `(local_recv_utc_ns - exchange_ts_ns)` p50/p95/p99 across all 18 venues + authenticated ping/order-cancel RTT on target execution venues (`N >= 1,000` frames per venue).

### A-002: Lighter Execution Latency (~120 ms) & Standard-Tier Artificial Delay vs Premium Tier
- **Status:** `ASSUMPTION` (Priority: **High**)
- **Claim:** Lighter Standard accounts pay `0 bps` maker / `0 bps` taker at the cost of a deterministic execution delay (~150–300 ms) and strict `sendtx` quotas, whereas Premium accounts trade fees (`~0.4 bps` maker / `~2.8 bps` taker) for lower latency.
- **Basis:** Public Lighter docs + repo history (`config/lighter_mvp.yaml`, commit `dabeda5`).
- **Risk If Wrong:** If Standard-tier delay is longer (e.g., >500 ms) or applied asymmetrically to cancels vs takes, passive quotes get adversely selected on every fast move; conversely, if Standard-tier cancels are fast (~100 ms) while takers are delayed, maker-fade edge is much stronger than assumed.
- **Falsification Test:** From Tokyo EC2, send 50 paired cancel-only and far-from-mid place+cancel probes on Lighter Standard (and check `sendtx` quota headers/errors); log `ack_ts - send_ts` and `exchange_exec_ts - send_ts` histograms.

### A-003: Actual Account-Level Fee Tiers (Especially MEXC API vs UI, Paradex Pro vs Retail, Backpack, Hyperliquid)
- **Status:** `ASSUMPTION` (Priority: **High**)
- **Claim:** Public fee tables in [`venues.md`](venues.md) accurately reflect our actual authenticated API trading accounts (notably: MEXC API accounts may face **6–8 bps** instead of retail 0/2 bps; Paradex API accounts may face **0.5/2.0 bps** instead of 0/0 bps retail).
- **Basis:** Web-searched 2025/2026 public fee schedules (unverified against authenticated fills).
- **Risk If Wrong:** A 2–6 bps fee surprise turns a +3 bps gross signal into a guaranteed money-loser.
- **Falsification Test:** Execute 1 minimum-notional maker fill and 1 minimum-notional taker fill on each candidate execution venue via API, read the exact `fee` and `fee_rate` fields from the private fill report, and record in `measured.md`.

### A-004: Multi-Connection WebSocket Racing Actually Shaves Tail Latency on CloudFront/Cloudflare Venues
- **Status:** `ASSUMPTION` (Priority: **Medium**)
- **Claim:** Opening 2–3 concurrent WS connections per venue (racing into an O(1) `seq` deduplicator) reduces p95/p99 feed arrival jitter by `>10 ms` and eliminates single-connection stall/reset blind spots (especially on Gate.io, Binance, Bybit, OKX, Hyperliquid).
- **Basis:** Empirical HFT practice across ECMP load-balanced exchange gateways and CDN POPs.
- **Risk If Wrong:** Extra connections burn TLS CPU, hit per-IP WS connection limits (e.g., Paradex `x-ratelimit-limit: 20/s`), or route over the identical backend gateway with zero latency diversity.
- **Falsification Test:** On Tokyo EC2, race 3 simultaneous WS connections to each target venue for 1 hour; log `(conn_id_winner, arrival_delta_ms = second_arrival - first_arrival)` distribution (`N >= 50,000` events). Keep racing ONLY on venues where p95 `arrival_delta_ms > 2 ms` or reset-continuity protection is needed.

### A-005: Long-Tail Altcoin Perps Lag Major Leaders (Binance/Bybit/OKX) by 200 ms – 5 s During Impulses
- **Status:** `ASSUMPTION` (Priority: **High**)
- **Claim:** Outside BTC/ETH/SOL, mid- and small-cap perpetuals on Tier-2 CEXs (Gate, MEXC, Bitget, KuCoin, HTX, BingX) and DEXs (Hyperliquid, Lighter, Backpack, Paradex, dYdX) exhibit exploitable price-discovery lag (`200 ms – 5 s`) and larger post-impulse overshoot than BTC/ETH.
- **Basis:** Thinner MM coverage, slower cross-venue inventory rebalancing, and higher retail flow share on long-tail pairs.
- **Risk If Wrong:** Sophisticated cross-venue takers may already arb all Tier-2/DEX alt perps within 50–150 ms, leaving only toxic adverse selection for anyone entering at >200 ms.
- **Falsification Test:** Record 72 hours of synchronized ticks from Tokyo EC2 across 15–30 symbols (majors + mid-caps + long-tail alts) across all reachable venues; compute cross-correlation peak lag (`ccf` at 50 ms bins) and conditional markout after leader moves (`>= 10 bps` in 1s).

### A-006: Exchange Matching-Engine Timestamps Have Bounded Clock Skew (<5 ms)
- **Status:** `ASSUMPTION` (Priority: **Medium**)
- **Claim:** Exchange-emitted timestamps (`T`, `cts`, `ts`) are NTP/PTP synchronized closely enough to compute meaningful one-way wire latency (`local_chrony_ns - exchange_ts_ns`).
- **Basis:** Standard exchange infrastructure practice; not yet verified across all 18 venues simultaneously.
- **Risk If Wrong:** An exchange with +40 ms clock drift will falsely appear "40 ms faster" or "40 ms laggier" in wire-time models (`time_basis: wire` vs `exchange`), corrupting recency weights and Kalman variance `R`.
- **Falsification Test:** From `chrony`-synced Tokyo EC2, compute `min(local_recv_ns - exchange_ts_ns)` over 24 hours per venue; compare against measured `TCP_RTT / 2`. Any venue with negative `min_delta` or `min_delta` far off `RTT/2` has clock skew and must be corrected via per-venue rolling baseline subtraction.

### A-007: Contract Multipliers & Lot-Size Normalization Across Venues Are Consistent
- **Status:** `ASSUMPTION` (Priority: **Medium**)
- **Claim:** All contract-denominated venues (Gate.io, OKX, MEXC, KuCoin, HTX, Deribit) expose exact `quanto_multiplier` / `ctVal` / `contractSize` via public REST instrument endpoints at startup so cross-venue trade sizes and book depths can be converted cleanly into USD notional.
- **Basis:** Exchange API docs + prior repo bug (`docs/next_prompt.md`: `"Fix trade size stuff for gate and okx"`).
- **Risk If Wrong:** Volume-weighted microprice, orderbook imbalance, and trade-flow features will be mis-scaled by `10x–1000x` across venues, silently breaking multi-venue signals and risk notional caps!
- **Falsification Test:** Write a startup reconciliation check comparing `(REST_contract_val * WS_size * price)` against USD notional on live trades across all 18 venues; assert agreement within 1% against Binance/Bybit base-unit trade sizes.

### A-008: AWS `ap-northeast-1` Has Zero Geo-Blocks for Authenticated Execution on All Target Venues
- **Status:** `ASSUMPTION` (Priority: **High**)
- **Claim:** Public WS works from Australia, and both public WS and authenticated order placement will work from an AWS Tokyo (`ap-northeast-1`) IP for Binance, Bybit, OKX, Gate.io, Bitget, MEXC, KuCoin, HTX, Hyperliquid, Lighter, Backpack, Paradex, and dYdX.
- **Basis:** Japan is generally non-restricted for international API/DEX access, though Japan FSA rules restrict *retail Japanese residents* on certain CEXs (Binance Global / Bybit / OKX sometimes apply IP-level restrictions to `ap-northeast-1` for specific endpoints or KYC countries).
- **Risk If Wrong:** Spinning up in `ap-northeast-1` only to get HTTP 451 / 403 geo-blocked on authenticated order placement for a key execution venue (e.g., Bybit or OKX or Binance Futures) would force a region pivot to `ap-southeast-1` or `eu-west-1` or a split relay.
- **Falsification Test:** Immediately upon launching the Tokyo EC2 instance (before buying a 1-yr Savings Plan!), run read-only authenticated API calls + public WS probes for all 18 venues from the Tokyo IP and record pass/fail in `measured.md`.
