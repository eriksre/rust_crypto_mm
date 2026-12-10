# Unverified Assumptions (`ASSUMPTION`)

> Every assumption below currently underpins our infrastructure, venue selection, or strategy modeling. **Priority High** items MUST be tested as soon as a host or account can measure them and promoted to [`measured.md`](measured.md) or moved to [`refuted.md`](refuted.md).
>
> **Resolved entries stay here as pointers.** `mm kb validate` requires every entry in this file to carry the `ASSUMPTION` status token, so an assumption that has been measured keeps its ID and token, is marked `Resolved → MEASURED` in its Status line, and gets a `Resolution` field naming the `M-XXX` entries that settled it. Do not build on the original claim of a resolved entry; read the resolution.

---

### A-001: Origin AWS Regions & Real Tokyo-to-Exchange RTTs for CDN-Fronted Venues
- **Status:** `ASSUMPTION` (**Resolved → MEASURED:** `M-010`, `M-011`, `M-016`, `M-021`)
- **Resolution:** Measured from Tokyo `apne1-az4`, and partly wrong. Binance is same-AZ (0.20–0.36 ms TCP); Bybit market data (5.9 ms), Paradex (3.6 ms warm, Tokyo origin) and Hyperliquid (`api-ui` WS ping 2.55 ms p50) are Tokyo, not the 40–240 ms the claim expected. Deribit and Kraken Futures are London (~227–233 ms). Bybit's **authenticated** order path is Singapore (76.6–87.1 ms, `R-018`), so the region that answers unauthenticated requests is not always the one that executes.
- **Claim:** From `ap-northeast-1` (Tokyo), WS wire-to-exchange latency (and order-entry RTT) is `<15 ms` for Hyperliquid, Bitget, and KuCoin; `40–75 ms` for Bybit, OKX, HTX, MEXC, and BingX; and `180–240 ms` for Coinbase, Kraken Futures, Deribit, Paradex, and dYdX v4.
- **Basis:** Public vendor architecture notes + CDN POP observations from Sydney (`docs/aws_linux_topology.md`).
- **Risk If Wrong:** If a target execution venue (e.g., Lighter, Paradex, or Hyperliquid) actually has much lower RTT from `eu-west-1` or `ap-southeast-1`, or if a "leader" feed arrives *after* our execution venue due to CDN detour, lead-lag signals will be inverted or stale.
- **Falsification Test:** Run a 5-minute `chrony`-synced (`<50 µs` offset) probe from Tokyo EC2 measuring `(local_recv_utc_ns - exchange_ts_ns)` p50/p95/p99 across all 18 venues + authenticated ping/order-cancel RTT on target execution venues (`N >= 1,000` frames per venue).

### A-002: Lighter Standard vs Premium Account Tiers: Fees, Cancel Delay & Quota
- **Status:** `ASSUMPTION` (Priority: **High**)
- **Claim:** Lighter's own account-type and volume-quota docs hold on a live account:
  - **Standard (default):** `0 / 0 bps`, `0 ms` maker but **`300 ms` cancel/modify and `300 ms` taker**, 60 REST requests/min.
  - **Premium (opt-in via `POST /api/v1/changeAccountTier`, no deposit, volume or LIT minimum; 24 h downgrade cooldown):** `0.40 bps` maker / `2.80 bps` taker, `0 ms` maker **and** cancel/modify, `140 ms` taker, 4,000 `sendTx`/min.
  - A slower transaction ahead on the **same API key** delays the next cancel, so takers need their own key.
  - Single-order cancels (`L2CancelOrder`) consume no volume quota; creates/modifies/cancel-all cost 1 each; switching to Premium grants 1,000 non-expiring quota, fills earn +1 per `$1` (`$2` on majors), and `buyVolumeQuota` sells more at `0.0005 USDC` each.
- **Basis:** Verbatim `docs.lighter.xyz/developers/reference/account-types.md` and `volume-quota.md` fetched in Wave 2A (`research/cex/wave2_adversarial_verify.md` §3A, raw `research/cex/raw/wave2/primary_tos_and_fees_exact.json`, `git 86eb1e9`); repo history (`dabeda5`, `R-004`). Documented, not yet observed on our own fills.
- **Risk If Wrong:** A longer or asymmetric Premium cancel delay leaves passive quotes picked off on every fast move; a fee surprise above `0.4 bps` maker erases the thin-tail edge (`H-014`); a shared key silently re-introduces the `140 ms` queue in front of cancels.
- **Falsification Test:** On a Premium sub-account (after Eriks's sign-off, `$30–$40` cap), send 50 far-from-mid PostOnly place+cancel pairs on the maker key while a taker key sends IOCs; log `ack - send` and exchange-execution timestamps per key, read realized fees from the fill reports, and watch the quota counters. Record the result in `measured.md`.

### A-003: Actual Account-Level Fee Tiers (Especially MEXC API vs UI, Paradex Pro vs Retail, Backpack, Hyperliquid)
- **Status:** `ASSUMPTION` (Priority: **High**)
- **Claim:** Public fee tables in [`venues.md`](venues.md) accurately reflect our actual authenticated API trading accounts (notably: MEXC API accounts may face **6–8 bps** instead of retail 0/2 bps; Paradex API accounts may face **0.5/2.0 bps** instead of 0/0 bps retail).
- **Basis:** Web-searched 2025/2026 public fee schedules (unverified against authenticated fills).
- **Risk If Wrong:** A 2–6 bps fee surprise turns a +3 bps gross signal into a guaranteed money-loser.
- **Falsification Test:** Execute 1 minimum-notional maker fill and 1 minimum-notional taker fill on each candidate execution venue via API, read the exact `fee` and `fee_rate` fields from the private fill report, and record in `measured.md`.

### A-004: Multi-Connection WebSocket Racing Actually Shaves Tail Latency on CloudFront/Cloudflare Venues
- **Status:** `ASSUMPTION` (**Resolved → MEASURED:** `M-011`, `M-012`, `M-013`, `M-021`)
- **Resolution:** Racing pays on every venue measured from Tokyo. 2-way p95 savings run from 0.61 ms (Binance Futures) to 95–972 ms (Lighter, BingX, Hyperliquid, Gate, MEXC). Two sockets on one IP can differ 40× (Binance) to 400× (OKX) in win rate, and Gate sockets stall 2.0–3.1 s at p95, so racing also recovers dropped ticks. `RacerConfig::shard_churn` redraws the losing socket.
- **Claim:** Opening 2–3 concurrent WS connections per venue (racing into an O(1) `seq` deduplicator) reduces p95/p99 feed arrival jitter by `>10 ms` and eliminates single-connection stall/reset blind spots (especially on Gate.io, Binance, Bybit, OKX, Hyperliquid).
- **Basis:** Empirical HFT practice across ECMP load-balanced exchange gateways and CDN POPs.
- **Risk If Wrong:** Extra connections burn TLS CPU, hit per-IP WS connection limits (e.g., Paradex `x-ratelimit-limit: 20/s`), or route over the identical backend gateway with zero latency diversity.
- **Falsification Test:** On Tokyo EC2, race 3 simultaneous WS connections to each target venue for 1 hour; log `(conn_id_winner, arrival_delta_ms = second_arrival - first_arrival)` distribution (`N >= 50,000` events). Keep racing ONLY on venues where p95 `arrival_delta_ms > 2 ms` or reset-continuity protection is needed.

### A-005: Long-Tail Altcoin Perps Lag Major Leaders (Binance/Bybit/OKX) by 200 ms – 5 s During Impulses
- **Status:** `ASSUMPTION` (**Resolved → MEASURED:** `M-013`)
- **Resolution:** The first live Tokyo sweeps show cross-venue predictability at 500 ms–5 s horizons on long-tail alts with 5–15× the unconditional gross edge of majors (for example `hyperliquid ZETA-USDT` `+9.44 bps` gross at 1 s, stacked IC `+0.754`). That comes from one 15-minute capture, so whether the edge survives fees and a multi-day holdout is still open as `H-001`, not settled here.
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
- **Falsification Test:** From a Tokyo host (On-Demand only, no Savings Plan or Reserved Instance), run read-only authenticated API calls + public WS probes for every target venue from the Tokyo IP and record pass/fail in `measured.md`. Public endpoints are already reachable (`M-010`); authenticated order paths are not yet tested, and Bybit's routes to Singapore (`R-018`).

### A-009: Hyperliquid HIP-3 Growth-Mode Fees Are `0.9 bps` Taker / `0.3 bps` Maker on a Tier-0 Account
- **Status:** `ASSUMPTION` (Priority: **High**)
- **Claim:** On a HIP-3 asset with `growthMode = "enabled"` and `deployerFeeScale = "1.0"`, a Tier-0 account pays `0.90 bps` taker and `0.30 bps` maker (`1.5 / 4.5 bps` base × `2.0` HIP-3 scale × `0.1` growth mode).
- **Basis:** Hyperliquid's `feeRates()` source in its fee docs plus live `/info` `userFees` (`4.5 / 1.5 bps`) and per-asset `metaAndAssetCtxs` flags (191/223 assets in growth mode) (`M-018`, `research/cex/wave2_adversarial_verify.md` §2A). No fill has been observed at this rate.
- **Risk If Wrong:** If growth mode does not apply as documented, these assets pay the non-growth HIP-3 rate (`9.0 / 3.0 bps`, `36 bps` taker-taker round trip): active basis loses on every cycle (it is already dead at the shadow eval's `18 bps` stress rate, `M-018`) and funding-carry break-even roughly doubles. Assets without growth mode (`xyz:GOLD`, `xyz:MSTR`, `para:DRV`, …) pay that rate today.
- **Falsification Test:** With Eriks's sign-off, place one `$10` IOC and one `$10` ALO fill on a growth-mode pair (for example `xyz:NVDA`), read `fee` and the fee rate from `userFills`, and record it in `measured.md`. Refute if taker `> 1.5 bps` or maker `> 0.5 bps` (the `hip3_cross_dex` kill rule).

### A-010: Lighter `market_stats` Funding Rates Are Percent per Hour
- **Status:** `ASSUMPTION` (Priority: **Medium**)
- **Claim:** `current_funding_rate` and `funding_rate` on Lighter's `market_stats` channel are percent per hourly period (`"0.0012"` = `0.0012%` = `0.12 bps`), and the next funding time is `funding_timestamp` + 1 h. The Lighter adapter divides by 100 on this basis (`crates/ingest/src/venues/lighter.rs`).
- **Basis:** Magnitude only (`M-024`): as percent, the captured rates match Binance's default `0.01%` per 8 h; as fractions they would be about 100× it. Not confirmed against Lighter's docs, its funding-history endpoint, or a settled payment.
- **Risk If Wrong:** Lighter `MarkFunding.funding_rate_e8` is off by 100× (and the next funding time by the settlement period), so any feature built on Lighter funding (for example `funding_rate_bps` in a `mm signal-mine` model) mis-scales that venue.
- **Falsification Test:** For one hour, compare `market_stats` `funding_rate` with the rate Lighter's funding-history REST endpoint (or its UI) reports for the same market and hour. Refute if the reported rate equals the raw value read as a fraction.
