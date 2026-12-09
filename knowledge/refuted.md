# Refuted Ideas & Dead Ends (`REFUTED`)

> **IMMUTABLE GRAVEYARD:** Never delete entries from this file! Preserving why an idea failed stops future agents from rediscovering the same money-losing traps. If structural market conditions genuinely change (e.g., a venue eliminates fees or changes its API), open a new `HYPOTHESIS` referencing the old `R-XXX` ID and stating what changed.

---

### R-001: Heavy Final EWMA Smoothing on Fair-Value Output (`fusion_alpha`)
- **Status:** `REFUTED`
- **Original Claim:** Applying an EWMA smoother to the fused multi-exchange fair value reduces quote thrash and improves short-horizon price prediction.
- **Date Refuted:** Prior to `2026-12-08` (recorded in [`docs/fair_value_learnings.md`](../docs/fair_value_learnings.md))
- **Evidence:** `docs/fair_value_learnings.md` (`git HEAD c86893e`): `fusion_alpha` trailed the raw `gate_bbo` baseline RMSE (`~0.00916`) by `1–4 bps`.
- **Why It Failed:** Smoothing introduces deterministic phase lag on step moves; in crypto orderbooks, lagging behind a true jump guarantees getting picked off by informed takers while offering no protection during calm regimes.
- **What Replaced It:** De-meaned per-feed offsets + bounded/deadbanded quoting (control quote thrash at the *order-action deadband* layer, NOT by lagging the fair-value estimator!).

### R-002: Pooling Raw Uncalibrated Multi-Exchange Mids / Global Bias Subtraction
- **Status:** `REFUTED`
- **Original Claim:** Directly pooling raw mid prices across Binance, Bybit, OKX, Bitget, and Gate (or applying a single static global bias offset) yields a cleaner fair value than single-venue BBO.
- **Date Refuted:** Prior to `2026-12-08` (`docs/fair_value_learnings.md`, `docs/next_prompt.md`)
- **Evidence:**
  - `docs/fair_value_learnings.md`: cross-exchange feeds had static/drifting basis offsets up to `~+20 bps` (e.g., Binance vs Gate); uncalibrated `lead_lag_edge` trailed `gate_bbo` by `~7 bps` mean RMSE; un-capped rolling demean degraded to `~0.0109` vs `0.00919`.
  - `docs/next_prompt.md`: pooling raw exchange updates caused severe between-exchange quote thrash ("Between exchange thrash seems to be way worse than single exchange thrash").
- **Why It Failed:** Perp funding differences, USDT/USDC peg differences, and localized liquidity create time-varying venue basis offsets (`5–30 bps`). Switching between venues' raw prices jumps the quote back and forth by the basis spread every tick.
- **What Replaced It:** Per-venue rolling de-meaning (`b_i(t)`) with capped/conservative weights and multi-venue consensus gating (`H-001`, `H-002`, `H-003`).

### R-003: Naive 1–50 ms Passive Market Making on Major CEXs at Retail (VIP 0) Fee Tiers
- **Status:** `REFUTED`
- **Original Claim:** Running a fast Rust passive market maker quoting tight spreads on BTC/ETH/SOL on major CEXs (Binance, Bybit, OKX, Gate) at retail VIP 0 fees (`2 bps` maker / `5 bps` taker) can generate positive net PnL.
- **Date Refuted:** Structural / Economic refutation (`2026-12-08`, validated against [`venues.md`](venues.md) fee structure & repo history)
- **Evidence:** On BTC/ETH/SOL on Binance/Bybit/OKX/Gate, typical BBO spread is `0.1–0.5 bps` (1 tick), while retail maker fee is `2.0 bps` per side (`4.0 bps` round-trip!) vs institutional MM tiers at `-0.5 to 0.0 bps` maker rebate with co-located sub-millisecond queues.
- **Why It Failed:** A retail maker starts `-4.0 to -5.0 bps` underwater per round-trip against co-located competitors paying `-1.0 bps` (a `5 bps` structural tax on a `0.2 bps` spread!). Even zero adverse selection loses money deterministically.
- **What Replaced It:** Pivot to `200 ms – 15 min` horizons on **zero/low-fee DEXs** (Lighter, Paradex, Hyperliquid, dYdX) and **wide-spread long-tail altcoin perps** where gross dislocations (`8–30 bps`) clear fee drag (`H-001` through `H-010`).

### R-004: High-Frequency Order-Spamming Passive MM on Lighter (`sendtx` Quota)
- **Status:** `REFUTED`
- **Original Claim:** Continuously cancel/replacing passive quotes on Lighter every few milliseconds to track external leader moves works on Lighter's API.
- **Date Refuted:** Prior to `2026-12-08` (git commit `dabeda5`, `config/lighter_mvp.yaml` `suppress_lighter_sendtx_quota_logs`)
- **Evidence:** Commit `dabeda5`: `"lighter still won't let us spam orders, which is what this strategy wants, but whatever, we must just cop that"`; required adding `suppress_lighter_sendtx_quota_logs: true` and slowing `quote_interval_ms: 2000`.
- **Why It Failed:** Lighter enforces strict `sendtx` quotas (especially on Standard zero-fee accounts) and higher execution RTT, rejecting rapid cancel/replace bursts and leaving stale quotes exposed once quota is exhausted.
- **What Replaced It:** Quota-aware event-driven strategies: momentum/dislocation fade (`H-002`), cross-venue impulse follow (`H-001`), and wide-deadband quoting with one-sided adverse-only cancels (`H-008`).

### R-005: Blocking `std::sync::Mutex`, `serde_json::Value`, & 30s WS Reconnect Sleeps on the Hot Path
- **Status:** `REFUTED`
- **Original Claim:** Using `std::sync::Mutex` inside Tokio tasks, parsing frames into dynamic `serde_json::Value`, omitting `TCP_NODELAY`, and sleeping up to `30 s` on WS reconnect is acceptable for multi-exchange Rust trading.
- **Date Refuted:** Prior to `2026-12-08` (`docs/next_prompt.md`)
- **Evidence:** `docs/next_prompt.md` logged `p90` internal latency hitting `1 ms` after adding MEXC, `10–20 ms` bimodal Gate order delays, and prolonged feed blindness during Gate.io `Connection reset without closing handshake` events.
- **Why It Failed:** Blocking locks stall Tokio worker threads; `Value` allocates heap maps/strings on every tick; Nagle coalesces small order frames; 30s reconnect sleeps leave strategies blind during volatility.
- **What Replaced It:** Lock-free SPSC / single-owner state loop, typed zero/minimal-alloc parsers, `TCP_NODELAY` + `TCP_QUICKACK`, and dual-connection WS racing with fast jittered reconnect (`docs/aws_linux_topology.md`).

### R-006: Subscribing to Binance USD-M Futures `aggTrade` on `/stream` or `/public/stream`
- **Status:** `REFUTED`
- **Original Claim:** All Binance USD-M Futures public streams (`bookTicker`, `depth`, `aggTrade`, `markPrice`) can be multiplexed on `wss://fstream.binance.com/stream?streams=...` (as in legacy `src/exchanges/endpoints.rs`).
- **Date Refuted:** `2026-12-08` (`M-002`, `git HEAD c86893e`)
- **Evidence:** Live probe against `fstream.binance.com`: both `/stream?streams=btcusdt@aggTrade` and `/public/stream?streams=btcusdt@aggTrade` returned `HTTP 101 Switching Protocols` and **emitted zero frames (TimeoutError)**, while `/market/stream?streams=btcusdt@aggTrade` immediately delivered live trades.
- **Why It Failed:** Binance Futures split public orderbook/BBO (`/public/stream`) from market trade/markPrice (`/market/stream`) feeds without rejecting mismatched stream names at handshake time.
- **What Replaced It:** Dedicated dual-path Binance Futures WS connectors (`/public/stream` for BBO/depth, `/market/stream` for `aggTrade`/`markPrice`), documented in [`docs/venue_ws_specs.md`](../docs/venue_ws_specs.md).

### R-007: Connecting to Paradex `/v1` WebSocket Expecting Plain JSON Market Data
- **Status:** `REFUTED`
- **Original Claim:** `wss://ws.api.prod.paradex.trade/v1` streams JSON-RPC market data frames like Deribit.
- **Date Refuted:** `2026-12-08` (`M-004`, `git HEAD c86893e`)
- **Evidence:** Live probe returned `HTTP 400 Bad Request`: `{"code":40301,"error":"this endpoint requires SBE binary encoding; append ?sbeSchemaId=1&sbeSchemaVersion=3 to the connection URL..."}`.
- **Why It Failed:** Paradex retired plain JSON market data on `/v1` in favor of hybrid JSON-RPC control frames + Simple Binary Encoding (SBE) market-data frames.
- **What Replaced It:** `?sbeSchemaId=1&sbeSchemaVersion=3` URL + binary SBE decoder (`docs/venue_ws_specs.md`).

### R-008: Ethereal Public WebSocket at `ws.ethereal.trade`
- **Status:** `REFUTED`
- **Original Claim:** Ethereal streams public market data on `wss://ws.ethereal.trade/v1/stream` (Socket.IO), a same-AZ
  Tokyo feed worth an adapter (`M-012`, `config/long_tail_candidates.yaml`).
- **Date Refuted:** `2026-12-09` (`M-014`, `git HEAD 45f8430`)
- **Evidence:** `ws.ethereal.trade`, `ws2.ethereal.trade` and `api.ethereal.trade` answer `HTTP 503 Service Temporarily
  Unavailable` (`awselb/2.0`) on `/`, `/v1/stream`, `/v1/product`, `/v1/time` and `/socket.io/?EIO=4` (WS upgrade and
  polling). `docs.ethereal.trade` fails TLS. M-012 recorded no HTTP status for Ethereal (its artifact is not in the repo), so its
  `1.38 ms warm TTFB` may also have been this 503 from the ALB rather than a live service.
  `ethereal.trade`'s web bundle links only to Meridian's X/Discord; a community client describes Meridian as
  "formerly Ethereal".
- **Why It Failed:** Ethereal rebranded to Meridian and moved to new hosts; the old ALB still resolves but has no
  healthy targets.
- **What Replaced It:** Meridian (`wss://ws.meridian.xyz/v1/stream`, `https://api.meridian.xyz/v1`), schema verified live
  in `docs/venue_ws_specs.md` §3.4; no adapter yet.
