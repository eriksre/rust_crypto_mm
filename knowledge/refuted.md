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

### R-009: Permissionless deBridge DLN EVM Intent Filling (`dln_evm_filler`)
- **Status:** `REFUTED`
- **Original Claim:** `DlnDestination.fulfillOrder` is permissionless, so a small filler can take cross-asset DLN orders for `20–40 bps` net and earn `$1.5k–$8k/mo` (Wave 2, `research/defi/wave2_skeptic_and_selection.md` §2.4).
- **Date Refuted:** `2026-12-09` (`M-019`, `git 53c94fb`)
- **Evidence:** 106/107 EVM→EVM orders over 12.81 h carried a non-empty top-level `allowedTakerDst` (99.07%); a Base `CreatedOrder` log and deBridge's own `create-tx` API both bind `0x555ce236…`. Wave 2 read `orderStruct.allowedTakerDst`, which is always `None`. One permissionless order (`$312`, `+$2.16`) in 12.81 h.
- **Why It Failed:** The contract checks the order's exclusive taker; deBridge's order-creation API assigns one by default, so open flow is ~1.9 orders/day across 6 chains (`$0–$15/mo`).
- **What Replaced It:** Nothing live. `mm defi run --strategy dln_evm_filler` is refused at startup; revisit only through deBridge solver onboarding (exclusive RFQ, `[ASSUMPTION]`).

### R-010: `apyUSD` / `apxUSD` Cooldown Spread as Structural Yield
- **Status:** `REFUTED`
- **Original Claim:** The `+164 bps` `apyUSD`/`apxUSD` discount is a harvestable ERC-4626 cooldown spread like `strUSD` (Squad 3).
- **Date Refuted:** `2026-12-09` (`research/defi/wave2_skeptic_and_selection.md` §2.3, `git a87e91b`)
- **Evidence:** Live `eth_call`: `apxUSD` at `$0.8903` (-11.0%), `unlockingDelay = 20.0 d` (admin-pausable), `UnlockToken.totalSupply` 188 `apxUSD`, Morpho market at 89.9%–90.0% utilization; backing is off-chain preferred equity of Digital Asset Treasuries (`STRC`).
- **Why It Failed:** The spread prices real credit and pause risk, not a mechanical cooldown; a 20-day admin-pausable lock at a utilization kink is a steamroller.
- **What Replaced It:** `strUSD` cooldown rotation capped at `$20k` with stress halts, plus 1× Pendle PT carry (`H-013`).

### R-011: Across MegaETH → Base Relaying at `200 bps`
- **Status:** `REFUTED`
- **Original Claim:** Across's MegaETH route pays `~200 bps` to any relayer (Squad 5).
- **Date Refuted:** `2026-12-09` (`research/defi/wave2_skeptic_and_selection.md` §2.5, `git a87e91b`)
- **Evidence:** Live re-check: `MegaETH → Base` deposits set `exclusiveRelayer = 0xFD03AbCA…` (Across's largest relayer); average ticket `$286`; LP fee evaluated on the repayment path (`research/defi/raw/wave2/verify_05_b20_kuru_flare_cow.json`).
- **Why It Failed:** The headline spread goes to an exclusive relayer, and the open remainder is small tickets.
- **What Replaced It:** Nothing; intent filling is parked with `R-009`.

### R-012: Bulk (`bulk.trade`) as an AU Execution Venue
- **Status:** `REFUTED`
- **Original Claim:** Bulk's `0 bps` maker and ~25 ms taker speed bump on 44 markets (equities, `HYPE`) make it a long-tail maker venue.
- **Date Refuted:** `2026-12-09` (`research/cex/wave2_adversarial_verify.md` §5A, `git 86eb1e9`)
- **Evidence:** `bulk.trade/terms` lists Australia as a "Prohibited Jurisdiction". Of `$5.09M` 24h volume, 99.2% is `SOL`/`BTC`/`ETH`; all 41 other markets showed `$0` volume and `$0` open interest (`research/cex/raw/wave2/probe_2026_clobs*.json`).
- **Why It Failed:** Illegal for the operator under the venue's own terms, and the tails are empty.
- **What Replaced It:** Nothing; not even `SIGNAL_ONLY` (no real flow to read).

### R-013: EVEDEX Order Books as Real Liquidity
- **Status:** `REFUTED`
- **Original Claim:** EVEDEX's tight books on majors, equities and `OPENAI` (`0.16–0.84 bps`, `$270M/day` claimed on `ETHUSD`) are a tradable long-tail venue.
- **Date Refuted:** `2026-12-09` (`research/cex/wave2_adversarial_verify.md` §5B, `git 86eb1e9`)
- **Evidence:** 36 trades per market: `ETHUSD` prints every 0.40–1.80 s in `Uniform($1,954, $5,068)` clips; `NVDAUSD`, `AAPLUSD` and `OPENAIUSD` share the same inter-trade median (6.12–6.34 s) and spread of intervals in `$1–$78` clips, `TSLAUSD` exactly 2× that rate and majors 6× (`research/cex/raw/wave2/evedex_metronome_audit.json`).
- **Why It Failed:** Identical timing across unrelated assets and uniform clip sizes are a wash bot, not counterparties.
- **What Replaced It:** Nothing. Check print timing and size distributions before trusting a new venue's volume.

### R-014: Ondo Perps (`ondoperps.xyz`) as a Data or Execution Venue
- **Status:** `REFUTED`
- **Original Claim:** Ondo Perps' 89 perps are a candidate RWA long-tail venue.
- **Date Refuted:** `2026-12-09` (`research/cex/wave2_adversarial_verify.md` §5C, `git 86eb1e9`)
- **Evidence:** 14/14 unauthenticated orderbook, trade and ticker routes returned `404`; `wss://api.ondoperps.xyz/v1/ws` `404`; `ws.ondoperps.xyz` `NXDOMAIN`; `ondoperps.xyz/terms` `404`. Only `/v1/markets` answers (spot fees `2.0 / 6.0 bps`).
- **Why It Failed:** No public market data to verify liquidity and no verifiable terms for an AU resident.
- **What Replaced It:** Nothing; reopen only with public L2/trade feeds and AU-verified terms.

### R-015: AU Domestic `XRP-AUD` Cross-Exchange Arbitrage (BTC Markets / Independent Reserve vs CoinJar)
- **Status:** `REFUTED`
- **Original Claim:** A persistent `+15` to `+28 bps` `XRP-AUD` cross between BTC Markets/Independent Reserve and CoinJar is a legal AUD arbitrage.
- **Date Refuted:** `2026-12-09` (`M-020`, `research/cex/wave2_adversarial_verify.md` §4B, `git 86eb1e9`)
- **Evidence:** The cross held on 10/10 snapshots over 90 s precisely because Tier-0 fees are `60 bps` (IR 50 + CoinJar 10) or `95 bps` (BTC Markets 85 + CoinJar 10) round trip; CoinJar `XRPAUD` sat at a frozen 114.6 bps spread with 0.17 prints/min.
- **Why It Failed:** The gap is the fee wall, not mispricing: every round trip loses `37–72 bps`.
- **What Replaced It:** CoinJar `0 bps` stablecoin/AUD maker side-pocket (`H-015`).

### R-016: GRVT as a `-1 bps` Maker-Rebate Venue (and Singapore-Hosted)
- **Status:** `REFUTED`
- **Original Claim:** GRVT pays a `-1.0 bps` Tier-1 maker rebate (`-3.0 bps` at the top tier) and runs in Singapore, 23 ms from Tokyo (Squad 1).
- **Date Refuted:** `2026-12-09` (`M-020`, `research/cex/wave2_adversarial_verify.md` §1, `git 86eb1e9`)
- **Evidence:** GRVT's fee page lists Level 1 maker `-0.0001%` = `-0.01 bps` (Level 9 at `$1B` volume: `-0.30 bps`); Squad 1 misread it by 100×. From Tokyo, warm WS ping p50 is 5.20 ms behind Cloudflare `NRT`; the 23 ms was the cold upgrade handshake.
- **Why It Failed:** A percent read as basis points (a 100× decimal error) and a handshake read as distance.
- **What Replaced It:** GRVT stays `CONDITIONAL` (effectively `0 bps` maker, Tokyo-hosted, thin prints). Convert every fee percentage to bps explicitly before modelling.

### R-017: Unauthenticated Pyth Hermes as a Free TradFi Reference Feed
- **Status:** `REFUTED`
- **Original Claim:** `hermes.pyth.network` serves free unauthenticated price updates for equities, metals and FX to anchor HIP-3/Lighter RWA perps.
- **Date Refuted:** `2026-12-09` (`M-022`, `research/cex/squad4_external_feeds_signal_stacking.md` §2, `git 53ce853`)
- **Evidence:** `/v2/price_feeds` returns `200`, but `latest` and SSE `stream` returned `HTTP 401 unauthorized` for all 6 feeds tested (`BTC/USD`, `XAU/USD`, `XAG/USD`, `EUR/USD`, `NVDA/USD`, `WTI1M/USD`) (`research/cex/raw/squad4/track4_listings_and_tradfi.json`, `track4b_followups.json`).
- **Why It Failed:** Hermes price data is now auth-gated.
- **What Replaced It:** Binance TradFi perps (`XAUUSDT`, `NVDAUSDT`, `CLUSDT`) plus Swissquote ECN BBO; Pyth only through an authenticated key or on-chain reads.

### R-018: Bybit REST Order Entry from Tokyo at ~6 ms
- **Status:** `REFUTED`
- **Original Claim:** Bybit's API origin is in Tokyo (`M-010`: `api.bybit.com` 5.9 ms warm), so a Tokyo host places and cancels Bybit orders in ~6 ms.
- **Date Refuted:** `2026-12-09` (`M-021`, `research/cex/squad2_endpoints_exec_asymmetries.md` §2, `git 53ce853`)
- **Evidence:** Without an API key, `POST /v5/order/create` answers in 5.6–7.9 ms; with a dummy `X-BAPI-API-KEY`, create/cancel/amend/DCP take 76.6–85.7 ms on both `api.bybit.com` and `api.bytick.com` (`create-batch` `404`s at 87.1 ms); `fix.bybit.com` resolves to AWS `ap-southeast-1`.
- **Why It Failed:** The Tokyo edge answers unauthenticated requests; authenticated ones travel to Singapore.
- **What Replaced It:** Measure Bybit execution from a temporary Singapore test box (torn down right after), then run live from a Singapore host only with Eriks's sign-off, or verify a fast authenticated trade WS from Tokyo. Tokyo keeps Bybit market data (`stream.bytick.com`).

### R-019: HTX `api-aws.huobi.pro` for Linear Swaps
- **Status:** `REFUTED`
- **Original Claim:** `api-aws.huobi.pro` (2.7× faster than `api.hbdm.com`, `M-011`) serves HTX linear-swap market data and orders.
- **Date Refuted:** `2026-12-09` (`M-021`, `git 53ce853`)
- **Evidence:** `POST /linear-swap-api/v1/swap_cross_order`, `swap_cross_batchorder` and `GET /linear-swap-ex/market/bbo` on `api-aws.huobi.pro` all returned `HTTP 404` (4.5–6.4 ms).
- **Why It Failed:** `api-aws.huobi.pro` serves spot only.
- **What Replaced It:** Linear swaps stay on `api.hbdm.com` (`api.hbdm.vn` resolves to the same EdgeOne IP, so it adds no route diversity).

### R-020: Hyperliquid `api2` as the Spike-Free Primary Host
- **Status:** `REFUTED`
- **Original Claim:** `api2.hyperliquid.xyz` has no `/exchange` latency spikes and should be the primary host (Squad 2).
- **Date Refuted:** `2026-12-09` (`M-016`, `git 86eb1e9`)
- **Evidence:** 30 s concurrent stability run from Tokyo: `api2` WS ping p95 143.38 ms, max 209.22 ms, vs `api-ui` 5.90 / 7.32 ms; `api-ui` also won 70.1% of contested WS keys against `api`.
- **Why It Failed:** Squad 2's pick rested on a handful of `/exchange` timings.
- **What Replaced It:** `api-ui` primary, raced with `api`; `api2` is not used.
