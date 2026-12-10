# Venue Intelligence: Fees, Rate Limits & Operational Quirks

> **Epistemic rule:** Live WebSocket framing, DNS/AWS region hits, and repo-observed behaviors are tagged `[MEASURED]`. Publicly documented fee tiers and rate limits are tagged `[ASSUMPTION]` until verified against an authenticated live account fill/response on that venue.
> **Fee convention:** 1 bp = `0.01%` = `0.0001`. Negative maker fee = rebate. Convert a fee page's percentage to bps explicitly before modelling: GRVT's `-0.0001%` is `-0.01 bps`, not `-1 bps` (`R-016`).
> **Coverage:** the 23 venues wired as `VenueId` adapters (`mm venues`): 20 market venues plus 3 `SIGNAL_ONLY` reference feeds (`upbit-spot`, `bithumb-spot`, `swissquote-ecn`; never in a `--venues` preset, never executed), plus Hyperliquid's HIP-3 DEXs traded through `mm defi` (`hip3_cross_dex`). Candidates not wired yet live in [`long_tail_venues.md`](long_tail_venues.md). Execution is AU-legal venues only (AGENTS.md); Korean, Japanese and US-only venues are `SIGNAL_ONLY`.

---

## 1. Fee Tiers & Rate Limits Matrix (Perpetuals Unless Noted)

| Venue | Base / Retail Maker (`bps`) | Base / Retail Taker (`bps`) | Top VIP / MM Maker (`bps`) | Top VIP / MM Taker (`bps`) | Order / API Rate Limit Notes | Fee & Limit Status |
|---|---:|---:|---:|---:|---|---|
| **Binance Futures (USD-M)** | `2.0` (USDC-M promo `0.0`) | `5.0` (USDC-M `4.0`) | `-0.5` | `1.5–1.7` | 10% BNB discount; ~300 orders/10s (account), IP weight 2400/min | `[ASSUMPTION]` (public docs) |
| **Binance Spot** | `10.0` (7.5 w/ BNB) | `10.0` (7.5 w/ BNB) | `0.0–1.1` | `2.0–2.3` | Reference price-discovery feed only at retail fees (too expensive to trade!) | `[ASSUMPTION]` (public docs) |
| **Bybit Linear** | `2.0` | `5.5` | `0.0` (Pro/MM rebates) | `1.8–2.5` | ~10–20 req/s per symbol (VIP scales up); WS trade API available | `[ASSUMPTION]` (public docs) |
| **OKX Swap** | `2.0` | `5.0` | `-0.5` (VIP 7–9) | `1.5` | ~60 orders/2s per instrument (batch up to 20); WS order entry supported | `[ASSUMPTION]` (public docs) |
| **Coinbase Adv / Exch (Spot)** | `25–50` (US/EU retail!) | `50–90` (US/EU retail!) | `0.0` (VIP 8) | `2.0` | **Signal feed ONLY** for retail (prohibitive spot fees unless high VIP) | `[ASSUMPTION]` (public docs) |
| **Gate.io USDT Futures** | `2.0` | `5.0` | `0.0` / MM rebates | `1.5–2.0` | Batch place/cancel supported (`futures.order_batch_place`); REST/WS throttles | `[ASSUMPTION]` (public docs) |
| **MEXC Futures** | `0.0` *(UI retail)* / **`6.0`? (API quirk!)** | `2.0` *(UI retail)* / **`8.0`? (API quirk!)** | Promo/MM custom | Promo/MM custom | **CRITICAL:** Verify actual API-account fee schedule before trading! MEXC historically differentiates API vs UI fee tiers | `[ASSUMPTION]` (verify on live fill!) |
| **Bitget USDT Futures** | `2.0` | `6.0` | `0.0` / MM rebate | `2.0–3.0` | 10 req/s per UID on order endpoints | `[ASSUMPTION]` (public docs) |
| **KuCoin Futures** | `2.0` | `6.0` | `-0.8` to `0.0` | `2.0–3.0` | 30 req/3s per user; dynamic WS bullet token required | `[ASSUMPTION]` (public docs) |
| **HTX Linear Swap** | `2.0` | `5.0` | `0.0` / MM rebate | `2.0–3.0` | GZIP WS; REST ~36–72 req/3s | `[ASSUMPTION]` (public docs) |
| **Kraken Futures** | `2.0` | `5.0` | `0.0` / MM rebate | `1.0–1.5` | Cost-based limiter (~500 pts/10s; cancels cheaper than places) | `[ASSUMPTION]` (public docs) |
| **BingX Perp Swap** | `2.0` | `5.0` | `0.0`–`1.0` | `2.0–3.0` | GZIP WS; REST ~5–10 req/s per endpoint | `[ASSUMPTION]` (public docs) |
| **Deribit** | `0.0–3.0` *(BTC/ETH perp)* | `5.0` | Rebates (MM) | `2.0–3.0` | Credit-based matching engine rate limit (~20–50 credits/s baseline) | `[ASSUMPTION]` (public docs) |
| **Hyperliquid (core perps)** | **`1.5`** (Tier 0; `0.0` at Tier 4+) | **`4.5`** (Tier 0; `2.4` at Tier 6) | `0.0` to `-0.3` (MM) | `2.4` (-5% to -40% w/ HYPE stake) | Address-based weight limit (~1200/min + volume-scaled order quota); cancel-only buffer when throttled; batch weight `1 + floor(N/40)` `[ASSUMPTION]` | `[MEASURED]` Tier-0 `userFees` `4.5 / 1.5` (`M-018`); tiers `[ASSUMPTION]` |
| **Hyperliquid HIP-3 (`xyz`, `io`, `para`)** | **`0.30`** (`growthMode` on) / `3.0` (off) | **`0.90`** (`growthMode` on) / `9.0` (off) | — | — | Base × `2` (`deployerFeeScale = 1.0`) × `0.1` (`growthMode`); 191/223 assets in growth mode, 32 not (`xyz:GOLD`, `xyz:MSTR`, `para:DRV`) | `[MEASURED]` formula + flags (`M-018`); growth-mode rate `[ASSUMPTION]` until a `$10` fill (`A-009`) |
| **Lighter (zkLighter)** | **`0.0`** *(Standard)* / **`0.4`** *(Premium)* | **`0.0`** *(Standard)* / **`2.8`** *(Premium)* | `0.0` (Standard) | `0.0` (Standard) | Standard: `300 ms` cancel/modify **and** taker, 60 REST/min. Premium (instant opt-in, no minimum): `0 ms` maker & cancel, `140 ms` taker, 4,000 `sendTx`/min; takers on a separate key (`A-002`) | `[ASSUMPTION]` fees & delays (verbatim docs); `[MEASURED]` quota friction in repo (`R-004`) |
| **dYdX v4** | **`1.0`** (Tier 1 <$1M) | **`5.0`** (Tier 1) | `-0.7` to `-1.1` | `2.5` | Cosmos appchain (~1s block time for short-term orders); zero gas on orderbook | `[ASSUMPTION]` (public docs) |
| **Paradex** | **`0.0`** *(Retail)* / `0.5` *(Pro)* | **`0.0`** *(Retail)* / `2.0` *(Pro API)* | `0.0` / RPI | `2.0` | REST rate limit headers observed live: `x-ratelimit-limit: 20` per `1s` window | `[ASSUMPTION]` fees; `[MEASURED]` WS RL header |
| **Backpack** | `2.0` | `5.0` | `0.0` / rebates | `1.8` | Direct Tokyo EC2 WS; BP staking / VIP tiers lower fees | `[ASSUMPTION]` (public docs) |
| **Aevo** | `3.5` | `6.5` | staking / cashback | staking / cashback | REST `api.aevo.xyz` spikes `35–523 ms` and `429`s; WS `ws.aevo.xyz` pings `3.7–3.8 ms` from Tokyo | `[ASSUMPTION]` (official perps fee page) |
| **Extended (ex-x10)** | **`0.0`** (every market, every tier) | `3.5` crypto / `1.5` RWA perp / `5.5` spot | `0.0` (+ maker-share rebates) | `2.1` crypto / `0.85` RWA / `2.5` spot (30-day volume tiers) | ALB rejects WS upgrades without `User-Agent` (`M-014`); `VenueId::default_retail_fees` uses the `3.5` Tier-0 crypto taker | `[ASSUMPTION]` (official fee page, Wave 2A; re-read 2026-12-10) |

---

## 2. Critical Venue Quirks & Engineering Traps

### Binance Futures (`fstream.binance.com`)
- `[MEASURED]` Single `POST`/`PUT /fapi/v1/order` report `x-mbx-used-weight-1m: -1` (no IP weight); `batchOrders` costs `+5`, `countdownCancelAll` `+10`; WS-API `ws-fapi.binance.com` acks in `0.76 ms` vs REST `1.55 ms` (`M-021`).
- `[MEASURED]` **Split WS paths:** `@bookTicker` and `@depth*` stream on `/public/stream` (and legacy `/stream`), while `@aggTrade` and `@markPrice@1s` **MUST** use `/market/stream`. Subscribing to `@aggTrade` on `/stream` or `/public/stream` returns HTTP 101 and **silently delivers zero messages**!
- `[MEASURED]` Direct AWS `ap-northeast-1` (Tokyo) EC2 IPs (`175.41.225.136`, `52.192.151.151`).
- `[ASSUMPTION]` 24-hour forced WS disconnect; must schedule graceful rolling reconnect before 23h55m.

### Lighter (`mainnet.zklighter.elliot.ai`)
- `[MEASURED]` Sequencer is AWS Tokyo: public WS ping `6.4–6.5 ms`, REST `sendTx` `~11 ms`; `mm.lighter.xyz` is a Tokyo ALB (`0.37 ms` TCP) that answers `403` (allowlisted market makers only) (`M-021`).
- `[MEASURED]` 21 live perps have `market_id > 255` (`NET 14793`, `SOXS 14073`), so ids are `u16` (`M-023`). Active tails (`NET`, `SOXS`) trade; others (`AZTEC`) can sit for 15 min without a print.
- `[MEASURED]` **Strict `sendtx` order-spam quota:** Repo git commit `dabeda5` and `config/lighter_mvp.yaml` (`suppress_lighter_sendtx_quota_logs`) document that Lighter rejects high-frequency quote spamming; strategies must throttle re-quotes (200 ms – multi-second cadence) or use directional / fade triggers rather than 10ms cancel/replace loops.
- `[MEASURED]` Native Go FFI signer shared libraries (`libs/lighter/signer-amd64.so`, `libs/lighter/signer-arm64.so`, `libs/lighter/signer-arm64.dylib`) are already in-repo, enabling Graviton3 (`c7g`) deployment.
- `[MEASURED]` `market_stats` (`--funding`) rates are small decimals (`"0.0012"`); the adapter reads them as percent per hour, an inference from magnitude (`A-010`). `open_interest` is exactly half of `open_interest_usd`, unit unknown, so OI is not emitted (`M-024`).
- `[MEASURED]` Numeric `market_id` required (`ETH=0, BTC=1, SOL=2` via `GET /api/v1/orderBooks`); subscribe uses slash (`order_book/1`), server frames use colon (`order_book:1`); initial snapshots are ~105–148 KB; `last_updated_at` is in **microseconds**.
- `[ASSUMPTION]` Standard adds `300 ms` to cancels and takers; Premium cancels in `0 ms` unless a slower transaction is ahead on the same API key — measure on a live sub-account (`A-002`).

### Gate.io USDT Futures (`fx-ws.gateio.ws`, REST `fx-api.gateio.ws`)
- `[MEASURED]` Direct AWS `ap-northeast-1` (Tokyo) EC2 IPs (`35.79.217.211`, `35.72.82.104`) and REST ELB (`dualstack.balancer-gateio-ws-66098844.ap-northeast-1.elb.amazonaws.com`).
- `[MEASURED]` Futures REST: use `fx-api.gateio.ws`, pinned to same-AZ `52.69.217.12` (`0.224 ms` TCP, `0.671 ms` single / `0.675 ms` batch POST), not `api.gateio.ws` (`3.9–14.3 ms`) (`M-011`, `M-021`). `ws.gateio.ws` is legacy spot RPC with no futures (`M-015`).
- `[MEASURED]` Known abrupt WS disconnects (`WebSocket protocol error: Connection reset without closing handshake`, logged in `docs/next_prompt.md`). Must run dual racing WS connections with fast reconnect (<250 ms initial backoff, NOT 30s sleep!).
- `[MEASURED]` Sizes on `futures.book_ticker`, `futures.trades`, and `futures.order_book_update` are integer **contracts**, and `futures.trades` uses signed `size` (`>0` buy, `<0` sell). Must multiply by `quanto_multiplier` from `/api/v4/futures/usdt/contracts/{contract}`.
- `[MEASURED]` Prior repo logs (`docs/next_prompt.md`) noted bimodal order submission delays (10 ms vs 20 ms) — likely Nagle/TCP_NODELAY or Gate gateway queuing.

### OKX Swap (`ws.okx.com`)
- `[MEASURED]` **Port 8443 is being retired** (`code: 64010`, `"WebSocket port 8443 will be retired soon. Please migrate to port 443."`). Use `wss://ws.okx.com/ws/v5/public` on port `443`.
- `[MEASURED]` `bbo-tbt`, `books5`, and `trades` share global monotonic `seqId`, making OKX ideal for dual-connection WS racing.
- `[ASSUMPTION]` Sizes are in contracts (`ctVal` multiplier per instrument, e.g. `0.01 BTC` for `BTC-USDT-SWAP`).

### Paradex (`ws.api.prod.paradex.trade/v1`)
- `[MEASURED]` **SBE Binary Encoding Mandatory:** Plain `/v1` fails with HTTP 400 `code: 40301`. Must append `?sbeSchemaId=1&sbeSchemaVersion=3`. Control/subscribe frames are JSON-RPC 2.0 text; market-data frames are raw binary SBE (`blockLength=89, templateId=3` observed on `order_book`).
- `[MEASURED]` **Tokyo origin**, fronted by AWS Global Accelerator (`3.33.130.209`, `13.248.249.50`): `0.21 ms` TCP / `3.60 ms` warm from Tokyo (`M-010`), WS ping `2.48 ms` p50 (`M-021`). The earlier `~235 ms` from Sydney was Sydney-to-Tokyo distance, not a US/EU origin.
- `[MEASURED]` Order endpoints share a `500 req/s` bucket (`x-ratelimit-limit=500`, 10× public REST); batch (`4.24 ms`) acked faster than single (`4.88 ms`) (`M-021`). Live spreads are wide (`7–24 bps` BTC) with thin prints (`M-013`).

### HTX Linear Swap (`api.hbdm.com`) & BingX Perp (`open-api-swap.bingx.com`)
- `[MEASURED]` HTX linear swaps only on `api.hbdm.com` (`api.hbdm.vn` is the same EdgeOne IP); `api-aws.huobi.pro` is spot-only and `404`s every linear-swap path (`R-019`). Batch order rejects in `9.34 ms` vs single `21.70 ms` p50 (different gateway validation paths, `M-021`).
- `[MEASURED]` **ALL server frames are binary GZIP (`0x1f 0x8b`)** — including subscribe acks AND server pings!
- `[MEASURED]` Server-initiated app pings must be replied to immediately (HTX: `{"ping":<ts>}` -> `{"pong":<ts>}`; BingX: `"Ping"` -> `"Pong"`).
- `[MEASURED]` BingX `depth5@100ms` has no sequence field (only `ts` ms), whereas `bookTicker` (`u`) and `trade` (`t`) have monotonic IDs.

### KuCoin Futures (`api-futures.kucoin.com` -> `ws-api-futures.kucoin.com`)
- `[MEASURED]` Requires `POST https://api-futures.kucoin.com/api/v1/bullet-public` before every WS connect to obtain a fresh `token` and `pingInterval` (`18000 ms`, `pingTimeout: 10000 ms`).
- `[MEASURED]` BTC perpetual symbol is **`XBTUSDTM`** (not `BTCUSDTM`).
- `[MEASURED]` `data.ts` is **nanoseconds** (19 digits), while `level2Depth5` `timestamp` is **milliseconds** (13 digits).

### Backpack (`ws.backpack.exchange`)
- `[MEASURED]` Direct AWS `ap-northeast-1` (Tokyo) EC2 IPs (`16.76.72.49`, `18.182.132.130`) — lowest-latency Tokyo DEX/hybrid peer alongside Binance and Gate.io!
- `[MEASURED]` No subscribe-ack frame emitted; timestamps `E` and `T` are **microseconds** (16 digits).

### Bybit Linear (`stream.bybit.com`, `stream.bytick.com`, `api.bybit.com`)
- `[MEASURED]` Market data is Tokyo: `stream.bytick.com` mirrors `stream.bybit.com` byte-for-byte via another CDN (`M-015`) and won `91.5%` of Tokyo WS races; `/v5/trade` WS pings `2.80 ms` vs `5.36 ms` (`M-021`).
- `[MEASURED]` **Authenticated order entry is Singapore:** with an API-key header, create/cancel/amend/DCP take `76.6–85.7 ms` from Tokyo, and `fix.bybit.com` resolves to `ap-southeast-1` (`R-018`). Plan Bybit execution from a Singapore node or a verified fast trade WS.
- `[MEASURED]` `orderbook.1` (linear) is snapshot-only: `0` deltas in 105,511 frames (`M-015`).

### Hyperliquid (`api-ui.hyperliquid.xyz/ws`, raced with `api.hyperliquid.xyz`)
- `[MEASURED]` **Use `api-ui` as the primary host:** it won `70.1%` of contested WS keys against `api` and holds WS ping `2.55 ms` p50 / `7.32 ms` max from Tokyo; `api2` spikes to `143–209 ms` and is not used (`M-016`, `R-020`). `LiveHyperliquidConfig` defaults to `https://api-ui.hyperliquid.xyz/{exchange,info}`.
- `[MEASURED]` AU access: `/info`, `app.hyperliquid.xyz` and `trade.xyz` return `HTTP 200` from an AU IP; no KYC, no on-chain allowlist on core or the `xyz`/`io`/`para` HIP-3 DEXs. Australia is not on either restricted list; HIP-3 equity perps carry an ASIC licensing caveat (`M-018`, `docs/defi_runbook.md` §5.1).
- `[MEASURED]` `bbo` and `l2Book` frames carry **no sequence number** (only `time` ms) — do NOT drop frames across racing connections purely on `time <= last_time` because two distinct book updates can share a millisecond; compare `(time, levels_hash)`. `trades` has global `tid`.
- `[MEASURED]` `trades` uses `side: "A"` (Ask/Sell) and `"B"` (Bid/Buy).

### Hyperliquid HIP-3 DEXs (`xyz` Trade.xyz, `io` EntropyIO, `para` Paragon; via `mm defi`)
- `[MEASURED]` Each DEX is its own USDC clearinghouse: no cross-margin between `xyz` and `io`, and many assets are `noCross` (`onlyIsolated`) or `strictIsolated` (`para:ANTH`). A gap on one isolated leg can liquidate it while the pair is delta-neutral (`H-011`).
- `[MEASURED]` Same tickers can differ in scale (`xyz:ANT` ≈ `$115` vs `io:ANTH` ≈ `$2,036`): gate every pair on oracle parity (`<= 15 bps`) and on per-asset `growthMode` / `deployerFeeScale` before trading (`M-018`).
- `[MEASURED]` `para` books are thin and slow (BBO changes on `22–30%` of 13 s snapshots); `xyz`/`io` liquid books change on `95–100%` (`M-018`).

### Aevo (`ws.aevo.xyz`)
- `[MEASURED]` Same AZ as our Tokyo host (`0.28 ms` TCP, `M-012`). `book-ticker` timestamps are identical across sockets (hash dedup is exact) and 19-digit **ns** strings; a subscribe batch with one unknown channel is rejected whole (`M-014`).
- `[MEASURED]` Quote only over WS: REST `api.aevo.xyz` spikes `35–523 ms` and returns `429` (`M-021`).
- `[MEASURED]` Clean from Sydney on 2026-12-10: `0` parse errors in a 90 s racer run (1,582 BBO) and a 120 s raw capture (1,186 frames); an empty `book-ticker` side is a one-sided quote, not an error (`M-024`).

### Extended / x10 (`api.starknet.extended.exchange`)
- `[MEASURED]` Same-AZ Tokyo (`0.39–0.54 ms` TCP). The ALB `403`s WS upgrades without a `User-Agent`; top-level `seq` is per connection (never dedup on it); every (re)connect replays the last 50 trades (`M-014`).
- `[MEASURED]` Wave 2A hero tails (`XTENSPOT`, `XTEN`, `STRK`, `FTNT`) printed `0–1` times per 30 s; `XTEN` hedges only on Gate spot. Hold the Starknet signer until a 24 h scan shows real flow (`M-020`).

### dYdX v4 (`indexer.dydx.trade/v4/ws`) & Kraken Futures (`futures.kraken.com/ws/v1`)
- `[MEASURED]` dYdX v4 `message_id` is per-connection (starts at `0`) and `v4_orderbook` deltas have **no timestamp and no global sequence**; snapshot levels are `{price, size}` objects while deltas are `["price","size"]` arrays!
- `[MEASURED]` Kraken Futures uses **`PF_XBTUSD`** (linear multi-collateral perp), ~88 KB initial `book_snapshot`, then tiny single-level deltas with global `seq`.

### `SIGNAL_ONLY` reference feeds: Upbit, Bithumb (`upbit-spot`, `bithumb-spot`) & Swissquote (`swissquote-ecn`)
- `[MEASURED]` Upbit and Bithumb v1 stream KRW books and trades at ~40 Hz unauthenticated; Bithumb stamps `trade` in ms and `orderbook` in µs on one socket (`M-022`). Never executable: KRW rails need Korean resident accounts (AGENTS.md).
- `[MEASURED]` Swissquote's bank ECN quote feed is REST only, polled by the racer; an unknown instrument is HTTP `200` with body `[]`, never a 4xx (`M-024`). Wire details: `docs/venue_ws_specs.md` §3.6.
