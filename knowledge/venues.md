# Venue Intelligence: Fees, Rate Limits & Operational Quirks

> **Epistemic rule:** Live WebSocket framing, DNS/AWS region hits, and repo-observed behaviors are tagged `[MEASURED]`. Publicly documented fee tiers and rate limits are tagged `[ASSUMPTION]` until verified against an authenticated live account fill/response on that venue.
> **Fee convention:** 1 bp = `0.01%` = `0.0001`. Negative maker fee = rebate.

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
| **Hyperliquid** | **`1.5`** (Tier 0; `0.0` at Tier 4+) | **`4.5`** (Tier 0; `2.4` at Tier 6) | `0.0` to `-0.3` (MM) | `2.4` (-5% to -40% w/ HYPE stake) | Address-based weight limit (~1200/min + volume-scaled order quota); cancel-only buffer when throttled | `[ASSUMPTION]` (public docs) |
| **Lighter (zkLighter)** | **`0.0`** *(Standard)* / `0.4` *(Premium)* | **`0.0`** *(Standard)* / `2.8` *(Premium)* | `0.0` (Standard) | `0.0` (Standard) | **Standard 0-fee tier has execution delay & strict `sendtx` quota**; Premium opts into lower latency for fees | `[ASSUMPTION]` fees; `[MEASURED]` quota friction in repo |
| **dYdX v4** | **`1.0`** (Tier 1 <$1M) | **`5.0`** (Tier 1) | `-0.7` to `-1.1` | `2.5` | Cosmos appchain (~1s block time for short-term orders); zero gas on orderbook | `[ASSUMPTION]` (public docs) |
| **Paradex** | **`0.0`** *(Retail)* / `0.5` *(Pro)* | **`0.0`** *(Retail)* / `2.0` *(Pro API)* | `0.0` / RPI | `2.0` | REST rate limit headers observed live: `x-ratelimit-limit: 20` per `1s` window | `[ASSUMPTION]` fees; `[MEASURED]` WS RL header |
| **Backpack** | `2.0` | `5.0` | `0.0` / rebates | `1.8` | Direct Tokyo EC2 WS; BP staking / VIP tiers lower fees | `[ASSUMPTION]` (public docs) |

---

## 2. Critical Venue Quirks & Engineering Traps

### Binance Futures (`fstream.binance.com`)
- `[MEASURED]` **Split WS paths:** `@bookTicker` and `@depth*` stream on `/public/stream` (and legacy `/stream`), while `@aggTrade` and `@markPrice@1s` **MUST** use `/market/stream`. Subscribing to `@aggTrade` on `/stream` or `/public/stream` returns HTTP 101 and **silently delivers zero messages**!
- `[MEASURED]` Direct AWS `ap-northeast-1` (Tokyo) EC2 IPs (`175.41.225.136`, `52.192.151.151`).
- `[ASSUMPTION]` 24-hour forced WS disconnect; must schedule graceful rolling reconnect before 23h55m.

### Lighter (`mainnet.zklighter.elliot.ai`)
- `[MEASURED]` **Strict `sendtx` order-spam quota:** Repo git commit `dabeda5` and `config/lighter_mvp.yaml` (`suppress_lighter_sendtx_quota_logs`) document that Lighter rejects high-frequency quote spamming; strategies must throttle re-quotes (200 ms – multi-second cadence) or use directional / fade triggers rather than 10ms cancel/replace loops.
- `[MEASURED]` Native Go FFI signer shared libraries (`libs/lighter/signer-amd64.so`, `libs/lighter/signer-arm64.so`, `libs/lighter/signer-arm64.dylib`) are already in-repo, enabling Graviton3 (`c7g`) deployment.
- `[MEASURED]` Numeric `market_id` required (`ETH=0, BTC=1, SOL=2` via `GET /api/v1/orderBooks`); subscribe uses slash (`order_book/1`), server frames use colon (`order_book:1`); initial snapshots are ~105–148 KB; `last_updated_at` is in **microseconds**.
- `[ASSUMPTION]` ~120 ms execution RTT & Standard-tier intentional latency bump (~200–300 ms maker/taker delay vs Premium tier) — must measure directly from Tokyo EC2 (`A-002`).

### Gate.io USDT Futures (`fx-ws.gateio.ws`)
- `[MEASURED]` Direct AWS `ap-northeast-1` (Tokyo) EC2 IPs (`35.79.217.211`, `35.72.82.104`) and REST ELB (`dualstack.balancer-gateio-ws-66098844.ap-northeast-1.elb.amazonaws.com`).
- `[MEASURED]` Known abrupt WS disconnects (`WebSocket protocol error: Connection reset without closing handshake`, logged in `docs/next_prompt.md`). Must run dual racing WS connections with fast reconnect (<250 ms initial backoff, NOT 30s sleep!).
- `[MEASURED]` Sizes on `futures.book_ticker`, `futures.trades`, and `futures.order_book_update` are integer **contracts**, and `futures.trades` uses signed `size` (`>0` buy, `<0` sell). Must multiply by `quanto_multiplier` from `/api/v4/futures/usdt/contracts/{contract}`.
- `[MEASURED]` Prior repo logs (`docs/next_prompt.md`) noted bimodal order submission delays (10 ms vs 20 ms) — likely Nagle/TCP_NODELAY or Gate gateway queuing.

### OKX Swap (`ws.okx.com`)
- `[MEASURED]` **Port 8443 is being retired** (`code: 64010`, `"WebSocket port 8443 will be retired soon. Please migrate to port 443."`). Use `wss://ws.okx.com/ws/v5/public` on port `443`.
- `[MEASURED]` `bbo-tbt`, `books5`, and `trades` share global monotonic `seqId`, making OKX ideal for dual-connection WS racing.
- `[ASSUMPTION]` Sizes are in contracts (`ctVal` multiplier per instrument, e.g. `0.01 BTC` for `BTC-USDT-SWAP`).

### Paradex (`ws.api.prod.paradex.trade/v1`)
- `[MEASURED]` **SBE Binary Encoding Mandatory:** Plain `/v1` fails with HTTP 400 `code: 40301`. Must append `?sbeSchemaId=1&sbeSchemaVersion=3`. Control/subscribe frames are JSON-RPC 2.0 text; market-data frames are raw binary SBE (`blockLength=89, templateId=3` observed on `order_book`).
- `[MEASURED]` Fronted by AWS Global Accelerator (`3.33.130.209`, `13.248.249.50`) with ~235 ms TLS delta from Sydney -> likely `eu-west-1` or `us-east-1` origin.

### HTX Linear Swap (`api.hbdm.com`) & BingX Perp (`open-api-swap.bingx.com`)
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

### Hyperliquid (`api.hyperliquid.xyz/ws`)
- `[MEASURED]` `bbo` and `l2Book` frames carry **no sequence number** (only `time` ms) — do NOT drop frames across racing connections purely on `time <= last_time` because two distinct book updates can share a millisecond; compare `(time, levels_hash)`. `trades` has global `tid`.
- `[MEASURED]` `trades` uses `side: "A"` (Ask/Sell) and `"B"` (Bid/Buy).

### dYdX v4 (`indexer.dydx.trade/v4/ws`) & Kraken Futures (`futures.kraken.com/ws/v1`)
- `[MEASURED]` dYdX v4 `message_id` is per-connection (starts at `0`) and `v4_orderbook` deltas have **no timestamp and no global sequence**; snapshot levels are `{price, size}` objects while deltas are `["price","size"]` arrays!
- `[MEASURED]` Kraken Futures uses **`PF_XBTUSD`** (linear multi-collateral perp), ~88 KB initial `book_snapshot`, then tiny single-level deltas with global `seq`.
