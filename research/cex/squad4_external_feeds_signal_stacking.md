# Squad 4: Free Direct-From-Source External Feeds & Weak-Signal Stacking Architecture

> **Epistemic standard (per [`COMMON_CONTEXT.md`](COMMON_CONTEXT.md) & [`AGENTS.md`](../../AGENTS.md)):**
> - **`[MEASURED]`** = Directly observed in live read-only public WebSocket/REST captures run in this session (`2026-12-09T14:27Z–14:31Z`, Git SHA `6ab045c`, Sydney AU vantage) or extracted directly from fresh Tokyo `apne1-az4` probe artifacts (`experiments/probes/tokyo-long-tail-50.json`, `experiments/probes/20261209T115148Z-markets.json`, `knowledge/measured.md` `M-009`–`M-012`). All raw JSON captures are saved under `research/cex/raw/squad4/` (`<250 KB` each).
> - **`[ASSUMPTION]`** = Exchange fee schedules, rate-limit thresholds not echoed in headers, side-polarity semantics not yet cross-checked against simultaneous price moves, and out-of-sample PnL/Sharpe lift targets prior to Wave 2 forward-clock validation.
> - **`[REFUTED]`** = Auth-gated, broken, delayed-aggregator, or silently-dropping feeds disproven by live capture.
> - **Strictly read-only:** Zero orders, zero private API keys, zero EC2/SSM mutations, zero edits outside `research/cex/scripts/squad4/`, `research/cex/raw/squad4/`, and this report.

---

## Executive Verdict

1. **Free direct-from-source orthogonal feeds ARE live and rich — but 4 popular "free" shortcuts failed live verification `[MEASURED]`:**
   - **Korean KRW direct spot WS (`SIGNAL_ONLY`) is a high-velocity altcoin lead mine:** Upbit (`306` KRW markets; **`258` = `84.3%` overlap** with our AU-tradable perps) and Bithumb v1 (`488` KRW markets; **`380` = `77.9%` overlap**) both streamed live at **`~40 Hz`** unauthenticated. Today's Upbit top-12 volume included hyper-volatile mid-caps trading on 6–9 AU-tradable perp venues (`ZETA` `$51.3M` `-23.8%`, `TRUST` `$41.6M` `+12.5%`, `FF` `$36.1M`, `IOTX` `$27.6M` `-48.6%` printing **`47` trades/12s = 3× KRW-BTC**!). Bonus: Upbit `/v1/market/all?isDetails=true` exposes `market_event.warning`/`caution` flags (`29` active today).
   - **Native Liquidation + OI + Mark/Index/Funding WS feeds are free and fast across 6 venues — with critical wire traps caught live:**
     - **Binance Futures** `!forceOrder@arr` (`3` live liqs/20s) and `markPrice@1s` / `!markPrice@arr@1s` (`747` symbols) work **ONLY on `/market/stream`** (`M-002`); `/stream` and `/public/stream` both return `HTTP 101` and silently deliver **`0` frames**. Furthermore, Binance intentionally throttles `!forceOrder@arr` by **`1,009 ms`** (`E - o.T`), whereas **OKX `liquidation-orders` (`SWAP`)** (`2` live liqs/20s, `75 ms` Sydney lag) and **Lighter `trade/{id}` (`liquidation_trades`)** are unthrottled real-time (Lighter even exposes liquidated account pre-trade size, entry quote, and allocated margin!).
     - **Bybit** killed legacy `liquidation.*` (`error:handler not found`); `allLiquidation.<SYM>` works (500 ms batched, `4` live liqs/20s at `71.0 ms` lag) **only if every symbol in the batch is valid** (one bad symbol like `PEPEUSDT` instead of `1000PEPEUSDT` rejects the entire subscribe frame!), while `tickers.<SYM>` pushes real-time OI + funding + mark/index at **`~10 Hz`**.
     - **Gate.io** `futures.public_liquidates` on `wss://fx-ws.gateio.ws/v4/ws/usdt` accepted unauthenticated (`status: "success"`); **Hyperliquid `activeAssetCtx`** streams OI, funding, premium, `oraclePx`, and `impactPxs` at exact **`1.0 Hz`** for **both HyperCore and HIP-3 (`xyz:NVDA`)**; **Lighter `market_stats/{id}`** streams at **`1.0 Hz`** including `funding_clamp_small/big`.
   - **Deribit Options IV / 25d-Skew / DVOL / Perp-Quarterly Basis (`H-009`) is 100% free on our EXISTING `DeribitAdapter` socket:** `deribit_volatility_index.{btc,eth}_usd` (`1.0 Hz`, `185 B/s`), `markprice.options.btc_usd` (all `1,076` BTC options every `1.0 s`, `24.1 KB/s`), and targeted `ticker.<opt>.100ms` (`ATM`, `25dC`, `25dP`, quarterly future -> `~7.6 KB/s` total) all work unauthenticated. Today's live curve shows severe stressed-regime backwardation (`0.73d` BTC ATM IV `94.93%` vs `DVOL 75.10%`) and heavy downside put skew (`RR25 = -9.58` vol pts on BTC, `-8.58` on ETH).
   - **Direct Day-0 Listing & Parameter-Change Feeds work unauthenticated across 8 venues:** OKX offers a live WS push (`instruments` channel), while Binance (`exchangeInfo`, `fundingInfo` with `842` overrides, `CMS catalogId=48`), Bybit (`instruments-info` + `announcements/index`), OKX (`support/announcements`), Gate (`fx-api` `contracts` — caught `STRN_USDT` **15 minutes after launch**!), Bitget (`annoucements`), Upbit, Lighter, and Paradex all serve clean JSON.
   - **TradFi Reference Feeds — Major Pivot Caught Live:** **Pyth Hermes (`hermes.pyth.network`) now returns `HTTP 401 unauthorized` on ALL price update endpoints** (all 6 asset classes tested), Cboe delayed JSON returns `HTTP 403`, and Yahoo Finance WS lags **`1.1–2.3 s` p50 (`9.5 s` p95)** with 1-second timestamp quantization. Conversely, **two superior free direct sources passed live verification:**
     1. **Binance Futures native TradFi perps** (`0.29 ms` TCP from Tokyo `apne1-az4`, zero new adapter!): `XAUUSDT` (`$2.19B/24h`, `0.026 bps`), `NVDAUSDT` (`$1.65B/24h`, `0.766 bps`), `XAGUSDT` (`$765M/24h`, `2.18 bps`), `CLUSDT` WTI oil (`$255M/24h`, `1.21 bps`), `GOOGLUSDT`, `TSLAUSDT`, `METAUSDT`, `AAPLUSDT`, `AMZNUSDT`.
     2. **Swissquote Bank Direct ECN BBO (`forex-data-feed.swissquote.com`)**: unauthenticated live Swiss bank quotes (`XAU/USD` `1.33 bps`, `EUR/USD` `0.184 bps`, `USD/JPY` `0.062 bps`, `5/5` distinct mids in 6s, `230 ms` Sydney wall-minus-ts = `<10 ms` origin freshness).
2. **Weak-Signal Stacking Spec (`crates/pricing/src/signal_miner.rs` Audit -> 52-Feature Low-DOF Architecture):**
   - `signal_miner.rs` already has strong causal discipline (13 base + 4 per-leader features, OOO clamping, strict embargo, train-only z-scoring, zero-intercept Newey-West edge), **but lacks 6 critical pieces**: (i) `MarkFunding` / liquidation / OI / options / KRW / TradFi feature channels (`MarketEvent::MarkFunding` is explicitly a no-op today!), (ii) purged multi-fold walk-forward CV, (iii) ledger-denominator Deflated Sharpe Ratio (DSR) reading `experiments/ledger.jsonl` + post-commit holdout locks, (iv) collinearity-capped family-block marginal-lift pruning, (v) 3-regime hierarchical ridge gating (`Calm` / `Trending` / `Toxic-Shield`), and (vi) a deterministic `<210 ns` (`<1 µs`) `SignalModelArtifact` runnable identically across `replay`, `shadow`, and `live`.

---

## 1. Method & Provenance `[MEASURED]`

All live probes ran read-only on **`2026-12-09T14:27Z–14:31Z`** (Git SHA `6ab045c`, local macOS **Sydney AU** vantage, pure Python 3.15 stdlib async RFC-6455 WebSocket + HTTP client with `TCP_NODELAY=1` and explicit 10s timeouts). Tokyo `ap-northeast-1a` (`apne1-az4`) TCP/WS/TTFB latencies were cross-referenced directly from existing Tokyo captures (`experiments/probes/tokyo-long-tail-50.json`, `experiments/probes/20261209T115148Z-markets.json`, and `knowledge/measured.md` `M-010`–`M-012`).

| Track | Scope & Endpoints Probed | UTC Window | Sample Size `N` | Explicit Failures / Rate Limits Caught | Raw Artifact (`<250 KB`) |
|---|---|---|---|---|---|
| **Track 1: KRW & JPY Direct Spot WS** | Upbit (`api.upbit.com` REST + `wss://api.upbit.com/websocket/v1`), Bithumb (`pubwss.bithumb.com/pub/ws` legacy + `ws-api.bithumb.com/websocket/v1` + REST), bitFlyer (`ws.lightstream.bitflyer.com/json-rpc`), bitbank (`stream.bitbank.cc/socket.io/?EIO=4`) + 16-venue perp overlap | `14:27:05Z–14:27:24Z` | 4 REST catalogs + **1,325 live WS frames** across 5 sockets (`10–12s` each) | All 5 Sydney sockets `HTTP 101`; prior Tokyo `tokyo-long-tail-50.json` hit Upbit WS `429` on burst connects; Bithumb v1 mixes ms (`trade`) and µs (`orderbook`) timestamps | [`track1_krw_jpy.json`](raw/squad4/track1_krw_jpy.json) (`46.5 KB`) |
| **Track 2 & 2B: Native Liq, OI, Mark/Funding** | Binance Futures (`/stream`, `/public/stream`, `/market/stream` + 4 REST), Bybit Linear (`allLiquidation`, `liquidation`, `tickers` + 2 REST), OKX Swap (`liquidation-orders`, `open-interest`, `funding-rate`, `mark-price`, `index-tickers` + 3 REST), Gate (`fx-ws` `tickers` + `public_liquidates` + 2 REST), Hyperliquid (`activeAssetCtx` incl. `xyz:NVDA` + `predictedFundings`), Lighter (`market_stats/{0,1,all}`, `trade/{0,1}` + REST) | `14:28:09Z–14:31:04Z` | 13 REST calls (`100%` HTTP 200) + **1,195 live WS frames** across 9 socket runs (`15–20s` each) | Binance `/stream` & `/public/stream` -> **`0` frames** (silent drop); Bybit legacy `liquidation.BTCUSDT` -> `handler not found`; Bybit invalid `PEPEUSDT` rejected whole 20-sym subscribe batch | [`track2_liq_oi_funding.json`](raw/squad4/track2_liq_oi_funding.json) (`246.2 KB`), [`track2b_binance_market_stream.json`](raw/squad4/track2b_binance_market_stream.json) (`7.2 KB`) |
| **Track 3: Deribit Options IV / Skew / Basis** | Deribit REST `get_book_summary_by_currency` (BTC `1,076` opts / `12` futs; ETH `754` opts / `12` futs), `get_instruments`, `ticker` (exact Greeks) + WS (`deribit_volatility_index`, `markprice.options.btc_usd`, `ticker.*.100ms`) | `14:28:14Z–14:28:35Z` | 14 REST calls + **226 live WS frames** across 9 public channels (`15s`) | `0` failures; live unit trap caught (`markprice.options` decimal IV `0.7867` vs `ticker` pct `75.21`) | [`track3_deribit_options.json`](raw/squad4/track3_deribit_options.json) (`27.7 KB`) |
| **Track 4 & 4B: Direct Listings & TradFi Feeds** | Listings: Binance (`exchangeInfo`, `fundingInfo`, `CMS catalogId=48`), Bybit (`instruments-info`, `announcements/index`), OKX (`instruments`, `support/announcements`, `instruments` WS), Gate (`fx-api/contracts`), Bitget (`annoucements`), Paradex (`/v1/markets`), Lighter (`orderBookDetails`). TradFi: Pyth Hermes (6 feeds), Swissquote ECN (`XAU/XAG/EUR/JPY`, 5 polls ea), Binance TradFi perps (10 syms), Yahoo v8 REST + protobuf WS, Cboe, Frankfurter, Alpaca, Finnhub | `14:28:26Z–14:31:04Z` | 35+ REST calls + **156 decoded Yahoo protobuf frames** + OKX WS | **Pyth Hermes `HTTP 401 unauthorized`** on ALL 6 price feeds; **Cboe `HTTP 403`**; **Alpaca/Finnhub `HTTP 401`**; **Yahoo `GC=F` 603s delayed** & WS `1.1–2.3s` lagged; **Binance `SPXUSDT` = SPX6900 meme coin** | [`track4_listings_and_tradfi.json`](raw/squad4/track4_listings_and_tradfi.json) (`33.0 KB`), [`track4b_followups.json`](raw/squad4/track4b_followups.json) (`9.4 KB`) |

---

## 2. Shark Tanks, Delayed Aggregators & Wire Traps Ruled Out (`REFUTED` / Guardrails)

Every trap below was caught **live** on `2026-12-09T14:27Z–14:31Z` `[MEASURED]`:

| Feed / Trap | Status | `[MEASURED]` Live Evidence | Engineering / Research Rule |
|---|---|---|---|
| **Pyth Hermes Public Price API (`hermes.pyth.network/v2/updates/price/{latest,stream}`)** | `REFUTED` (Auth-Gated) | Metadata `/v2/price_feeds` returned `HTTP 200`, **but ALL 6 asset classes (`BTC/USD`, `XAU/USD`, `XAG/USD`, `EUR/USD`, `NVDA/USD`, `WTI1M/USD`) returned `HTTP 401 unauthorized`** on both REST `latest` and SSE `stream`. | Do NOT build an unauthenticated Hermes client. If Pyth data is ever needed, either read via authenticated free-tier key / on-chain Solana/EVM RPC or use Binance TradFi perps + Swissquote ECN directly. |
| **Binance Futures `/stream` & `/public/stream` for Liquidations / MarkPrice** | `REFUTED` (Silent Drop Trap) | Connected `HTTP 101` on `wss://fstream.binance.com/stream?streams=!forceOrder@arr/btcusdt@markPrice@1s` and `/public/stream?...` -> **`0` frames over 20s / 5s**, while identical query on **`/market/stream`** delivered **`83` frames** (`3` `forceOrder`, `20` `btcusdt@markPrice@1s`, `40` `!markPrice@arr@1s`). | Enforce `M-002` in adapters: route `bookTicker`/`depth` to `/public/stream` and `aggTrade`/`markPrice`/`forceOrder` strictly to `/market/stream`. |
| **Binance `!forceOrder@arr` Real-Time Illusion** | **Latency Guardrail** | Live `forceOrder` frames showed `E - o.T = 1,009 ms, 1,008 ms, 1,006 ms` (`N=3`), even though `wall - E = 60.5 ms` p50. | Binance intentionally rate-limits public liquidation pushes to ~1s snapshots per symbol. Never rely on `!forceOrder@arr` for `<500 ms` lead-lag; combine with unthrottled **OKX `liquidation-orders`**, **Lighter `liquidation_trades`**, and inferred 5σ trade bursts. |
| **Bybit Legacy `liquidation.<SYM>` & Batch-Reject Quirk** | `REFUTED` / Wire Trap | `liquidation.BTCUSDT` returned `success: false, ret_msg: "error:handler not found"`. On `allLiquidation`, including **one** invalid symbol (`PEPEUSDT`, where Bybit lists `1000PEPEUSDT`) rejected the **entire 20-symbol subscribe batch** (`0` frames). Valid batch immediately yielded `4` live liqs in 20s (`71.0 ms` lag, **500 ms coalesced batches**). | Use `allLiquidation.<SYM>` validated against `/v5/market/instruments-info`, chunk subscriptions safely, and **verify `S` ("Buy"/"Sell") polarity against concurrent mid-price move before production** (`[ASSUMPTION]` — never guess order-side vs position-side). |
| **Yahoo Finance REST & `wss://streamer.finance.yahoo.com/`** | **Delayed Aggregator Trap** | REST `GC=F` (Gold) was **`602.9 s` (10 min) stale**, `NVDA` stale outside RTH. Live protobuf WS during US market open (`14:30 UTC`) pushed `NVDA`/`TSLA`/`SPY`/`EURUSD=X`/`JPY=X` at `2–3 Hz` **but with `1,123–2,331 ms` p50 lag (`9,268–9,557 ms` p95 on US equities!)** due to 1s integer timestamp quantization (`time_ms % 1000 == 0`), and `0` frames for CME futures (`GC=F`/`SI=F`/`CL=F`). | **Never use Yahoo WS for `<5 s` lead-lag.** Restrict strictly to slow (`>15 s`) RTH reference checks on HIP-3/Lighter US equities that Binance Futures does not list (e.g., `SPY`, `QQQ`, `RBLX`, `SMCI`, `NET`, `IONQ`). |
| **Cboe Delayed JSON, Frankfurter ECB FX, Alpaca/Finnhub Unauth** | `REFUTED` | `cdn.cboe.com/.../NVDA.json` -> `HTTP 403`; `api.frankfurter.dev` -> daily ECB fix (`date: 2026-12-08`, `>24h` stale); `data.alpaca.markets` & `finnhub.io` -> `HTTP 401` unauth (free Alpaca IEX covers only ~2–3% US equity volume `[ASSUMPTION]`). | Skip Cboe/Frankfurter entirely. Only register free Alpaca/Finnhub keys if Wave 2 proves non-Binance US equity HIP-3 perps need dedicated RTH tape beyond Binance + Swissquote + Hyperliquid `oraclePx`. |
| **Binance Futures `SPXUSDT` Ticker Collision** | **CRITICAL GUARDRAIL** | `fapi/v1/ticker/bookTicker?symbol=SPXUSDT` returned **`$0.2579`** (`$2.28M` vol) — that is the **SPX6900 meme coin**, NOT the S&P 500 index (`xyz:SP500`)! | Never map TradFi symbols by ticker string alone; assert price-magnitude sanity (`|log(p_ref / p_target)| < 0.05`) on startup and every catalog sync. |
| **Bithumb v1 Mixed Timestamp Units & Upbit WS Burst `429`** | **CRITICAL WIRE TRAPS** | On the **same** `wss://ws-api.bithumb.com/websocket/v1` connection, `trade` sends **13-digit ms** (`1796826425363`) while `orderbook` sends **16-digit µs** (`1796826431730158`)! Meanwhile Upbit WS returned `HTTP 429` in `tokyo-long-tail-50.json` on rapid reconnects (`limit-by-ip: Yes`, `Remaining-Req: min=600; sec=9`). | Normalize Bithumb timestamps by digit-magnitude check (`> 1e14 => µs -> *1_000 ns`, else `ms -> *1_000_000 ns`). Enforce `<= 1` Upbit WS connect/sec with jittered backoff and single multiplexed socket per region. |
| **Deribit IV Units, Lighter `all` Bandwidth & Paradex `13.8 MB` Catalog** | **Scale / Unit Guardrails** | Deribit `markprice.options.btc_usd` emits decimal IV (`0.7867`) while `ticker.*.100ms` emits percentage IV (`75.21`). Lighter `market_stats/all` consumes **`109.8 KB/s`** (`235` markets/s). Paradex `/v1/markets` is **`13.76 MB`** (`9,066` options + `74` perps). | Convert Deribit `markprice.options` `iv * 100.0`; subscribe only to targeted `market_stats/{id}` on hot path; poll Paradex `/v1/markets` with `gzip` every `5 min` (never `10s`). |

---

## 3. Top Findings: Verified Free Direct-From-Source External Feeds

### 3.1 Master Feed Comparison Matrix (`[MEASURED]` Live `2026-12-09`)

| # | Feed & Exact Endpoint | AU Class | Origin / Best Colo (`<= $300/mo` no lock-in) | Tokyo `apne1-az4` RTT | Sydney Lag p50 | Live Rate & Bandwidth | Auth / Rate Limit | Primary Alpha / Feature Role |
|---|---|---|---|---:|---:|---|---|---|
| **1** | **Upbit KRW Spot WS** `wss://api.upbit.com/websocket/v1` + REST `/v1/market/all?isDetails=true` | `SIGNAL_ONLY` | Seoul (`ap-northeast-2` `<5 ms`) or Tokyo relay | `1.24 ms` TCP / `44–48 ms` warm (CloudFront `NRT57`) | `129.0 ms` (`N=479`) | **`39.9 Hz`** (`22.9 KB/s`, binary JSON, 10 syms) | None; IP-limited (`min=600; sec=9` REST, strict WS conn limit) | **KRW altcoin lead-flow, kimchi-basis delta, caution/warning flags (`258/306` perp overlap!)** |
| **2** | **Bithumb KRW Spot v1 WS** `wss://ws-api.bithumb.com/websocket/v1` (prefer over legacy `pubwss`) | `SIGNAL_ONLY` | Seoul (`ap-northeast-2` `<5 ms`) or Tokyo relay | `1.55 ms` TCP / `55.8 ms` WS | `~130–170 ms` (after µs fix) | **`40.4 Hz`** (`50.8 KB/s`, binary JSON, 10 syms) | None; token bucket (`burst=10, replenish=10/s`) | **Broader KRW long-tail (`488` KRW pairs, `380` = `77.9%` perp overlap)** |
| **3** | **Binance Futures `/market/stream`** `wss://fstream.binance.com/market/stream?streams=!forceOrder@arr/...` + `fapi/v1/premiumIndex`, `fundingInfo`, `openInterest` | `TRADABLE_AU_KYC` (verify derivs) / `SIGNAL_ONLY` | **Tokyo `ap-northeast-1a`** (`0.29 ms` same-AZ!) | **`0.29 ms` TCP / `1.7 ms` 1-way** (`M-010/012`) | `60.5 ms` (`forceOrder` `E`), `122.8 ms` (`markPrice`) | `1.0 Hz` mark/funding (`747` syms in `!markPrice@arr@1s`), `1s`-throttled liqs | None; REST weight `2400/min` | **Global funding/mark-index, TradFi perp leaders (`XAU`/`NVDA`/`XAG`/`CL`), liq burst confirmation** |
| **4** | **Bybit Linear WS** `wss://stream.bybit.com/v5/public/linear` (`allLiquidation.<S>`, `tickers.<S>`) | `TRADABLE_AU_KYC` (check derivs) / `SIGNAL_ONLY` | **Tokyo** (`0.20 ms` TCP, `5.9 ms` origin `M-010`) | **`0.20 ms` TCP / `5.5 ms` 1-way** | **`70.9 ms`** (`tickers`), **`71.0 ms`** (`allLiq`) | **`~10 Hz`/sym** `tickers` (real-time OI+funding!), 500ms-batched `allLiquidation` | None; valid-sym batches only | **Fastest real-time CEX OI delta + mark/index + liquidation flow** |
| **5** | **OKX Swap WS** `wss://ws.okx.com:443/ws/v5/public` (`liquidation-orders`, `open-interest`, `mark-price`, `funding-rate`, `instruments`) | `TRADABLE_AU_KYC` (spot; check derivs) / `SIGNAL_ONLY` | Tokyo / HK (`1.44 ms` TCP, `6.1 ms` 1-way `M-012`) | `1.44 ms` TCP / `6.1 ms` 1-way | **`78.6 ms`** (`mark`), **`79.2 ms`** (`OI`) | `5.0 Hz` mark, `6.4 Hz` index, `0.33 Hz` OI, **unthrottled `SWAP` liqs** + push `instruments` | None; port `443` (`M-003`) | **Unthrottled cross-market liquidations, real-time WS listing/param pushes, funding caps** |
| **6** | **Gate.io Futures WS/REST** `wss://fx-ws.gateio.ws/v4/ws/usdt` (`futures.tickers`, `futures.public_liquidates`) + `fx-api.gateio.ws` | `TRADABLE_AU_KYC` (verify AU derivs) | **Tokyo** (`fx-api` `0.35 ms` TCP / `0.65 ms` TTFB `M-011`) | **`0.36 ms` TCP** (`M-011`) | **`60.5 ms`** (`tickers`) | `0.8 Hz`/sym `tickers`, live `public_liquidates` WS + `liq_orders` REST | None; REST `200 req/win` (`x-gate-ratelimit-*`) | **Broadest CEX long-tail (`1,045` contracts, Day-0 listings) + fast Tokyo `fx-api`** |
| **7** | **Hyperliquid WS** `wss://api.hyperliquid.xyz/ws` (`activeAssetCtx`) + REST `predictedFundings` | `TRADABLE_AU_PERMISSIONLESS` | **Tokyo** (`1.37 ms` TCP / `5.29 ms` WS `M-011`) | `1.37 ms` TCP / `5.29 ms` WS | `1009.6 ms` exact `1.0 Hz` cadence | **`1.0 Hz`/coin** (both HyperCore AND HIP-3 `xyz:NVDA`!) | None | **Real-time OI, hourly funding, `oraclePx`, `impactPxs` for HyperCore & HIP-3** |
| **8** | **Lighter WS** `wss://mainnet.zklighter.elliot.ai/stream` (`market_stats/{id}`, `trade/{id}`) | `TRADABLE_AU_PERMISSIONLESS` | **Tokyo/APAC** (`1.88 ms` TCP / `14.36 ms` WS `M-011`) | `1.88 ms` TCP / `14.36 ms` WS | `999.7 ms` `1.0 Hz` (`market_stats`), `204 ms` ia (`trade`) | `1.0 Hz` stats (`funding_clamp_small/big`, OI); **`liquidation_trades`** with pre-liq margin! | None (REST CloudFront WAF blocks some AWS IPs -> use WS!) | **Richest liquidation metadata in crypto (`H-004`), 0-fee execution + OI/funding clamps** |
| **9** | **Deribit Public WS/REST** `wss://www.deribit.com/ws/api/v2` (`deribit_volatility_index`, `ticker.*.100ms`, `markprice.options.btc_usd`) | `SIGNAL_ONLY` (verify AU derivs) | London LD4 (`227 ms` from Tokyo — totally fine for `1s–15m` regime!) | `1.39 ms` CF edge / `227 ms` origin (`M-010`) | `216–284 ms` (DVOL), `245 ms` (perp) | **`1.0 Hz`** DVOL (`185 B/s`) & full options surface (`24.1 KB/s`); `~3 Hz` perp/options `ticker.100ms` | None (`.raw` needs auth; `.100ms` & DVOL are public) | **`H-009` Regime Shield: live DVOL, IV term slope, 25d put/call skew, perp-quarterly basis** |
| **10** | **Swissquote Direct Bank ECN** `https://forex-data-feed.swissquote.com/public-quotes/bboquotes/instrument/{B}/{Q}` | `SIGNAL_ONLY` | Zurich / London (poll `1–2 Hz` from Zurich/EU or Tokyo) | `~230 ms` est. from Tokyo (`[ASSUMPTION]`) | **`229.5 ms`** (`XAU`), **`245.6 ms`** (`USD/JPY`) | `5/5` distinct mids in 6s; `XAU` `1.33 bps`, `EUR/USD` `0.184 bps`, `USD/JPY` `0.062 bps` | None; keep polite `<= 1–2 Hz`/pair | **Direct institutional FX & spot Gold/Silver ECN BBO for HIP-3/Lighter metals & FX** |
| **11** | **bitFlyer & bitbank JPY Spot WS** `ws.lightstream.bitflyer.com` & `stream.bitbank.cc` | `SIGNAL_ONLY` | **Tokyo** (`6.0–11.6 ms` WS from `apne1-az4`!) | **`6.0–7.5 ms`** (bitFlyer), **`8.5–11.6 ms`** (bitbank) | `92.9 ms` (bitbank) | `9.8 Hz` bitFlyer (`9` mkts), `5.1 Hz` bitbank (`47` JPY mkts) | None | **Low-priority Tokyo-local JPY BTC/XRP spot flow (secondary after KRW)** |

### 3.2 Deep Dive on High-Edge Feed Discoveries

#### A. Korean KRW Altcoin Velocity & Overlap (`SIGNAL_ONLY`)
- **Measured Overlap (`2026-12-09T14:27Z`):** Out of `306` Upbit KRW spot pairs, **`258` (`84.3%`)** trade as perpetuals on our AU-tradable venues; out of `488` Bithumb KRW pairs, **`380` (`77.9%`)** overlap.
- **Why Wintermute/HRT don't kill every KRW-driven altcoin move on thin venues:** Korean KRW fiat rails are strictly restricted to Korean resident real-name bank accounts (zero foreign/AU execution access), so cross-exchange arbitrageurs cannot directly arb KRW spot against offshore USDT perps without trapped KRW capital. Instead, waves of Korean retail mania on Upbit/Bithumb push KRW-spot volume to 3–10× global majors on specific mid-caps, leaking sentiment and directional flow into offshore perps (`Hyperliquid`, `Lighter`, `Gate`, `Bybit`, `Binance`) over `500 ms – 60 s`.
- **Live Velocity Snapshot (`N=12s` capture on Upbit `wss://api.upbit.com/websocket/v1`):**
  - Top non-major KRW pairs today: **`ZETA`** (`$51.3M/24h`, `-23.75%`, on 8 perp venues incl. Hyperliquid), **`TRUST`** (`$41.6M`, `+12.53%`, 7 perps), **`FF`** (`$36.1M`, `+3.51%`, 7 perps incl. **Lighter**), **`IOTX`** (`$27.6M`, `-48.63%`, 6 perps — **`47` live trades in 12s vs `16` on `KRW-BTC`!**), **`KAT`** (`$24.3M`, `+12.29%`), **`STABLE`** (`$23.4M`, 9 perps incl. **Hyperliquid + Lighter**), **`NMR`** (`$20.3M`, 8 perps incl. **Lighter**).
- **Wire Schema Highlights:** Upbit binary frames carry `trade_timestamp` (exact match ms), `timestamp` (publish ms), `ask_bid` (`ASK`/`BID`), `sequential_id` (monotonic dedup key!), plus `best_ask_price`/`best_bid_price` right inside trade frames, and `orderbook` supports `<CODE>.5` to cap depth at 5 levels! Using `"format": "SIMPLE"` cuts JSON bandwidth ~45% (`[ASSUMPTION]` per Upbit docs; `"DEFAULT"` used in probe for readability).
- **Colocation / Hosting Note:** From Tokyo `ap-northeast-1a`, Upbit/Bithumb sit `44–56 ms` RTT away in Seoul (CloudFront/Akamai -> Seoul). If Wave 2 shows `<200 ms` alpha decay on KRW impulses, a cheap `$20–$40/mo` On-Demand Seoul node (`ap-northeast-2` AWS or Vultr Seoul, zero lock-in) can ingest Upbit + Bithumb at `<5 ms` and relay compact UDP/QUIC signals over Tokyo-Seoul submarine fiber (`~33 ms` RTT / `~17 ms` one-way); for `1 s – 60 s` horizons, ingesting directly from our Tokyo box adds only `~22 ms` one-way and costs `$0` extra!

#### B. Deribit Options Surface (`H-009` Regime Shield — Zero Extra Sockets)
- **Measured Live Regime (`2026-12-09T14:28Z`):**
  - `BTC`: `0.73d` ATM IV = **`94.93%`**, `1.73d` = **`89.22%`**, `2.73d` = **`84.16%`**, `3.73d` = **`75.21%`** vs 30d `DVOL` = **`75.10%`** (`term_slope = -19.83` vol pts steep backwardation!). Exact Greeks on `BTC-13DEC26`: `+0.274` call IV `73.11%` vs `-0.246` put IV `82.69%` -> **`RR25 = -9.58` vol pts** (heavy crash-put demand), `BF25 = +2.69` vol pts; dated futures in backwardation (`BTC-11DEC26` `-2.26%` ann. basis).
  - `ETH`: `0.73d` ATM IV = **`91.90%`**, `3.73d` = **`74.50%`** vs `DVOL 76.12%`, **`RR25 = -8.58` vol pts**, `ETH-11DEC26` `-9.98%` ann. basis.
- **Adapter Integration Path (Wave 2):** `crates/ingest/src/venues/deribit.rs` already maintains `wss://www.deribit.com/ws/api/v2` with heartbeat handling (`public/set_heartbeat` / `public/test`). Extending `subscribe_messages` by **6 lightweight channels** (`deribit_volatility_index.btc_usd`, `deribit_volatility_index.eth_usd`, `ticker.BTC-PERPETUAL.100ms`, nearest quarterly future, and dynamically rolled front `ATM / 25dC / 25dP` tickers refreshed once/day via `get_book_summary_by_currency`) adds only **`~7.6 KB/s`** and feeds exact real-time IV level, IV velocity, 25d skew, and futures basis directly into `H-009`!

#### C. Direct Day-0 Listing, Delisting & Parameter-Change Feeds
Every single major exchange exposed clean, unauthenticated direct feeds (`[MEASURED]`):
- **Real-time WS Push (fastest):** `wss://ws.okx.com:443/ws/v5/public` channel `instruments` (`instType: SWAP` / `SPOT`) — pushes immediate frame on new listing, delisting, tick-size, or leverage-tier change.
- **Machine-Readable Catalog Diff Pollers (`15–60s` interval, gzipped):**
  - **Binance Futures:** `/fapi/v1/exchangeInfo` (`965` syms, `onboardDate`, `deliveryDate`, `status`) + `/fapi/v1/fundingInfo` (**`842` funding-interval & cap overrides** with `updateTime` — directly detects `8h -> 4h -> 1h` funding-interval compressions that trigger funding squeezes!) + `bapi/composite/v1/public/cms/article/list/query?type=1&catalogId=48` (`HTTP 200`, returned today's `2026-12-09` bStocks listing articles!).
  - **Bybit:** `/v5/market/instruments-info?category=linear&limit=1000` (`956` syms, `launchTime`, `fundingInterval`, `upperFundingRate`, `maxLeverage`) + `/v5/announcements/index?locale=en-US&type=new_crypto` (`HTTP 200`, caught today's `STRNUSDT` Innovation Zone listing!).
  - **OKX:** `/api/v5/public/instruments?instType=SWAP` (`560` syms, `listTime`, `lever`, `tickSz`) + `/api/v5/support/announcements?annType=announcements-new-listings` (`HTTP 200`, caught `STRN/USDT`!).
  - **Gate.io (`fx-api.gateio.ws`):** `/api/v4/futures/usdt/contracts` (`1,045` contracts, `launch_time`, `funding_interval`, `in_delisting`, `leverage_max` — **caught `STRN_USDT` live 15 minutes after launch!**).
  - **Upbit:** `/v1/market/all?isDetails=true` — detects brand-new KRW listings (historically massive 10–50% offshore perp repricing events `[ASSUMPTION]`) AND live `market_event.warning` / `caution` flags (`29` flagged coins today).
  - **DEX Catalogs:** Hyperliquid `POST /info` (`allPerpMetas` / `perpDexs` for `growthMode`, `marginMode`, `maxLeverage`), Lighter `/api/v1/orderBookDetails` (`255` markets, monotonic `market_id`), Paradex `/v1/markets` (`gzip`, 5-min cadence due to `13.76 MB` raw size).

#### D. Free Direct TradFi Reference Feeds (for HIP-3 / Lighter / Paradex Equities, Metals, Oil, FX)
1. **Primary Direct Leader (`<2 ms` Tokyo, 24/7, zero new adapter):** **Binance Futures native TradFi perps (`fapi.binance.com` / `wss://fstream.binance.com`)** `[MEASURED]`:
   - `XAUUSDT`: **`$2,191.1M/24h`**, **`0.026 bps` spread** (`$3,792.03`)
   - `NVDAUSDT`: **`$1,650.4M/24h`**, **`0.766 bps` spread** (`$130.53`)
   - `XAGUSDT`: **`$764.9M/24h`**, **`2.176 bps` spread** (`$45.96`)
   - `CLUSDT` (WTI Oil): **`$254.5M/24h`**, **`1.214 bps` spread** (`$82.40`)
   - `GOOGLUSDT` (`$149.7M`, `0.35 bps`), `TSLAUSDT` (`$131.5M`, `0.28 bps`), `METAUSDT` (`$68.0M`, `1.52 bps`), `AAPLUSDT` (`$64.6M`, `0.28 bps`), `AMZNUSDT` (`$24.3M`, `0.38 bps`).
   - Also pairs directly with Hyperliquid `xyz:<TICKER>` `activeAssetCtx` (`oraclePx` @ `1.0 Hz`) for HIP-3 `io`/`para` making (Squad 4 DeFi Pocket 1!).
2. **Primary Direct Bank Spot Metals & FX ECN (free, unauth):** **Swissquote `forex-data-feed.swissquote.com`** `[MEASURED]`:
   - `XAU/USD` `1.332 bps` (`$3,783.66` spot vs Binance `XAUUSDT` `$3,792.03` = `+22.1 bps` perp-spot basis — **live metals basis feature!**), `XAG/USD` `7.167 bps`, `EUR/USD` `0.184 bps`, `USD/JPY` `0.062 bps`, `5/5` distinct ticks in 6s, `230–245 ms` Sydney lag = `<10 ms` Zurich/London origin freshness.
3. **Secondary Slow RTH Reference Only (non-Binance US equities on HIP-3/Lighter):** Yahoo Finance protobuf WS (`1.1–2.3 s` p50 lag) strictly for `>15 s` stale-oracle / open-auction sanity checks on symbols absent from Binance (`SPY`, `QQQ`, `RBLX`, `SMCI`, `NET`, `IONQ`, `DKNG`, `RDDT`).

---

## 4. Weak-Signal Stacking & Anti-Overfitting Architecture Spec (52 Features -> `<1 µs` Rust)

### 4.1 Codebase Audit: What `crates/pricing` Already Computes vs What Is Missing

Auditing [`signal_miner.rs`](../../crates/pricing/src/signal_miner.rs), [`features.rs`](../../crates/pricing/src/features.rs), [`fair_value.rs`](../../crates/pricing/src/fair_value.rs), and [`event.rs`](../../crates/core/src/event.rs):

**What ALREADY exists and works cleanly:**
- **`signal_miner.rs` (13 base + 4 per-leader = `13 + 4L` features):**
  - Target microstructure (10): `obi_l1`, `obi_l5`, `microprice_skew_bps`, `spread_bps`, `tfi_250ms`, `tfi_2s`, `tfi_10s`, `quote_imb_1s` (Cont-Kukanov-Stoikov BBO OFI), `trade_lead_200ms`, `vol_ewma`.
  - Cross-venue aggregate (3): `leader_consensus_bps` (freshness-weighted demeaned basis), `spread_ratio_xvenue`, `leader_tfi_1s`.
  - Per-leader (`4 × L`): `basis_demeaned_<v>` (20s EWMA de-meaned per `M-007`), `ret_<v>_100ms`, `ret_<v>_500ms`, `ret_<v>_2s`.
  - Strong anti-leakage hygiene already built: causal OOO clamping (`ooo_clamped_events`), strict `embargo_ms >= max(horizons_ms)`, train-only standardization, zero-intercept directional edge (`sign(w · z) * y`), overlapping-return Newey-West t-stats, Ridge + Greedy Orthogonal selection strictly on Validation.
- **`fair_value.rs`:** Already computes `dispersion_bps` (`1.4826 * weighted MAD`), `bbo_wire_lag.excess_ns`, `trade_wire_lag.excess_ns`, `move_lag_var_bps2`, `precision_weights`, and directional trade-through overrides — **none of which are currently exposed as features inside `SignalMiner`!**
- **`event.rs`:** Already defines `MarketEvent::MarkFunding { mark_px, index_px, funding_rate_e8, next_funding_ts_ns }`, **yet both `features.rs:659` and `signal_miner.rs:1015` silently ignore `MarkFunding` (`=> (true, false)`)!**

**6 Critical Gaps to Close:**
1. **Missing orthogonal signal families:** No L2 depth slope/replenishment, no funding/mark-index/settlement-clock features, no liquidation bursts or OI deltas, no KRW/TradFi external feeds, no BTC/ETH/sector cross-asset beta residuals, and no Deribit IV/skew regime features.
2. **Single-split validation:** One chronological `50/25/25` split over a short recording cannot separate a real signal from a single-regime artifact; needs **purged, embargoed rolling/anchored walk-forward folds** across multiple days.
3. **No multiple-testing / ledger-denominator discipline:** Running `mm signal-mine` 50 times across parameter tweaks and keeping the winner leaks selection bias unless **Deflated Sharpe Ratio (DSR)** uses the true trial count `M_eff` from append-only `experiments/ledger.jsonl` AND final sign-off happens strictly on **post-commit forward-clock recordings** (`segment_start_utc > git_commit_utc`).
4. **Collinearity & cost-blind greedy pruning:** Adding 4 correlated return horizons × 12 leaders creates `48` collinear columns (`r > 0.85`). Greedy selection currently gates on Validation Pearson IC (`min_greedy_ic_lift = 0.005`) without penalizing feature turnover or requiring **cost-adjusted net edge lift** across walk-forward folds.
5. **Regime-blind linear weights:** A single global linear vector `w` averages opposite economic regimes (mean-reverting calm books vs trending/liquidation cascades vs stale-wire congestion).
6. **No production inference artifact:** `SignalMineReport` emits diagnostics only; there is no serialized `SignalModelArtifact` runnable identically in `mm replay`, `mm shadow`, and live `mm-engine` within `<1 µs`.

---

### 4.2 The 52-Feature Taxonomy (8 Orthogonal Families)

All 52 features are strictly causal, bounded (`f64` Winsorized to `[-5.0, +5.0]` post-z-score), NaN/stale-safe (`0.0` + explicit missingness counter), and indexed by a dense `FeatureId(u8)` (`0..51`) for zero-allocation stack evaluation.

#### Family 1 — Target Book & Depth Geometry (10 features)
| ID | Feature Name | Status | Exact Causal Formula / Units | Window / HL | Source |
|---:|---|---|---|---|---|
| 0 | `obi_l1` | Exists | `(q_b1 - q_a1) / (q_b1 + q_a1)` ∈ `[-1, 1]` | Instant | Target BBO |
| 1 | `obi_l5` | Exists | `1/(k+1)`-weighted L1–L5 qty imbalance ∈ `[-1, 1]` | Instant | Target `L2Book<10>` |
| 2 | `microprice_skew_bps` | Exists | `(microprice - mid) / mid * 1e4` | Instant | Target BBO |
| 3 | `spread_bps` | Exists | `(ask - bid) / mid * 1e4` | Instant | Target BBO |
| 4 | `l2_depth_slope_imb` | **New** | `log(depth_bid_10bps / depth_bid_2bps) - log(depth_ask_10bps / depth_ask_2bps)` (steepness asymmetry) | Instant | Target `L2Book<10>` |
| 5 | `l5_to_l1_depth_ratio` | **New** | `log((sum_L2..5_bid + sum_L2..5_ask) / (q_b1 + q_a1 + eps))` (thin top vs deep wall) | Instant | Target `L2Book<10>` |
| 6 | `quote_imb_1s` | Exists | Exp-decayed Cont-Kukanov-Stoikov BBO OFI ∈ `[-1, 1]` | `1s` | Target BBO |
| 7 | `book_replenish_ratio_2s` | **New** | `(added_L3_qty_2s - depleted_L3_qty_2s) / (total_L3_turnover_2s + eps)` (post-sweep refill!) | `2s` | Target `L2Book<10>` |
| 8 | `target_quote_age_log_ms` | **New** | `ln(1 + (t_now - last_mid_change_ts) / 100ms)` (staleness proxy on slow DEX/Tier-2 books) | Instant | Target BBO |
| 9 | `bbo_update_hz_2s` | **New** | EWMA target BBO update frequency (Hz) normalized by 60s baseline (detects MM pull-out!) | `2s / 60s` | Target BBO |

#### Family 2 — Target Trade & Volatility Micro-Impulse (7 features)
| ID | Feature Name | Status | Exact Causal Formula / Units | Window / HL | Source |
|---:|---|---|---|---|---|
| 10 | `tfi_250ms` | Exists | Signed trade volume imbalance ∈ `[-1, 1]` | `250ms` | Target Trade |
| 11 | `tfi_2s` | Exists | Signed trade volume imbalance ∈ `[-1, 1]` | `2s` | Target Trade |
| 12 | `tfi_10s` | Exists | Signed trade volume imbalance ∈ `[-1, 1]` | `10s` | Target Trade |
| 13 | `trade_lead_200ms` | Exists | Recency-weighted sign of trade newer than last mid change | `200ms` | Target Trade+BBO |
| 14 | `trade_intensity_ratio` | **New** | `ln((vol_500ms / 0.5) / (vol_30s / 30.0 + eps))` (burst acceleration) | `500ms / 30s` | Target Trade |
| 15 | `vwap_dev_2s_bps` | **New** | `(mid - trade_vwap_2s) / mid * 1e4` (reversion anchor after sweep) | `2s` | Target Trade+BBO |
| 16 | `vol_ewma_bps` | Exists | Tick-return EWMA realized volatility (bps) + GK ratio | `10s` | Target BBO |

#### Family 3 — Cross-Venue Multi-Leader Consensus & Spot-Perp Flow (10 features)
*(Replaces raw `4 × 15 = 60` collinear per-leader columns with compact orthogonal precision-weighted aggregates!)*
| ID | Feature Name | Status | Exact Causal Formula / Units | Window / HL | Source |
|---:|---|---|---|---|---|
| 17 | `leader_consensus_bps` | Exists (Upgrade) | Precision- & freshness-weighted demeaned consensus `(fair_mid - target_mid)/target_mid * 1e4` (from `FairValueEstimator`!) | `20s` basis HL | Tier-1 Leaders |
| 18 | `leader_ret_100ms_bps` | **New** | Precision-weighted aggregate leader return over `100ms` | `100ms` | Tier-1 Leaders |
| 19 | `leader_ret_500ms_bps` | **New** | Precision-weighted aggregate leader return over `500ms` | `500ms` | Tier-1 Leaders |
| 20 | `leader_ret_2s_bps` | **New** | Precision-weighted aggregate leader return over `2s` | `2s` | Tier-1 Leaders |
| 21 | `leader_agreement_frac` | **New** | Fraction of fresh Tier-1 leaders agreeing with sign of `leader_consensus_bps` (`∈ [-1, 1]`) | Instant | Tier-1 Leaders |
| 22 | `leader_tfi_1s` | Exists | Aggregate USD-normalized leader signed trade flow imbalance | `1s` | Tier-1 Trades |
| 23 | `leader_trade_through_cnt` | **New** | Signed count of Tier-1 leaders with fresh `<200ms` trade-through outside own BBO (`fair_value.rs`!) | `200ms` | Tier-1 Trade+BBO |
| 24 | `spread_ratio_xvenue` | Exists | `target_spread_bps / mean_fresh_leader_spread_bps` | Instant | Target + Leaders |
| 25 | `spot_minus_perp_delta_5s` | **New** | 5s change in demeaned `(BinanceSpot + CoinbaseSpot)/2 - BinanceFutures` basis (`H-006`) | `5s` | Spot + Perp |
| 26 | `coinbase_binance_prem_30s` | **New** | 30s change in demeaned `CoinbaseSpot - BinanceSpot` USD premium (US ETF/institutional flow `H-006`) | `30s` | Coinbase + BinSpot |

#### Family 4 — Funding, Mark-Index & Settlement Mechanics (7 features — wires up `MarketEvent::MarkFunding`!)
| ID | Feature Name | Status | Exact Causal Formula / Units | Window / HL | Source |
|---:|---|---|---|---|---|
| 27 | `mark_minus_mid_bps` | **New** | `(target_mark_px - target_mid) / target_mid * 1e4` | `1s` | Target MarkFunding |
| 28 | `index_minus_mid_bps` | **New** | `(target_index_px - target_mid) / target_mid * 1e4` (raw perp premium/discount) | `1s` | Target MarkFunding |
| 29 | `funding_8h_equiv_bps` | **New** | Current predicted funding rate normalized to 8h bps (`1h * 8`, `4h * 2`) | `1s` | Target MarkFunding |
| 30 | `funding_vel_60s_bps` | **New** | 60s delta of `funding_8h_equiv_bps` (crowding acceleration) | `60s` | Target MarkFunding |
| 31 | `xvenue_funding_diff_bps` | **New** | `target_funding_8h - median_leader_funding_8h` (`H-003` / `H-005` structural carry pressure) | `1s` | Multi-Venue Funding |
| 32 | `funding_settle_pressure` | **New** | `sign(funding_8h) * |funding_8h| * exp(-mins_to_settlement / 10.0)` (`H-005` pre-settlement drift) | `T-10m..T+0` | `next_funding_ts_ns` |
| 33 | `funding_clamp_active` | **New** | `1.0` if `|funding| >= 0.95 * cap` (Binance `fundingInfo`, OKX `maxFundingRate`, Lighter `funding_clamp_big`) | `1s` | Funding Metadata |

#### Family 5 — Native Liquidation Bursts & Open Interest Flow (6 features — `H-004`)
| ID | Feature Name | Status | Exact Causal Formula / Units | Window / HL | Source |
|---:|---|---|---|---|---|
| 34 | `xvenue_liq_imb_5s` | **New** | `(short_liq_usd_5s - long_liq_usd_5s) / (total_liq_usd_5s + eps)` (OKX + Lighter + Bybit + Bin) | `5s` | Native Liq WS |
| 35 | `xvenue_liq_usd_z_30s` | **New** | Log-USD liquidation burst z-score over 30s vs rolling 1h baseline | `30s / 1h` | Native Liq WS |
| 36 | `liq_exhaustion_ratio` | **New** | `liq_usd_2s / (liq_usd_15s / 7.5 + eps)` (drops `<0.3` after cascade peak -> bounce trigger `H-004`!) | `2s / 15s` | Native Liq WS |
| 37 | `target_oi_delta_60s_bps` | **New** | `(OI_t - OI_{t-60s}) / OI_{t-60s} * 1e4` (Bybit `tickers`, OKX `open-interest`, HL `activeAssetCtx`, Lighter) | `60s` | Native OI WS |
| 38 | `xvenue_oi_delta_60s_bps` | **New** | Median 60s OI % delta across Bybit + OKX + Hyperliquid + Lighter | `60s` | Multi-Venue OI |
| 39 | `oi_price_divergence_60s` | **New** | `sign(ret_60s) * xvenue_oi_delta_60s_bps` (`<0` = short-cover/long-liquidation flush; `>0` = new leverage) | `60s` | OI + Mid |

#### Family 6 — Direct External Regional (KRW) & TradFi Reference Feeds (5 features)
| ID | Feature Name | Status | Exact Causal Formula / Units | Window / HL | Source |
|---:|---|---|---|---|---|
| 40 | `krw_kimchi_basis_d10s` | **New** | 10s delta of demeaned `(Upbit_KRW / Upbit_USDT_KRW) - target_mid` (FX-neutral via live `KRW-USDT`!) | `10s` | Upbit + Bithumb WS |
| 41 | `krw_tfi_5s` | **New** | Combined Upbit + Bithumb KRW signed trade flow imbalance ∈ `[-1, 1]` | `5s` | Upbit + Bithumb WS |
| 42 | `krw_vol_surge_30s` | **New** | `ln(krw_vol_30s / (krw_vol_15m / 30 + eps))` (detects Korean retail altcoin ignition) | `30s / 15m` | Upbit + Bithumb WS |
| 43 | `tradfi_ref_basis_dm_bps` | **New** | Demeaned basis vs Binance TradFi perp (`NVDAUSDT`/`XAUUSDT`/`CLUSDT`) or Swissquote ECN (`XAU`/`EUR`/`JPY`) | `20s` HL | Bin TradFi / Swissquote |
| 44 | `tradfi_ref_vel_1s_bps` | **New** | 1s return of primary TradFi reference (`0.0` for pure crypto symbols) | `1s` | Bin TradFi / Swissquote |

#### Family 7 — Cross-Asset Beta & Sector Residuals (3 features — `H-010`)
| ID | Feature Name | Status | Exact Causal Formula / Units | Window / HL | Source |
|---:|---|---|---|---|---|
| 45 | `btc_beta_resid_10s_bps` | **New** | `beta_btc * ret_btc_10s - ret_target_10s` (lagging alt catch-up pressure; rolling 24h causal OLS `beta_btc`) | `10s` | Binance BTC + Target |
| 46 | `eth_beta_resid_10s_bps` | **New** | `beta_eth * ret_eth_10s - ret_target_10s` (orthogonalized against BTC) | `10s` | Binance ETH + Target |
| 47 | `sector_resid_30s_bps` | **New** | Equal-weight same-sector leader return (e.g. L1/DeFi/AI/Meme) minus target 30s return | `30s` | Sector Basket |

#### Family 8 — Regime & Adverse-Selection Gate Features (`H-009`, 4 features + 1 aggregate)
*(Feed BOTH the 3-regime gating router AND passive spread-widening / cancel-threshold multipliers!)*
| ID | Feature Name | Status | Exact Causal Formula / Units | Window / HL | Source |
|---:|---|---|---|---|---|
| 48 | `xvenue_dispersion_iqr_bps` | **New** (in `fair_value.rs`) | `1.4826 * weighted_MAD` across fresh Tier-1 leaders (`FairValueEstimate::dispersion_bps`) | Instant | `FairValueEstimator` |
| 49 | `max_leader_wire_lag_log` | **New** (in `fair_value.rs`) | `ln(1 + max_Tier1(bbo_wire_lag.excess_ns) / 5ms)` (detects exchange engine overload early!) | Instant | `WireLagTracker` |
| 50 | `deribit_dvol_chg_5m` | **New** | 5-minute change in Deribit `DVOL` (`btc_usd` / `eth_usd`) + `iv_front - dvol` term backwardation | `5m` | Deribit WS |
| 51 | `deribit_rr25_skew_pts` | **New** | Live front-expiry 25-delta Risk Reversal `IV_25d_call - IV_25d_put` (negative = crash put panic) | `1s` | Deribit WS |

*(Total = **52 dense slots** (`0..51`), leaving 12 spare slots in a cache-line-aligned `[f64; 64]` stack vector!)*

---

### 4.3 Anti-Overfitting, Low-DOF Stacking & Anti-Cheat Verification Pipeline

To prevent 52 features from overfitting finite multi-day recordings, every candidate model must pass **5 stacked statistical firewalls**:

1. **Firewall 1 — Purged & Embargoed Walk-Forward CV (Multi-Day, Zero Leakage):**
   - Replace single 50/25/25 split with `K >= 5` rolling/expanding chronological folds spanning **>= 7–14 days** (catching Asian, EU, US open, weekend, and high-vol regimes).
   - Insert an embargo gap `embargo_ms >= max(horizon_ms, 2 * max_feature_halflife_ms)` (or hard-reset online EWMA state at fold start + `3 * max_halflife` warmup burn-in before scoring fold sample 0).
   - Standardizers (`mean`, `std`), Winsor bounds (`[-5, +5]`), and beta estimators fit **strictly inside each fold's Train window**.

2. **Firewall 2 — Family-Block Collinearity Cap & Marginal-Lift Pruning:**
   - Inside each of the 8 families, drop any feature with `|corr_train| > 0.85` against a simpler/lower-latency sibling (keep lower latency / lower turnover).
   - Run **block-forward selection** (not noisy 1-feature-at-a-time over 52 columns): start from Baseline (`Family 1 + 2 + 3`), then test adding each external family (`4: Funding`, `5: Liq/OI`, `6: KRW/TradFi`, `7: Beta`, `8: Regime Gate`) as a shrunk ridge block.
   - **Acceptance rule per family block:** MUST achieve **(a)** `median_fold_ΔVal_IC >= +0.005`, **(b)** positive cost-adjusted net edge lift (`Δnet_bps > 0` after realistic Tier-0 fees + spread/queue fill model) in **`>= 60%` of walk-forward folds** (e.g., `>= 3/5` or `>= 4/6`), and **(c)** no single fold catastrophic regression (`min_fold_Δnet_bps >= -1.0 bps`). Prune any family that fails.

3. **Firewall 3 — Two Low-DOF Model Classes (Prefer Simplest That Wins):**
   - **Class A (Default Primary): 3-Regime Hierarchical Ridge (`~18–26` effective DOF):**
     - Soft 3-regime probabilities `p = [p_calm, p_trend, p_toxic]` computed via 2 simple logistic gates on `(xvenue_dispersion_iqr_bps, max_leader_wire_lag_log, deribit_dvol_chg_5m, deribit_rr25_skew_pts, vol_ewma_bps)`.
     - Fit pooled global ridge `w_global` first, then fit regime deltas `Δw_r` with heavy hierarchical L2 penalty `λ_hier * ||Δw_r||^2` (shrinks rare regimes cleanly toward `w_global` instead of exploding!).
     - Prediction: `ŷ(x) = Σ_{r=0..2} p_r * ((w_global + Δw_r) · z_clipped)`.
     - **Hard Safety Override in `p_toxic > 0.7`:** Automatically scales passive quoting half-spread up (`1.5–3×`), disables mean-reversion fading (`H-002`), and permits only one-sided cancel / post-cascade exhaustion (`H-004`).
   - **Class B (Optional Challenger): Residual Depth-2 Shallow Trees (`<= 16` trees, `max_depth = 2`, `min_leaf_samples >= 500`, `lr = 0.05`):**
     - Trained strictly on the out-of-fold residuals `r_t = y_t - ŷ_ridge(x_t)` to capture 2-way nonlinearities (e.g., `liq_exhaustion_ratio × book_replenish_ratio`, `krw_tfi_5s × target_quote_age`).
     - Promoted over Class A **ONLY** if it adds `>= +0.5 bps` net OOS edge and higher Deflated Sharpe across walk-forward folds!

4. **Firewall 4 — Ledger-Denominator Deflated Sharpe Ratio (DSR):**
   - Every `mm signal-mine` and `mm replay` evaluation appends a structured row to `experiments/ledger.jsonl` (`crates/telemetry/src/ledger.rs` — already atomic & append-only!).
   - Before promoting any `SignalModelArtifact`, compute Bailey & López de Prado (2014) **Deflated Sharpe Ratio** using the **exact trial denominator `M_eff` counted from `experiments/ledger.jsonl`** (all historical runs matching the `(strategy_family, venue_cohort)` including `refuted` and `inconclusive` verdicts, adjusted for pairwise return correlation across trials via `N_eff`), accounting for OOS return skewness `γ_3` and excess kurtosis `γ_4`:
     $$\text{DSR} = \Phi\!\left(\frac{(\widehat{\text{SR}} - \text{SR}_0(M_{\text{eff}})) \sqrt{T_{\text{indep}} - 1}}{\sqrt{1 - \hat{\gamma}_3 \widehat{\text{SR}} + \frac{\hat{\gamma}_4 - 1}{4}\widehat{\text{SR}}^2}}\right) \ge 0.95$$
   - Where `T_indep` is the autocorrelation-adjusted effective sample count (consistent with `signal_miner.rs`'s Newey-West bandwidth!).

5. **Firewall 5 — Post-Commit Forward-Clock Holdout Lock + Replay-vs-Shadow Parity:**
   - Freeze the candidate `SignalModelArtifact` (SHA-256 hash) in git + `experiments/ledger.jsonl` (`verdict: baseline`).
   - Record **brand-new** forward-clock Tokyo tick segments **strictly after** that commit timestamp (`>= 7` days, `>= 300` trades).
   - Evaluate ONCE on that virgin forward-clock data (both `mm replay` and live paper `mm shadow`). Require:
     - Zero-intercept net edge `> 0 bps` after actual Tier-0 fees + realistic FIFO queue/latency model (`95% CI lower bound > 0`),
     - `|shadow_markout_bps - replay_markout_bps| <= 1.0 bps` (per `idea_tree.yaml` `simulator_calibration` metric),
     - Explicit Eriks sign-off + `HardRiskGuard` `$30–$40` max loss latch before live canary capital (`$500–$5,000`).

---

### 4.4 Deterministic `<1 µs` Rust `SignalModelArtifact` Specification

Designed to live in `crates/pricing/src/model_artifact.rs` (Wave 2) and run **bit-identically** in `mm replay`, `mm shadow`, and live `mm-engine` with **zero heap allocation and zero dynamic dispatch** on the hot path:

```rust
pub const MAX_STACK_FEATURES: usize = 64;
pub const NUM_REGIMES: usize = 3; // 0 = Calm, 1 = Trending/HighVol, 2 = Toxic/Cascade
pub const MAX_SHALLOW_TREES: usize = 16;

/// Immutable, versioned, hash-verified inference artifact exported by `mm signal-mine`
/// and loaded verbatim by `mm replay`, `mm shadow`, and `mm-engine`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SignalModelArtifact {
    pub schema_version: u32,               // bump on any feature-definition change
    pub artifact_sha256: String,           // canonical hash logged to experiments/ledger.jsonl
    pub trained_git_sha: String,
    pub target_venue: VenueId,
    pub horizon_ms: u64,
    pub feature_count: u8,                 // <= 64
    pub feature_ids: [u8; MAX_STACK_FEATURES],
    pub train_mean: [f64; MAX_STACK_FEATURES],
    pub train_inv_std: [f64; MAX_STACK_FEATURES], // precomputed 1.0 / std (0.0 if inactive)
    pub winsor_z_clip: f64,                // e.g. 5.0
    pub regime_gate: RegimeGate2,          // 2 logistic hyperplanes over 4 regime feature slots
    pub regime_weights: [[f64; MAX_STACK_FEATURES]; NUM_REGIMES], // pre-summed w_global + Δw_r
    pub tree_count: u8,                    // 0 for pure Regime-Gated Ridge; <= 16 for Class B
    pub tree_lr: f64,
    pub trees: [Depth2Tree; MAX_SHALLOW_TREES],
}

/// Complete depth-2 regression tree in 48 bytes (branchless evaluation, L1-cache resident).
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct Depth2Tree {
    pub f_root: u8,  pub f_left: u8,  pub f_right: u8, pub _pad: u8,
    pub t_root: f32, pub t_left: f32, pub t_right: f32,
    pub leaves: [f32; 4], // [LL, LR, RL, RR]
}

#[derive(Debug, Clone, Copy)]
pub struct SignalPrediction {
    pub forecast_bps: f64,          // strictly zero-intercept directional forecast
    pub regime_probs: [f64; 3],     // [calm, trend, toxic]
    pub shield_spread_mult: f64,    // 1.0 in calm -> up to 3.0 in toxic regime
}
```

**Hot-Path Latency Budget (relative to `M-009`'s measured `257 ns` full tick pipeline on AMD EPYC Genoa):**
1. **Standardize + Winsorize (`active <= 32` features):** `z[i] = ((x[id] - mean[i]) * inv_std[i]).clamp(-clip, clip)` -> **`~70–95 ns`** (contiguous `[f64; 64]`, AVX2 FMA auto-vectorizable).
2. **Soft 3-Regime Gate:** 2 × 4-element dot products + fast rational sigmoid (`0.5 + 0.5 * u / (1 + |u|)`) -> **`~18 ns`** (zero `libm::exp` calls!).
3. **Regime-Blended Linear Dot Product:** 3-way fused FMA over active features -> **`~40–55 ns`**.
4. **Optional 16 × Depth-2 Branchless Trees:** `idx = ((z[f_root] > t_root) as usize) << 1 | ((z[f_child] > t_child) as usize)` -> **`~55–65 ns`** (pure register ops, zero mispredicts, `<1 KB` struct fits inside L1d cache).
5. **Total `SignalModelArtifact::predict()`:** **`~130–230 ns` (`0.13–0.23 µs`)** — comfortably **4–7× faster** than the `<1 µs` budget, keeping total tick-to-signal latency under **`~0.5 µs`**!

---

### 4.5 Prioritized Implementation Roadmap & Wave 2 Verification / Kill Criteria

| Phase | Deliverable | Exact Scope & Engineering ROI | Wave 2 Verification Test & Kill Criterion |
|---|---|---|---|
| **Phase 1 (Immediate, Highest ROI / Lowest Effort)** | **Wire existing `MarkFunding` + `FairValueEstimator` internals + Deribit DVOL/Skew + Binance TradFi perps** | Enable `MarkFunding` in `features.rs`/`signal_miner.rs`; expose `dispersion_bps` & `wire_lag` from `fair_value.rs`; add 6 public channels to existing `deribit.rs`; add `XAUUSDT`/`NVDAUSDT`/`XAGUSDT`/`CLUSDT` to Binance Futures recorder list. Zero new exchange adapters! | Record 7 days on Tokyo (`apne1-az4`). Kill if Deribit+dispersion+wire-lag regime shield (`H-009`) fails to cut worst-5% adverse-selection markouts by `>= 15%`, OR if funding/mark features add `< +0.005` OOS IC on `1s–30s` horizons. |
| **Phase 2 (High Alpha Diversification)** | **Native Liquidation + OI Streams (OKX, Bybit, Lighter, Binance `/market/stream`, Hyperliquid `activeAssetCtx`)** | Add `MarketEvent::Liquidation` & `MarketEvent::OpenInterest` variants; route Binance `forceOrder`/`markPrice` to `/market/stream`; ingest Lighter `liquidation_trades` + `market_stats/{id}` + Bybit `tickers`/`allLiquidation` + OKX `liquidation-orders`/`open-interest`. | Measure `H-004` post-cascade exhaustion across `>= 100` OOS cascades over 14 days. Kill if net reversal markout (after Tier-0 fees + realistic latency) fails `t >= 2.0` or fails `>= 60%` walk-forward folds. |
| **Phase 3 (Regional Orthogonal Flow + Day-0 Watcher)** | **Upbit + Bithumb v1 KRW `SIGNAL_ONLY` Adapters + Direct Listing Poller** | Single Rust `UpbitKrAdapter` + `BithumbV1Adapter` (with ms/µs timestamp normalizer & live `KRW-USDT` FX normalization) feeding Family 6 features; lightweight sidecar poller on Binance/Bybit/OKX/Gate/Upbit listing & `fundingInfo` APIs + OKX `instruments` WS. | Evaluate Family 6 KRW block marginal lift on top-25 overlapping KRW alts (`ZETA`/`IOTX`/`FF`/`STABLE`/etc.) on Gate/Hyperliquid/Lighter over 7–14 days. Kill KRW adapter if `ΔOOS_IC < +0.005` or `Δnet_bps <= 0` in `<60%` of folds. |
| **Phase 4 (Stacking & Production Parity)** | **`SignalModelArtifact` + Purged Walk-Forward + Ledger DSR + Swissquote ECN** | Upgrade `mm signal-mine` to purged walk-forward + hierarchical 3-regime ridge + `experiments/ledger.jsonl` DSR gate + JSON artifact export; run identical artifact in `mm replay` & `mm shadow`. Add Swissquote ECN poller (`1 Hz`) for HIP-3/Lighter metals & FX. | Post-commit 7-day virgin holdout: require `DSR >= 0.95`, net edge `95% CI > 0 bps`, `|shadow - replay markout| <= 1.0 bps`, and `criterion` bench `predict() < 500 ns` before asking Eriks for `$30–$40` max-loss live canary sign-off. |

---

## 5. Proposed New Sub-Categories for `knowledge/idea_tree.yaml`

5 sharp, empirically grounded leaf sub-categories uncovered by Squad 4 for Wave 2 mining:

1. **`weak_signal_stacking.krw_altcoin_ignition_lead`**
   - *Focus:* Upbit + Bithumb KRW-spot volume surges (`vol_30s / vol_15m`), FX-neutral `KRW-USDT` kimchi-basis velocity, and Upbit `market_event.warning/caution` flags predicting `1 s – 5 min` repricing on overlapping AU-tradable perps (`258–380` overlapping tokens on Hyperliquid, Lighter, Gate, Bybit). Includes Tokyo vs Seoul (`ap-northeast-2`) latency-decay curve test.
2. **`weak_signal_stacking.binance_tradfi_and_swissquote_to_dex_rwa`**
   - *Focus:* Streaming Binance Futures' `$2.19B/d` `XAUUSDT`, `$1.65B/d` `NVDAUSDT`, `$765M/d` `XAGUSDT`, `$255M/d` `CLUSDT` (at `0.29 ms` Tokyo TCP) + Swissquote direct bank ECN (`XAU/USD`, `EUR/USD`, `USD/JPY` `<10 ms` fresh) as zero-cost direct leaders for Hyperliquid HIP-3 (`xyz`/`io`/`para`), Lighter (`XAU`/`NVDA`/`NATGAS`), and Paradex RWA perps.
3. **`liquidations_and_cascades.lighter_rich_liq_and_xvenue_exhaustion`**
   - *Focus:* Exploiting Lighter's uniquely rich `liquidation_trades` telemetry (pre-liquidation position size, entry quote, allocated margin) combined with unthrottled OKX `liquidation-orders`, 500ms Bybit `allLiquidation`, and `book_replenish_ratio_2s` to distinguish mid-cascade continuation from true forced-flow exhaustion (`H-004`).
4. **`weak_signal_stacking.deribit_iv_skew_regime_shield`**
   - *Focus:* Zero-new-socket extension of `DeribitAdapter` (`DVOL`, `RR25` 25-delta skew, front-vs-30d IV term backwardation, perp-quarterly basis) stacked with `FairValueEstimator`'s `dispersion_bps` and `excess_wire_lag_ns` as a 3-regime hierarchical gate (`Calm` / `Trend` / `Toxic-Shield`) to cut left-tail passive maker markouts (`H-009`).
5. **`cross_asset_and_events.funding_interval_compression_and_day0_catalog`**
   - *Focus:* Automated direct polling of Binance `/fapi/v1/fundingInfo` (`842` interval/cap overrides), OKX `instruments` WS push, Gate `fx-api/contracts`, Bybit `announcements/index`, and Upbit `market/all` to trigger automated recorder subscription + Day-0 wide-spread making / funding-compression squeeze strategies within seconds of launch or parameter change.

---

## 6. Raw Data & Script Inventory

### Reusable Probe Scripts (`research/cex/scripts/squad4/`)
- [`ws_http_lib.py`](scripts/squad4/ws_http_lib.py) — Zero-dependency Python 3 stdlib async RFC-6455 WebSocket + HTTP telemetry client (`TCP_NODELAY`, binary/gzip decode, latency quantiles, rate-limit header capture).
- [`probe_krw_jpy.py`](scripts/squad4/probe_krw_jpy.py) — Track 1: Live Upbit, Bithumb (legacy + v1), bitFlyer, bitbank WS/REST probes + 16-venue AU-tradable perp overlap matrix.
- [`probe_liq_oi_funding.py`](scripts/squad4/probe_liq_oi_funding.py) — Track 2: Live Binance, Bybit, OKX, Gate, Hyperliquid, Lighter liquidation/OI/mark/funding WS & REST probes.
- [`probe_binance_market_stream.py`](scripts/squad4/probe_binance_market_stream.py) — Track 2B: Positive + negative control proving Binance `/market/stream` vs `/public/stream` (`M-002`) + Bybit `allLiquidation` wide-symbol test.
- [`probe_deribit_options.py`](scripts/squad4/probe_deribit_options.py) — Track 3: Deribit BTC/ETH options IV term structure, exact 25d Greeks/skew, futures basis, and 9-channel public WS capture.
- [`probe_listings_and_tradfi.py`](scripts/squad4/probe_listings_and_tradfi.py) — Track 4: Direct unauthenticated exchange listing/announcement/catalog APIs + Pyth Hermes, Swissquote ECN, Yahoo WS/REST, Cboe, Frankfurter, Alpaca, Finnhub probes.
- [`probe_followups_4b.py`](scripts/squad4/probe_followups_4b.py) — Track 4B: Pyth Hermes 6-asset `401` isolation, live Yahoo protobuf WS decoder during US market open, Binance TradFi perp liquidity scan, and valid-batch Bybit `allLiquidation` capture.

### Compact Raw Evidence (`research/cex/raw/squad4/`, all `<250 KB`)
- [`track1_krw_jpy.json`](raw/squad4/track1_krw_jpy.json) (`46.5 KB`, `2026-12-09T14:27:24Z`) — KRW/JPY catalogs, 16-venue perp overlap, 5 live WS streams (`1,325` frames).
- [`track2_liq_oi_funding.json`](raw/squad4/track2_liq_oi_funding.json) (`246.2 KB`, `2026-12-09T14:28:33Z`) — 13 REST + 6 WS liquidation/OI/funding captures (`1,108` frames).
- [`track2b_binance_market_stream.json`](raw/squad4/track2b_binance_market_stream.json) (`7.2 KB`, `2026-12-09T14:29:32Z`) — Binance `/market/stream` (`83` frames, `3` live `forceOrder`s) vs `/public/stream` (`0` frames) + Bybit batch-reject proof.
- [`track3_deribit_options.json`](raw/squad4/track3_deribit_options.json) (`27.7 KB`, `2026-12-09T14:28:35Z`) — Deribit BTC/ETH surface (`1,830` options), exact 25d Greeks, futures term basis, 9 public WS channels (`226` frames).
- [`track4_listings_and_tradfi.json`](raw/squad4/track4_listings_and_tradfi.json) (`33.0 KB`, `2026-12-09T14:29:32Z`) — 9 exchange listing/param feeds + OKX `instruments` WS + Swissquote ECN + TradFi auth/delay checks.
- [`track4b_followups.json`](raw/squad4/track4b_followups.json) (`9.4 KB`, `2026-12-09T14:31:04Z`) — Pyth `401` isolation across 6 feeds, Binance TradFi perps (`XAU`/`NVDA`/`XAG`/`CL`), decoded Yahoo protobuf WS (`133` frames), valid-batch Bybit `allLiquidation` (`4` live liqs).
