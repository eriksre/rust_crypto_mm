# Squad 3: Live Tokyo Microstructure, Lead-Lag & Structural Alpha Report

**Wave:** 1 (CEX & Off-Chain CLOB-DEX Research Storm)  
**Date (UTC):** 2026-12-09 (analysis executed 2026-12-09T14:23Z–14:38Z)  
**Vantages:** Live AWS Tokyo `c7a.xlarge` (`i-01c6e07671a8d4668`, `ap-northeast-1a` / `apne1-az4`, Nitro PTP `/dev/ptp0` locked at `15–76 ns`, strictly read-only on isolated core `3` via `taskset -c 3`) + local Sydney AU offline analysis of Tokyo-captured probe dump `experiments/probes/20261209T115148Z-markets.json`.

---

## Executive Summary

Mining **29.58M live PTP-timestamped Tokyo ticks** across 17 venues and 14 symbols (`tokyo_alts_15m` + latest 20 segments of `finalized`) alongside **8,216 perp markets across 16 venues** (`20261209T115148Z-markets.json`) replaces guesswork with hard empirical boundaries:

1. **Tier-1 & Tier-2 Tokyo CEXs are NOT 200–800 ms laggards `[MEASURED]`:** All 8 Tokyo-colocated CEXs (`BinanceFutures`, `BinanceSpot`, `BybitLinear`, `OkxSwap`, `GateFutures`, `KucoinFutures`, `BitgetFutures`, `HtxLinear`) sit at **`0 ms` peak lag** on a 100 ms grid across all 14 symbols. `Backpack` (`1.91 ms` wire lag) is synchronous (`0 ms` lag on 5/6 pairs, `100 ms` on BTC, slight negative Hayashi-Yoshida `-0.08` to `-0.23`).
2. **Real cross-venue predictability is statistically overwhelming (`NW_t = +5.2` to `+9.97` OOS) — but Tier-0 CEX fees kill unconditional trading `[MEASURED]`:** Across 5 `mm signal-mine` runs, L2 Ridge stacks achieve `+0.25` to `+0.34` OOS IC (`+0.455` single-feature IC on `lighter/ZEC-USDT`), yet unconditional 250–1000 ms gross returns are `+0.16` to `+0.87 bps`. On Tier-0 fee CEXs (`Gate`, `Backpack`), even passive `MkrUB` is `-3.13` to `-3.84 bps`. On zero-fee **`Lighter` (`0/0 bps`)**, `MkrUB` is **strictly positive (`+0.25` to `+0.41 bps`) BEFORE half-spread capture (`+0.30` to `+1.83 bps`)**, while unconditional taker is still negative (`-0.36` to `-3.25 bps`) due to spread crossing — proving that **`Lighter` alpha lives in fair-value-skewed maker + instant cancel (`H-008`) and tail-gated event taker (`H-001`/`H-002`)**, never unconditional tick-taking.
3. **Live nanosecond zooms exposed 5 high-value microstructure mechanisms & data traps `[MEASURED]`:**
   - **Bybit trade -> Lighter book lag (`+37.1 ms`)** (`DOGE-USDT`), plus a real **`14:21 UTC` vol shock** where `Lighter` lagged Bybit/OKX/KuCoin/Backpack by **`+15.4` to `+25.9 bps` gross (`+9.4` to `+20.9 bps` net)** for `218 ms–20.4 s` while `Gate` trades simultaneously backed up `3.5–3.8 s`.
   - **Gate.io `futures.trades` vs `futures.book_ticker` pipeline split:** BBO stays **`4.0 ms` fresh** while `futures.trades` stalls **`3.5–19.4 seconds`** (`ZEC` peak `19,389.6 ms`) — a deadly ghost-momentum trap if un-gated.
   - **Paradex sole-MM cancel-replace vacuums:** `5,847` "sharp moves" on BTC (`28.8 bps`) and `484.8 bps` DOGE / `393.5 bps` SUI / `160.0 bps` ZEC jumps are real **`1,113.5 bps` momentary spread vacuums** (`$16` top-of-book depth) around a `137 bps` baseline DOGE spread.
   - **Hyperliquid's `#16/#17` "laggard" rank (`500–1000 ms`) is heavily confounded** by its **`235–266 ms` p50 (`450–526 ms` p95) L1 block-push latency**, not necessarily free stale resting liquidity.
   - **Live funding-cap clamps & async intervals (`117` coins with `vol >= $500k`) create 100–230+ bps/8h carry splits `[MEASURED]`:** `ZETA` (`-379` to `-382 bps/8h` on Gate/Hyperliquid vs `-150` to `-164 bps/8h` on Bitget/Binance) drove a **persistent `+400` to `+468 bps` crossed book for all 899.7s** of the recording — proving naive crossed-book alerts can be negative-carry funding equilibria, while dynamic-interval/clamp divergences (`FET` `Hyperliquid 1h -121.5` vs `Bybit 4h -19.9 bps/8h` = `101.6 bps/8h` / `1,112% APR`; `IOTX` Gate `-200.0` clamped vs KuCoin `-72.0 bps/8h`) are prime `H-005`/`H-003` pockets.

---

## 1. Method & Provenance

### Datasets & Commands Executed (`[MEASURED]`)

| Dataset / Source | Vantage & Clock | Exact Window (UTC) | Scope & Sample Size (`N`) | Commands Run (Core 3 Read-Only) |
|---|---|---|---|---|
| `/var/lib/mm/recordings/tokyo_alts_15m_20261209T124216Z/` | Tokyo `apne1-az4`, PTP `15–76 ns` | `2026-12-09 12:42:17.756` – `12:57:17.753` (`900.0 s`) | `20` segs, `343 MB` zstd (`3.73x`), **`14,802,458` events**, `16` active venues (+`backpack=2`), `12` symbols (`BTC, ETH, SOL, XRP, ZEC, ZETA, ADA, LTC, WLD, TRUMP, FET, APE`) | `mm inspect`, `mm profile`, `mm lead-lag` (`10` syms, `step=100ms`), `mm zoom --anomalies` (`ZEC, ZETA`), `mm zoom --around-ns` (`2` moments), `mm signal-mine` (`lighter/ZEC`, `gate/ZETA`) |
| `/var/lib/mm/recordings/finalized/` (latest 20 segs: `_000015`..`_000034` of `84` total) | Tokyo `apne1-az4`, PTP `15–76 ns` | `2026-12-09 13:56:06.044` – `14:24:42.456` (`1,716.4 s` = `28.6 min`) | `20` segs, `366 MB` zstd (`3.50x`), **`14,775,568` events**, `17` active venues (incl. `backpack=239,745`), `6` symbols (`BTC, ETH, SOL, XRP, DOGE, SUI`) | `mm inspect`, `mm profile`, `mm lead-lag` (`6` syms, `step=100ms`), `mm zoom --anomalies` (`BTC, SOL, DOGE, SUI` + Paradex-excluded `SOL, DOGE`), `mm zoom --around-ns` (`3` moments), `mm signal-mine` (`lighter/SOL`, `lighter/DOGE`, `backpack/SOL`) |
| `/var/lib/mm/recordings/tokyo_eval_20261209T111553Z/` | Tokyo `apne1-az4`, PTP `15–76 ns` | `2026-12-09 11:15:53.835` – `11:17:23.839` (`90.0 s`) | `1` seg, `12 MB`, `509,067` events, `17` venues, `3` symbols (`BTC, ETH, SOL`) | `mm inspect` |
| `experiments/probes/20261209T115148Z-markets.json` | Captured from Tokyo `apne1-az4` (`2026-12-09 11:51:50Z`, `1.4 s` sweep) | Single point-in-time snapshot | **`8,216` perp markets** across `16` venues (`3,196` clean markets across `1,045` unique bases after filtering) | Local Python scripts `analyze_markets_dislocations.py` & `analyze_dex_cex_funding.py` |

### Empirical Latency, Feed Health & 2-Conn Race Splits (`mm profile`, `[MEASURED]`)

All 17 venues exhibited **`0.0%` negative clock skew** across all 29.58M ticks — validating the Nitro PTP hardware clock lock (`15–76 ns`).

| Venue | `finalized_20seg` Events | Int p50 (µs) | `exch->wire` p50 (ms) | `exch->wire` p95 (ms) | `exch->wire` p99 (ms) | `alts_15m` p50 / p95 / p99 (ms) | Stalls (`>=1s`) `fin`/`alts` | 2-Conn Race Split (`fin` / `alts`) |
|---|---:|---:|---:|---:|---:|---|---:|---|
| **BinanceFutures** | 3,844,910 | 0.47 | **1.60** | 2.58 | 20.84 | 2.18 / 7.72 / 42.01 | 0 / 0 | `68/32` / `59/41` |
| **BinanceSpot** | 1,148,957 | 0.76 | **1.89** | 4.03 | 17.02 | 2.62 / 10.94 / 31.33 | 0 / 0 | `72/28` / `53/47` *(94% BBO no exch_ts)* |
| **Backpack** | 239,745 | 1.52 | **1.91** | 6.75 | 12.16 | *(2 events only)* | 1 / 0 | **`78/22`** / `-` |
| **KucoinFutures** | 453,482 | 1.48 | **3.15** | 5.55 | 10.49 | 3.30 / 9.27 / 15.36 | 0 / 0 | `52/48` / `56/44` |
| **OkxSwap** | 507,003 | 1.27 | **4.74** | 8.12 | 50.46 | 5.69 / 14.01 / 34.80 | 0 / 0 | `52/48` / **`76/24`** |
| **HtxLinear** | 432,638 | 7.17 | **5.11** | 8.13 | 11.85 | 5.11 / 10.49 / 18.42 | 0 / 0 | `69/31` / `71/29` |
| **BybitLinear** | 499,320 | 1.81 | **6.15** | 14.25 | 26.36 | 7.58 / 34.83 / 61.93 | 0 / 0 | **`92.4/7.6`** / `60/40` |
| **BitgetFutures** | 355,395 | 2.41 | **6.30** | 23.30 | 36.83 | 12.21 / 37.55 / 83.82 | 0 / 0 | `71/29` / `62/38` |
| **GateFutures** | 362,329 | 1.22 | **7.79** | **99.75** | **1,224.74** | 10.71 / **8,992.59** / **18,387.83** | 0 / 0 | `54/46` / `59/41` *(trades stall up to 19.4s!)* |
| **Lighter** | 1,326,796 | 10.34 | **14.80** | 36.86 | 142.74 | 15.70 / 40.40 / 193.72 | **20** / 0 | `62/38` / `69/31` |
| **MexcFutures** | 38,698 | 4.84 | **15.35** | **1,262.49** | **1,997.54** | 15.98 / **1,218.45** / **1,937.77** | 0 / 0 | `60/40` / `54/46` |
| **BingxSwap** | 95,978 | 14.02 | **35.88** | 58.92 | 115.93 | 36.47 / 79.69 / 109.31 | 0 / 0 | `51/49` / `51/49` *(Singapore origin)* |
| **Paradex** | 90,624 | 0.92 | **37.00** | 82.84 | 118.95 | 36.50 / 81.79 / 117.96 | 1 / 1 | `58/42` / **`96.2/3.8`** |
| **CoinbaseSpot** | 180,590 | 2.32 | **83.17** | 132.58 | 252.71 | 84.67 / 148.77 / 301.47 | 0 / 0 | `52/48` / **`79/21`** *(US East fiber)* |
| **KrakenFutures** | **5,024,979** | 0.92 | **109.97** | 118.16 | 130.81 | 109.90 / 116.33 / 129.89 | 0 / 0 | **`83/17`** / **`90/10`** *(London fiber; 34% bloat!)* |
| **Deribit** | 68,190 | 5.57 | **171.31** | 427.82 | 462.68 | 184.94 / 439.09 / 554.17 | 0 / 0 | **`91/9`** / **`93/7`** *(London LD4)* |
| **Hyperliquid** | 105,934 | 1.84 | **235.01** | **450.10** | **567.28** | 266.21 / **526.39** / **694.68** | 1 / 0 | **`86/14`** / **`77/23`** *(L1 block push!)* |

### Explicit API, Recorder & Scanner Gaps Observed (`[MEASURED]`)

- **`dydx-v4` absent from all recordings:** Confirmed `HTTP 426 Upgrade Required` on WS from Tokyo AWS (`M-012`).
- **`backpack` dropped to 2 events in `tokyo_alts_15m`:** Active (`239,745` events, `1.91 ms` p50) on `finalized` 6-symbol list (`BTC/ETH/SOL/DOGE/XRP/SUI`), but only `2` status events when subscribed to the 12-alt list — likely batch subscribe rejection on unlisted symbols (`ZETA/FET/TRUMP/ZEC`).
- **`kraken-futures` storage bloat:** Accounted for **34.0%** (`5.02M / 14.78M`) of `finalized_20seg` and **27.9%** (`4.13M / 14.80M`) of `tokyo_alts_15m` due to verbose L2 deltas across 6–12 symbols despite being a London-origin feed (`110 ms` away).
- **`markets.json` scanner gaps:**
  - `Hyperliquid` hit `HTTP 429 Too Many Requests` during `l2Book` fanout (`51` book requests dropped; only **7 / 179** markets got BBO, though all `179` have funding + volume).
  - `Lighter`, `MexcFutures`, `BingxSwap`, `HtxLinear`, `KrakenFutures`, `Backpack` have **`funding_rate_e8 = None` / `funding_interval_h = None`** on 100% of markets in `mm probe markets` (`0` funding records populated!).
  - `Paradex` reported only `1` market (`BTC-USD-PERP`, `$2.5M`) with `volume_24h_usd >= $500k` across `74` markets (verify whether Paradex REST volume is genuine low liquidity or a quote-unit/field issue).
- **Sample-span limit on `mm signal-mine`:** `15 min` (`tokyo_alts_15m`) and `28.6 min` (`finalized_20seg`) spans automatically excluded `30,000 ms` horizons (`<1,200` samples/split required) and represent a single UTC afternoon regime (`12:42–14:24 UTC`); all `signal-mine` numbers are **baseline directional diagnostics**, NOT multi-day OOS validation.

---

## 2. Shark Tanks, Wash-Vol Mirages & Traps Ruled Out (`REFUTED`)

| Trap / Mirage | `[MEASURED]` Evidence | Why It Kills Naïve Strategies | Verdict |
|---|---|---|---|
| **1. "Tier-2 Tokyo CEXs (`Gate/KuCoin/Bitget/HTX`) lag Binance by 200–800 ms"** | `mm lead-lag` (`100 ms` grid) across all `14` symbols (`BTC, ETH, SOL, DOGE, SUI, XRP, ZEC, ZETA, TRUMP, FET, ADA, WLD, APE` + `Backpack` on 6): ALL 8 Tokyo CEXs (`BinanceF/S, Bybit, OKX, Gate, KuCoin, Bitget, HTX`) register **`0 ms` peak lag** (`Lds 5–9 / Lgs 0`). Even `KuCoin` / `Gate` / `HTX` rank #1–#2 on several alts (`SOL, DOGE, SUI, XRP, ZETA, ADA`); clean multi-venue sharp moves show `KuCoin` following in `27–49 ms`, `Gate` `89–145 ms`, `Backpack` `64–163 ms`. | Wintermute/Jump/GSR/Kronos are colocated in Tokyo across all 8 CEXs. A 200 ms CEX-to-CEX impulse-taker on liquid pairs hits already-repriced books and pays `4–10 bps` Tier-0 fees. | **`REFUTED`** (for Tier-0 taker on liquid Tokyo CEXs) |
| **2. "Unconditional 250–1000 ms directional signal trading on Tier-0 CEXs (or taker on Lighter)"** | `mm signal-mine` across 5 pairs: `gate/ZETA` `ridge` gross `+0.868 bps` -> **`MkrUB -3.13 bps` / `TkrNet -21.48 bps`**; `backpack/SOL` gross `+0.164 bps` -> **`MkrUB -3.84 bps` / `TkrNet -11.46 bps`**; even zero-fee `lighter/SOL,DOGE,ZEC` gross `+0.249` to `+0.410 bps` -> **`TkrNet -0.36` to `-3.25 bps`** against `0.61–3.66 bps` mean spreads. | Strong statistical IC (`+0.25` to `+0.46`, `NW_t = +4.6` to `+9.97`) does NOT overcome `4–10 bps` Tier-0 round-trip fees or unconditional spread crossing. | **`REFUTED`** (unconditional tick trading) |
| **3. "`Hyperliquid` is a free 500–1000 ms taker laggard"** | Ranked dead last (`#16/16` or `#17/17`, `Score -0.71` to `-0.93`, `LagMs 500–1000 ms`) across EVERY symbol — **but `mm profile` measures `Hyperliquid` `exch->wire` at `235–266 ms` p50 (`450–526 ms` p95)** (`btc_hl_lighter` zoom confirms `210.8 ms` wire skew vs Lighter `20.6 ms`), despite `5.3 ms` WS RTT (`M-011`). | `250–500 ms` of Hyperliquid's apparent lag is **L1 block/WS broadcast cadence**, combined with Hyperliquid's **in-block cancel priority** for makers. Takers firing on Tokyo leader moves pay `4.5 bps` taker fee (`[ASSUMPTION]`) into canceled quotes or adverse selection. | **`REFUTED`** (as naïve Tokyo latency-arb taker) |
| **4. "`Kraken` (`200 ms`) / `Deribit` (`500 ms`) / `Coinbase` (`200 ms`) lag from Tokyo"** | `mm profile`: `KrakenFutures` `exch->wire` p50 `110.0 ms` (`110–131 ms` flat London fiber), `Deribit` `171–185 ms` (LD4), `CoinbaseSpot` `83.2–84.7 ms` (US East). | Pure speed-of-light transit from Tokyo. By the time a Tokyo order reaches London (`+110 ms`), the `200 ms` lag has vanished (`220 ms` RTT). Requires local London (`eu-west-2`/LD4) or Virginia (`us-east-1`) colocation. | **`REFUTED`** (from Tokyo vantage) |
| **5. "`ZETA-USDT` `+458 bps` net-positive crossed book (`sell Gate / buy Binance`)"** | `mm zoom --anomalies` on `ZETA-USDT`: `sell gate-futures / buy binance-futures` crossed for **`899.71 s / 900 s` (`+468.2 bps` gross / `+458.2 bps` net)**; `sell bybit / buy binance` crossed **`899.82 s` (`+403.6 bps`)**. Cross-checked with `markets.json`: `Gate/Bybit/KuCoin` pay **`-45.9` to `-47.4 bps/HOUR` (`-367` to `-379 bps/8h`)** while `Binance/Bitget` pay only **`-18.8` to `-20.4 bps/HOUR` (`-150` to `-164 bps/8h`)**. | The `+400–468 bps` price spread is the **market-clearing NPV of `~15 hours` of `-27 bps/hr` funding differential**. Shorting Gate / buying Binance bleeds `-27 bps/hr` negative carry! | **`REFUTED`** (as spot-arb mirage; invert into `H-005` funding/clamp trade!) |
| **6. "`Paradex` `5,847` BTC sharp moves (`29 bps`) & `485 bps` DOGE / `394 bps` SUI / `160 bps` ZEC jumps"** | Nanosecond zoom `moment1_paradex_doge_485bp` (`1796825589.855s`): Paradex BBO dropped to `0.04461 / 0.04987` (**`1,113.5 bps` spread**) and returned in `<1 ms` (`+0.0 ms`) to `0.04919 x 326 DOGE ($16) / 0.04987 x 321` (`137.3 bps` spread) while Binance sat flat at `0.04951 / 0.04952`. | Sole-MM cancel-replace quote-pull vacuum (`$16` top-of-book depth). Any mid-price momentum or anomaly trigger on Paradex is poisoned unless filtered by `spread_bps < max_spread` and depth. | **`REFUTED`** (as directional move / mid-price signal) |
| **7. "`Gate.io` `futures.trades` feed in real-time CVD / fair-value models"** | `mm profile`: `GateFutures` p95 `8,992.6 ms`, p99 `18,387.8 ms` in `tokyo_alts_15m` (`99.8 ms / 1,224.7 ms` in `finalized_20seg`). Zoom `zec_gate_19s_lag` (`1796820586.922s`): `gate-futures trade` arrived **`19,383–19,390 ms` late** (`px=787.91–788.00`), followed `81 ms` later by `gate-futures bbo` at **`4.0 ms` skew** (`788.30/788.37`, `+40 bps` higher!). At `14:21 UTC` vol burst, Gate trades simultaneously lagged `3.51–3.84 s` across BTC, SOL, DOGE, SUI. | Un-gated Gate trades inject 3.5–19.4 s stale ghost prints into CVD/fair-value models. Must enforce `exch_to_wire < 100 ms` filter on Gate trades (Gate BBO remains fast and clean!). | **`REFUTED`** (un-gated Gate `trades` feed) |
| **8. "`markets.json` ticker collisions, pre-IPO units & coarse-tick wide spreads"** | `26` markets had `|leader_basis| > 500 bps`: `OPENAI` (`Deribit +88,812 bps`, `Lighter +9,206`, `OKX -8,988`: incompatible pre-IPO valuation units), `BB` (`-9,993 bps`: BounceBit vs BlackBerry), `ON` (`-9,988 bps`: crypto vs ON Semi). Plus `KuCoin FARTCOIN/ZK/EIGEN/MOVR` & `Gate ZRO` show `30–45 bps` spreads that are purely **`2.0` coarse ticks** (`15–22 bps/tick`) — impossible to quote inside! | Naïve basis or wide-spread scanners get tricked into dead-queue 1-tick books or cross-asset ticker collisions. Filter strictly: `|basis| <= 400 bps`, `spread_ticks >= 8`, `tick_bps <= 3.0`. | **`REFUTED`** (filter hard in all scanners) |

---

## 3. Top Findings & Candidate Uncompetitive Pockets

### Pocket 1: Zero-Fee `Lighter` (`0/0 bps`) Fair-Value-Skewed Maker + Instant Adverse Cancel & Tail-Gated Shock Taker (`H-008` + Tail `H-001`/`H-002`)

- **Venue & Pairs:** `Lighter` (`BTC`, `ETH`, `SOL`, `DOGE`, `SUI`, `XRP`, `ZEC`, `TRUMP`, `ADA`, `WLD`, plus long-tail alts & RWA perps like `US100`, `NVDA`, `XAU`, `NET`, `SPCX`, `SOXL` from `markets.json`).
- **AU Eligibility:** `TRADABLE_AU_PERMISSIONLESS` `[ASSUMPTION — wallet-based ZK CLOB-DEX; verify no AU geo-block on Lighter frontend/API in Wave 2]`.
- **Optimal Colocation:** **Tokyo `ap-northeast-1a` (`apne1-az4`)** — already live (`1.88 ms` TCP, `14.36 ms` WS upgrade, `14.8–15.7 ms` `exch->wire` p50, right beside Binance `1.6 ms` & Bybit `6.1 ms`). Cost: existing `c7a.xlarge` (`$188.6/mo` On-Demand, zero lock-in).
- **Economic Mechanism & Why Wintermute/HRT Skip Small Pockets:**
  - `Lighter` Standard accounts pay **`0 bps` maker / `0 bps` taker** `[ASSUMPTION — subject to sendtx quota]`, eliminating the `4–10 bps` Tier-0 CEX fee wall that wiped out `Gate` and `Backpack`.
  - `[MEASURED]` Across 10/14 symbols, `Lighter` lags Tokyo CEX leaders by **`100 ms` peak grid lag** (`mean_follow_ms = 146 ms` DOGE, `202 ms` SOL, `218 ms` ZEC) with strong impulse pass-through (`Imp10 = 5.34 bps` ZEC, `4.38 bps` TRUMP, `3.66 bps` ADA, `3.05 bps` SUI).
  - `[MEASURED]` Nanosecond tape `doge_lighter_overshoot` directly proves the causal chain: `Bybit` aggressive buy sweep (`+4.2 ms`) -> `Bybit` BBO up (`+10.6 ms`) -> `Lighter` L2 bid ladder reprices **`+37.1 ms` later (`+41.3 ms`)**.
  - `[MEASURED]` During the `14:21 UTC` volatility burst (`1796826057–1796826077`), `Lighter` lagged Bybit/OKX/KuCoin/Backpack by **`+15.38 bps` gross (`+9.88 bps` net, `703 ms` uncrossed on DOGE)** and **`+25.90 bps` gross (`+20.90 bps` net, `20.4 s` uncrossed on SOL)**. Separate `DOGE` zoom (`1796825511.734s`) caught a **`+20.9 bps` -> `-17.5 bps` single-venue Lighter overshoot snapping back in `49.4 ms`** (`H-002`).
  - `[MEASURED]` In `mm signal-mine` (zero-lookahead Train/Val/Test + embargo):
    - **`lighter / ZEC-USDT`** (250 ms, `Test N=691`, spread `1.707 bps`): `basis_demeaned_binance_futures` OOS IC = **`+0.4554` (`NW_t = +8.37`)**; `ridge (k=73)` OOS IC = `+0.3067` (`NW_t = +4.56`, `Gross = +0.253 bps [pnl_t = +6.04]`, **`MkrUB = +0.253 bps`**).
    - **`lighter / SOL-USDT`** (1000 ms, `Test N=756`, spread `0.609 bps`): `ridge (k=76, l=5)` OOS IC = **`+0.3387` (`NW_t = +9.33`, `Hit% = 60.1%`, `Lift = +0.1384`)**, **`MkrUB = +0.249 bps`** (vs `TkrNet = -0.360 bps`).
    - **`lighter / DOGE-USDT`** (1000 ms, `Test N=756`, spread `3.656 bps`): `ridge (k=76, l=2)` OOS IC = **`+0.3241` (`NW_t = +9.50`, `Hit% = 65.9%`)**, **`MkrUB = +0.410 bps`** (vs `TkrNet = -3.246 bps`).
  - **Capacity moat:** `Lighter` `sendtx` quota + small alt top-of-book depth (`$500–$1,500` on ZEC BBO in `zec_lighter_mexc`, `$14–$63/day` estimated 1% maker cap on individual mid-caps in `markets.json`) is too small for institutional HFT desks, but ideal for `$500–$5,000` capital across 15–30 symbols.
- **Traps & Unknowns:**
  - `Lighter` suffered **`20` stalls (`>= 1s`) in `28.6 min`** in `finalized_20seg` (`62` stalls on `ZEC` in `15 min`, max gap `9.9 s`) — requires strict staleness kill-switch!
  - Unmeasured live authenticated `sendtx` RTT, `sendtx` rate/quota budget, and actual fill rate vs cancel-race toxicity (`A-002`).
  - Notice `greedy_orthogonal` overfit on short `Val=270–274` splits (`SOL`/`DOGE`), whereas L2 `ridge` generalized cleanly — always prefer L2 Ridge over greedy selection on short windows.
- **Wave 2 Verification & Kill Criteria:**
  1. Record `>= 72h` continuous multi-symbol Lighter + Tokyo leaders (`15–20` mid-cap alts including `ZEC, TRUMP, DOGE, SUI, NET, SPCX, SOXL`).
  2. Run `mm replay` with **tail-gated taker** (`|y_hat| >= 2.0 * spread_bps` + multi-leader agreement) AND **quota-aware wide-deadband maker + instant adverse cancel** (`H-008`), calibrating with a 1-hour `$50`-size live canary (`$30` hard loss cap, explicit Eriks sign-off) to measure real `sendtx` RTT and cancel-race toxicity.
  3. **Kill criterion:** If 7-day OOS forward-clock net markout (including measured `sendtx` RTT + quota cap + realistic FIFO queue) has 95% CI lower bound `<= 0 bps`, or live canary 30s markout trails replay by `> 2 bps`, **REFUTE**.

---

### Pocket 2: Dynamic-Interval (1h/2h/4h/8h) & Funding-Cap Clamp Carry / Settlement-Drift (`H-005` + `H-003`)

- **Venues & Pairs (`[MEASURED]` from `markets.json` across `8,216` markets):**
  - **`117` clean coins (`vol >= $500k`) had asynchronous funding intervals across venues at the exact same timestamp!**
  - **Top 1h-DEX (`Hyperliquid`) vs CEX spreads:**
    - `FET`: **`Hyperliquid (1h) = -121.48 bps/8h`** (`$5.87M` vol) vs **`Bybit (4h) = -19.92 bps/8h`** (`$2.85M`), `Bitget (8h) = -21.15`, `Binance (8h) = -25.73`, `OKX (4h) = -54.40` -> **`101.6 bps/8h` (`1,112% APR`)** carry spread!
    - `ZETA`: **`Hyperliquid (1h) = -382.11 bps/8h`** (`$5.32M`) & **`Gate (1h) = -379.22`** (`$68.8M`) vs **`Bitget (1h) = -150.32`** (`$131.5M`) & **`Binance (1h) = -163.55`** (`$1.03B`) -> **`228.9–231.8 bps/8h` (`2,538% APR`)** funding-cap clamp split!
    - `APE`: `Hyperliquid (1h) = -16.23` (`$2.04M`) vs `Deribit (8h) = -50.0` (`$0.61M`, clamped!) -> **`33.8 bps/8h` (`370% APR`)**.
    - `RUNE`: `Hyperliquid (1h) = -5.39` vs `Bybit (8h) = -25.99` -> **`20.6 bps/8h` (`226% APR`)**.
    - `MEME`: `Hyperliquid (1h) = -16.49` vs `Gate (1h) = +1.00` -> **`17.5 bps/8h` (`192% APR`)**.
    - `WLFI`: `Hyperliquid (1h) = -6.70` vs `Binance (4h) = -21.2` -> **`14.5 bps/8h` (`159% APR`)**.
  - **Top CEX-vs-CEX Clamp & Interval Splits (`vol >= $1M`):**
    - `IOTX`: **`Gate (8h) clamped at -200.0 bps/8h`** (`basis +258.8 bps`, `$2.64M`) vs `KuCoin (8h) = -72.02` (`basis -23.0 bps`, `$1.25M`) & `Bitget (8h) = -109.52` -> **`128.0 bps/8h`** spread!
    - `KAT`: `OKX (2h) = -376.08` (`$47.8M`) vs `Bybit (4h) = -289.84` (`$9.4M`) -> **`86.2 bps/8h`** spread!
    - `NMR`: `Gate (4h) = -145.52` vs `Bybit (1h) = -86.56` -> **`59.0 bps/8h`** spread!
    - `TRUST`: `KuCoin (4h) = +46.98` (`basis +59.0 bps`, `$23.9M`) vs `OKX (4h) = +1.00` (`basis -12.6 bps`, `$44.6M`) -> **`46.0 bps/8h`** spread!
    - `EVAA`: `Bitget (4h) = +35.02` vs `Binance (4h) = +3.98` -> **`31.0 bps/8h`** spread!
- **AU Eligibility:** `Hyperliquid` = `TRADABLE_AU_PERMISSIONLESS`; `Gate/Bitget/KuCoin/MEXC/OKX/Bybit` = `TRADABLE_AU_KYC_CHECK` (`[ASSUMPTION]` — verify AU derivatives KYC eligibility per CEX in Squad 1's output before deploying CEX hedge legs; note Binance AU derivatives are `SIGNAL_ONLY`).
- **Optimal Colocation:** Latency-insensitive (`1 min–8h` holding/settlement horizon). Runs on existing Tokyo box (`$0` extra compute).
- **Economic Mechanism & Moat:**
  - During altcoin short squeezes, exchanges dynamically switch funding intervals (`8h -> 4h -> 2h -> 1h`) and enforce **different funding-rate caps** asynchronously. On `ZETA`, Gate/HL paid `-47.8 bps/hr` while Binance/Bitget capped around `-20 bps/hr`, creating a **27 bps/hr** carry wedge AND a **+400 bps basis gap** that collapses violently when funding un-clamps or normalizes!
  - Furthermore, **1h-DEX (`Hyperliquid`, `Lighter`) vs 4h/8h-CEX** creates predictable hourly vs 8h settlement kinks (`H-005`): carry harvesters pile in at `T-10m` before an 8h CEX print (e.g. `-50` to `-200 bps`) and unwind at `T+0s`, creating a `10–40 bps` basis snapback without sub-100ms latency competition.
  - Institutional desks rarely maintain cross-margined inventory on 6+ Tier-2 CEXs + Hyperliquid/Lighter for `$2M–$20M` vol coins (`FET`, `IOTX`, `TRUST`, `NMR`) where capacity is `$10k–$100k` per event.
- **Traps & Unknowns:**
  - **Basis-vs-carry trap (measured on `ZETA`!):** Entering a `+200 bps` funding spread requires paying the upfront basis (`+68` to `+468 bps` on `ZETA`, `+259 bps` on `IOTX`) — if funding normalizes in 3 hours instead of 15 hours, basis convergence wipes out the carry! Must track **historical funding-rate persistence** and **entry basis / hourly carry payback ratio (`basis_bps / carry_bps_per_hr`)**.
  - Missing funding fields for `Lighter/MEXC/BingX/HTX/Kraken/Backpack` in `mm probe markets` + `Hyperliquid` 429-throttled BBOs mean we haven't yet measured real-time Hyperliquid spreads on `FET`/`ZETA`.
- **Wave 2 Verification & Kill Criteria:**
  1. Patch `mm probe markets` to populate funding rates for `Lighter`, `MEXC`, `BingX`, `HTX`, `Kraken`, `Backpack` and throttle-safe Hyperliquid `allMids`/batch BBO.
  2. Record `14` days of `1m` funding + BBO + mark/index across `>= 30` settlement windows (`00:00/08:00/16:00 UTC` + hourly marks) on top-20 extreme-funding alts (`|f8| >= 25 bps`).
  3. **Kill criterion:** If net PnL (funding collected + basis P&L - `2×` actual Tier-0 fees - slippage) across `>= 30` coin-settlement events has 95% CI lower bound `<= 0 bps` or fails to beat `2×` round-trip fees, **REFUTE**.

---

### Pocket 3: Multi-Tick Genuine Wide-Spread Long-Tail Perp Quoting (`KuCoin`, `HTX`, `Bitget`, `Gate`, `Paradex`)

- **Venues & Pairs (`[MEASURED]` from `markets.json`, strictly filtered to `tick_bps <= 3.0`, `spread >= 8 bps`, `vol >= $1M` to exclude coarse-tick traps!):**
  - `KucoinFutures`: `ARC` (`43.15 bp`, `123` ticks, `ldr=6.98 bp`, `$7.2M` vol, **`+19.58 bp` net half-spread**), `TRADOOR` (`45.97 bp`, `29` ticks, `$7.9M`, `+20.98 bp`), `ICNT` (`35.42 bp`, `103` ticks, `$7.4M`, `+15.71 bp`), `ZETA` (`30.89 bp`, `11` ticks, `$23.5M`, `+13.45 bp`), `TRUST` (`25.67 bp`, `21` ticks, `$23.9M`, `+10.83 bp`), `NIGHT` (`26.11 bp`, `1,163` ticks, `$10.3M`, `+11.05 bp`), `WET` (`53.91 bp`, `19` ticks, `$1.9M`, `+24.95 bp`).
  - `HtxLinear`: `BTW` (`45.72 bp`, `8,805` ticks, `ldr=0.52 bp`, `$2.5M` vol, `+20.86 bp` net half-spread).
  - `KrakenFutures`: `RIVER` (`33.50 bp`, `22` ticks, `ldr=1.53 bp`, `$5.6M`, `+14.75 bp`).
  - `BitgetFutures`: `CP` (`30.36 bp`, `13` ticks, `$1.8M`, `+13.18 bp`).
  - `Paradex` (`0/0 bps` retail `[ASSUMPTION]`): `DOGE` (`137.3 bp` live baseline spread in `moment1` zoom), `ZEC`, `SUI` — **ONLY if live taker trade prints exist** (low volume `$2.5M` BTC in `markets.json` is a major warning flag!).
- **AU Eligibility:** `Paradex` = `TRADABLE_AU_PERMISSIONLESS`; `KuCoin / HTX / Bitget / Kraken` = `TRADABLE_AU_KYC_CHECK` (`[ASSUMPTION]` — verify AU derivatives access).
- **Optimal Colocation:** Tokyo `ap-northeast-1a` for `KuCoin` (`3.15 ms` wire lag!), `HTX` (`5.11 ms`), `Bitget` (`6.30 ms`), `Paradex` (`37.0 ms` / `3.6 ms` REST); London `eu-west-2` if trading `KrakenFutures`.
- **Economic Mechanism & Moat:** Unlike `2-tick` coarse-tick books (`FARTCOIN`, `ZK`), a `20–1,163`-tick wide book (`ARC`, `ICNT`, `NIGHT`, `TRUST`, `ZETA`) lets a passive quoter **penny-jump 1 tick inside the BBO** guided by tight `1–7 bps` Binance/Bybit/OKX fair value, harvesting `+10` to `+20 bps` net half-spread per side (clearing `2.0 bps` Tier-0 maker fees by `5–10×`!) with `$25–$316/day` per-symbol capacity — far below institutional market makers' engineering threshold.
- **Traps & Unknowns:**
  - Single-snapshot spread can reflect momentary book thinning or **wash volume** (especially on `HTX`/`KuCoin` long-tail alts!). Need real trade-print intensity, depth at `$500/$2k/$5k`, and 30s adverse-selection markout on actual fills.
- **Wave 2 Verification & Kill Criteria:**
  1. Record `48h` continuous L2 + trades on top 10 multi-tick wide-spread candidates (`ARC, TRADOOR, ICNT, NIGHT, TRUST, ZETA` on KuCoin + `BTW` on HTX + `DOGE/SUI` on Paradex) alongside Binance/Bybit/OKX leaders.
  2. Measure: (a) true taker print count/hr (`>= 20` prints/hr required to rule out zombie/wash books), (b) spread persistence (% of time `>= 15 bps`), and (c) shadow maker 30s markout net of Tier-0 fees.
  3. **Kill criterion:** If real taker prints `< 10/hr`, or shadow 30s net markout `<= +2 bps` across `N >= 150` simulated fills, **REFUTE**.

---

### Pocket 4: Cross-Venue Volatility / Wire-Lag Regime Shield (`H-009`) + Adaptive Slow-Shard WS Churn (`M-011`)

- **Venues & Scope:** Engine-wide infrastructure edge across all 17 venues.
- **AU Eligibility:** `N/A` (signal/infra overlay; applies to all AU-tradable venues).
- **Optimal Colocation:** Tokyo `ap-northeast-1a` (`apne1-az4`).
- **`[MEASURED]` Evidence:**
  - **Live Regime-Shield Proof (`14:21 UTC` shock in `finalized_20seg`):** Within a single 25-second window (`1796826057–1796826082`), `GateFutures` `trade` lag spiked simultaneously to `3,505–3,840 ms` across ALL 4 monitored symbols (`BTC 3,804 ms`, `SOL 3,840 ms`, `DOGE 3,505 ms`, `SUI 3,679 ms`) at the **exact moment** `Lighter` crossed OKX/Bybit/KuCoin by `+15.4` to `+25.9 bps`! Monitoring per-venue `exch->wire` p95 + cross-venue demeaned mid IQR detects stressed regimes in real time so passive MM quotes immediately widen/pull while tail-shock takers arm.
  - **Live 2-Conn LB Shard Lottery Across 17 Venues (`mm profile`):** Even with just 2 static connections, backend shard skew was extreme across almost every venue: `Paradex` **`96.2% / 3.8%`**, `Deribit` **`92.5% / 7.5%`**, `Bybit` **`92.4% / 7.6%`**, `Kraken` **`89.5% / 10.5%`**, `Hyperliquid` **`85.5% / 14.5%`**, `Coinbase` **`78.8% / 21.2%`**, `Backpack` **`78.1% / 21.9%`**, `OKX` **`76.3% / 23.7%`**, `BinanceFutures` **`68.1% / 31.9%`**. Periodically churning the losing socket (while pinning the proven winner) upgrades every venue's lead feed for `$0` extra compute.
- **Wave 2 Verification & Kill Criteria:**
  - On `>= 7` days of recorded volatility spikes, verify whether pausing/widening passive quotes when `IQR > 3σ` or `leader/gate wire-lag > 5x baseline` cuts worst-5% markout losses by `>= 25%`. Kill if tail reduction `< 15%`.

---

### Pocket 5: Regional Colocation & Long-Tail Laggard Pockets (`BingX` Singapore, `MEXC` Tokyo-Lag, `Kraken/Deribit` London)

- **Venues & Pairs:** `BingxSwap` (consistently **`200–2,000 ms` lag**, `Score -0.62` to `-0.84`, `HY -0.66` to `-0.83` across ALL 14 symbols; Singapore origin `78 ms` RTT from Tokyo) and `MexcFutures` (consistently **`100–200 ms` lag**, `p95 wire lag 1.22–1.26 s`, `195` net-positive ZEC crosses vs Lighter, `105` on BTC, `62` on SUI).
- **AU Eligibility:** `TRADABLE_AU_KYC_CHECK` (`[ASSUMPTION]` — confirm AU derivatives KYC & anti-bot/account-ban risk on MEXC/BingX in Squad 1).
- **Optimal Colocation:**
  - `BingX` -> **Singapore (`ap-southeast-1`, e.g., AWS `c7a.large` ~$95/mo OD or Vultr/Equinix SG)**, NOT Tokyo! Notice `BingX` lags `500–2000 ms` on alts (`SOL/ZEC/XRP/DOGE/SUI/FET/ADA/WLD/APE`) — far MORE than the `36 ms` Tokyo->SG one-way fiber floor, proving genuine quoting/matching lag on top of network transit!
  - `KrakenFutures` / `Deribit` -> **London (`eu-west-2` / LD4)** if ever targeted.
- **Traps & Unknowns (`[MEASURED]`):**
  - On `MexcFutures`, `zec_lighter_mexc` zoomed tape confirmed a genuine `+4.72 bps` live fresh-timestamp cross (`17 ms` Lighter vs `14 ms` MEXC), **BUT** `MEXC` missed `40/60` SOL and `39/52` DOGE sharp moves (`0` followed) and exhibits `1.2–2.0 s` p95/p99 wire lag + infrequent L2 snapshots (~2s idle cadence) — meaning many `25–28 bps` MEXC crosses are stale-snapshot illusions (`close_reason=quote_stale`)!
  - Both MEXC and BingX carry known retail CEX risk-control / API-latency / wash-volume risks `[ASSUMPTION]`.
- **Wave 2 Verification & Kill Criteria:**
  - Probe `BingX` directly from a `$0.13/hr` On-Demand Singapore (`ap-southeast-1`) spot/OD test for 1 hour (or cross-check Squad 2's SG probe) to separate true matching-engine lag from Tokyo->SG fiber, and measure live MEXC/BingX order-ack RTT & slippage. Kill if true local-region lag `< 50 ms` or taker fee + spread exceeds `p95` impulse.

---

## 4. Empirical Scorecard: `H-001` through `H-010` on First Live Tokyo Data

| ID | Hypothesis | First Tokyo Data Verdict | Key `[MEASURED]` Evidence | Required Next Action |
|---|---|---|---|---|
| **H-001** | Cross-Venue Leader-Impulse Follow (200 ms–3 s) | **REFINED / ALIVE ON ZERO-FEE + TAIL-ONLY** | **Dead** on Tier-0 Tokyo CEXs (`0 ms` lag, `MkrUB -3.1` to `-3.8 bps`) and unconditional taker (`TkrNet -0.36` to `-3.25 bps`). **Alive** on `Lighter` (`0/0 bps`, `100 ms` lag, `+37 ms` Bybit-trade causal lag, `+15–26 bps` `14:21 UTC` shock cross, OOS IC `+0.32–0.46`) & `BingX` (SG `200–2000 ms` lag). | Test tail-gated (`\|y_hat\| >= 2*spread`) on `Lighter` (72h+) & `BingX` from SG. |
| **H-002** | Single-Venue Overshoot & Momentum Fade (500 ms–30 s) | **ALIVE (LIGHTER); TRAP ON PARADEX** | Real `DOGE` Lighter `+20.9 bp -> -17.5 bp` snapback in `49.4 ms` (`1796825511.734s`). Paradex `160–485 bp` jumps are **untradable quote-pull vacuums** (`$16` BBO), NOT overshoots! | Add strict `spread_bps` + `trade_print` gate; test Lighter/Hyperliquid alt overshoots on 72h+ tape. |
| **H-003** | Cross-Venue Basis Mean Reversion (30 s–15 min) | **ALIVE — MUST BE FUNDING-ADJUSTED** | `ZETA` (`+468 bp`), `IOTX` (`+259 bp`), `TRUST` (`+59 bp`), `FET` (`57–101 bp`) show massive live basis — **but `ZETA` proved unadjusted basis can be funding-priced negative carry!** | Only fade **funding-adjusted** basis (`basis_z` orthogonal to `funding_diff`) on multi-day data. |
| **H-004** | Post-Liquidation Cascade Reversal (5 s–5 min) | **UNTESTED (NEEDS VOLATILE MULTI-DAY DATA)** | `15–28 min` quiet afternoon slices had 1 minor `14:21 UTC` burst (`15–26 bps`) — insufficient liquidation cascades to evaluate. | Capture `7–14` days including US-session / macro vol events with Lighter `liquidation_trades` tagged. |
| **H-005** | Pre/Post-Funding Settlement Drift (1h DEX vs 8h CEX) | **STRONGEST STRUCTURAL CANDIDATE (`ALIVE`)** | **`117` interval-mismatch coins (`vol >= $500k`)** measured live! `FET` `HL(1h) -121.5` vs `Bybit(4h) -19.9` (`101.6 bps/8h`); `ZETA` `229–232 bps/8h` clamp split; `IOTX` `Gate -200` clamp vs `KuCoin -72`. | Fix `mm probe markets` missing funding on 6 venues + record `>= 30` hourly/8h settlements. |
| **H-006** | Spot-vs-Perp & Coinbase US-Session Flow | **PARTIALLY ALIVE (BINANCE SPOT YES; COINBASE UNTESTED US HRS)** | `ret_binance_spot_100ms` had **`+0.4539` OOS IC** at `250 ms` on `lighter/SOL` and `+0.3329` on `lighter/ZEC`! `CoinbaseSpot` showed weak Tokyo IC (`-0.05` to `+0.08`) due to `83 ms` US fiber + non-US-peak window (`12:42–14:24 UTC`). | Re-test `CoinbaseSpot` specifically during `13:30–21:00 UTC` US ETF/TWAP hours with 10–60 s horizons. |
| **H-007** | Multi-Venue Trade-Burst & OFI Predictor (200 ms–5 s) | **ALIVE AS STACKED FAIR-VALUE / SKEW** | `mm signal-mine` L2 Ridge stacks hit **`+0.31` to `+0.34` OOS IC (`NW_t = +4.6` to `+9.9`)** with positive lift (`+0.019` to `+0.138`) on 4/5 pairs (`obi_l1`, `tfi_2s`, `basis_demeaned_*`, `ret_*_100ms`). **Not viable standalone taker; high-value maker fair-value / skew.** | Deploy L2 Ridge stack (not greedy!) as fair-value predictor inside `H-008` maker & tail-gated `H-001`. |
| **H-008** | Passive Wide-Deadband MM + Instant Cancel on Zero-Fee Venues | **#1 LIVE MICROSTRUCTURE CANDIDATE (`ALIVE`)** | `Lighter` `MkrUB` is **strictly positive (`+0.25` to `+0.41 bps`) BEFORE half-spread capture (`+0.30` to `+1.83 bps`)** at `0` maker fee, backed by `+0.32–0.46` OOS IC & `+37 ms` leader warning before Lighter reprices! Also extends to multi-tick wide CEX books (`KuCoin ARC/ICNT/NIGHT/ZETA`). | Build quota-aware `H-008` replay on 72h+ Lighter tape + calibrate `sendtx` RTT via `$30`-capped canary. |
| **H-009** | Cross-Venue Dispersion / Wire-Lag Regime Filter | **ALIVE (DIRECTLY OBSERVED AT 14:21 UTC)** | `GateFutures` trade lag jumped `500x` (`7.8 ms -> 3.84 s`) simultaneously across BTC/SOL/DOGE/SUI right as `Lighter` crossed leaders by `+15–26 bps`. | Wire `exch->wire` spike + cross-venue IQR detector directly into engine risk/quote-width overlay. |
| **H-010** | Altcoin Index / BTC-Beta Lagging-Basket Stat-Arb (10 s–15 min) | **UNTESTED (NEEDS MULTI-DAY BAR DATA)** | `15–28 min` span too short (`30s+` horizons excluded by embargo/sample floor). | Pull `30+` days `1s–1m` historical bars across `30–50` alts for walk-forward beta-laggard test. |

---

## 5. Proposed New Sub-Categories for `knowledge/idea_tree.yaml`

1. **`funding_and_basis.dynamic_interval_and_clamp_splits`**: Specifically mines real-time cross-venue divergence when CEXs asynchronously switch funding intervals (`8h -> 4h -> 2h -> 1h`) or hit asymmetric funding caps (`ZETA` `-47` vs `-20 bps/hr`, `IOTX` `-200` clamp, `FET` `1h HL` vs `4h Bybit`), tracking both carry rate and `basis_bps / hourly_carry` payback duration.
2. **`lead_lag_microstructure.trade_through_to_zero_fee_dex`**: Exploits the empirically measured causal chain (`leader aggressive trade sweep -> +6 ms leader BBO -> +37 to +200 ms Lighter L2 repricing`) strictly for **tail-gated event taking** (`|y_hat| >= 2× spread`) and **pre-emptive maker cancel** on `0/0 bps` venues (`Lighter`, `Paradex`, plus Tokyo-colo `Aevo`/`Ethereal`/`Extended`/`Pacifica`).
3. **`lead_lag_microstructure.multitick_wide_spread_alt_mm`**: Explicitly separates **genuine multi-tick wide spreads** (`tick_bps <= 3.0`, `spread_ticks >= 10`, e.g., `KuCoin ARC/ICNT/NIGHT/TRUST/ZETA`, `HTX BTW`) from **coarse-tick illusions** (`2 ticks × 17 bps`) and audits real taker print volume vs wash volume.
4. **`tooling_and_sim_realism.feed_hygiene_and_bloat_guards`**: Concrete engineering hygiene uncovered in live Tokyo tapes: (a) enforce `exch_to_wire < 100 ms` filter on `Gate.io` `futures.trades` (preventing 19.4 s ghost prints), (b) filter `Paradex` MM quote-pull vacuums (`spread_bps` guard), (c) fix `Backpack` partial-symbol subscribe failure (`2` events on alt list), (d) prune `KrakenFutures` L2 bloat (`34%` of disk), and (e) populate missing funding rates (`6` venues) + throttle-safe `Hyperliquid` BBO in `mm probe markets`.
5. **`exec_asymmetries.singapore_bingx_and_non_tokyo_laggards`**: Dedicated non-Tokyo colocation branch testing `BingX` (`200–2,000 ms` lag from Tokyo, `78 ms` SG RTT) from an On-Demand Singapore (`ap-southeast-1`) vantage and `Kraken/Deribit` from London (`eu-west-2` / LD4) to separate fiber lag from true matching-engine lag.

---

## 6. Raw Data & Script Inventory

### Reusable Scripts (`/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/cex/scripts/squad3/`)
- [ssm_run.py](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/cex/scripts/squad3/ssm_run.py) (`3.2 KB`): Bounded read-only EC2 SSM runner with `--gzip-b64` transport to bypass the 24 KB SSM stdout truncation limit.
- [analyze_markets_dislocations.py](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/cex/scripts/squad3/analyze_markets_dislocations.py) (`23 KB`): Mines clean vs trap markets, basis outliers, funding-cap clamps, wide-spread vs tight-leader pockets, and zero-fee DEX opportunities from `markets.json`.
- [analyze_dex_cex_funding.py](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/cex/scripts/squad3/analyze_dex_cex_funding.py) (`8.6 KB`): Mines 1h-DEX (`Hyperliquid`/`dYdX`/`Paradex`) vs CEX funding spreads, dynamic-interval mismatch census (`117` coins), DEX scanner coverage audit, and cross-venue spotlight matrices.

### Compact Raw Evidence (`/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/cex/raw/squad3/` — all `<110 KB`)
- [inspect_tokyo_alts_15m.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/cex/raw/squad3/inspect_tokyo_alts_15m.json) (`1.4 KB`): Archive inventory of `tokyo_alts_15m_20261209T124216Z`.
- [inspect_finalized_and_eval.txt](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/cex/raw/squad3/inspect_finalized_and_eval.txt) (`2.5 KB`): Exact 20-segment `finalized` slice (`_000015`..`_000034`) + `tokyo_eval` inventories.
- [profile_tokyo_alts_15m.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/cex/raw/squad3/profile_tokyo_alts_15m.json) (`43 KB`) & [profile_finalized_20seg.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/cex/raw/squad3/profile_finalized_20seg.json) (`43 KB`): Full per-venue stage latency, `exch->wire` percentiles, clock skew, stalls, and 2-conn winner splits.
- [lead_lag_alts_A.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/cex/raw/squad3/lead_lag_alts_A.json) (`44 KB`), [lead_lag_alts_B.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/cex/raw/squad3/lead_lag_alts_B.json) (`41 KB`), [lead_lag_finalized_20seg.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/cex/raw/squad3/lead_lag_finalized_20seg.json) (`62 KB`): Cross-venue leaderboards and directed leader->target lead-lag metrics across 14 symbols.
- [zoom_anomalies_zec_zeta.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/cex/raw/squad3/zoom_anomalies_zec_zeta.json) (`83 KB`) & [zoom_anomalies_finalized_20seg.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/cex/raw/squad3/zoom_anomalies_finalized_20seg.json) (`58 KB`): Ranked crossed books, latency spikes, stalls, and sharp-move arrival sequences.
- [zoom_5_moments.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/cex/raw/squad3/zoom_5_moments.json) (`76 KB`) & [zoom_focused_t0.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/cex/raw/squad3/zoom_focused_t0.json) (`41 KB`): Nanosecond event tapes for 6 anomalous moments + Paradex-excluded clean sharp-move arrival orderings on `SOL` and `DOGE`.
- [signal_mine_alts_tables.txt](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/cex/raw/squad3/signal_mine_alts_tables.txt) (`22 KB`) & [signal_mine_finalized_tables.txt](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/cex/raw/squad3/signal_mine_finalized_tables.txt) (`40 KB`): Full zero-lookahead OOS IC, Newey-West t-stat, Ridge/greedy stacking lift, and fee-adjusted edge reports for 5 `(venue, symbol)` pairs.
- [markets_structural_alpha.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/cex/raw/squad3/markets_structural_alpha.json) (`107 KB`) & [markets_dex_cex_funding.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/cex/raw/squad3/markets_dex_cex_funding.json) (`55 KB`): 16-venue structural funding, clamp, basis, spread, and trap analytics.
