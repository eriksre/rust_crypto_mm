# Squad 4 Empirical Recon: Hyperliquid HIP-3, On-Chain CLOBs & Long-Tail CEX ↔ DEX Microstructure

> **Epistemic standard (per [`COMMON_CONTEXT.md`](COMMON_CONTEXT.md) & [`knowledge/README.md`](../../knowledge/README.md)):**
> - **`[MEASURED]`** = Directly observed in live read-only public REST API and direct EVM JSON-RPC (`eth_call` / `eth_gasPrice`) captures run in this session (`2026-12-09T11:13Z–11:24Z`, Git SHA `316b49c`, Sydney AU vantage). All raw snapshots are saved under `research/defi/raw/squad4/`.
> - **`[ASSUMPTION]`** = Exchange/protocol fee schedules, Growth Mode discounts, DEEP staking rebates, Lighter tier latency/fees, Kuru `Pps` fee conversion, B20 custody/allowlist rules, and monthly capacity extrapolations until verified on live authenticated fills or fork simulations.
> - **`[REFUTED]`** = Hyper-competitive shark tanks, dead/halted venues, negative-EV fee structures, or ticker/cache traps disproven by live data.
> - **Zero live keys, zero spending, zero order entry.**

---

## Executive Verdict

1. **Hyperliquid HIP-3 is split into two completely different worlds `[MEASURED]`:**
   - **Non-USDC HIP-3 DEXs (`vntl`/USDH, `flx`/USDH, `km`/USDH, `hyna`/USDE, `cash`/USDT0, `abcd`) are dead/halted** (`$0` 24h volume, `$0` OI, stale prices from when BTC was `$76.9k`).
   - **Top-tier `xyz` (USDC) indices, mega-cap equities, metals, and FX (`XYZ100`, `SP500`, `NVDA`, `SILVER`, `GOLD`, `CL`, `EUR`, `JPY`) are already `0.1–0.9 bps` shark tanks.**
   - **HOWEVER, cross-HIP-3-DEX fragmentation across `xyz` ↔ `io` ↔ `para` (28 overlapping USDC-settled tickers, almost all with `growthMode: "enabled"`!) plus long-tail isolated-margin HIP-3 books is a live, verifiable uncompetitive pocket.** We measured `+7.0 bps` **immediately executable taker-taker crosses** (`xyz:NVDA` ↔ `io:NVDA`, `xyz:NBIS` ↔ `io:NBIS`) alongside **+18.5% to +30.2% annualized 24h mean funding spreads** holding the same sign **87.5%–100.0% of the last 24 hours**, and `15–46 bps` spreads on `para`/`io`/long-tail `xyz` books with `0%–43%` 10-second BBO refresh rates. The exact friction moat is **`marginMode = noCross / strictIsolated`** across separate DEX silos + sub-$50k/day top-5 depth ceilings.
2. **Emerging on-chain CLOBs show a sharp maker-density cliff outside majors `[MEASURED]`:**
   - **Lighter (`mainnet.zklighter.elliot.ai`)** drops from **18–27 distinct makers** (`0.33–0.83 bps` spread) on `BTC/ETH/SOL` down to **5–9 distinct makers (`1–3` at BBO)** and **`10.2–17.8 bps` spreads** on active long-tail perps (`AZTEC`, `CASHCAT`, `USELESS`, `ZK`, `CHIP`) and **`4.7–6.9 bps`** on `$2.5M–$4.4M/day` mid-caps (`NET`, `NATGAS`, `XMR`, `STRK`), with `0 bps` standard / `0.40 bps` premium maker fees (`[ASSUMPTION]`).
   - **Kuru (Monad)** has `$3.75M/day` combined volume across 10 markets with **`27.6 bps` spread on `MONUSDC` (`$572k` vol)**, **`7.9–10.6 bps` spreads even on `WETHUSDC`/`CBBTCUSDC`**, and persistent **`+22.6 bps` premium on `ANTXUSDC`** / **`-10.8 bps` discount on `NVDAXUSDC`** vs CEX references.
   - **Sui DeepBook v3** shows **`6.8–17.7 bps` spreads** and slow `33–50%` 10s BBO refresh on `$137k–$1.02M/day` pools (`SUI_USDC`, `DEEP_USDC`, `WAL_USDC`, `DEEP_SUI`, `HBTC_USDC`), plus a frozen `LZWBTC_USDC` quote sitting `+5.4` to `+11.3 bps` above `XBTC_USDC` across all 7 snapshots.
   - **Drift / Velocity (`dlob.velocity.exchange`)** post-rebuild has only 5 perp markets (`SOL`, `BTC`, `ETH`, `HYPE`, `ZEC`), and **`100.0%` of top-5 depth across all 5 markets is `vamm` (`$0` resting DLOB makers)**.
3. **Naive CEX ↔ AMM spot arbitrage on standard 25–30 bps mid-cap pools is `[REFUTED]` (negative EV) — EXCEPT on low-fee Base B20 tokenized equities (`1.6–2.5 bps` dynamic fees) and sub-$2k multi-hop Arbitrum pools `[MEASURED]`:**
   - Across 11 Solana/Arbitrum mid-cap pools (`RAY`, `BOME`, `PIPPIN`, `USELESS`, `KMNO`, `ACT`, `PYTH`, `ORCA`, `PENDLE`, `LPT`, `GMX`) and Base `VVV`, raw basis frequently reaches `30–62 bps` and persists 100% across 12s snapshots with measured on-chain catch-up lags of **`36.8–71.9 seconds`**, **yet every single 25–30 bps pool yields `-0.2` to `-192 bps` net EV at `$1k`** once swap fee + exact V3/V2 DEX impact + CEX L2 impact + CEX fee are deducted.
   - By contrast, **Base Aerodrome Slipstream Coinbase B20 tokenized stocks (`NVDAc`, `TSLAc`, `GOOGLc`, `METAc`, `AMZNc`)** have **`1.58–2.47 bps` exact on-chain `fee()`**, **`$24.7M–$101.1M` active virtual V3 depth (`0.1–0.4 bps` impact at `$1k`)**, `$0.002` Base gas, and traded at a **100% persistent `-7.0` to `-9.3 bps` discount vs Binance/io perps** (`+4.1` to `+6.0 bps` net `$1k` entry + `+19%` to `+37.5%` annualized perp funding carry).

---

## 1. Method & Provenance `[MEASURED]`

All captures ran read-only on `2026-12-09` UTC (Git SHA `316b49c`, Sydney AU host, Python 3.15 stdlib, bounded concurrency, explicit timeouts):

| Track | Scope & Endpoints | UTC Window | Snapshots `N` & Cadence | Raw Artifacts |
|---|---|---|---|---|
| **Track 1: Hyperliquid HIP-3 & HyperCore** | `POST https://api.hyperliquid.xyz/info` (`perpDexs`, `spotMeta`, `metaAndAssetCtxs`, `l2Book`, `fundingHistory`) + Binance Futures (`fapi.binance.com`) & Gate Futures (`api.gateio.ws`) refs | `11:13:11Z–11:14:30Z` + `11:18Z–11:21Z` | Full scan of **10 HIP-3 DEXs (344 assets)** + **235 HyperCore perps**; **`N=8`** live L2 snapshots (~10s cadence, 80s) on **50 markets**; 24h hourly `fundingHistory` (`N=24` hrs) + 12 cross-HIP-3 overlap L2+funding checks | [`hl_hip3_catalog.json`](raw/squad4/hl_hip3_catalog.json), [`hl_hip3_snapshots.jsonl`](raw/squad4/hl_hip3_snapshots.jsonl), [`hl_hip3_analysis.json`](raw/squad4/hl_hip3_analysis.json), [`hl_hip3_fee_modes.json`](raw/squad4/hl_hip3_fee_modes.json), [`hl_cross_hip3_pairs.json`](raw/squad4/hl_cross_hip3_pairs.json) |
| **Track 2: Emerging On-Chain CLOBs** | **DeepBook v3** (`deepbook-indexer.mainnet.mystenlabs.com/get_pools`, `/summary`, `/orderbook/{pair}`); **Lighter** (`mainnet.zklighter.elliot.ai/api/v1/orderBookDetails`, `/orderBookOrders`, `/funding-rates`); **Velocity/Drift** (`dlob.velocity.exchange/l2`); **Kuru/Monad** (`api.mainnet.kuru.io/api/v1/markets`, `gateway.mainnet.kuru.io/api/depth`) vs Binance + Gate spot/perp refs | `11:14:53Z–11:15:58Z` | **`N=7`** live snapshots (~10s cadence, 60s) across **55 markets** (14 DeepBook, 26 Lighter, 5 Velocity, 10 Kuru), `0` fetch errors | [`clobs_catalog.json`](raw/squad4/clobs_catalog.json), [`clobs_snapshots.jsonl`](raw/squad4/clobs_snapshots.jsonl), [`clobs_analysis.json`](raw/squad4/clobs_analysis.json) |
| **Track 3A: CEX ↔ DEX (Solana + Arbitrum)** | Gate.io spot L2 (`api.gateio.ws/api/v4/spot/order_book`), Binance & MEXC `bookTicker`, DexScreener batch `/latest/dex/pairs/{chain}/{addrs}` + direct Arbitrum RPC (`arb1.arbitrum.io/rpc` `slot0()`/`getReserves()`/`fee()`) | `11:17:34Z–11:19:39Z` | **`N=10`** live snapshots (~12s cadence, 110s) on **11 matched `$5M–$500M` mcap pairs** (8 Solana, 3 Arbitrum; 3/3 EVM RPC verified) | [`cex_dex_pairs.json`](raw/squad4/cex_dex_pairs.json), [`cex_dex_snapshots.jsonl`](raw/squad4/cex_dex_snapshots.jsonl), [`cex_dex_analysis.json`](raw/squad4/cex_dex_analysis.json) |
| **Track 3B: Direct On-Chain EVM RPC CEX ↔ DEX** | GeckoTerminal pool discovery (`base`, `arbitrum`, `sonic`, `hyperevm`; note `sonic`/`hyperevm` hit HTTP 429 during bulk scan after initial single-page probe) + **direct `eth_call` `slot0()` + `liquidity()` + `fee()`** on `mainnet.base.org`, `arb1.arbitrum.io/rpc`, `rpc.hyperliquid.xyz/evm`, `rpc.soniclabs.com` + Binance/Gate L2 orderbook depth | `11:21:09Z–11:23:39Z` | **`N=8`** live direct-RPC snapshots (~12s cadence, 85s) on **16 verified EVM V3 pools** (10 Base, 6 Arbitrum) + **`N=4`** 5s samples on HyperEVM `WHYPE/USDC` (`0x6c9a...`) | [`cex_dex_evm_pairs.json`](raw/squad4/cex_dex_evm_pairs.json), [`cex_dex_evm_snapshots.jsonl`](raw/squad4/cex_dex_evm_snapshots.jsonl), [`cex_dex_evm_analysis.json`](raw/squad4/cex_dex_evm_analysis.json) |

> **API Gaps / Rate Limits Recorded Explicitly:**
> - `data.api.drift.trade` and `data.api.velocity.exchange` returned `NXDOMAIN`; active public Velocity DLOB is `dlob.velocity.exchange/l2` (5 live perp indices `0..4`; `idx >= 5` returns HTTP `400 invalid marketIndex`).
> - GeckoTerminal enforces tight burst rate limits (HTTP `429` on back-to-back calls); initial 1-page probes for `sonic` and `hyperevm` succeeded at `11:19Z` before Track 3B hit `429` on those two networks, so HyperEVM was verified directly via DexScreener + `rpc.hyperliquid.xyz/evm`.

---

## 2. Shark Tanks, Dead Venues & Traps Ruled Out (`[REFUTED]` / Avoid)

| Venue / Strategy | Status | `[MEASURED]` Live Evidence (`2026-12-09 UTC`) | Why Ruled Out |
|---|---|---|---|
| **HyperCore Majors & Top-Tier HIP-3 `xyz`** (`BTC`, `ETH`, `SOL`, `xyz:XYZ100`, `xyz:SP500`, `xyz:NVDA`, `xyz:SILVER`, `xyz:GOLD`, `xyz:CL`, `xyz:EUR`, `xyz:JPY`) | `REFUTED` (Shark Tank) | `BTC` `0.2 bps` (`$138k` T5); `xyz:SP500` `0.1 bps` (`$53k` T5); `xyz:XYZ100` `0.4 bps` (`$847k` T5); `xyz:NVDA` `0.8 bps` (`$150k` T5); `xyz:SILVER` `0.2 bps` (`$89k` T5); `xyz:CL` `0.1 bps`; `xyz:EUR` `0.9 bps` (`$175k` T5), `N=8` | Already staffed to sub-1 bp by institutional MMs. Zero passive spread room for standalone making. |
| **Non-USDC HIP-3 DEXs** (`vntl`/USDH, `flx`/USDH, `km`/USDH, `hyna`/USDE, `cash`/USDT0, `abcd`) | `REFUTED` (Dead / Halted) | **All 6 DEXs (96 total assets) have `$0` 24h volume, `$0` OI, `midPx = null`**. `hyna:BTC` `prevDayPx = $76,888` vs live BTC `$48,500`. 100% of live HIP-3 volume (`$2.63B/day`, `$3.95B` OI) sits on the 4 USDC DEXs (`xyz`, `io`, `para`, `mkts`). | Liquidity migrated exclusively to USDC-margined DEXs (e.g., Kinetiq moved from `km`/USDH to `mkts`/USDC). |
| **Lighter Majors & Top Equity Perps** (`BTC`, `ETH`, `SOL`, `US100`, `NVDA`, `XAU`, `QQQ`, `SPY`, `HYPE`, `ZEC`) | `REFUTED` (Shark Tank) | `BTC` `0.33 bps` (**27 distinct makers** in top-25 orders); `ETH` `0.62 bps` (**25 makers**); `SOL` `0.83 bps` (**18 makers**); `US100` `1.13 bps` (15 makers); `NVDA` `1.01 bps` (18 makers); `XAU` `0.37 bps` (15 makers), `N=7` | Crowded institutional books despite 0–0.4 bp maker fees; latency/queue-position war. |
| **HyperEVM `WHYPE/USDC 0.05%` (`prjx` `0x6c9a...`)** & HyperEVM mid-caps | `REFUTED` (Fee-Bounded / No Mid-Cap Depth) | Direct `rpc.hyperliquid.xyz/evm` `slot0()` (`N=4`, 5s): basis vs HyperCore `HYPE` mid = **`-3.70, -4.96, -3.81, -3.49 bps`** (strictly inside `5.0 bps` fee). Top 12 HyperEVM pools are 100% `WHYPE`/`UBTC`/`UETH`/`USDC`/`USD₮0` — no liquid `$5M–$500M` mid-caps. | Flagship HyperEVM pool is tightly arbed to the fee boundary; ecosystem has no liquid long-tail AMM tokens. |
| **Naive CEX ↔ AMM Arb on 25–30 bps Mid-Cap Pools** (Solana `RAY`, `BOME`, `PIPPIN`, `USELESS`, `KMNO`, `ACT`, `PYTH`, `ORCA`; Arb `GMX`, `LPT`, `GRT`, `PENDLE`; Base `VVV`) | `REFUTED` (Negative EV after Fees & Impact) | Even where raw basis reached `35–62 bps` with `100%` 12s persistence (`RAY` `61.6 bps`, `PIPPIN` `55.7 bps`, `LPT` `55.3 bps`, `GMX` `47.5 bps`, `BOME` `44.5 bps`, `VVV` `35.5 bps`, `N=8–10`), **every single pool was negative EV at `$1k` maker (`-0.19` to `-192.0 bps` net)** and worse at `$5k` (`-3.6` to `-438.8 bps`). | `25–30 bps` swap fee + AMM price impact (`12–32 bps` at `$1k` on `$150k–$800k` virtual depth) + CEX L2 walk (`14–31 bps` on illiquid Gate/Binance books) + CEX fee (`2–10 bps`) destroys spreadsheet spreads. |
| **Sonic DeFi AMMs** (`USDC.e/WETH`, `USDC.e/wS`) | `REFUTED` (Collapsed Liquidity + Stable Depeg Trap) | Top pool on all of Sonic (`USDC.e/WETH 0.05%`, `0xcfd4...`) has only **`$158.8k` 24h vol and `$7.6k` TVL**; `#1` `wS` pool (`0x3249...`) has `$72.7k` vol / `$119.4k` TVL. `USDC.e` priced **`$0.9954–$0.9986` (`-14` to `-46 bps` off peg)**. | Sub-viable capacity plus bridged-USDC peg risk. |
| **Drift / Velocity (`dlob.velocity.exchange`)** | `WATCHLIST / LOW PRIORITY` | Only 5 active perps (`SOL`, `BTC`, `ETH`, `HYPE`, `ZEC`), **`vamm_share_pct = 100.0%` (`$0` DLOB makers)** across all `N=7` snapshots; spreads `3.94–19.18 bps`, `$246–$250` T1 / `$8.8k–$12.2k` T5. | Zero DLOB competition is intriguing, but complete absence of makers post-rebuild signals negligible organic taker flow; verify daily taker volume & fee schedule before building Solana/Swift infra. |
| **Data & Contract Traps Caught Live** | **CRITICAL GUARDRAILS** | (1) **Ticker collision:** HyperCore `PURR` (`$0.0587`) vs Gate `PURR_USDT` (`$7.2705`, `-9919 bps` fake basis). (2) **Contract multiplier mismatch:** `xyz:ANT` (`$115.52`) & `para:ANTH` (`$115.45`) vs `io:ANTH` (`$2,036.10` — ~17.6× scale!). (3) **DexScreener cache inflation:** `LPT@arbitrum` showed **`84.54 bps` p50 basis on DexScreener vs `51.45 bps` direct on-chain `slot0()`** (`+33 bps` fake cache edge!). (4) **Growth Mode exclusions:** `para:DRV` and `mkts:BVIV` have `growthMode = None` (full `9/3 bps` HIP-3 fees `[ASSUMPTION]`, not `0.9/0.3 bps`!). (5) **Frozen CEX perp:** Gate `XDP_USDT` perp sat frozen at `0.014656` for 85s (`+33 bps` unexecutable mirage vs Base `XDP`). | Always match on-chain token address + verify `oraclePx` scale + read `slot0()` directly + verify `growthMode` on every HIP-3 market. |

---

## 3. Top 4 Candidate Uncompetitive Pockets

### Pocket 1 (Highest Conviction): Cross-HIP-3-DEX Equity / Pre-IPO Basis, Funding & Passive Making (`xyz` ↔ `io` ↔ `para` on Hyperliquid)

- **Protocol / Chain / Endpoints:** Hyperliquid L1 (`https://api.hyperliquid.xyz/info`, `wss://api.hyperliquid.xyz/ws`), USDC-collateralized (`collateralToken = 0`) HIP-3 builder DEXs: **`xyz`** (`deployer 0x8880...0888`, 154 assets, `$2.58B` vol), **`io`** (EntropyIO, 28 assets, `$46.65M` vol), and **`para`** (Paragon, 41 assets, `$3.82M` vol).
- **Economic Mechanism & Friction Moat (Why Wintermute/HRT Skip It):**
  1. **28 identical underlying equities/ETFs/pre-IPO assets trade simultaneously across `xyz`, `io`, and `para` with IDENTICAL spot/equity oracles** (verified to the cent: `xyz:NVDA` & `io:NVDA` oracle `$128.91`; `xyz:NET` & `para:NET` oracle `$362.84`; `xyz:ANT` & `para:ANTH` oracle `$115.47/$115.48`).
  2. **142/154 `xyz`, 22/28 `io`, and 27/41 `para` markets have `growthMode = "enabled"` (`deployerFeeScale = 1.0`) `[MEASURED]`**, cutting all-in Hyperliquid HIP-3 fees by 90% to **`0.90 bps` taker / `0.30 bps` maker** (`[ASSUMPTION]` per Hyperliquid Growth Mode schedule — verify on first live fill!).
  3. **Why big desks leave `7–27 bps` spreads and `18%–30%` funding gaps unclosed:** Most secondary HIP-3 markets enforce **`marginMode = "noCross"` / `"strictIsolated"` (`onlyIsolated = true`) `[MEASURED]`**, and Hyperliquid does NOT cross-margin across separate HIP-3 DEXs! Institutional portfolio-margin desks hate posting siloed isolated USDC collateral per DEX/symbol for pockets capped at `$5k–$70k` top-5 depth.
- **Step-by-Step Execution Flow (Inventory-Neutral, Same-L1, Zero Bridge Risk):**
  - *Strategy 1A (Cross-HIP-3 Basis + Funding Carry):* Monitor real-time `l2Book` + hourly funding across the 28 overlapping pairs. Enter when `exec_basis_bps > 1.8 bps` (taker-taker) or passively quote the wider/thinner leg (`io` or `para`, `0.3 bps` maker) and immediately hedge on `xyz` (`0.9 bps` taker) once filled. Collect net positive funding spread hourly until basis/funding converges, then unwind passively.
  - *Strategy 1B (Passive Making on Thin Growth-Mode HIP-3 Books):* Quote two-sided post-only limits inside `15–36 bps` spreads on `para`/`io`/long-tail `xyz` (`para:NET`, `para:SMCI`, `para:UNITREE`, `io:IONQ`, `xyz:RBLX`, `xyz:SHEIN`, `xyz:DKNG`), dynamically anchored to `xyz` primary book or Binance equity perp mid, hedging net inventory on `xyz` or Binance Futures.

#### `[MEASURED]` Live Cross-HIP-3 Overlap Table (`2026-12-09T11:13Z–11:21Z`, `N=8` snapshots + `N=24` hourly funding)

| Pair (`Leg1` vs `Leg2`) | Growth Mode (`L1/L2`) | Spreads (`L1/L2`, bps) | Top-5 Min Depth (`L1/L2`) | Mid Basis (`L2-L1`, bps) | Instant Taker Cross (`gross / net*`, bps) | 24h Mean Funding Ann. (`L1 / L2`) | Net Funding Spread & 24h Sign Persistence |
|---|---:|---:|---:|---:|---:|---:|---:|
| **`xyz:NVDA` vs `io:NVDA`** | `on / on` | `0.8 / 0.8` | `$270.2k / $70.9k` | **`+7.7`** (`+7.4..+8.5`, `N=8`) | **`+7.0 / +5.2`** | `+18.9% / +37.5%` | **`+18.5%`** (**87.5%** / 21 of 24h) |
| **`xyz:NBIS` vs `io:NBIS`** | `on / on` | `3.0 / 4.8` | `$3.5k / $23.1k` | **`-10.8`** | **`+7.0 / +5.2`** | `+12.1% / -9.4%` | **`+21.5%`** (**100.0%** / 24 of 24h; **paid on BOTH legs!**) |
| **`xyz:MU` vs `io:MU`** | `on / on` | `1.1 / 6.1` | `$16.7k / $4.4k` | **`+5.9`** | **`+2.3 / +0.5`** (`+4.7` mkr/tkr) | `+10.2% / +34.6%` | **`+24.4%`** (**100.0%** / 24 of 24h) |
| **`xyz:ANT` vs `para:ANTH`** | `on / on` | `0.9 / 6.1` | `$185.5k / $13.8k` | **`-5.2`** (`-4.3..-6.9`, `N=8`) | **`+1.7 / -0.1`** (`+4.0` mkr/tkr) | `-10.0% / -40.2%` | **`+30.2%`** (**87.5%** / 21 of 24h) |
| **`xyz:NET` vs `para:NET`** | `on / on` | `1.7 / 27.4` | `$3.0k / $19.1k` | **`+6.5` to `+20.3`** (`N=8` med `+20.3`) | `-8.0` tkr / **`+19.1` mkr/tkr** | `-27.9% / -4.8%` | **`+23.1%`** (**70.8%** / 17 of 24h) |
| **`xyz:SKHX` vs `io:SKHX`** | `on / on` | `0.4 / 5.4` | `$4.7k / $42.4k` | `-1.2` | `-1.7` tkr / `+0.0` mkr | `+1.9% / -24.9%` | **`+26.9%`** (**75.0%** / 18 of 24h) |
| **`xyz:SMH` vs `para:SMH`** | `on / on` | `9.8 / 43.4` | `$13.6k / $7.7k` | **`-19.4`** | `-7.2` tkr / **`+18.2` mkr/tkr** | `+6.9% / -21.1%` | **`+27.9%`** (**70.8%** / 17 of 24h) |
| **`xyz:SMCI` vs `para:SMCI`** | `on / on` | `29.1 / 46.6` | `$16.9k / $49.8k` | `-1.1` | `-36.7` tkr (passive MM only) | `+27.0% / +111.0%` | **`+84.0%`** (45.8% / volatile) |

*\*Net assumes Growth Mode `0.9 bps` taker / `0.3 bps` maker per leg (`[ASSUMPTION]`).*

#### `[MEASURED]` Thinly Staffed Standalone Growth-Mode HIP-3 & Long-Tail HyperCore Books (`N=8` snaps, 80s)

| Market | 24h Vol | Spread p50 | Top-1 / Top-5 Min | 10s BBO Px Refresh Rate | Mid vs Oracle (bps) | 24h Mean Funding | Margin Mode |
|---|---:|---:|---:|---:|---:|---:|---|
| **`para:SMCI`** | `$0.20M` | **`36.5 bps`** | `$5.0k / $39.9k` | `86%` | `+9.9` | `+111.0%` | `noCross` (GM on) |
| **`xyz:RBLX`** | `$0.26M` | **`29.6 bps`** | `$101 / $5.3k` | **`0%`** (frozen 80s!) | `+6.5` | `-62.4%` | `noCross` (GM on) |
| **`para:NET`** | `$0.72M` | **`27.6 bps`** | `$5.0k / $24.3k` | `71%` | `-4.7` | `-4.8%` | `noCross` (GM on) |
| **`para:CRDO`** | `$0.20M` | **`25.6 bps`** | `$50 / $14.0k` | **`14%`** | `-0.6` | `+13.6%` | `noCross` (GM on) |
| **`xyz:SHEIN`** | `$0.23M` | **`20.3 bps`** | `$120 / $601` | **`14%`** | `-40.8` | `-67.5%` | `noCross` (GM on) |
| **`xyz:DKNG`** | `$0.14M` | **`20.1 bps`** | `$1.0k / $6.9k` | `86%` | `+6.6` | `-19.0%` | `noCross` (GM on) |
| **`io:IONQ`** | `$0.89M` | **`19.4 bps`** | `$17 / $7.9k` | `43%` | `+14.9` | `-4.1%` | `noCross` (GM on) |
| **`xyz:RDDT`** | `$0.16M` | **`17.5 bps`** | `$1.0k / $3.5k` | **`0%`** (frozen 80s!) | `-5.4` | `-22.8%` | `noCross` (GM on) |
| **`para:UNITREE`** | `$1.04M` | **`14.9 bps`** | `$1.1k / $8.9k` | **`0%`** (frozen 80s!) | `+15.4` | `-30.2%` | `noCross` (GM on) |
| **`SAGA` (HyperCore)** | `$0.36M` | **`7.9 bps`** | `$258 / $2.3k` | **`0%`** (frozen 80s!) | `+91.8` (`+108` vs Bin) | `+173.2%` | Core (`4.5/1.5 bps`) |

- **Estimated Capacity & Return (`[ASSUMPTION]`):** `$50k–$250k` deployed USDC across 6–10 overlapping isolated pairs at 2–3× effective leverage -> **`$4k–$20k/month`** combined from basis capture + 20–30% annualized funding carry + passive making on `para`/`io`/long-tail `xyz`.
- **Failure Modes & Unknowns:** (1) Isolated liquidation risk if a single stock gaps ±25% on earnings — requires automated margin top-up / rebalancing across isolated legs and max 2–3× effective leverage. (2) Growth Mode is locked for 30 days once enabled, but deployer can adjust `deployerFeeScale` after lock — monitor `metaAndAssetCtxs` daily. (3) Pre-IPO assets (`UNITREE`, `ANT`/`ANTH`, `SHEIN`, `OAI`) carry bespoke oracle/settlement risk; verify oracle feed definitions before holding overnight. (4) Verify exact Growth Mode maker/taker fill fee on a tiny live test trade.
- **What Eriks Needs to Run It:** Single Hyperliquid wallet funded with USDC on Arbitrum/HyperCore + API agent key (no KYC; reuses existing Hyperliquid Rust ingest/execution stack!).

---

### Pocket 2: Lighter Zero-Fee / Low-Competition Long-Tail Perp Making & Cross-Venue Basis (`mainnet.zklighter.elliot.ai`)

- **Protocol / Chain / Endpoints:** Lighter ZK-rollup CLOB (`https://mainnet.zklighter.elliot.ai/api/v1/orderBookDetails`, `/orderBookOrders`, `/funding-rates`, `wss://mainnet.zklighter.elliot.ai/stream`). **217 active perp markets** (out of 255 total) `[MEASURED]`.
- **Economic Mechanism & Friction Moat:**
  - Lighter exposes `owner_account_index` on every resting order, allowing **direct measurement of active maker competition**! Majors have `18–27` distinct makers (`0.33–0.83 bps` spreads), whereas active `$49k–$4.4M/day` long-tail perps drop to **`5–11` distinct makers (`1–3` at BBO)** with **`4.7–17.8 bps` spreads** and persistent `8–37 bps` dislocations vs Binance/Gate!
  - Lighter's tiered model (`[ASSUMPTION]` docs): **Standard** = `0 bps` maker / `0 bps` taker (`0 ms` maker, `300 ms` taker/cancel); **Premium** = `0.40 bps` maker / `2.80 bps` taker (`0 ms` maker AND `0 ms` cancel, `140 ms` taker).
  - **Why big HFTs skip the tail:** ZK-rollup custom native signer FFI (`libs/lighter/` — **already integrated in this repo!**) + tiny `$50k–$4M/day` per-symbol turnover in the tail doesn't justify desk allocation, while **0 ms cancel + 0.40 bps maker** on Premium lets a nimble bot capture `5–8 bps` half-spread inside `10–18 bps` books!

#### `[MEASURED]` Lighter Competition Cliff & Top Non-Major Markets (`2026-12-09T11:14Z–11:16Z`, `N=7` snaps)

| Symbol (`market_id`) | 24h Vol | Spread p50 | Top-1 / Top-5 Min | Distinct Makers (Top-25 / BBO) | Mid vs CEX p50 (max abs) | 10s Px Refresh | Est. Net Half-Spread (`Premium 0.4bp mkr`, `[ASSUMPTION]`) |
|---|---:|---:|---:|---:|---:|---:|---:|
| *Control: `BTC` (1)* | `$1,007M` | `0.33 bps` | `$413 / $1.9k` | **`27 / 2`** | `-1.1 (1.4)` | `100%` | *Shark tank (`-0.2 bps`)* |
| *Control: `ETH` (0)* | `$256M` | `0.62 bps` | `$484 / $20.5k` | **`25 / 3`** | `+0.4 (0.7)` | `100%` | *Shark tank (`-0.1 bps`)* |
| **`AZTEC`** | `$50k` | **`17.76 bps`** | `$285 / $11.7k` | **`5 / 2`** | `0.0 (10.7)` | `100%` | **`+8.5 bps`** |
| **`CASHCAT`** | `$49k` | **`16.45 bps`** | `$14 / $10.1k` | **`5 / 1`** | **`+37.1 (49.6)`** | `83%` | **`+7.8 bps`** (+ basis!) |
| **`USELESS`** | `$49k` | **`14.93 bps`** | `$859 / $6.5k` | **`8 / 2`** | `+1.7 (6.3)` | `100%` | **`+7.1 bps`** |
| **`ZK`** | `$49k` | **`13.34 bps`** | `$587 / $10.8k` | **`6 / 2`** | `+1.7 (3.3)` | `83%` | **`+6.3 bps`** |
| **`CHIP`** | `$49k` | **`10.22 bps`** | `$78 / $49.9k` | **`9 / 3`** | `+2.6 (5.1)` | **`17%`** | **`+4.7 bps`** |
| **`NET`** | `$4.35M` | **`6.90 bps`** | `$378 / $43.0k` | `11 / 2` | `+3.9 (4.3)` | `83%` | **`+3.1 bps`** |
| **`NATGAS`** | `$2.89M` | **`5.72 bps`** | `$671 / $6.4k` | `13 / 2` | **`-70.1 (75.3)`** | `83%` | **`+2.5 bps`** (funding arb!) |
| **`XMR`** | `$3.19M` | **`4.85 bps`** | `$44 / $2.5k` | `19 / 2` | **`+12.3 (20.7)`** | `100%` | **`+2.0 bps`** |
| **`STRK`** | `$2.55M` | **`4.70 bps`** | `$100 / $8.0k` | `18 / 4` | `-8.2 (11.7)` | `100%` | **`+2.0 bps`** |

- **Step-by-Step Execution Flow:** Run passive two-sided maker quoting (Premium account, `0 ms` cancel!) across 15–30 long-tail Lighter perps (`$30k–$5M/day` volume, `<12` makers, `>=6 bps` spread), fair-valued from Binance/Gate/Hyperliquid WS mids (using this repo's existing `crates/ingest/src/venues/lighter.rs` + `crates/execution/`!). Hedge inventory spikes on Hyperliquid/Binance/Gate. Optionally pair a second **Standard** (`0/0` fee) sub-account for slow cross-venue funding/basis arb (e.g., `AZTEC` funding `-17.5 bps/8h` Binance vs `-4.9 bps/8h` Lighter `[MEASURED]`!).
- **Estimated Capacity (`[ASSUMPTION]`):** `$25k–$100k` margin across 20–30 long-tail Lighter symbols -> **`$3k–$12k/month`** (hard-capped by `$50k–$4M/day` market turnover; zero-fee Standard cross-venue basis adds incremental carry).
- **Failure Modes & Traps:** (1) Adverse selection on illiquid meme/micro-cap tokens if Binance/Gate prints lead Lighter — MUST use Premium (`0 ms` cancel), NOT Standard (`300 ms` cancel!), for market making. (2) Verify exact adverse-selection markouts (1s/5s/30s) in shadow mode using `mm markouts` before going live. (3) Check Lighter per-market OI limits and `min_base_amount`/`min_quote_amount`.
- **What Eriks Needs to Run It:** Lighter L1/L2 wallet funded with USDC + API key index (no KYC; Rust signer already in `libs/lighter/`!) + Binance or Hyperliquid hedge account.

---

### Pocket 3: Cross-Rail Tokenized Equity Basis & Carry (Base Aerodrome B20 Spot ↔ Perps) + Monad Kuru CLOB

- **Protocol / Chain / Contracts:**
  - **Base (`mainnet.base.org`, live gas `0.0065 gwei` = `$0.0017`/swap `[MEASURED]`):** Aerodrome Slipstream dynamic-fee V3 pools for Coinbase Reg-S B20 Tokenized Stocks:
    - `NVDAc` (`0xb20000000000000000000078ee7ce2fe4908108c`) / `USDC` pool `0xf668e21993f0acd7ab00bb1cfbaed0df28a3c8ec` (`fee() = 2.18 bps`, `$64.8M` virtual depth)
    - `TSLAc` (`0xb2000000000000000000001e800a7f5189430cd0`) / `USDC` pool `0x7a33000372f3f028f074182ccb9d16cbeefbf920` (`fee() = 2.19 bps`, `$24.7M` virtual depth)
    - `GOOGLc` / `USDC` `0x16c70f04c308...` (`fee() = 2.47 bps`, `$89.1M` virtual depth), `METAc` `0xd072410fa13d...` (`1.85 bps`, `$101.1M`), `AMZNc` `0x532e0f46d1e5...` (`1.58 bps`, `$96.8M`)
  - **Monad Kuru CLOB (`api.mainnet.kuru.io`, `gateway.mainnet.kuru.io`):** `MONUSDC` (`0xc9de998e272d59a19cea3783c8dd44f87a86405d`), `NVDAXUSDC` (`0xf3fb2ec6ffb2a24506769bfaa3ad9b1eeb7d41eb`), `ANTXUSDC` (`0xf2f7aa2d909af0791cb32e1fabae84aa3ffd834a`), `TSLAXUSDC` (`0xf884c7631a7150f28c139a3a9f8b669258b5b285`).
- **Economic Mechanism & Friction Moat:**
  - **Base B20 Cash-and-Carry:** Unlike 30 bps crypto AMMs, Aerodrome Slipstream B20 equity pools have **`1.58–2.47 bps` exact on-chain fees**, massive `$25M–$101M` active V3 virtual depth (`0.1–0.4 bps` impact at `$1k`, `0.5–2.0 bps` at `$5k`), and near-zero Base gas (`$0.002`). All 5 major B20 stocks traded at a **100% persistent `-7.0` to `-9.3 bps` discount to Binance equity perps** across all `N=8` direct-RPC snapshots (`85s`) — yielding **positive net entry edge (`+4.1` to `+6.0 bps` at `$1k`, `+2.5` to `+4.1 bps` at `$5k`)** PLUS **`+19%` to `+37.5%` annualized perp funding carry** (e.g., long Base `NVDAc` spot vs short `io:NVDA` at `+37.5%` funding or Binance `NVDAUSDT` at `+25%` funding)!
  - **Why US/Tier-1 HFTs skip it:** Reg-S **non-US jurisdictional restriction** on Coinbase B20 tokens (US desks like HRT/Optiver/Jump/Citadel are geo-barred, whereas Eriks in Australia is non-US!) + cross-rail capital split (spot ERC-20 on Base vs perp margin on Hyperliquid/Binance).
  - **Monad Kuru CLOB:** Brand-new L1 CLOB (`$3.75M/day` total volume across 10 markets) where **`MONUSDC`** still trades at **`27.6 bps` spread** (`$572k` vol, `2,810` trades/day), **`WETHUSDC`/`CBBTCUSDC`** at **`7.9–10.6 bps`**, **`ANTXUSDC`** at **`+22.6 bps` persistent premium** (`$590k` vol), and **`NVDAXUSDC`** at **`-10.8 bps` persistent discount** (`$993k` vol)!

#### `[MEASURED]` Direct On-Chain Base B20 Equity Pools (`N=8` RPC `slot0()`/`liquidity()`/`fee()` snaps, 85s)

| Pool (`Base -> CEX Perp`) | On-Chain `fee()` | Active V3 Virtual Depth | Basis p50 / p90 (signed p50) | 12s Persist | `$1k` DEX / CEX Impact | Net Edge `$1k` (Mkr / Tkr*) | Net Edge `$5k` (Mkr*) |
|---|---:|---:|---:|---:|---:|---:|---:|
| **`TSLAc` -> `TSLA`** | `2.19 bps` | `$24.7M` | `9.32 / 10.71` (`-9.32`) | **`100%`** | `0.4 / 0.14 bps` | **`+5.95 / +2.95 bps`** | **`+3.97 bps`** |
| **`NVDAc` -> `NVDA`** | `2.18 bps` | `$64.8M` | `8.76 / 9.45` (`-8.18`) | **`100%`** | `0.1 / 0.39 bps` | **`+4.71 / +1.71 bps`** | **`+4.11 bps`** |
| **`GOOGLc` -> `GOOGL`** | `2.47 bps` | `$89.1M` | `8.68 / 9.14` (`-8.68`) | **`100%`** | `0.1 / 0.18 bps` | **`+4.36 / +1.36 bps`** | **`+3.75 bps`** |
| **`METAc` -> `META`** | `1.85 bps` | `$101.1M` | `8.28 / 8.88` (`-8.28`) | **`100%`** | `0.1 / 0.67 bps` | **`+4.24 / +1.24 bps`** | **`+3.25 bps`** |
| **`AMZNc` -> `AMZN`** | `1.58 bps` | `$96.8M` | `7.28 / 8.08` (`-6.96`) | **`100%`** | `0.1 / 0.23 bps` | **`+4.15 / +1.15 bps`** | **`+2.50 bps`** |
| *`AAPLc` -> `AAPL`* | `2.16 bps` | `$73.4M` | `1.35 / 2.76` (`+1.35`) | *n/a* | `0.1 / 0.14 bps` | `-1.70 / -4.70 bps` | `-2.24 bps` |

*\*Models CEX maker `2.0 bps` / taker `5.0 bps` (`[ASSUMPTION]`; even cheaper if hedged on Hyperliquid `io:NVDA` Growth Mode at `0.3/0.9 bps`!).*

#### `[MEASURED]` Monad Kuru CLOB Top Markets (`N=7` snaps, 60s)

| Kuru Market | 24h Vol (Trades) | Spread p50 | Top-1 / Top-5 Min | Mid vs CEX p50 (max abs) | 60s `Δmarket_seq` | API Fee Field (`[ASSUMPTION]` ~1–2 bps) |
|---|---:|---:|---:|---:|---:|---|
| **`MONUSDC`** | `$572k` (`2,810`) | **`27.57 bps`** | `$401 / $2.2k` | `-2.1 (4.8)` | `632` | `maker/takerFeePps = 100000` |
| **`ANTXUSDC`** | `$590k` | **`8.65 bps`** | `$100 / $3.6k` | **`+22.6 (26.5)`** | `55` | `100000` |
| **`NVDAXUSDC`** | `$993k` | **`4.65 bps`** | `$106 / $1.3k` | **`-10.8 (15.9)`** | `653` | `100000` |
| **`TSLAXUSDC`** | `$871k` | **`5.31 bps`** | `$500 / $1.9k` | `-4.9 (6.3)` | `135` | `100000` |
| **`CBBTCUSDC`** | `$342k` | **`10.57 bps`** | `$50 / $1.7k` | `-6.1 (7.4)` | `363` | `100000` |
| **`WETHUSDC`** | `$650k` (`2,614`) | **`7.88 bps`** | `$50 / $2.0k` | `-5.3 (6.8)` | `338` | `100000` |

- **Failure Modes & Traps to Verify Before Deploying:**
  1. **Base B20 transferability / KYC allowlist check:** Verify on a Base fork (`anvil` / `eth_call` `transfer` / Aerodrome router swap simulation) whether secondary Aerodrome swaps of `NVDAc`/`TSLAc` are permissionless for an un-allowlisted EOA or require Coinbase Reg-S wallet attestation!
  2. **Corporate actions / dividends:** B20 tokens adjust share-to-token ratio on dividends (`[ASSUMPTION]` docs), whereas perps track share price — exit before dividend ex-dates or verify ratio oracle adjustment!
  3. **Kuru fee units:** Verify exact `takerFeePps = 100000` / `makerFeePps = 100000` basis-point scaling on a single tiny Monad fill before sizing (Kuru docs cite `2 bps` taker / `1 bp` maker default Tier-0 `[ASSUMPTION]`).
  4. **Tokenized equity settlement/mint-redeem peg:** `ANTXUSDC` (`+22.6 bps`) and `NVDAXUSDC` (`-10.8 bps`) on Monad have persistent basis because atomic cross-chain mint/redeem is slow/gated — trade mean-reversion/carry only within tight inventory bounds!
- **What Eriks Needs to Run It:** Base EOA wallet (USDC + tiny ETH for gas) + Monad EOA wallet (USDC + tiny MON for gas) + non-US Reg-S verification if B20 requires allowlist + Hyperliquid/Binance perp hedge account + Base/Monad RPC key (Alchemy/QuickNode/public).

---

### Pocket 4 (Specialist / Smaller Capacity): Sui DeepBook v3 Non-Major Making & Sub-$2k Multi-Hop Arbitrum AMM Arb

- **Protocol / Chain / Endpoints:**
  - **Sui DeepBook v3:** `https://deepbook-indexer.mainnet.mystenlabs.com/orderbook/{pair}`, Sui Mainnet Move smart contracts (`BalanceManager` + DEEP staking). Active non-major pools: `SUI_USDC` (`$1.02M` vol), `DEEP_USDC` (`$346k`), `WAL_USDC` (`$152k`), `DEEP_SUI` (`$137k`), `HBTC_USDC` (`$101k`), `XBTC_USDC` (`$1.00M`), `LZWBTC_USDC` (`$130k`).
  - **Arbitrum Uniswap v3 (`arb1.arbitrum.io/rpc`, live gas `0.02 gwei` = `$0.007`/swap `[MEASURED]`):** Canonical `LINK/WETH 0.05%` (`0x91308bc9ce8ca2db82aa30c65619856cc939d907`, `LINK` `0xf97f...39fb4`, `fee() = 5.0 bps`, `$792k` active virtual depth).
- **Economic Mechanism & `[MEASURED]` Evidence:**
  - **DeepBook v3:** Non-major Sui-ecosystem books hold **`6.8–17.7 bps` spreads** with sluggish `33%–50%` 10s BBO refresh rates (`N=7`): `SUI_USDC` (`7.99 bps`, `$2.0k/$8.2k` T1/T5, `-7.1 bps` vs Binance), `DEEP_USDC` (`10.02 bps`, `$11.6k` T5, 33% refresh), `WAL_USDC` (`6.81 bps`, `$22.8k` T5, `-9.2 bps` vs CEX, 33% refresh), `DEEP_SUI` (`17.68 bps`, `$2.8k` T5), `HBTC_USDC` (`8.45 bps`, `$3.0k/$76.7k` T1/T5). In addition, `LZWBTC_USDC` sat completely frozen at `48567/48568` across all 7 snapshots (`+5.4` to `+11.3 bps` above `XBTC_USDC`, `+3.1` to `+9.7 bps` executable taker cross, though T1 size was tiny `$7.8` — verify full L2 depth!). Friction moat: Sui Move object-model + `BalanceManager` + `DEEP` staking requirement for maker rebates (`[ASSUMPTION]` docs) keeps EVM/CEX bots out.
  - **Sub-$2k Arbitrum Multi-Hop (`LINK/WETH 0.05%`):** Direct on-chain `slot0()` measured a **`-30.4` to `-42.7 bps` persistent discount (`p50 = -38.82 bps`, `100%` 12s persistence across 85s, `N=8`)** vs Binance `LINKUSDT`, slowly decaying only `~11 bps` over 84 seconds! After `5.0 bps` pool fee + `12.6 bps` exact V3 impact (`$1k`) + `1.36 bps` Binance L2 impact + `2–5 bps` CEX fee, net edge is **`+17.9` to `+20.9 bps` at `$1k`**, turning **`-30.5 bps` negative at `$5k`** (impact blows up to `63 bps`!). That `$1k–$1.5k` optimal clip (`~$2` gross per arb) is the textbook reason Wintermute ignores it!
- **Empirical CEX-to-DEX Lag Summary (Track 3A + 3B Combined, `N=27` matched pairs across 18 snapshots):**
  - Across quiet-regime snapshots, we observed **10 CEX impulses `>=10 bps`** (1 `>=20 bps`):
    - **`USELESS@solana` (`-22.33 bps` CEX move):** DEX did NOT catch up within remaining **`35.3s`** (`+5.74 bps` same-snap move only).
    - **`CHIP@arbitrum` (`+17.90 bps` CEX move, direct RPC `slot0()`):** **`71.9s`** on-chain catch-up lag (`1.0 bp` fee pool!).
    - **`VVV@base` (`+15.01 bps` CEX move, direct RPC `slot0()`):** **`48.4s`** on-chain catch-up lag (`30.8 bp` fee pool).
    - **`PENDLE@arbitrum` (`-10.48 bps` CEX move, direct RPC `getReserves()`):** **`36.8s`** on-chain catch-up lag (`30.0 bp` fee pool).
  - **Key takeaway:** On-chain AMM pools genuinely lag CEX moves by **35–72+ seconds**, proving zero sub-second latency war in the tail — **but ONLY pools with `<=5 bps` swap fees and adequate V3 virtual depth (`>= $500k`) convert that lag into positive net EV!**
- **Failure Modes & What Eriks Needs:** Sui wallet + `SUI` gas + `DEEP` stake for `BalanceManager` rebates (verify per-pool `stake_required` on-chain before committing capital); Arbitrum EOA + WETH/LINK inventory + Binance/Gate account (note WETH-quoted pool requires holding/hedging ETH delta or paying a second 5 bps `USDC/WETH` hop).

---

## 4. Prioritized Strategy Build Order (Recommendation for Next Wave)

1. **First (`Highest EV / Lowest Infra Friction`):** **Pocket 1 — Hyperliquid Cross-HIP-3 (`xyz` ↔ `io` ↔ `para`) Basis + Funding Carry & Growth-Mode Passive Making.** Single venue, single USDC collateral asset, zero bridges, zero KYC, directly leverages existing Hyperliquid Rust WS/REST architecture in `crates/ingest/src/venues/hyperliquid.rs`.
2. **Second (`Already Has Rust Adapter + Signer in Repo`):** **Pocket 2 — Lighter Long-Tail Perp Making (Premium `0 ms` cancel) + Standard (`0/0`) Funding/Basis.** Directly builds on existing `crates/ingest/src/venues/lighter.rs` and `libs/lighter/`.
3. **Third (`Distinct Cross-Rail Alpha, Non-US Moat`):** **Pocket 3 — Base Aerodrome B20 Tokenized Equity Spot-vs-Perp Carry (`NVDAc`/`TSLAc`/`GOOGLc`/`METAc`/`AMZNc` ↔ `io`/Binance) + Monad Kuru CLOB Making (`MONUSDC`/`ANTXUSDC`/`NVDAXUSDC`).** Requires quick Base fork swap test to confirm B20 allowlist/transferability first.
4. **Fourth (`Optional Expansion`):** **Pocket 4 — Sui DeepBook v3 (`SUI`/`DEEP`/`WAL`)** once Sui Move `BalanceManager` + `DEEP` staking economics are verified on-chain.

---

## 5. Raw Data & Script Inventory

### Collection Scripts (`research/defi/scripts/squad4/`)
- [`probe_endpoints.py`](scripts/squad4/probe_endpoints.py) — Initial reachability & schema probe across all venues.
- [`collect_hyperliquid_hip3.py`](scripts/squad4/collect_hyperliquid_hip3.py) — Track 1: 10 HIP-3 DEXs + HyperCore catalog, `N=8` live L2 snapshots across 50 markets, 24h `fundingHistory`, cross-HIP-3 overlap analyzer.
- [`collect_clobs.py`](scripts/squad4/collect_clobs.py) — Track 2: DeepBook v3, Lighter (with distinct maker counts), Velocity/Drift (`vamm` vs `dlob`), and Kuru (Monad) `N=7` live snapshots across 55 markets vs Binance/Gate.
- [`collect_cex_dex.py`](scripts/squad4/collect_cex_dex.py) — Track 3A: Solana + Arbitrum `$5M–$500M` mcap CEX ↔ DEX `N=10` snapshots with Gate L2 walk impact & DexScreener vs direct-RPC comparison.
- [`collect_cex_dex_evm.py`](scripts/squad4/collect_cex_dex_evm.py) — Track 3B: Direct on-chain EVM RPC (`slot0()`/`liquidity()`/`fee()`) `N=8` snapshots on 16 Base & Arbitrum V3 pools with exact active-liquidity impact & Binance/Gate L2 walk impact.

### Raw Artifacts (`research/defi/raw/squad4/`, all `<250 KB`)
- [`hl_hip3_catalog.json`](raw/squad4/hl_hip3_catalog.json) — Full 10 HIP-3 DEX summaries, 188 active HIP-3 markets, HyperCore summary.
- [`hl_hip3_snapshots.jsonl`](raw/squad4/hl_hip3_snapshots.jsonl) — 8 consecutive live L2 + oracle + CEX ref snapshots (`50` markets).
- [`hl_hip3_analysis.json`](raw/squad4/hl_hip3_analysis.json) — Cohort metrics, quote refresh rates, 24h funding persistence, 28 overlapping cross-HIP-3 tickers.
- [`hl_hip3_fee_modes.json`](raw/squad4/hl_hip3_fee_modes.json) — Live `growthMode`, `deployerFeeScale`, `marginMode`, `onlyIsolated` for 38 HIP-3 markets.
- [`hl_cross_hip3_pairs.json`](raw/squad4/hl_cross_hip3_pairs.json) — Executable taker-taker crosses, T5 depths, and 24h funding sign persistence across 12 overlapping cross-HIP-3 pairs.
- [`clobs_catalog.json`](raw/squad4/clobs_catalog.json) — Full DeepBook v3 (27 pools), Lighter (217 active perps), Velocity (5 perps), Kuru (10 markets) metadata.
- [`clobs_snapshots.jsonl`](raw/squad4/clobs_snapshots.jsonl) — 7 consecutive live snapshots across all 55 CLOB markets + Binance/Gate references.
- [`clobs_analysis.json`](raw/squad4/clobs_analysis.json) — Aggregated spread, depth, CEX lag, refresh rate, Lighter maker counts, and Velocity `vamm` share.
- [`cex_dex_pairs.json`](raw/squad4/cex_dex_pairs.json), [`cex_dex_snapshots.jsonl`](raw/squad4/cex_dex_snapshots.jsonl), [`cex_dex_analysis.json`](raw/squad4/cex_dex_analysis.json) — Track 3A (Solana + Arbitrum, 11 pairs, `N=10` snapshots, lag & net edge).
- [`cex_dex_evm_pairs.json`](raw/squad4/cex_dex_evm_pairs.json), [`cex_dex_evm_snapshots.jsonl`](raw/squad4/cex_dex_evm_snapshots.jsonl), [`cex_dex_evm_analysis.json`](raw/squad4/cex_dex_evm_analysis.json) — Track 3B (Base + Arbitrum direct on-chain RPC, 16 pools, `N=8` snapshots, exact V3 impact & lag).
