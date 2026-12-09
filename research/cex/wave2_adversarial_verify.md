# Wave 2A: Independent Adversarial Verification Report (CEX / Off-Chain CLOB-DEX)

**Timestamp (UTC):** `2026-12-09T14:55Z–15:08Z`  
**Vantages:**
- **Tokyo EC2 (`i-01c6e07671a8d4668`, `ap-northeast-1a` / `apne1-az4`)** — strictly read-only, pinned to isolated core 2 (`taskset -c 2`, zero contact with core 1 `mm-recorder`), zero secrets accessed.
- **Sydney, AU** — direct unauthenticated public REST/WebSocket orderbook, trade-tape, and primary-source Markdown/HTML Terms & Fee Schedule fetches.

> **Epistemic discipline:** Every numerical claim below is `[MEASURED]` directly from primary APIs, live Tokyo/Sydney probes, or verbatim official Markdown/HTML docs fetched in this run, with all compact raw artifacts (`1.5 KB–243 KB`, all `< 500 KB`) saved under [`research/cex/raw/wave2/`](raw/wave2/). Zero Rust files, `Cargo.toml`, or `knowledge/*.md` were modified; zero orders placed; zero spend.

---

## Final Wave 2 Verdict Table

| Pocket | AU Verified? | Real Tier-0 Fees (Maker / Taker) | Verified Hosting | Verdict | Biggest Catch |
|---|---|---|---|---|---|
| **1. Hyperliquid HIP-3 (`xyz` ↔ `io` ↔ `para`) + `api-ui`/`api2`** | **YES** (`TRADABLE_AU_PERMISSIONLESS`; ToS restricts US + Ontario + sanctioned only; AU not listed) | **`0.30 / 0.90 bps`** on `growthMode="enabled"` (`191/223` assets); **`3.00 / 9.00 bps`** on non-GM assets! | **Existing Tokyo `apne1-az4`** (`api-ui` WS **`2.55 ms` p50 / `7.32 ms` max**, 0 errs) | **`SURVIVES`** (#1 Priority) | **32 assets (`xyz:GOLD`, `xyz:MSTR`, `xyz:BMNR`, `para:DRV`, etc.) lack `growthMode` → 10× fees (`18 bps` RT)!** Also `api2` spiked `143–209 ms` WS p95/max — use **`api-ui`** as primary WS, NOT `api2`. |
| **2. Lighter Long-Tail (`NET`, `SOXS`, `ZEC`, `SOL`, `DOGE`, `AZTEC`)** | **YES** (`TRADABLE_AU_PERMISSIONLESS`; AU not on restricted list) | **Premium (instant opt-in, 0 LIT, $0 min!):** **`0.40 / 2.80 bps`** (`0 ms` cancel/maker, `140 ms` taker); **Std:** `0/0 bps` (`300 ms` cancel!) | **Existing Tokyo `apne1-az4`** (`6.4–8.9 ms` WS; `0.37 ms` VIP ALB `mm.lighter.xyz`) | **`SURVIVES`** (Active Tails: `NET`, `SOXS`, `ZEC`, `SOL`) | **Two sharp splits:** (1) `AZTEC` is dead (`0` prints/30s, `885 s` stale) while `NET` (`19.8/m`, `15.5 bp`, 12.5 makers) & `SOXS` (`7.2/m`, `18.1 bp`, 8.5 makers) are genuinely active; (2) **MUST use separate API key** for taker vs maker/cancel or `140 ms` takers queue-block `0 ms` cancels! |
| **3. GRVT Long-Tail (`BERA`, `ATOM`, `ASTS`, `BX`)** | **YES** (`TRADABLE_AU_KYC`; verbatim official list bans US/SG/HK/CA/RU — **AU NOT banned**) | **`-0.01 bps` (`-0.0001%`) / `4.50 bps`** *(NOT `-1.0 bps`!!)* | **Existing Tokyo `apne1-az4`** (`5.20 ms` WS ping, `11.85 ms` book REST; **NOT Singapore!**) | **`CONDITIONAL`** (Demoted from #2) | **DOUBLE MIRAGE CAUGHT:** (1) **100× decimal error by Squad 1** — Tier-1 rebate is `-0.0001% = -0.01 bps` (effectively `0 bps`), NOT `-1.0 bps` (even Tier 9 `$1B` vol is `-0.30 bps`!); (2) **Sparse prints (`0, 1, 0, 0` in 60s across all 4 pairs; `BERA` 10.2m stale)** with `83–100%` active 10s BBO refresh. Squad 1's Singapore hosting guess was also **refuted** (Tokyo origin behind CF `NRT`). |
| **4. Extended / x10 (`XTENSPOT`, `XTEN`, `STRK`, `FTNT`)** | **YES** (`TRADABLE_AU_PERMISSIONLESS`; Perp & Spot Schedule 1 verified — **AU NOT listed**) | **`0.00 bps` maker unconditional at Tier-0**; `3.5` crypto / `1.5` RWA / `5.5` spot taker | **Existing Tokyo `apne1-az4`** (`0.39 ms` TCP / `2.29 ms` WS direct AWS Tokyo) | **`CONDITIONAL`** (Hold Build) | **Hero pairs dried up:** `XTENSPOT` only `1` print (`$72`) in 30s (`obs/rep 0.13`, `$215` T5, `$500` walk **`81.5 bps`**, only hedgeable on Gate Spot!); `STRK` collapsed to `4.6 bps` with `0` prints/30s (`468s` stale); `FTNT` is a zombie (`5.9h` stale, `$7.9k/day`). Don't build Starknet SNIP-12 signer until 24h scan proves real flow. |
| **5A. AU Domestic `XRP-AUD` Cross & Independent Reserve** | **YES** (`TRADABLE_AU_KYC`, AUSTRAC spot) | **IR:** `50 / 50 bps` Tier-0 (`10 bps` even at `$5M` vol!); **BTCM:** `85 bps`; **CJ `XRPAUD`:** `10 / 10 bps` | Sydney `ap-southeast-2` | **`REFUTED`** (Cross Mirage & IR Tier-0) | **Classic fee-trapped mirage:** `buy_btcm/ir_sell_coinjar` persisted **10/10 snaps (`+15.1` to `+27.9 bps`, med `+23.1 bps`)** *precisely because* Tier-0 RT fees are **`60–95 bps` (`-37` to `-72 bps` guaranteed net loss!)** + CJ `XRPAUD` sits at `114.6 bps` spread (`0.17 prints/min`, 10m stale) + IR `$1.50` NPP / up to 24h crypto withdrawal review. |
| **5B. CoinJar Exchange `0 bps` Stable/FX Maker (`USDCAUD`, `USDTAUD`, `BTCUSDC`)** | **YES** (`TRADABLE_AU_KYC`, AUSTRAC spot, zero ASIC derivs risk) | **`0.00 / 0.10 bps`** (`USDTAUD`/`USDCAUD`); **`0.00 / 6.00 bps`** (`BTCUSDC`); **`$0` AUD PayID/Osko** | Sydney `ap-southeast-2` | **`CONDITIONAL`** (Niche Legal Spot) | Genuine `0 bps` Tier-0 maker + `$0` AUD withdrawals + real flow on `USDCAUD` (`11.8 prints/min`, `13.2 bps` spread, `$115k` T5) & `USDTAUD` (`0.67/m`, `$147k` T5); small retail ceiling + needs AUD/FX hedge rail & live `$20` API fill check. |
| **6A. Bulk (`bulk.trade`)** | **NO — EXPLICITLY BANNED!** | `0.00 / 3.50 bps` crypto; `0.00 / 1.50 bps` TradFi (~25 ms taker speed bump) | Global / Solana validator | **`REFUTED`** (Hard AU Ban + Dead Tails) | **Verbatim `bulk.trade/terms`:** *"A 'Prohibited Jurisdiction' refers to any of the following: Albania; **Australia**; ..."* — **hard AU violation!** Furthermore, **41/44 markets (`AAPL`, `NVDA`, `HYPE`, etc.) have `$0.00` 24h vol & `$0` OI**; only BTC/ETH/SOL trade (`$5.09M` total, `0.002–0.16 bps` synthetic BBO). |
| **6B. EVEDEX (`evedex.com`)** | **YES** (ToS bans US/UK retail/CA/sanctioned; AU not listed) | `<= 1.50 bps` maker / `<= 4.50 bps` taker (capped, gamified cashback) | Arbitrum L2 off-chain CLOB | **`REFUTED`** (Wash-Bot Metronome) | **Smoking-gun mathematical wash-bot proof:** `NVDAUSD`, `AAPLUSD`, and `OPENAIUSD` ALL print with identical `dt_med = 6.12–6.34s` (`stdev 2.3–2.6s`, `10.1–10.4/min`) in tiny `$1–$78` uniform clips; `ETHUSD` prints every `0.95s` (`[0.40s, 1.80s]`) in `Uniform($1,954, $5,068)` clips on a `0.196 bps` (`$2.36M` T5) synthetic book! |
| **6C. Ondo Perps (`ondoperps.xyz`)** | **UNVERIFIED / OPAQUE** (`ondoperps.xyz/terms` → `404`; US/CA/PA banned per search) | Spot `2.0 / 6.0 bps` in `/v1/markets`; perps fees unexposed | Opaque (`api.ondoperps.xyz`) | **`REFUTED`** (Gated/Opaque API) | `14/14` unauthenticated orderbook/trade/ticker REST routes returned **`404`**; `wss://api.ondoperps.xyz/v1/ws` → `404`; `ws.ondoperps.xyz` → `NXDOMAIN`; `SPYon-USDC` is `disabled: true`. Zero public market data to verify liquidity. |

---

## Check 1: GRVT — Contradiction Resolved + 100× Rebate Mirage Caught

### 1A. Resolving Squad 1 (`23.1 ms` WS → "Singapore") vs Squad 2 (`9.5–11.5 ms` REST → "Tokyo") `[MEASURED]`
Run directly from Tokyo EC2 (`i-01c6e07671a8d4668`, `apne1-az4`, pinned strictly to `--cpu 2`) via [`tokyo_core2_probe.py`](scripts/wave2/tokyo_core2_probe.py) → [`tokyo_core2_grvt_hl.json`](raw/wave2/tokyo_core2_grvt_hl.json) (`2026-12-09T14:58Z`):

- **DNS & Edge:** All 4 GRVT hosts (`market-data.grvt.io`, `trades.grvt.io`, `edge.grvt.io`, `rpc.grvt.io`) resolve to Cloudflare Tokyo (`NRT`) anycast IPs `104.20.24.100` and `172.66.150.111` (`cf-ray: ...-NRT`, `cf-cache-status: DYNAMIC`).
- **Dynamic Uncached REST RTTs (`N=8` warm each, Tokyo `apne1-az4`):**
  - `POST market-data.grvt.io/full/v1/book` (`BTC_USDT_Perp`): `tcp=1.76 ms`, `tls=6.20 ms`, **`min=9.42 ms, p50=11.85 ms, max=14.79 ms`** (`200 OK`, `DYNAMIC`).
  - `POST market-data.grvt.io/full/v1/ticker` (`BERA_USDT_Perp`): `min=11.86 ms, p50=13.08 ms` (`200 OK`).
  - `POST market-data.grvt.io/full/v1/trade` (`BTC_USDT_Perp`): `min=12.95 ms, p50=15.48 ms` (`200 OK`).
  - `POST trades.grvt.io/full/v1/create_order` (**no auth header**): `min=10.38 ms, p50=11.41 ms` (`401`).
  - `POST trades.grvt.io/full/v1/create_order` (**WITH dummy `Cookie: gravity=...` + `X-Grvt-Account-Id`**): **`min=12.86 ms, p50=13.74 ms`** (`401`) — **NO 70 ms Singapore jump** (unlike Bybit's `79–87 ms` Singapore auth backend!).
- **WebSocket Breakdown (`wss://market-data.grvt.io/ws/full` & `/ws/lite`, `N=10` RFC6455 pings each):**
  - Cold connect: `tcp=1.59–2.04 ms`, `tls=6.42–7.00 ms`, **`ws_upgrade_ms = 21.45–22.25 ms`** (exact match to Squad 1's `23.1 ms`!).
  - **Warm WS `PING/PONG` RTT:** `/ws/full` = **`min=4.32 ms, p50=5.20 ms, max=8.32 ms`**; `/ws/lite` = **`min=5.12 ms, p50=5.48 ms, max=7.78 ms`**!
  - `wss://trades.grvt.io/ws/full` requires session cookie (`HTTP 401`, `cf-ray: ...-NRT`).
- **Resolution:** Squad 1 confused **cold Cloudflare-proxied WS upgrade handshake (`21.5–22.3 ms`)** with Singapore round-trip latency. Physical Tokyo↔Singapore fiber RTT is `~68–75 ms`; `4.32 ms` WS ping and `9.42 ms` dynamic L2 book RTT **prove GRVT's backend is in Tokyo (behind Cloudflare `NRT`), NOT Singapore**. Do NOT spend money on a Singapore server for GRVT.

### 1B. Verbatim Primary ToS & Fee Schedule Audit `[MEASURED]`
Fetched directly in [`primary_tos_and_fees_exact.json`](raw/wave2/primary_tos_and_fees_exact.json):
- **Restricted Jurisdictions (`https://help.grvt.io/en/articles/9711621-restricted-jurisdictions`, dated Aug 3, 2026):** Explicitly bans **US (+ territories), Singapore, Hong Kong, Canada**, North Korea, Iran, Myanmar, Belarus, Cuba, Crimea/Donetsk/Luhansk/Kherson/Zaporizhzhya/Sevastopol, Afghanistan, Libya, Russia, Somalia, South Sudan, Sudan, Syria. **Australia is NOT restricted** (`TRADABLE_AU_KYC` verified against official list; standard AU passport KYC still required before funding).
- **SMOKING-GUN FEE CATCH (`https://help.grvt.io/en/articles/9614699-how-does-grvt-s-fee-model-work`, "Updated this week"):**
  - **Level 1 (`$0` 30D vol):** Perps Maker = **`-0.0001%` = `-0.01 bps`** (NOT `-1.0 bps`!!), Perps Taker = **`0.0450%` = `4.50 bps`**.
  - **Level 4 (`$10M` 30D vol):** Perps Maker = **`-0.0010%` = `-0.10 bps`**, Taker = `3.70 bps`.
  - **Level 9 (`$1B` 30D vol):** Perps Maker = **`-0.0030%` = `-0.30 bps`**, Taker = `2.40 bps`.
  - **Squad 1 misread `-0.0001%` by 100× (`-1.0 bps`) and `-0.0030%` by 10× (`-3.0 bps`).** Real Tier-0 GRVT maker is effectively **`0.00 bps` (`-0.01 bps`)**, NOT a `-1.0 bps` rebate engine. Withdrawal fees: `1.01 USDT` (Arbitrum/BSC), `1.4 USDT` (Tron), `1.5 USDT` (Solana), `2 USDT` (ETH).

### 1C. Live 60-Second Depth & Print Persistence (`BERA`, `ATOM`, `ASTS`, `BX`) `[MEASURED]`
Captured `N=7` snaps (`0s..60s`, every 10s) + deduped trade tape in [`live_pockets_1_to_4.json`](raw/wave2/live_pockets_1_to_4.json):

| Instrument | 24h Vol | Spread p50 (min–max) | T5 Min Depth | `$500` / `$2k` RT Walk | 10s BBO Refresh | **Prints in 60s (`$`)** | Last Trade Age | `0 ms` dt% | `obs/rep` |
|---|---:|---|---:|---|---:|---|---:|---:|---:|
| `BERA_USDT_Perp` | `$3.24M` | `15.52 bps` (`15.5–31.1`) | `$29,534` | `23.4 / 29.4 bps` | **`83.3%`** | **`0` (`$0`)** | **`610.4 s` (10.2m)** | `0.0%` | `1.13x` |
| `ATOM_USDT_Perp` | `$2.09M` | `19.49 bps` (`19.5–29.2`) | `$62,281` | `26.1 / 28.5 bps` | `33.3%` | **`1` (`$10,347`)** | `22.7 s` | `0.0%` | `1.48x` |
| `ASTS_USDT_Perp` | `$107k` | `10.98 bps` (`11.0–22.0`) | `$3,172` | `23.3 / 56.5 bps` | **`100.0%`** | **`0` (`$0`)** | `72.0 s` | `0.0%` | `1.70x` |
| `BX_USDT_Perp` | `$115k` | `19.59 bps` (`10.6–21.2`) | `$3,448` | `21.8 / 25.5 bps` | **`83.3%`** | **`0` (`$0`)** | `100.0 s` | `2.0%` | `1.23x` |

**Adversarial Verdict — GRVT: `CONDITIONAL` (Demoted).** Tape is organic (`0–2%` 0ms dt, `obs/rep 1.1–1.7x`) and Tokyo-colocated (`5.2 ms` WS), **but** `-1 bp` rebate was a 100× misread (`-0.01 bps` real) and 60s taker print velocity was `0–1` prints/min while existing MMs already refresh BBO `83–100%` of 10s windows. Only worth revisiting after HIP-3 and Lighter, contingent on passing AU passport KYC + 24h fill-rate proof across all 184 perps.

---

## Check 2: Hyperliquid HIP-3 (`xyz` ↔ `io` ↔ `para`) + `api-ui`/`api2` Stability

### 2A. Exact Tier-0 Growth Mode Fee Formula & Margin Rules `[MEASURED]`
Verified verbatim from `https://hyperliquid.gitbook.io/hyperliquid-docs/trading/fees.md` (`feeRates()` TypeScript source) + live `/info` queries (`userFees` on fresh zero-volume EOA `0x1111...1111`, `perpDexs`, and `metaAndAssetCtxs` across all 223 `xyz`/`io`/`para` assets) in [`primary_docs_and_fees.json`](raw/wave2/primary_docs_and_fees.json):
- **Fresh Tier-0 EOA `userFees`:** `userAddRate = 0.00015` (`1.50 bps` maker), `userCrossRate = 0.00045` (`4.50 bps` taker).
- **Exact `feeRates()` formula:**
  - `scaleIfHip3 = deployerFeeScale < 1 ? deployerFeeScale + 1 : deployerFeeScale * 2`
  - `growthModeScale = growthMode ? 0.1 : 1`
  - `eff_maker = base_maker * scaleIfHip3 * growthModeScale`; `eff_taker = base_taker * scaleIfHip3 * growthModeScale`
- **Live Per-Asset Audit (`223` assets across `xyz`, `io`, `para`):**
  - **191/223 assets** (`xyz`: `142/154`, `io`: `22/28`, `para`: `27/41`) have `deployerFeeScale = "1.0"` and `growthMode = "enabled"` → **`scaleIfHip3 = 2.0`, `growthModeScale = 0.1` → EXACTLY `0.30 bps` maker / `0.90 bps` taker (`1.80 bps` taker-taker RT) for a `$500–$5,000` Tier-0 account!**
  - **CRITICAL FEE TRAP CAUGHT (`32/223` assets have `growthMode = None`!):** Because Hyperliquid validator rules disqualify gold/crypto-wrapper perps from Growth Mode, **`xyz:GOLD` (`$51.7M/day`), `xyz:MSTR` (`$17.7M/day`), `xyz:PURRDAT`, `xyz:STRC`, `xyz:BMNR`, `io:PRL`, `para:DRV`, `para:TOTAL2`, `para:BTCD`** pay **`10×` HIGHER FEES (`3.00 bps` maker / `9.00 bps` taker = `18.0 bps` taker-taker RT!!)** (`para:ANSEM` has `deployerFeeScale="0.5"`, `growthMode=None` → `2.25/6.75 bps`). Execution code MUST assert `growthMode == "enabled"` and `deployerFeeScale <= 1.0` per asset before trading!
- **Margin Mode Nuance:** `xyz:NVDA` & `io:NVDA` are `default/cross` within their own DEX clearinghouses (still **siloed across separate HIP-3 DEXs** — no cross-margining between `xyz` and `io` collateral!), while `io:MU`, `io:AAPL`, `xyz:NBIS`, `xyz:NET`, `para:NET`, `xyz:SMCI`, `para:SMCI` are `noCross` (`onlyIsolated: true`), and `para:ANTH` is `strictIsolated`.

### 2B. Live 60-Second Cross Persistence During US Market Open (`15:02Z–15:03Z`) `[MEASURED]`
Captured `N=6` snaps (`0s..50s`, every 10s) in [`live_pockets_1_to_4.json`](raw/wave2/live_pockets_1_to_4.json) — third independent UTC session confirming live executable crosses:

| Overlap Pair | Scale Ratio | Spreads (A / B) | T5 Min Depth (A / B) | Mid Diff Med | Taker Cross Med / Max | **Snaps `> 1.8 bps` RT Fee** | 1h Funding (A / B) |
|---|---:|---|---|---:|---|---:|---|
| **`xyz:MU` ↔ `io:MU`** | `0.99918` | `0.62 / 8.51 bps` | `$13.6k / $6.0k` | `-8.73 bps` | **`+4.30 / +5.81 bps`** | **`5 / 6` (`+2.5` to `+4.0 bps` NET!)** | `+0.06 / +0.33 bp` |
| **`xyz:AAPL` ↔ `io:AAPL`** | `0.99959` | `0.57 / 1.70 bps` | `$63.6k / $60.6k` | `-3.40 bps` | **`+2.27 / +2.84 bps`** | **`4 / 6` (`+0.5` to `+1.0 bps` NET!)** | `-0.18 / -0.00 bp` |
| **`xyz:NVDA` ↔ `io:NVDA`** | `0.99974` | `0.76 / 1.51 bps` | `$634k / $212k` | `-3.60 bps` | **`+2.65 / +5.29 bps`** | **`3 / 6` (`+0.9` to `+3.5 bps` NET!)** | `+0.11 / +0.32 bp` |
| **`xyz:NBIS` ↔ `io:NBIS`** | `1.00044` | `1.97 / 5.18 bps` | `$10.0k / $3.4k` | `+3.63 bps` | **`+1.09 / +3.83 bps`** | **`3 / 6` (up to `+2.0 bps` NET)** | `+0.06 / +0.03 bp` |
| `xyz:NET` ↔ `para:NET` | `1.00168` | `4.93 / 31.24 bps` | `$8.4k / $21.8k` | `+14.25 bps` | `-6.84 / -1.37 bps` | `0 / 6` (passive MM only) | `+0.06 / -0.16 bp` |
| `xyz:SMCI` ↔ `para:SMCI` | `1.00062` | `41.0 / 54.5 bps` | `$10.8k / $27.4k` | `+2.14 bps` | `-48.1 / -35.4 bps` | `0 / 6` (passive MM only) | `+0.60 / +0.93 bp` |
| `xyz:ANT` ↔ `para:ANTH` | `1.00102` | `0.85 / 32.27 bps` | `$148k / $7.7k` | `+9.33 bps` | `-6.36 / -4.24 bps` | `0 / 6` (passive MM only) | `-0.13 / -0.93 bp` |

### 2C. 30-Second Tokyo EC2 Core-2 Host Stability (`api` vs `api-ui` vs `api2`) `[MEASURED]`
Run concurrently on Tokyo `apne1-az4` `--cpu 2` (`N=30` WS `{"method":"ping"}` + `N=30` keep-alive HTTP `POST /info` at 1 Hz) in [`tokyo_core2_grvt_hl.json`](raw/wave2/tokyo_core2_grvt_hl.json):

| Host (CloudFront PoP) | WS Upgrade | **WS Ping min / p50 / p95 / max** | WS Errs | HTTP `/info` p50 / p95 / max | HTTP Statuses | Verdict |
|---|---:|---|---:|---|---|---|
| **`api-ui.hyperliquid.xyz`** (`NRT20-P9`) | `6.74 ms` | **`2.35 / 2.55 / 5.90 / 7.32 ms`** | **`0`** | `26.17 / 72.74 / 125.55 ms` | `200 × 30` | **PRIMARY DEFAULT WINNER** |
| **`api.hyperliquid.xyz`** (`NRT57-P7`) | `5.21 ms` | `3.43 / 4.21 / 14.61 / 30.40 ms` | **`0`** | `23.09 / 64.99 / 128.72 ms` | `200 × 30` | Solid Secondary Race Peer |
| **`api2.hyperliquid.xyz`** (`NRT12-P8`) | **`23.46 ms`** | `2.47 / 6.25 /` **`143.38 / 209.22 ms`** | **`0`** | `27.83 / 85.10 / 94.39 ms` | `200 × 30` | **TAIL-SPIKE CATCH — Do NOT make sole WS default!** |

**Adversarial Verdict — Hyperliquid HIP-3: `SURVIVES` (#1 Pocket).** Switch default WS to `api-ui.hyperliquid.xyz` raced with `api.hyperliquid.xyz` (never solo `api2`), hard-code `growthMode == "enabled"` guard, and target `xyz` ↔ `io` (`MU`, `NVDA`, `AAPL`, `NBIS`) crosses + `para` wide passive quoting (`para:NET`, `para:ANTH`).

---

## Check 3: Lighter Long-Tail (`NET`, `SOXS`, `DOGE`, `ZEC`, `SOL`, `AZTEC`)

### 3A. Exact Standard vs Premium Qualification & Volume Quota Rules `[MEASURED]`
Fetched verbatim from `https://docs.lighter.xyz/developers/reference/account-types.md` and `volume-quota.md` in [`primary_tos_and_fees_exact.json`](raw/wave2/primary_tos_and_fees_exact.json):
- **Qualification for Premium/Advanced:** **ZERO deposit minimum, ZERO volume minimum, ZERO LIT staking required!** Any account can opt in immediately via `POST /api/v1/changeAccountTier` (upgrades take effect anytime; downgrades carry a 24h cooldown). Eriks can enable Premium on day 1 with `$500–$5,000`.
- **Exact Tier Comparison (`0` LIT staked):**
  - **Standard (Default):** `0.00 / 0.00 bps` regular perp/spot (`1 bp` TWAP/RFQ), `0 ms` maker, **`300 ms` cancel/modify AND `300 ms` taker**, `60` REST req/min, `4` sub-accounts. *(Fatal for passive quoting on volatile pairs due to `300 ms` cancel penalty!)*
  - **Premium/Advanced (Opt-In, `0` LIT):** **`0.40 bps` (`0.0040%`) maker / `2.80 bps` (`0.0280%`) taker**, **`0 ms` maker AND `0 ms` cancel/modify**, `140 ms` taker, `4,000 sendTx/min`, `24,000` weighted REST/min, `64` sub-accounts.
  - **CRITICAL EXECUTION TRAP CAUGHT IN DOCS:** *"Latency for maker & cancel orders is 0ms, **unless a slower transaction is ahead of them on the same API key**."* Sending a `140 ms` taker order on the same API key blocks subsequent `0 ms` cancels! Always isolate maker/cancel and taker onto **separate API keys**.
- **Exact Volume Quota Mechanics (`volume-quota.md`):**
  - **Single-order cancels (`L2CancelOrder`, tx type 15) DO NOT consume volume quota and have NO rate limit!**
  - `L2CreateOrder` (14), `L2ModifyOrder` (17), `L2CancelAllOrders` (16), `L2CreateGroupedOrders` (28) consume `1` quota each (`1` free `sendTx` every `15 s`).
  - Switching to Premium resets quota to **`1,000` non-expiring quota**. Every fill earns `+1` quota per **`$1` traded** (most alts/spot) or **`$2` traded** (BTC/ETH/SOL/major equities).
  - **Emergency Refill (`POST /api/v1/buyVolumeQuota`):** **`0.0005 USDC` per quota** (`$0.50` USDC buys `1,000` extra order creates/modifies!). Quota is NOT a blocker on `$500–$5,000` capital.

### 3B. Live 30-Second Print Rate & Distinct Resting Makers `[MEASURED]`
Captured `N=4` snaps (`0s..30s`) + deduped `recentTrades` in [`live_pockets_1_to_4.json`](raw/wave2/live_pockets_1_to_4.json):

| Symbol (ID) | 24h Vol | Spread Med | T5 Min Depth | `$500` / `$2k` Walk | **Distinct Makers (BBO)** | **Prints in 30s (`rate`, `$`)** | Last Trade Age | Verdict |
|---|---:|---:|---:|---|---:|---|---:|---|
| **`NET`** (`14793`) | `$4.47M` | **`15.49 bps`** | `$34,194` | `16.0 / 17.3 bps` | **`12.5` (`2.0`)** | **`11` (`19.8/m`, `$7,327`)** | `15.7 s` | **SURVIVES (Top Tail)** |
| **`SOXS`** (`14073`) | `$1.11M` | **`18.11 bps`** | `$32,962` | `25.5 / 29.2 bps` | **`8.5` (`1.5`)** | **`4` (`7.2/m`, `$339`)** | `7.2 s` | **SURVIVES (Active Tail)** |
| **`ZEC`** (`90`) | `$28.10M` | `1.60 bps` | `$17,120` | `1.6 / 2.0 bps` | `40.5` (`2.0`) | **`30` (`53.9/m`, `$9,335`)** | `3.1 s` | Skewed-Maker (`H-008`) Only |
| **`SOL`** (`2`) | `$33.71M` | `1.12 bps` | `$23,964` | `1.1 / 1.3 bps` | `44.5` (`2.0`) | **`23` (`41.3/m`, `$5,744`)** | `1.8 s` | Skewed-Maker / Shock Taker |
| `DOGE` (`3`) | `$954k` | `3.65 bps` | `$4,141` | `3.7 / 3.9 bps` | `35.0` (`2.5`) | `3` (`5.4/m`, `$122`) | `14.6 s` | Marginal (35 makers!) |
| **`AZTEC`** (`144`) | `$40k` | `15.95 bps` | `$14,239` | `18.7 / 23.2 bps` | `9.0` (`2.0`) | **`0` (`0.0/m`, `$0`)** | **`885.5 s` (14.8m)** | **`REFUTED` (Dead Tail)** |

**Adversarial Verdict — Lighter Long-Tail: `SURVIVES` (#2 Priority, Rust Adapter + Signer Already in Repo!).** Enable Premium immediately (`0.40 bps` maker, `0 ms` cancel, separate API keys for taker vs cancel), focus on active wide-spread equity/RWA tails (`NET`, `SOXS` — `>= $500k/day` & `>= 5 prints/min`), and drop `<$100k/day` dead tails like `AZTEC`.

---

## Check 4: Extended / x10 & AU Domestic CLOBs (`CoinJar Exchange` + `Independent Reserve`)

### 4A. Extended / x10 (`0.39 ms` Tokyo) — Verified Clean ToS/Fees, But Hero Pairs Dried Up `[MEASURED]`
- **Official ToS (`docs.extended.exchange/legal/terms-of-use/interface-terms-of-use.md` & `spot-trading-service-terms-of-use.md`):**
  - Perps Schedule 1 restricts: Afghanistan, Canada, Hong Kong, Cuba, Iran, Iraq, Myanmar, Yemen, North Korea, Russia, Syria, Seychelles, Crimea/Donetsk/Kherson/Luhansk/Zaporizhzhia, Panama, UK, US. Spot Schedule adds EEA + Switzerland. **Australia is NOT restricted on either Perps or Spot.**
- **Official Fees (`trading-fees-and-rebates.md`):** **`0.00%` maker fee unconditionally on EVERY market at Tier-0** (`3.5 bps` crypto perp / `1.5 bps` RWA perp / `5.5 bps` spot taker).
- **Live 30s Tape, `$500/$2k` L2 Walks & `XTEN` Hedge Check ([`live_pockets_1_to_4.json`](raw/wave2/live_pockets_1_to_4.json)):**
  - **`XTEN` CEX Hedge Check:** NOT listed on Binance Spot (`400`), Binance Futures (`400`), Bybit (`retCode 10001`), or Gate Futures (`400`) — **ONLY listed on Gate.io Spot (`XTEN_USDT` at `0.14402`)!**
  - **`XTENSPOT-USD`:** `31.91 bps` spread, **`$214.5` T5 depth**, `$500` / `$2k` walk = **`81.5 / 110.5 bps`**, only **`1` print (`$72`) in 30s**, **`obs/rep = 0.128`** (8× below `$2.24M` reported vol!).
  - **`XTEN-USD`:** `20.75 bps` spread, `$3,006` T5, `$500` / `$2k` walk = **`67.7 / 97.0 bps`**, **`0` prints in 30s** (`97.4 s` stale).
  - **`STRK-USD`:** Spread collapsed to **`4.61 bps`** (vs Squad 1's `13.8–47.6 bps`), **`0` prints in 30s** (`467.9 s` = 7.8 min stale!), **`obs/rep = 0.126`**.
  - **`FTNT-USD`:** `$7.9k/day` vol, **`0` prints in 30s**, last trade **`21,356 s` (5.9 HOURS ago!)** — zombie!
- **Adversarial Verdict — Extended / x10: `CONDITIONAL` (Hold Starknet Signer Build).** Infra (`0.39 ms` Tokyo) and fees (`0 bps` maker) are real, but all 4 Squad 1 hero pairs had `0–1` prints/30s, severe depth cliffs (`68–111 bps` walks), and `0.13x` obs/rep. Require a 24h scan proving `>= 5` Binance/Hyperliquid-hedgeable Extended pairs with `>= 5 prints/min` organic flow before investing in a Starknet SNIP-12 Rust signer.

### 4B. CoinJar Exchange & Independent Reserve — `XRP-AUD` Cross Busted as Fee-Trapped Mirage `[MEASURED]`
- **Official Fee Schedules & Withdrawal Rails:**
  - **CoinJar Exchange (`support.coinjar.com`):** **`0.00%` maker / `0.001%` (`0.1 bps`) taker** on `USDTAUD`/`USDCAUD` (all volumes); **`0.00%` maker / `0.06%` (`6.0 bps`) taker** on crypto-to-stablecoin (`BTCUSDC`, `SOLUSDC`); **`0.10%` (`10 bps`) maker / `10 bps` taker** at Tier-0 on crypto-to-AUD (`XRPAUD`, `BTCAUD`). AUD PayID/Osko withdrawals = **`$0`**; crypto withdrawals = dynamic network fee (updated every 15m).
  - **Independent Reserve (verbatim `https://www.independentreserve.com/au/fees` in [`primary_tos_and_fees_exact.json`](raw/wave2/primary_tos_and_fees_exact.json)):** **`0.50%` (`50 bps`) Tier-0 brokerage** (`$0–$50k` 30d AUD vol), dropping linearly to `32 bps` at `$1M` and **`10 bps` only at `$5M` AUD 30d vol**! AUD EFT withdrawal = Free (`1–2` business days); **AUD PayID/NPP instant withdrawal = `AU$1.50`**; crypto withdrawals = variable network fee + **up to 24h manual compliance review delays**.
  - **BTC Markets:** `85 bps` (`0.85%`) Tier-0 fee on AUD pairs.
- **Live 90-Second (`N=10` snaps, `0s..90s`) `XRP-AUD` Cross Persistence Audit ([`live_pockets_1_to_4.json`](raw/wave2/live_pockets_1_to_4.json)):**
  - **Observed Gross Cross (`10/10` snaps `> +10 bps`):** `buy_btcm_sell_coinjar` = **`+15.12` to `+27.92 bps` (med `+23.09 bps`)**; `buy_ir_sell_coinjar` = **`+11.94` to `+25.28 bps`**.
  - **WHY IT IS A MIRAGE (`REFUTED`):**
    1. **Tier-0 Taker-Taker Fees Destroy It:** `IR (50 bps) + CoinJar (10 bps) = 60 bps` RT (`-37 bps` net loss!); `BTCM (85 bps) + CoinJar (10 bps) = 95 bps` RT (`-72 bps` net loss!).
    2. **Frozen Wide Book + Dead Print Velocity:** CoinJar `XRPAUD` held a **`114.6 bps` median spread** (`1.258 / 1.273` — ask frozen at `1.273` for all 90 seconds!), with its 50 most recent trades spanning **4.8 hours (`0.17 prints/min`, last trade 10 min ago)**.
- **What Survives on CoinJar (`CONDITIONAL`):** `USDCAUD` (`13.18 bps` spread, `$115k` T5, **50 trades in `4.2 min` = `11.8 prints/min`**!), `USDTAUD` (`13.18 bps`, `$147k` T5, `0.67/m`), and `BTCUSDC` (`20–40 bps`, `$1.5k–$3.4k` T5, `0.65/m`) — all genuinely **`0.00 bps` maker** + `$0` AUD PayID/Osko withdrawals + 100% AUSTRAC-legal spot. Viable only as a low-capacity, zero-regulatory-risk AUD/FX passive maker side-pocket once a `$20` live API fill verifies `0.00%` maker and FX/USDC hedge routing.

---

## Check 5: Newly Discovered 2026 CLOBs (`Bulk`, `Ondo Perps`, `EVEDEX`) — ALL THREE `REFUTED`

Direct live REST + WebSocket + primary Terms/Docs probes saved in [`probe_2026_clobs.json`](raw/wave2/probe_2026_clobs.json), [`probe_2026_clobs_deep.json`](raw/wave2/probe_2026_clobs_deep.json), [`probe_2026_clobs_final.json`](raw/wave2/probe_2026_clobs_final.json), and [`evedex_metronome_audit.json`](raw/wave2/evedex_metronome_audit.json):

### 5A. Bulk (`bulk.trade`) — `REFUTED` (Hard AU Ban + 41/44 `$0`-Volume Tails)
- **Hard AU Stop (verbatim `https://bulk.trade/terms`):** *"A 'Prohibited Jurisdiction' refers to any of the following: Albania; **Australia**; Austria; Belgium; Cambodia; ..."* — explicitly bans Australian residents!
- **Dead Tail Markets (`[MEASURED]` across all 44 `/api/v1/ticker/{sym}` + `wss://mainnet-ws1.bulk.trade` `l2Snapshot`):** Total exchange 24h vol = `$5.09M` (`$8.10M` OI), of which **99.2% is ONLY 3 majors** (`SOL-USD $2.10M`, `BTC-USD $1.75M`, `ETH-USD $0.89M`) with synthetic **`0.002 / 0.007 / 0.159 bps`** spreads (`$52k–$247k` T5). **ALL 41 other markets (`AAPL-USD`, `NVDA-USD`, `TSLA-USD`, `HYPE-USD`, `MU-USD`, `LIT-USD`, `MON-USD`) have `$0.00` 24h volume and `$0.00` open interest** despite resting `0.76–1.67 bps` synthetic quotes! (Even with `0 bps` maker + ~25 ms taker speed bump, Australia is explicitly banned and all tails are dead.)

### 5B. EVEDEX (`evedex.com`) — `REFUTED` (Mathematical Proof of Synthetic Wash-Bot Metronome)
- **Live L2 + Trade-Tape Forensics (`exchange-api.evedex.com/api/market/{NAME}/deep` & `/recent-trades`, `N=36` trades per market):**
  - `ETHUSD` (`0.196 bps` spread, `$2.36M` T5, claims `$270M/day`): inter-trade `dt` strictly bounded in **`[0.400s, 1.797s]`** (`med = 0.946s`, `stdev = 0.434s`), and ALL 36 fills are strictly bounded in **`[$1,953.60, $5,067.71]`** (`med = $3,456.69`) — textbook `Uniform($2k, $5k)` @ ~1 Hz wash bot!
  - `NVDAUSD`, `AAPLUSD`, `OPENAIUSD` (totally unrelated equities + pre-IPO OpenAI): ALL THREE exhibit **identical synthetic `dt_med = 6.34s / 6.12s / 6.26s`, `dt_max = 10.4–11.1s`, `stdev = 2.29–2.62s` (`10.1–10.4 prints/min`)** in tiny bounded USD clips (`$8–$61`, `$18–$78`, `$1–$44`), while `TSLAUSD` runs at exactly 2× (`20.5 prints/min`) and `BTC/ETH/SOL` at exactly 6× (`60.7–66.8 prints/min`)!
  - Combined with `<= 1.5 bps` maker / `<= 4.5 bps` taker Tier-0 fees (`trading-fees.md`) and `0.16–0.84 bps` synthetic spreads on majors/NVDA/TSLA/OPENAI, EVEDEX is a **classic wash-traded mirage**. Do NOT build.

### 5C. Ondo Perps (`ondoperps.xyz`) — `REFUTED` (Opaque/Gated API + High Fees)
- `GET https://api.ondoperps.xyz/v1/markets` lists `89` enabled perps (`BTC-USD.P`, `AAPL-USD.P`, etc.) and `25` enabled spot pairs (`SPYon-USDC` is **`disabled: true`**, `makerFee = 2.0 bps` / `takerFee = 6.0 bps`).
- **Zero public orderbook, ticker, or trade data:** `14/14` unauthenticated REST routes (`/v1/orderbook`, `/v1/trades`, `/v1/tickers`, `/v1/perps/markets`, `/openapi.json`, etc.) returned **`404`**, `wss://api.ondoperps.xyz/v1/ws` returned **`404`**, `ws.ondoperps.xyz` returned **`NXDOMAIN`**, and `ondoperps.xyz/terms` returned **`404`**. Per API specs, market data/execution requires gated JWT / `X-API-KEY-ID`. Reject until transparent public L2/trade feeds and verified AU ToS exist.

---

## Wave 2A Script & Raw Artifact Inventory

### Scripts (`research/cex/scripts/wave2/`)
- [`tokyo_core2_probe.py`](scripts/wave2/tokyo_core2_probe.py) — Pure-stdlib Tokyo EC2 `--cpu 2` probe: GRVT DNS/CIDR/TCP/TLS/REST/WS-ping + Hyperliquid 30s `api`/`api-ui`/`api2` stability benchmark.
- [`primary_docs_and_fees.py`](scripts/wave2/primary_docs_and_fees.py) — Primary doc fetcher + live Hyperliquid `userFees`/`perpDexs`/`metaAndAssetCtxs` fee-formula calculator + Lighter `orderBookDetails`.
- [`fetch_primary_tos_and_fees.py`](scripts/wave2/fetch_primary_tos_and_fees.py) — Verbatim official Markdown/HTML fetcher (`llms.txt` & sitemaps) for GRVT, Hyperliquid, Lighter, Extended, Independent Reserve, Bulk, EVEDEX.
- [`probe_live_pockets_1_to_4.py`](scripts/wave2/probe_live_pockets_1_to_4.py) — Concurrent live read-only market verifier: GRVT 60s (`N=7`), Hyperliquid HIP-3 60s (`N=6`), Lighter 30s (`N=4`), Extended 30s (`N=4`) + XTEN hedge check, and AU CLOBs 90s (`N=10`) `XRP-AUD` persistence.
- [`probe_2026_clobs.py`](scripts/wave2/probe_2026_clobs.py), [`probe_2026_clobs_deep.py`](scripts/wave2/probe_2026_clobs_deep.py), [`probe_2026_clobs_final.py`](scripts/wave2/probe_2026_clobs_final.py) — Direct REST + WebSocket L2/trades + Terms probes for Bulk, Ondo Perps, and EVEDEX.

### Compact Raw Evidence (`research/cex/raw/wave2/`, all `< 250 KB`)
- [`tokyo_core2_grvt_hl.json`](raw/wave2/tokyo_core2_grvt_hl.json) (`14 KB`) — Tokyo EC2 core-2 GRVT DNS/REST/WS + Hyperliquid 30s 3-host stability raw timings.
- [`primary_docs_and_fees.json`](raw/wave2/primary_docs_and_fees.json) (`91 KB`) — Live Hyperliquid `userFees`, per-asset `growthMode`/`deployerFeeScale` audit, Lighter meta, and primary doc excerpts.
- [`primary_tos_and_fees_exact.json`](raw/wave2/primary_tos_and_fees_exact.json) (`243 KB`) — Verbatim official ToS, Restricted Jurisdictions, fee schedules, and Lighter volume-quota/account-type Markdown/HTML.
- [`live_pockets_1_to_4.json`](raw/wave2/live_pockets_1_to_4.json) (`49 KB`) — Live 60s GRVT, 60s HIP-3 crosses, 30s Lighter makers/prints, 30s Extended walks/prints, and 90s 10-snap AU `XRP-AUD` persistence.
- [`probe_2026_clobs.json`](raw/wave2/probe_2026_clobs.json) (`26 KB`), [`probe_2026_clobs_deep.json`](raw/wave2/probe_2026_clobs_deep.json) (`21 KB`), [`probe_2026_clobs_final.json`](raw/wave2/probe_2026_clobs_final.json) (`16 KB`), [`evedex_metronome_audit.json`](raw/wave2/evedex_metronome_audit.json) (`1.5 KB`) — Bulk AU ban + `$0`-vol census, Ondo `404` audit, and EVEDEX uniform-jitter wash-bot proof.
