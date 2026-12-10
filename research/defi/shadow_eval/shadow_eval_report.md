# Track 1 Empirical Shadow Evaluation & AU Accessibility Audit (`hip3_cross_dex` & `dln_evm_filler`)

- **Track:** Track 1 (`shadow-measure-hip3-dln`) — Read-Only Empirical Shadow Measurement & AU Accessibility Audit
- **Date / Capture Windows (UTC):** `2026-12-09`
  - **`hip3_cross_dex` live synchronized window:** `2026-12-09T23:04:02Z` → `2026-12-09T23:28:32Z` (`1,469.6s` = `24.5 min`, `N = 85` total snapshots, `63` clean full-universe snapshots across `27` qualifying pairs / `58` tracked coins)
  - **`dln_evm_filler` live synchronized window:** `2026-12-09T23:05:44Z` → `2026-12-09T23:28:47Z` (`1,383.6s` = `23.1 min`, `N = 90` synchronized polls, `7` new 6-chain EVM→EVM orders with contemporaneous HL + Binance spot prices) + `12.81h` (`2026-12-09T10:11Z` → `23:28Z`, `N = 107` total unique 6-chain EVM→EVM orders, `100%` detail-verified & creation-minute 1m-candle priced)
- **Git SHA:** `6dfb39d` (strictly read-only; zero edits outside `research/defi/shadow_eval/`, zero capital, zero private keys)
- **Vantage (`[MEASURED]`):** Local Sydney AU (`cloudflare trace: loc=AU, colo=SYD, warp=on`)
- **Epistemic Tags (per [`knowledge/README.md`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/knowledge/README.md)):**
  - **`[MEASURED]`** = Directly observed in live API polls, on-chain `eth_call` / receipt logs, or exact synchronized captures saved under `research/defi/shadow_eval/raw/`.
  - **`[ESTIMATE]`** = Capital-turn / monthly net PnL projections derived strictly from `[MEASURED]` live distributions.
  - **`[ASSUMPTION]`** = Unverified fee-tier (`0.9 / 0.3 bps` `growthMode`) or hypothetical access regime (exclusive DLN solver onboarding) explicitly flagged.

---

## Executive Verdict & Updated Monthly PnL Matrix

Our live synchronized shadow captures replace Wave 2's rough ranges with hard empirical distributions — and surface **one strategy-killing structural catch on `dln_evm_filler`** plus **sharp fee-regime bifurcation on `hip3_cross_dex`**:

1. **`hip3_cross_dex` — REAL EDGE, BUT FEE-REGIME BIFURCATED (`GO` AFTER MANDATORY `$10` LIVE FEE FILL):**
   - **27 overlapping USDC pairs** across `xyz`, `io`, and `para` passed strict live gates (`|oraclePx_A - oraclePx_B| <= 15 bps`, `growthMode == "enabled"` on both legs, `deployerFeeScale == 1.0`).
   - **Under Scenario A (`[MEASURED]` Tier-0 base fees `4.5 / 1.5 bps` → `18.0 bps` taker-taker RT / `15.0 bps` maker-taker RT):**
     - **Taker-taker basis-only is DEAD (`0.0%` of snapshots profitable on `26 / 27` pairs; `1.6%` on `MU` at `max = 18.04 bps`).**
     - **Persistent cross-DEX funding carry STILL WORKS at 14–30d holds:** Top liquid `100%`-persistence pairs (`ANT/ANTH` `50.5%`, `EWY` `25.6%`, `NBIS` `24.6%`, `NVDA` `22.7%`, `MU` `21.7%`, `CRCL` `19.7%` 24h APR) break even on `18.0 bps` RT fees in **`1.3–3.3 days`**, leaving **`+15.0%` to `+48.4%` net 1× APR** (`+21%` to `+68%` ROE at `1.4×` portfolio effective leverage).
     - **Passive maker-taker (ALO on `para` + IOC on `xyz`)** clears even `15.0 bps` RT fees on `72%–100%` of snapshots on thin `para` books (`NET`, `LRCX`, `CRWD`, `SMCI`, `STX`, `SMH`, `GLW`), but is **strictly volume-capped** (`$14k–$929k/day` total `para` volume) and requires resting-order lifecycle (`allow_maker_taker` is currently `false` in config).
   - **Under Scenario B (`[ASSUMPTION]` `growthMode` fees `0.9 / 0.3 bps` → `3.6 bps` TT RT / `3.0 bps` MT RT):**
     - **Taker-taker basis-only lights up across liquid `io` books:** `MU` (`59.4%` of snapshots profitable, `p50 = +4.52 bps`, `p95 = +11.68 bps`), `EWY` (`50.8%`), `NBIS` (`37.1%`), `NVDA` (`26.2%`, `$26.9M/d` `io` vol), `SNDK` (`25.0%`, `$7.05M/d` `io` vol).
     - **Delay survival (`[MEASURED]`):** Conditioned on `TT > 3.6 bps` (`N = 130 / 123 / 106`), edge retains **`58.6%` at `+15s` (`3.20 bps`)**, **`60.9%` at `+30s` (`3.35 bps`)**, and **`50.2%` at `+60s` (`2.81 bps`)** (`50.8% / 54.5% / 40.6%` still `> 3.6 bps` RT fee). Passive maker-taker (`N = 1,281`) retains **`97.4% / 97.1% / 93.8%`** across `+15s / +30s / +60s`.
2. **`dln_evm_filler` — CRITICAL KILL-GATE FOUND (`NO-GO` FOR PERMISSIONLESS DEPLOYMENT):**
   - **H13 Cross-Asset Margin Question SOLVED (`[MEASURED]`):** Yes, realized cross-asset gross margins ARE genuinely large (`+46.5` to `+111.8 bps` gross, `+28.1` to `+91.1 bps` net after gas, `5 bps` CEX hedge, `3 bps` rebalance, and live on-chain `deBridgeGate` + keeper unlock fees) — verified live on `$1,997` `Bsc:USDC -> HyperEvm:HYPE` (`+100.88 bps` gross at exact creation-minute HYPE `$63.9495`, `+73.77 bps` = `$14.73` net at `batch=1`, `+91.05 bps` = `$18.18` net at `batch=10`) and across all `N = 20` canonical cross-asset orders in `12.81h`.
   - **HOWEVER — FATAL STRUCTURAL CATCH (`[MEASURED]`):** Wave 2's `verify_04b_dln_deep_catch.py` read `d.get("orderStruct").get("allowedTakerDst")`, which is always `None` because `stats-api.dln.trade/api/Orders/{oid}` stores **`allowedTakerDst` at the top level**. Auditing **`107 / 107`** consecutive 6-chain EVM→EVM orders (`12.81h` + live window) proves **`106 / 107` (`99.07%`) set a NON-EMPTY exclusive `allowedTakerDst`** (`90.7%` locked exclusively to EIP-7702 EOA `0x555ce236c0220695b68341bc48c68d52210cc35b`, `5.6%` to `0x11339397...`, `2.8%` to `0xe547d2ee...`).
   - Verified **three ways**: (i) `106/107` API order records, (ii) Base on-chain `DlnSource.CreatedOrder` log (`0xbe9ca4a4f540...` literally encodes `0x555ce236...`), and (iii) calling deBridge's live public `dln/order/create-tx` API without any taker parameter **automatically injects `allowedTakerDst = 0x555ce236...` into `createOrder` calldata**. All 5 Wave 2 headline orders (`$129.8k BSC->Arb`, `$3.18k Poly->BSC`, `HyperEVM->Base:ETH`) were exclusive (`DlnDestination.sol` reverts `Unauthorized()` if `_order.allowedTakerDst != _unlockAuthority`).
   - Strictly permissionless flow across all 6 EVM chains combined was **`1 / 107` orders in `12.81 hours` (`0.078 orders/hr` = `~1.9 orders/day`, `$312` ticket, `$2.13–$2.16` net profit)** — yielding **`~$3–$15/month`** capturable profit!
3. **Hyperliquid AU / Tokyo Accessibility (`[MEASURED]` + Regulatory Nuance):**
   - **Physical & API Access (`[MEASURED]`):** Direct AU-IP requests (`loc=AU, colo=SYD`) return `HTTP 200` with zero geoblock across `api.hyperliquid.xyz/info`, `app.hyperliquid.xyz`, and `trade.xyz`. Core protocol and `xyz`/`io`/`para` HIP-3 DEXs require **zero KYC** and carry **no on-chain HIP-3* allowlist**.
   - **Terms & Legal Nuance:** Neither **Australia** nor **Japan** is explicitly named in Hyperliquid's or `trade.xyz`'s Restricted Territories list (which names the **US**, **Ontario/Canada**, **UK** on `trade.xyz`, and OFAC-sanctioned territories). **However**, under Australia's *Corporations Act 2001* (ASIC, post-30 Sep 2026 no-action expiry), equity perpetuals are unlicensed offshore derivatives; `trade.xyz`'s Terms include a catch-all local-law clause, and Japan's FSA restricts unlicensed leveraged derivatives locally. Operator legal sign-off is required before live scaling.

### Side-by-Side Updated Realistic Monthly Net PnL (`[ESTIMATE]` from `[MEASURED]` Live Distributions)

| Strategy & Regime | Wave 2 Prior Estimate (`$15k–$50k`) | Updated `$5k` Capital `[ESTIMATE]` | Updated `$25k` Capital `[ESTIMATE]` | Updated `$50k` Capital `[ESTIMATE]` | Blocking Gate / Verdict |
|---|---:|---:|---:|---:|---|
| **`hip3_cross_dex` — Scenario A (`4.5 / 1.5 bps` Base Fees `[MEASURED]`, Funding Carry Only, 14–30d holds)** | `$1.5k–$6.0k/mo` *(assumed `0.9/0.3`)* | **`$95–$220/mo`** (`23%–53%` APR) | **`$475–$1,050/mo`** (`23%–50%` APR) | **`$850–$1,850/mo`** (`20%–44%` APR) | **VIABLE** even without Growth Mode; Taker-Taker basis = `$0` |
| **`hip3_cross_dex` — Scenario B (`0.9 / 0.3 bps` Growth Mode `[ASSUMPTION]`, Funding + Active TT Basis + Selective MT)** | `$1.5k–$6.0k/mo` | **`$220–$520/mo`** (`53%–125%` APR) | **`$1,050–$2,400/mo`** (`50%–115%` APR) | **`$1,800–$3,900/mo`** (`43%–94%` APR) | **MANDATORY `$10` LIVE FILL** to verify `0.9/0.3 bps` before enabling active TT |
| **`dln_evm_filler` — Permissionless Reality Today (`allowedTakerDst == empty`, `0.93%` of flow `[MEASURED]`)** | `$1.5k–$8.0k/mo` *(missed `allowedTakerDst`)* | **`$0–$10/mo`** (`~0%` APR) | **`$0–$15/mo`** (`~0%` APR) | **`$0–$15/mo`** (`~0%` APR) | **NO-GO / KILL** (`99.07%` exclusive lock-in; `1` order in `12.81h`) |
| **`dln_evm_filler` — Conditional If Onboarded Into Exclusive RFQ / `allowedTakerDst` Routing (`[ASSUMPTION]`, `batch=10`, 20–40% share)** | `$1.5k–$8.0k/mo` | **`$120–$300/mo`** *(misses `>$5k` whale tickets)* | **`$550–$1,350/mo`** | **`$950–$2,400/mo`** | Requires deBridge private RFQ/solver onboarding (`0x555ce236` currently captures `91.6%` of fills) |

---

## 1. Live `hip3_cross_dex` 24.5-Minute Synchronized Shadow Audit (`[MEASURED]`)

### 1.1 Capture Parameters & Gate Filtering
- **Script:** [`capture_hip3_shadow.py`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/shadow_eval/scripts/capture_hip3_shadow.py)
- **Raw Captures:** [`hip3_shadow_snaps.jsonl`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/shadow_eval/raw/hip3_shadow_snaps.jsonl), [`hip3_shadow_meta.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/shadow_eval/raw/hip3_shadow_meta.json)
- **Window:** `2026-12-09T23:04:02Z` → `2026-12-09T23:28:32Z` (`1,469.64s`, `N = 85` total snapshots, median interval `13.0s`; `63` clean full-universe snapshots with `>=50/58` books & contexts due to two brief public-API timeout bursts around `snap=30` and `snap=50`, logged explicitly without zero-coercion).
- **Measured Base Fees (`userFees`):** `userCrossRate = 0.00045` (`4.50 bps` taker), `userAddRate = 0.00015` (`1.50 bps` maker).
- **Universe Discovery (`[MEASURED]`):** Found **`40`** overlapping pairs across `xyz`, `io`, and `para` (including `ANTH -> ANT` alias):
  - **11 pairs hard-rejected at startup** for `|oraclePx_A - oraclePx_B| > 50 bps` or `growthMode != "enabled"` (`xyz:AMD`/`io:AMD` `3,124 bps`, `xyz:ANT`/`io:ANTH` `166,210 bps` scale mismatch, `xyz:GOLD`/`io:GOLD`, `xyz:H100`, `xyz:CAMBRICON`, `xyz:INNOLIGHT`, `xyz:MELI`, `xyz:TENCENT`).
  - **2 tracked pairs never passed `<= 15 bps` oracle parity during capture:** `xyz:RDDT <-> para:RDDT` (`20.4 bps`) and `xyz:SKHX <-> io:SKHX` (`24.3 bps`).
  - **`27` qualifying pairs** passed ALL hard gates (`|oraclePx_A - oraclePx_B| <= 15 bps`, `growthMode == "enabled"` on both legs, `deployerFeeScale == "1.0"`, not delisted) across `N = 31..65` valid synchronized snapshots each.

### 1.2 Full 27-Pair Empirical Distribution & Scenario A vs Scenario B Comparison (`[MEASURED]`)

- **TT Gross (bps):** Best executable taker-taker cross `max((bid_B - ask_A)/ask_A, (bid_A - ask_B)/ask_B) * 1e4`.
- **MT Gross (bps):** Passive ALO limit at BBO on thinner DEX (`io`/`para`) hedged via IOC on `xyz`: `max((ask_B - ask_A)/ask_A, (bid_A - bid_B)/bid_B) * 1e4`.
- **Scenario A (Tier-0 Base `4.5 / 1.5 bps` `[MEASURED]`):** TT RT fee = **`18.0 bps`**; MT entry + TT exit = **`15.0 bps`**.
- **Scenario B (`growthMode` `0.9 / 0.3 bps` `[ASSUMPTION]`):** TT RT fee = **`3.6 bps`**; MT entry + TT exit = **`3.0 bps`**.

| Pair (`A <-> B`) | `N` | TT Gross `p50 / p95 / max` (bps) | MT Gross `p50 / p95` (bps) | Spread `A / B` `p50` (bps) | 24h Funding APR (daily bps, persist) | Scen A (`4.5/1.5`) `% Prof` `TT / TT+F / MT` | Scen A Fund BE Days (`14d` Net APR) | Scen B (`0.9/0.3`) `% Prof` `TT / TT+F / MT` | Scen B Fund BE Days (`14d` Net APR) | TOB `A / B` `p50` (`$`) | T5 Min (`$`) | `B` 24h Vol (`$`) | BBO Chg `A / B` |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `xyz:SMH <-> para:SMH` | 63 | `-45.6 / -19.4 / -16.1` | `116.3 / 224.2` | `8.8 / 214.4` | `-108.6%` (`29.8`, `92%`) | `0.0 / 0.0 / 100.0` | `0.6d` (`+103.9%`) | `0.0 / 1.6 / 100.0` | `0.1d` (`+107.7%`) | `$200 / $102` | `$3.5k` | `$14k` | `82% / 90%` |
| `xyz:SMCI <-> para:SMCI` | 65 | `-11.6 / +2.8 / +6.2` | `16.5 / 24.3` | `37.9 / 28.9` | `+91.8%` (`25.2`, `58%`) | `0.0 / 0.0 / 53.8` | `0.7d` (`+87.1%`) | `4.6 / 0.0 / 98.5` | `0.1d` (`+90.9%`) | `$201 / $6.0k` | `$11.6k` | `$24k` | `92% / 30%` |
| `xyz:STX <-> para:STX` | 52 | `-60.6 / -45.4 / -34.5` | `42.9 / 88.0` | `83.2 / 101.7` | `-74.8%` (`20.5`, `73%`) | `0.0 / 0.0 / 86.5` | `0.9d` (`+70.1%`) | `0.0 / 0.0 / 100.0` | `0.2d` (`+73.9%`) | `$54 / $201` | `$6.3k` | `$94k` | `69% / 90%` |
| `xyz:TTWO <-> para:TTWO` | 60 | `-7.1 / +0.4 / +0.8` | `13.0 / 20.0` | `7.1 / 19.6` | `+57.5%` (`15.8`, `67%`) | `0.0 / 0.0 / 26.7` | `1.1d` (`+52.8%`) | `0.0 / 86.7 / 100.0` | `0.2d` (`+56.6%`) | `$240 / $14` | `$3.3k` | `$67k` | `66% / 22%` |
| **`xyz:ANT <-> para:ANTH`** | 65 | `0.0 / +2.5 / +3.3` | `9.2 / 14.8` | `0.8 / 10.0` | **`-50.5%` (`13.8`, `100%`)** | `0.0 / 0.0 / 6.2` | **`1.3d` (`+45.8%`)** | `0.0 / 100.0 / 100.0` | **`0.3d` (`+49.6%`)** | `$1.4k / $3.1k` | **`$16.0k`** | `$110k` | `86% / 97%` |
| `xyz:GLW <-> para:GLW` | 60 | `-35.1 / -11.7 / -9.9` | `49.1 / 196.1` | `9.1 / 96.8` | `+37.3%` (`10.2`, `71%`) | `0.0 / 0.0 / 100.0` | `1.8d` (`+32.6%`) | `0.0 / 0.0 / 100.0` | `0.4d` (`+36.3%`) | `$1.0k / $201` | `$4.0k` | `$32k` | `80% / 24%` |
| `xyz:DRAM <-> io:DRAM` | 31 | `-0.9 / +1.9 / +2.4` | `3.1 / 6.8` | `0.7 / 3.6` | `-32.0%` (`8.8`, `29%`) | `0.0 / 0.0 / 0.0` | `2.1d` (`+27.3%`) | `0.0 / 74.2 / 54.8` | `0.4d` (`+31.1%`) | `$346 / $198` | `$3.7k` | `$3.44M` | `100% / 100%` |
| `xyz:LRCX <-> para:LRCX` | 61 | `-20.1 / -8.8 / -6.7` | `31.4 / 45.1` | `17.5 / 57.2` | `+31.6%` (`8.7`, `83%`) | `0.0 / 0.0 / 100.0` | `2.1d` (`+26.9%`) | `0.0 / 0.0 / 100.0` | `0.4d` (`+30.7%`) | `$1.0k / $199` | `$5.2k` | `$101k` | `93% / 50%` |
| `xyz:SOXL <-> io:SOXL` | 64 | `-4.1 / +7.2 / +11.0` | `21.2 / 34.5` | `0.4 / 25.1` | `+31.4%` (`8.6`, `62%`) | `0.0 / 0.0 / 84.4` | `2.1d` (`+26.7%`) | `12.5 / 1.6 / 100.0` | `0.4d` (`+30.5%`) | `$1.5k / $114` | `$3.8k` | `$911k` | `100% / 100%` |
| **`xyz:EWY <-> io:EWY`** | 63 | **`+4.0 / +6.6 / +8.6`** | `8.0 / 12.6` | `1.3 / 4.6` | **`+25.6%` (`7.0`, `100%`)** | `0.0 / 0.0 / 0.0` | **`2.6d` (`+20.9%`)** | **`50.8 / 100.0 / 100.0`** | **`0.5d` (`+24.6%`)** | `$1.0k / $786` | **`$16.3k`** | `$297k` | `95% / 69%` |
| **`xyz:NBIS <-> io:NBIS`** | 62 | **`+2.9 / +5.9 / +10.8`** | `6.9 / 9.8` | `1.5 / 3.9` | **`-24.6%` (`6.7`, `100%`)** | `0.0 / 0.0 / 0.0` | **`2.7d` (`+19.9%`)** | **`37.1 / 93.5 / 93.5`** | **`0.5d` (`+23.6%`)** | `$833 / $82` | **`$19.7k`** | **`$3.59M`** | `98% / 97%` |
| **`xyz:NVDA <-> io:NVDA`** | 65 | **`+2.2 / +6.5 / +12.5`** | `3.7 / 8.1` | `0.7 / 1.5` | **`+22.7%` (`6.2`, `100%`)** | `0.0 / 1.5 / 0.0` | **`2.9d` (`+18.0%`)** | **`26.2 / 95.4 / 53.8`** | **`0.6d` (`+21.7%`)** | **`$4.5k / $596`** | **`$54.1k`** | **`$26.94M`** | `98% / 100%` |
| **`xyz:MU <-> io:MU`** | 64 | **`+4.5 / +11.7 / +18.0`** | `11.5 / 18.2` | `0.8 / 7.0` | **`+21.7%` (`5.9`, `100%`)** | `1.6 / 6.2 / 9.4` | **`3.0d` (`+17.0%`)** | **`59.4 / 98.4 / 98.4`** | **`0.6d` (`+20.7%`)** | `$986 / $120` | `$7.4k` | **`$1.62M`** | `98% / 100%` |
| `xyz:NET <-> para:NET` | 64 | `-7.7 / -1.6 / +0.9` | `17.2 / 25.3` | `4.5 / 24.6` | `+21.4%` (`5.9`, `75%`) | `0.0 / 0.0 / 71.9` | `3.1d` (`+16.8%`) | `0.0 / 6.2 / 100.0` | `0.6d` (`+20.5%`) | `$348 / $98` | `$3.3k` | `$929k` | `87% / 30%` |
| `xyz:CRCL <-> io:CRCL` | 62 | `-2.2 / +0.2 / +1.0` | `3.2 / 8.6` | `1.4 / 4.6` | `+19.7%` (`5.4`, `92%`) | `0.0 / 0.0 / 0.0` | `3.3d` (`+15.0%`) | `0.0 / 12.9 / 62.9` | `0.7d` (`+18.7%`) | `$244 / $2.9k` | `$4.9k` | `$408k` | `100% / 100%` |
| `xyz:SOXS <-> io:SOXS` | 52 | `-19.2 / -1.4 / +4.1` | `50.4 / 83.1` | `3.9 / 69.1` | `+12.6%` (`3.4`, `67%`) | `0.0 / 0.0 / 100.0` | `5.2d` (`+7.9%`) | `1.9 / 3.8 / 100.0` | `1.0d` (`+11.6%`) | `$365 / $2.8k` | `$7.9k` | `$175k` | `100% / 100%` |
| `xyz:META <-> io:META` | 64 | `+1.2 / +4.1 / +4.8` | `2.9 / 5.2` | `1.1 / 1.8` | `+12.3%` (`3.4`, `100%`) | `0.0 / 0.0 / 0.0` | `5.3d` (`+7.6%`) | `9.4 / 60.9 / 48.4` | `1.1d` (`+11.4%`) | `$300 / $24` | `$9.1k` | `$195k` | `97% / 67%` |
| `xyz:CRWD <-> para:CRWD` | 64 | `-16.7 / -10.5 / -8.4` | `27.1 / 43.2` | `5.2 / 45.8` | `-11.6%` (`3.2`, `67%`) | `0.0 / 0.0 / 89.1` | `5.7d` (`+6.9%`) | `0.0 / 0.0 / 100.0` | `1.1d` (`+10.7%`) | `$388 / $129` | `$7.2k` | `$63k` | `92% / 52%` |
| `xyz:INTC <-> io:INTC` | 62 | `-3.9 / +1.2 / +5.9` | `9.5 / 15.6` | `0.9 / 14.2` | `+10.1%` (`2.8`, `100%`) | `0.0 / 0.0 / 8.1` | `6.5d` (`+5.4%`) | `1.6 / 9.7 / 100.0` | `1.3d` (`+9.1%`) | `$697 / $4.0k` | `$6.0k` | `$422k` | `98% / 97%` |
| `xyz:GOOGL <-> io:GOOGL` | 64 | `-1.1 / +1.4 / +2.5` | `3.7 / 6.3` | `0.3 / 4.4` | `+9.4%` (`2.6`, `96%`) | `0.0 / 0.0 / 0.0` | `7.0d` (`+4.7%`) | `0.0 / 15.6 / 73.4` | `1.4d` (`+8.4%`) | `$1.0k / $4.9k` | `$20.3k` | `$256k` | `92% / 95%` |
| `xyz:AAPL <-> io:AAPL` | 64 | `+1.1 / +4.0 / +4.9` | `5.1 / 7.4` | `0.3 / 3.7` | `+7.7%` (`2.1`, `100%`) | `0.0 / 0.0 / 0.0` | `8.6d` (`+3.0%`) | `12.5 / 35.9 / 78.1` | `1.7d` (`+6.8%`) | `$531 / $509` | `$8.5k` | `$854k` | `79% / 59%` |
| `xyz:AAOI <-> para:AAOI` | 60 | `-18.1 / -7.0 / -1.8` | `41.8 / 85.6` | `6.8 / 61.9` | `+7.4%` (`2.0`, `92%`) | `0.0 / 0.0 / 96.7` | `8.9d` (`+2.7%`) | `0.0 / 0.0 / 100.0` | `1.8d` (`+6.4%`) | `$1.0k / $201` | `$7.7k` | `$23k` | `100% / 98%` |
| `xyz:UNITREE <-> para:UNITREE` | 64 | `-5.5 / -3.8 / -1.8` | `7.3 / 9.2` | `1.8 / 12.8` | `+7.3%` (`2.0`, `50%`) | `0.0 / 0.0 / 0.0` | `9.0d` (`+2.6%`) | `0.0 / 0.0 / 100.0` | `1.8d` (`+6.4%`) | `$709 / $1.1k` | `$5.8k` | `$1.06M` | `75% / 67%` |
| `xyz:SNDK <-> io:SNDK` | 64 | **`+1.6 / +8.5 / +13.6`** | `4.3 / 10.6` | `0.8 / 3.2` | `+4.0%` (`1.1`, `100%`) | `0.0 / 0.0 / 1.6` | `16.4d` (`-0.7%`) | **`25.0 / 34.4 / 79.7`** | `3.3d` (`+3.1%`) | `$266 / $564` | `$7.9k` | **`$7.05M`** | `100% / 95%` |
| `xyz:IREN <-> para:IREN` | 65 | `-27.5 / -15.0 / -4.1` | `48.9 / 96.6` | `2.1 / 84.7` | `+3.3%` (`0.9`, `67%`) | `0.0 / 0.0 / 100.0` | `19.8d` (`-1.4%`) | `0.0 / 0.0 / 100.0` | `4.0d` (`+2.4%`) | `$25 / $103` | `$4.4k` | `$191k` | `98% / 78%` |
| `xyz:AVGO <-> para:AVGO` | 65 | `-31.0 / -17.9 / -10.9` | `38.7 / 49.4` | `2.7 / 71.7` | `-2.2%` (`0.6`, `21%`) | `0.0 / 0.0 / 100.0` | `29.6d` (`-2.5%`) | `0.0 / 0.0 / 100.0` | `5.9d` (`+1.3%`) | `$1.0k / $5.0k` | `$6.9k` | `$26k` | `100% / 72%` |
| `xyz:COHR <-> para:COHR` | 55 | `-28.2 / -17.4 / -14.6` | `-1.6 / 13.3` | `49.6 / 29.0` | `+1.9%` (`0.5`, `77%`) | `0.0 / 0.0 / 3.6` | `33.6d` (`-2.8%`) | `0.0 / 0.0 / 30.9` | `6.7d` (`+1.0%`) | `$50 / $15` | `$9.7k` | `$214k` | `91% / 80%` |

### 1.3 Exact `+15s` / `+30s` / `+60s` Delay Decay & Quote Update Dynamics (`[MEASURED]`)

Conditioned on every snapshot `t` where an actionable cross fired, we measured the **realized executable spread in the exact same trade direction** at `t + 15s` (~1 snap), `t + 30s` (~2 snaps), and `t + 60s` (~5 snaps):

| Signal Conditioning | Horizon | Sample `N` | `t0` Mean / `p50` (bps) | `t + Δ` Mean / `p50` (bps) | Edge Retention (`%`) | Still `> 0 bps` (`%`) | Still `> RT Fee` (`%`) |
|---|---|---:|---:|---:|---:|---:|---:|
| **Taker-Taker `> 0 bps`** | `+15s` | `410` | `2.89 / 2.21` | `1.92 / 1.96` | **`66.4%`** | `78.8%` | `78.8%` |
| **Taker-Taker `> 0 bps`** | `+30s` | `374` | `2.95 / 2.29` | `1.95 / 1.99` | **`66.2%`** | `78.6%` | `78.6%` |
| **Taker-Taker `> 0 bps`** | `+60s` | `328` | `2.97 / 2.30` | `1.95 / 1.97` | **`65.8%`** | `78.0%` | `78.0%` |
| **Taker-Taker `> 3.6 bps` (Scen B)** | `+15s` | `130` | `5.46 / 4.89` | `3.20 / 3.73` | **`58.6%`** | `85.4%` | **`50.8%`** |
| **Taker-Taker `> 3.6 bps` (Scen B)** | `+30s` | `123` | `5.51 / 4.89` | `3.35 / 3.90` | **`60.9%`** | `86.2%` | **`54.5%`** |
| **Taker-Taker `> 3.6 bps` (Scen B)** | `+60s` | `106` | `5.59 / 5.10` | `2.81 / 2.93` | **`50.2%`** | `86.8%` | **`40.6%`** |
| **Passive Maker-Taker `> 3.0 bps` (Scen B)** | `+15s` | `1,281` | `25.55 / 13.90` | `24.90 / 13.75` | **`97.4%`** | `98.7%` | **`93.0%`** |
| **Passive Maker-Taker `> 3.0 bps` (Scen B)** | `+30s` | `1,172` | `25.56 / 13.90` | `24.83 / 13.62` | **`97.1%`** | `98.6%` | **`93.5%`** |
| **Passive Maker-Taker `> 3.0 bps` (Scen B)** | `+60s` | `1,029` | `25.00 / 13.79` | `23.45 / 13.03` | **`93.8%`** | `98.3%` | **`92.6%`** |

- **Quote Update Frequency (`[MEASURED]`):** Liquid `xyz`/`io` books (`NVDA`, `MU`, `NBIS`, `SNDK`, `DRAM`, `SOXL`) update BBO on **`95%–100%`** of consecutive 13s snapshots (`>= 2.9–3.0` distinct book timestamps/min, hitting our poll Nyquist rate; true tick cadence is sub-second). Thin `para` books (`SMCI`, `TTWO`, `GLW`, `NET`) change BBO on only **`22%–30%`** of 13s snaps (`~1–1.5` BBO updates/min), confirming slow passive market-maker refresh.
- **Structural Takeaway:** Even with `+30s` latency, **`>54%` of Scenario B taker-taker signals remain profitable above `3.6 bps` RT fees** — confirming zero need for microsecond colo; sub-second Hyperliquid WS racing easily captures this edge.

### 1.4 Realistic `hip3_cross_dex` Monthly Net PnL Model (`$5k` vs `$25k` vs `$50k`, `[ESTIMATE]`)

Enforcing `config/defi_hip3_cross_dex.example.yaml` risk bounds (`30%` idle USDC reserve → `70%` deployed across `xyz`/`io`/`para`; `2.0×` effective isolated leverage → **`1.4×` gross notional-per-leg per `$1` equity**, max `<= 50%` of TOB/T5 depth so we don't move thin books):

- **Scenario A (`4.5 / 1.5 bps` Base Fees `[MEASURED]` — Funding Carry Basket Only):**
  - Core liquid `92%–100%`-persistence basket (`NVDA`, `NBIS`, `MU`, `EWY`, `ANT/ANTH`, `CRCL`): weighted gross funding spread `~25%–35%` APR; 14–30d average rotation costs `2.2%–4.7%` APR in `18 bps` RT fees → **`~20%–31%` net 1× APR** → **`~28%–43%` net ROE** at `1.4×` portfolio leverage (compression at `$50k` because `T5` depth limits `ANT/ANTH`, `MU`, `CRCL` sizing to `$3k–$8k`/leg, pushing extra capital into `$54k`-deep `NVDA` at `18%–20.5%` net 1× APR).
  - **`$5k`:** `$95–$220/mo` (`23%–53%` APR) | **`$25k`:** `$475–$1,050/mo` (`23%–50%` APR) | **`$50k`:** `$850–$1,850/mo` (`20%–44%` APR).
- **Scenario B (`0.9 / 0.3 bps` Growth Mode `[ASSUMPTION]` — Funding Carry + Active TT Basis Re-Harvest on `io` + Selective MT):**
  - Funding carry net 1× APR rises `+3.7%` (`3.6 bps` vs `18.0 bps` RT) → `$125–$260/mo` (`$5k`), `$620–$1,250/mo` (`$25k`), `$1,100–$2,150/mo` (`$50k`).
  - Active Taker-Taker basis harvesting on `MU`, `EWY`, `NBIS`, `NVDA`, `SNDK` (capturing `2–5 bps` net per cycle on `$500–$4k` depth-capped tickets, `3–8` round-trips/day across the 5 pairs = `$15k–$120k/day` turnover, **note: strictly below Wave 2's `$100k–$300k/d` because `TOB` on `io` is `$82–$786`!**) adds **`$95–$260/mo` (`$5k`)**, **`$430–$1,150/mo` (`$25k`)**, **`$700–$1,750/mo` (`$50k`)**.
  - **Combined Scenario B:** **`$5k`: `$220–$520/mo`** | **`$25k`: `$1,050–$2,400/mo`** | **`$50k`: `$1,800–$3,900/mo`**.

---

## 2. Live `dln_evm_filler` Synchronized Shadow Audit & H13 Resolution (`[MEASURED]`)

### 2.1 Capture Parameters, Live On-Chain Fees & CEX Price Sync
- **Scripts:** [`capture_dln_shadow.py`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/shadow_eval/scripts/capture_dln_shadow.py), [`fetch_dln_onchain_fees.py`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/shadow_eval/scripts/fetch_dln_onchain_fees.py), [`enrich_dln_baseline_candles.py`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/shadow_eval/scripts/enrich_dln_baseline_candles.py)
- **Raw Captures:** [`dln_shadow_polls.jsonl`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/shadow_eval/raw/dln_shadow_polls.jsonl), [`dln_shadow_orders_live.jsonl`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/shadow_eval/raw/dln_shadow_orders_live.jsonl), [`dln_baseline_100_priced.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/shadow_eval/raw/dln_baseline_100_priced.json), [`dln_onchain_fees_verified.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/shadow_eval/raw/dln_onchain_fees_verified.json)
- **Live Synchronized CEX Cross-Check (`N = 64` paired polls):** Hyperliquid `allMids` vs Binance spot `bookTicker` mid divergence was `p50 = 6.60 bps` (`ETH`), `6.25 bps` (`BTC`), `5.09 bps` (`BNB`), `6.94 bps` (`AVAX`), and `11.10 bps` (`POL`) — reflecting HL perp-spot basis (important: cross-asset orders hedged on HL perps must price against HL perp mids, not Binance spot!).

#### Live On-Chain Verified `deBridgeGate` & Gas Costs (`[MEASURED]`, `2026-12-09T23:14Z`)

| Chain (DLN ID) | Verified `deBridgeGate` | `globalFixedNativeFee()` (`0x35087f0a`) | Gate Fee USD (Live Mid) | `unlock_execution_fee` (Config) | Live `eth_gasPrice` | Fulfill Gas (`350k`) + L1 Fee | `maxBatch` (`0xa3a9eee6`) |
|---|---|---:|---:|---:|---:|---:|---:|
| **Arbitrum (`42161`)** | `0x43de2d77...98aa` | `0.001 ETH` | `$1.51` | `0.0002 ETH` (`$0.30`) | `0.020 gwei` | `$0.041` | `50` |
| **Base (`8453`)** | `0xc1656b63...bcbf` | `0.001 ETH` | `$1.51` | `0.0002 ETH` (`$0.30`) | `0.006 gwei` | `$0.018` | `50` |
| **BSC (`56`)** | `0x43de2d77...98aa` | `0.005 BNB` | `$2.29` | `0.001 BNB` (`$0.46`) | `0.050 gwei` | `$0.008` | `50` |
| **Polygon (`137`)** | `0x43de2d77...98aa` | `0.500 POL` | `$0.031` | `0.100 POL` (`$0.006`) | `280.0 gwei` | `$0.006` | `50` |
| **Avalanche (`43114`)** | `0x43de2d77...98aa` | `0.050 AVAX` | `$0.29` | `0.020 AVAX` (`$0.12`) | `7.50 gwei` | `$0.015` | `50` |
| **HyperEVM (`100000022`)** | `0x43de2d77...98aa` | `0.050 HYPE` | `$3.20` | `0.010 HYPE` (`$0.64`) | `0.118 gwei` | `$0.003` | `50` |

### 2.2 CRITICAL BLOCKING DISCOVERY — `99.07%` Exclusive `allowedTakerDst` Lock-In (`[MEASURED]`)

Our audit uncovered a critical schema error in Wave 2 (`verify_04b_dln_deep_catch.py` line 128 queried `d.get("orderStruct").get("allowedTakerDst")`, which is always `None` because `/api/Orders/{oid}` returns **`allowedTakerDst` at the top level**). Re-auditing all **`107 / 107`** 6-chain EVM→EVM orders (`12.81h` + live window) with full detail fetches proves:

| Metric (`N = 107` 6-Chain EVM→EVM Orders over `12.81h`) | Measured Value `[MEASURED]` | Impact on `dln_evm_filler` |
|---|---:|---|
| **Total 6-Chain Arrival Rate** | **`8.35 orders/hr`** (`$370,180` canonical vol / `12.81h` = `$28.9k/hr`) | Much thinner total EVM volume than assumed |
| **Non-Canonical Token Orders Excluded** | `20 / 107` (`18.7%`: `pUSD`, `OWB`, `PORTAL`, `BMT`, `JOE`, `STRN`, etc.) | `87 / 107` (`81.3%`) canonical `NoExtCall` |
| **Exclusive `allowedTakerDst != empty`** | **`106 / 107` (`99.07%`)** | **`DlnDestination.sol` reverts `Unauthorized()` for any other `_unlockAuthority`** |
| — Locked to `0x555ce236c0220695b68341bc48c68d52210cc35b` | **`97 / 107` (`90.65%`)** | EIP-7702 delegated EOA (`0xef0100000000009b1d0af...`); auto-injected by `dln/order/create-tx`! |
| — Locked to `0x11339397e4aa00814799197aa28438096d34c266` | `6 / 107` (`5.61%`) | Exclusive taker #2 |
| — Locked to `0xe547d2eed6dd60796013b485d284c17da1194c82` | `3 / 107` (`2.80%`) | Exclusive taker #3 |
| **Strictly Permissionless (`allowedTakerDst == empty`)** | **`1 / 107` (`0.93%`)** | **`0.078 orders/hr` (`~1.9 orders/day`) across all 6 EVM chains!** |
| **Active Fulfillers (`taker` vs `fulfilled_initiator`)** | `4` takers (`HHI = 0.462`), **`4` initiators (`HHI = 0.842`)** | `0x555ce236...` initiates **`98 / 107` (`91.6%`)** of fills (routing 57 via helper contract `0x663dc15d...`) |
| **Fill Latency (`creationTimestamp -> fulfilledTimestamp`)** | **`p50 = 3.0s`, `p90 = 6.0s`, `p95 = 7.7s`, `max = 12s`** | Even the 1 permissionless order (`HyperEvm:USDC -> Poly:USDC`, `$312`) was filled by `0x555ce236...` in `11s` |

- **Three Independent On-Chain Proofs (`[MEASURED]`):**
  1. **Base Origin-Chain Receipt Log:** Tx `0xbe9ca4a4f540...` (order `0xf3f70a642400...`) on `DlnSource` (`0xeF4fB24a...`) literally encodes `0x555ce236c0220695b68341bc48c68d52210cc35b` inside the on-chain `CreatedOrder` log.
  2. **Live `create-tx` API Injection:** Calling `https://dln.debridge.finance/v1.0/dln/order/create-tx` for `$1,000 Arb:USDC -> Base:ETH` with **zero** taker parameter returns `2,122`-char calldata containing `555ce236c0220695b68341bc48c68d52210cc35b` injected by default.
  3. **All 5 Wave 2 Headline Orders Re-Audited:** `0x2f4db02fa7c1` (`$129.8k BSC->Arb`), `0xd1a51bdd3e44` (`$3.18k Poly->BSC`), `0xef2b233890c8` (`$430 HyperEVM->Arb`), `0x1f8bfb57d91a` (`$938 HyperEVM->Base:ETH`), and `0x58a5d7d953d9` (`$1,704 HyperEVM->Base:ETH`) **ALL had `allowedTakerDst = 0x555ce236...`** — zero were permissionless.

### 2.3 Live-Window Synchronized Orders (`23.1 min`, `N = 7`) & Full `12.81h` Economics (`N = 87` Canonical, Solving H13)

#### Table A — All `7` Live-Window 6-Chain EVM Orders (Exact Contemporaneous Spot Prices Embedded)

| Order ID | Corridor | Size (`$`) | Cross-Asset | Permissionless | Gross Margin (bps) | `batch=1` Net (bps / `$`) | `batch=10` Net (bps / `$`) | Fill (s) | Price Sync |
|---|---|---:|:---:|:---:|---:|---:|---:|---:|---|
| `0x326594eaac49` | `Bsc:USDC -> HyperEvm:HYPE` | `$1,997.22` | **YES** | **NO** (`0x555c`) | **`+100.88`** *(exact 1m HYPE `$63.95`; `+120.2` at `-68s` poll)* | **`+73.77` (`+$14.73`)** | **`+91.05` (`+$18.18`)** | `5s` | Poll `-68s` + exact 1m verify |
| `0xdf0fa4bfd7a3` | `Arbitrum:USDC -> Base:USDC` | `$599.09` | No | **NO** (`0x555c`) | `+7.49` | `-26.87` (`-$1.61`) | `+1.08` (`+$0.06`) | `2s` | `same_poll` (`+10.5s` lag) |
| `0x082cf5b94803` | `Bsc:USDC -> Base:PORTAL` | `$214.03` | Non-canon | **NO** (`0x555c`) | *(excluded: non-canonical `PORTAL`)* | — | — | `3s` | `same_poll` |
| `0xeee530266acf` | `HyperEvm:USDC -> Arb:USDC` | `$51.55` | No | **NO** (`0x555c`) | `+41.22` | `-327.23` (`-$1.69`) | `-5.49` (`-$0.03`) | `3s` | Poll `-68s` (stable) |
| `0xd4ac4146c114` | `Arbitrum:ETH -> Base:ETH` | `$15.28` | No | **NO** (`0x555c`) | `+143.53` | `-1,089.9` (`-$1.66`) | `+6.71` (`+$0.01`) | `3s` | `same_poll` (`+9.5s` lag) |
| `0x61850ede9d3f` | `Bsc:USDC -> Arbitrum:ETH` | `$9.21` | **YES** | **NO** (`0x555c`) | `+308.21` (`Bn: +301.1`) | `-1,751.4` (`-$1.61`) | `+55.06` (`+$0.05`) | `1s` | `same_poll` (`+11.5s` lag) |
| `0xbc4005679813` | `Arbitrum:USDC -> Bsc:USDT` | `$3.00` | No | **NO** (`0xe547`) | `-722.12` | `-10,043` (`-$3.01`) | `-1,682` (`-$0.50`) | `1s` | `same_poll` (`+7.5s` lag) |

#### Table B — Full `12.81h` (`N = 87` Canonical `NoExtCall` Orders) Net Margin Decomposition (`batch=1` vs `batch=10`)

Costs deducted on every order: destination fulfill gas (`350k` gas + L1 fee) + unlock/claim gas + CEX perp hedge (`5 bps` cross-asset / `0 bps` same-asset) + `deBridgeGate.globalFixedNativeFee()` amortized (`/1` or `/10`) + `unlock_execution_fee_wei` amortized (`/1` or `/10`) + `3 bps` rebalance reserve. Profitability floor matches config (`>= $250` notional AND `net >= max($1.50, 12 bps)`).

| Order Slice (`12.81h` Combined) | `N` | Total Vol (`$`) | Gross `p50 / p90` (bps) | `batch=1` Net `p50 / p90` (bps) | `batch=1` Prof Count / Net `$` | `batch=10` Net `p50 / p90` (bps) | `batch=10` Prof Count / Net `$` |
|---|---:|---:|---:|---:|---:|---:|---:|
| **Strictly Permissionless (`allowedTakerDst == empty`)** | **`1`** | **`$312`** | **`+72.6 / +72.6`** | **`+68.1 / +68.1`** | **`1` (`+$2.13`)** | **`+69.3 / +69.3`** | **`1` (`+$2.16`)** |
| **All Canonical `NoExtCall` (incl. `99.1%` exclusive)** | `87` | `$370,181` | `+72.6 / +1,728` | `-100.5 / +50.9` | `12` (`+$424.28`) | `+20.9 / +110.1` | `12` (`+$445.00`) |
| — Cross-Asset `>= $250` (`HYPE`, `ETH`, `WBTC`) | `4` | `$5,275` | **`+84.9 / +117.7`** | **`+52.6 / +87.4`** | **`4` (`+$31.02`)** | **`+74.1 / +107.4`** | **`4` (`+$39.30`)** |
| — Same-Asset / Stable `>= $250` | `32` | `$362,774` | `+8.4 / +55.8` | `-5.1 / +51.2` | `8` (`+$393.26`) | `+1.1 / +52.4` | `8` (`+$405.70`) |
| — Dust `< $250` (`16` cross-asset + `35` same-asset) | `51` | `$2,131` | `+217 / +6,272` | `-1,624 / -322` | `0` (`$0.00`) | `+63.2 / +141.5` | `0` *(below `$250` floor)* |

- **Solving H13 Directly (Exact Creation-Minute Cross-Asset Verification):**
  - Wave 2's `HyperEVM:USDC -> Base:ETH` orders (`0x58a5d7d9` `$1,703.50`, `0x1f8bfb57` `$937.73`) verified at exact creation-minute Binance 1m ETH candles (`±5.6–6.0 bps` candle half-range) yielded **`+46.46 bps` gross (`+28.08 bps` / `$4.78` `batch=1`, `+37.36 bps` / `$6.36` `batch=10`)** and **`+57.99 bps` gross (`+31.18 bps` / `$2.92` `batch=1`, `+47.98 bps` / `$4.50` `batch=10`)** — confirming Wave 2's cross-asset bps range was real within `~10 bps`, AND live `Bsc:USDC -> HyperEvm:HYPE` (`$1,997`) + `Poly:USDC -> Arb:WBTC` (`$637`) yielded **`+100.9` to `+111.8 bps` gross** (`+74` to `+100 bps` net at `batch=10`).
  - **HOWEVER — Two Volume/Economics Realities Even If Exclusive Access Existed:**
    1. Across `12.81h`, total profitable (`>= $250`, `>= max($1.50, 12 bps)`) pool across ALL 6 EVM chains was **`$445` (`batch=10`) = `$834/day` (`$25.0k/month`) GLOBAL POOL** — and **`81%` (`$361.70`) came from just TWO whale stablecoin tickets (`$51.9k` `Poly:USDC -> BSC:USDC` `+$266.80` and `$129.8k` `BSC:USDC -> Arb:USDT0` `+$118.49`)** that exceed a `$5k–$25k` filler's corridor budget!
    2. Cross-asset `>= $250` totaled only **`4` orders (`$5,275` vol, `+$39.30` net `batch=10`) in `12.81h` = `$73.6/day` (`$2,208/mo`) GLOBAL POOL** across all 6 chains combined!
    3. **Bottom Line (`[ESTIMATE]`):**
       - **Permissionless (`allowedTakerDst == empty`):** `$2.16 / 12.81h` = `$4.05/day` global pool → **`$0–$15/month`** capturable at `$5k` or `$50k`. **Do NOT allocate capital to permissionless `dln_evm_filler`.**
       - **Conditional If Onboarded as Exclusive RFQ Solver (`[ASSUMPTION]`):** Capturing `20%–40%` of size-feasible orders (`<= $5k` / `<= $25k` / `<= $50k`) yields **`$120–$300/mo` (`$5k`)**, **`$550–$1,350/mo` (`$25k`)**, and **`$950–$2,400/mo` (`$50k`)**.

---

## 3. Hyperliquid & HIP-3 AU / Tokyo Physical & Legal Accessibility Audit

### 3.1 Physical & Technical Access Verification (`[MEASURED]` + `[ASSUMPTION]`)
- **Direct AU-IP Live Probe (`2026-12-09T23:06Z`, `loc=AU, colo=SYD`):**
  - `POST https://api.hyperliquid.xyz/info` (`perpDexs`, `metaAndAssetCtxs`, `l2Book`): **`HTTP 200`**, zero geoblock (`85` consecutive snapshots completed cleanly).
  - `GET https://app.hyperliquid.xyz/` & `/terms`: **`HTTP 200`**, zero geoblock banner.
  - `GET https://trade.xyz/`: **`HTTP 200`**, zero geoblock banner.
- **KYC & API Execution Architecture (`[MEASURED]` / Docs):**
  - Core Hyperliquid L1 is non-custodial and requires **zero KYC** (no passport/ID verification); programmatic execution uses a dedicated trade-only API Agent secp256k1 key (`DEFI_HIP3_AGENT_KEY`, cannot withdraw funds).
  - Inspected `perpDexs` + `metaAndAssetCtxs` schemas for **`xyz` (Trade.xyz), `io` (EntropyIO), and `para` (Paragon)**: **none** of the three active USDC HIP-3 DEXs enforce HIP-3* on-chain allowlists or per-market KYC gating (`subDeployers` contain only operational market/oracle/fee controls, no allowlist/whitelist hooks).

### 3.2 Terms of Use & Jurisdictional Legal Nuances (Australia & Japan/Tokyo)
- **Official Restricted Territories (Hyperliquid Terms of Use, Section 1.6):**
  - **Explicitly Restricted:** **United States of America** (and territories), **Ontario (Canada)**, and comprehensively sanctioned/export-controlled territories (Cuba, Iran, North Korea, Syria, Russia, Crimea/Donetsk/Luhansk).
  - **Australia & Japan:** **NOT explicitly named** in Hyperliquid's core Restricted Territories schedule.
  - **`trade.xyz` (XYZ HIP-3 Deployer) Terms of Use:** Explicitly restricts **US, Canada, UK**, and sanctioned territories; **Australia & Japan are NOT explicitly named**, *but* the Terms include a standard **catch-all local-law clause** prohibiting access if doing so violates local law or requires a local license the operator does not hold.
- **Australian Regulatory Nuance (ASIC — Operator Sign-Off Required, Not Legal Advice):**
  - Under the *Corporations Act 2001* (Australia), cash-settled equity perpetual futures (`xyz:NVDA`, `io:MU`, etc.) are classified as **derivatives / financial products**. Neither Hyperliquid Core nor HIP-3 deployers (`xyz`, `io`, `para`) hold an **Australian Financial Services Licence (AFSL)** or Australian Market Licence (AML), and ASIC's temporary digital-asset no-action position expired on **30 September 2026**.
  - **Practical distinction for an Australian resident:** While ASIC licensing obligations primarily target *entities offering/dealing in financial services to Australians* (not criminalizing a resident's own spot/self-custodial wallet interaction), trading unlicensed offshore equity derivatives carries (a) zero AFCA / statutory consumer recourse, (b) counterparty/frontend risk if `trade.xyz` or Hyperliquid later adds AU to its geo-block list (VPN bypass violates Terms), and (c) Australian tax treatment of perpetuals/funding as ordinary revenue/CGT events (ATO).
- **Tokyo (`ap-northeast-1`) Colocation Nuance:**
  - Hyperliquid's matching engine / APAC API is accessible from Tokyo (`~5.3 ms` WS RTT per `M-011`) with no Japan IP geoblock on `api.hyperliquid.xyz`. Note that Japan's FSA strictly regulates leveraged crypto/equity derivatives offered to *Japanese residents* under the PSA/FIEA; hosting an Australian operator's automated server in Tokyo does not make the operator a Japanese resident, though IP-based frontend/API compliance rules should be monitored if Japan FSA pressure expands.

---

## 4. Reproducibility & Raw Artifact Inventory

All scripts and raw captures live strictly inside `research/defi/shadow_eval/` (zero edits to Rust crates, `Cargo.toml`, `config/`, or `contracts/`):

- **Scripts (`research/defi/shadow_eval/scripts/`):**
  - [`capture_hip3_shadow.py`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/shadow_eval/scripts/capture_hip3_shadow.py) — 24.5m synchronized `metaAndAssetCtxs` + `l2Book` + 24h `fundingHistory` collector across `xyz`, `io`, `para`.
  - [`capture_dln_shadow.py`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/shadow_eval/scripts/capture_dln_shadow.py) — 23.1m synchronized DLN `filteredList` + `/api/Orders/{oid}` + Hyperliquid `allMids` + Binance `bookTicker` collector.
  - [`fetch_dln_onchain_fees.py`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/shadow_eval/scripts/fetch_dln_onchain_fees.py) — Read-only `eth_call` probe of `deBridgeGate.globalFixedNativeFee()`, `maxOrderCountPerBatchEvmUnlock()`, and live gas prices on all 6 EVM chains.
  - [`enrich_dln_baseline_candles.py`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/shadow_eval/scripts/enrich_dln_baseline_candles.py) — Exact creation-minute Binance + Hyperliquid 1m candle matcher for the 100-order `12.81h` 6-chain baseline.
  - [`analyze_shadow_eval.py`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/shadow_eval/scripts/analyze_shadow_eval.py) — Deterministic analyzer computing Scenario A vs B HIP-3 tables, delay decay, and `batch=1` vs `batch=10` DLN economics.
- **Raw Captures (`research/defi/shadow_eval/raw/`):**
  - [`hip3_shadow_snaps.jsonl`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/shadow_eval/raw/hip3_shadow_snaps.jsonl) (`1.9 MB`, `N=85` snapshots)
  - [`hip3_shadow_meta.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/shadow_eval/raw/hip3_shadow_meta.json) (`363 KB`, `perpDexs`, `userFees`, `24h` funding history)
  - [`dln_shadow_polls.jsonl`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/shadow_eval/raw/dln_shadow_polls.jsonl) (`63 KB`, `N=90` synchronized polls)
  - [`dln_shadow_orders_live.jsonl`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/shadow_eval/raw/dln_shadow_orders_live.jsonl) (`13 KB`, `N=7` live-window orders with contemporaneous spot prices)
  - [`dln_baseline_100_priced.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/shadow_eval/raw/dln_baseline_100_priced.json) (`435 KB`, `N=100` `12.81h` orders, `100%` detail-verified + 1m candle priced)
  - [`dln_onchain_fees_verified.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/shadow_eval/raw/dln_onchain_fees_verified.json) (`2.9 KB`, 6-chain on-chain `globalFixedNativeFee()` + gas)
  - [`shadow_eval_summary.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/shadow_eval/raw/shadow_eval_summary.json) (`153 KB`, full machine-readable output of `analyze_shadow_eval.py`)
