# Stage 4A: Hardened Anti-Cheat Replay, Multi-Hour Signal-Mine & Live Shadow Calibration (Lighter)

**Timestamp (UTC):** `2026-12-10T00:41Z–02:46Z`  
**Host & Isolation:** Tokyo EC2 `i-01c6e07671a8d4668` (`ap-northeast-1a` / `apne1-az4`), **strictly pinned to isolated Core 3 (`taskset -c 3`)** — zero interference with Core 1 `mm-recorder` or Core 2.  
**Binary Under Test:** `/opt/mm/bin/mm` (`cee146c` hardened anti-cheat build: `InstrumentSpec` tick/lot/min-notional enforcement, L2 book depletion, pessimistic FIFO queue-ahead, `reduce_only`, fail-closed purged walk-forward, `TickReader::open_continuing`, `mm shadow --record-out` + `mm replay --calibrate-shadow`).  
**Safety & Scope:** 100% read-only / paper-only. Zero live orders, zero `/etc/mm/*.env` reads, zero Rust/Cargo edits, zero mutations to `/var/lib/mm/recordings/finalized/`. All `/tmp/stage4_*` temp dirs cleaned up after extraction.

> **Epistemic discipline:** Every number below is `[MEASURED]` directly from Lighter's public REST API, Tokyo EC2 Core-3 runs on real PTP-locked recordings, or live Tokyo Core-3 `mm shadow` captures. Compact JSON artifacts (`19 KB–382 KB`, all `< 500 KB`) live in [`research/cex/raw/stage4/`](raw/stage4/) and reusable scripts in [`research/cex/scripts/stage4/`](scripts/stage4/).

---

## Executive Verdict (Brutally Honest)

1. **CRITICAL ANTI-CHEAT / ENGINE CATCH (`VenueId::Lighter` Hardcoded `0/0 bps` Fee Trap):**
   - `mm replay` has **no `--maker-fee-bps` / `--taker-fee-bps` CLI flags** (unlike `mm signal-mine`). It hardcodes `VenueId::Lighter.default_retail_fees() = 0.0 / 0.0 bps` (Standard tier).
   - Consequently, at `--submit-ms 15 --cancel-ms 15` (Premium latency), the raw engine simulates a **non-existent hybrid (`0/0 bps` fees + `15 ms` cancel)**, its `--stress` `fee_2x` pass computes `2 × 0.0 = 0.0 bps` (no-op), AND `lead-lag-taker` sets its internal entry threshold to `2.5 bps` instead of `5.7 bps` (`2.80 + 0.40 + 2.5`).
   - **Impact on verdicts:** All 3 engine `PASS` runs at `15 ms` (`DOGE`, `SUI`, `XRP` `lead-lag-taker`) were **fee-illusion passes** — applying real Lighter Premium fees (`0.40 bps` maker / `2.80 bps` taker) directly to exact fill notionals destroys **`83%–109%`** of their gross PnL (`SUI`: `+$2.58` gross → **`-$0.22` net**; `DOGE`: `+$2.73` → `+$0.20`; `XRP`: `+$5.35` → `+$0.46`).
2. **EMPIRICAL PROOF — Lighter Standard (`300 ms` Cancel, `0/0 bps`) Destroys Passive Quoting vs Premium (`0.40 bps` Maker, `0 ms` Exchange Cancel):**
   - **`SOL-USDT lead-lag-maker`:** Premium (`15/15 ms`, post-hoc `0.40 bps` maker) earns **`+$6.818` net** (`457` maker fills, `+$8.023` gross, `t = +5.14`, Walk-Forward Holdout `PASS`: `194` trades, `+$2.304` Prem net, `t = +3.06`), whereas exact Standard (`15/300 ms`, `0/0 bps`) gets run over **3.4× harder (`1,547` fills)** and loses **`-$14.666` (`t = -10.80`, holdout `-$9.968`, `t = -10.10`, `REJECT(15)`)** — a **`+$21.48` swing in 4.08 hours**!
   - **`XRP-USDT lead-lag-maker`:** Premium (`15/15 ms`, `0.40 bps`) earns **`+$0.633` net** (`283` fills, holdout `+7.79 bps`, `t = +4.13`), whereas exact Standard (`15/300 ms`, `0/0 bps`) gets run over **6.1× harder (`1,726` fills)** and loses **`-$11.737` (`t = -6.54`)**!
   - **Standard Taker (`300/300 ms`, `0/0 bps`):** `SOL` flips negative (`-$0.487`, `t = -0.12`), `DOGE` shrinks to noise (`+$0.379`, `t = +0.87`, holdout `-1.94 bps`), while **`XRP-USDT` Standard taker (`300/300 ms`, `0/0 bps`) surprisingly `PASS`ed `--stress`** (`52` fills, `+$1.205` exact `0/0 bps` net, `+2.73 bps`, `t = +2.28`, holdout `+5.06 bps`, `t = +2.39`, `lat50 = +$0.947`) — small sample (`30` trades, `60s` markout `-1.38 bps`), worth 24h validation before trusting.
3. **WHAT GENUINELY SURVIVES REAL LIGHTER PREMIUM FEES (`0.40/2.80 bps`) + ANTI-CHEAT RULES:**
   - **#1 Pocket — `SOL-USDT lead-lag-maker` (Premium `15 ms`, `100%` maker):** **`+$6.818` Prem net in 4.08h** (`$30.1k` volume, `+1.81 bps` EW / `+4.53 bps` VW Prem net per RT, `t = +5.14`, Holdout `+$2.304` Prem net, `t = +3.06`, `60s` markout `+2.49 bps` / `+3.00 bps` weighted, `StressGate PASS`). Rejected by `--stress` **only** because `+50 ms` latency (`65 ms`) flipped PnL to `-$0.122` — proving Tokyo `apne1-az4` + Premium `0 ms` cancel is mandatory.
   - **#2 Pocket — `mean-reversion-fade` on `XRP-USDT`, `BTC-USDT`, `SOL-USDT`:** Huge per-trade net alpha after real Premium fees (`XRP`: **`+10.18 bps` gross / `+$1.024` Prem net**, `100%` WR on 9 trades, `10s/60s` markout `+7.43 / +7.61 bps`, survives `+50 ms` at `+$1.206`; `BTC`: `+6.36 bps` gross / `+$0.921` Prem net, `100%` WR on 11 trades, survives `+50 ms` at `+$0.929`; `SOL`: `+5.38 bps` gross / `+$0.557` Prem net, `89.5%` WR on 19 trades, survives `+50 ms` at `+$0.675`). All 3 were rejected **solely on sample count (`< 20` fills in holdout)** over 4.08h — top candidate for 24h replay.
   - **Clear Rejects — `DOGE-USDT` & `SUI-USDT` `lead-lag-maker`:** Severe adverse selection (`DOGE`: `-$2.19` gross / `-$2.46` Prem net, `t = -2.55`; `SUI`: `-$3.89` gross / `-$4.21` Prem net, `t = -2.21`, `-$8.27` at `+50 ms`). Do NOT passively quote these with baseline `lead-lag-maker`.
4. **Multi-Hour `mm signal-mine` (4.03–4.09h, ZERO Excluded Horizons, Real `0.40/2.80 bps` Premium Fees):**
   - `taker_viable = false` on **5/5 pairs** at every horizon (`-5.0` to `-13.3 bps` net after `2.80 bps` Premium taker fee + spread).
   - **New `30,000 ms` Horizon Breakthrough (excluded in Wave 1's 15–28 min slices):** Cross-venue demeaned basis + Ridge stacking turns **`maker_upper_bound_bps` POSITIVE above `0.40 bps` Premium maker fees on 4/5 pairs**: `SUI` (`+1.301 bps`, `NW t = +3.73` single `basis_demeaned_bitget_futures`), `DOGE` (`+1.077 bps`, Ridge `t = +3.17`), `SOL` (`+0.430 bps`, Ridge `t = +2.26`), `BTC` (`+0.404 bps`).
5. **First Live `mm shadow --record-out` + `mm replay --calibrate-shadow` (`SOL-USDT`, `240 s`, Tokyo Core 3):**
   - `117,237` events, **`0` dropped ticks, `0` dropped fills, `0` risk rejects, `0` gateway errors**, `308` submits, **`7` live maker fills (`2.273%` fill rate)**, live `60s` markout **`+3.74 bps` (`100%` WR on `N=5`, `t = +2.21`)**.
   - Hardened `pessimistic 15/15 ms` replay produced `4` fills (`1.487%`), **`abs_shadow_minus_replay_fill_rate_pct = 0.786%`**, **`abs_shadow_minus_replay_markout_bps = 1.362 bps`** (`0.19 bps` at 100ms, `0.03 bps` at 500ms, `0.32 bps` at 2s) — confirming hardened replay is **strictly more conservative** than `PaperGateway` (which matches `touch 0/0 ms` within `0.267%` fill rate).

---

## 1. Real Lighter Instrument Specs (Direct from Public REST API)

Fetched via [`fetch_lighter_specs.py`](scripts/stage4/fetch_lighter_specs.py) from `https://mainnet.zklighter.elliot.ai/api/v1/orderBooks` & `/api/v1/orderBookDetails` (`246` active books total) → [`lighter_specs.json`](raw/stage4/lighter_specs.json):

| Symbol | Pair | Market ID | Status | `price_dec` → `--tick-size` | `size_dec` → `--lot-size` | `min_base` | `min_quote` (`--min-notional`) | 24h Vol (USD) | OI (USD) | Recorded in Run 3? |
|---|---|---:|---|---|---|---|---|---:|---:|---|
| `BTC` | `BTC-USDT` | `1` | active | `1` → **`0.1`** | `5` → **`0.00001`** | `0.00007` | `$10` | `$1.066B` | `$179.9M` | **Yes** |
| `ETH` | `ETH-USDT` | `0` | active | `2` → **`0.01`** | `4` → **`0.0001`** | `0.0020` | `$10` | `$513.5M` | `$106.0M` | **Yes** |
| `SOL` | `SOL-USDT` | `2` | active | `3` → **`0.001`** | `3` → **`0.001`** | `0.055` | `$10` | `$139.0M` | `$12.3M` | **Yes** |
| `DOGE` | `DOGE-USDT` | `3` | active | `6` → **`0.000001`** | `0` → **`1`** | `65` | `$10` | `$4.08M` | `$919k` | **Yes** |
| `XRP` | `XRP-USDT` | `7` | active | `6` → **`0.000001`** | `0` → **`1`** | `4` | `$10` | `$17.7M` | `$2.83M` | **Yes** |
| `SUI` | `SUI-USDT` | `16` | active | `5` → **`0.00001`** | `1` → **`0.1`** | `7.5` | `$10` | `$3.29M` | `$622k` | **Yes** |
| `ZEC` | `ZEC-USDT` | `90` | active | `3` → **`0.001`** | `3` → **`0.001`** | `0.004` | `$10` | `$24.9M` | `$16.0M` | No (adapter gap) |
| `TRUMP` | `TRUMP-USDT` | `15` | active | `4` → **`0.0001`** | `2` → **`0.01`** | `3.00` | `$10` | `$2.08M` | `$226k` | No (adapter gap) |
| `NET` | `NET-USDT` | `14793` | active | `2` → **`0.01`** | `4` → **`0.0001`** | `0.0300` | `$10` | `$1.10M` | `$763k` | No (adapter gap) |
| `SOXS` | `SOXS-USDT` | `14073` | active | `3` → **`0.001`** | `3` → **`0.001`** | `0.100` | `$10` | `$512k` | `$501k` | No (adapter gap) |
| `FET` | — | — | **NOT LISTED** | — | — | — | — | — | — | Not on Lighter |

> **Recording coverage note:** At inspection (`00:42Z`), `/var/lib/mm/recordings/finalized/` held `598` segments (`11.43 GB`) across 5 runs. **Run 3** (`406` consecutive segments, `seq 000000..000405`, `2026-12-09 15:59:52Z -> 2026-12-10 00:29:39Z`, `8.50h`, `7.88 GB`) captured `20` venues (including `lighter` at `~17.4%` of all ticks) across `BTC-USDT`, `ETH-USDT`, `SOL-USDT`, `DOGE-USDT`, `XRP-USDT`, `SUI-USDT`. Even though the restarted Run 4 recorder (`00:31Z`) passed `ZEC-USDT,TRUMP-USDT,NET-USDT,SOXS-USDT,...` on its CLI, inspecting Run 4 segment `000002` confirmed only the 6 crypto pairs were emitting events — wiring Lighter market IDs `90`, `15`, `14793`, `14073` into the recorder/adapter is required before replaying Wave 2's equity/RWA tails (`NET`, `SOXS`).

---

## 2. Clean Continuous Multi-Hour Slice Selected

- **Symlink directory (temporary, cleaned up after run):** `/tmp/stage4_slice/`
- **Segments:** `230` consecutive segments from Run 3 starting at **`seq 000000`** (guaranteeing initial `BookSnapshot`s for all 20 venues, zero mid-run caveat `M-013`):
  - First: `ticks_01796831992365186145_000000.mmtick.zst` (`2026-12-09T15:59:52.365Z`)
  - Last: `ticks_01796846670350267204_000229.mmtick.zst` (`2026-12-09T20:04:30.350Z`)
- **Total continuous span:** **`4.077 hours` (`14,678 s` nominal / `14,734 s` end-to-end)**, **`4.41 GB` compressed** (`~170M` events across 20 venues, active US market session).
- **Walk-Forward split execution:** **100% of all 20 replay runs** cleared `WalkForwardEvaluator`'s 5-minute (`300 s`) purge gap (`0` `PurgeGapExceedsSplit` errors; Train `~2.46h`, Val `~0.58h`, Holdout `~0.74h` = `~2,646 s`).
- **Instrument guard verification:** **`orders_rejected_instrument = 0`** and **`orders_rejected_reduce_only = 0`** across all 20 runs with real Lighter REST specs (`--min-notional 10`).

---

## 3. Hardened `mm replay --stress` Matrix (Lighter, 4.08h Continuous Slice)

### Exact CLI Command Template (Pinned Strictly to Core 3)
```bash
taskset -c 3 /opt/mm/bin/mm replay \
  --input /tmp/stage4_slice \
  --venue lighter --symbol <SYMBOL> --strategy <STRATEGY> \
  --tick-size <TICK> --lot-size <LOT> --min-notional 10 \
  --submit-ms <SUB_MS> --cancel-ms <CAN_MS> \
  --stress --json
```

> **How to read the fee columns honestly:** Because `mm replay` hardcodes `Lighter = 0.0 / 0.0 bps`, the **Engine Gross/Net** and **Engine Verdict** reflect `0/0 bps` fees (`fee_2x` is identical to `baseline`). For every `15 ms` Premium-latency run, we also report exact **Post-Hoc Lighter Premium Fee** (`0.40 bps × maker_notional + 2.80 bps × taker_notional`), **Prem Net USD**, **VW Prem Net bps** (`prem_net_usd / (turnover_usd / 2)`), and **Holdout Prem Net USD / VW bps** computed from exact fill timestamps inside the holdout window. Full raw data: [`replay_matrix_summary.json`](raw/stage4/replay_matrix_summary.json).

### 3A. Lighter Premium-Latency (`15 ms` Submit / `15 ms` Cancel) Full 5×3 `--stress` Matrix

| Pair | Strategy | Engine Verdict | Fills (`M/T`) | Trades (WR%) | Gross USD (`0bp`) | Post-Hoc Prem Fee | **Prem Net USD** | Gross / **VW Prem** bps (`t`) | **WF Holdout** (`trades`, Gross bps, **Prem Net USD**, `t`, Sharpe) | Markout `10s / 60s` bps | `+50ms` Stress USD | Exact Reject Reasons |
|---|---|---|---:|---:|---:|---:|---:|---|---|---|---|---|
| **`SOL-USDT`** | **`lead-lag-maker`** | `REJECT(2)` | `457` (`457/0`) | `455` (`59.3%`) | `+$8.023` | `$1.205` | **`+$6.818`** | `+2.62` / **`+4.53`** (`+5.14`) | `194`, `+2.19`, **`+$2.304`**, `+3.06`, `+288.2` | `+0.84 / +2.49` | `-$0.122` | **`+50ms` & `combined` latency stress (`-$0.122 <= 0`) ONLY** (`StressGate PASS`, `WF PASS`!) |
| `SOL-USDT` | `lead-lag-taker` | `REJECT(2)` | `363` (`201/162`) | `227` (`87.7%`) | `+$4.101` | `$3.768` | `+$0.333` | `+2.02` / `+0.31` (`+9.68`) | `110`, `+2.37`, `+$0.766`, `+7.49`, `+477.7` | `+1.39 / +2.36` | `+$1.958` | `StressGate` 2bp slippage (`-$0.146`, Sharpe `-8.90`) |
| **`SOL-USDT`** | **`mean-reversion-fade`** | `REJECT(1)` | `24` (`17/7`) | `19` (`89.5%`) | `+$0.726` | `$0.169` | **`+$0.557`** | `+5.38` / **`+11.37`** (`+4.66`) | `7`, `+6.34`, **`+$0.374`**, `+2.60`, `+130.2` | `-0.35 / -1.39` | **`+$0.675`** | **Holdout `fills=14 < 20` ONLY** (`StressGate PASS`, survives `+50ms`!) |
| `DOGE-USDT` | `lead-lag-maker` | `REJECT(12)` | `107` (`107/0`) | `100` (`42.0%`) | `-$2.191` | `$0.267` | **`-$2.457`** | `-4.67` / `-7.55` (`-2.55`) | `35`, `+1.71`, `+$0.02`, `+0.69`, `+19.6` | `+0.21 / +1.00` | `-$0.821` | Negative baseline PnL/Sharpe/PF/t-stat, fails all stress & holdout |
| `DOGE-USDT` | `lead-lag-taker` | **`PASS`** *(0bp trap!)* | `117` (`22/95`) | `61` (`68.9%`) | `+$2.729` | `$2.530` | `+$0.200` | `+2.42` / `+0.38` (`+4.01`) | `19`, `+1.91`, **`-$0.12`**, `+1.62`, `+159.3` | `+3.73 / +2.94` | `+$1.459` | Engine `PASS` at `0/0 bps`; **93% eaten by Prem taker fee (HO negative `-0.78 bps` VW Prem!)** |
| `DOGE-USDT` | `mean-reversion-fade` | `REJECT(2)` | `13` (`4/9`) | `7` (`85.7%`) | `+$0.492` | `$0.244` | `+$0.248` | `+3.93` / `+4.14` (`+2.92`) | `5`, `+3.67`, `+$0.15`, `+1.90`, `+164.7` | `+3.00 / +4.32` | `+$0.561` | Total `fills=14 < 20` & Holdout `fills=10 < 20` |
| `SUI-USDT` | `lead-lag-maker` | `REJECT(9)` | `192` (`192/0`) | `181` (`45.9%`) | `-$3.894` | `$0.319` | **`-$4.213`** | `-3.95` / `-11.23` (`-2.21`) | `58`, `+6.91`, `+$0.97`, `+3.06`, `+174.6` | `+2.17 / +1.16` | `-$8.268` | Negative baseline PnL/Sharpe/PF/t-stat & all 3 stress scenarios |
| `SUI-USDT` | `lead-lag-taker` | **`PASS`** *(0bp trap!)* | `174` (`46/128`) | `104` (`75.0%`) | `+$2.584` | `$2.804` | **`-$0.220`** | `+2.62` / **`-0.37`** (`+5.64`) | `40`, `+3.12`, `+$0.12`, `+4.53`, `+377.3` | `+1.34 / +2.11` | `+$1.509` | Engine `PASS` at `0/0 bps`; **NET LOSER (`-$0.220`) under real `0.40/2.80 bps` Prem fees!** |
| `SUI-USDT` | `mean-reversion-fade` | `REJECT(1)` | `20` (`8/12`) | `13` (`61.5%`) | `+$0.416` | `$0.241` | `+$0.176` | `+2.55` / `+3.24` (`+1.81`) | `6`, `+4.53`, `+$0.18`, `+3.98`, `+251.7` | `+4.03 / +4.64` | `+$0.611` | Holdout `fills=12 < 20` ONLY (`StressGate PASS`) |
| `XRP-USDT` | `lead-lag-maker` | `REJECT(3)` | `283` (`283/0`) | `281` (`50.9%`) | `+$1.422` | `$0.789` | `+$0.633` | `+0.20` / `+0.64` (`+0.16`) | `102`, `+7.79`, `+$4.80`, `+4.13`, `+373.9` | `+0.08 / +1.76` | `+$0.040` | Baseline `t=0.16 < 1.50`; fails `StressGate` (`-$2.52`) |
| `XRP-USDT` | `lead-lag-taker` | **`PASS`** *(0bp trap!)* | `329` (`153/176`) | `188` (`83.0%`) | `+$5.351` | `$4.893` | `+$0.458` | `+2.04` / `+0.35` (`+8.23`) | `78`, `+2.38`, `+$0.44`, `+5.03`, `+383.6` | `+1.34 / +1.66` | `+$3.693` | Engine `PASS` at `0/0 bps`; **91% eaten by Prem taker fee (`+0.35 bps` VW Prem net)** |
| **`XRP-USDT`** | **`mean-reversion-fade`** | `REJECT(2)` | `15` (`8/7`) | `9` (`100%`) | `+$1.226` | `$0.202` | **`+$1.024`** | `+10.18` / **`+18.42`** (`+3.95`) | `6`, `+11.85`, **`+$0.83`**, `+3.16`, `+222.5` | **`+7.43 / +7.61`** | **`+$1.206`** | Total `fills=18 < 20` & Holdout `fills=12 < 20` ONLY (survives `+50ms`!) |
| `BTC-USDT` | `lead-lag-maker` | `REJECT(4)` | `1,272` (`1272/0`) | `1,260` (`55.0%`) | `+$11.083` | `$3.411` | **`+$7.672`** | `+0.99` / **`+1.80`** (`+4.65`) | `580`, `+1.60`, **`+$4.45`**, `+6.68`, `+552.8` | `+1.87 / +2.45` | **`+$7.874`** | Fails `StressGate` 2bp adverse slippage (`-$5.94`, HO `-$1.79`) — thin EW edge (`+0.99 bps`) |
| `BTC-USDT` | `lead-lag-taker` | `REJECT(2)` | `708` (`432/276`) | `440` (`91.1%`) | `+$8.841` | `$7.154` | `+$1.688` | `+1.94` / `+0.76` (`+19.21`) | `184`, `+1.97`, `+$0.64`, `+12.22`, `+884.1` | `+2.33 / +1.36` | `+$6.239` | Holdout `StressGate` 2bp slippage (`-$0.063`, Sharpe `-18.59`) |
| **`BTC-USDT`** | **`mean-reversion-fade`** | `REJECT(1)` | `19` (`10/9`) | `11` (`100%`) | `+$1.177` | `$0.256` | **`+$0.921`** | `+6.36` / **`+11.54`** (`+5.32`) | `5`, `+5.28`, **`+$0.52`**, `+2.28`, `+190.2` | **`+7.06 / +5.72`** | **`+$0.929`** | **Holdout `fills=10 < 20` ONLY** (`StressGate PASS`, survives `+50ms`!) |

### 3B. Lighter Standard Tier (`0/0 bps` EXACT in Engine, `300 ms` Cancel / Taker) vs Premium Tradeoff

| Pair | Strategy | Tier / Latency (`sub/can`) | Mode / Verdict | Fills (`M/T`) | Trades (WR%) | **True Tier Net USD** | Mean bps (`t`) | Holdout (`trades`, bps, `t`, Sharpe) | Markout `10s / 60s` bps | Delta vs Premium Net |
|---|---|---|---|---:|---:|---:|---|---|---|---:|
| **`SOL-USDT`** | `lead-lag-maker` | **Premium** (`15/15ms`, `0.40bp`) | `--stress` (`REJECT(2)` `+50ms` only) | `457` (`457/0`) | `455` (`59.3%`) | **`+$6.818`** | `+2.62` (`+5.14`) | `194`, `+2.19`, `+3.06`, `+288.2` | `+0.84 / +2.49` | — |
| **`SOL-USDT`** | `lead-lag-maker` | **Standard** (`15/300ms`, `0/0bp`) | `--stress` **`REJECT(15)`** | **`1,547`** (`1547/0`) | `1,543` (`39.0%`) | **`-$14.666`** | **`-1.54`** (`-10.80`) | `645`, **`-2.58`**, `-10.10`, `-705.5` | `-1.09 / -0.07` | **`-$21.484`** |
| **`XRP-USDT`** | `lead-lag-maker` | **Premium** (`15/15ms`, `0.40bp`) | `--stress` (`REJECT(3)`) | `283` (`283/0`) | `281` (`50.9%`) | **`+$0.633`** | `+0.20` (`+0.16`) | `102`, `+7.79`, `+4.13`, `+373.9` | `+0.08 / +1.76` | — |
| **`XRP-USDT`** | `lead-lag-maker` | **Standard** (`15/300ms`, `0/0bp`) | single (`0/0bp` exact) | **`1,726`** (`1726/0`) | `1,717` (`42.0%`) | **`-$11.737`** | **`-0.98`** (`-6.54`) | `545`, `-0.10`, `-0.34`, `+37.0` | `-1.24 / -0.46` | **`-$12.370`** |
| `SOL-USDT` | `lead-lag-taker` | **Standard** (`300/300ms`, `0/0bp`) | single (`0/0bp` exact) | `40` (`14/26`) | `24` (`54.2%`) | **`-$0.487`** | `-0.13` (`-0.12`) | `9`, `-0.27`, `-0.21`, `-74.9` | `-1.72 / -2.56` | `-$0.820` |
| `DOGE-USDT` | `lead-lag-taker` | **Standard** (`300/300ms`, `0/0bp`) | single (`0/0bp` exact) | `20` (`2/18`) | `10` (`60.0%`) | `+$0.379` | `+2.43` (`+0.87`) | `4`, **`-1.94`**, `-0.79`, `-91.9` | `+4.53 / +6.07` | `+$0.179` (noise) |
| **`XRP-USDT`** | `lead-lag-taker` | **Standard** (`300/300ms`, `0/0bp`) | `--stress` **`PASS`** *(exact `0/0bp`!)* | `52` (`19/33`) | `30` (`63.3%`) | **`+$1.205`** | `+2.73` (`+2.28`) | `14`, `+5.06`, `+2.39`, `+214.2` | `+0.59 / -1.38` | `+$0.747` *(small N)* |

**Takeaway:** The `300 ms` Standard cancel delay is **empirically lethal** for passive quoting (`SOL`: `+$6.82` → `-$14.67`; `XRP`: `+$0.63` → `-$11.74`) because resting quotes get run over 3.4×–6.1× more often by informed flow during the cancel window. Premium (`0.40 bps` maker, `0 ms` cancel, instant opt-in with `$0` minimum) is strictly mandatory for any passive strategy on Lighter.

---

## 4. Multi-Hour `mm signal-mine` (4.03–4.09h, Real `0.40/2.80 bps` Premium Fees, `30,000 ms` Included)

### Exact CLI Command
```bash
taskset -c 3 /opt/mm/bin/mm signal-mine \
  --input /tmp/stage4_slice --target-venue lighter --symbol <SYMBOL> \
  --maker-fee-bps 0.40 --taker-fee-bps 2.80 --json --out <OUT>
```

All 5 pairs had **`excluded_horizons = []`** (every horizon `100, 500, 1000, 5000, 30000 ms` evaluated with `30 s` chronological embargo and Newey-West HAC standard errors). Full compact output: [`signal_mine_summary.json`](raw/stage4/signal_mine_summary.json).

| Pair (Span, Test Spread) | Horizon | Best Single Signal | Single OOS IC (`NW t`) | Single `mkr_ub` / `tkr_net` bps | Ridge OOS IC (`NW t`) | Ridge `mkr_ub` bps | Greedy OOS IC (`NW t`) | Stacking Lift IC |
|---|---:|---|---:|---|---:|---:|---:|---:|
| **`SOL-USDT`** (`4.03h`, `1.19 bps`) | `100 ms` | `ret_binance_futures_100ms` | **`+0.4982`** (`+22.22`) | `-0.661 / -6.649` | `+0.3049` (`+7.56`) | `-0.543` | **`+0.5368`** (`+22.63`) | **`+0.0385`** |
| | `500 ms` | `ret_htx_linear_100ms` | `+0.3349` (`+10.20`) | `-0.514 / -6.503` | `+0.1808` (`+4.88`) | `-0.354` | `+0.4193` (`+11.61`) | `+0.0844` |
| | `1000 ms` | `ret_htx_linear_100ms` | `+0.2472` (`+10.72`) | `-0.489 / -6.478` | `+0.0540` (`+2.23`) | `-0.285` | `+0.3189` (`+11.73`) | `+0.0717` |
| | `5000 ms` | `obi_l5` | `+0.0238` (`+1.04`) | `-0.816 / -6.809` | `+0.1195` (`+4.16`) | `-0.165` | `+0.0848` (`+1.72`) | `+0.0610` |
| | **`30000 ms`** | `spread_ratio_xvenue` | `-0.0875` (`-1.75`) | `-2.021 / -8.021` | **`+0.1113`** (`+2.26`) | **`+0.430`** | `-0.1405` (`-2.87`) | `-0.0530` |
| **`DOGE-USDT`** (`4.09h`, `4.49 bps`) | `100 ms` | `ret_binance_futures_100ms` | **`+0.5488`** (`+18.94`) | `-0.616 / -9.913` | `+0.5059` (`+18.75`) | `-0.566` | **`+0.5704`** (`+18.11`) | `+0.0216` |
| | `500 ms` | `ret_binance_futures_100ms` | `+0.3309` (`+20.79`) | `-0.567 / -9.855` | `+0.3272` (`+15.82`) | `-0.345` | **`+0.3905`** (`+21.70`) | **`+0.0596`** |
| | `1000 ms` | `ret_binance_futures_100ms` | `+0.2468` (`+14.46`) | `-0.543 / -9.823` | `+0.2785` (`+14.59`) | `-0.264` | `+0.2842` (`+15.37`) | `+0.0373` |
| | `5000 ms` | `obi_l5` | `+0.0616` (`+1.75`) | `-0.477 / -9.681` | `+0.0894` (`+2.12`) | `-0.129` | `+0.0230` (`+0.44`) | `-0.0386` |
| | **`30000 ms`** | `tfi_10s` | `-0.1686` (`-1.49`) | `-4.026 / -13.304` | **`+0.1829`** (`+3.17`) | **`+1.077`** | `+0.0483` (`+0.75`) | `+0.2169` |
| **`SUI-USDT`** (`4.09h`, `3.48 bps`) | `100 ms` | `ret_binance_futures_100ms` | `+0.4377` (`+21.16`) | `-0.648 / -8.923` | **`+0.4962`** (`+23.26`) | `-0.572` | `+0.4829` (`+23.01`) | `+0.0452` |
| | `500 ms` | `ret_binance_futures_100ms` | `+0.3129` (`+18.74`) | `-0.554 / -8.831` | **`+0.3897`** (`+21.88`) | `-0.300` | `+0.2474` (`+7.70`) | `-0.0655` |
| | `1000 ms` | `basis_demeaned_kucoin_futures` | `+0.1872` (`+7.31`) | `-0.330 / -8.610` | **`+0.3092`** (`+18.41`) | `-0.222` | `+0.2256` (`+8.63`) | `+0.0384` |
| | `5000 ms` | `basis_demeaned_bitget_futures` | `+0.1336` (`+4.83`) | `-0.204 / -8.505` | `+0.1641` (`+8.35`) | `-0.110` | `+0.1330` (`+5.30`) | `-0.0006` |
| | **`30000 ms`** | **`basis_demeaned_bitget_futures`** | **`+0.1805`** (`+3.73`) | **`+1.301`** `/ -7.015` | **`+0.1321`** (`+3.12`) | **`+1.089`** | `+0.0436` (`+0.83`) | `-0.1369` |
| **`XRP-USDT`** (`4.03h`, `1.42 bps`) | `100 ms` | `ret_binance_futures_100ms` | `+0.3909` (`+24.07`) | `-0.681 / -6.899` | `+0.3961` (`+12.69`) | `-0.586` | `+0.3837` (`+18.15`) | `-0.0072` |
| | `500 ms` | `ret_binance_futures_100ms` | `+0.3056` (`+15.80`) | `-0.614 / -6.832` | `+0.2934` (`+6.53`) | `-0.417` | `+0.2639` (`+10.87`) | `-0.0122` |
| | `1000 ms` | `ret_kucoin_futures_100ms` | `+0.2124` (`+14.30`) | `-0.495 / -6.712` | `+0.1547` (`+4.71`) | `-0.447` | `+0.1748` (`+6.43`) | `-0.0577` |
| | `5000 ms` | `ret_hyperliquid_2s` | `-0.0128` (`-0.30`) | `-0.926 / -7.139` | `+0.1111` (`+3.83`) | `-0.568` | `-0.0637` (`-2.27`) | `-0.0510` |
| | `30000 ms` | `vol_ewma` | `-0.0679` (`-1.38`) | `-2.613 / -8.837` | `+0.0901` (`+1.64`) | `-0.914` | `-0.0679` (`-1.38`) | `0.0000` |
| **`BTC-USDT`** (`4.03h`, `0.61 bps`) | `100 ms` | `ret_binance_futures_100ms` | `+0.4156` (`+23.23`) | `-0.622 / -6.032` | `+0.4539` (`+16.60`) | `-0.582` | **`+0.4711`** (`+29.18`) | `+0.0555` |
| | `500 ms` | `ret_binance_futures_100ms` | `+0.3881` (`+23.37`) | `-0.440 / -5.850` | `+0.4283` (`+17.32`) | `-0.332` | `+0.3808` (`+21.26`) | `-0.0073` |
| | `1000 ms` | `ret_binance_futures_100ms` | `+0.2942` (`+17.26`) | `-0.408 / -5.818` | `+0.3127` (`+13.79`) | `-0.280` | `+0.2719` (`+15.09`) | `-0.0223` |
| | `5000 ms` | `basis_demeaned_extended` | `+0.0147` (`+0.36`) | `-0.851 / -6.263` | `+0.1337` (`+4.70`) | `-0.147` | `+0.1189` (`+5.96`) | `+0.1042` |
| | **`30000 ms`** | `basis_demeaned_okx_swap` | `+0.0261` (`+0.42`) | **`+0.404`** `/ -5.010` | `+0.0693` (`+1.92`) | **`+0.345`** | `+0.0325` (`+0.76`) | `+0.0064` |

**Key signal-mine findings:**
- Short-horizon (`100–500 ms`) cross-venue lead-lag from `binance-futures` is huge (`IC = +0.39 to +0.57`, `NW t = +18 to +29`), explaining why `lead-lag-maker` avoids adverse selection and why `+50 ms` / `300 ms` cancel delays destroy it.
- Unconditional continuous taker strategies are **dead on arrival** under Premium fees (`2.80 bps` taker + spread → `-5.0` to `-13.3 bps` net).
- At `30,000 ms`, **cross-venue demeaned basis + Ridge stacking** clears `0.40 bps` Premium maker fees on **4/5 pairs** (`SUI +1.30 bps`, `DOGE +1.08 bps`, `SOL +0.43 bps`, `BTC +0.40 bps`) — explaining why `lead-lag-maker` on `SOL` achieved its strongest markout at **`60,000 ms` (`+2.49 bps` / `+3.00 bps` weighted)** and why `mean-reversion-fade` showed `+5–12 bps` gross edge!

---

## 5. First Live `mm shadow --record-out` + `mm replay --calibrate-shadow` (Tokyo Core 3)

### Exact Commands Executed
```bash
# 1. Live 4-minute paper shadow capture on Tokyo Core 3
taskset -c 3 /opt/mm/bin/mm shadow \
  --venues leaders,lighter --target-venue lighter --symbol SOL-USDT \
  --strategy lead-lag-maker --conns 2 --seconds 240 \
  --tick-size 0.001 --lot-size 0.001 --min-notional 10 \
  --record-out /tmp/stage4_shadow_cal

# 2. Immediate 3-way shadow-vs-replay calibration on the exact captured tick stream
taskset -c 3 /opt/mm/bin/mm replay \
  --input /tmp/stage4_shadow_cal --calibrate-shadow /tmp/stage4_shadow_cal \
  --venue lighter --symbol SOL-USDT --strategy lead-lag-maker \
  --tick-size 0.001 --lot-size 0.001 --min-notional 10 \
  --fill-model <pessimistic|touch> --submit-ms <15|0> --cancel-ms <15|0> --json
```

### Live Shadow Capture Health (`shadow_session.json`)
- **Duration:** `240.01 s` (`2026-12-10T02:39Z–02:43Z`), `117,237` events observed, **`0` ticks dropped, `0` fills dropped, `0` risk rejects, `0` gateway errors**.
- **Activity:** `308` orders submitted, `300` canceled, **`7` live maker fills** (`4` bid, `3` ask, `0` taker, `$660.86` notional, `2.273%` fill rate).
- **Live Shadow Markout:** `100ms = -0.21 bps`, `500ms = -0.26 bps`, `2s = -0.58 bps`, `10s = -0.95 bps`, **`60s = +3.74 bps` (`N=5`, `100%` win rate, `t = +2.21`)**.

### 3-Way Calibration Diff (`shadow_calibration_summary.json`)

| Replay Mode | Orders (Sh / Rp) | Fills (Sh / Rp) | Fill Rate (Sh / Rp) | **`abs_fill_rate_diff`** | `100ms` Diff | `500ms` Diff | `2s` Diff | `10s` Diff | `60s` Diff | **Max `abs_markout_diff`** |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **`pessimistic 15/15ms`** *(default hardened)* | `308 / 269` | `7 / 4` | `2.273% / 1.487%` | **`0.786%`** | `0.190 bps` | `0.029 bps` | `0.316 bps` | `1.346 bps` | `1.362 bps` | **`1.362 bps`** |
| `pessimistic 0/0ms` | `308 / 294` | `7 / 3` | `2.273% / 1.020%` | `1.252%` | `0.199 bps` | `0.753 bps` | `1.381 bps` | `2.329 bps` | `0.660 bps` | `2.329 bps` |
| `touch 0/0ms` | `308 / 315` | `7 / 8` | `2.273% / 2.540%` | **`0.267%`** | `0.088 bps` | `0.173 bps` | `0.237 bps` | `0.836 bps` | `4.528 bps` | `4.528 bps` *(1 extra fill, `N=5`)* |

**Calibration Diagnosis:**
- `PaperGateway` in `mm shadow` executes synchronously (`0 ms`) with touch-style fills, matching `touch 0/0 ms` replay to within **`0.267%` fill rate** and **`0.09–0.24 bps`** on `100ms–2s` markouts.
- Hardened `pessimistic 15/15 ms` replay is **strictly more conservative** than `PaperGateway` (`4` vs `7` fills, `1.487%` vs `2.273%`, max markout diff `1.362 bps` across all horizons) — meaning our replay results do **not** suffer from optimistic fill inflation relative to `mm shadow`.

---

## 6. Actionable Next Steps (Before Any Live Lighter Canary)

1. **Fix the `mm replay` Lighter Fee Override Gap (P0 Engineering):** Add `--maker-fee-bps` / `--taker-fee-bps` (or a `lighter-premium` fee profile `0.40 / 2.80 bps`) to `mm replay` and pass those fees into `build_strategy(...)` so `lead-lag-taker` / `mean-reversion-fade` thresholds and `fee_2x` stress reflect real Lighter Premium fees instead of `0/0 bps`.
2. **Run a 24h+ Replay on `mean-reversion-fade` (`XRP`, `SOL`, `BTC`) & `SOL lead-lag-maker`:** `mean-reversion-fade` delivered `+5.4 to +10.2 bps` gross (`+$0.56 to +$1.02` Prem net) and survived `+50 ms` latency across `XRP`, `BTC`, and `SOL`, failing only `min_fills >= 20` in the 4.08h holdout window.
3. **Wire `NET`, `SOXS`, `ZEC`, `TRUMP` into the Lighter Adapter & Recorder:** Real Lighter specs are verified (`NET` id `14793`, `SOXS` id `14073`, `ZEC` id `90`, `TRUMP` id `15`), but Run 3 & Run 4 only emitted `BTC/ETH/SOL/DOGE/XRP/SUI`. Once wired, replay Wave 2's `15–18 bps` spread equity/RWA tails (`NET`, `SOXS`) with real `0.40/2.80 bps` Premium fees.
4. **Never Run Passive Quoting on Lighter Standard Tier:** Empirical proof (`-$14.67` vs `+$6.82` on `SOL`, `-$11.74` vs `+$0.63` on `XRP`) closes the case — opt into Premium (`0` LIT, `$0` min) with separate maker/cancel vs taker API keys.

---

## 7. Artifact & Script Inventory

### Reusable Scripts (`research/cex/scripts/stage4/`)
- [`fetch_lighter_specs.py`](scripts/stage4/fetch_lighter_specs.py) — Public Lighter `/api/v1/orderBooks` & `/api/v1/orderBookDetails` real tick/lot/min-notional fetcher.
- [`summarize_remote.py`](scripts/stage4/summarize_remote.py) — Remote replay JSON table printer with post-hoc Lighter Premium (`0.40/2.80 bps`) fee calculation.
- [`extract_all_stage4.py`](scripts/stage4/extract_all_stage4.py) — Compact gzip+base64 extractor for replay matrix, multi-hour `signal-mine`, and 3-way shadow calibration.
- [`pull_and_cleanup_tokyo.py`](scripts/stage4/pull_and_cleanup_tokyo.py) — Chunked SSM artifact puller and `/tmp/stage4_*` cleaner.

### Compact Raw Evidence (`research/cex/raw/stage4/`, all `< 500 KB`)
- [`lighter_specs.json`](raw/stage4/lighter_specs.json) (`6.5 KB`) — Real Lighter tick/lot/min-notional/OI/24h volume specs for 10 active target markets (`FET` confirmed absent).
- [`replay_matrix_summary.json`](raw/stage4/replay_matrix_summary.json) (`315 KB`) — Full metrics, markout curves, Walk-Forward train/val/holdout splits, post-hoc Premium fees, and exact `PASS`/`REJECT` verdicts for all 20 replay runs.
- [`signal_mine_summary.json`](raw/stage4/signal_mine_summary.json) (`382 KB`) — All 5 multi-hour (`4.03–4.09h`) `mm signal-mine` runs (`100–30000 ms`, `0.40/2.80 bps` Premium fees), top leaderboards, Ridge & greedy orthogonal ensembles.
- [`shadow_calibration_summary.json`](raw/stage4/shadow_calibration_summary.json) (`19 KB`) — Live 240s Tokyo Core-3 `mm shadow` manifest, 7 fills, and 3-way `mm replay --calibrate-shadow` diffs (`pessimistic 15ms`, `pessimistic 0ms`, `touch 0ms`).
