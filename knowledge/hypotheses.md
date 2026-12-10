# Falsifiable Microstructure & Stat-Arb Hypotheses (`HYPOTHESIS`)

> **Design constraints:**
> - **Horizon:** `200 ms – 15 min` (explicitly avoiding 1–50 ms passive colocation speed races on majors!).
> - **Venues:** Long-tail CEX perps (Gate, MEXC, Bitget, KuCoin, HTX, BingX, Kraken) + low-fee / zero-fee DEX perps (Lighter, Paradex, Hyperliquid, Backpack, dYdX v4), guided by leader feeds (Binance Futures/Spot, Bybit, OKX, Coinbase).
> - **Epistemic bar:** Every hypothesis specifies an economic mechanism, expected gross/net edge in bps, required data, and an explicit OOS kill threshold.

---

### H-001: Cross-Venue Leader-Impulse Follow on Long-Tail Altcoin Perps (200 ms – 3 s)
- **Status:** `HYPOTHESIS`
- **Target Venues & Horizon:** **Leaders:** Binance Futures + Bybit + OKX; **Targets:** Lighter, Paradex, Hyperliquid, Gate.io, Backpack, KuCoin on mid/long-tail altcoins (ranks #20–#150 by OI). **Horizon:** `200 ms – 3 s`.
- **Mechanism:** When an informed sweep hits Binance/Bybit simultaneously (consensus return `|r| >= 8–15 bps` over `100–500 ms` with multi-venue agreement), slower market makers on long-tail venues re-quote with a `200–800 ms` lag due to thinner quoting coverage, higher cancel latency, or rate-limit budgets. On zero-fee venues (Lighter Standard, Paradex) or maker-fee venues where we step in front of the lagging side, the residual convergence exceeds fees.
- **Expected Edge:** Gross `+6 to +15 bps` per event; Fee drag `0 bps` (Lighter/Paradex) or `1.5–4.0 bps` (maker entry / passive exit on Hyperliquid/Gate/Backpack); Target Net `+3 to +10 bps` per trade.
- **Required Data / Features:** Synchronized BBO + trade streams from leaders & target; rolling 20s demeaned basis `b_i(t)`; multi-leader consensus jump detector (at least 2 leaders agree within 150 ms); target book age & spread filter.
- **Falsification Criterion:** On `>= 7` days OOS Parquet data (`N >= 300` events across `>= 10` alt symbols), if simulated net markout at `1 s / 3 s` (including measured Tokyo execution RTT + realistic fill probability / taker fee) has 95% CI lower bound `<= 0 bps`, **REFUTE**.

### H-002: Single-Venue Overshoot & Momentum Fade on Thin DEX/Tier-2 Books (500 ms – 30 s)
- **Status:** `HYPOTHESIS`
- **Target Venues & Horizon:** **Targets:** Lighter, Hyperliquid, Backpack, Gate.io, KuCoin (especially alts & SOL/XMR/mid-caps). **Horizon:** `500 ms – 30 s`.
- **Mechanism:** Retail market orders or forced liquidations on a single thin venue sweep 3–8 price levels, creating an idiosyncratic dislocation (`|target_mid - demeaned_leader_consensus| >= 8–20 bps`) while Binance/Bybit/OKX do NOT move. Passive liquidity (or zero-fee taker/post-only fade on Lighter/Paradex) captures mean reversion as arbitrageurs refill the book. (Direct evolution of `config/lighter_momentum_fade.yaml`, fixed with multi-venue consensus gating!)
- **Expected Edge:** Gross `+5 to +18 bps`; Fee drag `0 bps` (Lighter/Paradex) or `1.5–3.0 bps` (maker-maker); Target Net `+4 to +12 bps`.
- **Required Data / Features:** Target trades & BBO; leader consensus mid (`median` of Binance/Bybit/OKX demeaned mids); leader volatility filter (reject if leaders are moving in the same direction -> avoids catching a falling knife!).
- **Falsification Criterion:** On `>= 7` days OOS (`N >= 250` dislocations `>= 8 bps`), if net PnL after `5 s / 15 s / 30 s` horizon (including realistic Lighter execution delay `A-002` and adverse fills when leaders subsequently break out) has Sharpe `< 1.0` or 95% CI includes `0 bps`, **REFUTE**.

### H-003: Cross-Venue Basis Mean Reversion (Pairs / Spread Stat-Arb, 30 s – 15 min)
- **Status:** `HYPOTHESIS`
- **Target Venues & Horizon:** Long/short hedged legs across **low-fee / Tier-2 perp pairs** (e.g., Hyperliquid vs Lighter, Lighter vs Paradex, Gate vs KuCoin, Backpack vs Hyperliquid) on 20–50 overlapping symbols. **Horizon:** `30 s – 15 min`.
- **Mechanism:** Fragmented retail demand, isolated liquidation cascades, and differing funding intervals cause temporary cross-venue perp-vs-perp basis dislocations (`z-score >= 2.5`, `>= 12–30 bps` spread) that revert cleanly over minutes as slow cross-venue arbitrageurs rebalance inventory. Entering passively (maker-maker or maker-zero-fee) avoids taker fee drag and requires zero sub-10ms speed.
- **Expected Edge:** Gross `+10 to +25 bps` round-trip; Fee drag `0 to 4 bps` (maker on both legs); Target Net `+6 to +18 bps` per converged round-trip.
- **Required Data / Features:** 1s resampled BBO mids + funding rates + 24h OI across all venues; rolling 30m/2h spread mean & EWMA std; funding-differential adjustment (don't fade a structural funding-justified basis!).
- **Falsification Criterion:** On `>= 14` days OOS across `>= 15` overlapping pairs (`N >= 200` trades), if maker-entry (with realistic queue fill & leg-risk timeout penalty) fails to beat `+2 bps` net per round-trip with 95% CI > 0, **REFUTE**.

### H-004: Post-Liquidation Cascade Reversal on Leveraged Perp Venues (5 s – 5 min)
- **Status:** `HYPOTHESIS`
- **Target Venues & Horizon:** Lighter (`liquidation_trades` explicitly tagged in WS!), Binance/Bybit/OKX/Hyperliquid liquidation bursts -> execution on Lighter, Hyperliquid, Gate.io, Bitget. **Horizon:** `5 s – 5 min`.
- **Mechanism:** Forced liquidation engines dump size insensitively into thin books (note: Lighter's `trade` channel explicitly separates `liquidation_trades`!). Once the forced-flow burst exhausts (measured by trade-intensity decay + leader stabilization), price exhibits predictable mechanical bounce (`10–40 bps` on alts).
- **Expected Edge:** Gross `+12 to +35 bps`; Fee drag `0–6 bps`; Target Net `+6 to +20 bps`.
- **Required Data / Features:** Trade stream with liquidation flags (Lighter `liquidation_trades`, Binance forceOrder, or inferred large one-sided sweeps > 5σ volume in 2s); orderbook replenishment ratio; multi-venue price dispersion.
- **Falsification Criterion:** On `>= 14` days OOS (`N >= 100` cascade events), if post-exhaustion reversal markout at `30 s / 2 min / 5 min` fails to exceed `2×` round-trip fees with positive t-stat (`t > 2.0`), **REFUTE**.

### H-005: Pre-Funding & Post-Funding Settlement Drift (1 min – 15 min Around Hourly / 8h Funding)
- **Status:** `HYPOTHESIS`
- **Target Venues & Horizon:** **Hourly funding venues** (Hyperliquid, Lighter, Paradex, dYdX v4, Kraken) vs **8-hour funding venues** (Binance, Bybit, OKX, Gate, Bitget, KuCoin, MEXC) on extreme funding symbols (`|funding| >= 5 bps` per 8h or `>= 1 bp/hr`). **Horizon:** `T-10 min` to `T+5 min`.
- **Mechanism:** Crowded carry traders enter right before funding timestamps to harvest extreme funding and unwind immediately after `T+0s` (creating a predictable `T-5m -> T-0s` pressure and `T+0s -> T+2m` snapback, often exceeding the funding payout itself on illiquid altcoins). Hourly funding on DEXs vs 8h funding on CEXs creates recurring, scheduled basis kinks.
- **Expected Edge:** Gross `+8 to +25 bps` on extreme-funding coins; Fee drag `0–5 bps`; Target Net `+4 to +15 bps`.
- **Required Data / Features:** `markPrice` / `indexPrice` / `fundingRate` streams (`tickers` / `market_stats` / `markPrice@1s`) across all venues; historical spot-perp basis around UTC `00:00, 08:00, 16:00` and hourly marks.
- **Falsification Criterion:** Across `>= 30` settlement windows (`>= 20` extreme-funding coin-events), if net PnL after funding payment + fees + spread crossing has 95% CI lower bound `<= 0 bps`, **REFUTE**.

### H-006: Spot-vs-Perp Lead-Lag & Coinbase US-Session Institutional Flow Signal (500 ms – 60 s)
- **Status:** `HYPOTHESIS`
- **Target Venues & Horizon:** **Signals:** Coinbase Exchange Spot (`BTC-USD`, `ETH-USD`, `SOL-USD`) + Binance Spot (`BTCUSDT`) vs Perp basis (`spot_mid - perp_mid`); **Execution:** Lighter, Paradex, Hyperliquid, Backpack. **Horizon:** `500 ms – 60 s`.
- **Mechanism:** During US market hours (13:30–21:00 UTC, ETF/institutional TWAPs), large spot inflows hit Coinbase USD first, expanding the Coinbase-Binance premium and spot-perp basis before retail perp venues fully reprice. Conditioning perp entries on sustained spot-led order flow (`5 s – 30 s` cumulative volume delta on Coinbase + Binance Spot) separates genuine macro repricing from perp-only stop hunts.
- **Expected Edge:** Gross `+4 to +10 bps` over 15–60 s (or `+2–4 bps` reduction in adverse selection when used as a skew/filter on maker strategies).
- **Required Data / Features:** Coinbase Exchange `match` + `ticker` CVD; Binance Spot `trade` CVD; spot-perp basis delta; UTC session indicator.
- **Falsification Criterion:** On `>= 14` days OOS (`N >= 500` US-session impulses), if spot-CVD feature adds `< 0.5 bps` OOS markout improvement (or `< 0.01` incremental $R^2$ on 10s–60s perp returns) over perp-only features, **REFUTE**.

### H-007: Multi-Venue Trade-Burst & Queue-Depletion Imbalance Predictor (200 ms – 5 s)
- **Status:** `HYPOTHESIS`
- **Target Venues & Horizon:** Aggregate signed trade flow + top-5 book imbalance across **top 5 liquid venues** (Binance Futures, Bybit, OKX, Gate, Hyperliquid) predicting `500 ms – 5 s` mid-price moves on **zero/low-fee execution venues** (Lighter, Paradex, Hyperliquid).
- **Mechanism:** Individual venue orderbooks are noisy (spoofing, hidden iceberg orders, single-venue wash/MM refreshes). Aggregating USD-normalized Order Flow Imbalance (OFI) and signed trade intensity across 5+ independent matching engines cancels venue-specific noise and isolates genuine cross-market directional pressure well ahead of a 1–5 s move.
- **Expected Edge:** Gross `+3 to +8 bps` at 1–5 s; viable as a standalone directional signal on 0-fee venues (Lighter/Paradex) and as an inventory-skew / adverse-selection shield on Tier-2 maker venues.
- **Required Data / Features:** USD-normalized L1–L5 OFI + trade CVD across Binance/Bybit/OKX/Gate/Hyperliquid with exchange-timestamp alignment.
- **Falsification Criterion:** On `>= 7` days OOS walk-forward ridge/logistic regression, if directional accuracy on `|r_{2s}| >= 5 bps` moves fails to exceed `55%` or simulated 0-fee/low-fee net EV `<= 0 bps`, **REFUTE**.

### H-008: Passive Liquidity Provision with One-Sided Instant Cancel & Quota-Aware Repricing on Zero-Fee Venues (1 s – 2 min)
- **Status:** `HYPOTHESIS`
- **Target Venues & Horizon:** Lighter Standard (`0/0 bps`, subject to `sendtx` quota) & Paradex (`0/0 bps` retail or `0.5 bps` maker) on wide-spread mid-caps (spread `>= 4–12 bps`). **Horizon:** Quote lifetime `1 s – 2 min`.
- **Mechanism:** Unlike 1–50 ms quoting on 1-tick BTC books, quoting wide-spread long-tail pairs at `2–6 bps` half-spreads with **quota-conserving deadbands** (only re-quote when fair value moves `> 2.5 bps`, and trigger **one-sided instant cancel** only on the adverse side when leader consensus jumps `> 3 bps`) stays inside Lighter's `sendtx` quota while harvesting wide spreads from impatient retail flow.
- **Expected Edge:** Gross spread capture `+4 to +10 bps` per round-trip minus `-2 to -5 bps` adverse selection; Fee drag `0 bps`; Target Net `+1.5 to +5 bps` per fill.
- **Required Data / Features:** Leader consensus fair value; Lighter/Paradex spread & queue depth; measured `sendtx` quota budget & cancel RTT (`A-002`).
- **Falsification Criterion:** In live/paper shadow-fill simulation with realistic queue priority & measured cancel RTT over `>= 7` days (`N >= 200` simulated fills), if 30s markout net of fees `<= 0 bps` or `sendtx` quota exhaustion occurs `> 1%` of ticks, **REFUTE**.

### H-009: Cross-Venue Dispersion / Latency-Regime Volatility Filter (Risk & Sizing Overlay, 1 s – 15 min)
- **Status:** `HYPOTHESIS`
- **Target Venues & Horizon:** All trading strategies across all venues. **Horizon:** `1 s – 15 min` regime state.
- **Mechanism:** During exchange overload / flash crashes, cross-venue mid-price dispersion (`IQR` across 8+ demeaned venues) and wire-lag (`local_recv_ns - exchange_ts_ns`) spike 5–20× *before* realized volatility peaks. Widening quotes / pausing passive MM and switching to momentum/liquidation strategies when dispersion or leader wire-lag exceeds `3σ` avoids the left-tail losses that wipe out weeks of small spread gains.
- **Expected Edge:** Not a standalone PnL generator — expected to cut **worst-5% adverse-selection markouts by `>= 30%`** and improve overall portfolio Sharpe by `>= +0.5`.
- **Required Data / Features:** Cross-venue demeaned mid IQR (`8+` venues); per-venue rolling wire-lag p95 (`chrony`-synced).
- **Falsification Criterion:** On `>= 14` days OOS across recorded volatility spikes, if conditioning passive strategies on dispersion/wire-lag fails to improve net Sharpe or cut tail drawdown by `>= 15%`, **REFUTE**.

### H-010: Altcoin Index / BTC-Beta Lagging-Basket Stat-Arb on Tier-2 & DEX Perps (10 s – 15 min)
- **Status:** `HYPOTHESIS`
- **Target Venues & Horizon:** Sector-correlated altcoin baskets (e.g., L1s `SOL/AVAX/SUI/NEAR`, DeFi/Meme clusters) on Hyperliquid, Lighter, Gate.io, Bitget, Backpack vs BTC/ETH perp leaders. **Horizon:** `10 s – 15 min`.
- **Mechanism:** When BTC/ETH breaks out sharply (`>= 20–40 bps` over 10–60 s), liquid beta-1.5 alts on Binance reprice within seconds, whereas illiquid same-sector alts on DEXs/Tier-2 venues lag by `10 s – 3 min` (or overreact and revert against their rolling sector beta). Beta-neutral basket trades neutralize broad market direction and operate comfortably above any sub-second latency race.
- **Expected Edge:** Gross `+10 to +30 bps` over 1–10 min; Fee drag `0–4 bps` (maker / 0-fee DEX); Target Net `+5 to +15 bps`.
- **Required Data / Features:** 1s OHLCV / mid bars across `20–50` symbols on Binance + target DEX/Tier-2 venues; rolling 24h–72h realized beta to BTC & sector equal-weight index; volume/OI liquidity filter.
- **Falsification Criterion:** On `>= 30` days walk-forward OOS (using 1s–1m bar history + live Parquet validation, `N >= 300` basket signals), if net annualized Sharpe `< 1.5` or net return per leg `< 2 bps` after realistic fees + slippage, **REFUTE**.

---

## DeFi, HIP-3 & AU Long-Tail Hypotheses (Wave 2A / DeFi Waves 1–6)

> These relax the `200 ms – 15 min` horizon above where the mechanism is carry or an atomic on-chain action. Every one is still capped by the AGENTS.md operator rules: AU-legal execution only, Eriks's sign-off before live, `$30–$40` loss cap per experiment.

### H-011: Hyperliquid Cross-HIP-3-DEX Funding Carry & Basis (`xyz` ↔ `io` ↔ `para`)
- **Status:** `HYPOTHESIS`
- **Target Venues & Horizon:** Hyperliquid L1 HIP-3 DEXs `xyz`, `io`, `para` on overlapping USDC equity/ETF perps (`NVDA`, `MU`, `NBIS`, `EWY`, `ANT/ANTH`, `CRCL`, …). **Horizon:** funding carry `1–30 days`; taker-taker basis `15–60 s`.
- **Mechanism:** Each HIP-3 DEX is its own margin silo (`noCross` / `strictIsolated` on many assets), and books under `$100k` depth keep portfolio-margin HFTs out. Funding on the same underlying differs persistently across DEXs (`100%` 24h persistence on the core pairs, `M-018`), and short-lived basis crosses survive `+30 s` delays.
- **Expected Edge:** Carry even at the shadow eval's `18 bps` stress round trip (unscaled core fees, `M-018`): `+15%` to `+48%` net 1× APR on the persistent pairs (`$95–$220/mo` at `$5k`). Active taker basis only exists at the growth-mode rate (`0.9 / 0.3 bps`, `3.6 bps` round trip, `A-009`): `+2` to `+5 bps` net per cycle on `$500–$4k` depth-capped tickets. A pair without growth mode pays `36 bps` round trip.
- **Required Data / Features:** Synchronized `l2Book`, `metaAndAssetCtxs` (`oraclePx`, `funding`, `growthMode`, `deployerFeeScale`, margin mode) and `fundingHistory` per DEX; `userFees`; `clearinghouseState` per DEX for live MTM; scheduled US earnings dates.
- **Falsification Criterion:** **REFUTE** if any holds: (1) the first `$10` live fill shows taker `> 1.5 bps` or maker `> 0.5 bps` (kills active basis, not carry); (2) the 7-day cross-DEX net funding spread falls below `8%` APR across the top 5 pairs; (3) a 14-day shadow shows 30 s maker markout on `para`/`io` below `-1.0 bps`; (4) the DEXs disable `growthMode` on the core pairs and the 7-day net funding spread no longer clears the `36 bps` non-growth round trip by `8%` APR (losing growth mode alone kills active basis, as in (1), not carry). Oracle parity `> 15 bps` or a missing growth-mode flag rejects a pair before entry, not the hypothesis.

### H-012: HyperEVM Isolated Lending Liquidations (Morpho Blue + HyperLend)
- **Status:** `HYPOTHESIS`
- **Target Venues & Horizon:** HyperEVM (`999`) Morpho Blue and HyperLend markets (`kHYPE`, `WHYPE`, `wstHYPE`, `UBTC`, `UETH` vs `USDC`/`USD₮0`); Monad Euler v2 only after a forked-chain test. **Horizon:** atomic, one block.
- **Mechanism:** Liquidation bonuses are `1,000–2,000 bps`, gas is `0.44%–6.70%` of the bonus on `>$500` tickets (`M-017`), and the field is a crowd of small bots (36 bots, top share 11.1%), not one dominant searcher. A fast `newHeads` race plus a clean, exactly-sized unwind can win a share without principal (Morpho repays inside `onMorphoLiquidate`; HyperLend uses a `4 bps` flash loan).
- **Expected Edge:** `400–1,800 bps` of notional net on won tickets after gas, HyperLend's `10%` protocol fee and `30–150 bps` unwind slippage; monthly PnL is lumpy and volatility-driven.
- **Required Data / Features:** `newHeads` WS race across `rpc.purroofgroup.com` + `drpc`; Multicall3 borrower/oracle/pool reads pinned to one block; startup + periodic borrower discovery from `Borrow` logs; Algebra Integral / Uniswap V3 pool state; per-reserve `getConfiguration`.
- **Falsification Criterion:** Over a 14-day shadow, **REFUTE** if the simulated win rate on `>$500` liquidations is `< 10%`, or realized winning gas exceeds `40%` of gross bonus across 10 consecutive events, or `eth_call` unwind output mismatches the realized pool output by `> 50 bps`, or the transaction needs `> 1.85M` gas.

### H-013: Ethereum ERC-4626 Cooldown & Fixed-Rate Carry (`strUSD` Silo Rotation + 1× Pendle PT)
- **Status:** `HYPOTHESIS`
- **Target Venues & Horizon:** Ethereum mainnet `strUSD` (`StakedTrUSD`, 7-day cooldown via `silo()`) rotated across 7 weekday wallets, plus unlevered Pendle v2 PTs (`PT-reUSD`, `PT-fxSAVE`, `PT-siUSD`). **Horizon:** 7 days (cooldown) to PT maturity.
- **Mechanism:** Holders who will not wait 7 days sell `strUSD` below `convertToAssets` on Curve/Fluid; buying the discount and running the cooldown captures it. PTs pay a fixed implied rate to maturity. Both survive `+10 blocks` / `+30 min` of delay.
- **Expected Edge:** `strUSD` `~+42 bps` per 7-day cycle (`~22%` total USDC APR, capped at `$20k`); unlevered PT carry `6%–8%` implied. Blended `~12%–22%` APR on `$15k–$50k`: near `22%` while everything fits under the `$20k` `strUSD` cap, falling toward `12%–14%` at `$50k` as the rest sits in PTs.
- **Required Data / Features:** Live KyberSwap quotes (no hard-coded spread), `convertToAssets`, `cooldownDuration`, silo balance vs TVL, `trUSD/USDC` price, `reportLoss` events, Pendle market state, Morpho utilization.
- **Falsification Criterion:** **REFUTE** if the gross `strUSD` USDC cycle spread falls below `20 bps` (below `10 bps` net over carry) for 7 days. **Halt** (and refute if it recurs) on silo balance `> 35%` of TVL, `trUSD < $0.995`, `cooldownDuration > 604800 s`, any drop in `convertToAssets`, or a Morpho PT market above `91.5%` utilization for `> 24 h`. `apyUSD`/`apxUSD` stays excluded (`R-010`).

### H-014: Lighter Premium Maker on Active Equity/RWA Tails (`NET`, `SOXS`, …)
- **Status:** `HYPOTHESIS`
- **Target Venues & Horizon:** Lighter Premium account on genuinely active tail perps (`NET`, `SOXS` today; re-screened each week), excluding majors (`SOL`, `ZEC`: 1–2 bps spreads, 40+ makers) and dead tails (`AZTEC`). **Horizon:** quote life `1 s – 2 min`.
- **Mechanism:** Premium gives `0 ms` cancels at `0.40 bps` maker (`A-002`), while tails like `NET` (15.5 bps spread, 19.8 prints/min, ~12 makers) and `SOXS` (18.1 bps, 7.2 prints/min) are too small for the large market makers. Wide quotes with one-sided adverse cancels, led by a reference price from outside Lighter, capture part of the spread.
- **Expected Edge:** Gross `+4 to +8 bps` per fill (half-spread minus adverse selection); fee drag `0.4 bps` maker; target net `+2 to +5 bps` per fill.
- **Required Data / Features:** Lighter `order_book` + trades with distinct-maker counts; leader reference (a Binance TradFi perp where one is listed, the HIP-3 `oraclePx` otherwise, Swissquote for metals/FX); per-key cancel latency; quota counters.
- **Falsification Criterion:** **REFUTE** a symbol whose 7-day median is `< 5` prints/min or `< $500k/day`. **REFUTE** the hypothesis if a 7-day shadow (`N >= 200` simulated fills, measured Premium cancel latency, FIFO queue position) shows 30 s markout net of the `0.40 bps` maker fee `<= 0 bps`, or if the live Premium fee or cancel latency contradicts `A-002`.

### H-015: CoinJar `0 bps` Maker on AUD Stablecoin Pairs (`USDCAUD`, `USDTAUD`)
- **Status:** `HYPOTHESIS`
- **Target Venues & Horizon:** CoinJar Exchange (AUSTRAC-registered spot, AU-legal, AU passport KYC) `USDCAUD` and `USDTAUD`; hedge reference `AUD/USD` (Swissquote ECN). **Horizon:** quote life `10 s – 10 min`; inventory flattened daily.
- **Mechanism:** CoinJar charges `0.00%` maker on stablecoin/AUD pairs and `$0` AUD PayID withdrawals, while `USDCAUD` shows real retail flow (11.8 prints/min, 13.2 bps spread, `$115k` top-5 depth, `M-020`). A maker quoting around the FX-implied fair value earns part of the spread with no derivatives or ASIC exposure.
- **Expected Edge:** Gross `+3 to +6 bps` per fill; fee drag `0 bps` maker; net after FX/inventory drift `+1 to +4 bps`. Capacity is small (retail-sized), so this is a side-pocket, not a core strategy.
- **Required Data / Features:** CoinJar order book + trades (`USDCAUD`, `USDTAUD`); Swissquote `AUD/USD` ECN BBO; USDC/USDT peg; CoinJar fills with fee fields.
- **Falsification Criterion:** **REFUTE** if a `$20` live API fill (after Eriks's sign-off) shows a maker fee `> 0 bps`, or if a 14-day shadow (`N >= 100` simulated fills) shows net 60 s markout after FX hedge cost `<= 0 bps`, or if `USDCAUD` falls below `3` prints/min on 7-day median.
