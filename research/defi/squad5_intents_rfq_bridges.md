# Squad 5 Recon: Intent Solvers, RFQ & Cross-Chain Bridge Fillers

- **Squad:** `squad5-intents-rfq-bridges`
- **Date (UTC):** `2026-12-09` (`11:08–11:27 UTC`)
- **Git SHA:** `316b49c`
- **Vantage:** Live read-only public REST API & public JSON-RPC probes (zero live keys, zero order entry, zero spend)
- **Reference Spot Snapshot (`coins.llama.fi`, `2026-12-09T11:11–11:21Z`):** `ETH = $1,447.13`, `WBTC = $48,623.32`, `SOL = $60.49`, `USDC = $0.9999`, `USDT = $0.9993`

---

## Executive Verdict

Major EVM-to-EVM stablecoin bridging (`1.00–1.04 bps`), Ethereum/Base/Arbitrum/BNB CoW batch auctions (`10–22.5` competing solvers/auction, `0.46%` score gaps), Ethereum/Base/Arbitrum UniswapX (`-21 to -23 bps` price improvement vs `startAmount`), and Solana `USDC↔SOL` JupiterZ RFQ (`4.03 bps` round-trip) are **verified shark tanks** (`REFUTED`).

However, four concrete, empirically persistent **uncompetitive pockets** stood out across live orderflow, on-chain competition concentration (`HHI`), fill latency (`5–10s`, not 1-block MEV), and CEX depth benchmarks:

| Rank | Pocket | Measured Competition | Measured Spread / Margin | Estimated Net Edge | Primary Friction Moat |
|---|---|---|---|---|---|
| **1** | **deBridge DLN Cross-VM & Cross-Asset Filler** (Solana ↔ Robinhood/BSC/Tron/HyperEVM; cross-asset intents) | **6 unique fillers total** (`HHI = 0.4002`), top-1 holds `57.4%`, fill latency `p50 = 5s / p95 = 44s` | `43.0–92.7 bps` cross-asset quotes (`$5k–$25k`); `31.0–58.3 bps` realized non-major stables | **`15–45+ bps`** cross-asset; **`4–12 bps`** underserved stables | Multi-VM inventory (EVM + Solana + Tron/Robinhood) + CEX hedge + batch unlock ops |
| **2** | **CoW Protocol Thin Chains: Gnosis (`xdai`) & Avalanche** (+ Polygon long-tail) | Gnosis: **1 solver wins `85.4%`** (`HHI = 0.7366`, **`81.2%` zero `referenceScore`**); Avax: **`92.3%` ≤3 solvers**, `22.1%` score gap | Gnosis `$25k` `USDC/WXDAI→WETH = 61.5–65.6 bps`; Avax `surp_p50 = 161.7 bps`, `fee_p50 = 36.5 bps` | **`15–40 bps`** on internalized CEX-hedged majors & mid-cap batches | CoW solver bonding/onboarding + thin local DEX liquidity favoring private inventory |
| **3** | **Across Protocol Frontier / Asymmetric Rebalance Filling** (zkSync WETH/stables, MegaETH ETH, HyperEVM/Monad/Tempo) | **`1–2` active relayers** on frontier corridors (`HyperEVM→Arb` `p50_lat = 10s`); `61.2%` open competition; `41.5%` exclusive miss rate | `zkSync→*`: **`14.4–14.9 bps`** pure capital fee; `MegaETH→Base WETH`: **`200.5 bps`** Across vs **`12.0 bps`** Relay rebalance (pending contract check) | **`8–12 bps`** on zkSync / frontier capital fees; up to **`~170 bps`** on MegaETH if origin-repayment `lpFee = 0` holds | Canonical bridge lockup / cross-bridge inventory rebalancing + frontier RPC/ops |
| **4** | **Solana Mid-Tail RFQ Quoting (JupiterZ / DFlow)** (`JTO`, `PYTH`, `WIF`, `RAY`, `POPCAT` at `$5k–$25k`) | JupiterZ RFQs **drop out completely at `$25k`** on `JTO`, `PYTH`, `WIF` (fallback to `metis` AMM) | `$25k` RT vs Binance depth: `JTO` `990 vs 77 bps`, `PYTH` `259 vs 82 bps`, `WIF` `219 vs 75 bps`, `RAY` `96 vs 42 bps` | **`15–60+ bps`** one-way after Binance sweep + taker/hedging fees | Fragmented SPL inventory management + RFQ onboarding + Solana/CEX dual-leg hedging |

---

## 1. Method & Provenance

All scripts are self-contained Python 3 stdlib scripts under `research/defi/scripts/squad5/` with raw outputs saved under `research/defi/raw/squad5/` (all files `<310 KB`).

### Endpoints & Public RPCs Queried (`[MEASURED]`)
| Protocol / Source | Exact Endpoint / RPC | UTC Timestamp | Sample Size `N` | Raw Artifact |
|---|---|---|---|---|
| **Across Protocol** | `GET https://app.across.to/api/swap/chains`, `/api/available-routes`, `/api/suggested-fees`, `/api/limits` | `2026-12-09T11:11–11:14Z` | `24` chains, `1,041` routes; **`360` corridors × `4` sizes** (`$1k, $5k, $25k, $100k` = `1,440` quote calls) | [across_routes_summary.json](raw/squad5/across_routes_summary.json), [across_fee_grid.json](raw/squad5/across_fee_grid.json) |
| **Across Live Deposits** | `GET https://app.across.to/api/deposits?limit=100&skip=...` + per-chain `destinationChainId` / `originChainId` for 14 frontier chains | `2026-12-09T11:13–11:14Z` | `500` global recent deposits + frontier pulls (`1,100+` unique deposits analyzed) | [across_deposits_audit.json](raw/squad5/across_deposits_audit.json) |
| **CoW Protocol (9 Chains)** | On-chain `eth_getLogs` (`Settlement(address)` topic `0x40338ce1...c4e9db4` on `0x9008d19f58aabd9ed0d60971565aa8510560ab41`) via 9 public RPCs + `GET https://api.cow.fi/{net}/api/v2/solver_competition/by_tx_hash/{tx}` + `/api/v1/orders/{uid}` + `POST /api/v1/quote` | `2026-12-09T11:17–11:19Z` | `5,059` on-chain settlements across `9` chains (`mainnet, arbitrum_one, base, polygon, bnb, xdai, avalanche, linea, plasma`); up to `35` auctions/chain; `281` older orderbook UIDs; `14` quote pairs × `3` sizes | [cow_solver_audit.json](raw/squad5/cow_solver_audit.json) |
| **Relay** | `GET https://api.relay.link/chains`, `POST https://api.relay.link/quote` | `2026-12-09T11:20–11:24Z` | `24` corridors × `3` sizes (`$1k, $5k, $25k`) + MegaETH fee breakdown | [quotes_and_fillers_audit.json](raw/squad5/quotes_and_fillers_audit.json), [pockets_verification.json](raw/squad5/pockets_verification.json) |
| **deBridge DLN** | `GET https://dln.debridge.finance/v1.0/supported-chains-info`, `/v1.0/dln/order/quote`; `POST https://stats-api.dln.trade/api/Orders/filteredList`, `GET /api/Orders/{id}` | `2026-12-09T11:20–11:27Z` | `24` corridors × `3` sizes; `250` live orders (state audit); `61` detailed taker records + `20` exact timestamp latency records | [quotes_and_fillers_audit.json](raw/squad5/quotes_and_fillers_audit.json), [latency_and_ux_check.json](raw/squad5/latency_and_ux_check.json) |
| **Mayan Finance** | `GET https://price-api.mayan.finance/v3/tokens`, `/v3/quote` (`sdkVersion=11_0_0&swift=true&mctp=true&fastMctp=true`) | `2026-12-09T11:20–11:21Z` | `24` corridors × `3` sizes (`9` succeeded; `12` returned HTTP 406 `ROUTE_NOT_FOUND` on Solana/Sui/Monad/Linea paths — logged explicitly) | [quotes_and_fillers_audit.json](raw/squad5/quotes_and_fillers_audit.json) |
| **UniswapX** | `GET https://api.uniswap.org/v2/orders?chainId={1,42161,8453,130,137}&limit=50..100` + `eth_getTransactionByHash` on Unichain & Polygon | `2026-12-09T11:21–11:26Z` | `50` recent orders × `5` chains (`250` orders) + `50` on-chain filler tx lookups | [quotes_and_fillers_audit.json](raw/squad5/quotes_and_fillers_audit.json), [latency_and_ux_check.json](raw/squad5/latency_and_ux_check.json) |
| **Jupiter Ultra / Swap v1 & Binance Spot Depth** | `GET https://lite-api.jup.ag/ultra/v1/order`, `/swap/v1/quote` + `GET https://api.binance.com/api/v3/depth?limit=100` | `2026-12-09T11:21–11:24Z` | `10` Solana tokens × `3` sizes (two-way round-trip) benchmarked against `7` live Binance spot books | [quotes_and_fillers_audit.json](raw/squad5/quotes_and_fillers_audit.json), [pockets_verification.json](raw/squad5/pockets_verification.json) |
| **Persistence & Trap Checks** | Re-sampled Across, Relay, and deBridge headline spreads at `t+0s`, `t+15s`, `t+30s` + CoW/Relay Base USDT→USDC swap check | `2026-12-09T11:23–11:24Z` | `3` time snapshots × `5` corridors + `50` recent Base USDT deposits | [pockets_verification.json](raw/squad5/pockets_verification.json) |

### Explicit API Failures, Rate Limits & Schema Quirks Logged
1. **CoW `/api/v1/auction`:** Returned HTTP `403 Forbidden` (solver-authenticated endpoint); `/api/v1/solver_competition/latest` returned `404` (deprecated in favor of **`/api/v2/solver_competition/latest`** and **`/api/v2/solver_competition/by_tx_hash/{tx}`**, which returned `200` on all 9 live chains; `lens` returned `404`).
2. **Relay `/requests/v2`:** Returned HTTP `404`; live quote endpoint `POST /quote` and `/chains` worked with `200`.
3. **Across `lpFeePct` schema trap:** Top-level `lpFeePct` in `/api/suggested-fees` is **always `"0"`** (legacy field). The real LP fee is in nested **`lpFee.pct`** (e.g., `199.71 bps` on `MegaETH→Arb WETH`), and cross-stable swap fees are in **`internalizedSwapFee.pct`** (e.g., `5.00 bps` on `Robinhood USDG→USDC` and `TRON USDT→USDC`).
4. **Mayan `v3/quote`:** Returned HTTP `406 ROUTE_NOT_FOUND` on Solana/Sui/Monad/Linea quotes with `sdkVersion=11_0_0`, while returning valid quotes (`200`) on EVM↔EVM routes (including `Base:USDC→HyperEVM:HYPE` and `Polygon:USDC→Avax:AVAX`).
5. **deBridge `stats-api.dln.trade`:** Rate-limited at 8 concurrent requests (HTTP `429`); subsequent gently-spaced sequential run (`0.6s` spacing) succeeded cleanly (`N=20` exact latency records). Timestamp field is camelCase `blockTimeStamp` (capital `S`).

---

## 2. Shark Tanks & Traps Ruled Out (`REFUTED` / Avoid)

### 2.1 Tier-1 EVM Stablecoin Bridging (`REFUTED` — 1 bp Shark Tank)
- `[MEASURED]` Across `/api/suggested-fees` (`2026-12-09T11:12Z`, `N=31` Tier-1 routes): `Ethereum↔Arbitrum↔Base↔Optimism` USDC/USDT quotes are crushed to **`1.00 bps` capital fee** (`1.00–1.01 bps` total at `$25k`), with `estimatedFillTimeSec = 1s`.
- `[MEASURED]` Relay `POST /quote` (`2026-12-09T11:20Z`): `Arb→Base USDC` is `1.04 bps` (`$5k`) / `1.01 bps` (`$25k`); `Eth→Arb USDC` is `1.04 bps` (`$5k`) / `1.01 bps` (`$25k`); `Solana→Eth USDC` is `0.87 bps` (`$5k`) / `0.81 bps` (`$25k`).
- `[MEASURED]` Across global recent `N=500` deposits (`497` filled, `3` unfilled): only `16` unique relayers exist protocol-wide (`HHI = 0.2555`), and the **top 3 relayers** (`0xFD03AbCA...`: `189`, `0x394311A6...`: `142`, `0x07aE8551...`: `74`) control **`81.5%`** (`405/497`) of all fills. Competing on 1 bp Tier-1 USDC requires institutional CEX-integrated treasury rebalancing with near-zero edge.

### 2.2 CoW Protocol High-Volume Chains (`REFUTED` — Shark Tanks) & Dead Chains (`REFUTED` — Volume Traps)
- `[MEASURED]` On-chain `Settlement(address)` scan + CoW v2 `solver_competition` (`2026-12-09T11:17–11:19Z`):

| CoW Chain | Settlements / hr (`N` scanned) | Unique On-Chain Winners (HHI) | Solvers / Auction (`p50 / mean`) | `%` 1-Solver Monopoly | `%` `≤3` Solvers | `%` Zero `referenceScore` | Rank1 vs Rank2 Gap (`p50`) | Verdict |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| **`mainnet`** | `304.63` (`4,082` in `13.4h`) | `28` (`0.0777`) | `20 / 22.51` | `11.4%` | `11.4%` | `11.4%` | `3.58%` | **REFUTED** (Shark Tank) |
| **`base`** | `128.25` (`114` in `0.89h`) | `14` (`0.1634`) | `14 / 13.37` | `0.0%` | `11.4%` | `0.0%` | `0.48%` | **REFUTED** (Shark Tank; `$25k` ETH quote `0.26 bps`) |
| **`arbitrum_one`** | `53.26` (`164` in `3.08h`) | `16` (`0.1849`) | `10 / 9.85` | `14.7%` | `17.6%` | `14.7%` | `0.46%` | **REFUTED** (Shark Tank) |
| **`bnb`** | `370.24` (`463` in `1.25h`) | `17` (`0.1597`) | `10 / 10.54` | `8.6%` | `17.1%` | `8.6%` | `4.79%` | **REFUTED** (Crowded; major quotes `-1.3 to -4.3 bps`) |
| **`linea`** | `0.16` (`31` in `190.4h`) | `2` (`0.9376`) | `1 / 1.00` | `100.0%` | `100.0%` | `100.0%` | `N/A` | **REFUTED** (Dead volume: `~4` fills/day; quotes `3,569–9,374 bps` broken) |
| **`plasma`** | `0.77` (`20` in `25.9h`) | `4` (`0.3750`) | `4 / 3.68` | `0.0%` | `26.3%` | `0.0%` | `0.001%` | **REFUTED** (Tiny volume `~18`/day + `0.001%` gap) |
| **`xdai` (Gnosis)** | `14.47` (`103` in `7.12h`) | `6` (`0.7366`) | `3 / 3.00` | **`25.0%`** | **`68.8%`** | **`81.2%`** | **`11.49%`** | **CANDIDATE POCKET #2** |
| **`avalanche`** | `4.29` (`87` in `20.3h`) | `7` (`0.2213`) | `3 / 2.65` | `11.5%` | **`92.3%`** | `11.5%` | **`22.07%`** | **CANDIDATE POCKET #2** |
| **`polygon`** | `13.35` (`89` in `6.67h`) | `10` (`0.2400`) | `5 / 4.62` | `17.6%` | `26.5%` | `20.6%` | `4.85%` | Secondary / Long-tail only |

### 2.3 UniswapX Across All 5 Chains (`REFUTED` — Shark Tank on Majors, Deprecated/Dead on Polygon & Unichain)
- `[MEASURED]` `GET https://api.uniswap.org/v2/orders?chainId={1,42161,8453,130,137}&limit=50` (`2026-12-09T11:21–11:26Z`):
  - **Ethereum (`Dutch_V2`, active `2026-12-09`):** `98.0%` fill rate, `0.0%` expired, `fill_decay p50 = -21.09 bps` (fillers give **21 bps price improvement BETTER than `startAmount`**).
  - **Base (`Dutch_V3`, active `2026-12-09`):** `100.0%` fill rate, `0.0%` expired, `fill_decay p50 = -22.57 bps`.
  - **Arbitrum (`Dutch_V3`, active `2026-12-09`):** `78.0%` fill rate, `22.0%` expired, `fill_decay p50 = -23.05 bps` (fills are hyper-competitive; expirations reflect adverse market moves past limit).
  - **Polygon (`Dutch` v1) — TRAP CAUGHT:** Initial decay metrics looked attractive (`fill_decay p50 = +16.51 bps`, `p90 = +51.20 bps`), **but timestamp verification proved the latest Polygon order was `2023-10-16T19:15:52Z`** (dead for 3+ years; and even in 2023 had `11` unique fillers, `HHI = 0.1232`).
  - **Unichain (`Priority`) — STALE:** Latest order timestamp was **`2026-09-28T05:55:51Z`** (>2 months inactive; `10` unique fillers when active, `HHI = 0.1744`).

### 2.4 Solana Major RFQ Pairs (`SOL`, `JUP`, `BONK`) & Across `Base → * USDT` Partial Trap
- `[MEASURED]` Jupiter Ultra vs live Binance spot orderbook (`2026-12-09T11:21–11:24Z`):
  - **`SOL`:** JupiterZ quotes **`4.26 bps` RT (`$5k`) / `4.03 bps` RT (`$25k`)** vs Binance raw book sweep `1.65 / 2.24 bps` RT (`~0.9–1.3 bps` one-way gap — completely unprofitable after CEX fees).
  - **`JUP`:** `$5k` JupiterZ `20.20 bps` RT vs Binance `17.41 bps` RT (`+1.4 bps` 1-way); `$25k` `metis` `30.44 bps` RT is *tighter* than Binance `37.35 bps` RT!
  - **`BONK`:** `$5k` JupiterZ `33.95 bps` RT is *tighter* than Binance `53.05 bps` RT (`-9.6 bps` 1-way).
- `[MEASURED]` **Across `Base → * USDT` (`0xfde4C96c8593536E31F229EA8f37b2ADa2699bb2`) Partial Trap:**
  - Across quotes `25.00 bps` `relayerCapitalFee` + `10.37 bps` `lpFee` = **`35.38 bps` total** (`$25k`), persistent across `+0s/+15s/+30s`.
  - **Trap check:** Live swaps of Base USDT → Base USDC on CoW Base & Relay cost **`17.85–18.65 bps` (`$5k`)** and **`18.06–18.87 bps` (`$25k`)** — bridged Base USDT trades at a structural ~18 bps discount to Base USDC! Moreover, total observed Across volume across the last `50` deposits (`07:27–11:13Z`, `3.77h`) was only **`$43,822`** (`~$279k/day` total across `8` active relayers, realized `p50_bps = 21.41 bps`). Real edge exists only as a minor secondary corridor (`~7–15 bps` net), NOT a 35 bps goldmine.

---

## 3. Top 4 Candidate Uncompetitive Pockets

---

### Pocket 1: deBridge DLN Cross-VM & Cross-Asset Intent Filler

- **Protocols & Chains:** deBridge DLN (`DlnSource` / `DlnDestination` contracts on EVM, Solana `7565164`, Robinhood Chain `4663`, BSC `56`, Tron `100000026`, Polygon `137`, HyperEVM `100000022`, Avalanche `43114`, Arbitrum `42161`, Base `8453`).
- **Endpoints:** `https://dln.debridge.finance/v1.0/dln/order/quote`, `https://stats-api.dln.trade/api/Orders/filteredList`, `https://stats-api.dln.trade/api/Orders/{id}`.

#### Economic Mechanism & Execution Flow
- **Inventory-bearing (not flash-loanable across chains).** A user creates a cross-chain order on `DlnSource` locking `giveToken` on Chain A and specifying `takeToken` + `takeAmount` on Chain B (typically computed from deBridge's quote engine, which embeds operating expenses + cross-asset swap slippage + taker margin).
- **Step-by-step flow:**
  1. Subscribe to `CreatedOrder` events on origin chains (or deBridge order stream) and evaluate `expected_profit = value(giveAmount_origin) - value(takeAmount_dest) - dest_gas - hedge_cost - unlock_gas - rebalance_cost`.
  2. Call `DlnDestination.fulfillOrder` on Chain B using local working inventory (`USDC`, `USDT`, `SOL`, `WETH`, `HYPE`, `AVAX`).
  3. Simultaneously delta-hedge any non-stablecoin exposure (`SOL`, `WETH`, `WBTC`, `HYPE`, `AVAX`) on Binance/Bybit/OKX spot or perps (using `rust_crypto_mm` execution path).
  4. Batch `sendUnlock` messages via deBridge messaging (amortizing the deBridge messaging fee over `10–50` filled orders per corridor!) to release locked `giveToken` on Chain A, and rebalance inventory periodically via CEX deposit/withdrawal or CCTP.

#### `[MEASURED]` Live Evidence
1. **Severe Fulfiller Oligopoly (`2026-12-09T11:20–11:27Z`, `N=250` orders / `61` detailed fills):**
   - `249/250` (`99.6%`) filled (`122 Fulfilled`, `124 ClaimedUnlock`, `3 SentUnlock`, `1 ClaimedOrderCancel`).
   - **Only `6` unique fulfillers across the entire sampled network (`HHI = 0.4002`)**:
     - `0x663dc15d3c1ac63ff12e45ab68fea3f0a883c251`: `35/61` (**`57.4%`**)
     - `0x555ce236c0220695b68341bc48c68d52210cc35b`: `15/61` (`24.6%`) — **top 2 fill `82.0%` of all orders!**
     - `2snHHreXbpJ7UwZxPe37gnUNf7Wx7wv6UKDSR2JckKuS` (Solana): `5/61` (`8.2%`, 100% of sampled Solana-dst fills)
     - Tron takers `THkZi2...` (`3`) & `TUd7GM...` (`2`).
2. **Slow Fill Latency — Zero Sub-Second Latency War (`N=20` exact `blockTimeStamp` diffs):**
   - `min = 1s`, `p25 = 2s`, **`p50 = 5s`**, **`p75 = 8s`**, **`p95 = 44s`**.
3. **Active Corridor Mix (`N=250` live orders):**
   - #1 corridor is **`Solana → Robinhood (4663)` (`53/250 = 21.2%`)**, followed by `Solana → BSC` (`18`, `7.2%`), `Eth → Solana` (`13`, `5.2%`), `Solana → Tron` (`10`, `4.0%`), `Solana → Eth` (`10`, `4.0%`), `Polygon → Eth` (`9`), `Robinhood → Solana` (`8`), `Polygon → BSC` (`8`), `BSC → Solana` (`8`), `Arb → Solana` (`8`).
4. **Wide Quoted & Realized Spreads (`2026-12-09T11:20Z` + persistence verified `t+0s/+15s/+30s` at `9.08 bps` on `Arb→Solana USDC`):**

| Corridor | deBridge `$1k` (bps) | deBridge `$5k` (bps) | deBridge `$25k` (bps) | Relay `$5k` (bps) | Realized Live DLN Sample (`[MEASURED]`) |
|---|---:|---:|---:|---:|---|
| `Arb:WETH → Opt:WETH` | `83.11` | **`92.66`** | `79.74` | `5.04` | — |
| `Arb:WBTC → Base:USDC` | `80.75` | **`85.26`** | **`91.49`** | `53.33` | — |
| `Polygon:USDC → Avax:AVAX` | `60.46` | **`64.48`** | **`75.54`** | `18.38` | — |
| `Base:USDC → HyperEVM:HYPE` | `55.19` | **`52.21`** | **`52.11`** | `28.42` | — |
| `Arb:USDC → Solana:SOL` | `53.64` | **`49.35`** | **`48.80`** | `32.93` | — |
| `Base:WETH → Solana:USDC` | `44.32` | **`43.03`** | **`44.61`** | `23.85` | — |
| `BNB:USDT → Solana:USDC` | `21.68` | **`17.38`** | **`16.92`** | `14.54` | `$199.69` @ **`30.97 bps`** (`p50=3s`, 1 filler) |
| `Polygon → BSC` (stables) | — | — | — | — | `$3,183.35` @ **`54.91 bps`** (`8s`, 1 filler) |
| `Solana → BSC` (stables) | — | — | — | — | `$151.28` @ **`58.30 bps`** (`p50=2s`, 1 filler) |
| `Linea:USDC → Base:USDC` | `15.87` | **`14.38`** | **`14.32`** | `10.04` | — |
| `Arb:USDC → Solana:USDC` | `13.39` | **`9.08`** | **`8.53`** | `3.04` | Persistent `9.08 bps` at `t+0/+15/+30s` |

5. **Estimated Net Edge & Capacity (`[ASSUMPTION]` derived from `[MEASURED]` spreads):**
   - On cross-asset & alt-VM orders (`43–92 bps` gross): subtract `~2–5 bps` CEX hedge fee (VIP/perp), `~1–3 bps` hedge slippage, `~2–5 bps` batched unlock + rebalance drag → **`15–45+ bps` net**.
   - On underserved stablecoin corridors (`BNB↔Solana`, `Polygon↔BSC`, `Linea→Base`, `Solana↔Robinhood`): **`4–15 bps` net**.
   - Rough capacity with `$100k–$300k` working capital turning `2–4×/day` across 4–6 chains: `$200k–$1.2M/day` fillable volume → **`$10k–$45k/month` gross**, **`$6k–$30k/month` net** `[ASSUMPTION]`.

#### Failure Modes, Traps Checked & Unknowns
- **Trap checked — Protocol `fixFee` vs Taker Margin:** deBridge charges a fixed native-token `fixFee` (paid to protocol, NOT taker); our spread calculations above strictly measure `giveOffer` vs `takeOffer` (taker-capturable spread) excluding `fixFee`.
- **Trap checked — Unfilled/cancelled rate:** Only `1/250` (`0.4%`) cancelled, meaning order validity is high; however, takers MUST simulate origin-chain finality/reorg risk (especially on BSC/Polygon/Tron/Robinhood) before fulfilling large tickets (`>$25k`) to avoid fulfilling an order whose origin tx reorgs out.
- **Unknowns needing shadow verification:** Exact batched `sendUnlock` gas + deBridge protocol unlock fee per batch on Solana/Robinhood/BSC; actual daily USD volume specifically on cross-asset orders (`>30 bps`) vs plain stablecoins (needs a 24h shadow listener on `stats-api.dln.trade` + RPC logs).

#### Required Accounts / Keys
- Dedicated hot wallets on target chains (EVM keypair for Arb/Base/BSC/Polygon/HyperEVM/Robinhood + Solana keypair; optional Tron keypair).
- Paid low-latency RPCs (Alchemy/Helius/QuickNode/Triton for Solana + EVM).
- CEX account (Binance/Bybit/OKX) with API keys + whitelisted withdrawal addresses for automated rebalancing and delta hedging.

---

### Pocket 2: CoW Protocol Solver on Thin Chains — Gnosis (`xdai`) & Avalanche (`avalanche`)

- **Protocol & Contracts:** CoW Protocol `GPv2Settlement` (`0x9008d19f58aabd9ed0d60971565aa8510560ab41` on both Gnosis Chain `100` and Avalanche C-Chain `43114`; secondary: Polygon `137`).
- **APIs:** `https://api.cow.fi/{xdai,avalanche,polygon}/api/v2/solver_competition/...`, `/api/v1/quote`, solver driver auction stream.

#### Economic Mechanism & Execution Flow
- **Hybrid atomic DEX routing + inventory-backed internalization.** CoW runs ~12–30s batch auctions where registered solvers submit settlement calldata; winners are paid in a second-price (Vickrey) auction based on `(winning_score - reference_score)`.
- **Why big HFTs skip Gnosis & Avalanche:** Daily settlement count (`~347/day` Gnosis, `~103/day` Avalanche) caps total chain revenue at low-to-mid 5 figures/month per solver — too small to justify custom DEX-connector engineering and bonding ops for Wintermute/HRT, yet meaningful for a lean solver.
- **Step-by-step flow:**
  1. Receive batch auction payload every block/batch from CoW Autopilot.
  2. For long-tail local tokens (`EURe`, `GNO`, `COW`, `JOE`, `COQ`, `EURC`, `LINK`), aggregate ALL local AMMs/pools (Balancer v2/v3, Swapr, Curve, Uniswap v3, TraderJoe Liquidity Book v2.1, Pharaoh, Pangolin) + CoW batch coincidences-of-wants (CoWs).
  3. For major pairs (`WXDAI/USDC/USDC.e ↔ WETH`, `USDC/USDT ↔ WAVAX/WETH.e/BTC.b`), **internalize against private inventory** hedged immediately on CEX spot/perps, undercutting thin on-chain AMMs (`61–66 bps` on Gnosis `$25k`!) while still earning `15–40 bps` net + uncontested CoW solver rewards when `referenceScore == 0`.

#### `[MEASURED]` Live Evidence (`2026-12-09T11:17–11:19Z`)
- **Gnosis Chain (`xdai`, `N=103` settlements in `7.12h` = `14.47 settle/hr` ≈ `347/day`):**
  - **Single-solver near-monopoly:** `0xfa5d3f85...` won **`85.4%`** (`88/103`) of all on-chain settlements (`HHI = 0.7366`, only `6` unique winners total).
  - **`81.2%`** of winning settlements had **`referenceScore == 0`** (literally zero competing solver bid on the winning order set!).
  - `25.0%` of auctions had only `1` bidder; `68.8%` had `≤3` bidders; median `rank1 vs rank2` score gap was **`11.49%`** (25× wider than Base `0.48%` and Arbitrum `0.46%`).
  - Live CoW `/api/v1/quote` on Gnosis vs DefiLlama spot:
    - `WXDAI → WETH`: `$1k = 7.21 bps`, `$5k = 9.24 bps`, **`$25k = 61.49 bps`** (`0.0 bps` gas fee!).
    - `USDC → WETH`: `$1k = 6.18 bps`, `$5k = 8.89 bps`, **`$25k = 65.58 bps`**.
  - Active tokens observed: `WXDAI`, `xDAI`, `USDC`, `USDC.e`, `USDT`, `WETH`, `GNO`, `EURe`, `COW`, `LINK`.
  - Older orderbook forensics (`N=35`): `85.7%` expired (`30/35` limit orders), `14.3%` fulfilled.
- **Avalanche (`avalanche`, `N=87` settlements in `20.27h` = `4.29 settle/hr` ≈ `103/day`):**
  - Only `7` unique winners (`HHI = 0.2213`), **`92.3%` of auctions had `≤3` solvers** (`p50 = 3`, `mean = 2.65`, `11.5%` 1-solver monopolies).
  - Median `rank1 vs rank2` score gap = **`22.07%`** (48× wider than Arbitrum!).
  - Cleared order forensics (`N=25`): `user_surplus_vs_limit_bps p50 = 161.7 bps`, `executed_fee_bps p50 = 36.48 bps`.
  - Active tokens observed: `AvalancheUSDC`, `USDT`, `WETH`, `BTC.b`, `WAVAX`, `EURC`, `JOE`, `COQ`, `LINK`, `PEAK`.
- **Rough Monthly Capacity (`[ASSUMPTION]`):** Combining Gnosis (`~10,400` settlements/mo) + Avalanche (`~3,100` settlements/mo) + Polygon long-tail (`~9,600` settlements/mo), capturing `20–35%` share on Gnosis/Avax at `15–35 bps` net + CoW solver rewards implies **`$8k–$35k/month` net** on `$50k–$150k` inventory + solver bond.

#### Failure Modes, Traps Checked & Unknowns
- **Trap checked — Order expiration noise:** `85.7%` of sampled older orderbook UIDs on Gnosis/Avalanche/Polygon/Arbitrum were `limit:expired` (mostly out-of-the-money user limit orders, NOT unroutable market orders). Do NOT treat raw expired-order % as free alpha without checking order limit price vs live spot.
- **Trap checked — Linea (`100%` monopoly) & Plasma:** Excluded despite low solver counts because real settlement cadence is dead (`0.16/hr` and `0.77/hr`).
- **Operational/Governance Moat & Unknowns:** CoW solver registration requires posting a COW/cUSDC bonding deposit (slashed for settlement reverts/malicious behavior) and passing CoW DAO / CIP solver onboarding, plus running CoW's open-source Rust `driver` + custom liquidity/internalizer HTTP solver. Exact daily USD volume (not just settlement count) on Gnosis & Avalanche should be summed from 7 days of `Trade` logs before committing bonding capital.

#### Required Accounts / Keys
- CoW solver submission EOA(s) + bonding collateral (`COW` / `USDC` per current CoW CIP rules) + CoW DAO solver allowlisting.
- Dedicated Gnosis & Avalanche RPC nodes (full state / fast `eth_call` simulation).
- CEX hedge account + bridge paths (Gnosis OmniBridge / Circle CCTP on Avalanche) for inventory rebalancing.

---

### Pocket 3: Across Protocol Frontier & Asymmetric Inventory-Rebalance Filling

- **Protocol & Contracts:** Across Protocol v3 `SpokePool` contracts across `24` supported chains (`zkSync Era 324`, `MegaETH 4326`, `HyperEVM 999`, `Monad 143`, `Tempo 4217`, `Robinhood 4663`, `TRON 728126428`, `World Chain 480`, `Unichain 130`, `Arbitrum 42161`, `Base 8453`, `Ethereum 1`).
- **APIs:** `https://app.across.to/api/suggested-fees`, `/api/limits`, `/api/deposits`, `https://api.relay.link/quote` (rebalance leg).

#### Economic Mechanism & Execution Flow
- **Inventory-bearing relayer.** Users deposit on Origin `SpokePool` with `outputAmount = inputAmount - totalRelayFee`. Relayers fill on Destination `SpokePool.fillV3Relay` and specify `repaymentChainId`.
- **Two distinct sub-edges measured on Across:**
  1. **Sub-Edge A — High Pure `relayerCapitalFee` & Thin Frontier Relayer Competition (`[MEASURED]` & immediately capturable):**
     - `zkSync (324) → {Eth, Arb, Base, Linea} {WETH, USDT, USDC.e}` pays **`14.40–14.91 bps` pure `relayerCapitalFee`** (`0.00 bps` `lpFee`, `exclusiveRelayer = 0x0000...`, `maxDepositInstant` up to `$1.38M`!). This compensates for zkSync Era canonical finality / ~24h capital lockup (~200–500% annualized APR if capital turns every 24h!).
     - `Arb/Base/Opt ↔ {Eth, Arb, Base, Opt, Robinhood, MegaETH} WETH` pays **`7.28–7.82 bps` `relayerCapitalFee`** (`9.09–9.65 bps` total at `$25k–$100k`), **7× higher** than USDC (`1.00 bps`).
     - Frontier corridors have **only `1–2` active relayers** and slow fills: `HyperEVM → Arbitrum` (`N=69` fills, `2` relayers, `83.3%` top share, **`p50_lat = 10.0s`**, `p50_fee = 20.0 bps`); `Monad → Arbitrum` (`N=13`, `2` relayers, `p50_fee = 25.43 bps`, `net = $36.72`); `Tempo → Arbitrum` (`N=5`, `3` relayers, `p50_fee = 56.36 bps`).
     - Even globally (`N=500`), **`61.2%`** (`304/497`) of fills have **no exclusive relayer**, and when Across *does* assign an exclusive relayer, **the exclusive relayer misses `41.5%` (`80/193`) of fills**, letting open relayers step in after the `3–19s` exclusivity window!
  2. **Sub-Edge B — MegaETH ETH Cross-Bridge Asymmetry (`Across` vs `Relay`, `[MEASURED]` — REQUIRES CONTRACT REPAYMENT VERIFICATION):**
     - **Across `MegaETH → Base/Arb/Eth WETH/ETH` (`$25k`):** `totalRelayFee = 200.46–200.48 bps` (`199.72 bps` `lpFee` + `0.75 bps` `capitalFee` + `0.001 bps` `gas`), `exclusiveRelayer = 0x0000...`, `maxDepositInstant = $258k–$586k`, **persistent identically at `t+0s`, `t+15s`, `t+30s`**, and live `MegaETH → Base` deposits (`N=20`, only `2` relayers!) show **`p50 = 107.82 bps`, `p90 = 413.81 bps`** realized!
     - **Relay `MegaETH → Base ETH` (`$1k / $5k / $25k`):** Only **`12.20 / 12.04 / 12.01 bps`** (`$29.99` total relayer fee on `$25k`, `eta = 1s`)!
     - **Opposite direction (`Base → MegaETH ETH`):** Relay charges **`101.15 / 100.99 / 100.96 bps`** (`$252.16` on `$25k`, persistent at `t+0/+15/+30s`), while Across charges only **`6.54 bps` (`$5k`) / `9.09 bps` (`$25k`)**!
     - **Mechanism (if `repaymentChainId = originChainId` pays `0` LP fee):** Fill `MegaETH → Base` on Across (send `9.80 ETH` on Base, claim `10.00 ETH` repayment on MegaETH with `lpFee = 0`), then rebalance `10.00 ETH` from MegaETH → Base via Relay for `12.01 bps` (`9.988 ETH` on Base) → **`+188 bps` gross (`~170–180 bps` net)**! (And users/integrators moving `Base → MegaETH` via Across + `MegaETH → Base` via Relay have a ~21 bps round-trip cost, proving the `200 bps` Across LP fee and `101 bps` Relay fee are opposing single-bridge inventory imbalances!)

#### Failure Modes, Traps Checked & Unknowns
- **CRITICAL UNKNOWN (MUST VERIFY ON-CHAIN / ACROSS DATAWORKER BEFORE DEPLOYING SUB-EDGE B):** Confirm via Across v3 `HubPool` / `Dataworker` bundle specs and a live MegaETH filled tx (`fillV3Relay` event) whether setting `repaymentChainId = 4326 (MegaETH)` genuinely refunds `100%` of `inputAmount` (`0` LP fee deduction) vs deducting `lpFee` regardless of repayment chain. If the Dataworker *does* deduct `lpFee` even on origin repayment, Sub-Edge B collapses to `0.75 bps` and **only Sub-Edge A** (`zkSync 14.4–14.9 bps`, `Arb/Base WETH 7.3–7.8 bps`, `HyperEVM/Monad/Tempo 20–56 bps`) is real.
- **Volume Ceiling on Frontier Chains:** Live `MegaETH → Base` sample (`N=20`) totaled `$5,725` (`~$286` avg ticket); `HyperEVM → Arb` (`N=69`) totaled `$1,522` (lots of micro-transfers). Frontier relayer profits scale primarily on occasional `$5k–$50k` whale fills, NOT high-frequency retail dust — gas-floor filtering is mandatory so micro-fills don't lose gas (`zkSync → Eth` net was `-$0.07` on `$31` dust fills!).
- **Capital Lockup Risk:** `zkSync` origin fills tie up relayer capital until Across HubPool verification/repayment (~2–24h depending on bundle cadence) — ETH price exposure on WETH fills MUST be delta-hedged on CEX perps.

#### Required Accounts / Keys
- Relayer EOA funded with `WETH`/`ETH`/`USDC`/`USDT` across `Arbitrum`, `Base`, `zkSync`, `HyperEVM`, `Monad`, `MegaETH`, `Tempo`, `Optimism`.
- Fast WebSocket RPCs for deposit monitoring (`V3FundsDeposited` events) on origin chains + reliable tx submission RPCs on destination chains.
- CEX perp account for instant WETH delta-hedging during Across repayment cycle.

---

### Pocket 4: Solana Mid-Tail RFQ Market Making (JupiterZ / DFlow)

- **Protocols & Chain:** Solana mainnet (`JupiterZ` / `Jupiter Ultra` RFQ, `DFlow` RFQ, `Kamino Swap` / `Pyth Express Relay`).
- **Endpoints:** `https://lite-api.jup.ag/ultra/v1/order`, `https://lite-api.jup.ag/swap/v1/quote`, `https://api.binance.com/api/v3/depth`.

#### Economic Mechanism & Execution Flow
- **Inventory-bearing CEX-hedged RFQ maker.** Unlike AMMs (exposed to toxic LVR across all ticks), JupiterZ / DFlow RFQ makers stream firm, signed, short-TTL quotes (`~2–5s`) to Jupiter's Ultra router, compete against on-chain AMMs (`metis`) and other RFQ makers, and only fill when a retail/aggregator swapper signs the atomic swap transaction.
- **Why top HFTs skip mid-tail `$5k–$25k`:** Major RFQs (Wintermute, Amber, Jump-alikes) aggressively price `SOL`, `USDC/USDT`, `JUP`, and `BONK`, crushing `SOL` to `4.0 bps` round-trip. On secondary CEX-listed SPL tokens (`JTO`, `PYTH`, `WIF`, `RAY`, `POPCAT`), holding fragmented on-chain SPL inventory across 20–40 tokens for `$5k–$25k` tickets has a low per-token capacity ceiling — so existing RFQs either widen spreads to `50–150 bps` RT or **stop quoting entirely at `$25k`**, dumping users onto thin Solana AMMs (`219–990 bps` RT!).
- **Step-by-step flow:**
  1. Maintain real-time Binance/Bybit/OKX L2 orderbook feed (already built in `rust_crypto_mm`!) for 15–30 CEX-listed SPL tokens.
  2. Respond to JupiterZ / DFlow RFQ quote requests with dynamic size-tiered spreads: `quote_spread = CEX_sweep_impact(size) + CEX_fee + rebalance_buffer + target_margin (15–40 bps)`.
  3. On on-chain fill confirmation (Solana `~400ms` commitment), immediately hedge the exact filled quantity on Binance/Bybit/OKX spot or perps.
  4. Periodically rebalance SPL/USDC inventory between Solana hot wallet and CEX (`<$0.05` Solana withdrawal/transfer cost!).

#### `[MEASURED]` Live Evidence — Jupiter Ultra vs Live Binance Spot Orderbook (`2026-12-09T11:21–11:24Z`)

| Solana Token | `$5k` Binance RT Slippage (bps) | `$5k` Jupiter Ultra RT (bps) | `$5k` Winning Router | `$5k` 1-Way Gross Gap (bps) | `$25k` Binance RT Slippage (bps) | `$25k` Jupiter Ultra RT (bps) | `$25k` Winning Router | `$25k` 1-Way Gross Gap (bps) |
|---|---:|---:|---|---:|---:|---:|---|---:|
| `SOL` (Ref) | `1.65` | `4.26` | `jupiterz` | `1.31` (Shark Tank) | `2.24` | `4.03` | `jupiterz` | `0.89` (Shark Tank) |
| `JUP` (Ref) | `17.41` | `20.20` | `jupiterz` | `1.40` (Shark Tank) | `37.35` | `30.44` | `metis` | `-3.45` (Avoid) |
| `BONK` (Ref) | `53.05` | `33.95` | `jupiterz` | `-9.55` (Avoid) | `53.66` | `65.75` | `jupiterz` | `6.05` (Thin) |
| **`RAY`** | `23.34` | **`52.09`** | `jupiterz` | **`+14.37`** | `41.88` | **`96.32`** | `jupiterz` | **`+27.22`** |
| **`WIF`** | `25.08` | **`38.58`** | `jupiterz` | `+6.75` | `74.92` | **`219.36`** | **`metis` (RFQ dropped!)** | **`+72.22`** |
| **`PYTH`** | `21.24` | **`36.69`** | `jupiterz` | `+7.73` | `82.02` | **`258.51`** | **`metis` (RFQ dropped!)** | **`+88.25`** |
| **`JTO`** | `37.47` | **`151.87`** | `jupiterz` | **`+57.20`** | `77.33` | **`990.42`** | **`metis` (RFQ dropped!)** | **`+456.54`** |
| **`POPCAT`** | — | **`41.92`** | `jupiterz` | (Bybit/OKX perp) | — | **`111.32`** | `jupiterz` | (Bybit/OKX perp) |
| **`CBBTC`** | — | `19.95` | `jupiterz` | (`~10 bps` 1-way) | — | `19.74` | `jupiterz` | (`~10 bps` 1-way) |

- **Estimated Net Edge & Capacity (`[ASSUMPTION]`):**
  - Subtracting `~4–10 bps` CEX taker/maker hedge fee + `~1–3 bps` adverse-selection/rebalance drag from the `$25k` 1-way gaps (`27–456 bps`) leaves **`15–60+ bps` net** on mid-tail tickets (`$5k–$25k`) across a basket of 15–30 CEX-listed SPL tokens.
  - Because `rust_crypto_mm` ALREADY has low-latency multi-venue CEX feeds and execution architecture, adding a Solana JupiterZ/DFlow RFQ quoter has the highest engineering leverage of all 4 pockets.
  - Rough capacity: `$150k–$500k/day` across 20 mid-tail SPL tokens at `15–30 bps` net ≈ **`$10k–$45k/month` net** `[ASSUMPTION]`.

#### Failure Modes, Traps Checked & Unknowns
- **Trap checked — Binance spot book thinness:** Even on Binance, `$25k` sweeps on `JTO`/`PYTH`/`WIF` cost `37–41 bps` one-way (half of `75–82 bps` RT). Naive quoting off CEX top-of-book mid without sweeping Binance+Bybit+OKX multi-venue L2 depth (or perp liquidity, which is often 2–3× deeper than spot!) would get run over.
- **Adverse selection / Last-look risk:** JupiterZ quotes have short expiry (`~3–5s`); during sharp CEX news moves, stale signed quotes can be picked off. Must keep quote TTL tight, skew spreads with short-horizon volatility (already in `crates/pricing/`), and enforce per-token inventory caps.
- **Onboarding Gate:** JupiterZ and DFlow RFQ market makers require formal onboarding/whitelisting with the Jupiter / DFlow teams (this gate is *itself* the moat keeping random retail bots out). Unknown: exact current JupiterZ minimum volume/uptime SLA and whether Pyth Express Relay / Kamino Swap offers faster permissionless onboarding as an intermediate step.

#### Required Accounts / Keys
- JupiterZ and/or DFlow RFQ maker API credentials (requires onboarding application with Jupiter / DFlow).
- Dedicated Solana hot wallet + low-latency Solana RPC (Helius / Triton / Jito).
- Multi-venue CEX accounts (Binance + Bybit + OKX) with low-fee tier / perp margin for hedging and SPL deposit/withdrawal rebalancing.

---

## 4. Recommended Implementation Order (For Eriks)

1. **Immediate Shadow Monitor & First Live Target — Pocket 1 (deBridge DLN Filler):** Completely **permissionless** (no DAO vote or RFQ whitelist needed!), `HHI = 0.4002` with only `6` global fillers, `p50 = 5s` latency, and `43–92 bps` live cross-asset spreads. Can be shadow-modeled in 48 hours and launched with `$25k–$100k` across Arbitrum, Base, BSC, Solana, and Robinhood/HyperEVM.
2. **Highest Code Reuse With `rust_crypto_mm` — Pocket 4 (Solana Mid-Tail RFQ):** Apply for JupiterZ / DFlow RFQ maker onboarding immediately while wiring a shadow quote-vs-actual-Ultra-route simulator against live Binance/Bybit/OKX L2 books for 25 CEX-listed SPL tokens.
3. **Medium-Term High-Moat Target — Pocket 2 (CoW Solver on Gnosis & Avalanche):** Start CoW solver onboarding / bonding analysis after running a 7-day on-chain `Trade` USD volume sum on Gnosis & Avalanche to verify exact monthly fee pool.
4. **Targeted Verification Before Capital — Pocket 3 (Across Frontier & MegaETH):** Run a single fork/contract audit of Across v3 `Dataworker` origin-chain repayment (`lpFee = 0` vs deducted) on `MegaETH → Base WETH`; if `0`, deploy a lean Across+Relay inventory rebalancer; otherwise stick selectively to `zkSync` (`14.4–14.9 bps`) and `HyperEVM/Monad/Tempo` whale fills.

---

## 5. Raw Data & Script Inventory

### Scripts (`research/defi/scripts/squad5/`)
- [`probe_endpoints.py`](scripts/squad5/probe_endpoints.py) — Initial reachability & schema probe across all 25 public endpoints.
- [`across_audit.py`](scripts/squad5/across_audit.py) — Across 360-corridor × 4-size fee grid + global & frontier deposit competition audit.
- [`cow_audit.py`](scripts/squad5/cow_audit.py) — CoW 9-chain on-chain `Settlement` log scanner, v2 `solver_competition` analyzer, order expiration forensics, and live `/v1/quote` spread audit.
- [`quotes_and_fillers_audit.py`](scripts/squad5/quotes_and_fillers_audit.py) — 24-corridor × 3-size comparative quote audit (Relay, deBridge DLN, Mayan) + DLN live orderflow + UniswapX 5-chain audit + Jupiter Ultra/Swap v1 audit.
- [`verify_pockets.py`](scripts/squad5/verify_pockets.py) — Base USDT depeg trap check, Relay MegaETH fee decomposition, `+0s/+15s/+30s` persistence snapshots, CoW token audit, and Binance live L2 depth vs Jupiter Ultra comparison.
- [`fix_two_checks.py`](scripts/squad5/fix_two_checks.py) — Exact DLN `blockTimeStamp` fill latency verification and UniswapX Polygon/Unichain recency & on-chain filler audit.

### Raw Data Artifacts (`research/defi/raw/squad5/`)
- [`endpoint_probe.json`](raw/squad5/endpoint_probe.json) (`4.4 KB`) — Reachability, HTTP status, and server timestamps.
- [`across_routes_summary.json`](raw/squad5/across_routes_summary.json) (`1.9 KB`) — Across 24 chains, 1,041 routes, and DefiLlama spot snapshot.
- [`across_fee_grid.json`](raw/squad5/across_fee_grid.json) (`308.0 KB`) — Compact full 360-corridor × 4-size Across suggested-fees & limits matrix.
- [`across_deposits_audit.json`](raw/squad5/across_deposits_audit.json) (`147.8 KB`) — Global `N=500` + frontier deposit relayer concentration, exclusivity miss rates, latencies, and realized fee bps.
- [`cow_solver_audit.json`](raw/squad5/cow_solver_audit.json) (`65.1 KB`) — All 9 CoW chains: on-chain settlement cadence, winner HHI, solvers/auction, rank1–rank2 score gaps, order expiration counts, and live quote spreads.
- [`quotes_and_fillers_audit.json`](raw/squad5/quotes_and_fillers_audit.json) (`90.9 KB`) — Relay/deBridge/Mayan 24-corridor quote matrix, deBridge `N=250`/`61` fulfiller audit, UniswapX 5-chain orderbooks, and Jupiter Ultra/Swap v1 round-trip quotes.
- [`pockets_verification.json`](raw/squad5/pockets_verification.json) (`22.8 KB`) — Base USDT swap trap check, MegaETH Relay breakdown, `+0s/+15s/+30s` persistence log, and Binance L2 depth vs Jupiter Ultra matrix.
- [`latency_and_ux_check.json`](raw/squad5/latency_and_ux_check.json) (`4.6 KB`) — Exact DLN `blockTimeStamp` latency (`N=20`) and UniswapX recency/on-chain filler verification.
