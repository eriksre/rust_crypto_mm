# Squad 2 Recon: Modular & Isolated Lending Liquidation Opportunities

**Squad:** `squad2-isolated-liquidations`  
**Date (UTC):** `2026-12-09` (`11:09Z`–`11:24Z`)  
**Git SHA:** `316b49c`  
**Scope:** Empirical multi-chain liquidation competition audit across **Morpho Blue** (16 chains), **Euler v2** (6 chains on-chain), **HyperLend** (HyperEVM), **Kamino Lend** (Solana, 52 isolated markets), **Suilend & Navi** (Sui), plus DeFiLlama sizing for **Fluid**, **Silo v2**, **Felix**, and **HypurrFi**. Zero keys, zero live orders — read-only public APIs and public RPCs only.

---

## Executive Summary

On-chain receipt forensics confirm a **100x–1,000x competition chasm** between major-asset EVM lending markets and emerging-chain / complex-collateral isolated markets:

- **Ethereum L1 & Base Vanilla Morpho (`WBTC/cbBTC/wstETH`) are pure shark tanks (`REFUTED`):** On Ethereum L1, winning liquidators land at `tx_index 1–10` in `BuilderNet` and `Titan` blocks and unwrap **`66.2%–93.6%` of the entire gross bonus** (`33.1–68.4 ETH`) for builder coinbase tips across `22–38` competing bots per pair. On Base `cbBTC/USDC`, `50` bots wage a `5,000 gwei` Priority Gas Auction (`10` consecutive bots in a single block bidding `4,712` down to `72 gwei`, burning `12.15%–24.55%` of gross bonus in L2 gas alone). Even Ethereum's high-bonus `dCOMP/USDC` (`1,268 bps` LIF, `$1.25M` 60d gross bonus) is a **slippage + builder-tip trap** (`COMP` DEX slippage ate `~10.67%` of the `12.68%` LIF, and `100%` of the remaining `$533` was unwrapped in a `Titan` block).
- **Best immediate uncompetitive pocket — HyperEVM Dual-Protocol (`Morpho Blue` + `HyperLend`, Chain 999):** `$167.8M` combined live borrow (`$39.3M` Morpho + `$128.5M` HyperLend), massive liquidation bonuses (`741–1,268 bps` Morpho LIF; **`800–2,000 bps` HyperLend** including `$161.8M` `kHYPE` at `1,000 bps`, `$28.8M` `wstHYPE` at `1,500 bps`, `$5.5M` `UBTC` at `2,000 bps`), and **`$530.6k` in realized 60d Morpho bonuses alone**. Decoding real winning HyperEVM liquidation `0x7161df3b...` (`kHYPE/USD₮0`, only **2 unique bots** on the market, `top1=75%`) proves a **zero-capital Morpho flash-loan + 3-hop HyperEVM DEX unwind** netted **`~$16,490` (`10.80%` net profit!)** on `$152,629` repaid while paying **`$2.37` gas (`0.014%` of profit)** with **zero competing bots in the block**. Across `5/6` audited large HyperEVM liquidations (`$29k–$76k` bonuses), gas was `$0.34–$42.46` (`0.0005%–0.11%` of bonus); even in the single 10-bot contested block, gas was only `3.95%` of bonus.
- **Secondary high-conviction pockets:**
  1. **Monad (`Morpho Blue` `$82.8M` + `Euler v2` `~$28–30M` reverse Dutch auction at `1,500 bps` max discount) & Katana (`Morpho Blue` `$5.26M`, single-bot monopoly at `86.8%` share, `$0.06` gas mid-block):** Shares the exact same EVM Morpho + EVault execution stack.
  2. **Kamino Solana Isolated RWA & Tokenized Equity Markets (`$365M+` non-primary borrow):** Especially `xStocks` (`MSTRx, QQQx, SPYx, GOOGLx, CRCLx, TSLAx, NVDAx`, `$5.86M` borrow) where `[MEASURED]` `$50k` Jupiter round-trip slippage is `79–509 bps` (pricing out atomic-only bots during equity market gaps), plus `OnRe ONyc` (`$84.4M`), `Figure PRIME` (`$68.4M`), `Huma PST` (`$24.4M`), and `JLP` (`$17.2M`).
  3. **Event-driven Pendle PT Post-Expiry Morpho Liquidations (`$170.7M` borrow across 19 markets) & Sui High-Bonus Lending (`Suilend` `$48.6M` + `Navi` `$39.4M` at `800–1,000 bps`):** Specialized unwind/chain moats (Pendle PT borrow exceeds AMM liquidity by up to `13.9x`, rewarding direct post-expiry `redeemPY` contracts).

---

## 1. Method & Provenance

All measurements below were captured live on `2026-12-09` between `11:09Z` and `11:24Z` (Git SHA `316b49c`) using compact stdlib Python scripts in [`research/defi/scripts/squad2/`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/scripts/squad2).

| Source / Endpoint | Scope & Sample Size (`N`) | UTC Timestamp | Saved Raw Artifact |
|---|---|---|---|
| Morpho Blue GraphQL (`https://blue-api.morpho.org/graphql`) | `16` chains, `773` listed markets (`268` with borrow `≥$100k`), `97` unlisted trap count, `3,991` risky positions (`HF 0.50–1.12`) | `2026-12-09T11:14:39Z` | [`morpho_markets_100k.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad2/morpho_markets_100k.json), [`morpho_risky_positions.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad2/morpho_risky_positions.json) |
| Morpho GraphQL `marketTransactions(Liquidation)` + Public EVM RPCs (`publicnode`, `rpc.hyperliquid.xyz/evm`, `rpc.katana.network`, `rpc.monad.xyz`) | `60d` window (`since 1791630894`), `3,648` parsed listed liquidations (`2,017` with repaid `≥$500`), `31` RPC tx receipts + full block receipt audits | `2026-12-09T11:14:54Z` | [`morpho_liquidation_forensics.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad2/morpho_liquidation_forensics.json) |
| Euler v2 On-Chain (`eVaultFactory` + `EVault` calls via public RPCs; addresses from `euler-xyz/euler-interfaces`) | `6` chains (`1,998` deployed EVaults scanned across Monad `164`, Avalanche `251`, Sonic `174`, Ethereum `800/915`, Base `484`, HyperEVM `60`) + Monad collateral verification (`7` top vaults) | `2026-12-09T11:18:13Z` & `11:24:02Z` | [`euler_v2_onchain_scan.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad2/euler_v2_onchain_scan.json), [`euler_monad_verify.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad2/euler_monad_verify.json) |
| Kamino (`api.kamino.finance/v2/kamino-market`), HyperLend (`api.hyperlend.finance/data/markets?chain=hyperEvm`), Suilend (`api.suilend.fi/markets`), Navi (`open-api.naviprotocol.io/api/navi/pools`), DeFiLlama (`api.llama.fi/protocol/*`) | `52` Kamino markets (`35` active), `18` HyperLend reserves, `7` Suilend markets, `35` Navi pools, `11` DeFiLlama protocols | `2026-12-09T11:15:54Z` & `11:18:23Z` | [`alt_lending_scan.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad2/alt_lending_scan.json) |
| On-chain DEX pool `balanceOf`, `eth_getBlockReceipts`, `eth_call` (`ROY-ST-apyUSD`, `dCOMP`, `kHYPE`), Pendle v2 API (`api-v2.pendle.finance/core/v1/1/markets/active`), Jupiter Quote API (`lite-api.jup.ag/swap/v1/quote`) | `3` HyperEVM pools, `6` HyperEVM block audits, `3` Katana winning traces, `17` Ethereum Pendle PT markets, `13` Kamino Solana `$50k` round-trip unwind quotes, `2` live `HF<1.0` Morpho traps | `2026-12-09T11:21:53Z` & `11:23:00Z` | [`unwind_trap_audit.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad2/unwind_trap_audit.json), [`pendle_and_roy_verify.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad2/pendle_and_roy_verify.json) |

### Explicit API Failures, Rate Limits & Operational Caveats Recorded
1. **Morpho GraphQL API deprecation `[MEASURED]`:** Every response from `https://blue-api.morpho.org/graphql` returned `DEPRECATED_FIELD: GraphQL API retirement (deprecatedAt: 2026-11-19, removalAt: 2027-01-31)`. Replacement REST endpoint `https://api.morpho.org/v0/chains` verified live (`HTTP 200`). Any production bot MUST index Morpho on-chain events directly via RPC WebSockets rather than depending on the GraphQL API.
2. **Base & World Chain 60d pagination cap `[MEASURED]`:** Base had `44,926` total Morpho liquidations in 60d (`499` most recent fetched in our capped pull) and World Chain had `9,580` (`492` fetched). All other 14 Morpho chains were fetched in full (`100%` of 60d events).
3. **Public RPC `eth_getLogs` & batch limits `[MEASURED]`:**
   - `publicnode.com` returned `HTTP 403` on multi-address `eth_getLogs` for Euler v2 on Ethereum/Base/Avalanche and `HTTP 429` on large 105-call Ethereum/Base batches; `rpc.monad.xyz` returned `-32602 block range too large` on `4,000`-block `eth_getLogs` and dropped large batches (re-verified cleanly with 5-vault batches in `euler_monad_verify.json`).
   - `rpc.hyperliquid.xyz/evm` returned `-32005 rate limited` after chunk 1 (`900` blocks) of `LiquidationCall` log scanning (`0` events in that 15-minute window). Thus HyperLend historical liquidation counts/bot counts remain an **unmeasured gap** to fill with a dedicated RPC key in Wave 2.
   - `https://yields.llama.fi/poolsBorrow` returned `HTTP 402 Payment Required` (paywalled); `https://global.suilend.fi/stats` and `https://app.euler.finance/api/v1/vaults` returned `HTTP 403`; `indexer.euler.finance` and `api.usefelix.xyz` failed DNS resolution.
4. **Morpho USD valuation note:** `MarketTransactionLiquidationData` returns raw `repaidAssets` and `seizedAssets` without historical USD snapshots; USD estimates multiply `repaidAssets` by current spot `loanAsset.price.usd` (exact within `<0.2%` for stablecoin loans, approximate for volatile loans like `WETH`/`WHYPE`). HyperEVM gas costs in our narrative use the exact live measured WHYPE oracle price **`$61.44`** from HyperLend (`priceInMarketReferenceCurrency = 6144495840`), correcting the `$20` fallback inside `morpho_liquidation_forensics.json`.

---

## 2. Macro Landscape: Morpho Blue & Multi-Protocol Lending Sizing `[MEASURED]`

### 2.1 Morpho Blue Listed Markets Across All 16 Live Chains (`borrow ≥ $100k`, `N = 268` of `773` listed)

| Chain (ID) | Listed Markets (`≥$100k`) | Non-Vanilla Markets (`≥$100k`) | Total Borrow (`$M`) | Non-Vanilla Borrow (`$M`) | 60d Listed Liqs (`>$500`) | 60d Repaid (`$M`) | 60d Est Bonus (`$k`) | Unique Bots (`>$500`) | Top-1 Share / HHI |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **Ethereum (`1`)** | 148 | 110 | $1,558.20M | $879.79M | 1,269 | $82.75M | $4,452.6k | 153 | 15.8% / 0.05 |
| **Base (`8453`)** | 48 | 29 | $1,336.01M | $164.60M | 264* | $7.76M* | $344.7k* | 53* | 18.6% / 0.07 |
| **Robinhood Chain (`4663`)** | 8 | 6 | $425.39M | $155.13M | 8 | $0.29M | $9.2k | 3 | 62.5% / 0.47 |
| **Arbitrum One (`42161`)** | 6 | 2 | $100.27M | $97.08M | 69 | $0.55M | $24.1k | 16 | 31.9% / 0.16 |
| **Stable (`988`)** | 2 | 2 | $93.24M | $93.24M | 0 | $0.00M | $0.0k | 0 | — |
| **Monad (`143`)** | 15 | 13 | $82.81M | $69.88M | 15 | $0.05M | $2.8k | 12 | 20.0% / 0.10 |
| **Arc (`5042`)** | 3 | 3 | $70.56M | $70.46M | 126 | $4.92M | $215.5k | 25 | 17.5% / 0.10 |
| **X Layer (`196`)** | 8 | 7 | $58.59M | $58.06M | 1 | $0.00M | $0.4k | 1 | 100% / 1.00 |
| **HyperEVM (`999`)** | 15 | 12 | $39.33M | $27.02M | 126 | $5.63M | $530.6k | 36 | 11.1% / 0.05 |
| **Katana (`747474`)** | 10 | 8 | $5.26M | $2.47M | 68 | $0.35M | $16.9k | **9** | **86.8% / 0.76** |
| **OP Mainnet (`10`)** | 2 | 0 | $1.62M | $0.00M | 23 | $0.07M | $2.9k | 3 | 73.9% / 0.58 |
| **Polygon (`137`)** | 2 | 1 | $0.54M | $0.13M | 40 | $0.09M | $3.8k | 11 | 20.0% / 0.13 |
| **Unichain (`130`)** | 1 | 0 | $0.38M | $0.00M | 5 | $0.02M | $0.3k | 4 | 40.0% / 0.28 |

*\*Base figures reflect the most recent 499 of 44,926 60d events (true 60d Base volume is far higher).*

**Collateral Segmentation across Listed Morpho Blue (`borrow ≥ $100k`, `N = 268`):**
- `vanilla_major`: `75` markets, `$2,150.3M` borrow, avg LIF `436 bps` — `206` unique bots (`HHI 0.02`), `$78.2M` liquidated in sample.
- `erc4626_yield_vault`: `58` markets, `$509.2M` borrow, avg LIF `346 bps` — `22` unique bots, `$1.20M` liquidated.
- `rwa_credit_niche`: `25` markets, `$391.5M` borrow, avg LIF `451 bps` — `12` unique bots, `$0.09M` liquidated.
- `alt_gov_niche`: `60` markets, `$302.3M` borrow, avg LIF **`684 bps`** (max `1,268 bps`) — `88` unique bots, `$12.40M` liquidated.
- `lrt_lst`: `30` markets, `$243.2M` borrow, avg LIF `517 bps` — `63` unique bots, `$10.50M` liquidated.
- `pendle_pt`: `19` markets, `$170.7M` borrow, avg LIF `298 bps` — `8` unique bots, `$0.06M` liquidated.
- `lp_token`: `1` market (`$1.0M` borrow, LIF `1,268 bps`).

### 2.2 Non-Morpho Lending Landscape (`[MEASURED]` via DeFiLlama + Direct Protocol APIs)

| Protocol | Primary Chains | Live TVL (`$M`) | Live Borrow (`$M`) | Liquidation Mechanism | Verdict |
|---|---|---:|---:|---|---|
| **Kamino Lend** | Solana (`52` isolated markets) | $994.5M (`$1,702M` API supply) | **$671.5M** (`$365M+` non-primary) | Fixed/dynamic bonus per reserve (`maxLtv` up to 84%) | **Pocket 3 (Isolated RWA / xStocks)** |
| **Fluid Lending** | Eth `$322M`, Arb `$93M`, Plasma `$13M`, Base `$10M` | $518.3M | $444.8M | Tick-based DEX-integrated liquidations (swappers absorb ticks) | Skip (different MM/arb dynamic; major-asset Eth/Arb shark tank) |
| **HyperLend** | HyperEVM (`18` reserves) | $218.4M (`$351M` API supply) | **$128.5M** | Aave v3 fork with **`800–2,000 bps` bonuses** | **Pocket 1 (Combine with HyperEVM Morpho)** |
| **Euler v2** | Monad `$30.4M`, Avax `$17.1M`*, Sonic `$12.9M`, Eth `$12.6M`, BSC `$11.9M`, Base `$3.4M` | $170.8M | **$89.5M** | **Reverse Dutch auction (`0` → `1,500 bps`)**, `1s` cooloff | **Pocket 2 (Monad only; Avax is zombie bad-debt trap!)** |
| **Suilend** | Sui (`7` markets; Main has `44` reserves) | $103.0M | $48.6M | Fixed liquidation bonus (Move PTB flash-loanable) | **Pocket 4 (Secondary non-EVM; needs Wave 2 competition check)** |
| **Navi Lending** | Sui (`35` pools) | $69.0M (`$97.9M` API supply) | $39.4M | **`800–1,000 bps`** bonus across SUI/LST/BTC/alt pools | **Pocket 4 (Combine with Suilend)** |
| **Felix** | HyperEVM | $38.2M | $0.0M (CDP) | Stability Pool (Liquity-style, not open liquidation) | `REFUTED` (stability pool absorbs liquidations) |
| **Silo v2 / v1** | Arbitrum, Injective | $2.4M / $5.8M | $2.0M / $3.8M | Isolated markets | `REFUTED` (sub-scale capacity ceiling) |
| **HypurrFi** | HyperEVM | $3.6M | $1.7M | Aave fork | `REFUTED` (sub-scale; HyperLend dominates HyperEVM by 75x) |

---

## 3. Shark Tanks & Traps Ruled Out (`REFUTED` / Avoid)

### 3.1 `REFUTED`: Ethereum L1 Vanilla Morpho Blue (`WBTC`, `cbBTC`, `wstETH`, `WETH`)
- **`[MEASURED]` Competition temperature:** `WBTC/USDC` had **`38` unique liquidators** (`$22.1M` repaid, `60d`), `WBTC/USDT` `33`, `cbBTC/USDC` `29`, `wstETH/USDT` `22`.
- **`[MEASURED]` Builder tip extraction (`N = 4` largest Ethereum vanilla liquidations audited on `ethereum-rpc.publicnode.com`):** All 4 had `0.00 gwei` priority fee in receipts because they landed via private PBS bundles (`BuilderNet`, `Titan`) at `tx_index 1–10`, unwrapping massive WETH amounts inside the liquidation tx to pay `block.coinbase`:
  - `cbBTC/USDC` (`blk 26564177`, `idx 2/82`, `BuilderNet`): `$98,468` gross bonus → **`44.9739 ETH` (`~$65,212` = `66.2%` of gross bonus)** unwrapped.
  - `cbBTC/USDC` (`blk 26560528`, `idx 1/52`, `BuilderNet`): `$73,053` gross bonus → **`41.8605 ETH` (`~$60,698` = `83.1%` of gross bonus)** unwrapped.
  - `WBTC/USDC` (`blk 26559845`, `idx 10/64`, `Titan`): `$51,289` gross bonus → **`33.0966 ETH` (`~$47,990` = `93.6%` of gross bonus)** unwrapped.
  - `WBTC/USDC` (`blk 26559993`, `idx 41/260`, `Titan`): `$85,302` gross bonus → **`68.3888 ETH` (`~$99,164`)** unwrapped (at lower historical ETH/USD price at execution).
- **Verdict:** Pure PBS builder-bidding latency war where Wintermute/Beaver/Titan-integrated searchers surrender `70–95%+` of net edge to builders. Avoid completely.

### 3.2 `REFUTED`: Base L2 Vanilla Morpho Blue (`cbBTC/USDC`)
- **`[MEASURED]` Competition temperature:** `$979.5M` borrow, `50` unique liquidators in the most recent `259` `>$500` liquidations (`44,926` total Base liquidations in 60d).
- **`[MEASURED]` Priority Gas Auction (PGA) & revert density (`base-rpc.publicnode.com`, `N = 8` largest `cbBTC/USDC` txs + full `eth_getBlockReceipts` on block `66429001`):**
  - Median `tx_index = 3.0` (`4.4%` of block), median priority fee **`569.98 gwei`** (vs `<0.05 gwei` normal Base gas — a `>10,000x` spike!), peaking at **`5,000.00 gwei`** (`blk 66428999`, `$4,135` gas = **`18.52%`** of `$22,324` bonus) and **`2,870.86 gwei`** (`blk 66429002`, `$2,850` gas = **`24.55%`** of `$11,607` bonus).
  - Full block `66429001` receipt audit (`71` txs): **`10` consecutive MEV/liquidation txs at `idx 2..11`** formed a PGA ladder from **`4,711.62 gwei` down to `71.80 gwei`**, with `2` reverted competing bots at `idx 8` (`145.67 gwei`) and `idx 10` (`74.25 gwei`).
- **Verdict:** Classic L2 PGA shark tank. Avoid.

### 3.3 `REFUTED`: Ethereum `dCOMP/USDC` — Headline High-LIF Slippage & Builder-Tip Trap
- **`[MEASURED]` Why it looked tempting:** `$9.83M` repaid and `$1,245.6k` estimated gross bonus over 60d (`616` liquidations, `LIF = 1,268 bps`), landing mid-block (`idx 134/368` and `149/229`).
- **`[MEASURED]` Forensic decode of winning tx `0x8f911237...` (`blk 26560616`, `idx 138`, `Titan` block):**
  1. Seized `3,260.5807 dCOMP` (`0x91d14789...`), unwrapped 1:1 to `3,260.5807 COMP` (`0xc00e94cb...`).
  2. Swapped `3,260.5807 COMP` → `26,995.51 USDC` (`$8.279/COMP`), repaid `26,462.74 USDC`.
  3. **Post-slippage net profit was ONLY `$532.77` (`201 bps`, NOT `1,268 bps`!)** — `COMP` pool slippage + oracle lag ate `~1,067 bps` of the `1,268 bps` LIF.
  4. The bot then swapped all `$532.77 USDC → USDT → WBTC → 0.382342 WETH` and called `WETH.withdraw(0.382342 ETH)` inside a `Titan` block to pay the builder!
- **Verdict:** Double trap (thin-pool slippage eats 84% of LIF; Ethereum PBS builder takes the rest).

### 3.4 `TRAP` Audits Verified On-Chain (Do Not Chase Bad Debt or Locked Collateral!)
1. **Unlisted Morpho Blue Spam/Exploded-IRM Markets (`[MEASURED]`):** `97` unlisted Morpho markets report `borrowAssetsUsd ≥ $100k` totaling `$150B+` of fake/exploded-IRM bad debt (e.g., Arbitrum `K/USDC` `$52.56B`, Ethereum unlisted `PAXG/USDC` `$47.58B`, `sdeUSD/USDC` `$35.34B`, repeated Base `HERMES/USDC` spam). **Rule:** Require `listed: true` AND live on-chain `collateral_value_at_dex_quote > debt_to_repay`.
2. **Avalanche Euler v2 Zombie Bad-Debt Overhang (`[MEASURED]` on `avalanche-c-chain-rpc.publicnode.com`):** DeFiLlama reports `$17.05M` Avalanche Euler v2 borrow, and our on-chain EVault scan (`251` vaults) found `$42.2M` raw borrows in the top 5 vaults — **ALL at `98.8%–100.0%` utilization**: `eUSDt-3` (`17.51M`, `100.0%` util) has **`maxLiquidationDiscount = 0 bps` (liquidations disabled!)**, while `eUSDC-15` (`6.15M`, `98.8%` util) and `edeUSD-1` (`2.62M`, `99.3%` util) hold contagion collateral vaults `exUSDC-6/7` and `esdeUSD-2`. Avoid Avalanche Euler v2.
3. **Live `HF < 1.0` Ethereum Morpho Traps (`[MEASURED]` via `Morpho.position(bytes32,address)` & ERC-4626 `maxRedeem`):**
   - `sNUSD/USDC` (`HF = 0.156–0.158`, `7` live positions totaling `$18.7k` debt): Position `0xAa34d20b` has only `1,133.53 sNUSD` on-chain against `$6,988.84` USDC debt — **pure insolvent bad debt** (`~$5.8k` underwater).
   - `ROY-ST-apyUSD/USDC` (`0xBd373c9D...`, `Royco Senior Tranche apyUSD`, `HF = 0.9967–0.9977`, `$46.4k` live debt): Position `0x20E86606` holds `26,608.22` tokens × `$1.1883` oracle price = **`$31,618` collateral vs `$28,994` debt** (overcollateralized by `$2,624`!) yet sits **unliquidated on Ethereum Mainnet right now** because on-chain `maxRedeem(MorphoBlue) == 0.0` (locked/async tranche redemption; historical winner `0x6e8b72d5...` landed at `idx 256` with only `5` logs and no swap, paying USDC out of pocket as an inventory/redemption-queue buyer).

---

## 4. Top 4 Candidate Uncompetitive Pockets

---

### Pocket 1 (Highest Conviction — Immediate Build): HyperEVM Dual-Protocol Liquidations (`Morpho Blue` + `HyperLend`)

- **Protocol(s), Chain & Exact Contracts (`[MEASURED]`):**
  - **Chain:** HyperEVM (Chain ID `999`, native gas token `HYPE`, live oracle price `$61.44`, RPC `https://rpc.hyperliquid.xyz/evm`).
  - **Morpho Blue (`0x68e37dE8d93d3496ae143F2E900490f6280C57cD`):** `$39.33M` listed borrow (`15` markets `≥$100k`), key markets:
    - `kHYPE/USDC` (`LLTV 77.0%`, `LIF 741 bps`, `$11.13M` borrow; oracle `0x3939328B1Ca39683eF2C5EFBbEd14798F58c5283`)
    - `kHYPE/USDC` (`LLTV 62.5%`, **`LIF 1,268 bps`**, `$5.37M` borrow; oracle `0xe876bfaBaD8D78e5EfDb4AB4bED3a40f1aca8469`)
    - `kHYPE/USD₮0` (`LLTV 62.5%`, **`LIF 1,268 bps`**, `$2.43M` borrow; oracle `0x5f5272eCaf3C9ef83697c7A0f560a8B8286108C7`)
    - `kHYPE/WHYPE` (`LLTV 86.0%`, `LIF 438 bps`, `$2.88M` borrow) + `WHYPE/USDC` (`741` & `1,268 bps`) + `UBTC/USD₮0`.
    - Key tokens: `kHYPE` (`0xfD739d4e423301CE9385c1fb8850539D657C296D`, 18 dec, `8.63M` supply), `WHYPE` (`0x5555555555555555555555555555555555555555`, 18 dec), `USDC` (`0xb88339cb7199b77e23db6e890353e22632ba630f`, 6 dec), `USD₮0` (`0xb8ce59fc3717ada4c02eadf9682a9e934f625ebb`, 6 dec).
  - **HyperLend (`https://api.hyperlend.finance/data/markets?chain=hyperEvm`, Aave v3 fork):** **`$350.77M` supply, `$128.53M` borrow** across `18` reserves with huge liquidation bonuses:
    - `kHYPE`: `$161.84M` supply, **`1,000 bps` bonus**; `WHYPE`: `$94.56M` supply / `$75.08M` borrow, **`1,000 bps` bonus**; `wstHYPE`: `$28.76M` supply, **`1,500 bps` bonus**; `UBTC`: `$5.46M` supply, **`2,000 bps` bonus**; `UETH`: `$5.07M` supply, **`1,500 bps` bonus**; `beHYPE`: `$2.19M` supply, **`1,000 bps` bonus**; `USDC`/`USD₮0`: `$52.1M` supply, **`800 bps` bonus**.

- **Economic Mechanism & Exact Atomic Execution Flow (`[MEASURED]` from winning tx `0x7161df3b...`, block `51257130`):**
  1. **Zero capital needed (100% atomic flash-loan):** Call `Morpho.flashLoan(USD₮0, debtAmount, data)` (0 bps fee on Morpho Blue!) or `HyperLend.flashLoanSimple()`.
  2. Inside callback, execute `Morpho.liquidate()` (or `HyperLend.liquidationCall()`), repaying `152,628.91 USD₮0` and seizing `2,540.90 kHYPE` (including the `1,268 bps` LIF).
  3. **3-hop on-chain HyperEVM DEX unwind (verified live pool balances on `2026-12-09T11:21Z`):**
     - Hop 1: `kHYPE → WHYPE` via pool `0xa83d60b1a9ca6dd1d0d2d9275c700114f2f3a8d6` (`18,768 kHYPE + 47,845 WHYPE`, **`$4.13M` live TVL**): received `2,609.31 WHYPE`.
     - Hop 2: `WHYPE → USDC` via pool `0x6c9a33e3b592c0d65b3ba59355d5be0d38259285` (`171,178 WHYPE + 3.46M USDC`, **`$13.98M` live TVL**): swapped `2,353.91 WHYPE` → `153,595.98 USDC` (retaining **`255.40 WHYPE` = `~$15,692` as pure profit**!).
     - Hop 3: `USDC → USD₮0` via pool `0x613bc619741354a6171692b04228c9640373e54b` (`111k USD₮0 + 174k USDC`, `$0.29M` concentrated pool; only `~11 bps` slippage on `$152.8k`): swapped `152,798.19 USDC` → `152,628.91 USD₮0`, keeping an extra **`$797.78 USDC`**.
  4. Repay Morpho flash loan (`152,628.91 USD₮0`). **Total net atomic profit = `~$16,490` (`10.80%` net of all 3 swaps!) for `$2.37` gas (`0.014%` of profit).**
  - **Optional HyperCore Hedge Upgrade `[ASSUMPTION]`:** For `>$250k` liquidations where HyperEVM `kHYPE/WHYPE` DEX slippage exceeds `150 bps`, hold `kHYPE`/`WHYPE` inventory and simultaneously short `HYPE-PERP` on HyperCore (native Hyperliquid orderbook) while unwinding via Kinetiq unstake or TWAP.

- **`[MEASURED]` Live Evidence & Capacity Estimate:**
  - **60d Morpho HyperEVM volume (`100%` of events):** `$5.63M` repaid (`126` txs `>$500`), **`$530.6k` estimated gross bonuses** (`~$265k/mo` gross across Morpho alone).
  - **`kHYPE/USD₮0` concentration:** `$1,138.9k` repaid, `$144.4k` gross bonus in 60d captured by **only `2` unique liquidator addresses** (`top1 = 75%`).
  - **Competition & Gas Audit (`N = 6` largest audited HyperEVM blocks, priced at live `$61.44/HYPE`):**
    - `blk 48899230` (`WHYPE/USDC`): **`$76,021` bonus** → **`$0.36` gas (`0.0005%`)**, `0` reverts, `0` other high-gas bots.
    - `blk 51272918` (`kHYPE/USDC`): **`$29,416` bonus** → **`$0.34` gas (`0.001%`)**, **only tx in block (`1/1`)**.
    - `blk 51257130` (`kHYPE/USD₮0`): **`$19,337` gross / `$16,490` net** → **`$2.37` gas (`0.014%`)**, `0` other competing bots (`idx 1` was winner's own duplicate revert).
    - `blk 48816704` (`kHYPE/USD₮0`): **`$54,994` bonus** → **`$35.88` gas (`0.065%`)**, `0` reverts.
    - `blk 52910114` (`kHYPE/USDC`): **`$44,802` bonus** → **`$42.46` gas (`0.095%`)**, `1` revert.
    - `blk 51209684` (`kHYPE/USDC`, contested): **`$38,024` bonus** → **`$1,503.41` gas (`3.95%`)**, `11` reverts, `10` bots.
  - **Estimated Net Edge & Monthly Capacity `[ASSUMPTION]`:** `400–1,050 bps` net per captured liquidation (`741–1,268 bps` LIF minus `30–180 bps` DEX slippage minus `<10–400 bps` gas). Morpho HyperEVM gross pool is `~$265k/mo`; adding HyperLend (`3.3x` larger borrow at `800–2,000 bps` bonuses) suggests `~$500k–$1M/mo` chain-wide gross bonus pool during volatile HYPE months (`15–30%` capture share = **`$50k–$200k/mo` gross, lumpy/vol-driven**).

- **Why Majors Skip It (Moat):** No PBS/MEV-Boost infrastructure on HyperEVM; custom HyperEVM DEX routing (`kHYPE → WHYPE → USDC → USD₮0` across HyperSwap/PRJX/Laminar pools); dual-block gas limit mechanics (small `2M`-gas `1s` blocks vs big `30M`-gas `1m` blocks — note winning tx `0x7161df3b` used `1.58M` gas, fitting cleanly inside a `1s` small block!).
- **Failure Modes, Traps & Unknowns:**
  - **HyperLend historical competition unmeasured** due to public RPC `-32005` rate limit — must scan 30d HyperLend `LiquidationCall` logs with a paid HyperEVM archive RPC before sizing capital.
  - **Gas limit trap:** Liquidation + 3-hop unwind MUST stay `<2.0M` gas to land in HyperEVM `1s` small blocks (`1.58M` observed; adding extra hops could push into `60s` big blocks and lose every race!).
  - **`USD₮0/USDC` pool depth (`$0.29M`):** Large `USD₮0` liquidations (`>$150k`) require multi-pool split routing or HyperCore spot conversion to avoid stablecoin slippage.
- **Accounts / Keys Needed:** One dedicated HyperEVM EOA funded with `~5–10 HYPE` (`~$300–$600` for gas) + a dedicated low-latency HyperEVM RPC (e.g., Alchemy/QuickNode/Chainstack/local HyperEVM non-validating node) + optional Hyperliquid API wallet for `HYPE-PERP` inventory hedging.

---

### Pocket 2 (High Conviction — Structural Moat): Emerging-Chain Modular Lending (`Monad` Euler v2 Reverse Dutch Auction + Morpho, and `Katana` Morpho)

- **Protocol(s), Chains & Exact Contracts (`[MEASURED]`):**
  - **Monad (Chain `143`, RPC `https://rpc.monad.xyz`):**
    - **Euler v2** (`eVaultFactory = 0xba4Dd672062dE8FeeDb665DD4410658864483f1E`, `EVC = 0x7a9324E8f270413fa2E458f5831226d99C7477CD`, `164` EVaults, `~$28–30M` live healthy borrow at `88%–95%` utilization):
      - `eAUSD-17` (`0x4a798ef3...`, `$10.73M` borrow, `88.2%` util, `maxDisc 1,500 bps`, collateral: `egAUSD-1`)
      - `eWETH-7` (`0xa5b409b5...`, `3,712 WETH` `~$5.38M`, `57.9%` util, `maxDisc 500 bps`, collateral: `eweETH-2`)
      - `eWETH-3` (`0x502e4a0b...`, `3,082 WETH` `~$4.47M`, `89.4%` util, `maxDisc 1,500 bps`, collaterals: `ewstETH-2, eUSDC-5`)
      - `eAUSD-16` (`0x9e350064...`, `$3.48M` borrow, `90.8%` util, `maxDisc 1,500 bps`, collateral: `evUSD-2`)
      - `eUSDC-17` (`0x06047833...`, `$1.99M` borrow, `92.9%` util, `maxDisc 1,500 bps`, collateral: **`ePT-USDat-14JAN2027-1`**)
      - `eUSDC-12` (`0x1905eddf...`, `$1.23M` borrow, `90.2%` util, `maxDisc 1,500 bps`, collateral: **`eFXRP-1`**)
      - `eWMON-6` (`0x7b4bcaea...`, `916k WMON`, `95.5%` util, `maxDisc 1,500 bps`, collaterals: `eshMON-2, eUSDC-7`).
    - **Morpho Blue on Monad:** `$82.81M` listed borrow (`15` markets `≥$100k`, `13` non-vanilla including `aHYPER/USDC` `$15.85M` at `741 bps` LIF, `earnAUSD/USDC` `$14.40M`, `PT-USDat-14JAN2027/USDC` `$13.90M`).
  - **Katana (Chain `747474`, RPC `https://rpc.katana.network`):**
    - **Morpho Blue (`0xd50f2dff...`):** `$5.26M` listed borrow (`10` markets `≥$100k`), primarily `vbWBTC/vbUSDC` (`$2.11M` borrow, `LIF 438 bps`), `weETH/vbUSDC` (`LIF 438 bps`), `weETH/vbUSDT` (`LIF 438 bps`), `weETH/vbETH` (`$0.53M`).

- **Economic Mechanism & Execution Flow:**
  - **Euler v2 Reverse Dutch Auction (Monad):** Unlike Aave/Morpho's fixed-bonus race, an Euler v2 EVault starts the liquidation discount at `0%` the moment `HF < 1.0` and ramps linearly with health-factor deterioration (`discount = min(maxLiquidationDiscount, 1 - HF)` — up to **`1,500 bps`** on Monad's top vaults, with `liquidationCoolOffTime = 1s`). **This kills pure speed races on ugly collateral (`eFXRP`, `ePT-USDat`, `eshMON`, `egAUSD`):** the bot with the lowest custom unwind slippage (e.g., direct Pendle/vault redeem or FXRP route) hits break-even at a *smaller* discount (earlier in the curve) and wins deterministically without a gas war! Execution is atomic via `EVC.batch()` (enable collateral → `liquidate()` → redeem seized EVault shares → unwind collateral → repay debt via flash loan/self-repay).
  - **Katana Morpho (`[MEASURED]` from winning tx `blk 49733509` & `49733329`):** Atomic Morpho flash-loan + 3-hop Katana DEX unwind (`vbWBTC → weETH → vbETH → vbUSDC`, or `weETH → vbETH → vbUSDC → vbUSDT`).

- **`[MEASURED]` Live Evidence:**
  - **Katana Monopoly (`60d`):** Only `9` unique bots across the entire chain; **ONE bot (`0xecace9cf...`) captured `86.8%` of all `>$500` liquidations (`HHI = 0.76`)** — `94%` of `vbWBTC/vbUSDC` (`34` liqs, `$161.5k` repaid) and `100%` of `weETH/vbUSDC` (`12` liqs, `$106.7k` repaid). Winning txs landed **mid-block (`idx 54/114`)** paying **`0.001–0.022 gwei` priority (`$0.058–$0.065` gas!)**.
  - **Monad Morpho (`60d`):** Only `15` `>$500` liquidations (`$50k` repaid, `12` bots) so far because Monad's largest markets are stable/yield loops (`earnAUSD`, `PT-USDat`) and `aHYPER` — real Monad upside is **Euler v2's `$28–30M` volatile/exotic borrow** (`WETH`, `WMON`, `FXRP`, `PT-USDat`) plus future Monad volatility cascades.
  - **Estimated Net Edge & Monthly Capacity `[ASSUMPTION]`:** Katana is a tiny-cap (`~$8k–$15k/mo` chain-wide gross bonus) zero-competition bolt-on (`250–380 bps` net). Monad Morpho+Euler v2 (`~$110M` combined borrow) targets `150–500 bps` net on `~$20k–$100k/mo` gross during vol spikes.

- **Failure Modes, Traps & Unknowns:**
  - **Unmeasured Monad Euler v2 historical liquidation count** (`rpc.monad.xyz` rejected `4,000`-block `eth_getLogs`) and **Monad DEX unwind depth** for `eFXRP`, `egAUSD`, `evUSD`, `aHYPER` — must verify on-chain pool balances & historical Euler `Liquidate` logs with a Monad archive RPC in Wave 2.
  - **Katana capacity ceiling:** `vbWBTC` total chain supply is only `135.96 BTC` (`~$6.6M`). Worth running ONLY as a cheap config extension to our Morpho EVM engine, never as a standalone build.
- **Accounts / Keys Needed:** Same EVM liquidator contract deployed to Monad (`143`) and Katana (`747474`), funded with `~$100` `MON` + `~$100` Katana `ETH` for gas, plus archive/WebSocket RPC keys for Monad and Katana.

---

### Pocket 3 (High Conviction — Non-Standard Unwind Moat): Kamino Lend Solana Isolated RWA & Tokenized Equity Markets

- **Protocol, Chain & Exact Markets (`[MEASURED]` via `https://api.kamino.finance/v2/kamino-market`):**
  - **Chain:** Solana (`52` Kamino isolated markets totaling `$1,702.2M` supply / **`$671.5M` borrow**; `$365.2M` borrow sits *outside* the vanilla `SOL/BTC Market`).
  - **Target Ugly/Complex Isolated Markets (`lendingMarket` pubkeys):**
    1. **`xStocks Market`** (`$29.32M` supply, `$5.86M` borrow): Tokenized 24/7 US equities (`MSTRx` `$5.7M`, `QQQx` `$3.8M`, `SPYx` `$3.4M`, `GOOGLx` `$3.3M`, `CRCLx` `$2.2M`, `TSLAx` `$2.2M`, `NVDAx` `$1.5M`) vs `USDC`.
    2. **`OnRe Market`** (`$239.77M` supply, `$84.38M` borrow): Reinsurance RWA `ONyc` (`$151.4M` supply) + `PT-ONyc-10JAN27` (`$1.1M` supply) vs `USDC`/`USDG`.
    3. **`Figure Market`** (`$153.38M` supply, `$68.44M` borrow): RWA credit `PRIME` (`$81.6M` supply) vs `USDC`/`CASH`/`PYUSD`.
    4. **`Maple Market`** (`$77.45M` supply, `$33.78M` borrow): `syrupUSDC` (`$40.0M` supply) vs `PYUSD`/`USDC`/`USDG`.
    5. **`Sentora Huma PST` + `Huma Market`** (`$59.8M` supply, `$24.44M` borrow): PayFi RWA `PST` (`$20.5M`+) vs `PYUSD`/`USDC`.
    6. **`JLP Market`** (`DxXdAyU3kCjnyggvHmY5nAwg5cRbbmdyX3npfDMjjMek`, `$49.96M` supply, `$17.20M` borrow): Jupiter Perps LP `JLP` (`$28.4M` supply, `maxLtv 84%`).

- **Economic Mechanism & Step-by-Step Execution Flow:**
  - **Path A — Atomic Flash-Loan + Jupiter/Direct Pool Unwind (`ONyc`, `PRIME`, `PST`, `syrupUSDC`, `JLP`):** Use Kamino's built-in flash-borrow instruction inside a single Solana Versioned Transaction (with Jito bundle tip only when needed): `flashBorrow(USDC/PYUSD)` → `liquidateObligationAndRedeemReserveCollateral()` → swap seized RWA/JLP via Jupiter/Whirlpool/JupLend AMM → `flashRepay()`.
  - **Path B — Inventory-Bearing / Cross-Venue Hedged Unwind (`xStocks`: `MSTRx`, `GOOGLx`, `QQQx`, `SPYx`, `TSLAx`, `NVDAx`, `CRCLx`):** Because Solana `xStocks` DEX pools are thin (`$50k` unwind costs `40–255 bps` one-way!), atomic flash-loan bots cannot profitably liquidate mid-size `xStocks` positions during volatile earnings/after-hours moves. An inventory-bearing liquidator with `$100k–$300k` USDC working capital seizes `MSTRx`/`TSLAx`/`NVDAx` at the Kamino liquidation bonus (`[ASSUMPTION]` typically `500–1,000 bps` — needs on-chain Solana reserve account decode in Wave 2), immediately hedges delta on Hyperliquid equity perps or IBKR/CEX during market hours, and TWAPs/redeems the `xStock` over hours for near-zero slippage!

- **`[MEASURED]` Live Unwind Slippage Evidence (`lite-api.jup.ag/swap/v1/quote`, `$50,000` round-trip test):**
  - `syrupUSDC`: **`2.3 bps` RT** (`0.005%` sell impact, `Whirlpool`) — cleanly atomic!
  - `PST`: **`2.4 bps` RT** (`0.007%` sell impact, `JupLend AMM`) — cleanly atomic!
  - `PRIME`: **`4.8 bps` RT** (`0.027%` sell impact, `Whirlpool/Perena/Deriverse`) — cleanly atomic!
  - `ONyc`: **`7.1 bps` RT** (`0.023%` sell impact, `Whirlpool/Raydium CLMM`) — cleanly atomic!
  - `JLP`: **`29.9 bps` RT** (`0.120%` sell impact, `Jupiter Perps/Whirlpool/BisonFi`) — cleanly atomic!
  - **`xStocks` (ATOMIC SLIPPAGE MOAT!):** `SPYx` **`79.1 bps` RT**, `TSLAx` **`99.0 bps`**, `NVDAx` **`107.3 bps`**, `QQQx` **`113.1 bps`**, `CRCLx` **`138.1 bps`**, `GOOGLx` **`208.3 bps`**, **`MSTRx` `509.2 bps` RT (`2.06%` one-way sell impact!)**.
  - **`PT-ONyc-10JAN27` (`$1.1M` supply):** **`HTTP 400` on Jupiter (ZERO DEX route!)** — pure custom-unwind trap/moat (requires RateX/Exponent/Pendle-Solana direct PT router).

- **Failure Modes, Traps & Unknowns:**
  - **Unknowns needing Wave 2 Solana RPC verification:** (1) Exact `minLiquidationBonusBps` / `maxLiquidationBonusBps` decoded directly from Kamino on-chain `Reserve` accounts (Kamino's `/reserves/metrics` REST endpoint omits bonus bps), and (2) historical 30d Kamino liquidation tx competition & Jito tip share per isolated market (vanilla `SOL/BTC` and `JLP` are likely competitive; `xStocks`, `OnRe`, `Figure`, `Huma` need empirical Jito tip audit).
  - **Weekend equity gap risk (`xStocks`):** Tokenized equities trade 24/7 while NYSE/NASDAQ are closed; oracle staleness vs weekend DEX depegs can trap unhedged inventory.
- **Accounts / Keys Needed:** Solana keypair (`~5 SOL` gas + `$100k–$300k` USDC working capital for inventory-bearing `xStocks`), Helius/Triton Solana gRPC/RPC endpoint, Jito block-engine endpoint, plus optional IBKR/equity-perp hedge account.

---

### Pocket 4 (Event-Driven & Non-EVM Secondary): Pendle PT Post-Expiry Morpho Liquidations (`$170.7M` Borrow) + Sui Lending (`Suilend` & `Navi`)

- **Sub-Pocket 4A: Morpho Blue Pendle PT Markets (`[MEASURED]`):**
  - `19` listed Morpho markets (`$170.72M` borrow, avg LIF `298 bps`), dominated by `PT-reUSD-10DEC2026/USDC` (`$92.94M` borrow, maturing `2026-12-10` — **12 hours after this scan!**), `PT-USD3-17DEC2026` (`$30.47M` across 3 markets), `PT-USDat-14JAN2027` (`$24.82M` across Monad + Ethereum), `PT-siUSD-7JAN2027` (`$5.68M`).
  - **`[MEASURED]` Severe Borrow-to-AMM Liquidity Mismatch (`pendle_and_roy_verify.json`):**
    - `PT-reUSD-10DEC2026/USDC`: `$92.94M` borrow vs **`$8.74M`** Pendle AMM liquidity (**`10.64x`** ratio!).
    - `PT-USDat-14JAN2027/USDC`: `$8.72M` borrow vs **`$0.63M`** Pendle AMM liquidity (**`13.90x`** ratio!).
    - `PT-apxUSD-11FEB2027/apxUSD`: `$2.52M` borrow vs **`$0.48M`** Pendle AMM liquidity (**`5.28x`** ratio!).
    - `PT-USD3-17DEC2026` (3 markets): `$30.47M` borrow vs **`$5.53M`** Pendle AMM liquidity (**`5.51x`** ratio!).
  - **Mechanism & Moat:** Generic 1inch/Odos routers either don't route PTs or blow straight through the `262 bps` LIF in AMM slippage. A bespoke executor calling **`PendleRouterV4.redeemPyToToken()`** at/after expiry redeems `PT → SY → underlying` at **exact 1:1 par with ZERO AMM slippage**! **Trap warning:** `PT-reUSD-10DEC2026` has **`6` decimals** (not `18`!) — a classic decimal bug trap. **Caveat:** Calm-regime volume is tiny (`22` liqs / `$60k` repaid in 60d across `8` bots); strictly an **event-driven maturity/depeg module**, not daily carry.

- **Sub-Pocket 4B: Sui Lending (`Suilend` `$48.6M` + `Navi` `$39.4M` Borrow) (`[MEASURED]`):**
  - **Navi (`35` pools, `https://open-api.naviprotocol.io/api/navi/pools`):** **`800–1,000 bps` liquidation bonuses** across `USDC` (`$15.9M` borrow, `800 bps`), `SUI` (`$10.2M`, `1,000 bps`), `USDSUI` (`$5.3M`, `800 bps`), `haSUI` (`$11.4M` supply, `1,000 bps`), `enzoBTC` (`$9.5M` supply, `1,000 bps`), `vSUI` (`$7.9M` supply, `1,000 bps`), `BUCK` (`$16.5M` supply, `1,000 bps`), `DEEP` (`1,000 bps`), `WAL` (`1,000 bps`).
  - **Suilend (`https://api.suilend.fi/markets`):** `$48.6M` borrow across `7` markets (`Main Market` with `44` reserves + `Ember`, `Matrixdock`, `Elixir`, `Bucket` isolated pools).
  - **Mechanism & Gap:** Atomic Sui Programmable Transaction Block (PTB) flash-loan + liquidate + Cetus/Aftermath/7K swap. **Explicit gap:** Sui historical liquidation bot count and gas competition were NOT measured in Wave 1 — must query Sui fullnode `suix_queryEvents` for Navi/Suilend `LiquidationEvent`s before building.
  - **Accounts / Keys Needed:** Sui wallet (`~50 SUI` gas) + Sui fullnode RPC (Shinami/Mysten/BlockVision).

---

## 5. Priority Build Ranking for Wave 2

| Rank | Pocket | Expected Net Edge | Capital Needed | Implementation Effort | Next Verification Before Coding |
|---:|---|---|---|---|---|
| **1** | **HyperEVM `Morpho Blue` + `HyperLend`** | **`400–1,050 bps`** (`$0.34–$42` gas; `10.8%` net observed!) | **$0** (atomic Morpho/HyperLend flash loan) + `~$500` HYPE gas | **Low–Med** (1 Solidity executor `<1.8M` gas + Rust/Python watcher) | Paid HyperEVM RPC 30d `LiquidationCall` log audit on HyperLend |
| **2** | **Monad `Euler v2` (Dutch Auction) + `Morpho` (+ Katana bolt-on)** | **`150–500 bps`** | **$0** (EVC/Morpho flash loan) + `~$200` gas | **Low** (reuses Rank 1 EVM engine + EVC batch adapter) | Monad archive RPC audit of Euler `Liquidate` logs & `eFXRP`/`egAUSD` DEX depth |
| **3** | **Kamino Solana `xStocks` + Isolated RWA (`OnRe`/`Figure`/`Huma`)** | **`150–600 bps`** (subject to bonus verify) | `$0` (atomic RWA) or `$100k–$300k` USDC (`xStocks` inventory/hedged) | **Med** (Solana Rust/TS PTB + Jito + optional perp hedge) | Decode Kamino `Reserve` liquidation bonus bps & 30d Jito tip share per market |
| **4** | **Pendle PT Post-Expiry Morpho Module + Sui (`Navi`/`Suilend`)** | **`150–250 bps`** (PTs) / **`500–800 bps`** (Sui `[ASSUMPTION]`) | **$0** (atomic flash loan / Sui PTB) | **Low** (PT module) / **Med** (Sui Move PTB) | Sui `suix_queryEvents` historical liquidation competition audit |

---

## 6. Raw Data & Script Inventory

### Scripts Written ([`research/defi/scripts/squad2/`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/scripts/squad2))
- [`scan_morpho_markets.py`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/scripts/squad2/scan_morpho_markets.py) — Queries all 16 Morpho Blue chains, filters `listed: true`, counts unlisted spam traps, classifies collateral, computes LIF, and fetches live risky/liquidatable positions.
- [`scan_morpho_liquidations.py`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/scripts/squad2/scan_morpho_liquidations.py) — Pulls 60d Morpho `Liquidation` transactions across all 16 chains, computes unique bots / top-1 share / HHI per chain, category & market, and runs public RPC tx receipt & block audits.
- [`scan_euler_v2.py`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/scripts/squad2/scan_euler_v2.py) — Pure-stdlib Keccak-256 + on-chain `eVaultFactory`/`EVault` scanner across Monad, Avalanche, Sonic, Ethereum, Base, and HyperEVM.
- [`scan_alt_lending.py`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/scripts/squad2/scan_alt_lending.py) — Scans Kamino (52 markets), HyperLend (18 reserves + HyperEVM RPC), Suilend (7 markets), and Navi (35 pools).
- [`audit_unwind_paths.py`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/scripts/squad2/audit_unwind_paths.py) — Audits HyperEVM DEX pool liquidity & block reverts, Katana winning transfer traces, Pendle AMM depth, `ROY-ST-apyUSD`/`sNUSD` traps, and Kamino Jupiter `$50k` round-trip unwind slippage.

### Raw Artifacts Saved ([`research/defi/raw/squad2/`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad2))
- [`morpho_markets_100k.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad2/morpho_markets_100k.json) (`251 KB`)
- [`morpho_risky_positions.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad2/morpho_risky_positions.json) (`101 KB`)
- [`morpho_liquidation_forensics.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad2/morpho_liquidation_forensics.json) (`137 KB`)
- [`euler_v2_onchain_scan.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad2/euler_v2_onchain_scan.json) (`35 KB`)
- [`euler_monad_verify.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad2/euler_monad_verify.json) (`4 KB`)
- [`alt_lending_scan.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad2/alt_lending_scan.json) (`51 KB`)
- [`unwind_trap_audit.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad2/unwind_trap_audit.json) (`25 KB`)
- [`pendle_and_roy_verify.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad2/pendle_and_roy_verify.json) (`4.7 KB`)
