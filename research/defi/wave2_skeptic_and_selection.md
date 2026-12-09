# Wave 2 Adversarial Skeptic Audit & Wave 3 Rust Build Spec

- **Role:** Wave 2 Adversarial Skeptic & Strategy Selector
- **Date (UTC):** `2026-12-09` (`11:47Z`–`11:54Z`)
- **Git SHA:** `316b49c` (read-only audit; zero modifications to `Cargo.toml` or `crates/`)
- **Epistemic Discipline (per [`COMMON_CONTEXT.md`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/COMMON_CONTEXT.md) & [`knowledge/README.md`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/knowledge/README.md)):**
  - **`[MEASURED]`** = Verified live in this Wave 2 session via read-only public RPC `eth_call` / `eth_getLogs` / `eth_getCode` / Blockscout verified Solidity source / public exchange APIs (raw artifacts under `research/defi/raw/wave2/`).
  - **`[ESTIMATE]`** = Capacity, monthly/annualized net PnL bounds, or capital-turn models derived from `[MEASURED]` inputs.
  - **`[ASSUMPTION]`** = Unmeasured fee-tier / execution details explicitly flagged for first-$10 live fill or shadow verification.

---

## 1. Executive Verdict

Every Wave 1 squad surfaced real empirical edges **and** hid at least one subtle trap, overstatement, or contradiction that would have cost real money if built naively. Our live adversarial re-checks exposed four major findings:

1. **HyperEVM Liquidations (`Morpho Blue` + `HyperLend`) ARE real, but NOT zero-competition (`Squad 1` vs `Squad 2` resolved):** Live 350,000-block (`97.2h`) scanning on HyperEVM (`purroofgroup`) verified **`17` HyperLend `LiquidationCall`s (`7` unique executor contracts)** and **`19` Morpho `Liquidate` events**. Winning bots DO bid `16–264 gwei` (`$2–$24` gas) and actually overpaid `71%–102%` of bonus on `<$150` dust — **yet on every `>$500` liquidation, gas was only `0.44%–6.7%` of the huge `1,000–2,000 bps` bonus** (vs `66%–94%` PBS builder tips on Ethereum L1!). Winning requires `purroofgroup` WS racing (`440ms` lead) + `<1.8M` gas (`1s` small-block cap) + strict `>$500` dust filter. Pairing **Monad `143` (`Morpho Blue` + `Euler v2` Reverse Dutch Auction)** on the same EVM engine adds a second chain where custom unwind beats raw speed.
2. **Hyperliquid Cross-HIP-3 (`xyz` ↔ `io` ↔ `para`) STILL holds 35+ minutes later — verified live across 4 fresh snapshots:** `xyz:NVDA ↔ io:NVDA` (`+3.88` to `+6.99 bps` instant taker cross, `+18.54%` 24h funding), `xyz:NBIS ↔ io:NBIS` (`+4.45` to `+10.24 bps` cross, **`-21.47%` funding paid on BOTH legs, `100%` 24h persistence**), and `xyz:MU ↔ io:MU` (`+24.45%` funding, `100%` persistence). Official `userFees` + Hyperliquid HIP-3 docs confirm `growthMode = "enabled"` + `deployerFeeScale = "1.0"` yields `0.90 bps` taker / `0.30 bps` maker (`[ASSUMPTION]` until first $10 live fill), while `strictIsolated` / `noCross` margin fragmentation explains why portfolio-margin HFTs skip it.
3. **CRITICAL CATCH on `strUSD` & `apyUSD` (Squad 3):**
   - **`apyUSD` / `apxUSD` (`$0.8903`, `-11.0%` depeg) MUST BE HARD-EXCLUDED:** `apxUSD` is backed by illiquid off-chain preferred equity shares of Digital Asset Treasuries (e.g., Strategy `STRC`), enforces a `20.00`-day admin-pausable `UnlockToken` lock, and sits at `89.9%–90.0%` Morpho utilization (IRM kink cliff). Classic steamroller risk.
   - **`strUSD` (`StakedTrUSD`, Tori Finance) IS permissionless and STILL `+42.53 bps` (`3/3` fresh snaps, zero decay)** — **HOWEVER**, our on-chain Silo scan caught that **`$11.10M` (`20.22%` of `strUSD`'s `$54.92M` TVL) is currently cooling down in the Silo (`34` events in 7d, max `$5.22M`)**, AND `StakedTrUSD` has `reportLoss()` (`MAX_DAILY_LOSS_BPS = 500` = `5%` max daily haircut), `addToBlacklist()`, and `seizeCooldown()` under a `24h`-timelocked admin contract (`0x0c6bbfd2...`). It is a **real, strictly capped** synthetic-dollar cooldown arb that MUST enforce on-chain stress circuit breakers (`silo_ratio < 35%`, `trUSD >= $0.995`, zero `convertToAssets` drops), paired with clean Ethereum **Pendle v2 PT ↔ Morpho Blue** carry (`PT-reUSD-20MAY2027`, `PT-fxSAVE-29APR2027`, `PT-siUSD-7JAN2027`).
4. **CRITICAL CATCH on deBridge DLN (Squad 5) — Quote-API Overstatement vs Real On-Chain Cross-Asset Edge:**
   - Squad 5's headline `82 bps` (`Arb:WETH → Opt:WETH`) quote included `PreSwapEstimatedSlippage` (`30 bps`) + `DlnProtocolFee` (`4 bps`, protocol fee) + `AfterSwapEstimatedSlippage` (`30 bps`), with only **`4 bps`** explicit `TakerMargin` on vanilla USDC-USDC quotes!
   - **HOWEVER**, auditing **100 real live DLN orders** proved `DlnDestination` (`0xE7351Fd770A37282b91D153Ee690B63579D6dd7f`, impl `0xd9b4f9ca...`) is **100% permissionless** (`onlyRole = false`; `15/15` orders had `allowedTakerDst = None`), **`47%` (`15/32`) of EVM→EVM orders are direct cross-asset `NoExtCall` intents** delivering **`+40.0` to `+55.7 bps` real on-chain taker margin** (`HyperEVM:USDC → Base:ETH`, `Robinhood:USDG → Base:ETH`) plus large non-major stable tickets (`$129.8k` `BSC:USDC → Arb:USD₮0` at `+12.14 bps` = `$157.60` in `4s`), AND actual `sendUnlock → ClaimedUnlock` settlement takes **`51 seconds` p50** (`maxOrderCountPerBatchEvmUnlock = 50`, amortizing `$0.15–$3.07` `deBridgeGate` fees to `$0.03–$0.30/order`).

### Final 4 Orthogonal Strategies Selected for Wave 3 (`crates/defi-strategies/`)

| # | Strategy Module | Alpha Domain | Chains / Venues | Capital (`$5k–$50k` target) | Est. Monthly Net PnL `[ESTIMATE]` | Delay Survival |
|---|---|---|---|---:|---:|---|
| **1** | `isolated_liquidator.rs` | Modular Lending Liquidations (`Morpho Blue` + `HyperLend` + `Euler v2` Reverse Dutch Auction) | HyperEVM (`999`), Monad (`143`) | `$0` principal (flash loan) + `$1.5k` gas | `$3k–$25k/mo` *(lumpy/vol-driven)* | Atomic (`440ms` WS lead) / multi-block on Euler Dutch |
| **2** | `hip3_cross_dex.rs` | Cross-HIP-3-DEX Isolated Equity Basis, Funding Carry & Growth-Mode Passive Making | Hyperliquid L1 (`xyz`, `io`, `para`) | `$15k–$50k` USDC | `$1.5k–$6k/mo` (`~35%–140%` APR) | **Survives `+5s` to `+30s+`** |
| **3** | `erc4626_yield_arb.rs` | Structural Yield: `strUSD` 7d Silo Cooldown Rotation + Clean Pendle PT ↔ Morpho Blue Carry | Ethereum (`1`) | `$15k–$50k` USDC/USDT *(cap `strUSD` ≤ `$20k`)* | `$0.5k–$1.5k/mo` (`~16%–26%` net APR) | **Survives `+10 blocks` / `+30 min`** |
| **4** | `dln_evm_filler.rs` | deBridge DLN EVM Cross-Chain & Cross-Asset Intent Filling + CEX Delta Hedge + Batched Unlock | Arb (`42161`), Base (`8453`), BSC (`56`), Poly (`137`), Avax (`43114`), HyperEVM (`999`) | `$15k–$50k` multi-chain inventory + CEX margin | `$1.5k–$8k/mo` (`20–40 bps` cross-asset, `5–15 bps` stables) | **Survives `+1–2s` (`p50 = 2–5s` fill)** |

---

## 2. Cross-Squad Contradiction & Skeptic Audit (`[MEASURED]` Wave 2 Evidence)

All live probes ran on `2026-12-09T11:47Z`–`11:54Z` via scripts in [`research/defi/scripts/wave2/`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/scripts/wave2) with raw outputs saved in [`research/defi/raw/wave2/`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/wave2).

### 2.1 HyperEVM Liquidations (`Squad 2`) vs HyperEVM `14.09%` Revert Rate (`Squad 1`) vs RPC Race (`Squad 6`)
- **Raw Artifact:** [`verify_01_hyperevm_monad_liqs.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/wave2/verify_01_hyperevm_monad_liqs.json), [`verify_06b_clean.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/wave2/verify_06b_clean.json).
- **Verified Contracts & Selectors (`[MEASURED]`):**
  - **HyperEVM (`999`) Morpho Blue:** `0x68e37dE8d93d3496ae143F2E900490f6280C57cD` (`15,582` bytes; `liquidate`=`0xd8eabcb8`, `flashLoan`=`0xe0232b42`, `position`=`0x93c52062`, `market`=`0x5c60e39a`, `Liquidate` topic0=`0xa4946ede45d0c6f06a0f5ce92c9ad3b4751452d2fe0e25010783bcab57a67e41`).
  - **HyperEVM (`999`) HyperLend Pool:** `0x00a89d7a5a02160f20150ebea7a2b5e4879a1a8b` (`ADDRESSES_PROVIDER`=`0x72c98246a98bfe64022a3190e7710e157497170c`, `PriceOracle`=`0xc9fb4fbe842d57eac1df3e641a281827493a630e`, **`FLASHLOAN_PREMIUM_TOTAL = 4 bps`**; `liquidationCall`=`0x00a718a9`, `flashLoanSimple`=`0x42b0b77c`, `getUserAccountData`=`0xbf92857c`, `LiquidationCall` topic0=`0xe413a321e8681d831f4dbccbca790d2952b56f977908e45be37335533e005286`).
  - **Monad (`143`) Morpho Blue:** `0xD5D960E8C380B724a48AC59E2DfF1b2CB4a1eAee`. **Monad (`143`) Euler v2:** `EVC`=`0x7a9324E8f270413fa2E458f5831226d99C7477CD` (`22,050` bytes, `batch`=`0xc16ae7a4`), `eVaultFactory`=`0xba4Dd672062dE8FeeDb665DD4410658864483f1E` (`5,631` bytes, `liquidate`=`0xc1342574`, `checkLiquidation`=`0x88aa6f12`).
- **Closing Squad 2's Unmeasured Gap — Live HyperLend `LiquidationCall` Audit (`350,000` blocks ≈ `97.2h` via `purroofgroup`):**
  - Found **`17` HyperLend liquidations (`11` unique EOAs, `7` unique executor contracts)** and **`19` Morpho liquidations** in 4 days. One executor (`0x7a0ea1f7...`) won `7/16` (`44%`) of audited HyperLend fills across multiple EOA signers.
  - **Competition Reality Check (HYPE @ `$61.44`):**
    - On **`>$500` liquidations (`N=6`)**: `UBTC/USDC` `$2,417` (`2,000 bps` = `$483` bonus) paid `$2.11` gas (**`0.44%`** of bonus, `16.2 gwei`); `UBTC/USDC` `$2,872` (`$574` bonus) paid `$5.23` (**`0.91%`**, `78.4 gwei`); `WHYPE/USDC` `$1,664` (`$166` bonus) paid `$3.24` (**`1.95%`**, `60.2 gwei`); `WHYPE/USDC` `$8,946` (`$895` bonus) paid `$23.98` (**`2.68%`**, `240.3 gwei`); `UBTC/USDC` `$618` (`$124` bonus) paid `$5.54` (**`4.48%`**, `91.4 gwei`); `wstHYPE/USDC` `$1,788` (`$268` bonus) paid `$17.96` (**`6.70%`**, `187.0 gwei`).
    - On **`<$150` dust (`N=2` contested)**: `wstHYPE/USDC` `$123.76` (`$18.56` bonus) paid `$18.95` gas (**`102%` loss!**); `UETH/USDC` `$109.42` (`$16.41` bonus) paid `$11.69` (**`71%`**).
    - **Gas Limit Discipline:** Every single winning HyperLend liquidation used **`512k–1.64M` gas** (strictly under HyperEVM's `2.0M` `1s` small-block ceiling!) and landed at `tx_index 0..10`.
- **Contradiction Resolution:** Squad 1's `14.09%` revert rate was DEX-major arb bots (`$0.126` max tip). HyperEVM lending liquidations ARE mildly contested (`7` bots bidding `16–264 gwei` during waves), which **disproves** any claim that HyperEVM is "zero-competition" — **yet gas consumes `<7%` of gross bonus on `>$500` tickets** (vs `66%–94%` on Ethereum L1), leaving `400–1,800 bps` net for a Rust executor combining Squad 6's `purroofgroup` `440ms` WS lead + `rpc.hyperliquid.xyz/evm` `144ms` `eth_call` + dynamic gas-cap bidding (`max_gas <= 15% of expected_net_profit`)!
- **Monad RPC Caveat (`[MEASURED]`):** `rpc.monad.xyz` (`365.7 ms`), `monad.drpc.org` (`863.5 ms`), `rpc1.monad.xyz`, and `rpc3.monad.xyz` are live (`chainId=143`), while `monad-rpc.publicnode.com` returned `HTTP 404`. Public `rpc.monad.xyz` rejects `eth_getLogs` ranges `>= 500` blocks (`-32602 block range too large`), so Monad monitoring must track borrowers incrementally from `newHeads` + Multicall3 `eth_call` (not wide historical log pulls).

### 2.2 Hyperliquid Cross-HIP-3-DEX (`xyz` ↔ `io` ↔ `para`) (`Squad 4`)
- **Raw Artifact:** [`verify_02_hip3_and_lighter.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/wave2/verify_02_hip3_and_lighter.json).
- **Exact Fee Formula & Margin Mechanics Audit:**
  - Live `userFees` returned HyperCore Tier-0 perp fees: `userCrossRate = 0.00045` (`4.5 bps` taker), `userAddRate = 0.00015` (`1.5 bps` maker).
  - Hyperliquid HIP-3 docs + live `metaAndAssetCtxs` confirm `deployerFeeScale = 1.0` doubles core rates (`2×` = `9.0 / 3.0 bps`), and **`growthMode = "enabled"` applies a 90% fee reduction (`0.1×`, locked for 30 days) → `0.90 bps` taker / `0.30 bps` maker** (`[ASSUMPTION]` until verified on a live $10 test fill; strategy MUST verify `growthMode == "enabled"` and `deployerFeeScale <= 1.0` dynamically before every trade, because non-growth assets like `para:DRV` charge `9.0 / 3.0 bps`!).
  - **`strictIsolated` / `noCross` Mechanics:** Confirmed live on `xyz:NBIS` (`noCross`), `io:MU` (`noCross`), `para:ANTH` (`strictIsolated`), `xyz:NET`/`para:NET` (`noCross`), `io:GOOGL`/`io:META` (`noCross`). Hyperliquid isolates margin BOTH per-DEX (separate USDC sub-allocations across `xyz`, `io`, `para`) AND per-position for `onlyIsolated = true` assets. **Fatal trap if ignored:** A ±25% earnings gap on a 5× isolated equity leg liquidates the losing leg even when the net spread is delta-neutral! **Mitigation:** Hard cap at **`2.0×–2.5×` effective leverage per isolated leg**, hold `30%` idle USDC reserve for automated `updateIsolatedMargin` top-ups when margin ratio `< 25%`, and check `|oraclePx_A - oraclePx_B| < 15 bps` before entering (prevents `xyz:ANT` vs `io:ANTH` 17.6× scale bugs!).
- **Fresh Live Persistence Check (`N=4` snapshots, `11:48Z`–`11:50Z`, >30 min after Squad 4):**
  - `xyz:NVDA ↔ io:NVDA`: instant taker cross **`[+3.88, +1.55, +6.99, +6.21] bps`** (`$121k / $70k` T5 depth) + **`+18.54%` 24h funding spread (`87.5%` persistence)**.
  - `xyz:NBIS ↔ io:NBIS`: instant taker cross **`[+4.45, +4.45, +8.02, +10.24] bps`** (`$2.4k / $11.8k` T5) + **`-21.47%` 24h funding (`100.0%` persistence, PAID ON BOTH LEGS!)**.
  - `xyz:MU ↔ io:MU`: instant taker cross **`[+3.99, +1.38, +2.76, +1.84] bps`** + **`+24.45%` 24h funding (`100.0%` persistence)**.
  - `xyz:ANT ↔ para:ANTH`: instant taker cross **`[+1.74, +3.48, +0.87, +2.61] bps`** + **`-30.21%` 24h funding (`87.5%` persistence)**.
  - `xyz:NET ↔ para:NET`: `para:NET` bid-ask **`28.0–31.1 bps`** (`$25k` T5 depth) for maker-taker capture + **`+23.07%` 24h funding**.
- **Verdict:** **PASS (High Conviction).** Genuine structural friction moat (isolated DEX collateral silos + sub-$100k depth ceilings), persists across hours, zero bridge/gas risk, native Rust WS reuse.

### 2.3 ERC-4626 Silo Cooldown (`strUSD` / `apyUSD` / `osETH`) & Pendle-Morpho Carry (`Squad 3`)
- **Raw Artifact:** [`verify_03_erc4626_pendle.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/wave2/verify_03_erc4626_pendle.json), [`verify_06b_clean.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/wave2/verify_06b_clean.json).
- **`strUSD` (`0x280839980a7ed0d7717f64125fe241012e5f5815`, Tori Finance `StakedTrUSD`, impl `0x6561272e...`):**
  - **Verified On-Chain ABI & Selectors (`[MEASURED]`):** `cooldownShares(uint256)`=`0x9343d9e1`, `cooldownAssets(uint256)`=`0xcdac52ed`, `unstake(address)`=`0xf2888dbb`, `cooldowns(address)`=`0x01320fe2`, `silo()`=`0xeb3beb29` (`0xf7c0d8853e69dcd37ee7599c6280d2632f3360b4`), `cooldownDuration()`=`0x35269315` (`604,800s` = `7.00d`), `convertToAssets(uint256)`=`0x07a2d13a` (`1.046234`), `previewRedeem(uint256)`=`0x4cdad506` (`1.046234`, `0.00 bps` exit fee).
  - **Spread Persistence (`[MEASURED]`):** `3/3` fresh snapshots at `$25k` printed **`[+42.53, +42.53, +42.53] bps`** USDC-to-USDC (`+44.95 bps` `trUSD`-direct) via `fluid-dex-t1` + `curve-stable-ng` — zero decay >35 min after Squad 3!
  - **ADVERSARIAL RISKS DISCOVERED (Not in Squad 3's headline):**
    1. **Active Whale Redemptions (`[MEASURED]`):** `$11,103,229` `trUSD` (**`20.22%` of `strUSD`'s `$54.92M` TVL!**) is currently sitting in `silo()` across `34` cooldowns in the last `50,000` blocks (`~7d`), with a single max cooldown of `$5.22M`. This explains the `42.5 bps` Curve discount AND signals elevated redemption stress that must be monitored.
    2. **Admin & Slashing Surface (`[MEASURED]`):** `StakedTrUSD` exposes `reportLoss()` with **`MAX_DAILY_LOSS_BPS = 500` (`5%` max daily NAV slash!)**, `LOSS_INTERVAL = 86,400s`, `addToBlacklist()`, `seizeCooldown()`, `setCooldownDuration()`, and `redistributeLockedAmount()`, controlled by contract admin `0x0c6bbfd2...` with `defaultAdminDelay = 86,400s` (`24h` timelock). `TrUSD` (`0xd058...`, impl `0xb1d1...`) has `has_blacklist = false`, `has_pause = false`, backed by Tori Finance delta-neutral carry strategies.
    3. **Verdict on `strUSD`:** **PASS WITH STRICT CAP & STRESS GUARDS** (cap total `strUSD` exposure at `≤$20k` across 7 rolling sub-wallets so `cooldowns[msg.sender]` never resets; halt immediately if `silo/TVL > 35%`, `trUSD < $0.995`, `cooldownDuration > 604800`, or `convertToAssets` ticks down!).
- **`apyUSD` / `apxUSD` (`0x38eeb5...` / `0x98a878...`) — `HARD EXCLUDED`:**
  - Confirmed live: `apxUSD` remains depegged at **`$0.8903` (-11.0%)**, `UnlockToken.totalSupply()` is only `188.02 apxUSD`, `unlockingDelay = 20.0d`, and live `+164.37 bps` spread persists **because the market is pricing real credit/pause risk on Apyx's off-chain Digital Asset Treasury preferred-equity backing (`STRC`)** + `90.0%` Morpho utilization kink risk. Excluded from Wave 3 live defaults.
- **`osETH` (`0xf1c9ac...` / Genesis Vault `0xAC0F906E...`) — `DEFERRED`:** Live `+46.41 bps` (`20 WETH`) persisted and `EthGenesisVault` (`impl 0xf113bfd6...`, `150,605 ETH`) has `redeemOsToken` + `enterExitQueue`, but unverified Beacon/Vault exit-queue wait days could eat the carry. Re-check only after Wave 3.
- **Clean Pendle v2 PT ↔ Morpho Blue Loops — `PASS (Paired into Strategy #3)`:** Live re-verification confirmed `PT-reUSD-20MAY2027` (`8.07%` implied, `$494k` liq), `PT-fxSAVE-29APR2027` (`6.08%`, `$1.19M` liq), and `PT-siUSD-7JAN2027` (`8.32%`, `$17.0M` liq) unchanged; pairing them with `strUSD` gives one cohesive Ethereum structural-yield module with automated Morpho IRM kink protection (`auto-deleverage if util > 91.5%`).

### 2.4 deBridge DLN EVM Cross-Chain / Cross-Asset Filler (`Squad 5`)
- **Raw Artifacts:** [`verify_04_debridge_dln.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/wave2/verify_04_debridge_dln.json), [`verify_04b_dln_deep_catch.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/wave2/verify_04b_dln_deep_catch.json), [`verify_06b_clean.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/wave2/verify_06b_clean.json).
- **Contract Address & Permissionlessness (`[MEASURED]`):**
  - `DlnDestination` = **`0xE7351Fd770A37282b91D153Ee690B63579D6dd7f`** and `DlnSource` = **`0xeF4fB24aD0916217251F553c0596F8Edc630EB66`** verified live via `eth_getCode` on **ALL 8 EVM chains** (`Ethereum, Arbitrum, Base, BSC, Polygon, Avalanche, HyperEVM, Robinhood`).
  - Blockscout verified implementation (`0xd9b4f9cacffb59f2b982ad3c45096e3aa4b4020e`, `DlnDestination.sol`): `fulfillOrder(...)` modifiers are strictly `external payable nonReentrant whenNotPaused` (**`onlyRole = false` — 100% permissionless!**). Checks `_order.allowedTakerDst`, and **`15 / 15` sampled live EVM orders had `allowedTakerDst = None` (`0x`)**.
- **CRITICAL ADVERSARIAL CORRECTION TO SQUAD 5's QUOTE SPREADS:**
  - Squad 5's `dln/order/quote` decomposition (`verify_04b`) revealed that `Arb:WETH → Opt:WETH` (`82.14 bps`) comprises `PreSwapEstimatedSlippage` (`30 bps`) + `DlnProtocolFee` (`4 bps`, kept by protocol) + **`TakerMargin` (`4 bps`)** + `AfterSwapEstimatedSlippage` (`30 bps`). On pure same-asset USDC-USDC quotes (`Arb → Base`), explicit `TakerMargin` is only `4 bps` (`+4 bps` protocol fee = `8.36 bps` total user spread).
  - **YET REAL ON-CHAIN ORDERFLOW (`N=100` orders, `32` EVM→EVM) PROVED THE EDGE IS REAL:** **`15 / 32` (`47%`) of EVM→EVM orders have `externalCallState == NoExtCall` with direct cross-asset `giveOffer != takeOffer`**, so the taker delivers `ETH`/`AVAX`/`HYPE` directly and **captures the `30–50 bps` `AfterSwap` buffer + `TakerMargin`!** Live realized on-chain margins:
    - `HyperEVM:USDC ($1,703.50) → Base:ETH (1.1706 ETH @ $1,447.13 = $1,694.01)`: **`+55.7 bps`** (`fill = 9s`).
    - `Robinhood:USDG ($410.35) → Base:ETH (0.2822 ETH = $408.38)`: **`+48.0 bps`** (`fill = 7s`).
    - `HyperEVM:USDC ($937.73) → Base:ETH (0.6454 ETH = $933.98)`: **`+40.0 bps`** (`fill = 5s`).
    - `Polygon:USDC ($3,183.35) → BSC:USDC ($3,165.87)`: **`+54.91 bps`** (`fill = 8s`).
    - `BSC:USDC ($129,776.90) → Arb:USD₮0 ($129,619.31)`: **`+12.14 bps` (`$157.60` gross in `4s`)**.
    - `BSC:USDC ($24,250.31) → Poly:USDT0 ($24,226.44)`: **`+9.84 bps` (`$23.87` gross in `3s`)**.
- **Unlock Settlement, Fees & Capital Turn (`[MEASURED]`):**
  - `deBridgeGate.globalFixedNativeFee()` verified on-chain: Arb/Base `0.001 ETH` (`~$1.45`), BSC `0.005 BNB` (`~$2.50`), Polygon `0.5 POL` (`~$0.15`), Avax `0.05 AVAX` (`~$0.75`), HyperEVM `0.05 HYPE` (`~$3.07`).
  - `DlnDestination.maxOrderCountPerBatchEvmUnlock()` = **`50`** → batching `10–50` fills per corridor via `sendBatchEvmUnlock` cuts unlock fee to **`$0.03–$0.30/order`**!
  - Measured `ClaimedUnlock` latencies (`N=5` live orders): fill = `1–4s` (`p50 = 2s`); `sendUnlock → ClaimedUnlock` validator finality = **`51s, 51s, 51s, 51s, 178s` (`p50 = 51s`)**; total fill-to-cash-reimbursed = **`53s–629s` (`1–10 min`)**! High capital velocity (`10–30×/day` turns possible on active corridors).
  - Net of CEX hedge (`2–5 bps`), batched unlock (`<1 bp` on `≥$500` tickets), and periodic CCTP/CEX rebalancing (`2–5 bps`), realistic net edge is **`20–40 bps` on cross-asset EVM orders** and **`5–15 bps` on underserved EVM stable orders**.
- **Verdict:** **PASS (High Conviction).** Pure EVM Phase 1 (Arb/Base/BSC/Poly/Avax/HyperEVM) fits natively onto `crates/defi-*`.

### 2.5 Remaining Contenders Audited & Ruled Out / Deferred for Wave 3

| Candidate | Live Wave 2 Skeptic Audit (`[MEASURED]`) | Verdict | Why Excluded from Wave 3 Top 4 |
|---|---|---|---|
| **Base Aerodrome B20 Stocks (`NVDAc`/`TSLAc`)** ([`verify_05`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/wave2/verify_05_b20_kuru_flare_cow.json)) | `eth_call` `NVDAc.transfer()` from pool (`0xf668...`) AND EOA holder (`0xb699...`) to random EOA (`0x1111...`) **succeeded (`true`)** (`233` transfers, `46` receivers in 2k blks). **HOWEVER**, B20 contracts (`0xb200...`) are unverified proxies with issuer-administered **blocklist/freeze compliance layers** under **Reg-S KYC restrictions** (Alpaca/ADGM custody) + Base is a `4,520 swaps/min` shark tank (`Squad 1`). | **DEFERRED** | Unilateral issuer freeze/compliance risk + dividend ratio complexity; HIP-3 (`Strategy #2`) captures equity perp basis/funding with zero B20 custody/freeze risk. |
| **Lighter Long-Tail Perps** ([`verify_02`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/wave2/verify_02_hip3_and_lighter.json)) | Tail perps (`AZTEC`, `CASHCAT`, `USELESS`, `ZK`, `CHIP`) still hold `10.25–22.90 bps` spreads with `4–9` makers — **but daily volume is only `$49k–$52k/day`**, while `$1.6M–$2.8M/d` markets (`PLTR`, `INTC`, `NBIS`, `HOOD`, `SAMSUNGUSD`) already compress to `0.07–3.34 bps` (`9–19` makers). | **RUNNER-UP #5** | `rust_crypto_mm` ALREADY has `crates/ingest/src/venues/lighter.rs` + `crates/execution/src/lighter.rs` (`78 KB`)! Better enabled as a config on the existing CEX/CLOB MM engine rather than taking a `defi-strategies` slot. |
| **CoW Solver on Gnosis & Avalanche** (`Squad 1` vs `Squad 5`) | Squad 1 measured **`16.96%` revert rate (`17` bots)** on Gnosis — AMM state shifts between CoW auction quote and `settle()` cause **bond-slashing reverts** unless internalized. Plus **mandatory CoW DAO governance onboarding + COW/USDC slashing bond + external CoW `driver`**. | **RULED OUT (Wave 3)** | Fails permissionless / zero-governance-blocker criterion; high ops overhead for small operator. |
| **Monad Kuru CLOB ↔ AMM** ([`verify_05`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/wave2/verify_05_b20_kuru_flare_cow.json)) | `MONUSDC.getMarketParams()` returned raw `[100000, 100000]` for both taker & maker fee fields (exact scaling needs live fill); total venue volume only `$3.75M/day`; `NVDAX`/`ANTX` peg-drift risk. | **DEFERRED** | Lower capacity & less clean than Hyperliquid HIP-3; Monad lending (`Morpho + Euler v2`) is already captured in Strategy #1. |
| **Flare FAssets (`FXRP`/`WFLR`)** ([`verify_06`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/wave2/verify_06_final_checks.json)) | `$3.82M/day` total chain DEX vol (`SparkDEX V4 FXRP/USDT0` = `$533k/d` at `10 bps` dynamic Algebra fee that spikes in vol); public RPC unstable. | **RULED OUT** | Dominated on both capacity and fee friction by our 4 selected strategies. |
| **Across MegaETH (`200 bps`) / zkSync** ([`verify_05`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/wave2/verify_05_b20_kuru_flare_cow.json)) | Live re-check showed Across `MegaETH → Base` NOW assigns **`exclusiveRelayer = 0xFD03AbCA...`** (Across's #1 whale relayer!), avg ticket only `$286`, and Across Dataworker evaluates `lpFee` on repayment path. | **RULED OUT** | deBridge DLN (`Strategy #4`) is strictly cleaner, faster (`51s` unlock vs 2–24h), and non-exclusive. |
| **Kamino Solana `xStocks` & Sui `Suilend`/`Navi`** | Sui public JSON-RPC deprecated (`-32601`, `Squad 6`); Kamino requires Solana VersionedTx + Jito + `$100k–$300k` inventory + unmeasured Jito tip audit. | **DEFERRED (Wave 4)** | Non-EVM stack overhead; keep Wave 3 100% pure-Rust EVM + Hyperliquid L1 on Squad 6's unified crates. |

---

## 3. Delay-Sensitivity, Capital & Kill-Criteria Reality Check

| Strategy | Survives `+2 Block` / `+5s` Delay? | Realistic Capital (`$5k–$50k`) | Est. Net Return Bounds `[ESTIMATE]` (from `[MEASURED]` inputs) | Exact Shadow-Mode Kill Criteria (Turn OFF if breached) |
|---|---|---|---|---|
| **1. `isolated_liquidator`** (HyperEVM + Monad) | **HyperEVM: Partial** (`<2s` needed during vol waves; `purroofgroup` `440ms` WS lead + `<1.8M` gas wins). **Monad Euler v2: YES** (reverse Dutch auction rewards custom unwind over speed). | **`$0` principal** (flash-loaned) + **`$1,000–$1,500`** gas (`15 HYPE` + `20k MON`) | **`$3k–$25k/mo` (`$36k–$300k/yr`)** — highly lumpy/vol-driven; 5–15% share of `~$500k/mo` HyperEVM+Monad gross pool net of `<10%` gas & `30–150 bps` unwind slippage. | 1) Simulated win-rate `<10%` on `>$500` liquidations over 14d shadow; 2) Realized HyperEVM winning gas share rises `>40%` of gross bonus across 10 consecutive events; 3) `eth_call` unwind sim mismatches realized pool output by `>50 bps` or gas exceeds `1.85M`. |
| **2. `hip3_cross_dex`** (Hyperliquid `xyz`↔`io`↔`para`) | **YES (`+5s` to `+30s+`)** — live basis (`+3.9–10.2 bps`) & funding spreads (`+18–30%` APR) persisted across `4/4` snaps and >35 min. | **`$15k–$50k` USDC** (`$10k–$35k` split across `xyz`/`io`/`para` at `≤2.5×` + `30%` rebalance reserve) | **`$1.5k–$6.0k/mo` (`~35%–140%` APR)** on `$50k` — `20%` funding carry (`$830/mo` at `1×`, `$1.6k/mo` at `2×`) + `2–6 bps` basis/maker turns on `$100k–$300k/d` volume. | 1) First `$10` live fill shows Growth Mode fees `>1.5 bps` taker or `>0.5 bps` maker; 2) Cross-DEX 7d net funding spread falls `<8%` APR across top 5 pairs; 3) Shadow 30s maker markout on `para`/`io` `< -1.0 bps`; 4) `xyz`/`io`/`para` disables `growthMode`. |
| **3. `erc4626_yield_arb`** (`strUSD` + Clean Pendle-Morpho) | **YES (`+10 blocks` / `+30 min`)** — `3/3` snaps showed `0.00 bps` decay over 35+ min; 7d & 28–162d horizons. | **`$15k–$50k` USDC/USDT** (cap `strUSD` `≤$20k` across 7 sub-wallets; `$10k–$30k` equity in clean Pendle-Morpho loops) | **`$0.5k–$1.5k/mo` (`~16%–26%` net APR)** — `strUSD` `+22.1%` total USDC APR (`$368/mo` on `$20k`) + Pendle-Morpho `+13–26%` net ROE (`$325–$650/mo` on `$30k`). | 1) `strUSD` gross USDC-cycle spread falls `<20 bps` (`<10 bps` net above 4.5% carry); 2) **`strUSD` Silo ratio `>35%` of TVL**, `trUSD/USDC < $0.995`, `cooldownDuration > 604800`, or ANY downward `convertToAssets` tick (`reportLoss`); 3) Morpho PT market utilization stays `>91.5%` for `>24h`. |
| **4. `dln_evm_filler`** (deBridge DLN 6 EVM Chains) | **YES (`+1–2s` / `+2–5` L2 blocks)** — `p50` fill latency is `2–5s` (`p95 = 24–44s`), `6` global fillers (`HHI=0.40`), `51s` validator unlock. | **`$15k–$50k` working inventory** (`USDC`/`USDT`/`ETH`/`HYPE` across 4–6 EVM chains + `$5k–$15k` CEX perp hedge margin) | **`$1.5k–$8.0k/mo` (`~36%–190%` APR)** on `$50k` turning `2–6×/day` (`$100k–$300k/d` volume) at `10–25 bps` blended net margin (cross-asset + underserved stables). | 1) Shadow capture rate `<15%` of profitable `≥$500` EVM orders at `+2s` simulated delay; 2) Realized cross-asset + stable net margin after CEX hedge + batched unlock + rebalance `<5 bps` over 7d shadow; 3) Origin-chain reorg / unfulfilled-unlock incident `>0`. |

---

## 4. Wave 3 Pure-Rust Build Spec (Zero-Conflict Shared Seam)

### 4.0 Foundation Additions Required in `crates/defi-core` & `crates/defi-rpc` (Before Parallel Strategy Worktrees)
Extend Squad 6's blueprint (`research/defi/squad6_rust_arch_rpc_bench.md`, Section 6) with **two tiny additions** so all 4 strategies land with zero merge conflicts:
1. **`ChainId` enum (`crates/defi-core/src/amount.rs`):** Include `Ethereum = 1`, `Bsc = 56`, `Polygon = 137`, `Monad = 143`, `HyperEvm = 999`, `Base = 8453`, `Arbitrum = 42161`, `Avalanche = 43114` (all 8 chains used by Strategies 1, 3, and 4).
2. **`DefiTxIntent` / `DefiPayload` (`crates/defi-core/src/traits.rs`):** Keep `DefiPayload::CexRef(mm_core::NormalizedEvent)` AND add `DefiPayload::HyperliquidDexSnapshot { dex: String, coin: String, bid_e8: i64, ask_e8: i64, bid_sz_e8: i64, ask_sz_e8: i64, oracle_e8: i64, funding_hourly_e8: i64, growth_mode: bool, only_isolated: bool }` + `DefiIntent::CexOrder(mm_core::OrderIntent)` alongside `DefiIntent::EvmTx(DefiTxIntent)` so Strategy #2 (Hyperliquid HIP-3) and Strategy #4 (DLN CEX hedge leg) emit deterministic, risk-guarded, replayable intents through the **exact same `DefiStrategy` trait and `mm defi` CLI**!
3. **Pure-Rust Crate Rules (per Squad 6):** `alloy-primitives = "1.7"`, `alloy-sol-types = "1.7"`, `alloy-rlp = "0.3"`, `alloy-consensus = { version = "2.8", default-features = false, features = ["std", "k256"] }`, `k256 = "0.13"`. **BANNED:** `alloy` meta-crate, `alloy-provider`, `alloy-transport-http`, `alloy-transport-ws`, OpenSSL, `aws-lc-sys`. All money/price/fee/gas math strictly integer `U256`/`I256`/`i128` (`UsdE8`), conservative rounding, zero `f64` on hot path.

---

### Strategy 1: Modular Lending Liquidator (`HyperEVM` + `Monad`)
- **Module Path:** `crates/defi-strategies/src/isolated_liquidator.rs` (+ `crates/defi-evm/src/protocols/lending.rs`, `config/defi_isolated_liquidator.example.yaml`, `crates/defi-strategies/tests/isolated_liquidator_replay.rs`)
- **Chains, Verified Contracts & ABI Signatures (`[MEASURED]`):**
  - **HyperEVM (`999`):**
    - `MorphoBlue`: `0x68e37dE8d93d3496ae143F2E900490f6280C57cD`
      - `liquidate((address,address,address,address,uint256),address,uint256,uint256,bytes)` (`0xd8eabcb8`)
      - `flashLoan(address,uint256,bytes)` (`0xe0232b42`, `0 bps` fee!)
      - `position(bytes32,address)` (`0x93c52062`), `market(bytes32)` (`0x5c60e39a`), `idToMarketParams(bytes32)` (`0x2c3c9157`)
      - Event `Liquidate(bytes32,address,address,uint256,uint256,uint256,uint256,uint256)` (`0xa4946ede...7e41`)
    - `HyperLendPool`: `0x00a89d7a5a02160f20150ebea7a2b5e4879a1a8b` (`AddressesProvider`: `0x72c98246a98bfe64022a3190e7710e157497170c`, `PriceOracle`: `0xc9fb4fbe842d57eac1df3e641a281827493a630e`)
      - `liquidationCall(address,address,address,uint256,bool)` (`0x00a718a9`)
      - `flashLoanSimple(address,address,uint256,bytes,uint16)` (`0x42b0b77c`, `4 bps` fee)
      - `getUserAccountData(address)` (`0xbf92857c`), `getReserveData(address)` (`0x35ea6a75`)
      - Event `LiquidationCall(address,address,address,uint256,uint256,address,bool)` (`0xe413a321...286`)
    - Verified HyperEVM Tokens & Deep Unwind Pools: `kHYPE` (`0xfD739d4e423301CE9385c1fb8850539D657C296D`), `WHYPE` (`0x5555555555555555555555555555555555555555`), `wstHYPE` (`0x94e8396e0869c9F2200760aF0621aFd240E1CF38`), `UBTC` (`0x9FDBdA0A5e284c32744D2f17Ee5c74B284993463`), `UETH` (`0xBe6727B535545C67d5cAa73dEa54865B92CF7907`), `USDC` (`0xb88339cb7199b77e23db6e890353e22632ba630f`), `USD₮0` (`0xB8CE59FC3717ada4C02eaDF9682A9e934F625ebb`); Pools `kHYPE/WHYPE` (`0xa83d60b1...3a8d6`), `WHYPE/USDC` (`0x6c9a33e3...9285`), `USDC/USD₮0` (`0x613bc619...e54b`).
    - Endpoints: WS race `wss://rpc.purroofgroup.com` + `wss://hyperliquid.drpc.org`; hedged Multicall3 HTTP `https://rpc.hyperliquid.xyz/evm` + `https://rpc.purroofgroup.com`; reserve metadata `https://api.hyperlend.finance/data/markets?chain=hyperEvm`.
  - **Monad (`143`, Secondary Chain on Same Module):**
    - `MorphoBlue`: `0xD5D960E8C380B724a48AC59E2DfF1b2CB4a1eAee`
    - `Euler v2 EVC`: `0x7a9324E8f270413fa2E458f5831226d99C7477CD` (`batch((address,address,uint256,bytes)[])` = `0xc16ae7a4`)
    - `Euler v2 eVaultFactory`: `0xba4Dd672062dE8FeeDb665DD4410658864483f1E`; `EVault.checkLiquidation(address,address,address)` (`0x88aa6f12`), `EVault.liquidate(address,address,uint256,uint256)` (`0xc1342574`).
    - Endpoints: `https://rpc.monad.xyz`, `https://monad.drpc.org`, `https://rpc1.monad.xyz`, `https://rpc3.monad.xyz`.
- **Live Data Snapshot Format (for Replay & Golden Tests):**
  - Record `.defitick.zst` frames containing `{ chain_id, block_number, block_ts, base_fee_wei, wire_recv_mono_ns, oracle_prices: Vec<(Address, U256)>, borrower_states: Vec<{ protocol, market_id, borrower, collateral_raw, debt_raw, hf_e18, lif_bps }>, pool_states: Vec<{ pool, sqrt_price_x96, tick, liquidity, fee_ppm }> }`. Capture 100 consecutive live HyperEVM + Monad blocks into `tests/fixtures/isolated_liquidator_snap.json` plus 3 historical winning liquidation replay scenarios (`blk 51257130` `kHYPE/USD₮0`, HyperLend `UBTC/USDC`, and a synthetic bad-debt trap `collateral_value < debt`).
- **Risk/Profit Guards & Latency Optimizations:**
  - **Bad-Debt & Unlisted-Market Guard:** Hard-allowlist `listed: true` markets only; reject if simulated DEX unwind `out_raw < debt_to_repay + flash_fee + min_profit_raw` (kills `sNUSD` / `ROY-ST-apyUSD` / bad-debt traps!).
  - **Dust & Gas-Cap Guard:** Skip any debt `< $500` USD (`UsdE8`); hard-cap `gas_limit <= 1_800_000` (fits HyperEVM `2M` `1s` small block!) and `max_gas_cost_usd_e8 <= expected_net_profit_usd_e8 * 15 / 100` (prevents `102%` dust gas overpay!).
  - **Latency Pipeline:** 2-way WS `newHeads` race (`purroofgroup` + `drpc`), single batched Multicall3 `aggregate3` reading all watched borrowers (`HF < 1.08` hot tier every block; `1.08–1.25` warm tier every 10 blocks) + oracle + pool `slot0`/`liquidity` in 1 RTT, zero-alloc `U256` Uniswap V3 swap simulator, pre-allocated nonce manager + multi-RPC raw-tx fanout.
  - **Atomic Executor Note:** Wave 3 builds the full Rust watcher, pure-Rust `U256` health-factor & V3 multi-hop unwind planner, `eth_call` simulator, and shadow/replay harness + a minimal `<1.6M`-gas Solidity flash-loan liquidator spec (`contracts/FlashLiquidator.sol`, audited separately before mainnet deploy).
- **Live-Readiness Checklist (What Eriks Needs):**
  - 1 isolated HyperEVM/Monad EOA (`DEFI_LIQUIDATOR_PRIVATE_KEY`), funded with `~15 HYPE` (`~$900`) on chain `999` + `~20k MON` (`~$150`) on chain `143` (zero principal needed — flash-loaned!).
  - Optional paid WS/HTTP RPC URLs (`DEFI_HYPEREVM_WS_URLS`, `DEFI_HYPEREVM_HTTP_URLS`, `DEFI_MONAD_HTTP_URLS`) — Alchemy/QuickNode/dRPC/local node to remove free-tier 429 risk.
  - Deploy `FlashLiquidator.sol` to HyperEVM & Monad and set its address in `config/defi_isolated_liquidator.yaml`.

---

### Strategy 2: Hyperliquid Cross-HIP-3-DEX Basis, Funding & Growth-Mode Passive Making
- **Module Path:** `crates/defi-strategies/src/hip3_cross_dex.rs` (+ `config/defi_hip3_cross_dex.example.yaml`, `crates/defi-strategies/tests/hip3_cross_dex_replay.rs`)
- **Venues, Endpoints & Target Pairs (`[MEASURED]`):**
  - **Venue:** Hyperliquid L1 (`https://api.hyperliquid.xyz/info`, `https://api.hyperliquid.xyz/exchange`, `wss://api.hyperliquid.xyz/ws`), USDC-settled (`collateralToken = 0`) HIP-3 DEXs: `xyz` (`deployer 0x88806a71d74ad0a510b350545c9ae490912f0888`), `io`, `para`.
  - **Core Verified Overlapping Pairs:** `xyz:NVDA ↔ io:NVDA`, `xyz:NBIS ↔ io:NBIS`, `xyz:MU ↔ io:MU`, `xyz:ANT ↔ para:ANTH`, `xyz:NET ↔ para:NET`, `xyz:SKHX ↔ io:SKHX`, `xyz:META ↔ io:META`, `xyz:GOOGL ↔ io:GOOGL`, `xyz:SMH ↔ para:SMH` (auto-discovered dynamically via `perpDexs` + `metaAndAssetCtxs`, requiring `|oraclePx_A - oraclePx_B| / oraclePx_A < 15 bps` to eliminate scale mismatches!).
  - **Info API Requests:** `{"type":"perpDexs"}`, `{"type":"metaAndAssetCtxs","dex":"xyz"|"io"|"para"}`, `{"type":"l2Book","coin":"<dex:SYM>"}`, `{"type":"fundingHistory","coin":"<dex:SYM>","startTime":...}`, `{"type":"userFees","user":"<addr>"}`.
  - **Exchange Actions (EIP-712 via `alloy-sol-types` + `k256`):** `order` (ALO post-only maker on thinner DEX / IOC taker hedge on deeper `xyz`), `cancel`, `updateLeverage` (isolated), `updateIsolatedMargin` (automated margin top-up!).
- **Live Data Snapshot Format (for Replay & Golden Tests):**
  - Record `.defitick.zst` / JSONL stream of synchronized L2 book pairs + hourly funding + oracle/mark + `growthMode`/`deployerFeeScale`/`marginMode` flags across `xyz`, `io`, `para` (`N >= 60` snapshots over 10+ minutes into `tests/fixtures/hip3_cross_dex_snap.jsonl`) + synthetic earnings-gap liquidation stress test and `growthMode = None` fee-jump rejection test.
- **Risk/Profit Guards & Latency Optimizations:**
  - **Growth-Mode & Fee-Scale Gate:** Fail-closed unless BOTH legs report `growthMode == "enabled"` AND `deployerFeeScale <= 1.0`; require `exec_cross_bps > taker_A + taker_B + min_edge_bps` (or maker-taker `> maker_thin + taker_xyz + min_edge_bps`) plus positive expected 24h net funding carry.
  - **Oracle Scale & Parity Guard:** Hard-reject any pair where `|oraclePx_A - oraclePx_B| > 15 bps` (prevents `xyz:ANT` `$115` vs `io:ANTH` `$2,036` catastrophe!).
  - **Isolated-Margin Liquidation Shield:** Max **`2.5×` effective leverage** per isolated leg; keep `30%` USDC idle reserve; auto-call `updateIsolatedMargin` if either isolated leg's margin ratio drops `< 25%`; hard-flatten both legs if combined basis blows out `> 100 bps` or if an asset is within 15 min of a scheduled US earnings halt / `isDelisted` flag.
  - **Latency Pipeline:** 3-connection WS racing to `wss://api.hyperliquid.xyz/ws` (Squad 6 measured **25.6 ms p50 / 99.3 ms p95** tail jitter reduction!), `MonotonicClock` wire-recv stamping, zero-alloc `i64` `1e-8` fixed-point basis & funding carry math (reusing `mm_core::Price`/`Qty`).
- **Live-Readiness Checklist (What Eriks Needs):**
  - 1 Hyperliquid wallet (`DEFI_HIP3_MAIN_ADDRESS`) + dedicated Hyperliquid API Agent private key (`DEFI_HIP3_AGENT_KEY`, trade-only permissions, cannot withdraw!) — zero KYC.
  - Deposit `$15k–$50k` USDC onto Hyperliquid L1 and split margin allocation across `xyz`, `io`, `para` DEX accounts.
  - Execute one `$10` live test fill on a `growthMode = "enabled"` pair to convert `0.90 / 0.30 bps` from `[ASSUMPTION]` to `[MEASURED]` in `knowledge/measured.md`.

---

### Strategy 3: Ethereum Structural Yield (`strUSD` 7d Silo Cooldown + Clean Pendle PT ↔ Morpho Blue Carry)
- **Module Path:** `crates/defi-strategies/src/erc4626_yield_arb.rs` (+ `crates/defi-evm/src/protocols/erc4626_pendle.rs`, `config/defi_erc4626_yield.example.yaml`, `crates/defi-strategies/tests/erc4626_yield_replay.rs`)
- **Chain, Verified Contracts & ABI Signatures (`[MEASURED]`):**
  - **Chain:** Ethereum Mainnet (`1`).
  - **Leg A — `strUSD` 7-Day Silo Cooldown Rotation (Hard-Capped `≤$20k`):**
    - `strUSD` Proxy: `0x280839980a7ed0d7717f64125fe241012e5f5815` (impl `0x6561272e3ebc9f2e07cdb12b7c474db9132b977a`)
    - `silo`: `0xf7c0d8853e69dcd37ee7599c6280d2632f3360b4`
    - `trUSD`: `0xd0580192e98ea6ceb9c7b6191ed2e27560911697` (18 dec), `USDC`: `0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48` (6 dec)
    - Verified Selectors: `cooldownShares(uint256)` (`0x9343d9e1`), `unstake(address)` (`0xf2888dbb`), `cooldowns(address)` (`0x01320fe2`), `cooldownDuration()` (`0x35269315`), `convertToAssets(uint256)` (`0x07a2d13a`), `previewRedeem(uint256)` (`0x4cdad506`), `totalAssets()` (`0x01e1d114`), `remainingDailyLoss()` (`0x...`), `balanceOf(address)` (`0x70a08231`).
    - **7-Tranche Slot Design:** Uses 7 distinct EOA / minimal proxy slots (Mon–Sun) so calling `cooldownShares()` NEVER resets `cooldownEnd` of an earlier tranche!
  - **Leg B — Clean Pendle v2 PT ↔ Morpho Blue Carry & Auto-Deleverage Monitor (`apyUSD`/`apxUSD`/`USD3` HARD-BLOCKED!):**
    - `MorphoBlue` (Eth): `0xBBBBBbbBBb9cC5e90e3b3Af64bdAF62C37EEFFCb` (`position`, `market`, `supplyCollateral`, `borrow`, `repay`, `withdrawCollateral`).
    - Verified Clean Pendle Markets: `PT-reUSD-20MAY2027` (`0x081e16e607d66c87066ec56aa82dc98844bcb411`, PT `0x5fa2b8e778eefc416811cd13322fac6eb36f29e0`), `PT-fxSAVE-29APR2027` (`0x9df10b8c99dc1a48dd7048a9a524bff9b54a0a30`, PT `0xc1ea9419dd1dab4dd54aa13b13a766e4de22ebc3`), `PT-siUSD-7JAN2027` (`0xd44f2630260ff3805d7cb317d4f6740b0044c408`, PT `0x76543ac61ba84c6feeee76c6a918127bf0ca5fd1`).
    - APIs & RPCs: `https://ethereum-rpc.publicnode.com` + `https://mainnet.gateway.tenderly.co` (reads), `https://rpc.flashbots.net` (**mandatory MEV-protected submission** — zero sandwiching on Curve/Fluid/Pendle swaps!), `https://api-v2.pendle.finance/core/v1/1/markets/active`, `https://api-v2.pendle.finance/core/v2/sdk/1/markets/{mkt}/swap`, KyberSwap aggregator (`excludedSources=erc4626,...`).
- **Live Data Snapshot Format (for Replay & Golden Tests):**
  - Capture JSON/zstd snapshots containing `{ block_number, strusd_convert_to_assets, strusd_preview_redeem, strusd_cooldown_dur_s, strusd_total_assets, silo_trusd_bal, kyber_usdc_to_strusd_out, kyber_trusd_to_usdc_out, pendle_markets: [{ market, pt, expiry_ts, implied_apy_bps, sdk_slippage_bps, underlying_usd_e8, morpho_borrow_apy_bps, morpho_util_bps, morpho_lltv_bps, morpho_avail_usd_e8 }] }`. Include adversarial replay fixtures for: (1) `silo_ratio` spiking to `40%` (must halt), (2) `convertToAssets` dropping `-50 bps` (`reportLoss` event — must halt), (3) `PT-USD3` 7d short-expiry negative net carry (must reject), (4) Morpho utilization breaching `91.5%` kink (must emit deleverage intent), and (5) `apyUSD`/`apxUSD` `$0.89` depeg (must reject).
- **Risk/Profit Guards & Latency Optimizations:**
  - **Credit/Run Circuit Breakers (`strUSD`):** Refuse new cooldown entry if `silo_trusd / strusd_total_assets > 3500 bps` (`35%`), `trUSD_spot < $0.995`, `cooldownDuration() > 604_800`, `previewRedeem < convertToAssets`, or `convertToAssets(t) < convertToAssets(t-1)`.
  - **Decimal & Kink Invariants (`Pendle-Morpho`):** Validate `PT.decimals()` on startup (handles 6-dec `PT-reUSD` vs 18-dec PTs cleanly in `TokenMeta`!); require `days_to_expiry >= 21`, `underlying_peg_deviation_bps <= 50` (auto-blocks `apxUSD`/`sUSDat`!), `net_unlevered_carry_after_annualized_slippage_bps >= 120`, `morpho_util_bps <= 8950` for entry, and emit partial deleverage if `morpho_util_bps >= 9150` or `spot_carry_bps < 30`.
  - **Execution Hygiene:** All Ethereum swaps MUST set `broadcast_mode = MevProtectOnly` (`https://rpc.flashbots.net`), strict `min_out_guard`, and single-block Multicall3 state reads.
- **Live-Readiness Checklist (What Eriks Needs):**
  - 1 main Ethereum EOA + 7 weekday cooldown sub-wallet keys (`DEFI_YIELD_MAIN_KEY`, `DEFI_YIELD_SLOT_0_KEY..SLOT_6_KEY`, or 1 key controlling 7 minimal EIP-1167 Silo-claimer proxies) funded with `~$150` ETH gas + `$15k–$50k` USDC/USDT.
  - Standard Ethereum RPC (`DEFI_ETH_HTTP_URLS`) + `https://rpc.flashbots.net` (free, zero API key needed!).

---

### Strategy 4: deBridge DLN EVM Cross-Chain & Cross-Asset Intent Filler
- **Module Path:** `crates/defi-strategies/src/dln_evm_filler.rs` (+ `crates/defi-evm/src/protocols/dln.rs`, `config/defi_dln_evm_filler.example.yaml`, `crates/defi-strategies/tests/dln_evm_filler_replay.rs`)
- **Chains, Verified Contracts & ABI Signatures (`[MEASURED]`):**
  - **Chains (Phase 1 Pure EVM):** Arbitrum (`42161`), Base (`8453`), BSC (`56`), Polygon (`137`), Avalanche (`43114`), HyperEVM (`999`).
  - **Universal Verified Contracts Across All 6 Chains:**
    - `DlnSource`: `0xeF4fB24aD0916217251F553c0596F8Edc630EB66` (event `CreatedOrder(...)`)
    - `DlnDestination`: `0xE7351Fd770A37282b91D153Ee690B63579D6dd7f` (verified impl `0xd9b4f9cacffb59f2b982ad3c45096e3aa4b4020e`, `onlyRole = false`!)
      - `fulfillOrder(Order,uint256,bytes32,bytes,address)` (permissionless fill!)
      - `sendBatchEvmUnlock(bytes32[],uint256,bytes,uint32,uint256)` (up to `50` orders/batch!)
      - `takeOrders(bytes32)` (check fill status before submitting!)
    - `deBridgeGate` (verified `globalFixedNativeFee()`): `0x43de2d77bf8027e25dbd179b491e8d64f38398aa` (Arb/BSC/Poly/Avax/HyperEVM), `0xc1656b63d9eeba6d114f6be19565177893e5bcbf` (Base).
  - **Order Discovery & Hedge Feeds:**
    - Origin `eth_subscribe("logs", DlnSource::CreatedOrder)` via N-way WS racing (`publicnode` + `drpc` + `purroofgroup`) supplemented by `https://stats-api.dln.trade/api/Orders/filteredList` (shadow validation).
    - CEX delta-hedge price/execution feed: `DefiPayload::CexRef` from existing `crates/ingest` (`Binance`/`Bybit`/`Hyperliquid` WS mids for `ETH`, `BNB`, `AVAX`, `HYPE`, `POL`, `WBTC`).
- **Live Data Snapshot Format (for Replay & Golden Tests):**
  - Capture real DLN order stream (`N >= 50` EVM→EVM orders with exact `orderStruct`, `giveOffer`, `takeOffer`, `externalCallState`, `allowedTakerDst`, creation/fulfillment timestamps, synchronized CEX spot mids, and `deBridgeGate` native fees) into `tests/fixtures/dln_evm_orders_snap.json` + synthetic adversarial fixtures: (1) `allowedTakerDst != 0x` (must skip), (2) `externalCallState != NoExtCall` (must skip in Phase 1), (3) dust `< $250` where gas + unlock exceeds profit (must skip), (4) already-filled order (`takeOrders != 0`, must skip), (5) volatile token with stale CEX feed `> 2s` (must halt).
- **Risk/Profit Guards & Latency Optimizations:**
  - **Finality / Reorg Protection:** Require `>= 1` L2 sequencer confirmation on Arb/Base/HyperEVM; for BSC/Polygon, require `>= 3` confirmations on tickets `> $5,000` (eliminates origin-chain reorg losses!).
  - **Strict Permissionless & Asset Whitelist:** Skip any order with `allowedTakerDst != empty`, `externalCall != empty`, or unlisted/fee-on-transfer token (allowlist canonical `USDC`, `USDT`, `USD₮0`, `WETH`/`ETH`, `WBTC`, `HYPE`, `AVAX`, `BNB` per chain only!).
  - **Exact All-In Profit Formula (Integer `UsdE8`):**
    $$\text{net\_profit\_e8} = \text{value}(\text{giveAmount}) - \text{value}(\text{takeAmount}) - \text{dst\_gas} - \text{cex\_hedge\_cost} - \frac{\text{gate\_fix\_fee}}{\text{batch\_target}} - \text{rebalance\_reserve\_bps} \ge \max(\$1.50, 12\text{ bps})$$
  - **Batch Unlock Scheduler & Inventory Bounds:** Accumulate filled `orderId`s per `(srcChain, dstChain)` corridor; fire `sendBatchEvmUnlock` when `batch_len >= 10` OR `locked_capital >= 20%` of corridor budget OR `oldest_unclaimed_age >= 15 min` (bounds capital lockup while cutting unlock fee by 10×!). Auto-emit CEX perp hedge `OrderIntent` immediately on `fulfillOrder` receipt for every non-stablecoin fill.
  - **Latency Pipeline:** N-way WS `logs` + `newHeads` racing (saves `83–440 ms` across Arb/Base/HyperEVM per Squad 6!), pre-approved `DlnDestination` bounded allowances, parallel `eth_call` simulation + multi-RPC tx fanout on destination chain.
- **Live-Readiness Checklist (What Eriks Needs):**
  - 1 dedicated EVM filler EOA (`DEFI_DLN_FILLER_PRIVATE_KEY`) funded with `$15k–$50k` split across Arb/Base/BSC/Poly/HyperEVM (`USDC`/`USDT` + small `ETH`/`HYPE`/`BNB` + gas).
  - 1 CEX hedge account (`Hyperliquid` / `Binance` / `Bybit` API key) with `$5k–$15k` perp margin for instant delta-hedging of `ETH`/`HYPE`/`AVAX`/`BNB` fills and periodic rebalancing.
  - Paid WS/HTTP RPC URLs (`DEFI_{ARB,BASE,BSC,POLY,HYPEREVM}_WS_URLS`) for reliable `CreatedOrder` log subscriptions without free-tier 429 drops.

---

## 5. Wave 2 Verification Scripts & Raw Data Inventory

- **Scripts (`research/defi/scripts/wave2/`):**
  - [`verify_01_hyperevm_monad_liqs.py`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/scripts/wave2/verify_01_hyperevm_monad_liqs.py) — HyperEVM 350k-block HyperLend + Morpho liquidation log & gas audit, contract/selector verification, Monad RPC + Euler v2 verification.
  - [`verify_02_hip3_and_lighter.py`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/scripts/wave2/verify_02_hip3_and_lighter.py) — Hyperliquid `perpDexs`, `userFees`, 4-snapshot live L2 & 24h funding persistence across 10 HIP-3 overlap pairs, plus Lighter 17-market live spread/maker audit.
  - [`verify_03_erc4626_pendle.py`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/scripts/wave2/verify_03_erc4626_pendle.py) — Ethereum `strUSD`/`trUSD` Blockscout source + 50k-block Silo inflow scan + 3-snap live persistence, `apyUSD`/`apxUSD` depeg audit, `osETH` GenesisVault check, Pendle active markets re-check.
  - [`verify_04_debridge_dln.py`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/scripts/wave2/verify_04_debridge_dln.py) & [`verify_04b_dln_deep_catch.py`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/scripts/wave2/verify_04b_dln_deep_catch.py) — 8-chain `DlnDestination` bytecode & Blockscout `onlyRole` verification, quote-API `PreSwap`/`AfterSwap`/`TakerMargin` decomposition, and 100-order realized EVM orderflow audit.
  - [`verify_05_b20_kuru_flare_cow.py`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/scripts/wave2/verify_05_b20_kuru_flare_cow.py) & [`verify_06_final_checks.py`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/scripts/wave2/verify_06_final_checks.py) — Base B20 `NVDAc` live `eth_call` transfer simulations, Monad Kuru `getMarketParams()`, Across MegaETH live `exclusiveRelayer` check, `strUSD` governance views, `deBridgeGate` fees, `ClaimedUnlock` latencies, and Morpho Blue addresses.
- **Raw Data Artifacts (`research/defi/raw/wave2/`):**
  - [`verify_01_hyperevm_monad_liqs.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/wave2/verify_01_hyperevm_monad_liqs.json)
  - [`verify_02_hip3_and_lighter.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/wave2/verify_02_hip3_and_lighter.json)
  - [`verify_03_erc4626_pendle.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/wave2/verify_03_erc4626_pendle.json)
  - [`verify_04_debridge_dln.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/wave2/verify_04_debridge_dln.json)
  - [`verify_04b_dln_deep_catch.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/wave2/verify_04b_dln_deep_catch.json)
  - [`verify_05_b20_kuru_flare_cow.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/wave2/verify_05_b20_kuru_flare_cow.json)
  - [`verify_06_final_checks.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/wave2/verify_06_final_checks.json)
  - [`verify_06b_clean.json`](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/wave2/verify_06b_clean.json)

---

## 6. Post-Review Empirical Corrections (H13 Addendum)

An independent adversarial audit of this report and its underlying raw JSON artifacts surfaced five empirical overstatements (**Finding H13**) that must be read alongside Sections 1–3 before allocating real capital:

| Area | Earlier Wave 2 Framing | Exact Verified Raw-Data Reality (`[MEASURED]` from raw JSON) | Impact on Sizing / Live Gates |
|---|---|---|---|
| **HyperEVM Morpho competition** | Described as low/mild competition (`2` bots on `kHYPE/USD₮0`; `7` HyperLend executors in 4d) | [`research/defi/raw/squad2/morpho_liquidation_forensics.json`](raw/squad2/morpho_liquidation_forensics.json) (`HyperEVM (999)`, 60d window): **`126` liquidations `>= $500`**, **`36` unique liquidator bots**, top-1 share **`11.1%`** (`0.111`), top-3 share **`25.4%`** (`0.254`), **`HHI = 0.049`** (`$530,567` 60d estimated bonus). That is a fragmented, competitive field comparable to Base (`53` bots, `HHI = 0.068`). The "2 bots" figure only applied to the single `kHYPE/USD₮0` market. | Do **not** assume easy 5–15% market share unchallenged; validate win-rate in 14d shadow mode before sizing gas spend. |
| **Monad lending opportunity & Euler data** | Paired Monad (`Morpho + Euler v2`) as a meaningful second chain | [`morpho_liquidation_forensics.json`](raw/squad2/morpho_liquidation_forensics.json) (`Monad (143)`, 60d): only **`15` liquidations `>= $500`**, **`$2,824.15`** total 60d Morpho bonus shared across **`12` bots** (`HHI = 0.102`). Furthermore, [`verify_01_hyperevm_monad_liqs.json`](raw/wave2/verify_01_hyperevm_monad_liqs.json) recorded **zero Euler v2 liquidation logs** because every `eth_getLogs` chunk (`10,000`, `2,000`, `1,000`, `500` blocks) failed with `RPC error {'code': -32602, 'message': 'block range too large'}`. | Treat Monad as **unproven/speculative**; `allow_unverified_euler` stays **`false`** until forked-chain testing and incremental live shadow telemetry prove real volume. |
| **Liquidator `$3k–$25k/mo` return estimate** | Presented in Section 3 as an `[ESTIMATE]` derived from `[MEASURED]` inputs | Depends on a **`~$500k/mo`** HyperEVM+Monad gross liquidation pool figure that Squad 2 explicitly tagged **`[ASSUMPTION]`** (60d HyperEVM Morpho estimated bonus was `$530.6k` = `~$265k/mo`, and Monad Morpho added only `~$1.4k/mo`). | Re-classify the `$500k/mo` combined pool and `$3k–$25k/mo` net profit range as **`[ASSUMPTION]`**, not a measured projection. |
| **deBridge DLN cross-asset margins (`+40.0` to `+55.7 bps`)** | Cited as realized on-chain taker margins for `HyperEVM:USDC -> Base:ETH` (`+55.7`, `+40.0 bps`) and `Robinhood:USDG -> Base:ETH` (`+48.0 bps`) | In [`verify_04b_dln_deep_catch.json`](raw/wave2/verify_04b_dln_deep_catch.json), every cross-asset row (`0x1f8bfb57...`, `0x97fa7ae1...`, etc.) has **`same_unit_margin_bps: null`**. The bps figures in Section 2.4 depended on a spot ETH price (`$1,447.13`) that was **not recorded inside the raw JSON order rows**, so execution-time ETH slippage/spread error could swing realized margins materially. | Validate real cross-asset DLN margins in live `mm defi shadow` with synchronized live CEX prices + non-zero `unlock_execution_fee_wei` before live funding. |
| **Hyperliquid HIP-3 `growthMode` fees (`0.90 / 0.30 bps`)** | Used throughout return models and initial example config (`330 ppm` threshold was even below `360 ppm` round-trip fees before Wave 4B fix) | Measured Tier-0 `userFees` in [`verify_02_hip3_and_lighter.json`](raw/wave2/verify_02_hip3_and_lighter.json) are **`4.5 bps` taker / `1.5 bps` maker** (`0.00045` / `0.00015`). The `0.90 / 0.30 bps` `growthMode` rate remains an **unverified `[ASSUMPTION]`** until confirmed by an actual live fill. (Wave 4B also tightened `hip3_cross_dex` entry thresholds to `580 ppm` gross taker-taker / `520 ppm` gross maker-taker so strategy math strictly covers full round-trip fees.) | Mandatory **`$10` live test fill** gate (see [`docs/defi_runbook.md`](../../docs/defi_runbook.md)) before scaling capital. |

