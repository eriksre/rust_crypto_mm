# Squad 3 Recon Report: Structural, Yield-Curve & Contract-Math Arbitrage

**Squad:** `squad3-contract-math-yield`  
**Git SHA:** `316b49c`  
**Collection Window (UTC):** `2026-12-09T11:09:43Z` – `2026-12-09T11:29:54Z`  
**Scope:** Read-only public APIs and public EVM RPCs only (zero keys, zero order entry, zero spend).

---

## Executive Summary

We empirically tested three non-latency-war DeFi arbitrage domains across **Ethereum, HyperEVM/HyperCore, Monad, Base, Arbitrum, Sonic, BNB, X Layer, and Plasma**:

1. **HyperEVM AMM ↔ HyperCore Spot/Perp Cross-Layer Arb → `REFUTED` (Shark Tank).** Across `N = 209` synchronized pool-snapshots (`35` verified on-chain HyperEVM pools × `6` snapshots spaced 20s apart, blocks `53,433,605`–`53,433,707`), **`0 / 209`** were profitable net of taker fees (`[MEASURED]`). HyperEVM's native `L1Read` BBO precompile (`0x080e`), `CoreWriter` (`0x3333...3333`), 1-second blocks, and `$0.0015` gas allow zero-fee/VIP HyperCore bots to pin even `$75k` niche HIP-1 pools right inside `[AMM_fee + 0..4 bps]`.
2. **Primary ERC-4626 / LST Rate vs Secondary DEX Spot → `2 REAL UNCOMPETITIVE POCKETS + 1 CONDITIONAL POCKET + 3 MAJOR TRAPS CAUGHT`.**
   - **Traps caught on-chain (`REFUTED`):** Rocket Pool `rETH` (`+259 bps` discount, but `0.0000 ETH` in `rETH` & `RocketDepositPool`), 3Jane `USD3` (`+84 bps` discount, `$114M` TVL, `0 bps` fee, but **`availableWithdrawLimit = $6.12`**), and Puffer `pufETH` (`+9.8 bps` discount vs **`100.0 bps` explicit `previewRedeem` exit fee**).
   - **Real Pockets (`[MEASURED]`, 4/4 snapshots persisted over 60s with zero decay):**
     - **`strUSD` (`StakedTrUSD`, `$54.9M` TVL):** Permissionless `7.00`-day Silo cooldown, `0.0 bps` redeem fee, **`+42.53 bps` gross USDC-to-USDC** at `$25k` (`+37.71 bps` at `$50k`) → **`+33.78 bps` net excess per 7d cycle (`+17.6%` net excess APR / `+22.1%` total USDC APR)** after 4.5% carry & `$0.30` gas.
     - **`apyUSD` (`ApyUSD`, `$125.1M` TVL) hedged with Morpho `apxUSD` debt:** `20.00`-day `UnlockToken` delay (only `188 apxUSD` queued globally!), `10.0 bps` explicit `unlockingFee`, **`+173.96 bps` gross** at `$25k` (`+164.92 bps` at `$100k`) → **`+120.0 bps` net per 20d cycle (`+21.9%` net APR)** delta-neutral to `apxUSD`'s 11% USD depeg (subject to Apyx contract/pause risk).
     - **`osETH` (StakeWise V3, conditional):** **`+46.42 bps` deep to `$100k`** (`+46.21 bps` at `$100k`) on Fluid DEX; requires fork verification of StakeWise Vault `redeemOsToken` exit-queue wait time before sizing.
3. **Pendle v2 PT/YT ↔ Morpho Blue & Cross-Chain Yield Curves → `1 REAL STRUCTURAL CARRY POCKET + SHORT-EXPIRY/KINK TRAPS CAUGHT`.** Across all `90` active Pendle PTs (13 chains) joined to all `54` Morpho Blue PT-collateral markets, clean mid-dated Ethereum loops (`PT-reUSD-20MAY2027/USDT`, `PT-fxSAVE-29APR2027/USDC`, `PT-siUSD-7JAN2027/USDC`) deliver **`+131` to `+370 bps` net unlevered carry (`+12.7%` to `+26.5%` net ROE)** after measured Pendle v2 SDK swap slippage, persisting `3/3` snapshots (`60s` + `7d` rolling), while short-dated `PT-USD3-17DEC2026` (`7.5d`) flips to **`-692 bps` net** once annualized entry slippage is priced.

---

## 1. Method & Provenance

### Endpoints, Chains, and Sample Sizes (`[MEASURED]`)

| Pillar | Endpoints / Public RPCs Queried | Scope & Sample Size (`N`) | UTC Window | Raw Artifact |
|---|---|---|---|---|
| **Connectivity Probe** | Hyperliquid Info API, HyperEVM RPC, GeckoTerminal, DexScreener, Pendle v2, Morpho GraphQL, DeFiLlama, PublicNode ETH/Arb/Base, Sonic RPC, KyberSwap | 10 APIs / 5 RPCs verified | `2026-12-09T11:10:03Z` | `probe_endpoints.py` (stdout) |
| **Pillar 1: HyperEVM ↔ HyperCore** | `POST https://api.hyperliquid.xyz/info` (`spotMetaAndAssetCtxs`, `metaAndAssetCtxs`, `l2Book`), `POST https://rpc.hyperliquid.xyz/evm` (`eth_call` `slot0`/`globalState`/`getReserves`/`fee`/`liquidity`, `L1Read` `0x080e`, `eth_gasPrice`), GeckoTerminal, DexScreener | `361` HL spot markets (`39` EVM-linked >`$5k` vol); **`35` verified on-chain HyperEVM pools × `6` snapshots (20s spacing, 100s / 102 blocks) = `N = 209` pool-snapshots** | `2026-12-09T11:12:41Z` – `11:14:21Z` | [`hyperevm_discovery.json`](raw/squad3/hyperevm_discovery.json), [`hyperevm_arb_snapshots.json`](raw/squad3/hyperevm_arb_snapshots.json) |
| **Pillar 2: Pendle v2 ↔ Morpho / Aave** | `GET https://api-v2.pendle.finance/core/v1/chains`, `/core/v1/{cid}/markets`, `/core/v2/sdk/{cid}/markets/{mkt}/swap`; `POST https://blue-api.morpho.org/graphql`; `GET https://yields.llama.fi/pools`; `POST https://ethereum-rpc.publicnode.com` (`IOracle.price()`) | `13` Pendle chains (`90` active PTs, `74` ≥`$25k` liq); `750` listed Morpho markets + exhaustive `collateralAssetAddress_in` query (`54` PT-collateral markets); `14,949` DeFiLlama pools; **`10` deep-dived ETH loops with SDK quotes + `3` snapshots spaced 30s (`60s`)** | `2026-12-09T11:14:50Z` – `11:21:12Z` | [`pendle_morpho_scan.json`](raw/squad3/pendle_morpho_scan.json), [`pendle_deep_dive.json`](raw/squad3/pendle_deep_dive.json) |
| **Pillar 3: LST / ERC-4626 Primary vs DEX** | PublicNode ETH/Base/Arb RPCs, HyperEVM RPC, Sonic RPC, KyberSwap Aggregator (`excludedSources=erc4626,maple-syrup,...`), Blockscout v2 ETH ABI/Source API | `28` ERC-4626/LST assets probed (`24` verified on-chain rates + `4` HyperEVM Pendle SYs); **`10` ETH assets + HyperEVM `kHYPE` × `4` snapshots spaced 20s (`60s`)**; `$5k/$25k/$50k/$100k` depth curves & verified Solidity source audits on `6` finalists | `2026-12-09T11:16:20Z` – `11:29:54Z` | [`erc4626_lst_scan.json`](raw/squad3/erc4626_lst_scan.json), [`tier2_erc4626_lst_persistence.json`](raw/squad3/tier2_erc4626_lst_persistence.json), [`deep_dive_pockets.json`](raw/squad3/deep_dive_pockets.json), [`proxy_impl_audit.json`](raw/squad3/proxy_impl_audit.json), [`contract_math_audit.json`](raw/squad3/contract_math_audit.json) |

### Explicit Endpoint Failures & Data Gaps Recorded
- **GeckoTerminal pagination (`hyperevm`):** Pages 1–3 succeeded (`60` pools); pages 4–5 returned `HTTP 429 Too Many Requests` (`[MEASURED]`). Covered long-tail HIP-1 pools via DexScreener `/tokens/v1/hyperevm/` batch lookup instead.
- **Sonic RPC (`https://rpc.soniclabs.com`):** `eth_blockNumber` succeeded (`0x4ff7b8a`), but `eth_call` to `stS` (`0xe5da...955b`) and `wOS` (`0x9f0d...0838`) returned empty `0x` for ERC-4626 `decimals()`/`convertToAssets()`, while `wstkscUSD` (`0x9fb7...4206`) succeeded (`rate = 1.026856`, `-0.01 bps` spread). DexScreener also showed `0` Sonic pools ≥`$25k` for `stS`/`wOS` during this probe. Sonic LSTs remain an unmeasured gap if contract addresses migrated.
- **KyberSwap Aggregator wrapper routing:** Without `excludedSources`, KyberSwap routes `underlying -> vault` directly through `erc4626` / `maple-syrup` (`0.00 bps`), masking true secondary DEX pricing (`[MEASURED]`). All Pillar 3b/Step 5 numbers explicitly exclude primary wrappers (`excludedSources=erc4626,maple-syrup,sky-psm,maker-psm,lido,ethena,etherfi,rocketpool,frax,origin`) and log exact DEX venues (`curve-stable-ng`, `fluid-dex-t1`, `uniswap-v4`, `pancake-v3`, `ekubo-v3`).
- **`reUSDe` (`0xddc0...ccc5a`):** Not an ERC-4626 vault (`ShareToken` proxy, `convertToAssets` and `previewRedeem` revert). Its `+400 bps` apparent spread vs Pendle `SY-reUSDe` (`1.457047`) plus `-511.8 bps` Pendle `PT+YT` parity deviation reflects illiquid/asymmetric primary redemption and cannot be treated as a verified ERC-4626 arb without off-chain/custom redemption audit.
- **HyperCore Fee Tiers:** Base tier-0 HyperCore spot taker (`7.0 bps/leg`) and maker (`4.0 bps/leg`) fees are tagged `[ASSUMPTION]` pending verification on an authenticated live account fill.

---

## 2. Shark Tanks & Contract-Math Traps Ruled Out (`REFUTED` / Avoid)

### 2.1 HyperEVM AMM ↔ HyperCore Spot/Perp Cross-Layer Arbitrage — `REFUTED` (Shark Tank)
- **Measured Evidence (`[MEASURED]`, `N = 209` pool-snapshots, `2026-12-09T11:12:41Z`–`11:14:21Z`, blocks `53,433,605`–`53,433,707`):**
  - HyperEVM `L1Read` BBO precompile (`0x000000000000000000000000000000000000080e`) matches HyperCore REST `l2Book` within **`0.0` to `3.7 bps`** (exact `0.00 bps` on `KHYPE`, `PURR`, `USDT0`, `KNTQ`, `DRV`, `XAUT0` in most blocks). `CoreWriter` (`0x3333333333333333333333333333333333333333`) is deployed (`545` bytes bytecode). HyperEVM gas measured `0.100–0.108 gwei` = **`$0.0015` per 250k-gas swap**.
  - **Result: `0 / 209` pool-snapshots were positive net of taker fees across all 35 pools** (Project-X, Nest Algebra, Ramses V3, KittenSwap Algebra, HyperSwap V3; TVL `$75k`–`$14.0M`).

| HyperEVM Pool (`dex`) | Pair | TVL ($) | On-Chain AMM Fee (bps) | HL Route (Legs) | Mean Gross (bps) | HL Taker Fee `[ASSUMPTION]` | Mean Net Taker TOB (bps) | Mean Net $5k (bps) | Pos Taker Snaps | 6-Snap Net Taker Series (20s spacing) |
|---|---|---:|---:|---|---:|---:|---:|---:|---:|---|
| `project-x` | `HYPE/USDC` | $14.03M | `5.00` | `direct:@107` (1) | `+7.0` | `7.0` | **`-5.0`** | `-5.2` | `0/6` | `[-5.5, -3.3, -3.6, -5.1, -4.7, -7.6]` |
| `project-x` | `USOL/HYPE` | $379k | `30.00` | `2leg:@156/@107` (2) | `+38.4` | `14.0` | **`-5.6`** | `-7.4` | `0/6` | `[-10.9, -7.8, -1.0, -3.9, -6.7, -3.3]` |
| `kittenswap-algebra` | `HYPE/USDC` | $1.06M | `5.00` | `direct:@107` (1) | `+5.6` | `7.0` | **`-6.4`** | `-6.6` | `0/6` | `[-10.5, -5.7, -0.1, -6.8, -8.6, -6.6]` |
| `nest` | `USDC/USDT0` | $336k | `0.20` | `inv:@166` (1) | `+0.6` | `7.0` | **`-6.6`** | `-6.6` | `0/6` | `[-6.6, -6.6, -6.6, -6.6, -6.6, -6.6]` |
| `nest` | `UBTC/USDC` | $166k | `15.51` | `direct:@142` (1) | `+10.3` | `7.0` | **`-12.2`** | `-12.4` | `0/6` | `[-13.5, -12.8, -9.9, -12.9, -13.1, -11.0]` |
| `nest` | `KNTQ/USDC` | $89k | `26.90` | `direct:@334` (1) | `+20.3` | `7.0` | **`-13.6`** | `-20.1` | `0/6` | `[-15.1, -12.8, -13.1, -14.2, -13.3, -13.1]` |
| `nest` | `DRV/USDC` | $393k | `45.00` | `direct:@700` (1) | `+35.2` | `7.0` | **`-16.8`** | `-28.7` | `0/6` | `[-8.1, -17.5, -10.1, -15.6, -27.6, -22.1]` |
| `nest` | `HYPE/TREAD` | $75k | `100.00` | `2leg:@107/@719` (2) | `+93.1` | `14.0` | **`-20.9`** | `-107.0` | `0/6` | `[-25.1, -20.2, -14.6, -21.3, -23.1, -21.2]` |
| `ramses-v3` | `PURR/USDC` | $83k | `23.00` | `direct:PURR/USDC` (1) | `+5.6` | `7.0` | **`-23.7`** | `-67.9` | `0/6` | `[-27.7, -27.4, -26.4, -20.3, -20.3, -20.3]` |

- **Why It's a Shark Tank:** Notice `project-x HYPE/USDC` (`meanGross = +7.0 bps` vs `5.0 bps` AMM fee) and `nest HYPE/TREAD` (`meanGross = +93.1 bps` vs `100.0 bps` dynamic AMM fee). VIP/zero-fee HyperCore market makers using `CoreWriter` + co-located HyperEVM nodes already pin EVERY pool — including `$75k` tail HIP-1 tokens — to within `0–4 bps` of marginal AMM fee. Paying base-tier 7 bps spot taker (or even 4 bps maker: only `project-x USOL/HYPE` reached `+0.4 bps` mean net maker in `3/6` snaps) is structurally unprofitable. *(Note: `HYPE/USDT0` showed `-740 bps` against direct `@207` only because `@207` has an empty/15%-wide spot book; 2-leg `HYPE/USDC + USDT0/USDC` is likewise pinned.)*

### 2.2 Contract-Math & Liquidity-Lock Traps Caught On-Chain (`REFUTED`)

| Asset / Market | Chain | Headline Gross Spread `[MEASURED]` | Exact Trap Found On-Chain `[MEASURED]` | True Net Spread | Verdict |
|---|---|---:|---|---:|---|
| **Rocket Pool `rETH`** (`0xae78...6393`) | Ethereum | **`+259.25 bps`** (`$25k` Fluid+Curve; 4/4 snaps) | `eth_getBalance(rETH) = 0.0000 ETH` and `eth_getBalance(RocketDepositPool) = 0.0000 ETH`. Direct `rETH.burn()` reverts; backrunning deposit-pool ETH inflows is a mempool MEV race. | **Uncapturable** | `REFUTED` (Liquidity-Lock Trap) |
| **3Jane `USD3`** (`0x056b...5ecc`) | Ethereum | **`+95.47 bps`** (`$5k`) / **`+84.17 bps`** (`$25k`, 4/4 snaps) | `totalAssets = $114.03M`, `convertToAssets == previewRedeem = 1.195024` (`0 bps` fee), **BUT** `idle_USDC = $0.00`, `maxOnCredit = 10000` (100%), and **`availableWithdrawLimit = $6.12`**. Verified source (`0xd1f1...3893`) halts withdrawals under loss-waterfall / full credit utilization. | **Uncapturable** (`$6.12` cap) | `REFUTED` (Credit-Lock Trap) |
| **Puffer `pufETH`** (`0xd9a4...6a72`) | Ethereum | **`+9.81 bps`** (`$25k`, 4/4 snaps) | `convertToAssets = 1.089111` vs **`previewRedeem = 1.078220`** → explicit **`100.0 bps` (`1.00%`) exit fee**. | **`-90.2 bps`** | `REFUTED` (Hidden Exit Fee) |
| **Major LSTs & 0-Cooldown Stables** (`wstETH`, `weETH`, `sUSDe`, `syrupUSDC`, `syrupUSDT`, HyperEVM `kHYPE`) | ETH / HyperEVM | `sUSDe`: `-0.92b`; `syrupUSDC`: `-0.08b`; `syrupUSDT`: `+0.19b`; `wstETH`: `+8.47b`; `weETH`: `+9.58b`; `kHYPE`: `+4.49–5.21b` | `sUSDe.cooldownDuration() = 0s`; `kHYPE` `StakingManager` (`0x393D...2109`) verified `unstakeFeeRate() = 0`, `withdrawalDelay() = 604,800s` (`7.00d`) → `7d` HYPE staking carry (`~4.3 bps`) + `1 bps` AMM fee = `~0 bps` net. `wstETH`/`weETH` discounts match 3–14d ETH withdrawal-queue carry. | **`-1` to `+3 bps`** | `REFUTED` (Efficient Equilibrium) |
| **`PT-USD3-17DEC2026 / USDC`** (`7.5d` exp) | Ethereum | **`+186 bps`** headline 7d carry (`15.37%` vs `13.51%`) | Pendle v2 SDK swap quote measures `18.11 bps` (`$10k`) / `36.95 bps` (`$50k`) entry impact → annualized over `7.5d` = **`-881 bps/yr`** drag! Also `PT-USD3` uses 6 decimals (`oraclePx` scale quirk). | **`-691.7 bps`** (`-18.0%` ROE) | `REFUTED` (Short-Expiry Drag Trap) |
| **`PT-trUSD-25FEB2027 / USDC`** & **`PT-sUSDat / USDC`** | Ethereum | `+180b` 7d (`trUSD`), `+533b` (`sUSDat`) | `PT-trUSD` Morpho util hit **`92.6%`** (above 90% AdaptiveCurveIRM kink) → spot borrow jumped to `13.20%`, turning spot carry to **`-183 bps`** (`3/3` snaps). `sUSDat` trades at **`$0.9527`** (`-4.7%` depeg vs USDC) and `-977 bps` Pendle `PT+YT` parity → USD credit/depeg trap if borrowing USDC! | **`-183 bps`** (`trUSD` spot) / **Depeg Risk** (`sUSDat`) | `REFUTED` (Kink & Depeg Traps) |

---

## 3. Top Candidate Uncompetitive Pockets

### Pocket 1 (Highest Conviction): `strUSD` (`StakedTrUSD`) 7-Day ERC-4626 Silo Cooldown Arbitrage

- **Chain & Contracts (`[MEASURED]` on-chain):**
  - Chain: Ethereum Mainnet (Chain ID `1`)
  - Vault Proxy (`strUSD`): `0x280839980a7ed0d7717f64125fe241012e5f5815` (`TVL = $54.92M`)
  - Verified Implementation (`StakedTrUSD`): `0x6561272e3ebc9f2e07cdb12b7c474db9132b977a`
  - Underlying Asset (`trUSD`): `0xd0580192e98ea6ceb9c7b6191ed2e27560911697`
  - Primary Secondary Venues: Curve Stable-NG (`trUSD/strUSD`) + Fluid DEX T1 (`USDC/trUSD`)
- **Economic Mechanism & Step-by-Step Execution Flow:**
  - `strUSD` is an Ethena-style ERC-4626 staking vault for `trUSD` (currently earning `~11.2%` APY via Pendle `underlyingApy`, `[MEASURED]`) with a mandatory **`7.00`-day (`604,800s`) unstaking Silo cooldown** (`cooldownDuration()` verified on-chain) and **`0.0 bps` redemption fee** (`convertToAssets(1e18) == previewRedeem(1e18) == 1.04622971 trUSD/strUSD`, `[MEASURED]`).
  - Impatient yield/points exiters dump `strUSD` into Curve Stable-NG rather than waiting 7 days, pushing secondary `strUSD` **`33`–`49 bps` below NAV**.
  - **Flow (Capital-bearing, non-atomic, 7-day staggered rolling tranches):**
    1. Swap `USDC -> strUSD` via Fluid DEX + Curve Stable-NG (`0.05–0.14` USD gas at current mainnet gwei).
    2. Immediately call permissionless `strUSD.cooldownShares(shares)` (`0x6561...b977a`), locking exact `assets = previewRedeem(shares)` of `trUSD` into the vault Silo for `604,800s` (no yield accrued during cooldown; rate locked at entry).
    3. At `t + 7.00 days`, call `strUSD.unstake(receiver)` to receive exact `trUSD`.
    4. Either roll `trUSD -> strUSD` directly on Curve (`+44.95 bps` @ `$25k` — saves the `trUSD/USDC` leg!) or swap `trUSD -> USDC` via Fluid DEX (`+42.53 bps` full USDC-to-USDC @ `$25k`).
- **`[MEASURED]` Live Evidence, Costs & Persistence (`2026-12-09T11:22:16Z`–`11:29:54Z`):**
  - **Persistence:** `4/4` consecutive snapshots spaced 20s apart (`60s` total): `44.94 -> 44.94 -> 44.94 -> 44.94 bps` (`$25k` `trUSD->strUSD`, **zero decay**).

| Clip Size | `trUSD -> strUSD -> trUSD` Gross (bps) | Full `USDC -> strUSD -> trUSD -> USDC` Gross (bps) | Redeem Fee (bps) | Gas (2 Swaps + Cooldown + Unstake, bps) | 7d Carry @ 4.5% APY `[ASSUMPTION]` (bps) | **Net Excess / 7d Cycle (bps)** | **Net Excess APR (Total USDC APR)** |
|---:|---:|---:|---:|---:|---:|---:|---:|
| **`$10k`** | `+47.86` | `+45.69` (`$10,045.69` out) | `0.00` | `0.30` (`~$0.30`) | `8.63` | **`+36.76`** | **`+19.2%`** (`+23.7%`) |
| **`$25k`** | `+44.95` | `+42.53` (`$25,106.33` out) | `0.00` | `0.12` (`~$0.30`) | `8.63` | **`+33.78`** | **`+17.6%`** (`+22.1%`) |
| **`$50k`** | `+40.53` | `+37.71` (`$50,188.55` out) | `0.00` | `0.06` (`~$0.30`) | `8.63` | **`+29.02`** | **`+15.1%`** (`+19.6%`) |
| **`$100k`** | `+32.95` | `+18.51` (`$100,185.08` out) | `0.00` | `0.04` (`~$0.40`) | `8.63` | **`+9.84`** | **`+5.1%`** (`+9.6%`) |

- **Why Sharks Skip It & Capacity Ceiling:** Not flash-loanable (7-day Silo balance-sheet tie-up), Curve pool depth compresses sharply past `$50k` per clip (`$100k` drops to `+18.5 bps`). Running `7` staggered daily tranches of `$25k–$50k` (`$175k–$350k` deployed capital) yields roughly **`$2.5k–$5.0k/mo` net excess (`$30k–$60k/yr` above risk-free)** — too small and balance-sheet-heavy for Wintermute/HRT.
- **Failure Modes, Traps Checked & Unknowns:**
  - *Checked:* Verified Solidity source of `cooldownShares()` and `unstake()` — 100% permissionless (no whitelist/KYC; only standard `FULL_RESTRICTED_STAKER_ROLE` sanctions check), `0 bps` exit fee, `trUSD` trading at `$0.9985` vs USDC (`[MEASURED]`).
  - *Risks/Unknowns:* (1) `trUSD` issuer/backing solvency during the 7-day lock (must audit `trUSD` collateral composition & `MAX_DAILY_LOSS_BPS` / `redistributeLockedAmount` admin powers before sizing); (2) `trUSD/USDC` peg widening during the 7 days (mitigated by holding `trUSD` or hedging); (3) **Crucial:** `StakedTrUSD` stores ONE `cooldowns[msg.sender]` slot per address — calling `cooldownShares()` again resets `cooldownEnd` for ALL queued funds! **Must use 7 separate sub-wallets / minimal clone proxies (one per weekday tranche)** so daily cycles never reset each other!
- **Accounts / Infra Eriks Needs:** Ethereum EOA + 7 lightweight cooldown proxy/EOA addresses, USDC capital (`$25k–$250k`), private/standard Ethereum RPC (Alchemy/Infura/QuickNode) + Flashbots Protect RPC to prevent sandwiching on Curve/Fluid swaps.

---

### Pocket 2 (Highest Spread / Delta-Neutral): `apyUSD` 20-Day `UnlockToken` Arbitrage Hedged with Morpho `apxUSD` Debt

- **Chain & Contracts (`[MEASURED]` on-chain):**
  - Chain: Ethereum Mainnet (Chain ID `1`)
  - Vault Proxy (`apyUSD`): `0x38eeb52f0771140d10c4e9a9a72349a329fe8a6a` (Impl `0xfd616567ecc1607f61073951a1e822f7315bb112`, `TVL = 125.13M apxUSD`)
  - Unlock Queue (`UnlockToken`): `0x93775e2dfa4e716c361a1f53f212c7ae031bf4e6` (`totalSupply = 188.02 apxUSD`!)
  - Underlying Asset (`apxUSD`): `0x98a878b1cd98131b271883b390f68d2c90674665` (currently trading at `$0.8903` vs USDC — an **11.0% USD depeg**, `[MEASURED]`)
  - Morpho `apxUSD` Borrow Markets: `PT-apxUSD-11FEB2027/apxUSD` (`avail = $282,826`, `borrowNow = 8.00%`, `7d = 8.16%`) & `PT-apyUSD-11FEB2027/apxUSD` (`avail = $202,799`, `borrowNow = 7.67%`, `7d = 7.87%`)
  - Secondary DEXes: PancakeSwap V3, Curve Stable-NG, Uniswap V4 (`apxUSD/apyUSD`)
- **Economic Mechanism & Step-by-Step Execution Flow:**
  - `apyUSD` trades at a **`165`–`179 bps` discount** to `convertToAssets(1e18) = 1.47168577 apxUSD/apyUSD` across `$5k`–`$100k` (`[MEASURED]`).
  - On-chain views confirm `ApyUSD.paused() = 0`, `UnlockToken.paused() = 0`, `ApyUSD.unlockingFee() = 1e15` (**`10.0 bps`**), and `UnlockToken.unlockingDelay() = 1,728,000s` (**exact `20.00` days**). Crucially, `UnlockToken.totalSupply() = 188.02 apxUSD` — almost **zero market participants** are running this redemption arb!
  - **Why Borrow `apxUSD` Instead of Buying Spot:** Because `apxUSD` is depegged at `$0.8903` vs USDC (`[MEASURED]`), holding unhedged `apxUSD` exposes you to USD depeg risk. Borrowing `apxUSD` on Morpho Blue (or pairing with a `PT-apyUSD/apxUSD` collateralized position) makes the **`apxUSD -> apyUSD -> UnlockToken -> apxUSD`** loop **100% delta-neutral to `apxUSD/USD` price moves**!
  - **Flow:**
    1. Borrow `apxUSD` on Morpho Blue (`~7.7%–8.0%` APY; or fund from an existing `apxUSD` short/borrow line).
    2. Swap `apxUSD -> apyUSD` via PancakeV3 / Curve Stable-NG / Uniswap V4 (`+173.96 bps` gross @ `$25k`, `+164.92 bps` @ `$100k`).
    3. Redeem `apyUSD` via `redeemForReceipt()` / `UnlockToken.requestRedeem()` → locks for `20.00` days paying `10.0 bps` `unlockingFee` (`previewRedeem = 1.47021556 apxUSD/apyUSD`).
    4. At `t + 20.00 days`, claim exact `apxUSD` from `UnlockToken` and repay Morpho `apxUSD` debt.
- **`[MEASURED]` Live Evidence, Costs & Persistence (`2026-12-09T11:22:16Z`–`11:29:54Z`):**
  - **Persistence:** `4/4` snapshots (`60s`): `173.99 -> 173.99 -> 173.99 -> 173.99 bps` (`$25k`, **zero decay**).

| Clip Size | Gross DEX Discount (bps) | Explicit `unlockingFee` (bps) | 20d `apxUSD` Borrow @ 8.0% APY (bps) | Gas (bps) | **Net Profit / 20d Cycle (bps)** | **Annualized Net APR (`18.25` cycles/yr)** |
|---:|---:|---:|---:|---:|---:|---:|
| **`$5k`** | `+178.57` | `-10.00` | `-43.84` | `-0.60` | **`+124.13`** | **`+22.7%`** |
| **`$25k`** | `+173.96` | `-10.00` | `-43.84` | `-0.12` | **`+120.00`** | **`+21.9%`** |
| **`$50k`** | `+170.39` | `-10.00` | `-43.84` | `-0.06` | **`+116.49`** | **`+21.3%`** |
| **`$100k`** | `+164.92` | `-10.00` | `-43.84` | `-0.03` | **`+111.05`** | **`+20.3%`** |

- **Capacity Ceiling:** Constrained by DEX depth (`~$100k–$250k` per tranche) and Morpho `apxUSD` borrow liquidity (`$485k` currently available across listed markets) → **`~$2k–$5k/mo` net** (`$100k–$300k` rolling).
- **Failure Modes, Traps Checked & Unknowns (CRITICAL):**
  - *Checked:* Confirmed `paused() = 0`, `unlockingDelay() = 20.00d`, `unlockingFee() = 10.0 bps`, and `supplyCapRemaining = max_uint256`.
  - *High-Priority Risks / Must Fork-Test:* (1) **`ApyUSD` has `denyList()`, `pause()`, and `setUnlockingDelay()` admin controls** — and `apxUSD` is trading at `$0.89` (signaling market stress on Apyx!). If Apyx pauses `UnlockToken` or increases `unlockingDelay` mid-cycle, your `apxUSD` stays locked while Morpho borrow interest accrues; (2) Verify on a mainnet Anvil fork that `redeemForReceipt()` → `UnlockToken.claimableRedeemRequest()` → `redeem()` succeeds end-to-end for a non-whitelisted EOA (note `ApyUSD.maxRedeem() = 0` because instant ERC-4626 `redeem` is disabled in favor of async `redeemForReceipt` / `UnlockToken`!); (3) Morpho `apxUSD` markets are sitting right at **`89.9%–90.0%` utilization** — borrowing `$100k+` pushes utilization above the 90% kink and spikes borrow APY unless sourced carefully.
- **Accounts / Infra Eriks Needs:** Ethereum EOA, collateral (USDC/WETH/PT-apxUSD) for Morpho Blue `apxUSD` borrow, Ethereum RPC + Flashbots Protect.

---

### Pocket 3: Pendle v2 PT ↔ Morpho Blue Clean-Stable & Same-Asset Yield-Curve Carry Loops (+ Cross-Chain Monad Curve)

- **Protocols & Chains (`[MEASURED]`):** Pendle v2 (`api-v2.pendle.finance`) + Morpho Blue (`blue-api.morpho.org`) on **Ethereum (1)** and **Monad (143)**.
- **Economic Mechanism & Execution Flow:**
  - Points/airdrop speculators persistently buy Pendle YTs and dump PTs, driving fixed PT implied yields **`+156` to `+893 bps`** above Morpho Blue's matching variable borrow rates on mid-dated (`28–162d`) markets that are too small (`$42k–$517k` available Morpho borrow liquidity) or too operationally bespoke (roll management + IRM kink monitoring) for tier-1 funds.
  - **Flow (Atomic flash-loan leverage loop via Morpho Bundler / custom router, held to maturity):**
    1. Supply initial equity + flash-loan debt asset (`USDC` / `USDT` / `apxUSD`).
    2. Swap debt asset → `PT` via Pendle v2 Router (verified exact swap slippage via Pendle v2 SDK).
    3. Supply `PT` as collateral to Morpho Blue market, borrow debt asset at conservative LTV (`LLTV - 8%`, e.g., `84%` on `92%` LLTV = `6.1x`), repay flash loan.
    4. Monitor Morpho utilization daily (auto-deleverage if `util > 91.5%` / `borrowApy > impliedApy - 50 bps`).
    5. At Pendle expiry (`00:00 UTC`), atomically redeem `PT -> underlying` at `1:1` (zero AMM exit impact) and close Morpho debt.
- **`[MEASURED]` Live Evidence, Exact Pendle SDK Slippage, Oracles & Persistence (`2026-12-09T11:15:19Z`–`11:21:10Z`):**
  - **Persistence:** `3/3` snapshots spaced 30s (`60s`) showed **exact zero decay** (`PT-apxUSD: +893b`, `PT-apyUSD: +823b`, `PT-reUSD-20MAY: +403b`), AND `7d` rolling Morpho rates closely match spot.

| Pendle PT / Morpho Loan (Market ID prefix) | Days to Exp | Fixed Implied APY | Morpho Borrow Now / 7d (Util) | Gross 7d Spread (bps) | Measured Pendle SDK Impact `$10k` / `$50k` (bps) | **Net Unlevered Carry `$10k` / `$50k` (bps)** | Safe Lev (`LLTV-8%`) → **Net ROE `$10k`** | Morpho Avail Liq / Pendle Liq | Oracle vs Pendle Spot & Underlying Peg Check |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| **`PT-reUSD-20MAY2027 / USDT`** (`0x081e...`) | `161.5d` | `8.07%` | `4.04%` / `4.04%` (`90.0%`) | `+403` | `14.47` / `14.53` | **`+369.9`** / **`+369.8`** | `6.1x` → **`+26.5%`** | `$42k` / `$494k` | Oracle `+13.9b`; `reUSD` `$1.1174` (clean) |
| **`PT-fxSAVE-29APR2027 / USDC`** (`0x...`) | `140.5d` | `6.08%` | `3.40%` / `4.30%` (`88.6%`) | `+178` (`+268` spot) | `9.97` / `12.93` | **`+152.3`** / **`+144.6`** (`+242` spot) | `6.1x` → **`+13.5%`** | `$262k` / `$1.19M` | Oracle `-254b` (conservative); `fxSAVE` `$1.1314` (clean) |
| **`PT-siUSD-7JAN2027 / USDC`** (`0x...`) | `28.5d` | `8.31%` | `6.75%` / `6.75%` (`90.0%`) | `+156` | `1.98` / `2.14` | **`+131.1`** / **`+129.0`** | `4.5x` → **`+12.7%`** | `$517k` / `$17.0M` | Oracle `-54.2b`; `siUSD` `$1.1051` (clean) |
| **`PT-apxUSD-11FEB2027 / apxUSD`** *(same-asset)* | `63.5d` | `16.93%` | `8.00%` / `8.16%` (`89.9%`) | `+877` | `12.54` / `14.28` | **`+804.7`** / **`+794.7`** | `7.4x` → **`+67.8%`** | `$283k` / `$477k` | Oracle `-82.1b`; **`apxUSD` `$0.8903` (11% depeg — equity USD risk!)** |
| **`PT-apyUSD-11FEB2027 / apxUSD`** *(same-asset)* | `63.5d` | `15.90%` | `7.67%` / `7.87%` (`90.0%`) | `+803` | `8.66` / `11.60` | **`+753.5`** / **`+736.6`** | `6.1x` → **`+53.5%`** | `$203k` / `$2.51M` | Oracle `+108.6b`; **`apxUSD` `$0.8903` (same-asset debt, equity USD risk!)** |

- **Bonus Cross-Chain Yield-Curve Finding (`[MEASURED]`):** Identical-expiry Pendle markets on **Monad (chain 143)** trade **`+103` to `+259 bps` wider** than Ethereum (chain 1): `PT-USDat-14JAN2027` (`6.73%` Monad vs `4.76%` ETH = **`+197 bps`**, `$1.25M` liq, `$2.82M` 24h vol), `PT-sUSDat-14JAN2027` (`12.46%` vs `9.87%` = **`+259 bps`**), `PT-srUSDat-14JAN2027` (`12.13%` vs `11.10%` = **`+103 bps`**), `PT-sUSDe` (`4.94%` Monad `$13.0M` liq vs `4.42%` ETH = **`+52 bps`**). Worth pairing with Monad lending markets once Monad borrow rates normalize below PT implied APYs (currently Monad `PT-USDat/USDC` borrow is `7.24%` > `6.73%` PT).
- **Estimated Capacity:** `$300k–$800k` total leveraged notional across the 3 clean Ethereum loops (`$50k–$150k` equity → **`~$1k–$3k/mo` net carry**), plus dynamic rotation as new Pendle maturities launch every 1–3 months.
- **Failure Modes & Unknowns:** (1) **Morpho IRM Kink Risk:** Every listed market sits at `88.6%–90.0%` utilization; pushing utilization `>90%` doubles borrow rates within days (as measured live on `PT-trUSD` at `92.6%` util!). An automated utilization watcher + partial deleverage bot is mandatory; (2) **Linear vs TWAP Oracle Check:** Verify whether `PT-fxSAVE`'s `-254 bps` oracle gap is a fixed linear-discount oracle (immune to spot PT wicks) vs TWAP oracle (liquidation risk on temporary PT dumps); (3) Underlying credit/smart-contract risk (`reUSD`, `fxSAVE`, `siUSD`, `apxUSD`).
- **Accounts / Infra Eriks Needs:** Ethereum EOA + Morpho Bundler/smart account, USDC/USDT capital, Ethereum RPC + Morpho utilization alert/auto-rebalance daemon.

---

### Pocket 4 (Conditional / Needs Fork Verification): StakeWise V3 `osETH` Secondary DEX Discount

- **Chain & Contracts (`[MEASURED]`):**
  - Chain: Ethereum Mainnet (`1`)
  - `osETH` Token: `0xf1c9acdc66974dfb6decb12aa385b9cd01190e38`
  - `OsTokenVaultController`: `0x2a261e60fb14586b474c208b1b7ac6d0f5000306` (`convertToAssets(1e18) = 1.084671 WETH/osETH`, `feePercent = 500` = 5% of staking rewards)
  - StakeWise Genesis Vault: `0xAC0F906E433d58FA868F936E8A43230473652885` (`redeemOsToken` / `enterExitQueue` / `claimExitedAssets`)
  - Secondary Venue: Fluid DEX T1 (`fluid-dex-t1`, ultra-deep `osETH/WETH`)
- **`[MEASURED]` Live Evidence & Persistence (`4/4` snapshots, `60s`, ZERO decay):**
  - `$5k`: **`+46.47 bps`** (`gas $0.06`), `$25k`: **`+46.42 bps`**, `$50k`: **`+46.35 bps`**, **`$100k`: `+46.21 bps`** (`0.26 bps` total price impact across `$100k`!!).
- **Contract-Math Bottleneck Requiring Fork Verification Before Capital Deployment:**
  - Verified source (`OsTokenVaultController.burnShares()`) reverts unless `msg.sender` is a registered StakeWise Vault (`IVaultsRegistry.vaults(msg.sender)`). Redemption must route through a StakeWise Vault (`redeemOsToken()` -> vault shares -> `enterExitQueue()` -> `claimExitedAssets()`).
  - **Economics if exit queue = `14` days `[ASSUMPTION]`:** Gross `+46.21 bps` (`$100k`) minus 14d ETH staking/borrow carry (`300 * 14/365 = 11.51 bps`) minus gas (`0.05 bps`) = **`+34.65 bps` net ETH-on-ETH in 14 days (`+9.0%` net APR on ETH)**!
  - **Kill Condition (Must Verify on Mainnet Fork):** If (a) StakeWise's `redeemOsToken` on Genesis Vault imposes a redemption spread/fee `>20 bps` or requires holding an existing vault stake, OR (b) current StakeWise/Beacon exit queue wait exceeds `~45 days` (`37 bps` carry), then this pocket collapses to `REFUTED` (rational exit-queue discount, like `rETH`).
- **Accounts / Infra Eriks Needs:** Ethereum EOA, WETH capital (or Aave/Morpho WETH borrow at ~2.5% APY), Anvil mainnet fork first to simulate `redeemOsToken` + `enterExitQueue` + `getExitQueueData`.

---

## 4. Prioritized Next Steps for Wave 2 (Fork / Shadow Verification)

1. **Build & Fork-Test Pocket 1 (`strUSD` 7-day Silo Cooldown Bot) FIRST:** Highest cleanliness-to-return ratio (`+17.6%` net excess APR on USDC, zero redemption fee, verified permissionless source, 4/4 snapshot persistence). Simulate `USDC -> strUSD -> cooldownShares -> warp(7d) -> unstake -> USDC` on a mainnet Anvil fork, audit `trUSD` backing/admin roles, and design a 7-tranche multi-proxy wallet scheduler.
2. **Fork-Test Pocket 4 (`osETH` Genesis Vault Redemption) & Pocket 2 (`apyUSD` `UnlockToken` + Morpho `apxUSD` Borrow):** Each takes `<1` hour on an Anvil fork (`vm.warp`) to prove whether `redeemOsToken` / `redeemForReceipt` execute permissionlessly at zero hidden slippage, plus check live StakeWise exit-queue wait days and Apyx solvency/depeg cause.
3. **Build Morpho-Pendle Carry Scanner & Auto-Deleverage Monitor (Pocket 3):** Continuous monitor across all Morpho PT markets (`PT-reUSD`, `PT-fxSAVE`, `PT-siUSD`, plus newly listed maturities and Monad) triggering alerts/rebalances whenever `netCarry > 150 bps` and `util < 89%`.

---

## 5. Raw Data & Script Inventory

### Saved Raw Artifacts (`research/defi/raw/squad3/`)
- [`hyperevm_discovery.json`](raw/squad3/hyperevm_discovery.json) (`62 KB`) — `39` EVM-linked HyperCore spot markets & matched HyperEVM DEX pools.
- [`hyperevm_arb_snapshots.json`](raw/squad3/hyperevm_arb_snapshots.json) (`171 KB`) — `6` synchronized snapshots (`20s` spacing) of `35` on-chain HyperEVM pools vs HyperCore `l2Book` & `L1Read` `0x080e` precompile (`N = 209`).
- [`pendle_morpho_scan.json`](raw/squad3/pendle_morpho_scan.json) (`47 KB`) — All `13` Pendle chains (`74` markets ≥`$25k`), `750` Morpho markets, `14` matched PT-Morpho loops, `PT+YT` parity deviations, DeFiLlama benchmarks.
- [`pendle_deep_dive.json`](raw/squad3/pendle_deep_dive.json) (`29 KB`) — Pendle v2 SDK `$10k/$50k` swap quotes, on-chain Morpho `IOracle.price()`, underlying KyberSwap peg checks, cross-chain Monad vs ETH curves, and `3`-snapshot persistence (`60s`).
- [`erc4626_lst_scan.json`](raw/squad3/erc4626_lst_scan.json) (`13 KB`) — Initial `20` verified ERC-4626/LST assets across ETH/Base/Sonic/HyperEVM.
- [`tier2_erc4626_lst_persistence.json`](raw/squad3/tier2_erc4626_lst_persistence.json) (`29 KB`) — `24` verified Tier-2 ERC-4626/LST assets (DEX-only routes excluding primary wrappers) + `4`-snapshot (`60s`) persistence on top `10` ETH assets + HyperEVM `kHYPE`.
- [`deep_dive_pockets.json`](raw/squad3/deep_dive_pockets.json) (`8.6 KB`) — `$5k/$25k/$50k/$100k` DEX depth curves and `previewRedeem` vs `convertToAssets` fee checks on `USD3`, `strUSD`, `apyUSD`, `reUSDe`, `osETH`, `pufETH`.
- [`proxy_impl_audit.json`](raw/squad3/proxy_impl_audit.json) (`4.4 KB`) — EIP-1967 implementation slots & verified function ABIs.
- [`contract_math_audit.json`](raw/squad3/contract_math_audit.json) (`6.9 KB`) — Full `USDC -> strUSD -> 7d -> trUSD -> USDC` cycles (`$10k–$100k`), `apyUSD` + `UnlockToken` live on-chain views, `USD3` `availableWithdrawLimit` source, and `osETH` `burnShares`/`redeemOsToken` source.

### Collection Scripts (`research/defi/scripts/squad3/`)
- [`probe_endpoints.py`](scripts/squad3/probe_endpoints.py)
- [`discover_hyperevm.py`](scripts/squad3/discover_hyperevm.py)
- [`scan_hyperevm_arb.py`](scripts/squad3/scan_hyperevm_arb.py)
- [`scan_pendle_morpho.py`](scripts/squad3/scan_pendle_morpho.py)
- [`pendle_deep_dive.py`](scripts/squad3/pendle_deep_dive.py)
- [`discover_erc4626_lst.py`](scripts/squad3/discover_erc4626_lst.py)
- [`scan_tier2_erc4626_lst.py`](scripts/squad3/scan_tier2_erc4626_lst.py)
- [`deep_dive_pockets.py`](scripts/squad3/deep_dive_pockets.py)
- [`audit_contract_math.py`](scripts/squad3/audit_contract_math.py)
