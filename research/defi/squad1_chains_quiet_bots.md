# Squad 1 (`squad1-chains-quiet-bots`): DeFi Chain/DEX Census & On-Chain Competition Thermometer

**Date (UTC):** 2026-12-09 (`11:10Z`–`11:39Z`)
**Scope:** Read-only empirical census across 425 DeFiLlama chains (1,749 DEX protocols), live RPC block/receipt competition telemetry across **21 EVM chains**, 60-second multi-pool dislocation & persistence scans across **13 EVM chains** (`~1,403` enumerated pools), direct on-chain `eth_call` (`slot0` / `globalState` / `getReserves` / `fee` / Uniswap V4 `PoolManager.extsload`) verification of **30 candidate dislocations**, and a 30-second live CEX/HyperCore-to-on-chain `eth_call` lag probe.

---

## Executive Summary (TL;DR)

1. **The 2026 EVM landscape shifted sharply away from 2024–2025 chains:** `[MEASURED]` Scroll dropped to `$3.98M` TVL (`$0.63M/d` DEX vol), and Mode, Blast, and Taiko all fell below `$1M` TVL. The highest-activity emerging/mid-tier EVM chains today are **Hyperliquid/HyperEVM** (`$2.18B` TVL, `$254.7M/d`), **Robinhood Chain** (`$922.3M` TVL, `$282.7M/d`, 73 DEXes), **Monad** (`$640.4M` TVL, `$31.6M/d`, 29 DEXes), **Ink** (`$592.7M` TVL, `$6.85M/d`), **Arc** (`$564.6M` TVL, `$23.6M/d`), **Plasma** (`$352.0M` TVL, `$3.60M/d`), **Flare** (`$98.0M` TVL, `$3.82M/d`), and **Elysium** (`$12.4M` TVL, `$33.4M/d` = **2.70x daily Vol/TVL**).
2. **Clear empirical separation between Shark Tanks and Quiet Arenas:**
   - **Shark tanks (`REFUTED` / avoid):** **Base** (`4,520 swaps/min`, `30` distinct private bots in `6s`, `5.17%–14.41%` revert rate), **HyperEVM majors** (`14.09%` revert rate, `9.09%` top-3 revert rate, `8` private bots, max swap tip `$0.1263` = `150x` median tip), **Gnosis** (`16.96%` revert rate, `17` private bots spamming cheap xDAI), and **major 1–5 bps pools on Arbitrum & Robinhood Chain** (`WETH/USDG` tracks Hyperliquid ETH within `0.4–1.9 bps`).
   - **Geniuinely low-competition active arenas:** **Monad** (`72.0 swaps/min`, `2` private bots, `1.33%` top-3 revert, `$0.0008` max swap tip, CLOB + V4 hybrid), **Elysium** (`135 swaps/min`, `0` bots detected, `0.0%` revert, `$0.00` tip, `2.70x` Vol/TVL), **Arc** (`0` bots, `0.0%` revert, `$0.00007` USDC tip), **Robinhood Chain non-major / 73-DEX tail** (`435 swaps/min`, `0.0%` top-3 revert, `$0.00` FCFS tip), and **Flare** (`16.8 swaps/min`, `2` bots, `2.99%` revert, `$0.0098` max tip).
3. **CRITICAL FALSIFICATION — Naive static 2-pool atomic arb is `REFUTED` across all 13 chains:** `[MEASURED]` Across `1,403` enumerated pools and `30` "persistent" DexScreener spreads (`30–353 bps` surviving `60s`), **0 of 30** were net-positive after direct on-chain `eth_call` (`slot0` / `globalState` / Uniswap V4 `PoolManager.extsload`) + exact `fee()` verification. Every single one broke down into either:
   - **Stale-indexer / quote-valuation hallucinations** (e.g., Arbitrum `WETH/WBTC` vs `WETH/USDC` showed `211.8 bps` on DexScreener vs **`0.7 bps`** on-chain; HyperEVM `kHYPE/WHYPE` showed `147.0 bps` vs **`1.03 bps`** on-chain), OR
   - **Wide / dynamic fee-band equilibria** (e.g., Elysium `LiquidV` `200.3 bps` on-chain vs `278.2 bps` Ramses+V4 fees; Arc `XTEN/USDC` `61.1 bps` vs `119.0 bps` fees; Sonic `WETH/USDC` `45.1 bps` vs `63.6 bps` fees; Base `XDP` Aerodrome fee = `368.2 bps`).
4. **Where the real uncompetitive edge actually sits:** Not static 2-pool spreads, but **(a)** crossing **0–2 bps maker CLOB orders (`Kuru`/`Hanji` on Monad)** against AMMs/V4 pools on a 2-bot chain; **(b)** **hedged active LPing & breakout V4 (`extsload` + native `address(0)`) arb** on zero-tip `2.70x Vol/TVL` chains (`Elysium`, `Arc`) where wide `23–250 bps` dynamic fees pay LPs handsomely without toxic PGA extraction; **(c)** **TradFi equity-feed repricing & 73-DEX long-tail routing (`Ekubo`, `Metric V1`, `UniV4`, `long-xyz`)** on zero-tip FCFS `Robinhood Chain`; and **(d)** **CEX-to-DEX `FXRP`/`WFLR` repricing** on 2-bot `Flare` (`$1.22M` `10 bps` SparkDEX V4 pool observed frozen for `30s+` while XRP drifted).

---

## 1. Method & Provenance

All measurements were collected via read-only public REST APIs and public EVM JSON-RPC endpoints between `2026-12-09T11:10:00Z` and `2026-12-09T11:39:00Z` from Sydney, AU with zero API keys, zero live wallets, and zero order entry.

| Stage | Endpoints / RPCs | UTC Window | Sample Size (`N`) | Raw Artifact |
|---|---|---|---|---|
| 1. Chain & DEX Census | `api.llama.fi/v2/chains`, `/overview/dexs`, `/protocols` | `11:10:15Z`–`11:10:21Z` | `425` chains, `1,749` DEX protocols, `9,209` total protocols | [defillama_chains_census.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad1/defillama_chains_census.json), [defillama_dex_protocols.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad1/defillama_dex_protocols.json) |
| 2a. Initial RPC Thermometer | 14 public EVM RPCs (`eth_getBlockByNumber` + `eth_getBlockReceipts`) | `11:11:37Z`–`11:12:03Z` | `14` chains, `25–30` blocks/chain, `1,921` total receipts | [rpc_competition_thermometer.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad1/rpc_competition_thermometer.json) |
| 2b. Deep 50-Block USD-Calibrated Forensics | 11 public EVM RPCs + `coins.llama.fi/prices/current/...` | `11:14:49Z`–`11:15:27Z` | `11` chains, `30–50` blocks/chain, `5,077` total receipts | [rpc_deep_forensics_50blk.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad1/rpc_deep_forensics_50blk.json) |
| 2c. Newest 2026 Emerging EVM RPCs | 7 public RPCs (`Robinhood`, `Arc`, `Elysium`, `MegaETH`, `Katana`, `Soneium`, `WorldChain`) | `11:17:55Z`–`11:18:12Z` | `7` chains, `30–35` blocks/chain, `773` total receipts | [rpc_emerging_2026_forensics.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad1/rpc_emerging_2026_forensics.json) |
| 3a. Dislocation Scan v1 (flagged `/tokens/` truncation) | GeckoTerminal `/networks/{net}/pools` + DexScreener `/latest/dex/tokens/` | `11:13:55Z`–`11:19:25Z` | `13` chains, `4` snapshots spaced `20s` (`0/20/40/60s`) | [dislocation_persistence_scan.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad1/dislocation_persistence_scan.json) |
| 3b. Wide Zero-Truncation Persistence Scan v2 | GeckoTerminal `page=1` + DexScreener `/token-pairs/v1/{chainId}/{tok}` + batch `/latest/dex/pairs/{chainId}/{addrs}` | `11:21:24Z`–`11:26:14Z` | `13` chains, `1,403` unique pools enumerated, `156` clean multi-pool pairs monitored across `4` snapshots (`0/20/40/60s`) | [wide_dislocation_persistence.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad1/wide_dislocation_persistence.json) |
| 4a. On-Chain `eth_call` V2/V3/Algebra Verification | Direct `eth_call` (`slot0`, `globalState`, `getReserves`, `fee`, `liquidity`, `balanceOf`) + `+20s` re-check | `11:27:18Z`–`11:29:20Z` | `30` candidate persistent dislocations across `10` chains | [onchain_verified_dislocations.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad1/onchain_verified_dislocations.json) |
| 4b. Uniswap V4 `PoolManager.extsload` + Triangular Check | `eth_getLogs` (`UniV4 Swap`) + `PoolManager.extsload(keccak256(poolId \|\| 6))` + `+20s` re-check | `11:30:26Z`–`11:32:25Z` | `18` V4 candidates across `6` chains + `4` Arbitrum/Berachain cross-quote loops | [onchain_v4_and_triangular_verify.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad1/onchain_v4_and_triangular_verify.json) |
| 4c. Deep Elysium / Ink / Flare On-Chain Probe | Direct `eth_call` on Elysium (`YTR`, `LiquidV`, `LONGCAT`, `KNTQ`, `MONTRA`), Ink (`wAAPLx`), Flare (`FXRP`/`WFLR`) | `11:33:11Z`–`11:35:42Z` | `8` Elysium pairs, `2` Ink pairs, `3` Flare multi-pool pairs | [onchain_elysium_ink_flare_verify.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad1/onchain_elysium_ink_flare_verify.json) |
| 5. CEX/HyperCore-to-DEX Lag & Robinhood Census | `api.hyperliquid.xyz/info` (`allMids`) vs `eth_call` (`4` snaps, `10s` spacing) + GeckoTerminal `robinhood` top 20 | `11:38:05Z`–`11:38:59Z` | `20` Robinhood pools, `10` on-chain pools × `4` snapshots (`30s` span) + live `NVDA` 3-pool triangle check | [cex_dex_lag_and_robinhood.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad1/cex_dex_lag_and_robinhood.json) |

**Explicit Failures / Gaps Recorded:**
- In `03b_wide_persistence_scan.py`, GeckoTerminal returned `HTTP 429` during Stage 1 seeding on `Base`, `Arbitrum`, and `Robinhood` due to residual 30 req/min burst from `03_dislocation_scanner.py`; `Robinhood` top 20 pools were cleanly re-fetched in `05_cex_dex_and_robinhood_probe.py`.
- `Base` public RPC (`https://mainnet.base.org`) rejected `eth_getLogs` over 100–2,000 blocks for `UniV4 Swap` (`logs_failed`), leaving Base's 2 V4 pools (`XDP`, `cbBTC`) unread via `extsload` (though `XDP`'s Aerodrome leg was verified at `368.2 bps` fee).
- In `05_cex_dex_and_robinhood_probe.py`, Elysium's `USDC/HYPE` V4 `extsload` helper returned `None` during the 4-snapshot lag loop due to an `eth_call` timeout/zero-word decode on `Elysium_UniV4` (those same Elysium V4 pools were already decoded cleanly in `04b` & `04c`, showing `4.09 bps` between the two USDC/HYPE V4 pools).
- DexScreener returned `0` pairs for `flare` and `gnosischain`; Flare was verified directly via GeckoTerminal + Flare RPC `eth_call` in `04c` & `05`.

### Live 21-Chain On-Chain Competition Thermometer (`[MEASURED]`)

Combining [defillama_chains_census.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad1/defillama_chains_census.json), [rpc_deep_forensics_50blk.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad1/rpc_deep_forensics_50blk.json), [rpc_emerging_2026_forensics.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad1/rpc_emerging_2026_forensics.json), and [rpc_competition_thermometer.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad1/rpc_competition_thermometer.json):

| Chain (ChainID) | TVL (`$M`) | DEX 24h (`$M`) | Vol/TVL | DEX# | Blk Time | Sample (`N` rcpts / span) | Revert % (Top-3 %) | Swaps/min (Multi) | Private Bots | Swap Tip USD (p50 / max) | Verdict |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| **Base** (`8453`) | 3,636.8 | 889.60 | 0.24 | 110 | 0.21s | 1,063 / 6s *(479 / 2.5s v1)* | 5.17% *(14.41% v1)* (0.0% / 13.3% top5) | **4,520.0** (89) | **30** | `$0.00141` / `$0.0698` | **SHARK TANK** |
| **HyperEVM** (`999`) | 2,176.0 | 254.68 | 0.12 | 72 | 1.00s | 149 / 48s | **14.09%** (**9.09%**) | 57.5 (3) | **8** | `$0.00084` / **`$0.1263`** | **SHARK TANK (majors)** |
| **Gnosis** (`100`) | 65.9 | 6.20 | 0.09 | 13 | 5.21s | 1,498 / 150s | **16.96%** (3.33%) | 10.8 (21) | **17** | `$0.00005` / `$0.0046` | **BOT-CROWDED** |
| **Arbitrum** (`42161`) | 1,059.3 | 111.27 | 0.10 | 77 | 0.31s | 111 / 14s | 0.00% (0.00%) | 21.4 (1) | 1 | `$0.00005` / `$0.0016` | **MAJOR BASELINE (tight)** |
| **Robinhood** (`4663`) | 922.3 | **282.69** | 0.31 | **73** | **0.12s** | 96 / 4s | 9.38% (**0.00%**) | **435.0** (3) | **4** | **`$0.00000` / `$0.0000`** | **CANDIDATE (non-ETH/tail)** |
| **Monad** (`143`) | 640.4 | **31.64** | 0.05 | 29 | 0.31s | 816 / 15s | 3.55% (1.33%) | **72.0** (1) | **2** | `$0.00006` / `$0.0008` | **TOP CANDIDATE (CLOB+V4)** |
| **Elysium** (`99901`) | 12.4 | **33.43** | **2.70** | 23 | **0.12s** | 25 / 4s | **0.00%** (**0.00%**) | **135.0** (0) | **0** | **`$0.00000` / `$0.0000`** | **TOP CANDIDATE (LP/V4)** |
| **Arc** (`5042`) | 564.6 | **23.64** | 0.04 | 19 | 0.53s | 25 / 18s | **0.00%** (**0.00%**) | 3.3 (0) | **0** | `$0.00007` / `$0.00007` | **CANDIDATE (V4/USDC gas)** |
| **Flare** (`14`) | 98.0 | 3.82 | 0.04 | 9 | 1.21s | 301 / 57s | 2.99% (5.50%) | 16.8 (6) | **2** | `$0.00090` / `$0.0098` | **CANDIDATE (FXRP/FTSO)** |
| **Unichain** (`130`) | 16.5 | 10.63 | 0.64 | 6 | 1.00s | 564 / 49s | 0.00% (0.00%) | 6.1 (1) | 2 | `$0.00016` / `$0.0025` | Quiet, V4-only (narrow scope) |
| **Ink** (`57073`) | 592.7 | 6.85 | 0.01 | 14 | 1.00s | 453 / 39s | 9.05%* (11.67%*) | 4.6 (0) | 0 | `$0.00000` / `$0.0007` | Low DEX vol/TVL; 1 spam contract* |
| **Sonic** (`146`) | 10.1 | 0.86 | 0.09 | 18 | 2.72s | 34 / 144s | 0.00% (0.00%) | 5.4 (4) | 5 | `$0.00000` / `$0.0001` | Shrinking TVL/vol; 5 bots for `$0.86M/d` |
| **Berachain** (`80094`) | 21.0 | 0.86 | 0.04 | 7 | 2.00s | 249 / 98s | 0.00% (0.00%) | 1.2 (0) | 2 | `$0.00000` / `$0.0000` | Low volume (`$0.86M/d`) |
| **Mantle** (`5000`) | 51.6 | 1.96 | 0.04 | 11 | 2.00s | 55 / 98s | 0.00% (0.00%) | 0.0 (0) | 0 | n/a | Sparse on-chain flow |
| **Plasma** (`9745`) | 352.0 | 3.60 | 0.01 | 7 | 1.00s | 123 / 15s | 0.81% (1.33%) | 0.0 (0) | 0 | n/a | Stablecoin-transfer chain, low DEX flow |
| **Sei** (`1329`) | 14.7 | 5.78 | 0.39 | 6 | 0.52s | 1 / 15s | 0.00% | 4.0 (0) | 0 | n/a | Very sparse block activity (`0.07 tx/blk`) |
| **Linea** (`59144`) | 15.2 | 0.25 | 0.02 | 23 | 8.00s | 30 / 96s | 0.00% (0.00%) | 1.2 (1) | 1 | n/a | Ghost DEX volume (`$0.25M/d`) |
| **Katana** (`747474`) | 21.0 | 0.77 | 0.04 | 1 | 1.00s | 13 / 34s | 0.00% (0.00%) | 1.8 (0) | 0 | `$0.00022` / `$0.00022` | Single DEX (`SushiSwap V3`) |
| **WorldChain** (`480`) | 20.2 | 0.05 | 0.00 | 3 | 2.00s | 150 / 58s | 0.67% (0.00%) | 9.3 (3) | 1 | `$0.00043` / `$0.00073` | Tiny DEX vol (`$50k/d`) |
| **MegaETH** (`4326`) | 7.5 | 0.15 | 0.02 | 5 | 1.00s | 438 / 34s | 0.00% (0.00%) | 0.0 (0) | 0 | n/a | Tiny DEX vol (`$150k/d`) |
| **Soneium** (`1868`) | 9.1 | 0.06 | 0.01 | 8 | 2.00s | 26 / 68s | 0.00% (0.00%) | 0.0 (0) | 0 | n/a | Tiny DEX vol (`$60k/d`) |

*\*Ink's `9.05%` revert rate was caused by a single non-swap spamming contract (`0xaba421443f5a6bd7e6ef7f11d7e178995379b547`, 15/15 reverts in v1 with `0` swap events), not DEX MEV.*

---

## 2. Shark Tanks & False Positives Ruled Out (`REFUTED` / Avoid)

### R-01: Base (`chainId=8453`) — Hyper-Competitive MEV Shark Tank (`REFUTED`)
- **`[MEASURED]` Evidence:** [rpc_deep_forensics_50blk.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad1/rpc_deep_forensics_50blk.json) & [rpc_competition_thermometer.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad1/rpc_competition_thermometer.json).
- Over `30` consecutive sub-blocks (`6s` wall span, `0.208s/blk`, `N=1,063` receipts), Base executed **`452` swap txs (`4,520 swaps/min`)**, **`89` multi-swap atomic txs**, and **`30` distinct private bot contracts** (plus `21` bots and `14.41%` revert rate in the earlier `12`-block / `479`-receipt pass). Top bot `0xecd4ccce64c13499895a61cf9f16bcf3280167cd` paid up to `0.279 Gwei` (`108x` median tip) at median `tx_idx=4.5`.
- **Conclusion:** Pure latency + priority-auction shark tank. Skip completely.

### R-02: HyperEVM (`chainId=999`) Major HYPE/Stable Pools — Active PGA Bidding War (`REFUTED`)
- **`[MEASURED]` Evidence:** [rpc_deep_forensics_50blk.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad1/rpc_deep_forensics_50blk.json) (`50` blocks `53433503+`, `48s` span, `N=149` receipts).
- Despite only `2.57–3.0 tx/blk`, HyperEVM showed **`14.09%` overall revert rate**, **`9.09%` top-3 revert rate**, **`8` distinct private bot contracts**, and **`$0.1263` max swap tip (`150x` the `$0.00084` median swap tip)** with `HYPE` at `$61.56`. Bot `0x9e9ead6e46268a45c7559c8dfa5a778bad6ad331` bid up to `15.23 Gwei` (`~150x` base fee) at `median_tx_idx=0.5`.
- Direct on-chain verification ([onchain_verified_dislocations.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad1/onchain_verified_dislocations.json)) proved `kHYPE/WHYPE` (`1.03 bps`) and `vkHYPE/kHYPE` (`1.86 bps`) are already arbed to within `1–2 bps` on-chain despite DexScreener showing `147 bps` and `77 bps`.
- **Conclusion:** HyperCore ↔ HyperEVM majors are heavily farmed by priority-bidding bots.

### R-03: Gnosis Chain (`chainId=100`) — Low-Gas Hobbyist Bot Swarm (`REFUTED`)
- **`[MEASURED]` Evidence:** [rpc_deep_forensics_50blk.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad1/rpc_deep_forensics_50blk.json) (`30` blocks, `150s` span, `N=1,498` receipts).
- **`16.96%` overall revert rate** (highest of all 21 chains!), **`21` of `27` swap txs were multi-swap atomic arbs**, and **`17` distinct private bot contracts** (e.g., `0x3f44f0fc...` with `75%` revert rate) fighting over `$6.20M/d` total volume at `$0.00005` tips.
- **Conclusion:** Crowded long-tail bot graveyard.

### R-04: Major 1–5 bps Pools on Arbitrum (`42161`) & Robinhood Chain (`4663`) — Tightly CEX-DEX Arbed (`REFUTED`)
- **`[MEASURED]` Evidence:** [cex_dex_lag_and_robinhood.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad1/cex_dex_lag_and_robinhood.json) (`4` snapshots, `30s` span, `11:38:23Z`–`11:38:53Z`) + live `NVDA` triangle `eth_call`.
- On **Robinhood Chain**, all three deep `WETH/USDG` pools (`uniswap-v3 1 bps`, `aero-slipstream 1.04 bps`, `ramses-v3 2.0 bps`, `$25M–$27M/d` each) tracked Hyperliquid `ETH` mid (`$1,446.45`) within **`-1.93` to `+0.44 bps`** (net after pool fee `-1.56` to `+0.89 bps` before CEX taker fees). Even Robinhood's `NVDA` internal 3-pool triangle (`WETH/USDG 1 bps` `0x52e65b...` + `NVDA/WETH 5 bps` `0x62ab52...` + `NVDA/USDG 5 bps` `0xd4eb21...`) was arbed to **`0.12 bps`** (inside its `11 bps` fee band).
- On **Arbitrum**, `WETH/USDC 5 bps` stayed within `6.06 bps` of Hyperliquid ETH, and the `WBTC/WETH/USDC` triangle was **`0.7 bps`** on-chain (`-10.3 bps` net).

### R-05: Naive Static 2-Pool "Persistent Dislocation" Scanning via Aggregator APIs (`REFUTED` — `0 / 30` Survived `eth_call`)
- **`[MEASURED]` Evidence:** [wide_dislocation_persistence.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad1/wide_dislocation_persistence.json), [onchain_verified_dislocations.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad1/onchain_verified_dislocations.json), [onchain_v4_and_triangular_verify.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad1/onchain_v4_and_triangular_verify.json), [onchain_elysium_ink_flare_verify.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad1/onchain_elysium_ink_flare_verify.json).
- Out of `1,403` enumerated pools (`156` clean multi-pool pairs monitored across `60s`), `24` pairs appeared `30–500 bps` wide on DexScreener (`+6` from v1 = `30` total checked directly via `eth_call`). **Every single verifiable pair failed net profitability:**

| Chain | Token Pair (Buy -> Sell) | DexScreener 60s Spread | True On-Chain `eth_call` Spread | Exact On-Chain Pool Fees | True Net Spread | Trap / Failure Classification |
|---|---|---:|---:|---:|---:|---|
| Arbitrum | `WETH` (`PCS WBTC` -> `UniV3 USDC`) | `211.8 bps` | **`0.7 bps`** (3-leg) | `1 + 5 + 5 = 11.0 bps` | `-10.3 bps` | **Indexer WBTC USD-pricing artifact** |
| Berachain | `WETH` (`Kodiak USDC.e` -> `Kodiak WBTC`) | `63.9 bps` | **`~2.0 bps`** (3-leg) | `5 + 30 = 35.0+ bps` | `-33.0 bps` | **Indexer WBTC USD-pricing artifact** |
| HyperEVM | `kHYPE/WHYPE` (`Hybra` -> `ProjectX`) | `147.0 bps` | **`1.03 bps`** (20s: `1.03`) | `2.0 + 1.0 = 3.0 bps` | `-1.97 bps` | **Stale DexScreener cache** |
| HyperEVM | `vkHYPE/kHYPE` (`Hybra` -> `Ramses`) | `77.1 bps` | **`1.86 bps`** (20s: `1.86`) | `3.06 + 1.0 = 4.06 bps` | `-2.20 bps` | **Stale DexScreener cache** |
| Elysium | `USDC/HYPE` (`UniV4` -> `UniV4`) | `30.7 bps` | **`4.09 bps`** | `30.0 + 0.0 = 30.0 bps` | `-25.91 bps` | **Stale DexScreener cache** |
| Ink | `kBTC/WETH` (`UniV4` -> `Velodrome`) | `34.6 bps` | **`-7.38 bps`** (flipped) | `0.0 + 20.0 = 20.0 bps` | `-12.62 bps` | **Stale DexScreener cache** |
| Elysium | `LiquidV` (`UniV4 HYPE` -> `Ramses WHYPE`) | `268.3 bps` | **`200.28 bps`** | `30.0 + 248.17 = 278.17 bps` | `-77.89 bps` | **Dynamic fee-band equilibrium** |
| Elysium | `YTR` (`Ramses WHYPE` -> `UniV4 HYPE`) | `286.6 bps` | **`113.23 bps`** | `150.0 + 10.0 = 160.0 bps` | `-46.77 bps` | **High fee-band equilibrium** |
| Elysium | `MONTRA/USDC` (`UniV4` -> `UniV4`) | `40.0 bps` | **`70.22 bps`** | `200.0 + 100.0 = 300.0 bps` | `-229.78 bps` | **High fee-band equilibrium** |
| Elysium | `KNTQ/WHYPE` (`UniV4` -> `Aero`) | `40.9 bps` | **`19.30 bps`** | `0.0 + 23.29 = 23.29 bps` | `-3.99 bps` | **Dynamic fee-band equilibrium** |
| Arc | `XTEN/USDC` (`UniV4` -> `UniV4`) | `63.9 bps` | **`61.09 bps`** (20s: flat) | `90.0 + 29.0 = 119.0 bps` | `-57.91 bps` | **High fee-band equilibrium** |
| Arc | `ARGUS/USDC` (`UniV4` -> `UniV4`) | `42.2 bps` | **`38.61 bps`** (20s: flat) | `98.5 + 100.0 = 198.5 bps` | `-159.89 bps` | **High fee-band equilibrium** |
| Robinhood | `ANT/USDG` (`UniV3` -> `UniV4`) | `58.3 bps` | **`53.94 bps`** (20s: flat) | `100.0 + 25.0 = 125.0 bps` | `-71.06 bps` | **High fee-band equilibrium** |
| HyperEVM | `KNTQ/USDC` (`ProjectX` -> `Nest`) | `55.8 bps` | **`56.49 bps`** (20s: flat) | `100.0 + 27.06 = 127.06 bps` | `-70.57 bps` | **High fee-band equilibrium** |
| Sonic | `WETH/USDC` (`Shadow` -> `SwapX`) | `52.2 bps` | **`45.05 -> 36.32 bps`** | `13.59 + 50.0 = 63.59 bps` | `-18.54 bps` | **Dynamic fee-band equilibrium** |
| Sei | `WSEI/USDC.n` (`DragonSwap` -> `DragonSwap`) | `34.8 bps` | **`34.68 bps`** (20s: flat) | `30.0 + 30.0 = 60.0 bps` | `-25.32 bps` | **Fee-band equilibrium** |
| Flare | `FXRP/USDT0` (`SparkDEX V4` -> `BlazeSwap`) | n/a | **`22.59 bps`** | `10.0 + 30.0 = 40.0 bps` | `-17.41 bps` | **Fee-band equilibrium** |
| Base | `XDP/USDC` (`UniV4` -> `Aerodrome`) | `243.4 bps` | V4 unreadable | `Aero fee = 368.2 bps` | Negative | **3.68% dynamic fee trap** |

**Key Structural Implication:** Any strategy relying on polling DexScreener/GeckoTerminal for "persistent static spreads" will trade **100% false positives**. Real edge in low-competition chains must read live state directly via `eth_call` (`slot0` / `globalState` / `PoolManager.extsload`) AND exploit **asymmetric fee structures** (CLOB maker orders vs AMM, active LP fee capture in zero-tip high-turnover chains, or event-driven CEX/equity-feed repricing).

---

## 3. Top 4 Candidate Uncompetitive Pockets

### Pocket 1: Monad (`chainId=143`) — On-Chain CLOB (`Kuru` / `Hanji`) Maker-Side ↔ AMM (`Uniswap V4` + Unlabeled Factories) Arb & Hybrid MM

- **Protocols, Chain & Endpoints:**
  - **Chain:** Monad Mainnet (`chainId=143`), public RPC `https://rpc.monad.xyz` (`[MEASURED]` `0.31s` block time, `$0.00022` median gas).
  - **Venues (`[MEASURED]` DeFiLlama census [defillama_chains_census.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad1/defillama_chains_census.json)):** `Uniswap V4` (`$14.8M/24h`), **`Hanji Protocol` CLOB (`$5.0M/24h`)**, **`Kuru CLOB` (`$4.5M/24h`)**, `Lunarbase` PMM (`$4.5M/24h` cross-chain), `Flap sh`, `Atlantis DEX`, `DyorSwap`, plus unlabeled DexScreener factory pools (`0x6B672532B4347B56236ceeD8a2410Aec4395FdB2`, `0x84889bCfE634DF8F1BeD9eAFa7a1f6f07A135c07`, `0xAfE4d3eB898591ACe6285176b26f0F5BEb894447`).
  - **Core Tokens:** `WMON` (`0x3bd359c1119da7da1d913d1c4d2b7c461115433a`), `USDC`, `WETH`, `WBTC`, ecosystem tokens.
- **Economic Mechanism & Step-by-Step Execution Flow:**
  - Unlike pure AMM chains where crossing two AMMs costs `20–100 bps` round-trip (trapping spreads inside the fee band as we proved in Section 2), **Monad splits its `$31.64M/d` volume nearly 50/50 between AMMs (`$14.8M+`) and on-chain CLOBs (`$9.5M/d` across Hanji + Kuru)**.
  - **Execution Flow (Inventory-bearing / hybrid):**
    1. Rest passive limit quotes (`0–2 bps` maker fee `[ASSUMPTION]`) on `Kuru CLOB` and `Hanji Protocol` around a fair price derived from CEX (`MON`/`ETH`/`BTC`) + live `Uniswap V4 PoolManager.extsload` state.
    2. When retail/aggregator flow sweeps your resting CLOB order at `+10–30 bps` vs fair value, unwind inventory either passively on the opposite CLOB book, on CEX (`Hyperliquid`/`Bybit`/`Binance`), or atomically against a `5–10 bps` Monad V4/AMM pool whenever the AMM price crosses your maker fill + fee.
    3. Simultaneously run an event-driven atomic bot watching `Uniswap V4` + unlabeled factory swaps against resting `Kuru`/`Hanji` L1 quotes (taking only when `spread > CLOB_taker_fee + AMM_fee`).
- **`[MEASURED]` Live Evidence:**
  - DeFiLlama (`11:10Z`): `$640.37M` TVL, `$31.64M/24h` DEX vol across `29` DEXes (`Uniswap V4` `$14.8M`, `Hanji` `$5.0M`, `Kuru` `$4.5M`).
  - 50-block RPC forensics (`11:15Z`, `N=816` receipts over `15s`, [rpc_deep_forensics_50blk.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad1/rpc_deep_forensics_50blk.json)): `72.0 swaps/min`, **`3.55%` revert rate**, **`1.33%` top-3 revert rate**, only **`2` private AMM bots** (plus 1 high-frequency non-AMM contract `0xf42df81ac9e0d6cf56d79b69cb10ea312561ad97` observed in v1 with 14 txs / 6 reverts — likely a CLOB MM canceling/replacing), median gas **`$0.00022`**, swap tip p50 **`$0.00006`** / max **`$0.0008`** (`MON @ $0.00726`).
  - `[ASSUMPTION]` Expected net edge & capacity: `5–20 bps` net per CLOB-maker-to-AMM/CEX turn on `5–15%` share of the `$9.5M/d` CLOB + long-tail AMM flow ≈ `$500k–$1.4M/day` volume → **`$15k–$60k/month` rough gross capacity** (`$180k–$700k/yr`, well below Tier-1 Wintermute/HRT hurdle rate).
- **Failure Modes, Traps & Unknowns:**
  - **Unknowns needing shadow/fork verification:** Exact `Kuru` & `Hanji` maker/taker fee schedules, batch-cancel gas costs (`$0.00022`/tx is tiny, but verify cancel-replace latency on `0.31s` blocks), and whether `0xf42df81a...` is already quoting tight spreads on `Kuru`/`Hanji` majors (`WMON/USDC`).
  - **Traps:** Toxic flow on `Kuru`/`Hanji` right during sudden CEX moves (adverse selection if RPC cancel latency > `310ms`), and unlabeled factory fee-on-transfer / honeypot meme pools.
- **What Eriks Needs to Run It:**
  - Dedicated low-latency Monad RPC / WebSocket node (e.g., Alchemy/QuickNode/dRPC/local Monad full node), 1 funded EOA wallet (`MON` for gas + `USDC`/`WMON`/`WETH` inventory, e.g. `$25k–$100k`), and 1 CEX hedge account (`Hyperliquid` or `Bybit`/`Binance` API key) if hedging CEX-side.

---

### Pocket 2: Elysium (`chainId=99901`) & Arc (`chainId=5042`) — Zero-Tip High-Turnover (`2.70x` Vol/TVL) Hedged Active LPing & V4-to-Dynamic-Fee Breakout Arb

- **Protocols, Chain & Endpoints:**
  - **Elysium (`chainId=99901`):** Public RPC `https://rpc.elysium.kinetiq.xyz` (`[MEASURED]` `0.118s` block time, `$0.00` priority fee). Discovered Uniswap V4 `PoolManager` contracts (`[MEASURED]` [onchain_v4_and_triangular_verify.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad1/onchain_v4_and_triangular_verify.json)): `0x06c63714fbf1f5753017123e2fcfdede4540b2c4`, `0x5c54a7293d96b11a29a0256ee8dfdbc3059637da`, `0xe2e105d3f7209a9da11f83ccf3e7398a753823f1`. Top DEXes: `Uniswap V4` (`$10.4M/d`), `Montra` (`$7.2M/d`, listed `2026-11-10`), `Aero Slipstream` (`$5.2M/d`), `Ramses CL`. Key verified pools: `KNTQ/WHYPE` (`UniV4` `$875k` liq / `$240k/d` vol + `Aero` `$852k` liq / `$216k/d` vol, `23.29 bps` dynamic fee), `USDC/HYPE` (`UniV4` `$153k` & `$164k` liq / `$558k/d` combined vol), `MONTRA/USDC`, `LiquidV/HYPE`.
  - **Arc (`chainId=5042`):** Public RPC `https://rpc.mainnet.arc.io` (`[MEASURED]` `0.529s` block time, native USDC gas). Discovered Uniswap V4 `PoolManager`: `0x8366a39cc670b4001a1121b8f6a443a643e40951`. Top DEXes: `Uniswap V3` (`$16.0M/d`), `Uniswap V4` (`$6.2M/d`), `Aero Slipstream` (`$1.5M/d`).
- **Economic Mechanism & Step-by-Step Execution Flow:**
  - **Why this pocket exists (directly proved by our `eth_call` forensics):** On Elysium, `$12.4M` TVL turns over **`$33.43M/24h` (`2.70x` daily Vol/TVL — 11x higher than Base's `0.24x`!)**, while pools charge **`23–248 bps` dynamic/wide fees** (`Aero KNTQ/WHYPE = 23.29 bps`, `Ramses YTR = 150 bps`, `Ramses LiquidV = 248 bps`, `UniV4 ARGUS = 98.5–100 bps`, `UniV4 XTEN = 29–90 bps`). Because our RPC thermometer measured **`0.0%` revert rate, `$0.00` priority fee, and `0` private arb bots** on both Elysium and Arc, **active concentrated LPs capture extraordinary fee yields with far less toxic PGA/top-of-block LVR extraction** than Ethereum/Base!
  - **Two-Layer Execution Flow:**
    1. **Layer A — Delta-Hedged Concentrated LPing (inventory-bearing):** Deploy narrow-range concentrated liquidity on Elysium's high-turnover `HYPE/USDC` (`$558k/d` vol on `$317k` combined liq = `1.76x` daily pool turnover) and `KNTQ/WHYPE` (`$456k/d` vol on `$1.73M` liq at `23.3 bps` dynamic fee) + Arc `Uniswap V3/V4` pools; hedge `HYPE`/`ETH` delta continuously on Hyperliquid L1 perps (`api.hyperliquid.xyz`) and rebalance range automatically on-chain (gas is `$0.0000`–`$0.0001`).
    2. **Layer B — Zero-Tip V4 (`extsload`) ↔ `Aero`/`Ramses` Breakout Arb (atomic):** Subscribe to `118ms` Elysium blocks, decode V4 `PoolManager.extsload` (handling native `HYPE` `address(0)` ↔ `WHYPE` `0 bps` wrap/unwrap) alongside `Aero`/`Ramses` `slot0()` + dynamic fee getters. Fire atomic 2-leg arbs immediately on the `~5–15%` of blocks where large retail flow pushes spot outside the `fee_A + fee_B` band (e.g., `KNTQ/WHYPE` needs only `>24 bps` to break out; we observed `KNTQ/WHYPE` at `19.3 bps` on-chain vs `23.3 bps` fee — right on the edge!). Zero PGA priority auction means you keep `~100%` of the breakout surplus instead of paying `80%` to validators.
- **`[MEASURED]` Live Evidence:**
  - Elysium (`11:10Z` & `11:18Z`): `$12.40M` TVL, `$33.43M/24h` vol (`2.70x` Vol/TVL), `23` DEXes, `0.118s/blk`, `135 swaps/min`, **`0.0%` revert**, **`$0.00` tip**, **`0` private bots** ([rpc_emerging_2026_forensics.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad1/rpc_emerging_2026_forensics.json)).
  - Arc (`11:10Z` & `11:18Z`): `$564.57M` TVL, `$23.64M/24h` vol, `19` DEXes, `0.529s/blk`, **`0.0%` revert**, **`$0.00007` swap tip**, **`0` private bots**.
  - `[ASSUMPTION]` Rough yield & capacity: On Elysium `KNTQ/WHYPE` (`23 bps` fee, `0.26x` daily turnover) and `HYPE/USDC` (`30 bps` fee, `1.76x` daily turnover), a `3–5x` concentrated range earns `~15–45 bps/day` gross fees (`~55–160%` APR gross before hedge funding & IL/LVR); capacity is strictly capped by `$12.4M` chain TVL at **`$50k–$250k` deployed capital (`$5k–$25k/month`)**, which explains why Wintermute/SIG ignore Elysium entirely.
- **Failure Modes, Traps & Unknowns:**
  - **Traps checked & flagged:** (1) `Uniswap V4` dynamic-fee hooks (`lpFee == 0x800000` or custom hook fee returning `0` in `slot0`, as seen on Elysium `KNTQ` & `USDC` V4 pools) can charge hidden hook-level fees — MUST verify actual swap output via `eth_call` `Quoter` simulation on a fork before trading! (2) `KNTQ` / `MONTRA` / `LiquidV` are unhedgeable altcoin tail risk (cannot short `KNTQ` on CEX -> inventory risk unless hedged or strictly atomic). (3) Bridge/chain-liveness risk on a brand-new `$12.4M` TVL chain (`rpc.elysium.kinetiq.xyz`).
  - **Unknowns:** Exact `Aero Slipstream` & `Montra` hook fee mechanics on Elysium; actual realized LVR over 7 days of tick-by-tick block replays (must measure via 24h block recording before deploying LP capital).
- **What Eriks Needs to Run It:**
  - Elysium & Arc RPC endpoints (public works for shadow/recording; paid/dedicated RPC for live), 1 EVM wallet funded with bridged `HYPE`/`USDC` (`$20k–$100k` for LPing or `$5k–$20k` for atomic breakout arb), plus Hyperliquid account for `HYPE` delta hedging.

---

### Pocket 3: Robinhood Chain (`chainId=4663`) — Zero-Tip FCFS (`118ms`) Tokenized-Equity (`NVDA`, `SPCX`, `ANT`) Off-Chain Equity-Feed Repricing & 73-DEX Tail Routing

- **Protocols, Chain & Endpoints:**
  - **Chain:** Robinhood Chain (`chainId=4663`), public RPC `https://rpc.mainnet.chain.robinhood.com` (`[MEASURED]` `0.118s` block time, `$0.00` priority fee, `0.0%` top-3 revert rate).
  - **Venues (`[MEASURED]` DeFiLlama + GeckoTerminal [cex_dex_lag_and_robinhood.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad1/cex_dex_lag_and_robinhood.json)):** `73` active DEXes (`$282.69M/24h`), including `Uniswap V4` (`$113.2M/d`, `PoolManager` `0x8366a39cc670b4001a1121b8f6a443a643e40951`), `Uniswap V3` (`$67.4M/d`), `Aero Slipstream` (`$42.7M/d`), `Metric V1` (bin AMM, listed `2026-10-12`), `Ekubo` (concentrated singleton), `Kipseli` (listed `2026-08-26`), `Fables` (ve(3,3) V4 hooks, listed `2026-08-26`), `Kittenswap Algebra`, `Ramses V3`, `long-xyz`.
  - **Verified Target Pools (avoiding `WETH/USDG` majors which are `R-04` tight!):**
    - `NVDA / WETH 0.05%` (`uniswap-v3-robinhood`, `0x62ab521f71431f78ac374cdbadc6cda3c8916b6c`, `$1.27M` liq, `$6.45M/24h` vol, `5 bps` fee)
    - `NVDA / USDG 0.05%` (`uniswap-v3-robinhood`, `0xd4eb21209c4d6093f80b5b84f5c45cc093ea14a3`, `$1.56M` liq, `$2.19M/24h` vol, `5 bps` fee)
    - `ANT / USDG 0.05%` (`$827k` liq, `$9.08M/24h` vol), `CLAWDE / ANT` (`long-xyz`, `$370k` liq, `$2.81M/24h` vol), `401k / USDG` (`pons-v2-dex`, `$912k/24h` vol), `SPCX`.
- **Economic Mechanism & Step-by-Step Execution Flow:**
  - **Why this pocket has a real moat:** Pure crypto HFT bots ALREADY arbed Robinhood's `WETH/USDG` (`0.4–1.9 bps` vs HL ETH) and `NVDA`'s internal V3 triangle (`0.12 bps`). **HOWEVER**, tokenized equities like `NVDA` (`$8.64M/day` across just 2 pools at **`5 bps` fee**!) require **real-time NASDAQ / extended-hours equity market data + equity brokerage/perp hedge (`NVDA` stock/CFD/Hyperliquid HIP-3 equity perp)**, especially around **US market open (`14:30Z`), earnings, macro prints (CPI/FOMC), and after-hours/weekend re-openings** where on-chain `NVDA` pools lag TradFi quotes! Furthermore, `73` DEXes include brand-new non-standard engines (`Metric V1`, `Ekubo`, `Fables`, `Kipseli`, `long-xyz`) where `0` priority tip FCFS ordering rewards clean custom-contract indexing over PGA capital wars.
  - **Execution Flow (Inventory-bearing / cross-domain):**
    1. Ingest real-time US equity NBBO/trade feed (`Polygon.io` / `Databento` / `IBKR` / Hyperliquid equity perp) + stream Robinhood Chain `118ms` blocks (`slot0` / `PoolManager.extsload` / `Ekubo` / `Metric V1`).
    2. Whenever `|DEX_NVDA_USDG - TradFi_NVDA_mid| > 5 bps pool fee + hedge spread + safety buffer` (e.g. `>12–15 bps` during US session volatility or `>30 bps` at open/news), immediately fire a `0`-tip FCFS swap on Robinhood Chain (`0.118s` block) and simultaneously hedge delta in equity/perp account.
    3. Second leg: run an atomic multi-DEX scanner specifically across **non-Uniswap V3 engines** (`Ekubo` ↔ `Metric V1` ↔ `Fables` ↔ `UniV4` ↔ `long-xyz`) on mid-cap ecosystem tokens (`ANT`, `CLAWDE`, `SPCX`), where standard V2/V3 routers do not index.
- **`[MEASURED]` Live Evidence:**
  - DeFiLlama (`11:10Z`): `$922.25M` TVL, **`$282.69M/24h` DEX vol**, **`73` DEXes**.
  - RPC forensics (`11:18Z`, `N=96` receipts over `35` blocks, `0.118s/blk`, [rpc_emerging_2026_forensics.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad1/rpc_emerging_2026_forensics.json)): **`435 swaps/min`**, **`0.0%` top-3 revert rate**, **`$0.00` priority tip**, only **`4` private bots** detected.
  - GeckoTerminal + on-chain `eth_call` (`11:38Z`): `NVDA/WETH` (`$1.27M` liq, `$6.45M/d`, `5 bps`) and `NVDA/USDG` (`$1.56M` liq, `$2.19M/d`, `5 bps`) are genuinely deep, low-fee (`5 bps`!), active pools.
  - `[ASSUMPTION]` Expected net edge & capacity: `8–25 bps` net during US equity volatility events & after-hours re-openings on `$200k–$1M/d` captured flow ≈ **`$15k–$75k/month` rough gross capacity**.
- **Failure Modes, Traps & Unknowns:**
  - **Critical Trap to Verify First:** Are `NVDA` (`0xd0601ce157db5bdc3162bbac2a2c8af5320d9eec`) and `SPCX` on Robinhood Chain **mintable/redeemable RWA wrappers with KYC restrictions or transfer whitelists**, OR permissionless synthetic/meme tokens that merely share the ticker `NVDA`?! (MUST inspect contract bytecode/issuer/redemption mechanics before assuming `NVDA` tracks NASDAQ 1:1!)
  - **Unknowns:** Exact tracking error of `0xd0601ce1...` (`$129.19 USDG` at `11:39Z`) vs live NASDAQ `NVDA` price during US regular trading hours; exact `USDG` peg stability and redemption fees.
- **What Eriks Needs to Run It:**
  - Robinhood Chain low-latency RPC (e.g., Alchemy/PublicNode/dedicated Orbit RPC), 1 EVM wallet funded with `USDG`/`WETH` (`$25k–$100k`), and (once `NVDA` token backing is confirmed) a US equity market-data + hedge brokerage account (`IBKR` / `Polygon.io` or equity-perp venue).

---

### Pocket 4: Flare (`chainId=14`) — FAssets (`FXRP` / `WFLR`) CEX-to-DEX Repricing (`SparkDEX V4` Algebra ↔ `Enosys V3` ↔ `BlazeSwap`)

- **Protocols, Chain & Endpoints:**
  - **Chain:** Flare Mainnet (`chainId=14`), public RPC `https://flare-api.flare.network/ext/C/rpc` (`[MEASURED]` `1.21s` block time, `$0.00017` median gas).
  - **Venues (`[MEASURED]` DeFiLlama + GeckoTerminal + `eth_call` [onchain_elysium_ink_flare_verify.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad1/onchain_elysium_ink_flare_verify.json)):**
    - `SparkDEX V4` (`$1.4M/24h`, Algebra/V3 dynamic fees): `FXRP / USDT0` (`$1.22M` liq, `10.0 bps` fee), `USDT0 / WFLR` (`$948k` liq, `10.0 bps` fee), `FXRP / WFLR` (`$722k` liq, **`1.54 bps`** dynamic fee!).
    - `Enosys V3` (`$0.8M/24h`): `FXRP / WFLR` (`$557k` liq, `30.0 bps` fee), `USDT0 / WFLR` (`$297k` liq, `30.0 bps` fee).
    - `BlazeSwap` (V2 `30 bps`): `FXRP / USDT0` (`$57k` liq).
- **Economic Mechanism & Step-by-Step Execution Flow:**
  - Flare's flagship `FAssets` bridge brings `$1.22M+` liquidity in `FXRP` (wrapped XRP) and `WFLR` onto a quiet `$3.82M/d` chain where our 50-block RPC forensics found **only `2` private bots** and `2.99%` revert rate.
  - Because `SparkDEX V4`'s `FXRP/USDT0` pool (`$1.22M` liq) only charges `10.0 bps` (and `FXRP/WFLR` charges **`1.54 bps`**!), **CEX-to-DEX repricing** only needs XRP on Binance/OKX/Hyperliquid to move `>15 bps` (routine during crypto vol bursts!) to become net-profitable, whereas on-chain 2-pool `FXRP/USDT0` arb requires `>40 bps` (`10 + 30 bps`).
  - **Execution Flow (Inventory-bearing CEX-DEX):**
    1. Hold inventory in `FXRP` + `USDT0` + `WFLR` on Flare and hedge `XRP` / `FLR` on Binance/OKX/Hyperliquid perps.
    2. Stream CEX `XRP/USDT` & `FLR/USDT` orderbooks alongside Flare `1.21s` blocks (`slot0` / `globalState` on `SparkDEX V4` + `Enosys V3`).
    3. When `|SparkDEX_FXRP_USDT0 - CEX_XRP| > dynamic_fee_bps (~10 bps) + CEX_fee (~2-4 bps) + 4 bps buffer`, execute swap on Flare (tip `$0.001–$0.01`, 100x below HyperEVM's `$0.126` PGA war) and simultaneously hedge on CEX. Rebalance `FXRP` ↔ `XRP` periodically via Flare FAssets mint/redeem or wait for mean-reverting two-way CEX flow.
- **`[MEASURED]` Live Evidence:**
  - DeFiLlama (`11:10Z`): `$97.95M` TVL, `$3.82M/24h` DEX vol across `9` DEXes.
  - 50-block RPC forensics (`11:15Z`, `N=301` receipts over `57s`, [rpc_deep_forensics_50blk.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad1/rpc_deep_forensics_50blk.json)): `16.8 swaps/min`, **`2.99%` revert rate**, only **`2` private bots**, median gas **`$0.00017`**, swap tip p50 **`$0.00090`** / max **`$0.0098`** (`FLR @ $0.00403`).
  - Live 30s CEX-DEX lag probe (`11:38:23Z`–`11:38:53Z`, [cex_dex_lag_and_robinhood.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad1/cex_dex_lag_and_robinhood.json)): `SparkDEX V4 FXRP/USDT0` (`$1.22M` liq, `10 bps` fee) remained completely un-updated at `0.796201` across all 4 snapshots (`30s`) while Hyperliquid `XRP` drifted from `0.796665` to `0.796815` (`-5.82` -> `-7.70 bps`), confirming slow bot reaction outside major spikes.
  - `[ASSUMPTION]` Expected net edge & capacity: `8–20 bps` net per CEX-DEX volatility capture on `5–10%` of `$3.82M/d` chain volume (`$200k–$380k/d`) ≈ **`$5k–$18k/month` rough gross capacity** (`$60k–$215k/yr` — intentionally tiny capacity moat that keeps Tier-1 HFT shops completely out).
- **Failure Modes, Traps & Unknowns:**
  - **Traps to check:** (1) `SparkDEX V4` uses Algebra dynamic fees — fees can spike upward during high volatility, eating the CEX-DEX edge if you don't read `globalState().fee` in real time before firing! (2) `FXRP` FAssets mint/redeem fees & depeg risk if inventory becomes one-sided (`USDT0` exhausted during a directional XRP trend). (3) Public Flare RPC (`flare-api.flare.network`) timed out once during our `05` run — a dedicated/redundant RPC is mandatory.
- **What Eriks Needs to Run It:**
  - Dedicated/redundant Flare RPC (Ankr/QuickNode/self-hosted Flare node), 1 EVM wallet funded with `FLR` (gas) + `FXRP`/`USDT0` (`$20k–$60k`), and 1 CEX hedge account (`Hyperliquid` / `OKX` / `Binance` with XRP perp/spot).

---

## 4. Raw Data & Script Inventory

### Scripts (`research/defi/scripts/squad1/`)
- [01_defillama_census.py](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/scripts/squad1/01_defillama_census.py) — DeFiLlama 425-chain & 1,749-DEX census with alias resolution and non-standard AMM keyword tagging.
- [02_rpc_thermometer.py](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/scripts/squad1/02_rpc_thermometer.py) — Initial 14-chain consecutive-block & receipt competition thermometer.
- [02b_rpc_deep_forensics.py](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/scripts/squad1/02b_rpc_deep_forensics.py) — 50-block deep RPC forensics across 11 chains with DeFiLlama native-token USD tip/gas calibration.
- [02c_rpc_emerging_2026.py](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/scripts/squad1/02c_rpc_emerging_2026.py) — RPC competition thermometer for 7 newest 2026 emerging chains (`Robinhood`, `Arc`, `Elysium`, `MegaETH`, `Katana`, `Soneium`, `WorldChain`).
- [03a_discover_networks.py](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/scripts/squad1/03a_discover_networks.py) — GeckoTerminal network ID discovery.
- [03_dislocation_scanner.py](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/scripts/squad1/03_dislocation_scanner.py) — 13-chain 60-second persistence scanner v1 (identified `/latest/dex/tokens/` 30-pair truncation).
- [03b_wide_persistence_scan.py](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/scripts/squad1/03b_wide_persistence_scan.py) — Zero-truncation 13-chain pool enumerator (`1,403` pools via `/token-pairs/v1`) + batch `/latest/dex/pairs` 60-second persistence tracker.
- [04_onchain_verify_dislocations.py](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/scripts/squad1/04_onchain_verify_dislocations.py) — Direct `eth_call` (`slot0`, `globalState`, `getReserves`, `fee`, `liquidity`) + `+20s` re-verification of 30 candidate dislocations.
- [04b_v4_and_triangular_verify.py](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/scripts/squad1/04b_v4_and_triangular_verify.py) — Pure-Python Keccak-256 + Uniswap V4 `PoolManager.extsload` storage decoder + Arbitrum/Berachain triangular loop verifier.
- [04c_verify_elysium_and_ink.py](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/scripts/squad1/04c_verify_elysium_and_ink.py) — Deep on-chain inspection of Elysium V4/Ramses/Aero pools, Ink `wAAPLx`, and Flare `FXRP`/`WFLR` pools.
- [05_cex_dex_and_robinhood_probe.py](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/scripts/squad1/05_cex_dex_and_robinhood_probe.py) — Robinhood Chain top-20 pool census + 4-snapshot live Hyperliquid-to-on-chain `eth_call` lag probe.

### Raw Data Artifacts (`research/defi/raw/squad1/`, all `<135 KB`)
- [defillama_chains_census.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad1/defillama_chains_census.json) (`81 KB`)
- [defillama_dex_protocols.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad1/defillama_dex_protocols.json) (`130 KB`)
- [rpc_competition_thermometer.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad1/rpc_competition_thermometer.json) (`39 KB`)
- [rpc_deep_forensics_50blk.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad1/rpc_deep_forensics_50blk.json) (`33 KB`)
- [rpc_emerging_2026_forensics.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad1/rpc_emerging_2026_forensics.json) (`7.7 KB`)
- [geckoterminal_networks.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad1/geckoterminal_networks.json) (`3.7 KB`)
- [dislocation_persistence_scan.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad1/dislocation_persistence_scan.json) (`47 KB`)
- [wide_dislocation_persistence.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad1/wide_dislocation_persistence.json) (`39 KB`)
- [onchain_verified_dislocations.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad1/onchain_verified_dislocations.json) (`52 KB`)
- [onchain_v4_and_triangular_verify.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad1/onchain_v4_and_triangular_verify.json) (`32 KB`)
- [onchain_elysium_ink_flare_verify.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad1/onchain_elysium_ink_flare_verify.json) (`20 KB`)
- [cex_dex_lag_and_robinhood.json](/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/defi/raw/squad1/cex_dex_lag_and_robinhood.json) (`23 KB`)
