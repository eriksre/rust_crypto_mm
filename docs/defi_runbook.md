# DeFi Operator Runbook (`mm defi`)

Practical operator guide for testing, replaying, shadow-running, and micro-live operating the 4 DeFi strategies in `rust_crypto_mm` (`isolated_liquidator`, `hip3_cross_dex`, `erc4626_yield_arb`, `dln_evm_filler`).

> **Hard Safety & Operator Rules (from `AGENTS.md`):**
> - **Zero secrets in repo or CLI args:** Private keys and paid RPC API keys come strictly from environment variables. `mm defi probe-rpc`, logs, and errors automatically redact embedded RPC keys (`mm_defi_rpc::redact_url`).
> - **Mandatory live opt-in & `$40` loss cap:** `mm defi run` refuses to start without `--i-accept-live-risk`, a mandatory `--risk-config <PATH>`, real non-placeholder wallet/contract addresses, and `max_daily_loss_e8 <= 4_000_000_000` (`$40.00`, unless explicit `--allow-loss-cap-above-40` is passed).
> - **Early live sizing:** Start with `$500–$5,000` test capital and the shipped `$35.00` daily loss cap (`config/defi_risk_*.example.yaml`, counting both realized and mark-to-market unrealized losses). Size up only after live proof.
> - **Australian resident compliance:** Confirm legal and account eligibility for Australian residents before funding any venue — especially Hyperliquid HIP-3 synthetic equity perpetuals (`NVDA`, `MU`, `META`, `GOOGL`, `NBIS`, etc.), which may carry Australian derivative/CFD regulatory considerations.

---

## 1. Strategy Matrix & Honest Empirical Reality

All estimates below incorporate the post-review empirical corrections documented in [`research/defi/wave2_skeptic_and_selection.md`](../research/defi/wave2_skeptic_and_selection.md) (Section 6: H13).

| Strategy ID | Mechanism | Honest Empirical Reality (Post-H13 Review) | Starting Capital | Default Daily Loss Cap | Shadow-Mode Kill Criteria |
|---|---|---|---:|---:|---|
| **`isolated_liquidator`** | Atomic flash-loan liquidations on HyperEVM (`Morpho Blue` + `HyperLend`) and Monad (`Euler v2`, gated off by default) | **Contested, not uncompetitive:** HyperEVM 60d `>$500` Morpho forensics show **36 unique bots**, top-1 share `11.1%`, `HHI = 0.049` (similar to Base's 53 bots / `HHI 0.068`); the "2 bots" note only applied to `kHYPE/USD₮0`. Monad had only **`$2,824`** total 60d Morpho bonuses (12 bots) and **zero measured Euler liquidation logs** (`-32602` RPC range errors). The `$500k/mo` pool figure is `[ASSUMPTION]`, not measured. Gas `<7%` of `>$500` bonus on HyperEVM is real, so edge is execution speed + clean unwind, not lack of bots. | `$0` principal (flash-loaned) + `$500–$1,500` gas (`HYPE` / `MON`) | `$35.00` (`config/defi_risk_isolated_liquidator.example.yaml`) | Win-rate `<10%` on `>$500` liquidations over 14d shadow; gas share `>40%` across 10 events; `eth_call` unwind mismatch `>50 bps`; gas `>1.85M` |
| **`hip3_cross_dex`** | Cross-HIP-3-DEX (`xyz` ↔ `io` ↔ `para`) equity perp basis, funding carry, and passive making on Hyperliquid L1 | Basis (`+3.9–10.2 bps`) and funding spreads (`+18–30%` APR) persisted across live snapshots, **but the `0.90 bps` taker / `0.30 bps` maker `growthMode` fees remain `[ASSUMPTION]`** (measured Tier-0 core fees are `4.5 / 1.5 bps`). Strategy enforces full round-trip fees (`360 ppm` taker-taker / `300 ppm` maker-taker + `220 ppm` net edge = `580 / 520 ppm` gross). Isolated margin silos mean ±25% earnings gaps can liquidate one leg if under-buffered. | `$1,000–$5,000` test USDC (`$15k–$50k` target) across `xyz`/`io`/`para` + `30%` idle reserve | `$35.00` (`config/defi_risk_hip3_cross_dex.example.yaml`) | First `$10` live fill shows fees `>1.5 bps` taker or `>0.5 bps` maker; 7d cross-DEX funding `<8%` APR; 30s maker markout `< -1.0 bps`; `growthMode` disabled |
| **`erc4626_yield_arb`** | Ethereum Leg A: `strUSD` 7-day rolling Silo cooldown rotation across 7 weekday wallets (`≤$20k` cap). Leg B: honest **1× unlevered** Pendle v2 PT fixed carry + Morpho monitoring | `strUSD` (`StakedTrUSD`) had `$11.10M` (`20.22%` of TVL) in Silo redemptions and exposes `reportLoss()` (`5%` max daily haircut), `addToBlacklist()`, `seizeCooldown()` under a 24h-timelocked admin. Code now requires real live KyberSwap `USDC->strUSD` and `trUSD->USDC` quotes (zero hardcoded `+42 bps` spread) and removes fabricated Leg B leverage math. | `$1,000–$5,000` test USDC (`$15k–$50k` target; hard cap `strUSD <= $20k`) | `$35.00` (`config/defi_risk_erc4626_yield_arb.example.yaml`) | Live KyberSwap gross cycle spread `<20 bps` (`<10 bps` net above 4.5% carry); `silo/TVL > 35%`; `trUSD < $0.995`; `cooldownDuration > 604800s`; ANY drop in `convertToAssets`; Morpho util `>91.5%` >24h |
| **`dln_evm_filler`** | Pure-EVM 6-chain deBridge DLN (`Arb`, `Base`, `BSC`, `Poly`, `Avax`, `HyperEVM`) intent filling + post-confirmation Hyperliquid delta hedge + batched `sendBatchEvmUnlock` | Vanilla USDC-USDC explicit `TakerMargin` is only `~4 bps`. Headline cross-asset margins (`+40.0` to `+55.7 bps` on `USDC->ETH` fills) had `same_unit_margin_bps: null` in raw JSON and relied on an unrecorded spot ETH price, so real realized cross-asset edge must be verified in live shadow mode with synchronized live CEX prices and non-zero `unlock_execution_fee_wei`. | `$1,000–$5,000` test multi-chain inventory + Hyperliquid perp margin (`$15k–$50k` target) | `$35.00` (`config/defi_risk_dln_evm_filler.example.yaml`) | Shadow capture `<15%` of profitable `≥$250` orders at `+2s` delay; realized net margin `<5 bps` after hedge + batched unlock + rebalance over 7d shadow; any origin reorg/unclaimed-unlock incident |

---

## 2. Accounts, Wallets, RPC Keys & Environment Variables Checklist

Create **separate dedicated hot wallets** per strategy. Never reuse a primary cold wallet or store private keys in YAML files, shell history, or git.

### Required Environment Variables (by Strategy)

| Strategy | Env Var(s) | Purpose | Notes |
|---|---|---|---|
| **`isolated_liquidator`** | `DEFI_LIQUIDATOR_PRIVATE_KEY` | Single EOA signer (`--signer-key-env DEFI_LIQUIDATOR_PRIVATE_KEY`) | Must match `sender_wallet` in your live YAML. Fund with gas only (`HYPE` on HyperEVM; `MON` on Monad if enabled). |
| | `DEFI_HYPEREVM_HTTP_URLS`, `DEFI_HYPEREVM_WS_URLS` | Comma-separated paid HTTP/WS RPC endpoints | Optional (defaults to `rpc.hyperliquid.xyz/evm` + `rpc.purroofgroup.com`); paid endpoints prevent 429s. |
| | `DEFI_MONAD_HTTP_URLS` | Comma-separated Monad HTTP RPC endpoints | Optional if running HyperEVM-only. |
| **`hip3_cross_dex`** | `DEFI_HIP3_AGENT_KEY` | Hyperliquid L1 **trade-only API Agent** private key | Generate in Hyperliquid UI (cannot withdraw funds!). Default env var read from `agent_key_env`. |
| | `DEFI_HIP3_MAIN_ADDRESS` | Public main Hyperliquid account address | Used for operational reference / balance checks. |
| **`erc4626_yield_arb`** | `DEFI_YIELD_MAIN_KEY` | Ethereum main wallet key (`main_wallet_key_env`) | Must derive to `main_wallet` in your live YAML. |
| | `DEFI_YIELD_SLOT_0_KEY` .. `DEFI_YIELD_SLOT_6_KEY` | **7 distinct weekday slot EOA keys** (`slot_wallet_key_envs[0..6]`) | **All 7 keys are mandatory in live mode** and must match `slot_wallets[0..6]` so daily `cooldownShares()` never resets an earlier tranche's 7-day timer. |
| | `DEFI_ETH_HTTP_URLS`, `DEFI_ETH_WS_URLS` | Paid Ethereum mainnet HTTP/WS RPC URLs | MEV-protected submission uses `mev_protect_rpc_url` (`https://rpc.flashbots.net`, free, no API key). |
| **`dln_evm_filler`** | `DEFI_DLN_FILLER_PRIVATE_KEY` | Filler EOA signer (`--signer-key-env DEFI_DLN_FILLER_PRIVATE_KEY`) | Must match `filler_wallet == unlock_authority` in your live YAML. |
| | `DEFI_HIP3_AGENT_KEY` (or `--hl-agent-key-env`) | Hyperliquid API Agent key for post-fill perp delta hedges | Required whenever `hedge_venue: Hyperliquid`. |
| | `DEFI_{ARB,BASE,BSC,POLY,AVAX,HYPEREVM}_HTTP_URLS` | Per-chain HTTP RPCs | Recommended paid providers (Alchemy/QuickNode/dRPC) to avoid public rate limits. |
| | `DEFI_{BSC,POLY,AVAX}_MEV_PROTECT_URLS` | Private/MEV-protect RPC URLs for BSC, Polygon, Avalanche | Shipped DLN config enforces `BroadcastMode::MevProtectOnly` on BSC, Polygon, and Avalanche. |

> **AU Compliance Note (Hyperliquid HIP-3):** Before funding `hip3_cross_dex`, confirm as an Australian resident whether trading synthetic single-stock equity perpetuals (`NVDA`, `MU`, `META`, `GOOGL`, `NBIS`, etc.) on Hyperliquid HIP-3 DEXs complies with your legal/tax obligations and platform terms. Do not bypass any geo/access controls.

---

## 3. Copy-Paste Operator Commands

### 3.1 Build, Unit Tests, Replay Tests & Pure-Rust TLS Check

```bash
# Run full DeFi crate + CLI test suite
cargo test -p mm-defi-core -p mm-defi-evm -p mm-defi-rpc -p mm-defi-replay -p mm-defi-strategies -p mm-cli

# Strict clippy check
cargo clippy -p mm-defi-core -p mm-defi-evm -p mm-defi-rpc -p mm-defi-replay -p mm-defi-strategies -p mm-cli --all-targets -- -D warnings

# Verify zero OpenSSL / native-tls / aws-lc-sys
cargo tree -p mm-cli | grep -E "openssl-sys|native-tls|aws-lc-sys" || echo "CLEAN: pure-Rust rustls (ring) only"

# List all registered DeFi strategies
cargo run --release -p mm-cli -- defi list
```

### 3.2 Benchmark RPC & WS Racing (`mm defi probe-rpc`)

All URLs and error strings are automatically redacted so paid API keys never print to stdout/logs.

```bash
# HyperEVM HTTP + 2-way WS head race
cargo run --release -p mm-cli -- defi probe-rpc \
  --chain hyperevm \
  --http https://rpc.hyperliquid.xyz/evm,https://rpc.purroofgroup.com \
  --ws wss://rpc.purroofgroup.com,wss://hyperliquid.drpc.org \
  --seconds 15 --samples 10

# Ethereum mainnet HTTP probe
cargo run --release -p mm-cli -- defi probe-rpc \
  --chain ethereum \
  --http https://ethereum-rpc.publicnode.com,https://mainnet.gateway.tenderly.co \
  --seconds 10 --samples 10
```

### 3.3 Deterministic Offline Replays Across All 4 Strategies (`mm defi replay`)

```bash
# 1. Modular Lending Liquidator (HyperEVM + Monad)
cargo run --release -p mm-cli -- defi replay \
  --strategy isolated_liquidator \
  --config config/defi_isolated_liquidator.example.yaml \
  --risk-config config/defi_risk_isolated_liquidator.example.yaml \
  --input crates/defi-strategies/tests/fixtures/isolated_liquidator_replay.jsonl \
  --delays 0,1,2,5

# 2. Hyperliquid Cross-HIP-3-DEX Basis & Funding
cargo run --release -p mm-cli -- defi replay \
  --strategy hip3_cross_dex \
  --config config/defi_hip3_cross_dex.example.yaml \
  --risk-config config/defi_risk_hip3_cross_dex.example.yaml \
  --input crates/defi-strategies/tests/fixtures/hip3_cross_dex_replay.jsonl \
  --delays 0,1,2,5

# 3. Ethereum ERC-4626 strUSD + 1x Pendle PT Yield Arb
cargo run --release -p mm-cli -- defi replay \
  --strategy erc4626_yield_arb \
  --config config/defi_erc4626_yield_arb.example.yaml \
  --risk-config config/defi_risk_erc4626_yield_arb.example.yaml \
  --input crates/defi-strategies/tests/fixtures/erc4626_yield_arb_replay.jsonl \
  --delays 0,1,2,5

# 4. deBridge DLN 6-Chain EVM Intent Filler
cargo run --release -p mm-cli -- defi replay \
  --strategy dln_evm_filler \
  --config config/defi_dln_evm_filler.example.yaml \
  --risk-config config/defi_risk_dln_evm_filler.example.yaml \
  --input crates/defi-strategies/tests/fixtures/dln_evm_filler_replay.jsonl \
  --delays 0,1,2,5
```

### 3.4 Live Read-Only Shadow Mode (`mm defi shadow` — Zero Private Keys!)

Shadow mode polls real live endpoints, runs `GuardedDefiExecutor<PaperShadowExecutor>`, marks open paper positions to market, and prints `events`, `intents_emitted`, `accepted`, `rejected`, `estimated_pnl`, `realized_pnl`, `unrealized_pnl`, and `reject_breakdown`.

```bash
# 1. Hyperliquid Cross-HIP-3-DEX live shadow (polls api.hyperliquid.xyz/info)
cargo run --release -p mm-cli -- defi shadow \
  --strategy hip3_cross_dex \
  --config config/defi_hip3_cross_dex.example.yaml \
  --risk-config config/defi_risk_hip3_cross_dex.example.yaml \
  --poll-ms 2000 --seconds 60

# 2. HyperEVM + Monad Liquidator live shadow (HTTP Multicall3 + 2-way HyperEVM WS race)
cargo run --release -p mm-cli -- defi shadow \
  --strategy isolated_liquidator \
  --config config/defi_isolated_liquidator.example.yaml \
  --risk-config config/defi_risk_isolated_liquidator.example.yaml \
  --ws wss://rpc.purroofgroup.com,wss://hyperliquid.drpc.org \
  --poll-ms 2000 --seconds 60

# 3. Ethereum ERC-4626 strUSD + Pendle live shadow (pinned Multicall3 + KyberSwap + Pendle + Morpho)
cargo run --release -p mm-cli -- defi shadow \
  --strategy erc4626_yield_arb \
  --config config/defi_erc4626_yield_arb.example.yaml \
  --risk-config config/defi_risk_erc4626_yield_arb.example.yaml \
  --poll-ms 12000 --seconds 120

# 4. deBridge DLN live shadow (DLN stats API + Hyperliquid/Binance mids + gate fee RPC reads)
cargo run --release -p mm-cli -- defi shadow \
  --strategy dln_evm_filler \
  --config config/defi_dln_evm_filler.example.yaml \
  --risk-config config/defi_risk_dln_evm_filler.example.yaml \
  --poll-ms 3000 --seconds 60
```

### 3.5 Micro-Live Execution (`mm defi run` — After Passing Section 4 Gates!)

First copy the relevant `config/defi_<strategy>.example.yaml` and `config/defi_risk_<strategy>.example.yaml` to untracked local files (e.g., `config/local/`), replace all placeholder addresses with your real deployed contract and EOA addresses, export your signer env var(s), and run with `--i-accept-live-risk`:

```bash
# Example: Micro-live Hyperliquid Cross-HIP-3-DEX (with $35 hard daily loss cap)
export DEFI_HIP3_AGENT_KEY="0x..."
cargo run --release -p mm-cli -- defi run \
  --strategy hip3_cross_dex \
  --config config/local/defi_hip3_cross_dex.yaml \
  --risk-config config/local/defi_risk_hip3_cross_dex.yaml \
  --hl-agent-key-env DEFI_HIP3_AGENT_KEY \
  --poll-ms 1000 \
  --i-accept-live-risk

# Example: Micro-live Isolated Liquidator (ONLY after FlashLiquidator.sol fork test & deploy)
export DEFI_LIQUIDATOR_PRIVATE_KEY="0x..."
cargo run --release -p mm-cli -- defi run \
  --strategy isolated_liquidator \
  --config config/local/defi_isolated_liquidator.yaml \
  --risk-config config/local/defi_risk_isolated_liquidator.yaml \
  --signer-key-env DEFI_LIQUIDATOR_PRIVATE_KEY \
  --expected-wallet 0xYOUR_LIQUIDATOR_EOA \
  --poll-ms 1000 \
  --i-accept-live-risk
```

Press `Ctrl-C` (or send `SIGTERM`) for graceful shutdown — the runner automatically triggers `emergency_cancel_pending` across all required chains before exiting.

---

## 4. Mandatory Pre-Live Verification Gates (Complete BEFORE Funding Real Money)

Unit tests, replay fixtures, and wiremock tests prove code invariants, **not** live contract or fee behavior on mainnet. Complete every gate below before moving any strategy from `shadow` to `run`:

1. **`isolated_liquidator` — Forked-Chain Contract Simulation & Deployment:**
   - Run an Anvil/Foundry forked-chain test against real HyperEVM (`999`) contracts (`MorphoBlue` + `HyperLendPool` + Algebra/UniV3 unwind pools) verifying `contracts/FlashLiquidator.sol` succeeds end-to-end with share-based Morpho liquidation (`seizedAssets = 0, repaidShares = borrowShares`) and stays `< 1.8M` gas.
   - Verify whether HyperLend charges a non-zero reserve protocol fee on target collateral reserves (`UBTC`, `WHYPE`, `wstHYPE`).
   - Deploy `FlashLiquidator.sol` to HyperEVM and configure the real deployed address + real unwind pool addresses (removing all `0x1111...`/`0x2222...`/`0x3333...`/`0x4444...` placeholders).
   - **Keep `allow_unverified_euler: false`** until the Monad Euler v2 EVC path (`enableController` + `convertToShares` min-yield) passes a live Monad forked-chain test.

2. **`hip3_cross_dex` — `$10` Live Fee & AU Eligibility Check:**
   - Confirm Australian resident regulatory/access compliance for HIP-3 equity perpetuals.
   - Execute one `$10` live test fill on a `growthMode = "enabled"` pair (`xyz:NVDA` or `io:NVDA`) and inspect actual charged fees vs `userFees`. Confirm whether effective fees are `0.90 / 0.30 bps` (`[ASSUMPTION]`) or `4.5 / 1.5 bps` (base Tier-0). If fees exceed `1.5 bps` taker / `0.5 bps` maker, update `growth_taker_fee_ppm` / `growth_maker_fee_ppm` or halt the strategy.
   - Verify live `szDecimals` and order acceptance against Hyperliquid's 5-sig-fig wire rules.

3. **`erc4626_yield_arb` — Live Quote & `strUSD` Cooldown Verification:**
   - Run `mm defi shadow --strategy erc4626_yield_arb` against live Ethereum RPC + KyberSwap + Pendle SDK + Morpho GraphQL for at least 24–72h to verify real executable `USDC -> strUSD` and `trUSD -> USDC` spreads (never assume `+42 bps` persists).
   - Verify `StakedTrUSD` cooldown timer behavior on-chain (confirm whether calling `cooldownShares` twice from the same EOA resets `cooldownEnd`) and confirm Silo redemption ratio (`< 35%`) before funding all 7 weekday slot wallets (`DEFI_YIELD_SLOT_0_KEY..6`).
   - Verify `PT-fxSAVE` / `PT-reUSD` / `PT-siUSD` Pendle SDK quote-derived APY matches API implied APY within `100 bps`.

4. **`dln_evm_filler` — Shadow Margin, `executionFee` & Source-Chain Claim Verification:**
   - Run `mm defi shadow --strategy dln_evm_filler` with live CEX prices and live per-chain RPCs for 48–72h to measure real cross-asset margins (replacing the unrecorded ETH-price `same_unit_margin_bps: null` estimates from Wave 2).
   - Execute one small micro-live fill + `sendBatchEvmUnlock` on a cheap corridor (e.g. Base/Arbitrum) to confirm: (a) what minimum `unlock_execution_fee_wei` causes deBridge keepers to claim on the source chain automatically, (b) whether `takeOrders(orderId)` returns 3 or 4 ABI fields on live `DlnDestination`, and (c) that `MevProtectOnly` RPCs are configured and healthy for BSC, Polygon, and Avalanche before enabling those chains.
