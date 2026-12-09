# DeFi Operator Runbook (`mm defi`)

Practical operator guide and honest live-readiness status for the 4 DeFi strategies in `rust_crypto_mm` (`isolated_liquidator`, `hip3_cross_dex`, `erc4626_yield_arb`, `dln_evm_filler`).

> **Current Status (Post-Round-2 Adversarial Review & Wave 5 Safety Lockdown):**
> - **DO NOT FUND LIVE ACCOUNTS YET.** Offline unit tests, deterministic replays (`mm defi replay`), RPC benchmarks (`mm defi probe-rpc`), and read-only live shadow runs (`mm defi shadow`) are ready to run today with zero private keys.
> - **Live `mm defi run` is NOT yet cleared for real capital** until the strategy-specific engineering gates in **Section 1B / Section 4** are closed and verified on forked chains or testnets.
> - **Important live-accounting caveat:** In live mode today, `DefiRiskGuard` state is in-memory per process (resets on restart) and live Hyperliquid/EVM executors record fees and gas only (not live mark-to-market price PnL). Treat the shipped `$35.00` cap as a **per-process gas-and-fee kill switch** until live MTM accounting and persistent daily risk state are implemented.

---

## 1. Honest Readiness Split: Ready Today vs. Remaining Pre-Live Gates

### 1A. Ready to Run Today (Zero Private Keys Required)

| Capability | Command | What Is Verified Today |
|---|---|---|
| **Full unit, math & executor mock tests** | `cargo test -p mm-defi-core -p mm-defi-evm -p mm-defi-rpc -p mm-defi-replay -p mm-defi-strategies -p mm-cli` | Fixed-point math, Morpho downward `minSeizedCollateral` + `25 bps` flash buffer + collateral-capped rejection, risk-reducing exit bypass under halt, Hyperliquid resting/partial/empty-status handling, Pendle expired-market skip, Hardhat/Anvil address blacklists, ABI codecs, wiremock RPC/executor tests. |
| **Deterministic offline replays** | `mm defi replay --strategy <ID> --config ... --risk-config ... --input ... --delays 0,1,2,5` | End-to-end strategy + `DefiRiskGuard` + `PaperShadowExecutor` delay sensitivity across all 4 strategies with shipped `$5,000` / `$35` risk YAMLs (and `$0`-principal atomic flash-loan limits for `isolated_liquidator`). |
| **Live RPC & WS race benchmarks** | `mm defi probe-rpc --chain <CHAIN> --http ... --ws ...` | Real `eth_blockNumber`, Multicall3 `eth_call`, and N-way `eth_subscribe("newHeads")` race latency with automatic API-key URL redaction. |
| **Live read-only shadow runs** | `mm defi shadow --strategy <ID> --config ... --risk-config ...` | Live read-only polling against real public/paid endpoints with `PaperShadowExecutor` (zero signing keys, zero broadcasts). Note: paper mode fills post-only orders optimistically and does not mark EVM inventory to market; treat shadow metrics as upper-bound telemetry, not live PnL proof. |

### 1B. Remaining Pre-Live Engineering Gates Before Funding Real Money

Nothing in the DeFi stack has executed against live mainnet contracts or testnets yet; every executor path is currently verified only against `wiremock`. Complete every gate for a strategy before funding real capital:

| Strategy | Wave 5 Safety Lockdowns Already Enforced | Remaining Engineering & Verification Gates Before Live Capital |
|---|---|---|
| **`isolated_liquidator`** *(safest atomic path once gated)* | Rejects placeholder & Hardhat/Anvil dev addresses; requires non-empty `watched_borrowers`; verifies on-chain bytecode via `eth_getCode(executor_contract)` (prevents EOA trap); Morpho `minSeizedCollateral` uses downward share math + `2 bps` (min `2 wei`) tolerance; rejects collateral-capped Morpho positions cleanly (`rejected_collateral_capped`); `25 bps` free Morpho flash-loan buffer; `allow_unverified_euler: false`. | 1. **Forked-chain contract test:** Run Anvil/Foundry fork tests of `contracts/FlashLiquidator.sol` against real HyperEVM (`999`) `MorphoBlue`, `HyperLendPool`, and Algebra/UniV3 unwind pools (including idle-market accrual, small-position rounding, and `< 1.8M` gas).<br>2. **Borrower discovery / indexer:** Populate real monitored borrowers (`watched_borrowers` is intentionally empty in the shipped YAML) or wire an on-chain borrower indexer.<br>3. **Unwind & fee audit:** Check HyperLend reserve protocol fees on `UBTC`/`WHYPE`/`wstHYPE`, add Monad price feed if enabling Monad, and deploy real `FlashLiquidator.sol`. Keep `allow_unverified_euler: false` until Monad Euler v2 passes a forked-chain test. |
| **`hip3_cross_dex`** | `allow_maker_taker: false` by default (taker-taker IOC-only until resting/cancel/fill-stream lifecycle is built); conservative Tier-0 base fees (`450 / 150 ppm` = `4.5 / 1.5 bps`) in shipped YAML; `LiveHyperliquidExecutor` fails loudly on empty `statuses`, never reports `resting` as `Confirmed`, and explicitly flags partial IOC fills instead of misreporting full fills; risk-reducing exits bypass halt & Gate 8; risk YAML capped at `$5,000` notional / `$5,000` inventory / `$35` daily loss. | 1. **Live MTM & persistent risk state:** Mark live Hyperliquid positions to market from clearinghouse account state, realize close PnL (not just fees), release guard inventory reservations on close, and persist daily loss/gas/halt state across restarts.<br>2. **Graceful exit & reconciliation:** Cancel resting Hyperliquid orders and flatten or explicitly hand off open legs on halt / `Ctrl-C` / `--seconds`, reconcile live account positions at startup, call `startup_leverage_actions`, and wire real `set_position_side` + real earnings calendar feed.<br>3. **Hyperliquid testnet & `$10` fee check:** Add a Hyperliquid testnet URL/flag path, run end-to-end on testnet, then verify actual realized fees on one controlled `$10` fill (`90 / 30 ppm` growthMode remains `[ASSUMPTION]`).<br>4. **AU regulatory check:** Confirm Australian resident legal/tax eligibility for Hyperliquid HIP-3 synthetic single-stock equity perpetuals (`NVDA`, `MU`, `META`, `GOOGL`, `NBIS`) before funding. |
| **`erc4626_yield_arb`** | Skips individual expired or 404/API-missing Pendle markets with structured `warn!` (fixes `PT-siUSD-7JAN2027` expiry cliff without blocking Leg A `strUSD` unstakes); rejects placeholder & Hardhat/Anvil addresses; requires all 8 distinct keys (main + 7 weekday slots); risk-reducing unstakes/deleverages bypass halt & Gate 8; risk YAML capped at `$5,000` notional / `$5,000` inventory / `$35` daily loss. | 1. **Per-wallet exit calldata from `balanceOf`:** Build `trUSD -> USDC` exit swap calldata and cooldown/redeem amounts per slot wallet from on-chain `balanceOf` instead of reusing today's slot wallet & quote clip.<br>2. **ERC-20 approvals:** Add explicit bounded ERC-20 approval transactions (or documented pre-run bounded approval script) for KyberSwap/Pendle/Morpho routers — none are sent automatically today.<br>3. **On-chain contract & quorum checks:** Verify `StakedTrUSD.cooldownShares` reset semantics on-chain, verify Pendle `redeemPyToToken` routing on a fork, pin Multicall3 reads to a quorum head (not single fastest responder), and feed live ETH/USD prices into `DefiRiskGuard` for realized gas accounting. |
| **`dln_evm_filler`** *(live execution hard-refused at startup)* | `mm defi run --strategy dln_evm_filler` is **unconditionally refused at startup (C-B safety gate)**; `DlnEvmFillerConfig` defaults wallets to `Address::ZERO` (fails loudly if unset), blacklists all 10 Hardhat/Anvil dev addresses, and requires `unlock_beneficiary == filler_wallet` in `validate_for_live()`; unlock retry backoff uses monotonic time (`min_unlock_retry_interval_ns = 15s`, never freezes on unchanged head); risk YAML capped at `$5,000` notional / `$5,000` inventory / `$35` daily loss. | 1. **Real per-chain finalized/safe feeds:** Replace the stats-API poller's synthetic block numbers/hashes/base fees with real per-chain WS+HTTP `newHeads` (`safe`/`finalized`) and on-chain `DlnSource` `CreatedOrder` log feeds.<br>2. **Transaction certainty & unlock resilience:** Add an "outcome unknown" state before declaring EVM/HL timeouts dropped/rejected, persist the unlock queue across restarts, quarantine bad order IDs on batch unlock failure, and implement source-chain `claimBatchUnlock` (or verify keeper `unlock_execution_fee_wei` live).<br>3. **Hyperliquid hedge precision:** Round DLN hedge sizes to per-asset `szDecimals` in `LiveHyperliquidExecutor` and halt new cross-asset fills if a hedge is abandoned. |

---

## 2. Strategy Matrix & Honest Empirical Reality

All empirical notes below incorporate the post-Wave-2 skepticism audit ([`research/defi/wave2_skeptic_and_selection.md`](../research/defi/wave2_skeptic_and_selection.md), Section 6: H13) and Round-2 adversarial code review:

| Strategy ID | Mechanism | Honest Empirical Reality | Starting Capital (Post-Gates) | Shipped Risk YAML Caps | Shadow-Mode Kill Criteria |
|---|---|---|---:|---:|---|
| **`isolated_liquidator`** | Atomic flash-loan liquidations on HyperEVM (`Morpho Blue` + `HyperLend`) and Monad (`Euler v2`, gated off by default) | **Contested, not uncompetitive:** HyperEVM 60d `>$500` Morpho forensics show **36 unique bots**, top-1 share `11.1%`, `HHI = 0.049` (similar to Base's 53 bots / `HHI 0.068`); the "2 bots" note only applied to `kHYPE/USD₮0`. Monad had only `$2,824` total 60d Morpho bonuses and zero measured Euler liquidation logs. Gas `<7%` of `>$500` bonus on HyperEVM is real, so edge is execution speed + clean unwind. | `$0` principal (flash-loaned) + `$500–$1,500` gas (`HYPE`) | `$250k` atomic flash notional (`$0` principal), `$500` inv, `$35.00` daily loss | Win-rate `<10%` on `>$500` liquidations over 14d shadow; gas share `>40%` across 10 events; `eth_call` unwind mismatch `>50 bps`; gas `>1.85M` |
| **`hip3_cross_dex`** | Cross-HIP-3-DEX (`xyz` ↔ `io` ↔ `para`) equity perp basis & funding carry on Hyperliquid L1 (taker-taker IOC-only by default) | Basis (`+3.9–10.2 bps`) and funding spreads (`+18–30%` APR) persisted across snapshots, **but `0.90 / 0.30 bps` `growthMode` fees remain `[ASSUMPTION]`**. Shipped config defaults to conservative measured Tier-0 fees (`450 / 150 ppm` = `4.5 / 1.5 bps`, requiring `20.2 bps` gross cross for taker-taker). Maker-taker mode is disabled by default (`allow_maker_taker: false`). | `$1,000–$5,000` test USDC across `xyz`/`io`/`para` + `30%` idle reserve | `$5,000` max tx, `$5,000` max inv, `$35.00` daily loss | First `$10` live fill shows fees `>1.5 bps` taker or `>0.5 bps` maker; 7d cross-DEX funding `<8%` APR; `growthMode` disabled |
| **`erc4626_yield_arb`** | Ethereum Leg A: `strUSD` 7-day rolling Silo cooldown rotation across 7 weekday wallets. Leg B: **1× unlevered** Pendle v2 PT fixed carry + Morpho monitoring | `strUSD` (`StakedTrUSD`) had `$11.10M` (`20.22%` of TVL) in Silo redemptions and exposes `reportLoss()` (`5%` max daily haircut), `addToBlacklist()`, `seizeCooldown()` under a 24h-timelocked admin. Collector requires live KyberSwap quotes (zero hardcoded `+42 bps` spread) and skips expired/404 Pendle markets individually. | `$1,000–$5,000` test USDC (hard strategy cap `strUSD <= $20k`) | `$5,000` max tx, `$5,000` max inv, `$35.00` daily loss | Live KyberSwap gross cycle spread `<20 bps` (`<10 bps` net above 4.5% carry); `silo/TVL > 35%`; `trUSD < $0.995`; `cooldownDuration > 604800s`; ANY drop in `convertToAssets` |
| **`dln_evm_filler`** | Pure-EVM 6-chain deBridge DLN (`Arb`, `Base`, `BSC`, `Poly`, `Avax`, `HyperEVM`) intent filling + post-confirmation Hyperliquid delta hedge + batched `sendBatchEvmUnlock` | Vanilla USDC-USDC explicit `TakerMargin` is `~4 bps`. Headline cross-asset margins (`+40.0` to `+55.7 bps` on `USDC->ETH`) had `same_unit_margin_bps: null` and relied on an unrecorded spot ETH price. **Live `mm defi run` is hard-blocked at startup** until real finalized block/log feeds replace the stats-API poller. | `$1,000–$5,000` test multi-chain inventory + HL perp margin *(gated)* | `$5,000` max tx, `$5,000` max inv, `$35.00` daily loss | Shadow capture `<15%` of profitable `≥$250` orders at `+2s` delay; realized net margin `<5 bps` after hedge + batched unlock + rebalance over 7d shadow |

---

## 3. Copy-Paste Commands Ready to Run Today

### 3.1 Build, Unit Tests, Clippy & Pure-Rust TLS Verification

```bash
# Run full DeFi crate + CLI test suite
cargo test -p mm-defi-core -p mm-defi-evm -p mm-defi-rpc -p mm-defi-replay -p mm-defi-strategies -p mm-cli

# Strict clippy check across all targets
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

# 2. Hyperliquid Cross-HIP-3-DEX Basis & Funding (conservative 450/150 ppm base fees, IOC-only)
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

Shadow mode polls real live endpoints, runs `GuardedDefiExecutor<PaperShadowExecutor>`, and prints `events`, `intents_emitted`, `accepted`, `rejected`, `estimated_pnl`, `realized_pnl`, `unrealized_pnl`, and `reject_breakdown`.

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

# 4. deBridge DLN live shadow (read-only stats API + Hyperliquid/Binance mids + gate fee RPC reads)
cargo run --release -p mm-cli -- defi shadow \
  --strategy dln_evm_filler \
  --config config/defi_dln_evm_filler.example.yaml \
  --risk-config config/defi_risk_dln_evm_filler.example.yaml \
  --poll-ms 3000 --seconds 60
```

---

## 4. Environment Variables & Future Micro-Live Pre-Flight Reference

> **Hard Safety Rules (from `AGENTS.md`):**
> - **Zero secrets in repo or CLI args:** Private keys and paid RPC API keys come strictly from environment variables. Never reuse a primary cold wallet or any well-known Hardhat/Anvil dev account (`0xf39F...` through `0xa0Ee...` are hard-blacklisted in code).
> - **Mandatory live opt-in & `$40` loss cap:** `mm defi run` refuses to start without `--i-accept-live-risk`, a mandatory `--risk-config <PATH>`, real non-placeholder / non-Anvil addresses, and `max_daily_loss_e8 <= 4_000_000_000` (`$40.00`, unless explicit `--allow-loss-cap-above-40` is passed).
> - **Australian resident compliance:** Confirm legal and account eligibility for Australian residents before funding any venue — especially Hyperliquid HIP-3 synthetic equity perpetuals (`NVDA`, `MU`, `META`, `GOOGL`, `NBIS`, etc.).
> - **Operator sign-off required:** Explicit sign-off from Eriks is required before running `mm defi run` on funded accounts, and ONLY after the strategy's Section 1B gates are closed.

### Environment Variables Reference (Once Section 1B Gates Are Closed)

| Strategy | Env Var(s) | Purpose | Live Pre-Flight Enforcement |
|---|---|---|---|
| **`isolated_liquidator`** | `DEFI_LIQUIDATOR_PRIVATE_KEY` | Single EOA signer (`--signer-key-env`) | Must match `sender_wallet`, must not be placeholder/Anvil, `watched_borrowers` must be non-empty, and `eth_getCode(executor_contract)` must return deployed bytecode (`len > 0`). |
| | `DEFI_HYPEREVM_HTTP_URLS`, `DEFI_HYPEREVM_WS_URLS` | Comma-separated paid HTTP/WS RPCs | Optional overrides over public defaults. |
| **`hip3_cross_dex`** | `DEFI_HIP3_AGENT_KEY` | Hyperliquid L1 **trade-only API Agent** key | Cannot withdraw funds; `allow_maker_taker` defaults to `false`; fees default to conservative `450/150 ppm`. |
| | `DEFI_HIP3_MAIN_ADDRESS` | Public main Hyperliquid account address | Operational reference / balance reconciliation. |
| **`erc4626_yield_arb`** | `DEFI_YIELD_MAIN_KEY`, `DEFI_YIELD_SLOT_0_KEY..6` | Main wallet + **7 distinct weekday slot EOAs** | All 8 keys are mandatory and verified against configured addresses; placeholder & Anvil addresses are rejected. |
| | `DEFI_ETH_HTTP_URLS`, `DEFI_ETH_WS_URLS` | Paid Ethereum mainnet HTTP/WS RPCs | MEV-protected submission uses `mev_protect_rpc_url` (`https://rpc.flashbots.net`). |
| **`dln_evm_filler`** | *(Live `mm defi run` currently hard-blocked)* | Gated at startup by C-B safety gate | Use `mm defi replay` and `mm defi shadow` only until real finalized/safe per-chain head & `CreatedOrder` log feeds replace the stats-API poller. |
