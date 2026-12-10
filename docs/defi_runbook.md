# DeFi Operator Runbook (`mm defi`)

Practical operator guide and honest live-readiness status for the 4 DeFi strategies in `rust_crypto_mm` (`isolated_liquidator`, `hip3_cross_dex`, `erc4626_yield_arb`, `dln_evm_filler`).

> **Current Status (Wave 6: Tracks 1–3 merged + startup borrower discovery wired):**
> - **DO NOT FUND LIVE ACCOUNTS YET.** Explicit operator (Eriks) sign-off is still required, and no executor has sent a transaction to mainnet or a testnet. Offline tests, replays (`mm defi replay`), RPC benchmarks (`mm defi probe-rpc`), read-only shadow runs (`mm defi shadow`) and the liquidator's Foundry fork tests run today with zero private keys.
> - **`dln_evm_filler` is `NO-GO` for permissionless filling** (Track 1, [Section 5.1](#51-track-1--shadow-evaluation-hip3_cross_dex--dln_evm_filler)): `106 / 107` (`99.07%`) orders are locked to an exclusive `allowedTakerDst`, leaving `$0–$15/mo`. `mm defi run --strategy dln_evm_filler` stays hard-refused.
> - **`hip3_cross_dex` (funding carry KILLED by operator `2026-12-10`; pure fast-turn basis only if `0.9/0.3 bps` holds):** Funding-rate carry is parked (too capital-intensive for `~20%` APR and needs a dedicated multi-account funding/liquidation engine). That kills Scenario A (`4.5/1.5 bps` Tier-0 fees, where TT basis is `0%` on `26/27` pairs). Only pursue `hip3_cross_dex` if a single `$10` live fill confirms `growthMode` `0.9/0.3 bps` fees AND the exit rule is flipped from funding-hold to immediate basis convergence. Live-hardening code (durable `$35` halt, live MTM, cancel + flatten, `--testnet`) remains intact (Track 2, [Section 5.2](#52-track-2--hip3_cross_dex-live-hardening)).
> - **`isolated_liquidator`**'s `FlashLiquidator.sol` passes `13 / 13` live-HyperEVM fork tests, and `shadow` / `run` discover risky borrowers at startup (Track 3 + Wave 6, [Section 5.3](#53-track-3--isolated_liquidator-readiness)). Next gates: deploy the contract, fund gas, and replace the placeholder UBTC / wstHYPE unwind pools.
> - **Live accounting:** `mm defi run` persists daily loss, gas burn and the HALT latch across restarts for every strategy (`--risk-state-file`, `flock`-locked). Price mark-to-market exists only for Hyperliquid positions (`hip3_cross_dex`, polled every `2s`); EVM strategies book gas and realized outcomes only (the liquidator is atomic and holds nothing between blocks; `erc4626_yield_arb` holds inventory that is **not** marked to market).

---

## 1. Honest Readiness Split: Ready Today vs. Remaining Pre-Live Gates

### 1A. Ready to Run Today (Zero Private Keys Required)

| Capability | Command | What Is Verified Today |
|---|---|---|
| **Full unit, math & executor mock tests** | `cargo test -p mm-defi-core -p mm-defi-evm -p mm-defi-rpc -p mm-defi-replay -p mm-defi-strategies -p mm-cli` | `233` passed, `0` failed, `2` ignored (the ignored two hit live networks) on 2026-12-10. Covers fixed-point math; Morpho exact-repay (`onMorphoLiquidate`) and seize-by-assets calldata; HyperLend protocol-fee sizing; Algebra Integral 6-word `globalState` decoding; durable risk state + exit `42` on a halted restart; HIP-3 MTM, startup reconcile and 3-round flatten against a local Hyperliquid double; borrower discovery against a fake HyperEVM node, both in the strategy crate and end to end through `mm defi shadow` / `mm defi run` startup. |
| **Liquidator contract fork tests** | `forge test -vv --fork-url https://rpc.purroofgroup.com` ([Section 3.5](#35-flashliquidatorsol-live-hyperevm-fork-tests)) | `13 / 13` pass against live HyperEVM Morpho Blue, HyperLend, Algebra Integral and Uniswap V3 state (re-run 2026-12-10, table in [Section 5.3](#53-track-3--isolated_liquidator-readiness)). |
| **Deterministic offline replays** | `mm defi replay --strategy <ID> --config ... --risk-config ... --input ... --delays 0,1,2,5` | End-to-end strategy + `DefiRiskGuard` + `PaperShadowExecutor` delay sensitivity across all 4 strategies with shipped `$5,000` / `$35` risk YAMLs (and `$0`-principal atomic limits for `isolated_liquidator`). |
| **Live RPC & WS race benchmarks** | `mm defi probe-rpc --chain <CHAIN> --http ... --ws ...` | Real `eth_blockNumber`, Multicall3 `eth_call`, and N-way `eth_subscribe("newHeads")` race latency with automatic API-key URL redaction. |
| **Live read-only shadow runs** | `mm defi shadow --strategy <ID> --config ... --risk-config ...` | Live read-only polling against real public/paid endpoints with `PaperShadowExecutor` (zero signing keys, zero broadcasts). `isolated_liquidator` discovers risky HyperEVM borrowers first. Paper mode fills post-only orders optimistically and does not mark EVM inventory to market; treat shadow metrics as upper-bound telemetry, not live PnL proof. |

### 1B. Remaining Pre-Live Engineering Gates Before Funding Real Money

No executor has broadcast to mainnet or a testnet yet. `FlashLiquidator.sol` has run against forked live HyperEVM state; every Rust executor path is verified only against local doubles (`wiremock`). Complete every gate for a strategy, then get Eriks's sign-off, before funding it:

| Strategy | Safety Lockdowns Already Enforced | Remaining Engineering & Verification Gates Before Live Capital |
|---|---|---|
| **`isolated_liquidator`** *(closest to live)* | Rejects placeholder & Hardhat/Anvil dev addresses and placeholder unwind pools; verifies `eth_getCode(executor_contract)` is non-empty (EOA trap); Morpho repays inside Morpho's own `onMorphoLiquidate` callback (exact repay, no flash loan, no repay buffer) and seizes **all** collateral of collateral-capped positions by assets; HyperLend sizing nets the `10%` liquidation protocol fee and a live `getConfiguration` drift check refuses the market loudly; HyperEVM `1.8M` small-block gas cap; startup borrower discovery, and `mm defi run` refuses to start if `watched_borrowers` is still empty afterwards; `allow_unverified_euler: false` (also refused by `validate_for_live`). | 1. **Deploy & fund:** deploy `contracts/FlashLiquidator.sol` on HyperEVM, put its address in `executor_contract` and your EOA in `sender_wallet`, fund `HYPE` gas.<br>2. **Placeholder routes:** the shipped UBTC (`0x3333…`) and wstHYPE (`0x4444…`) unwind pools are placeholders, so `validate_for_live` refuses the shipped YAML; add real pools or drop those markets.<br>3. **Borrower refresh:** discovery runs once at startup; a borrower who turns risky later is missed until the next restart. Restart on a schedule or add periodic re-discovery before long unattended runs.<br>4. **Seed retirement:** the Morpho GraphQL seed loses its fields on `2027-01-31`; on-chain `Borrow` logs (via `log_rpc_urls`) are the durable source.<br>5. **Monad:** keep `allow_unverified_euler: false` until Euler v2 passes a forked-chain test. |
| **`hip3_cross_dex`** | `allow_maker_taker: false` (taker-taker IOC only); conservative Tier-0 fees (`450 / 150 ppm` = `4.5 / 1.5 bps`); **durable `$35` cap + HALT latch** (`--risk-state-file`, `flock`-locked, exit `42` on a halted restart; the per-experiment loss is the worse of the ledger loss and the venue equity drawdown from the first flat startup, and never resets at `00:00 UTC`); **live MTM every `2s`** from `clearinghouseState` (a dark account feed halts; account equity catches liquidation, ADL and funding/fee drain that no fill reports); **startup reconcile** (cancel resting orders, flatten leftovers, set `2×` isolated leverage before a coin reaches the strategy); **cancel + 3-round reduce-only IOC flatten** (`20 / 50 / 100 bps`) on halt / Ctrl-C / `--seconds` / step error — the cancel succeeds only once `openOrders` shows none, the flatten bypasses the rate window and waits for unresolved orders to be booked, and a failed cancel or open positions after round 3 latch HALT (exit `42`, first halt reason kept); a pair's second leg is sent only after the first filled in full, and a partially filled entry is flattened at its filled size; `--testnet`; orders carry a `cloid` and unknown or unreadable outcomes reconcile via `orderStatus`. | 1. **Testnet response-shape check:** run `--testnet` end to end and confirm the real Hyperliquid `clearinghouseState`, `orderStatus` and `isBuy` reply shapes match the parser — today they are tested only against hand-written mocks.<br>2. **`$10` fee check:** verify actual realized fees on one controlled `$10` mainnet fill (`90 / 30 ppm` growthMode remains `[ASSUMPTION]`).<br>3. **AU legal sign-off:** zero-KYC AU access works (`HTTP 200`), but HIP-3 equity perps are unlicensed offshore derivatives under ASIC rules ([Section 5.1](#51-track-1--shadow-evaluation-hip3_cross_dex--dln_evm_filler)). |
| **`erc4626_yield_arb`** | Skips individual expired or 404/API-missing Pendle markets with structured `warn!`; rejects placeholder & Hardhat/Anvil addresses; requires all 8 distinct keys (main + 7 weekday slots); risk-reducing unstakes/deleverages bypass halt & Gate 8; risk YAML capped at `$5,000` notional / `$5,000` inventory / `$35` daily loss. | 1. **Per-wallet exit calldata from `balanceOf`:** Build `trUSD -> USDC` exit swap calldata and cooldown/redeem amounts per slot wallet from on-chain `balanceOf` instead of reusing today's slot wallet & quote clip.<br>2. **ERC-20 approvals:** Add explicit bounded ERC-20 approval transactions (or documented pre-run bounded approval script) for KyberSwap/Pendle/Morpho routers — none are sent automatically today.<br>3. **On-chain contract & quorum checks:** Verify `StakedTrUSD.cooldownShares` reset semantics on-chain, verify Pendle `redeemPyToToken` routing on a fork, pin Multicall3 reads to a quorum head (not single fastest responder), and feed live ETH/USD prices into `DefiRiskGuard` for realized gas accounting. |
| **`dln_evm_filler`** *(`NO-GO`; live execution hard-refused at startup)* | `mm defi run --strategy dln_evm_filler` is **unconditionally refused at startup (C-B safety gate)**; wallets default to `Address::ZERO` (fails loudly if unset); Hardhat/Anvil addresses blacklisted; `unlock_beneficiary == filler_wallet` required. | **Strategy is `NO-GO` for permissionless filling** (Track 1): `99.07%` of orders are exclusive to another taker, so the engineering gates below only matter if deBridge onboards us as an exclusive RFQ solver.<br>1. Real per-chain finalized/safe head + `DlnSource` `CreatedOrder` log feeds instead of the stats-API poller.<br>2. "Outcome unknown" transaction state, persisted unlock queue, and source-chain `claimBatchUnlock`.<br>3. Round hedge sizes to per-asset `szDecimals`; halt new cross-asset fills if a hedge is abandoned. |

---

## 2. Strategy Matrix & Honest Empirical Reality

All empirical notes below incorporate the post-Wave-2 skepticism audit ([`research/defi/wave2_skeptic_and_selection.md`](../research/defi/wave2_skeptic_and_selection.md), Section 6: H13), Round-2 adversarial code review, and the Track 1 shadow evaluation ([`research/defi/shadow_eval/shadow_eval_report.md`](../research/defi/shadow_eval/shadow_eval_report.md)):

| Strategy ID | Mechanism | Honest Empirical Reality | Starting Capital (Post-Gates) | Shipped Risk YAML Caps | Shadow-Mode Kill Criteria |
|---|---|---|---:|---:|---|
| **`isolated_liquidator`** | Atomic liquidations on HyperEVM (`Morpho Blue` repaid inside `onMorphoLiquidate`, `HyperLend` via `4 bps` `flashLoanSimple`) and Monad (`Euler v2`, gated off by default) | **Contested, not uncompetitive:** HyperEVM 60d `>$500` Morpho forensics show **36 unique bots**, top-1 share `11.1%`, `HHI = 0.049` (similar to Base's 53 bots / `HHI 0.068`); the "2 bots" note only applied to `kHYPE/USD₮0`. Monad had only `$2,824` total 60d Morpho bonuses and zero measured Euler liquidation logs. Fork-measured tx gas `621k–710k` (Section 5.3) vs the `1.8M` cap; edge is execution speed + clean unwind. Startup discovery found `34` hot/warm borrowers in Track 3's live run. | `$0` principal (flash-loaned / callback-repaid) + `$500–$1,500` gas (`HYPE`) | `$250k` atomic notional (`$0` principal), `$500` inv, `$35.00` daily loss | Win-rate `<10%` on `>$500` liquidations over 14d shadow; gas share `>40%` across 10 events; `eth_call` unwind mismatch `>50 bps`; gas `>1.85M` |
| **`hip3_cross_dex`** *(funding parked `2026-12-10`)* | Cross-HIP-3-DEX (`xyz` ↔ `io` ↔ `para`) equity perp basis on Hyperliquid L1 (taker-taker IOC-only by default; funding carry killed by operator) | Track 1 (`24.5 min`, `27` pairs): without funding, Scenario A (`4.5 / 1.5 bps` Tier-0) is **dead** (`0%` TT basis on `26 / 27` pairs). Pure TT basis only lives under Scenario B (`0.9 / 0.3 bps` `growthMode`, `[ASSUMPTION]`: **`$95–$260/mo` at `$5k`**) and requires switching the normal exit from funding-flip to basis convergence. | `$1,000–$5,000` test USDC (only if `$10` fill confirms `0.9/0.3 bps`) | `$5,000` max tx, `$5,000` max inv, `$35.00` loss cap (daily realized + MTM, and per experiment: max of ledger loss and equity drawdown) | First `$10` live fill shows fees `>1.5 bps` taker or `>0.5 bps` maker; `growthMode` disabled |
| **`erc4626_yield_arb`** | Ethereum Leg A: `strUSD` 7-day rolling Silo cooldown rotation across 7 weekday wallets. Leg B: **1× unlevered** Pendle v2 PT fixed carry + Morpho monitoring | `strUSD` (`StakedTrUSD`) had `$11.10M` (`20.22%` of TVL) in Silo redemptions and exposes `reportLoss()` (`5%` max daily haircut), `addToBlacklist()`, `seizeCooldown()` under a 24h-timelocked admin. Collector requires live KyberSwap quotes (zero hardcoded `+42 bps` spread) and skips expired/404 Pendle markets individually. | `$1,000–$5,000` test USDC (hard strategy cap `strUSD <= $20k`) | `$5,000` max tx, `$5,000` max inv, `$35.00` daily loss | Live KyberSwap gross cycle spread `<20 bps` (`<10 bps` net above 4.5% carry); `silo/TVL > 35%`; `trUSD < $0.995`; `cooldownDuration > 604800s`; ANY drop in `convertToAssets` |
| **`dln_evm_filler`** *(`NO-GO`)* | Pure-EVM 6-chain deBridge DLN intent filling + Hyperliquid delta hedge + batched `sendBatchEvmUnlock` | Track 1 settled H13: cross-asset margins are real (`+46.5` to `+111.8 bps` gross) **but `106 / 107` (`99.07%`) orders set an exclusive `allowedTakerDst`** (`90.7%` to one EIP-7702 EOA `0x555ce236…`, which deBridge's own `create-tx` API injects by default). Permissionless flow was `1` order in `12.81h` → **`$0–$15/mo`**. | Do not allocate | `$5,000` max tx, `$5,000` max inv, `$35.00` daily loss | Already killed; revisit only with exclusive RFQ / solver onboarding (`$120–$300/mo` at `$5k`, `[ASSUMPTION]`) |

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

# 4. deBridge DLN 6-Chain EVM Intent Filler (research only: NO-GO for permissionless filling)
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
# 1. Hyperliquid Cross-HIP-3-DEX live shadow (polls api.hyperliquid.xyz/info; add --testnet for testnet)
cargo run --release -p mm-cli -- defi shadow \
  --strategy hip3_cross_dex \
  --config config/defi_hip3_cross_dex.example.yaml \
  --risk-config config/defi_risk_hip3_cross_dex.example.yaml \
  --poll-ms 2000 --seconds 60

# 2. HyperEVM + Monad Liquidator live shadow (startup borrower discovery, then HTTP Multicall3 + 2-way WS race)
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

**Liquidator borrower discovery (`--discover-borrowers`, `isolated_liquidator` only).** Before the first poll, `shadow` and `run` call `discover_hyperevm_borrowers`: Morpho GraphQL seed plus chunked Morpho/HyperLend `Borrow` logs from `borrower_discovery.log_rpc_urls`, each candidate verified on-chain at one pinned block, kept only if debt `>= min_debt_usd_e8` (`$500`) and health factor `< 1.35` (hot `< 1.15`), riskiest first, capped at `max_watched_borrowers` (`200`). The result is appended after any explicit YAML `watched_borrowers`, and the strategy and the poller are built from that one merged list. It prints one line before the run starts:

```text
Borrower discovery: block=… api_candidates=… log_candidates=… verified=… hot=… warm=… failed_log_ranges=0 complete=true watched_borrowers=… (yaml=0 added=… duplicates=0 dropped_at_cap=0)
```

| Flag | Behaviour |
|---|---|
| *(omitted)* | Discover when the YAML `watched_borrowers` is empty (the shipped example), otherwise use the YAML list only. |
| `--discover-borrowers` | Discover and add to a non-empty YAML list. |
| `--discover-borrowers=false` | Never discover; `mm defi run` then refuses an empty YAML list before loading keys. |

`complete=false` (Morpho API down, or an `eth_getLogs` range failed every retry) still merges what was found and logs a `WARN` naming the missing source; a failed shared read (head block, market, oracle) aborts startup. `mm defi run` refuses to start when the list is still empty after discovery. Discovery reads HyperEVM only: a `--chain monad` shadow with an empty list needs `--discover-borrowers=false`.

### 3.5 `FlashLiquidator.sol` Live-HyperEVM Fork Tests

Read-only: Foundry forks live HyperEVM at the latest block, opens test positions locally and sends nothing to the chain.

```bash
export PATH=$HOME/.foundry/bin:$PATH
forge test -vv --fork-url https://rpc.purroofgroup.com   # ~2.5x faster than the default rpc.hyperliquid.xyz in foundry.toml
```

### 3.6 Hyperliquid Testnet (`hip3_cross_dex` only)

```bash
# Read-only testnet shadow
cargo run --release -p mm-cli -- defi shadow \
  --strategy hip3_cross_dex \
  --config config/defi_hip3_cross_dex.example.yaml \
  --risk-config config/defi_risk_hip3_cross_dex.example.yaml \
  --testnet --poll-ms 2000 --seconds 60

# Testnet live run (testnet funds only; phantom agent source "b"). Needs DEFI_HIP3_AGENT_KEY and
# DEFI_HIP3_MAIN_ADDRESS (the trading account, not the agent signer) in the environment.
cargo run --release -p mm-cli -- defi run \
  --strategy hip3_cross_dex \
  --config config/defi_hip3_cross_dex.example.yaml \
  --risk-config config/defi_risk_hip3_cross_dex.example.yaml \
  --testnet --i-accept-live-risk --seconds 300
```

The testnet risk state lives in its own file (`…/hip3_cross_dex.testnet.risk.json`), so a testnet halt never latches mainnet.

---

## 4. Environment Variables & Future Micro-Live Pre-Flight Reference

> **Hard Safety Rules (from `AGENTS.md`):**
> - **Zero secrets in repo or CLI args:** Private keys and paid RPC API keys come strictly from environment variables. Never reuse a primary cold wallet or any well-known Hardhat/Anvil dev account (`0xf39F...` through `0xa0Ee...` are hard-blacklisted in code).
> - **Mandatory live opt-in & `$40` loss cap:** `mm defi run` refuses to start without `--i-accept-live-risk`, a mandatory `--risk-config <PATH>`, real non-placeholder / non-Anvil addresses, and `max_daily_loss_e8 <= 4_000_000_000` (`$40.00`, unless explicit `--allow-loss-cap-above-40` is passed). Shipped risk YAMLs use `$35.00`.
> - **Durable halt:** the daily loss, gas burn and HALT latch persist in `--risk-state-file` (default `$XDG_STATE_HOME/mm/defi/<strategy>[.testnet].risk.json`, else `~/.local/state/...`), locked with `flock` so two processes cannot share it. A halted restart cancels (and for HIP-3 flattens), then exits `42`; `RestartPreventExitStatus=42` keeps systemd from restarting it. Move the state file aside only after operator review.
> - **Australian resident compliance:** Confirm legal and account eligibility for Australian residents before funding any venue — especially Hyperliquid HIP-3 synthetic equity perpetuals (`NVDA`, `MU`, `META`, `GOOGL`, `NBIS`, etc.).
> - **Operator sign-off required:** Explicit sign-off from Eriks is required before running `mm defi run` on funded accounts, and ONLY after the strategy's Section 1B gates are closed.

### Environment Variables Reference (Once Section 1B Gates Are Closed)

| Strategy | Env Var(s) | Purpose | Live Pre-Flight Enforcement |
|---|---|---|---|
| **`isolated_liquidator`** | `DEFI_LIQUIDATOR_PRIVATE_KEY` | Single EOA signer (`--signer-key-env`) | Must match `sender_wallet`, must not be placeholder/Anvil, `eth_getCode(executor_contract)` must return deployed bytecode (`len > 0`), and `watched_borrowers` must be non-empty after startup discovery. |
| | `DEFI_HYPEREVM_HTTP_URLS`, `DEFI_HYPEREVM_WS_URLS` | Comma-separated paid HTTP/WS RPCs | Optional overrides over public defaults. Discovery's `eth_getLogs` uses `borrower_discovery.log_rpc_urls` (public URLs only). |
| **`hip3_cross_dex`** | `DEFI_HIP3_AGENT_KEY` | Hyperliquid L1 **trade-only API Agent** key | Cannot withdraw funds; `allow_maker_taker` defaults to `false`; fees default to conservative `450/150 ppm`. |
| | `DEFI_HIP3_MAIN_ADDRESS` | Trading account address (`main_address_env`) | **Required:** emergency cancels, MTM and flatten query this account, never the agent signer. |
| **`erc4626_yield_arb`** | `DEFI_YIELD_MAIN_KEY`, `DEFI_YIELD_SLOT_0_KEY..6` | Main wallet + **7 distinct weekday slot EOAs** | All 8 keys are mandatory and verified against configured addresses; placeholder & Anvil addresses are rejected. |
| | `DEFI_ETH_HTTP_URLS`, `DEFI_ETH_WS_URLS` | Paid Ethereum mainnet HTTP/WS RPCs | MEV-protected submission uses `mev_protect_rpc_url` (`https://rpc.flashbots.net`). |
| **`dln_evm_filler`** | *(Live `mm defi run` hard-blocked; strategy `NO-GO`)* | Gated at startup by C-B safety gate | Replay and shadow only. |

---

## 5. Wave 6 Track Results

### 5.1 Track 1 — Shadow Evaluation (`hip3_cross_dex` & `dln_evm_filler`)

Full evidence: [`research/defi/shadow_eval/shadow_eval_report.md`](../research/defi/shadow_eval/shadow_eval_report.md) (synchronized captures on 2026-12-09 from Sydney; raw data under `research/defi/shadow_eval/raw/`).

| Strategy / regime | `$5k` | `$25k` | `$50k` | Verdict |
|---|---:|---:|---:|---|
| `hip3_cross_dex`, measured Tier-0 fees `4.5 / 1.5 bps`, funding carry only | `$95–$220/mo` | `$475–$1,050/mo` | `$850–$1,850/mo` | Viable without growthMode; taker-taker basis `= $0` |
| `hip3_cross_dex`, `growthMode` `0.9 / 0.3 bps` `[ASSUMPTION]`, carry + active basis | `$220–$520/mo` | `$1,050–$2,400/mo` | `$1,800–$3,900/mo` | Needs the `$10` live fee fill before enabling active basis |
| `dln_evm_filler`, permissionless (`allowedTakerDst` empty) | `$0–$10/mo` | `$0–$15/mo` | `$0–$15/mo` | **`NO-GO`**: `106 / 107` (`99.07%`) orders exclusive; `1` permissionless order in `12.81h` |
| `dln_evm_filler`, if onboarded as exclusive RFQ solver `[ASSUMPTION]` | `$120–$300/mo` | `$550–$1,350/mo` | `$950–$2,400/mo` | Requires deBridge solver onboarding |

All monthly figures are `[ESTIMATE]`s derived from the measured distributions.

**Why DLN is dead for us:** `DlnDestination.sol` reverts `Unauthorized()` unless the filler is the order's `allowedTakerDst`. Wave 2 read that field from the wrong JSON path (always `None`), so it looked permissionless. Track 1 confirmed the lock three ways: `106 / 107` API order records, a Base `CreatedOrder` log encoding `0x555ce236…`, and deBridge's public `dln/order/create-tx` injecting `0x555ce236…` when no taker is given.

**Hyperliquid / HIP-3 access from Australia:**

- **Reachable, no KYC (`[MEASURED]`):** `api.hyperliquid.xyz`, `app.hyperliquid.xyz` and `trade.xyz` return `HTTP 200` from an AU IP with no geoblock. Hyperliquid core and the `xyz` / `io` / `para` HIP-3 DEXs need zero KYC and have no on-chain allowlist.
- **Not restricted by name:** Australia and Japan are not on Hyperliquid's or `trade.xyz`'s Restricted Territories lists (which name the US, Ontario/Canada, the UK on `trade.xyz`, and sanctioned territories).
- **ASIC caveat (not legal advice):** HIP-3 equity perps are derivatives under the *Corporations Act 2001*. No HIP-3 deployer holds an AFSL, and ASIC's digital-asset no-action position expired `30 Sep 2026`. So an Australian trader has no AFCA recourse, `trade.xyz`'s catch-all local-law clause may apply, and funding/PnL is taxable. Eriks's legal sign-off is required before live scaling.

### 5.2 Track 2 — `hip3_cross_dex` Live Hardening

| Mechanism | What it does |
|---|---|
| `--testnet` | `shadow` and `run` use `api.hyperliquid-testnet.xyz` and phantom agent source `b`; refused for every other strategy. |
| `--risk-state-file` | Daily realized PnL, gas burn, revert streak and HALT + reason, written atomically (temp file, `fsync`, rename, dir `fsync`) under a `flock`. A restart keeps the `$35` cap and any halt; a halted restart cancels, flattens and exits `42` without polling the strategy feed. |
| Live MTM | Every `2s`, `clearinghouseState` marks open positions into the combined `$35` cap; an account feed that goes dark halts. |
| Startup reconcile | Reads the account, cancels resting orders, flattens leftover positions, and sets `2×` isolated leverage per coin; a coin reaches the strategy only after its leverage is set. |
| Exit flatten | On halt, Ctrl-C, `--seconds` or a step error: cancel all, then up to 3 rounds of reduce-only IOC flatten at `20 / 50 / 100 bps` slippage. Anything still open latches HALT. |
| Order outcomes | Orders carry a `cloid`; a timeout / 5xx / cut-off reply is reconciled via `/info orderStatus` instead of being booked as rejected. Fills book price PnL minus fee. |

**Still unverified:** every Hyperliquid reply above is parsed against hand-written mocks. Run Section 3.6's testnet live run and confirm the real `clearinghouseState` (positions, `szi`, `positionValue`, `unrealizedPnl`), `orderStatus` and fill `isBuy` shapes before any mainnet order.

### 5.3 Track 3 — `isolated_liquidator` Readiness

**Morpho mechanism changed.** The old design flash-loaned the debt plus a `25 bps` buffer and rejected collateral-capped positions (`rejected_collateral_capped`). Track 3 fork-proved that design reverts once an idle market accrues more interest than the buffer (`120` idle days ≈ `135 bps`). `FlashLiquidator.sol` now:

- calls `Morpho.liquidate` and repays the **exact** amount inside Morpho's own `onMorphoLiquidate` callback, so there is no flash loan and no buffer;
- seizes **all** collateral by assets when a position's collateral is worth less than its debt allows (share mode reverts there).

HyperLend still uses Aave's `flashLoanSimple` (`4 bps`), net of the reserve's `10%` liquidation protocol fee read from `getConfiguration`.

**Fork-test results (`forge test -vv --fork-url https://rpc.purroofgroup.com`, re-run 2026-12-10 at the latest HyperEVM block):** `13 / 13` pass. Transaction gas is the cold liquidation tx the bot would broadcast, against the `1.8M` small-block cap.

| Suite | Test | Result | Tx gas |
|---|---|---|---:|
| Morpho by shares (kHYPE/USD₮0, 3-hop unwind) | same block, zero interest | pass | `677,462` |
| | small (~$1k) position, `minSeized` rounding | pass | `668,446` |
| | after 24h idle accrual | pass | `709,741` |
| | after 120d idle accrual (beyond old `25 bps` buffer) | pass | `709,755` |
| Morpho collateral-capped | seize-by-assets takes all collateral | pass | `685,600` |
| | full share mode reverts | pass | — |
| HyperLend (WHYPE/USDC) | `flashLoanSimple`, net of protocol fee | pass | `621,312` |
| Security | non-owner cannot execute / withdraw / transfer ownership | pass | — |
| | two-step ownership transfer | pass | — |
| | callbacks reject direct and spoofed callers | pass | — |
| | Morpho min-profit too high reverts, principal intact | pass | — |
| | HyperLend min-profit too high reverts, principal intact | pass | — |
| | inconsistent Morpho mode / misrouted swap path rejected | pass | — |

Track 3's own runs (commit `337cd53`) measured Morpho 3-hop `575k–743k`, capped `595k–638k` and HyperLend `621k–630k`; gas moves with pool state, so re-run before deploying.

**Other Track 3 fixes:**

- **Algebra Integral decoding:** HyperEVM's Algebra pools are Algebra Integral, whose `globalState()` returns six words. The old seven-word v1 binding could not decode them, so the live poller never snapshotted; that binding is now deleted from `mm_defi_evm::abi`.
- **Startup borrower discovery:** Track 3's live run found `34` hot/warm borrowers. Wave 6 wired it into `shadow` / `run` startup (Section 3.4).
- **`eth_getLogs` provider:** the official `rpc.hyperliquid.xyz` throttles `eth_getLogs` with `-32005` almost immediately and caps ranges at `1,000` blocks, so discovery scans logs via `rpc.purroofgroup.com` (`50,000`-block chunks).
