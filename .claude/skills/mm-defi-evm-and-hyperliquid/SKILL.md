---
name: mm-defi-evm-and-hyperliquid
description: Use when changing rust_crypto_mm DeFi code or contracts, such as the defi-* crates, FlashLiquidator.sol and its fork tests, HyperEVM or Ethereum RPC calls, transaction signing and broadcast, or Hyperliquid and HIP-3 order building. Also use before a fork test, a testnet run or deploying a contract.
---

# DeFi, EVM and Hyperliquid

Live transactions and orders follow mm-live-exec-and-loss-cap-contract (sign-off, $30–$40 cap,
halts, unknown outcomes). This skill adds what is specific to chains, contracts and Hyperliquid.

## Contracts and ABIs

- A contract change is done when `forge build` compiles it and `forge test --fork-url <live RPC>`
  passes against real chain state, not when the Rust side compiles.
- Every selector and event topic the Rust side encodes or decodes matches the compiled ABI
  (`forge inspect <Contract> methodIdentifiers` / `events`), and a test pins the match.
- Bind the protocol version actually deployed. Check a live `eth_call` before trusting a binding
  written from docs; for example HyperEVM's Algebra pools are Integral (6-word `globalState`).

## No synthetic state, no dev defaults

- Never fill a missing address, pool, price, wallet or key with a placeholder, the zero address or
  a Hardhat/Anvil default. Refuse to start, and validate a config for live before any key loads.
- A claim about chain behavior (gas, revert, rounding, fees, accrual) needs a fork test or a live
  read. A hand-written RPC fixture proves only the Rust code around it.
- Before sending to a contract, check `eth_getCode` is non-empty: an EOA accepts any call silently.

## Reads, finality and nonces

- Pin every read behind one decision to one block. An atomic transaction that reverts on stale
  state (a liquidation with a min-profit check) may act on the fastest raced head; a decision that
  holds inventory or moves funds reads at a head a quorum of providers agrees on, and cross-chain
  actions wait for `safe` or `finalized` on the source chain.
- After an unknown submit outcome, read the account's on-chain nonce (latest and pending) and the
  receipt before rolling back a local nonce or releasing the intent; reuse a nonce only when the
  chain shows it unused.
- Size from on-chain reads net of every protocol fee (for example HyperLend keeps 10% of the
  liquidation bonus), and repay inside a protocol's own callback when it has one instead of
  pre-sizing a flash loan with a buffer.

## Hyperliquid and HIP-3

- `resting` is not filled: the filled amount is the `totalSz` of a `filled` status, and an unfilled
  IOC remainder releases its reservation.
- Every order carries a `cloid`, so an unknown outcome is resolved through `orderStatus` by `cloid`.
- Round size to the asset's `szDecimals` and price to 5 significant figures within the decimal cap,
  conservatively; refuse an asset whose `szDecimals` is unknown.
- Mainnet signs the phantom agent with source `a`, testnet with `b`; host and tag always match.
- HIP-3 fees and price scale differ per asset: check `growthMode`, `deployerFeeScale` and oracle
  parity for both legs before every trade (`M-018`).

## Proving it

Rust paths run against local doubles of the RPC or `/exchange`, contracts on a fork. Neither proves
a live reply shape, so a testnet run or fork replay comes before the first mainnet action, and its
result goes into `knowledge/measured.md`.
