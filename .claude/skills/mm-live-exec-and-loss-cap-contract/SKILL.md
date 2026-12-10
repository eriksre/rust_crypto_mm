---
name: mm-live-exec-and-loss-cap-contract
description: Use when adding or changing anything in rust_crypto_mm that can place, cancel or account for an order, such as an ExecutionGateway, a DeFi executor, RiskGuardedGateway, HardRiskGuard, the experiment loss latch, or the mm trade, shadow and defi run commands. Also use before proposing a live canary.
metadata:
  areas: crates/execution crates/risk crates/defi-core crates/defi-evm crates/defi-rpc crates/defi-strategies
---

# Live execution and the loss-cap contract

Live orders need Eriks's explicit sign-off and run under a $30–$40 per-experiment loss cap
(AGENTS.md). Every path that can place, cancel or book an order keeps this contract.

## Halting

- Check the loss kill-switch on every fill, mark and reference-mid update, not only before the next
  submit. Halt at loss == cap, in the post-trade check and the pre-trade batch check alike.
- The experiment latch survives restarts. Its state is written atomically (temp file, fsync,
  rename, directory fsync) under a `flock`, on a blocking thread. Loss is the worse of the ledger
  loss and start equity minus live venue equity.
- A halt stays latched. It returns `Halted` even when its cancel fails, keeps retrying that cancel,
  rejects submits and refuses an operator reset. The process exits with `RISK_HALT_EXIT_CODE` (42);
  `RestartPreventExitStatus=42` in mm-engine.service keeps it down.
- Keep one lock order: experiment latch, then guard, then state.

## Cancels

- `cancel_all` bypasses the order rate limiter, splits into venue-sized batches, and reports success
  only once the venue shows no active orders.
- Never swallow a cancel error. Run the shutdown cancel on every exit path, including after a
  loop-step error.
- A failed cancel leaves the order resting: no terminal report and no released exposure.

## Venue replies and accounting

- Fail closed on a truncated, partial or unparseable reply, such as a missing cancel entry or a fee
  that does not parse: return an error, then halt and cancel.
- Book fees, PnL and inventory from the filled amount, whatever the order's final status.
- A reduce-only or risk-reducing exemption must never open or flip a position. Count resting
  reduce-only orders and check a batch cumulatively, not order by order.
- Validate client order ids (range, uniqueness within a batch) before spending nonces or rate
  tokens.
- Bound every per-order tracking structure and count what it drops.
- Hyperliquid emergency cancels query the trading account address, never the API agent signer.
- DeFi executors match outcomes strictly by intent id, release only that intent's lock, and pin
  multi-call reads to one block.

## Before calling a gateway done

Prove it offline against a local double of the venue: a fill reaches the guard; a loss reaching the
cap halts and dispatches exactly one verified `cancel_all`; a restart on the latched state exits 42
and sends no order; a failed cancel leaves the order resting. No live order is placed to test any
of this.
