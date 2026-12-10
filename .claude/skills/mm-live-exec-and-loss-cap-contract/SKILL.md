---
name: mm-live-exec-and-loss-cap-contract
description: Use when adding or changing anything in rust_crypto_mm that can place, cancel or account for an order, such as an ExecutionGateway, a DeFi executor, RiskGuardedGateway, HardRiskGuard, the experiment loss latch, or the mm trade, shadow and defi run commands. Also use before proposing a live canary.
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
  rejects submits and refuses an operator reset. The process exits with `RISK_HALT_EXIT_CODE` (42),
  and the service must not restart on it.
- Keep one lock order: experiment latch, then guard, then state.

## Getting flat always works

- Risk-reducing actions (cancels, reduce-only flattens, unstakes, deleverages) bypass the halt,
  loss-cap, staleness and min-profit gates, so a halted strategy can still get flat.
- That exemption is checked against the venue's real position: it may never open or flip one.
  Count resting reduce-only orders and check a batch cumulatively, not order by order.

## Cancels

- `cancel_all` bypasses the order rate limiter, splits into venue-sized batches, and reports success
  only once the venue shows no active orders.
- Never swallow a cancel error. Run the shutdown cancel on every exit path, including after a
  loop-step error.
- A failed cancel leaves the order resting: no terminal report and no released exposure.

## Order identity and unknown outcomes

- Client order ids are unique and increasing across restarts, not only within a run (for example
  offset by the run's start time), so an order or fill a venue replays after a restart can never
  match a new order. Reports for ids this run never sent are counted, not routed to the strategy.
- Validate client order ids (range, uniqueness within a batch) before spending nonces or rate
  tokens.
- A submit that times out, loses its connection or gets a 5xx has an unknown outcome, not a
  reject: keep the order as live, reconcile it by client id (or on-chain nonce and receipt, see
  mm-defi-evm-and-hyperliquid) and keep cancelling until the venue confirms.

## Venue replies and accounting

- Fail closed on a truncated, partial or unparseable reply, such as a missing cancel entry or a fee
  that does not parse: return an error, then halt and cancel.
- Book fees, PnL and inventory from the filled amount, whatever the order's final status.
- Bound every per-order tracking structure and count what it drops.
- A delegated signer (a Hyperliquid API agent, a Lighter API key, any agent key) only signs. Reads
  of orders, positions, equity and fills, emergency cancels included, target the account the key
  trades for, never the signer's own address.
- DeFi executors match outcomes strictly by intent id and release only that intent's lock.

## Before calling a gateway done

Prove it offline against a local double of the venue: a fill reaches the guard; a loss reaching the
cap halts and dispatches exactly one verified `cancel_all`; a restart on the latched state exits 42
and sends no order; a failed cancel leaves the order resting; an ambiguous submit is not booked as
rejected. No live order is placed to test any of this.
