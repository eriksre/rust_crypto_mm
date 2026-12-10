---
name: mm-pricing-and-sim-anticheat
description: Use when changing rust_crypto_mm pricing, fair value, features, signal mining, the replay simulator, stress gates or shadow calibration, or a tick reader or event type that lead-lag, signal-mine, zoom or replay read. Also use when a backtest or replay looks better than live markouts.
---

# Pricing, features and simulator anti-cheat

## Causal features and labels

- A feature at time t uses only events received at or before t, and emits its value before folding
  in the new tick (for example a z-score against the prior mean and variance).
- Label a forward return with the quote in force at t+h. Drop and count samples whose quote is older
  than the staleness limit, separately per horizon; a stale label is unknown, never zero.
- Fit weights and hyperparameters on train and validation only. OOS numbers are reported, never
  tuned on (docs/agent_research_loop.md §4).

## Cross-venue consensus

- De-mean each feed's basis before pooling; never pool raw mids (`M-007`, `R-002`).
- Outlier and Byzantine guards drop stale, crossed or diverging feeds but must not cap a lone
  leader, because the first venue to move is the signal. Cap a single venue to the median only when
  healthy peers exist to outvote it, never let long-tail venues outvote the only healthy Tier-1
  leader, and require a second leader to confirm an unusually large single-leader move before it
  feeds a signal.

## Simulator anti-cheat

The simulator never fills what the live market would not:
- A resting order fills only once the FIFO queue ahead of it at its price is gone; under the default
  model a print at our price advances the queue, it does not fill us.
- Liquidity we take stays subtracted until that level leaves the book, so a re-sent identical level
  cannot fill twice.
- Reduce-only orders are cut to the open position, and a resting one is cancelled when its position
  closes or flips, including after a partial fill.
- Promotion runs the stress suite (2× fee, +50 ms latency, combined) at the venue's real fee tier; a
  result that passes only at baseline is a reject.
- Shadow and replay of the same ticks agree within the hypothesis' tolerance before any live ask.

## One reader contract, every consumer

When a tick reader, segment format, event variant or report field changes, update every workspace
consumer in the same change (`lead-lag`, `signal-mine`, `zoom`, `profile`, `inspect`, `export`,
`replay`, `shadow`; scripts reading their JSON follow mm-infra-scripts-and-worker-sync). Find them
with `rg`, not memory: one consumer left on the old reader silently analyzes partial data.

## Proving it

A cheat test feeds the case the simulator must refuse, such as a print at the quote with queue
ahead, the same level twice, or a reduce-only order after its position closed, and asserts the
counted outcome.
