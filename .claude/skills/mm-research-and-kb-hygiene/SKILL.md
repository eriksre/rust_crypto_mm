---
name: mm-research-and-kb-hygiene
description: Use when researching or verifying a rust_crypto_mm venue, strategy, fee, endpoint or on-chain opportunity, or when writing knowledge/*.md, idea_tree.yaml or a research report. Also use before building on a research finding and at the end of every research wave.
---

# Research and knowledge-base hygiene

## Before building on a finding

- Read the raw payload. Check where a field actually sits on a live sample (top level or nested):
  a lookup that returns null at the wrong path is not evidence that a restriction is absent. For
  example, reading deBridge's `allowedTakerDst` under the wrong key made 99% exclusive order flow
  look open (`R-009`).
- Confirm against an independent source, such as an on-chain receipt or log, the venue's own API,
  or a second live sample, before the finding moves money or design.
- Check eligibility first: the venue's terms must allow an Australian resident with AU passport KYC
  (AGENTS.md). Otherwise it is `SIGNAL_ONLY` or dropped.
- Convert every fee to bps explicitly and compare its size with peers; a percentage read as bps is
  a 100× error (`R-016`).
- Measure flow, not quotes: prints per minute, distinct makers, last trade age, observed vs
  reported volume. A true long tail is a small market that trades, not a major or a quoted book
  nobody hits; check print timing and clip sizes for wash bots (`R-013`).
- Time the path that executes: an endpoint can answer unauthenticated requests nearby and route
  authenticated ones elsewhere (`R-018`).
- Tag every number `[MEASURED]`, `[ESTIMATE]` or `[ASSUMPTION]`, and keep the raw artifact and the
  script that produced it under `research/<area>/`.

## The knowledge base

- Follow knowledge/README.md: one fact, one owner; never delete a `REFUTED` entry; promotion needs
  OOS evidence.
- Each entry keeps its file's status token (`mm kb validate` checks it). A measured assumption stays
  in assumptions.md marked `Resolved → MEASURED` with pointers to the `M-XXX` entries.
- A killed idea gets an `R-XXX` and its `idea_tree.yaml` leaf `status: refuted` plus `refuted_by`; a
  test gets a pre-registered `H-XXX` with a numeric kill rule before the first run.
- A non-obvious finding also gets a ≤15-word nugget with a pointer in AGENTS.md.

## End of every wave

Sync knowledge/*.md and idea_tree.yaml with what the wave measured, refuted or proposed, then run
`mm kb validate` and `python3 scripts/loop/context_digest.py`; the wave is not done until both pass.
