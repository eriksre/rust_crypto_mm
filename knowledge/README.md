# Epistemic Knowledge Base (`knowledge/`)

This directory is the single source of truth for what we **know**, what we **assume**, what we are **testing**, and what we have **already killed** in `rust_crypto_mm`. Every coding, research, and trading agent MUST respect these epistemic boundaries before proposing strategy logic, parameters, or infrastructure changes.

---

## 1. The Four Epistemic States

| Tag | File | Meaning | Mandatory Required Fields |
|---|---|---|---|
| **`MEASURED`** | [`measured.md`](measured.md) | Directly observed in live network probes, recorded datasets, or reproducible backtests/live logs. | `ID`, `Date (UTC)`, `Git SHA`, `Command / Probe`, `Dataset / Vantage`, `N (sample size)`, `Result + Uncertainty/CI`, `Implications`. |
| **`ASSUMPTION`** | [`assumptions.md`](assumptions.md) | Unverified belief (from vendor docs, intuition, or prior experience) that code or strategy currently relies on. | `ID`, `Claim`, `Source / Basis`, `Risk If Wrong`, `Falsification Test (exact measurement to run)`. |
| **`HYPOTHESIS`** | [`hypotheses.md`](hypotheses.md) | Candidate alpha signal, execution edge, or microstructure model to test empirically. | `ID`, `Horizon & Venues`, `Economic Mechanism`, `Expected Edge (bps, gross vs net)`, `Required Features/Data`, `Falsification Criterion (kill threshold)`. |
| **`REFUTED`** | [`refuted.md`](refuted.md) | Disproven idea, dead-end parameter regime, broken endpoint assumption, or negative-EV strategy. **NEVER DELETE** — preserved forever so future agents do not re-try dead ends. | `ID`, `Original Claim`, `Date Refuted`, `Evidence (SHA / Log / Doc / N)`, `Why It Failed`, `What Replaced It (if anything)`. |

Venue-specific reference facts live in [`venues.md`](venues.md), where **every claim must carry an explicit `[MEASURED]` or `[ASSUMPTION]` tag** (third-party fee pages and exchange docs are `[ASSUMPTION]` until verified on an authenticated live account fill!).

---

## 2. Strict Promotion & Demotion Rules

1. **No Unbacked Promotions:** A hypothesis or assumption CANNOT move to `measured.md` based on intuition, visual inspection of 3 trades, or an in-sample curve fit. Promotion requires:
   - Out-of-sample (walk-forward or strict time-split) evaluation with realistic fee + latency + queue-position/slippage modeling, AND
   - Reported sample size `N`, mean, standard error / bootstrap 95% CI, and sensitivity across sub-periods/symbols.
2. **Never Delete `REFUTED` Entries:** If an agent thinks market structure has genuinely changed (e.g., an exchange dropped fees to 0 bps or launched a new matching engine), it may open a **new `HYPOTHESIS`** referencing the old `REFUTED` ID and explaining *specifically what structural variable changed*. The original `REFUTED` record stays intact.
3. **Fail-Fast Falsification:** Every `ASSUMPTION` with High impact should be converted into a `MEASURED` fact or moved to `REFUTED` as soon as it can be measured. A measured assumption keeps its `A-XXX` entry as a pointer (other files cite the ID): its Status stays `` `ASSUMPTION` `` (`mm kb validate` requires the file's token) followed by `(**Resolved → MEASURED:** M-XXX, …)`, plus a `Resolution` field. `mm kb status` still counts these as assumptions; read the Status line for what is open.
4. **No Secret Leakage:** Never paste API keys, private keys, account balances, or order IDs containing credentials into `knowledge/`.
5. **One Fact, One Owner:** Protocol wire formats live in [`docs/venue_ws_specs.md`](../docs/venue_ws_specs.md); AWS hardware/kernel configs live in [`docs/aws_linux_topology.md`](../docs/aws_linux_topology.md). `knowledge/` links to them rather than duplicating wire specs.

---

## 3. Standard Entry Templates

### `MEASURED` Entry
```markdown
### M-XXX: <Short Title>
- **Status:** `MEASURED`
- **Date (UTC):** YYYY-MM-DD
- **Git SHA:** `<40-char or 7-char sha>`
- **Command / Probe:** `<exact reproducible command or script>`
- **Dataset / Vantage:** `<e.g., live Sydney AU probe, or Tokyo EC2 parquet 2026-12-10..2026-12-17>`
- **Sample Size (N):** `<N>`
- **Finding:** `<exact numbers with p50/p95 or mean ± 95% CI>`
- **Implication:** `<what design/strategy choice this locks in>`
```

### `ASSUMPTION` Entry
```markdown
### A-XXX: <Short Title>
- **Status:** `ASSUMPTION` (Priority: High / Medium / Low)
- **Claim:** `<falsifiable statement>`
- **Basis:** `<docs / prior experience / hearsay>`
- **Risk If Wrong:** `<exact failure mode or PnL leak>`
- **Falsification Test:** `<exact measurement/command to convert to MEASURED or REFUTED>`
```

### `HYPOTHESIS` Entry
```markdown
### H-XXX: <Short Title>
- **Status:** `HYPOTHESIS`
- **Target Venues & Horizon:** `<venues, symbols, holding period>`
- **Mechanism:** `<why counterparty flow / structural friction creates edge>`
- **Expected Edge:** `<gross bps, fee drag, net bps target>`
- **Required Data / Features:** `<exact streams/fields needed>`
- **Falsification Criterion:** `<clear numeric kill rule on OOS data>`
```
