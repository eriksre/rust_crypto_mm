# Autonomous Research Loop Playbook

How humans and long-running agents turn raw ticks and probe numbers into better data, better
numbers and better ideas, without slowing the trading host and without ever reaching live capital
unless a strategy has passed `PromotionVerdict::Pass`.

## 1. Three planes, one rule each

| Plane | Runs | Never runs |
|---|---|---|
| **Colocated Linux host** (e.g. Tokyo EC2 `ap-northeast-1` `c7a.xlarge`, or any AWS/non-AWS DC/VPS closer to a winning venue; strictly On-Demand / cancel-anytime, `<= $300/mo`, zero lock-in) | `mm record` / `mm-engine` on isolated cores, `mm-r2-shipper` on housekeeping core 0, short `mm probe` runs | Research, dashboards, analysis, notebooks, anything not needed to capture or trade |
| **Local Mac** (M4/M5 Pro) | Every heavy job: `inspect`, `profile`, `zoom`, `lead-lag`, `signal-mine`, `replay --stress`, exports, dual-track agent loops | Live order entry |
| **Cloudflare** (personal account) | R2 `mm-ticks` (tick archive — free read egress; compress/prune bloat before upload to stay near AWS's 100 GB/mo free egress tier), D1 `mm-telemetry`, Worker dashboard | Anything latency-sensitive |

Data flows one way: EC2 → R2 → M4 Pro → (summaries) → D1/dashboard. The EC2 host never pulls from
the research plane.

**Probing core.** `run_tokyo_probe.sh` pins `mm probe` with `taskset -c <cpu>` (default `2`). On a
c7a.xlarge, `mm-engine` is pinned to cores 2–3 and `mm-recorder` to core 1. While either unit is
active on the chosen core, the script refuses to run rather than steal cycles from it. You can:
- probe in a window when the engine is stopped (the intended mode for endpoint selection);
- choose `--cpu 0` and accept sharing with NIC IRQs and the R2 shipper; or
- on an 8-core c7g.2xlarge, use a core no unit is pinned to.

`--allow-shared-core` overrides the check deliberately; never use it while trading live.

## 2. Environment (names only — values live in a password manager, never in git or argv)

| Variable | Used by | Purpose |
|---|---|---|
| `R2_BUCKET`, `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY`, `R2_ENDPOINT_URL` (or `R2_ACCOUNT_ID`) | `sync_from_r2.sh` | Read-only R2 S3 API access (scoped to the `aws` child process) |
| `MM_CONTROL_PLANE_URL` (or `MM_TELEMETRY_URL`, the same Worker base URL the `mm` CLI reads), `MM_API_TOKEN` | `--post` on probe and research scripts | Worker URL and bearer token: 16..512 printable ASCII characters, no spaces (fed to curl via stdin, never argv). Checked before any work starts |
| AWS CLI profile + region (`--profile`, `--region`) | `run_tokyo_probe.sh` | SSM `send-command`; the remote command carries no secrets |
| `MM_RECORDINGS_DIR`, `MM_EXPERIMENTS_DIR` (optional) | all scripts | Override `recordings/` and `experiments/` under the main checkout |

Run the scripts from the main checkout (`~/Documents/github/rust_crypto_mm`), not from a temporary
worktree, so recordings and the ledger land somewhere durable.

## 3. The loop

```
observe ──► zoom ──► hypothesize ──► signal-mine ──► stress-replay ──► shadow ──► knowledge base
   ▲                                                                                  │
   └──────────────────────── new questions from REFUTED / MEASURED ◄──────────────────┘
```

| Stage | Command | Output | Decision |
|---|---|---|---|
| **Observe** | `scripts/sync_from_r2.sh` | `recordings/r2/<key>` + `.r2-sync-manifest.jsonl` | Exit 1 = conflict, unsafe key or failed verification: fix before researching |
| | `scripts/run_tokyo_probe.sh endpoints … --post` | `experiments/probes/<stamp>-endpoints.json` + dashboard **Endpoints & Latency** | Pick per-venue IPs/hosts; feed `mm probe ws-race` |
| | `scripts/run_tokyo_probe.sh ws-race … --post -- --venue … --symbols BTC-USDT --fanout-ips --seconds 60` | Win % and lead p50 per IP | Which IP delivers frames first |
| **Zoom** | `scripts/run_research_cycle.sh …` (runs `mm zoom --anomalies`) then `mm zoom --input <run>/dataset --around-ns <ts>` | `zoom.json` anomalies: latency spikes, stalls, crossed books, leader arrival order | Turn a surprising moment into a written hypothesis |
| **Hypothesize** | Add `H-XXX` to `knowledge/hypotheses.md` **before** testing | Mechanism, horizon, expected gross/net edge, numeric kill threshold | Pre-registration: the kill threshold cannot move after results arrive |
| **Signal-mine** | research cycle step `signal-mine` | OOS IC, NW t-stat, stacking lift, fee-adjusted edge (`.verdict`) | Exploratory only (`UNGATED`): never a promotion signal by itself |
| **Stress-replay** | research cycle step `replay-stress` | `PromotionVerdict` `PASS` / `REJECT` + reasons | `REJECT` → write `R-XXX`; `PASS` → eligible for shadow |
| **Shadow** | `mm shadow` (paper gateway + `HardRiskGuard` + markouts) | Live markouts vs replay expectation | Divergence beyond the hypothesis' tolerance → `REJECT` |
| **Knowledge base** | Edit `knowledge/*.md`, cite ledger `run_id` + run dir | `MEASURED` / `REFUTED` entries | Never delete `REFUTED`; a changed market gets a *new* hypothesis |

One full iteration:

```bash
scripts/sync_from_r2.sh
scripts/run_research_cycle.sh --input recordings/r2/ticks/mm-tokyo-1 \
  --venue gate-futures --symbol BTC-USDT --strategy lead-lag-maker \
  --notes "H-042: Binance mid leads Gate BTC by 40-120ms" --post
mm ledger list --limit 10
```

`run_research_cycle.sh` freezes the dataset as a symlink view (`<run>/dataset/`, plus
`dataset_index.txt` with its SHA-256), runs the steps with bounded parallelism (`--jobs`, default
3), writes each report to `experiments/runs/<stamp>/`, logs **one** entry through
`mm ledger log` (the only writer of `experiments/ledger.jsonl`), and with `--post` mirrors it to D1.
The D1 rows reuse the ledger's `run_id`, so the dashboard, ledger and run directory share one ID.

| Cycle verdict | Meaning | Ledger verdict | Exit |
|---|---|---|---|
| `PASS` | `replay --stress` gate passed | `confirmed` | 0 |
| `REJECT` | gate failed (reasons from `PromotionVerdict::Reject`) | `refuted` | 0 |
| `UNGATED` | no `replay-stress` step selected | `inconclusive` | 0 |
| `ERROR` | a step failed or produced non-JSON | `invalid` | 1 |

## 4. Rules for long-running agent loops (anti-overfitting & self-improvement)

0. **Explore → Context → Execute (mandatory entry protocol).** Before modifying code, launching probes, or proposing a hypothesis, every loop run reads recent T3 Code thread logs, `experiments/ledger.jsonl`, `knowledge/` (`measured.md`, `refuted.md`, `hypotheses.md`, `idea_tree.yaml`), recent git commits, and latest profiler/latency/shadow logs so it never repeats a `REFUTED` idea or ignores live measurements.
1. **Pre-register.** The hypothesis, its kill threshold and the dataset window go into
   `knowledge/hypotheses.md` and the cycle's `--notes` before the first run. Results never edit
   the threshold.
2. **The ledger is the denominator & post-commit holdout is the gate.** Every run is logged, including `REJECT` and `ERROR`. Before
   believing a `PASS`, count the ledger runs for the same hypothesis on overlapping data
   (`dataset_index_sha256`, notes). If several variants were tried, the `PASS` must reproduce on
   **fresh post-commit data**: segments recorded *after* the last tuning commit, with an index hash never used before.
3. **The test split is read-only.** `signal-mine` picks weights and λ on train/validation only; its
   OOS numbers are reported, not optimised. Never re-run with changed parameters "until OOS looks
   good" on the same dataset. That is a new hypothesis on new data.
4. **Low degrees of freedom.** Prefer changing one parameter per hypothesis. A strategy whose
   `PASS` needs many tuned knobs is a candidate for `REFUTED`, not promotion.
5. **Bounded loops.** An agent loop states up front its maximum cycles per hypothesis and its
   stop condition (e.g. three consecutive `REJECT`s on fresh data → write `R-XXX` and move on).
6. **Fail loudly.** `ERROR` cycles stop the loop until a human or agent has explained the failure.
   Warnings in `summary.json` (`warnings[]`) mean a report lacked an expected field. Treat the
   numbers as unknown, never as zero.
7. **Append-only everywhere.** Agents never rewrite `ledger.jsonl`, never delete run directories,
   probe artifacts, R2 objects, D1 rows or `REFUTED` entries. No data expires on a timer.
8. **Dual-track hygiene & recursive idea mining:**
   - **Track A (Alpha & Recursive Idea Tree):** Mine ideas by specialized leaf category in `knowledge/idea_tree.yaml`, splitting promising or broad branches into narrower sub-categories for dedicated subagents.
   - **Track B (Code Health, Tooling & 2×/Week Skill Triage):** Continuously remove dead code/slop, simplify architecture, run `cargo bench` + profiling to catch slow code/latency spikes, upgrade logging & microscope tooling, and **twice a week** triage recurring agent mistakes from T3 Code thread logs + failed runs into concise, general-enough project skills under `.claude/skills/<name>/` (symlinked to `.agents/skills/<name>`), pushing mechanical fixes into code/types/tests rather than prose.
   - **Entry points:** [`scripts/loop/`](../scripts/loop/README.md) implements both tracks: `context_digest.py` (the Explore → Context gate in rule 0, plus pre-registration and leaf gates), `track_a_cycle.sh` (one gated Track A cycle with the post-commit holdout of rule 2), `track_b_hygiene.sh` (clippy, tests, Criterion baselines) and `triage_mistakes.py` (the twice-weekly brief over review-fix commits, the ledger, and Claude Code and Antigravity/T3 transcripts). Tests: `scripts/tests/test_loop_harness.sh`.
   - **End of every wave:** sync `knowledge/*.md` and `idea_tree.yaml` with what the wave verified or killed (new `M-`/`R-`/`H-` entries, refuted leaves marked with `refuted_by`), then run `mm kb validate` and `python3 scripts/loop/context_digest.py`.

## 5. The capital gate

The research loop has no path to live orders: the scripts only read recordings, run analysis
subcommands and post summaries. Live capital requires, in order:

1. A cycle with verdict `PASS` (`PromotionVerdict::Pass` from `mm replay --stress`) on fresh post-commit data,
   recorded in the ledger, surviving an independent adversarial review.
2. A `mm shadow` run whose live markouts match the replay expectation within the hypothesis'
   stated tolerance (shadow-vs-replay calibration check).
3. An explicit human (Eriks) sign-off to deploy on an AU-accessible venue (`AGENTS.md`), starting small (`$500–$5,000` capital pool) with a hard **$30–$40 max loss cap** per experiment in `HardRiskGuard` (`config/risk*.yaml`), sizing up only after live markouts confirm.

`UNGATED` (signal-mine only), `REJECT` and `ERROR` can never be promoted, whatever their OOS IC.

## 6. Where everything lives

| Artifact | Location | Owner / writer |
|---|---|---|
| Tick archive | R2 `mm-ticks/ticks/<host>/…` | `mm-r2-shipper` on EC2 |
| Local mirror | `recordings/r2/<key>`, `.r2-sync-manifest.jsonl`, `.quarantine/` | `sync_from_r2.sh` |
| Probe artifacts | `experiments/probes/<stamp>-<kind>.json` + `.meta.json`; host copy in `/var/lib/mm/probes/` | `run_tokyo_probe.sh` |
| Research runs | `experiments/runs/<stamp>-<rand>/` (`summary.json`, per-step reports, `dataset/`) | `run_research_cycle.sh` |
| Experiment ledger | `experiments/ledger.jsonl` | `mm ledger log` only |
| Dashboard history | D1 `endpoint_probes`, `latest_endpoint_probes`, `experiment_runs` | Worker `POST /api/probes`, `POST /api/experiments` |
| Knowledge | `knowledge/*.md` | Humans / agents, by the rules in `knowledge/README.md` |

`experiments/runs/` and `experiments/probes/` are gitignored (large, machine-written). The ledger
and the knowledge base are the committed record; cite run IDs and run directories from them.

## 7. Failure handling

| Symptom | Meaning | Action |
|---|---|---|
| `sync_from_r2.sh` `CONFLICT` | R2 object changed after sync, or a different local file sits at the mirror path | Inspect both; the script never overwrites. Move the local file aside manually if R2 is right |
| `sync_from_r2.sh` quarantine | Download failed size/zstd/md5/sha256 checks | Evidence kept in `recordings/r2/.quarantine/`; rerun to retry |
| `--require-sha256` failures | Object has no SHA-256 reference (current shippers do not set one) | Use the default verification (size + zstd frame checksum + md5 for single-part) |
| Probe `refusing … CPUAffinity` | Chosen core belongs to an active engine/recorder | See §1 *Probing core* |
| Probe `SHA-256 mismatch` | SSM chunk transfer corrupted | Rerun; the host copy stays in `/var/lib/mm/probes/` |
| Probe `no endpoints list` / `no race report` (jq error) or `no probe rows mapped` | `mm probe` JSON shape changed, or every contender failed to connect | Check the `not posted:` warnings; update `scripts/lib/probe_to_api.jq` (single owner of that mapping) if the shape changed |
| `--post` failed | Control plane unreachable or rejected the payload | Payload kept in the run/probe dir; re-POST is idempotent per `run_id` |
