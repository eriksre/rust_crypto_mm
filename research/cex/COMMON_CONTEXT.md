# CEX & Off-Chain CLOB-DEX Research Storm — Common Context (Wave 1)

## Eriks's Goal & Hard Constraints
> "essentially, we wanna do competitive stuff in un-competitive places... the only constraint is going to be to make as much money as possible, so if something does or looks like it could make money, provided it doesn't break australian law, and provided I can physically do it as an australian, then I want to be doing it... we definitely need to add waaayyyy more venues. like, all of the major dexes will already be being smashed by wintermute, for sure... starting capital 500-5000... any trading experiments should be capped at lets say $30-40 in losses at this stage."

Read [`AGENTS.md`](../../AGENTS.md), [`knowledge/README.md`](../../knowledge/README.md), [`knowledge/measured.md`](../../knowledge/measured.md) (especially `M-010`, `M-011`, `M-012`), and [`knowledge/idea_tree.yaml`](../../knowledge/idea_tree.yaml) before starting.

### Non-Negotiable Constraints
1. **Australian Resident / AU Passport Only:** Every venue proposed for live execution must be legal under Australian law and physically accessible/KYC-able with an Australian passport (no other passports). Explicitly classify every venue as:
   - `TRADABLE_AU_KYC` (CEX accepting AU passport; note spot vs derivatives eligibility if split)
   - `TRADABLE_AU_PERMISSIONLESS` (wallet-based CLOB-DEX / app-chain not geo-blocking AU)
   - `SIGNAL_ONLY` (unreachable for AU execution, e.g., KRW/JPY resident fiat rails or US-only — still valuable as free direct WS lead feeds!)
   - `REFUTED` (AU geo-blocked, dead API, or wash-traded zombie)
2. **No Artificial Tokyo or AWS Lock-In:** Tokyo `ap-northeast-1a` (`i-01c6e07671a8d4668`) is our *current* live box, NOT a constraint. If a juicy AU-tradable pocket lives in Singapore, Seoul, London, Dublin, Frankfurt, Virginia, Zurich, or a non-AWS datacenter/VPS (Equinix, Azure, GCP, Vultr, Hetzner), report that exact hosting opportunity (compute budget `<= $300/mo`, zero long-term lock-in — On-Demand / cancel-anytime only).
3. **Starting Capital & Risk Profile:** `$500–$5,000` starting pool, **$30–$40 hard max loss cap** per live experiment, explicit operator sign-off before any live trading. Small per-pocket capacity ceilings (`$50k–$500k/yr` or `$1k–$10k` top-5 book depth) are a **moat** that keeps Wintermute/SIG/Optiver/HRT out — prioritize them!
4. **Zero Spending & Read-Only Only in Wave 1:** Do NOT spin up new EC2 instances, do NOT restart `mm-recorder`, do NOT place orders, do NOT use private API keys, and do NOT modify Rust crates, `Cargo.toml`, `knowledge/*.md`, or other squads' directories.

## Already-Captured Fresh Evidence on Disk & Live Tokyo Host (Use Before Re-Probing!)
- **Local fresh Tokyo probe dumps (2026-12-09):**
  - `experiments/probes/20261209T115138Z-endpoints.json` (613 KB: 284 resolved IPs across 18 built-in venues + alternates from Tokyo `apne1-az4`)
  - `experiments/probes/20261209T115148Z-markets.json` (7.5 MB: 16-venue perp market scan with spreads, volumes, funding, leader basis)
  - `experiments/probes/20261209T120538Z-ws-race.json` (22 KB: 16-contender Binance Futures WS IP/shard race)
  - `experiments/probes/tokyo-long-tail-50.json` (1.1 MB: 50 long-tail venues probed from Tokyo `apne1-az4`)
  - `config/long_tail_candidates.yaml` & `knowledge/long_tail_venues.md`
  - `research/defi/squad4_hip3_cex_dex.md` & `research/defi/raw/wave2/verify_02_hip3_and_lighter.json` (HIP-3 & Lighter long-tail baselines)
- **Live Tokyo EC2 (`i-01c6e07671a8d4668`, `ap-northeast-1a` / `apne1-az4`, AWS profile `personal`, region `ap-northeast-1`):**
  - `mm-recorder` is active on isolated core 1 (`BTC, ETH, SOL, DOGE, XRP, SUI` across 17/18 venues; 83+ finalized segments / 1.5+ GB in `/var/lib/mm/recordings/finalized`, plus 343 MB in `/var/lib/mm/recordings/tokyo_alts_15m_20261209T124216Z`).
  - `mm-engine` is inactive, so **isolated cores 2 and 3 are free** for short read-only `mm probe` / `mm inspect` / `mm lead-lag` / `mm zoom` commands via SSM (never share core 1 with `mm-recorder`!).
  - **AWS SSM caution:** Never dump `/etc/mm/*.env` or any secret token; keep remote commands strictly read-only and bounded (`timeout 90s`).

## Epistemic Standards (Strict)
- Every empirical claim MUST be tagged `[MEASURED]` with exact endpoint/command, UTC timestamp, vantage (`Sydney AU` vs `Tokyo apne1-az4`), sample size `N`, and saved compact raw evidence under `research/cex/raw/<your-squad>/` (`<500 KB` per file).
- Docs, public fee tables, KYC assumptions, or intuition MUST be tagged `[ASSUMPTION]`.
- Shark tanks, wash-traded zombies, broken APIs, and negative-EV ideas MUST be explicitly recorded in your **Shark Tanks & Traps Ruled Out (`REFUTED`)** section — never deleted or glossed over.
- If an endpoint fails (403, 429, 426, NXDOMAIN, timeout), record the exact failure loudly — never coerce missing values to `0`.

## Required Report Structure
Each squad writes ONE markdown report to `research/cex/<squad_name>.md` and saves reusable scripts in `research/cex/scripts/<your-squad>/` and compact raw outputs in `research/cex/raw/<your-squad>/`:
1. **Method & Provenance:** Exact data sources, endpoints/commands run, UTC timestamps, vantages, sample sizes `N`, and explicit API/access failures.
2. **Shark Tanks, Wash-Vol Mirages & Traps Ruled Out (`REFUTED`):** Concrete measured evidence of what to avoid and why.
3. **Top Findings / Candidate Uncompetitive Pockets (or Tooling/Asymmetry Discoveries):**
   - Exact venue(s), pair(s)/endpoints, AU eligibility classification, and hosting/colocation region (AWS or non-AWS).
   - Concrete economic or systems mechanism + why Wintermute/HRT/SIG skip it (or why it beats retail defaults).
   - `[MEASURED]` evidence (spreads, depth at `$500/$2k/$5k`, print counts, persistence, lag/latency deltas, fee-adjusted net edge at Tier-0).
   - Traps, unknowns, and exact Wave 2 verification test + anti-cheat kill criteria.
4. **Proposed New Sub-Categories for `knowledge/idea_tree.yaml`:** 3–6 sharper, narrower sub-categories your squad uncovered that future specialized subagents should mine next.
5. **Raw Data & Script Inventory:** Exact paths to all scripts and raw JSON/JSONL outputs created.
