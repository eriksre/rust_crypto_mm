# DeFi Uncompetitive-Edge Swarm Recon — Common Context

## Eriks's Goal (quoted)
> "I absolutely do not wanna be anywhere that wintermute, sig, optiver, hrt etc etc compete for. you won't be able to find out exactly where because they won't publish it, but they will be in obvious shit. eg, a braindead example is making on every major exchange. they will be there, without a doubt... the general gist is to do uncompetitive things in uncompetitive markets though... pls delegate a swarm of neon subagents to do a bunch of research, and get to the end point of proposing running a strategy. tests, data, code all built, latency optimised (if we're able to do so) etc etc. all that should be left for me to do is essentially to create any accounts that I need to create, and to press run on either tests or strategies or both. there should be several strategies at the end of this"

## Repository & Epistemic Rules
- Read [`AGENTS.md`](../../AGENTS.md) and [`knowledge/README.md`](../../knowledge/README.md) before writing code or claims.
- **No guessing or blog-post hand-waving.** Every empirical claim MUST come from a live public API call, public RPC query, or on-chain contract/block read run in this session, tagged `[MEASURED]` with exact endpoint/command, UTC timestamp, sample size `N`, and saved raw JSON/JSONL output under `research/defi/raw/<your-squad>/` (keep raw files compact, e.g. <500 KB each; larger dumps go in `data/defi/<your-squad>/`).
- Anything from docs, intuition, or unmeasured assumptions MUST be tagged `[ASSUMPTION]`.
- If an endpoint is unreachable, rate-limited, or returns empty/error data, record it explicitly as a failure/gap — never substitute zeroes or fabricate numbers.
- **Zero spending, zero live keys, zero live order entry.** Read-only public endpoints and public RPCs only.

## How We Distinguish "Shark Tank" from "Uncompetitive Pocket"
We want measurable evidence on-chain/via APIs, not vibes:
1. **Competition temperature:** tip/priority-fee share of gross profit (if >60–80%, shark tank), revert density in contested blocks, number of distinct competing bots, and spread compression.
2. **Time-to-close / Delay sensitivity:** Does the mispricing/opportunity persist across consecutive blocks or snapshots (+2s, +5s, +15s, +30s)? If it vanishes inside 1 block, it's a latency war.
3. **Capacity ceiling & friction moat:** Why do Wintermute/SIG/Optiver/HRT skip it? (e.g., $50k–$1.5M/yr per-pocket cap, weird contract math/multi-hop unwind, non-standard collateral, fresh chain/venue without standard tooling, Tier-2/long-tail fragmentation).
4. **Trap check:** Flag fee-on-transfer tokens, rebasing balances, decimal quirks (6 vs 8 vs 18), withdrawal queue locks, bad debt (collateral < debt), or oracle/TWAP guards that make a spreadsheet spread uncapturable.

## Required Report Structure
Each squad writes ONE report to `research/defi/<squad_name>.md` containing:
1. **Method & Provenance:** Exact endpoints, chains/protocols scanned, UTC timestamps, sample sizes `N`, and links to saved raw JSON/JSONL files.
2. **Shark Tanks Ruled Out (`REFUTED` / avoid):** What you measured that *is* hyper-competitive or fake/trapped, with numbers.
3. **Top 2–4 Candidate Uncompetitive Pockets:** For each pocket:
   - Exact protocol(s), chain(s), contract addresses / market IDs / API endpoints.
   - Exact economic mechanism & step-by-step execution flow (atomic vs inventory-bearing, flash-loanable or capital needed).
   - `[MEASURED]` live evidence (observed spreads, frequencies, persistence across repeated samples, fees/gas, estimated net bps & rough monthly capacity).
   - Failure modes, traps checked, and unknowns still needing fork/shadow verification.
   - What accounts/wallets/RPC keys Eriks would need to run it.
4. **Raw Data Inventory:** Paths to all saved raw data files and scripts you wrote to collect them.

## Machine Hygiene
- Do NOT touch existing Rust crates, `Cargo.toml`, `knowledge/*.md`, or other squads' `research/defi/` files during Wave 1.
- Keep scripts inside `research/defi/scripts/<your-squad>/` (Python 3 / `uv` / `curl` / `jq` are installed).
- Be respectful of public RPC/API rate limits (bounded concurrency, explicit timeouts, backoff on 429).
