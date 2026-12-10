---
name: mm-infra-scripts-and-worker-sync
description: Use when editing rust_crypto_mm shell scripts under scripts/, AWS host tooling or systemd units under infra/aws, the Cloudflare Worker or D1 schema under infra/cloudflare, or any mm CLI JSON that a script, jq mapper or the Worker reads.
---

# Scripts, infra and Worker sync

## Shell

- Scripts run on macOS `/bin/bash` 3.2 as well as Linux bash: no associative arrays, `mapfile` or
  `${x,,}`; arrays under `set -u` expand as `${a[@]+"${a[@]}"}`; and no heredoc inside `$(...)`,
  which 3.2 fails to parse when the body holds an apostrophe or parenthesis (write the text to a
  file or emit it from a function instead).
- Syntax-check each script on its own with `/bin/bash -n <file>`. Given several files, `bash -n`
  checks only the first and treats the rest as its arguments.
- Reuse `scripts/lib/common.sh` for logging, token checks and control-plane POSTs rather than
  rewriting them.
- Under `set -euo pipefail`, guard every exit status you expect to be nonzero, such as grep with no
  match or `wait` on a killed pid, and fail closed when a safety check cannot produce its count.
- Validate arguments and environment before long work starts, so a bad setting fails in seconds.

## Secrets

- Secrets never reach argv, logs, URLs or error text. Hand tokens to curl through a stdin
  `--config`, reject control characters (a newline starts a new curl directive), and escape `\`
  and `"` in config values. Strip userinfo, query and fragment from URLs before logging or storing
  argv.

## One contract, every consumer

- When a Rust JSON field, file suffix, flag or env name changes, update every reader in the same
  change: jq mappers, the Worker, systemd units and scripts. A reader warns about or rejects a
  missing field by name; it never reads null as a value.
- Each mapping has one owner, such as a single jq mapper under `scripts/lib/`. Extend it rather
  than writing a second.

## Worker and D1

- Fit the Worker's limits on the client, taking them from the Worker source rather than copying
  numbers: split POSTs by rows and by bytes, cut strings in UTF-16 units, send epoch milliseconds.
- The Worker refuses oversize input with 413 before D1 can fail: it counts body bytes while reading
  and decodes UTF-8 strictly.
- Treat a 2xx as delivered only when the response confirms every row. Keep a history insert and its
  latest-state upsert in one D1 batch, and keep POSTs idempotent per run id so a retry cannot
  duplicate rows.
- A capped or paginated listing says it is capped and sorts failed rows last.

## Hosts

- Latency-critical units take only hardening systemd applies once at start (mounts, namespaces,
  capability sets). Nothing evaluated on every syscall or packet (seccomp or cgroup BPF filters),
  and nothing that breaks a JIT or Go runtime inside the process, such as denying
  writable-executable memory.
- Leave the systemd watchdog off until the binary sends heartbeats; otherwise systemd kills a
  healthy engine.
- Secret env files stay root-only; a unit gets them through `EnvironmentFile=`, and only the units
  that need them declare it.
- `infra/aws/tests/test_systemd_units.sh` checks these on the unit files; extend it with the unit.
- No new cloud box except a temporary test box torn down right after, or live trading with Eriks's
  sign-off (AGENTS.md).

## Proving it

Each script change gets a case in `scripts/tests/` (or `infra/aws/tests/`) with fakes on PATH for
aws, mm and curl and a local double for the Worker. Tests never call real AWS, R2 or the Worker.
