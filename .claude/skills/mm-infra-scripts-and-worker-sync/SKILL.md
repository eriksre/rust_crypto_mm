---
name: mm-infra-scripts-and-worker-sync
description: Use when editing rust_crypto_mm shell scripts under scripts/, AWS host tooling or systemd units under infra/aws, the Cloudflare Worker or D1 schema under infra/cloudflare, or any mm CLI JSON that a script, jq mapper or the Worker reads.
metadata:
  areas: scripts infra/aws infra/cloudflare
---

# Scripts, infra and Worker sync

## Shell

- Scripts run on macOS `/bin/bash` 3.2 as well as Linux bash: no associative arrays, `mapfile` or
  `${x,,}`, and arrays under `set -u` expand as `${a[@]+"${a[@]}"}`. Reuse `scripts/lib/common.sh`
  for logging, token checks and control-plane POSTs rather than rewriting them.
- Under `set -euo pipefail`, guard every exit status you expect to be nonzero, such as grep with no
  match or `wait` on a killed pid, and fail closed when a safety check cannot produce its count.
- Validate arguments and environment before long work starts, so a bad setting fails in seconds,
  not after a probe or cycle.

## Secrets

- Secrets never reach argv, logs, URLs or error text. Hand tokens to curl through a stdin
  `--config`, reject control characters (a newline starts a new curl directive), and escape `\`
  and `"` in config values. Strip userinfo, query and fragment from URLs before logging or storing
  argv.

## One contract, every consumer

- When a Rust JSON field, file suffix, flag or env name changes, update every reader in the same
  change: jq mappers, the Worker, systemd units and scripts. A reader warns about or rejects a
  missing field by name; it never reads null as a value.
- Each mapping has one owner, such as `scripts/lib/probe_to_api.jq` for probe rows. Extend it rather
  than writing a second.

## Worker and D1

- Fit the Worker's limits on the client: split POSTs by rows and by bytes, cut strings to the
  Worker's caps in UTF-16 units, and send epoch milliseconds. The limits live in `LIMITS` in
  `infra/cloudflare/src/index.ts`.
- The Worker refuses oversize input with 413 before D1 can fail: it counts body bytes while reading
  and decodes UTF-8 strictly.
- Treat a 2xx as delivered only when the response confirms every row. Keep a history insert and its
  latest-state upsert in one D1 batch, and keep POSTs idempotent per run id so a retry cannot
  duplicate rows.
- A capped or paginated listing says it is capped and sorts failed rows last.

## Hosts

- Hot-path units (mm-engine, mm-recorder) take only hardening systemd applies once at start. No
  per-syscall or per-packet BPF (`SystemCallFilter=`, `RestrictAddressFamilies=`,
  `ProtectKernelTunables=`, `IPAddressDeny=`), and no `MemoryDenyWriteExecute=` (the Lighter
  signer's Go runtime needs writable and executable memory).
- Leave `WatchdogSec=` off until `mm` sends sd_notify heartbeats; otherwise systemd kills the engine.

## Proving it

Each script change gets a case in `scripts/tests/` with fakes on PATH for aws, mm and curl and a
local double for the Worker. Tests never call real AWS, R2 or the Worker.
