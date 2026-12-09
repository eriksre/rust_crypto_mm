# Cloudflare Telemetry & Epistemic Knowledge Base Control Plane (`infra/cloudflare/`)

Keeps all operator dashboards, historical telemetry storage (D1), tick archive listings (R2), and epistemic knowledge base browsing completely off the latency-sensitive EC2 trading host.

## Architecture & Guarantees

- **Worker (`src/index.ts`):**
  - **Fail-closed constant-time auth:** Every `/api/*` route checks `Authorization: Bearer <token>` against `env.MM_API_TOKEN` using SHA-256 + `crypto.subtle.timingSafeEqual`. If `MM_API_TOKEN` is unset or outside `16..512` characters (clients may send at most 512), all API routes fail closed with **`503 Service Unavailable`** and `/healthz` reports `auth_configured: false`.
  - **Write-only host token (optional):** set a second secret `MM_INGEST_TOKEN` and put it (as `MM_API_TOKEN`) on trading hosts instead of the operator token. It is accepted only on `POST /api/telemetry` and `POST /api/probes`; every other route answers `403 forbidden`. `MM_API_TOKEN` keeps working everywhere. A set-but-unusable `MM_INGEST_TOKEN` (outside `16..512` characters, or equal to `MM_API_TOKEN`) fails the whole API closed with `503`, like a bad `MM_API_TOKEN`.
  - **Bounded boundary validation:** Enforces explicit payload byte limits (`256 KiB` telemetry, `512 KiB` knowledge sync and probes, `900 KiB` experiments), batch size caps, enum validation, epoch-millisecond timestamps, and finite numeric bounds before touching D1. Rows bound as one `json_each` parameter are refused with `413` above 1,000,000 bytes (D1 documents a 2 MB string limit).
  - **Parameterized D1 batches:** `POST /api/telemetry` writes append-only history (`telemetry_snapshots`, `markout_summaries`, `risk_state`) and updates O(1) materialized current-state tables (`latest_venue_telemetry`, `latest_host_risk`) so `GET /api/overview` never scans growing historical tables. Each history insert and its latest-state upsert commit in the same D1 batch (transaction); a request larger than one 100-statement batch is split between pairs, never inside one, and every statement is an idempotent upsert so a retried request converges. `ts_ms` must be epoch milliseconds: a microsecond value would otherwise sit in the future and freeze the forward-only latest tables.
  - **Probe & experiment history (`migrations/0002_experiments_and_probes.sql`, indexes in `0003_probes_kind_index.sql`):** `POST /api/probes` writes one probe run (up to 500 per-IP rows, each `(venue, endpoint, ip)` at most once) as a single two-statement D1 batch (`json_each` expansion): insert-once history in `endpoint_probes` plus a forward-only upsert of `latest_endpoint_probes`. `POST /api/experiments` inserts immutable `experiment_runs` rows; a re-posted `run_id` is reported as a duplicate and never overwrites the original verdict. History lists page newest-first with keyset cursors (`before_ts_ms` + `before_id`), and every filter/sort combination is index-backed.
  - **Epistemic permanence & zero TTL:** No D1 retention/TTL jobs and no R2 lifecycle expiration rules. `POST /api/knowledge/sync` is upsert-only so `REFUTED` entries are preserved permanently.
  - **Zero-bloat operator UI (`GET /`):** Self-contained dark-mode dashboard (strict CSP, zero external CDN assets, auth-gated via `sessionStorage` bearer token, renders all API strings via `textContent`).

## API Endpoints

| Method & Path | Auth | Purpose |
|---|---|---|
| `GET /` | UI token gate | Dark-mode operator dashboard with three tabs: **Overview** (risk banner, venue health & dedup savings, markout attribution, R2 recordings, Knowledge Base), **Endpoints & Latency** (latest per-IP TCP/TLS RTT and warm TTFB, HTTP status, edge POP, dead IPs with their error, WS race win % / lead; fetched per region from `GET /api/probes?view=latest&limit=1000`, with a visible note when the list is capped) and **Experiments & Signals** (ledger runs, OOS IC, net bps, `PromotionVerdict` badges, per-run summary). |
| `GET /healthz` | Public | Lightweight liveness check (`{ ok, auth_configured }`; leaks no operational data). |
| `POST /api/telemetry` | Bearer | Ingests batched `{ snapshots, markouts, risk }` arrays idempotently into D1. |
| `POST /api/knowledge/sync` | Bearer | Upserts parsed `knowledge/*.md` entries (`MEASURED`, `ASSUMPTION`, `HYPOTHESIS`, `REFUTED`). |
| `GET /api/overview` | Bearer | Concurrent D1 + R2 read returning latest per-venue ingest health, recent markouts, host risk states, knowledge counts, recent R2 recordings (`recordings.items` ≤ 50, `scanned` objects listed, `truncated` when the 20-page listing cap stopped early), latest endpoint probes (`probes.latest`, ≤ 300, measured IPs before failed ones, + `truncated`) and the 50 most recent experiments (`experiments.recent` + `next_cursor`). |
| `GET /api/knowledge` | Bearer | Paginated knowledge entries, optionally filtered by `?status=MEASURED|ASSUMPTION|HYPOTHESIS|REFUTED&limit=100&offset=0`. |
| `POST /api/probes` | Bearer | One `mm probe endpoints` / `ws-race` run: `{run_id, kind: endpoints|ws_race, probed_at_ms, host, aws_region, probes: [{venue, endpoint, ip, tcp_p50_ms?, tls_p50_ms?, origin_p50_ms?, status_code?, edge_pop?, ws_win_pct?, ws_lead_p50_us?, error?}]}`. Each row needs a measurement or an explicit `error`; a `(venue, endpoint, ip)` key may appear once per request. `origin_p50_ms` is the warm keep-alive HTTP time to first byte (TCP RTT included). Idempotent per run. |
| `GET /api/probes` | Bearer | `?view=history` (default; newest first, `limit` ≤ 500, cursor `before_ts_ms`+`before_id`) or `?view=latest` (latest per host/kind/venue/endpoint/IP, measured IPs fastest first then failed ones, `limit` ≤ 1000 + `truncated`, plus `regions: [{aws_region, rows}]` for the whole table). Filters: `venue`, `aws_region`, `kind`. |
| `POST /api/experiments` | Bearer | `{runs: [...]}` (≤ 50) from `scripts/run_research_cycle.sh`: `run_id` (the `mm ledger` run id), `kind` (`research_cycle`, `signal_mine`, `replay_stress`), `verdict` (`PASS`/`REJECT`/`UNGATED`/`ERROR`), `verdict_reasons` (required for REJECT/ERROR), `oos_ic?`, `net_bps?`, `summary` (≤ 64 KiB; request body ≤ 900 KiB). Insert-once. |
| `GET /api/experiments` | Bearer | Newest-first ledger mirror, filters `verdict`, `kind`, `venue`, `symbol`; `limit` ≤ 200; cursor `before_ts_ms`+`before_id`. |
| `GET /api/experiments/:run_id` | Bearer | One run including its full `summary`. |

## Provisioning Workflow (Using `cf` CLI)

Always specify `--profile <name>` and `CLOUDFLARE_ACCOUNT_ID=<id>` explicitly (e.g. your personal Cloudflare profile/account, never relying on `default`).

1. **Create the D1 database (`mm-telemetry`) and R2 bucket (`mm-ticks`):**
   ```bash
   export CF_PROFILE="personal"
   export CLOUDFLARE_ACCOUNT_ID="<your-cloudflare-account-id>"

   cf --profile "$CF_PROFILE" d1 create --name mm-telemetry
   cf --profile "$CF_PROFILE" r2 buckets create --name mm-ticks
   ```
   Do **not** configure any R2 lifecycle/expiration rule on `mm-ticks`.

2. **Create `wrangler.toml` (gitignored) from `wrangler.toml.example`:**
   ```bash
   cd infra/cloudflare
   cp wrangler.toml.example wrangler.toml
   # Paste the database_id returned by `cf d1 create` into wrangler.toml
   ```

3. **Apply the D1 schema migrations in order (`0001_init.sql`, `0002_experiments_and_probes.sql`, `0003_probes_kind_index.sql`):**
   ```bash
   # `cf d1 query` has no --file flag; pass the SQL with full-line comments stripped and the
   # `--sql=` form (a leading "--" would otherwise be parsed as a CLI flag). Both files are
   # idempotent (CREATE/DROP ... IF [NOT] EXISTS), so re-applying is harmless. 0003 only changes
   # indexes and is safe to apply before or after deploying the Worker.
   for f in migrations/0001_init.sql migrations/0002_experiments_and_probes.sql migrations/0003_probes_kind_index.sql; do
     cf -q --profile "$CF_PROFILE" d1 query <database_id> --sql="$(grep -v '^[[:space:]]*--' "$f")"
   done
   ```

4. **Generate and store `MM_API_TOKEN` as a Worker secret (never commit it):**
   ```bash
   TOKEN="$(openssl rand -hex 32)"
   printf '%s' "$TOKEN" | wrangler secret put MM_API_TOKEN
   # Save $TOKEN in your password manager; keep it on your laptop, not on trading hosts

   # Optional write-only token for trading hosts (POST /api/telemetry and /api/probes only)
   INGEST="$(openssl rand -hex 32)"
   printf '%s' "$INGEST" | wrangler secret put MM_INGEST_TOKEN
   # Put $INGEST in /etc/mm/engine.env on the EC2 host as MM_API_TOKEN=<value>
   ```

5. **Typecheck, test and deploy:**
   ```bash
   pnpm install
   pnpm run typecheck   # src and test/
   pnpm run test        # Worker routes against a local D1 + R2 (Miniflare), using migrations/
   pnpm run deploy
   ```

## Smoke Testing Endpoints

```bash
export CONTROL_PLANE_URL="https://mm-control-plane.<subdomain>.workers.dev"
export MM_API_TOKEN="<your-token>"

# 1. Verify fail-closed auth (should return 401 without token)
curl -i "${CONTROL_PLANE_URL}/api/overview"

# 2. Push a sample telemetry batch
curl -fsS -X POST "${CONTROL_PLANE_URL}/api/telemetry" \
  -H "Authorization: Bearer ${MM_API_TOKEN}" \
  -H "Content-Type: application/json" \
  -d '{
    "snapshots": [{
      "ts_ms": 1796800000000,
      "host": "mm-tokyo-1",
      "venue": "binance-futures",
      "accepted": 12450,
      "dups": 11980,
      "dedup_pct": 49.0,
      "parse_errors": 0,
      "parse_p50_us": 4.2,
      "saved_p95_us": 420.5,
      "exchange_lag_p50_ms": 2.1
    }],
    "risk": [{
      "ts_ms": 1796800000000,
      "host": "mm-tokyo-1",
      "halted": false,
      "halt_reason": null,
      "gross_notional_usd": 1250.0,
      "net_notional_usd": -150.0,
      "daily_pnl_usd": 18.45
    }]
  }'

# 3. Push one probe row and one experiment run, then read them back
curl -fsS -X POST "${CONTROL_PLANE_URL}/api/probes" \
  -H "Authorization: Bearer ${MM_API_TOKEN}" -H "Content-Type: application/json" \
  -d '{"run_id":"probe-smoke-1","kind":"endpoints","probed_at_ms":1796800000000,"host":"mm-tokyo-1",
       "aws_region":"ap-northeast-1","probes":[{"venue":"binance-futures","endpoint":"fstream.binance.com",
       "ip":"13.112.155.21","tcp_p50_ms":0.41,"status_code":200}]}'
curl -fsS -H "Authorization: Bearer ${MM_API_TOKEN}" "${CONTROL_PLANE_URL}/api/probes?view=latest" | jq .
curl -fsS -H "Authorization: Bearer ${MM_API_TOKEN}" "${CONTROL_PLANE_URL}/api/experiments?verdict=PASS" | jq .

# 4. Query overview & knowledge
curl -fsS -H "Authorization: Bearer ${MM_API_TOKEN}" "${CONTROL_PLANE_URL}/api/overview" | jq .
curl -fsS -H "Authorization: Bearer ${MM_API_TOKEN}" "${CONTROL_PLANE_URL}/api/knowledge?status=MEASURED" | jq .
```
