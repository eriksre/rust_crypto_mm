# Cloudflare Telemetry & Epistemic Knowledge Base Control Plane (`infra/cloudflare/`)

Keeps all operator dashboards, historical telemetry storage (D1), tick archive listings (R2), and epistemic knowledge base browsing completely off the latency-sensitive EC2 trading host.

## Architecture & Guarantees

- **Worker (`src/index.ts`):**
  - **Fail-closed constant-time auth:** Every `/api/*` route checks `Authorization: Bearer <token>` against `env.MM_API_TOKEN` using SHA-256 + `crypto.subtle.timingSafeEqual`. If `MM_API_TOKEN` is unset or `< 16` characters, all API routes fail closed with **`503 Service Unavailable`**.
  - **Bounded boundary validation:** Enforces explicit payload byte limits (`256 KiB` telemetry, `512 KiB` knowledge sync), batch size caps, enum validation, and finite numeric bounds before touching D1.
  - **Parameterized atomic D1 batches:** `POST /api/telemetry` writes append-only history (`telemetry_snapshots`, `markout_summaries`, `risk_state`) and updates O(1) materialized current-state tables (`latest_venue_telemetry`, `latest_host_risk`) atomically so `GET /api/overview` never scans growing historical tables.
  - **Epistemic permanence & zero TTL:** No D1 retention/TTL jobs and no R2 lifecycle expiration rules. `POST /api/knowledge/sync` is upsert-only so `REFUTED` entries are preserved permanently.
  - **Zero-bloat operator UI (`GET /`):** Self-contained dark-mode dashboard (strict CSP, zero external CDN assets, auth-gated via `sessionStorage` bearer token, renders all API strings via `textContent`).

## API Endpoints

| Method & Path | Auth | Purpose |
|---|---|---|
| `GET /` | UI token gate | Dark-mode operator dashboard (risk banner, venue health & dedup savings, markout attribution, R2 recordings, Knowledge Base tabs). |
| `GET /healthz` | Public | Lightweight liveness check (`{ ok, auth_configured }`; leaks no operational data). |
| `POST /api/telemetry` | Bearer | Ingests batched `{ snapshots, markouts, risk }` arrays idempotently into D1. |
| `POST /api/knowledge/sync` | Bearer | Upserts parsed `knowledge/*.md` entries (`MEASURED`, `ASSUMPTION`, `HYPOTHESIS`, `REFUTED`). |
| `GET /api/overview` | Bearer | Concurrent D1 + R2 read returning latest per-venue ingest health, recent markouts, host risk states, knowledge counts, and recent R2 recordings. |
| `GET /api/knowledge` | Bearer | Paginated knowledge entries, optionally filtered by `?status=MEASURED|ASSUMPTION|HYPOTHESIS|REFUTED&limit=100&offset=0`. |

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

3. **Apply the D1 schema migration (`migrations/0001_init.sql`):**
   ```bash
   # Using cf CLI (or `pnpm run d1:migrate:remote` via wrangler):
   cf --profile "$CF_PROFILE" d1 query <database_id> --file migrations/0001_init.sql
   ```

4. **Generate and store `MM_API_TOKEN` as a Worker secret (never commit it):**
   ```bash
   TOKEN="$(openssl rand -hex 32)"
   printf '%s' "$TOKEN" | wrangler secret put MM_API_TOKEN
   # Save $TOKEN in your password manager and in /etc/mm/*.env on the EC2 host
   ```

5. **Typecheck and deploy:**
   ```bash
   pnpm install
   pnpm run typecheck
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

# 3. Query overview & knowledge
curl -fsS -H "Authorization: Bearer ${MM_API_TOKEN}" "${CONTROL_PLANE_URL}/api/overview" | jq .
curl -fsS -H "Authorization: Bearer ${MM_API_TOKEN}" "${CONTROL_PLANE_URL}/api/knowledge?status=MEASURED" | jq .
```
