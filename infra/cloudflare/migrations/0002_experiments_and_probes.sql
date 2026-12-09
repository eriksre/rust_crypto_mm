-- rust_crypto_mm Cloudflare D1 schema
-- Migration: 0002_experiments_and_probes.sql
-- Adds endpoint/WS-race probe history and the research experiment ledger.
-- Policy: append-only history tables, ZERO TTL / auto-deletion. Timestamps are UTC epoch ms.
-- Latency columns are analytics summaries (REAL ms/us); NULL means "not measured", never 0.

PRAGMA foreign_keys = ON;

-- ---------------------------------------------------------------------------
-- 1. Endpoint & WS-race probe history (`mm probe endpoints` / `mm probe ws-race`)
--    One row per (probe run, kind, venue, endpoint, resolved IP). Failed probes are stored
--    with `error` set so dead IPs stay visible instead of disappearing.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS endpoint_probes (
  id             INTEGER PRIMARY KEY AUTOINCREMENT,
  run_id         TEXT    NOT NULL CHECK (length(run_id) BETWEEN 1 AND 128),
  kind           TEXT    NOT NULL CHECK (kind IN ('endpoints', 'ws_race')),
  probed_at_ms   INTEGER NOT NULL CHECK (probed_at_ms > 0),
  host           TEXT    NOT NULL CHECK (length(host) BETWEEN 1 AND 128),   -- probing host (e.g. mm-tokyo-1)
  aws_region     TEXT    NOT NULL CHECK (length(aws_region) BETWEEN 1 AND 32),
  venue          TEXT    NOT NULL CHECK (length(venue) BETWEEN 1 AND 64),
  endpoint       TEXT    NOT NULL CHECK (length(endpoint) BETWEEN 1 AND 256), -- hostname or URL probed
  ip             TEXT    NOT NULL CHECK (length(ip) BETWEEN 2 AND 45),
  tcp_p50_ms     REAL    CHECK (tcp_p50_ms IS NULL OR tcp_p50_ms >= 0.0),
  tls_p50_ms     REAL    CHECK (tls_p50_ms IS NULL OR tls_p50_ms >= 0.0),
  origin_p50_ms  REAL    CHECK (origin_p50_ms IS NULL OR origin_p50_ms >= 0.0),
  status_code    INTEGER CHECK (status_code IS NULL OR status_code BETWEEN 100 AND 599),
  edge_pop       TEXT    CHECK (edge_pop IS NULL OR length(edge_pop) BETWEEN 1 AND 64),
  ws_win_pct     REAL    CHECK (ws_win_pct IS NULL OR (ws_win_pct >= 0.0 AND ws_win_pct <= 100.0)),
  ws_lead_p50_us REAL,
  error          TEXT    CHECK (error IS NULL OR length(error) BETWEEN 1 AND 512),
  -- A row is either a measurement or an explicit failure; never an empty shell.
  CHECK (error IS NOT NULL OR tcp_p50_ms IS NOT NULL OR ws_win_pct IS NOT NULL),
  UNIQUE (run_id, kind, venue, endpoint, ip)
);

-- History listing: newest first, optionally filtered by venue or probing region.
CREATE INDEX IF NOT EXISTS idx_endpoint_probes_ts
  ON endpoint_probes (probed_at_ms DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_endpoint_probes_venue_ts
  ON endpoint_probes (venue, probed_at_ms DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_endpoint_probes_region_ts
  ON endpoint_probes (aws_region, probed_at_ms DESC, id DESC);

-- O(1) latest measurement per (probing host, kind, venue, endpoint, IP), upserted in the same
-- D1 batch as the history insert so dashboards never scan the growing history table.
CREATE TABLE IF NOT EXISTS latest_endpoint_probes (
  host           TEXT    NOT NULL CHECK (length(host) BETWEEN 1 AND 128),
  kind           TEXT    NOT NULL CHECK (kind IN ('endpoints', 'ws_race')),
  venue          TEXT    NOT NULL CHECK (length(venue) BETWEEN 1 AND 64),
  endpoint       TEXT    NOT NULL CHECK (length(endpoint) BETWEEN 1 AND 256),
  ip             TEXT    NOT NULL CHECK (length(ip) BETWEEN 2 AND 45),
  run_id         TEXT    NOT NULL CHECK (length(run_id) BETWEEN 1 AND 128),
  probed_at_ms   INTEGER NOT NULL CHECK (probed_at_ms > 0),
  aws_region     TEXT    NOT NULL CHECK (length(aws_region) BETWEEN 1 AND 32),
  tcp_p50_ms     REAL    CHECK (tcp_p50_ms IS NULL OR tcp_p50_ms >= 0.0),
  tls_p50_ms     REAL    CHECK (tls_p50_ms IS NULL OR tls_p50_ms >= 0.0),
  origin_p50_ms  REAL    CHECK (origin_p50_ms IS NULL OR origin_p50_ms >= 0.0),
  status_code    INTEGER CHECK (status_code IS NULL OR status_code BETWEEN 100 AND 599),
  edge_pop       TEXT    CHECK (edge_pop IS NULL OR length(edge_pop) BETWEEN 1 AND 64),
  ws_win_pct     REAL    CHECK (ws_win_pct IS NULL OR (ws_win_pct >= 0.0 AND ws_win_pct <= 100.0)),
  ws_lead_p50_us REAL,
  error          TEXT    CHECK (error IS NULL OR length(error) BETWEEN 1 AND 512),
  CHECK (error IS NOT NULL OR tcp_p50_ms IS NOT NULL OR ws_win_pct IS NOT NULL),
  PRIMARY KEY (host, kind, venue, endpoint, ip)
) WITHOUT ROWID;

-- Dashboard "Endpoints & Latency" ordering and per-region filtering.
CREATE INDEX IF NOT EXISTS idx_latest_endpoint_probes_venue
  ON latest_endpoint_probes (venue, kind, tcp_p50_ms);

CREATE INDEX IF NOT EXISTS idx_latest_endpoint_probes_region_venue
  ON latest_endpoint_probes (aws_region, venue, kind, tcp_p50_ms);

-- ---------------------------------------------------------------------------
-- 2. Research experiment ledger (`mm ledger`, `mm replay --stress`, `mm signal-mine`,
--    `scripts/run_research_cycle.sh`). Immutable: a run_id is written once and never updated,
--    so REJECTed and failed experiments stay on record permanently.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS experiment_runs (
  id              INTEGER PRIMARY KEY AUTOINCREMENT,
  run_id          TEXT    NOT NULL UNIQUE CHECK (length(run_id) BETWEEN 1 AND 128),
  ts_ms           INTEGER NOT NULL CHECK (ts_ms > 0),
  git_sha         TEXT    NOT NULL CHECK (length(git_sha) BETWEEN 7 AND 64),
  kind            TEXT    NOT NULL CHECK (length(kind) BETWEEN 1 AND 32),
  venue           TEXT    CHECK (venue IS NULL OR length(venue) BETWEEN 1 AND 64),
  symbol          TEXT    CHECK (symbol IS NULL OR length(symbol) BETWEEN 1 AND 64),
  dataset         TEXT    NOT NULL CHECK (length(dataset) BETWEEN 1 AND 512),
  oos_ic          REAL    CHECK (oos_ic IS NULL OR (oos_ic >= -1.0 AND oos_ic <= 1.0)),
  net_bps         REAL,
  -- PASS / REJECT mirror mm_metrics::PromotionVerdict; UNGATED = exploratory run with no
  -- promotion gate evaluated; ERROR = the run itself failed.
  verdict         TEXT    NOT NULL CHECK (verdict IN ('PASS', 'REJECT', 'UNGATED', 'ERROR')),
  verdict_reasons TEXT    NOT NULL CHECK (json_valid(verdict_reasons) AND json_type(verdict_reasons) = 'array'),
  summary_json    TEXT    NOT NULL CHECK (json_valid(summary_json) AND length(summary_json) <= 65536)
);

CREATE INDEX IF NOT EXISTS idx_experiment_runs_ts
  ON experiment_runs (ts_ms DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_experiment_runs_kind_ts
  ON experiment_runs (kind, ts_ms DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_experiment_runs_verdict_ts
  ON experiment_runs (verdict, ts_ms DESC, id DESC);

-- venue and symbol are filtered independently (venue+symbol uses one index plus a residual filter).
CREATE INDEX IF NOT EXISTS idx_experiment_runs_venue_ts
  ON experiment_runs (venue, ts_ms DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_experiment_runs_symbol_ts
  ON experiment_runs (symbol, ts_ms DESC, id DESC);
