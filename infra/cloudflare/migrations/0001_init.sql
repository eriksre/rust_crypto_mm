-- rust_crypto_mm Cloudflare D1 Telemetry & Epistemic Knowledge Base Schema
-- Migration: 0001_init.sql
-- Policy: Append-only historical tables with ZERO TTL / auto-deletion.
-- All timestamps are UTC epoch milliseconds (INTEGER > 0).
-- Financial telemetry columns (*_usd) are read-only analytics summaries; live risk/order math runs
-- strictly in fixed-point i64 (1e-8) inside the Rust engine.

PRAGMA foreign_keys = ON;

-- ---------------------------------------------------------------------------
-- 1. Historical Per-Venue Ingest & Race-Dedup Telemetry Snapshots
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS telemetry_snapshots (
  id                  INTEGER PRIMARY KEY AUTOINCREMENT,
  ts_ms               INTEGER NOT NULL CHECK (ts_ms > 0),
  host                TEXT    NOT NULL CHECK (length(host) BETWEEN 1 AND 128),
  venue               TEXT    NOT NULL CHECK (length(venue) BETWEEN 1 AND 64),
  accepted            INTEGER NOT NULL CHECK (accepted >= 0),
  dups                INTEGER NOT NULL CHECK (dups >= 0),
  dedup_pct           REAL    NOT NULL CHECK (dedup_pct >= 0.0 AND dedup_pct <= 100.0),
  parse_errors        INTEGER NOT NULL CHECK (parse_errors >= 0),
  parse_p50_us        REAL    NOT NULL CHECK (parse_p50_us >= 0.0),
  saved_p95_us        REAL    NOT NULL CHECK (saved_p95_us >= 0.0),
  exchange_lag_p50_ms REAL    NOT NULL,
  UNIQUE (host, venue, ts_ms)
);

-- Supports venue time-series queries and host+venue lookups without full scans
CREATE INDEX IF NOT EXISTS idx_telemetry_snapshots_venue_ts
  ON telemetry_snapshots (venue, ts_ms DESC);

CREATE INDEX IF NOT EXISTS idx_telemetry_snapshots_host_ts
  ON telemetry_snapshots (host, ts_ms DESC);

CREATE INDEX IF NOT EXISTS idx_telemetry_snapshots_ts
  ON telemetry_snapshots (ts_ms DESC);

-- O(1) materialized latest row per (host, venue) updated atomically in the same D1 batch
-- so GET /api/overview never scans growing historical snapshots.
CREATE TABLE IF NOT EXISTS latest_venue_telemetry (
  host                TEXT    NOT NULL CHECK (length(host) BETWEEN 1 AND 128),
  venue               TEXT    NOT NULL CHECK (length(venue) BETWEEN 1 AND 64),
  ts_ms               INTEGER NOT NULL CHECK (ts_ms > 0),
  accepted            INTEGER NOT NULL CHECK (accepted >= 0),
  dups                INTEGER NOT NULL CHECK (dups >= 0),
  dedup_pct           REAL    NOT NULL CHECK (dedup_pct >= 0.0 AND dedup_pct <= 100.0),
  parse_errors        INTEGER NOT NULL CHECK (parse_errors >= 0),
  parse_p50_us        REAL    NOT NULL CHECK (parse_p50_us >= 0.0),
  saved_p95_us        REAL    NOT NULL CHECK (saved_p95_us >= 0.0),
  exchange_lag_p50_ms REAL    NOT NULL,
  PRIMARY KEY (host, venue)
) WITHOUT ROWID;

CREATE INDEX IF NOT EXISTS idx_latest_venue_telemetry_venue_host
  ON latest_venue_telemetry (venue ASC, host ASC);

-- ---------------------------------------------------------------------------
-- 2. Post-Fill Markout Attribution Summaries
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS markout_summaries (
  id               INTEGER PRIMARY KEY AUTOINCREMENT,
  ts_ms            INTEGER NOT NULL CHECK (ts_ms > 0),
  venue            TEXT    NOT NULL CHECK (length(venue) BETWEEN 1 AND 64),
  symbol           TEXT    NOT NULL CHECK (length(symbol) BETWEEN 1 AND 64),
  side             TEXT    NOT NULL CHECK (side IN ('BUY', 'SELL', 'BOTH')),
  fills            INTEGER NOT NULL CHECK (fills >= 0),
  gross_edge_bps   REAL    NOT NULL,
  net_1s_bps       REAL    NOT NULL,
  net_10s_bps      REAL    NOT NULL,
  net_60s_bps      REAL    NOT NULL,
  realized_pnl_usd REAL    NOT NULL,
  UNIQUE (venue, symbol, side, ts_ms)
);

CREATE INDEX IF NOT EXISTS idx_markout_summaries_ts_desc
  ON markout_summaries (ts_ms DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_markout_summaries_venue_symbol_ts
  ON markout_summaries (venue, symbol, ts_ms DESC);

-- ---------------------------------------------------------------------------
-- 3. Runtime Risk Guard & Kill-Switch State History
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS risk_state (
  id                 INTEGER PRIMARY KEY AUTOINCREMENT,
  ts_ms              INTEGER NOT NULL CHECK (ts_ms > 0),
  host               TEXT    NOT NULL CHECK (length(host) BETWEEN 1 AND 128),
  halted             INTEGER NOT NULL CHECK (halted IN (0, 1)),
  halt_reason        TEXT    CHECK (halt_reason IS NULL OR length(halt_reason) <= 512),
  gross_notional_usd REAL    NOT NULL CHECK (gross_notional_usd >= 0.0),
  net_notional_usd   REAL    NOT NULL,
  daily_pnl_usd      REAL    NOT NULL,
  UNIQUE (host, ts_ms)
);

CREATE INDEX IF NOT EXISTS idx_risk_state_host_ts
  ON risk_state (host, ts_ms DESC);

CREATE INDEX IF NOT EXISTS idx_risk_state_halted_ts
  ON risk_state (halted, ts_ms DESC);

-- O(1) latest risk status per host, updated atomically with risk_state inserts
CREATE TABLE IF NOT EXISTS latest_host_risk (
  host               TEXT    NOT NULL PRIMARY KEY CHECK (length(host) BETWEEN 1 AND 128),
  ts_ms              INTEGER NOT NULL CHECK (ts_ms > 0),
  halted             INTEGER NOT NULL CHECK (halted IN (0, 1)),
  halt_reason        TEXT    CHECK (halt_reason IS NULL OR length(halt_reason) <= 512),
  gross_notional_usd REAL    NOT NULL CHECK (gross_notional_usd >= 0.0),
  net_notional_usd   REAL    NOT NULL,
  daily_pnl_usd      REAL    NOT NULL
) WITHOUT ROWID;

CREATE INDEX IF NOT EXISTS idx_latest_host_risk_halted_ts
  ON latest_host_risk (halted DESC, ts_ms DESC);

-- ---------------------------------------------------------------------------
-- 4. Epistemic Knowledge Base Entries (synced from knowledge/*.md)
--    REFUTED entries are preserved permanently and never auto-deleted.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS knowledge_entries (
  id           TEXT    NOT NULL PRIMARY KEY CHECK (length(id) BETWEEN 1 AND 64),
  status       TEXT    NOT NULL CHECK (status IN ('MEASURED', 'ASSUMPTION', 'HYPOTHESIS', 'REFUTED')),
  title        TEXT    NOT NULL CHECK (length(title) BETWEEN 1 AND 256),
  body         TEXT    NOT NULL CHECK (length(body) BETWEEN 1 AND 32768),
  evidence_ref TEXT    NOT NULL DEFAULT '' CHECK (length(evidence_ref) <= 512),
  updated_at   INTEGER NOT NULL CHECK (updated_at > 0)
) WITHOUT ROWID;

CREATE INDEX IF NOT EXISTS idx_knowledge_entries_status_updated
  ON knowledge_entries (status, updated_at DESC, id ASC);

CREATE INDEX IF NOT EXISTS idx_knowledge_entries_updated
  ON knowledge_entries (updated_at DESC, id ASC);
