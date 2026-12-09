-- rust_crypto_mm Cloudflare D1 schema
-- Migration: 0003_probes_kind_index.sql
-- Index-only changes (no table or row changes); safe to apply before or after the Worker deploy.

-- 1. `GET /api/probes?kind=...` (history view) filters on kind and pages newest-first. Without an
--    index leading with kind, SQLite walks idx_endpoint_probes_ts backwards across every
--    `endpoints` row to find `ws_race` rows.
CREATE INDEX IF NOT EXISTS idx_endpoint_probes_kind_ts
  ON endpoint_probes (kind, probed_at_ms DESC, id DESC);

-- 2. The latest view orders failed (NULL tcp_p50_ms) IPs after measured ones:
--    ORDER BY venue, kind, tcp_p50_ms IS NULL, tcp_p50_ms. These expression indexes serve that order
--    (with and without the aws_region filter) without a sort, and replace the 0002 indexes that
--    only matched the old NULL-first order.
CREATE INDEX IF NOT EXISTS idx_latest_endpoint_probes_venue_order
  ON latest_endpoint_probes (venue, kind, tcp_p50_ms IS NULL, tcp_p50_ms);

CREATE INDEX IF NOT EXISTS idx_latest_endpoint_probes_region_venue_order
  ON latest_endpoint_probes (aws_region, venue, kind, tcp_p50_ms IS NULL, tcp_p50_ms);

DROP INDEX IF EXISTS idx_latest_endpoint_probes_venue;
DROP INDEX IF EXISTS idx_latest_endpoint_probes_region_venue;
