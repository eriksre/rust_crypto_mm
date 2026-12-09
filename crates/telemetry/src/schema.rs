//! Wire records for `POST /api/telemetry`, field-for-field identical to the `TelemetrySnapshotInput`,
//! `MarkoutSummaryInput`, `RiskStateInput` and `TelemetryBatchPayload` interfaces in
//! `infra/cloudflare/src/index.ts`.
//!
//! Each record is validated against the Worker's bounds *before* it is queued: one bad record
//! would otherwise make the Worker reject (HTTP 400) the whole batch it travels in.
//! The `*_usd` / `*_bps` floats are dashboard analytics summaries derived from the engine's
//! fixed-point state; they never feed back into trading decisions.

use serde::{Deserialize, Serialize};

/// Worker per-request caps (`LIMITS` in `index.ts`).
pub const MAX_SNAPSHOTS_PER_BATCH: usize = 200;
pub const MAX_MARKOUTS_PER_BATCH: usize = 200;
pub const MAX_RISK_PER_BATCH: usize = 50;
pub const TELEMETRY_MAX_BYTES: usize = 256 * 1024;

/// JavaScript `Number.MAX_SAFE_INTEGER`; larger integers lose precision in the Worker.
const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;

/// Per-venue ingest + race/dedup health (`TelemetrySnapshotInput`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VenueSnapshot {
    pub ts_ms: i64,
    pub host: String,
    pub venue: String,
    pub accepted: u64,
    pub dups: u64,
    pub dedup_pct: f64,
    pub parse_errors: u64,
    pub parse_p50_us: f64,
    pub saved_p95_us: f64,
    pub exchange_lag_p50_ms: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum MarkoutSide {
    Buy,
    Sell,
    Both,
}

/// Post-fill markout attribution summary (`MarkoutSummaryInput`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MarkoutSummary {
    pub ts_ms: i64,
    pub venue: String,
    pub symbol: String,
    pub side: MarkoutSide,
    pub fills: u64,
    pub gross_edge_bps: f64,
    pub net_1s_bps: f64,
    pub net_10s_bps: f64,
    pub net_60s_bps: f64,
    pub realized_pnl_usd: f64,
}

/// Runtime risk-guard / kill-switch state (`RiskStateInput`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RiskState {
    pub ts_ms: i64,
    pub host: String,
    pub halted: bool,
    pub halt_reason: Option<String>,
    pub gross_notional_usd: f64,
    pub net_notional_usd: f64,
    pub daily_pnl_usd: f64,
}

/// One `POST /api/telemetry` body (`TelemetryBatchPayload`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct TelemetryBatch {
    pub snapshots: Vec<VenueSnapshot>,
    pub markouts: Vec<MarkoutSummary>,
    pub risk: Vec<RiskState>,
}

impl TelemetryBatch {
    pub fn len(&self) -> usize {
        self.snapshots.len() + self.markouts.len() + self.risk.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// `true` once any array reaches its Worker cap; the batch must be sent before adding more.
    pub fn is_full(&self) -> bool {
        self.snapshots.len() >= MAX_SNAPSHOTS_PER_BATCH
            || self.markouts.len() >= MAX_MARKOUTS_PER_BATCH
            || self.risk.len() >= MAX_RISK_PER_BATCH
    }

    /// Splits the records (in `snapshots`, `markouts`, `risk` order) into a first half of
    /// `ceil(len / 2)` and a second half of the rest, so both halves are non-empty whenever
    /// `len >= 2` (used when a serialized batch exceeds the body limit).
    pub fn split_in_half(mut self) -> (Self, Self) {
        let mut keep = self.len().div_ceil(2);
        let second = Self {
            snapshots: split_after(&mut self.snapshots, &mut keep),
            markouts: split_after(&mut self.markouts, &mut keep),
            risk: split_after(&mut self.risk, &mut keep),
        };
        (self, second)
    }

    pub fn push(&mut self, record: TelemetryRecord) {
        match record {
            TelemetryRecord::Snapshot(s) => self.snapshots.push(s),
            TelemetryRecord::Markout(m) => self.markouts.push(m),
            TelemetryRecord::Risk(r) => self.risk.push(r),
        }
    }
}

/// Keeps the first `keep` items of `v` (spending them from `keep`) and returns the rest.
fn split_after<T>(v: &mut Vec<T>, keep: &mut usize) -> Vec<T> {
    let kept = (*keep).min(v.len());
    *keep -= kept;
    v.split_off(kept)
}

/// A single queued telemetry item.
#[derive(Debug, Clone, PartialEq)]
pub enum TelemetryRecord {
    Snapshot(VenueSnapshot),
    Markout(MarkoutSummary),
    Risk(RiskState),
}

impl From<VenueSnapshot> for TelemetryRecord {
    fn from(v: VenueSnapshot) -> Self {
        Self::Snapshot(v)
    }
}

impl From<MarkoutSummary> for TelemetryRecord {
    fn from(v: MarkoutSummary) -> Self {
        Self::Markout(v)
    }
}

impl From<RiskState> for TelemetryRecord {
    fn from(v: RiskState) -> Self {
        Self::Risk(v)
    }
}

impl TelemetryRecord {
    /// Applies the Worker's `parseTelemetryBatch` bounds to this record.
    pub fn validate(&self) -> Result<(), String> {
        match self {
            Self::Snapshot(s) => {
                check_ts("snapshot.ts_ms", s.ts_ms)?;
                check_str("snapshot.host", &s.host, 128)?;
                check_str("snapshot.venue", &s.venue, 64)?;
                check_count("snapshot.accepted", s.accepted)?;
                check_count("snapshot.dups", s.dups)?;
                check_num("snapshot.dedup_pct", s.dedup_pct, 0.0, 100.0)?;
                check_count("snapshot.parse_errors", s.parse_errors)?;
                check_num("snapshot.parse_p50_us", s.parse_p50_us, 0.0, 1e9)?;
                check_num("snapshot.saved_p95_us", s.saved_p95_us, 0.0, 1e9)?;
                check_num(
                    "snapshot.exchange_lag_p50_ms",
                    s.exchange_lag_p50_ms,
                    -600_000.0,
                    600_000.0,
                )
            }
            Self::Markout(m) => {
                check_ts("markout.ts_ms", m.ts_ms)?;
                check_str("markout.venue", &m.venue, 64)?;
                check_str("markout.symbol", &m.symbol, 64)?;
                check_count("markout.fills", m.fills)?;
                check_num(
                    "markout.gross_edge_bps",
                    m.gross_edge_bps,
                    -100_000.0,
                    100_000.0,
                )?;
                check_num("markout.net_1s_bps", m.net_1s_bps, -100_000.0, 100_000.0)?;
                check_num("markout.net_10s_bps", m.net_10s_bps, -100_000.0, 100_000.0)?;
                check_num("markout.net_60s_bps", m.net_60s_bps, -100_000.0, 100_000.0)?;
                check_num("markout.realized_pnl_usd", m.realized_pnl_usd, -1e12, 1e12)
            }
            Self::Risk(r) => {
                check_ts("risk.ts_ms", r.ts_ms)?;
                check_str("risk.host", &r.host, 128)?;
                if let Some(reason) = &r.halt_reason {
                    let len = utf16_len(reason.trim());
                    if len > 512 {
                        return Err(format!("risk.halt_reason length {len} exceeds 512"));
                    }
                }
                check_num("risk.gross_notional_usd", r.gross_notional_usd, 0.0, 1e12)?;
                check_num("risk.net_notional_usd", r.net_notional_usd, -1e12, 1e12)?;
                check_num("risk.daily_pnl_usd", r.daily_pnl_usd, -1e12, 1e12)
            }
        }
    }
}

/// String length as JavaScript measures it (UTF-16 code units).
pub fn utf16_len(s: &str) -> usize {
    s.encode_utf16().count()
}

fn check_ts(field: &str, ts_ms: i64) -> Result<(), String> {
    if ts_ms < 1 || ts_ms as u64 > MAX_SAFE_INTEGER {
        return Err(format!(
            "{field} must be a positive epoch-ms integer, got {ts_ms}"
        ));
    }
    Ok(())
}

fn check_count(field: &str, v: u64) -> Result<(), String> {
    if v > MAX_SAFE_INTEGER {
        return Err(format!(
            "{field} = {v} exceeds JavaScript's safe integer range"
        ));
    }
    Ok(())
}

fn check_str(field: &str, v: &str, max: usize) -> Result<(), String> {
    let len = utf16_len(v.trim());
    if !(1..=max).contains(&len) {
        return Err(format!("{field} length must be in 1..={max}, got {len}"));
    }
    Ok(())
}

fn check_num(field: &str, v: f64, min: f64, max: f64) -> Result<(), String> {
    if !v.is_finite() || v < min || v > max {
        return Err(format!(
            "{field} must be a finite number in {min}..={max}, got {v}"
        ));
    }
    Ok(())
}
