use std::collections::BTreeMap;
use std::fmt;

use hdrhistogram::Histogram;
use mm_core::{NormalizedEvent, StreamKind, VenueId};
use serde::{Deserialize, Serialize};

const MAX_LATENCY_NS: u64 = 60_000_000_000;
const MAX_CLOCK_SKEW_NS: u64 = 3_600_000_000_000; // 1 hour
const MAX_GAP_NS: u64 = 3_600_000_000_000; // 1 hour
const DEFAULT_STALL_THRESHOLD_MS: u64 = 5_000;

/// Quantile summary for latency histograms in microseconds.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub struct LatencySnapshot {
    pub count: u64,
    pub p50_us: f64,
    pub p95_us: f64,
    pub p99_us: f64,
    pub max_us: f64,
}

/// HdrHistogram-backed latency tracker (nanosecond internal resolution, microsecond reporting).
pub struct LatencySummary {
    hist: Histogram<u64>,
}

impl Default for LatencySummary {
    fn default() -> Self {
        Self::new()
    }
}

impl LatencySummary {
    pub fn new() -> Self {
        Self {
            hist: Histogram::new_with_bounds(1, MAX_LATENCY_NS, 3)
                .expect("valid hdrhistogram bounds"),
        }
    }

    #[inline]
    pub fn record_ns(&mut self, ns: u64) {
        let clamped = ns.min(MAX_LATENCY_NS);
        let _ = self.hist.record(clamped);
    }

    #[inline]
    pub fn len(&self) -> u64 {
        self.hist.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.hist.is_empty()
    }

    pub fn snapshot(&self) -> LatencySnapshot {
        if self.hist.is_empty() {
            return LatencySnapshot::default();
        }
        LatencySnapshot {
            count: self.hist.len(),
            p50_us: self.hist.value_at_quantile(0.50) as f64 / 1_000.0,
            p95_us: self.hist.value_at_quantile(0.95) as f64 / 1_000.0,
            p99_us: self.hist.value_at_quantile(0.99) as f64 / 1_000.0,
            max_us: self.hist.max() as f64 / 1_000.0,
        }
    }
}

/// Quantile summary reported in nanoseconds (for sub-microsecond pipeline stages) and microseconds.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub struct StageLatencyStats {
    pub count: u64,
    pub clamped_count: u64,
    pub mean_ns: f64,
    pub p50_ns: u64,
    pub p95_ns: u64,
    pub p99_ns: u64,
    pub max_ns: u64,
    pub p50_us: f64,
    pub p95_us: f64,
    pub p99_us: f64,
    pub max_us: f64,
}

/// Quantile summary reported in milliseconds (for transit, clock-skew, and inter-arrival gaps).
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub struct DurationMsStats {
    pub count: u64,
    pub clamped_count: u64,
    pub mean_ms: f64,
    pub p50_ms: f64,
    pub p95_ms: f64,
    pub p99_ms: f64,
    pub max_ms: f64,
}

/// Exchange-to-wire transit latency separated into positive transit and negative clock-skew buckets.
///
/// Separating `wire_recv_wall_ns - exchange_ts_ns >= 0` from `< 0` ensures NTP/clock offset
/// anomalies are surfaced explicitly instead of being clamped to zero or silently discarded.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub struct ClockSkewReport {
    pub total_samples: u64,
    pub missing_exchange_ts_count: u64,
    pub positive_count: u64,
    pub negative_count: u64,
    /// Fraction of samples with `exchange_ts_ns > wire_recv_wall_ns` in `[0.0, 1.0]`.
    pub negative_ratio: f64,
    /// Positive `wire_recv_wall_ns - exchange_ts_ns` distribution in ms.
    pub positive_ms: DurationMsStats,
    /// Magnitude (`|wire_recv_wall_ns - exchange_ts_ns|`) of negative clock-skew samples in ms.
    pub negative_magnitude_ms: DurationMsStats,
    /// True signed mean `(wire_recv_wall_ns - exchange_ts_ns)` in ms across all samples.
    pub signed_mean_ms: f64,
    /// Most negative signed delta observed in ms (negative when exchange clock leads local clock).
    pub min_signed_ms: Option<f64>,
    /// Most positive signed delta observed in ms.
    pub max_signed_ms: Option<f64>,
}

/// Per-connection race-winner share for a venue.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct ConnWinStat {
    pub conn_id: u8,
    pub wins: u64,
    pub share_pct: f64,
}

/// Per-stream event counts for a venue.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamEventCounts {
    pub bbo: u64,
    pub book: u64,
    pub trade: u64,
    pub mark_funding: u64,
    pub status: u64,
    #[serde(default)]
    pub liquidation: u64,
    #[serde(default)]
    pub open_interest: u64,
    #[serde(default)]
    pub volatility_index: u64,
}

/// Full per-venue latency, clock-skew, connection-racer, and feed-stall report.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VenueLatencyReport {
    pub venue: VenueId,
    pub event_count: u64,
    pub stream_counts: StreamEventCounts,
    pub wire_to_parse: StageLatencyStats,
    pub parse_to_dedup: StageLatencyStats,
    pub total_internal: StageLatencyStats,
    pub exchange_to_wire: ClockSkewReport,
    pub inter_arrival_gap_ms: DurationMsStats,
    pub stall_threshold_ms: u64,
    pub stall_count: u64,
    pub monotonic_anomalies: u64,
    pub winner_connections: Vec<ConnWinStat>,
}

/// Aggregate multi-venue stage profiling report, ready for terminal display or JSON telemetry upload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StageProfileReport {
    pub total_events: u64,
    pub stall_threshold_ms: u64,
    pub venues: Vec<VenueLatencyReport>,
}

impl StageProfileReport {
    pub fn venue(&self, venue: VenueId) -> Option<&VenueLatencyReport> {
        self.venues.iter().find(|v| v.venue == venue)
    }

    pub fn to_json(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string(self)
    }

    pub fn to_json_pretty(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string_pretty(self)
    }
}

struct BoundedHist {
    hist: Histogram<u64>,
    max_bound: u64,
    clamped_count: u64,
    sum: u128,
}

impl BoundedHist {
    fn new(max_bound: u64) -> Self {
        Self {
            hist: Histogram::new_with_bounds(1, max_bound, 3).expect("valid hdrhistogram bounds"),
            max_bound,
            clamped_count: 0,
            sum: 0,
        }
    }

    #[inline]
    fn record(&mut self, value: u64) {
        self.sum = self.sum.saturating_add(value as u128);
        let clamped = if value > self.max_bound {
            self.clamped_count += 1;
            self.max_bound
        } else {
            value
        };
        let _ = self.hist.record(clamped);
    }

    fn to_stage_stats(&self) -> StageLatencyStats {
        let count = self.hist.len();
        if count == 0 {
            return StageLatencyStats::default();
        }
        let p50_ns = self.hist.value_at_quantile(0.50);
        let p95_ns = self.hist.value_at_quantile(0.95);
        let p99_ns = self.hist.value_at_quantile(0.99);
        let max_ns = self.hist.max();
        StageLatencyStats {
            count,
            clamped_count: self.clamped_count,
            mean_ns: self.sum as f64 / count as f64,
            p50_ns,
            p95_ns,
            p99_ns,
            max_ns,
            p50_us: p50_ns as f64 / 1_000.0,
            p95_us: p95_ns as f64 / 1_000.0,
            p99_us: p99_ns as f64 / 1_000.0,
            max_us: max_ns as f64 / 1_000.0,
        }
    }

    fn to_ms_stats(&self) -> DurationMsStats {
        let count = self.hist.len();
        if count == 0 {
            return DurationMsStats::default();
        }
        DurationMsStats {
            count,
            clamped_count: self.clamped_count,
            mean_ms: (self.sum as f64 / count as f64) / 1_000_000.0,
            p50_ms: self.hist.value_at_quantile(0.50) as f64 / 1_000_000.0,
            p95_ms: self.hist.value_at_quantile(0.95) as f64 / 1_000_000.0,
            p99_ms: self.hist.value_at_quantile(0.99) as f64 / 1_000_000.0,
            max_ms: self.hist.max() as f64 / 1_000_000.0,
        }
    }
}

struct VenueAccumulator {
    event_count: u64,
    stream_counts: StreamEventCounts,
    wire_to_parse: BoundedHist,
    parse_to_dedup: BoundedHist,
    total_internal: BoundedHist,
    exch_to_wire_pos: BoundedHist,
    exch_to_wire_neg_abs: BoundedHist,
    missing_exchange_ts_count: u64,
    signed_skew_sum_ns: i128,
    min_signed_skew_ns: Option<i64>,
    max_signed_skew_ns: Option<i64>,
    inter_arrival_gap: BoundedHist,
    stall_count: u64,
    monotonic_anomalies: u64,
    last_mono_ns: Option<u64>,
    last_wall_ns: Option<i64>,
    winner_conns: BTreeMap<u8, u64>,
}

impl VenueAccumulator {
    fn new() -> Self {
        Self {
            event_count: 0,
            stream_counts: StreamEventCounts::default(),
            wire_to_parse: BoundedHist::new(MAX_LATENCY_NS),
            parse_to_dedup: BoundedHist::new(MAX_LATENCY_NS),
            total_internal: BoundedHist::new(MAX_LATENCY_NS),
            exch_to_wire_pos: BoundedHist::new(MAX_CLOCK_SKEW_NS),
            exch_to_wire_neg_abs: BoundedHist::new(MAX_CLOCK_SKEW_NS),
            missing_exchange_ts_count: 0,
            signed_skew_sum_ns: 0,
            min_signed_skew_ns: None,
            max_signed_skew_ns: None,
            inter_arrival_gap: BoundedHist::new(MAX_GAP_NS),
            stall_count: 0,
            monotonic_anomalies: 0,
            last_mono_ns: None,
            last_wall_ns: None,
            winner_conns: BTreeMap::new(),
        }
    }

    fn record(&mut self, ev: &NormalizedEvent, stall_threshold_ns: u64) {
        self.event_count += 1;
        match ev.payload.stream_kind() {
            StreamKind::Bbo => self.stream_counts.bbo += 1,
            StreamKind::Book => self.stream_counts.book += 1,
            StreamKind::Trade => self.stream_counts.trade += 1,
            StreamKind::MarkFunding => self.stream_counts.mark_funding += 1,
            StreamKind::Status => self.stream_counts.status += 1,
            StreamKind::Liquidation => self.stream_counts.liquidation += 1,
            StreamKind::OpenInterest => self.stream_counts.open_interest += 1,
            StreamKind::VolatilityIndex => self.stream_counts.volatility_index += 1,
        }

        let t = &ev.timings;
        *self.winner_conns.entry(t.winner_conn_id).or_insert(0) += 1;

        // Stage 1: wire_recv -> parsed
        if t.parsed_mono_ns > 0 {
            if t.parsed_mono_ns >= t.wire_recv_mono_ns {
                self.wire_to_parse.record(t.parsed_mono_ns - t.wire_recv_mono_ns);
            } else {
                self.monotonic_anomalies += 1;
            }
        }

        // Stage 2: parsed -> deduped
        if t.deduped_mono_ns > 0 && t.parsed_mono_ns > 0 {
            if t.deduped_mono_ns >= t.parsed_mono_ns {
                self.parse_to_dedup.record(t.deduped_mono_ns - t.parsed_mono_ns);
            } else {
                self.monotonic_anomalies += 1;
            }
        }

        // Total internal: wire_recv -> deduped
        if t.deduped_mono_ns > 0 {
            if t.deduped_mono_ns >= t.wire_recv_mono_ns {
                self.total_internal.record(t.deduped_mono_ns - t.wire_recv_mono_ns);
            } else {
                self.monotonic_anomalies += 1;
            }
        }

        // Exchange -> wire clock-skew aware transit
        if t.exchange_ts_ns > 0 && t.wire_recv_wall_ns > 0 {
            let delta_ns = t.wire_recv_wall_ns.saturating_sub(t.exchange_ts_ns);
            self.signed_skew_sum_ns += delta_ns as i128;
            self.min_signed_skew_ns = Some(
                self.min_signed_skew_ns
                    .map_or(delta_ns, |cur| cur.min(delta_ns)),
            );
            self.max_signed_skew_ns = Some(
                self.max_signed_skew_ns
                    .map_or(delta_ns, |cur| cur.max(delta_ns)),
            );
            if delta_ns >= 0 {
                self.exch_to_wire_pos.record(delta_ns as u64);
            } else {
                self.exch_to_wire_neg_abs.record(delta_ns.unsigned_abs());
            }
        } else {
            self.missing_exchange_ts_count += 1;
        }

        // Inter-arrival gap (prefer monotonic wire timestamps; fall back to wall timestamps).
        let gap_ns = if t.wire_recv_mono_ns > 0 {
            let gap = match self.last_mono_ns {
                Some(prev) if t.wire_recv_mono_ns >= prev => Some(t.wire_recv_mono_ns - prev),
                Some(_) => {
                    // Fallback to wall clock across archive restarts if wall advanced.
                    match self.last_wall_ns {
                        Some(prev_w) if t.wire_recv_wall_ns > 0 && t.wire_recv_wall_ns >= prev_w => {
                            Some((t.wire_recv_wall_ns - prev_w) as u64)
                        }
                        _ => {
                            self.monotonic_anomalies += 1;
                            None
                        }
                    }
                }
                None => None,
            };
            self.last_mono_ns = Some(t.wire_recv_mono_ns);
            if t.wire_recv_wall_ns > 0 {
                self.last_wall_ns = Some(t.wire_recv_wall_ns);
            }
            gap
        } else if t.wire_recv_wall_ns > 0 {
            let gap = match self.last_wall_ns {
                Some(prev_w) if t.wire_recv_wall_ns >= prev_w => {
                    Some((t.wire_recv_wall_ns - prev_w) as u64)
                }
                Some(_) => {
                    self.monotonic_anomalies += 1;
                    None
                }
                None => None,
            };
            self.last_wall_ns = Some(t.wire_recv_wall_ns);
            gap
        } else {
            None
        };

        if let Some(g) = gap_ns {
            self.inter_arrival_gap.record(g);
            if g >= stall_threshold_ns {
                self.stall_count += 1;
            }
        }
    }

    fn build_report(&self, venue: VenueId, stall_threshold_ms: u64) -> VenueLatencyReport {
        let pos_count = self.exch_to_wire_pos.hist.len();
        let neg_count = self.exch_to_wire_neg_abs.hist.len();
        let total_skew = pos_count + neg_count;
        let exchange_to_wire = ClockSkewReport {
            total_samples: total_skew,
            missing_exchange_ts_count: self.missing_exchange_ts_count,
            positive_count: pos_count,
            negative_count: neg_count,
            negative_ratio: if total_skew > 0 {
                neg_count as f64 / total_skew as f64
            } else {
                0.0
            },
            positive_ms: self.exch_to_wire_pos.to_ms_stats(),
            negative_magnitude_ms: self.exch_to_wire_neg_abs.to_ms_stats(),
            signed_mean_ms: if total_skew > 0 {
                (self.signed_skew_sum_ns as f64 / total_skew as f64) / 1_000_000.0
            } else {
                0.0
            },
            min_signed_ms: self.min_signed_skew_ns.map(|v| v as f64 / 1_000_000.0),
            max_signed_ms: self.max_signed_skew_ns.map(|v| v as f64 / 1_000_000.0),
        };

        let mut winner_connections: Vec<ConnWinStat> = self
            .winner_conns
            .iter()
            .map(|(&conn_id, &wins)| ConnWinStat {
                conn_id,
                wins,
                share_pct: if self.event_count > 0 {
                    (wins as f64 / self.event_count as f64) * 100.0
                } else {
                    0.0
                },
            })
            .collect();
        winner_connections.sort_by(|a, b| b.wins.cmp(&a.wins).then_with(|| a.conn_id.cmp(&b.conn_id)));

        VenueLatencyReport {
            venue,
            event_count: self.event_count,
            stream_counts: self.stream_counts,
            wire_to_parse: self.wire_to_parse.to_stage_stats(),
            parse_to_dedup: self.parse_to_dedup.to_stage_stats(),
            total_internal: self.total_internal.to_stage_stats(),
            exchange_to_wire,
            inter_arrival_gap_ms: self.inter_arrival_gap.to_ms_stats(),
            stall_threshold_ms,
            stall_count: self.stall_count,
            monotonic_anomalies: self.monotonic_anomalies,
            winner_connections,
        }
    }
}

/// Streaming stage-by-stage latency, clock-skew, connection-racer, and silence-gap profiler.
pub struct StageProfiler {
    stall_threshold_ms: u64,
    total_events: u64,
    venues: BTreeMap<VenueId, VenueAccumulator>,
}

impl Default for StageProfiler {
    fn default() -> Self {
        Self::new()
    }
}

impl StageProfiler {
    pub fn new() -> Self {
        Self::with_stall_threshold_ms(DEFAULT_STALL_THRESHOLD_MS)
    }

    pub fn with_stall_threshold_ms(stall_threshold_ms: u64) -> Self {
        Self {
            stall_threshold_ms: stall_threshold_ms.max(1),
            total_events: 0,
            venues: BTreeMap::new(),
        }
    }

    #[inline]
    pub fn record_event(&mut self, ev: &NormalizedEvent) {
        self.total_events += 1;
        let threshold_ns = self.stall_threshold_ms.saturating_mul(1_000_000);
        self.venues
            .entry(ev.venue)
            .or_insert_with(VenueAccumulator::new)
            .record(ev, threshold_ns);
    }

    pub fn record_events<'a>(&mut self, events: impl IntoIterator<Item = &'a NormalizedEvent>) {
        for ev in events {
            self.record_event(ev);
        }
    }

    pub fn total_events(&self) -> u64 {
        self.total_events
    }

    pub fn report(&self) -> StageProfileReport {
        let venues = self
            .venues
            .iter()
            .map(|(&venue, acc)| acc.build_report(venue, self.stall_threshold_ms))
            .collect();
        StageProfileReport {
            total_events: self.total_events,
            stall_threshold_ms: self.stall_threshold_ms,
            venues,
        }
    }
}

impl fmt::Display for VenueLatencyReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let top_conn = self
            .winner_connections
            .first()
            .map(|c| format!("c{}({:.0}%)", c.conn_id, c.share_pct))
            .unwrap_or_else(|| "-".to_string());
        write!(
            f,
            "{:<16} {:>8}  {:>6.1}/{:<6.1}  {:>6.1}/{:<6.1}  {:>6.1}/{:<6.1}  {:>6.1}/{:<6.1}  {:>5}({:>5.1}ms)  {:>6.1}/{:>6.1}/{:<7.1}  {}",
            self.venue.as_str(),
            self.event_count,
            self.wire_to_parse.p50_us,
            self.wire_to_parse.p99_us,
            self.parse_to_dedup.p50_us,
            self.parse_to_dedup.p99_us,
            self.total_internal.p50_us,
            self.total_internal.p99_us,
            self.exchange_to_wire.positive_ms.p50_ms,
            self.exchange_to_wire.positive_ms.p99_ms,
            self.exchange_to_wire.negative_count,
            self.exchange_to_wire.negative_magnitude_ms.max_ms,
            self.inter_arrival_gap_ms.p50_ms,
            self.inter_arrival_gap_ms.p99_ms,
            self.inter_arrival_gap_ms.max_ms,
            top_conn,
        )
    }
}

impl fmt::Display for StageProfileReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "=== Stage Latency & Clock-Skew Profile (events={}, stall_threshold={}ms) ===",
            self.total_events, self.stall_threshold_ms
        )?;
        writeln!(
            f,
            "{:<16} {:>8}  {:>13}  {:>13}  {:>13}  {:>13}  {:>15}  {:>21}  TopConn",
            "Venue",
            "Events",
            "Parse p50/99u",
            "Dedup p50/99u",
            "Total p50/99u",
            "Wire+ p50/99m",
            "NegSkew n(max)",
            "Gap p50/99/max(ms)",
        )?;
        writeln!(f, "{}", "-".repeat(134))?;
        for v in &self.venues {
            writeln!(f, "{v}")?;
        }
        Ok(())
    }
}
