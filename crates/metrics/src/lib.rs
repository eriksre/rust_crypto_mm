use std::collections::VecDeque;

use hdrhistogram::Histogram;
use mm_core::{Fill, Price};
use serde::{Deserialize, Serialize};

const MAX_LATENCY_NS: u64 = 60_000_000_000;

/// Quantile summary for latency histograms in microseconds.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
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
        let clamped = ns.clamp(1, MAX_LATENCY_NS);
        let _ = self.hist.record(clamped);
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

/// Pending fill entry awaiting future markout horizons (Wave 3 completes horizon evaluation).
#[derive(Debug, Clone)]
pub struct PendingMarkout {
    pub fill: Fill,
    pub eval_wall_ns: i64,
}

/// Tracks post-fill markouts across configurable time horizons (e.g. 1s, 5s, 30s).
pub struct MarkoutTracker {
    horizons_ms: Vec<u64>,
    pending: VecDeque<PendingMarkout>,
    max_pending: usize,
}

impl MarkoutTracker {
    pub fn new(horizons_ms: Vec<u64>, max_pending: usize) -> Self {
        Self {
            horizons_ms,
            pending: VecDeque::with_capacity(max_pending.min(1024)),
            max_pending,
        }
    }

    pub fn record_fill(&mut self, fill: Fill) {
        for &h_ms in &self.horizons_ms {
            if self.pending.len() >= self.max_pending {
                self.pending.pop_front();
            }
            let eval_wall_ns = fill.fill_wall_ns.saturating_add((h_ms as i64) * 1_000_000);
            self.pending.push_back(PendingMarkout {
                fill: fill.clone(),
                eval_wall_ns,
            });
        }
    }

    pub fn on_mid_update(&mut self, now_wall_ns: i64, _mid: Price) -> usize {
        let mut resolved = 0usize;
        while let Some(front) = self.pending.front() {
            if front.eval_wall_ns <= now_wall_ns {
                self.pending.pop_front();
                resolved += 1;
            } else {
                break;
            }
        }
        resolved
    }

    pub fn pending_len(&self) -> usize {
        self.pending.len()
    }
}
