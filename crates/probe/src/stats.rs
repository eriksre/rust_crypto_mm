//! Exact sample statistics shared by every probe.
//!
//! Endpoint probes take tens of samples per IP, so we sort and use the nearest-rank method
//! instead of a sketch: the reported p50/p95 are always values that were actually observed.

use serde::Serialize;

/// Nearest-rank summary of nanosecond latency samples.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct NsSummary {
    pub n: usize,
    pub min_ns: u64,
    pub p50_ns: u64,
    pub p95_ns: u64,
    pub max_ns: u64,
}

impl NsSummary {
    /// Returns `None` for an empty sample set (a stage that never succeeded has no latency).
    pub fn from_samples(samples: &[u64]) -> Option<Self> {
        if samples.is_empty() {
            return None;
        }
        let mut sorted = samples.to_vec();
        sorted.sort_unstable();
        Some(Self {
            n: sorted.len(),
            min_ns: sorted[0],
            p50_ns: nearest_rank(&sorted, 0.50),
            p95_ns: nearest_rank(&sorted, 0.95),
            max_ns: sorted[sorted.len() - 1],
        })
    }

    pub fn p50_us(&self) -> f64 {
        self.p50_ns as f64 / 1_000.0
    }

    pub fn min_us(&self) -> f64 {
        self.min_ns as f64 / 1_000.0
    }

    pub fn p95_us(&self) -> f64 {
        self.p95_ns as f64 / 1_000.0
    }
}

/// Nearest-rank quantile (`rank = ceil(q * n)`, 1-based) over an ascending-sorted slice.
///
/// Panics on an empty slice; callers check emptiness first.
pub fn nearest_rank(sorted: &[u64], q: f64) -> u64 {
    assert!(!sorted.is_empty(), "nearest_rank on empty sample set");
    let n = sorted.len();
    let rank = (q * n as f64).ceil() as usize;
    sorted[rank.clamp(1, n) - 1]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nearest_rank_returns_observed_values() {
        let s = NsSummary::from_samples(&[50, 10, 40, 20, 30]).unwrap();
        assert_eq!(s.n, 5);
        assert_eq!(s.min_ns, 10);
        assert_eq!(s.p50_ns, 30);
        assert_eq!(s.p95_ns, 50);
        assert_eq!(s.max_ns, 50);
    }

    #[test]
    fn hundred_samples_quantiles_match_definition() {
        let samples: Vec<u64> = (1..=100).rev().collect();
        let s = NsSummary::from_samples(&samples).unwrap();
        assert_eq!(s.p50_ns, 50);
        assert_eq!(s.p95_ns, 95);
    }

    #[test]
    fn empty_samples_have_no_summary() {
        assert!(NsSummary::from_samples(&[]).is_none());
    }
}
