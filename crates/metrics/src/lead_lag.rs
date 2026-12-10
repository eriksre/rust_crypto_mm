use std::collections::{BTreeMap, HashMap};
use std::fmt;

use mm_core::{L2Book, MarketEvent, NormalizedEvent, Price, SymbolId, VenueId};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::markout::TimeSource;

const BPS_SCALE: f64 = 10_000.0;
const NS_PER_MS: i64 = 1_000_000;

/// Default cross-venue lead-lag evaluation offsets in milliseconds.
///
/// Positive lag `+tau` tests whether Venue A at `t` predicts Venue B at `t + tau` (`A leads B`).
pub const DEFAULT_LAGS_MS: &[i64] = &[
    -1_000, -500, -200, -100, 0, 100, 200, 500, 1_000, 2_000, 5_000,
];

/// Errors returned when validating [`LeadLagConfig`] or building a [`LeadLagMatrix`].
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum LeadLagError {
    #[error("grid step_ms must be > 0")]
    InvalidStepMs,
    #[error("max_staleness_ms must be >= step_ms")]
    InvalidStalenessMs,
    #[error("lags_ms must not be empty")]
    EmptyLags,
    #[error("max_samples_per_venue must be > 0")]
    InvalidMaxSamples,
    #[error("at least 2 venues with observations are required, got {0}")]
    InsufficientVenues(usize),
    #[error("time span produces {grid_points} grid points, exceeding cap {max_grid_points}")]
    GridTooLarge {
        grid_points: usize,
        max_grid_points: usize,
    },
}

/// Configuration for [`LeadLagAnalyzer`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeadLagConfig {
    pub symbol: SymbolId,
    /// Resampling grid spacing in milliseconds (default `50` ms).
    pub step_ms: u64,
    /// Maximum age of the latest quote before a grid slot is masked as stale/dead (default `5_000` ms).
    pub max_staleness_ms: u64,
    /// Lags (in ms) evaluated for every ordered venue pair `(A, B)`.
    pub lags_ms: Vec<i64>,
    /// Minimum overlapping non-stale return pairs required to emit a non-zero correlation at a lag.
    pub min_samples_per_lag: usize,
    /// Event clock domain used for resampling (`WireRecvWall` avoids cross-exchange NTP skew).
    pub time_source: TimeSource,
    /// Maximum raw mid-price samples retained per venue.
    pub max_samples_per_venue: usize,
    /// Hard cap on resampled grid length to prevent accidental OOM on corrupted timestamps.
    pub max_grid_points: usize,
}

impl LeadLagConfig {
    pub fn new(symbol: SymbolId) -> Self {
        Self {
            symbol,
            step_ms: 50,
            max_staleness_ms: 5_000,
            lags_ms: DEFAULT_LAGS_MS.to_vec(),
            min_samples_per_lag: 5,
            time_source: TimeSource::WireRecvWall,
            max_samples_per_venue: 500_000,
            max_grid_points: 1_000_000,
        }
    }

    pub fn validate(&self) -> Result<(), LeadLagError> {
        if self.step_ms == 0 {
            return Err(LeadLagError::InvalidStepMs);
        }
        if self.max_staleness_ms < self.step_ms {
            return Err(LeadLagError::InvalidStalenessMs);
        }
        if self.lags_ms.is_empty() {
            return Err(LeadLagError::EmptyLags);
        }
        if self.max_samples_per_venue == 0 {
            return Err(LeadLagError::InvalidMaxSamples);
        }
        Ok(())
    }
}

/// Cross-correlation and predictive regression slope at a single lag offset `tau`.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct LagPoint {
    /// Requested lag in milliseconds (`+tau` => A at `t` predicts B at `t + tau`).
    pub lag_ms: i64,
    /// Number of valid non-stale overlapping return pairs at this lag.
    pub samples: usize,
    /// Empirical Pearson cross-correlation `rho(dr_A(t), dr_B(t + tau))` in `[-1.0, 1.0]`.
    pub correlation: f64,
    /// Predictive OLS regression beta `Cov(dr_A(t), dr_B(t + tau)) / Var(dr_A(t))`.
    pub beta: f64,
    /// Asynchronous Hayashi-Yoshida cross-correlation at `lag_ms`.
    pub hayashi_yoshida_corr: f64,
}

/// Lead-lag relationship for an ordered venue pair `(leader_candidate, follower_candidate)`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PairLeadLag {
    pub venue_a: VenueId,
    pub venue_b: VenueId,
    /// Lag `tau*` (ms) maximizing empirical correlation (`> 0` => `venue_a` leads `venue_b`).
    pub peak_lag_ms: i64,
    pub peak_correlation: f64,
    pub peak_beta: f64,
    pub peak_samples: usize,
    /// Binned lead-lag score in `[-1.0, 1.0]` (`+1` => A purely leads B, `-1` => B purely leads A).
    pub binned_lead_lag_score: f64,
    /// Hayashi-Yoshida lead-lag score in `[-1.0, 1.0]` computed on raw asynchronous tick intervals.
    pub hayashi_yoshida_score: f64,
    /// Expected move on `venue_b` (in bps) at `peak_lag_ms` per 10 bps shock on `venue_a`.
    pub impulse_bps_per_10bps: f64,
    /// Average absolute simultaneous price basis `|mid_A - mid_B| / mid_A * 10_000` (bps).
    pub mean_abs_dislocation_bps: f64,
    pub curve: Vec<LagPoint>,
}

/// Price-discovery leadership classification derived from pairwise lead-lag scores.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum LeadershipRole {
    Leader,
    Synchronous,
    Laggard,
}

impl LeadershipRole {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Leader => "LEADER",
            Self::Synchronous => "SYNC",
            Self::Laggard => "LAGGARD",
        }
    }
}

/// Single venue row in the price-discovery leaderboard.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VenueLeadershipRow {
    pub rank: usize,
    pub venue: VenueId,
    pub is_long_tail: bool,
    pub role: LeadershipRole,
    /// Mean antisymmetric lead-lag score across all peers in `[-1.0, 1.0]`.
    pub lead_lag_score: f64,
    /// Mean Hayashi-Yoshida lead-lag score across all peers in `[-1.0, 1.0]`.
    pub hy_lead_lag_score: f64,
    /// Lag in milliseconds behind the #1 leader (`0` for the top leader, `>0` for lagging venues).
    pub lag_vs_leader_ms: i64,
    /// Expected bps move on this venue per 10 bps move on the #1 leader at `lag_vs_leader_ms`.
    pub impulse_bps_vs_leader: f64,
    /// Mean absolute basis dislocation in bps against the #1 leader.
    pub dislocation_bps_vs_leader: f64,
    /// Number of peer venues this venue leads (`peak_lag_ms > 0`).
    pub leads_peers: usize,
    /// Number of peer venues this venue lags (`peak_lag_ms < 0`).
    pub lags_peers: usize,
    /// Percentage of resampled grid slots where this venue had a fresh (non-stale) mid price.
    pub grid_coverage_pct: f64,
    /// Number of valid non-stale grid returns observed for this venue.
    pub valid_returns: usize,
}

/// Complete cross-venue lead-lag matrix and price-discovery leaderboard.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LeadLagMatrix {
    pub symbol: SymbolId,
    pub step_ms: u64,
    pub max_staleness_ms: u64,
    pub grid_points: usize,
    pub span_ms: i64,
    pub venues: Vec<VenueId>,
    pub pairs: Vec<PairLeadLag>,
    pub leaderboard: Vec<VenueLeadershipRow>,
}

impl LeadLagMatrix {
    pub fn pair(&self, venue_a: VenueId, venue_b: VenueId) -> Option<&PairLeadLag> {
        self.pairs
            .iter()
            .find(|p| p.venue_a == venue_a && p.venue_b == venue_b)
    }

    pub fn leader(&self) -> Option<&VenueLeadershipRow> {
        self.leaderboard.first()
    }

    pub fn to_json(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string(self)
    }

    pub fn to_json_pretty(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string_pretty(self)
    }
}

#[derive(Debug, Clone, Copy)]
struct MidSample {
    ts_ns: i64,
    mid_e8: i64,
}

#[derive(Debug, Clone, Copy)]
struct AsyncInterval {
    start_ns: i64,
    end_ns: i64,
    ret_bps: f64,
}

/// Multi-venue cross-correlation, predictive beta, and impulse-response analyzer.
pub struct LeadLagAnalyzer {
    config: LeadLagConfig,
    books: HashMap<VenueId, L2Book>,
    samples: BTreeMap<VenueId, Vec<MidSample>>,
    /// Mid samples refused per venue once its series reached `max_samples_per_venue`.
    dropped_by_venue: BTreeMap<VenueId, u64>,
}

impl LeadLagAnalyzer {
    pub fn new(config: LeadLagConfig) -> Result<Self, LeadLagError> {
        config.validate()?;
        Ok(Self {
            config,
            books: HashMap::new(),
            samples: BTreeMap::new(),
            dropped_by_venue: BTreeMap::new(),
        })
    }

    pub fn config(&self) -> &LeadLagConfig {
        &self.config
    }

    /// Mid samples refused across all venues because a series was full: the matrix then covers
    /// only the start of those venues' recordings.
    pub fn dropped_samples(&self) -> u64 {
        self.dropped_by_venue.values().sum()
    }

    /// Per-venue refused samples, only for venues that refused any.
    pub fn dropped_samples_by_venue(&self) -> &BTreeMap<VenueId, u64> {
        &self.dropped_by_venue
    }

    /// Consumes a normalized event; ignores events for other symbols or without a valid mid-price.
    pub fn on_event(&mut self, ev: &NormalizedEvent) {
        if ev.symbol != self.config.symbol {
            return;
        }
        let ts_ns = self.config.time_source.event_ts_ns(ev);
        let mid = match &ev.payload {
            MarketEvent::Bbo {
                bid_px, ask_px, ..
            } => {
                if *bid_px > 0 && *ask_px > 0 && *bid_px <= *ask_px {
                    Some(Price(((*bid_px as i128 + *ask_px as i128) / 2) as i64))
                } else {
                    None
                }
            }
            MarketEvent::BookSnapshot { bids, asks } => {
                let book = self.books.entry(ev.venue).or_default();
                book.apply_snapshot(bids, asks, ev.seq);
                if !book.is_crossed() {
                    book.mid_e8().map(Price)
                } else {
                    None
                }
            }
            MarketEvent::BookDelta {
                side,
                price,
                qty,
                is_last_in_batch,
            } => {
                let book = self.books.entry(ev.venue).or_default();
                book.apply_delta(*side, *price, *qty, ev.seq);
                if *is_last_in_batch && !book.is_crossed() {
                    book.mid_e8().map(Price)
                } else {
                    None
                }
            }
            MarketEvent::Trade { .. }
            | MarketEvent::MarkFunding { .. }
            | MarketEvent::FeedStatus { .. }
            | MarketEvent::Liquidation { .. }
            | MarketEvent::OpenInterest { .. }
            | MarketEvent::VolatilityIndex { .. } => None,
        };

        if let Some(m) = mid {
            self.record_mid(ev.venue, ts_ns, m);
        }
    }

    pub fn record_events<'a>(&mut self, events: impl IntoIterator<Item = &'a NormalizedEvent>) {
        for ev in events {
            self.on_event(ev);
        }
    }

    /// Directly records a mid-price sample for `venue` at `ts_ns`.
    pub fn record_mid(&mut self, venue: VenueId, ts_ns: i64, mid: Price) {
        if !mid.is_positive() {
            return;
        }
        let series = self.samples.entry(venue).or_default();
        if series.len() >= self.config.max_samples_per_venue {
            *self.dropped_by_venue.entry(venue).or_default() += 1;
            return;
        }
        series.push(MidSample {
            ts_ns,
            mid_e8: mid.raw(),
        });
    }

    /// Resamples all venues onto the staleness-masked fine grid and computes the full lead-lag matrix.
    pub fn compute(&self) -> Result<LeadLagMatrix, LeadLagError> {
        let mut active_series: BTreeMap<VenueId, Vec<MidSample>> = BTreeMap::new();
        let mut global_min_ns = i64::MAX;
        let mut global_max_ns = i64::MIN;

        for (&venue, raw) in &self.samples {
            if raw.is_empty() {
                continue;
            }
            let mut sorted = raw.clone();
            sorted.sort_by_key(|s| s.ts_ns);
            // Deduplicate identical timestamps by keeping the latest observation at that instant.
            let mut deduped: Vec<MidSample> = Vec::with_capacity(sorted.len());
            for s in sorted {
                if let Some(last) = deduped.last_mut()
                    && last.ts_ns == s.ts_ns
                {
                    last.mid_e8 = s.mid_e8;
                } else {
                    deduped.push(s);
                }
            }
            if let (Some(first), Some(last)) = (deduped.first(), deduped.last()) {
                global_min_ns = global_min_ns.min(first.ts_ns);
                global_max_ns = global_max_ns.max(last.ts_ns);
                active_series.insert(venue, deduped);
            }
        }

        if active_series.len() < 2 {
            return Err(LeadLagError::InsufficientVenues(active_series.len()));
        }

        let step_ns = (self.config.step_ms as i64).saturating_mul(NS_PER_MS);
        let max_staleness_ns = (self.config.max_staleness_ms as i64).saturating_mul(NS_PER_MS);
        let span_ns = global_max_ns.saturating_sub(global_min_ns);
        let grid_points = ((span_ns / step_ns).max(0) as usize) + 1;
        if grid_points > self.config.max_grid_points {
            return Err(LeadLagError::GridTooLarge {
                grid_points,
                max_grid_points: self.config.max_grid_points,
            });
        }

        let venues: Vec<VenueId> = active_series.keys().copied().collect();

        // Resample each venue onto the common grid with forward-fill + staleness mask.
        let mut grids_mid: HashMap<VenueId, Vec<Option<i64>>> = HashMap::with_capacity(venues.len());
        let mut grids_ret: HashMap<VenueId, Vec<Option<f64>>> = HashMap::with_capacity(venues.len());
        let mut coverage_pct: HashMap<VenueId, f64> = HashMap::with_capacity(venues.len());
        let mut valid_ret_counts: HashMap<VenueId, usize> = HashMap::with_capacity(venues.len());
        let mut async_intervals: HashMap<VenueId, (Vec<AsyncInterval>, f64)> =
            HashMap::with_capacity(venues.len());

        for (&venue, series) in &active_series {
            let mut mid_grid: Vec<Option<i64>> = Vec::with_capacity(grid_points);
            let mut cursor = 0usize;
            let mut latest: Option<MidSample> = None;
            let mut fresh_count = 0usize;

            for k in 0..grid_points {
                let g_ts = global_min_ns + (k as i64) * step_ns;
                while cursor < series.len() && series[cursor].ts_ns <= g_ts {
                    latest = Some(series[cursor]);
                    cursor += 1;
                }
                match latest {
                    Some(obs) if g_ts.saturating_sub(obs.ts_ns) <= max_staleness_ns => {
                        mid_grid.push(Some(obs.mid_e8));
                        fresh_count += 1;
                    }
                    _ => mid_grid.push(None),
                }
            }

            // Compute step returns ONLY across consecutive non-stale grid points.
            let mut ret_grid: Vec<Option<f64>> = Vec::with_capacity(grid_points.saturating_sub(1));
            let mut valid_rets = 0usize;
            for k in 1..grid_points {
                match (mid_grid[k - 1], mid_grid[k]) {
                    (Some(prev), Some(cur)) if prev > 0 && cur > 0 => {
                        let r = ((cur - prev) as f64 / prev as f64) * BPS_SCALE;
                        ret_grid.push(Some(r));
                        valid_rets += 1;
                    }
                    _ => ret_grid.push(None),
                }
            }

            // Build non-stale asynchronous tick intervals for Hayashi-Yoshida correlation.
            let mut intervals = Vec::with_capacity(series.len().saturating_sub(1));
            let mut energy = 0.0_f64;
            for w in series.windows(2) {
                let dt = w[1].ts_ns.saturating_sub(w[0].ts_ns);
                if dt > 0 && dt <= max_staleness_ns && w[0].mid_e8 > 0 && w[1].mid_e8 > 0 {
                    let r = ((w[1].mid_e8 - w[0].mid_e8) as f64 / w[0].mid_e8 as f64) * BPS_SCALE;
                    energy += r * r;
                    intervals.push(AsyncInterval {
                        start_ns: w[0].ts_ns,
                        end_ns: w[1].ts_ns,
                        ret_bps: r,
                    });
                }
            }

            grids_mid.insert(venue, mid_grid);
            grids_ret.insert(venue, ret_grid);
            coverage_pct.insert(
                venue,
                if grid_points > 0 {
                    (fresh_count as f64 / grid_points as f64) * 100.0
                } else {
                    0.0
                },
            );
            valid_ret_counts.insert(venue, valid_rets);
            async_intervals.insert(venue, (intervals, energy));
        }

        // Compute ordered pairs (A, B) for every A != B.
        let mut pairs = Vec::with_capacity(venues.len() * (venues.len() - 1));
        for &va in &venues {
            for &vb in &venues {
                if va == vb {
                    continue;
                }
                let mid_a = &grids_mid[&va];
                let mid_b = &grids_mid[&vb];
                let ret_a = &grids_ret[&va];
                let ret_b = &grids_ret[&vb];
                let (int_a, energy_a) = &async_intervals[&va];
                let (int_b, energy_b) = &async_intervals[&vb];

                let mean_abs_dislocation_bps = compute_mean_abs_dislocation(mid_a, mid_b);

                let mut curve = Vec::with_capacity(self.config.lags_ms.len());
                for &lag_ms in &self.config.lags_ms {
                    let lag_steps = ((lag_ms as f64) / (self.config.step_ms as f64)).round() as isize;
                    let (samples, correlation, beta) =
                        compute_lagged_corr_beta(ret_a, ret_b, lag_steps, self.config.min_samples_per_lag);
                    let hy_corr = compute_hayashi_yoshida_corr(
                        int_a,
                        *energy_a,
                        int_b,
                        *energy_b,
                        lag_ms.saturating_mul(NS_PER_MS),
                    );
                    curve.push(LagPoint {
                        lag_ms,
                        samples,
                        correlation,
                        beta,
                        hayashi_yoshida_corr: hy_corr,
                    });
                }

                // Select peak lag (highest correlation; break ties by smallest |lag_ms|).
                let peak = curve
                    .iter()
                    .filter(|p| p.samples >= self.config.min_samples_per_lag)
                    .max_by(|a, b| {
                        a.correlation
                            .total_cmp(&b.correlation)
                            .then_with(|| b.lag_ms.abs().cmp(&a.lag_ms.abs()))
                    })
                    .copied()
                    .unwrap_or(LagPoint {
                        lag_ms: 0,
                        samples: 0,
                        correlation: 0.0,
                        beta: 0.0,
                        hayashi_yoshida_corr: 0.0,
                    });

                let binned_lead_lag_score =
                    compute_directional_score(&curve, |p| p.correlation);
                let hayashi_yoshida_score =
                    compute_directional_score(&curve, |p| p.hayashi_yoshida_corr);

                pairs.push(PairLeadLag {
                    venue_a: va,
                    venue_b: vb,
                    peak_lag_ms: peak.lag_ms,
                    peak_correlation: peak.correlation,
                    peak_beta: peak.beta,
                    peak_samples: peak.samples,
                    binned_lead_lag_score,
                    hayashi_yoshida_score,
                    impulse_bps_per_10bps: peak.beta * 10.0,
                    mean_abs_dislocation_bps,
                    curve,
                });
            }
        }

        // Build venue leadership leaderboard using antisymmetric pairwise contrasts.
        let pair_map: HashMap<(VenueId, VenueId), &PairLeadLag> = pairs
            .iter()
            .map(|p| ((p.venue_a, p.venue_b), p))
            .collect();

        let mut rows: Vec<VenueLeadershipRow> = Vec::with_capacity(venues.len());
        for &v in &venues {
            let mut sum_binned = 0.0_f64;
            let mut sum_hy = 0.0_f64;
            let mut peer_count = 0usize;
            let mut leads_peers = 0usize;
            let mut lags_peers = 0usize;

            for &peer in &venues {
                if peer == v {
                    continue;
                }
                let fwd = pair_map[&(v, peer)];
                let rev = pair_map[&(peer, v)];
                // Antisymmetric contrast removes any bias from asymmetric lag grids (e.g. +2000/+5000ms).
                sum_binned += 0.5 * (fwd.binned_lead_lag_score - rev.binned_lead_lag_score);
                sum_hy += 0.5 * (fwd.hayashi_yoshida_score - rev.hayashi_yoshida_score);
                peer_count += 1;

                if fwd.peak_lag_ms > 0 && fwd.peak_correlation > 0.05 {
                    leads_peers += 1;
                } else if rev.peak_lag_ms > 0 && rev.peak_correlation > 0.05 {
                    lags_peers += 1;
                }
            }

            let avg_binned = if peer_count > 0 {
                sum_binned / peer_count as f64
            } else {
                0.0
            };
            let avg_hy = if peer_count > 0 {
                sum_hy / peer_count as f64
            } else {
                0.0
            };
            let role = if avg_binned > 0.10 {
                LeadershipRole::Leader
            } else if avg_binned < -0.10 {
                LeadershipRole::Laggard
            } else {
                LeadershipRole::Synchronous
            };

            rows.push(VenueLeadershipRow {
                rank: 0,
                venue: v,
                is_long_tail: v.is_long_tail(),
                role,
                lead_lag_score: avg_binned,
                hy_lead_lag_score: avg_hy,
                lag_vs_leader_ms: 0,
                impulse_bps_vs_leader: 10.0,
                dislocation_bps_vs_leader: 0.0,
                leads_peers,
                lags_peers,
                grid_coverage_pct: coverage_pct[&v],
                valid_returns: valid_ret_counts[&v],
            });
        }

        rows.sort_by(|a, b| {
            b.lead_lag_score
                .total_cmp(&a.lead_lag_score)
                .then_with(|| b.hy_lead_lag_score.total_cmp(&a.hy_lead_lag_score))
                .then_with(|| a.venue.cmp(&b.venue))
        });

        let top_leader = rows.first().map(|r| r.venue);
        for (idx, row) in rows.iter_mut().enumerate() {
            row.rank = idx + 1;
            if let Some(leader_venue) = top_leader
                && row.venue != leader_venue
                && let Some(p) = pair_map.get(&(leader_venue, row.venue))
            {
                row.lag_vs_leader_ms = p.peak_lag_ms;
                row.impulse_bps_vs_leader = p.impulse_bps_per_10bps;
                row.dislocation_bps_vs_leader = p.mean_abs_dislocation_bps;
            }
        }

        Ok(LeadLagMatrix {
            symbol: self.config.symbol,
            step_ms: self.config.step_ms,
            max_staleness_ms: self.config.max_staleness_ms,
            grid_points,
            span_ms: span_ns / NS_PER_MS,
            venues,
            pairs,
            leaderboard: rows,
        })
    }
}

fn compute_mean_abs_dislocation(mid_a: &[Option<i64>], mid_b: &[Option<i64>]) -> f64 {
    let mut sum_bps = 0.0_f64;
    let mut count = 0usize;
    for (&a, &b) in mid_a.iter().zip(mid_b.iter()) {
        if let (Some(pa), Some(pb)) = (a, b)
            && pa > 0
            && pb > 0
        {
            sum_bps += ((pa - pb).abs() as f64 / pa as f64) * BPS_SCALE;
            count += 1;
        }
    }
    if count > 0 {
        sum_bps / count as f64
    } else {
        0.0
    }
}

/// Computes `(samples, pearson_corr, ols_beta)` for `(ret_a[k], ret_b[k + lag_steps])`.
fn compute_lagged_corr_beta(
    ret_a: &[Option<f64>],
    ret_b: &[Option<f64>],
    lag_steps: isize,
    min_samples: usize,
) -> (usize, f64, f64) {
    let n = ret_a.len().min(ret_b.len());
    if n == 0 {
        return (0, 0.0, 0.0);
    }

    let (slice_a, slice_b) = if lag_steps >= 0 {
        let shift = lag_steps as usize;
        if shift >= n {
            return (0, 0.0, 0.0);
        }
        (&ret_a[..n - shift], &ret_b[shift..n])
    } else {
        let shift = (-lag_steps) as usize;
        if shift >= n {
            return (0, 0.0, 0.0);
        }
        (&ret_a[shift..n], &ret_b[..n - shift])
    };

    // Two-pass centered covariance for numerical stability.
    let mut count = 0usize;
    let mut sum_x = 0.0_f64;
    let mut sum_y = 0.0_f64;

    for (&a, &b) in slice_a.iter().zip(slice_b.iter()) {
        if let (Some(x), Some(y)) = (a, b) {
            sum_x += x;
            sum_y += y;
            count += 1;
        }
    }

    if count < min_samples {
        return (count, 0.0, 0.0);
    }

    let mean_x = sum_x / count as f64;
    let mean_y = sum_y / count as f64;

    let mut sxx = 0.0_f64;
    let mut syy = 0.0_f64;
    let mut sxy = 0.0_f64;
    for (&a, &b) in slice_a.iter().zip(slice_b.iter()) {
        if let (Some(x), Some(y)) = (a, b) {
            let dx = x - mean_x;
            let dy = y - mean_y;
            sxx += dx * dx;
            syy += dy * dy;
            sxy += dx * dy;
        }
    }

    let beta = if sxx > 1e-18 { sxy / sxx } else { 0.0 };
    let denom = (sxx * syy).sqrt();
    let corr = if denom > 1e-18 {
        (sxy / denom).clamp(-1.0, 1.0)
    } else {
        0.0
    };
    (count, corr, beta)
}

/// Two-pointer O(N + M) Hayashi-Yoshida cross-correlation at lag `lag_ns`.
///
/// Shifts venue B backwards by `lag_ns` so positive `lag_ns` tests whether A leads B.
fn compute_hayashi_yoshida_corr(
    int_a: &[AsyncInterval],
    energy_a: f64,
    int_b: &[AsyncInterval],
    energy_b: f64,
    lag_ns: i64,
) -> f64 {
    let denom = (energy_a * energy_b).sqrt();
    if denom <= 1e-18 || int_a.is_empty() || int_b.is_empty() {
        return 0.0;
    }

    let mut cov = 0.0_f64;
    let mut j_start = 0usize;

    for a in int_a {
        while j_start < int_b.len() && int_b[j_start].end_ns.saturating_sub(lag_ns) <= a.start_ns {
            j_start += 1;
        }
        let mut j = j_start;
        while j < int_b.len() {
            let b_start = int_b[j].start_ns.saturating_sub(lag_ns);
            if b_start >= a.end_ns {
                break;
            }
            let b_end = int_b[j].end_ns.saturating_sub(lag_ns);
            if b_end > a.start_ns {
                cov += a.ret_bps * int_b[j].ret_bps;
            }
            j += 1;
        }
    }

    (cov / denom).clamp(-1.0, 1.0)
}

/// Normalized directional lead-lag score in `[-1.0, 1.0]` comparing mean positive-lag energy
/// against mean negative-lag energy.
fn compute_directional_score<F>(curve: &[LagPoint], extract: F) -> f64
where
    F: Fn(&LagPoint) -> f64,
{
    let mut pos_sum = 0.0_f64;
    let mut pos_n = 0usize;
    let mut neg_sum = 0.0_f64;
    let mut neg_n = 0usize;

    for p in curve {
        let c = extract(p).max(0.0);
        let e = c * c;
        if p.lag_ms > 0 {
            pos_sum += e;
            pos_n += 1;
        } else if p.lag_ms < 0 {
            neg_sum += e;
            neg_n += 1;
        }
    }

    let pos_mean = if pos_n > 0 { pos_sum / pos_n as f64 } else { 0.0 };
    let neg_mean = if neg_n > 0 { neg_sum / neg_n as f64 } else { 0.0 };
    let total = pos_mean + neg_mean;
    if total <= 1e-18 {
        0.0
    } else {
        ((pos_mean - neg_mean) / total).clamp(-1.0, 1.0)
    }
}

impl fmt::Display for LeadLagMatrix {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "=== Cross-Venue Price Discovery & Lead-Lag Leaderboard ({}, step={}ms, staleness={}ms, grid={}) ===",
            self.symbol, self.step_ms, self.max_staleness_ms, self.grid_points
        )?;
        writeln!(
            f,
            "{:<4} {:<16} {:<9} {:<8} {:>9} {:>9} {:>10} {:>11} {:>10} {:>8}",
            "Rank",
            "Venue",
            "Tier",
            "Role",
            "LeadScore",
            "HYScore",
            "LagVs#1",
            "Imp/10bps",
            "BasisBps",
            "Cov%"
        )?;
        writeln!(f, "{}", "-".repeat(104))?;
        for r in &self.leaderboard {
            let tier = if r.is_long_tail { "Long-Tail" } else { "Tier-1" };
            writeln!(
                f,
                "#{:<3} {:<16} {:<9} {:<8} {:>+9.3} {:>+9.3} {:>+8}ms {:>+10.2}b {:>9.2}b {:>7.1}%",
                r.rank,
                r.venue.as_str(),
                tier,
                r.role.as_str(),
                r.lead_lag_score,
                r.hy_lead_lag_score,
                r.lag_vs_leader_ms,
                r.impulse_bps_vs_leader,
                r.dislocation_bps_vs_leader,
                r.grid_coverage_pct,
            )?;
        }

        if !self.pairs.is_empty() {
            writeln!(f)?;
            writeln!(f, "Top Directed Lead-Lag Pairs (A leads B when PeakLag > 0):")?;
            writeln!(
                f,
                "  {:<16} -> {:<16} {:>9} {:>8} {:>8} {:>9} {:>10}",
                "Venue A", "Venue B", "PeakLag", "PeakRho", "Beta", "LLScore", "Imp/10bps"
            )?;
            let mut sorted_pairs: Vec<&PairLeadLag> = self
                .pairs
                .iter()
                .filter(|p| p.peak_lag_ms >= 0)
                .collect();
            sorted_pairs.sort_by(|a, b| {
                b.binned_lead_lag_score
                    .total_cmp(&a.binned_lead_lag_score)
                    .then_with(|| b.peak_correlation.total_cmp(&a.peak_correlation))
            });
            for p in sorted_pairs.into_iter().take(12) {
                writeln!(
                    f,
                    "  {:<16} -> {:<16} {:>+7}ms {:>+8.3} {:>+8.3} {:>+9.3} {:>+9.2}b",
                    p.venue_a.as_str(),
                    p.venue_b.as_str(),
                    p.peak_lag_ms,
                    p.peak_correlation,
                    p.peak_beta,
                    p.binned_lead_lag_score,
                    p.impulse_bps_per_10bps,
                )?;
            }
        }
        Ok(())
    }
}
