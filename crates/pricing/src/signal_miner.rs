use std::fmt;

use mm_core::{MarketEvent, NormalizedEvent, Side, SymbolId, VenueId};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::fair_value::FairValueEstimator;
use crate::features::{
    DEFAULT_MARK_FUNDING_MAX_AGE_MS, FeatureError, microprice_offset_bps, orderbook_imbalance_l1,
    orderbook_imbalance_l5,
};
pub use crate::signal_trackers::DEFAULT_MAX_QUOTE_STALENESS_MS;
use crate::signal_trackers::{
    DEFAULT_BASIS_HALFLIFE_MS, DEFAULT_VOL_HALFLIFE_MS, LEADER_RET_100MS_NS, LEADER_RET_2S_NS,
    LEADER_RET_500MS_NS, LEADER_TFI_WINDOW_MS, SignalFeatureConfig, SignalVenueState,
    SingleWindowTfi, TRADE_LEAD_WINDOW_NS, VenueApplyOutcome,
};

const NS_PER_MS: i64 = 1_000_000;
const BPS_SCALE: f64 = 10_000.0;

/// Minimum non-overlapping sample multiplier per horizon (`n >= 10 * ceil(h / sample_ms)`).
const MIN_NON_OVERLAPPING_FACTOR: usize = 10;

/// Maximum permitted single-step timestamp jump (24 hours) before rejecting a corrupt timestamp.
const MAX_FORWARD_JUMP_NS: i64 = 24 * 60 * 60 * 1_000 * NS_PER_MS;

/// Index of target `spread_bps` inside `BASE_FEATURE_NAMES`.
const SPREAD_BPS_FEATURE_IDX: usize = 3;

/// Default resampling cadence in milliseconds (`250ms`).
pub const DEFAULT_SAMPLE_MS: u64 = 250;

/// Default forward return evaluation horizons in milliseconds.
pub const DEFAULT_HORIZONS_MS: &[u64] = &[100, 500, 1_000, 5_000, 30_000];

/// Default scale-invariant L2 ridge regularization grid (`(1/n) Z^T Z + lambda * I`).
pub const DEFAULT_RIDGE_LAMBDAS: &[f64] = &[
    1e-4, 1e-3, 1e-2, 0.05, 0.1, 0.5, 1.0, 2.0, 5.0, 10.0, 50.0, 100.0,
];

/// Number of base features captured per sample (10 target-venue + 3 aggregate cross-venue).
const BASE_FEATURE_COUNT: usize = 13;

/// Number of optional MarkFunding + FairValueEstimator diagnostic features captured per sample
/// (stored as `Option<f64>`, never coerced to raw 0.0 when missing/stale).
const OPTIONAL_FEATURE_COUNT: usize = 6;

/// Total non-leader features (`BASE_FEATURE_COUNT + OPTIONAL_FEATURE_COUNT`).
const FIXED_FEATURE_COUNT: usize = BASE_FEATURE_COUNT + OPTIONAL_FEATURE_COUNT;

/// Number of per-leader features captured per observed leader venue.
const LEADER_FEATURE_COUNT: usize = 4;

const fn default_mark_funding_max_age_ms() -> u64 {
    DEFAULT_MARK_FUNDING_MAX_AGE_MS
}

const fn default_ledger_trials() -> u64 {
    1
}

/// Maximum number of top correlated pairs emitted in the redundancy report.
const MAX_REPORTED_CORR_PAIRS: usize = 20;

/// Errors returned when configuring or finalizing a [`SignalMiner`].
#[derive(Debug, Error, Clone, PartialEq)]
pub enum SignalMinerError {
    #[error("sample_ms must be > 0")]
    InvalidSampleMs,
    #[error("horizons_ms must not be empty")]
    EmptyHorizons,
    #[error("every horizon in horizons_ms must be > 0, got {0}")]
    InvalidHorizonMs(u64),
    #[error(
        "train_frac ({train_frac}) and val_frac ({val_frac}) must be finite, > 0, and sum to < 1.0"
    )]
    InvalidSplitFractions { train_frac: f64, val_frac: f64 },
    #[error("embargo_ms ({embargo_ms}) must be >= max horizon ({max_horizon_ms})")]
    EmbargoTooSmall { embargo_ms: u64, max_horizon_ms: u64 },
    #[error("max_quote_staleness_ms must be > 0")]
    InvalidStalenessMs,
    #[error("mark_funding_max_age_ms must be > 0")]
    InvalidMarkFundingMaxAgeMs,
    #[error("ledger_trials must be >= 1, got {0}")]
    InvalidLedgerTrials(u64),
    #[error("basis_halflife_ms must be finite and > 0, got {0}")]
    InvalidBasisHalflife(f64),
    #[error("vol_halflife_ms must be finite and > 0, got {0}")]
    InvalidVolHalflife(f64),
    #[error("ridge_lambdas must not be empty")]
    EmptyRidgeLambdas,
    #[error("every ridge lambda must be finite and > 0, got {0}")]
    InvalidRidgeLambda(f64),
    #[error("max_greedy_features must be >= 1")]
    InvalidMaxGreedyFeatures,
    #[error("min_greedy_ic_lift must be finite and >= 0, got {0}")]
    InvalidMinGreedyLift(f64),
    #[error("min_split_samples must be >= 3")]
    InvalidMinSplitSamples,
    #[error("max_samples must be >= 1")]
    ZeroMaxSamples,
    #[error("invalid {kind} fee override: {value} (must be finite)")]
    InvalidFeeBps { kind: &'static str, value: f64 },
    #[error("duration overflow converting {field} ({value_ms}ms) to i64 nanoseconds")]
    DurationOverflow { field: &'static str, value_ms: u64 },
    #[error(
        "no matured samples across all horizons (captured {total_samples} samples, max_horizon={max_horizon_ms}ms)"
    )]
    NoMaturedSamples {
        total_samples: usize,
        max_horizon_ms: u64,
    },
    #[error(
        "recording matured span ({span_ms}ms) is too short for 2x embargo ({required_embargo_ms}ms)"
    )]
    RecordingTooShort {
        span_ms: i64,
        required_embargo_ms: u64,
    },
    #[error(
        "insufficient samples in {split} split: got {got}, require at least {required}"
    )]
    InsufficientSplitSamples {
        split: &'static str,
        got: usize,
        required: usize,
    },
    #[error("no active non-constant features in train split")]
    NoActiveFeatures,
    #[error(transparent)]
    Feature(#[from] FeatureError),
}

/// Configuration for [`SignalMiner`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SignalMinerConfig {
    /// Target venue whose forward mid-price returns are being predicted.
    pub target_venue: VenueId,
    /// Target canonical symbol ID.
    pub symbol: SymbolId,
    /// Uniform grid sampling cadence in milliseconds (default `250`).
    pub sample_ms: u64,
    /// Forward return evaluation horizons in milliseconds (default `[100, 500, 1000, 5000, 30000]`).
    pub horizons_ms: Vec<u64>,
    /// Chronological fraction of usable span allocated to Train (default `0.5`).
    pub train_frac: f64,
    /// Chronological fraction of usable span allocated to Validation (default `0.25`).
    /// The remaining `1.0 - train_frac - val_frac` is untouched OOS Test.
    pub val_frac: f64,
    /// Optional embargo gap (ms) inserted between Train/Val and Val/Test boundaries.
    /// Defaults to `max(horizons_ms)` so overlapping forward returns never cross split boundaries.
    pub embargo_ms: Option<u64>,
    /// Maximum age (ms) of a venue quote before it is treated as stale for features and
    /// forward-return resolution (default `5_000`).
    pub max_quote_staleness_ms: u64,
    /// Maximum age (ms) of a `MarkFunding` observation before it is treated as stale (`None`).
    #[serde(default = "default_mark_funding_max_age_ms")]
    pub mark_funding_max_age_ms: u64,
    /// Cumulative number of strategy/signal trials evaluated across the research ledger (`>= 1`)
    /// used to penalize multiple testing in Bailey & López de Prado Deflated Sharpe Ratio.
    #[serde(default = "default_ledger_trials")]
    pub ledger_trials: u64,
    /// Optional one-way maker fee override in bps (defaults to `target_venue.default_retail_fees()`).
    pub maker_fee_bps: Option<f64>,
    /// Optional one-way taker fee override in bps (defaults to `target_venue.default_retail_fees()`).
    pub taker_fee_bps: Option<f64>,
    /// Online rolling EWMA half-life (ms) for cross-venue basis de-meaning (default `20_000`).
    pub basis_halflife_ms: f64,
    /// Online EWMA half-life (ms) for target realized volatility (default `10_000`).
    pub vol_halflife_ms: f64,
    /// Candidate L2 ridge penalties tuned strictly on Validation.
    pub ridge_lambdas: Vec<f64>,
    /// Maximum number of features added by greedy forward orthogonal selection (default `12`).
    pub max_greedy_features: usize,
    /// Minimum Validation IC improvement required to accept the next greedy feature (default `0.005`).
    pub min_greedy_ic_lift: f64,
    /// Minimum required matured samples in each of Train, Validation, and Test (default `20`).
    pub min_split_samples: usize,
    /// Hard upper bound on materialized sample rows (bounded memory; default `500_000`).
    pub max_samples: usize,
}

impl SignalMinerConfig {
    /// Sensible defaults for mining weak signals on `(target_venue, symbol)`.
    pub fn new(target_venue: VenueId, symbol: SymbolId) -> Self {
        Self {
            target_venue,
            symbol,
            sample_ms: DEFAULT_SAMPLE_MS,
            horizons_ms: DEFAULT_HORIZONS_MS.to_vec(),
            train_frac: 0.5,
            val_frac: 0.25,
            embargo_ms: None,
            max_quote_staleness_ms: DEFAULT_MAX_QUOTE_STALENESS_MS,
            mark_funding_max_age_ms: DEFAULT_MARK_FUNDING_MAX_AGE_MS,
            ledger_trials: 1,
            maker_fee_bps: None,
            taker_fee_bps: None,
            basis_halflife_ms: DEFAULT_BASIS_HALFLIFE_MS,
            vol_halflife_ms: DEFAULT_VOL_HALFLIFE_MS,
            ridge_lambdas: DEFAULT_RIDGE_LAMBDAS.to_vec(),
            max_greedy_features: 12,
            min_greedy_ic_lift: 0.005,
            min_split_samples: 20,
            max_samples: 500_000,
        }
    }

    /// Returns the effective embargo duration in milliseconds (`>= max(horizons_ms)`).
    pub fn effective_embargo_ms(&self) -> u64 {
        let max_h = self.horizons_ms.iter().copied().max().unwrap_or(0);
        self.embargo_ms.unwrap_or(max_h)
    }

    pub fn validate(&self) -> Result<(), SignalMinerError> {
        if self.sample_ms == 0 {
            return Err(SignalMinerError::InvalidSampleMs);
        }
        if ms_to_ns_checked(self.sample_ms).is_none() {
            return Err(SignalMinerError::DurationOverflow {
                field: "sample_ms",
                value_ms: self.sample_ms,
            });
        }
        if self.horizons_ms.is_empty() {
            return Err(SignalMinerError::EmptyHorizons);
        }
        let mut max_h = 0u64;
        for &h in &self.horizons_ms {
            if h == 0 {
                return Err(SignalMinerError::InvalidHorizonMs(h));
            }
            if ms_to_ns_checked(h).is_none() {
                return Err(SignalMinerError::DurationOverflow {
                    field: "horizons_ms",
                    value_ms: h,
                });
            }
            max_h = max_h.max(h);
        }
        if !self.train_frac.is_finite()
            || !self.val_frac.is_finite()
            || self.train_frac <= 0.0
            || self.val_frac <= 0.0
            || self.train_frac + self.val_frac >= 1.0
        {
            return Err(SignalMinerError::InvalidSplitFractions {
                train_frac: self.train_frac,
                val_frac: self.val_frac,
            });
        }
        let embargo = self.effective_embargo_ms();
        if embargo < max_h {
            return Err(SignalMinerError::EmbargoTooSmall {
                embargo_ms: embargo,
                max_horizon_ms: max_h,
            });
        }
        let Some(embargo_ns) = ms_to_ns_checked(embargo) else {
            return Err(SignalMinerError::DurationOverflow {
                field: "embargo_ms",
                value_ms: embargo,
            });
        };
        if embargo_ns.checked_mul(2).is_none() {
            return Err(SignalMinerError::DurationOverflow {
                field: "embargo_ms",
                value_ms: embargo,
            });
        }
        if self.max_quote_staleness_ms == 0 {
            return Err(SignalMinerError::InvalidStalenessMs);
        }
        if self.mark_funding_max_age_ms == 0 {
            return Err(SignalMinerError::InvalidMarkFundingMaxAgeMs);
        }
        if ms_to_ns_checked(self.mark_funding_max_age_ms).is_none() {
            return Err(SignalMinerError::DurationOverflow {
                field: "mark_funding_max_age_ms",
                value_ms: self.mark_funding_max_age_ms,
            });
        }
        if self.ledger_trials == 0 {
            return Err(SignalMinerError::InvalidLedgerTrials(self.ledger_trials));
        }
        if ms_to_ns_checked(self.max_quote_staleness_ms).is_none() {
            return Err(SignalMinerError::DurationOverflow {
                field: "max_quote_staleness_ms",
                value_ms: self.max_quote_staleness_ms,
            });
        }
        if let Some(fee) = self.maker_fee_bps
            && !fee.is_finite()
        {
            return Err(SignalMinerError::InvalidFeeBps {
                kind: "maker",
                value: fee,
            });
        }
        if let Some(fee) = self.taker_fee_bps
            && !fee.is_finite()
        {
            return Err(SignalMinerError::InvalidFeeBps {
                kind: "taker",
                value: fee,
            });
        }
        if !self.basis_halflife_ms.is_finite() || self.basis_halflife_ms <= 0.0 {
            return Err(SignalMinerError::InvalidBasisHalflife(
                self.basis_halflife_ms,
            ));
        }
        if !self.vol_halflife_ms.is_finite() || self.vol_halflife_ms <= 0.0 {
            return Err(SignalMinerError::InvalidVolHalflife(self.vol_halflife_ms));
        }
        if self.ridge_lambdas.is_empty() {
            return Err(SignalMinerError::EmptyRidgeLambdas);
        }
        for &l in &self.ridge_lambdas {
            if !l.is_finite() || l <= 0.0 {
                return Err(SignalMinerError::InvalidRidgeLambda(l));
            }
        }
        if self.max_greedy_features == 0 {
            return Err(SignalMinerError::InvalidMaxGreedyFeatures);
        }
        if !self.min_greedy_ic_lift.is_finite() || self.min_greedy_ic_lift < 0.0 {
            return Err(SignalMinerError::InvalidMinGreedyLift(
                self.min_greedy_ic_lift,
            ));
        }
        if self.min_split_samples < 3 {
            return Err(SignalMinerError::InvalidMinSplitSamples);
        }
        if self.max_samples == 0 {
            return Err(SignalMinerError::ZeroMaxSamples);
        }
        Ok(())
    }
}

/// Logical grouping of candidate weak signals.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SignalCategory {
    TargetMicrostructure,
    CrossVenueAggregate,
    CrossVenueLeader,
}

/// Which multivariate combiner produced an ensemble forecast.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EnsembleKind {
    Ridge,
    GreedyOrthogonal,
}

impl fmt::Display for EnsembleKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Ridge => f.write_str("ridge"),
            Self::GreedyOrthogonal => f.write_str("greedy_orthogonal"),
        }
    }
}

/// Stream ingestion & alignment diagnostics.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamDiagnostics {
    pub total_events: u64,
    pub target_events: u64,
    pub leader_events: u64,
    pub rejected_events: u64,
    /// Events arriving with `ts < prev_ts` (e.g., multi-connection racing) causally clamped to `prev_ts`.
    pub ooo_clamped_events: u64,
    /// Largest clamped backward timestamp inversion observed (ms).
    pub max_ooo_inversion_ms: u64,
    /// Events rejected due to a pathological forward timestamp jump (`> 24h`).
    pub future_jump_rejected_events: u64,
    /// Events rejected due to a pathological backward timestamp jump (`> 24h`).
    #[serde(default)]
    pub backward_jump_rejected_events: u64,
    /// Multi-day forward recording gaps (`> 24h`) confirmed by 2 consecutive agreeing events,
    /// triggering epoch re-anchor and per-venue live state reset while preserving prior samples.
    #[serde(default)]
    pub gap_reanchors: u64,
    pub total_samples_captured: usize,
    pub dropped_samples_cap: u64,
    /// Union across configured horizons: count of captured samples where at least one horizon's
    /// in-force target quote at `t + h` exceeded `max_quote_staleness_ms`.
    ///
    /// Note: this is a union-across-horizons diagnostic, NOT part of a disjoint partition of
    /// `total_samples_captured` (a sample may be stale for a long horizon while valid or tail for
    /// a short horizon). Exact per-horizon sample conservation
    /// (`valid + embargo + stale + tail == total_samples_captured`) lives on [`HorizonReport`]
    /// and [`ExcludedHorizon`].
    pub dropped_stale_target_samples: usize,
    /// Union across configured horizons: count of captured samples where at least one horizon's
    /// forward target `t + h` remained pending past the recording end.
    ///
    /// Not disjoint with `dropped_stale_target_samples` or [`SplitSummary`] counts; exact
    /// per-horizon tail counts live on [`HorizonReport`] and [`ExcludedHorizon`].
    pub dropped_tail_samples: usize,
    /// Union-level count of samples (having at least one resolved horizon) that fell inside the
    /// Train/Val or Val/Test embargo gap across all resolved horizons.
    ///
    /// Exact per-horizon embargo counts live on [`HorizonReport`] and [`ExcludedHorizon`].
    pub dropped_embargo_samples: usize,
    /// Count of non-finite feature computations replaced with 0.0.
    pub non_finite_feature_fallbacks: u64,
    /// Count of stale leader feature slots zero-filled at sample capture time.
    pub stale_leader_feature_fills: u64,
    /// Count of leader lookback return evaluations lacking fresh price history (zero-filled).
    pub missing_history_return_fills: u64,
    /// Count of valid `MarketEvent::MarkFunding` events ingested.
    #[serde(default)]
    pub mark_funding_events: u64,
    /// Count of optional feature slots (MarkFunding / FairValue diagnostics) missing or stale at
    /// sample capture time (kept as `None`, imputed to Train mean `z = 0` only during scoring).
    #[serde(default)]
    pub missing_optional_feature_fills: u64,
}

/// Union-across-horizons chronological Train / Validation / OOS Test split boundaries and counts.
///
/// Each split count reflects samples where **at least one** configured horizon resolved cleanly
/// within that split's embargo boundary. These union counts are NOT a disjoint partition of
/// `StreamDiagnostics::total_samples_captured` alongside `StreamDiagnostics::dropped_*` union
/// counters; exact per-horizon split counts and sample conservation
/// (`valid + embargo + stale + tail == total_samples_captured`) live on [`HorizonReport`] and
/// [`ExcludedHorizon`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SplitSummary {
    /// Union-across-horizons count of Train samples (at least one horizon resolved before Val embargo).
    pub train_samples: usize,
    /// Union-across-horizons count of Validation samples (at least one horizon resolved before Test embargo).
    pub val_samples: usize,
    /// Union-across-horizons count of OOS Test samples (at least one horizon resolved at/after Test start).
    pub test_samples: usize,
    pub train_start_ns: i64,
    pub train_end_ns: i64,
    pub val_start_ns: i64,
    pub val_end_ns: i64,
    pub test_start_ns: i64,
    pub test_end_ns: i64,
    pub span_ms: i64,
}

/// Per-signal union-Train baseline standardization & OOS persistence metadata.
///
/// Computed over the union Train split (`splits.train_samples`). When a specific horizon's valid
/// Train row mask differs from the union Train baseline (e.g. due to per-horizon target staleness),
/// exact per-horizon Train scaling parameters are emitted on
/// [`HorizonReport::train_standardization`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SignalMetadata {
    pub name: String,
    pub category: SignalCategory,
    pub train_mean: f64,
    pub train_std: f64,
    pub constant_in_train: bool,
    /// Lag-1 autocorrelation of the standardized signal on OOS Test.
    pub autocorr_lag1: f64,
    /// Normalized step-to-step turnover `mean(|z_t - z_{t-1}|) / mean(|z_t|)` on OOS Test.
    pub turnover: f64,
}

/// Per-feature Train standardization parameters specific to a horizon whose valid Train row mask
/// differs from the report-level union-Train baseline in [`SignalMineReport::signals`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HorizonFeatureStandardization {
    pub name: String,
    pub train_mean: f64,
    pub train_std: f64,
    pub constant_in_train: bool,
}

/// Predictive metrics evaluated on one chronological split.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct SplitMetrics {
    pub samples: usize,
    pub pearson_ic: f64,
    pub spearman_ic: f64,
    /// Autocorrelation-adjusted Newey-West (Bartlett kernel) t-statistic.
    pub nw_tstat: f64,
    /// Directional hit rate `P(signal * y > 0 | signal != 0 && y != 0)`.
    pub hit_rate: f64,
}

/// Standalone evaluation of one candidate signal at one forward horizon.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SignalHorizonStats {
    pub name: String,
    pub category: SignalCategory,
    pub constant_in_train: bool,
    pub train: SplitMetrics,
    pub val: SplitMetrics,
    pub test: SplitMetrics,
    pub autocorr_lag1: f64,
    pub turnover: f64,
}

/// Standardized feature weight in a linear stacked combiner.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FeatureWeight {
    pub name: String,
    pub weight: f64,
}

/// Bailey & López de Prado (2014) Probabilistic & Deflated Sharpe Ratio statistics computed
/// from OOS directional return moments (`skew`, `kurtosis`, Newey-West `n_eff`, `ledger_trials`).
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct DeflatedSharpeStats {
    pub n_obs: usize,
    /// Newey-West autocorrelation-adjusted effective sample size (`<= n_obs`).
    #[serde(default)]
    pub n_eff: f64,
    /// Bartlett kernel lag window used for the Newey-West variance inflation factor.
    #[serde(default)]
    pub nw_lags: usize,
    pub ledger_trials: u64,
    /// Non-annualized per-observation sample Sharpe ratio (`mean / std`).
    pub observed_sharpe: f64,
    /// Expected maximum zero-skill Sharpe ratio across `ledger_trials` independent trials (`SR_0`).
    pub benchmark_sharpe: f64,
    /// Sample skewness (`gamma_3`).
    pub skew: f64,
    /// Sample Pearson kurtosis (`gamma_4`, `3.0` for Gaussian).
    pub kurtosis: f64,
    /// Probabilistic Sharpe Ratio against benchmark `SR* = 0` (`Phi(z_PSR)` in `[0, 1]`).
    pub psr_prob: f64,
    /// Deflated Sharpe Ratio against `N`-trial selection bias (`Phi(z_DSR)` in `[0, 1]`).
    pub deflated_sharpe: f64,
    /// Underlying z-score `(observed_sharpe - benchmark_sharpe) / sigma(SR_hat)`.
    pub dsr_zscore: f64,
}

/// Fee- and spread-adjusted OOS expected edge (bps) per directional decision on the
/// strictly zero-intercept signal (`w · z`, excluding training-period drift intercept).
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct EdgeEstimate {
    /// Empirical OOS `E[sign(w · z) * y]` in basis points (zero-intercept signal).
    pub gross_edge_bps: f64,
    /// Autocorrelation-adjusted Newey-West t-stat of the per-sample gross directional PnL series.
    pub gross_pnl_nw_tstat: f64,
    /// Mean target bid-ask spread (bps) over the OOS test period.
    pub test_mean_spread_bps: f64,
    /// Upper bound `gross_edge_bps - 2 * maker_fee_bps` (round-trip maker).
    /// Ignores fill probability and adverse selection; NOT a maker viability metric.
    pub maker_upper_bound_bps: f64,
    /// Spread- and fee-adjusted round-trip taker edge:
    /// `gross_edge_bps - test_mean_spread_bps - 2 * taker_fee_bps`.
    pub taker_net_edge_bps: f64,
    /// Autocorrelation-adjusted Newey-West t-stat of the per-sample spread- and fee-adjusted
    /// taker net PnL series (`sign(w · z) * y - test_mean_spread_bps - 2 * taker_fee_bps`).
    pub taker_net_nw_tstat: f64,
    /// Bailey & López de Prado autocorrelation-adjusted PSR/DSR computed from OOS spread- and
    /// fee-adjusted taker-net directional returns using Newey-West effective sample count `n_eff`
    /// (`None` on degenerate variance or `n_eff < 3` — never `NaN`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dsr: Option<DeflatedSharpeStats>,
}

/// Best single signal baseline chosen strictly on Validation, evaluated once on OOS Test.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SingleSignalBaseline {
    pub name: String,
    pub train_beta: f64,
    pub train_intercept: f64,
    pub train: SplitMetrics,
    pub val: SplitMetrics,
    pub test: SplitMetrics,
    pub test_edge: EdgeEstimate,
}

/// Ridge-regularized multivariate linear stacking result.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EnsembleResult {
    pub kind: EnsembleKind,
    pub chosen_lambda: f64,
    pub intercept: f64,
    pub active_features: usize,
    pub train: SplitMetrics,
    pub val: SplitMetrics,
    pub test: SplitMetrics,
    pub test_edge: EdgeEstimate,
    pub stacking_lift_ic: f64,
    pub stacking_oos_tstat: f64,
    pub feature_weights: Vec<FeatureWeight>,
}

/// One step along the greedy forward orthogonal selection path.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GreedyStep {
    pub step: usize,
    pub feature_name: String,
    /// Maximum absolute Train correlation between this feature and previously selected features.
    pub max_abs_corr_with_selected: f64,
    pub most_correlated_selected: Option<String>,
    pub chosen_lambda: f64,
    pub val_ic: f64,
    pub val_delta_ic: f64,
    /// Strictly read-only OOS Test IC at this step (never used for selection).
    pub test_ic: f64,
    pub test_delta_ic: f64,
}

/// Greedy forward orthogonal selection ensemble result + selection trace.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GreedyEnsembleResult {
    pub ensemble: EnsembleResult,
    pub steps: Vec<GreedyStep>,
}

/// Complete single-horizon evaluation and stacking report.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HorizonReport {
    pub horizon_ms: u64,
    pub nw_lags: usize,
    /// Total valid samples evaluated across Train + Val + Test for this horizon.
    #[serde(default)]
    pub valid_samples: usize,
    /// Captured samples dropped because this horizon's in-force target quote at `t + h` was stale.
    #[serde(default)]
    pub dropped_stale_samples: u64,
    /// Captured samples dropped because this horizon's `t + h` extended past the recording end.
    #[serde(default)]
    pub dropped_tail_samples: u64,
    /// Matured samples for this horizon dropped by the Train/Val or Val/Test embargo gap.
    #[serde(default)]
    pub dropped_embargo_samples: u64,
    /// Exact per-feature Train standardization parameters used for this horizon, populated
    /// **only** when this horizon's valid Train row mask differs from the union-Train baseline in
    /// [`SignalMineReport::signals`]. When `None`, `SignalMineReport::signals` applies verbatim.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub train_standardization: Option<Vec<HorizonFeatureStandardization>>,
    pub target_test_std_bps: f64,
    pub leaderboard: Vec<SignalHorizonStats>,
    pub best_single_signal: SingleSignalBaseline,
    pub ridge: EnsembleResult,
    pub greedy: GreedyEnsembleResult,
    pub primary_ensemble_kind: EnsembleKind,
    pub stacking_lift_ic: f64,
    pub stacking_oos_tstat: f64,
    pub feature_weights: Vec<FeatureWeight>,
}

/// A configured horizon excluded because at least one split lacked enough samples relative
/// to overlapping-return autocorrelation (`n < max(min_split_samples, 10 * ceil(h / sample_ms))`)
/// or had no active non-constant features in Train.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExcludedHorizon {
    pub horizon_ms: u64,
    pub split: String,
    pub got: usize,
    pub required: usize,
    /// Total valid samples across Train + Val + Test available for this horizon before exclusion.
    #[serde(default)]
    pub valid_samples: usize,
    /// Captured samples dropped because this horizon's in-force target quote at `t + h` was stale.
    #[serde(default)]
    pub dropped_stale_samples: u64,
    /// Captured samples dropped because this horizon's `t + h` extended past the recording end.
    #[serde(default)]
    pub dropped_tail_samples: u64,
    /// Matured samples for this horizon dropped by the Train/Val or Val/Test embargo gap.
    #[serde(default)]
    pub dropped_embargo_samples: u64,
    pub reason: String,
}

/// One cell of the cross-horizon IC decay matrix.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct SignalDecayPoint {
    pub horizon_ms: u64,
    pub val_ic: f64,
    pub test_ic: f64,
    pub test_nw_tstat: f64,
}

/// Row of the cross-horizon IC decay matrix for one signal.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SignalDecayRow {
    pub name: String,
    pub points: Vec<SignalDecayPoint>,
}

/// High-correlation feature pair reported for redundancy diagnostics (computed on Train).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CorrelationPair {
    pub feature_a: String,
    pub feature_b: String,
    pub train_corr: f64,
}

/// Top-level research verdict summarizing whether weak-signal stacking beats best standalone signal.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MiningVerdict {
    pub primary_horizon_ms: u64,
    pub best_single_signal: String,
    pub best_single_oos_ic: f64,
    /// Round-trip maker upper bound (`gross - 2*maker_fee`); ignores fill probability & adverse selection.
    pub best_single_maker_upper_bound_bps: f64,
    pub best_single_taker_edge_bps: f64,
    pub stacked_kind: EnsembleKind,
    pub stacked_oos_ic: f64,
    pub stacked_oos_tstat: f64,
    pub stacked_gross_edge_bps: f64,
    pub stacked_gross_pnl_nw_tstat: f64,
    pub test_mean_spread_bps: f64,
    /// Round-trip maker upper bound (`gross - 2*maker_fee`); ignores fill probability & adverse selection.
    pub stacked_maker_upper_bound_bps: f64,
    pub stacked_taker_edge_bps: f64,
    pub stacked_taker_net_nw_tstat: f64,
    pub stacking_lift_ic: f64,
    pub stacking_helps: bool,
    /// True only when zero-intercept spread- and fee-adjusted taker net edge is positive AND
    /// both gross and taker-net per-sample directional PnL have Newey-West t-stat >= 1.96.
    pub taker_viable: bool,
    /// Cumulative number of ledger trials used to compute `deflated_sharpe`.
    #[serde(default = "default_ledger_trials")]
    pub ledger_trials: u64,
    /// Probabilistic Sharpe Ratio (`PSR(0)`) of primary stacked OOS directional returns (`None` if degenerate).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub psr_prob: Option<f64>,
    /// Deflated Sharpe Ratio (`DSR`) of primary stacked OOS directional returns (`None` if degenerate).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deflated_sharpe: Option<f64>,
    pub summary: String,
}

/// Complete output of [`SignalMiner::finalize`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SignalMineReport {
    pub target_venue: VenueId,
    pub symbol: SymbolId,
    pub symbol_name: Option<String>,
    pub maker_fee_bps: f64,
    pub taker_fee_bps: f64,
    pub sample_ms: u64,
    pub horizons_ms: Vec<u64>,
    #[serde(default)]
    pub excluded_horizons: Vec<ExcludedHorizon>,
    pub embargo_ms: u64,
    #[serde(default = "default_ledger_trials")]
    pub ledger_trials: u64,
    /// Exact feature-extraction configuration used during mining (staleness bounds, EWMA
    /// half-lives, and dedicated feature `FairValueConfig`) exported verbatim into
    /// [`crate::SignalModelArtifact`] for zero train/serve skew.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub feature_config: Option<SignalFeatureConfig>,
    pub observed_leaders: Vec<VenueId>,
    pub diagnostics: StreamDiagnostics,
    /// Union-across-horizons chronological split boundaries and counts.
    pub splits: SplitSummary,
    /// Union-Train baseline standardization (`train_mean`, `train_std`, `constant_in_train`) and
    /// OOS persistence metadata for every candidate feature. Horizons whose Train row mask differs
    /// from the union Train baseline emit their exact per-horizon Train scaling in
    /// [`HorizonReport::train_standardization`]; otherwise these baseline stats apply verbatim.
    pub signals: Vec<SignalMetadata>,
    pub horizons: Vec<HorizonReport>,
    pub ic_decay_matrix: Vec<SignalDecayRow>,
    pub top_correlated_pairs: Vec<CorrelationPair>,
    pub verdict: MiningVerdict,
}

impl SignalMineReport {
    pub fn to_json(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string(self)
    }

    pub fn to_json_pretty(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string_pretty(self)
    }

    /// Returns the horizon report for `horizon_ms`, if present.
    pub fn horizon(&self, horizon_ms: u64) -> Option<&HorizonReport> {
        self.horizons.iter().find(|h| h.horizon_ms == horizon_ms)
    }
}

/// Per-horizon forward-target resolution state for one captured grid sample.
#[derive(Debug, Clone, Copy)]
enum ForwardTarget {
    /// Still awaiting a target quote at or after `t + h` (remains `Pending` at `finalize()` for tail samples).
    Pending,
    /// In-force target quote at `t + h` exceeded `max_quote_staleness_ms`, was non-finite, or spanned a >24h outage.
    Stale,
    /// Cleanly resolved forward return (bps) and exact causal resolve timestamp (`due_ts = t + h`).
    Resolved { return_bps: f64, resolve_ts_ns: i64 },
}

/// One materialized causal feature snapshot awaiting forward target maturation.
#[derive(Debug, Clone)]
struct RawSample {
    ts_ns: i64,
    target_mid_e8: i64,
    base_features: [f64; BASE_FEATURE_COUNT],
    /// Optional MarkFunding + FairValueEstimator diagnostics (`None` when unobserved/stale;
    /// never coerced to raw `0.0`).
    optional_features: [Option<f64>; OPTIONAL_FEATURE_COUNT],
    /// Indexed by leader discovery slot at sample time; padded to final leader count in `finalize()`.
    leader_features: Vec<[f64; LEADER_FEATURE_COUNT]>,
    /// Independent per-horizon forward target status so staleness/tail at one horizon never poisons others.
    targets: Vec<ForwardTarget>,
}

const BASE_FEATURE_NAMES: [&str; BASE_FEATURE_COUNT] = [
    "obi_l1",
    "obi_l5",
    "microprice_skew_bps",
    "spread_bps",
    "tfi_250ms",
    "tfi_2s",
    "tfi_10s",
    "quote_imb_1s",
    "trade_lead_200ms",
    "vol_ewma",
    "leader_consensus_bps",
    "spread_ratio_xvenue",
    "leader_tfi_1s",
];

const BASE_FEATURE_CATEGORIES: [SignalCategory; BASE_FEATURE_COUNT] = [
    SignalCategory::TargetMicrostructure,
    SignalCategory::TargetMicrostructure,
    SignalCategory::TargetMicrostructure,
    SignalCategory::TargetMicrostructure,
    SignalCategory::TargetMicrostructure,
    SignalCategory::TargetMicrostructure,
    SignalCategory::TargetMicrostructure,
    SignalCategory::TargetMicrostructure,
    SignalCategory::TargetMicrostructure,
    SignalCategory::TargetMicrostructure,
    SignalCategory::CrossVenueAggregate,
    SignalCategory::CrossVenueAggregate,
    SignalCategory::CrossVenueAggregate,
];

const OPTIONAL_FEATURE_NAMES: [&str; OPTIONAL_FEATURE_COUNT] = [
    "funding_rate_bps",
    "mark_vs_mid_bps",
    "fv_dispersion_bps",
    "fv_excess_wire_lag_ms",
    "fv_move_lag_var_bps2",
    "fv_trade_through_active",
];

const OPTIONAL_FEATURE_CATEGORIES: [SignalCategory; OPTIONAL_FEATURE_COUNT] = [
    SignalCategory::TargetMicrostructure,
    SignalCategory::TargetMicrostructure,
    SignalCategory::CrossVenueAggregate,
    SignalCategory::TargetMicrostructure,
    SignalCategory::TargetMicrostructure,
    SignalCategory::CrossVenueAggregate,
];

fn feature_config_from_miner(config: &SignalMinerConfig) -> SignalFeatureConfig {
    SignalFeatureConfig::from_params(
        config.target_venue,
        config.max_quote_staleness_ms,
        config.mark_funding_max_age_ms,
        config.basis_halflife_ms,
        config.vol_halflife_ms,
    )
}

fn build_miner_fv(config: &SignalMinerConfig) -> FairValueEstimator {
    feature_config_from_miner(config)
        .build_feature_fv()
        .expect("validated SignalMinerConfig yields valid FairValueConfig")
}

/// Streaming, zero-lookahead multi-venue weak-signal mining and orthogonal stacking harness.
pub struct SignalMiner {
    config: SignalMinerConfig,
    horizons_ns: Vec<i64>,
    sample_ns: i64,
    max_staleness_ns: i64,
    mark_funding_max_age_ns: u64,
    venues: Vec<SignalVenueState>,
    fv: FairValueEstimator,
    fv_epoch_ts_ns: Option<i64>,
    leader_tfi: SingleWindowTfi,
    /// Discovery slot index for each leader venue (`None` for target or unseen venues).
    leader_slots: [Option<usize>; VenueId::COUNT],
    leader_order: Vec<VenueId>,
    use_wall_clock: Option<bool>,
    last_event_ts_ns: Option<i64>,
    /// Unconfirmed far-future timestamp (`> 24h` ahead of `last_event_ts_ns`). A second
    /// consecutive forward-jump event within `MAX_FORWARD_JUMP_NS` of this timestamp confirms
    /// a real multi-day recording outage and triggers epoch re-anchoring.
    pending_forward_jump_ts_ns: Option<i64>,
    next_sample_ts_ns: Option<i64>,
    samples: Vec<RawSample>,
    /// Monotonic cursor per horizon pointing to the oldest sample awaiting its forward target quote.
    pending_head: Vec<usize>,
    diagnostics: StreamDiagnostics,
}

impl SignalMiner {
    pub fn new(mut config: SignalMinerConfig) -> Result<Self, SignalMinerError> {
        config.validate()?;
        config.horizons_ms.sort_unstable();
        config.horizons_ms.dedup();
        config
            .ridge_lambdas
            .sort_by(|a, b| a.total_cmp(b));

        let mut horizons_ns = Vec::with_capacity(config.horizons_ms.len());
        for &h in &config.horizons_ms {
            let ns = ms_to_ns_checked(h).ok_or(SignalMinerError::DurationOverflow {
                field: "horizons_ms",
                value_ms: h,
            })?;
            horizons_ns.push(ns);
        }
        let sample_ns =
            ms_to_ns_checked(config.sample_ms).ok_or(SignalMinerError::DurationOverflow {
                field: "sample_ms",
                value_ms: config.sample_ms,
            })?;
        let max_staleness_ns = ms_to_ns_checked(config.max_quote_staleness_ms).ok_or(
            SignalMinerError::DurationOverflow {
                field: "max_quote_staleness_ms",
                value_ms: config.max_quote_staleness_ms,
            },
        )?;
        let mark_funding_max_age_ns = config
            .mark_funding_max_age_ms
            .saturating_mul(1_000_000);
        let fv = build_miner_fv(&config);

        let mut venues = Vec::with_capacity(VenueId::COUNT);
        for _ in 0..VenueId::COUNT {
            venues.push(SignalVenueState::new(
                config.basis_halflife_ms,
                config.vol_halflife_ms,
            )?);
        }

        let horizon_count = horizons_ns.len();
        Ok(Self {
            config,
            horizons_ns,
            sample_ns,
            max_staleness_ns,
            mark_funding_max_age_ns,
            venues,
            fv,
            fv_epoch_ts_ns: None,
            leader_tfi: SingleWindowTfi::new(LEADER_TFI_WINDOW_MS),
            leader_slots: [None; VenueId::COUNT],
            leader_order: Vec::new(),
            use_wall_clock: None,
            last_event_ts_ns: None,
            pending_forward_jump_ts_ns: None,
            next_sample_ts_ns: None,
            samples: Vec::new(),
            pending_head: vec![0; horizon_count],
            diagnostics: StreamDiagnostics {
                total_events: 0,
                target_events: 0,
                leader_events: 0,
                rejected_events: 0,
                ooo_clamped_events: 0,
                max_ooo_inversion_ms: 0,
                future_jump_rejected_events: 0,
                backward_jump_rejected_events: 0,
                gap_reanchors: 0,
                total_samples_captured: 0,
                dropped_samples_cap: 0,
                dropped_stale_target_samples: 0,
                dropped_tail_samples: 0,
                dropped_embargo_samples: 0,
                non_finite_feature_fallbacks: 0,
                stale_leader_feature_fills: 0,
                missing_history_return_fills: 0,
                mark_funding_events: 0,
                missing_optional_feature_fills: 0,
            },
        })
    }

    pub fn config(&self) -> &SignalMinerConfig {
        &self.config
    }

    pub fn diagnostics(&self) -> &StreamDiagnostics {
        &self.diagnostics
    }

    /// Consumes one chronological [`NormalizedEvent`] for the configured symbol.
    ///
    /// Strict zero-lookahead guarantee:
    /// - Late out-of-order events from multi-connection racing (`ts < prev_ts`) are NOT dropped
    ///   (dropping book deltas corrupts `L2Book`); instead they are causally clamped to `prev_ts`
    ///   (delaying information never leaks the future) and counted in `ooo_clamped_events`.
    /// - Pathological timestamp jumps (`> 24h` forward or backward) are rejected and counted
    ///   (`future_jump_rejected_events` / `backward_jump_rejected_events`), except when 2
    ///   consecutive forward-jump events agree within `24h` (confirming a real multi-day outage),
    ///   which re-anchors `last_event_ts_ns`, resets live per-venue trackers while preserving
    ///   completed pre-outage samples, and increments `gap_reanchors`.
    /// - Any grid timestamp `t < ev_ts` is snapshotted **before** applying `ev`.
    /// - Forward targets at `t + h` are resolved using the mid **in force at `t + h`**:
    ///   on a target quote at `ts`, pending samples with `due < ts` resolve against the mid
    ///   in force *before* this update (dropping+counting samples whose in-force quote at `due`
    ///   exceeds `max_quote_staleness_ms`), then the update is applied, then `due == ts` resolves.
    pub fn on_event(&mut self, event: &NormalizedEvent) {
        if event.symbol != self.config.symbol {
            return;
        }
        self.diagnostics.total_events += 1;

        let Some(raw_ts_ns) = self.extract_event_ts_ns(event) else {
            self.pending_forward_jump_ts_ns = None;
            self.diagnostics.rejected_events += 1;
            return;
        };

        let ts_ns = if let Some(prev_ts) = self.last_event_ts_ns {
            if raw_ts_ns < prev_ts {
                self.pending_forward_jump_ts_ns = None;
                let inv_ns = prev_ts.saturating_sub(raw_ts_ns);
                if inv_ns > MAX_FORWARD_JUMP_NS {
                    self.diagnostics.rejected_events += 1;
                    self.diagnostics.backward_jump_rejected_events += 1;
                    return;
                }
                self.diagnostics.ooo_clamped_events += 1;
                let inv_ms = (inv_ns / NS_PER_MS).max(0) as u64;
                if inv_ms > self.diagnostics.max_ooo_inversion_ms {
                    self.diagnostics.max_ooo_inversion_ms = inv_ms;
                }
                prev_ts
            } else if raw_ts_ns.saturating_sub(prev_ts) > MAX_FORWARD_JUMP_NS {
                if let Some(pending_ts) = self.pending_forward_jump_ts_ns
                    && raw_ts_ns.abs_diff(pending_ts) <= MAX_FORWARD_JUMP_NS as u64
                {
                    self.reanchor_after_gap(raw_ts_ns);
                    raw_ts_ns
                } else {
                    self.pending_forward_jump_ts_ns = Some(raw_ts_ns);
                    self.diagnostics.rejected_events += 1;
                    self.diagnostics.future_jump_rejected_events += 1;
                    return;
                }
            } else {
                self.pending_forward_jump_ts_ns = None;
                raw_ts_ns
            }
        } else {
            raw_ts_ns
        };

        // Flush all sample grid timestamps strictly earlier than `ts_ns` BEFORE applying this event.
        self.flush_grid_before(ts_ns);

        self.last_event_ts_ns = Some(ts_ns);

        let v_idx = event.venue.as_u8() as usize;
        let is_target = event.venue == self.config.target_venue;

        if is_target {
            self.diagnostics.target_events += 1;
        } else {
            self.diagnostics.leader_events += 1;
        }

        // Snapshot target quote in force immediately before applying this event (for H2 resolution).
        let prev_target_quote = if is_target
            && self.venues[v_idx].bbo.is_some()
            && self.venues[v_idx].mid_e8 > 0
        {
            Some((
                self.venues[v_idx].last_quote_ns as i64,
                self.venues[v_idx].mid_e8,
            ))
        } else {
            None
        };

        let ts_u64 = ts_ns.max(0) as u64;
        let max_staleness_u64 = self.max_staleness_ns as u64;
        let outcome = self.venues[v_idx].apply_event(event, ts_u64, max_staleness_u64);
        let is_quote_update = match outcome {
            VenueApplyOutcome::QuoteUpdated { .. } => true,
            VenueApplyOutcome::TradeUpdated | VenueApplyOutcome::Ignored => false,
            VenueApplyOutcome::MarkFundingUpdated => {
                self.diagnostics.mark_funding_events += 1;
                false
            }
            VenueApplyOutcome::BookCrossedOrEmpty => {
                self.diagnostics.rejected_events += 1;
                // Keep internal FV book synchronized across mid-batch crossings & crossed snapshots.
                let fv_mono_ns = self.fv_mono_ns_for(ts_ns);
                let _ = self.fv.on_event_at(event, fv_mono_ns);
                return;
            }
            VenueApplyOutcome::MarkFundingRejected | VenueApplyOutcome::Rejected => {
                self.diagnostics.rejected_events += 1;
                return;
            }
        };

        // Feed internal FairValueEstimator strictly causally using the clamped stream timestamp
        // converted to a strictly positive monotonic u64 anchored to the current recording epoch
        // (zero event cloning via `on_event_at`).
        let fv_mono_ns = self.fv_mono_ns_for(ts_ns);
        let _ = self.fv.on_event_at(event, fv_mono_ns);

        // Track observed leader venues and aggregate leader trade flow.
        if !is_target {
            if self.venues[v_idx].observed && self.leader_slots[v_idx].is_none() {
                let slot = self.leader_order.len();
                self.leader_slots[v_idx] = Some(slot);
                self.leader_order.push(event.venue);
            }
            if let MarketEvent::Trade {
                qty,
                aggressor_side,
                ..
            } = &event.payload
            {
                self.leader_tfi.on_trade(*aggressor_side, *qty, ts_u64);
            }
        }

        if is_quote_update {
            let target_idx = self.config.target_venue.as_u8() as usize;
            let target_mid = self.venues[target_idx].mid_e8;

            if is_target {
                // Anchor the sampling grid to the first valid target-venue quote.
                if self.next_sample_ts_ns.is_none() {
                    self.next_sample_ts_ns = Some(ts_ns);
                }
                // H2: Resolve pending samples with `due < ts_ns` using the mid in force BEFORE
                // this quote update (checking staleness), then resolve `due == ts_ns` using the
                // newly applied quote.
                if let Some((prev_q_ts, prev_q_mid)) = prev_target_quote {
                    self.resolve_forward_targets_before(ts_ns, prev_q_ts, prev_q_mid);
                }
                self.resolve_forward_targets_exact(ts_ns, target_mid);

                // Update rolling basis means for all currently fresh leader venues.
                for &leader_venue in &self.leader_order {
                    let l_idx = leader_venue.as_u8() as usize;
                    if self.venues[l_idx].is_quote_fresh(ts_u64, max_staleness_u64) {
                        let l_mid = self.venues[l_idx].mid_e8;
                        self.venues[l_idx].basis.update(l_mid, target_mid, ts_u64);
                    }
                }
            } else if target_mid > 0
                && self.venues[target_idx].is_quote_fresh(ts_u64, max_staleness_u64)
            {
                let l_mid = self.venues[v_idx].mid_e8;
                self.venues[v_idx].basis.update(l_mid, target_mid, ts_u64);
            }
        }
    }

    /// Re-anchors the stream clock after a confirmed multi-day (`> 24h`) forward recording outage.
    ///
    /// Completed pre-outage samples are preserved, while still-pending pre-outage samples whose
    /// forward targets fell into the outage are marked stale so no pre-outage sample can resolve
    /// against a post-outage quote. Per-venue live books and microstructure trackers reset cleanly
    /// while `leader_slots`/`leader_order` stay intact for consistent feature columns.
    fn reanchor_after_gap(&mut self, new_epoch_ts_ns: i64) {
        let sample_count = self.samples.len();
        for (h_idx, head) in self.pending_head.iter_mut().enumerate() {
            for sample in &mut self.samples[*head..sample_count] {
                sample.targets[h_idx] = ForwardTarget::Stale;
            }
            *head = sample_count;
        }

        for venue in &mut self.venues {
            venue.reset_live_state(self.config.basis_halflife_ms, self.config.vol_halflife_ms);
        }
        self.fv = build_miner_fv(&self.config);
        self.fv_epoch_ts_ns = Some(new_epoch_ts_ns);
        self.leader_tfi = SingleWindowTfi::new(LEADER_TFI_WINDOW_MS);

        self.last_event_ts_ns = Some(new_epoch_ts_ns);
        self.next_sample_ts_ns = None;
        self.pending_forward_jump_ts_ns = None;
        self.diagnostics.gap_reanchors += 1;
    }

    #[inline]
    fn fv_mono_ns_for(&mut self, ts_ns: i64) -> u64 {
        let epoch = *self.fv_epoch_ts_ns.get_or_insert(ts_ns);
        ts_ns
            .saturating_sub(epoch)
            .max(0)
            .unsigned_abs()
            .saturating_add(1_000_000_000)
    }

    #[inline]
    fn fv_mono_ns_readonly(&self, ts_ns: i64) -> u64 {
        let epoch = self.fv_epoch_ts_ns.unwrap_or(ts_ns);
        ts_ns
            .saturating_sub(epoch)
            .max(0)
            .unsigned_abs()
            .saturating_add(1_000_000_000)
    }

    fn extract_event_ts_ns(&mut self, event: &NormalizedEvent) -> Option<i64> {
        let wall = event.timings.wire_recv_wall_ns;
        let mono = event.timings.wire_recv_mono_ns;
        let use_wall = match self.use_wall_clock {
            Some(flag) => flag,
            None => {
                if wall > 0 {
                    self.use_wall_clock = Some(true);
                    true
                } else if mono > 0 {
                    self.use_wall_clock = Some(false);
                    false
                } else {
                    return None;
                }
            }
        };
        if use_wall {
            (wall > 0).then_some(wall)
        } else if mono > 0 && mono <= i64::MAX as u64 {
            Some(mono as i64)
        } else {
            None
        }
    }

    fn flush_grid_before(&mut self, ev_ts_ns: i64) {
        let Some(mut t) = self.next_sample_ts_ns else {
            return;
        };
        let target_idx = self.config.target_venue.as_u8() as usize;
        let fresh_until =
            if self.venues[target_idx].bbo.is_some() && self.venues[target_idx].mid_e8 > 0 {
                (self.venues[target_idx].last_quote_ns as i64)
                    .saturating_add(self.max_staleness_ns)
            } else {
                i64::MIN
            };

        while t < ev_ts_ns {
            if t > fresh_until {
                // Target quote is stale for all remaining grid timestamps in [t, ev_ts_ns).
                // Advance to the first grid point >= ev_ts_ns in O(1).
                let delta = ev_ts_ns.saturating_sub(t).max(0) as u64;
                let step_u64 = self.sample_ns as u64;
                let steps = delta.div_ceil(step_u64);
                t = i64::try_from(steps)
                    .ok()
                    .and_then(|s| s.checked_mul(self.sample_ns))
                    .and_then(|adv| t.checked_add(adv))
                    .unwrap_or(i64::MAX);
                break;
            }
            self.capture_sample(t);
            t = match t.checked_add(self.sample_ns) {
                Some(next) => next,
                None => break,
            };
        }
        self.next_sample_ts_ns = Some(t);
    }

    fn capture_sample(&mut self, t_ns: i64) {
        let target_idx = self.config.target_venue.as_u8() as usize;
        let t_u64 = t_ns.max(0) as u64;
        let max_staleness_u64 = self.max_staleness_ns as u64;
        if !self.venues[target_idx].is_quote_fresh(t_u64, max_staleness_u64) {
            return;
        }
        if self.samples.len() >= self.config.max_samples {
            self.diagnostics.dropped_samples_cap += 1;
            return;
        }

        let target = &self.venues[target_idx];
        let Some((bid, ask)) = target.bbo else {
            return;
        };
        let target_mid = target.mid_e8;
        let target_spread_bps = target.spread_bps;

        let obi_l1 = orderbook_imbalance_l1(bid.qty, ask.qty);
        let obi_l5 = if !target.book.bids().is_empty() && !target.book.asks().is_empty() {
            orderbook_imbalance_l5(target.book.bids(), target.book.asks())
        } else {
            obi_l1
        };
        let microprice_skew_bps = microprice_offset_bps(bid.price, bid.qty, ask.price, ask.qty);
        let tfi_vals = target.tfi.values_at(t_u64);
        let quote_imb_1s = target.quote_imb.value_at(t_u64);
        let trade_lead_200ms = if target.has_trade
            && target.last_trade_ns > target.last_mid_change_ns
            && t_u64.saturating_sub(target.last_trade_ns) <= TRADE_LEAD_WINDOW_NS
        {
            let age_ns = t_u64.saturating_sub(target.last_trade_ns) as f64;
            let recency = (1.0 - age_ns / (TRADE_LEAD_WINDOW_NS as f64)).clamp(0.0, 1.0);
            let sign = match target.last_trade_side {
                Side::Bid => 1.0,
                Side::Ask => -1.0,
            };
            sign * recency
        } else {
            0.0
        };
        let vol_ewma = target.vol.ewma_vol_bps();

        let mut non_finite_count = 0u64;
        let mut sanitize_counted = |v: f64| -> f64 {
            if v.is_finite() {
                v
            } else {
                non_finite_count += 1;
                0.0
            }
        };

        // Cross-venue leader features & aggregates.
        let mut leader_features = Vec::with_capacity(self.leader_order.len());
        let mut consensus_num = 0.0_f64;
        let mut consensus_den = 0.0_f64;
        let mut leader_spread_sum = 0.0_f64;
        let mut fresh_leader_spread_cnt = 0usize;
        let mut stale_leader_fills = 0u64;
        let mut missing_hist_fills = 0u64;

        for &leader_venue in &self.leader_order {
            let l_idx = leader_venue.as_u8() as usize;
            let lv = &self.venues[l_idx];
            if lv.is_quote_fresh(t_u64, max_staleness_u64) {
                let basis_dm = match lv.basis.demeaned_bps(lv.mid_e8, target_mid) {
                    Some(v) => v,
                    None => {
                        missing_hist_fills += 1;
                        0.0
                    }
                };
                let ret_100 = match lv.mid_history.return_bps_over(
                    t_u64,
                    lv.mid_e8,
                    LEADER_RET_100MS_NS,
                    max_staleness_u64,
                ) {
                    Some(v) => v,
                    None => {
                        missing_hist_fills += 1;
                        0.0
                    }
                };
                let ret_500 = match lv.mid_history.return_bps_over(
                    t_u64,
                    lv.mid_e8,
                    LEADER_RET_500MS_NS,
                    max_staleness_u64,
                ) {
                    Some(v) => v,
                    None => {
                        missing_hist_fills += 1;
                        0.0
                    }
                };
                let ret_2s = match lv.mid_history.return_bps_over(
                    t_u64,
                    lv.mid_e8,
                    LEADER_RET_2S_NS,
                    max_staleness_u64,
                ) {
                    Some(v) => v,
                    None => {
                        missing_hist_fills += 1;
                        0.0
                    }
                };
                leader_features.push([
                    sanitize_counted(basis_dm),
                    sanitize_counted(ret_100),
                    sanitize_counted(ret_500),
                    sanitize_counted(ret_2s),
                ]);

                if lv.basis.is_initialized() {
                    let age_ms = t_u64.saturating_sub(lv.last_quote_ns) as f64 / 1_000_000.0;
                    let freshness_w = 0.5_f64.powf(age_ms / 1_000.0);
                    consensus_num += freshness_w * basis_dm;
                    consensus_den += freshness_w;
                }
                if lv.spread_bps.is_finite() && lv.spread_bps > 0.0 {
                    leader_spread_sum += lv.spread_bps;
                    fresh_leader_spread_cnt += 1;
                }
            } else {
                stale_leader_fills += 1;
                leader_features.push([0.0; LEADER_FEATURE_COUNT]);
            }
        }

        let leader_consensus_bps = if consensus_den > 1e-12 {
            sanitize_counted(consensus_num / consensus_den)
        } else {
            0.0
        };
        let spread_ratio_xvenue = if fresh_leader_spread_cnt > 0 {
            let mean_leader_spread = leader_spread_sum / (fresh_leader_spread_cnt as f64);
            if mean_leader_spread > 1e-6 && target_spread_bps.is_finite() {
                (target_spread_bps / mean_leader_spread).clamp(0.0, 100.0)
            } else {
                1.0
            }
        } else {
            1.0
        };
        let leader_tfi_1s = self.leader_tfi.value_at(t_u64);

        let funding_rate_bps = target
            .mark_funding
            .funding_rate_bps(t_u64, self.mark_funding_max_age_ns);
        let mark_vs_mid_bps = target.mark_funding.mark_vs_mid_bps(
            target_mid,
            t_u64,
            self.mark_funding_max_age_ns,
        );
        let fv_now_ns = self.fv_mono_ns_readonly(t_ns);
        let fv_diag = self.fv.diagnostics(fv_now_ns);
        let fv_dispersion_bps = fv_diag.dispersion_bps.filter(|v| v.is_finite());
        let fv_excess_wire_lag_ms = fv_diag
            .excess_wire_lag_ns
            .map(|ns| (ns as f64) / 1_000_000.0)
            .filter(|v| v.is_finite());
        let fv_move_lag_var_bps2 = fv_diag.move_lag_var_bps2.filter(|v| v.is_finite());
        let fv_trade_through_active = fv_diag
            .dispersion_bps
            .map(|_| if fv_diag.trade_through_active { 1.0 } else { 0.0 });

        let optional_features = [
            funding_rate_bps,
            mark_vs_mid_bps,
            fv_dispersion_bps,
            fv_excess_wire_lag_ms,
            fv_move_lag_var_bps2,
            fv_trade_through_active,
        ];
        let missing_opt_count = optional_features.iter().filter(|v| v.is_none()).count() as u64;

        let base_features = [
            sanitize_counted(obi_l1),
            sanitize_counted(obi_l5),
            sanitize_counted(microprice_skew_bps),
            sanitize_counted(target_spread_bps),
            sanitize_counted(tfi_vals[0]),
            sanitize_counted(tfi_vals[1]),
            sanitize_counted(tfi_vals[2]),
            sanitize_counted(quote_imb_1s),
            sanitize_counted(trade_lead_200ms),
            sanitize_counted(vol_ewma),
            leader_consensus_bps,
            sanitize_counted(spread_ratio_xvenue),
            sanitize_counted(leader_tfi_1s),
        ];
        debug_assert_eq!(BASE_FEATURE_NAMES[SPREAD_BPS_FEATURE_IDX], "spread_bps");

        self.diagnostics.non_finite_feature_fallbacks += non_finite_count;
        self.diagnostics.stale_leader_feature_fills += stale_leader_fills;
        self.diagnostics.missing_history_return_fills += missing_hist_fills;
        self.diagnostics.missing_optional_feature_fills += missing_opt_count;

        let h_count = self.horizons_ns.len();
        self.samples.push(RawSample {
            ts_ns: t_ns,
            target_mid_e8: target_mid,
            base_features,
            optional_features,
            leader_features,
            targets: vec![ForwardTarget::Pending; h_count],
        });
        self.diagnostics.total_samples_captured += 1;
    }

    /// Resolves pending samples with `due_ts < quote_ts_ns` using the target quote
    /// `(prev_quote_ts_ns, prev_mid_e8)` in force immediately before `quote_ts_ns`.
    /// Samples whose in-force quote at `due_ts` is older than `max_staleness_ns` are marked
    /// `ForwardTarget::Stale` strictly for that horizon `h_idx` so sparse/gap venues never turn
    /// a short horizon into a multi-minute move AND never poison other valid horizons.
    fn resolve_forward_targets_before(
        &mut self,
        quote_ts_ns: i64,
        prev_quote_ts_ns: i64,
        prev_mid_e8: i64,
    ) {
        let n = self.samples.len();
        for (h_idx, &h_ns) in self.horizons_ns.iter().enumerate() {
            let mut head = self.pending_head[h_idx];
            while head < n {
                let sample = &mut self.samples[head];
                let due_ts = sample.ts_ns.saturating_add(h_ns);
                if due_ts >= quote_ts_ns {
                    break;
                }
                let age_ns = due_ts.saturating_sub(prev_quote_ts_ns);
                if prev_mid_e8 <= 0 || age_ns > self.max_staleness_ns {
                    sample.targets[h_idx] = ForwardTarget::Stale;
                } else {
                    let base_mid = sample.target_mid_e8 as f64;
                    let ret = (((prev_mid_e8 as f64) - base_mid) / base_mid) * BPS_SCALE;
                    if ret.is_finite() {
                        sample.targets[h_idx] = ForwardTarget::Resolved {
                            return_bps: ret,
                            resolve_ts_ns: due_ts,
                        };
                    } else {
                        sample.targets[h_idx] = ForwardTarget::Stale;
                    }
                }
                head += 1;
            }
            self.pending_head[h_idx] = head;
        }
    }

    /// Resolves pending samples with `due_ts == quote_ts_ns` using the newly applied target quote.
    fn resolve_forward_targets_exact(&mut self, quote_ts_ns: i64, quote_mid_e8: i64) {
        if quote_mid_e8 <= 0 {
            return;
        }
        let n = self.samples.len();
        for (h_idx, &h_ns) in self.horizons_ns.iter().enumerate() {
            let mut head = self.pending_head[h_idx];
            while head < n {
                let sample = &mut self.samples[head];
                let due_ts = sample.ts_ns.saturating_add(h_ns);
                if due_ts > quote_ts_ns {
                    break;
                }
                if due_ts == quote_ts_ns {
                    let base_mid = sample.target_mid_e8 as f64;
                    let ret = (((quote_mid_e8 as f64) - base_mid) / base_mid) * BPS_SCALE;
                    if ret.is_finite() {
                        sample.targets[h_idx] = ForwardTarget::Resolved {
                            return_bps: ret,
                            resolve_ts_ns: quote_ts_ns,
                        };
                    } else {
                        sample.targets[h_idx] = ForwardTarget::Stale;
                    }
                } else {
                    // `due_ts < quote_ts_ns` without a prior valid target quote in force.
                    sample.targets[h_idx] = ForwardTarget::Stale;
                }
                head += 1;
            }
            self.pending_head[h_idx] = head;
        }
    }

    /// Evaluates all candidate weak signals and orthogonal stacked ensembles across all horizons.
    ///
    /// Fails loudly on insufficient matured data, excessive short span vs embargo, or zero active
    /// features rather than emitting synthetic zeros.
    pub fn finalize(self) -> Result<SignalMineReport, SignalMinerError> {
        let mut diagnostics = self.diagnostics;
        let max_horizon_ms = *self
            .config
            .horizons_ms
            .last()
            .ok_or(SignalMinerError::EmptyHorizons)?;
        let embargo_ms = self.config.effective_embargo_ms();
        let embargo_ns =
            ms_to_ns_checked(embargo_ms).ok_or(SignalMinerError::DurationOverflow {
                field: "embargo_ms",
                value_ms: embargo_ms,
            })?;

        // 1. Account for per-horizon stale and tail drops independently so a stale or tail target
        //    at one horizon (e.g. 30s during a quiet stretch) NEVER drops valid samples at shorter
        //    horizons (e.g. 100ms, 500ms, 1s).
        let h_count = self.config.horizons_ms.len();
        let mut dropped_stale_per_horizon = vec![0u64; h_count];
        let mut dropped_tail_per_horizon = vec![0u64; h_count];
        let mut dropped_stale_target_any = 0usize;
        let mut dropped_tail_any = 0usize;
        let mut any_matured: Vec<&RawSample> = Vec::with_capacity(self.samples.len());

        for s in &self.samples {
            let mut has_resolved = false;
            let mut has_stale = false;
            let mut has_pending = false;
            for (h_idx, target) in s.targets.iter().enumerate() {
                match target {
                    ForwardTarget::Resolved { .. } => has_resolved = true,
                    ForwardTarget::Stale => {
                        has_stale = true;
                        dropped_stale_per_horizon[h_idx] += 1;
                    }
                    ForwardTarget::Pending => {
                        has_pending = true;
                        dropped_tail_per_horizon[h_idx] += 1;
                    }
                }
            }
            if has_stale {
                dropped_stale_target_any += 1;
            }
            if has_pending {
                dropped_tail_any += 1;
            }
            if has_resolved {
                any_matured.push(s);
            }
        }
        diagnostics.dropped_stale_target_samples = dropped_stale_target_any;
        diagnostics.dropped_tail_samples = dropped_tail_any;

        if any_matured.is_empty() {
            return Err(SignalMinerError::NoMaturedSamples {
                total_samples: self.samples.len(),
                max_horizon_ms,
            });
        }

        // 2. Deterministic chronological Train / Val / Test split cutoffs with strict embargo gap
        //    >= max horizon. Every horizon uses these exact chronological cutoffs and enforces
        //    strict per-horizon target resolution embargo (`resolve_ts_ns < next_split_start_cut`).
        let first_ts = any_matured[0].ts_ns;
        let last_ts = any_matured[any_matured.len() - 1].ts_ns;
        let span_ns = last_ts.saturating_sub(first_ts);
        let two_embargo_ns = embargo_ns.saturating_mul(2);
        if span_ns <= two_embargo_ns {
            return Err(SignalMinerError::RecordingTooShort {
                span_ms: span_ns / NS_PER_MS,
                required_embargo_ms: embargo_ms.saturating_mul(2),
            });
        }

        let usable_span_ns = span_ns - two_embargo_ns;
        let train_end_cut_ns =
            first_ts.saturating_add(((usable_span_ns as f64) * self.config.train_frac) as i64);
        let val_start_cut_ns = train_end_cut_ns.saturating_add(embargo_ns);
        let val_end_cut_ns = val_start_cut_ns
            .saturating_add(((usable_span_ns as f64) * self.config.val_frac) as i64);
        let test_start_cut_ns = val_end_cut_ns.saturating_add(embargo_ns);

        let mut base_train: Vec<&RawSample> = Vec::new();
        let mut base_val: Vec<&RawSample> = Vec::new();
        let mut base_test: Vec<&RawSample> = Vec::new();
        let mut dropped_embargo = 0usize;

        for &s in &any_matured {
            if s.ts_ns <= train_end_cut_ns
                && s.targets.iter().any(|t| {
                    matches!(t, ForwardTarget::Resolved { resolve_ts_ns, .. } if *resolve_ts_ns < val_start_cut_ns)
                })
            {
                base_train.push(s);
            } else if s.ts_ns >= val_start_cut_ns
                && s.ts_ns <= val_end_cut_ns
                && s.targets.iter().any(|t| {
                    matches!(t, ForwardTarget::Resolved { resolve_ts_ns, .. } if *resolve_ts_ns < test_start_cut_ns)
                })
            {
                base_val.push(s);
            } else if s.ts_ns >= test_start_cut_ns {
                base_test.push(s);
            } else {
                dropped_embargo += 1;
            }
        }
        diagnostics.dropped_embargo_samples = dropped_embargo;

        if base_train.len() < self.config.min_split_samples {
            return Err(SignalMinerError::InsufficientSplitSamples {
                split: "train",
                got: base_train.len(),
                required: self.config.min_split_samples,
            });
        }
        if base_val.len() < self.config.min_split_samples {
            return Err(SignalMinerError::InsufficientSplitSamples {
                split: "validation",
                got: base_val.len(),
                required: self.config.min_split_samples,
            });
        }
        if base_test.len() < self.config.min_split_samples {
            return Err(SignalMinerError::InsufficientSplitSamples {
                split: "test",
                got: base_test.len(),
                required: self.config.min_split_samples,
            });
        }

        let splits = SplitSummary {
            train_samples: base_train.len(),
            val_samples: base_val.len(),
            test_samples: base_test.len(),
            train_start_ns: base_train[0].ts_ns,
            train_end_ns: base_train[base_train.len() - 1].ts_ns,
            val_start_ns: base_val[0].ts_ns,
            val_end_ns: base_val[base_val.len() - 1].ts_ns,
            test_start_ns: base_test[0].ts_ns,
            test_end_ns: base_test[base_test.len() - 1].ts_ns,
            span_ms: span_ns / NS_PER_MS,
        };

        // 3. Build deterministic feature schema (10 target + 3 aggregate + 4 per sorted leader).
        let mut sorted_leaders: Vec<(VenueId, usize)> = self
            .leader_order
            .iter()
            .enumerate()
            .map(|(slot, &venue)| (venue, slot))
            .collect();
        sorted_leaders.sort_by_key(|&(v, _)| v);

        let observed_leaders: Vec<VenueId> = sorted_leaders.iter().map(|&(v, _)| v).collect();

        let mut feature_names: Vec<String> = Vec::with_capacity(
            FIXED_FEATURE_COUNT + sorted_leaders.len() * LEADER_FEATURE_COUNT,
        );
        let mut feature_categories: Vec<SignalCategory> = Vec::with_capacity(
            FIXED_FEATURE_COUNT + sorted_leaders.len() * LEADER_FEATURE_COUNT,
        );

        for i in 0..BASE_FEATURE_COUNT {
            feature_names.push(BASE_FEATURE_NAMES[i].to_string());
            feature_categories.push(BASE_FEATURE_CATEGORIES[i]);
        }
        for i in 0..OPTIONAL_FEATURE_COUNT {
            feature_names.push(OPTIONAL_FEATURE_NAMES[i].to_string());
            feature_categories.push(OPTIONAL_FEATURE_CATEGORIES[i]);
        }
        for &(leader_venue, _) in &sorted_leaders {
            let slug = leader_venue.as_str().replace('-', "_");
            feature_names.push(format!("basis_demeaned_{slug}"));
            feature_categories.push(SignalCategory::CrossVenueLeader);
            feature_names.push(format!("ret_{slug}_100ms"));
            feature_categories.push(SignalCategory::CrossVenueLeader);
            feature_names.push(format!("ret_{slug}_500ms"));
            feature_categories.push(SignalCategory::CrossVenueLeader);
            feature_names.push(format!("ret_{slug}_2s"));
            feature_categories.push(SignalCategory::CrossVenueLeader);
        }

        let num_features = feature_names.len();

        // 4. Base Train-only standardization (strictly guarding zero-variance / NaN / Inf) for
        //    report-level signal metadata, redundancy diagnostics, and fast-path reuse whenever a
        //    horizon retains the full base split rows.
        let base_std = standardize_splits(
            &base_train,
            &base_val,
            &base_test,
            &sorted_leaders,
            num_features,
        );

        let mut signals_meta: Vec<SignalMetadata> = Vec::with_capacity(num_features);
        for f_idx in 0..num_features {
            let ac1 = lag1_autocorr(&base_std.z_test[f_idx]);
            let turn = factor_turnover(&base_std.z_test[f_idx]);
            signals_meta.push(SignalMetadata {
                name: feature_names[f_idx].clone(),
                category: feature_categories[f_idx],
                train_mean: base_std.train_means[f_idx],
                train_std: base_std.train_stds[f_idx],
                constant_in_train: base_std.constant_in_train[f_idx],
                autocorr_lag1: ac1,
                turnover: turn,
            });
        }

        if base_std.active_indices.is_empty() {
            return Err(SignalMinerError::NoActiveFeatures);
        }

        // Precompute base active Train Gram matrix `(1/n_train) * Z_train^T Z_train` for fast-path reuse.
        let base_p_active = base_std.active_indices.len();
        let base_train_gram = compute_gram_matrix(
            &base_std.z_train,
            &base_std.active_indices,
            base_train.len(),
        );

        // Pairwise Train correlations among active features for redundancy diagnostics.
        let mut corr_pairs: Vec<CorrelationPair> = Vec::new();
        for a in 0..base_p_active {
            for b in (a + 1)..base_p_active {
                let fa = base_std.active_indices[a];
                let fb = base_std.active_indices[b];
                let c = pearson_corr(&base_std.z_train[fa], &base_std.z_train[fb]);
                corr_pairs.push(CorrelationPair {
                    feature_a: feature_names[fa].clone(),
                    feature_b: feature_names[fb].clone(),
                    train_corr: c,
                });
            }
        }
        corr_pairs.sort_by(|x, y| {
            y.train_corr
                .abs()
                .total_cmp(&x.train_corr.abs())
                .then_with(|| x.feature_a.cmp(&y.feature_a))
                .then_with(|| x.feature_b.cmp(&y.feature_b))
        });
        corr_pairs.truncate(MAX_REPORTED_CORR_PAIRS);

        // Target venue fee schedule (with optional explicit overrides).
        let default_fees = self.config.target_venue.default_retail_fees();
        let maker_fee_bps = self.config.maker_fee_bps.unwrap_or(default_fees.maker_bps);
        let taker_fee_bps = self.config.taker_fee_bps.unwrap_or(default_fees.taker_bps);

        // 5. Independent per-horizon standalone evaluation + Ridge & Greedy orthogonal stacking.
        let mut horizon_reports: Vec<HorizonReport> =
            Vec::with_capacity(self.config.horizons_ms.len());
        let mut excluded_horizons: Vec<ExcludedHorizon> = Vec::new();

        for (h_idx, &horizon_ms) in self.config.horizons_ms.iter().enumerate() {
            // Select strictly the samples where this horizon resolved cleanly, respecting the
            // shared chronological split boundaries and per-horizon target resolution embargo.
            let mut train_h_rows: Vec<&RawSample> = Vec::with_capacity(base_train.len());
            let mut y_train: Vec<f64> = Vec::with_capacity(base_train.len());
            let mut val_h_rows: Vec<&RawSample> = Vec::with_capacity(base_val.len());
            let mut y_val: Vec<f64> = Vec::with_capacity(base_val.len());
            let mut test_h_rows: Vec<&RawSample> = Vec::with_capacity(base_test.len());
            let mut y_test: Vec<f64> = Vec::with_capacity(base_test.len());
            let mut dropped_embargo_h = 0u64;

            for s in &self.samples {
                if let ForwardTarget::Resolved {
                    return_bps,
                    resolve_ts_ns,
                } = s.targets[h_idx]
                {
                    if s.ts_ns <= train_end_cut_ns && resolve_ts_ns < val_start_cut_ns {
                        train_h_rows.push(s);
                        y_train.push(return_bps);
                    } else if s.ts_ns >= val_start_cut_ns
                        && s.ts_ns <= val_end_cut_ns
                        && resolve_ts_ns < test_start_cut_ns
                    {
                        val_h_rows.push(s);
                        y_val.push(return_bps);
                    } else if s.ts_ns >= test_start_cut_ns {
                        test_h_rows.push(s);
                        y_test.push(return_bps);
                    } else {
                        dropped_embargo_h += 1;
                    }
                }
            }

            let dropped_stale_h = dropped_stale_per_horizon[h_idx];
            let dropped_tail_h = dropped_tail_per_horizon[h_idx];
            let valid_samples_h = train_h_rows.len() + val_h_rows.len() + test_h_rows.len();

            // M1: Enforce n >= max(min_split_samples, 10 * ceil(h / sample_ms)) per split
            // so overlapping-return Newey-West lag count never approaches n and inflates t-stats.
            let overlap_steps =
                usize::try_from(horizon_ms.div_ceil(self.config.sample_ms)).unwrap_or(usize::MAX);
            let required_for_h = self
                .config
                .min_split_samples
                .max(MIN_NON_OVERLAPPING_FACTOR.saturating_mul(overlap_steps));
            let (min_split_name, min_split_got) = [
                ("train", train_h_rows.len()),
                ("validation", val_h_rows.len()),
                ("test", test_h_rows.len()),
            ]
            .into_iter()
            .min_by_key(|&(_, count)| count)
            .expect("non-empty split list");
            if min_split_got < required_for_h {
                excluded_horizons.push(ExcludedHorizon {
                    horizon_ms,
                    split: min_split_name.to_string(),
                    got: min_split_got,
                    required: required_for_h,
                    valid_samples: valid_samples_h,
                    dropped_stale_samples: dropped_stale_h,
                    dropped_tail_samples: dropped_tail_h,
                    dropped_embargo_samples: dropped_embargo_h,
                    reason: format!(
                        "overlapping horizon {}ms at {}ms cadence requires >= {} samples/split ({} * ceil({}/{})); got train={}, val={}, test={} (stale_dropped={})",
                        horizon_ms,
                        self.config.sample_ms,
                        required_for_h,
                        MIN_NON_OVERLAPPING_FACTOR,
                        horizon_ms,
                        self.config.sample_ms,
                        train_h_rows.len(),
                        val_h_rows.len(),
                        test_h_rows.len(),
                        dropped_stale_h,
                    ),
                });
                continue;
            }

            // Reuse base Train standardization & Gram matrix whenever this horizon keeps the exact
            // union Train rows (standardization stats and the Train Gram matrix depend ONLY on
            // Train rows, avoiding redundant O(p^2 * n_train) work on dense venues where only the
            // Test tail differs across horizons). Val and Test matrices are reused when their row
            // sets also match the union baseline, or standardized on the fly using the Train stats.
            let same_train_as_base = train_h_rows.len() == base_train.len();
            let same_val_as_base = same_train_as_base && val_h_rows.len() == base_val.len();
            let same_test_as_base = same_train_as_base && test_h_rows.len() == base_test.len();
            if same_train_as_base {
                debug_assert!(
                    train_h_rows
                        .iter()
                        .zip(base_train.iter())
                        .all(|(&a, &b)| std::ptr::eq(a, b)),
                    "horizon train rows must match base_train pointer-for-pointer when lengths agree"
                );
            }
            if same_val_as_base {
                debug_assert!(
                    val_h_rows
                        .iter()
                        .zip(base_val.iter())
                        .all(|(&a, &b)| std::ptr::eq(a, b)),
                    "horizon val rows must match base_val pointer-for-pointer when lengths agree"
                );
            }
            if same_test_as_base {
                debug_assert!(
                    test_h_rows
                        .iter()
                        .zip(base_test.iter())
                        .all(|(&a, &b)| std::ptr::eq(a, b)),
                    "horizon test rows must match base_test pointer-for-pointer when lengths agree"
                );
            }

            let owned_std;
            let owned_gram;
            let owned_z_val;
            let owned_z_test;
            let view = if same_train_as_base {
                let z_val_ref: &[Vec<f64>] = if same_val_as_base {
                    &base_std.z_val
                } else {
                    owned_z_val = standardize_rows_with_stats(
                        &val_h_rows,
                        &sorted_leaders,
                        num_features,
                        &base_std.train_means,
                        &base_std.train_stds,
                        &base_std.constant_in_train,
                    )
                    .0;
                    &owned_z_val
                };
                let (z_test_ref, test_spread): (&[Vec<f64>], f64) = if same_test_as_base {
                    (&base_std.z_test, base_std.test_mean_spread_bps)
                } else {
                    let (zt, spread) = standardize_rows_with_stats(
                        &test_h_rows,
                        &sorted_leaders,
                        num_features,
                        &base_std.train_means,
                        &base_std.train_stds,
                        &base_std.constant_in_train,
                    );
                    owned_z_test = zt;
                    (&owned_z_test, spread)
                };
                HorizonSplitView {
                    z_train: &base_std.z_train,
                    z_val: z_val_ref,
                    z_test: z_test_ref,
                    train_means: &base_std.train_means,
                    train_stds: &base_std.train_stds,
                    constant_in_train: &base_std.constant_in_train,
                    active_indices: &base_std.active_indices,
                    test_mean_spread_bps: test_spread,
                    train_gram: &base_train_gram,
                }
            } else {
                owned_std = standardize_splits(
                    &train_h_rows,
                    &val_h_rows,
                    &test_h_rows,
                    &sorted_leaders,
                    num_features,
                );
                if owned_std.active_indices.is_empty() {
                    excluded_horizons.push(ExcludedHorizon {
                        horizon_ms,
                        split: "train".to_string(),
                        got: train_h_rows.len(),
                        required: 0,
                        valid_samples: valid_samples_h,
                        dropped_stale_samples: dropped_stale_h,
                        dropped_tail_samples: dropped_tail_h,
                        dropped_embargo_samples: dropped_embargo_h,
                        reason: format!(
                            "no active non-constant features in train split for {}ms horizon (train={}, stale_dropped={})",
                            horizon_ms,
                            train_h_rows.len(),
                            dropped_stale_h,
                        ),
                    });
                    continue;
                }
                owned_gram = compute_gram_matrix(
                    &owned_std.z_train,
                    &owned_std.active_indices,
                    train_h_rows.len(),
                );
                HorizonSplitView {
                    z_train: &owned_std.z_train,
                    z_val: &owned_std.z_val,
                    z_test: &owned_std.z_test,
                    train_means: &owned_std.train_means,
                    train_stds: &owned_std.train_stds,
                    constant_in_train: &owned_std.constant_in_train,
                    active_indices: &owned_std.active_indices,
                    test_mean_spread_bps: owned_std.test_mean_spread_bps,
                    train_gram: &owned_gram,
                }
            };

            let z_train = view.z_train;
            let z_val = view.z_val;
            let z_test = view.z_test;
            let active_indices = view.active_indices;
            let p_active = active_indices.len();
            let n_train = train_h_rows.len();
            let test_mean_spread_bps = view.test_mean_spread_bps;
            let train_gram = view.train_gram;

            let nw_lags_train =
                newey_west_lag_count(horizon_ms, self.config.sample_ms, y_train.len());
            let nw_lags_val = newey_west_lag_count(horizon_ms, self.config.sample_ms, y_val.len());
            let nw_lags_test =
                newey_west_lag_count(horizon_ms, self.config.sample_ms, y_test.len());
            let (_, target_test_std_bps) = mean_and_std(&y_test);

            // 5a. Standalone evaluation for every signal.
            let mut leaderboard: Vec<SignalHorizonStats> = Vec::with_capacity(num_features);
            for f_idx in 0..num_features {
                let meta = &signals_meta[f_idx];
                let constant_in_train_h = view.constant_in_train[f_idx];
                let (train_m, val_m, test_m) = if constant_in_train_h {
                    (
                        zero_split_metrics(y_train.len()),
                        zero_split_metrics(y_val.len()),
                        zero_split_metrics(y_test.len()),
                    )
                } else {
                    (
                        compute_split_metrics(&z_train[f_idx], &y_train, nw_lags_train),
                        compute_split_metrics(&z_val[f_idx], &y_val, nw_lags_val),
                        compute_split_metrics(&z_test[f_idx], &y_test, nw_lags_test),
                    )
                };
                let (ac1_h, turn_h) = if same_test_as_base {
                    (meta.autocorr_lag1, meta.turnover)
                } else {
                    (
                        lag1_autocorr(&z_test[f_idx]),
                        factor_turnover(&z_test[f_idx]),
                    )
                };

                leaderboard.push(SignalHorizonStats {
                    name: meta.name.clone(),
                    category: meta.category,
                    constant_in_train: constant_in_train_h,
                    train: train_m,
                    val: val_m,
                    test: test_m,
                    autocorr_lag1: ac1_h,
                    turnover: turn_h,
                });
            }

            // Sort leaderboard by |Val IC| descending for clean zero-lookahead presentation.
            leaderboard.sort_by(|a, b| {
                b.val
                    .pearson_ic
                    .abs()
                    .total_cmp(&a.val.pearson_ic.abs())
                    .then_with(|| a.name.cmp(&b.name))
            });

            // 5b. Best Single Signal Baseline: chosen strictly on Validation using Train-fitted
            //     1-feature linear predictor minimizing Validation MSE (prevents tiny-beta noise
            //     features from winning on scale-invariant correlation alone), evaluated once on Test.
            let y_train_mean = mean_only(&y_train);
            let mut best_single: Option<(f64, SingleSignalBaseline)> = None;

            for &f_idx in active_indices {
                let beta = univariate_slope_centered(&z_train[f_idx], &y_train, y_train_mean);
                let pred_val: Vec<f64> = z_val[f_idx]
                    .iter()
                    .map(|&z| y_train_mean + beta * z)
                    .collect();
                let val_mse = mse_slice(&pred_val, &y_val);
                // H3: Directional metrics (hit rate, edge) strictly use the zero-intercept signal
                // `beta * z` so training-period drift `y_train_mean` never leaks into sign(pred).
                let sig_val: Vec<f64> = z_val[f_idx].iter().map(|&z| beta * z).collect();
                let val_m = compute_split_metrics(&sig_val, &y_val, nw_lags_val);

                let is_better = match &best_single {
                    None => true,
                    Some((cur_mse, cur)) => {
                        val_mse < cur_mse - 1e-12
                            || ((val_mse - cur_mse).abs() <= 1e-12
                                && val_m.pearson_ic > cur.val.pearson_ic)
                    }
                };
                if is_better {
                    let sig_train: Vec<f64> = z_train[f_idx].iter().map(|&z| beta * z).collect();
                    let sig_test: Vec<f64> = z_test[f_idx].iter().map(|&z| beta * z).collect();
                    let train_m = compute_split_metrics(&sig_train, &y_train, nw_lags_train);
                    let test_m = compute_split_metrics(&sig_test, &y_test, nw_lags_test);
                    let test_edge = compute_edge(
                        &sig_test,
                        &y_test,
                        nw_lags_test,
                        test_mean_spread_bps,
                        maker_fee_bps,
                        taker_fee_bps,
                        self.config.ledger_trials,
                    );

                    best_single = Some((
                        val_mse,
                        SingleSignalBaseline {
                            name: feature_names[f_idx].clone(),
                            train_beta: beta,
                            train_intercept: y_train_mean,
                            train: train_m,
                            val: val_m,
                            test: test_m,
                            test_edge,
                        },
                    ));
                }
            }
            let (_, best_single_signal) = best_single.ok_or(SignalMinerError::NoActiveFeatures)?;

            // Precompute `(1/n_train) * Z_train^T (y_train - mean_y)` for active features.
            let train_rhs =
                compute_rhs_vector(z_train, active_indices, &y_train, y_train_mean, n_train);

            // 5c. Ridge-regularized multivariate linear combiner (lambda tuned strictly on Val).
            let all_subset: Vec<usize> = (0..p_active).collect();
            let (ridge_lambda, ridge_weights_sub) = select_ridge_on_val(
                train_gram,
                &train_rhs,
                p_active,
                &all_subset,
                active_indices,
                z_val,
                &y_val,
                y_train_mean,
                &self.config.ridge_lambdas,
            );
            let ridge = build_ensemble_result(
                EnsembleKind::Ridge,
                ridge_lambda,
                y_train_mean,
                &all_subset,
                &ridge_weights_sub,
                active_indices,
                &feature_names,
                z_train,
                z_val,
                z_test,
                &y_train,
                &y_val,
                &y_test,
                nw_lags_train,
                nw_lags_val,
                nw_lags_test,
                test_mean_spread_bps,
                maker_fee_bps,
                taker_fee_bps,
                self.config.ledger_trials,
                best_single_signal.test.pearson_ic,
            );

            // 5d. Greedy forward orthogonal selection (strictly guided by Validation IC lift).
            let greedy = run_greedy_orthogonal(
                train_gram,
                &train_rhs,
                p_active,
                active_indices,
                &feature_names,
                z_train,
                z_val,
                z_test,
                &y_train,
                &y_val,
                &y_test,
                y_train_mean,
                nw_lags_train,
                nw_lags_val,
                nw_lags_test,
                test_mean_spread_bps,
                maker_fee_bps,
                taker_fee_bps,
                best_single_signal.test.pearson_ic,
                &self.config,
            );

            // Choose primary ensemble strictly by Validation IC (zero Test leakage!).
            let (primary_kind, primary_ens) = if !greedy.steps.is_empty()
                && greedy.ensemble.val.pearson_ic > ridge.val.pearson_ic
            {
                (EnsembleKind::GreedyOrthogonal, &greedy.ensemble)
            } else {
                (EnsembleKind::Ridge, &ridge)
            };

            let train_standardization = if same_train_as_base {
                None
            } else {
                Some(
                    (0..num_features)
                        .map(|f_idx| HorizonFeatureStandardization {
                            name: feature_names[f_idx].clone(),
                            train_mean: view.train_means[f_idx],
                            train_std: view.train_stds[f_idx],
                            constant_in_train: view.constant_in_train[f_idx],
                        })
                        .collect(),
                )
            };

            horizon_reports.push(HorizonReport {
                horizon_ms,
                nw_lags: nw_lags_test,
                valid_samples: valid_samples_h,
                dropped_stale_samples: dropped_stale_h,
                dropped_tail_samples: dropped_tail_h,
                dropped_embargo_samples: dropped_embargo_h,
                train_standardization,
                target_test_std_bps,
                leaderboard,
                best_single_signal,
                primary_ensemble_kind: primary_kind,
                stacking_lift_ic: primary_ens.stacking_lift_ic,
                stacking_oos_tstat: primary_ens.stacking_oos_tstat,
                feature_weights: primary_ens.feature_weights.clone(),
                ridge,
                greedy,
            });
        }

        if horizon_reports.is_empty() {
            if let Some(first) = excluded_horizons.iter().find(|ex| ex.required > 0) {
                let split_static: &'static str = match first.split.as_str() {
                    "train" => "train",
                    "validation" => "validation",
                    _ => "test",
                };
                return Err(SignalMinerError::InsufficientSplitSamples {
                    split: split_static,
                    got: first.got,
                    required: first.required,
                });
            }
            return Err(SignalMinerError::NoActiveFeatures);
        }
        let evaluated_horizons_ms: Vec<u64> =
            horizon_reports.iter().map(|h| h.horizon_ms).collect();

        // 6. Build cross-horizon IC decay matrix ranked strictly by peak |Validation IC|
        //    across evaluated horizons (never by OOS Test IC).
        let mut ic_decay_matrix: Vec<SignalDecayRow> = Vec::with_capacity(num_features);
        for meta in &signals_meta {
            let mut points = Vec::with_capacity(horizon_reports.len());
            for hr in &horizon_reports {
                if let Some(st) = hr.leaderboard.iter().find(|s| s.name == meta.name) {
                    points.push(SignalDecayPoint {
                        horizon_ms: hr.horizon_ms,
                        val_ic: st.val.pearson_ic,
                        test_ic: st.test.pearson_ic,
                        test_nw_tstat: st.test.nw_tstat,
                    });
                }
            }
            ic_decay_matrix.push(SignalDecayRow {
                name: meta.name.clone(),
                points,
            });
        }
        ic_decay_matrix.sort_by(|a, b| {
            let a_max = a
                .points
                .iter()
                .map(|p| p.val_ic.abs())
                .fold(0.0_f64, f64::max);
            let b_max = b
                .points
                .iter()
                .map(|p| p.val_ic.abs())
                .fold(0.0_f64, f64::max);
            b_max.total_cmp(&a_max).then_with(|| a.name.cmp(&b.name))
        });

        // 7. Select primary horizon strictly by highest Validation NW t-stat of primary ensemble
        //    (autocorrelation-adjusted significance, zero Test leakage) and build verdict.
        let primary_hr = horizon_reports
            .iter()
            .max_by(|a, b| {
                let a_val = match a.primary_ensemble_kind {
                    EnsembleKind::Ridge => a.ridge.val.nw_tstat,
                    EnsembleKind::GreedyOrthogonal => a.greedy.ensemble.val.nw_tstat,
                };
                let b_val = match b.primary_ensemble_kind {
                    EnsembleKind::Ridge => b.ridge.val.nw_tstat,
                    EnsembleKind::GreedyOrthogonal => b.greedy.ensemble.val.nw_tstat,
                };
                a_val
                    .total_cmp(&b_val)
                    .then_with(|| b.horizon_ms.cmp(&a.horizon_ms))
            })
            .expect("at least one evaluated horizon");

        let primary_ens = match primary_hr.primary_ensemble_kind {
            EnsembleKind::Ridge => &primary_hr.ridge,
            EnsembleKind::GreedyOrthogonal => &primary_hr.greedy.ensemble,
        };
        let bs = &primary_hr.best_single_signal;

        let stacking_helps = primary_ens.stacking_lift_ic > 0.0
            && primary_ens.test.pearson_ic > 0.0
            && primary_ens.test.nw_tstat >= 1.96;
        // H3 + M2: Gate taker viability on the zero-intercept spread+fee-adjusted per-sample
        // directional PnL Newey-West t-stat (NOT an unrelated slope t-stat), and never emit
        // maker_viable from an upper bound that ignores fill probability & adverse selection.
        let taker_viable = primary_ens.test_edge.taker_net_edge_bps > 0.0
            && primary_ens.test_edge.gross_pnl_nw_tstat >= 1.96
            && primary_ens.test_edge.taker_net_nw_tstat >= 1.96;

        let dsr_stats = primary_ens.test_edge.dsr;
        let psr_prob = dsr_stats.map(|d| d.psr_prob);
        let deflated_sharpe = dsr_stats.map(|d| d.deflated_sharpe);
        let dsr_label = match dsr_stats {
            Some(d) => format!(
                "net_PSR={:.3} net_DSR={:.3} (N={}, n_eff={:.1})",
                d.psr_prob, d.deflated_sharpe, self.config.ledger_trials, d.n_eff
            ),
            None => format!("net_PSR=n/a net_DSR=n/a (N={})", self.config.ledger_trials),
        };

        let summary = format!(
            "Primary horizon={}ms | Best single '{}' OOS IC={:+.4} (t={:+.2}, mkr_ub={:+.3}bps, tkr_net={:+.3}bps) | Stacked ({}) OOS IC={:+.4} (t={:+.2}, lift={:+.4}, gross={:+.3}bps [pnl_t={:+.2}], mean_spd={:.3}bps, mkr_ub={:+.3}bps*, tkr_net={:+.3}bps [net_t={:+.2}], {}) | stacking_helps={} taker_viable={}",
            primary_hr.horizon_ms,
            bs.name,
            bs.test.pearson_ic,
            bs.test.nw_tstat,
            bs.test_edge.maker_upper_bound_bps,
            bs.test_edge.taker_net_edge_bps,
            primary_hr.primary_ensemble_kind,
            primary_ens.test.pearson_ic,
            primary_ens.test.nw_tstat,
            primary_ens.stacking_lift_ic,
            primary_ens.test_edge.gross_edge_bps,
            primary_ens.test_edge.gross_pnl_nw_tstat,
            primary_ens.test_edge.test_mean_spread_bps,
            primary_ens.test_edge.maker_upper_bound_bps,
            primary_ens.test_edge.taker_net_edge_bps,
            primary_ens.test_edge.taker_net_nw_tstat,
            dsr_label,
            stacking_helps,
            taker_viable,
        );

        let verdict = MiningVerdict {
            primary_horizon_ms: primary_hr.horizon_ms,
            best_single_signal: bs.name.clone(),
            best_single_oos_ic: bs.test.pearson_ic,
            best_single_maker_upper_bound_bps: bs.test_edge.maker_upper_bound_bps,
            best_single_taker_edge_bps: bs.test_edge.taker_net_edge_bps,
            stacked_kind: primary_hr.primary_ensemble_kind,
            stacked_oos_ic: primary_ens.test.pearson_ic,
            stacked_oos_tstat: primary_ens.test.nw_tstat,
            stacked_gross_edge_bps: primary_ens.test_edge.gross_edge_bps,
            stacked_gross_pnl_nw_tstat: primary_ens.test_edge.gross_pnl_nw_tstat,
            test_mean_spread_bps: primary_ens.test_edge.test_mean_spread_bps,
            stacked_maker_upper_bound_bps: primary_ens.test_edge.maker_upper_bound_bps,
            stacked_taker_edge_bps: primary_ens.test_edge.taker_net_edge_bps,
            stacked_taker_net_nw_tstat: primary_ens.test_edge.taker_net_nw_tstat,
            stacking_lift_ic: primary_ens.stacking_lift_ic,
            stacking_helps,
            taker_viable,
            ledger_trials: self.config.ledger_trials,
            psr_prob,
            deflated_sharpe,
            summary,
        };

        Ok(SignalMineReport {
            target_venue: self.config.target_venue,
            symbol: self.config.symbol,
            symbol_name: None,
            maker_fee_bps,
            taker_fee_bps,
            sample_ms: self.config.sample_ms,
            horizons_ms: evaluated_horizons_ms,
            excluded_horizons,
            embargo_ms,
            ledger_trials: self.config.ledger_trials,
            feature_config: Some(feature_config_from_miner(&self.config)),
            observed_leaders,
            diagnostics,
            splits,
            signals: signals_meta,
            horizons: horizon_reports,
            ic_decay_matrix,
            top_correlated_pairs: corr_pairs,
            verdict,
        })
    }
}

// ============================================================================
// Pure-Rust Statistical, Linear Algebra & Stacking Helpers
// ============================================================================

#[inline]
fn ms_to_ns_checked(ms: u64) -> Option<i64> {
    i64::try_from(ms).ok()?.checked_mul(NS_PER_MS)
}

#[inline]
fn sanitize_finite(v: f64) -> f64 {
    if v.is_finite() { v } else { 0.0 }
}

struct StandardizedSplits {
    z_train: Vec<Vec<f64>>,
    z_val: Vec<Vec<f64>>,
    z_test: Vec<Vec<f64>>,
    train_means: Vec<f64>,
    train_stds: Vec<f64>,
    constant_in_train: Vec<bool>,
    active_indices: Vec<usize>,
    test_mean_spread_bps: f64,
}

struct HorizonSplitView<'a> {
    z_train: &'a [Vec<f64>],
    z_val: &'a [Vec<f64>],
    z_test: &'a [Vec<f64>],
    train_means: &'a [f64],
    train_stds: &'a [f64],
    constant_in_train: &'a [bool],
    active_indices: &'a [usize],
    test_mean_spread_bps: f64,
    train_gram: &'a [f64],
}

fn standardize_rows_with_stats(
    rows: &[&RawSample],
    sorted_leaders: &[(VenueId, usize)],
    num_features: usize,
    train_means: &[f64],
    train_stds: &[f64],
    constant_in_train: &[bool],
) -> (Vec<Vec<f64>>, f64) {
    let raw = extract_feature_columns(rows, sorted_leaders, num_features);
    let mean_spread_bps = mean_only_opt(&raw[SPREAD_BPS_FEATURE_IDX]).max(0.0);
    let mut z_cols = Vec::with_capacity(num_features);
    for f_idx in 0..num_features {
        if constant_in_train[f_idx] {
            z_cols.push(vec![0.0; rows.len()]);
        } else {
            z_cols.push(standardize_opt_slice(
                &raw[f_idx],
                train_means[f_idx],
                train_stds[f_idx],
            ));
        }
    }
    (z_cols, mean_spread_bps)
}

fn standardize_splits(
    train_rows: &[&RawSample],
    val_rows: &[&RawSample],
    test_rows: &[&RawSample],
    sorted_leaders: &[(VenueId, usize)],
    num_features: usize,
) -> StandardizedSplits {
    let raw_train = extract_feature_columns(train_rows, sorted_leaders, num_features);
    let raw_val = extract_feature_columns(val_rows, sorted_leaders, num_features);
    let raw_test = extract_feature_columns(test_rows, sorted_leaders, num_features);
    let test_mean_spread_bps = mean_only_opt(&raw_test[SPREAD_BPS_FEATURE_IDX]).max(0.0);

    let mut z_train = Vec::with_capacity(num_features);
    let mut z_val = Vec::with_capacity(num_features);
    let mut z_test = Vec::with_capacity(num_features);
    let mut train_means = Vec::with_capacity(num_features);
    let mut train_stds = Vec::with_capacity(num_features);
    let mut constant_in_train = Vec::with_capacity(num_features);
    let mut active_indices = Vec::new();

    for f_idx in 0..num_features {
        let (mean, std, present) = mean_and_std_opt(&raw_train[f_idx]);
        let constant = present < 2 || !mean.is_finite() || !std.is_finite() || std <= 1e-12;
        let (zt, zv, zte) = if constant {
            (
                vec![0.0; train_rows.len()],
                vec![0.0; val_rows.len()],
                vec![0.0; test_rows.len()],
            )
        } else {
            active_indices.push(f_idx);
            (
                standardize_opt_slice(&raw_train[f_idx], mean, std),
                standardize_opt_slice(&raw_val[f_idx], mean, std),
                standardize_opt_slice(&raw_test[f_idx], mean, std),
            )
        };
        train_means.push(if !constant && mean.is_finite() { mean } else { 0.0 });
        train_stds.push(if constant { 0.0 } else { std });
        constant_in_train.push(constant);
        z_train.push(zt);
        z_val.push(zv);
        z_test.push(zte);
    }

    StandardizedSplits {
        z_train,
        z_val,
        z_test,
        train_means,
        train_stds,
        constant_in_train,
        active_indices,
        test_mean_spread_bps,
    }
}

fn extract_feature_columns(
    rows: &[&RawSample],
    sorted_leaders: &[(VenueId, usize)],
    num_features: usize,
) -> Vec<Vec<Option<f64>>> {
    let n = rows.len();
    let mut cols: Vec<Vec<Option<f64>>> = (0..num_features)
        .map(|_| Vec::with_capacity(n))
        .collect();
    for &row in rows {
        for (i, &val) in row.base_features.iter().enumerate() {
            cols[i].push(Some(sanitize_finite(val)));
        }
        for (i, &opt_val) in row.optional_features.iter().enumerate() {
            cols[BASE_FEATURE_COUNT + i].push(opt_val.filter(|v| v.is_finite()));
        }
        let mut col_idx = FIXED_FEATURE_COUNT;
        for &(_, slot) in sorted_leaders {
            let vals = row
                .leader_features
                .get(slot)
                .copied()
                .unwrap_or([0.0; LEADER_FEATURE_COUNT]);
            for v in vals {
                cols[col_idx].push(Some(sanitize_finite(v)));
                col_idx += 1;
            }
        }
    }
    cols
}

fn mean_only_opt(xs: &[Option<f64>]) -> f64 {
    let mut sum = 0.0_f64;
    let mut count = 0usize;
    for v in xs.iter().flatten() {
        if v.is_finite() {
            sum += *v;
            count += 1;
        }
    }
    if count == 0 {
        return 0.0;
    }
    let m = sum / (count as f64);
    if m.is_finite() { m } else { 0.0 }
}

fn mean_and_std_opt(xs: &[Option<f64>]) -> (f64, f64, usize) {
    let mut sum = 0.0_f64;
    let mut count = 0usize;
    for v in xs.iter().flatten() {
        if v.is_finite() {
            sum += *v;
            count += 1;
        }
    }
    if count < 2 {
        let m = if count == 1 && sum.is_finite() { sum } else { 0.0 };
        return (m, 0.0, count);
    }
    let m = sum / (count as f64);
    if !m.is_finite() {
        return (0.0, 0.0, 0);
    }
    let mut ss = 0.0_f64;
    for v in xs.iter().flatten() {
        if v.is_finite() {
            let d = *v - m;
            ss += d * d;
        }
    }
    let var = ss / ((count - 1) as f64);
    let std = if var.is_finite() && var > 0.0 {
        var.sqrt()
    } else {
        0.0
    };
    (m, std, count)
}

fn standardize_opt_slice(xs: &[Option<f64>], mean: f64, std: f64) -> Vec<f64> {
    let inv = 1.0 / std;
    xs.iter()
        .map(|opt| match opt {
            Some(x) if x.is_finite() => {
                let z = (*x - mean) * inv;
                if z.is_finite() { z } else { 0.0 }
            }
            // Missing optional feature: impute neutral Train mean (`z = 0.0`), never raw `0.0`.
            _ => 0.0,
        })
        .collect()
}

fn mean_only(xs: &[f64]) -> f64 {
    if xs.is_empty() {
        return 0.0;
    }
    let sum: f64 = xs.iter().copied().sum();
    let m = sum / (xs.len() as f64);
    if m.is_finite() { m } else { 0.0 }
}

fn mean_and_std(xs: &[f64]) -> (f64, f64) {
    let n = xs.len();
    if n < 2 {
        return (mean_only(xs), 0.0);
    }
    let m = mean_only(xs);
    let mut ss = 0.0_f64;
    for &x in xs {
        let d = x - m;
        ss += d * d;
    }
    let var = ss / ((n - 1) as f64);
    let std = if var.is_finite() && var > 0.0 {
        var.sqrt()
    } else {
        0.0
    };
    (m, std)
}

/// Two-pass centered Pearson correlation in `[-1.0, 1.0]`.
fn pearson_corr(x: &[f64], y: &[f64]) -> f64 {
    let n = x.len().min(y.len());
    if n < 2 {
        return 0.0;
    }
    let mx = mean_only(&x[..n]);
    let my = mean_only(&y[..n]);
    let mut sxx = 0.0_f64;
    let mut syy = 0.0_f64;
    let mut sxy = 0.0_f64;
    for i in 0..n {
        let dx = x[i] - mx;
        let dy = y[i] - my;
        sxx += dx * dx;
        syy += dy * dy;
        sxy += dx * dy;
    }
    if sxx <= 1e-18 || syy <= 1e-18 || !sxx.is_finite() || !syy.is_finite() || !sxy.is_finite() {
        return 0.0;
    }
    let r = sxy / (sxx * syy).sqrt();
    if r.is_finite() {
        r.clamp(-1.0, 1.0)
    } else {
        0.0
    }
}

/// Deterministic average-tie-adjusted rank vector.
fn average_ranks(vals: &[f64]) -> Vec<f64> {
    let n = vals.len();
    let mut order: Vec<usize> = (0..n).collect();
    order.sort_by(|&a, &b| vals[a].total_cmp(&vals[b]).then_with(|| a.cmp(&b)));

    let mut ranks = vec![0.0_f64; n];
    let mut i = 0usize;
    while i < n {
        let mut j = i + 1;
        while j < n && vals[order[j]].total_cmp(&vals[order[i]]).is_eq() {
            j += 1;
        }
        let avg_rank = 0.5 * ((i + j - 1) as f64) + 1.0;
        for &idx in &order[i..j] {
            ranks[idx] = avg_rank;
        }
        i = j;
    }
    ranks
}

/// Spearman rank correlation in `[-1.0, 1.0]`.
fn spearman_corr(x: &[f64], y: &[f64]) -> f64 {
    let n = x.len().min(y.len());
    if n < 2 {
        return 0.0;
    }
    let rx = average_ranks(&x[..n]);
    let ry = average_ranks(&y[..n]);
    pearson_corr(&rx, &ry)
}

/// Bartlett lag bandwidth covering both overlapping forward-return MA lags and Newey-West plug-in rule.
fn newey_west_lag_count(horizon_ms: u64, sample_ms: u64, n: usize) -> usize {
    if n <= 2 {
        return 0;
    }
    let overlap_lags = horizon_ms.div_ceil(sample_ms.max(1)) as usize;
    let nw_auto = (4.0 * ((n as f64) / 100.0).powf(2.0 / 9.0)).floor().max(0.0) as usize;
    overlap_lags.max(nw_auto).min(n.saturating_sub(1))
}

/// Autocorrelation-adjusted Newey-West (Bartlett kernel) t-statistic for the univariate slope
/// of `y` on `x` (same sign and null hypothesis `H0: IC == 0` as Pearson IC).
fn newey_west_tstat(x: &[f64], y: &[f64], lags: usize) -> f64 {
    let n = x.len().min(y.len());
    if n < 3 {
        return 0.0;
    }
    let mx = mean_only(&x[..n]);
    let my = mean_only(&y[..n]);

    let mut sxx = 0.0_f64;
    let mut sxy = 0.0_f64;
    for i in 0..n {
        let dx = x[i] - mx;
        let dy = y[i] - my;
        sxx += dx * dx;
        sxy += dx * dy;
    }
    if sxx <= 1e-18 || !sxx.is_finite() || !sxy.is_finite() {
        return 0.0;
    }
    let beta = sxy / sxx;
    if !beta.is_finite() {
        return 0.0;
    }

    // Score vector u_t = (x_t - mx) * e_t where e_t = (y_t - my) - beta * (x_t - mx).
    let mut u = Vec::with_capacity(n);
    let mut gamma0 = 0.0_f64;
    for i in 0..n {
        let dx = x[i] - mx;
        let e = (y[i] - my) - beta * dx;
        let ui = dx * e;
        gamma0 += ui * ui;
        u.push(ui);
    }

    let eff_lags = lags.min(n - 1);
    let mut s = gamma0;
    let denom = (eff_lags + 1) as f64;
    for l in 1..=eff_lags {
        let weight = 1.0 - (l as f64) / denom;
        let mut gamma_l = 0.0_f64;
        for t in l..n {
            gamma_l += u[t] * u[t - l];
        }
        s += 2.0 * weight * gamma_l;
    }

    // Small-sample finite-DOF correction.
    let dof_scale = (n as f64) / ((n - 2) as f64);
    let s_adj = (s * dof_scale).max(0.0);
    if !s_adj.is_finite() || s_adj <= 1e-24 {
        return 0.0;
    }
    let se_beta = s_adj.sqrt() / sxx;
    if !se_beta.is_finite() || se_beta <= 1e-18 {
        return 0.0;
    }
    let t = beta / se_beta;
    if t.is_finite() { t } else { 0.0 }
}

fn directional_hit_rate(sig: &[f64], y: &[f64]) -> f64 {
    let n = sig.len().min(y.len());
    let mut hits = 0usize;
    let mut active = 0usize;
    for i in 0..n {
        let s = sig[i];
        let r = y[i];
        if s.abs() > 1e-12 && r.abs() > 1e-12 {
            active += 1;
            if s * r > 0.0 {
                hits += 1;
            }
        }
    }
    if active == 0 {
        0.5
    } else {
        (hits as f64) / (active as f64)
    }
}

fn lag1_autocorr(xs: &[f64]) -> f64 {
    if xs.len() < 3 {
        return 0.0;
    }
    pearson_corr(&xs[..xs.len() - 1], &xs[1..])
}

fn factor_turnover(xs: &[f64]) -> f64 {
    if xs.len() < 2 {
        return 0.0;
    }
    let mut abs_sum = 0.0_f64;
    for &v in xs {
        abs_sum += v.abs();
    }
    let mean_abs = abs_sum / (xs.len() as f64);
    if mean_abs <= 1e-12 || !mean_abs.is_finite() {
        return 0.0;
    }
    let mut diff_sum = 0.0_f64;
    for i in 1..xs.len() {
        diff_sum += (xs[i] - xs[i - 1]).abs();
    }
    let mean_diff = diff_sum / ((xs.len() - 1) as f64);
    let t = mean_diff / mean_abs;
    if t.is_finite() { t } else { 0.0 }
}

fn zero_split_metrics(samples: usize) -> SplitMetrics {
    SplitMetrics {
        samples,
        pearson_ic: 0.0,
        spearman_ic: 0.0,
        nw_tstat: 0.0,
        hit_rate: 0.5,
    }
}

fn compute_split_metrics(x: &[f64], y: &[f64], nw_lags: usize) -> SplitMetrics {
    let samples = x.len().min(y.len());
    SplitMetrics {
        samples,
        pearson_ic: pearson_corr(x, y),
        spearman_ic: spearman_corr(x, y),
        nw_tstat: newey_west_tstat(x, y, nw_lags),
        hit_rate: directional_hit_rate(x, y),
    }
}

/// Autocorrelation-adjusted Newey-West (Bartlett kernel) one-sample t-statistic testing
/// `H0: E[series] == 0` on a chronologically ordered per-sample series (e.g. directional PnL).
fn newey_west_mean_tstat(series: &[f64], lags: usize) -> f64 {
    let n = series.len();
    if n < 2 {
        return 0.0;
    }
    let mu = mean_only(series);
    if !mu.is_finite() {
        return 0.0;
    }

    let mut e = Vec::with_capacity(n);
    let mut gamma0 = 0.0_f64;
    for &x in series {
        let ei = x - mu;
        gamma0 += ei * ei;
        e.push(ei);
    }

    let eff_lags = lags.min(n - 1);
    let mut s = gamma0;
    let denom = (eff_lags + 1) as f64;
    for l in 1..=eff_lags {
        let weight = 1.0 - (l as f64) / denom;
        let mut gamma_l = 0.0_f64;
        for t in l..n {
            gamma_l += e[t] * e[t - l];
        }
        s += 2.0 * weight * gamma_l;
    }

    // Small-sample finite-DOF correction: at L=0 this reduces exactly to `s / sqrt(n)`.
    let dof_scale = (n as f64) / ((n - 1) as f64);
    let s_adj = (s * dof_scale).max(0.0);
    if !s_adj.is_finite() || s_adj <= 1e-24 {
        return 0.0;
    }
    let se = s_adj.sqrt() / (n as f64);
    if !se.is_finite() || se <= 1e-18 {
        return 0.0;
    }
    let t = mu / se;
    if t.is_finite() { t } else { 0.0 }
}

/// Standard normal cumulative distribution function `Phi(z)` using Abramowitz & Stegun 7.1.26
/// (max absolute error `< 1.5e-7`, strictly monotonic in `[0.0, 1.0]`, NaN-free).
#[inline]
pub fn normal_cdf(z: f64) -> f64 {
    if !z.is_finite() {
        return if z.is_sign_positive() { 1.0 } else { 0.0 };
    }
    let x = z / std::f64::consts::SQRT_2;
    let abs_x = x.abs();
    let t = 1.0 / (1.0 + 0.327_591_1 * abs_x);
    let poly = t
        * (0.254_829_592
            + t * (-0.284_496_736
                + t * (1.421_413_741 + t * (-1.453_152_027 + t * 1.061_405_429))));
    let erfc_pos = poly * (-abs_x * abs_x).exp();
    let cdf = if x >= 0.0 {
        1.0 - 0.5 * erfc_pos
    } else {
        0.5 * erfc_pos
    };
    cdf.clamp(0.0, 1.0)
}

/// Inverse standard normal CDF `Phi^-1(p)` via Peter Acklam's rational approximation
/// (max relative error `< 1.15e-9` across `(0, 1)`). Returns `None` outside `(0, 1)`.
pub fn normal_inv_cdf(p: f64) -> Option<f64> {
    if !p.is_finite() || p <= 0.0 || p >= 1.0 {
        return None;
    }
    const A: [f64; 6] = [
        -3.969_683_028_665_376e1,
        2.209_460_984_245_205e2,
        -2.759_285_104_469_687e2,
        1.383_577_518_672_69e2,
        -3.066_479_806_614_716e1,
        2.506_628_277_459_239e0,
    ];
    const B: [f64; 5] = [
        -5.447_609_879_822_406e1,
        1.615_858_368_580_409e2,
        -1.556_989_798_598_866e2,
        6.680_131_188_771_972e1,
        -1.328_068_155_288_572e1,
    ];
    const C: [f64; 6] = [
        -7.784_894_002_430_293e-3,
        -3.223_964_580_411_365e-1,
        -2.400_758_277_161_838e0,
        -2.549_732_539_343_734e0,
        4.374_664_141_464_968e0,
        2.938_163_982_698_783e0,
    ];
    const D: [f64; 4] = [
        7.784_695_709_041_462e-3,
        3.224_671_290_700_398e-1,
        2.445_134_137_142_996e0,
        3.754_408_661_907_416e0,
    ];
    const P_LOW: f64 = 0.024_25;
    const P_HIGH: f64 = 1.0 - P_LOW;

    let z = if p < P_LOW {
        let q = (-2.0 * p.ln()).sqrt();
        (((((C[0] * q + C[1]) * q + C[2]) * q + C[3]) * q + C[4]) * q + C[5])
            / ((((D[0] * q + D[1]) * q + D[2]) * q + D[3]) * q + 1.0)
    } else if p <= P_HIGH {
        let q = p - 0.5;
        let r = q * q;
        (((((A[0] * r + A[1]) * r + A[2]) * r + A[3]) * r + A[4]) * r + A[5]) * q
            / (((((B[0] * r + B[1]) * r + B[2]) * r + B[3]) * r + B[4]) * r + 1.0)
    } else {
        let q = (-2.0 * (1.0 - p).ln()).sqrt();
        -(((((C[0] * q + C[1]) * q + C[2]) * q + C[3]) * q + C[4]) * q + C[5])
            / ((((D[0] * q + D[1]) * q + D[2]) * q + D[3]) * q + 1.0)
    };
    z.is_finite().then_some(z)
}

/// Computes autocorrelation-adjusted Bailey & López de Prado (2014) Probabilistic Sharpe Ratio
/// (`PSR(0)`) and Deflated Sharpe Ratio (`DSR`) from an OOS return series, trial count
/// `ledger_trials >= 1`, and Bartlett/Newey-West overlap lag window `nw_lags`.
///
/// When `nw_lags > 0`, sample size `T` is deflated to the Newey-West effective sample count
/// `n_eff = T / max(1.0, LRV / gamma_0)` so overlapping forward-return labels never overstate
/// confidence. When `nw_lags == 0`, `n_eff == returns.len()` (exact i.i.d. formula).
///
/// Fails closed (returns `None`, never `NaN`) when `ledger_trials == 0`, `returns.len() < 3`,
/// `n_eff < 3.0`, any return is non-finite, sample variance is degenerate (`<= 1e-24`), or the
/// skewness/kurtosis variance adjustment `1 - skew * SR + ((kurtosis - 1)/4) * SR^2` is
/// non-positive.
pub fn compute_deflated_sharpe(
    returns: &[f64],
    ledger_trials: u64,
    nw_lags: usize,
) -> Option<DeflatedSharpeStats> {
    let n = returns.len();
    if ledger_trials == 0 || n < 3 {
        return None;
    }
    let mut sum = 0.0_f64;
    for &r in returns {
        if !r.is_finite() {
            return None;
        }
        sum += r;
    }
    let n_f = n as f64;
    let mean = sum / n_f;
    if !mean.is_finite() {
        return None;
    }

    let mut m2_sum = 0.0_f64;
    let mut m3_sum = 0.0_f64;
    let mut m4_sum = 0.0_f64;
    for &r in returns {
        let d = r - mean;
        let d2 = d * d;
        m2_sum += d2;
        m3_sum += d2 * d;
        m4_sum += d2 * d2;
    }

    let sample_var = m2_sum / ((n - 1) as f64);
    if !sample_var.is_finite() || sample_var <= 1e-24 {
        return None;
    }
    let sample_std = sample_var.sqrt();
    if !sample_std.is_finite() || sample_std <= 1e-12 {
        return None;
    }
    let observed_sharpe = mean / sample_std;
    if !observed_sharpe.is_finite() {
        return None;
    }

    let pop_m2 = m2_sum / n_f;
    if !pop_m2.is_finite() || pop_m2 <= 1e-24 {
        return None;
    }
    let skew = (m3_sum / n_f) / pop_m2.powf(1.5);
    let kurtosis = (m4_sum / n_f) / (pop_m2 * pop_m2);
    if !skew.is_finite() || !kurtosis.is_finite() {
        return None;
    }

    // Newey-West (Bartlett kernel) variance inflation factor to account for overlapping labels.
    // Clamped to >= 1.0 so negative finite-sample autocorrelation never inflates n_eff above n.
    let eff_lags = nw_lags.min(n - 1);
    let vif = if eff_lags == 0 {
        1.0
    } else {
        let mut lrv_sum = m2_sum;
        let denom = (eff_lags + 1) as f64;
        for l in 1..=eff_lags {
            let weight = 1.0 - (l as f64) / denom;
            let mut gamma_l = 0.0_f64;
            for t in l..n {
                gamma_l += (returns[t] - mean) * (returns[t - l] - mean);
            }
            lrv_sum += 2.0 * weight * gamma_l;
        }
        if !lrv_sum.is_finite() {
            return None;
        }
        (lrv_sum / m2_sum).max(1.0)
    };
    let n_eff = n_f / vif;
    if !n_eff.is_finite() || n_eff < 3.0 {
        return None;
    }
    let eff_dof = n_eff - 1.0;

    // Bailey & López de Prado (2014) Eq. 2 denominator using Newey-West effective sample count:
    //   sigma^2(SR_hat) = (1 - gamma_3 * SR_hat + ((gamma_4 - 1) / 4) * SR_hat^2) / (T_eff - 1)
    let sr_var_num = 1.0 - skew * observed_sharpe
        + 0.25 * (kurtosis - 1.0) * observed_sharpe * observed_sharpe;
    if !sr_var_num.is_finite() || sr_var_num <= 1e-18 {
        return None;
    }
    let sr_std = (sr_var_num / eff_dof).sqrt();
    if !sr_std.is_finite() || sr_std <= 1e-18 {
        return None;
    }

    let psr_z = observed_sharpe / sr_std;
    if !psr_z.is_finite() {
        return None;
    }
    let psr_prob = normal_cdf(psr_z);

    // Bailey & López de Prado (2014) Eq. 8 expected max Sharpe across N independent zero-skill trials:
    //   SR_0 = sqrt(V[SR_n]) * ((1 - gamma) * Phi^-1(1 - 1/N) + gamma * Phi^-1(1 - 1/(N*e)))
    // Under H0: SR = 0 over T_eff effective observations, cross-trial std is 1 / sqrt(T_eff - 1).
    let benchmark_sharpe = if ledger_trials <= 1 {
        0.0
    } else {
        let euler_gamma = std::f64::consts::EULER_GAMMA;
        let nf = ledger_trials as f64;
        let z1 = normal_inv_cdf(1.0 - 1.0 / nf)?;
        let z2 = normal_inv_cdf(1.0 - 1.0 / (nf * std::f64::consts::E))?;
        let e_max_z = (1.0 - euler_gamma) * z1 + euler_gamma * z2;
        if !e_max_z.is_finite() {
            return None;
        }
        e_max_z / eff_dof.sqrt()
    };

    let dsr_zscore = (observed_sharpe - benchmark_sharpe) / sr_std;
    if !dsr_zscore.is_finite() {
        return None;
    }
    let deflated_sharpe = normal_cdf(dsr_zscore);

    Some(DeflatedSharpeStats {
        n_obs: n,
        n_eff,
        nw_lags: eff_lags,
        ledger_trials,
        observed_sharpe,
        benchmark_sharpe,
        skew,
        kurtosis,
        psr_prob,
        deflated_sharpe,
        dsr_zscore,
    })
}

fn compute_edge(
    zero_intercept_sig: &[f64],
    y: &[f64],
    nw_lags: usize,
    test_mean_spread_bps: f64,
    maker_fee_bps: f64,
    taker_fee_bps: f64,
    ledger_trials: u64,
) -> EdgeEstimate {
    let n = zero_intercept_sig.len().min(y.len());
    let taker_cost_bps = test_mean_spread_bps + 2.0 * taker_fee_bps;
    let mut gross_pnl = Vec::with_capacity(n);
    let mut taker_net_pnl = Vec::with_capacity(n);
    let mut sum = 0.0_f64;
    let mut active = 0usize;

    for i in 0..n {
        let s = zero_intercept_sig[i];
        if s.abs() > 1e-12 {
            let g = s.signum() * y[i];
            if g.is_finite() {
                sum += g;
                active += 1;
                gross_pnl.push(g);
                taker_net_pnl.push(g - taker_cost_bps);
            } else {
                gross_pnl.push(0.0);
                taker_net_pnl.push(0.0);
            }
        } else {
            gross_pnl.push(0.0);
            taker_net_pnl.push(0.0);
        }
    }

    let gross = if active > 0 {
        let g = sum / (active as f64);
        if g.is_finite() { g } else { 0.0 }
    } else {
        0.0
    };
    let gross_pnl_nw_tstat = if active > 0 {
        newey_west_mean_tstat(&gross_pnl, nw_lags)
    } else {
        0.0
    };
    let taker_net_nw_tstat = if active > 0 {
        newey_west_mean_tstat(&taker_net_pnl, nw_lags)
    } else {
        0.0
    };
    // Autocorrelation-adjusted DSR on chronological spread- and fee-adjusted taker-net returns.
    let dsr = if active > 0 {
        compute_deflated_sharpe(&taker_net_pnl, ledger_trials, nw_lags)
    } else {
        None
    };

    EdgeEstimate {
        gross_edge_bps: gross,
        gross_pnl_nw_tstat,
        test_mean_spread_bps,
        maker_upper_bound_bps: gross - 2.0 * maker_fee_bps,
        taker_net_edge_bps: gross - test_mean_spread_bps - 2.0 * taker_fee_bps,
        taker_net_nw_tstat,
        dsr,
    }
}

fn univariate_slope_centered(z_train: &[f64], y_train: &[f64], y_mean: f64) -> f64 {
    let n = z_train.len().min(y_train.len());
    if n < 2 {
        return 0.0;
    }
    let mut sxx = 0.0_f64;
    let mut sxy = 0.0_f64;
    for i in 0..n {
        let x = z_train[i];
        sxx += x * x;
        sxy += x * (y_train[i] - y_mean);
    }
    if sxx <= 1e-18 {
        0.0
    } else {
        let b = sxy / sxx;
        if b.is_finite() { b } else { 0.0 }
    }
}

/// Computes normalized symmetric Gram matrix `(1/n) * Z^T Z` over `active_indices` (row-major `p x p`).
fn compute_gram_matrix(z_cols: &[Vec<f64>], active_indices: &[usize], n: usize) -> Vec<f64> {
    let p = active_indices.len();
    let inv_n = 1.0 / (n as f64);
    let mut gram = vec![0.0_f64; p * p];
    for i in 0..p {
        let ci = &z_cols[active_indices[i]];
        for j in i..p {
            let cj = &z_cols[active_indices[j]];
            let mut acc = 0.0_f64;
            for t in 0..n {
                acc += ci[t] * cj[t];
            }
            let val = acc * inv_n;
            gram[i * p + j] = val;
            gram[j * p + i] = val;
        }
    }
    gram
}

/// Computes normalized right-hand side `(1/n) * Z^T (y - y_mean)` over `active_indices`.
fn compute_rhs_vector(
    z_cols: &[Vec<f64>],
    active_indices: &[usize],
    y: &[f64],
    y_mean: f64,
    n: usize,
) -> Vec<f64> {
    let p = active_indices.len();
    let inv_n = 1.0 / (n as f64);
    let mut rhs = vec![0.0_f64; p];
    for i in 0..p {
        let ci = &z_cols[active_indices[i]];
        let mut acc = 0.0_f64;
        for t in 0..n {
            acc += ci[t] * (y[t] - y_mean);
        }
        rhs[i] = acc * inv_n;
    }
    rhs
}

/// Solves `(A_sub + lambda * I) w = b_sub` via lower-triangular Cholesky decomposition.
fn solve_ridge_subset(
    full_gram: &[f64],
    full_rhs: &[f64],
    p_full: usize,
    subset: &[usize],
    lambda: f64,
) -> Option<Vec<f64>> {
    let k = subset.len();
    if k == 0 {
        return Some(Vec::new());
    }
    let mut l = vec![0.0_f64; k * k];
    let mut inv_diag = vec![0.0_f64; k];

    for i in 0..k {
        let gi = subset[i];
        for j in 0..i {
            let gj = subset[j];
            let mut sum = full_gram[gi * p_full + gj];
            for m in 0..j {
                sum -= l[i * k + m] * l[j * k + m];
            }
            l[i * k + j] = sum * inv_diag[j];
        }
        let mut diag = full_gram[gi * p_full + gi] + lambda;
        for m in 0..i {
            let lim = l[i * k + m];
            diag -= lim * lim;
        }
        if !diag.is_finite() || diag <= 1e-18 {
            return None;
        }
        let lii = diag.sqrt();
        l[i * k + i] = lii;
        inv_diag[i] = 1.0 / lii;
    }

    // Forward substitution: L z = b
    let mut z = vec![0.0_f64; k];
    for i in 0..k {
        let mut sum = full_rhs[subset[i]];
        for m in 0..i {
            sum -= l[i * k + m] * z[m];
        }
        let v = sum * inv_diag[i];
        if !v.is_finite() {
            return None;
        }
        z[i] = v;
    }

    // Backward substitution: L^T w = z
    let mut w = vec![0.0_f64; k];
    for i in (0..k).rev() {
        let mut sum = z[i];
        for m in (i + 1)..k {
            sum -= l[m * k + i] * w[m];
        }
        let v = sum * inv_diag[i];
        if !v.is_finite() {
            return None;
        }
        w[i] = v;
    }

    Some(w)
}

fn predict_subset(
    z_cols: &[Vec<f64>],
    active_indices: &[usize],
    subset: &[usize],
    weights: &[f64],
    intercept: f64,
    n: usize,
) -> Vec<f64> {
    let mut pred = vec![intercept; n];
    for (&sub_idx, &w) in subset.iter().zip(weights.iter()) {
        if w == 0.0 {
            continue;
        }
        let col = &z_cols[active_indices[sub_idx]];
        for t in 0..n {
            pred[t] += w * col[t];
        }
    }
    pred
}

fn mse_slice(pred: &[f64], y: &[f64]) -> f64 {
    let n = pred.len().min(y.len());
    if n == 0 {
        return f64::INFINITY;
    }
    let mut sum = 0.0_f64;
    for i in 0..n {
        let d = y[i] - pred[i];
        sum += d * d;
    }
    let mse = sum / (n as f64);
    if mse.is_finite() { mse } else { f64::INFINITY }
}

/// Tunes Ridge lambda strictly on Validation split by minimizing Validation MSE
/// (prevents collinear weight explosion; breaks ties toward larger regularization).
#[allow(clippy::too_many_arguments)]
fn select_ridge_on_val(
    full_gram: &[f64],
    full_rhs: &[f64],
    p_full: usize,
    subset: &[usize],
    active_indices: &[usize],
    z_val: &[Vec<f64>],
    y_val: &[f64],
    intercept: f64,
    lambdas: &[f64],
) -> (f64, Vec<f64>) {
    let n_val = y_val.len();
    let mut best_lambda = lambdas[lambdas.len() - 1];
    let mut best_weights = vec![0.0_f64; subset.len()];
    let mut best_val_mse = f64::INFINITY;

    for &lambda in lambdas {
        let Some(w) = solve_ridge_subset(full_gram, full_rhs, p_full, subset, lambda) else {
            continue;
        };
        let pred_val = predict_subset(z_val, active_indices, subset, &w, intercept, n_val);
        let mse = mse_slice(&pred_val, y_val);
        if mse < best_val_mse - 1e-12
            || ((mse - best_val_mse).abs() <= 1e-12 && lambda > best_lambda)
        {
            best_val_mse = mse;
            best_lambda = lambda;
            best_weights = w;
        }
    }

    (best_lambda, best_weights)
}

#[allow(clippy::too_many_arguments)]
fn build_ensemble_result(
    kind: EnsembleKind,
    chosen_lambda: f64,
    intercept: f64,
    subset: &[usize],
    weights: &[f64],
    active_indices: &[usize],
    feature_names: &[String],
    z_train: &[Vec<f64>],
    z_val: &[Vec<f64>],
    z_test: &[Vec<f64>],
    y_train: &[f64],
    y_val: &[f64],
    y_test: &[f64],
    nw_lags_train: usize,
    nw_lags_val: usize,
    nw_lags_test: usize,
    test_mean_spread_bps: f64,
    maker_fee_bps: f64,
    taker_fee_bps: f64,
    ledger_trials: u64,
    best_single_test_ic: f64,
) -> EnsembleResult {
    // H3: Strictly zero-intercept signal (`w · z`, intercept = 0.0) for hit rate, edge, and PnL
    // t-stats so training-period price drift never biases directional signs. Pearson/Spearman IC
    // and regression slope NW t-stat are shift-invariant in `x`.
    let sig_train = predict_subset(
        z_train,
        active_indices,
        subset,
        weights,
        0.0,
        y_train.len(),
    );
    let sig_val = predict_subset(z_val, active_indices, subset, weights, 0.0, y_val.len());
    let sig_test = predict_subset(z_test, active_indices, subset, weights, 0.0, y_test.len());

    let train_m = compute_split_metrics(&sig_train, y_train, nw_lags_train);
    let val_m = compute_split_metrics(&sig_val, y_val, nw_lags_val);
    let test_m = compute_split_metrics(&sig_test, y_test, nw_lags_test);
    let test_edge = compute_edge(
        &sig_test,
        y_test,
        nw_lags_test,
        test_mean_spread_bps,
        maker_fee_bps,
        taker_fee_bps,
        ledger_trials,
    );

    let mut feature_weights: Vec<FeatureWeight> = subset
        .iter()
        .zip(weights.iter())
        .map(|(&sub_idx, &w)| FeatureWeight {
            name: feature_names[active_indices[sub_idx]].clone(),
            weight: w,
        })
        .collect();
    feature_weights.sort_by(|a, b| {
        b.weight
            .abs()
            .total_cmp(&a.weight.abs())
            .then_with(|| a.name.cmp(&b.name))
    });

    EnsembleResult {
        kind,
        chosen_lambda,
        intercept,
        active_features: subset.len(),
        train: train_m,
        val: val_m,
        test: test_m,
        test_edge,
        stacking_lift_ic: test_m.pearson_ic - best_single_test_ic,
        stacking_oos_tstat: test_m.nw_tstat,
        feature_weights,
    }
}

/// Greedy forward orthogonal selection guided strictly by Validation OOS IC lift.
/// OOS Test IC at each step is evaluated read-only after selection and never feeds back.
#[allow(clippy::too_many_arguments)]
fn run_greedy_orthogonal(
    full_gram: &[f64],
    full_rhs: &[f64],
    p_full: usize,
    active_indices: &[usize],
    feature_names: &[String],
    z_train: &[Vec<f64>],
    z_val: &[Vec<f64>],
    z_test: &[Vec<f64>],
    y_train: &[f64],
    y_val: &[f64],
    y_test: &[f64],
    intercept: f64,
    nw_lags_train: usize,
    nw_lags_val: usize,
    nw_lags_test: usize,
    test_mean_spread_bps: f64,
    maker_fee_bps: f64,
    taker_fee_bps: f64,
    best_single_test_ic: f64,
    config: &SignalMinerConfig,
) -> GreedyEnsembleResult {
    let max_steps = config.max_greedy_features.min(p_full);
    let mut selected: Vec<usize> = Vec::with_capacity(max_steps);
    let mut used = vec![false; p_full];
    let mut steps: Vec<GreedyStep> = Vec::with_capacity(max_steps);

    let mut cur_val_ic = 0.0_f64;
    let mut cur_val_mse = {
        let baseline = vec![intercept; y_val.len()];
        mse_slice(&baseline, y_val)
    };
    let mut cur_test_ic = 0.0_f64;
    let mut final_lambda = config.ridge_lambdas[config.ridge_lambdas.len() - 1];
    let mut final_weights: Vec<f64> = Vec::new();

    for step_idx in 1..=max_steps {
        let mut best_cand: Option<(usize, f64, f64, f64, Vec<f64>)> = None;

        for (cand, &is_used) in used.iter().enumerate() {
            if is_used {
                continue;
            }
            let mut trial = selected.clone();
            trial.push(cand);

            let (lam, w) = select_ridge_on_val(
                full_gram,
                full_rhs,
                p_full,
                &trial,
                active_indices,
                z_val,
                y_val,
                intercept,
                &config.ridge_lambdas,
            );
            let pred_val = predict_subset(z_val, active_indices, &trial, &w, intercept, y_val.len());
            let val_mse = mse_slice(&pred_val, y_val);
            // Require strictly better Validation MSE so tiny-beta noise features cannot ride
            // scale-invariant Pearson IC fluctuations.
            if val_mse >= cur_val_mse - 1e-12 {
                continue;
            }
            let val_ic = pearson_corr(&pred_val, y_val);

            let better = match &best_cand {
                None => true,
                Some((_, best_ic, best_mse, _, _)) => {
                    val_ic > *best_ic + 1e-12
                        || ((val_ic - *best_ic).abs() <= 1e-12 && val_mse < *best_mse)
                }
            };
            if better {
                best_cand = Some((cand, val_ic, val_mse, lam, w));
            }
        }

        let Some((cand, cand_val_ic, cand_val_mse, cand_lambda, cand_weights)) = best_cand else {
            break;
        };

        let val_delta_ic = cand_val_ic - cur_val_ic;
        if step_idx == 1 {
            if cand_val_ic <= 0.0 {
                break;
            }
        } else if val_delta_ic < config.min_greedy_ic_lift {
            break;
        }

        // Compute pairwise correlation redundancy vs already-selected features strictly on Train.
        let mut max_abs_corr = 0.0_f64;
        let mut most_corr_name: Option<String> = None;
        let cand_feat_idx = active_indices[cand];
        for &prev_sub in &selected {
            let prev_feat_idx = active_indices[prev_sub];
            let c = pearson_corr(&z_train[cand_feat_idx], &z_train[prev_feat_idx]).abs();
            if c > max_abs_corr {
                max_abs_corr = c;
                most_corr_name = Some(feature_names[prev_feat_idx].clone());
            }
        }

        selected.push(cand);
        used[cand] = true;
        cur_val_ic = cand_val_ic;
        cur_val_mse = cand_val_mse;
        final_lambda = cand_lambda;
        final_weights = cand_weights;

        // Read-only OOS Test IC tracking for reporting marginal OOS delta_IC per step.
        let pred_test = predict_subset(
            z_test,
            active_indices,
            &selected,
            &final_weights,
            intercept,
            y_test.len(),
        );
        let step_test_ic = pearson_corr(&pred_test, y_test);
        let test_delta_ic = step_test_ic - cur_test_ic;
        cur_test_ic = step_test_ic;

        steps.push(GreedyStep {
            step: step_idx,
            feature_name: feature_names[cand_feat_idx].clone(),
            max_abs_corr_with_selected: max_abs_corr,
            most_correlated_selected: most_corr_name,
            chosen_lambda: final_lambda,
            val_ic: cur_val_ic,
            val_delta_ic,
            test_ic: step_test_ic,
            test_delta_ic,
        });
    }

    let ensemble = build_ensemble_result(
        EnsembleKind::GreedyOrthogonal,
        final_lambda,
        intercept,
        &selected,
        &final_weights,
        active_indices,
        feature_names,
        z_train,
        z_val,
        z_test,
        y_train,
        y_val,
        y_test,
        nw_lags_train,
        nw_lags_val,
        nw_lags_test,
        test_mean_spread_bps,
        maker_fee_bps,
        taker_fee_bps,
        config.ledger_trials,
        best_single_test_ic,
    );

    GreedyEnsembleResult { ensemble, steps }
}

// ============================================================================
// Human-Readable Diagnostic Tables
// ============================================================================

impl fmt::Display for SignalMineReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let sym_label = self
            .symbol_name
            .as_deref()
            .unwrap_or("symbol");
        writeln!(
            f,
            "=== Weak-Signal Mining & Orthogonal Stacking: {} ({}, id={}) ===",
            self.target_venue.as_str(),
            sym_label,
            self.symbol.0
        )?;
        writeln!(
            f,
            "Cadence: {}ms | Horizons: {:?}ms | Embargo: {}ms | Fees (1-way): maker={:.2}bps taker={:.2}bps",
            self.sample_ms,
            self.horizons_ms,
            self.embargo_ms,
            self.maker_fee_bps,
            self.taker_fee_bps
        )?;
        let leaders_str = if self.observed_leaders.is_empty() {
            "<none>".to_string()
        } else {
            self.observed_leaders
                .iter()
                .map(|v| v.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        };
        writeln!(f, "Observed Leaders: {}", leaders_str)?;
        writeln!(
            f,
            "Splits [any-horizon union] (span={:.1}s): Train={} | Val={} | OOS Test={} (dropped: any_h_tail={}, any_h_stale={}, any_h_embargo={}, cap={}, rejected={}, fwd_jump={}, bwd_jump={}, reanchors={}, ooo_clamped={} [max={}ms])",
            self.splits.span_ms as f64 / 1_000.0,
            self.splits.train_samples,
            self.splits.val_samples,
            self.splits.test_samples,
            self.diagnostics.dropped_tail_samples,
            self.diagnostics.dropped_stale_target_samples,
            self.diagnostics.dropped_embargo_samples,
            self.diagnostics.dropped_samples_cap,
            self.diagnostics.rejected_events,
            self.diagnostics.future_jump_rejected_events,
            self.diagnostics.backward_jump_rejected_events,
            self.diagnostics.gap_reanchors,
            self.diagnostics.ooo_clamped_events,
            self.diagnostics.max_ooo_inversion_ms,
        )?;
        if !self.horizons.is_empty() {
            writeln!(f, "Horizon Coverage:")?;
            for hr in &self.horizons {
                writeln!(
                    f,
                    "  - {:>6}ms: valid={} (train={}, val={}, test={}) | dropped: stale={}, tail={}, embargo={}",
                    hr.horizon_ms,
                    hr.valid_samples,
                    hr.ridge.train.samples,
                    hr.ridge.val.samples,
                    hr.ridge.test.samples,
                    hr.dropped_stale_samples,
                    hr.dropped_tail_samples,
                    hr.dropped_embargo_samples,
                )?;
            }
        }
        if !self.excluded_horizons.is_empty() {
            writeln!(f, "Excluded Horizons:")?;
            for ex in &self.excluded_horizons {
                writeln!(
                    f,
                    "  - {:>6}ms: {} (valid={}, stale_dropped={}, tail_dropped={}, embargo_dropped={})",
                    ex.horizon_ms,
                    ex.reason,
                    ex.valid_samples,
                    ex.dropped_stale_samples,
                    ex.dropped_tail_samples,
                    ex.dropped_embargo_samples,
                )?;
            }
        }

        if let Some(primary) = self.horizon(self.verdict.primary_horizon_ms) {
            writeln!(f)?;
            writeln!(
                f,
                "--- Standalone Signal Leaderboard (Primary Horizon={}ms, NW lags={}, Test y std={:.3}bps) ---",
                primary.horizon_ms, primary.nw_lags, primary.target_test_std_bps
            )?;
            writeln!(
                f,
                "{:<34} {:>8} {:>8} {:>8} {:>8} {:>8} {:>6} {:>6} {:>6}",
                "Signal", "TrnIC", "ValIC", "TestIC", "Spear", "NW_t", "Hit%", "AC1", "Turn"
            )?;
            writeln!(f, "{}", "-".repeat(104))?;
            for s in &primary.leaderboard {
                let name = if s.constant_in_train {
                    format!("{} [const]", s.name)
                } else {
                    s.name.clone()
                };
                writeln!(
                    f,
                    "{:<34} {:>+8.4} {:>+8.4} {:>+8.4} {:>+8.4} {:>+8.2} {:>5.1}% {:>+6.2} {:>6.2}",
                    truncate_label(&name, 34),
                    s.train.pearson_ic,
                    s.val.pearson_ic,
                    s.test.pearson_ic,
                    s.test.spearman_ic,
                    s.test.nw_tstat,
                    s.test.hit_rate * 100.0,
                    s.autocorr_lag1,
                    s.turnover
                )?;
            }

            writeln!(f)?;
            writeln!(
                f,
                "--- Stacking Comparison (Horizon={}ms, OOS Test, MeanSpread={:.3}bps) ---",
                primary.horizon_ms, self.verdict.test_mean_spread_bps
            )?;
            writeln!(
                f,
                "{:<26} {:>8} {:>8} {:>8} {:>8} {:>6} {:>9} {:>9} {:>9} {:>7} {:>8}",
                "Model",
                "ValIC",
                "TestIC",
                "Spear",
                "NW_t",
                "Hit%",
                "GrossBps",
                "MkrUB*",
                "TkrNet",
                "TkrNWt",
                "LiftIC"
            )?;
            writeln!(f, "{}", "-".repeat(116))?;
            let bs = &primary.best_single_signal;
            writeln!(
                f,
                "{:<26} {:>+8.4} {:>+8.4} {:>+8.4} {:>+8.2} {:>5.1}% {:>+9.3} {:>+9.3} {:>+9.3} {:>+7.2} {:>+8.4}",
                truncate_label(&format!("single:{}", bs.name), 26),
                bs.val.pearson_ic,
                bs.test.pearson_ic,
                bs.test.spearman_ic,
                bs.test.nw_tstat,
                bs.test.hit_rate * 100.0,
                bs.test_edge.gross_edge_bps,
                bs.test_edge.maker_upper_bound_bps,
                bs.test_edge.taker_net_edge_bps,
                bs.test_edge.taker_net_nw_tstat,
                0.0
            )?;
            for ens in [&primary.ridge, &primary.greedy.ensemble] {
                let label = format!(
                    "{} (k={}, l={})",
                    ens.kind,
                    ens.active_features,
                    fmt_lambda(ens.chosen_lambda)
                );
                writeln!(
                    f,
                    "{:<26} {:>+8.4} {:>+8.4} {:>+8.4} {:>+8.2} {:>5.1}% {:>+9.3} {:>+9.3} {:>+9.3} {:>+7.2} {:>+8.4}",
                    truncate_label(&label, 26),
                    ens.val.pearson_ic,
                    ens.test.pearson_ic,
                    ens.test.spearman_ic,
                    ens.test.nw_tstat,
                    ens.test.hit_rate * 100.0,
                    ens.test_edge.gross_edge_bps,
                    ens.test_edge.maker_upper_bound_bps,
                    ens.test_edge.taker_net_edge_bps,
                    ens.test_edge.taker_net_nw_tstat,
                    ens.stacking_lift_ic
                )?;
            }
            writeln!(
                f,
                "  * MkrUB = gross - 2*maker_fee (upper bound ignoring fill probability & adverse selection; TkrNet = gross - mean_spread - 2*taker_fee)"
            )?;

            if !primary.greedy.steps.is_empty() {
                writeln!(f)?;
                writeln!(
                    f,
                    "--- Greedy Forward Orthogonal Selection Path (Horizon={}ms) ---",
                    primary.horizon_ms
                )?;
                writeln!(
                    f,
                    "{:>4} {:<30} {:>8} {:<22} {:>8} {:>8} {:>8} {:>8}",
                    "Step", "Added Feature", "MaxCorr", "MostCorrWith", "ValIC", "Val_dIC", "TestIC", "Test_dIC"
                )?;
                writeln!(f, "{}", "-".repeat(104))?;
                for st in &primary.greedy.steps {
                    writeln!(
                        f,
                        "{:>4} {:<30} {:>8.3} {:<22} {:>+8.4} {:>+8.4} {:>+8.4} {:>+8.4}",
                        st.step,
                        truncate_label(&st.feature_name, 30),
                        st.max_abs_corr_with_selected,
                        truncate_label(st.most_correlated_selected.as_deref().unwrap_or("-"), 22),
                        st.val_ic,
                        st.val_delta_ic,
                        st.test_ic,
                        st.test_delta_ic
                    )?;
                }
            }

            if !primary.feature_weights.is_empty() {
                writeln!(f)?;
                writeln!(
                    f,
                    "--- Primary Stacked Feature Weights ({}, Horizon={}ms) ---",
                    primary.primary_ensemble_kind, primary.horizon_ms
                )?;
                for fw in primary.feature_weights.iter().take(12) {
                    writeln!(f, "  {:<34} {:>+10.5}", fw.name, fw.weight)?;
                }
            }
        }

        // Cross-horizon IC decay matrix (top 12 signals ranked by peak |Validation IC|).
        writeln!(f)?;
        writeln!(
            f,
            "--- OOS Test IC Decay Matrix (Top Signals Ranked by Peak |Val IC|) ---"
        )?;
        write!(f, "{:<32}", "Signal")?;
        for &h in &self.horizons_ms {
            write!(f, " {:>11}", format!("{h}ms"))?;
        }
        writeln!(f)?;
        writeln!(f, "{}", "-".repeat(32 + self.horizons_ms.len() * 12))?;
        for row in self.ic_decay_matrix.iter().take(12) {
            write!(f, "{:<32}", truncate_label(&row.name, 32))?;
            for pt in &row.points {
                write!(f, " {:>+11.4}", pt.test_ic)?;
            }
            writeln!(f)?;
        }

        // Top correlated feature pairs (redundancy check).
        if !self.top_correlated_pairs.is_empty() {
            writeln!(f)?;
            writeln!(f, "--- Top Correlated Signal Pairs (Train Redundancy) ---")?;
            for pair in self.top_correlated_pairs.iter().take(10) {
                writeln!(
                    f,
                    "  {:<30} <-> {:<30} r={:>+7.3}",
                    truncate_label(&pair.feature_a, 30),
                    truncate_label(&pair.feature_b, 30),
                    pair.train_corr
                )?;
            }
        }

        writeln!(f)?;
        writeln!(f, "=== Verdict ===")?;
        writeln!(f, "{}", self.verdict.summary)?;
        Ok(())
    }
}

fn fmt_lambda(v: f64) -> String {
    if v >= 1.0 && (v - v.round()).abs() < 1e-9 {
        format!("{:.0}", v)
    } else if v >= 0.01 {
        format!("{:.3}", v)
            .trim_end_matches('0')
            .trim_end_matches('.')
            .to_string()
    } else {
        format!("{:.0e}", v)
    }
}

fn truncate_label(s: &str, max_len: usize) -> String {
    if s.len() <= max_len {
        s.to_string()
    } else if max_len > 1 {
        format!("{}~", &s[..max_len - 1])
    } else {
        s[..max_len].to_string()
    }
}

#[cfg(test)]
mod parity_tests {
    use super::*;
    use crate::signal_model::{FeatureId, OnlineSignalFeatureTracker};
    use mm_core::{BookLevel, EventTimings, Price, SCALE};

    fn px(v: f64) -> i64 {
        Price::from_f64_checked(v).unwrap().raw()
    }

    /// Finding 5 behavioral parity test:
    /// Feeds ONE >200 Hz multi-venue synthetic tape containing:
    /// - BinanceFutures streaming at 250 Hz (4 ms cadence) with BookSnapshot + frequent deep L2
    ///   BookDeltas and real mid moves (exceeds 256 updates in <1.1s, exercising MidHistory dedup
    ///   and 500ms/2s lookback anchors),
    /// - BybitLinear active initially, then going stale (> max_quote_staleness_ms = 3_000 ms),
    ///   then recovering,
    /// - GateFutures target BBO + Trade + MarkFunding (including valid updates, stale decay past
    ///   mark_funding_max_age_ms = 4_000 ms, and an invalid zero mark_px frame),
    /// - A directional leader sweep trade triggering `fv_trade_through_active`,
    /// - Non-default staleness & half-life hyperparameters (`max_quote_staleness_ms = 3_000`,
    ///   `mark_funding_max_age_ms = 4_000`, `basis_halflife_ms = 12_000`, `vol_halflife_ms = 8_000`).
    ///
    /// Feeds the tape through BOTH `SignalMiner` and `OnlineSignalFeatureTracker::from_config(...)`,
    /// asserting EVERY base, optional (`funding_*`, `fv_*`), and per-leader feature matches within
    /// `1e-12` at EVERY grid sample timestamp.
    #[test]
    fn offline_miner_and_online_tracker_match_on_high_rate_tape_with_funding_and_stale_leader() {
        let sym = SymbolId(0);
        let target = VenueId::GateFutures;
        let fast_leader = VenueId::BinanceFutures;
        let stale_leader = VenueId::BybitLinear;

        let mut cfg = SignalMinerConfig::new(target, sym);
        cfg.sample_ms = 250;
        cfg.horizons_ms = vec![250, 500];
        cfg.embargo_ms = Some(1_000);
        cfg.max_quote_staleness_ms = 3_000;
        cfg.mark_funding_max_age_ms = 4_000;
        cfg.basis_halflife_ms = 12_000.0;
        cfg.vol_halflife_ms = 8_000.0;

        let feature_cfg = feature_config_from_miner(&cfg);
        let mut miner = SignalMiner::new(cfg).expect("valid SignalMinerConfig");
        let mut online = OnlineSignalFeatureTracker::from_config(target, sym, feature_cfg)
            .expect("valid OnlineSignalFeatureTracker");

        let base_ns: u64 = 10_000_000_000; // 10s monotonic epoch (wall == mono for exact grid)
        let mut events: Vec<NormalizedEvent> = Vec::new();
        let mut seq = 1u64;

        let make_timings = |ts_ns: u64, exch_lag_ns: i64| EventTimings {
            exchange_ts_ns: (ts_ns as i64) - exch_lag_ns,
            wire_recv_mono_ns: ts_ns,
            wire_recv_wall_ns: ts_ns as i64,
            parsed_mono_ns: ts_ns + 500,
            deduped_mono_ns: ts_ns + 700,
            winner_conn_id: 0,
        };

        // Seed BinanceFutures with an L2 BookSnapshot at t=0 so subsequent BookDeltas are seeded.
        events.push(NormalizedEvent {
            venue: fast_leader,
            symbol: sym,
            seq,
            timings: make_timings(base_ns, 1_000_000),
            payload: MarketEvent::BookSnapshot {
                bids: vec![
                    BookLevel::new(px(100.00), 10 * SCALE),
                    BookLevel::new(px(99.95), 20 * SCALE),
                ],
                asks: vec![
                    BookLevel::new(px(100.02), 10 * SCALE),
                    BookLevel::new(px(100.07), 20 * SCALE),
                ],
            },
        });
        seq += 1;

        // Build 12 seconds (12_000 ms) of multi-venue events:
        // - BinanceFutures: 250 Hz (every 4 ms -> 3,000 events, >500 events per 2s window!),
        //   alternating unchanged-mid deep L2 deltas and genuine mid moves every 80 ms.
        // - GateFutures: every 100 ms BBO + every 200 ms Trade + MarkFunding for t in [0..5s]
        //   and [10s..12s] (leaving a 5s gap so MarkFunding expires past 4_000 ms!).
        // - BybitLinear: every 200 ms BBO for t in [0..3s] and [8s..12s] (stale during [6s..8s]!).
        let mut fast_mid = 100.01_f64;
        let mut target_mid = 100.00_f64;

        for ms in (0u64..12_000).step_by(4) {
            let ts = base_ns + ms * 1_000_000;

            if ms > 0 {
                if ms % 80 == 0 {
                    // Genuine leader mid move every 80 ms (25 moves per 2s)
                    let dir = if (ms / 400) % 2 == 0 { 1.0 } else { -0.7 };
                    fast_mid *= 1.0 + dir * 2.5 * 1e-4;
                    events.push(NormalizedEvent {
                        venue: fast_leader,
                        symbol: sym,
                        seq,
                        timings: make_timings(ts, 1_000_000),
                        payload: MarketEvent::BookSnapshot {
                            bids: vec![
                                BookLevel::new(px(fast_mid - 0.01), 12 * SCALE),
                                BookLevel::new(px(fast_mid - 0.06), 25 * SCALE),
                            ],
                            asks: vec![
                                BookLevel::new(px(fast_mid + 0.01), 11 * SCALE),
                                BookLevel::new(px(fast_mid + 0.06), 25 * SCALE),
                            ],
                        },
                    });
                    seq += 1;
                } else {
                    // Deep L2 BookDelta that does NOT move the top-of-book mid (250 Hz stress!).
                    let deep_qty = (20 + (ms % 7) as i64) * SCALE;
                    events.push(NormalizedEvent {
                        venue: fast_leader,
                        symbol: sym,
                        seq,
                        timings: make_timings(ts, 1_000_000),
                        payload: MarketEvent::BookDelta {
                            side: Side::Bid,
                            price: px(fast_mid - 0.06),
                            qty: deep_qty,
                            is_last_in_batch: true,
                        },
                    });
                    seq += 1;
                }
            }

            if ms % 100 == 0 {
                target_mid += 0.25 * (fast_mid - target_mid);
                let obi_shift = if (ms / 500) % 2 == 0 { 3.0 } else { -2.5 };
                let exch_lag = if (4_000..6_000).contains(&ms) {
                    15_000_000 // 15 ms excess wire lag spike
                } else {
                    1_000_000
                };
                events.push(NormalizedEvent {
                    venue: target,
                    symbol: sym,
                    seq,
                    timings: make_timings(ts + 100_000, exch_lag),
                    payload: MarketEvent::Bbo {
                        bid_px: px(target_mid - 0.02),
                        bid_qty: ((10.0 + obi_shift) * SCALE as f64) as i64,
                        ask_px: px(target_mid + 0.02),
                        ask_qty: ((10.0 - obi_shift) * SCALE as f64) as i64,
                    },
                });
                seq += 1;
            }

            if ms % 200 == 0 {
                // Target trade
                events.push(NormalizedEvent {
                    venue: target,
                    symbol: sym,
                    seq,
                    timings: make_timings(ts + 200_000, 1_000_000),
                    payload: MarketEvent::Trade {
                        price: px(target_mid),
                        qty: 3 * SCALE,
                        aggressor_side: if (ms / 400) % 2 == 0 {
                            Side::Bid
                        } else {
                            Side::Ask
                        },
                        trade_id: seq,
                    },
                });
                seq += 1;

                // BybitLinear leader: active [0..3000ms] and [8000..12000ms], silent in between
                // so it goes stale past max_quote_staleness_ms = 3_000 ms during [6000..8000ms].
                if ms <= 3_000 || ms >= 8_000 {
                    let bybit_mid = fast_mid * (1.0 + 1.5 * 1e-4);
                    events.push(NormalizedEvent {
                        venue: stale_leader,
                        symbol: sym,
                        seq,
                        timings: make_timings(ts + 300_000, 1_000_000),
                        payload: MarketEvent::Bbo {
                            bid_px: px(bybit_mid - 0.01),
                            bid_qty: 8 * SCALE,
                            ask_px: px(bybit_mid + 0.01),
                            ask_qty: 9 * SCALE,
                        },
                    });
                    seq += 1;
                }
            }

            // Directional sweep trade on stale_leader (BybitLinear, whose BBO refreshes every
            // 200ms at 2400ms/2600ms) at t = 2_480 ms (strictly above its ask) to trigger
            // `fv_trade_through_active = true` at the t = 2_500 ms grid point.
            if ms == 2_480 {
                let bybit_ask_est = fast_mid * (1.0 + 1.5 * 1e-4) + 0.01;
                events.push(NormalizedEvent {
                    venue: stale_leader,
                    symbol: sym,
                    seq,
                    timings: make_timings(ts + 400_000, 500_000),
                    payload: MarketEvent::Trade {
                        price: px(bybit_ask_est + 0.08),
                        qty: 5 * SCALE,
                        aggressor_side: Side::Bid,
                        trade_id: seq,
                    },
                });
                seq += 1;
            }

            // Valid MarkFunding on target during [0..4s] and [10s..12s], plus an invalid zero
            // mark_px frame at t = 5_000 ms that both paths must reject and count.
            if ms % 1_000 == 0 && (ms <= 4_000 || ms >= 10_000) {
                let fund_bps = 1.5 + ((ms / 1_000) % 3) as f64 * 0.5;
                events.push(NormalizedEvent {
                    venue: target,
                    symbol: sym,
                    seq,
                    timings: make_timings(ts + 500_000, 1_000_000),
                    payload: MarketEvent::MarkFunding {
                        mark_px: px(target_mid * 1.0004),
                        index_px: px(target_mid),
                        funding_rate_e8: ((fund_bps * 1e-4) * SCALE as f64).round() as i64,
                        next_funding_ts_ns: (ts as i64) + 3_600_000_000_000,
                    },
                });
                seq += 1;
            } else if ms == 5_000 {
                events.push(NormalizedEvent {
                    venue: target,
                    symbol: sym,
                    seq,
                    timings: make_timings(ts + 500_000, 1_000_000),
                    payload: MarketEvent::MarkFunding {
                        mark_px: 0,
                        index_px: px(target_mid),
                        funding_rate_e8: 10_000,
                        next_funding_ts_ns: 0,
                    },
                });
                seq += 1;
            }
        }

        // 1. Feed all events to SignalMiner so we know the exact grid sample timestamps.
        for ev in &events {
            miner.on_event(ev);
        }
        assert!(
            miner.samples.len() >= 40,
            "expected >= 40 grid samples, got {}",
            miner.samples.len()
        );
        assert!(miner.diagnostics.rejected_events >= 1);

        // 2. Replay the exact same event stream through OnlineSignalFeatureTracker, taking a
        //    causal snapshot at each exact grid timestamp `sample.ts_ns` after applying all
        //    events with `ts <= sample.ts_ns` and strictly BEFORE any event with `ts > sample.ts_ns`
        //    (matching SignalMiner::flush_grid_before's `while t < ev_ts_ns`).
        let mut ev_idx = 0usize;
        let mut non_zero_ret_500 = 0usize;
        let mut non_zero_ret_2s = 0usize;
        let mut saw_funding_present = false;
        let mut saw_funding_stale = false;
        let mut saw_stale_bybit = false;
        let mut saw_trade_through = false;

        for (s_idx, sample) in miner.samples.iter().enumerate() {
            let t_ns = sample.ts_ns as u64;
            while ev_idx < events.len() && events[ev_idx].timings.wire_recv_mono_ns <= t_ns {
                let ev = &events[ev_idx];
                online.on_event(ev, ev.timings.wire_recv_mono_ns);
                ev_idx += 1;
            }
            let snap = online
                .snapshot(t_ns)
                .unwrap_or_else(|| panic!("online tracker returned None at sample {s_idx}"));

            // Assert all 13 base features match within 1e-12.
            for (bi, &name) in BASE_FEATURE_NAMES.iter().enumerate() {
                let fid = FeatureId::from_canonical_name(name).unwrap();
                let online_val = snap.get_feature(fid).expect("base feature must be Some");
                let miner_val = sample.base_features[bi];
                assert!(
                    (miner_val - online_val).abs() <= 1e-12,
                    "sample {s_idx} (t={t_ns}): base feature '{name}' mismatch: miner={miner_val}, online={online_val}"
                );
            }

            // Assert all 6 optional features (funding_* and fv_*) match in BOTH Option presence
            // and numerical value within 1e-12.
            for (oi, &name) in OPTIONAL_FEATURE_NAMES.iter().enumerate() {
                let fid = FeatureId::from_canonical_name(name).unwrap();
                let online_opt = snap.get_feature(fid);
                let miner_opt = sample.optional_features[oi];
                match (miner_opt, online_opt) {
                    (None, None) => {}
                    (Some(m), Some(o)) => assert!(
                        (m - o).abs() <= 1e-12,
                        "sample {s_idx} (t={t_ns}): optional feature '{name}' mismatch: miner={m}, online={o}"
                    ),
                    (m, o) => panic!(
                        "sample {s_idx} (t={t_ns}): optional feature '{name}' presence mismatch: miner={m:?}, online={o:?}"
                    ),
                }
            }

            if snap.funding_rate_bps.is_some() {
                saw_funding_present = true;
            } else {
                saw_funding_stale = true;
            }
            if snap.fv_trade_through_active == Some(true) {
                saw_trade_through = true;
            }

            // Assert all 4 per-leader features match for every discovered leader venue.
            for (l_slot, &leader_venue) in miner.leader_order.iter().enumerate() {
                let miner_lf = sample
                    .leader_features
                    .get(l_slot)
                    .copied()
                    .unwrap_or([0.0; LEADER_FEATURE_COUNT]);
                let online_lf = [
                    snap.get_feature(FeatureId::LeaderBasisDemeaned(leader_venue))
                        .unwrap(),
                    snap.get_feature(FeatureId::LeaderRet100ms(leader_venue))
                        .unwrap(),
                    snap.get_feature(FeatureId::LeaderRet500ms(leader_venue))
                        .unwrap(),
                    snap.get_feature(FeatureId::LeaderRet2s(leader_venue))
                        .unwrap(),
                ];
                for k in 0..LEADER_FEATURE_COUNT {
                    assert!(
                        (miner_lf[k] - online_lf[k]).abs() <= 1e-12,
                        "sample {s_idx} (t={t_ns}): leader {:?} col {k} mismatch: miner={}, online={}",
                        leader_venue,
                        miner_lf[k],
                        online_lf[k]
                    );
                }
                if leader_venue == fast_leader {
                    if online_lf[2].abs() > 1e-6 {
                        non_zero_ret_500 += 1;
                    }
                    if online_lf[3].abs() > 1e-6 {
                        non_zero_ret_2s += 1;
                    }
                }
                if leader_venue == stale_leader && !snap.leaders[stale_leader.as_u8() as usize].fresh
                {
                    saw_stale_bybit = true;
                }
            }
        }

        // Verify the test actually exercised every high-severity scenario!
        assert!(
            non_zero_ret_500 >= 20 && non_zero_ret_2s >= 20,
            "250 Hz leader must retain real 500ms and 2s lookback returns (got 500ms={non_zero_ret_500}, 2s={non_zero_ret_2s})"
        );
        assert!(saw_funding_present, "tape must exercise fresh MarkFunding");
        assert!(saw_funding_stale, "tape must exercise stale MarkFunding expiry");
        assert!(saw_stale_bybit, "tape must exercise stale leader fallback");
        assert!(
            saw_trade_through,
            "tape must exercise fv_trade_through_active from dedicated feature FV"
        );
        let online_diag = online.diagnostics();
        assert_eq!(online_diag.rejected_mark_funding_events, 1);
        assert!(online_diag.stale_leader_feature_fills > 0);
        assert_eq!(online_diag.mid_history_evictions, 0);
    }
}
