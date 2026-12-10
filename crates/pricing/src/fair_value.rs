use mm_core::{L2Book, MarketEvent, NormalizedEvent, Price, SCALE_F64, VenueId};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::features::{DEFAULT_MARK_FUNDING_MAX_AGE_MS, MarkFundingState};
use crate::ols::{OlsError, RankOneForgettingOls};

/// Maximum number of leader venues tracked by the online lead-lag regressor.
pub const MAX_LEAD_LAG_VENUES: usize = 8;

/// Bounded ring capacity for pending horizon samples awaiting maturation
/// (both online lead-lag RLS training and causal forward-error precision weighting).
const PENDING_RING_CAP: usize = 64;
const _: () = assert!(PENDING_RING_CAP.is_power_of_two());

/// Minimum matured samples before applying the online lead-lag adjustment.
const MIN_LEAD_LAG_SAMPLES: u64 = 16;

/// Minimum robust dispersion floor (in bps) used in MAD outlier gating so identical quotes
/// do not falsely reject tiny normal tick movements.
const MAD_FLOOR_BPS: f64 = 0.5;

/// Gaussian consistency factor converting MAD to standard deviation (`1 / Phi^-1(3/4)`).
const MAD_TO_SIGMA: f64 = 1.4826;

/// Default static reliability weight for long-tail venues (`VenueId::is_long_tail()`).
/// Tier-1 price-discovery leaders default to `1.0`, so even under `--venues all` (7 leaders vs
/// 11 long-tail venues) Tier-1 leaders retain a clear majority of consensus weight.
const DEFAULT_LONG_TAIL_WEIGHT: f64 = 0.2;

/// Variance floor (in bps^2, equivalent to 2.0 bps std) for adaptive inverse-variance precision
/// weighting `floor / (floor + half_spread_bps^2 + eff_err_var_bps2)`. Keeps tight Tier-1 venues
/// near `1.0` while aggressively downweighting wide-spread, noisy, or geographically lagged venues.
const PRECISION_VAR_FLOOR_BPS2: f64 = 4.0;

/// Lower floor on precision weight so venues recover smoothly after transient noise.
const PRECISION_WEIGHT_FLOOR: f64 = 0.05;

/// Time-based EWMA half-life (ns) for updating per-venue general cross-sectional excess
/// forecast-error variance `err_var_bps2` (`10s`). Keeps precision weights stable across isolated
/// 250ms lead moves while adapting within seconds to chronically noisy venues regardless of tick rate.
const ERR_VAR_HALFLIFE_NS: f64 = 10_000_000_000.0;

/// Active-time EWMA half-life (ns) for move/dislocation-conditioned lag error variance
/// `move_lag_var_bps2` (`2s` of discriminating cross-venue windows). Converges within ~10 real
/// moves (~2–3s of cumulative lag exposure) while staying calm across a single isolated move.
const MOVE_LAG_ACTIVE_HALFLIFE_NS: f64 = 2_000_000_000.0;

/// Slow calm-period decay half-life (ns) for `move_lag_var_bps2` (`60s`). Prevents calm
/// intervals from rapidly washing out a geographically distant venue's learned lag penalty
/// while still allowing recovery over minutes if network routing improves.
const MOVE_LAG_CALM_HALFLIFE_NS: f64 = 60_000_000_000.0;

/// Cross-sectional excess forecast error threshold (bps) above which a matured horizon sample
/// is discriminating (at least one venue lagged or bounced relative to the cleanest peer).
/// Samples below this threshold — including calm markets and unpredictable market-wide shocks
/// where all venues move together — never dilute `move_lag_var_bps2`.
const ACTIVE_EXCESS_THRESH_BPS: f64 = 1.5;

/// Maximum precision snapshot coalesce window (ns) (`5 ms`). Absorbs simultaneous batch arrivals
/// and sub-5ms intra-region jitter so venues processed second/third in event-loop order are never
/// falsely penalized as lagged, while preserving all real geographic lag (`>> 5 ms`).
const MAX_PRECISION_COALESCE_NS: u64 = 5_000_000;

/// Clamp on single-sample forward forecast error (in bps) fed into excess-error variance tracking
/// so one bad print meaningfully downweights a venue without causing numerical overflow.
const MAX_ERR_INNOVATION_BPS: f64 = 25.0;

/// Maximum unconfirmed single-leader dislocation (bps) allowed into RLS `lead_signal_bps`.
/// When only a single leader deviates by more than this without a second leader confirming,
/// treat it as a single-venue spike rather than a legitimate lead signal.
const MAX_SINGLE_LEADER_LEAD_BPS: f64 = 35.0;

/// Default forward maturation horizon (ms) for precision-error tracking when lead-lag RLS is disabled.
const DEFAULT_PRECISION_HORIZON_MS: u64 = 250;

/// Slow upward drift half-life (ns) for each venue's minimum-envelope wire-lag baseline (`600s` = 10 min).
/// Bounded downward snaps absorb normal network jitter in 1–2 packets while preventing a single
/// freak early clock glitch from poisoning the baseline for minutes; very slow bounded upward drift
/// (capped at `<= 0.5 ms/s`) tracks genuine NTP clock slew without absorbing 1–2 minute feed
/// congestion episodes.
const WIRE_LAG_BASELINE_HALFLIFE_NS: f64 = 600_000_000_000.0;

/// Compile-time guard: `active_venue_mask`, `fresh_mask`, and `extreme_outlier_mask` are `u32`.
const _: () = assert!(
    VenueId::COUNT <= 32,
    "FairValueEstimator u32 venue bitmasks require VenueId::COUNT <= 32"
);

/// Minimum fraction of the healthiest fresh Tier-1 venue's precision weight required for another
/// Tier-1 venue to count as a healthy peer when deciding whether to apply the 1-venue Byzantine
/// median cap. Relative (scale-invariant) so market-wide volatility never disables peer protection,
/// while a blown-out wide-spread Tier-1 (`prec = 0.05` vs `0.80`) cannot gang up with long-tail
/// venues to outvote the sole healthy Tier-1 leader.
const HEALTHY_PEER_MIN_REL_PRECISION: f64 = 0.25;

/// Maximum downward baseline snap (ns) per single packet (`50 ms`) so a lone corrupted early
/// exchange timestamp cannot poison `baseline_ns` by hundreds of milliseconds.
const WIRE_LAG_MAX_DOWN_SNAP_NS: i64 = 50_000_000;

/// Minimum fraction of a `> MAX_SINGLE_LEADER_LEAD_BPS` move that at least one other same-direction
/// leader must confirm before that leader's RLS feature is allowed to fire.
const LEADER_SPIKE_CONFIRM_FRAC: f64 = 0.25;

/// Sanity bound on raw `wire_recv_wall_ns - exchange_ts_ns` (1 hour, matching `mm-metrics`).
const MAX_PLAUSIBLE_WIRE_LAG_NS: i64 = 3_600_000_000_000;

/// Cap on tracked excess wire lag (60s).
const MAX_EXCESS_WIRE_LAG_NS: u64 = 60_000_000_000;

/// Maximum age (ns) for a fresh trade-through print (strictly outside a venue's own BBO)
/// to supersede a lagging BBO quote (`200 ms`).
const TRADE_LEAD_MAX_AGE_NS: u64 = 200_000_000;

/// Maximum timestamp skew (ns) between a venue and `target_venue` (and max excess wire lag on
/// either venue) allowed when updating rolling basis offsets (`100 ms`). Prevents lead-lag moves
/// during target-venue stalls or exchange congestion from contaminating `bias_bps`.
const BIAS_SYNC_MAX_SKEW_NS: u64 = 100_000_000;

/// Cross-venue dispersion ceiling (bps) above which ongoing `bias_bps` updates are paused so
/// chaotic multi-venue dislocations do not leak into slow basis estimates.
const BIAS_CALM_MAX_DISPERSION_BPS: f64 = 8.0;

/// Recent leader return ceiling (bps) above which ongoing `bias_bps` updates are paused so a
/// sharp leader breakout does not leak into basis even if the target venue keeps quoting at the
/// old price.
const BIAS_MAX_LEADER_MOTION_BPS: f64 = 3.0;

/// Cap on elapsed time (`dt_ns`) credited to a single `bias_bps` EWMA step (`500 ms`) so time
/// spent gated during a stall or breakout never produces a large catch-up jump on the first tick.
const BIAS_MAX_STEP_DT_NS: u64 = 500_000_000;

/// Huber clamp on per-tick basis innovation (bps) after initialization to bound slew rate.
const BIAS_HUBER_CLIP_BPS: f64 = 10.0;

/// Errors returned when configuring `FairValueEstimator`.
#[derive(Debug, Error, Clone, PartialEq)]
pub enum FairValueError {
    #[error("stale_halflife_ms must be finite and > 0, got {0}")]
    InvalidStaleHalflife(f64),
    #[error("max_age_ms must be > 0")]
    InvalidMaxAge,
    #[error("bias_halflife_ms must be finite and > 0, got {0}")]
    InvalidBiasHalflife(f64),
    #[error("max_bias_bps must be finite and in [0, 5000), got {0}")]
    InvalidMaxBias(f64),
    #[error("outlier_mad_mult must be finite and > 0, got {0}")]
    InvalidOutlierMadMult(f64),
    #[error("min_fresh_venues must be in 1..={max}, got {got}", max = VenueId::COUNT)]
    InvalidMinFreshVenues { got: u8 },
    #[error("lead_lag_horizon_ms must be > 0 when enabled")]
    InvalidLeadLagHorizon,
    #[error("venue weight must be finite and > 0, got {0}")]
    InvalidVenueWeight(f64),
    #[error(transparent)]
    Ols(#[from] OlsError),
}

/// Low-DOF configuration for the multi-venue fair-value & lead-lag estimator (9 parameters).
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct FairValueConfig {
    /// Target venue being quoted (its own basis is 0 bps by definition).
    pub target_venue: VenueId,
    /// Exponential staleness decay half-life in milliseconds (`w = 2^(-age_ms / stale_halflife_ms)`).
    pub stale_halflife_ms: f64,
    /// Hard staleness cutoff in milliseconds; venues older than this are dropped.
    pub max_age_ms: u64,
    /// EWMA half-life in milliseconds for per-venue static basis removal vs `target_venue`.
    pub bias_halflife_ms: f64,
    /// Hard clamp on per-venue static bias magnitude in bps (prevents spikes poisoning bias).
    pub max_bias_bps: f64,
    /// MAD multiplier for outlier rejection (`|dev_bps| > outlier_mad_mult * max(1.4826 * MAD, 0.5)`).
    pub outlier_mad_mult: f64,
    /// Minimum fresh venues required to emit a `FairValueEstimate`.
    pub min_fresh_venues: u8,
    /// Optional lead-lag forecast horizon in milliseconds (`None` disables online lead-lag OLS).
    pub lead_lag_horizon_ms: Option<u64>,
    /// Forgetting factor `lambda in (0, 1]` for the online lead-lag `RankOneForgettingOls`.
    pub lead_lag_forgetting: f64,
}

impl FairValueConfig {
    /// Sensible low-DOF defaults targeting `target_venue`.
    pub fn for_target(target_venue: VenueId) -> Self {
        Self {
            target_venue,
            stale_halflife_ms: 500.0,
            max_age_ms: 2_000,
            bias_halflife_ms: 15_000.0,
            max_bias_bps: 100.0,
            outlier_mad_mult: 3.5,
            min_fresh_venues: 2,
            lead_lag_horizon_ms: Some(250),
            lead_lag_forgetting: 0.995,
        }
    }

    pub fn validate(&self) -> Result<(), FairValueError> {
        if !self.stale_halflife_ms.is_finite() || self.stale_halflife_ms <= 0.0 {
            return Err(FairValueError::InvalidStaleHalflife(self.stale_halflife_ms));
        }
        if self.max_age_ms == 0 {
            return Err(FairValueError::InvalidMaxAge);
        }
        if !self.bias_halflife_ms.is_finite() || self.bias_halflife_ms <= 0.0 {
            return Err(FairValueError::InvalidBiasHalflife(self.bias_halflife_ms));
        }
        if !self.max_bias_bps.is_finite() || self.max_bias_bps < 0.0 || self.max_bias_bps >= 5_000.0
        {
            return Err(FairValueError::InvalidMaxBias(self.max_bias_bps));
        }
        if !self.outlier_mad_mult.is_finite() || self.outlier_mad_mult <= 0.0 {
            return Err(FairValueError::InvalidOutlierMadMult(self.outlier_mad_mult));
        }
        if self.min_fresh_venues == 0 || (self.min_fresh_venues as usize) > VenueId::COUNT {
            return Err(FairValueError::InvalidMinFreshVenues {
                got: self.min_fresh_venues,
            });
        }
        if let Some(h) = self.lead_lag_horizon_ms
            && h == 0
        {
            return Err(FairValueError::InvalidLeadLagHorizon);
        }
        if !self.lead_lag_forgetting.is_finite()
            || self.lead_lag_forgetting <= 0.0
            || self.lead_lag_forgetting > 1.0
        {
            return Err(FairValueError::Ols(OlsError::InvalidForgettingFactor(
                self.lead_lag_forgetting,
            )));
        }
        Ok(())
    }
}

/// Output snapshot emitted by `FairValueEstimator`.
///
/// Every floating-point field is guaranteed finite and prices satisfy
/// `0 < fair_bid_e8 <= fair_mid_e8 <= fair_ask_e8`.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct FairValueEstimate {
    pub fair_mid_e8: i64,
    pub fair_bid_e8: i64,
    pub fair_ask_e8: i64,
    /// Instantaneous fair-mid dislocation vs `target_venue` mid in bps (`(fair - target)/target * 1e4`).
    pub target_bias_bps: f64,
    /// Robust cross-venue dispersion (`1.4826 * weighted MAD`) in bps across fresh venues.
    pub dispersion_bps: f64,
    /// Composite estimation uncertainty in bps (dispersion + spread + OLS residual, scaled by freshness).
    pub uncertainty_bps: f64,
    /// Count of fresh venues within `max_age_ms` participating in consensus.
    pub fresh_venue_count: u8,
    /// Online lead-lag forecast adjustment in bps added to consensus mid.
    pub lead_signal_bps: f64,
    /// Monotonic timestamp (ns) at which this estimate was evaluated.
    pub computed_mono_ns: u64,
}

/// Per-venue live diagnostics exported by [`FairValueEstimator`].
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct VenueFairValueDiagnostics {
    pub venue: VenueId,
    /// Quote-stream excess transit delay above baseline (ns).
    pub excess_wire_lag_ns: u64,
    /// Whether the quote stream has supplied at least one plausible `exchange_ts_ns`.
    pub wire_lag_initialized: bool,
    /// Move/dislocation-conditioned excess forecast-error variance in bps^2.
    pub move_lag_var_bps2: f64,
    /// General cross-sectional excess forecast-error variance in bps^2.
    pub err_var_bps2: f64,
    /// Inverse-variance precision weight in `[0.05, 1.0]`.
    pub precision_weight: f64,
    /// Rolling static basis offset vs target venue in bps.
    pub bias_bps: f64,
    /// True when a fresh directional trade-through print currently supersedes this venue's BBO.
    pub trade_through_active: bool,
    /// Latest fresh funding rate in bps (`None` when unobserved or stale).
    pub funding_rate_bps: Option<f64>,
    /// Latest fresh `(mark_px - mid_px) / mid_px * 10_000` in bps (`None` when unobserved or stale).
    pub mark_vs_mid_bps: Option<f64>,
}

/// Live aggregate + target-venue diagnostics exported by [`FairValueEstimator`] for
/// [`crate::FeatureExtractor`], [`crate::SignalMiner`], and regime gating.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct FairValueDiagnostics {
    /// Cross-venue robust dispersion (`1.4826 * weighted MAD`) in bps (`None` if no fresh estimate).
    pub dispersion_bps: Option<f64>,
    /// Composite estimation uncertainty in bps (`None` if no fresh estimate).
    pub uncertainty_bps: Option<f64>,
    /// Target venue dislocation vs fair mid in bps (`None` if no fresh estimate).
    pub target_bias_bps: Option<f64>,
    /// Online lead-lag adjustment in bps (`None` if no fresh estimate).
    pub lead_signal_bps: Option<f64>,
    /// Count of fresh venues participating in the latest consensus estimate.
    pub fresh_venue_count: u8,
    /// Target venue excess quote wire lag (ns), `None` if target omits `exchange_ts_ns` or has no BBO.
    pub excess_wire_lag_ns: Option<u64>,
    /// Target venue move-conditioned lag error variance (bps^2), `None` if target has no valid book.
    pub move_lag_var_bps2: Option<f64>,
    /// Maximum `move_lag_var_bps2` across fresh non-target leaders (`None` if no fresh leaders).
    pub max_leader_move_lag_var_bps2: Option<f64>,
    /// True if any fresh non-target leader currently has an active directional trade-through override.
    pub trade_through_active: bool,
    /// Number of fresh non-target leaders currently in active trade-through override.
    pub active_trade_through_venues: u8,
}

/// Per-stream minimum-envelope wire-lag tracker (kept separate for quotes vs trades so feeds
/// whose quotes omit `exchange_ts_ns` never inherit trade-stream lag).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct WireLagTracker {
    /// Minimum-envelope baseline for signed `wire_recv_wall_ns - exchange_ts_ns` (absorbs static clock skew).
    pub baseline_ns: i64,
    pub initialized: bool,
    pub last_mono_ns: u64,
    /// Excess wire transit delay above baseline (`>= 0`, `0` when stream omits `exchange_ts_ns`).
    pub excess_ns: u64,
}

impl WireLagTracker {
    #[inline]
    const fn new() -> Self {
        Self {
            baseline_ns: 0,
            initialized: false,
            last_mono_ns: 0,
            excess_ns: 0,
        }
    }

    /// Updates the wire-lag tracker from `(exchange_ts_ns, wall_ns)`.
    /// Returns `false` if the raw lag exceeded `MAX_PLAUSIBLE_WIRE_LAG_NS` (implausible clock jump).
    #[inline]
    fn update(
        &mut self,
        exchange_ts_ns: i64,
        wall_ns: i64,
        now_ns: u64,
        inv_neg_wire_lag_hl_ns: f64,
    ) -> bool {
        if exchange_ts_ns <= 0 || wall_ns <= 0 {
            // Stream omitted exchange timestamp on this event; never fabricate or retain stale lag.
            self.excess_ns = 0;
            return true;
        }
        let raw_lag_ns = wall_ns.saturating_sub(exchange_ts_ns);
        if raw_lag_ns.abs() > MAX_PLAUSIBLE_WIRE_LAG_NS {
            return false;
        }
        if !self.initialized {
            self.baseline_ns = raw_lag_ns;
            self.initialized = true;
            self.last_mono_ns = now_ns;
            self.excess_ns = 0;
            return true;
        }
        if raw_lag_ns <= self.baseline_ns {
            // Cap single-packet downward snap to WIRE_LAG_MAX_DOWN_SNAP_NS so one early clock
            // glitch cannot poison the baseline by hundreds of milliseconds.
            let drop_ns = self.baseline_ns.saturating_sub(raw_lag_ns);
            self.baseline_ns = self
                .baseline_ns
                .saturating_sub(drop_ns.min(WIRE_LAG_MAX_DOWN_SNAP_NS));
            self.last_mono_ns = now_ns;
            self.excess_ns = 0;
            return true;
        }

        let excess_u64 =
            (raw_lag_ns.saturating_sub(self.baseline_ns) as u64).min(MAX_EXCESS_WIRE_LAG_NS);
        self.excess_ns = excess_u64;

        let dt_ns = now_ns.saturating_sub(self.last_mono_ns);
        if dt_ns > 0 {
            let alpha = (1.0 - decay_half_life(dt_ns, inv_neg_wire_lag_hl_ns)).clamp(0.0, 0.05);
            // Cap upward drift to <= 0.5 ms/s (500 ppm) so real NTP clock slew is tracked while
            // multi-minute exchange congestion cannot be absorbed into the baseline.
            let max_drift_ns = (dt_ns / 2_000).min(i64::MAX as u64) as i64;
            let step = (((excess_u64.min(50_000_000) as f64) * alpha).round() as i64)
                .min(max_drift_ns);
            if step > 0 {
                self.baseline_ns = self.baseline_ns.saturating_add(step);
                self.last_mono_ns = now_ns;
            }
        }
        true
    }
}

/// Per-venue latest top-of-book, trade, timing, wire-lag, precision, and rolling basis state.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct VenueBookState {
    pub venue: VenueId,
    pub bid_px_e8: i64,
    pub bid_qty_e8: i64,
    pub ask_px_e8: i64,
    pub ask_qty_e8: i64,
    pub mid_px_e8: i64,
    pub microprice_f64: f64,
    /// Last effective price used for `recent_return_bps` (shared between BBO and trade-through
    /// updates so a sweep trade followed by a BBO refresh is never double-counted).
    pub last_priced_px_f64: f64,
    pub last_trade_px_e8: Option<i64>,
    pub last_trade_side: Option<mm_core::Side>,
    pub last_trade_exchange_ts_ns: i64,
    pub last_trade_mono_ns: u64,
    pub exchange_ts_ns: i64,
    pub wire_recv_mono_ns: u64,
    /// Quote-stream minimum-envelope wire-lag tracker (used for BBO staleness & bias gating).
    pub bbo_wire_lag: WireLagTracker,
    /// Trade-stream minimum-envelope wire-lag tracker (isolated from quote stream).
    pub trade_wire_lag: WireLagTracker,
    /// Convenience mirror of `bbo_wire_lag.excess_ns` (quote-stream excess wire lag in ns).
    pub excess_wire_lag_ns: u64,
    /// Causal time-decayed EWMA squared cross-sectional excess forecast error
    /// `max(|e_i| - min_j |e_j|, 0)^2` in bps^2.
    pub err_var_bps2: f64,
    /// Move/dislocation-conditioned excess forecast-error variance in bps^2. Updates on
    /// discriminating cross-venue windows (`max_excess >= 1.5 bps`) and decays slowly (`60s`
    /// half-life) during calm intervals so geographically lagged venues stay downweighted across
    /// calm pauses without hardcoding regions or relying on raw exchange timestamps.
    pub move_lag_var_bps2: f64,
    pub err_var_last_mono_ns: u64,
    /// Rolling EWMA bias `(venue_mid - target_mid) / target_mid * 10_000` in bps.
    pub bias_bps: f64,
    pub bias_initialized: bool,
    pub bias_last_mono_ns: u64,
    /// Decayed short-horizon price return in bps used to separate active movers from passive laggards.
    pub recent_return_bps: f64,
    pub recent_return_mono_ns: u64,
    /// Stack-allocated top-10 L2 order book for `BookSnapshot` + `BookDelta` feeds (zero heap allocation).
    pub book: L2Book<10>,
}

/// Fast inline `2^x` for `x <= 0.0` using exact integer-exponent bit construction + degree-10
/// Estrin Taylor polynomial on `|u| <= ln(2)/2 ≈ 0.3466` (max relative error `< 3e-13` vs `libm::exp2`,
/// zero C-ABI calls or register spills on the hot path).
#[inline(always)]
fn fast_exp2_neg(x: f64) -> f64 {
    if x.is_nan() {
        return 0.0;
    }
    if x >= 0.0 {
        return 1.0;
    }
    if x <= -1022.0 {
        return 0.0;
    }
    let k = x.round();
    let f = x - k;
    let u = f * std::f64::consts::LN_2;
    let u2 = u * u;
    let u4 = u2 * u2;

    // Estrin evaluation of sum_{n=0}^{10} u^n / n!
    let c01 = 1.0 + u;
    let c23 = 0.5 + u * (1.0 / 6.0);
    let c45 = (1.0 / 24.0) + u * (1.0 / 120.0);
    let c67 = (1.0 / 720.0) + u * (1.0 / 5_040.0);
    let c89 = (1.0 / 40_320.0) + u * (1.0 / 362_880.0);
    let c10 = 1.0 / 3_628_800.0;

    let p03 = c01 + u2 * c23;
    let p47 = c45 + u2 * c67;
    let p810 = c89 + u2 * c10;
    let poly = p03 + u4 * (p47 + u4 * p810);

    let pow2_k = f64::from_bits(((k as i64 + 1023) as u64) << 52);
    pow2_k * poly
}

/// Fast exact base-2 exponential decay `0.5^(dt_ns / halflife_ns) == 2^(-dt_ns / halflife_ns)`.
#[inline(always)]
fn decay_half_life(dt_ns: u64, inv_neg_halflife_ns: f64) -> f64 {
    if dt_ns == 0 {
        1.0
    } else {
        fast_exp2_neg(dt_ns as f64 * inv_neg_halflife_ns)
    }
}

/// Computes bounded inverse-variance precision weight in `[PRECISION_WEIGHT_FLOOR, 1.0]`
/// from quote half-spread and realized forward forecast error variance.
#[inline(always)]
fn compute_precision_weight(half_spread_bps: f64, err_var_bps2: f64) -> f64 {
    let hs = half_spread_bps.max(0.0);
    let ev = err_var_bps2.max(0.0);
    let denom = PRECISION_VAR_FLOOR_BPS2 + hs * hs + ev;
    (PRECISION_VAR_FLOOR_BPS2 / denom).clamp(PRECISION_WEIGHT_FLOOR, 1.0)
}

impl VenueBookState {
    #[inline]
    const fn empty(venue: VenueId) -> Self {
        Self {
            venue,
            bid_px_e8: 0,
            bid_qty_e8: 0,
            ask_px_e8: 0,
            ask_qty_e8: 0,
            mid_px_e8: 0,
            microprice_f64: 0.0,
            last_priced_px_f64: 0.0,
            last_trade_px_e8: None,
            last_trade_side: None,
            last_trade_exchange_ts_ns: 0,
            last_trade_mono_ns: 0,
            exchange_ts_ns: 0,
            wire_recv_mono_ns: 0,
            bbo_wire_lag: WireLagTracker::new(),
            trade_wire_lag: WireLagTracker::new(),
            excess_wire_lag_ns: 0,
            err_var_bps2: 0.0,
            move_lag_var_bps2: 0.0,
            err_var_last_mono_ns: 0,
            bias_bps: 0.0,
            bias_initialized: false,
            bias_last_mono_ns: 0,
            recent_return_bps: 0.0,
            recent_return_mono_ns: 0,
            book: L2Book::new(),
        }
    }

    #[inline]
    fn has_valid_book(&self) -> bool {
        self.bid_px_e8 > 0
            && self.ask_px_e8 > 0
            && self.bid_px_e8 <= self.ask_px_e8
            && self.mid_px_e8 > 0
            && self.microprice_f64.is_finite()
            && self.microprice_f64 > 0.0
    }

    #[inline]
    fn half_spread_bps(&self) -> f64 {
        let mid = self.mid_px_e8 as f64;
        if mid <= 0.0 {
            return 0.0;
        }
        let half = 0.5 * (self.ask_px_e8 - self.bid_px_e8) as f64;
        ((half / mid) * 10_000.0).max(0.0)
    }

    #[inline]
    fn decayed_return_bps(
        &self,
        now_mono_ns: u64,
        inv_neg_horizon_ns: f64,
        max_return_age_ns: u64,
    ) -> f64 {
        if self.recent_return_mono_ns == 0 || !self.recent_return_bps.is_finite() {
            return 0.0;
        }
        let dt_ns = now_mono_ns.saturating_sub(self.recent_return_mono_ns);
        if dt_ns > max_return_age_ns {
            return 0.0;
        }
        self.recent_return_bps * decay_half_life(dt_ns, inv_neg_horizon_ns)
    }

    /// Returns `(effective_price_f64, effective_age_ns)` incorporating:
    /// 1. Quote-stream `bbo_wire_lag.excess_ns` added to local BBO age (never trade-stream lag).
    /// 2. Fresh directional trade-through prints (`Bid && trade_px > ask_px` or `Ask && trade_px < bid_px`)
    ///    strictly when:
    ///    - `allow_trade_override` is true (disabled for `target_venue` to prevent self-fill feedback),
    ///    - the underlying BBO is itself still fresh (`bbo_eff_age_ns <= max_age_ns`),
    ///    - the trade is causally newer than the BBO (by `exchange_ts_ns` when both streams carry
    ///      exchange timestamps, falling back to local `mono_ns` arrival order otherwise),
    ///    - trade effective age is within `TRADE_LEAD_MAX_AGE_NS`.
    #[inline]
    fn effective_price_age_and_trade_through(
        &self,
        now_mono_ns: u64,
        max_age_ns: u64,
        allow_trade_override: bool,
    ) -> (f64, u64, bool) {
        let bbo_eff_age_ns = now_mono_ns
            .saturating_sub(self.wire_recv_mono_ns)
            .saturating_add(self.bbo_wire_lag.excess_ns);

        if allow_trade_override
            && bbo_eff_age_ns <= max_age_ns
            && let (Some(trade_px_e8), Some(side)) = (self.last_trade_px_e8, self.last_trade_side)
        {
            let trade_is_newer = if self.last_trade_exchange_ts_ns > 0 && self.exchange_ts_ns > 0 {
                self.last_trade_exchange_ts_ns >= self.exchange_ts_ns
            } else {
                self.last_trade_mono_ns > self.wire_recv_mono_ns
            };
            let directional_sweep = match side {
                mm_core::Side::Bid => trade_px_e8 > self.ask_px_e8,
                mm_core::Side::Ask => trade_px_e8 < self.bid_px_e8,
            };
            if trade_is_newer && directional_sweep {
                let trade_eff_age_ns = now_mono_ns
                    .saturating_sub(self.last_trade_mono_ns)
                    .saturating_add(self.trade_wire_lag.excess_ns);
                if trade_eff_age_ns <= TRADE_LEAD_MAX_AGE_NS {
                    return ((trade_px_e8 as f64) / SCALE_F64, trade_eff_age_ns, true);
                }
            }
        }
        (self.microprice_f64, bbo_eff_age_ns, false)
    }

    #[inline]
    fn effective_price_and_age_ns(
        &self,
        now_mono_ns: u64,
        max_age_ns: u64,
        allow_trade_override: bool,
    ) -> (f64, u64) {
        let (px, age, _) =
            self.effective_price_age_and_trade_through(now_mono_ns, max_age_ns, allow_trade_override);
        (px, age)
    }

    /// Returns `true` when a fresh directional trade-through print currently supersedes this
    /// venue's BBO at `now_mono_ns`.
    #[inline]
    pub fn is_trade_through_active(
        &self,
        now_mono_ns: u64,
        max_age_ns: u64,
        allow_trade_override: bool,
    ) -> bool {
        self.effective_price_age_and_trade_through(now_mono_ns, max_age_ns, allow_trade_override).2
    }
}

/// Compact L1-resident hot-path mirror of the fields read by `compute_consensus` and
/// `build_lead_features` for each venue (56 bytes — fits in one 64-byte cache line).
/// Avoids striding across the ~11 KB `[Option<VenueBookState>; VenueId::COUNT]` array (which embeds
/// a 344-byte `L2Book<10>` per venue) on every `estimate_at` / `on_event` call.
#[derive(Debug, Clone, Copy, Default)]
struct HotVenueQuote {
    microprice_f64: f64,
    /// Precomputed `1.0 / (1.0 + bias_bps * 1e-4)` to replace per-venue f64 division with multiply.
    bias_inv_factor: f64,
    wire_recv_mono_ns: u64,
    bbo_excess_lag_ns: u64,
    recent_return_bps: f64,
    recent_return_mono_ns: u64,
    has_valid_book: bool,
    /// True only when a non-target venue has a directional sweep trade newer than its BBO.
    /// False on >99% of ticks, letting `compute_consensus` and `build_lead_features` skip
    /// touching `VenueBookState`.
    has_active_sweep_trade: bool,
}

impl HotVenueQuote {
    #[inline(always)]
    fn decayed_return_bps(
        &self,
        now_mono_ns: u64,
        inv_neg_horizon_ns: f64,
        max_return_age_ns: u64,
    ) -> f64 {
        if self.recent_return_mono_ns == 0 || !self.recent_return_bps.is_finite() {
            return 0.0;
        }
        let dt_ns = now_mono_ns.saturating_sub(self.recent_return_mono_ns);
        if dt_ns > max_return_age_ns {
            return 0.0;
        }
        self.recent_return_bps * decay_half_life(dt_ns, inv_neg_horizon_ns)
    }
}

#[derive(Debug, Clone, Copy)]
struct FreshSample {
    venue: VenueId,
    adj_px: f64,
    /// Full weight used for Step 3 inlier mean and Kish `N_eff`.
    weight: f64,
    quality_weight: f64,
}

#[derive(Debug, Clone, Copy)]
struct ConsensusSnapshot {
    consensus_px: f64,
    sigma_mad_bps: f64,
    /// Scale-invariant effective sample size `(sum w)^2 / sum(w^2) * avg_freshness` for `uncertainty_bps`.
    effective_weight: f64,
    base_half_spread_bps: f64,
    fresh_count: usize,
    target_microprice: Option<f64>,
    /// Bitmask of fresh venues included at snapshot time (`bit idx == 1`).
    fresh_mask: u32,
    /// Bitmask of venues exceeding `max_bias_bps` deviation from weighted median (leader spike mask).
    extreme_outlier_mask: u32,
    /// Signed deviation `(adj_px_i - consensus_px) / consensus_px * 1e4` per venue (for forward error tracking).
    signed_dev_bps: [f32; VenueId::COUNT],
}

#[derive(Debug, Clone, Copy)]
struct PendingHorizonSample {
    mono_ns: u64,
    consensus_px_f64: f64,
    /// Post-coalesce consensus price used strictly for cross-sectional precision evaluation
    /// (decoupled from `consensus_px_f64` so RLS training keeps the exact instantaneous snapshot).
    prec_consensus_px_f64: f64,
    x: [f64; MAX_LEAD_LAG_VENUES],
    active_dims: usize,
    train_ols: bool,
    update_precision: bool,
    fresh_count: u8,
    fresh_mask: u32,
    venue_dev_bps: [f32; VenueId::COUNT],
}

impl Default for PendingHorizonSample {
    fn default() -> Self {
        Self {
            mono_ns: 0,
            consensus_px_f64: 0.0,
            prec_consensus_px_f64: 0.0,
            x: [0.0; MAX_LEAD_LAG_VENUES],
            active_dims: 0,
            train_ols: false,
            update_precision: false,
            fresh_count: 0,
            fresh_mask: 0,
            venue_dev_bps: [0.0; VenueId::COUNT],
        }
    }
}

/// Robust multi-venue fair-value estimator with:
/// - Tier-aware static weights (`!VenueId::is_long_tail()` leaders vs long-tail venues),
/// - Vantage-aware, move-conditioned cross-sectional excess-error precision weighting
///   (`spread^2 + max(err_var, move_lag_var)`), keeping precision stable under market-wide
///   volatility while downweighting geographically lagged and noisy venues across calm pauses,
/// - Per-stream feed-latency-aware staleness decay (`local_age + excess_wire_lag`),
/// - Causal, directional fresh trade-through acceleration when a sweep trade leads its venue's BBO,
/// - Sync-, motion-, and calm-regime-gated EWMA per-venue basis removal,
/// - Weighted median (with 1-venue Byzantine breakdown protection) + MAD outlier rejection -> inlier weighted mean,
/// - Coalesced online Sherman-Morrison RLS forecasting future multi-venue consensus returns from
///   active-mover unreflected leader dislocations (bounded by the moved-leader envelope).
///
/// Stack-backed per-venue state (`[Option<VenueBookState>; VenueId::COUNT]`) and bounded ring
/// buffers ensure zero heap allocations on the hot path.
#[derive(Debug, Clone)]
pub struct FairValueEstimator {
    config: FairValueConfig,
    /// Precomputed constants avoiding per-tick divisions in `exp2` half-life decay.
    max_age_ns: u64,
    horizon_ns: u64,
    min_lead_enqueue_interval_ns: u64,
    min_precision_enqueue_interval_ns: u64,
    precision_coalesce_ns: u64,
    inv_neg_stale_hl_ns: f64,
    inv_neg_bias_hl_ns: f64,
    inv_neg_lead_horizon_ns: f64,
    inv_neg_wire_lag_hl_ns: f64,
    inv_neg_err_var_hl_ns: f64,
    inv_neg_move_lag_active_hl_ns: f64,
    inv_neg_move_lag_calm_hl_ns: f64,
    venues: [Option<VenueBookState>; VenueId::COUNT],
    /// Cold per-venue mark/index/funding state (separate from `hot_quotes` to keep L1 footprint small).
    mark_funding: [MarkFundingState; VenueId::COUNT],
    mark_funding_max_age_ns: u64,
    /// Compact hot-path quote mirror kept in sync with `venues` for L1 cache locality.
    hot_quotes: [HotVenueQuote; VenueId::COUNT],
    /// Bitmask of populated venues (`bit i == 1` iff `venues[i].is_some()`) for O(active) scans.
    active_venue_mask: u32,
    /// Cached `half_spread_bps` per venue updated on ingest to avoid divisions during `estimate_at`.
    half_spreads_bps: [f64; VenueId::COUNT],
    base_weights: [f64; VenueId::COUNT],
    /// Cached `precision_weight` per venue (`floor / (floor + spread^2 + err_var)` in `[0.05, 1.0]`).
    precision_weights: [f64; VenueId::COUNT],
    /// Cached `base_weights[i] * precision_weights[i]` per venue.
    base_times_prec: [f64; VenueId::COUNT],
    /// Maps `VenueId::as_u8()` to leader slot `0..MAX_LEAD_LAG_VENUES` (`None` if not registered).
    leader_slot: [Option<usize>; VenueId::COUNT],
    leader_venues: [Option<VenueId>; MAX_LEAD_LAG_VENUES],
    active_leaders: usize,
    lead_lag_ols: RankOneForgettingOls<MAX_LEAD_LAG_VENUES>,
    pending: [PendingHorizonSample; PENDING_RING_CAP],
    pending_head: usize,
    pending_len: usize,
    last_lead_enqueue_ns: u64,
    last_precision_enqueue_ns: u64,
    last_estimate: Option<FairValueEstimate>,
    rejected_events: u64,
    dropped_lead_samples: u64,
    expired_horizon_samples: u64,
}

impl FairValueEstimator {
    pub fn new(config: FairValueConfig) -> Result<Self, FairValueError> {
        config.validate()?;
        let lead_lag_ols = RankOneForgettingOls::new(config.lead_lag_forgetting, 1e-2)?;
        let horizon_ms = config
            .lead_lag_horizon_ms
            .unwrap_or(DEFAULT_PRECISION_HORIZON_MS);
        let horizon_ns = horizon_ms.saturating_mul(1_000_000);
        // Rate-limited to <= 25 RLS samples + <= 10 precision-only samples (~35 max per horizon),
        // fitting comfortably inside the 64-slot ring buffer at any tick rate.
        let min_lead_enqueue_interval_ns = (horizon_ns / 25).max(1_000_000);
        let min_precision_enqueue_interval_ns = (horizon_ns / 10).max(5_000_000);
        let precision_coalesce_ns =
            (min_precision_enqueue_interval_ns / 5).min(MAX_PRECISION_COALESCE_NS);

        let mut base_weights = [1.0; VenueId::COUNT];
        for v in VenueId::ALL {
            if v.is_long_tail() {
                base_weights[v.as_u8() as usize] = DEFAULT_LONG_TAIL_WEIGHT;
            }
        }

        Ok(Self {
            config,
            max_age_ns: config.max_age_ms.saturating_mul(1_000_000),
            horizon_ns,
            min_lead_enqueue_interval_ns,
            min_precision_enqueue_interval_ns,
            precision_coalesce_ns,
            inv_neg_stale_hl_ns: -1.0 / (config.stale_halflife_ms * 1_000_000.0),
            inv_neg_bias_hl_ns: -1.0 / (config.bias_halflife_ms * 1_000_000.0),
            inv_neg_lead_horizon_ns: -1.0 / (horizon_ms as f64 * 1_000_000.0),
            inv_neg_wire_lag_hl_ns: -1.0 / WIRE_LAG_BASELINE_HALFLIFE_NS,
            inv_neg_err_var_hl_ns: -1.0 / ERR_VAR_HALFLIFE_NS,
            inv_neg_move_lag_active_hl_ns: -1.0 / MOVE_LAG_ACTIVE_HALFLIFE_NS,
            inv_neg_move_lag_calm_hl_ns: -1.0 / MOVE_LAG_CALM_HALFLIFE_NS,
            venues: [None; VenueId::COUNT],
            mark_funding: [MarkFundingState::new(); VenueId::COUNT],
            mark_funding_max_age_ns: DEFAULT_MARK_FUNDING_MAX_AGE_MS.saturating_mul(1_000_000),
            hot_quotes: [HotVenueQuote {
                microprice_f64: 0.0,
                bias_inv_factor: 1.0,
                wire_recv_mono_ns: 0,
                bbo_excess_lag_ns: 0,
                recent_return_bps: 0.0,
                recent_return_mono_ns: 0,
                has_valid_book: false,
                has_active_sweep_trade: false,
            }; VenueId::COUNT],
            active_venue_mask: 0,
            half_spreads_bps: [0.0; VenueId::COUNT],
            base_weights,
            precision_weights: [1.0; VenueId::COUNT],
            base_times_prec: base_weights,
            leader_slot: [None; VenueId::COUNT],
            leader_venues: [None; MAX_LEAD_LAG_VENUES],
            active_leaders: 0,
            lead_lag_ols,
            pending: [PendingHorizonSample::default(); PENDING_RING_CAP],
            pending_head: 0,
            pending_len: 0,
            last_lead_enqueue_ns: 0,
            last_precision_enqueue_ns: 0,
            last_estimate: None,
            rejected_events: 0,
            dropped_lead_samples: 0,
            expired_horizon_samples: 0,
        })
    }

    #[inline]
    pub const fn config(&self) -> &FairValueConfig {
        &self.config
    }

    /// Sets a positive static reliability weight for a venue.
    /// Defaults to `1.0` for Tier-1 leaders (`!venue.is_long_tail()`) and `0.2` for long-tail venues.
    pub fn set_venue_weight(&mut self, venue: VenueId, weight: f64) -> Result<(), FairValueError> {
        if !weight.is_finite() || weight <= 0.0 {
            return Err(FairValueError::InvalidVenueWeight(weight));
        }
        let idx = venue.as_u8() as usize;
        self.base_weights[idx] = weight;
        self.base_times_prec[idx] = weight * self.precision_weights[idx];
        Ok(())
    }

    /// Returns the static base reliability weight currently configured for `venue`.
    #[inline]
    pub fn venue_weight(&self, venue: VenueId) -> f64 {
        self.base_weights[venue.as_u8() as usize]
    }

    /// Returns the cached inverse-variance precision weight in `[0.05, 1.0]` for `venue`.
    #[inline]
    pub fn venue_precision_weight(&self, venue: VenueId) -> f64 {
        self.precision_weights[venue.as_u8() as usize]
    }

    /// Returns the leader RLS feature slot assigned to `venue`, if registered.
    #[inline]
    pub fn leader_slot(&self, venue: VenueId) -> Option<usize> {
        self.leader_slot[venue.as_u8() as usize]
    }

    /// Explicitly registers a non-target venue into a lead-lag OLS feature slot.
    /// Returns its slot index, or `None` if `venue == target_venue` or all slots are occupied.
    pub fn register_leader(&mut self, venue: VenueId) -> Option<usize> {
        if venue == self.config.target_venue {
            return None;
        }
        let idx = venue.as_u8() as usize;
        if let Some(slot) = self.leader_slot[idx] {
            return Some(slot);
        }
        if self.active_leaders >= MAX_LEAD_LAG_VENUES {
            return None;
        }
        let slot = self.active_leaders;
        self.leader_slot[idx] = Some(slot);
        self.leader_venues[slot] = Some(venue);
        self.active_leaders += 1;
        Some(slot)
    }

    #[inline]
    pub fn venue_state(&self, venue: VenueId) -> Option<&VenueBookState> {
        self.venues[venue.as_u8() as usize].as_ref()
    }

    /// Returns the latest observed `MarkFundingState` for `venue`, or `None` if never observed.
    #[inline]
    pub fn venue_mark_funding(&self, venue: VenueId) -> Option<&MarkFundingState> {
        let mf = &self.mark_funding[venue.as_u8() as usize];
        mf.observed.then_some(mf)
    }

    /// Exports live per-venue diagnostics (`excess_wire_lag_ns`, `move_lag_var_bps2`,
    /// `trade_through_active`, `funding_rate_bps`, `mark_vs_mid_bps`) at `now_mono_ns`.
    pub fn venue_diagnostics(
        &self,
        venue: VenueId,
        now_mono_ns: u64,
    ) -> Option<VenueFairValueDiagnostics> {
        let idx = venue.as_u8() as usize;
        let st = self.venues[idx].as_ref()?;
        let allow_trade_override = venue != self.config.target_venue;
        let trade_through_active =
            st.is_trade_through_active(now_mono_ns, self.max_age_ns, allow_trade_override);
        let mf = &self.mark_funding[idx];
        let funding_rate_bps = mf.funding_rate_bps(now_mono_ns, self.mark_funding_max_age_ns);
        let mark_vs_mid_bps = if st.mid_px_e8 > 0 {
            mf.mark_vs_mid_bps(st.mid_px_e8, now_mono_ns, self.mark_funding_max_age_ns)
        } else {
            None
        };
        Some(VenueFairValueDiagnostics {
            venue,
            excess_wire_lag_ns: st.bbo_wire_lag.excess_ns,
            wire_lag_initialized: st.bbo_wire_lag.initialized,
            move_lag_var_bps2: st.move_lag_var_bps2,
            err_var_bps2: st.err_var_bps2,
            precision_weight: self.precision_weights[idx],
            bias_bps: st.bias_bps,
            trade_through_active,
            funding_rate_bps,
            mark_vs_mid_bps,
        })
    }

    /// Exports live aggregate + target-venue diagnostics at `now_mono_ns` for feature extraction
    /// and regime gating (missing/stale diagnostics fail closed as `None`, never coerced to 0).
    pub fn diagnostics(&self, now_mono_ns: u64) -> FairValueDiagnostics {
        let fresh_est = self
            .last_estimate
            .filter(|e| now_mono_ns.saturating_sub(e.computed_mono_ns) <= self.max_age_ns);

        let target_idx = self.config.target_venue.as_u8() as usize;
        let (excess_wire_lag_ns, move_lag_var_bps2) = match self.venues[target_idx].as_ref() {
            Some(st) if st.has_valid_book() => (
                st.bbo_wire_lag
                    .initialized
                    .then_some(st.bbo_wire_lag.excess_ns),
                Some(st.move_lag_var_bps2),
            ),
            _ => (None, None),
        };

        let mut max_leader_lag_var: Option<f64> = None;
        let mut active_tt = 0u8;
        let mut mask = self.active_venue_mask & !(1u32 << target_idx);
        while mask != 0 {
            let idx = mask.trailing_zeros() as usize;
            mask &= mask - 1;
            if let Some(st) = self.venues[idx].as_ref()
                && st.has_valid_book()
            {
                let (_px, eff_age_ns, tt_active) =
                    st.effective_price_age_and_trade_through(now_mono_ns, self.max_age_ns, true);
                if eff_age_ns <= self.max_age_ns {
                    max_leader_lag_var = Some(match max_leader_lag_var {
                        Some(cur) => cur.max(st.move_lag_var_bps2),
                        None => st.move_lag_var_bps2,
                    });
                    if tt_active {
                        active_tt = active_tt.saturating_add(1);
                    }
                }
            }
        }

        FairValueDiagnostics {
            dispersion_bps: fresh_est.map(|e| e.dispersion_bps),
            uncertainty_bps: fresh_est.map(|e| e.uncertainty_bps),
            target_bias_bps: fresh_est.map(|e| e.target_bias_bps),
            lead_signal_bps: fresh_est.map(|e| e.lead_signal_bps),
            fresh_venue_count: fresh_est.map_or(0, |e| e.fresh_venue_count),
            excess_wire_lag_ns,
            move_lag_var_bps2,
            max_leader_move_lag_var_bps2: max_leader_lag_var,
            trade_through_active: active_tt > 0,
            active_trade_through_venues: active_tt,
        }
    }

    #[inline]
    pub const fn last_estimate(&self) -> Option<FairValueEstimate> {
        self.last_estimate
    }

    #[inline]
    pub const fn rejected_events(&self) -> u64 {
        self.rejected_events
    }

    /// Count of pending horizon samples overwritten due to ring-buffer overflow.
    #[inline]
    pub const fn dropped_lead_samples(&self) -> u64 {
        self.dropped_lead_samples
    }

    /// Count of matured horizon samples discarded because they expired past `4 * horizon` or
    /// experienced an extreme `> 200 bps` consensus jump.
    #[inline]
    pub const fn expired_horizon_samples(&self) -> u64 {
        self.expired_horizon_samples
    }

    #[inline]
    pub const fn lead_lag_model(&self) -> &RankOneForgettingOls<MAX_LEAD_LAG_VENUES> {
        &self.lead_lag_ols
    }

    /// Ingests a normalized market event and computes the updated fair-value estimate at
    /// `event.timings.wire_recv_mono_ns`.
    pub fn on_event(&mut self, event: &NormalizedEvent) -> Option<FairValueEstimate> {
        let now_ns = event.timings.wire_recv_mono_ns;
        let wall_ns = event.timings.wire_recv_wall_ns;
        let exchange_ts_ns = event.timings.exchange_ts_ns;

        let mut moved_leader = false;

        match &event.payload {
            MarketEvent::Bbo {
                bid_px,
                bid_qty,
                ask_px,
                ask_qty,
            } => {
                let Some(step_ret) = self.ingest_bbo(
                    event.venue,
                    *bid_px,
                    *bid_qty,
                    *ask_px,
                    *ask_qty,
                    exchange_ts_ns,
                    wall_ns,
                    now_ns,
                ) else {
                    return self.estimate_at(now_ns);
                };
                moved_leader = self.is_registered_leader_move(event.venue, step_ret);
            }
            MarketEvent::BookSnapshot { bids, asks } => {
                if bids.is_empty() || asks.is_empty() {
                    self.rejected_events += 1;
                    return self.estimate_at(now_ns);
                }
                let idx = event.venue.as_u8() as usize;
                let bbo = {
                    let st = self.venues[idx]
                        .get_or_insert_with(|| VenueBookState::empty(event.venue));
                    // Single-pass in-place update on existing L2Book (no L2Book::new / memcpy).
                    st.book.apply_snapshot(bids, asks, event.seq);
                    match st.book.bbo() {
                        Some((b, a)) if b.price <= a.price => Some((b, a)),
                        _ => {
                            st.book.clear();
                            None
                        }
                    }
                };
                let Some((b, a)) = bbo else {
                    self.rejected_events += 1;
                    return self.estimate_at(now_ns);
                };
                let Some(step_ret) = self.ingest_bbo(
                    event.venue,
                    b.price,
                    b.qty,
                    a.price,
                    a.qty,
                    exchange_ts_ns,
                    wall_ns,
                    now_ns,
                ) else {
                    return self.estimate_at(now_ns);
                };
                moved_leader = self.is_registered_leader_move(event.venue, step_ret);
            }
            MarketEvent::BookDelta {
                side,
                price,
                qty,
                is_last_in_batch,
            } => {
                if *price <= 0 || *qty < 0 {
                    self.rejected_events += 1;
                    return self.estimate_at(now_ns);
                }
                let idx = event.venue.as_u8() as usize;
                let st = self.venues[idx]
                    .get_or_insert_with(|| VenueBookState::empty(event.venue));
                st.book.apply_delta(*side, *price, *qty, event.seq);
                if *is_last_in_batch {
                    if st.book.is_crossed() {
                        self.rejected_events += 1;
                        return self.estimate_at(now_ns);
                    }
                    if let Some((b, a)) = st.book.bbo() {
                        let Some(step_ret) = self.ingest_bbo(
                            event.venue,
                            b.price,
                            b.qty,
                            a.price,
                            a.qty,
                            exchange_ts_ns,
                            wall_ns,
                            now_ns,
                        ) else {
                            return self.estimate_at(now_ns);
                        };
                        moved_leader = self.is_registered_leader_move(event.venue, step_ret);
                    }
                }
            }
            MarketEvent::Trade {
                price,
                qty,
                aggressor_side,
                ..
            } => {
                if *price <= 0 || *qty <= 0 {
                    self.rejected_events += 1;
                    return self.estimate_at(now_ns);
                }
                if let Some(step_ret) = self.ingest_trade(
                    event.venue,
                    *price,
                    *aggressor_side,
                    exchange_ts_ns,
                    wall_ns,
                    now_ns,
                ) {
                    moved_leader = self.is_registered_leader_move(event.venue, step_ret);
                }
            }
            MarketEvent::MarkFunding {
                mark_px,
                index_px,
                funding_rate_e8,
                next_funding_ts_ns,
            } => {
                let ok = self.mark_funding[event.venue.as_u8() as usize].update(
                    *mark_px,
                    *index_px,
                    *funding_rate_e8,
                    *next_funding_ts_ns,
                    now_ns,
                );
                if !ok {
                    self.rejected_events += 1;
                }
                return self.estimate_at(now_ns);
            }
            // Non-price reference events never move the consensus or train the horizon OLS:
            // answer with the current estimate, exactly like `MarkFunding`.
            MarketEvent::Liquidation { .. }
            | MarketEvent::OpenInterest { .. }
            | MarketEvent::VolatilityIndex { .. } => return self.estimate_at(now_ns),
            MarketEvent::FeedStatus { .. } => {}
        }

        let Some(cons) = self.compute_consensus::<true>(now_ns) else {
            self.last_estimate = None;
            return None;
        };

        // Mature pending horizon samples against the freshly observed consensus price BEFORE
        // computing the current tick's lead-lag forecast (zero duplicate consensus work).
        if self.pending_len > 0 {
            self.mature_pending_horizon_samples(now_ns, cons.consensus_px);
            // Coalesce any just-enqueued precision snapshot(s) within `precision_coalesce_ns` (<= 5ms)
            // so simultaneous multi-venue ticks arriving in the same packet batch / intra-region jitter
            // window share the post-batch consensus instead of artificially penalizing venues processed
            // second or third in event-loop order.
            if self.pending_len > 0
                && now_ns.saturating_sub(self.last_precision_enqueue_ns)
                    <= self.precision_coalesce_ns
            {
                self.coalesce_recent_precision_samples(now_ns, &cons);
            }
        }

        let want_lead_x = self.config.lead_lag_horizon_ms.is_some()
            && moved_leader
            && (self.last_lead_enqueue_ns == 0
                || now_ns.saturating_sub(self.last_lead_enqueue_ns)
                    >= self.min_lead_enqueue_interval_ns);
        let precision_due = self.last_precision_enqueue_ns == 0
            || now_ns.saturating_sub(self.last_precision_enqueue_ns)
                >= self.min_precision_enqueue_interval_ns;

        let mut cached_lead_x = [0.0_f64; MAX_LEAD_LAG_VENUES];
        let mut computed_lead_x = false;

        let est = self.finalize_estimate(
            &cons,
            now_ns,
            if want_lead_x {
                Some((&mut cached_lead_x, &mut computed_lead_x))
            } else {
                None
            },
        );
        self.last_estimate = est;

        if want_lead_x {
            let x = if computed_lead_x {
                cached_lead_x
            } else {
                self.build_lead_features(&cons, now_ns).0
            };
            self.enqueue_horizon_sample(now_ns, &cons, x, true, precision_due);
        } else if precision_due {
            self.enqueue_horizon_sample(now_ns, &cons, [0.0; MAX_LEAD_LAG_VENUES], false, true);
        }

        est
    }

    #[inline]
    fn is_registered_leader_move(&self, venue: VenueId, step_ret_bps: f64) -> bool {
        self.leader_slot[venue.as_u8() as usize].is_some()
            && step_ret_bps.is_finite()
            && step_ret_bps.abs() > 1e-6
            && step_ret_bps.abs() <= self.config.max_bias_bps
    }

    #[allow(clippy::too_many_arguments)]
    fn ingest_bbo(
        &mut self,
        venue: VenueId,
        bid_px: i64,
        bid_qty: i64,
        ask_px: i64,
        ask_qty: i64,
        exchange_ts_ns: i64,
        wall_ns: i64,
        now_ns: u64,
    ) -> Option<f64> {
        if bid_px <= 0 || ask_px <= 0 || bid_px > ask_px {
            self.rejected_events += 1;
            return None;
        }

        let mid_px_e8 = ((bid_px as i128 + ask_px as i128) / 2) as i64;
        if mid_px_e8 <= 0 {
            self.rejected_events += 1;
            return None;
        }

        let microprice_f64 = if bid_qty > 0 && ask_qty > 0 {
            let total_q = (bid_qty as f64) + (ask_qty as f64);
            let weighted =
                (bid_px as f64) * (ask_qty as f64) + (ask_px as f64) * (bid_qty as f64);
            (weighted / total_q) / SCALE_F64
        } else {
            (mid_px_e8 as f64) / SCALE_F64
        };

        if !microprice_f64.is_finite() || microprice_f64 <= 0.0 {
            self.rejected_events += 1;
            return None;
        }

        let idx = venue.as_u8() as usize;

        // If a delayed BBO arrives with an exchange timestamp older than or equal to a sweep trade
        // we already processed (millisecond-resolution exchanges commonly stamp both in the same
        // ms), refresh the book state without whipsawing `recent_return_bps` backward.
        let older_than_sweep_trade = exchange_ts_ns > 0
            && self.venues[idx].as_ref().is_some_and(|s| {
                s.last_trade_exchange_ts_ns > 0 && exchange_ts_ns <= s.last_trade_exchange_ts_ns
            });

        let (prev_priced_f64, prev_ret_bps, prev_ret_ns) = match self.venues[idx].as_ref() {
            Some(s) if s.last_priced_px_f64 > 0.0 => (
                s.last_priced_px_f64,
                s.recent_return_bps,
                s.recent_return_mono_ns,
            ),
            _ => (0.0, 0.0, 0),
        };

        let new_mid_f64 = (mid_px_e8 as f64) / SCALE_F64;
        let raw_step_ret = if !older_than_sweep_trade && prev_priced_f64 > 0.0 {
            ((new_mid_f64 - prev_priced_f64) / prev_priced_f64) * 10_000.0
        } else {
            0.0
        };
        let recent_return_bps = if older_than_sweep_trade {
            prev_ret_bps
        } else if prev_priced_f64 > 0.0 {
            let dt_ns = now_ns.saturating_sub(prev_ret_ns);
            let decayed = if prev_ret_ns > 0 {
                prev_ret_bps * decay_half_life(dt_ns, self.inv_neg_lead_horizon_ns)
            } else {
                0.0
            };
            // Ignore extreme single-venue outlier spikes when updating lead-lag return features.
            let step_ret = if raw_step_ret.is_finite()
                && raw_step_ret.abs() <= self.config.max_bias_bps
            {
                raw_step_ret
            } else {
                0.0
            };
            let combined = (decayed + step_ret).clamp(-200.0, 200.0);
            if combined.is_finite() { combined } else { 0.0 }
        } else {
            0.0
        };

        let inv_neg_wire_lag = self.inv_neg_wire_lag_hl_ns;
        let st = self.venues[idx].get_or_insert_with(|| VenueBookState::empty(venue));
        st.venue = venue;
        st.bid_px_e8 = bid_px;
        st.bid_qty_e8 = bid_qty;
        st.ask_px_e8 = ask_px;
        st.ask_qty_e8 = ask_qty;
        st.mid_px_e8 = mid_px_e8;
        st.microprice_f64 = microprice_f64;
        if !older_than_sweep_trade {
            st.last_priced_px_f64 = new_mid_f64;
            st.recent_return_bps = recent_return_bps;
            st.recent_return_mono_ns = now_ns;
        }
        st.exchange_ts_ns = exchange_ts_ns;
        st.wire_recv_mono_ns = now_ns;
        let lag_plausible =
            st.bbo_wire_lag
                .update(exchange_ts_ns, wall_ns, now_ns, inv_neg_wire_lag);
        st.excess_wire_lag_ns = st.bbo_wire_lag.excess_ns;
        if venue == self.config.target_venue {
            st.bias_bps = 0.0;
            st.bias_initialized = true;
        }
        let hs = st.half_spread_bps();
        let prec = compute_precision_weight(hs, st.err_var_bps2.max(st.move_lag_var_bps2));
        let has_valid = st.has_valid_book();
        let bias_factor = 1.0 + st.bias_bps * 1e-4;
        let bias_inv_factor = if bias_factor.is_finite() && bias_factor > 0.0 {
            1.0 / bias_factor
        } else {
            0.0
        };
        let sweep_still_active = venue != self.config.target_venue
            && st.last_trade_px_e8.is_some_and(|tpx| {
                let newer = if st.last_trade_exchange_ts_ns > 0 && st.exchange_ts_ns > 0 {
                    st.last_trade_exchange_ts_ns >= st.exchange_ts_ns
                } else {
                    st.last_trade_mono_ns > st.wire_recv_mono_ns
                };
                newer
                    && match st.last_trade_side {
                        Some(mm_core::Side::Bid) => tpx > st.ask_px_e8,
                        Some(mm_core::Side::Ask) => tpx < st.bid_px_e8,
                        None => false,
                    }
            });
        let bbo_excess_lag = st.bbo_wire_lag.excess_ns;
        let hq_ret_bps = st.recent_return_bps;
        let hq_ret_ns = st.recent_return_mono_ns;
        if !lag_plausible {
            self.rejected_events += 1;
        }
        self.hot_quotes[idx] = HotVenueQuote {
            microprice_f64,
            bias_inv_factor,
            wire_recv_mono_ns: now_ns,
            bbo_excess_lag_ns: bbo_excess_lag,
            recent_return_bps: hq_ret_bps,
            recent_return_mono_ns: hq_ret_ns,
            has_valid_book: has_valid,
            has_active_sweep_trade: sweep_still_active,
        };
        self.half_spreads_bps[idx] = hs;
        self.precision_weights[idx] = prec;
        self.base_times_prec[idx] = self.base_weights[idx] * prec;
        self.active_venue_mask |= 1u32 << idx;

        // Auto-register any non-target venue into free RLS slots so long-tail-only symbols still
        // get full cross-venue lead-lag. When all 8 slots are occupied and a Tier-1 leader arrives,
        // preempt the last long-tail slot (resetting its RLS column & clearing pending x[slot])
        // so Tier-1 venues are never crowded out under `--venues all`.
        if venue != self.config.target_venue
            && self.config.lead_lag_horizon_ms.is_some()
            && self.leader_slot[idx].is_none()
        {
            if self.active_leaders < MAX_LEAD_LAG_VENUES {
                self.register_leader(venue);
            } else if !venue.is_long_tail()
                && let Some(evict_slot) = (0..self.active_leaders)
                    .rev()
                    .find(|&s| self.leader_venues[s].is_some_and(VenueId::is_long_tail))
            {
                if let Some(old_venue) = self.leader_venues[evict_slot] {
                    self.leader_slot[old_venue.as_u8() as usize] = None;
                }
                self.leader_venues[evict_slot] = Some(venue);
                self.leader_slot[idx] = Some(evict_slot);
                self.lead_lag_ols.reset_feature(evict_slot);
                for slot_idx in 0..self.pending_len {
                    let ring_idx = (self.pending_head + slot_idx) % PENDING_RING_CAP;
                    self.pending[ring_idx].x[evict_slot] = 0.0;
                }
            }
        }

        // Update bounded rolling bias offset(s) when venue and target are freshly synchronized.
        if venue == self.config.target_venue {
            self.refresh_all_biases_against_target(now_ns);
        } else {
            self.update_venue_bias(venue, now_ns);
        }

        Some(raw_step_ret)
    }

    /// Ingests a validated positive trade event. If the trade is a directional sweep strictly
    /// outside a fresh non-target venue's current BBO (and causally newer in exchange time when
    /// both streams carry exchange timestamps), updates `recent_return_bps` and
    /// `last_priced_px_f64` so consensus and RLS react immediately without waiting for BBO
    /// refresh and without double-counting when the BBO catches up.
    fn ingest_trade(
        &mut self,
        venue: VenueId,
        price_e8: i64,
        aggressor_side: mm_core::Side,
        exchange_ts_ns: i64,
        wall_ns: i64,
        now_ns: u64,
    ) -> Option<f64> {
        let idx = venue.as_u8() as usize;
        let inv_neg_wire_lag = self.inv_neg_wire_lag_hl_ns;
        let inv_neg_lead = self.inv_neg_lead_horizon_ns;
        let max_jump_bps = self.config.max_bias_bps;
        let max_age_ns = self.max_age_ns;
        let is_target = venue == self.config.target_venue;

        let st = self.venues[idx].as_mut()?;
        let lag_plausible =
            st.trade_wire_lag
                .update(exchange_ts_ns, wall_ns, now_ns, inv_neg_wire_lag);

        if !st.has_valid_book() {
            // Do not store a trade unchecked before the venue has a valid BBO; without a book it
            // cannot be fat-finger validated or evaluated as a directional sweep.
            if !lag_plausible {
                self.rejected_events += 1;
            }
            return None;
        }

        // Reject out-of-order / batched trades older than the latest BBO in exchange time.
        if exchange_ts_ns > 0 && st.exchange_ts_ns > 0 && exchange_ts_ns < st.exchange_ts_ns {
            self.rejected_events += 1;
            return None;
        }

        let trade_px_f64 = (price_e8 as f64) / SCALE_F64;
        let mid_f64 = (st.mid_px_e8 as f64) / SCALE_F64;
        let jump_vs_mid_bps = ((trade_px_f64 - mid_f64) / mid_f64).abs() * 10_000.0;
        if !jump_vs_mid_bps.is_finite() || jump_vs_mid_bps > max_jump_bps {
            // Do not let an extreme fat-finger print overwrite a valid recent sweep trade.
            self.rejected_events += 1;
            return None;
        }
        if !lag_plausible {
            self.rejected_events += 1;
        }

        st.last_trade_px_e8 = Some(price_e8);
        st.last_trade_side = Some(aggressor_side);
        st.last_trade_exchange_ts_ns = exchange_ts_ns;
        st.last_trade_mono_ns = now_ns;

        if is_target {
            return None;
        }

        let bbo_eff_age_ns = now_ns
            .saturating_sub(st.wire_recv_mono_ns)
            .saturating_add(st.bbo_wire_lag.excess_ns);
        if bbo_eff_age_ns > max_age_ns {
            return None;
        }

        let directional_sweep = match aggressor_side {
            mm_core::Side::Bid => price_e8 > st.ask_px_e8,
            mm_core::Side::Ask => price_e8 < st.bid_px_e8,
        };
        if !directional_sweep {
            return None;
        }

        let prev_px = if st.last_priced_px_f64 > 0.0 {
            st.last_priced_px_f64
        } else {
            mid_f64
        };
        let step_ret = ((trade_px_f64 - prev_px) / prev_px) * 10_000.0;
        if !step_ret.is_finite() || step_ret.abs() > max_jump_bps {
            return None;
        }

        let dt_ns = now_ns.saturating_sub(st.recent_return_mono_ns);
        let decayed = if st.recent_return_mono_ns > 0 {
            st.recent_return_bps * decay_half_life(dt_ns, inv_neg_lead)
        } else {
            0.0
        };
        st.recent_return_bps = (decayed + step_ret).clamp(-200.0, 200.0);
        st.recent_return_mono_ns = now_ns;
        st.last_priced_px_f64 = trade_px_f64;
        self.hot_quotes[idx].recent_return_bps = st.recent_return_bps;
        self.hot_quotes[idx].recent_return_mono_ns = now_ns;
        self.hot_quotes[idx].has_active_sweep_trade = true;

        Some(step_ret)
    }

    fn refresh_all_biases_against_target(&mut self, now_ns: u64) {
        let max_age_ns = self.max_age_ns;
        let target_idx = self.config.target_venue.as_u8() as usize;
        let mut mask = self.active_venue_mask & !(1u32 << target_idx);
        while mask != 0 {
            let idx = mask.trailing_zeros() as usize;
            mask &= mask - 1;
            if let Some(venue) = self.venues[idx]
                .as_ref()
                .filter(|st| {
                    st.has_valid_book() && now_ns.saturating_sub(st.wire_recv_mono_ns) <= max_age_ns
                })
                .map(|st| st.venue)
            {
                self.update_venue_bias(venue, now_ns);
            }
        }
    }

    fn update_venue_bias(&mut self, venue: VenueId, now_ns: u64) {
        if venue == self.config.target_venue {
            return;
        }
        let max_age_ns = self.max_age_ns;
        let target_idx = self.config.target_venue.as_u8() as usize;
        let Some((target_microprice, target_mono_ns, target_excess_lag)) = self.venues[target_idx]
            .as_ref()
            .filter(|t| {
                t.has_valid_book() && now_ns.saturating_sub(t.wire_recv_mono_ns) <= max_age_ns
            })
            .map(|t| {
                (
                    t.microprice_f64,
                    t.wire_recv_mono_ns,
                    t.bbo_wire_lag.excess_ns,
                )
            })
        else {
            return;
        };

        if target_excess_lag > BIAS_SYNC_MAX_SKEW_NS {
            return;
        }

        // Fail-closed calm gate for ongoing updates (bootstrap still allowed when synchronized).
        let calm_regime = self
            .last_estimate
            .is_some_and(|e| e.dispersion_bps <= BIAS_CALM_MAX_DISPERSION_BPS);
        let inv_neg_lead = self.inv_neg_lead_horizon_ns;
        let max_motion_age = self.horizon_ns.saturating_mul(2);

        let venue_idx = venue.as_u8() as usize;
        let Some(st) = &mut self.venues[venue_idx] else {
            return;
        };
        if !st.has_valid_book() || st.bbo_wire_lag.excess_ns > BIAS_SYNC_MAX_SKEW_NS {
            return;
        }

        // Require venue and target quotes to be freshly synchronized so a leader jump during a
        // target stall cannot leak into the venue's rolling basis offset.
        if st.wire_recv_mono_ns.abs_diff(target_mono_ns) > BIAS_SYNC_MAX_SKEW_NS {
            return;
        }

        let obs_bias_bps = ((st.microprice_f64 - target_microprice) / target_microprice) * 10_000.0;
        if !obs_bias_bps.is_finite() {
            return;
        }

        let max_bias = self.config.max_bias_bps;
        if !st.bias_initialized {
            // Only initialize bias on plausible in-range basis; leave extreme spikes at 0
            // so MAD outlier rejection catches them immediately.
            if obs_bias_bps.abs() <= max_bias {
                st.bias_bps = obs_bias_bps;
                st.bias_initialized = true;
                st.bias_last_mono_ns = now_ns;
                let bf = 1.0 + obs_bias_bps * 1e-4;
                self.hot_quotes[venue_idx].bias_inv_factor =
                    if bf.is_finite() && bf > 0.0 { 1.0 / bf } else { 0.0 };
            }
            return;
        }

        if !calm_regime {
            return;
        }

        // Freeze ongoing bias updates while this venue is actively breaking out, so a leader
        // jump does not leak into `bias_bps` even if the target venue keeps quoting at the old
        // price.
        let leader_motion_bps = st
            .decayed_return_bps(now_ns, inv_neg_lead, max_motion_age)
            .abs();
        if leader_motion_bps > BIAS_MAX_LEADER_MOTION_BPS {
            return;
        }

        let innovation = obs_bias_bps - st.bias_bps;
        if innovation.abs() > max_bias {
            // Do not allow an extreme single-venue spike to poison its own bias estimate.
            return;
        }

        let dt_ns = now_ns
            .saturating_sub(st.bias_last_mono_ns)
            .min(BIAS_MAX_STEP_DT_NS);
        if dt_ns == 0 {
            return;
        }
        let clipped_innov = innovation.clamp(-BIAS_HUBER_CLIP_BPS, BIAS_HUBER_CLIP_BPS);
        let alpha = (1.0 - decay_half_life(dt_ns, self.inv_neg_bias_hl_ns)).clamp(0.0, 0.25);
        let new_bias = (st.bias_bps + alpha * clipped_innov).clamp(-max_bias, max_bias);
        st.bias_bps = new_bias;
        st.bias_last_mono_ns = now_ns;
        let bf = 1.0 + new_bias * 1e-4;
        self.hot_quotes[venue_idx].bias_inv_factor =
            if bf.is_finite() && bf > 0.0 { 1.0 / bf } else { 0.0 };
    }

    fn mature_pending_horizon_samples(&mut self, now_ns: u64, current_consensus_px: f64) {
        let horizon_ns = self.horizon_ns;
        let max_stale_train_ns = horizon_ns.saturating_mul(4);
        let inv_neg_err_var = self.inv_neg_err_var_hl_ns;
        let inv_neg_active_lag = self.inv_neg_move_lag_active_hl_ns;
        let inv_neg_calm_lag = self.inv_neg_move_lag_calm_hl_ns;
        let max_calm_dt_ns = MOVE_LAG_CALM_HALFLIFE_NS as u64;

        while self.pending_len > 0 {
            let front = self.pending[self.pending_head];
            let elapsed = now_ns.saturating_sub(front.mono_ns);
            if elapsed < horizon_ns {
                break;
            }
            self.pending_head = (self.pending_head + 1) & (PENDING_RING_CAP - 1);
            self.pending_len -= 1;

            if elapsed > max_stale_train_ns {
                self.expired_horizon_samples += 1;
                continue;
            }

            // Future consensus return `(consensus(t + H) - consensus(t)) / consensus(t)` in bps.
            // Training on future consensus return avoids negative-beta sign inversion when a slow
            // target venue has not yet finished catching up by `t + H`.
            let cons_ret_bps =
                ((current_consensus_px - front.consensus_px_f64) / front.consensus_px_f64)
                    * 10_000.0;
            if !cons_ret_bps.is_finite() || cons_ret_bps.abs() > 200.0 {
                self.expired_horizon_samples += 1;
                continue;
            }

            if front.train_ols && front.active_dims > 0 {
                self.lead_lag_ols
                    .update_active(&front.x, cons_ret_bps, front.active_dims);
            }

            // Vantage-aware, move-conditioned cross-sectional excess forecast error precision
            // update (requires 3+ fresh venues at snapshot time to prevent 2-venue runaway):
            //   e_i = clamp(dev_i(t) - cons_ret(t -> t+H), -25, 25)
            //   excess_e_i = max(|e_i| - min_j |e_j|, 0)
            //
            // Properties:
            // - Unpredictable market-wide shocks where all venues move together after `t` yield
            //   identical `|e_i| == min_j |e_j|` -> `excess_e_i == 0` for every venue (zero
            //   collective precision collapse).
            // - Geographically lagged venues trailing fast leaders on moves (whether leaders
            //   already moved consensus or move it over horizon `H`) produce `excess_e_i > 0`
            //   on discriminating windows (`max_excess >= 1.5 bps`), driving `move_lag_var_bps2`
            //   which decays slowly (`60s` half-life) across calm pauses.
            // - Chronically noisy venues bouncing in calm markets produce `min_abs_e ≈ 0` and
            //   full `excess_e_i ≈ |dev_i|`, downweighting them cleanly.
            if front.update_precision && front.fresh_count >= 3 {
                let prec_cons_ret_bps = ((current_consensus_px - front.prec_consensus_px_f64)
                    / front.prec_consensus_px_f64)
                    * 10_000.0;
                if prec_cons_ret_bps.is_finite() && prec_cons_ret_bps.abs() <= 200.0 {
                    let mut abs_err_bps = [0.0_f64; VenueId::COUNT];
                    let mut min_abs_e_all = f64::INFINITY;
                    let mut min_abs_e_tier1 = f64::INFINITY;
                    let mut tier1_valid_count = 0usize;
                    let mut valid_count = 0usize;

                    let mut mask = front.fresh_mask;
                    while mask != 0 {
                        let idx = mask.trailing_zeros() as usize;
                        mask &= mask - 1;
                        if let Some(st) = self.venues[idx].as_ref() {
                            let err_bps = (front.venue_dev_bps[idx] as f64 - prec_cons_ret_bps)
                                .clamp(-MAX_ERR_INNOVATION_BPS, MAX_ERR_INNOVATION_BPS);
                            let ae = err_bps.abs();
                            abs_err_bps[idx] = ae;
                            if ae < min_abs_e_all {
                                min_abs_e_all = ae;
                            }
                            if !st.venue.is_long_tail() {
                                if ae < min_abs_e_tier1 {
                                    min_abs_e_tier1 = ae;
                                }
                                tier1_valid_count += 1;
                            }
                            valid_count += 1;
                        }
                    }

                    if valid_count >= 3 {
                        // Anchor baseline error to Tier-1 venues when >= 2 Tier-1 venues are fresh
                        // so a noisy long-tail venue sitting coincidentally near the post-shock
                        // price cannot collapse Tier-1 precision weights together during a
                        // market-wide shock. Fall back to all venues on long-tail-only symbols.
                        let baseline_abs_e = if tier1_valid_count >= 2 {
                            min_abs_e_tier1
                        } else {
                            min_abs_e_all
                        };
                        let market_moved = prec_cons_ret_bps.abs() >= ACTIVE_EXCESS_THRESH_BPS;
                        let sample_mono_ns = front.mono_ns;

                        let mut mask = front.fresh_mask;
                        while mask != 0 {
                            let idx = mask.trailing_zeros() as usize;
                            mask &= mask - 1;
                            if let Some(st) = &mut self.venues[idx] {
                                let excess_e = (abs_err_bps[idx] - baseline_abs_e).max(0.0);
                                let excess_e2 = excess_e * excess_e;
                                // Per-venue discriminating check: fast 2s move-lag update applies
                                // when the market genuinely moved OR this specific venue itself
                                // deviated above max(1.5 bps, its half-spread). Another noisy
                                // venue bouncing in a calm market will NOT prematurely decay a
                                // lagged venue's learned `move_lag_var_bps2` penalty.
                                let venue_thresh =
                                    ACTIVE_EXCESS_THRESH_BPS.max(self.half_spreads_bps[idx]);
                                let venue_active = market_moved || excess_e >= venue_thresh;

                                if venue_active {
                                    let dt_active = if st.err_var_last_mono_ns > 0 {
                                        sample_mono_ns
                                            .saturating_sub(st.err_var_last_mono_ns)
                                            .min(horizon_ns)
                                    } else {
                                        horizon_ns
                                    };
                                    let alpha_err =
                                        (1.0 - decay_half_life(dt_active, inv_neg_err_var))
                                            .clamp(0.0, 0.05);
                                    st.err_var_bps2 = ((1.0 - alpha_err) * st.err_var_bps2
                                        + alpha_err * excess_e2)
                                        .max(0.0);

                                    let alpha_lag =
                                        (1.0 - decay_half_life(dt_active, inv_neg_active_lag))
                                            .clamp(0.0, 0.15);
                                    st.move_lag_var_bps2 = ((1.0 - alpha_lag)
                                        * st.move_lag_var_bps2
                                        + alpha_lag * excess_e2)
                                        .max(0.0);
                                } else if st.err_var_last_mono_ns > 0 {
                                    let dt_calm = sample_mono_ns
                                        .saturating_sub(st.err_var_last_mono_ns)
                                        .min(max_calm_dt_ns);
                                    let alpha_err =
                                        (1.0 - decay_half_life(dt_calm, inv_neg_err_var))
                                            .clamp(0.0, 0.05);
                                    st.err_var_bps2 = ((1.0 - alpha_err) * st.err_var_bps2
                                        + alpha_err * excess_e2)
                                        .max(0.0);

                                    let decay_lag = decay_half_life(dt_calm, inv_neg_calm_lag);
                                    st.move_lag_var_bps2 =
                                        (decay_lag * st.move_lag_var_bps2).max(0.0);
                                }

                                if sample_mono_ns > st.err_var_last_mono_ns {
                                    st.err_var_last_mono_ns = sample_mono_ns;
                                }
                                let eff_err_var = st.err_var_bps2.max(st.move_lag_var_bps2);
                                let prec = compute_precision_weight(
                                    self.half_spreads_bps[idx],
                                    eff_err_var,
                                );
                                self.precision_weights[idx] = prec;
                                self.base_times_prec[idx] = self.base_weights[idx] * prec;
                            }
                        }
                    }
                }
            }
        }
    }

    #[inline]
    fn coalesce_recent_precision_samples(&mut self, now_ns: u64, cons: &ConsensusSnapshot) {
        let coalesce_ns = self.precision_coalesce_ns;
        for back in 0..self.pending_len {
            let ring_idx =
                (self.pending_head + self.pending_len - 1 - back) & (PENDING_RING_CAP - 1);
            let sample = &mut self.pending[ring_idx];
            if now_ns.saturating_sub(sample.mono_ns) > coalesce_ns {
                break;
            }
            if sample.update_precision {
                sample.prec_consensus_px_f64 = cons.consensus_px;
                sample.fresh_count = cons.fresh_count as u8;
                sample.fresh_mask = cons.fresh_mask;
                sample.venue_dev_bps = cons.signed_dev_bps;
            }
        }
    }

    fn enqueue_horizon_sample(
        &mut self,
        now_ns: u64,
        cons: &ConsensusSnapshot,
        x: [f64; MAX_LEAD_LAG_VENUES],
        train_ols: bool,
        precision_due: bool,
    ) {
        let effective_train_ols = train_ols
            && self.active_leaders > 0
            && x[..self.active_leaders].iter().any(|v| v.abs() > 1e-9);
        if !effective_train_ols && !precision_due {
            return;
        }

        let sample = PendingHorizonSample {
            mono_ns: now_ns,
            consensus_px_f64: cons.consensus_px,
            prec_consensus_px_f64: cons.consensus_px,
            x,
            active_dims: self.active_leaders,
            train_ols: effective_train_ols,
            update_precision: precision_due,
            fresh_count: cons.fresh_count as u8,
            fresh_mask: cons.fresh_mask,
            venue_dev_bps: cons.signed_dev_bps,
        };

        if self.pending_len == PENDING_RING_CAP {
            // Bounded ring buffer: drop oldest pending sample on overflow and count explicitly.
            self.dropped_lead_samples += 1;
            self.pending[self.pending_head] = sample;
            self.pending_head = (self.pending_head + 1) & (PENDING_RING_CAP - 1);
        } else {
            let tail = (self.pending_head + self.pending_len) & (PENDING_RING_CAP - 1);
            self.pending[tail] = sample;
            self.pending_len += 1;
        }

        if effective_train_ols {
            self.last_lead_enqueue_ns = now_ns;
        }
        if precision_due {
            self.last_precision_enqueue_ns = now_ns;
        }
    }

    /// Builds active-mover unreflected leader dislocation features `(x, x_min, x_max)`:
    ///
    /// For each fresh leader `i`, let `d_i` be its unreflected dislocation vs consensus
    /// (`cons.signed_dev_bps[i]`) and `r_i` its own decayed recent return (`decayed_return_bps`).
    /// Only when `d_i` and `r_i` agree in sign does `x_i = sign(d_i) * min(|d_i|, |r_i|) * recency`
    /// become non-zero.
    ///
    /// Properties:
    /// - Passive laggards that did NOT move (`r_i ≈ 0`) produce `x_i = 0`, preventing sign-flip
    ///   cancellation when a majority of leaders confirm a move while one leader still lags.
    /// - Once consensus catches up to moved leaders (`d_i = 0`), `x_i = 0` immediately (zero
    ///   double-counting).
    /// - Unconfirmed single-leader spikes (`|d_i| > MAX_SINGLE_LEADER_LEAD_BPS` without at least
    ///   one other leader confirming in the same direction by `>= 25%` of the spike magnitude) are
    ///   zeroed out so one bad feed cannot inject a large false lead signal.
    #[inline]
    fn build_lead_features(
        &self,
        cons: &ConsensusSnapshot,
        now_ns: u64,
    ) -> ([f64; MAX_LEAD_LAG_VENUES], f64, f64) {
        let inv_neg_horizon = self.inv_neg_lead_horizon_ns;
        let max_feat_age = self.horizon_ns.saturating_mul(4);
        let max_age_ns = self.max_age_ns;
        let mut x = [0.0_f64; MAX_LEAD_LAG_VENUES];
        let mut raw_devs = [0.0_f64; MAX_LEAD_LAG_VENUES];

        for slot in 0..self.active_leaders {
            let Some(v) = self.leader_venues[slot] else {
                continue;
            };
            let idx = v.as_u8() as usize;
            let bit = 1u32 << idx;
            if (cons.fresh_mask & bit) == 0 || (cons.extreme_outlier_mask & bit) != 0 {
                continue;
            }
            let hq = &self.hot_quotes[idx];
            let eff_age_ns = if !hq.has_active_sweep_trade {
                now_ns
                    .saturating_sub(hq.wire_recv_mono_ns)
                    .saturating_add(hq.bbo_excess_lag_ns)
            } else if let Some(st) = self.venues[idx].as_ref() {
                st.effective_price_and_age_ns(now_ns, max_age_ns, true).1
            } else {
                continue;
            };
            if eff_age_ns > max_feat_age {
                continue;
            }
            let dev = cons.signed_dev_bps[idx] as f64;
            let ret = hq.decayed_return_bps(now_ns, inv_neg_horizon, max_feat_age);
            if dev * ret <= 0.0 {
                continue;
            }
            let active_mag = dev.abs().min(ret.abs());
            let recency = decay_half_life(eff_age_ns, inv_neg_horizon);
            let feat = active_mag.copysign(dev) * recency;
            if feat.is_finite() && feat.abs() > 1e-6 {
                x[slot] = feat;
                raw_devs[slot] = dev;
            }
        }

        // Reject unconfirmed extreme single-leader spikes (> MAX_SINGLE_LEADER_LEAD_BPS):
        // require at least one OTHER leader moving in the SAME direction by at least
        // LEADER_SPIKE_CONFIRM_FRAC (25%) of the spike magnitude so an unrelated tiny 1–2 bps
        // tick on another venue can never bypass the spike gate. Check against an unmodified
        // snapshot `raw_x` so the gate is strictly independent of leader slot registration order.
        let raw_x = x;
        for slot in 0..self.active_leaders {
            let dev = raw_devs[slot];
            let abs_dev = dev.abs();
            if abs_dev > MAX_SINGLE_LEADER_LEAD_BPS {
                let confirm_threshold = abs_dev * LEADER_SPIKE_CONFIRM_FRAC;
                let confirmed = (0..self.active_leaders).any(|other| {
                    other != slot
                        && raw_x[other] * dev > 0.0
                        && raw_x[other].abs() >= confirm_threshold
                });
                if !confirmed {
                    x[slot] = 0.0;
                }
            }
        }

        let mut x_min = 0.0_f64;
        let mut x_max = 0.0_f64;
        for &v in &x[..self.active_leaders] {
            if v < x_min {
                x_min = v;
            }
            if v > x_max {
                x_max = v;
            }
        }
        (x, x_min, x_max)
    }

    /// Evaluates the robust multi-venue fair-value estimate at monotonic timestamp `now_mono_ns`.
    ///
    /// Returns `None` if fewer than `config.min_fresh_venues` fresh venues are available or if
    /// any output quantity would be non-finite or non-positive.
    #[inline]
    pub fn estimate_at(&self, now_mono_ns: u64) -> Option<FairValueEstimate> {
        let need_lead = self.config.lead_lag_horizon_ms.is_some()
            && self.lead_lag_ols.samples() >= MIN_LEAD_LAG_SAMPLES
            && self.active_leaders > 0;
        let cons = if need_lead {
            self.compute_consensus::<true>(now_mono_ns)?
        } else {
            self.compute_consensus::<false>(now_mono_ns)?
        };
        self.finalize_estimate(&cons, now_mono_ns, None)
    }

    #[inline]
    fn compute_consensus<const COMPUTE_SIGNED_DEVS: bool>(
        &self,
        now_mono_ns: u64,
    ) -> Option<ConsensusSnapshot> {
        let max_age_ns = self.max_age_ns;
        let inv_neg_stale = self.inv_neg_stale_hl_ns;
        let max_bias_bps = self.config.max_bias_bps;
        let mut samples = [FreshSample {
            venue: VenueId::BinanceFutures,
            adj_px: 0.0,
            weight: 0.0,
            quality_weight: 1.0,
        }; VenueId::COUNT];
        // Reused for both Step 1 weighted median `(adj_px, med_weight)` and Step 2 weighted MAD
        // `(dev_bps, med_weight)` to keep stack footprint tiny.
        let mut med_pairs = [(0.0_f64, 0.0_f64); VenueId::COUNT];
        let mut med_weights = [0.0_f64; VenueId::COUNT];
        let mut count = 0usize;
        let mut fresh_mask = 0u32;
        let mut target_microprice = None;
        let target_idx = self.config.target_venue.as_u8() as usize;

        // Track top-2 weights and top-2 Tier-1 precisions in a single pass so Byzantine median
        // capping requires ZERO extra scans.
        let mut max_idx = 0usize;
        let mut max_w = 0.0_f64;
        let mut second_w = 0.0_f64;
        let mut total_w = 0.0_f64;
        let mut top1_tier1_prec = 0.0_f64;
        let mut top2_tier1_prec = 0.0_f64;

        // Iterate only populated venues via bitmask (e.g. 8 active instead of all 20 slots),
        // reading strictly from the L1-resident `hot_quotes` mirror unless a sweep trade override
        // is active.
        let mut mask = self.active_venue_mask;
        while mask != 0 {
            let idx = mask.trailing_zeros() as usize;
            mask &= mask - 1;
            let hq = &self.hot_quotes[idx];
            if !hq.has_valid_book {
                continue;
            }
            let (eff_px, eff_age_ns) = if !hq.has_active_sweep_trade {
                let age = now_mono_ns
                    .saturating_sub(hq.wire_recv_mono_ns)
                    .saturating_add(hq.bbo_excess_lag_ns);
                (hq.microprice_f64, age)
            } else if let Some(st) = self.venues[idx].as_ref() {
                st.effective_price_and_age_ns(now_mono_ns, max_age_ns, idx != target_idx)
            } else {
                continue;
            };
            if eff_age_ns > max_age_ns {
                continue;
            }
            let stale_weight = decay_half_life(eff_age_ns, inv_neg_stale);
            let precision = self.precision_weights[idx];
            let quality_weight = precision * stale_weight;
            let weight = self.base_times_prec[idx] * stale_weight;
            let adj_px = eff_px * hq.bias_inv_factor;
            if !weight.is_finite() || weight <= 0.0 || !adj_px.is_finite() || adj_px <= 0.0 {
                continue;
            }
            let venue = VenueId::ALL[idx];
            if idx == target_idx {
                target_microprice = Some(hq.microprice_f64);
            }
            if !venue.is_long_tail() {
                if precision > top1_tier1_prec {
                    top2_tier1_prec = top1_tier1_prec;
                    top1_tier1_prec = precision;
                } else if precision > top2_tier1_prec {
                    top2_tier1_prec = precision;
                }
            }
            total_w += weight;
            if weight > max_w {
                second_w = max_w;
                max_w = weight;
                max_idx = count;
            } else if weight > second_w {
                second_w = weight;
            }
            fresh_mask |= 1u32 << idx;
            samples[count] = FreshSample {
                venue,
                adj_px,
                weight,
                quality_weight,
            };
            med_weights[count] = weight;
            med_pairs[count] = (adj_px, weight);
            count += 1;
        }

        if count < self.config.min_fresh_venues as usize {
            return None;
        }

        // Enforce 1-venue breakdown protection on median/MAD weights (`med_weights`) when 3+ fresh
        // venues are active AND the highest-weight venue has at least one peer of equal or higher
        // trust (i.e., either the max venue is long-tail or >= 2 healthy Tier-1 venues are fresh).
        if count >= 3 {
            let rest_w = (total_w - max_w - second_w).max(0.0);
            let max_allowed = second_w + 0.5 * rest_w;
            if max_w > max_allowed && max_allowed > 0.0 {
                let has_trust_peer = samples[max_idx].venue.is_long_tail()
                    || (top2_tier1_prec > 0.0
                        && top2_tier1_prec >= top1_tier1_prec * HEALTHY_PEER_MIN_REL_PRECISION);
                if has_trust_peer {
                    med_weights[max_idx] = max_allowed;
                    med_pairs[max_idx].1 = max_allowed;
                }
            }
        }

        // Step 1: Weighted median across fresh bias-adjusted venues (sorts compact 16-byte pairs).
        let med_px = weighted_median_pairs(&mut med_pairs[..count])?;

        // Step 2: Weighted MAD in bps and outlier gating (reuse `med_pairs` buffer).
        let inv_med_bps = 10_000.0 / med_px;
        let mut dev_bps_arr = [0.0_f64; VenueId::COUNT];
        let mut extreme_outlier_mask = 0u32;
        for i in 0..count {
            let dev_bps = ((samples[i].adj_px - med_px) * inv_med_bps).abs();
            dev_bps_arr[i] = dev_bps;
            med_pairs[i] = (dev_bps, med_weights[i]);
            if dev_bps > max_bias_bps {
                extreme_outlier_mask |= 1u32 << (samples[i].venue.as_u8() as usize);
            }
        }
        let mad_bps = weighted_median_pairs(&mut med_pairs[..count])?;
        let sigma_mad_bps = MAD_TO_SIGMA * mad_bps;
        let outlier_threshold_bps = self.config.outlier_mad_mult * sigma_mad_bps.max(MAD_FLOOR_BPS);

        // Step 3: Weighted mean of MAD inliers (falls back to weighted median if all gated).
        let mut inlier_w_sum = 0.0_f64;
        let mut inlier_w2_sum = 0.0_f64;
        let mut inlier_quality_w_sum = 0.0_f64;
        let mut inlier_px_sum = 0.0_f64;
        let mut inlier_count = 0usize;

        for i in 0..count {
            if dev_bps_arr[i] <= outlier_threshold_bps {
                let sample = &samples[i];
                let w = sample.weight;
                inlier_w_sum += w;
                inlier_w2_sum += w * w;
                inlier_quality_w_sum += w * sample.quality_weight;
                inlier_px_sum += w * sample.adj_px;
                inlier_count += 1;
            }
        }

        let consensus_px = if inlier_count > 0 && inlier_w_sum > 0.0 {
            inlier_px_sum / inlier_w_sum
        } else {
            med_px
        };
        if !consensus_px.is_finite() || consensus_px <= 0.0 {
            return None;
        }

        let effective_weight = if inlier_w_sum > 0.0 && inlier_w2_sum > 0.0 {
            let n_eff = (inlier_w_sum * inlier_w_sum) / inlier_w2_sum;
            let avg_quality = (inlier_quality_w_sum / inlier_w_sum).clamp(0.0, 1.0);
            (n_eff * avg_quality).max(0.25)
        } else {
            0.25
        };

        let base_half_spread_bps = if target_microprice.is_some() {
            self.half_spreads_bps[target_idx]
        } else if inlier_count > 0 {
            // Cold path: target venue absent; reuse `med_pairs` for median inlier half-spread.
            let mut sp_cnt = 0usize;
            for i in 0..count {
                if dev_bps_arr[i] <= outlier_threshold_bps {
                    let s_idx = samples[i].venue.as_u8() as usize;
                    med_pairs[sp_cnt] = (self.half_spreads_bps[s_idx], samples[i].weight);
                    sp_cnt += 1;
                }
            }
            weighted_median_pairs(&mut med_pairs[..sp_cnt]).unwrap_or(0.0)
        } else {
            0.0
        };

        let mut signed_dev_bps = [0.0_f32; VenueId::COUNT];
        if COMPUTE_SIGNED_DEVS {
            let inv_cons_bps = 10_000.0 / consensus_px;
            for sample in &samples[..count] {
                let idx = sample.venue.as_u8() as usize;
                let sdev = (sample.adj_px - consensus_px) * inv_cons_bps;
                signed_dev_bps[idx] = if sdev.is_finite() { sdev as f32 } else { 0.0 };
            }
        }

        Some(ConsensusSnapshot {
            consensus_px,
            sigma_mad_bps,
            effective_weight,
            base_half_spread_bps,
            fresh_count: count,
            target_microprice,
            fresh_mask,
            extreme_outlier_mask,
            signed_dev_bps,
        })
    }

    #[inline]
    fn finalize_estimate(
        &self,
        cons: &ConsensusSnapshot,
        now_mono_ns: u64,
        lead_x_cache: Option<(&mut [f64; MAX_LEAD_LAG_VENUES], &mut bool)>,
    ) -> Option<FairValueEstimate> {
        // Step 4: Optional online lead-lag adjustment bounded by both `max_bias_bps.min(50)` and
        // the active moved-leader displacement envelope `[x_min, x_max]` (prevents minority
        // multi-leader double-counting overshoot).
        let (lead_signal_bps, ols_resid_bps) =
            if self.config.lead_lag_horizon_ms.is_some()
                && self.lead_lag_ols.samples() >= MIN_LEAD_LAG_SAMPLES
                && self.active_leaders > 0
            {
                let (x, x_min, x_max) = self.build_lead_features(cons, now_mono_ns);
                if let Some((cache, filled)) = lead_x_cache {
                    *cache = x;
                    *filled = true;
                }
                let clamp_bps = self.config.max_bias_bps.min(50.0);
                let lo = x_min.max(-clamp_bps);
                let hi = x_max.min(clamp_bps);
                let pred = self
                    .lead_lag_ols
                    .try_predict(&x)
                    .unwrap_or(0.0)
                    .clamp(lo, hi);
                let resid = self.lead_lag_ols.residual_std().min(50.0);
                (pred, resid)
            } else {
                (0.0, 0.0)
            };

        let fair_mid_f64 = cons.consensus_px * (1.0 + lead_signal_bps * 1e-4);
        let fair_mid_e8 = Price::from_f64_checked(fair_mid_f64)?.raw();
        if fair_mid_e8 <= 0 {
            return None;
        }

        // Step 5: Fair bid/ask and composite uncertainty.
        let dispersion_bps = cons.sigma_mad_bps.max(0.0);
        let uncertainty_bps = ((dispersion_bps * dispersion_bps
            + cons.base_half_spread_bps * cons.base_half_spread_bps
            + ols_resid_bps * ols_resid_bps)
            / cons.effective_weight)
            .sqrt();

        let fair_half_spread_bps = cons
            .base_half_spread_bps
            .max(0.5 * dispersion_bps)
            .min(2_500.0);
        let fair_bid_raw =
            Price::from_f64_checked(fair_mid_f64 * (1.0 - fair_half_spread_bps * 1e-4))?.raw();
        let fair_ask_raw =
            Price::from_f64_checked(fair_mid_f64 * (1.0 + fair_half_spread_bps * 1e-4))?.raw();

        let fair_bid_e8 = fair_bid_raw.min(fair_mid_e8);
        let fair_ask_e8 = fair_ask_raw.max(fair_mid_e8);
        if fair_bid_e8 <= 0 || fair_ask_e8 < fair_bid_e8 {
            return None;
        }

        let target_bias_bps = match cons.target_microprice {
            Some(tgt_micro) => ((fair_mid_f64 - tgt_micro) / tgt_micro) * 10_000.0,
            None => 0.0,
        };

        // Explicit zero NaN/Inf barrier before emitting.
        if !target_bias_bps.is_finite()
            || !dispersion_bps.is_finite()
            || !uncertainty_bps.is_finite()
            || !lead_signal_bps.is_finite()
        {
            return None;
        }

        Some(FairValueEstimate {
            fair_mid_e8,
            fair_bid_e8,
            fair_ask_e8,
            target_bias_bps,
            dispersion_bps,
            uncertainty_bps,
            fresh_venue_count: cons.fresh_count as u8,
            lead_signal_bps,
            computed_mono_ns: now_mono_ns,
        })
    }
}

#[inline]
fn weighted_median_pairs(items: &mut [(f64, f64)]) -> Option<f64> {
    let n = items.len();
    if n == 0 {
        return None;
    }
    let mut total_w = items[0].1;
    for i in 1..n {
        let key = items[i];
        total_w += key.1;
        let mut j = i;
        while j > 0 && items[j - 1].0 > key.0 {
            items[j] = items[j - 1];
            j -= 1;
        }
        items[j] = key;
    }
    if !total_w.is_finite() || total_w <= 0.0 {
        return None;
    }
    let half = 0.5 * total_w;
    let tol = 1e-12 * total_w;
    let mut cum = 0.0;
    for i in 0..n {
        cum += items[i].1;
        if (cum - half).abs() <= tol && i + 1 < n {
            return Some(0.5 * (items[i].0 + items[i + 1].0));
        }
        if cum > half {
            return Some(items[i].0);
        }
    }
    Some(items[n - 1].0)
}

#[cfg(test)]
mod tests {
    use super::{fast_exp2_neg, weighted_median_pairs};

    #[test]
    fn fast_exp2_neg_matches_libm_within_1e_12() {
        assert_eq!(fast_exp2_neg(0.0), 1.0);
        assert_eq!(fast_exp2_neg(-1500.0), 0.0);
        assert_eq!(fast_exp2_neg(f64::NEG_INFINITY), 0.0);
        assert_eq!(fast_exp2_neg(f64::INFINITY), 1.0);
        assert_eq!(fast_exp2_neg(f64::NAN), 0.0);
        for i in 1..=2000 {
            let x = -(i as f64) * 0.05; // -0.05 .. -100.0
            let approx = fast_exp2_neg(x);
            let exact = x.exp2();
            let rel_err = (approx - exact).abs() / exact.max(1e-300);
            assert!(
                rel_err < 1e-12,
                "x={x}: approx={approx:e}, exact={exact:e}, rel_err={rel_err:e}"
            );
        }
    }

    #[test]
    fn weighted_median_exact_ties_average_even_under_ieee754_rounding() {
        // 0.1 + 0.2 = 0.30000000000000004 > 0.30000000000000000 = 0.5 * (0.1 + 0.2 + 0.3),
        // which previously hit `cum > half` before `(cum - half).abs() <= tol`.
        let mut pairs = [(10.0, 0.1), (20.0, 0.2), (30.0, 0.3)];
        let med_pair = weighted_median_pairs(&mut pairs).expect("pair median");
        assert!(
            (med_pair - 25.0).abs() < 1e-12,
            "exact tie in weighted_median_pairs must average 20.0 and 30.0, got {med_pair}"
        );

        // Also test an exact power-of-two tie: [100 (w=1), 200 (w=1)].
        let mut equal_pairs = [(100.0, 1.0), (200.0, 1.0)];
        assert_eq!(weighted_median_pairs(&mut equal_pairs), Some(150.0));
    }
}
