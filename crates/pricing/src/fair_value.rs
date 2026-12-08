use mm_core::{L2Book, MarketEvent, NormalizedEvent, Price, SCALE_F64, VenueId};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::ols::{OlsError, RankOneForgettingOls};

/// Maximum number of leader venues tracked by the online lead-lag regressor.
pub const MAX_LEAD_LAG_VENUES: usize = 8;

/// Bounded ring capacity for pending lead-lag training observations awaiting horizon maturation.
const PENDING_RING_CAP: usize = 256;

/// Minimum matured samples before applying the online lead-lag adjustment.
const MIN_LEAD_LAG_SAMPLES: u64 = 16;

/// Minimum robust dispersion floor (in bps) used in MAD outlier gating so identical quotes
/// do not falsely reject tiny normal tick movements.
const MAD_FLOOR_BPS: f64 = 0.5;

/// Gaussian consistency factor converting MAD to standard deviation (`1 / Phi^-1(3/4)`).
const MAD_TO_SIGMA: f64 = 1.4826;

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

/// Per-venue latest top-of-book, trade, timing, and rolling basis state.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct VenueBookState {
    pub venue: VenueId,
    pub bid_px_e8: i64,
    pub bid_qty_e8: i64,
    pub ask_px_e8: i64,
    pub ask_qty_e8: i64,
    pub mid_px_e8: i64,
    pub microprice_f64: f64,
    pub last_trade_px_e8: Option<i64>,
    pub last_trade_mono_ns: u64,
    pub exchange_ts_ns: i64,
    pub wire_recv_mono_ns: u64,
    /// Rolling EWMA bias `(venue_mid - target_mid) / target_mid * 10_000` in bps.
    pub bias_bps: f64,
    pub bias_initialized: bool,
    pub bias_last_mono_ns: u64,
    /// Decayed short-horizon price return in bps used as the lead-lag feature.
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
            last_trade_px_e8: None,
            last_trade_mono_ns: 0,
            exchange_ts_ns: 0,
            wire_recv_mono_ns: 0,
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
    fn decayed_return_bps(&self, now_mono_ns: u64, inv_neg_horizon_ns: f64) -> f64 {
        if self.recent_return_mono_ns == 0 || !self.recent_return_bps.is_finite() {
            return 0.0;
        }
        let dt_ns = now_mono_ns.saturating_sub(self.recent_return_mono_ns);
        let decayed = self.recent_return_bps * decay_half_life(dt_ns, inv_neg_horizon_ns);
        if decayed.is_finite() { decayed } else { 0.0 }
    }
}

#[derive(Debug, Clone, Copy)]
struct FreshSample {
    venue: VenueId,
    adj_px: f64,
    weight: f64,
    half_spread_bps: f64,
    dev_bps: f64,
}

#[derive(Debug, Clone, Copy, Default)]
struct PendingLeadSample {
    mono_ns: u64,
    consensus_px_f64: f64,
    x: [f64; MAX_LEAD_LAG_VENUES],
    active_dims: usize,
}

/// Robust multi-venue fair-value estimator with bounded per-venue basis removal,
/// exponential staleness decay, weighted median + MAD outlier rejection, and optional
/// online Sherman-Morrison lead-lag forecasting.
///
/// Stack-backed per-venue state (`[Option<VenueBookState>; VenueId::COUNT]`) and bounded ring
/// buffers ensure zero heap allocations on the hot path.
#[derive(Debug, Clone)]
pub struct FairValueEstimator {
    config: FairValueConfig,
    /// Precomputed constants avoiding per-tick divisions in `exp2` half-life decay.
    max_age_ns: u64,
    inv_neg_stale_hl_ns: f64,
    inv_neg_bias_hl_ns: f64,
    inv_neg_lead_horizon_ns: f64,
    venues: [Option<VenueBookState>; VenueId::COUNT],
    /// Bitmask of populated venues (`bit i == 1` iff `venues[i].is_some()`) for O(active) scans.
    active_venue_mask: u32,
    /// Cached `half_spread_bps` per venue updated on ingest to avoid divisions during `estimate_at`.
    half_spreads_bps: [f64; VenueId::COUNT],
    base_weights: [f64; VenueId::COUNT],
    /// Maps `VenueId::as_u8()` to leader slot `0..MAX_LEAD_LAG_VENUES` (`None` if not registered).
    leader_slot: [Option<usize>; VenueId::COUNT],
    leader_venues: [Option<VenueId>; MAX_LEAD_LAG_VENUES],
    active_leaders: usize,
    lead_lag_ols: RankOneForgettingOls<MAX_LEAD_LAG_VENUES>,
    pending: [PendingLeadSample; PENDING_RING_CAP],
    pending_head: usize,
    pending_len: usize,
    last_estimate: Option<FairValueEstimate>,
    rejected_events: u64,
}

impl FairValueEstimator {
    pub fn new(config: FairValueConfig) -> Result<Self, FairValueError> {
        config.validate()?;
        let lead_lag_ols = RankOneForgettingOls::new(config.lead_lag_forgetting, 1e-2)?;
        let horizon_ms = config.lead_lag_horizon_ms.unwrap_or(250) as f64;
        Ok(Self {
            config,
            max_age_ns: config.max_age_ms.saturating_mul(1_000_000),
            inv_neg_stale_hl_ns: -1.0 / (config.stale_halflife_ms * 1_000_000.0),
            inv_neg_bias_hl_ns: -1.0 / (config.bias_halflife_ms * 1_000_000.0),
            inv_neg_lead_horizon_ns: -1.0 / (horizon_ms * 1_000_000.0),
            venues: [None; VenueId::COUNT],
            active_venue_mask: 0,
            half_spreads_bps: [0.0; VenueId::COUNT],
            base_weights: [1.0; VenueId::COUNT],
            leader_slot: [None; VenueId::COUNT],
            leader_venues: [None; MAX_LEAD_LAG_VENUES],
            active_leaders: 0,
            lead_lag_ols,
            pending: [PendingLeadSample::default(); PENDING_RING_CAP],
            pending_head: 0,
            pending_len: 0,
            last_estimate: None,
            rejected_events: 0,
        })
    }

    #[inline]
    pub const fn config(&self) -> &FairValueConfig {
        &self.config
    }

    /// Sets a positive static reliability weight for a venue (default `1.0`).
    pub fn set_venue_weight(&mut self, venue: VenueId, weight: f64) -> Result<(), FairValueError> {
        if !weight.is_finite() || weight <= 0.0 {
            return Err(FairValueError::InvalidVenueWeight(weight));
        }
        self.base_weights[venue.as_u8() as usize] = weight;
        Ok(())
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

    #[inline]
    pub const fn last_estimate(&self) -> Option<FairValueEstimate> {
        self.last_estimate
    }

    #[inline]
    pub const fn rejected_events(&self) -> u64 {
        self.rejected_events
    }

    #[inline]
    pub const fn lead_lag_model(&self) -> &RankOneForgettingOls<MAX_LEAD_LAG_VENUES> {
        &self.lead_lag_ols
    }

    /// Ingests a normalized market event and computes the updated fair-value estimate at
    /// `event.timings.wire_recv_mono_ns`.
    pub fn on_event(&mut self, event: &NormalizedEvent) -> Option<FairValueEstimate> {
        let now_ns = event.timings.wire_recv_mono_ns;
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
                    now_ns,
                ) else {
                    return self.estimate_at(now_ns);
                };
                moved_leader = event.venue != self.config.target_venue
                    && step_ret.abs() > 1e-6
                    && step_ret.abs() <= self.config.max_bias_bps;
            }
            MarketEvent::BookSnapshot { bids, asks } => {
                let mut book = L2Book::<10>::new();
                book.apply_snapshot(bids, asks, event.seq);
                match book.bbo() {
                    Some((b, a)) => {
                        let Some(step_ret) = self.ingest_bbo(
                            event.venue,
                            b.price,
                            b.qty,
                            a.price,
                            a.qty,
                            exchange_ts_ns,
                            now_ns,
                        ) else {
                            return self.estimate_at(now_ns);
                        };
                        if let Some(st) = &mut self.venues[event.venue.as_u8() as usize] {
                            st.book = book;
                        }
                        moved_leader = event.venue != self.config.target_venue
                            && step_ret.abs() > 1e-6
                            && step_ret.abs() <= self.config.max_bias_bps;
                    }
                    None => {
                        self.rejected_events += 1;
                        return self.estimate_at(now_ns);
                    }
                }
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
                            now_ns,
                        ) else {
                            return self.estimate_at(now_ns);
                        };
                        moved_leader = event.venue != self.config.target_venue
                            && step_ret.abs() > 1e-6
                            && step_ret.abs() <= self.config.max_bias_bps;
                    }
                }
            }
            MarketEvent::Trade { price, qty, .. } => {
                if *price <= 0 || *qty <= 0 {
                    self.rejected_events += 1;
                    return self.estimate_at(now_ns);
                }
                let idx = event.venue.as_u8() as usize;
                if let Some(st) = &mut self.venues[idx] {
                    st.last_trade_px_e8 = Some(*price);
                    st.last_trade_mono_ns = now_ns;
                }
            }
            MarketEvent::MarkFunding { .. } | MarketEvent::FeedStatus { .. } => {}
        }

        if self.config.lead_lag_horizon_ms.is_some() {
            self.mature_pending_lead_samples(now_ns);
        }

        let mut cached_lead_x = [0.0_f64; MAX_LEAD_LAG_VENUES];
        let mut computed_lead_x = false;
        let want_lead_x = self.config.lead_lag_horizon_ms.is_some() && moved_leader;

        let est = self.estimate_at_inner(
            now_ns,
            if want_lead_x {
                Some((&mut cached_lead_x, &mut computed_lead_x))
            } else {
                None
            },
        );
        self.last_estimate = est;

        if want_lead_x && let Some(e) = est {
            let x = if computed_lead_x {
                cached_lead_x
            } else {
                self.build_lead_features(now_ns)
            };
            self.enqueue_lead_sample_with_features(now_ns, e.fair_mid_e8, e.lead_signal_bps, x);
        }

        est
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

        let (prev_mid_f64, prev_ret_bps, prev_ret_ns) = match self.venues[idx].as_ref() {
            Some(s) if s.mid_px_e8 > 0 => (
                (s.mid_px_e8 as f64) / SCALE_F64,
                s.recent_return_bps,
                s.recent_return_mono_ns,
            ),
            _ => (0.0, 0.0, 0),
        };

        let new_mid_f64 = (mid_px_e8 as f64) / SCALE_F64;
        let raw_step_ret = if prev_mid_f64 > 0.0 {
            ((new_mid_f64 - prev_mid_f64) / prev_mid_f64) * 10_000.0
        } else {
            0.0
        };
        let recent_return_bps = if prev_mid_f64 > 0.0 {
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

        let st = self.venues[idx].get_or_insert_with(|| VenueBookState::empty(venue));
        st.venue = venue;
        st.bid_px_e8 = bid_px;
        st.bid_qty_e8 = bid_qty;
        st.ask_px_e8 = ask_px;
        st.ask_qty_e8 = ask_qty;
        st.mid_px_e8 = mid_px_e8;
        st.microprice_f64 = microprice_f64;
        st.exchange_ts_ns = exchange_ts_ns;
        st.wire_recv_mono_ns = now_ns;
        if venue == self.config.target_venue {
            st.bias_bps = 0.0;
            st.bias_initialized = true;
        }
        st.recent_return_bps = recent_return_bps;
        st.recent_return_mono_ns = now_ns;
        self.half_spreads_bps[idx] = st.half_spread_bps();
        self.active_venue_mask |= 1u32 << idx;

        if venue != self.config.target_venue && self.config.lead_lag_horizon_ms.is_some() {
            self.register_leader(venue);
        }

        // Update bounded rolling bias offset(s) whenever both venue and target are fresh.
        if venue == self.config.target_venue {
            self.refresh_all_biases_against_target(now_ns);
        } else {
            self.update_venue_bias(venue, now_ns);
        }

        Some(raw_step_ret)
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
        let Some(target_microprice) = self.venues[target_idx]
            .as_ref()
            .filter(|t| {
                t.has_valid_book() && now_ns.saturating_sub(t.wire_recv_mono_ns) <= max_age_ns
            })
            .map(|t| t.microprice_f64)
        else {
            return;
        };

        let venue_idx = venue.as_u8() as usize;
        let Some(st) = &mut self.venues[venue_idx] else {
            return;
        };
        if !st.has_valid_book() {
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
            }
            return;
        }

        let innovation = obs_bias_bps - st.bias_bps;
        if innovation.abs() > max_bias {
            // Do not allow an extreme single-venue spike to poison its own bias estimate.
            return;
        }

        let dt_ns = now_ns.saturating_sub(st.bias_last_mono_ns);
        if dt_ns == 0 {
            return;
        }
        let alpha = (1.0 - decay_half_life(dt_ns, self.inv_neg_bias_hl_ns)).clamp(0.0, 0.25);
        let next_bias = (st.bias_bps + alpha * innovation).clamp(-max_bias, max_bias);
        if next_bias.is_finite() {
            st.bias_bps = next_bias;
            st.bias_last_mono_ns = now_ns;
        }
    }

    fn mature_pending_lead_samples(&mut self, now_ns: u64) {
        let Some(horizon_ms) = self.config.lead_lag_horizon_ms else {
            return;
        };
        let horizon_ns = horizon_ms.saturating_mul(1_000_000);
        let max_stale_train_ns = horizon_ns.saturating_mul(4);
        let max_age_ns = self.config.max_age_ms.saturating_mul(1_000_000);

        let target_microprice = self.venues[self.config.target_venue.as_u8() as usize]
            .as_ref()
            .filter(|tgt| {
                tgt.has_valid_book() && now_ns.saturating_sub(tgt.wire_recv_mono_ns) <= max_age_ns
            })
            .map(|tgt| tgt.microprice_f64);

        while self.pending_len > 0 {
            let front = self.pending[self.pending_head];
            let elapsed = now_ns.saturating_sub(front.mono_ns);
            if elapsed < horizon_ns {
                break;
            }
            self.pending_head = (self.pending_head + 1) % PENDING_RING_CAP;
            self.pending_len -= 1;

            if elapsed > max_stale_train_ns {
                continue;
            }
            let Some(tgt_micro) = target_microprice else {
                continue;
            };
            if front.consensus_px_f64 <= 0.0 {
                continue;
            }

            // Predict realized target move relative to the consensus price at snapshot time
            // to avoid double-counting moves already reflected in the multi-venue consensus.
            let y_bps =
                ((tgt_micro - front.consensus_px_f64) / front.consensus_px_f64) * 10_000.0;
            if y_bps.is_finite() && y_bps.abs() <= 200.0 && front.active_dims > 0 {
                self.lead_lag_ols
                    .update_active(&front.x, y_bps, front.active_dims);
            }
        }
    }

    fn enqueue_lead_sample_with_features(
        &mut self,
        now_ns: u64,
        fair_mid_e8: i64,
        lead_signal_bps: f64,
        x: [f64; MAX_LEAD_LAG_VENUES],
    ) {
        if self.active_leaders == 0 || fair_mid_e8 <= 0 {
            return;
        }
        if x[..self.active_leaders]
            .iter()
            .all(|v| v.abs() <= 1e-9)
        {
            return;
        }

        // Recover pre-lead-signal consensus price for unbiased target-residual training.
        let fair_mid_f64 = (fair_mid_e8 as f64) / SCALE_F64;
        let denom = 1.0 + lead_signal_bps * 1e-4;
        if !denom.is_finite() || denom <= 0.5 {
            return;
        }
        let consensus_px_f64 = fair_mid_f64 / denom;
        if !consensus_px_f64.is_finite() || consensus_px_f64 <= 0.0 {
            return;
        }

        let sample = PendingLeadSample {
            mono_ns: now_ns,
            consensus_px_f64,
            x,
            active_dims: self.active_leaders,
        };

        if self.pending_len == PENDING_RING_CAP {
            // Bounded ring buffer: drop oldest pending sample on overflow.
            self.pending[self.pending_head] = sample;
            self.pending_head = (self.pending_head + 1) & (PENDING_RING_CAP - 1);
        } else {
            let tail = (self.pending_head + self.pending_len) & (PENDING_RING_CAP - 1);
            self.pending[tail] = sample;
            self.pending_len += 1;
        }
    }

    #[inline]
    fn build_lead_features(&self, now_ns: u64) -> [f64; MAX_LEAD_LAG_VENUES] {
        let max_age_ns = self.max_age_ns;
        let inv_neg_horizon = self.inv_neg_lead_horizon_ns;
        let mut x = [0.0_f64; MAX_LEAD_LAG_VENUES];
        for slot in 0..self.active_leaders {
            let Some(v) = self.leader_venues[slot] else {
                continue;
            };
            let Some(st) = self.venues[v.as_u8() as usize].as_ref() else {
                continue;
            };
            if !st.has_valid_book() || now_ns.saturating_sub(st.wire_recv_mono_ns) > max_age_ns {
                continue;
            }
            x[slot] = st.decayed_return_bps(now_ns, inv_neg_horizon);
        }
        x
    }

    /// Evaluates the robust multi-venue fair-value estimate at monotonic timestamp `now_mono_ns`.
    ///
    /// Returns `None` if fewer than `config.min_fresh_venues` fresh venues are available or if
    /// any output quantity would be non-finite or non-positive.
    #[inline]
    pub fn estimate_at(&self, now_mono_ns: u64) -> Option<FairValueEstimate> {
        self.estimate_at_inner(now_mono_ns, None)
    }

    #[inline]
    fn estimate_at_inner(
        &self,
        now_mono_ns: u64,
        lead_x_cache: Option<(&mut [f64; MAX_LEAD_LAG_VENUES], &mut bool)>,
    ) -> Option<FairValueEstimate> {
        let max_age_ns = self.max_age_ns;
        let inv_neg_stale = self.inv_neg_stale_hl_ns;
        let mut samples = [FreshSample {
            venue: VenueId::BinanceFutures,
            adj_px: 0.0,
            weight: 0.0,
            half_spread_bps: 0.0,
            dev_bps: 0.0,
        }; VenueId::COUNT];
        let mut count = 0usize;

        // Iterate only populated venues via bitmask (e.g. 8 active instead of all 18 slots).
        let mut mask = self.active_venue_mask;
        while mask != 0 {
            let idx = mask.trailing_zeros() as usize;
            mask &= mask - 1;
            let Some(st) = self.venues[idx].as_ref() else {
                continue;
            };
            if !st.has_valid_book() {
                continue;
            }
            let age_ns = now_mono_ns.saturating_sub(st.wire_recv_mono_ns);
            if age_ns > max_age_ns {
                continue;
            }
            let stale_weight = decay_half_life(age_ns, inv_neg_stale);
            let weight = self.base_weights[idx] * stale_weight;
            let bias_factor = 1.0 + st.bias_bps * 1e-4;
            if !weight.is_finite() || weight <= 0.0 || !bias_factor.is_finite() || bias_factor <= 0.0
            {
                continue;
            }
            let adj_px = st.microprice_f64 / bias_factor;
            if !adj_px.is_finite() || adj_px <= 0.0 {
                continue;
            }
            samples[count] = FreshSample {
                venue: st.venue,
                adj_px,
                weight,
                half_spread_bps: self.half_spreads_bps[idx],
                dev_bps: 0.0,
            };
            count += 1;
        }

        if count < self.config.min_fresh_venues as usize {
            return None;
        }

        // Step 1: Weighted median across fresh bias-adjusted venues.
        let med_px = weighted_median_samples(&mut samples[..count])?;

        // Step 2: Weighted MAD in bps and outlier gating (compute dev_bps once per sample).
        let inv_med_bps = 10_000.0 / med_px;
        let mut abs_devs = [(0.0_f64, 0.0_f64); VenueId::COUNT];
        for i in 0..count {
            let dev_bps = ((samples[i].adj_px - med_px) * inv_med_bps).abs();
            samples[i].dev_bps = dev_bps;
            abs_devs[i] = (dev_bps, samples[i].weight);
        }
        let mad_bps = weighted_median_pairs(&mut abs_devs[..count])?;
        let sigma_mad_bps = MAD_TO_SIGMA * mad_bps;
        let outlier_threshold_bps = self.config.outlier_mad_mult * sigma_mad_bps.max(MAD_FLOOR_BPS);

        // Step 3: Weighted mean of MAD inliers (falls back to weighted median if all gated).
        let target_state = self.venues[self.config.target_venue.as_u8() as usize]
            .as_ref()
            .filter(|s| s.has_valid_book() && now_mono_ns.saturating_sub(s.wire_recv_mono_ns) <= max_age_ns);

        let mut inlier_w_sum = 0.0_f64;
        let mut inlier_px_sum = 0.0_f64;
        let mut inlier_spreads = [(0.0_f64, 0.0_f64); VenueId::COUNT];
        let mut inlier_count = 0usize;

        for sample in &samples[..count] {
            if sample.dev_bps <= outlier_threshold_bps {
                inlier_w_sum += sample.weight;
                inlier_px_sum += sample.weight * sample.adj_px;
                if target_state.is_none() {
                    inlier_spreads[inlier_count] = (sample.half_spread_bps, sample.weight);
                }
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

        // Step 4: Optional online lead-lag adjustment (zeroed for outliers/stale leaders).
        let (lead_signal_bps, ols_resid_bps) =
            if self.config.lead_lag_horizon_ms.is_some()
                && self.lead_lag_ols.samples() >= MIN_LEAD_LAG_SAMPLES
                && self.active_leaders > 0
            {
                let mut x = self.build_lead_features(now_mono_ns);
                if let Some((cache, filled)) = lead_x_cache {
                    *cache = x;
                    *filled = true;
                }
                // Zero out any leader venue exhibiting an extreme outlier spike (> max_bias_bps).
                for sample in &samples[..count] {
                    if sample.dev_bps > self.config.max_bias_bps
                        && let Some(slot) = self.leader_slot[sample.venue.as_u8() as usize]
                    {
                        x[slot] = 0.0;
                    }
                }
                let clamp_bps = self.config.max_bias_bps.min(50.0);
                let pred = self
                    .lead_lag_ols
                    .try_predict(&x)
                    .unwrap_or(0.0)
                    .clamp(-clamp_bps, clamp_bps);
                let resid = self.lead_lag_ols.residual_std().min(50.0);
                (pred, resid)
            } else {
                (0.0, 0.0)
            };

        let fair_mid_f64 = consensus_px * (1.0 + lead_signal_bps * 1e-4);
        let fair_mid_e8 = Price::from_f64_checked(fair_mid_f64)?.raw();
        if fair_mid_e8 <= 0 {
            return None;
        }

        // Step 5: Fair bid/ask and composite uncertainty.
        let base_half_spread_bps = if target_state.is_some() {
            self.half_spreads_bps[self.config.target_venue.as_u8() as usize]
        } else if inlier_count > 0 {
            weighted_median_pairs(&mut inlier_spreads[..inlier_count]).unwrap_or(0.0)
        } else {
            0.0
        };

        let dispersion_bps = sigma_mad_bps.max(0.0);
        let effective_weight = inlier_w_sum.max(0.25);
        let uncertainty_bps = ((dispersion_bps * dispersion_bps
            + base_half_spread_bps * base_half_spread_bps
            + ols_resid_bps * ols_resid_bps)
            / effective_weight)
            .sqrt();

        let fair_half_spread_bps = base_half_spread_bps.max(0.5 * dispersion_bps).min(2_500.0);
        let fair_bid_raw =
            Price::from_f64_checked(fair_mid_f64 * (1.0 - fair_half_spread_bps * 1e-4))?.raw();
        let fair_ask_raw =
            Price::from_f64_checked(fair_mid_f64 * (1.0 + fair_half_spread_bps * 1e-4))?.raw();

        let fair_bid_e8 = fair_bid_raw.min(fair_mid_e8);
        let fair_ask_e8 = fair_ask_raw.max(fair_mid_e8);
        if fair_bid_e8 <= 0 || fair_ask_e8 < fair_bid_e8 {
            return None;
        }

        let target_bias_bps = match target_state {
            Some(tgt) => ((fair_mid_f64 - tgt.microprice_f64) / tgt.microprice_f64) * 10_000.0,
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
            fresh_venue_count: count as u8,
            lead_signal_bps,
            computed_mono_ns: now_mono_ns,
        })
    }
}

/// Inline insertion sort + weighted median for tiny stack slices (`n <= VenueId::COUNT == 18`),
/// avoiding pdqsort dispatch overhead on small fixed-size arrays.
#[inline]
fn weighted_median_samples(items: &mut [FreshSample]) -> Option<f64> {
    let n = items.len();
    if n == 0 {
        return None;
    }
    let mut total_w = items[0].weight;
    for i in 1..n {
        let key = items[i];
        total_w += key.weight;
        let mut j = i;
        while j > 0 && items[j - 1].adj_px > key.adj_px {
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
        cum += items[i].weight;
        if (cum - half).abs() <= tol && i + 1 < n {
            return Some(0.5 * (items[i].adj_px + items[i + 1].adj_px));
        }
        if cum > half {
            return Some(items[i].adj_px);
        }
    }
    Some(items[n - 1].adj_px)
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
    use super::{FreshSample, fast_exp2_neg, weighted_median_pairs, weighted_median_samples};
    use mm_core::VenueId;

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

        let mut samples = [
            FreshSample {
                venue: VenueId::BinanceFutures,
                adj_px: 10.0,
                weight: 0.1,
                half_spread_bps: 1.0,
                dev_bps: 0.0,
            },
            FreshSample {
                venue: VenueId::BybitLinear,
                adj_px: 20.0,
                weight: 0.2,
                half_spread_bps: 1.0,
                dev_bps: 0.0,
            },
            FreshSample {
                venue: VenueId::GateFutures,
                adj_px: 30.0,
                weight: 0.3,
                half_spread_bps: 1.0,
                dev_bps: 0.0,
            },
        ];
        let med_sample = weighted_median_samples(&mut samples).expect("sample median");
        assert!(
            (med_sample - 25.0).abs() < 1e-12,
            "exact tie in weighted_median_samples must average 20.0 and 30.0, got {med_sample}"
        );
    }
}
