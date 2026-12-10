//! Shared causal state trackers and feature-extraction configuration used identically by
//! offline [`crate::SignalMiner`] and online [`crate::OnlineSignalFeatureTracker`].
//!
//! Having a single owner for the feature-estimator [`FairValueConfig`], staleness/half-life
//! parameters, quote-imbalance / TFI / basis-demeaning trackers, run-length-encoded
//! [`MidHistory`], and per-venue event ingestion eliminates train/serve skew by construction.

use std::collections::VecDeque;

use mm_core::{BookLevel, L2Book, MarketEvent, NormalizedEvent, SCALE_F64, Side, VenueId};
use serde::{Deserialize, Serialize};

use crate::fair_value::{FairValueConfig, FairValueError, FairValueEstimator};
use crate::features::{
    DEFAULT_MARK_FUNDING_MAX_AGE_MS, FeatureError, MarkFundingState, TradeFlowImbalance,
    VolatilityEstimator,
};

pub(crate) const NS_PER_MS: u64 = 1_000_000;
pub(crate) const BPS_SCALE: f64 = 10_000.0;

/// Default maximum quote age in milliseconds before a quote is treated as stale (`5_000ms`).
pub const DEFAULT_MAX_QUOTE_STALENESS_MS: u64 = 5_000;

/// Default EWMA half-life (ms) for cross-venue basis de-meaning (`20_000ms`).
pub const DEFAULT_BASIS_HALFLIFE_MS: f64 = 20_000.0;

/// Default EWMA half-life (ms) for target realized volatility (`10_000ms`).
pub const DEFAULT_VOL_HALFLIFE_MS: f64 = 10_000.0;

/// Lookback horizons (ns) for per-leader return velocity features (`100ms`, `500ms`, `2s`).
pub(crate) const LEADER_RET_100MS_NS: u64 = 100 * NS_PER_MS;
pub(crate) const LEADER_RET_500MS_NS: u64 = 500 * NS_PER_MS;
pub(crate) const LEADER_RET_2S_NS: u64 = 2_000 * NS_PER_MS;

/// Recency window for the `trade_lead_200ms` indicator (`200ms`).
pub(crate) const TRADE_LEAD_WINDOW_NS: u64 = 200 * NS_PER_MS;

/// Exponential decay window for `quote_imb_1s` (`1_000ms`).
pub(crate) const QUOTE_IMB_WINDOW_MS: f64 = 1_000.0;

/// Exponential decay window for `leader_tfi_1s` (`1_000ms`).
pub(crate) const LEADER_TFI_WINDOW_MS: f64 = 1_000.0;

/// Hard upper bound on distinct mid-price runs retained in [`MidHistory`] over the `2s` lookback.
pub(crate) const MAX_MID_HISTORY: usize = 16_384;

/// Initial ring allocation once a venue receives its first valid quote (avoids steady-state
/// reallocations up to 512 mid changes per 2s while keeping unused venues at 0 bytes).
const INITIAL_MID_HISTORY_CAP: usize = 512;

/// Single canonical owner of the feature-extraction [`FairValueConfig`] used by both
/// [`crate::SignalMiner`] and [`crate::OnlineSignalFeatureTracker`].
///
/// Deliberately kept separate from any strategy's quoting [`FairValueEstimator`] (which uses
/// different target weights, staleness cutoffs, and lead-lag RLS settings).
pub fn build_feature_fv_config(
    target_venue: VenueId,
    max_quote_staleness_ms: u64,
    basis_halflife_ms: f64,
) -> FairValueConfig {
    let mut fv_cfg = FairValueConfig::for_target(target_venue);
    fv_cfg.max_age_ms = max_quote_staleness_ms;
    fv_cfg.bias_halflife_ms = basis_halflife_ms;
    fv_cfg.min_fresh_venues = 2;
    fv_cfg.lead_lag_horizon_ms = None;
    fv_cfg
}

/// Complete, serializable feature-extraction configuration shared between offline training
/// (`SignalMiner`) and online serving (`OnlineSignalFeatureTracker` via `SignalModelArtifact`).
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct SignalFeatureConfig {
    pub max_quote_staleness_ms: u64,
    pub mark_funding_max_age_ms: u64,
    pub basis_halflife_ms: f64,
    pub vol_halflife_ms: f64,
    pub feature_fv_config: FairValueConfig,
}

impl SignalFeatureConfig {
    /// Constructs default feature-extraction parameters for `target_venue` matching
    /// [`crate::SignalMinerConfig::new`].
    pub fn for_target(target_venue: VenueId) -> Self {
        Self::from_params(
            target_venue,
            DEFAULT_MAX_QUOTE_STALENESS_MS,
            DEFAULT_MARK_FUNDING_MAX_AGE_MS,
            DEFAULT_BASIS_HALFLIFE_MS,
            DEFAULT_VOL_HALFLIFE_MS,
        )
    }

    /// Constructs feature-extraction parameters from explicit staleness and half-life values,
    /// deriving `feature_fv_config` via [`build_feature_fv_config`].
    pub fn from_params(
        target_venue: VenueId,
        max_quote_staleness_ms: u64,
        mark_funding_max_age_ms: u64,
        basis_halflife_ms: f64,
        vol_halflife_ms: f64,
    ) -> Self {
        Self {
            max_quote_staleness_ms,
            mark_funding_max_age_ms,
            basis_halflife_ms,
            vol_halflife_ms,
            feature_fv_config: build_feature_fv_config(
                target_venue,
                max_quote_staleness_ms,
                basis_halflife_ms,
            ),
        }
    }

    /// Builds the dedicated feature [`FairValueEstimator`] from `self.feature_fv_config`.
    pub fn build_feature_fv(&self) -> Result<FairValueEstimator, FairValueError> {
        FairValueEstimator::new(self.feature_fv_config)
    }
}

/// Causal exponential-decay Order Flow / Quote-Update Imbalance tracker (`quote_imb_1s`).
#[derive(Debug, Clone, Copy)]
pub(crate) struct QuoteImbalanceTracker {
    window_ms: f64,
    prev_bbo: Option<(BookLevel, BookLevel)>,
    net_flow: f64,
    abs_flow: f64,
    last_ns: u64,
    initialized: bool,
}

impl QuoteImbalanceTracker {
    #[inline]
    pub(crate) const fn new(window_ms: f64) -> Self {
        Self {
            window_ms,
            prev_bbo: None,
            net_flow: 0.0,
            abs_flow: 0.0,
            last_ns: 0,
            initialized: false,
        }
    }

    #[inline]
    pub(crate) fn on_bbo(&mut self, bid: BookLevel, ask: BookLevel, now_ns: u64) {
        if let Some((prev_bid, prev_ask)) = self.prev_bbo {
            if self.initialized {
                let dt_ms = now_ns.saturating_sub(self.last_ns) as f64 / 1_000_000.0;
                if dt_ms > 0.0 {
                    let decay = (-dt_ms / self.window_ms).exp();
                    self.net_flow *= decay;
                    self.abs_flow *= decay;
                }
                // Advance last_ns right after decaying (outside mag > 0) so deep book deltas
                // or repeated identical BBOs never re-decay history over the same elapsed interval.
                self.last_ns = self.last_ns.max(now_ns);
            }
            let e_b = if bid.price > prev_bid.price {
                bid.qty as f64
            } else if bid.price < prev_bid.price {
                -(prev_bid.qty as f64)
            } else {
                (bid.qty - prev_bid.qty) as f64
            } / SCALE_F64;

            let e_a = if ask.price < prev_ask.price {
                ask.qty as f64
            } else if ask.price > prev_ask.price {
                -(prev_ask.qty as f64)
            } else {
                (ask.qty - prev_ask.qty) as f64
            } / SCALE_F64;

            let ofi = e_b - e_a;
            let mag = e_b.abs() + e_a.abs();
            if ofi.is_finite() && mag.is_finite() && mag > 0.0 {
                self.net_flow += ofi;
                self.abs_flow += mag;
                self.last_ns = self.last_ns.max(now_ns);
                self.initialized = true;
            }
        }
        self.prev_bbo = Some((bid, ask));
    }

    #[inline]
    pub(crate) fn value_at(&self, now_ns: u64) -> f64 {
        if !self.initialized {
            return 0.0;
        }
        let dt_ms = now_ns.saturating_sub(self.last_ns) as f64 / 1_000_000.0;
        let decay = if dt_ms > 0.0 {
            (-dt_ms / self.window_ms).exp()
        } else {
            1.0
        };
        let net = self.net_flow * decay;
        let abs = self.abs_flow * decay;
        if abs > 1e-12 && net.is_finite() && abs.is_finite() {
            (net / abs).clamp(-1.0, 1.0)
        } else {
            0.0
        }
    }
}

/// Strictly causal single-window trade flow imbalance tracker (`leader_tfi_1s`).
#[derive(Debug, Clone, Copy)]
pub(crate) struct SingleWindowTfi {
    window_ms: f64,
    buy_vol: f64,
    sell_vol: f64,
    last_ns: u64,
    initialized: bool,
}

impl SingleWindowTfi {
    #[inline]
    pub(crate) const fn new(window_ms: f64) -> Self {
        Self {
            window_ms,
            buy_vol: 0.0,
            sell_vol: 0.0,
            last_ns: 0,
            initialized: false,
        }
    }

    #[inline]
    pub(crate) fn on_trade(&mut self, side: Side, qty_e8: i64, now_ns: u64) {
        if qty_e8 <= 0 {
            return;
        }
        let qty = (qty_e8 as f64) / SCALE_F64;
        if !qty.is_finite() || qty <= 0.0 {
            return;
        }
        if self.initialized {
            let dt_ms = now_ns.saturating_sub(self.last_ns) as f64 / 1_000_000.0;
            if dt_ms > 0.0 {
                let decay = (-dt_ms / self.window_ms).exp();
                self.buy_vol *= decay;
                self.sell_vol *= decay;
            }
        } else {
            self.initialized = true;
        }
        match side {
            Side::Bid => self.buy_vol += qty,
            Side::Ask => self.sell_vol += qty,
        }
        self.last_ns = self.last_ns.max(now_ns);
    }

    #[inline]
    pub(crate) fn value_at(&self, now_ns: u64) -> f64 {
        if !self.initialized {
            return 0.0;
        }
        let dt_ms = now_ns.saturating_sub(self.last_ns) as f64 / 1_000_000.0;
        let decay = if dt_ms > 0.0 {
            (-dt_ms / self.window_ms).exp()
        } else {
            1.0
        };
        let b = self.buy_vol * decay;
        let s = self.sell_vol * decay;
        let tot = b + s;
        if tot > 1e-12 && tot.is_finite() {
            ((b - s) / tot).clamp(-1.0, 1.0)
        } else {
            0.0
        }
    }
}

/// Online EWMA rolling basis de-meaner per leader venue (`M-007`).
#[derive(Debug, Clone, Copy)]
pub(crate) struct DemeanedBasisTracker {
    halflife_ms: f64,
    mean_bps: f64,
    last_ns: u64,
    initialized: bool,
}

impl DemeanedBasisTracker {
    #[inline]
    pub(crate) const fn new(halflife_ms: f64) -> Self {
        Self {
            halflife_ms,
            mean_bps: 0.0,
            last_ns: 0,
            initialized: false,
        }
    }

    #[inline]
    pub(crate) const fn is_initialized(&self) -> bool {
        self.initialized
    }

    #[inline]
    pub(crate) fn update(&mut self, leader_mid_e8: i64, target_mid_e8: i64, now_ns: u64) {
        if leader_mid_e8 <= 0 || target_mid_e8 <= 0 {
            return;
        }
        let raw_bps =
            ((leader_mid_e8 as f64 - target_mid_e8 as f64) / (target_mid_e8 as f64)) * BPS_SCALE;
        if !raw_bps.is_finite() {
            return;
        }
        if !self.initialized {
            self.mean_bps = raw_bps;
            self.last_ns = now_ns;
            self.initialized = true;
            return;
        }
        let dt_ms = now_ns.saturating_sub(self.last_ns) as f64 / 1_000_000.0;
        if dt_ms > 0.0 {
            let alpha = (1.0 - 0.5_f64.powf(dt_ms / self.halflife_ms)).clamp(0.0, 1.0);
            self.mean_bps += alpha * (raw_bps - self.mean_bps);
        }
        self.last_ns = self.last_ns.max(now_ns);
    }

    #[inline]
    pub(crate) fn demeaned_bps(&self, leader_mid_e8: i64, target_mid_e8: i64) -> Option<f64> {
        if !self.initialized || leader_mid_e8 <= 0 || target_mid_e8 <= 0 {
            return None;
        }
        let raw_bps =
            ((leader_mid_e8 as f64 - target_mid_e8 as f64) / (target_mid_e8 as f64)) * BPS_SCALE;
        let dm = raw_bps - self.mean_bps;
        dm.is_finite().then_some(dm)
    }
}

/// Contiguous fresh time interval `[first_ts_ns, last_ts_ns]` during which a venue's mid price
/// remained constant at `mid_e8` (consecutive quotes within `max_staleness_ns`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct MidRun {
    first_ts_ns: u64,
    last_ts_ns: u64,
    mid_e8: i64,
}

/// Bounded, time-pruned, run-length-encoded chronological mid-price history for exact causal
/// lookback returns (`100ms`, `500ms`, `2s`) with `O(log N)` binary search.
///
/// Unchanged mid updates within `max_staleness_ns` coalesce into the trailing [`MidRun`] rather
/// than consuming slots, so high-rate feeds (>200–1000 Hz, e.g. deep L2 deltas or Binance
/// bookTicker) never evict their `500ms` or `2s` anchor points while preserving exact staleness
/// detection across real feed gaps (`> max_staleness_ns`).
#[derive(Debug, Clone)]
pub(crate) struct MidHistory {
    buf: VecDeque<MidRun>,
}

impl MidHistory {
    pub(crate) fn new() -> Self {
        Self {
            buf: VecDeque::new(),
        }
    }

    /// Records a validated positive mid price at monotonically non-decreasing `ts_ns`.
    /// Returns the number of entries evicted due to hitting [`MAX_MID_HISTORY`] (normally `0`).
    #[inline]
    pub(crate) fn push(&mut self, ts_ns: u64, mid_e8: i64, max_staleness_ns: u64) -> u64 {
        debug_assert!(mid_e8 > 0);
        if self.buf.capacity() == 0 {
            self.buf.reserve(INITIAL_MID_HISTORY_CAP);
        }

        if let Some(back) = self.buf.back_mut() {
            let eff_ts = ts_ns.max(back.last_ts_ns);
            if back.mid_e8 == mid_e8 && eff_ts.saturating_sub(back.last_ts_ns) <= max_staleness_ns {
                back.last_ts_ns = eff_ts;
            } else if back.first_ts_ns == eff_ts && back.last_ts_ns == eff_ts {
                back.mid_e8 = mid_e8;
            } else {
                self.buf.push_back(MidRun {
                    first_ts_ns: eff_ts,
                    last_ts_ns: eff_ts,
                    mid_e8,
                });
            }
        } else {
            self.buf.push_back(MidRun {
                first_ts_ns: ts_ns,
                last_ts_ns: ts_ns,
                mid_e8,
            });
        }

        // Keep at least one anchor point covering `now - LEADER_RET_2S_NS`.
        let latest_ts = self.buf.back().map_or(ts_ns, |r| r.last_ts_ns);
        let cutoff = latest_ts.saturating_sub(LEADER_RET_2S_NS);
        while self.buf.len() >= 2 && self.buf[1].first_ts_ns <= cutoff {
            self.buf.pop_front();
        }

        let mut evicted = 0u64;
        while self.buf.len() > MAX_MID_HISTORY {
            self.buf.pop_front();
            evicted += 1;
        }
        evicted
    }

    /// Evaluates the causal lookback return `(cur_mid - mid(now - lookback)) / mid(now - lookback)`
    /// in basis points, or `None` if no fresh anchor exists within `max_staleness_ns` of
    /// `now_ns - lookback_ns`.
    #[inline]
    pub(crate) fn return_bps_over(
        &self,
        now_ns: u64,
        cur_mid_e8: i64,
        lookback_ns: u64,
        max_staleness_ns: u64,
    ) -> Option<f64> {
        if cur_mid_e8 <= 0 || self.buf.is_empty() {
            return None;
        }
        let target_ts = now_ns.saturating_sub(lookback_ns);
        let idx = self.buf.partition_point(|r| r.first_ts_ns <= target_ts);
        if idx == 0 {
            return None;
        }
        let run = self.buf[idx - 1];
        // Any target_ts inside [run.first_ts_ns, run.last_ts_ns] has age <= max_staleness_ns by
        // construction of run coalescing; for target_ts > run.last_ts_ns, check exact age.
        if run.mid_e8 <= 0 || target_ts.saturating_sub(run.last_ts_ns) > max_staleness_ns {
            return None;
        }
        let ret = ((cur_mid_e8 as f64 - run.mid_e8 as f64) / (run.mid_e8 as f64)) * BPS_SCALE;
        ret.is_finite().then_some(ret)
    }
}

/// Outcome of applying one [`NormalizedEvent`] to a [`SignalVenueState`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum VenueApplyOutcome {
    /// Quote/book updated cleanly (`evictions` reports any [`MidHistory`] capacity overflow).
    QuoteUpdated { mid_history_evictions: u64 },
    /// Trade updated TFI / last-trade state.
    TradeUpdated,
    /// Valid `MarkFunding` event recorded.
    MarkFundingUpdated,
    /// Invalid `MarkFunding` event rejected.
    MarkFundingRejected,
    /// Non-price / ignored event (FeedStatus, Liquidation, OpenInterest, VolatilityIndex).
    Ignored,
    /// Well-formed `BookSnapshot` / `BookDelta` whose book is temporarily crossed or empty
    /// (for example, mid-batch on venues that send bid updates before ask removals). Counted as
    /// rejected for local BBO tracking, yet still forwarded to the feature `FairValueEstimator`
    /// so its L2 book stays synchronized.
    BookCrossedOrEmpty,
    /// Invalid price, quantity, or unseeded delta rejected.
    Rejected,
}

/// Shared per-venue causal microstructure state used by both [`crate::SignalMiner`] and
/// [`crate::OnlineSignalFeatureTracker`].
#[derive(Debug, Clone)]
pub(crate) struct SignalVenueState {
    pub(crate) observed: bool,
    pub(crate) book: L2Book<10>,
    pub(crate) book_invalidated: bool,
    pub(crate) bbo: Option<(BookLevel, BookLevel)>,
    pub(crate) mid_e8: i64,
    pub(crate) spread_bps: f64,
    pub(crate) last_quote_ns: u64,
    pub(crate) last_mid_change_ns: u64,
    pub(crate) last_trade_ns: u64,
    pub(crate) last_trade_side: Side,
    pub(crate) has_trade: bool,
    pub(crate) tfi: TradeFlowImbalance,
    pub(crate) vol: VolatilityEstimator,
    pub(crate) quote_imb: QuoteImbalanceTracker,
    pub(crate) basis: DemeanedBasisTracker,
    pub(crate) mid_history: MidHistory,
    pub(crate) mark_funding: MarkFundingState,
}

impl SignalVenueState {
    pub(crate) fn new(basis_halflife_ms: f64, vol_halflife_ms: f64) -> Result<Self, FeatureError> {
        Ok(Self {
            observed: false,
            book: L2Book::new(),
            book_invalidated: false,
            bbo: None,
            mid_e8: 0,
            spread_bps: 0.0,
            last_quote_ns: 0,
            last_mid_change_ns: 0,
            last_trade_ns: 0,
            last_trade_side: Side::Bid,
            has_trade: false,
            tfi: TradeFlowImbalance::new([250.0, 2_000.0, 10_000.0])?,
            vol: VolatilityEstimator::new(vol_halflife_ms, 1_000, 20.0)?,
            quote_imb: QuoteImbalanceTracker::new(QUOTE_IMB_WINDOW_MS),
            basis: DemeanedBasisTracker::new(basis_halflife_ms),
            mid_history: MidHistory::new(),
            mark_funding: MarkFundingState::new(),
        })
    }

    #[inline]
    pub(crate) fn is_quote_fresh(&self, now_ns: u64, max_staleness_ns: u64) -> bool {
        self.bbo.is_some()
            && self.mid_e8 > 0
            && now_ns.saturating_sub(self.last_quote_ns) <= max_staleness_ns
    }

    #[inline]
    pub(crate) fn clear_quote(&mut self) {
        self.bbo = None;
        self.mid_e8 = 0;
        self.spread_bps = 0.0;
    }

    /// Resets live book, quote, trade, flow, volatility, basis, and mid-history state after a
    /// confirmed multi-day recording outage while preserving `observed` venue identity.
    pub(crate) fn reset_live_state(&mut self, basis_halflife_ms: f64, vol_halflife_ms: f64) {
        let observed = self.observed;
        let mut fresh = Self::new(basis_halflife_ms, vol_halflife_ms)
            .expect("halflife config already validated");
        fresh.observed = observed;
        *self = fresh;
    }

    #[inline]
    pub(crate) fn apply_event(
        &mut self,
        event: &NormalizedEvent,
        now_ns: u64,
        max_staleness_ns: u64,
    ) -> VenueApplyOutcome {
        match &event.payload {
            MarketEvent::Bbo {
                bid_px,
                bid_qty,
                ask_px,
                ask_qty,
            } => {
                if *bid_px <= 0 || *ask_px <= 0 || bid_px > ask_px || *bid_qty < 0 || *ask_qty < 0 {
                    return VenueApplyOutcome::Rejected;
                }
                let evictions = self.update_quote(
                    BookLevel::new(*bid_px, *bid_qty),
                    BookLevel::new(*ask_px, *ask_qty),
                    now_ns,
                    max_staleness_ns,
                );
                VenueApplyOutcome::QuoteUpdated {
                    mid_history_evictions: evictions,
                }
            }
            MarketEvent::BookSnapshot { bids, asks } => {
                if bids.is_empty() || asks.is_empty() {
                    self.book.clear();
                    self.book_invalidated = true;
                    self.clear_quote();
                    return VenueApplyOutcome::BookCrossedOrEmpty;
                }
                self.book.apply_snapshot(bids, asks, event.seq);
                if let Some((bid, ask)) = self.book.bbo()
                    && bid.price > 0
                    && ask.price > 0
                    && bid.price <= ask.price
                {
                    self.book_invalidated = false;
                    let evictions = self.update_quote(bid, ask, now_ns, max_staleness_ns);
                    VenueApplyOutcome::QuoteUpdated {
                        mid_history_evictions: evictions,
                    }
                } else {
                    self.book.clear();
                    self.book_invalidated = true;
                    self.clear_quote();
                    VenueApplyOutcome::BookCrossedOrEmpty
                }
            }
            MarketEvent::BookDelta {
                side, price, qty, ..
            } => {
                if *price <= 0 || *qty < 0 || self.book_invalidated {
                    return VenueApplyOutcome::Rejected;
                }
                self.book.apply_delta(*side, *price, *qty, event.seq);
                if let Some((bid, ask)) = self.book.bbo()
                    && bid.price > 0
                    && ask.price > 0
                    && bid.price <= ask.price
                {
                    let evictions = self.update_quote(bid, ask, now_ns, max_staleness_ns);
                    VenueApplyOutcome::QuoteUpdated {
                        mid_history_evictions: evictions,
                    }
                } else {
                    VenueApplyOutcome::BookCrossedOrEmpty
                }
            }
            MarketEvent::Trade {
                price,
                qty,
                aggressor_side,
                ..
            } => {
                if *price <= 0 || *qty <= 0 {
                    return VenueApplyOutcome::Rejected;
                }
                self.observed = true;
                self.tfi.on_trade(*aggressor_side, *qty, now_ns);
                self.last_trade_ns = now_ns;
                self.last_trade_side = *aggressor_side;
                self.has_trade = true;
                VenueApplyOutcome::TradeUpdated
            }
            MarketEvent::MarkFunding {
                mark_px,
                index_px,
                funding_rate_e8,
                next_funding_ts_ns,
            } => {
                if self.mark_funding.update(
                    *mark_px,
                    *index_px,
                    *funding_rate_e8,
                    *next_funding_ts_ns,
                    now_ns,
                ) {
                    VenueApplyOutcome::MarkFundingUpdated
                } else {
                    VenueApplyOutcome::MarkFundingRejected
                }
            }
            MarketEvent::FeedStatus { .. }
            | MarketEvent::Liquidation { .. }
            | MarketEvent::OpenInterest { .. }
            | MarketEvent::VolatilityIndex { .. } => VenueApplyOutcome::Ignored,
        }
    }

    #[inline]
    fn update_quote(
        &mut self,
        bid: BookLevel,
        ask: BookLevel,
        now_ns: u64,
        max_staleness_ns: u64,
    ) -> u64 {
        let mid = ((bid.price as i128 + ask.price as i128) / 2) as i64;
        debug_assert!(mid > 0, "callers validate positive bid/ask prices");
        let spread = (((ask.price - bid.price) as f64) / (mid as f64)) * BPS_SCALE;
        if !spread.is_finite() {
            return 0;
        }
        self.observed = true;
        if mid != self.mid_e8 {
            self.last_mid_change_ns = now_ns;
        }
        self.bbo = Some((bid, ask));
        self.mid_e8 = mid;
        self.spread_bps = spread;
        self.last_quote_ns = now_ns;
        self.vol.on_price(mid, now_ns);
        self.quote_imb.on_bbo(bid, ask, now_ns);
        self.mid_history.push(now_ns, mid, max_staleness_ns)
    }
}
