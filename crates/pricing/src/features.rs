use std::collections::HashMap;

use mm_core::{BookLevel, L2Book, MarketEvent, NormalizedEvent, SCALE_F64, Side, SymbolId, VenueId};
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Default number of signed trade-flow imbalance EMA windows (`500ms`, `2s`, `10s`).
pub const TFI_WINDOW_COUNT: usize = 3;

/// Default L5 depth weights (`1 / (level + 1)`).
const L5_WEIGHTS: [f64; 5] = [1.0, 0.5, 1.0 / 3.0, 0.25, 0.2];

/// Errors returned when constructing `FeatureExtractor` or standalone feature calculators.
#[derive(Debug, Error, Clone, PartialEq)]
pub enum FeatureError {
    #[error("TFI window must be finite and > 0 ms, got {0}")]
    InvalidTfiWindow(f64),
    #[error("volatility halflife must be finite and > 0 ms, got {0}")]
    InvalidVolHalflife(f64),
    #[error("Garman-Klass bar duration must be > 0 ms")]
    InvalidGkBarMs,
    #[error("Garman-Klass halflife must be finite and > 0 bars, got {0}")]
    InvalidGkHalflife(f64),
    #[error("basis halflife must be finite and > 0 ms, got {0}")]
    InvalidBasisHalflife(f64),
    #[error("max_series capacity must be at least 1")]
    ZeroMaxSeries,
}

/// Configuration for per-(venue, symbol) microstructure feature extraction.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct FeatureConfig {
    /// Time constants (in ms) for signed trade flow imbalance EMAs (default `[500, 2000, 10000]`).
    pub tfi_windows_ms: [f64; TFI_WINDOW_COUNT],
    /// Half-life (in ms) for tick-return EWMA realized volatility.
    pub vol_halflife_ms: f64,
    /// Bar duration (in ms) for Garman-Klass OHLC realized volatility.
    pub gk_bar_ms: u64,
    /// Half-life (in bars) for smoothing Garman-Klass bar variance.
    pub gk_halflife_bars: f64,
    /// Half-life (in ms) for cross-venue basis mean/variance EWMA z-score.
    pub basis_halflife_ms: f64,
    /// Maximum number of `(VenueId, SymbolId)` series tracked (bounded memory).
    pub max_series: usize,
}

impl Default for FeatureConfig {
    fn default() -> Self {
        Self {
            tfi_windows_ms: [500.0, 2_000.0, 10_000.0],
            vol_halflife_ms: 10_000.0,
            gk_bar_ms: 1_000,
            gk_halflife_bars: 20.0,
            basis_halflife_ms: 30_000.0,
            max_series: 1_024,
        }
    }
}

impl FeatureConfig {
    pub fn validate(&self) -> Result<(), FeatureError> {
        for w in self.tfi_windows_ms {
            if !w.is_finite() || w <= 0.0 {
                return Err(FeatureError::InvalidTfiWindow(w));
            }
        }
        if !self.vol_halflife_ms.is_finite() || self.vol_halflife_ms <= 0.0 {
            return Err(FeatureError::InvalidVolHalflife(self.vol_halflife_ms));
        }
        if self.gk_bar_ms == 0 {
            return Err(FeatureError::InvalidGkBarMs);
        }
        if !self.gk_halflife_bars.is_finite() || self.gk_halflife_bars <= 0.0 {
            return Err(FeatureError::InvalidGkHalflife(self.gk_halflife_bars));
        }
        if !self.basis_halflife_ms.is_finite() || self.basis_halflife_ms <= 0.0 {
            return Err(FeatureError::InvalidBasisHalflife(self.basis_halflife_ms));
        }
        if self.max_series == 0 {
            return Err(FeatureError::ZeroMaxSeries);
        }
        Ok(())
    }
}

/// Point-in-time microstructure feature vector for a `(VenueId, SymbolId)` pair.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct MicrostructureSnapshot {
    pub venue: VenueId,
    pub symbol: SymbolId,
    pub mono_ns: u64,
    pub mid_px_e8: i64,
    pub spread_bps: f64,
    /// L1 orderbook imbalance `(bid_qty - ask_qty) / (bid_qty + ask_qty)` in `[-1, 1]`.
    pub imbalance_l1: f64,
    /// Depth-weighted L5 orderbook imbalance (`w_k = 1/(k+1)`) in `[-1, 1]`.
    pub imbalance_l5: f64,
    /// Microprice offset relative to mid in basis points: `(microprice - mid) / mid * 10_000`.
    pub microprice_offset_bps: f64,
    /// Signed trade flow imbalance EMAs across configured windows (default `[500ms, 2s, 10s]`) in `[-1, 1]`.
    pub trade_flow_imbalance: [f64; TFI_WINDOW_COUNT],
    /// Tick-return EWMA realized volatility in bps.
    pub realized_vol_ewma_bps: f64,
    /// Garman-Klass OHLC bar realized volatility in bps.
    pub realized_vol_gk_bps: f64,
    /// Cross-venue spread/basis z-score vs configured reference venue (if available).
    pub basis_zscore: Option<f64>,
}

/// Computes L1 orderbook imbalance in `[-1.0, 1.0]` from top-of-book bid/ask quantities.
#[inline]
pub fn orderbook_imbalance_l1(bid_qty_e8: i64, ask_qty_e8: i64) -> f64 {
    if bid_qty_e8 <= 0 && ask_qty_e8 <= 0 {
        return 0.0;
    }
    let b = bid_qty_e8.max(0) as f64;
    let a = ask_qty_e8.max(0) as f64;
    let total = b + a;
    if total <= 0.0 || !total.is_finite() {
        return 0.0;
    }
    ((b - a) / total).clamp(-1.0, 1.0)
}

/// Computes depth-weighted L5 orderbook imbalance (`w_k = 1/(k+1)`) in `[-1.0, 1.0]`.
#[inline]
pub fn orderbook_imbalance_l5(bids: &[BookLevel], asks: &[BookLevel]) -> f64 {
    let mut bid_w = 0.0_f64;
    let mut ask_w = 0.0_f64;

    for (k, lvl) in bids.iter().take(5).enumerate() {
        if lvl.qty > 0 {
            bid_w += L5_WEIGHTS[k] * (lvl.qty as f64);
        }
    }
    for (k, lvl) in asks.iter().take(5).enumerate() {
        if lvl.qty > 0 {
            ask_w += L5_WEIGHTS[k] * (lvl.qty as f64);
        }
    }

    let total = bid_w + ask_w;
    if total <= 0.0 || !total.is_finite() {
        return 0.0;
    }
    ((bid_w - ask_w) / total).clamp(-1.0, 1.0)
}

/// Computes microprice offset from mid in basis points: `(microprice - mid) / mid * 10_000`.
#[inline]
pub fn microprice_offset_bps(bid_px_e8: i64, bid_qty_e8: i64, ask_px_e8: i64, ask_qty_e8: i64) -> f64 {
    if bid_px_e8 <= 0 || ask_px_e8 <= 0 || bid_px_e8 > ask_px_e8 || bid_qty_e8 <= 0 || ask_qty_e8 <= 0 {
        return 0.0;
    }
    let b_px = bid_px_e8 as f64;
    let a_px = ask_px_e8 as f64;
    let b_q = bid_qty_e8 as f64;
    let a_q = ask_qty_e8 as f64;
    let mid = 0.5 * (b_px + a_px);
    if mid <= 0.0 {
        return 0.0;
    }
    let micro = (b_px * a_q + a_px * b_q) / (b_q + a_q);
    let offset = ((micro - mid) / mid) * 10_000.0;
    if offset.is_finite() { offset } else { 0.0 }
}

/// Multi-window time-decayed signed trade flow imbalance EMA calculator.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TradeFlowImbalance {
    windows_ms: [f64; TFI_WINDOW_COUNT],
    buy_vol: [f64; TFI_WINDOW_COUNT],
    sell_vol: [f64; TFI_WINDOW_COUNT],
    last_mono_ns: u64,
    initialized: bool,
}

impl TradeFlowImbalance {
    pub fn new(windows_ms: [f64; TFI_WINDOW_COUNT]) -> Result<Self, FeatureError> {
        for w in windows_ms {
            if !w.is_finite() || w <= 0.0 {
                return Err(FeatureError::InvalidTfiWindow(w));
            }
        }
        Ok(Self {
            windows_ms,
            buy_vol: [0.0; TFI_WINDOW_COUNT],
            sell_vol: [0.0; TFI_WINDOW_COUNT],
            last_mono_ns: 0,
            initialized: false,
        })
    }

    /// Incorporates a trade with positive fixed-point `qty_e8` and `aggressor_side` at `mono_ns`.
    #[inline]
    pub fn on_trade(&mut self, aggressor_side: Side, qty_e8: i64, mono_ns: u64) {
        if qty_e8 <= 0 {
            return;
        }
        let qty = (qty_e8 as f64) / SCALE_F64;
        if !qty.is_finite() || qty <= 0.0 {
            return;
        }

        if self.initialized {
            let dt_ms = mono_ns.saturating_sub(self.last_mono_ns) as f64 / 1_000_000.0;
            if dt_ms > 0.0 {
                for i in 0..TFI_WINDOW_COUNT {
                    let decay = (-dt_ms / self.windows_ms[i]).exp();
                    self.buy_vol[i] *= decay;
                    self.sell_vol[i] *= decay;
                }
            }
        } else {
            self.initialized = true;
        }

        match aggressor_side {
            Side::Bid => {
                for v in &mut self.buy_vol {
                    *v += qty;
                }
            }
            Side::Ask => {
                for v in &mut self.sell_vol {
                    *v += qty;
                }
            }
        }
        self.last_mono_ns = mono_ns;
    }

    /// Evaluates the time-decayed trade flow imbalance in `[-1.0, 1.0]` at `now_mono_ns`.
    #[inline]
    pub fn values_at(&self, now_mono_ns: u64) -> [f64; TFI_WINDOW_COUNT] {
        if !self.initialized {
            return [0.0; TFI_WINDOW_COUNT];
        }
        let dt_ms = now_mono_ns.saturating_sub(self.last_mono_ns) as f64 / 1_000_000.0;
        let mut out = [0.0; TFI_WINDOW_COUNT];
        for i in 0..TFI_WINDOW_COUNT {
            let decay = if dt_ms > 0.0 {
                (-dt_ms / self.windows_ms[i]).exp()
            } else {
                1.0
            };
            let b = self.buy_vol[i] * decay;
            let s = self.sell_vol[i] * decay;
            let total = b + s;
            if total > 1e-12 && total.is_finite() {
                out[i] = ((b - s) / total).clamp(-1.0, 1.0);
            }
        }
        out
    }
}

/// Realized short-horizon volatility estimator combining tick-return EWMA and Garman-Klass OHLC bars.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct VolatilityEstimator {
    vol_halflife_ms: f64,
    gk_bar_ns: u64,
    gk_alpha: f64,
    // Tick-return EWMA state
    prev_px: f64,
    prev_mono_ns: u64,
    ewma_var_bps2: f64,
    ewma_initialized: bool,
    // Garman-Klass bar state
    bar_start_ns: u64,
    bar_open: f64,
    bar_high: f64,
    bar_low: f64,
    bar_close: f64,
    bar_active: bool,
    gk_ewma_var: f64,
    gk_bars_completed: u64,
}

impl VolatilityEstimator {
    pub fn new(
        vol_halflife_ms: f64,
        gk_bar_ms: u64,
        gk_halflife_bars: f64,
    ) -> Result<Self, FeatureError> {
        if !vol_halflife_ms.is_finite() || vol_halflife_ms <= 0.0 {
            return Err(FeatureError::InvalidVolHalflife(vol_halflife_ms));
        }
        if gk_bar_ms == 0 {
            return Err(FeatureError::InvalidGkBarMs);
        }
        if !gk_halflife_bars.is_finite() || gk_halflife_bars <= 0.0 {
            return Err(FeatureError::InvalidGkHalflife(gk_halflife_bars));
        }
        let gk_alpha = (1.0 - 0.5_f64.powf(1.0 / gk_halflife_bars)).clamp(1e-6, 1.0);
        Ok(Self {
            vol_halflife_ms,
            gk_bar_ns: gk_bar_ms.saturating_mul(1_000_000),
            gk_alpha,
            prev_px: 0.0,
            prev_mono_ns: 0,
            ewma_var_bps2: 0.0,
            ewma_initialized: false,
            bar_start_ns: 0,
            bar_open: 0.0,
            bar_high: 0.0,
            bar_low: 0.0,
            bar_close: 0.0,
            bar_active: false,
            gk_ewma_var: 0.0,
            gk_bars_completed: 0,
        })
    }

    /// Updates both tick-return EWMA and Garman-Klass estimators with a positive price observation.
    #[inline]
    pub fn on_price(&mut self, px_e8: i64, mono_ns: u64) {
        if px_e8 <= 0 {
            return;
        }
        let px = (px_e8 as f64) / SCALE_F64;
        if !px.is_finite() || px <= 0.0 {
            return;
        }

        // 1. Tick-return EWMA variance (bps^2).
        if self.prev_px > 0.0 {
            let ret_bps = (px / self.prev_px).ln() * 10_000.0;
            if ret_bps.is_finite() {
                let r2 = ret_bps * ret_bps;
                if !self.ewma_initialized {
                    self.ewma_var_bps2 = r2;
                    self.ewma_initialized = true;
                } else {
                    let dt_ms =
                        (mono_ns.saturating_sub(self.prev_mono_ns) as f64 / 1_000_000.0).max(1.0);
                    let alpha = (1.0 - 0.5_f64.powf(dt_ms / self.vol_halflife_ms)).clamp(1e-6, 0.5);
                    self.ewma_var_bps2 = ((1.0 - alpha) * self.ewma_var_bps2 + alpha * r2).max(0.0);
                }
            }
        }
        self.prev_px = px;
        self.prev_mono_ns = mono_ns;

        // 2. Garman-Klass OHLC bar update.
        if !self.bar_active {
            self.bar_start_ns = mono_ns;
            self.bar_open = px;
            self.bar_high = px;
            self.bar_low = px;
            self.bar_close = px;
            self.bar_active = true;
        } else if mono_ns.saturating_sub(self.bar_start_ns) >= self.gk_bar_ns {
            let bar_var = Self::bar_gk_variance(
                self.bar_open,
                self.bar_high,
                self.bar_low,
                self.bar_close,
            );
            if self.gk_bars_completed == 0 {
                self.gk_ewma_var = bar_var;
            } else {
                self.gk_ewma_var =
                    ((1.0 - self.gk_alpha) * self.gk_ewma_var + self.gk_alpha * bar_var).max(0.0);
            }
            self.gk_bars_completed += 1;

            self.bar_start_ns = mono_ns;
            self.bar_open = px;
            self.bar_high = px;
            self.bar_low = px;
            self.bar_close = px;
        } else {
            self.bar_high = self.bar_high.max(px);
            self.bar_low = self.bar_low.min(px);
            self.bar_close = px;
        }
    }

    #[inline]
    fn bar_gk_variance(open: f64, high: f64, low: f64, close: f64) -> f64 {
        if open <= 0.0 || high <= 0.0 || low <= 0.0 || close <= 0.0 || high < low {
            return 0.0;
        }
        let hl = (high / low).ln();
        let co = (close / open).ln();
        let var = 0.5 * hl * hl - (2.0 * std::f64::consts::LN_2 - 1.0) * co * co;
        if var.is_finite() { var.max(0.0) } else { 0.0 }
    }

    #[inline]
    pub fn ewma_vol_bps(&self) -> f64 {
        let v = self.ewma_var_bps2.max(0.0).sqrt();
        if v.is_finite() { v } else { 0.0 }
    }

    #[inline]
    pub fn garman_klass_vol_bps(&self) -> f64 {
        let var = if self.gk_bars_completed > 0 {
            self.gk_ewma_var
        } else if self.bar_active {
            Self::bar_gk_variance(self.bar_open, self.bar_high, self.bar_low, self.bar_close)
        } else {
            0.0
        };
        let v = var.max(0.0).sqrt() * 10_000.0;
        if v.is_finite() { v } else { 0.0 }
    }

    #[inline]
    pub const fn completed_bars(&self) -> u64 {
        self.gk_bars_completed
    }
}

/// Strictly causal EWMA tracker for cross-venue spread / basis z-score.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct BasisZScore {
    halflife_ms: f64,
    mean_bps: f64,
    var_bps2: f64,
    last_basis_bps: f64,
    last_zscore: Option<f64>,
    last_mono_ns: u64,
    samples: u64,
}

impl BasisZScore {
    pub fn new(halflife_ms: f64) -> Result<Self, FeatureError> {
        if !halflife_ms.is_finite() || halflife_ms <= 0.0 {
            return Err(FeatureError::InvalidBasisHalflife(halflife_ms));
        }
        Ok(Self {
            halflife_ms,
            mean_bps: 0.0,
            var_bps2: 0.0,
            last_basis_bps: 0.0,
            last_zscore: None,
            last_mono_ns: 0,
            samples: 0,
        })
    }

    /// Updates the basis tracker from `(venue_mid_e8, ref_mid_e8)` and returns the causal z-score
    /// evaluated against the pre-update EWMA mean and standard deviation.
    #[inline]
    pub fn update_prices(
        &mut self,
        venue_mid_e8: i64,
        ref_mid_e8: i64,
        mono_ns: u64,
    ) -> Option<f64> {
        if venue_mid_e8 <= 0 || ref_mid_e8 <= 0 {
            return self.last_zscore;
        }
        let basis_bps = (((venue_mid_e8 as f64) - (ref_mid_e8 as f64)) / (ref_mid_e8 as f64))
            * 10_000.0;
        self.update_basis_bps(basis_bps, mono_ns)
    }

    /// Updates the basis tracker directly with a basis observation in bps.
    #[inline]
    pub fn update_basis_bps(&mut self, basis_bps: f64, mono_ns: u64) -> Option<f64> {
        if !basis_bps.is_finite() {
            return self.last_zscore;
        }
        self.last_basis_bps = basis_bps;

        if self.samples == 0 {
            self.mean_bps = basis_bps;
            self.var_bps2 = 0.0;
            self.last_mono_ns = mono_ns;
            self.samples = 1;
            self.last_zscore = None;
            return None;
        }

        // Compute strictly causal z-score against prior mean/std before incorporating the new tick.
        let z = if self.samples >= 2 && self.var_bps2 > 1e-12 {
            let std = self.var_bps2.sqrt();
            let raw = (basis_bps - self.mean_bps) / std;
            raw.is_finite().then_some(raw)
        } else {
            None
        };

        let dt_ms = (mono_ns.saturating_sub(self.last_mono_ns) as f64 / 1_000_000.0).max(1.0);
        let alpha = (1.0 - 0.5_f64.powf(dt_ms / self.halflife_ms)).clamp(1e-6, 0.5);

        let diff = basis_bps - self.mean_bps;
        let incr = alpha * diff;
        self.mean_bps += incr;
        self.var_bps2 = ((1.0 - alpha) * (self.var_bps2 + diff * incr)).max(0.0);
        self.last_mono_ns = mono_ns;
        self.samples += 1;
        self.last_zscore = z;
        z
    }

    #[inline]
    pub const fn zscore(&self) -> Option<f64> {
        self.last_zscore
    }

    #[inline]
    pub const fn mean_bps(&self) -> f64 {
        self.mean_bps
    }

    #[inline]
    pub fn std_bps(&self) -> f64 {
        let s = self.var_bps2.max(0.0).sqrt();
        if s.is_finite() { s } else { 0.0 }
    }

    #[inline]
    pub const fn last_basis_bps(&self) -> f64 {
        self.last_basis_bps
    }

    #[inline]
    pub const fn samples(&self) -> u64 {
        self.samples
    }
}

/// Stateful per-(venue, symbol) microstructure feature tracker.
#[derive(Debug, Clone)]
pub struct VenueSymbolFeatures {
    venue: VenueId,
    symbol: SymbolId,
    book: L2Book<10>,
    bbo: Option<(BookLevel, BookLevel)>,
    last_mid_e8: i64,
    last_mono_ns: u64,
    tfi: TradeFlowImbalance,
    vol: VolatilityEstimator,
    basis: BasisZScore,
}

impl VenueSymbolFeatures {
    pub fn new(
        venue: VenueId,
        symbol: SymbolId,
        config: &FeatureConfig,
    ) -> Result<Self, FeatureError> {
        config.validate()?;
        Ok(Self {
            venue,
            symbol,
            book: L2Book::new(),
            bbo: None,
            last_mid_e8: 0,
            last_mono_ns: 0,
            tfi: TradeFlowImbalance::new(config.tfi_windows_ms)?,
            vol: VolatilityEstimator::new(
                config.vol_halflife_ms,
                config.gk_bar_ms,
                config.gk_halflife_bars,
            )?,
            basis: BasisZScore::new(config.basis_halflife_ms)?,
        })
    }

    #[inline]
    pub const fn mid_px_e8(&self) -> i64 {
        self.last_mid_e8
    }

    #[inline]
    pub const fn book(&self) -> &L2Book<10> {
        &self.book
    }

    #[inline]
    pub const fn basis_tracker(&self) -> &BasisZScore {
        &self.basis
    }

    fn apply_event(&mut self, event: &NormalizedEvent) -> bool {
        let now_ns = event.timings.wire_recv_mono_ns;
        match &event.payload {
            MarketEvent::Bbo {
                bid_px,
                bid_qty,
                ask_px,
                ask_qty,
            } => {
                if *bid_px <= 0 || *ask_px <= 0 || bid_px > ask_px {
                    return false;
                }
                self.bbo = Some((
                    BookLevel::new(*bid_px, *bid_qty),
                    BookLevel::new(*ask_px, *ask_qty),
                ));
                let mid = ((*bid_px as i128 + *ask_px as i128) / 2) as i64;
                if mid > 0 {
                    self.last_mid_e8 = mid;
                    self.vol.on_price(mid, now_ns);
                }
                self.last_mono_ns = now_ns;
                true
            }
            MarketEvent::BookSnapshot { bids, asks } => {
                self.book.apply_snapshot(bids, asks, event.seq);
                if let Some((b, a)) = self.book.bbo()
                    && b.price <= a.price
                {
                    self.bbo = Some((b, a));
                    if let Some(mid) = self.book.mid_e8()
                        && mid > 0
                    {
                        self.last_mid_e8 = mid;
                        self.vol.on_price(mid, now_ns);
                    }
                    self.last_mono_ns = now_ns;
                    return true;
                }
                false
            }
            MarketEvent::BookDelta {
                side, price, qty, ..
            } => {
                if *price <= 0 {
                    return false;
                }
                self.book.apply_delta(*side, *price, *qty, event.seq);
                if let Some((b, a)) = self.book.bbo()
                    && b.price <= a.price
                {
                    self.bbo = Some((b, a));
                    if let Some(mid) = self.book.mid_e8()
                        && mid > 0
                    {
                        self.last_mid_e8 = mid;
                        self.vol.on_price(mid, now_ns);
                    }
                    self.last_mono_ns = now_ns;
                    return true;
                }
                false
            }
            MarketEvent::Trade {
                price,
                qty,
                aggressor_side,
                ..
            } => {
                if *price <= 0 || *qty <= 0 {
                    return false;
                }
                self.tfi.on_trade(*aggressor_side, *qty, now_ns);
                if self.last_mid_e8 == 0 {
                    self.vol.on_price(*price, now_ns);
                }
                self.last_mono_ns = now_ns;
                true
            }
            MarketEvent::MarkFunding { .. }
            | MarketEvent::FeedStatus { .. }
            | MarketEvent::Liquidation { .. }
            | MarketEvent::OpenInterest { .. }
            | MarketEvent::VolatilityIndex { .. } => false,
        }
    }

    pub fn snapshot(&self, now_mono_ns: u64) -> Option<MicrostructureSnapshot> {
        let (bid, ask) = self.bbo?;
        let mid_px_e8 = self.last_mid_e8;
        if mid_px_e8 <= 0 || bid.price <= 0 || ask.price <= 0 || bid.price > ask.price {
            return None;
        }
        let spread_bps = (((ask.price - bid.price) as f64) / (mid_px_e8 as f64)) * 10_000.0;
        let imbalance_l1 = orderbook_imbalance_l1(bid.qty, ask.qty);
        let imbalance_l5 = if !self.book.bids().is_empty() && !self.book.asks().is_empty() {
            orderbook_imbalance_l5(self.book.bids(), self.book.asks())
        } else {
            imbalance_l1
        };
        let micro_off = microprice_offset_bps(bid.price, bid.qty, ask.price, ask.qty);
        let tfi = self.tfi.values_at(now_mono_ns);
        let vol_ewma = self.vol.ewma_vol_bps();
        let vol_gk = self.vol.garman_klass_vol_bps();

        if !spread_bps.is_finite()
            || !imbalance_l1.is_finite()
            || !imbalance_l5.is_finite()
            || !micro_off.is_finite()
            || !vol_ewma.is_finite()
            || !vol_gk.is_finite()
        {
            return None;
        }

        Some(MicrostructureSnapshot {
            venue: self.venue,
            symbol: self.symbol,
            mono_ns: now_mono_ns,
            mid_px_e8,
            spread_bps,
            imbalance_l1,
            imbalance_l5,
            microprice_offset_bps: micro_off,
            trade_flow_imbalance: tfi,
            realized_vol_ewma_bps: vol_ewma,
            realized_vol_gk_bps: vol_gk,
            basis_zscore: self.basis.zscore(),
        })
    }
}

/// Bounded per-(venue, symbol) microstructure feature registry.
#[derive(Debug, Clone)]
pub struct FeatureExtractor {
    config: FeatureConfig,
    reference_venue: Option<VenueId>,
    series: HashMap<(VenueId, SymbolId), VenueSymbolFeatures>,
    dropped_series: u64,
    rejected_events: u64,
}

impl FeatureExtractor {
    pub fn new(config: FeatureConfig) -> Result<Self, FeatureError> {
        config.validate()?;
        Ok(Self {
            config,
            reference_venue: None,
            series: HashMap::new(),
            dropped_series: 0,
            rejected_events: 0,
        })
    }

    /// Configures a reference venue (e.g. `VenueId::BinanceFutures`) for automatic cross-venue
    /// basis z-score computation on every other venue sharing the same `SymbolId`.
    pub fn with_reference_venue(mut self, venue: VenueId) -> Self {
        self.reference_venue = Some(venue);
        self
    }

    #[inline]
    pub const fn config(&self) -> &FeatureConfig {
        &self.config
    }

    #[inline]
    pub const fn dropped_series(&self) -> u64 {
        self.dropped_series
    }

    #[inline]
    pub const fn rejected_events(&self) -> u64 {
        self.rejected_events
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.series.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.series.is_empty()
    }

    /// Processes a normalized market event and returns the updated `MicrostructureSnapshot`
    /// when top-of-book state is available for `(event.venue, event.symbol)`.
    pub fn on_event(&mut self, event: &NormalizedEvent) -> Option<MicrostructureSnapshot> {
        let key = (event.venue, event.symbol);
        if !self.series.contains_key(&key) {
            if self.series.len() >= self.config.max_series {
                self.dropped_series += 1;
                return None;
            }
            let entry = VenueSymbolFeatures::new(event.venue, event.symbol, &self.config).ok()?;
            self.series.insert(key, entry);
        }

        let applied = self.series.get_mut(&key)?.apply_event(event);
        if !applied {
            if !matches!(
                event.payload,
                MarketEvent::MarkFunding { .. }
                    | MarketEvent::FeedStatus { .. }
                    | MarketEvent::Liquidation { .. }
                    | MarketEvent::OpenInterest { .. }
                    | MarketEvent::VolatilityIndex { .. }
            ) {
                self.rejected_events += 1;
            }
            return self.snapshot(event.venue, event.symbol, event.timings.wire_recv_mono_ns);
        }

        // Update cross-venue basis z-score if a reference venue is configured and has a valid mid.
        if let Some(ref_venue) = self.reference_venue
            && event.venue != ref_venue
            && let Some(ref_mid) = self
                .series
                .get(&(ref_venue, event.symbol))
                .map(|s| s.mid_px_e8())
            && ref_mid > 0
            && let Some(st) = self.series.get_mut(&key)
            && st.mid_px_e8() > 0
            && !matches!(event.payload, MarketEvent::Trade { .. })
        {
            let mid = st.mid_px_e8();
            st.basis
                .update_prices(mid, ref_mid, event.timings.wire_recv_mono_ns);
        }

        self.snapshot(event.venue, event.symbol, event.timings.wire_recv_mono_ns)
    }

    #[inline]
    pub fn snapshot(
        &self,
        venue: VenueId,
        symbol: SymbolId,
        now_mono_ns: u64,
    ) -> Option<MicrostructureSnapshot> {
        self.series.get(&(venue, symbol))?.snapshot(now_mono_ns)
    }

    #[inline]
    pub fn series(&self, venue: VenueId, symbol: SymbolId) -> Option<&VenueSymbolFeatures> {
        self.series.get(&(venue, symbol))
    }
}
