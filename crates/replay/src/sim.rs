use std::collections::BTreeMap;

use mm_core::{
    BookLevel, CancelRequest, ClientOrderId, ExchangeOrderId, ExecutionReport, FeeSchedule, Fill,
    L2Book, MarketEvent, NormalizedEvent, OrderIntent, OrderStatus, Price, Qty, RiskGuard, SCALE,
    Side, SymbolId, TimeInForce, VenueId,
};
use mm_risk::{DetailedRiskDecision, HardRiskGuard, RiskConfigError, RiskLimits};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use thiserror::Error;

use crate::instrument::{InstrumentConfig, InstrumentSpec};

const SCALE_I128: i128 = SCALE as i128;
/// Denominator for exact integer fee math: `1 bps = 1e-4`, `bps_e6 = bps * 1e6`,
/// so `notional_e8 * bps_e6 / 1e10` yields exact quote `1e-8` fee units.
const FEE_BPS_E6_DENOM: i128 = 10_000_000_000;

/// Serde adapter for `Option<mm_core::FeeSchedule>` since `FeeSchedule` in `mm-core`
/// does not derive `Serialize`/`Deserialize`.
pub(crate) mod opt_fee_schedule_serde {
    use super::*;

    #[derive(Serialize, Deserialize)]
    struct FeeScheduleRepr {
        maker_bps: f64,
        taker_bps: f64,
    }

    pub fn serialize<S>(val: &Option<FeeSchedule>, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let repr = val.map(|f| FeeScheduleRepr {
            maker_bps: f.maker_bps,
            taker_bps: f.taker_bps,
        });
        repr.serialize(serializer)
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Option<FeeSchedule>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let repr = Option::<FeeScheduleRepr>::deserialize(deserializer)?;
        Ok(repr.map(|f| FeeSchedule {
            maker_bps: f.maker_bps,
            taker_bps: f.taker_bps,
        }))
    }
}

/// Passive maker fill model for resting limit orders.
///
/// Both models share the same liquidity accounting: a displayed opposite level can only be
/// consumed once (repeated identical BBO ticks never re-fill), and a resting order only fills
/// once the FIFO queue ahead of it at its price is known to be empty.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FillModel {
    /// Default conservative model: passive maker limit orders ONLY fill when market trades
    /// strictly through the quote price (`trade < bid` or `trade > ask`) or the opposite BBO
    /// crosses strictly through (`best_ask < bid` or `best_bid > ask`), scaled by
    /// `queue_capture_ratio` in `(0.0, 1.0]`. Prints at the quote price only advance the queue.
    #[default]
    Pessimistic,
    /// Optimistic upper bound: also fills when the opposite BBO touches the quote, or when a
    /// print at the quote price (aggressor on the opposite side) exceeds the FIFO queue ahead.
    Touch,
}

/// Deterministic zero-dependency SplitMix64 PRNG for bit-for-bit reproducible latency jitter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SplitMix64 {
    state: u64,
}

impl SplitMix64 {
    pub const fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    #[inline]
    pub fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Uniform deterministic sample in `[0, max_inclusive]`.
    #[inline]
    pub fn next_inclusive(&mut self, max_inclusive: u64) -> u64 {
        if max_inclusive == 0 {
            return 0;
        }
        if max_inclusive == u64::MAX {
            return self.next_u64();
        }
        let span = max_inclusive + 1;
        // Rejection-free Lemire-style range reduction via u128 multiply.
        (((self.next_u64() as u128) * (span as u128)) >> 64) as u64
    }
}

/// Deterministic one-way latency & seeded jitter configuration for simulated order routing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct LatencyModel {
    /// Base order submission latency in nanoseconds.
    pub submit_latency_ns: u64,
    /// Base order cancellation latency in nanoseconds.
    pub cancel_latency_ns: u64,
    /// Optional deterministic additive jitter in `[0, jitter_ns]` (ns). `0` = fixed latency.
    pub jitter_ns: u64,
    /// Seed for [`SplitMix64`] deterministic jitter.
    pub seed: u64,
}

impl Default for LatencyModel {
    fn default() -> Self {
        Self {
            submit_latency_ns: 2_000_000, // 2ms
            cancel_latency_ns: 2_000_000, // 2ms
            jitter_ns: 0,
            seed: 0x9E37_79B9_7F4A_7C15,
        }
    }
}

impl LatencyModel {
    pub const fn fixed(submit_latency_ns: u64, cancel_latency_ns: u64) -> Self {
        Self {
            submit_latency_ns,
            cancel_latency_ns,
            jitter_ns: 0,
            seed: 0x9E37_79B9_7F4A_7C15,
        }
    }

    pub const fn with_jitter(
        submit_latency_ns: u64,
        cancel_latency_ns: u64,
        jitter_ns: u64,
        seed: u64,
    ) -> Self {
        Self {
            submit_latency_ns,
            cancel_latency_ns,
            jitter_ns,
            seed,
        }
    }

    /// Returns a copy with `delta_ns` added to both submit and cancel latency (for latency stress).
    #[inline]
    pub const fn plus_ns(self, delta_ns: u64) -> Self {
        Self {
            submit_latency_ns: self.submit_latency_ns.saturating_add(delta_ns),
            cancel_latency_ns: self.cancel_latency_ns.saturating_add(delta_ns),
            jitter_ns: self.jitter_ns,
            seed: self.seed,
        }
    }
}

/// Per-venue token-bucket rate limit parameters matching real exchange order/cancel throttles.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct VenueRateLimit {
    /// Sustained order submission refill rate (orders per second).
    pub orders_per_sec: f64,
    /// Maximum order burst capacity (tokens).
    pub order_burst: u32,
    /// Sustained cancel refill rate (cancels per second).
    pub cancels_per_sec: f64,
    /// Maximum cancel burst capacity (tokens).
    pub cancel_burst: u32,
}

impl Default for VenueRateLimit {
    fn default() -> Self {
        Self {
            orders_per_sec: 20.0,
            order_burst: 20,
            cancels_per_sec: 50.0,
            cancel_burst: 50,
        }
    }
}

impl VenueRateLimit {
    pub fn validate(&self) -> Result<(), SimError> {
        if !self.orders_per_sec.is_finite() || self.orders_per_sec <= 0.0 {
            return Err(SimError::InvalidConfig(format!(
                "orders_per_sec must be finite and > 0, got {}",
                self.orders_per_sec
            )));
        }
        if self.order_burst == 0 {
            return Err(SimError::InvalidConfig(
                "order_burst must be >= 1".to_string(),
            ));
        }
        if !self.cancels_per_sec.is_finite() || self.cancels_per_sec <= 0.0 {
            return Err(SimError::InvalidConfig(format!(
                "cancels_per_sec must be finite and > 0, got {}",
                self.cancels_per_sec
            )));
        }
        if self.cancel_burst == 0 {
            return Err(SimError::InvalidConfig(
                "cancel_burst must be >= 1".to_string(),
            ));
        }
        Ok(())
    }
}

/// Per-venue token-bucket rate-limit configuration with optional venue-specific overrides.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct RateLimitConfig {
    pub default: VenueRateLimit,
    #[serde(default)]
    pub per_venue: BTreeMap<VenueId, VenueRateLimit>,
}

impl RateLimitConfig {
    pub fn uniform(limit: VenueRateLimit) -> Self {
        Self {
            default: limit,
            per_venue: BTreeMap::new(),
        }
    }

    pub fn for_venue(&self, venue: VenueId) -> VenueRateLimit {
        self.per_venue.get(&venue).copied().unwrap_or(self.default)
    }

    pub fn validate(&self) -> Result<(), SimError> {
        self.default.validate()?;
        for limit in self.per_venue.values() {
            limit.validate()?;
        }
        Ok(())
    }
}

#[derive(Debug, Error)]
pub enum SimError {
    #[error("invalid simulator configuration: {0}")]
    InvalidConfig(String),
    #[error("invalid risk limits: {0}")]
    RiskConfig(#[from] RiskConfigError),
}

/// Configuration for [`SimExchange`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SimConfig {
    pub fill_model: FillModel,
    /// Fraction of traded / crossed volume captured by passive resting orders in `Pessimistic`
    /// mode, strictly in `(0.0, 1.0]`.
    pub queue_capture_ratio: f64,
    pub latency: LatencyModel,
    /// Optional explicit fee schedule override applied across all venues.
    /// When `None`, each venue's `VenueId::default_retail_fees()` is used.
    #[serde(with = "opt_fee_schedule_serde", default)]
    pub fee_schedule: Option<FeeSchedule>,
    /// Multiplier applied to positive maker/taker fees (`2.0` for 2x fee stress).
    /// When `> 1.0`, negative maker rebates are clamped to `0.0` (never amplified).
    pub fee_multiplier: f64,
    pub rate_limit: RateLimitConfig,
    pub risk_limits: RiskLimits,
    /// Tick / lot / minimum-notional filters enforced on every submitted order.
    #[serde(default)]
    pub instruments: InstrumentConfig,
}

impl Default for SimConfig {
    fn default() -> Self {
        Self {
            fill_model: FillModel::Pessimistic,
            queue_capture_ratio: 0.5,
            latency: LatencyModel::default(),
            fee_schedule: None,
            fee_multiplier: 1.0,
            rate_limit: RateLimitConfig::default(),
            risk_limits: RiskLimits::default(),
            instruments: InstrumentConfig::default(),
        }
    }
}

impl SimConfig {
    pub fn validate(&self) -> Result<(), SimError> {
        if !self.queue_capture_ratio.is_finite()
            || self.queue_capture_ratio <= 0.0
            || self.queue_capture_ratio > 1.0
        {
            return Err(SimError::InvalidConfig(format!(
                "queue_capture_ratio must be finite and in (0.0, 1.0], got {}",
                self.queue_capture_ratio
            )));
        }
        if !self.fee_multiplier.is_finite() || self.fee_multiplier < 0.0 {
            return Err(SimError::InvalidConfig(format!(
                "fee_multiplier must be finite and >= 0.0, got {}",
                self.fee_multiplier
            )));
        }
        if let Some(fs) = self.fee_schedule
            && (!fs.maker_bps.is_finite() || !fs.taker_bps.is_finite())
        {
            return Err(SimError::InvalidConfig(
                "fee_schedule maker_bps and taker_bps must be finite".to_string(),
            ));
        }
        self.rate_limit.validate()?;
        self.risk_limits.validate()?;
        self.instruments.validate()?;
        Ok(())
    }
}

/// Cumulative execution simulator statistics.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SimStats {
    pub orders_submitted: u64,
    pub orders_accepted: u64,
    pub orders_filled: u64,
    pub orders_partially_filled: u64,
    pub orders_canceled: u64,
    pub orders_expired: u64,
    pub orders_rejected_risk: u64,
    pub orders_rejected_rate_limit: u64,
    pub orders_rejected_post_only: u64,
    /// Orders rejected for violating tick size, lot size, or minimum notional.
    #[serde(default)]
    pub orders_rejected_instrument: u64,
    /// Reduce-only orders rejected (on submit or arrival) because they could not shrink the
    /// position: flat, same side, or more than the position left after the reduce-only orders
    /// already resting on that side.
    #[serde(default)]
    pub orders_rejected_reduce_only: u64,
    /// Resting reduce-only orders cancelled because the position they were reducing closed or
    /// flipped before they filled.
    #[serde(default)]
    pub reduce_only_orders_cancelled: u64,
    pub cancels_submitted: u64,
    pub cancels_rejected_rate_limit: u64,
    pub total_fills: u64,
}

/// Outputs emitted by a single [`SimExchange`] transition, ordered strictly chronologically.
#[derive(Debug, Clone, Default)]
pub struct SimOutputs {
    pub reports: Vec<ExecutionReport>,
    pub fills: Vec<Fill>,
}

impl SimOutputs {
    pub fn is_empty(&self) -> bool {
        self.reports.is_empty() && self.fills.is_empty()
    }

    pub fn extend(&mut self, other: SimOutputs) {
        self.reports.extend(other.reports);
        self.fills.extend(other.fills);
    }
}

/// Encodes a cancel-by-client-order-id signal into an [`OrderIntent`] (`price == 0, qty == 0`)
/// so any [`mm_core::Strategy`] can emit latency-simulated cancels through `on_event`.
#[inline]
pub const fn cancel_intent(
    client_order_id: ClientOrderId,
    venue: VenueId,
    symbol: SymbolId,
    side: Side,
    now_mono_ns: u64,
) -> OrderIntent {
    OrderIntent {
        client_order_id,
        venue,
        symbol,
        side,
        price: Price::ZERO,
        qty: Qty::ZERO,
        tif: TimeInForce::Gtc,
        reduce_only: false,
        created_mono_ns: now_mono_ns,
    }
}

/// Encodes a cancel-all signal for `(venue, symbol)` (`client_order_id == 0, price == 0, qty == 0`).
#[inline]
pub const fn cancel_all_intent(venue: VenueId, symbol: SymbolId, now_mono_ns: u64) -> OrderIntent {
    OrderIntent {
        client_order_id: ClientOrderId(0),
        venue,
        symbol,
        side: Side::Bid,
        price: Price::ZERO,
        qty: Qty::ZERO,
        tif: TimeInForce::Gtc,
        reduce_only: false,
        created_mono_ns: now_mono_ns,
    }
}

/// Returns `true` if `intent` encodes a cancel or cancel-all signal (`price == 0 && qty == 0`).
#[inline]
pub const fn is_cancel_intent(intent: &OrderIntent) -> bool {
    intent.price.raw() == 0 && intent.qty.raw() == 0
}

/// Exact fixed-point (`i128` at `1e-8` scale) fee calculation.
///
/// Positive return value = fee paid in quote `1e-8` units; negative = maker rebate received.
/// Under stress (`fee_multiplier > 1.0`), negative maker rebates are clamped to `0` so stress
/// never artificially inflates rebate income.
#[inline]
pub fn calculate_fee_e8(
    price: Price,
    qty: Qty,
    is_maker: bool,
    schedule: FeeSchedule,
    fee_multiplier: f64,
) -> i64 {
    if !price.is_positive() || !qty.is_positive() {
        return 0;
    }
    let Some(notional_e8) = qty.notional_e8(price) else {
        return 0;
    };
    let base_bps = if is_maker {
        schedule.maker_bps
    } else {
        schedule.taker_bps
    };
    let eff_bps = if base_bps < 0.0 && fee_multiplier > 1.0 {
        0.0
    } else {
        base_bps * fee_multiplier
    };
    if !eff_bps.is_finite() || eff_bps == 0.0 {
        return 0;
    }
    let bps_e6 = (eff_bps * 1_000_000.0).round() as i128;
    let numer = notional_e8.saturating_mul(bps_e6);
    let rounded = if numer >= 0 {
        (numer + FEE_BPS_E6_DENOM / 2) / FEE_BPS_E6_DENOM
    } else {
        (numer - FEE_BPS_E6_DENOM / 2) / FEE_BPS_E6_DENOM
    };
    rounded.clamp(i64::MIN as i128, i64::MAX as i128) as i64
}

/// Extracts consistent `(mono_ns, wall_ns)` timestamps from a [`NormalizedEvent`].
#[inline]
pub fn event_timestamps(event: &NormalizedEvent) -> (u64, i64) {
    let raw_mono = event.timings.wire_recv_mono_ns;
    let raw_wall = if event.timings.wire_recv_wall_ns > 0 {
        event.timings.wire_recv_wall_ns
    } else if event.timings.exchange_ts_ns > 0 {
        event.timings.exchange_ts_ns
    } else {
        raw_mono as i64
    };
    let mono = if raw_mono > 0 {
        raw_mono
    } else if raw_wall > 0 {
        raw_wall as u64
    } else {
        0
    };
    (mono, raw_wall)
}

#[derive(Debug, Clone)]
struct TokenBucket {
    tokens: f64,
    capacity: f64,
    refill_per_sec: f64,
    last_mono_ns: Option<u64>,
}

impl TokenBucket {
    fn new(refill_per_sec: f64, burst: u32) -> Self {
        let cap = burst as f64;
        Self {
            tokens: cap,
            capacity: cap,
            refill_per_sec,
            last_mono_ns: None,
        }
    }

    fn try_consume(&mut self, now_mono_ns: u64) -> bool {
        if let Some(prev) = self.last_mono_ns {
            let dt_ns = now_mono_ns.saturating_sub(prev);
            if dt_ns > 0 {
                let dt_sec = (dt_ns as f64) / 1_000_000_000.0;
                self.tokens = (self.tokens + dt_sec * self.refill_per_sec).min(self.capacity);
            }
        }
        self.last_mono_ns = Some(now_mono_ns);
        if self.tokens >= 1.0 - 1e-12 {
            self.tokens = (self.tokens - 1.0).max(0.0);
            true
        } else {
            false
        }
    }
}

#[derive(Debug, Clone)]
struct VenueBuckets {
    orders: TokenBucket,
    cancels: TokenBucket,
}

impl VenueBuckets {
    fn new(limit: VenueRateLimit) -> Self {
        Self {
            orders: TokenBucket::new(limit.orders_per_sec, limit.order_burst),
            cancels: TokenBucket::new(limit.cancels_per_sec, limit.cancel_burst),
        }
    }
}

/// Market-reported book state for one `(venue, symbol)` plus the liquidity this simulator has
/// already taken from it.
///
/// Recorded market data never reflects our own executions, so every quantity we take from a
/// displayed level is remembered as a per-price "footprint" and subtracted from that level until
/// the level leaves the displayed view (price moved away or level removed). Re-sent identical
/// levels therefore stay depleted, while genuinely added size (a larger reported quantity) becomes
/// available again only for the increment above our footprint.
#[derive(Debug, Clone, Default)]
struct VenueBook {
    l2: L2Book<10>,
    bbo: Option<(BookLevel, BookLevel)>,
    /// Quantity consumed by our orders from displayed bid levels, keyed by price.
    bid_footprint: BTreeMap<i64, i64>,
    /// Quantity consumed by our orders from displayed ask levels, keyed by price.
    ask_footprint: BTreeMap<i64, i64>,
}

/// Displayed levels on `side`: the full L2 side when its top agrees with the latest BBO,
/// otherwise the BBO level alone (BBO-only venues, or L2 lagging a fresher BBO). Without a valid
/// BBO the L2 side is shown as is, unless the L2 book is crossed: then it no longer matches the
/// exchange and nothing is displayed.
fn displayed_levels<'a>(
    l2: &'a L2Book<10>,
    bbo: &'a Option<(BookLevel, BookLevel)>,
    side: Side,
) -> &'a [BookLevel] {
    let l2_side = match side {
        Side::Bid => l2.bids(),
        Side::Ask => l2.asks(),
    };
    match bbo {
        Some((bid, ask)) => {
            let top = match side {
                Side::Bid => bid,
                Side::Ask => ask,
            };
            if l2_side.first().is_some_and(|l| l.price == top.price) {
                l2_side
            } else {
                std::slice::from_ref(top)
            }
        }
        None if l2.bbo().is_some_and(|(b, a)| b.price > a.price) => &[],
        None => l2_side,
    }
}

impl VenueBook {
    fn apply_bbo(&mut self, bid_px: i64, bid_qty: i64, ask_px: i64, ask_qty: i64) -> bool {
        if bid_px <= 0 || ask_px <= 0 || bid_px > ask_px {
            return false;
        }
        let bid = BookLevel::new(bid_px, bid_qty.max(0));
        let ask = BookLevel::new(ask_px, ask_qty.max(0));
        // The BBO is the newest size of the L2 top level it shares a price with. Left alone, the
        // L2 side (displayed whenever its top price matches) would keep the older size for both
        // aggressive sweeps and passive queue-ahead.
        for (side, top) in [(Side::Bid, bid), (Side::Ask, ask)] {
            let l2_top = match side {
                Side::Bid => self.l2.best_bid(),
                Side::Ask => self.l2.best_ask(),
            };
            if l2_top.is_some_and(|l| l.price == top.price && l.qty != top.qty) {
                self.l2
                    .apply_delta(side, top.price, top.qty, self.l2.last_seq());
            }
        }
        self.bbo = Some((bid, ask));
        self.forget_footprints_outside_view();
        true
    }

    /// The L2 view just settled (a snapshot, or the last delta of a batch). Its top becomes the
    /// BBO; when a side is empty or the book is crossed there is no valid BBO, and the previous
    /// one must not linger as fillable liquidity.
    fn settle_l2_view(&mut self) -> bool {
        let valid = self.l2.bbo().filter(|(b, a)| b.price <= a.price);
        self.bbo = valid;
        self.forget_footprints_outside_view();
        valid.is_some()
    }

    fn apply_snapshot(&mut self, bids: &[BookLevel], asks: &[BookLevel], seq: u64) -> bool {
        self.l2.apply_snapshot(bids, asks, seq);
        self.settle_l2_view()
    }

    /// Applies one delta. The displayed view (and therefore footprint expiry) is only settled on
    /// the last delta of a batch, so a level briefly removed and re-added mid-batch stays depleted.
    fn apply_delta(
        &mut self,
        side: Side,
        price: i64,
        qty: i64,
        seq: u64,
        is_last_in_batch: bool,
    ) -> bool {
        if price <= 0 {
            return false;
        }
        self.l2.apply_delta(side, price, qty, seq);
        if is_last_in_batch {
            return self.settle_l2_view();
        }
        // Mid-batch the book may pass through empty or crossed states; only a valid top moves
        // the BBO until the batch settles.
        if let Some((b, a)) = self.l2.bbo()
            && b.price <= a.price
        {
            self.bbo = Some((b, a));
            return true;
        }
        false
    }

    /// Drops footprints for prices the market no longer shows anywhere (neither in the L2 view
    /// nor at the BBO): the level traded away or was pulled, so size later shown there is new
    /// liquidity. A price still listed in a lagging L2 view keeps its footprint (conservative).
    fn forget_footprints_outside_view(&mut self) {
        for side in [Side::Bid, Side::Ask] {
            let (l2_side, top) = match side {
                Side::Bid => (self.l2.bids(), self.bbo.map(|(b, _)| b.price)),
                Side::Ask => (self.l2.asks(), self.bbo.map(|(_, a)| a.price)),
            };
            let footprint = match side {
                Side::Bid => &mut self.bid_footprint,
                Side::Ask => &mut self.ask_footprint,
            };
            footprint
                .retain(|price, _| top == Some(*price) || l2_side.iter().any(|l| l.price == *price));
        }
    }

    #[inline]
    fn displayed(&self, side: Side) -> &[BookLevel] {
        displayed_levels(&self.l2, &self.bbo, side)
    }

    /// Quantity our orders already consumed from the displayed `side` level at `price`.
    #[inline]
    fn consumed_at(&self, side: Side, price: i64) -> i64 {
        let footprint = match side {
            Side::Bid => &self.bid_footprint,
            Side::Ask => &self.ask_footprint,
        };
        footprint.get(&price).copied().unwrap_or(0)
    }

    fn record_consumption(&mut self, side: Side, price: i64, qty: i64) {
        if qty <= 0 {
            return;
        }
        let footprint = match side {
            Side::Bid => &mut self.bid_footprint,
            Side::Ask => &mut self.ask_footprint,
        };
        let consumed = footprint.entry(price).or_insert(0);
        *consumed = consumed.saturating_add(qty);
    }

    /// Market-displayed quantity resting at `price` on `side`, when observable:
    /// - `Some(0)` if `price` is better than the best displayed level or falls in a gap inside the
    ///   displayed depth (nobody rests there);
    /// - `Some(qty)` if a displayed level sits exactly at `price`;
    /// - `None` if `price` is behind the deepest displayed level (size unknown).
    fn observed_level_qty(&self, side: Side, price: i64) -> Option<i64> {
        let levels = self.displayed(side);
        let best = levels.first()?;
        let worst = levels.last()?;
        let better_than_best = match side {
            Side::Bid => price > best.price,
            Side::Ask => price < best.price,
        };
        if better_than_best {
            return Some(0);
        }
        if let Some(lvl) = levels.iter().find(|l| l.price == price) {
            return Some(lvl.qty.max(0));
        }
        let inside_view = match side {
            Side::Bid => price > worst.price,
            Side::Ask => price < worst.price,
        };
        inside_view.then_some(0)
    }

    #[inline]
    fn best_bid(&self) -> Option<BookLevel> {
        self.bbo.map(|(b, _)| b)
    }

    #[inline]
    fn best_ask(&self) -> Option<BookLevel> {
        self.bbo.map(|(_, a)| a)
    }

    #[inline]
    fn mid_price(&self) -> Option<Price> {
        let (bid, ask) = self.bbo?;
        let mid = ((bid.price as i128) + (ask.price as i128)) / 2;
        if mid > 0 { Some(Price(mid as i64)) } else { None }
    }
}

#[derive(Debug, Clone)]
struct RestingOrder {
    client_order_id: ClientOrderId,
    exchange_order_id: ExchangeOrderId,
    venue: VenueId,
    symbol: SymbolId,
    side: Side,
    price: Price,
    orig_qty: Qty,
    filled_qty: Qty,
    cum_notional_e16: i128,
    cum_fee_e8: i64,
    accepted_seq: u64,
    /// May only shrink the position; never fills past it (see [`SimExchange::reducible_qty`]).
    reduce_only: bool,
    /// Market size resting ahead of this order at its price (FIFO). `None` until the level is
    /// observable; afterwards only ever decreases (prints at our price, or the displayed level
    /// shrinking below it). Passive fills require it to be `Some(0)`, except for the part of a
    /// print at our price that exceeds it.
    queue_ahead_qty: Option<i64>,
}

impl RestingOrder {
    #[inline]
    fn remaining_qty(&self) -> i64 {
        self.orig_qty.raw().saturating_sub(self.filled_qty.raw())
    }

    #[inline]
    fn avg_fill_price(&self) -> Option<Price> {
        let filled = self.filled_qty.raw() as i128;
        if filled <= 0 {
            None
        } else {
            Some(Price((self.cum_notional_e16 / filled) as i64))
        }
    }
}

#[derive(Debug, Clone)]
enum PendingAction {
    Submit {
        intent: OrderIntent,
        effective_wall_ns: i64,
    },
    Cancel {
        cancel: CancelRequest,
        effective_wall_ns: i64,
    },
    CancelAll {
        venue: VenueId,
        symbol: SymbolId,
        effective_wall_ns: i64,
    },
}

/// Deterministic, latency-injecting multi-venue exchange execution simulator with
/// integrated [`HardRiskGuard`] and per-venue token-bucket rate limiting.
pub struct SimExchange {
    cfg: SimConfig,
    rng: SplitMix64,
    risk_guard: HardRiskGuard,
    rate_buckets: BTreeMap<VenueId, VenueBuckets>,
    books: BTreeMap<(VenueId, SymbolId), VenueBook>,
    /// Chronologically ordered in-flight actions keyed by `(effective_mono_ns, action_seq)`.
    pending: BTreeMap<(u64, u64), PendingAction>,
    active_orders: BTreeMap<ClientOrderId, RestingOrder>,
    next_action_seq: u64,
    next_exch_id: u64,
    last_mono_ns: u64,
    last_wall_ns: i64,
    stats: SimStats,
    /// Precomputed `queue_capture_ratio` in `1e-8` fixed-point units for exact integer sizing.
    capture_ratio_e8: i128,
}

impl SimExchange {
    pub fn try_new(cfg: SimConfig) -> Result<Self, SimError> {
        cfg.validate()?;
        let risk_guard = HardRiskGuard::try_new(cfg.risk_limits.clone())?;
        let rng = SplitMix64::new(cfg.latency.seed);
        let capture_ratio_e8 = ((cfg.queue_capture_ratio * (SCALE as f64)).round() as i128)
            .clamp(1, SCALE_I128);
        Ok(Self {
            cfg,
            rng,
            risk_guard,
            rate_buckets: BTreeMap::new(),
            books: BTreeMap::new(),
            pending: BTreeMap::new(),
            active_orders: BTreeMap::new(),
            next_action_seq: 1,
            next_exch_id: 1,
            last_mono_ns: 0,
            last_wall_ns: 0,
            stats: SimStats::default(),
            capture_ratio_e8,
        })
    }

    #[inline]
    pub fn config(&self) -> &SimConfig {
        &self.cfg
    }

    #[inline]
    pub fn stats(&self) -> &SimStats {
        &self.stats
    }

    #[inline]
    pub fn risk_guard(&self) -> &HardRiskGuard {
        &self.risk_guard
    }

    #[inline]
    pub fn active_order_count(&self) -> usize {
        self.active_orders.len()
    }

    #[inline]
    pub fn pending_action_count(&self) -> usize {
        self.pending.len()
    }

    #[inline]
    pub fn bbo(&self, venue: VenueId, symbol: SymbolId) -> Option<(BookLevel, BookLevel)> {
        self.books.get(&(venue, symbol)).and_then(|b| b.bbo)
    }

    #[inline]
    pub fn mid_price(&self, venue: VenueId, symbol: SymbolId) -> Option<Price> {
        self.books
            .get(&(venue, symbol))
            .and_then(VenueBook::mid_price)
    }

    /// Advances simulated exchange time to `now_mono_ns`, processing all in-flight submits
    /// and cancels whose `effective_mono_ns <= now_mono_ns` in strict chronological order.
    pub fn advance_to(&mut self, now_mono_ns: u64, now_wall_ns: i64) -> SimOutputs {
        self.last_mono_ns = self.last_mono_ns.max(now_mono_ns);
        self.last_wall_ns = self.last_wall_ns.max(now_wall_ns);
        let mut out = SimOutputs::default();

        while let Some((&(eff_mono_ns, _seq), _)) = self.pending.first_key_value() {
            if eff_mono_ns > now_mono_ns {
                break;
            }
            let Some(((_mono, seq), action)) = self.pending.pop_first() else {
                break;
            };
            match action {
                PendingAction::Submit {
                    intent,
                    effective_wall_ns,
                } => {
                    self.execute_arrived_order(intent, seq, effective_wall_ns, &mut out);
                }
                PendingAction::Cancel {
                    cancel,
                    effective_wall_ns,
                } => {
                    self.execute_arrived_cancel(&cancel, effective_wall_ns, &mut out);
                }
                PendingAction::CancelAll {
                    venue,
                    symbol,
                    effective_wall_ns,
                } => {
                    self.execute_arrived_cancel_all(venue, symbol, effective_wall_ns, &mut out);
                }
            }
        }
        out
    }

    /// Processes a normalized market-data event: updates live orderbook state, updates
    /// [`HardRiskGuard`] freshness/mark prices, and evaluates resting passive orders for fills.
    pub fn on_market_event(&mut self, event: &NormalizedEvent) -> SimOutputs {
        let (mono_ns, wall_ns) = event_timestamps(event);
        self.last_mono_ns = self.last_mono_ns.max(mono_ns);
        self.last_wall_ns = self.last_wall_ns.max(wall_ns);
        self.risk_guard.record_heartbeat(mono_ns);

        let key = (event.venue, event.symbol);
        let mut out = SimOutputs::default();

        match &event.payload {
            MarketEvent::Bbo {
                bid_px,
                bid_qty,
                ask_px,
                ask_qty,
            } => {
                let book = self.books.entry(key).or_default();
                if book.apply_bbo(*bid_px, *bid_qty, *ask_px, *ask_qty) {
                    if let Some(mid) = book.mid_price() {
                        self.risk_guard
                            .record_market_data(event.venue, event.symbol, mid, mono_ns);
                    }
                    self.match_resting_against_book(event.venue, event.symbol, wall_ns, &mut out);
                }
            }
            MarketEvent::BookSnapshot { bids, asks } => {
                let book = self.books.entry(key).or_default();
                if book.apply_snapshot(bids, asks, event.seq) {
                    if let Some(mid) = book.mid_price() {
                        self.risk_guard
                            .record_market_data(event.venue, event.symbol, mid, mono_ns);
                    }
                    self.match_resting_against_book(event.venue, event.symbol, wall_ns, &mut out);
                }
            }
            MarketEvent::BookDelta {
                side,
                price,
                qty,
                is_last_in_batch,
            } => {
                let book = self.books.entry(key).or_default();
                let updated = book.apply_delta(*side, *price, *qty, event.seq, *is_last_in_batch);
                if updated && *is_last_in_batch {
                    if let Some(mid) = book.mid_price() {
                        self.risk_guard
                            .record_market_data(event.venue, event.symbol, mid, mono_ns);
                    }
                    self.match_resting_against_book(event.venue, event.symbol, wall_ns, &mut out);
                }
            }
            MarketEvent::Trade {
                price,
                qty,
                aggressor_side,
                ..
            } => {
                if *price > 0 && *qty > 0 {
                    // Seed reference mid only if no book mid has been seen yet.
                    if self
                        .risk_guard
                        .last_market_data_mono_ns(event.venue, event.symbol)
                        .is_none()
                    {
                        self.risk_guard.record_market_data(
                            event.venue,
                            event.symbol,
                            Price(*price),
                            mono_ns,
                        );
                    }
                    self.match_resting_against_trade(
                        event.venue,
                        event.symbol,
                        *price,
                        *qty,
                        *aggressor_side,
                        wall_ns,
                        &mut out,
                    );
                }
            }
            MarketEvent::MarkFunding { mark_px, .. } => {
                if *mark_px > 0 {
                    self.risk_guard.record_market_data(
                        event.venue,
                        event.symbol,
                        Price(*mark_px),
                        mono_ns,
                    );
                }
            }
            // A liquidation report is not a print (its price may be a bankruptcy price), and
            // open interest / volatility index carry no executable price: none fill orders.
            MarketEvent::FeedStatus { .. }
            | MarketEvent::Liquidation { .. }
            | MarketEvent::OpenInterest { .. }
            | MarketEvent::VolatilityIndex { .. } => {}
        }

        out
    }

    /// Submits an [`OrderIntent`] through [`HardRiskGuard`] and the per-venue token bucket.
    ///
    /// - Risk and rate-limit rejections emit an immediate `OrderStatus::Rejected` report.
    /// - Accepted intents enter the in-flight latency queue for execution at `now + submit_latency`.
    pub fn submit_order(
        &mut self,
        intent: OrderIntent,
        now_mono_ns: u64,
        now_wall_ns: i64,
    ) -> SimOutputs {
        self.stats.orders_submitted += 1;
        let mut out = SimOutputs::default();

        // 0. Venue instrument filters: off-tick prices, off-lot sizes and dust notional are
        //    rejected exactly like a real matching engine would, never rounded silently.
        let spec = self.instrument_spec(intent.venue, intent.symbol);
        if let Err(violation) = spec.check_order(&intent) {
            self.stats.orders_rejected_instrument += 1;
            out.reports.push(ExecutionReport {
                client_order_id: intent.client_order_id,
                exchange_order_id: None,
                venue: intent.venue,
                symbol: intent.symbol,
                status: OrderStatus::Rejected,
                filled_qty: Qty::ZERO,
                avg_fill_price: None,
                fee_e8: 0,
                reject_reason: Some(format!("instrument filter rejected: {violation}")),
                ts_wall_ns: now_wall_ns,
            });
            return out;
        }

        // 0b. Reduce-only must shrink the position. It is also what exempts an order from the
        //     minimum notional, so an opening order can never pass as reduce-only.
        if intent.reduce_only
            && let Some(reason) = self.reduce_only_violation(&intent)
        {
            self.reject_reduce_only(&intent, reason, now_wall_ns, &mut out);
            return out;
        }

        // 1. Pre-trade HardRiskGuard boundary (identical to live execution).
        let ctx = self
            .risk_guard
            .risk_context_for(intent.venue, intent.symbol, now_mono_ns);
        match self.risk_guard.check_order_detailed(&intent, &ctx) {
            DetailedRiskDecision::Allow => {}
            DetailedRiskDecision::Reject {
                violation,
                requires_cancel_all,
            } => {
                self.stats.orders_rejected_risk += 1;
                out.reports.push(ExecutionReport {
                    client_order_id: intent.client_order_id,
                    exchange_order_id: None,
                    venue: intent.venue,
                    symbol: intent.symbol,
                    status: OrderStatus::Rejected,
                    filled_qty: Qty::ZERO,
                    avg_fill_price: None,
                    fee_e8: 0,
                    reject_reason: Some(format!("risk rejected: {violation}")),
                    ts_wall_ns: now_wall_ns,
                });
                if requires_cancel_all {
                    self.emergency_cancel_all(now_wall_ns, &mut out);
                }
                return out;
            }
        }

        // 2. Per-venue order rate-limit token bucket.
        if !self.consume_order_token(intent.venue, now_mono_ns) {
            self.stats.orders_rejected_rate_limit += 1;
            out.reports.push(ExecutionReport {
                client_order_id: intent.client_order_id,
                exchange_order_id: None,
                venue: intent.venue,
                symbol: intent.symbol,
                status: OrderStatus::Rejected,
                filled_qty: Qty::ZERO,
                avg_fill_price: None,
                fee_e8: 0,
                reject_reason: Some(format!(
                    "rate limit exceeded: venue {} order bucket exhausted",
                    intent.venue
                )),
                ts_wall_ns: now_wall_ns,
            });
            return out;
        }

        // 3. Queue with deterministic submit latency + optional seeded jitter.
        let delay_ns = self.sample_submit_delay_ns();
        let eff_mono_ns = now_mono_ns.saturating_add(delay_ns);
        let eff_wall_ns = now_wall_ns.saturating_add(delay_ns.min(i64::MAX as u64) as i64);
        let seq = self.alloc_action_seq();
        self.pending.insert(
            (eff_mono_ns, seq),
            PendingAction::Submit {
                intent,
                effective_wall_ns: eff_wall_ns,
            },
        );
        out
    }

    /// Submits a cancel request subject to the venue's cancel token bucket and cancel latency.
    ///
    /// When rate-limited, increments `stats.cancels_rejected_rate_limit` without emitting a
    /// terminal `OrderStatus::Rejected` report so the resting order stays tracked and retriable.
    pub fn submit_cancel(
        &mut self,
        cancel: CancelRequest,
        now_mono_ns: u64,
        now_wall_ns: i64,
    ) -> SimOutputs {
        self.stats.cancels_submitted += 1;
        let out = SimOutputs::default();
        if !self.consume_cancel_token(cancel.venue, now_mono_ns) {
            self.stats.cancels_rejected_rate_limit += 1;
            return out;
        }

        let delay_ns = self.sample_cancel_delay_ns();
        let eff_mono_ns = now_mono_ns.saturating_add(delay_ns);
        let eff_wall_ns = now_wall_ns.saturating_add(delay_ns.min(i64::MAX as u64) as i64);
        let seq = self.alloc_action_seq();
        self.pending.insert(
            (eff_mono_ns, seq),
            PendingAction::Cancel {
                cancel,
                effective_wall_ns: eff_wall_ns,
            },
        );
        out
    }

    /// Submits a cancel-all request for `(venue, symbol)` subject to cancel rate limit and latency.
    pub fn submit_cancel_all(
        &mut self,
        venue: VenueId,
        symbol: SymbolId,
        now_mono_ns: u64,
        now_wall_ns: i64,
    ) -> SimOutputs {
        self.stats.cancels_submitted += 1;
        let out = SimOutputs::default();
        if !self.consume_cancel_token(venue, now_mono_ns) {
            self.stats.cancels_rejected_rate_limit += 1;
            return out;
        }
        let delay_ns = self.sample_cancel_delay_ns();
        let eff_mono_ns = now_mono_ns.saturating_add(delay_ns);
        let eff_wall_ns = now_wall_ns.saturating_add(delay_ns.min(i64::MAX as u64) as i64);
        let seq = self.alloc_action_seq();
        self.pending.insert(
            (eff_mono_ns, seq),
            PendingAction::CancelAll {
                venue,
                symbol,
                effective_wall_ns: eff_wall_ns,
            },
        );
        out
    }

    fn alloc_action_seq(&mut self) -> u64 {
        let s = self.next_action_seq;
        self.next_action_seq += 1;
        s
    }

    fn alloc_exchange_order_id(&mut self, venue: VenueId) -> ExchangeOrderId {
        let id = self.next_exch_id;
        self.next_exch_id += 1;
        ExchangeOrderId(format!("sim-{}-{id}", venue.as_u8()))
    }

    fn sample_submit_delay_ns(&mut self) -> u64 {
        let jitter = self.rng.next_inclusive(self.cfg.latency.jitter_ns);
        self.cfg.latency.submit_latency_ns.saturating_add(jitter)
    }

    fn sample_cancel_delay_ns(&mut self) -> u64 {
        let jitter = self.rng.next_inclusive(self.cfg.latency.jitter_ns);
        self.cfg.latency.cancel_latency_ns.saturating_add(jitter)
    }

    #[inline]
    fn instrument_spec(&self, venue: VenueId, symbol: SymbolId) -> InstrumentSpec {
        self.cfg.instruments.for_instrument(venue, symbol)
    }

    fn fee_schedule_for(&self, venue: VenueId) -> FeeSchedule {
        self.cfg
            .fee_schedule
            .unwrap_or_else(|| venue.default_retail_fees())
    }

    fn consume_order_token(&mut self, venue: VenueId, now_mono_ns: u64) -> bool {
        let limit = self.cfg.rate_limit.for_venue(venue);
        let buckets = self
            .rate_buckets
            .entry(venue)
            .or_insert_with(|| VenueBuckets::new(limit));
        buckets.orders.try_consume(now_mono_ns)
    }

    fn consume_cancel_token(&mut self, venue: VenueId, now_mono_ns: u64) -> bool {
        let limit = self.cfg.rate_limit.for_venue(venue);
        let buckets = self
            .rate_buckets
            .entry(venue)
            .or_insert_with(|| VenueBuckets::new(limit));
        buckets.cancels.try_consume(now_mono_ns)
    }

    fn emergency_cancel_all(&mut self, now_wall_ns: i64, out: &mut SimOutputs) {
        self.pending.clear();
        let active: Vec<RestingOrder> = std::mem::take(&mut self.active_orders)
            .into_values()
            .collect();
        for order in active {
            let avg_fill_price = order.avg_fill_price();
            self.stats.orders_canceled += 1;
            out.reports.push(ExecutionReport {
                client_order_id: order.client_order_id,
                exchange_order_id: Some(order.exchange_order_id),
                venue: order.venue,
                symbol: order.symbol,
                status: OrderStatus::Canceled,
                filled_qty: order.filled_qty,
                avg_fill_price,
                fee_e8: order.cum_fee_e8,
                reject_reason: Some("canceled by HardRiskGuard kill-switch".to_string()),
                ts_wall_ns: now_wall_ns,
            });
        }
    }

    /// Quantity a `side` order can still take off the `(venue, symbol)` position: the position
    /// on the opposite side (a long is reduced by asks), or `0` when flat or on the same side.
    fn reducible_qty(&self, venue: VenueId, symbol: SymbolId, side: Side) -> i128 {
        let pos = self
            .risk_guard
            .ledger()
            .position(venue, symbol)
            .map_or(0, |p| p.qty_e8);
        match side {
            Side::Ask => pos.max(0),
            Side::Bid => (-pos).max(0),
        }
    }

    /// Why `intent` (reduce-only) cannot be accepted now, if it cannot: it must shrink the
    /// position by no more than what the reduce-only orders already resting on its side leave.
    fn reduce_only_violation(&self, intent: &OrderIntent) -> Option<String> {
        let reducible = self.reducible_qty(intent.venue, intent.symbol, intent.side);
        if reducible == 0 {
            return Some(format!(
                "reduce-only {:?} order has no opposite position to reduce on {}",
                intent.side, intent.venue
            ));
        }
        let resting: i128 = self
            .active_orders
            .values()
            .filter(|o| {
                o.reduce_only
                    && o.venue == intent.venue
                    && o.symbol == intent.symbol
                    && o.side == intent.side
            })
            .map(|o| o.remaining_qty() as i128)
            .sum();
        let qty = intent.qty.raw() as i128;
        (resting + qty > reducible).then(|| {
            format!(
                "reduce-only qty {} plus {} already resting exceeds the {} position left to reduce",
                Qty(intent.qty.raw()),
                Qty(resting.min(i64::MAX as i128) as i64),
                Qty(reducible.min(i64::MAX as i128) as i64),
            )
        })
    }

    fn reject_reduce_only(
        &mut self,
        intent: &OrderIntent,
        reason: String,
        ts_wall_ns: i64,
        out: &mut SimOutputs,
    ) {
        self.stats.orders_rejected_reduce_only += 1;
        out.reports.push(ExecutionReport {
            client_order_id: intent.client_order_id,
            exchange_order_id: None,
            venue: intent.venue,
            symbol: intent.symbol,
            status: OrderStatus::Rejected,
            filled_qty: Qty::ZERO,
            avg_fill_price: None,
            fee_e8: 0,
            reject_reason: Some(reason),
            ts_wall_ns,
        });
    }

    fn execute_arrived_order(
        &mut self,
        intent: OrderIntent,
        accepted_seq: u64,
        effective_wall_ns: i64,
        out: &mut SimOutputs,
    ) {
        // The position may have changed while the order was in flight.
        if intent.reduce_only
            && let Some(reason) = self.reduce_only_violation(&intent)
        {
            self.reject_reduce_only(&intent, reason, effective_wall_ns, out);
            return;
        }

        let key = (intent.venue, intent.symbol);
        let would_cross = self.books.get(&key).is_some_and(|book| match intent.side {
            Side::Bid => book
                .best_ask()
                .is_some_and(|ask| intent.price.raw() >= ask.price),
            Side::Ask => book
                .best_bid()
                .is_some_and(|bid| intent.price.raw() <= bid.price),
        });

        // PostOnly rejects immediately if it would take liquidity on arrival.
        if intent.tif == TimeInForce::PostOnly && would_cross {
            self.stats.orders_rejected_post_only += 1;
            out.reports.push(ExecutionReport {
                client_order_id: intent.client_order_id,
                exchange_order_id: None,
                venue: intent.venue,
                symbol: intent.symbol,
                status: OrderStatus::Rejected,
                filled_qty: Qty::ZERO,
                avg_fill_price: None,
                fee_e8: 0,
                reject_reason: Some("post-only order would cross the book".to_string()),
                ts_wall_ns: effective_wall_ns,
            });
            return;
        }

        let exch_id = self.alloc_exchange_order_id(intent.venue);
        self.stats.orders_accepted += 1;

        // PostOnly rests passively on the book.
        if intent.tif == TimeInForce::PostOnly {
            self.rest_order(&intent, exch_id.clone(), accepted_seq, 0, 0, 0);
            out.reports.push(ExecutionReport {
                client_order_id: intent.client_order_id,
                exchange_order_id: Some(exch_id),
                venue: intent.venue,
                symbol: intent.symbol,
                status: OrderStatus::New,
                filled_qty: Qty::ZERO,
                avg_fill_price: None,
                fee_e8: 0,
                reject_reason: None,
                ts_wall_ns: effective_wall_ns,
            });
            return;
        }

        // Aggressive matching for Ioc / Fok / Gtc against displayed opposite levels, net of the
        // liquidity our earlier orders already took from them. Every fill is a whole lot multiple.
        let spec = self.instrument_spec(intent.venue, intent.symbol);
        let level_side = intent.side.opposite();
        // (price, takeable qty) per matchable level, best price first.
        let takeable: Vec<(i64, i64)> = self
            .books
            .get(&key)
            .map(|book| {
                book.displayed(level_side)
                    .iter()
                    .take_while(|lvl| level_matches(intent.side, intent.price.raw(), lvl.price))
                    .map(|lvl| {
                        let left = lvl
                            .qty
                            .saturating_sub(book.consumed_at(level_side, lvl.price));
                        (lvl.price, spec.floor_qty(left))
                    })
                    .collect()
            })
            .unwrap_or_default();

        // Check full-fill availability for FOK before executing.
        if intent.tif == TimeInForce::Fok {
            let avail: i128 = takeable.iter().map(|&(_, q)| q as i128).sum();
            if avail < intent.qty.raw() as i128 {
                self.stats.orders_expired += 1;
                out.reports.push(ExecutionReport {
                    client_order_id: intent.client_order_id,
                    exchange_order_id: Some(exch_id),
                    venue: intent.venue,
                    symbol: intent.symbol,
                    status: OrderStatus::Expired,
                    filled_qty: Qty::ZERO,
                    avg_fill_price: None,
                    fee_e8: 0,
                    reject_reason: Some("FOK insufficient liquidity at limit price".to_string()),
                    ts_wall_ns: effective_wall_ns,
                });
                return;
            }
        }

        let mut remaining = intent.qty.raw();
        let mut total_filled: i64 = 0;
        let mut cum_notional_e16: i128 = 0;
        let mut cum_fee_e8: i64 = 0;
        let schedule = self.fee_schedule_for(intent.venue);

        for &(level_px, level_takeable) in &takeable {
            if remaining <= 0 {
                break;
            }
            let take_qty = remaining.min(level_takeable);
            if take_qty <= 0 {
                continue;
            }
            let fill_price = Price(level_px);
            let fill_qty = Qty(take_qty);
            let fee_e8 = calculate_fee_e8(
                fill_price,
                fill_qty,
                false, // aggressive fill is always taker
                schedule,
                self.cfg.fee_multiplier,
            );

            remaining -= take_qty;
            total_filled += take_qty;
            cum_notional_e16 += (take_qty as i128) * (fill_price.raw() as i128);
            cum_fee_e8 = cum_fee_e8.saturating_add(fee_e8);
            if let Some(book) = self.books.get_mut(&key) {
                book.record_consumption(level_side, level_px, take_qty);
            }

            let fill = Fill {
                client_order_id: intent.client_order_id,
                exchange_order_id: Some(exch_id.clone()),
                venue: intent.venue,
                symbol: intent.symbol,
                side: intent.side,
                price: fill_price,
                qty: fill_qty,
                fee_e8,
                is_maker: false,
                fill_wall_ns: effective_wall_ns,
            };
            self.risk_guard.on_fill(&fill);
            self.stats.total_fills += 1;
            out.fills.push(fill);
        }

        let avg_fill_price = if total_filled > 0 {
            Some(Price((cum_notional_e16 / (total_filled as i128)) as i64))
        } else {
            None
        };

        if remaining == 0 {
            self.stats.orders_filled += 1;
            out.reports.push(ExecutionReport {
                client_order_id: intent.client_order_id,
                exchange_order_id: Some(exch_id),
                venue: intent.venue,
                symbol: intent.symbol,
                status: OrderStatus::Filled,
                filled_qty: Qty(total_filled),
                avg_fill_price,
                fee_e8: cum_fee_e8,
                reject_reason: None,
                ts_wall_ns: effective_wall_ns,
            });
        } else if intent.tif == TimeInForce::Ioc || intent.tif == TimeInForce::Fok {
            self.stats.orders_expired += 1;
            out.reports.push(ExecutionReport {
                client_order_id: intent.client_order_id,
                exchange_order_id: Some(exch_id),
                venue: intent.venue,
                symbol: intent.symbol,
                status: OrderStatus::Expired,
                filled_qty: Qty(total_filled),
                avg_fill_price,
                fee_e8: cum_fee_e8,
                reject_reason: None,
                ts_wall_ns: effective_wall_ns,
            });
        } else {
            // GTC: rest any remaining quantity passively on the book.
            let status = if total_filled > 0 {
                self.stats.orders_partially_filled += 1;
                OrderStatus::PartiallyFilled
            } else {
                OrderStatus::New
            };
            self.rest_order(
                &intent,
                exch_id.clone(),
                accepted_seq,
                total_filled,
                cum_notional_e16,
                cum_fee_e8,
            );
            out.reports.push(ExecutionReport {
                client_order_id: intent.client_order_id,
                exchange_order_id: Some(exch_id),
                venue: intent.venue,
                symbol: intent.symbol,
                status,
                filled_qty: Qty(total_filled),
                avg_fill_price,
                fee_e8: cum_fee_e8,
                reject_reason: None,
                ts_wall_ns: effective_wall_ns,
            });
        }
    }

    /// Inserts a resting order, seeding its FIFO queue-ahead from the market size displayed at
    /// its price on arrival (unknown when the price sits behind the visible depth).
    fn rest_order(
        &mut self,
        intent: &OrderIntent,
        exchange_order_id: ExchangeOrderId,
        accepted_seq: u64,
        filled_raw: i64,
        cum_notional_e16: i128,
        cum_fee_e8: i64,
    ) {
        let queue_ahead_qty = self
            .books
            .get(&(intent.venue, intent.symbol))
            .and_then(|book| book.observed_level_qty(intent.side, intent.price.raw()));
        self.active_orders.insert(
            intent.client_order_id,
            RestingOrder {
                client_order_id: intent.client_order_id,
                exchange_order_id,
                venue: intent.venue,
                symbol: intent.symbol,
                side: intent.side,
                price: intent.price,
                orig_qty: intent.qty,
                filled_qty: Qty(filled_raw),
                cum_notional_e16,
                cum_fee_e8,
                accepted_seq,
                reduce_only: intent.reduce_only,
                queue_ahead_qty,
            },
        );
    }

    fn execute_arrived_cancel(
        &mut self,
        cancel: &CancelRequest,
        effective_wall_ns: i64,
        out: &mut SimOutputs,
    ) {
        if let Some(order) = self.active_orders.remove(&cancel.client_order_id) {
            let avg_fill_price = order.avg_fill_price();
            self.stats.orders_canceled += 1;
            out.reports.push(ExecutionReport {
                client_order_id: order.client_order_id,
                exchange_order_id: Some(order.exchange_order_id),
                venue: order.venue,
                symbol: order.symbol,
                status: OrderStatus::Canceled,
                filled_qty: order.filled_qty,
                avg_fill_price,
                fee_e8: order.cum_fee_e8,
                reject_reason: None,
                ts_wall_ns: effective_wall_ns,
            });
        }
    }

    fn execute_arrived_cancel_all(
        &mut self,
        venue: VenueId,
        symbol: SymbolId,
        effective_wall_ns: i64,
        out: &mut SimOutputs,
    ) {
        let to_cancel: Vec<ClientOrderId> = self
            .active_orders
            .iter()
            .filter(|(_, o)| o.venue == venue && o.symbol == symbol)
            .map(|(&id, _)| id)
            .collect();
        for id in to_cancel {
            if let Some(order) = self.active_orders.remove(&id) {
                let avg_fill_price = order.avg_fill_price();
                self.stats.orders_canceled += 1;
                out.reports.push(ExecutionReport {
                    client_order_id: order.client_order_id,
                    exchange_order_id: Some(order.exchange_order_id),
                    venue: order.venue,
                    symbol: order.symbol,
                    status: OrderStatus::Canceled,
                    filled_qty: order.filled_qty,
                    avg_fill_price,
                    fee_e8: order.cum_fee_e8,
                    reject_reason: None,
                    ts_wall_ns: effective_wall_ns,
                });
            }
        }
    }

    /// Evaluates all resting orders on `(venue, symbol)` against a printed market trade.
    ///
    /// - A print strictly through an order's price means its whole price level traded away, so
    ///   the queue ahead is cleared and the order fills (scaled by `queue_capture_ratio` under
    ///   [`FillModel::Pessimistic`]).
    /// - A print exactly at the order's price with the aggressor on the opposite side consumes
    ///   FIFO queue ahead first; under [`FillModel::Touch`] only the part beyond the queue fills.
    ///   Prints from the same side (a buyer lifting at our bid price) never touch our queue.
    #[allow(clippy::too_many_arguments)]
    fn match_resting_against_trade(
        &mut self,
        venue: VenueId,
        symbol: SymbolId,
        trade_price: i64,
        trade_qty: i64,
        aggressor_side: Side,
        wall_ns: i64,
        out: &mut SimOutputs,
    ) {
        let touch_fills = self.cfg.fill_model == FillModel::Touch;
        // (id, side, price, accepted_seq, max qty of this print that reaches the order).
        let mut eligible: Vec<(ClientOrderId, Side, i64, u64, i64)> = Vec::new();
        for o in self
            .active_orders
            .values_mut()
            .filter(|o| o.venue == venue && o.symbol == symbol)
        {
            let px = o.price.raw();
            let through = match o.side {
                Side::Bid => trade_price < px,
                Side::Ask => trade_price > px,
            };
            if through {
                o.queue_ahead_qty = Some(0);
                eligible.push((o.client_order_id, o.side, px, o.accepted_seq, trade_qty));
                continue;
            }
            if trade_price != px || aggressor_side != o.side.opposite() {
                continue;
            }
            // Unknown queue (level never observed): no progress can be attributed, no fill.
            let Some(ahead) = o.queue_ahead_qty else {
                continue;
            };
            let consumed_ahead = ahead.min(trade_qty);
            o.queue_ahead_qty = Some(ahead - consumed_ahead);
            let reaches_order = trade_qty - consumed_ahead;
            if touch_fills && reaches_order > 0 {
                eligible.push((o.client_order_id, o.side, px, o.accepted_seq, reaches_order));
            }
        }

        if eligible.is_empty() {
            return;
        }

        // Price-time priority: bids highest price first, asks lowest first, then earliest accept.
        eligible.sort_by(|a, b| {
            a.1.as_u8().cmp(&b.1.as_u8()).then_with(|| match a.1 {
                Side::Bid => b.2.cmp(&a.2).then_with(|| a.3.cmp(&b.3)),
                Side::Ask => a.2.cmp(&b.2).then_with(|| a.3.cmp(&b.3)),
            })
        });

        let mut remaining_vol = self.available_passive_qty(trade_qty);
        // Our own earlier orders at the same price share the part of the print that passed the
        // market queue (they sit ahead of later ones in FIFO).
        let mut same_px: Option<(Side, i64)> = None;
        let mut filled_at_px: i64 = 0;
        for (id, side, px, _, reaches_order) in eligible {
            if remaining_vol <= 0 {
                break;
            }
            if same_px != Some((side, px)) {
                same_px = Some((side, px));
                filled_at_px = 0;
            }
            let cap = remaining_vol.min(reaches_order.saturating_sub(filled_at_px));
            let filled = self.apply_passive_fill(id, cap, wall_ns, out);
            remaining_vol = remaining_vol.saturating_sub(filled);
            filled_at_px = filled_at_px.saturating_add(filled);
        }
    }

    /// Lowers each resting order's FIFO queue-ahead to the market size now displayed at its
    /// price (cancels and fills ahead of us), seeding it on first observation.
    fn refresh_queue_ahead(&mut self, venue: VenueId, symbol: SymbolId) {
        let Some(book) = self.books.get(&(venue, symbol)) else {
            return;
        };
        for o in self
            .active_orders
            .values_mut()
            .filter(|o| o.venue == venue && o.symbol == symbol)
        {
            if let Some(observed) = book.observed_level_qty(o.side, o.price.raw()) {
                o.queue_ahead_qty = Some(o.queue_ahead_qty.map_or(observed, |q| q.min(observed)));
            }
        }
    }

    /// Evaluates all resting orders on `(venue, symbol)` against the updated opposite BBO.
    ///
    /// Each opposite level can only be consumed once: fills are recorded in the book footprint,
    /// so a repeated identical BBO tick cannot re-fill a resting order.
    fn match_resting_against_book(
        &mut self,
        venue: VenueId,
        symbol: SymbolId,
        wall_ns: i64,
        out: &mut SimOutputs,
    ) {
        self.refresh_queue_ahead(venue, symbol);
        let Some((best_bid, best_ask)) = self.bbo(venue, symbol) else {
            return;
        };
        // Resting Bids match the best ask; resting Asks match the best bid.
        self.match_resting_side_against_level(venue, symbol, Side::Bid, best_ask, wall_ns, out);
        self.match_resting_side_against_level(venue, symbol, Side::Ask, best_bid, wall_ns, out);
    }

    fn match_resting_side_against_level(
        &mut self,
        venue: VenueId,
        symbol: SymbolId,
        order_side: Side,
        level: BookLevel,
        wall_ns: i64,
        out: &mut SimOutputs,
    ) {
        let level_side = order_side.opposite();
        let consumed = self
            .books
            .get(&(venue, symbol))
            .map_or(0, |b| b.consumed_at(level_side, level.price));
        let avail = self
            .available_passive_qty(level.qty)
            .saturating_sub(consumed);
        if avail <= 0 {
            return;
        }

        let mut ids: Vec<(ClientOrderId, i64, u64)> = self
            .active_orders
            .values()
            .filter(|o| {
                o.venue == venue
                    && o.symbol == symbol
                    && o.side == order_side
                    && o.queue_ahead_qty == Some(0)
                    && passive_price_triggered(
                        order_side,
                        o.price.raw(),
                        level.price,
                        self.cfg.fill_model,
                    )
            })
            .map(|o| (o.client_order_id, o.price.raw(), o.accepted_seq))
            .collect();
        match order_side {
            Side::Bid => ids.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.2.cmp(&b.2))),
            Side::Ask => ids.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.2.cmp(&b.2))),
        }

        let mut rem = avail;
        let mut taken: i64 = 0;
        for (id, _, _) in ids {
            if rem <= 0 {
                break;
            }
            let filled = self.apply_passive_fill(id, rem, wall_ns, out);
            rem = rem.saturating_sub(filled);
            taken = taken.saturating_add(filled);
        }
        if let Some(book) = self.books.get_mut(&(venue, symbol)) {
            book.record_consumption(level_side, level.price, taken);
        }
    }

    #[inline]
    fn available_passive_qty(&self, market_qty: i64) -> i64 {
        if market_qty <= 0 {
            return 0;
        }
        match self.cfg.fill_model {
            FillModel::Pessimistic => {
                (((market_qty as i128) * self.capture_ratio_e8) / SCALE_I128)
                    .min(i64::MAX as i128) as i64
            }
            FillModel::Touch => market_qty,
        }
    }

    /// Fills up to `max_qty` (rounded down to whole lots) on resting order `id` as a passive maker
    /// fill at the resting limit price. Returns the actual filled quantity (`1e-8` units).
    fn apply_passive_fill(
        &mut self,
        id: ClientOrderId,
        max_qty: i64,
        wall_ns: i64,
        out: &mut SimOutputs,
    ) -> i64 {
        let Some(order) = self.active_orders.get(&id) else {
            return 0;
        };
        let spec = self.instrument_spec(order.venue, order.symbol);
        let mut fill_cap = order.remaining_qty().min(max_qty);
        if order.reduce_only {
            // Other fills may have shrunk the position since this order was accepted.
            let reducible = self.reducible_lot_qty(order.venue, order.symbol, order.side);
            if reducible == 0 {
                self.cancel_unreducible(id, wall_ns, out);
                return 0;
            }
            fill_cap = fill_cap.min(reducible);
        }
        let fill_raw = spec.floor_qty(fill_cap);
        if fill_raw <= 0 {
            return 0;
        }

        let venue = order.venue;
        let symbol = order.symbol;
        let side = order.side;
        let reduce_only = order.reduce_only;
        let fill_price = order.price;
        let exch_id = order.exchange_order_id.clone();
        let schedule = self.fee_schedule_for(venue);
        let fee_e8 = calculate_fee_e8(
            fill_price,
            Qty(fill_raw),
            true, // resting order fill is always maker
            schedule,
            self.cfg.fee_multiplier,
        );

        let (done, cum_filled, avg_px, cum_fee) = {
            let o = self.active_orders.get_mut(&id).expect("checked above");
            o.filled_qty = Qty(o.filled_qty.raw().saturating_add(fill_raw));
            o.cum_notional_e16 += (fill_raw as i128) * (fill_price.raw() as i128);
            o.cum_fee_e8 = o.cum_fee_e8.saturating_add(fee_e8);
            (
                o.remaining_qty() <= 0,
                o.filled_qty,
                o.avg_fill_price(),
                o.cum_fee_e8,
            )
        };

        let status = if done {
            self.active_orders.remove(&id);
            self.stats.orders_filled += 1;
            OrderStatus::Filled
        } else {
            self.stats.orders_partially_filled += 1;
            OrderStatus::PartiallyFilled
        };

        let fill = Fill {
            client_order_id: id,
            exchange_order_id: Some(exch_id.clone()),
            venue,
            symbol,
            side,
            price: fill_price,
            qty: Qty(fill_raw),
            fee_e8,
            is_maker: true,
            fill_wall_ns: wall_ns,
        };
        self.risk_guard.on_fill(&fill);
        self.stats.total_fills += 1;
        out.fills.push(fill);
        out.reports.push(ExecutionReport {
            client_order_id: id,
            exchange_order_id: Some(exch_id),
            venue,
            symbol,
            status,
            filled_qty: cum_filled,
            avg_fill_price: avg_px,
            fee_e8: cum_fee,
            reject_reason: None,
            ts_wall_ns: wall_ns,
        });

        // This fill may itself have used up the position: the remainder would otherwise rest
        // as an order that can never fill.
        if reduce_only && !done && self.reducible_lot_qty(venue, symbol, side) == 0 {
            self.cancel_unreducible(id, wall_ns, out);
        }

        fill_raw
    }

    /// Whole-lot quantity a reduce-only `side` order can still take off the `(venue, symbol)`
    /// position (`0` once less than one lot is left to reduce).
    fn reducible_lot_qty(&self, venue: VenueId, symbol: SymbolId, side: Side) -> i64 {
        let reducible = self.reducible_qty(venue, symbol, side);
        self.instrument_spec(venue, symbol)
            .floor_qty(reducible.min(i64::MAX as i128) as i64)
    }

    /// Cancels resting reduce-only order `id` once less than one lot of its position is left:
    /// it can no longer reduce anything, and filling it would open or flip a position.
    fn cancel_unreducible(&mut self, id: ClientOrderId, wall_ns: i64, out: &mut SimOutputs) {
        let Some(order) = self.active_orders.remove(&id) else {
            return;
        };
        self.stats.reduce_only_orders_cancelled += 1;
        self.stats.orders_canceled += 1;
        out.reports.push(ExecutionReport {
            client_order_id: order.client_order_id,
            avg_fill_price: order.avg_fill_price(),
            exchange_order_id: Some(order.exchange_order_id),
            venue: order.venue,
            symbol: order.symbol,
            status: OrderStatus::Canceled,
            filled_qty: order.filled_qty,
            fee_e8: order.cum_fee_e8,
            reject_reason: Some(
                "reduce-only order cancelled: less than one lot of opposite position left to reduce"
                    .to_string(),
            ),
            ts_wall_ns: wall_ns,
        });
    }
}

#[inline]
const fn level_matches(aggressive_side: Side, limit_px: i64, resting_px: i64) -> bool {
    match aggressive_side {
        Side::Bid => resting_px <= limit_px,
        Side::Ask => resting_px >= limit_px,
    }
}

#[inline]
const fn passive_price_triggered(
    order_side: Side,
    order_px: i64,
    market_px: i64,
    model: FillModel,
) -> bool {
    match (order_side, model) {
        (Side::Bid, FillModel::Pessimistic) => market_px < order_px,
        (Side::Bid, FillModel::Touch) => market_px <= order_px,
        (Side::Ask, FillModel::Pessimistic) => market_px > order_px,
        (Side::Ask, FillModel::Touch) => market_px >= order_px,
    }
}
