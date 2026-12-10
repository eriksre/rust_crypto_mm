use std::fmt;
use std::str::FromStr;

use mm_core::{
    ClientOrderId, ExecutionReport, L2Book, MarketEvent, NormalizedEvent, OrderIntent, Price, Qty,
    SCALE, Side, Strategy, SymbolId, TimeInForce, VenueId,
};
use mm_pricing::{
    FairValueConfig, FairValueEstimator, FeatureConfig, FeatureExtractor,
    OnlineSignalFeatureTracker, OnlineTrackerDiagnostics, SignalModelArtifact, SignalModelError,
    SignalPrediction, StackedSignalEvaluator,
};
use serde::{Deserialize, Serialize};
use tracing::warn;

use crate::engine::ReplayError;
use crate::instrument::InstrumentSpec;
use crate::sim::{cancel_intent, event_timestamps};

const SCALE_I128: i128 = SCALE as i128;
const DEFAULT_ORDER_NOTIONAL_E8: i128 = 100 * SCALE_I128;
const DEFAULT_MAKER_MAX_POS_E8: i128 = 500 * SCALE_I128;
const DEFAULT_TAKER_MAX_POS_E8: i128 = 400 * SCALE_I128;
const TARGET_VENUE_FV_WEIGHT: f64 = 0.15;

/// Fixed capacity for in-flight / resting order tracking per strategy (zero heap allocations).
/// The final slot (`MAX_TRACKED_ORDERS - 1`) is reserved for reduce-only / forced flatten orders
/// so risk-reducing flattens can never be starved by normal entry/quote traffic.
const MAX_TRACKED_ORDERS: usize = 16;

/// Minimum interval between passive exit re-pegs (100ms, max 10/s) to stay well under venue rate limits.
const EXIT_REQUOTE_INTERVAL_NS: u64 = 100_000_000;

/// Timeout before retrying an unacknowledged cancel (e.g. rate-limited or dropped in transit).
const CANCEL_RETRY_TIMEOUT_NS: u64 = 250_000_000;

/// Maximum unacknowledged cancel attempts on forced flatten before releasing the stuck exit handle
/// so `max_hold_ns` / `stop_loss_bps` can never deadlock forever (the order stays tracked in
/// `StrategyBookkeeper` so any late fill still updates position accurately).
const MAX_FORCED_CANCEL_ATTEMPTS: u8 = 2;

/// Watchdog timeout for an unacknowledged IOC order (`2s`) — well above slow simulated/live ack
/// latencies while still recovering from genuinely dropped gateway reports. The timed-out order
/// remains tracked in `StrategyBookkeeper` so any late fill still updates position accurately.
const IOC_WATCHDOG_TIMEOUT_NS: u64 = 2_000_000_000;

/// Minimum backoff between consecutive forced IOC flatten retries (`100ms`).
const FORCED_IOC_RETRY_BACKOFF_NS: u64 = 100_000_000;

/// Maximum silence duration (ns) with zero market events of any kind from `target_venue` before
/// health gates pause quoting (`5s`, matching `FairValueConfig::default().max_age_ms`).
const DEFAULT_MAX_TARGET_STALENESS_NS: u64 = 5_000_000_000;

/// Maximum entry slippage allowance above `target_ask` / below `target_bid` in bps.
const MAX_ENTRY_SLIPPAGE_BPS: f64 = 0.5;

/// Minimum maker edge floor above maker fee in bps (enforced on both half-spread and skew caps).
const MAKER_MIN_FEE_EDGE_BPS: f64 = 0.75;

/// Default maker edge buffer above maker fee in bps (`1.0 bps` on 0-fee venues, `3.0 bps` on 2-bps venues).
const MAKER_DEFAULT_FEE_EDGE_BPS: f64 = 1.0;

const DEFAULT_MAKER_MAX_ALPHA_SKEW_BPS: f64 = 2.5;
const DEFAULT_MAKER_MAX_TARGET_WIRE_LAG_NS: u64 = 100_000_000; // 100ms
const DEFAULT_MAKER_MAX_DISPERSION_BPS: f64 = 35.0;
/// Maximum `|est.target_bias_bps|` allowed before maker pauses (prevents one-sided quoting during
/// basis warmup or extreme funding-squeeze decoupling like +/-100 bps altcoin basis).
const DEFAULT_MAKER_MAX_TARGET_BIAS_BPS: f64 = 25.0;

const DEFAULT_TAKER_STOP_LOSS_BPS: f64 = 15.0;
const DEFAULT_TAKER_MAX_TARGET_SPREAD_BPS: f64 = 40.0;
const DEFAULT_TAKER_MAX_TARGET_WIRE_LAG_NS: u64 = 50_000_000; // 50ms
const DEFAULT_TAKER_MIN_FRESH_VENUES: u8 = 3;
/// Maximum `|est.target_bias_bps|` allowed for taker entries (a >40 bps gap is a structural
/// funding/peg decoupling or unconverged basis, not a sub-second lead-lag opportunity).
const DEFAULT_TAKER_MAX_TARGET_BIAS_BPS: f64 = 40.0;
/// Maximum `|est.target_bias_bps|` allowed for `MeanReversionFade` entries (permits fading large
/// idiosyncratic single-venue spikes up to 80 bps while blocking >100 bps funding-peg decouplings).
const DEFAULT_FADE_MAX_TARGET_BIAS_BPS: f64 = 80.0;
/// Threshold (85% of default 100 bps `max_bias_bps`) indicating a venue's rolling basis is
/// saturated against the clamp ceiling during an extreme funding squeeze.
const LEADER_BIAS_SATURATION_BPS: f64 = 85.0;

/// Returns `true` if a majority of populated non-target venues have saturated `|bias_bps|`,
/// meaning the target venue is structurally decoupled (e.g. >100 bps funding basis) and
/// cross-venue fair value cannot normalize its offset.
fn is_leader_bias_saturated(fv: &FairValueEstimator, target: VenueId) -> bool {
    let mut populated = 0usize;
    let mut saturated = 0usize;
    for v in VenueId::ALL {
        if v == target {
            continue;
        }
        if let Some(st) = fv.venue_state(v)
            && st.bid_px_e8 > 0
            && st.ask_px_e8 > 0
        {
            populated += 1;
            if st.bias_bps.abs() >= LEADER_BIAS_SATURATION_BPS {
                saturated += 1;
            }
        }
    }
    populated > 0 && saturated * 2 >= populated
}

const fn default_maker_max_alpha_skew_bps() -> f64 {
    DEFAULT_MAKER_MAX_ALPHA_SKEW_BPS
}
const fn default_maker_max_target_wire_lag_ns() -> u64 {
    DEFAULT_MAKER_MAX_TARGET_WIRE_LAG_NS
}
const fn default_maker_max_dispersion_bps() -> f64 {
    DEFAULT_MAKER_MAX_DISPERSION_BPS
}
const fn default_taker_stop_loss_bps() -> f64 {
    DEFAULT_TAKER_STOP_LOSS_BPS
}
const fn default_taker_max_target_spread_bps() -> f64 {
    DEFAULT_TAKER_MAX_TARGET_SPREAD_BPS
}
const fn default_taker_max_target_wire_lag_ns() -> u64 {
    DEFAULT_TAKER_MAX_TARGET_WIRE_LAG_NS
}
const fn default_taker_min_fresh_venues() -> u8 {
    DEFAULT_TAKER_MIN_FRESH_VENUES
}

#[derive(Debug, Clone, Copy)]
struct TrackedOrder {
    id: ClientOrderId,
    side: Side,
    last_filled_raw: i64,
    last_cum_notional_e16: i128,
}

/// Shared deterministic, zero-allocation position, average-entry, and order-fill delta tracker
/// updated solely from [`ExecutionReport`].
#[derive(Debug)]
struct StrategyBookkeeper {
    next_cid: u64,
    orders: [Option<TrackedOrder>; MAX_TRACKED_ORDERS],
    position_qty_e8: i128,
    position_opened_mono_ns: Option<u64>,
    position_entry_px_e8: Option<i64>,
    overflow_drops: u64,
    unknown_fill_reports: u64,
}

impl Default for StrategyBookkeeper {
    fn default() -> Self {
        Self::new()
    }
}

impl StrategyBookkeeper {
    fn new() -> Self {
        Self {
            next_cid: 1,
            orders: [None; MAX_TRACKED_ORDERS],
            position_qty_e8: 0,
            position_opened_mono_ns: None,
            position_entry_px_e8: None,
            overflow_drops: 0,
            unknown_fill_reports: 0,
        }
    }

    /// Allocates a new tracked [`ClientOrderId`] from the normal pool (`0..MAX_TRACKED_ORDERS-1`),
    /// leaving the final slot reserved for reduce-only / forced flattens.
    fn alloc_id(&mut self, side: Side) -> Option<ClientOrderId> {
        let Some(slot) = self.orders[..MAX_TRACKED_ORDERS - 1]
            .iter_mut()
            .find(|s| s.is_none())
        else {
            self.overflow_drops = self.overflow_drops.saturating_add(1);
            warn!(
                overflow_drops = self.overflow_drops,
                capacity = MAX_TRACKED_ORDERS - 1,
                "strategy order bookkeeper normal pool exhausted; refusing to emit untracked order"
            );
            return None;
        };
        let id = ClientOrderId(self.next_cid);
        self.next_cid = self.next_cid.saturating_add(1);
        *slot = Some(TrackedOrder {
            id,
            side,
            last_filled_raw: 0,
            last_cum_notional_e16: 0,
        });
        Some(id)
    }

    /// Allocates a tracked [`ClientOrderId`] for a reduce-only / forced flatten order, allowed to
    /// use the reserved final slot so risk reduction is never starved by normal order slots.
    fn alloc_reduce_only_id(&mut self, side: Side) -> Option<ClientOrderId> {
        let Some(slot) = self.orders.iter_mut().find(|s| s.is_none()) else {
            self.overflow_drops = self.overflow_drops.saturating_add(1);
            warn!(
                overflow_drops = self.overflow_drops,
                capacity = MAX_TRACKED_ORDERS,
                "strategy order bookkeeper completely full; cannot allocate reduce-only flatten order"
            );
            return None;
        };
        let id = ClientOrderId(self.next_cid);
        self.next_cid = self.next_cid.saturating_add(1);
        *slot = Some(TrackedOrder {
            id,
            side,
            last_filled_raw: 0,
            last_cum_notional_e16: 0,
        });
        Some(id)
    }

    fn on_report(&mut self, report: &ExecutionReport, now_mono_ns: u64) -> Option<Side> {
        let Some(idx) = self
            .orders
            .iter()
            .position(|slot| slot.is_some_and(|t| t.id == report.client_order_id))
        else {
            if report.filled_qty.raw() > 0 {
                self.unknown_fill_reports = self.unknown_fill_reports.saturating_add(1);
                warn!(
                    venue = %report.venue,
                    cid = report.client_order_id.0,
                    filled_qty = report.filled_qty.raw(),
                    unknown_fill_reports = self.unknown_fill_reports,
                    "received fill ExecutionReport for untracked client_order_id"
                );
            }
            return None;
        };
        let tracked = self.orders[idx].as_mut()?;
        let side = tracked.side;
        let new_filled = report.filled_qty.raw();
        let delta = new_filled.saturating_sub(tracked.last_filled_raw);

        if delta > 0 {
            let delta_px_e8 = report
                .avg_fill_price
                .filter(|p| p.is_positive())
                .map(|avg_px| {
                    let new_cum = (new_filled as i128).saturating_mul(avg_px.raw() as i128);
                    let delta_notional = new_cum.saturating_sub(tracked.last_cum_notional_e16);
                    tracked.last_cum_notional_e16 = new_cum;
                    if delta_notional > 0 {
                        (delta_notional / (delta as i128)).clamp(1, i64::MAX as i128) as i64
                    } else {
                        avg_px.raw()
                    }
                });

            tracked.last_filled_raw = new_filled;
            let old_pos = self.position_qty_e8;
            let signed_delta = match side {
                Side::Bid => delta as i128,
                Side::Ask => -(delta as i128),
            };
            let new_pos = old_pos.saturating_add(signed_delta);
            self.position_qty_e8 = new_pos;

            if new_pos == 0 {
                self.position_opened_mono_ns = None;
                self.position_entry_px_e8 = None;
            } else if old_pos == 0 || old_pos.signum() != new_pos.signum() {
                self.position_opened_mono_ns = Some(now_mono_ns);
                self.position_entry_px_e8 = delta_px_e8;
            } else if new_pos.abs() > old_pos.abs() {
                if let (Some(old_px), Some(fill_px)) = (self.position_entry_px_e8, delta_px_e8) {
                    let old_notional = old_pos.abs().saturating_mul(old_px as i128);
                    let add_notional = (delta as i128).saturating_mul(fill_px as i128);
                    let avg = old_notional.saturating_add(add_notional) / new_pos.abs();
                    self.position_entry_px_e8 = Some(avg.clamp(1, i64::MAX as i128) as i64);
                } else if self.position_entry_px_e8.is_none() {
                    self.position_entry_px_e8 = delta_px_e8;
                }
            }
        }

        if report.status.is_terminal() {
            self.orders[idx] = None;
        }
        Some(side)
    }

    #[inline]
    fn unrealized_pnl_bps(&self, fair_mid_e8: i64) -> Option<f64> {
        if self.position_qty_e8 == 0 || fair_mid_e8 <= 0 {
            return None;
        }
        let entry_px = self.position_entry_px_e8?;
        if entry_px <= 0 {
            return None;
        }
        let entry_f64 = entry_px as f64;
        let diff = if self.position_qty_e8 > 0 {
            (fair_mid_e8 - entry_px) as f64
        } else {
            (entry_px - fair_mid_e8) as f64
        };
        let bps = (diff / entry_f64) * 10_000.0;
        bps.is_finite().then_some(bps)
    }
}

fn default_reference_venue(target: VenueId) -> VenueId {
    if target == VenueId::BinanceFutures {
        VenueId::BybitLinear
    } else {
        VenueId::BinanceFutures
    }
}

fn build_fair_value(target_venue: VenueId) -> FairValueEstimator {
    let mut cfg = FairValueConfig::for_target(target_venue);
    cfg.min_fresh_venues = 2;
    let mut fv = FairValueEstimator::new(cfg).expect("default FairValueConfig is valid");
    // FairValueEstimator already applies tier-aware defaults (1.0 for Tier-1 leaders, 0.2 for
    // long-tail venues) and restricts auto-registered RLS slots to Tier-1 leaders. Downweight
    // `target_venue` explicitly so leaders dominate even when quoting on a Tier-1 venue.
    fv.set_venue_weight(target_venue, TARGET_VENUE_FV_WEIGHT)
        .expect("TARGET_VENUE_FV_WEIGHT is finite and positive");
    fv
}

fn build_feature_extractor(target_venue: VenueId) -> FeatureExtractor {
    FeatureExtractor::new(FeatureConfig::default())
        .expect("default FeatureConfig is valid")
        .with_reference_venue(default_reference_venue(target_venue))
}

/// Order size at `price_e8`: `fixed_qty` exactly as configured (an off-lot value is rejected
/// loudly by the venue / simulator, never rounded here), else `order_notional / price` rounded
/// DOWN to whole lots. `None` when the notional-sized order would fall below the instrument's
/// minimum notional.
fn compute_order_qty(
    fixed_qty: Option<Qty>,
    order_notional_e8: i128,
    price_e8: i64,
    spec: &InstrumentSpec,
) -> Option<Qty> {
    if let Some(q) = fixed_qty {
        return q.is_positive().then_some(q);
    }
    if price_e8 <= 0 || order_notional_e8 <= 0 {
        return None;
    }
    let raw = order_notional_e8.checked_mul(SCALE_I128)? / (price_e8 as i128);
    let qty = spec.floor_qty(raw.min(i64::MAX as i128) as i64);
    (qty > 0 && spec.meets_min_notional(qty, price_e8)).then_some(Qty(qty))
}

/// Zero-allocation stack-backed L2 book tracker for the strategy's single `(target_venue, symbol)`
/// across `Bbo`, `BookSnapshot`, and `BookDelta` feeds (including delta-only venues like Lighter).
#[derive(Debug, Default)]
struct TargetBookTracker {
    book: L2Book<10>,
}

impl TargetBookTracker {
    #[inline]
    fn update(&mut self, event: &NormalizedEvent) -> Option<(i64, i64)> {
        match &event.payload {
            MarketEvent::Bbo {
                bid_px, ask_px, ..
            } if *bid_px > 0 && *ask_px > 0 && bid_px <= ask_px => Some((*bid_px, *ask_px)),
            MarketEvent::BookSnapshot { bids, asks } => {
                self.book.apply_snapshot(bids, asks, event.seq);
                if !self.book.is_crossed() {
                    self.book.bbo().map(|(b, a)| (b.price, a.price))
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
                self.book.apply_delta(*side, *price, *qty, event.seq);
                if *is_last_in_batch && !self.book.is_crossed() {
                    self.book.bbo().map(|(b, a)| (b.price, a.price))
                } else {
                    None
                }
            }
            _ => None,
        }
    }
}

#[inline]
fn price_shift_bps(px_e8: i64, delta_bps: f64) -> i64 {
    let shifted = (px_e8 as f64) * (1.0 + delta_bps * 1e-4);
    if shifted.is_finite() && shifted >= 1.0 {
        shifted.round() as i64
    } else {
        px_e8
    }
}

/// Tight buy IOC entry limit price: at most `target_ask + MAX_ENTRY_SLIPPAGE_BPS`, capped strictly
/// below `fair_mid - required_edge_bps`, while never falling below `target_ask`, then rounded DOWN
/// onto the tick grid (never paying beyond the cap). `None` when the on-tick limit can no longer
/// reach `target_ask`.
#[inline]
fn cap_entry_buy_limit_px(
    target_ask: i64,
    fair_mid: i64,
    required_edge_bps: f64,
    spec: &InstrumentSpec,
) -> Option<i64> {
    let max_slip = price_shift_bps(target_ask, MAX_ENTRY_SLIPPAGE_BPS);
    let edge_cap = price_shift_bps(fair_mid, -required_edge_bps);
    let limit = spec.floor_price(max_slip.min(edge_cap).max(target_ask));
    (limit >= target_ask).then_some(limit)
}

/// Tight sell IOC entry limit price: at least `target_bid - MAX_ENTRY_SLIPPAGE_BPS`, floored
/// strictly above `fair_mid + required_edge_bps`, while never exceeding `target_bid`, then rounded
/// UP onto the tick grid. `None` when the on-tick limit can no longer reach `target_bid`.
#[inline]
fn cap_entry_sell_limit_px(
    target_bid: i64,
    fair_mid: i64,
    required_edge_bps: f64,
    spec: &InstrumentSpec,
) -> Option<i64> {
    let min_slip = price_shift_bps(target_bid, -MAX_ENTRY_SLIPPAGE_BPS);
    let edge_floor = price_shift_bps(fair_mid, required_edge_bps);
    let limit = spec.ceil_price(min_slip.max(edge_floor).min(target_bid).max(1));
    (limit > 0 && limit <= target_bid).then_some(limit)
}

#[derive(Debug, Clone, Copy)]
struct ActiveQuote {
    id: ClientOrderId,
    price_e8: i64,
    cancel_sent_ns: Option<u64>,
}

#[derive(Debug, Clone, Copy)]
struct ActiveExit {
    id: ClientOrderId,
    side: Side,
    price_e8: i64,
    cancel_sent_ns: Option<u64>,
    cancel_attempts: u8,
}

#[derive(Debug, Clone, Copy)]
struct InFlightIoc {
    id: ClientOrderId,
    sent_ns: u64,
}

/// Checks and clears a timed-out `in_flight_ioc` watchdog (returns `true` if still in flight).
/// Intentionally keeps the timed-out order in `StrategyBookkeeper` so any late fill report still
/// updates `position_qty_e8` rather than silently dropping inventory.
#[inline]
fn check_in_flight_ioc(
    venue: VenueId,
    in_flight_ioc: &mut Option<InFlightIoc>,
    ioc_timeouts: &mut u64,
    mono_ns: u64,
) -> bool {
    let Some(ioc) = *in_flight_ioc else {
        return false;
    };
    if mono_ns.saturating_sub(ioc.sent_ns) >= IOC_WATCHDOG_TIMEOUT_NS {
        *in_flight_ioc = None;
        *ioc_timeouts = ioc_timeouts.saturating_add(1);
        warn!(
            venue = %venue,
            cid = ioc.id.0,
            elapsed_ms = mono_ns.saturating_sub(ioc.sent_ns) / 1_000_000,
            ioc_timeouts = *ioc_timeouts,
            "in-flight IOC exceeded watchdog timeout without terminal report; unlocking recovery while keeping order tracked"
        );
        false
    } else {
        true
    }
}

/// Shared deterministic exit manager for directional strategies (`CrossVenueLeadLagTaker` and
/// `MeanReversionFade`):
/// - Before `max_hold_ns` and before `stop_loss_bps`, maintains a reduce-only `PostOnly` passive
///   exit order at the optimal passive price near `fair_mid`, cleanly re-pegging when BBO/fair moves.
/// - On `max_hold_ns` timeout or adverse `stop_loss_bps`, cancels any resting passive exit first
///   with bounded retry timeout (`CANCEL_RETRY_TIMEOUT_NS`) so a dropped/rate-limited cancel can
///   never deadlock flattening, then emits a reduce-only `IOC` flatten (with retry backoff).
#[allow(clippy::too_many_arguments)]
fn drive_passive_or_forced_exit(
    target_venue: VenueId,
    symbol: SymbolId,
    spec: &InstrumentSpec,
    target_bid: i64,
    target_ask: i64,
    fair_mid: Option<i64>,
    max_hold_ns: u64,
    stop_loss_bps: f64,
    repeg_threshold_bps: f64,
    mono_ns: u64,
    bookkeeper: &mut StrategyBookkeeper,
    in_flight_ioc: &mut Option<InFlightIoc>,
    active_exit: &mut Option<ActiveExit>,
    last_exit_quote_ns: &mut u64,
    last_forced_ioc_ns: &mut u64,
    cancel_retries: &mut u64,
    out_intents: &mut Vec<OrderIntent>,
) {
    let pos = bookkeeper.position_qty_e8;
    if pos == 0 || in_flight_ioc.is_some() {
        return;
    }

    let held_ns = bookkeeper
        .position_opened_mono_ns
        .map_or(0, |t0| mono_ns.saturating_sub(t0));
    let timed_out = held_ns >= max_hold_ns;
    let stop_loss_hit = fair_mid
        .and_then(|fm| bookkeeper.unrealized_pnl_bps(fm))
        .is_some_and(|u_bps| u_bps <= -stop_loss_bps.abs());

    // 1. Forced IOC flatten ONLY on max_hold_ns timeout or adverse stop-loss.
    if timed_out || stop_loss_hit {
        if let Some(exit) = active_exit.as_mut() {
            match exit.cancel_sent_ns {
                None => {
                    out_intents.push(cancel_intent(
                        exit.id,
                        target_venue,
                        symbol,
                        exit.side,
                        mono_ns,
                    ));
                    exit.cancel_sent_ns = Some(mono_ns);
                    exit.cancel_attempts = 1;
                    return;
                }
                Some(sent_ns) if mono_ns.saturating_sub(sent_ns) < CANCEL_RETRY_TIMEOUT_NS => {
                    return;
                }
                Some(_) if exit.cancel_attempts < MAX_FORCED_CANCEL_ATTEMPTS => {
                    out_intents.push(cancel_intent(
                        exit.id,
                        target_venue,
                        symbol,
                        exit.side,
                        mono_ns,
                    ));
                    exit.cancel_sent_ns = Some(mono_ns);
                    exit.cancel_attempts = exit.cancel_attempts.saturating_add(1);
                    *cancel_retries = cancel_retries.saturating_add(1);
                    return;
                }
                Some(_) => {
                    // Unacknowledged cancel exceeded bounded attempts: release stuck exit handle
                    // and escalate to reduce-only IOC flatten while keeping `exit.id` tracked in
                    // `bookkeeper` so any late fill report still updates position accurately.
                    warn!(
                        venue = %target_venue,
                        cid = exit.id.0,
                        attempts = exit.cancel_attempts,
                        "forced flatten escalating past unacknowledged exit cancel; keeping exit order tracked for late fills"
                    );
                    *active_exit = None;
                    *cancel_retries = cancel_retries.saturating_add(1);
                }
            }
        }
        if *last_forced_ioc_ns != 0
            && mono_ns.saturating_sub(*last_forced_ioc_ns) < FORCED_IOC_RETRY_BACKOFF_NS
        {
            return;
        }
        // Marketable flatten limits 10 bps through the touch, rounded further through onto ticks.
        let (side, qty_raw, limit_px) = if pos > 0 {
            (
                Side::Ask,
                pos.min(i64::MAX as i128) as i64,
                spec.floor_price(price_shift_bps(target_bid, -10.0))
                    .max(spec.tick_e8),
            )
        } else {
            (
                Side::Bid,
                pos.abs().min(i64::MAX as i128) as i64,
                spec.ceil_price(price_shift_bps(target_ask, 10.0)),
            )
        };
        if qty_raw <= 0 {
            return;
        }
        let Some(cid) = bookkeeper.alloc_reduce_only_id(side) else {
            return;
        };
        *in_flight_ioc = Some(InFlightIoc {
            id: cid,
            sent_ns: mono_ns,
        });
        *last_forced_ioc_ns = mono_ns;
        out_intents.push(OrderIntent {
            client_order_id: cid,
            venue: target_venue,
            symbol,
            side,
            price: Price(limit_px),
            qty: Qty(qty_raw),
            tif: TimeInForce::Ioc,
            reduce_only: true,
            created_mono_ns: mono_ns,
        });
        return;
    }

    // 2. Normal passive PostOnly exit management while within hold window & stop-loss.
    let Some(fair_mid_e8) = fair_mid.filter(|&px| px > 0) else {
        return;
    };
    let fair_f64 = fair_mid_e8 as f64;
    // Passive exit at fair value, kept at least one whole tick off the opposite touch.
    let (exit_side, qty_raw, desired_px) = if pos > 0 {
        let px = spec
            .ceil_price(fair_mid_e8)
            .max(spec.next_price_above(target_bid));
        (Side::Ask, pos.min(i64::MAX as i128) as i64, px)
    } else {
        let px = spec
            .floor_price(fair_mid_e8)
            .min(spec.next_price_below(target_ask));
        (Side::Bid, pos.abs().min(i64::MAX as i128) as i64, px)
    };
    if qty_raw <= 0 || desired_px <= 0 {
        return;
    }

    match active_exit.as_mut() {
        None => {
            let cooled = *last_exit_quote_ns == 0
                || mono_ns.saturating_sub(*last_exit_quote_ns) >= EXIT_REQUOTE_INTERVAL_NS;
            if cooled {
                let Some(cid) = bookkeeper.alloc_reduce_only_id(exit_side) else {
                    return;
                };
                *active_exit = Some(ActiveExit {
                    id: cid,
                    side: exit_side,
                    price_e8: desired_px,
                    cancel_sent_ns: None,
                    cancel_attempts: 0,
                });
                *last_exit_quote_ns = mono_ns;
                out_intents.push(OrderIntent {
                    client_order_id: cid,
                    venue: target_venue,
                    symbol,
                    side: exit_side,
                    price: Price(desired_px),
                    qty: Qty(qty_raw),
                    tif: TimeInForce::PostOnly,
                    reduce_only: true,
                    created_mono_ns: mono_ns,
                });
            }
        }
        Some(exit) => match exit.cancel_sent_ns {
            None => {
                let wrong_side = exit.side != exit_side;
                let drift_bps = ((desired_px - exit.price_e8).abs() as f64 / fair_f64) * 10_000.0;
                let repeg_due = drift_bps >= repeg_threshold_bps.max(1.0)
                    && mono_ns.saturating_sub(*last_exit_quote_ns) >= EXIT_REQUOTE_INTERVAL_NS;
                if wrong_side || repeg_due {
                    out_intents.push(cancel_intent(
                        exit.id,
                        target_venue,
                        symbol,
                        exit.side,
                        mono_ns,
                    ));
                    exit.cancel_sent_ns = Some(mono_ns);
                    exit.cancel_attempts = 1;
                }
            }
            Some(sent_ns) if mono_ns.saturating_sub(sent_ns) >= CANCEL_RETRY_TIMEOUT_NS => {
                out_intents.push(cancel_intent(
                    exit.id,
                    target_venue,
                    symbol,
                    exit.side,
                    mono_ns,
                ));
                exit.cancel_sent_ns = Some(mono_ns);
                exit.cancel_attempts = exit.cancel_attempts.saturating_add(1);
                *cancel_retries = cancel_retries.saturating_add(1);
            }
            Some(_) => {}
        },
    }
}

/// Low-DOF configuration for [`CrossVenueLeadLagMaker`].
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct LeadLagMakerConfig {
    pub target_venue: VenueId,
    pub symbol: SymbolId,
    /// Target quote notional per side in `1e-8` quote units (used when `fixed_qty` is `None`).
    pub order_notional_e8: i128,
    /// Optional explicit fixed order quantity (overrides `order_notional_e8`).
    pub fixed_qty: Option<Qty>,
    /// Soft inventory cap notional in `1e-8` quote units for skew & side pausing.
    pub max_position_notional_e8: i128,
    /// Minimum passive half-spread around reservation price in bps (fee-aware default).
    pub min_half_spread_bps: f64,
    /// Linear inventory skew strength in bps at 100% of `max_position_notional_e8`.
    pub inventory_skew_bps: f64,
    /// Adverse fair-value move threshold in bps triggering immediate cancel bypass.
    pub adverse_cancel_bps: f64,
    /// Price drift threshold in bps before replacing a live resting quote.
    pub requote_threshold_bps: f64,
    /// Minimum nanoseconds between normal (non-adverse) quote refreshes per side.
    pub min_requote_interval_ns: u64,
    /// Maximum bounded micro-alpha skew (OBI + trade flow + lead signal) in bps.
    #[serde(default = "default_maker_max_alpha_skew_bps")]
    pub max_alpha_skew_bps: f64,
    /// Target venue excess BBO wire-lag ceiling (ns) above which quoting pauses & cancels.
    #[serde(default = "default_maker_max_target_wire_lag_ns")]
    pub max_target_wire_lag_ns: u64,
    /// Cross-venue dispersion ceiling (bps) above which quoting pauses & cancels.
    #[serde(default = "default_maker_max_dispersion_bps")]
    pub max_dispersion_bps: f64,
    /// Venue tick / lot / minimum-notional filters every quote is rounded onto.
    #[serde(default)]
    pub instrument: InstrumentSpec,
}

impl LeadLagMakerConfig {
    pub fn for_target(target_venue: VenueId, symbol: SymbolId) -> Self {
        let maker_fee_bps = target_venue.default_retail_fees().maker_bps.max(0.0);
        let min_half_spread_bps = maker_fee_bps + MAKER_DEFAULT_FEE_EDGE_BPS;
        Self {
            target_venue,
            symbol,
            order_notional_e8: DEFAULT_ORDER_NOTIONAL_E8,
            fixed_qty: None,
            max_position_notional_e8: DEFAULT_MAKER_MAX_POS_E8,
            min_half_spread_bps,
            inventory_skew_bps: 2.5,
            adverse_cancel_bps: 1.5,
            requote_threshold_bps: 1.5,
            min_requote_interval_ns: 50_000_000, // 50ms
            max_alpha_skew_bps: DEFAULT_MAKER_MAX_ALPHA_SKEW_BPS,
            max_target_wire_lag_ns: DEFAULT_MAKER_MAX_TARGET_WIRE_LAG_NS,
            max_dispersion_bps: DEFAULT_MAKER_MAX_DISPERSION_BPS,
            instrument: InstrumentSpec::default(),
        }
    }
}

/// Passive cross-venue lead-lag market maker quoting `PostOnly` bid/ask around
/// [`FairValueEstimator`] with fee- and spread-aware half-spreads, bounded short-horizon
/// microstructure alpha skew (L1/L5 OBI + trade flow + lead signal), target wire-lag /
/// dispersion health gating, and pre-emptive adverse-move cancels.
pub struct CrossVenueLeadLagMaker {
    cfg: LeadLagMakerConfig,
    maker_fee_bps: f64,
    fv: FairValueEstimator,
    features: FeatureExtractor,
    bookkeeper: StrategyBookkeeper,
    target_book: TargetBookTracker,
    target_bbo: Option<(i64, i64)>,
    active_bid: Option<ActiveQuote>,
    active_ask: Option<ActiveQuote>,
    last_bid_quote_ns: u64,
    last_ask_quote_ns: u64,
    bid_reject_backoff_until_ns: u64,
    ask_reject_backoff_until_ns: u64,
    last_target_event_mono_ns: u64,
    cancel_retries: u64,
    last_mono_ns: u64,
}

impl CrossVenueLeadLagMaker {
    pub fn new(cfg: LeadLagMakerConfig) -> Self {
        let maker_fee_bps = cfg.target_venue.default_retail_fees().maker_bps.max(0.0);
        let fv = build_fair_value(cfg.target_venue);
        let features = build_feature_extractor(cfg.target_venue);
        Self {
            cfg,
            maker_fee_bps,
            fv,
            features,
            bookkeeper: StrategyBookkeeper::new(),
            target_book: TargetBookTracker::default(),
            target_bbo: None,
            active_bid: None,
            active_ask: None,
            last_bid_quote_ns: 0,
            last_ask_quote_ns: 0,
            bid_reject_backoff_until_ns: 0,
            ask_reject_backoff_until_ns: 0,
            last_target_event_mono_ns: 0,
            cancel_retries: 0,
            last_mono_ns: 0,
        }
    }

    pub fn config(&self) -> &LeadLagMakerConfig {
        &self.cfg
    }

    pub fn bookkeeper_overflow_drops(&self) -> u64 {
        self.bookkeeper.overflow_drops
    }

    pub fn cancel_retries(&self) -> u64 {
        self.cancel_retries
    }

    fn cancel_active_quotes(&mut self, mono_ns: u64, out_intents: &mut Vec<OrderIntent>) {
        if let Some(bid) = self.active_bid.as_mut() {
            match bid.cancel_sent_ns {
                None => {
                    out_intents.push(cancel_intent(
                        bid.id,
                        self.cfg.target_venue,
                        self.cfg.symbol,
                        Side::Bid,
                        mono_ns,
                    ));
                    bid.cancel_sent_ns = Some(mono_ns);
                }
                Some(sent_ns) if mono_ns.saturating_sub(sent_ns) >= CANCEL_RETRY_TIMEOUT_NS => {
                    out_intents.push(cancel_intent(
                        bid.id,
                        self.cfg.target_venue,
                        self.cfg.symbol,
                        Side::Bid,
                        mono_ns,
                    ));
                    bid.cancel_sent_ns = Some(mono_ns);
                    self.cancel_retries = self.cancel_retries.saturating_add(1);
                }
                Some(_) => {}
            }
        }
        if let Some(ask) = self.active_ask.as_mut() {
            match ask.cancel_sent_ns {
                None => {
                    out_intents.push(cancel_intent(
                        ask.id,
                        self.cfg.target_venue,
                        self.cfg.symbol,
                        Side::Ask,
                        mono_ns,
                    ));
                    ask.cancel_sent_ns = Some(mono_ns);
                }
                Some(sent_ns) if mono_ns.saturating_sub(sent_ns) >= CANCEL_RETRY_TIMEOUT_NS => {
                    out_intents.push(cancel_intent(
                        ask.id,
                        self.cfg.target_venue,
                        self.cfg.symbol,
                        Side::Ask,
                        mono_ns,
                    ));
                    ask.cancel_sent_ns = Some(mono_ns);
                    self.cancel_retries = self.cancel_retries.saturating_add(1);
                }
                Some(_) => {}
            }
        }
    }
}

impl Strategy for CrossVenueLeadLagMaker {
    fn name(&self) -> &str {
        "lead-lag-maker"
    }

    fn on_event(&mut self, event: &NormalizedEvent, out_intents: &mut Vec<OrderIntent>) {
        if event.symbol != self.cfg.symbol {
            return;
        }
        let (mono_ns, _wall_ns) = event_timestamps(event);
        self.last_mono_ns = self.last_mono_ns.max(mono_ns);

        if event.venue == self.cfg.target_venue {
            if !matches!(event.payload, MarketEvent::FeedStatus { .. }) {
                self.last_target_event_mono_ns = self.last_target_event_mono_ns.max(mono_ns);
            }
            if let Some(bbo) = self.target_book.update(event) {
                self.target_bbo = Some(bbo);
            }
        }

        let _ = self.features.on_event(event);
        let Some(est) = self.fv.on_event(event) else {
            // Fewer than min_fresh_venues available: fail closed by pulling any resting quotes.
            self.cancel_active_quotes(mono_ns, out_intents);
            return;
        };
        let Some((target_bid, target_ask)) = self.target_bbo else {
            return;
        };
        let fair_mid_e8 = est.fair_mid_e8;
        if fair_mid_e8 <= 0 {
            self.cancel_active_quotes(mono_ns, out_intents);
            return;
        }

        let fair_mid_f64 = fair_mid_e8 as f64;
        let target_half_spread_bps =
            (((target_ask - target_bid) as f64) / (2.0 * fair_mid_f64) * 10_000.0).max(0.0);

        // Target venue health & calm-regime gate: pause & pull resting quotes on wire-lag spikes,
        // silent/disconnected target feed (zero market events of any kind for >5s), or extreme
        // cross-venue dispersion / decoupled basis (both scaled by spread for wide altcoins).
        let target_wire_lag_ns = self
            .fv
            .venue_state(self.cfg.target_venue)
            .map_or(0, |s| s.bbo_wire_lag.excess_ns);
        let target_stale = self.last_target_event_mono_ns == 0
            || mono_ns.saturating_sub(self.last_target_event_mono_ns)
                > DEFAULT_MAX_TARGET_STALENESS_NS;
        let eff_max_dispersion = self
            .cfg
            .max_dispersion_bps
            .max(2.0 * target_half_spread_bps);
        let eff_max_target_bias =
            DEFAULT_MAKER_MAX_TARGET_BIAS_BPS.max(2.0 * target_half_spread_bps);
        if target_stale
            || target_wire_lag_ns > self.cfg.max_target_wire_lag_ns
            || est.dispersion_bps > eff_max_dispersion
            || est.target_bias_bps.abs() > eff_max_target_bias
            || is_leader_bias_saturated(&self.fv, self.cfg.target_venue)
        {
            self.cancel_active_quotes(mono_ns, out_intents);
            return;
        }

        // Microstructure features for target venue: vol, L1/L5 OBI, and shortest (500ms) TFI.
        let (vol_bps, obi, tfi_short) = self
            .features
            .snapshot(self.cfg.target_venue, self.cfg.symbol, mono_ns)
            .map_or((0.0, 0.0, 0.0), |s| {
                let obi_blend = 0.6 * s.imbalance_l1 + 0.4 * s.imbalance_l5;
                (s.realized_vol_ewma_bps, obi_blend, s.trade_flow_imbalance[0])
            });

        // Bounded short-horizon micro-alpha skew: bullish flow/lead shifts reservation UP
        // (tightens bids, pulls asks back); bearish flow/lead shifts reservation DOWN.
        let flow_signal_bps = (0.75 * obi + 1.0 * tfi_short).clamp(-2.5, 2.5);
        let raw_alpha_bps = flow_signal_bps + 0.5 * est.lead_signal_bps;
        let max_alpha = self.cfg.max_alpha_skew_bps.max(0.0);
        let alpha_skew_bps = if raw_alpha_bps.is_finite() {
            raw_alpha_bps.clamp(-max_alpha, max_alpha)
        } else {
            0.0
        };

        // Pre-emptive predicted fair price incorporating lead-lag momentum and local order flow.
        let predicted_shift_bps = (0.5 * est.lead_signal_bps + flow_signal_bps).clamp(-50.0, 50.0);
        let predicted_fair_e8 = price_shift_bps(fair_mid_e8, predicted_shift_bps);

        // Inventory skew: positive inventory shifts reservation price DOWN (eager to sell, cautious to buy).
        let pos_notional_e8 = (self.bookkeeper.position_qty_e8 * (fair_mid_e8 as i128)) / SCALE_I128;
        let max_pos = self.cfg.max_position_notional_e8.max(1) as f64;
        let inv_ratio = ((pos_notional_e8 as f64) / max_pos).clamp(-1.0, 1.0);
        let inv_skew_bps = inv_ratio * self.cfg.inventory_skew_bps;
        let reservation_e8 = price_shift_bps(fair_mid_e8, alpha_skew_bps - inv_skew_bps);

        // Fee- and book-spread-aware half-spread:
        // - Never below maker fee + min edge
        // - Competitive near BBO on tight 0-fee books
        // - Captures wide spreads (85% of half-spread) on wide altcoin books
        // - Widens for uncertainty, cross-venue dispersion, and realized volatility
        let fee_floor_bps = self
            .cfg
            .min_half_spread_bps
            .max(self.maker_fee_bps + MAKER_MIN_FEE_EDGE_BPS);
        let half_spread_bps = fee_floor_bps
            .max(0.85 * target_half_spread_bps)
            .max(0.5 * est.uncertainty_bps)
            .max(0.35 * est.dispersion_bps)
            .max(0.25 * vol_bps)
            .min(50.0);

        let raw_bid = price_shift_bps(reservation_e8, -half_spread_bps);
        let raw_ask = price_shift_bps(reservation_e8, half_spread_bps);

        // Keep newly placed quotes strictly outside our maker fee + minimum edge relative to BOTH
        // `fair_mid` and `predicted_fair` (so bullish OBI skew can NEVER push a paid-fee venue's
        // bid inside its own 2 bps maker fee), AND leave a passive buffer from the opposite touch
        // so 15ms transit jitter doesn't trigger PostOnly rejection storms.
        let bid_fair_anchor = fair_mid_e8.min(predicted_fair_e8);
        let ask_fair_anchor = fair_mid_e8.max(predicted_fair_e8);
        let min_passive_edge_bps = self.maker_fee_bps + MAKER_MIN_FEE_EDGE_BPS;
        let adverse_bid_lead = est.lead_signal_bps <= -self.cfg.adverse_cancel_bps;
        let adverse_ask_lead = est.lead_signal_bps >= self.cfg.adverse_cancel_bps;
        let bid_cushion_floor_bps = if adverse_bid_lead {
            min_passive_edge_bps.max(0.5 * half_spread_bps)
        } else {
            min_passive_edge_bps
        };
        let ask_cushion_floor_bps = if adverse_ask_lead {
            min_passive_edge_bps.max(0.5 * half_spread_bps)
        } else {
            min_passive_edge_bps
        };
        let spec = self.cfg.instrument;
        let safe_bid_cap = price_shift_bps(bid_fair_anchor, -bid_cushion_floor_bps)
            .min(spec.next_price_below(bid_fair_anchor));
        let safe_ask_floor = price_shift_bps(ask_fair_anchor, ask_cushion_floor_bps)
            .max(spec.next_price_above(ask_fair_anchor));

        // Passive BBO safety margin: on sub-1 bps books join <= target_bid / >= target_ask; on
        // wider books leave at least 0.5 bps below target_ask / above target_bid so PostOnly
        // orders don't collide with minor BBO ticks during transit.
        let passive_bid_touch_cap = if target_half_spread_bps < 0.5 {
            target_bid
        } else {
            price_shift_bps(target_ask, -0.5).min(spec.next_price_below(target_ask))
        };
        let passive_ask_touch_floor = if target_half_spread_bps < 0.5 {
            target_ask
        } else {
            price_shift_bps(target_bid, 0.5).max(spec.next_price_above(target_bid))
        };

        // Every cap/floor above is respected after rounding: bids round DOWN and asks round UP
        // onto the venue tick grid (never penny-jumping by a sub-tick amount).
        let desired_bid = spec.floor_price(raw_bid.min(safe_bid_cap).min(passive_bid_touch_cap));
        let desired_ask = spec.ceil_price(
            raw_ask
                .max(safe_ask_floor)
                .max(passive_ask_touch_floor)
                .max(spec.next_price_above(desired_bid)),
        );

        // Shared fee-aware stale threshold: never keep a resting order whose net execution price
        // after maker fee is worse than fair value or predicted fair value.
        let bid_stale_ceiling = price_shift_bps(bid_fair_anchor, -self.maker_fee_bps)
            .min(bid_fair_anchor);
        let ask_stale_floor = price_shift_bps(ask_fair_anchor, self.maker_fee_bps)
            .max(ask_fair_anchor);

        // 1. Pre-emptive & instant adverse-move cancel check (bypasses requote interval!).
        if let Some(bid) = self.active_bid.as_mut() {
            match bid.cancel_sent_ns {
                None => {
                    let stale_above_fair = bid.price_e8 >= bid_stale_ceiling;
                    let adverse_bps =
                        ((bid.price_e8 - desired_bid) as f64 / fair_mid_f64) * 10_000.0;
                    let bid_cushion_bps =
                        ((predicted_fair_e8 - bid.price_e8) as f64 / fair_mid_f64) * 10_000.0;
                    let adverse_lead_breakout =
                        adverse_bid_lead && bid_cushion_bps < 0.5 * half_spread_bps;
                    if stale_above_fair
                        || adverse_bps >= self.cfg.adverse_cancel_bps
                        || adverse_lead_breakout
                        || inv_ratio >= 0.95
                    {
                        out_intents.push(cancel_intent(
                            bid.id,
                            self.cfg.target_venue,
                            self.cfg.symbol,
                            Side::Bid,
                            mono_ns,
                        ));
                        bid.cancel_sent_ns = Some(mono_ns);
                    }
                }
                Some(sent_ns) if mono_ns.saturating_sub(sent_ns) >= CANCEL_RETRY_TIMEOUT_NS => {
                    out_intents.push(cancel_intent(
                        bid.id,
                        self.cfg.target_venue,
                        self.cfg.symbol,
                        Side::Bid,
                        mono_ns,
                    ));
                    bid.cancel_sent_ns = Some(mono_ns);
                    self.cancel_retries = self.cancel_retries.saturating_add(1);
                }
                Some(_) => {}
            }
        }
        if let Some(ask) = self.active_ask.as_mut() {
            match ask.cancel_sent_ns {
                None => {
                    let stale_below_fair = ask.price_e8 <= ask_stale_floor;
                    let adverse_bps =
                        ((desired_ask - ask.price_e8) as f64 / fair_mid_f64) * 10_000.0;
                    let ask_cushion_bps =
                        ((ask.price_e8 - predicted_fair_e8) as f64 / fair_mid_f64) * 10_000.0;
                    let adverse_lead_breakout =
                        adverse_ask_lead && ask_cushion_bps < 0.5 * half_spread_bps;
                    if stale_below_fair
                        || adverse_bps >= self.cfg.adverse_cancel_bps
                        || adverse_lead_breakout
                        || inv_ratio <= -0.95
                    {
                        out_intents.push(cancel_intent(
                            ask.id,
                            self.cfg.target_venue,
                            self.cfg.symbol,
                            Side::Ask,
                            mono_ns,
                        ));
                        ask.cancel_sent_ns = Some(mono_ns);
                    }
                }
                Some(sent_ns) if mono_ns.saturating_sub(sent_ns) >= CANCEL_RETRY_TIMEOUT_NS => {
                    out_intents.push(cancel_intent(
                        ask.id,
                        self.cfg.target_venue,
                        self.cfg.symbol,
                        Side::Ask,
                        mono_ns,
                    ));
                    ask.cancel_sent_ns = Some(mono_ns);
                    self.cancel_retries = self.cancel_retries.saturating_add(1);
                }
                Some(_) => {}
            }
        }

        // 2. Normal passive Bid quoting / requoting (shares adverse_bid_lead & fee-cushion rules
        //    with the cancel path so placement can never trigger a place-and-cancel loop).
        if inv_ratio < 0.95 && !adverse_bid_lead {
            match self.active_bid.as_mut() {
                None => {
                    let cooled = (self.last_bid_quote_ns == 0
                        || mono_ns.saturating_sub(self.last_bid_quote_ns)
                            >= self.cfg.min_requote_interval_ns)
                        && mono_ns >= self.bid_reject_backoff_until_ns;
                    if cooled
                        && desired_bid > 0
                        && desired_bid < target_ask
                        && desired_bid < bid_stale_ceiling
                        && let Some(qty) = compute_order_qty(
                            self.cfg.fixed_qty,
                            self.cfg.order_notional_e8,
                            desired_bid,
                            &spec,
                        )
                        && let Some(cid) = self.bookkeeper.alloc_id(Side::Bid)
                    {
                        self.active_bid = Some(ActiveQuote {
                            id: cid,
                            price_e8: desired_bid,
                            cancel_sent_ns: None,
                        });
                        self.last_bid_quote_ns = mono_ns;
                        out_intents.push(OrderIntent {
                            client_order_id: cid,
                            venue: self.cfg.target_venue,
                            symbol: self.cfg.symbol,
                            side: Side::Bid,
                            price: Price(desired_bid),
                            qty,
                            tif: TimeInForce::PostOnly,
                            reduce_only: false,
                            created_mono_ns: mono_ns,
                        });
                    }
                }
                Some(bid) if bid.cancel_sent_ns.is_none() => {
                    let drift_bps =
                        ((desired_bid - bid.price_e8).abs() as f64 / fair_mid_f64) * 10_000.0;
                    if drift_bps >= self.cfg.requote_threshold_bps
                        && mono_ns.saturating_sub(self.last_bid_quote_ns)
                            >= self.cfg.min_requote_interval_ns
                    {
                        out_intents.push(cancel_intent(
                            bid.id,
                            self.cfg.target_venue,
                            self.cfg.symbol,
                            Side::Bid,
                            mono_ns,
                        ));
                        bid.cancel_sent_ns = Some(mono_ns);
                    }
                }
                Some(_) => {}
            }
        }

        // 3. Normal passive Ask quoting / requoting.
        if inv_ratio > -0.95 && !adverse_ask_lead {
            match self.active_ask.as_mut() {
                None => {
                    let cooled = (self.last_ask_quote_ns == 0
                        || mono_ns.saturating_sub(self.last_ask_quote_ns)
                            >= self.cfg.min_requote_interval_ns)
                        && mono_ns >= self.ask_reject_backoff_until_ns;
                    if cooled
                        && desired_ask > target_bid
                        && desired_ask > ask_stale_floor
                        && let Some(qty) = compute_order_qty(
                            self.cfg.fixed_qty,
                            self.cfg.order_notional_e8,
                            desired_ask,
                            &spec,
                        )
                        && let Some(cid) = self.bookkeeper.alloc_id(Side::Ask)
                    {
                        self.active_ask = Some(ActiveQuote {
                            id: cid,
                            price_e8: desired_ask,
                            cancel_sent_ns: None,
                        });
                        self.last_ask_quote_ns = mono_ns;
                        out_intents.push(OrderIntent {
                            client_order_id: cid,
                            venue: self.cfg.target_venue,
                            symbol: self.cfg.symbol,
                            side: Side::Ask,
                            price: Price(desired_ask),
                            qty,
                            tif: TimeInForce::PostOnly,
                            reduce_only: false,
                            created_mono_ns: mono_ns,
                        });
                    }
                }
                Some(ask) if ask.cancel_sent_ns.is_none() => {
                    let drift_bps =
                        ((desired_ask - ask.price_e8).abs() as f64 / fair_mid_f64) * 10_000.0;
                    if drift_bps >= self.cfg.requote_threshold_bps
                        && mono_ns.saturating_sub(self.last_ask_quote_ns)
                            >= self.cfg.min_requote_interval_ns
                    {
                        out_intents.push(cancel_intent(
                            ask.id,
                            self.cfg.target_venue,
                            self.cfg.symbol,
                            Side::Ask,
                            mono_ns,
                        ));
                        ask.cancel_sent_ns = Some(mono_ns);
                    }
                }
                Some(_) => {}
            }
        }
    }

    fn on_execution_report(&mut self, report: &ExecutionReport) {
        self.bookkeeper.on_report(report, self.last_mono_ns);
        if report.status.is_terminal() {
            let reject_backoff = self.cfg.min_requote_interval_ns.saturating_mul(4);
            if self
                .active_bid
                .is_some_and(|b| b.id == report.client_order_id)
            {
                if report.status == mm_core::OrderStatus::Rejected {
                    self.bid_reject_backoff_until_ns =
                        self.last_mono_ns.saturating_add(reject_backoff);
                }
                self.active_bid = None;
            }
            if self
                .active_ask
                .is_some_and(|a| a.id == report.client_order_id)
            {
                if report.status == mm_core::OrderStatus::Rejected {
                    self.ask_reject_backoff_until_ns =
                        self.last_mono_ns.saturating_add(reject_backoff);
                }
                self.active_ask = None;
            }
        }
    }
}

/// Low-DOF configuration for [`CrossVenueLeadLagTaker`].
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct LeadLagTakerConfig {
    pub target_venue: VenueId,
    pub symbol: SymbolId,
    pub order_notional_e8: i128,
    pub fixed_qty: Option<Qty>,
    pub max_position_notional_e8: i128,
    /// Minimum divergence `(leader_fair - target_bbo)` in bps required to fire IOC taker order.
    pub entry_threshold_bps: f64,
    /// Price drift threshold in bps before re-pegging a resting passive exit order.
    pub exit_threshold_bps: f64,
    /// Minimum nanoseconds between consecutive entry orders.
    pub cooldown_ns: u64,
    /// Maximum hold duration in nanoseconds before flattening open position via IOC.
    pub max_hold_ns: u64,
    /// Adverse unrealized move in bps triggering forced IOC stop-loss flatten.
    #[serde(default = "default_taker_stop_loss_bps")]
    pub stop_loss_bps: f64,
    /// Maximum target book spread in bps allowed for new taker entries.
    #[serde(default = "default_taker_max_target_spread_bps")]
    pub max_target_spread_bps: f64,
    /// Maximum target venue excess BBO wire-lag (ns) allowed for new taker entries.
    #[serde(default = "default_taker_max_target_wire_lag_ns")]
    pub max_target_wire_lag_ns: u64,
    /// Minimum number of fresh venues required in `FairValueEstimate` before entering.
    #[serde(default = "default_taker_min_fresh_venues")]
    pub min_fresh_venues: u8,
    /// Venue tick / lot / minimum-notional filters every order is rounded onto.
    #[serde(default)]
    pub instrument: InstrumentSpec,
}

impl LeadLagTakerConfig {
    pub fn for_target(target_venue: VenueId, symbol: SymbolId) -> Self {
        let fees = target_venue.default_retail_fees();
        let taker_fee = fees.taker_bps.max(0.0);
        let maker_fee = fees.maker_bps.max(0.0);
        let entry_threshold_bps = (taker_fee + maker_fee + 2.5).max(2.0 * taker_fee + 1.5);
        Self {
            target_venue,
            symbol,
            order_notional_e8: DEFAULT_ORDER_NOTIONAL_E8,
            fixed_qty: None,
            max_position_notional_e8: DEFAULT_TAKER_MAX_POS_E8,
            entry_threshold_bps,
            exit_threshold_bps: 1.0,
            cooldown_ns: 150_000_000,   // 150ms
            max_hold_ns: 5_000_000_000, // 5s
            stop_loss_bps: DEFAULT_TAKER_STOP_LOSS_BPS,
            max_target_spread_bps: DEFAULT_TAKER_MAX_TARGET_SPREAD_BPS,
            max_target_wire_lag_ns: DEFAULT_TAKER_MAX_TARGET_WIRE_LAG_NS,
            min_fresh_venues: DEFAULT_TAKER_MIN_FRESH_VENUES,
            instrument: InstrumentSpec::default(),
        }
    }
}

/// Aggressive cross-venue lead-lag sniper firing tightly capped `IOC` taker orders only when
/// leader consensus diverges from a healthy, tight target book by more than full net round-trip
/// cost + uncertainty + buffer, then working reduce-only `PostOnly` passive exits before falling
/// back to `IOC` on `max_hold_ns` timeout or adverse stop-loss.
pub struct CrossVenueLeadLagTaker {
    cfg: LeadLagTakerConfig,
    maker_fee_bps: f64,
    taker_fee_bps: f64,
    fv: FairValueEstimator,
    features: FeatureExtractor,
    bookkeeper: StrategyBookkeeper,
    target_book: TargetBookTracker,
    target_bbo: Option<(i64, i64)>,
    in_flight_ioc: Option<InFlightIoc>,
    active_exit: Option<ActiveExit>,
    last_exit_quote_ns: u64,
    last_forced_ioc_ns: u64,
    last_entry_ns: u64,
    last_target_event_mono_ns: u64,
    cancel_retries: u64,
    ioc_timeouts: u64,
    last_mono_ns: u64,
}

impl CrossVenueLeadLagTaker {
    pub fn new(cfg: LeadLagTakerConfig) -> Self {
        let fees = cfg.target_venue.default_retail_fees();
        let fv = build_fair_value(cfg.target_venue);
        let features = build_feature_extractor(cfg.target_venue);
        Self {
            cfg,
            maker_fee_bps: fees.maker_bps.max(0.0),
            taker_fee_bps: fees.taker_bps.max(0.0),
            fv,
            features,
            bookkeeper: StrategyBookkeeper::new(),
            target_book: TargetBookTracker::default(),
            target_bbo: None,
            in_flight_ioc: None,
            active_exit: None,
            last_exit_quote_ns: 0,
            last_forced_ioc_ns: 0,
            last_entry_ns: 0,
            last_target_event_mono_ns: 0,
            cancel_retries: 0,
            ioc_timeouts: 0,
            last_mono_ns: 0,
        }
    }

    pub fn config(&self) -> &LeadLagTakerConfig {
        &self.cfg
    }

    pub fn bookkeeper_overflow_drops(&self) -> u64 {
        self.bookkeeper.overflow_drops
    }

    pub fn cancel_retries(&self) -> u64 {
        self.cancel_retries
    }

    pub fn ioc_timeouts(&self) -> u64 {
        self.ioc_timeouts
    }
}

impl Strategy for CrossVenueLeadLagTaker {
    fn name(&self) -> &str {
        "lead-lag-taker"
    }

    fn on_event(&mut self, event: &NormalizedEvent, out_intents: &mut Vec<OrderIntent>) {
        if event.symbol != self.cfg.symbol {
            return;
        }
        let (mono_ns, _wall_ns) = event_timestamps(event);
        self.last_mono_ns = self.last_mono_ns.max(mono_ns);

        if event.venue == self.cfg.target_venue {
            if !matches!(event.payload, MarketEvent::FeedStatus { .. }) {
                self.last_target_event_mono_ns = self.last_target_event_mono_ns.max(mono_ns);
            }
            if let Some(bbo) = self.target_book.update(event) {
                self.target_bbo = Some(bbo);
            }
        }

        let _ = self.features.on_event(event);
        let est = self.fv.on_event(event);
        let Some((target_bid, target_ask)) = self.target_bbo else {
            return;
        };
        if check_in_flight_ioc(
            self.cfg.target_venue,
            &mut self.in_flight_ioc,
            &mut self.ioc_timeouts,
            mono_ns,
        ) {
            return;
        }

        let pos = self.bookkeeper.position_qty_e8;

        // 1. Passive PostOnly exit (or forced timeout / stop-loss IOC flatten) when holding inventory.
        if pos != 0 {
            let fair_mid_opt = est.map(|e| e.fair_mid_e8).filter(|&px| px > 0);
            drive_passive_or_forced_exit(
                self.cfg.target_venue,
                self.cfg.symbol,
                &self.cfg.instrument,
                target_bid,
                target_ask,
                fair_mid_opt,
                self.cfg.max_hold_ns,
                self.cfg.stop_loss_bps,
                self.cfg.exit_threshold_bps,
                mono_ns,
                &mut self.bookkeeper,
                &mut self.in_flight_ioc,
                &mut self.active_exit,
                &mut self.last_exit_quote_ns,
                &mut self.last_forced_ioc_ns,
                &mut self.cancel_retries,
                out_intents,
            );
            return;
        }

        // Defensively cancel any orphaned exit order before considering new entries (with retry).
        if let Some(exit) = self.active_exit.as_mut() {
            match exit.cancel_sent_ns {
                None => {
                    out_intents.push(cancel_intent(
                        exit.id,
                        self.cfg.target_venue,
                        self.cfg.symbol,
                        exit.side,
                        mono_ns,
                    ));
                    exit.cancel_sent_ns = Some(mono_ns);
                    exit.cancel_attempts = 1;
                    return;
                }
                Some(sent_ns) if mono_ns.saturating_sub(sent_ns) < CANCEL_RETRY_TIMEOUT_NS => {
                    return;
                }
                Some(_) if exit.cancel_attempts < MAX_FORCED_CANCEL_ATTEMPTS => {
                    out_intents.push(cancel_intent(
                        exit.id,
                        self.cfg.target_venue,
                        self.cfg.symbol,
                        exit.side,
                        mono_ns,
                    ));
                    exit.cancel_sent_ns = Some(mono_ns);
                    exit.cancel_attempts = exit.cancel_attempts.saturating_add(1);
                    self.cancel_retries = self.cancel_retries.saturating_add(1);
                    return;
                }
                Some(_) => {
                    warn!(
                        venue = %self.cfg.target_venue,
                        cid = exit.id.0,
                        "orphaned exit cancel exceeded bounded attempts; releasing handle while keeping order tracked"
                    );
                    self.active_exit = None;
                    self.cancel_retries = self.cancel_retries.saturating_add(1);
                }
            }
        }

        let Some(est) = est else {
            return;
        };
        let fair_mid = est.fair_mid_e8;
        if fair_mid <= 0 {
            return;
        }

        // 2. Entry health & regime gates.
        let cooled = self.last_entry_ns == 0
            || mono_ns.saturating_sub(self.last_entry_ns) >= self.cfg.cooldown_ns;
        if !cooled {
            return;
        }
        if est.fresh_venue_count < self.cfg.min_fresh_venues {
            return;
        }
        let target_wire_lag_ns = self
            .fv
            .venue_state(self.cfg.target_venue)
            .map_or(0, |s| s.bbo_wire_lag.excess_ns);
        let target_stale = self.last_target_event_mono_ns == 0
            || mono_ns.saturating_sub(self.last_target_event_mono_ns)
                > DEFAULT_MAX_TARGET_STALENESS_NS;
        if target_stale
            || target_wire_lag_ns > self.cfg.max_target_wire_lag_ns
            || est.target_bias_bps.abs() > DEFAULT_TAKER_MAX_TARGET_BIAS_BPS
            || is_leader_bias_saturated(&self.fv, self.cfg.target_venue)
        {
            return;
        }

        let fair_f64 = fair_mid as f64;
        let target_spread_bps =
            (((target_ask - target_bid) as f64) / fair_f64 * 10_000.0).max(0.0);
        if target_spread_bps > self.cfg.max_target_spread_bps {
            return;
        }

        // True net-edge requirement accounting for entry taker fee, passive/taker exit cost,
        // target spread, estimation uncertainty, and safety buffer.
        let passive_exit_req_bps = self.taker_fee_bps
            + self.maker_fee_bps
            + 0.5 * target_spread_bps
            + est.uncertainty_bps
            + 2.5;
        let round_trip_taker_floor_bps = 2.0 * self.taker_fee_bps + 1.5;
        let required_edge_bps = self
            .cfg
            .entry_threshold_bps
            .max(passive_exit_req_bps)
            .max(round_trip_taker_floor_bps);

        let buy_edge_bps = ((fair_f64 - target_ask as f64) / target_ask as f64) * 10_000.0;
        let sell_edge_bps = ((target_bid as f64 - fair_f64) / target_bid as f64) * 10_000.0;

        if buy_edge_bps > required_edge_bps
            && est.lead_signal_bps >= -1.0
            && self.cfg.order_notional_e8 <= self.cfg.max_position_notional_e8
            && let Some(qty) = compute_order_qty(
                self.cfg.fixed_qty,
                self.cfg.order_notional_e8,
                target_ask,
                &self.cfg.instrument,
            )
            && let Some(limit_px) = cap_entry_buy_limit_px(
                target_ask,
                fair_mid,
                required_edge_bps,
                &self.cfg.instrument,
            )
            && let Some(cid) = self.bookkeeper.alloc_id(Side::Bid)
        {
            self.in_flight_ioc = Some(InFlightIoc {
                id: cid,
                sent_ns: mono_ns,
            });
            self.last_entry_ns = mono_ns;
            out_intents.push(OrderIntent {
                client_order_id: cid,
                venue: self.cfg.target_venue,
                symbol: self.cfg.symbol,
                side: Side::Bid,
                price: Price(limit_px),
                qty,
                tif: TimeInForce::Ioc,
                reduce_only: false,
                created_mono_ns: mono_ns,
            });
        } else if sell_edge_bps > required_edge_bps
            && est.lead_signal_bps <= 1.0
            && self.cfg.order_notional_e8 <= self.cfg.max_position_notional_e8
            && let Some(qty) = compute_order_qty(
                self.cfg.fixed_qty,
                self.cfg.order_notional_e8,
                target_bid,
                &self.cfg.instrument,
            )
            && let Some(limit_px) = cap_entry_sell_limit_px(
                target_bid,
                fair_mid,
                required_edge_bps,
                &self.cfg.instrument,
            )
            && let Some(cid) = self.bookkeeper.alloc_id(Side::Ask)
        {
            self.in_flight_ioc = Some(InFlightIoc {
                id: cid,
                sent_ns: mono_ns,
            });
            self.last_entry_ns = mono_ns;
            out_intents.push(OrderIntent {
                client_order_id: cid,
                venue: self.cfg.target_venue,
                symbol: self.cfg.symbol,
                side: Side::Ask,
                price: Price(limit_px),
                qty,
                tif: TimeInForce::Ioc,
                reduce_only: false,
                created_mono_ns: mono_ns,
            });
        }
    }

    fn on_execution_report(&mut self, report: &ExecutionReport) {
        self.bookkeeper.on_report(report, self.last_mono_ns);
        if report.status.is_terminal() {
            if self
                .in_flight_ioc
                .is_some_and(|i| i.id == report.client_order_id)
            {
                self.in_flight_ioc = None;
            }
            if self
                .active_exit
                .is_some_and(|e| e.id == report.client_order_id)
            {
                self.active_exit = None;
            }
        }
        if self.bookkeeper.position_qty_e8 == 0 {
            self.last_exit_quote_ns = 0;
            self.last_forced_ioc_ns = 0;
        }
    }
}

/// Low-DOF configuration for [`MeanReversionFade`].
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct MeanReversionFadeConfig {
    pub target_venue: VenueId,
    pub symbol: SymbolId,
    pub order_notional_e8: i128,
    pub fixed_qty: Option<Qty>,
    pub max_position_notional_e8: i128,
    /// Target-venue overshoot beyond multi-venue fair value in bps required to fade.
    pub entry_bps: f64,
    /// Re-peg drift threshold in bps for resting passive reversion exit orders.
    pub exit_bps: f64,
    /// Hard maximum hold time in nanoseconds before flattening via IOC.
    pub max_hold_ns: u64,
    /// Minimum nanoseconds between consecutive fade entries.
    pub cooldown_ns: u64,
    /// Adverse unrealized move in bps triggering forced IOC stop-loss flatten.
    #[serde(default = "default_taker_stop_loss_bps")]
    pub stop_loss_bps: f64,
    /// Maximum target book spread in bps allowed for new fade entries.
    #[serde(default = "default_taker_max_target_spread_bps")]
    pub max_target_spread_bps: f64,
    /// Maximum target venue excess BBO wire-lag (ns) allowed for new fade entries.
    #[serde(default = "default_taker_max_target_wire_lag_ns")]
    pub max_target_wire_lag_ns: u64,
    /// Minimum number of fresh venues required in `FairValueEstimate` before entering.
    #[serde(default = "default_taker_min_fresh_venues")]
    pub min_fresh_venues: u8,
    /// Venue tick / lot / minimum-notional filters every order is rounded onto.
    #[serde(default)]
    pub instrument: InstrumentSpec,
}

impl MeanReversionFadeConfig {
    pub fn for_target(target_venue: VenueId, symbol: SymbolId) -> Self {
        let taker_fee = target_venue.default_retail_fees().taker_bps.max(0.0);
        Self {
            target_venue,
            symbol,
            order_notional_e8: DEFAULT_ORDER_NOTIONAL_E8,
            fixed_qty: None,
            max_position_notional_e8: DEFAULT_TAKER_MAX_POS_E8,
            entry_bps: (2.0 * taker_fee + 4.0).max(10.0),
            exit_bps: 2.0,
            max_hold_ns: 3_000_000_000, // 3s
            cooldown_ns: 200_000_000,   // 200ms
            stop_loss_bps: DEFAULT_TAKER_STOP_LOSS_BPS,
            max_target_spread_bps: DEFAULT_TAKER_MAX_TARGET_SPREAD_BPS,
            max_target_wire_lag_ns: DEFAULT_TAKER_MAX_TARGET_WIRE_LAG_NS,
            min_fresh_venues: DEFAULT_TAKER_MIN_FRESH_VENUES,
            instrument: InstrumentSpec::default(),
        }
    }
}

/// Short-horizon microstructure mean-reversion strategy that fades idiosyncratic target-venue
/// spikes beyond spread + round-trip fees + uncertainty on healthy venues, then works passive
/// `PostOnly` exits near fair value before falling back to `IOC` on `max_hold_ns` or stop-loss.
pub struct MeanReversionFade {
    cfg: MeanReversionFadeConfig,
    taker_fee_bps: f64,
    fv: FairValueEstimator,
    features: FeatureExtractor,
    bookkeeper: StrategyBookkeeper,
    target_book: TargetBookTracker,
    target_bbo: Option<(i64, i64)>,
    in_flight_ioc: Option<InFlightIoc>,
    active_exit: Option<ActiveExit>,
    last_exit_quote_ns: u64,
    last_forced_ioc_ns: u64,
    last_entry_ns: u64,
    last_target_event_mono_ns: u64,
    cancel_retries: u64,
    ioc_timeouts: u64,
    last_mono_ns: u64,
}

impl MeanReversionFade {
    pub fn new(cfg: MeanReversionFadeConfig) -> Self {
        let taker_fee_bps = cfg.target_venue.default_retail_fees().taker_bps.max(0.0);
        let fv = build_fair_value(cfg.target_venue);
        let features = build_feature_extractor(cfg.target_venue);
        Self {
            cfg,
            taker_fee_bps,
            fv,
            features,
            bookkeeper: StrategyBookkeeper::new(),
            target_book: TargetBookTracker::default(),
            target_bbo: None,
            in_flight_ioc: None,
            active_exit: None,
            last_exit_quote_ns: 0,
            last_forced_ioc_ns: 0,
            last_entry_ns: 0,
            last_target_event_mono_ns: 0,
            cancel_retries: 0,
            ioc_timeouts: 0,
            last_mono_ns: 0,
        }
    }

    pub fn config(&self) -> &MeanReversionFadeConfig {
        &self.cfg
    }

    pub fn bookkeeper_overflow_drops(&self) -> u64 {
        self.bookkeeper.overflow_drops
    }

    pub fn cancel_retries(&self) -> u64 {
        self.cancel_retries
    }

    pub fn ioc_timeouts(&self) -> u64 {
        self.ioc_timeouts
    }
}

impl Strategy for MeanReversionFade {
    fn name(&self) -> &str {
        "mean-reversion-fade"
    }

    fn on_event(&mut self, event: &NormalizedEvent, out_intents: &mut Vec<OrderIntent>) {
        if event.symbol != self.cfg.symbol {
            return;
        }
        let (mono_ns, _wall_ns) = event_timestamps(event);
        self.last_mono_ns = self.last_mono_ns.max(mono_ns);

        if event.venue == self.cfg.target_venue {
            if !matches!(event.payload, MarketEvent::FeedStatus { .. }) {
                self.last_target_event_mono_ns = self.last_target_event_mono_ns.max(mono_ns);
            }
            if let Some(bbo) = self.target_book.update(event) {
                self.target_bbo = Some(bbo);
            }
        }

        let feat = self.features.on_event(event);
        let est = self.fv.on_event(event);
        let Some((target_bid, target_ask)) = self.target_bbo else {
            return;
        };
        if check_in_flight_ioc(
            self.cfg.target_venue,
            &mut self.in_flight_ioc,
            &mut self.ioc_timeouts,
            mono_ns,
        ) {
            return;
        }

        let pos = self.bookkeeper.position_qty_e8;

        // 1. Passive PostOnly exit near fair value (or forced IOC on timeout / stop-loss).
        if pos != 0 {
            let fair_mid_opt = est.map(|e| e.fair_mid_e8).filter(|&px| px > 0);
            drive_passive_or_forced_exit(
                self.cfg.target_venue,
                self.cfg.symbol,
                &self.cfg.instrument,
                target_bid,
                target_ask,
                fair_mid_opt,
                self.cfg.max_hold_ns,
                self.cfg.stop_loss_bps,
                self.cfg.exit_bps,
                mono_ns,
                &mut self.bookkeeper,
                &mut self.in_flight_ioc,
                &mut self.active_exit,
                &mut self.last_exit_quote_ns,
                &mut self.last_forced_ioc_ns,
                &mut self.cancel_retries,
                out_intents,
            );
            return;
        }

        // Defensively cancel any orphaned exit order before considering new entries (with retry).
        if let Some(exit) = self.active_exit.as_mut() {
            match exit.cancel_sent_ns {
                None => {
                    out_intents.push(cancel_intent(
                        exit.id,
                        self.cfg.target_venue,
                        self.cfg.symbol,
                        exit.side,
                        mono_ns,
                    ));
                    exit.cancel_sent_ns = Some(mono_ns);
                    exit.cancel_attempts = 1;
                    return;
                }
                Some(sent_ns) if mono_ns.saturating_sub(sent_ns) < CANCEL_RETRY_TIMEOUT_NS => {
                    return;
                }
                Some(_) if exit.cancel_attempts < MAX_FORCED_CANCEL_ATTEMPTS => {
                    out_intents.push(cancel_intent(
                        exit.id,
                        self.cfg.target_venue,
                        self.cfg.symbol,
                        exit.side,
                        mono_ns,
                    ));
                    exit.cancel_sent_ns = Some(mono_ns);
                    exit.cancel_attempts = exit.cancel_attempts.saturating_add(1);
                    self.cancel_retries = self.cancel_retries.saturating_add(1);
                    return;
                }
                Some(_) => {
                    warn!(
                        venue = %self.cfg.target_venue,
                        cid = exit.id.0,
                        "orphaned exit cancel exceeded bounded attempts; releasing handle while keeping order tracked"
                    );
                    self.active_exit = None;
                    self.cancel_retries = self.cancel_retries.saturating_add(1);
                }
            }
        }

        // 2. Fade entry triggered specifically by target-venue microstructure dislocations.
        if event.venue != self.cfg.target_venue {
            return;
        }
        let Some(est) = est else {
            return;
        };
        let fair_mid = est.fair_mid_e8;
        if fair_mid <= 0 {
            return;
        }

        let cooled = self.last_entry_ns == 0
            || mono_ns.saturating_sub(self.last_entry_ns) >= self.cfg.cooldown_ns;
        if !cooled {
            return;
        }
        if est.fresh_venue_count < self.cfg.min_fresh_venues {
            return;
        }
        let target_wire_lag_ns = self
            .fv
            .venue_state(self.cfg.target_venue)
            .map_or(0, |s| s.bbo_wire_lag.excess_ns);
        let target_stale = self.last_target_event_mono_ns == 0
            || mono_ns.saturating_sub(self.last_target_event_mono_ns)
                > DEFAULT_MAX_TARGET_STALENESS_NS;
        if target_stale
            || target_wire_lag_ns > self.cfg.max_target_wire_lag_ns
            || est.target_bias_bps.abs() > DEFAULT_FADE_MAX_TARGET_BIAS_BPS
            || is_leader_bias_saturated(&self.fv, self.cfg.target_venue)
        {
            return;
        }

        let fair_f64 = fair_mid as f64;
        let bbo_spread_bps = (((target_ask - target_bid) as f64) / fair_f64 * 10_000.0).max(0.0);
        let spread_bps = feat.map_or(bbo_spread_bps, |s| s.spread_bps.max(bbo_spread_bps));
        if spread_bps > self.cfg.max_target_spread_bps {
            return;
        }

        let eff_entry_bps = self
            .cfg
            .entry_bps
            .max(spread_bps + 2.0 * self.taker_fee_bps + est.uncertainty_bps + 1.5);

        let up_spike_bps = ((target_bid as f64 - fair_f64) / fair_f64) * 10_000.0;
        let down_spike_bps = ((fair_f64 - target_ask as f64) / fair_f64) * 10_000.0;

        if up_spike_bps > eff_entry_bps
            && est.lead_signal_bps <= 1.0
            && self.cfg.order_notional_e8 <= self.cfg.max_position_notional_e8
            && let Some(qty) = compute_order_qty(
                self.cfg.fixed_qty,
                self.cfg.order_notional_e8,
                target_bid,
                &self.cfg.instrument,
            )
            && let Some(limit_px) =
                cap_entry_sell_limit_px(target_bid, fair_mid, eff_entry_bps, &self.cfg.instrument)
            && let Some(cid) = self.bookkeeper.alloc_id(Side::Ask)
        {
            // Target spiked above multi-venue fair value -> fade by selling tightly capped IOC.
            self.in_flight_ioc = Some(InFlightIoc {
                id: cid,
                sent_ns: mono_ns,
            });
            self.last_entry_ns = mono_ns;
            out_intents.push(OrderIntent {
                client_order_id: cid,
                venue: self.cfg.target_venue,
                symbol: self.cfg.symbol,
                side: Side::Ask,
                price: Price(limit_px),
                qty,
                tif: TimeInForce::Ioc,
                reduce_only: false,
                created_mono_ns: mono_ns,
            });
        } else if down_spike_bps > eff_entry_bps
            && est.lead_signal_bps >= -1.0
            && self.cfg.order_notional_e8 <= self.cfg.max_position_notional_e8
            && let Some(qty) = compute_order_qty(
                self.cfg.fixed_qty,
                self.cfg.order_notional_e8,
                target_ask,
                &self.cfg.instrument,
            )
            && let Some(limit_px) =
                cap_entry_buy_limit_px(target_ask, fair_mid, eff_entry_bps, &self.cfg.instrument)
            && let Some(cid) = self.bookkeeper.alloc_id(Side::Bid)
        {
            // Target dipped below multi-venue fair value -> fade by buying tightly capped IOC.
            self.in_flight_ioc = Some(InFlightIoc {
                id: cid,
                sent_ns: mono_ns,
            });
            self.last_entry_ns = mono_ns;
            out_intents.push(OrderIntent {
                client_order_id: cid,
                venue: self.cfg.target_venue,
                symbol: self.cfg.symbol,
                side: Side::Bid,
                price: Price(limit_px),
                qty,
                tif: TimeInForce::Ioc,
                reduce_only: false,
                created_mono_ns: mono_ns,
            });
        }
    }

    fn on_execution_report(&mut self, report: &ExecutionReport) {
        self.bookkeeper.on_report(report, self.last_mono_ns);
        if report.status.is_terminal() {
            if self
                .in_flight_ioc
                .is_some_and(|i| i.id == report.client_order_id)
            {
                self.in_flight_ioc = None;
            }
            if self
                .active_exit
                .is_some_and(|e| e.id == report.client_order_id)
            {
                self.active_exit = None;
            }
        }
        if self.bookkeeper.position_qty_e8 == 0 {
            self.last_exit_quote_ns = 0;
            self.last_forced_ioc_ns = 0;
        }
    }
}

/// Canonical strategy kind shared across `mm replay`, `mm shadow`, and `mm trade`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum StrategyKind {
    LeadLagMaker,
    LeadLagTaker,
    MeanReversionFade,
    StackedSignalMaker,
    StackedSignalTaker,
}

impl StrategyKind {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::LeadLagMaker => "lead-lag-maker",
            Self::LeadLagTaker => "lead-lag-taker",
            Self::MeanReversionFade => "mean-reversion-fade",
            Self::StackedSignalMaker => "stacked-signal-maker",
            Self::StackedSignalTaker => "stacked-signal-taker",
        }
    }

    #[inline]
    pub const fn requires_model(self) -> bool {
        matches!(self, Self::StackedSignalMaker | Self::StackedSignalTaker)
    }
}

impl fmt::Display for StrategyKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for StrategyKind {
    type Err = ReplayError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let norm = s.trim().to_ascii_lowercase().replace('_', "-");
        match norm.as_str() {
            "lead-lag-maker" => Ok(Self::LeadLagMaker),
            "lead-lag-taker" => Ok(Self::LeadLagTaker),
            "mean-reversion-fade" => Ok(Self::MeanReversionFade),
            "stacked-signal-maker" => Ok(Self::StackedSignalMaker),
            "stacked-signal-taker" => Ok(Self::StackedSignalTaker),
            _ => Err(ReplayError::UnknownStrategy(s.to_string())),
        }
    }
}

/// Configuration bundle passed to [`StrategyFactory::build_strategy_with_config`] so
/// `mm replay`, `mm shadow`, and `mm trade` share one fail-closed strategy construction seam.
#[derive(Debug, Clone, Default)]
pub struct StrategyBuildConfig {
    pub instrument: InstrumentSpec,
    pub signal_model: Option<SignalModelArtifact>,
}

const DEFAULT_STACKED_MAKER_MAX_SIGNAL_SKEW_BPS: f64 = 8.0;
const DEFAULT_STACKED_MAKER_ADVERSE_SIGNAL_CANCEL_BPS: f64 = 2.0;

/// Configuration for [`StackedSignalMaker`].
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct StackedSignalMakerConfig {
    pub maker: LeadLagMakerConfig,
    /// Linear multiplier applied to the model's predicted forward return (bps).
    pub signal_scale: f64,
    /// Maximum reservation skew (bps) permitted from the stacked signal forecast.
    pub max_signal_skew_bps: f64,
    /// Adverse predicted return magnitude (bps) triggering immediate pre-emptive quote cancel.
    pub adverse_signal_cancel_bps: f64,
    /// Maximum missing optional model terms tolerated before failing closed (default `0`).
    #[serde(default)]
    pub max_missing_features: u16,
}

impl StackedSignalMakerConfig {
    pub fn for_target(target_venue: VenueId, symbol: SymbolId) -> Self {
        Self {
            maker: LeadLagMakerConfig::for_target(target_venue, symbol),
            signal_scale: 1.0,
            max_signal_skew_bps: DEFAULT_STACKED_MAKER_MAX_SIGNAL_SKEW_BPS,
            adverse_signal_cancel_bps: DEFAULT_STACKED_MAKER_ADVERSE_SIGNAL_CANCEL_BPS,
            max_missing_features: 0,
        }
    }
}

/// Passive `PostOnly` market maker driven by a compiled, zero-allocation [`StackedSignalEvaluator`]
/// loaded from a [`SignalModelArtifact`]. Shifts reservation prices and triggers pre-emptive
/// adverse-selection cancels from the stacked weak-signal forecast anchored to the target venue's
/// live mid (never double-counting leader consensus) while obeying all fee floors, tick/lot
/// filters, missing-feature gates, and fail-closed regime gates.
pub struct StackedSignalMaker {
    cfg: StackedSignalMakerConfig,
    maker_fee_bps: f64,
    evaluator: StackedSignalEvaluator,
    tracker: OnlineSignalFeatureTracker,
    fv: FairValueEstimator,
    bookkeeper: StrategyBookkeeper,
    target_book: TargetBookTracker,
    target_bbo: Option<(i64, i64)>,
    active_bid: Option<ActiveQuote>,
    active_ask: Option<ActiveQuote>,
    last_bid_quote_ns: u64,
    last_ask_quote_ns: u64,
    bid_reject_backoff_until_ns: u64,
    ask_reject_backoff_until_ns: u64,
    last_target_event_mono_ns: u64,
    cancel_retries: u64,
    regime_gate_blocks: u64,
    missing_feature_blocks: u64,
    missing_feature_terms_total: u64,
    last_mono_ns: u64,
}

impl StackedSignalMaker {
    pub fn try_new(
        cfg: StackedSignalMakerConfig,
        artifact: &SignalModelArtifact,
    ) -> Result<Self, SignalModelError> {
        if artifact.target_venue != cfg.maker.target_venue {
            return Err(SignalModelError::VenueMismatch {
                model_venue: artifact.target_venue,
                expected_venue: cfg.maker.target_venue,
            });
        }
        let evaluator = StackedSignalEvaluator::try_from_artifact(artifact)?;
        let maker_fee_bps = cfg.maker.target_venue.default_retail_fees().maker_bps.max(0.0);
        // Dedicated health/safety quoting FV (kept strictly isolated from the tracker's
        // persisted feature FairValueEstimator).
        let fv = if evaluator.uses_leader_features() {
            build_fair_value(cfg.maker.target_venue)
        } else {
            let mut fv_cfg = FairValueConfig::for_target(cfg.maker.target_venue);
            fv_cfg.min_fresh_venues = 1;
            fv_cfg.lead_lag_horizon_ms = None;
            FairValueEstimator::new(fv_cfg).expect("single-venue FairValueConfig is valid")
        };
        let tracker = OnlineSignalFeatureTracker::from_artifact(artifact, cfg.maker.symbol)?;
        Ok(Self {
            cfg,
            maker_fee_bps,
            evaluator,
            tracker,
            fv,
            bookkeeper: StrategyBookkeeper::new(),
            target_book: TargetBookTracker::default(),
            target_bbo: None,
            active_bid: None,
            active_ask: None,
            last_bid_quote_ns: 0,
            last_ask_quote_ns: 0,
            bid_reject_backoff_until_ns: 0,
            ask_reject_backoff_until_ns: 0,
            last_target_event_mono_ns: 0,
            cancel_retries: 0,
            regime_gate_blocks: 0,
            missing_feature_blocks: 0,
            missing_feature_terms_total: 0,
            last_mono_ns: 0,
        })
    }

    pub fn evaluator(&self) -> &StackedSignalEvaluator {
        &self.evaluator
    }

    pub fn regime_gate_blocks(&self) -> u64 {
        self.regime_gate_blocks
    }

    pub fn missing_feature_blocks(&self) -> u64 {
        self.missing_feature_blocks
    }

    pub fn missing_feature_terms_total(&self) -> u64 {
        self.missing_feature_terms_total
    }

    pub fn tracker_diagnostics(&self) -> OnlineTrackerDiagnostics {
        self.tracker.diagnostics()
    }

    fn cancel_active_quotes(&mut self, mono_ns: u64, out_intents: &mut Vec<OrderIntent>) {
        if let Some(bid) = self.active_bid.as_mut() {
            match bid.cancel_sent_ns {
                None => {
                    out_intents.push(cancel_intent(
                        bid.id,
                        self.cfg.maker.target_venue,
                        self.cfg.maker.symbol,
                        Side::Bid,
                        mono_ns,
                    ));
                    bid.cancel_sent_ns = Some(mono_ns);
                }
                Some(sent_ns) if mono_ns.saturating_sub(sent_ns) >= CANCEL_RETRY_TIMEOUT_NS => {
                    out_intents.push(cancel_intent(
                        bid.id,
                        self.cfg.maker.target_venue,
                        self.cfg.maker.symbol,
                        Side::Bid,
                        mono_ns,
                    ));
                    bid.cancel_sent_ns = Some(mono_ns);
                    self.cancel_retries = self.cancel_retries.saturating_add(1);
                }
                Some(_) => {}
            }
        }
        if let Some(ask) = self.active_ask.as_mut() {
            match ask.cancel_sent_ns {
                None => {
                    out_intents.push(cancel_intent(
                        ask.id,
                        self.cfg.maker.target_venue,
                        self.cfg.maker.symbol,
                        Side::Ask,
                        mono_ns,
                    ));
                    ask.cancel_sent_ns = Some(mono_ns);
                }
                Some(sent_ns) if mono_ns.saturating_sub(sent_ns) >= CANCEL_RETRY_TIMEOUT_NS => {
                    out_intents.push(cancel_intent(
                        ask.id,
                        self.cfg.maker.target_venue,
                        self.cfg.maker.symbol,
                        Side::Ask,
                        mono_ns,
                    ));
                    ask.cancel_sent_ns = Some(mono_ns);
                    self.cancel_retries = self.cancel_retries.saturating_add(1);
                }
                Some(_) => {}
            }
        }
    }
}

impl Strategy for StackedSignalMaker {
    fn name(&self) -> &str {
        "stacked-signal-maker"
    }

    fn on_event(&mut self, event: &NormalizedEvent, out_intents: &mut Vec<OrderIntent>) {
        if event.symbol != self.cfg.maker.symbol {
            return;
        }
        let (mono_ns, _wall_ns) = event_timestamps(event);
        self.last_mono_ns = self.last_mono_ns.max(mono_ns);

        if event.venue == self.cfg.maker.target_venue {
            if !matches!(event.payload, MarketEvent::FeedStatus { .. }) {
                self.last_target_event_mono_ns = self.last_target_event_mono_ns.max(mono_ns);
            }
            if let Some(bbo) = self.target_book.update(event) {
                self.target_bbo = Some(bbo);
            }
        }

        self.tracker.on_event(event, mono_ns);
        let Some(est) = self.fv.on_event(event) else {
            self.cancel_active_quotes(mono_ns, out_intents);
            return;
        };
        let Some((target_bid, target_ask)) = self.target_bbo else {
            return;
        };
        let target_mid_e8 = ((target_bid as i128 + target_ask as i128) / 2) as i64;
        if est.fair_mid_e8 <= 0 || target_mid_e8 <= 0 {
            self.cancel_active_quotes(mono_ns, out_intents);
            return;
        }

        let target_mid_f64 = target_mid_e8 as f64;
        let target_half_spread_bps =
            (((target_ask - target_bid) as f64) / (2.0 * target_mid_f64) * 10_000.0).max(0.0);

        let target_wire_lag_ns = self
            .fv
            .venue_state(self.cfg.maker.target_venue)
            .map_or(0, |s| s.bbo_wire_lag.excess_ns);
        let target_stale = self.last_target_event_mono_ns == 0
            || mono_ns.saturating_sub(self.last_target_event_mono_ns)
                > DEFAULT_MAX_TARGET_STALENESS_NS;
        let eff_max_dispersion = self
            .cfg
            .maker
            .max_dispersion_bps
            .max(2.0 * target_half_spread_bps);
        let eff_max_target_bias =
            DEFAULT_MAKER_MAX_TARGET_BIAS_BPS.max(2.0 * target_half_spread_bps);
        if target_stale
            || target_wire_lag_ns > self.cfg.maker.max_target_wire_lag_ns
            || est.dispersion_bps > eff_max_dispersion
            || est.target_bias_bps.abs() > eff_max_target_bias
            || (self.evaluator.uses_leader_features()
                && is_leader_bias_saturated(&self.fv, self.cfg.maker.target_venue))
        {
            self.cancel_active_quotes(mono_ns, out_intents);
            return;
        }

        let Some(snap) = self.tracker.snapshot(mono_ns) else {
            self.cancel_active_quotes(mono_ns, out_intents);
            return;
        };
        let pred_ret_bps = match self.evaluator.predict(&snap) {
            SignalPrediction::Ready {
                predicted_return_bps,
                missing_features,
            } => {
                if missing_features > 0 {
                    self.missing_feature_terms_total = self
                        .missing_feature_terms_total
                        .saturating_add(missing_features as u64);
                }
                if missing_features > self.cfg.max_missing_features {
                    self.missing_feature_blocks = self.missing_feature_blocks.saturating_add(1);
                    self.cancel_active_quotes(mono_ns, out_intents);
                    return;
                }
                (predicted_return_bps * self.cfg.signal_scale).clamp(-50.0, 50.0)
            }
            SignalPrediction::Gated(_) | SignalPrediction::Invalid => {
                self.regime_gate_blocks = self.regime_gate_blocks.saturating_add(1);
                self.cancel_active_quotes(mono_ns, out_intents);
                return;
            }
        };

        // Anchor the model's predicted target-mid move to live `target_mid_e8` (matching
        // `StackedSignalTaker` and `SignalMiner`'s target definition) rather than stacking it on
        // top of leader-consensus `est.fair_mid_e8`.
        let max_skew = self.cfg.max_signal_skew_bps.max(0.0);
        let alpha_skew_bps = pred_ret_bps.clamp(-max_skew, max_skew);
        let predicted_fair_e8 = price_shift_bps(target_mid_e8, pred_ret_bps);

        let pos_notional_e8 =
            (self.bookkeeper.position_qty_e8 * (target_mid_e8 as i128)) / SCALE_I128;
        let max_pos = self.cfg.maker.max_position_notional_e8.max(1) as f64;
        let inv_ratio = ((pos_notional_e8 as f64) / max_pos).clamp(-1.0, 1.0);
        let inv_skew_bps = inv_ratio * self.cfg.maker.inventory_skew_bps;
        let reservation_e8 = price_shift_bps(target_mid_e8, alpha_skew_bps - inv_skew_bps);

        let fee_floor_bps = self
            .cfg
            .maker
            .min_half_spread_bps
            .max(self.maker_fee_bps + MAKER_MIN_FEE_EDGE_BPS);
        let half_spread_bps = fee_floor_bps
            .max(0.85 * target_half_spread_bps)
            .max(0.5 * est.uncertainty_bps)
            .max(0.35 * est.dispersion_bps)
            .max(0.25 * snap.vol_ewma)
            .min(50.0);

        let raw_bid = price_shift_bps(reservation_e8, -half_spread_bps);
        let raw_ask = price_shift_bps(reservation_e8, half_spread_bps);

        let bid_fair_anchor = target_mid_e8.min(predicted_fair_e8);
        let ask_fair_anchor = target_mid_e8.max(predicted_fair_e8);
        let min_passive_edge_bps = self.maker_fee_bps + MAKER_MIN_FEE_EDGE_BPS;
        let adverse_bid = pred_ret_bps <= -self.cfg.adverse_signal_cancel_bps;
        let adverse_ask = pred_ret_bps >= self.cfg.adverse_signal_cancel_bps;
        let bid_cushion_floor_bps = if adverse_bid {
            min_passive_edge_bps.max(0.5 * half_spread_bps)
        } else {
            min_passive_edge_bps
        };
        let ask_cushion_floor_bps = if adverse_ask {
            min_passive_edge_bps.max(0.5 * half_spread_bps)
        } else {
            min_passive_edge_bps
        };
        let spec = self.cfg.maker.instrument;
        let safe_bid_cap = price_shift_bps(bid_fair_anchor, -bid_cushion_floor_bps)
            .min(spec.next_price_below(bid_fair_anchor));
        let safe_ask_floor = price_shift_bps(ask_fair_anchor, ask_cushion_floor_bps)
            .max(spec.next_price_above(ask_fair_anchor));

        let passive_bid_touch_cap = if target_half_spread_bps < 0.5 {
            target_bid
        } else {
            price_shift_bps(target_ask, -0.5).min(spec.next_price_below(target_ask))
        };
        let passive_ask_touch_floor = if target_half_spread_bps < 0.5 {
            target_ask
        } else {
            price_shift_bps(target_bid, 0.5).max(spec.next_price_above(target_bid))
        };

        let desired_bid = spec.floor_price(raw_bid.min(safe_bid_cap).min(passive_bid_touch_cap));
        let desired_ask = spec.ceil_price(
            raw_ask
                .max(safe_ask_floor)
                .max(passive_ask_touch_floor)
                .max(spec.next_price_above(desired_bid)),
        );

        let bid_stale_ceiling = price_shift_bps(bid_fair_anchor, -self.maker_fee_bps)
            .min(bid_fair_anchor);
        let ask_stale_floor = price_shift_bps(ask_fair_anchor, self.maker_fee_bps)
            .max(ask_fair_anchor);

        // 1. Pre-emptive adverse-move cancel check.
        if let Some(bid) = self.active_bid.as_mut() {
            match bid.cancel_sent_ns {
                None => {
                    let stale_above_fair = bid.price_e8 >= bid_stale_ceiling;
                    let adverse_bps =
                        ((bid.price_e8 - desired_bid) as f64 / target_mid_f64) * 10_000.0;
                    let bid_cushion_bps =
                        ((predicted_fair_e8 - bid.price_e8) as f64 / target_mid_f64) * 10_000.0;
                    let adverse_signal_breakout =
                        adverse_bid && bid_cushion_bps < 0.5 * half_spread_bps;
                    if stale_above_fair
                        || adverse_bps >= self.cfg.maker.adverse_cancel_bps
                        || adverse_signal_breakout
                        || inv_ratio >= 0.95
                    {
                        out_intents.push(cancel_intent(
                            bid.id,
                            self.cfg.maker.target_venue,
                            self.cfg.maker.symbol,
                            Side::Bid,
                            mono_ns,
                        ));
                        bid.cancel_sent_ns = Some(mono_ns);
                    }
                }
                Some(sent_ns) if mono_ns.saturating_sub(sent_ns) >= CANCEL_RETRY_TIMEOUT_NS => {
                    out_intents.push(cancel_intent(
                        bid.id,
                        self.cfg.maker.target_venue,
                        self.cfg.maker.symbol,
                        Side::Bid,
                        mono_ns,
                    ));
                    bid.cancel_sent_ns = Some(mono_ns);
                    self.cancel_retries = self.cancel_retries.saturating_add(1);
                }
                Some(_) => {}
            }
        }
        if let Some(ask) = self.active_ask.as_mut() {
            match ask.cancel_sent_ns {
                None => {
                    let stale_below_fair = ask.price_e8 <= ask_stale_floor;
                    let adverse_bps =
                        ((desired_ask - ask.price_e8) as f64 / target_mid_f64) * 10_000.0;
                    let ask_cushion_bps =
                        ((ask.price_e8 - predicted_fair_e8) as f64 / target_mid_f64) * 10_000.0;
                    let adverse_signal_breakout =
                        adverse_ask && ask_cushion_bps < 0.5 * half_spread_bps;
                    if stale_below_fair
                        || adverse_bps >= self.cfg.maker.adverse_cancel_bps
                        || adverse_signal_breakout
                        || inv_ratio <= -0.95
                    {
                        out_intents.push(cancel_intent(
                            ask.id,
                            self.cfg.maker.target_venue,
                            self.cfg.maker.symbol,
                            Side::Ask,
                            mono_ns,
                        ));
                        ask.cancel_sent_ns = Some(mono_ns);
                    }
                }
                Some(sent_ns) if mono_ns.saturating_sub(sent_ns) >= CANCEL_RETRY_TIMEOUT_NS => {
                    out_intents.push(cancel_intent(
                        ask.id,
                        self.cfg.maker.target_venue,
                        self.cfg.maker.symbol,
                        Side::Ask,
                        mono_ns,
                    ));
                    ask.cancel_sent_ns = Some(mono_ns);
                    self.cancel_retries = self.cancel_retries.saturating_add(1);
                }
                Some(_) => {}
            }
        }

        // 2. Passive Bid quoting / requoting.
        if inv_ratio < 0.95 && !adverse_bid {
            match self.active_bid.as_mut() {
                None => {
                    let cooled = (self.last_bid_quote_ns == 0
                        || mono_ns.saturating_sub(self.last_bid_quote_ns)
                            >= self.cfg.maker.min_requote_interval_ns)
                        && mono_ns >= self.bid_reject_backoff_until_ns;
                    if cooled
                        && desired_bid > 0
                        && desired_bid < target_ask
                        && desired_bid < bid_stale_ceiling
                        && let Some(qty) = compute_order_qty(
                            self.cfg.maker.fixed_qty,
                            self.cfg.maker.order_notional_e8,
                            desired_bid,
                            &spec,
                        )
                        && let Some(cid) = self.bookkeeper.alloc_id(Side::Bid)
                    {
                        self.active_bid = Some(ActiveQuote {
                            id: cid,
                            price_e8: desired_bid,
                            cancel_sent_ns: None,
                        });
                        self.last_bid_quote_ns = mono_ns;
                        out_intents.push(OrderIntent {
                            client_order_id: cid,
                            venue: self.cfg.maker.target_venue,
                            symbol: self.cfg.maker.symbol,
                            side: Side::Bid,
                            price: Price(desired_bid),
                            qty,
                            tif: TimeInForce::PostOnly,
                            reduce_only: false,
                            created_mono_ns: mono_ns,
                        });
                    }
                }
                Some(bid) if bid.cancel_sent_ns.is_none() => {
                    let drift_bps =
                        ((desired_bid - bid.price_e8).abs() as f64 / target_mid_f64) * 10_000.0;
                    if drift_bps >= self.cfg.maker.requote_threshold_bps
                        && mono_ns.saturating_sub(self.last_bid_quote_ns)
                            >= self.cfg.maker.min_requote_interval_ns
                    {
                        out_intents.push(cancel_intent(
                            bid.id,
                            self.cfg.maker.target_venue,
                            self.cfg.maker.symbol,
                            Side::Bid,
                            mono_ns,
                        ));
                        bid.cancel_sent_ns = Some(mono_ns);
                    }
                }
                Some(_) => {}
            }
        }

        // 3. Passive Ask quoting / requoting.
        if inv_ratio > -0.95 && !adverse_ask {
            match self.active_ask.as_mut() {
                None => {
                    let cooled = (self.last_ask_quote_ns == 0
                        || mono_ns.saturating_sub(self.last_ask_quote_ns)
                            >= self.cfg.maker.min_requote_interval_ns)
                        && mono_ns >= self.ask_reject_backoff_until_ns;
                    if cooled
                        && desired_ask > target_bid
                        && desired_ask > ask_stale_floor
                        && let Some(qty) = compute_order_qty(
                            self.cfg.maker.fixed_qty,
                            self.cfg.maker.order_notional_e8,
                            desired_ask,
                            &spec,
                        )
                        && let Some(cid) = self.bookkeeper.alloc_id(Side::Ask)
                    {
                        self.active_ask = Some(ActiveQuote {
                            id: cid,
                            price_e8: desired_ask,
                            cancel_sent_ns: None,
                        });
                        self.last_ask_quote_ns = mono_ns;
                        out_intents.push(OrderIntent {
                            client_order_id: cid,
                            venue: self.cfg.maker.target_venue,
                            symbol: self.cfg.maker.symbol,
                            side: Side::Ask,
                            price: Price(desired_ask),
                            qty,
                            tif: TimeInForce::PostOnly,
                            reduce_only: false,
                            created_mono_ns: mono_ns,
                        });
                    }
                }
                Some(ask) if ask.cancel_sent_ns.is_none() => {
                    let drift_bps =
                        ((desired_ask - ask.price_e8).abs() as f64 / target_mid_f64) * 10_000.0;
                    if drift_bps >= self.cfg.maker.requote_threshold_bps
                        && mono_ns.saturating_sub(self.last_ask_quote_ns)
                            >= self.cfg.maker.min_requote_interval_ns
                    {
                        out_intents.push(cancel_intent(
                            ask.id,
                            self.cfg.maker.target_venue,
                            self.cfg.maker.symbol,
                            Side::Ask,
                            mono_ns,
                        ));
                        ask.cancel_sent_ns = Some(mono_ns);
                    }
                }
                Some(_) => {}
            }
        }
    }

    fn on_execution_report(&mut self, report: &ExecutionReport) {
        self.bookkeeper.on_report(report, self.last_mono_ns);
        if report.status.is_terminal() {
            let reject_backoff = self.cfg.maker.min_requote_interval_ns.saturating_mul(4);
            if self
                .active_bid
                .is_some_and(|b| b.id == report.client_order_id)
            {
                if report.status == mm_core::OrderStatus::Rejected {
                    self.bid_reject_backoff_until_ns =
                        self.last_mono_ns.saturating_add(reject_backoff);
                }
                self.active_bid = None;
            }
            if self
                .active_ask
                .is_some_and(|a| a.id == report.client_order_id)
            {
                if report.status == mm_core::OrderStatus::Rejected {
                    self.ask_reject_backoff_until_ns =
                        self.last_mono_ns.saturating_add(reject_backoff);
                }
                self.active_ask = None;
            }
        }
    }
}

/// Configuration for [`StackedSignalTaker`].
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct StackedSignalTakerConfig {
    pub taker: LeadLagTakerConfig,
    /// Linear multiplier applied to the model's predicted forward return (bps).
    pub signal_scale: f64,
    /// Maximum missing optional model terms tolerated before failing closed (default `0`).
    #[serde(default)]
    pub max_missing_features: u16,
    /// Optional explicit hold-horizon override (ns). When `None` (default), [`StackedSignalTaker::try_new`]
    /// sets `taker.max_hold_ns` from `evaluator.primary_horizon_ms()`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_hold_ns_override: Option<u64>,
}

impl StackedSignalTakerConfig {
    pub fn for_target(target_venue: VenueId, symbol: SymbolId) -> Self {
        Self {
            taker: LeadLagTakerConfig::for_target(target_venue, symbol),
            signal_scale: 1.0,
            max_missing_features: 0,
            max_hold_ns_override: None,
        }
    }
}

/// Aggressive `IOC` taker + passive `PostOnly` exit strategy driven by a compiled
/// [`StackedSignalEvaluator`] loaded from a [`SignalModelArtifact`].
pub struct StackedSignalTaker {
    cfg: StackedSignalTakerConfig,
    maker_fee_bps: f64,
    taker_fee_bps: f64,
    evaluator: StackedSignalEvaluator,
    tracker: OnlineSignalFeatureTracker,
    fv: FairValueEstimator,
    bookkeeper: StrategyBookkeeper,
    target_book: TargetBookTracker,
    target_bbo: Option<(i64, i64)>,
    in_flight_ioc: Option<InFlightIoc>,
    active_exit: Option<ActiveExit>,
    last_exit_quote_ns: u64,
    last_forced_ioc_ns: u64,
    last_entry_ns: u64,
    last_target_event_mono_ns: u64,
    cancel_retries: u64,
    ioc_timeouts: u64,
    regime_gate_blocks: u64,
    missing_feature_blocks: u64,
    missing_feature_terms_total: u64,
    last_mono_ns: u64,
}

impl StackedSignalTaker {
    pub fn try_new(
        mut cfg: StackedSignalTakerConfig,
        artifact: &SignalModelArtifact,
    ) -> Result<Self, SignalModelError> {
        if artifact.target_venue != cfg.taker.target_venue {
            return Err(SignalModelError::VenueMismatch {
                model_venue: artifact.target_venue,
                expected_venue: cfg.taker.target_venue,
            });
        }
        let evaluator = StackedSignalEvaluator::try_from_artifact(artifact)?;
        // Derive default hold horizon directly from the trained model's primary horizon.
        let model_horizon_ns = evaluator.primary_horizon_ms().saturating_mul(1_000_000);
        cfg.taker.max_hold_ns = cfg.max_hold_ns_override.unwrap_or(model_horizon_ns);

        let fees = cfg.taker.target_venue.default_retail_fees();
        let fv = if evaluator.uses_leader_features() {
            build_fair_value(cfg.taker.target_venue)
        } else {
            let mut fv_cfg = FairValueConfig::for_target(cfg.taker.target_venue);
            fv_cfg.min_fresh_venues = 1;
            fv_cfg.lead_lag_horizon_ms = None;
            FairValueEstimator::new(fv_cfg).expect("single-venue FairValueConfig is valid")
        };
        let tracker = OnlineSignalFeatureTracker::from_artifact(artifact, cfg.taker.symbol)?;
        Ok(Self {
            cfg,
            maker_fee_bps: fees.maker_bps.max(0.0),
            taker_fee_bps: fees.taker_bps.max(0.0),
            evaluator,
            tracker,
            fv,
            bookkeeper: StrategyBookkeeper::new(),
            target_book: TargetBookTracker::default(),
            target_bbo: None,
            in_flight_ioc: None,
            active_exit: None,
            last_exit_quote_ns: 0,
            last_forced_ioc_ns: 0,
            last_entry_ns: 0,
            last_target_event_mono_ns: 0,
            cancel_retries: 0,
            ioc_timeouts: 0,
            regime_gate_blocks: 0,
            missing_feature_blocks: 0,
            missing_feature_terms_total: 0,
            last_mono_ns: 0,
        })
    }

    pub fn evaluator(&self) -> &StackedSignalEvaluator {
        &self.evaluator
    }

    pub fn effective_max_hold_ns(&self) -> u64 {
        self.cfg.taker.max_hold_ns
    }

    pub fn regime_gate_blocks(&self) -> u64 {
        self.regime_gate_blocks
    }

    pub fn missing_feature_blocks(&self) -> u64 {
        self.missing_feature_blocks
    }

    pub fn missing_feature_terms_total(&self) -> u64 {
        self.missing_feature_terms_total
    }

    pub fn tracker_diagnostics(&self) -> OnlineTrackerDiagnostics {
        self.tracker.diagnostics()
    }
}

impl Strategy for StackedSignalTaker {
    fn name(&self) -> &str {
        "stacked-signal-taker"
    }

    fn on_event(&mut self, event: &NormalizedEvent, out_intents: &mut Vec<OrderIntent>) {
        if event.symbol != self.cfg.taker.symbol {
            return;
        }
        let (mono_ns, _wall_ns) = event_timestamps(event);
        self.last_mono_ns = self.last_mono_ns.max(mono_ns);

        if event.venue == self.cfg.taker.target_venue {
            if !matches!(event.payload, MarketEvent::FeedStatus { .. }) {
                self.last_target_event_mono_ns = self.last_target_event_mono_ns.max(mono_ns);
            }
            if let Some(bbo) = self.target_book.update(event) {
                self.target_bbo = Some(bbo);
            }
        }

        self.tracker.on_event(event, mono_ns);
        let est = self.fv.on_event(event);
        let Some((target_bid, target_ask)) = self.target_bbo else {
            return;
        };
        if check_in_flight_ioc(
            self.cfg.taker.target_venue,
            &mut self.in_flight_ioc,
            &mut self.ioc_timeouts,
            mono_ns,
        ) {
            return;
        }

        let pos = self.bookkeeper.position_qty_e8;
        if pos != 0 {
            let fair_mid_opt = est.map(|e| e.fair_mid_e8).filter(|&px| px > 0);
            drive_passive_or_forced_exit(
                self.cfg.taker.target_venue,
                self.cfg.taker.symbol,
                &self.cfg.taker.instrument,
                target_bid,
                target_ask,
                fair_mid_opt,
                self.cfg.taker.max_hold_ns,
                self.cfg.taker.stop_loss_bps,
                self.cfg.taker.exit_threshold_bps,
                mono_ns,
                &mut self.bookkeeper,
                &mut self.in_flight_ioc,
                &mut self.active_exit,
                &mut self.last_exit_quote_ns,
                &mut self.last_forced_ioc_ns,
                &mut self.cancel_retries,
                out_intents,
            );
            return;
        }

        if let Some(exit) = self.active_exit.as_mut() {
            match exit.cancel_sent_ns {
                None => {
                    out_intents.push(cancel_intent(
                        exit.id,
                        self.cfg.taker.target_venue,
                        self.cfg.taker.symbol,
                        exit.side,
                        mono_ns,
                    ));
                    exit.cancel_sent_ns = Some(mono_ns);
                    exit.cancel_attempts = 1;
                    return;
                }
                Some(sent_ns) if mono_ns.saturating_sub(sent_ns) < CANCEL_RETRY_TIMEOUT_NS => {
                    return;
                }
                Some(_) if exit.cancel_attempts < MAX_FORCED_CANCEL_ATTEMPTS => {
                    out_intents.push(cancel_intent(
                        exit.id,
                        self.cfg.taker.target_venue,
                        self.cfg.taker.symbol,
                        exit.side,
                        mono_ns,
                    ));
                    exit.cancel_sent_ns = Some(mono_ns);
                    exit.cancel_attempts = exit.cancel_attempts.saturating_add(1);
                    self.cancel_retries = self.cancel_retries.saturating_add(1);
                    return;
                }
                Some(_) => {
                    self.active_exit = None;
                    self.cancel_retries = self.cancel_retries.saturating_add(1);
                }
            }
        }

        let Some(est) = est else {
            return;
        };
        let fair_mid = est.fair_mid_e8;
        if fair_mid <= 0 {
            return;
        }

        let cooled = self.last_entry_ns == 0
            || mono_ns.saturating_sub(self.last_entry_ns) >= self.cfg.taker.cooldown_ns;
        if !cooled {
            return;
        }
        let min_fresh = if self.evaluator.uses_leader_features() {
            self.cfg.taker.min_fresh_venues.min(2)
        } else {
            1
        };
        if est.fresh_venue_count < min_fresh {
            return;
        }
        let target_wire_lag_ns = self
            .fv
            .venue_state(self.cfg.taker.target_venue)
            .map_or(0, |s| s.bbo_wire_lag.excess_ns);
        let target_stale = self.last_target_event_mono_ns == 0
            || mono_ns.saturating_sub(self.last_target_event_mono_ns)
                > DEFAULT_MAX_TARGET_STALENESS_NS;
        if target_stale
            || target_wire_lag_ns > self.cfg.taker.max_target_wire_lag_ns
            || est.target_bias_bps.abs() > DEFAULT_TAKER_MAX_TARGET_BIAS_BPS
            || (self.evaluator.uses_leader_features()
                && is_leader_bias_saturated(&self.fv, self.cfg.taker.target_venue))
        {
            return;
        }

        let Some(snap) = self.tracker.snapshot(mono_ns) else {
            return;
        };
        let pred_ret_bps = match self.evaluator.predict(&snap) {
            SignalPrediction::Ready {
                predicted_return_bps,
                missing_features,
            } => {
                if missing_features > 0 {
                    self.missing_feature_terms_total = self
                        .missing_feature_terms_total
                        .saturating_add(missing_features as u64);
                }
                if missing_features > self.cfg.max_missing_features {
                    self.missing_feature_blocks = self.missing_feature_blocks.saturating_add(1);
                    return;
                }
                (predicted_return_bps * self.cfg.signal_scale).clamp(-100.0, 100.0)
            }
            SignalPrediction::Gated(_) | SignalPrediction::Invalid => {
                self.regime_gate_blocks = self.regime_gate_blocks.saturating_add(1);
                return;
            }
        };

        let target_mid_e8 = ((target_bid as i128 + target_ask as i128) / 2) as i64;
        if target_mid_e8 <= 0 {
            return;
        }
        let target_spread_bps =
            (((target_ask - target_bid) as f64) / (target_mid_e8 as f64) * 10_000.0).max(0.0);
        if target_spread_bps > self.cfg.taker.max_target_spread_bps {
            return;
        }

        let passive_exit_req_bps = self.taker_fee_bps
            + self.maker_fee_bps
            + 0.5 * target_spread_bps
            + est.uncertainty_bps
            + 1.5;
        let round_trip_taker_floor_bps = 2.0 * self.taker_fee_bps + 1.5;
        let required_edge_bps = self
            .cfg
            .taker
            .entry_threshold_bps
            .max(passive_exit_req_bps)
            .max(round_trip_taker_floor_bps);

        let predicted_mid = price_shift_bps(target_mid_e8, pred_ret_bps);
        let buy_net_signal_bps = pred_ret_bps - 0.5 * target_spread_bps;
        let sell_net_signal_bps = -pred_ret_bps - 0.5 * target_spread_bps;

        if buy_net_signal_bps > required_edge_bps
            && self.cfg.taker.order_notional_e8 <= self.cfg.taker.max_position_notional_e8
            && let Some(qty) = compute_order_qty(
                self.cfg.taker.fixed_qty,
                self.cfg.taker.order_notional_e8,
                target_ask,
                &self.cfg.taker.instrument,
            )
            && let Some(limit_px) = cap_entry_buy_limit_px(
                target_ask,
                predicted_mid,
                required_edge_bps,
                &self.cfg.taker.instrument,
            )
            && let Some(cid) = self.bookkeeper.alloc_id(Side::Bid)
        {
            self.in_flight_ioc = Some(InFlightIoc {
                id: cid,
                sent_ns: mono_ns,
            });
            self.last_entry_ns = mono_ns;
            out_intents.push(OrderIntent {
                client_order_id: cid,
                venue: self.cfg.taker.target_venue,
                symbol: self.cfg.taker.symbol,
                side: Side::Bid,
                price: Price(limit_px),
                qty,
                tif: TimeInForce::Ioc,
                reduce_only: false,
                created_mono_ns: mono_ns,
            });
        } else if sell_net_signal_bps > required_edge_bps
            && self.cfg.taker.order_notional_e8 <= self.cfg.taker.max_position_notional_e8
            && let Some(qty) = compute_order_qty(
                self.cfg.taker.fixed_qty,
                self.cfg.taker.order_notional_e8,
                target_bid,
                &self.cfg.taker.instrument,
            )
            && let Some(limit_px) = cap_entry_sell_limit_px(
                target_bid,
                predicted_mid,
                required_edge_bps,
                &self.cfg.taker.instrument,
            )
            && let Some(cid) = self.bookkeeper.alloc_id(Side::Ask)
        {
            self.in_flight_ioc = Some(InFlightIoc {
                id: cid,
                sent_ns: mono_ns,
            });
            self.last_entry_ns = mono_ns;
            out_intents.push(OrderIntent {
                client_order_id: cid,
                venue: self.cfg.taker.target_venue,
                symbol: self.cfg.taker.symbol,
                side: Side::Ask,
                price: Price(limit_px),
                qty,
                tif: TimeInForce::Ioc,
                reduce_only: false,
                created_mono_ns: mono_ns,
            });
        }
    }

    fn on_execution_report(&mut self, report: &ExecutionReport) {
        self.bookkeeper.on_report(report, self.last_mono_ns);
        if report.status.is_terminal() {
            if self
                .in_flight_ioc
                .is_some_and(|i| i.id == report.client_order_id)
            {
                self.in_flight_ioc = None;
            }
            if self
                .active_exit
                .is_some_and(|e| e.id == report.client_order_id)
            {
                self.active_exit = None;
            }
        }
        if self.bookkeeper.position_qty_e8 == 0 {
            self.last_exit_quote_ns = 0;
            self.last_forced_ioc_ns = 0;
        }
    }
}

/// Factory for constructing baseline and stacked-signal research strategies by canonical name.
pub struct StrategyFactory;

impl StrategyFactory {
    /// Canonical standalone strategy names (require no external model file).
    pub const AVAILABLE: &'static [&'static str] = &[
        "lead-lag-maker",
        "lead-lag-taker",
        "mean-reversion-fade",
    ];

    /// Constructs a boxed [`Strategy`] for `target_venue` and `symbol_id` whose orders are
    /// rounded onto `instrument`'s tick / lot grid. Fails closed with [`ReplayError::ModelRequired`]
    /// if a model-backed strategy is requested without a [`SignalModelArtifact`].
    pub fn build_strategy(
        name: &str,
        target_venue: VenueId,
        symbol_id: SymbolId,
        instrument: InstrumentSpec,
    ) -> Result<Box<dyn Strategy>, ReplayError> {
        Self::build_strategy_with_config(
            name,
            target_venue,
            symbol_id,
            StrategyBuildConfig {
                instrument,
                signal_model: None,
            },
        )
    }

    /// Constructs a boxed [`Strategy`] from a typed [`StrategyKind`] and [`StrategyBuildConfig`].
    pub fn build_strategy_from_kind(
        kind: StrategyKind,
        target_venue: VenueId,
        symbol_id: SymbolId,
        cfg: StrategyBuildConfig,
    ) -> Result<Box<dyn Strategy>, ReplayError> {
        let instrument = cfg.instrument;
        match kind {
            StrategyKind::LeadLagMaker => {
                Ok(Box::new(CrossVenueLeadLagMaker::new(LeadLagMakerConfig {
                    instrument,
                    ..LeadLagMakerConfig::for_target(target_venue, symbol_id)
                })))
            }
            StrategyKind::LeadLagTaker => {
                Ok(Box::new(CrossVenueLeadLagTaker::new(LeadLagTakerConfig {
                    instrument,
                    ..LeadLagTakerConfig::for_target(target_venue, symbol_id)
                })))
            }
            StrategyKind::MeanReversionFade => {
                Ok(Box::new(MeanReversionFade::new(MeanReversionFadeConfig {
                    instrument,
                    ..MeanReversionFadeConfig::for_target(target_venue, symbol_id)
                })))
            }
            StrategyKind::StackedSignalMaker => {
                let model = cfg
                    .signal_model
                    .ok_or_else(|| ReplayError::ModelRequired(kind.as_str().to_string()))?;
                let mut strat_cfg = StackedSignalMakerConfig::for_target(target_venue, symbol_id);
                strat_cfg.maker.instrument = instrument;
                Ok(Box::new(StackedSignalMaker::try_new(strat_cfg, &model)?))
            }
            StrategyKind::StackedSignalTaker => {
                let model = cfg
                    .signal_model
                    .ok_or_else(|| ReplayError::ModelRequired(kind.as_str().to_string()))?;
                let mut strat_cfg = StackedSignalTakerConfig::for_target(target_venue, symbol_id);
                strat_cfg.taker.instrument = instrument;
                Ok(Box::new(StackedSignalTaker::try_new(strat_cfg, &model)?))
            }
        }
    }

    /// Constructs a boxed [`Strategy`] by canonical name with full [`StrategyBuildConfig`].
    pub fn build_strategy_with_config(
        name: &str,
        target_venue: VenueId,
        symbol_id: SymbolId,
        cfg: StrategyBuildConfig,
    ) -> Result<Box<dyn Strategy>, ReplayError> {
        let kind: StrategyKind = name.parse()?;
        Self::build_strategy_from_kind(kind, target_venue, symbol_id, cfg)
    }
}

/// Convenience free-function wrapper around [`StrategyFactory::build_strategy`].
pub fn build_strategy(
    name: &str,
    target_venue: VenueId,
    symbol_id: SymbolId,
    instrument: InstrumentSpec,
) -> Result<Box<dyn Strategy>, ReplayError> {
    StrategyFactory::build_strategy(name, target_venue, symbol_id, instrument)
}

/// Convenience free-function wrapper around [`StrategyFactory::build_strategy_with_config`].
pub fn build_strategy_with_config(
    name: &str,
    target_venue: VenueId,
    symbol_id: SymbolId,
    cfg: StrategyBuildConfig,
) -> Result<Box<dyn Strategy>, ReplayError> {
    StrategyFactory::build_strategy_with_config(name, target_venue, symbol_id, cfg)
}
