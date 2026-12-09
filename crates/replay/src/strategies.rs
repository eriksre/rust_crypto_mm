use std::collections::BTreeMap;

use mm_core::{
    ClientOrderId, ExecutionReport, L2Book, MarketEvent, NormalizedEvent, OrderIntent, Price, Qty,
    SCALE, Side, Strategy, SymbolId, TimeInForce, VenueId,
};
use mm_pricing::{FairValueConfig, FairValueEstimator, FeatureConfig, FeatureExtractor};
use serde::{Deserialize, Serialize};

use crate::engine::ReplayError;
use crate::sim::{cancel_intent, event_timestamps};

const SCALE_I128: i128 = SCALE as i128;
const DEFAULT_ORDER_NOTIONAL_E8: i128 = 100 * SCALE_I128;
const DEFAULT_MAKER_MAX_POS_E8: i128 = 500 * SCALE_I128;
const DEFAULT_TAKER_MAX_POS_E8: i128 = 400 * SCALE_I128;
const TARGET_VENUE_FV_WEIGHT: f64 = 0.15;

#[derive(Debug, Clone, Copy)]
struct TrackedOrder {
    side: Side,
    last_filled_raw: i64,
}

/// Shared deterministic position & order-fill delta tracker updated solely from [`ExecutionReport`].
#[derive(Debug, Default)]
struct StrategyBookkeeper {
    next_cid: u64,
    orders: BTreeMap<ClientOrderId, TrackedOrder>,
    position_qty_e8: i128,
    position_opened_mono_ns: Option<u64>,
}

impl StrategyBookkeeper {
    fn new() -> Self {
        Self {
            next_cid: 1,
            orders: BTreeMap::new(),
            position_qty_e8: 0,
            position_opened_mono_ns: None,
        }
    }

    fn alloc_id(&mut self, side: Side) -> ClientOrderId {
        let id = ClientOrderId(self.next_cid);
        self.next_cid += 1;
        self.orders.insert(
            id,
            TrackedOrder {
                side,
                last_filled_raw: 0,
            },
        );
        id
    }

    fn on_report(&mut self, report: &ExecutionReport, now_mono_ns: u64) -> Option<Side> {
        let tracked = self.orders.get_mut(&report.client_order_id)?;
        let side = tracked.side;
        let delta = report.filled_qty.raw().saturating_sub(tracked.last_filled_raw);
        if delta > 0 {
            tracked.last_filled_raw = report.filled_qty.raw();
            let old_pos = self.position_qty_e8;
            let signed_delta = match side {
                Side::Bid => delta as i128,
                Side::Ask => -(delta as i128),
            };
            let new_pos = old_pos.saturating_add(signed_delta);
            self.position_qty_e8 = new_pos;
            if new_pos == 0 {
                self.position_opened_mono_ns = None;
            } else if old_pos == 0 || old_pos.signum() != new_pos.signum() {
                self.position_opened_mono_ns = Some(now_mono_ns);
            }
        }
        if report.status.is_terminal() {
            self.orders.remove(&report.client_order_id);
        }
        Some(side)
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

fn compute_order_qty(fixed_qty: Option<Qty>, order_notional_e8: i128, price_e8: i64) -> Option<Qty> {
    if let Some(q) = fixed_qty {
        return q.is_positive().then_some(q);
    }
    if price_e8 <= 0 || order_notional_e8 <= 0 {
        return None;
    }
    let raw = order_notional_e8.checked_mul(SCALE_I128)? / (price_e8 as i128);
    if raw <= 0 {
        return None;
    }
    Some(Qty(raw.min(i64::MAX as i128) as i64))
}

/// Maintains per-`(VenueId, SymbolId)` L2 books so strategies continuously track BBO across
/// `Bbo`, `BookSnapshot`, and `BookDelta` feeds (including delta-only venues like Lighter/Bybit).
#[derive(Debug, Default)]
struct BboBookCache {
    books: BTreeMap<(VenueId, SymbolId), L2Book<10>>,
}

impl BboBookCache {
    fn update(&mut self, event: &NormalizedEvent) -> Option<(i64, i64)> {
        let key = (event.venue, event.symbol);
        match &event.payload {
            MarketEvent::Bbo {
                bid_px, ask_px, ..
            } if *bid_px > 0 && *ask_px > 0 && bid_px <= ask_px => Some((*bid_px, *ask_px)),
            MarketEvent::BookSnapshot { bids, asks } => {
                let book = self.books.entry(key).or_default();
                book.apply_snapshot(bids, asks, event.seq);
                if !book.is_crossed() {
                    book.bbo().map(|(b, a)| (b.price, a.price))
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
                let book = self.books.entry(key).or_default();
                book.apply_delta(*side, *price, *qty, event.seq);
                if *is_last_in_batch && !book.is_crossed() {
                    book.bbo().map(|(b, a)| (b.price, a.price))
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

#[derive(Debug, Clone, Copy)]
struct ActiveQuote {
    id: ClientOrderId,
    price_e8: i64,
    cancel_sent: bool,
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
    /// Minimum passive half-spread around reservation price in bps.
    pub min_half_spread_bps: f64,
    /// Linear inventory skew strength in bps at 100% of `max_position_notional_e8`.
    pub inventory_skew_bps: f64,
    /// Adverse fair-value move threshold in bps triggering immediate cancel bypass.
    pub adverse_cancel_bps: f64,
    /// Price drift threshold in bps before replacing a live resting quote.
    pub requote_threshold_bps: f64,
    /// Minimum nanoseconds between normal (non-adverse) quote refreshes per side.
    pub min_requote_interval_ns: u64,
}

impl LeadLagMakerConfig {
    pub fn for_target(target_venue: VenueId, symbol: SymbolId) -> Self {
        Self {
            target_venue,
            symbol,
            order_notional_e8: DEFAULT_ORDER_NOTIONAL_E8,
            fixed_qty: None,
            max_position_notional_e8: DEFAULT_MAKER_MAX_POS_E8,
            min_half_spread_bps: 3.0,
            inventory_skew_bps: 2.5,
            adverse_cancel_bps: 1.5,
            requote_threshold_bps: 1.5,
            min_requote_interval_ns: 50_000_000, // 50ms
        }
    }
}

/// Passive cross-venue lead-lag market maker quoting `PostOnly` bid/ask around
/// [`FairValueEstimator`] on a target long-tail venue with inventory skew, minimum
/// half-spread, volatility widening, and instant adverse-move cancels.
pub struct CrossVenueLeadLagMaker {
    cfg: LeadLagMakerConfig,
    fv: FairValueEstimator,
    features: FeatureExtractor,
    bookkeeper: StrategyBookkeeper,
    books: BboBookCache,
    target_bbo: Option<(i64, i64)>,
    active_bid: Option<ActiveQuote>,
    active_ask: Option<ActiveQuote>,
    last_bid_quote_ns: u64,
    last_ask_quote_ns: u64,
    last_mono_ns: u64,
}

impl CrossVenueLeadLagMaker {
    pub fn new(cfg: LeadLagMakerConfig) -> Self {
        let fv = build_fair_value(cfg.target_venue);
        let features = build_feature_extractor(cfg.target_venue);
        Self {
            cfg,
            fv,
            features,
            bookkeeper: StrategyBookkeeper::new(),
            books: BboBookCache::default(),
            target_bbo: None,
            active_bid: None,
            active_ask: None,
            last_bid_quote_ns: 0,
            last_ask_quote_ns: 0,
            last_mono_ns: 0,
        }
    }

    pub fn config(&self) -> &LeadLagMakerConfig {
        &self.cfg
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

        if event.venue == self.cfg.target_venue
            && let Some(bbo) = self.books.update(event)
        {
            self.target_bbo = Some(bbo);
        }

        let _ = self.features.on_event(event);
        let Some(est) = self.fv.on_event(event) else {
            return;
        };
        let Some((target_bid, target_ask)) = self.target_bbo else {
            return;
        };
        let fair_mid_e8 = est.fair_mid_e8;
        if fair_mid_e8 <= 0 {
            return;
        }
        let fair_mid_f64 = fair_mid_e8 as f64;

        // Inventory skew: positive inventory shifts reservation price DOWN (eager to sell, cautious to buy).
        let pos_notional_e8 = (self.bookkeeper.position_qty_e8 * (fair_mid_e8 as i128)) / SCALE_I128;
        let max_pos = self.cfg.max_position_notional_e8.max(1) as f64;
        let inv_ratio = ((pos_notional_e8 as f64) / max_pos).clamp(-1.0, 1.0);
        let skew_bps = inv_ratio * self.cfg.inventory_skew_bps;
        let reservation_e8 = price_shift_bps(fair_mid_e8, -skew_bps);

        let vol_bps = self
            .features
            .snapshot(self.cfg.target_venue, self.cfg.symbol, mono_ns)
            .map_or(0.0, |s| s.realized_vol_ewma_bps);
        let half_spread_bps = self
            .cfg
            .min_half_spread_bps
            .max(0.5 * est.uncertainty_bps)
            .max(0.25 * vol_bps)
            .min(50.0);

        let raw_bid = price_shift_bps(reservation_e8, -half_spread_bps);
        let raw_ask = price_shift_bps(reservation_e8, half_spread_bps);
        let desired_bid = raw_bid.min(target_ask.saturating_sub(1)).max(1);
        let desired_ask = raw_ask.max(target_bid.saturating_add(1)).max(desired_bid + 1);

        // 1. Instant adverse-move cancel check (bypasses requote interval!).
        if let Some(bid) = self.active_bid.as_mut()
            && !bid.cancel_sent
        {
            let stale_above_fair = bid.price_e8 >= fair_mid_e8;
            let adverse_bps = ((bid.price_e8 - desired_bid) as f64 / fair_mid_f64) * 10_000.0;
            if stale_above_fair || adverse_bps >= self.cfg.adverse_cancel_bps {
                out_intents.push(cancel_intent(
                    bid.id,
                    self.cfg.target_venue,
                    self.cfg.symbol,
                    Side::Bid,
                    mono_ns,
                ));
                bid.cancel_sent = true;
            }
        }
        if let Some(ask) = self.active_ask.as_mut()
            && !ask.cancel_sent
        {
            let stale_below_fair = ask.price_e8 <= fair_mid_e8;
            let adverse_bps = ((desired_ask - ask.price_e8) as f64 / fair_mid_f64) * 10_000.0;
            if stale_below_fair || adverse_bps >= self.cfg.adverse_cancel_bps {
                out_intents.push(cancel_intent(
                    ask.id,
                    self.cfg.target_venue,
                    self.cfg.symbol,
                    Side::Ask,
                    mono_ns,
                ));
                ask.cancel_sent = true;
            }
        }

        // 2. Normal passive Bid quoting / requoting.
        if inv_ratio < 0.95 {
            match self.active_bid.as_mut() {
                None => {
                    let cooled = self.last_bid_quote_ns == 0
                        || mono_ns.saturating_sub(self.last_bid_quote_ns)
                            >= self.cfg.min_requote_interval_ns;
                    if cooled
                        && desired_bid < target_ask
                        && let Some(qty) = compute_order_qty(
                            self.cfg.fixed_qty,
                            self.cfg.order_notional_e8,
                            desired_bid,
                        )
                    {
                        let cid = self.bookkeeper.alloc_id(Side::Bid);
                        self.active_bid = Some(ActiveQuote {
                            id: cid,
                            price_e8: desired_bid,
                            cancel_sent: false,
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
                Some(bid) if !bid.cancel_sent => {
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
                        bid.cancel_sent = true;
                    }
                }
                Some(_) => {}
            }
        }

        // 3. Normal passive Ask quoting / requoting.
        if inv_ratio > -0.95 {
            match self.active_ask.as_mut() {
                None => {
                    let cooled = self.last_ask_quote_ns == 0
                        || mono_ns.saturating_sub(self.last_ask_quote_ns)
                            >= self.cfg.min_requote_interval_ns;
                    if cooled
                        && desired_ask > target_bid
                        && let Some(qty) = compute_order_qty(
                            self.cfg.fixed_qty,
                            self.cfg.order_notional_e8,
                            desired_ask,
                        )
                    {
                        let cid = self.bookkeeper.alloc_id(Side::Ask);
                        self.active_ask = Some(ActiveQuote {
                            id: cid,
                            price_e8: desired_ask,
                            cancel_sent: false,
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
                Some(ask) if !ask.cancel_sent => {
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
                        ask.cancel_sent = true;
                    }
                }
                Some(_) => {}
            }
        }
    }

    fn on_execution_report(&mut self, report: &ExecutionReport) {
        self.bookkeeper.on_report(report, self.last_mono_ns);
        if report.status.is_terminal() {
            if self
                .active_bid
                .is_some_and(|b| b.id == report.client_order_id)
            {
                self.active_bid = None;
            }
            if self
                .active_ask
                .is_some_and(|a| a.id == report.client_order_id)
            {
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
    /// Convergence threshold in bps at which open directional inventory is closed.
    pub exit_threshold_bps: f64,
    /// Minimum nanoseconds between consecutive entry orders.
    pub cooldown_ns: u64,
    /// Maximum hold duration in nanoseconds before flattening open position.
    pub max_hold_ns: u64,
}

impl LeadLagTakerConfig {
    pub fn for_target(target_venue: VenueId, symbol: SymbolId) -> Self {
        let taker_fee = target_venue.default_retail_fees().taker_bps.max(0.0);
        Self {
            target_venue,
            symbol,
            order_notional_e8: DEFAULT_ORDER_NOTIONAL_E8,
            fixed_qty: None,
            max_position_notional_e8: DEFAULT_TAKER_MAX_POS_E8,
            entry_threshold_bps: taker_fee + 3.0,
            exit_threshold_bps: 1.0,
            cooldown_ns: 150_000_000, // 150ms
            max_hold_ns: 5_000_000_000, // 5s
        }
    }
}

/// Aggressive cross-venue lead-lag sniper firing `IOC` taker orders only when leader
/// consensus diverges from target venue BBO by `> entry_threshold_bps` (covering fees + buffer),
/// with cooldown, position caps, and catch-up / timeout exit.
pub struct CrossVenueLeadLagTaker {
    cfg: LeadLagTakerConfig,
    fv: FairValueEstimator,
    features: FeatureExtractor,
    bookkeeper: StrategyBookkeeper,
    books: BboBookCache,
    target_bbo: Option<(i64, i64)>,
    in_flight: Option<ClientOrderId>,
    last_entry_ns: u64,
    last_mono_ns: u64,
}

impl CrossVenueLeadLagTaker {
    pub fn new(cfg: LeadLagTakerConfig) -> Self {
        let fv = build_fair_value(cfg.target_venue);
        let features = build_feature_extractor(cfg.target_venue);
        Self {
            cfg,
            fv,
            features,
            bookkeeper: StrategyBookkeeper::new(),
            books: BboBookCache::default(),
            target_bbo: None,
            in_flight: None,
            last_entry_ns: 0,
            last_mono_ns: 0,
        }
    }

    pub fn config(&self) -> &LeadLagTakerConfig {
        &self.cfg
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

        if event.venue == self.cfg.target_venue
            && let Some(bbo) = self.books.update(event)
        {
            self.target_bbo = Some(bbo);
        }

        let _ = self.features.on_event(event);
        let Some(est) = self.fv.on_event(event) else {
            return;
        };
        let Some((target_bid, target_ask)) = self.target_bbo else {
            return;
        };
        if self.in_flight.is_some() || est.fair_mid_e8 <= 0 {
            return;
        }

        let fair_mid = est.fair_mid_e8;
        let fair_f64 = fair_mid as f64;
        let pos = self.bookkeeper.position_qty_e8;

        // 1. Exit / flatten check when holding inventory.
        if pos != 0 {
            let held_ns = self
                .bookkeeper
                .position_opened_mono_ns
                .map_or(0, |t0| mono_ns.saturating_sub(t0));
            let timed_out = held_ns >= self.cfg.max_hold_ns;

            if pos > 0 {
                let rem_edge_bps = ((fair_f64 - target_bid as f64) / fair_f64) * 10_000.0;
                if timed_out || rem_edge_bps <= self.cfg.exit_threshold_bps {
                    let qty = Qty(pos.min(i64::MAX as i128) as i64);
                    // Allow marketable crossing at current target_bid (or slightly below on timeout).
                    let limit_px = if timed_out {
                        price_shift_bps(target_bid, -10.0).max(1)
                    } else {
                        target_bid
                    };
                    let cid = self.bookkeeper.alloc_id(Side::Ask);
                    self.in_flight = Some(cid);
                    out_intents.push(OrderIntent {
                        client_order_id: cid,
                        venue: self.cfg.target_venue,
                        symbol: self.cfg.symbol,
                        side: Side::Ask,
                        price: Price(limit_px),
                        qty,
                        tif: TimeInForce::Ioc,
                        reduce_only: true,
                        created_mono_ns: mono_ns,
                    });
                    return;
                }
            } else {
                let rem_edge_bps = ((target_ask as f64 - fair_f64) / fair_f64) * 10_000.0;
                if timed_out || rem_edge_bps <= self.cfg.exit_threshold_bps {
                    let qty = Qty(pos.abs().min(i64::MAX as i128) as i64);
                    let limit_px = if timed_out {
                        price_shift_bps(target_ask, 10.0)
                    } else {
                        target_ask
                    };
                    let cid = self.bookkeeper.alloc_id(Side::Bid);
                    self.in_flight = Some(cid);
                    out_intents.push(OrderIntent {
                        client_order_id: cid,
                        venue: self.cfg.target_venue,
                        symbol: self.cfg.symbol,
                        side: Side::Bid,
                        price: Price(limit_px),
                        qty,
                        tif: TimeInForce::Ioc,
                        reduce_only: true,
                        created_mono_ns: mono_ns,
                    });
                    return;
                }
            }
        }

        // 2. Entry check on leader divergence exceeding fee + edge threshold.
        let cooled = self.last_entry_ns == 0
            || mono_ns.saturating_sub(self.last_entry_ns) >= self.cfg.cooldown_ns;
        if !cooled {
            return;
        }

        let pos_notional_e8 = (pos.abs() * (fair_mid as i128)) / SCALE_I128;
        let buy_edge_bps = ((fair_f64 - target_ask as f64) / target_ask as f64) * 10_000.0;
        let sell_edge_bps = ((target_bid as f64 - fair_f64) / target_bid as f64) * 10_000.0;

        if buy_edge_bps > self.cfg.entry_threshold_bps
            && (pos < 0 || pos_notional_e8 + self.cfg.order_notional_e8 <= self.cfg.max_position_notional_e8)
            && let Some(qty) =
                compute_order_qty(self.cfg.fixed_qty, self.cfg.order_notional_e8, target_ask)
        {
            // Willing to cross up to leader fair value (receives resting target_ask price improvement).
            let limit_px = fair_mid.max(target_ask);
            let cid = self.bookkeeper.alloc_id(Side::Bid);
            self.in_flight = Some(cid);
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
        } else if sell_edge_bps > self.cfg.entry_threshold_bps
            && (pos > 0 || pos_notional_e8 + self.cfg.order_notional_e8 <= self.cfg.max_position_notional_e8)
            && let Some(qty) =
                compute_order_qty(self.cfg.fixed_qty, self.cfg.order_notional_e8, target_bid)
        {
            let limit_px = fair_mid.min(target_bid).max(1);
            let cid = self.bookkeeper.alloc_id(Side::Ask);
            self.in_flight = Some(cid);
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
        if report.status.is_terminal() && self.in_flight == Some(report.client_order_id) {
            self.in_flight = None;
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
    /// Reversion band in bps within which an open fade position is closed.
    pub exit_bps: f64,
    /// Hard maximum hold time in nanoseconds before flattening.
    pub max_hold_ns: u64,
    /// Minimum nanoseconds between consecutive fade entries.
    pub cooldown_ns: u64,
}

impl MeanReversionFadeConfig {
    pub fn for_target(target_venue: VenueId, symbol: SymbolId) -> Self {
        Self {
            target_venue,
            symbol,
            order_notional_e8: DEFAULT_ORDER_NOTIONAL_E8,
            fixed_qty: None,
            max_position_notional_e8: DEFAULT_TAKER_MAX_POS_E8,
            entry_bps: 10.0,
            exit_bps: 2.0,
            max_hold_ns: 3_000_000_000, // 3s
            cooldown_ns: 200_000_000,   // 200ms
        }
    }
}

/// Short-horizon microstructure mean-reversion strategy that fades idiosyncratic target-venue
/// spikes beyond `entry_bps` from multi-venue fair value and flattens on reversion or `max_hold_ns`.
pub struct MeanReversionFade {
    cfg: MeanReversionFadeConfig,
    fv: FairValueEstimator,
    features: FeatureExtractor,
    bookkeeper: StrategyBookkeeper,
    books: BboBookCache,
    target_bbo: Option<(i64, i64)>,
    in_flight: Option<ClientOrderId>,
    last_entry_ns: u64,
    last_mono_ns: u64,
}

impl MeanReversionFade {
    pub fn new(cfg: MeanReversionFadeConfig) -> Self {
        let fv = build_fair_value(cfg.target_venue);
        let features = build_feature_extractor(cfg.target_venue);
        Self {
            cfg,
            fv,
            features,
            bookkeeper: StrategyBookkeeper::new(),
            books: BboBookCache::default(),
            target_bbo: None,
            in_flight: None,
            last_entry_ns: 0,
            last_mono_ns: 0,
        }
    }

    pub fn config(&self) -> &MeanReversionFadeConfig {
        &self.cfg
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

        if event.venue == self.cfg.target_venue
            && let Some(bbo) = self.books.update(event)
        {
            self.target_bbo = Some(bbo);
        }

        let feat = self.features.on_event(event);
        let Some(est) = self.fv.on_event(event) else {
            return;
        };
        let Some((target_bid, target_ask)) = self.target_bbo else {
            return;
        };
        if self.in_flight.is_some() || est.fair_mid_e8 <= 0 {
            return;
        }

        let fair_mid = est.fair_mid_e8;
        let fair_f64 = fair_mid as f64;
        let pos = self.bookkeeper.position_qty_e8;

        // 1. Exit on reversion back within `exit_bps` of fair value, or on `max_hold_ns`.
        if pos != 0 {
            let held_ns = self
                .bookkeeper
                .position_opened_mono_ns
                .map_or(0, |t0| mono_ns.saturating_sub(t0));
            let timed_out = held_ns >= self.cfg.max_hold_ns;

            if pos < 0 {
                // Faded an upward spike -> exit via BUY once target_ask reverts near fair_mid.
                let dev_bps = ((target_ask as f64 - fair_f64) / fair_f64) * 10_000.0;
                if timed_out || dev_bps <= self.cfg.exit_bps {
                    let qty = Qty(pos.abs().min(i64::MAX as i128) as i64);
                    let limit_px = if timed_out {
                        price_shift_bps(target_ask, 10.0)
                    } else {
                        target_ask
                    };
                    let cid = self.bookkeeper.alloc_id(Side::Bid);
                    self.in_flight = Some(cid);
                    out_intents.push(OrderIntent {
                        client_order_id: cid,
                        venue: self.cfg.target_venue,
                        symbol: self.cfg.symbol,
                        side: Side::Bid,
                        price: Price(limit_px),
                        qty,
                        tif: TimeInForce::Ioc,
                        reduce_only: true,
                        created_mono_ns: mono_ns,
                    });
                    return;
                }
            } else {
                // Faded a downward spike -> exit via SELL once target_bid reverts near fair_mid.
                let dev_bps = ((fair_f64 - target_bid as f64) / fair_f64) * 10_000.0;
                if timed_out || dev_bps <= self.cfg.exit_bps {
                    let qty = Qty(pos.min(i64::MAX as i128) as i64);
                    let limit_px = if timed_out {
                        price_shift_bps(target_bid, -10.0).max(1)
                    } else {
                        target_bid
                    };
                    let cid = self.bookkeeper.alloc_id(Side::Ask);
                    self.in_flight = Some(cid);
                    out_intents.push(OrderIntent {
                        client_order_id: cid,
                        venue: self.cfg.target_venue,
                        symbol: self.cfg.symbol,
                        side: Side::Ask,
                        price: Price(limit_px),
                        qty,
                        tif: TimeInForce::Ioc,
                        reduce_only: true,
                        created_mono_ns: mono_ns,
                    });
                    return;
                }
            }
        }

        // 2. Fade entry triggered specifically by target-venue microstructure dislocations.
        if event.venue != self.cfg.target_venue {
            return;
        }
        let cooled = self.last_entry_ns == 0
            || mono_ns.saturating_sub(self.last_entry_ns) >= self.cfg.cooldown_ns;
        if !cooled {
            return;
        }

        let spread_bps = feat.map_or(0.0, |s| s.spread_bps);
        let eff_entry_bps = self.cfg.entry_bps.max(0.5 * spread_bps + 2.0);
        let pos_notional_e8 = (pos.abs() * (fair_mid as i128)) / SCALE_I128;

        let up_spike_bps = ((target_bid as f64 - fair_f64) / fair_f64) * 10_000.0;
        let down_spike_bps = ((fair_f64 - target_ask as f64) / fair_f64) * 10_000.0;

        if up_spike_bps > eff_entry_bps
            && (pos > 0 || pos_notional_e8 + self.cfg.order_notional_e8 <= self.cfg.max_position_notional_e8)
            && let Some(qty) =
                compute_order_qty(self.cfg.fixed_qty, self.cfg.order_notional_e8, target_bid)
        {
            // Target spiked above multi-venue fair value -> fade by selling IOC down to fair value.
            let limit_px = fair_mid.min(target_bid).max(1);
            let cid = self.bookkeeper.alloc_id(Side::Ask);
            self.in_flight = Some(cid);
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
            && (pos < 0 || pos_notional_e8 + self.cfg.order_notional_e8 <= self.cfg.max_position_notional_e8)
            && let Some(qty) =
                compute_order_qty(self.cfg.fixed_qty, self.cfg.order_notional_e8, target_ask)
        {
            // Target dipped below multi-venue fair value -> fade by buying IOC up to fair value.
            let limit_px = fair_mid.max(target_ask);
            let cid = self.bookkeeper.alloc_id(Side::Bid);
            self.in_flight = Some(cid);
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
        if report.status.is_terminal() && self.in_flight == Some(report.client_order_id) {
            self.in_flight = None;
        }
    }
}

/// Factory for constructing baseline research strategies by canonical name.
pub struct StrategyFactory;

impl StrategyFactory {
    /// Canonical names accepted by [`Self::build_strategy`].
    pub const AVAILABLE: &'static [&'static str] = &[
        "lead-lag-maker",
        "lead-lag-taker",
        "mean-reversion-fade",
    ];

    /// Constructs a boxed [`Strategy`] for `target_venue` and `symbol_id`.
    pub fn build_strategy(
        name: &str,
        target_venue: VenueId,
        symbol_id: SymbolId,
    ) -> Result<Box<dyn Strategy>, ReplayError> {
        let norm = name.trim().to_ascii_lowercase().replace('_', "-");
        match norm.as_str() {
            "lead-lag-maker" => Ok(Box::new(CrossVenueLeadLagMaker::new(
                LeadLagMakerConfig::for_target(target_venue, symbol_id),
            ))),
            "lead-lag-taker" => Ok(Box::new(CrossVenueLeadLagTaker::new(
                LeadLagTakerConfig::for_target(target_venue, symbol_id),
            ))),
            "mean-reversion-fade" => Ok(Box::new(MeanReversionFade::new(
                MeanReversionFadeConfig::for_target(target_venue, symbol_id),
            ))),
            _ => Err(ReplayError::UnknownStrategy(name.to_string())),
        }
    }
}

/// Convenience free-function wrapper around [`StrategyFactory::build_strategy`].
pub fn build_strategy(
    name: &str,
    target_venue: VenueId,
    symbol_id: SymbolId,
) -> Result<Box<dyn Strategy>, ReplayError> {
    StrategyFactory::build_strategy(name, target_venue, symbol_id)
}
