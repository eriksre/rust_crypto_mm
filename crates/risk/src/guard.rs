use std::collections::{HashMap, VecDeque};

use mm_core::{
    ClientOrderId, Fill, OrderIntent, Price, Qty, RiskContext, RiskDecision, RiskGuard,
    RiskViolation, SCALE, Side, SymbolId, VenueId,
};
use thiserror::Error;
use tracing::{error, warn};

use crate::ledger::{PositionKey, PositionLedger, PositionState};
use crate::limits::{HaltPolicy, RiskConfigError, RiskLimits};

const SCALE_I128: i128 = SCALE as i128;
const BPS_DENOM: i128 = 10_000;

/// Maximum simultaneously reserved (submitted, not yet terminal) orders. Further submissions are
/// rejected with [`DetailedRiskViolation::MaxOpenOrdersExceeded`] until orders are released.
pub const MAX_TRACKED_OPEN_ORDERS: usize = 4096;

/// Resting exposure of one submitted order that has not reached a terminal state yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OpenOrderExposure {
    pub venue: VenueId,
    pub symbol: SymbolId,
    pub side: Side,
    /// Unfilled quantity in base `1e-8` units (always `> 0` while tracked).
    pub remaining_qty_e8: i128,
}

/// Fine-grained risk rejection reasons exposed by `HardRiskGuard::check_order_detailed`.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum DetailedRiskViolation {
    #[error("trading halted: {0}")]
    Halted(String),
    #[error("invalid order price or qty (price={price}, qty={qty})")]
    InvalidOrder { price: Price, qty: Qty },
    #[error("arithmetic overflow evaluating risk notional for price={price}, qty={qty}")]
    ArithmeticOverflow { price: Price, qty: Qty },
    #[error("daily loss {loss_e8} reached limit {max_loss_e8}; trading permanently latched halted")]
    DailyLossKillSwitch { loss_e8: i64, max_loss_e8: i64 },
    #[error("dead-man's switch tripped: heartbeat silent for {silent_ns}ns > {timeout_ns}ns")]
    DeadMansSwitchTripped { silent_ns: u64, timeout_ns: u64 },
    #[error("missing reference mid price for fat-finger check")]
    MissingReferencePrice,
    #[error("stale market data: age {age_ns}ns exceeds max {max_age_ns}ns")]
    StaleMarketData { age_ns: u64, max_age_ns: u64 },
    #[error(
        "fat-finger price {order_price} deviates {deviation_bps} bps from reference {reference_mid} (max {max_bps} bps)"
    )]
    FatFinger {
        order_price: Price,
        reference_mid: Price,
        deviation_bps: i64,
        max_bps: i64,
    },
    #[error("order notional {notional_e8} exceeds max {max_e8}")]
    MaxOrderNotionalExceeded { notional_e8: i128, max_e8: i128 },
    #[error("projected symbol net notional {projected_e8} exceeds max {max_e8}")]
    MaxSymbolPositionNotionalExceeded { projected_e8: i128, max_e8: i128 },
    #[error("projected portfolio gross notional {projected_e8} exceeds max {max_e8}")]
    MaxPortfolioGrossNotionalExceeded { projected_e8: i128, max_e8: i128 },
    #[error("projected portfolio net notional {projected_e8} exceeds max {max_e8}")]
    MaxPortfolioNetNotionalExceeded { projected_e8: i128, max_e8: i128 },
    #[error("order rate {orders_in_window} in {window_ns}ns exceeds limit {max_per_window}")]
    MaxOrderRateExceeded {
        orders_in_window: u32,
        max_per_window: u32,
        window_ns: u64,
    },
    #[error("client_order_id {client_order_id} is duplicated in the batch or still open")]
    DuplicateClientOrderId {
        client_order_id: ClientOrderId,
        price: Price,
        qty: Qty,
    },
    #[error("{open} open orders + {incoming} new would exceed the {max} tracked open-order cap")]
    MaxOpenOrdersExceeded {
        open: usize,
        incoming: usize,
        max: usize,
    },
}

impl DetailedRiskViolation {
    /// Converts to the workspace-level `mm_core::RiskViolation`.
    pub fn to_core_violation(&self) -> RiskViolation {
        match self {
            Self::Halted(reason) => RiskViolation::Halted(reason.clone()),
            Self::DeadMansSwitchTripped {
                silent_ns,
                timeout_ns,
            } => RiskViolation::Halted(format!(
                "dead-man's switch tripped ({silent_ns}ns > {timeout_ns}ns)"
            )),
            Self::InvalidOrder { price, qty } | Self::ArithmeticOverflow { price, qty } => {
                RiskViolation::InvalidOrder {
                    price: *price,
                    qty: *qty,
                }
            }
            Self::DailyLossKillSwitch {
                loss_e8,
                max_loss_e8,
            } => RiskViolation::MaxDailyLossExceeded {
                loss_e8: *loss_e8,
                max_loss_e8: *max_loss_e8,
            },
            Self::MissingReferencePrice | Self::StaleMarketData { .. } => {
                RiskViolation::MissingReferencePrice
            }
            Self::FatFinger {
                order_price,
                reference_mid,
                deviation_bps,
                max_bps,
            } => RiskViolation::FatFinger {
                order_price: *order_price,
                reference_mid: *reference_mid,
                deviation_bps: *deviation_bps,
                max_bps: *max_bps,
            },
            Self::MaxOrderNotionalExceeded {
                notional_e8,
                max_e8,
            } => RiskViolation::MaxOrderNotionalExceeded {
                notional_e8: *notional_e8,
                max_e8: *max_e8,
            },
            Self::MaxSymbolPositionNotionalExceeded {
                projected_e8,
                max_e8,
            }
            | Self::MaxPortfolioGrossNotionalExceeded {
                projected_e8,
                max_e8,
            }
            | Self::MaxPortfolioNetNotionalExceeded {
                projected_e8,
                max_e8,
            } => RiskViolation::MaxPositionNotionalExceeded {
                projected_e8: *projected_e8,
                max_e8: *max_e8,
            },
            Self::MaxOrderRateExceeded {
                orders_in_window,
                max_per_window,
                ..
            } => RiskViolation::MaxOrderRateExceeded {
                orders_in_window: *orders_in_window,
                max_per_sec: *max_per_window,
            },
            Self::DuplicateClientOrderId { price, qty, .. } => RiskViolation::InvalidOrder {
                price: *price,
                qty: *qty,
            },
            // Order-count backpressure; the closest core category is the order-rate limit.
            Self::MaxOpenOrdersExceeded { open, incoming, max } => {
                RiskViolation::MaxOrderRateExceeded {
                    orders_in_window: open.saturating_add(*incoming).min(u32::MAX as usize) as u32,
                    max_per_sec: (*max).min(u32::MAX as usize) as u32,
                }
            }
        }
    }
}

/// Decision returned by `HardRiskGuard::check_order_detailed`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DetailedRiskDecision {
    Allow,
    Reject {
        violation: DetailedRiskViolation,
        /// `true` when the caller/gateway MUST immediately dispatch `cancel_all`.
        requires_cancel_all: bool,
    },
}

impl DetailedRiskDecision {
    #[inline]
    pub fn is_allowed(&self) -> bool {
        matches!(self, Self::Allow)
    }

    #[inline]
    pub fn requires_cancel_all(&self) -> bool {
        matches!(
            self,
            Self::Reject {
                requires_cancel_all: true,
                ..
            }
        )
    }

    pub fn into_core_decision(self) -> RiskDecision {
        match self {
            Self::Allow => RiskDecision::Allow,
            Self::Reject { violation, .. } => RiskDecision::Reject(violation.to_core_violation()),
        }
    }
}

/// Fail-closed, integer fixed-point (`i64`/`i128` at `1e-8` scale) hard risk safety boundary.
///
/// Once halted by a kill-switch (daily loss or dead-man's switch) or manual `halt()`,
/// the guard stays permanently latched until an explicit `operator_reset_halt` call.
pub struct HardRiskGuard {
    limits: RiskLimits,
    halted_reason: Option<String>,
    daily_loss_latched: bool,
    cancel_all_required: bool,
    recent_order_ts_ns: VecDeque<u64>,
    ledger: PositionLedger,
    daily_pnl_baseline_e8: i128,
    realized_fees_e8: i64,
    last_market_data_mono_ns: HashMap<PositionKey, u64>,
    last_heartbeat_mono_ns: Option<u64>,
    startup_mono_ns: Option<u64>,
    /// Resting exposure reserved by [`Self::check_and_reserve_batch`] and counted by every later
    /// `check_batch*` call until released (terminal report, confirmed cancel, or fill).
    open_orders: HashMap<ClientOrderId, OpenOrderExposure>,
}

impl HardRiskGuard {
    /// Constructs a validated `HardRiskGuard`, failing loudly if any limit is out of range.
    pub fn try_new(limits: RiskLimits) -> Result<Self, RiskConfigError> {
        limits.validate()?;
        Ok(Self::from_validated_limits(limits))
    }

    /// Constructs a `HardRiskGuard`. If `limits` fail validation, the guard fails closed by
    /// starting permanently halted rather than running with invalid caps.
    pub fn new(limits: RiskLimits) -> Self {
        match limits.validate() {
            Ok(()) => Self::from_validated_limits(limits),
            Err(err) => {
                error!(error = %err, "HardRiskGuard constructed with invalid limits; starting halted");
                let mut guard = Self::from_validated_limits(limits);
                guard.halted_reason = Some(format!("invalid risk limits: {err}"));
                guard.cancel_all_required = true;
                guard
            }
        }
    }

    fn from_validated_limits(limits: RiskLimits) -> Self {
        let cap = (limits.max_orders_per_window as usize)
            .min(65_536)
            .saturating_add(1);
        Self {
            limits,
            halted_reason: None,
            daily_loss_latched: false,
            cancel_all_required: false,
            recent_order_ts_ns: VecDeque::with_capacity(cap),
            ledger: PositionLedger::new(),
            daily_pnl_baseline_e8: 0,
            realized_fees_e8: 0,
            last_market_data_mono_ns: HashMap::new(),
            last_heartbeat_mono_ns: None,
            startup_mono_ns: None,
            open_orders: HashMap::new(),
        }
    }

    #[inline]
    pub fn limits(&self) -> &RiskLimits {
        &self.limits
    }

    #[inline]
    pub fn ledger(&self) -> &PositionLedger {
        &self.ledger
    }

    #[inline]
    pub fn ledger_mut(&mut self) -> &mut PositionLedger {
        &mut self.ledger
    }

    #[inline]
    pub fn halted_reason(&self) -> Option<&str> {
        self.halted_reason.as_deref()
    }

    #[inline]
    pub fn is_daily_loss_latched(&self) -> bool {
        self.daily_loss_latched
    }

    #[inline]
    pub fn requires_cancel_all(&self) -> bool {
        self.cancel_all_required
    }

    #[inline]
    pub fn realized_fees_e8(&self) -> i64 {
        self.realized_fees_e8
    }

    #[inline]
    pub fn last_heartbeat_mono_ns(&self) -> Option<u64> {
        self.last_heartbeat_mono_ns
    }

    #[inline]
    pub fn startup_mono_ns(&self) -> Option<u64> {
        self.startup_mono_ns
    }

    /// Reserved resting exposure for `cid`, if the order is still open.
    #[inline]
    pub fn open_order(&self, cid: ClientOrderId) -> Option<&OpenOrderExposure> {
        self.open_orders.get(&cid)
    }

    #[inline]
    pub fn open_order_count(&self) -> usize {
        self.open_orders.len()
    }

    /// Releases the reserved exposure of `cid` (terminal report, confirmed cancel, or a
    /// definitive submit rejection). Returns the released exposure, if any.
    pub fn release_open_order(&mut self, cid: ClientOrderId) -> Option<OpenOrderExposure> {
        self.open_orders.remove(&cid)
    }

    /// Releases every reserved order on `(venue, symbol)` after a confirmed venue `cancel_all`.
    /// Returns the number of released orders.
    pub fn release_open_orders_for(&mut self, venue: VenueId, symbol: SymbolId) -> usize {
        let before = self.open_orders.len();
        self.open_orders
            .retain(|_, o| !(o.venue == venue && o.symbol == symbol));
        before - self.open_orders.len()
    }

    /// Offsets the session loss baseline by net PnL (`realized - fees`) booked by earlier process
    /// runs of the same experiment (see [`crate::ExperimentRiskLatch::carried_net_pnl_e8`]), so the
    /// pre-trade loss kill-switch sees cumulative experiment loss instead of restarting at `$0`.
    pub fn carry_prior_session_pnl(&mut self, prior_net_pnl_e8: i128) {
        self.daily_pnl_baseline_e8 = self
            .daily_pnl_baseline_e8
            .saturating_sub(prior_net_pnl_e8);
    }

    /// Evaluates the batch like [`Self::check_batch`] and, when allowed, reserves every intent as
    /// resting exposure so later batches are checked against it. Rejects client order ids that
    /// are duplicated within the batch or still open, and batches that would exceed
    /// [`MAX_TRACKED_OPEN_ORDERS`]. Callers MUST release reservations (see
    /// [`Self::release_open_order`]) when an order turns out not to rest.
    pub fn check_and_reserve_batch(
        &mut self,
        intents: &[OrderIntent],
        now_mono_ns: u64,
    ) -> DetailedRiskDecision {
        let mut seen = std::collections::HashSet::with_capacity(intents.len());
        for intent in intents {
            if self.open_orders.contains_key(&intent.client_order_id)
                || !seen.insert(intent.client_order_id)
            {
                return DetailedRiskDecision::Reject {
                    violation: DetailedRiskViolation::DuplicateClientOrderId {
                        client_order_id: intent.client_order_id,
                        price: intent.price,
                        qty: intent.qty,
                    },
                    requires_cancel_all: self.cancel_all_required,
                };
            }
        }
        if self.open_orders.len().saturating_add(intents.len()) > MAX_TRACKED_OPEN_ORDERS {
            return DetailedRiskDecision::Reject {
                violation: DetailedRiskViolation::MaxOpenOrdersExceeded {
                    open: self.open_orders.len(),
                    incoming: intents.len(),
                    max: MAX_TRACKED_OPEN_ORDERS,
                },
                requires_cancel_all: self.cancel_all_required,
            };
        }
        let decision = self.check_batch(intents, now_mono_ns);
        if decision.is_allowed() {
            for intent in intents {
                self.open_orders.insert(
                    intent.client_order_id,
                    OpenOrderExposure {
                        venue: intent.venue,
                        symbol: intent.symbol,
                        side: intent.side,
                        remaining_qty_e8: intent.qty.raw() as i128,
                    },
                );
            }
        }
        decision
    }

    /// Anchors the dead-man's switch initial liveness grace period to `startup_mono_ns`.
    /// Until the first heartbeat arrives, `check_dead_mans_switch(now)` will only trip once
    /// `now.saturating_sub(startup_mono_ns) > limits.heartbeat_timeout_ns`.
    pub fn arm_dead_mans_switch(&mut self, startup_mono_ns: u64) {
        self.startup_mono_ns = Some(startup_mono_ns);
    }

    #[inline]
    pub fn last_market_data_mono_ns(&self, venue: VenueId, symbol: SymbolId) -> Option<u64> {
        self.last_market_data_mono_ns
            .get(&PositionKey::new(venue, symbol))
            .copied()
    }

    /// Records a liveness heartbeat (e.g. feed tick or venue pong) at monotonic timestamp `now_mono_ns`.
    pub fn record_heartbeat(&mut self, now_mono_ns: u64) {
        self.last_heartbeat_mono_ns = Some(
            self.last_heartbeat_mono_ns
                .map_or(now_mono_ns, |prev| prev.max(now_mono_ns)),
        );
    }

    /// Records fresh market data for `(venue, symbol)`, updating its mark price, freshness timestamp,
    /// and global dead-man's switch heartbeat.
    pub fn record_market_data(
        &mut self,
        venue: VenueId,
        symbol: SymbolId,
        reference_mid: Price,
        now_mono_ns: u64,
    ) {
        self.record_heartbeat(now_mono_ns);
        if reference_mid.is_positive() {
            self.ledger.update_mark_price(venue, symbol, reference_mid);
            let key = PositionKey::new(venue, symbol);
            self.last_market_data_mono_ns
                .entry(key)
                .and_modify(|ts| *ts = (*ts).max(now_mono_ns))
                .or_insert(now_mono_ns);
        }
    }

    /// Dead-man's switch check. Returns `true` (requiring immediate `cancel_all`) if silence
    /// since the last heartbeat — or since `startup_mono_ns` before any heartbeat has arrived —
    /// exceeds `limits.heartbeat_timeout_ns`. When tripped, latches the guard halted.
    pub fn check_dead_mans_switch(&mut self, now_mono_ns: u64) -> bool {
        let last_seen = match self.last_heartbeat_mono_ns.or(self.startup_mono_ns) {
            Some(ts) => ts,
            None => {
                // Anchor startup grace period on first check if caller has not armed explicitly.
                self.startup_mono_ns = Some(now_mono_ns);
                return false;
            }
        };
        let silent_ns = now_mono_ns.saturating_sub(last_seen);
        if silent_ns > self.limits.heartbeat_timeout_ns {
            let reason = if self.last_heartbeat_mono_ns.is_some() {
                format!(
                    "dead-man's switch tripped: heartbeat silent for {silent_ns}ns > {}ns",
                    self.limits.heartbeat_timeout_ns
                )
            } else {
                format!(
                    "dead-man's switch tripped: no heartbeat within {silent_ns}ns > {}ns of startup",
                    self.limits.heartbeat_timeout_ns
                )
            };
            self.latch_halt(reason);
            return true;
        }
        false
    }

    /// Evaluates the session loss kill-switch immediately (e.g. right after fills are applied,
    /// rather than waiting for the next order). Latches HALT and returns `true` once the loss
    /// reaches the cap (`loss >= max_daily_loss_e8`, the same boundary as
    /// [`crate::ExperimentRiskLatch`]).
    pub fn check_loss_kill_switch(&mut self) -> bool {
        let pnl = self.ledger_daily_pnl_e8();
        if pnl > -(self.limits.max_daily_loss_e8 as i128) {
            return false;
        }
        if !self.daily_loss_latched {
            self.daily_loss_latched = true;
            self.latch_halt(format!(
                "daily loss {} reached limit {}",
                pnl.saturating_neg(),
                self.limits.max_daily_loss_e8
            ));
        }
        true
    }

    /// Explicit operator reset of the halt and daily-loss kill-switch latches.
    ///
    /// If `reset_daily_pnl_baseline` is `true`, snapshots current ledger net PnL as the new daily
    /// baseline so an acknowledged historical loss does not immediately re-trip the kill-switch.
    pub fn operator_reset_halt(&mut self, operator_reason: &str, reset_daily_pnl_baseline: bool) {
        warn!(
            operator_reason = operator_reason,
            previous_halt = ?self.halted_reason,
            reset_daily_pnl_baseline = reset_daily_pnl_baseline,
            "operator explicitly reset HardRiskGuard halt latch"
        );
        self.halted_reason = None;
        self.daily_loss_latched = false;
        self.cancel_all_required = false;
        if reset_daily_pnl_baseline {
            self.daily_pnl_baseline_e8 = self.ledger.total_net_pnl_e8();
        }
    }

    /// Builds a `RiskContext` snapshot from this guard's internal ledger for `(venue, symbol)`.
    pub fn risk_context_for(
        &self,
        venue: VenueId,
        symbol: SymbolId,
        now_mono_ns: u64,
    ) -> RiskContext {
        let state = self.ledger.position(venue, symbol);
        let position_qty = state.map_or(Qty::ZERO, PositionState::qty);
        let reference_mid = state.map_or(Price::ZERO, PositionState::mark_price);
        let daily_pnl_i128 = self.ledger_daily_pnl_e8();
        let daily_pnl_e8 = daily_pnl_i128.clamp(i64::MIN as i128, i64::MAX as i128) as i64;
        RiskContext {
            position_qty,
            reference_mid,
            daily_pnl_e8,
            now_mono_ns,
        }
    }

    /// Evaluates every hard pre-trade invariant in fixed-point integer arithmetic (`i64`/`i128`)
    /// for a single order intent.
    pub fn check_order_detailed(
        &mut self,
        intent: &OrderIntent,
        ctx: &RiskContext,
    ) -> DetailedRiskDecision {
        self.check_batch_detailed(std::slice::from_ref(intent), std::slice::from_ref(ctx))
    }

    /// Evaluates a batch of order intents atomically using contexts derived directly from this
    /// guard's internal ledger at `now_mono_ns`.
    pub fn check_batch(
        &mut self,
        intents: &[OrderIntent],
        now_mono_ns: u64,
    ) -> DetailedRiskDecision {
        let ctxs: Vec<RiskContext> = intents
            .iter()
            .map(|intent| {
                let effective_now = intent.created_mono_ns.max(now_mono_ns);
                self.risk_context_for(intent.venue, intent.symbol, effective_now)
            })
            .collect();
        self.check_batch_detailed(intents, &ctxs)
    }

    /// Evaluates a batch of order intents atomically under cumulative exposure accounting.
    ///
    /// Cumulative pending same-side quantities start from the resting exposure of every still-open
    /// reserved order (see [`Self::check_and_reserve_batch`]) and accumulate across all intents in
    /// the batch, so neither one batch of `N` smaller orders nor `N` sequential single-order
    /// submissions can bypass per-symbol or portfolio gross/net notional caps, while normal
    /// two-sided quoting (`[Bid, Ask]`) remains permitted within caps.
    ///
    /// If ANY intent fails, the entire batch is rejected and no rate-limit timestamps are committed
    /// (any triggered kill-switch halt remains permanently latched).
    pub fn check_batch_detailed(
        &mut self,
        intents: &[OrderIntent],
        ctxs: &[RiskContext],
    ) -> DetailedRiskDecision {
        if intents.is_empty() {
            return DetailedRiskDecision::Allow;
        }
        if intents.len() != ctxs.len() {
            return DetailedRiskDecision::Reject {
                violation: DetailedRiskViolation::InvalidOrder {
                    price: Price::ZERO,
                    qty: Qty::ZERO,
                },
                requires_cancel_all: self.cancel_all_required,
            };
        }

        let (mut pending_buys, mut pending_sells) = self.resting_exposure_by_instrument();
        let mut ctx_base_pos: HashMap<PositionKey, i128> = HashMap::new();
        let mut ref_mids: HashMap<PositionKey, i128> = HashMap::new();
        let mut accepted_ts: Vec<u64> = Vec::with_capacity(intents.len());

        for (intent, ctx) in intents.iter().zip(ctxs.iter()) {
            // 0. Basic sanity: price and qty must be strictly positive.
            if !intent.price.is_positive() || !intent.qty.is_positive() {
                return DetailedRiskDecision::Reject {
                    violation: DetailedRiskViolation::InvalidOrder {
                        price: intent.price,
                        qty: intent.qty,
                    },
                    requires_cancel_all: self.cancel_all_required,
                };
            }

            let key = PositionKey::new(intent.venue, intent.symbol);
            let base_pos = *ctx_base_pos
                .entry(key)
                .or_insert_with(|| self.effective_instrument_pos_e8(key, ctx));
            let prev_buy = pending_buys.get(&key).copied().unwrap_or(0);
            let prev_sell = pending_sells.get(&key).copied().unwrap_or(0);
            let prev_same_side = match intent.side {
                Side::Bid => prev_buy,
                Side::Ask => -prev_sell,
            };
            let current_instrument_pos = base_pos.saturating_add(prev_same_side);
            let signed_delta = match intent.side {
                Side::Bid => intent.qty.raw() as i128,
                Side::Ask => -(intent.qty.raw() as i128),
            };
            let projected_instrument_pos = current_instrument_pos.saturating_add(signed_delta);
            let reduces_instrument_pos_without_flip =
                reduces_without_sign_flip(current_instrument_pos, projected_instrument_pos);

            // 1. Halt latch check (manual halt, daily loss latch, or dead-man's switch).
            if let Some(reason) = &self.halted_reason {
                let allow_unwind = self.limits.halt_policy == HaltPolicy::AllowReduceOnly
                    && intent.reduce_only
                    && reduces_instrument_pos_without_flip;
                if !allow_unwind {
                    return DetailedRiskDecision::Reject {
                        violation: DetailedRiskViolation::Halted(reason.clone()),
                        requires_cancel_all: true,
                    };
                }
            }

            // 2. Dead-man's switch check (if heartbeat or startup anchor exists, verify not timed out).
            if let Some(last_seen) = self.last_heartbeat_mono_ns.or(self.startup_mono_ns) {
                let silent_ns = ctx.now_mono_ns.saturating_sub(last_seen);
                if silent_ns > self.limits.heartbeat_timeout_ns {
                    let reason = format!(
                        "dead-man's switch tripped: heartbeat silent for {silent_ns}ns > {}ns",
                        self.limits.heartbeat_timeout_ns
                    );
                    self.latch_halt(reason);
                    return DetailedRiskDecision::Reject {
                        violation: DetailedRiskViolation::DeadMansSwitchTripped {
                            silent_ns,
                            timeout_ns: self.limits.heartbeat_timeout_ns,
                        },
                        requires_cancel_all: true,
                    };
                }
            }

            // 3. Daily realized + unrealized loss kill-switch (permanently latches halted once the
            //    loss reaches the cap, matching `check_loss_kill_switch` and the experiment latch).
            let ledger_daily_pnl = self
                .ledger_daily_pnl_e8()
                .clamp(i64::MIN as i128, i64::MAX as i128) as i64;
            let effective_daily_pnl = ctx.daily_pnl_e8.min(ledger_daily_pnl);
            if effective_daily_pnl <= -self.limits.max_daily_loss_e8 {
                let loss_e8 = effective_daily_pnl.saturating_neg();
                if !self.daily_loss_latched {
                    self.daily_loss_latched = true;
                    self.latch_halt(format!(
                        "daily loss {loss_e8} reached limit {}",
                        self.limits.max_daily_loss_e8
                    ));
                }
                let allow_unwind = self.limits.halt_policy == HaltPolicy::AllowReduceOnly
                    && intent.reduce_only
                    && reduces_instrument_pos_without_flip;
                if !allow_unwind {
                    return DetailedRiskDecision::Reject {
                        violation: DetailedRiskViolation::DailyLossKillSwitch {
                            loss_e8,
                            max_loss_e8: self.limits.max_daily_loss_e8,
                        },
                        requires_cancel_all: true,
                    };
                }
            }

            // 4. Fat-finger price collar + reference mid freshness check (fail closed).
            if !ctx.reference_mid.is_positive() {
                return DetailedRiskDecision::Reject {
                    violation: DetailedRiskViolation::MissingReferencePrice,
                    requires_cancel_all: false,
                };
            }
            let Some(last_md_ts) = self.last_market_data_mono_ns.get(&key).copied() else {
                return DetailedRiskDecision::Reject {
                    violation: DetailedRiskViolation::MissingReferencePrice,
                    requires_cancel_all: false,
                };
            };
            let md_age_ns = ctx.now_mono_ns.saturating_sub(last_md_ts);
            if md_age_ns > self.limits.max_market_data_age_ns {
                return DetailedRiskDecision::Reject {
                    violation: DetailedRiskViolation::StaleMarketData {
                        age_ns: md_age_ns,
                        max_age_ns: self.limits.max_market_data_age_ns,
                    },
                    requires_cancel_all: false,
                };
            }

            let ref_mid_i128 = ctx.reference_mid.raw() as i128;
            ref_mids.insert(key, ref_mid_i128);

            let price_diff = (intent.price.raw() as i128 - ref_mid_i128).abs();
            let Some(lhs_bps) = price_diff.checked_mul(BPS_DENOM) else {
                return DetailedRiskDecision::Reject {
                    violation: DetailedRiskViolation::ArithmeticOverflow {
                        price: intent.price,
                        qty: intent.qty,
                    },
                    requires_cancel_all: false,
                };
            };
            let Some(rhs_bps) =
                (self.limits.max_price_deviation_bps as i128).checked_mul(ref_mid_i128)
            else {
                return DetailedRiskDecision::Reject {
                    violation: DetailedRiskViolation::ArithmeticOverflow {
                        price: intent.price,
                        qty: intent.qty,
                    },
                    requires_cancel_all: false,
                };
            };
            if lhs_bps > rhs_bps {
                // Ceiling division so reported deviation_bps is strictly > max_price_deviation_bps.
                let dev_bps = lhs_bps
                    .saturating_add(ref_mid_i128 - 1)
                    .checked_div(ref_mid_i128)
                    .unwrap_or(i128::MAX)
                    .min(i64::MAX as i128) as i64;
                return DetailedRiskDecision::Reject {
                    violation: DetailedRiskViolation::FatFinger {
                        order_price: intent.price,
                        reference_mid: ctx.reference_mid,
                        deviation_bps: dev_bps,
                        max_bps: self.limits.max_price_deviation_bps,
                    },
                    requires_cancel_all: false,
                };
            }

            // 5. Per-order notional cap (exact i128 without overflow).
            let Some(order_notional_e8) =
                checked_notional_e8(intent.qty.raw() as i128, intent.price.raw() as i128)
            else {
                return DetailedRiskDecision::Reject {
                    violation: DetailedRiskViolation::ArithmeticOverflow {
                        price: intent.price,
                        qty: intent.qty,
                    },
                    requires_cancel_all: false,
                };
            };
            if order_notional_e8 > self.limits.max_order_notional_e8 {
                return DetailedRiskDecision::Reject {
                    violation: DetailedRiskViolation::MaxOrderNotionalExceeded {
                        notional_e8: order_notional_e8,
                        max_e8: self.limits.max_order_notional_e8,
                    },
                    requires_cancel_all: false,
                };
            }

            // Collect union of all keys across ledger and pending batch state.
            let mut all_keys: Vec<PositionKey> = Vec::with_capacity(
                self.ledger.positions().count() + ctx_base_pos.len() + 1,
            );
            for (pos_key, _) in self.ledger.positions() {
                all_keys.push(pos_key);
            }
            for &pos_key in ctx_base_pos
                .keys()
                .chain(pending_buys.keys())
                .chain(pending_sells.keys())
            {
                if !all_keys.contains(&pos_key) {
                    all_keys.push(pos_key);
                }
            }
            if !all_keys.contains(&key) {
                all_keys.push(key);
            }

            // 6. Cumulative per-symbol net position cap (allows strictly risk-reducing orders
            //    without sign-flip even when already at/over cap).
            let mut other_venues_symbol_qty = 0i128;
            for &pos_key in &all_keys {
                if pos_key.symbol == intent.symbol && pos_key.venue != intent.venue {
                    let b = ctx_base_pos.get(&pos_key).copied().unwrap_or_else(|| {
                        self.ledger
                            .position(pos_key.venue, pos_key.symbol)
                            .map_or(0, |s| s.qty_e8)
                    });
                    let pend = match intent.side {
                        Side::Bid => pending_buys.get(&pos_key).copied().unwrap_or(0),
                        Side::Ask => -pending_sells.get(&pos_key).copied().unwrap_or(0),
                    };
                    other_venues_symbol_qty = other_venues_symbol_qty
                        .saturating_add(b)
                        .saturating_add(pend);
                }
            }
            let current_symbol_net_qty =
                other_venues_symbol_qty.saturating_add(current_instrument_pos);
            let projected_symbol_net_qty = current_symbol_net_qty.saturating_add(signed_delta);
            let reduces_symbol_net =
                reduces_without_sign_flip(current_symbol_net_qty, projected_symbol_net_qty);

            if !reduces_symbol_net {
                let Some(projected_symbol_notional) =
                    checked_notional_e8(projected_symbol_net_qty, ref_mid_i128)
                else {
                    return DetailedRiskDecision::Reject {
                        violation: DetailedRiskViolation::ArithmeticOverflow {
                            price: ctx.reference_mid,
                            qty: intent.qty,
                        },
                        requires_cancel_all: false,
                    };
                };
                if projected_symbol_notional > self.limits.max_symbol_position_notional_e8 {
                    return DetailedRiskDecision::Reject {
                        violation: DetailedRiskViolation::MaxSymbolPositionNotionalExceeded {
                            projected_e8: projected_symbol_notional,
                            max_e8: self.limits.max_symbol_position_notional_e8,
                        },
                        requires_cancel_all: false,
                    };
                }
            }

            // 7. Cumulative portfolio-wide gross AND net notional caps across all venues & symbols
            //    (requiring strict reduction without sign flip whenever over cap).
            let (next_buy_for_key, next_sell_for_key) = match intent.side {
                Side::Bid => {
                    let Some(nb) = prev_buy.checked_add(intent.qty.raw() as i128) else {
                        return DetailedRiskDecision::Reject {
                            violation: DetailedRiskViolation::ArithmeticOverflow {
                                price: ctx.reference_mid,
                                qty: intent.qty,
                            },
                            requires_cancel_all: false,
                        };
                    };
                    (nb, prev_sell)
                }
                Side::Ask => {
                    let Some(ns) = prev_sell.checked_add(intent.qty.raw() as i128) else {
                        return DetailedRiskDecision::Reject {
                            violation: DetailedRiskViolation::ArithmeticOverflow {
                                price: ctx.reference_mid,
                                qty: intent.qty,
                            },
                            requires_cancel_all: false,
                        };
                    };
                    (prev_buy, ns)
                }
            };

            let mut cur_gross = 0i128;
            let mut proj_gross = 0i128;
            let mut cur_signed_net = 0i128;
            let mut proj_signed_net = 0i128;

            for &pos_key in &all_keys {
                let b = ctx_base_pos.get(&pos_key).copied().unwrap_or_else(|| {
                    self.ledger
                        .position(pos_key.venue, pos_key.symbol)
                        .map_or(0, |s| s.qty_e8)
                });
                let px = ref_mids.get(&pos_key).copied().unwrap_or_else(|| {
                    self.ledger.position(pos_key.venue, pos_key.symbol).map_or(0, |s| {
                        if s.mark_price_e8 > 0 {
                            s.mark_price_e8
                        } else {
                            s.avg_entry_price_e8
                        }
                    })
                });
                let k_buy_before = pending_buys.get(&pos_key).copied().unwrap_or(0);
                let k_sell_before = pending_sells.get(&pos_key).copied().unwrap_or(0);
                let (k_buy_after, k_sell_after) = if pos_key == key {
                    (next_buy_for_key, next_sell_for_key)
                } else {
                    (k_buy_before, k_sell_before)
                };

                let Some(g_before) =
                    instrument_worst_gross_e8(b, k_buy_before, k_sell_before, px)
                else {
                    return DetailedRiskDecision::Reject {
                        violation: DetailedRiskViolation::ArithmeticOverflow {
                            price: ctx.reference_mid,
                            qty: intent.qty,
                        },
                        requires_cancel_all: false,
                    };
                };
                let Some(g_after) = instrument_worst_gross_e8(b, k_buy_after, k_sell_after, px)
                else {
                    return DetailedRiskDecision::Reject {
                        violation: DetailedRiskViolation::ArithmeticOverflow {
                            price: ctx.reference_mid,
                            qty: intent.qty,
                        },
                        requires_cancel_all: false,
                    };
                };
                let Some(ng_before) = cur_gross.checked_add(g_before) else {
                    return DetailedRiskDecision::Reject {
                        violation: DetailedRiskViolation::ArithmeticOverflow {
                            price: ctx.reference_mid,
                            qty: intent.qty,
                        },
                        requires_cancel_all: false,
                    };
                };
                let Some(ng_after) = proj_gross.checked_add(g_after) else {
                    return DetailedRiskDecision::Reject {
                        violation: DetailedRiskViolation::ArithmeticOverflow {
                            price: ctx.reference_mid,
                            qty: intent.qty,
                        },
                        requires_cancel_all: false,
                    };
                };
                cur_gross = ng_before;
                proj_gross = ng_after;

                let signed_qty_before = match intent.side {
                    Side::Bid => b.checked_add(k_buy_before),
                    Side::Ask => b.checked_sub(k_sell_before),
                };
                let signed_qty_after = match intent.side {
                    Side::Bid => b.checked_add(k_buy_after),
                    Side::Ask => b.checked_sub(k_sell_after),
                };
                let (Some(sq_b), Some(sq_a)) = (signed_qty_before, signed_qty_after) else {
                    return DetailedRiskDecision::Reject {
                        violation: DetailedRiskViolation::ArithmeticOverflow {
                            price: ctx.reference_mid,
                            qty: intent.qty,
                        },
                        requires_cancel_all: false,
                    };
                };
                let (Some(sn_b), Some(sn_a)) = (
                    checked_signed_notional_e8(sq_b, px),
                    checked_signed_notional_e8(sq_a, px),
                ) else {
                    return DetailedRiskDecision::Reject {
                        violation: DetailedRiskViolation::ArithmeticOverflow {
                            price: ctx.reference_mid,
                            qty: intent.qty,
                        },
                        requires_cancel_all: false,
                    };
                };
                let (Some(next_cur_sn), Some(next_proj_sn)) = (
                    cur_signed_net.checked_add(sn_b),
                    proj_signed_net.checked_add(sn_a),
                ) else {
                    return DetailedRiskDecision::Reject {
                        violation: DetailedRiskViolation::ArithmeticOverflow {
                            price: ctx.reference_mid,
                            qty: intent.qty,
                        },
                        requires_cancel_all: false,
                    };
                };
                cur_signed_net = next_cur_sn;
                proj_signed_net = next_proj_sn;
            }

            let reduces_gross_without_flip =
                proj_gross < cur_gross && reduces_instrument_pos_without_flip;
            if proj_gross > self.limits.max_portfolio_gross_notional_e8
                && !reduces_gross_without_flip
            {
                return DetailedRiskDecision::Reject {
                    violation: DetailedRiskViolation::MaxPortfolioGrossNotionalExceeded {
                        projected_e8: proj_gross,
                        max_e8: self.limits.max_portfolio_gross_notional_e8,
                    },
                    requires_cancel_all: false,
                };
            }

            let Some(proj_net) = proj_signed_net.checked_abs() else {
                return DetailedRiskDecision::Reject {
                    violation: DetailedRiskViolation::ArithmeticOverflow {
                        price: ctx.reference_mid,
                        qty: intent.qty,
                    },
                    requires_cancel_all: false,
                };
            };
            let reduces_net_without_flip =
                reduces_without_sign_flip(cur_signed_net, proj_signed_net);
            if proj_net > self.limits.max_portfolio_net_notional_e8 && !reduces_net_without_flip {
                return DetailedRiskDecision::Reject {
                    violation: DetailedRiskViolation::MaxPortfolioNetNotionalExceeded {
                        projected_e8: proj_net,
                        max_e8: self.limits.max_portfolio_net_notional_e8,
                    },
                    requires_cancel_all: false,
                };
            }

            // 8. Sliding-window monotonic order rate limiter (deferred commit until full batch passes).
            let cutoff = ctx.now_mono_ns.saturating_sub(self.limits.rate_window_ns);
            let existing_in_window = self
                .recent_order_ts_ns
                .iter()
                .filter(|&&ts| ts > cutoff)
                .count();
            let pending_in_window = accepted_ts.iter().filter(|&&ts| ts > cutoff).count();
            let in_window = (existing_in_window + pending_in_window) as u32;
            if in_window >= self.limits.max_orders_per_window {
                return DetailedRiskDecision::Reject {
                    violation: DetailedRiskViolation::MaxOrderRateExceeded {
                        orders_in_window: in_window,
                        max_per_window: self.limits.max_orders_per_window,
                        window_ns: self.limits.rate_window_ns,
                    },
                    requires_cancel_all: false,
                };
            }
            accepted_ts.push(ctx.now_mono_ns);

            match intent.side {
                Side::Bid => {
                    pending_buys.insert(key, next_buy_for_key);
                }
                Side::Ask => {
                    pending_sells.insert(key, next_sell_for_key);
                }
            }
        }

        // All intents in batch passed every invariant: commit rate-limit timestamps atomically.
        for ts in accepted_ts {
            self.prune_order_window(ts);
            self.recent_order_ts_ns.push_back(ts);
        }

        DetailedRiskDecision::Allow
    }

    /// Sums the unfilled quantity of every reserved open order per instrument and side.
    fn resting_exposure_by_instrument(
        &self,
    ) -> (HashMap<PositionKey, i128>, HashMap<PositionKey, i128>) {
        let mut buys: HashMap<PositionKey, i128> = HashMap::new();
        let mut sells: HashMap<PositionKey, i128> = HashMap::new();
        for order in self.open_orders.values() {
            let side_map = match order.side {
                Side::Bid => &mut buys,
                Side::Ask => &mut sells,
            };
            let entry = side_map
                .entry(PositionKey::new(order.venue, order.symbol))
                .or_insert(0);
            *entry = entry.saturating_add(order.remaining_qty_e8);
        }
        (buys, sells)
    }

    fn effective_instrument_pos_e8(&self, key: PositionKey, ctx: &RiskContext) -> i128 {
        if ctx.position_qty.raw() != 0 {
            ctx.position_qty.raw() as i128
        } else {
            self.ledger
                .position(key.venue, key.symbol)
                .map_or(0, |s| s.qty_e8)
        }
    }

    fn ledger_daily_pnl_e8(&self) -> i128 {
        self.ledger
            .total_net_pnl_e8()
            .saturating_sub(self.daily_pnl_baseline_e8)
    }

    fn latch_halt(&mut self, reason: String) {
        error!(reason = %reason, "HardRiskGuard latched HALTED");
        self.halted_reason = Some(reason);
        self.cancel_all_required = true;
    }

    fn prune_order_window(&mut self, now_mono_ns: u64) {
        let cutoff = now_mono_ns.saturating_sub(self.limits.rate_window_ns);
        while let Some(&front) = self.recent_order_ts_ns.front() {
            if front <= cutoff {
                self.recent_order_ts_ns.pop_front();
            } else {
                break;
            }
        }
    }
}

impl RiskGuard for HardRiskGuard {
    fn check_order(&mut self, intent: &OrderIntent, ctx: &RiskContext) -> RiskDecision {
        self.check_order_detailed(intent, ctx).into_core_decision()
    }

    fn on_fill(&mut self, fill: &Fill) {
        self.realized_fees_e8 = self.realized_fees_e8.saturating_add(fill.fee_e8);
        self.ledger.apply_fill(fill);
        // Filled quantity moves from resting exposure into the position ledger.
        if let Some(order) = self.open_orders.get_mut(&fill.client_order_id) {
            if order.venue != fill.venue || order.symbol != fill.symbol || order.side != fill.side
            {
                error!(
                    client_order_id = %fill.client_order_id,
                    order_venue = %order.venue,
                    fill_venue = %fill.venue,
                    order_side = ?order.side,
                    fill_side = ?fill.side,
                    "fill does not match its reserved open order; keeping reservation"
                );
                return;
            }
            order.remaining_qty_e8 = order
                .remaining_qty_e8
                .saturating_sub(fill.qty.raw() as i128);
            if order.remaining_qty_e8 <= 0 {
                self.open_orders.remove(&fill.client_order_id);
            }
        }
    }

    fn is_halted(&self) -> bool {
        self.halted_reason.is_some()
    }

    fn halt(&mut self, reason: String) {
        self.latch_halt(reason);
    }
}

/// Returns `true` iff `projected` strictly reduces magnitude toward zero without flipping sign.
#[inline]
fn reduces_without_sign_flip(current: i128, projected: i128) -> bool {
    current != 0
        && projected.unsigned_abs() < current.unsigned_abs()
        && (projected == 0 || projected.signum() == current.signum())
}

#[inline]
fn instrument_worst_gross_e8(
    base_qty: i128,
    buy_qty: i128,
    sell_qty: i128,
    px_e8: i128,
) -> Option<i128> {
    if px_e8 <= 0 {
        return Some(0);
    }
    match (buy_qty > 0, sell_qty > 0) {
        (false, false) => checked_notional_e8(base_qty, px_e8),
        (true, false) => checked_notional_e8(base_qty.checked_add(buy_qty)?, px_e8),
        (false, true) => checked_notional_e8(base_qty.checked_sub(sell_qty)?, px_e8),
        (true, true) => {
            let long_n = checked_notional_e8(base_qty.checked_add(buy_qty)?, px_e8)?;
            let short_n = checked_notional_e8(base_qty.checked_sub(sell_qty)?, px_e8)?;
            Some(long_n.max(short_n))
        }
    }
}

#[inline]
fn checked_signed_notional_e8(qty_e8: i128, price_e8: i128) -> Option<i128> {
    Some(qty_e8.checked_mul(price_e8)? / SCALE_I128)
}

#[inline]
fn checked_notional_e8(qty_e8: i128, price_e8: i128) -> Option<i128> {
    checked_signed_notional_e8(qty_e8, price_e8)?.checked_abs()
}
