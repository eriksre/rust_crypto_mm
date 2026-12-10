use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;
use mm_core::{
    CancelRequest, ClientOrderId, ExecutionGateway, ExecutionReport, Fill, GatewayError, L2Book,
    MarketEvent, MonotonicClock, NormalizedEvent, OrderAck, OrderIntent, Price, Qty, RiskGuard,
    Side, SymbolId, VenueId,
};
use mm_risk::{
    DetailedRiskDecision, ExperimentLatchError, ExperimentLatchStatus, ExperimentRiskLatch,
    HardRiskGuard,
};
use parking_lot::Mutex;
use tracing::{error, info, warn};

/// Minimum spacing between retries of a kill-switch `cancel_all` that has not been confirmed.
const CANCEL_ALL_RETRY_INTERVAL_NS: u64 = 1_000_000_000;
/// Maximum orders whose cumulative fill state is remembered (open orders are never evicted).
const MAX_TRACKED_ORDERS: usize = 16_384;
/// Booked fills kept for [`RiskGuardedGateway::take_booked_fills`] between drains; the oldest
/// is dropped (and counted) once full.
const MAX_BOOKED_FILLS: usize = 4_096;

/// Structural risk-enforcing decorator wrapping ANY [`ExecutionGateway`].
///
/// The wrapped gateway is intentionally private so callers cannot bypass pre-trade risk
/// verification on `submit()`. The decorator also owns post-trade accounting:
/// - every accepted order reserves resting exposure in [`HardRiskGuard`] until a terminal report,
///   a confirmed cancel, or a fill releases it;
/// - `poll_reports()` turns cumulative [`ExecutionReport`] fill state into incremental [`Fill`]s
///   applied exactly once to the guard (also when the same fills arrive through [`Self::on_fill`]);
/// - whenever a kill-switch trips (loss, dead-man's switch, experiment latch, manual halt) it
///   dispatches `cancel_all()` across all tracked instruments and keeps retrying failed
///   instruments until each one confirms. Synchronous entry points that can trip the loss
///   kill-switch (`on_fill`, `on_market_event`, `update_reference_mid`) arm the cancel and the
///   next `poll_reports()` / `check_dead_mans_switch()` dispatches it, so callers must keep
///   driving one of those;
/// - with an experiment latch attached, every applied fill (and the first loss breach) marks the
///   latch dirty and the next `poll_reports()` / `check_dead_mans_switch()` persists the ledger.
///   A venue `Internal` (accounting) error from `poll_reports()` halts the latch too. Once the
///   latch halts it is permanent for this gateway: submits are rejected and
///   `operator_reset_halt` is refused. The daily PnL baseline is never reset while a latch is
///   attached (it carries earlier runs' losses).
///
/// # Lock Ordering Invariant
/// `experiment latch -> guard -> state`. Whenever both `self.guard` and `self.state` are needed,
/// `self.guard` MUST be acquired first. The experiment latch mutex is only ever locked on a
/// blocking thread, before the guard (to snapshot the ledger it persists).
pub struct RiskGuardedGateway<G, R = HardRiskGuard> {
    inner: G,
    guard: Arc<Mutex<R>>,
    clock: MonotonicClock,
    state: Mutex<GuardedState>,
    experiment: Option<Arc<Mutex<ExperimentRiskLatch>>>,
    /// Set (never cleared) once the experiment latch halted or failed closed. Only set under the
    /// `guard -> state` locks, after the guard halted and `cancel_all` was armed
    /// (`latch_experiment_halt`).
    experiment_halted: AtomicBool,
}

#[derive(Default)]
struct GuardedState {
    books: HashMap<(VenueId, SymbolId), L2Book<10>>,
    active_instruments: HashSet<(VenueId, SymbolId)>,
    /// `true` once the current halt has triggered a kill-switch `cancel_all`.
    cancel_all_triggered: bool,
    /// Instruments whose kill-switch `cancel_all` has not been confirmed by the venue yet.
    cancel_all_pending: HashSet<(VenueId, SymbolId)>,
    last_cancel_all_attempt_mono_ns: Option<u64>,
    orders: HashMap<ClientOrderId, TrackedOrder>,
    /// Insertion order of `orders`, used to evict the oldest non-open entries past the cap.
    order_fifo: VecDeque<ClientOrderId>,
    untracked_fill_reports: u64,
    /// Ledger changed since the experiment latch last persisted it (cleared when a sync takes
    /// its snapshot, restored if that sync fails).
    latch_dirty: bool,
    /// Every fill applied to the guard's ledger, in booking order, once `booked_fill_tap` is on.
    booked_fills: VecDeque<Fill>,
    booked_fill_tap: bool,
    dropped_booked_fills: u64,
}

impl GuardedState {
    /// Books `fill` into the guard and, with the tap on, queues it for `take_booked_fills`.
    fn book_fill(&mut self, g: &mut HardRiskGuard, fill: Fill) {
        g.on_fill(&fill);
        if !self.booked_fill_tap {
            return;
        }
        if self.booked_fills.len() >= MAX_BOOKED_FILLS {
            self.booked_fills.pop_front();
            self.dropped_booked_fills = self.dropped_booked_fills.saturating_add(1);
            warn!(
                dropped_booked_fills = self.dropped_booked_fills,
                "booked-fill queue full; dropped the oldest (take_booked_fills is not keeping up)"
            );
        }
        self.booked_fills.push_back(fill);
    }
}

/// Cumulative fill state of one order from one source (`qty * price` kept unscaled at `1e-16`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct CumFill {
    qty_e8: i128,
    notional_e16: i128,
    fee_e8: i128,
}

#[derive(Debug, Clone)]
struct TrackedOrder {
    venue: VenueId,
    symbol: SymbolId,
    side: Side,
    /// Fill state already applied to the risk guard.
    applied: CumFill,
    /// Sum of venue `Fill`s passed to [`RiskGuardedGateway::on_fill`].
    explicit: CumFill,
    /// Latest cumulative state carried by `ExecutionReport`s.
    reported: CumFill,
}

impl TrackedOrder {
    /// Returns the not-yet-applied fill delta, taking whichever source has seen more quantity, so
    /// the same execution delivered by both a `Fill` and a report is applied exactly once.
    fn take_unapplied_fill(&mut self) -> Option<CumFill> {
        let leader = if self.reported.qty_e8 > self.explicit.qty_e8 {
            self.reported
        } else {
            self.explicit
        };
        let qty_e8 = leader.qty_e8 - self.applied.qty_e8;
        if qty_e8 <= 0 {
            return None;
        }
        let delta = CumFill {
            qty_e8,
            notional_e16: leader.notional_e16.saturating_sub(self.applied.notional_e16),
            fee_e8: leader.fee_e8.saturating_sub(self.applied.fee_e8),
        };
        self.applied = leader;
        Some(delta)
    }
}

/// Outcome of applying incremental fills under the guard lock.
enum FillDeltaError {
    Unpriced { cid: ClientOrderId, qty_e8: i128 },
}

/// Result of persisting the ledger (and optional venue equity) to the experiment latch.
enum LatchSync {
    /// No experiment latch is attached to this gateway.
    Detached,
    Trading(ExperimentLatchStatus),
    /// The latch is permanently halted. On the first halt the guard is halted and every tracked
    /// instrument is returned for one `cancel_all` dispatch by the caller (empty afterwards).
    Halted {
        reason: String,
        cancel_targets: Vec<(VenueId, SymbolId)>,
    },
    /// Persisting failed and the latch failed closed; same cancel contract as `Halted`.
    Failed {
        error: String,
        cancel_targets: Vec<(VenueId, SymbolId)>,
    },
}

impl<G, R> RiskGuardedGateway<G, R>
where
    G: ExecutionGateway,
    R: RiskGuard + Send,
{
    pub fn new(inner: G, guard: Arc<Mutex<R>>, clock: MonotonicClock) -> Self {
        Self {
            inner,
            guard,
            clock,
            state: Mutex::new(GuardedState::default()),
            experiment: None,
            experiment_halted: AtomicBool::new(false),
        }
    }

    /// Returns a shared handle to the underlying risk guard for inspection or operator actions.
    pub fn guard(&self) -> Arc<Mutex<R>> {
        Arc::clone(&self.guard)
    }

    /// Registers an instrument so kill-switch `cancel_all()` covers it even before its first order.
    pub fn register_instrument(&self, venue: VenueId, symbol: SymbolId) {
        self.state.lock().active_instruments.insert((venue, symbol));
    }

    /// Instruments whose kill-switch `cancel_all` is still unconfirmed (retried until empty).
    pub fn pending_cancel_all(&self) -> Vec<(VenueId, SymbolId)> {
        let mut pending: Vec<_> = self.state.lock().cancel_all_pending.iter().copied().collect();
        pending.sort();
        pending
    }

    /// Starts queueing every fill booked into the guard's ledger (explicit venue fills and
    /// report-derived deltas alike, each exactly once) for [`Self::take_booked_fills`]. Off by
    /// default; a caller that turns it on must drain it.
    pub fn enable_booked_fill_tap(&self) {
        self.state.lock().booked_fill_tap = true;
    }

    /// Fills booked since the previous call, oldest first. Report-derived fills carry the
    /// delta's VWAP and `is_maker = false` (reports do not say); explicit fills keep theirs.
    pub fn take_booked_fills(&self) -> Vec<Fill> {
        self.state.lock().booked_fills.drain(..).collect()
    }

    /// Booked fills dropped because the queue was full.
    pub fn dropped_booked_fills(&self) -> u64 {
        self.state.lock().dropped_booked_fills
    }

    /// Execution reports that carried fills for orders this gateway never submitted (for example
    /// orders left over from a previous process). They cannot be attributed a side, so they are
    /// logged loudly and counted instead of being applied.
    pub fn untracked_fill_reports(&self) -> u64 {
        self.state.lock().untracked_fill_reports
    }
}

/// Marks the current halt as having triggered `cancel_all`, seeding the pending set with every
/// tracked instrument exactly once per halt, and makes the next retry due immediately. Returns
/// `true` if this call triggered it.
fn trigger_cancel_all_locked(st: &mut GuardedState) -> bool {
    if st.cancel_all_triggered {
        return false;
    }
    st.cancel_all_triggered = true;
    st.last_cancel_all_attempt_mono_ns = None;
    let instruments: Vec<_> = st.active_instruments.iter().copied().collect();
    st.cancel_all_pending.extend(instruments);
    true
}

/// Halts the guard and marks every tracked instrument pending for `cancel_all` (re-covering
/// instruments an earlier halt's confirmed cancel_all already cleared). Returns the pending set.
fn halt_and_mark_all_pending_locked(
    g: &mut HardRiskGuard,
    st: &mut GuardedState,
    reason: String,
) -> Vec<(VenueId, SymbolId)> {
    g.halt(reason);
    st.cancel_all_triggered = true;
    let instruments: Vec<_> = st.active_instruments.iter().copied().collect();
    st.cancel_all_pending.extend(instruments);
    st.cancel_all_pending.iter().copied().collect()
}

/// Fresh `cancel_all` targets when the guard is halted and this halt has not dispatched yet.
fn fresh_cancel_targets_locked(
    g: &HardRiskGuard,
    st: &mut GuardedState,
) -> Option<Vec<(VenueId, SymbolId)>> {
    (g.is_halted() && trigger_cancel_all_locked(st))
        .then(|| st.cancel_all_pending.iter().copied().collect())
}

/// Re-evaluates the loss kill-switch after a mark-to-market change. The first breach marks the
/// experiment latch dirty (so the loss is persisted) and arms `cancel_all` for the next poll.
fn check_mark_to_market_locked(g: &mut HardRiskGuard, st: &mut GuardedState) {
    let was_latched = g.is_daily_loss_latched();
    g.check_loss_kill_switch();
    if !was_latched && g.is_daily_loss_latched() {
        st.latch_dirty = true;
        trigger_cancel_all_locked(st);
        warn!(
            "loss kill-switch tripped by a mark-to-market update; cancel_all dispatches on the next poll_reports / check_dead_mans_switch"
        );
    }
}

impl<G> RiskGuardedGateway<G, HardRiskGuard>
where
    G: ExecutionGateway,
{
    /// Builds a gateway bound to a persistent experiment loss-cap latch.
    ///
    /// Refuses to construct (`Err(Halted)`, caller must exit with
    /// [`mm_risk::RISK_HALT_EXIT_CODE`]) when the experiment already breached its cap, and
    /// (`Err(Config)`) when the guard's `max_daily_loss_e8` is looser than the experiment cap: the
    /// in-memory kill-switch must trip no later than the persistent latch. Seeds the guard with
    /// losses booked by earlier runs so the pre-trade kill-switch sees the whole experiment
    /// instead of restarting at `$0`.
    pub fn with_experiment_latch(
        inner: G,
        guard: Arc<Mutex<HardRiskGuard>>,
        clock: MonotonicClock,
        latch: ExperimentRiskLatch,
    ) -> Result<Self, ExperimentLatchError> {
        latch.ensure_can_trade()?;
        {
            let mut g = guard.lock();
            let guard_cap_e8 = g.limits().max_daily_loss_e8;
            let latch_cap_e8 = latch.state().max_experiment_loss_e8;
            if guard_cap_e8 > latch_cap_e8 {
                return Err(ExperimentLatchError::Config {
                    field: "max_daily_loss_e8",
                    reason: format!(
                        "risk guard max_daily_loss_e8 {guard_cap_e8} exceeds the experiment loss cap {latch_cap_e8}; the in-memory kill-switch must trip no later than the persistent latch"
                    ),
                });
            }
            g.carry_prior_session_pnl(latch.carried_net_pnl_e8());
        }
        let mut gw = Self::new(inner, guard, clock);
        gw.experiment = Some(Arc::new(Mutex::new(latch)));
        Ok(gw)
    }

    /// `true` once the persistent experiment latch halted (or failed closed). Permanent for this
    /// gateway: the process must exit with [`mm_risk::RISK_HALT_EXIT_CODE`].
    pub fn is_experiment_halted(&self) -> bool {
        self.experiment_halted.load(Ordering::SeqCst)
    }

    /// Halts the risk guard and immediately dispatches `cancel_all()` across all tracked instruments.
    pub async fn halt_and_cancel_all(&self, reason: String) -> Result<(), GatewayError> {
        let targets = self.halt_and_mark_all_pending(reason);
        self.dispatch_cancel_all(&targets, self.clock.now_mono_ns())
            .await
    }

    /// Halts the guard and marks every tracked instrument pending for `cancel_all` (an explicit
    /// halt re-covers instruments even if an earlier halt's cancel_all was confirmed). Returns
    /// the pending targets for the caller to dispatch.
    fn halt_and_mark_all_pending(&self, reason: String) -> Vec<(VenueId, SymbolId)> {
        // Lock order: self.guard -> self.state.
        let mut g = self.guard.lock();
        let mut st = self.state.lock();
        halt_and_mark_all_pending_locked(&mut g, &mut st, reason)
    }

    /// Latches the permanent experiment halt: halts the guard, marks every tracked instrument
    /// pending for `cancel_all`, and only then sets `experiment_halted`, all under the
    /// `guard -> state` locks. Whoever sees the flag (a concurrent sync, `operator_reset_halt`)
    /// therefore also finds the guard halted and the cancel armed. Returns the targets to
    /// dispatch for the call that latched it, `None` if it was already latched.
    fn latch_experiment_halt(&self, reason: String) -> Option<Vec<(VenueId, SymbolId)>> {
        // Lock order: self.guard -> self.state.
        let mut g = self.guard.lock();
        let mut st = self.state.lock();
        if self.experiment_halted.load(Ordering::SeqCst) {
            return None;
        }
        let targets = halt_and_mark_all_pending_locked(&mut g, &mut st, reason);
        self.experiment_halted.store(true, Ordering::SeqCst);
        Some(targets)
    }

    /// Dispatches `targets` when a kill-switch just armed them, otherwise retries whatever is
    /// still pending (at most once per second).
    async fn dispatch_or_retry_cancel_all(
        &self,
        targets: Option<Vec<(VenueId, SymbolId)>>,
        now_mono_ns: u64,
    ) -> Result<(), GatewayError> {
        match targets {
            Some(targets) if !targets.is_empty() => {
                info!(
                    instruments = targets.len(),
                    "kill-switch tripped; dispatching cancel_all"
                );
                self.dispatch_cancel_all(&targets, now_mono_ns).await
            }
            _ => self.retry_pending_cancel_all(now_mono_ns).await.map(|_| ()),
        }
    }

    /// Calls `inner.cancel_all` for each target. Confirmed instruments leave the pending set;
    /// failed ones stay pending (never silently latched as done) and are retried by later checks.
    async fn dispatch_cancel_all(
        &self,
        instruments: &[(VenueId, SymbolId)],
        attempt_mono_ns: u64,
    ) -> Result<(), GatewayError> {
        if instruments.is_empty() {
            return Ok(());
        }
        self.state.lock().last_cancel_all_attempt_mono_ns = Some(attempt_mono_ns);
        let mut first_err: Option<GatewayError> = None;
        let mut confirmed = Vec::with_capacity(instruments.len());
        for &(venue, symbol) in instruments {
            match self.inner.cancel_all(venue, symbol).await {
                Ok(()) => confirmed.push((venue, symbol)),
                Err(err) => {
                    error!(
                        venue = %venue,
                        symbol = %symbol,
                        error = %err,
                        "RiskGuardedGateway kill-switch cancel_all FAILED; instrument stays pending and will be retried"
                    );
                    if first_err.is_none() {
                        first_err = Some(err);
                    }
                }
            }
        }
        self.on_cancel_all_confirmed(&confirmed);
        match first_err {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }

    /// A confirmed venue-wide cancel removes the instrument from the pending kill-switch set and
    /// releases every resting-exposure reservation on it.
    fn on_cancel_all_confirmed(&self, confirmed: &[(VenueId, SymbolId)]) {
        if confirmed.is_empty() {
            return;
        }
        // Lock order: self.guard -> self.state.
        let mut g = self.guard.lock();
        let mut st = self.state.lock();
        for &(venue, symbol) in confirmed {
            st.cancel_all_pending.remove(&(venue, symbol));
            let released = g.release_open_orders_for(venue, symbol);
            if released > 0 {
                info!(venue = %venue, symbol = %symbol, released, "cancel_all confirmed; released resting exposure");
            }
        }
    }

    /// Retries unconfirmed kill-switch cancels (at most once per second). Returns `Ok(true)` when
    /// no instrument is pending anymore.
    pub async fn retry_pending_cancel_all(&self, now_mono_ns: u64) -> Result<bool, GatewayError> {
        let targets = {
            let st = self.state.lock();
            if st.cancel_all_pending.is_empty() {
                return Ok(true);
            }
            let due = st.last_cancel_all_attempt_mono_ns.is_none_or(|last| {
                now_mono_ns.saturating_sub(last) >= CANCEL_ALL_RETRY_INTERVAL_NS
            });
            if !due {
                return Ok(false);
            }
            st.cancel_all_pending.iter().copied().collect::<Vec<_>>()
        };
        warn!(
            pending = targets.len(),
            "retrying unconfirmed kill-switch cancel_all"
        );
        self.dispatch_cancel_all(&targets, now_mono_ns).await?;
        Ok(self.state.lock().cancel_all_pending.is_empty())
    }

    /// Anchors the dead-man's switch initial startup grace period on the underlying `HardRiskGuard`.
    pub fn arm_dead_mans_switch(&self, startup_mono_ns: u64) {
        self.guard.lock().arm_dead_mans_switch(startup_mono_ns);
    }

    /// Explicitly resets the underlying `HardRiskGuard` halt latch and clears the local kill-switch
    /// `cancel_all` state so future kill-switch trips will trigger `cancel_all` again.
    ///
    /// Refused (`Err(InvalidRequest)`, nothing reset) once the persistent experiment latch has
    /// halted: only a new signed-off experiment id can trade again. With an experiment latch
    /// attached, `reset_daily_pnl_baseline` is always refused: it would erase the losses carried
    /// from earlier runs from the pre-trade kill-switch.
    pub fn operator_reset_halt(
        &self,
        operator_reason: &str,
        reset_daily_pnl_baseline: bool,
    ) -> Result<(), GatewayError> {
        if reset_daily_pnl_baseline && self.experiment.is_some() {
            error!(
                operator_reason,
                "operator_reset_halt REFUSED: resetting the daily PnL baseline would erase the experiment's carried losses"
            );
            return Err(GatewayError::InvalidRequest(
                "reset_daily_pnl_baseline is refused while an experiment loss-cap latch is attached (it would erase the experiment's carried losses from the pre-trade kill-switch); reset with reset_daily_pnl_baseline=false".to_string(),
            ));
        }
        // Lock order: self.guard -> self.state. `experiment_halted` is only set under the guard
        // lock, so checking it here cannot race a latch halt into undoing it.
        let mut g = self.guard.lock();
        if self.is_experiment_halted() {
            error!(
                operator_reason,
                "operator_reset_halt REFUSED: the experiment loss-cap latch is permanently halted"
            );
            return Err(GatewayError::InvalidRequest(
                "experiment loss-cap latch is permanently halted; exit and start a new signed-off experiment instead of resetting".to_string(),
            ));
        }
        g.operator_reset_halt(operator_reason, reset_daily_pnl_baseline);
        let mut st = self.state.lock();
        st.cancel_all_triggered = false;
        st.cancel_all_pending.clear();
        Ok(())
    }

    /// Updates reference mid directly in `HardRiskGuard`'s ledger and tracks the instrument. A
    /// mark-to-market loss reaching the cap halts immediately (cancel_all dispatches on the next
    /// `poll_reports()` / `check_dead_mans_switch()`).
    pub fn update_reference_mid(&self, venue: VenueId, symbol: SymbolId, mid: Price) {
        if mid.is_positive() {
            let now_ns = self.clock.now_mono_ns();
            // Lock order: self.guard -> self.state.
            let mut g = self.guard.lock();
            g.record_market_data(venue, symbol, mid, now_ns);
            let mut st = self.state.lock();
            st.active_instruments.insert((venue, symbol));
            check_mark_to_market_locked(&mut g, &mut st);
        }
    }

    /// Feeds a normalized market event into the local per-instrument `L2Book<10>` cache and
    /// `HardRiskGuard`'s market-data staleness / mark-to-market ledger. A mark-to-market loss
    /// reaching the cap halts immediately (see [`Self::update_reference_mid`]).
    pub fn on_market_event(&self, event: &NormalizedEvent) {
        let now_ns = if event.timings.wire_recv_mono_ns > 0 {
            event.timings.wire_recv_mono_ns
        } else {
            self.clock.now_mono_ns()
        };

        // Lock order: self.guard -> self.state.
        let mut g = self.guard.lock();
        let mut st = self.state.lock();
        let key = (event.venue, event.symbol);

        let mid_opt = extract_mid_price(&mut st.books, key, event.seq, &event.payload);
        if let Some(mid) = mid_opt {
            g.record_market_data(event.venue, event.symbol, mid, now_ns);
            st.active_instruments.insert(key);
            check_mark_to_market_locked(&mut g, &mut st);
        } else {
            g.record_heartbeat(now_ns);
        }
    }

    /// Feeds an executed venue fill into `HardRiskGuard`'s position & PnL ledger.
    ///
    /// Fills of orders submitted through this gateway are de-duplicated against the cumulative
    /// fill state seen in `poll_reports()`, so feeding both sources never double counts. A fill
    /// that takes the loss to the cap halts immediately and arms `cancel_all`; it is dispatched
    /// (and the experiment latch persisted) by the next `poll_reports()` /
    /// `check_dead_mans_switch()`, because this method cannot await.
    pub fn on_fill(&self, fill: &Fill) {
        // Lock order: self.guard -> self.state.
        let mut g = self.guard.lock();
        let mut st = self.state.lock();
        st.active_instruments.insert((fill.venue, fill.symbol));
        if Self::apply_explicit_fill_locked(&mut g, &mut st, fill) {
            st.latch_dirty = true;
        }
        g.check_loss_kill_switch();
        if g.is_halted() && trigger_cancel_all_locked(&mut st) {
            warn!(
                client_order_id = %fill.client_order_id,
                reason = ?g.halted_reason(),
                "kill-switch tripped by on_fill; cancel_all dispatches on the next poll_reports / check_dead_mans_switch"
            );
        }
    }

    /// Applies a venue `Fill` under the locks. Returns `true` when it changed the ledger.
    fn apply_explicit_fill_locked(
        g: &mut HardRiskGuard,
        st: &mut GuardedState,
        fill: &Fill,
    ) -> bool {
        let Some(order) = st.orders.get_mut(&fill.client_order_id) else {
            st.book_fill(g, fill.clone());
            return true;
        };
        if order.venue != fill.venue || order.symbol != fill.symbol || order.side != fill.side {
            error!(
                client_order_id = %fill.client_order_id,
                order_venue = %order.venue,
                fill_venue = %fill.venue,
                order_symbol = %order.symbol,
                fill_symbol = %fill.symbol,
                order_side = ?order.side,
                fill_side = ?fill.side,
                "venue fill disagrees with the submitted order; applying the venue fill as-is"
            );
            st.book_fill(g, fill.clone());
            return true;
        }
        let qty = fill.qty.raw() as i128;
        order.explicit = CumFill {
            qty_e8: order.explicit.qty_e8.saturating_add(qty),
            notional_e16: order
                .explicit
                .notional_e16
                .saturating_add(qty.saturating_mul(fill.price.raw() as i128)),
            fee_e8: order.explicit.fee_e8.saturating_add(fill.fee_e8 as i128),
        };
        let (venue, symbol, side) = (order.venue, order.symbol, order.side);
        let Some(delta) = order.take_unapplied_fill() else {
            return false;
        };
        match delta_to_fill(
            fill.client_order_id,
            venue,
            symbol,
            side,
            delta,
            fill.fill_wall_ns,
        ) {
            Ok(f) => {
                let is_maker = fill.is_maker;
                st.book_fill(g, Fill { is_maker, ..f });
                true
            }
            Err(FillDeltaError::Unpriced { cid, qty_e8 }) => {
                let reason = format!(
                    "unpriced fill delta for client_order_id {cid} (qty_e8={qty_e8}); accounting unreliable"
                );
                error!(reason = %reason, "RiskGuardedGateway halting");
                g.halt(reason);
                false
            }
        }
    }

    /// Evaluates the dead-man's switch and the loss kill-switch (which also catches
    /// mark-to-market losses) at `now_mono_ns`, persists a dirty experiment latch, and dispatches
    /// `cancel_all()` across all tracked instruments for any halt that has not dispatched yet.
    /// Also retries any kill-switch `cancel_all` that has not been confirmed. Returns whether the
    /// dead-man's switch tripped.
    pub async fn check_dead_mans_switch(&self, now_mono_ns: u64) -> Result<bool, GatewayError> {
        let (tripped, fresh_targets, latch_dirty) = {
            // Lock order: self.guard -> self.state.
            let mut g = self.guard.lock();
            let tripped = g.check_dead_mans_switch(now_mono_ns);
            g.check_loss_kill_switch();
            let mut st = self.state.lock();
            let fresh = fresh_cancel_targets_locked(&g, &mut st);
            (tripped, fresh, st.latch_dirty)
        };
        let targets = self
            .sync_dirty_latch(latch_dirty, fresh_targets, "dead-man's switch check")
            .await;
        self.dispatch_or_retry_cancel_all(targets, now_mono_ns)
            .await?;
        Ok(tripped)
    }

    /// Records exchange-reported account equity in the persistent experiment latch together with
    /// the current ledger PnL (one atomic write). On a cap breach the guard is halted and
    /// `cancel_all` dispatched; `Ok(Halted)` is returned even if that cancel failed (failed
    /// instruments stay pending and are retried), and the caller must then exit with
    /// [`mm_risk::RISK_HALT_EXIT_CODE`].
    pub async fn check_exchange_equity(
        &self,
        live_equity_e8: i128,
    ) -> Result<ExperimentLatchStatus, GatewayError> {
        let now_mono_ns = self.clock.now_mono_ns();
        match self.sync_experiment_latch(Some(live_equity_e8)).await {
            LatchSync::Detached => Err(GatewayError::InvalidRequest(
                "check_exchange_equity requires a gateway built with_experiment_latch".to_string(),
            )),
            LatchSync::Trading(status) => Ok(status),
            LatchSync::Halted {
                reason,
                cancel_targets,
            } => {
                if let Err(err) = self
                    .dispatch_or_retry_cancel_all(Some(cancel_targets), now_mono_ns)
                    .await
                {
                    error!(
                        error = %err,
                        "cancel_all after experiment latch HALT failed; instruments stay pending for retry (latch remains halted)"
                    );
                }
                Ok(ExperimentLatchStatus::Halted { reason })
            }
            LatchSync::Failed {
                error,
                cancel_targets,
            } => {
                if let Err(err) = self
                    .dispatch_or_retry_cancel_all(Some(cancel_targets), now_mono_ns)
                    .await
                {
                    error!(
                        error = %err,
                        "cancel_all after experiment latch failure failed; instruments stay pending for retry"
                    );
                }
                Err(GatewayError::Internal(error))
            }
        }
    }

    /// Persists the ledger when the latch is dirty and merges a latch halt into the pending
    /// cancel targets, so a fill that trips both the guard and the latch dispatches `cancel_all`
    /// exactly once (the latch halt re-covers every instrument).
    async fn sync_dirty_latch(
        &self,
        latch_dirty: bool,
        fresh_targets: Option<Vec<(VenueId, SymbolId)>>,
        context: &'static str,
    ) -> Option<Vec<(VenueId, SymbolId)>> {
        if !latch_dirty {
            return fresh_targets;
        }
        match self.sync_experiment_latch(None).await {
            LatchSync::Detached | LatchSync::Trading(_) => fresh_targets,
            LatchSync::Halted {
                reason,
                cancel_targets,
            } => {
                error!(context, reason = %reason, "experiment latch HALTED while persisting the ledger");
                if cancel_targets.is_empty() {
                    fresh_targets
                } else {
                    Some(cancel_targets)
                }
            }
            LatchSync::Failed {
                error,
                cancel_targets,
            } => {
                error!(context, error = %error, "experiment latch sync failed; failing closed");
                if cancel_targets.is_empty() {
                    fresh_targets
                } else {
                    Some(cancel_targets)
                }
            }
        }
    }

    /// Persists the current ledger PnL (and optional venue equity) to the experiment latch in one
    /// atomic write, off the Tokio worker. The ledger snapshot is taken on the blocking thread
    /// while holding the latch lock (lock order: experiment -> guard), so concurrent syncs write
    /// in snapshot order and an older snapshot can never overwrite a newer one.
    async fn sync_experiment_latch(&self, live_equity_e8: Option<i128>) -> LatchSync {
        let Some(latch) = self.experiment.as_ref().map(Arc::clone) else {
            return LatchSync::Detached;
        };
        let guard = Arc::clone(&self.guard);
        // Taken before the snapshot: fills applied after this point mark the latch dirty again.
        let was_dirty = std::mem::take(&mut self.state.lock().latch_dirty);
        let joined = tokio::task::spawn_blocking(move || {
            let mut latch = latch.lock();
            let (realized, fees, unrealized) = {
                let g = guard.lock();
                let ledger = g.ledger();
                (
                    ledger.total_realized_pnl_e8(),
                    ledger.total_fees_e8(),
                    ledger.total_unrealized_pnl_e8(),
                )
            };
            latch.record_pnl_and_equity(realized, fees, unrealized, live_equity_e8)
        })
        .await;
        let failure = match joined {
            Ok(Ok(ExperimentLatchStatus::Halted { reason })) => {
                let cancel_targets = self
                    .latch_experiment_halt(format!("experiment loss cap: {reason}"))
                    .unwrap_or_default();
                return LatchSync::Halted {
                    reason,
                    cancel_targets,
                };
            }
            Ok(Ok(status)) => return LatchSync::Trading(status),
            Ok(Err(err)) => format!("experiment latch failure (failing closed): {err}"),
            Err(join_err) => {
                format!("experiment latch persistence task failed (failing closed): {join_err}")
            }
        };
        if was_dirty {
            // Retry persisting on the next sync.
            self.state.lock().latch_dirty = true;
        }
        let cancel_targets = self
            .latch_experiment_halt(failure.clone())
            .unwrap_or_default();
        LatchSync::Failed {
            error: failure,
            cancel_targets,
        }
    }

    /// Applies cumulative report state under the locks. Returns `true` when new fills were applied.
    fn apply_reports_locked(
        g: &mut HardRiskGuard,
        st: &mut GuardedState,
        reports: &[ExecutionReport],
    ) -> bool {
        let mut applied_any = false;
        for report in reports {
            let cid = report.client_order_id;
            let Some(order) = st.orders.get_mut(&cid) else {
                if report.filled_qty.is_positive() {
                    st.untracked_fill_reports = st.untracked_fill_reports.saturating_add(1);
                    error!(
                        client_order_id = %cid,
                        venue = %report.venue,
                        symbol = %report.symbol,
                        filled_qty = %report.filled_qty,
                        status = ?report.status,
                        untracked_total = st.untracked_fill_reports,
                        "fill report for an order not submitted through RiskGuardedGateway; side unknown, NOT applied (reconcile positions from the venue)"
                    );
                }
                continue;
            };
            if order.venue != report.venue || order.symbol != report.symbol {
                error!(
                    client_order_id = %cid,
                    order_venue = %order.venue,
                    report_venue = %report.venue,
                    order_symbol = %order.symbol,
                    report_symbol = %report.symbol,
                    "execution report instrument disagrees with the submitted order; ignoring report"
                );
                continue;
            }
            let filled = report.filled_qty.raw() as i128;
            if filled > order.reported.qty_e8 {
                let Some(avg_px) = report.avg_fill_price.filter(|p| p.is_positive()) else {
                    let reason = format!(
                        "execution report for client_order_id {cid} has filled_qty {} without a positive avg_fill_price; accounting unreliable",
                        report.filled_qty
                    );
                    error!(reason = %reason, "RiskGuardedGateway halting");
                    g.halt(reason);
                    continue;
                };
                order.reported = CumFill {
                    qty_e8: filled,
                    notional_e16: filled.saturating_mul(avg_px.raw() as i128),
                    fee_e8: report.fee_e8 as i128,
                };
            } else if filled < order.reported.qty_e8 {
                warn!(
                    client_order_id = %cid,
                    reported_qty = %report.filled_qty,
                    known_qty_e8 = order.reported.qty_e8,
                    "stale execution report with lower cumulative fill; keeping the higher state"
                );
            }
            let (venue, symbol, side) = (order.venue, order.symbol, order.side);
            if let Some(delta) = order.take_unapplied_fill() {
                match delta_to_fill(cid, venue, symbol, side, delta, report.ts_wall_ns) {
                    Ok(fill) => {
                        st.book_fill(g, fill);
                        applied_any = true;
                    }
                    Err(FillDeltaError::Unpriced { cid, qty_e8 }) => {
                        let reason = format!(
                            "unpriced fill delta for client_order_id {cid} (qty_e8={qty_e8}); accounting unreliable"
                        );
                        error!(reason = %reason, "RiskGuardedGateway halting");
                        g.halt(reason);
                    }
                }
            }
            if report.status.is_terminal() {
                g.release_open_order(cid);
            }
        }
        applied_any
    }

    /// Tracks newly reserved orders, evicting the oldest entries that are no longer open.
    fn track_orders_locked(g: &HardRiskGuard, st: &mut GuardedState, intents: &[OrderIntent]) {
        for intent in intents {
            st.orders.insert(
                intent.client_order_id,
                TrackedOrder {
                    venue: intent.venue,
                    symbol: intent.symbol,
                    side: intent.side,
                    applied: CumFill::default(),
                    explicit: CumFill::default(),
                    reported: CumFill::default(),
                },
            );
            st.order_fifo.push_back(intent.client_order_id);
        }
        // Open orders are never evicted (their count is capped by the guard's reservations).
        let mut budget = st.order_fifo.len();
        while st.orders.len() > MAX_TRACKED_ORDERS && budget > 0 {
            budget -= 1;
            let Some(cid) = st.order_fifo.pop_front() else {
                break;
            };
            if g.open_order(cid).is_some() {
                st.order_fifo.push_back(cid);
            } else {
                st.orders.remove(&cid);
            }
        }
    }

    fn release_reservations(&self, cids: impl IntoIterator<Item = ClientOrderId>) {
        let mut g = self.guard.lock();
        for cid in cids {
            g.release_open_order(cid);
        }
    }
}

/// Converts an applied cumulative delta into a guard `Fill` at the delta's VWAP.
fn delta_to_fill(
    cid: ClientOrderId,
    venue: VenueId,
    symbol: SymbolId,
    side: Side,
    delta: CumFill,
    fill_wall_ns: i64,
) -> Result<Fill, FillDeltaError> {
    let px_e8 = delta.notional_e16 / delta.qty_e8;
    if px_e8 <= 0 || px_e8 > i64::MAX as i128 || delta.qty_e8 > i64::MAX as i128 {
        return Err(FillDeltaError::Unpriced {
            cid,
            qty_e8: delta.qty_e8,
        });
    }
    Ok(Fill {
        client_order_id: cid,
        exchange_order_id: None,
        venue,
        symbol,
        side,
        price: Price::from_raw(px_e8 as i64),
        qty: Qty::from_raw(delta.qty_e8 as i64),
        fee_e8: delta.fee_e8.clamp(i64::MIN as i128, i64::MAX as i128) as i64,
        // Report-derived fills do not say maker vs taker; the risk ledger does not use it.
        is_maker: false,
        fill_wall_ns,
    })
}

/// `true` for submit errors where the venue definitely did not accept the orders.
fn is_definitive_submit_rejection(err: &GatewayError) -> bool {
    matches!(
        err,
        GatewayError::Rejected(_)
            | GatewayError::InvalidRequest(_)
            | GatewayError::RateLimited(_)
            | GatewayError::Auth(_)
    )
}

#[async_trait]
impl<G> ExecutionGateway for RiskGuardedGateway<G, HardRiskGuard>
where
    G: ExecutionGateway,
{
    async fn submit(&self, intents: &[OrderIntent]) -> Result<Vec<OrderAck>, GatewayError> {
        if intents.is_empty() {
            return Ok(Vec::new());
        }

        let now_mono_ns = self.clock.now_mono_ns();

        if self.is_experiment_halted() {
            if let Err(err) = self.retry_pending_cancel_all(now_mono_ns).await {
                error!(error = %err, "pending cancel_all retry failed while experiment latch is halted; will retry");
            }
            warn!(
                batch_size = intents.len(),
                "RiskGuardedGateway blocked order batch: experiment loss-cap latch is permanently halted"
            );
            return Err(GatewayError::Rejected(
                "experiment loss-cap latch is permanently halted; exit with RISK_HALT_EXIT_CODE"
                    .to_string(),
            ));
        }

        // Scope both locks strictly before any `.await`.
        // Strict lock order: self.guard -> self.state.
        enum Blocked {
            FreshCancelAll(Vec<(VenueId, SymbolId)>),
            RetryPending,
            NoCancel,
        }
        let rejection: Option<(String, Blocked)> = {
            let mut g = self.guard.lock();
            let mut st = self.state.lock();
            for intent in intents {
                st.active_instruments.insert((intent.venue, intent.symbol));
            }
            if !g.is_halted() {
                st.cancel_all_triggered = false;
                st.cancel_all_pending.clear();
            }

            match g.check_and_reserve_batch(intents, now_mono_ns) {
                DetailedRiskDecision::Allow => {
                    Self::track_orders_locked(&g, &mut st, intents);
                    None
                }
                DetailedRiskDecision::Reject {
                    violation,
                    requires_cancel_all,
                } => {
                    let blocked = if g.is_halted() || requires_cancel_all {
                        if trigger_cancel_all_locked(&mut st) {
                            Blocked::FreshCancelAll(
                                st.cancel_all_pending.iter().copied().collect(),
                            )
                        } else {
                            Blocked::RetryPending
                        }
                    } else {
                        Blocked::NoCancel
                    };
                    warn!(
                        batch_size = intents.len(),
                        violation = %violation,
                        trigger_cancel_all = matches!(blocked, Blocked::FreshCancelAll(_)),
                        "RiskGuardedGateway blocked order batch"
                    );
                    Some((violation.to_string(), blocked))
                }
            }
        };

        if let Some((reason, blocked)) = rejection {
            // Cancel failures are logged and stay pending for retry; the order is rejected anyway.
            match blocked {
                Blocked::FreshCancelAll(targets) => {
                    let _ = self.dispatch_cancel_all(&targets, now_mono_ns).await;
                }
                Blocked::RetryPending => {
                    let _ = self.retry_pending_cancel_all(now_mono_ns).await;
                }
                Blocked::NoCancel => {}
            }
            return Err(GatewayError::Rejected(reason));
        }

        match self.inner.submit(intents).await {
            Ok(acks) => Ok(acks),
            Err(err) if is_definitive_submit_rejection(&err) => {
                self.release_reservations(intents.iter().map(|i| i.client_order_id));
                Err(err)
            }
            Err(err) => {
                error!(
                    batch_size = intents.len(),
                    first_client_order_id = %intents[0].client_order_id,
                    error = %err,
                    "submit outcome unknown; keeping reserved exposure until a report, cancel, or cancel_all confirms"
                );
                Err(err)
            }
        }
    }

    async fn cancel(&self, cancels: &[CancelRequest]) -> Result<(), GatewayError> {
        // Cancels are always risk-reducing and permitted even while halted.
        self.inner.cancel(cancels).await?;
        // The venue confirmed the cancels: release their resting exposure. Fills that raced the
        // cancel still arrive through reports and are applied to the position.
        self.release_reservations(cancels.iter().map(|c| c.client_order_id));
        Ok(())
    }

    async fn cancel_all(&self, venue: VenueId, symbol: SymbolId) -> Result<(), GatewayError> {
        self.inner.cancel_all(venue, symbol).await?;
        self.on_cancel_all_confirmed(&[(venue, symbol)]);
        Ok(())
    }

    /// Applies venue reports to the guard, evaluates the loss kill-switch (fills and
    /// mark-to-market), persists a dirty experiment latch, and dispatches `cancel_all` once for
    /// any halt that has not dispatched yet. An `Internal` error from the venue means its
    /// fill/fee accounting can no longer be trusted: the guard halts and cancels everything, and
    /// an attached experiment latch is halted permanently (persisted, so a restart cannot trade
    /// the experiment on the unreliable ledger).
    async fn poll_reports(&self) -> Result<Vec<ExecutionReport>, GatewayError> {
        let reports = match self.inner.poll_reports().await {
            Ok(reports) => reports,
            Err(GatewayError::Internal(detail)) => {
                let reason = format!("venue execution-report accounting failed: {detail}");
                error!(reason = %reason, "RiskGuardedGateway halting on venue accounting failure");
                let (targets, persist) = match &self.experiment {
                    Some(latch) => match self.latch_experiment_halt(reason.clone()) {
                        // Persisting (fsync) runs on a blocking thread while cancel_all goes out.
                        Some(targets) => {
                            let latch = Arc::clone(latch);
                            let latch_reason = reason.clone();
                            let persist = tokio::task::spawn_blocking(move || {
                                latch.lock().latch_halt(latch_reason)
                            });
                            (Some(targets), Some(persist))
                        }
                        None => (None, None),
                    },
                    None => {
                        // Lock order: self.guard -> self.state.
                        let mut g = self.guard.lock();
                        if !g.is_halted() {
                            g.halt(reason.clone());
                        }
                        let mut st = self.state.lock();
                        (fresh_cancel_targets_locked(&g, &mut st), None)
                    }
                };
                if let Err(err) = self
                    .dispatch_or_retry_cancel_all(targets, self.clock.now_mono_ns())
                    .await
                {
                    error!(error = %err, "cancel_all after venue accounting failure failed; will retry");
                }
                if let Some(persist) = persist {
                    match persist.await {
                        Ok(Ok(())) => {}
                        Ok(Err(err)) => error!(
                            error = %err,
                            "persisting the experiment latch halt FAILED; this gateway stays halted, but a restart may trade the experiment again"
                        ),
                        Err(join_err) => error!(
                            error = %join_err,
                            "experiment latch halt persistence task failed; this gateway stays halted, but a restart may trade the experiment again"
                        ),
                    }
                }
                return Err(GatewayError::Internal(reason));
            }
            Err(err) => return Err(err),
        };
        let (fresh_targets, latch_dirty) = {
            // Lock order: self.guard -> self.state.
            let mut g = self.guard.lock();
            let mut st = self.state.lock();
            if Self::apply_reports_locked(&mut g, &mut st, &reports) {
                st.latch_dirty = true;
            }
            // Unconditional: also catches mark-to-market losses booked since the last poll.
            g.check_loss_kill_switch();
            let fresh = fresh_cancel_targets_locked(&g, &mut st);
            (fresh, st.latch_dirty)
        };
        let targets = self
            .sync_dirty_latch(latch_dirty, fresh_targets, "poll_reports")
            .await;
        if let Err(err) = self
            .dispatch_or_retry_cancel_all(targets, self.clock.now_mono_ns())
            .await
        {
            error!(error = %err, "kill-switch cancel_all failed; instruments stay pending for retry");
        }
        Ok(reports)
    }
}

fn extract_mid_price(
    books: &mut HashMap<(VenueId, SymbolId), L2Book<10>>,
    key: (VenueId, SymbolId),
    seq: u64,
    payload: &MarketEvent,
) -> Option<Price> {
    match payload {
        MarketEvent::Bbo {
            bid_px, ask_px, ..
        } if *bid_px > 0 && *ask_px > 0 && bid_px <= ask_px => {
            let mid = ((*bid_px as i128) + (*ask_px as i128)) / 2;
            Some(Price::from_raw(mid as i64))
        }
        MarketEvent::BookSnapshot { bids, asks } => {
            let book = books.entry(key).or_default();
            book.apply_snapshot(bids, asks, seq);
            if !book.is_crossed() {
                book.mid_e8().filter(|&m| m > 0).map(Price::from_raw)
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
            let book = books.entry(key).or_default();
            book.apply_delta(*side, *price, *qty, seq);
            if *is_last_in_batch && !book.is_crossed() {
                book.mid_e8().filter(|&m| m > 0).map(Price::from_raw)
            } else {
                None
            }
        }
        MarketEvent::MarkFunding { mark_px, .. } if *mark_px > 0 => {
            Some(Price::from_raw(*mark_px))
        }
        _ => None,
    }
}
