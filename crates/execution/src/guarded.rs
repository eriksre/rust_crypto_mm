use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;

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
///   instruments until each one confirms.
///
/// # Lock Ordering Invariant
/// Whenever both mutexes are needed, `self.guard` MUST ALWAYS be acquired BEFORE `self.state`.
/// Never acquire `self.guard` while holding `self.state`. The experiment latch mutex is only ever
/// locked on a blocking thread with no other lock held.
pub struct RiskGuardedGateway<G, R = HardRiskGuard> {
    inner: G,
    guard: Arc<Mutex<R>>,
    clock: MonotonicClock,
    state: Mutex<GuardedState>,
    experiment: Option<Arc<Mutex<ExperimentRiskLatch>>>,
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

    /// Execution reports that carried fills for orders this gateway never submitted (for example
    /// orders left over from a previous process). They cannot be attributed a side, so they are
    /// logged loudly and counted instead of being applied.
    pub fn untracked_fill_reports(&self) -> u64 {
        self.state.lock().untracked_fill_reports
    }
}

/// Marks the current halt as having triggered `cancel_all`, seeding the pending set with every
/// tracked instrument exactly once per halt. Returns `true` if this call triggered it.
fn trigger_cancel_all_locked(st: &mut GuardedState) -> bool {
    if st.cancel_all_triggered {
        return false;
    }
    st.cancel_all_triggered = true;
    let instruments: Vec<_> = st.active_instruments.iter().copied().collect();
    st.cancel_all_pending.extend(instruments);
    true
}

impl<G> RiskGuardedGateway<G, HardRiskGuard>
where
    G: ExecutionGateway,
{
    /// Builds a gateway bound to a persistent experiment loss-cap latch.
    ///
    /// Refuses to construct (`Err(Halted)`, caller must exit with
    /// [`mm_risk::RISK_HALT_EXIT_CODE`]) when the experiment already breached its cap, and seeds
    /// the guard with losses booked by earlier runs so the pre-trade kill-switch sees the whole
    /// experiment instead of restarting at `$0`.
    pub fn with_experiment_latch(
        inner: G,
        guard: Arc<Mutex<HardRiskGuard>>,
        clock: MonotonicClock,
        latch: ExperimentRiskLatch,
    ) -> Result<Self, ExperimentLatchError> {
        latch.ensure_can_trade()?;
        guard
            .lock()
            .carry_prior_session_pnl(latch.carried_net_pnl_e8());
        let mut gw = Self::new(inner, guard, clock);
        gw.experiment = Some(Arc::new(Mutex::new(latch)));
        Ok(gw)
    }

    /// Halts the risk guard and immediately dispatches `cancel_all()` across all tracked instruments.
    pub async fn halt_and_cancel_all(&self, reason: String) -> Result<(), GatewayError> {
        let targets = {
            // Lock order: self.guard -> self.state.
            let mut g = self.guard.lock();
            g.halt(reason);
            let mut st = self.state.lock();
            // An explicit halt always re-covers every instrument, even if an earlier halt's
            // cancel_all was already confirmed.
            st.cancel_all_triggered = true;
            let instruments: Vec<_> = st.active_instruments.iter().copied().collect();
            st.cancel_all_pending.extend(instruments);
            st.cancel_all_pending.iter().copied().collect::<Vec<_>>()
        };
        self.dispatch_cancel_all(&targets, self.clock.now_mono_ns())
            .await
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
    /// `cancel_all` state so future kill-switch trips will trigger `cancel_all` again. A persisted
    /// experiment latch is NOT cleared (only a new experiment id can trade again).
    pub fn operator_reset_halt(&self, operator_reason: &str, reset_daily_pnl_baseline: bool) {
        // Lock order: self.guard -> self.state.
        let mut g = self.guard.lock();
        g.operator_reset_halt(operator_reason, reset_daily_pnl_baseline);
        let mut st = self.state.lock();
        st.cancel_all_triggered = false;
        st.cancel_all_pending.clear();
    }

    /// Updates reference mid directly in `HardRiskGuard`'s ledger and tracks the instrument.
    pub fn update_reference_mid(&self, venue: VenueId, symbol: SymbolId, mid: Price) {
        if mid.is_positive() {
            let now_ns = self.clock.now_mono_ns();
            // Lock order: self.guard -> self.state.
            let mut g = self.guard.lock();
            g.record_market_data(venue, symbol, mid, now_ns);
            let mut st = self.state.lock();
            st.active_instruments.insert((venue, symbol));
        }
    }

    /// Feeds a normalized market event into the local per-instrument `L2Book<10>` cache and
    /// `HardRiskGuard`'s market-data staleness / mark-to-market ledger.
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
        } else {
            g.record_heartbeat(now_ns);
        }
    }

    /// Feeds an executed venue fill into `HardRiskGuard`'s position & PnL ledger.
    ///
    /// Fills of orders submitted through this gateway are de-duplicated against the cumulative
    /// fill state seen in `poll_reports()`, so feeding both sources never double counts.
    pub fn on_fill(&self, fill: &Fill) {
        // Lock order: self.guard -> self.state.
        let mut g = self.guard.lock();
        let mut st = self.state.lock();
        st.active_instruments.insert((fill.venue, fill.symbol));
        let Some(order) = st.orders.get_mut(&fill.client_order_id) else {
            g.on_fill(fill);
            return;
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
            g.on_fill(fill);
            return;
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
        if let Some(delta) = order.take_unapplied_fill() {
            match delta_to_fill(fill.client_order_id, venue, symbol, side, delta, fill.fill_wall_ns)
            {
                Ok(f) => g.on_fill(&f),
                Err(FillDeltaError::Unpriced { cid, qty_e8 }) => {
                    let reason = format!(
                        "unpriced fill delta for client_order_id {cid} (qty_e8={qty_e8}); accounting unreliable"
                    );
                    error!(reason = %reason, "RiskGuardedGateway halting");
                    g.halt(reason);
                }
            }
        }
    }

    /// Evaluates the dead-man's switch at `now_mono_ns`. If tripped, latches halted and
    /// immediately dispatches `cancel_all()` across all tracked instruments. Also retries any
    /// kill-switch `cancel_all` that has not been confirmed yet.
    pub async fn check_dead_mans_switch(&self, now_mono_ns: u64) -> Result<bool, GatewayError> {
        let (tripped, fresh_targets) = {
            // Lock order: self.guard -> self.state.
            let mut g = self.guard.lock();
            let tripped = g.check_dead_mans_switch(now_mono_ns);
            let fresh = if tripped {
                let mut st = self.state.lock();
                trigger_cancel_all_locked(&mut st)
                    .then(|| st.cancel_all_pending.iter().copied().collect::<Vec<_>>())
            } else {
                None
            };
            (tripped, fresh)
        };
        match fresh_targets {
            Some(targets) => self.dispatch_cancel_all(&targets, now_mono_ns).await?,
            None => {
                self.retry_pending_cancel_all(now_mono_ns).await?;
            }
        }
        Ok(tripped)
    }

    /// Records exchange-reported account equity in the persistent experiment latch (together with
    /// the current ledger PnL). On a cap breach the guard is halted and `cancel_all` dispatched;
    /// the caller must then exit with [`mm_risk::RISK_HALT_EXIT_CODE`].
    pub async fn check_exchange_equity(
        &self,
        live_equity_e8: i128,
    ) -> Result<ExperimentLatchStatus, GatewayError> {
        self.sync_experiment_latch(Some(live_equity_e8))
            .await?
            .ok_or_else(|| {
                GatewayError::InvalidRequest(
                    "check_exchange_equity requires a gateway built with_experiment_latch"
                        .to_string(),
                )
            })
    }

    /// Persists the current ledger PnL (and optional venue equity) to the experiment latch off the
    /// Tokio worker. Returns `Ok(None)` when no latch is attached.
    async fn sync_experiment_latch(
        &self,
        live_equity_e8: Option<i128>,
    ) -> Result<Option<ExperimentLatchStatus>, GatewayError> {
        let Some(latch) = self.experiment.as_ref().map(Arc::clone) else {
            return Ok(None);
        };
        let (realized, fees, unrealized) = {
            let g = self.guard.lock();
            let ledger = g.ledger();
            (
                ledger.total_realized_pnl_e8(),
                ledger.total_fees_e8(),
                ledger.total_unrealized_pnl_e8(),
            )
        };
        let joined = tokio::task::spawn_blocking(move || {
            let mut latch = latch.lock();
            let status = latch.record_ledger_pnl(realized, fees, unrealized)?;
            match live_equity_e8 {
                Some(equity) if !status.is_halted() => latch.check_exchange_equity(equity),
                _ => Ok(status),
            }
        })
        .await;
        let failure = match joined {
            Ok(Ok(ExperimentLatchStatus::Halted { reason })) => {
                self.halt_and_cancel_all(format!("experiment loss cap: {reason}"))
                    .await?;
                return Ok(Some(ExperimentLatchStatus::Halted { reason }));
            }
            Ok(Ok(status)) => return Ok(Some(status)),
            Ok(Err(err)) => format!("experiment latch failure (failing closed): {err}"),
            Err(join_err) => {
                format!("experiment latch persistence task failed (failing closed): {join_err}")
            }
        };
        self.halt_and_cancel_all(failure.clone()).await?;
        Err(GatewayError::Internal(failure))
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
                        g.on_fill(&fill);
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

    async fn poll_reports(&self) -> Result<Vec<ExecutionReport>, GatewayError> {
        let reports = self.inner.poll_reports().await?;
        let (applied_fills, fresh_targets) = {
            // Lock order: self.guard -> self.state.
            let mut g = self.guard.lock();
            let mut st = self.state.lock();
            let applied = Self::apply_reports_locked(&mut g, &mut st, &reports);
            if applied {
                g.check_loss_kill_switch();
            }
            let fresh = if g.is_halted() && trigger_cancel_all_locked(&mut st) {
                Some(st.cancel_all_pending.iter().copied().collect::<Vec<_>>())
            } else {
                None
            };
            (applied, fresh)
        };
        if applied_fills {
            // Persist the new PnL; a cap breach halts and dispatches cancel_all inside.
            if let Err(err) = self.sync_experiment_latch(None).await {
                error!(error = %err, "experiment latch sync failed after fills");
            }
        }
        match fresh_targets {
            Some(targets) => {
                info!(
                    instruments = targets.len(),
                    "kill-switch tripped while applying fills; dispatching cancel_all"
                );
                if let Err(err) = self
                    .dispatch_cancel_all(&targets, self.clock.now_mono_ns())
                    .await
                {
                    error!(error = %err, "cancel_all after fill-triggered halt failed; will retry");
                }
            }
            None => {
                if let Err(err) = self
                    .retry_pending_cancel_all(self.clock.now_mono_ns())
                    .await
                {
                    error!(error = %err, "pending cancel_all retry failed; will retry");
                }
            }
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
