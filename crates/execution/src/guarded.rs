use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use async_trait::async_trait;
use mm_core::{
    CancelRequest, ExecutionGateway, ExecutionReport, Fill, GatewayError, L2Book, MarketEvent,
    MonotonicClock, NormalizedEvent, OrderAck, OrderIntent, Price, RiskGuard, SymbolId, VenueId,
};
use mm_risk::{DetailedRiskDecision, HardRiskGuard};
use parking_lot::Mutex;
use tracing::{error, warn};

/// Structural risk-enforcing decorator wrapping ANY [`ExecutionGateway`].
///
/// The wrapped gateway is intentionally private so callers cannot bypass pre-trade risk
/// verification on `submit()`. Whenever a kill-switch trips (daily loss, dead-man's switch, or
/// manual halt), the decorator automatically dispatches `cancel_all()` across all tracked
/// `(VenueId, SymbolId)` instruments.
///
/// # Lock Ordering Invariant
/// Whenever both mutexes are needed, `self.guard` MUST ALWAYS be acquired BEFORE `self.state`.
/// Never acquire `self.guard` while holding `self.state`.
pub struct RiskGuardedGateway<G, R = HardRiskGuard> {
    inner: G,
    guard: Arc<Mutex<R>>,
    clock: MonotonicClock,
    state: Mutex<GuardedState>,
}

#[derive(Default)]
struct GuardedState {
    books: HashMap<(VenueId, SymbolId), L2Book<10>>,
    active_instruments: HashSet<(VenueId, SymbolId)>,
    cancel_all_dispatched: bool,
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

    /// Halts the risk guard and immediately dispatches `cancel_all()` across all tracked instruments.
    pub async fn halt_and_cancel_all(&self, reason: String) -> Result<(), GatewayError> {
        let instruments = {
            // Lock order: self.guard -> self.state.
            let mut g = self.guard.lock();
            g.halt(reason);
            let mut st = self.state.lock();
            st.cancel_all_dispatched = true;
            st.active_instruments.iter().copied().collect::<Vec<_>>()
        };
        self.dispatch_cancel_all(&instruments).await
    }

    async fn dispatch_cancel_all(
        &self,
        instruments: &[(VenueId, SymbolId)],
    ) -> Result<(), GatewayError> {
        let mut first_err: Option<GatewayError> = None;
        for &(venue, symbol) in instruments {
            if let Err(err) = self.inner.cancel_all(venue, symbol).await {
                error!(
                    venue = %venue,
                    symbol = %symbol,
                    error = %err,
                    "RiskGuardedGateway failed cancel_all during kill-switch"
                );
                if first_err.is_none() {
                    first_err = Some(err);
                }
            }
        }
        match first_err {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }
}

impl<G> RiskGuardedGateway<G, HardRiskGuard>
where
    G: ExecutionGateway,
{
    /// Anchors the dead-man's switch initial startup grace period on the underlying `HardRiskGuard`.
    pub fn arm_dead_mans_switch(&self, startup_mono_ns: u64) {
        self.guard.lock().arm_dead_mans_switch(startup_mono_ns);
    }

    /// Explicitly resets the underlying `HardRiskGuard` halt latch and clears the local
    /// `cancel_all_dispatched` latch so future kill-switch trips will trigger `cancel_all` again.
    pub fn operator_reset_halt(&self, operator_reason: &str, reset_daily_pnl_baseline: bool) {
        // Lock order: self.guard -> self.state.
        let mut g = self.guard.lock();
        g.operator_reset_halt(operator_reason, reset_daily_pnl_baseline);
        let mut st = self.state.lock();
        st.cancel_all_dispatched = false;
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

    /// Feeds an executed fill directly into `HardRiskGuard`'s position & PnL ledger.
    pub fn on_fill(&self, fill: &Fill) {
        // Lock order: self.guard -> self.state.
        let mut g = self.guard.lock();
        g.on_fill(fill);
        let mut st = self.state.lock();
        st.active_instruments.insert((fill.venue, fill.symbol));
    }

    /// Evaluates the dead-man's switch at `now_mono_ns`. If tripped, latches halted and
    /// immediately dispatches `cancel_all()` across all tracked instruments.
    pub async fn check_dead_mans_switch(&self, now_mono_ns: u64) -> Result<bool, GatewayError> {
        let instruments = {
            // Lock order: self.guard -> self.state.
            let mut g = self.guard.lock();
            if !g.check_dead_mans_switch(now_mono_ns) {
                return Ok(false);
            }
            let mut st = self.state.lock();
            st.cancel_all_dispatched = true;
            st.active_instruments.iter().copied().collect::<Vec<_>>()
        };
        self.dispatch_cancel_all(&instruments).await?;
        Ok(true)
    }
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
        let rejection_with_cancel: Option<(String, Option<Vec<(VenueId, SymbolId)>>)> = {
            let mut g = self.guard.lock();
            let mut st = self.state.lock();
            for intent in intents {
                st.active_instruments.insert((intent.venue, intent.symbol));
            }
            if !g.is_halted() {
                st.cancel_all_dispatched = false;
            }

            let was_halted = g.is_halted();
            match g.check_batch(intents, now_mono_ns) {
                DetailedRiskDecision::Allow => None,
                DetailedRiskDecision::Reject {
                    violation,
                    requires_cancel_all,
                } => {
                    let now_halted = g.is_halted();
                    let should_cancel_all = (now_halted || requires_cancel_all)
                        && (!was_halted || !st.cancel_all_dispatched);
                    let cancel_targets = if should_cancel_all {
                        st.cancel_all_dispatched = true;
                        Some(st.active_instruments.iter().copied().collect::<Vec<_>>())
                    } else {
                        None
                    };
                    warn!(
                        batch_size = intents.len(),
                        violation = %violation,
                        trigger_cancel_all = should_cancel_all,
                        "RiskGuardedGateway blocked order batch"
                    );
                    Some((violation.to_string(), cancel_targets))
                }
            }
        };

        if let Some((reason, cancel_targets)) = rejection_with_cancel {
            if let Some(targets) = cancel_targets {
                let _ = self.dispatch_cancel_all(&targets).await;
            }
            return Err(GatewayError::Rejected(reason));
        }

        self.inner.submit(intents).await
    }

    async fn cancel(&self, cancels: &[CancelRequest]) -> Result<(), GatewayError> {
        // Cancels are always risk-reducing and permitted even while halted.
        self.inner.cancel(cancels).await
    }

    async fn cancel_all(&self, venue: VenueId, symbol: SymbolId) -> Result<(), GatewayError> {
        self.inner.cancel_all(venue, symbol).await
    }

    async fn poll_reports(&self) -> Result<Vec<ExecutionReport>, GatewayError> {
        self.inner.poll_reports().await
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
