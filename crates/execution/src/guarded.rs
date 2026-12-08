use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use async_trait::async_trait;
use mm_core::{
    CancelRequest, ExecutionGateway, ExecutionReport, Fill, GatewayError, MarketEvent,
    MonotonicClock, NormalizedEvent, OrderAck, OrderIntent, Price, Qty, RiskContext, RiskDecision,
    RiskGuard, SymbolId, VenueId,
};
use mm_risk::HardRiskGuard;
use parking_lot::Mutex;
use tracing::{error, warn};

/// Structural risk-enforcing decorator wrapping ANY [`ExecutionGateway`].
///
/// The wrapped gateway is intentionally private so callers cannot bypass pre-trade risk
/// verification on `submit()`. Whenever a kill-switch trips (daily loss, dead-man's switch, or
/// manual halt), the decorator automatically dispatches `cancel_all()` across all tracked
/// `(VenueId, SymbolId)` instruments.
pub struct RiskGuardedGateway<G, R = HardRiskGuard> {
    inner: G,
    guard: Arc<Mutex<R>>,
    clock: MonotonicClock,
    state: Mutex<GuardedState>,
}

#[derive(Default)]
struct GuardedState {
    reference_mids: HashMap<(VenueId, SymbolId), Price>,
    positions: HashMap<(VenueId, SymbolId), Qty>,
    daily_pnl_e8: i64,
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

    /// Updates cached reference mid used to build [`RiskContext`] on `submit()`.
    pub fn update_reference_mid(&self, venue: VenueId, symbol: SymbolId, mid: Price) {
        if mid.is_positive() {
            let mut st = self.state.lock();
            st.reference_mids.insert((venue, symbol), mid);
            st.active_instruments.insert((venue, symbol));
        }
    }

    /// Updates cached position used to build [`RiskContext`] on `submit()`.
    pub fn update_position(&self, venue: VenueId, symbol: SymbolId, qty: Qty) {
        let mut st = self.state.lock();
        st.positions.insert((venue, symbol), qty);
        st.active_instruments.insert((venue, symbol));
    }

    /// Updates cached daily PnL (`1e-8` quote units) used to build [`RiskContext`] on `submit()`.
    pub fn update_daily_pnl_e8(&self, daily_pnl_e8: i64) {
        self.state.lock().daily_pnl_e8 = daily_pnl_e8;
    }

    /// Halts the risk guard and immediately dispatches `cancel_all()` across all tracked instruments.
    pub async fn halt_and_cancel_all(&self, reason: String) -> Result<(), GatewayError> {
        let instruments = {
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
    /// Feeds a normalized market event into both the cached context and `HardRiskGuard`'s
    /// market-data staleness / mark-to-market ledger.
    pub fn on_market_event(&self, event: &NormalizedEvent) {
        let mid_opt = extract_mid_price(&event.payload);
        let now_ns = if event.timings.wire_recv_mono_ns > 0 {
            event.timings.wire_recv_mono_ns
        } else {
            self.clock.now_mono_ns()
        };

        if let Some(mid) = mid_opt {
            {
                let mut g = self.guard.lock();
                g.record_market_data(event.venue, event.symbol, mid, now_ns);
            }
            let mut st = self.state.lock();
            st.reference_mids.insert((event.venue, event.symbol), mid);
            st.active_instruments.insert((event.venue, event.symbol));
        } else {
            let mut g = self.guard.lock();
            g.record_heartbeat(now_ns);
        }
    }

    /// Feeds an executed fill into `HardRiskGuard`'s position & PnL ledger and synchronizes
    /// cached risk context state.
    pub fn on_fill(&self, fill: &Fill) {
        let (pos_qty, daily_pnl_e8) = {
            let mut g = self.guard.lock();
            g.on_fill(fill);
            let ctx = g.risk_context_for(fill.venue, fill.symbol, self.clock.now_mono_ns());
            (ctx.position_qty, ctx.daily_pnl_e8)
        };
        let mut st = self.state.lock();
        st.positions.insert((fill.venue, fill.symbol), pos_qty);
        st.daily_pnl_e8 = daily_pnl_e8;
        st.active_instruments.insert((fill.venue, fill.symbol));
    }

    /// Evaluates the dead-man's switch at `now_mono_ns`. If tripped, latches halted and
    /// immediately dispatches `cancel_all()` across all tracked instruments.
    pub async fn check_dead_mans_switch(&self, now_mono_ns: u64) -> Result<bool, GatewayError> {
        let instruments = {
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
impl<G, R> ExecutionGateway for RiskGuardedGateway<G, R>
where
    G: ExecutionGateway,
    R: RiskGuard + Send,
{
    async fn submit(&self, intents: &[OrderIntent]) -> Result<Vec<OrderAck>, GatewayError> {
        if intents.is_empty() {
            return Ok(Vec::new());
        }

        let now_mono_ns = self.clock.now_mono_ns();

        // Scope both locks strictly before any `.await`.
        let rejection_with_cancel: Option<(String, Option<Vec<(VenueId, SymbolId)>>)> = {
            let mut st = self.state.lock();
            for intent in intents {
                st.active_instruments.insert((intent.venue, intent.symbol));
            }
            let mut g = self.guard.lock();
            if !g.is_halted() {
                st.cancel_all_dispatched = false;
            }

            let mut outcome = None;
            for intent in intents {
                let key = (intent.venue, intent.symbol);
                let position_qty = st.positions.get(&key).copied().unwrap_or(Qty::ZERO);
                let reference_mid = st.reference_mids.get(&key).copied().unwrap_or(Price::ZERO);
                let effective_now = if intent.created_mono_ns > now_mono_ns {
                    intent.created_mono_ns
                } else {
                    now_mono_ns
                };
                let ctx = RiskContext {
                    position_qty,
                    reference_mid,
                    daily_pnl_e8: st.daily_pnl_e8,
                    now_mono_ns: effective_now,
                };

                let was_halted = g.is_halted();
                match g.check_order(intent, &ctx) {
                    RiskDecision::Allow => {}
                    RiskDecision::Reject(violation) => {
                        let now_halted = g.is_halted();
                        let should_cancel_all =
                            now_halted && (!was_halted || !st.cancel_all_dispatched);
                        let cancel_targets = if should_cancel_all {
                            st.cancel_all_dispatched = true;
                            Some(st.active_instruments.iter().copied().collect::<Vec<_>>())
                        } else {
                            None
                        };
                        warn!(
                            client_order_id = %intent.client_order_id,
                            venue = %intent.venue,
                            symbol = %intent.symbol,
                            violation = %violation,
                            trigger_cancel_all = should_cancel_all,
                            "RiskGuardedGateway blocked order intent"
                        );
                        outcome = Some((violation.to_string(), cancel_targets));
                        break;
                    }
                }
            }
            outcome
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

fn extract_mid_price(payload: &MarketEvent) -> Option<Price> {
    match payload {
        MarketEvent::Bbo { bid_px, ask_px, .. } if *bid_px > 0 && *ask_px > 0 => {
            let mid = ((*bid_px as i128) + (*ask_px as i128)) / 2;
            Some(Price::from_raw(mid as i64))
        }
        MarketEvent::BookSnapshot { bids, asks } => {
            let best_bid = bids.iter().filter(|l| l.qty > 0 && l.price > 0).map(|l| l.price).max()?;
            let best_ask = asks.iter().filter(|l| l.qty > 0 && l.price > 0).map(|l| l.price).min()?;
            let mid = ((best_bid as i128) + (best_ask as i128)) / 2;
            Some(Price::from_raw(mid as i64))
        }
        MarketEvent::MarkFunding { mark_px, .. } if *mark_px > 0 => {
            Some(Price::from_raw(*mark_px))
        }
        _ => None,
    }
}
