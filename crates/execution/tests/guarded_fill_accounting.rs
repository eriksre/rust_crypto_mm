//! `RiskGuardedGateway` post-trade promises:
//! - cumulative `ExecutionReport` fill state reaches `HardRiskGuard` exactly once (also when the
//!   same fills arrive through `on_fill`), and terminal reports release resting exposure;
//! - a losing fill halts and cancels immediately, without waiting for the next submit;
//! - a failed kill-switch `cancel_all` is retried until the venue confirms it;
//! - the persistent experiment latch halts on venue equity drawdown and blocks restarts;
//! - a losing `on_fill` or mark-to-market move halts at once and is persisted to the latch;
//! - a latch halt stays reported (and permanent) even when its cancel_all fails;
//! - an experiment gateway never runs a looser in-memory loss cap than the latch, never resets
//!   the carried daily PnL baseline, and persists a venue accounting failure as a latch halt.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use async_trait::async_trait;
use mm_core::{
    CancelRequest, ClientOrderId, EventTimings, ExecutionGateway, ExecutionReport, Fill,
    GatewayError, MarketEvent, MonotonicClock, NormalizedEvent, OrderAck, OrderIntent, OrderStatus,
    Price, Qty, RiskGuard, SCALE, Side, SymbolId, TimeInForce, VenueId,
};
use mm_execution::RiskGuardedGateway;
use mm_risk::{
    DEFAULT_MAX_EXPERIMENT_LOSS_E8, ExperimentLatchConfig, ExperimentLatchError,
    ExperimentLatchStatus, ExperimentRiskLatch, HaltPolicy, HardRiskGuard, RiskLimits,
};
use parking_lot::Mutex;

const VENUE: VenueId = VenueId::GateFutures;
const BTC: SymbolId = SymbolId(0);
const USD: i64 = SCALE;

/// Scripted venue: accepts every order, returns queued reports, and fails `cancel_all` a
/// configurable number of times before confirming.
#[derive(Default)]
struct ScriptedVenue {
    reports: Mutex<Vec<ExecutionReport>>,
    /// When set, every `poll_reports` fails with `Internal` (the venue's accounting broke).
    accounting_failure: Mutex<Option<String>>,
    cancel_all_failures_left: AtomicUsize,
    cancel_all_attempts: AtomicUsize,
    cancel_all_confirmed: AtomicUsize,
}

/// Shared handle so the test keeps observing the venue the gateway owns.
#[derive(Clone, Default)]
struct Venue(Arc<ScriptedVenue>);

impl std::ops::Deref for Venue {
    type Target = ScriptedVenue;
    fn deref(&self) -> &ScriptedVenue {
        &self.0
    }
}

#[async_trait]
impl ExecutionGateway for Venue {
    async fn submit(&self, intents: &[OrderIntent]) -> Result<Vec<OrderAck>, GatewayError> {
        Ok(intents
            .iter()
            .map(|i| OrderAck {
                client_order_id: i.client_order_id,
                exchange_order_id: None,
                ack_mono_ns: 1,
            })
            .collect())
    }
    async fn cancel(&self, _cancels: &[CancelRequest]) -> Result<(), GatewayError> {
        Ok(())
    }
    async fn cancel_all(&self, _venue: VenueId, _symbol: SymbolId) -> Result<(), GatewayError> {
        self.cancel_all_attempts.fetch_add(1, Ordering::SeqCst);
        let left = self.cancel_all_failures_left.load(Ordering::SeqCst);
        if left > 0 {
            self.cancel_all_failures_left
                .store(left - 1, Ordering::SeqCst);
            return Err(GatewayError::Timeout("venue cancel_all timed out".into()));
        }
        self.cancel_all_confirmed.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
    async fn poll_reports(&self) -> Result<Vec<ExecutionReport>, GatewayError> {
        if let Some(detail) = self.accounting_failure.lock().clone() {
            return Err(GatewayError::Internal(detail));
        }
        Ok(std::mem::take(&mut *self.reports.lock()))
    }
}

fn limits() -> RiskLimits {
    RiskLimits {
        max_order_notional_e8: 500 * USD as i128,
        max_symbol_position_notional_e8: 1_000 * USD as i128,
        max_portfolio_gross_notional_e8: 2_000 * USD as i128,
        max_portfolio_net_notional_e8: 1_500 * USD as i128,
        max_daily_loss_e8: 35 * USD,
        max_orders_per_window: 100,
        rate_window_ns: 1_000_000_000,
        max_price_deviation_bps: 500,
        max_market_data_age_ns: 60_000_000_000,
        heartbeat_timeout_ns: 10_000_000_000,
        halt_policy: HaltPolicy::RejectAll,
    }
}

type Guarded = RiskGuardedGateway<Venue, HardRiskGuard>;

fn setup(mid_usd: i64) -> (Venue, Arc<Mutex<HardRiskGuard>>, Guarded, MonotonicClock) {
    let clock = MonotonicClock::new();
    let venue = Venue::default();
    let guard = Arc::new(Mutex::new(HardRiskGuard::try_new(limits()).unwrap()));
    let guarded = RiskGuardedGateway::new(venue.clone(), Arc::clone(&guard), clock);
    mark(&guarded, &clock, mid_usd);
    (venue, guard, guarded, clock)
}

fn mark(guarded: &Guarded, clock: &MonotonicClock, mid_usd: i64) {
    guarded.on_market_event(&NormalizedEvent {
        venue: VENUE,
        symbol: BTC,
        seq: 1,
        timings: EventTimings::from_wire(clock.now_mono_ns(), 1, 0),
        payload: MarketEvent::Bbo {
            bid_px: mid_usd * USD - USD / 100,
            bid_qty: 10 * USD,
            ask_px: mid_usd * USD + USD / 100,
            ask_qty: 10 * USD,
        },
    });
}

fn bid(cid: u64, price_usd: i64, qty_units: i64) -> OrderIntent {
    OrderIntent {
        client_order_id: ClientOrderId(cid),
        venue: VENUE,
        symbol: BTC,
        side: Side::Bid,
        price: Price::from_raw(price_usd * USD),
        qty: Qty::from_raw(qty_units * USD),
        tif: TimeInForce::PostOnly,
        reduce_only: false,
        created_mono_ns: 0,
    }
}

fn report(
    cid: u64,
    status: OrderStatus,
    filled_units_e8: i64,
    avg_px_e8: i64,
    fee_e8: i64,
) -> ExecutionReport {
    ExecutionReport {
        client_order_id: ClientOrderId(cid),
        exchange_order_id: None,
        venue: VENUE,
        symbol: BTC,
        status,
        filled_qty: Qty::from_raw(filled_units_e8),
        avg_fill_price: (avg_px_e8 > 0).then(|| Price::from_raw(avg_px_e8)),
        fee_e8,
        reject_reason: None,
        ts_wall_ns: 1,
    }
}

#[tokio::test]
async fn cumulative_reports_update_the_guard_exactly_once_and_release_exposure() {
    let (venue, guard, guarded, _clock) = setup(100);
    guarded.submit(&[bid(1, 100, 4)]).await.unwrap();
    assert_eq!(
        guard
            .lock()
            .open_order(ClientOrderId(1))
            .unwrap()
            .remaining_qty_e8,
        4 * USD as i128
    );

    // Partial fill: 1 @ $100, $0.01 fee (cumulative report fields).
    venue.reports.lock().push(report(
        1,
        OrderStatus::PartiallyFilled,
        USD,
        100 * USD,
        USD / 100,
    ));
    guarded.poll_reports().await.unwrap();
    {
        let g = guard.lock();
        let pos = g.ledger().position(VENUE, BTC).unwrap();
        assert_eq!(pos.qty_e8, USD as i128);
        assert_eq!(pos.cumulative_fees_e8, (USD / 100) as i128);
        assert_eq!(
            g.open_order(ClientOrderId(1)).unwrap().remaining_qty_e8,
            3 * USD as i128
        );
    }

    // A duplicated report plus the terminal one: cumulative 4 @ VWAP $99.25, $0.04 fees total.
    venue.reports.lock().extend([
        report(1, OrderStatus::PartiallyFilled, USD, 100 * USD, USD / 100),
        report(
            1,
            OrderStatus::Filled,
            4 * USD,
            99 * USD + USD / 4,
            4 * USD / 100,
        ),
    ]);
    guarded.poll_reports().await.unwrap();
    {
        let g = guard.lock();
        let pos = g.ledger().position(VENUE, BTC).unwrap();
        assert_eq!(
            pos.qty_e8,
            4 * USD as i128,
            "duplicate report must not double count"
        );
        assert_eq!(pos.avg_entry_price_e8, (99 * USD + USD / 4) as i128);
        assert_eq!(pos.cumulative_fees_e8, (4 * USD / 100) as i128);
        assert!(
            g.open_order(ClientOrderId(1)).is_none(),
            "terminal report releases exposure"
        );
    }

    // Same execution delivered both as a venue Fill (on_fill) and as a report: applied once.
    guarded.submit(&[bid(2, 100, 1)]).await.unwrap();
    guarded.on_fill(&Fill {
        client_order_id: ClientOrderId(2),
        exchange_order_id: None,
        venue: VENUE,
        symbol: BTC,
        side: Side::Bid,
        price: Price::from_raw(100 * USD),
        qty: Qty::from_raw(USD),
        fee_e8: 0,
        is_maker: true,
        fill_wall_ns: 1,
    });
    venue
        .reports
        .lock()
        .push(report(2, OrderStatus::Filled, USD, 100 * USD, 0));
    guarded.poll_reports().await.unwrap();
    assert_eq!(
        guard.lock().ledger().position(VENUE, BTC).unwrap().qty_e8,
        5 * USD as i128
    );

    // A canceled report (nothing filled) releases the reservation without touching the position.
    guarded.submit(&[bid(3, 100, 1)]).await.unwrap();
    venue
        .reports
        .lock()
        .push(report(3, OrderStatus::Canceled, 0, 0, 0));
    guarded.poll_reports().await.unwrap();
    assert!(guard.lock().open_order(ClientOrderId(3)).is_none());
    assert_eq!(guard.lock().open_order_count(), 0);
}

#[tokio::test]
async fn losing_fill_report_halts_and_cancels_without_waiting_for_the_next_submit() {
    let (venue, guard, guarded, clock) = setup(100);
    guarded.submit(&[bid(1, 100, 4)]).await.unwrap();
    // Market collapses to $90 while the bid rests; the bid then fills 4 @ $100 (-$40 MTM).
    mark(&guarded, &clock, 90);
    venue
        .reports
        .lock()
        .push(report(1, OrderStatus::Filled, 4 * USD, 100 * USD, 0));
    guarded.poll_reports().await.unwrap();

    assert!(guard.lock().is_halted());
    assert_eq!(venue.cancel_all_confirmed.load(Ordering::SeqCst), 1);
    assert!(guarded.pending_cancel_all().is_empty());
    assert!(matches!(
        guarded.submit(&[bid(2, 90, 1)]).await,
        Err(GatewayError::Rejected(_))
    ));
}

#[tokio::test]
async fn failed_kill_switch_cancel_all_is_retried_until_the_venue_confirms() {
    let (venue, guard, guarded, clock) = setup(100);
    venue.cancel_all_failures_left.store(2, Ordering::SeqCst);

    let t0 = clock.now_mono_ns();
    assert!(guarded.halt_and_cancel_all("manual".into()).await.is_err());
    assert!(guard.lock().is_halted());
    assert_eq!(guarded.pending_cancel_all(), vec![(VENUE, BTC)]);

    // Within the 1s retry spacing nothing is re-sent.
    guarded
        .check_dead_mans_switch(t0 + 100_000_000)
        .await
        .unwrap();
    assert_eq!(venue.cancel_all_attempts.load(Ordering::SeqCst), 1);

    // Next check after 1s retries; the venue fails again and the instrument stays pending.
    assert!(
        guarded
            .check_dead_mans_switch(t0 + 1_500_000_000)
            .await
            .is_err()
    );
    assert_eq!(venue.cancel_all_attempts.load(Ordering::SeqCst), 2);
    assert_eq!(guarded.pending_cancel_all(), vec![(VENUE, BTC)]);

    // An explicit retry once the spacing has passed; this time the venue confirms.
    let t_retry = clock.now_mono_ns().max(t0) + 3_000_000_000;
    assert!(guarded.retry_pending_cancel_all(t_retry).await.unwrap());
    assert_eq!(venue.cancel_all_attempts.load(Ordering::SeqCst), 3);
    assert_eq!(venue.cancel_all_confirmed.load(Ordering::SeqCst), 1);
    assert!(guarded.pending_cancel_all().is_empty());

    // Confirmed: further checks do not keep cancelling.
    guarded
        .check_dead_mans_switch(t_retry + 5_000_000_000)
        .await
        .unwrap();
    assert_eq!(venue.cancel_all_attempts.load(Ordering::SeqCst), 3);
}

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "mm-exec-{tag}-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn latch_cfg(dir: &TempDir) -> ExperimentLatchConfig {
    ExperimentLatchConfig {
        state_path: dir.0.join("exp_canary-01.risk.json"),
        experiment_id: "canary-01".into(),
        max_experiment_loss_e8: DEFAULT_MAX_EXPERIMENT_LOSS_E8,
        start_equity_e8: 500 * USD as i128,
    }
}

#[tokio::test]
async fn experiment_latch_halts_on_equity_drawdown_and_blocks_the_restart() {
    let tmp = TempDir::new("latch");
    let clock = MonotonicClock::new();
    let venue = Venue::default();
    let guard = Arc::new(Mutex::new(HardRiskGuard::try_new(limits()).unwrap()));
    let guarded = RiskGuardedGateway::with_experiment_latch(
        venue.clone(),
        Arc::clone(&guard),
        clock,
        ExperimentRiskLatch::open(latch_cfg(&tmp)).unwrap(),
    )
    .unwrap();
    guarded.register_instrument(VENUE, BTC);

    let status = guarded
        .check_exchange_equity(480 * USD as i128)
        .await
        .unwrap();
    assert_eq!(
        status,
        ExperimentLatchStatus::Trading {
            effective_loss_e8: 20 * USD as i128
        }
    );
    assert!(!guard.lock().is_halted());

    // Venue equity is $35 below the start: the latch halts, persists, and cancels everything.
    let status = guarded
        .check_exchange_equity(465 * USD as i128)
        .await
        .unwrap();
    assert!(status.is_halted(), "{status:?}");
    assert!(guard.lock().is_halted());
    assert_eq!(venue.cancel_all_confirmed.load(Ordering::SeqCst), 1);
    drop(guarded);

    // "Restart": the persisted latch refuses to build a trading gateway again.
    let restarted = RiskGuardedGateway::with_experiment_latch(
        venue.clone(),
        Arc::new(Mutex::new(HardRiskGuard::try_new(limits()).unwrap())),
        clock,
        ExperimentRiskLatch::open(latch_cfg(&tmp)).unwrap(),
    );
    assert!(matches!(
        restarted,
        Err(ExperimentLatchError::Halted { .. })
    ));
}

#[tokio::test]
async fn experiment_latch_carries_prior_run_losses_into_the_pre_trade_guard() {
    let tmp = TempDir::new("carry");
    // Run 1 booked -$30 realized and then crashed.
    ExperimentRiskLatch::open(latch_cfg(&tmp))
        .unwrap()
        .record_ledger_pnl(-30 * USD as i128, 0, 0)
        .unwrap();

    let clock = MonotonicClock::new();
    let venue = Venue::default();
    let guard = Arc::new(Mutex::new(HardRiskGuard::try_new(limits()).unwrap()));
    let guarded = RiskGuardedGateway::with_experiment_latch(
        venue.clone(),
        Arc::clone(&guard),
        clock,
        ExperimentRiskLatch::open(latch_cfg(&tmp)).unwrap(),
    )
    .unwrap();
    mark(&guarded, &clock, 100);

    // Run 2: buy 1 @ $100, mark drops to $94 -> -$6 MTM; cumulative -$36 breaches $35.
    guarded.submit(&[bid(1, 100, 1)]).await.unwrap();
    mark(&guarded, &clock, 94);
    venue
        .reports
        .lock()
        .push(report(1, OrderStatus::Filled, USD, 100 * USD, 0));
    guarded.poll_reports().await.unwrap();
    assert!(guard.lock().is_halted());
    assert_eq!(
        venue.cancel_all_attempts.load(Ordering::SeqCst),
        1,
        "the guard and the latch tripping on the same fill dispatch cancel_all once"
    );

    // The running gateway owns the experiment: a second engine cannot open it concurrently.
    assert!(matches!(
        ExperimentRiskLatch::open(latch_cfg(&tmp)),
        Err(ExperimentLatchError::Locked { .. })
    ));
    drop(guarded);
    let reopened = ExperimentRiskLatch::open(latch_cfg(&tmp)).unwrap();
    assert!(reopened.is_halted(), "fill-driven breach must be persisted");
}

fn untracked_fill(cid: u64, side: Side, price_usd: i64, qty_units: i64) -> Fill {
    Fill {
        client_order_id: ClientOrderId(cid),
        exchange_order_id: None,
        venue: VENUE,
        symbol: BTC,
        side,
        price: Price::from_raw(price_usd * USD),
        qty: Qty::from_raw(qty_units * USD),
        fee_e8: 0,
        is_maker: false,
        fill_wall_ns: 1,
    }
}

fn latched_gateway(tmp: &TempDir) -> (Venue, Arc<Mutex<HardRiskGuard>>, Guarded, MonotonicClock) {
    let clock = MonotonicClock::new();
    let venue = Venue::default();
    let guard = Arc::new(Mutex::new(HardRiskGuard::try_new(limits()).unwrap()));
    let guarded = RiskGuardedGateway::with_experiment_latch(
        venue.clone(),
        Arc::clone(&guard),
        clock,
        ExperimentRiskLatch::open(latch_cfg(tmp)).unwrap(),
    )
    .unwrap();
    mark(&guarded, &clock, 100);
    (venue, guard, guarded, clock)
}

#[tokio::test]
async fn losing_on_fill_halts_immediately_and_the_next_poll_cancels_and_persists_the_latch() {
    let tmp = TempDir::new("onfill");
    let (venue, guard, guarded, _clock) = latched_gateway(&tmp);

    // Venue fills delivered only through on_fill: buy 1 @ $100, sell 1 @ $64 = -$36 realized.
    guarded.on_fill(&untracked_fill(77, Side::Bid, 100, 1));
    assert!(!guard.lock().is_halted());
    guarded.on_fill(&untracked_fill(78, Side::Ask, 64, 1));
    assert!(
        guard.lock().is_halted(),
        "the fill crossing $35 halts at once"
    );
    assert_eq!(guarded.pending_cancel_all(), vec![(VENUE, BTC)]);

    // on_fill cannot await: the next poll dispatches cancel_all once and persists the loss.
    guarded.poll_reports().await.unwrap();
    assert_eq!(venue.cancel_all_attempts.load(Ordering::SeqCst), 1);
    assert!(guarded.pending_cancel_all().is_empty());
    assert!(guarded.is_experiment_halted());

    // A permanently halted experiment can be neither reset nor traded.
    assert!(guarded.operator_reset_halt("try to resume", true).is_err());
    assert!(guard.lock().is_halted());
    assert!(matches!(
        guarded.submit(&[bid(1, 100, 1)]).await,
        Err(GatewayError::Rejected(_))
    ));

    drop(guarded);
    let reopened = ExperimentRiskLatch::open(latch_cfg(&tmp)).unwrap();
    assert!(
        reopened.is_halted(),
        "on_fill-driven breach must be persisted"
    );
    assert_eq!(
        reopened.state().cumulative_realized_pnl_e8,
        -36 * USD as i128
    );
}

#[tokio::test]
async fn mark_to_market_breach_halts_on_the_tick_and_is_persisted_by_the_next_check() {
    let tmp = TempDir::new("mtm");
    let (venue, guard, guarded, clock) = latched_gateway(&tmp);

    // Long 4 @ $100 (no loss yet), then the market falls to $90: -$40 unrealized.
    guarded.on_fill(&untracked_fill(90, Side::Bid, 100, 4));
    guarded.poll_reports().await.unwrap();
    assert!(!guard.lock().is_halted());
    mark(&guarded, &clock, 90);
    assert!(
        guard.lock().is_halted(),
        "the market event itself trips the loss kill-switch"
    );
    assert_eq!(venue.cancel_all_attempts.load(Ordering::SeqCst), 0);

    guarded
        .check_dead_mans_switch(clock.now_mono_ns())
        .await
        .unwrap();
    assert_eq!(venue.cancel_all_confirmed.load(Ordering::SeqCst), 1);
    assert!(guarded.is_experiment_halted());

    drop(guarded);
    let reopened = ExperimentRiskLatch::open(latch_cfg(&tmp)).unwrap();
    assert!(
        reopened.is_halted(),
        "mark-to-market breach must be persisted"
    );
    assert_eq!(reopened.state().latest_unrealized_pnl_e8, -40 * USD as i128);
}

#[tokio::test]
async fn latch_halt_is_reported_even_when_its_cancel_all_fails() {
    let tmp = TempDir::new("halt-cancel-fails");
    let (venue, guard, guarded, clock) = latched_gateway(&tmp);
    venue.cancel_all_failures_left.store(1, Ordering::SeqCst);

    let status = guarded
        .check_exchange_equity(465 * USD as i128)
        .await
        .expect("a failed cancel must not hide the permanent latch halt");
    assert!(status.is_halted(), "{status:?}");
    assert!(guard.lock().is_halted());
    assert!(guarded.is_experiment_halted());
    assert_eq!(guarded.pending_cancel_all(), vec![(VENUE, BTC)]);

    // The failed instrument is retried by the next check and then confirmed.
    let later = clock.now_mono_ns() + 2_000_000_000;
    guarded.retry_pending_cancel_all(later).await.unwrap();
    assert!(guarded.pending_cancel_all().is_empty());
    assert_eq!(venue.cancel_all_confirmed.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn experiment_latch_refuses_a_guard_whose_loss_cap_is_looser_than_the_latch_cap() {
    let tmp = TempDir::new("cap-mismatch");
    let build = |max_daily_loss_e8: i64| {
        RiskGuardedGateway::with_experiment_latch(
            Venue::default(),
            Arc::new(Mutex::new(
                HardRiskGuard::try_new(RiskLimits {
                    max_daily_loss_e8,
                    ..limits()
                })
                .unwrap(),
            )),
            MonotonicClock::new(),
            ExperimentRiskLatch::open(latch_cfg(&tmp)).unwrap(),
        )
    };

    // The latch caps the experiment at $35; a $40 in-memory kill-switch would trip too late.
    match build(40 * USD) {
        Err(ExperimentLatchError::Config { field, reason }) => {
            assert_eq!(field, "max_daily_loss_e8");
            assert!(reason.contains("exceeds"), "{reason}");
        }
        Err(other) => panic!("unexpected error: {other}"),
        Ok(_) => panic!("built an experiment gateway whose guard trips after the latch cap"),
    }
    // A tighter (or equal) in-memory cap trips first and is accepted.
    assert!(build(30 * USD).is_ok());
}

#[tokio::test]
async fn experiment_gateway_refuses_to_reset_the_daily_pnl_baseline() {
    let tmp = TempDir::new("baseline");
    // Run 1 booked -$30 realized.
    ExperimentRiskLatch::open(latch_cfg(&tmp))
        .unwrap()
        .record_ledger_pnl(-30 * USD as i128, 0, 0)
        .unwrap();
    let (venue, guard, guarded, clock) = latched_gateway(&tmp);
    guarded
        .halt_and_cancel_all("manual pause".into())
        .await
        .unwrap();

    // A baseline reset would erase the carried -$30 from the pre-trade kill-switch.
    assert!(matches!(
        guarded.operator_reset_halt("resume", true),
        Err(GatewayError::InvalidRequest(_))
    ));
    assert!(guard.lock().is_halted(), "a refused reset changes nothing");

    // A plain reset resumes with the carried loss still counted: -$6 more reaches the $35 cap.
    guarded.operator_reset_halt("resume", false).unwrap();
    assert!(!guard.lock().is_halted());
    guarded.submit(&[bid(1, 100, 1)]).await.unwrap();
    mark(&guarded, &clock, 94);
    venue
        .reports
        .lock()
        .push(report(1, OrderStatus::Filled, USD, 100 * USD, 0));
    guarded.poll_reports().await.unwrap();
    assert!(guard.lock().is_halted());
}

#[tokio::test]
async fn venue_accounting_failure_halts_and_persists_the_experiment_latch() {
    let tmp = TempDir::new("accounting-failure");
    let (venue, guard, guarded, _clock) = latched_gateway(&tmp);
    *venue.accounting_failure.lock() = Some("fee accounting degraded".into());

    let polled = guarded.poll_reports().await;
    assert!(
        matches!(&polled, Err(GatewayError::Internal(msg)) if msg.contains("fee accounting degraded")),
        "{polled:?}"
    );
    assert!(guard.lock().is_halted());
    assert!(guarded.is_experiment_halted());
    assert_eq!(venue.cancel_all_confirmed.load(Ordering::SeqCst), 1);
    assert!(guarded.operator_reset_halt("resume", false).is_err());

    // Later polls keep failing without re-sending the confirmed cancel_all.
    assert!(guarded.poll_reports().await.is_err());
    assert_eq!(venue.cancel_all_attempts.load(Ordering::SeqCst), 1);

    drop(guarded);
    let reopened = ExperimentRiskLatch::open(latch_cfg(&tmp)).unwrap();
    assert!(reopened.is_halted(), "the failure must survive a restart");
    assert!(
        reopened
            .halt_reason()
            .is_some_and(|r| r.contains("fee accounting degraded")),
        "{:?}",
        reopened.halt_reason()
    );
}
