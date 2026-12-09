use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use mm_core::{
    CancelRequest, ClientOrderId, EventTimings, ExecutionGateway, ExecutionReport, Fill,
    GatewayError, MarketEvent, MonotonicClock, NormalizedEvent, OrderAck, OrderIntent, Price, Qty,
    RiskGuard, SCALE, Side, SymbolId, TimeInForce, VenueId,
};
use mm_execution::RiskGuardedGateway;
use mm_risk::{HaltPolicy, HardRiskGuard, RiskLimits};
use parking_lot::Mutex;

struct RecordingGateway {
    submit_count: AtomicUsize,
    cancel_count: AtomicUsize,
    cancel_all_calls: Mutex<Vec<(VenueId, SymbolId)>>,
}

impl RecordingGateway {
    fn new() -> Self {
        Self {
            submit_count: AtomicUsize::new(0),
            cancel_count: AtomicUsize::new(0),
            cancel_all_calls: Mutex::new(Vec::new()),
        }
    }
}

#[async_trait]
impl ExecutionGateway for RecordingGateway {
    async fn submit(&self, intents: &[OrderIntent]) -> Result<Vec<OrderAck>, GatewayError> {
        self.submit_count.fetch_add(intents.len(), Ordering::SeqCst);
        Ok(intents
            .iter()
            .map(|i| OrderAck {
                client_order_id: i.client_order_id,
                exchange_order_id: None,
                ack_mono_ns: 1,
            })
            .collect())
    }

    async fn cancel(&self, cancels: &[CancelRequest]) -> Result<(), GatewayError> {
        self.cancel_count.fetch_add(cancels.len(), Ordering::SeqCst);
        Ok(())
    }

    async fn cancel_all(&self, venue: VenueId, symbol: SymbolId) -> Result<(), GatewayError> {
        self.cancel_all_calls.lock().push((venue, symbol));
        Ok(())
    }

    async fn poll_reports(&self) -> Result<Vec<ExecutionReport>, GatewayError> {
        Ok(Vec::new())
    }
}

struct ArcGateway(Arc<RecordingGateway>);

#[async_trait]
impl ExecutionGateway for ArcGateway {
    async fn submit(&self, intents: &[OrderIntent]) -> Result<Vec<OrderAck>, GatewayError> {
        self.0.submit(intents).await
    }
    async fn cancel(&self, cancels: &[CancelRequest]) -> Result<(), GatewayError> {
        self.0.cancel(cancels).await
    }
    async fn cancel_all(&self, venue: VenueId, symbol: SymbolId) -> Result<(), GatewayError> {
        self.0.cancel_all(venue, symbol).await
    }
    async fn poll_reports(&self) -> Result<Vec<ExecutionReport>, GatewayError> {
        self.0.poll_reports().await
    }
}

fn intent(cid: u64, venue: VenueId, symbol: SymbolId, price_usd: i64, qty_units: i64) -> OrderIntent {
    OrderIntent {
        client_order_id: ClientOrderId(cid),
        venue,
        symbol,
        side: Side::Bid,
        price: Price::from_raw(price_usd * SCALE),
        qty: Qty::from_raw(qty_units * SCALE),
        tif: TimeInForce::PostOnly,
        reduce_only: false,
        created_mono_ns: 0,
    }
}

fn default_limits() -> RiskLimits {
    RiskLimits {
        max_order_notional_e8: 500 * SCALE as i128,
        max_symbol_position_notional_e8: 1_000 * SCALE as i128,
        max_portfolio_gross_notional_e8: 2_000 * SCALE as i128,
        max_portfolio_net_notional_e8: 1_500 * SCALE as i128,
        max_daily_loss_e8: 100 * SCALE,
        max_orders_per_window: 50,
        rate_window_ns: 1_000_000_000,
        max_price_deviation_bps: 100,
        max_market_data_age_ns: 5_000_000_000,
        heartbeat_timeout_ns: 10_000_000_000,
        halt_policy: HaltPolicy::RejectAll,
    }
}

#[tokio::test]
async fn blocked_orders_never_reach_inner_gateway_and_kill_switch_triggers_cancel_all() {
    let clock = MonotonicClock::new();
    let inner = Arc::new(RecordingGateway::new());
    let guard = Arc::new(Mutex::new(HardRiskGuard::try_new(default_limits()).unwrap()));
    let guarded = RiskGuardedGateway::new(ArcGateway(Arc::clone(&inner)), Arc::clone(&guard), clock);
    let v = VenueId::GateFutures;
    let btc = SymbolId(0);
    let eth = SymbolId(1);

    guarded.register_instrument(v, eth);

    // 1. Before any market data, submit MUST fail closed and NEVER reach inner gateway
    let res = guarded.submit(&[intent(1, v, btc, 100, 1)]).await;
    assert!(matches!(res, Err(GatewayError::Rejected(_))));
    assert_eq!(inner.submit_count.load(Ordering::SeqCst), 0);

    // 2. Feed fresh BBO ($100 mid)
    let now_ns = clock.now_mono_ns();
    guarded.on_market_event(&NormalizedEvent {
        venue: v,
        symbol: btc,
        seq: 1,
        timings: EventTimings::from_wire(now_ns, 1, 0),
        payload: MarketEvent::Bbo {
            bid_px: 99 * SCALE + 50_000_000,
            bid_qty: 10 * SCALE,
            ask_px: 100 * SCALE + 50_000_000,
            ask_qty: 10 * SCALE,
        },
    });

    // 3. Fat-finger order ($120 vs $100) blocked BEFORE reaching inner gateway
    let res = guarded.submit(&[intent(2, v, btc, 120, 1)]).await;
    assert!(matches!(res, Err(GatewayError::Rejected(_))));
    assert_eq!(inner.submit_count.load(Ordering::SeqCst), 0);

    // 4. Valid order ($100 x 2 = $200) passes guard and reaches inner gateway
    let acks = guarded.submit(&[intent(3, v, btc, 100, 2)]).await.unwrap();
    assert_eq!(acks.len(), 1);
    assert_eq!(inner.submit_count.load(Ordering::SeqCst), 1);

    // 5. Realized/unrealized daily loss breaches limit: buy 5 @ $100 then mark drops to $70 (-$150 < -$100).
    guarded.on_fill(&Fill {
        client_order_id: ClientOrderId(3),
        exchange_order_id: None,
        venue: v,
        symbol: btc,
        side: Side::Bid,
        price: Price::from_raw(100 * SCALE),
        qty: Qty::from_raw(5 * SCALE),
        fee_e8: 0,
        is_maker: true,
        fill_wall_ns: 2,
    });
    let drop_ns = clock.now_mono_ns().max(now_ns + 1_000);
    guarded.on_market_event(&NormalizedEvent {
        venue: v,
        symbol: btc,
        seq: 2,
        timings: EventTimings::from_wire(drop_ns, 2, 0),
        payload: MarketEvent::Bbo {
            bid_px: 69 * SCALE + 50_000_000,
            bid_qty: 10 * SCALE,
            ask_px: 70 * SCALE + 50_000_000,
            ask_qty: 10 * SCALE,
        },
    });

    let res = guarded.submit(&[intent(4, v, btc, 70, 1)]).await;
    assert!(matches!(res, Err(GatewayError::Rejected(_))));
    assert_eq!(inner.submit_count.load(Ordering::SeqCst), 1); // blocked order never submitted
    assert!(guard.lock().is_halted());

    let cancel_calls = inner.cancel_all_calls.lock().clone();
    assert!(cancel_calls.contains(&(v, btc)));
    assert!(cancel_calls.contains(&(v, eth)));

    // 6. Explicit cancels still work while halted
    guarded
        .cancel(&[CancelRequest {
            client_order_id: ClientOrderId(3),
            venue: v,
            symbol: btc,
        }])
        .await
        .unwrap();
    assert_eq!(inner.cancel_count.load(Ordering::SeqCst), 1);

    // 7. Reset via RiskGuardedGateway::operator_reset_halt(..., true): next submit MUST NOT immediately re-trip!
    guarded
        .operator_reset_halt("reset-after-daily-loss", true)
        .unwrap();
    assert!(!guard.lock().is_halted());
    let after_reset = guarded.submit(&[intent(5, v, btc, 70, 1)]).await;
    assert!(
        after_reset.is_ok(),
        "submit after operator_reset_halt(..., true) must succeed, got {after_reset:?}"
    );
    assert_eq!(inner.submit_count.load(Ordering::SeqCst), 2);

    // 8. Dead-man's switch also triggers cancel_all automatically after timeout
    inner.cancel_all_calls.lock().clear();
    let future_ns = drop_ns + 20_000_000_000; // 20s > 10s heartbeat timeout
    let tripped = guarded.check_dead_mans_switch(future_ns).await.unwrap();
    assert!(tripped);
    assert!(guard.lock().is_halted());
    assert_eq!(inner.cancel_all_calls.lock().len(), 2);
}

#[tokio::test]
async fn batch_submit_blocks_ten_500_dollar_orders_under_1000_dollar_cap() {
    let clock = MonotonicClock::new();
    let inner = Arc::new(RecordingGateway::new());
    let guard = Arc::new(Mutex::new(HardRiskGuard::try_new(default_limits()).unwrap()));
    let guarded = RiskGuardedGateway::new(ArcGateway(Arc::clone(&inner)), guard, clock);
    let v = VenueId::GateFutures;
    let btc = SymbolId(0);

    let now_ns = clock.now_mono_ns();
    guarded.on_market_event(&NormalizedEvent {
        venue: v,
        symbol: btc,
        seq: 1,
        timings: EventTimings::from_wire(now_ns, 1, 0),
        payload: MarketEvent::Bbo {
            bid_px: 99 * SCALE + 90_000_000,
            bid_qty: 100 * SCALE,
            ask_px: 100 * SCALE + 10_000_000,
            ask_qty: 100 * SCALE,
        },
    });

    // 10 x $500 orders = $5,000 cumulative notional > $1,000 symbol cap -> whole batch rejected!
    let batch: Vec<OrderIntent> = (1..=10).map(|cid| intent(cid, v, btc, 100, 5)).collect();
    let res = guarded.submit(&batch).await;
    assert!(
        matches!(res, Err(GatewayError::Rejected(_))),
        "expected batch of 10 x $500 orders to be rejected, got {res:?}"
    );
    assert_eq!(
        inner.submit_count.load(Ordering::SeqCst),
        0,
        "zero orders from rejected batch may reach inner gateway"
    );
}

#[tokio::test]
async fn book_delta_only_venue_keeps_risk_guarded_gateway_fresh_without_staleness() {
    let clock = MonotonicClock::new();
    let mut limits = default_limits();
    limits.max_market_data_age_ns = 1_000_000_000; // 1s staleness limit
    let inner = Arc::new(RecordingGateway::new());
    let guard = Arc::new(Mutex::new(HardRiskGuard::try_new(limits).unwrap()));
    let guarded = RiskGuardedGateway::new(ArcGateway(Arc::clone(&inner)), guard, clock);
    let v = VenueId::Lighter;
    let btc = SymbolId(0);

    let t0 = clock.now_mono_ns().max(1_000_000);
    // Feed ONLY BookDelta events (no Bbo, no BookSnapshot): first half of batch, then last in batch.
    guarded.on_market_event(&NormalizedEvent {
        venue: v,
        symbol: btc,
        seq: 1,
        timings: EventTimings::from_wire(t0, 1, 0),
        payload: MarketEvent::BookDelta {
            side: Side::Bid,
            price: 99 * SCALE + 50_000_000,
            qty: 10 * SCALE,
            is_last_in_batch: false,
        },
    });
    guarded.on_market_event(&NormalizedEvent {
        venue: v,
        symbol: btc,
        seq: 2,
        timings: EventTimings::from_wire(t0 + 10_000, 2, 0),
        payload: MarketEvent::BookDelta {
            side: Side::Ask,
            price: 100 * SCALE + 50_000_000,
            qty: 10 * SCALE,
            is_last_in_batch: true,
        },
    });

    // Advance well past max_market_data_age_ns (t0 + 5s) and refresh ONLY via BookDelta!
    let t_later = t0 + 5_000_000_000;
    guarded.on_market_event(&NormalizedEvent {
        venue: v,
        symbol: btc,
        seq: 3,
        timings: EventTimings::from_wire(t_later, 3, 0),
        payload: MarketEvent::BookDelta {
            side: Side::Bid,
            price: 100 * SCALE,
            qty: 12 * SCALE,
            is_last_in_batch: false,
        },
    });
    guarded.on_market_event(&NormalizedEvent {
        venue: v,
        symbol: btc,
        seq: 4,
        timings: EventTimings::from_wire(t_later + 1_000, 4, 0),
        payload: MarketEvent::BookDelta {
            side: Side::Ask,
            price: 102 * SCALE,
            qty: 12 * SCALE,
            is_last_in_batch: true,
        },
    });

    // Mid is now (100 + 102) / 2 = $101. Order at $101 with created_mono_ns = t_later + 2_000 MUST pass!
    let mut order = intent(1, v, btc, 101, 1);
    order.created_mono_ns = t_later + 2_000;
    let acks = guarded
        .submit(&[order])
        .await
        .expect("BookDelta-only venue must refresh reference mid and avoid StaleMarketData");
    assert_eq!(acks.len(), 1);
    assert_eq!(inner.submit_count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn concurrent_submit_halt_and_dead_mans_switch_never_deadlock() {
    let clock = MonotonicClock::new();
    let inner = Arc::new(RecordingGateway::new());
    let guard = Arc::new(Mutex::new(HardRiskGuard::try_new(default_limits()).unwrap()));
    let guarded = Arc::new(RiskGuardedGateway::new(
        ArcGateway(Arc::clone(&inner)),
        guard,
        clock,
    ));
    let v = VenueId::GateFutures;
    let btc = SymbolId(0);
    guarded.register_instrument(v, btc);

    let g1 = Arc::clone(&guarded);
    let g2 = Arc::clone(&guarded);
    let g3 = Arc::clone(&guarded);

    // Hammer submit(), halt_and_cancel_all(), operator_reset_halt(), and check_dead_mans_switch()
    // concurrently across tasks. Any AB-BA lock inversion would deadlock before the timeout.
    let work = async move {
        let t_submit = tokio::spawn(async move {
            for i in 1..=200u64 {
                let _ = g1.submit(&[intent(i, v, btc, 100, 1)]).await;
            }
        });
        let t_halt = tokio::spawn(async move {
            for _ in 0..200 {
                let _ = g2.halt_and_cancel_all("stress-halt".to_string()).await;
                let _ = g2.operator_reset_halt("stress-reset", false);
            }
        });
        let t_dms = tokio::spawn(async move {
            for i in 0..200u64 {
                let _ = g3.check_dead_mans_switch(i * 1_000_000).await;
            }
        });
        t_submit.await.unwrap();
        t_halt.await.unwrap();
        t_dms.await.unwrap();
    };

    tokio::time::timeout(Duration::from_secs(5), work)
        .await
        .expect("concurrent RiskGuardedGateway operations must never AB-BA deadlock");
}
