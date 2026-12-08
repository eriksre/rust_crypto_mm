use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use mm_core::{
    CancelRequest, ClientOrderId, EventTimings, ExecutionGateway, ExecutionReport, GatewayError,
    MarketEvent, MonotonicClock, NormalizedEvent, OrderAck, OrderIntent, Price, Qty, RiskGuard,
    SCALE, Side, SymbolId, TimeInForce, VenueId,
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

#[tokio::test]
async fn blocked_orders_never_reach_inner_gateway_and_kill_switch_triggers_cancel_all() {
    let clock = MonotonicClock::new();
    let limits = RiskLimits {
        max_order_notional_e8: 500 * SCALE as i128,
        max_symbol_position_notional_e8: 1_000 * SCALE as i128,
        max_portfolio_gross_notional_e8: 2_000 * SCALE as i128,
        max_portfolio_net_notional_e8: 1_500 * SCALE as i128,
        max_daily_loss_e8: 100 * SCALE,
        max_orders_per_window: 10,
        rate_window_ns: 1_000_000_000,
        max_price_deviation_bps: 100,
        max_market_data_age_ns: 5_000_000_000,
        heartbeat_timeout_ns: 10_000_000_000,
        halt_policy: HaltPolicy::RejectAll,
    };

    let inner = Arc::new(RecordingGateway::new());
    // Wrap via thin forwarding Arc impl so test can inspect counters without exposing `inner()` on RiskGuardedGateway.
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

    let guard = Arc::new(Mutex::new(HardRiskGuard::try_new(limits).unwrap()));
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

    // 5. Daily loss breaches limit (-$150 < -$100) -> rejects, halts, AND fires cancel_all for BTC & ETH!
    guarded.update_daily_pnl_e8(-150 * SCALE);
    let res = guarded.submit(&[intent(4, v, btc, 100, 1)]).await;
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

    // 7. Reset and verify dead-man's switch also triggers cancel_all automatically
    guard.lock().operator_reset_halt("reset-for-dms-test", true);
    inner.cancel_all_calls.lock().clear();
    let future_ns = now_ns + 20_000_000_000; // 20s > 10s heartbeat timeout
    let tripped = guarded.check_dead_mans_switch(future_ns).await.unwrap();
    assert!(tripped);
    assert!(guard.lock().is_halted());
    assert_eq!(inner.cancel_all_calls.lock().len(), 2);
}
