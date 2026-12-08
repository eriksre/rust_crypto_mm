use mm_core::{
    CancelRequest, ClientOrderId, EventTimings, ExecutionGateway, FeeSchedule, MarketEvent,
    MonotonicClock, NormalizedEvent, OrderIntent, OrderStatus, Price, Qty, SCALE, Side, SymbolId,
    TimeInForce, VenueId,
};
use mm_execution::{PaperGateway, compute_fee_e8};

fn bbo_event(venue: VenueId, symbol: SymbolId, bid: i64, bid_qty: i64, ask: i64, ask_qty: i64) -> NormalizedEvent {
    NormalizedEvent {
        venue,
        symbol,
        seq: 1,
        timings: EventTimings::from_wire(1_000, 10_000, 0),
        payload: MarketEvent::Bbo {
            bid_px: bid,
            bid_qty,
            ask_px: ask,
            ask_qty,
        },
    }
}

fn trade_event(venue: VenueId, symbol: SymbolId, price: i64, qty: i64, aggressor_side: Side) -> NormalizedEvent {
    NormalizedEvent {
        venue,
        symbol,
        seq: 2,
        timings: EventTimings::from_wire(2_000, 20_000, 0),
        payload: MarketEvent::Trade {
            price,
            qty,
            aggressor_side,
            trade_id: 99,
        },
    }
}

fn order_intent(
    cid: u64,
    venue: VenueId,
    symbol: SymbolId,
    side: Side,
    price_e8: i64,
    qty_e8: i64,
    tif: TimeInForce,
) -> OrderIntent {
    OrderIntent {
        client_order_id: ClientOrderId(cid),
        venue,
        symbol,
        side,
        price: Price::from_raw(price_e8),
        qty: Qty::from_raw(qty_e8),
        tif,
        reduce_only: false,
        created_mono_ns: 1_000,
    }
}

#[tokio::test]
async fn paper_gateway_post_only_rejects_crossing_and_fills_pessimistically_on_trade_through() {
    let gw = PaperGateway::new(MonotonicClock::new()).with_fee_schedule(
        VenueId::GateFutures,
        FeeSchedule {
            maker_bps: -0.5, // -0.5 bps maker rebate
            taker_bps: 5.0,
        },
    );
    let mut fill_rx = gw.subscribe_fills();
    let v = VenueId::GateFutures;
    let btc = SymbolId(0);

    // Live book: Bid 100.00 x 10, Ask 101.00 x 10
    gw.on_market_event(&bbo_event(v, btc, 100 * SCALE, 10 * SCALE, 101 * SCALE, 10 * SCALE));

    // 1. PostOnly bid at 101.00 crosses best ask -> MUST be rejected immediately and NOT rest
    let crossing_bid = order_intent(1, v, btc, Side::Bid, 101 * SCALE, 2 * SCALE, TimeInForce::PostOnly);
    let acks = gw.submit(&[crossing_bid]).await.unwrap();
    assert_eq!(acks.len(), 1);
    assert_eq!(acks[0].exchange_order_id, None);
    assert_eq!(gw.open_order_count(), 0);
    let reports = gw.poll_reports().await.unwrap();
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].status, OrderStatus::Rejected);
    assert!(reports[0].reject_reason.as_deref().unwrap().contains("POST_ONLY"));
    assert!(gw.poll_fills().is_empty());

    // 2. PostOnly bid at 100.00 rests cleanly on the book
    let resting_bid = order_intent(2, v, btc, Side::Bid, 100 * SCALE, 5 * SCALE, TimeInForce::PostOnly);
    let acks = gw.submit(&[resting_bid]).await.unwrap();
    assert!(acks[0].exchange_order_id.is_some());
    assert_eq!(gw.open_order_count(), 1);
    let _ = gw.poll_reports().await.unwrap();

    // 3. Pessimistic fill rule: a trade AT 100.00 does NOT fill our resting bid
    let fills_at_touch = gw.on_market_event(&trade_event(v, btc, 100 * SCALE, 3 * SCALE, Side::Ask));
    assert!(fills_at_touch.is_empty());
    assert_eq!(gw.open_order_count(), 1);

    // 4. Trade strictly THROUGH at 99.90 for qty 2.0 -> partial maker fill of 2.0 at limit 100.00
    let fills_partial = gw.on_market_event(&trade_event(v, btc, 99 * SCALE + 90_000_000, 2 * SCALE, Side::Ask));
    assert_eq!(fills_partial.len(), 1);
    assert_eq!(fills_partial[0].qty, Qty::from_raw(2 * SCALE));
    assert_eq!(fills_partial[0].price, Price::from_raw(100 * SCALE));
    assert!(fills_partial[0].is_maker);
    // Rebate: $200 * (-0.5 bps) = -$0.01 = -1_000_000 e8
    assert_eq!(fills_partial[0].fee_e8, -1_000_000);
    assert_eq!(gw.open_order_count(), 1);

    // Verify broadcast fill stream received the same fill
    let streamed = fill_rx.try_recv().expect("broadcast fill must arrive");
    assert_eq!(streamed, fills_partial[0]);

    let reports = gw.poll_reports().await.unwrap();
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].status, OrderStatus::PartiallyFilled);
    assert_eq!(reports[0].filled_qty, Qty::from_raw(2 * SCALE));
    assert_eq!(reports[0].avg_fill_price, Some(Price::from_raw(100 * SCALE)));

    // 5. Partial cancel preserves filled_qty, avg_fill_price, and cumulative fee
    gw.cancel(&[CancelRequest {
        client_order_id: ClientOrderId(2),
        venue: v,
        symbol: btc,
    }])
    .await
    .unwrap();
    assert_eq!(gw.open_order_count(), 0);
    let cancel_reports = gw.poll_reports().await.unwrap();
    assert_eq!(cancel_reports.len(), 1);
    assert_eq!(cancel_reports[0].status, OrderStatus::Canceled);
    assert_eq!(cancel_reports[0].filled_qty, Qty::from_raw(2 * SCALE));
    assert_eq!(cancel_reports[0].fee_e8, -1_000_000);
    assert!(cancel_reports[0].exchange_order_id.is_some());
}

#[tokio::test]
async fn paper_gateway_ioc_taker_fills_at_live_opposite_top_and_cancel_all_scopes_instrument() {
    let gw = PaperGateway::new(MonotonicClock::new()).with_fee_schedule(
        VenueId::GateFutures,
        FeeSchedule {
            maker_bps: 2.0,
            taker_bps: 5.0,
        },
    );
    let v = VenueId::GateFutures;
    let btc = SymbolId(0);
    let eth = SymbolId(1);

    // BBO: Bid 100.00 x 3, Ask 100.50 x 2
    gw.on_market_event(&bbo_event(v, btc, 100 * SCALE, 3 * SCALE, 100 * SCALE + 50_000_000, 2 * SCALE));

    // IOC buy at 102.00 for qty 5 -> fills 2 at live opposite ask 100.50 (taker) and expires remainder 3
    let ioc_buy = order_intent(10, v, btc, Side::Bid, 102 * SCALE, 5 * SCALE, TimeInForce::Ioc);
    gw.submit(&[ioc_buy]).await.unwrap();
    assert_eq!(gw.open_order_count(), 0);

    let fills = gw.poll_fills();
    assert_eq!(fills.len(), 1);
    assert!(!fills[0].is_maker);
    assert_eq!(fills[0].price, Price::from_raw(100 * SCALE + 50_000_000));
    assert_eq!(fills[0].qty, Qty::from_raw(2 * SCALE));
    // Notional = 2 * 100.50 = $201.00; 5.0 bps = 0.0005 => $0.1005 = 10_050_000 e8
    assert_eq!(fills[0].fee_e8, 10_050_000);

    let reports = gw.poll_reports().await.unwrap();
    assert_eq!(reports[0].status, OrderStatus::Expired);
    assert_eq!(reports[0].filled_qty, Qty::from_raw(2 * SCALE));

    // Rest orders on BTC and ETH, verify cancel_all only cancels BTC
    gw.submit(&[
        order_intent(11, v, btc, Side::Bid, 99 * SCALE, SCALE, TimeInForce::Gtc),
        order_intent(12, v, eth, Side::Bid, 50 * SCALE, SCALE, TimeInForce::Gtc),
    ])
    .await
    .unwrap();
    assert_eq!(gw.open_order_count(), 2);
    gw.cancel_all(v, btc).await.unwrap();
    assert_eq!(gw.open_order_count(), 1);
}

#[test]
fn fee_calculation_exact_integer_fixed_point() {
    // $1,000 notional @ 5.0 bps taker = $0.50 = 50_000_000 e8
    assert_eq!(compute_fee_e8(10 * SCALE, 100 * SCALE, 5.0), 50_000_000);
    // $1,000 notional @ -1.5 bps maker rebate = -$0.15 = -15_000_000 e8
    assert_eq!(compute_fee_e8(10 * SCALE, 100 * SCALE, -1.5), -15_000_000);
    // Zero fee venue (Lighter)
    assert_eq!(compute_fee_e8(10 * SCALE, 100 * SCALE, 0.0), 0);
}
