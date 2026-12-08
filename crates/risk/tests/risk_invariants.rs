use mm_core::{
    ClientOrderId, OrderIntent, Price, Qty, RiskContext, RiskDecision, RiskGuard, RiskViolation,
    SCALE, Side, SymbolId, TimeInForce, VenueId,
};
use mm_risk::{HardRiskGuard, RiskLimits};

fn sample_intent(side: Side, price_usd: i64, qty_raw: i64) -> OrderIntent {
    OrderIntent {
        client_order_id: ClientOrderId(1),
        venue: VenueId::GateFutures,
        symbol: SymbolId(0),
        side,
        price: Price::from_raw(price_usd * SCALE),
        qty: Qty::from_raw(qty_raw),
        tif: TimeInForce::PostOnly,
        reduce_only: false,
        created_mono_ns: 1_000_000_000,
    }
}

fn sample_ctx(pos_raw: i64, mid_usd: i64, pnl_usd: i64, now_ns: u64) -> RiskContext {
    RiskContext {
        position_qty: Qty::from_raw(pos_raw),
        reference_mid: Price::from_raw(mid_usd * SCALE),
        daily_pnl_e8: pnl_usd * SCALE,
        now_mono_ns: now_ns,
    }
}

#[test]
fn risk_guard_enforces_notional_position_fat_finger_rate_and_daily_loss() {
    let mut guard = HardRiskGuard::new(RiskLimits {
        max_order_notional_e8: 500 * SCALE as i128,
        max_position_notional_e8: 1_000 * SCALE as i128,
        max_daily_loss_e8: 100 * SCALE,
        max_orders_per_sec: 2,
        fat_finger_bps: 100, // 1.00%
    });

    // Valid $200 buy at $100 (2 units)
    let ok = sample_intent(Side::Bid, 100, 2 * SCALE);
    assert_eq!(
        guard.check_order(&ok, &sample_ctx(0, 100, 0, 2_000_000_000)),
        RiskDecision::Allow
    );

    // Fat-finger: $103 vs $100 mid (300 bps > 100 bps)
    let fat = sample_intent(Side::Bid, 103, SCALE);
    assert!(matches!(
        guard.check_order(&fat, &sample_ctx(0, 100, 0, 2_000_000_100)),
        RiskDecision::Reject(RiskViolation::FatFinger { .. })
    ));

    // Order notional too large: $600 > $500
    let big = sample_intent(Side::Bid, 100, 6 * SCALE);
    assert!(matches!(
        guard.check_order(&big, &sample_ctx(0, 100, 0, 2_000_000_200)),
        RiskDecision::Reject(RiskViolation::MaxOrderNotionalExceeded { .. })
    ));

    // Position notional breach: already long 9 units ($900), buying 2 more -> $1100 > $1000
    assert!(matches!(
        guard.check_order(&ok, &sample_ctx(9 * SCALE, 100, 0, 2_000_000_300)),
        RiskDecision::Reject(RiskViolation::MaxPositionNotionalExceeded { .. })
    ));

    // Reducing exposure when already over limit IS allowed (long 12 units, selling 2 -> 10)
    let reduce = sample_intent(Side::Ask, 100, 2 * SCALE);
    assert_eq!(
        guard.check_order(&reduce, &sample_ctx(12 * SCALE, 100, 0, 2_000_000_400)),
        RiskDecision::Allow
    );

    // Rate limit: 2 orders already accepted inside [2.0s, 2.0004s]; 3rd within same second rejected
    assert!(matches!(
        guard.check_order(&ok, &sample_ctx(0, 100, 0, 2_500_000_000)),
        RiskDecision::Reject(RiskViolation::MaxOrderRateExceeded { .. })
    ));

    // After 1s window passes, order is allowed again
    assert_eq!(
        guard.check_order(&ok, &sample_ctx(0, 100, 0, 3_100_000_000)),
        RiskDecision::Allow
    );

    // Daily loss breach (-$150 < -$100) rejects AND permanently halts guard
    assert!(matches!(
        guard.check_order(&ok, &sample_ctx(0, 100, -150, 4_200_000_000)),
        RiskDecision::Reject(RiskViolation::MaxDailyLossExceeded { .. })
    ));
    assert!(guard.is_halted());
    assert!(matches!(
        guard.check_order(&ok, &sample_ctx(0, 100, 0, 5_200_000_000)),
        RiskDecision::Reject(RiskViolation::Halted(_))
    ));
}
