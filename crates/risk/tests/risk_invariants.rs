use mm_core::{
    ClientOrderId, Fill, OrderIntent, Price, Qty, RiskContext, RiskDecision, RiskGuard,
    RiskViolation, SCALE, Side, SymbolId, TimeInForce, VenueId,
};
use mm_risk::{
    DetailedRiskDecision, DetailedRiskViolation, HaltPolicy, HardRiskGuard, PositionLedger,
    RiskConfigError, RiskLimits,
};

const SEC_NS: u64 = 1_000_000_000;

fn limits_baseline() -> RiskLimits {
    RiskLimits {
        max_order_notional_e8: 500 * SCALE as i128,
        max_symbol_position_notional_e8: 1_000 * SCALE as i128,
        max_portfolio_gross_notional_e8: 2_000 * SCALE as i128,
        max_portfolio_net_notional_e8: 1_500 * SCALE as i128,
        max_daily_loss_e8: 100 * SCALE,
        max_orders_per_window: 2,
        rate_window_ns: SEC_NS,
        max_price_deviation_bps: 100, // 1.00%
        max_market_data_age_ns: 2 * SEC_NS,
        heartbeat_timeout_ns: 5 * SEC_NS,
        halt_policy: HaltPolicy::RejectAll,
    }
}

fn intent(
    venue: VenueId,
    symbol: SymbolId,
    side: Side,
    price_e8: i64,
    qty_e8: i64,
    reduce_only: bool,
) -> OrderIntent {
    OrderIntent {
        client_order_id: ClientOrderId(1),
        venue,
        symbol,
        side,
        price: Price::from_raw(price_e8),
        qty: Qty::from_raw(qty_e8),
        tif: TimeInForce::PostOnly,
        reduce_only,
        created_mono_ns: SEC_NS,
    }
}

fn ctx(pos_e8: i64, mid_e8: i64, daily_pnl_e8: i64, now_ns: u64) -> RiskContext {
    RiskContext {
        position_qty: Qty::from_raw(pos_e8),
        reference_mid: Price::from_raw(mid_e8),
        daily_pnl_e8,
        now_mono_ns: now_ns,
    }
}

fn fill(venue: VenueId, symbol: SymbolId, side: Side, price_e8: i64, qty_e8: i64, fee_e8: i64) -> Fill {
    Fill {
        client_order_id: ClientOrderId(1),
        exchange_order_id: None,
        venue,
        symbol,
        side,
        price: Price::from_raw(price_e8),
        qty: Qty::from_raw(qty_e8),
        fee_e8,
        is_maker: true,
        fill_wall_ns: 1,
    }
}

#[test]
fn order_notional_symbol_cap_reducing_allowance_and_rate_window() {
    let mut guard = HardRiskGuard::try_new(limits_baseline()).expect("valid limits");
    let v = VenueId::GateFutures;
    let btc = SymbolId(0);

    // Record fresh reference market data at t=2s.
    guard.record_market_data(v, btc, Price::from_raw(100 * SCALE), 2 * SEC_NS);

    // 1. Valid $200 buy (2 units @ $100)
    let ok_buy = intent(v, btc, Side::Bid, 100 * SCALE, 2 * SCALE, false);
    assert_eq!(
        guard.check_order(&ok_buy, &ctx(0, 100 * SCALE, 0, 2 * SEC_NS)),
        RiskDecision::Allow
    );

    // 2. Per-order notional cap: $600 > $500 rejected
    let too_big = intent(v, btc, Side::Bid, 100 * SCALE, 6 * SCALE, false);
    assert!(matches!(
        guard.check_order_detailed(&too_big, &ctx(0, 100 * SCALE, 0, 2 * SEC_NS + 100)),
        DetailedRiskDecision::Reject {
            violation: DetailedRiskViolation::MaxOrderNotionalExceeded { .. },
            requires_cancel_all: false,
        }
    ));

    // 3. Per-symbol net position cap: long 9 ($900), buying 2 -> $1100 > $1000 rejected
    assert!(matches!(
        guard.check_order_detailed(&ok_buy, &ctx(9 * SCALE, 100 * SCALE, 0, 2 * SEC_NS + 200)),
        DetailedRiskDecision::Reject {
            violation: DetailedRiskViolation::MaxSymbolPositionNotionalExceeded { .. },
            requires_cancel_all: false,
        }
    ));

    // 4. Risk-reducing order when already over cap (long 12, selling 2 -> 10) IS explicitly allowed
    let reduce_sell = intent(v, btc, Side::Ask, 100 * SCALE, 2 * SCALE, true);
    assert_eq!(
        guard.check_order(&reduce_sell, &ctx(12 * SCALE, 100 * SCALE, 0, 2 * SEC_NS + 300)),
        RiskDecision::Allow
    );

    // 5. Rate limiter: 2 accepted inside [2.0s, 2.0000003s]; 3rd within window rejected
    assert!(matches!(
        guard.check_order_detailed(&ok_buy, &ctx(0, 100 * SCALE, 0, 2 * SEC_NS + 500_000_000)),
        DetailedRiskDecision::Reject {
            violation: DetailedRiskViolation::MaxOrderRateExceeded {
                orders_in_window: 2,
                max_per_window: 2,
                ..
            },
            requires_cancel_all: false,
        }
    ));

    // 6. After 1s rate window slides past (t = 3.1s, still within 2s MD staleness), order allowed
    assert_eq!(
        guard.check_order(&ok_buy, &ctx(0, 100 * SCALE, 0, 3 * SEC_NS + 100_000_000)),
        RiskDecision::Allow
    );
}

#[test]
fn portfolio_gross_and_net_notional_caps_across_symbols_and_venues() {
    let mut limits = limits_baseline();
    limits.max_orders_per_window = 20;
    limits.max_order_notional_e8 = 1_000 * SCALE as i128;
    limits.max_symbol_position_notional_e8 = 1_500 * SCALE as i128;
    limits.max_portfolio_gross_notional_e8 = 2_000 * SCALE as i128;
    limits.max_portfolio_net_notional_e8 = 1_000 * SCALE as i128;

    let mut guard = HardRiskGuard::try_new(limits).expect("valid limits");
    let gate = VenueId::GateFutures;
    let lighter = VenueId::Lighter;
    let btc = SymbolId(0);
    let eth = SymbolId(1);
    let sol = SymbolId(2);
    let t = 10 * SEC_NS;

    guard.record_market_data(gate, btc, Price::from_raw(100 * SCALE), t);
    guard.record_market_data(lighter, eth, Price::from_raw(100 * SCALE), t);
    guard.record_market_data(gate, sol, Price::from_raw(100 * SCALE), t);

    // Seed portfolio: Gate BTC = +$900, Lighter ETH = -$900 -> Gross = $1800, Net = $0
    guard.on_fill(&fill(gate, btc, Side::Bid, 100 * SCALE, 9 * SCALE, 0));
    guard.on_fill(&fill(lighter, eth, Side::Ask, 100 * SCALE, 9 * SCALE, 0));
    assert_eq!(guard.ledger().gross_notional_e8(), Some(1_800 * SCALE as i128));
    assert_eq!(guard.ledger().net_notional_e8(), Some(0));

    // Buying $300 SOL would push gross to $2100 > $2000 (even though net is only $300) -> REJECT
    let buy_sol = intent(gate, sol, Side::Bid, 100 * SCALE, 3 * SCALE, false);
    assert!(matches!(
        guard.check_order_detailed(&buy_sol, &ctx(0, 100 * SCALE, 0, t)),
        DetailedRiskDecision::Reject {
            violation: DetailedRiskViolation::MaxPortfolioGrossNotionalExceeded { .. },
            requires_cancel_all: false,
        }
    ));

    // Reducing Gate BTC by selling $200 reduces gross to $1600 (net becomes $200 <= $1000) -> ALLOW
    let sell_btc = intent(gate, btc, Side::Ask, 100 * SCALE, 2 * SCALE, true);
    assert_eq!(
        guard.check_order(&sell_btc, &guard.risk_context_for(gate, btc, t)),
        RiskDecision::Allow
    );

    // Now flip ETH to LONG +$900 (total long portfolio: BTC +$900, ETH +$900 -> Gross $1800, Net $1800)
    // Wait: set up BTC +$500, ETH +$400 -> Gross $900, Net $900.
    let mut guard2 = HardRiskGuard::try_new(RiskLimits {
        max_orders_per_window: 20,
        max_order_notional_e8: 1_000 * SCALE as i128,
        max_symbol_position_notional_e8: 1_500 * SCALE as i128,
        max_portfolio_gross_notional_e8: 3_000 * SCALE as i128,
        max_portfolio_net_notional_e8: 1_000 * SCALE as i128,
        ..limits_baseline()
    })
    .unwrap();
    guard2.record_market_data(gate, btc, Price::from_raw(100 * SCALE), t);
    guard2.record_market_data(lighter, eth, Price::from_raw(100 * SCALE), t);
    guard2.record_market_data(gate, sol, Price::from_raw(100 * SCALE), t);
    guard2.on_fill(&fill(gate, btc, Side::Bid, 100 * SCALE, 5 * SCALE, 0));
    guard2.on_fill(&fill(lighter, eth, Side::Bid, 100 * SCALE, 4 * SCALE, 0));

    // Buying $200 SOL -> Gross $1100 (<= $3000), Net $1100 (> $1000) -> REJECT portfolio net cap!
    let buy_sol_2 = intent(gate, sol, Side::Bid, 100 * SCALE, 2 * SCALE, false);
    assert!(matches!(
        guard2.check_order_detailed(&buy_sol_2, &ctx(0, 100 * SCALE, 0, t)),
        DetailedRiskDecision::Reject {
            violation: DetailedRiskViolation::MaxPortfolioNetNotionalExceeded { .. },
            requires_cancel_all: false,
        }
    ));

    // Selling $200 SOL -> Gross $1100 (<= $3000), Net $700 (<= $1000) -> ALLOW!
    let sell_sol_2 = intent(gate, sol, Side::Ask, 100 * SCALE, 2 * SCALE, false);
    assert_eq!(
        guard2.check_order(&sell_sol_2, &ctx(0, 100 * SCALE, 0, t)),
        RiskDecision::Allow
    );
}

#[test]
fn daily_loss_kill_switch_latches_permanently_until_operator_reset() {
    let mut guard = HardRiskGuard::try_new(limits_baseline()).unwrap();
    let v = VenueId::GateFutures;
    let btc = SymbolId(0);
    let t = 2 * SEC_NS;

    // Long 5 units at $100; mark drops to $75 -> unrealized loss = -$125 (< -$100 cap!)
    guard.on_fill(&fill(v, btc, Side::Bid, 100 * SCALE, 5 * SCALE, 0));
    guard.record_market_data(v, btc, Price::from_raw(75 * SCALE), t);
    assert_eq!(guard.ledger().total_unrealized_pnl_e8(), -125 * SCALE as i128);

    // Even if caller passes ctx.daily_pnl_e8 = 0, ledger MTM loss trips kill-switch!
    let sell = intent(v, btc, Side::Ask, 75 * SCALE, SCALE, true);
    let decision = guard.check_order_detailed(&sell, &ctx(5 * SCALE, 75 * SCALE, 0, t));
    assert!(matches!(
        decision,
        DetailedRiskDecision::Reject {
            violation: DetailedRiskViolation::DailyLossKillSwitch { .. },
            requires_cancel_all: true,
        }
    ));
    assert!(guard.is_halted());
    assert!(guard.is_daily_loss_latched());
    assert!(guard.requires_cancel_all());

    // Even if mark rebounds to $105 (positive PnL!), guard stays PERMANENTLY latched halted!
    guard.record_market_data(v, btc, Price::from_raw(105 * SCALE), t + 100_000_000);
    let after_rebound = guard.check_order_detailed(
        &intent(v, btc, Side::Bid, 105 * SCALE, SCALE, false),
        &guard.risk_context_for(v, btc, t + 100_000_000),
    );
    assert!(matches!(
        after_rebound,
        DetailedRiskDecision::Reject {
            violation: DetailedRiskViolation::Halted(_),
            requires_cancel_all: true,
        }
    ));

    // Explicit operator reset clears the latch and allows trading again.
    guard.operator_reset_halt("risk-desk-approved-reset", true);
    assert!(!guard.is_halted());
    assert!(!guard.is_daily_loss_latched());
    assert_eq!(
        guard.check_order(
            &intent(v, btc, Side::Bid, 105 * SCALE, SCALE, false),
            &guard.risk_context_for(v, btc, t + 200_000_000),
        ),
        RiskDecision::Allow
    );
}

#[test]
fn configurable_halt_policy_allow_reduce_only_blocks_flips_and_risk_increases() {
    let mut limits = limits_baseline();
    limits.halt_policy = HaltPolicy::AllowReduceOnly;
    let mut guard = HardRiskGuard::try_new(limits).unwrap();
    let v = VenueId::GateFutures;
    let btc = SymbolId(0);
    let t = 2 * SEC_NS;

    guard.record_market_data(v, btc, Price::from_raw(100 * SCALE), t);
    guard.on_fill(&fill(v, btc, Side::Bid, 100 * SCALE, 4 * SCALE, 0));
    guard.halt("operator-manual-halt".to_string());

    // Non-reduce-only sell is rejected while halted
    let normal_sell = intent(v, btc, Side::Ask, 100 * SCALE, 2 * SCALE, false);
    assert!(matches!(
        guard.check_order(&normal_sell, &guard.risk_context_for(v, btc, t)),
        RiskDecision::Reject(RiskViolation::Halted(_))
    ));

    // Reduce-only order that would flip from +4 to -1 is rejected while halted
    let flip_sell = intent(v, btc, Side::Ask, 100 * SCALE, 5 * SCALE, true);
    assert!(matches!(
        guard.check_order(&flip_sell, &guard.risk_context_for(v, btc, t)),
        RiskDecision::Reject(RiskViolation::Halted(_))
    ));

    // Reduce-only order strictly shrinking +4 -> +2 is allowed
    let unwind_sell = intent(v, btc, Side::Ask, 100 * SCALE, 2 * SCALE, true);
    assert_eq!(
        guard.check_order(&unwind_sell, &guard.risk_context_for(v, btc, t)),
        RiskDecision::Allow
    );
}

#[test]
fn fat_finger_collar_and_stale_or_missing_market_data_fail_closed() {
    let mut guard = HardRiskGuard::try_new(limits_baseline()).unwrap();
    let v = VenueId::GateFutures;
    let btc = SymbolId(0);
    let buy = intent(v, btc, Side::Bid, 100 * SCALE, SCALE, false);

    // 1. No market data recorded yet -> fail closed even if ctx.reference_mid is populated
    assert!(matches!(
        guard.check_order_detailed(&buy, &ctx(0, 100 * SCALE, 0, 2 * SEC_NS)),
        DetailedRiskDecision::Reject {
            violation: DetailedRiskViolation::MissingReferencePrice,
            ..
        }
    ));

    // 2. Record fresh market data at t = 2s
    guard.record_market_data(v, btc, Price::from_raw(100 * SCALE), 2 * SEC_NS);

    // Exact 100 bps boundary ($101.00 vs $100.00) -> allowed
    let boundary_ok = intent(v, btc, Side::Bid, 101 * SCALE, SCALE, false);
    assert_eq!(
        guard.check_order(&boundary_ok, &ctx(0, 100 * SCALE, 0, 2 * SEC_NS)),
        RiskDecision::Allow
    );

    // 1 satoshi above 100 bps ($101.00000001 vs $100.00) -> rejected (no truncation loophole!)
    let one_tick_over = intent(v, btc, Side::Bid, 101 * SCALE + 1, SCALE, false);
    assert!(matches!(
        guard.check_order_detailed(&one_tick_over, &ctx(0, 100 * SCALE, 0, 2 * SEC_NS + 10)),
        DetailedRiskDecision::Reject {
            violation: DetailedRiskViolation::FatFinger { .. },
            ..
        }
    ));

    // 3. Stale market data: age = 2.001s > max_market_data_age_ns (2.0s) -> rejected!
    let stale_t = 4 * SEC_NS + 1_000_000;
    assert!(matches!(
        guard.check_order_detailed(&buy, &ctx(0, 100 * SCALE, 0, stale_t)),
        DetailedRiskDecision::Reject {
            violation: DetailedRiskViolation::StaleMarketData { .. },
            ..
        }
    ));
}

#[test]
fn dead_mans_switch_respects_startup_grace_period_and_trips_after_timeout() {
    let mut guard = HardRiskGuard::try_new(limits_baseline()).unwrap();

    // Arm startup at t = 1s (5s heartbeat_timeout_ns -> grace period through t = 6s).
    guard.arm_dead_mans_switch(SEC_NS);
    assert!(!guard.check_dead_mans_switch(2 * SEC_NS));
    assert!(!guard.check_dead_mans_switch(6 * SEC_NS));
    assert!(!guard.is_halted());

    // 1ns past startup grace period with no heartbeat -> trips and latches halted.
    assert!(guard.check_dead_mans_switch(6 * SEC_NS + 1));
    assert!(guard.is_halted());
    assert!(guard.requires_cancel_all());

    // Also verify lazy startup anchor when arm_dead_mans_switch was not called explicitly.
    let mut lazy_guard = HardRiskGuard::try_new(limits_baseline()).unwrap();
    assert!(!lazy_guard.check_dead_mans_switch(SEC_NS));
    assert!(!lazy_guard.check_dead_mans_switch(6 * SEC_NS));
    assert!(!lazy_guard.is_halted());
    assert!(lazy_guard.check_dead_mans_switch(6 * SEC_NS + 1));
    assert!(lazy_guard.is_halted());

    // Reset and record heartbeat at t = 10s
    guard.operator_reset_halt("test-reset", false);
    guard.record_heartbeat(10 * SEC_NS);

    // Within 5s timeout -> healthy
    assert!(!guard.check_dead_mans_switch(14 * SEC_NS));
    assert!(!guard.check_dead_mans_switch(15 * SEC_NS));
    assert!(!guard.is_halted());

    // 1ns beyond 5s timeout -> trips and latches halted
    assert!(guard.check_dead_mans_switch(15 * SEC_NS + 1));
    assert!(guard.is_halted());
    assert!(guard.requires_cancel_all());
}

#[test]
fn batch_check_blocks_cumulative_notional_bypass_and_allows_two_sided_quotes() {
    let mut limits = limits_baseline();
    limits.max_orders_per_window = 50;
    limits.max_order_notional_e8 = 500 * SCALE as i128;
    limits.max_symbol_position_notional_e8 = 1_000 * SCALE as i128;
    limits.max_portfolio_gross_notional_e8 = 1_500 * SCALE as i128;
    limits.max_portfolio_net_notional_e8 = 1_000 * SCALE as i128;

    let mut guard = HardRiskGuard::try_new(limits).unwrap();
    let v = VenueId::GateFutures;
    let btc = SymbolId(0);
    let eth = SymbolId(1);
    let t = 5 * SEC_NS;
    guard.record_market_data(v, btc, Price::from_raw(100 * SCALE), t);
    guard.record_market_data(v, eth, Price::from_raw(100 * SCALE), t);

    // 1. 10 x $500 BUY orders in one batch MUST be blocked by $1,000 symbol cap!
    let ten_buys: Vec<OrderIntent> = (1..=10)
        .map(|cid| {
            let mut o = intent(v, btc, Side::Bid, 100 * SCALE, 5 * SCALE, false);
            o.client_order_id = ClientOrderId(cid);
            o.created_mono_ns = t;
            o
        })
        .collect();
    assert!(matches!(
        guard.check_batch(&ten_buys, t),
        DetailedRiskDecision::Reject {
            violation: DetailedRiskViolation::MaxSymbolPositionNotionalExceeded { .. },
            requires_cancel_all: false,
        }
    ));

    // 2. Portfolio net cap: 3 x $500 BUY orders across BTC + ETH ($1,500 net > $1,000 net cap) blocked!
    let cross_sym_net_batch = vec![
        intent(v, btc, Side::Bid, 100 * SCALE, 5 * SCALE, false),
        intent(v, btc, Side::Bid, 100 * SCALE, 5 * SCALE, false),
        intent(v, eth, Side::Bid, 100 * SCALE, 5 * SCALE, false),
    ];
    assert!(matches!(
        guard.check_batch(&cross_sym_net_batch, t),
        DetailedRiskDecision::Reject {
            violation: DetailedRiskViolation::MaxPortfolioNetNotionalExceeded { .. },
            requires_cancel_all: false,
        }
    ));

    // 3. Portfolio gross cap: Buy $1,000 BTC + Sell $1,000 ETH -> net $0, gross $2,000 > $1,500 blocked!
    let cross_sym_gross_batch = vec![
        intent(v, btc, Side::Bid, 100 * SCALE, 5 * SCALE, false),
        intent(v, btc, Side::Bid, 100 * SCALE, 5 * SCALE, false),
        intent(v, eth, Side::Ask, 100 * SCALE, 5 * SCALE, false),
        intent(v, eth, Side::Ask, 100 * SCALE, 5 * SCALE, false),
    ];
    assert!(matches!(
        guard.check_batch(&cross_sym_gross_batch, t),
        DetailedRiskDecision::Reject {
            violation: DetailedRiskViolation::MaxPortfolioGrossNotionalExceeded { .. },
            requires_cancel_all: false,
        }
    ));

    // 4. Normal 2-sided quoting [Buy $500 BTC, Sell $500 BTC] IS allowed within $1,000 cap!
    let two_sided = vec![
        intent(v, btc, Side::Bid, 100 * SCALE, 5 * SCALE, false),
        intent(v, btc, Side::Ask, 100 * SCALE, 5 * SCALE, false),
    ];
    assert_eq!(guard.check_batch(&two_sided, t), DetailedRiskDecision::Allow);
}

#[test]
fn risk_reducing_exemption_blocks_sign_flip_across_symbol_gross_and_net_caps() {
    let v = VenueId::GateFutures;
    let btc = SymbolId(0);
    let eth = SymbolId(1);
    let t = 5 * SEC_NS;

    // Case A: Symbol net cap breached (+100 units @ $2 ref_mid = +$200 vs $80 cap).
    // A single sell of 190 units @ $0.40 ($76 order notional <= $80 max_order_notional)
    // would flip +100 -> -90 (-$180 notional, smaller magnitude than $200, opposite sign) -> MUST REJECT!
    let mut guard_sym = HardRiskGuard::try_new(RiskLimits {
        max_orders_per_window: 20,
        max_order_notional_e8: 80 * SCALE as i128,
        max_symbol_position_notional_e8: 80 * SCALE as i128,
        max_portfolio_gross_notional_e8: 500 * SCALE as i128,
        max_portfolio_net_notional_e8: 500 * SCALE as i128,
        max_price_deviation_bps: 9_000,
        ..limits_baseline()
    })
    .unwrap();
    guard_sym.record_market_data(v, btc, Price::from_raw(2 * SCALE), t);
    guard_sym.on_fill(&fill(v, btc, Side::Bid, 2 * SCALE, 100 * SCALE, 0));

    let flip_190 = intent(v, btc, Side::Ask, 40_000_000, 190 * SCALE, false);
    assert!(matches!(
        guard_sym.check_order_detailed(&flip_190, &guard_sym.risk_context_for(v, btc, t)),
        DetailedRiskDecision::Reject {
            violation: DetailedRiskViolation::MaxSymbolPositionNotionalExceeded { .. },
            ..
        }
    ));
    // Strictly reducing +100 -> +90 (same sign) or +100 -> 0 (flat) IS allowed.
    let reduce_10 = intent(v, btc, Side::Ask, 2 * SCALE, 10 * SCALE, true);
    assert_eq!(
        guard_sym.check_order_detailed(&reduce_10, &guard_sym.risk_context_for(v, btc, t)),
        DetailedRiskDecision::Allow
    );
    let flatten_100 = intent(v, btc, Side::Ask, 40_000_000, 100 * SCALE, true);
    assert_eq!(
        guard_sym.check_order_detailed(&flatten_100, &guard_sym.risk_context_for(v, btc, t)),
        DetailedRiskDecision::Allow
    );

    // Case B: Portfolio gross cap breached (BTC +50 @ $2 = $100 + ETH +50 @ $2 = $100 -> $200 gross > $150 cap).
    // Selling 90 BTC @ $1.00 ($90 order <= $150) flips BTC +50 -> -40 (-$80 <= $150 symbol cap),
    // reducing gross $200 -> $180 (> $150 cap) via a sign flip on BTC -> MUST REJECT!
    let mut guard_gross = HardRiskGuard::try_new(RiskLimits {
        max_orders_per_window: 20,
        max_order_notional_e8: 150 * SCALE as i128,
        max_symbol_position_notional_e8: 150 * SCALE as i128,
        max_portfolio_gross_notional_e8: 150 * SCALE as i128,
        max_portfolio_net_notional_e8: 150 * SCALE as i128,
        max_price_deviation_bps: 9_000,
        ..limits_baseline()
    })
    .unwrap();
    guard_gross.record_market_data(v, btc, Price::from_raw(2 * SCALE), t);
    guard_gross.record_market_data(v, eth, Price::from_raw(2 * SCALE), t);
    guard_gross.on_fill(&fill(v, btc, Side::Bid, 2 * SCALE, 50 * SCALE, 0));
    guard_gross.on_fill(&fill(v, eth, Side::Bid, 2 * SCALE, 50 * SCALE, 0));

    // Selling 90 BTC @ $1.00 ($90 order <= $150) flips BTC +50 -> -40 (-$80 <= $150 symbol cap),
    // portfolio gross drops $200 -> $180 (still > $150 gross cap!) via a sign flip on BTC -> MUST REJECT!
    let flip_btc_90 = intent(v, btc, Side::Ask, SCALE, 90 * SCALE, false);
    assert!(matches!(
        guard_gross.check_order_detailed(&flip_btc_90, &guard_gross.risk_context_for(v, btc, t)),
        DetailedRiskDecision::Reject {
            violation: DetailedRiskViolation::MaxPortfolioGrossNotionalExceeded { .. },
            ..
        }
    ));
    // Reducing BTC +50 -> +40 (same sign) shrinks gross $200 -> $180 without sign flip -> ALLOWED!
    assert_eq!(
        guard_gross.check_order_detailed(&reduce_10, &guard_gross.risk_context_for(v, btc, t)),
        DetailedRiskDecision::Allow
    );

    // Case C: Portfolio net cap breached (BTC +$100, ETH $0 -> net +$100 vs $80 net cap; gross cap $500).
    // Selling $190 ETH leaves gross = $290 (<= $500), flips portfolio net from +$100 to -$90 (> $80 cap) -> MUST REJECT!
    let mut guard_net = HardRiskGuard::try_new(RiskLimits {
        max_orders_per_window: 20,
        max_order_notional_e8: 200 * SCALE as i128,
        max_symbol_position_notional_e8: 500 * SCALE as i128,
        max_portfolio_gross_notional_e8: 500 * SCALE as i128,
        max_portfolio_net_notional_e8: 80 * SCALE as i128,
        ..limits_baseline()
    })
    .unwrap();
    guard_net.record_market_data(v, btc, Price::from_raw(SCALE), t);
    guard_net.record_market_data(v, eth, Price::from_raw(SCALE), t);
    guard_net.on_fill(&fill(v, btc, Side::Bid, SCALE, 100 * SCALE, 0));

    let flip_eth_190 = intent(v, eth, Side::Ask, SCALE, 190 * SCALE, false);
    assert!(matches!(
        guard_net.check_order_detailed(&flip_eth_190, &guard_net.risk_context_for(v, eth, t)),
        DetailedRiskDecision::Reject {
            violation: DetailedRiskViolation::MaxPortfolioNetNotionalExceeded { .. },
            ..
        }
    ));
    // Selling $10 ETH reduces portfolio net from +$100 to +$90 (same sign) -> ALLOWED!
    let reduce_eth_10 = intent(v, eth, Side::Ask, SCALE, 10 * SCALE, false);
    assert_eq!(
        guard_net.check_order_detailed(&reduce_eth_10, &guard_net.risk_context_for(v, eth, t)),
        DetailedRiskDecision::Allow
    );
}

#[test]
fn yaml_loader_accepts_valid_config_and_rejects_out_of_range_values() {
    let valid_yaml = r#"
max_order_notional_e8: 50000000000
max_symbol_position_notional_e8: 200000000000
max_portfolio_gross_notional_e8: 1000000000000
max_portfolio_net_notional_e8: 500000000000
max_daily_loss_e8: 25000000000
max_orders_per_window: 25
rate_window_ns: 1000000000
max_price_deviation_bps: 150
max_market_data_age_ns: 3000000000
heartbeat_timeout_ns: 10000000000
halt_policy: reject_all
"#;
    let parsed = RiskLimits::from_yaml_str(valid_yaml).expect("valid YAML must parse");
    assert_eq!(parsed.max_orders_per_window, 25);
    assert_eq!(parsed.halt_policy, HaltPolicy::RejectAll);

    // File loading test via temp file in system temp dir (cleaned up immediately)
    let path = std::env::temp_dir().join(format!(
        "mm_risk_limits_test_{}.yaml",
        std::process::id()
    ));
    std::fs::write(&path, valid_yaml).unwrap();
    let loaded = RiskLimits::from_yaml_file(&path).expect("from_yaml_file must succeed");
    let _ = std::fs::remove_file(&path);
    assert_eq!(loaded, parsed);

    // Reject zero/negative caps
    let mut bad = parsed.clone();
    bad.max_order_notional_e8 = 0;
    assert!(matches!(
        bad.validate(),
        Err(RiskConfigError::Validation {
            field: "max_order_notional_e8",
            ..
        })
    ));

    // Reject >100% fat-finger band
    let mut bad_ff = parsed.clone();
    bad_ff.max_price_deviation_bps = 10_001;
    assert!(matches!(
        bad_ff.validate(),
        Err(RiskConfigError::Validation {
            field: "max_price_deviation_bps",
            ..
        })
    ));

    // Reject portfolio net > gross
    let mut bad_net = parsed.clone();
    bad_net.max_portfolio_net_notional_e8 = bad_net.max_portfolio_gross_notional_e8 + 1;
    assert!(matches!(
        bad_net.validate(),
        Err(RiskConfigError::Validation {
            field: "max_portfolio_net_notional_e8",
            ..
        })
    ));

    // HardRiskGuard::new fails closed if handed invalid limits
    let bad_guard = HardRiskGuard::new(bad_ff);
    assert!(bad_guard.is_halted());
}

#[test]
fn position_ledger_exact_fixed_point_long_short_flip_and_fees() {
    let mut ledger = PositionLedger::new();
    let v = VenueId::Lighter;
    let sym = SymbolId(0);

    // 1. Buy 2.0 @ $100.00 (fee = $0.10)
    ledger.apply_fill(&fill(v, sym, Side::Bid, 100 * SCALE, 2 * SCALE, SCALE / 10));
    // 2. Buy 2.0 @ $110.00 (fee = $0.10) -> qty = +4.0, avg_entry = $105.00
    ledger.apply_fill(&fill(v, sym, Side::Bid, 110 * SCALE, 2 * SCALE, SCALE / 10));
    let pos = ledger.position(v, sym).unwrap();
    assert_eq!(pos.qty_e8, 4 * SCALE as i128);
    assert_eq!(pos.avg_entry_price_e8, 105 * SCALE as i128);
    assert_eq!(pos.realized_pnl_e8, 0);

    // 3. Mark @ $115.00 -> unrealized = 4 * ($115 - $105) = +$40.00
    ledger.update_mark_price(v, sym, Price::from_raw(115 * SCALE));
    assert_eq!(ledger.total_unrealized_pnl_e8(), 40 * SCALE as i128);

    // 4. Partial close: Sell 1.0 @ $120.00 (rebate = -$0.05) -> realized = +$15.00, qty = +3.0, entry stays $105.00
    ledger.apply_fill(&fill(v, sym, Side::Ask, 120 * SCALE, SCALE, -(SCALE / 20)));
    let pos = ledger.position(v, sym).unwrap();
    assert_eq!(pos.qty_e8, 3 * SCALE as i128);
    assert_eq!(pos.avg_entry_price_e8, 105 * SCALE as i128);
    assert_eq!(pos.realized_pnl_e8, 15 * SCALE as i128);

    // 5. Flip long -> short: Sell 5.0 @ $100.00 (fee = $0.05)
    //    Closes remaining 3.0 long at $100 vs $105 entry => realized delta = -$15.00 (total realized = $0)
    //    Opens -2.0 short at $100.00
    ledger.apply_fill(&fill(v, sym, Side::Ask, 100 * SCALE, 5 * SCALE, SCALE / 20));
    let pos = ledger.position(v, sym).unwrap();
    assert_eq!(pos.qty_e8, -2 * SCALE as i128);
    assert_eq!(pos.avg_entry_price_e8, 100 * SCALE as i128);
    assert_eq!(pos.realized_pnl_e8, 0);

    // 6. Mark drops to $90.00 -> short unrealized = (-2) * (90 - 100) = +$20.00
    ledger.update_mark_price(v, sym, Price::from_raw(90 * SCALE));
    assert_eq!(ledger.total_unrealized_pnl_e8(), 20 * SCALE as i128);

    // 7. Cover full short: Buy 2.0 @ $92.00 (fee = $0) -> realized = 2 * ($100 - $92) = +$16.00, flat
    ledger.apply_fill(&fill(v, sym, Side::Bid, 92 * SCALE, 2 * SCALE, 0));
    let pos = ledger.position(v, sym).unwrap();
    assert_eq!(pos.qty_e8, 0);
    assert_eq!(pos.avg_entry_price_e8, 0);
    assert_eq!(pos.realized_pnl_e8, 16 * SCALE as i128);
    // Cumulative fees: +0.10 + 0.10 - 0.05 + 0.05 + 0 = +0.20
    assert_eq!(pos.cumulative_fees_e8, (2 * SCALE / 10) as i128);
    assert_eq!(ledger.total_net_pnl_e8(), (158 * SCALE / 10) as i128); // $15.80 exact
}
