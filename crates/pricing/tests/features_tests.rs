use mm_core::{
    BookLevel, EventTimings, MarketEvent, NormalizedEvent, Price, SCALE, Side, SymbolId, VenueId,
};
use mm_pricing::{
    BasisZScore, FeatureConfig, FeatureExtractor, TradeFlowImbalance, VolatilityEstimator,
    microprice_offset_bps, orderbook_imbalance_l1, orderbook_imbalance_l5,
};

const MS_NS: u64 = 1_000_000;

fn px(v: f64) -> i64 {
    Price::from_f64_checked(v).unwrap().raw()
}

fn qty(v: f64) -> i64 {
    Price::from_f64_checked(v).unwrap().raw()
}

#[test]
fn orderbook_imbalance_l1_l5_and_microprice_offset_match_exact_formulas() {
    let cfg = FeatureConfig {
        max_series: 16,
        ..Default::default()
    };
    let mut ext = FeatureExtractor::new(cfg).unwrap();

    let bids = vec![
        BookLevel::new(px(100.00), qty(3.0)),
        BookLevel::new(px(99.99), qty(4.0)),
        BookLevel::new(px(99.98), qty(6.0)),
        BookLevel::new(px(99.97), qty(4.0)),
        BookLevel::new(px(99.96), qty(5.0)),
    ];
    let asks = vec![
        BookLevel::new(px(100.02), qty(1.0)),
        BookLevel::new(px(100.03), qty(2.0)),
        BookLevel::new(px(100.04), qty(3.0)),
        BookLevel::new(px(100.05), qty(4.0)),
        BookLevel::new(px(100.06), qty(5.0)),
    ];

    let snap_ev = NormalizedEvent {
        venue: VenueId::BinanceFutures,
        symbol: SymbolId(0),
        seq: 1,
        timings: EventTimings::from_wire(1_000 * MS_NS, 1_000 * MS_NS as i64, 0),
        payload: MarketEvent::BookSnapshot {
            bids: bids.clone(),
            asks: asks.clone(),
        },
    };

    let snap = ext.on_event(&snap_ev).expect("valid snapshot features");

    // L1: (3 - 1) / (3 + 1) = +0.5
    assert!((snap.imbalance_l1 - 0.5).abs() < 1e-12);
    assert!((orderbook_imbalance_l1(qty(3.0), qty(1.0)) - 0.5).abs() < 1e-12);

    // L5 weighted (w = [1, 1/2, 1/3, 1/4, 1/5]):
    // bid_w = 3*1 + 4*0.5 + 6/3 + 4*0.25 + 5*0.2 = 3 + 2 + 2 + 1 + 1 = 9.0
    // ask_w = 1*1 + 2*0.5 + 3/3 + 4*0.25 + 5*0.2 = 1 + 1 + 1 + 1 + 1 = 5.0
    // OBI_L5 = (9 - 5) / (9 + 5) = 4 / 14
    let expected_l5 = 4.0 / 14.0;
    assert!((snap.imbalance_l5 - expected_l5).abs() < 1e-12);
    assert!((orderbook_imbalance_l5(&bids, &asks) - expected_l5).abs() < 1e-12);

    // Microprice: (100.00 * 1 + 100.02 * 3) / 4 = 100.015; mid = 100.01
    // Offset = (0.005 / 100.01) * 10_000 bps
    let expected_micro_bps = (0.005 / 100.01) * 10_000.0;
    assert!((snap.microprice_offset_bps - expected_micro_bps).abs() < 1e-9);
    assert!(
        (microprice_offset_bps(px(100.00), qty(3.0), px(100.02), qty(1.0)) - expected_micro_bps)
            .abs()
            < 1e-9
    );
}

#[test]
fn signed_trade_flow_imbalance_separates_fast_and_slow_horizons() {
    let mut tfi = TradeFlowImbalance::new([500.0, 2_000.0, 10_000.0]).unwrap();
    let t0 = 1_000 * MS_NS;

    // Sustained buyer flow over 1 second.
    for i in 0..10u64 {
        tfi.on_trade(Side::Bid, qty(1.0), t0 + i * 100 * MS_NS);
    }
    let after_buys = tfi.values_at(t0 + 1_000 * MS_NS);
    for v in after_buys {
        assert!((v - 1.0).abs() < 1e-9, "pure buy flow should yield +1.0, got {v}");
    }

    // Wait 700ms so the 500ms EMA has decayed significantly, then inject a sharp sell burst.
    let t_sell = t0 + 1_700 * MS_NS;
    tfi.on_trade(Side::Ask, qty(3.0), t_sell);
    let after_sell = tfi.values_at(t_sell);

    // Fast 500ms window flips strongly negative while slow 10s window stays positive!
    assert!(
        after_sell[0] < -0.3,
        "500ms TFI should flip negative on sell burst, got {}",
        after_sell[0]
    );
    assert!(
        after_sell[2] > 0.3,
        "10s TFI should still reflect prior buy regime, got {}",
        after_sell[2]
    );
    assert!(after_sell.iter().all(|v| v.is_finite() && (-1.0..=1.0).contains(v)));
}

#[test]
fn volatility_ewma_and_garman_klass_respond_to_regime_and_match_ohlc() {
    let mut vol = VolatilityEstimator::new(5_000.0, 1_000, 10.0).unwrap();

    // Known OHLC bar: O=100, H=102, L=98, C=100 over 1 second.
    let t0 = 1_000 * MS_NS;
    vol.on_price(px(100.0), t0);
    vol.on_price(px(102.0), t0 + 250 * MS_NS);
    vol.on_price(px(98.0), t0 + 500 * MS_NS);
    vol.on_price(px(100.0), t0 + 750 * MS_NS);
    // Close bar at t0 + 1_000ms
    vol.on_price(px(100.0), t0 + 1_000 * MS_NS);

    assert_eq!(vol.completed_bars(), 1);
    let expected_gk_bps = (0.5 * (102.0_f64 / 98.0_f64).ln().powi(2)).sqrt() * 10_000.0;
    assert!(
        (vol.garman_klass_vol_bps() - expected_gk_bps).abs() < 1e-6,
        "GK vol got {}, expected {expected_gk_bps}",
        vol.garman_klass_vol_bps()
    );
    assert!(vol.ewma_vol_bps() > 0.0 && vol.ewma_vol_bps().is_finite());

    // Compare calm vs volatile regime.
    let mut calm = VolatilityEstimator::new(2_000.0, 1_000, 5.0).unwrap();
    let mut wild = VolatilityEstimator::new(2_000.0, 1_000, 5.0).unwrap();
    for i in 0..100u64 {
        let sign = if i % 2 == 0 { 1.0 } else { -1.0 };
        let t = (i + 1) * 100 * MS_NS;
        calm.on_price(px(100.0 + sign * 0.01), t);
        wild.on_price(px(100.0 + sign * 0.50), t);
    }
    assert!(wild.ewma_vol_bps() > calm.ewma_vol_bps() * 10.0);
    assert!(wild.garman_klass_vol_bps() > calm.garman_klass_vol_bps() * 10.0);
}

#[test]
fn cross_venue_basis_zscore_detects_dislocation_and_respects_series_cap() {
    let cfg = FeatureConfig {
        basis_halflife_ms: 5_000.0,
        max_series: 2, // Bounded capacity: only 2 (venue, symbol) pairs allowed.
        ..Default::default()
    };

    let mut ext = FeatureExtractor::new(cfg)
        .unwrap()
        .with_reference_venue(VenueId::BinanceFutures);

    let sym = SymbolId(0);
    let mut t = 1_000 * MS_NS;

    // Warm up fluctuating basis around +10 +/- 1 bps between Gate and Binance.
    for i in 0..60u64 {
        let jitter_bps = if i % 2 == 0 { 1.0 } else { -1.0 };
        let binance_mid = 100.0;
        let gate_mid = binance_mid * (1.0 + (10.0 + jitter_bps) * 1e-4);

        ext.on_event(&NormalizedEvent {
            venue: VenueId::BinanceFutures,
            symbol: sym,
            seq: i + 1,
            timings: EventTimings::from_wire(t, t as i64, 0),
            payload: MarketEvent::Bbo {
                bid_px: px(binance_mid - 0.01),
                bid_qty: SCALE,
                ask_px: px(binance_mid + 0.01),
                ask_qty: SCALE,
            },
        });
        ext.on_event(&NormalizedEvent {
            venue: VenueId::GateFutures,
            symbol: sym,
            seq: i + 1,
            timings: EventTimings::from_wire(t + MS_NS, (t + MS_NS) as i64, 0),
            payload: MarketEvent::Bbo {
                bid_px: px(gate_mid - 0.01),
                bid_qty: SCALE,
                ask_px: px(gate_mid + 0.01),
                ask_qty: SCALE,
            },
        });
        t += 100 * MS_NS;
    }

    // Inject a sharp +20 bps dislocation (+10 bps above the +10 bps mean).
    let dislocated_gate = 100.0 * (1.0 + 20.0 * 1e-4);
    let snap = ext
        .on_event(&NormalizedEvent {
            venue: VenueId::GateFutures,
            symbol: sym,
            seq: 100,
            timings: EventTimings::from_wire(t, t as i64, 0),
            payload: MarketEvent::Bbo {
                bid_px: px(dislocated_gate - 0.01),
                bid_qty: SCALE,
                ask_px: px(dislocated_gate + 0.01),
                ask_qty: SCALE,
            },
        })
        .expect("Gate snapshot");

    let z = snap.basis_zscore.expect("causal basis z-score present");
    assert!(
        z > 4.0,
        "10 bps shock on ~1 bps std basis should produce z > 4.0, got {z}"
    );

    // 3rd (venue, symbol) pair must be rejected by max_series = 2 bounded capacity.
    let overflow = ext.on_event(&NormalizedEvent {
        venue: VenueId::BybitLinear,
        symbol: sym,
        seq: 1,
        timings: EventTimings::from_wire(t + MS_NS, (t + MS_NS) as i64, 0),
        payload: MarketEvent::Bbo {
            bid_px: px(99.99),
            bid_qty: SCALE,
            ask_px: px(100.01),
            ask_qty: SCALE,
        },
    });
    assert!(overflow.is_none());
    assert_eq!(ext.len(), 2);
    assert_eq!(ext.dropped_series(), 1);

    // Direct BasisZScore non-finite guard check.
    let mut bz = BasisZScore::new(1_000.0).unwrap();
    assert!(bz.update_basis_bps(f64::NAN, 1_000).is_none());
    assert_eq!(bz.samples(), 0);
}
