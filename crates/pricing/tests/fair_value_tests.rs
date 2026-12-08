use mm_core::{
    BookLevel, EventTimings, MarketEvent, NormalizedEvent, Price, SCALE, Side, SymbolId, VenueId,
};
use mm_pricing::{FairValueConfig, FairValueError, FairValueEstimator};

const MS_NS: u64 = 1_000_000;

fn px(v: f64) -> i64 {
    Price::from_f64_checked(v).unwrap().raw()
}

fn bbo_event(venue: VenueId, mid: f64, half_spread_bps: f64, mono_ns: u64) -> NormalizedEvent {
    let bid = px(mid * (1.0 - half_spread_bps * 1e-4));
    let ask = px(mid * (1.0 + half_spread_bps * 1e-4));
    NormalizedEvent {
        venue,
        symbol: SymbolId(0),
        seq: 1,
        timings: EventTimings::from_wire(mono_ns, mono_ns as i64, 0),
        payload: MarketEvent::Bbo {
            bid_px: bid,
            bid_qty: SCALE,
            ask_px: ask,
            ask_qty: SCALE,
        },
    }
}

#[test]
fn static_20bps_basis_is_removed_without_lagging_price_moves() {
    let mut cfg = FairValueConfig::for_target(VenueId::GateFutures);
    cfg.lead_lag_horizon_ms = None;
    cfg.bias_halflife_ms = 5_000.0;
    cfg.min_fresh_venues = 2;

    let mut fv = FairValueEstimator::new(cfg).unwrap();

    // Gate (target) and Bybit at 100.00; Binance persistently at +20 bps (100.20).
    let mut t = 1_000 * MS_NS;
    for _ in 0..40 {
        fv.on_event(&bbo_event(VenueId::GateFutures, 100.00, 0.5, t));
        fv.on_event(&bbo_event(VenueId::BybitLinear, 100.00, 0.5, t + MS_NS));
        fv.on_event(&bbo_event(
            VenueId::BinanceFutures,
            100.20,
            0.5,
            t + 2 * MS_NS,
        ));
        t += 100 * MS_NS;
    }

    let est = fv.estimate_at(t).expect("fresh consensus");
    let fair_mid = est.fair_mid_e8 as f64 / SCALE as f64;
    let binance_bias = fv.venue_state(VenueId::BinanceFutures).unwrap().bias_bps;

    assert!(
        (binance_bias - 20.0).abs() < 0.25,
        "expected Binance static bias ~20 bps, got {binance_bias}"
    );
    assert!(
        (fair_mid - 100.00).abs() < 0.005,
        "expected fair mid aligned to Gate 100.00 after basis removal, got {fair_mid}"
    );
    assert!(est.dispersion_bps < 0.5);
    assert_eq!(est.fresh_venue_count, 3);

    // Now the whole market jumps +15 bps to 100.15; leaders update first (Binance at 100.3503,
    // Bybit at 100.15) while Gate hasn't updated yet (still 100.00, 100ms older).
    let t_move = t + 10 * MS_NS;
    fv.on_event(&bbo_event(
        VenueId::BinanceFutures,
        100.15 * 1.0020,
        0.5,
        t_move,
    ));
    let est_after = fv
        .on_event(&bbo_event(VenueId::BybitLinear, 100.15, 0.5, t_move + MS_NS))
        .expect("fresh consensus after jump");
    let fair_after = est_after.fair_mid_e8 as f64 / SCALE as f64;

    // Fair value should track the +15 bps jump immediately without lagging behind Gate's old quote.
    assert!(
        (fair_after - 100.15).abs() < 0.03,
        "fair mid should immediately reflect the +15 bps jump to ~100.15, got {fair_after}"
    );
    assert!(
        est_after.target_bias_bps > 10.0,
        "target_bias_bps should signal Gate is lagging below fair value, got {}",
        est_after.target_bias_bps
    );
}

#[test]
fn single_venue_500bps_spike_is_rejected_by_mad_consensus() {
    let mut cfg = FairValueConfig::for_target(VenueId::GateFutures);
    cfg.lead_lag_horizon_ms = None;
    cfg.min_fresh_venues = 2;

    let mut fv = FairValueEstimator::new(cfg).unwrap();
    let t0 = 5_000 * MS_NS;

    // Warm up 4 healthy venues near 100.00.
    for step in 0..10u64 {
        let t = t0 + step * 50 * MS_NS;
        fv.on_event(&bbo_event(VenueId::GateFutures, 100.00, 1.0, t));
        fv.on_event(&bbo_event(VenueId::BinanceFutures, 100.01, 1.0, t + MS_NS));
        fv.on_event(&bbo_event(VenueId::BybitLinear, 99.99, 1.0, t + 2 * MS_NS));
        fv.on_event(&bbo_event(VenueId::OkxSwap, 100.00, 1.0, t + 3 * MS_NS));
    }

    // OkxSwap emits a massive +500 bps outlier spike to 105.00.
    let t_spike = t0 + 10 * 50 * MS_NS;
    let est = fv
        .on_event(&bbo_event(VenueId::OkxSwap, 105.00, 1.0, t_spike))
        .expect("consensus survives single-venue spike");

    let fair_mid = est.fair_mid_e8 as f64 / SCALE as f64;
    let err_bps = ((fair_mid - 100.00) / 100.00).abs() * 10_000.0;
    assert!(
        err_bps < 1.5,
        "500 bps single-venue spike must not pull fair value off-market; fair_mid={fair_mid}, err_bps={err_bps}"
    );
    assert!(
        fv.venue_state(VenueId::OkxSwap).unwrap().bias_bps.abs() < 2.0,
        "spike must not poison the venue's bias tracker"
    );

    // Also verify a brand-new venue arriving with an initial +500 bps bad print is rejected.
    let est2 = fv
        .on_event(&bbo_event(VenueId::MexcFutures, 105.00, 1.0, t_spike + MS_NS))
        .expect("consensus survives bad new venue");
    let fair_mid2 = est2.fair_mid_e8 as f64 / SCALE as f64;
    assert!(
        ((fair_mid2 - 100.00) / 100.00).abs() * 10_000.0 < 2.0,
        "initial +500 bps print from new venue must be rejected, got {fair_mid2}"
    );
}

#[test]
fn stale_venues_decay_and_hard_drop_after_max_age_ms() {
    let mut cfg = FairValueConfig::for_target(VenueId::GateFutures);
    cfg.lead_lag_horizon_ms = None;
    cfg.stale_halflife_ms = 200.0;
    cfg.max_age_ms = 1_000;
    cfg.min_fresh_venues = 2;

    let mut fv = FairValueEstimator::new(cfg).unwrap();
    let t0 = 10_000 * MS_NS;

    // Three venues quote at t0.
    fv.on_event(&bbo_event(VenueId::GateFutures, 100.00, 1.0, t0));
    fv.on_event(&bbo_event(VenueId::BinanceFutures, 100.00, 1.0, t0));
    fv.on_event(&bbo_event(VenueId::BybitLinear, 100.00, 1.0, t0));

    // At t0 + 900ms, Bybit goes silent (aged 900ms, still < max_age_ms=1000ms),
    // while Gate and Binance refresh at 100.04 (+4 bps). Because Bybit is heavily down-weighted
    // (weight = 2^(-900/200) ≈ 0.044 vs 1.0 each for Gate & Binance), fair mid stays very close to 100.04.
    let t1 = t0 + 900 * MS_NS;
    fv.on_event(&bbo_event(VenueId::GateFutures, 100.04, 1.0, t1));
    let est_decayed = fv
        .on_event(&bbo_event(VenueId::BinanceFutures, 100.04, 1.0, t1))
        .expect("3 fresh venues with 1 decayed");
    assert_eq!(est_decayed.fresh_venue_count, 3);
    let mid_decayed = est_decayed.fair_mid_e8 as f64 / SCALE as f64;
    assert!(
        (mid_decayed - 100.04).abs() < 0.005,
        "heavily decayed venue should barely affect consensus, got {mid_decayed}"
    );

    // At t0 + 1_100ms, Bybit's age is 1_100ms > max_age_ms (1_000ms) -> hard dropped!
    let t2 = t0 + 1_100 * MS_NS;
    let est_dropped = fv.estimate_at(t2).expect("2 fresh venues remain");
    assert_eq!(est_dropped.fresh_venue_count, 2);
    let mid_dropped = est_dropped.fair_mid_e8 as f64 / SCALE as f64;
    assert!((mid_dropped - 100.04).abs() < 0.001);

    // At t1 + 1_100ms, ALL venues exceed max_age_ms -> fewer than min_fresh_venues -> None!
    let t_all_stale = t1 + 1_100 * MS_NS;
    assert!(fv.estimate_at(t_all_stale).is_none());
}

#[test]
fn online_lead_lag_learns_leader_return_signal() {
    let mut cfg = FairValueConfig::for_target(VenueId::GateFutures);
    cfg.lead_lag_horizon_ms = Some(200);
    cfg.lead_lag_forgetting = 0.98;
    cfg.max_age_ms = 2_000;
    cfg.min_fresh_venues = 2;

    let mut fv = FairValueEstimator::new(cfg).unwrap();
    let binance_slot = fv.register_leader(VenueId::BinanceFutures).unwrap();

    // Simulate a clean lead-lag regime where Binance jumps by +/- delta_bps at step t,
    // while Gate and Bybit stay flat initially (so median consensus stays flat) and then
    // Gate catches up by 80% of Binance's move 200ms later.
    let mut base_mid = 100.0_f64;
    let mut t = 1_000 * MS_NS;

    // Initial alignment
    fv.on_event(&bbo_event(VenueId::GateFutures, base_mid, 1.0, t));
    fv.on_event(&bbo_event(VenueId::BybitLinear, base_mid, 1.0, t));
    fv.on_event(&bbo_event(VenueId::BinanceFutures, base_mid, 1.0, t));
    t += 500 * MS_NS;

    let mut state = 0x1234_5678_9abc_def0_u64;
    for _ in 0..45usize {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        let delta_bps = if state & 1 == 0 { 6.0 } else { -6.0 };
        let leader_mid = base_mid * (1.0 + delta_bps * 1e-4);

        // Refresh lagging venues at current base_mid, then Binance leads.
        fv.on_event(&bbo_event(VenueId::GateFutures, base_mid, 1.0, t));
        fv.on_event(&bbo_event(VenueId::BybitLinear, base_mid, 1.0, t + MS_NS));
        fv.on_event(&bbo_event(
            VenueId::BinanceFutures,
            leader_mid,
            1.0,
            t + 2 * MS_NS,
        ));

        // 200ms later, Gate (target) and Bybit realize 80% of Binance's move.
        t += 220 * MS_NS;
        base_mid *= 1.0 + (0.8 * delta_bps) * 1e-4;
        fv.on_event(&bbo_event(VenueId::GateFutures, base_mid, 1.0, t));
        fv.on_event(&bbo_event(VenueId::BybitLinear, base_mid, 1.0, t + MS_NS));
        fv.on_event(&bbo_event(
            VenueId::BinanceFutures,
            base_mid,
            1.0,
            t + 2 * MS_NS,
        ));

        // Wait so decayed recent returns settle cleanly before next impulse.
        t += 1_000 * MS_NS;
    }

    assert!(
        fv.lead_lag_model().samples() >= 20,
        "expected matured lead-lag samples, got {}",
        fv.lead_lag_model().samples()
    );
    let learned_beta = fv.lead_lag_model().betas()[binance_slot];
    assert!(
        learned_beta > 0.3 && learned_beta < 1.2,
        "expected positive learned lead beta for Binance, got {learned_beta}"
    );

    // Emit a fresh +8 bps jump on Binance while Gate/Bybit have not moved yet.
    fv.on_event(&bbo_event(VenueId::GateFutures, base_mid, 1.0, t));
    fv.on_event(&bbo_event(VenueId::BybitLinear, base_mid, 1.0, t + MS_NS));
    let est = fv
        .on_event(&bbo_event(
            VenueId::BinanceFutures,
            base_mid * (1.0 + 8.0 * 1e-4),
            1.0,
            t + 2 * MS_NS,
        ))
        .expect("estimate with lead-lag signal");

    assert!(
        est.lead_signal_bps > 1.5,
        "expected positive lead_signal_bps on upward Binance jump, got {}",
        est.lead_signal_bps
    );
    assert!(est.fair_bid_e8 > 0 && est.fair_bid_e8 <= est.fair_mid_e8 && est.fair_mid_e8 <= est.fair_ask_e8);
}

#[test]
fn rejects_invalid_config_and_malformed_quotes_without_nan() {
    let mut bad = FairValueConfig::for_target(VenueId::GateFutures);
    bad.stale_halflife_ms = f64::NAN;
    assert!(matches!(
        FairValueEstimator::new(bad),
        Err(FairValueError::InvalidStaleHalflife(_))
    ));

    let mut bad2 = FairValueConfig::for_target(VenueId::GateFutures);
    bad2.min_fresh_venues = 0;
    assert!(matches!(
        FairValueEstimator::new(bad2),
        Err(FairValueError::InvalidMinFreshVenues { got: 0 })
    ));

    let mut cfg = FairValueConfig::for_target(VenueId::GateFutures);
    cfg.min_fresh_venues = 1;
    let mut fv = FairValueEstimator::new(cfg).unwrap();

    // Crossed book (bid > ask) and zero price must be rejected cleanly.
    let crossed = NormalizedEvent {
        venue: VenueId::GateFutures,
        symbol: SymbolId(0),
        seq: 1,
        timings: EventTimings::from_wire(1_000 * MS_NS, 1_000 * MS_NS as i64, 0),
        payload: MarketEvent::Bbo {
            bid_px: px(101.0),
            bid_qty: SCALE,
            ask_px: px(100.0),
            ask_qty: SCALE,
        },
    };
    assert!(fv.on_event(&crossed).is_none());
    assert_eq!(fv.rejected_events(), 1);
}

#[test]
fn book_snapshot_and_book_delta_venues_stay_fresh_and_move_fair_value() {
    let mut cfg = FairValueConfig::for_target(VenueId::BybitLinear);
    cfg.lead_lag_horizon_ms = None;
    cfg.max_age_ms = 2_000;
    cfg.min_fresh_venues = 2;

    let mut fv = FairValueEstimator::new(cfg).unwrap();
    let t0 = 10_000 * MS_NS;

    // Venue 1 (BybitLinear, target): snapshot at 100.00 (bid=99.95/99.90, ask=100.05/100.10)
    let bybit_snap = NormalizedEvent {
        venue: VenueId::BybitLinear,
        symbol: SymbolId(0),
        seq: 1,
        timings: EventTimings::from_wire(t0, t0 as i64, 0),
        payload: MarketEvent::BookSnapshot {
            bids: vec![
                BookLevel::new(px(99.95), SCALE),
                BookLevel::new(px(99.90), 2 * SCALE),
            ],
            asks: vec![
                BookLevel::new(px(100.05), SCALE),
                BookLevel::new(px(100.10), 2 * SCALE),
            ],
        },
    };
    assert!(fv.on_event(&bybit_snap).is_none()); // only 1 venue so far

    // Venue 2 (Lighter, delta-only after snapshot): snapshot at 100.00
    let lighter_snap = NormalizedEvent {
        venue: VenueId::Lighter,
        symbol: SymbolId(0),
        seq: 1,
        timings: EventTimings::from_wire(t0 + MS_NS, (t0 + MS_NS) as i64, 0),
        payload: MarketEvent::BookSnapshot {
            bids: vec![BookLevel::new(px(99.95), SCALE)],
            asks: vec![BookLevel::new(px(100.05), SCALE)],
        },
    };
    let est0 = fv.on_event(&lighter_snap).expect("2 fresh snapshot venues");
    assert_eq!(est0.fresh_venue_count, 2);
    assert!((est0.fair_mid_e8 as f64 / SCALE as f64 - 100.00).abs() < 1e-4);

    // Venue 3 (Paradex): delta-only startup (no snapshot at all!)
    let p_bid = NormalizedEvent {
        venue: VenueId::Paradex,
        symbol: SymbolId(0),
        seq: 1,
        timings: EventTimings::from_wire(t0 + 2 * MS_NS, (t0 + 2 * MS_NS) as i64, 0),
        payload: MarketEvent::BookDelta {
            side: Side::Bid,
            price: px(99.95),
            qty: SCALE,
            is_last_in_batch: false,
        },
    };
    let p_ask = NormalizedEvent {
        venue: VenueId::Paradex,
        symbol: SymbolId(0),
        seq: 2,
        timings: EventTimings::from_wire(t0 + 2 * MS_NS, (t0 + 2 * MS_NS) as i64, 0),
        payload: MarketEvent::BookDelta {
            side: Side::Ask,
            price: px(100.05),
            qty: SCALE,
            is_last_in_batch: true,
        },
    };
    fv.on_event(&p_bid);
    let est_p = fv.on_event(&p_ask).expect("3rd delta-only venue active");
    assert_eq!(est_p.fresh_venue_count, 3);

    // Deleting Bybit's top ask (100.05) promotes level-2 ask (100.10) inside L2Book<10>.
    let promote_ask = NormalizedEvent {
        venue: VenueId::BybitLinear,
        symbol: SymbolId(0),
        seq: 2,
        timings: EventTimings::from_wire(t0 + 5 * MS_NS, (t0 + 5 * MS_NS) as i64, 0),
        payload: MarketEvent::BookDelta {
            side: Side::Ask,
            price: px(100.05),
            qty: 0,
            is_last_in_batch: true,
        },
    };
    fv.on_event(&promote_ask);
    assert_eq!(
        fv.venue_state(VenueId::BybitLinear).unwrap().ask_px_e8,
        px(100.10),
        "removing best ask must promote depth-2 ask from L2Book<10>"
    );
    // Restore Bybit best ask to 100.05 and clear depth-2 100.10 before the synchronized sweep.
    fv.on_event(&NormalizedEvent {
        venue: VenueId::BybitLinear,
        symbol: SymbolId(0),
        seq: 3,
        timings: EventTimings::from_wire(t0 + 6 * MS_NS, (t0 + 6 * MS_NS) as i64, 0),
        payload: MarketEvent::BookDelta {
            side: Side::Ask,
            price: px(100.10),
            qty: 0,
            is_last_in_batch: false,
        },
    });
    fv.on_event(&NormalizedEvent {
        venue: VenueId::BybitLinear,
        symbol: SymbolId(0),
        seq: 4,
        timings: EventTimings::from_wire(t0 + 6 * MS_NS, (t0 + 6 * MS_NS) as i64, 0),
        payload: MarketEvent::BookDelta {
            side: Side::Ask,
            price: px(100.05),
            qty: SCALE,
            is_last_in_batch: true,
        },
    });

    // Advance 5_000ms (> 2.5x max_age_ms) while refreshing ALL three venues strictly via BookDelta!
    // Alternate update order across steps so no single venue artificially leads every 1s gap.
    let mut t = t0;
    for step in 1..=5u64 {
        t += 1_000 * MS_NS;
        let new_bid = 99.95 + 0.10 * step as f64;
        let new_ask = 100.05 + 0.10 * step as f64;
        let prev_ask = 100.05 + 0.10 * (step - 1) as f64;

        let order = if step % 2 == 1 {
            [VenueId::Lighter, VenueId::Paradex, VenueId::BybitLinear]
        } else {
            [VenueId::BybitLinear, VenueId::Lighter, VenueId::Paradex]
        };

        for (v_idx, venue) in order.into_iter().enumerate() {
            let tv = t + (v_idx as u64) * MS_NS;
            // Intermediate delta removes old ask (is_last_in_batch = false)
            let rm_ask = NormalizedEvent {
                venue,
                symbol: SymbolId(0),
                seq: step * 10 + 1,
                timings: EventTimings::from_wire(tv, tv as i64, 0),
                payload: MarketEvent::BookDelta {
                    side: Side::Ask,
                    price: px(prev_ask),
                    qty: 0,
                    is_last_in_batch: false,
                },
            };
            // Add new ask (is_last_in_batch = false)
            let add_ask = NormalizedEvent {
                venue,
                symbol: SymbolId(0),
                seq: step * 10 + 2,
                timings: EventTimings::from_wire(tv, tv as i64, 0),
                payload: MarketEvent::BookDelta {
                    side: Side::Ask,
                    price: px(new_ask),
                    qty: SCALE,
                    is_last_in_batch: false,
                },
            };
            // Add new better bid (is_last_in_batch = true)
            let add_bid = NormalizedEvent {
                venue,
                symbol: SymbolId(0),
                seq: step * 10 + 3,
                timings: EventTimings::from_wire(tv, tv as i64, 0),
                payload: MarketEvent::BookDelta {
                    side: Side::Bid,
                    price: px(new_bid),
                    qty: SCALE,
                    is_last_in_batch: true,
                },
            };
            fv.on_event(&rm_ask);
            fv.on_event(&add_ask);
            fv.on_event(&add_bid);
        }
    }

    let est_moved = fv
        .estimate_at(t + 100 * MS_NS)
        .expect("delta-only venues must stay fresh past max_age_ms");
    assert_eq!(est_moved.fresh_venue_count, 3);
    let fair_mid = est_moved.fair_mid_e8 as f64 / SCALE as f64;
    assert!(
        (fair_mid - 100.50).abs() < 0.01,
        "BookDelta updates must move fair value to ~100.50, got {fair_mid}"
    );

    // Crossed BookDelta batch (bid >= ask) on is_last_in_batch must be rejected without poisoning state.
    let prev_rejected = fv.rejected_events();
    let cross_delta = NormalizedEvent {
        venue: VenueId::Lighter,
        symbol: SymbolId(0),
        seq: 999,
        timings: EventTimings::from_wire(t + 200 * MS_NS, (t + 200 * MS_NS) as i64, 0),
        payload: MarketEvent::BookDelta {
            side: Side::Bid,
            price: px(101.00), // crosses ask at 100.55
            qty: SCALE,
            is_last_in_batch: true,
        },
    };
    let est_after_cross = fv.on_event(&cross_delta).expect("other venues stay valid");
    assert_eq!(fv.rejected_events(), prev_rejected + 1);
    let fair_after_cross = est_after_cross.fair_mid_e8 as f64 / SCALE as f64;
    assert!(
        (fair_after_cross - 100.50).abs() < 0.01,
        "crossed delta must not pull fair value, got {fair_after_cross}"
    );
}
