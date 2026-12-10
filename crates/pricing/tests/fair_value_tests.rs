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

fn bbo_event_with_exch_ts(
    venue: VenueId,
    mid: f64,
    half_spread_bps: f64,
    mono_ns: u64,
    wall_ns: i64,
    exchange_ts_ns: i64,
) -> NormalizedEvent {
    let bid = px(mid * (1.0 - half_spread_bps * 1e-4));
    let ask = px(mid * (1.0 + half_spread_bps * 1e-4));
    NormalizedEvent {
        venue,
        symbol: SymbolId(0),
        seq: 1,
        timings: EventTimings {
            exchange_ts_ns,
            wire_recv_mono_ns: mono_ns,
            wire_recv_wall_ns: wall_ns,
            parsed_mono_ns: mono_ns,
            deduped_mono_ns: mono_ns,
            winner_conn_id: 0,
        },
        payload: MarketEvent::Bbo {
            bid_px: bid,
            bid_qty: SCALE,
            ask_px: ask,
            ask_qty: SCALE,
        },
    }
}

fn trade_event(venue: VenueId, price: f64, side: Side, mono_ns: u64) -> NormalizedEvent {
    NormalizedEvent {
        venue,
        symbol: SymbolId(0),
        seq: 1,
        timings: EventTimings::from_wire(mono_ns, mono_ns as i64, 0),
        payload: MarketEvent::Trade {
            price: px(price),
            qty: SCALE,
            aggressor_side: side,
            trade_id: mono_ns,
        },
    }
}

#[test]
fn tier1_leaders_dominate_all_18_venues_and_reserve_rls_slots() {
    let cfg = FairValueConfig::for_target(VenueId::GateFutures);
    let mut fv = FairValueEstimator::new(cfg).unwrap();
    let t0 = 5_000 * MS_NS;

    // Deliberately connect and tick ALL 11 long-tail venues FIRST before any Tier-1 leader arrives.
    let mut seq_offset = 0u64;
    for v in VenueId::ALL.into_iter().filter(|v| v.is_long_tail()) {
        fv.on_event(&bbo_event(v, 100.00, 1.0, t0 + seq_offset * MS_NS));
        seq_offset += 1;
    }
    // Then connect all 7 Tier-1 leaders.
    for v in VenueId::ALL.into_iter().filter(|v| !v.is_long_tail()) {
        fv.on_event(&bbo_event(v, 100.00, 0.5, t0 + seq_offset * MS_NS));
        seq_offset += 1;
    }

    // Every Tier-1 leader must own an RLS slot even when all 11 long-tail venues ticked first
    // (Tier-1 leaders preempt long-tail slots cleanly while leaving the 8th slot usable for a
    // long-tail leader, and long-tail-only symbols get full lead-lag coverage).
    let mut long_tail_slots = 0usize;
    for v in VenueId::ALL {
        if !v.is_long_tail() {
            assert!(
                fv.leader_slot(v).is_some(),
                "Tier-1 leader {v} must receive an RLS slot even when arriving after long-tail venues"
            );
        } else if fv.leader_slot(v).is_some() {
            long_tail_slots += 1;
        }
    }
    assert_eq!(
        long_tail_slots, 1,
        "exactly 1 remaining slot (8 - 7 Tier-1) should remain occupied by a long-tail venue"
    );

    // Now all 7 Tier-1 leaders jump +15 bps to 100.15 while all 11 long-tail venues remain at 100.00.
    let t_jump = t0 + 50 * MS_NS;
    let mut last_est = None;
    for (i, v) in VenueId::ALL
        .into_iter()
        .filter(|v| !v.is_long_tail())
        .enumerate()
    {
        last_est = fv.on_event(&bbo_event(v, 100.15, 0.5, t_jump + (i as u64) * MS_NS));
    }

    let est = last_est.expect("consensus across all 18 venues");
    let fair_mid = est.fair_mid_e8 as f64 / SCALE as f64;
    assert_eq!(est.fresh_venue_count, VenueId::COUNT as u8);
    assert!(
        (fair_mid - 100.15).abs() < 0.02,
        "7 Tier-1 leaders must dominate 11 stagnant long-tail venues; expected ~100.15, got {fair_mid}"
    );
    assert!(
        est.target_bias_bps > 12.0,
        "target_bias_bps should reflect Gate lagging ~15 bps below leaders, got {}",
        est.target_bias_bps
    );
}

#[test]
fn high_frequency_leader_burst_coalesces_without_starving_rls_ring() {
    let mut cfg = FairValueConfig::for_target(VenueId::GateFutures);
    cfg.lead_lag_horizon_ms = Some(250);
    cfg.min_fresh_venues = 2;
    let mut fv = FairValueEstimator::new(cfg).unwrap();

    let leaders = [
        VenueId::BinanceFutures,
        VenueId::BybitLinear,
        VenueId::OkxSwap,
        VenueId::Hyperliquid,
    ];

    let mut t = 1_000 * MS_NS;
    fv.on_event(&bbo_event(VenueId::GateFutures, 100.00, 1.0, t));
    for &l in &leaders {
        fv.on_event(&bbo_event(l, 100.00, 0.5, t));
    }

    // Stream 1,200 leader ticks over 600ms (2,000 ticks/sec — >4x old 256-slot ring capacity per horizon).
    for step in 1..=1_200u64 {
        t += 500_000; // 0.5ms per tick
        let venue = leaders[(step as usize) % leaders.len()];
        let mid = 100.00 + (step as f64) * 0.0001;
        fv.on_event(&bbo_event(venue, mid, 0.5, t));
        if step % 20 == 0 {
            fv.on_event(&bbo_event(VenueId::GateFutures, mid, 1.0, t));
        }
    }

    assert_eq!(
        fv.dropped_lead_samples(),
        0,
        "coalesced sampling must prevent ring-buffer starvation under 2,000 ticks/sec bursts"
    );
    assert!(
        fv.lead_lag_model().samples() >= 20,
        "expected matured RLS samples during high-frequency burst, got {}",
        fv.lead_lag_model().samples()
    );
}

#[test]
fn slow_target_catchup_does_not_invert_rls_betas_negative() {
    let mut cfg = FairValueConfig::for_target(VenueId::Lighter);
    cfg.lead_lag_horizon_ms = Some(250);
    cfg.lead_lag_forgetting = 0.98;
    cfg.min_fresh_venues = 2;

    let mut fv = FairValueEstimator::new(cfg).unwrap();
    fv.set_venue_weight(VenueId::Lighter, 0.15).unwrap();

    let leaders = [
        VenueId::BinanceFutures,
        VenueId::BybitLinear,
        VenueId::OkxSwap,
    ];

    let mut base_mid = 100.00_f64;
    let mut t = 1_000 * MS_NS;
    fv.on_event(&bbo_event(VenueId::Lighter, base_mid, 2.0, t));
    for &l in &leaders {
        fv.on_event(&bbo_event(l, base_mid, 0.5, t));
    }
    t += 500 * MS_NS;

    // Repeatedly move all 3 Tier-1 leaders permanently by +/-10 bps (pseudo-random direction and
    // rotating arrival order) while slow Lighter only catches up 40% by t+260ms (the remaining
    // 60% arrives at t+600ms). Under the old target-vs-consensus label this produced negative
    // betas; training on future consensus return avoids sign inversion.
    let mut rng = 0x9e37_79b9_7f4a_7c15_u64;
    for i in 0..40usize {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        let sign = if rng & 1 == 0 { 1.0 } else { -1.0 };
        let new_mid = base_mid * (1.0 + sign * 10.0 * 1e-4);
        let partial_target = base_mid * (1.0 + sign * 4.0 * 1e-4);

        for k in 0..leaders.len() {
            let l = leaders[(i + k) % leaders.len()];
            fv.on_event(&bbo_event(l, new_mid, 0.5, t + (k as u64) * MS_NS));
        }

        // At t+260ms, leaders hold at new_mid while Lighter is still lagging at partial_target.
        t += 260 * MS_NS;
        fv.on_event(&bbo_event(VenueId::Lighter, partial_target, 2.0, t));
        for k in 0..leaders.len() {
            let l = leaders[(i + k) % leaders.len()];
            fv.on_event(&bbo_event(l, new_mid, 0.5, t + ((k + 1) as u64) * MS_NS));
        }

        // At t+600ms, Lighter finishes catching up.
        t += 340 * MS_NS;
        base_mid = new_mid;
        fv.on_event(&bbo_event(VenueId::Lighter, base_mid, 2.0, t));
        for k in 0..leaders.len() {
            let l = leaders[(i + k) % leaders.len()];
            fv.on_event(&bbo_event(l, base_mid, 0.5, t + ((k + 1) as u64) * MS_NS));
        }
        t += 1_200 * MS_NS;
    }

    assert!(fv.lead_lag_model().samples() >= 20);
    let betas = fv.lead_lag_model().betas();
    for &l in &leaders {
        let slot = fv.leader_slot(l).unwrap();
        assert!(
            betas[slot] > -0.1,
            "slow target catch-up must not invert leader {l} beta strongly negative; got {}",
            betas[slot]
        );
    }

    // 1. Single-leader jump (+10 bps on first leader while other two sit flat): RLS anticipates
    //    positively (not inverted negative!).
    let target_jump = base_mid * 1.0010;
    let est_first = fv
        .on_event(&bbo_event(leaders[0], target_jump, 0.5, t))
        .unwrap();
    assert!(
        est_first.lead_signal_bps > 2.0 && est_first.lead_signal_bps <= 10.05,
        "single-leader jump must yield positive bounded lead_signal_bps, got {}",
        est_first.lead_signal_bps
    );

    // 2. Second leader confirms (+10 bps) while third leader still lags at base_mid:
    //    consensus flips to +10 bps and laggard must NOT drag fair_mid backward.
    let est_majority = fv
        .on_event(&bbo_event(leaders[1], target_jump, 0.5, t + MS_NS))
        .unwrap();
    let fair_majority = est_majority.fair_mid_e8 as f64 / SCALE as f64;
    let err_maj_bps = ((fair_majority - target_jump) / target_jump).abs() * 10_000.0;
    assert!(
        err_maj_bps < 1.5 && est_majority.lead_signal_bps.abs() < 0.5,
        "majority confirmation with 1 laggard must track target_jump with ~0 lead_signal; fair={fair_majority}, expected={target_jump}, lead_sig={}",
        est_majority.lead_signal_bps
    );

    // 3. All 3 leaders confirm (+10 bps): zero double-counting, exact tracking.
    let est = fv
        .on_event(&bbo_event(leaders[2], target_jump, 0.5, t + 2 * MS_NS))
        .unwrap();
    let fair_mid = est.fair_mid_e8 as f64 / SCALE as f64;
    let err_bps = ((fair_mid - target_jump) / target_jump).abs() * 10_000.0;
    assert!(
        err_bps < 1.5 && est.lead_signal_bps.abs() < 0.5,
        "fair_mid should track permanent leader jump within 1.5 bps; fair={fair_mid}, expected={target_jump}, lead_sig={}",
        est.lead_signal_bps
    );
}

#[test]
fn wire_lag_cancels_static_clock_skew_and_gates_congested_feed() {
    let mut cfg = FairValueConfig::for_target(VenueId::GateFutures);
    cfg.lead_lag_horizon_ms = None;
    cfg.stale_halflife_ms = 200.0;
    cfg.max_age_ms = 1_500;
    cfg.min_fresh_venues = 2;

    let mut fv = FairValueEstimator::new(cfg).unwrap();
    let wall_origin = 1_700_000_000_000_000_000_i64;
    let mut t = 5_000 * MS_NS;

    // Warm up 3 Tier-1 leaders:
    // - BinanceFutures has -40ms constant clock skew (exchange clock ahead of local wall clock)
    // - BybitLinear has +15ms constant transit latency
    // - OkxSwap has +10ms constant transit latency
    // - BinanceSpot omits exchange_ts_ns (0)
    for _ in 0..5 {
        let wall = wall_origin + t as i64;
        fv.on_event(&bbo_event_with_exch_ts(
            VenueId::BinanceFutures,
            100.00,
            0.5,
            t,
            wall,
            wall + 40 * MS_NS as i64,
        ));
        fv.on_event(&bbo_event_with_exch_ts(
            VenueId::BybitLinear,
            100.00,
            0.5,
            t + MS_NS,
            wall + MS_NS as i64,
            wall + MS_NS as i64 - 15 * MS_NS as i64,
        ));
        fv.on_event(&bbo_event_with_exch_ts(
            VenueId::OkxSwap,
            100.00,
            0.5,
            t + 2 * MS_NS,
            wall + 2 * MS_NS as i64,
            wall + 2 * MS_NS as i64 - 10 * MS_NS as i64,
        ));
        fv.on_event(&bbo_event(VenueId::BinanceSpot, 100.00, 0.5, t + 3 * MS_NS));
        t += 50 * MS_NS;
    }

    assert_eq!(
        fv.venue_state(VenueId::BinanceFutures)
            .unwrap()
            .excess_wire_lag_ns,
        0,
        "constant negative clock skew must cancel out to 0 excess wire lag"
    );
    assert_eq!(
        fv.venue_state(VenueId::BinanceSpot)
            .unwrap()
            .excess_wire_lag_ns,
        0,
        "missing exchange_ts_ns must never fabricate wire lag"
    );

    // Now OkxSwap suffers severe congestion (+1,800ms exchange-to-wire delay > max_age_ms=1,500ms)
    // even though its packet just arrived locally, while healthy venues jump to 100.12.
    let wall = wall_origin + t as i64;
    fv.on_event(&bbo_event_with_exch_ts(
        VenueId::BinanceFutures,
        100.12,
        0.5,
        t,
        wall,
        wall + 40 * MS_NS as i64,
    ));
    fv.on_event(&bbo_event_with_exch_ts(
        VenueId::BybitLinear,
        100.12,
        0.5,
        t + MS_NS,
        wall + MS_NS as i64,
        wall + MS_NS as i64 - 15 * MS_NS as i64,
    ));
    fv.on_event(&bbo_event(VenueId::BinanceSpot, 100.12, 0.5, t + 2 * MS_NS));
    let est_congested = fv
        .on_event(&bbo_event_with_exch_ts(
            VenueId::OkxSwap,
            100.00, // stale price delivered 1.8s late
            0.5,
            t + 3 * MS_NS,
            wall + 3 * MS_NS as i64,
            wall + 3 * MS_NS as i64 - 1_810 * MS_NS as i64,
        ))
        .expect("healthy venues remain fresh");

    assert!(
        fv.venue_state(VenueId::OkxSwap).unwrap().excess_wire_lag_ns >= 1_750 * MS_NS,
        "expected ~1.8s excess wire lag on congested OKX"
    );
    assert_eq!(
        est_congested.fresh_venue_count, 3,
        "congested OKX exceeding max_age_ms via excess wire lag must be hard-dropped"
    );
    let fair_mid = est_congested.fair_mid_e8 as f64 / SCALE as f64;
    assert!((fair_mid - 100.12).abs() < 0.005);

    // Once OKX recovers to normal +10ms transit latency, excess lag resets immediately to 0.
    t += 50 * MS_NS;
    let wall_rec = wall_origin + t as i64;
    let est_recovered = fv
        .on_event(&bbo_event_with_exch_ts(
            VenueId::OkxSwap,
            100.12,
            0.5,
            t,
            wall_rec,
            wall_rec - 10 * MS_NS as i64,
        ))
        .expect("recovered OKX rejoins consensus");
    assert_eq!(fv.venue_state(VenueId::OkxSwap).unwrap().excess_wire_lag_ns, 0);
    assert_eq!(est_recovered.fresh_venue_count, 4);
}

#[test]
fn fresh_trade_through_accelerates_fair_value_without_bounce_or_double_count() {
    let mut cfg = FairValueConfig::for_target(VenueId::GateFutures);
    cfg.lead_lag_horizon_ms = None;
    cfg.min_fresh_venues = 2;
    let mut fv = FairValueEstimator::new(cfg).unwrap();

    let t0 = 5_000 * MS_NS;
    fv.on_event(&bbo_event(VenueId::GateFutures, 100.00, 1.0, t0));
    fv.on_event(&bbo_event(VenueId::BinanceFutures, 100.00, 1.0, t0 + MS_NS));
    fv.on_event(&bbo_event(VenueId::BybitLinear, 100.00, 1.0, t0 + 2 * MS_NS));

    // 1. Inside-spread trade (100.005 is inside [99.99, 100.01]) must NOT inject bid-ask bounce.
    let est_inside = fv
        .on_event(&trade_event(
            VenueId::BinanceFutures,
            100.005,
            Side::Bid,
            t0 + 5 * MS_NS,
        ))
        .unwrap();
    assert!(
        ((est_inside.fair_mid_e8 as f64 / SCALE as f64) - 100.00).abs() < 0.001,
        "inside-spread trade must not shift fair mid"
    );

    // 2. Fresh sweep trades strictly above ask (100.10 > 100.01) on Binance & Bybit move fair
    //    value immediately BEFORE their BBO feeds refresh.
    fv.on_event(&trade_event(
        VenueId::BinanceFutures,
        100.10,
        Side::Bid,
        t0 + 10 * MS_NS,
    ));
    let est_sweep = fv
        .on_event(&trade_event(
            VenueId::BybitLinear,
            100.10,
            Side::Bid,
            t0 + 11 * MS_NS,
        ))
        .unwrap();
    let fair_sweep = est_sweep.fair_mid_e8 as f64 / SCALE as f64;
    assert!(
        (fair_sweep - 100.10).abs() < 0.015,
        "fresh trade-through sweeps on leaders should immediately move fair_mid to ~100.10, got {fair_sweep}"
    );

    // 3. Fat-finger trade (+500 bps) must be ignored.
    let est_fat = fv
        .on_event(&trade_event(
            VenueId::BinanceFutures,
            105.00,
            Side::Bid,
            t0 + 12 * MS_NS,
        ))
        .unwrap();
    let fair_fat = est_fat.fair_mid_e8 as f64 / SCALE as f64;
    assert!(
        (fair_fat - 100.10).abs() < 0.02,
        "fat-finger trade must not corrupt fair_mid, got {fair_fat}"
    );

    // 4. Subsequent BBO refresh at 100.10 must NOT double-count Binance's return feature.
    fv.on_event(&bbo_event(
        VenueId::BinanceFutures,
        100.10,
        1.0,
        t0 + 15 * MS_NS,
    ));
    let ret = fv
        .venue_state(VenueId::BinanceFutures)
        .unwrap()
        .recent_return_bps;
    assert!(
        ret > 8.0 && ret < 11.5,
        "BBO catch-up after trade-through must not double-count return; expected ~10 bps, got {ret}"
    );
}

#[test]
fn precision_weighting_downweights_wide_and_noisy_venues_with_byzantine_median_cap() {
    let mut cfg = FairValueConfig::for_target(VenueId::GateFutures);
    cfg.lead_lag_horizon_ms = None;
    cfg.min_fresh_venues = 2;
    let mut fv = FairValueEstimator::new(cfg).unwrap();

    let mut t = 1_000 * MS_NS;
    // 4 Tier-1 venues:
    // - BinanceFutures & BybitLinear: tight 0.5 bps spread, clean 100.00
    // - OkxSwap: wide 15 bps half-spread, clean 100.00
    // - Hyperliquid: tight 0.5 bps spread, but chronically noisy +/-12 bps bounces that revert
    for step in 0..60u64 {
        let bounce = if step % 2 == 0 { 100.12 } else { 99.88 };
        fv.on_event(&bbo_event(VenueId::BinanceFutures, 100.00, 0.5, t));
        fv.on_event(&bbo_event(VenueId::BybitLinear, 100.00, 0.5, t + MS_NS));
        fv.on_event(&bbo_event(VenueId::OkxSwap, 100.00, 15.0, t + 2 * MS_NS));
        fv.on_event(&bbo_event(VenueId::Hyperliquid, bounce, 0.5, t + 3 * MS_NS));
        t += 100 * MS_NS;
    }

    let w_binance = fv.venue_precision_weight(VenueId::BinanceFutures);
    let w_okx = fv.venue_precision_weight(VenueId::OkxSwap);
    let w_hl = fv.venue_precision_weight(VenueId::Hyperliquid);

    assert!(
        w_okx < 0.1 * w_binance,
        "wide-spread OKX ({w_okx}) must be heavily downweighted vs tight Binance ({w_binance})"
    );
    assert!(
        w_hl < 0.25 * w_binance,
        "chronically noisy Hyperliquid ({w_hl}) must be downweighted via forward-error variance vs Binance ({w_binance})"
    );

    // Verify 1-venue Byzantine breakdown protection: even if 1 venue has 50x static weight
    // across 3 fresh venues, a +500 bps corrupt print from that dominant venue cannot hijack median.
    let mut fv_cap = FairValueEstimator::new(cfg).unwrap();
    fv_cap.set_venue_weight(VenueId::BinanceFutures, 50.0).unwrap();
    let tc = 5_000 * MS_NS;
    fv_cap.on_event(&bbo_event(VenueId::BinanceFutures, 100.00, 0.5, tc));
    fv_cap.on_event(&bbo_event(VenueId::BybitLinear, 100.00, 0.5, tc + MS_NS));
    fv_cap.on_event(&bbo_event(VenueId::GateFutures, 100.00, 0.5, tc + 2 * MS_NS));

    let est_corrupt = fv_cap
        .on_event(&bbo_event(VenueId::BinanceFutures, 105.00, 0.5, tc + 10 * MS_NS))
        .expect("consensus survives dominant-venue spike");
    let fair_corrupt = est_corrupt.fair_mid_e8 as f64 / SCALE as f64;
    assert!(
        ((fair_corrupt - 100.00) / 100.00).abs() * 10_000.0 < 2.0,
        "single dominant venue with 50x weight must never hijack 3-venue median; got {fair_corrupt}"
    );
}

#[test]
fn bias_tracker_ignores_moves_during_target_stall_and_feed_congestion() {
    let mut cfg = FairValueConfig::for_target(VenueId::GateFutures);
    cfg.lead_lag_horizon_ms = None;
    cfg.bias_halflife_ms = 2_000.0;
    cfg.min_fresh_venues = 2;
    let mut fv = FairValueEstimator::new(cfg).unwrap();

    let wall_origin = 1_700_000_000_000_000_000_i64;
    let mut t = 1_000 * MS_NS;
    // Warm up synchronized Binance (+20 bps static bias) vs Gate (target).
    for _ in 0..20 {
        let wall = wall_origin + t as i64;
        fv.on_event(&bbo_event_with_exch_ts(
            VenueId::GateFutures,
            100.00,
            0.5,
            t,
            wall,
            wall - 5 * MS_NS as i64,
        ));
        fv.on_event(&bbo_event_with_exch_ts(
            VenueId::BinanceFutures,
            100.20,
            0.5,
            t + MS_NS,
            wall + MS_NS as i64,
            wall + MS_NS as i64 - 5 * MS_NS as i64,
        ));
        t += 50 * MS_NS;
    }

    let bias_before = fv.venue_state(VenueId::BinanceFutures).unwrap().bias_bps;
    assert!((bias_before - 20.0).abs() < 0.25);

    // Stall Gate for 600ms (> 100ms sync skew limit) while Binance rips +30 bps.
    for _ in 0..10 {
        t += 60 * MS_NS;
        let wall = wall_origin + t as i64;
        fv.on_event(&bbo_event_with_exch_ts(
            VenueId::BinanceFutures,
            100.50,
            0.5,
            t,
            wall,
            wall - 5 * MS_NS as i64,
        ));
    }

    let bias_after_stall = fv.venue_state(VenueId::BinanceFutures).unwrap().bias_bps;
    assert!(
        (bias_after_stall - bias_before).abs() < 0.05,
        "leader move during target stall must not leak into bias_bps: before={bias_before}, after={bias_after_stall}"
    );

    // Re-align Gate & Binance cleanly at 100.30 / 100.50 (preserving +20 bps bias), then inject
    // a congested Binance feed (+300ms excess lag) at 100.90; congested updates must not move bias.
    t += 50 * MS_NS;
    let wall_realign = wall_origin + t as i64;
    fv.on_event(&bbo_event_with_exch_ts(
        VenueId::GateFutures,
        100.30,
        0.5,
        t,
        wall_realign,
        wall_realign - 5 * MS_NS as i64,
    ));
    let bias_before_congestion = fv.venue_state(VenueId::BinanceFutures).unwrap().bias_bps;
    assert!((bias_before_congestion - 20.0).abs() < 0.25);

    t += 50 * MS_NS;
    let wall = wall_origin + t as i64;
    fv.on_event(&bbo_event_with_exch_ts(
        VenueId::GateFutures,
        100.30,
        0.5,
        t,
        wall,
        wall - 5 * MS_NS as i64,
    ));
    fv.on_event(&bbo_event_with_exch_ts(
        VenueId::BinanceFutures,
        100.90,
        0.5,
        t + MS_NS,
        wall + MS_NS as i64,
        wall + MS_NS as i64 - 305 * MS_NS as i64,
    ));
    let bias_after_congestion = fv.venue_state(VenueId::BinanceFutures).unwrap().bias_bps;
    assert!(
        (bias_after_congestion - bias_before_congestion).abs() < 0.05,
        "congested leader feed must not update bias_bps: before={bias_before_congestion}, after={bias_after_congestion}"
    );
}

fn trade_event_with_exch_ts(
    venue: VenueId,
    price: f64,
    side: Side,
    mono_ns: u64,
    wall_ns: i64,
    exchange_ts_ns: i64,
) -> NormalizedEvent {
    NormalizedEvent {
        venue,
        symbol: SymbolId(0),
        seq: 1,
        timings: EventTimings {
            exchange_ts_ns,
            wire_recv_mono_ns: mono_ns,
            wire_recv_wall_ns: wall_ns,
            parsed_mono_ns: mono_ns,
            deduped_mono_ns: mono_ns,
            winner_conn_id: 0,
        },
        payload: MarketEvent::Trade {
            price: px(price),
            qty: SCALE,
            aggressor_side: side,
            trade_id: mono_ns,
        },
    }
}

#[test]
fn trade_through_rejects_out_of_order_opposite_side_stale_bbo_and_target_trades() {
    let mut cfg = FairValueConfig::for_target(VenueId::GateFutures);
    cfg.lead_lag_horizon_ms = None;
    cfg.max_age_ms = 500;
    cfg.min_fresh_venues = 2;
    let mut fv = FairValueEstimator::new(cfg).unwrap();

    let wall0 = 1_700_000_000_000_000_000_i64;
    let mut t = 5_000 * MS_NS;
    let wall = wall0 + t as i64;

    // Seed Gate (target), Binance, Bybit at 100.10 with exchange_ts_ns = wall - 5ms.
    fv.on_event(&bbo_event_with_exch_ts(
        VenueId::GateFutures,
        100.10,
        1.0,
        t,
        wall,
        wall - 5 * MS_NS as i64,
    ));
    fv.on_event(&bbo_event_with_exch_ts(
        VenueId::BinanceFutures,
        100.10,
        1.0,
        t + MS_NS,
        wall + MS_NS as i64,
        wall + MS_NS as i64 - 5 * MS_NS as i64,
    ));
    fv.on_event(&bbo_event_with_exch_ts(
        VenueId::BybitLinear,
        100.10,
        1.0,
        t + 2 * MS_NS,
        wall + 2 * MS_NS as i64,
        wall + 2 * MS_NS as i64 - 5 * MS_NS as i64,
    ));

    // 1. Batched out-of-order sell trade (e.g. Binance @aggTrade 100ms older in exchange time)
    //    arriving locally AFTER the 100.10 BBO at old price 99.98 (< bid 100.09) must be rejected.
    t += 10 * MS_NS;
    let wall_batched = wall0 + t as i64;
    fv.on_event(&trade_event_with_exch_ts(
        VenueId::BinanceFutures,
        99.98,
        Side::Ask,
        t,
        wall_batched,
        wall_batched - 110 * MS_NS as i64,
    ));
    let est_batched = fv
        .on_event(&trade_event_with_exch_ts(
            VenueId::BybitLinear,
            99.98,
            Side::Ask,
            t + MS_NS,
            wall_batched + MS_NS as i64,
            wall_batched + MS_NS as i64 - 110 * MS_NS as i64,
        ))
        .unwrap();
    let fair_batched = est_batched.fair_mid_e8 as f64 / SCALE as f64;
    assert!(
        (fair_batched - 100.10).abs() < 0.005,
        "out-of-order batched trade older in exchange_ts must not pull fair_mid; got {fair_batched}"
    );

    // 2. Opposite-side trade (Side::Ask printing ABOVE ask, Side::Bid printing BELOW bid) must be ignored.
    t += 10 * MS_NS;
    let wall_opp = wall0 + t as i64;
    fv.on_event(&trade_event_with_exch_ts(
        VenueId::BinanceFutures,
        100.25,
        Side::Ask,
        t,
        wall_opp,
        wall_opp - 2 * MS_NS as i64,
    ));
    let est_opp = fv
        .on_event(&trade_event_with_exch_ts(
            VenueId::BybitLinear,
            100.25,
            Side::Ask,
            t + MS_NS,
            wall_opp + MS_NS as i64,
            wall_opp + MS_NS as i64 - 2 * MS_NS as i64,
        ))
        .unwrap();
    assert!(
        ((est_opp.fair_mid_e8 as f64 / SCALE as f64) - 100.10).abs() < 0.005,
        "opposite-side trade (Ask above ask_px) must not shift fair_mid"
    );

    // 3. Target-venue aggressive trade must NOT override target price (prevents self-fill feedback).
    let mut cfg_tgt = FairValueConfig::for_target(VenueId::GateFutures);
    cfg_tgt.lead_lag_horizon_ms = None;
    cfg_tgt.min_fresh_venues = 2;
    let mut fv_tgt = FairValueEstimator::new(cfg_tgt).unwrap();
    fv_tgt.set_venue_weight(VenueId::GateFutures, 1.0).unwrap();
    fv_tgt.set_venue_weight(VenueId::BinanceFutures, 1.0).unwrap();
    fv_tgt.on_event(&bbo_event(VenueId::GateFutures, 100.00, 1.0, t));
    fv_tgt.on_event(&bbo_event(VenueId::BinanceFutures, 100.00, 1.0, t + MS_NS));
    let est_tgt = fv_tgt
        .on_event(&trade_event(
            VenueId::GateFutures,
            100.20,
            Side::Bid,
            t + 5 * MS_NS,
        ))
        .unwrap();
    assert!(
        ((est_tgt.fair_mid_e8 as f64 / SCALE as f64) - 100.00).abs() < 0.005,
        "target-venue trade must not feed back into fair_mid"
    );

    // 4. Stale BBO (> max_age_ms=500ms) must NOT be revived by a trade print.
    t += 700 * MS_NS;
    let wall_stale = wall0 + t as i64;
    fv.on_event(&bbo_event_with_exch_ts(
        VenueId::GateFutures,
        100.10,
        1.0,
        t,
        wall_stale,
        wall_stale - 5 * MS_NS as i64,
    ));
    fv.on_event(&bbo_event_with_exch_ts(
        VenueId::BybitLinear,
        100.10,
        1.0,
        t + MS_NS,
        wall_stale + MS_NS as i64,
        wall_stale + MS_NS as i64 - 5 * MS_NS as i64,
    ));
    // BinanceFutures BBO is now 700ms old (> max_age_ms=500ms); send a fresh buy trade on Binance.
    let est_stale_revive = fv
        .on_event(&trade_event_with_exch_ts(
            VenueId::BinanceFutures,
            100.25,
            Side::Bid,
            t + 2 * MS_NS,
            wall_stale + 2 * MS_NS as i64,
            wall_stale + 2 * MS_NS as i64 - 2 * MS_NS as i64,
        ))
        .unwrap();
    assert_eq!(
        est_stale_revive.fresh_venue_count, 2,
        "trade on venue with stale BBO (> max_age_ms) must not revive it into consensus"
    );
}

#[test]
fn rls_minority_pair_does_not_double_count_and_single_venue_60bps_spike_is_gated() {
    let mut cfg = FairValueConfig::for_target(VenueId::GateFutures);
    cfg.lead_lag_horizon_ms = Some(200);
    cfg.lead_lag_forgetting = 0.98;
    cfg.min_fresh_venues = 2;
    let mut fv = FairValueEstimator::new(cfg).unwrap();

    let leaders = [
        VenueId::BinanceFutures,
        VenueId::BybitLinear,
        VenueId::OkxSwap,
        VenueId::Hyperliquid,
        VenueId::CoinbaseSpot,
    ];

    let mut base_mid = 100.00_f64;
    let mut t = 1_000 * MS_NS;
    fv.on_event(&bbo_event(VenueId::GateFutures, base_mid, 1.0, t));
    for &l in &leaders {
        fv.on_event(&bbo_event(l, base_mid, 0.5, t));
    }
    t += 500 * MS_NS;

    // Train all 5 leaders rotating who leads first by +/-8 bps, followed by full convergence at t+220ms.
    let mut rng = 0x55aa_1234_9876_fedc_u64;
    for i in 0..80usize {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        let sign = if rng & 1 == 0 { 1.0 } else { -1.0 };
        let jumped = base_mid * (1.0 + sign * 8.0 * 1e-4);

        let first = leaders[i % leaders.len()];
        fv.on_event(&bbo_event(first, jumped, 0.5, t));

        // 220ms later, all venues converge to jumped.
        t += 220 * MS_NS;
        base_mid = jumped;
        fv.on_event(&bbo_event(VenueId::GateFutures, base_mid, 1.0, t));
        for (k, &l) in leaders.iter().enumerate() {
            fv.on_event(&bbo_event(l, base_mid, 0.5, t + ((k + 1) as u64) * MS_NS));
        }
        t += 1_000 * MS_NS;
    }

    // Refresh all venues at base_mid so all 5 leaders have equal fresh weight (stale_weight = 1.0).
    fv.on_event(&bbo_event(VenueId::GateFutures, base_mid, 1.0, t));
    for (k, &l) in leaders.iter().enumerate() {
        fv.on_event(&bbo_event(l, base_mid, 0.5, t + (k as u64) * MS_NS));
    }
    t += 10 * MS_NS;

    // 1. Minority pair (2 of 5 fresh leaders move +10 bps while 3 fresh leaders stay flat):
    //    consensus stays at base_mid, and lead_signal_bps must stay positive without overshooting +10 bps!
    let jump_10 = base_mid * 1.0010;
    fv.on_event(&bbo_event(leaders[0], jump_10, 0.5, t));
    let est_two = fv
        .on_event(&bbo_event(leaders[1], jump_10, 0.5, t + MS_NS))
        .unwrap();
    assert!(
        est_two.lead_signal_bps > 2.0 && est_two.lead_signal_bps <= 10.05,
        "2 minority leaders moving +10 bps must not double-count past +10 bps; got {}",
        est_two.lead_signal_bps
    );

    // 2. Third leader confirms (+10 bps) while 2 leaders still lag: consensus flips to +10 bps,
    //    laggards must NOT produce negative lead_signal_bps.
    let est_three = fv
        .on_event(&bbo_event(leaders[2], jump_10, 0.5, t + 2 * MS_NS))
        .unwrap();
    let fair_three = est_three.fair_mid_e8 as f64 / SCALE as f64;
    assert!(
        est_three.lead_signal_bps.abs() < 0.5
            && ((fair_three - jump_10) / jump_10).abs() * 10_000.0 < 1.5,
        "3/5 majority confirmation with 2 laggards must not cancel out; fair={fair_three}, lead_sig={}",
        est_three.lead_signal_bps
    );

    // Settle all venues cleanly at jump_10.
    t += 1_500 * MS_NS;
    base_mid = jump_10;
    fv.on_event(&bbo_event(VenueId::GateFutures, base_mid, 1.0, t));
    for (k, &l) in leaders.iter().enumerate() {
        fv.on_event(&bbo_event(l, base_mid, 0.5, t + ((k + 1) as u64) * MS_NS));
    }
    t += 100 * MS_NS;

    // 3. Unconfirmed single-leader +60 bps spike (< max_bias_bps=100, > MAX_SINGLE_LEADER_LEAD_BPS=35)
    //    must be gated out of lead_signal_bps even when another leader prints an ordinary +2 bps
    //    tick simultaneously (prevents bypass via unrelated small leader noise).
    fv.on_event(&bbo_event(leaders[1], base_mid * 1.0002, 0.5, t));
    let est_spike60 = fv
        .on_event(&bbo_event(leaders[0], base_mid * 1.0060, 0.5, t + MS_NS))
        .unwrap();
    let fair_spike60 = est_spike60.fair_mid_e8 as f64 / SCALE as f64;
    assert!(
        est_spike60.lead_signal_bps.abs() < 3.0
            && ((fair_spike60 - base_mid) / base_mid).abs() * 10_000.0 < 3.5,
        "unconfirmed +60 bps single-leader spike with +2 bps noise on another leader must still be gated; fair={fair_spike60}, base={base_mid}, lead_sig={}",
        est_spike60.lead_signal_bps
    );
}

#[test]
fn timestamp_less_quotes_never_inherit_trade_stream_wire_lag() {
    let mut cfg = FairValueConfig::for_target(VenueId::GateFutures);
    cfg.lead_lag_horizon_ms = None;
    cfg.max_age_ms = 1_000;
    cfg.min_fresh_venues = 2;
    let mut fv = FairValueEstimator::new(cfg).unwrap();

    let wall0 = 1_700_000_000_000_000_000_i64;
    let mut t = 5_000 * MS_NS;

    // BinanceSpot quotes have exchange_ts_ns == 0 (like real Binance Spot bookTicker),
    // while BinanceSpot trades carry exchange timestamps.
    fv.on_event(&bbo_event(VenueId::BinanceFutures, 100.00, 0.5, t));
    fv.on_event(&bbo_event(VenueId::BinanceSpot, 100.00, 0.5, t + MS_NS));

    // Seed normal trade baseline (+10ms), then send a severely lagging trade (+1,800ms > max_age_ms).
    let w1 = wall0 + (t + 5 * MS_NS) as i64;
    fv.on_event(&trade_event_with_exch_ts(
        VenueId::BinanceSpot,
        100.00,
        Side::Bid,
        t + 5 * MS_NS,
        w1,
        w1 - 10 * MS_NS as i64,
    ));
    t += 50 * MS_NS;
    let w2 = wall0 + t as i64;
    fv.on_event(&trade_event_with_exch_ts(
        VenueId::BinanceSpot,
        100.00,
        Side::Bid,
        t,
        w2,
        w2 - 1_810 * MS_NS as i64,
    ));

    // Refresh timestamp-less BinanceSpot BBO: must NOT inherit the 1.8s trade lag!
    let est = fv
        .on_event(&bbo_event(VenueId::BinanceSpot, 100.00, 0.5, t + MS_NS))
        .expect("BinanceSpot quote must stay fresh despite lagging trade stream");
    let st = fv.venue_state(VenueId::BinanceSpot).unwrap();
    assert_eq!(st.bbo_wire_lag.excess_ns, 0);
    assert_eq!(st.excess_wire_lag_ns, 0);
    assert!(st.trade_wire_lag.excess_ns >= 1_750 * MS_NS);
    assert_eq!(est.fresh_venue_count, 2);
}

#[test]
fn bias_tracker_ignores_leader_breakout_even_when_target_keeps_quoting_old_price() {
    let mut cfg = FairValueConfig::for_target(VenueId::GateFutures);
    cfg.lead_lag_horizon_ms = None;
    cfg.bias_halflife_ms = 2_000.0;
    cfg.min_fresh_venues = 2;
    let mut fv = FairValueEstimator::new(cfg).unwrap();

    let mut t = 1_000 * MS_NS;
    for _ in 0..20 {
        fv.on_event(&bbo_event(VenueId::GateFutures, 100.00, 0.5, t));
        fv.on_event(&bbo_event(VenueId::BinanceFutures, 100.20, 0.5, t + MS_NS));
        t += 50 * MS_NS;
    }
    let bias_before = fv.venue_state(VenueId::BinanceFutures).unwrap().bias_bps;
    assert!((bias_before - 20.0).abs() < 0.25);

    // Binance breaks out +20 bps to 100.40 while Gate keeps refreshing its quote every 20ms at
    // the old price 100.00 (passes the sync skew gate, caught by leader-motion gate!).
    t += 20 * MS_NS;
    fv.on_event(&bbo_event(VenueId::BinanceFutures, 100.40, 0.5, t));
    for _ in 0..8 {
        t += 20 * MS_NS;
        fv.on_event(&bbo_event(VenueId::GateFutures, 100.00, 0.5, t));
        fv.on_event(&bbo_event(VenueId::BinanceFutures, 100.40, 0.5, t + MS_NS));
    }

    let bias_after = fv.venue_state(VenueId::BinanceFutures).unwrap().bias_bps;
    assert!(
        (bias_after - bias_before).abs() < 0.25,
        "leader breakout while target keeps quoting old price must not leak into bias_bps: before={bias_before}, after={bias_after}"
    );
}

#[test]
fn uncertainty_is_scale_invariant_across_long_tail_and_tier1_weights() {
    let mut cfg_t1 = FairValueConfig::for_target(VenueId::BinanceFutures);
    cfg_t1.lead_lag_horizon_ms = None;
    let mut fv_t1 = FairValueEstimator::new(cfg_t1).unwrap();

    let mut cfg_lt = FairValueConfig::for_target(VenueId::GateFutures);
    cfg_lt.lead_lag_horizon_ms = None;
    let mut fv_lt = FairValueEstimator::new(cfg_lt).unwrap();

    let t = 5_000 * MS_NS;
    for v in [
        VenueId::BinanceFutures,
        VenueId::BybitLinear,
        VenueId::OkxSwap,
    ] {
        fv_t1.on_event(&bbo_event(v, 100.00, 1.0, t));
    }
    for v in [VenueId::GateFutures, VenueId::Lighter, VenueId::Paradex] {
        fv_lt.on_event(&bbo_event(v, 100.00, 1.0, t));
    }

    let est_t1 = fv_t1.estimate_at(t).unwrap();
    let est_lt = fv_lt.estimate_at(t).unwrap();
    assert!(
        (est_t1.uncertainty_bps - est_lt.uncertainty_bps).abs() < 0.05,
        "long-tail-only uncertainty ({}) must match Tier-1 uncertainty ({}) for identical books",
        est_lt.uncertainty_bps,
        est_t1.uncertainty_bps
    );
}

#[test]
fn precision_weighting_stays_calm_on_single_move_and_skips_two_venue_runaway() {
    let mut cfg = FairValueConfig::for_target(VenueId::GateFutures);
    cfg.lead_lag_horizon_ms = None;
    cfg.min_fresh_venues = 2;
    let mut fv = FairValueEstimator::new(cfg).unwrap();

    let mut t = 1_000 * MS_NS;
    // 1. 3-venue setup: single 10 bps leader move followed by catch-up must NOT crash slower
    //    venue precision weight.
    for v in [
        VenueId::BinanceFutures,
        VenueId::BybitLinear,
        VenueId::OkxSwap,
    ] {
        fv.on_event(&bbo_event(v, 100.00, 0.5, t));
    }
    t += 50 * MS_NS;
    fv.on_event(&bbo_event(VenueId::BinanceFutures, 100.10, 0.5, t));
    t += 100 * MS_NS;
    fv.on_event(&bbo_event(VenueId::BybitLinear, 100.10, 0.5, t));
    fv.on_event(&bbo_event(VenueId::OkxSwap, 100.10, 0.5, t + MS_NS));
    t += 300 * MS_NS;
    for v in [
        VenueId::BinanceFutures,
        VenueId::BybitLinear,
        VenueId::OkxSwap,
    ] {
        fv.on_event(&bbo_event(v, 100.10, 0.5, t));
    }
    assert!(
        fv.venue_precision_weight(VenueId::BybitLinear) > 0.60,
        "isolated 10 bps move must not crash precision weight; got {}",
        fv.venue_precision_weight(VenueId::BybitLinear)
    );

    // 2. 2-venue setup must NOT update err_var_bps2 (prevents 2-venue self-reinforcing runaway).
    let mut fv2 = FairValueEstimator::new(cfg).unwrap();
    let mut t2 = 1_000 * MS_NS;
    for step in 0..40u64 {
        let p = if step % 2 == 0 { 100.08 } else { 99.92 };
        fv2.on_event(&bbo_event(VenueId::BinanceFutures, 100.00, 0.5, t2));
        fv2.on_event(&bbo_event(VenueId::BybitLinear, p, 0.5, t2 + MS_NS));
        t2 += 100 * MS_NS;
    }
    assert_eq!(
        fv2.venue_state(VenueId::BinanceFutures)
            .unwrap()
            .err_var_bps2,
        0.0
    );
    assert_eq!(
        fv2.venue_state(VenueId::BybitLinear).unwrap().err_var_bps2,
        0.0
    );
}

#[test]
fn early_clock_glitch_cannot_poison_wire_lag_baseline_by_hundreds_of_ms() {
    let mut cfg = FairValueConfig::for_target(VenueId::GateFutures);
    cfg.lead_lag_horizon_ms = None;
    cfg.max_age_ms = 500;
    cfg.min_fresh_venues = 2;
    let mut fv = FairValueEstimator::new(cfg).unwrap();

    let wall0 = 1_700_000_000_000_000_000_i64;
    let mut t = 5_000 * MS_NS;
    let wall = wall0 + t as i64;
    fv.on_event(&bbo_event_with_exch_ts(
        VenueId::BinanceFutures,
        100.00,
        0.5,
        t,
        wall,
        wall - 10 * MS_NS as i64,
    ));
    fv.on_event(&bbo_event_with_exch_ts(
        VenueId::OkxSwap,
        100.00,
        0.5,
        t + MS_NS,
        wall + MS_NS as i64,
        wall + MS_NS as i64 - 10 * MS_NS as i64,
    ));
    let baseline_before = fv.venue_state(VenueId::OkxSwap).unwrap().bbo_wire_lag.baseline_ns;

    // Inject ONE freak early clock glitch (-500ms raw lag) on OKX.
    t += 50 * MS_NS;
    let wall_g = wall0 + t as i64;
    fv.on_event(&bbo_event_with_exch_ts(
        VenueId::OkxSwap,
        100.00,
        0.5,
        t,
        wall_g,
        wall_g + 500 * MS_NS as i64,
    ));

    // Next normal packet (+10ms raw lag) must NOT suffer a 510ms false excess lag (> max_age_ms=500ms).
    t += 50 * MS_NS;
    let wall_ok = wall0 + t as i64;
    fv.on_event(&bbo_event_with_exch_ts(
        VenueId::BinanceFutures,
        100.00,
        0.5,
        t,
        wall_ok,
        wall_ok - 10 * MS_NS as i64,
    ));
    let est = fv
        .on_event(&bbo_event_with_exch_ts(
            VenueId::OkxSwap,
            100.00,
            0.5,
            t + MS_NS,
            wall_ok + MS_NS as i64,
            wall_ok + MS_NS as i64 - 10 * MS_NS as i64,
        ))
        .expect("OKX must remain fresh after a single early clock glitch");
    let st = fv.venue_state(VenueId::OkxSwap).unwrap();
    assert!(
        baseline_before - st.bbo_wire_lag.baseline_ns <= 55 * MS_NS as i64,
        "single early glitch must be capped to <= 50ms baseline shift"
    );
    assert!(
        st.bbo_wire_lag.excess_ns <= 55 * MS_NS,
        "excess wire lag after single glitch must stay <= 50ms, got {}ms",
        st.bbo_wire_lag.excess_ns / MS_NS
    );
    assert_eq!(est.fresh_venue_count, 2);
}

#[test]
fn delayed_bbo_older_than_sweep_trade_preserves_trade_override_without_whipsaw() {
    let mut cfg = FairValueConfig::for_target(VenueId::GateFutures);
    cfg.lead_lag_horizon_ms = None;
    cfg.min_fresh_venues = 2;
    let mut fv = FairValueEstimator::new(cfg).unwrap();

    let wall0 = 1_700_000_000_000_000_000_i64;
    let t0 = 5_000 * MS_NS;
    let w0 = wall0 + t0 as i64;

    // Seed Gate, Binance, Bybit at 100.00 (exchange_ts = w0).
    for (k, v) in [
        VenueId::GateFutures,
        VenueId::BinanceFutures,
        VenueId::BybitLinear,
    ]
    .into_iter()
    .enumerate()
    {
        fv.on_event(&bbo_event_with_exch_ts(
            v,
            100.00,
            1.0,
            t0 + (k as u64) * MS_NS,
            w0 + (k as i64) * MS_NS as i64,
            w0,
        ));
    }

    // Fresh sweep trades arrive on Binance and Bybit at 100.12 with exchange_ts = w0 + 20ms.
    let t_tr = t0 + 25 * MS_NS;
    let w_tr = wall0 + t_tr as i64;
    fv.on_event(&trade_event_with_exch_ts(
        VenueId::BinanceFutures,
        100.12,
        Side::Bid,
        t_tr,
        w_tr,
        w0 + 20 * MS_NS as i64,
    ));
    let est_tr = fv
        .on_event(&trade_event_with_exch_ts(
            VenueId::BybitLinear,
            100.12,
            Side::Bid,
            t_tr + MS_NS,
            w_tr + MS_NS as i64,
            w0 + 20 * MS_NS as i64,
        ))
        .unwrap();
    let fair_tr = est_tr.fair_mid_e8 as f64 / SCALE as f64;
    assert!((fair_tr - 100.12).abs() < 0.015);

    // Now delayed BBOs at the OLD price 100.00 arrive locally LATER, carrying exchange_ts = w0 + 10ms
    // (newer than initial w0 BBO, but OLDER than the w0 + 20ms sweep trades!).
    let t_bbo = t_tr + 5 * MS_NS;
    let w_bbo = wall0 + t_bbo as i64;
    fv.on_event(&bbo_event_with_exch_ts(
        VenueId::BinanceFutures,
        100.00,
        1.0,
        t_bbo,
        w_bbo,
        w0 + 10 * MS_NS as i64,
    ));
    let est_after = fv
        .on_event(&bbo_event_with_exch_ts(
            VenueId::BybitLinear,
            100.00,
            1.0,
            t_bbo + MS_NS,
            w_bbo + MS_NS as i64,
            w0 + 10 * MS_NS as i64,
        ))
        .unwrap();
    let fair_after = est_after.fair_mid_e8 as f64 / SCALE as f64;
    assert!(
        (fair_after - 100.12).abs() < 0.015,
        "delayed BBO older in exchange_ts than sweep trade must not bounce fair_mid back; got {fair_after}"
    );
    assert!(
        fv.venue_state(VenueId::BinanceFutures)
            .unwrap()
            .recent_return_bps
            > 8.0,
        "delayed BBO must not whipsaw recent_return_bps negative"
    );
}

#[test]
fn uncertainty_rises_when_dominant_leader_spread_widens() {
    let mut cfg = FairValueConfig::for_target(VenueId::GateFutures);
    cfg.lead_lag_horizon_ms = None;
    let mut fv = FairValueEstimator::new(cfg).unwrap();
    fv.set_venue_weight(VenueId::GateFutures, 0.15).unwrap();

    let t = 5_000 * MS_NS;
    fv.on_event(&bbo_event(VenueId::GateFutures, 100.00, 1.0, t));
    let est_tight = fv
        .on_event(&bbo_event(VenueId::BinanceFutures, 100.00, 0.5, t + MS_NS))
        .unwrap();

    // Now dominant leader Binance widens spread from 0.5 bps to 4.0 bps while Gate stays at 1.0 bps.
    let est_wide = fv
        .on_event(&bbo_event(
            VenueId::BinanceFutures,
            100.00,
            4.0,
            t + 2 * MS_NS,
        ))
        .unwrap();
    assert!(
        est_wide.uncertainty_bps > est_tight.uncertainty_bps,
        "widening dominant leader spread must increase uncertainty_bps: tight={}, wide={}",
        est_tight.uncertainty_bps,
        est_wide.uncertainty_bps
    );
}

#[test]
fn lone_tier1_leader_moves_consensus_with_long_tail_peers_and_blown_out_tier1() {
    let mut cfg = FairValueConfig::for_target(VenueId::Lighter);
    cfg.lead_lag_horizon_ms = None;
    cfg.min_fresh_venues = 2;
    let mut fv = FairValueEstimator::new(cfg).unwrap();
    fv.set_venue_weight(VenueId::Lighter, 0.15).unwrap();

    let t = 5_000 * MS_NS;
    fv.on_event(&bbo_event(VenueId::Lighter, 100.00, 1.0, t));
    fv.on_event(&bbo_event(VenueId::GateFutures, 100.00, 1.0, t + MS_NS));
    fv.on_event(&bbo_event(VenueId::BinanceFutures, 100.00, 1.0, t + 2 * MS_NS));

    // Lone Tier-1 leader (BinanceFutures) moves +10 bps while target Lighter + GateFutures lag.
    // The 1-venue Byzantine cap must NOT cap the lone Tier-1 below the long-tail venues.
    let est = fv
        .on_event(&bbo_event(
            VenueId::BinanceFutures,
            100.10,
            1.0,
            t + 20 * MS_NS,
        ))
        .unwrap();
    let fair = est.fair_mid_e8 as f64 / SCALE as f64;
    assert!(
        (fair - 100.10).abs() < 0.015,
        "lone Tier-1 leader moving +10 bps must move consensus to ~100.10, got {fair}"
    );

    // Even if a second Tier-1 venue (Bybit) is present with a blown-out 50 bps spread (precision
    // at floor 0.05), it must not gang up with long-tail venues to block healthy BinanceFutures.
    fv.on_event(&bbo_event(VenueId::BybitLinear, 100.00, 50.0, t + 21 * MS_NS));
    let est_blown = fv
        .on_event(&bbo_event(
            VenueId::BinanceFutures,
            100.15,
            1.0,
            t + 25 * MS_NS,
        ))
        .unwrap();
    let fair_blown = est_blown.fair_mid_e8 as f64 / SCALE as f64;
    assert!(
        (fair_blown - 100.15).abs() < 0.02,
        "blown-out wide-spread Tier-1 must not block sole healthy Tier-1 leader; got {fair_blown}"
    );
}

#[test]
fn long_tail_only_symbol_auto_registers_rls_leaders() {
    let mut cfg = FairValueConfig::for_target(VenueId::MexcFutures);
    cfg.lead_lag_horizon_ms = Some(200);
    cfg.min_fresh_venues = 2;
    let mut fv = FairValueEstimator::new(cfg).unwrap();

    let t = 5_000 * MS_NS;
    fv.on_event(&bbo_event(VenueId::MexcFutures, 100.00, 1.0, t));
    fv.on_event(&bbo_event(VenueId::GateFutures, 100.00, 1.0, t + MS_NS));
    fv.on_event(&bbo_event(VenueId::BitgetFutures, 100.00, 1.0, t + 2 * MS_NS));

    assert!(fv.leader_slot(VenueId::MexcFutures).is_none());
    assert!(
        fv.leader_slot(VenueId::GateFutures).is_some(),
        "long-tail-only symbol must auto-register GateFutures as an RLS leader"
    );
    assert!(
        fv.leader_slot(VenueId::BitgetFutures).is_some(),
        "long-tail-only symbol must auto-register BitgetFutures as an RLS leader"
    );
}

#[test]
fn same_millisecond_delayed_bbo_does_not_whipsaw_sweep_trade_return() {
    let mut cfg = FairValueConfig::for_target(VenueId::GateFutures);
    cfg.lead_lag_horizon_ms = None;
    cfg.min_fresh_venues = 2;
    let mut fv = FairValueEstimator::new(cfg).unwrap();

    let wall0 = 1_700_000_000_000_000_000_i64;
    let t0 = 5_000 * MS_NS;
    let w0 = wall0 + t0 as i64;
    for (k, v) in [
        VenueId::GateFutures,
        VenueId::BinanceFutures,
        VenueId::BybitLinear,
    ]
    .into_iter()
    .enumerate()
    {
        fv.on_event(&bbo_event_with_exch_ts(
            v,
            100.00,
            1.0,
            t0 + (k as u64) * MS_NS,
            w0 + (k as i64) * MS_NS as i64,
            w0,
        ));
    }

    // Sweep trade at 100.12 stamped at exchange_ts = w0 + 20ms, followed locally 2ms later by
    // pre-sweep BBO at 100.00 stamped in the EXACT SAME millisecond (exchange_ts = w0 + 20ms).
    let same_exch_ts = w0 + 20 * MS_NS as i64;
    let t_tr = t0 + 22 * MS_NS;
    let w_tr = wall0 + t_tr as i64;
    fv.on_event(&trade_event_with_exch_ts(
        VenueId::BinanceFutures,
        100.12,
        Side::Bid,
        t_tr,
        w_tr,
        same_exch_ts,
    ));
    fv.on_event(&bbo_event_with_exch_ts(
        VenueId::BinanceFutures,
        100.00,
        1.0,
        t_tr + 2 * MS_NS,
        w_tr + 2 * MS_NS as i64,
        same_exch_ts,
    ));

    let st = fv.venue_state(VenueId::BinanceFutures).unwrap();
    assert!(
        st.recent_return_bps > 8.0,
        "same-ms delayed BBO must not whipsaw recent_return_bps backward; got {}",
        st.recent_return_bps
    );
}

#[test]
fn sustained_congestion_for_ninety_seconds_is_not_absorbed_into_wire_lag_baseline() {
    let mut cfg = FairValueConfig::for_target(VenueId::GateFutures);
    cfg.lead_lag_horizon_ms = None;
    cfg.min_fresh_venues = 2;
    let mut fv = FairValueEstimator::new(cfg).unwrap();

    let wall0 = 1_700_000_000_000_000_000_i64;
    let mut t = 5_000 * MS_NS;
    let w0 = wall0 + t as i64;
    fv.on_event(&bbo_event_with_exch_ts(
        VenueId::BinanceFutures,
        100.00,
        0.5,
        t,
        w0,
        w0 - 10 * MS_NS as i64,
    ));
    fv.on_event(&bbo_event_with_exch_ts(
        VenueId::OkxSwap,
        100.00,
        0.5,
        t + MS_NS,
        w0 + MS_NS as i64,
        w0 + MS_NS as i64 - 10 * MS_NS as i64,
    ));

    // Sustain 300ms excess lag on OKX for 90 full seconds (1 update/sec).
    for _ in 0..90 {
        t += 1_000 * MS_NS;
        let wall = wall0 + t as i64;
        fv.on_event(&bbo_event_with_exch_ts(
            VenueId::OkxSwap,
            100.00,
            0.5,
            t,
            wall,
            wall - 310 * MS_NS as i64,
        ));
    }

    let excess_ms = fv.venue_state(VenueId::OkxSwap).unwrap().bbo_wire_lag.excess_ns / MS_NS;
    assert!(
        excess_ms >= 250,
        "90s of sustained 300ms congestion must stay flagged (>= 250ms excess), got {excess_ms}ms"
    );
}

#[test]
fn spike_gate_confirmation_is_independent_of_leader_registration_order() {
    let run = |first: VenueId, second: VenueId| -> f64 {
        let mut cfg = FairValueConfig::for_target(VenueId::GateFutures);
        cfg.lead_lag_horizon_ms = Some(200);
        cfg.min_fresh_venues = 2;
        let mut fv = FairValueEstimator::new(cfg).unwrap();
        let leaders = [
            first,
            second,
            VenueId::OkxSwap,
            VenueId::CoinbaseSpot,
            VenueId::Deribit,
        ];

        let mut t = 1_000 * MS_NS;
        let mut base = 100.00;
        fv.on_event(&bbo_event(VenueId::GateFutures, base, 1.0, t));
        for (i, &l) in leaders.iter().enumerate() {
            fv.on_event(&bbo_event(l, base, 0.5, t + (i as u64) * MS_NS));
        }
        t += 400 * MS_NS;

        // Train non-zero positive betas symmetrically for `first` and `second`.
        let mut rng = 0x1234_5678_9abc_def0_u64;
        for step in 0..30usize {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            let sign = if rng & 1 == 0 { 1.0 } else { -1.0 };
            let next = base * (1.0 + sign * 8.0 * 1e-4);
            let lead_pair = if step % 2 == 0 { first } else { second };
            fv.on_event(&bbo_event(lead_pair, next, 0.5, t));
            t += 210 * MS_NS;
            for (k, &l) in leaders.iter().enumerate() {
                fv.on_event(&bbo_event(l, next, 0.5, t + (k as u64) * MS_NS));
            }
            fv.on_event(&bbo_event(VenueId::GateFutures, next, 1.0, t + 10 * MS_NS));
            base = next;
            t += 1_000 * MS_NS;
        }

        // Now leader `first` spikes +40 bps (x≈40) while `second` moves +36 bps with recent
        // return only +8 bps (x≈8 < 25% of 40 = 10, while 40 >= 25% of 36 = 9).
        // Regardless of slot order, `second` must see `first`'s unmodified raw_x=40 and survive.
        let p_first = base * 1.0040;
        let p_mid = base * 1.0028;
        let p_second = base * 1.0036;
        // Build `second`'s old level slowly so its recent return is ~+8 bps while dev is ~+36 bps.
        fv.on_event(&bbo_event(second, p_mid, 0.5, t));
        t += 1_500 * MS_NS;
        for &l in &[VenueId::OkxSwap, VenueId::CoinbaseSpot, VenueId::Deribit] {
            fv.on_event(&bbo_event(l, base, 0.5, t));
        }
        fv.on_event(&bbo_event(VenueId::GateFutures, base, 1.0, t));
        fv.on_event(&bbo_event(first, p_first, 0.5, t + MS_NS));
        let est = fv
            .on_event(&bbo_event(second, p_second, 0.5, t + 2 * MS_NS))
            .unwrap();
        est.lead_signal_bps
    };

    let sig_ab = run(VenueId::BinanceFutures, VenueId::BybitLinear);
    let sig_ba = run(VenueId::BybitLinear, VenueId::BinanceFutures);
    assert!(
        (sig_ab - sig_ba).abs() < 1e-6,
        "spike gate must be independent of leader registration order: ab={sig_ab}, ba={sig_ba}"
    );
}

#[test]
fn trade_before_first_bbo_is_not_stored_unchecked() {
    let mut cfg = FairValueConfig::for_target(VenueId::GateFutures);
    cfg.lead_lag_horizon_ms = None;
    cfg.min_fresh_venues = 2;
    let mut fv = FairValueEstimator::new(cfg).unwrap();

    let t = 5_000 * MS_NS;
    // Initialize BinanceFutures entry via an empty BookDelta (no valid BBO yet), then send a
    // fat-finger trade at 500.00 before any valid BBO arrives.
    let mut delta = bbo_event(VenueId::BinanceFutures, 100.00, 1.0, t);
    delta.payload = mm_core::MarketEvent::BookDelta {
        side: Side::Bid,
        price: px(100.00),
        qty: SCALE,
        is_last_in_batch: true,
    };
    fv.on_event(&delta);
    fv.on_event(&trade_event(VenueId::BinanceFutures, 500.00, Side::Bid, t + MS_NS));

    assert_eq!(
        fv.venue_state(VenueId::BinanceFutures)
            .unwrap()
            .last_trade_px_e8,
        None,
        "trade arriving before first valid BBO must not be stored unchecked"
    );
}

#[test]
fn market_wide_volatility_shocks_do_not_collapse_precision_weights() {
    let mut cfg = FairValueConfig::for_target(VenueId::GateFutures);
    cfg.lead_lag_horizon_ms = None;
    cfg.min_fresh_venues = 2;
    let mut fv = FairValueEstimator::new(cfg).unwrap();

    let mut t = 1_000 * MS_NS;
    let mut mid = 100.00_f64;

    // Seed 3 tight Tier-1 venues + 1 wide-spread Tier-1 venue so we also verify spread
    // discrimination survives sustained market-wide volatility.
    fv.on_event(&bbo_event(VenueId::BinanceFutures, mid, 0.5, t));
    fv.on_event(&bbo_event(VenueId::BybitLinear, mid, 0.5, t + MS_NS));
    fv.on_event(&bbo_event(VenueId::OkxSwap, mid, 0.5, t + 2 * MS_NS));
    fv.on_event(&bbo_event(VenueId::Hyperliquid, mid, 10.0, t + 3 * MS_NS));

    // Emit 40 unpredictable market-wide +/-10 bps shocks (every 200ms, interspersed with
    // intermediate pre-shock calm ticks at +100ms so matured horizon samples experience full
    // +/-10 bps consensus returns while all venues move synchronously).
    let mut rng = 0xfeed_face_cafe_beef_u64;
    for _ in 0..40usize {
        t += 100 * MS_NS;
        fv.on_event(&bbo_event(VenueId::BinanceFutures, mid, 0.5, t));
        fv.on_event(&bbo_event(VenueId::BybitLinear, mid, 0.5, t + MS_NS));
        fv.on_event(&bbo_event(VenueId::OkxSwap, mid, 0.5, t + 2 * MS_NS));
        fv.on_event(&bbo_event(VenueId::Hyperliquid, mid, 10.0, t + 3 * MS_NS));

        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        let sign = if rng & 1 == 0 { 1.0 } else { -1.0 };
        mid *= 1.0 + sign * 10.0 * 1e-4;

        t += 100 * MS_NS;
        fv.on_event(&bbo_event(VenueId::BinanceFutures, mid, 0.5, t));
        fv.on_event(&bbo_event(VenueId::BybitLinear, mid, 0.5, t + MS_NS));
        fv.on_event(&bbo_event(VenueId::OkxSwap, mid, 0.5, t + 2 * MS_NS));
        fv.on_event(&bbo_event(VenueId::Hyperliquid, mid, 10.0, t + 3 * MS_NS));
    }

    for v in [
        VenueId::BinanceFutures,
        VenueId::BybitLinear,
        VenueId::OkxSwap,
    ] {
        let prec = fv.venue_precision_weight(v);
        let st = fv.venue_state(v).unwrap();
        assert!(
            prec > 0.80,
            "synchronous market-wide +/-10 bps shocks must not collapse precision for {v}: prec={prec}, err_var={}, move_lag_var={}",
            st.err_var_bps2,
            st.move_lag_var_bps2
        );
    }

    // Spread discrimination must stay intact instead of crushing all venues together to 0.05.
    let w_tight = fv.venue_precision_weight(VenueId::BinanceFutures);
    let w_wide = fv.venue_precision_weight(VenueId::Hyperliquid);
    assert!(
        w_wide < 0.25 * w_tight,
        "wide-spread venue ({w_wide}) must remain sharply discriminated vs tight venue ({w_tight}) under market-wide volatility"
    );
}

#[test]
fn geographically_lagged_tier1_venue_is_downweighted_across_calm_pauses_region_agnostically() {
    let run_vantage = |fast_a: VenueId, fast_b: VenueId, lagged: VenueId| {
        let mut cfg = FairValueConfig::for_target(VenueId::GateFutures);
        cfg.lead_lag_horizon_ms = None;
        cfg.min_fresh_venues = 2;
        let mut fv = FairValueEstimator::new(cfg).unwrap();

        let mut t = 1_000 * MS_NS;
        let mut mid = 100.00_f64;

        // Initial aligned quotes (note: bbo_event sets exchange_ts_ns == 0 — zero reliance on
        // raw exchange timestamps or hardcoded venue regions).
        fv.on_event(&bbo_event(fast_a, mid, 0.5, t));
        fv.on_event(&bbo_event(fast_b, mid, 0.5, t + MS_NS));
        fv.on_event(&bbo_event(lagged, mid, 0.5, t + 2 * MS_NS));

        // 15 price-discovery moves (+/-10 bps) where `fast_a` & `fast_b` move immediately and
        // `lagged` trails by 300ms, separated by 2s calm intervals.
        let mut rng = 0x1357_9bdf_2468_ace0_u64;
        for _ in 0..15usize {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            let sign = if rng & 1 == 0 { 1.0 } else { -1.0 };
            let next_mid = mid * (1.0 + sign * 10.0 * 1e-4);

            // Fast leaders move immediately; lagged venue stays at old `mid` for 300ms.
            t += 100 * MS_NS;
            for sub in 0..6u64 {
                let ts = t + sub * 50 * MS_NS;
                fv.on_event(&bbo_event(fast_a, next_mid, 0.5, ts));
                fv.on_event(&bbo_event(fast_b, next_mid, 0.5, ts + MS_NS));
            }

            // 300ms after the move, `lagged` finally catches up to `next_mid`.
            t += 300 * MS_NS;
            mid = next_mid;
            fv.on_event(&bbo_event(fast_a, mid, 0.5, t));
            fv.on_event(&bbo_event(fast_b, mid, 0.5, t + MS_NS));
            fv.on_event(&bbo_event(lagged, mid, 0.5, t + 2 * MS_NS));

            // 2 seconds of calm ticks between moves.
            for _ in 0..10 {
                t += 200 * MS_NS;
                fv.on_event(&bbo_event(fast_a, mid, 0.5, t));
                fv.on_event(&bbo_event(fast_b, mid, 0.5, t + MS_NS));
                fv.on_event(&bbo_event(lagged, mid, 0.5, t + 2 * MS_NS));
            }
        }

        let w_fast_a = fv.venue_precision_weight(fast_a);
        let w_fast_b = fv.venue_precision_weight(fast_b);
        let w_lagged = fv.venue_precision_weight(lagged);
        let fast_min = w_fast_a.min(w_fast_b);
        assert!(
            fast_min > 0.80,
            "fast leaders ({fast_a}={w_fast_a}, {fast_b}={w_fast_b}) must stay high-precision"
        );
        assert!(
            w_lagged < 0.30 * fast_min,
            "300ms-lagged Tier-1 venue {lagged} ({w_lagged}) must be downweighted below 0.30 * fast ({fast_min})"
        );

        // Now run a 15-second calm pause (all 3 venues agree on every tick): calm ticks must NOT
        // rapidly wash out the geographically lagged venue's penalty.
        for _ in 0..60 {
            t += 250 * MS_NS;
            fv.on_event(&bbo_event(fast_a, mid, 0.5, t));
            fv.on_event(&bbo_event(fast_b, mid, 0.5, t + MS_NS));
            fv.on_event(&bbo_event(lagged, mid, 0.5, t + 2 * MS_NS));
        }

        let w_fast_after = fv.venue_precision_weight(fast_a).min(fv.venue_precision_weight(fast_b));
        let w_lagged_after = fv.venue_precision_weight(lagged);
        assert!(
            w_lagged_after < 0.30 * w_fast_after,
            "300ms-lagged venue {lagged} ({w_lagged_after}) must remain < 0.30 * fast ({w_fast_after}) across a 15s calm pause"
        );
    };

    // Tokyo vantage: Asia leaders fast, Hyperliquid 300ms lagged.
    run_vantage(
        VenueId::BinanceFutures,
        VenueId::BybitLinear,
        VenueId::Hyperliquid,
    );
    // US/EU vantage: Coinbase & Deribit fast, BinanceFutures 300ms lagged (proves zero hardcoding).
    run_vantage(
        VenueId::CoinbaseSpot,
        VenueId::Deribit,
        VenueId::BinanceFutures,
    );
}

#[test]
fn noisy_venue_bouncing_in_calm_market_remains_heavily_downweighted() {
    let mut cfg = FairValueConfig::for_target(VenueId::GateFutures);
    cfg.lead_lag_horizon_ms = None;
    cfg.min_fresh_venues = 2;
    let mut fv = FairValueEstimator::new(cfg).unwrap();

    let mut t = 1_000 * MS_NS;
    for step in 0..60u64 {
        let noisy_mid = if step % 2 == 0 { 100.12 } else { 99.88 };
        fv.on_event(&bbo_event(VenueId::BinanceFutures, 100.00, 0.5, t));
        fv.on_event(&bbo_event(VenueId::BybitLinear, 100.00, 0.5, t + MS_NS));
        fv.on_event(&bbo_event(
            VenueId::CoinbaseSpot,
            noisy_mid,
            0.5,
            t + 2 * MS_NS,
        ));
        t += 100 * MS_NS;
    }

    let w_binance = fv.venue_precision_weight(VenueId::BinanceFutures);
    let w_bybit = fv.venue_precision_weight(VenueId::BybitLinear);
    let w_noisy = fv.venue_precision_weight(VenueId::CoinbaseSpot);

    assert!(
        w_binance > 0.85 && w_bybit > 0.85,
        "clean venues must retain high precision: binance={w_binance}, bybit={w_bybit}"
    );
    assert!(
        w_noisy < 0.20 * w_binance,
        "chronically noisy venue bouncing +/-12 bps in calm market ({w_noisy}) must be heavily downweighted vs clean ({w_binance})"
    );
    assert!(
        fv.venue_state(VenueId::CoinbaseSpot).unwrap().err_var_bps2 > 25.0,
        "noisy venue must accumulate substantial excess err_var_bps2"
    );
}

#[test]
fn noisy_long_tail_venue_cannot_collapse_tier1_on_shocks_or_erase_lag_penalty_in_calm() {
    let mut cfg = FairValueConfig::for_target(VenueId::GateFutures);
    cfg.lead_lag_horizon_ms = None;
    cfg.min_fresh_venues = 3;
    let mut fv = FairValueEstimator::new(cfg).unwrap();

    let mut t = 1_000 * MS_NS;
    let mut mid = 100.00_f64;

    // Part A: 30 synchronous +/-10 bps market-wide shocks across 3 tight Tier-1 venues while a
    // noisy long-tail venue (Paradex) coincidentally sits +9 bps ahead of the upcoming move.
    // Anchoring baseline_abs_e to Tier-1 venues must protect Tier-1 precision weights (> 0.80).
    for step in 0..30u64 {
        let dir = if step % 2 == 0 { 1.0 } else { -1.0 };
        let next_mid = mid * (1.0 + dir * 10.0 * 1e-4);
        let paradex_lucky = mid * (1.0 + dir * 9.0 * 1e-4);
        fv.on_event(&bbo_event(VenueId::BinanceFutures, mid, 0.5, t));
        fv.on_event(&bbo_event(VenueId::BybitLinear, mid, 0.5, t + MS_NS));
        fv.on_event(&bbo_event(VenueId::OkxSwap, mid, 0.5, t + 2 * MS_NS));
        fv.on_event(&bbo_event(VenueId::Paradex, paradex_lucky, 3.0, t + 3 * MS_NS));

        t += 300 * MS_NS;
        mid = next_mid;
        fv.on_event(&bbo_event(VenueId::BinanceFutures, mid, 0.5, t));
        fv.on_event(&bbo_event(VenueId::BybitLinear, mid, 0.5, t + MS_NS));
        fv.on_event(&bbo_event(VenueId::OkxSwap, mid, 0.5, t + 2 * MS_NS));
        fv.on_event(&bbo_event(VenueId::Paradex, mid, 3.0, t + 3 * MS_NS));
        t += 200 * MS_NS;
    }
    for v in [
        VenueId::BinanceFutures,
        VenueId::BybitLinear,
        VenueId::OkxSwap,
    ] {
        let w = fv.venue_precision_weight(v);
        assert!(
            w > 0.80,
            "noisy long-tail venue must not collapse Tier-1 {v} precision on shocks; got {w}"
        );
    }

    // Part B: Now introduce a geographically lagged Tier-1 venue (Hyperliquid, always 300ms late)
    // across 15 moves, then hold a 15-second calm pause during which noisy Paradex keeps bouncing
    // +/-12 bps every 100ms. Per-venue discriminating check must preserve Hyperliquid's penalty!
    let mut fv2 = FairValueEstimator::new(cfg).unwrap();
    let mut t2 = 1_000 * MS_NS;
    let mut m2 = 100.00_f64;
    for step in 0..15u64 {
        let dir = if step % 2 == 0 { 1.0 } else { -1.0 };
        let next = m2 * (1.0 + dir * 10.0 * 1e-4);
        fv2.on_event(&bbo_event(VenueId::BinanceFutures, next, 0.5, t2));
        fv2.on_event(&bbo_event(VenueId::BybitLinear, next, 0.5, t2 + MS_NS));
        fv2.on_event(&bbo_event(VenueId::Hyperliquid, m2, 0.5, t2 + 2 * MS_NS));
        fv2.on_event(&bbo_event(VenueId::Paradex, m2, 2.0, t2 + 3 * MS_NS));
        t2 += 300 * MS_NS;
        fv2.on_event(&bbo_event(VenueId::BinanceFutures, next, 0.5, t2));
        fv2.on_event(&bbo_event(VenueId::BybitLinear, next, 0.5, t2 + MS_NS));
        fv2.on_event(&bbo_event(VenueId::Hyperliquid, next, 0.5, t2 + 2 * MS_NS));
        fv2.on_event(&bbo_event(VenueId::Paradex, next, 2.0, t2 + 3 * MS_NS));
        m2 = next;
        t2 += 500 * MS_NS;
    }

    // 15-second calm pause where Binance/Bybit/Hyperliquid sit flat at m2 while Paradex bounces +/-12 bps.
    for tick in 0..150u64 {
        t2 += 100 * MS_NS;
        let bounce = if tick % 2 == 0 {
            m2 * 1.0012
        } else {
            m2 * 0.9988
        };
        fv2.on_event(&bbo_event(VenueId::BinanceFutures, m2, 0.5, t2));
        fv2.on_event(&bbo_event(VenueId::BybitLinear, m2, 0.5, t2 + MS_NS));
        fv2.on_event(&bbo_event(VenueId::Hyperliquid, m2, 0.5, t2 + 2 * MS_NS));
        fv2.on_event(&bbo_event(VenueId::Paradex, bounce, 2.0, t2 + 3 * MS_NS));
    }

    let w_fast = fv2.venue_precision_weight(VenueId::BinanceFutures);
    let w_lagged = fv2.venue_precision_weight(VenueId::Hyperliquid);
    assert!(
        w_lagged < 0.35 * w_fast,
        "noisy Paradex bouncing during calm pause must not erase lagged Hyperliquid's penalty: lagged={w_lagged}, fast={w_fast}"
    );
}

#[test]
fn crossed_book_snapshot_clears_prior_quote_and_blocks_subsequent_unseeded_deltas() {
    let mut cfg = FairValueConfig::for_target(VenueId::Lighter);
    cfg.min_fresh_venues = 2;
    cfg.lead_lag_horizon_ms = None;
    let mut fv = FairValueEstimator::new(cfg).unwrap();

    let t0 = 5_000 * MS_NS;
    // Seed GateFutures and Lighter with valid BookSnapshots -> 2 fresh venues, estimate exists.
    fv.on_event(&NormalizedEvent {
        venue: VenueId::GateFutures,
        symbol: SymbolId(0),
        seq: 1,
        timings: EventTimings::from_wire(t0, t0 as i64, 0),
        payload: MarketEvent::BookSnapshot {
            bids: vec![BookLevel::new(px(99.99), SCALE)],
            asks: vec![BookLevel::new(px(100.01), SCALE)],
        },
    });
    let est_seeded = fv
        .on_event(&NormalizedEvent {
            venue: VenueId::Lighter,
            symbol: SymbolId(0),
            seq: 1,
            timings: EventTimings::from_wire(t0 + MS_NS, (t0 + MS_NS) as i64, 0),
            payload: MarketEvent::BookSnapshot {
                bids: vec![BookLevel::new(px(99.99), SCALE)],
                asks: vec![BookLevel::new(px(100.01), SCALE)],
            },
        })
        .expect("two seeded venues produce consensus");
    assert_eq!(est_seeded.fresh_venue_count, 2);

    // Send a crossed BookSnapshot on Lighter -> must clear Lighter's prior quote & hot_quote
    // (dropping fresh_venue_count below min_fresh_venues = 2 -> None) and count rejected_events.
    let rej_before = fv.rejected_events();
    let est_after_crossed = fv.on_event(&NormalizedEvent {
        venue: VenueId::Lighter,
        symbol: SymbolId(0),
        seq: 2,
        timings: EventTimings::from_wire(t0 + 10 * MS_NS, (t0 + 10 * MS_NS) as i64, 0),
        payload: MarketEvent::BookSnapshot {
            bids: vec![BookLevel::new(px(101.00), SCALE)],
            asks: vec![BookLevel::new(px(100.00), SCALE)],
        },
    });
    assert_eq!(fv.rejected_events(), rej_before + 1);
    assert!(
        est_after_crossed.is_none(),
        "crossed BookSnapshot must clear prior quote so Lighter drops out of consensus"
    );
    let lighter_st = fv.venue_state(VenueId::Lighter).unwrap();
    assert_eq!(lighter_st.mid_px_e8, 0);
    assert!(lighter_st.book_invalidated);

    // Subsequent BookDeltas on the now-unseeded Lighter book MUST be rejected without publishing
    // a phantom BBO.
    let rej_before_delta = fv.rejected_events();
    let est_after_delta_1 = fv.on_event(&NormalizedEvent {
        venue: VenueId::Lighter,
        symbol: SymbolId(0),
        seq: 3,
        timings: EventTimings::from_wire(t0 + 20 * MS_NS, (t0 + 20 * MS_NS) as i64, 0),
        payload: MarketEvent::BookDelta {
            side: Side::Bid,
            price: px(99.98),
            qty: SCALE,
            is_last_in_batch: false,
        },
    });
    let est_after_delta_2 = fv.on_event(&NormalizedEvent {
        venue: VenueId::Lighter,
        symbol: SymbolId(0),
        seq: 4,
        timings: EventTimings::from_wire(t0 + 21 * MS_NS, (t0 + 21 * MS_NS) as i64, 0),
        payload: MarketEvent::BookDelta {
            side: Side::Ask,
            price: px(100.02),
            qty: SCALE,
            is_last_in_batch: true,
        },
    });
    assert_eq!(fv.rejected_events(), rej_before_delta + 2);
    assert!(est_after_delta_1.is_none());
    assert!(est_after_delta_2.is_none());
    assert_eq!(fv.venue_state(VenueId::Lighter).unwrap().mid_px_e8, 0);

    // A fresh valid BookSnapshot re-seeds Lighter cleanly.
    let est_reseeded = fv
        .on_event(&NormalizedEvent {
            venue: VenueId::Lighter,
            symbol: SymbolId(0),
            seq: 5,
            timings: EventTimings::from_wire(t0 + 30 * MS_NS, (t0 + 30 * MS_NS) as i64, 0),
            payload: MarketEvent::BookSnapshot {
                bids: vec![BookLevel::new(px(99.99), SCALE)],
                asks: vec![BookLevel::new(px(100.01), SCALE)],
            },
        })
        .expect("re-seeded BookSnapshot restores consensus");
    assert_eq!(est_reseeded.fresh_venue_count, 2);
}
