use mm_core::{
    ClientOrderId, EventTimings, Fill, MarketEvent, NormalizedEvent, Price, Qty, SCALE, Side,
    SymbolId, VenueId,
};
use mm_metrics::{
    DEFAULT_MARKOUT_HORIZONS_MS, EquityPoint, LeadLagAnalyzer, LeadLagConfig, LeadLagMatrix,
    LeadershipRole, MarkoutConfig, MarkoutEngine, MarkoutReport, PromotionVerdict,
    StageProfileReport, StageProfiler, StressConfig, StressGate, TradeRecord, WalkForwardConfig,
    WalkForwardEvaluator, WalkForwardReport, compute_markout_decomposition, trades_from_fills,
};

const NS_PER_US: u64 = 1_000;
const NS_PER_MS: i64 = 1_000_000;
const NS_PER_SEC: i64 = 1_000_000_000;

fn px(v: f64) -> Price {
    Price::from_f64_checked(v).expect("valid test price")
}

fn qty(v: f64) -> Qty {
    Qty::from_f64_checked(v).expect("valid test qty")
}

fn bbo_event(
    venue: VenueId,
    symbol: SymbolId,
    seq: u64,
    timings: EventTimings,
    bid: Price,
    ask: Price,
) -> NormalizedEvent {
    NormalizedEvent {
        venue,
        symbol,
        seq,
        timings,
        payload: MarketEvent::Bbo {
            bid_px: bid.raw(),
            bid_qty: SCALE,
            ask_px: ask.raw(),
            ask_qty: SCALE,
        },
    }
}

fn make_fill(
    id: u64,
    market: (VenueId, SymbolId),
    side: Side,
    price: Price,
    q: Qty,
    fee_e8: i64,
    fill_wall_ns: i64,
) -> Fill {
    Fill {
        client_order_id: ClientOrderId(id),
        exchange_order_id: None,
        venue: market.0,
        symbol: market.1,
        side,
        price,
        qty: q,
        fee_e8,
        is_maker: fee_e8 <= 0,
        fill_wall_ns,
    }
}

// ============================================================================
// 1. Stage-by-Stage Latency & Clock-Skew Profiler
// ============================================================================

#[test]
fn stage_profiler_tracks_exact_quantiles_clock_skew_conn_winners_and_stalls() {
    let sym = SymbolId(0);
    let mut profiler = StageProfiler::with_stall_threshold_ms(5_000);

    let base_wall_ns: i64 = 1_700_000_000 * NS_PER_SEC;
    let mut mono_cursor_ns: u64 = 10 * (NS_PER_SEC as u64);

    // 100 events for BinanceFutures:
    // - wire_to_parse = 1..=100 us
    // - parse_to_dedup = 2..=200 us (step 2us)
    // - total_internal = 3..=300 us (step 3us)
    // - 70 positive exchange->wire transit (+11ms..+80ms)
    // - 30 negative clock skew (-1ms..-30ms, exchange clock ahead of local wall clock)
    // - conn 0 wins 75 events, conn 1 wins 25 events
    // - inter-arrival gap is 100ms except event #50 has a 12_000ms feed stall
    let mut wall_cursor_ns = base_wall_ns;
    for i in 1..=100u64 {
        if i > 1 {
            let gap_ms = if i == 50 { 12_000 } else { 100 };
            mono_cursor_ns += gap_ms * (NS_PER_MS as u64);
            wall_cursor_ns += (gap_ms as i64) * NS_PER_MS;
        }

        let parse_ns = i * NS_PER_US;
        let dedup_ns = (2 * i) * NS_PER_US;
        let exch_delta_ms: i64 = if i <= 70 {
            10 + i as i64 // +11ms .. +80ms
        } else {
            -((i - 70) as i64) // -1ms .. -30ms
        };
        let exchange_ts_ns = wall_cursor_ns - exch_delta_ms * NS_PER_MS;
        let conn_id = if i <= 75 { 0 } else { 1 };

        let timings = EventTimings {
            exchange_ts_ns,
            wire_recv_mono_ns: mono_cursor_ns,
            wire_recv_wall_ns: wall_cursor_ns,
            parsed_mono_ns: mono_cursor_ns + parse_ns,
            deduped_mono_ns: mono_cursor_ns + parse_ns + dedup_ns,
            winner_conn_id: conn_id,
        };
        let ev = bbo_event(
            VenueId::BinanceFutures,
            sym,
            i,
            timings,
            px(100.0),
            px(100.1),
        );
        profiler.record_event(&ev);
    }

    let report = profiler.report();
    assert_eq!(report.total_events, 100);
    let bf = report
        .venue(VenueId::BinanceFutures)
        .expect("binance-futures report present");

    assert_eq!(bf.event_count, 100);
    assert_eq!(bf.monotonic_anomalies, 0);

    // Exact p50/p99 within HdrHistogram 3-sigfig resolution (0.1% relative error).
    assert_eq!(bf.wire_to_parse.count, 100);
    assert!((bf.wire_to_parse.p50_us - 50.0).abs() <= 0.5, "got {}", bf.wire_to_parse.p50_us);
    assert!((bf.wire_to_parse.p99_us - 99.0).abs() <= 0.5, "got {}", bf.wire_to_parse.p99_us);

    assert_eq!(bf.parse_to_dedup.count, 100);
    assert!((bf.parse_to_dedup.p50_us - 100.0).abs() <= 1.0, "got {}", bf.parse_to_dedup.p50_us);
    assert!((bf.parse_to_dedup.p99_us - 198.0).abs() <= 1.0, "got {}", bf.parse_to_dedup.p99_us);

    assert_eq!(bf.total_internal.count, 100);
    assert!((bf.total_internal.p50_us - 150.0).abs() <= 1.0, "got {}", bf.total_internal.p50_us);
    assert!((bf.total_internal.p99_us - 297.0).abs() <= 1.5, "got {}", bf.total_internal.p99_us);

    // Positive vs negative clock-skew separation (never clamped to 0 or mixed!).
    let skew = &bf.exchange_to_wire;
    assert_eq!(skew.total_samples, 100);
    assert_eq!(skew.positive_count, 70);
    assert_eq!(skew.negative_count, 30);
    assert!((skew.negative_ratio - 0.30).abs() < 1e-12);
    // Positive median of 11..=80 is 45ms; negative magnitude median of 1..=30 is 15ms, max is 30ms.
    assert!((skew.positive_ms.p50_ms - 45.0).abs() <= 0.5, "got {}", skew.positive_ms.p50_ms);
    assert!(
        (skew.negative_magnitude_ms.p50_ms - 15.0).abs() <= 0.5,
        "got {}",
        skew.negative_magnitude_ms.p50_ms
    );
    assert!(
        (skew.negative_magnitude_ms.max_ms - 30.0).abs() <= 0.5,
        "got {}",
        skew.negative_magnitude_ms.max_ms
    );
    assert_eq!(skew.min_signed_ms, Some(-30.0));
    assert_eq!(skew.max_signed_ms, Some(80.0));

    // Exact signed mean: (sum(11..=80) - sum(1..=30)) / 100 = (3185 - 465) / 100 = 27.20ms.
    assert!((skew.signed_mean_ms - 27.20).abs() < 1e-9, "got {}", skew.signed_mean_ms);

    // Winner connection distribution.
    assert_eq!(bf.winner_connections.len(), 2);
    assert_eq!(bf.winner_connections[0].conn_id, 0);
    assert_eq!(bf.winner_connections[0].wins, 75);
    assert!((bf.winner_connections[0].share_pct - 75.0).abs() < 1e-12);
    assert_eq!(bf.winner_connections[1].conn_id, 1);
    assert_eq!(bf.winner_connections[1].wins, 25);

    // Inter-arrival gap & feed stall detection.
    assert_eq!(bf.inter_arrival_gap_ms.count, 99);
    assert!((bf.inter_arrival_gap_ms.p50_ms - 100.0).abs() <= 0.5);
    assert!((bf.inter_arrival_gap_ms.max_ms - 12_000.0).abs() <= 20.0);
    assert_eq!(bf.stall_count, 1);

    // ASCII table and JSON telemetry round-trip.
    let ascii = format!("{report}");
    assert!(ascii.contains("binance-futures"));
    assert!(ascii.contains("NegSkew"));
    let json = report.to_json().expect("serialize stage profile");
    let decoded: StageProfileReport = serde_json::from_str(&json).expect("deserialize stage profile");
    assert_eq!(decoded, report);
}

// ============================================================================
// 2. Symmetric Long/Short PnL & Markout Attribution Engine
// ============================================================================

#[test]
fn markout_engine_is_mathematically_symmetric_for_mirrored_long_and_short_fills() {
    let venue = VenueId::GateFutures;
    let sym = SymbolId(1);
    let pivot = 100.0_f64; // All fills happen at pivot = 100.0; prices mirror as P' = 2*pivot - P.
    let fill_px = px(pivot);

    let mut long_engine = MarkoutEngine::new(MarkoutConfig::default());
    let mut short_engine = MarkoutEngine::new(MarkoutConfig::default());

    // 10 trades spanning all 6 default horizons (100ms..300s) with varying spread capture,
    // adverse selection, favorable drift, positive taker fees, and negative maker rebates.
    let scenarios: &[(f64, [f64; 6], i64)] = &[
        // (entry_mid_offset, future_mid_offsets for [100ms, 500ms, 2s, 10s, 60s, 300s], fee_e8)
        (0.10, [0.08, 0.05, -0.10, -0.25, -0.15, 0.05], -200_000), // maker rebate, adverse dip
        (0.08, [0.12, 0.20, 0.35, 0.40, 0.30, 0.45], -100_000),    // favorable drift
        (-0.05, [-0.10, -0.20, -0.30, -0.40, -0.50, -0.60], 500_000), // taker + adverse
        (0.15, [0.10, 0.00, -0.05, 0.15, 0.25, 0.30], 0),
        (0.06, [0.04, 0.02, -0.02, -0.08, -0.12, -0.04], 200_000),
        (0.12, [0.18, 0.22, 0.28, 0.20, 0.10, 0.15], -150_000),
        (0.04, [-0.02, -0.06, -0.12, -0.05, 0.02, 0.08], 100_000),
        (0.09, [0.09, 0.11, 0.07, 0.14, 0.19, 0.22], -50_000),
        (0.05, [0.01, -0.04, -0.09, -0.15, -0.20, -0.18], 250_000),
        (0.11, [0.13, 0.16, 0.21, 0.26, 0.31, 0.35], -100_000),
    ];

    let base_ts: i64 = 1_700_000_000 * NS_PER_SEC;
    // Space each scenario 400 seconds apart so each scenario's horizon schedule is isolated.
    for (idx, &(entry_off, future_offs, fee_e8)) in scenarios.iter().enumerate() {
        let t0 = base_ts + (idx as i64) * 400 * NS_PER_SEC;
        let q = qty(1.0 + 0.25 * (idx as f64));

        let long_entry_mid = px(pivot + entry_off);
        let short_entry_mid = px(pivot - entry_off);

        long_engine.on_mid_update(venue, sym, t0, long_entry_mid);
        short_engine.on_mid_update(venue, sym, t0, short_entry_mid);

        long_engine.record_fill(make_fill(
            idx as u64 + 1,
            (venue, sym),
            Side::Bid,
            fill_px,
            q,
            fee_e8,
            t0,
        ));
        short_engine.record_fill(make_fill(
            idx as u64 + 1,
            (venue, sym),
            Side::Ask,
            fill_px,
            q,
            fee_e8,
            t0,
        ));

        for (&h_ms, &f_off) in DEFAULT_MARKOUT_HORIZONS_MS.iter().zip(future_offs.iter()) {
            let th = t0 + (h_ms as i64) * NS_PER_MS;
            long_engine.on_mid_update(venue, sym, th, px(pivot + f_off));
            short_engine.on_mid_update(venue, sym, th, px(pivot - f_off));
        }
    }

    let long_rep = long_engine.report();
    let short_rep = short_engine.report();

    assert_eq!(long_rep.pending_evaluations, 0);
    assert_eq!(short_rep.pending_evaluations, 0);
    assert_eq!(long_rep.total_fills, 10);
    assert_eq!(short_rep.total_fills, 10);
    assert_eq!(long_rep.by_side.bid_fills, 10);
    assert_eq!(short_rep.by_side.ask_fills, 10);

    // Exact integer unrealized PnL must also be identical under mirrored prices!
    assert_eq!(long_rep.unrealized_pnl_e8, short_rep.unrealized_pnl_e8);
    assert_eq!(long_rep.total_fees_e8, short_rep.total_fees_e8);

    // Every horizon's attribution metrics must match to floating-point precision.
    assert_eq!(long_rep.overall.len(), DEFAULT_MARKOUT_HORIZONS_MS.len());
    for (l, s) in long_rep.overall.iter().zip(short_rep.overall.iter()) {
        assert_eq!(l.horizon_ms, s.horizon_ms);
        assert_eq!(l.sample_count, 10);
        assert_eq!(s.sample_count, 10);

        assert!(
            (l.mean_gross_edge_bps - s.mean_gross_edge_bps).abs() < 1e-11,
            "horizon {}ms gross_edge mismatch: long={} short={}",
            l.horizon_ms,
            l.mean_gross_edge_bps,
            s.mean_gross_edge_bps
        );
        assert!(
            (l.mean_adverse_selection_bps - s.mean_adverse_selection_bps).abs() < 1e-11,
            "horizon {}ms adverse_selection mismatch: long={} short={}",
            l.horizon_ms,
            l.mean_adverse_selection_bps,
            s.mean_adverse_selection_bps
        );
        assert!(
            (l.mean_raw_markout_bps - s.mean_raw_markout_bps).abs() < 1e-11,
            "horizon {}ms raw_markout mismatch: long={} short={}",
            l.horizon_ms,
            l.mean_raw_markout_bps,
            s.mean_raw_markout_bps
        );
        assert!(
            (l.mean_fee_bps - s.mean_fee_bps).abs() < 1e-11,
            "horizon {}ms fee mismatch: long={} short={}",
            l.horizon_ms,
            l.mean_fee_bps,
            s.mean_fee_bps
        );
        assert!(
            (l.mean_net_markout_bps - s.mean_net_markout_bps).abs() < 1e-11,
            "horizon {}ms net_markout mismatch: long={} short={}",
            l.horizon_ms,
            l.mean_net_markout_bps,
            s.mean_net_markout_bps
        );
        assert!(
            (l.weighted_net_markout_bps - s.weighted_net_markout_bps).abs() < 1e-11,
            "horizon {}ms weighted net mismatch",
            l.horizon_ms
        );
        assert!((l.win_rate - s.win_rate).abs() < 1e-12);
        assert!((l.std_dev_net_bps - s.std_dev_net_bps).abs() < 1e-11);
        match (l.t_stat, s.t_stat) {
            (Some(lt), Some(st)) => assert!((lt - st).abs() < 1e-10, "t-stat mismatch: {lt} vs {st}"),
            _ => panic!("expected finite t-stats for non-constant scenarios"),
        }

        // Verify exact additive decomposition identity: net == gross_edge - adverse_selection - fee.
        let recomposed = l.mean_gross_edge_bps - l.mean_adverse_selection_bps - l.mean_fee_bps;
        assert!(
            (recomposed - l.mean_net_markout_bps).abs() < 1e-11,
            "decomposition identity failed at {}ms: {recomposed} vs {}",
            l.horizon_ms,
            l.mean_net_markout_bps
        );
    }

    // Verify Display and JSON round-trip.
    let ascii = format!("{short_rep}");
    assert!(ascii.contains("Ask (Sell)"));
    let json = short_rep.to_json().expect("serialize markout report");
    let decoded: MarkoutReport = serde_json::from_str(&json).expect("deserialize markout report");
    assert_eq!(decoded.total_fills, short_rep.total_fills);
    assert_eq!(decoded.realized_pnl_e8, short_rep.realized_pnl_e8);
    assert_eq!(decoded.unrealized_pnl_e8, short_rep.unrealized_pnl_e8);
    assert_eq!(decoded.overall.len(), short_rep.overall.len());
    for (d, r) in decoded.overall.iter().zip(short_rep.overall.iter()) {
        assert_eq!(d.horizon_ms, r.horizon_ms);
        assert!((d.mean_net_markout_bps - r.mean_net_markout_bps).abs() < 1e-12);
    }
}

#[test]
fn markout_short_adverse_sign_and_exact_integer_position_accounting() {
    // Regression guard for legacy bug 1c920e4:
    // Short fill at 100.00 when entry mid is 99.90 (+10 bps spread captured),
    // then mid moves UP to 100.40 (adverse to short by +50 bps), fee = +2 bps (0.02 quote on 1.0 qty).
    let d = compute_markout_decomposition(
        Side::Ask,
        px(100.0),
        px(99.90),
        px(100.40),
        qty(1.0),
        2_000_000, // 0.02 quote = 2 bps of 100.00
    )
    .expect("valid decomposition");

    assert!((d.gross_edge_bps - 10.0).abs() < 1e-9, "got {}", d.gross_edge_bps);
    assert!(
        (d.adverse_selection_bps - 50.0).abs() < 1e-9,
        "got {}",
        d.adverse_selection_bps
    );
    assert!(
        (d.raw_markout_bps - (-40.0)).abs() < 1e-9,
        "got {}",
        d.raw_markout_bps
    );
    assert!((d.fee_bps - 2.0).abs() < 1e-9, "got {}", d.fee_bps);
    assert!(
        (d.net_markout_bps - (-42.0)).abs() < 1e-9,
        "got {}",
        d.net_markout_bps
    );

    // Exact integer realized + unrealized PnL across open, add, partial close, and flip.
    let mut engine = MarkoutEngine::new(MarkoutConfig {
        horizons_ms: vec![1_000],
        ..MarkoutConfig::default()
    });
    let v = VenueId::BinanceFutures;
    let s = SymbolId(0);
    let t0 = 1_700_000_000 * NS_PER_SEC;

    engine.on_mid_update(v, s, t0, px(100.0));
    // Buy 2 @ 100.0 (fee 0.05) -> long 2 @ 100.0
    engine.record_fill(make_fill(1, (v, s), Side::Bid, px(100.0), qty(2.0), 5_000_000, t0));
    // Sell 3 @ 102.0 (fee 0.05) -> closes long 2 for +4.00 realized trading PnL, flips to short 1 @ 102.0
    engine.record_fill(make_fill(
        2,
        (v, s),
        Side::Ask,
        px(102.0),
        qty(3.0),
        5_000_000,
        t0 + NS_PER_SEC,
    ));
    // Mark mid moves to 101.0 -> short 1 @ 102.0 has +1.00 unrealized PnL
    engine.on_mid_update(v, s, t0 + 2 * NS_PER_SEC, px(101.0));

    let rep = engine.report();
    assert_eq!(rep.realized_trading_pnl_e8, 4 * SCALE as i128);
    assert_eq!(rep.total_fees_e8, 10_000_000); // 0.10 quote
    assert_eq!(rep.realized_pnl_e8, 4 * SCALE as i128 - 10_000_000); // 3.90 quote exact
    assert_eq!(rep.unrealized_pnl_e8, SCALE as i128); // +1.00 quote exact
    assert_eq!(rep.total_pnl_e8, 5 * SCALE as i128 - 10_000_000); // 4.90 quote exact
    assert_eq!(rep.positions.len(), 1);
    assert_eq!(rep.positions[0].position_qty_e8, -(SCALE as i128));
    assert_eq!(rep.positions[0].avg_entry_price_e8, 102 * SCALE);
}

// ============================================================================
// 3. Cross-Venue Lead-Lag Matrix & Impulse-Response Analyzer
// ============================================================================

/// Deterministic xorshift64 PRNG so synthetic tests are 100% reproducible without external deps.
struct XorShift64(u64);

impl XorShift64 {
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    /// Uniform value in `[-1.0, +1.0]`.
    fn next_signed(&mut self) -> f64 {
        let u = (self.next_u64() as f64) / (u64::MAX as f64);
        2.0 * u - 1.0
    }
}

#[test]
fn lead_lag_analyzer_detects_200ms_delayed_noisy_follower_and_ranks_leader_first() {
    let sym = SymbolId(0);
    let mut cfg = LeadLagConfig::new(sym);
    cfg.step_ms = 50;
    cfg.max_staleness_ms = 2_000;
    let mut analyzer = LeadLagAnalyzer::new(cfg).expect("valid config");

    let mut rng = XorShift64(0xDEAD_BEEF_CAFE_BABE);
    let base_wall_ns: i64 = 1_700_000_000 * NS_PER_SEC;
    let steps = 1_200usize; // 60 seconds at 50ms steps

    // Generate Venue A (BinanceFutures) random walk mid-prices (~15 bps per step).
    let mut mid_a = Vec::with_capacity(steps);
    let mut price = 50_000.0_f64;
    for _ in 0..steps {
        let shock_bps = rng.next_signed() * 15.0;
        price *= 1.0 + shock_bps / 10_000.0;
        mid_a.push(price);
    }

    // Venue B (GateFutures) is a 200ms-delayed (4 steps) noisy copy of Venue A.
    // Venue C (MexcFutures) is a 500ms-delayed (10 steps) noisy copy of Venue A.
    for k in 0..steps {
        let ts_ns = base_wall_ns + (k as i64) * 50 * NS_PER_MS;
        let timings = EventTimings::from_wire(k as u64 * 50 * (NS_PER_MS as u64), ts_ns, 0);

        let pa = mid_a[k];
        let ev_a = bbo_event(
            VenueId::BinanceFutures,
            sym,
            k as u64 + 1,
            timings,
            px(pa - 0.5),
            px(pa + 0.5),
        );
        analyzer.on_event(&ev_a);

        if k >= 4 {
            // Small independent noise (~2 bps) on top of 200ms-delayed A price.
            let noise_b = 1.0 + rng.next_signed() * 2.0 / 10_000.0;
            let pb = mid_a[k - 4] * noise_b;
            let ev_b = bbo_event(
                VenueId::GateFutures,
                sym,
                k as u64 + 1,
                timings,
                px(pb - 0.5),
                px(pb + 0.5),
            );
            analyzer.on_event(&ev_b);
        }

        if k >= 10 {
            let noise_c = 1.0 + rng.next_signed() * 2.5 / 10_000.0;
            let pc = mid_a[k - 10] * noise_c;
            let ev_c = bbo_event(
                VenueId::MexcFutures,
                sym,
                k as u64 + 1,
                timings,
                px(pc - 0.5),
                px(pc + 0.5),
            );
            analyzer.on_event(&ev_c);
        }
    }

    let matrix = analyzer.compute().expect("compute lead-lag matrix");

    // BinanceFutures leads GateFutures by exactly +200ms with high correlation and beta ~1.0.
    let a_to_b = matrix
        .pair(VenueId::BinanceFutures, VenueId::GateFutures)
        .expect("pair A->B");
    assert_eq!(a_to_b.peak_lag_ms, 200, "curve={:?}", a_to_b.curve);
    assert!(
        a_to_b.peak_correlation > 0.85,
        "expected high correlation at +200ms, got {}",
        a_to_b.peak_correlation
    );
    assert!(
        (a_to_b.peak_beta - 1.0).abs() < 0.15,
        "expected beta near 1.0, got {}",
        a_to_b.peak_beta
    );
    assert!(
        a_to_b.binned_lead_lag_score > 0.70,
        "expected strong positive lead-lag score, got {}",
        a_to_b.binned_lead_lag_score
    );
    assert!(
        a_to_b.hayashi_yoshida_score > 0.50,
        "expected positive Hayashi-Yoshida score, got {}",
        a_to_b.hayashi_yoshida_score
    );

    // Reverse direction (GateFutures -> BinanceFutures) peaks at -200ms with negative lead score.
    let b_to_a = matrix
        .pair(VenueId::GateFutures, VenueId::BinanceFutures)
        .expect("pair B->A");
    assert_eq!(b_to_a.peak_lag_ms, -200);
    assert!(b_to_a.binned_lead_lag_score < -0.70);

    // BinanceFutures leads MexcFutures by +500ms.
    let a_to_c = matrix
        .pair(VenueId::BinanceFutures, VenueId::MexcFutures)
        .expect("pair A->C");
    assert_eq!(a_to_c.peak_lag_ms, 500);
    assert!(a_to_c.peak_correlation > 0.80);

    // Leaderboard must identify BinanceFutures as #1 LEADER and long-tail venues as lagging.
    let leader = matrix.leader().expect("leaderboard non-empty");
    assert_eq!(leader.venue, VenueId::BinanceFutures);
    assert_eq!(leader.role, LeadershipRole::Leader);
    assert_eq!(leader.lag_vs_leader_ms, 0);

    let gate_row = matrix
        .leaderboard
        .iter()
        .find(|r| r.venue == VenueId::GateFutures)
        .expect("gate row");
    assert!(gate_row.is_long_tail);
    assert_eq!(gate_row.lag_vs_leader_ms, 200);

    let mexc_row = matrix
        .leaderboard
        .iter()
        .find(|r| r.venue == VenueId::MexcFutures)
        .expect("mexc row");
    assert!(mexc_row.is_long_tail);
    assert_eq!(mexc_row.lag_vs_leader_ms, 500);

    // Verify ASCII leaderboard formatting and JSON round-trip.
    let ascii = format!("{matrix}");
    assert!(ascii.contains("LEADER"));
    assert!(ascii.contains("Long-Tail"));
    assert!(ascii.contains("+200ms"));
    let json = matrix.to_json().expect("serialize lead-lag matrix");
    let decoded: LeadLagMatrix = serde_json::from_str(&json).expect("deserialize lead-lag matrix");
    assert_eq!(decoded.symbol, matrix.symbol);
    assert_eq!(decoded.venues, matrix.venues);
    assert_eq!(decoded.leaderboard.len(), matrix.leaderboard.len());
    assert_eq!(decoded.leaderboard[0].venue, VenueId::BinanceFutures);
    assert_eq!(decoded.leaderboard[1].lag_vs_leader_ms, 200);
    assert!(
        (decoded.leaderboard[0].lead_lag_score - matrix.leaderboard[0].lead_lag_score).abs()
            < 1e-12
    );
}

#[test]
fn lead_lag_staleness_mask_never_fabricates_returns_across_dead_feeds() {
    let sym = SymbolId(2);
    let mut cfg = LeadLagConfig::new(sym);
    cfg.step_ms = 100;
    cfg.max_staleness_ms = 500; // Dead after 500ms without updates.
    cfg.lags_ms = vec![-200, 0, 200];
    let mut analyzer = LeadLagAnalyzer::new(cfg).expect("valid config");

    let base_ts = 1_700_000_000 * NS_PER_SEC;
    // 100 ticks over 10 seconds on Venue A (every 100ms).
    for k in 0..100i64 {
        let ts = base_ts + k * 100 * NS_PER_MS;
        analyzer.record_mid(VenueId::BinanceFutures, ts, px(100.0 + 0.05 * k as f64));
    }

    // Venue B only ticks at t=0..1s (11 ticks), goes DEAD for 7 seconds, then reconnects at t=8..9.9s
    // with a massive +50% jump!
    for k in 0..=10i64 {
        let ts = base_ts + k * 100 * NS_PER_MS;
        analyzer.record_mid(VenueId::Lighter, ts, px(100.0));
    }
    for k in 80..100i64 {
        let ts = base_ts + k * 100 * NS_PER_MS;
        analyzer.record_mid(VenueId::Lighter, ts, px(150.0));
    }

    let matrix = analyzer.compute().expect("compute matrix with dead gap");
    let lighter = matrix
        .leaderboard
        .iter()
        .find(|r| r.venue == VenueId::Lighter)
        .expect("lighter row");

    // Coverage: ticks 0..=10 (+5 staleness slots = 16) + ticks 80..100 (20) = 36 / 100 = 36%.
    assert!(
        lighter.grid_coverage_pct < 45.0,
        "dead feed should be masked, got coverage {}%",
        lighter.grid_coverage_pct
    );

    // Crucially, all valid returns on Lighter are 0.0 (flat at 100.0, dead gap masked, flat at 150.0),
    // so correlation MUST be 0.0 — the +50% reconnection jump across the dead feed was NOT fabricated!
    let pair = matrix
        .pair(VenueId::BinanceFutures, VenueId::Lighter)
        .expect("pair");
    for pt in &pair.curve {
        assert!(
            pt.correlation.abs() < 1e-12,
            "fabricated return across dead feed leaked into correlation at lag {}ms: {}",
            pt.lag_ms,
            pt.correlation
        );
    }
}

// ============================================================================
// 4. Purged Walk-Forward & StressGate Evaluator
// ============================================================================

fn build_synthetic_trades(
    market: (VenueId, SymbolId),
    count: usize,
    base_ts_ns: i64,
    spacing_sec: i64,
    hold_sec: i64,
    gross_edge_bps_base: f64,
    fee_bps: f64,
) -> Vec<TradeRecord> {
    let notional_e8: i128 = 10_000 * (SCALE as i128); // $10,000 turnover per trade
    let mut trades = Vec::with_capacity(count);
    for i in 0..count {
        // Realistic jitter around `gross_edge_bps_base` with periodic small losses so Sharpe/Sortino/PF/t-stat are finite.
        let jitter_bps = match i % 5 {
            0 => 1.5,
            1 => 0.8,
            2 => -1.8,
            3 => 0.4,
            _ => -0.9,
        };
        let gross_bps = gross_edge_bps_base + jitter_bps;
        let gross_pnl_e8 = ((notional_e8 as f64) * gross_bps / 10_000.0).round() as i128;
        let fee_e8 = ((notional_e8 as f64) * fee_bps / 10_000.0).round() as i128;
        let entry_ts = base_ts_ns + (i as i64) * spacing_sec * NS_PER_SEC;
        let exit_ts = entry_ts + hold_sec * NS_PER_SEC;

        trades.push(TradeRecord {
            entry_ts_ns: entry_ts,
            exit_ts_ns: exit_ts,
            venue: market.0,
            symbol: market.1,
            side: if i % 2 == 0 { Side::Bid } else { Side::Ask },
            notional_e8,
            gross_pnl_e8,
            fee_e8,
            fill_count: 2,
        });
    }
    trades
}

#[test]
fn stress_gate_passes_thin_edge_at_zero_fees_and_rejects_under_2x_taker_fee_stress() {
    let venue = VenueId::BinanceFutures; // default_retail_fees().taker_bps == 5.0 -> 2x = 10.0 bps
    let sym = SymbolId(0);
    let initial_equity_e8 = 100_000 * (SCALE as i128);
    let base_ts = 1_700_000_000 * NS_PER_SEC;

    // Thin-edge strategy: +4.0 bps average gross edge, 0 bps recorded fees.
    // Profitable at 0 bps fees, wiped out under 2x retail taker fee stress (10 bps + slippage).
    let thin_edge_trades = build_synthetic_trades((venue, sym), 60, base_ts, 60, 10, 4.0, 0.0);

    // 1. At 0 bps fees (no stress): MUST PASS.
    let zero_fee_gate = StressGate::new(StressConfig::no_stress());
    let zero_fee_res = zero_fee_gate.evaluate_trades(&thin_edge_trades, initial_equity_e8);
    assert_eq!(
        zero_fee_res.verdict,
        PromotionVerdict::Pass,
        "thin-edge strategy should pass at 0 bps fees, rejected: {:?}",
        zero_fee_res.verdict
    );
    assert!(zero_fee_res.baseline.net_pnl_e8 > 0);
    assert!(zero_fee_res.baseline.annualized_sharpe.unwrap_or(0.0) > 1.0);
    assert!(zero_fee_res.baseline.return_t_stat.unwrap_or(0.0) > 2.0);

    // 2. Under 2x taker fee stress + 1 bps adverse slippage: MUST REJECT with concrete reasons!
    let stress_gate = StressGate::new(StressConfig::two_x_taker_stress(1.0));
    let stressed_res = stress_gate.evaluate_trades(&thin_edge_trades, initial_equity_e8);
    match &stressed_res.verdict {
        PromotionVerdict::Reject(reasons) => {
            assert!(!reasons.is_empty(), "expected concrete rejection reasons");
            assert!(
                reasons.iter().any(|r| r.contains("failed fee/slippage stress")),
                "expected fee/slippage stress reason, got {reasons:?}"
            );
        }
        PromotionVerdict::Pass => {
            panic!("thin-edge strategy MUST be rejected under 2x taker fee stress")
        }
    }
    assert!(stressed_res.baseline.net_pnl_e8 > 0);
    assert!(stressed_res.stressed.net_pnl_e8 < 0);

    // 3. Genuine strong-edge strategy (+22 bps gross edge) survives 2x taker stress (10 bps) + 2 bps slippage!
    let strong_edge_trades = build_synthetic_trades((venue, sym), 60, base_ts, 60, 10, 22.0, 2.0);
    let strong_res = StressGate::new(StressConfig::two_x_taker_stress(2.0))
        .evaluate_trades(&strong_edge_trades, initial_equity_e8);
    assert_eq!(
        strong_res.verdict,
        PromotionVerdict::Pass,
        "strong-edge strategy should survive 2x taker stress, got {:?}",
        strong_res.verdict
    );
    assert!(strong_res.stressed.net_pnl_e8 > 0);
}

#[test]
fn purged_walk_forward_enforces_non_overlapping_splits_and_exposes_full_scorecard() {
    let venue = VenueId::BinanceFutures;
    let sym = SymbolId(0);
    let initial_equity_e8 = 100_000 * (SCALE as i128);
    let base_ts = 1_700_000_000 * NS_PER_SEC;

    // 200 trades spaced 60s apart (total span ~12,000s = 200 minutes), hold time 15s.
    let trades = build_synthetic_trades((venue, sym), 200, base_ts, 60, 15, 20.0, 2.0);
    let equity_curve: Vec<EquityPoint> = (0..200)
        .map(|i| EquityPoint {
            ts_ns: base_ts + (i as i64) * 60 * NS_PER_SEC,
            equity_e8: initial_equity_e8 + (i as i128) * 10 * (SCALE as i128),
        })
        .collect();

    let cfg = WalkForwardConfig {
        train_ratio: 0.60,
        val_ratio: 0.20,
        holdout_ratio: 0.20,
        purge_gap_ns: 300 * NS_PER_SEC, // 5-minute purge gap between train->val and val->holdout
        stress: StressConfig::two_x_taker_stress(2.0),
    };
    let eval = WalkForwardEvaluator::new(cfg).expect("valid walk-forward config");
    let report = eval
        .evaluate_trades_with_equity(&trades, &equity_curve, initial_equity_e8)
        .expect("evaluate walk-forward");

    // Purge gaps MUST remove trades overlapping the two 5-minute boundary buffers.
    assert!(
        report.purged_trade_count >= 8,
        "expected trades inside purge gaps to be dropped, got {}",
        report.purged_trade_count
    );
    assert_eq!(
        report.train.scorecard.trade_count
            + report.val.scorecard.trade_count
            + report.holdout.scorecard.trade_count
            + report.purged_trade_count,
        200
    );

    // Strict temporal separation between splits (zero leakage).
    assert_eq!(report.val.start_ts_ns - report.train.end_ts_ns, 300 * NS_PER_SEC);
    assert_eq!(report.holdout.start_ts_ns - report.val.end_ts_ns, 300 * NS_PER_SEC);
    assert!(report.train.scorecard.trade_count > 0);
    assert!(report.val.scorecard.trade_count > 0);
    assert!(report.holdout.scorecard.trade_count > 0);
    assert!((report.holdout.scorecard.avg_hold_time_ms - 15_000.0).abs() < 1e-6);
    assert!(report.holdout.scorecard.turnover_e8 > 0);
    assert_eq!(report.verdict, PromotionVerdict::Pass);

    // Also verify FIFO trades_from_fills matches round-trip fills accurately.
    let fills = vec![
        make_fill(1, (venue, sym), Side::Bid, px(100.0), qty(2.0), 1_000_000, base_ts),
        make_fill(
            2,
            (venue, sym),
            Side::Ask,
            px(101.0),
            qty(2.0),
            1_000_000,
            base_ts + 5 * NS_PER_SEC,
        ),
    ];
    let matched = trades_from_fills(&fills);
    assert_eq!(matched.len(), 1);
    assert_eq!(matched[0].gross_pnl_e8, 2 * SCALE as i128);
    assert_eq!(matched[0].fee_e8, 2_000_000);
    assert_eq!(matched[0].net_pnl_e8(), 2 * SCALE as i128 - 2_000_000);
    assert_eq!(matched[0].hold_time_ns(), 5 * NS_PER_SEC);

    // ASCII table and JSON round-trip.
    let ascii = format!("{report}");
    assert!(ascii.contains("Holdout(Stress)"));
    assert!(ascii.contains("Promotion Verdict: PASS"));
    let json = report.to_json().expect("serialize walk-forward report");
    let decoded: WalkForwardReport =
        serde_json::from_str(&json).expect("deserialize walk-forward report");
    assert_eq!(decoded.purged_trade_count, report.purged_trade_count);
    assert_eq!(decoded.verdict, report.verdict);
    assert_eq!(decoded.holdout.scorecard.net_pnl_e8, report.holdout.scorecard.net_pnl_e8);
    assert_eq!(
        decoded.holdout_stress.stressed.net_pnl_e8,
        report.holdout_stress.stressed.net_pnl_e8
    );
}

#[test]
fn scorecard_computes_exact_drawdown_profit_factor_sortino_and_calmar() {
    let venue = VenueId::BinanceFutures;
    let sym = SymbolId(0);
    let initial_equity_e8 = 10_000 * (SCALE as i128); // $10,000
    let base_ts = 1_700_000_000 * NS_PER_SEC;
    let notional_e8 = 5_000 * (SCALE as i128);

    // Known sequence of net PnLs (in whole dollars):
    // +1000 (eq 11000, peak 11000)
    // -550  (eq 10450, dd 550 = 5.0% of 11000)
    // -550  (eq 9900,  dd 1100 = 10.0% of 11000)
    // +1500 (eq 11400, peak 11400)
    // +600  (eq 12000, peak 12000)
    // Total gross profit = +3100, gross loss = 1100 -> profit_factor = 3100/1100 = 2.81818...
    // Net PnL = +2000 (+20%).
    let pnls_dollars = [1000_i128, -550, -550, 1500, 600];
    let trades: Vec<TradeRecord> = pnls_dollars
        .iter()
        .enumerate()
        .map(|(i, &d)| TradeRecord {
            entry_ts_ns: base_ts + (i as i64) * 86_400 * NS_PER_SEC,
            exit_ts_ns: base_ts + (i as i64) * 86_400 * NS_PER_SEC + 30 * NS_PER_SEC,
            venue,
            symbol: sym,
            side: Side::Bid,
            notional_e8,
            gross_pnl_e8: d * (SCALE as i128),
            fee_e8: 0,
            fill_count: 2,
        })
        .collect();

    let card = mm_metrics::compute_scorecard(&trades, &[], initial_equity_e8);
    assert_eq!(card.net_pnl_e8, 2_000 * (SCALE as i128));
    assert_eq!(card.gross_profit_e8, 3_100 * (SCALE as i128));
    assert_eq!(card.gross_loss_e8, 1_100 * (SCALE as i128));
    assert_eq!(card.max_drawdown_e8, 1_100 * (SCALE as i128));
    assert!((card.max_drawdown_pct - 10.0).abs() < 1e-9, "got {}", card.max_drawdown_pct);
    assert!((card.return_pct - 20.0).abs() < 1e-9);
    assert!((card.win_rate - 0.60).abs() < 1e-12);
    assert!((card.avg_hold_time_ms - 30_000.0).abs() < 1e-9);

    let pf = card.profit_factor.expect("finite profit factor");
    assert!((pf - (3100.0 / 1100.0)).abs() < 1e-9);
    assert!(card.annualized_sharpe.expect("finite sharpe") > 0.0);
    assert!(card.annualized_sortino.expect("finite sortino") > 0.0);
    assert!(card.calmar_ratio.expect("finite calmar") > 0.0);
    assert!(card.return_t_stat.expect("finite t-stat") > 0.0);
}

#[test]
fn markout_engine_consumes_normalized_book_snapshot_and_delta_events() {
    use mm_core::BookLevel;

    let venue = VenueId::OkxSwap;
    let sym = SymbolId(3);
    let mut engine = MarkoutEngine::new(MarkoutConfig {
        horizons_ms: vec![500],
        ..MarkoutConfig::default()
    });
    let t0 = 1_700_000_000 * NS_PER_SEC;

    // Initial L2 snapshot: bid=99.90, ask=100.10 => mid=100.00
    let snap = NormalizedEvent {
        venue,
        symbol: sym,
        seq: 1,
        timings: EventTimings::from_wire(1_000, t0, 0),
        payload: MarketEvent::BookSnapshot {
            bids: vec![BookLevel::new(px(99.90).raw(), SCALE)],
            asks: vec![BookLevel::new(px(100.10).raw(), SCALE)],
        },
    };
    engine.on_event(&snap);

    // Buy 1.0 @ 99.90 (10 bps below mid, 0 fee)
    engine.record_fill(make_fill(1, (venue, sym), Side::Bid, px(99.90), qty(1.0), 0, t0));
    assert_eq!(engine.pending_len(), 1);

    // BookDelta at t0 + 500ms moves bid to 100.00 and ask to 100.20 => new mid = 100.10.
    let d1 = NormalizedEvent {
        venue,
        symbol: sym,
        seq: 2,
        timings: EventTimings::from_wire(500_001_000, t0 + 500 * NS_PER_MS, 0),
        payload: MarketEvent::BookDelta {
            side: Side::Bid,
            price: px(100.00).raw(),
            qty: SCALE,
            is_last_in_batch: false,
        },
    };
    let d2 = NormalizedEvent {
        venue,
        symbol: sym,
        seq: 3,
        timings: EventTimings::from_wire(500_002_000, t0 + 500 * NS_PER_MS, 0),
        payload: MarketEvent::BookDelta {
            side: Side::Ask,
            price: px(100.10).raw(),
            qty: 0, // remove old ask
            is_last_in_batch: false,
        },
    };
    let d3 = NormalizedEvent {
        venue,
        symbol: sym,
        seq: 4,
        timings: EventTimings::from_wire(500_003_000, t0 + 500 * NS_PER_MS, 0),
        payload: MarketEvent::BookDelta {
            side: Side::Ask,
            price: px(100.20).raw(),
            qty: SCALE,
            is_last_in_batch: true,
        },
    };
    assert_eq!(engine.on_event(&d1), 0);
    assert_eq!(engine.on_event(&d2), 0);
    assert_eq!(engine.on_event(&d3), 1);
    assert_eq!(engine.pending_len(), 0);

    let rep = engine.report();
    // Bought @ 99.90, entry mid = 100.00, future mid = 100.10 -> raw/net markout = (100.10 - 99.90) / 99.90 * 1e4
    let expected_bps = (0.20 / 99.90) * 10_000.0;
    assert!((rep.overall[0].mean_net_markout_bps - expected_bps).abs() < 1e-6);
    assert_eq!(rep.by_venue.len(), 1);
    assert_eq!(rep.by_venue[0].venue, venue);
    assert_eq!(rep.by_symbol.len(), 1);
    assert_eq!(rep.by_symbol[0].symbol, sym);
}

#[test]
fn markout_position_ledger_partial_close_of_100b_meme_tokens_never_overflows() {
    let venue = VenueId::GateFutures;
    let sym = SymbolId(7);
    let mut engine = MarkoutEngine::new(MarkoutConfig {
        horizons_ms: vec![1_000],
        ..MarkoutConfig::default()
    });
    let t0 = 1_700_000_000 * NS_PER_SEC;

    // 100 billion meme tokens accumulated across two fills (Qty::raw is i64, max ~92.2B per fill).
    // Fill 1: Buy 60B @ $0.00010001 (10_001 e-8)
    // Fill 2: Buy 40B @ $0.00010006 (10_006 e-8)
    // Exact weighted average entry price = $0.00010003 (10_003 e-8), open_cost_e16 = 1.0003e23.
    let q_60b = Qty::from_raw(60_000_000_000_i64 * SCALE);
    let q_40b = Qty::from_raw(40_000_000_000_i64 * SCALE);
    let q_close = Qty::from_raw(33_333_333_333_i64 * SCALE);

    engine.on_mid_update(venue, sym, t0, Price::from_raw(10_003));
    engine.record_fill(make_fill(
        1,
        (venue, sym),
        Side::Bid,
        Price::from_raw(10_001),
        q_60b,
        0,
        t0,
    ));
    engine.record_fill(make_fill(
        2,
        (venue, sym),
        Side::Bid,
        Price::from_raw(10_006),
        q_40b,
        0,
        t0 + NS_PER_SEC,
    ));

    // Partial close 33,333,333,333 tokens @ $0.00010013 (+10 e-8/token).
    // Naive `(open_cost_e16 * closed_qty) / old_abs` computes ~3.33e41 > i128::MAX (~1.70e38) and panics.
    engine.record_fill(make_fill(
        3,
        (venue, sym),
        Side::Ask,
        Price::from_raw(10_013),
        q_close,
        0,
        t0 + 2 * NS_PER_SEC,
    ));

    let rep = engine.report();
    // Exact realized PnL: 33_333_333_333 * (10_013 - 10_003) = 333_333_333_330 e-8 ($3,333.33333330).
    assert_eq!(rep.realized_trading_pnl_e8, 333_333_333_330_i128);
    assert_eq!(rep.positions.len(), 1);
    assert_eq!(
        rep.positions[0].position_qty_e8,
        (100_000_000_000_i128 - 33_333_333_333_i128) * (SCALE as i128)
    );
    assert_eq!(rep.positions[0].avg_entry_price_e8, 10_003);

    // Also exercise the 256-bit remainder fallback (`r * closed_qty > u128::MAX`) with >2 trillion
    // tokens and a non-divisible average cost basis.
    let mut huge_engine = MarkoutEngine::new(MarkoutConfig {
        horizons_ms: vec![1_000],
        ..MarkoutConfig::default()
    });
    let q_50b = Qty::from_raw(50_000_000_000_i64 * SCALE);
    huge_engine.on_mid_update(venue, sym, t0, Price::from_raw(10_000));
    // 41 fills of 50B = 2.05 trillion tokens (2.05e20 e-8); first 20 @ 10_001, next 21 @ 10_002
    // so open_cost_e16 % old_abs != 0 and r * closed_qty exceeds i128::MAX.
    for i in 0..41u64 {
        let px_raw = if i < 20 { 10_001 } else { 10_002 };
        huge_engine.record_fill(make_fill(
            100 + i,
            (venue, sym),
            Side::Bid,
            Price::from_raw(px_raw),
            q_50b,
            0,
            t0 + (i as i64) * NS_PER_MS,
        ));
    }
    // Partial close 80B tokens @ 10_012 -> profit is between +10 and +11 e-8 per token.
    let q_80b = Qty::from_raw(80_000_000_000_i64 * SCALE);
    huge_engine.record_fill(make_fill(
        200,
        (venue, sym),
        Side::Ask,
        Price::from_raw(10_012),
        q_80b,
        0,
        t0 + NS_PER_SEC,
    ));
    let huge_rep = huge_engine.report();
    // Exact avg cost = (20*10001 + 21*10002)/41 = 10001 + 21/41.
    // Exact closed cost = 80B * (10001 + 21/41) = 80B*10001 + floor(80B*21/41).
    // Realized PnL = 80B*10012 - closed_cost = 80B*11 - floor(80B*21/41).
    let expected_extra = (80_000_000_000_i128 * 21) / 41;
    let expected_pnl = 80_000_000_000_i128 * 11 - expected_extra;
    assert!(
        (huge_rep.realized_trading_pnl_e8 - expected_pnl).abs() <= 1,
        "expected exact 256-bit partial close PnL {expected_pnl}, got {}",
        huge_rep.realized_trading_pnl_e8
    );
}

#[test]
fn walk_forward_rebases_split_equity_so_train_drawdown_never_contaminates_holdout() {
    let venue = VenueId::BinanceFutures;
    let sym = SymbolId(0);
    let initial_equity_e8 = 100_000 * (SCALE as i128);
    let base_ts = 1_700_000_000 * NS_PER_SEC;

    // 100 time points spaced 60s apart (total span = 5,940s):
    // - Train (0..60): severe drawdown from $100,000 down to $70,000 (-30%).
    // - Val (60..80): flat at $70,000 then modest rise to $74,000.
    // - Holdout (80..100): strictly monotonic rise from $74,000 to $84,000 (still below $100,000!).
    let mut equity_curve = Vec::with_capacity(100);
    let mut trades = Vec::with_capacity(100);
    for i in 0..100usize {
        let ts = base_ts + (i as i64) * 60 * NS_PER_SEC;
        let eq_dollars: i128 = if i < 60 {
            100_000 - (i as i128) * 500 // 100,000 -> 70,500
        } else if i < 80 {
            70_000 + ((i - 60) as i128) * 200 // 70,000 -> 73,800
        } else {
            74_000 + ((i - 80) as i128) * 500 // 74,000 -> 83,500 (strictly rising)
        };
        equity_curve.push(EquityPoint {
            ts_ns: ts,
            equity_e8: eq_dollars * (SCALE as i128),
        });

        let pnl_dollars: i128 = if i < 60 { -500 } else if i < 80 { 200 } else { 500 };
        trades.push(TradeRecord {
            entry_ts_ns: ts,
            exit_ts_ns: ts + 10 * NS_PER_SEC,
            venue,
            symbol: sym,
            side: Side::Bid,
            notional_e8: 10_000 * (SCALE as i128),
            gross_pnl_e8: pnl_dollars * (SCALE as i128),
            fee_e8: 0,
            fill_count: 2,
        });
    }

    let cfg = WalkForwardConfig {
        train_ratio: 0.60,
        val_ratio: 0.20,
        holdout_ratio: 0.20,
        purge_gap_ns: 120 * NS_PER_SEC,
        stress: StressConfig::no_stress(),
    };
    let eval = WalkForwardEvaluator::new(cfg).expect("valid config");
    let report = eval
        .evaluate_trades_with_equity(&trades, &equity_curve, initial_equity_e8)
        .expect("evaluate walk-forward");

    assert!(
        report.train.scorecard.max_drawdown_pct >= 25.0,
        "train split must record its own drawdown, got {}%",
        report.train.scorecard.max_drawdown_pct
    );
    assert_eq!(
        report.holdout.scorecard.max_drawdown_e8, 0,
        "monotonic rising holdout must have 0 max drawdown e8"
    );
    assert!(
        report.holdout.scorecard.max_drawdown_pct.abs() < 1e-12,
        "train drawdown must not contaminate monotonic holdout max_drawdown_pct, got {}%",
        report.holdout.scorecard.max_drawdown_pct
    );
    assert_eq!(
        report.val.scorecard.max_drawdown_e8, 0,
        "monotonic rising val must also have 0 max drawdown e8"
    );
}
