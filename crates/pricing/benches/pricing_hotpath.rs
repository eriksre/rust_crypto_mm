use criterion::{Criterion, black_box, criterion_group, criterion_main};
use mm_core::{BookLevel, EventTimings, MarketEvent, NormalizedEvent, SCALE, SymbolId, VenueId};
use mm_pricing::{
    EnsembleKind, FairValueConfig, FairValueEstimator, FeatureConfig, FeatureExtractor,
    FeatureSnapshot, LeaderFeatureSnapshot, ModelFeatureSpec, ModelProvenance,
    OnlineSignalFeatureTracker, RankOneForgettingOls, RegimeGateConfig, RequiredStreams,
    RollingOls, SIGNAL_MODEL_SCHEMA_VERSION, SignalFeatureConfig, SignalModelArtifact,
    StackedSignalEvaluator,
};

const BENCH_VENUES: [VenueId; 8] = [
    VenueId::GateFutures,
    VenueId::BinanceFutures,
    VenueId::BybitLinear,
    VenueId::OkxSwap,
    VenueId::BitgetFutures,
    VenueId::Hyperliquid,
    VenueId::Lighter,
    VenueId::Paradex,
];

fn make_bbo_event(venue: VenueId, mid_e8: i64, mono_ns: u64, seq: u64) -> NormalizedEvent {
    let half_spread = 5_000_000; // $0.05
    NormalizedEvent {
        venue,
        symbol: SymbolId(0),
        seq,
        timings: EventTimings {
            exchange_ts_ns: mono_ns as i64,
            wire_recv_mono_ns: mono_ns,
            wire_recv_wall_ns: mono_ns as i64,
            parsed_mono_ns: mono_ns + 500,
            deduped_mono_ns: mono_ns + 600,
            winner_conn_id: 0,
        },
        payload: MarketEvent::Bbo {
            bid_px: mid_e8 - half_spread,
            bid_qty: 2 * SCALE,
            ask_px: mid_e8 + half_spread,
            ask_qty: 3 * SCALE,
        },
    }
}

fn bench_rls(c: &mut Criterion) {
    let mut group = c.benchmark_group("rank_one_forgetting_ols_8");

    let mut rls = RankOneForgettingOls::<8>::new(0.995, 1e-2).unwrap();
    // Warm up covariance matrix to realistic steady state
    for t in 0..200u64 {
        let tf = t as f64;
        let x = [
            1.0,
            (tf * 0.13).sin(),
            (tf * 0.27).cos(),
            (tf * 0.41).sin() * 0.5,
            (tf * 0.59).cos() * 0.5,
            (tf * 0.73).sin() * 0.3,
            (tf * 0.89).cos() * 0.3,
            (tf * 1.07).sin() * 0.2,
        ];
        let y = 0.5 * x[1] - 0.3 * x[2] + 0.2 * x[3] + 0.05 * (tf * 0.19).sin();
        rls.update(&x, y);
    }

    let sample_x = [1.0, 0.32, -0.45, 0.18, -0.22, 0.11, -0.09, 0.04];

    group.bench_function("update_and_predict", |b| {
        let mut step = 200u64;
        b.iter(|| {
            step += 1;
            let s = (step & 255) as f64 * 0.01;
            let x = [
                1.0,
                0.32 + s,
                -0.45 + 0.5 * s,
                0.18 - 0.3 * s,
                -0.22 + 0.2 * s,
                0.11 - 0.1 * s,
                -0.09 + 0.15 * s,
                0.04 - 0.05 * s,
            ];
            let y = 0.5 * x[1] - 0.3 * x[2] + 0.2 * x[3];
            let ok = rls.update(black_box(&x), black_box(y));
            let pred = rls.predict(black_box(&x));
            black_box((ok, pred))
        });
    });

    group.bench_function("predict_only", |b| {
        b.iter(|| black_box(rls.predict(black_box(&sample_x))))
    });

    group.finish();
}

fn bench_rolling_ols(c: &mut Criterion) {
    let mut group = c.benchmark_group("rolling_ols_8");

    let mut rolling = RollingOls::<8>::new(256, 1e-2).unwrap();
    for t in 0..300u64 {
        let tf = t as f64;
        let x = [
            1.0,
            (tf * 0.13).sin(),
            (tf * 0.27).cos(),
            (tf * 0.41).sin() * 0.5,
            (tf * 0.59).cos() * 0.5,
            (tf * 0.73).sin() * 0.3,
            (tf * 0.89).cos() * 0.3,
            (tf * 1.07).sin() * 0.2,
        ];
        let y = 0.5 * x[1] - 0.3 * x[2] + 0.2 * x[3] + 0.05 * (tf * 0.19).sin();
        rolling.update(&x, y);
    }

    group.bench_function("update_and_betas", |b| {
        let mut step = 300u64;
        b.iter(|| {
            step += 1;
            let s = (step & 255) as f64 * 0.01;
            let x = [
                1.0,
                0.32 + s,
                -0.45 + 0.5 * s,
                0.18 - 0.3 * s,
                -0.22 + 0.2 * s,
                0.11 - 0.1 * s,
                -0.09 + 0.15 * s,
                0.04 - 0.05 * s,
            ];
            let y = 0.5 * x[1] - 0.3 * x[2] + 0.2 * x[3];
            let ok = rolling.update(black_box(&x), black_box(y));
            let betas = rolling.betas();
            black_box((ok, betas))
        });
    });

    group.bench_function("betas_only", |b| b.iter(|| black_box(rolling.betas())));

    group.finish();
}

fn build_warm_fv() -> (FairValueEstimator, u64) {
    let cfg = FairValueConfig::for_target(VenueId::GateFutures);
    let mut fv = FairValueEstimator::new(cfg).unwrap();
    let mut now_ns = 10_000_000_000u64;
    let base_mid = 97_400 * SCALE;
    let mut seq = 1u64;

    // Seed all 8 venues and advance over 40 steps x 50ms (= 2s) so basis & lead-lag OLS are warm.
    for step in 0..40i64 {
        let drift = ((step % 10) - 5) * 100_000_000; // +/- $5 oscillations
        for (vi, &venue) in BENCH_VENUES.iter().enumerate() {
            let basis_e8 = (vi as i64) * 20_000_000; // small static per-venue basis
            now_ns += 5_000_000; // 5ms between venue updates
            seq += 1;
            let ev = make_bbo_event(venue, base_mid + drift + basis_e8, now_ns, seq);
            fv.on_event(&ev);
        }
        now_ns += 10_000_000;
    }

    (fv, now_ns)
}

fn make_book_snapshot_event(
    venue: VenueId,
    mid_e8: i64,
    mono_ns: u64,
    seq: u64,
) -> NormalizedEvent {
    let half_spread = 5_000_000; // $0.05
    let tick = 10_000_000; // $0.10
    let bids: Vec<BookLevel> = (0..10i64)
        .map(|lvl| BookLevel::new(mid_e8 - half_spread - lvl * tick, (2 + lvl) * SCALE))
        .collect();
    let asks: Vec<BookLevel> = (0..10i64)
        .map(|lvl| BookLevel::new(mid_e8 + half_spread + lvl * tick, (3 + lvl) * SCALE))
        .collect();
    NormalizedEvent {
        venue,
        symbol: SymbolId(0),
        seq,
        timings: EventTimings {
            exchange_ts_ns: mono_ns as i64,
            wire_recv_mono_ns: mono_ns,
            wire_recv_wall_ns: mono_ns as i64,
            parsed_mono_ns: mono_ns + 500,
            deduped_mono_ns: mono_ns + 600,
            winner_conn_id: 0,
        },
        payload: MarketEvent::BookSnapshot { bids, asks },
    }
}

fn bench_fair_value(c: &mut Criterion) {
    let mut group = c.benchmark_group("fair_value_8_venues");

    let (fv_read, warm_ns) = build_warm_fv();
    group.bench_function("estimate_at", |b| {
        b.iter(|| black_box(fv_read.estimate_at(black_box(warm_ns + 1_000_000))))
    });

    group.bench_function("on_event_leader", |b| {
        let (mut fv, mut now_ns) = build_warm_fv();
        let mut seq = 10_000u64;
        let mut idx = 0usize;
        let base_mid = 97_400 * SCALE;
        b.iter(|| {
            now_ns += 2_000_000; // 2ms ticks across 8 venues
            seq += 1;
            let venue = BENCH_VENUES[idx % BENCH_VENUES.len()];
            idx += 1;
            let jitter = ((seq & 7) as i64 - 3) * 10_000_000;
            let ev = make_bbo_event(venue, base_mid + jitter, now_ns, seq);
            black_box(fv.on_event(black_box(&ev)))
        });
    });

    group.bench_function("on_event_book_snapshot", |b| {
        let (mut fv, mut now_ns) = build_warm_fv();
        let base_mid = 97_400 * SCALE;
        let mut prebuilt: Vec<NormalizedEvent> = (0..BENCH_VENUES.len())
            .map(|i| {
                let jitter = ((i as i64) - 3) * 10_000_000;
                make_book_snapshot_event(
                    BENCH_VENUES[i],
                    base_mid + jitter,
                    now_ns + ((i + 1) as u64) * 2_000_000,
                    10_000 + i as u64,
                )
            })
            .collect();
        let mut idx = 0usize;
        let mut seq = 20_000u64;
        b.iter(|| {
            now_ns += 2_000_000;
            seq += 1;
            let slot = idx % prebuilt.len();
            idx += 1;
            let ev = &mut prebuilt[slot];
            ev.seq = seq;
            ev.timings.exchange_ts_ns = now_ns as i64;
            ev.timings.wire_recv_mono_ns = now_ns;
            ev.timings.wire_recv_wall_ns = now_ns as i64;
            black_box(fv.on_event(black_box(ev)))
        });
    });

    group.finish();
}

fn bench_feature_extractor(c: &mut Criterion) {
    let mut group = c.benchmark_group("feature_extractor");

    let mut ext = FeatureExtractor::new(FeatureConfig::default())
        .unwrap()
        .with_reference_venue(VenueId::BinanceFutures);
    let mut now_ns = 10_000_000_000u64;
    let base_mid = 97_400 * SCALE;
    let mut seq = 1u64;
    for step in 0..40i64 {
        for (vi, &venue) in BENCH_VENUES.iter().enumerate() {
            now_ns += 5_000_000;
            seq += 1;
            let ev = make_bbo_event(venue, base_mid + (vi as i64) * 10_000_000 + step * 1_000_000, now_ns, seq);
            ext.on_event(&ev);
        }
    }

    group.bench_function("on_event_bbo", |b| {
        let mut idx = 0usize;
        b.iter(|| {
            now_ns += 2_000_000;
            seq += 1;
            let venue = BENCH_VENUES[idx % BENCH_VENUES.len()];
            idx += 1;
            let jitter = ((seq & 7) as i64 - 3) * 10_000_000;
            let ev = make_bbo_event(venue, base_mid + jitter, now_ns, seq);
            black_box(ext.on_event(black_box(&ev)))
        });
    });

    group.finish();
}

fn bench_stacked_signal_evaluator(c: &mut Criterion) {
    let mut group = c.benchmark_group("stacked_signal_evaluator");

    let mut features = vec![
        ModelFeatureSpec { name: "obi_l1".into(), mean: 0.0, std: 0.45, weight: 0.35 },
        ModelFeatureSpec { name: "obi_l5".into(), mean: 0.0, std: 0.38, weight: 0.22 },
        ModelFeatureSpec { name: "microprice_skew_bps".into(), mean: 0.0, std: 0.80, weight: 0.41 },
        ModelFeatureSpec { name: "spread_bps".into(), mean: 2.5, std: 1.10, weight: -0.05 },
        ModelFeatureSpec { name: "tfi_250ms".into(), mean: 0.0, std: 0.55, weight: 0.28 },
        ModelFeatureSpec { name: "tfi_2s".into(), mean: 0.0, std: 0.42, weight: 0.14 },
        ModelFeatureSpec { name: "quote_imb_1s".into(), mean: 0.0, std: 0.50, weight: 0.19 },
        ModelFeatureSpec { name: "trade_lead_200ms".into(), mean: 0.0, std: 0.30, weight: 0.17 },
        ModelFeatureSpec { name: "vol_ewma".into(), mean: 1.5, std: 0.80, weight: -0.02 },
        ModelFeatureSpec { name: "leader_consensus_bps".into(), mean: 0.0, std: 2.20, weight: 0.92 },
        ModelFeatureSpec { name: "spread_ratio_xvenue".into(), mean: 1.2, std: 0.50, weight: 0.03 },
        ModelFeatureSpec { name: "leader_tfi_1s".into(), mean: 0.0, std: 0.48, weight: 0.31 },
        ModelFeatureSpec { name: "funding_rate_bps".into(), mean: 1.0, std: 0.40, weight: -0.06 },
        ModelFeatureSpec { name: "mark_vs_mid_bps".into(), mean: 0.0, std: 1.50, weight: 0.18 },
        ModelFeatureSpec { name: "fv_dispersion_bps".into(), mean: 1.2, std: 0.90, weight: -0.04 },
    ];
    for slug in ["binance_futures", "bybit_linear"] {
        features.push(ModelFeatureSpec {
            name: format!("basis_demeaned_{slug}"),
            mean: 0.0,
            std: 2.1,
            weight: 0.44,
        });
        features.push(ModelFeatureSpec {
            name: format!("ret_{slug}_100ms"),
            mean: 0.0,
            std: 1.8,
            weight: 0.33,
        });
        features.push(ModelFeatureSpec {
            name: format!("ret_{slug}_500ms"),
            mean: 0.0,
            std: 3.2,
            weight: 0.15,
        });
    }

    let artifact = SignalModelArtifact {
        schema_version: SIGNAL_MODEL_SCHEMA_VERSION,
        target_venue: VenueId::GateFutures,
        symbol: "BTC-USDT".into(),
        primary_horizon_ms: 500,
        sample_ms: 250,
        ensemble_kind: EnsembleKind::Ridge,
        chosen_lambda: 1.0,
        intercept: 0.0,
        include_intercept_in_signal: false,
        features,
        feature_config: SignalFeatureConfig::for_target(VenueId::GateFutures),
        required_streams: RequiredStreams { funding: true },
        regime_gates: Some(RegimeGateConfig {
            max_spread_bps: Some(20.0),
            max_dispersion_bps: Some(30.0),
            max_staleness_ms: Some(2_000),
            max_excess_wire_lag_ms: Some(100.0),
            max_move_lag_var_bps2: Some(100.0),
        }),
        provenance: ModelProvenance {
            git_sha: None,
            dataset_index_sha256: None,
            oos_ic: Some(0.21),
            deflated_sharpe: Some(0.96),
            psr_prob: Some(0.99),
            ledger_trials: 10,
            train_samples: 1000,
            val_samples: 500,
            test_samples: 500,
        },
    };
    let eval = StackedSignalEvaluator::try_from_artifact(&artifact).unwrap();

    let mut snap = FeatureSnapshot {
        mono_ns: 10_000_000_000,
        target_quote_age_ms: Some(12),
        obi_l1: 0.35,
        obi_l5: 0.22,
        microprice_skew_bps: 0.45,
        spread_bps: 2.0,
        tfi_250ms: 0.40,
        tfi_2s: 0.18,
        tfi_10s: 0.05,
        quote_imb_1s: 0.28,
        trade_lead_200ms: 0.60,
        vol_ewma: 1.8,
        leader_consensus_bps: 1.9,
        spread_ratio_xvenue: 1.15,
        leader_tfi_1s: 0.33,
        funding_rate_bps: Some(1.2),
        mark_vs_mid_bps: Some(0.8),
        fv_dispersion_bps: Some(1.1),
        fv_excess_wire_lag_ms: Some(2.5),
        fv_move_lag_var_bps2: Some(3.0),
        fv_trade_through_active: Some(false),
        leaders: [LeaderFeatureSnapshot::default(); VenueId::COUNT],
    };
    snap.leaders[VenueId::BinanceFutures.as_u8() as usize] = LeaderFeatureSnapshot {
        fresh: true,
        basis_demeaned_bps: 2.3,
        ret_100ms_bps: 1.4,
        ret_500ms_bps: 2.9,
        ret_2s_bps: 4.1,
    };
    snap.leaders[VenueId::BybitLinear.as_u8() as usize] = LeaderFeatureSnapshot {
        fresh: true,
        basis_demeaned_bps: 1.7,
        ret_100ms_bps: 1.1,
        ret_500ms_bps: 2.4,
        ret_2s_bps: 3.6,
    };

    group.bench_function("predict_21_features", |b| {
        b.iter(|| black_box(eval.predict(black_box(&snap))))
    });

    // Warm up full OnlineSignalFeatureTracker (including dedicated feature FV + MidHistory)
    // across 8 venues so we benchmark realistic per-event tracker + snapshot + predict cost.
    let build_warm_tracker = || {
        let mut tracker =
            OnlineSignalFeatureTracker::from_artifact(&artifact, SymbolId(0)).unwrap();
        let mut now_ns = 10_000_000_000u64;
        let base_mid = 97_400 * SCALE;
        let mut seq = 1u64;
        for step in 0..80i64 {
            let drift = ((step % 10) - 5) * 100_000_000;
            for (vi, &venue) in BENCH_VENUES.iter().enumerate() {
                let basis_e8 = (vi as i64) * 20_000_000;
                now_ns += 5_000_000;
                seq += 1;
                let ev = make_bbo_event(venue, base_mid + drift + basis_e8, now_ns, seq);
                tracker.on_event(&ev, now_ns);
            }
            now_ns += 10_000_000;
        }
        (tracker, now_ns, seq)
    };

    group.bench_function("tracker_on_event_8_venues", |b| {
        let (mut tracker, mut now_ns, mut seq) = build_warm_tracker();
        let base_mid = 97_400 * SCALE;
        let mut idx = 0usize;
        b.iter(|| {
            now_ns += 2_000_000;
            seq += 1;
            let venue = BENCH_VENUES[idx % BENCH_VENUES.len()];
            idx += 1;
            let jitter = ((seq & 7) as i64 - 3) * 10_000_000;
            let ev = make_bbo_event(venue, base_mid + jitter, now_ns, seq);
            tracker.on_event(black_box(&ev), black_box(now_ns));
            black_box(now_ns)
        });
    });

    group.bench_function("tracker_snapshot_and_predict_8_venues", |b| {
        let (mut tracker, mut now_ns, mut seq) = build_warm_tracker();
        let base_mid = 97_400 * SCALE;
        let mut idx = 0usize;
        b.iter(|| {
            now_ns += 2_000_000;
            seq += 1;
            let venue = BENCH_VENUES[idx % BENCH_VENUES.len()];
            idx += 1;
            let jitter = ((seq & 7) as i64 - 3) * 10_000_000;
            let ev = make_bbo_event(venue, base_mid + jitter, now_ns, seq);
            tracker.on_event(black_box(&ev), black_box(now_ns));
            let s = tracker.snapshot(black_box(now_ns)).unwrap();
            black_box(eval.predict(black_box(&s)))
        });
    });

    group.finish();
}

criterion_group!(
    benches,
    bench_rls,
    bench_rolling_ols,
    bench_fair_value,
    bench_feature_extractor,
    bench_stacked_signal_evaluator
);
criterion_main!(benches);
