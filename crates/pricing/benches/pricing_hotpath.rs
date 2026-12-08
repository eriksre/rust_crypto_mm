use criterion::{Criterion, black_box, criterion_group, criterion_main};
use mm_core::{EventTimings, MarketEvent, NormalizedEvent, SCALE, SymbolId, VenueId};
use mm_pricing::{FairValueConfig, FairValueEstimator, RankOneForgettingOls, RollingOls};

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

    group.finish();
}

criterion_group!(benches, bench_rls, bench_rolling_ols, bench_fair_value);
criterion_main!(benches);
