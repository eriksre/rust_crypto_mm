use mm_core::{EventTimings, MarketEvent, NormalizedEvent, SCALE, Side, SymbolId, VenueId};
use mm_pricing::{
    SignalMineReport, SignalMiner, SignalMinerConfig, SignalMinerError,
};

const NS_PER_MS: i64 = 1_000_000;
const BASE_WALL_NS: i64 = 1_796_800_000_000_000_000;
const BTC: SymbolId = SymbolId(0);

/// Simple deterministic xorshift64* PRNG + Box-Muller Gaussian generator for reproducible tests.
struct DetRng {
    state: u64,
}

impl DetRng {
    fn new(seed: u64) -> Self {
        Self { state: seed.max(1) }
    }

    fn next_u64(&mut self) -> u64 {
        let mut x = self.state;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.state = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    /// Uniform in `(0, 1)`.
    fn next_f64(&mut self) -> f64 {
        let u = (self.next_u64() >> 11) as f64 / ((1u64 << 53) as f64);
        u.clamp(1e-12, 1.0 - 1e-12)
    }

    /// Standard normal `N(0, 1)`.
    fn next_normal(&mut self) -> f64 {
        let u1 = self.next_f64();
        let u2 = self.next_f64();
        (-2.0 * u1.ln()).sqrt() * (2.0 * std::f64::consts::PI * u2).cos()
    }
}

fn make_bbo(
    venue: VenueId,
    ts_ns: i64,
    seq: u64,
    mid_e8: i64,
    half_spread_e8: i64,
    bid_qty_e8: i64,
    ask_qty_e8: i64,
) -> NormalizedEvent {
    let bid_px = (mid_e8 - half_spread_e8).max(1);
    let ask_px = (mid_e8 + half_spread_e8).max(bid_px);
    NormalizedEvent {
        venue,
        symbol: BTC,
        seq,
        timings: EventTimings {
            exchange_ts_ns: ts_ns - 2 * NS_PER_MS,
            wire_recv_mono_ns: (ts_ns - BASE_WALL_NS).max(1) as u64,
            wire_recv_wall_ns: ts_ns,
            parsed_mono_ns: (ts_ns - BASE_WALL_NS).max(1) as u64 + 100,
            deduped_mono_ns: (ts_ns - BASE_WALL_NS).max(1) as u64 + 120,
            winner_conn_id: 0,
        },
        payload: MarketEvent::Bbo {
            bid_px,
            bid_qty: bid_qty_e8,
            ask_px,
            ask_qty: ask_qty_e8,
        },
    }
}

fn make_trade(
    venue: VenueId,
    ts_ns: i64,
    seq: u64,
    price_e8: i64,
    qty_e8: i64,
    aggressor_side: Side,
) -> NormalizedEvent {
    NormalizedEvent {
        venue,
        symbol: BTC,
        seq,
        timings: EventTimings {
            exchange_ts_ns: ts_ns - 2 * NS_PER_MS,
            wire_recv_mono_ns: (ts_ns - BASE_WALL_NS).max(1) as u64,
            wire_recv_wall_ns: ts_ns,
            parsed_mono_ns: (ts_ns - BASE_WALL_NS).max(1) as u64 + 100,
            deduped_mono_ns: (ts_ns - BASE_WALL_NS).max(1) as u64 + 120,
            winner_conn_id: 0,
        },
        payload: MarketEvent::Trade {
            price: price_e8,
            qty: qty_e8,
            aggressor_side,
            trade_id: seq,
        },
    }
}

/// Generates a multi-venue synthetic stream driven by 3 independent noisy weak signals:
/// - `s1`: target venue L1 orderbook imbalance (`obi_l1`)
/// - `s2`: target venue 250ms trade flow imbalance (`tfi_250ms`)
/// - `s3`: BinanceFutures demeaned basis (`basis_demeaned_binance_futures`) with a +25bps static offset
///
/// Plus pure independent noise on BybitLinear basis and leader trade flow (`leader_tfi_1s`).
///
/// Target forward 250ms return is: `r[t] = 1.5*s1[t] + 1.5*s2[t] + 1.5*s3[t] + 6.5*eps[t]` (bps).
/// Each weak signal has theoretical standalone IC ≈ 0.21, while stacking all 3 orthogonal signals
/// achieves theoretical IC ≈ sqrt(3) * 0.21 ≈ 0.36.
fn generate_planted_weak_signal_stream(steps: usize, seed: u64) -> Vec<NormalizedEvent> {
    let mut rng = DetRng::new(seed);
    let step_ns = 250 * NS_PER_MS;
    let mut events = Vec::with_capacity(steps * 5);

    let mut target_mid_f = 65_000.0_f64;
    let mut seq = 1u64;

    for i in 0..steps {
        let ts = BASE_WALL_NS + (i as i64) * step_ns;

        // 3 independent unit-variance weak signals.
        let s1 = rng.next_normal().clamp(-2.5, 2.5);
        let s2 = rng.next_normal().clamp(-2.5, 2.5);
        let s3 = rng.next_normal().clamp(-2.5, 2.5);

        // Pure independent noise variables (no predictive power for target returns).
        let noise_bybit = rng.next_normal().clamp(-2.5, 2.5);
        let noise_leader_tfi = rng.next_normal().clamp(-2.5, 2.5);
        let noise_spread = rng.next_normal().clamp(-1.5, 1.5);
        let eps = rng.next_normal();

        let target_mid_e8 = (target_mid_f * (SCALE as f64)).round() as i64;
        // Mildly varying spread unrelated to return direction.
        let half_spread_bps = (2.0 + 0.3 * noise_spread).max(0.5);
        let half_spread_e8 =
            ((target_mid_f * half_spread_bps / 10_000.0) * (SCALE as f64)).round() as i64;

        // Signal 1: target L1 OBI in [-0.85, +0.85] monotonically driven by s1.
        let obi = (s1 / 3.0).clamp(-0.85, 0.85);
        let bid_qty_e8 = ((10.0 * (1.0 + obi)) * (SCALE as f64)).round() as i64;
        let ask_qty_e8 = ((10.0 * (1.0 - obi)) * (SCALE as f64)).round() as i64;

        events.push(make_bbo(
            VenueId::GateFutures,
            ts,
            seq,
            target_mid_e8,
            half_spread_e8.max(1),
            bid_qty_e8.max(1),
            ask_qty_e8.max(1),
        ));
        seq += 1;

        // Signal 2: target trade flow imbalance driven by s2 (buy + sell pair right at ts so
        // 250ms TFI cleanly encodes s2 without lagging behind).
        let buy_frac = (0.5 + 0.18 * s2).clamp(0.05, 0.95);
        let total_trd_qty = 20.0;
        let buy_qty_e8 = ((total_trd_qty * buy_frac) * (SCALE as f64)).round() as i64;
        let sell_qty_e8 = ((total_trd_qty * (1.0 - buy_frac)) * (SCALE as f64)).round() as i64;
        events.push(make_trade(
            VenueId::GateFutures,
            ts,
            seq,
            target_mid_e8,
            buy_qty_e8.max(1),
            Side::Bid,
        ));
        seq += 1;
        events.push(make_trade(
            VenueId::GateFutures,
            ts,
            seq,
            target_mid_e8,
            sell_qty_e8.max(1),
            Side::Ask,
        ));
        seq += 1;

        // Signal 3: BinanceFutures mid = target_mid * (1 + (+25 bps static basis + 2.5*s3) / 10_000).
        let binance_mid_f = target_mid_f * (1.0 + (25.0 + 2.5 * s3) / 10_000.0);
        let binance_mid_e8 = (binance_mid_f * (SCALE as f64)).round() as i64;
        let binance_half_spread_e8 =
            ((binance_mid_f * (2.0 + 0.3 * rng.next_normal().clamp(-1.5, 1.5)).max(0.5) / 10_000.0)
                * (SCALE as f64))
                .round() as i64;
        events.push(make_bbo(
            VenueId::BinanceFutures,
            ts,
            seq,
            binance_mid_e8,
            binance_half_spread_e8.max(1),
            10 * SCALE,
            10 * SCALE,
        ));
        seq += 1;

        // Pure noise leader: BybitLinear mid with static -15 bps offset + pure noise (zero alpha).
        let bybit_mid_f = target_mid_f * (1.0 + (-15.0 + 3.0 * noise_bybit) / 10_000.0);
        let bybit_mid_e8 = (bybit_mid_f * (SCALE as f64)).round() as i64;
        let bybit_half_spread_e8 =
            ((bybit_mid_f * (2.0 + 0.3 * rng.next_normal().clamp(-1.5, 1.5)).max(0.5) / 10_000.0)
                * (SCALE as f64))
                .round() as i64;
        events.push(make_bbo(
            VenueId::BybitLinear,
            ts,
            seq,
            bybit_mid_e8,
            bybit_half_spread_e8.max(1),
            10 * SCALE,
            10 * SCALE,
        ));
        seq += 1;

        // Pure noise leader trade flow on BybitLinear.
        let l_side = if noise_leader_tfi >= 0.0 {
            Side::Bid
        } else {
            Side::Ask
        };
        let l_qty_e8 = ((1.0 + noise_leader_tfi.abs() * 5.0) * (SCALE as f64)).round() as i64;
        events.push(make_trade(
            VenueId::BybitLinear,
            ts,
            seq,
            bybit_mid_e8,
            l_qty_e8.max(1),
            l_side,
        ));
        seq += 1;

        // Evolve next step's target mid strictly from current signals (s1, s2, s3) + noise eps.
        let next_ret_bps = 1.5 * s1 + 1.5 * s2 + 1.5 * s3 + 6.5 * eps;
        target_mid_f *= 1.0 + next_ret_bps / 10_000.0;
    }

    events
}

#[test]
fn planted_weak_signals_stack_above_best_single_and_reject_noise() {
    // 1_600 steps * 250ms = 400s -> ~790 train, ~395 val, ~395 test samples.
    let events = generate_planted_weak_signal_stream(1_600, 0x00C0_FFEE_2026);

    let mut cfg = SignalMinerConfig::new(VenueId::GateFutures, BTC);
    cfg.sample_ms = 250;
    cfg.horizons_ms = vec![250, 500, 1_000];
    cfg.embargo_ms = Some(1_000);
    cfg.min_greedy_ic_lift = 0.01;

    let mut miner = SignalMiner::new(cfg).expect("valid miner config");
    for ev in &events {
        miner.on_event(ev);
    }
    let report = miner.finalize().expect("signal mine report");

    let h250 = report.horizon(250).expect("250ms horizon report");

    // (a) Each of the 3 planted independent weak signals has positive standalone OOS IC.
    let find_ic = |name: &str| -> f64 {
        h250.leaderboard
            .iter()
            .find(|s| s.name == name)
            .unwrap_or_else(|| panic!("missing signal '{name}' in leaderboard"))
            .test
            .pearson_ic
    };

    let ic_obi = find_ic("obi_l1");
    let ic_tfi = find_ic("tfi_250ms");
    let ic_basis = find_ic("basis_demeaned_binance_futures");
    let ic_noise_bybit = find_ic("basis_demeaned_bybit_linear");
    let ic_noise_leader_tfi = find_ic("leader_tfi_1s");

    assert!(
        ic_obi > 0.08,
        "expected positive OOS IC for planted obi_l1, got {ic_obi:.4}"
    );
    assert!(
        ic_tfi > 0.08,
        "expected positive OOS IC for planted tfi_250ms, got {ic_tfi:.4}"
    );
    assert!(
        ic_basis > 0.08,
        "expected positive OOS IC for planted basis_demeaned_binance_futures, got {ic_basis:.4}"
    );

    // Verify online rolling de-meaning removed the +25 bps static BinanceFutures basis offset.
    let binance_meta = report
        .signals
        .iter()
        .find(|s| s.name == "basis_demeaned_binance_futures")
        .expect("binance basis metadata");
    assert!(
        binance_meta.train_mean.abs() < 2.0,
        "expected demeaned basis mean near 0 (not +25bps), got {:.3}",
        binance_meta.train_mean
    );

    // (b) Both Ridge and Greedy stacked ensembles meaningfully beat the best individual signal OOS.
    let best_single_ic = h250.best_single_signal.test.pearson_ic;
    assert!(
        h250.ridge.test.pearson_ic > best_single_ic + 0.04,
        "expected Ridge stacked OOS IC ({:.4}) to meaningfully exceed best single '{}' ({:.4})",
        h250.ridge.test.pearson_ic,
        h250.best_single_signal.name,
        best_single_ic
    );
    assert!(
        h250.greedy.ensemble.test.pearson_ic > best_single_ic + 0.04,
        "expected Greedy stacked OOS IC ({:.4}) to meaningfully exceed best single '{}' ({:.4})",
        h250.greedy.ensemble.test.pearson_ic,
        h250.best_single_signal.name,
        best_single_ic
    );
    assert!(
        h250.stacking_lift_ic > 0.04,
        "expected positive stacking_lift_ic > 0.04, got {:.4}",
        h250.stacking_lift_ic
    );
    assert!(
        h250.stacking_oos_tstat > 2.5,
        "expected statistically significant stacked OOS NW t-stat > 2.5, got {:.2}",
        h250.stacking_oos_tstat
    );
    assert!(
        h250.greedy.steps.len() >= 3,
        "expected greedy forward selection to stack at least the 3 orthogonal weak signals, got {} steps: {:?}",
        h250.greedy.steps.len(),
        h250.greedy
            .steps
            .iter()
            .map(|s| &s.feature_name)
            .collect::<Vec<_>>()
    );

    // (c) Pure noise signals have near-zero OOS IC and are rejected by greedy selection.
    assert!(
        ic_noise_bybit.abs() < 0.15,
        "expected near-zero OOS IC for noise basis_demeaned_bybit_linear, got {ic_noise_bybit:.4}"
    );
    assert!(
        ic_noise_leader_tfi.abs() < 0.15,
        "expected near-zero OOS IC for noise leader_tfi_1s, got {ic_noise_leader_tfi:.4}"
    );
    let greedy_selected: Vec<&str> = h250
        .greedy
        .steps
        .iter()
        .map(|s| s.feature_name.as_str())
        .collect();
    assert!(
        !greedy_selected.contains(&"basis_demeaned_bybit_linear"),
        "pure noise feature basis_demeaned_bybit_linear should be rejected by greedy selection, got {:?}",
        greedy_selected
    );
    assert!(
        !greedy_selected.contains(&"leader_tfi_1s"),
        "pure noise feature leader_tfi_1s should be rejected by greedy selection, got {:?}",
        greedy_selected
    );

    // Verify verdict reflects stacking lift and target venue fee schedule.
    assert!(report.verdict.stacking_helps);
    assert_eq!(
        report.maker_fee_bps,
        VenueId::GateFutures.default_retail_fees().maker_bps
    );
    assert_eq!(
        report.taker_fee_bps,
        VenueId::GateFutures.default_retail_fees().taker_bps
    );
}

#[test]
fn zero_lookahead_and_embargo_invariants_are_bit_identical_under_future_mutation() {
    let base_events = generate_planted_weak_signal_stream(600, 0xBEEF_4242);

    let make_cfg = || {
        let mut cfg = SignalMinerConfig::new(VenueId::GateFutures, BTC);
        cfg.sample_ms = 250;
        cfg.horizons_ms = vec![250, 1_000];
        cfg.embargo_ms = Some(1_000);
        cfg
    };

    let run = |events: &[NormalizedEvent]| -> SignalMineReport {
        let mut miner = SignalMiner::new(make_cfg()).expect("valid config");
        for ev in events {
            miner.on_event(ev);
        }
        miner.finalize().expect("finalize report")
    };

    let orig = run(&base_events);

    // Verify strict embargo separation >= 1000ms between split boundaries.
    let embargo_ns = (orig.embargo_ms as i64) * NS_PER_MS;
    assert!(
        orig.splits.val_start_ns - orig.splits.train_end_ns >= embargo_ns,
        "train->val embargo violated: gap={}ns < {}ns",
        orig.splits.val_start_ns - orig.splits.train_end_ns,
        embargo_ns
    );
    assert!(
        orig.splits.test_start_ns - orig.splits.val_end_ns >= embargo_ns,
        "val->test embargo violated: gap={}ns < {}ns",
        orig.splits.test_start_ns - orig.splits.val_end_ns,
        embargo_ns
    );
    assert!(
        orig.diagnostics.dropped_tail_samples > 0,
        "tail samples extending past recording end must be dropped, not forward-filled"
    );

    // Mutation 1: Massively perturb ALL ticks at or after the Val/Test boundary (`test_start_ns`).
    // Every Train & Validation statistic, standardization, ridge lambda, ridge weights, and greedy
    // selection decision must be BIT-IDENTICAL.
    let mut mutated_test = base_events.clone();
    let test_cut = orig.splits.test_start_ns;
    for (idx, ev) in mutated_test.iter_mut().enumerate() {
        if ev.timings.wire_recv_wall_ns >= test_cut {
            match &mut ev.payload {
                MarketEvent::Bbo {
                    bid_px,
                    bid_qty,
                    ask_px,
                    ask_qty,
                } => {
                    let shock = if idx % 2 == 0 { 1.35 } else { 0.72 };
                    *bid_px = ((*bid_px as f64) * shock) as i64;
                    *ask_px = (*bid_px + 50 * SCALE).max(*bid_px);
                    *bid_qty = if idx % 3 == 0 { 500 * SCALE } else { 2 * SCALE };
                    *ask_qty = if idx % 3 == 0 { SCALE } else { 400 * SCALE };
                }
                MarketEvent::Trade {
                    price,
                    qty,
                    aggressor_side,
                    ..
                } => {
                    *price = ((*price as f64) * 1.2) as i64;
                    *qty = 999 * SCALE;
                    *aggressor_side = match *aggressor_side {
                        Side::Bid => Side::Ask,
                        Side::Ask => Side::Bid,
                    };
                }
                _ => {}
            }
        }
    }

    let after_test_mut = run(&mutated_test);

    assert_eq!(orig.splits.train_samples, after_test_mut.splits.train_samples);
    assert_eq!(orig.splits.val_samples, after_test_mut.splits.val_samples);
    assert_eq!(orig.splits.train_start_ns, after_test_mut.splits.train_start_ns);
    assert_eq!(orig.splits.train_end_ns, after_test_mut.splits.train_end_ns);
    assert_eq!(orig.splits.val_start_ns, after_test_mut.splits.val_start_ns);
    assert_eq!(orig.splits.val_end_ns, after_test_mut.splits.val_end_ns);

    // Train standardization is bit-identical.
    assert_eq!(orig.signals.len(), after_test_mut.signals.len());
    for (a, b) in orig.signals.iter().zip(after_test_mut.signals.iter()) {
        assert_eq!(a.name, b.name);
        assert_eq!(a.train_mean.to_bits(), b.train_mean.to_bits());
        assert_eq!(a.train_std.to_bits(), b.train_std.to_bits());
        assert_eq!(a.constant_in_train, b.constant_in_train);
    }

    // Train/Val metrics, selected lambdas, fitted weights, and greedy selection are bit-identical.
    for (ha, hb) in orig.horizons.iter().zip(after_test_mut.horizons.iter()) {
        assert_eq!(ha.horizon_ms, hb.horizon_ms);
        for (sa, sb) in ha.leaderboard.iter().zip(hb.leaderboard.iter()) {
            assert_eq!(sa.name, sb.name);
            assert_eq!(sa.train.pearson_ic.to_bits(), sb.train.pearson_ic.to_bits());
            assert_eq!(sa.train.nw_tstat.to_bits(), sb.train.nw_tstat.to_bits());
            assert_eq!(sa.val.pearson_ic.to_bits(), sb.val.pearson_ic.to_bits());
            assert_eq!(sa.val.spearman_ic.to_bits(), sb.val.spearman_ic.to_bits());
            assert_eq!(sa.val.nw_tstat.to_bits(), sb.val.nw_tstat.to_bits());
            assert_eq!(sa.val.hit_rate.to_bits(), sb.val.hit_rate.to_bits());
        }

        assert_eq!(ha.best_single_signal.name, hb.best_single_signal.name);
        assert_eq!(
            ha.best_single_signal.train_beta.to_bits(),
            hb.best_single_signal.train_beta.to_bits()
        );
        assert_eq!(
            ha.ridge.chosen_lambda.to_bits(),
            hb.ridge.chosen_lambda.to_bits()
        );
        assert_eq!(ha.ridge.intercept.to_bits(), hb.ridge.intercept.to_bits());
        assert_eq!(
            ha.ridge.feature_weights.len(),
            hb.ridge.feature_weights.len()
        );
        for (wa, wb) in ha
            .ridge
            .feature_weights
            .iter()
            .zip(hb.ridge.feature_weights.iter())
        {
            assert_eq!(wa.name, wb.name);
            assert_eq!(wa.weight.to_bits(), wb.weight.to_bits());
        }

        assert_eq!(ha.greedy.steps.len(), hb.greedy.steps.len());
        for (ga, gb) in ha.greedy.steps.iter().zip(hb.greedy.steps.iter()) {
            assert_eq!(ga.feature_name, gb.feature_name);
            assert_eq!(
                ga.max_abs_corr_with_selected.to_bits(),
                gb.max_abs_corr_with_selected.to_bits()
            );
            assert_eq!(ga.chosen_lambda.to_bits(), gb.chosen_lambda.to_bits());
            assert_eq!(ga.val_ic.to_bits(), gb.val_ic.to_bits());
            assert_eq!(ga.val_delta_ic.to_bits(), gb.val_delta_ic.to_bits());
        }
        assert_eq!(
            ha.greedy.ensemble.feature_weights.len(),
            hb.greedy.ensemble.feature_weights.len()
        );
        for (wa, wb) in ha
            .greedy
            .ensemble
            .feature_weights
            .iter()
            .zip(hb.greedy.ensemble.feature_weights.iter())
        {
            assert_eq!(wa.name, wb.name);
            assert_eq!(wa.weight.to_bits(), wb.weight.to_bits());
        }
    }

    // Confirm the mutation actually affected OOS Test (sanity check that mutation was non-trivial).
    assert_ne!(
        orig.horizons[0].ridge.test.pearson_ic.to_bits(),
        after_test_mut.horizons[0].ridge.test.pearson_ic.to_bits()
    );

    // Mutation 2: Perturb ALL ticks at or after the Train/Val boundary (`val_start_ns`).
    // Every Train statistic & correlation pair must remain BIT-IDENTICAL.
    let mut mutated_val = base_events.clone();
    let val_cut = orig.splits.val_start_ns;
    for (idx, ev) in mutated_val.iter_mut().enumerate() {
        if ev.timings.wire_recv_wall_ns >= val_cut
            && let MarketEvent::Bbo {
                bid_px,
                ask_px,
                bid_qty,
                ask_qty,
                ..
            } = &mut ev.payload
        {
            let factor = if idx % 2 == 0 { 1.15 } else { 0.88 };
            *bid_px = ((*bid_px as f64) * factor) as i64;
            *ask_px = (*bid_px + 20 * SCALE).max(*bid_px);
            *bid_qty = 100 * SCALE;
            *ask_qty = SCALE;
        }
    }

    let after_val_mut = run(&mutated_val);
    assert_eq!(orig.splits.train_samples, after_val_mut.splits.train_samples);
    for (a, b) in orig.signals.iter().zip(after_val_mut.signals.iter()) {
        assert_eq!(a.train_mean.to_bits(), b.train_mean.to_bits());
        assert_eq!(a.train_std.to_bits(), b.train_std.to_bits());
        assert_eq!(a.constant_in_train, b.constant_in_train);
    }
    for (ha, hb) in orig.horizons.iter().zip(after_val_mut.horizons.iter()) {
        for sa in &ha.leaderboard {
            let sb = hb
                .leaderboard
                .iter()
                .find(|s| s.name == sa.name)
                .expect("matching signal");
            assert_eq!(sa.train.pearson_ic.to_bits(), sb.train.pearson_ic.to_bits());
            assert_eq!(sa.train.spearman_ic.to_bits(), sb.train.spearman_ic.to_bits());
            assert_eq!(sa.train.nw_tstat.to_bits(), sb.train.nw_tstat.to_bits());
            assert_eq!(sa.train.hit_rate.to_bits(), sb.train.hit_rate.to_bits());
        }
    }
    assert_eq!(orig.top_correlated_pairs.len(), after_val_mut.top_correlated_pairs.len());
    for (pa, pb) in orig
        .top_correlated_pairs
        .iter()
        .zip(after_val_mut.top_correlated_pairs.iter())
    {
        assert_eq!(pa.feature_a, pb.feature_a);
        assert_eq!(pa.feature_b, pb.feature_b);
        assert_eq!(pa.train_corr.to_bits(), pb.train_corr.to_bits());
    }
}

#[test]
fn handles_constant_features_bad_ticks_and_is_deterministically_repeatable() {
    let mut rng = DetRng::new(0x1234_5678);
    let step_ns = 250 * NS_PER_MS;
    let mut events = Vec::new();
    let mut mid_f = 3_000.0_f64;

    // Emit ONLY target BBO with fixed 2bps spread and NO trades (so all TFI, trade_lead,
    // and cross-venue features are strictly constant in Train!).
    for i in 0..320 {
        let ts = BASE_WALL_NS + (i as i64) * step_ns;
        let s1 = rng.next_normal().clamp(-2.0, 2.0);
        let mid_e8 = (mid_f * (SCALE as f64)).round() as i64;
        let half_spread_e8 = ((mid_f * 0.0001) * (SCALE as f64)).round() as i64;
        let obi = (s1 / 2.5).clamp(-0.8, 0.8);
        let bid_q = ((10.0 * (1.0 + obi)) * (SCALE as f64)).round() as i64;
        let ask_q = ((10.0 * (1.0 - obi)) * (SCALE as f64)).round() as i64;

        events.push(make_bbo(
            VenueId::Lighter,
            ts,
            (i as u64) + 1,
            mid_e8,
            half_spread_e8.max(1),
            bid_q.max(1),
            ask_q.max(1),
        ));

        // Periodically inject invalid/crossed/negative and out-of-order ticks to verify safety.
        if i == 25 {
            // Crossed book (bid > ask)
            let mut bad = make_bbo(
                VenueId::Lighter,
                ts + 5 * NS_PER_MS,
                99_001,
                mid_e8,
                half_spread_e8.max(1),
                10 * SCALE,
                10 * SCALE,
            );
            if let MarketEvent::Bbo { bid_px, ask_px, .. } = &mut bad.payload {
                *bid_px = *ask_px + 100;
            }
            events.push(bad);
        }
        if i == 50 {
            // Out-of-order timestamp
            events.push(make_bbo(
                VenueId::Lighter,
                ts - 500 * NS_PER_MS,
                99_002,
                mid_e8,
                half_spread_e8.max(1),
                10 * SCALE,
                10 * SCALE,
            ));
        }

        mid_f *= 1.0 + (1.5 * s1 + 3.0 * rng.next_normal()) / 10_000.0;
    }

    let build_and_run = || {
        let mut cfg = SignalMinerConfig::new(VenueId::Lighter, BTC);
        cfg.sample_ms = 250;
        cfg.horizons_ms = vec![250, 500];
        cfg.embargo_ms = Some(500);
        let mut miner = SignalMiner::new(cfg).expect("valid config");
        for ev in &events {
            miner.on_event(ev);
        }
        miner.finalize().expect("finalize report")
    };

    let report_a = build_and_run();
    let report_b = build_and_run();

    // Deterministic repeatability across runs.
    assert_eq!(report_a, report_b);
    let json_a = report_a.to_json_pretty().expect("serialize report");
    let json_b = report_b.to_json_pretty().expect("serialize report");
    assert_eq!(json_a, json_b);

    // JSON round-trip & no NaN/Inf anywhere.
    let parsed: SignalMineReport = serde_json::from_str(&json_a).expect("deserialize report");
    assert_eq!(parsed.target_venue, VenueId::Lighter);
    assert_eq!(parsed.maker_fee_bps, 0.0);
    assert_eq!(parsed.taker_fee_bps, 0.0);

    // Corrupted and out-of-order events were counted and safely rejected.
    assert!(report_a.diagnostics.rejected_events >= 1);
    assert!(report_a.diagnostics.out_of_order_events >= 1);

    // Constant trade/cross-venue features are marked constant_in_train and excluded from weights.
    for const_name in [
        "tfi_250ms",
        "tfi_2s",
        "tfi_10s",
        "trade_lead_200ms",
        "leader_consensus_bps",
        "leader_tfi_1s",
    ] {
        let meta = report_a
            .signals
            .iter()
            .find(|s| s.name == const_name)
            .unwrap_or_else(|| panic!("missing metadata for {const_name}"));
        assert!(meta.constant_in_train, "{const_name} should be constant_in_train");
        assert_eq!(meta.train_std, 0.0);

        let h250 = report_a.horizon(250).unwrap();
        let st = h250
            .leaderboard
            .iter()
            .find(|s| s.name == const_name)
            .unwrap();
        assert_eq!(st.test.pearson_ic, 0.0);
        assert_eq!(st.test.nw_tstat, 0.0);
        assert!(
            !h250.ridge.feature_weights.iter().any(|w| w.name == const_name),
            "constant feature {const_name} must not appear in ridge weights"
        );
    }

    // All reported floats are finite and Display table renders all key sections.
    for h in &report_a.horizons {
        assert!(h.stacking_lift_ic.is_finite());
        assert!(h.stacking_oos_tstat.is_finite());
        assert!(h.ridge.test.pearson_ic.is_finite());
        assert!(h.ridge.test.spearman_ic.is_finite());
        assert!(h.ridge.test.nw_tstat.is_finite());
        assert!(h.greedy.ensemble.test.pearson_ic.is_finite());
    }
    let rendered = report_a.to_string();
    assert!(rendered.contains("Standalone Signal Leaderboard"));
    assert!(rendered.contains("Stacking Comparison"));
    assert!(rendered.contains("OOS Test IC Decay Matrix"));
    assert!(rendered.contains("=== Verdict ==="));
}

#[test]
fn fails_loudly_on_invalid_configs_insufficient_data_and_all_constant_features() {
    // 1. Embargo smaller than max horizon fails loudly.
    let mut bad_embargo = SignalMinerConfig::new(VenueId::GateFutures, BTC);
    bad_embargo.horizons_ms = vec![100, 5_000];
    bad_embargo.embargo_ms = Some(1_000);
    assert!(matches!(
        SignalMiner::new(bad_embargo),
        Err(SignalMinerError::EmbargoTooSmall {
            embargo_ms: 1_000,
            max_horizon_ms: 5_000
        })
    ));

    // 2. Invalid split fractions fail loudly.
    let mut bad_splits = SignalMinerConfig::new(VenueId::GateFutures, BTC);
    bad_splits.train_frac = 0.7;
    bad_splits.val_frac = 0.3;
    assert!(matches!(
        SignalMiner::new(bad_splits),
        Err(SignalMinerError::InvalidSplitFractions { .. })
    ));

    // 3. Empty stream fails loudly with NoMaturedSamples.
    let cfg = SignalMinerConfig::new(VenueId::GateFutures, BTC);
    let miner = SignalMiner::new(cfg).expect("valid config");
    assert!(matches!(
        miner.finalize(),
        Err(SignalMinerError::NoMaturedSamples { total_samples: 0, .. })
    ));

    // 4. Short recording with insufficient span for 2x embargo fails loudly.
    let mut short_cfg = SignalMinerConfig::new(VenueId::GateFutures, BTC);
    short_cfg.sample_ms = 250;
    short_cfg.horizons_ms = vec![5_000];
    short_cfg.embargo_ms = Some(5_000);
    let mut short_miner = SignalMiner::new(short_cfg).expect("valid config");
    for i in 0..40 {
        let ts = BASE_WALL_NS + i * 250 * NS_PER_MS;
        short_miner.on_event(&make_bbo(
            VenueId::GateFutures,
            ts,
            (i + 1) as u64,
            65_000 * SCALE,
            10 * SCALE,
            5 * SCALE,
            5 * SCALE,
        ));
    }
    assert!(matches!(
        short_miner.finalize(),
        Err(SignalMinerError::RecordingTooShort { .. })
    ));

    // 5. All-constant flat stream fails loudly with NoActiveFeatures.
    let mut flat_cfg = SignalMinerConfig::new(VenueId::GateFutures, BTC);
    flat_cfg.sample_ms = 250;
    flat_cfg.horizons_ms = vec![250];
    flat_cfg.embargo_ms = Some(250);
    let mut flat_miner = SignalMiner::new(flat_cfg).expect("valid config");
    for i in 0..200 {
        let ts = BASE_WALL_NS + i * 250 * NS_PER_MS;
        flat_miner.on_event(&make_bbo(
            VenueId::GateFutures,
            ts,
            (i + 1) as u64,
            65_000 * SCALE,
            10 * SCALE,
            5 * SCALE,
            5 * SCALE,
        ));
    }
    assert!(matches!(
        flat_miner.finalize(),
        Err(SignalMinerError::NoActiveFeatures)
    ));
}
