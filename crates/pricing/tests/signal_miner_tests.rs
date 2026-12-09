use mm_core::{
    BookLevel, EventTimings, MarketEvent, NormalizedEvent, SCALE, Side, SymbolId, VenueId,
};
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

    // IC decay matrix row ordering is ranked strictly by peak |Validation IC|, so mutating Test
    // must leave row order bit-identical.
    assert_eq!(orig.ic_decay_matrix.len(), after_test_mut.ic_decay_matrix.len());
    for (ra, rb) in orig
        .ic_decay_matrix
        .iter()
        .zip(after_test_mut.ic_decay_matrix.iter())
    {
        assert_eq!(ra.name, rb.name);
        for (pa, pb) in ra.points.iter().zip(rb.points.iter()) {
            assert_eq!(pa.horizon_ms, pb.horizon_ms);
            assert_eq!(pa.val_ic.to_bits(), pb.val_ic.to_bits());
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

    // Corrupted events were rejected and out-of-order events were causally clamped (not dropped).
    assert!(report_a.diagnostics.rejected_events >= 1);
    assert!(report_a.diagnostics.ooo_clamped_events >= 1);
    assert!(report_a.diagnostics.max_ooo_inversion_ms >= 500);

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

fn make_book_snapshot(
    venue: VenueId,
    ts_ns: i64,
    seq: u64,
    bids: Vec<BookLevel>,
    asks: Vec<BookLevel>,
) -> NormalizedEvent {
    NormalizedEvent {
        venue,
        symbol: BTC,
        seq,
        timings: EventTimings {
            exchange_ts_ns: ts_ns - NS_PER_MS,
            wire_recv_mono_ns: (ts_ns - BASE_WALL_NS).max(1) as u64,
            wire_recv_wall_ns: ts_ns,
            parsed_mono_ns: (ts_ns - BASE_WALL_NS).max(1) as u64 + 50,
            deduped_mono_ns: (ts_ns - BASE_WALL_NS).max(1) as u64 + 60,
            winner_conn_id: 0,
        },
        payload: MarketEvent::BookSnapshot { bids, asks },
    }
}

fn make_book_delta(
    venue: VenueId,
    ts_ns: i64,
    seq: u64,
    side: Side,
    price: i64,
    qty: i64,
) -> NormalizedEvent {
    NormalizedEvent {
        venue,
        symbol: BTC,
        seq,
        timings: EventTimings {
            exchange_ts_ns: ts_ns - NS_PER_MS,
            wire_recv_mono_ns: (ts_ns - BASE_WALL_NS).max(1) as u64,
            wire_recv_wall_ns: ts_ns,
            parsed_mono_ns: (ts_ns - BASE_WALL_NS).max(1) as u64 + 50,
            deduped_mono_ns: (ts_ns - BASE_WALL_NS).max(1) as u64 + 60,
            winner_conn_id: 0,
        },
        payload: MarketEvent::BookDelta {
            side,
            price,
            qty,
            is_last_in_batch: true,
        },
    }
}

#[test]
fn h1_out_of_order_book_deltas_are_clamped_not_dropped_preserving_l2book() {
    // Regression test for H1: multi-connection racing can deliver a slightly earlier-stamped
    // book delta (removing an old top bid) right after a lower ask arrives. Dropping that late
    // delta would leave L2Book permanently crossed; clamping its timestamp causally to prev_ts
    // keeps L2Book valid and uncorrupted.
    let mut rng = DetRng::new(0x0001_0001_55AA);
    let step_ns = 250 * NS_PER_MS;
    let mut events = Vec::new();
    let mut seq = 1u64;

    let mut bid_px = 65_000 * SCALE;
    let mut ask_px = 65_002 * SCALE;
    events.push(make_book_snapshot(
        VenueId::GateFutures,
        BASE_WALL_NS,
        seq,
        vec![
            BookLevel::new(bid_px, 10 * SCALE),
            BookLevel::new(bid_px - 5 * SCALE, 20 * SCALE),
        ],
        vec![
            BookLevel::new(ask_px, 10 * SCALE),
            BookLevel::new(ask_px + 5 * SCALE, 20 * SCALE),
        ],
    ));
    seq += 1;

    for i in 1..400 {
        let ts = BASE_WALL_NS + (i as i64) * step_ns;
        let s1 = rng.next_normal().clamp(-2.0, 2.0);
        let obi = (s1 / 2.5).clamp(-0.8, 0.8);
        let new_bid_qty = ((10.0 * (1.0 + obi)) * (SCALE as f64)).round() as i64;
        let new_ask_qty = ((10.0 * (1.0 - obi)) * (SCALE as f64)).round() as i64;

        let old_bid = bid_px;
        let old_ask = ask_px;
        // Shift price down every 10th step by posting the new ask FIRST, then delivering the
        // old bid removal with an out-of-order timestamp (ts - 15ms).
        if i % 10 == 0 {
            let new_bid = old_bid - 4 * SCALE;
            let new_ask = old_bid - 2 * SCALE; // Below old_bid -> crosses if old_bid isn't removed!
            events.push(make_book_delta(
                VenueId::GateFutures,
                ts,
                seq,
                Side::Ask,
                old_ask,
                0,
            ));
            seq += 1;
            events.push(make_book_delta(
                VenueId::GateFutures,
                ts,
                seq,
                Side::Ask,
                new_ask,
                new_ask_qty.max(1),
            ));
            seq += 1;
            events.push(make_book_delta(
                VenueId::GateFutures,
                ts,
                seq,
                Side::Bid,
                new_bid,
                new_bid_qty.max(1),
            ));
            seq += 1;
            // Late removal of old_bid (15ms earlier stamp from slower racing connection).
            events.push(make_book_delta(
                VenueId::GateFutures,
                ts - 15 * NS_PER_MS,
                seq,
                Side::Bid,
                old_bid,
                0,
            ));
            seq += 1;
            bid_px = new_bid;
            ask_px = new_ask;
        } else {
            // Normal BBO shift driven by previous step's signal.
            let delta_px = if s1 >= 0.0 { 2 * SCALE } else { -2 * SCALE };
            let new_bid = (old_bid + delta_px).max(1_000 * SCALE);
            let new_ask = new_bid + 2 * SCALE;
            events.push(make_book_delta(
                VenueId::GateFutures,
                ts,
                seq,
                Side::Bid,
                old_bid,
                0,
            ));
            seq += 1;
            events.push(make_book_delta(
                VenueId::GateFutures,
                ts,
                seq,
                Side::Ask,
                old_ask,
                0,
            ));
            seq += 1;
            events.push(make_book_delta(
                VenueId::GateFutures,
                ts,
                seq,
                Side::Bid,
                new_bid,
                new_bid_qty.max(1),
            ));
            seq += 1;
            events.push(make_book_delta(
                VenueId::GateFutures,
                ts,
                seq,
                Side::Ask,
                new_ask,
                new_ask_qty.max(1),
            ));
            seq += 1;
            bid_px = new_bid;
            ask_px = new_ask;
        }
    }

    let mut cfg = SignalMinerConfig::new(VenueId::GateFutures, BTC);
    cfg.sample_ms = 250;
    cfg.horizons_ms = vec![250];
    cfg.embargo_ms = Some(250);
    let mut miner = SignalMiner::new(cfg).expect("valid config");
    for ev in &events {
        miner.on_event(ev);
    }
    let report = miner.finalize().expect("clamped OOO deltas must not corrupt L2Book");

    assert!(
        report.diagnostics.ooo_clamped_events >= 39,
        "expected >=39 clamped OOO deltas, got {}",
        report.diagnostics.ooo_clamped_events
    );
    assert!(
        report.diagnostics.max_ooo_inversion_ms >= 15,
        "expected max_ooo_inversion_ms >= 15, got {}",
        report.diagnostics.max_ooo_inversion_ms
    );
    // Almost all grid samples across the 100s recording should survive (book never stayed crossed).
    assert!(
        report.splits.train_samples + report.splits.val_samples + report.splits.test_samples > 300,
        "L2Book stayed healthy across OOO deltas; got total split samples={}",
        report.splits.train_samples + report.splits.val_samples + report.splits.test_samples
    );
}

#[test]
fn h2_forward_returns_use_in_force_mid_and_drop_stale_gap_targets() {
    // Part A: Sparse quotes every 1000ms with alternating +-50bps moves.
    // For h = 100ms at sample_ms = 250ms, t = 0, 250, 500, 750ms all have due_ts = 100, 350, 600,
    // 850ms < 1000ms, where the in-force mid is UNCHANGED (0 bps return). Only h = 1000ms should
    // observe the +-50bps moves!
    let mut events_sparse = Vec::new();
    let mut mid_e8 = 65_000 * SCALE;
    for i in 0..200 {
        let ts = BASE_WALL_NS + (i as i64) * 1_000 * NS_PER_MS;
        let bid_q = if i % 2 == 0 { 15 * SCALE } else { 5 * SCALE };
        let ask_q = if i % 2 == 0 { 5 * SCALE } else { 15 * SCALE };
        events_sparse.push(make_bbo(
            VenueId::GateFutures,
            ts,
            (i as u64) + 1,
            mid_e8,
            10 * SCALE,
            bid_q,
            ask_q,
        ));
        // Alternate +50bps / -50bps every 1000ms.
        let step = if i % 2 == 0 { 325 * SCALE } else { -325 * SCALE };
        mid_e8 += step;
    }

    let mut cfg = SignalMinerConfig::new(VenueId::GateFutures, BTC);
    cfg.sample_ms = 250;
    cfg.horizons_ms = vec![100, 1_000];
    cfg.embargo_ms = Some(1_000);
    cfg.max_quote_staleness_ms = 2_000;
    let mut miner = SignalMiner::new(cfg).expect("valid config");
    for ev in &events_sparse {
        miner.on_event(ev);
    }
    let report_sparse = miner.finalize().expect("sparse report");
    let h100 = report_sparse.horizon(100).expect("100ms horizon");
    let h1000 = report_sparse.horizon(1_000).expect("1000ms horizon");
    assert!(
        h100.target_test_std_bps < 1e-6,
        "100ms return on 1000ms-spaced quotes must use in-force mid (std=0), got {:.4}bps",
        h100.target_test_std_bps
    );
    assert!(
        h1000.target_test_std_bps > 20.0,
        "1000ms return should capture the +-50bps quote moves, got {:.4}bps",
        h1000.target_test_std_bps
    );

    // Part B: Target reconnect gap (20s gap + 500bps jump) in OOS Test must drop stale forward
    // targets rather than turning a 500ms label into a +500bps multi-second move!
    let mut rng = DetRng::new(0x0002_CAFE);
    let mut events_gap = Vec::new();
    let mut mid_f = 65_000.0_f64;
    let mut ts = BASE_WALL_NS;
    for i in 0..480 {
        if i == 400 {
            // 20-second reconnect gap + massive +500bps price jump.
            ts += 20_000 * NS_PER_MS;
            mid_f *= 1.05;
        } else if i > 0 {
            ts += 250 * NS_PER_MS;
        }
        let s = rng.next_normal().clamp(-2.0, 2.0);
        let obi = (s / 2.5).clamp(-0.8, 0.8);
        let mid_i = (mid_f * (SCALE as f64)).round() as i64;
        events_gap.push(make_bbo(
            VenueId::GateFutures,
            ts,
            (i as u64) + 1,
            mid_i,
            10 * SCALE,
            ((10.0 * (1.0 + obi)) * (SCALE as f64)).round() as i64,
            ((10.0 * (1.0 - obi)) * (SCALE as f64)).round() as i64,
        ));
        mid_f *= 1.0 + (2.0 * rng.next_normal()) / 10_000.0;
    }

    let mut gap_cfg = SignalMinerConfig::new(VenueId::GateFutures, BTC);
    gap_cfg.sample_ms = 250;
    gap_cfg.horizons_ms = vec![500];
    gap_cfg.embargo_ms = Some(500);
    gap_cfg.max_quote_staleness_ms = 2_000;
    let mut gap_miner = SignalMiner::new(gap_cfg).expect("valid gap config");
    for ev in &events_gap {
        gap_miner.on_event(ev);
    }
    let report_gap = gap_miner.finalize().expect("gap report");
    assert!(
        report_gap.diagnostics.dropped_stale_target_samples > 0,
        "expected samples whose t+500ms fell in stale gap to be dropped and counted"
    );
    let h500 = report_gap.horizon(500).expect("500ms horizon");
    assert!(
        h500.target_test_std_bps < 25.0,
        "post-gap +500bps jump must NOT leak into 500ms forward returns; got std={:.3}bps",
        h500.target_test_std_bps
    );
}

#[test]
fn h3_strong_price_drift_does_not_create_fake_edge_or_taker_viability() {
    // Regression test for H3: pure noise features + strong +15bps/step upward drift across
    // Train/Val/Test. With zero-intercept directional edge (sign(w·z)), drift must NOT produce
    // ~100% hit rate, +15bps gross edge, or taker_viable=true.
    let mut rng = DetRng::new(0x0003_D1F7);
    let step_ns = 250 * NS_PER_MS;
    let mut events = Vec::new();
    let mut mid_f = 50_000.0_f64;
    let mut seq = 1u64;

    for i in 0..800 {
        let ts = BASE_WALL_NS + (i as i64) * step_ns;
        let noise_obi = rng.next_normal().clamp(-2.0, 2.0);
        let noise_lead = rng.next_normal().clamp(-2.0, 2.0);
        let mid_e8 = (mid_f * (SCALE as f64)).round() as i64;
        let half_sp = ((mid_f * 0.0001) * (SCALE as f64)).round() as i64;
        let obi = (noise_obi / 3.0).clamp(-0.8, 0.8);
        events.push(make_bbo(
            VenueId::Lighter, // 0 bps fees to make fake drift viability as easy to trigger as possible
            ts,
            seq,
            mid_e8,
            half_sp.max(1),
            ((10.0 * (1.0 + obi)) * (SCALE as f64)).round() as i64,
            ((10.0 * (1.0 - obi)) * (SCALE as f64)).round() as i64,
        ));
        seq += 1;

        let lead_mid = (mid_f * (1.0 + (10.0 + 2.0 * noise_lead) / 10_000.0) * (SCALE as f64))
            .round() as i64;
        events.push(make_bbo(
            VenueId::BinanceFutures,
            ts,
            seq,
            lead_mid,
            half_sp.max(1),
            10 * SCALE,
            10 * SCALE,
        ));
        seq += 1;

        // Strong deterministic +15 bps drift per 250ms + pure noise (zero feature alpha!).
        mid_f *= 1.0 + (15.0 + 3.0 * rng.next_normal()) / 10_000.0;
    }

    let mut cfg = SignalMinerConfig::new(VenueId::Lighter, BTC);
    cfg.sample_ms = 250;
    cfg.horizons_ms = vec![250];
    cfg.embargo_ms = Some(250);
    let mut miner = SignalMiner::new(cfg).expect("valid config");
    for ev in &events {
        miner.on_event(ev);
    }
    let report = miner.finalize().expect("drift report");
    let h250 = report.horizon(250).expect("250ms horizon");

    // Training intercept truly captured the +15bps drift:
    assert!(
        h250.ridge.intercept > 10.0,
        "expected ridge intercept near +15bps drift, got {:.3}",
        h250.ridge.intercept
    );
    // Yet directional hit rate & gross edge on zero-intercept w·z must NOT ride the drift!
    assert!(
        h250.ridge.test.hit_rate < 0.70,
        "zero-intercept hit rate must not inherit drift (~100%), got {:.3}",
        h250.ridge.test.hit_rate
    );
    assert!(
        h250.ridge.test_edge.gross_edge_bps.abs() < 6.0,
        "zero-intercept gross edge must be near 0 (not +15bps drift), got {:.3}bps",
        h250.ridge.test_edge.gross_edge_bps
    );
    assert!(
        !report.verdict.taker_viable,
        "pure noise + drift must NEVER be flagged taker_viable"
    );
}

#[test]
fn m1_overlapping_horizon_excludes_undersampled_horizons_and_fails_when_none_qualify() {
    // ~140s stream at 250ms cadence with 30s embargo -> ~80s usable -> ~160 train / ~80 val / ~80 test.
    let events = generate_planted_weak_signal_stream(560, 0x0041_1234);

    // 1. Mixed horizons: 250ms (req 20) & 500ms (req 20) qualify; 5000ms (req 200) & 30000ms (req 1200)
    //    must be excluded explicitly with reason.
    let mut cfg = SignalMinerConfig::new(VenueId::GateFutures, BTC);
    cfg.sample_ms = 250;
    cfg.horizons_ms = vec![250, 500, 5_000, 30_000];
    let mut miner = SignalMiner::new(cfg).expect("valid config");
    for ev in &events {
        miner.on_event(ev);
    }
    let report = miner.finalize().expect("short horizons should still qualify");

    assert_eq!(report.horizons_ms, vec![250, 500]);
    assert_eq!(report.excluded_horizons.len(), 2);
    assert_eq!(report.excluded_horizons[0].horizon_ms, 5_000);
    assert_eq!(report.excluded_horizons[0].required, 200);
    assert_eq!(report.excluded_horizons[1].horizon_ms, 30_000);
    assert_eq!(report.excluded_horizons[1].required, 1_200);
    assert!(
        report.verdict.primary_horizon_ms == 250 || report.verdict.primary_horizon_ms == 500,
        "excluded long horizon must not become primary verdict horizon"
    );

    // 2. When NO horizon qualifies, finalize() must fail loudly with InsufficientSplitSamples.
    let mut cfg_fail = SignalMinerConfig::new(VenueId::GateFutures, BTC);
    cfg_fail.sample_ms = 250;
    cfg_fail.horizons_ms = vec![30_000];
    let mut miner_fail = SignalMiner::new(cfg_fail).expect("valid config");
    for ev in &events {
        miner_fail.on_event(ev);
    }
    assert!(matches!(
        miner_fail.finalize(),
        Err(SignalMinerError::InsufficientSplitSamples {
            required: 1_200,
            ..
        })
    ));
}

#[test]
fn m2_taker_edge_subtracts_mean_spread_and_fee_overrides_apply() {
    let events = generate_planted_weak_signal_stream(800, 0x0042_ABCD);

    // Invalid non-finite fee overrides must fail loudly.
    let mut bad_fee = SignalMinerConfig::new(VenueId::GateFutures, BTC);
    bad_fee.maker_fee_bps = Some(f64::NAN);
    assert!(matches!(
        SignalMiner::new(bad_fee),
        Err(SignalMinerError::InvalidFeeBps { kind: "maker", .. })
    ));

    // Explicit overrides (including negative maker rebate -0.5bps) propagate into exact edge math.
    let mut cfg = SignalMinerConfig::new(VenueId::GateFutures, BTC);
    cfg.sample_ms = 250;
    cfg.horizons_ms = vec![250];
    cfg.embargo_ms = Some(250);
    cfg.maker_fee_bps = Some(-0.5);
    cfg.taker_fee_bps = Some(3.5);
    let mut miner = SignalMiner::new(cfg).expect("valid config");
    for ev in &events {
        miner.on_event(ev);
    }
    let report = miner.finalize().expect("report with fee overrides");

    assert_eq!(report.maker_fee_bps, -0.5);
    assert_eq!(report.taker_fee_bps, 3.5);

    let h250 = report.horizon(250).expect("250ms horizon");
    let edge = h250.ridge.test_edge;
    // Stream has ~4 bps full spread (half_spread_bps ~= 2.0).
    assert!(
        edge.test_mean_spread_bps > 3.0 && edge.test_mean_spread_bps < 5.0,
        "expected mean target spread ~4 bps, got {:.3}",
        edge.test_mean_spread_bps
    );
    let expected_maker_ub = edge.gross_edge_bps - 2.0 * (-0.5);
    let expected_taker_net = edge.gross_edge_bps - edge.test_mean_spread_bps - 2.0 * 3.5;
    assert!(
        (edge.maker_upper_bound_bps - expected_maker_ub).abs() < 1e-9,
        "maker_upper_bound_bps mismatch: got {}, expected {}",
        edge.maker_upper_bound_bps,
        expected_maker_ub
    );
    assert!(
        (edge.taker_net_edge_bps - expected_taker_net).abs() < 1e-9,
        "taker_net_edge_bps must subtract test_mean_spread_bps + 2*taker_fee: got {}, expected {}",
        edge.taker_net_edge_bps,
        expected_taker_net
    );
    // Taker net edge is strictly lower than naive gross - 2*taker_fee by full spread.
    assert!(edge.taker_net_edge_bps < edge.gross_edge_bps - 2.0 * 3.5 - 3.0);
}

#[test]
fn m3_quote_imb_1s_retains_signal_under_frequent_deep_book_deltas() {
    // Regression test for M3: drive target venue via BookSnapshot + BookDelta where BBO size
    // additions/cancellations carry a planted directional signal (`quote_imb_1s`), and compare:
    //   (a) clean stream with no deep deltas, vs
    //   (b) identical stream bombarded with 40 deep L3/L4 BookDeltas over 160ms between every BBO.
    // Promise: deep deltas strictly below BBO must NOT over-decay `quote_imb_1s` — both streams
    // must yield the same `quote_imb_1s` statistics (within float rounding) and positive OOS IC!
    let build_stream = |inject_deep_deltas: bool| -> Vec<NormalizedEvent> {
        let mut rng = DetRng::new(0x0043_9999);
        let step_ns = 250 * NS_PER_MS;
        let mut events = Vec::new();
        let mut seq = 1u64;
        let mut mid_f = 65_000.0_f64;

        let init_bid = 64_995 * SCALE;
        let init_ask = 65_005 * SCALE;
        events.push(make_book_snapshot(
            VenueId::GateFutures,
            BASE_WALL_NS,
            seq,
            vec![
                BookLevel::new(init_bid, 10 * SCALE),
                BookLevel::new(init_bid - 50 * SCALE, 10 * SCALE),
            ],
            vec![
                BookLevel::new(init_ask, 10 * SCALE),
                BookLevel::new(init_ask + 50 * SCALE, 10 * SCALE),
            ],
        ));
        seq += 1;

        for i in 0..600 {
            let ts = BASE_WALL_NS + (i as i64) * step_ns;
            let signal = rng.next_normal().clamp(-2.0, 2.0);
            let mid_i = (mid_f * (SCALE as f64)).round() as i64;
            let new_bid = mid_i - 5 * SCALE;
            let new_ask = mid_i + 5 * SCALE;

            // At `ts + 10ms`: reset book to `mid_i` with symmetric 10-lot BBO, then at `ts + 20ms`
            // apply a pure BBO size-addition BookDelta on the signal side. The next grid sample at
            // `ts + 250ms` observes `mid_i` and `quote_imb_1s` decayed over 230ms (and predicts
            // `mid_{i+1}` arriving at `ts + 260ms`, in force at `ts + 500ms`).
            events.push(make_book_snapshot(
                VenueId::GateFutures,
                ts + 10 * NS_PER_MS,
                seq,
                vec![
                    BookLevel::new(new_bid, 10 * SCALE),
                    BookLevel::new(new_bid - 50 * SCALE, 10 * SCALE),
                ],
                vec![
                    BookLevel::new(new_ask, 10 * SCALE),
                    BookLevel::new(new_ask + 50 * SCALE, 10 * SCALE),
                ],
            ));
            seq += 1;

            let delta_lot = ((5.0 + 30.0 * signal.abs()) * (SCALE as f64)).round() as i64;
            let (side, px, qty) = if signal >= 0.0 {
                (Side::Bid, new_bid, 10 * SCALE + delta_lot)
            } else {
                (Side::Ask, new_ask, 10 * SCALE + delta_lot)
            };
            events.push(make_book_delta(
                VenueId::GateFutures,
                ts + 20 * NS_PER_MS,
                seq,
                side,
                px,
                qty,
            ));
            seq += 1;

            if inject_deep_deltas {
                // Hammer L3 depth strictly below BBO with 40 deltas over [ts+24ms..ts+180ms].
                // Under the old M3 bug, each delta re-decayed over the full elapsed dt from ts+20ms!
                let deep_bid_px = new_bid - 100 * SCALE;
                for d in 1..=40_i64 {
                    let d_ts = ts + 20 * NS_PER_MS + d * 4 * NS_PER_MS;
                    events.push(make_book_delta(
                        VenueId::GateFutures,
                        d_ts,
                        seq,
                        Side::Bid,
                        deep_bid_px,
                        (5 + (d % 3)) * SCALE,
                    ));
                    seq += 1;
                }
            }

            // Next step's mid return is driven by the planted BBO quote-flow signal.
            mid_f *= 1.0 + (3.0 * signal + 3.0 * rng.next_normal()) / 10_000.0;
        }
        events
    };

    let run = |evts: &[NormalizedEvent]| -> SignalMineReport {
        let mut cfg = SignalMinerConfig::new(VenueId::GateFutures, BTC);
        cfg.sample_ms = 250;
        cfg.horizons_ms = vec![250];
        cfg.embargo_ms = Some(250);
        let mut miner = SignalMiner::new(cfg).expect("valid config");
        for ev in evts {
            miner.on_event(ev);
        }
        miner.finalize().expect("book-delta-driven report")
    };

    let clean = run(&build_stream(false));
    let noisy = run(&build_stream(true));

    let q_clean = clean
        .signals
        .iter()
        .find(|s| s.name == "quote_imb_1s")
        .expect("quote_imb_1s clean");
    let q_noisy = noisy
        .signals
        .iter()
        .find(|s| s.name == "quote_imb_1s")
        .expect("quote_imb_1s noisy");

    assert!(
        !q_noisy.constant_in_train && q_noisy.train_std > 0.1,
        "quote_imb_1s must not collapse under deep book deltas; std={}",
        q_noisy.train_std
    );
    assert!(
        (q_clean.train_std - q_noisy.train_std).abs() < 1e-9,
        "deep book deltas must NOT alter quote_imb_1s decay: clean_std={} vs noisy_std={}",
        q_clean.train_std,
        q_noisy.train_std
    );
    let ic_clean = clean
        .horizon(250)
        .unwrap()
        .leaderboard
        .iter()
        .find(|s| s.name == "quote_imb_1s")
        .unwrap()
        .test
        .pearson_ic;
    let ic_noisy = noisy
        .horizon(250)
        .unwrap()
        .leaderboard
        .iter()
        .find(|s| s.name == "quote_imb_1s")
        .unwrap()
        .test
        .pearson_ic;
    assert!(
        (ic_clean - ic_noisy).abs() < 1e-9,
        "deep book deltas must NOT distort quote_imb_1s IC: clean={} vs noisy={}",
        ic_clean,
        ic_noisy
    );
    assert!(
        ic_noisy > 0.15,
        "expected strong positive OOS IC for quote_imb_1s on book-delta-driven target, got {:.4}",
        ic_noisy
    );
}

#[test]
fn l2_l6_basis_recovers_after_long_gap_and_guards_overflow_and_future_jumps() {
    // 1. L6: Checked u64 -> i64 duration conversion rejects overflow cleanly.
    let mut overflow_cfg = SignalMinerConfig::new(VenueId::GateFutures, BTC);
    overflow_cfg.horizons_ms = vec![u64::MAX / 2];
    assert!(matches!(
        SignalMiner::new(overflow_cfg),
        Err(SignalMinerError::DurationOverflow {
            field: "horizons_ms",
            ..
        })
    ));

    // 2. L6 + L2: Inject a pathological +365-day timestamp jump AND a legitimate 120s gap
    //    (6x basis_halflife_ms = 20s) early in Train where static leader basis shifts +100bps
    //    (from +20bps to +120bps).
    //    - The +365-day jump must be rejected (`future_jump_rejected_events == 1`) without
    //      hanging `flush_grid_before` or poisoning subsequent normal timestamps.
    //    - After the 120s gap, with alpha cap raised to 1.0, the demeaned basis mean adapts
    //      nearly completely (~98.4%) on the first post-gap quote instead of stalling at 50%.
    let mut rng = DetRng::new(0x0046_2026);
    let mut events = Vec::new();
    let mut seq = 1u64;
    let mut ts = BASE_WALL_NS;
    let mut mid_f = 65_000.0_f64;

    for i in 0..1_200 {
        if i == 30 {
            // Pathological far-future event (+365 days) that must be rejected cleanly.
            let bad_ts = ts + 365 * 24 * 60 * 60 * 1_000 * NS_PER_MS;
            events.push(make_bbo(
                VenueId::GateFutures,
                bad_ts,
                999_001,
                65_000 * SCALE,
                10 * SCALE,
                10 * SCALE,
                10 * SCALE,
            ));
        }
        if i == 40 {
            // Legitimate 120-second gap (6x basis_halflife_ms=20s) + +100bps basis regime shift.
            ts += 120_000 * NS_PER_MS;
        } else if i > 0 {
            ts += 250 * NS_PER_MS;
        }

        let s = rng.next_normal().clamp(-2.0, 2.0);
        let obi = (s / 2.5).clamp(-0.8, 0.8);
        let mid_e8 = (mid_f * (SCALE as f64)).round() as i64;
        events.push(make_bbo(
            VenueId::GateFutures,
            ts,
            seq,
            mid_e8,
            10 * SCALE,
            ((10.0 * (1.0 + obi)) * (SCALE as f64)).round() as i64,
            ((10.0 * (1.0 - obi)) * (SCALE as f64)).round() as i64,
        ));
        seq += 1;

        let static_basis = if i < 40 { 20.0 } else { 120.0 };
        let lead_mid_e8 =
            (mid_f * (1.0 + (static_basis + 2.0 * rng.next_normal()) / 10_000.0) * (SCALE as f64))
                .round() as i64;
        events.push(make_bbo(
            VenueId::BinanceFutures,
            ts,
            seq,
            lead_mid_e8,
            10 * SCALE,
            10 * SCALE,
            10 * SCALE,
        ));
        seq += 1;

        mid_f *= 1.0 + (1.5 * s + 3.0 * rng.next_normal()) / 10_000.0;
    }

    let mut cfg = SignalMinerConfig::new(VenueId::GateFutures, BTC);
    cfg.sample_ms = 250;
    cfg.horizons_ms = vec![250];
    cfg.embargo_ms = Some(250);
    let mut miner = SignalMiner::new(cfg).expect("valid config");
    for ev in &events {
        miner.on_event(ev);
    }
    let report = miner.finalize().expect("report after future jump & 120s gap");

    assert_eq!(report.diagnostics.future_jump_rejected_events, 1);
    assert_eq!(report.diagnostics.backward_jump_rejected_events, 0);
    assert_eq!(report.diagnostics.gap_reanchors, 0);
    assert_eq!(
        report.diagnostics.ooo_clamped_events, 0,
        "rejected future jump must NOT poison last_event_ts_ns"
    );
    let basis_meta = report
        .signals
        .iter()
        .find(|s| s.name == "basis_demeaned_binance_futures")
        .expect("binance basis metadata");
    assert!(
        basis_meta.train_mean.abs() < 3.0,
        "demeaned basis mean should stay close to 0 after gap regime shift, got {:.3}",
        basis_meta.train_mean
    );
}

#[test]
fn ma_lb_isolated_corrupt_jumps_reject_while_real_30h_outage_reanchors_cleanly() {
    let hour_ns: i64 = 60 * 60 * 1_000 * NS_PER_MS;
    let day_ns: i64 = 24 * hour_ns;
    let step_ns: i64 = 250 * NS_PER_MS;

    // Part A: Isolated +365d forward spike, two mutually disagreeing spikes (+365d then +730d),
    // and an isolated -365d backward jump must all be rejected cleanly with their dedicated
    // counters (never triggering a re-anchor or OOO clamp) while normal ticks continue mining.
    {
        let mut rng = DetRng::new(0x004A_1111);
        let mut events = Vec::new();
        let mut ts = BASE_WALL_NS;
        let mut mid_f = 65_000.0_f64;

        for i in 0..480_u64 {
            if i == 50 {
                // Lone +365d corrupt forward spike.
                events.push(make_bbo(
                    VenueId::GateFutures,
                    ts + 365 * day_ns,
                    900_001,
                    65_000 * SCALE,
                    10 * SCALE,
                    10 * SCALE,
                    10 * SCALE,
                ));
            }
            if i == 100 {
                // Two consecutive far-future spikes that disagree by >24h (+365d then +730d):
                // must NOT confirm a re-anchor.
                events.push(make_bbo(
                    VenueId::GateFutures,
                    ts + 365 * day_ns,
                    900_002,
                    65_000 * SCALE,
                    10 * SCALE,
                    10 * SCALE,
                    10 * SCALE,
                ));
                events.push(make_bbo(
                    VenueId::GateFutures,
                    ts + 730 * day_ns,
                    900_003,
                    65_000 * SCALE,
                    10 * SCALE,
                    10 * SCALE,
                    10 * SCALE,
                ));
            }
            if i == 150 {
                // Lone -365d corrupt backward jump (L-b dedicated counter).
                events.push(make_bbo(
                    VenueId::GateFutures,
                    ts - 365 * day_ns,
                    900_004,
                    65_000 * SCALE,
                    10 * SCALE,
                    10 * SCALE,
                    10 * SCALE,
                ));
            }

            let s = rng.next_normal().clamp(-2.0, 2.0);
            let obi = (s / 2.5).clamp(-0.8, 0.8);
            let mid_e8 = (mid_f * (SCALE as f64)).round() as i64;
            events.push(make_bbo(
                VenueId::GateFutures,
                ts,
                i + 1,
                mid_e8,
                10 * SCALE,
                ((10.0 * (1.0 + obi)) * (SCALE as f64)).round() as i64,
                ((10.0 * (1.0 - obi)) * (SCALE as f64)).round() as i64,
            ));

            ts += step_ns;
            mid_f *= 1.0 + (1.5 * s + 3.0 * rng.next_normal()) / 10_000.0;
        }

        let mut cfg = SignalMinerConfig::new(VenueId::GateFutures, BTC);
        cfg.sample_ms = 250;
        cfg.horizons_ms = vec![250];
        cfg.embargo_ms = Some(250);
        let mut miner = SignalMiner::new(cfg).expect("valid config");
        for ev in &events {
            miner.on_event(ev);
        }
        let report = miner
            .finalize()
            .expect("isolated corrupt jumps must not disrupt normal stream");

        assert_eq!(report.diagnostics.future_jump_rejected_events, 3);
        assert_eq!(report.diagnostics.backward_jump_rejected_events, 1);
        assert_eq!(report.diagnostics.gap_reanchors, 0);
        assert_eq!(report.diagnostics.ooo_clamped_events, 0);
        assert_eq!(report.diagnostics.rejected_events, 4);
        assert!(
            report.splits.train_samples + report.splits.val_samples + report.splits.test_samples
                > 400,
            "normal ticks must keep mining around isolated corrupt timestamps"
        );
    }

    // Part B: Real 30-hour recorder outage with a -15% price gap across the outage:
    //   Session 1 (t = 0 .. 90s):     ~360 steps around $65,000 (Train)
    //   --- 30-hour recorder outage (+30h) + price drops to $55,000 ---
    //   Session 2 (t = 30h .. 30h+90s): ~360 steps around $55,000 (Val)
    //   --- 20-hour gap (<24h, no reanchor needed) ---
    //   Session 3 (t = 50h .. 50h+90s): ~360 steps around $55,000 (OOS Test)
    // Promise: 2 consecutive post-outage ticks confirm the new epoch, trigger 1 gap_reanchor,
    // preserve completed pre-outage samples, mark pre-outage tail samples stale (never resolving
    // across the -15% outage), reset live L2Book/trackers cleanly, and keep mining post-outage.
    {
        let mut rng = DetRng::new(0x004A_2222);
        let mut events = Vec::new();
        let mut seq = 1u64;
        let mut mid_f = 65_000.0_f64;

        let sessions: [(i64, Option<f64>, f64); 3] = [
            (BASE_WALL_NS, None, 20.0),
            (BASE_WALL_NS + 30 * hour_ns, Some(55_000.0), 150.0),
            (BASE_WALL_NS + 50 * hour_ns, None, 150.0),
        ];

        for (session_idx, &(start_ts, reset_mid, static_basis)) in sessions.iter().enumerate() {
            if let Some(new_mid) = reset_mid {
                mid_f = new_mid;
            }
            for i in 0..360_i64 {
                let ts = start_ts + i * step_ns;
                let s = rng.next_normal().clamp(-2.0, 2.0);
                let obi = (s / 2.5).clamp(-0.8, 0.8);
                let mid_e8 = (mid_f * (SCALE as f64)).round() as i64;
                let bid_q = ((10.0 * (1.0 + obi)) * (SCALE as f64)).round() as i64;
                let ask_q = ((10.0 * (1.0 - obi)) * (SCALE as f64)).round() as i64;

                // Use BookSnapshot on Session 1 (leaving $65k resting bids in L2Book) and BBO on
                // Session 2+ (at $55k) to prove live book state resets cleanly on re-anchor.
                if session_idx == 0 {
                    events.push(make_book_snapshot(
                        VenueId::GateFutures,
                        ts,
                        seq,
                        vec![
                            BookLevel::new(mid_e8 - 10 * SCALE, bid_q.max(1)),
                            BookLevel::new(mid_e8 - 50 * SCALE, 25 * SCALE),
                        ],
                        vec![
                            BookLevel::new(mid_e8 + 10 * SCALE, ask_q.max(1)),
                            BookLevel::new(mid_e8 + 50 * SCALE, 25 * SCALE),
                        ],
                    ));
                } else {
                    events.push(make_bbo(
                        VenueId::GateFutures,
                        ts,
                        seq,
                        mid_e8,
                        10 * SCALE,
                        bid_q.max(1),
                        ask_q.max(1),
                    ));
                }
                seq += 1;

                let lead_mid_e8 = (mid_f
                    * (1.0 + (static_basis + 2.0 * rng.next_normal()) / 10_000.0)
                    * (SCALE as f64))
                    .round() as i64;
                events.push(make_bbo(
                    VenueId::BinanceFutures,
                    ts,
                    seq,
                    lead_mid_e8,
                    10 * SCALE,
                    10 * SCALE,
                    10 * SCALE,
                ));
                seq += 1;

                mid_f *= 1.0 + (1.5 * s + 3.0 * rng.next_normal()) / 10_000.0;
            }
        }

        let mut cfg = SignalMinerConfig::new(VenueId::GateFutures, BTC);
        cfg.sample_ms = 250;
        cfg.horizons_ms = vec![250];
        cfg.embargo_ms = Some(250);
        let mut miner = SignalMiner::new(cfg).expect("valid config");
        for ev in &events {
            miner.on_event(ev);
        }
        let report = miner
            .finalize()
            .expect("30-hour recorder outage must re-anchor and keep mining post-outage ticks");

        assert_eq!(
            report.diagnostics.gap_reanchors, 1,
            "expected exactly 1 gap re-anchor for the 30-hour outage"
        );
        assert_eq!(
            report.diagnostics.future_jump_rejected_events, 1,
            "only the first unconfirmed post-outage event should count as future_jump_rejected"
        );
        assert_eq!(report.diagnostics.backward_jump_rejected_events, 0);
        assert_eq!(report.diagnostics.ooo_clamped_events, 0);
        assert!(
            report.diagnostics.dropped_stale_target_samples > 0,
            "pre-outage pending samples spanning the outage must be marked stale"
        );
        assert!(
            report.splits.train_samples > 250,
            "completed pre-outage samples must be preserved in Train; got {}",
            report.splits.train_samples
        );
        assert!(
            report.splits.val_samples > 250,
            "post-outage Session 2 ticks must be mined into Val; got {}",
            report.splits.val_samples
        );
        assert!(
            report.splits.test_samples > 250,
            "post-outage Session 3 ticks must be mined into Test; got {}",
            report.splits.test_samples
        );
        assert!(
            report.splits.val_start_ns - report.splits.train_end_ns >= 29 * hour_ns,
            "Val split must begin in the post-30h-outage epoch"
        );
        let h250 = report.horizon(250).expect("250ms horizon");
        assert!(
            h250.target_test_std_bps < 25.0,
            "outage -15% price jump must never leak into forward returns; got std={:.3}bps",
            h250.target_test_std_bps
        );
    }
}

#[test]
fn mb_per_horizon_staleness_masks_preserve_short_horizons_on_sparse_venues() {
    // Regression test for Follow-up Review 1 finding M-b:
    // On a sparse long-tail venue with periodic quiet stretches (> max_quote_staleness_ms),
    // a long horizon (30s) goes stale whenever `t + 30s` lands inside a quiet gap.
    // Promise:
    // 1. Short horizons (100ms, 500ms) must retain their full valid sample sets and bit-identical,
    //    unbiased OOS ICs regardless of whether 30s is included (or excluded under M1).
    // 2. Planted short-horizon alpha concentrated inside the exact sub-window where 30s goes stale
    //    must survive intact for 100ms and 500ms (would collapse under the old single-bool bug).
    // 3. Per-horizon `HorizonReport`/`ExcludedHorizon` counters must accurately account for every
    //    sample, and zero-lookahead bit-identity must hold even when horizons have distinct valid
    //    sample masks.
    let build_sparse_venue_stream = |cycles: usize, seed: u64| -> Vec<NormalizedEvent> {
        let mut rng = DetRng::new(seed);
        let cycle_ns = 50_000 * NS_PER_MS; // 38s active quoting + 12s quiet stretch
        let step_ns = 500 * NS_PER_MS;
        let active_steps_per_cycle = 76usize; // 0.0s .. 37.5s
        let mut events = Vec::with_capacity(cycles * active_steps_per_cycle * 2);
        let mut mid_f = 65_000.0_f64;
        let mut seq = 1u64;

        for c in 0..cycles {
            let cycle_start = BASE_WALL_NS + (c as i64) * cycle_ns;
            for step in 0..active_steps_per_cycle {
                let offset_ms = (step as i64) * 500;
                let ts = cycle_start + (step as i64) * step_ns;
                let s1 = rng.next_normal().clamp(-2.5, 2.5);
                let obi = (s1 / 3.0).clamp(-0.85, 0.85);
                let mid_e8 = (mid_f * (SCALE as f64)).round() as i64;
                let half_sp = ((mid_f * 0.0002) * (SCALE as f64)).round() as i64;
                let bid_q = ((10.0 * (1.0 + obi)) * (SCALE as f64)).round() as i64;
                let ask_q = ((10.0 * (1.0 - obi)) * (SCALE as f64)).round() as i64;

                // Grid-aligned quote at `ts`.
                events.push(make_bbo(
                    VenueId::GateFutures,
                    ts,
                    seq,
                    mid_e8,
                    half_sp.max(1),
                    bid_q.max(1),
                    ask_q.max(1),
                ));
                seq += 1;

                // Concentrate planted short-horizon alpha in [12.5s, 20.0s] — the exact window
                // whose `t + 30s` lands inside the stale [42.6s, 50.0s) quiet stretch!
                // Under the old single-bool bug, every sample in this window was dropped from
                // 100ms and 500ms too, destroying their OOS IC.
                let in_30s_stale_window = (12_500..=20_000).contains(&offset_ms);
                let alpha_scale = if in_30s_stale_window { 4.0 } else { 0.0 };
                let ret_100ms_bps = alpha_scale * s1 + 3.0 * rng.next_normal();
                let mid_100_f = mid_f * (1.0 + ret_100ms_bps / 10_000.0);
                let mid_100_e8 = (mid_100_f * (SCALE as f64)).round() as i64;

                // Quote at `ts + 100ms` realizes the planted 100ms & 500ms directional move.
                events.push(make_bbo(
                    VenueId::GateFutures,
                    ts + 100 * NS_PER_MS,
                    seq,
                    mid_100_e8,
                    half_sp.max(1),
                    10 * SCALE,
                    10 * SCALE,
                ));
                seq += 1;

                mid_f = mid_100_f * (1.0 + (2.0 * rng.next_normal()) / 10_000.0);
            }
        }
        events
    };

    let run_with_horizons = |events: &[NormalizedEvent], horizons_ms: Vec<u64>| -> SignalMineReport {
        let mut cfg = SignalMinerConfig::new(VenueId::GateFutures, BTC);
        cfg.sample_ms = 500;
        cfg.horizons_ms = horizons_ms;
        cfg.embargo_ms = Some(30_000);
        cfg.max_quote_staleness_ms = 5_000;
        let mut miner = SignalMiner::new(cfg).expect("valid sparse config");
        for ev in events {
            miner.on_event(ev);
        }
        miner.finalize().expect("sparse venue report")
    };

    // Part A: 40 cycles (2000s) -> 100ms, 500ms, AND 30_000ms all qualify for evaluation.
    let long_stream = build_sparse_venue_stream(40, 0x004B_50A2);
    let rep_short_only = run_with_horizons(&long_stream, vec![100, 500]);
    let rep_with_30s = run_with_horizons(&long_stream, vec![100, 500, 30_000]);

    assert_eq!(rep_with_30s.horizons_ms, vec![100, 500, 30_000]);
    assert!(rep_with_30s.excluded_horizons.is_empty());

    let h100_base = rep_short_only.horizon(100).expect("100ms base");
    let h500_base = rep_short_only.horizon(500).expect("500ms base");
    let h100 = rep_with_30s.horizon(100).expect("100ms with 30s");
    let h500 = rep_with_30s.horizon(500).expect("500ms with 30s");
    let h30s = rep_with_30s.horizon(30_000).expect("30s horizon");

    // 1. Adding 30s must NOT drop a single valid sample or perturb OOS ICs on 100ms or 500ms.
    for (base, with_30s, label) in [(h100_base, h100, "100ms"), (h500_base, h500, "500ms")] {
        assert_eq!(
            base.valid_samples, with_30s.valid_samples,
            "{label} valid_samples changed when 30s was added"
        );
        assert_eq!(
            base.dropped_stale_samples, with_30s.dropped_stale_samples,
            "{label} dropped_stale_samples changed when 30s was added"
        );
        assert_eq!(base.ridge.train.samples, with_30s.ridge.train.samples);
        assert_eq!(base.ridge.val.samples, with_30s.ridge.val.samples);
        assert_eq!(base.ridge.test.samples, with_30s.ridge.test.samples);
        assert_eq!(
            base.ridge.test.pearson_ic.to_bits(),
            with_30s.ridge.test.pearson_ic.to_bits(),
            "{label} Ridge OOS IC must be bit-identical when 30s goes stale"
        );
        assert_eq!(
            base.best_single_signal.test.pearson_ic.to_bits(),
            with_30s.best_single_signal.test.pearson_ic.to_bits(),
            "{label} best single OOS IC must be bit-identical when 30s goes stale"
        );
        let obi_ic = with_30s
            .leaderboard
            .iter()
            .find(|s| s.name == "obi_l1")
            .expect("obi_l1 in leaderboard")
            .test
            .pearson_ic;
        assert!(
            obi_ic > 0.15,
            "{label} must preserve unbiased obi_l1 OOS IC from the 30s-stale window; got {obi_ic:.4}"
        );
    }

    // 2. 30s accurately drops & counts ONLY its own stale targets while every horizon satisfies
    //    exact sample conservation.
    assert!(
        h30s.dropped_stale_samples > h500.dropped_stale_samples + 400,
        "expected 30s to drop hundreds more stale targets than 500ms: 30s={} vs 500ms={}",
        h30s.dropped_stale_samples,
        h500.dropped_stale_samples
    );
    assert!(
        h30s.valid_samples + 400 < h500.valid_samples,
        "expected 30s to have far fewer valid samples than 500ms: 30s={} vs 500ms={}",
        h30s.valid_samples,
        h500.valid_samples
    );
    for hr in &rep_with_30s.horizons {
        let accounted = hr.valid_samples
            + (hr.dropped_embargo_samples as usize)
            + (hr.dropped_stale_samples as usize)
            + (hr.dropped_tail_samples as usize);
        assert_eq!(
            accounted, rep_with_30s.diagnostics.total_samples_captured,
            "horizon {}ms sample accounting mismatch",
            hr.horizon_ms
        );
    }

    // 3. Zero-lookahead bit-identity still holds across all horizons with distinct stale masks:
    //    perturbing OOS Test ticks leaves Train & Val metrics/weights bit-identical for 100ms, 500ms, and 30s.
    let mut mutated_test = long_stream.clone();
    let test_cut = rep_with_30s.splits.test_start_ns;
    for (idx, ev) in mutated_test.iter_mut().enumerate() {
        if ev.timings.wire_recv_wall_ns >= test_cut
            && let MarketEvent::Bbo {
                bid_px,
                ask_px,
                bid_qty,
                ask_qty,
            } = &mut ev.payload
        {
            let shock = if idx % 2 == 0 { 1.25 } else { 0.80 };
            *bid_px = ((*bid_px as f64) * shock) as i64;
            *ask_px = (*bid_px + 30 * SCALE).max(*bid_px);
            *bid_qty = if idx % 3 == 0 { 200 * SCALE } else { 2 * SCALE };
            *ask_qty = if idx % 3 == 0 { 2 * SCALE } else { 200 * SCALE };
        }
    }
    let rep_mut = run_with_horizons(&mutated_test, vec![100, 500, 30_000]);
    for (ha, hb) in rep_with_30s.horizons.iter().zip(rep_mut.horizons.iter()) {
        assert_eq!(ha.horizon_ms, hb.horizon_ms);
        assert_eq!(ha.ridge.train.samples, hb.ridge.train.samples);
        assert_eq!(ha.ridge.val.samples, hb.ridge.val.samples);
        assert_eq!(
            ha.ridge.chosen_lambda.to_bits(),
            hb.ridge.chosen_lambda.to_bits()
        );
        assert_eq!(
            ha.ridge.val.pearson_ic.to_bits(),
            hb.ridge.val.pearson_ic.to_bits()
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
    }

    // Part B: Shorter sparse recording (8 cycles = 400s) where 30s is excluded under M1.
    // Even an M1-excluded horizon with heavy staleness must NOT poison 100ms or 500ms.
    let short_stream = build_sparse_venue_stream(8, 0x004B_9999);
    let rep_b_short = run_with_horizons(&short_stream, vec![100, 500]);
    let rep_b_with_30s = run_with_horizons(&short_stream, vec![100, 500, 30_000]);

    assert_eq!(rep_b_with_30s.horizons_ms, vec![100, 500]);
    assert_eq!(rep_b_with_30s.excluded_horizons.len(), 1);
    let ex30 = &rep_b_with_30s.excluded_horizons[0];
    assert_eq!(ex30.horizon_ms, 30_000);
    assert!(
        ex30.dropped_stale_samples >= 80,
        "expected M1-excluded 30s horizon to report its stale drops, got {}",
        ex30.dropped_stale_samples
    );

    for h_ms in [100_u64, 500_u64] {
        let a = rep_b_short.horizon(h_ms).expect("base horizon");
        let b = rep_b_with_30s.horizon(h_ms).expect("horizon with excluded 30s");
        assert_eq!(a.valid_samples, b.valid_samples);
        assert_eq!(a.dropped_stale_samples, b.dropped_stale_samples);
        assert_eq!(
            a.ridge.test.pearson_ic.to_bits(),
            b.ridge.test.pearson_ic.to_bits(),
            "M1-excluded stale 30s horizon must not alter {h_ms}ms OOS IC"
        );
    }

    // Display output renders union labels (`any_h_stale=` / `any_h_tail=`) and per-horizon counts.
    let rendered = rep_b_with_30s.to_string();
    assert!(rendered.contains("any_h_stale="));
    assert!(rendered.contains("any_h_tail="));
    assert!(!rendered.contains("stale_fwd="));
    assert!(rendered.contains("Horizon Coverage:"));
    assert!(rendered.contains("Excluded Horizons:"));
    assert!(rendered.contains("stale="));
    assert!(rendered.contains("stale_dropped="));
}

#[test]
fn per_horizon_train_standardization_differs_when_feature_only_varies_in_30s_stale_window() {
    // Sparse venue with 50s cycles (38s active quoting at 500ms cadence + 12s quiet stretch).
    // With `max_quote_staleness_ms = 5_000`, samples at cycle offsets `[13_000ms, 19_500ms]` have
    // `t + 30_000ms` landing in `[43_000ms, 49_500ms]`, where the last quote was at `37_600ms`
    // (age 5_400..11_900ms > 5_000ms -> stale for 30_000ms, yet cleanly resolved for 100ms).
    //
    // Promise:
    // - `obi_l1` is strictly 0.0 outside `[13_000ms, 19_500ms]` and varies inside it:
    //   `constant_in_train` MUST be `true` for 30_000ms and `false` for 100ms.
    // - `spread_bps` varies everywhere with a higher mean inside `[13_000ms, 19_500ms]`:
    //   30_000ms MUST expose `train_standardization: Some(...)` with its own lower `train_mean`,
    //   while 100ms (matching union Train) keeps `train_standardization: None` (omitted in JSON).
    let mut rng = DetRng::new(0xF2_0030_5741);
    let cycle_ns = 50_000 * NS_PER_MS;
    let step_ns = 500 * NS_PER_MS;
    let active_steps_per_cycle = 76usize;
    let cycles = 40usize;
    let mut events = Vec::with_capacity(cycles * active_steps_per_cycle * 2);
    let mut mid_f = 65_000.0_f64;
    let mut seq = 1u64;

    for c in 0..cycles {
        let cycle_start = BASE_WALL_NS + (c as i64) * cycle_ns;
        for step in 0..active_steps_per_cycle {
            let offset_ms = (step as i64) * 500;
            let ts = cycle_start + (step as i64) * step_ns;
            let in_30s_stale_window = (13_000..=19_500).contains(&offset_ms);

            let s_obi = rng.next_normal().clamp(-2.5, 2.5);
            let s_spd = rng.next_normal().clamp(-1.5, 1.5);
            let mid_e8 = (mid_f * (SCALE as f64)).round() as i64;

            // `spread_bps` varies everywhere so 30_000ms stays active, with higher mean inside
            // the 30s-stale window so Train means diverge cleanly between 100ms and 30_000ms.
            let half_sp_bps = if in_30s_stale_window {
                10.0 + 1.0 * s_spd
            } else {
                2.0 + 0.4 * s_spd
            }
            .max(0.5);
            let half_sp_e8 =
                ((mid_f * half_sp_bps / 10_000.0) * (SCALE as f64)).round() as i64;

            // `obi_l1` is strictly 0.0 on all 30_000ms-valid rows and varies ONLY inside the
            // 30_000ms-stale window.
            let (bid_q, ask_q) = if in_30s_stale_window {
                let obi = (s_obi / 3.0).clamp(-0.85, 0.85);
                (
                    ((10.0 * (1.0 + obi)) * (SCALE as f64)).round() as i64,
                    ((10.0 * (1.0 - obi)) * (SCALE as f64)).round() as i64,
                )
            } else {
                (10 * SCALE, 10 * SCALE)
            };

            events.push(make_bbo(
                VenueId::GateFutures,
                ts,
                seq,
                mid_e8,
                half_sp_e8.max(1),
                bid_q.max(1),
                ask_q.max(1),
            ));
            seq += 1;

            let mid_100_f = mid_f * (1.0 + (2.0 * rng.next_normal()) / 10_000.0);
            let mid_100_e8 = (mid_100_f * (SCALE as f64)).round() as i64;
            events.push(make_bbo(
                VenueId::GateFutures,
                ts + 100 * NS_PER_MS,
                seq,
                mid_100_e8,
                half_sp_e8.max(1),
                10 * SCALE,
                10 * SCALE,
            ));
            seq += 1;

            mid_f = mid_100_f * (1.0 + (1.5 * rng.next_normal()) / 10_000.0);
        }
    }

    let mut cfg = SignalMinerConfig::new(VenueId::GateFutures, BTC);
    cfg.sample_ms = 500;
    cfg.horizons_ms = vec![100, 30_000];
    cfg.embargo_ms = Some(30_000);
    cfg.max_quote_staleness_ms = 5_000;

    let mut miner = SignalMiner::new(cfg).expect("valid config");
    for ev in &events {
        miner.on_event(ev);
    }
    let report = miner.finalize().expect("per-horizon scaling report");
    assert_eq!(report.horizons_ms, vec![100, 30_000]);
    assert!(report.excluded_horizons.is_empty());

    let h100 = report.horizon(100).expect("100ms horizon");
    let h30s = report.horizon(30_000).expect("30s horizon");

    // 1. 100ms retains the union Train baseline -> `train_standardization` is `None` (no JSON bloat),
    //    and `obi_l1` is active (`constant_in_train == false`).
    assert!(
        h100.train_standardization.is_none(),
        "100ms matches union Train baseline and must omit train_standardization"
    );
    let obi_union = report
        .signals
        .iter()
        .find(|s| s.name == "obi_l1")
        .expect("obi_l1 in union signals");
    assert!(!obi_union.constant_in_train);
    assert!(obi_union.train_std > 0.05);
    let obi_100 = h100
        .leaderboard
        .iter()
        .find(|s| s.name == "obi_l1")
        .expect("obi_l1 in 100ms leaderboard");
    assert!(
        !obi_100.constant_in_train,
        "obi_l1 must be active (constant_in_train=false) for 100ms"
    );

    // 2. 30_000ms has a distinct Train mask -> `train_standardization` is populated, and `obi_l1`
    //    is strictly constant (`constant_in_train == true`, `train_std == 0.0`) on 30_000ms Train rows.
    let std_30s = h30s
        .train_standardization
        .as_ref()
        .expect("30_000ms must populate train_standardization when Train mask differs from union");
    assert_eq!(std_30s.len(), report.signals.len());
    let obi_std_30s = std_30s
        .iter()
        .find(|s| s.name == "obi_l1")
        .expect("obi_l1 in 30_000ms train_standardization");
    assert!(
        obi_std_30s.constant_in_train,
        "obi_l1 must be constant_in_train=true for 30_000ms"
    );
    assert_eq!(obi_std_30s.train_std, 0.0);
    assert_eq!(obi_std_30s.train_mean, 0.0);

    let obi_30s_lb = h30s
        .leaderboard
        .iter()
        .find(|s| s.name == "obi_l1")
        .expect("obi_l1 in 30_000ms leaderboard");
    assert!(obi_30s_lb.constant_in_train);
    assert_eq!(obi_30s_lb.test.pearson_ic, 0.0);
    assert!(
        !h30s.ridge.feature_weights.iter().any(|w| w.name == "obi_l1"),
        "constant-in-30s-train obi_l1 must be excluded from 30_000ms ridge weights"
    );

    // 3. `spread_bps` Train mean diverges cleanly between union baseline (includes 20bps stale
    //    window) and 30_000ms Train rows (only ~4bps non-stale rows).
    let spd_union = report
        .signals
        .iter()
        .find(|s| s.name == "spread_bps")
        .expect("spread_bps in union signals");
    let spd_30s = std_30s
        .iter()
        .find(|s| s.name == "spread_bps")
        .expect("spread_bps in 30_000ms train_standardization");
    assert!(!spd_30s.constant_in_train);
    assert!(
        spd_union.train_mean > spd_30s.train_mean + 2.0,
        "expected union spread_bps mean ({:.3}) to exceed 30s-only mean ({:.3}) by >2 bps",
        spd_union.train_mean,
        spd_30s.train_mean
    );

    // 4. JSON serialization omits `train_standardization` on 100ms, preserves it on 30_000ms, and
    //    round-trips cleanly.
    let raw_json = report.to_json_pretty().expect("serialize report");
    let json_val: serde_json::Value = serde_json::from_str(&raw_json).expect("parse json value");
    let horizons_json = json_val["horizons"].as_array().expect("horizons array");
    assert!(
        horizons_json[0].get("train_standardization").is_none(),
        "100ms JSON must omit train_standardization"
    );
    assert!(
        horizons_json[1].get("train_standardization").is_some(),
        "30_000ms JSON must include train_standardization"
    );
    let round_tripped: SignalMineReport =
        serde_json::from_str(&raw_json).expect("round-trip deserialize");
    assert_eq!(round_tripped.horizons_ms, report.horizons_ms);
    assert!(
        round_tripped
            .horizon(100)
            .unwrap()
            .train_standardization
            .is_none()
    );
    let rt_std_30s = round_tripped
        .horizon(30_000)
        .unwrap()
        .train_standardization
        .as_ref()
        .expect("round-tripped 30_000ms train_standardization");
    assert_eq!(rt_std_30s.len(), std_30s.len());
    for (a, b) in rt_std_30s.iter().zip(std_30s.iter()) {
        assert_eq!(a.name, b.name);
        assert_eq!(a.constant_in_train, b.constant_in_train);
        assert!((a.train_mean - b.train_mean).abs() < 1e-12);
        assert!((a.train_std - b.train_std).abs() < 1e-12);
    }
}

#[test]
fn excluded_horizon_preserves_exact_sample_conservation_in_report_and_json() {
    let assert_all_horizons_conserve_samples = |report: &SignalMineReport, label: &str| {
        let total = report.diagnostics.total_samples_captured;
        for hr in &report.horizons {
            let accounted = hr.valid_samples
                + (hr.dropped_embargo_samples as usize)
                + (hr.dropped_stale_samples as usize)
                + (hr.dropped_tail_samples as usize);
            assert_eq!(
                accounted, total,
                "{label}: evaluated horizon {}ms conservation mismatch ({accounted} != {total})",
                hr.horizon_ms
            );
        }
        for ex in &report.excluded_horizons {
            let accounted = ex.valid_samples
                + (ex.dropped_embargo_samples as usize)
                + (ex.dropped_stale_samples as usize)
                + (ex.dropped_tail_samples as usize);
            assert_eq!(
                accounted, total,
                "{label}: excluded horizon {}ms conservation mismatch ({accounted} != {total})",
                ex.horizon_ms
            );
        }
    };

    // Part A: M1-excluded 30_000ms horizon with non-zero valid, stale, tail, AND embargo drops.
    {
        let mut rng = DetRng::new(0xF4_0001_AABB);
        let cycle_ns = 50_000 * NS_PER_MS;
        let step_ns = 500 * NS_PER_MS;
        let mut events = Vec::new();
        let mut mid_f = 65_000.0_f64;
        let mut seq = 1u64;

        for c in 0..8_i64 {
            let cycle_start = BASE_WALL_NS + c * cycle_ns;
            for step in 0..76_i64 {
                let ts = cycle_start + step * step_ns;
                let s1 = rng.next_normal().clamp(-2.0, 2.0);
                let obi = (s1 / 3.0).clamp(-0.8, 0.8);
                let mid_e8 = (mid_f * (SCALE as f64)).round() as i64;
                let half_sp = ((mid_f * 0.0002) * (SCALE as f64)).round() as i64;
                events.push(make_bbo(
                    VenueId::GateFutures,
                    ts,
                    seq,
                    mid_e8,
                    half_sp.max(1),
                    ((10.0 * (1.0 + obi)) * (SCALE as f64)).round() as i64,
                    ((10.0 * (1.0 - obi)) * (SCALE as f64)).round() as i64,
                ));
                seq += 1;
                mid_f *= 1.0 + (2.0 * rng.next_normal()) / 10_000.0;
                let mid_100_e8 = (mid_f * (SCALE as f64)).round() as i64;
                events.push(make_bbo(
                    VenueId::GateFutures,
                    ts + 100 * NS_PER_MS,
                    seq,
                    mid_100_e8,
                    half_sp.max(1),
                    10 * SCALE,
                    10 * SCALE,
                ));
                seq += 1;
            }
        }

        let mut cfg = SignalMinerConfig::new(VenueId::GateFutures, BTC);
        cfg.sample_ms = 500;
        cfg.horizons_ms = vec![100, 500, 30_000];
        cfg.embargo_ms = Some(30_000);
        cfg.max_quote_staleness_ms = 5_000;
        let mut miner = SignalMiner::new(cfg).expect("valid config");
        for ev in &events {
            miner.on_event(ev);
        }
        let report = miner.finalize().expect("report with M1-excluded 30s");
        assert_eq!(report.excluded_horizons.len(), 1);
        let ex = &report.excluded_horizons[0];
        assert_eq!(ex.horizon_ms, 30_000);
        assert!(ex.valid_samples > 0);
        assert!(ex.dropped_stale_samples > 0);
        assert!(ex.dropped_tail_samples > 0);
        assert!(ex.dropped_embargo_samples > 0);
        assert_all_horizons_conserve_samples(&report, "M1-excluded in-memory");

        let json = report.to_json_pretty().expect("serialize M1-excluded");
        let parsed: SignalMineReport = serde_json::from_str(&json).expect("deserialize");
        assert_all_horizons_conserve_samples(&parsed, "M1-excluded JSON round-trip");
    }

    // Part B: Zero-active-feature-excluded 30_000ms horizon (all features constant on 30_000ms
    // Train rows while `obi_l5` varies strictly inside the 30_000ms-stale window `[13s, 19.5s]`).
    {
        let cycle_ns = 50_000 * NS_PER_MS;
        let step_ns = 500 * NS_PER_MS;
        let mid_e8 = 65_000 * SCALE;
        let mut events = Vec::new();
        let mut seq = 1u64;

        for c in 0..40_i64 {
            let cycle_start = BASE_WALL_NS + c * cycle_ns;
            for step in 0..76_i64 {
                let offset_ms = step * 500;
                let ts = cycle_start + step * step_ns;
                let in_30s_stale = (13_000..=19_500).contains(&offset_ms);
                // Keep L1 BBO constant everywhere so obi_l1, microprice, spread, vol, quote_imb
                // are strictly constant; vary only L2 depth (`obi_l5`) inside the 30s-stale window.
                let (l2_bid_q, l2_ask_q) = if in_30s_stale {
                    if (c + step) % 2 == 0 {
                        (40 * SCALE, 5 * SCALE)
                    } else {
                        (5 * SCALE, 40 * SCALE)
                    }
                } else {
                    (20 * SCALE, 20 * SCALE)
                };
                events.push(make_book_snapshot(
                    VenueId::GateFutures,
                    ts,
                    seq,
                    vec![
                        BookLevel::new(mid_e8 - 10 * SCALE, 10 * SCALE),
                        BookLevel::new(mid_e8 - 20 * SCALE, l2_bid_q),
                    ],
                    vec![
                        BookLevel::new(mid_e8 + 10 * SCALE, 10 * SCALE),
                        BookLevel::new(mid_e8 + 20 * SCALE, l2_ask_q),
                    ],
                ));
                seq += 1;
                events.push(make_book_snapshot(
                    VenueId::GateFutures,
                    ts + 100 * NS_PER_MS,
                    seq,
                    vec![
                        BookLevel::new(mid_e8 - 10 * SCALE, 10 * SCALE),
                        BookLevel::new(mid_e8 - 20 * SCALE, 20 * SCALE),
                    ],
                    vec![
                        BookLevel::new(mid_e8 + 10 * SCALE, 10 * SCALE),
                        BookLevel::new(mid_e8 + 20 * SCALE, 20 * SCALE),
                    ],
                ));
                seq += 1;
            }
        }

        let mut cfg = SignalMinerConfig::new(VenueId::GateFutures, BTC);
        cfg.sample_ms = 500;
        cfg.horizons_ms = vec![100, 30_000];
        cfg.embargo_ms = Some(30_000);
        cfg.max_quote_staleness_ms = 5_000;
        let mut miner = SignalMiner::new(cfg).expect("valid config");
        for ev in &events {
            miner.on_event(ev);
        }
        let report = miner
            .finalize()
            .expect("report with no-active-feature-excluded 30s");
        assert_eq!(report.horizons_ms, vec![100]);
        assert_eq!(report.excluded_horizons.len(), 1);
        let ex = &report.excluded_horizons[0];
        assert_eq!(ex.horizon_ms, 30_000);
        assert_eq!(ex.required, 0);
        assert!(ex.reason.contains("no active non-constant features"));
        assert!(ex.valid_samples > 0);
        assert!(ex.dropped_stale_samples > 0);
        assert!(ex.dropped_tail_samples > 0);
        assert!(ex.dropped_embargo_samples > 0);
        assert_all_horizons_conserve_samples(&report, "no-active-features in-memory");

        let json = report.to_json_pretty().expect("serialize");
        let parsed: SignalMineReport = serde_json::from_str(&json).expect("deserialize");
        assert_all_horizons_conserve_samples(&parsed, "no-active-features JSON round-trip");
    }
}

#[test]
fn dense_venue_short_horizons_retain_more_test_tail_rows_without_staleness() {
    // Dense continuous venue (1_600 steps at 250ms = 400s, zero gaps, zero stale quotes).
    // Use `embargo_ms = 5_250 > max_h (5_000)` so every horizon resolves strictly before the
    // split cutoffs (`resolve_ts_ns < val_start_cut_ns`) and differs ONLY in OOS Test tail rows.
    // Promise:
    // 1. Zero stale drops globally and per-horizon.
    // 2. Short horizons retain strictly more OOS Test tail rows (and fewer tail drops) than long
    //    horizons, with exact conservation across every horizon.
    // 3. Train and Val row sets match the union baseline for all horizons, so
    //    `train_standardization` stays `None` for every horizon (no JSON bloat on dense venues).
    let events = generate_planted_weak_signal_stream(1_600, 0xD35E_2026);
    let mut cfg = SignalMinerConfig::new(VenueId::GateFutures, BTC);
    cfg.sample_ms = 250;
    cfg.horizons_ms = vec![250, 1_000, 5_000];
    cfg.embargo_ms = Some(5_250);
    cfg.max_quote_staleness_ms = 5_000;

    let mut miner = SignalMiner::new(cfg).expect("valid dense config");
    for ev in &events {
        miner.on_event(ev);
    }
    let report = miner.finalize().expect("dense venue report");

    assert_eq!(report.horizons_ms, vec![250, 1_000, 5_000]);
    assert!(report.excluded_horizons.is_empty());
    assert_eq!(report.diagnostics.dropped_stale_target_samples, 0);

    let h250 = report.horizon(250).expect("250ms");
    let h1000 = report.horizon(1_000).expect("1000ms");
    let h5000 = report.horizon(5_000).expect("5000ms");

    for hr in [h250, h1000, h5000] {
        assert_eq!(hr.dropped_stale_samples, 0);
        assert!(
            hr.train_standardization.is_none(),
            "dense venue horizon {}ms shares union Train rows and must not emit train_standardization",
            hr.horizon_ms
        );
        assert_eq!(hr.ridge.train.samples, report.splits.train_samples);
        assert_eq!(hr.ridge.val.samples, report.splits.val_samples);
        let accounted = hr.valid_samples
            + (hr.dropped_embargo_samples as usize)
            + (hr.dropped_stale_samples as usize)
            + (hr.dropped_tail_samples as usize);
        assert_eq!(accounted, report.diagnostics.total_samples_captured);
    }

    // Shorter horizons retain strictly more Test tail rows than longer horizons.
    assert!(
        h250.ridge.test.samples > h1000.ridge.test.samples
            && h1000.ridge.test.samples > h5000.ridge.test.samples,
        "expected test sample counts 250ms ({}) > 1000ms ({}) > 5000ms ({})",
        h250.ridge.test.samples,
        h1000.ridge.test.samples,
        h5000.ridge.test.samples
    );
    assert!(
        h250.dropped_tail_samples < h1000.dropped_tail_samples
            && h1000.dropped_tail_samples < h5000.dropped_tail_samples,
        "expected tail drops 250ms ({}) < 1000ms ({}) < 5000ms ({})",
        h250.dropped_tail_samples,
        h1000.dropped_tail_samples,
        h5000.dropped_tail_samples
    );
    assert_eq!(
        h250.ridge.test.samples - h5000.ridge.test.samples,
        (h5000.dropped_tail_samples - h250.dropped_tail_samples) as usize,
        "extra Test rows retained by 250ms vs 5000ms must equal the difference in tail drops"
    );
    assert_eq!(
        report.diagnostics.dropped_tail_samples,
        h5000.dropped_tail_samples as usize,
        "union any-horizon tail drops should equal the longest horizon's tail drops on a dense venue"
    );

    let rendered = report.to_string();
    assert!(rendered.contains("any_h_tail="));
    assert!(rendered.contains("any_h_stale="));
    assert!(!rendered.contains("stale_fwd="));
}
