use mm_core::{EventTimings, MarketEvent, NormalizedEvent, Price, SCALE, Side, SymbolId, VenueId};
use mm_pricing::{
    EnsembleKind, ExportProvenanceContext, FairValueConfig, FairValueEstimator, FeatureConfig,
    FeatureExtractor, FeatureId, FeatureSnapshot, LeaderFeatureSnapshot, ModelFeatureSpec,
    ModelProvenance, OnlineSignalFeatureTracker, RegimeGateConfig, RegimeGateReason,
    RequiredStreams, SIGNAL_MODEL_SCHEMA_VERSION, SignalFeatureConfig, SignalMiner,
    SignalMinerConfig, SignalModelArtifact, SignalModelError, SignalPrediction,
    StackedSignalEvaluator, compute_deflated_sharpe, normal_cdf, normal_inv_cdf,
};

const MS_NS: u64 = 1_000_000;

fn px(v: f64) -> i64 {
    Price::from_f64_checked(v).unwrap().raw()
}

#[allow(clippy::too_many_arguments)]
fn make_bbo(
    venue: VenueId,
    sym: SymbolId,
    mid: f64,
    half_spread_bps: f64,
    bid_qty: f64,
    ask_qty: f64,
    ts_ns: i64,
    seq: u64,
) -> NormalizedEvent {
    let hs = mid * half_spread_bps * 1e-4;
    NormalizedEvent {
        venue,
        symbol: sym,
        seq,
        timings: EventTimings {
            exchange_ts_ns: ts_ns - 1_000_000,
            wire_recv_mono_ns: ts_ns.max(1) as u64,
            wire_recv_wall_ns: ts_ns,
            parsed_mono_ns: ts_ns.max(1) as u64 + 500,
            deduped_mono_ns: ts_ns.max(1) as u64 + 700,
            winner_conn_id: 0,
        },
        payload: MarketEvent::Bbo {
            bid_px: px(mid - hs),
            bid_qty: (bid_qty * SCALE as f64) as i64,
            ask_px: px(mid + hs),
            ask_qty: (ask_qty * SCALE as f64) as i64,
        },
    }
}

fn make_mark_funding(
    venue: VenueId,
    sym: SymbolId,
    mark_px: f64,
    index_px: f64,
    funding_rate_bps: f64,
    ts_ns: i64,
    seq: u64,
) -> NormalizedEvent {
    let funding_rate_e8 = ((funding_rate_bps * 1e-4) * (SCALE as f64)).round() as i64;
    NormalizedEvent {
        venue,
        symbol: sym,
        seq,
        timings: EventTimings::from_wire(ts_ns.max(1) as u64, ts_ns, 0),
        payload: MarketEvent::MarkFunding {
            mark_px: px(mark_px),
            index_px: px(index_px),
            funding_rate_e8,
            next_funding_ts_ns: ts_ns + 3_600_000_000_000,
        },
    }
}

fn valid_sample_artifact() -> SignalModelArtifact {
    SignalModelArtifact {
        schema_version: SIGNAL_MODEL_SCHEMA_VERSION,
        target_venue: VenueId::GateFutures,
        symbol: "BTC-USDT".to_string(),
        primary_horizon_ms: 500,
        sample_ms: 250,
        ensemble_kind: EnsembleKind::Ridge,
        chosen_lambda: 0.5,
        intercept: 0.25,
        include_intercept_in_signal: false,
        features: vec![
            ModelFeatureSpec {
                name: "obi_l1".to_string(),
                mean: 0.1,
                std: 0.5,
                weight: 1.2,
            },
            ModelFeatureSpec {
                name: "basis_demeaned_binance_futures".to_string(),
                mean: -0.2,
                std: 2.0,
                weight: 0.8,
            },
            ModelFeatureSpec {
                name: "funding_rate_bps".to_string(),
                mean: 1.0,
                std: 0.25,
                weight: -0.5,
            },
        ],
        feature_config: SignalFeatureConfig::for_target(VenueId::GateFutures),
        required_streams: RequiredStreams { funding: true },
        regime_gates: Some(RegimeGateConfig {
            max_spread_bps: Some(10.0),
            max_dispersion_bps: Some(25.0),
            max_staleness_ms: Some(2_000),
            max_excess_wire_lag_ms: Some(100.0),
            max_move_lag_var_bps2: Some(50.0),
        }),
        provenance: ModelProvenance {
            git_sha: Some("deadbeef".to_string()),
            dataset_index_sha256: Some("abc123".to_string()),
            oos_ic: Some(0.18),
            deflated_sharpe: Some(0.94),
            psr_prob: Some(0.99),
            ledger_trials: 12,
            train_samples: 500,
            val_samples: 250,
            test_samples: 250,
        },
    }
}

#[test]
fn evaluator_fails_loudly_on_invalid_schema_weights_std_and_unknown_features() {
    // 1. Unknown feature name
    let mut bad = valid_sample_artifact();
    bad.features.push(ModelFeatureSpec {
        name: "magical_future_alpha".to_string(),
        mean: 0.0,
        std: 1.0,
        weight: 0.5,
    });
    assert!(matches!(
        StackedSignalEvaluator::try_from_artifact(&bad),
        Err(SignalModelError::UnknownFeature(ref n)) if n == "magical_future_alpha"
    ));

    // 2. Duplicate feature name
    let mut dup = valid_sample_artifact();
    dup.features.push(dup.features[0].clone());
    assert!(matches!(
        StackedSignalEvaluator::try_from_artifact(&dup),
        Err(SignalModelError::DuplicateFeature(ref n)) if n == "obi_l1"
    ));

    // 3. Unsupported schema version
    let mut bad_ver = valid_sample_artifact();
    bad_ver.schema_version = 999;
    assert!(matches!(
        StackedSignalEvaluator::try_from_artifact(&bad_ver),
        Err(SignalModelError::UnsupportedSchemaVersion { got: 999, .. })
    ));

    // 4. NaN / Inf weight
    for bad_w in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        let mut m = valid_sample_artifact();
        m.features[0].weight = bad_w;
        assert!(matches!(
            StackedSignalEvaluator::try_from_artifact(&m),
            Err(SignalModelError::NonFiniteFeatureParam { field: "weight", .. })
        ));
    }

    // 5. Non-positive or non-finite std
    for bad_std in [0.0, -0.5, f64::NAN, f64::INFINITY] {
        let mut m = valid_sample_artifact();
        m.features[0].std = bad_std;
        assert!(matches!(
            StackedSignalEvaluator::try_from_artifact(&m),
            Err(SignalModelError::NonPositiveStd { .. })
        ));
    }

    // 6. Invalid regime gate
    let mut bad_gate = valid_sample_artifact();
    bad_gate.regime_gates.as_mut().unwrap().max_spread_bps = Some(-1.0);
    assert!(matches!(
        StackedSignalEvaluator::try_from_artifact(&bad_gate),
        Err(SignalModelError::InvalidRegimeGate {
            field: "max_spread_bps"
        })
    ));

    // 7. Empty feature list
    let mut empty = valid_sample_artifact();
    empty.features.clear();
    assert!(matches!(
        StackedSignalEvaluator::try_from_artifact(&empty),
        Err(SignalModelError::EmptyFeatures)
    ));

    // 8. Zero ledger trials
    let mut zero_trials = valid_sample_artifact();
    zero_trials.provenance.ledger_trials = 0;
    assert!(matches!(
        StackedSignalEvaluator::try_from_artifact(&zero_trials),
        Err(SignalModelError::InvalidLedgerTrials(0))
    ));

    // 9. RequiredStreams mismatch (active funding feature with funding=false) fails closed.
    let mut bad_streams = valid_sample_artifact();
    bad_streams.required_streams.funding = false;
    assert!(matches!(
        StackedSignalEvaluator::try_from_artifact(&bad_streams),
        Err(SignalModelError::RequiredStreamsMismatch {
            stream: "funding",
            declared: false,
            required: true,
        })
    ));

    // 10. Feature FV config targeting wrong venue fails closed.
    let mut bad_fv_venue = valid_sample_artifact();
    bad_fv_venue.feature_config.feature_fv_config.target_venue = VenueId::BinanceFutures;
    assert!(matches!(
        StackedSignalEvaluator::try_from_artifact(&bad_fv_venue),
        Err(SignalModelError::FeatureFvVenueMismatch { .. })
    ));
}

#[test]
fn evaluator_computes_exact_linear_prediction_handles_missing_optionals_and_enforces_regime_gates() {
    let artifact = valid_sample_artifact();
    let json = artifact.to_json_pretty().expect("serialize artifact");
    let reloaded = SignalModelArtifact::from_json_str(&json).expect("reload artifact");
    assert_eq!(artifact, reloaded);

    let eval = StackedSignalEvaluator::try_from_artifact(&reloaded).expect("compile evaluator");
    assert!(eval.uses_leader_features());
    assert_eq!(eval.feature_count(), 3);

    let mut snap = FeatureSnapshot {
        mono_ns: 10_000 * MS_NS,
        target_quote_age_ms: Some(50),
        obi_l1: 0.6,           // z = (0.6 - 0.1) / 0.5 = +1.0 -> +1.2
        spread_bps: 3.0,
        funding_rate_bps: Some(1.5), // z = (1.5 - 1.0) / 0.25 = +2.0 -> -1.0
        fv_dispersion_bps: Some(4.0),
        fv_excess_wire_lag_ms: Some(5.0),
        fv_move_lag_var_bps2: Some(2.0),
        ..Default::default()
    };
    snap.leaders[VenueId::BinanceFutures.as_u8() as usize] = LeaderFeatureSnapshot {
        fresh: true,
        basis_demeaned_bps: 3.8, // z = (3.8 - (-0.2)) / 2.0 = +2.0 -> +1.6
        ..Default::default()
    };

    // Exact prediction: 1.2 * 1.0 + 0.8 * 2.0 + (-0.5) * 2.0 = 1.8 bps (intercept excluded)
    match eval.predict(&snap) {
        SignalPrediction::Ready {
            predicted_return_bps,
            missing_features,
        } => {
            assert_eq!(missing_features, 0);
            assert!(
                (predicted_return_bps - 1.8).abs() < 1e-12,
                "expected 1.8 bps, got {predicted_return_bps}"
            );
        }
        other => panic!("expected Ready, got {other:?}"),
    }

    // Missing optional `funding_rate_bps = None`: MUST contribute neutral z = 0.0 (NOT raw 0.0 -> z = -4.0!).
    let mut snap_missing = snap;
    snap_missing.funding_rate_bps = None;
    match eval.predict(&snap_missing) {
        SignalPrediction::Ready {
            predicted_return_bps,
            missing_features,
        } => {
            assert_eq!(missing_features, 1);
            // 1.2 + 1.6 + 0.0 = 2.8 bps (whereas raw-0 coercion would have produced 2.8 + (-0.5)*(-4.0) = 4.8!)
            assert!(
                (predicted_return_bps - 2.8).abs() < 1e-12,
                "missing optional feature must contribute z=0 (2.8 bps), got {predicted_return_bps}"
            );
        }
        other => panic!("expected Ready with missing_features=1, got {other:?}"),
    }

    // Regime gates fire fail-closed for each configured bound.
    let mut wide = snap;
    wide.spread_bps = 15.0;
    assert_eq!(
        eval.predict(&wide),
        SignalPrediction::Gated(RegimeGateReason::SpreadExceeded)
    );

    let mut dispersed = snap;
    dispersed.fv_dispersion_bps = Some(30.0);
    assert_eq!(
        eval.predict(&dispersed),
        SignalPrediction::Gated(RegimeGateReason::DispersionExceeded)
    );

    let mut stale = snap;
    stale.target_quote_age_ms = Some(5_000);
    assert_eq!(
        eval.predict(&stale),
        SignalPrediction::Gated(RegimeGateReason::QuoteStale)
    );

    let mut lagged = snap;
    lagged.fv_excess_wire_lag_ms = Some(250.0);
    assert_eq!(
        eval.predict(&lagged),
        SignalPrediction::Gated(RegimeGateReason::WireLagExceeded)
    );

    let mut lag_var = snap;
    lag_var.fv_move_lag_var_bps2 = Some(100.0);
    assert_eq!(
        eval.predict(&lag_var),
        SignalPrediction::Gated(RegimeGateReason::MoveLagVarExceeded)
    );

    // Explicitly configured regime gates MUST fail closed when diagnostic is None (Finding 11).
    let mut missing_disp = snap;
    missing_disp.fv_dispersion_bps = None;
    assert_eq!(
        eval.predict(&missing_disp),
        SignalPrediction::Gated(RegimeGateReason::DispersionExceeded)
    );

    let mut missing_lag = snap;
    missing_lag.fv_excess_wire_lag_ms = None;
    assert_eq!(
        eval.predict(&missing_lag),
        SignalPrediction::Gated(RegimeGateReason::WireLagExceeded)
    );

    let mut missing_var = snap;
    missing_var.fv_move_lag_var_bps2 = None;
    assert_eq!(
        eval.predict(&missing_var),
        SignalPrediction::Gated(RegimeGateReason::MoveLagVarExceeded)
    );
}

#[test]
fn deflated_sharpe_ratio_matches_bailey_lopez_de_prado_and_fails_closed_on_degenerate_inputs() {
    // Standard normal CDF / inverse CDF sanity
    assert!((normal_cdf(0.0) - 0.5).abs() < 1e-7);
    assert!((normal_cdf(1.959_963_984_54) - 0.975).abs() < 1e-6);
    assert!((normal_inv_cdf(0.5).unwrap()).abs() < 1e-9);
    assert!((normal_inv_cdf(0.975).unwrap() - 1.959_963_985).abs() < 1e-6);
    assert!(normal_inv_cdf(0.0).is_none());
    assert!(normal_inv_cdf(1.0).is_none());
    assert!(normal_inv_cdf(f64::NAN).is_none());

    // Deterministic positive-mean return series
    let mut returns = Vec::with_capacity(200);
    for i in 0..200i32 {
        let wave = match i % 4 {
            0 => 1.4,
            1 => -0.6,
            2 => 0.9,
            _ => -0.5,
        };
        returns.push(wave);
    }

    let d1 = compute_deflated_sharpe(&returns, 1, 0).expect("DSR with N=1");
    let d10 = compute_deflated_sharpe(&returns, 10, 0).expect("DSR with N=10");
    let d100 = compute_deflated_sharpe(&returns, 100, 0).expect("DSR with N=100");
    let d1000 = compute_deflated_sharpe(&returns, 1_000, 0).expect("DSR with N=1000");

    // N=1: zero selection-bias penalty -> benchmark_sharpe == 0.0 and DSR == PSR(0)
    assert_eq!(d1.benchmark_sharpe, 0.0);
    assert!((d1.n_eff - returns.len() as f64).abs() < 1e-12);
    assert!((d1.deflated_sharpe - d1.psr_prob).abs() < 1e-12);
    assert!(d1.psr_prob > 0.95, "positive-drift series should have high PSR, got {}", d1.psr_prob);

    // Increasing trial count N strictly increases benchmark_sharpe and strictly reduces DSR while PSR stays fixed.
    assert!((d10.psr_prob - d1.psr_prob).abs() < 1e-12);
    assert!((d100.psr_prob - d1.psr_prob).abs() < 1e-12);
    assert!(d1.benchmark_sharpe < d10.benchmark_sharpe);
    assert!(d10.benchmark_sharpe < d100.benchmark_sharpe);
    assert!(d100.benchmark_sharpe < d1000.benchmark_sharpe);
    assert!(d1.deflated_sharpe > d10.deflated_sharpe);
    assert!(d10.deflated_sharpe > d100.deflated_sharpe);
    assert!(d100.deflated_sharpe > d1000.deflated_sharpe);

    // Degenerate / fail-closed cases must return None, never NaN!
    assert!(compute_deflated_sharpe(&[], 1, 0).is_none());
    assert!(compute_deflated_sharpe(&[1.0, 2.0], 1, 0).is_none());
    assert!(compute_deflated_sharpe(&[0.0; 50], 1, 0).is_none());
    assert!(compute_deflated_sharpe(&[3.5; 50], 5, 0).is_none());
    assert!(compute_deflated_sharpe(&returns, 0, 0).is_none());
    assert!(compute_deflated_sharpe(&[1.0, f64::NAN, 2.0, 3.0], 1, 0).is_none());
}

#[test]
fn overlapping_returns_produce_strictly_lower_dsr_and_n_eff_than_independent_treatment() {
    // Construct 400 deterministic pseudo-i.i.d. positive-drift increments, then form 20x
    // overlapping 20-step moving-sum returns (matching 250ms sampling vs 5s horizon).
    let mut state: u64 = 0x5EED_CAFE_BABE_1234;
    let mut next_u = || -> f64 {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        let u = ((state >> 11) as f64) / ((1u64 << 53) as f64);
        (u - 0.5) * 2.0 // uniform in [-1, 1]
    };

    let overlap = 20usize;
    let steps = 420usize;
    let mut inc = Vec::with_capacity(steps);
    for _ in 0..steps {
        inc.push(0.03 + 0.5 * next_u());
    }
    let mut overlapping = Vec::with_capacity(steps - overlap + 1);
    for i in 0..=(steps - overlap) {
        let sum: f64 = inc[i..i + overlap].iter().sum();
        overlapping.push(sum);
    }

    let naive_iid = compute_deflated_sharpe(&overlapping, 10, 0).expect("naive i.i.d. DSR");
    let nw_adjusted =
        compute_deflated_sharpe(&overlapping, 10, overlap).expect("Newey-West adjusted DSR");

    assert!(
        nw_adjusted.n_eff < (overlapping.len() as f64) / 5.0,
        "20x overlapping labels must collapse n_eff substantially: n_obs={}, n_eff={}",
        nw_adjusted.n_obs,
        nw_adjusted.n_eff
    );
    assert!(
        nw_adjusted.psr_prob < naive_iid.psr_prob,
        "overlapping PSR ({}) must be strictly lower than naive i.i.d. PSR ({})",
        nw_adjusted.psr_prob,
        naive_iid.psr_prob
    );
    assert!(
        nw_adjusted.deflated_sharpe < naive_iid.deflated_sharpe,
        "overlapping DSR ({}) must be strictly lower than naive i.i.d. DSR ({})",
        nw_adjusted.deflated_sharpe,
        naive_iid.deflated_sharpe
    );
    assert!(
        nw_adjusted.benchmark_sharpe > naive_iid.benchmark_sharpe,
        "overlapping SR_0 ({}) must exceed naive i.i.d. SR_0 ({})",
        nw_adjusted.benchmark_sharpe,
        naive_iid.benchmark_sharpe
    );
}

#[test]
fn mark_funding_and_fair_value_diagnostics_flow_fail_closed_without_zero_coercion() {
    let sym = SymbolId(0);
    let fcfg = FeatureConfig {
        mark_funding_max_age_ms: 2_000,
        ..Default::default()
    };
    let mut ext = FeatureExtractor::new(fcfg)
        .unwrap()
        .with_reference_venue(VenueId::BinanceFutures);

    let mut fv_cfg = FairValueConfig::for_target(VenueId::GateFutures);
    fv_cfg.min_fresh_venues = 2;
    fv_cfg.max_age_ms = 2_000;
    let mut fv = FairValueEstimator::new(fv_cfg).unwrap();

    let t0 = 10_000 * MS_NS as i64;
    let gate_bbo = make_bbo(VenueId::GateFutures, sym, 100.0, 1.0, 5.0, 5.0, t0, 1);
    let binance_bbo = make_bbo(VenueId::BinanceFutures, sym, 100.0, 1.0, 5.0, 5.0, t0, 1);

    ext.on_event(&binance_bbo);
    let snap0 = ext.on_event(&gate_bbo).expect("gate bbo snap");
    fv.on_event(&binance_bbo);
    fv.on_event(&gate_bbo);

    // Before any MarkFunding arrives: funding_rate_bps & mark_vs_mid_bps MUST be None (never 0.0!).
    assert!(snap0.funding_rate_bps.is_none());
    assert!(snap0.mark_vs_mid_bps.is_none());

    // Malformed MarkFunding (negative or zero mark_px / index_px) is rejected & counted, leaving state None.
    for (bad_mark, bad_idx) in [(-100, px(100.0)), (0, px(100.0)), (px(100.0), 0)] {
        let bad_mf = NormalizedEvent {
            venue: VenueId::GateFutures,
            symbol: sym,
            seq: 2,
            timings: EventTimings::from_wire(
                (t0 + 100 * MS_NS as i64) as u64,
                t0 + 100 * MS_NS as i64,
                0,
            ),
            payload: MarketEvent::MarkFunding {
                mark_px: bad_mark,
                index_px: bad_idx,
                funding_rate_e8: 10_000,
                next_funding_ts_ns: 0,
            },
        };
        let rej_ext_before = ext.rejected_events();
        ext.on_event(&bad_mf);
        assert_eq!(ext.rejected_events(), rej_ext_before + 1);
    }

    // Valid MarkFunding: mark = 100.05 (+5 bps vs 100.00 mid), funding = +2.5 bps.
    let t_mf = t0 + 200 * MS_NS as i64;
    let good_mf = make_mark_funding(VenueId::GateFutures, sym, 100.05, 100.00, 2.5, t_mf, 3);
    let snap1 = ext.on_event(&good_mf).expect("snap after valid mark funding");
    assert!((snap1.funding_rate_bps.unwrap() - 2.5).abs() < 1e-6);
    assert!((snap1.mark_vs_mid_bps.unwrap() - 5.0).abs() < 1e-6);

    // Directional sweep trade on leader triggers `trade_through_active = true`.
    let t_sweep = t_mf + 50 * MS_NS as i64;
    let sweep = NormalizedEvent {
        venue: VenueId::BinanceFutures,
        symbol: sym,
        seq: 2,
        timings: EventTimings {
            exchange_ts_ns: t_sweep - 500_000,
            wire_recv_mono_ns: t_sweep as u64,
            wire_recv_wall_ns: t_sweep,
            parsed_mono_ns: t_sweep as u64 + 100,
            deduped_mono_ns: t_sweep as u64 + 200,
            winner_conn_id: 0,
        },
        payload: MarketEvent::Trade {
            price: px(100.08), // strictly above Binance ask 100.01
            qty: 2 * SCALE,
            aggressor_side: Side::Bid,
            trade_id: 42,
        },
    };
    fv.on_event(&sweep);

    let diag = fv.diagnostics(t_sweep as u64);
    assert!(diag.dispersion_bps.is_some());
    assert!(diag.excess_wire_lag_ns.is_some());
    assert!(diag.move_lag_var_bps2.is_some());
    assert!(diag.trade_through_active);

    // After staleness expiry (> 2_000ms), MarkFunding reverts fail-closed to None!
    let t_stale = (t_mf as u64) + 2_500 * MS_NS;
    let stale_snap = ext
        .snapshot(VenueId::GateFutures, sym, t_stale)
        .expect("bbo still exists");
    assert!(stale_snap.funding_rate_bps.is_none());
    assert!(stale_snap.mark_vs_mid_bps.is_none());
}

#[test]
fn signal_miner_ingests_mark_funding_exports_valid_artifact_and_preserves_zero_lookahead() {
    let sym = SymbolId(0);
    let base_ns: i64 = 1_796_800_000_000_000_000;
    let step_ns: i64 = 250 * MS_NS as i64;
    let steps: usize = 360; // 90 seconds at 250ms

    let mut events = Vec::with_capacity(steps * 3);
    let mut mid = 100.0_f64;
    let mut prev_mark_basis_bps = 0.0_f64;
    for (seq, i) in (1u64..).zip(0..steps) {
        let ts = base_ns + (i as i64) * step_ns;
        // Target mid mean-reverts toward prior mark_vs_mid_bps + small deterministic oscillation
        mid *= 1.0 + (0.4 * prev_mark_basis_bps) * 1e-4;
        let signal_bps = match i % 6 {
            0 | 1 => 3.5,
            2 => 1.0,
            3 | 4 => -3.5,
            _ => -1.0,
        };
        let obi_shift = if signal_bps > 0.0 { 3.0 } else { -3.0 };

        events.push(make_bbo(
            VenueId::BinanceFutures,
            sym,
            mid * (1.0 + 0.5 * signal_bps * 1e-4),
            1.0,
            5.0,
            5.0,
            ts,
            seq,
        ));
        events.push(make_bbo(
            VenueId::GateFutures,
            sym,
            mid,
            1.5,
            5.0 + obi_shift,
            5.0 - obi_shift,
            ts + 5 * MS_NS as i64,
            seq,
        ));
        events.push(make_mark_funding(
            VenueId::GateFutures,
            sym,
            mid * (1.0 + signal_bps * 1e-4),
            mid,
            0.5 * signal_bps,
            ts + 10 * MS_NS as i64,
            seq,
        ));
        prev_mark_basis_bps = signal_bps;
    }

    let run_mine = |ev_slice: &[NormalizedEvent]| {
        let mut cfg = SignalMinerConfig::new(VenueId::GateFutures, sym);
        cfg.sample_ms = 250;
        cfg.horizons_ms = vec![250, 500];
        cfg.embargo_ms = Some(1_000);
        cfg.ledger_trials = 15;
        let mut miner = SignalMiner::new(cfg).unwrap();
        for ev in ev_slice {
            miner.on_event(ev);
        }
        let mut rep = miner.finalize().unwrap();
        rep.symbol_name = Some("BTC-USDT".to_string());
        rep
    };

    let report = run_mine(&events);
    assert_eq!(report.ledger_trials, 15);
    assert_eq!(report.diagnostics.mark_funding_events, steps as u64);
    assert!(report.verdict.psr_prob.is_some());
    assert!(report.verdict.deflated_sharpe.is_some());
    assert!(
        report
            .signals
            .iter()
            .any(|s| s.name == "mark_vs_mid_bps" && !s.constant_in_train),
        "mark_vs_mid_bps must be active in Train when MarkFunding is present"
    );
    assert!(
        report
            .signals
            .iter()
            .any(|s| s.name == "funding_rate_bps" && !s.constant_in_train),
        "funding_rate_bps must be active in Train when MarkFunding is present"
    );

    // Missing symbol_name on SignalMineReport must fail closed (Finding 13), never fall back to id.
    let mut unnamed_report = report.clone();
    unnamed_report.symbol_name = None;
    assert_eq!(
        SignalModelArtifact::from_report(&unnamed_report, ExportProvenanceContext::default()),
        Err(SignalModelError::EmptySymbol)
    );
    unnamed_report.symbol_name = Some("   ".to_string());
    assert_eq!(
        SignalModelArtifact::from_report(&unnamed_report, ExportProvenanceContext::default()),
        Err(SignalModelError::EmptySymbol)
    );

    let artifact = SignalModelArtifact::from_report(
        &report,
        ExportProvenanceContext {
            git_sha: Some("testsha".to_string()),
            dataset_index_sha256: Some("testdigest".to_string()),
            regime_gates: None,
        },
    )
    .expect("export valid SignalModelArtifact");
    assert_eq!(artifact.provenance.ledger_trials, 15);
    assert_eq!(artifact.provenance.deflated_sharpe, report.verdict.deflated_sharpe);
    assert_eq!(artifact.provenance.oos_ic, Some(report.verdict.stacked_oos_ic));
    assert_eq!(
        artifact.requires_funding(),
        artifact
            .features
            .iter()
            .any(|f| FeatureId::from_canonical_name(&f.name)
                .unwrap()
                .uses_funding_stream())
    );
    assert_eq!(artifact.feature_config, report.feature_config.unwrap());

    // Mutate the last 20% of events (strictly in OOS Test) and verify exported artifact
    // weights/means/stds are BIT-IDENTICAL (zero Test leakage!).
    let mut mutated = events.clone();
    let test_tail_start = (mutated.len() * 4) / 5;
    for ev in &mut mutated[test_tail_start..] {
        if let MarketEvent::Bbo { bid_px, ask_px, .. } = &mut ev.payload {
            *bid_px += 50 * SCALE;
            *ask_px += 50 * SCALE;
        }
    }
    let report_mut = run_mine(&mutated);
    let artifact_mut =
        SignalModelArtifact::from_report(&report_mut, ExportProvenanceContext::default())
            .expect("export mutated artifact");

    assert_eq!(artifact.primary_horizon_ms, artifact_mut.primary_horizon_ms);
    assert_eq!(artifact.ensemble_kind, artifact_mut.ensemble_kind);
    assert_eq!(artifact.chosen_lambda, artifact_mut.chosen_lambda);
    assert_eq!(artifact.intercept, artifact_mut.intercept);
    assert_eq!(artifact.features, artifact_mut.features);

    // OnlineSignalFeatureTracker::from_artifact + StackedSignalEvaluator execute cleanly on the stream.
    let eval = StackedSignalEvaluator::try_from_artifact(&artifact).expect("compile evaluator");
    let mut tracker =
        OnlineSignalFeatureTracker::from_artifact(&artifact, sym).expect("init tracker from artifact");
    let mut ready_count = 0usize;
    for ev in &events {
        let now_ns = ev.timings.wire_recv_mono_ns;
        tracker.on_event(ev, now_ns);
        if let Some(snap) = tracker.snapshot(now_ns)
            && let SignalPrediction::Ready {
                predicted_return_bps,
                ..
            } = eval.predict(&snap)
        {
            assert!(predicted_return_bps.is_finite());
            ready_count += 1;
        }
    }
    assert!(ready_count > 100);
}

#[test]
fn online_tracker_counts_every_rejected_event_ooo_clamp_and_zero_fill() {
    let sym = SymbolId(0);
    let cfg = SignalFeatureConfig::from_params(VenueId::GateFutures, 1_000, 2_000, 15_000.0, 5_000.0);
    let mut tracker =
        OnlineSignalFeatureTracker::from_config(VenueId::GateFutures, sym, cfg).unwrap();

    let t0 = 10_000 * MS_NS;
    // 1. Seed target and leader BBOs.
    tracker.on_event(
        &make_bbo(VenueId::GateFutures, sym, 100.0, 1.0, 5.0, 5.0, t0 as i64, 1),
        t0,
    );
    tracker.on_event(
        &make_bbo(VenueId::BinanceFutures, sym, 100.0, 1.0, 5.0, 5.0, (t0 + 10 * MS_NS) as i64, 2),
        t0 + 10 * MS_NS,
    );

    // 2. Invalid BBO (crossed), unseeded BookDelta, invalid Trade (qty=0), invalid MarkFunding (mark_px=0).
    let mut bad_bbo = make_bbo(VenueId::GateFutures, sym, 100.0, 1.0, 5.0, 5.0, (t0 + 20 * MS_NS) as i64, 3);
    bad_bbo.payload = MarketEvent::Bbo {
        bid_px: px(101.0),
        bid_qty: SCALE,
        ask_px: px(100.0),
        ask_qty: SCALE,
    };
    tracker.on_event(&bad_bbo, t0 + 20 * MS_NS);

    let unseeded_delta = NormalizedEvent {
        venue: VenueId::GateFutures,
        symbol: sym,
        seq: 4,
        timings: EventTimings::from_wire(t0 + 25 * MS_NS, (t0 + 25 * MS_NS) as i64, 0),
        payload: MarketEvent::BookDelta {
            side: Side::Bid,
            price: px(99.9),
            qty: SCALE,
            is_last_in_batch: true,
        },
    };
    tracker.on_event(&unseeded_delta, t0 + 25 * MS_NS);

    let bad_trade = NormalizedEvent {
        venue: VenueId::GateFutures,
        symbol: sym,
        seq: 5,
        timings: EventTimings::from_wire(t0 + 30 * MS_NS, (t0 + 30 * MS_NS) as i64, 0),
        payload: MarketEvent::Trade {
            price: px(100.0),
            qty: 0,
            aggressor_side: Side::Bid,
            trade_id: 1,
        },
    };
    tracker.on_event(&bad_trade, t0 + 30 * MS_NS);

    let bad_mf = NormalizedEvent {
        venue: VenueId::GateFutures,
        symbol: sym,
        seq: 6,
        timings: EventTimings::from_wire(t0 + 35 * MS_NS, (t0 + 35 * MS_NS) as i64, 0),
        payload: MarketEvent::MarkFunding {
            mark_px: 0,
            index_px: px(100.0),
            funding_rate_e8: 10_000,
            next_funding_ts_ns: 0,
        },
    };
    tracker.on_event(&bad_mf, t0 + 35 * MS_NS);

    // 3. Out-of-order event (earlier timestamp than t0 + 35ms) is counted and clamped.
    tracker.on_event(
        &make_bbo(VenueId::GateFutures, sym, 100.01, 1.0, 5.0, 5.0, (t0 + 15 * MS_NS) as i64, 7),
        t0 + 15 * MS_NS,
    );

    // Snapshot while leader lacks 100ms/500ms/2s history and target lacks MarkFunding -> counted!
    let _ = tracker.snapshot(t0 + 40 * MS_NS).expect("valid snapshot");

    // Advance past 1_000ms staleness while refreshing only target -> leader goes stale -> counted!
    let t_stale = t0 + 1_500 * MS_NS;
    tracker.on_event(
        &make_bbo(VenueId::GateFutures, sym, 100.02, 1.0, 5.0, 5.0, t_stale as i64, 8),
        t_stale,
    );
    let _ = tracker.snapshot(t_stale).expect("valid snapshot with stale leader");

    let d = tracker.diagnostics();
    assert_eq!(d.rejected_events, 4, "4 invalid events must be counted: {d:?}");
    assert_eq!(d.rejected_mark_funding_events, 1);
    assert_eq!(d.ooo_clamped_events, 1);
    assert!(d.missing_history_return_fills >= 3, "missing lookbacks must be counted: {d:?}");
    assert!(d.missing_optional_feature_fills >= 2, "missing MarkFunding must be counted: {d:?}");
    assert_eq!(d.stale_leader_feature_fills, 1, "stale leader fill must be counted: {d:?}");
}

#[test]
fn feature_id_round_trips_all_base_diagnostic_and_leader_names() {
    for name in [
        "obi_l1",
        "obi_l5",
        "microprice_skew_bps",
        "spread_bps",
        "tfi_250ms",
        "tfi_2s",
        "tfi_10s",
        "quote_imb_1s",
        "trade_lead_200ms",
        "vol_ewma",
        "leader_consensus_bps",
        "spread_ratio_xvenue",
        "leader_tfi_1s",
        "funding_rate_bps",
        "mark_vs_mid_bps",
        "fv_dispersion_bps",
        "fv_excess_wire_lag_ms",
        "fv_move_lag_var_bps2",
        "fv_trade_through_active",
        "basis_demeaned_binance_futures",
        "ret_bybit_linear_100ms",
        "ret_okx_swap_500ms",
        "ret_hyperliquid_2s",
    ] {
        let fid = FeatureId::from_canonical_name(name).expect("valid feature name");
        assert_eq!(fid.canonical_name(), name);
    }
}

#[test]
fn mid_batch_crossed_book_deltas_keep_feature_fv_synchronized() {
    use mm_core::BookLevel;
    let sym = SymbolId(0);
    let base_ts: u64 = 1_750_000_000_000_000_000;
    let mut artifact = valid_sample_artifact();
    artifact.target_venue = VenueId::Lighter;
    artifact.feature_config = SignalFeatureConfig::for_target(VenueId::Lighter);
    artifact.required_streams = RequiredStreams { funding: false };
    artifact.features = vec![
        ModelFeatureSpec {
            name: "obi_l1".to_string(),
            mean: 0.0,
            std: 1.0,
            weight: 0.5,
        },
        ModelFeatureSpec {
            name: "fv_dispersion_bps".to_string(),
            mean: 0.0,
            std: 1.0,
            weight: 0.2,
        },
    ];
    let mut tracker = OnlineSignalFeatureTracker::from_artifact(&artifact, sym).unwrap();

    // Seed Binance leader at 100.35 and Lighter book at bid 100.0, asks [100.1, 100.2, 100.4].
    tracker.on_event(
        &make_bbo(VenueId::BinanceFutures, sym, 100.35, 1.0, 5.0, 5.0, base_ts as i64, 1),
        base_ts,
    );
    let snap = NormalizedEvent {
        venue: VenueId::Lighter,
        symbol: sym,
        seq: 1,
        timings: EventTimings::from_wire(base_ts, base_ts as i64, 0),
        payload: MarketEvent::BookSnapshot {
            bids: vec![BookLevel::new(px(100.0), SCALE)],
            asks: vec![
                BookLevel::new(px(100.1), SCALE),
                BookLevel::new(px(100.2), SCALE),
                BookLevel::new(px(100.4), SCALE),
            ],
        },
    };
    tracker.on_event(&snap, base_ts);

    // Lighter-style up-move batch: new bid 100.3 arrives BEFORE old asks 100.1 and 100.2 are
    // removed (temporarily crossing the book mid-batch), followed by a new bid at 100.35.
    let t1 = base_ts + 50 * MS_NS;
    let delta = |side: Side, price_f: f64, qty: i64, seq: u64, ts: u64, last: bool| NormalizedEvent {
        venue: VenueId::Lighter,
        symbol: sym,
        seq,
        timings: EventTimings::from_wire(ts, ts as i64, 0),
        payload: MarketEvent::BookDelta {
            side,
            price: px(price_f),
            qty,
            is_last_in_batch: last,
        },
    };
    tracker.on_event(&delta(Side::Bid, 100.3, SCALE, 2, t1, false), t1);
    tracker.on_event(&delta(Side::Ask, 100.1, 0, 3, t1, false), t1);
    tracker.on_event(&delta(Side::Ask, 100.2, 0, 4, t1, true), t1);
    let t2 = t1 + 50 * MS_NS;
    tracker.on_event(&delta(Side::Bid, 100.35, SCALE, 5, t2, true), t2);
    tracker.on_event(
        &make_bbo(VenueId::BinanceFutures, sym, 100.375, 1.0, 5.0, 5.0, t2 as i64, 2),
        t2,
    );

    let snap_feat = tracker
        .snapshot(t2)
        .expect("snapshot must succeed after mid-batch crossing resolves");
    let disp = snap_feat
        .fv_dispersion_bps
        .expect("feature_fv must remain fresh and produce finite dispersion");
    assert!(disp.is_finite() && disp < 5.0, "unexpected dispersion: {disp}");
}
