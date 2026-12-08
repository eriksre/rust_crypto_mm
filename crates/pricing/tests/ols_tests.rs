use mm_pricing::{IncrementalOls, OlsError, RankOneForgettingOls, RollingOls};

/// Independent analytical dense linear solver (Gaussian elimination with partial pivoting)
/// used strictly inside tests to cross-check online OLS against exact closed-form normal equations.
fn solve_dense_gauss_jordan<const P: usize>(mut a: [[f64; P]; P], mut b: [f64; P]) -> [f64; P] {
    for col in 0..P {
        let mut pivot_row = col;
        let mut max_abs = a[col][col].abs();
        for (r, row) in a.iter().enumerate().skip(col + 1) {
            if row[col].abs() > max_abs {
                max_abs = row[col].abs();
                pivot_row = r;
            }
        }
        assert!(max_abs > 1e-15, "test matrix is singular");
        if pivot_row != col {
            a.swap(col, pivot_row);
            b.swap(col, pivot_row);
        }
        let piv = a[col][col];
        for cell in &mut a[col][col..] {
            *cell /= piv;
        }
        b[col] /= piv;

        for r in 0..P {
            if r == col {
                continue;
            }
            let factor = a[r][col];
            for j in col..P {
                a[r][j] -= factor * a[col][j];
            }
            b[r] -= factor * b[col];
        }
    }
    b
}

/// Deterministic pseudo-random generator (xorshift64*) for reproducible tests with zero external deps.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed)
    }

    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }

    /// Uniform float in `[-1.0, 1.0]`.
    fn uniform_sym(&mut self) -> f64 {
        let u = (self.next_u64() >> 11) as f64 * (1.0 / ((1u64 << 53) as f64));
        2.0 * u - 1.0
    }
}

#[test]
fn exact_linear_ground_truth_within_1e_9() {
    // True linear relationship: y = 2.0 + 3.5 * x1 - 1.2 * x2
    let true_beta = [2.0, 3.5, -1.2];
    let mut rng = Rng::new(0xdead_beef_cafe_1234);

    let mut inc = IncrementalOls::<3>::new(0.0).unwrap();
    let mut rolling = RollingOls::<3>::new(200, 0.0).unwrap();
    // With forgetting = 0.995 and 3,000 samples, lambda^3000 * initial_ridge < 1e-12.
    let mut rls_forget = RankOneForgettingOls::<3>::new(0.995, 1e-6).unwrap();
    // With forgetting = 1.0 and tiny initial ridge, converges to exact OLS.
    let mut rls_exact = RankOneForgettingOls::<3>::new(1.0, 1e-12).unwrap();

    for _ in 0..3_000 {
        let x1 = rng.uniform_sym() * 5.0;
        let x2 = rng.uniform_sym() * 3.0;
        let x = [1.0, x1, x2];
        let y = true_beta[0] + true_beta[1] * x1 + true_beta[2] * x2;

        assert!(inc.update(&x, y));
        assert!(rolling.update(&x, y));
        assert!(rls_forget.update(&x, y));
        assert!(rls_exact.update(&x, y));
    }

    assert_eq!(inc.samples(), 3_000);
    assert_eq!(rolling.samples(), 200);
    assert_eq!(rolling.total_updates(), 3_000);
    assert_eq!(rls_forget.samples(), 3_000);
    assert_eq!(rls_exact.samples(), 3_000);

    for (name, betas) in [
        ("IncrementalOls", inc.betas()),
        ("RollingOls", rolling.betas()),
        ("RankOneForgettingOls(0.995)", rls_forget.betas()),
        ("RankOneForgettingOls(1.0)", rls_exact.betas()),
    ] {
        for i in 0..3 {
            let err = (betas[i] - true_beta[i]).abs();
            assert!(
                err < 1e-9,
                "{name} beta[{i}] = {}, expected {}, err = {err:e}",
                betas[i],
                true_beta[i]
            );
        }
    }

    let query = [1.0, 1.5, -2.5];
    let expected_y = 2.0 + 3.5 * 1.5 - 1.2 * (-2.5);
    assert!((inc.predict(&query) - expected_y).abs() < 1e-9);
    assert!((rolling.predict(&query) - expected_y).abs() < 1e-9);
    assert!((rls_forget.predict(&query) - expected_y).abs() < 1e-9);

    assert!((inc.r2() - 1.0).abs() < 1e-9);
    assert!((rolling.r2() - 1.0).abs() < 1e-9);
    assert!((rls_forget.r2() - 1.0).abs() < 1e-9);
    assert!(inc.residual_std() < 1e-6);
    assert!(rolling.residual_std() < 1e-6);
    assert!(rls_forget.residual_std() < 1e-6);
}

#[test]
fn matches_closed_form_analytical_normal_equations_on_noisy_data() {
    let mut rng = Rng::new(42);
    let n = 400usize;
    let window = 120usize;
    let ridge = 0.25;
    let lambda = 0.99;
    let rls_alpha = 0.1;

    let mut xs = Vec::with_capacity(n);
    let mut ys = Vec::with_capacity(n);

    let mut inc = IncrementalOls::<3>::new(ridge).unwrap();
    let mut rolling = RollingOls::<3>::new(window, ridge).unwrap();
    let mut rls = RankOneForgettingOls::<3>::new(lambda, rls_alpha).unwrap();

    for _ in 0..n {
        let x1 = rng.uniform_sym() * 4.0;
        let x2 = rng.uniform_sym() * 2.0;
        let noise = rng.uniform_sym() * 0.5;
        let x = [1.0, x1, x2];
        let y = 2.0 + 3.5 * x1 - 1.2 * x2 + noise;
        xs.push(x);
        ys.push(y);

        inc.update(&x, y);
        rolling.update(&x, y);
        rls.update(&x, y);
    }

    // Exact closed-form for IncrementalOls: (X'X + ridge*I)^-1 X'y
    let mut a_inc = [[0.0; 3]; 3];
    let mut b_inc = [0.0; 3];
    for t in 0..n {
        for i in 0..3 {
            b_inc[i] += xs[t][i] * ys[t];
            for j in 0..3 {
                a_inc[i][j] += xs[t][i] * xs[t][j];
            }
        }
    }
    for (i, row) in a_inc.iter_mut().enumerate() {
        row[i] += ridge;
    }
    let exact_inc = solve_dense_gauss_jordan(a_inc, b_inc);

    // Exact closed-form for RollingOls over trailing `window` observations.
    let mut a_roll = [[0.0; 3]; 3];
    let mut b_roll = [0.0; 3];
    for t in (n - window)..n {
        for i in 0..3 {
            b_roll[i] += xs[t][i] * ys[t];
            for j in 0..3 {
                a_roll[i][j] += xs[t][i] * xs[t][j];
            }
        }
    }
    for (i, row) in a_roll.iter_mut().enumerate() {
        row[i] += ridge;
    }
    let exact_roll = solve_dense_gauss_jordan(a_roll, b_roll);

    // Exact closed-form for RankOneForgettingOls: (X' W X + lambda^n * alpha * I)^-1 X' W y
    let mut a_rls = [[0.0; 3]; 3];
    let mut b_rls = [0.0; 3];
    for t in 0..n {
        let w = lambda.powi((n - 1 - t) as i32);
        for i in 0..3 {
            b_rls[i] += w * xs[t][i] * ys[t];
            for j in 0..3 {
                a_rls[i][j] += w * xs[t][i] * xs[t][j];
            }
        }
    }
    let prior_scale = lambda.powi(n as i32) * rls_alpha;
    for (i, row) in a_rls.iter_mut().enumerate() {
        row[i] += prior_scale;
    }
    let exact_rls = solve_dense_gauss_jordan(a_rls, b_rls);

    for i in 0..3 {
        assert!((inc.betas()[i] - exact_inc[i]).abs() < 1e-10);
        assert!((rolling.betas()[i] - exact_roll[i]).abs() < 1e-10);
        assert!(
            (rls.betas()[i] - exact_rls[i]).abs() < 1e-10,
            "RLS beta[{i}] mismatch: got {}, exact {}",
            rls.betas()[i],
            exact_rls[i]
        );
    }

    // Verify exact R^2 and residual_std on IncrementalOls against direct residual computation.
    let mean_y = ys.iter().sum::<f64>() / (n as f64);
    let sst: f64 = ys.iter().map(|y| (y - mean_y).powi(2)).sum();
    let sse: f64 = xs
        .iter()
        .zip(ys.iter())
        .map(|(x, y)| {
            let pred = exact_inc[0] * x[0] + exact_inc[1] * x[1] + exact_inc[2] * x[2];
            (y - pred).powi(2)
        })
        .sum();
    let expected_r2 = 1.0 - sse / sst;
    let expected_std = (sse / ((n - 3) as f64)).sqrt();
    assert!((inc.r2() - expected_r2).abs() < 1e-10);
    assert!((inc.residual_std() - expected_std).abs() < 1e-10);
}

#[test]
fn stability_100k_updates_with_regime_shift_and_zero_drift() {
    let mut rng = Rng::new(20_260_912);
    let window = 500usize;
    let mut rls = RankOneForgettingOls::<3>::new(0.995, 1e-3).unwrap();
    let mut rolling = RollingOls::<3>::new(window, 0.0).unwrap();

    let regime1 = [2.0, 3.5, -1.2];
    let regime2 = [-4.0, -1.75, 2.8];

    let mut tail_samples = Vec::with_capacity(window);

    for step in 0..100_000usize {
        let beta = if step < 50_000 { regime1 } else { regime2 };
        let x1 = rng.uniform_sym() * 3.0;
        let x2 = rng.uniform_sym() * 2.5;
        let noise = rng.uniform_sym() * 0.05;
        let x = [1.0, x1, x2];
        let y = beta[0] + beta[1] * x1 + beta[2] * x2 + noise;

        assert!(rls.update(&x, y));
        assert!(rolling.update(&x, y));

        if step >= 100_000 - window {
            tail_samples.push((x, y));
        }

        // Check mid-run adaptation shortly after the regime shift (within 1,500 ticks).
        if step == 51_500 {
            let b_rls = rls.betas();
            let b_roll = rolling.betas();
            for i in 0..3 {
                assert!(
                    (b_rls[i] - regime2[i]).abs() < 0.05,
                    "RLS failed to adapt rapidly after regime shift: beta[{i}]={}, expected {}",
                    b_rls[i],
                    regime2[i]
                );
                assert!(
                    (b_roll[i] - regime2[i]).abs() < 0.05,
                    "RollingOls failed to adapt after regime shift: beta[{i}]={}, expected {}",
                    b_roll[i],
                    regime2[i]
                );
            }
        }

        if step % 10_000 == 9_999 {
            let b_rls = rls.betas();
            let b_roll = rolling.betas();
            assert!(b_rls.iter().all(|v| v.is_finite()));
            assert!(b_roll.iter().all(|v| v.is_finite()));
            assert!(rls.r2().is_finite() && rls.residual_std().is_finite());
            assert!(rolling.r2().is_finite() && rolling.residual_std().is_finite());
        }
    }

    assert_eq!(rls.resets(), 0, "well-conditioned stream should not trigger resets");
    assert!(rolling.recomputations() >= 100, "periodic recompute guard should fire");

    // Verify exact symmetry & positive-definiteness of P_inv after 100k Sherman-Morrison steps.
    let p = rls.p_inv();
    for i in 0..3 {
        assert!(p[i][i].is_finite() && p[i][i] > 0.0);
        for j in 0..3 {
            assert_eq!(p[i][j], p[j][i], "P_inv must remain strictly symmetric");
        }
    }

    // Verify RollingOls has zero accumulated floating-point drift vs fresh exact OLS on last 500 ticks.
    let mut fresh = IncrementalOls::<3>::new(0.0).unwrap();
    for (x, y) in &tail_samples {
        fresh.update(x, *y);
    }
    for i in 0..3 {
        let drift = (rolling.betas()[i] - fresh.betas()[i]).abs();
        assert!(
            drift < 1e-9,
            "RollingOls drifted after 100k ticks: beta[{i}] drift = {drift:e}"
        );
    }
}

#[test]
fn guards_reject_non_finite_and_recover_from_covariance_windup() {
    let mut inc = IncrementalOls::<2>::new(0.0).unwrap();
    let mut rolling = RollingOls::<2>::new(16, 0.0).unwrap();
    let mut rls = RankOneForgettingOls::<2>::new(0.99, 1e-2)
        .unwrap()
        .with_max_p_diag(1e6)
        .unwrap();

    // Feed valid data, then NaN/Inf.
    for i in 1..=10 {
        let x = [1.0, i as f64];
        let y = 1.0 + 2.0 * (i as f64);
        assert!(inc.update(&x, y));
        assert!(rolling.update(&x, y));
        assert!(rls.update(&x, y));
    }

    let snap_inc = inc.betas();
    let snap_roll = rolling.betas();
    let snap_rls = rls.betas();

    assert!(!inc.update(&[1.0, f64::NAN], 5.0));
    assert!(!inc.update(&[1.0, 2.0], f64::INFINITY));
    assert!(!rolling.update(&[f64::NEG_INFINITY, 1.0], 2.0));
    assert!(!rls.update(&[1.0, 2.0], f64::NAN));

    assert_eq!(inc.betas(), snap_inc);
    assert_eq!(rolling.betas(), snap_roll);
    assert_eq!(rls.betas(), snap_rls);
    assert_eq!(inc.rejected_samples(), 2);
    assert_eq!(rolling.rejected_samples(), 1);
    assert_eq!(rls.rejected_samples(), 1);

    // Force covariance windup along unexcited dimension x[1] == 0 with lambda = 0.99.
    for _ in 0..3_000 {
        let _ = rls.update(&[1.0, 0.0], 1.0);
        assert!(rls.betas().iter().all(|v| v.is_finite()));
        assert!(rls.p_inv()[1][1].is_finite() && rls.p_inv()[1][1] > 0.0);
    }
    assert!(
        rls.resets() > 0,
        "covariance windup guard must reset before overflow"
    );

    // Confirm invalid parameters fail loudly.
    assert!(matches!(
        IncrementalOls::<0>::new(0.0),
        Err(OlsError::ZeroFeatures)
    ));
    assert!(matches!(
        IncrementalOls::<2>::new(-1.0),
        Err(OlsError::InvalidRidge(_))
    ));
    assert!(matches!(
        RollingOls::<2>::new(0, 0.0),
        Err(OlsError::ZeroWindow)
    ));
    assert!(matches!(
        RankOneForgettingOls::<2>::new(0.0, 1e-2),
        Err(OlsError::InvalidForgettingFactor(_))
    ));
    assert!(matches!(
        RankOneForgettingOls::<2>::new(1.01, 1e-2),
        Err(OlsError::InvalidForgettingFactor(_))
    ));
    assert!(matches!(
        RankOneForgettingOls::<2>::new(0.99, 0.0),
        Err(OlsError::InvalidInitialRidge(_))
    ));
}
