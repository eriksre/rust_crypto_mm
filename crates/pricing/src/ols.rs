use thiserror::Error;

/// Errors returned when constructing online regression models with invalid parameters.
#[derive(Debug, Error, Clone, PartialEq)]
pub enum OlsError {
    #[error("feature dimension P must be at least 1")]
    ZeroFeatures,
    #[error("ridge penalty must be finite and >= 0, got {0}")]
    InvalidRidge(f64),
    #[error("forgetting factor must be finite and in (0, 1], got {0}")]
    InvalidForgettingFactor(f64),
    #[error("initial ridge must be finite and > 0, got {0}")]
    InvalidInitialRidge(f64),
    #[error("rolling window capacity must be at least 1")]
    ZeroWindow,
    #[error("recompute interval must be at least 1")]
    ZeroRecomputeInterval,
}

/// Solves `(A + ridge * I) * beta = b` for symmetric positive-definite `A` via lower-triangular
/// Cholesky (`A + ridge * I = L L^T`).
///
/// Stack-allocated, zero heap allocations. Precomputes `1 / L[i][i]` once per row so all
/// off-diagonal factorizations and triangular substitutions use `fmul` instead of `fdiv`.
#[inline]
fn cholesky_solve<const P: usize>(a: &[[f64; P]; P], ridge: f64, b: &[f64; P]) -> Option<[f64; P]> {
    let mut l = [[0.0_f64; P]; P];
    let mut inv_diag = [0.0_f64; P];

    for i in 0..P {
        for j in 0..i {
            let mut sum = a[i][j];
            for k in 0..j {
                sum -= l[i][k] * l[j][k];
            }
            l[i][j] = sum * inv_diag[j];
        }

        let mut diag = a[i][i] + ridge;
        for &lik in &l[i][..i] {
            diag -= lik * lik;
        }
        if !diag.is_finite() || diag <= 1e-24 {
            return None;
        }
        let lii = diag.sqrt();
        l[i][i] = lii;
        inv_diag[i] = 1.0 / lii;
    }

    // Forward substitution: L z = b
    let mut z = [0.0_f64; P];
    for i in 0..P {
        let mut sum = b[i];
        for k in 0..i {
            sum -= l[i][k] * z[k];
        }
        let val = sum * inv_diag[i];
        if !val.is_finite() {
            return None;
        }
        z[i] = val;
    }

    // Backward substitution: L^T beta = z
    let mut beta = [0.0_f64; P];
    for i in (0..P).rev() {
        let mut sum = z[i];
        for k in (i + 1)..P {
            sum -= l[k][i] * beta[k];
        }
        let val = sum * inv_diag[i];
        if !val.is_finite() {
            return None;
        }
        beta[i] = val;
    }

    Some(beta)
}

#[inline]
fn all_finite<const P: usize>(x: &[f64; P]) -> bool {
    x.iter().all(|v| v.is_finite())
}

#[inline]
fn dot<const P: usize>(a: &[f64; P], b: &[f64; P]) -> f64 {
    let mut acc = 0.0_f64;
    for i in 0..P {
        acc += a[i] * b[i];
    }
    acc
}

/// Computes `SSE = y'y - 2 beta' (X'y) + beta' (X'X) beta`, clamped to `>= 0.0`.
#[inline]
fn quadratic_sse<const P: usize>(
    xtx: &[[f64; P]; P],
    xty: &[f64; P],
    yty: f64,
    beta: &[f64; P],
) -> f64 {
    let mut b_xtx_b = 0.0_f64;
    let mut b_xty = 0.0_f64;
    for i in 0..P {
        let bi = beta[i];
        b_xty += bi * xty[i];
        let mut row = 0.0_f64;
        for j in 0..P {
            row += xtx[i][j] * beta[j];
        }
        b_xtx_b += bi * row;
    }
    let sse = yty - 2.0 * b_xty + b_xtx_b;
    if sse.is_finite() {
        sse.max(0.0)
    } else {
        0.0
    }
}

/// Exact incremental linear regression using stack-allocated sufficient statistics.
///
/// Maintains `X'X`, `X'y`, `y'y`, Welford centered sum-of-squares for `y`, and sample count `n`
/// with zero heap allocation on the hot path. Solves `(X'X + ridge * I) beta = X'y` on demand
/// via Cholesky decomposition.
///
/// Include `1.0` in `x` (e.g., `x[0] = 1.0`) when an intercept term is desired.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct IncrementalOls<const P: usize> {
    xtx: [[f64; P]; P],
    xty: [f64; P],
    yty: f64,
    mean_y: f64,
    sst: f64,
    n: u64,
    ridge: f64,
    rejected_samples: u64,
}

impl<const P: usize> IncrementalOls<P> {
    /// Creates an empty incremental OLS estimator with L2 ridge penalty `ridge >= 0.0`.
    pub fn new(ridge: f64) -> Result<Self, OlsError> {
        if P == 0 {
            return Err(OlsError::ZeroFeatures);
        }
        if !ridge.is_finite() || ridge < 0.0 {
            return Err(OlsError::InvalidRidge(ridge));
        }
        Ok(Self {
            xtx: [[0.0; P]; P],
            xty: [0.0; P],
            yty: 0.0,
            mean_y: 0.0,
            sst: 0.0,
            n: 0,
            ridge,
            rejected_samples: 0,
        })
    }

    /// Resets all sufficient statistics while preserving `ridge`.
    pub fn reset(&mut self) {
        self.xtx = [[0.0; P]; P];
        self.xty = [0.0; P];
        self.yty = 0.0;
        self.mean_y = 0.0;
        self.sst = 0.0;
        self.n = 0;
    }

    /// Incorporates observation `(x, y)` into the exact sufficient statistics.
    ///
    /// Rejects non-finite inputs without mutating statistics and returns `false`.
    #[inline]
    pub fn update(&mut self, x: &[f64; P], y: f64) -> bool {
        if !y.is_finite() || !all_finite(x) {
            self.rejected_samples += 1;
            return false;
        }

        for i in 0..P {
            let xi = x[i];
            self.xty[i] += xi * y;
            self.xtx[i][i] += xi * xi;
            for j in (i + 1)..P {
                let prod = xi * x[j];
                self.xtx[i][j] += prod;
                self.xtx[j][i] += prod;
            }
        }
        self.yty += y * y;
        self.n += 1;

        // Welford update for numerically stable centered SST.
        let delta = y - self.mean_y;
        self.mean_y += delta / (self.n as f64);
        let delta2 = y - self.mean_y;
        self.sst = (self.sst + delta * delta2).max(0.0);

        true
    }

    /// Solves `(X'X + ridge * I) beta = X'y` via Cholesky decomposition.
    ///
    /// Returns `None` if no observations have been seen or the system is numerically singular.
    #[inline]
    pub fn try_betas(&self) -> Option<[f64; P]> {
        if self.n == 0 {
            return None;
        }
        cholesky_solve(&self.xtx, self.ridge, &self.xty)
    }

    /// Returns fitted regression coefficients, or zeros if underdetermined/singular.
    #[inline]
    pub fn betas(&self) -> [f64; P] {
        self.try_betas().unwrap_or([0.0; P])
    }

    /// Fallible prediction checking finiteness of both inputs and output.
    #[inline]
    pub fn try_predict(&self, x: &[f64; P]) -> Option<f64> {
        if !all_finite(x) {
            return None;
        }
        let beta = self.try_betas()?;
        let y = dot(&beta, x);
        y.is_finite().then_some(y)
    }

    /// Predicts `x' beta` (returns `0.0` if underdetermined or inputs are non-finite).
    #[inline]
    pub fn predict(&self, x: &[f64; P]) -> f64 {
        self.try_predict(x).unwrap_or(0.0)
    }

    /// In-sample coefficient of determination `R^2 = 1 - SSE / SST`.
    #[inline]
    pub fn r2(&self) -> f64 {
        if self.n < 2 || self.sst <= 1e-18 {
            return 0.0;
        }
        let Some(beta) = self.try_betas() else {
            return 0.0;
        };
        let sse = quadratic_sse(&self.xtx, &self.xty, self.yty, &beta);
        let r2 = 1.0 - (sse / self.sst);
        if r2.is_finite() { r2 } else { 0.0 }
    }

    /// Unbiased residual standard deviation `sqrt(SSE / max(n - P, 1))`.
    #[inline]
    pub fn residual_std(&self) -> f64 {
        if self.n == 0 {
            return 0.0;
        }
        let Some(beta) = self.try_betas() else {
            return 0.0;
        };
        let sse = quadratic_sse(&self.xtx, &self.xty, self.yty, &beta);
        let dof = if self.n > P as u64 {
            (self.n - P as u64) as f64
        } else {
            self.n as f64
        };
        let std = (sse / dof).max(0.0).sqrt();
        if std.is_finite() { std } else { 0.0 }
    }

    #[inline]
    pub const fn samples(&self) -> u64 {
        self.n
    }

    #[inline]
    pub const fn rejected_samples(&self) -> u64 {
        self.rejected_samples
    }

    #[inline]
    pub const fn ridge(&self) -> f64 {
        self.ridge
    }

    #[inline]
    pub const fn xtx(&self) -> &[[f64; P]; P] {
        &self.xtx
    }

    #[inline]
    pub const fn xty(&self) -> &[f64; P] {
        &self.xty
    }

    #[inline]
    pub const fn yty(&self) -> f64 {
        self.yty
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct Sample<const P: usize> {
    x: [f64; P],
    y: f64,
}

impl<const P: usize> Default for Sample<P> {
    fn default() -> Self {
        Self {
            x: [0.0; P],
            y: 0.0,
        }
    }
}

/// Fixed-window exact rolling OLS with O(P^2) add/drop sufficient statistics and periodic
/// full-window exact recomputation to prevent floating-point cancellation drift over millions of ticks.
///
/// The ring buffer is allocated once at construction with fixed capacity `window`; `update` performs
/// zero heap allocations.
#[derive(Debug, Clone, PartialEq)]
pub struct RollingOls<const P: usize> {
    buf: Vec<Sample<P>>,
    window: usize,
    head: usize,
    len: usize,
    total_updates: u64,
    updates_since_recompute: u64,
    recompute_interval: u64,
    recomputations: u64,
    xtx: [[f64; P]; P],
    xty: [f64; P],
    yty: f64,
    sum_y: f64,
    ridge: f64,
    rejected_samples: u64,
}

impl<const P: usize> RollingOls<P> {
    /// Creates a rolling OLS estimator over the most recent `window` observations.
    pub fn new(window: usize, ridge: f64) -> Result<Self, OlsError> {
        if P == 0 {
            return Err(OlsError::ZeroFeatures);
        }
        if window == 0 {
            return Err(OlsError::ZeroWindow);
        }
        if !ridge.is_finite() || ridge < 0.0 {
            return Err(OlsError::InvalidRidge(ridge));
        }
        let recompute_interval = (window.max(512)) as u64;
        Ok(Self {
            buf: vec![Sample::default(); window],
            window,
            head: 0,
            len: 0,
            total_updates: 0,
            updates_since_recompute: 0,
            recompute_interval,
            recomputations: 0,
            xtx: [[0.0; P]; P],
            xty: [0.0; P],
            yty: 0.0,
            sum_y: 0.0,
            ridge,
            rejected_samples: 0,
        })
    }

    /// Overrides how frequently (in updates) sufficient statistics are rebuilt from the ring buffer.
    pub fn with_recompute_interval(mut self, interval: u64) -> Result<Self, OlsError> {
        if interval == 0 {
            return Err(OlsError::ZeroRecomputeInterval);
        }
        self.recompute_interval = interval;
        Ok(self)
    }

    /// Clears the ring buffer and sufficient statistics.
    pub fn reset(&mut self) {
        self.head = 0;
        self.len = 0;
        self.updates_since_recompute = 0;
        self.xtx = [[0.0; P]; P];
        self.xty = [0.0; P];
        self.yty = 0.0;
        self.sum_y = 0.0;
    }

    /// Pushes `(x, y)` into the rolling window, evicting the oldest sample once full.
    ///
    /// Rejects non-finite inputs without mutating state and returns `false`.
    #[inline]
    pub fn update(&mut self, x: &[f64; P], y: f64) -> bool {
        if !y.is_finite() || !all_finite(x) {
            self.rejected_samples += 1;
            return false;
        }

        if self.len == self.window {
            let old = self.buf[self.head];
            self.buf[self.head] = Sample { x: *x, y };
            // Single fused pass over X'X and X'y when evicting and inserting simultaneously.
            for i in 0..P {
                let xi = x[i];
                let oxi = old.x[i];
                self.xty[i] += xi * y - oxi * old.y;
                self.xtx[i][i] += xi * xi - oxi * oxi;
                for j in (i + 1)..P {
                    let delta = xi * x[j] - oxi * old.x[j];
                    self.xtx[i][j] += delta;
                    self.xtx[j][i] += delta;
                }
            }
            self.yty += y * y - old.y * old.y;
            self.sum_y += y - old.y;
        } else {
            self.buf[self.head] = Sample { x: *x, y };
            self.len += 1;
            for i in 0..P {
                let xi = x[i];
                self.xty[i] += xi * y;
                self.xtx[i][i] += xi * xi;
                for j in (i + 1)..P {
                    let prod = xi * x[j];
                    self.xtx[i][j] += prod;
                    self.xtx[j][i] += prod;
                }
            }
            self.yty += y * y;
            self.sum_y += y;
        }

        self.head += 1;
        if self.head == self.window {
            self.head = 0;
        }

        self.total_updates += 1;
        self.updates_since_recompute += 1;

        let mut diag_ok = self.yty.is_finite() && self.yty >= 0.0;
        if diag_ok {
            for (i, row) in self.xtx.iter().enumerate() {
                let d = row[i];
                if !d.is_finite() || d < 0.0 {
                    diag_ok = false;
                    break;
                }
            }
        }

        if self.updates_since_recompute >= self.recompute_interval || !diag_ok {
            self.recompute_exact();
        }

        true
    }

    /// Rebuilds `X'X`, `X'y`, `y'y`, and `sum_y` exactly from the active ring buffer entries.
    pub fn recompute_exact(&mut self) {
        self.xtx = [[0.0; P]; P];
        self.xty = [0.0; P];
        self.yty = 0.0;
        self.sum_y = 0.0;

        let active = if self.len == self.window {
            &self.buf[..]
        } else {
            &self.buf[..self.len]
        };

        for s in active {
            for i in 0..P {
                let xi = s.x[i];
                self.xty[i] += xi * s.y;
                self.xtx[i][i] += xi * xi;
                for j in (i + 1)..P {
                    let prod = xi * s.x[j];
                    self.xtx[i][j] += prod;
                    self.xtx[j][i] += prod;
                }
            }
            self.yty += s.y * s.y;
            self.sum_y += s.y;
        }

        self.updates_since_recompute = 0;
        self.recomputations += 1;
    }

    #[inline]
    pub fn try_betas(&self) -> Option<[f64; P]> {
        if self.len == 0 {
            return None;
        }
        cholesky_solve(&self.xtx, self.ridge, &self.xty)
    }

    #[inline]
    pub fn betas(&self) -> [f64; P] {
        self.try_betas().unwrap_or([0.0; P])
    }

    #[inline]
    pub fn try_predict(&self, x: &[f64; P]) -> Option<f64> {
        if !all_finite(x) {
            return None;
        }
        let beta = self.try_betas()?;
        let y = dot(&beta, x);
        y.is_finite().then_some(y)
    }

    #[inline]
    pub fn predict(&self, x: &[f64; P]) -> f64 {
        self.try_predict(x).unwrap_or(0.0)
    }

    #[inline]
    pub fn r2(&self) -> f64 {
        if self.len < 2 {
            return 0.0;
        }
        let n_f = self.len as f64;
        let sst = (self.yty - (self.sum_y * self.sum_y) / n_f).max(0.0);
        if sst <= 1e-18 {
            return 0.0;
        }
        let Some(beta) = self.try_betas() else {
            return 0.0;
        };
        let sse = quadratic_sse(&self.xtx, &self.xty, self.yty, &beta);
        let r2 = 1.0 - (sse / sst);
        if r2.is_finite() { r2 } else { 0.0 }
    }

    #[inline]
    pub fn residual_std(&self) -> f64 {
        if self.len == 0 {
            return 0.0;
        }
        let Some(beta) = self.try_betas() else {
            return 0.0;
        };
        let sse = quadratic_sse(&self.xtx, &self.xty, self.yty, &beta);
        let dof = if self.len > P {
            (self.len - P) as f64
        } else {
            self.len as f64
        };
        let std = (sse / dof).max(0.0).sqrt();
        if std.is_finite() { std } else { 0.0 }
    }

    /// Number of active observations currently inside the rolling window (`<= window_capacity()`).
    #[inline]
    pub const fn samples(&self) -> u64 {
        self.len as u64
    }

    /// Lifetime count of valid updates ingested into this rolling window.
    #[inline]
    pub const fn total_updates(&self) -> u64 {
        self.total_updates
    }

    #[inline]
    pub const fn window_capacity(&self) -> usize {
        self.window
    }

    #[inline]
    pub const fn recomputations(&self) -> u64 {
        self.recomputations
    }

    #[inline]
    pub const fn rejected_samples(&self) -> u64 {
        self.rejected_samples
    }
}

/// Exponentially weighted Recursive Least Squares (RLS) using exact Sherman-Morrison rank-1 updates.
///
/// Maintains `P_t = (X' W X + lambda^t * initial_ridge * I)^(-1)` and `beta_t` in `Theta(P^2)`
/// per tick with zero matrix inversion and zero heap allocation on the hot path.
///
/// Includes:
/// - Exact symmetry enforcement on `P_t` every update.
/// - Exact O(1) exponentially weighted Welford SST and recursive SSE (`J_t = lambda J_{t-1} + e_t * eps_t`).
/// - Condition/divergence guard that detects non-finite entries, negative diagonals, or covariance
///   windup beyond `max_p_diag`, cleanly resetting covariance and incrementing `resets()`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RankOneForgettingOls<const P: usize> {
    p_inv: [[f64; P]; P],
    beta: [f64; P],
    forgetting_factor: f64,
    inv_lambda: f64,
    initial_ridge: f64,
    max_p_diag: f64,
    n: u64,
    w_sum: f64,
    mean_y: f64,
    sst: f64,
    sse: f64,
    active_dof: usize,
    resets: u64,
    rejected_samples: u64,
}

impl<const P: usize> RankOneForgettingOls<P> {
    /// Creates a forgetting RLS estimator with `forgetting_factor` in `(0, 1]` and
    /// `initial_ridge > 0` (`P_0 = (1 / initial_ridge) * I`).
    pub fn new(forgetting_factor: f64, initial_ridge: f64) -> Result<Self, OlsError> {
        if P == 0 {
            return Err(OlsError::ZeroFeatures);
        }
        if !forgetting_factor.is_finite() || forgetting_factor <= 0.0 || forgetting_factor > 1.0 {
            return Err(OlsError::InvalidForgettingFactor(forgetting_factor));
        }
        if !initial_ridge.is_finite() || initial_ridge <= 0.0 {
            return Err(OlsError::InvalidInitialRidge(initial_ridge));
        }

        let init_diag = 1.0 / initial_ridge;
        if !init_diag.is_finite() {
            return Err(OlsError::InvalidInitialRidge(initial_ridge));
        }

        let max_p_diag = (init_diag.max(1e9) * 1e4).min(1e15);
        let mut p_inv = [[0.0; P]; P];
        for (i, row) in p_inv.iter_mut().enumerate() {
            row[i] = init_diag;
        }

        Ok(Self {
            p_inv,
            beta: [0.0; P],
            forgetting_factor,
            inv_lambda: 1.0 / forgetting_factor,
            initial_ridge,
            max_p_diag,
            n: 0,
            w_sum: 0.0,
            mean_y: 0.0,
            sst: 0.0,
            sse: 0.0,
            active_dof: P,
            resets: 0,
            rejected_samples: 0,
        })
    }

    /// Sets a custom upper guard bound on `P_inv` diagonal entries to prevent covariance windup.
    pub fn with_max_p_diag(mut self, max_p_diag: f64) -> Result<Self, OlsError> {
        let min_allowed = 1.0 / self.initial_ridge;
        if !max_p_diag.is_finite() || max_p_diag <= min_allowed {
            return Err(OlsError::InvalidInitialRidge(max_p_diag));
        }
        self.max_p_diag = max_p_diag;
        Ok(self)
    }

    /// Resets `P_inv` to `(1 / initial_ridge) * I`, zeroes `beta`, and clears fit statistics.
    pub fn reset(&mut self) {
        let init_diag = 1.0 / self.initial_ridge;
        self.p_inv = [[0.0; P]; P];
        for (i, row) in self.p_inv.iter_mut().enumerate() {
            row[i] = init_diag;
        }
        self.beta = [0.0; P];
        self.n = 0;
        self.w_sum = 0.0;
        self.mean_y = 0.0;
        self.sst = 0.0;
        self.sse = 0.0;
    }

    /// Resets covariance on numerical divergence while preserving the reset counter.
    fn trigger_guard_reset(&mut self) {
        self.resets += 1;
        let init_diag = 1.0 / self.initial_ridge;
        self.p_inv = [[0.0; P]; P];
        for (i, row) in self.p_inv.iter_mut().enumerate() {
            row[i] = init_diag;
        }
        if !all_finite(&self.beta) {
            self.beta = [0.0; P];
        }
        self.w_sum = 0.0;
        self.mean_y = 0.0;
        self.sst = 0.0;
        self.sse = 0.0;
    }

    /// Applies one Sherman-Morrison rank-1 RLS update across all `P` features.
    ///
    /// Rejects non-finite inputs without mutating state and returns `false`.
    #[inline]
    pub fn update(&mut self, x: &[f64; P], y: f64) -> bool {
        if !y.is_finite() || !all_finite(x) {
            self.rejected_samples += 1;
            return false;
        }
        self.active_dof = P;

        if self.apply_rank1_full(x, y) {
            return true;
        }

        // Guard tripped (windup or loss of positive-definiteness): reset cleanly and retry once.
        self.trigger_guard_reset();
        if self.apply_rank1_full(x, y) {
            true
        } else {
            self.reset_p_inv_only();
            false
        }
    }

    /// Applies one Sherman-Morrison rank-1 RLS update restricted to the leading `active_dims`
    /// features (`1..=P`), leaving inactive trailing dimensions decoupled at `(1/alpha) I` so
    /// unused slots never suffer covariance windup.
    #[inline]
    pub fn update_active(&mut self, x: &[f64; P], y: f64, active_dims: usize) -> bool {
        let dims = active_dims.min(P);
        if dims == P {
            return self.update(x, y);
        }
        if dims == 0 || !y.is_finite() || x[..dims].iter().any(|v| !v.is_finite()) {
            self.rejected_samples += 1;
            return false;
        }
        self.active_dof = dims;

        if self.apply_rank1_step(x, y, dims) {
            return true;
        }

        // Guard tripped (windup or loss of positive-definiteness): reset cleanly and retry once.
        self.trigger_guard_reset();
        if self.apply_rank1_step(x, y, dims) {
            true
        } else {
            self.reset_p_inv_only();
            false
        }
    }

    #[cold]
    fn reset_p_inv_only(&mut self) {
        let init_diag = 1.0 / self.initial_ridge;
        self.p_inv = [[0.0; P]; P];
        for (i, row) in self.p_inv.iter_mut().enumerate() {
            row[i] = init_diag;
        }
    }

    /// Resets a single feature column `slot` (`beta[slot] = 0`, off-diagonal `p_inv` entries
    /// zeroed, diagonal restored to `1 / initial_ridge`) without disturbing other features.
    /// Used when a higher-priority leader preempts a lower-priority feature slot.
    pub fn reset_feature(&mut self, slot: usize) {
        if slot >= P {
            return;
        }
        let init_diag = 1.0 / self.initial_ridge;
        self.beta[slot] = 0.0;
        for j in 0..P {
            self.p_inv[slot][j] = 0.0;
            self.p_inv[j][slot] = 0.0;
        }
        self.p_inv[slot][slot] = init_diag;
    }

    /// Compile-time constant-dimension `P` rank-1 Sherman-Morrison update (in-place `p_inv`,
    /// zero matrix copies, full SIMD unrolling, branchless off-diagonal finiteness barrier).
    #[inline]
    fn apply_rank1_full(&mut self, x: &[f64; P], y: f64) -> bool {
        let lambda = self.forgetting_factor;
        let inv_lambda = self.inv_lambda;

        // p_vec = P_{t-1} * x, quad = x' P_{t-1} x, y_hat = beta' x
        let mut p_vec = [0.0_f64; P];
        let mut quad = 0.0_f64;
        let mut y_hat = 0.0_f64;
        for i in 0..P {
            let row = &self.p_inv[i];
            let mut acc = 0.0_f64;
            for j in 0..P {
                acc += row[j] * x[j];
            }
            p_vec[i] = acc;
            quad += x[i] * acc;
            y_hat += self.beta[i] * x[i];
        }

        if !quad.is_finite() || quad < -1e-12 {
            return false;
        }
        let quad = quad.max(0.0);

        let denom = lambda + quad;
        if !denom.is_finite() || denom <= 1e-15 {
            return false;
        }
        let inv_denom = 1.0 / denom;

        let err = y - y_hat;
        if !err.is_finite() {
            return false;
        }

        // Gain vector `k = p_vec / denom` and candidate `beta` update.
        let mut scaled_k = [0.0_f64; P];
        let mut new_beta = [0.0_f64; P];
        let k_scale = inv_denom * inv_lambda;
        let err_scale = inv_denom * err;
        let mut beta_ok = true;
        for i in 0..P {
            let pi = p_vec[i];
            let bi = self.beta[i] + pi * err_scale;
            scaled_k[i] = pi * k_scale;
            new_beta[i] = bi;
            beta_ok &= bi.is_finite();
        }
        if !beta_ok {
            return false;
        }

        // In-place P_t = (1/lambda) * P_{t-1} - scaled_k * p_vec' with exact symmetry enforcement.
        // Caller resets `p_inv` if this returns `false`, so no 512-byte shadow copy is needed.
        let max_p_diag = self.max_p_diag;
        let mut off_ok = true;
        for i in 0..P {
            let ski = scaled_k[i];
            let diag = self.p_inv[i][i] * inv_lambda - ski * p_vec[i];
            if !diag.is_finite() || diag <= 0.0 || diag > max_p_diag {
                return false;
            }
            self.p_inv[i][i] = diag;

            for j in 0..i {
                let off = self.p_inv[i][j] * inv_lambda - ski * p_vec[j];
                off_ok &= off.is_finite();
                self.p_inv[i][j] = off;
                self.p_inv[j][i] = off;
            }
        }
        if !off_ok {
            return false;
        }

        self.beta = new_beta;

        // Exponentially weighted Welford SST and exact recursive SSE.
        let prev_mean = self.mean_y;
        self.w_sum = lambda * self.w_sum + 1.0;
        let delta = y - prev_mean;
        self.mean_y = prev_mean + delta / self.w_sum;
        self.sst = (lambda * self.sst + delta * (y - self.mean_y)).max(0.0);
        let step_sse = (lambda * inv_denom) * err * err;
        self.sse = (lambda * self.sse + step_sse).max(0.0);
        self.n += 1;

        true
    }

    #[inline]
    fn apply_rank1_step(&mut self, x: &[f64; P], y: f64, dims: usize) -> bool {
        let lambda = self.forgetting_factor;
        let inv_lambda = self.inv_lambda;

        // p_vec = P_{t-1} * x
        let mut p_vec = [0.0_f64; P];
        let mut quad = 0.0_f64;
        let mut y_hat = 0.0_f64;
        for i in 0..dims {
            let row = &self.p_inv[i];
            let mut acc = 0.0_f64;
            for j in 0..dims {
                acc += row[j] * x[j];
            }
            p_vec[i] = acc;
            quad += x[i] * acc;
            y_hat += self.beta[i] * x[i];
        }

        if !quad.is_finite() || quad < -1e-12 {
            return false;
        }
        let quad = quad.max(0.0);

        let denom = lambda + quad;
        if !denom.is_finite() || denom <= 1e-15 {
            return false;
        }
        let inv_denom = 1.0 / denom;

        let err = y - y_hat;
        if !err.is_finite() {
            return false;
        }

        let mut scaled_k = [0.0_f64; P];
        let mut new_beta = self.beta;
        let k_scale = inv_denom * inv_lambda;
        let err_scale = inv_denom * err;
        let mut beta_ok = true;
        for i in 0..dims {
            let pi = p_vec[i];
            let bi = self.beta[i] + pi * err_scale;
            scaled_k[i] = pi * k_scale;
            new_beta[i] = bi;
            beta_ok &= bi.is_finite();
        }
        if !beta_ok {
            return false;
        }

        let max_p_diag = self.max_p_diag;
        let mut off_ok = true;
        for i in 0..dims {
            let ski = scaled_k[i];
            let diag = self.p_inv[i][i] * inv_lambda - ski * p_vec[i];
            if !diag.is_finite() || diag <= 0.0 || diag > max_p_diag {
                return false;
            }
            self.p_inv[i][i] = diag;

            for j in 0..i {
                let off = self.p_inv[i][j] * inv_lambda - ski * p_vec[j];
                off_ok &= off.is_finite();
                self.p_inv[i][j] = off;
                self.p_inv[j][i] = off;
            }
        }
        if !off_ok {
            return false;
        }

        self.beta = new_beta;

        // Exponentially weighted Welford SST and exact recursive SSE.
        let prev_mean = self.mean_y;
        self.w_sum = lambda * self.w_sum + 1.0;
        let delta = y - prev_mean;
        self.mean_y = prev_mean + delta / self.w_sum;
        self.sst = (lambda * self.sst + delta * (y - self.mean_y)).max(0.0);
        let step_sse = (lambda * inv_denom) * err * err;
        self.sse = (lambda * self.sse + step_sse).max(0.0);
        self.n += 1;

        true
    }

    #[inline]
    pub const fn betas(&self) -> [f64; P] {
        self.beta
    }

    #[inline]
    pub fn try_predict(&self, x: &[f64; P]) -> Option<f64> {
        if !all_finite(x) {
            return None;
        }
        let y = dot(&self.beta, x);
        y.is_finite().then_some(y)
    }

    #[inline]
    pub fn predict(&self, x: &[f64; P]) -> f64 {
        self.try_predict(x).unwrap_or(0.0)
    }

    /// Exponentially weighted `R^2 = 1 - SSE_w / SST_w`.
    #[inline]
    pub fn r2(&self) -> f64 {
        if self.n < 2 || self.sst <= 1e-18 {
            return 0.0;
        }
        let r2 = 1.0 - (self.sse / self.sst);
        if r2.is_finite() { r2 } else { 0.0 }
    }

    /// Exponentially weighted residual standard deviation.
    #[inline]
    pub fn residual_std(&self) -> f64 {
        if self.n == 0 || self.w_sum <= 0.0 {
            return 0.0;
        }
        let dof = if self.w_sum > (self.active_dof as f64) + 1.0 {
            self.w_sum - (self.active_dof as f64)
        } else {
            self.w_sum
        };
        let std = (self.sse / dof).max(0.0).sqrt();
        if std.is_finite() { std } else { 0.0 }
    }

    #[inline]
    pub const fn samples(&self) -> u64 {
        self.n
    }

    #[inline]
    pub const fn resets(&self) -> u64 {
        self.resets
    }

    #[inline]
    pub const fn rejected_samples(&self) -> u64 {
        self.rejected_samples
    }

    #[inline]
    pub const fn forgetting_factor(&self) -> f64 {
        self.forgetting_factor
    }

    #[inline]
    pub const fn initial_ridge(&self) -> f64 {
        self.initial_ridge
    }

    #[inline]
    pub const fn p_inv(&self) -> &[[f64; P]; P] {
        &self.p_inv
    }
}
