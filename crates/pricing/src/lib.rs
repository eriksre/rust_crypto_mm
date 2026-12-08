use mm_core::{NormalizedEvent, Price};
use serde::{Deserialize, Serialize};

/// Online exponentially-weighted OLS regression shell (Wave 3 implements full RLS/Cholesky update).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OnlineOls {
    pub num_features: usize,
    pub half_life_events: f64,
    pub weights: Vec<f64>,
    pub intercept: f64,
    pub samples_seen: u64,
}

impl OnlineOls {
    pub fn new(num_features: usize, half_life_events: f64) -> Self {
        Self {
            num_features,
            half_life_events: half_life_events.max(1.0),
            weights: vec![0.0; num_features],
            intercept: 0.0,
            samples_seen: 0,
        }
    }

    pub fn predict(&self, features: &[f64]) -> Option<f64> {
        if features.len() != self.num_features {
            return None;
        }
        let mut y = self.intercept;
        for (w, x) in self.weights.iter().zip(features.iter()) {
            if !x.is_finite() {
                return None;
            }
            y += w * x;
        }
        y.is_finite().then_some(y)
    }
}

/// Cross-venue fair-value estimator seam (see `docs/fair_value_learnings.md`).
pub struct FairValueEstimator {
    model: OnlineOls,
    last_fair_px: Option<Price>,
}

impl FairValueEstimator {
    pub fn new(num_features: usize, half_life_events: f64) -> Self {
        Self {
            model: OnlineOls::new(num_features, half_life_events),
            last_fair_px: None,
        }
    }

    pub fn model(&self) -> &OnlineOls {
        &self.model
    }

    pub fn last_fair_price(&self) -> Option<Price> {
        self.last_fair_px
    }

    /// Updates internal state from a normalized market event (Wave 3 fills cross-venue signal math).
    pub fn on_event(&mut self, event: &NormalizedEvent) -> Option<Price> {
        if let mm_core::MarketEvent::Bbo { bid_px, ask_px, .. } = event.payload {
            let mid = ((bid_px as i128 + ask_px as i128) / 2) as i64;
            if mid > 0 {
                self.last_fair_px = Some(Price::from_raw(mid));
            }
        }
        self.last_fair_px
    }
}
