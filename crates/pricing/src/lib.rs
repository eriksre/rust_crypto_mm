//! Online pricing engine: exact stack-allocated OLS/RLS regressors, robust multi-venue
//! fair-value & lead-lag estimator, and stateful microstructure feature extractors.

pub mod fair_value;
pub mod features;
pub mod ols;

pub use fair_value::{
    FairValueConfig, FairValueError, FairValueEstimate, FairValueEstimator, MAX_LEAD_LAG_VENUES,
    VenueBookState,
};
pub use features::{
    BasisZScore, FeatureConfig, FeatureError, FeatureExtractor, MicrostructureSnapshot,
    TFI_WINDOW_COUNT, TradeFlowImbalance, VenueSymbolFeatures, VolatilityEstimator,
    microprice_offset_bps, orderbook_imbalance_l1, orderbook_imbalance_l5,
};
pub use ols::{IncrementalOls, OlsError, RankOneForgettingOls, RollingOls};
