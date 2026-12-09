//! Online pricing engine: exact stack-allocated OLS/RLS regressors, robust multi-venue
//! fair-value & lead-lag estimator, and stateful microstructure feature extractors.

pub mod fair_value;
pub mod features;
pub mod ols;
pub mod signal_miner;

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
pub use signal_miner::{
    CorrelationPair, DEFAULT_HORIZONS_MS, DEFAULT_RIDGE_LAMBDAS, DEFAULT_SAMPLE_MS, EnsembleKind,
    EnsembleResult, FeatureWeight, GreedyEnsembleResult, GreedyStep, HorizonReport, MiningVerdict,
    SignalCategory, SignalDecayPoint, SignalDecayRow, SignalHorizonStats, SignalMetadata,
    SignalMineReport, SignalMiner, SignalMinerConfig, SignalMinerError, SingleSignalBaseline,
    SplitMetrics, SplitSummary, StreamDiagnostics,
};
