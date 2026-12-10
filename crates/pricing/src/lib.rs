//! Online pricing engine: exact stack-allocated OLS/RLS regressors, robust multi-venue
//! fair-value & lead-lag estimator, and stateful microstructure feature extractors.

pub mod fair_value;
pub mod features;
pub mod ols;
pub mod signal_miner;
pub mod signal_model;
pub mod signal_trackers;

pub use fair_value::{
    FairValueConfig, FairValueDiagnostics, FairValueError, FairValueEstimate, FairValueEstimator,
    MAX_LEAD_LAG_VENUES, VenueBookState,
};
pub use features::{
    BasisZScore, DEFAULT_MARK_FUNDING_MAX_AGE_MS, FeatureConfig, FeatureError, FeatureExtractor,
    MarkFundingState, MicrostructureSnapshot, TFI_WINDOW_COUNT, TradeFlowImbalance,
    VenueSymbolFeatures, VolatilityEstimator, microprice_offset_bps, orderbook_imbalance_l1,
    orderbook_imbalance_l5,
};
pub use ols::{IncrementalOls, OlsError, RankOneForgettingOls, RollingOls};
pub use signal_miner::{
    CorrelationPair, DEFAULT_HORIZONS_MS, DEFAULT_RIDGE_LAMBDAS, DEFAULT_SAMPLE_MS,
    DeflatedSharpeStats, EnsembleKind, EnsembleResult, FeatureWeight, GreedyEnsembleResult,
    GreedyStep, HorizonReport, MiningVerdict, SignalCategory, SignalDecayPoint, SignalDecayRow,
    SignalHorizonStats, SignalMetadata, SignalMineReport, SignalMiner, SignalMinerConfig,
    SignalMinerError, SingleSignalBaseline, SplitMetrics, SplitSummary, StreamDiagnostics,
    compute_deflated_sharpe, normal_cdf, normal_inv_cdf,
};
pub use signal_model::{
    ExportProvenanceContext, FeatureId, FeatureSnapshot, LeaderFeatureSnapshot, MAX_MODEL_FEATURES,
    ModelFeatureSpec, ModelProvenance, OnlineSignalFeatureTracker, OnlineTrackerDiagnostics,
    RegimeGateConfig, RegimeGateReason, RequiredStreams, SIGNAL_MODEL_SCHEMA_VERSION,
    SignalModelArtifact, SignalModelError, SignalPrediction, StackedSignalEvaluator,
};
pub use signal_trackers::{
    DEFAULT_BASIS_HALFLIFE_MS, DEFAULT_MAX_QUOTE_STALENESS_MS, DEFAULT_VOL_HALFLIFE_MS,
    SignalFeatureConfig, build_feature_fv_config,
};
