//! Deterministic tick-by-tick replay engine, conservative latency-injecting execution
//! simulator, and low-DOF baseline research strategies.

pub mod calibration;
pub mod engine;
pub mod instrument;
pub mod sim;
pub mod strategies;

pub use calibration::{
    CalibrationError, CalibrationReport, CalibrationSide, HorizonCalibration, MAX_SHADOW_FILLS,
    SHADOW_CAPTURE_FORMAT_VERSION, ShadowCapture, ShadowSessionManifest, calibrate_events,
    calibrate_path, read_shadow_capture, write_shadow_capture,
};
pub use engine::{
    ReplayConfig, ReplayEngine, ReplayError, ReplayReport, ReplayStats, StressSuiteReport,
    WalkForwardOutcome,
};
pub use instrument::{InstrumentConfig, InstrumentOverride, InstrumentSpec, InstrumentViolation};
pub use sim::{
    FillModel, LatencyModel, RateLimitConfig, SimConfig, SimError, SimExchange, SimOutputs,
    SimStats, SplitMix64, VenueRateLimit, calculate_fee_e8, cancel_all_intent, cancel_intent,
    event_timestamps, is_cancel_intent,
};
pub use strategies::{
    CrossVenueLeadLagMaker, CrossVenueLeadLagTaker, LeadLagMakerConfig, LeadLagTakerConfig,
    MeanReversionFade, MeanReversionFadeConfig, StackedSignalMaker, StackedSignalMakerConfig,
    StackedSignalTaker, StackedSignalTakerConfig, StrategyBuildConfig, StrategyFactory,
    StrategyKind, build_strategy, build_strategy_with_config,
};
