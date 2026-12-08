//! Deterministic tick-by-tick replay engine, conservative latency-injecting execution
//! simulator, and low-DOF baseline research strategies.

pub mod engine;
pub mod sim;
pub mod strategies;

pub use engine::{ReplayConfig, ReplayEngine, ReplayError, ReplayReport, ReplayStats, StressSuiteReport};
pub use sim::{
    FillModel, LatencyModel, RateLimitConfig, SimConfig, SimError, SimExchange, SimOutputs,
    SimStats, SplitMix64, VenueRateLimit, calculate_fee_e8, cancel_all_intent, cancel_intent,
    event_timestamps, is_cancel_intent,
};
pub use strategies::{
    CrossVenueLeadLagMaker, CrossVenueLeadLagTaker, LeadLagMakerConfig, LeadLagTakerConfig,
    MeanReversionFade, MeanReversionFadeConfig, StrategyFactory, build_strategy,
};
