pub mod latency;
pub mod lead_lag;
pub mod markout;
pub mod microscope;
pub mod walk_forward;

pub use latency::{
    ClockSkewReport, ConnWinStat, DurationMsStats, LatencySnapshot, LatencySummary,
    StageLatencyStats, StageProfileReport, StageProfiler, StreamEventCounts, VenueLatencyReport,
};
pub use lead_lag::{
    DEFAULT_LAGS_MS, LagPoint, LeadLagAnalyzer, LeadLagConfig, LeadLagError, LeadLagMatrix,
    LeadershipRole, PairLeadLag, VenueLeadershipRow,
};
pub use markout::{
    DEFAULT_MARKOUT_HORIZONS_MS, HorizonStats, MarkoutConfig, MarkoutDecomposition, MarkoutEngine,
    MarkoutReport, PositionSummary, SideBreakdown, SymbolBreakdown, TimeSource, VenueBreakdown,
    compute_markout_decomposition,
};
pub use microscope::{
    AnomalyReport, AnomalyScanner, EventFilter, MicroscopeError, Recording, ScanConfig,
    TimeWindow, WindowQuery, WindowTape, extract_window, scan_anomalies,
};
pub use walk_forward::{
    EquityPoint, PromotionVerdict, SplitMetrics, StrategyScorecard, StressCheckResult,
    StressConfig, StressGate, TradeRecord, WalkForwardConfig, WalkForwardError,
    WalkForwardEvaluator, WalkForwardReport, compute_scorecard, trades_from_fills,
};
