use std::fmt;
use std::path::Path;

use mm_core::{
    CancelRequest, FeeSchedule, Fill, NormalizedEvent, OrderIntent, RiskGuard, SCALE, Strategy,
    VenueId,
};
use mm_metrics::{
    EquityPoint, MarkoutConfig, MarkoutEngine, MarkoutReport, PromotionVerdict, StrategyScorecard,
    StressCheckResult, StressConfig, StressGate, WalkForwardConfig, WalkForwardError,
    WalkForwardEvaluator, WalkForwardReport, compute_scorecard, trades_from_fills,
};
use mm_recorder::{RecorderError, SegmentDirReader, TickReader};
use mm_risk::RiskLimits;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::instrument::InstrumentConfig;
use crate::sim::{
    FillModel, LatencyModel, RateLimitConfig, SimConfig, SimError, SimExchange, SimOutputs,
    SimStats, event_timestamps, is_cancel_intent, opt_fee_schedule_serde,
};

const SCALE_I128: i128 = SCALE as i128;
const DEFAULT_INITIAL_EQUITY_E8: i128 = 10_000 * SCALE_I128;
const DEFAULT_LATENCY_STRESS_ADD_NS: u64 = 50_000_000; // +50ms
const EQUITY_SAMPLE_INTERVAL_NS: i64 = 1_000_000_000; // 1s
const MAX_EQUITY_POINTS: usize = 100_000;

/// Full configuration for deterministic historical tick replay and stress-suite evaluation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ReplayConfig {
    /// Primary target venue for quoting/execution strategies.
    pub target_venue: VenueId,
    pub fill_model: FillModel,
    /// Queue-capture fraction in `(0.0, 1.0]` used under [`FillModel::Pessimistic`].
    pub queue_capture_ratio: f64,
    pub latency: LatencyModel,
    /// Optional explicit fee schedule override; when `None`, uses each venue's default retail fees.
    #[serde(with = "opt_fee_schedule_serde", default)]
    pub fee_schedule: Option<FeeSchedule>,
    /// Multiplier applied to positive fees (`1.0` baseline, `2.0` for 2x fee stress).
    pub fee_multiplier: f64,
    pub rate_limit: RateLimitConfig,
    pub risk_limits: RiskLimits,
    /// Tick / lot / minimum-notional filters enforced by the simulator on every order.
    #[serde(default)]
    pub instruments: InstrumentConfig,
    /// Initial strategy equity in quote `1e-8` units (default `$10,000`).
    pub initial_equity_e8: i128,
    pub markout_config: MarkoutConfig,
    pub walk_forward_config: WalkForwardConfig,
    pub stress_config: StressConfig,
    /// Latency delta added to both submit & cancel latency during `+50ms` latency stress.
    pub latency_stress_add_ns: u64,
    /// Fee multiplier factor applied during `2x` fee stress (default `2.0`).
    pub fee_stress_multiplier: f64,
}

impl Default for ReplayConfig {
    fn default() -> Self {
        Self {
            target_venue: VenueId::GateFutures,
            fill_model: FillModel::Pessimistic,
            queue_capture_ratio: 0.5,
            latency: LatencyModel::default(),
            fee_schedule: None,
            fee_multiplier: 1.0,
            rate_limit: RateLimitConfig::default(),
            risk_limits: RiskLimits::default(),
            instruments: InstrumentConfig::default(),
            initial_equity_e8: DEFAULT_INITIAL_EQUITY_E8,
            markout_config: MarkoutConfig::default(),
            walk_forward_config: WalkForwardConfig::default(),
            stress_config: StressConfig::default(),
            latency_stress_add_ns: DEFAULT_LATENCY_STRESS_ADD_NS,
            fee_stress_multiplier: 2.0,
        }
    }
}

impl ReplayConfig {
    pub fn to_sim_config(&self) -> SimConfig {
        SimConfig {
            fill_model: self.fill_model,
            queue_capture_ratio: self.queue_capture_ratio,
            latency: self.latency,
            fee_schedule: self.fee_schedule,
            fee_multiplier: self.fee_multiplier,
            rate_limit: self.rate_limit.clone(),
            risk_limits: self.risk_limits.clone(),
            instruments: self.instruments.clone(),
        }
    }

    pub fn validate(&self) -> Result<(), ReplayError> {
        self.to_sim_config().validate()?;
        if self.initial_equity_e8 <= 0 {
            return Err(ReplayError::InvalidConfig(format!(
                "initial_equity_e8 must be > 0, got {}",
                self.initial_equity_e8
            )));
        }
        if !self.fee_stress_multiplier.is_finite() || self.fee_stress_multiplier < 1.0 {
            return Err(ReplayError::InvalidConfig(format!(
                "fee_stress_multiplier must be finite and >= 1.0, got {}",
                self.fee_stress_multiplier
            )));
        }
        self.walk_forward_config.validate()?;
        Ok(())
    }
}

/// Summary counters from a single replay run.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayStats {
    pub events_processed: u64,
    pub intents_emitted: u64,
    pub cancels_emitted: u64,
    pub sim: SimStats,
}

#[derive(Debug, Error)]
pub enum ReplayError {
    #[error("recorder error: {0}")]
    Recorder(#[from] RecorderError),
    #[error("simulator error: {0}")]
    Sim(#[from] SimError),
    #[error("walk-forward error: {0}")]
    WalkForward(#[from] WalkForwardError),
    #[error("invalid replay configuration: {0}")]
    InvalidConfig(String),
    #[error(
        "unknown strategy '{0}' (available: lead-lag-maker, lead-lag-taker, mean-reversion-fade, stacked-signal-maker, stacked-signal-taker)"
    )]
    UnknownStrategy(String),
    #[error("strategy '{0}' requires a SignalModelArtifact (--model <PATH>)")]
    ModelRequired(String),
    #[error("signal model error: {0}")]
    SignalModel(#[from] mm_pricing::SignalModelError),
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}

/// Whether the purged walk-forward holdout ran for a replay.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WalkForwardOutcome {
    Evaluated(Box<WalkForwardReport>),
    /// The recording could not support a holdout (no trades, or too short for the purge gap).
    Skipped {
        reason: String,
    },
}

impl WalkForwardOutcome {
    pub fn report(&self) -> Option<&WalkForwardReport> {
        match self {
            Self::Evaluated(report) => Some(report),
            Self::Skipped { .. } => None,
        }
    }
}

/// Complete deterministic report from a single replay run.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ReplayReport {
    pub strategy_name: String,
    pub config: ReplayConfig,
    pub stats: ReplayStats,
    pub fills: Vec<Fill>,
    pub markout: MarkoutReport,
    pub scorecard: StrategyScorecard,
    pub walk_forward: WalkForwardOutcome,
    pub final_realized_pnl_e8: i128,
    pub final_unrealized_pnl_e8: i128,
    pub final_total_pnl_e8: i128,
    pub total_fees_e8: i128,
    pub risk_halted: bool,
    pub risk_halt_reason: Option<String>,
}

impl ReplayReport {
    pub fn to_json(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string(self)
    }

    pub fn to_json_pretty(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string_pretty(self)
    }

    /// Looks up `mean_net_markout_bps` for a specific horizon (ms) in the overall markout curve.
    pub fn net_markout_bps_at(&self, horizon_ms: u64) -> Option<f64> {
        self.markout
            .overall
            .iter()
            .find(|h| h.horizon_ms == horizon_ms && h.sample_count > 0)
            .map(|h| h.mean_net_markout_bps)
    }
}

/// Complete 4-scenario stress-suite evaluation (`Baseline`, `2x Fee`, `+50ms Latency`, `Combined`)
/// integrated with [`mm_metrics::StressGate`] and [`PromotionVerdict`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StressSuiteReport {
    pub strategy_name: String,
    pub baseline: ReplayReport,
    pub fee_2x: ReplayReport,
    pub latency_50ms: ReplayReport,
    pub combined: ReplayReport,
    pub stress_gate: StressCheckResult,
    pub verdict: PromotionVerdict,
}

impl StressSuiteReport {
    pub fn to_json(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string(self)
    }

    pub fn to_json_pretty(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string_pretty(self)
    }
}

/// Streaming stateful replay session shared identically by `run_events` and `run_path`.
struct ReplaySession {
    cfg: ReplayConfig,
    sim: SimExchange,
    markout: MarkoutEngine,
    fills: Vec<Fill>,
    equity_curve: Vec<EquityPoint>,
    intent_buf: Vec<OrderIntent>,
    events_processed: u64,
    intents_emitted: u64,
    cancels_emitted: u64,
    last_equity_sample_ns: Option<i64>,
    last_wall_ns: Option<i64>,
}

impl ReplaySession {
    fn new(cfg: ReplayConfig) -> Result<Self, ReplayError> {
        cfg.validate()?;
        let sim = SimExchange::try_new(cfg.to_sim_config())?;
        let markout = MarkoutEngine::new(cfg.markout_config.clone());
        Ok(Self {
            cfg,
            sim,
            markout,
            fills: Vec::new(),
            equity_curve: Vec::new(),
            intent_buf: Vec::with_capacity(16),
            events_processed: 0,
            intents_emitted: 0,
            cancels_emitted: 0,
            last_equity_sample_ns: None,
            last_wall_ns: None,
        })
    }

    fn process_event(&mut self, event: &NormalizedEvent, strategy: &mut dyn Strategy) {
        let (mono_ns, wall_ns) = event_timestamps(event);
        self.events_processed += 1;
        self.last_wall_ns = Some(wall_ns);

        // 1. Deliver all in-flight submits/cancels arriving at or before this event's timestamp.
        let arrived = self.sim.advance_to(mono_ns, wall_ns);
        let had_arrived_fills = !arrived.fills.is_empty();
        self.dispatch_outputs(arrived, strategy);

        // 2. Advance markout mids on the incoming market event before filling resting orders on it.
        self.markout.on_event(event);

        // 3. Apply market event to simulator books, risk guard, and resting passive orders.
        let market_out = self.sim.on_market_event(event);
        let had_market_fills = !market_out.fills.is_empty();
        self.dispatch_outputs(market_out, strategy);

        // 4. Drive strategy on the event and route emitted intents/cancels into SimExchange.
        self.intent_buf.clear();
        strategy.on_event(event, &mut self.intent_buf);

        let mut had_zero_lat_fills = false;
        let zero_latency =
            self.cfg.latency.submit_latency_ns == 0 || self.cfg.latency.cancel_latency_ns == 0;

        for intent in self.intent_buf.drain(..) {
            if is_cancel_intent(&intent) {
                self.cancels_emitted += 1;
                let out = if intent.client_order_id.0 != 0 {
                    self.sim.submit_cancel(
                        CancelRequest {
                            client_order_id: intent.client_order_id,
                            venue: intent.venue,
                            symbol: intent.symbol,
                        },
                        mono_ns,
                        wall_ns,
                    )
                } else {
                    self.sim
                        .submit_cancel_all(intent.venue, intent.symbol, mono_ns, wall_ns)
                };
                for report in &out.reports {
                    strategy.on_execution_report(report);
                }
            } else {
                self.intents_emitted += 1;
                let out = self.sim.submit_order(intent, mono_ns, wall_ns);
                for report in &out.reports {
                    strategy.on_execution_report(report);
                }
            }
        }

        // Immediately execute any 0-latency queued actions at the current event timestamp.
        if zero_latency {
            let immediate = self.sim.advance_to(mono_ns, wall_ns);
            had_zero_lat_fills = !immediate.fills.is_empty();
            self.dispatch_outputs(immediate, strategy);
        }

        // 5. Record bounded mark-to-market equity point on fills and at periodic 1s intervals.
        let should_sample = had_arrived_fills
            || had_market_fills
            || had_zero_lat_fills
            || self.last_equity_sample_ns.is_none_or(|prev| {
                wall_ns.saturating_sub(prev) >= EQUITY_SAMPLE_INTERVAL_NS
            });
        if should_sample {
            self.record_equity_point(wall_ns);
        }
    }

    fn dispatch_outputs(&mut self, outputs: SimOutputs, strategy: &mut dyn Strategy) {
        for fill in outputs.fills {
            self.markout.record_fill(fill.clone());
            self.fills.push(fill);
        }
        for report in &outputs.reports {
            strategy.on_execution_report(report);
        }
    }

    fn record_equity_point(&mut self, wall_ns: i64) {
        let equity_e8 = self
            .cfg
            .initial_equity_e8
            .saturating_add(self.sim.risk_guard().ledger().total_net_pnl_e8());
        if self.equity_curve.len() >= MAX_EQUITY_POINTS {
            // Deterministic 2x stride compaction to preserve full time span in bounded memory.
            let mut compacted = Vec::with_capacity(MAX_EQUITY_POINTS / 2 + 1);
            for (idx, pt) in self.equity_curve.iter().enumerate() {
                if idx % 2 == 0 {
                    compacted.push(*pt);
                }
            }
            self.equity_curve = compacted;
        }
        self.equity_curve.push(EquityPoint {
            ts_ns: wall_ns,
            equity_e8,
        });
        self.last_equity_sample_ns = Some(wall_ns);
    }

    fn finish(mut self, strategy_name: &str) -> Result<ReplayReport, ReplayError> {
        if let Some(wall_ns) = self.last_wall_ns
            && self.last_equity_sample_ns != Some(wall_ns)
        {
            self.record_equity_point(wall_ns);
        }

        let markout_report = self.markout.report();
        let trades = trades_from_fills(&self.fills);
        let scorecard = compute_scorecard(&trades, &self.equity_curve, self.cfg.initial_equity_e8);

        let wf_eval = WalkForwardEvaluator::new(self.cfg.walk_forward_config.clone())?;
        let walk_forward = match wf_eval.evaluate_trades_with_equity(
            &trades,
            &self.equity_curve,
            self.cfg.initial_equity_e8,
        ) {
            Ok(wf) => WalkForwardOutcome::Evaluated(Box::new(wf)),
            Err(
                err @ (WalkForwardError::EmptyInput | WalkForwardError::PurgeGapExceedsSplit { .. }),
            ) => WalkForwardOutcome::Skipped {
                reason: err.to_string(),
            },
            Err(err) => return Err(ReplayError::WalkForward(err)),
        };

        let ledger = self.sim.risk_guard().ledger();
        let final_realized_pnl_e8 = ledger
            .total_realized_pnl_e8()
            .saturating_sub(ledger.total_fees_e8());
        let final_unrealized_pnl_e8 = ledger.total_unrealized_pnl_e8();
        let final_total_pnl_e8 = ledger.total_net_pnl_e8();
        let total_fees_e8 = ledger.total_fees_e8();
        let risk_halted = self.sim.risk_guard().is_halted();
        let risk_halt_reason = self.sim.risk_guard().halted_reason().map(ToString::to_string);

        let stats = ReplayStats {
            events_processed: self.events_processed,
            intents_emitted: self.intents_emitted,
            cancels_emitted: self.cancels_emitted,
            sim: self.sim.stats().clone(),
        };

        Ok(ReplayReport {
            strategy_name: strategy_name.to_string(),
            config: self.cfg,
            stats,
            fills: self.fills,
            markout: markout_report,
            scorecard,
            walk_forward,
            final_realized_pnl_e8,
            final_unrealized_pnl_e8,
            final_total_pnl_e8,
            total_fees_e8,
            risk_halted,
            risk_halt_reason,
        })
    }
}

/// Deterministic tick-by-tick replay engine driving any [`Strategy`] over in-memory event slices,
/// `.mmtick.zst` archive files, or multi-segment recording directories.
#[derive(Debug, Clone)]
pub struct ReplayEngine {
    cfg: ReplayConfig,
}

impl Default for ReplayEngine {
    fn default() -> Self {
        Self::new(ReplayConfig::default())
    }
}

impl ReplayEngine {
    pub fn new(cfg: ReplayConfig) -> Self {
        Self { cfg }
    }

    pub fn try_new(cfg: ReplayConfig) -> Result<Self, ReplayError> {
        cfg.validate()?;
        Ok(Self { cfg })
    }

    #[inline]
    pub fn config(&self) -> &ReplayConfig {
        &self.cfg
    }

    /// Replays a slice of [`NormalizedEvent`]s deterministically through [`SimExchange`],
    /// [`mm_risk::HardRiskGuard`], [`MarkoutEngine`], and [`WalkForwardEvaluator`].
    pub fn run_events(
        &self,
        events: &[NormalizedEvent],
        strategy: &mut dyn Strategy,
    ) -> Result<ReplayReport, ReplayError> {
        let mut session = ReplaySession::new(self.cfg.clone())?;
        for ev in events {
            session.process_event(ev, strategy);
        }
        session.finish(strategy.name())
    }

    /// Streams directly from a single `.mmtick.zst` file OR a directory of `.mmtick.zst`
    /// segments without loading the entire archive into memory.
    pub fn run_path(
        &self,
        path: &Path,
        strategy: &mut dyn Strategy,
    ) -> Result<ReplayReport, ReplayError> {
        let mut session = ReplaySession::new(self.cfg.clone())?;
        if path.is_dir() {
            let mut reader = SegmentDirReader::open(path)?;
            while let Some(ev) = reader.next_event()? {
                session.process_event(&ev, strategy);
            }
        } else {
            let mut reader = TickReader::open(path)?;
            while let Some(ev) = reader.next_event()? {
                session.process_event(&ev, strategy);
            }
        }
        session.finish(strategy.name())
    }

    /// Runs the complete 4-scenario stress suite over `events`:
    /// 1. Baseline config
    /// 2. 2× Fee stress (`fee_multiplier *= fee_stress_multiplier`)
    /// 3. +50ms Latency stress (`submit/cancel + latency_stress_add_ns`)
    /// 4. Combined 2× Fee + 50ms Latency stress
    ///
    /// Integrates [`mm_metrics::MarkoutEngine`], [`mm_metrics::WalkForwardEvaluator`], and
    /// [`mm_metrics::StressGate`] to produce a complete [`StressSuiteReport`] with
    /// [`PromotionVerdict::Pass`] vs [`PromotionVerdict::Reject`].
    pub fn run_stress_suite<F>(
        &self,
        events: &[NormalizedEvent],
        make_strategy: F,
    ) -> Result<StressSuiteReport, ReplayError>
    where
        F: Fn() -> Box<dyn Strategy>,
    {
        self.cfg.validate()?;
        let (cfg_fee, cfg_lat, cfg_comb) = self.stress_scenario_configs();

        let mut s_base = make_strategy();
        let baseline = self.run_events(events, s_base.as_mut())?;

        let mut s_fee = make_strategy();
        let fee_2x = ReplayEngine::new(cfg_fee).run_events(events, s_fee.as_mut())?;

        let mut s_lat = make_strategy();
        let latency_50ms = ReplayEngine::new(cfg_lat).run_events(events, s_lat.as_mut())?;

        let mut s_comb = make_strategy();
        let combined = ReplayEngine::new(cfg_comb).run_events(events, s_comb.as_mut())?;

        Ok(self.finalize_stress_suite(baseline, fee_2x, latency_50ms, combined))
    }

    /// Streaming path variant of [`Self::run_stress_suite`] over a `.mmtick.zst` file or directory.
    pub fn run_stress_suite_path<F>(
        &self,
        path: &Path,
        make_strategy: F,
    ) -> Result<StressSuiteReport, ReplayError>
    where
        F: Fn() -> Box<dyn Strategy>,
    {
        self.cfg.validate()?;
        let (cfg_fee, cfg_lat, cfg_comb) = self.stress_scenario_configs();

        let mut s_base = make_strategy();
        let baseline = self.run_path(path, s_base.as_mut())?;

        let mut s_fee = make_strategy();
        let fee_2x = ReplayEngine::new(cfg_fee).run_path(path, s_fee.as_mut())?;

        let mut s_lat = make_strategy();
        let latency_50ms = ReplayEngine::new(cfg_lat).run_path(path, s_lat.as_mut())?;

        let mut s_comb = make_strategy();
        let combined = ReplayEngine::new(cfg_comb).run_path(path, s_comb.as_mut())?;

        Ok(self.finalize_stress_suite(baseline, fee_2x, latency_50ms, combined))
    }

    fn stress_scenario_configs(&self) -> (ReplayConfig, ReplayConfig, ReplayConfig) {
        let mut cfg_fee = self.cfg.clone();
        cfg_fee.fee_multiplier = self.cfg.fee_multiplier * self.cfg.fee_stress_multiplier;

        let mut cfg_lat = self.cfg.clone();
        cfg_lat.latency = self.cfg.latency.plus_ns(self.cfg.latency_stress_add_ns);

        let mut cfg_comb = cfg_fee.clone();
        cfg_comb.latency = cfg_lat.latency;

        (cfg_fee, cfg_lat, cfg_comb)
    }

    fn finalize_stress_suite(
        &self,
        baseline: ReplayReport,
        fee_2x: ReplayReport,
        latency_50ms: ReplayReport,
        combined: ReplayReport,
    ) -> StressSuiteReport {
        let baseline_trades = trades_from_fills(&baseline.fills);
        let gate = StressGate::new(self.cfg.stress_config.clone());
        let stress_gate = gate.evaluate_trades(&baseline_trades, self.cfg.initial_equity_e8);

        let mut reasons: Vec<String> = stress_gate.verdict.reasons().to_vec();

        if self.cfg.stress_config.require_stressed_positive_pnl {
            if fee_2x.final_total_pnl_e8 <= 0 {
                reasons.push(format!(
                    "simulated 2x fee stress failed: total PnL {} <= 0",
                    fmt_e8(fee_2x.final_total_pnl_e8)
                ));
            }
            if latency_50ms.final_total_pnl_e8 <= 0 {
                reasons.push(format!(
                    "simulated +{}ms latency stress failed: total PnL {} <= 0",
                    self.cfg.latency_stress_add_ns / 1_000_000,
                    fmt_e8(latency_50ms.final_total_pnl_e8)
                ));
            }
            if combined.final_total_pnl_e8 <= 0 {
                reasons.push(format!(
                    "simulated combined 2x fee + {}ms latency stress failed: total PnL {} <= 0",
                    self.cfg.latency_stress_add_ns / 1_000_000,
                    fmt_e8(combined.final_total_pnl_e8)
                ));
            }
        }

        // Fail closed: promotion requires an out-of-sample holdout that actually ran and passed.
        match &baseline.walk_forward {
            WalkForwardOutcome::Evaluated(wf) => {
                if let PromotionVerdict::Reject(wf_reasons) = &wf.verdict {
                    for r in wf_reasons {
                        let tagged = format!("walk-forward holdout: {r}");
                        if !reasons.contains(&tagged) {
                            reasons.push(tagged);
                        }
                    }
                }
            }
            WalkForwardOutcome::Skipped { reason } => {
                reasons.push(format!("walk-forward holdout unavailable: {reason}"));
            }
        }

        let verdict = if reasons.is_empty() {
            PromotionVerdict::Pass
        } else {
            PromotionVerdict::Reject(reasons)
        };

        StressSuiteReport {
            strategy_name: baseline.strategy_name.clone(),
            baseline,
            fee_2x,
            latency_50ms,
            combined,
            stress_gate,
            verdict,
        }
    }
}

fn fmt_e8(v: i128) -> String {
    let neg = v < 0;
    let abs = v.abs();
    let whole = abs / SCALE_I128;
    let frac = (abs % SCALE_I128) / 10_000;
    if neg {
        format!("-{whole}.{frac:04}")
    } else {
        format!("{whole}.{frac:04}")
    }
}

fn fmt_opt(v: Option<f64>) -> String {
    v.map(|x| format!("{x:>7.2}"))
        .unwrap_or_else(|| "    n/a".to_string())
}

fn fmt_opt_bps(v: Option<f64>) -> String {
    v.map(|x| format!("{x:>+7.2}bp"))
        .unwrap_or_else(|| "      n/a".to_string())
}

impl fmt::Display for ReplayReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "=== Replay Report: {} (venue={}, fill_model={:?}, submit={}ms, cancel={}ms, fee_mult={:.2}x) ===",
            self.strategy_name,
            self.config.target_venue,
            self.config.fill_model,
            self.config.latency.submit_latency_ns / 1_000_000,
            self.config.latency.cancel_latency_ns / 1_000_000,
            self.config.fee_multiplier,
        )?;
        writeln!(
            f,
            "Events: {} | Intents: {} | Cancels: {} | Fills: {} | Rejects(risk={}, rate={}, post_only={}, instrument={}, reduce_only={})",
            self.stats.events_processed,
            self.stats.intents_emitted,
            self.stats.cancels_emitted,
            self.stats.sim.total_fills,
            self.stats.sim.orders_rejected_risk,
            self.stats.sim.orders_rejected_rate_limit,
            self.stats.sim.orders_rejected_post_only,
            self.stats.sim.orders_rejected_instrument,
            self.stats.sim.orders_rejected_reduce_only,
        )?;
        writeln!(
            f,
            "PnL: realized={} | unrealized={} | total={} | fees={} | Sharpe={} | MaxDD={:.2}%",
            fmt_e8(self.final_realized_pnl_e8),
            fmt_e8(self.final_unrealized_pnl_e8),
            fmt_e8(self.final_total_pnl_e8),
            fmt_e8(self.total_fees_e8),
            fmt_opt(self.scorecard.annualized_sharpe).trim(),
            self.scorecard.max_drawdown_pct,
        )?;
        if self.risk_halted {
            writeln!(
                f,
                "Risk Guard HALTED: {}",
                self.risk_halt_reason.as_deref().unwrap_or("unknown")
            )?;
        }
        writeln!(f, "{}", self.markout)?;
        match &self.walk_forward {
            WalkForwardOutcome::Evaluated(wf) => writeln!(f, "{wf}")?,
            WalkForwardOutcome::Skipped { reason } => {
                writeln!(f, "Walk-Forward: skipped ({reason})")?;
            }
        }
        Ok(())
    }
}

fn write_suite_row(f: &mut fmt::Formatter<'_>, label: &str, r: &ReplayReport) -> fmt::Result {
    let mk_500 = r.net_markout_bps_at(500);
    let mk_2s = r.net_markout_bps_at(2_000);
    writeln!(
        f,
        "{:<22} {:>6} {:>12} {:>12} {:>10} {:>7} {:>7.2}% {:>9} {:>9}",
        label,
        r.stats.sim.total_fills,
        fmt_e8(r.final_realized_pnl_e8),
        fmt_e8(r.final_total_pnl_e8),
        fmt_e8(r.total_fees_e8),
        fmt_opt(r.scorecard.annualized_sharpe),
        r.scorecard.max_drawdown_pct,
        fmt_opt_bps(mk_500),
        fmt_opt_bps(mk_2s),
    )
}

impl fmt::Display for StressSuiteReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let lat_ms = self.baseline.config.latency_stress_add_ns / 1_000_000;
        writeln!(
            f,
            "=== Stress Suite Report: {} (venue={}, fill_model={:?}) ===",
            self.strategy_name,
            self.baseline.config.target_venue,
            self.baseline.config.fill_model,
        )?;
        writeln!(
            f,
            "{:<22} {:>6} {:>12} {:>12} {:>10} {:>7} {:>8} {:>9} {:>9}",
            "Scenario", "Fills", "RealizedPnL", "TotalPnL", "Fees", "Sharpe", "MaxDD%", "Mk500ms", "Mk2s"
        )?;
        writeln!(f, "{}", "-".repeat(103))?;
        write_suite_row(f, "Baseline", &self.baseline)?;
        write_suite_row(
            f,
            &format!("{:.1}x Fee Stress", self.baseline.config.fee_stress_multiplier),
            &self.fee_2x,
        )?;
        write_suite_row(f, &format!("+{lat_ms}ms Latency"), &self.latency_50ms)?;
        write_suite_row(f, &format!("Combined (2x+{lat_ms}ms)"), &self.combined)?;
        writeln!(f, "{}", "-".repeat(103))?;
        match &self.verdict {
            PromotionVerdict::Pass => writeln!(f, "Promotion Verdict: PASS")?,
            PromotionVerdict::Reject(reasons) => {
                writeln!(f, "Promotion Verdict: REJECT ({} reason(s))", reasons.len())?;
                for reason in reasons {
                    writeln!(f, "  - {reason}")?;
                }
            }
        }
        Ok(())
    }
}
