use mm_core::{NormalizedEvent, OrderIntent, Strategy};
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Configuration for deterministic historical tick replay (Wave 3 expands fill/latency models).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplayConfig {
    /// Simulated order submission latency in nanoseconds.
    pub order_latency_ns: u64,
    /// Simulated cancel latency in nanoseconds.
    pub cancel_latency_ns: u64,
    /// Maker fee in basis points.
    pub maker_fee_bps: f64,
    /// Taker fee in basis points.
    pub taker_fee_bps: f64,
}

impl Default for ReplayConfig {
    fn default() -> Self {
        Self {
            order_latency_ns: 2_000_000,
            cancel_latency_ns: 2_000_000,
            maker_fee_bps: 0.0,
            taker_fee_bps: 5.0,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ReplayStats {
    pub events_processed: u64,
    pub intents_emitted: u64,
}

#[derive(Debug, Error)]
pub enum ReplayError {
    #[error("recorder error: {0}")]
    Recorder(#[from] mm_recorder::RecorderError),
}

/// Deterministic event-loop replay harness driving any [`Strategy`] over recorded events.
pub struct ReplayEngine {
    cfg: ReplayConfig,
    stats: ReplayStats,
    intent_buf: Vec<OrderIntent>,
}

impl ReplayEngine {
    pub fn new(cfg: ReplayConfig) -> Self {
        Self {
            cfg,
            stats: ReplayStats::default(),
            intent_buf: Vec::with_capacity(16),
        }
    }

    pub fn config(&self) -> &ReplayConfig {
        &self.cfg
    }

    pub fn stats(&self) -> &ReplayStats {
        &self.stats
    }

    /// Feeds one event into `strategy` and collects emitted intents.
    pub fn step(&mut self, event: &NormalizedEvent, strategy: &mut dyn Strategy) -> &[OrderIntent] {
        self.intent_buf.clear();
        strategy.on_event(event, &mut self.intent_buf);
        self.stats.events_processed += 1;
        self.stats.intents_emitted += self.intent_buf.len() as u64;
        &self.intent_buf
    }
}
