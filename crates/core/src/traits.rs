use async_trait::async_trait;
use thiserror::Error;

use crate::event::NormalizedEvent;
use crate::fixed::{Price, Qty};
use crate::order::{CancelRequest, ExecutionReport, Fill, OrderAck, OrderIntent};
use crate::symbol::SymbolId;
use crate::venue::VenueId;

/// Snapshot of account & market state supplied to `RiskGuard::check_order`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RiskContext {
    /// Current signed position in base `1e-8` units (`>0` long, `<0` short).
    pub position_qty: Qty,
    /// Reference mid price in `1e-8` units for fat-finger and notional checks (`Price::ZERO` if unknown).
    pub reference_mid: Price,
    /// Daily realized + unrealized PnL in quote `1e-8` units (negative = loss).
    pub daily_pnl_e8: i64,
    /// Current monotonic clock reading in nanoseconds.
    pub now_mono_ns: u64,
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum RiskViolation {
    #[error("trading halted: {0}")]
    Halted(String),
    #[error("invalid order price or qty (price={price}, qty={qty})")]
    InvalidOrder { price: Price, qty: Qty },
    #[error("order notional {notional_e8} exceeds max {max_e8}")]
    MaxOrderNotionalExceeded { notional_e8: i128, max_e8: i128 },
    #[error("projected position notional {projected_e8} exceeds max {max_e8}")]
    MaxPositionNotionalExceeded { projected_e8: i128, max_e8: i128 },
    #[error("daily loss {loss_e8} exceeds limit {max_loss_e8}")]
    MaxDailyLossExceeded { loss_e8: i64, max_loss_e8: i64 },
    #[error("order rate {orders_in_window}/s exceeds limit {max_per_sec}/s")]
    MaxOrderRateExceeded {
        orders_in_window: u32,
        max_per_sec: u32,
    },
    #[error("fat-finger price {order_price} deviates {deviation_bps} bps from reference {reference_mid} (max {max_bps} bps)")]
    FatFinger {
        order_price: Price,
        reference_mid: Price,
        deviation_bps: i64,
        max_bps: i64,
    },
    #[error("missing reference mid price for fat-finger check")]
    MissingReferencePrice,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RiskDecision {
    Allow,
    Reject(RiskViolation),
}

impl RiskDecision {
    #[inline]
    pub fn is_allowed(&self) -> bool {
        matches!(self, Self::Allow)
    }
}

/// Core strategy interface driven by normalized market events and execution reports.
pub trait Strategy: Send {
    fn name(&self) -> &str;
    fn on_event(&mut self, event: &NormalizedEvent, out_intents: &mut Vec<OrderIntent>);
    fn on_execution_report(&mut self, report: &ExecutionReport);
}

/// Pre-trade and runtime risk enforcement guard.
pub trait RiskGuard: Send {
    fn check_order(&mut self, intent: &OrderIntent, ctx: &RiskContext) -> RiskDecision;
    fn on_fill(&mut self, fill: &Fill);
    fn is_halted(&self) -> bool;
    fn halt(&mut self, reason: String);
}

#[derive(Debug, Error)]
pub enum GatewayError {
    #[error("connection error: {0}")]
    Connection(String),
    #[error("authentication error: {0}")]
    Auth(String),
    #[error("rejected by venue: {0}")]
    Rejected(String),
    #[error("rate limited: {0}")]
    RateLimited(String),
    #[error("timeout: {0}")]
    Timeout(String),
    #[error("invalid request: {0}")]
    InvalidRequest(String),
    #[error("internal gateway error: {0}")]
    Internal(String),
}

/// Asynchronous execution venue gateway (paper, Gate.io, Lighter, etc.).
#[async_trait]
pub trait ExecutionGateway: Send + Sync {
    async fn submit(&self, intents: &[OrderIntent]) -> Result<Vec<OrderAck>, GatewayError>;
    async fn cancel(&self, cancels: &[CancelRequest]) -> Result<(), GatewayError>;
    async fn cancel_all(&self, venue: VenueId, symbol: SymbolId) -> Result<(), GatewayError>;
    async fn poll_reports(&self) -> Result<Vec<ExecutionReport>, GatewayError>;
}

#[derive(Debug, Error)]
pub enum SinkError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("serialization error: {0}")]
    Encode(String),
}

/// Persistent or streaming sink for normalized market data ticks.
pub trait TickSink: Send {
    fn write_event(&mut self, event: &NormalizedEvent) -> Result<(), SinkError>;
    fn flush(&mut self) -> Result<(), SinkError>;
}
