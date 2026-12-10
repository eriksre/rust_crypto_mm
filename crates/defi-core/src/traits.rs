use async_trait::async_trait;
use thiserror::Error;

use crate::amount::ChainId;
use crate::events::{
    DefiEvent, DefiIntent, MulticallReadSpec, SimOutcome, TxOutcome, TxSubmissionAck,
};
use crate::risk::DefiRiskViolation;

/// Explicit errors produced by [`DefiExecutor`] implementations and [`crate::GuardedDefiExecutor`].
#[derive(Debug, Error)]
pub enum DefiExecError {
    #[error("risk guard rejected intent: {0}")]
    RiskRejected(#[from] DefiRiskViolation),
    #[error("pre-broadcast simulation reverted: {0}")]
    SimulationReverted(String),
    #[error("MEV-protected RPC required for chain {0} but none is configured")]
    MevProtectUnavailable(ChainId),
    #[error("pending nonce limit exhausted on chain {chain} (max={max_pending})")]
    NonceExhausted { chain: ChainId, max_pending: u32 },
    #[error("invalid intent: {0}")]
    InvalidIntent(String),
    #[error("signer error: {0}")]
    Signer(String),
    #[error("RPC error: {0}")]
    Rpc(String),
    #[error("execution error: {0}")]
    Other(String),
}

/// Pure, synchronous, deterministic DeFi strategy trait.
///
/// Invariants:
/// - Zero network or disk I/O inside any trait method.
/// - Zero `SystemTime::now()` or `Instant::now()` calls inside strategy logic; derive all timing
///   exclusively from `event.timings` and `event.block_timestamp_s` so identical code runs in
///   `mm defi replay`, `mm defi shadow`, and `mm defi run`.
pub trait DefiStrategy: Send {
    /// Stable canonical identifier (e.g. `"isolated_liquidator"`).
    fn id(&self) -> &'static str;

    /// Chains this strategy subscribes to or submits transactions on.
    fn required_chains(&self) -> &[ChainId];

    /// Multicall3 read batch requested whenever a new head arrives on `chain`.
    fn state_read_specs(&self, chain: ChainId) -> &[MulticallReadSpec];

    /// Evaluates one normalized event and appends zero or more candidate intents to `out`.
    fn on_event(&mut self, event: &DefiEvent, out: &mut Vec<DefiIntent>);

    /// Receives confirmation, revert receipt, or dropped-tx notification.
    fn on_tx_outcome(&mut self, outcome: &TxOutcome);

    /// A reason the runner must latch the risk guard's HALT, when the strategy has reached a
    /// state it cannot safely trade out of on its own (e.g. a flatten that exhausted its bounded
    /// retries). The runner then cancels and flattens at the venue and exits.
    fn requested_halt(&self) -> Option<&str> {
        None
    }
}

/// Async execution seam implemented by `PaperShadowExecutor`, live EVM/HL executors, and wrapped
/// non-bypassably by [`crate::GuardedDefiExecutor`].
#[async_trait]
pub trait DefiExecutor: Send + Sync {
    async fn simulate(&self, intent: &DefiIntent) -> Result<SimOutcome, DefiExecError>;
    async fn submit(&self, intent: &DefiIntent) -> Result<TxSubmissionAck, DefiExecError>;
    async fn poll_outcomes(&self) -> Result<Vec<TxOutcome>, DefiExecError>;
    async fn emergency_cancel_pending(&self, chain: ChainId) -> Result<(), DefiExecError>;
}
