//! Core domain types, exact integer money math, normalized DeFi events/intents,
//! core strategy/executor traits, and non-bypassable [`GuardedDefiExecutor`] risk enforcement.

pub mod amount;
pub mod events;
pub mod risk;
pub mod traits;

pub use amount::{
    Bps, ChainId, ChainIdParseError, MAX_TOKEN_DECIMALS, MathError, RawAmount, SignedAmount,
    TokenMeta, USD_E8_SCALE, UsdE8, Wei, mul_div_ceil, mul_div_floor, pow10_u256, u512_to_u256,
};
pub use events::{
    BroadcastMode, DefiEvent, DefiIntent, DefiPayload, DefiTxIntent, ExecutionVenue,
    HyperliquidActionKind, HyperliquidOrderAction, MulticallReadSpec, RpcStatusKind, SimOutcome,
    StateUpdate, TxOutcome, TxStatus, TxSubmissionAck,
};
pub use risk::{
    ChainHealthSnapshot, DefiRiskGuard, DefiRiskLimits, DefiRiskViolation, GuardedDefiExecutor,
    KNOWN_DEV_CHAIN_ADDRESSES, is_known_dev_chain_address,
};
pub use traits::{DefiExecError, DefiExecutor, DefiStrategy};
