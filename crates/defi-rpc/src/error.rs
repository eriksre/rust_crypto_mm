use mm_defi_core::ChainId;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum RpcError {
    #[error("no healthy HTTP RPC providers configured or available for chain {0}")]
    NoHealthyProviders(ChainId),
    #[error("MEV-protected RPC required for chain {0} but none is configured")]
    MevProtectUnavailable(ChainId),
    #[error("Flashbots bundle RPC required for chain {0} but none is configured")]
    FlashbotsBundleUnavailable(ChainId),
    #[error("all RPC providers quarantined (earliest retry in {retry_after_ms}ms)")]
    AllProvidersQuarantined { retry_after_ms: u64 },
    #[error("HTTP error from provider '{provider}': {reason}")]
    Http { provider: String, reason: String },
    #[error("provider '{provider}' rate-limited (HTTP 429 / JSON-RPC -32005)")]
    RateLimited { provider: String },
    #[error("JSON-RPC error from provider '{provider}' (code={code}): {message}")]
    JsonRpc {
        provider: String,
        code: i64,
        message: String,
    },
    #[error("RPC request to '{provider}' timed out after {timeout_ms}ms")]
    Timeout { provider: String, timeout_ms: u64 },
    #[error("failed to decode RPC response from '{provider}': {reason}")]
    Decode { provider: String, reason: String },
    #[error("WebSocket error on '{provider}': {reason}")]
    WebSocket { provider: String, reason: String },
    #[error("all broadcast providers failed on chain {chain}: {details}")]
    AllBroadcastsFailed { chain: ChainId, details: String },
    #[error("invalid configuration: {0}")]
    InvalidConfig(String),
}
