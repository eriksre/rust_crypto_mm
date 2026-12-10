//! Pure-Rust low-latency DeFi RPC transport layer:
//! - N-way WebSocket `newHeads`/`logs`/Hyperliquid racer built on `mm-ingest`'s `socket2` + `rustls` (`ring`)
//! - O(1) bounded ring-buffer deduplication & per-provider race telemetry
//! - Hedged block-pinned Multicall3 HTTP client (`reqwest` `rustls-tls`) with 429/5xx quarantine backoff
//! - Multi-RPC tx broadcaster (`PublicFanout` / `MevProtectOnly`) + gap-free nonce manager
//! - Live EVM (`LiveEvmExecutor`) and Hyperliquid L1 (`LiveHyperliquidExecutor`) executors
//! - Live `probe_rpc` diagnostic tool with secret URL redaction

pub mod broadcaster;
pub mod dedup;
pub mod error;
pub mod http_client;
pub mod hyperliquid_executor;
pub mod live_executor;
pub mod probe;
pub mod ws_racer;

pub use broadcaster::{
    BroadcastConfig, BroadcastReceipt, NonceLease, NonceManager, TxBroadcaster,
    classify_send_rpc_error,
};
pub use dedup::{
    DEDUP_RING_CAP, DefiDedupKey, DefiDedupOutcome, MAX_RPC_PROVIDERS, ProviderRaceSnapshot,
    RaceSummary, RingDedupCache,
};
pub use error::{RpcError, format_reqwest_error, redact_url, scrub_url_secrets};
pub use http_client::{
    BlockTag, HedgedRpcClient, HedgedRpcConfig, HttpProviderConfig, QuarantineConfig,
    QuarantineTracker, TxReceipt, TxReceiptSummary,
};
pub use hyperliquid_executor::{
    DEFAULT_HL_EXPIRES_AFTER_MS, HYPERLIQUID_MAINNET_EXCHANGE_URL, HYPERLIQUID_MAINNET_INFO_URL,
    HYPERLIQUID_TESTNET_EXCHANGE_URL, HYPERLIQUID_TESTNET_INFO_URL, HlClearinghouseState,
    HlVenuePosition, LiveHyperliquidConfig, LiveHyperliquidExecutor,
};
pub use live_executor::{ChainExecutionEndpoints, LiveEvmExecutor};
pub use probe::{HttpEndpointProbeReport, RpcProbeConfig, RpcProbeReport, WsProbeReport, probe_rpc};
pub use ws_racer::{
    DefiWsRacer, HeadObserver, SUBSCRIBE_RPC_ID, WsProviderConfig, WsRacerConfig, WsRacerHandle,
    WsSubscriptionKind, parse_evm_ws_frame,
};
