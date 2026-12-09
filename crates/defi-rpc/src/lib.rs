//! Pure-Rust low-latency DeFi RPC transport layer:
//! - N-way WebSocket `newHeads`/`logs`/Hyperliquid racer built on `mm-ingest`'s `socket2` + `rustls` (`ring`)
//! - O(1) bounded ring-buffer deduplication & per-provider race telemetry
//! - Hedged Multicall3 HTTP client (`reqwest` `rustls-tls`) with 429/5xx quarantine backoff
//! - Multi-RPC tx broadcaster (`PublicFanout` / `MevProtectOnly` / `FlashbotsBundle`) + strict nonce manager
//! - Live `probe_rpc` diagnostic tool

pub mod broadcaster;
pub mod dedup;
pub mod error;
pub mod http_client;
pub mod probe;
pub mod ws_racer;

pub use broadcaster::{
    BroadcastConfig, BroadcastReceipt, NonceLease, NonceManager, TxBroadcaster,
};
pub use dedup::{
    DEDUP_RING_CAP, DefiDedupKey, DefiDedupOutcome, MAX_RPC_PROVIDERS, ProviderRaceSnapshot,
    RaceSummary, RingDedupCache,
};
pub use error::RpcError;
pub use http_client::{
    HedgedRpcClient, HedgedRpcConfig, HttpProviderConfig, QuarantineConfig, QuarantineTracker,
    TxReceiptSummary,
};
pub use probe::{HttpEndpointProbeReport, RpcProbeConfig, RpcProbeReport, WsProbeReport, probe_rpc};
pub use ws_racer::{
    DefiWsRacer, WsProviderConfig, WsRacerConfig, WsRacerHandle, WsSubscriptionKind,
    parse_evm_ws_frame,
};
