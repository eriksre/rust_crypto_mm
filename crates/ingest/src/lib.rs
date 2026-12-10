pub mod adapter;
pub mod dedup;
pub mod racer;
pub mod shard_churn;
pub mod venues;
pub mod ws;
mod ws_deflate;

pub use adapter::{ConnectionPlan, ExtraStreams, ParseOutcome, VenueAdapter};
pub use dedup::{
    DedupKey, DedupOutcome, IntervalLatency, MAX_CONNS, PacketDeduplicator, RaceStats,
    RaceStatsSnapshot,
};
pub use racer::{MultiConnRacer, RacerConfig, RacerHandle};
pub use shard_churn::ShardChurnConfig;
pub use venues::{
    adapter_for_venue, adapter_for_venue_with, implemented_venues, parse_iso8601_utc_ns,
};
pub use ws::{
    SocketConfig, WsError, WsStream, WsTransport, connect_tuned_tcp, connect_ws, connect_ws_at,
    connect_ws_pinned, default_tls_config,
};
