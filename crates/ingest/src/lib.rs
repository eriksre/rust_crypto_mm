pub mod adapter;
pub mod dedup;
pub mod racer;
pub mod venues;
pub mod ws;

pub use adapter::{ConnectionPlan, ParseOutcome, VenueAdapter};
pub use dedup::{
    DedupKey, DedupOutcome, MAX_CONNS, PacketDeduplicator, RaceStats, RaceStatsSnapshot,
};
pub use racer::{MultiConnRacer, RacerConfig, RacerHandle};
pub use venues::{adapter_for_venue, implemented_venues, parse_iso8601_utc_ns};
pub use ws::{
    SocketConfig, WsError, WsStream, WsTransport, connect_tuned_tcp, connect_ws, connect_ws_at,
    default_tls_config,
};
