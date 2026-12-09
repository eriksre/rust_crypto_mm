use std::time::Duration;

use mm_core::{EventTimings, NormalizedEvent, SymbolRegistry, VenueId};

/// Result of parsing a single WebSocket frame in a [`VenueAdapter`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParseOutcome {
    /// Successfully parsed `usize` normalized market events into the output buffer.
    Events(usize),
    /// Non-market control frame (subscribe ack, pong, info banner).
    Control,
    /// Schema/parse/validation error; always counted and logged (rate-limited).
    Error(String),
}

/// Connection parameters resolved before each WebSocket connect or reconnect attempt.
#[derive(Debug, Clone)]
pub struct ConnectionPlan {
    pub urls: Vec<String>,
    pub subscribe_messages: Vec<String>,
    pub heartbeat_interval: Option<Duration>,
    pub ping_message: Option<String>,
}

/// Extension seam for adding new exchange market-data feeds in Wave 2+.
///
/// Implementations live in `crates/ingest/src/venues/<venue>.rs` and are registered
/// in `crates/ingest/src/venues/mod.rs`.
#[async_trait::async_trait]
pub trait VenueAdapter: Send + Sync {
    /// Venue identifier emitted on all normalized events.
    fn venue_id(&self) -> VenueId;

    /// One or more WebSocket URLs to connect for the given canonical symbols (e.g. `["BTC-USDT"]`).
    ///
    /// For venues whose endpoints are resolved dynamically via REST (e.g. KuCoin bullet-public),
    /// return a placeholder slice of the desired connection-group cardinality (usually 1) and
    /// override [`resolve_connection_plan`](Self::resolve_connection_plan).
    fn ws_urls(&self, symbols: &[String]) -> Vec<String>;

    /// JSON/text subscription frames sent immediately after WS handshake.
    fn subscribe_messages(&self, symbols: &[String]) -> Vec<String>;

    /// Alternate hostnames that serve a byte-identical feed to the hosts in the resolved
    /// connection plan (for example a second CDN distribution of the same origin).
    ///
    /// Racing sockets rotate over `[plan host, alt hosts...]` by `conn_id`, so with one alternate
    /// even connections dial the plan host and odd connections the alternate. Only list hosts
    /// verified live to carry the same streams with the same sequence numbers: dedup relies on it.
    fn alt_ws_hosts(&self) -> &'static [&'static str] {
        &[]
    }

    /// True if the endpoint rejects WebSocket upgrades that do not offer RFC 7692
    /// `permessage-deflate` (e.g. Cloudflare answering `426 Upgrade Required`). The connection
    /// then offers the extension and inflates compressed server messages below the WS parser.
    fn requires_permessage_deflate(&self) -> bool {
        false
    }

    /// True only when every `MarketEvent::BookDelta` for a symbol carries
    /// `seq == previous_seq + 1` on the merged racing feed, so a jump is a real lost update.
    ///
    /// When true, the racer emits `FeedStatusKind::SequenceGap` before a book delta whose `seq`
    /// skips ahead; downstream L2 consumers then treat that book as unseeded until the next
    /// snapshot. Venues whose book `seq` legitimately jumps (shared cross-stream sequence,
    /// exchange offsets, or `seq = 0` multi-level frames) must leave this `false`.
    fn book_seq_contiguous(&self) -> bool {
        false
    }

    /// Optional application-level heartbeat interval.
    fn heartbeat_interval(&self) -> Option<Duration> {
        None
    }

    /// Optional application-level ping message sent every `heartbeat_interval()`.
    fn ping_message(&self) -> Option<String> {
        None
    }

    /// True if binary frames from this venue are gzip-compressed (e.g. HTX, BingX).
    fn needs_gzip_decompress(&self) -> bool {
        false
    }

    /// True if the racer should wait for an initial server welcome frame (e.g. KuCoin `welcome`)
    /// before sending subscription messages.
    fn wait_for_welcome_before_subscribe(&self) -> bool {
        false
    }

    /// Optional application-level pong message when a server sends a text/JSON ping.
    fn pong_response(&self, _frame: &[u8]) -> Option<String> {
        None
    }

    /// Resolves URLs, subscription messages, and heartbeat settings asynchronously before
    /// each connect/reconnect attempt (supports dynamic REST token/market discovery).
    async fn resolve_connection_plan(&self, symbols: &[String]) -> anyhow::Result<ConnectionPlan> {
        Ok(ConnectionPlan {
            urls: self.ws_urls(symbols),
            subscribe_messages: self.subscribe_messages(symbols),
            heartbeat_interval: self.heartbeat_interval(),
            ping_message: self.ping_message(),
        })
    }

    /// Called when connection `conn_id`'s socket closes (remote close, error, shard churn, or
    /// shutdown), before that `conn_id` reconnects. Adapters that keep per-connection parser state
    /// (for example a carried-forward top of book) must drop it here: the next socket on the same
    /// `conn_id` is a new session, and state from the old one would be emitted as if current.
    fn on_disconnect(&self, _conn_id: u8) {}

    /// Parses one raw (already decompressed) WS frame into `out`.
    /// Must use typed/zero-copy deserialization — never `serde_json::Value` on the hot path.
    fn parse_frame(
        &self,
        bytes: &[u8],
        registry: &SymbolRegistry,
        timings: EventTimings,
        out: &mut Vec<NormalizedEvent>,
    ) -> ParseOutcome;
}
