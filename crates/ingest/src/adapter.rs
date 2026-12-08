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

/// Extension seam for adding new exchange market-data feeds in Wave 2+.
///
/// Implementations live in `crates/ingest/src/venues/<venue>.rs` and are registered
/// in `crates/ingest/src/venues/mod.rs`.
pub trait VenueAdapter: Send + Sync {
    /// Venue identifier emitted on all normalized events.
    fn venue_id(&self) -> VenueId;

    /// One or more WebSocket URLs to connect for the given canonical symbols (e.g. `["BTC-USDT"]`).
    fn ws_urls(&self, symbols: &[String]) -> Vec<String>;

    /// JSON/text subscription frames sent immediately after WS handshake.
    fn subscribe_messages(&self, symbols: &[String]) -> Vec<String>;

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

    /// Optional application-level pong message when a server sends a text/JSON ping.
    fn pong_response(&self, _frame: &[u8]) -> Option<String> {
        None
    }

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
