use std::time::{Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

/// Monotonic clock calibrated once at startup against `SystemTime`.
///
/// Hot-path code calls `now_mono_ns()` (backed by `Instant::elapsed()` via vDSO) and
/// converts to wall-clock UTC nanoseconds with zero extra syscalls via `mono_to_wall_ns()`.
#[derive(Debug, Clone, Copy)]
pub struct MonotonicClock {
    origin_instant: Instant,
    origin_wall_ns: i64,
}

impl Default for MonotonicClock {
    fn default() -> Self {
        Self::new()
    }
}

impl MonotonicClock {
    pub fn new() -> Self {
        let origin_instant = Instant::now();
        let origin_wall_ns = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos().min(i64::MAX as u128) as i64)
            .unwrap_or(0);
        Self {
            origin_instant,
            origin_wall_ns,
        }
    }

    /// Monotonic nanoseconds elapsed since `MonotonicClock::new()`.
    #[inline]
    pub fn now_mono_ns(&self) -> u64 {
        self.origin_instant.elapsed().as_nanos() as u64
    }

    /// Converts a monotonic timestamp from this clock to UTC epoch nanoseconds with zero syscalls.
    #[inline]
    pub const fn mono_to_wall_ns(&self, mono_ns: u64) -> i64 {
        self.origin_wall_ns.saturating_add(mono_ns as i64)
    }

    /// Returns `(mono_ns, wall_ns)` sampled together from a single monotonic read.
    #[inline]
    pub fn now_pair(&self) -> (u64, i64) {
        let mono = self.now_mono_ns();
        (mono, self.mono_to_wall_ns(mono))
    }

    #[inline]
    pub const fn origin_wall_ns(&self) -> i64 {
        self.origin_wall_ns
    }
}

/// Per-event latency instrumentation stamped at each pipeline stage.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct EventTimings {
    /// Exchange-reported event timestamp in UTC epoch nanoseconds (`0` if venue omits it).
    pub exchange_ts_ns: i64,
    /// Monotonic nanoseconds stamped immediately after socket frame read, BEFORE parsing.
    pub wire_recv_mono_ns: u64,
    /// Calibrated UTC wall-clock nanoseconds matching `wire_recv_mono_ns`.
    pub wire_recv_wall_ns: i64,
    /// Monotonic nanoseconds stamped right after frame parsing finishes.
    pub parsed_mono_ns: u64,
    /// Monotonic nanoseconds stamped right after packet deduplication finishes.
    pub deduped_mono_ns: u64,
    /// Winning WebSocket connection ID (`0..N`) in the multi-connection racer.
    pub winner_conn_id: u8,
}

impl EventTimings {
    #[inline]
    pub const fn from_wire(wire_recv_mono_ns: u64, wire_recv_wall_ns: i64, conn_id: u8) -> Self {
        Self {
            exchange_ts_ns: 0,
            wire_recv_mono_ns,
            wire_recv_wall_ns,
            parsed_mono_ns: 0,
            deduped_mono_ns: 0,
            winner_conn_id: conn_id,
        }
    }

    #[inline]
    pub const fn parse_latency_ns(&self) -> u64 {
        self.parsed_mono_ns.saturating_sub(self.wire_recv_mono_ns)
    }

    #[inline]
    pub const fn dedup_latency_ns(&self) -> u64 {
        self.deduped_mono_ns.saturating_sub(self.parsed_mono_ns)
    }

    #[inline]
    pub const fn total_ingest_latency_ns(&self) -> u64 {
        self.deduped_mono_ns.saturating_sub(self.wire_recv_mono_ns)
    }

    /// One-way transit estimate (`wire_recv_wall_ns - exchange_ts_ns`) when `exchange_ts_ns > 0`.
    /// Note: subject to clock skew between host NTP and exchange clock.
    #[inline]
    pub const fn wire_vs_exchange_ns(&self) -> Option<i64> {
        if self.exchange_ts_ns > 0 {
            Some(self.wire_recv_wall_ns.saturating_sub(self.exchange_ts_ns))
        } else {
            None
        }
    }
}
