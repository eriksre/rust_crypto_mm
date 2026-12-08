use std::collections::HashMap;

use hdrhistogram::Histogram;
use mm_core::{NormalizedEvent, StreamKind, SymbolId, VenueId};

/// Maximum concurrent connections tracked per venue in `RaceStats`.
pub const MAX_CONNS: usize = 8;

/// Fixed seen-window size for O(1) sequence micro-reordering and hash fallback dedup.
const SEEN_RING_CAP: usize = 64;

/// Maximum recorded race latency savings in nanoseconds (60s cap for HdrHistogram).
const MAX_SAVED_NS: u64 = 60_000_000_000;

/// Unique key partitioning deduplication state per `(venue, symbol, stream)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct DedupKey {
    pub venue: VenueId,
    pub symbol: SymbolId,
    pub stream: StreamKind,
}

/// Outcome of evaluating one candidate event through [`PacketDeduplicator`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DedupOutcome {
    /// First arrival across all racing connections; forward downstream.
    Accept {
        /// Set when `seq > prev_high_water + 1` on a sequence-numbered stream.
        seq_gap: Option<(u64, u64)>,
    },
    /// Already seen (or older than the seen window); drop.
    Duplicate {
        winner_conn_id: u8,
        /// Exact monotonic nanoseconds saved by the winning connection (`dup_mono - winner_mono`).
        latency_saved_ns: u64,
    },
}

#[derive(Debug, Clone, Copy, Default)]
struct SeqRingEntry {
    seq: u64,
    winner_mono_ns: u64,
    winner_conn_id: u8,
    occupied: bool,
}

#[derive(Debug, Clone, Copy, Default)]
struct HashRingEntry {
    exchange_ts_ns: i64,
    payload_hash: u64,
    winner_mono_ns: u64,
    winner_conn_id: u8,
    occupied: bool,
}

/// Bounded per-stream deduplication state (stack-sized, zero per-event allocations).
#[derive(Debug, Clone)]
struct StreamDedupState {
    initialized_seq: bool,
    high_water_seq: u64,
    seq_ring: [SeqRingEntry; SEEN_RING_CAP],
    seq_cursor: usize,
    hash_ring: [HashRingEntry; SEEN_RING_CAP],
    hash_cursor: usize,
}

impl Default for StreamDedupState {
    fn default() -> Self {
        Self {
            initialized_seq: false,
            high_water_seq: 0,
            seq_ring: [SeqRingEntry::default(); SEEN_RING_CAP],
            seq_cursor: 0,
            hash_ring: [HashRingEntry::default(); SEEN_RING_CAP],
            hash_cursor: 0,
        }
    }
}

impl StreamDedupState {
    #[inline]
    fn check_seq(
        &mut self,
        seq: u64,
        recv_mono_ns: u64,
        conn_id: u8,
        allow_out_of_order_accept: bool,
    ) -> DedupOutcome {
        // 1. Check 64-entry seen ring first (catches both normal duplicates and micro-reordered dups).
        for entry in &self.seq_ring {
            if entry.occupied && entry.seq == seq {
                let saved_ns = recv_mono_ns.saturating_sub(entry.winner_mono_ns);
                return DedupOutcome::Duplicate {
                    winner_conn_id: entry.winner_conn_id,
                    latency_saved_ns: saved_ns,
                };
            }
        }

        // 2. First sequence seen on this stream.
        if !self.initialized_seq {
            self.initialized_seq = true;
            self.high_water_seq = seq;
            self.push_seq(seq, recv_mono_ns, conn_id);
            return DedupOutcome::Accept { seq_gap: None };
        }

        // 3. Strictly newer sequence advances the high-water mark.
        if seq > self.high_water_seq {
            let expected = self.high_water_seq.saturating_add(1);
            let seq_gap = if seq > expected {
                Some((expected, seq))
            } else {
                None
            };
            self.high_water_seq = seq;
            self.push_seq(seq, recv_mono_ns, conn_id);
            return DedupOutcome::Accept { seq_gap };
        }

        // 4. `seq < high_water_seq` and not in ring:
        //    - If within the 64-entry micro-reordering window and stream allows out-of-order
        //      (e.g. Trade), accept and record so duplicates from slower connections are dropped.
        //    - Otherwise it's stale state (older BBO/Book update or outside window): drop as duplicate.
        let distance = self.high_water_seq - seq;
        if allow_out_of_order_accept && distance < SEEN_RING_CAP as u64 {
            self.push_seq(seq, recv_mono_ns, conn_id);
            return DedupOutcome::Accept { seq_gap: None };
        }

        DedupOutcome::Duplicate {
            winner_conn_id: conn_id,
            latency_saved_ns: 0,
        }
    }

    #[inline]
    fn push_seq(&mut self, seq: u64, winner_mono_ns: u64, winner_conn_id: u8) {
        self.seq_ring[self.seq_cursor] = SeqRingEntry {
            seq,
            winner_mono_ns,
            winner_conn_id,
            occupied: true,
        };
        self.seq_cursor = (self.seq_cursor + 1) & (SEEN_RING_CAP - 1);
    }

    #[inline]
    fn check_hash(
        &mut self,
        exchange_ts_ns: i64,
        payload_hash: u64,
        recv_mono_ns: u64,
        conn_id: u8,
    ) -> DedupOutcome {
        for entry in &self.hash_ring {
            if entry.occupied
                && entry.exchange_ts_ns == exchange_ts_ns
                && entry.payload_hash == payload_hash
            {
                let saved_ns = recv_mono_ns.saturating_sub(entry.winner_mono_ns);
                return DedupOutcome::Duplicate {
                    winner_conn_id: entry.winner_conn_id,
                    latency_saved_ns: saved_ns,
                };
            }
        }

        self.hash_ring[self.hash_cursor] = HashRingEntry {
            exchange_ts_ns,
            payload_hash,
            winner_mono_ns: recv_mono_ns,
            winner_conn_id: conn_id,
            occupied: true,
        };
        self.hash_cursor = (self.hash_cursor + 1) & (SEEN_RING_CAP - 1);
        DedupOutcome::Accept { seq_gap: None }
    }
}

/// Live race telemetry accumulated per venue.
pub struct RaceStats {
    pub accepted: u64,
    pub duplicates_dropped: u64,
    pub seq_gaps: u64,
    pub parse_errors: u64,
    pub control_frames: u64,
    pub channel_dropped: u64,
    pub conn_wins: [u64; MAX_CONNS],
    pub latency_saved_ns: Histogram<u64>,
    pub parse_latency_ns: Histogram<u64>,
}

impl Default for RaceStats {
    fn default() -> Self {
        Self::new()
    }
}

impl RaceStats {
    pub fn new() -> Self {
        Self {
            accepted: 0,
            duplicates_dropped: 0,
            seq_gaps: 0,
            parse_errors: 0,
            control_frames: 0,
            channel_dropped: 0,
            conn_wins: [0; MAX_CONNS],
            latency_saved_ns: Histogram::new_with_bounds(1, MAX_SAVED_NS, 3)
                .expect("valid hdrhistogram bounds"),
            parse_latency_ns: Histogram::new_with_bounds(1, MAX_SAVED_NS, 3)
                .expect("valid hdrhistogram bounds"),
        }
    }

    pub fn snapshot(&self, num_conns: u8) -> RaceStatsSnapshot {
        let total = self.accepted + self.duplicates_dropped;
        let dedup_ratio = if total > 0 {
            self.duplicates_dropped as f64 / total as f64
        } else {
            0.0
        };
        let n = (num_conns as usize).min(MAX_CONNS);
        let saved = &self.latency_saved_ns;
        let parse = &self.parse_latency_ns;

        RaceStatsSnapshot {
            accepted: self.accepted,
            duplicates_dropped: self.duplicates_dropped,
            seq_gaps: self.seq_gaps,
            parse_errors: self.parse_errors,
            control_frames: self.control_frames,
            channel_dropped: self.channel_dropped,
            dedup_ratio,
            conn_wins: self.conn_wins[..n].to_vec(),
            saved_samples: saved.len(),
            saved_p50_us: if saved.is_empty() {
                0.0
            } else {
                saved.value_at_quantile(0.50) as f64 / 1_000.0
            },
            saved_p95_us: if saved.is_empty() {
                0.0
            } else {
                saved.value_at_quantile(0.95) as f64 / 1_000.0
            },
            saved_p99_us: if saved.is_empty() {
                0.0
            } else {
                saved.value_at_quantile(0.99) as f64 / 1_000.0
            },
            saved_max_us: if saved.is_empty() {
                0.0
            } else {
                saved.max() as f64 / 1_000.0
            },
            parse_p50_us: if parse.is_empty() {
                0.0
            } else {
                parse.value_at_quantile(0.50) as f64 / 1_000.0
            },
            parse_p99_us: if parse.is_empty() {
                0.0
            } else {
                parse.value_at_quantile(0.99) as f64 / 1_000.0
            },
        }
    }
}

/// Immutable point-in-time summary of a venue's multi-connection race statistics.
#[derive(Debug, Clone)]
pub struct RaceStatsSnapshot {
    pub accepted: u64,
    pub duplicates_dropped: u64,
    pub seq_gaps: u64,
    pub parse_errors: u64,
    pub control_frames: u64,
    pub channel_dropped: u64,
    pub dedup_ratio: f64,
    pub conn_wins: Vec<u64>,
    pub saved_samples: u64,
    pub saved_p50_us: f64,
    pub saved_p95_us: f64,
    pub saved_p99_us: f64,
    pub saved_max_us: f64,
    pub parse_p50_us: f64,
    pub parse_p99_us: f64,
}

/// O(1) multi-connection packet deduplicator with per-venue race telemetry.
///
/// Tracks per-`(VenueId, SymbolId, StreamKind)` sequence high-water marks + 64-entry seen rings
/// (when `event.seq > 0`) and `(exchange_ts_ns, payload_hash)` 64-entry bounded rings
/// (when `event.seq == 0`).
pub struct PacketDeduplicator {
    streams: HashMap<DedupKey, StreamDedupState>,
    stats: HashMap<VenueId, RaceStats>,
    max_streams: usize,
}

impl Default for PacketDeduplicator {
    fn default() -> Self {
        Self::new(4096)
    }
}

impl PacketDeduplicator {
    pub fn new(max_streams: usize) -> Self {
        Self {
            streams: HashMap::with_capacity(max_streams.min(256)),
            stats: HashMap::with_capacity(VenueId::COUNT),
            max_streams,
        }
    }

    pub fn ensure_venue(&mut self, venue: VenueId) {
        self.stats.entry(venue).or_default();
    }

    /// Evaluates `event`, updates per-venue `RaceStats`, and returns `Accept` or `Duplicate`.
    pub fn check_and_record(&mut self, event: &NormalizedEvent) -> DedupOutcome {
        let stream_kind = event.payload.stream_kind();
        let stats = self.stats.entry(event.venue).or_default();

        // FeedStatus events bypass market-data deduplication.
        if stream_kind == StreamKind::Status {
            return DedupOutcome::Accept { seq_gap: None };
        }

        let parse_ns = event.timings.parse_latency_ns();
        if parse_ns > 0 {
            let _ = stats.parse_latency_ns.record(parse_ns.min(MAX_SAVED_NS));
        }

        let key = DedupKey {
            venue: event.venue,
            symbol: event.symbol,
            stream: stream_kind,
        };

        if !self.streams.contains_key(&key) && self.streams.len() >= self.max_streams {
            // Bounded stream table: do not grow unbounded on malicious/garbage symbols.
            stats.accepted += 1;
            let cid = event.timings.winner_conn_id as usize;
            if cid < MAX_CONNS {
                stats.conn_wins[cid] += 1;
            }
            return DedupOutcome::Accept { seq_gap: None };
        }

        let state = self.streams.entry(key).or_default();
        let conn_id = event.timings.winner_conn_id;
        let recv_mono_ns = event.timings.wire_recv_mono_ns;

        let outcome = if event.seq > 0 {
            let allow_ooo = stream_kind == StreamKind::Trade;
            state.check_seq(event.seq, recv_mono_ns, conn_id, allow_ooo)
        } else {
            let payload_hash = event.payload.payload_hash();
            state.check_hash(
                event.timings.exchange_ts_ns,
                payload_hash,
                recv_mono_ns,
                conn_id,
            )
        };

        match outcome {
            DedupOutcome::Accept { seq_gap } => {
                stats.accepted += 1;
                if seq_gap.is_some() {
                    stats.seq_gaps += 1;
                }
                let cid = conn_id as usize;
                if cid < MAX_CONNS {
                    stats.conn_wins[cid] += 1;
                }
            }
            DedupOutcome::Duplicate {
                winner_conn_id,
                latency_saved_ns,
            } => {
                stats.duplicates_dropped += 1;
                // Record exact latency saved when a slower connection delivers the same packet later.
                if conn_id != winner_conn_id && latency_saved_ns > 0 {
                    let _ = stats
                        .latency_saved_ns
                        .record(latency_saved_ns.min(MAX_SAVED_NS));
                }
            }
        }

        outcome
    }

    pub fn record_parse_error(&mut self, venue: VenueId) {
        self.stats.entry(venue).or_default().parse_errors += 1;
    }

    pub fn record_control_frame(&mut self, venue: VenueId) {
        self.stats.entry(venue).or_default().control_frames += 1;
    }

    pub fn record_channel_drop(&mut self, venue: VenueId) {
        self.stats.entry(venue).or_default().channel_dropped += 1;
    }

    pub fn stats_for(&self, venue: VenueId, num_conns: u8) -> Option<RaceStatsSnapshot> {
        self.stats.get(&venue).map(|s| s.snapshot(num_conns))
    }

    pub fn all_stats(&self, num_conns: u8) -> HashMap<VenueId, RaceStatsSnapshot> {
        self.stats
            .iter()
            .map(|(&venue, s)| (venue, s.snapshot(num_conns)))
            .collect()
    }
}
