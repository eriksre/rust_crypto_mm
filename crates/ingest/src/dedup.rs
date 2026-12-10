use std::borrow::Cow;
use std::collections::HashMap;
use std::hash::{BuildHasher, Hasher};

use hdrhistogram::Histogram;
use mm_core::{NormalizedEvent, StreamKind, SymbolId, VenueId};
use tracing::warn;

/// Fast non-cryptographic FxHasher for internal integer-keyed stream dedup table.
#[derive(Debug, Clone, Copy, Default)]
struct FxBuildHasher;

struct FxHasher {
    hash: u64,
}

impl FxHasher {
    const K: u64 = 0x517c_c1b7_2722_0a95;

    #[inline(always)]
    fn add(&mut self, v: u64) {
        self.hash = (self.hash.rotate_left(5) ^ v).wrapping_mul(Self::K);
    }
}

impl Hasher for FxHasher {
    #[inline(always)]
    fn finish(&self) -> u64 {
        self.hash
    }

    #[inline(always)]
    fn write(&mut self, bytes: &[u8]) {
        let mut h = self.hash;
        for &b in bytes {
            h = (h.rotate_left(5) ^ b as u64).wrapping_mul(Self::K);
        }
        self.hash = h;
    }

    #[inline(always)]
    fn write_u32(&mut self, i: u32) {
        self.add(i as u64);
    }

    #[inline(always)]
    fn write_u64(&mut self, i: u64) {
        self.add(i);
    }

    #[inline(always)]
    fn write_usize(&mut self, i: usize) {
        self.add(i as u64);
    }
}

impl BuildHasher for FxBuildHasher {
    type Hasher = FxHasher;

    #[inline(always)]
    fn build_hasher(&self) -> FxHasher {
        FxHasher { hash: 0 }
    }
}

// `pack_dedup_key` layout: 16 symbol bits, 4 stream bits, 12 venue bits.
const _: () = assert!(
    StreamKind::COUNT <= 16 && VenueId::COUNT <= 4096,
    "pack_dedup_key bit layout overflows"
);

#[inline(always)]
const fn pack_dedup_key(venue: VenueId, symbol: SymbolId, stream: StreamKind) -> u32 {
    ((venue.as_u8() as u32) << 20) | ((stream.as_u8() as u32) << 16) | (symbol.as_u16() as u32)
}

/// Maximum concurrent connections tracked per venue in `RaceStats`.
pub const MAX_CONNS: usize = 8;

/// Fixed seen-window size for O(1) sequence micro-reordering and hash fallback dedup.
const SEEN_RING_CAP: usize = 64;
const SEEN_RING_MASK: usize = SEEN_RING_CAP - 1;

/// Maximum recorded race latency savings in nanoseconds (60s cap for HdrHistogram).
const MAX_SAVED_NS: u64 = 60_000_000_000;

/// A state frame without an exchange timestamp (`exchange_ts_ns == 0`, e.g. Hyperliquid
/// `activeAssetCtx`) matches an earlier one only by payload, so a value that returns
/// (`A -> B -> A`) looks like a copy of the first `A`. A connection that is already past that
/// entry is delivering a new update; one that is not is delivering its own (late) copy, which is
/// a timed racing duplicate only within this long of the first arrival. Beyond it the saving is
/// not trusted (the socket may have missed the entry, e.g. across a reconnect): the copy is
/// dropped as stale, untimed.
const ZERO_TS_RACE_WINDOW_NS: u64 = 500_000_000;

/// Minimum spacing of the "stream table full" warning (monotonic wire time).
const STREAM_CAP_WARN_INTERVAL_NS: u64 = 10_000_000_000;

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
    /// Already delivered by `winner_conn_id` within the seen window; drop.
    Duplicate {
        winner_conn_id: u8,
        /// Exact monotonic nanoseconds saved by the winning connection (`dup_mono - winner_mono`).
        latency_saved_ns: u64,
    },
    /// Sequenced update older than the stream's high-water mark that is not in the seen window
    /// (or older state on a stream that never accepts out-of-order updates); drop.
    ///
    /// The delivering connection trails `leader_conn_id`, which delivered the newer update that
    /// set the high-water mark: a socket stuck this far behind lost the race by more than the
    /// seen window. `leader_conn_id` equal to the delivering connection means that socket merely
    /// reordered its own updates.
    Stale { leader_conn_id: u8 },
}

#[derive(Debug, Clone, Copy, Default)]
struct WinnerMeta {
    winner_mono_ns: u64,
    winner_conn_id: u8,
}

/// Bounded per-stream deduplication state (SoA ring layout, zero per-event allocations).
#[derive(Debug, Clone)]
struct StreamDedupState {
    initialized_seq: bool,
    high_water_seq: u64,
    /// Connection that delivered `high_water_seq` first: the one that is furthest ahead.
    high_water_conn_id: u8,
    seq_keys: [u64; SEEN_RING_CAP],
    seq_meta: [WinnerMeta; SEEN_RING_CAP],
    seq_cursor: usize,
    seq_filled: usize,

    max_hash_ts: i64,
    /// Connection that delivered `max_hash_ts` first: the one furthest ahead on this stream.
    max_hash_conn_id: u8,
    hash_keys: [u64; SEEN_RING_CAP],
    hash_ts: [i64; SEEN_RING_CAP],
    hash_meta: [WinnerMeta; SEEN_RING_CAP],
    /// Push number of each hash entry (`1` for the first ever pushed).
    hash_pos: [u64; SEEN_RING_CAP],
    hash_pushes: u64,
    /// Newest hash entry (push number) each connection delivered, first or as a copy; `0` for
    /// none. A connection delivers in order, so it never sends a copy of an entry older than
    /// this: a match on one is a new update with an equal payload.
    conn_hash_pos: [u64; MAX_CONNS],
    hash_cursor: usize,
    hash_filled: usize,
}

impl Default for StreamDedupState {
    fn default() -> Self {
        Self {
            initialized_seq: false,
            high_water_seq: 0,
            high_water_conn_id: 0,
            seq_keys: [0; SEEN_RING_CAP],
            seq_meta: [WinnerMeta::default(); SEEN_RING_CAP],
            seq_cursor: 0,
            seq_filled: 0,
            max_hash_ts: i64::MIN,
            max_hash_conn_id: 0,
            hash_keys: [0; SEEN_RING_CAP],
            hash_ts: [0; SEEN_RING_CAP],
            hash_meta: [WinnerMeta::default(); SEEN_RING_CAP],
            hash_pos: [0; SEEN_RING_CAP],
            hash_pushes: 0,
            conn_hash_pos: [0; MAX_CONNS],
            hash_cursor: 0,
            hash_filled: 0,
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
        // Fast path 1: Strictly newer monotonic sequence cannot exist in the seen ring
        // (by invariant, every entry ever pushed has `entry.seq <= self.high_water_seq`).
        if self.initialized_seq {
            if seq > self.high_water_seq {
                let expected = self.high_water_seq.saturating_add(1);
                let seq_gap = if seq > expected {
                    Some((expected, seq))
                } else {
                    None
                };
                self.high_water_seq = seq;
                self.high_water_conn_id = conn_id;
                self.push_seq(seq, recv_mono_ns, conn_id);
                return DedupOutcome::Accept { seq_gap };
            }
        } else {
            self.initialized_seq = true;
            self.high_water_seq = seq;
            self.high_water_conn_id = conn_id;
            self.push_seq(seq, recv_mono_ns, conn_id);
            return DedupOutcome::Accept { seq_gap: None };
        }

        // Fast path 2: `seq <= high_water_seq` — scan backwards from the most recently inserted
        // slot so racing duplicates arriving right after the winner hit on the first iteration.
        let count = self.seq_filled;
        let mut idx = self.seq_cursor.wrapping_sub(1) & SEEN_RING_MASK;
        for _ in 0..count {
            if self.seq_keys[idx] == seq {
                let meta = self.seq_meta[idx];
                let saved_ns = recv_mono_ns.saturating_sub(meta.winner_mono_ns);
                return DedupOutcome::Duplicate {
                    winner_conn_id: meta.winner_conn_id,
                    latency_saved_ns: saved_ns,
                };
            }
            idx = idx.wrapping_sub(1) & SEEN_RING_MASK;
        }

        // `seq < high_water_seq` and not in ring:
        // - If within the 64-entry micro-reordering window and stream allows out-of-order
        //   (e.g. Trade), accept and record so duplicates from slower connections are dropped.
        // - Otherwise it's stale state (older BBO/Book update or outside window): drop, and blame
        //   the delivering connection for trailing whoever set the high-water mark.
        let distance = self.high_water_seq - seq;
        if allow_out_of_order_accept && distance < SEEN_RING_CAP as u64 {
            self.push_seq(seq, recv_mono_ns, conn_id);
            return DedupOutcome::Accept { seq_gap: None };
        }

        // The frame's own winner has left the ring. Blame the connection holding the high-water
        // mark, which is ahead of this one, so shard churn still sees a connection that lags by
        // more than the window as losing; with no exact winner arrival, the unknown saving stays
        // out of the latency histogram.
        DedupOutcome::Stale {
            leader_conn_id: self.high_water_conn_id,
        }
    }

    #[inline(always)]
    fn push_seq(&mut self, seq: u64, winner_mono_ns: u64, winner_conn_id: u8) {
        let pos = self.seq_cursor;
        self.seq_keys[pos] = seq;
        self.seq_meta[pos] = WinnerMeta {
            winner_mono_ns,
            winner_conn_id,
        };
        self.seq_cursor = (pos + 1) & SEEN_RING_MASK;
        if self.seq_filled < SEEN_RING_CAP {
            self.seq_filled += 1;
        }
    }

    #[inline]
    fn check_hash(
        &mut self,
        exchange_ts_ns: i64,
        payload_hash: u64,
        recv_mono_ns: u64,
        conn_id: u8,
        allow_out_of_order_accept: bool,
    ) -> DedupOutcome {
        let count = self.hash_filled;
        // Fast path: if the ring is empty or `exchange_ts_ns` strictly exceeds every timestamp
        // ever recorded in the ring, this `(exchange_ts_ns, payload_hash)` cannot be a duplicate.
        if count == 0 || exchange_ts_ns > self.max_hash_ts {
            self.max_hash_ts = exchange_ts_ns;
            self.max_hash_conn_id = conn_id;
            self.push_hash(exchange_ts_ns, payload_hash, recv_mono_ns, conn_id);
            return DedupOutcome::Accept { seq_gap: None };
        }

        if exchange_ts_ns == 0 && !allow_out_of_order_accept {
            // Scan backwards for the *oldest* unseen match (`entry_pos > conn_pos`), stopping
            // early once `entry_pos <= conn_pos` because `hash_pos` decreases monotonically.
            // Taking the newest match would jump `conn_hash_pos` over intermediate updates when a
            // fast connection oscillates A -> B -> A before a slower connection delivers its first A.
            let conn_pos = self
                .conn_hash_pos
                .get(conn_id as usize)
                .copied()
                .unwrap_or(0);
            let mut oldest_unseen = None;
            let mut idx = self.hash_cursor.wrapping_sub(1) & SEEN_RING_MASK;
            for _ in 0..count {
                let entry_pos = self.hash_pos[idx];
                if entry_pos <= conn_pos {
                    break;
                }
                if self.hash_keys[idx] == payload_hash && self.hash_ts[idx] == 0 {
                    oldest_unseen = Some((entry_pos, self.hash_meta[idx]));
                }
                idx = idx.wrapping_sub(1) & SEEN_RING_MASK;
            }
            if let Some((entry_pos, meta)) = oldest_unseen {
                self.mark_conn_pos(conn_id, entry_pos);
                let saved_ns = recv_mono_ns.saturating_sub(meta.winner_mono_ns);
                if saved_ns > ZERO_TS_RACE_WINDOW_NS {
                    return DedupOutcome::Stale {
                        leader_conn_id: meta.winner_conn_id,
                    };
                }
                return DedupOutcome::Duplicate {
                    winner_conn_id: meta.winner_conn_id,
                    latency_saved_ns: saved_ns,
                };
            }
            self.push_hash(0, payload_hash, recv_mono_ns, conn_id);
            return DedupOutcome::Accept { seq_gap: None };
        }

        // Scan backwards from the most recent entry so racing duplicates hit immediately.
        let mut idx = self.hash_cursor.wrapping_sub(1) & SEEN_RING_MASK;
        for _ in 0..count {
            if self.hash_keys[idx] == payload_hash && self.hash_ts[idx] == exchange_ts_ns {
                let meta = self.hash_meta[idx];
                let entry_pos = self.hash_pos[idx];
                let saved_ns = recv_mono_ns.saturating_sub(meta.winner_mono_ns);
                self.mark_conn_pos(conn_id, entry_pos);
                return DedupOutcome::Duplicate {
                    winner_conn_id: meta.winner_conn_id,
                    latency_saved_ns: saved_ns,
                };
            }
            idx = idx.wrapping_sub(1) & SEEN_RING_MASK;
        }

        // Not seen, and timestamped strictly before the newest update on a stream whose updates
        // replace state (BBO, book, mark): stale state, dropped like a stale sequence number and
        // blamed on whoever delivered the newest update. Trades may legitimately interleave
        // timestamps; `exchange_ts_ns == 0` (venue omits it) carries no ordering.
        if !allow_out_of_order_accept && exchange_ts_ns > 0 && exchange_ts_ns < self.max_hash_ts {
            return DedupOutcome::Stale {
                leader_conn_id: self.max_hash_conn_id,
            };
        }

        self.push_hash(exchange_ts_ns, payload_hash, recv_mono_ns, conn_id);
        DedupOutcome::Accept { seq_gap: None }
    }

    #[inline(always)]
    fn push_hash(
        &mut self,
        exchange_ts_ns: i64,
        payload_hash: u64,
        winner_mono_ns: u64,
        winner_conn_id: u8,
    ) {
        let pos = self.hash_cursor;
        self.hash_keys[pos] = payload_hash;
        self.hash_ts[pos] = exchange_ts_ns;
        self.hash_meta[pos] = WinnerMeta {
            winner_mono_ns,
            winner_conn_id,
        };
        self.hash_pushes += 1;
        self.hash_pos[pos] = self.hash_pushes;
        self.mark_conn_pos(winner_conn_id, self.hash_pushes);
        self.hash_cursor = (pos + 1) & SEEN_RING_MASK;
        if self.hash_filled < SEEN_RING_CAP {
            self.hash_filled += 1;
        }
    }

    #[inline(always)]
    fn mark_conn_pos(&mut self, conn_id: u8, entry_pos: u64) {
        if let Some(pos) = self.conn_hash_pos.get_mut(conn_id as usize) {
            *pos = (*pos).max(entry_pos);
        }
    }
}

/// Live race telemetry accumulated per venue.
///
/// Latency samples are recorded into the current interval's histograms only (one record per
/// event, the same hot-path cost as a single lifetime histogram). [`RaceStats::reset_interval`]
/// folds the interval into the lifetime histograms and starts a new one; a snapshot merges the
/// open interval in, so lifetime quantiles always cover every sample.
pub struct RaceStats {
    pub accepted: u64,
    pub duplicates_dropped: u64,
    pub seq_gaps: u64,
    pub parse_errors: u64,
    pub control_frames: u64,
    pub channel_dropped: u64,
    /// Slow load-balancer shard reconnects triggered by adaptive shard churn.
    pub shard_churns: u64,
    /// Events forwarded WITHOUT deduplication because the stream table was full
    /// ([`PacketDeduplicator::new`]'s `max_streams`): racing duplicates of those streams reach
    /// consumers. Non-zero means the cap is too small for the subscribed symbols.
    pub stream_cap_bypassed: u64,
    pub conn_wins: [u64; MAX_CONNS],
    /// Lifetime samples up to the last interval reset.
    folded_saved_ns: Histogram<u64>,
    folded_parse_ns: Histogram<u64>,
    /// Samples since the last interval reset: what telemetry publishes, so a latency spike after
    /// hours of uptime is not averaged away by the lifetime histogram.
    interval_saved_ns: Histogram<u64>,
    interval_parse_ns: Histogram<u64>,
}

impl Default for RaceStats {
    fn default() -> Self {
        Self::new()
    }
}

fn latency_histogram() -> Histogram<u64> {
    Histogram::new_with_bounds(1, MAX_SAVED_NS, 3).expect("valid hdrhistogram bounds")
}

/// `value_at_quantile(q)` in microseconds, `None` for an empty histogram.
fn quantile_us(h: &Histogram<u64>, q: f64) -> Option<f64> {
    (!h.is_empty()).then(|| h.value_at_quantile(q) as f64 / 1_000.0)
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
            shard_churns: 0,
            stream_cap_bypassed: 0,
            conn_wins: [0; MAX_CONNS],
            folded_saved_ns: latency_histogram(),
            folded_parse_ns: latency_histogram(),
            interval_saved_ns: latency_histogram(),
            interval_parse_ns: latency_histogram(),
        }
    }

    #[inline(always)]
    fn record_parse_ns(&mut self, parse_ns: u64) {
        let _ = self.interval_parse_ns.record(parse_ns.min(MAX_SAVED_NS));
    }

    #[inline(always)]
    fn record_saved_ns(&mut self, saved_ns: u64) {
        let _ = self.interval_saved_ns.record(saved_ns.min(MAX_SAVED_NS));
    }

    /// Folds the current interval into the lifetime histograms and starts a new interval.
    pub fn reset_interval(&mut self) {
        // Same bounds and precision on both sides: `add` cannot fail.
        let _ = self.folded_parse_ns.add(&self.interval_parse_ns);
        let _ = self.folded_saved_ns.add(&self.interval_saved_ns);
        self.interval_parse_ns.reset();
        self.interval_saved_ns.reset();
    }

    fn interval_latency(&self) -> IntervalLatency {
        IntervalLatency {
            parse_samples: self.interval_parse_ns.len(),
            parse_p50_us: quantile_us(&self.interval_parse_ns, 0.50),
            parse_p99_us: quantile_us(&self.interval_parse_ns, 0.99),
            saved_samples: self.interval_saved_ns.len(),
            saved_p50_us: quantile_us(&self.interval_saved_ns, 0.50),
            saved_p95_us: quantile_us(&self.interval_saved_ns, 0.95),
        }
    }

    /// Lifetime histogram: the folded samples plus the open interval (copied only when the
    /// interval holds samples).
    fn lifetime<'a>(
        folded: &'a Histogram<u64>,
        interval: &Histogram<u64>,
    ) -> Cow<'a, Histogram<u64>> {
        if interval.is_empty() {
            return Cow::Borrowed(folded);
        }
        let mut merged = folded.clone();
        let _ = merged.add(interval);
        Cow::Owned(merged)
    }

    pub fn snapshot(&self, num_conns: u8) -> RaceStatsSnapshot {
        let total = self.accepted + self.duplicates_dropped;
        let dedup_ratio = if total > 0 {
            self.duplicates_dropped as f64 / total as f64
        } else {
            0.0
        };
        let n = (num_conns as usize).min(MAX_CONNS);
        let saved = Self::lifetime(&self.folded_saved_ns, &self.interval_saved_ns);
        let parse = Self::lifetime(&self.folded_parse_ns, &self.interval_parse_ns);
        // Lifetime quantiles keep their established meaning: 0.0 when nothing was recorded
        // (`saved_samples` / no events tell the reader there is no sample).
        let us = |h: &Histogram<u64>, q: f64| quantile_us(h, q).unwrap_or(0.0);

        RaceStatsSnapshot {
            accepted: self.accepted,
            duplicates_dropped: self.duplicates_dropped,
            seq_gaps: self.seq_gaps,
            parse_errors: self.parse_errors,
            control_frames: self.control_frames,
            channel_dropped: self.channel_dropped,
            shard_churns: self.shard_churns,
            stream_cap_bypassed: self.stream_cap_bypassed,
            dedup_ratio,
            conn_wins: self.conn_wins[..n].to_vec(),
            saved_samples: saved.len(),
            saved_p50_us: us(&saved, 0.50),
            saved_p95_us: us(&saved, 0.95),
            saved_p99_us: us(&saved, 0.99),
            saved_max_us: if saved.is_empty() {
                0.0
            } else {
                saved.max() as f64 / 1_000.0
            },
            parse_p50_us: us(&parse, 0.50),
            parse_p99_us: us(&parse, 0.99),
            interval: self.interval_latency(),
        }
    }
}

/// Latency quantiles of one interval (since the last [`PacketDeduplicator::take_interval`]).
/// `None` when the interval recorded no sample: unknown, never zero.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct IntervalLatency {
    pub parse_samples: u64,
    pub parse_p50_us: Option<f64>,
    pub parse_p99_us: Option<f64>,
    /// Duplicate pairs raced this interval whose winner arrival was measured.
    pub saved_samples: u64,
    pub saved_p50_us: Option<f64>,
    pub saved_p95_us: Option<f64>,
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
    /// Slow load-balancer shard reconnects triggered by adaptive shard churn.
    pub shard_churns: u64,
    /// Events forwarded undeduplicated because the stream table was full.
    pub stream_cap_bypassed: u64,
    pub dedup_ratio: f64,
    pub conn_wins: Vec<u64>,
    pub saved_samples: u64,
    pub saved_p50_us: f64,
    pub saved_p95_us: f64,
    pub saved_p99_us: f64,
    pub saved_max_us: f64,
    pub parse_p50_us: f64,
    pub parse_p99_us: f64,
    /// Latency since the last [`PacketDeduplicator::take_interval`] (the cumulative quantiles
    /// above cover the whole run). Taking a snapshot does not reset it.
    pub interval: IntervalLatency,
}

/// O(1) multi-connection packet deduplicator with per-venue race telemetry.
///
/// Tracks per-`(VenueId, SymbolId, StreamKind)` sequence high-water marks + 64-entry seen rings
/// (when `event.seq > 0`) and `(exchange_ts_ns, payload_hash)` 64-entry bounded rings
/// (when `event.seq == 0`).
pub struct PacketDeduplicator {
    streams: HashMap<u32, Box<StreamDedupState>, FxBuildHasher>,
    stats: [Option<Box<RaceStats>>; VenueId::COUNT],
    max_streams: usize,
    /// Wire time of the last "stream table full" warning; bypasses in between are counted.
    last_cap_warn_mono_ns: Option<u64>,
    suppressed_cap_warns: u64,
}

impl Default for PacketDeduplicator {
    fn default() -> Self {
        Self::new(4096)
    }
}

impl PacketDeduplicator {
    pub fn new(max_streams: usize) -> Self {
        Self {
            streams: HashMap::with_capacity_and_hasher(max_streams.min(256), FxBuildHasher),
            stats: std::array::from_fn(|_| None),
            max_streams,
            last_cap_warn_mono_ns: None,
            suppressed_cap_warns: 0,
        }
    }

    #[inline(always)]
    fn stats_mut(&mut self, venue: VenueId) -> &mut RaceStats {
        let slot = &mut self.stats[venue.as_u8() as usize];
        slot.get_or_insert_with(|| Box::new(RaceStats::new()))
    }

    pub fn ensure_venue(&mut self, venue: VenueId) {
        let _ = self.stats_mut(venue);
    }

    /// Evaluates `event`, updates per-venue `RaceStats`, and returns `Accept` or `Duplicate`.
    #[inline]
    pub fn check_and_record(&mut self, event: &NormalizedEvent) -> DedupOutcome {
        let stream_kind = event.payload.stream_kind();
        let venue_idx = event.venue.as_u8() as usize;
        let stats = self.stats[venue_idx]
            .get_or_insert_with(|| Box::new(RaceStats::new()))
            .as_mut();

        // FeedStatus events bypass market-data deduplication.
        if stream_kind == StreamKind::Status {
            return DedupOutcome::Accept { seq_gap: None };
        }

        let parse_ns = event.timings.parse_latency_ns();
        if parse_ns > 0 {
            stats.record_parse_ns(parse_ns);
        }

        let packed_key = pack_dedup_key(event.venue, event.symbol, stream_kind);
        let state = if let Some(existing) = self.streams.get_mut(&packed_key) {
            existing.as_mut()
        } else {
            if self.streams.len() >= self.max_streams {
                // Bounded stream table: do not grow unbounded on malicious/garbage symbols. The
                // event is forwarded undeduplicated, which is counted and warned about.
                stats.accepted += 1;
                stats.stream_cap_bypassed += 1;
                let cid = event.timings.winner_conn_id as usize;
                if cid < MAX_CONNS {
                    stats.conn_wins[cid] += 1;
                }
                let bypassed_total = stats.stream_cap_bypassed;
                self.warn_stream_cap_bypass(event, stream_kind, bypassed_total);
                return DedupOutcome::Accept { seq_gap: None };
            }
            self.streams
                .entry(packed_key)
                .or_insert_with(|| Box::new(StreamDedupState::default()))
                .as_mut()
        };

        let conn_id = event.timings.winner_conn_id;
        let recv_mono_ns = event.timings.wire_recv_mono_ns;

        // Trades and liquidations are events that legitimately arrive out of order (Lighter lists
        // liquidations newest first; batches interleave timestamps); every other stream carries
        // state, where an older update is stale.
        let allow_ooo = matches!(stream_kind, StreamKind::Trade | StreamKind::Liquidation);
        let outcome = if event.seq > 0 {
            state.check_seq(event.seq, recv_mono_ns, conn_id, allow_ooo)
        } else {
            let payload_hash = event.payload.payload_hash();
            state.check_hash(
                event.timings.exchange_ts_ns,
                payload_hash,
                recv_mono_ns,
                conn_id,
                allow_ooo,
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
            // Stale updates are dropped like duplicates, but there is no exact winner arrival to
            // measure against, so they stay out of the race-savings histogram.
            DedupOutcome::Stale { .. } => stats.duplicates_dropped += 1,
            DedupOutcome::Duplicate {
                winner_conn_id,
                latency_saved_ns,
            } => {
                stats.duplicates_dropped += 1;
                // Record exact latency saved when a slower connection delivers the same packet later.
                if conn_id != winner_conn_id && latency_saved_ns > 0 {
                    stats.record_saved_ns(latency_saved_ns);
                }
            }
        }

        outcome
    }

    /// At most one warning per [`STREAM_CAP_WARN_INTERVAL_NS`] of wire time; the ones in
    /// between are counted and reported by the next warning.
    #[cold]
    fn warn_stream_cap_bypass(
        &mut self,
        event: &NormalizedEvent,
        stream: StreamKind,
        bypassed_total: u64,
    ) {
        let now = event.timings.wire_recv_mono_ns;
        let due = self
            .last_cap_warn_mono_ns
            .is_none_or(|last| now.saturating_sub(last) >= STREAM_CAP_WARN_INTERVAL_NS);
        if !due {
            self.suppressed_cap_warns += 1;
            return;
        }
        warn!(
            venue = %event.venue,
            symbol = %event.symbol,
            stream = ?stream,
            max_streams = self.max_streams,
            stream_cap_bypassed = bypassed_total,
            suppressed = self.suppressed_cap_warns,
            "dedup stream table full: forwarding events WITHOUT deduplication (racing duplicates reach consumers); raise max_streams or subscribe fewer symbols"
        );
        self.last_cap_warn_mono_ns = Some(now);
        self.suppressed_cap_warns = 0;
    }

    pub fn record_parse_error(&mut self, venue: VenueId) {
        self.stats_mut(venue).parse_errors += 1;
    }

    pub fn record_control_frame(&mut self, venue: VenueId) {
        self.stats_mut(venue).control_frames += 1;
    }

    pub fn record_channel_drop(&mut self, venue: VenueId) {
        self.stats_mut(venue).channel_dropped += 1;
    }

    pub fn record_shard_churn(&mut self, venue: VenueId) {
        self.stats_mut(venue).shard_churns += 1;
    }

    pub fn stats_for(&self, venue: VenueId, num_conns: u8) -> Option<RaceStatsSnapshot> {
        self.stats[venue.as_u8() as usize]
            .as_deref()
            .map(|s| s.snapshot(num_conns))
    }

    /// [`Self::stats_for`], then starts a new latency interval for `venue`: the snapshot's
    /// `interval` covers exactly the time since the previous call. Meant for ONE periodic
    /// consumer (the telemetry tick); a second caller would split the intervals between them.
    pub fn take_interval(&mut self, venue: VenueId, num_conns: u8) -> Option<RaceStatsSnapshot> {
        let stats = self.stats[venue.as_u8() as usize].as_deref_mut()?;
        let snapshot = stats.snapshot(num_conns);
        stats.reset_interval();
        Some(snapshot)
    }

    pub fn all_stats(&self, num_conns: u8) -> HashMap<VenueId, RaceStatsSnapshot> {
        let mut out = HashMap::new();
        for &venue in VenueId::all() {
            if let Some(s) = self.stats[venue.as_u8() as usize].as_deref() {
                out.insert(venue, s.snapshot(num_conns));
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use mm_core::{EventTimings, MarketEvent, SCALE};
    use tracing::span::{Attributes, Id, Record};
    use tracing::{Event, Level, Metadata, Subscriber};

    use super::*;

    const US: u64 = 1_000;
    const SEC: u64 = 1_000_000_000;

    /// Sequenced BBO for `symbol` read by `conn_id` at `wire_mono_ns`, parsed `parse_ns` later.
    fn bbo(
        symbol: u16,
        seq: u64,
        conn_id: u8,
        wire_mono_ns: u64,
        parse_ns: u64,
    ) -> NormalizedEvent {
        let mut timings = EventTimings::from_wire(wire_mono_ns, 1_796_800_000_000_000_000, conn_id);
        timings.parsed_mono_ns = wire_mono_ns + parse_ns;
        NormalizedEvent {
            venue: VenueId::BinanceFutures,
            symbol: SymbolId(symbol),
            seq,
            timings,
            payload: MarketEvent::Bbo {
                bid_px: 100 * SCALE,
                bid_qty: SCALE,
                ask_px: 101 * SCALE,
                ask_qty: SCALE,
            },
        }
    }

    fn stats(dedup: &PacketDeduplicator) -> RaceStatsSnapshot {
        dedup.stats_for(VenueId::BinanceFutures, 2).unwrap()
    }

    /// Counts WARN events; everything else is ignored.
    struct WarnCounter(Arc<AtomicUsize>);

    impl Subscriber for WarnCounter {
        fn enabled(&self, _: &Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &Attributes<'_>) -> Id {
            Id::from_u64(1)
        }
        fn record(&self, _: &Id, _: &Record<'_>) {}
        fn record_follows_from(&self, _: &Id, _: &Id) {}
        fn event(&self, event: &Event<'_>) {
            if *event.metadata().level() == Level::WARN {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
        fn enter(&self, _: &Id) {}
        fn exit(&self, _: &Id) {}
    }

    #[test]
    fn a_full_stream_table_forwards_undeduplicated_events_counted_and_warned_at_most_every_10s() {
        let warns = Arc::new(AtomicUsize::new(0));
        let mut dedup = PacketDeduplicator::new(1);
        tracing::subscriber::with_default(WarnCounter(Arc::clone(&warns)), || {
            // Symbol 0 takes the only slot and is deduplicated as usual.
            assert!(matches!(
                dedup.check_and_record(&bbo(0, 1, 0, SEC, US)),
                DedupOutcome::Accept { .. }
            ));
            assert!(matches!(
                dedup.check_and_record(&bbo(0, 1, 1, SEC + US, US)),
                DedupOutcome::Duplicate { .. }
            ));
            // Symbol 1 has no slot: both racing copies pass, and both are counted.
            for conn_id in [0, 1] {
                assert_eq!(
                    dedup.check_and_record(&bbo(1, 7, conn_id, 2 * SEC, US)),
                    DedupOutcome::Accept { seq_gap: None }
                );
            }
        });
        assert_eq!(stats(&dedup).stream_cap_bypassed, 2);
        assert_eq!(
            warns.load(Ordering::SeqCst),
            1,
            "the second bypass is rate-limited"
        );

        tracing::subscriber::with_default(WarnCounter(Arc::clone(&warns)), || {
            dedup.check_and_record(&bbo(1, 8, 0, 11 * SEC, US));
            dedup.check_and_record(&bbo(1, 9, 0, 12 * SEC + 1, US));
        });
        assert_eq!(stats(&dedup).stream_cap_bypassed, 4);
        assert_eq!(
            warns.load(Ordering::SeqCst),
            2,
            "warns again once 10s of wire time passed, then is rate-limited again"
        );
    }

    const MS: u64 = 1_000_000;

    /// Open interest with neither a sequence number nor an exchange timestamp (Hyperliquid
    /// `activeAssetCtx`), read by `conn_id` at `wire_mono_ns`.
    fn untimed_oi(open_interest: i64, conn_id: u8, wire_mono_ns: u64) -> NormalizedEvent {
        NormalizedEvent {
            venue: VenueId::BinanceFutures,
            symbol: SymbolId(0),
            seq: 0,
            timings: EventTimings::from_wire(wire_mono_ns, 1_796_800_000_000_000_000, conn_id),
            payload: MarketEvent::OpenInterest { open_interest },
        }
    }

    /// Feeds `(value, conn, ms)` frames in order; returns which were forwarded.
    fn forwarded(dedup: &mut PacketDeduplicator, frames: &[(i64, u8, u64)]) -> Vec<(i64, u8)> {
        frames
            .iter()
            .filter(|&&(v, c, ms)| {
                matches!(
                    dedup.check_and_record(&untimed_oi(v, c, SEC + ms * MS)),
                    DedupOutcome::Accept { .. }
                )
            })
            .map(|&(v, c, _)| (v, c))
            .collect()
    }

    #[test]
    fn an_untimed_state_value_that_returns_is_forwarded_and_only_true_racing_copies_are_timed() {
        const A: i64 = 7;
        const B: i64 = 8;
        // The value goes A -> B -> A, the return landing 300ms (inside the race window) and
        // 900ms (outside it) after the first A, first on conn 1 and then on conn 0.
        for return_ms in [300, 900] {
            let mut dedup = PacketDeduplicator::default();
            let frames = [
                (A, 0, 0),
                (A, 1, 2),
                (B, 0, 100),
                (B, 1, 103),
                (A, 1, return_ms),
                (A, 0, return_ms + 4),
            ];
            assert_eq!(
                forwarded(&mut dedup, &frames),
                vec![(A, 0), (B, 0), (A, 1)],
                "return after {return_ms}ms: every value change reaches consumers exactly once"
            );
            let s = stats(&dedup);
            assert_eq!((s.accepted, s.duplicates_dropped), (3, 3));
            assert_eq!(s.conn_wins[..2], [2, 1]);
            // Only the three real races were timed (2, 3 and 4ms), never the gap to the first A.
            assert_eq!(s.saved_samples, 3, "return after {return_ms}ms");
            assert!(s.saved_max_us <= 4_100.0, "{}", s.saved_max_us);
        }
    }

    #[test]
    fn a_late_copy_of_an_untimed_state_value_never_regresses_consumers() {
        const A: i64 = 7;
        const B: i64 = 8;
        let mut dedup = PacketDeduplicator::default();
        // Conn 1 trails conn 0 by 400ms, then by 700ms: its copies are copies however late.
        let frames = [(A, 0, 0), (B, 0, 100), (A, 1, 400), (B, 1, 800)];

        assert_eq!(forwarded(&mut dedup, &frames), vec![(A, 0), (B, 0)]);
        let s = stats(&dedup);
        assert_eq!(s.duplicates_dropped, 2);
        // The copy within the race window is timed; the one beyond it is dropped untimed.
        assert_eq!(s.saved_samples, 1);
        assert!(
            (s.saved_p50_us - 400_000.0).abs() <= 400.0,
            "{}",
            s.saved_p50_us
        );
    }

    #[test]
    fn fast_untimed_oscillation_matches_oldest_unseen_without_phantom_replays() {
        const A: i64 = 100;
        const B: i64 = 101;
        let mut dedup = PacketDeduplicator::default();
        // Conn 0 delivers A, B, A faster than conn 1's 15ms lag. Conn 1's delayed A must match
        // the FIRST A (pos=1), not the second A (pos=3), so its delayed B and second A are all
        // recognized as duplicates with accurate 15ms race savings.
        let frames = [
            (A, 0, 0),
            (B, 0, 5),
            (A, 0, 10),
            (A, 1, 15),
            (B, 1, 20),
            (A, 1, 25),
        ];
        assert_eq!(
            forwarded(&mut dedup, &frames),
            vec![(A, 0), (B, 0), (A, 0)],
            "delayed conn 1 copies must never emit phantom B -> A oscillations"
        );
        let s = stats(&dedup);
        assert_eq!((s.accepted, s.duplicates_dropped), (3, 3));
        assert_eq!(s.conn_wins[..2], [3, 0]);
        assert_eq!(s.saved_samples, 3);
        assert!(
            (s.saved_p50_us - 15_000.0).abs() <= 200.0,
            "expected ~15ms race savings, got {}",
            s.saved_p50_us
        );
    }

    #[test]
    fn interval_latency_covers_only_the_time_since_the_last_take_and_lifetime_keeps_everything() {
        let mut dedup = PacketDeduplicator::default();
        // A calm interval: 100 frames parsed in 2us, each raced by conn 1 arriving 300us later.
        for seq in 1..=100 {
            let t = seq * SEC / 100;
            dedup.check_and_record(&bbo(0, seq, 0, t, 2 * US));
            dedup.check_and_record(&bbo(0, seq, 1, t + 300 * US, 2 * US));
        }
        let calm = dedup.take_interval(VenueId::BinanceFutures, 2).unwrap();
        let close =
            |got: Option<f64>, want: f64| got.is_some_and(|v| (v - want).abs() <= want * 0.01);
        assert!(
            close(calm.interval.parse_p50_us, 2.0),
            "{:?}",
            calm.interval
        );
        assert!(
            close(calm.interval.saved_p95_us, 300.0),
            "{:?}",
            calm.interval
        );

        // A spike interval: 10 frames take 5ms to parse and conn 1 trails by 40ms.
        for seq in 101..=110 {
            let t = seq * SEC / 100;
            dedup.check_and_record(&bbo(0, seq, 0, t, 5_000 * US));
            dedup.check_and_record(&bbo(0, seq, 1, t + 40_000 * US, 5_000 * US));
        }
        let spike = stats(&dedup);
        assert!(
            close(spike.interval.parse_p50_us, 5_000.0),
            "{:?}",
            spike.interval
        );
        assert!(
            close(spike.interval.saved_p95_us, 40_000.0),
            "{:?}",
            spike.interval
        );
        assert_eq!(spike.interval.parse_samples, 20);
        // The lifetime view still holds the calm samples, which hide the spike at p50.
        assert!(
            (spike.parse_p50_us - 2.0).abs() <= 0.02,
            "{}",
            spike.parse_p50_us
        );
        assert_eq!(spike.saved_samples, 110);

        // A plain snapshot does not start a new interval; a take does.
        assert_eq!(stats(&dedup).interval, spike.interval);
        dedup.take_interval(VenueId::BinanceFutures, 2);
        let quiet = stats(&dedup);
        assert_eq!(
            quiet.interval,
            IntervalLatency::default(),
            "no sample is unknown, not 0"
        );
        assert_eq!(
            quiet.saved_samples, 110,
            "lifetime keeps the folded intervals"
        );
        assert!(
            (quiet.parse_p50_us - 2.0).abs() <= 0.02,
            "{}",
            quiet.parse_p50_us
        );
    }
}
