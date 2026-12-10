//! Single-pass, bounded-memory anomaly miner over a recording.
//!
//! State per (symbol, venue) is fixed-size, ranked outputs are fixed-capacity top-K heaps,
//! and totals count every anomaly so nothing dropped from a ranked list goes unreported.
//!
//! Recordings are written in arrival order, which trails wire order by each venue task's
//! pipeline latency. The scanner therefore holds events in a bounded wire-time reorder buffer
//! and runs its state machines strictly in wire order; an event older than one already scanned
//! is dropped and counted ([`ScanStats::late_events`]) rather than applied out of order.

use std::cmp::{Ordering, Reverse};
use std::collections::{BinaryHeap, HashMap, VecDeque};
use std::ops::ControlFlow;

use mm_core::{MarketEvent, NormalizedEvent, SCALE, VenueId};
use serde::{Deserialize, Serialize};

use super::{
    BookReset, BookTracker, EventFilter, EventKind, MicroscopeError, NS_PER_MS, QuoteUpdate,
    Recording, ScopedEvent, StreamStats, SymbolKey, TopOfBook, WindowPosition, book_reset, bps,
    parse_to_dedup_ns, venue_name, venue_names, wire_to_parse_ns,
};

const VENUES: usize = VenueId::COUNT;

/// Per-(symbol, venue) cap on samples held for the trailing move window. A burst beyond it
/// drops the oldest sample (shortening the effective window) and is counted in
/// [`ScanStats::move_window_overflows`].
const MOVE_WINDOW_CAP: usize = 4_096;

/// Events held for wire-time reordering. Past this the oldest held event is released before its
/// reorder window has elapsed, counted in [`ScanStats::reorder_overflows`].
const REORDER_CAP: usize = 1 << 18;

#[inline]
fn venue_at(idx: usize) -> VenueId {
    VenueId::from_u8(idx as u8).expect("venue index < VenueId::COUNT")
}

#[inline]
fn venue_idx(venue: VenueId) -> usize {
    venue.as_u8() as usize
}

// ---------------------------------------------------------------------------------------------
// Configuration and report types
// ---------------------------------------------------------------------------------------------

/// Thresholds for one anomaly scan. Every field is required; the CLI owns the defaults.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct ScanConfig {
    /// Entries kept per ranked list.
    pub top_k: usize,
    /// Inter-arrival gap per (venue, symbol) counted as a stall (`gap >= stall_ms`).
    pub stall_ms: u64,
    /// Mid move, in bps, within `move_window_ms` that counts as a sharp move.
    pub move_bps: f64,
    pub move_window_ms: u64,
    /// How long after the first mover other venues can still arrive in the same episode.
    pub follow_window_ms: u64,
    /// Quotes older than this are not live: they cannot open crossed-book windows, they close
    /// open ones at `last_update + max_stale_ms`, and they never serve as a move baseline.
    pub max_stale_ms: u64,
    /// How long an event is held so events written later with an earlier wire time can still be
    /// scanned before it. Events arriving later than that are dropped and counted.
    pub reorder_window_ms: u64,
}

impl ScanConfig {
    pub const MAX_TOP_K: usize = 10_000;

    pub fn validate(&self) -> Result<(), MicroscopeError> {
        let invalid = |msg: String| Err(MicroscopeError::InvalidConfig(msg));
        if self.top_k == 0 || self.top_k > Self::MAX_TOP_K {
            return invalid(format!(
                "top_k must be in 1..={}, got {}",
                Self::MAX_TOP_K,
                self.top_k
            ));
        }
        if !self.move_bps.is_finite() || self.move_bps <= 0.0 {
            return invalid(format!(
                "move_bps must be finite and > 0, got {}",
                self.move_bps
            ));
        }
        for (name, ms) in [
            ("stall_ms", self.stall_ms),
            ("move_window_ms", self.move_window_ms),
            ("follow_window_ms", self.follow_window_ms),
            ("max_stale_ms", self.max_stale_ms),
            ("reorder_window_ms", self.reorder_window_ms),
        ] {
            if ms == 0 {
                return invalid(format!("{name} must be >= 1"));
            }
            if ms_to_ns(ms).is_none() {
                return invalid(format!("{name} = {ms} overflows i64 nanoseconds"));
            }
        }
        Ok(())
    }
}

fn ms_to_ns(ms: u64) -> Option<i64> {
    i64::try_from(ms).ok()?.checked_mul(NS_PER_MS)
}

/// One latency outlier. `zoom_ns` is the event's wire timestamp.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LatencySpike {
    pub zoom_ns: i64,
    /// Stage latency in ns, or signed `wire - exchange` ns for clock skew.
    pub value_ns: i64,
    #[serde(with = "venue_name")]
    pub venue: VenueId,
    pub symbol: String,
    pub conn_id: u8,
    pub kind: EventKind,
    pub seq: u64,
}

/// Worst events per stage, largest first. Clock skew is ranked by magnitude.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct LatencyOutliers {
    pub wire_to_parse: Vec<LatencySpike>,
    pub parse_to_dedup: Vec<LatencySpike>,
    pub clock_skew: Vec<LatencySpike>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StallEnd {
    /// The stream sent another event.
    Resumed,
    /// The stream stayed silent until the last event of the scan.
    EndOfData,
}

/// A silence of at least `stall_ms` on one (venue, symbol) stream. `zoom_ns == start_ns`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Stall {
    pub zoom_ns: i64,
    #[serde(with = "venue_name")]
    pub venue: VenueId,
    pub symbol: String,
    /// Last event before the silence.
    pub start_ns: i64,
    /// First event after it, or the scan's last event for [`StallEnd::EndOfData`].
    pub end_ns: i64,
    pub gap_ns: i64,
    pub end: StallEnd,
}

/// Stall totals for one stream that stalled at least once.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StreamStalls {
    #[serde(with = "venue_name")]
    pub venue: VenueId,
    pub symbol: String,
    pub events: u64,
    pub stalls: u64,
    pub max_gap_ns: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct StallReport {
    pub total: u64,
    /// Longest stalls first.
    pub top: Vec<Stall>,
    pub streams: Vec<StreamStalls>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ArbCloseReason {
    /// A quote update removed the cross.
    Uncrossed,
    /// One side's quote aged past `max_stale_ms`; closed at that expiry instant.
    QuoteStale,
    /// One side published an invalid quote (e.g. its own book crossed).
    QuoteInvalid,
    /// One side's feed reported a sequence gap or resync, discarding its book and quote.
    FeedReset,
    /// Still crossed at the scan's last event.
    EndOfData,
}

/// An interval where `best_bid(sell_venue) > best_ask(buy_venue)` with both quotes live.
/// `zoom_ns == open_ns`. Edges are measured against the buy price.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ArbWindow {
    pub zoom_ns: i64,
    pub symbol: String,
    /// Venue with the higher bid: sell there.
    #[serde(with = "venue_name")]
    pub sell_venue: VenueId,
    /// Venue with the lower ask: buy there.
    #[serde(with = "venue_name")]
    pub buy_venue: VenueId,
    pub open_ns: i64,
    pub close_ns: i64,
    pub duration_ns: i64,
    pub close_reason: ArbCloseReason,
    pub peak_ns: i64,
    pub peak_bid_px_e8: i64,
    pub peak_ask_px_e8: i64,
    pub peak_edge_e8: i64,
    pub peak_gross_bps: f64,
    /// Sum of both venues' default retail taker fees.
    pub taker_fees_bps: f64,
    pub peak_net_bps: f64,
    /// `min(bid size on sell venue, ask size on buy venue)` at the peak; `None` when either
    /// venue publishes no size.
    pub size_at_peak_e8: Option<i64>,
    /// `size_at_peak * peak_ask_px` in quote currency, `1e-8` units.
    pub notional_at_peak_e8: Option<i128>,
}

/// Totals for one ordered (sell venue, buy venue) pair on one symbol.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ArbPairSummary {
    pub symbol: String,
    #[serde(with = "venue_name")]
    pub sell_venue: VenueId,
    #[serde(with = "venue_name")]
    pub buy_venue: VenueId,
    pub windows: u64,
    pub net_positive_windows: u64,
    pub total_crossed_ns: i64,
    pub max_gross_bps: f64,
    pub max_net_bps: f64,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct CrossedBookReport {
    pub total_windows: u64,
    pub net_positive_windows: u64,
    /// Highest peak net edge first.
    pub top: Vec<ArbWindow>,
    /// Pairs by total crossed time, longest first.
    pub pairs: Vec<ArbPairSummary>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MoveDirection {
    Up,
    Down,
}

impl MoveDirection {
    const ALL: [Self; 2] = [Self::Up, Self::Down];

    const fn index(self) -> usize {
        match self {
            Self::Up => 0,
            Self::Down => 1,
        }
    }
}

/// When a venue's mid crossed the move threshold, relative to the episode's first mover.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct MoveArrival {
    #[serde(with = "venue_name")]
    pub venue: VenueId,
    pub ts_ns: i64,
    pub lag_ns: i64,
    pub move_bps: f64,
    pub from_mid_e8: i64,
    pub to_mid_e8: i64,
}

/// A sharp move and the order in which venues followed it. `zoom_ns == t0_ns`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MoveEpisode {
    pub zoom_ns: i64,
    pub symbol: String,
    pub direction: MoveDirection,
    #[serde(with = "venue_name")]
    pub leader: VenueId,
    pub t0_ns: i64,
    pub leader_move_bps: f64,
    /// Leader first (lag 0), then followers in arrival order.
    pub arrivals: Vec<MoveArrival>,
    /// Venues with a live quote at `t0` that did not cross the threshold within the follow window.
    /// Empty when `follow_window_truncated`: an unfinished window cannot show who missed.
    #[serde(with = "venue_names")]
    pub non_followers: Vec<VenueId>,
    /// The recording ended before `t0 + follow_window_ms`.
    pub follow_window_truncated: bool,
}

/// How one venue behaved across all move episodes.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VenueMoveStats {
    #[serde(with = "venue_name")]
    pub venue: VenueId,
    pub led: u64,
    pub followed: u64,
    /// Episodes with a completed follow window that this venue was live for but did not follow.
    pub missed: u64,
    pub mean_follow_lag_ns: Option<f64>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct MoveReport {
    pub total_episodes: u64,
    /// Largest leader move first.
    pub top: Vec<MoveEpisode>,
    /// Most episodes led first.
    pub venues: Vec<VenueMoveStats>,
}

/// Scan-side accounting. Every skipped or degraded input is counted here.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScanStats {
    pub stream: StreamStats,
    pub first_ns: Option<i64>,
    pub last_ns: Option<i64>,
    pub status_events: u64,
    /// In-window sequence-gap / resync statuses; each discarded its venue's books and quotes.
    pub feed_resets: u64,
    pub missing_parse_ts: u64,
    pub missing_dedup_ts: u64,
    pub missing_exchange_ts: u64,
    /// Settled book updates that were not a valid quote (empty side, own book crossed, bad price).
    pub invalid_quotes: u64,
    /// In-window L2 deltas ignored because no snapshot had seeded their book yet.
    pub unseeded_book_deltas: u64,
    pub move_window_overflows: u64,
    /// Events written more than the reorder window after a later-stamped event; dropped unscanned.
    pub late_events: u64,
    /// Events released before their reorder window elapsed because the buffer was full.
    pub reorder_overflows: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AnomalyReport {
    pub config: ScanConfig,
    pub stats: ScanStats,
    pub latency: LatencyOutliers,
    pub stalls: StallReport,
    pub crossed_books: CrossedBookReport,
    pub moves: MoveReport,
}

// ---------------------------------------------------------------------------------------------
// Fixed-capacity top-K
// ---------------------------------------------------------------------------------------------

/// Keeps the `cap` highest-scoring items. Equal scores keep the earliest offered item.
struct TopK<T> {
    cap: usize,
    heap: BinaryHeap<Reverse<Ranked<T>>>,
    next_order: u64,
}

struct Ranked<T> {
    score: f64,
    order: u64,
    item: T,
}

impl<T> Ord for Ranked<T> {
    fn cmp(&self, other: &Self) -> Ordering {
        // Higher score ranks higher; on ties the earlier offer ranks higher.
        self.score
            .total_cmp(&other.score)
            .then_with(|| other.order.cmp(&self.order))
    }
}

impl<T> PartialOrd for Ranked<T> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl<T> PartialEq for Ranked<T> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl<T> Eq for Ranked<T> {}

impl<T> TopK<T> {
    fn new(cap: usize) -> Self {
        Self {
            cap,
            heap: BinaryHeap::with_capacity(cap),
            next_order: 0,
        }
    }

    /// Builds the item only if it makes the cut.
    fn offer_with(&mut self, score: f64, make: impl FnOnce() -> T) {
        if self.heap.len() == self.cap
            && let Some(Reverse(lowest)) = self.heap.peek()
        {
            if score.total_cmp(&lowest.score) != Ordering::Greater {
                return;
            }
            self.heap.pop();
        }
        self.heap.push(Reverse(Ranked {
            score,
            order: self.next_order,
            item: make(),
        }));
        self.next_order += 1;
    }

    fn into_ranked(self) -> Vec<T> {
        let mut entries = self.heap.into_vec();
        entries.sort();
        entries.into_iter().map(|Reverse(r)| r.item).collect()
    }
}

// ---------------------------------------------------------------------------------------------
// Per-symbol state
// ---------------------------------------------------------------------------------------------

#[derive(Debug, Clone, Copy)]
struct LiveQuote {
    top: TopOfBook,
    updated_ns: i64,
}

/// Best moment of a crossed-book window.
#[derive(Debug, Clone, Copy)]
struct ArbPeak {
    ts_ns: i64,
    bid_px_e8: i64,
    bid_qty_e8: i64,
    ask_px_e8: i64,
    ask_qty_e8: i64,
}

impl ArbPeak {
    fn new(ts_ns: i64, seller: &TopOfBook, buyer: &TopOfBook) -> Self {
        Self {
            ts_ns,
            bid_px_e8: seller.bid_px_e8,
            bid_qty_e8: seller.bid_qty_e8,
            ask_px_e8: buyer.ask_px_e8,
            ask_qty_e8: buyer.ask_qty_e8,
        }
    }

    fn edge_e8(&self) -> i64 {
        self.bid_px_e8 - self.ask_px_e8
    }

    /// Strictly larger edge relative to the buy price, compared exactly in integers.
    fn beats(&self, other: &Self) -> bool {
        (self.edge_e8() as i128) * (other.ask_px_e8 as i128)
            > (other.edge_e8() as i128) * (self.ask_px_e8 as i128)
    }
}

#[derive(Debug, Clone, Copy)]
struct OpenArb {
    open_ns: i64,
    peak: ArbPeak,
}

/// Trailing-window min/max of a venue's mid using monotonic deques.
///
/// Each sample stays valid until the next one arrives (`end_ns`), so a quote that did not
/// change for a while is still the baseline a later jump is measured from.
#[derive(Debug, Default)]
struct MoveTracker {
    mins: VecDeque<MidSample>,
    maxs: VecDeque<MidSample>,
}

#[derive(Debug, Clone, Copy)]
struct MidSample {
    mid_e8: i64,
    /// When the next sample replaced this one (`i64::MAX` while it is the latest).
    end_ns: i64,
}

#[derive(Debug, Clone, Copy)]
struct MoveTrigger {
    direction: MoveDirection,
    move_bps: f64,
    from_mid_e8: i64,
    to_mid_e8: i64,
}

impl MoveTracker {
    fn clear(&mut self) {
        self.mins.clear();
        self.maxs.clear();
    }

    /// Adds a mid sample and returns a trigger when it sits at least `threshold_bps` away from
    /// the trailing window's extreme. A trigger resets the baseline to this sample.
    fn observe(
        &mut self,
        now: i64,
        mid_e8: i64,
        window_ns: i64,
        threshold_bps: f64,
        overflows: &mut u64,
    ) -> Option<MoveTrigger> {
        let cutoff = now.saturating_sub(window_ns);
        let mut overflowed = false;
        for (deque, keep_below) in [(&mut self.mins, true), (&mut self.maxs, false)] {
            if let Some(last) = deque.back_mut() {
                last.end_ns = now;
            }
            while deque.front().is_some_and(|s| s.end_ns <= cutoff) {
                deque.pop_front();
            }
            while deque.back().is_some_and(|s| {
                if keep_below {
                    s.mid_e8 >= mid_e8
                } else {
                    s.mid_e8 <= mid_e8
                }
            }) {
                deque.pop_back();
            }
            if deque.len() == MOVE_WINDOW_CAP {
                deque.pop_front();
                overflowed = true;
            }
            deque.push_back(MidSample {
                mid_e8,
                end_ns: i64::MAX,
            });
        }
        if overflowed {
            *overflows += 1;
        }

        let low = self.mins.front().map_or(mid_e8, |s| s.mid_e8);
        let high = self.maxs.front().map_or(mid_e8, |s| s.mid_e8);
        let up_bps = bps(mid_e8 - low, low);
        let down_bps = bps(high - mid_e8, high);
        let (direction, move_bps, from_mid_e8) = if up_bps >= down_bps {
            (MoveDirection::Up, up_bps, low)
        } else {
            (MoveDirection::Down, down_bps, high)
        };
        if move_bps < threshold_bps {
            return None;
        }
        self.clear();
        for deque in [&mut self.mins, &mut self.maxs] {
            deque.push_back(MidSample {
                mid_e8,
                end_ns: i64::MAX,
            });
        }
        Some(MoveTrigger {
            direction,
            move_bps,
            from_mid_e8,
            to_mid_e8: mid_e8,
        })
    }
}

/// Sharp-move thresholds in scan units.
#[derive(Debug, Clone, Copy)]
struct MoveParams {
    window_ns: i64,
    bps: f64,
}

#[derive(Debug)]
struct OpenEpisode {
    t0_ns: i64,
    /// Leader first; at most one entry per venue.
    arrivals: Vec<MoveArrival>,
    live_at_open: [bool; VENUES],
}

#[derive(Debug, Clone, Copy)]
struct StreamClock {
    last_ns: i64,
    events: u64,
    stalls: u64,
    max_gap_ns: i64,
}

struct SymbolState {
    name: String,
    quotes: [Option<LiveQuote>; VENUES],
    /// Indexed `[sell_venue * VENUES + buy_venue]`.
    open_arbs: Vec<Option<OpenArb>>,
    open_arb_count: usize,
    trackers: Vec<MoveTracker>,
    episodes: [Option<OpenEpisode>; 2],
    streams: [Option<StreamClock>; VENUES],
}

impl Default for SymbolState {
    fn default() -> Self {
        Self {
            name: String::new(),
            quotes: [None; VENUES],
            open_arbs: vec![None; VENUES * VENUES],
            open_arb_count: 0,
            trackers: (0..VENUES).map(|_| MoveTracker::default()).collect(),
            episodes: [None, None],
            streams: [None; VENUES],
        }
    }
}

impl SymbolState {
    fn is_live(&self, venue: usize, now: i64, stale_ns: i64) -> bool {
        self.quotes[venue].is_some_and(|q| now - q.updated_ns <= stale_ns)
    }

    /// When an open window stops being backed by two live quotes.
    fn arb_expiry(&self, idx: usize, stale_ns: i64) -> i64 {
        let seller = self.quotes[idx / VENUES].expect("open window implies a seller quote");
        let buyer = self.quotes[idx % VENUES].expect("open window implies a buyer quote");
        seller
            .updated_ns
            .min(buyer.updated_ns)
            .saturating_add(stale_ns)
    }

    /// Stores `venue`'s new valid quote stamped `now` and feeds its mid to the move tracker.
    fn store_quote(
        &mut self,
        venue: usize,
        top: TopOfBook,
        now: i64,
        stale_ns: i64,
        moves: MoveParams,
        overflows: &mut u64,
    ) -> Option<MoveTrigger> {
        if !self.is_live(venue, now, stale_ns) {
            // A quote resuming after going stale is not a move from its old price.
            self.trackers[venue].clear();
        }
        self.quotes[venue] = Some(LiveQuote {
            top,
            updated_ns: now,
        });
        self.trackers[venue].observe(now, top.mid_e8(), moves.window_ns, moves.bps, overflows)
    }

    /// Forgets `venue`'s quote and move baseline (invalid quote or feed reset).
    fn drop_quote(&mut self, venue: usize) {
        self.quotes[venue] = None;
        self.trackers[venue].clear();
    }

    fn close_arb(
        &mut self,
        symbol: SymbolKey,
        idx: usize,
        close_ns: i64,
        reason: ArbCloseReason,
        sink: &mut ArbSink,
    ) {
        if let Some(open) = self.open_arbs[idx].take() {
            self.open_arb_count -= 1;
            sink.record(
                symbol,
                &self.name,
                venue_at(idx / VENUES),
                venue_at(idx % VENUES),
                open,
                close_ns,
                reason,
            );
        }
    }

    /// Closes windows whose quotes went stale before `now`, at the exact expiry instant.
    fn expire_arbs(&mut self, symbol: SymbolKey, now: i64, stale_ns: i64, sink: &mut ArbSink) {
        if self.open_arb_count == 0 {
            return;
        }
        for idx in 0..VENUES * VENUES {
            if self.open_arbs[idx].is_some() {
                let expiry = self.arb_expiry(idx, stale_ns);
                if expiry < now {
                    self.close_arb(symbol, idx, expiry, ArbCloseReason::QuoteStale, sink);
                }
            }
        }
    }

    fn close_arbs_involving(
        &mut self,
        symbol: SymbolKey,
        venue: usize,
        now: i64,
        reason: ArbCloseReason,
        sink: &mut ArbSink,
    ) {
        if self.open_arb_count == 0 {
            return;
        }
        for other in 0..VENUES {
            self.close_arb(symbol, venue * VENUES + other, now, reason, sink);
            self.close_arb(symbol, other * VENUES + venue, now, reason, sink);
        }
    }

    /// Re-checks both directions between `venue` (just updated) and every other live quote.
    fn evaluate_arbs(
        &mut self,
        symbol: SymbolKey,
        venue: usize,
        now: i64,
        stale_ns: i64,
        sink: &mut ArbSink,
    ) {
        let Some(updated) = self.quotes[venue] else {
            return;
        };
        for other in 0..VENUES {
            if other == venue || !self.is_live(other, now, stale_ns) {
                continue;
            }
            let Some(other_quote) = self.quotes[other] else {
                continue;
            };
            self.update_pair(
                symbol,
                venue,
                other,
                &updated.top,
                &other_quote.top,
                now,
                sink,
            );
            self.update_pair(
                symbol,
                other,
                venue,
                &other_quote.top,
                &updated.top,
                now,
                sink,
            );
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn update_pair(
        &mut self,
        symbol: SymbolKey,
        seller: usize,
        buyer: usize,
        seller_top: &TopOfBook,
        buyer_top: &TopOfBook,
        now: i64,
        sink: &mut ArbSink,
    ) {
        let idx = seller * VENUES + buyer;
        if seller_top.bid_px_e8 > buyer_top.ask_px_e8 {
            let candidate = ArbPeak::new(now, seller_top, buyer_top);
            if let Some(open) = &mut self.open_arbs[idx] {
                if candidate.beats(&open.peak) {
                    open.peak = candidate;
                }
            } else {
                self.open_arbs[idx] = Some(OpenArb {
                    open_ns: now,
                    peak: candidate,
                });
                self.open_arb_count += 1;
            }
        } else {
            self.close_arb(symbol, idx, now, ArbCloseReason::Uncrossed, sink);
        }
    }

    fn expire_episodes(&mut self, now: i64, follow_ns: i64, sink: &mut MoveSink) {
        for direction in MoveDirection::ALL {
            let slot = &mut self.episodes[direction.index()];
            if slot
                .as_ref()
                .is_some_and(|ep| ep.t0_ns.saturating_add(follow_ns) < now)
            {
                let ep = slot.take().expect("checked above");
                sink.record(&self.name, direction, ep, false);
            }
        }
    }

    fn on_move_trigger(&mut self, venue: usize, trigger: MoveTrigger, now: i64, stale_ns: i64) {
        let arrival = MoveArrival {
            venue: venue_at(venue),
            ts_ns: now,
            lag_ns: 0,
            move_bps: trigger.move_bps,
            from_mid_e8: trigger.from_mid_e8,
            to_mid_e8: trigger.to_mid_e8,
        };
        if let Some(ep) = &mut self.episodes[trigger.direction.index()] {
            if !ep.arrivals.iter().any(|a| a.venue == arrival.venue) {
                ep.arrivals.push(MoveArrival {
                    lag_ns: now - ep.t0_ns,
                    ..arrival
                });
            }
            return;
        }
        let mut live_at_open = [false; VENUES];
        for (other, live) in live_at_open.iter_mut().enumerate() {
            *live = other != venue && self.is_live(other, now, stale_ns);
        }
        self.episodes[trigger.direction.index()] = Some(OpenEpisode {
            t0_ns: now,
            arrivals: vec![arrival],
            live_at_open,
        });
    }
}

// ---------------------------------------------------------------------------------------------
// Output sinks
// ---------------------------------------------------------------------------------------------

struct StallSink {
    total: u64,
    top: TopK<Stall>,
}

impl StallSink {
    fn record(&mut self, symbol: &str, venue: VenueId, start_ns: i64, end_ns: i64, end: StallEnd) {
        self.total += 1;
        let gap_ns = end_ns - start_ns;
        self.top.offer_with(gap_ns as f64, || Stall {
            zoom_ns: start_ns,
            venue,
            symbol: symbol.to_string(),
            start_ns,
            end_ns,
            gap_ns,
            end,
        });
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct PairAcc {
    windows: u64,
    net_positive_windows: u64,
    total_crossed_ns: i64,
    max_gross_bps: f64,
    max_net_bps: f64,
}

struct ArbSink {
    total: u64,
    net_positive: u64,
    top: TopK<ArbWindow>,
    pairs: HashMap<(SymbolKey, VenueId, VenueId), PairAcc>,
}

impl ArbSink {
    #[allow(clippy::too_many_arguments)]
    fn record(
        &mut self,
        symbol: SymbolKey,
        symbol_name: &str,
        sell_venue: VenueId,
        buy_venue: VenueId,
        open: OpenArb,
        close_ns: i64,
        close_reason: ArbCloseReason,
    ) {
        let peak = open.peak;
        let peak_gross_bps = bps(peak.edge_e8(), peak.ask_px_e8);
        let taker_fees_bps =
            sell_venue.default_retail_fees().taker_bps + buy_venue.default_retail_fees().taker_bps;
        let peak_net_bps = peak_gross_bps - taker_fees_bps;
        let duration_ns = close_ns - open.open_ns;
        let net_positive = peak_net_bps > 0.0;

        self.total += 1;
        if net_positive {
            self.net_positive += 1;
        }
        let pair = self
            .pairs
            .entry((symbol, sell_venue, buy_venue))
            .or_insert(PairAcc {
                max_gross_bps: f64::NEG_INFINITY,
                max_net_bps: f64::NEG_INFINITY,
                ..PairAcc::default()
            });
        pair.windows += 1;
        pair.net_positive_windows += u64::from(net_positive);
        pair.total_crossed_ns += duration_ns;
        pair.max_gross_bps = pair.max_gross_bps.max(peak_gross_bps);
        pair.max_net_bps = pair.max_net_bps.max(peak_net_bps);

        self.top.offer_with(peak_net_bps, || {
            let size_at_peak_e8 = (peak.bid_qty_e8 > 0 && peak.ask_qty_e8 > 0)
                .then(|| peak.bid_qty_e8.min(peak.ask_qty_e8));
            ArbWindow {
                zoom_ns: open.open_ns,
                symbol: symbol_name.to_string(),
                sell_venue,
                buy_venue,
                open_ns: open.open_ns,
                close_ns,
                duration_ns,
                close_reason,
                peak_ns: peak.ts_ns,
                peak_bid_px_e8: peak.bid_px_e8,
                peak_ask_px_e8: peak.ask_px_e8,
                peak_edge_e8: peak.edge_e8(),
                peak_gross_bps,
                taker_fees_bps,
                peak_net_bps,
                size_at_peak_e8,
                notional_at_peak_e8: size_at_peak_e8
                    .map(|size| size as i128 * peak.ask_px_e8 as i128 / SCALE as i128),
            }
        });
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct VenueMoveAcc {
    led: u64,
    followed: u64,
    missed: u64,
    follow_lag_sum_ns: i128,
}

struct MoveSink {
    total: u64,
    top: TopK<MoveEpisode>,
    venues: [VenueMoveAcc; VENUES],
}

impl MoveSink {
    fn record(
        &mut self,
        symbol: &str,
        direction: MoveDirection,
        ep: OpenEpisode,
        follow_window_truncated: bool,
    ) {
        self.total += 1;
        let leader = ep.arrivals[0];
        self.venues[venue_idx(leader.venue)].led += 1;
        for follower in &ep.arrivals[1..] {
            let acc = &mut self.venues[venue_idx(follower.venue)];
            acc.followed += 1;
            acc.follow_lag_sum_ns += follower.lag_ns as i128;
        }
        let non_followers: Vec<VenueId> = if follow_window_truncated {
            Vec::new()
        } else {
            (0..VENUES)
                .filter(|&v| {
                    ep.live_at_open[v] && !ep.arrivals.iter().any(|a| venue_idx(a.venue) == v)
                })
                .map(venue_at)
                .collect()
        };
        for &venue in &non_followers {
            self.venues[venue_idx(venue)].missed += 1;
        }
        self.top.offer_with(leader.move_bps, || MoveEpisode {
            zoom_ns: ep.t0_ns,
            symbol: symbol.to_string(),
            direction,
            leader: leader.venue,
            t0_ns: ep.t0_ns,
            leader_move_bps: leader.move_bps,
            arrivals: ep.arrivals,
            non_followers,
            follow_window_truncated,
        });
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct Counters {
    first_ns: Option<i64>,
    status_events: u64,
    feed_resets: u64,
    missing_parse_ts: u64,
    missing_dedup_ts: u64,
    missing_exchange_ts: u64,
    invalid_quotes: u64,
    unseeded_book_deltas: u64,
    move_window_overflows: u64,
    late_events: u64,
    reorder_overflows: u64,
}

/// An event held in the reorder buffer until no earlier-stamped event can still arrive.
struct Pending {
    wire_ns: i64,
    /// Recording order; equal wire stamps keep the order they were written in.
    arrival: u64,
    symbol: SymbolKey,
    position: WindowPosition,
    event: NormalizedEvent,
}

impl Pending {
    fn key(&self) -> (i64, u64) {
        (self.wire_ns, self.arrival)
    }
}

impl Ord for Pending {
    fn cmp(&self, other: &Self) -> Ordering {
        self.key().cmp(&other.key())
    }
}

impl PartialOrd for Pending {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Pending {
    fn eq(&self, other: &Self) -> bool {
        self.key() == other.key()
    }
}

impl Eq for Pending {}

// ---------------------------------------------------------------------------------------------
// Scanner
// ---------------------------------------------------------------------------------------------

/// Streams events once and ranks the moments worth zooming into.
///
/// Events before the time window only seed book, quote and move-baseline state; events after it
/// are ignored. Events are released from a bounded reorder buffer in wire order once
/// `reorder_window_ms` of later wire time has been seen (or at [`AnomalyScanner::finish`]), so
/// the scan clock never moves backwards and every quote is the venue's newest.
pub struct AnomalyScanner {
    cfg: ScanConfig,
    stall_ns: i64,
    moves_params: MoveParams,
    follow_ns: i64,
    stale_ns: i64,
    reorder_ns: i64,
    pending: BinaryHeap<Reverse<Pending>>,
    next_arrival: u64,
    max_wire_ns: i64,
    /// Wire time of the last event released to the state machines.
    released_ns: Option<i64>,
    /// Wire time of the last in-window event (the scan clock).
    clock_ns: Option<i64>,
    counters: Counters,
    books: BookTracker,
    symbols: Vec<SymbolState>,
    wire_to_parse: TopK<LatencySpike>,
    parse_to_dedup: TopK<LatencySpike>,
    clock_skew: TopK<LatencySpike>,
    stalls: StallSink,
    arbs: ArbSink,
    moves: MoveSink,
}

impl AnomalyScanner {
    pub fn new(cfg: ScanConfig) -> Result<Self, MicroscopeError> {
        cfg.validate()?;
        let ns = |ms| ms_to_ns(ms).expect("validated");
        Ok(Self {
            cfg,
            stall_ns: ns(cfg.stall_ms),
            moves_params: MoveParams {
                window_ns: ns(cfg.move_window_ms),
                bps: cfg.move_bps,
            },
            follow_ns: ns(cfg.follow_window_ms),
            stale_ns: ns(cfg.max_stale_ms),
            reorder_ns: ns(cfg.reorder_window_ms),
            pending: BinaryHeap::new(),
            next_arrival: 0,
            max_wire_ns: i64::MIN,
            released_ns: None,
            clock_ns: None,
            counters: Counters::default(),
            books: BookTracker::default(),
            symbols: Vec::new(),
            wire_to_parse: TopK::new(cfg.top_k),
            parse_to_dedup: TopK::new(cfg.top_k),
            clock_skew: TopK::new(cfg.top_k),
            stalls: StallSink {
                total: 0,
                top: TopK::new(cfg.top_k),
            },
            arbs: ArbSink {
                total: 0,
                net_positive: 0,
                top: TopK::new(cfg.top_k),
                pairs: HashMap::new(),
            },
            moves: MoveSink {
                total: 0,
                top: TopK::new(cfg.top_k),
                venues: [VenueMoveAcc::default(); VENUES],
            },
        })
    }

    /// Buffers one streamed event and scans every buffered event that can no longer be
    /// overtaken by a later write.
    pub fn on_event(&mut self, ev: &ScopedEvent<'_>) {
        if ev.position() == WindowPosition::After {
            return;
        }
        let wire_ns = ev.wire_ns();
        if self.released_ns.is_some_and(|released| wire_ns < released) {
            // Older than an event already scanned: applying it now would rewind quotes, books
            // and the scan clock, so it is dropped and counted instead.
            self.counters.late_events += 1;
            return;
        }
        if !ev.is_venue_wide() {
            let idx = ev.symbol().index();
            if self.symbols.len() <= idx {
                self.symbols.resize_with(idx + 1, SymbolState::default);
            }
            if self.symbols[idx].name.is_empty() {
                self.symbols[idx].name = ev.symbol_name().to_string();
            }
        }
        self.pending.push(Reverse(Pending {
            wire_ns,
            arrival: self.next_arrival,
            symbol: ev.symbol(),
            position: ev.position(),
            event: ev.event().clone(),
        }));
        self.next_arrival += 1;
        self.max_wire_ns = self.max_wire_ns.max(wire_ns);

        let horizon = self.max_wire_ns.saturating_sub(self.reorder_ns);
        while let Some(head_ns) = self.pending.peek().map(|Reverse(p)| p.wire_ns) {
            if head_ns > horizon {
                if self.pending.len() <= REORDER_CAP {
                    break;
                }
                self.counters.reorder_overflows += 1;
            }
            let Some(Reverse(next)) = self.pending.pop() else {
                break;
            };
            self.process(next);
        }
    }

    /// Runs one event through the state machines; called in non-decreasing wire order.
    fn process(&mut self, p: Pending) {
        let Pending {
            wire_ns: ts,
            symbol: key,
            position,
            event: e,
            ..
        } = p;
        self.released_ns = Some(ts);
        let update = self.books.apply(key, &e);
        let venue = venue_idx(e.venue);
        let inside = position == WindowPosition::Inside;
        if inside {
            self.clock_ns = Some(ts);
            self.counters.first_ns.get_or_insert(ts);
        } else {
            // Release is in wire order, so warm-up ends before the first in-window event and a
            // pre-window event written later is dropped as late instead of reaching window state.
            debug_assert!(
                self.clock_ns.is_none(),
                "pre-window event released after the window opened"
            );
        }

        if let MarketEvent::FeedStatus { status, .. } = e.payload {
            if inside {
                self.counters.status_events += 1;
            }
            if let Some(reset) = book_reset(status) {
                if inside {
                    self.counters.feed_resets += 1;
                }
                self.reset_quotes(reset, venue, key, ts, inside);
            }
            return;
        }

        if !inside {
            // Warm-up: the window inherits the quotes and move baselines it opens with.
            if let QuoteUpdate::Set(top) = update.quote {
                let st = &mut self.symbols[key.index()];
                match top.filter(TopOfBook::is_valid) {
                    Some(top) => {
                        // A move before the window is not an episode; only the baseline counts.
                        let _ = st.store_quote(
                            venue,
                            top,
                            ts,
                            self.stale_ns,
                            self.moves_params,
                            &mut self.counters.move_window_overflows,
                        );
                    }
                    None => st.drop_quote(venue),
                }
            }
            return;
        }

        // One frame's deltas share its timings; only the batch-closing one is a latency sample.
        if !matches!(
            e.payload,
            MarketEvent::BookDelta {
                is_last_in_batch: false,
                ..
            }
        ) {
            self.record_latency(key, &e);
        }
        // Reference streams (mark/funding, open interest, volatility index, liquidation reports)
        // can keep flowing while the book and trade streams are stuck.
        if !matches!(
            e.payload,
            MarketEvent::MarkFunding { .. }
                | MarketEvent::OpenInterest { .. }
                | MarketEvent::VolatilityIndex { .. }
                | MarketEvent::Liquidation { .. }
        ) {
            self.record_arrival(key, e.venue, ts);
        }
        match update.quote {
            QuoteUpdate::Unchanged => {}
            QuoteUpdate::UnseededDelta => self.counters.unseeded_book_deltas += 1,
            QuoteUpdate::Set(top) => self.on_quote(key, venue, top, ts),
        }
    }

    fn record_latency(&mut self, key: SymbolKey, e: &NormalizedEvent) {
        let t = &e.timings;
        let symbol = &self.symbols[key.index()].name;
        let spike = |value_ns: i64| LatencySpike {
            zoom_ns: t.wire_recv_wall_ns,
            value_ns,
            venue: e.venue,
            symbol: symbol.clone(),
            conn_id: t.winner_conn_id,
            kind: EventKind::of(&e.payload),
            seq: e.seq,
        };
        match wire_to_parse_ns(t) {
            Some(ns) => self
                .wire_to_parse
                .offer_with(ns as f64, || spike(i64::try_from(ns).unwrap_or(i64::MAX))),
            None => self.counters.missing_parse_ts += 1,
        }
        match parse_to_dedup_ns(t) {
            Some(ns) => self
                .parse_to_dedup
                .offer_with(ns as f64, || spike(i64::try_from(ns).unwrap_or(i64::MAX))),
            None => self.counters.missing_dedup_ts += 1,
        }
        match t.wire_vs_exchange_ns() {
            Some(skew) => self
                .clock_skew
                .offer_with(skew.unsigned_abs() as f64, || spike(skew)),
            None => self.counters.missing_exchange_ts += 1,
        }
    }

    /// Book and trade arrivals on one (venue, symbol) stream; `ts` never goes backwards.
    fn record_arrival(&mut self, key: SymbolKey, venue: VenueId, ts: i64) {
        let st = &mut self.symbols[key.index()];
        let slot = &mut st.streams[venue_idx(venue)];
        let Some(clock) = slot else {
            *slot = Some(StreamClock {
                last_ns: ts,
                events: 1,
                stalls: 0,
                max_gap_ns: 0,
            });
            return;
        };
        clock.events += 1;
        let gap = ts - clock.last_ns;
        clock.max_gap_ns = clock.max_gap_ns.max(gap);
        if gap >= self.stall_ns {
            clock.stalls += 1;
            self.stalls
                .record(&st.name, venue, clock.last_ns, ts, StallEnd::Resumed);
        }
        clock.last_ns = ts;
    }

    fn on_quote(&mut self, key: SymbolKey, venue: usize, top: Option<TopOfBook>, now: i64) {
        let st = &mut self.symbols[key.index()];
        st.expire_arbs(key, now, self.stale_ns, &mut self.arbs);
        st.expire_episodes(now, self.follow_ns, &mut self.moves);

        let Some(top) = top.filter(TopOfBook::is_valid) else {
            self.counters.invalid_quotes += 1;
            st.close_arbs_involving(
                key,
                venue,
                now,
                ArbCloseReason::QuoteInvalid,
                &mut self.arbs,
            );
            st.drop_quote(venue);
            return;
        };

        let trigger = st.store_quote(
            venue,
            top,
            now,
            self.stale_ns,
            self.moves_params,
            &mut self.counters.move_window_overflows,
        );
        st.evaluate_arbs(key, venue, now, self.stale_ns, &mut self.arbs);
        if let Some(trigger) = trigger {
            st.on_move_trigger(venue, trigger, now, self.stale_ns);
        }
    }

    /// A sequence gap on `(symbol, venue)` or a resync of `venue`: the affected books are
    /// already discarded by the [`BookTracker`]; their quotes go too, closing every window they
    /// backed.
    fn reset_quotes(
        &mut self,
        reset: BookReset,
        venue: usize,
        symbol: SymbolKey,
        now: i64,
        inside: bool,
    ) {
        for (idx, st) in self.symbols.iter_mut().enumerate() {
            let key = SymbolKey(idx as u32);
            if reset == BookReset::Symbol && key != symbol {
                continue;
            }
            if inside {
                st.expire_arbs(key, now, self.stale_ns, &mut self.arbs);
                st.close_arbs_involving(key, venue, now, ArbCloseReason::FeedReset, &mut self.arbs);
            }
            st.drop_quote(venue);
        }
    }

    /// Closes everything still open at the last event and assembles the ranked report.
    pub fn finish(mut self, stream: StreamStats) -> AnomalyReport {
        while let Some(Reverse(next)) = self.pending.pop() {
            self.process(next);
        }
        if let Some(end) = self.clock_ns {
            for (idx, st) in self.symbols.iter_mut().enumerate() {
                let key = SymbolKey(idx as u32);
                for pair in 0..VENUES * VENUES {
                    if st.open_arbs[pair].is_some() {
                        let expiry = st.arb_expiry(pair, self.stale_ns);
                        let (close_ns, reason) = if expiry < end {
                            (expiry, ArbCloseReason::QuoteStale)
                        } else {
                            (end, ArbCloseReason::EndOfData)
                        };
                        st.close_arb(key, pair, close_ns, reason, &mut self.arbs);
                    }
                }
                for direction in MoveDirection::ALL {
                    if let Some(ep) = st.episodes[direction.index()].take() {
                        let truncated = ep.t0_ns.saturating_add(self.follow_ns) > end;
                        self.moves.record(&st.name, direction, ep, truncated);
                    }
                }
                for (venue, slot) in st.streams.iter_mut().enumerate() {
                    if let Some(clock) = slot {
                        let gap = end - clock.last_ns;
                        if gap >= self.stall_ns {
                            clock.stalls += 1;
                            clock.max_gap_ns = clock.max_gap_ns.max(gap);
                            self.stalls.record(
                                &st.name,
                                venue_at(venue),
                                clock.last_ns,
                                end,
                                StallEnd::EndOfData,
                            );
                        }
                    }
                }
            }
        }

        let mut streams: Vec<StreamStalls> = Vec::new();
        for st in &self.symbols {
            for (venue, slot) in st.streams.iter().enumerate() {
                if let Some(clock) = slot
                    && clock.stalls > 0
                {
                    streams.push(StreamStalls {
                        venue: venue_at(venue),
                        symbol: st.name.clone(),
                        events: clock.events,
                        stalls: clock.stalls,
                        max_gap_ns: clock.max_gap_ns,
                    });
                }
            }
        }
        streams.sort_by(|a, b| {
            b.stalls
                .cmp(&a.stalls)
                .then(b.max_gap_ns.cmp(&a.max_gap_ns))
        });

        let mut pairs: Vec<ArbPairSummary> = self
            .arbs
            .pairs
            .iter()
            .map(|(&(symbol, sell_venue, buy_venue), acc)| ArbPairSummary {
                symbol: self.symbols[symbol.index()].name.clone(),
                sell_venue,
                buy_venue,
                windows: acc.windows,
                net_positive_windows: acc.net_positive_windows,
                total_crossed_ns: acc.total_crossed_ns,
                max_gross_bps: acc.max_gross_bps,
                max_net_bps: acc.max_net_bps,
            })
            .collect();
        pairs.sort_by(|a, b| {
            b.total_crossed_ns
                .cmp(&a.total_crossed_ns)
                .then(b.windows.cmp(&a.windows))
                .then_with(|| {
                    (&a.symbol, a.sell_venue, a.buy_venue).cmp(&(
                        &b.symbol,
                        b.sell_venue,
                        b.buy_venue,
                    ))
                })
        });

        let mut venues: Vec<VenueMoveStats> = self
            .moves
            .venues
            .iter()
            .enumerate()
            .filter(|(_, acc)| acc.led + acc.followed + acc.missed > 0)
            .map(|(idx, acc)| VenueMoveStats {
                venue: venue_at(idx),
                led: acc.led,
                followed: acc.followed,
                missed: acc.missed,
                mean_follow_lag_ns: (acc.followed > 0)
                    .then(|| acc.follow_lag_sum_ns as f64 / acc.followed as f64),
            })
            .collect();
        venues.sort_by(|a, b| b.led.cmp(&a.led).then(b.followed.cmp(&a.followed)));

        AnomalyReport {
            config: self.cfg,
            stats: ScanStats {
                stream,
                first_ns: self.counters.first_ns,
                last_ns: self.clock_ns,
                status_events: self.counters.status_events,
                feed_resets: self.counters.feed_resets,
                missing_parse_ts: self.counters.missing_parse_ts,
                missing_dedup_ts: self.counters.missing_dedup_ts,
                missing_exchange_ts: self.counters.missing_exchange_ts,
                invalid_quotes: self.counters.invalid_quotes,
                unseeded_book_deltas: self.counters.unseeded_book_deltas,
                move_window_overflows: self.counters.move_window_overflows,
                late_events: self.counters.late_events,
                reorder_overflows: self.counters.reorder_overflows,
            },
            latency: LatencyOutliers {
                wire_to_parse: self.wire_to_parse.into_ranked(),
                parse_to_dedup: self.parse_to_dedup.into_ranked(),
                clock_skew: self.clock_skew.into_ranked(),
            },
            stalls: StallReport {
                total: self.stalls.total,
                top: self.stalls.top.into_ranked(),
                streams,
            },
            crossed_books: CrossedBookReport {
                total_windows: self.arbs.total,
                net_positive_windows: self.arbs.net_positive,
                top: self.arbs.top.into_ranked(),
                pairs,
            },
            moves: MoveReport {
                total_episodes: self.moves.total,
                top: self.moves.top.into_ranked(),
                venues,
            },
        }
    }
}

/// Scans `recording` once with `cfg` and returns the ranked anomaly report.
pub fn scan_anomalies(
    recording: &Recording,
    filter: &EventFilter,
    cfg: ScanConfig,
) -> Result<AnomalyReport, MicroscopeError> {
    let mut scanner = AnomalyScanner::new(cfg)?;
    let stream = recording.stream(filter, |ev| {
        scanner.on_event(ev);
        ControlFlow::Continue(())
    })?;
    Ok(scanner.finish(stream))
}
