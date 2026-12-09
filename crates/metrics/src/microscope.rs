//! Event-level microstructure microscope for `.mmtick.zst` recordings.
//!
//! Two tools share one streaming reader:
//! - [`extract_window`] prints a nanosecond-aligned tape of every event in a time window
//!   (stage latencies, clock skew, connection, exact `1e-8` book/trade values).
//! - [`AnomalyScanner`] / [`scan_anomalies`] make one bounded-memory pass and rank the
//!   moments worth zooming into: latency spikes, feed stalls, cross-venue crossed books,
//!   and sharp price moves with the order in which venues followed.
//!
//! Every ranked anomaly carries a `zoom_ns` wire timestamp that can be passed straight back
//! as `--around-ns`, so humans and agent loops can go from "where" to "what happened".
//!
//! Time base: all timeline values are `wire_recv_wall_ns` (calibrated UTC nanoseconds stamped
//! at socket read). Stage latencies come from the monotonic stamps in [`EventTimings`].
//!
//! Memory: only one segment is open at a time; per-(venue, symbol) state and ranked lists
//! have fixed capacity. Recordings are never loaded whole.

mod scanner;
mod tape;

use std::collections::HashMap;
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};

use mm_core::{EventTimings, L2Book, MarketEvent, NormalizedEvent, VenueId};
use mm_recorder::{RecorderError, SegmentDirReader, TickReader};
use serde::{Deserialize, Serialize};
use thiserror::Error;

pub use scanner::{
    AnomalyReport, AnomalyScanner, ArbCloseReason, ArbPairSummary, ArbWindow, CrossedBookReport,
    LatencyOutliers, LatencySpike, MoveArrival, MoveDirection, MoveEpisode, MoveReport, ScanConfig,
    ScanStats, Stall, StallEnd, StallReport, StreamStalls, VenueMoveStats, scan_anomalies,
};
pub use tape::{
    BookView, MAX_TAPE_LIMIT, TapePayload, TapeRow, TradeSide, WindowQuery, WindowTape,
    extract_window,
};

pub const NS_PER_US: i64 = 1_000;
pub const NS_PER_MS: i64 = 1_000_000;

/// How far past `to_ns` the reader keeps going before it stops early.
///
/// Recordings are written in arrival order, which can trail wire order by the pipeline
/// latency of other venues' tasks. Reading this far past the window end catches those
/// late-written events without decoding the rest of the recording. [`StreamStats`] reports
/// both `stopped_early` and the largest backward jump seen, so a recording that reorders
/// more than this is visible rather than silently clipped.
pub const REORDER_GUARD_NS: i64 = 2_000 * NS_PER_MS;

#[derive(Debug, Error)]
pub enum MicroscopeError {
    #[error("invalid microscope configuration: {0}")]
    InvalidConfig(String),
    #[error("failed to read recording {path}: {source}")]
    Read {
        path: PathBuf,
        #[source]
        source: RecorderError,
    },
    #[error("no finalized .mmtick.zst segments found in {0}")]
    NoSegments(PathBuf),
    #[error("symbol '{symbol}' not found in any segment header (available: [{available}])")]
    UnknownSymbol { symbol: String, available: String },
    #[error(
        "event #{event_index} in {path} references symbol id {symbol_id} but the segment header lists only {header_symbols} symbols"
    )]
    SymbolIdOutOfRange {
        path: PathBuf,
        event_index: u64,
        symbol_id: u16,
        header_symbols: usize,
    },
}

/// Inclusive wire-time window in UTC epoch nanoseconds. `None` bounds are open.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimeWindow {
    pub from_ns: Option<i64>,
    pub to_ns: Option<i64>,
}

impl TimeWindow {
    /// The whole recording.
    pub const fn all() -> Self {
        Self {
            from_ns: None,
            to_ns: None,
        }
    }

    /// `[from_ns, to_ns]` (either bound optional); rejects `from_ns > to_ns`.
    pub fn between(from_ns: Option<i64>, to_ns: Option<i64>) -> Result<Self, MicroscopeError> {
        if let (Some(from), Some(to)) = (from_ns, to_ns)
            && from > to
        {
            return Err(MicroscopeError::InvalidConfig(format!(
                "window start {from} ns is after window end {to} ns"
            )));
        }
        Ok(Self { from_ns, to_ns })
    }

    /// `[center_ns - half_width_ms, center_ns + half_width_ms]`.
    pub fn around(center_ns: i64, half_width_ms: u64) -> Result<Self, MicroscopeError> {
        if half_width_ms == 0 {
            return Err(MicroscopeError::InvalidConfig(
                "window half-width must be >= 1 ms".to_string(),
            ));
        }
        let half_ns = i64::try_from(half_width_ms)
            .ok()
            .and_then(|ms| ms.checked_mul(NS_PER_MS))
            .ok_or_else(|| {
                MicroscopeError::InvalidConfig(format!(
                    "window half-width {half_width_ms} ms overflows i64 nanoseconds"
                ))
            })?;
        let (Some(from), Some(to)) = (
            center_ns.checked_sub(half_ns),
            center_ns.checked_add(half_ns),
        ) else {
            return Err(MicroscopeError::InvalidConfig(format!(
                "window {center_ns} ns +/- {half_width_ms} ms overflows i64 nanoseconds"
            )));
        };
        Ok(Self {
            from_ns: Some(from),
            to_ns: Some(to),
        })
    }
}

/// Which events a microscope pass looks at.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EventFilter {
    /// Canonical symbol (e.g. `BTC-USDT`), matched case-insensitively against each segment
    /// header. `None` keeps every symbol.
    pub symbol: Option<String>,
    /// Venues to keep. `None` keeps every venue.
    pub venues: Option<Vec<VenueId>>,
    pub window: TimeWindow,
}

impl EventFilter {
    fn venue_mask(&self) -> Result<[bool; VenueId::COUNT], MicroscopeError> {
        match &self.venues {
            None => Ok([true; VenueId::COUNT]),
            Some(list) if list.is_empty() => Err(MicroscopeError::InvalidConfig(
                "venue filter is empty; use None to keep every venue".to_string(),
            )),
            Some(list) => {
                let mut mask = [false; VenueId::COUNT];
                for v in list {
                    mask[v.as_u8() as usize] = true;
                }
                Ok(mask)
            }
        }
    }
}

/// Recording-wide symbol index. Segment headers may list symbols in different orders, so
/// each segment's [`mm_core::SymbolId`]s are remapped onto this key while streaming.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SymbolKey(u32);

impl SymbolKey {
    #[inline]
    fn index(self) -> usize {
        self.0 as usize
    }
}

/// Interned symbol names, bounded by the symbols listed in the recording's segment headers.
#[derive(Debug, Default)]
struct SymbolTable {
    names: Vec<String>,
}

impl SymbolTable {
    fn intern(&mut self, name: &str) -> SymbolKey {
        if let Some(idx) = self.names.iter().position(|n| n == name) {
            return SymbolKey(idx as u32);
        }
        self.names.push(name.to_string());
        SymbolKey((self.names.len() - 1) as u32)
    }

    fn name(&self, key: SymbolKey) -> &str {
        &self.names[key.index()]
    }
}

/// Where an event's wire timestamp falls relative to the requested [`TimeWindow`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WindowPosition {
    Before,
    Inside,
    /// Past the window end but still within [`REORDER_GUARD_NS`] of it.
    After,
}

/// One event delivered by [`Recording::stream`], already matched against the symbol and venue
/// filter. Events outside the time window are still delivered (with their [`WindowPosition`])
/// so consumers can warm up book and quote state before the window starts.
///
/// Invariant: `wire_ns() > 0` (events without a wire timestamp are counted and skipped).
pub struct ScopedEvent<'a> {
    event: &'a NormalizedEvent,
    symbol: SymbolKey,
    symbol_name: &'a str,
    position: WindowPosition,
}

impl<'a> ScopedEvent<'a> {
    #[inline]
    pub fn event(&self) -> &'a NormalizedEvent {
        self.event
    }

    #[inline]
    pub fn symbol(&self) -> SymbolKey {
        self.symbol
    }

    #[inline]
    pub fn symbol_name(&self) -> &'a str {
        self.symbol_name
    }

    #[inline]
    pub fn position(&self) -> WindowPosition {
        self.position
    }

    #[inline]
    pub fn wire_ns(&self) -> i64 {
        self.event.timings.wire_recv_wall_ns
    }
}

/// Read-side accounting for one streaming pass.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamStats {
    pub segments_read: u32,
    /// Events decoded from disk.
    pub events_read: u64,
    /// Events matching symbol, venue and time window.
    pub events_in_window: u64,
    /// Events matching symbol and venue but outside the time window (used only for warm-up).
    pub events_outside_window: u64,
    /// Events with `wire_recv_wall_ns <= 0`; they cannot be placed on the timeline.
    pub missing_wire_ts: u64,
    /// Events whose wire timestamp was older than one already read (write order != wire order).
    pub out_of_order_events: u64,
    /// Largest such backward jump in nanoseconds.
    pub max_backward_ns: i64,
    /// True when reading stopped [`REORDER_GUARD_NS`] past the window end instead of at EOF.
    pub stopped_early: bool,
    /// True when the consumer stopped the pass (e.g. the tape row limit was reached).
    pub stopped_by_consumer: bool,
}

/// An opened `.mmtick.zst` file or directory of segments, streamed one segment at a time.
#[derive(Debug, Clone)]
pub struct Recording {
    input: PathBuf,
    segments: Vec<PathBuf>,
}

impl Recording {
    /// Opens a single `.mmtick.zst` file, or a directory of segments ordered by
    /// [`SegmentDirReader`] (header creation time, then filename).
    pub fn open(input: impl AsRef<Path>) -> Result<Self, MicroscopeError> {
        let input = input.as_ref().to_path_buf();
        let segments = if input.is_dir() {
            let reader =
                SegmentDirReader::open(&input).map_err(|source| MicroscopeError::Read {
                    path: input.clone(),
                    source,
                })?;
            reader.segment_paths().to_vec()
        } else {
            vec![input.clone()]
        };
        if segments.is_empty() {
            return Err(MicroscopeError::NoSegments(input));
        }
        Ok(Self { input, segments })
    }

    pub fn input(&self) -> &Path {
        &self.input
    }

    pub fn segments(&self) -> &[PathBuf] {
        &self.segments
    }

    /// Fails with the available symbol list when `symbol` is in no segment header.
    fn ensure_symbol_present(&self, symbol: &str) -> Result<(), MicroscopeError> {
        let mut available: Vec<String> = Vec::new();
        for path in &self.segments {
            let header = TickReader::read_header(path).map_err(|source| MicroscopeError::Read {
                path: path.clone(),
                source,
            })?;
            if header
                .symbols
                .iter()
                .any(|s| s.eq_ignore_ascii_case(symbol))
            {
                return Ok(());
            }
            for s in header.symbols {
                if !available.contains(&s) {
                    available.push(s);
                }
            }
        }
        Err(MicroscopeError::UnknownSymbol {
            symbol: symbol.to_string(),
            available: available.join(", "),
        })
    }

    /// Streams every event matching the symbol and venue filter, in recording order, keeping
    /// one segment open at a time. Reading stops [`REORDER_GUARD_NS`] past the window end, or
    /// when the callback returns `ControlFlow::Break(())`.
    pub fn stream<F>(
        &self,
        filter: &EventFilter,
        mut on_event: F,
    ) -> Result<StreamStats, MicroscopeError>
    where
        F: FnMut(&ScopedEvent<'_>) -> ControlFlow<()>,
    {
        if let Some(sym) = filter.symbol.as_deref() {
            self.ensure_symbol_present(sym)?;
        }
        let venue_mask = filter.venue_mask()?;
        let stop_after_ns = filter
            .window
            .to_ns
            .map(|to| to.saturating_add(REORDER_GUARD_NS));

        let mut symbols = SymbolTable::default();
        let mut stats = StreamStats::default();
        let mut max_wire_ns = i64::MIN;

        'segments: for path in &self.segments {
            let mut reader = TickReader::open(path).map_err(|source| MicroscopeError::Read {
                path: path.clone(),
                source,
            })?;
            stats.segments_read += 1;

            // Segment-local SymbolId index -> recording-wide key (None = filtered out).
            let remap: Vec<Option<SymbolKey>> = reader
                .header()
                .symbols
                .iter()
                .map(|name| match filter.symbol.as_deref() {
                    Some(wanted) if !name.eq_ignore_ascii_case(wanted) => None,
                    _ => Some(symbols.intern(name)),
                })
                .collect();

            let mut event_index = 0u64;
            while let Some(ev) = reader
                .next_event()
                .map_err(|source| MicroscopeError::Read {
                    path: path.clone(),
                    source,
                })?
            {
                stats.events_read += 1;
                event_index += 1;

                let ts = ev.timings.wire_recv_wall_ns;
                if ts <= 0 {
                    stats.missing_wire_ts += 1;
                    continue;
                }
                if ts < max_wire_ns {
                    stats.out_of_order_events += 1;
                    stats.max_backward_ns = stats.max_backward_ns.max(max_wire_ns - ts);
                } else {
                    max_wire_ns = ts;
                }
                if stop_after_ns.is_some_and(|stop| ts > stop) {
                    stats.stopped_early = true;
                    break 'segments;
                }

                let sym_idx = ev.symbol.as_u16() as usize;
                let Some(&slot) = remap.get(sym_idx) else {
                    return Err(MicroscopeError::SymbolIdOutOfRange {
                        path: path.clone(),
                        event_index,
                        symbol_id: ev.symbol.as_u16(),
                        header_symbols: remap.len(),
                    });
                };
                let Some(key) = slot else { continue };
                if !venue_mask[ev.venue.as_u8() as usize] {
                    continue;
                }

                let position = if filter.window.from_ns.is_some_and(|from| ts < from) {
                    WindowPosition::Before
                } else if filter.window.to_ns.is_some_and(|to| ts > to) {
                    WindowPosition::After
                } else {
                    WindowPosition::Inside
                };
                if position == WindowPosition::Inside {
                    stats.events_in_window += 1;
                } else {
                    stats.events_outside_window += 1;
                }
                let scoped = ScopedEvent {
                    event: &ev,
                    symbol: key,
                    symbol_name: symbols.name(key),
                    position,
                };
                if on_event(&scoped).is_break() {
                    stats.stopped_by_consumer = true;
                    break 'segments;
                }
            }
        }
        Ok(stats)
    }
}

/// Event category shown in tapes and attached to latency spikes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventKind {
    Bbo,
    L2Snapshot,
    L2Delta,
    Trade,
    Funding,
    Status,
}

impl EventKind {
    pub const fn of(payload: &MarketEvent) -> Self {
        match payload {
            MarketEvent::Bbo { .. } => Self::Bbo,
            MarketEvent::BookSnapshot { .. } => Self::L2Snapshot,
            MarketEvent::BookDelta { .. } => Self::L2Delta,
            MarketEvent::Trade { .. } => Self::Trade,
            MarketEvent::MarkFunding { .. } => Self::Funding,
            MarketEvent::FeedStatus { .. } => Self::Status,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Bbo => "bbo",
            Self::L2Snapshot => "l2_snapshot",
            Self::L2Delta => "l2_delta",
            Self::Trade => "trade",
            Self::Funding => "funding",
            Self::Status => "status",
        }
    }
}

/// Top of book in exact `1e-8` fixed point.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopOfBook {
    pub bid_px_e8: i64,
    pub bid_qty_e8: i64,
    pub ask_px_e8: i64,
    pub ask_qty_e8: i64,
}

impl TopOfBook {
    /// Positive prices, non-negative sizes, and `bid <= ask`.
    ///
    /// Zero sizes are allowed: some venues (e.g. MEXC tickers) publish prices without sizes,
    /// which downstream reports treat as "size unknown", never as an executable size of zero.
    #[inline]
    pub fn is_valid(&self) -> bool {
        self.bid_px_e8 > 0
            && self.ask_px_e8 > 0
            && self.bid_qty_e8 >= 0
            && self.ask_qty_e8 >= 0
            && self.bid_px_e8 <= self.ask_px_e8
    }

    /// Integer mid (truncating) in `1e-8` units.
    #[inline]
    pub fn mid_e8(&self) -> i64 {
        ((self.bid_px_e8 as i128 + self.ask_px_e8 as i128) / 2) as i64
    }
}

/// What an event did to its venue's top of book.
#[derive(Debug, Clone, Copy)]
enum QuoteEffect {
    /// Trades, funding and status events do not touch the book.
    Untouched,
    /// Top of book after applying the event. `top` is `None` when a book side is empty;
    /// `settled` is false for a delta in the middle of a batch.
    Book {
        top: Option<TopOfBook>,
        settled: bool,
    },
}

/// Latest top of book per (symbol, venue), rebuilt from BBO, L2 snapshot and L2 delta events.
/// Bounded by recording symbols x [`VenueId::COUNT`] fixed-depth books.
#[derive(Default)]
struct BookTracker {
    books: HashMap<(SymbolKey, VenueId), L2Book<10>>,
}

impl BookTracker {
    fn apply(&mut self, symbol: SymbolKey, ev: &NormalizedEvent) -> QuoteEffect {
        match &ev.payload {
            MarketEvent::Bbo {
                bid_px,
                bid_qty,
                ask_px,
                ask_qty,
            } => QuoteEffect::Book {
                top: Some(TopOfBook {
                    bid_px_e8: *bid_px,
                    bid_qty_e8: *bid_qty,
                    ask_px_e8: *ask_px,
                    ask_qty_e8: *ask_qty,
                }),
                settled: true,
            },
            MarketEvent::BookSnapshot { bids, asks } => {
                let book = self.books.entry((symbol, ev.venue)).or_default();
                book.apply_snapshot(bids, asks, ev.seq);
                QuoteEffect::Book {
                    top: top_of(book),
                    settled: true,
                }
            }
            MarketEvent::BookDelta {
                side,
                price,
                qty,
                is_last_in_batch,
            } => {
                let book = self.books.entry((symbol, ev.venue)).or_default();
                book.apply_delta(*side, *price, *qty, ev.seq);
                QuoteEffect::Book {
                    top: top_of(book),
                    settled: *is_last_in_batch,
                }
            }
            MarketEvent::Trade { .. }
            | MarketEvent::MarkFunding { .. }
            | MarketEvent::FeedStatus { .. } => QuoteEffect::Untouched,
        }
    }
}

fn top_of(book: &L2Book<10>) -> Option<TopOfBook> {
    book.bbo().map(|(bid, ask)| TopOfBook {
        bid_px_e8: bid.price,
        bid_qty_e8: bid.qty,
        ask_px_e8: ask.price,
        ask_qty_e8: ask.qty,
    })
}

/// `end - start` when both monotonic stamps are present and ordered; `None` otherwise.
#[inline]
fn stage_ns(start: u64, end: u64) -> Option<u64> {
    if start == 0 || end == 0 || end < start {
        None
    } else {
        Some(end - start)
    }
}

#[inline]
fn wire_to_parse_ns(t: &EventTimings) -> Option<u64> {
    stage_ns(t.wire_recv_mono_ns, t.parsed_mono_ns)
}

#[inline]
fn parse_to_dedup_ns(t: &EventTimings) -> Option<u64> {
    stage_ns(t.parsed_mono_ns, t.deduped_mono_ns)
}

/// Exact `1e-8` edge over a reference price, in basis points (analytics/display only).
#[inline]
fn bps(delta_e8: i64, reference_e8: i64) -> f64 {
    delta_e8 as f64 / reference_e8 as f64 * 10_000.0
}

/// Serializes [`VenueId`] as its CLI name (`binance-futures`) so JSON output can be fed back
/// into `--venues`.
mod venue_name {
    use mm_core::VenueId;
    use serde::{Deserialize, Deserializer, Serializer, de::Error};

    pub fn serialize<S: Serializer>(v: &VenueId, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(v.as_str())
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<VenueId, D::Error> {
        let raw = String::deserialize(d)?;
        raw.parse().map_err(D::Error::custom)
    }
}

mod venue_names {
    use mm_core::VenueId;
    use serde::{Deserialize, Deserializer, Serializer, de::Error, ser::SerializeSeq};

    pub fn serialize<S: Serializer>(vs: &[VenueId], s: S) -> Result<S::Ok, S::Error> {
        let mut seq = s.serialize_seq(Some(vs.len()))?;
        for v in vs {
            seq.serialize_element(v.as_str())?;
        }
        seq.end()
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<VenueId>, D::Error> {
        let raw = Vec::<String>::deserialize(d)?;
        raw.iter()
            .map(|r| r.parse().map_err(D::Error::custom))
            .collect()
    }
}
