//! Window tape: every event in a time window, one row each, with exact timings and values.

use std::ops::ControlFlow;

use mm_core::{FeedStatusKind, LiquidationPriceKind, MarketEvent, Side, VenueId};
use serde::{Deserialize, Serialize};

use super::{
    BookTracker, BookUpdate, EventFilter, EventKind, MicroscopeError, Recording, ScopedEvent,
    StreamStats, TimeWindow, TopOfBook, WindowPosition, bps, parse_to_dedup_ns, venue_name,
    wire_to_parse_ns,
};

/// Largest accepted `limit`, so a tape's rows always fit comfortably in memory.
pub const MAX_TAPE_LIMIT: usize = 1_000_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WindowQuery {
    pub filter: EventFilter,
    /// Maximum rows returned; reading stops at the first matching row past it.
    pub limit: usize,
}

/// Top of book with derived mid and spread. Prices and sizes are exact `1e-8` fixed point;
/// `spread_bps` is a display value.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct BookView {
    pub bid_px_e8: i64,
    pub bid_qty_e8: i64,
    pub ask_px_e8: i64,
    pub ask_qty_e8: i64,
    pub mid_e8: i64,
    /// `ask - bid`; negative when the book is crossed.
    pub spread_e8: i64,
    /// `None` unless both sides have a positive price (a one-sided quote has no spread).
    pub spread_bps: Option<f64>,
}

impl From<TopOfBook> for BookView {
    fn from(top: TopOfBook) -> Self {
        let mid_e8 = top.mid_e8();
        let spread_e8 = top.ask_px_e8.saturating_sub(top.bid_px_e8);
        Self {
            bid_px_e8: top.bid_px_e8,
            bid_qty_e8: top.bid_qty_e8,
            ask_px_e8: top.ask_px_e8,
            ask_qty_e8: top.ask_qty_e8,
            mid_e8,
            spread_e8,
            spread_bps: (top.bid_px_e8 > 0 && top.ask_px_e8 > 0).then(|| bps(spread_e8, mid_e8)),
        }
    }
}

/// Aggressor side of a trade print.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TradeSide {
    Buy,
    Sell,
}

impl From<Side> for TradeSide {
    fn from(aggressor: Side) -> Self {
        match aggressor {
            Side::Bid => Self::Buy,
            Side::Ask => Self::Sell,
        }
    }
}

/// Event-specific part of a tape row, tagged by `kind` in JSON.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum TapePayload {
    Bbo {
        book: BookView,
    },
    L2Snapshot {
        bid_levels: usize,
        ask_levels: usize,
        /// Reconstructed top of book after the snapshot (`None` when a side is empty).
        book: Option<BookView>,
    },
    L2Delta {
        side: Side,
        px_e8: i64,
        qty_e8: i64,
        last_in_batch: bool,
        /// Reconstructed top of book after the delta (mid-batch when `last_in_batch` is false);
        /// `None` until a snapshot has seeded the book (or after a sequence gap reset it).
        book: Option<BookView>,
    },
    Trade {
        aggressor: TradeSide,
        px_e8: i64,
        qty_e8: i64,
        trade_id: u64,
    },
    Funding {
        mark_px_e8: i64,
        index_px_e8: i64,
        funding_rate_e8: i64,
        next_funding_ts_ns: i64,
    },
    Status {
        status_conn_id: u8,
        status: FeedStatusKind,
    },
    Liquidation {
        /// Side of the forced order (`sell` closes a long).
        side: TradeSide,
        px_e8: i64,
        price_kind: LiquidationPriceKind,
        qty_e8: i64,
        trade_id: Option<u64>,
    },
    OpenInterest {
        open_interest_e8: i64,
    },
    VolatilityIndex {
        value_e8: i64,
    },
}

/// One event on the tape. All timestamps and durations are exact integer nanoseconds;
/// `None` means the recording did not carry that stamp.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TapeRow {
    pub wire_recv_ns: i64,
    /// Wire time since the previous row on this tape (negative if written out of wire order).
    pub delta_prev_ns: Option<i64>,
    pub exch_ts_ns: Option<i64>,
    /// `wire_recv_ns - exch_ts_ns`: transit plus exchange/host clock offset.
    pub skew_ns: Option<i64>,
    /// Socket read -> parsed (monotonic).
    pub parse_ns: Option<u64>,
    /// Parsed -> deduplicated (monotonic).
    pub dedup_ns: Option<u64>,
    /// Winning racer connection.
    pub conn_id: u8,
    #[serde(with = "venue_name")]
    pub venue: VenueId,
    pub symbol: String,
    pub seq: u64,
    #[serde(flatten)]
    pub payload: TapePayload,
}

impl TapeRow {
    pub fn kind(&self) -> EventKind {
        match self.payload {
            TapePayload::Bbo { .. } => EventKind::Bbo,
            TapePayload::L2Snapshot { .. } => EventKind::L2Snapshot,
            TapePayload::L2Delta { .. } => EventKind::L2Delta,
            TapePayload::Trade { .. } => EventKind::Trade,
            TapePayload::Funding { .. } => EventKind::Funding,
            TapePayload::Status { .. } => EventKind::Status,
            TapePayload::Liquidation { .. } => EventKind::Liquidation,
            TapePayload::OpenInterest { .. } => EventKind::OpenInterest,
            TapePayload::VolatilityIndex { .. } => EventKind::VolatilityIndex,
        }
    }

    fn build(ev: &ScopedEvent<'_>, update: BookUpdate, delta_prev_ns: Option<i64>) -> Self {
        let e = ev.event();
        let t = &e.timings;
        let l2_book = || update.stream_top.map(BookView::from);
        let payload = match &e.payload {
            MarketEvent::Bbo {
                bid_px,
                bid_qty,
                ask_px,
                ask_qty,
            } => TapePayload::Bbo {
                book: BookView::from(TopOfBook {
                    bid_px_e8: *bid_px,
                    bid_qty_e8: *bid_qty,
                    ask_px_e8: *ask_px,
                    ask_qty_e8: *ask_qty,
                }),
            },
            MarketEvent::BookSnapshot { bids, asks } => TapePayload::L2Snapshot {
                bid_levels: bids.len(),
                ask_levels: asks.len(),
                book: l2_book(),
            },
            MarketEvent::BookDelta {
                side,
                price,
                qty,
                is_last_in_batch,
            } => TapePayload::L2Delta {
                side: *side,
                px_e8: *price,
                qty_e8: *qty,
                last_in_batch: *is_last_in_batch,
                book: l2_book(),
            },
            MarketEvent::Trade {
                price,
                qty,
                aggressor_side,
                trade_id,
            } => TapePayload::Trade {
                aggressor: TradeSide::from(*aggressor_side),
                px_e8: *price,
                qty_e8: *qty,
                trade_id: *trade_id,
            },
            MarketEvent::MarkFunding {
                mark_px,
                index_px,
                funding_rate_e8,
                next_funding_ts_ns,
            } => TapePayload::Funding {
                mark_px_e8: *mark_px,
                index_px_e8: *index_px,
                funding_rate_e8: *funding_rate_e8,
                next_funding_ts_ns: *next_funding_ts_ns,
            },
            MarketEvent::FeedStatus { conn_id, status } => TapePayload::Status {
                status_conn_id: *conn_id,
                status: *status,
            },
            MarketEvent::Liquidation {
                side,
                price,
                price_kind,
                qty,
                trade_id,
            } => TapePayload::Liquidation {
                side: TradeSide::from(*side),
                px_e8: *price,
                price_kind: *price_kind,
                qty_e8: *qty,
                trade_id: *trade_id,
            },
            MarketEvent::OpenInterest { open_interest } => TapePayload::OpenInterest {
                open_interest_e8: *open_interest,
            },
            MarketEvent::VolatilityIndex { value } => TapePayload::VolatilityIndex {
                value_e8: *value,
            },
        };
        Self {
            wire_recv_ns: ev.wire_ns(),
            delta_prev_ns,
            exch_ts_ns: (t.exchange_ts_ns > 0).then_some(t.exchange_ts_ns),
            skew_ns: t.wire_vs_exchange_ns(),
            parse_ns: wire_to_parse_ns(t),
            dedup_ns: parse_to_dedup_ns(t),
            conn_id: t.winner_conn_id,
            venue: e.venue,
            symbol: ev.symbol_name().to_string(),
            seq: e.seq,
            payload,
        }
    }
}

/// Rows for one window query plus read-side accounting.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WindowTape {
    pub window: TimeWindow,
    pub limit: usize,
    pub rows: Vec<TapeRow>,
    /// True when more rows matched than `limit`; narrow the window to see the rest.
    pub truncated: bool,
    pub stream: StreamStats,
}

/// Extracts the event tape for `query` in a single streaming pass.
///
/// L2 books are rebuilt from the start of the recording (for the filtered symbol and venues),
/// so L2 rows inside the window show the correct reconstructed top of book.
pub fn extract_window(
    recording: &Recording,
    query: &WindowQuery,
) -> Result<WindowTape, MicroscopeError> {
    if query.limit == 0 || query.limit > MAX_TAPE_LIMIT {
        return Err(MicroscopeError::InvalidConfig(format!(
            "tape limit must be in 1..={MAX_TAPE_LIMIT}, got {}",
            query.limit
        )));
    }

    let mut books = BookTracker::default();
    let mut rows: Vec<TapeRow> = Vec::with_capacity(query.limit.min(4_096));
    let mut truncated = false;

    let stream = recording.stream(&query.filter, |ev| {
        let update = books.apply(ev.symbol(), ev.event());
        if ev.position() != WindowPosition::Inside {
            return ControlFlow::Continue(());
        }
        if rows.len() == query.limit {
            truncated = true;
            return ControlFlow::Break(());
        }
        let delta_prev_ns = rows.last().map(|prev| ev.wire_ns() - prev.wire_recv_ns);
        rows.push(TapeRow::build(ev, update, delta_prev_ns));
        ControlFlow::Continue(())
    })?;

    Ok(WindowTape {
        window: query.filter.window,
        limit: query.limit,
        rows,
        truncated,
        stream,
    })
}
