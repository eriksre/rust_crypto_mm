//! Per-book L2 state kept on the recorder's writer thread so every rotated segment can open with
//! reconstructed `BookSnapshot` checkpoints.
//!
//! Delta-only feeds (Lighter, dYdX, Kraken `book`, ...) send a full snapshot only on (re)connect.
//! Without checkpoints, every `book_delta` in a rotated segment lands on an unseeded book for any
//! reader that starts at that segment (Squad 5 measured 325,714 / 325,714 deltas discarded in
//! Tokyo segment `#35`). The tracker folds the exact event stream written to disk into the same
//! `L2Book<10>` every consumer uses (`microscope`, `ReplayEngine`/`SimExchange`, pricing), with
//! the same seeding rules as `mm zoom`, so a checkpoint reproduces precisely the book a reader of
//! all earlier segments would hold.
//!
//! Each checkpoint carries the arrival timings of the last event folded into its book, so readers
//! that re-sort by wire time place it after that update and before the book's next one. Stamping
//! it at the rotation instant instead would misplace it after the next segment's first updates
//! whenever venues' write order skews (`M-010`). Two consequences of the honest stamp:
//! - A reader scanning across segments with a reorder window (`mm zoom`) sees the checkpoint of a
//!   book that was quiet for longer than that window as a late event and drops it; harmless, the
//!   book already holds exactly that state.
//! - If two updates of the same book were written out of wire-time order exactly across a
//!   rotation, a wire-time-ordered reader applies the later-written one before the checkpoint.
//!   File-order readers (`ReplayEngine`) are unaffected.

use std::collections::HashMap;

use mm_core::{
    EventTimings, FeedStatusKind, L2Book, MarketEvent, NormalizedEvent, SymbolId, VenueId,
};

/// Depth every downstream L2 consumer reconstructs (`L2Book<10>`).
pub(crate) const CHECKPOINT_DEPTH: usize = 10;

struct TrackedBook {
    l2: L2Book<CHECKPOINT_DEPTH>,
    /// A snapshot seeded `l2` and no gap/reset invalidated it since.
    seeded: bool,
    /// The last delta folded in had `is_last_in_batch == false`: the venue's update is half
    /// applied, so the book is a transient state no consumer should be handed as a snapshot.
    in_batch: bool,
    /// Arrival timings of the last event folded into `l2` (the checkpoint is "as of" that event).
    last_timings: EventTimings,
}

/// Bounded `(venue, symbol)` -> L2 book map rebuilt from the recorded stream.
pub(crate) struct BookCheckpoints {
    books: HashMap<(VenueId, SymbolId), TrackedBook>,
    max_books: usize,
    open_batches: usize,
    /// Snapshots for new books refused because `max_books` was reached.
    untracked_snapshots: u64,
}

impl BookCheckpoints {
    /// `max_books` bounds the map (one book per venue x recorded symbol is the natural maximum).
    pub(crate) fn new(max_books: usize) -> Self {
        Self {
            books: HashMap::new(),
            max_books,
            open_batches: 0,
            untracked_snapshots: 0,
        }
    }

    /// Folds one event, in recorded order, into the tracked books.
    pub(crate) fn observe(&mut self, ev: &NormalizedEvent) {
        match &ev.payload {
            MarketEvent::BookSnapshot { bids, asks } => {
                let key = (ev.venue, ev.symbol);
                if !self.books.contains_key(&key) && self.books.len() >= self.max_books {
                    self.untracked_snapshots += 1;
                    if self.untracked_snapshots == 1 {
                        tracing::warn!(
                            venue = %ev.venue,
                            symbol_id = ev.symbol.as_u16(),
                            max_books = self.max_books,
                            "recorder checkpoint table full; this book gets no segment checkpoints"
                        );
                    }
                    return;
                }
                let book = self.books.entry(key).or_insert_with(|| TrackedBook {
                    l2: L2Book::new(),
                    seeded: false,
                    in_batch: false,
                    last_timings: ev.timings,
                });
                book.l2.apply_snapshot(bids, asks, ev.seq);
                book.seeded = true;
                book.last_timings = ev.timings;
                set_in_batch(&mut self.open_batches, book, false);
            }
            MarketEvent::BookDelta {
                side,
                price,
                qty,
                is_last_in_batch,
            } => {
                let Some(book) = self.books.get_mut(&(ev.venue, ev.symbol)) else {
                    return; // never seeded: nothing to checkpoint
                };
                if *price <= 0 {
                    // Corrupt delta: the book lost an update (same rule as `mm zoom`).
                    book.l2.clear();
                    book.seeded = false;
                    set_in_batch(&mut self.open_batches, book, false);
                    return;
                }
                if !book.seeded {
                    return;
                }
                book.l2.apply_delta(*side, *price, *qty, ev.seq);
                book.last_timings = ev.timings;
                set_in_batch(&mut self.open_batches, book, !*is_last_in_batch);
            }
            MarketEvent::FeedStatus { status, .. } => {
                // Missed messages: the venue's books stay unseeded until its next snapshot,
                // exactly as `mm zoom` treats them.
                if matches!(
                    status,
                    FeedStatusKind::SequenceGap { .. } | FeedStatusKind::Resyncing
                ) {
                    for ((venue, _), book) in &mut self.books {
                        if *venue == ev.venue {
                            book.l2.clear();
                            book.seeded = false;
                            set_in_batch(&mut self.open_batches, book, false);
                        }
                    }
                }
            }
            MarketEvent::Bbo { .. }
            | MarketEvent::Trade { .. }
            | MarketEvent::MarkFunding { .. } => {}
        }
    }

    /// True while any seeded book sits between the deltas of one venue update.
    pub(crate) fn has_open_batch(&self) -> bool {
        self.open_batches > 0
    }

    /// `(venue, symbol)` of books currently mid-batch (for diagnostics).
    pub(crate) fn open_batch_books(&self) -> Vec<(VenueId, SymbolId)> {
        let mut keys: Vec<_> = self
            .books
            .iter()
            .filter(|(_, b)| b.in_batch)
            .map(|(k, _)| *k)
            .collect();
        keys.sort_by_key(|(v, s)| (v.as_u8(), s.as_u16()));
        keys
    }

    /// One `BookSnapshot` per seeded book carrying the book's top-`CHECKPOINT_DEPTH` levels plus
    /// the `seq` and arrival timings of the last event folded into it. Ordered by wire time (then
    /// venue, symbol) so a reader that re-sorts by wire time never sees one checkpoint as late
    /// relative to another.
    pub(crate) fn checkpoint_events(&self) -> Vec<NormalizedEvent> {
        let mut out: Vec<NormalizedEvent> = self
            .books
            .iter()
            .filter(|(_, b)| b.seeded)
            .map(|(&(venue, symbol), b)| NormalizedEvent {
                venue,
                symbol,
                seq: b.l2.last_seq(),
                timings: b.last_timings,
                payload: MarketEvent::BookSnapshot {
                    bids: b.l2.bids().to_vec(),
                    asks: b.l2.asks().to_vec(),
                },
            })
            .collect();
        out.sort_by_key(|e| {
            (
                e.timings.wire_recv_wall_ns,
                e.venue.as_u8(),
                e.symbol.as_u16(),
            )
        });
        out
    }
}

fn set_in_batch(open_batches: &mut usize, book: &mut TrackedBook, in_batch: bool) {
    match (book.in_batch, in_batch) {
        (false, true) => *open_batches += 1,
        (true, false) => *open_batches -= 1,
        _ => {}
    }
    book.in_batch = in_batch;
}
