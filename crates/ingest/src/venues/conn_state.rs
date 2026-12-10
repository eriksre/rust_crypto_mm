//! Per-connection, per-symbol parser state with no lock shared between racing sockets.

use mm_core::SymbolId;
use parking_lot::Mutex;

use crate::dedup::MAX_CONNS;

/// Flat `conn_id x SymbolId` table of parser state that a venue carries between frames (a
/// depth-1 top of book, a ticker merged from snapshot + deltas).
///
/// Each racing socket is an independent replica of the feed, so its state is kept apart: sharing
/// it would let a lagging socket's older update overwrite a newer one. Every connection owns one
/// slot, and a slot is only locked by its own connection task (frames, disconnect, subscribe
/// ack), so racing sockets never contend; the lock is a single uncontended CAS. Within a slot the
/// state is a vector indexed by `SymbolId` (dense registry ids), so a lookup is an index, not a
/// hash. Memory is bounded by `MAX_CONNS x registry size`.
pub(crate) struct ConnSymbolTable<T> {
    conns: [Mutex<Vec<T>>; MAX_CONNS],
}

impl<T: Default + Clone> Default for ConnSymbolTable<T> {
    fn default() -> Self {
        Self {
            conns: std::array::from_fn(|_| Mutex::new(Vec::new())),
        }
    }
}

impl<T: Default + Clone> ConnSymbolTable<T> {
    /// Runs `f` on the state of `symbol` on connection `conn_id`, creating it as `T::default()`.
    /// `None` when `conn_id` is outside the racer's `0..MAX_CONNS` (callers report it).
    #[inline]
    pub(crate) fn with<R>(
        &self,
        conn_id: u8,
        symbol: SymbolId,
        f: impl FnOnce(&mut T) -> R,
    ) -> Option<R> {
        let slot = self.conns.get(conn_id as usize)?;
        let mut states = slot.lock();
        let idx = symbol.as_u16() as usize;
        if idx >= states.len() {
            states.resize(idx + 1, T::default());
        }
        Some(f(&mut states[idx]))
    }

    /// Drops everything connection `conn_id` carries: its next session starts from snapshots.
    pub(crate) fn forget_conn(&self, conn_id: u8) {
        if let Some(slot) = self.conns.get(conn_id as usize) {
            slot.lock().clear();
        }
    }
}

#[cold]
pub(crate) fn conn_out_of_range(venue: &str, conn_id: u8) -> String {
    format!(
        "{venue} frame on conn_id {conn_id} outside 0..{MAX_CONNS}; per-connection state unavailable"
    )
}
