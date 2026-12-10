//! Shared helpers for derivatives reference streams (mark/index/funding, open interest,
//! liquidations) parsed by several venue adapters.

use mm_core::{MarketEvent, parse_fixed_e8};

/// Mark/index/funding state for one symbol on one connection, merged from updates that each
/// carry only some fields (a Bybit `tickers` delta lists only changed fields; OKX publishes mark,
/// index and funding on three channels).
///
/// A [`MarketEvent::MarkFunding`] is only produced once every field is known on this connection,
/// so a value from before a reconnect or from another socket is never mixed in: the state lives
/// in a [`super::conn_state::ConnSymbolTable`] and is dropped on disconnect and on subscribe acks.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct MarkFundingState {
    pub(crate) mark_px: Option<i64>,
    pub(crate) index_px: Option<i64>,
    pub(crate) funding_rate_e8: Option<i64>,
    pub(crate) next_funding_ts_ns: Option<i64>,
    /// Newest exchange timestamp of any field folded in (ns). The merged state is "as of" this
    /// instant, so events built from it never go back in time when channels interleave.
    pub(crate) as_of_ns: i64,
}

/// Fields one frame carries; `None` = not in this frame (keep the previous value).
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct MarkFundingUpdate {
    pub(crate) mark_px: Option<i64>,
    pub(crate) index_px: Option<i64>,
    pub(crate) funding_rate_e8: Option<i64>,
    pub(crate) next_funding_ts_ns: Option<i64>,
}

impl MarkFundingState {
    /// Folds `update` (stamped `ts_ns` by the venue) into the state. Returns the event to emit:
    /// `Some` when the update changed a field and every field is now known.
    pub(crate) fn apply(
        &mut self,
        update: MarkFundingUpdate,
        ts_ns: i64,
    ) -> Option<(MarketEvent, i64)> {
        let before = *self;
        if let Some(v) = update.mark_px {
            self.mark_px = Some(v);
        }
        if let Some(v) = update.index_px {
            self.index_px = Some(v);
        }
        if let Some(v) = update.funding_rate_e8 {
            self.funding_rate_e8 = Some(v);
        }
        if let Some(v) = update.next_funding_ts_ns {
            self.next_funding_ts_ns = Some(v);
        }
        self.as_of_ns = self.as_of_ns.max(ts_ns);
        let changed = (
            self.mark_px,
            self.index_px,
            self.funding_rate_e8,
            self.next_funding_ts_ns,
        ) != (
            before.mark_px,
            before.index_px,
            before.funding_rate_e8,
            before.next_funding_ts_ns,
        );
        if !changed {
            return None;
        }
        let (Some(mark_px), Some(index_px), Some(funding_rate_e8), Some(next_funding_ts_ns)) = (
            self.mark_px,
            self.index_px,
            self.funding_rate_e8,
            self.next_funding_ts_ns,
        ) else {
            return None;
        };
        Some((
            MarketEvent::MarkFunding {
                mark_px,
                index_px,
                funding_rate_e8,
                next_funding_ts_ns,
            },
            self.as_of_ns,
        ))
    }
}

/// A mark/index/oracle price: fixed-point and strictly positive.
#[inline]
pub(crate) fn positive_px(raw: &[u8]) -> Option<i64> {
    parse_fixed_e8(raw).filter(|&v| v > 0)
}

/// A size (open interest, liquidation size): fixed-point and non-negative.
#[inline]
pub(crate) fn non_negative_qty(raw: &[u8]) -> Option<i64> {
    parse_fixed_e8(raw).filter(|&v| v >= 0)
}

/// A size that must have traded: fixed-point and strictly positive.
#[inline]
pub(crate) fn positive_qty(raw: &[u8]) -> Option<i64> {
    parse_fixed_e8(raw).filter(|&v| v > 0)
}

/// Funding rate already expressed as a fraction of notional (`"0.0001"` = 1 bp) at `1e-8` scale.
#[inline]
pub(crate) fn funding_fraction_e8(raw: &[u8]) -> Option<i64> {
    parse_fixed_e8(raw)
}
