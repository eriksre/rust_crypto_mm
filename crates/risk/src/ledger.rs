use std::collections::BTreeMap;

use mm_core::{Fill, Price, Qty, SCALE, Side, SymbolId, VenueId};

const SCALE_I128: i128 = SCALE as i128;

/// Composite instrument key `(VenueId, SymbolId)` for position and PnL accounting.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PositionKey {
    pub venue: VenueId,
    pub symbol: SymbolId,
}

impl PositionKey {
    #[inline]
    pub const fn new(venue: VenueId, symbol: SymbolId) -> Self {
        Self { venue, symbol }
    }
}

/// Exact fixed-point (`1e-8`) position and PnL state for a single `(VenueId, SymbolId)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PositionState {
    /// Signed base inventory in `1e-8` units (`>0` long, `<0` short, `0` flat).
    pub qty_e8: i128,
    /// Weighted average entry price in `1e-8` units (`0` when flat).
    pub avg_entry_price_e8: i128,
    /// Cumulative gross realized PnL in quote `1e-8` units (before fees).
    pub realized_pnl_e8: i128,
    /// Cumulative fees in quote `1e-8` units (`>0` fee paid, `<0` maker rebate).
    pub cumulative_fees_e8: i128,
    /// Latest mark / reference mid price in `1e-8` units (`0` if never marked).
    pub mark_price_e8: i128,
}

impl PositionState {
    /// Current signed quantity saturated to `Qty` (`i64`).
    #[inline]
    pub fn qty(&self) -> Qty {
        Qty::from_raw(self.qty_e8.clamp(i64::MIN as i128, i64::MAX as i128) as i64)
    }

    /// Average entry price saturated to `Price` (`i64`).
    #[inline]
    pub fn avg_entry_price(&self) -> Price {
        Price::from_raw(
            self.avg_entry_price_e8
                .clamp(i64::MIN as i128, i64::MAX as i128) as i64,
        )
    }

    /// Latest mark price saturated to `Price` (`i64`).
    #[inline]
    pub fn mark_price(&self) -> Price {
        Price::from_raw(
            self.mark_price_e8
                .clamp(i64::MIN as i128, i64::MAX as i128) as i64,
        )
    }

    /// Mark-to-market unrealized PnL in quote `1e-8` units:
    /// `qty_e8 * (mark_price_e8 - avg_entry_price_e8) / 1e8`.
    #[inline]
    pub fn unrealized_pnl_e8(&self) -> i128 {
        if self.qty_e8 == 0 || self.mark_price_e8 <= 0 || self.avg_entry_price_e8 <= 0 {
            return 0;
        }
        let price_diff = self.mark_price_e8.saturating_sub(self.avg_entry_price_e8);
        self.qty_e8
            .checked_mul(price_diff)
            .map(|v| v / SCALE_I128)
            .unwrap_or_else(|| {
                if (self.qty_e8 > 0) == (price_diff > 0) {
                    i128::MAX
                } else {
                    i128::MIN
                }
            })
    }

    /// Realized PnL net of cumulative fees in quote `1e-8` units.
    #[inline]
    pub fn net_realized_pnl_e8(&self) -> i128 {
        self.realized_pnl_e8.saturating_sub(self.cumulative_fees_e8)
    }

    /// Total PnL (realized - fees + mark-to-market unrealized) in quote `1e-8` units.
    #[inline]
    pub fn total_pnl_e8(&self) -> i128 {
        self.net_realized_pnl_e8()
            .saturating_add(self.unrealized_pnl_e8())
    }

    /// Signed notional `(qty_e8 * valuation_price_e8) / 1e8` in quote `1e-8` units.
    /// Uses `mark_price_e8` when positive, falling back to `avg_entry_price_e8`.
    #[inline]
    pub fn signed_notional_e8(&self) -> Option<i128> {
        if self.qty_e8 == 0 {
            return Some(0);
        }
        let px = if self.mark_price_e8 > 0 {
            self.mark_price_e8
        } else {
            self.avg_entry_price_e8
        };
        if px <= 0 {
            return Some(0);
        }
        Some(self.qty_e8.checked_mul(px)? / SCALE_I128)
    }

    /// Gross absolute notional `|qty_e8 * valuation_price_e8| / 1e8` in quote `1e-8` units.
    #[inline]
    pub fn gross_notional_e8(&self) -> Option<i128> {
        self.signed_notional_e8()?.checked_abs()
    }
}

/// Deterministic, integer-only (`i128` at `1e-8` scale) position and PnL ledger across all
/// `(VenueId, SymbolId)` pairs.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PositionLedger {
    positions: BTreeMap<PositionKey, PositionState>,
}

impl PositionLedger {
    pub fn new() -> Self {
        Self::default()
    }

    /// Applies an executed fill, updating signed inventory, weighted average entry price,
    /// realized PnL on reductions/flips, and cumulative fees in exact `i128` arithmetic.
    pub fn apply_fill(&mut self, fill: &Fill) {
        if !fill.qty.is_positive() || !fill.price.is_positive() {
            return;
        }
        let key = PositionKey::new(fill.venue, fill.symbol);
        let state = self.positions.entry(key).or_default();

        let fill_abs = fill.qty.raw() as i128;
        let signed_fill_qty = match fill.side {
            Side::Bid => fill_abs,
            Side::Ask => -fill_abs,
        };
        let fill_px = fill.price.raw() as i128;

        state.cumulative_fees_e8 = state
            .cumulative_fees_e8
            .saturating_add(fill.fee_e8 as i128);
        if state.mark_price_e8 <= 0 {
            state.mark_price_e8 = fill_px;
        }

        let old_qty = state.qty_e8;
        let old_entry = state.avg_entry_price_e8;

        if old_qty == 0 {
            state.qty_e8 = signed_fill_qty;
            state.avg_entry_price_e8 = fill_px;
            return;
        }

        let same_direction = (old_qty > 0 && signed_fill_qty > 0)
            || (old_qty < 0 && signed_fill_qty < 0);
        if same_direction {
            let old_abs = old_qty.abs();
            let new_abs = old_abs.saturating_add(fill_abs);
            let weighted = old_abs
                .checked_mul(old_entry)
                .and_then(|lhs| fill_abs.checked_mul(fill_px).and_then(|rhs| lhs.checked_add(rhs)));
            state.avg_entry_price_e8 = match weighted {
                Some(num) => num / new_abs,
                None => {
                    // Fallback avoiding intermediate overflow while staying pure integer.
                    let lhs = (old_abs / SCALE_I128).saturating_mul(old_entry);
                    let rhs = (fill_abs / SCALE_I128).saturating_mul(fill_px);
                    let denom = (new_abs / SCALE_I128).max(1);
                    lhs.saturating_add(rhs) / denom
                }
            };
            state.qty_e8 = old_qty.saturating_add(signed_fill_qty);
            return;
        }

        // Opposite direction: close part or all of existing position, and possibly flip.
        let old_abs = old_qty.abs();
        let closed_abs = old_abs.min(fill_abs);
        let pnl_per_unit = if old_qty > 0 {
            fill_px.saturating_sub(old_entry)
        } else {
            old_entry.saturating_sub(fill_px)
        };
        let realized_delta = closed_abs
            .checked_mul(pnl_per_unit)
            .map(|v| v / SCALE_I128)
            .unwrap_or_else(|| {
                if pnl_per_unit >= 0 {
                    i128::MAX
                } else {
                    i128::MIN
                }
            });
        state.realized_pnl_e8 = state.realized_pnl_e8.saturating_add(realized_delta);

        let new_qty = old_qty.saturating_add(signed_fill_qty);
        state.qty_e8 = new_qty;
        if new_qty == 0 {
            state.avg_entry_price_e8 = 0;
        } else if fill_abs > old_abs {
            // Position flipped sign; remaining open leg has entry price = fill_px.
            state.avg_entry_price_e8 = fill_px;
        }
        // Otherwise partial close: avg_entry_price_e8 remains old_entry.
    }

    /// Updates the mark / reference mid price for `(venue, symbol)` used for unrealized PnL and
    /// portfolio notional valuation.
    pub fn update_mark_price(&mut self, venue: VenueId, symbol: SymbolId, mark_price: Price) {
        if !mark_price.is_positive() {
            return;
        }
        let key = PositionKey::new(venue, symbol);
        let state = self.positions.entry(key).or_default();
        state.mark_price_e8 = mark_price.raw() as i128;
    }

    /// Reconciles an instrument's open position from exchange REST state at startup or resync.
    /// Preserves already-accrued realized PnL and fees on this ledger instance.
    pub fn reconcile_position(
        &mut self,
        venue: VenueId,
        symbol: SymbolId,
        qty: Qty,
        avg_entry_price: Price,
        mark_price: Price,
    ) {
        let key = PositionKey::new(venue, symbol);
        let state = self.positions.entry(key).or_default();
        state.qty_e8 = qty.raw() as i128;
        state.avg_entry_price_e8 = if qty.is_zero() {
            0
        } else {
            avg_entry_price.raw().max(0) as i128
        };
        if mark_price.is_positive() {
            state.mark_price_e8 = mark_price.raw() as i128;
        } else if avg_entry_price.is_positive() && state.mark_price_e8 <= 0 {
            state.mark_price_e8 = avg_entry_price.raw() as i128;
        }
    }

    #[inline]
    pub fn position(&self, venue: VenueId, symbol: SymbolId) -> Option<&PositionState> {
        self.positions.get(&PositionKey::new(venue, symbol))
    }

    pub fn positions(&self) -> impl Iterator<Item = (PositionKey, &PositionState)> {
        self.positions.iter().map(|(&k, v)| (k, v))
    }

    /// Net signed quantity across all venues for a given canonical `SymbolId`, in `1e-8` units.
    pub fn symbol_net_qty_e8(&self, symbol: SymbolId) -> i128 {
        self.positions
            .iter()
            .filter(|(k, _)| k.symbol == symbol)
            .fold(0i128, |acc, (_, s)| acc.saturating_add(s.qty_e8))
    }

    /// Total gross notional `sum(|qty * mark| / 1e8)` across all tracked instruments.
    pub fn gross_notional_e8(&self) -> Option<i128> {
        let mut total = 0i128;
        for state in self.positions.values() {
            total = total.checked_add(state.gross_notional_e8()?)?;
        }
        Some(total)
    }

    /// Signed portfolio net notional `sum((qty * mark) / 1e8)` across all tracked instruments.
    pub fn signed_net_notional_e8(&self) -> Option<i128> {
        let mut total = 0i128;
        for state in self.positions.values() {
            total = total.checked_add(state.signed_notional_e8()?)?;
        }
        Some(total)
    }

    /// Unsigned portfolio net notional `|sum((qty * mark) / 1e8)|`.
    pub fn net_notional_e8(&self) -> Option<i128> {
        self.signed_net_notional_e8()?.checked_abs()
    }

    /// Sum of gross realized PnL across all instruments in `1e-8` units.
    pub fn total_realized_pnl_e8(&self) -> i128 {
        self.positions
            .values()
            .fold(0i128, |acc, s| acc.saturating_add(s.realized_pnl_e8))
    }

    /// Sum of cumulative fees across all instruments in `1e-8` units.
    pub fn total_fees_e8(&self) -> i128 {
        self.positions
            .values()
            .fold(0i128, |acc, s| acc.saturating_add(s.cumulative_fees_e8))
    }

    /// Sum of mark-to-market unrealized PnL across all instruments in `1e-8` units.
    pub fn total_unrealized_pnl_e8(&self) -> i128 {
        self.positions
            .values()
            .fold(0i128, |acc, s| acc.saturating_add(s.unrealized_pnl_e8()))
    }

    /// Portfolio total PnL (`realized - fees + unrealized`) in `1e-8` units.
    pub fn total_net_pnl_e8(&self) -> i128 {
        self.positions
            .values()
            .fold(0i128, |acc, s| acc.saturating_add(s.total_pnl_e8()))
    }
}
