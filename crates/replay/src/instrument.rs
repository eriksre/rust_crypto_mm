//! Exchange instrument filters (tick size, lot size, minimum notional) enforced by
//! [`crate::SimExchange`] and used by the baseline strategies to place only legal orders.

use std::collections::BTreeSet;
use std::fmt;

use mm_core::{OrderIntent, Price, Qty, SCALE, SymbolId, VenueId};
use serde::{Deserialize, Serialize};

use crate::sim::SimError;

/// Default price tick: `0.0001` quote units.
pub const DEFAULT_TICK_E8: i64 = 10_000;
/// Default quantity step: `0.0001` base units.
pub const DEFAULT_LOT_E8: i64 = 10_000;
/// Default minimum order notional: `$5` (matches Binance spot / futures `MIN_NOTIONAL`).
pub const DEFAULT_MIN_NOTIONAL_E8: i64 = 5 * SCALE;

/// Venue order filters for one tradable instrument, all in `1e-8` fixed-point units.
///
/// Real venues reject prices off the tick grid, quantities off the lot grid, and orders below
/// the minimum notional. Reduce-only orders are exempt from the minimum notional, matching
/// Binance Futures (`"Order's notional must be no smaller than X (unless you choose reduce only)"`)
/// so a dust remainder can always be flattened.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstrumentSpec {
    /// Minimum price increment (`> 0`).
    pub tick_e8: i64,
    /// Minimum quantity increment (`> 0`).
    pub lot_e8: i64,
    /// Minimum `qty * price` notional in quote `1e-8` units (`>= 0`).
    pub min_notional_e8: i64,
}

impl Default for InstrumentSpec {
    /// Conservative placeholder for instruments without an explicit spec: `0.0001` tick,
    /// `0.0001` lot, `$5` minimum notional. Majors usually have a coarser real tick (BTC `0.1`)
    /// and sub-cent coins a finer one, so production backtests should pass the venue's real spec.
    fn default() -> Self {
        Self {
            tick_e8: DEFAULT_TICK_E8,
            lot_e8: DEFAULT_LOT_E8,
            min_notional_e8: DEFAULT_MIN_NOTIONAL_E8,
        }
    }
}

/// Why an order violates its [`InstrumentSpec`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InstrumentViolation {
    NonPositivePrice {
        price_e8: i64,
    },
    OffTick {
        price_e8: i64,
        tick_e8: i64,
    },
    NonPositiveQty {
        qty_e8: i64,
    },
    OffLot {
        qty_e8: i64,
        lot_e8: i64,
    },
    BelowMinNotional {
        notional_e8: i128,
        min_notional_e8: i64,
    },
}

impl fmt::Display for InstrumentViolation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Self::NonPositivePrice { price_e8 } => {
                write!(f, "price {} must be > 0", Price(price_e8))
            }
            Self::OffTick { price_e8, tick_e8 } => write!(
                f,
                "price {} is not a multiple of tick size {}",
                Price(price_e8),
                Price(tick_e8)
            ),
            Self::NonPositiveQty { qty_e8 } => write!(f, "qty {} must be > 0", Qty(qty_e8)),
            Self::OffLot { qty_e8, lot_e8 } => write!(
                f,
                "qty {} is not a multiple of lot size {}",
                Qty(qty_e8),
                Qty(lot_e8)
            ),
            Self::BelowMinNotional {
                notional_e8,
                min_notional_e8,
            } => write!(
                f,
                "notional {} below minimum notional {}",
                Price(notional_e8.clamp(i64::MIN as i128, i64::MAX as i128) as i64),
                Price(min_notional_e8)
            ),
        }
    }
}

impl InstrumentSpec {
    pub fn validate(&self) -> Result<(), SimError> {
        if self.tick_e8 <= 0 {
            return Err(SimError::InvalidConfig(format!(
                "instrument tick_e8 must be > 0, got {}",
                self.tick_e8
            )));
        }
        if self.lot_e8 <= 0 {
            return Err(SimError::InvalidConfig(format!(
                "instrument lot_e8 must be > 0, got {}",
                self.lot_e8
            )));
        }
        if self.min_notional_e8 < 0 {
            return Err(SimError::InvalidConfig(format!(
                "instrument min_notional_e8 must be >= 0, got {}",
                self.min_notional_e8
            )));
        }
        Ok(())
    }

    /// Checks an order against tick, lot, and (unless `reduce_only`) minimum-notional filters.
    pub fn check_order(&self, intent: &OrderIntent) -> Result<(), InstrumentViolation> {
        let price_e8 = intent.price.raw();
        let qty_e8 = intent.qty.raw();
        if price_e8 <= 0 {
            return Err(InstrumentViolation::NonPositivePrice { price_e8 });
        }
        if price_e8 % self.tick_e8 != 0 {
            return Err(InstrumentViolation::OffTick {
                price_e8,
                tick_e8: self.tick_e8,
            });
        }
        if qty_e8 <= 0 {
            return Err(InstrumentViolation::NonPositiveQty { qty_e8 });
        }
        if qty_e8 % self.lot_e8 != 0 {
            return Err(InstrumentViolation::OffLot {
                qty_e8,
                lot_e8: self.lot_e8,
            });
        }
        if !intent.reduce_only {
            let notional_e8 = notional_e8(qty_e8, price_e8);
            if notional_e8 < self.min_notional_e8 as i128 {
                return Err(InstrumentViolation::BelowMinNotional {
                    notional_e8,
                    min_notional_e8: self.min_notional_e8,
                });
            }
        }
        Ok(())
    }

    /// Largest on-tick price `<= px` (rounds a bid away from the spread).
    #[inline]
    pub const fn floor_price(&self, px_e8: i64) -> i64 {
        px_e8.div_euclid(self.tick_e8) * self.tick_e8
    }

    /// Smallest on-tick price `>= px` (rounds an ask away from the spread).
    #[inline]
    pub const fn ceil_price(&self, px_e8: i64) -> i64 {
        let floor = self.floor_price(px_e8);
        if floor == px_e8 {
            floor
        } else {
            floor.saturating_add(self.tick_e8)
        }
    }

    /// Smallest on-tick price strictly above `px` (one tick better than an ask, or one tick
    /// through a bid).
    #[inline]
    pub const fn next_price_above(&self, px_e8: i64) -> i64 {
        self.floor_price(px_e8).saturating_add(self.tick_e8)
    }

    /// Largest on-tick price strictly below `px`.
    #[inline]
    pub const fn next_price_below(&self, px_e8: i64) -> i64 {
        self.ceil_price(px_e8).saturating_sub(self.tick_e8)
    }

    /// Largest lot multiple `<= qty` (never rounds a non-negative size up).
    #[inline]
    pub const fn floor_qty(&self, qty_e8: i64) -> i64 {
        if qty_e8 <= 0 {
            0
        } else {
            (qty_e8 / self.lot_e8) * self.lot_e8
        }
    }

    /// Returns `true` when a non-reduce-only order of `qty` at `price` meets the minimum notional.
    #[inline]
    pub fn meets_min_notional(&self, qty_e8: i64, price_e8: i64) -> bool {
        notional_e8(qty_e8, price_e8) >= self.min_notional_e8 as i128
    }
}

#[inline]
fn notional_e8(qty_e8: i64, price_e8: i64) -> i128 {
    ((qty_e8 as i128).abs() * (price_e8 as i128).abs()) / (SCALE as i128)
}

/// An explicit [`InstrumentSpec`] for one `(venue, symbol)` pair.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstrumentOverride {
    pub venue: VenueId,
    pub symbol: SymbolId,
    pub spec: InstrumentSpec,
}

/// Instrument filters for every `(venue, symbol)`: explicit overrides, else `default`.
///
/// Overrides are a list rather than a map so the config serializes to JSON (tuple map keys
/// cannot); [`Self::validate`] rejects duplicate `(venue, symbol)` entries.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct InstrumentConfig {
    pub default: InstrumentSpec,
    #[serde(default)]
    pub per_instrument: Vec<InstrumentOverride>,
}

impl InstrumentConfig {
    pub fn uniform(spec: InstrumentSpec) -> Self {
        Self {
            default: spec,
            per_instrument: Vec::new(),
        }
    }

    pub fn for_instrument(&self, venue: VenueId, symbol: SymbolId) -> InstrumentSpec {
        self.per_instrument
            .iter()
            .find(|o| o.venue == venue && o.symbol == symbol)
            .map_or(self.default, |o| o.spec)
    }

    pub fn validate(&self) -> Result<(), SimError> {
        self.default.validate()?;
        let mut seen = BTreeSet::new();
        for o in &self.per_instrument {
            o.spec.validate()?;
            if !seen.insert((o.venue, o.symbol)) {
                return Err(SimError::InvalidConfig(format!(
                    "duplicate instrument override for venue {} symbol {}",
                    o.venue, o.symbol.0
                )));
            }
        }
        Ok(())
    }
}
