use serde::{Deserialize, Serialize};

use crate::fixed::SCALE_F64;

pub const DEFAULT_BOOK_DEPTH: usize = 10;

/// Order / book side.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Side {
    Bid = 0,
    Ask = 1,
}

impl Side {
    #[inline]
    pub const fn opposite(self) -> Self {
        match self {
            Self::Bid => Self::Ask,
            Self::Ask => Self::Bid,
        }
    }

    #[inline]
    pub const fn as_u8(self) -> u8 {
        self as u8
    }

    #[inline]
    pub const fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Bid),
            1 => Some(Self::Ask),
            _ => None,
        }
    }
}

/// Single price level in fixed-point `1e-8` units.
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct BookLevel {
    pub price: i64,
    pub qty: i64,
}

impl BookLevel {
    #[inline]
    pub const fn new(price: i64, qty: i64) -> Self {
        Self { price, qty }
    }
}

/// Flat, stack-allocated, fixed-capacity L2 order book.
///
/// Maintains strict price ordering with zero heap allocations:
/// - `bids[..bid_len]` strictly descending by `price`, all `qty > 0`
/// - `asks[..ask_len]` strictly ascending by `price`, all `qty > 0`
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct L2Book<const DEPTH: usize = DEFAULT_BOOK_DEPTH> {
    bids: [BookLevel; DEPTH],
    asks: [BookLevel; DEPTH],
    bid_len: usize,
    ask_len: usize,
    last_seq: u64,
}

impl<const DEPTH: usize> Default for L2Book<DEPTH> {
    fn default() -> Self {
        Self::new()
    }
}

impl<const DEPTH: usize> L2Book<DEPTH> {
    #[inline]
    pub const fn new() -> Self {
        Self {
            bids: [BookLevel { price: 0, qty: 0 }; DEPTH],
            asks: [BookLevel { price: 0, qty: 0 }; DEPTH],
            bid_len: 0,
            ask_len: 0,
            last_seq: 0,
        }
    }

    #[inline]
    pub fn clear(&mut self) {
        self.bid_len = 0;
        self.ask_len = 0;
        self.last_seq = 0;
    }

    #[inline]
    pub fn last_seq(&self) -> u64 {
        self.last_seq
    }

    #[inline]
    pub fn bids(&self) -> &[BookLevel] {
        &self.bids[..self.bid_len]
    }

    #[inline]
    pub fn asks(&self) -> &[BookLevel] {
        &self.asks[..self.ask_len]
    }

    /// Replaces the entire book from an arbitrary slice of bid/ask levels.
    /// Zero/negative quantities are dropped; duplicate prices keep the latest entry;
    /// bids are sorted descending and asks ascending, truncated to `DEPTH`.
    #[inline]
    pub fn apply_snapshot(&mut self, bids: &[BookLevel], asks: &[BookLevel], seq: u64) {
        self.bid_len = 0;
        self.ask_len = 0;
        self.last_seq = seq;

        Self::load_side_snapshot::<true>(&mut self.bids, &mut self.bid_len, bids);
        Self::load_side_snapshot::<false>(&mut self.asks, &mut self.ask_len, asks);
    }

    /// O(N) fast path for exchange snapshots that arrive already sorted (the common case),
    /// seamlessly falling back to `upsert_level` for unsorted or duplicate entries.
    #[inline]
    fn load_side_snapshot<const DESC: bool>(
        levels: &mut [BookLevel; DEPTH],
        len: &mut usize,
        input: &[BookLevel],
    ) {
        if DEPTH == 0 {
            return;
        }
        let mut cur_len = 0usize;
        for lvl in input {
            if lvl.qty <= 0 || lvl.price <= 0 {
                continue;
            }
            if cur_len == 0 {
                levels[0] = *lvl;
                cur_len = 1;
                continue;
            }
            let tail_px = levels[cur_len - 1].price;
            let strictly_worse = if DESC {
                lvl.price < tail_px
            } else {
                lvl.price > tail_px
            };
            if strictly_worse {
                if cur_len < DEPTH {
                    levels[cur_len] = *lvl;
                    cur_len += 1;
                }
                // When already full and strictly worse than the tail, the level is truncated.
            } else {
                // Out-of-order or duplicate price: preserve exact upsert semantics.
                Self::upsert_level::<DESC>(levels, &mut cur_len, lvl.price, lvl.qty);
            }
        }
        *len = cur_len;
    }

    /// Applies an incremental level update in O(DEPTH) time with zero allocations.
    /// `qty <= 0` removes the price level if present; `qty > 0` inserts or updates it.
    #[inline]
    pub fn apply_delta(&mut self, side: Side, price: i64, qty: i64, seq: u64) {
        if price <= 0 {
            return;
        }
        self.last_seq = seq;
        match side {
            Side::Bid => {
                if qty <= 0 {
                    Self::remove_level(&mut self.bids, &mut self.bid_len, price);
                } else {
                    Self::upsert_level::<true>(&mut self.bids, &mut self.bid_len, price, qty);
                }
            }
            Side::Ask => {
                if qty <= 0 {
                    Self::remove_level(&mut self.asks, &mut self.ask_len, price);
                } else {
                    Self::upsert_level::<false>(&mut self.asks, &mut self.ask_len, price, qty);
                }
            }
        }
    }

    #[inline]
    fn remove_level(levels: &mut [BookLevel; DEPTH], len: &mut usize, price: i64) {
        let cur_len = *len;
        for i in 0..cur_len {
            if levels[i].price == price {
                let mut j = i;
                while j + 1 < cur_len {
                    levels[j] = levels[j + 1];
                    j += 1;
                }
                *len = cur_len - 1;
                return;
            }
        }
    }

    #[inline]
    fn upsert_level<const DESC: bool>(
        levels: &mut [BookLevel; DEPTH],
        len: &mut usize,
        price: i64,
        qty: i64,
    ) {
        if DEPTH == 0 {
            return;
        }
        let cur_len = *len;
        let mut insert_at = cur_len;
        for (i, lvl) in levels.iter_mut().enumerate().take(cur_len) {
            let p = lvl.price;
            if p == price {
                lvl.qty = qty;
                return;
            }
            let comes_before = if DESC { price > p } else { price < p };
            if comes_before {
                insert_at = i;
                break;
            }
        }

        if insert_at >= DEPTH {
            return;
        }

        let new_len = if cur_len < DEPTH { cur_len + 1 } else { DEPTH };
        let mut j = new_len - 1;
        while j > insert_at {
            levels[j] = levels[j - 1];
            j -= 1;
        }
        levels[insert_at] = BookLevel { price, qty };
        *len = new_len;
    }

    #[inline]
    pub fn best_bid(&self) -> Option<BookLevel> {
        if self.bid_len > 0 {
            Some(self.bids[0])
        } else {
            None
        }
    }

    #[inline]
    pub fn best_ask(&self) -> Option<BookLevel> {
        if self.ask_len > 0 {
            Some(self.asks[0])
        } else {
            None
        }
    }

    #[inline]
    pub fn bbo(&self) -> Option<(BookLevel, BookLevel)> {
        if self.bid_len > 0 && self.ask_len > 0 {
            Some((self.bids[0], self.asks[0]))
        } else {
            None
        }
    }

    #[inline]
    pub fn is_crossed(&self) -> bool {
        matches!(self.bbo(), Some((b, a)) if b.price >= a.price)
    }

    /// Integer mid-price in `1e-8` units.
    #[inline]
    pub fn mid_e8(&self) -> Option<i64> {
        let (bid, ask) = self.bbo()?;
        let sum = (bid.price as i128) + (ask.price as i128);
        Some((sum / 2) as i64)
    }

    /// Integer spread (`ask - bid`) in `1e-8` units.
    #[inline]
    pub fn spread_e8(&self) -> Option<i64> {
        let (bid, ask) = self.bbo()?;
        Some(ask.price.saturating_sub(bid.price))
    }

    /// Spread in basis points relative to mid.
    #[inline]
    pub fn spread_bps(&self) -> Option<f64> {
        let (bid, ask) = self.bbo()?;
        let mid = ((bid.price as f64) + (ask.price as f64)) * 0.5;
        if mid <= 0.0 {
            return None;
        }
        Some(((ask.price - bid.price) as f64 / mid) * 10_000.0)
    }

    /// Queue-weighted top-of-book microprice in quote currency (f64 for analytics/pricing).
    #[inline]
    pub fn microprice_f64(&self) -> Option<f64> {
        let (bid, ask) = self.bbo()?;
        let total_qty = (bid.qty as f64) + (ask.qty as f64);
        if total_qty <= 0.0 {
            return None;
        }
        let weighted = (bid.price as f64) * (ask.qty as f64)
            + (ask.price as f64) * (bid.qty as f64);
        Some((weighted / total_qty) / SCALE_F64)
    }

    /// Top-of-book order-book imbalance `(bid_qty - ask_qty) / (bid_qty + ask_qty)` in `[-1.0, 1.0]`.
    #[inline]
    pub fn imbalance(&self) -> Option<f64> {
        let (bid, ask) = self.bbo()?;
        let total = (bid.qty as f64) + (ask.qty as f64);
        if total <= 0.0 {
            return None;
        }
        Some(((bid.qty as f64) - (ask.qty as f64)) / total)
    }

    /// Cumulative imbalance across the top `levels` on each side.
    #[inline]
    pub fn depth_imbalance(&self, levels: usize) -> Option<f64> {
        if levels == 0 || (self.bid_len == 0 && self.ask_len == 0) {
            return None;
        }
        let bid_sum: i128 = self.bids[..self.bid_len.min(levels)]
            .iter()
            .map(|l| l.qty as i128)
            .sum();
        let ask_sum: i128 = self.asks[..self.ask_len.min(levels)]
            .iter()
            .map(|l| l.qty as i128)
            .sum();
        let total = (bid_sum + ask_sum) as f64;
        if total <= 0.0 {
            return None;
        }
        Some((bid_sum - ask_sum) as f64 / total)
    }
}
