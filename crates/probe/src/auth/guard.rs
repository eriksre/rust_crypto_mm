//! Far-from-mid guard: the only path from a live BBO to a probe order price.
//!
//! A probe order rests at least [`MIN_DISTANCE_BPS`] beyond the same-side touch (buys below the
//! best bid, sells above the best ask). The same-side touch is the conservative reference: a buy
//! is closer to the bid than to the ask. Prices are computed in integers, rounded to the venue's
//! grid away from the market, and verified again after rounding.

use std::time::Duration;

use mm_core::{MonotonicClock, Side};
use mm_defi_evm::protocols::hyperliquid::round_perp_price_e8;
use serde::Serialize;

use super::{Bbo, Instrument, PriceRule};

/// Hard floor: no probe order is ever placed within 15% of the touch.
pub const MIN_DISTANCE_BPS: u32 = 1_500;
/// Default distance from the touch (20%).
pub const DEFAULT_DISTANCE_BPS: u32 = 2_000;
/// Distances beyond this leave too little price to be meaningful (and venues reject them).
pub const MAX_DISTANCE_BPS: u32 = 9_000;
/// Upper bound on the per-order notional cap (quote units, e.g. USDT).
pub const MAX_ORDER_NOTIONAL_CEILING: i64 = 100;
const E8: i64 = 100_000_000;

/// Why the guard refused to price an order. Every refusal ends the run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "reason", rename_all = "snake_case")]
pub enum Refusal {
    DistanceBelowFloor {
        distance_bps: u32,
        floor_bps: u32,
    },
    DistanceAboveMax {
        distance_bps: u32,
        max_bps: u32,
    },
    BboMissingSide {
        side: Side,
    },
    BboNonPositive {
        bid_e8: i64,
        ask_e8: i64,
    },
    BboCrossed {
        bid_e8: i64,
        ask_e8: i64,
    },
    BboUnstamped,
    BboStale {
        age_ms: i64,
        max_age_ms: u64,
    },
    BboFromFuture {
        ahead_ms: i64,
        max_age_ms: u64,
    },
    /// The quote was fetched too long before the order would be sent.
    BboFetchedTooLongAgo {
        age_ms: u64,
        max_age_ms: u64,
    },
    TooCloseToTouch {
        side: Side,
        price_e8: i64,
        touch_e8: i64,
        floor_bps: u32,
    },
    PriceRounding {
        detail: String,
    },
    NotionalAboveCap {
        notional_e8: i64,
        cap_e8: i64,
    },
    NotionalUnknown,
    /// The configured per-order cap is not in `(0, MAX_ORDER_NOTIONAL_CEILING]` quote units.
    NotionalCapOutOfRange {
        cap_e8: i64,
        ceiling_e8: i64,
    },
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match serde_json::to_string(self) {
            Ok(s) => f.write_str(&s),
            Err(_) => write!(f, "{self:?}"),
        }
    }
}

/// Validated far-from-mid pricing policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FarFromMidGuard {
    distance_bps: u32,
    max_bbo_age_ns: u64,
    max_order_notional_e8: i64,
}

impl FarFromMidGuard {
    pub fn new(
        distance_bps: u32,
        max_bbo_age: Duration,
        max_order_notional_e8: i64,
    ) -> Result<Self, Refusal> {
        if distance_bps < MIN_DISTANCE_BPS {
            return Err(Refusal::DistanceBelowFloor {
                distance_bps,
                floor_bps: MIN_DISTANCE_BPS,
            });
        }
        if distance_bps > MAX_DISTANCE_BPS {
            return Err(Refusal::DistanceAboveMax {
                distance_bps,
                max_bps: MAX_DISTANCE_BPS,
            });
        }
        let ceiling_e8 = MAX_ORDER_NOTIONAL_CEILING * E8;
        if max_order_notional_e8 <= 0 || max_order_notional_e8 > ceiling_e8 {
            return Err(Refusal::NotionalCapOutOfRange {
                cap_e8: max_order_notional_e8,
                ceiling_e8,
            });
        }
        Ok(Self {
            distance_bps,
            max_bbo_age_ns: max_bbo_age.as_nanos().min(u64::MAX as u128) as u64,
            max_order_notional_e8,
        })
    }

    pub fn distance_bps(&self) -> u32 {
        self.distance_bps
    }

    /// Checks the quote is two-sided, positive, uncrossed, venue-stamped, and fresh both by the
    /// venue's stamp and by how long ago we received it.
    pub fn check_bbo(&self, bbo: &Bbo, clock: &MonotonicClock) -> Result<(i64, i64), Refusal> {
        let bid = bbo
            .bid_e8
            .ok_or(Refusal::BboMissingSide { side: Side::Bid })?;
        let ask = bbo
            .ask_e8
            .ok_or(Refusal::BboMissingSide { side: Side::Ask })?;
        if bid <= 0 || ask <= 0 {
            return Err(Refusal::BboNonPositive {
                bid_e8: bid,
                ask_e8: ask,
            });
        }
        if bid >= ask {
            return Err(Refusal::BboCrossed {
                bid_e8: bid,
                ask_e8: ask,
            });
        }
        let max_age_ms = self.max_bbo_age_ns / 1_000_000;
        let now_mono = clock.now_mono_ns();
        let fetched_ago = now_mono.saturating_sub(bbo.recv_mono_ns);
        if fetched_ago > self.max_bbo_age_ns {
            return Err(Refusal::BboFetchedTooLongAgo {
                age_ms: fetched_ago / 1_000_000,
                max_age_ms,
            });
        }
        let ts = bbo.exchange_ts_ns.ok_or(Refusal::BboUnstamped)?;
        let age_ns = clock.mono_to_wall_ns(bbo.recv_mono_ns).saturating_sub(ts);
        let limit = self.max_bbo_age_ns as i64;
        if age_ns > limit {
            return Err(Refusal::BboStale {
                age_ms: age_ns / 1_000_000,
                max_age_ms,
            });
        }
        if age_ns < -limit {
            return Err(Refusal::BboFromFuture {
                ahead_ms: -age_ns / 1_000_000,
                max_age_ms,
            });
        }
        Ok((bid, ask))
    }

    /// Price for a `side` probe order `extra_bps` beyond the configured distance, rounded away
    /// from the market and verified against the floor.
    pub fn price(
        &self,
        side: Side,
        bid_e8: i64,
        ask_e8: i64,
        extra_bps: u32,
        rule: PriceRule,
    ) -> Result<i64, Refusal> {
        let d = (self.distance_bps + extra_bps).min(MAX_DISTANCE_BPS) as i128;
        let raw = match side {
            // floor(bid * (1 - d)) for buys, ceil(ask * (1 + d)) for sells.
            Side::Bid => (bid_e8 as i128 * (10_000 - d)) / 10_000,
            Side::Ask => (ask_e8 as i128 * (10_000 + d) + 9_999) / 10_000,
        };
        let raw = i64::try_from(raw).map_err(|_| Refusal::PriceRounding {
            detail: format!("price overflow for {side:?}"),
        })?;
        let rounded = round_away(side, raw, rule)?;
        self.verify(side, rounded, bid_e8, ask_e8)?;
        Ok(rounded)
    }

    /// Fails unless `price_e8` sits at least [`MIN_DISTANCE_BPS`] beyond the same-side touch.
    pub fn verify(
        &self,
        side: Side,
        price_e8: i64,
        bid_e8: i64,
        ask_e8: i64,
    ) -> Result<(), Refusal> {
        let p = price_e8 as i128 * 10_000;
        let floor = MIN_DISTANCE_BPS as i128;
        let (ok, touch) = match side {
            Side::Bid => (
                price_e8 > 0 && p <= bid_e8 as i128 * (10_000 - floor),
                bid_e8,
            ),
            Side::Ask => (p >= ask_e8 as i128 * (10_000 + floor), ask_e8),
        };
        if ok {
            Ok(())
        } else {
            Err(Refusal::TooCloseToTouch {
                side,
                price_e8,
                touch_e8: touch,
                floor_bps: MIN_DISTANCE_BPS,
            })
        }
    }

    /// Fails when the order's notional is unknown or above the per-order cap.
    pub fn check_notional(
        &self,
        instrument: &Instrument,
        price_e8: i64,
        qty_e8: i64,
    ) -> Result<i64, Refusal> {
        let n = instrument
            .notional_e8(price_e8, qty_e8)
            .ok_or(Refusal::NotionalUnknown)?;
        if n > self.max_order_notional_e8 {
            return Err(Refusal::NotionalAboveCap {
                notional_e8: n,
                cap_e8: self.max_order_notional_e8,
            });
        }
        Ok(n)
    }
}

/// Rounds to the venue grid: buys down, sells up.
fn round_away(side: Side, price_e8: i64, rule: PriceRule) -> Result<i64, Refusal> {
    match rule {
        PriceRule::Tick { tick_e8 } => {
            if tick_e8 <= 0 {
                return Err(Refusal::PriceRounding {
                    detail: format!("non-positive tick {tick_e8}"),
                });
            }
            let p = match side {
                Side::Bid => price_e8.div_euclid(tick_e8) * tick_e8,
                Side::Ask => {
                    let q = price_e8.div_euclid(tick_e8);
                    let q = if price_e8.rem_euclid(tick_e8) == 0 {
                        q
                    } else {
                        q + 1
                    };
                    q.checked_mul(tick_e8)
                        .ok_or_else(|| Refusal::PriceRounding {
                            detail: "price overflow".into(),
                        })?
                }
            };
            if p <= 0 {
                return Err(Refusal::PriceRounding {
                    detail: format!("price rounds to {p} with tick {tick_e8}"),
                });
            }
            Ok(p)
        }
        PriceRule::HyperliquidPerp { sz_decimals } => {
            round_perp_price_e8(price_e8, sz_decimals, side == Side::Bid).map_err(|e| {
                Refusal::PriceRounding {
                    detail: e.to_string(),
                }
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn guard() -> FarFromMidGuard {
        FarFromMidGuard::new(DEFAULT_DISTANCE_BPS, Duration::from_secs(2), 50 * E8).unwrap()
    }

    fn fresh(clock: &MonotonicClock, bid: Option<i64>, ask: Option<i64>) -> Bbo {
        let (mono, wall) = clock.now_pair();
        Bbo {
            bid_e8: bid,
            ask_e8: ask,
            exchange_ts_ns: Some(wall),
            recv_mono_ns: mono,
        }
    }

    #[test]
    fn distance_below_the_floor_is_refused_at_construction() {
        assert_eq!(
            FarFromMidGuard::new(1_499, Duration::from_secs(2), E8),
            Err(Refusal::DistanceBelowFloor {
                distance_bps: 1_499,
                floor_bps: 1_500
            })
        );
        assert!(FarFromMidGuard::new(1_500, Duration::from_secs(2), E8).is_ok());
    }

    #[test]
    fn a_per_order_cap_outside_zero_to_the_ceiling_is_refused_at_construction() {
        let ceiling_e8 = MAX_ORDER_NOTIONAL_CEILING * E8;
        for cap_e8 in [0, -E8, ceiling_e8 + 1] {
            assert_eq!(
                FarFromMidGuard::new(DEFAULT_DISTANCE_BPS, Duration::from_secs(2), cap_e8),
                Err(Refusal::NotionalCapOutOfRange { cap_e8, ceiling_e8 })
            );
        }
        for cap_e8 in [1, ceiling_e8] {
            assert!(
                FarFromMidGuard::new(DEFAULT_DISTANCE_BPS, Duration::from_secs(2), cap_e8).is_ok()
            );
        }
    }

    #[test]
    fn missing_crossed_locked_and_non_positive_quotes_are_refused() {
        let c = MonotonicClock::new();
        let g = guard();
        assert_eq!(
            g.check_bbo(&fresh(&c, None, Some(101 * E8)), &c),
            Err(Refusal::BboMissingSide { side: Side::Bid })
        );
        assert_eq!(
            g.check_bbo(&fresh(&c, Some(100 * E8), None), &c),
            Err(Refusal::BboMissingSide { side: Side::Ask })
        );
        assert!(matches!(
            g.check_bbo(&fresh(&c, Some(101 * E8), Some(100 * E8)), &c),
            Err(Refusal::BboCrossed { .. })
        ));
        assert!(matches!(
            g.check_bbo(&fresh(&c, Some(100 * E8), Some(100 * E8)), &c),
            Err(Refusal::BboCrossed { .. })
        ));
        assert!(matches!(
            g.check_bbo(&fresh(&c, Some(0), Some(100 * E8)), &c),
            Err(Refusal::BboNonPositive { .. })
        ));
        assert_eq!(
            g.check_bbo(&fresh(&c, Some(100 * E8), Some(101 * E8)), &c),
            Ok((100 * E8, 101 * E8))
        );
    }

    #[test]
    fn stale_unstamped_and_future_quotes_are_refused() {
        let c = MonotonicClock::new();
        let g = guard();
        let mut b = fresh(&c, Some(100 * E8), Some(101 * E8));
        b.exchange_ts_ns = Some(b.exchange_ts_ns.unwrap() - 5_000_000_000);
        assert!(matches!(
            g.check_bbo(&b, &c),
            Err(Refusal::BboStale { age_ms: 5_000, .. })
        ));
        b.exchange_ts_ns = Some(c.now_pair().1 + 5_000_000_000);
        assert!(matches!(
            g.check_bbo(&b, &c),
            Err(Refusal::BboFromFuture { .. })
        ));
        b.exchange_ts_ns = None;
        assert_eq!(g.check_bbo(&b, &c), Err(Refusal::BboUnstamped));
    }

    #[test]
    fn a_quote_fetched_long_before_the_send_is_stale() {
        let c = MonotonicClock::new();
        std::thread::sleep(Duration::from_millis(30));
        let g = FarFromMidGuard::new(2_000, Duration::from_millis(10), E8).unwrap();
        let (_, wall) = c.now_pair();
        let b = Bbo {
            bid_e8: Some(100 * E8),
            ask_e8: Some(101 * E8),
            exchange_ts_ns: Some(wall),
            recv_mono_ns: 0,
        };
        assert!(matches!(
            g.check_bbo(&b, &c),
            Err(Refusal::BboFetchedTooLongAgo { .. })
        ));
    }

    #[test]
    fn prices_sit_beyond_the_distance_and_round_away_from_the_market() {
        let g = guard();
        let tick = PriceRule::Tick { tick_e8: 3 * E8 };
        // 20% below 100 = 80, rounded down to the 3.0 grid = 78.
        assert_eq!(g.price(Side::Bid, 100 * E8, 101 * E8, 0, tick), Ok(78 * E8));
        // 20% above 101 = 121.2, rounded up to the 3.0 grid = 123.
        assert_eq!(
            g.price(Side::Ask, 100 * E8, 101 * E8, 0, tick),
            Ok(123 * E8)
        );
        let hl = PriceRule::HyperliquidPerp { sz_decimals: 0 };
        let p = g
            .price(Side::Ask, 99_999 * E8, 100_001 * E8, 0, hl)
            .unwrap();
        assert_eq!(
            p,
            120_010 * E8,
            "5 significant figures, rounded up for a sell"
        );
    }

    #[test]
    fn the_floor_holds_at_exactly_fifteen_percent_and_fails_one_unit_closer() {
        let g = FarFromMidGuard::new(MIN_DISTANCE_BPS, Duration::from_secs(2), E8).unwrap();
        assert_eq!(g.verify(Side::Bid, 85 * E8, 100 * E8, 101 * E8), Ok(()));
        assert!(matches!(
            g.verify(Side::Bid, 85 * E8 + 1, 100 * E8, 101 * E8),
            Err(Refusal::TooCloseToTouch { .. })
        ));
        let ask_floor = 101 * E8 * 115 / 100;
        assert_eq!(g.verify(Side::Ask, ask_floor, 100 * E8, 101 * E8), Ok(()));
        assert!(
            g.verify(Side::Ask, ask_floor - 1, 100 * E8, 101 * E8)
                .is_err()
        );
        assert!(g.verify(Side::Bid, 0, 100 * E8, 101 * E8).is_err());
    }

    #[test]
    fn notional_cap_and_unknown_notional_refuse() {
        let g = FarFromMidGuard::new(2_000, Duration::from_secs(2), 10 * E8).unwrap();
        let inst = Instrument {
            symbol: "X".into(),
            price_rule: PriceRule::Tick { tick_e8: 1 },
            min_qty_e8: E8,
            qty_step_e8: E8,
            base_per_unit_e8: E8,
            min_notional_e8: None,
        };
        assert_eq!(g.check_notional(&inst, 5 * E8, 2 * E8), Ok(10 * E8));
        assert!(matches!(
            g.check_notional(&inst, 5 * E8, 3 * E8),
            Err(Refusal::NotionalAboveCap { .. })
        ));
        assert_eq!(
            g.check_notional(&inst, i64::MAX, i64::MAX),
            Err(Refusal::NotionalUnknown)
        );
    }
}
