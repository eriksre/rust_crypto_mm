use std::collections::VecDeque;

use mm_core::{
    Fill, OrderIntent, Price, Qty, RiskContext, RiskDecision, RiskGuard, RiskViolation, SCALE, Side,
};
use serde::{Deserialize, Serialize};

const ONE_SEC_NS: u64 = 1_000_000_000;

/// Hard pre-trade risk limits expressed in fixed-point `1e-8` integer units.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RiskLimits {
    /// Maximum single-order notional in quote `1e-8` units.
    pub max_order_notional_e8: i128,
    /// Maximum absolute post-trade position notional in quote `1e-8` units.
    pub max_position_notional_e8: i128,
    /// Maximum daily loss magnitude (positive number, e.g. `250 * SCALE` = $250 loss cap).
    pub max_daily_loss_e8: i64,
    /// Maximum accepted orders per rolling 1-second monotonic window.
    pub max_orders_per_sec: u32,
    /// Maximum allowed deviation from `reference_mid` in integer basis points (e.g. `150` = 1.50%).
    pub fat_finger_bps: i64,
}

impl Default for RiskLimits {
    fn default() -> Self {
        Self {
            max_order_notional_e8: 500 * SCALE as i128,
            max_position_notional_e8: 2_000 * SCALE as i128,
            max_daily_loss_e8: 250 * SCALE,
            max_orders_per_sec: 20,
            fat_finger_bps: 150,
        }
    }
}

/// Fail-closed pre-trade and runtime risk guard.
pub struct HardRiskGuard {
    limits: RiskLimits,
    halted_reason: Option<String>,
    recent_order_ts_ns: VecDeque<u64>,
    realized_fees_e8: i64,
}

impl HardRiskGuard {
    pub fn new(limits: RiskLimits) -> Self {
        let cap = (limits.max_orders_per_sec as usize).saturating_add(1);
        Self {
            limits,
            halted_reason: None,
            recent_order_ts_ns: VecDeque::with_capacity(cap),
            realized_fees_e8: 0,
        }
    }

    pub fn limits(&self) -> &RiskLimits {
        &self.limits
    }

    pub fn halted_reason(&self) -> Option<&str> {
        self.halted_reason.as_deref()
    }

    pub fn realized_fees_e8(&self) -> i64 {
        self.realized_fees_e8
    }

    fn prune_order_window(&mut self, now_mono_ns: u64) {
        let cutoff = now_mono_ns.saturating_sub(ONE_SEC_NS);
        while let Some(&front) = self.recent_order_ts_ns.front() {
            if front <= cutoff {
                self.recent_order_ts_ns.pop_front();
            } else {
                break;
            }
        }
    }
}

impl RiskGuard for HardRiskGuard {
    fn check_order(&mut self, intent: &OrderIntent, ctx: &RiskContext) -> RiskDecision {
        if let Some(reason) = &self.halted_reason {
            return RiskDecision::Reject(RiskViolation::Halted(reason.clone()));
        }

        if !intent.price.is_positive() || !intent.qty.is_positive() {
            return RiskDecision::Reject(RiskViolation::InvalidOrder {
                price: intent.price,
                qty: intent.qty,
            });
        }

        // 1. Daily loss limit check (halts automatically on breach).
        if ctx.daily_pnl_e8 < -self.limits.max_daily_loss_e8 {
            let loss_e8 = ctx.daily_pnl_e8.saturating_neg();
            self.halt(format!(
                "daily loss {loss_e8} exceeded limit {}",
                self.limits.max_daily_loss_e8
            ));
            return RiskDecision::Reject(RiskViolation::MaxDailyLossExceeded {
                loss_e8,
                max_loss_e8: self.limits.max_daily_loss_e8,
            });
        }

        // 2. Fat-finger check against reference mid price (integer bps math, no floats).
        if self.limits.fat_finger_bps > 0 {
            if !ctx.reference_mid.is_positive() {
                return RiskDecision::Reject(RiskViolation::MissingReferencePrice);
            }
            let diff = (intent.price.raw() as i128 - ctx.reference_mid.raw() as i128).abs();
            let dev_bps = ((diff * 10_000) / ctx.reference_mid.raw() as i128) as i64;
            if dev_bps > self.limits.fat_finger_bps {
                return RiskDecision::Reject(RiskViolation::FatFinger {
                    order_price: intent.price,
                    reference_mid: ctx.reference_mid,
                    deviation_bps: dev_bps,
                    max_bps: self.limits.fat_finger_bps,
                });
            }
        }

        // 3. Single-order notional check.
        let Some(order_notional_e8) = intent.qty.notional_e8(intent.price) else {
            return RiskDecision::Reject(RiskViolation::InvalidOrder {
                price: intent.price,
                qty: intent.qty,
            });
        };
        if order_notional_e8 > self.limits.max_order_notional_e8 {
            return RiskDecision::Reject(RiskViolation::MaxOrderNotionalExceeded {
                notional_e8: order_notional_e8,
                max_e8: self.limits.max_order_notional_e8,
            });
        }

        // 4. Projected position notional check (reduce-only orders that reduce exposure are allowed).
        let signed_delta = match intent.side {
            Side::Bid => intent.qty.raw(),
            Side::Ask => -intent.qty.raw(),
        };
        let current_pos = ctx.position_qty.raw();
        let projected_pos = current_pos.saturating_add(signed_delta);
        let reduces_exposure = projected_pos.abs() < current_pos.abs();
        if !reduces_exposure {
            let ref_px = if ctx.reference_mid.is_positive() {
                ctx.reference_mid
            } else {
                intent.price
            };
            let Some(projected_notional_e8) = Qty::from_raw(projected_pos).notional_e8(ref_px)
            else {
                return RiskDecision::Reject(RiskViolation::InvalidOrder {
                    price: ref_px,
                    qty: Qty::from_raw(projected_pos),
                });
            };
            if projected_notional_e8 > self.limits.max_position_notional_e8 {
                return RiskDecision::Reject(RiskViolation::MaxPositionNotionalExceeded {
                    projected_e8: projected_notional_e8,
                    max_e8: self.limits.max_position_notional_e8,
                });
            }
        }

        // 5. Rolling 1-second order rate check.
        self.prune_order_window(ctx.now_mono_ns);
        let in_window = self.recent_order_ts_ns.len() as u32;
        if in_window >= self.limits.max_orders_per_sec {
            return RiskDecision::Reject(RiskViolation::MaxOrderRateExceeded {
                orders_in_window: in_window,
                max_per_sec: self.limits.max_orders_per_sec,
            });
        }
        self.recent_order_ts_ns.push_back(ctx.now_mono_ns);

        let _ = Price::ZERO; // keep Price import clean if needed
        RiskDecision::Allow
    }

    fn on_fill(&mut self, fill: &Fill) {
        self.realized_fees_e8 = self.realized_fees_e8.saturating_add(fill.fee_e8);
    }

    fn is_halted(&self) -> bool {
        self.halted_reason.is_some()
    }

    fn halt(&mut self, reason: String) {
        self.halted_reason = Some(reason);
    }
}
