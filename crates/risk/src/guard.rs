use std::collections::{HashMap, VecDeque};

use mm_core::{
    Fill, OrderIntent, Price, Qty, RiskContext, RiskDecision, RiskGuard, RiskViolation, SCALE,
    Side, SymbolId, VenueId,
};
use thiserror::Error;
use tracing::{error, warn};

use crate::ledger::{PositionKey, PositionLedger, PositionState};
use crate::limits::{HaltPolicy, RiskConfigError, RiskLimits};

const SCALE_I128: i128 = SCALE as i128;
const BPS_DENOM: i128 = 10_000;

/// Fine-grained risk rejection reasons exposed by `HardRiskGuard::check_order_detailed`.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum DetailedRiskViolation {
    #[error("trading halted: {0}")]
    Halted(String),
    #[error("invalid order price or qty (price={price}, qty={qty})")]
    InvalidOrder { price: Price, qty: Qty },
    #[error("arithmetic overflow evaluating risk notional for price={price}, qty={qty}")]
    ArithmeticOverflow { price: Price, qty: Qty },
    #[error("daily loss {loss_e8} exceeds limit {max_loss_e8}; trading permanently latched halted")]
    DailyLossKillSwitch { loss_e8: i64, max_loss_e8: i64 },
    #[error("dead-man's switch tripped: heartbeat silent for {silent_ns}ns > {timeout_ns}ns")]
    DeadMansSwitchTripped { silent_ns: u64, timeout_ns: u64 },
    #[error("missing reference mid price for fat-finger check")]
    MissingReferencePrice,
    #[error("stale market data: age {age_ns}ns exceeds max {max_age_ns}ns")]
    StaleMarketData { age_ns: u64, max_age_ns: u64 },
    #[error(
        "fat-finger price {order_price} deviates {deviation_bps} bps from reference {reference_mid} (max {max_bps} bps)"
    )]
    FatFinger {
        order_price: Price,
        reference_mid: Price,
        deviation_bps: i64,
        max_bps: i64,
    },
    #[error("order notional {notional_e8} exceeds max {max_e8}")]
    MaxOrderNotionalExceeded { notional_e8: i128, max_e8: i128 },
    #[error("projected symbol net notional {projected_e8} exceeds max {max_e8}")]
    MaxSymbolPositionNotionalExceeded { projected_e8: i128, max_e8: i128 },
    #[error("projected portfolio gross notional {projected_e8} exceeds max {max_e8}")]
    MaxPortfolioGrossNotionalExceeded { projected_e8: i128, max_e8: i128 },
    #[error("projected portfolio net notional {projected_e8} exceeds max {max_e8}")]
    MaxPortfolioNetNotionalExceeded { projected_e8: i128, max_e8: i128 },
    #[error("order rate {orders_in_window} in {window_ns}ns exceeds limit {max_per_window}")]
    MaxOrderRateExceeded {
        orders_in_window: u32,
        max_per_window: u32,
        window_ns: u64,
    },
}

impl DetailedRiskViolation {
    /// Converts to the workspace-level `mm_core::RiskViolation`.
    pub fn to_core_violation(&self) -> RiskViolation {
        match self {
            Self::Halted(reason) => RiskViolation::Halted(reason.clone()),
            Self::DeadMansSwitchTripped {
                silent_ns,
                timeout_ns,
            } => RiskViolation::Halted(format!(
                "dead-man's switch tripped ({silent_ns}ns > {timeout_ns}ns)"
            )),
            Self::InvalidOrder { price, qty } | Self::ArithmeticOverflow { price, qty } => {
                RiskViolation::InvalidOrder {
                    price: *price,
                    qty: *qty,
                }
            }
            Self::DailyLossKillSwitch {
                loss_e8,
                max_loss_e8,
            } => RiskViolation::MaxDailyLossExceeded {
                loss_e8: *loss_e8,
                max_loss_e8: *max_loss_e8,
            },
            Self::MissingReferencePrice | Self::StaleMarketData { .. } => {
                RiskViolation::MissingReferencePrice
            }
            Self::FatFinger {
                order_price,
                reference_mid,
                deviation_bps,
                max_bps,
            } => RiskViolation::FatFinger {
                order_price: *order_price,
                reference_mid: *reference_mid,
                deviation_bps: *deviation_bps,
                max_bps: *max_bps,
            },
            Self::MaxOrderNotionalExceeded {
                notional_e8,
                max_e8,
            } => RiskViolation::MaxOrderNotionalExceeded {
                notional_e8: *notional_e8,
                max_e8: *max_e8,
            },
            Self::MaxSymbolPositionNotionalExceeded {
                projected_e8,
                max_e8,
            }
            | Self::MaxPortfolioGrossNotionalExceeded {
                projected_e8,
                max_e8,
            }
            | Self::MaxPortfolioNetNotionalExceeded {
                projected_e8,
                max_e8,
            } => RiskViolation::MaxPositionNotionalExceeded {
                projected_e8: *projected_e8,
                max_e8: *max_e8,
            },
            Self::MaxOrderRateExceeded {
                orders_in_window,
                max_per_window,
                ..
            } => RiskViolation::MaxOrderRateExceeded {
                orders_in_window: *orders_in_window,
                max_per_sec: *max_per_window,
            },
        }
    }
}

/// Decision returned by `HardRiskGuard::check_order_detailed`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DetailedRiskDecision {
    Allow,
    Reject {
        violation: DetailedRiskViolation,
        /// `true` when the caller/gateway MUST immediately dispatch `cancel_all`.
        requires_cancel_all: bool,
    },
}

impl DetailedRiskDecision {
    #[inline]
    pub fn is_allowed(&self) -> bool {
        matches!(self, Self::Allow)
    }

    #[inline]
    pub fn requires_cancel_all(&self) -> bool {
        matches!(
            self,
            Self::Reject {
                requires_cancel_all: true,
                ..
            }
        )
    }

    pub fn into_core_decision(self) -> RiskDecision {
        match self {
            Self::Allow => RiskDecision::Allow,
            Self::Reject { violation, .. } => RiskDecision::Reject(violation.to_core_violation()),
        }
    }
}

/// Fail-closed, integer fixed-point (`i64`/`i128` at `1e-8` scale) hard risk safety boundary.
///
/// Once halted by a kill-switch (daily loss or dead-man's switch) or manual `halt()`,
/// the guard stays permanently latched until an explicit `operator_reset_halt` call.
pub struct HardRiskGuard {
    limits: RiskLimits,
    halted_reason: Option<String>,
    daily_loss_latched: bool,
    cancel_all_required: bool,
    recent_order_ts_ns: VecDeque<u64>,
    ledger: PositionLedger,
    daily_pnl_baseline_e8: i128,
    realized_fees_e8: i64,
    last_market_data_mono_ns: HashMap<PositionKey, u64>,
    last_heartbeat_mono_ns: Option<u64>,
}

impl HardRiskGuard {
    /// Constructs a validated `HardRiskGuard`, failing loudly if any limit is out of range.
    pub fn try_new(limits: RiskLimits) -> Result<Self, RiskConfigError> {
        limits.validate()?;
        Ok(Self::from_validated_limits(limits))
    }

    /// Constructs a `HardRiskGuard`. If `limits` fail validation, the guard fails closed by
    /// starting permanently halted rather than running with invalid caps.
    pub fn new(limits: RiskLimits) -> Self {
        match limits.validate() {
            Ok(()) => Self::from_validated_limits(limits),
            Err(err) => {
                error!(error = %err, "HardRiskGuard constructed with invalid limits; starting halted");
                let mut guard = Self::from_validated_limits(limits);
                guard.halted_reason = Some(format!("invalid risk limits: {err}"));
                guard.cancel_all_required = true;
                guard
            }
        }
    }

    fn from_validated_limits(limits: RiskLimits) -> Self {
        let cap = (limits.max_orders_per_window as usize)
            .min(65_536)
            .saturating_add(1);
        Self {
            limits,
            halted_reason: None,
            daily_loss_latched: false,
            cancel_all_required: false,
            recent_order_ts_ns: VecDeque::with_capacity(cap),
            ledger: PositionLedger::new(),
            daily_pnl_baseline_e8: 0,
            realized_fees_e8: 0,
            last_market_data_mono_ns: HashMap::new(),
            last_heartbeat_mono_ns: None,
        }
    }

    #[inline]
    pub fn limits(&self) -> &RiskLimits {
        &self.limits
    }

    #[inline]
    pub fn ledger(&self) -> &PositionLedger {
        &self.ledger
    }

    #[inline]
    pub fn ledger_mut(&mut self) -> &mut PositionLedger {
        &mut self.ledger
    }

    #[inline]
    pub fn halted_reason(&self) -> Option<&str> {
        self.halted_reason.as_deref()
    }

    #[inline]
    pub fn is_daily_loss_latched(&self) -> bool {
        self.daily_loss_latched
    }

    #[inline]
    pub fn requires_cancel_all(&self) -> bool {
        self.cancel_all_required
    }

    #[inline]
    pub fn realized_fees_e8(&self) -> i64 {
        self.realized_fees_e8
    }

    #[inline]
    pub fn last_heartbeat_mono_ns(&self) -> Option<u64> {
        self.last_heartbeat_mono_ns
    }

    #[inline]
    pub fn last_market_data_mono_ns(&self, venue: VenueId, symbol: SymbolId) -> Option<u64> {
        self.last_market_data_mono_ns
            .get(&PositionKey::new(venue, symbol))
            .copied()
    }

    /// Records a liveness heartbeat (e.g. feed tick or venue pong) at monotonic timestamp `now_mono_ns`.
    pub fn record_heartbeat(&mut self, now_mono_ns: u64) {
        self.last_heartbeat_mono_ns = Some(
            self.last_heartbeat_mono_ns
                .map_or(now_mono_ns, |prev| prev.max(now_mono_ns)),
        );
    }

    /// Records fresh market data for `(venue, symbol)`, updating its mark price, freshness timestamp,
    /// and global dead-man's switch heartbeat.
    pub fn record_market_data(
        &mut self,
        venue: VenueId,
        symbol: SymbolId,
        reference_mid: Price,
        now_mono_ns: u64,
    ) {
        self.record_heartbeat(now_mono_ns);
        if reference_mid.is_positive() {
            self.ledger.update_mark_price(venue, symbol, reference_mid);
            let key = PositionKey::new(venue, symbol);
            self.last_market_data_mono_ns
                .entry(key)
                .and_modify(|ts| *ts = (*ts).max(now_mono_ns))
                .or_insert(now_mono_ns);
        }
    }

    /// Dead-man's switch check. Returns `true` (requiring immediate `cancel_all`) if no heartbeat
    /// has ever been observed or if silence exceeds `limits.heartbeat_timeout_ns`.
    /// When tripped, latches the guard halted.
    pub fn check_dead_mans_switch(&mut self, now_mono_ns: u64) -> bool {
        let Some(last_hb) = self.last_heartbeat_mono_ns else {
            let reason = format!(
                "dead-man's switch tripped: no heartbeat recorded before {now_mono_ns}ns"
            );
            self.latch_halt(reason);
            return true;
        };
        let silent_ns = now_mono_ns.saturating_sub(last_hb);
        if silent_ns > self.limits.heartbeat_timeout_ns {
            let reason = format!(
                "dead-man's switch tripped: heartbeat silent for {silent_ns}ns > {}ns",
                self.limits.heartbeat_timeout_ns
            );
            self.latch_halt(reason);
            return true;
        }
        false
    }

    /// Explicit operator reset of the halt and daily-loss kill-switch latches.
    ///
    /// If `reset_daily_pnl_baseline` is `true`, snapshots current ledger net PnL as the new daily
    /// baseline so an acknowledged historical loss does not immediately re-trip the kill-switch.
    pub fn operator_reset_halt(&mut self, operator_reason: &str, reset_daily_pnl_baseline: bool) {
        warn!(
            operator_reason = operator_reason,
            previous_halt = ?self.halted_reason,
            reset_daily_pnl_baseline = reset_daily_pnl_baseline,
            "operator explicitly reset HardRiskGuard halt latch"
        );
        self.halted_reason = None;
        self.daily_loss_latched = false;
        self.cancel_all_required = false;
        if reset_daily_pnl_baseline {
            self.daily_pnl_baseline_e8 = self.ledger.total_net_pnl_e8();
        }
    }

    /// Builds a `RiskContext` snapshot from this guard's internal ledger for `(venue, symbol)`.
    pub fn risk_context_for(
        &self,
        venue: VenueId,
        symbol: SymbolId,
        now_mono_ns: u64,
    ) -> RiskContext {
        let state = self.ledger.position(venue, symbol);
        let position_qty = state.map_or(Qty::ZERO, PositionState::qty);
        let reference_mid = state.map_or(Price::ZERO, PositionState::mark_price);
        let daily_pnl_i128 = self.ledger_daily_pnl_e8();
        let daily_pnl_e8 = daily_pnl_i128.clamp(i64::MIN as i128, i64::MAX as i128) as i64;
        RiskContext {
            position_qty,
            reference_mid,
            daily_pnl_e8,
            now_mono_ns,
        }
    }

    /// Evaluates every hard pre-trade invariant in fixed-point integer arithmetic (`i64`/`i128`).
    pub fn check_order_detailed(
        &mut self,
        intent: &OrderIntent,
        ctx: &RiskContext,
    ) -> DetailedRiskDecision {
        // 0. Basic sanity: price and qty must be strictly positive.
        if !intent.price.is_positive() || !intent.qty.is_positive() {
            return DetailedRiskDecision::Reject {
                violation: DetailedRiskViolation::InvalidOrder {
                    price: intent.price,
                    qty: intent.qty,
                },
                requires_cancel_all: self.cancel_all_required,
            };
        }

        let key = PositionKey::new(intent.venue, intent.symbol);
        let current_instrument_pos = self.effective_instrument_pos_e8(key, ctx);
        let signed_delta = match intent.side {
            Side::Bid => intent.qty.raw() as i128,
            Side::Ask => -(intent.qty.raw() as i128),
        };
        let projected_instrument_pos = current_instrument_pos.saturating_add(signed_delta);
        let reduces_instrument_pos_without_flip = current_instrument_pos != 0
            && projected_instrument_pos.abs() < current_instrument_pos.abs()
            && (projected_instrument_pos == 0
                || projected_instrument_pos.signum() == current_instrument_pos.signum());

        // 1. Halt latch check (manual halt, daily loss latch, or dead-man's switch).
        if let Some(reason) = &self.halted_reason {
            let allow_unwind = self.limits.halt_policy == HaltPolicy::AllowReduceOnly
                && intent.reduce_only
                && reduces_instrument_pos_without_flip;
            if !allow_unwind {
                return DetailedRiskDecision::Reject {
                    violation: DetailedRiskViolation::Halted(reason.clone()),
                    requires_cancel_all: true,
                };
            }
        }

        // 2. Dead-man's switch check (if any heartbeat was ever recorded, verify it has not timed out).
        if let Some(last_hb) = self.last_heartbeat_mono_ns {
            let silent_ns = ctx.now_mono_ns.saturating_sub(last_hb);
            if silent_ns > self.limits.heartbeat_timeout_ns {
                let reason = format!(
                    "dead-man's switch tripped: heartbeat silent for {silent_ns}ns > {}ns",
                    self.limits.heartbeat_timeout_ns
                );
                self.latch_halt(reason);
                return DetailedRiskDecision::Reject {
                    violation: DetailedRiskViolation::DeadMansSwitchTripped {
                        silent_ns,
                        timeout_ns: self.limits.heartbeat_timeout_ns,
                    },
                    requires_cancel_all: true,
                };
            }
        }

        // 3. Daily realized + unrealized loss kill-switch (permanently latches halted on breach).
        let ledger_daily_pnl = self
            .ledger_daily_pnl_e8()
            .clamp(i64::MIN as i128, i64::MAX as i128) as i64;
        let effective_daily_pnl = ctx.daily_pnl_e8.min(ledger_daily_pnl);
        if effective_daily_pnl < -self.limits.max_daily_loss_e8 {
            let loss_e8 = effective_daily_pnl.saturating_neg();
            if !self.daily_loss_latched {
                self.daily_loss_latched = true;
                self.latch_halt(format!(
                    "daily loss {loss_e8} exceeded limit {}",
                    self.limits.max_daily_loss_e8
                ));
            }
            let allow_unwind = self.limits.halt_policy == HaltPolicy::AllowReduceOnly
                && intent.reduce_only
                && reduces_instrument_pos_without_flip;
            if !allow_unwind {
                return DetailedRiskDecision::Reject {
                    violation: DetailedRiskViolation::DailyLossKillSwitch {
                        loss_e8,
                        max_loss_e8: self.limits.max_daily_loss_e8,
                    },
                    requires_cancel_all: true,
                };
            }
        }

        // 4. Fat-finger price collar + reference mid freshness check (fail closed).
        if !ctx.reference_mid.is_positive() {
            return DetailedRiskDecision::Reject {
                violation: DetailedRiskViolation::MissingReferencePrice,
                requires_cancel_all: false,
            };
        }
        let Some(last_md_ts) = self.last_market_data_mono_ns.get(&key).copied() else {
            return DetailedRiskDecision::Reject {
                violation: DetailedRiskViolation::MissingReferencePrice,
                requires_cancel_all: false,
            };
        };
        let md_age_ns = ctx.now_mono_ns.saturating_sub(last_md_ts);
        if md_age_ns > self.limits.max_market_data_age_ns {
            return DetailedRiskDecision::Reject {
                violation: DetailedRiskViolation::StaleMarketData {
                    age_ns: md_age_ns,
                    max_age_ns: self.limits.max_market_data_age_ns,
                },
                requires_cancel_all: false,
            };
        }

        let ref_mid_i128 = ctx.reference_mid.raw() as i128;
        let price_diff = (intent.price.raw() as i128 - ref_mid_i128).abs();
        let Some(lhs_bps) = price_diff.checked_mul(BPS_DENOM) else {
            return DetailedRiskDecision::Reject {
                violation: DetailedRiskViolation::ArithmeticOverflow {
                    price: intent.price,
                    qty: intent.qty,
                },
                requires_cancel_all: false,
            };
        };
        let Some(rhs_bps) = (self.limits.max_price_deviation_bps as i128).checked_mul(ref_mid_i128)
        else {
            return DetailedRiskDecision::Reject {
                violation: DetailedRiskViolation::ArithmeticOverflow {
                    price: intent.price,
                    qty: intent.qty,
                },
                requires_cancel_all: false,
            };
        };
        if lhs_bps > rhs_bps {
            // Ceiling division so reported deviation_bps is strictly > max_price_deviation_bps.
            let dev_bps = lhs_bps
                .saturating_add(ref_mid_i128 - 1)
                .checked_div(ref_mid_i128)
                .unwrap_or(i128::MAX)
                .min(i64::MAX as i128) as i64;
            return DetailedRiskDecision::Reject {
                violation: DetailedRiskViolation::FatFinger {
                    order_price: intent.price,
                    reference_mid: ctx.reference_mid,
                    deviation_bps: dev_bps,
                    max_bps: self.limits.max_price_deviation_bps,
                },
                requires_cancel_all: false,
            };
        }

        // 5. Per-order notional cap (exact i128 without overflow).
        let Some(order_notional_e8) = checked_notional_e8(intent.qty.raw() as i128, intent.price.raw() as i128)
        else {
            return DetailedRiskDecision::Reject {
                violation: DetailedRiskViolation::ArithmeticOverflow {
                    price: intent.price,
                    qty: intent.qty,
                },
                requires_cancel_all: false,
            };
        };
        if order_notional_e8 > self.limits.max_order_notional_e8 {
            return DetailedRiskDecision::Reject {
                violation: DetailedRiskViolation::MaxOrderNotionalExceeded {
                    notional_e8: order_notional_e8,
                    max_e8: self.limits.max_order_notional_e8,
                },
                requires_cancel_all: false,
            };
        }

        // 6. Per-symbol net position cap (allows strictly risk-reducing orders even at/over cap).
        let mut other_venues_symbol_qty = 0i128;
        for (pos_key, state) in self.ledger.positions() {
            if pos_key.symbol == intent.symbol && pos_key.venue != intent.venue {
                other_venues_symbol_qty = other_venues_symbol_qty.saturating_add(state.qty_e8);
            }
        }
        let current_symbol_net_qty = other_venues_symbol_qty.saturating_add(current_instrument_pos);
        let projected_symbol_net_qty = current_symbol_net_qty.saturating_add(signed_delta);
        let reduces_symbol_net = projected_symbol_net_qty.abs() < current_symbol_net_qty.abs();

        if !reduces_symbol_net {
            let Some(projected_symbol_notional) =
                checked_notional_e8(projected_symbol_net_qty, ref_mid_i128)
            else {
                return DetailedRiskDecision::Reject {
                    violation: DetailedRiskViolation::ArithmeticOverflow {
                        price: ctx.reference_mid,
                        qty: intent.qty,
                    },
                    requires_cancel_all: false,
                };
            };
            if projected_symbol_notional > self.limits.max_symbol_position_notional_e8 {
                return DetailedRiskDecision::Reject {
                    violation: DetailedRiskViolation::MaxSymbolPositionNotionalExceeded {
                        projected_e8: projected_symbol_notional,
                        max_e8: self.limits.max_symbol_position_notional_e8,
                    },
                    requires_cancel_all: false,
                };
            }
        }

        // 7. Portfolio-wide gross AND net notional caps across all venues & symbols.
        let mut other_gross = 0i128;
        let mut other_signed_net = 0i128;
        for (pos_key, state) in self.ledger.positions() {
            if pos_key == key {
                continue;
            }
            let Some(signed_n) = state.signed_notional_e8() else {
                return DetailedRiskDecision::Reject {
                    violation: DetailedRiskViolation::ArithmeticOverflow {
                        price: ctx.reference_mid,
                        qty: intent.qty,
                    },
                    requires_cancel_all: false,
                };
            };
            let Some(abs_n) = signed_n.checked_abs() else {
                return DetailedRiskDecision::Reject {
                    violation: DetailedRiskViolation::ArithmeticOverflow {
                        price: ctx.reference_mid,
                        qty: intent.qty,
                    },
                    requires_cancel_all: false,
                };
            };
            let Some(next_gross) = other_gross.checked_add(abs_n) else {
                return DetailedRiskDecision::Reject {
                    violation: DetailedRiskViolation::ArithmeticOverflow {
                        price: ctx.reference_mid,
                        qty: intent.qty,
                    },
                    requires_cancel_all: false,
                };
            };
            let Some(next_signed) = other_signed_net.checked_add(signed_n) else {
                return DetailedRiskDecision::Reject {
                    violation: DetailedRiskViolation::ArithmeticOverflow {
                        price: ctx.reference_mid,
                        qty: intent.qty,
                    },
                    requires_cancel_all: false,
                };
            };
            other_gross = next_gross;
            other_signed_net = next_signed;
        }

        let Some(cur_inst_signed) = checked_signed_notional_e8(current_instrument_pos, ref_mid_i128)
        else {
            return DetailedRiskDecision::Reject {
                violation: DetailedRiskViolation::ArithmeticOverflow {
                    price: ctx.reference_mid,
                    qty: intent.qty,
                },
                requires_cancel_all: false,
            };
        };
        let Some(proj_inst_signed) =
            checked_signed_notional_e8(projected_instrument_pos, ref_mid_i128)
        else {
            return DetailedRiskDecision::Reject {
                violation: DetailedRiskViolation::ArithmeticOverflow {
                    price: ctx.reference_mid,
                    qty: intent.qty,
                },
                requires_cancel_all: false,
            };
        };

        let Some(cur_gross) = cur_inst_signed
            .checked_abs()
            .and_then(|a| other_gross.checked_add(a))
        else {
            return DetailedRiskDecision::Reject {
                violation: DetailedRiskViolation::ArithmeticOverflow {
                    price: ctx.reference_mid,
                    qty: intent.qty,
                },
                requires_cancel_all: false,
            };
        };
        let Some(proj_gross) = proj_inst_signed
            .checked_abs()
            .and_then(|a| other_gross.checked_add(a))
        else {
            return DetailedRiskDecision::Reject {
                violation: DetailedRiskViolation::ArithmeticOverflow {
                    price: ctx.reference_mid,
                    qty: intent.qty,
                },
                requires_cancel_all: false,
            };
        };

        if proj_gross > self.limits.max_portfolio_gross_notional_e8 && proj_gross >= cur_gross {
            return DetailedRiskDecision::Reject {
                violation: DetailedRiskViolation::MaxPortfolioGrossNotionalExceeded {
                    projected_e8: proj_gross,
                    max_e8: self.limits.max_portfolio_gross_notional_e8,
                },
                requires_cancel_all: false,
            };
        }

        let Some(cur_net) = other_signed_net
            .checked_add(cur_inst_signed)
            .and_then(i128::checked_abs)
        else {
            return DetailedRiskDecision::Reject {
                violation: DetailedRiskViolation::ArithmeticOverflow {
                    price: ctx.reference_mid,
                    qty: intent.qty,
                },
                requires_cancel_all: false,
            };
        };
        let Some(proj_net) = other_signed_net
            .checked_add(proj_inst_signed)
            .and_then(i128::checked_abs)
        else {
            return DetailedRiskDecision::Reject {
                violation: DetailedRiskViolation::ArithmeticOverflow {
                    price: ctx.reference_mid,
                    qty: intent.qty,
                },
                requires_cancel_all: false,
            };
        };

        if proj_net > self.limits.max_portfolio_net_notional_e8 && proj_net >= cur_net {
            return DetailedRiskDecision::Reject {
                violation: DetailedRiskViolation::MaxPortfolioNetNotionalExceeded {
                    projected_e8: proj_net,
                    max_e8: self.limits.max_portfolio_net_notional_e8,
                },
                requires_cancel_all: false,
            };
        }

        // 8. Sliding-window monotonic order rate limiter.
        self.prune_order_window(ctx.now_mono_ns);
        let in_window = self.recent_order_ts_ns.len() as u32;
        if in_window >= self.limits.max_orders_per_window {
            return DetailedRiskDecision::Reject {
                violation: DetailedRiskViolation::MaxOrderRateExceeded {
                    orders_in_window: in_window,
                    max_per_window: self.limits.max_orders_per_window,
                    window_ns: self.limits.rate_window_ns,
                },
                requires_cancel_all: false,
            };
        }
        self.recent_order_ts_ns.push_back(ctx.now_mono_ns);

        DetailedRiskDecision::Allow
    }

    fn effective_instrument_pos_e8(&self, key: PositionKey, ctx: &RiskContext) -> i128 {
        if ctx.position_qty.raw() != 0 {
            ctx.position_qty.raw() as i128
        } else {
            self.ledger
                .position(key.venue, key.symbol)
                .map_or(0, |s| s.qty_e8)
        }
    }

    fn ledger_daily_pnl_e8(&self) -> i128 {
        self.ledger
            .total_net_pnl_e8()
            .saturating_sub(self.daily_pnl_baseline_e8)
    }

    fn latch_halt(&mut self, reason: String) {
        error!(reason = %reason, "HardRiskGuard latched HALTED");
        self.halted_reason = Some(reason);
        self.cancel_all_required = true;
    }

    fn prune_order_window(&mut self, now_mono_ns: u64) {
        let cutoff = now_mono_ns.saturating_sub(self.limits.rate_window_ns);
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
        self.check_order_detailed(intent, ctx).into_core_decision()
    }

    fn on_fill(&mut self, fill: &Fill) {
        self.realized_fees_e8 = self.realized_fees_e8.saturating_add(fill.fee_e8);
        self.ledger.apply_fill(fill);
    }

    fn is_halted(&self) -> bool {
        self.halted_reason.is_some()
    }

    fn halt(&mut self, reason: String) {
        self.latch_halt(reason);
    }
}

#[inline]
fn checked_signed_notional_e8(qty_e8: i128, price_e8: i128) -> Option<i128> {
    Some(qty_e8.checked_mul(price_e8)? / SCALE_I128)
}

#[inline]
fn checked_notional_e8(qty_e8: i128, price_e8: i128) -> Option<i128> {
    checked_signed_notional_e8(qty_e8, price_e8)?.checked_abs()
}
