use std::collections::{HashMap, VecDeque};
use std::fmt;

use mm_core::{Fill, Side, SymbolId, VenueId};
use serde::{Deserialize, Serialize};
use thiserror::Error;

const SCALE_I128: i128 = 100_000_000;
const BPS_SCALE: f64 = 10_000.0;
const SECONDS_PER_YEAR: f64 = 365.25 * 86_400.0;
const DEFAULT_PURGE_GAP_NS: i64 = 300_000_000_000; // 5 minutes (matches max markout horizon)

/// Errors produced when validating walk-forward configuration or evaluating empty/invalid inputs.
#[derive(Debug, Error, Clone, PartialEq)]
pub enum WalkForwardError {
    #[error("split ratios must be finite, strictly positive, and sum to 1.0 (got sum={0})")]
    InvalidSplitRatios(f64),
    #[error("purge_gap_ns must be >= 0 (got {0})")]
    NegativePurgeGap(i64),
    #[error("initial_equity_e8 must be > 0 (got {0})")]
    InvalidInitialEquity(i128),
    #[error("at least one trade or equity point is required")]
    EmptyInput,
    #[error("time span ({span_ns}ns) is too short for purge_gap_ns ({purge_gap_ns}ns)")]
    PurgeGapExceedsSplit { span_ns: i64, purge_gap_ns: i64 },
}

/// Time-stamped equity observation in exact `1e-8` quote units.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct EquityPoint {
    pub ts_ns: i64,
    pub equity_e8: i128,
}

/// Realized trade record with exact integer money accounting (`1e-8` quote units).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TradeRecord {
    pub entry_ts_ns: i64,
    pub exit_ts_ns: i64,
    pub venue: VenueId,
    pub symbol: SymbolId,
    pub side: Side,
    /// Total executed turnover notional in quote-currency `1e-8` units (strictly positive).
    pub notional_e8: i128,
    /// Gross PnL before fees in quote-currency `1e-8` units (signed).
    pub gross_pnl_e8: i128,
    /// Fee paid (`>0`) or maker rebate received (`<0`) in quote-currency `1e-8` units.
    pub fee_e8: i128,
    /// Number of execution fills contributing to this trade (typically `1` or `2`).
    pub fill_count: u64,
}

impl TradeRecord {
    #[inline]
    pub const fn net_pnl_e8(&self) -> i128 {
        self.gross_pnl_e8 - self.fee_e8
    }

    #[inline]
    pub const fn hold_time_ns(&self) -> i64 {
        self.exit_ts_ns.saturating_sub(self.entry_ts_ns)
    }

    #[inline]
    pub fn net_return_bps(&self) -> f64 {
        if self.notional_e8 > 0 {
            (self.net_pnl_e8() as f64 / self.notional_e8 as f64) * BPS_SCALE
        } else {
            0.0
        }
    }
}

#[derive(Debug, Clone)]
struct OpenLot {
    ts_ns: i64,
    side: Side,
    orig_qty_e8: i128,
    rem_qty_e8: i128,
    price_e8: i128,
    orig_fee_e8: i128,
}

/// Matches a chronological sequence of [`Fill`]s into realized round-trip [`TradeRecord`]s using
/// exact integer FIFO lot matching per `(VenueId, SymbolId)`.
pub fn trades_from_fills(fills: &[Fill]) -> Vec<TradeRecord> {
    let mut ordered: Vec<&Fill> = fills.iter().collect();
    ordered.sort_by_key(|f| f.fill_wall_ns);

    let mut open_lots: HashMap<(VenueId, SymbolId), VecDeque<OpenLot>> = HashMap::new();
    let mut trades = Vec::new();

    for fill in ordered {
        let abs_qty = (fill.qty.raw() as i128).abs();
        let px = fill.price.raw() as i128;
        if abs_qty == 0 || px <= 0 {
            continue;
        }
        let key = (fill.venue, fill.symbol);
        let queue = open_lots.entry(key).or_default();
        let mut remaining = abs_qty;

        while remaining > 0 {
            let matches_front = queue.front().is_some_and(|lot| lot.side != fill.side);
            if !matches_front {
                break;
            }
            let Some(front) = queue.front_mut() else {
                break;
            };
            let matched = remaining.min(front.rem_qty_e8);
            let entry_fee = (front.orig_fee_e8 * matched) / front.orig_qty_e8;
            let exit_fee = ((fill.fee_e8 as i128) * matched) / abs_qty;
            let entry_notional = (matched * front.price_e8) / SCALE_I128;
            let exit_notional = (matched * px) / SCALE_I128;
            let gross_pnl_e8 = match front.side {
                Side::Bid => (matched * (px - front.price_e8)) / SCALE_I128,
                Side::Ask => (matched * (front.price_e8 - px)) / SCALE_I128,
            };

            trades.push(TradeRecord {
                entry_ts_ns: front.ts_ns,
                exit_ts_ns: fill.fill_wall_ns,
                venue: fill.venue,
                symbol: fill.symbol,
                side: front.side,
                notional_e8: entry_notional + exit_notional,
                gross_pnl_e8,
                fee_e8: entry_fee + exit_fee,
                fill_count: 2,
            });

            front.rem_qty_e8 -= matched;
            remaining -= matched;
            if front.rem_qty_e8 == 0 {
                queue.pop_front();
            }
        }

        if remaining > 0 {
            let rem_fee = ((fill.fee_e8 as i128) * remaining) / abs_qty;
            queue.push_back(OpenLot {
                ts_ns: fill.fill_wall_ns,
                side: fill.side,
                orig_qty_e8: remaining,
                rem_qty_e8: remaining,
                price_e8: px,
                orig_fee_e8: rem_fee,
            });
        }
    }

    trades
}

/// Complete performance and risk scorecard for a strategy slice.
///
/// All monetary fields use exact `i128` fixed-point `1e-8` quote units.
/// Optional ratios (`Option<f64>`) return `None` rather than `NaN`/`Infinity` when denominators
/// are zero (e.g., zero drawdown, zero losing trades, or `< 2` trades) so JSON output is always valid.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StrategyScorecard {
    pub initial_equity_e8: i128,
    pub ending_equity_e8: i128,
    pub gross_pnl_e8: i128,
    pub total_fees_e8: i128,
    pub net_pnl_e8: i128,
    pub gross_profit_e8: i128,
    pub gross_loss_e8: i128,
    pub max_drawdown_e8: i128,
    pub max_drawdown_pct: f64,
    pub return_pct: f64,
    pub annualized_return_pct: f64,
    pub annualized_sharpe: Option<f64>,
    pub annualized_sortino: Option<f64>,
    pub calmar_ratio: Option<f64>,
    pub profit_factor: Option<f64>,
    pub trade_count: u64,
    pub fill_count: u64,
    pub winning_trades: u64,
    pub losing_trades: u64,
    pub win_rate: f64,
    pub turnover_e8: i128,
    pub avg_hold_time_ms: f64,
    pub mean_trade_return_bps: f64,
    pub return_t_stat: Option<f64>,
    pub span_seconds: f64,
}

/// Computes a [`StrategyScorecard`] from realized trades (and optional mark-to-market equity points).
pub fn compute_scorecard(
    trades: &[TradeRecord],
    equity_curve: &[EquityPoint],
    initial_equity_e8: i128,
) -> StrategyScorecard {
    let mut sorted_trades: Vec<&TradeRecord> = trades.iter().collect();
    sorted_trades.sort_by_key(|t| (t.exit_ts_ns, t.entry_ts_ns));

    let mut sorted_equity: Vec<&EquityPoint> = equity_curve.iter().collect();
    sorted_equity.sort_by_key(|p| p.ts_ns);

    let mut gross_pnl_e8: i128 = 0;
    let mut total_fees_e8: i128 = 0;
    let mut net_pnl_e8: i128 = 0;
    let mut gross_profit_e8: i128 = 0;
    let mut gross_loss_e8: i128 = 0;
    let mut turnover_e8: i128 = 0;
    let mut fill_count: u64 = 0;
    let mut winning_trades: u64 = 0;
    let mut losing_trades: u64 = 0;
    let mut total_hold_ns: i128 = 0;

    let mut cur_eq = initial_equity_e8;
    let mut peak_eq = initial_equity_e8;
    let mut max_dd_e8: i128 = 0;
    let mut max_dd_pct: f64 = 0.0;

    let mut trade_eq_returns: Vec<f64> = Vec::with_capacity(sorted_trades.len());
    let mut trade_bps_returns: Vec<f64> = Vec::with_capacity(sorted_trades.len());

    let mut min_ts = i64::MAX;
    let mut max_ts = i64::MIN;

    for t in &sorted_trades {
        min_ts = min_ts.min(t.entry_ts_ns);
        max_ts = max_ts.max(t.exit_ts_ns);

        let net = t.net_pnl_e8();
        gross_pnl_e8 += t.gross_pnl_e8;
        total_fees_e8 += t.fee_e8;
        net_pnl_e8 += net;
        turnover_e8 += t.notional_e8.abs();
        fill_count += t.fill_count;
        total_hold_ns += t.hold_time_ns().max(0) as i128;

        if net > 0 {
            winning_trades += 1;
            gross_profit_e8 += net;
        } else if net < 0 {
            losing_trades += 1;
            gross_loss_e8 += net.abs();
        }

        let denom_eq = cur_eq.max(1) as f64;
        trade_eq_returns.push(net as f64 / denom_eq);
        if t.notional_e8 > 0 {
            trade_bps_returns.push(t.net_return_bps());
        }

        cur_eq += net;
        if cur_eq > peak_eq {
            peak_eq = cur_eq;
        }
        let dd = peak_eq - cur_eq;
        if dd > max_dd_e8 {
            max_dd_e8 = dd;
        }
        if peak_eq > 0 {
            let dd_pct = (dd as f64 / peak_eq as f64) * 100.0;
            if dd_pct > max_dd_pct {
                max_dd_pct = dd_pct;
            }
        }
    }

    // Incorporate explicit mark-to-market equity curve if supplied.
    let mut eq_step_returns: Vec<f64> = Vec::new();
    if !sorted_equity.is_empty() {
        min_ts = min_ts.min(sorted_equity[0].ts_ns);
        max_ts = max_ts.max(sorted_equity[sorted_equity.len() - 1].ts_ns);

        let mut eq_peak = sorted_equity[0].equity_e8.max(initial_equity_e8);
        for w in sorted_equity.windows(2) {
            let prev = w[0].equity_e8;
            let cur = w[1].equity_e8;
            if prev > 0 {
                eq_step_returns.push((cur - prev) as f64 / prev as f64);
            }
        }
        for p in &sorted_equity {
            if p.equity_e8 > eq_peak {
                eq_peak = p.equity_e8;
            }
            let dd = eq_peak - p.equity_e8;
            if dd > max_dd_e8 {
                max_dd_e8 = dd;
            }
            if eq_peak > 0 {
                let dd_pct = (dd as f64 / eq_peak as f64) * 100.0;
                if dd_pct > max_dd_pct {
                    max_dd_pct = dd_pct;
                }
            }
        }

        // If evaluated solely from an equity curve with no trades, derive net PnL from equity delta.
        if sorted_trades.is_empty() {
            let start_eq = sorted_equity[0].equity_e8;
            let end_eq = sorted_equity[sorted_equity.len() - 1].equity_e8;
            net_pnl_e8 = end_eq - start_eq;
            gross_pnl_e8 = net_pnl_e8;
            cur_eq = end_eq;
        }
    }

    let span_seconds = if min_ts < max_ts {
        ((max_ts - min_ts) as f64 / 1_000_000_000.0).max(1.0)
    } else {
        1.0
    };

    let trade_count = sorted_trades.len() as u64;
    let return_pct = if initial_equity_e8 > 0 {
        (net_pnl_e8 as f64 / initial_equity_e8 as f64) * 100.0
    } else {
        0.0
    };
    let annualized_return_pct = return_pct * (SECONDS_PER_YEAR / span_seconds);

    let return_series = if !trade_eq_returns.is_empty() {
        &trade_eq_returns
    } else {
        &eq_step_returns
    };
    let (annualized_sharpe, annualized_sortino) =
        compute_sharpe_sortino(return_series, span_seconds);

    let calmar_ratio = if max_dd_pct > 1e-12 {
        Some(annualized_return_pct / max_dd_pct)
    } else {
        None
    };

    let profit_factor = if gross_loss_e8 > 0 {
        Some(gross_profit_e8 as f64 / gross_loss_e8 as f64)
    } else {
        None
    };

    let (mean_trade_return_bps, return_t_stat) = compute_mean_and_t_stat(&trade_bps_returns);
    let avg_hold_time_ms = if trade_count > 0 {
        (total_hold_ns as f64 / trade_count as f64) / 1_000_000.0
    } else {
        0.0
    };
    let win_rate = if trade_count > 0 {
        winning_trades as f64 / trade_count as f64
    } else {
        0.0
    };

    StrategyScorecard {
        initial_equity_e8,
        ending_equity_e8: cur_eq,
        gross_pnl_e8,
        total_fees_e8,
        net_pnl_e8,
        gross_profit_e8,
        gross_loss_e8,
        max_drawdown_e8: max_dd_e8,
        max_drawdown_pct: max_dd_pct,
        return_pct,
        annualized_return_pct,
        annualized_sharpe,
        annualized_sortino,
        calmar_ratio,
        profit_factor,
        trade_count,
        fill_count,
        winning_trades,
        losing_trades,
        win_rate,
        turnover_e8,
        avg_hold_time_ms,
        mean_trade_return_bps,
        return_t_stat,
        span_seconds,
    }
}

fn compute_sharpe_sortino(returns: &[f64], span_seconds: f64) -> (Option<f64>, Option<f64>) {
    let n = returns.len();
    if n < 2 {
        return (None, None);
    }
    let nf = n as f64;
    let mean = returns.iter().sum::<f64>() / nf;
    let var = returns
        .iter()
        .map(|&r| {
            let d = r - mean;
            d * d
        })
        .sum::<f64>()
        / (nf - 1.0);
    let std_dev = var.max(0.0).sqrt();

    let downside_var = returns
        .iter()
        .filter(|&&r| r < 0.0)
        .map(|&r| r * r)
        .sum::<f64>()
        / nf;
    let downside_dev = downside_var.max(0.0).sqrt();

    let periods_per_year = nf * (SECONDS_PER_YEAR / span_seconds.max(1.0));
    let scale = periods_per_year.sqrt();

    let sharpe = if std_dev > 1e-15 {
        Some((mean / std_dev) * scale)
    } else {
        None
    };
    let sortino = if downside_dev > 1e-15 {
        Some((mean / downside_dev) * scale)
    } else {
        None
    };
    (sharpe, sortino)
}

fn compute_mean_and_t_stat(values: &[f64]) -> (f64, Option<f64>) {
    let n = values.len();
    if n == 0 {
        return (0.0, None);
    }
    let nf = n as f64;
    let mean = values.iter().sum::<f64>() / nf;
    if n < 2 {
        return (mean, None);
    }
    let var = values
        .iter()
        .map(|&v| {
            let d = v - mean;
            d * d
        })
        .sum::<f64>()
        / (nf - 1.0);
    let sd = var.max(0.0).sqrt();
    let t_stat = if sd > 1e-15 {
        Some(mean / (sd / nf.sqrt()))
    } else {
        None
    };
    (mean, t_stat)
}

/// Configuration for [`StressGate`] promotion checks.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StressConfig {
    /// Multiplier applied to recorded positive fees (default `2.0` for 2x fee stress).
    pub fee_multiplier: f64,
    /// Optional multiplier against `venue.default_retail_fees().taker_bps` used as a stressed fee floor.
    /// Ensures 0-bps backtests are still stress-tested against real taker fees (default `Some(2.0)`).
    pub taker_fee_multiplier: Option<f64>,
    /// Optional explicit fee floor in bps (applied to trade turnover notional).
    pub min_fee_bps_floor: Option<f64>,
    /// Additional adverse execution slippage penalty in bps applied to every trade's turnover.
    pub adverse_slippage_bps: f64,
    /// When true, negative fees (maker rebates) are zeroed out under stress instead of persisted.
    pub zero_rebates_under_stress: bool,
    pub min_fills: u64,
    pub min_baseline_net_pnl_e8: i128,
    pub min_baseline_sharpe: f64,
    pub max_baseline_drawdown_pct: f64,
    pub min_baseline_profit_factor: f64,
    pub min_baseline_t_stat: f64,
    pub require_stressed_positive_pnl: bool,
    pub min_stressed_sharpe: f64,
    pub max_stressed_drawdown_pct: f64,
}

impl Default for StressConfig {
    fn default() -> Self {
        Self::two_x_taker_stress(2.0)
    }
}

impl StressConfig {
    /// Standard adversarial stress gate: 2x fees (with 2x retail taker floor) + adverse slippage.
    pub fn two_x_taker_stress(adverse_slippage_bps: f64) -> Self {
        Self {
            fee_multiplier: 2.0,
            taker_fee_multiplier: Some(2.0),
            min_fee_bps_floor: None,
            adverse_slippage_bps: adverse_slippage_bps.max(0.0),
            zero_rebates_under_stress: true,
            min_fills: 20,
            min_baseline_net_pnl_e8: 1,
            min_baseline_sharpe: 0.5,
            max_baseline_drawdown_pct: 15.0,
            min_baseline_profit_factor: 1.05,
            min_baseline_t_stat: 1.5,
            require_stressed_positive_pnl: true,
            min_stressed_sharpe: 0.0,
            max_stressed_drawdown_pct: 25.0,
        }
    }

    /// Zero-stress baseline gate (1x recorded fees, no taker floor, 0 bps slippage).
    /// Useful for comparing a strategy's unstressed verdict against 2x taker fee stress.
    pub fn no_stress() -> Self {
        Self {
            fee_multiplier: 1.0,
            taker_fee_multiplier: None,
            min_fee_bps_floor: None,
            adverse_slippage_bps: 0.0,
            zero_rebates_under_stress: false,
            min_fills: 20,
            min_baseline_net_pnl_e8: 1,
            min_baseline_sharpe: 0.5,
            max_baseline_drawdown_pct: 15.0,
            min_baseline_profit_factor: 1.05,
            min_baseline_t_stat: 1.5,
            require_stressed_positive_pnl: true,
            min_stressed_sharpe: 0.0,
            max_stressed_drawdown_pct: 25.0,
        }
    }
}

/// Strategy promotion gate outcome.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PromotionVerdict {
    Pass,
    Reject(Vec<String>),
}

impl PromotionVerdict {
    pub fn is_pass(&self) -> bool {
        matches!(self, Self::Pass)
    }

    pub fn reasons(&self) -> &[String] {
        match self {
            Self::Pass => &[],
            Self::Reject(reasons) => reasons,
        }
    }
}

/// Detailed baseline vs stressed scorecards and final promotion verdict.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StressCheckResult {
    pub config: StressConfig,
    pub baseline: StrategyScorecard,
    pub stressed: StrategyScorecard,
    pub verdict: PromotionVerdict,
}

/// Evaluates whether a strategy survives baseline quality gates plus 2x fee & slippage stress.
#[derive(Debug, Clone)]
pub struct StressGate {
    config: StressConfig,
}

impl Default for StressGate {
    fn default() -> Self {
        Self::new(StressConfig::default())
    }
}

impl StressGate {
    pub fn new(config: StressConfig) -> Self {
        Self { config }
    }

    pub fn config(&self) -> &StressConfig {
        &self.config
    }

    /// Produces stressed trade records by applying fee multiplier, taker fee floor, and adverse slippage.
    pub fn apply_stress(&self, trades: &[TradeRecord]) -> Vec<TradeRecord> {
        let cfg = &self.config;
        trades
            .iter()
            .map(|t| {
                let base_fee = if cfg.zero_rebates_under_stress && t.fee_e8 < 0 {
                    0
                } else {
                    t.fee_e8
                };
                let scaled_fee = if base_fee > 0 {
                    ((base_fee as f64) * cfg.fee_multiplier).round() as i128
                } else {
                    base_fee
                };
                let venue_taker_fee = cfg
                    .taker_fee_multiplier
                    .map(|mult| {
                        let bps = t.venue.default_retail_fees().taker_bps * mult;
                        ((t.notional_e8.abs() as f64) * bps / BPS_SCALE).round() as i128
                    })
                    .unwrap_or(0);
                let floor_fee = cfg
                    .min_fee_bps_floor
                    .map(|bps| ((t.notional_e8.abs() as f64) * bps / BPS_SCALE).round() as i128)
                    .unwrap_or(0);
                let stressed_fee_e8 = scaled_fee.max(venue_taker_fee).max(floor_fee);
                let slippage_e8 = ((t.notional_e8.abs() as f64)
                    * cfg.adverse_slippage_bps.max(0.0)
                    / BPS_SCALE)
                    .round() as i128;

                let mut stressed = t.clone();
                stressed.gross_pnl_e8 = t.gross_pnl_e8 - slippage_e8;
                stressed.fee_e8 = stressed_fee_e8;
                stressed
            })
            .collect()
    }

    /// Runs baseline and stressed evaluation on `trades`, returning `PromotionVerdict::Pass`
    /// or `PromotionVerdict::Reject(reasons)`.
    pub fn evaluate_trades(
        &self,
        trades: &[TradeRecord],
        initial_equity_e8: i128,
    ) -> StressCheckResult {
        let baseline = compute_scorecard(trades, &[], initial_equity_e8);
        let stressed_trades = self.apply_stress(trades);
        let stressed = compute_scorecard(&stressed_trades, &[], initial_equity_e8);
        let verdict = self.judge(&baseline, &stressed);
        StressCheckResult {
            config: self.config.clone(),
            baseline,
            stressed,
            verdict,
        }
    }

    fn judge(
        &self,
        baseline: &StrategyScorecard,
        stressed: &StrategyScorecard,
    ) -> PromotionVerdict {
        let cfg = &self.config;
        let mut reasons = Vec::new();

        if baseline.fill_count < cfg.min_fills {
            reasons.push(format!(
                "insufficient fills: {} < minimum {}",
                baseline.fill_count, cfg.min_fills
            ));
        }

        if baseline.net_pnl_e8 < cfg.min_baseline_net_pnl_e8 {
            reasons.push(format!(
                "baseline net PnL ({}) below minimum ({})",
                fmt_e8(baseline.net_pnl_e8),
                fmt_e8(cfg.min_baseline_net_pnl_e8)
            ));
        }

        match baseline.annualized_sharpe {
            Some(s) if s < cfg.min_baseline_sharpe => reasons.push(format!(
                "baseline Sharpe ({s:.2}) below minimum ({:.2})",
                cfg.min_baseline_sharpe
            )),
            None if baseline.net_pnl_e8 <= 0 || baseline.trade_count < 2 => {
                reasons.push("baseline Sharpe unavailable (insufficient or non-positive trades)".to_string());
            }
            _ => {}
        }

        if baseline.max_drawdown_pct > cfg.max_baseline_drawdown_pct {
            reasons.push(format!(
                "baseline max drawdown ({:.2}%) exceeds limit ({:.2}%)",
                baseline.max_drawdown_pct, cfg.max_baseline_drawdown_pct
            ));
        }

        match baseline.profit_factor {
            Some(pf) if pf < cfg.min_baseline_profit_factor => reasons.push(format!(
                "baseline profit factor ({pf:.2}) below minimum ({:.2})",
                cfg.min_baseline_profit_factor
            )),
            None if baseline.gross_profit_e8 <= 0 => {
                reasons.push("baseline profit factor unavailable (no profitable trades)".to_string());
            }
            _ => {}
        }

        match baseline.return_t_stat {
            Some(t) if t < cfg.min_baseline_t_stat => reasons.push(format!(
                "baseline per-trade t-stat ({t:.2}) below minimum ({:.2})",
                cfg.min_baseline_t_stat
            )),
            None if baseline.net_pnl_e8 <= 0 || baseline.trade_count < 2 => {
                reasons.push("baseline per-trade t-stat unavailable".to_string());
            }
            _ => {}
        }

        // Stress checks (2x fees + adverse slippage)
        if cfg.require_stressed_positive_pnl && stressed.net_pnl_e8 <= 0 {
            reasons.push(format!(
                "failed fee/slippage stress: stressed net PnL is {} (baseline was {})",
                fmt_e8(stressed.net_pnl_e8),
                fmt_e8(baseline.net_pnl_e8)
            ));
        }

        match stressed.annualized_sharpe {
            Some(s) if s < cfg.min_stressed_sharpe => reasons.push(format!(
                "stressed Sharpe ({s:.2}) below minimum ({:.2})",
                cfg.min_stressed_sharpe
            )),
            None if cfg.require_stressed_positive_pnl && stressed.net_pnl_e8 <= 0 => {
                reasons.push("stressed Sharpe unavailable on non-positive stressed PnL".to_string());
            }
            _ => {}
        }

        if stressed.max_drawdown_pct > cfg.max_stressed_drawdown_pct {
            reasons.push(format!(
                "stressed max drawdown ({:.2}%) exceeds limit ({:.2}%)",
                stressed.max_drawdown_pct, cfg.max_stressed_drawdown_pct
            ));
        }

        if reasons.is_empty() {
            PromotionVerdict::Pass
        } else {
            PromotionVerdict::Reject(reasons)
        }
    }
}

/// Configuration for purged train / validation / holdout walk-forward evaluation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WalkForwardConfig {
    pub train_ratio: f64,
    pub val_ratio: f64,
    pub holdout_ratio: f64,
    /// Leakage-prevention purge gap inserted between train->val and val->holdout boundaries.
    pub purge_gap_ns: i64,
    pub stress: StressConfig,
}

impl Default for WalkForwardConfig {
    fn default() -> Self {
        Self {
            train_ratio: 0.60,
            val_ratio: 0.20,
            holdout_ratio: 0.20,
            purge_gap_ns: DEFAULT_PURGE_GAP_NS,
            stress: StressConfig::default(),
        }
    }
}

impl WalkForwardConfig {
    pub fn validate(&self) -> Result<(), WalkForwardError> {
        let sum = self.train_ratio + self.val_ratio + self.holdout_ratio;
        if !self.train_ratio.is_finite()
            || !self.val_ratio.is_finite()
            || !self.holdout_ratio.is_finite()
            || self.train_ratio <= 0.0
            || self.val_ratio <= 0.0
            || self.holdout_ratio <= 0.0
            || (sum - 1.0).abs() > 1e-6
        {
            return Err(WalkForwardError::InvalidSplitRatios(sum));
        }
        if self.purge_gap_ns < 0 {
            return Err(WalkForwardError::NegativePurgeGap(self.purge_gap_ns));
        }
        Ok(())
    }
}

/// Timestamp bounds and scorecard for a single walk-forward split.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SplitMetrics {
    pub name: String,
    pub start_ts_ns: i64,
    pub end_ts_ns: i64,
    pub scorecard: StrategyScorecard,
}

/// Full purged walk-forward report including holdout stress gate verdict.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WalkForwardReport {
    pub purge_gap_ns: i64,
    pub purged_trade_count: u64,
    pub train: SplitMetrics,
    pub val: SplitMetrics,
    pub holdout: SplitMetrics,
    pub holdout_stress: StressCheckResult,
    pub verdict: PromotionVerdict,
}

impl WalkForwardReport {
    pub fn to_json(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string(self)
    }

    pub fn to_json_pretty(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string_pretty(self)
    }
}

/// Purged walk-forward evaluator with integrated [`StressGate`].
#[derive(Debug, Clone)]
pub struct WalkForwardEvaluator {
    config: WalkForwardConfig,
}

impl Default for WalkForwardEvaluator {
    fn default() -> Self {
        Self::new(WalkForwardConfig::default()).expect("default walk-forward config is valid")
    }
}

impl WalkForwardEvaluator {
    pub fn new(config: WalkForwardConfig) -> Result<Self, WalkForwardError> {
        config.validate()?;
        Ok(Self { config })
    }

    pub fn config(&self) -> &WalkForwardConfig {
        &self.config
    }

    pub fn evaluate_trades(
        &self,
        trades: &[TradeRecord],
        initial_equity_e8: i128,
    ) -> Result<WalkForwardReport, WalkForwardError> {
        self.evaluate_trades_with_equity(trades, &[], initial_equity_e8)
    }

    pub fn evaluate_fills(
        &self,
        fills: &[Fill],
        initial_equity_e8: i128,
    ) -> Result<WalkForwardReport, WalkForwardError> {
        let trades = trades_from_fills(fills);
        self.evaluate_trades(&trades, initial_equity_e8)
    }

    pub fn evaluate_trades_with_equity(
        &self,
        trades: &[TradeRecord],
        equity_curve: &[EquityPoint],
        initial_equity_e8: i128,
    ) -> Result<WalkForwardReport, WalkForwardError> {
        if initial_equity_e8 <= 0 {
            return Err(WalkForwardError::InvalidInitialEquity(initial_equity_e8));
        }
        if trades.is_empty() && equity_curve.is_empty() {
            return Err(WalkForwardError::EmptyInput);
        }

        let mut t_min = i64::MAX;
        let mut t_max = i64::MIN;
        for t in trades {
            t_min = t_min.min(t.entry_ts_ns);
            t_max = t_max.max(t.exit_ts_ns);
        }
        for p in equity_curve {
            t_min = t_min.min(p.ts_ns);
            t_max = t_max.max(p.ts_ns);
        }

        let span = t_max.saturating_sub(t_min);
        let train_end = t_min + ((span as f64) * self.config.train_ratio) as i64;
        let val_start = train_end.saturating_add(self.config.purge_gap_ns);
        let val_end =
            t_min + ((span as f64) * (self.config.train_ratio + self.config.val_ratio)) as i64;
        let holdout_start = val_end.saturating_add(self.config.purge_gap_ns);
        let holdout_end = t_max;

        if val_start >= val_end || holdout_start > holdout_end {
            return Err(WalkForwardError::PurgeGapExceedsSplit {
                span_ns: span,
                purge_gap_ns: self.config.purge_gap_ns,
            });
        }

        let mut train_trades = Vec::new();
        let mut val_trades = Vec::new();
        let mut holdout_trades = Vec::new();
        let mut purged_trade_count: u64 = 0;

        for t in trades {
            if t.entry_ts_ns >= t_min && t.exit_ts_ns <= train_end {
                train_trades.push(t.clone());
            } else if t.entry_ts_ns >= val_start && t.exit_ts_ns <= val_end {
                val_trades.push(t.clone());
            } else if t.entry_ts_ns >= holdout_start && t.exit_ts_ns <= holdout_end {
                holdout_trades.push(t.clone());
            } else {
                purged_trade_count += 1;
            }
        }

        let filter_and_rebase_eq = |start: i64, end: i64| -> Vec<EquityPoint> {
            let mut pts: Vec<EquityPoint> = equity_curve
                .iter()
                .copied()
                .filter(|p| p.ts_ns >= start && p.ts_ns <= end)
                .collect();
            pts.sort_by_key(|p| p.ts_ns);
            if let Some(first) = pts.first().copied() {
                let first_equity_e8 = first.equity_e8;
                for pt in &mut pts {
                    pt.equity_e8 = initial_equity_e8 + (pt.equity_e8 - first_equity_e8);
                }
            }
            pts
        };

        let train_eq = filter_and_rebase_eq(t_min, train_end);
        let val_eq = filter_and_rebase_eq(val_start, val_end);
        let holdout_eq = filter_and_rebase_eq(holdout_start, holdout_end);

        let train_card = compute_scorecard(&train_trades, &train_eq, initial_equity_e8);
        let val_card = compute_scorecard(&val_trades, &val_eq, initial_equity_e8);
        let holdout_card = compute_scorecard(&holdout_trades, &holdout_eq, initial_equity_e8);

        let gate = StressGate::new(self.config.stress.clone());
        let holdout_stress = gate.evaluate_trades(&holdout_trades, initial_equity_e8);
        let verdict = holdout_stress.verdict.clone();

        Ok(WalkForwardReport {
            purge_gap_ns: self.config.purge_gap_ns,
            purged_trade_count,
            train: SplitMetrics {
                name: "train".to_string(),
                start_ts_ns: t_min,
                end_ts_ns: train_end,
                scorecard: train_card,
            },
            val: SplitMetrics {
                name: "val".to_string(),
                start_ts_ns: val_start,
                end_ts_ns: val_end,
                scorecard: val_card,
            },
            holdout: SplitMetrics {
                name: "holdout".to_string(),
                start_ts_ns: holdout_start,
                end_ts_ns: holdout_end,
                scorecard: holdout_card,
            },
            holdout_stress,
            verdict,
        })
    }
}

fn fmt_e8(v: i128) -> String {
    let neg = v < 0;
    let abs = v.abs();
    let whole = abs / SCALE_I128;
    let frac = (abs % SCALE_I128) / 10_000;
    if neg {
        format!("-{whole}.{frac:04}")
    } else {
        format!("{whole}.{frac:04}")
    }
}

fn fmt_opt(v: Option<f64>) -> String {
    v.map(|x| format!("{x:>7.2}"))
        .unwrap_or_else(|| "    n/a".to_string())
}

fn write_scorecard_row(
    f: &mut fmt::Formatter<'_>,
    label: &str,
    s: &StrategyScorecard,
) -> fmt::Result {
    writeln!(
        f,
        "{:<16} {:>12} {:>7} {:>7} {:>7.2}% {:>7} {:>7} {:>7} {:>7} {:>9.1}ms",
        label,
        fmt_e8(s.net_pnl_e8),
        fmt_opt(s.annualized_sharpe),
        fmt_opt(s.annualized_sortino),
        s.max_drawdown_pct,
        fmt_opt(s.calmar_ratio),
        fmt_opt(s.profit_factor),
        s.fill_count,
        fmt_opt(s.return_t_stat),
        s.avg_hold_time_ms,
    )
}

impl fmt::Display for WalkForwardReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "=== Purged Walk-Forward & Stress Evaluation (purge_gap={}s, purged_trades={}) ===",
            self.purge_gap_ns / 1_000_000_000,
            self.purged_trade_count
        )?;
        writeln!(
            f,
            "{:<16} {:>12} {:>7} {:>7} {:>8} {:>7} {:>7} {:>7} {:>7} {:>11}",
            "Split",
            "NetPnL",
            "Sharpe",
            "Sortino",
            "MaxDD%",
            "Calmar",
            "ProfFac",
            "Fills",
            "t-stat",
            "AvgHold"
        )?;
        writeln!(f, "{}", "-".repeat(102))?;
        write_scorecard_row(f, "Train", &self.train.scorecard)?;
        write_scorecard_row(f, "Val", &self.val.scorecard)?;
        write_scorecard_row(f, "Holdout", &self.holdout.scorecard)?;
        write_scorecard_row(f, "Holdout(Stress)", &self.holdout_stress.stressed)?;
        writeln!(f, "{}", "-".repeat(102))?;
        match &self.verdict {
            PromotionVerdict::Pass => writeln!(f, "Promotion Verdict: PASS")?,
            PromotionVerdict::Reject(reasons) => {
                writeln!(f, "Promotion Verdict: REJECT ({} reason(s))", reasons.len())?;
                for r in reasons {
                    writeln!(f, "  - {r}")?;
                }
            }
        }
        Ok(())
    }
}
