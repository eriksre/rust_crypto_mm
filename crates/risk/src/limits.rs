use std::path::Path;

use mm_core::SCALE;
use serde::{Deserialize, Serialize};
use thiserror::Error;

const ONE_SEC_NS: u64 = 1_000_000_000;
const MAX_FAT_FINGER_BPS: i64 = 10_000; // 100.00%

/// Policy applied to incoming orders while `HardRiskGuard` is halted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HaltPolicy {
    /// Reject every new order unconditionally and require cancel-all (fail-closed default).
    #[default]
    RejectAll,
    /// Reject all risk-increasing or non-reduce-only orders, allowing only explicit
    /// `reduce_only` orders that strictly shrink existing inventory.
    AllowReduceOnly,
}

#[derive(Debug, Error)]
pub enum RiskConfigError {
    #[error("failed to read risk limits file '{path}': {source}")]
    Io {
        path: String,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to parse risk limits YAML: {0}")]
    Yaml(#[from] serde_yaml::Error),
    #[error("invalid risk limit '{field}': {reason}")]
    Validation {
        field: &'static str,
        reason: String,
    },
}

/// Hard pre-trade and runtime risk limits expressed in exact fixed-point `1e-8` integer units.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RiskLimits {
    /// Maximum single-order notional in quote `1e-8` units.
    pub max_order_notional_e8: i128,
    /// Maximum absolute per-symbol net position notional in quote `1e-8` units.
    #[serde(alias = "max_position_notional_e8")]
    pub max_symbol_position_notional_e8: i128,
    /// Maximum portfolio-wide gross notional across all venues and symbols (`sum |notional|`) in `1e-8` units.
    pub max_portfolio_gross_notional_e8: i128,
    /// Maximum portfolio-wide net notional across all venues and symbols (`|sum notional|`) in `1e-8` units.
    pub max_portfolio_net_notional_e8: i128,
    /// Maximum session loss magnitude (positive number, e.g. `35 * SCALE` = $35 loss kill-switch).
    /// Combine with [`crate::ExperimentRiskLatch`] so the cap survives process restarts.
    pub max_daily_loss_e8: i64,
    /// Maximum accepted orders within `rate_window_ns`.
    #[serde(alias = "max_orders_per_sec")]
    pub max_orders_per_window: u32,
    /// Sliding window duration for order rate limiting, in monotonic nanoseconds.
    #[serde(default = "default_rate_window_ns")]
    pub rate_window_ns: u64,
    /// Maximum allowed deviation from reference mid in integer basis points (`1..=10_000`).
    #[serde(alias = "fat_finger_bps")]
    pub max_price_deviation_bps: i64,
    /// Maximum allowed age of reference market data before rejecting orders, in monotonic nanoseconds.
    #[serde(default = "default_max_market_data_age_ns")]
    pub max_market_data_age_ns: u64,
    /// Dead-man's switch silence threshold in monotonic nanoseconds.
    #[serde(default = "default_heartbeat_timeout_ns")]
    pub heartbeat_timeout_ns: u64,
    /// Order handling policy when the guard is halted (defaults to `RejectAll`).
    #[serde(default)]
    pub halt_policy: HaltPolicy,
}

const fn default_rate_window_ns() -> u64 {
    ONE_SEC_NS
}

const fn default_max_market_data_age_ns() -> u64 {
    5 * ONE_SEC_NS
}

const fn default_heartbeat_timeout_ns() -> u64 {
    10 * ONE_SEC_NS
}

impl Default for RiskLimits {
    fn default() -> Self {
        Self {
            max_order_notional_e8: 500 * SCALE as i128,
            max_symbol_position_notional_e8: 2_000 * SCALE as i128,
            max_portfolio_gross_notional_e8: 10_000 * SCALE as i128,
            max_portfolio_net_notional_e8: 5_000 * SCALE as i128,
            // $35: the operator's `$30–$40` per-experiment live canary loss cap (AGENTS.md).
            max_daily_loss_e8: crate::experiment::DEFAULT_MAX_EXPERIMENT_LOSS_E8,
            max_orders_per_window: 20,
            rate_window_ns: default_rate_window_ns(),
            max_price_deviation_bps: 150,
            max_market_data_age_ns: default_max_market_data_age_ns(),
            heartbeat_timeout_ns: default_heartbeat_timeout_ns(),
            halt_policy: HaltPolicy::RejectAll,
        }
    }
}

impl RiskLimits {
    /// Loads and strictly validates `RiskLimits` from a YAML file on disk.
    pub fn from_yaml_file(path: impl AsRef<Path>) -> Result<Self, RiskConfigError> {
        let path_ref = path.as_ref();
        let raw = std::fs::read_to_string(path_ref).map_err(|source| RiskConfigError::Io {
            path: path_ref.display().to_string(),
            source,
        })?;
        Self::from_yaml_str(&raw)
    }

    /// Parses and strictly validates `RiskLimits` from a YAML string.
    pub fn from_yaml_str(yaml: &str) -> Result<Self, RiskConfigError> {
        let limits: Self = serde_yaml::from_str(yaml)?;
        limits.validate()?;
        Ok(limits)
    }

    /// Enforces startup range and consistency invariants across all hard risk caps.
    pub fn validate(&self) -> Result<(), RiskConfigError> {
        if self.max_order_notional_e8 <= 0 {
            return Err(RiskConfigError::Validation {
                field: "max_order_notional_e8",
                reason: format!("must be > 0, got {}", self.max_order_notional_e8),
            });
        }
        if self.max_symbol_position_notional_e8 <= 0 {
            return Err(RiskConfigError::Validation {
                field: "max_symbol_position_notional_e8",
                reason: format!("must be > 0, got {}", self.max_symbol_position_notional_e8),
            });
        }
        if self.max_portfolio_gross_notional_e8 <= 0 {
            return Err(RiskConfigError::Validation {
                field: "max_portfolio_gross_notional_e8",
                reason: format!("must be > 0, got {}", self.max_portfolio_gross_notional_e8),
            });
        }
        if self.max_portfolio_net_notional_e8 <= 0 {
            return Err(RiskConfigError::Validation {
                field: "max_portfolio_net_notional_e8",
                reason: format!("must be > 0, got {}", self.max_portfolio_net_notional_e8),
            });
        }
        if self.max_order_notional_e8 > self.max_symbol_position_notional_e8 {
            return Err(RiskConfigError::Validation {
                field: "max_order_notional_e8",
                reason: format!(
                    "{} exceeds max_symbol_position_notional_e8 {}",
                    self.max_order_notional_e8, self.max_symbol_position_notional_e8
                ),
            });
        }
        if self.max_symbol_position_notional_e8 > self.max_portfolio_gross_notional_e8 {
            return Err(RiskConfigError::Validation {
                field: "max_symbol_position_notional_e8",
                reason: format!(
                    "{} exceeds max_portfolio_gross_notional_e8 {}",
                    self.max_symbol_position_notional_e8, self.max_portfolio_gross_notional_e8
                ),
            });
        }
        if self.max_portfolio_net_notional_e8 > self.max_portfolio_gross_notional_e8 {
            return Err(RiskConfigError::Validation {
                field: "max_portfolio_net_notional_e8",
                reason: format!(
                    "{} exceeds max_portfolio_gross_notional_e8 {}",
                    self.max_portfolio_net_notional_e8, self.max_portfolio_gross_notional_e8
                ),
            });
        }
        if self.max_daily_loss_e8 <= 0 {
            return Err(RiskConfigError::Validation {
                field: "max_daily_loss_e8",
                reason: format!("must be > 0, got {}", self.max_daily_loss_e8),
            });
        }
        if self.max_orders_per_window == 0 {
            return Err(RiskConfigError::Validation {
                field: "max_orders_per_window",
                reason: "must be > 0".to_string(),
            });
        }
        if self.rate_window_ns == 0 {
            return Err(RiskConfigError::Validation {
                field: "rate_window_ns",
                reason: "must be > 0".to_string(),
            });
        }
        if self.max_price_deviation_bps <= 0 || self.max_price_deviation_bps > MAX_FAT_FINGER_BPS {
            return Err(RiskConfigError::Validation {
                field: "max_price_deviation_bps",
                reason: format!(
                    "must be in 1..={MAX_FAT_FINGER_BPS} (<= 100%), got {}",
                    self.max_price_deviation_bps
                ),
            });
        }
        if self.max_market_data_age_ns == 0 {
            return Err(RiskConfigError::Validation {
                field: "max_market_data_age_ns",
                reason: "must be > 0".to_string(),
            });
        }
        if self.heartbeat_timeout_ns == 0 {
            return Err(RiskConfigError::Validation {
                field: "heartbeat_timeout_ns",
                reason: "must be > 0".to_string(),
            });
        }
        Ok(())
    }
}
