//! Hyperliquid L1 Cross-HIP-3-DEX (`xyz` <-> `io` <-> `para`) Isolated Basis,
//! Funding Carry & Growth-Mode Passive Making Strategy (`hip3_cross_dex`).
//!
//! Design invariants:
//! - Pure, synchronous, deterministic [`DefiStrategy::on_event`] with **zero `f64`**,
//!   **zero `SystemTime::now()` / `Instant::now()`**, and bounded in-memory state.
//! - Hard `<= 15 bps` oracle parity guard prevents catastrophic cross-DEX scale mismatches
//!   (such as `xyz:ANT` ~$116 vs `io:ANTH` ~$2,045).
//! - Fail-closed `growthMode == true` AND `deployer_fee_scale_bps <= 10_000` (`1.0x`) on BOTH legs.
//! - Isolated-Margin Liquidation Shield enforces `<= 2.5x` isolated leverage, reserves `30%`
//!   USDC idle buffer, emits `UpdateIsolatedMargin` top-up when simulated margin ratio drops
//!   `< 25%`, and emits emergency `reduce_only` flatten on BOTH legs if basis blows out
//!   `> 100 bps` or `is_delisted` / `near_earnings_halt` triggers.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use alloy_primitives::B256;
use futures_util::stream::{self, StreamExt};
use mm_core::{EventTimings, MonotonicClock, SCALE, parse_fixed_e8};
use mm_defi_core::{
    ChainId, DefiEvent, DefiIntent, DefiPayload, DefiStrategy, HyperliquidActionKind,
    HyperliquidOrderAction, MulticallReadSpec, StateUpdate, TxOutcome, TxStatus, USD_E8_SCALE,
    UsdE8, Wei,
};
use mm_defi_evm::protocols::hyperliquid::{round_perp_price_e8, round_perp_size_e8};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tracing::{error, warn};

/// Scale for parts-per-million fee & basis math (`10_000 ppm = 100 bps = 1.00%`, `90 ppm = 0.90 bps`).
pub const PPM_SCALE: i128 = 1_000_000;

/// Basis points denominator (`10_000 = 100.00%`).
const BPS_SCALE: i128 = 10_000;

/// Hard safety upper bound on isolated leverage (`2.5x` = `25_000 bps`).
pub const HARD_MAX_ISOLATED_LEVERAGE_BPS: u32 = 25_000;

/// Bounded maximum tracked coins to prevent unbounded memory growth under malformed traffic.
const MAX_TRACKED_COINS: usize = 512;

/// Bounded maximum concurrent in-flight tracked intents (`intent_id -> PendingIntentRef`).
const MAX_PENDING_INTENTS: usize = 512;

/// Maximum emergency retry slippage cap in bps (stays strictly within risk guard's 30 bps collar).
const MAX_EMERGENCY_CLOSE_SLIPPAGE_BPS: u32 = 20;

/// CustomJson event kind for dynamic HIP-3 DEX/coin metadata (`deployerFeeScale`, `isDelisted`, etc.).
pub const KIND_HIP3_DEX_META: &str = "hip3_dex_meta";

/// CustomJson event kind for external clearinghouse isolated-margin state updates.
pub const KIND_HIP3_MARGIN_STATE: &str = "hip3_margin_state";

/// Default Hyperliquid public Info API endpoint.
pub const DEFAULT_HYPERLIQUID_INFO_URL: &str = "https://api.hyperliquid.xyz/info";

#[derive(Debug, Error)]
pub enum Hip3ConfigError {
    #[error("invalid hip3_cross_dex config: {0}")]
    Invalid(String),
}

/// Strategy configuration for [`Hip3CrossDexStrategy`] (zero secrets; env var names only).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Hip3CrossDexConfig {
    /// Allowed HIP-3 perp DEX prefixes (default: `["xyz", "io", "para"]`).
    #[serde(default = "default_dexes")]
    pub dexes: Vec<String>,
    /// Canonical symbol aliases mapping alternate tickers to one canonical base symbol
    /// (e.g., `ANTH -> ANT` so `xyz:ANT` matches `para:ANTH` while `io:ANTH` is caught by oracle guard).
    #[serde(default = "default_symbol_aliases")]
    pub symbol_aliases: BTreeMap<String, String>,
    /// Known per-DEX deployer fee scales in bps (`10_000 = 1.0x`). Unknown DEXs fail closed.
    #[serde(default = "default_dex_fee_scales_bps")]
    pub dex_fee_scales_bps: BTreeMap<String, u32>,
    /// Preferred deep-liquidity DEX for the IOC hedge leg in maker-taker mode (default: `"xyz"`).
    #[serde(default = "default_deep_hedge_dex")]
    pub deep_hedge_dex: String,
    /// Environment variable name holding Hyperliquid trade-only API Agent private key (never a secret!).
    #[serde(default = "default_agent_key_env")]
    pub agent_key_env: String,
    /// Environment variable name holding main Hyperliquid wallet address (optional).
    #[serde(default = "default_main_address_env")]
    pub main_address_env: String,
    /// Hard maximum oracle divergence in integer bps between paired legs (default: `15`).
    #[serde(default = "default_max_oracle_diff_bps")]
    pub max_oracle_diff_bps: u32,
    /// Maximum allowed `deployerFeeScale` in bps (`10_000 = 1.0x`, fail-closed above this).
    #[serde(default = "default_max_deployer_fee_scale_bps")]
    pub max_deployer_fee_scale_bps: u32,
    /// Require `growth_mode == true` on BOTH legs (fail-closed, default: `true`).
    #[serde(default = "default_true")]
    pub require_growth_mode: bool,
    /// Enable passive ALO maker-taker mode (`false` by default = taker-taker IOC-only until full
    /// resting-order/cancel/fill-stream lifecycle is live-verified, C-A).
    #[serde(default)]
    pub allow_maker_taker: bool,
    /// Conservative measured base taker fee at `1.0x` deployer scale in ppm (`450 = 4.50 bps`).
    /// Note: `90 ppm` (`0.90 bps`) growth-mode fee is `[ASSUMPTION]` until verified on a single
    /// `$10` live test fill against Hyperliquid `userFees` (M9).
    #[serde(default = "default_growth_taker_fee_ppm")]
    pub growth_taker_fee_ppm: u32,
    /// Conservative measured base maker fee at `1.0x` deployer scale in ppm (`150 = 1.50 bps`).
    /// Note: `30 ppm` (`0.30 bps`) growth-mode fee is `[ASSUMPTION]` until verified on a single
    /// `$10` live test fill against Hyperliquid `userFees` (M9).
    #[serde(default = "default_growth_maker_fee_ppm")]
    pub growth_maker_fee_ppm: u32,
    /// Minimum net basis edge in ppm ABOVE full round-trip taker fees (`2 * (taker_A + taker_B)`).
    /// Must be `>= 200` (`>= 2.00 bps` net); default `220` (`2.20 bps` net -> `5.80 bps` gross cross).
    #[serde(default = "default_min_taker_edge_ppm")]
    pub min_taker_edge_ppm: i64,
    /// Minimum net edge in ppm ABOVE full round-trip maker-taker fees
    /// (`maker_entry + taker_hedge + taker_exit_A + taker_exit_B`).
    /// Must be `>= 200` (`>= 2.00 bps` net); default `220` (`2.20 bps` net -> `5.20 bps` gross cross).
    #[serde(default = "default_min_maker_edge_ppm")]
    pub min_maker_edge_ppm: i64,
    /// Minimum bid-ask spread on the thinner DEX in ppm (`1_000 = 10.00 bps`) to activate passive ALO making.
    #[serde(default = "default_min_maker_spread_ppm")]
    pub min_maker_spread_ppm: i64,
    /// Minimum expected 24h net funding carry in ppm (`0` = non-negative, positive = hurdle).
    #[serde(default = "default_min_24h_funding_carry_ppm")]
    pub min_24h_funding_carry_ppm: i64,
    /// Conservative holding horizon in hours used to attribute funding carry to paired entry PnL.
    #[serde(default = "default_expected_hold_hours")]
    pub expected_hold_hours: u32,
    /// Total USDC capital allocated to this strategy in `UsdE8` (default: `$20,000`).
    #[serde(default = "default_total_capital_usd_e8")]
    pub total_capital_usd_e8: i128,
    /// Fraction of total capital strictly held as idle USDC buffer for margin top-ups (`3_000 = 30%`).
    #[serde(default = "default_idle_usdc_reserve_bps")]
    pub idle_usdc_reserve_bps: u32,
    /// Hard maximum isolated leverage in bps (`25_000 = 2.5x`, cannot exceed `25_000`).
    #[serde(default = "default_max_isolated_leverage_bps")]
    pub max_isolated_leverage_bps: u32,
    /// Target effective isolated leverage per leg in bps (`20_000 = 2.0x`).
    #[serde(default = "default_effective_leverage_bps")]
    pub effective_leverage_bps: u32,
    /// Margin ratio floor in bps (`2_500 = 25%`); below this emits `UpdateIsolatedMargin` top-up.
    #[serde(default = "default_min_margin_ratio_bps")]
    pub min_margin_ratio_bps: i32,
    /// Margin ratio restoration target in bps (`4_000 = 40%`) after an automated top-up.
    #[serde(default = "default_target_margin_ratio_bps")]
    pub target_margin_ratio_bps: i32,
    /// Emergency basis blowout ceiling in bps (`100 = 1.00%`); above this flattens BOTH legs.
    #[serde(default = "default_max_basis_blowout_bps")]
    pub max_basis_blowout_bps: u32,
    /// Maximum single-leg notional per trade in `UsdE8` (default: `$1,000`).
    #[serde(default = "default_max_leg_notional_usd_e8")]
    pub max_leg_notional_usd_e8: i128,
    /// Minimum single-leg notional per trade in `UsdE8` (default: `$100`).
    #[serde(default = "default_min_leg_notional_usd_e8")]
    pub min_leg_notional_usd_e8: i128,
    /// Maximum fraction of displayed top-of-book depth taken per leg (`5_000 = 50%`).
    #[serde(default = "default_max_tob_fill_fraction_bps")]
    pub max_tob_fill_fraction_bps: u32,
    /// Maximum simultaneous open cross-DEX pairs (bounded memory & risk).
    #[serde(default = "default_max_open_pairs")]
    pub max_open_pairs: usize,
    /// Maximum monotonic timestamp skew between leg A and leg B quotes (ns, default: 30s).
    #[serde(default = "default_max_leg_skew_ns")]
    pub max_leg_skew_ns: u64,
    /// Maximum monotonic age of either leg's quote relative to current event `wire_recv_mono_ns`
    /// (ns, default: 15s). Quotes older than this are rejected on both entry and close.
    #[serde(default = "default_max_quote_age_ns")]
    pub max_quote_age_ns: u64,
    /// Fallback per-asset `szDecimals` used only when not supplied by live `hip3_dex_meta`
    /// or `coin_sz_decimals` (default: `2` = 0.01 share increments).
    #[serde(default = "default_sz_decimals")]
    pub default_sz_decimals: u8,
    /// Optional explicit per-coin `szDecimals` overrides (e.g. `"xyz:NVDA": 2`).
    #[serde(default)]
    pub coin_sz_decimals: BTreeMap<String, u8>,
    /// Per-retry adverse limit-price widening in bps for failed/unfilled emergency flattens
    /// (`LegMismatch` / `Flattening` retries; capped at 20 bps).
    #[serde(default = "default_emergency_retry_slippage_step_bps")]
    pub emergency_retry_slippage_step_bps: u32,
    /// Maximum monotonic timestamp skew between legs to trigger basis-blowout flatten (ns, default: 250ms).
    /// Prevents false basis-blowout triggers when one leg updates slightly ahead of the other during a jump.
    #[serde(default = "default_basis_blowout_sync_window_ns")]
    pub basis_blowout_sync_window_ns: u64,
    /// Monotonic intent validity window added to `event.timings.wire_recv_mono_ns` (ns, default: 60s).
    #[serde(default = "default_intent_ttl_ns")]
    pub intent_ttl_ns: u64,
    /// Minimum monotonic cooldown between re-entries on the same pair (ns, default: 30s).
    #[serde(default = "default_entry_cooldown_ns")]
    pub entry_cooldown_ns: u64,
    /// Normal exit funding carry threshold in ppm (exit when funding turns negative below this).
    #[serde(default = "default_exit_funding_carry_ppm")]
    pub exit_funding_carry_ppm: i64,
    /// Failed flatten attempts tolerated per pair (`LegMismatch` or `Flattening`) before the
    /// strategy stops retrying and requests a runner HALT (venue-level cancel + flatten) (M11).
    #[serde(default = "default_max_flatten_retries")]
    pub max_flatten_retries: u32,
}

fn default_dexes() -> Vec<String> {
    vec!["xyz".to_string(), "io".to_string(), "para".to_string()]
}

fn default_symbol_aliases() -> BTreeMap<String, String> {
    let mut m = BTreeMap::new();
    m.insert("ANTH".to_string(), "ANT".to_string());
    m
}

fn default_dex_fee_scales_bps() -> BTreeMap<String, u32> {
    let mut m = BTreeMap::new();
    m.insert("xyz".to_string(), 10_000);
    m.insert("io".to_string(), 10_000);
    m.insert("para".to_string(), 10_000);
    m
}

fn default_deep_hedge_dex() -> String {
    "xyz".to_string()
}

fn default_agent_key_env() -> String {
    "DEFI_HIP3_AGENT_KEY".to_string()
}

fn default_main_address_env() -> String {
    "DEFI_HIP3_MAIN_ADDRESS".to_string()
}

const fn default_max_oracle_diff_bps() -> u32 {
    15
}

const fn default_max_deployer_fee_scale_bps() -> u32 {
    10_000
}

const fn default_true() -> bool {
    true
}

const fn default_growth_taker_fee_ppm() -> u32 {
    450 // Conservative measured Tier-0 base fee (4.50 bps); 90 ppm is [ASSUMPTION] until verified (M9)
}

const fn default_growth_maker_fee_ppm() -> u32 {
    150 // Conservative measured Tier-0 base fee (1.50 bps); 30 ppm is [ASSUMPTION] until verified (M9)
}

const fn default_min_taker_edge_ppm() -> i64 {
    220
}

const fn default_min_maker_edge_ppm() -> i64 {
    220
}

const fn default_min_maker_spread_ppm() -> i64 {
    1_000
}

const fn default_min_24h_funding_carry_ppm() -> i64 {
    0
}

const fn default_expected_hold_hours() -> u32 {
    24
}

const fn default_total_capital_usd_e8() -> i128 {
    2_000_000_000_000 // $20,000
}

const fn default_idle_usdc_reserve_bps() -> u32 {
    3_000 // 30%
}

const fn default_max_isolated_leverage_bps() -> u32 {
    25_000 // 2.5x
}

const fn default_effective_leverage_bps() -> u32 {
    20_000 // 2.0x
}

const fn default_min_margin_ratio_bps() -> i32 {
    2_500 // 25%
}

const fn default_target_margin_ratio_bps() -> i32 {
    4_000 // 40%
}

const fn default_max_basis_blowout_bps() -> u32 {
    100 // 100 bps
}

const fn default_max_leg_notional_usd_e8() -> i128 {
    100_000_000_000 // $1,000
}

const fn default_min_leg_notional_usd_e8() -> i128 {
    10_000_000_000 // $100
}

const fn default_max_tob_fill_fraction_bps() -> u32 {
    5_000 // 50%
}

const fn default_max_open_pairs() -> usize {
    6
}

const fn default_max_leg_skew_ns() -> u64 {
    30_000_000_000 // 30s
}

const fn default_max_quote_age_ns() -> u64 {
    15_000_000_000 // 15s
}

const fn default_sz_decimals() -> u8 {
    2
}

const fn default_emergency_retry_slippage_step_bps() -> u32 {
    10
}

const fn default_basis_blowout_sync_window_ns() -> u64 {
    250_000_000 // 250ms
}

const fn default_intent_ttl_ns() -> u64 {
    60_000_000_000 // 60s
}

const fn default_entry_cooldown_ns() -> u64 {
    30_000_000_000 // 30s
}

const fn default_max_flatten_retries() -> u32 {
    5
}

const fn default_exit_funding_carry_ppm() -> i64 {
    -100 // -1.0 bps / 24h
}

impl Default for Hip3CrossDexConfig {
    fn default() -> Self {
        Self {
            dexes: default_dexes(),
            symbol_aliases: default_symbol_aliases(),
            dex_fee_scales_bps: default_dex_fee_scales_bps(),
            deep_hedge_dex: default_deep_hedge_dex(),
            agent_key_env: default_agent_key_env(),
            main_address_env: default_main_address_env(),
            max_oracle_diff_bps: default_max_oracle_diff_bps(),
            max_deployer_fee_scale_bps: default_max_deployer_fee_scale_bps(),
            require_growth_mode: true,
            allow_maker_taker: false,
            growth_taker_fee_ppm: default_growth_taker_fee_ppm(),
            growth_maker_fee_ppm: default_growth_maker_fee_ppm(),
            min_taker_edge_ppm: default_min_taker_edge_ppm(),
            min_maker_edge_ppm: default_min_maker_edge_ppm(),
            min_maker_spread_ppm: default_min_maker_spread_ppm(),
            min_24h_funding_carry_ppm: default_min_24h_funding_carry_ppm(),
            expected_hold_hours: default_expected_hold_hours(),
            total_capital_usd_e8: default_total_capital_usd_e8(),
            idle_usdc_reserve_bps: default_idle_usdc_reserve_bps(),
            max_isolated_leverage_bps: default_max_isolated_leverage_bps(),
            effective_leverage_bps: default_effective_leverage_bps(),
            min_margin_ratio_bps: default_min_margin_ratio_bps(),
            target_margin_ratio_bps: default_target_margin_ratio_bps(),
            max_basis_blowout_bps: default_max_basis_blowout_bps(),
            max_leg_notional_usd_e8: default_max_leg_notional_usd_e8(),
            min_leg_notional_usd_e8: default_min_leg_notional_usd_e8(),
            max_tob_fill_fraction_bps: default_max_tob_fill_fraction_bps(),
            max_open_pairs: default_max_open_pairs(),
            max_leg_skew_ns: default_max_leg_skew_ns(),
            max_quote_age_ns: default_max_quote_age_ns(),
            default_sz_decimals: default_sz_decimals(),
            coin_sz_decimals: BTreeMap::new(),
            emergency_retry_slippage_step_bps: default_emergency_retry_slippage_step_bps(),
            basis_blowout_sync_window_ns: default_basis_blowout_sync_window_ns(),
            intent_ttl_ns: default_intent_ttl_ns(),
            entry_cooldown_ns: default_entry_cooldown_ns(),
            exit_funding_carry_ppm: default_exit_funding_carry_ppm(),
            max_flatten_retries: default_max_flatten_retries(),
        }
    }
}

impl Hip3CrossDexConfig {
    /// Validates hard operator and safety invariants before instantiating the strategy.
    pub fn validate(&self) -> Result<(), Hip3ConfigError> {
        if self.dexes.len() < 2 {
            return Err(Hip3ConfigError::Invalid(
                "at least 2 HIP-3 DEXs must be configured".into(),
            ));
        }
        if self.max_oracle_diff_bps == 0 || self.max_oracle_diff_bps > 15 {
            return Err(Hip3ConfigError::Invalid(format!(
                "max_oracle_diff_bps={} must be in 1..=15 to guard against cross-DEX scale mismatches",
                self.max_oracle_diff_bps
            )));
        }
        if self.max_deployer_fee_scale_bps == 0 || self.max_deployer_fee_scale_bps > 10_000 {
            return Err(Hip3ConfigError::Invalid(format!(
                "max_deployer_fee_scale_bps={} must be in 1..=10_000 (<= 1.0x)",
                self.max_deployer_fee_scale_bps
            )));
        }
        if self.max_isolated_leverage_bps < 10_000
            || self.max_isolated_leverage_bps > HARD_MAX_ISOLATED_LEVERAGE_BPS
        {
            return Err(Hip3ConfigError::Invalid(format!(
                "max_isolated_leverage_bps={} must be in 10_000..={HARD_MAX_ISOLATED_LEVERAGE_BPS} (<= 2.5x)",
                self.max_isolated_leverage_bps
            )));
        }
        if self.effective_leverage_bps < 10_000
            || self.effective_leverage_bps > self.max_isolated_leverage_bps
        {
            return Err(Hip3ConfigError::Invalid(format!(
                "effective_leverage_bps={} must be in 10_000..={}",
                self.effective_leverage_bps, self.max_isolated_leverage_bps
            )));
        }
        if self.idle_usdc_reserve_bps < 3_000 || self.idle_usdc_reserve_bps >= 10_000 {
            return Err(Hip3ConfigError::Invalid(format!(
                "idle_usdc_reserve_bps={} must be in 3_000..10_000 (>= 30% idle USDC shield)",
                self.idle_usdc_reserve_bps
            )));
        }
        if self.min_margin_ratio_bps < 2_500 || self.min_margin_ratio_bps >= self.target_margin_ratio_bps
        {
            return Err(Hip3ConfigError::Invalid(format!(
                "min_margin_ratio_bps={} must be >= 2_500 and < target_margin_ratio_bps={}",
                self.min_margin_ratio_bps, self.target_margin_ratio_bps
            )));
        }
        if self.total_capital_usd_e8 <= 0
            || self.min_leg_notional_usd_e8 <= 0
            || self.max_leg_notional_usd_e8 < self.min_leg_notional_usd_e8
        {
            return Err(Hip3ConfigError::Invalid(
                "capital and notional bounds must be strictly positive with min <= max".into(),
            ));
        }
        if self.max_tob_fill_fraction_bps == 0 || self.max_tob_fill_fraction_bps > 10_000 {
            return Err(Hip3ConfigError::Invalid(
                "max_tob_fill_fraction_bps must be in 1..=10_000".into(),
            ));
        }
        if self.max_open_pairs == 0 || self.max_open_pairs > 64 {
            return Err(Hip3ConfigError::Invalid(
                "max_open_pairs must be in 1..=64".into(),
            ));
        }
        if self.min_taker_edge_ppm < 200 {
            return Err(Hip3ConfigError::Invalid(format!(
                "min_taker_edge_ppm={} must be >= 200 (>= 2.00 bps net AFTER round-trip taker fees)",
                self.min_taker_edge_ppm
            )));
        }
        if self.min_maker_edge_ppm < 200 {
            return Err(Hip3ConfigError::Invalid(format!(
                "min_maker_edge_ppm={} must be >= 200 (>= 2.00 bps net AFTER round-trip fees)",
                self.min_maker_edge_ppm
            )));
        }
        if self.max_quote_age_ns == 0 {
            return Err(Hip3ConfigError::Invalid(
                "max_quote_age_ns must be > 0 to enforce quote freshness".into(),
            ));
        }
        if self.default_sz_decimals > 8 {
            return Err(Hip3ConfigError::Invalid(format!(
                "default_sz_decimals={} must be <= 8",
                self.default_sz_decimals
            )));
        }
        for (coin, &dec) in &self.coin_sz_decimals {
            if dec > 8 {
                return Err(Hip3ConfigError::Invalid(format!(
                    "coin_sz_decimals['{coin}']={dec} must be <= 8"
                )));
            }
        }
        if self.max_flatten_retries == 0 || self.max_flatten_retries > 20 {
            return Err(Hip3ConfigError::Invalid(format!(
                "max_flatten_retries={} must be in 1..=20 (bounded retries, then HALT)",
                self.max_flatten_retries
            )));
        }
        if self.emergency_retry_slippage_step_bps > MAX_EMERGENCY_CLOSE_SLIPPAGE_BPS {
            return Err(Hip3ConfigError::Invalid(format!(
                "emergency_retry_slippage_step_bps={} must be <= {MAX_EMERGENCY_CLOSE_SLIPPAGE_BPS}",
                self.emergency_retry_slippage_step_bps
            )));
        }
        Ok(())
    }

    /// Integer isolated leverage value (`<= 2`) safe to send via Hyperliquid `updateLeverage`.
    pub const fn startup_isolated_leverage_u32(&self) -> u32 {
        let lev = self.effective_leverage_bps / 10_000;
        if lev == 0 { 1 } else { lev }
    }

    /// `UpdateLeverage` (`is_cross: false`, `leverage <= 2`) setup actions for `coins`, which the
    /// live runner sends before the strategy can trade them, so positions open at the isolated
    /// leverage the liquidation shield assumes (H-K).
    pub fn startup_leverage_actions(&self, coins: &[(String, String)]) -> Vec<HyperliquidActionKind> {
        let lev = self.startup_isolated_leverage_u32();
        coins
            .iter()
            .map(|(dex, coin)| HyperliquidActionKind::UpdateLeverage {
                dex: dex.clone(),
                coin: coin.clone(),
                leverage: lev,
                is_cross: false,
            })
            .collect()
    }
}

/// Optional protocol metadata frame delivered via `StateUpdate::CustomJson` (`kind = "hip3_dex_meta"`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Hip3DexMetaUpdate {
    pub dex: String,
    #[serde(default)]
    pub coin: Option<String>,
    #[serde(default)]
    pub deployer_fee_scale_bps: Option<u32>,
    #[serde(default)]
    pub is_delisted: Option<bool>,
    #[serde(default)]
    pub near_earnings_halt: Option<bool>,
    #[serde(default)]
    pub max_leverage: Option<u32>,
    #[serde(default)]
    pub sz_decimals: Option<u8>,
}

/// Optional clearinghouse isolated-margin update via `StateUpdate::CustomJson` (`kind = "hip3_margin_state"`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Hip3MarginStateUpdate {
    pub dex: String,
    pub coin: String,
    /// Side of the isolated position (`true` = long, i.e. clearinghouse `szi > 0`); required so a
    /// top-up is never sent to the wrong side.
    pub is_long: bool,
    /// Current isolated leg equity in `UsdE8`.
    pub equity_usd_e8: i128,
    /// Current isolated leg notional in `UsdE8` (`> 0`).
    pub notional_usd_e8: i128,
}

/// Auditable decision & guard rejection counters exposed by [`Hip3CrossDexStrategy`].
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Hip3StrategyStats {
    pub events_seen: u64,
    pub snapshots_processed: u64,
    pub meta_updates_applied: u64,
    pub margin_updates_applied: u64,
    pub rejected_unknown_dex: u64,
    pub rejected_invalid_book: u64,
    pub rejected_stale_leg: u64,
    pub rejected_oracle_parity: u64,
    pub rejected_growth_mode: u64,
    pub rejected_fee_scale: u64,
    pub rejected_delisted_or_halt: u64,
    pub rejected_insufficient_edge: u64,
    pub rejected_negative_funding: u64,
    pub rejected_capital_or_size: u64,
    pub taker_entries: u64,
    pub maker_taker_entries: u64,
    pub maker_hedges_emitted: u64,
    pub maker_entries_aborted: u64,
    pub leg_mismatches_detected: u64,
    pub leg_mismatch_flattens: u64,
    pub close_retries: u64,
    pub close_skipped_missing_or_stale_quote: u64,
    pub unknown_intent_outcomes: u64,
    pub margin_topup_rollbacks: u64,
    pub margin_topups_emitted: u64,
    pub basis_blowout_flattens: u64,
    pub delist_halt_flattens: u64,
    pub reserve_exhausted_flattens: u64,
    pub normal_exits: u64,
    /// Pairs whose flatten failed `max_flatten_retries` times and were handed to a runner HALT.
    pub flatten_retries_exhausted: u64,
    /// Entry legs (taker, maker or hedge) that executed only part of their size.
    pub partial_entry_fills: u64,
    /// Pairs whose entry legs filled unequal non-zero sizes and were flattened on both legs.
    pub unequal_entry_fill_flattens: u64,
    /// Close or mismatch-flatten orders that executed only part of their size; the rest is
    /// retried without counting toward `max_flatten_retries`.
    pub partial_close_fills: u64,
}

struct SnapshotInput<'a> {
    dex: &'a str,
    coin: &'a str,
    bid_e8: i64,
    ask_e8: i64,
    bid_sz_e8: i64,
    ask_sz_e8: i64,
    oracle_e8: i64,
    funding_hourly_e8: i64,
    growth_mode: bool,
    only_isolated: bool,
}

#[derive(Debug, Clone)]
struct DexQuote {
    dex: String,
    coin: String,
    bid_e8: i64,
    ask_e8: i64,
    bid_sz_e8: i64,
    ask_sz_e8: i64,
    oracle_e8: i64,
    funding_hourly_e8: i64,
    growth_mode: bool,
    only_isolated: bool,
    recv_mono_ns: u64,
}

impl DexQuote {
    #[inline]
    fn mid_e8(&self) -> i64 {
        let sum = (self.bid_e8 as i128) + (self.ask_e8 as i128);
        (sum / 2) as i64
    }

    #[inline]
    fn spread_ppm(&self) -> i64 {
        let mid = self.mid_e8() as i128;
        if mid <= 0 {
            return i64::MAX;
        }
        let spread = (self.ask_e8 as i128) - (self.bid_e8 as i128);
        ((spread * PPM_SCALE) / mid) as i64
    }
}

#[derive(Debug, Clone, Default)]
struct CoinMetaState {
    deployer_fee_scale_bps: Option<u32>,
    is_delisted: bool,
    near_earnings_halt: bool,
    max_leverage: Option<u32>,
    sz_decimals: Option<u8>,
}

#[derive(Debug, Clone)]
struct IsolatedLegPosition {
    dex: String,
    coin: String,
    is_long: bool,
    entry_px_e8: i64,
    qty_e8: i64,
    isolated_margin_usd_e8: i128,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LegOrderStatus {
    Pending { intent_id: u64 },
    Confirmed,
    NeedsSubmit,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum PairState {
    /// Maker-taker mode: ONLY the passive post-only (`Alo`) maker order is in-flight.
    PendingMaker {
        maker_is_long: bool,
        maker_intent_id: u64,
        hedge_fee_ppm: u32,
        hedge_expected_gross_e8: i128,
    },
    /// Maker-taker mode: Maker ALO confirmed; offsetting IOC taker hedge must be emitted next.
    AwaitingTakerHedge {
        maker_is_long: bool,
        hedge_fee_ppm: u32,
        hedge_expected_gross_e8: i128,
    },
    /// Maker-taker mode: Offsetting IOC taker hedge is in-flight (`hedge_intent_id`).
    PendingTakerHedge {
        maker_is_long: bool,
        hedge_intent_id: u64,
    },
    /// Taker-taker mode: Both IOC entry legs submitted; awaiting terminal outcomes for both.
    PendingEntry {
        long_status: LegOrderStatus,
        short_status: LegOrderStatus,
    },
    /// Both entry legs confirmed; position is delta-hedged and monitored by liquidation shield.
    OpenHedged,
    /// Unhedged leg exposure after one leg filled (fully or partly; the leg's `qty_e8` is what
    /// filled) and the other filled nothing (Rejected/Reverted/Dropped).
    /// Must keep emitting `is_risk_reducing = true` `reduce_only` IOC flatten orders until flat.
    LegMismatch {
        exposed_is_long: bool,
        flatten_intent_id: Option<u64>,
        retry_count: u32,
    },
    /// Closing an open hedged pair; NOT removed until BOTH close legs confirm.
    Flattening {
        reason: FlattenReason,
        long_close: LegOrderStatus,
        short_close: LegOrderStatus,
        retry_count: u32,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum PendingIntentRef {
    EntryMaker {
        pair_key: String,
    },
    EntryTakerHedge {
        pair_key: String,
    },
    EntryTakerLeg {
        pair_key: String,
        is_long_leg: bool,
    },
    MismatchFlatten {
        pair_key: String,
    },
    CloseLeg {
        pair_key: String,
        is_long_leg: bool,
    },
    MarginTopup {
        dex: String,
        coin: String,
        is_long: bool,
        delta_usd_e8: i128,
    },
}

#[derive(Debug, Clone)]
struct OpenPairPosition {
    pair_key: String,
    canonical_symbol: String,
    long_leg: IsolatedLegPosition,
    short_leg: IsolatedLegPosition,
    opened_mono_ns: u64,
    state: PairState,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EntryMode {
    TakerTaker,
    MakerTakerLongMaker,
    MakerTakerShortMaker,
}

#[derive(Debug, Clone, Copy)]
struct EvaluatedCandidate {
    long_is_a: bool,
    mode: EntryMode,
    entry_edge_ppm: i64,
    funding_24h_ppm: i64,
    long_fee_ppm: u32,
    short_fee_ppm: u32,
    exit_long_fee_ppm: u32,
    exit_short_fee_ppm: u32,
    long_px_e8: i64,
    short_px_e8: i64,
    max_qty_e8: i64,
}

/// Pure, synchronous Hyperliquid Cross-HIP-3-DEX (`xyz` <-> `io` <-> `para`) strategy engine.
#[derive(Debug)]
pub struct Hip3CrossDexStrategy {
    cfg: Hip3CrossDexConfig,
    allowed_dexes: BTreeSet<String>,
    dex_fee_scales_bps: BTreeMap<String, u32>,
    coin_meta: BTreeMap<String, CoinMetaState>,
    /// Quotes grouped by canonical base symbol (e.g. `"NVDA"` -> quotes on `xyz`, `io`, `para`).
    quotes_by_symbol: BTreeMap<String, Vec<DexQuote>>,
    tracked_coin_count: usize,
    /// Active cross-DEX pairs (pending entry, open hedged, mismatch recovery, or flattening)
    /// keyed by canonical pair key (`"SYM:dex_a|dex_b"`).
    open_positions: BTreeMap<String, OpenPairPosition>,
    /// In-flight intents keyed by strategy-allocated monotonic `intent_id` for exact outcome routing.
    pending_intents: BTreeMap<u64, PendingIntentRef>,
    /// Strictly increasing monotonic intent identifier (`>= 1`).
    next_intent_id: u64,
    /// Last monotonic event timestamp observed via `on_event` (used for deterministic cooldowns).
    last_event_mono_ns: u64,
    /// Last entry/exit timestamp per pair key to avoid churn.
    last_pair_action_mono_ns: BTreeMap<String, u64>,
    /// Active margin allocated across open isolated legs (`UsdE8`).
    allocated_margin_usd_e8: i128,
    /// Dedicated 30%+ idle USDC liquidation-shield reserve (`UsdE8`).
    idle_usdc_reserve_e8: i128,
    /// Deployable active margin budget (`70%` of total capital, `UsdE8`).
    deployable_margin_cap_e8: i128,
    stats: Hip3StrategyStats,
    chains: [ChainId; 1],
    /// First reason the runner must HALT (see [`DefiStrategy::requested_halt`]).
    halt_request: Option<String>,
}

impl Hip3CrossDexStrategy {
    pub fn new(cfg: Hip3CrossDexConfig) -> Result<Self, Hip3ConfigError> {
        cfg.validate()?;
        let allowed_dexes: BTreeSet<String> = cfg
            .dexes
            .iter()
            .map(|d| d.trim().to_ascii_lowercase())
            .collect();
        let dex_fee_scales_bps = cfg
            .dex_fee_scales_bps
            .iter()
            .map(|(k, &v)| (k.trim().to_ascii_lowercase(), v))
            .collect();

        // Reserve strictly >= 30% of capital as idle USDC buffer (round UP for reserve).
        let idle_reserve = ceil_div_i128(
            cfg.total_capital_usd_e8
                .saturating_mul(cfg.idle_usdc_reserve_bps as i128),
            BPS_SCALE,
        );
        let deployable_cap = cfg.total_capital_usd_e8.saturating_sub(idle_reserve).max(0);

        Ok(Self {
            cfg,
            allowed_dexes,
            dex_fee_scales_bps,
            coin_meta: BTreeMap::new(),
            quotes_by_symbol: BTreeMap::new(),
            tracked_coin_count: 0,
            open_positions: BTreeMap::new(),
            pending_intents: BTreeMap::new(),
            next_intent_id: 1,
            last_event_mono_ns: 0,
            last_pair_action_mono_ns: BTreeMap::new(),
            allocated_margin_usd_e8: 0,
            idle_usdc_reserve_e8: idle_reserve,
            deployable_margin_cap_e8: deployable_cap,
            stats: Hip3StrategyStats::default(),
            chains: [ChainId::HyperEvm],
            halt_request: None,
        })
    }

    pub fn config(&self) -> &Hip3CrossDexConfig {
        &self.cfg
    }

    pub fn stats(&self) -> &Hip3StrategyStats {
        &self.stats
    }

    pub fn open_pair_count(&self) -> usize {
        self.open_positions.len()
    }

    pub fn hedged_pair_count(&self) -> usize {
        self.open_positions
            .values()
            .filter(|p| matches!(p.state, PairState::OpenHedged))
            .count()
    }

    pub fn pending_intent_count(&self) -> usize {
        self.pending_intents.len()
    }

    pub fn is_pair_in_leg_mismatch(&self, pair_key: &str) -> bool {
        self.open_positions
            .get(pair_key)
            .is_some_and(|p| matches!(p.state, PairState::LegMismatch { .. }))
    }

    pub fn is_pair_flattening(&self, pair_key: &str) -> bool {
        self.open_positions
            .get(pair_key)
            .is_some_and(|p| matches!(p.state, PairState::Flattening { .. }))
    }

    fn alloc_intent_id(&mut self) -> u64 {
        let id = self.next_intent_id;
        self.next_intent_id = self.next_intent_id.saturating_add(1).max(1);
        id
    }

    fn coin_sz_decimals(&self, coin: &str) -> u8 {
        if let Some(meta) = self.coin_meta.get(coin)
            && let Some(dec) = meta.sz_decimals
        {
            return dec;
        }
        if let Some(&dec) = self.cfg.coin_sz_decimals.get(coin) {
            return dec;
        }
        self.cfg.default_sz_decimals
    }

    #[inline]
    fn is_quote_fresh(&self, q: &DexQuote, now_mono_ns: u64) -> bool {
        now_mono_ns.saturating_sub(q.recv_mono_ns) <= self.cfg.max_quote_age_ns
    }

    pub fn idle_usdc_reserve_e8(&self) -> UsdE8 {
        UsdE8(self.idle_usdc_reserve_e8)
    }

    pub fn allocated_margin_usd_e8(&self) -> UsdE8 {
        UsdE8(self.allocated_margin_usd_e8)
    }

    fn canonical_symbol(&self, coin: &str) -> String {
        let raw = match coin.split_once(':') {
            Some((_, sym)) => sym,
            None => coin,
        };
        let upper = raw.trim().to_ascii_uppercase();
        self.cfg
            .symbol_aliases
            .get(&upper)
            .cloned()
            .unwrap_or(upper)
    }

    fn effective_fee_scale_bps(&self, dex: &str, coin: &str) -> Option<u32> {
        if let Some(meta) = self.coin_meta.get(coin)
            && let Some(scale) = meta.deployer_fee_scale_bps
        {
            return Some(scale);
        }
        self.dex_fee_scales_bps.get(dex).copied()
    }

    fn is_delisted_or_halted(&self, coin: &str) -> bool {
        self.coin_meta
            .get(coin)
            .is_some_and(|m| m.is_delisted || m.near_earnings_halt)
    }

    fn apply_meta_update(
        &mut self,
        upd: Hip3DexMetaUpdate,
        now_mono_ns: u64,
        out: &mut Vec<DefiIntent>,
    ) {
        let dex = upd.dex.trim().to_ascii_lowercase();
        if let Some(coin) = upd.coin {
            if !self.coin_meta.contains_key(&coin) && self.coin_meta.len() >= MAX_TRACKED_COINS {
                return;
            }
            let entry = self.coin_meta.entry(coin.clone()).or_default();
            if let Some(scale) = upd.deployer_fee_scale_bps {
                entry.deployer_fee_scale_bps = Some(scale);
            }
            if let Some(delisted) = upd.is_delisted {
                entry.is_delisted = delisted;
            }
            if let Some(halt) = upd.near_earnings_halt {
                entry.near_earnings_halt = halt;
            }
            if let Some(max_lev) = upd.max_leverage {
                entry.max_leverage = Some(max_lev);
            }
            if let Some(sz_dec) = upd.sz_decimals
                && sz_dec <= 8
            {
                entry.sz_decimals = Some(sz_dec);
            }
            self.stats.meta_updates_applied += 1;

            if entry.is_delisted || entry.near_earnings_halt {
                self.flatten_positions_for_coin(&coin, now_mono_ns, FlattenReason::DelistOrHalt, out);
            }
        } else if let Some(scale) = upd.deployer_fee_scale_bps {
            self.dex_fee_scales_bps.insert(dex, scale);
            self.stats.meta_updates_applied += 1;
        }
    }

    fn apply_margin_state_update(
        &mut self,
        upd: Hip3MarginStateUpdate,
        now_mono_ns: u64,
        out: &mut Vec<DefiIntent>,
    ) {
        if upd.notional_usd_e8 <= 0 {
            return;
        }
        self.stats.margin_updates_applied += 1;

        let margin_ratio_bps = floor_div_i128(
            upd.equity_usd_e8.saturating_mul(BPS_SCALE),
            upd.notional_usd_e8,
        );
        if margin_ratio_bps >= self.cfg.min_margin_ratio_bps as i128 {
            return;
        }

        let target_equity = ceil_div_i128(
            upd.notional_usd_e8
                .saturating_mul(self.cfg.target_margin_ratio_bps as i128),
            BPS_SCALE,
        );
        let needed_topup = target_equity.saturating_sub(upd.equity_usd_e8);
        if needed_topup <= 0 {
            return;
        }

        if needed_topup <= self.idle_usdc_reserve_e8 {
            self.idle_usdc_reserve_e8 -= needed_topup;
            // Also reflect top-up on any tracked leg of the same position side.
            for pos in self.open_positions.values_mut() {
                let leg = if upd.is_long {
                    &mut pos.long_leg
                } else {
                    &mut pos.short_leg
                };
                if leg.coin == upd.coin && leg.dex == upd.dex {
                    leg.isolated_margin_usd_e8 =
                        leg.isolated_margin_usd_e8.saturating_add(needed_topup);
                }
            }
            self.stats.margin_topups_emitted += 1;
            let intent = self.build_margin_topup_intent(
                &upd.dex,
                &upd.coin,
                upd.is_long,
                UsdE8(needed_topup),
                now_mono_ns,
            );
            out.push(intent);
        } else {
            self.flatten_positions_for_coin(
                &upd.coin,
                now_mono_ns,
                FlattenReason::ReserveExhausted,
                out,
            );
        }
    }

    fn handle_dex_snapshot(
        &mut self,
        snap: SnapshotInput<'_>,
        now_mono_ns: u64,
        out: &mut Vec<DefiIntent>,
    ) {
        self.stats.snapshots_processed += 1;
        let dex = snap.dex.trim().to_ascii_lowercase();
        if !self.allowed_dexes.contains(&dex) {
            self.stats.rejected_unknown_dex += 1;
            return;
        }

        // Fail loudly / reject malformed, zero, negative, or crossed books.
        if snap.bid_e8 <= 0
            || snap.ask_e8 <= 0
            || snap.bid_e8 >= snap.ask_e8
            || snap.bid_sz_e8 <= 0
            || snap.ask_sz_e8 <= 0
            || snap.oracle_e8 <= 0
        {
            self.stats.rejected_invalid_book += 1;
            return;
        }

        let canonical_sym = self.canonical_symbol(snap.coin);
        let new_quote = DexQuote {
            dex: dex.clone(),
            coin: snap.coin.to_string(),
            bid_e8: snap.bid_e8,
            ask_e8: snap.ask_e8,
            bid_sz_e8: snap.bid_sz_e8,
            ask_sz_e8: snap.ask_sz_e8,
            oracle_e8: snap.oracle_e8,
            funding_hourly_e8: snap.funding_hourly_e8,
            growth_mode: snap.growth_mode,
            only_isolated: snap.only_isolated,
            recv_mono_ns: now_mono_ns,
        };

        // Update quote in bounded map (in-place when coin already exists).
        let bucket = self.quotes_by_symbol.entry(canonical_sym.clone()).or_default();
        if let Some(existing) = bucket
            .iter_mut()
            .find(|q| q.dex == dex && q.coin == snap.coin)
        {
            *existing = new_quote;
        } else {
            if self.tracked_coin_count >= MAX_TRACKED_COINS {
                return;
            }
            bucket.push(new_quote);
            self.tracked_coin_count += 1;
        }

        // Stage 0: Flush pending lifecycle follow-ups (confirmed maker -> taker hedge,
        // LegMismatch flatten retries, and Flattening close leg retries) with freshest books.
        self.flush_pending_lifecycle_actions(now_mono_ns, out);

        // Stage 1: ALWAYS run Isolated-Margin Liquidation Shield for any open hedged position on this symbol FIRST.
        self.check_liquidation_shield_for_symbol(&canonical_sym, now_mono_ns, out);

        // Stage 2: Evaluate cross-DEX entry opportunities against peer DEX quotes on this symbol.
        self.evaluate_symbol_pairs(&canonical_sym, &dex, snap.coin, now_mono_ns, out);
    }

    /// Emits any queued post-outcome follow-up orders:
    /// 1. Offsetting IOC taker hedge for any `AwaitingTakerHedge` pair whose ALO maker confirmed.
    /// 2. `is_risk_reducing = true` IOC flatten (or retry) for any `LegMismatch` pair.
    /// 3. `is_risk_reducing = true` IOC close leg retries for any `Flattening` pair.
    fn flush_pending_lifecycle_actions(&mut self, now_mono_ns: u64, out: &mut Vec<DefiIntent>) {
        let keys: Vec<String> = self.open_positions.keys().cloned().collect();
        for pair_key in keys {
            let state_snapshot = match self.open_positions.get(&pair_key) {
                Some(p) => p.state.clone(),
                None => continue,
            };
            match state_snapshot {
                PairState::AwaitingTakerHedge {
                    maker_is_long,
                    hedge_fee_ppm,
                    hedge_expected_gross_e8,
                } => {
                    self.emit_pending_taker_hedge(
                        &pair_key,
                        maker_is_long,
                        hedge_fee_ppm,
                        hedge_expected_gross_e8,
                        now_mono_ns,
                        out,
                    );
                }
                PairState::LegMismatch {
                    exposed_is_long,
                    flatten_intent_id: None,
                    retry_count,
                } if retry_count < self.cfg.max_flatten_retries => {
                    self.emit_leg_mismatch_flatten(
                        &pair_key,
                        exposed_is_long,
                        retry_count,
                        now_mono_ns,
                        out,
                    );
                }
                PairState::Flattening {
                    long_close,
                    short_close,
                    retry_count,
                    ..
                } if retry_count < self.cfg.max_flatten_retries
                    && (long_close == LegOrderStatus::NeedsSubmit
                        || short_close == LegOrderStatus::NeedsSubmit) =>
                {
                    self.emit_missing_flattening_legs(&pair_key, now_mono_ns, out);
                }
                _ => {}
            }
        }
    }

    fn resolve_fresh_quote(
        &self,
        canonical_sym: &str,
        dex: &str,
        coin: &str,
        now_mono_ns: u64,
    ) -> Option<DexQuote> {
        let bucket = self.quotes_by_symbol.get(canonical_sym)?;
        let q = bucket.iter().find(|q| q.dex == dex && q.coin == coin)?;
        if !self.is_quote_fresh(q, now_mono_ns) {
            return None;
        }
        Some(q.clone())
    }

    /// Resolves a fresh, Hyperliquid-precision-rounded close price strictly from a live non-stale
    /// quote (NEVER fabricates `entry_px_e8`). Applies explicit bounded emergency retry slippage
    /// only when `retry_count > 0`.
    fn resolve_fresh_close_price_e8(
        &mut self,
        canonical_sym: &str,
        dex: &str,
        coin: &str,
        is_buy: bool,
        now_mono_ns: u64,
        retry_count: u32,
    ) -> Option<i64> {
        let Some(q) = self.resolve_fresh_quote(canonical_sym, dex, coin, now_mono_ns) else {
            self.stats.close_skipped_missing_or_stale_quote += 1;
            warn!(
                strategy = self.id(),
                dex,
                coin,
                now_mono_ns,
                max_quote_age_ns = self.cfg.max_quote_age_ns,
                "skipping close/hedge order emission: quote missing or stale (refusing to fabricate entry price)"
            );
            return None;
        };
        let raw_px = if is_buy { q.ask_e8 } else { q.bid_e8 };
        let slip_bps = retry_count
            .saturating_mul(self.cfg.emergency_retry_slippage_step_bps)
            .min(MAX_EMERGENCY_CLOSE_SLIPPAGE_BPS) as i128;
        let adjusted_px = if slip_bps == 0 {
            raw_px
        } else if is_buy {
            let widened = ceil_div_i128((raw_px as i128).saturating_mul(BPS_SCALE + slip_bps), BPS_SCALE);
            i64::try_from(widened).unwrap_or(raw_px)
        } else {
            let widened = floor_div_i128(
                (raw_px as i128).saturating_mul(BPS_SCALE.saturating_sub(slip_bps)),
                BPS_SCALE,
            );
            i64::try_from(widened.max(1)).unwrap_or(raw_px)
        };
        let sz_dec = self.coin_sz_decimals(coin);
        match round_perp_price_e8(adjusted_px, sz_dec, is_buy) {
            Ok(px) => Some(px),
            Err(err) => {
                self.stats.close_skipped_missing_or_stale_quote += 1;
                warn!(
                    strategy = self.id(),
                    dex,
                    coin,
                    adjusted_px,
                    sz_dec,
                    error = %err,
                    "failed to round close/hedge price to Hyperliquid precision"
                );
                None
            }
        }
    }

    fn emit_pending_taker_hedge(
        &mut self,
        pair_key: &str,
        maker_is_long: bool,
        hedge_fee_ppm: u32,
        hedge_expected_gross_e8: i128,
        now_mono_ns: u64,
        out: &mut Vec<DefiIntent>,
    ) {
        if self.pending_intents.len() >= MAX_PENDING_INTENTS {
            return;
        }
        let Some(pos) = self.open_positions.get(pair_key).cloned() else {
            return;
        };
        // If maker was LONG, hedge is SHORT (sell, is_buy = false); if maker was SHORT, hedge is LONG (buy, is_buy = true).
        let hedge_is_buy = !maker_is_long;
        let hedge_leg = if hedge_is_buy {
            &pos.long_leg
        } else {
            &pos.short_leg
        };
        let Some(hedge_px_e8) = self.resolve_fresh_close_price_e8(
            &pos.canonical_symbol,
            &hedge_leg.dex,
            &hedge_leg.coin,
            hedge_is_buy,
            now_mono_ns,
            0,
        ) else {
            return;
        };

        let hedge_notional_e8 = ceil_div_i128(
            (hedge_px_e8 as i128).saturating_mul(hedge_leg.qty_e8 as i128),
            SCALE as i128,
        );
        let hedge_fee_e8 = ceil_div_i128(
            hedge_notional_e8.saturating_mul(hedge_fee_ppm as i128),
            PPM_SCALE,
        );
        let hedge_intent_id = self.alloc_intent_id();
        let max_valid_mono_ns = now_mono_ns.saturating_add(self.cfg.intent_ttl_ns);

        if let Some(pos_mut) = self.open_positions.get_mut(pair_key) {
            if hedge_is_buy {
                pos_mut.long_leg.entry_px_e8 = hedge_px_e8;
            } else {
                pos_mut.short_leg.entry_px_e8 = hedge_px_e8;
            }
            pos_mut.state = PairState::PendingTakerHedge {
                maker_is_long,
                hedge_intent_id,
            };
        }
        self.pending_intents.insert(
            hedge_intent_id,
            PendingIntentRef::EntryTakerHedge {
                pair_key: pair_key.to_string(),
            },
        );
        self.stats.maker_hedges_emitted += 1;

        out.push(DefiIntent::HyperliquidAction(HyperliquidOrderAction {
            intent_id: hedge_intent_id,
            strategy_id: self.id().to_string(),
            action: HyperliquidActionKind::PlaceOrder {
                dex: hedge_leg.dex.clone(),
                coin: hedge_leg.coin.clone(),
                is_buy: hedge_is_buy,
                price_e8: hedge_px_e8,
                size_e8: hedge_leg.qty_e8,
                post_only: false,
                reduce_only: false,
            },
            expected_gross_profit_usd_e8: UsdE8(hedge_expected_gross_e8),
            estimated_fee_usd_e8: UsdE8(hedge_fee_e8),
            notional_usd_e8: UsdE8(hedge_notional_e8),
            slippage_bps: None,
            max_valid_mono_ns,
            is_inventory_expanding: false,
            // Offsetting hedge reduces directional exposure from the already-filled maker leg.
            is_risk_reducing: true,
        }));
    }

    fn emit_leg_mismatch_flatten(
        &mut self,
        pair_key: &str,
        exposed_is_long: bool,
        retry_count: u32,
        now_mono_ns: u64,
        out: &mut Vec<DefiIntent>,
    ) {
        if self.pending_intents.len() >= MAX_PENDING_INTENTS {
            return;
        }
        let Some(pos) = self.open_positions.get(pair_key).cloned() else {
            return;
        };
        let leg = if exposed_is_long {
            &pos.long_leg
        } else {
            &pos.short_leg
        };
        let is_buy = !exposed_is_long;
        let Some(close_px_e8) = self.resolve_fresh_close_price_e8(
            &pos.canonical_symbol,
            &leg.dex,
            &leg.coin,
            is_buy,
            now_mono_ns,
            retry_count,
        ) else {
            return;
        };
        let notional_e8 = ceil_div_i128(
            (close_px_e8 as i128).saturating_mul(leg.qty_e8 as i128),
            SCALE as i128,
        );
        let fee_scale = self
            .effective_fee_scale_bps(&leg.dex, &leg.coin)
            .unwrap_or(self.cfg.max_deployer_fee_scale_bps);
        let taker_ppm = scale_fee_ppm_ceil(self.cfg.growth_taker_fee_ppm, fee_scale);
        let fee_e8 = ceil_div_i128(notional_e8.saturating_mul(taker_ppm as i128), PPM_SCALE);
        let intent_id = self.alloc_intent_id();
        let max_valid_mono_ns = now_mono_ns.saturating_add(self.cfg.intent_ttl_ns);

        if let Some(pos_mut) = self.open_positions.get_mut(pair_key) {
            pos_mut.state = PairState::LegMismatch {
                exposed_is_long,
                flatten_intent_id: Some(intent_id),
                retry_count,
            };
        }
        self.pending_intents.insert(
            intent_id,
            PendingIntentRef::MismatchFlatten {
                pair_key: pair_key.to_string(),
            },
        );
        self.stats.leg_mismatch_flattens += 1;

        out.push(DefiIntent::HyperliquidAction(HyperliquidOrderAction {
            intent_id,
            strategy_id: self.id().to_string(),
            action: HyperliquidActionKind::PlaceOrder {
                dex: leg.dex.clone(),
                coin: leg.coin.clone(),
                is_buy,
                price_e8: close_px_e8,
                size_e8: leg.qty_e8,
                post_only: false,
                reduce_only: true,
            },
            expected_gross_profit_usd_e8: UsdE8::ZERO,
            estimated_fee_usd_e8: UsdE8(fee_e8),
            notional_usd_e8: UsdE8(notional_e8),
            slippage_bps: None,
            max_valid_mono_ns,
            is_inventory_expanding: false,
            is_risk_reducing: true,
        }));
    }

    fn check_liquidation_shield_for_symbol(
        &mut self,
        canonical_sym: &str,
        now_mono_ns: u64,
        out: &mut Vec<DefiIntent>,
    ) {
        let matching_keys: Vec<String> = self
            .open_positions
            .iter()
            .filter(|(_, p)| {
                p.canonical_symbol == canonical_sym && matches!(p.state, PairState::OpenHedged)
            })
            .map(|(k, _)| k.clone())
            .collect();

        for pair_key in matching_keys {
            let Some(pos) = self.open_positions.get(&pair_key).cloned() else {
                continue;
            };

            // 1. Delisting or earnings halt check on either leg -> immediate two-leg flatten.
            if self.is_delisted_or_halted(&pos.long_leg.coin)
                || self.is_delisted_or_halted(&pos.short_leg.coin)
            {
                self.flatten_position(&pair_key, now_mono_ns, FlattenReason::DelistOrHalt, out);
                continue;
            }

            let (q_long, q_short) = {
                let Some(bucket) = self.quotes_by_symbol.get(canonical_sym) else {
                    continue;
                };
                let ql = bucket
                    .iter()
                    .find(|q| q.dex == pos.long_leg.dex && q.coin == pos.long_leg.coin)
                    .cloned();
                let qs = bucket
                    .iter()
                    .find(|q| q.dex == pos.short_leg.dex && q.coin == pos.short_leg.coin)
                    .cloned();
                match (ql, qs) {
                    (Some(a), Some(b)) => (a, b),
                    _ => continue,
                }
            };

            // 2. Basis blowout guard (> max_basis_blowout_bps, default 100 bps) -> emergency flatten BOTH legs.
            // Only evaluate once BOTH legs have synchronized quotes within `basis_blowout_sync_window_ns`
            // so a synchronized cross-venue price jump arriving one leg at a time does not false-trigger.
            let legs_synced = q_long.recv_mono_ns.abs_diff(q_short.recv_mono_ns)
                <= self.cfg.basis_blowout_sync_window_ns;
            if legs_synced {
                let mid_long = q_long.mid_e8() as i128;
                let mid_short = q_short.mid_e8() as i128;
                let min_mid = mid_long.min(mid_short);
                if min_mid > 0 {
                    let basis_bps = ceil_div_i128(
                        (mid_long - mid_short).abs().saturating_mul(BPS_SCALE),
                        min_mid,
                    );
                    if basis_bps > self.cfg.max_basis_blowout_bps as i128 {
                        self.flatten_position(
                            &pair_key,
                            now_mono_ns,
                            FlattenReason::BasisBlowout,
                            out,
                        );
                        continue;
                    }
                }
            }

            // 3. Per-leg isolated margin ratio check (< 25% -> automated UpdateIsolatedMargin top-up).
            let mut need_emergency_flatten = false;
            let mut long_topup_e8: Option<i128> = None;
            let mut short_topup_e8: Option<i128> = None;

            for (is_long_slot, leg, q) in [
                (true, &pos.long_leg, &q_long),
                (false, &pos.short_leg, &q_short),
            ] {
                if let Some(topup) = self.compute_required_margin_topup(leg, q) {
                    if is_long_slot {
                        long_topup_e8 = Some(topup);
                    } else {
                        short_topup_e8 = Some(topup);
                    }
                }
            }

            let total_topup = long_topup_e8.unwrap_or(0) + short_topup_e8.unwrap_or(0);
            if total_topup > 0 {
                if total_topup <= self.idle_usdc_reserve_e8 {
                    self.idle_usdc_reserve_e8 -= total_topup;
                    let mut emitted_topups: Vec<(String, String, bool, UsdE8)> = Vec::new();
                    if let Some(pos_mut) = self.open_positions.get_mut(&pair_key) {
                        if let Some(amt) = long_topup_e8 {
                            pos_mut.long_leg.isolated_margin_usd_e8 = pos_mut
                                .long_leg
                                .isolated_margin_usd_e8
                                .saturating_add(amt);
                            emitted_topups.push((
                                pos_mut.long_leg.dex.clone(),
                                pos_mut.long_leg.coin.clone(),
                                pos_mut.long_leg.is_long,
                                UsdE8(amt),
                            ));
                        }
                        if let Some(amt) = short_topup_e8 {
                            pos_mut.short_leg.isolated_margin_usd_e8 = pos_mut
                                .short_leg
                                .isolated_margin_usd_e8
                                .saturating_add(amt);
                            emitted_topups.push((
                                pos_mut.short_leg.dex.clone(),
                                pos_mut.short_leg.coin.clone(),
                                pos_mut.short_leg.is_long,
                                UsdE8(amt),
                            ));
                        }
                    }
                    for (dex, coin, is_long, delta) in emitted_topups {
                        self.stats.margin_topups_emitted += 1;
                        let intent = self.build_margin_topup_intent(
                            &dex,
                            &coin,
                            is_long,
                            delta,
                            now_mono_ns,
                        );
                        out.push(intent);
                    }
                } else {
                    need_emergency_flatten = true;
                }
            }

            if need_emergency_flatten {
                self.flatten_position(&pair_key, now_mono_ns, FlattenReason::ReserveExhausted, out);
                continue;
            }

            // 4. Normal exit when funding turns adverse and basis has converged/crossed profitably.
            let funding_24h_ppm =
                compute_24h_funding_carry_ppm(q_long.funding_hourly_e8, q_short.funding_hourly_e8);
            let exit_cross_ppm = floor_div_i128(
                ((q_long.bid_e8 as i128) - (q_short.ask_e8 as i128)).saturating_mul(PPM_SCALE),
                q_short.ask_e8 as i128,
            ) as i64;
            let hold_elapsed = now_mono_ns.saturating_sub(pos.opened_mono_ns);
            if hold_elapsed >= self.cfg.entry_cooldown_ns
                && funding_24h_ppm < self.cfg.exit_funding_carry_ppm
                && exit_cross_ppm >= 0
            {
                self.flatten_position(&pair_key, now_mono_ns, FlattenReason::NormalExit, out);
            }
        }
    }

    fn compute_required_margin_topup(&self, leg: &IsolatedLegPosition, q: &DexQuote) -> Option<i128> {
        // Conservative adverse mark: for a long take min(oracle, mid); for a short take max(oracle, mid).
        let mid = q.mid_e8();
        let mark_e8 = if leg.is_long {
            q.oracle_e8.min(mid)
        } else {
            q.oracle_e8.max(mid)
        };
        if mark_e8 <= 0 || leg.qty_e8 <= 0 {
            return None;
        }
        let cur_notional_e8 = ceil_div_i128(
            (mark_e8 as i128).saturating_mul(leg.qty_e8 as i128),
            SCALE as i128,
        );
        if cur_notional_e8 <= 0 {
            return None;
        }
        let price_diff = if leg.is_long {
            (mark_e8 as i128) - (leg.entry_px_e8 as i128)
        } else {
            (leg.entry_px_e8 as i128) - (mark_e8 as i128)
        };
        let upnl_e8 = floor_div_i128(price_diff.saturating_mul(leg.qty_e8 as i128), SCALE as i128);
        let equity_e8 = leg.isolated_margin_usd_e8.saturating_add(upnl_e8);
        let margin_ratio_bps = floor_div_i128(equity_e8.saturating_mul(BPS_SCALE), cur_notional_e8);

        if margin_ratio_bps < self.cfg.min_margin_ratio_bps as i128 {
            let target_equity_e8 = ceil_div_i128(
                cur_notional_e8.saturating_mul(self.cfg.target_margin_ratio_bps as i128),
                BPS_SCALE,
            );
            let topup = target_equity_e8.saturating_sub(equity_e8);
            if topup > 0 {
                return Some(topup);
            }
        }
        None
    }

    fn evaluate_symbol_pairs(
        &mut self,
        canonical_sym: &str,
        updated_dex: &str,
        updated_coin: &str,
        now_mono_ns: u64,
        out: &mut Vec<DefiIntent>,
    ) {
        if self.open_positions.len() >= self.cfg.max_open_pairs {
            return;
        }

        let (updated_quote, peers) = {
            let Some(bucket) = self.quotes_by_symbol.get(canonical_sym) else {
                return;
            };
            let Some(uq) = bucket
                .iter()
                .find(|q| q.dex == updated_dex && q.coin == updated_coin)
                .cloned()
            else {
                return;
            };
            let peers: Vec<DexQuote> = bucket
                .iter()
                .filter(|q| q.dex != updated_dex)
                .cloned()
                .collect();
            (uq, peers)
        };

        for peer in peers {
            let (leg_a, leg_b) = if updated_quote.dex <= peer.dex {
                (&updated_quote, &peer)
            } else {
                (&peer, &updated_quote)
            };
            let pair_key = format!("{canonical_sym}:{}|{}", leg_a.dex, leg_b.dex);

            if self.open_positions.contains_key(&pair_key) {
                continue;
            }
            if let Some(&last_ns) = self.last_pair_action_mono_ns.get(&pair_key)
                && now_mono_ns.saturating_sub(last_ns) < self.cfg.entry_cooldown_ns
            {
                continue;
            }

            // Check quote freshness against current event wire_recv_mono_ns on BOTH legs
            // AND cross-leg timestamp alignment.
            if !self.is_quote_fresh(leg_a, now_mono_ns) || !self.is_quote_fresh(leg_b, now_mono_ns)
            {
                self.stats.rejected_stale_leg += 1;
                continue;
            }
            let skew = leg_a.recv_mono_ns.abs_diff(leg_b.recv_mono_ns);
            if skew > self.cfg.max_leg_skew_ns {
                self.stats.rejected_stale_leg += 1;
                continue;
            }

            // Hard Gate 1: Delisting / earnings halt check.
            if self.is_delisted_or_halted(&leg_a.coin) || self.is_delisted_or_halted(&leg_b.coin) {
                self.stats.rejected_delisted_or_halt += 1;
                continue;
            }

            // Hard Gate 2: Oracle parity guard (`<= 15 bps`).
            // Prevents scale mismatches like `xyz:ANT` ($116) vs `io:ANTH` ($2,045).
            if !self.passes_oracle_parity(leg_a.oracle_e8, leg_b.oracle_e8) {
                self.stats.rejected_oracle_parity += 1;
                continue;
            }

            // Hard Gate 3: Fail-closed `growthMode == true` on BOTH legs.
            if self.cfg.require_growth_mode && (!leg_a.growth_mode || !leg_b.growth_mode) {
                self.stats.rejected_growth_mode += 1;
                continue;
            }

            // Hard Gate 4: Fail-closed `deployerFeeScale <= 10_000` (`1.0x`) on BOTH legs.
            let (Some(scale_a), Some(scale_b)) = (
                self.effective_fee_scale_bps(&leg_a.dex, &leg_a.coin),
                self.effective_fee_scale_bps(&leg_b.dex, &leg_b.coin),
            ) else {
                self.stats.rejected_fee_scale += 1;
                continue;
            };
            if scale_a > self.cfg.max_deployer_fee_scale_bps
                || scale_b > self.cfg.max_deployer_fee_scale_bps
            {
                self.stats.rejected_fee_scale += 1;
                continue;
            }

            // Compute exact per-leg fee rates in ppm (conservative ceil).
            let taker_a_ppm = scale_fee_ppm_ceil(self.cfg.growth_taker_fee_ppm, scale_a);
            let maker_a_ppm = scale_fee_ppm_ceil(self.cfg.growth_maker_fee_ppm, scale_a);
            let taker_b_ppm = scale_fee_ppm_ceil(self.cfg.growth_taker_fee_ppm, scale_b);
            let maker_b_ppm = scale_fee_ppm_ceil(self.cfg.growth_maker_fee_ppm, scale_b);

            let best = self.select_best_direction(
                leg_a,
                leg_b,
                taker_a_ppm,
                maker_a_ppm,
                taker_b_ppm,
                maker_b_ppm,
            );
            let Some(cand) = best else {
                continue;
            };

            // Determine executable quantity and isolated margin allocation using exact Hyperliquid
            // per-asset precision (price: 5 sig figs & <= 6 - sz_decimals; size: floored to min sz_decimals).
            let (long_q, short_q) = if cand.long_is_a {
                (leg_a, leg_b)
            } else {
                (leg_b, leg_a)
            };

            let long_sz_dec = self.coin_sz_decimals(&long_q.coin);
            let short_sz_dec = self.coin_sz_decimals(&short_q.coin);
            let pair_sz_dec = long_sz_dec.min(short_sz_dec);

            let (Ok(rounded_long_px_e8), Ok(rounded_short_px_e8)) = (
                round_perp_price_e8(cand.long_px_e8, long_sz_dec, true),
                round_perp_price_e8(cand.short_px_e8, short_sz_dec, false),
            ) else {
                self.stats.rejected_invalid_book += 1;
                continue;
            };

            let Some((qty_e8, long_notional_e8, short_notional_e8, long_margin_e8, short_margin_e8)) =
                self.size_pair_trade(
                    rounded_long_px_e8,
                    rounded_short_px_e8,
                    cand.max_qty_e8,
                    pair_sz_dec,
                    long_q.only_isolated,
                    short_q.only_isolated,
                )
            else {
                self.stats.rejected_capital_or_size += 1;
                continue;
            };

            if self.pending_intents.len().saturating_add(2) > MAX_PENDING_INTENTS {
                continue;
            }

            let avg_notional_e8 = (long_notional_e8 + short_notional_e8) / 2;
            let basis_gross_e8 = floor_div_i128(
                avg_notional_e8.saturating_mul(cand.entry_edge_ppm as i128),
                PPM_SCALE,
            );
            let hold_funding_ppm = floor_div_i128(
                (cand.funding_24h_ppm as i128).saturating_mul(self.cfg.expected_hold_hours as i128),
                24,
            );
            let funding_gross_e8 = if hold_funding_ppm > 0 {
                floor_div_i128(avg_notional_e8.saturating_mul(hold_funding_ppm), PPM_SCALE)
            } else {
                0
            };
            let total_gross_e8 = basis_gross_e8.saturating_add(funding_gross_e8);
            if total_gross_e8 <= 0 {
                self.stats.rejected_insufficient_edge += 1;
                continue;
            }

            let long_fee_e8 = ceil_div_i128(
                long_notional_e8.saturating_mul(cand.long_fee_ppm as i128),
                PPM_SCALE,
            );
            let short_fee_e8 = ceil_div_i128(
                short_notional_e8.saturating_mul(cand.short_fee_ppm as i128),
                PPM_SCALE,
            );
            let exit_long_fee_e8 = ceil_div_i128(
                long_notional_e8.saturating_mul(cand.exit_long_fee_ppm as i128),
                PPM_SCALE,
            );
            let exit_short_fee_e8 = ceil_div_i128(
                short_notional_e8.saturating_mul(cand.exit_short_fee_ppm as i128),
                PPM_SCALE,
            );
            let total_entry_fee_e8 = long_fee_e8.saturating_add(short_fee_e8);
            let total_round_trip_fee_e8 = total_entry_fee_e8
                .saturating_add(exit_long_fee_e8)
                .saturating_add(exit_short_fee_e8);
            if total_gross_e8 <= total_round_trip_fee_e8 {
                self.stats.rejected_insufficient_edge += 1;
                continue;
            }

            // Attribute entry net edge evenly across the two paired legs (exact sum == total_gross_e8).
            let net_entry_e8 = total_gross_e8.saturating_sub(total_entry_fee_e8);
            let half_net_e8 = net_entry_e8 / 2;
            let leg_long_gross_e8 = long_fee_e8.saturating_add(half_net_e8);
            let leg_short_gross_e8 = short_fee_e8.saturating_add(net_entry_e8 - half_net_e8);
            let max_valid_mono_ns = now_mono_ns.saturating_add(self.cfg.intent_ttl_ns);

            let total_margin = long_margin_e8.saturating_add(short_margin_e8);
            self.allocated_margin_usd_e8 = self.allocated_margin_usd_e8.saturating_add(total_margin);
            self.last_pair_action_mono_ns
                .insert(pair_key.clone(), now_mono_ns);

            let initial_state = match cand.mode {
                EntryMode::TakerTaker => {
                    let long_id = self.alloc_intent_id();
                    let short_id = self.alloc_intent_id();
                    self.pending_intents.insert(
                        long_id,
                        PendingIntentRef::EntryTakerLeg {
                            pair_key: pair_key.clone(),
                            is_long_leg: true,
                        },
                    );
                    self.pending_intents.insert(
                        short_id,
                        PendingIntentRef::EntryTakerLeg {
                            pair_key: pair_key.clone(),
                            is_long_leg: false,
                        },
                    );
                    out.push(DefiIntent::HyperliquidAction(HyperliquidOrderAction {
                        intent_id: long_id,
                        strategy_id: self.id().to_string(),
                        action: HyperliquidActionKind::PlaceOrder {
                            dex: long_q.dex.clone(),
                            coin: long_q.coin.clone(),
                            is_buy: true,
                            price_e8: rounded_long_px_e8,
                            size_e8: qty_e8,
                            post_only: false,
                            reduce_only: false,
                        },
                        expected_gross_profit_usd_e8: UsdE8(leg_long_gross_e8),
                        estimated_fee_usd_e8: UsdE8(long_fee_e8),
                        notional_usd_e8: UsdE8(long_notional_e8),
                        slippage_bps: None,
                        max_valid_mono_ns,
                        is_inventory_expanding: true,
                        is_risk_reducing: false,
                    }));
                    out.push(DefiIntent::HyperliquidAction(HyperliquidOrderAction {
                        intent_id: short_id,
                        strategy_id: self.id().to_string(),
                        action: HyperliquidActionKind::PlaceOrder {
                            dex: short_q.dex.clone(),
                            coin: short_q.coin.clone(),
                            is_buy: false,
                            price_e8: rounded_short_px_e8,
                            size_e8: qty_e8,
                            post_only: false,
                            reduce_only: false,
                        },
                        expected_gross_profit_usd_e8: UsdE8(leg_short_gross_e8),
                        estimated_fee_usd_e8: UsdE8(short_fee_e8),
                        notional_usd_e8: UsdE8(short_notional_e8),
                        slippage_bps: None,
                        max_valid_mono_ns,
                        is_inventory_expanding: true,
                        is_risk_reducing: false,
                    }));
                    self.stats.taker_entries += 1;
                    PairState::PendingEntry {
                        long_status: LegOrderStatus::Pending { intent_id: long_id },
                        short_status: LegOrderStatus::Pending {
                            intent_id: short_id,
                        },
                    }
                }
                EntryMode::MakerTakerLongMaker => {
                    // C7: Submit ONLY the post-only (Alo) maker order first; defer offsetting IOC
                    // taker hedge strictly until `on_tx_outcome` confirms `maker_id`.
                    let maker_id = self.alloc_intent_id();
                    self.pending_intents.insert(
                        maker_id,
                        PendingIntentRef::EntryMaker {
                            pair_key: pair_key.clone(),
                        },
                    );
                    out.push(DefiIntent::HyperliquidAction(HyperliquidOrderAction {
                        intent_id: maker_id,
                        strategy_id: self.id().to_string(),
                        action: HyperliquidActionKind::PlaceOrder {
                            dex: long_q.dex.clone(),
                            coin: long_q.coin.clone(),
                            is_buy: true,
                            price_e8: rounded_long_px_e8,
                            size_e8: qty_e8,
                            post_only: true,
                            reduce_only: false,
                        },
                        expected_gross_profit_usd_e8: UsdE8(leg_long_gross_e8),
                        estimated_fee_usd_e8: UsdE8(long_fee_e8),
                        notional_usd_e8: UsdE8(long_notional_e8),
                        slippage_bps: None,
                        max_valid_mono_ns,
                        is_inventory_expanding: true,
                        is_risk_reducing: false,
                    }));
                    self.stats.maker_taker_entries += 1;
                    PairState::PendingMaker {
                        maker_is_long: true,
                        maker_intent_id: maker_id,
                        hedge_fee_ppm: cand.short_fee_ppm,
                        hedge_expected_gross_e8: leg_short_gross_e8,
                    }
                }
                EntryMode::MakerTakerShortMaker => {
                    // C7: Submit ONLY the post-only (Alo) maker order first; defer offsetting IOC
                    // taker hedge strictly until `on_tx_outcome` confirms `maker_id`.
                    let maker_id = self.alloc_intent_id();
                    self.pending_intents.insert(
                        maker_id,
                        PendingIntentRef::EntryMaker {
                            pair_key: pair_key.clone(),
                        },
                    );
                    out.push(DefiIntent::HyperliquidAction(HyperliquidOrderAction {
                        intent_id: maker_id,
                        strategy_id: self.id().to_string(),
                        action: HyperliquidActionKind::PlaceOrder {
                            dex: short_q.dex.clone(),
                            coin: short_q.coin.clone(),
                            is_buy: false,
                            price_e8: rounded_short_px_e8,
                            size_e8: qty_e8,
                            post_only: true,
                            reduce_only: false,
                        },
                        expected_gross_profit_usd_e8: UsdE8(leg_short_gross_e8),
                        estimated_fee_usd_e8: UsdE8(short_fee_e8),
                        notional_usd_e8: UsdE8(short_notional_e8),
                        slippage_bps: None,
                        max_valid_mono_ns,
                        is_inventory_expanding: true,
                        is_risk_reducing: false,
                    }));
                    self.stats.maker_taker_entries += 1;
                    PairState::PendingMaker {
                        maker_is_long: false,
                        maker_intent_id: maker_id,
                        hedge_fee_ppm: cand.long_fee_ppm,
                        hedge_expected_gross_e8: leg_long_gross_e8,
                    }
                }
            };

            self.open_positions.insert(
                pair_key.clone(),
                OpenPairPosition {
                    pair_key,
                    canonical_symbol: canonical_sym.to_string(),
                    long_leg: IsolatedLegPosition {
                        dex: long_q.dex.clone(),
                        coin: long_q.coin.clone(),
                        is_long: true,
                        entry_px_e8: rounded_long_px_e8,
                        qty_e8,
                        isolated_margin_usd_e8: long_margin_e8,
                    },
                    short_leg: IsolatedLegPosition {
                        dex: short_q.dex.clone(),
                        coin: short_q.coin.clone(),
                        is_long: false,
                        entry_px_e8: rounded_short_px_e8,
                        qty_e8,
                        isolated_margin_usd_e8: short_margin_e8,
                    },
                    opened_mono_ns: now_mono_ns,
                    state: initial_state,
                },
            );

            if self.open_positions.len() >= self.cfg.max_open_pairs {
                break;
            }
        }
    }

    fn passes_oracle_parity(&self, oracle_a_e8: i64, oracle_b_e8: i64) -> bool {
        if oracle_a_e8 <= 0 || oracle_b_e8 <= 0 {
            return false;
        }
        let a = oracle_a_e8 as i128;
        let b = oracle_b_e8 as i128;
        let diff = (a - b).abs();
        let min_px = a.min(b);
        let diff_bps_ceil = ceil_div_i128(diff.saturating_mul(BPS_SCALE), min_px);
        diff_bps_ceil <= self.cfg.max_oracle_diff_bps as i128
    }

    fn select_best_direction(
        &mut self,
        leg_a: &DexQuote,
        leg_b: &DexQuote,
        taker_a_ppm: u32,
        maker_a_ppm: u32,
        taker_b_ppm: u32,
        maker_b_ppm: u32,
    ) -> Option<EvaluatedCandidate> {
        let mut saw_negative_funding = false;
        let mut saw_valid_funding = false;
        let mut best: Option<EvaluatedCandidate> = None;

        for long_is_a in [true, false] {
            let (long_q, short_q, long_taker, long_maker, short_taker, short_maker) = if long_is_a {
                (leg_a, leg_b, taker_a_ppm, maker_a_ppm, taker_b_ppm, maker_b_ppm)
            } else {
                (leg_b, leg_a, taker_b_ppm, maker_b_ppm, taker_a_ppm, maker_a_ppm)
            };

            let funding_24h_ppm =
                compute_24h_funding_carry_ppm(long_q.funding_hourly_e8, short_q.funding_hourly_e8);
            if funding_24h_ppm < self.cfg.min_24h_funding_carry_ppm {
                saw_negative_funding = true;
                continue;
            }
            saw_valid_funding = true;

            // Mode 1: Executable taker-taker cross (IOC buy at long_q.ask, IOC sell at short_q.bid).
            // H13: Gross cross MUST clear FULL round-trip taker fees (entry + exit) + min_taker_edge_ppm.
            let exec_cross_ppm = floor_div_i128(
                ((short_q.bid_e8 as i128) - (long_q.ask_e8 as i128)).saturating_mul(PPM_SCALE),
                long_q.ask_e8 as i128,
            ) as i64;
            let exit_taker_sum = (long_taker as i64) + (short_taker as i64);
            let taker_hurdle = (long_taker as i64)
                + (short_taker as i64)
                + exit_taker_sum
                + self.cfg.min_taker_edge_ppm;
            if exec_cross_ppm >= taker_hurdle {
                let cand = EvaluatedCandidate {
                    long_is_a,
                    mode: EntryMode::TakerTaker,
                    entry_edge_ppm: exec_cross_ppm,
                    funding_24h_ppm,
                    long_fee_ppm: long_taker,
                    short_fee_ppm: short_taker,
                    exit_long_fee_ppm: long_taker,
                    exit_short_fee_ppm: short_taker,
                    long_px_e8: long_q.ask_e8,
                    short_px_e8: short_q.bid_e8,
                    max_qty_e8: long_q.ask_sz_e8.min(short_q.bid_sz_e8),
                };
                if best.is_none_or(|b| candidate_score(&cand) > candidate_score(&b)) {
                    best = Some(cand);
                }
                continue;
            }

            // Mode 2: Maker-taker passive making (ALO on thinner wide-spread DEX + deferred IOC hedge on deeper DEX).
            // Disabled by default (`allow_maker_taker = false`) until full resting-order/cancel/fill-stream
            // lifecycle is live-verified (C-A).
            if !self.cfg.allow_maker_taker {
                continue;
            }
            let long_spread = long_q.spread_ppm();
            let short_spread = short_q.spread_ppm();

            // 2a. Passive ALO short on thinner short_q (at short_q.ask) + deferred IOC long hedge on deeper long_q (at long_q.ask)
            if short_q.dex != self.cfg.deep_hedge_dex
                && short_spread >= self.cfg.min_maker_spread_ppm
                && short_spread > long_spread
            {
                let maker_cross_ppm = floor_div_i128(
                    ((short_q.ask_e8 as i128) - (long_q.ask_e8 as i128)).saturating_mul(PPM_SCALE),
                    long_q.ask_e8 as i128,
                ) as i64;
                let hurdle = (long_taker as i64)
                    + (short_maker as i64)
                    + exit_taker_sum
                    + self.cfg.min_maker_edge_ppm;
                if maker_cross_ppm >= hurdle {
                    let cand = EvaluatedCandidate {
                        long_is_a,
                        mode: EntryMode::MakerTakerShortMaker,
                        entry_edge_ppm: maker_cross_ppm,
                        funding_24h_ppm,
                        long_fee_ppm: long_taker,
                        short_fee_ppm: short_maker,
                        exit_long_fee_ppm: long_taker,
                        exit_short_fee_ppm: short_taker,
                        long_px_e8: long_q.ask_e8,
                        short_px_e8: short_q.ask_e8,
                        max_qty_e8: long_q.ask_sz_e8.min(short_q.ask_sz_e8),
                    };
                    if best.is_none_or(|b| candidate_score(&cand) > candidate_score(&b)) {
                        best = Some(cand);
                    }
                }
            }

            // 2b. Passive ALO long on thinner long_q (at long_q.bid) + deferred IOC short hedge on deeper short_q (at short_q.bid)
            if long_q.dex != self.cfg.deep_hedge_dex
                && long_spread >= self.cfg.min_maker_spread_ppm
                && long_spread > short_spread
            {
                let maker_cross_ppm = floor_div_i128(
                    ((short_q.bid_e8 as i128) - (long_q.bid_e8 as i128)).saturating_mul(PPM_SCALE),
                    long_q.bid_e8 as i128,
                ) as i64;
                let hurdle = (long_maker as i64)
                    + (short_taker as i64)
                    + exit_taker_sum
                    + self.cfg.min_maker_edge_ppm;
                if maker_cross_ppm >= hurdle {
                    let cand = EvaluatedCandidate {
                        long_is_a,
                        mode: EntryMode::MakerTakerLongMaker,
                        entry_edge_ppm: maker_cross_ppm,
                        funding_24h_ppm,
                        long_fee_ppm: long_maker,
                        short_fee_ppm: short_taker,
                        exit_long_fee_ppm: long_taker,
                        exit_short_fee_ppm: short_taker,
                        long_px_e8: long_q.bid_e8,
                        short_px_e8: short_q.bid_e8,
                        max_qty_e8: long_q.bid_sz_e8.min(short_q.bid_sz_e8),
                    };
                    if best.is_none_or(|b| candidate_score(&cand) > candidate_score(&b)) {
                        best = Some(cand);
                    }
                }
            }
        }

        if best.is_none() {
            if !saw_valid_funding && saw_negative_funding {
                self.stats.rejected_negative_funding += 1;
            } else {
                self.stats.rejected_insufficient_edge += 1;
            }
        }
        best
    }

    fn size_pair_trade(
        &self,
        long_px_e8: i64,
        short_px_e8: i64,
        tob_qty_e8: i64,
        pair_sz_decimals: u8,
        long_only_isolated: bool,
        short_only_isolated: bool,
    ) -> Option<(i64, i128, i128, i128, i128)> {
        if long_px_e8 <= 0 || short_px_e8 <= 0 || tob_qty_e8 <= 0 {
            return None;
        }
        let remaining_margin = self
            .deployable_margin_cap_e8
            .saturating_sub(self.allocated_margin_usd_e8);
        if remaining_margin <= 0 {
            return None;
        }

        // Strict-isolated (`noCross` / `strictIsolated`) legs cannot draw cross margin, so cap
        // them at <= 2.0x (`20_000 bps`) even if the general isolated target is up to 2.5x.
        let long_lev_bps = if long_only_isolated {
            self.cfg.effective_leverage_bps.min(20_000)
        } else {
            self.cfg.effective_leverage_bps
        };
        let short_lev_bps = if short_only_isolated {
            self.cfg.effective_leverage_bps.min(20_000)
        } else {
            self.cfg.effective_leverage_bps
        };
        let conservative_lev_bps = long_lev_bps.min(short_lev_bps);

        // Max notional per leg allowed by remaining deployable isolated margin (two legs share budget).
        let max_notional_from_margin = floor_div_i128(
            (remaining_margin / 2).saturating_mul(conservative_lev_bps as i128),
            BPS_SCALE,
        );
        let target_leg_notional = self.cfg.max_leg_notional_usd_e8.min(max_notional_from_margin);
        if target_leg_notional < self.cfg.min_leg_notional_usd_e8 {
            return None;
        }

        let max_px = (long_px_e8.max(short_px_e8)) as i128;
        let qty_from_notional =
            floor_div_i128(target_leg_notional.saturating_mul(SCALE as i128), max_px);
        let qty_from_tob = floor_div_i128(
            (tob_qty_e8 as i128).saturating_mul(self.cfg.max_tob_fill_fraction_bps as i128),
            BPS_SCALE,
        );
        let raw_qty_e8 = qty_from_notional.min(qty_from_tob);
        if raw_qty_e8 <= 0 || raw_qty_e8 > i64::MAX as i128 {
            return None;
        }
        // Floor size to Hyperliquid per-asset `sz_decimals` so BOTH legs share an exact valid lot.
        let qty_i64 = round_perp_size_e8(raw_qty_e8 as i64, pair_sz_decimals).ok()?;
        let qty_e8 = qty_i64 as i128;

        let long_notional = ceil_div_i128((long_px_e8 as i128).saturating_mul(qty_e8), SCALE as i128);
        let short_notional =
            ceil_div_i128((short_px_e8 as i128).saturating_mul(qty_e8), SCALE as i128);
        if long_notional < self.cfg.min_leg_notional_usd_e8
            || short_notional < self.cfg.min_leg_notional_usd_e8
        {
            return None;
        }

        // Conservative ceiling on required isolated margin per leg (`<= 2.5x`, or `<= 2.0x` for strictIsolated).
        let long_margin =
            ceil_div_i128(long_notional.saturating_mul(BPS_SCALE), long_lev_bps as i128);
        let short_margin =
            ceil_div_i128(short_notional.saturating_mul(BPS_SCALE), short_lev_bps as i128);
        if long_margin.saturating_add(short_margin) > remaining_margin {
            return None;
        }

        Some((qty_i64, long_notional, short_notional, long_margin, short_margin))
    }

    fn flatten_positions_for_coin(
        &mut self,
        coin: &str,
        now_mono_ns: u64,
        reason: FlattenReason,
        out: &mut Vec<DefiIntent>,
    ) {
        let keys: Vec<String> = self
            .open_positions
            .iter()
            .filter(|(_, p)| {
                matches!(p.state, PairState::OpenHedged)
                    && (p.long_leg.coin == coin || p.short_leg.coin == coin)
            })
            .map(|(k, _)| k.clone())
            .collect();
        for key in keys {
            self.flatten_position(&key, now_mono_ns, reason, out);
        }
    }

    fn flatten_position(
        &mut self,
        pair_key: &str,
        now_mono_ns: u64,
        reason: FlattenReason,
        out: &mut Vec<DefiIntent>,
    ) {
        let Some(pos) = self.open_positions.get(pair_key).cloned() else {
            return;
        };
        if !matches!(pos.state, PairState::OpenHedged) {
            return;
        }

        // For NormalExit, require fresh books on BOTH legs before leaving OpenHedged so we do not
        // voluntarily leg out on a missing/stale quote.
        if matches!(reason, FlattenReason::NormalExit)
            && (self
                .resolve_fresh_quote(
                    &pos.canonical_symbol,
                    &pos.long_leg.dex,
                    &pos.long_leg.coin,
                    now_mono_ns,
                )
                .is_none()
                || self
                    .resolve_fresh_quote(
                        &pos.canonical_symbol,
                        &pos.short_leg.dex,
                        &pos.short_leg.coin,
                        now_mono_ns,
                    )
                    .is_none())
        {
            self.stats.close_skipped_missing_or_stale_quote += 1;
            return;
        }

        self.begin_flattening(pair_key, reason);
        self.emit_missing_flattening_legs(pair_key, now_mono_ns, out);
    }

    /// Moves a pair into `Flattening` with both close legs to submit, closing each leg's
    /// `qty_e8`. C7: the pair is NOT removed from `open_positions` until BOTH close intents
    /// confirm.
    fn begin_flattening(&mut self, pair_key: &str, reason: FlattenReason) {
        if let Some(pos_mut) = self.open_positions.get_mut(pair_key) {
            pos_mut.state = PairState::Flattening {
                reason,
                long_close: LegOrderStatus::NeedsSubmit,
                short_close: LegOrderStatus::NeedsSubmit,
                retry_count: 0,
            };
        }
        match reason {
            FlattenReason::BasisBlowout => self.stats.basis_blowout_flattens += 1,
            FlattenReason::DelistOrHalt => self.stats.delist_halt_flattens += 1,
            FlattenReason::ReserveExhausted => self.stats.reserve_exhausted_flattens += 1,
            FlattenReason::NormalExit => self.stats.normal_exits += 1,
            FlattenReason::UnequalEntryFill => self.stats.unequal_entry_fill_flattens += 1,
        }
    }

    /// Emits `is_risk_reducing = true` `reduce_only` IOC close orders for any close leg in
    /// `LegOrderStatus::NeedsSubmit`. Leaves legs without a fresh quote in `NeedsSubmit` so
    /// subsequent ticks retry instead of fabricating `entry_px_e8`.
    fn emit_missing_flattening_legs(
        &mut self,
        pair_key: &str,
        now_mono_ns: u64,
        out: &mut Vec<DefiIntent>,
    ) {
        let Some(pos) = self.open_positions.get(pair_key).cloned() else {
            return;
        };
        let PairState::Flattening {
            reason,
            mut long_close,
            mut short_close,
            retry_count,
        } = pos.state
        else {
            return;
        };

        let max_valid_mono_ns = now_mono_ns.saturating_add(self.cfg.intent_ttl_ns);

        // Close long leg -> reduce_only SELL IOC (is_buy = false)
        if long_close == LegOrderStatus::NeedsSubmit
            && self.pending_intents.len() < MAX_PENDING_INTENTS
            && let Some(long_close_px) = self.resolve_fresh_close_price_e8(
                &pos.canonical_symbol,
                &pos.long_leg.dex,
                &pos.long_leg.coin,
                false,
                now_mono_ns,
                retry_count,
            )
        {
            let long_notional = ceil_div_i128(
                (long_close_px as i128).saturating_mul(pos.long_leg.qty_e8 as i128),
                SCALE as i128,
            );
            let fee_scale = self
                .effective_fee_scale_bps(&pos.long_leg.dex, &pos.long_leg.coin)
                .unwrap_or(self.cfg.max_deployer_fee_scale_bps);
            let taker_ppm = scale_fee_ppm_ceil(self.cfg.growth_taker_fee_ppm, fee_scale);
            let long_fee = ceil_div_i128(long_notional.saturating_mul(taker_ppm as i128), PPM_SCALE);
            let long_close_id = self.alloc_intent_id();
            self.pending_intents.insert(
                long_close_id,
                PendingIntentRef::CloseLeg {
                    pair_key: pair_key.to_string(),
                    is_long_leg: true,
                },
            );
            long_close = LegOrderStatus::Pending {
                intent_id: long_close_id,
            };
            out.push(DefiIntent::HyperliquidAction(HyperliquidOrderAction {
                intent_id: long_close_id,
                strategy_id: self.id().to_string(),
                action: HyperliquidActionKind::PlaceOrder {
                    dex: pos.long_leg.dex.clone(),
                    coin: pos.long_leg.coin.clone(),
                    is_buy: false,
                    price_e8: long_close_px,
                    size_e8: pos.long_leg.qty_e8,
                    post_only: false,
                    reduce_only: true,
                },
                expected_gross_profit_usd_e8: UsdE8::ZERO,
                estimated_fee_usd_e8: UsdE8(long_fee),
                notional_usd_e8: UsdE8(long_notional),
                slippage_bps: None,
                max_valid_mono_ns,
                is_inventory_expanding: false,
                is_risk_reducing: true,
            }));
        }

        // Close short leg -> reduce_only BUY IOC (is_buy = true)
        if short_close == LegOrderStatus::NeedsSubmit
            && self.pending_intents.len() < MAX_PENDING_INTENTS
            && let Some(short_close_px) = self.resolve_fresh_close_price_e8(
                &pos.canonical_symbol,
                &pos.short_leg.dex,
                &pos.short_leg.coin,
                true,
                now_mono_ns,
                retry_count,
            )
        {
            let short_notional = ceil_div_i128(
                (short_close_px as i128).saturating_mul(pos.short_leg.qty_e8 as i128),
                SCALE as i128,
            );
            let fee_scale = self
                .effective_fee_scale_bps(&pos.short_leg.dex, &pos.short_leg.coin)
                .unwrap_or(self.cfg.max_deployer_fee_scale_bps);
            let taker_ppm = scale_fee_ppm_ceil(self.cfg.growth_taker_fee_ppm, fee_scale);
            let short_fee =
                ceil_div_i128(short_notional.saturating_mul(taker_ppm as i128), PPM_SCALE);
            let short_close_id = self.alloc_intent_id();
            self.pending_intents.insert(
                short_close_id,
                PendingIntentRef::CloseLeg {
                    pair_key: pair_key.to_string(),
                    is_long_leg: false,
                },
            );
            short_close = LegOrderStatus::Pending {
                intent_id: short_close_id,
            };
            out.push(DefiIntent::HyperliquidAction(HyperliquidOrderAction {
                intent_id: short_close_id,
                strategy_id: self.id().to_string(),
                action: HyperliquidActionKind::PlaceOrder {
                    dex: pos.short_leg.dex.clone(),
                    coin: pos.short_leg.coin.clone(),
                    is_buy: true,
                    price_e8: short_close_px,
                    size_e8: pos.short_leg.qty_e8,
                    post_only: false,
                    reduce_only: true,
                },
                expected_gross_profit_usd_e8: UsdE8::ZERO,
                estimated_fee_usd_e8: UsdE8(short_fee),
                notional_usd_e8: UsdE8(short_notional),
                slippage_bps: None,
                max_valid_mono_ns,
                is_inventory_expanding: false,
                is_risk_reducing: true,
            }));
        }

        if let Some(pos_mut) = self.open_positions.get_mut(pair_key) {
            pos_mut.state = PairState::Flattening {
                reason,
                long_close,
                short_close,
                retry_count,
            };
        }
    }

    fn build_margin_topup_intent(
        &mut self,
        dex: &str,
        coin: &str,
        is_long: bool,
        delta_usd_e8: UsdE8,
        now_mono_ns: u64,
    ) -> DefiIntent {
        let intent_id = self.alloc_intent_id();
        if self.pending_intents.len() < MAX_PENDING_INTENTS {
            self.pending_intents.insert(
                intent_id,
                PendingIntentRef::MarginTopup {
                    dex: dex.to_string(),
                    coin: coin.to_string(),
                    is_long,
                    delta_usd_e8: delta_usd_e8.0,
                },
            );
        }
        DefiIntent::HyperliquidAction(HyperliquidOrderAction {
            intent_id,
            strategy_id: self.id().to_string(),
            action: HyperliquidActionKind::UpdateIsolatedMargin {
                dex: dex.to_string(),
                coin: coin.to_string(),
                is_long,
                delta_usd_e8,
            },
            expected_gross_profit_usd_e8: UsdE8::ZERO,
            estimated_fee_usd_e8: UsdE8::ZERO,
            notional_usd_e8: delta_usd_e8,
            slippage_bps: None,
            max_valid_mono_ns: now_mono_ns.saturating_add(self.cfg.intent_ttl_ns),
            is_inventory_expanding: false,
            is_risk_reducing: delta_usd_e8.0 > 0,
        })
    }

    /// Once a pair's flatten has failed `max_flatten_retries` times the strategy stops retrying
    /// (bounded rate use, M11) and asks the runner to HALT, which cancels and flattens the
    /// account at the venue with its own bounded slippage schedule.
    fn escalate_if_flatten_exhausted(&mut self, pair_key: &str, failed_attempts: u32) {
        if failed_attempts < self.cfg.max_flatten_retries {
            return;
        }
        self.stats.flatten_retries_exhausted += 1;
        error!(
            strategy = self.id(),
            pair_key,
            failed_attempts,
            max_flatten_retries = self.cfg.max_flatten_retries,
            "flatten retries exhausted; requesting runner HALT and venue-level flatten"
        );
        if self.halt_request.is_none() {
            self.halt_request = Some(format!(
                "hip3_cross_dex: flatten of pair {pair_key} failed {failed_attempts} times (max_flatten_retries={})",
                self.cfg.max_flatten_retries
            ));
        }
    }

    fn release_pair_position(&mut self, pair_key: &str, release_long: bool, release_short: bool) {
        if let Some(pos) = self.open_positions.remove(pair_key) {
            let mut released = 0i128;
            if release_long {
                released = released.saturating_add(pos.long_leg.isolated_margin_usd_e8);
            }
            if release_short {
                released = released.saturating_add(pos.short_leg.isolated_margin_usd_e8);
            }
            self.allocated_margin_usd_e8 = self
                .allocated_margin_usd_e8
                .saturating_sub(released)
                .max(0);
            self.last_pair_action_mono_ns
                .insert(pos.pair_key, self.last_event_mono_ns);
        }
    }
}

/// Takes a reduce-only close's partial fill off `leg.qty_e8` and returns what is still open.
/// A reduce-only order cannot fill past the position, so a fill larger than the tracked size
/// means the tracked size was wrong: logged loudly and treated as closed (never negative).
fn reduce_leg_by_close_fill(
    leg: &mut IsolatedLegPosition,
    filled_e8: i64,
    strategy: &str,
    pair_key: &str,
) -> i64 {
    if filled_e8 > leg.qty_e8 {
        error!(
            strategy,
            pair_key,
            coin = %leg.coin,
            tracked_qty_e8 = leg.qty_e8,
            filled_size_e8 = filled_e8,
            "reduce-only close filled more than the tracked leg size; treating the leg as closed"
        );
    }
    leg.qty_e8 = leg.qty_e8.saturating_sub(filled_e8).max(0);
    leg.qty_e8
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FlattenReason {
    BasisBlowout,
    DelistOrHalt,
    ReserveExhausted,
    NormalExit,
    /// Both entry legs filled, but different sizes: the pair is not a hedge, so both close.
    UnequalEntryFill,
}

impl DefiStrategy for Hip3CrossDexStrategy {
    fn id(&self) -> &'static str {
        "hip3_cross_dex"
    }

    fn required_chains(&self) -> &[ChainId] {
        &self.chains
    }

    fn state_read_specs(&self, _chain: ChainId) -> &[MulticallReadSpec] {
        &[]
    }

    fn on_event(&mut self, event: &DefiEvent, out: &mut Vec<DefiIntent>) {
        self.stats.events_seen += 1;
        let now_mono_ns = event.timings.wire_recv_mono_ns;
        self.last_event_mono_ns = now_mono_ns;

        match &event.payload {
            DefiPayload::HyperliquidDexSnapshot {
                dex,
                coin,
                bid_e8,
                ask_e8,
                bid_sz_e8,
                ask_sz_e8,
                oracle_e8,
                funding_hourly_e8,
                growth_mode,
                only_isolated,
            } => {
                self.handle_dex_snapshot(
                    SnapshotInput {
                        dex,
                        coin,
                        bid_e8: *bid_e8,
                        ask_e8: *ask_e8,
                        bid_sz_e8: *bid_sz_e8,
                        ask_sz_e8: *ask_sz_e8,
                        oracle_e8: *oracle_e8,
                        funding_hourly_e8: *funding_hourly_e8,
                        growth_mode: *growth_mode,
                        only_isolated: *only_isolated,
                    },
                    now_mono_ns,
                    out,
                );
            }
            DefiPayload::StateBatch { updates } => {
                self.flush_pending_lifecycle_actions(now_mono_ns, out);
                for u in updates {
                    if let StateUpdate::CustomJson { kind, data_json } = u {
                        match kind.as_str() {
                            KIND_HIP3_DEX_META => match serde_json::from_str::<Hip3DexMetaUpdate>(data_json) {
                                Ok(upd) => self.apply_meta_update(upd, now_mono_ns, out),
                                Err(err) => {
                                    warn!(
                                        strategy = self.id(),
                                        kind = KIND_HIP3_DEX_META,
                                        error = %err,
                                        "failed to decode hip3_dex_meta CustomJson payload"
                                    );
                                }
                            },
                            KIND_HIP3_MARGIN_STATE => {
                                match serde_json::from_str::<Hip3MarginStateUpdate>(data_json) {
                                    Ok(upd) => self.apply_margin_state_update(upd, now_mono_ns, out),
                                    Err(err) => {
                                        warn!(
                                            strategy = self.id(),
                                            kind = KIND_HIP3_MARGIN_STATE,
                                            error = %err,
                                            "failed to decode hip3_margin_state CustomJson payload"
                                        );
                                    }
                                }
                            }
                            _ => {}
                        }
                    }
                }
            }
            _ => {
                self.flush_pending_lifecycle_actions(now_mono_ns, out);
            }
        }
    }

    fn requested_halt(&self) -> Option<&str> {
        self.halt_request.as_deref()
    }

    fn on_tx_outcome(&mut self, outcome: &TxOutcome) {
        let strat_id = self.id();
        if outcome.strategy_id != strat_id {
            return;
        }
        let Some(intent_ref) = self.pending_intents.remove(&outcome.intent_id) else {
            self.stats.unknown_intent_outcomes += 1;
            warn!(
                strategy = strat_id,
                intent_id = outcome.intent_id,
                status = ?outcome.status,
                "received TxOutcome for unknown or already-settled intent_id"
            );
            return;
        };

        let confirmed = matches!(outcome.status, TxStatus::Confirmed);
        // What a non-confirmed order still executed (a partial IOC fill reports `Rejected` with
        // its filled size). `None` (non-order actions) and `Some(0)` both mean nothing filled.
        let partial_fill_e8 = if confirmed {
            None
        } else {
            outcome.filled_size_e8.filter(|&sz| sz > 0)
        };
        if partial_fill_e8.is_some()
            && matches!(
                intent_ref,
                PendingIntentRef::EntryMaker { .. }
                    | PendingIntentRef::EntryTakerHedge { .. }
                    | PendingIntentRef::EntryTakerLeg { .. }
            )
        {
            self.stats.partial_entry_fills += 1;
        }

        match intent_ref {
            PendingIntentRef::EntryMaker { pair_key } => {
                let Some(pos) = self.open_positions.get_mut(&pair_key) else {
                    return;
                };
                let PairState::PendingMaker {
                    maker_is_long,
                    maker_intent_id,
                    hedge_fee_ppm,
                    hedge_expected_gross_e8,
                } = pos.state
                else {
                    return;
                };
                if maker_intent_id != outcome.intent_id {
                    return;
                }
                if let Some(filled) = partial_fill_e8 {
                    // The maker filled part of its size: hedge exactly that part.
                    pos.long_leg.qty_e8 = filled;
                    pos.short_leg.qty_e8 = filled;
                    warn!(
                        strategy = strat_id,
                        pair_key = %pair_key,
                        intent_id = outcome.intent_id,
                        filled_size_e8 = filled,
                        "maker entry partially filled; hedging the filled size"
                    );
                }
                if confirmed || partial_fill_e8.is_some() {
                    pos.state = PairState::AwaitingTakerHedge {
                        maker_is_long,
                        hedge_fee_ppm,
                        hedge_expected_gross_e8,
                    };
                } else {
                    self.stats.maker_entries_aborted += 1;
                    self.release_pair_position(&pair_key, true, true);
                }
            }

            PendingIntentRef::EntryTakerHedge { pair_key } => {
                let mut unfilled_margin_release = 0i128;
                let mut unequal = false;
                if let Some(pos) = self.open_positions.get_mut(&pair_key)
                    && let PairState::PendingTakerHedge {
                        maker_is_long,
                        hedge_intent_id,
                    } = pos.state
                    && hedge_intent_id == outcome.intent_id
                {
                    if confirmed {
                        pos.state = PairState::OpenHedged;
                    } else if let Some(filled) = partial_fill_e8 {
                        // The hedge filled only part of the maker's size: neither leg is hedged
                        // in full, so close both at their filled sizes.
                        let hedge_leg = if maker_is_long {
                            &mut pos.short_leg
                        } else {
                            &mut pos.long_leg
                        };
                        hedge_leg.qty_e8 = filled;
                        unequal = true;
                        warn!(
                            strategy = strat_id,
                            pair_key = %pair_key,
                            intent_id = outcome.intent_id,
                            filled_size_e8 = filled,
                            "offsetting IOC taker hedge partially filled -> flattening both legs"
                        );
                    } else {
                        // Maker leg filled, offsetting taker hedge failed -> LegMismatch!
                        unfilled_margin_release = if maker_is_long {
                            pos.short_leg.isolated_margin_usd_e8
                        } else {
                            pos.long_leg.isolated_margin_usd_e8
                        };
                        pos.state = PairState::LegMismatch {
                            exposed_is_long: maker_is_long,
                            flatten_intent_id: None,
                            retry_count: 0,
                        };
                        self.stats.leg_mismatches_detected += 1;
                        warn!(
                            strategy = strat_id,
                            pair_key = %pair_key,
                            intent_id = outcome.intent_id,
                            exposed_is_long = maker_is_long,
                            status = ?outcome.status,
                            "maker filled but offsetting IOC taker hedge failed -> entering LegMismatch flatten recovery"
                        );
                    }
                }
                if unfilled_margin_release > 0 {
                    self.allocated_margin_usd_e8 = self
                        .allocated_margin_usd_e8
                        .saturating_sub(unfilled_margin_release)
                        .max(0);
                }
                if unequal {
                    self.begin_flattening(&pair_key, FlattenReason::UnequalEntryFill);
                }
            }

            PendingIntentRef::EntryTakerLeg {
                pair_key,
                is_long_leg,
            } => {
                let mut action: Option<(bool, bool, i128)> = None; // (remove_pair, release_unfilled_margin)
                let mut unequal = false;
                if let Some(pos) = self.open_positions.get_mut(&pair_key)
                    && let PairState::PendingEntry {
                        mut long_status,
                        mut short_status,
                    } = pos.state
                {
                    // A leg that filled anything holds a position of what it filled (`Confirmed`
                    // with `qty_e8` = the filled size); `NeedsSubmit` marks a leg that filled
                    // nothing (terminal entry failure).
                    let new_leg_status = if confirmed || partial_fill_e8.is_some() {
                        LegOrderStatus::Confirmed
                    } else {
                        LegOrderStatus::NeedsSubmit
                    };
                    let pending = LegOrderStatus::Pending {
                        intent_id: outcome.intent_id,
                    };
                    let (status, leg) = if is_long_leg {
                        (&mut long_status, &mut pos.long_leg)
                    } else {
                        (&mut short_status, &mut pos.short_leg)
                    };
                    if *status == pending {
                        *status = new_leg_status;
                        if let Some(filled) = partial_fill_e8 {
                            leg.qty_e8 = filled;
                            warn!(
                                strategy = strat_id,
                                pair_key = %pair_key,
                                intent_id = outcome.intent_id,
                                is_long_leg,
                                filled_size_e8 = filled,
                                "taker entry leg partially filled; tracking the filled size"
                            );
                        }
                    }

                    match (long_status, short_status) {
                        (LegOrderStatus::Confirmed, LegOrderStatus::Confirmed)
                            if pos.long_leg.qty_e8 == pos.short_leg.qty_e8 =>
                        {
                            pos.state = PairState::OpenHedged;
                        }
                        (LegOrderStatus::Confirmed, LegOrderStatus::Confirmed) => {
                            // Both legs hold a position, but of different sizes.
                            unequal = true;
                            warn!(
                                strategy = strat_id,
                                pair_key = %pair_key,
                                long_qty_e8 = pos.long_leg.qty_e8,
                                short_qty_e8 = pos.short_leg.qty_e8,
                                "taker-taker entry legs filled unequal sizes -> flattening both legs"
                            );
                        }
                        (LegOrderStatus::NeedsSubmit, LegOrderStatus::NeedsSubmit) => {
                            action = Some((true, false, 0));
                        }
                        (LegOrderStatus::Confirmed, LegOrderStatus::NeedsSubmit) => {
                            let release = pos.short_leg.isolated_margin_usd_e8;
                            pos.state = PairState::LegMismatch {
                                exposed_is_long: true,
                                flatten_intent_id: None,
                                retry_count: 0,
                            };
                            self.stats.leg_mismatches_detected += 1;
                            warn!(
                                strategy = strat_id,
                                pair_key = %pair_key,
                                intent_id = outcome.intent_id,
                                status = ?outcome.status,
                                "taker-taker entry mismatch: LONG filled, SHORT failed -> entering LegMismatch flatten recovery"
                            );
                            action = Some((false, true, release));
                        }
                        (LegOrderStatus::NeedsSubmit, LegOrderStatus::Confirmed) => {
                            let release = pos.long_leg.isolated_margin_usd_e8;
                            pos.state = PairState::LegMismatch {
                                exposed_is_long: false,
                                flatten_intent_id: None,
                                retry_count: 0,
                            };
                            self.stats.leg_mismatches_detected += 1;
                            warn!(
                                strategy = strat_id,
                                pair_key = %pair_key,
                                intent_id = outcome.intent_id,
                                status = ?outcome.status,
                                "taker-taker entry mismatch: SHORT filled, LONG failed -> entering LegMismatch flatten recovery"
                            );
                            action = Some((false, true, release));
                        }
                        _ => {
                            pos.state = PairState::PendingEntry {
                                long_status,
                                short_status,
                            };
                        }
                    }
                }
                if let Some((remove_pair, release_unfilled, release_amt)) = action {
                    if remove_pair {
                        self.release_pair_position(&pair_key, true, true);
                    } else if release_unfilled && release_amt > 0 {
                        self.allocated_margin_usd_e8 = self
                            .allocated_margin_usd_e8
                            .saturating_sub(release_amt)
                            .max(0);
                    }
                }
                if unequal {
                    self.begin_flattening(&pair_key, FlattenReason::UnequalEntryFill);
                }
            }

            PendingIntentRef::MismatchFlatten { pair_key } => {
                let mut remove_exposed_long: Option<bool> = None;
                let mut exhausted_after: Option<u32> = None;
                if let Some(pos) = self.open_positions.get_mut(&pair_key)
                    && let PairState::LegMismatch {
                        exposed_is_long,
                        flatten_intent_id,
                        retry_count,
                    } = pos.state
                    && flatten_intent_id == Some(outcome.intent_id)
                {
                    if confirmed {
                        remove_exposed_long = Some(exposed_is_long);
                    } else if let Some(filled) = partial_fill_e8 {
                        // The reduce-only IOC closed part of the exposure: only the rest is
                        // still open. Progress, not a failed flatten, so `retry_count` stays.
                        let leg = if exposed_is_long {
                            &mut pos.long_leg
                        } else {
                            &mut pos.short_leg
                        };
                        let remaining = reduce_leg_by_close_fill(leg, filled, strat_id, &pair_key);
                        self.stats.partial_close_fills += 1;
                        if remaining == 0 {
                            remove_exposed_long = Some(exposed_is_long);
                        } else {
                            pos.state = PairState::LegMismatch {
                                exposed_is_long,
                                flatten_intent_id: None,
                                retry_count,
                            };
                            warn!(
                                strategy = strat_id,
                                pair_key = %pair_key,
                                intent_id = outcome.intent_id,
                                filled_size_e8 = filled,
                                remaining_qty_e8 = remaining,
                                retry_count,
                                "LegMismatch flatten partially filled -> flattening the remaining size on next tick"
                            );
                        }
                    } else {
                        let next_retry = retry_count.saturating_add(1);
                        pos.state = PairState::LegMismatch {
                            exposed_is_long,
                            flatten_intent_id: None,
                            retry_count: next_retry,
                        };
                        self.stats.close_retries += 1;
                        warn!(
                            strategy = strat_id,
                            pair_key = %pair_key,
                            intent_id = outcome.intent_id,
                            retry_count = next_retry,
                            status = ?outcome.status,
                            "LegMismatch flatten order failed -> scheduling retry on next tick"
                        );
                        exhausted_after = Some(next_retry);
                    }
                }
                if let Some(exposed_is_long) = remove_exposed_long {
                    self.release_pair_position(&pair_key, exposed_is_long, !exposed_is_long);
                }
                if let Some(retries) = exhausted_after {
                    self.escalate_if_flatten_exhausted(&pair_key, retries);
                }
            }

            PendingIntentRef::CloseLeg {
                pair_key,
                is_long_leg,
            } => {
                let mut fully_closed = false;
                let mut failed_after: Option<u32> = None;
                if let Some(pos) = self.open_positions.get_mut(&pair_key)
                    && let PairState::Flattening {
                        reason,
                        mut long_close,
                        mut short_close,
                        mut retry_count,
                    } = pos.state
                {
                    let target = if is_long_leg {
                        &mut long_close
                    } else {
                        &mut short_close
                    };
                    if *target == (LegOrderStatus::Pending { intent_id: outcome.intent_id }) {
                        if confirmed {
                            *target = LegOrderStatus::Confirmed;
                        } else if let Some(filled) = partial_fill_e8 {
                            // The reduce-only IOC closed part of the leg: only the rest is still
                            // open. Progress, not a failed close, so `retry_count` stays.
                            let leg = if is_long_leg {
                                &mut pos.long_leg
                            } else {
                                &mut pos.short_leg
                            };
                            let remaining =
                                reduce_leg_by_close_fill(leg, filled, strat_id, &pair_key);
                            self.stats.partial_close_fills += 1;
                            if remaining == 0 {
                                *target = LegOrderStatus::Confirmed;
                            } else {
                                *target = LegOrderStatus::NeedsSubmit;
                                warn!(
                                    strategy = strat_id,
                                    pair_key = %pair_key,
                                    intent_id = outcome.intent_id,
                                    is_long_leg,
                                    filled_size_e8 = filled,
                                    remaining_qty_e8 = remaining,
                                    retry_count,
                                    "Flattening close leg partially filled -> closing the remaining size on next tick"
                                );
                            }
                        } else {
                            *target = LegOrderStatus::NeedsSubmit;
                            retry_count = retry_count.saturating_add(1);
                            self.stats.close_retries += 1;
                            warn!(
                                strategy = strat_id,
                                pair_key = %pair_key,
                                intent_id = outcome.intent_id,
                                is_long_leg,
                                retry_count,
                                status = ?outcome.status,
                                "Flattening close leg failed -> keeping position open and scheduling retry"
                            );
                            failed_after = Some(retry_count);
                        }
                    }
                    if long_close == LegOrderStatus::Confirmed
                        && short_close == LegOrderStatus::Confirmed
                    {
                        fully_closed = true;
                    } else {
                        pos.state = PairState::Flattening {
                            reason,
                            long_close,
                            short_close,
                            retry_count,
                        };
                    }
                }
                if fully_closed {
                    self.release_pair_position(&pair_key, true, true);
                } else if let Some(retries) = failed_after {
                    self.escalate_if_flatten_exhausted(&pair_key, retries);
                }
            }

            PendingIntentRef::MarginTopup {
                dex,
                coin,
                is_long,
                delta_usd_e8,
            } => {
                if !confirmed && delta_usd_e8 > 0 {
                    self.idle_usdc_reserve_e8 =
                        self.idle_usdc_reserve_e8.saturating_add(delta_usd_e8);
                    for pos in self.open_positions.values_mut() {
                        let leg = if is_long {
                            &mut pos.long_leg
                        } else {
                            &mut pos.short_leg
                        };
                        if leg.coin == coin && leg.dex == dex {
                            leg.isolated_margin_usd_e8 = leg
                                .isolated_margin_usd_e8
                                .saturating_sub(delta_usd_e8)
                                .max(0);
                        }
                    }
                    self.stats.margin_topup_rollbacks += 1;
                    warn!(
                        strategy = strat_id,
                        dex = %dex,
                        coin = %coin,
                        intent_id = outcome.intent_id,
                        status = ?outcome.status,
                        "UpdateIsolatedMargin top-up failed -> rolled back idle USDC reserve debit"
                    );
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Pure integer math helpers (zero f64)
// ---------------------------------------------------------------------------

#[inline]
fn floor_div_i128(num: i128, denom: i128) -> i128 {
    debug_assert!(denom > 0);
    num.div_euclid(denom)
}

#[inline]
fn ceil_div_i128(num: i128, denom: i128) -> i128 {
    debug_assert!(denom > 0);
    if num >= 0 {
        num.saturating_add(denom - 1) / denom
    } else {
        num / denom
    }
}

#[inline]
fn scale_fee_ppm_ceil(base_ppm: u32, scale_bps: u32) -> u32 {
    let prod = (base_ppm as u64).saturating_mul(scale_bps as u64);
    let q = prod.div_ceil(10_000);
    q.min(u32::MAX as u64) as u32
}

/// Computes expected 24-hour net funding carry in `ppm` (`1e-6`) for (Long `long_funding`, Short `short_funding`).
///
/// On Hyperliquid, positive hourly funding is paid by longs to shorts:
/// `net_hourly_e8 = short_funding_hourly_e8 - long_funding_hourly_e8`.
/// Converting `1e-8` rate to `1e-6` (`ppm`) over 24 hours: `floor(net_hourly_e8 * 24 / 100)`.
#[inline]
pub fn compute_24h_funding_carry_ppm(
    long_funding_hourly_e8: i64,
    short_funding_hourly_e8: i64,
) -> i64 {
    let net_hourly_e8 = (short_funding_hourly_e8 as i128) - (long_funding_hourly_e8 as i128);
    floor_div_i128(net_hourly_e8.saturating_mul(24), 100) as i64
}

#[inline]
fn candidate_score(c: &EvaluatedCandidate) -> i64 {
    let rt_fee = (c.long_fee_ppm as i64)
        + (c.short_fee_ppm as i64)
        + (c.exit_long_fee_ppm as i64)
        + (c.exit_short_fee_ppm as i64);
    let net_entry = c.entry_edge_ppm - rt_fee;
    net_entry.saturating_add(c.funding_24h_ppm)
}

// ---------------------------------------------------------------------------
// Read-Only Live Snapshot Collector (`https://api.hyperliquid.xyz/info`)
// ---------------------------------------------------------------------------

#[derive(Debug, Error)]
pub enum Hip3CollectorError {
    #[error("HTTP client build error: {0}")]
    HttpBuild(String),
    #[error("HTTP request to {endpoint} failed: {reason}")]
    Http { endpoint: String, reason: String },
    #[error("HTTP {status} from {endpoint} for payload '{payload_kind}'")]
    HttpStatus {
        endpoint: String,
        payload_kind: String,
        status: u16,
    },
    #[error("JSON decode error for '{payload_kind}': {reason}")]
    Decode {
        payload_kind: String,
        reason: String,
    },
    #[error("fixed-point decimal parse error on field '{field}' value '{raw}'")]
    FixedParse { field: String, raw: String },
}

/// Auditable fail-loudly skip & parse counters returned by the HIP-3 live collector.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Hip3CollectorStats {
    pub rows_parsed: u64,
    pub skipped_missing_or_invalid_oracle: u64,
    pub skipped_missing_or_invalid_funding: u64,
    pub skipped_missing_or_invalid_meta: u64,
    pub skipped_invalid_fee_scale: u64,
    pub skipped_empty_books: u64,
    pub unknown_margin_mode_fail_closed: u64,
}

impl Hip3CollectorStats {
    fn merge(&mut self, other: &Self) {
        self.rows_parsed += other.rows_parsed;
        self.skipped_missing_or_invalid_oracle += other.skipped_missing_or_invalid_oracle;
        self.skipped_missing_or_invalid_funding += other.skipped_missing_or_invalid_funding;
        self.skipped_missing_or_invalid_meta += other.skipped_missing_or_invalid_meta;
        self.skipped_invalid_fee_scale += other.skipped_invalid_fee_scale;
        self.skipped_empty_books += other.skipped_empty_books;
        self.unknown_margin_mode_fail_closed += other.unknown_margin_mode_fail_closed;
    }
}

/// Configuration for read-only live Hyperliquid HIP-3 snapshot collection.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Hip3CollectorConfig {
    pub info_url: String,
    pub dexes: Vec<String>,
    pub symbol_aliases: BTreeMap<String, String>,
    pub timeout_ms: u64,
    pub max_concurrent_books: usize,
    /// Optional filter of canonical symbols (empty = collect all overlapping symbols across `dexes`).
    pub target_symbols: Vec<String>,
}

impl Default for Hip3CollectorConfig {
    fn default() -> Self {
        Self {
            info_url: DEFAULT_HYPERLIQUID_INFO_URL.to_string(),
            dexes: default_dexes(),
            symbol_aliases: default_symbol_aliases(),
            timeout_ms: 10_000,
            max_concurrent_books: 6,
            target_symbols: Vec::new(),
        }
    }
}

#[derive(Debug, Deserialize)]
struct HlMetaResponse {
    universe: Vec<HlAssetMeta>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct HlAssetMeta {
    name: String,
    #[serde(default)]
    sz_decimals: Option<u8>,
    #[serde(default)]
    max_leverage: Option<u32>,
    #[serde(default)]
    only_isolated: Option<bool>,
    #[serde(default)]
    margin_mode: Option<String>,
    #[serde(default)]
    growth_mode: Option<String>,
    #[serde(default)]
    deployer_fee_scale: Option<String>,
    #[serde(default)]
    is_delisted: Option<bool>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct HlAssetCtx {
    #[serde(default)]
    funding: Option<String>,
    #[serde(default)]
    oracle_px: Option<String>,
}

#[derive(Debug, Deserialize)]
struct HlL2BookResponse {
    levels: [Vec<HlBookLevel>; 2],
}

#[derive(Debug, Deserialize)]
struct HlBookLevel {
    px: String,
    sz: String,
}

struct CollectedBookSnapshot {
    row: LiveAssetRow,
    bid_e8: i64,
    ask_e8: i64,
    bid_sz_e8: i64,
    ask_sz_e8: i64,
    wire_mono_ns: u64,
}

/// Strictly validated asset row decoded from Hyperliquid `metaAndAssetCtxs`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveAssetRow {
    pub dex: String,
    pub coin: String,
    pub canonical_sym: String,
    pub oracle_e8: i64,
    pub funding_hourly_e8: i64,
    pub growth_mode: bool,
    pub only_isolated: bool,
    pub deployer_fee_scale_bps: Option<u32>,
    pub is_delisted: bool,
    pub max_leverage: u32,
    pub sz_decimals: u8,
}

/// Parses raw Hyperliquid `metaAndAssetCtxs` JSON bytes strictly without silent defaults.
///
/// Missing or unparseable required fields (`oraclePx`, `funding`, `szDecimals`, `maxLeverage`,
/// malformed `deployerFeeScale`) emit structured warnings, increment explicit counters in
/// [`Hip3CollectorStats`], and skip the affected asset rather than coercing to `0`/`false`.
/// Unknown `marginMode` strings fail closed to `only_isolated = true`.
pub fn parse_hip3_meta_and_ctxs(
    dex: &str,
    raw: &[u8],
    aliases: &BTreeMap<String, String>,
) -> Result<(Vec<LiveAssetRow>, Hip3CollectorStats), Hip3CollectorError> {
    let (meta, ctxs): (HlMetaResponse, Vec<HlAssetCtx>) =
        serde_json::from_slice(raw).map_err(|e| Hip3CollectorError::Decode {
            payload_kind: format!("metaAndAssetCtxs:{dex}"),
            reason: e.to_string(),
        })?;

    if meta.universe.len() != ctxs.len() {
        return Err(Hip3CollectorError::Decode {
            payload_kind: format!("metaAndAssetCtxs:{dex}"),
            reason: format!(
                "universe length ({}) != assetCtxs length ({})",
                meta.universe.len(),
                ctxs.len()
            ),
        });
    }

    let mut stats = Hip3CollectorStats::default();
    let mut rows = Vec::with_capacity(meta.universe.len());

    for (asset, ctx) in meta.universe.into_iter().zip(ctxs) {
        if asset.name.trim().is_empty() {
            stats.skipped_missing_or_invalid_meta += 1;
            warn!(dex, "skipping HIP-3 asset row: empty coin name");
            continue;
        }
        let Some(sz_decimals) = asset.sz_decimals.filter(|&d| d <= 8) else {
            stats.skipped_missing_or_invalid_meta += 1;
            warn!(
                dex,
                coin = %asset.name,
                sz_decimals = ?asset.sz_decimals,
                "skipping HIP-3 asset row: missing or out-of-range szDecimals"
            );
            continue;
        };
        let Some(max_leverage) = asset.max_leverage.filter(|&l| l > 0) else {
            stats.skipped_missing_or_invalid_meta += 1;
            warn!(
                dex,
                coin = %asset.name,
                max_leverage = ?asset.max_leverage,
                "skipping HIP-3 asset row: missing or zero maxLeverage"
            );
            continue;
        };
        let Some(oracle_raw) = ctx.oracle_px.as_deref() else {
            stats.skipped_missing_or_invalid_oracle += 1;
            warn!(dex, coin = %asset.name, "skipping HIP-3 asset row: missing oraclePx");
            continue;
        };
        let Some(oracle_e8) = parse_fixed_e8(oracle_raw.as_bytes()).filter(|&v| v > 0) else {
            stats.skipped_missing_or_invalid_oracle += 1;
            warn!(
                dex,
                coin = %asset.name,
                oracle_px = oracle_raw,
                "skipping HIP-3 asset row: invalid or non-positive oraclePx"
            );
            continue;
        };
        let Some(funding_raw) = ctx.funding.as_deref() else {
            stats.skipped_missing_or_invalid_funding += 1;
            warn!(dex, coin = %asset.name, "skipping HIP-3 asset row: missing required funding field");
            continue;
        };
        let Some(funding_hourly_e8) = parse_fixed_e8(funding_raw.as_bytes()) else {
            stats.skipped_missing_or_invalid_funding += 1;
            warn!(
                dex,
                coin = %asset.name,
                funding = funding_raw,
                "skipping HIP-3 asset row: unparseable funding field"
            );
            continue;
        };

        let deployer_fee_scale_bps = match asset.deployer_fee_scale.as_deref() {
            Some(s) => {
                let parsed = parse_fixed_e8(s.as_bytes())
                    .filter(|&v| v >= 0)
                    .and_then(|scaled_e8| {
                        u32::try_from((scaled_e8 as i128 * BPS_SCALE) / USD_E8_SCALE).ok()
                    });
                let Some(bps) = parsed else {
                    stats.skipped_invalid_fee_scale += 1;
                    warn!(
                        dex,
                        coin = %asset.name,
                        deployer_fee_scale = s,
                        "skipping HIP-3 asset row: invalid deployerFeeScale"
                    );
                    continue;
                };
                Some(bps)
            }
            None => None,
        };

        // Hyperliquid's `metaAndAssetCtxs` omits `isDelisted` / `onlyIsolated` (or sets them
        // to `null`) when false, and sets them to `true` when active. Explicit pattern matching
        // avoids silent `unwrap_or` coercions, while unknown `marginMode` strings fail closed.
        let is_delisted = matches!(asset.is_delisted, Some(true));
        let margin_mode_isolated = match asset.margin_mode.as_deref() {
            None => false,
            Some(m)
                if m.eq_ignore_ascii_case("noCross")
                    || m.eq_ignore_ascii_case("strictIsolated") =>
            {
                true
            }
            Some(m) if m.eq_ignore_ascii_case("normal") || m.eq_ignore_ascii_case("cross") => false,
            Some(other) => {
                stats.unknown_margin_mode_fail_closed += 1;
                warn!(
                    dex,
                    coin = %asset.name,
                    margin_mode = other,
                    "unrecognized HIP-3 marginMode; failing closed to only_isolated=true"
                );
                true
            }
        };
        let only_isolated = matches!(asset.only_isolated, Some(true)) || margin_mode_isolated;

        let growth_mode = match asset.growth_mode.as_deref() {
            Some(g) if g.eq_ignore_ascii_case("enabled") => true,
            Some(g) if g.eq_ignore_ascii_case("disabled") => false,
            Some(other) => {
                warn!(
                    dex,
                    coin = %asset.name,
                    growth_mode = other,
                    "unrecognized HIP-3 growthMode; failing closed to growth_mode=false"
                );
                false
            }
            None => false,
        };

        let base = asset
            .name
            .split_once(':')
            .map(|(_, s)| s)
            .unwrap_or(&asset.name)
            .trim()
            .to_ascii_uppercase();
        let canonical_sym = aliases.get(&base).cloned().unwrap_or(base);

        stats.rows_parsed += 1;
        rows.push(LiveAssetRow {
            dex: dex.to_ascii_lowercase(),
            coin: asset.name,
            canonical_sym,
            oracle_e8,
            funding_hourly_e8,
            growth_mode,
            only_isolated,
            deployer_fee_scale_bps,
            is_delisted,
            max_leverage,
            sz_decimals,
        });
    }

    Ok((rows, stats))
}

/// Fetches a fresh read-only cross-DEX snapshot across `xyz`, `io`, `para` directly from
/// `https://api.hyperliquid.xyz/info` (`metaAndAssetCtxs` + `l2Book`), returning normalized
/// [`DefiEvent`]s suitable for live shadow execution or fixture capture.
pub async fn fetch_live_hip3_events(
    cfg: &Hip3CollectorConfig,
) -> Result<Vec<DefiEvent>, Hip3CollectorError> {
    let (events, _stats) = fetch_live_hip3_events_with_stats(cfg).await?;
    Ok(events)
}

/// Variant of [`fetch_live_hip3_events`] that also returns structured [`Hip3CollectorStats`].
pub async fn fetch_live_hip3_events_with_stats(
    cfg: &Hip3CollectorConfig,
) -> Result<(Vec<DefiEvent>, Hip3CollectorStats), Hip3CollectorError> {
    let timeout = Duration::from_millis(cfg.timeout_ms.max(1_000));
    let client = reqwest::Client::builder()
        .connect_timeout(timeout)
        .timeout(timeout)
        .user_agent("rust-crypto-mm-hip3/0.2")
        .build()
        .map_err(|e| Hip3CollectorError::HttpBuild(e.to_string()))?;
    let clock = MonotonicClock::new();
    fetch_live_hip3_events_with_client_and_stats(&client, &clock, cfg).await
}

/// Reusable-client variant of [`fetch_live_hip3_events`] for long-running live shadow loops.
pub async fn fetch_live_hip3_events_with_client(
    client: &reqwest::Client,
    clock: &MonotonicClock,
    cfg: &Hip3CollectorConfig,
) -> Result<Vec<DefiEvent>, Hip3CollectorError> {
    let (events, _stats) =
        fetch_live_hip3_events_with_client_and_stats(client, clock, cfg).await?;
    Ok(events)
}

/// Reusable-client variant returning both normalized events and auditable [`Hip3CollectorStats`].
pub async fn fetch_live_hip3_events_with_client_and_stats(
    client: &reqwest::Client,
    clock: &MonotonicClock,
    cfg: &Hip3CollectorConfig,
) -> Result<(Vec<DefiEvent>, Hip3CollectorStats), Hip3CollectorError> {
    let dex_limit = cfg.max_concurrent_books.clamp(1, 8);
    let mut total_stats = Hip3CollectorStats::default();

    // 1. Fetch `metaAndAssetCtxs` concurrently across configured HIP-3 DEXs.
    let meta_results: Vec<Result<(Vec<LiveAssetRow>, Hip3CollectorStats), Hip3CollectorError>> =
        stream::iter(cfg.dexes.iter().cloned())
            .map(|dex| {
                let info_url = cfg.info_url.clone();
                let aliases = cfg.symbol_aliases.clone();
                async move {
                    let body = serde_json::json!({ "type": "metaAndAssetCtxs", "dex": dex });
                    let resp = client
                        .post(&info_url)
                        .json(&body)
                        .send()
                        .await
                        .map_err(|source| Hip3CollectorError::Http {
                            endpoint: info_url.clone(),
                            reason: source.without_url().to_string(),
                        })?;
                    let status = resp.status();
                    if !status.is_success() {
                        return Err(Hip3CollectorError::HttpStatus {
                            endpoint: info_url,
                            payload_kind: format!("metaAndAssetCtxs:{dex}"),
                            status: status.as_u16(),
                        });
                    }
                    let raw = resp.bytes().await.map_err(|source| Hip3CollectorError::Http {
                        endpoint: info_url.clone(),
                        reason: source.without_url().to_string(),
                    })?;
                    parse_hip3_meta_and_ctxs(&dex, &raw, &aliases)
                }
            })
            .buffer_unordered(dex_limit)
            .collect()
            .await;

    let mut by_symbol: BTreeMap<String, Vec<LiveAssetRow>> = BTreeMap::new();
    for res in meta_results {
        let (rows, dex_stats) = res?;
        total_stats.merge(&dex_stats);
        for row in rows {
            by_symbol
                .entry(row.canonical_sym.clone())
                .or_default()
                .push(row);
        }
    }

    let target_filter: BTreeSet<String> = cfg
        .target_symbols
        .iter()
        .map(|s| s.trim().to_ascii_uppercase())
        .collect();

    // Keep only symbols present on >= 2 distinct DEXs (and matching target_symbols if non-empty).
    let mut selected_rows: Vec<LiveAssetRow> = Vec::new();
    for (sym, rows) in by_symbol {
        if !target_filter.is_empty() && !target_filter.contains(&sym) {
            continue;
        }
        let distinct_dexes: BTreeSet<&str> = rows.iter().map(|r| r.dex.as_str()).collect();
        if distinct_dexes.len() >= 2 {
            selected_rows.extend(rows);
        }
    }
    selected_rows.sort_by(|a, b| a.coin.cmp(&b.coin));

    // 2. Fetch `l2Book` concurrently with bounded concurrency, stamping monotonic time BEFORE parsing.
    let concurrency = cfg.max_concurrent_books.clamp(1, 16);
    let book_results: Vec<Result<Option<CollectedBookSnapshot>, Hip3CollectorError>> =
        stream::iter(selected_rows)
            .map(|row| {
                let info_url = cfg.info_url.clone();
                async move {
                    let body = serde_json::json!({ "type": "l2Book", "coin": row.coin });
                    let resp = client
                        .post(&info_url)
                        .json(&body)
                        .send()
                        .await
                        .map_err(|source| Hip3CollectorError::Http {
                            endpoint: info_url.clone(),
                            reason: source.without_url().to_string(),
                        })?;
                    let status = resp.status();
                    if !status.is_success() {
                        return Err(Hip3CollectorError::HttpStatus {
                            endpoint: info_url,
                            payload_kind: format!("l2Book:{}", row.coin),
                            status: status.as_u16(),
                        });
                    }
                    let raw = resp.bytes().await.map_err(|source| Hip3CollectorError::Http {
                        endpoint: info_url.clone(),
                        reason: source.without_url().to_string(),
                    })?;
                    // Stamp monotonic wire_recv_mono_ns BEFORE JSON parsing.
                    let wire_mono_ns = clock.now_mono_ns();
                    let book: HlL2BookResponse =
                        serde_json::from_slice(&raw).map_err(|e| Hip3CollectorError::Decode {
                            payload_kind: format!("l2Book:{}", row.coin),
                            reason: e.to_string(),
                        })?;
                    let (Some(best_bid), Some(best_ask)) =
                        (book.levels[0].first(), book.levels[1].first())
                    else {
                        warn!(dex = %row.dex, coin = %row.coin, "skipping HIP-3 l2Book with empty bid or ask side");
                        return Ok(None);
                    };
                    let bid_e8 = parse_fixed_e8(best_bid.px.as_bytes()).ok_or_else(|| {
                        Hip3CollectorError::FixedParse {
                            field: "bid.px".into(),
                            raw: best_bid.px.clone(),
                        }
                    })?;
                    let bid_sz_e8 = parse_fixed_e8(best_bid.sz.as_bytes()).ok_or_else(|| {
                        Hip3CollectorError::FixedParse {
                            field: "bid.sz".into(),
                            raw: best_bid.sz.clone(),
                        }
                    })?;
                    let ask_e8 = parse_fixed_e8(best_ask.px.as_bytes()).ok_or_else(|| {
                        Hip3CollectorError::FixedParse {
                            field: "ask.px".into(),
                            raw: best_ask.px.clone(),
                        }
                    })?;
                    let ask_sz_e8 = parse_fixed_e8(best_ask.sz.as_bytes()).ok_or_else(|| {
                        Hip3CollectorError::FixedParse {
                            field: "ask.sz".into(),
                            raw: best_ask.sz.clone(),
                        }
                    })?;
                    Ok(Some(CollectedBookSnapshot {
                        row,
                        bid_e8,
                        ask_e8,
                        bid_sz_e8,
                        ask_sz_e8,
                        wire_mono_ns,
                    }))
                }
            })
            .buffer_unordered(concurrency)
            .collect()
            .await;

    let mut collected = Vec::new();
    for res in book_results {
        match res? {
            Some(item) => collected.push(item),
            None => total_stats.skipped_empty_books += 1,
        }
    }
    collected.sort_by_key(|item| item.wire_mono_ns);

    let mut events = Vec::with_capacity(collected.len() + 1);
    if !collected.is_empty() {
        let first_mono = collected[0].wire_mono_ns;
        let first_wall = clock.mono_to_wall_ns(first_mono);
        let first_ts_s = (first_wall.max(0) / 1_000_000_000) as u64;

        // Emit metadata StateBatch first so `deployerFeeScale`, `szDecimals`, & `isDelisted`
        // are populated fail-closed before any snapshot evaluates.
        let mut meta_updates = Vec::with_capacity(collected.len());
        for snap in &collected {
            let upd = Hip3DexMetaUpdate {
                dex: snap.row.dex.clone(),
                coin: Some(snap.row.coin.clone()),
                deployer_fee_scale_bps: snap.row.deployer_fee_scale_bps,
                is_delisted: Some(snap.row.is_delisted),
                near_earnings_halt: Some(false),
                max_leverage: Some(snap.row.max_leverage),
                sz_decimals: Some(snap.row.sz_decimals),
            };
            let data_json = serde_json::to_string(&upd).map_err(|e| Hip3CollectorError::Decode {
                payload_kind: format!("hip3_dex_meta:{}", snap.row.coin),
                reason: e.to_string(),
            })?;
            meta_updates.push(StateUpdate::CustomJson {
                kind: KIND_HIP3_DEX_META.to_string(),
                data_json,
            });
        }
        events.push(DefiEvent {
            chain: ChainId::HyperEvm,
            block_number: 0,
            block_hash: B256::ZERO,
            block_timestamp_s: first_ts_s,
            base_fee_wei: Wei::ZERO,
            timings: EventTimings::from_wire(first_mono, first_wall, 0),
            payload: DefiPayload::StateBatch {
                updates: meta_updates,
            },
        });

        for snap in collected {
            let wall_ns = clock.mono_to_wall_ns(snap.wire_mono_ns);
            let ts_s = (wall_ns.max(0) / 1_000_000_000) as u64;
            events.push(DefiEvent {
                chain: ChainId::HyperEvm,
                block_number: 0,
                block_hash: B256::ZERO,
                block_timestamp_s: ts_s,
                base_fee_wei: Wei::ZERO,
                timings: EventTimings::from_wire(snap.wire_mono_ns, wall_ns, 0),
                payload: DefiPayload::HyperliquidDexSnapshot {
                    dex: snap.row.dex,
                    coin: snap.row.coin,
                    bid_e8: snap.bid_e8,
                    ask_e8: snap.ask_e8,
                    bid_sz_e8: snap.bid_sz_e8,
                    ask_sz_e8: snap.ask_sz_e8,
                    oracle_e8: snap.row.oracle_e8,
                    funding_hourly_e8: snap.row.funding_hourly_e8,
                    growth_mode: snap.row.growth_mode,
                    only_isolated: snap.row.only_isolated,
                },
            });
        }
    }

    Ok((events, total_stats))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_validation_enforces_hard_leverage_reserve_oracle_fee_hurdle_and_quote_age() {
        let ok = Hip3CrossDexConfig::default();
        assert!(ok.validate().is_ok());

        let bad_lev = Hip3CrossDexConfig {
            max_isolated_leverage_bps: 30_000, // > 2.5x must fail!
            ..Hip3CrossDexConfig::default()
        };
        assert!(bad_lev.validate().is_err());

        let bad_res = Hip3CrossDexConfig {
            idle_usdc_reserve_bps: 2_000, // < 30% must fail!
            ..Hip3CrossDexConfig::default()
        };
        assert!(bad_res.validate().is_err());

        let bad_oracle = Hip3CrossDexConfig {
            max_oracle_diff_bps: 20, // > 15 bps must fail!
            ..Hip3CrossDexConfig::default()
        };
        assert!(bad_oracle.validate().is_err());

        let bad_fee_scale = Hip3CrossDexConfig {
            max_deployer_fee_scale_bps: 12_000, // > 1.0x must fail!
            ..Hip3CrossDexConfig::default()
        };
        assert!(bad_fee_scale.validate().is_err());

        let bad_taker_edge = Hip3CrossDexConfig {
            min_taker_edge_ppm: 150, // < 200 ppm (2.0 bps) net above round-trip taker fees must fail!
            ..Hip3CrossDexConfig::default()
        };
        assert!(bad_taker_edge.validate().is_err());

        let bad_quote_age = Hip3CrossDexConfig {
            max_quote_age_ns: 0,
            ..Hip3CrossDexConfig::default()
        };
        assert!(bad_quote_age.validate().is_err());
    }

    #[test]
    fn funding_carry_24h_ppm_handles_both_legs_paid_and_negative_carry() {
        // Wave 2 live NBIS: long io:NBIS (-0.0000174933) + short xyz:NBIS (+0.0000111086)
        // Net hourly = +0.0000286019 (+2860 in e8) => 24h = 2860 * 24 / 100 = 686 ppm (6.86 bps/day)
        let nbis_carry = compute_24h_funding_carry_ppm(-1_749, 1_111);
        assert_eq!(nbis_carry, 686);

        // Reverse direction is strictly negative
        let rev = compute_24h_funding_carry_ppm(1_111, -1_749);
        assert!(rev < -680);
    }

    #[test]
    fn collector_parser_rejects_missing_funding_oracle_sz_decimals_and_fails_closed_margin_mode() {
        let payload = serde_json::json!([
            {
                "universe": [
                    {
                        "name": "xyz:NVDA",
                        "szDecimals": 2,
                        "maxLeverage": 10,
                        "growthMode": "enabled",
                        "deployerFeeScale": "1.0",
                        "marginMode": null,
                        "onlyIsolated": null,
                        "isDelisted": null
                    },
                    {
                        "name": "xyz:NO_FUNDING",
                        "szDecimals": 2,
                        "maxLeverage": 10,
                        "growthMode": "enabled"
                    },
                    {
                        "name": "xyz:NO_SZ_DEC",
                        "maxLeverage": 10,
                        "growthMode": "enabled"
                    },
                    {
                        "name": "xyz:BAD_FEE_SCALE",
                        "szDecimals": 2,
                        "maxLeverage": 10,
                        "deployerFeeScale": "not-a-number"
                    },
                    {
                        "name": "xyz:UNKNOWN_MARGIN",
                        "szDecimals": 3,
                        "maxLeverage": 10,
                        "growthMode": "enabled",
                        "marginMode": "weirdNewMode"
                    }
                ]
            },
            [
                { "oraclePx": "128.65", "funding": "0.0000195" },
                { "oraclePx": "100.00" },
                { "oraclePx": "100.00", "funding": "0.00001" },
                { "oraclePx": "100.00", "funding": "0.00001" },
                { "oraclePx": "50.00", "funding": "-0.00001" }
            ]
        ]);
        let bytes = serde_json::to_vec(&payload).unwrap();
        let (rows, stats) =
            parse_hip3_meta_and_ctxs("xyz", &bytes, &default_symbol_aliases()).unwrap();

        assert_eq!(rows.len(), 2, "only valid NVDA and fail-closed UNKNOWN_MARGIN should pass");
        assert_eq!(stats.rows_parsed, 2);
        assert_eq!(stats.skipped_missing_or_invalid_funding, 1);
        assert_eq!(stats.skipped_missing_or_invalid_meta, 1);
        assert_eq!(stats.skipped_invalid_fee_scale, 1);
        assert_eq!(stats.unknown_margin_mode_fail_closed, 1);
        assert_eq!(rows[0].coin, "xyz:NVDA");
        assert_eq!(rows[0].sz_decimals, 2);
        assert!(!rows[0].only_isolated);
        assert_eq!(rows[1].coin, "xyz:UNKNOWN_MARGIN");
        assert!(rows[1].only_isolated, "unknown marginMode must fail closed to only_isolated=true");

        // Mismatched universe/ctxs array lengths must return an explicit Decode error
        let mismatched = serde_json::json!([
            { "universe": [{ "name": "xyz:NVDA", "szDecimals": 2, "maxLeverage": 10 }] },
            []
        ]);
        let err = parse_hip3_meta_and_ctxs(
            "xyz",
            &serde_json::to_vec(&mismatched).unwrap(),
            &default_symbol_aliases(),
        )
        .unwrap_err();
        assert!(matches!(err, Hip3CollectorError::Decode { .. }));
    }
}
