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
    HyperliquidOrderAction, MulticallReadSpec, StateUpdate, TxOutcome, USD_E8_SCALE, UsdE8, Wei,
};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tracing::warn;

/// Scale for parts-per-million fee & basis math (`10_000 ppm = 100 bps = 1.00%`, `90 ppm = 0.90 bps`).
pub const PPM_SCALE: i128 = 1_000_000;

/// Basis points denominator (`10_000 = 100.00%`).
const BPS_SCALE: i128 = 10_000;

/// Hard safety upper bound on isolated leverage (`2.5x` = `25_000 bps`).
pub const HARD_MAX_ISOLATED_LEVERAGE_BPS: u32 = 25_000;

/// Bounded maximum tracked coins to prevent unbounded memory growth under malformed traffic.
const MAX_TRACKED_COINS: usize = 512;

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
    /// Growth-mode taker fee at `1.0x` deployer scale in ppm (`90 = 0.90 bps`).
    #[serde(default = "default_growth_taker_fee_ppm")]
    pub growth_taker_fee_ppm: u32,
    /// Growth-mode maker fee at `1.0x` deployer scale in ppm (`30 = 0.30 bps`).
    #[serde(default = "default_growth_maker_fee_ppm")]
    pub growth_maker_fee_ppm: u32,
    /// Minimum net basis edge above both taker fees in ppm (`150 = 1.50 bps`) for taker-taker entry.
    #[serde(default = "default_min_taker_edge_ppm")]
    pub min_taker_edge_ppm: i64,
    /// Minimum net edge above maker + taker fees in ppm (`200 = 2.00 bps`) for maker-taker entry.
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
    90
}

const fn default_growth_maker_fee_ppm() -> u32 {
    30
}

const fn default_min_taker_edge_ppm() -> i64 {
    150
}

const fn default_min_maker_edge_ppm() -> i64 {
    200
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

const fn default_basis_blowout_sync_window_ns() -> u64 {
    250_000_000 // 250ms
}

const fn default_intent_ttl_ns() -> u64 {
    60_000_000_000 // 60s
}

const fn default_entry_cooldown_ns() -> u64 {
    30_000_000_000 // 30s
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
            basis_blowout_sync_window_ns: default_basis_blowout_sync_window_ns(),
            intent_ttl_ns: default_intent_ttl_ns(),
            entry_cooldown_ns: default_entry_cooldown_ns(),
            exit_funding_carry_ppm: default_exit_funding_carry_ppm(),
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
        Ok(())
    }

    /// Integer isolated leverage value (`<= 2`) safe to send via Hyperliquid `updateLeverage`.
    pub const fn startup_isolated_leverage_u32(&self) -> u32 {
        let lev = self.effective_leverage_bps / 10_000;
        if lev == 0 { 1 } else { lev }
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
}

/// Optional clearinghouse isolated-margin update via `StateUpdate::CustomJson` (`kind = "hip3_margin_state"`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Hip3MarginStateUpdate {
    pub dex: String,
    pub coin: String,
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
    pub margin_topups_emitted: u64,
    pub basis_blowout_flattens: u64,
    pub delist_halt_flattens: u64,
    pub reserve_exhausted_flattens: u64,
    pub normal_exits: u64,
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

#[derive(Debug, Clone)]
struct OpenPairPosition {
    pair_key: String,
    canonical_symbol: String,
    long_leg: IsolatedLegPosition,
    short_leg: IsolatedLegPosition,
    opened_mono_ns: u64,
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
    long_px_e8: i64,
    short_px_e8: i64,
    long_post_only: bool,
    short_post_only: bool,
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
    /// Currently open isolated cross-DEX pairs keyed by canonical pair key (`"SYM:dex_a|dex_b"`).
    open_positions: BTreeMap<String, OpenPairPosition>,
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
            last_pair_action_mono_ns: BTreeMap::new(),
            allocated_margin_usd_e8: 0,
            idle_usdc_reserve_e8: idle_reserve,
            deployable_margin_cap_e8: deployable_cap,
            stats: Hip3StrategyStats::default(),
            chains: [ChainId::HyperEvm],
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

    pub fn idle_usdc_reserve_e8(&self) -> UsdE8 {
        UsdE8(self.idle_usdc_reserve_e8)
    }

    pub fn allocated_margin_usd_e8(&self) -> UsdE8 {
        UsdE8(self.allocated_margin_usd_e8)
    }

    /// Generates startup `UpdateLeverage` (`is_cross: false`, `leverage <= 2`) setup actions
    /// for all traded HIP-3 coins before live execution starts.
    pub fn startup_leverage_actions(&self, coins: &[(String, String)]) -> Vec<HyperliquidActionKind> {
        let lev = self.cfg.startup_isolated_leverage_u32();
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
            // Also reflect top-up on any tracked matching leg.
            for pos in self.open_positions.values_mut() {
                if pos.long_leg.coin == upd.coin && pos.long_leg.dex == upd.dex {
                    pos.long_leg.isolated_margin_usd_e8 = pos
                        .long_leg
                        .isolated_margin_usd_e8
                        .saturating_add(needed_topup);
                } else if pos.short_leg.coin == upd.coin && pos.short_leg.dex == upd.dex {
                    pos.short_leg.isolated_margin_usd_e8 = pos
                        .short_leg
                        .isolated_margin_usd_e8
                        .saturating_add(needed_topup);
                }
            }
            self.stats.margin_topups_emitted += 1;
            out.push(self.build_margin_topup_intent(
                &upd.dex,
                &upd.coin,
                UsdE8(needed_topup),
                now_mono_ns,
            ));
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

        // Stage 1: ALWAYS run Isolated-Margin Liquidation Shield for any open position on this symbol FIRST.
        self.check_liquidation_shield_for_symbol(&canonical_sym, now_mono_ns, out);

        // Stage 2: Evaluate cross-DEX entry opportunities against peer DEX quotes on this symbol.
        self.evaluate_symbol_pairs(&canonical_sym, &dex, snap.coin, now_mono_ns, out);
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
            .filter(|(_, p)| p.canonical_symbol == canonical_sym)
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
                    let mut emitted_topups: Vec<(String, String, UsdE8)> = Vec::new();
                    if let Some(pos_mut) = self.open_positions.get_mut(&pair_key) {
                        if let Some(amt) = long_topup_e8 {
                            pos_mut.long_leg.isolated_margin_usd_e8 = pos_mut
                                .long_leg
                                .isolated_margin_usd_e8
                                .saturating_add(amt);
                            emitted_topups.push((
                                pos_mut.long_leg.dex.clone(),
                                pos_mut.long_leg.coin.clone(),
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
                                UsdE8(amt),
                            ));
                        }
                    }
                    for (dex, coin, delta) in emitted_topups {
                        self.stats.margin_topups_emitted += 1;
                        out.push(self.build_margin_topup_intent(&dex, &coin, delta, now_mono_ns));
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

            // Check quote timestamp alignment.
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

            // Determine executable quantity and isolated margin allocation.
            let (long_q, short_q) = if cand.long_is_a {
                (leg_a, leg_b)
            } else {
                (leg_b, leg_a)
            };

            let Some((qty_e8, long_notional_e8, short_notional_e8, long_margin_e8, short_margin_e8)) =
                self.size_pair_trade(
                    cand.long_px_e8,
                    cand.short_px_e8,
                    cand.max_qty_e8,
                    long_q.only_isolated,
                    short_q.only_isolated,
                )
            else {
                self.stats.rejected_capital_or_size += 1;
                continue;
            };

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
            let total_fee_e8 = long_fee_e8.saturating_add(short_fee_e8);
            if total_gross_e8 <= total_fee_e8 {
                self.stats.rejected_insufficient_edge += 1;
                continue;
            }

            // Attribute gross edge proportionally across the two paired legs (integer floor).
            let leg_long_gross_e8 = total_gross_e8 / 2;
            let leg_short_gross_e8 = total_gross_e8 - leg_long_gross_e8;
            let max_valid_mono_ns = now_mono_ns.saturating_add(self.cfg.intent_ttl_ns);

            out.push(DefiIntent::HyperliquidAction(HyperliquidOrderAction {
                intent_id: 0,
                strategy_id: self.id().to_string(),
                action: HyperliquidActionKind::PlaceOrder {
                    dex: long_q.dex.clone(),
                    coin: long_q.coin.clone(),
                    is_buy: true,
                    price_e8: cand.long_px_e8,
                    size_e8: qty_e8,
                    post_only: cand.long_post_only,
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
                intent_id: 0,
                strategy_id: self.id().to_string(),
                action: HyperliquidActionKind::PlaceOrder {
                    dex: short_q.dex.clone(),
                    coin: short_q.coin.clone(),
                    is_buy: false,
                    price_e8: cand.short_px_e8,
                    size_e8: qty_e8,
                    post_only: cand.short_post_only,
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

            // Track open isolated paired position and reserve allocated margin.
            let total_margin = long_margin_e8.saturating_add(short_margin_e8);
            self.allocated_margin_usd_e8 = self.allocated_margin_usd_e8.saturating_add(total_margin);
            self.last_pair_action_mono_ns
                .insert(pair_key.clone(), now_mono_ns);
            self.open_positions.insert(
                pair_key.clone(),
                OpenPairPosition {
                    pair_key,
                    canonical_symbol: canonical_sym.to_string(),
                    long_leg: IsolatedLegPosition {
                        dex: long_q.dex.clone(),
                        coin: long_q.coin.clone(),
                        is_long: true,
                        entry_px_e8: cand.long_px_e8,
                        qty_e8,
                        isolated_margin_usd_e8: long_margin_e8,
                    },
                    short_leg: IsolatedLegPosition {
                        dex: short_q.dex.clone(),
                        coin: short_q.coin.clone(),
                        is_long: false,
                        entry_px_e8: cand.short_px_e8,
                        qty_e8,
                        isolated_margin_usd_e8: short_margin_e8,
                    },
                    opened_mono_ns: now_mono_ns,
                },
            );

            match cand.mode {
                EntryMode::TakerTaker => self.stats.taker_entries += 1,
                EntryMode::MakerTakerLongMaker | EntryMode::MakerTakerShortMaker => {
                    self.stats.maker_taker_entries += 1;
                }
            }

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

            // Mode 1: Executable taker-taker cross (IOC buy at long_q.ask, IOC sell at short_q.bid).
            let exec_cross_ppm = floor_div_i128(
                ((short_q.bid_e8 as i128) - (long_q.ask_e8 as i128)).saturating_mul(PPM_SCALE),
                long_q.ask_e8 as i128,
            ) as i64;
            let taker_hurdle = (long_taker as i64) + (short_taker as i64) + self.cfg.min_taker_edge_ppm;
            if exec_cross_ppm >= taker_hurdle {
                let cand = EvaluatedCandidate {
                    long_is_a,
                    mode: EntryMode::TakerTaker,
                    entry_edge_ppm: exec_cross_ppm,
                    funding_24h_ppm,
                    long_fee_ppm: long_taker,
                    short_fee_ppm: short_taker,
                    long_px_e8: long_q.ask_e8,
                    short_px_e8: short_q.bid_e8,
                    long_post_only: false,
                    short_post_only: false,
                    max_qty_e8: long_q.ask_sz_e8.min(short_q.bid_sz_e8),
                };
                if best.is_none_or(|b| candidate_score(&cand) > candidate_score(&b)) {
                    best = Some(cand);
                }
                continue;
            }

            // Mode 2: Maker-taker passive making (ALO on thinner wide-spread DEX + IOC hedge on deeper DEX).
            let long_spread = long_q.spread_ppm();
            let short_spread = short_q.spread_ppm();

            // 2a. Passive ALO short on thinner short_q (at short_q.ask) + IOC long hedge on deeper long_q (at long_q.ask)
            if short_q.dex != self.cfg.deep_hedge_dex
                && short_spread >= self.cfg.min_maker_spread_ppm
                && short_spread > long_spread
            {
                let maker_cross_ppm = floor_div_i128(
                    ((short_q.ask_e8 as i128) - (long_q.ask_e8 as i128)).saturating_mul(PPM_SCALE),
                    long_q.ask_e8 as i128,
                ) as i64;
                let hurdle =
                    (long_taker as i64) + (short_maker as i64) + self.cfg.min_maker_edge_ppm;
                if maker_cross_ppm >= hurdle {
                    let cand = EvaluatedCandidate {
                        long_is_a,
                        mode: EntryMode::MakerTakerShortMaker,
                        entry_edge_ppm: maker_cross_ppm,
                        funding_24h_ppm,
                        long_fee_ppm: long_taker,
                        short_fee_ppm: short_maker,
                        long_px_e8: long_q.ask_e8,
                        short_px_e8: short_q.ask_e8,
                        long_post_only: false,
                        short_post_only: true,
                        max_qty_e8: long_q.ask_sz_e8.min(short_q.ask_sz_e8),
                    };
                    if best.is_none_or(|b| candidate_score(&cand) > candidate_score(&b)) {
                        best = Some(cand);
                    }
                }
            }

            // 2b. Passive ALO long on thinner long_q (at long_q.bid) + IOC short hedge on deeper short_q (at short_q.bid)
            if long_q.dex != self.cfg.deep_hedge_dex
                && long_spread >= self.cfg.min_maker_spread_ppm
                && long_spread > short_spread
            {
                let maker_cross_ppm = floor_div_i128(
                    ((short_q.bid_e8 as i128) - (long_q.bid_e8 as i128)).saturating_mul(PPM_SCALE),
                    long_q.bid_e8 as i128,
                ) as i64;
                let hurdle =
                    (long_maker as i64) + (short_taker as i64) + self.cfg.min_maker_edge_ppm;
                if maker_cross_ppm >= hurdle {
                    let cand = EvaluatedCandidate {
                        long_is_a,
                        mode: EntryMode::MakerTakerLongMaker,
                        entry_edge_ppm: maker_cross_ppm,
                        funding_24h_ppm,
                        long_fee_ppm: long_maker,
                        short_fee_ppm: short_taker,
                        long_px_e8: long_q.bid_e8,
                        short_px_e8: short_q.bid_e8,
                        long_post_only: true,
                        short_post_only: false,
                        max_qty_e8: long_q.bid_sz_e8.min(short_q.bid_sz_e8),
                    };
                    if best.is_none_or(|b| candidate_score(&cand) > candidate_score(&b)) {
                        best = Some(cand);
                    }
                }
            }
        }

        if best.is_none() {
            if saw_negative_funding {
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
        let qty_e8 = qty_from_notional.min(qty_from_tob);
        if qty_e8 <= 0 || qty_e8 > i64::MAX as i128 {
            return None;
        }
        let qty_i64 = qty_e8 as i64;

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
            .filter(|(_, p)| p.long_leg.coin == coin || p.short_leg.coin == coin)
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
        let Some(pos) = self.open_positions.remove(pair_key) else {
            return;
        };

        let bucket = self.quotes_by_symbol.get(&pos.canonical_symbol);
        let long_close_px = bucket
            .and_then(|b| {
                b.iter()
                    .find(|q| q.dex == pos.long_leg.dex && q.coin == pos.long_leg.coin)
            })
            .map(|q| q.bid_e8)
            .unwrap_or(pos.long_leg.entry_px_e8);
        let short_close_px = bucket
            .and_then(|b| {
                b.iter()
                    .find(|q| q.dex == pos.short_leg.dex && q.coin == pos.short_leg.coin)
            })
            .map(|q| q.ask_e8)
            .unwrap_or(pos.short_leg.entry_px_e8);

        let long_notional = ceil_div_i128(
            (long_close_px as i128).saturating_mul(pos.long_leg.qty_e8 as i128),
            SCALE as i128,
        );
        let short_notional = ceil_div_i128(
            (short_close_px as i128).saturating_mul(pos.short_leg.qty_e8 as i128),
            SCALE as i128,
        );
        let long_fee = ceil_div_i128(
            long_notional.saturating_mul(self.cfg.growth_taker_fee_ppm as i128),
            PPM_SCALE,
        );
        let short_fee = ceil_div_i128(
            short_notional.saturating_mul(self.cfg.growth_taker_fee_ppm as i128),
            PPM_SCALE,
        );
        let max_valid_mono_ns = now_mono_ns.saturating_add(self.cfg.intent_ttl_ns);

        // Close long leg -> reduce_only SELL IOC
        out.push(DefiIntent::HyperliquidAction(HyperliquidOrderAction {
            intent_id: 0,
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

        // Close short leg -> reduce_only BUY IOC
        out.push(DefiIntent::HyperliquidAction(HyperliquidOrderAction {
            intent_id: 0,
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

        // Release initial margin back from allocated pool (conservative: do not re-inflate idle reserve).
        let released = pos
            .long_leg
            .isolated_margin_usd_e8
            .saturating_add(pos.short_leg.isolated_margin_usd_e8);
        self.allocated_margin_usd_e8 = self.allocated_margin_usd_e8.saturating_sub(released).max(0);
        self.last_pair_action_mono_ns
            .insert(pos.pair_key, now_mono_ns);

        match reason {
            FlattenReason::BasisBlowout => self.stats.basis_blowout_flattens += 1,
            FlattenReason::DelistOrHalt => self.stats.delist_halt_flattens += 1,
            FlattenReason::ReserveExhausted => self.stats.reserve_exhausted_flattens += 1,
            FlattenReason::NormalExit => self.stats.normal_exits += 1,
        }
    }

    fn build_margin_topup_intent(
        &self,
        dex: &str,
        coin: &str,
        delta_usd_e8: UsdE8,
        now_mono_ns: u64,
    ) -> DefiIntent {
        DefiIntent::HyperliquidAction(HyperliquidOrderAction {
            intent_id: 0,
            strategy_id: self.id().to_string(),
            action: HyperliquidActionKind::UpdateIsolatedMargin {
                dex: dex.to_string(),
                coin: coin.to_string(),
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
}

#[derive(Debug, Clone, Copy)]
enum FlattenReason {
    BasisBlowout,
    DelistOrHalt,
    ReserveExhausted,
    NormalExit,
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
            _ => {}
        }
    }

    fn on_tx_outcome(&mut self, _outcome: &TxOutcome) {}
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
    let net_entry = c.entry_edge_ppm - (c.long_fee_ppm as i64) - (c.short_fee_ppm as i64);
    net_entry.saturating_add(c.funding_24h_ppm)
}

// ---------------------------------------------------------------------------
// Read-Only Live Snapshot Collector (`https://api.hyperliquid.xyz/info`)
// ---------------------------------------------------------------------------

#[derive(Debug, Error)]
pub enum Hip3CollectorError {
    #[error("HTTP client build error: {0}")]
    HttpBuild(String),
    #[error("HTTP request to {endpoint} failed: {source}")]
    Http {
        endpoint: String,
        #[source]
        source: reqwest::Error,
    },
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

#[derive(Debug, Clone)]
struct LiveAssetRow {
    dex: String,
    coin: String,
    canonical_sym: String,
    oracle_e8: i64,
    funding_hourly_e8: i64,
    growth_mode: bool,
    only_isolated: bool,
    deployer_fee_scale_bps: Option<u32>,
    is_delisted: bool,
    max_leverage: Option<u32>,
}

/// Fetches a fresh read-only cross-DEX snapshot across `xyz`, `io`, `para` directly from
/// `https://api.hyperliquid.xyz/info` (`metaAndAssetCtxs` + `l2Book`), returning normalized
/// [`DefiEvent`]s suitable for live shadow execution or fixture capture.
pub async fn fetch_live_hip3_events(
    cfg: &Hip3CollectorConfig,
) -> Result<Vec<DefiEvent>, Hip3CollectorError> {
    let timeout = Duration::from_millis(cfg.timeout_ms.max(1_000));
    let client = reqwest::Client::builder()
        .connect_timeout(timeout)
        .timeout(timeout)
        .user_agent("rust-crypto-mm-hip3/0.2")
        .build()
        .map_err(|e| Hip3CollectorError::HttpBuild(e.to_string()))?;
    let clock = MonotonicClock::new();
    fetch_live_hip3_events_with_client(&client, &clock, cfg).await
}

/// Reusable-client variant of [`fetch_live_hip3_events`] for long-running live shadow loops.
pub async fn fetch_live_hip3_events_with_client(
    client: &reqwest::Client,
    clock: &MonotonicClock,
    cfg: &Hip3CollectorConfig,
) -> Result<Vec<DefiEvent>, Hip3CollectorError> {
    let dex_limit = cfg.max_concurrent_books.clamp(1, 8);

    // 1. Fetch `metaAndAssetCtxs` concurrently across configured HIP-3 DEXs.
    let meta_results: Vec<Result<Vec<LiveAssetRow>, Hip3CollectorError>> =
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
                            source,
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
                        source,
                    })?;
                    let (meta, ctxs): (HlMetaResponse, Vec<HlAssetCtx>) =
                        serde_json::from_slice(&raw).map_err(|e| Hip3CollectorError::Decode {
                            payload_kind: format!("metaAndAssetCtxs:{dex}"),
                            reason: e.to_string(),
                        })?;

                    let mut rows = Vec::with_capacity(meta.universe.len());
                    for (asset, ctx) in meta.universe.into_iter().zip(ctxs) {
                        let Some(oracle_raw) = ctx.oracle_px.as_deref() else {
                            continue;
                        };
                        let Some(oracle_e8) = parse_fixed_e8(oracle_raw.as_bytes()) else {
                            continue;
                        };
                        if oracle_e8 <= 0 {
                            continue;
                        }
                        let funding_hourly_e8 = ctx
                            .funding
                            .as_deref()
                            .and_then(|s| parse_fixed_e8(s.as_bytes()))
                            .unwrap_or(0);

                        let base = asset
                            .name
                            .split_once(':')
                            .map(|(_, s)| s)
                            .unwrap_or(&asset.name)
                            .trim()
                            .to_ascii_uppercase();
                        let canonical_sym = aliases.get(&base).cloned().unwrap_or(base);

                        let growth_mode = asset
                            .growth_mode
                            .as_deref()
                            .is_some_and(|g| g.eq_ignore_ascii_case("enabled"));
                        let only_isolated = asset.only_isolated.unwrap_or(false)
                            || asset.margin_mode.as_deref().is_some_and(|m| {
                                m.eq_ignore_ascii_case("noCross")
                                    || m.eq_ignore_ascii_case("strictIsolated")
                            });
                        let deployer_fee_scale_bps = asset.deployer_fee_scale.as_deref().and_then(
                            |s| {
                                let scaled_e8 = parse_fixed_e8(s.as_bytes())?;
                                if scaled_e8 < 0 {
                                    return None;
                                }
                                // 1.0 (= 100_000_000 in e8) => 10_000 bps.
                                u32::try_from((scaled_e8 as i128 * BPS_SCALE) / USD_E8_SCALE).ok()
                            },
                        );

                        rows.push(LiveAssetRow {
                            dex: dex.to_ascii_lowercase(),
                            coin: asset.name,
                            canonical_sym,
                            oracle_e8,
                            funding_hourly_e8,
                            growth_mode,
                            only_isolated,
                            deployer_fee_scale_bps,
                            is_delisted: asset.is_delisted.unwrap_or(false),
                            max_leverage: asset.max_leverage,
                        });
                    }
                    Ok(rows)
                }
            })
            .buffer_unordered(dex_limit)
            .collect()
            .await;

    let mut by_symbol: BTreeMap<String, Vec<LiveAssetRow>> = BTreeMap::new();
    for res in meta_results {
        for row in res? {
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
                            source,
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
                        source,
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
        if let Some(item) = res? {
            collected.push(item);
        }
    }
    collected.sort_by_key(|item| item.wire_mono_ns);

    let mut events = Vec::with_capacity(collected.len() + 1);
    if !collected.is_empty() {
        let first_mono = collected[0].wire_mono_ns;
        let first_wall = clock.mono_to_wall_ns(first_mono);
        let first_ts_s = (first_wall.max(0) / 1_000_000_000) as u64;

        // Emit metadata StateBatch first so `deployerFeeScale` & `isDelisted` are populated fail-closed.
        let mut meta_updates = Vec::with_capacity(collected.len());
        for snap in &collected {
            let upd = Hip3DexMetaUpdate {
                dex: snap.row.dex.clone(),
                coin: Some(snap.row.coin.clone()),
                deployer_fee_scale_bps: snap.row.deployer_fee_scale_bps,
                is_delisted: Some(snap.row.is_delisted),
                near_earnings_halt: Some(false),
                max_leverage: snap.row.max_leverage,
            };
            if let Ok(data_json) = serde_json::to_string(&upd) {
                meta_updates.push(StateUpdate::CustomJson {
                    kind: KIND_HIP3_DEX_META.to_string(),
                    data_json,
                });
            }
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

    Ok(events)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_validation_enforces_hard_leverage_reserve_and_oracle_caps() {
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
}
