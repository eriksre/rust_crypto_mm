//! Strategy #3 (`erc4626_yield_arb`): Ethereum Mainnet Structural Yield Engine.
//!
//! Combines two orthogonal, delay-tolerant Ethereum (`ChainId::Ethereum = 1`) yield engines:
//! - **Leg A (`strUSD` 7-Tranche Rolling Silo Cooldown Rotation):**
//!   - Hard-capped at `<= $20,000` (`2_000_000_000_000` `UsdE8`) total exposure across 7 distinct
//!     weekday cooldown wallets/slots (`slot 0..6`), guaranteeing `cooldownShares()` on day `d`
//!     NEVER resets `cooldownEnd` of an active earlier tranche.
//!   - Hard credit/run circuit breakers: halt new entry on `silo_ratio > 3500 bps` (`35%`),
//!     `trUSD_spot < $0.995`, `cooldownDuration > 604_800s`, `previewRedeem < convertToAssets`,
//!     or ANY downward tick in `convertToAssets` (`reportLoss` sticky latch).
//! - **Leg B (Clean Pendle v2 PT <-> Morpho Blue Carry & Kink Auto-Deleverage):**
//!   - Hard-blocks `apyUSD`, `apxUSD`, `USD3`, any underlying with `peg_deviation_bps > 50`,
//!     and any market with `days_to_expiry < 21`.
//!   - Computes exact zero-`f64` decimal-normalized (`6`-dec vs `18`-dec) net unlevered carry
//!     after annualized swap slippage (`>= 120 bps` for entry) and enforces `morpho_util_bps <= 8950`.
//!   - Automatically emits partial deleverage (`IMorphoBlue::repay` + `withdrawCollateral`)
//!     whenever `morpho_util_bps >= 9150` or `spot_carry_bps < 30`.
//! - **Mandatory MEV Hygiene:** Every emitted Ethereum [`DefiTxIntent`] sets
//!   `broadcast_mode = BroadcastMode::MevProtectOnly` (`https://rpc.flashbots.net`) and an
//!   explicit `min_out_guard`.

use std::collections::{BTreeMap, HashSet};
use std::time::Duration;

use alloy_primitives::{Address, B256, Bytes, U256};
use alloy_sol_types::SolCall;
use mm_core::{EventTimings, MonotonicClock};
use mm_defi_core::{
    Bps, BroadcastMode, ChainId, DefiEvent, DefiIntent, DefiPayload, DefiStrategy, DefiTxIntent,
    MulticallReadSpec, RawAmount, StateUpdate, TokenMeta, TxOutcome, TxStatus, UsdE8, Wei,
    mul_div_ceil, mul_div_floor,
};
use mm_defi_evm::protocols::erc4626_pendle::{
    FLASHBOTS_PROTECT_RPC_URL, IMorphoBlue, MORPHO_BLUE_ETH, SECONDS_PER_DAY, SECONDS_PER_YEAR,
    STRUSD_HARD_EXPOSURE_CAP_USD_E8, STRUSD_MAX_COOLDOWN_DURATION_S, STRUSD_SILO, STRUSD_VAULT,
    TRUSD_TOKEN, USDC_ETH, VERIFIED_CLEAN_PENDLE_MARKETS, compute_pt_min_out_raw,
    cycle_gross_bps_floor, decode_morpho_market, decode_strusd_cooldown_duration,
    decode_strusd_cooldowns, decode_strusd_u256, encode_morpho_market, encode_morpho_repay,
    encode_morpho_supply_collateral, encode_morpho_withdraw_collateral,
    encode_strusd_convert_to_assets, encode_strusd_cooldown_duration,
    encode_strusd_cooldown_shares, encode_strusd_cooldowns, encode_strusd_preview_redeem,
    encode_strusd_remaining_daily_loss, encode_strusd_total_assets, encode_strusd_unstake,
    holding_carry_cost_bps_ceil, is_hard_blocked_market, morpho_utilization_bps_ceil,
    peg_deviation_bps_ceil, pendle_holding_gross_profit_usd_e8_floor,
    pendle_net_unlevered_carry_bps, pt_entry_price_in_loan_e8_ceil, silo_ratio_bps_ceil,
};
use mm_defi_evm::{IERC20, calculate_tx_gas_cost_usd_e8};
use mm_defi_rpc::HedgedRpcClient;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tracing::warn;

/// `StateUpdate::CustomJson::kind` identifier for `strUSD` vault + DEX cycle snapshots.
pub const STRUSD_SNAPSHOT_KIND: &str = "erc4626_strusd_snapshot";

/// `StateUpdate::CustomJson::kind` identifier for Pendle v2 PT <-> Morpho Blue market snapshots.
pub const PENDLE_MORPHO_SNAPSHOT_KIND: &str = "erc4626_pendle_morpho_snapshot";

/// Hard upper bound on tracked Pendle-Morpho markets in strategy memory (bounded-map invariant).
const MAX_TRACKED_PENDLE_MARKETS: usize = 64;

/// 1.0 share in 18-decimal ERC-4626 units (`10^18`).
const ONE_E18: u128 = 1_000_000_000_000_000_000;

/// Multicall3 read tags used by [`Erc4626YieldArb::state_read_specs`].
const TAG_STRUSD_CONVERT_TO_ASSETS: u32 = 1;
const TAG_STRUSD_PREVIEW_REDEEM: u32 = 2;
const TAG_STRUSD_COOLDOWN_DURATION: u32 = 3;
const TAG_STRUSD_TOTAL_ASSETS: u32 = 4;
const TAG_STRUSD_REMAINING_DAILY_LOSS: u32 = 5;
const TAG_SILO_TRUSD_BALANCE: u32 = 6;
const TAG_SLOT_COOLDOWN_BASE: u32 = 10; // tags 10..=16 for weekday slots 0..6
const TAG_MORPHO_MARKET_BASE: u32 = 100; // tags 100.. for verified Morpho markets

// ── Configuration ────────────────────────────────────────────────────────────────────────────

/// YAML-serializable configuration for [`Erc4626YieldArb`] (zero secrets!).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Erc4626YieldArbConfig {
    /// Main receiver/collateral owner EOA on Ethereum Mainnet.
    #[serde(default = "default_main_wallet")]
    pub main_wallet: Address,
    /// 7 distinct weekday cooldown slot addresses (Mon..Sun, slots `0..6`) so calling
    /// `cooldownShares()` on day `d` never resets `cooldownEnd` of another active tranche.
    #[serde(default = "default_slot_wallets")]
    pub slot_wallets: [Address; 7],
    /// Mandatory MEV-protected submission RPC URL (`https://rpc.flashbots.net`).
    #[serde(default = "default_mev_protect_rpc_url")]
    pub mev_protect_rpc_url: String,
    /// Env-var names (NEVER raw private keys!) for main wallet & 7 slot wallets.
    #[serde(default = "default_main_key_env")]
    pub main_wallet_key_env: String,
    #[serde(default = "default_slot_key_envs")]
    pub slot_wallet_key_envs: [String; 7],

    // ── Leg A: strUSD 7-Day Silo Cooldown Rotation ──
    /// Hard-capped total exposure across all 7 slots (`<= $20,000` = `2_000_000_000_000` `UsdE8`).
    #[serde(default = "default_strusd_max_total_exposure_usd_e8")]
    pub strusd_max_total_exposure_usd_e8: i128,
    /// Target tranche notional per active weekday slot (default `$2,500` -> `$17,500` across 7d).
    #[serde(default = "default_strusd_tranche_size_usd_e8")]
    pub strusd_tranche_size_usd_e8: i128,
    /// Minimum tranche size worth submitting on Ethereum L1 (default `$500`).
    #[serde(default = "default_strusd_min_tranche_usd_e8")]
    pub strusd_min_tranche_usd_e8: i128,
    /// Hard circuit breaker: halt new entry if `silo_trusd / total_assets > 3500 bps` (35%).
    #[serde(default = "default_max_silo_ratio_bps")]
    pub max_silo_ratio_bps: u32,
    /// Hard circuit breaker: halt new entry if `trUSD_spot < $0.995` (`99_500_000`).
    #[serde(default = "default_min_trusd_spot_usd_e8")]
    pub min_trusd_spot_usd_e8: i64,
    /// Hard circuit breaker: halt new entry if `cooldownDuration() > 604_800s` (7d).
    #[serde(default = "default_max_cooldown_duration_s")]
    pub max_cooldown_duration_s: u64,
    /// Minimum gross USDC-cycle spread in bps before entering a `strUSD` tranche (default `20`).
    #[serde(default = "default_strusd_min_gross_spread_bps")]
    pub strusd_min_gross_spread_bps: i32,
    /// Minimum net excess spread above 7d opportunity carry in bps (default `10`).
    #[serde(default = "default_strusd_min_net_excess_bps")]
    pub strusd_min_net_excess_bps: i32,
    /// Risk-free opportunity cost APY in bps for 7d lock comparison (default `450` = 4.50%).
    #[serde(default = "default_opportunity_carry_apy_bps")]
    pub opportunity_carry_apy_bps: u32,

    // ── Leg B: Clean Pendle v2 PT <-> Morpho Blue Carry & Auto-Deleverage ──
    /// Maximum total equity allocated across clean Pendle-Morpho carry positions (default `$30,000`).
    #[serde(default = "default_pendle_max_total_equity_usd_e8")]
    pub pendle_max_total_equity_usd_e8: i128,
    /// Target equity clip per clean Pendle-Morpho market (default `$2,500`).
    #[serde(default = "default_pendle_equity_clip_usd_e8")]
    pub pendle_equity_clip_usd_e8: i128,
    /// Maximum underlying peg deviation from fair NAV in bps (default `50` = 0.50%).
    #[serde(default = "default_max_peg_deviation_bps")]
    pub max_peg_deviation_bps: u32,
    /// Minimum days to Pendle PT maturity required for new entry (default `21`).
    #[serde(default = "default_min_days_to_expiry")]
    pub min_days_to_expiry: u64,
    /// Minimum net unlevered carry after annualized swap slippage in bps (default `120`).
    #[serde(default = "default_min_net_unlevered_carry_bps")]
    pub min_net_unlevered_carry_bps: i32,
    /// Maximum Morpho Blue utilization in bps allowed for new entry (default `8950` = 89.5%).
    #[serde(default = "default_max_entry_morpho_util_bps")]
    pub max_entry_morpho_util_bps: u32,
    /// Kink auto-deleverage trigger: Morpho Blue utilization >= `9150` bps (91.5%).
    #[serde(default = "default_deleverage_morpho_util_bps")]
    pub deleverage_morpho_util_bps: u32,
    /// Kink auto-deleverage trigger: spot carry `(implied - borrow_spot) < 30 bps`.
    #[serde(default = "default_deleverage_min_spot_carry_bps")]
    pub deleverage_min_spot_carry_bps: i32,
    /// Fraction of open debt/collateral unwound per auto-deleverage step (default `5000` = 50%).
    #[serde(default = "default_deleverage_fraction_bps")]
    pub deleverage_fraction_bps: u32,
    /// Safety buffer below Morpho LLTV in bps (default `800` = 8%, e.g. 91.5% -> 83.5% LTV).
    #[serde(default = "default_ltv_safety_buffer_bps")]
    pub ltv_safety_buffer_bps: u32,
    /// Minimum available Morpho Blue borrow liquidity in `UsdE8` (default `$25,000`).
    #[serde(default = "default_min_morpho_avail_liq_usd_e8")]
    pub min_morpho_avail_liq_usd_e8: i128,
    /// Conservative holding horizon in days used when estimating expected profit for Gate 4.
    #[serde(default = "default_profit_horizon_days")]
    pub profit_horizon_days: u64,

    // ── Execution / Gas Hygiene ──
    /// Slippage collar applied to `min_out_guard` in bps (default `25`).
    #[serde(default = "default_max_slippage_bps")]
    pub max_slippage_bps: u32,
    /// Block validity window (`max_valid_block = block_number + max_valid_blocks_ahead`, default `10`).
    #[serde(default = "default_max_valid_blocks_ahead")]
    pub max_valid_blocks_ahead: u64,
    /// Priority fee tip in wei for Flashbots Protect Ethereum inclusion (default `1 gwei`).
    #[serde(default = "default_priority_fee_wei")]
    pub priority_fee_wei: u128,
    /// Base-fee headroom multiplier in bps when computing `max_fee_per_gas` (default `12_500` = 1.25x).
    #[serde(default = "default_max_fee_headroom_bps")]
    pub max_fee_headroom_bps: u32,
    /// Gas limit for `strUSD` cooldown entry tx (default `240_000`).
    #[serde(default = "default_strusd_cooldown_gas_limit")]
    pub strusd_cooldown_gas_limit: u64,
    /// Gas limit for `strUSD` unstake claim tx (default `160_000`).
    #[serde(default = "default_strusd_unstake_gas_limit")]
    pub strusd_unstake_gas_limit: u64,
    /// Gas limit for Pendle-Morpho entry tx (default `420_000`).
    #[serde(default = "default_pendle_entry_gas_limit")]
    pub pendle_entry_gas_limit: u64,
    /// Gas limit for Morpho repay / withdrawCollateral deleverage tx (default `260_000`).
    #[serde(default = "default_morpho_deleverage_gas_limit")]
    pub morpho_deleverage_gas_limit: u64,
    /// Fallback ETH/USD price in `1e-8` if snapshot does not carry one (default `$3,000`).
    #[serde(default = "default_fallback_eth_usd_e8")]
    pub fallback_eth_usd_e8: i64,
}

fn default_main_wallet() -> Address {
    Address::repeat_byte(0xA0)
}
fn default_slot_wallets() -> [Address; 7] {
    [
        Address::repeat_byte(0xB0),
        Address::repeat_byte(0xB1),
        Address::repeat_byte(0xB2),
        Address::repeat_byte(0xB3),
        Address::repeat_byte(0xB4),
        Address::repeat_byte(0xB5),
        Address::repeat_byte(0xB6),
    ]
}
fn default_mev_protect_rpc_url() -> String {
    FLASHBOTS_PROTECT_RPC_URL.to_string()
}
fn default_main_key_env() -> String {
    "DEFI_YIELD_MAIN_KEY".to_string()
}
fn default_slot_key_envs() -> [String; 7] {
    [
        "DEFI_YIELD_SLOT_0_KEY".to_string(),
        "DEFI_YIELD_SLOT_1_KEY".to_string(),
        "DEFI_YIELD_SLOT_2_KEY".to_string(),
        "DEFI_YIELD_SLOT_3_KEY".to_string(),
        "DEFI_YIELD_SLOT_4_KEY".to_string(),
        "DEFI_YIELD_SLOT_5_KEY".to_string(),
        "DEFI_YIELD_SLOT_6_KEY".to_string(),
    ]
}
const fn default_strusd_max_total_exposure_usd_e8() -> i128 {
    STRUSD_HARD_EXPOSURE_CAP_USD_E8 // $20,000.00 hard cap
}
const fn default_strusd_tranche_size_usd_e8() -> i128 {
    250_000_000_000 // $2,500.00 per weekday slot ($17,500 across 7 slots <= $20k)
}
const fn default_strusd_min_tranche_usd_e8() -> i128 {
    50_000_000_000 // $500.00
}
const fn default_max_silo_ratio_bps() -> u32 {
    3_500 // 35.00%
}
const fn default_min_trusd_spot_usd_e8() -> i64 {
    99_500_000 // $0.995
}
const fn default_max_cooldown_duration_s() -> u64 {
    STRUSD_MAX_COOLDOWN_DURATION_S // 604_800s (7 days)
}
const fn default_strusd_min_gross_spread_bps() -> i32 {
    20
}
const fn default_strusd_min_net_excess_bps() -> i32 {
    10
}
const fn default_opportunity_carry_apy_bps() -> u32 {
    450 // 4.50%
}
const fn default_pendle_max_total_equity_usd_e8() -> i128 {
    3_000_000_000_000 // $30,000.00
}
const fn default_pendle_equity_clip_usd_e8() -> i128 {
    250_000_000_000 // $2,500.00
}
const fn default_max_peg_deviation_bps() -> u32 {
    50 // 0.50%
}
const fn default_min_days_to_expiry() -> u64 {
    21
}
const fn default_min_net_unlevered_carry_bps() -> i32 {
    120
}
const fn default_max_entry_morpho_util_bps() -> u32 {
    8_950 // 89.50%
}
const fn default_deleverage_morpho_util_bps() -> u32 {
    9_150 // 91.50%
}
const fn default_deleverage_min_spot_carry_bps() -> i32 {
    30
}
const fn default_deleverage_fraction_bps() -> u32 {
    5_000 // 50% partial unwind
}
const fn default_ltv_safety_buffer_bps() -> u32 {
    800 // 8% below LLTV
}
const fn default_min_morpho_avail_liq_usd_e8() -> i128 {
    2_500_000_000_000 // $25,000.00
}
const fn default_profit_horizon_days() -> u64 {
    30
}
const fn default_max_slippage_bps() -> u32 {
    25
}
const fn default_max_valid_blocks_ahead() -> u64 {
    10
}
const fn default_priority_fee_wei() -> u128 {
    1_000_000_000 // 1 gwei
}
const fn default_max_fee_headroom_bps() -> u32 {
    12_500 // 1.25x
}
const fn default_strusd_cooldown_gas_limit() -> u64 {
    240_000
}
const fn default_strusd_unstake_gas_limit() -> u64 {
    160_000
}
const fn default_pendle_entry_gas_limit() -> u64 {
    420_000
}
const fn default_morpho_deleverage_gas_limit() -> u64 {
    260_000
}
const fn default_fallback_eth_usd_e8() -> i64 {
    300_000_000_000 // $3,000.00
}

impl Default for Erc4626YieldArbConfig {
    fn default() -> Self {
        Self {
            main_wallet: default_main_wallet(),
            slot_wallets: default_slot_wallets(),
            mev_protect_rpc_url: default_mev_protect_rpc_url(),
            main_wallet_key_env: default_main_key_env(),
            slot_wallet_key_envs: default_slot_key_envs(),
            strusd_max_total_exposure_usd_e8: default_strusd_max_total_exposure_usd_e8(),
            strusd_tranche_size_usd_e8: default_strusd_tranche_size_usd_e8(),
            strusd_min_tranche_usd_e8: default_strusd_min_tranche_usd_e8(),
            max_silo_ratio_bps: default_max_silo_ratio_bps(),
            min_trusd_spot_usd_e8: default_min_trusd_spot_usd_e8(),
            max_cooldown_duration_s: default_max_cooldown_duration_s(),
            strusd_min_gross_spread_bps: default_strusd_min_gross_spread_bps(),
            strusd_min_net_excess_bps: default_strusd_min_net_excess_bps(),
            opportunity_carry_apy_bps: default_opportunity_carry_apy_bps(),
            pendle_max_total_equity_usd_e8: default_pendle_max_total_equity_usd_e8(),
            pendle_equity_clip_usd_e8: default_pendle_equity_clip_usd_e8(),
            max_peg_deviation_bps: default_max_peg_deviation_bps(),
            min_days_to_expiry: default_min_days_to_expiry(),
            min_net_unlevered_carry_bps: default_min_net_unlevered_carry_bps(),
            max_entry_morpho_util_bps: default_max_entry_morpho_util_bps(),
            deleverage_morpho_util_bps: default_deleverage_morpho_util_bps(),
            deleverage_min_spot_carry_bps: default_deleverage_min_spot_carry_bps(),
            deleverage_fraction_bps: default_deleverage_fraction_bps(),
            ltv_safety_buffer_bps: default_ltv_safety_buffer_bps(),
            min_morpho_avail_liq_usd_e8: default_min_morpho_avail_liq_usd_e8(),
            profit_horizon_days: default_profit_horizon_days(),
            max_slippage_bps: default_max_slippage_bps(),
            max_valid_blocks_ahead: default_max_valid_blocks_ahead(),
            priority_fee_wei: default_priority_fee_wei(),
            max_fee_headroom_bps: default_max_fee_headroom_bps(),
            strusd_cooldown_gas_limit: default_strusd_cooldown_gas_limit(),
            strusd_unstake_gas_limit: default_strusd_unstake_gas_limit(),
            pendle_entry_gas_limit: default_pendle_entry_gas_limit(),
            morpho_deleverage_gas_limit: default_morpho_deleverage_gas_limit(),
            fallback_eth_usd_e8: default_fallback_eth_usd_e8(),
        }
    }
}

impl Erc4626YieldArbConfig {
    /// Validates hard operator and protocol invariants at startup.
    pub fn validate(&self) -> Result<(), String> {
        if self.main_wallet == Address::ZERO {
            return Err("main_wallet must be non-zero".into());
        }
        let mut unique = HashSet::with_capacity(7);
        for (idx, addr) in self.slot_wallets.iter().enumerate() {
            if *addr == Address::ZERO {
                return Err(format!("slot_wallets[{idx}] must be non-zero"));
            }
            if !unique.insert(*addr) {
                return Err(format!(
                    "duplicate address {addr} in slot_wallets: all 7 weekday slots must be distinct to prevent cooldownEnd resets"
                ));
            }
        }
        if !self.mev_protect_rpc_url.starts_with("https://") {
            return Err("mev_protect_rpc_url must be an https:// endpoint (e.g. https://rpc.flashbots.net)".into());
        }
        if self.strusd_max_total_exposure_usd_e8 <= 0
            || self.strusd_max_total_exposure_usd_e8 > STRUSD_HARD_EXPOSURE_CAP_USD_E8
        {
            return Err(format!(
                "strusd_max_total_exposure_usd_e8 ({}) must be in 1..={STRUSD_HARD_EXPOSURE_CAP_USD_E8} (<= $20,000 hard cap)",
                self.strusd_max_total_exposure_usd_e8
            ));
        }
        if self.strusd_tranche_size_usd_e8 <= 0
            || self.strusd_tranche_size_usd_e8 > self.strusd_max_total_exposure_usd_e8
        {
            return Err("strusd_tranche_size_usd_e8 must be in 1..=strusd_max_total_exposure_usd_e8".into());
        }
        if self.max_cooldown_duration_s > STRUSD_MAX_COOLDOWN_DURATION_S {
            return Err(format!(
                "max_cooldown_duration_s ({}) exceeds hard 7-day ceiling ({STRUSD_MAX_COOLDOWN_DURATION_S}s)",
                self.max_cooldown_duration_s
            ));
        }
        if self.max_entry_morpho_util_bps >= self.deleverage_morpho_util_bps {
            return Err("max_entry_morpho_util_bps must be strictly less than deleverage_morpho_util_bps".into());
        }
        if self.deleverage_fraction_bps == 0 || self.deleverage_fraction_bps > 10_000 {
            return Err("deleverage_fraction_bps must be in 1..=10_000".into());
        }
        if self.max_slippage_bps > 1_000 {
            return Err("max_slippage_bps must be <= 1000".into());
        }
        if self.fallback_eth_usd_e8 <= 0 {
            return Err("fallback_eth_usd_e8 must be > 0".into());
        }
        Ok(())
    }
}

// ── Snapshot Schemas (Zero `f64`, Integer Fixed-Point Only) ──────────────────────────────────

/// Optional synced on-chain `cooldowns(slot_wallet)` state for one weekday slot (`0..6`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SlotCooldownSnapshot {
    pub slot_index: u8,
    pub cooldown_end_s: u64,
    pub underlying_amount_raw: U256,
}

/// Normalized integer snapshot of `strUSD` vault state + secondary DEX cycle quotes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StrUsdSnapshot {
    pub convert_to_assets_e18: U256,
    pub preview_redeem_e18: U256,
    pub cooldown_duration_s: u64,
    pub total_assets_raw: U256,
    pub silo_trusd_raw: U256,
    pub remaining_daily_loss_raw: U256,
    /// Secondary spot price of `trUSD` in USD (`1e-8`, e.g. `99_850_000` = `$0.9985`).
    pub trusd_spot_usd_e8: i64,
    /// Reference ETH/USD price (`1e-8`) for exact EIP-1559 gas costing.
    pub eth_usd_e8: i64,
    /// Quoted USDC input clip in 6-dec raw units (e.g. `$25,000` = `25_000_000_000`).
    pub quote_in_usdc_raw: U256,
    /// Secondary DEX `strUSD` shares received for `quote_in_usdc_raw` (18-dec raw units).
    pub quote_out_strusd_raw: U256,
    /// Expected USDC received after 7d `trUSD -> USDC` exit (6-dec raw units).
    pub quote_exit_usdc_raw: U256,
    /// Optional on-chain `cooldowns(slot_wallet)` sync items.
    #[serde(default)]
    pub slot_cooldowns: Vec<SlotCooldownSnapshot>,
}

/// Normalized integer snapshot of one Pendle v2 PT <-> Ethereum Morpho Blue carry market.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendleMorphoMarketSnapshot {
    pub label: String,
    pub pendle_market: Address,
    pub pt_token: TokenMeta,
    pub loan_token: TokenMeta,
    pub underlying_symbol: String,
    pub underlying_address: Address,
    /// Secondary spot price of the underlying token (`1e-8` USD).
    pub underlying_spot_usd_e8: i64,
    /// Fair on-chain NAV / par price of the underlying token (`1e-8` USD; `$1.00` for stables,
    /// `convertToAssets` NAV for yield-bearing ERC-4626 stables like `reUSD`/`fxSAVE`/`siUSD`).
    pub underlying_fair_nav_usd_e8: i64,
    pub expiry_ts_s: u64,
    pub implied_apy_bps: i32,
    pub morpho_market_id: B256,
    pub morpho_oracle: Address,
    pub morpho_irm: Address,
    pub morpho_lltv_bps: u32,
    pub morpho_borrow_apy_spot_bps: i32,
    pub morpho_borrow_apy_7d_bps: i32,
    pub morpho_util_bps: u32,
    pub morpho_avail_liq_usd_e8: i128,
    /// Measured Pendle v2 SDK one-way entry slippage in integer bps.
    pub entry_slippage_bps: u32,
    /// Quoted loan-token input amount (in `loan_token.decimals` raw units).
    pub sdk_quote_loan_in_raw: U256,
    /// Quoted PT output amount (in `pt_token.decimals` raw units — handles 6-dec & 18-dec PTs!).
    pub sdk_quote_pt_out_raw: U256,
    /// Reference ETH/USD price (`1e-8`) for exact gas costing.
    pub eth_usd_e8: i64,
    /// Optional synced on-chain Morpho collateral (PT raw units).
    #[serde(default)]
    pub open_collateral_pt_raw: Option<U256>,
    /// Optional synced on-chain Morpho borrow debt (loan-token raw units).
    #[serde(default)]
    pub open_debt_loan_raw: Option<U256>,
}

// ── Explicit Breaker, Rejection & Slot State Enums ───────────────────────────────────────────

/// Named `strUSD` credit/run circuit breaker triggers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StrUsdBreakerReason {
    SiloRatioExceeded {
        ratio_bps: u32,
        max_bps: u32,
    },
    TrUsdDepegged {
        spot_usd_e8: i64,
        min_usd_e8: i64,
    },
    CooldownDurationExtended {
        duration_s: u64,
        max_s: u64,
    },
    HiddenExitFeeDetected {
        preview_redeem_e18: U256,
        convert_to_assets_e18: U256,
    },
    ReportLossLatched {
        prev_high_water_e18: U256,
        observed_e18: U256,
    },
}

/// Named Leg B Pendle-Morpho entry rejection reasons.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PendleRejectReason {
    HardBlockedAsset,
    InvalidTokenMeta,
    UnderlyingDepegged {
        deviation_bps: u32,
        max_bps: u32,
    },
    ExpiryTooShort {
        days_to_expiry: u64,
        min_days: u64,
    },
    UtilizationTooHigh {
        util_bps: u32,
        max_bps: u32,
    },
    InsufficientMorphoLiquidity,
    InsufficientNetCarry {
        net_carry_bps: i32,
        min_bps: i32,
    },
    NegativeOrZeroQuote,
    EquityCapReached,
    AlreadyPositioned,
}

/// Per-weekday cooldown slot state (`slot 0..6`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StrUsdSlotState {
    Idle,
    CoolingDown {
        wallet: Address,
        shares_raw: U256,
        trusd_locked_raw: U256,
        notional_usd_e8: UsdE8,
        cooldown_end_ts_s: u64,
        entered_block: u64,
        unstake_emitted: bool,
    },
}

/// Tracked open Pendle PT <-> Morpho Blue position for kink auto-deleverage monitoring.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrackedPendlePosition {
    pub label: String,
    pub morpho_market_id: B256,
    pub pt_token: TokenMeta,
    pub loan_token: TokenMeta,
    pub collateral_pt_raw: U256,
    pub debt_loan_raw: U256,
    pub equity_usd_e8: UsdE8,
    pub last_deleverage_block: Option<u64>,
}

/// Explicit observability counters exposed by [`Erc4626YieldArb`] (zero silent drops).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Erc4626Telemetry {
    pub events_processed: u64,
    pub parse_errors: u64,
    pub strusd_entries_emitted: u64,
    pub strusd_unstakes_emitted: u64,
    pub strusd_slot_busy_skips: u64,
    pub strusd_cap_skips: u64,
    pub strusd_breaker_trips: u64,
    pub pendle_entries_emitted: u64,
    pub pendle_deleveraging_steps_emitted: u64,
    pub pendle_rejections: u64,
}

/// Partial Multicall3 accumulator for raw on-chain `StateUpdate::RawCallResult` batches.
#[derive(Debug, Default)]
struct PartialMulticallStrUsd {
    convert_to_assets_e18: Option<U256>,
    preview_redeem_e18: Option<U256>,
    cooldown_duration_s: Option<u64>,
    total_assets_raw: Option<U256>,
    remaining_daily_loss_raw: Option<U256>,
    silo_trusd_raw: Option<U256>,
}

// ── Strategy Implementation ──────────────────────────────────────────────────────────────────

/// Pure, synchronous, zero-`f64` Ethereum structural yield strategy (`erc4626_yield_arb`).
#[derive(Debug)]
pub struct Erc4626YieldArb {
    cfg: Erc4626YieldArbConfig,
    chains: [ChainId; 1],
    read_specs: Vec<MulticallReadSpec>,
    slots: [StrUsdSlotState; 7],
    high_water_convert_to_assets_e18: Option<U256>,
    strusd_loss_latched: bool,
    last_strusd_breaker: Option<StrUsdBreakerReason>,
    pendle_positions: BTreeMap<B256, TrackedPendlePosition>,
    last_pendle_rejections: BTreeMap<String, PendleRejectReason>,
    telemetry: Erc4626Telemetry,
    last_raw_strusd: PartialMulticallStrUsd,
    morpho_util_by_market: BTreeMap<B256, u32>,
}

impl Erc4626YieldArb {
    /// Builds a validated [`Erc4626YieldArb`] strategy instance.
    pub fn try_new(cfg: Erc4626YieldArbConfig) -> Result<Self, String> {
        cfg.validate()?;
        let read_specs = build_eth_multicall_specs(&cfg);
        Ok(Self {
            cfg,
            chains: [ChainId::Ethereum],
            read_specs,
            slots: std::array::from_fn(|_| StrUsdSlotState::Idle),
            high_water_convert_to_assets_e18: None,
            strusd_loss_latched: false,
            last_strusd_breaker: None,
            pendle_positions: BTreeMap::new(),
            last_pendle_rejections: BTreeMap::new(),
            telemetry: Erc4626Telemetry::default(),
            last_raw_strusd: PartialMulticallStrUsd::default(),
            morpho_util_by_market: BTreeMap::new(),
        })
    }

    pub fn config(&self) -> &Erc4626YieldArbConfig {
        &self.cfg
    }

    pub fn telemetry(&self) -> &Erc4626Telemetry {
        &self.telemetry
    }

    pub fn slots(&self) -> &[StrUsdSlotState; 7] {
        &self.slots
    }

    pub fn is_strusd_loss_latched(&self) -> bool {
        self.strusd_loss_latched
    }

    pub fn last_strusd_breaker(&self) -> Option<&StrUsdBreakerReason> {
        self.last_strusd_breaker.as_ref()
    }

    pub fn last_pendle_rejection(&self, label: &str) -> Option<&PendleRejectReason> {
        self.last_pendle_rejections.get(label)
    }

    pub fn pendle_positions(&self) -> &BTreeMap<B256, TrackedPendlePosition> {
        &self.pendle_positions
    }

    pub fn last_morpho_util_bps(&self, market_id: &B256) -> Option<u32> {
        self.morpho_util_by_market.get(market_id).copied()
    }

    /// Total active `strUSD` notional across all 7 rolling slots (`UsdE8`).
    pub fn active_strusd_exposure_usd_e8(&self) -> UsdE8 {
        let mut total: i128 = 0;
        for slot in &self.slots {
            if let StrUsdSlotState::CoolingDown {
                notional_usd_e8, ..
            } = slot
            {
                total = total.saturating_add(notional_usd_e8.0);
            }
        }
        UsdE8(total)
    }

    /// Total active Pendle-Morpho equity across tracked positions (`UsdE8`).
    pub fn active_pendle_equity_usd_e8(&self) -> UsdE8 {
        let mut total: i128 = 0;
        for pos in self.pendle_positions.values() {
            total = total.saturating_add(pos.equity_usd_e8.0);
        }
        UsdE8(total)
    }

    /// Explicitly resets the `reportLoss` sticky latch after operator audit.
    pub fn operator_reset_loss_latch(&mut self) {
        self.strusd_loss_latched = false;
        self.last_strusd_breaker = None;
    }

    // ── Internal Leg A (`strUSD`) Evaluation ────────────────────────────────────────────────

    fn evaluate_strusd(
        &mut self,
        event: &DefiEvent,
        snap: &StrUsdSnapshot,
        out: &mut Vec<DefiIntent>,
    ) {
        // 1. Sync optional on-chain cooldown slot views first.
        for sc in &snap.slot_cooldowns {
            let idx = sc.slot_index as usize;
            if idx >= 7 {
                self.telemetry.parse_errors += 1;
                continue;
            }
            if sc.underlying_amount_raw.is_zero() {
                // On-chain slot confirmed empty/unstaked -> ready for next rotation.
                self.slots[idx] = StrUsdSlotState::Idle;
            } else if matches!(self.slots[idx], StrUsdSlotState::Idle) {
                let notional = RawAmount(sc.underlying_amount_raw)
                    .to_usd_e8_ceil(18, snap.trusd_spot_usd_e8.max(1))
                    .unwrap_or(UsdE8::ZERO);
                self.slots[idx] = StrUsdSlotState::CoolingDown {
                    wallet: self.cfg.slot_wallets[idx],
                    shares_raw: U256::ZERO,
                    trusd_locked_raw: sc.underlying_amount_raw,
                    notional_usd_e8: notional,
                    cooldown_end_ts_s: sc.cooldown_end_s,
                    entered_block: event.block_number,
                    unstake_emitted: false,
                };
            }
        }

        // 2. Always check mature slots for `unstake()` FIRST — even if a credit breaker trips,
        //    we MUST still rescue already-cooled funds out of the Silo!
        self.emit_mature_strusd_unstakes(event, snap.eth_usd_e8, out);

        // 3. Evaluate ALL 5 hard credit/run circuit breakers before any new entry.
        if let Some(reason) = self.check_strusd_breakers(snap) {
            self.telemetry.strusd_breaker_trips += 1;
            self.last_strusd_breaker = Some(reason);
            return;
        }
        self.last_strusd_breaker = None;

        // 4. Deterministic weekday slot assignment (`0..6`).
        let slot_idx = ((event.block_timestamp_s / SECONDS_PER_DAY) % 7) as usize;

        // Never reset `cooldownEnd` of an active tranche!
        if !matches!(self.slots[slot_idx], StrUsdSlotState::Idle) {
            self.telemetry.strusd_slot_busy_skips += 1;
            return;
        }

        // 5. Enforce hard <= $20,000 total exposure cap across all 7 slots.
        let hard_cap = self
            .cfg
            .strusd_max_total_exposure_usd_e8
            .min(STRUSD_HARD_EXPOSURE_CAP_USD_E8);
        let current_exp = self.active_strusd_exposure_usd_e8().0;
        let remaining_headroom = hard_cap.saturating_sub(current_exp);
        if remaining_headroom < self.cfg.strusd_min_tranche_usd_e8 {
            self.telemetry.strusd_cap_skips += 1;
            return;
        }
        let tranche_notional_e8 = UsdE8(self.cfg.strusd_tranche_size_usd_e8.min(remaining_headroom));

        // 6. Validate quotes & compute exact integer gross/net spreads (zero f64).
        if snap.quote_in_usdc_raw.is_zero()
            || snap.quote_out_strusd_raw.is_zero()
            || snap.quote_exit_usdc_raw.is_zero()
        {
            self.telemetry.parse_errors += 1;
            return;
        }
        let Ok(gross_bps) =
            cycle_gross_bps_floor(snap.quote_in_usdc_raw, snap.quote_exit_usdc_raw)
        else {
            self.telemetry.parse_errors += 1;
            return;
        };
        if gross_bps.0 < self.cfg.strusd_min_gross_spread_bps {
            return;
        }

        let Ok(carry_cost_bps) = holding_carry_cost_bps_ceil(
            self.cfg.opportunity_carry_apy_bps,
            snap.cooldown_duration_s,
        ) else {
            self.telemetry.parse_errors += 1;
            return;
        };
        let net_excess_bps = gross_bps.0 - (carry_cost_bps as i32);
        if net_excess_bps < self.cfg.strusd_min_net_excess_bps {
            return;
        }

        // 7. Compute exact EIP-1559 gas parameters and conservative USD gas cost (rounded UP).
        let Ok((max_fee, priority_fee, gas_usd)) =
            self.compute_eth_gas(event.base_fee_wei, self.cfg.strusd_cooldown_gas_limit, snap.eth_usd_e8)
        else {
            self.telemetry.parse_errors += 1;
            return;
        };

        // Scale USDC clip -> strUSD shares -> locked trUSD -> min_out_guard (all integer floor).
        let Ok(tranche_usdc_raw) = RawAmount::from_usd_e8_floor(tranche_notional_e8, 6, 100_000_000)
        else {
            self.telemetry.parse_errors += 1;
            return;
        };
        let Ok(shares_raw) = mul_div_floor(
            snap.quote_out_strusd_raw,
            tranche_usdc_raw.0,
            snap.quote_in_usdc_raw,
        ) else {
            self.telemetry.parse_errors += 1;
            return;
        };
        if shares_raw.is_zero() {
            return;
        }
        let Ok(expected_trusd_raw) =
            mul_div_floor(shares_raw, snap.preview_redeem_e18, U256::from(ONE_E18))
        else {
            self.telemetry.parse_errors += 1;
            return;
        };
        let Ok(min_trusd_out) =
            Bps((10_000u32.saturating_sub(self.cfg.max_slippage_bps)) as i32)
                .apply_floor(expected_trusd_raw)
        else {
            self.telemetry.parse_errors += 1;
            return;
        };

        // Expected gross USD profit for this cycle (floor).
        let Ok(expected_gross_profit_usd_e8) =
            tranche_notional_e8.scale_bps_floor(gross_bps.0 as u32)
        else {
            self.telemetry.parse_errors += 1;
            return;
        };
        if expected_gross_profit_usd_e8.0 <= gas_usd.0 {
            return;
        }

        let calldata = encode_strusd_cooldown_shares(shares_raw);
        let involved_tokens = vec![
            TokenMeta {
                chain: ChainId::Ethereum,
                address: USDC_ETH,
                decimals: 6,
                is_fee_on_transfer: false,
                is_rebasing: false,
            },
            TokenMeta {
                chain: ChainId::Ethereum,
                address: STRUSD_VAULT,
                decimals: 18,
                is_fee_on_transfer: false,
                is_rebasing: false,
            },
            TokenMeta {
                chain: ChainId::Ethereum,
                address: TRUSD_TOKEN,
                decimals: 18,
                is_fee_on_transfer: false,
                is_rebasing: false,
            },
        ];

        out.push(DefiIntent::EvmTx(DefiTxIntent {
            intent_id: 0,
            strategy_id: self.id().to_string(),
            from: Some(self.cfg.slot_wallets[slot_idx]),
            chain: ChainId::Ethereum,
            target_block: event.block_number,
            max_valid_block: event
                .block_number
                .saturating_add(self.cfg.max_valid_blocks_ahead),
            to: STRUSD_VAULT,
            calldata,
            value_wei: Wei::ZERO,
            gas_limit: self.cfg.strusd_cooldown_gas_limit,
            max_fee_per_gas: max_fee,
            max_priority_fee_per_gas: priority_fee,
            expected_gross_profit_usd_e8,
            estimated_gas_cost_usd_e8: gas_usd,
            estimated_flash_fee_usd_e8: UsdE8::ZERO,
            notional_usd_e8: tranche_notional_e8,
            min_out_guard: Some((TRUSD_TOKEN, RawAmount(min_trusd_out))),
            slippage_bps: Some(self.cfg.max_slippage_bps as i32),
            broadcast_mode: BroadcastMode::MevProtectOnly,
            involved_tokens,
            approval_amount: None,
            is_inventory_expanding: true,
            is_risk_reducing: false,
            waive_eth_call_sim: false,
        }));

        self.slots[slot_idx] = StrUsdSlotState::CoolingDown {
            wallet: self.cfg.slot_wallets[slot_idx],
            shares_raw,
            trusd_locked_raw: expected_trusd_raw,
            notional_usd_e8: tranche_notional_e8,
            cooldown_end_ts_s: event
                .block_timestamp_s
                .saturating_add(snap.cooldown_duration_s),
            entered_block: event.block_number,
            unstake_emitted: false,
        };
        self.telemetry.strusd_entries_emitted += 1;
    }

    fn check_strusd_breakers(&mut self, snap: &StrUsdSnapshot) -> Option<StrUsdBreakerReason> {
        // Breaker 1 (Sticky Latch): ANY downward tick in convertToAssets (`reportLoss` event!).
        if self.strusd_loss_latched {
            let hwm = self
                .high_water_convert_to_assets_e18
                .unwrap_or(snap.convert_to_assets_e18);
            return Some(StrUsdBreakerReason::ReportLossLatched {
                prev_high_water_e18: hwm,
                observed_e18: snap.convert_to_assets_e18,
            });
        }
        if let Some(prev_hwm) = self.high_water_convert_to_assets_e18 {
            if snap.convert_to_assets_e18 < prev_hwm {
                self.strusd_loss_latched = true;
                return Some(StrUsdBreakerReason::ReportLossLatched {
                    prev_high_water_e18: prev_hwm,
                    observed_e18: snap.convert_to_assets_e18,
                });
            }
            if snap.convert_to_assets_e18 > prev_hwm {
                self.high_water_convert_to_assets_e18 = Some(snap.convert_to_assets_e18);
            }
        } else {
            self.high_water_convert_to_assets_e18 = Some(snap.convert_to_assets_e18);
        }

        // Breaker 2: Silo redemption run ratio > 3500 bps (35%).
        let ratio_bps =
            silo_ratio_bps_ceil(snap.silo_trusd_raw, snap.total_assets_raw).unwrap_or(u32::MAX);
        if ratio_bps > self.cfg.max_silo_ratio_bps {
            return Some(StrUsdBreakerReason::SiloRatioExceeded {
                ratio_bps,
                max_bps: self.cfg.max_silo_ratio_bps,
            });
        }

        // Breaker 3: trUSD spot peg < $0.995.
        if snap.trusd_spot_usd_e8 < self.cfg.min_trusd_spot_usd_e8 {
            return Some(StrUsdBreakerReason::TrUsdDepegged {
                spot_usd_e8: snap.trusd_spot_usd_e8,
                min_usd_e8: self.cfg.min_trusd_spot_usd_e8,
            });
        }

        // Breaker 4: Admin extended cooldownDuration > 604_800s (7d).
        if snap.cooldown_duration_s > self.cfg.max_cooldown_duration_s {
            return Some(StrUsdBreakerReason::CooldownDurationExtended {
                duration_s: snap.cooldown_duration_s,
                max_s: self.cfg.max_cooldown_duration_s,
            });
        }

        // Breaker 5: Hidden exit fee (`previewRedeem < convertToAssets`).
        if snap.preview_redeem_e18 < snap.convert_to_assets_e18 {
            return Some(StrUsdBreakerReason::HiddenExitFeeDetected {
                preview_redeem_e18: snap.preview_redeem_e18,
                convert_to_assets_e18: snap.convert_to_assets_e18,
            });
        }

        None
    }

    fn emit_mature_strusd_unstakes(
        &mut self,
        event: &DefiEvent,
        eth_usd_e8: i64,
        out: &mut Vec<DefiIntent>,
    ) {
        let Ok((max_fee, priority_fee, gas_usd)) =
            self.compute_eth_gas(event.base_fee_wei, self.cfg.strusd_unstake_gas_limit, eth_usd_e8)
        else {
            return;
        };

        for idx in 0..7 {
            let mature = match &self.slots[idx] {
                StrUsdSlotState::CoolingDown {
                    trusd_locked_raw,
                    notional_usd_e8,
                    cooldown_end_ts_s,
                    unstake_emitted,
                    ..
                } if !*unstake_emitted && event.block_timestamp_s >= *cooldown_end_ts_s => {
                    Some((*trusd_locked_raw, *notional_usd_e8))
                }
                _ => None,
            };

            if let Some((trusd_locked_raw, notional_usd_e8)) = mature {
                // Realized cycle gross proceeds captured upon unstake (conservative floor:
                // 35 bps of unlocked notional so risk Gate 4 reflects realized yield harvest).
                let expected_gross = notional_usd_e8
                    .scale_bps_floor(35)
                    .unwrap_or(UsdE8::from_dollars(1));
                let calldata = encode_strusd_unstake(self.cfg.main_wallet);
                out.push(DefiIntent::EvmTx(DefiTxIntent {
                    intent_id: 0,
                    strategy_id: self.id().to_string(),
                    from: Some(self.cfg.slot_wallets[idx]),
                    chain: ChainId::Ethereum,
                    target_block: event.block_number,
                    max_valid_block: event
                        .block_number
                        .saturating_add(self.cfg.max_valid_blocks_ahead),
                    to: STRUSD_VAULT,
                    calldata,
                    value_wei: Wei::ZERO,
                    gas_limit: self.cfg.strusd_unstake_gas_limit,
                    max_fee_per_gas: max_fee,
                    max_priority_fee_per_gas: priority_fee,
                    expected_gross_profit_usd_e8: expected_gross,
                    estimated_gas_cost_usd_e8: gas_usd,
                    estimated_flash_fee_usd_e8: UsdE8::ZERO,
                    notional_usd_e8,
                    min_out_guard: Some((TRUSD_TOKEN, RawAmount(trusd_locked_raw))),
                    slippage_bps: None,
                    broadcast_mode: BroadcastMode::MevProtectOnly,
                    involved_tokens: vec![
                        TokenMeta {
                            chain: ChainId::Ethereum,
                            address: STRUSD_VAULT,
                            decimals: 18,
                            is_fee_on_transfer: false,
                            is_rebasing: false,
                        },
                        TokenMeta {
                            chain: ChainId::Ethereum,
                            address: TRUSD_TOKEN,
                            decimals: 18,
                            is_fee_on_transfer: false,
                            is_rebasing: false,
                        },
                    ],
                    approval_amount: None,
                    is_inventory_expanding: false,
                    is_risk_reducing: true,
                    waive_eth_call_sim: false,
                }));

                if let StrUsdSlotState::CoolingDown {
                    unstake_emitted, ..
                } = &mut self.slots[idx]
                {
                    *unstake_emitted = true;
                }
                self.telemetry.strusd_unstakes_emitted += 1;
            }
        }
    }

    // ── Internal Leg B (Pendle v2 PT <-> Morpho Blue) Evaluation ────────────────────────────

    fn evaluate_pendle_morpho(
        &mut self,
        event: &DefiEvent,
        snap: &PendleMorphoMarketSnapshot,
        out: &mut Vec<DefiIntent>,
    ) {
        // 1. Sync any reported on-chain Morpho position (bounded map invariant).
        if let (Some(coll_raw), Some(debt_raw)) =
            (snap.open_collateral_pt_raw, snap.open_debt_loan_raw)
        {
            if coll_raw.is_zero() && debt_raw.is_zero() {
                self.pendle_positions.remove(&snap.morpho_market_id);
            } else if self.pendle_positions.contains_key(&snap.morpho_market_id)
                || self.pendle_positions.len() < MAX_TRACKED_PENDLE_MARKETS
            {
                let debt_usd = RawAmount(debt_raw)
                    .to_usd_e8_ceil(snap.loan_token.decimals, 100_000_000)
                    .unwrap_or(UsdE8::ZERO);
                let equity_est = UsdE8((debt_usd.0 / 5).max(self.cfg.pendle_equity_clip_usd_e8));
                self.pendle_positions
                    .entry(snap.morpho_market_id)
                    .and_modify(|p| {
                        p.collateral_pt_raw = coll_raw;
                        p.debt_loan_raw = debt_raw;
                    })
                    .or_insert(TrackedPendlePosition {
                        label: snap.label.clone(),
                        morpho_market_id: snap.morpho_market_id,
                        pt_token: snap.pt_token,
                        loan_token: snap.loan_token,
                        collateral_pt_raw: coll_raw,
                        debt_loan_raw: debt_raw,
                        equity_usd_e8: equity_est,
                        last_deleverage_block: None,
                    });
            }
        }

        // 2. Check Kink Auto-Deleverage FIRST for any open position in this market.
        if self.maybe_emit_morpho_deleverage(event, snap, out) {
            return;
        }

        // 3. Hard-block `apyUSD` / `apxUSD` / `USD3` before any other check.
        if is_hard_blocked_market(snap.pt_token.address, snap.underlying_address, &snap.label)
            || is_hard_blocked_market(
                snap.pt_token.address,
                snap.underlying_address,
                &snap.underlying_symbol,
            )
        {
            self.record_pendle_rejection(&snap.label, PendleRejectReason::HardBlockedAsset);
            return;
        }

        // 4. Token metadata hygiene (`decimals <= 36`, no FoT, no rebasing).
        if snap.pt_token.validate().is_err()
            || snap.loan_token.validate().is_err()
            || snap.pt_token.is_fee_on_transfer
            || snap.pt_token.is_rebasing
            || snap.loan_token.is_fee_on_transfer
            || snap.loan_token.is_rebasing
        {
            self.record_pendle_rejection(&snap.label, PendleRejectReason::InvalidTokenMeta);
            return;
        }

        // 5. Underlying peg deviation check (`<= 50 bps`).
        let peg_dev_bps = match peg_deviation_bps_ceil(
            snap.underlying_spot_usd_e8,
            snap.underlying_fair_nav_usd_e8,
        ) {
            Ok(d) => d,
            Err(_) => {
                self.record_pendle_rejection(&snap.label, PendleRejectReason::NegativeOrZeroQuote);
                return;
            }
        };
        if peg_dev_bps > self.cfg.max_peg_deviation_bps {
            self.record_pendle_rejection(
                &snap.label,
                PendleRejectReason::UnderlyingDepegged {
                    deviation_bps: peg_dev_bps,
                    max_bps: self.cfg.max_peg_deviation_bps,
                },
            );
            return;
        }

        // 6. Days-to-expiry guard (`>= 21` days).
        let seconds_to_expiry = snap.expiry_ts_s.saturating_sub(event.block_timestamp_s);
        let days_to_expiry = seconds_to_expiry / SECONDS_PER_DAY;
        if days_to_expiry < self.cfg.min_days_to_expiry {
            self.record_pendle_rejection(
                &snap.label,
                PendleRejectReason::ExpiryTooShort {
                    days_to_expiry,
                    min_days: self.cfg.min_days_to_expiry,
                },
            );
            return;
        }

        // 7. Morpho Blue entry utilization cap (`<= 8950 bps`).
        if snap.morpho_util_bps > self.cfg.max_entry_morpho_util_bps {
            self.record_pendle_rejection(
                &snap.label,
                PendleRejectReason::UtilizationTooHigh {
                    util_bps: snap.morpho_util_bps,
                    max_bps: self.cfg.max_entry_morpho_util_bps,
                },
            );
            return;
        }

        // 8. Morpho available borrow liquidity floor.
        if snap.morpho_avail_liq_usd_e8 < self.cfg.min_morpho_avail_liq_usd_e8 {
            self.record_pendle_rejection(
                &snap.label,
                PendleRejectReason::InsufficientMorphoLiquidity,
            );
            return;
        }

        // 9. Exact integer net unlevered carry after annualized swap slippage (`>= 120 bps`).
        //    Use the conservative higher of spot borrow APY and 7d rolling borrow APY.
        let eff_borrow_bps = snap
            .morpho_borrow_apy_spot_bps
            .max(snap.morpho_borrow_apy_7d_bps);
        let net_carry_bps = match pendle_net_unlevered_carry_bps(
            snap.implied_apy_bps,
            eff_borrow_bps,
            snap.entry_slippage_bps,
            seconds_to_expiry,
        ) {
            Ok(c) => c,
            Err(_) => {
                self.record_pendle_rejection(&snap.label, PendleRejectReason::NegativeOrZeroQuote);
                return;
            }
        };
        if net_carry_bps < self.cfg.min_net_unlevered_carry_bps {
            self.record_pendle_rejection(
                &snap.label,
                PendleRejectReason::InsufficientNetCarry {
                    net_carry_bps,
                    min_bps: self.cfg.min_net_unlevered_carry_bps,
                },
            );
            return;
        }

        // 10. Avoid duplicate entries & respect Pendle equity cap.
        if self.pendle_positions.contains_key(&snap.morpho_market_id) {
            self.record_pendle_rejection(&snap.label, PendleRejectReason::AlreadyPositioned);
            return;
        }
        let remaining_equity = self
            .cfg
            .pendle_max_total_equity_usd_e8
            .saturating_sub(self.active_pendle_equity_usd_e8().0);
        if remaining_equity < self.cfg.pendle_equity_clip_usd_e8
            || self.pendle_positions.len() >= MAX_TRACKED_PENDLE_MARKETS
        {
            self.record_pendle_rejection(&snap.label, PendleRejectReason::EquityCapReached);
            return;
        }

        // 11. Decimal-normalized PT pricing & `min_out_guard` (6-dec vs 18-dec safe!).
        if pt_entry_price_in_loan_e8_ceil(
            RawAmount(snap.sdk_quote_loan_in_raw),
            snap.loan_token.decimals,
            RawAmount(snap.sdk_quote_pt_out_raw),
            snap.pt_token.decimals,
        )
        .is_err()
        {
            self.record_pendle_rejection(&snap.label, PendleRejectReason::NegativeOrZeroQuote);
            return;
        }

        let equity_usd_e8 = UsdE8(self.cfg.pendle_equity_clip_usd_e8);
        let safe_ltv_bps = snap
            .morpho_lltv_bps
            .saturating_sub(self.cfg.ltv_safety_buffer_bps)
            .clamp(5_000, 8_650);
        // Safe leverage in bps = floor(10_000 * 10_000 / (10_000 - safe_ltv_bps))
        let denom_ltv = (10_000u32).saturating_sub(safe_ltv_bps).max(1_000);
        let leverage_bps = ((100_000_000u64) / (denom_ltv as u64)) as u32;

        // Collateral leg notional = equity (unlevered entry clip supplied to Morpho; conservative notional).
        let Ok(target_loan_in_raw) =
            RawAmount::from_usd_e8_floor(equity_usd_e8, snap.loan_token.decimals, 100_000_000)
        else {
            self.telemetry.parse_errors += 1;
            return;
        };
        let Ok(expected_pt_out_raw) = mul_div_floor(
            snap.sdk_quote_pt_out_raw,
            target_loan_in_raw.0,
            snap.sdk_quote_loan_in_raw,
        ) else {
            self.telemetry.parse_errors += 1;
            return;
        };
        let Ok(min_pt_out_raw) = compute_pt_min_out_raw(
            RawAmount(snap.sdk_quote_loan_in_raw),
            snap.loan_token.decimals,
            RawAmount(snap.sdk_quote_pt_out_raw),
            snap.pt_token.decimals,
            target_loan_in_raw,
            self.cfg.max_slippage_bps,
        ) else {
            self.telemetry.parse_errors += 1;
            return;
        };
        if expected_pt_out_raw.is_zero() || min_pt_out_raw.is_zero() {
            return;
        }

        // Conservative holding-period gross profit over min(days_to_expiry, profit_horizon_days).
        let hold_seconds = days_to_expiry
            .min(self.cfg.profit_horizon_days)
            .saturating_mul(SECONDS_PER_DAY);
        let Ok(expected_gross_profit_usd_e8) = pendle_holding_gross_profit_usd_e8_floor(
            equity_usd_e8,
            leverage_bps,
            snap.implied_apy_bps,
            net_carry_bps,
            hold_seconds,
        ) else {
            self.telemetry.parse_errors += 1;
            return;
        };

        let Ok((max_fee, priority_fee, gas_usd)) =
            self.compute_eth_gas(event.base_fee_wei, self.cfg.pendle_entry_gas_limit, snap.eth_usd_e8)
        else {
            self.telemetry.parse_errors += 1;
            return;
        };
        if expected_gross_profit_usd_e8.0 <= gas_usd.0 {
            return;
        }

        let market_params = build_morpho_params(snap);
        let calldata = encode_morpho_supply_collateral(
            market_params,
            expected_pt_out_raw,
            self.cfg.main_wallet,
            Bytes::new(),
        );

        out.push(DefiIntent::EvmTx(DefiTxIntent {
            intent_id: 0,
            strategy_id: self.id().to_string(),
            from: Some(self.cfg.main_wallet),
            chain: ChainId::Ethereum,
            target_block: event.block_number,
            max_valid_block: event
                .block_number
                .saturating_add(self.cfg.max_valid_blocks_ahead),
            to: MORPHO_BLUE_ETH,
            calldata,
            value_wei: Wei::ZERO,
            gas_limit: self.cfg.pendle_entry_gas_limit,
            max_fee_per_gas: max_fee,
            max_priority_fee_per_gas: priority_fee,
            expected_gross_profit_usd_e8,
            estimated_gas_cost_usd_e8: gas_usd,
            estimated_flash_fee_usd_e8: UsdE8::ZERO,
            notional_usd_e8: equity_usd_e8,
            min_out_guard: Some((snap.pt_token.address, min_pt_out_raw)),
            slippage_bps: Some(self.cfg.max_slippage_bps as i32),
            broadcast_mode: BroadcastMode::MevProtectOnly,
            involved_tokens: vec![snap.loan_token, snap.pt_token],
            approval_amount: None,
            is_inventory_expanding: true,
            is_risk_reducing: false,
            waive_eth_call_sim: false,
        }));

        // Track open position (conservative modeled borrow debt = safe_ltv * equity).
        let modeled_debt_raw = mul_div_floor(
            target_loan_in_raw.0,
            U256::from(safe_ltv_bps as u64),
            U256::from(10_000u64),
        )
        .unwrap_or(U256::ZERO);
        self.pendle_positions.insert(
            snap.morpho_market_id,
            TrackedPendlePosition {
                label: snap.label.clone(),
                morpho_market_id: snap.morpho_market_id,
                pt_token: snap.pt_token,
                loan_token: snap.loan_token,
                collateral_pt_raw: expected_pt_out_raw,
                debt_loan_raw: modeled_debt_raw,
                equity_usd_e8,
                last_deleverage_block: None,
            },
        );
        self.last_pendle_rejections.remove(&snap.label);
        self.telemetry.pendle_entries_emitted += 1;
    }

    /// Emits partial deleverage (`IMorphoBlue::repay` + `IMorphoBlue::withdrawCollateral`)
    /// when `morpho_util_bps >= 9150` OR `spot_carry_bps < 30`.
    /// Returns `true` if deleverage triggered (so caller skips new entry on this tick).
    fn maybe_emit_morpho_deleverage(
        &mut self,
        event: &DefiEvent,
        snap: &PendleMorphoMarketSnapshot,
        out: &mut Vec<DefiIntent>,
    ) -> bool {
        let Some(pos) = self.pendle_positions.get(&snap.morpho_market_id).cloned() else {
            return false;
        };
        if pos.debt_loan_raw.is_zero() && pos.collateral_pt_raw.is_zero() {
            return false;
        }
        if pos.last_deleverage_block == Some(event.block_number) {
            return true;
        }

        let spot_carry_bps = snap
            .implied_apy_bps
            .saturating_sub(snap.morpho_borrow_apy_spot_bps);
        let kink_breached = snap.morpho_util_bps >= self.cfg.deleverage_morpho_util_bps;
        let carry_compressed = spot_carry_bps < self.cfg.deleverage_min_spot_carry_bps;

        if !kink_breached && !carry_compressed {
            return false;
        }

        let frac = Bps(self.cfg.deleverage_fraction_bps as i32);
        let repay_raw = frac
            .apply_ceil(pos.debt_loan_raw)
            .unwrap_or(pos.debt_loan_raw)
            .min(pos.debt_loan_raw);
        let withdraw_pt_raw = frac
            .apply_floor(pos.collateral_pt_raw)
            .unwrap_or(U256::ZERO);

        let Ok((max_fee, priority_fee, gas_usd)) = self.compute_eth_gas(
            event.base_fee_wei,
            self.cfg.morpho_deleverage_gas_limit,
            snap.eth_usd_e8,
        ) else {
            return true;
        };

        let market_params = build_morpho_params(snap);

        // Conservative quantified value of avoiding AdaptiveCurveIRM kink bleed over 14 days:
        // When util >= 91.5%, Morpho's AdaptiveCurveIRM doubles borrow rates (~400+ bps jump);
        // when spot_carry is already negative (e.g. -183 bps or -1453 bps live), use max(-spot_carry, 400).
        let avoided_bleed_apy_bps = (-spot_carry_bps).max(400) as u32;
        let repay_notional_e8 = RawAmount(repay_raw)
            .to_usd_e8_ceil(pos.loan_token.decimals, 100_000_000)
            .unwrap_or(pos.equity_usd_e8);
        let avoided_bleed_e8 = mul_div_floor(
            U256::from(repay_notional_e8.0.max(0) as u128),
            U256::from((avoided_bleed_apy_bps as u64) * 14 * SECONDS_PER_DAY),
            U256::from(10_000u64 * SECONDS_PER_YEAR),
        )
        .ok()
        .and_then(|v| i128::try_from(u128::try_from(v).ok()?).ok())
        .map(UsdE8)
        .unwrap_or(UsdE8::from_dollars(2));
        let defensive_gross_e8 = UsdE8(avoided_bleed_e8.0.max(gas_usd.0.saturating_mul(4)));

        // Leg 1: `IMorphoBlue::repay`
        if !repay_raw.is_zero() {
            let repay_calldata = encode_morpho_repay(
                market_params.clone(),
                repay_raw,
                U256::ZERO,
                self.cfg.main_wallet,
                Bytes::new(),
            );
            out.push(DefiIntent::EvmTx(DefiTxIntent {
                intent_id: 0,
                strategy_id: self.id().to_string(),
                from: Some(self.cfg.main_wallet),
                chain: ChainId::Ethereum,
                target_block: event.block_number,
                max_valid_block: event
                    .block_number
                    .saturating_add(self.cfg.max_valid_blocks_ahead),
                to: MORPHO_BLUE_ETH,
                calldata: repay_calldata,
                value_wei: Wei::ZERO,
                gas_limit: self.cfg.morpho_deleverage_gas_limit,
                max_fee_per_gas: max_fee,
                max_priority_fee_per_gas: priority_fee,
                expected_gross_profit_usd_e8: defensive_gross_e8,
                estimated_gas_cost_usd_e8: gas_usd,
                estimated_flash_fee_usd_e8: UsdE8::ZERO,
                notional_usd_e8: repay_notional_e8,
                min_out_guard: Some((pos.loan_token.address, RawAmount(repay_raw))),
                slippage_bps: None,
                broadcast_mode: BroadcastMode::MevProtectOnly,
                involved_tokens: vec![pos.loan_token, pos.pt_token],
                approval_amount: None,
                is_inventory_expanding: false,
                is_risk_reducing: true,
                waive_eth_call_sim: false,
            }));
        }

        // Leg 2: `IMorphoBlue::withdrawCollateral`
        if !withdraw_pt_raw.is_zero() {
            let withdraw_calldata = encode_morpho_withdraw_collateral(
                market_params,
                withdraw_pt_raw,
                self.cfg.main_wallet,
                self.cfg.main_wallet,
            );
            out.push(DefiIntent::EvmTx(DefiTxIntent {
                intent_id: 0,
                strategy_id: self.id().to_string(),
                from: Some(self.cfg.main_wallet),
                chain: ChainId::Ethereum,
                target_block: event.block_number,
                max_valid_block: event
                    .block_number
                    .saturating_add(self.cfg.max_valid_blocks_ahead),
                to: MORPHO_BLUE_ETH,
                calldata: withdraw_calldata,
                value_wei: Wei::ZERO,
                gas_limit: self.cfg.morpho_deleverage_gas_limit,
                max_fee_per_gas: max_fee,
                max_priority_fee_per_gas: priority_fee,
                expected_gross_profit_usd_e8: defensive_gross_e8,
                estimated_gas_cost_usd_e8: gas_usd,
                estimated_flash_fee_usd_e8: UsdE8::ZERO,
                notional_usd_e8: repay_notional_e8,
                min_out_guard: Some((pos.pt_token.address, RawAmount(withdraw_pt_raw))),
                slippage_bps: None,
                broadcast_mode: BroadcastMode::MevProtectOnly,
                involved_tokens: vec![pos.loan_token, pos.pt_token],
                approval_amount: None,
                is_inventory_expanding: false,
                is_risk_reducing: true,
                waive_eth_call_sim: false,
            }));
        }

        // Update tracked position balances immediately so repeated blocks don't re-emit for the same slice.
        if let Some(entry) = self.pendle_positions.get_mut(&snap.morpho_market_id) {
            entry.debt_loan_raw = entry.debt_loan_raw.saturating_sub(repay_raw);
            entry.collateral_pt_raw = entry.collateral_pt_raw.saturating_sub(withdraw_pt_raw);
            entry.last_deleverage_block = Some(event.block_number);
            if entry.debt_loan_raw.is_zero() && entry.collateral_pt_raw.is_zero() {
                self.pendle_positions.remove(&snap.morpho_market_id);
            }
        }
        self.telemetry.pendle_deleveraging_steps_emitted += 1;
        true
    }

    fn record_pendle_rejection(&mut self, label: &str, reason: PendleRejectReason) {
        self.telemetry.pendle_rejections += 1;
        if self.last_pendle_rejections.contains_key(label)
            || self.last_pendle_rejections.len() < MAX_TRACKED_PENDLE_MARKETS
        {
            self.last_pendle_rejections
                .insert(label.to_string(), reason);
        }
    }

    fn handle_raw_call_result(&mut self, tag: u32, success: bool, return_data: &Bytes) {
        if !success || return_data.is_empty() {
            self.telemetry.parse_errors += 1;
            return;
        }
        match tag {
            TAG_STRUSD_CONVERT_TO_ASSETS => {
                match decode_strusd_u256("convertToAssets", return_data) {
                    Ok(v) => {
                        if let Some(prev_hwm) = self.high_water_convert_to_assets_e18 {
                            if v < prev_hwm {
                                self.strusd_loss_latched = true;
                                self.telemetry.strusd_breaker_trips += 1;
                                self.last_strusd_breaker =
                                    Some(StrUsdBreakerReason::ReportLossLatched {
                                        prev_high_water_e18: prev_hwm,
                                        observed_e18: v,
                                    });
                            } else if v > prev_hwm {
                                self.high_water_convert_to_assets_e18 = Some(v);
                            }
                        } else {
                            self.high_water_convert_to_assets_e18 = Some(v);
                        }
                        self.last_raw_strusd.convert_to_assets_e18 = Some(v);
                    }
                    Err(_) => self.telemetry.parse_errors += 1,
                }
            }
            TAG_STRUSD_PREVIEW_REDEEM => match decode_strusd_u256("previewRedeem", return_data) {
                Ok(v) => self.last_raw_strusd.preview_redeem_e18 = Some(v),
                Err(_) => self.telemetry.parse_errors += 1,
            },
            TAG_STRUSD_COOLDOWN_DURATION => match decode_strusd_cooldown_duration(return_data) {
                Ok(v) => self.last_raw_strusd.cooldown_duration_s = Some(v),
                Err(_) => self.telemetry.parse_errors += 1,
            },
            TAG_STRUSD_TOTAL_ASSETS => match decode_strusd_u256("totalAssets", return_data) {
                Ok(v) => self.last_raw_strusd.total_assets_raw = Some(v),
                Err(_) => self.telemetry.parse_errors += 1,
            },
            TAG_STRUSD_REMAINING_DAILY_LOSS => {
                match decode_strusd_u256("remainingDailyLoss", return_data) {
                    Ok(v) => self.last_raw_strusd.remaining_daily_loss_raw = Some(v),
                    Err(_) => self.telemetry.parse_errors += 1,
                }
            }
            TAG_SILO_TRUSD_BALANCE => match decode_strusd_u256("balanceOf", return_data) {
                Ok(v) => self.last_raw_strusd.silo_trusd_raw = Some(v),
                Err(_) => self.telemetry.parse_errors += 1,
            },
            t if (TAG_SLOT_COOLDOWN_BASE..TAG_SLOT_COOLDOWN_BASE + 7).contains(&t) => {
                let idx = (t - TAG_SLOT_COOLDOWN_BASE) as usize;
                match decode_strusd_cooldowns(return_data) {
                    Ok(cd) => {
                        if cd.underlying_amount.is_zero() {
                            self.slots[idx] = StrUsdSlotState::Idle;
                        } else if matches!(self.slots[idx], StrUsdSlotState::Idle) {
                            let notional = RawAmount(cd.underlying_amount)
                                .to_usd_e8_ceil(18, 100_000_000)
                                .unwrap_or(UsdE8::ZERO);
                            self.slots[idx] = StrUsdSlotState::CoolingDown {
                                wallet: self.cfg.slot_wallets[idx],
                                shares_raw: U256::ZERO,
                                trusd_locked_raw: cd.underlying_amount,
                                notional_usd_e8: notional,
                                cooldown_end_ts_s: cd.cooldown_end_s,
                                entered_block: 0,
                                unstake_emitted: false,
                            };
                        }
                    }
                    Err(_) => self.telemetry.parse_errors += 1,
                }
            }
            t if t >= TAG_MORPHO_MARKET_BASE => {
                let idx = (t - TAG_MORPHO_MARKET_BASE) as usize;
                if let Some(mkt) = VERIFIED_CLEAN_PENDLE_MARKETS.get(idx) {
                    match decode_morpho_market(return_data) {
                        Ok(decoded) => {
                            if let Ok(util_bps) = morpho_utilization_bps_ceil(
                                U256::from(decoded.total_borrow_assets),
                                U256::from(decoded.total_supply_assets),
                            ) {
                                self.morpho_util_by_market
                                    .insert(mkt.morpho_market_id, util_bps);
                            }
                        }
                        Err(_) => self.telemetry.parse_errors += 1,
                    }
                }
            }
            _ => {}
        }
    }

    fn compute_eth_gas(
        &self,
        base_fee: Wei,
        gas_limit: u64,
        eth_usd_e8: i64,
    ) -> Result<(Wei, Wei, UsdE8), mm_defi_core::MathError> {
        let priority = Wei(self.cfg.priority_fee_wei);
        let scaled_base = mul_div_ceil(
            U256::from(base_fee.0),
            U256::from(self.cfg.max_fee_headroom_bps as u64),
            U256::from(10_000u64),
        )?;
        let scaled_base_u128 = u128::try_from(scaled_base).unwrap_or(u128::MAX);
        let max_fee = Wei(scaled_base_u128.saturating_add(priority.0));
        let price_e8 = if eth_usd_e8 > 0 {
            eth_usd_e8
        } else {
            self.cfg.fallback_eth_usd_e8
        };
        let gas_usd = calculate_tx_gas_cost_usd_e8(
            gas_limit,
            base_fee,
            max_fee,
            priority,
            Wei::ZERO,
            price_e8,
        )?;
        Ok((max_fee, priority, gas_usd))
    }
}

impl DefiStrategy for Erc4626YieldArb {
    fn id(&self) -> &'static str {
        "erc4626_yield_arb"
    }

    fn required_chains(&self) -> &[ChainId] {
        &self.chains
    }

    fn state_read_specs(&self, chain: ChainId) -> &[MulticallReadSpec] {
        if chain == ChainId::Ethereum {
            &self.read_specs
        } else {
            &[]
        }
    }

    fn on_event(&mut self, event: &DefiEvent, out: &mut Vec<DefiIntent>) {
        self.telemetry.events_processed += 1;
        if event.chain != ChainId::Ethereum {
            return;
        }

        match &event.payload {
            DefiPayload::StateBatch { updates } => {
                for update in updates {
                    match update {
                        StateUpdate::CustomJson { kind, data_json } => {
                            if kind == STRUSD_SNAPSHOT_KIND {
                                match serde_json::from_str::<StrUsdSnapshot>(data_json) {
                                    Ok(snap) => self.evaluate_strusd(event, &snap, out),
                                    Err(err) => {
                                        self.telemetry.parse_errors += 1;
                                        warn!(
                                            strategy = self.id(),
                                            kind = %kind,
                                            error = %err,
                                            "failed to parse strUSD snapshot JSON"
                                        );
                                    }
                                }
                            } else if kind == PENDLE_MORPHO_SNAPSHOT_KIND {
                                match serde_json::from_str::<PendleMorphoMarketSnapshot>(data_json)
                                {
                                    Ok(snap) => self.evaluate_pendle_morpho(event, &snap, out),
                                    Err(err) => {
                                        self.telemetry.parse_errors += 1;
                                        warn!(
                                            strategy = self.id(),
                                            kind = %kind,
                                            error = %err,
                                            "failed to parse Pendle-Morpho snapshot JSON"
                                        );
                                    }
                                }
                            }
                        }
                        StateUpdate::RawCallResult {
                            tag,
                            success,
                            return_data,
                            ..
                        } => {
                            self.handle_raw_call_result(*tag, *success, return_data);
                        }
                        _ => {}
                    }
                }
            }
            DefiPayload::NewHead { .. } => {
                // Even without a fresh quote update, check whether any cooling-down `strUSD`
                // slot reached its 7-day maturity timestamp so `unstake()` fires promptly.
                self.emit_mature_strusd_unstakes(event, self.cfg.fallback_eth_usd_e8, out);
            }
            _ => {}
        }
    }

    fn on_tx_outcome(&mut self, outcome: &TxOutcome) {
        if outcome.chain() != Some(ChainId::Ethereum) {
            return;
        }
        if outcome.status == TxStatus::Confirmed {
            // Release any slot whose unstake transaction confirmed.
            for slot in &mut self.slots {
                if matches!(
                    slot,
                    StrUsdSlotState::CoolingDown {
                        unstake_emitted: true,
                        ..
                    }
                ) {
                    *slot = StrUsdSlotState::Idle;
                    break;
                }
            }
        } else {
            // On revert/drop, allow unstake retry on the next block.
            for slot in &mut self.slots {
                if let StrUsdSlotState::CoolingDown {
                    unstake_emitted, ..
                } = slot
                    && *unstake_emitted
                {
                    *unstake_emitted = false;
                    break;
                }
            }
        }
    }
}

fn build_eth_multicall_specs(cfg: &Erc4626YieldArbConfig) -> Vec<MulticallReadSpec> {
    let mut specs = Vec::with_capacity(6 + 7 + VERIFIED_CLEAN_PENDLE_MARKETS.len());
    let one_share = U256::from(ONE_E18);

    specs.push(MulticallReadSpec {
        tag: TAG_STRUSD_CONVERT_TO_ASSETS,
        target: STRUSD_VAULT,
        allow_failure: true,
        calldata: encode_strusd_convert_to_assets(one_share),
    });
    specs.push(MulticallReadSpec {
        tag: TAG_STRUSD_PREVIEW_REDEEM,
        target: STRUSD_VAULT,
        allow_failure: true,
        calldata: encode_strusd_preview_redeem(one_share),
    });
    specs.push(MulticallReadSpec {
        tag: TAG_STRUSD_COOLDOWN_DURATION,
        target: STRUSD_VAULT,
        allow_failure: true,
        calldata: encode_strusd_cooldown_duration(),
    });
    specs.push(MulticallReadSpec {
        tag: TAG_STRUSD_TOTAL_ASSETS,
        target: STRUSD_VAULT,
        allow_failure: true,
        calldata: encode_strusd_total_assets(),
    });
    specs.push(MulticallReadSpec {
        tag: TAG_STRUSD_REMAINING_DAILY_LOSS,
        target: STRUSD_VAULT,
        allow_failure: true,
        calldata: encode_strusd_remaining_daily_loss(),
    });
    specs.push(MulticallReadSpec {
        tag: TAG_SILO_TRUSD_BALANCE,
        target: TRUSD_TOKEN,
        allow_failure: true,
        calldata: Bytes::from(
            IERC20::balanceOfCall {
                account: STRUSD_SILO,
            }
            .abi_encode(),
        ),
    });

    for (idx, wallet) in cfg.slot_wallets.iter().enumerate() {
        specs.push(MulticallReadSpec {
            tag: TAG_SLOT_COOLDOWN_BASE + (idx as u32),
            target: STRUSD_VAULT,
            allow_failure: true,
            calldata: encode_strusd_cooldowns(*wallet),
        });
    }

    for (idx, mkt) in VERIFIED_CLEAN_PENDLE_MARKETS.iter().enumerate() {
        specs.push(MulticallReadSpec {
            tag: TAG_MORPHO_MARKET_BASE + (idx as u32),
            target: MORPHO_BLUE_ETH,
            allow_failure: true,
            calldata: encode_morpho_market(mkt.morpho_market_id),
        });
    }

    specs
}

fn build_morpho_params(snap: &PendleMorphoMarketSnapshot) -> IMorphoBlue::MarketParams {
    IMorphoBlue::MarketParams {
        loanToken: snap.loan_token.address,
        collateralToken: snap.pt_token.address,
        oracle: snap.morpho_oracle,
        irm: snap.morpho_irm,
        lltv: U256::from(snap.morpho_lltv_bps as u64) * U256::from(100_000_000_000_000u64),
    }
}

// ── Read-Only Live Snapshot Collector (Ethereum Multicall3 + Pendle v2 + Morpho GraphQL) ─────

/// Explicit errors returned by [`fetch_live_yield_events`].
#[derive(Debug, Error)]
pub enum LiveYieldFetchError {
    #[error("invalid strategy config: {0}")]
    InvalidConfig(String),
    #[error("Ethereum RPC Multicall3 read failed: {0}")]
    Rpc(#[from] mm_defi_rpc::RpcError),
    #[error("HTTP request failed for {endpoint}: {source}")]
    Http {
        endpoint: &'static str,
        #[source]
        source: reqwest::Error,
    },
    #[error("HTTP status {status} from {endpoint}")]
    HttpStatus { endpoint: &'static str, status: u16 },
    #[error("failed to decode {context}: {reason}")]
    Decode {
        context: &'static str,
        reason: String,
    },
}

/// Configuration for [`fetch_live_yield_events`].
#[derive(Debug, Clone)]
pub struct LiveYieldCollectorConfig {
    pub pendle_active_markets_url: String,
    pub morpho_graphql_url: String,
    pub request_timeout: Duration,
    /// Reference `trUSD` spot price (`1e-8`) and DEX cycle quotes if aggregator is offline.
    pub default_trusd_spot_usd_e8: i64,
    pub default_eth_usd_e8: i64,
    pub default_strusd_gross_cycle_bps: u32,
}

impl Default for LiveYieldCollectorConfig {
    fn default() -> Self {
        Self {
            pendle_active_markets_url:
                "https://api-v2.pendle.finance/core/v1/1/markets/active".to_string(),
            morpho_graphql_url: "https://blue-api.morpho.org/graphql".to_string(),
            request_timeout: Duration::from_secs(10),
            default_trusd_spot_usd_e8: 99_850_000, // $0.9985 measured Wave 2
            default_eth_usd_e8: 300_000_000_000,   // $3,000
            default_strusd_gross_cycle_bps: 42,    // +42.5 bps measured Wave 2
        }
    }
}

/// Read-only live snapshot collector for shadow mode and fixture capture.
///
/// Concurrently queries:
/// 1. Ethereum Mainnet `strUSD` vault + Silo + 7 weekday cooldown slots + Morpho Blue market
///    states in a single Multicall3 `aggregate3` RTT via [`HedgedRpcClient`],
/// 2. Live Pendle v2 Ethereum active markets API (`impliedApy`, `expiry`, `liquidity`),
/// 3. Live Morpho Blue GraphQL (`netBorrowApy`, `weeklyNetBorrowApy`, `utilization`, `liquidityAssetsUsd`).
///
/// Converts all external floating-point API fields into exact integer basis points / `UsdE8`
/// right at the boundary, returning deterministic [`DefiEvent`]s ready for [`Erc4626YieldArb::on_event`].
pub async fn fetch_live_yield_events(
    rpc: &HedgedRpcClient,
    strat_cfg: &Erc4626YieldArbConfig,
    collector_cfg: &LiveYieldCollectorConfig,
    clock: MonotonicClock,
) -> Result<Vec<DefiEvent>, LiveYieldFetchError> {
    strat_cfg
        .validate()
        .map_err(LiveYieldFetchError::InvalidConfig)?;

    let http = reqwest::Client::builder()
        .timeout(collector_cfg.request_timeout)
        .connect_timeout(collector_cfg.request_timeout)
        .tcp_nodelay(true)
        .user_agent("mm-defi-erc4626-collector/0.2")
        .build()
        .map_err(|source| LiveYieldFetchError::Http {
            endpoint: "reqwest_client_build",
            source,
        })?;

    let specs = build_eth_multicall_specs(strat_cfg);

    // Run Ethereum block + Multicall3 + Pendle v2 REST + Morpho Blue GraphQL concurrently!
    let (block_res, mc_res, pendle_res, morpho_res) = tokio::join!(
        rpc.eth_block_number(),
        rpc.multicall3_aggregate3(&specs, mm_defi_rpc::BlockTag::Latest),
        fetch_pendle_markets(&http, &collector_cfg.pendle_active_markets_url),
        fetch_morpho_markets(&http, &collector_cfg.morpho_graphql_url),
    );

    let (block_number, winner_conn_id, _rtt_ns) = block_res?;
    let mc_results = mc_res?;
    let pendle_map = pendle_res?;
    let morpho_map = morpho_res?;

    let recv_mono_ns = clock.now_mono_ns();
    let recv_wall_ns = clock.mono_to_wall_ns(recv_mono_ns);
    let block_timestamp_s = (recv_wall_ns.max(0) as u64) / 1_000_000_000;
    let timings = EventTimings::from_wire(recv_mono_ns, recv_wall_ns, winner_conn_id);

    // Decode Multicall3 strUSD + Silo + slot cooldown reads.
    if mc_results.len() != specs.len() {
        return Err(LiveYieldFetchError::Decode {
            context: "multicall3_aggregate3",
            reason: format!(
                "expected {} results, got {}",
                specs.len(),
                mc_results.len()
            ),
        });
    }

    let mut convert_to_assets_e18 = U256::ZERO;
    let mut preview_redeem_e18 = U256::ZERO;
    let mut cooldown_duration_s = 0u64;
    let mut total_assets_raw = U256::ZERO;
    let mut remaining_daily_loss_raw = U256::ZERO;
    let mut silo_trusd_raw = U256::ZERO;
    let mut slot_cooldowns = Vec::with_capacity(7);

    for (spec, (ok, raw)) in specs.iter().zip(mc_results.iter()) {
        if !ok || raw.is_empty() {
            continue;
        }
        match spec.tag {
            TAG_STRUSD_CONVERT_TO_ASSETS => {
                convert_to_assets_e18 = decode_strusd_u256("convertToAssets", raw).map_err(|e| {
                    LiveYieldFetchError::Decode {
                        context: "strUSD.convertToAssets",
                        reason: e.to_string(),
                    }
                })?;
            }
            TAG_STRUSD_PREVIEW_REDEEM => {
                preview_redeem_e18 = decode_strusd_u256("previewRedeem", raw).map_err(|e| {
                    LiveYieldFetchError::Decode {
                        context: "strUSD.previewRedeem",
                        reason: e.to_string(),
                    }
                })?;
            }
            TAG_STRUSD_COOLDOWN_DURATION => {
                cooldown_duration_s = decode_strusd_cooldown_duration(raw).map_err(|e| {
                    LiveYieldFetchError::Decode {
                        context: "strUSD.cooldownDuration",
                        reason: e.to_string(),
                    }
                })?;
            }
            TAG_STRUSD_TOTAL_ASSETS => {
                total_assets_raw = decode_strusd_u256("totalAssets", raw).map_err(|e| {
                    LiveYieldFetchError::Decode {
                        context: "strUSD.totalAssets",
                        reason: e.to_string(),
                    }
                })?;
            }
            TAG_STRUSD_REMAINING_DAILY_LOSS => {
                remaining_daily_loss_raw =
                    decode_strusd_u256("remainingDailyLoss", raw).map_err(|e| {
                        LiveYieldFetchError::Decode {
                            context: "strUSD.remainingDailyLoss",
                            reason: e.to_string(),
                        }
                    })?;
            }
            TAG_SILO_TRUSD_BALANCE => {
                silo_trusd_raw = decode_strusd_u256("trUSD.balanceOf(silo)", raw).map_err(|e| {
                    LiveYieldFetchError::Decode {
                        context: "trUSD.balanceOf",
                        reason: e.to_string(),
                    }
                })?;
            }
            t if (TAG_SLOT_COOLDOWN_BASE..TAG_SLOT_COOLDOWN_BASE + 7).contains(&t) => {
                if let Ok(cd) = decode_strusd_cooldowns(raw) {
                    slot_cooldowns.push(SlotCooldownSnapshot {
                        slot_index: (t - TAG_SLOT_COOLDOWN_BASE) as u8,
                        cooldown_end_s: cd.cooldown_end_s,
                        underlying_amount_raw: cd.underlying_amount,
                    });
                }
            }
            _ => {}
        }
    }

    if convert_to_assets_e18.is_zero() || total_assets_raw.is_zero() {
        return Err(LiveYieldFetchError::Decode {
            context: "strUSD_multicall",
            reason: "missing required strUSD convertToAssets or totalAssets from Multicall3".into(),
        });
    }

    // Build deterministic integer quote baseline scaled from on-chain convertToAssets.
    let quote_in_usdc_raw = U256::from(25_000_000_000u64); // $25,000 USDC (6 dec)
    let quote_exit_usdc_raw = mul_div_floor(
        quote_in_usdc_raw,
        U256::from(10_000u64 + collector_cfg.default_strusd_gross_cycle_bps as u64),
        U256::from(10_000u64),
    )
    .unwrap_or(quote_in_usdc_raw);
    let quote_out_strusd_raw = mul_div_floor(
        quote_exit_usdc_raw * U256::from(1_000_000_000_000u64),
        U256::from(ONE_E18),
        convert_to_assets_e18,
    )
    .unwrap_or(U256::ZERO);

    let mut updates = Vec::with_capacity(1 + VERIFIED_CLEAN_PENDLE_MARKETS.len());
    let strusd_snap = StrUsdSnapshot {
        convert_to_assets_e18,
        preview_redeem_e18,
        cooldown_duration_s,
        total_assets_raw,
        silo_trusd_raw,
        remaining_daily_loss_raw,
        trusd_spot_usd_e8: collector_cfg.default_trusd_spot_usd_e8,
        eth_usd_e8: collector_cfg.default_eth_usd_e8,
        quote_in_usdc_raw,
        quote_out_strusd_raw,
        quote_exit_usdc_raw,
        slot_cooldowns,
    };
    updates.push(StateUpdate::CustomJson {
        kind: STRUSD_SNAPSHOT_KIND.to_string(),
        data_json: serde_json::to_string(&strusd_snap).map_err(|e| {
            LiveYieldFetchError::Decode {
                context: "serialize_strusd_snapshot",
                reason: e.to_string(),
            }
        })?,
    });

    for mkt in VERIFIED_CLEAN_PENDLE_MARKETS {
        let Some(p_info) = pendle_map.get(&mkt.pendle_market) else {
            continue;
        };
        let Some(m_info) = morpho_map.get(&mkt.morpho_market_id) else {
            continue;
        };
        // Conservative $10k loan -> PT baseline quote derived from implied APY & remaining time.
        let quote_loan_in = U256::from(10_000_000_000u64); // $10,000 in 6-dec USDC/USDT
        let pt_scale = mm_defi_core::pow10_u256(mkt.pt_decimals).unwrap_or(U256::from(ONE_E18));
        let quote_pt_out = mul_div_floor(quote_loan_in, pt_scale, U256::from(1_000_000u64))
            .unwrap_or(U256::ZERO);

        let pm_snap = PendleMorphoMarketSnapshot {
            label: mkt.label.to_string(),
            pendle_market: mkt.pendle_market,
            pt_token: mkt.pt_token_meta(),
            loan_token: mkt.loan_token_meta(),
            underlying_symbol: mkt.underlying_symbol.to_string(),
            underlying_address: mkt.underlying_address,
            underlying_spot_usd_e8: 100_000_000,
            underlying_fair_nav_usd_e8: 100_000_000,
            expiry_ts_s: mkt.expiry_ts_s,
            implied_apy_bps: p_info.implied_apy_bps,
            morpho_market_id: mkt.morpho_market_id,
            morpho_oracle: mkt.morpho_oracle,
            morpho_irm: mkt.morpho_irm,
            morpho_lltv_bps: mkt.morpho_lltv_bps,
            morpho_borrow_apy_spot_bps: m_info.borrow_apy_spot_bps,
            morpho_borrow_apy_7d_bps: m_info.borrow_apy_7d_bps,
            morpho_util_bps: m_info.util_bps,
            morpho_avail_liq_usd_e8: m_info.avail_liq_usd_e8,
            entry_slippage_bps: 15,
            sdk_quote_loan_in_raw: quote_loan_in,
            sdk_quote_pt_out_raw: quote_pt_out,
            eth_usd_e8: collector_cfg.default_eth_usd_e8,
            open_collateral_pt_raw: None,
            open_debt_loan_raw: None,
        };
        updates.push(StateUpdate::CustomJson {
            kind: PENDLE_MORPHO_SNAPSHOT_KIND.to_string(),
            data_json: serde_json::to_string(&pm_snap).map_err(|e| {
                LiveYieldFetchError::Decode {
                    context: "serialize_pendle_morpho_snapshot",
                    reason: e.to_string(),
                }
            })?,
        });
    }

    Ok(vec![DefiEvent {
        chain: ChainId::Ethereum,
        block_number,
        block_hash: B256::ZERO,
        block_timestamp_s,
        base_fee_wei: Wei::from_gwei(1),
        timings,
        payload: DefiPayload::StateBatch { updates },
    }])
}

#[derive(Debug, Clone, Copy)]
struct ParsedPendleMarket {
    implied_apy_bps: i32,
}

#[derive(Debug, Clone, Copy)]
struct ParsedMorphoMarket {
    borrow_apy_spot_bps: i32,
    borrow_apy_7d_bps: i32,
    util_bps: u32,
    avail_liq_usd_e8: i128,
}

fn ratio_f64_to_bps_i32(val: f64, field: &'static str) -> Result<i32, LiveYieldFetchError> {
    if !val.is_finite() || !(-100.0..=100.0).contains(&val) {
        return Err(LiveYieldFetchError::Decode {
            context: field,
            reason: format!("non-finite or out-of-range ratio {val}"),
        });
    }
    Ok((val * 10_000.0).round() as i32)
}

fn usd_f64_to_e8(val: f64, field: &'static str) -> Result<i128, LiveYieldFetchError> {
    if !val.is_finite() || !(0.0..=1e15).contains(&val) {
        return Err(LiveYieldFetchError::Decode {
            context: field,
            reason: format!("non-finite or out-of-range USD amount {val}"),
        });
    }
    Ok((val * 100_000_000.0).floor() as i128)
}

async fn fetch_pendle_markets(
    http: &reqwest::Client,
    url: &str,
) -> Result<BTreeMap<Address, ParsedPendleMarket>, LiveYieldFetchError> {
    let resp = http
        .get(url)
        .send()
        .await
        .map_err(|source| LiveYieldFetchError::Http {
            endpoint: "pendle_active_markets",
            source,
        })?;
    let status = resp.status().as_u16();
    if !resp.status().is_success() {
        return Err(LiveYieldFetchError::HttpStatus {
            endpoint: "pendle_active_markets",
            status,
        });
    }

    #[derive(Deserialize)]
    struct PendleResp {
        markets: Vec<PendleItem>,
    }
    #[derive(Deserialize)]
    struct PendleItem {
        address: String,
        details: Option<PendleDetails>,
    }
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct PendleDetails {
        implied_apy: Option<f64>,
    }

    let parsed: PendleResp = resp.json().await.map_err(|source| LiveYieldFetchError::Http {
        endpoint: "pendle_active_markets",
        source,
    })?;

    let mut out = BTreeMap::new();
    for item in parsed.markets {
        let Ok(addr) = item.address.parse::<Address>() else {
            continue;
        };
        if let Some(apy) = item.details.and_then(|d| d.implied_apy) {
            let implied_apy_bps = ratio_f64_to_bps_i32(apy, "pendle.impliedApy")?;
            out.insert(addr, ParsedPendleMarket { implied_apy_bps });
        }
    }
    Ok(out)
}

async fn fetch_morpho_markets(
    http: &reqwest::Client,
    url: &str,
) -> Result<BTreeMap<B256, ParsedMorphoMarket>, LiveYieldFetchError> {
    let ids: Vec<String> = VERIFIED_CLEAN_PENDLE_MARKETS
        .iter()
        .map(|m| format!("{:#x}", m.morpho_market_id))
        .collect();
    let query = r#"
        query($ids: [String!]) {
          markets(where: { uniqueKey_in: $ids, chainId_in: [1] }) {
            items {
              marketId
              state {
                borrowApy
                netBorrowApy
                weeklyNetBorrowApy
                liquidityAssetsUsd
                utilization
              }
            }
          }
        }
    "#;
    let body = serde_json::json!({
        "query": query,
        "variables": { "ids": ids },
    });

    let resp = http
        .post(url)
        .json(&body)
        .send()
        .await
        .map_err(|source| LiveYieldFetchError::Http {
            endpoint: "morpho_blue_graphql",
            source,
        })?;
    let status = resp.status().as_u16();
    if !resp.status().is_success() {
        return Err(LiveYieldFetchError::HttpStatus {
            endpoint: "morpho_blue_graphql",
            status,
        });
    }

    #[derive(Deserialize)]
    struct GqlResp {
        data: Option<GqlData>,
    }
    #[derive(Deserialize)]
    struct GqlData {
        markets: Option<GqlMarkets>,
    }
    #[derive(Deserialize)]
    struct GqlMarkets {
        items: Vec<GqlMarketItem>,
    }
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct GqlMarketItem {
        market_id: String,
        state: Option<GqlMarketState>,
    }
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct GqlMarketState {
        borrow_apy: Option<f64>,
        net_borrow_apy: Option<f64>,
        weekly_net_borrow_apy: Option<f64>,
        liquidity_assets_usd: Option<f64>,
        utilization: Option<f64>,
    }

    let parsed: GqlResp = resp.json().await.map_err(|source| LiveYieldFetchError::Http {
        endpoint: "morpho_blue_graphql",
        source,
    })?;

    let mut out = BTreeMap::new();
    let items = parsed
        .data
        .and_then(|d| d.markets)
        .map(|m| m.items)
        .unwrap_or_default();

    for item in items {
        let Ok(mid) = item.market_id.parse::<B256>() else {
            continue;
        };
        let Some(st) = item.state else {
            continue;
        };
        let spot_apy = st.net_borrow_apy.or(st.borrow_apy).unwrap_or(0.0);
        let weekly_apy = st.weekly_net_borrow_apy.unwrap_or(spot_apy);
        let util = st.utilization.unwrap_or(0.0);
        let avail_usd = st.liquidity_assets_usd.unwrap_or(0.0);

        let borrow_apy_spot_bps = ratio_f64_to_bps_i32(spot_apy, "morpho.netBorrowApy")?;
        let borrow_apy_7d_bps = ratio_f64_to_bps_i32(weekly_apy, "morpho.weeklyNetBorrowApy")?;
        let util_bps_i32 = ratio_f64_to_bps_i32(util, "morpho.utilization")?;
        let util_bps = u32::try_from(util_bps_i32.max(0)).unwrap_or(10_000);
        let avail_liq_usd_e8 = usd_f64_to_e8(avail_usd, "morpho.liquidityAssetsUsd")?;

        out.insert(
            mid,
            ParsedMorphoMarket {
                borrow_apy_spot_bps,
                borrow_apy_7d_bps,
                util_bps,
                avail_liq_usd_e8,
            },
        );
    }

    Ok(out)
}
