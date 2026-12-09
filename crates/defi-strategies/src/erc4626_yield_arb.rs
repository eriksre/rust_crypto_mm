//! Strategy #3 (`erc4626_yield_arb`): Ethereum Mainnet Structural Yield Engine.
//!
//! Combines two orthogonal, delay-tolerant Ethereum (`ChainId::Ethereum = 1`) yield engines:
//! - **Leg A (`strUSD` 7-Tranche Rolling Silo Cooldown Rotation):**
//!   - Hard-capped at `<= $20,000` (`2_000_000_000_000` `UsdE8`) total exposure across 7 distinct
//!     weekday cooldown slot wallets (`slot_idx = (ts / 86_400) % 7`, where `0=Thu..6=Wed`),
//!     setting explicit `from: Some(slot_wallet)` on EVERY Leg A tx so `cooldownShares()` on day
//!     `d` never resets `cooldownEnd` of an earlier active tranche.
//!   - Complete explicit 4-tx lifecycle state machine per slot:
//!     `Idle -> SwappingIn (USDC -> strUSD via KyberSwap router + min_out_guard on strUSD)
//!           -> PendingCooldown (cooldownShares on strUSD)
//!           -> CoolingDown (7d Silo lock)
//!           -> Unstaking (unstake(slot_wallet) + min_out_guard on trUSD, is_risk_reducing=true)
//!           -> SwappingOut (trUSD -> USDC + min_out_guard on USDC, is_risk_reducing=true)
//!           -> Idle`.
//!   - Accounts for **total 4-tx round-trip gas** before entering `SwappingIn`.
//!   - Hard credit/run circuit breakers halt NEW entries on `silo_ratio > 3500 bps` (`35%`),
//!     `trUSD_spot < $0.995`, `cooldownDuration > 604_800s`, `previewRedeem < convertToAssets`,
//!     or ANY downward tick in `convertToAssets` (`reportLoss` sticky latch), while ALWAYS
//!     continuing exits (`cooldownShares`, `unstake`, `SwappingOut`) so principal is never stranded.
//! - **Leg B (Honest 1x Unlevered Clean Pendle v2 PT Fixed-Yield Carry & Real Morpho Monitoring):**
//!   - Hard-blocks `apyUSD`, `apxUSD`, `USD3`, any underlying with `peg_deviation_bps > 50`,
//!     any market with `days_to_expiry < 21`, and any snapshot whose `morpho_market_id` fails
//!     `compute_morpho_market_id(params)`.
//!   - Derives implied yield **directly from the tradable Pendle SDK swap quote**
//!     (`pt_quote_implied_apy_bps_floor`) and rejects markets where the quote APY disagrees with
//!     API `implied_apy_bps` by `> 100 bps`.
//!   - Operates at **honest 1x unlevered** fixed-yield carry (`debt_loan_raw = 0`, zero fake 6x
//!     leverage) with explicit post-maturity PT redemption (`redeemPyToToken`, `is_risk_reducing=true`).
//!   - If an existing on-chain Morpho Blue position is reconciled via Multicall3 `position()` +
//!     `market()`, monitors kink utilization (`>= 9150 bps`) and spot carry (`< 30 bps`) and emits
//!     honest `is_risk_reducing = true` (`expected_gross_profit_usd_e8 = 0`) `repay` +
//!     `withdrawCollateral` that converges cleanly to zero debt.
//! - **Mandatory MEV & Outcome Hygiene:** Every emitted Ethereum [`DefiTxIntent`] sets explicit
//!   `from`, `intent_id`, `broadcast_mode = BroadcastMode::MevProtectOnly`, and guards the actual
//!   output token of THAT transaction. `on_tx_outcome` matches strictly by `intent_id`.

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
    DecodedMorphoMarket, DecodedMorphoPosition, FLASHBOTS_PROTECT_RPC_URL, IMorphoBlue,
    MORPHO_BLUE_ETH, PENDLE_ROUTER_V4_ETH, SECONDS_PER_DAY, STRUSD_HARD_EXPOSURE_CAP_USD_E8,
    STRUSD_MAX_COOLDOWN_DURATION_S, STRUSD_SILO, STRUSD_VAULT, TRUSD_TOKEN, USDC_ETH,
    VERIFIED_CLEAN_PENDLE_MARKETS, WETH_ETH, compute_morpho_market_id, compute_pt_min_out_raw,
    cycle_gross_bps_floor, decode_morpho_market, decode_morpho_position, decode_multicall3_u256,
    decode_pendle_market_tokens, decode_strusd_cooldown_duration, decode_strusd_cooldowns,
    decode_strusd_u256, encode_morpho_market, encode_morpho_position, encode_morpho_repay,
    encode_morpho_withdraw_collateral, encode_multicall3_get_basefee,
    encode_multicall3_get_block_timestamp, encode_pendle_market_read_tokens,
    encode_pendle_redeem_py_to_token, encode_pendle_swap_exact_token_for_pt,
    encode_strusd_convert_to_assets, encode_strusd_cooldown_duration,
    encode_strusd_cooldown_shares, encode_strusd_cooldowns, encode_strusd_preview_redeem,
    encode_strusd_remaining_daily_loss, encode_strusd_total_assets, encode_strusd_unstake,
    holding_carry_cost_bps_ceil, is_hard_blocked_market, morpho_utilization_bps_ceil,
    peg_deviation_bps_ceil, pendle_net_fixed_apy_bps,
    pendle_unlevered_holding_gross_profit_usd_e8_floor, pt_entry_price_in_loan_e8_ceil,
    pt_quote_implied_apy_bps_floor, silo_ratio_bps_ceil,
};
use mm_defi_evm::protocols::lending::morpho_borrow_shares_to_assets_up;
use mm_defi_evm::{IERC20, MULTICALL3_ADDRESS, calculate_tx_gas_cost_usd_e8};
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

/// Hard upper bound on tracked in-flight intents awaiting [`TxOutcome`] (bounded-map invariant).
const MAX_PENDING_INTENTS: usize = 128;

/// 1.0 share in 18-decimal ERC-4626 units (`10^18`).
const ONE_E18: u128 = 1_000_000_000_000_000_000;

/// Multicall3 read tags used by [`Erc4626YieldArb::state_read_specs`].
const TAG_STRUSD_CONVERT_TO_ASSETS: u32 = 1;
const TAG_STRUSD_PREVIEW_REDEEM: u32 = 2;
const TAG_STRUSD_COOLDOWN_DURATION: u32 = 3;
const TAG_STRUSD_TOTAL_ASSETS: u32 = 4;
const TAG_STRUSD_REMAINING_DAILY_LOSS: u32 = 5;
const TAG_SILO_TRUSD_BALANCE: u32 = 6;
const TAG_SLOT_COOLDOWN_BASE: u32 = 10; // tags 10..=16 for weekday slots 0..6 (0=Thu..6=Wed)
const TAG_MORPHO_MARKET_BASE: u32 = 100; // tags 100.. for verified Morpho markets
const TAG_MORPHO_POSITION_BASE: u32 = 120; // tags 120.. for main_wallet Morpho positions
const TAG_PENDLE_TOKENS_BASE: u32 = 140; // tags 140.. for IPendleMarket::readTokens()
const TAG_UNDERLYING_NAV_BASE: u32 = 160; // tags 160.. for underlying ERC-4626 convertToAssets(1e18)
const TAG_MULTICALL_BASEFEE: u32 = 200;
const TAG_MULTICALL_TIMESTAMP: u32 = 201;

// ── Configuration ────────────────────────────────────────────────────────────────────────────

/// YAML-serializable configuration for [`Erc4626YieldArb`] (zero secrets!).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Erc4626YieldArbConfig {
    /// Main receiver/collateral owner EOA on Ethereum Mainnet (used as `from` on all Leg B txs).
    #[serde(default = "default_main_wallet")]
    pub main_wallet: Address,
    /// 7 distinct weekday cooldown slot addresses (`slot_idx = (ts / 86_400) % 7`, where
    /// `0=Thu, 1=Fri, 2=Sat, 3=Sun, 4=Mon, 5=Tue, 6=Wed`) used as `from` on every Leg A tx so
    /// calling `cooldownShares()` on day `d` never resets `cooldownEnd` of another active tranche.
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
    /// Risk-free opportunity cost APY in bps for 7d lock and 1x PT excess-yield comparison (default `450` = 4.50%).
    #[serde(default = "default_opportunity_carry_apy_bps")]
    pub opportunity_carry_apy_bps: u32,

    // ── Leg B: Honest 1x Unlevered Pendle v2 PT Carry & Real Morpho Monitoring ──
    /// Maximum total equity allocated across clean Pendle PT carry positions (default `$30,000`).
    #[serde(default = "default_pendle_max_total_equity_usd_e8")]
    pub pendle_max_total_equity_usd_e8: i128,
    /// Target equity clip per clean Pendle PT market (default `$2,500`).
    #[serde(default = "default_pendle_equity_clip_usd_e8")]
    pub pendle_equity_clip_usd_e8: i128,
    /// Maximum underlying peg deviation from fair NAV in bps (default `50` = 0.50%).
    #[serde(default = "default_max_peg_deviation_bps")]
    pub max_peg_deviation_bps: u32,
    /// Minimum days to Pendle PT maturity required for new entry (default `21`).
    #[serde(default = "default_min_days_to_expiry")]
    pub min_days_to_expiry: u64,
    /// Maximum allowed divergence between quote-derived implied APY and Pendle API `implied_apy_bps`
    /// in bps (default `100` = 1.00%).
    #[serde(default = "default_max_implied_apy_divergence_bps")]
    pub max_implied_apy_divergence_bps: u32,
    /// Minimum 1x unlevered excess fixed yield above `opportunity_carry_apy_bps` after annualized
    /// entry slippage, in bps (default `120`).
    #[serde(default = "default_min_net_unlevered_carry_bps")]
    pub min_net_unlevered_carry_bps: i32,
    /// Maximum Morpho Blue utilization in bps allowed for new entry (default `8950` = 89.5%).
    #[serde(default = "default_max_entry_morpho_util_bps")]
    pub max_entry_morpho_util_bps: u32,
    /// Kink auto-deleverage trigger for real reconciled Morpho positions: util >= `9150` bps.
    #[serde(default = "default_deleverage_morpho_util_bps")]
    pub deleverage_morpho_util_bps: u32,
    /// Kink auto-deleverage trigger for real reconciled Morpho positions: spot carry < `30` bps.
    #[serde(default = "default_deleverage_min_spot_carry_bps")]
    pub deleverage_min_spot_carry_bps: i32,
    /// Fraction of real open Morpho debt/collateral unwound per auto-deleverage step (default `5000` = 50%).
    #[serde(default = "default_deleverage_fraction_bps")]
    pub deleverage_fraction_bps: u32,
    /// Debt dust floor (`UsdE8`): if remaining debt after partial deleverage would fall below this
    /// threshold, unwind 100% cleanly in one step so deleveraging converges (default `$50`).
    #[serde(default = "default_deleverage_dust_usd_e8")]
    pub deleverage_dust_usd_e8: i128,
    /// Minimum available Morpho Blue liquidity in `UsdE8` (default `$25,000`).
    #[serde(default = "default_min_morpho_avail_liq_usd_e8")]
    pub min_morpho_avail_liq_usd_e8: i128,
    /// Conservative holding horizon in days used when estimating 1x expected profit for Gate 4.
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
    /// Base-fee headroom multiplier in bps when computing `max_fee_per_gas` (default `20_000` = 2.0x
    /// so txs survive EIP-1559 fee spikes over a 10-block validity window).
    #[serde(default = "default_max_fee_headroom_bps")]
    pub max_fee_headroom_bps: u32,
    /// Gas limit for Leg A Step 1 `USDC -> strUSD` swap (default `260_000`).
    #[serde(default = "default_strusd_buy_swap_gas_limit")]
    pub strusd_buy_swap_gas_limit: u64,
    /// Gas limit for Leg A Step 2 `strUSD::cooldownShares` tx (default `240_000`).
    #[serde(default = "default_strusd_cooldown_gas_limit")]
    pub strusd_cooldown_gas_limit: u64,
    /// Gas limit for Leg A Step 3 `strUSD::unstake` claim tx (default `160_000`).
    #[serde(default = "default_strusd_unstake_gas_limit")]
    pub strusd_unstake_gas_limit: u64,
    /// Gas limit for Leg A Step 4 `trUSD -> USDC` exit swap (default `240_000`).
    #[serde(default = "default_strusd_sell_swap_gas_limit")]
    pub strusd_sell_swap_gas_limit: u64,
    /// Gas limit for Leg B 1x unlevered Pendle `swapExactTokenForPt` entry tx (default `420_000`).
    #[serde(default = "default_pendle_entry_gas_limit")]
    pub pendle_entry_gas_limit: u64,
    /// Gas limit for Leg B post-maturity Pendle `redeemPyToToken` tx (default `320_000`).
    #[serde(default = "default_pendle_redeem_gas_limit")]
    pub pendle_redeem_gas_limit: u64,
    /// Gas limit for Morpho `repay` / `withdrawCollateral` deleverage tx (default `260_000`).
    #[serde(default = "default_morpho_deleverage_gas_limit")]
    pub morpho_deleverage_gas_limit: u64,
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
const fn default_max_implied_apy_divergence_bps() -> u32 {
    100 // 1.00% max quote vs API implied APY disagreement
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
const fn default_deleverage_dust_usd_e8() -> i128 {
    5_000_000_000 // $50.00 dust sweep threshold so deleverage converges cleanly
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
    20_000 // 2.0x base-fee headroom across 10-block validity window
}
const fn default_strusd_buy_swap_gas_limit() -> u64 {
    260_000
}
const fn default_strusd_cooldown_gas_limit() -> u64 {
    240_000
}
const fn default_strusd_unstake_gas_limit() -> u64 {
    160_000
}
const fn default_strusd_sell_swap_gas_limit() -> u64 {
    240_000
}
const fn default_pendle_entry_gas_limit() -> u64 {
    420_000
}
const fn default_pendle_redeem_gas_limit() -> u64 {
    320_000
}
const fn default_morpho_deleverage_gas_limit() -> u64 {
    260_000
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
            max_implied_apy_divergence_bps: default_max_implied_apy_divergence_bps(),
            min_net_unlevered_carry_bps: default_min_net_unlevered_carry_bps(),
            max_entry_morpho_util_bps: default_max_entry_morpho_util_bps(),
            deleverage_morpho_util_bps: default_deleverage_morpho_util_bps(),
            deleverage_min_spot_carry_bps: default_deleverage_min_spot_carry_bps(),
            deleverage_fraction_bps: default_deleverage_fraction_bps(),
            deleverage_dust_usd_e8: default_deleverage_dust_usd_e8(),
            min_morpho_avail_liq_usd_e8: default_min_morpho_avail_liq_usd_e8(),
            profit_horizon_days: default_profit_horizon_days(),
            max_slippage_bps: default_max_slippage_bps(),
            max_valid_blocks_ahead: default_max_valid_blocks_ahead(),
            priority_fee_wei: default_priority_fee_wei(),
            max_fee_headroom_bps: default_max_fee_headroom_bps(),
            strusd_buy_swap_gas_limit: default_strusd_buy_swap_gas_limit(),
            strusd_cooldown_gas_limit: default_strusd_cooldown_gas_limit(),
            strusd_unstake_gas_limit: default_strusd_unstake_gas_limit(),
            strusd_sell_swap_gas_limit: default_strusd_sell_swap_gas_limit(),
            pendle_entry_gas_limit: default_pendle_entry_gas_limit(),
            pendle_redeem_gas_limit: default_pendle_redeem_gas_limit(),
            morpho_deleverage_gas_limit: default_morpho_deleverage_gas_limit(),
        }
    }
}

impl Erc4626YieldArbConfig {
    /// Validates hard operator and protocol invariants at startup.
    pub fn validate(&self) -> Result<(), String> {
        if self.main_wallet == Address::ZERO {
            return Err("main_wallet must be non-zero".into());
        }
        if self.main_wallet_key_env.trim().is_empty() {
            return Err("main_wallet_key_env must be non-empty".into());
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
            if self.slot_wallet_key_envs[idx].trim().is_empty() {
                return Err(format!("slot_wallet_key_envs[{idx}] must be non-empty"));
            }
        }
        if !self.mev_protect_rpc_url.starts_with("https://") {
            return Err(
                "mev_protect_rpc_url must be an https:// endpoint (e.g. https://rpc.flashbots.net)"
                    .into(),
            );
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
            return Err(
                "strusd_tranche_size_usd_e8 must be in 1..=strusd_max_total_exposure_usd_e8".into(),
            );
        }
        if self.strusd_min_tranche_usd_e8 <= 0
            || self.strusd_min_tranche_usd_e8 > self.strusd_tranche_size_usd_e8
        {
            return Err(
                "strusd_min_tranche_usd_e8 must be in 1..=strusd_tranche_size_usd_e8".into(),
            );
        }
        if self.max_cooldown_duration_s > STRUSD_MAX_COOLDOWN_DURATION_S {
            return Err(format!(
                "max_cooldown_duration_s ({}) exceeds hard 7-day ceiling ({STRUSD_MAX_COOLDOWN_DURATION_S}s)",
                self.max_cooldown_duration_s
            ));
        }
        if self.max_entry_morpho_util_bps >= self.deleverage_morpho_util_bps {
            return Err(
                "max_entry_morpho_util_bps must be strictly less than deleverage_morpho_util_bps"
                    .into(),
            );
        }
        if self.deleverage_fraction_bps == 0 || self.deleverage_fraction_bps > 10_000 {
            return Err("deleverage_fraction_bps must be in 1..=10_000".into());
        }
        if self.deleverage_dust_usd_e8 < 0 {
            return Err("deleverage_dust_usd_e8 must be >= 0".into());
        }
        if self.max_implied_apy_divergence_bps > 1_000 {
            return Err("max_implied_apy_divergence_bps must be <= 1000".into());
        }
        if self.max_slippage_bps > 1_000 {
            return Err("max_slippage_bps must be <= 1000".into());
        }
        if self.max_fee_headroom_bps < 10_000 {
            return Err("max_fee_headroom_bps must be >= 10_000 (1.0x)".into());
        }
        Ok(())
    }

    /// Returns the total Ethereum gas limit across all 4 Leg A round-trip transactions:
    /// `SwappingIn (buy) + PendingCooldown (cooldownShares) + Unstaking (unstake) + SwappingOut (sell)`.
    pub fn strusd_round_trip_gas_limit(&self) -> u64 {
        self.strusd_buy_swap_gas_limit
            .saturating_add(self.strusd_cooldown_gas_limit)
            .saturating_add(self.strusd_unstake_gas_limit)
            .saturating_add(self.strusd_sell_swap_gas_limit)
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

/// Normalized integer snapshot of `strUSD` vault state + real secondary DEX cycle quotes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StrUsdSnapshot {
    pub convert_to_assets_e18: U256,
    pub preview_redeem_e18: U256,
    pub cooldown_duration_s: u64,
    pub total_assets_raw: U256,
    pub silo_trusd_raw: U256,
    pub remaining_daily_loss_raw: U256,
    /// Real secondary spot price of `trUSD` in USD (`1e-8`, derived from live `trUSD -> USDC` quote).
    pub trusd_spot_usd_e8: i64,
    /// Real ETH/USD price (`1e-8`, derived from live `WETH -> USDC` quote) for exact EIP-1559 gas costing.
    pub eth_usd_e8: i64,
    /// Quoted USDC input clip in 6-dec raw units (e.g. `$2,500` = `2_500_000_000`).
    pub quote_in_usdc_raw: U256,
    /// Real secondary DEX `strUSD` shares received for `quote_in_usdc_raw` (18-dec raw units).
    pub quote_out_strusd_raw: U256,
    /// `trUSD` raw input amount quoted for `trUSD -> USDC` exit (18-dec raw units).
    pub quote_sell_trusd_in_raw: U256,
    /// Real secondary DEX USDC received for `quote_sell_trusd_in_raw` (6-dec raw units).
    pub quote_exit_usdc_raw: U256,
    /// Aggregator router address for Leg A Step 1 `USDC -> strUSD` swap.
    pub buy_router: Address,
    /// Encoded router calldata for Leg A Step 1 `USDC -> strUSD` swap.
    pub buy_calldata: Bytes,
    /// Aggregator router address for Leg A Step 4 `trUSD -> USDC` exit swap.
    pub sell_router: Address,
    /// Encoded router calldata for Leg A Step 4 `trUSD -> USDC` exit swap.
    pub sell_calldata: Bytes,
    /// Optional on-chain `cooldowns(slot_wallet)` sync items.
    #[serde(default)]
    pub slot_cooldowns: Vec<SlotCooldownSnapshot>,
}

/// Normalized integer snapshot of one Pendle v2 PT <-> Ethereum Morpho Blue market.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendleMorphoMarketSnapshot {
    pub label: String,
    pub pendle_market: Address,
    pub pt_token: TokenMeta,
    pub loan_token: TokenMeta,
    pub underlying_symbol: String,
    pub underlying_address: Address,
    /// Real secondary spot price of the underlying token (`1e-8` USD).
    pub underlying_spot_usd_e8: i64,
    /// Real fair on-chain NAV / par price of the underlying token (`1e-8` USD; e.g. `convertToAssets`
    /// NAV for yield-bearing ERC-4626 stables like `reUSD`/`fxSAVE`/`siUSD`).
    pub underlying_fair_nav_usd_e8: i64,
    pub expiry_ts_s: u64,
    /// Pendle API reported `impliedApy` in integer bps (cross-checked against quote-derived APY!).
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
    /// Real Pendle SDK quoted PT output amount (in `pt_token.decimals` raw units — handles 6-dec & 18-dec PTs!).
    pub sdk_quote_pt_out_raw: U256,
    /// Real ETH/USD price (`1e-8`) for exact gas costing.
    pub eth_usd_e8: i64,
    /// Optional Pendle YT address (from `IPendleMarket::readTokens()`) used for post-maturity redemption.
    #[serde(default)]
    pub yt_token: Option<Address>,
    /// Optional Pendle SDK swap router target (defaults to `PENDLE_ROUTER_V4_ETH`).
    #[serde(default)]
    pub pendle_swap_router: Option<Address>,
    /// Optional Pendle SDK pre-built swap calldata (`loan_token -> pt_token`).
    #[serde(default)]
    pub pendle_swap_calldata: Option<Bytes>,
    /// Optional Pendle SDK redeem router target (defaults to `PENDLE_ROUTER_V4_ETH`).
    #[serde(default)]
    pub pendle_redeem_router: Option<Address>,
    /// Optional Pendle SDK pre-built post-maturity redeem calldata (`pt_token -> loan_token`).
    #[serde(default)]
    pub pendle_redeem_calldata: Option<Bytes>,
    /// Optional reconciled on-chain Morpho collateral (PT raw units, strictly from `position()`).
    #[serde(default)]
    pub open_collateral_pt_raw: Option<U256>,
    /// Optional reconciled on-chain Morpho borrow debt (loan-token raw units, strictly from `position()`).
    #[serde(default)]
    pub open_debt_loan_raw: Option<U256>,
    /// Optional reconciled on-chain Morpho `borrowShares` (for exact dust-free full share repayment).
    #[serde(default)]
    pub open_borrow_shares: Option<u128>,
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
    MorphoMarketIdMismatch {
        expected: B256,
        got: B256,
    },
    InvalidTokenMeta,
    UnderlyingDepegged {
        deviation_bps: u32,
        max_bps: u32,
    },
    ExpiryTooShort {
        days_to_expiry: u64,
        min_days: u64,
    },
    QuoteImpliedApyMismatch {
        quote_apy_bps: i32,
        api_apy_bps: i32,
        max_diff_bps: u32,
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

/// Complete multi-step per-weekday cooldown slot state machine (`slot_idx = (ts / 86_400) % 7`,
/// where `0=Thu..6=Wed`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StrUsdSlotState {
    Idle,
    /// Step 1: `USDC -> strUSD` swap tx is in flight from `wallet`.
    SwappingIn {
        wallet: Address,
        pending_intent_id: u64,
        usdc_in_raw: U256,
        expected_strusd_raw: U256,
        expected_trusd_raw: U256,
        notional_usd_e8: UsdE8,
        cooldown_duration_s: u64,
        entered_block: u64,
    },
    /// Step 2: `USDC -> strUSD` confirmed; `wallet` holds `shares_raw` `strUSD` and must call
    /// `cooldownShares(shares_raw)`. `pending_intent_id = Some(id)` while tx is in flight.
    PendingCooldown {
        wallet: Address,
        pending_intent_id: Option<u64>,
        shares_raw: U256,
        expected_trusd_raw: U256,
        notional_usd_e8: UsdE8,
        cooldown_duration_s: u64,
        entered_block: u64,
    },
    /// Step 3: `cooldownShares` confirmed; `trusd_locked_raw` is cooling down in the Silo.
    CoolingDown {
        wallet: Address,
        shares_raw: U256,
        trusd_locked_raw: U256,
        notional_usd_e8: UsdE8,
        cooldown_end_ts_s: u64,
        entered_block: u64,
    },
    /// Step 4: Cooldown matured; `unstake(wallet)` tx is in flight from `wallet`.
    Unstaking {
        wallet: Address,
        pending_intent_id: u64,
        trusd_locked_raw: U256,
        notional_usd_e8: UsdE8,
        cooldown_end_ts_s: u64,
        entered_block: u64,
    },
    /// Step 5: `unstake(wallet)` confirmed; `wallet` holds `trusd_amount_raw` `trUSD` and must
    /// swap `trUSD -> USDC` to return to `Idle`.
    SwappingOut {
        wallet: Address,
        pending_intent_id: Option<u64>,
        trusd_amount_raw: U256,
        notional_usd_e8: UsdE8,
    },
}

/// Tracked open Leg B Pendle PT position (honest 1x unlevered PT carry, PLUS optional real
/// on-chain Morpho Blue collateral/debt reconciled strictly from `position()`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrackedPendlePosition {
    pub label: String,
    pub pendle_market: Address,
    pub morpho_market_id: B256,
    pub pt_token: TokenMeta,
    pub loan_token: TokenMeta,
    pub underlying_address: Address,
    pub yt_token: Option<Address>,
    pub expiry_ts_s: u64,
    /// Unencumbered PT held directly in `main_wallet` (1x unlevered carry; redeemed at maturity).
    pub pt_balance_raw: U256,
    /// Reconciled on-chain Morpho Blue collateral PT (`0` for 1x unlevered positions!).
    pub morpho_collateral_pt_raw: U256,
    /// Reconciled on-chain Morpho Blue borrow debt in loan units (`0` for 1x unlevered positions!).
    pub debt_loan_raw: U256,
    /// Reconciled on-chain Morpho Blue `borrowShares` (`0` for 1x unlevered positions!).
    pub borrow_shares: u128,
    pub equity_usd_e8: UsdE8,
    pub entry_in_flight_intent_id: Option<u64>,
    pub redeem_in_flight_intent_id: Option<u64>,
    pub repay_in_flight_intent_id: Option<u64>,
    pub withdraw_in_flight_intent_id: Option<u64>,
}

/// Exact mapping from strategy-assigned `intent_id` to the pending slot or Leg B transition.
#[derive(Debug, Clone, PartialEq, Eq)]
enum PendingIntentAction {
    StrUsdBuy {
        slot_idx: usize,
    },
    StrUsdCooldown {
        slot_idx: usize,
        cooldown_end_ts_s: u64,
    },
    StrUsdUnstake {
        slot_idx: usize,
    },
    StrUsdSell {
        slot_idx: usize,
    },
    PendleEntry {
        market_id: B256,
    },
    PendleRedeem {
        market_id: B256,
    },
    MorphoRepay {
        market_id: B256,
        repay_raw: U256,
        repay_shares: u128,
    },
    MorphoWithdrawCollateral {
        market_id: B256,
        withdraw_pt_raw: U256,
    },
}

/// Explicit observability counters exposed by [`Erc4626YieldArb`] (zero silent drops).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Erc4626Telemetry {
    pub events_processed: u64,
    pub parse_errors: u64,
    pub strusd_buy_swaps_emitted: u64,
    pub strusd_cooldowns_emitted: u64,
    pub strusd_unstakes_emitted: u64,
    pub strusd_sell_swaps_emitted: u64,
    pub strusd_slot_busy_skips: u64,
    pub strusd_cap_skips: u64,
    pub strusd_breaker_trips: u64,
    pub pendle_entries_emitted: u64,
    pub pendle_redemptions_emitted: u64,
    pub pendle_deleveraging_steps_emitted: u64,
    pub pendle_rejections: u64,
    pub unmatched_outcomes_ignored: u64,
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
    next_intent_id: u64,
    pending_intents: BTreeMap<u64, PendingIntentAction>,
    slots: [StrUsdSlotState; 7],
    high_water_convert_to_assets_e18: Option<U256>,
    strusd_loss_latched: bool,
    last_strusd_breaker: Option<StrUsdBreakerReason>,
    pendle_positions: BTreeMap<B256, TrackedPendlePosition>,
    last_pendle_rejections: BTreeMap<String, PendleRejectReason>,
    telemetry: Erc4626Telemetry,
    last_raw_strusd: PartialMulticallStrUsd,
    morpho_util_by_market: BTreeMap<B256, u32>,
    raw_morpho_markets: BTreeMap<B256, DecodedMorphoMarket>,
    raw_morpho_positions: BTreeMap<B256, DecodedMorphoPosition>,
    last_observed_eth_usd_e8: Option<i64>,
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
            next_intent_id: 1,
            pending_intents: BTreeMap::new(),
            slots: std::array::from_fn(|_| StrUsdSlotState::Idle),
            high_water_convert_to_assets_e18: None,
            strusd_loss_latched: false,
            last_strusd_breaker: None,
            pendle_positions: BTreeMap::new(),
            last_pendle_rejections: BTreeMap::new(),
            telemetry: Erc4626Telemetry::default(),
            last_raw_strusd: PartialMulticallStrUsd::default(),
            morpho_util_by_market: BTreeMap::new(),
            raw_morpho_markets: BTreeMap::new(),
            raw_morpho_positions: BTreeMap::new(),
            last_observed_eth_usd_e8: None,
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

    pub fn pending_intent_count(&self) -> usize {
        self.pending_intents.len()
    }

    /// Deterministic weekday slot index (`0..6`) for Unix timestamp `ts_s`:
    /// `slot_idx = (ts_s / 86_400) % 7` where `0=Thu, 1=Fri, 2=Sat, 3=Sun, 4=Mon, 5=Tue, 6=Wed`.
    #[inline]
    pub const fn slot_index_for_timestamp(ts_s: u64) -> usize {
        ((ts_s / SECONDS_PER_DAY) % 7) as usize
    }

    /// Total active `strUSD` notional across all 7 rolling slots (`UsdE8`), including in-flight
    /// buys, pending cooldowns, active cooldowns, in-flight unstakes, and pending sell swaps.
    pub fn active_strusd_exposure_usd_e8(&self) -> UsdE8 {
        let mut total: i128 = 0;
        for slot in &self.slots {
            let notional = match slot {
                StrUsdSlotState::Idle => 0,
                StrUsdSlotState::SwappingIn { notional_usd_e8, .. }
                | StrUsdSlotState::PendingCooldown { notional_usd_e8, .. }
                | StrUsdSlotState::CoolingDown { notional_usd_e8, .. }
                | StrUsdSlotState::Unstaking { notional_usd_e8, .. }
                | StrUsdSlotState::SwappingOut { notional_usd_e8, .. } => notional_usd_e8.0,
            };
            total = total.saturating_add(notional);
        }
        UsdE8(total)
    }

    /// Total active Pendle PT equity across tracked positions (`UsdE8`).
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

    fn try_alloc_intent(&mut self, action: PendingIntentAction) -> Option<u64> {
        if self.pending_intents.len() >= MAX_PENDING_INTENTS {
            warn!(
                strategy = self.id(),
                pending = self.pending_intents.len(),
                "pending intent map at capacity; refusing to emit additional intent"
            );
            return None;
        }
        let id = self.next_intent_id;
        self.next_intent_id = self.next_intent_id.saturating_add(1).max(1);
        self.pending_intents.insert(id, action);
        Some(id)
    }

    // ── Internal Leg A (`strUSD`) Evaluation ────────────────────────────────────────────────

    fn evaluate_strusd(
        &mut self,
        event: &DefiEvent,
        snap: &StrUsdSnapshot,
        out: &mut Vec<DefiIntent>,
    ) {
        if snap.eth_usd_e8 <= 0 || snap.trusd_spot_usd_e8 <= 0 {
            self.telemetry.parse_errors += 1;
            return;
        }
        self.last_observed_eth_usd_e8 = Some(snap.eth_usd_e8);

        // 1. Sync optional on-chain `cooldowns(slot_wallet)` views safely.
        //    CRITICAL: NEVER reset a slot to `Idle` on a zero-balance read while an entry swap,
        //    cooldown tx, unstake tx, or exit swap is in-flight (or within 2 blocks of cooldown entry).
        for sc in &snap.slot_cooldowns {
            let idx = sc.slot_index as usize;
            if idx >= 7 {
                self.telemetry.parse_errors += 1;
                continue;
            }
            if sc.underlying_amount_raw.is_zero() {
                if let StrUsdSlotState::CoolingDown {
                    entered_block,
                    cooldown_end_ts_s,
                    ..
                } = &self.slots[idx]
                    && event.block_number > entered_block.saturating_add(2)
                    && event.block_timestamp_s >= *cooldown_end_ts_s
                {
                    self.slots[idx] = StrUsdSlotState::Idle;
                }
            } else if matches!(self.slots[idx], StrUsdSlotState::Idle) {
                let Ok(notional) =
                    RawAmount(sc.underlying_amount_raw).to_usd_e8_ceil(18, snap.trusd_spot_usd_e8)
                else {
                    self.telemetry.parse_errors += 1;
                    continue;
                };
                self.slots[idx] = StrUsdSlotState::CoolingDown {
                    wallet: self.cfg.slot_wallets[idx],
                    shares_raw: U256::ZERO,
                    trusd_locked_raw: sc.underlying_amount_raw,
                    notional_usd_e8: notional,
                    cooldown_end_ts_s: sc.cooldown_end_s,
                    entered_block: event.block_number,
                };
            }
        }

        // 2. Always advance existing slots through exit lifecycle FIRST (PendingCooldown ->
        //    CoolingDown -> Unstaking -> SwappingOut -> Idle) — even if a credit breaker trips,
        //    we MUST NEVER strand principal already in `strUSD`, the Silo, or `trUSD`!
        self.emit_pending_strusd_cooldowns(event, snap.eth_usd_e8, out);
        self.emit_mature_strusd_unstakes(event, snap.eth_usd_e8, out);
        self.emit_pending_strusd_sell_swaps(event, snap, out);

        // 3. Evaluate ALL 5 hard credit/run circuit breakers before any new entry.
        if let Some(reason) = self.check_strusd_breakers(snap) {
            self.telemetry.strusd_breaker_trips += 1;
            self.last_strusd_breaker = Some(reason);
            return;
        }
        self.last_strusd_breaker = None;

        // 4. Deterministic weekday slot assignment (`slot_idx = (ts / 86_400) % 7`, `0=Thu..6=Wed`).
        let slot_idx = Self::slot_index_for_timestamp(event.block_timestamp_s);

        // Never enter an occupied slot (prevents `cooldownEnd` resets and double-buys).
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

        // 6. Validate real secondary DEX buy & sell quotes + executable router calldata.
        if snap.quote_in_usdc_raw.is_zero()
            || snap.quote_out_strusd_raw.is_zero()
            || snap.quote_sell_trusd_in_raw.is_zero()
            || snap.quote_exit_usdc_raw.is_zero()
            || snap.buy_router == Address::ZERO
            || snap.buy_calldata.is_empty()
        {
            self.telemetry.parse_errors += 1;
            return;
        }

        // Scale USDC clip -> strUSD shares -> expected Silo trUSD -> expected exit USDC (all floor!).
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
        if expected_trusd_raw.is_zero() {
            return;
        }
        // Compute conservative exit USDC from the real `trUSD -> USDC` secondary quote.
        let Ok(expected_exit_usdc_raw) = mul_div_floor(
            snap.quote_exit_usdc_raw,
            expected_trusd_raw,
            snap.quote_sell_trusd_in_raw,
        ) else {
            self.telemetry.parse_errors += 1;
            return;
        };

        let Ok(gross_bps) = cycle_gross_bps_floor(tranche_usdc_raw.0, expected_exit_usdc_raw)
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

        // 7. Compute exact EIP-1559 gas for BOTH Step 1 (`buy_swap`) AND total 4-tx round-trip
        //    (`buy_swap + cooldownShares + unstake + sell_swap`), conservatively rounded UP!
        let Ok((max_fee, priority_fee, buy_gas_usd)) = self.compute_eth_gas(
            event.base_fee_wei,
            self.cfg.strusd_buy_swap_gas_limit,
            snap.eth_usd_e8,
        ) else {
            self.telemetry.parse_errors += 1;
            return;
        };
        let Ok((_, _, round_trip_gas_usd)) = self.compute_eth_gas(
            event.base_fee_wei,
            self.cfg.strusd_round_trip_gas_limit(),
            snap.eth_usd_e8,
        ) else {
            self.telemetry.parse_errors += 1;
            return;
        };

        // Expected gross USD profit for the entire cycle (conservative integer floor).
        let Ok(cycle_gross_profit_usd_e8) =
            tranche_notional_e8.scale_bps_floor(gross_bps.0 as u32)
        else {
            self.telemetry.parse_errors += 1;
            return;
        };
        // Must clear FULL 4-tx round-trip gas BEFORE entering!
        if cycle_gross_profit_usd_e8.0 <= round_trip_gas_usd.0 {
            return;
        }
        // Reserve the remaining 3 lifecycle legs' gas against expected_gross_profit so Gate 4
        // evaluates net profit AFTER ALL 4 round-trip transactions, while estimated_gas_cost_usd_e8
        // accurately reflects Step 1's single-tx gas for Gate 5 and realized gas burn!
        let follow_on_gas_usd_e8 = round_trip_gas_usd.0.saturating_sub(buy_gas_usd.0);
        let net_of_follow_on_gross_usd_e8 =
            UsdE8(cycle_gross_profit_usd_e8.0.saturating_sub(follow_on_gas_usd_e8));

        // Guard actual output token of Step 1 (`USDC -> strUSD`): `STRUSD_VAULT` shares!
        let Ok(min_strusd_out) =
            Bps((10_000u32.saturating_sub(self.cfg.max_slippage_bps)) as i32)
                .apply_floor(shares_raw)
        else {
            self.telemetry.parse_errors += 1;
            return;
        };
        if min_strusd_out.is_zero() {
            return;
        }

        let Some(intent_id) = self.try_alloc_intent(PendingIntentAction::StrUsdBuy { slot_idx })
        else {
            return;
        };

        let wallet = self.cfg.slot_wallets[slot_idx];
        out.push(DefiIntent::EvmTx(DefiTxIntent {
            intent_id,
            strategy_id: self.id().to_string(),
            from: Some(wallet),
            chain: ChainId::Ethereum,
            target_block: event.block_number,
            max_valid_block: event
                .block_number
                .saturating_add(self.cfg.max_valid_blocks_ahead),
            to: snap.buy_router,
            calldata: snap.buy_calldata.clone(),
            value_wei: Wei::ZERO,
            gas_limit: self.cfg.strusd_buy_swap_gas_limit,
            max_fee_per_gas: max_fee,
            max_priority_fee_per_gas: priority_fee,
            expected_gross_profit_usd_e8: net_of_follow_on_gross_usd_e8,
            estimated_gas_cost_usd_e8: buy_gas_usd,
            estimated_flash_fee_usd_e8: UsdE8::ZERO,
            notional_usd_e8: tranche_notional_e8,
            min_out_guard: Some((STRUSD_VAULT, RawAmount(min_strusd_out))),
            slippage_bps: Some(self.cfg.max_slippage_bps as i32),
            broadcast_mode: BroadcastMode::MevProtectOnly,
            involved_tokens: vec![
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
            ],
            approval_amount: None,
            is_inventory_expanding: true,
            is_risk_reducing: false,
            waive_eth_call_sim: false,
        }));

        self.slots[slot_idx] = StrUsdSlotState::SwappingIn {
            wallet,
            pending_intent_id: intent_id,
            usdc_in_raw: tranche_usdc_raw.0,
            expected_strusd_raw: shares_raw,
            expected_trusd_raw,
            notional_usd_e8: tranche_notional_e8,
            cooldown_duration_s: snap.cooldown_duration_s,
            entered_block: event.block_number,
        };
        self.telemetry.strusd_buy_swaps_emitted += 1;
    }

    fn emit_pending_strusd_cooldowns(
        &mut self,
        event: &DefiEvent,
        eth_usd_e8: i64,
        out: &mut Vec<DefiIntent>,
    ) {
        let Ok((max_fee, priority_fee, gas_usd)) = self.compute_eth_gas(
            event.base_fee_wei,
            self.cfg.strusd_cooldown_gas_limit,
            eth_usd_e8,
        ) else {
            return;
        };

        for idx in 0..7 {
            let ready = match &self.slots[idx] {
                StrUsdSlotState::PendingCooldown {
                    wallet,
                    pending_intent_id: None,
                    shares_raw,
                    notional_usd_e8,
                    cooldown_duration_s,
                    ..
                } if !shares_raw.is_zero() => Some((
                    *wallet,
                    *shares_raw,
                    *notional_usd_e8,
                    *cooldown_duration_s,
                )),
                _ => None,
            };

            if let Some((wallet, shares_raw, notional_usd_e8, cooldown_duration_s)) = ready {
                let cooldown_end_ts_s = event
                    .block_timestamp_s
                    .saturating_add(cooldown_duration_s);
                let Some(intent_id) = self.try_alloc_intent(PendingIntentAction::StrUsdCooldown {
                    slot_idx: idx,
                    cooldown_end_ts_s,
                }) else {
                    break;
                };

                let calldata = encode_strusd_cooldown_shares(shares_raw);
                out.push(DefiIntent::EvmTx(DefiTxIntent {
                    intent_id,
                    strategy_id: self.id().to_string(),
                    from: Some(wallet),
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
                    expected_gross_profit_usd_e8: UsdE8::ZERO,
                    estimated_gas_cost_usd_e8: gas_usd,
                    estimated_flash_fee_usd_e8: UsdE8::ZERO,
                    notional_usd_e8,
                    // `cooldownShares` burns strUSD and locks trUSD inside the Silo (wallet receives
                    // no ERC-20 transfer until `unstake`), so no wallet output token is guarded here.
                    min_out_guard: None,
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

                if let StrUsdSlotState::PendingCooldown {
                    pending_intent_id, ..
                } = &mut self.slots[idx]
                {
                    *pending_intent_id = Some(intent_id);
                }
                self.telemetry.strusd_cooldowns_emitted += 1;
            }
        }
    }

    fn emit_mature_strusd_unstakes(
        &mut self,
        event: &DefiEvent,
        eth_usd_e8: i64,
        out: &mut Vec<DefiIntent>,
    ) {
        let Ok((max_fee, priority_fee, gas_usd)) = self.compute_eth_gas(
            event.base_fee_wei,
            self.cfg.strusd_unstake_gas_limit,
            eth_usd_e8,
        ) else {
            return;
        };

        for idx in 0..7 {
            let mature = match &self.slots[idx] {
                StrUsdSlotState::CoolingDown {
                    wallet,
                    trusd_locked_raw,
                    notional_usd_e8,
                    cooldown_end_ts_s,
                    entered_block,
                    ..
                } if !trusd_locked_raw.is_zero()
                    && event.block_timestamp_s >= *cooldown_end_ts_s =>
                {
                    Some((
                        *wallet,
                        *trusd_locked_raw,
                        *notional_usd_e8,
                        *cooldown_end_ts_s,
                        *entered_block,
                    ))
                }
                _ => None,
            };

            if let Some((wallet, trusd_locked_raw, notional_usd_e8, cooldown_end_ts_s, entered_block)) =
                mature
            {
                let Some(intent_id) =
                    self.try_alloc_intent(PendingIntentAction::StrUsdUnstake { slot_idx: idx })
                else {
                    break;
                };

                // Receiver is `wallet` (`slot_addr`) so `slot_addr` receives `trUSD` directly
                // (`min_out_guard` guards `TRUSD_TOKEN` received by `from`) and executes Step 4.
                let calldata = encode_strusd_unstake(wallet);
                out.push(DefiIntent::EvmTx(DefiTxIntent {
                    intent_id,
                    strategy_id: self.id().to_string(),
                    from: Some(wallet),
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
                    expected_gross_profit_usd_e8: UsdE8::ZERO,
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

                self.slots[idx] = StrUsdSlotState::Unstaking {
                    wallet,
                    pending_intent_id: intent_id,
                    trusd_locked_raw,
                    notional_usd_e8,
                    cooldown_end_ts_s,
                    entered_block,
                };
                self.telemetry.strusd_unstakes_emitted += 1;
            }
        }
    }

    fn emit_pending_strusd_sell_swaps(
        &mut self,
        event: &DefiEvent,
        snap: &StrUsdSnapshot,
        out: &mut Vec<DefiIntent>,
    ) {
        if snap.sell_router == Address::ZERO
            || snap.sell_calldata.is_empty()
            || snap.quote_sell_trusd_in_raw.is_zero()
            || snap.quote_exit_usdc_raw.is_zero()
        {
            return;
        }
        let Ok((max_fee, priority_fee, gas_usd)) = self.compute_eth_gas(
            event.base_fee_wei,
            self.cfg.strusd_sell_swap_gas_limit,
            snap.eth_usd_e8,
        ) else {
            return;
        };

        for idx in 0..7 {
            let ready = match &self.slots[idx] {
                StrUsdSlotState::SwappingOut {
                    wallet,
                    pending_intent_id: None,
                    trusd_amount_raw,
                    notional_usd_e8,
                } if !trusd_amount_raw.is_zero() => {
                    Some((*wallet, *trusd_amount_raw, *notional_usd_e8))
                }
                _ => None,
            };

            if let Some((wallet, trusd_amount_raw, notional_usd_e8)) = ready {
                let Ok(expected_usdc_out) = mul_div_floor(
                    snap.quote_exit_usdc_raw,
                    trusd_amount_raw,
                    snap.quote_sell_trusd_in_raw,
                ) else {
                    self.telemetry.parse_errors += 1;
                    continue;
                };
                let Ok(min_usdc_out) =
                    Bps((10_000u32.saturating_sub(self.cfg.max_slippage_bps)) as i32)
                        .apply_floor(expected_usdc_out)
                else {
                    self.telemetry.parse_errors += 1;
                    continue;
                };
                if min_usdc_out.is_zero() {
                    continue;
                }

                let Some(intent_id) =
                    self.try_alloc_intent(PendingIntentAction::StrUsdSell { slot_idx: idx })
                else {
                    break;
                };

                out.push(DefiIntent::EvmTx(DefiTxIntent {
                    intent_id,
                    strategy_id: self.id().to_string(),
                    from: Some(wallet),
                    chain: ChainId::Ethereum,
                    target_block: event.block_number,
                    max_valid_block: event
                        .block_number
                        .saturating_add(self.cfg.max_valid_blocks_ahead),
                    to: snap.sell_router,
                    calldata: snap.sell_calldata.clone(),
                    value_wei: Wei::ZERO,
                    gas_limit: self.cfg.strusd_sell_swap_gas_limit,
                    max_fee_per_gas: max_fee,
                    max_priority_fee_per_gas: priority_fee,
                    expected_gross_profit_usd_e8: UsdE8::ZERO,
                    estimated_gas_cost_usd_e8: gas_usd,
                    estimated_flash_fee_usd_e8: UsdE8::ZERO,
                    notional_usd_e8,
                    min_out_guard: Some((USDC_ETH, RawAmount(min_usdc_out))),
                    slippage_bps: Some(self.cfg.max_slippage_bps as i32),
                    broadcast_mode: BroadcastMode::MevProtectOnly,
                    involved_tokens: vec![
                        TokenMeta {
                            chain: ChainId::Ethereum,
                            address: TRUSD_TOKEN,
                            decimals: 18,
                            is_fee_on_transfer: false,
                            is_rebasing: false,
                        },
                        TokenMeta {
                            chain: ChainId::Ethereum,
                            address: USDC_ETH,
                            decimals: 6,
                            is_fee_on_transfer: false,
                            is_rebasing: false,
                        },
                    ],
                    approval_amount: None,
                    is_inventory_expanding: false,
                    is_risk_reducing: true,
                    waive_eth_call_sim: false,
                }));

                if let StrUsdSlotState::SwappingOut {
                    pending_intent_id, ..
                } = &mut self.slots[idx]
                {
                    *pending_intent_id = Some(intent_id);
                }
                self.telemetry.strusd_sell_swaps_emitted += 1;
            }
        }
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

    // ── Internal Leg B (Honest 1x Unlevered Pendle v2 PT Carry & Morpho Monitoring) ─────────

    fn evaluate_pendle_morpho(
        &mut self,
        event: &DefiEvent,
        snap: &PendleMorphoMarketSnapshot,
        out: &mut Vec<DefiIntent>,
    ) {
        if snap.eth_usd_e8 <= 0 {
            self.telemetry.parse_errors += 1;
            return;
        }
        self.last_observed_eth_usd_e8 = Some(snap.eth_usd_e8);

        // 0. Hard-block `apyUSD` / `apxUSD` / `USD3` before any evaluation.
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

        // 1. Validate canonical Morpho Blue market ID (`keccak256(abi.encode(marketParams))`)
        //    BEFORE reconciling or interacting with ANY Morpho market!
        let market_params = build_morpho_params(snap);
        let computed_id = compute_morpho_market_id(&market_params);
        if computed_id != snap.morpho_market_id {
            self.record_pendle_rejection(
                &snap.label,
                PendleRejectReason::MorphoMarketIdMismatch {
                    expected: computed_id,
                    got: snap.morpho_market_id,
                },
            );
            return;
        }

        // 2. Reconcile real on-chain Morpho position strictly when reported from Multicall3 `position()`.
        //    NEVER fabricate Morpho debt!
        if let (Some(coll_raw), Some(debt_raw)) =
            (snap.open_collateral_pt_raw, snap.open_debt_loan_raw)
        {
            let borrow_shares = snap.open_borrow_shares.unwrap_or(0);
            if coll_raw.is_zero() && debt_raw.is_zero() {
                if let Some(pos) = self.pendle_positions.get_mut(&snap.morpho_market_id) {
                    pos.morpho_collateral_pt_raw = U256::ZERO;
                    pos.debt_loan_raw = U256::ZERO;
                    pos.borrow_shares = 0;
                    if pos.pt_balance_raw.is_zero() && pos.entry_in_flight_intent_id.is_none() {
                        self.pendle_positions.remove(&snap.morpho_market_id);
                    }
                }
            } else if self.pendle_positions.contains_key(&snap.morpho_market_id)
                || self.pendle_positions.len() < MAX_TRACKED_PENDLE_MARKETS
            {
                let coll_usd = RawAmount(coll_raw)
                    .to_usd_e8_floor(snap.pt_token.decimals, 100_000_000)
                    .unwrap_or(UsdE8::ZERO);
                let debt_usd = RawAmount(debt_raw)
                    .to_usd_e8_ceil(snap.loan_token.decimals, 100_000_000)
                    .unwrap_or(UsdE8::ZERO);
                let reconciled_equity = UsdE8(coll_usd.0.saturating_sub(debt_usd.0).max(0));
                self.pendle_positions
                    .entry(snap.morpho_market_id)
                    .and_modify(|p| {
                        p.morpho_collateral_pt_raw = coll_raw;
                        p.debt_loan_raw = debt_raw;
                        p.borrow_shares = borrow_shares;
                        if p.yt_token.is_none() {
                            p.yt_token = snap.yt_token;
                        }
                    })
                    .or_insert(TrackedPendlePosition {
                        label: snap.label.clone(),
                        pendle_market: snap.pendle_market,
                        morpho_market_id: snap.morpho_market_id,
                        pt_token: snap.pt_token,
                        loan_token: snap.loan_token,
                        underlying_address: snap.underlying_address,
                        yt_token: snap.yt_token,
                        expiry_ts_s: snap.expiry_ts_s,
                        pt_balance_raw: U256::ZERO,
                        morpho_collateral_pt_raw: coll_raw,
                        debt_loan_raw: debt_raw,
                        borrow_shares,
                        equity_usd_e8: reconciled_equity,
                        entry_in_flight_intent_id: None,
                        redeem_in_flight_intent_id: None,
                        repay_in_flight_intent_id: None,
                        withdraw_in_flight_intent_id: None,
                    });
            }
        }

        // 3. Check explicit PT post-maturity redemption FIRST for any matured position!
        self.emit_mature_pt_redemptions(event, snap.eth_usd_e8, Some(snap), out);

        // 4. Check Kink Auto-Deleverage for any REAL reconciled on-chain Morpho debt position.
        if self.maybe_emit_morpho_deleverage(event, snap, &market_params, out) {
            return;
        }

        // 5. Token metadata hygiene (`decimals <= 36`, no FoT, no rebasing).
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

        // 6. Underlying peg deviation check (`<= 50 bps`).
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

        // 7. Days-to-expiry guard (`>= 21` days).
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

        // 8. Validate tradable Pendle SDK quote & derive implied APY DIRECTLY from the quote!
        //    Reject if quote-derived APY disagrees with Pendle API `implied_apy_bps` by > 100 bps!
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
        let quote_implied_apy_bps = match pt_quote_implied_apy_bps_floor(
            RawAmount(snap.sdk_quote_loan_in_raw),
            snap.loan_token.decimals,
            RawAmount(snap.sdk_quote_pt_out_raw),
            snap.pt_token.decimals,
            seconds_to_expiry,
        ) {
            Ok(apy) => apy,
            Err(_) => {
                self.record_pendle_rejection(&snap.label, PendleRejectReason::NegativeOrZeroQuote);
                return;
            }
        };
        let apy_diff = (quote_implied_apy_bps as i64).abs_diff(snap.implied_apy_bps as i64);
        if apy_diff > self.cfg.max_implied_apy_divergence_bps as u64 {
            self.record_pendle_rejection(
                &snap.label,
                PendleRejectReason::QuoteImpliedApyMismatch {
                    quote_apy_bps: quote_implied_apy_bps,
                    api_apy_bps: snap.implied_apy_bps,
                    max_diff_bps: self.cfg.max_implied_apy_divergence_bps,
                },
            );
            return;
        }

        // 9. Market stress guards (Morpho utilization <= 8950 bps & liquidity floor).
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
        if snap.morpho_avail_liq_usd_e8 < self.cfg.min_morpho_avail_liq_usd_e8 {
            self.record_pendle_rejection(
                &snap.label,
                PendleRejectReason::InsufficientMorphoLiquidity,
            );
            return;
        }

        // 10. Honest 1x unlevered PT fixed yield after annualized swap slippage, derived STRICTLY
        //     from `quote_implied_apy_bps` (never API-only implied APY, never 6x leverage!).
        let net_fixed_apy_bps = match pendle_net_fixed_apy_bps(
            quote_implied_apy_bps,
            snap.entry_slippage_bps,
            seconds_to_expiry,
        ) {
            Ok(apy) => apy,
            Err(_) => {
                self.record_pendle_rejection(&snap.label, PendleRejectReason::NegativeOrZeroQuote);
                return;
            }
        };
        let excess_carry_bps =
            net_fixed_apy_bps.saturating_sub(self.cfg.opportunity_carry_apy_bps as i32);
        if excess_carry_bps < self.cfg.min_net_unlevered_carry_bps {
            self.record_pendle_rejection(
                &snap.label,
                PendleRejectReason::InsufficientNetCarry {
                    net_carry_bps: excess_carry_bps,
                    min_bps: self.cfg.min_net_unlevered_carry_bps,
                },
            );
            return;
        }

        // 11. Avoid duplicate entries & respect Pendle equity cap.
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

        let equity_usd_e8 = UsdE8(self.cfg.pendle_equity_clip_usd_e8);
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

        // Honest 1x unlevered holding-period fixed-yield profit over min(days_to_expiry, profit_horizon_days).
        let hold_seconds = days_to_expiry
            .min(self.cfg.profit_horizon_days)
            .saturating_mul(SECONDS_PER_DAY);
        let Ok(unlevered_gross_profit_usd_e8) = pendle_unlevered_holding_gross_profit_usd_e8_floor(
            equity_usd_e8,
            net_fixed_apy_bps,
            hold_seconds,
        ) else {
            self.telemetry.parse_errors += 1;
            return;
        };

        // Account for BOTH entry swap gas AND post-maturity redemption gas!
        let Ok((max_fee, priority_fee, entry_gas_usd)) = self.compute_eth_gas(
            event.base_fee_wei,
            self.cfg.pendle_entry_gas_limit,
            snap.eth_usd_e8,
        ) else {
            self.telemetry.parse_errors += 1;
            return;
        };
        let Ok((_, _, redeem_gas_usd)) = self.compute_eth_gas(
            event.base_fee_wei,
            self.cfg.pendle_redeem_gas_limit,
            snap.eth_usd_e8,
        ) else {
            self.telemetry.parse_errors += 1;
            return;
        };
        let total_pendle_gas_usd = entry_gas_usd.0.saturating_add(redeem_gas_usd.0);
        if unlevered_gross_profit_usd_e8.0 <= total_pendle_gas_usd {
            return;
        }
        let net_of_redeem_gross_usd_e8 =
            UsdE8(unlevered_gross_profit_usd_e8.0.saturating_sub(redeem_gas_usd.0));

        let swap_router = snap.pendle_swap_router.unwrap_or(PENDLE_ROUTER_V4_ETH);
        if swap_router == Address::ZERO {
            self.telemetry.parse_errors += 1;
            return;
        }
        let calldata = match &snap.pendle_swap_calldata {
            Some(cd) if !cd.is_empty() => cd.clone(),
            _ => encode_pendle_swap_exact_token_for_pt(
                self.cfg.main_wallet,
                snap.pendle_market,
                min_pt_out_raw.0,
                snap.loan_token.address,
                target_loan_in_raw.0,
                snap.loan_token.address,
            ),
        };

        let Some(intent_id) = self.try_alloc_intent(PendingIntentAction::PendleEntry {
            market_id: snap.morpho_market_id,
        }) else {
            return;
        };

        out.push(DefiIntent::EvmTx(DefiTxIntent {
            intent_id,
            strategy_id: self.id().to_string(),
            from: Some(self.cfg.main_wallet),
            chain: ChainId::Ethereum,
            target_block: event.block_number,
            max_valid_block: event
                .block_number
                .saturating_add(self.cfg.max_valid_blocks_ahead),
            to: swap_router,
            calldata,
            value_wei: Wei::ZERO,
            gas_limit: self.cfg.pendle_entry_gas_limit,
            max_fee_per_gas: max_fee,
            max_priority_fee_per_gas: priority_fee,
            expected_gross_profit_usd_e8: net_of_redeem_gross_usd_e8,
            estimated_gas_cost_usd_e8: entry_gas_usd,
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

        // Track honest 1x unlevered PT position (`debt_loan_raw = 0`, `morpho_collateral_pt_raw = 0`).
        self.pendle_positions.insert(
            snap.morpho_market_id,
            TrackedPendlePosition {
                label: snap.label.clone(),
                pendle_market: snap.pendle_market,
                morpho_market_id: snap.morpho_market_id,
                pt_token: snap.pt_token,
                loan_token: snap.loan_token,
                underlying_address: snap.underlying_address,
                yt_token: snap.yt_token,
                expiry_ts_s: snap.expiry_ts_s,
                pt_balance_raw: expected_pt_out_raw,
                morpho_collateral_pt_raw: U256::ZERO,
                debt_loan_raw: U256::ZERO,
                borrow_shares: 0,
                equity_usd_e8,
                entry_in_flight_intent_id: Some(intent_id),
                redeem_in_flight_intent_id: None,
                repay_in_flight_intent_id: None,
                withdraw_in_flight_intent_id: None,
            },
        );
        self.last_pendle_rejections.remove(&snap.label);
        self.telemetry.pendle_entries_emitted += 1;
    }

    /// Emits explicit post-maturity PT redemption (`IPendleRouterV4::redeemPyToToken` or Pendle SDK
    /// redeem calldata) for any unencumbered matured PT position (`block_timestamp_s >= expiry_ts_s`).
    fn emit_mature_pt_redemptions(
        &mut self,
        event: &DefiEvent,
        eth_usd_e8: i64,
        snap_opt: Option<&PendleMorphoMarketSnapshot>,
        out: &mut Vec<DefiIntent>,
    ) {
        let Ok((max_fee, priority_fee, gas_usd)) = self.compute_eth_gas(
            event.base_fee_wei,
            self.cfg.pendle_redeem_gas_limit,
            eth_usd_e8,
        ) else {
            return;
        };

        let mature_ids: Vec<B256> = self
            .pendle_positions
            .iter()
            .filter_map(|(mid, pos)| {
                if event.block_timestamp_s >= pos.expiry_ts_s
                    && !pos.pt_balance_raw.is_zero()
                    && pos.debt_loan_raw.is_zero()
                    && pos.entry_in_flight_intent_id.is_none()
                    && pos.redeem_in_flight_intent_id.is_none()
                {
                    Some(*mid)
                } else {
                    None
                }
            })
            .collect();

        for market_id in mature_ids {
            let Some(pos) = self.pendle_positions.get(&market_id).cloned() else {
                continue;
            };
            // At maturity, 1 PT redeems for 1 unit of accounting asset; convert pt_decimals ->
            // loan_decimals rounding DOWN and apply slippage collar rounding DOWN.
            let Ok(par_loan_out) =
                RawAmount(pos.pt_balance_raw).rescale_floor(pos.pt_token.decimals, pos.loan_token.decimals)
            else {
                self.telemetry.parse_errors += 1;
                continue;
            };
            let Ok(min_loan_out) =
                Bps((10_000u32.saturating_sub(self.cfg.max_slippage_bps)) as i32)
                    .apply_floor(par_loan_out.0)
            else {
                self.telemetry.parse_errors += 1;
                continue;
            };
            if min_loan_out.is_zero() {
                continue;
            }

            let matching_snap = snap_opt.filter(|s| s.morpho_market_id == market_id);
            let redeem_router = matching_snap
                .and_then(|s| s.pendle_redeem_router)
                .unwrap_or(PENDLE_ROUTER_V4_ETH);
            if redeem_router == Address::ZERO {
                self.telemetry.parse_errors += 1;
                continue;
            }

            let calldata = match matching_snap.and_then(|s| s.pendle_redeem_calldata.as_ref()) {
                Some(cd) if !cd.is_empty() => cd.clone(),
                _ => {
                    let Some(yt_addr) = pos.yt_token.filter(|a| *a != Address::ZERO) else {
                        self.telemetry.parse_errors += 1;
                        warn!(
                            strategy = self.id(),
                            market = %pos.label,
                            "matured PT position missing yt_token and pendle_redeem_calldata; cannot encode redeemPyToToken"
                        );
                        continue;
                    };
                    encode_pendle_redeem_py_to_token(
                        self.cfg.main_wallet,
                        yt_addr,
                        pos.pt_balance_raw,
                        pos.loan_token.address,
                        min_loan_out,
                        pos.underlying_address,
                    )
                }
            };

            let Some(intent_id) =
                self.try_alloc_intent(PendingIntentAction::PendleRedeem { market_id })
            else {
                break;
            };

            out.push(DefiIntent::EvmTx(DefiTxIntent {
                intent_id,
                strategy_id: self.id().to_string(),
                from: Some(self.cfg.main_wallet),
                chain: ChainId::Ethereum,
                target_block: event.block_number,
                max_valid_block: event
                    .block_number
                    .saturating_add(self.cfg.max_valid_blocks_ahead),
                to: redeem_router,
                calldata,
                value_wei: Wei::ZERO,
                gas_limit: self.cfg.pendle_redeem_gas_limit,
                max_fee_per_gas: max_fee,
                max_priority_fee_per_gas: priority_fee,
                expected_gross_profit_usd_e8: UsdE8::ZERO,
                estimated_gas_cost_usd_e8: gas_usd,
                estimated_flash_fee_usd_e8: UsdE8::ZERO,
                notional_usd_e8: pos.equity_usd_e8,
                min_out_guard: Some((pos.loan_token.address, RawAmount(min_loan_out))),
                slippage_bps: Some(self.cfg.max_slippage_bps as i32),
                broadcast_mode: BroadcastMode::MevProtectOnly,
                involved_tokens: vec![pos.pt_token, pos.loan_token],
                approval_amount: None,
                is_inventory_expanding: false,
                is_risk_reducing: true,
                waive_eth_call_sim: false,
            }));

            if let Some(entry) = self.pendle_positions.get_mut(&market_id) {
                entry.redeem_in_flight_intent_id = Some(intent_id);
            }
            self.telemetry.pendle_redemptions_emitted += 1;
        }
    }

    /// Emits honest `is_risk_reducing = true` (`expected_gross_profit_usd_e8 = 0`) deleverage
    /// (`IMorphoBlue::repay` + `IMorphoBlue::withdrawCollateral`) ONLY for a real on-chain
    /// reconciled Morpho Blue position (`debt_loan_raw > 0`) when `morpho_util_bps >= 9150`
    /// OR `spot_carry_bps < 30`.
    ///
    /// Sweeps dust cleanly when remaining debt would drop below `deleverage_dust_usd_e8` so
    /// deleveraging always converges to zero debt in bounded steps.
    fn maybe_emit_morpho_deleverage(
        &mut self,
        event: &DefiEvent,
        snap: &PendleMorphoMarketSnapshot,
        market_params: &IMorphoBlue::MarketParams,
        out: &mut Vec<DefiIntent>,
    ) -> bool {
        let Some(pos) = self.pendle_positions.get(&snap.morpho_market_id).cloned() else {
            return false;
        };
        // Never attempt Morpho deleverage unless REAL on-chain debt exists!
        if pos.debt_loan_raw.is_zero() {
            return false;
        }
        if pos.repay_in_flight_intent_id.is_some() || pos.withdraw_in_flight_intent_id.is_some() {
            return true;
        }

        // Use quote-derived APY if valid, otherwise conservative min with API APY.
        let seconds_to_expiry = snap.expiry_ts_s.saturating_sub(event.block_timestamp_s);
        let ref_implied_bps = pt_quote_implied_apy_bps_floor(
            RawAmount(snap.sdk_quote_loan_in_raw),
            snap.loan_token.decimals,
            RawAmount(snap.sdk_quote_pt_out_raw),
            snap.pt_token.decimals,
            seconds_to_expiry,
        )
        .map(|q| q.min(snap.implied_apy_bps))
        .unwrap_or(snap.implied_apy_bps);

        let spot_carry_bps = ref_implied_bps.saturating_sub(snap.morpho_borrow_apy_spot_bps);
        let kink_breached = snap.morpho_util_bps >= self.cfg.deleverage_morpho_util_bps;
        let carry_compressed = spot_carry_bps < self.cfg.deleverage_min_spot_carry_bps;

        if !kink_breached && !carry_compressed {
            return false;
        }

        let frac = Bps(self.cfg.deleverage_fraction_bps as i32);
        let partial_repay = frac
            .apply_ceil(pos.debt_loan_raw)
            .unwrap_or(pos.debt_loan_raw)
            .min(pos.debt_loan_raw);
        let remaining_debt = pos.debt_loan_raw.saturating_sub(partial_repay);
        let remaining_debt_usd = RawAmount(remaining_debt)
            .to_usd_e8_ceil(pos.loan_token.decimals, 100_000_000)
            .unwrap_or(UsdE8::ZERO);

        // Full dust-free unwind whenever remaining debt would drop below dust threshold.
        let full_unwind =
            remaining_debt.is_zero() || remaining_debt_usd.0 <= self.cfg.deleverage_dust_usd_e8;
        let (repay_raw, repay_shares, withdraw_pt_raw) = if full_unwind {
            (
                pos.debt_loan_raw,
                pos.borrow_shares,
                pos.morpho_collateral_pt_raw,
            )
        } else {
            let withdraw_pt = frac
                .apply_floor(pos.morpho_collateral_pt_raw)
                .unwrap_or(U256::ZERO);
            (partial_repay, 0u128, withdraw_pt)
        };

        let Ok((max_fee, priority_fee, gas_usd)) = self.compute_eth_gas(
            event.base_fee_wei,
            self.cfg.morpho_deleverage_gas_limit,
            snap.eth_usd_e8,
        ) else {
            return true;
        };

        let repay_notional_e8 = RawAmount(repay_raw)
            .to_usd_e8_ceil(pos.loan_token.decimals, 100_000_000)
            .unwrap_or(pos.equity_usd_e8);

        // Leg 1: `IMorphoBlue::repay` — `is_risk_reducing = true`, `expected_gross_profit = 0`,
        // `min_out_guard = None` (repay sends loan_token IN; no output token is received!).
        let Some(repay_intent_id) = self.try_alloc_intent(PendingIntentAction::MorphoRepay {
            market_id: snap.morpho_market_id,
            repay_raw,
            repay_shares,
        }) else {
            return true;
        };
        let (repay_assets_arg, repay_shares_arg) = if full_unwind && repay_shares > 0 {
            (U256::ZERO, U256::from(repay_shares))
        } else {
            (repay_raw, U256::ZERO)
        };
        let repay_calldata = encode_morpho_repay(
            market_params.clone(),
            repay_assets_arg,
            repay_shares_arg,
            self.cfg.main_wallet,
            Bytes::new(),
        );
        out.push(DefiIntent::EvmTx(DefiTxIntent {
            intent_id: repay_intent_id,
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
            expected_gross_profit_usd_e8: UsdE8::ZERO,
            estimated_gas_cost_usd_e8: gas_usd,
            estimated_flash_fee_usd_e8: UsdE8::ZERO,
            notional_usd_e8: repay_notional_e8,
            min_out_guard: None,
            slippage_bps: None,
            broadcast_mode: BroadcastMode::MevProtectOnly,
            involved_tokens: vec![pos.loan_token, pos.pt_token],
            approval_amount: None,
            is_inventory_expanding: false,
            is_risk_reducing: true,
            waive_eth_call_sim: false,
        }));

        let mut withdraw_intent_opt = None;
        // Leg 2: `IMorphoBlue::withdrawCollateral` — `is_risk_reducing = true`,
        // `expected_gross_profit = 0`, `min_out_guard` guards actual output token (`pt_token`)!
        if !withdraw_pt_raw.is_zero()
            && let Some(withdraw_intent_id) =
                self.try_alloc_intent(PendingIntentAction::MorphoWithdrawCollateral {
                    market_id: snap.morpho_market_id,
                    withdraw_pt_raw,
                })
        {
            let withdraw_calldata = encode_morpho_withdraw_collateral(
                market_params.clone(),
                withdraw_pt_raw,
                self.cfg.main_wallet,
                self.cfg.main_wallet,
            );
            out.push(DefiIntent::EvmTx(DefiTxIntent {
                intent_id: withdraw_intent_id,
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
                expected_gross_profit_usd_e8: UsdE8::ZERO,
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
            withdraw_intent_opt = Some(withdraw_intent_id);
        }

        if let Some(entry) = self.pendle_positions.get_mut(&snap.morpho_market_id) {
            entry.repay_in_flight_intent_id = Some(repay_intent_id);
            entry.withdraw_in_flight_intent_id = withdraw_intent_opt;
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

    fn reconcile_raw_morpho_position(&mut self, idx: usize) {
        let Some(mkt) = VERIFIED_CLEAN_PENDLE_MARKETS.get(idx) else {
            return;
        };
        let (Some(m_state), Some(pos_state)) = (
            self.raw_morpho_markets.get(&mkt.morpho_market_id).copied(),
            self.raw_morpho_positions
                .get(&mkt.morpho_market_id)
                .copied(),
        ) else {
            return;
        };
        let Ok(debt_raw) = morpho_borrow_shares_to_assets_up(
            U256::from(pos_state.borrow_shares),
            U256::from(m_state.total_borrow_assets),
            U256::from(m_state.total_borrow_shares),
        ) else {
            self.telemetry.parse_errors += 1;
            return;
        };
        let coll_raw = U256::from(pos_state.collateral);
        if coll_raw.is_zero() && debt_raw.is_zero() {
            if let Some(pos) = self.pendle_positions.get_mut(&mkt.morpho_market_id) {
                pos.morpho_collateral_pt_raw = U256::ZERO;
                pos.debt_loan_raw = U256::ZERO;
                pos.borrow_shares = 0;
            }
            return;
        }
        if self.pendle_positions.contains_key(&mkt.morpho_market_id)
            || self.pendle_positions.len() < MAX_TRACKED_PENDLE_MARKETS
        {
            let coll_usd = RawAmount(coll_raw)
                .to_usd_e8_floor(mkt.pt_decimals, 100_000_000)
                .unwrap_or(UsdE8::ZERO);
            let debt_usd = RawAmount(debt_raw)
                .to_usd_e8_ceil(mkt.loan_decimals, 100_000_000)
                .unwrap_or(UsdE8::ZERO);
            let equity_usd_e8 = UsdE8(coll_usd.0.saturating_sub(debt_usd.0).max(0));
            self.pendle_positions
                .entry(mkt.morpho_market_id)
                .and_modify(|p| {
                    p.morpho_collateral_pt_raw = coll_raw;
                    p.debt_loan_raw = debt_raw;
                    p.borrow_shares = pos_state.borrow_shares;
                })
                .or_insert(TrackedPendlePosition {
                    label: mkt.label.to_string(),
                    pendle_market: mkt.pendle_market,
                    morpho_market_id: mkt.morpho_market_id,
                    pt_token: mkt.pt_token_meta(),
                    loan_token: mkt.loan_token_meta(),
                    underlying_address: mkt.underlying_address,
                    yt_token: None,
                    expiry_ts_s: mkt.expiry_ts_s,
                    pt_balance_raw: U256::ZERO,
                    morpho_collateral_pt_raw: coll_raw,
                    debt_loan_raw: debt_raw,
                    borrow_shares: pos_state.borrow_shares,
                    equity_usd_e8,
                    entry_in_flight_intent_id: None,
                    redeem_in_flight_intent_id: None,
                    repay_in_flight_intent_id: None,
                    withdraw_in_flight_intent_id: None,
                });
        }
    }

    fn handle_raw_call_result(
        &mut self,
        event: &DefiEvent,
        tag: u32,
        success: bool,
        return_data: &Bytes,
    ) {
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
                            // Never reset in-flight entry/cooldown/unstake/sell slots on zero read!
                            if let StrUsdSlotState::CoolingDown {
                                entered_block,
                                cooldown_end_ts_s,
                                ..
                            } = &self.slots[idx]
                                && event.block_number > entered_block.saturating_add(2)
                                && event.block_timestamp_s >= *cooldown_end_ts_s
                            {
                                self.slots[idx] = StrUsdSlotState::Idle;
                            }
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
                                entered_block: event.block_number,
                            };
                        }
                    }
                    Err(_) => self.telemetry.parse_errors += 1,
                }
            }
            t if (TAG_MORPHO_MARKET_BASE..TAG_MORPHO_POSITION_BASE).contains(&t) => {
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
                            self.raw_morpho_markets
                                .insert(mkt.morpho_market_id, decoded);
                            self.reconcile_raw_morpho_position(idx);
                        }
                        Err(_) => self.telemetry.parse_errors += 1,
                    }
                }
            }
            t if (TAG_MORPHO_POSITION_BASE..TAG_PENDLE_TOKENS_BASE).contains(&t) => {
                let idx = (t - TAG_MORPHO_POSITION_BASE) as usize;
                if let Some(mkt) = VERIFIED_CLEAN_PENDLE_MARKETS.get(idx) {
                    match decode_morpho_position(return_data) {
                        Ok(decoded) => {
                            self.raw_morpho_positions
                                .insert(mkt.morpho_market_id, decoded);
                            self.reconcile_raw_morpho_position(idx);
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
        if eth_usd_e8 <= 0 {
            return Err(mm_defi_core::MathError::InvalidPrice(eth_usd_e8));
        }
        let priority = Wei(self.cfg.priority_fee_wei);
        let scaled_base = mul_div_ceil(
            U256::from(base_fee.0),
            U256::from(self.cfg.max_fee_headroom_bps as u64),
            U256::from(10_000u64),
        )?;
        let scaled_base_u128 = u128::try_from(scaled_base).unwrap_or(u128::MAX);
        let max_fee = Wei(scaled_base_u128.saturating_add(priority.0));
        let gas_usd = calculate_tx_gas_cost_usd_e8(
            gas_limit,
            base_fee,
            max_fee,
            priority,
            Wei::ZERO,
            eth_usd_e8,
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
                            self.handle_raw_call_result(event, *tag, *success, return_data);
                        }
                        _ => {}
                    }
                }
            }
            DefiPayload::NewHead { .. } => {
                // Advance pending cooldowns, mature unstakes, and matured PT redemptions promptly
                // on new blocks whenever a real live ETH/USD price has been observed.
                if let Some(eth_usd_e8) = self.last_observed_eth_usd_e8 {
                    self.emit_pending_strusd_cooldowns(event, eth_usd_e8, out);
                    self.emit_mature_strusd_unstakes(event, eth_usd_e8, out);
                    self.emit_mature_pt_redemptions(event, eth_usd_e8, None, out);
                }
            }
            _ => {}
        }
    }

    fn on_tx_outcome(&mut self, outcome: &TxOutcome) {
        if outcome.strategy_id != self.id() || outcome.chain() != Some(ChainId::Ethereum) {
            self.telemetry.unmatched_outcomes_ignored += 1;
            return;
        }
        let Some(action) = self.pending_intents.remove(&outcome.intent_id) else {
            self.telemetry.unmatched_outcomes_ignored += 1;
            return;
        };

        let confirmed = outcome.status == TxStatus::Confirmed;
        match action {
            PendingIntentAction::StrUsdBuy { slot_idx } => {
                if let StrUsdSlotState::SwappingIn {
                    wallet,
                    pending_intent_id,
                    expected_strusd_raw,
                    expected_trusd_raw,
                    notional_usd_e8,
                    cooldown_duration_s,
                    entered_block,
                    ..
                } = &self.slots[slot_idx]
                    && *pending_intent_id == outcome.intent_id
                {
                    if confirmed {
                        self.slots[slot_idx] = StrUsdSlotState::PendingCooldown {
                            wallet: *wallet,
                            pending_intent_id: None,
                            shares_raw: *expected_strusd_raw,
                            expected_trusd_raw: *expected_trusd_raw,
                            notional_usd_e8: *notional_usd_e8,
                            cooldown_duration_s: *cooldown_duration_s,
                            entered_block: outcome.block_number.unwrap_or(*entered_block),
                        };
                    } else {
                        // Rejected/Reverted/Dropped buy -> cleanly return slot to Idle for retry.
                        self.slots[slot_idx] = StrUsdSlotState::Idle;
                    }
                }
            }
            PendingIntentAction::StrUsdCooldown {
                slot_idx,
                cooldown_end_ts_s,
            } => {
                if let StrUsdSlotState::PendingCooldown {
                    wallet,
                    pending_intent_id,
                    shares_raw,
                    expected_trusd_raw,
                    notional_usd_e8,
                    entered_block,
                    ..
                } = &mut self.slots[slot_idx]
                    && *pending_intent_id == Some(outcome.intent_id)
                {
                    if confirmed {
                        let w = *wallet;
                        let sh = *shares_raw;
                        let tr = *expected_trusd_raw;
                        let not = *notional_usd_e8;
                        let eb = outcome.block_number.unwrap_or(*entered_block);
                        self.slots[slot_idx] = StrUsdSlotState::CoolingDown {
                            wallet: w,
                            shares_raw: sh,
                            trusd_locked_raw: tr,
                            notional_usd_e8: not,
                            cooldown_end_ts_s,
                            entered_block: eb,
                        };
                    } else {
                        // Clear in-flight flag so `cooldownShares` retries on the next event.
                        *pending_intent_id = None;
                    }
                }
            }
            PendingIntentAction::StrUsdUnstake { slot_idx } => {
                if let StrUsdSlotState::Unstaking {
                    wallet,
                    pending_intent_id,
                    trusd_locked_raw,
                    notional_usd_e8,
                    cooldown_end_ts_s,
                    entered_block,
                } = &self.slots[slot_idx]
                    && *pending_intent_id == outcome.intent_id
                {
                    if confirmed {
                        self.slots[slot_idx] = StrUsdSlotState::SwappingOut {
                            wallet: *wallet,
                            pending_intent_id: None,
                            trusd_amount_raw: *trusd_locked_raw,
                            notional_usd_e8: *notional_usd_e8,
                        };
                    } else {
                        // Rejected/Reverted/Dropped unstake -> return to CoolingDown so it retries!
                        self.slots[slot_idx] = StrUsdSlotState::CoolingDown {
                            wallet: *wallet,
                            shares_raw: U256::ZERO,
                            trusd_locked_raw: *trusd_locked_raw,
                            notional_usd_e8: *notional_usd_e8,
                            cooldown_end_ts_s: *cooldown_end_ts_s,
                            entered_block: *entered_block,
                        };
                    }
                }
            }
            PendingIntentAction::StrUsdSell { slot_idx } => {
                if let StrUsdSlotState::SwappingOut {
                    pending_intent_id, ..
                } = &mut self.slots[slot_idx]
                    && *pending_intent_id == Some(outcome.intent_id)
                {
                    if confirmed {
                        self.slots[slot_idx] = StrUsdSlotState::Idle;
                    } else {
                        // Clear in-flight flag so `trUSD -> USDC` swap retries on next snapshot.
                        *pending_intent_id = None;
                    }
                }
            }
            PendingIntentAction::PendleEntry { market_id } => {
                if confirmed {
                    if let Some(pos) = self.pendle_positions.get_mut(&market_id)
                        && pos.entry_in_flight_intent_id == Some(outcome.intent_id)
                    {
                        pos.entry_in_flight_intent_id = None;
                    }
                } else {
                    let remove = self
                        .pendle_positions
                        .get(&market_id)
                        .is_some_and(|p| {
                            p.entry_in_flight_intent_id == Some(outcome.intent_id)
                                && p.morpho_collateral_pt_raw.is_zero()
                                && p.debt_loan_raw.is_zero()
                        });
                    if remove {
                        self.pendle_positions.remove(&market_id);
                    }
                }
            }
            PendingIntentAction::PendleRedeem { market_id } => {
                if confirmed {
                    let mut remove = false;
                    if let Some(pos) = self.pendle_positions.get_mut(&market_id)
                        && pos.redeem_in_flight_intent_id == Some(outcome.intent_id)
                    {
                        pos.redeem_in_flight_intent_id = None;
                        pos.pt_balance_raw = U256::ZERO;
                        remove =
                            pos.morpho_collateral_pt_raw.is_zero() && pos.debt_loan_raw.is_zero();
                    }
                    if remove {
                        self.pendle_positions.remove(&market_id);
                    }
                } else if let Some(pos) = self.pendle_positions.get_mut(&market_id)
                    && pos.redeem_in_flight_intent_id == Some(outcome.intent_id)
                {
                    pos.redeem_in_flight_intent_id = None;
                }
            }
            PendingIntentAction::MorphoRepay {
                market_id,
                repay_raw,
                repay_shares,
            } => {
                let mut remove = false;
                if let Some(pos) = self.pendle_positions.get_mut(&market_id)
                    && pos.repay_in_flight_intent_id == Some(outcome.intent_id)
                {
                    pos.repay_in_flight_intent_id = None;
                    if confirmed {
                        pos.debt_loan_raw = pos.debt_loan_raw.saturating_sub(repay_raw);
                        pos.borrow_shares = pos.borrow_shares.saturating_sub(repay_shares);
                        remove = pos.pt_balance_raw.is_zero()
                            && pos.morpho_collateral_pt_raw.is_zero()
                            && pos.debt_loan_raw.is_zero();
                    }
                }
                if remove {
                    self.pendle_positions.remove(&market_id);
                }
            }
            PendingIntentAction::MorphoWithdrawCollateral {
                market_id,
                withdraw_pt_raw,
            } => {
                if let Some(pos) = self.pendle_positions.get_mut(&market_id)
                    && pos.withdraw_in_flight_intent_id == Some(outcome.intent_id)
                {
                    pos.withdraw_in_flight_intent_id = None;
                    if confirmed {
                        pos.morpho_collateral_pt_raw =
                            pos.morpho_collateral_pt_raw.saturating_sub(withdraw_pt_raw);
                        pos.pt_balance_raw = pos.pt_balance_raw.saturating_add(withdraw_pt_raw);
                    }
                }
            }
        }
    }
}

fn build_eth_multicall_specs(cfg: &Erc4626YieldArbConfig) -> Vec<MulticallReadSpec> {
    let mut specs = Vec::with_capacity(2 + 6 + 7 + VERIFIED_CLEAN_PENDLE_MARKETS.len() * 4);
    let one_share = U256::from(ONE_E18);

    // Block metadata at the exact pinned block number (`block.basefee` & `block.timestamp`)
    specs.push(MulticallReadSpec {
        tag: TAG_MULTICALL_BASEFEE,
        target: MULTICALL3_ADDRESS,
        allow_failure: true,
        calldata: encode_multicall3_get_basefee(),
    });
    specs.push(MulticallReadSpec {
        tag: TAG_MULTICALL_TIMESTAMP,
        target: MULTICALL3_ADDRESS,
        allow_failure: true,
        calldata: encode_multicall3_get_block_timestamp(),
    });

    // strUSD vault & Silo state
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

    // 7 distinct weekday cooldown slots (`0=Thu..6=Wed`)
    for (idx, wallet) in cfg.slot_wallets.iter().enumerate() {
        specs.push(MulticallReadSpec {
            tag: TAG_SLOT_COOLDOWN_BASE + (idx as u32),
            target: STRUSD_VAULT,
            allow_failure: true,
            calldata: encode_strusd_cooldowns(*wallet),
        });
    }

    // Verified clean Pendle v2 + Morpho Blue markets (market state, real main_wallet position,
    // Pendle SY/PT/YT tokens, and underlying ERC-4626 fair NAV).
    for (idx, mkt) in VERIFIED_CLEAN_PENDLE_MARKETS.iter().enumerate() {
        specs.push(MulticallReadSpec {
            tag: TAG_MORPHO_MARKET_BASE + (idx as u32),
            target: MORPHO_BLUE_ETH,
            allow_failure: true,
            calldata: encode_morpho_market(mkt.morpho_market_id),
        });
        specs.push(MulticallReadSpec {
            tag: TAG_MORPHO_POSITION_BASE + (idx as u32),
            target: MORPHO_BLUE_ETH,
            allow_failure: true,
            calldata: encode_morpho_position(mkt.morpho_market_id, cfg.main_wallet),
        });
        specs.push(MulticallReadSpec {
            tag: TAG_PENDLE_TOKENS_BASE + (idx as u32),
            target: mkt.pendle_market,
            allow_failure: true,
            calldata: encode_pendle_market_read_tokens(),
        });
        specs.push(MulticallReadSpec {
            tag: TAG_UNDERLYING_NAV_BASE + (idx as u32),
            target: mkt.underlying_address,
            allow_failure: true,
            calldata: encode_strusd_convert_to_assets(one_share),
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

// ── Fail-Loudly Live Snapshot Collector (Pinned Multicall3 + KyberSwap + Pendle + Morpho) ────

/// Explicit errors returned by [`fetch_live_yield_events`] (zero silent defaults!).
#[derive(Debug, Error)]
pub enum LiveYieldFetchError {
    #[error("invalid strategy config: {0}")]
    InvalidConfig(String),
    #[error("Ethereum RPC Multicall3 read failed: {0}")]
    Rpc(#[from] mm_defi_rpc::RpcError),
    #[error("HTTP request failed for {endpoint}: {reason}")]
    Http {
        endpoint: &'static str,
        reason: String,
    },
    #[error("HTTP status {status} from {endpoint}")]
    HttpStatus { endpoint: &'static str, status: u16 },
    #[error("required Multicall3 read failed for {context}")]
    MulticallSubcallFailed { context: &'static str },
    #[error("failed to decode {context}: {reason}")]
    Decode {
        context: &'static str,
        reason: String,
    },
}

/// Configuration for [`fetch_live_yield_events`] — ZERO fabricated spreads or hardcoded prices!
#[derive(Debug, Clone)]
pub struct LiveYieldCollectorConfig {
    pub kyberswap_routes_url: String,
    pub kyberswap_build_url: String,
    pub pendle_active_markets_url: String,
    pub pendle_sdk_base_url: String,
    pub morpho_graphql_url: String,
    pub request_timeout: Duration,
    /// USDC clip size (6-dec raw units) used when quoting `USDC -> strUSD` on KyberSwap.
    pub strusd_quote_clip_usdc_raw: U256,
    /// Loan-token clip size (6-dec raw units) used when quoting `loan -> PT` on Pendle SDK.
    pub pendle_quote_clip_loan_raw: U256,
}

impl Default for LiveYieldCollectorConfig {
    fn default() -> Self {
        Self {
            kyberswap_routes_url:
                "https://aggregator-api.kyberswap.com/ethereum/api/v1/routes".to_string(),
            kyberswap_build_url:
                "https://aggregator-api.kyberswap.com/ethereum/api/v1/route/build".to_string(),
            pendle_active_markets_url:
                "https://api-v2.pendle.finance/core/v1/1/markets/active".to_string(),
            pendle_sdk_base_url: "https://api-v2.pendle.finance/core/v2/sdk/1".to_string(),
            morpho_graphql_url: "https://blue-api.morpho.org/graphql".to_string(),
            request_timeout: Duration::from_secs(10),
            strusd_quote_clip_usdc_raw: U256::from(2_500_000_000u64), // $2,500 USDC (6-dec)
            pendle_quote_clip_loan_raw: U256::from(2_500_000_000u64), // $2,500 USDC/USDT (6-dec)
        }
    }
}

/// Fail-loudly live snapshot collector for shadow mode and fixture capture.
///
/// Guarantees (C3 + H9):
/// 1. Pins ALL Multicall3 reads to `BlockTag::Number(block_number)` via
///    [`HedgedRpcClient::multicall3_aggregate3_at_block`] — zero block-height skew.
/// 2. Returns `Err(...)` loudly if ANY required Multicall3 read (`basefee`, `timestamp`,
///    `convertToAssets`, `previewRedeem`, `cooldownDuration`, `totalAssets`, `remainingDailyLoss`,
///    `silo` balance, any slot cooldown, Morpho `market()`/`position()`, Pendle `readTokens()`,
///    or underlying fair NAV) fails or returns empty data.
/// 3. Fetches REAL live KyberSwap quotes (`USDC -> strUSD` and `trUSD -> USDC` excluding `erc4626`,
///    plus `WETH -> USDC` for live ETH/USD gas price) and Pendle SDK tradable swap quotes —
///    NEVER synthesizes a `+42 bps` spread or falls back to hardcoded `$0.9985`/`$3,000`/`$1.00`!
/// 4. Fails loudly on Morpho GraphQL `"errors"` or missing required market fields, and uses
///    directional conservative `floor`/`ceil` integer conversion at every external API boundary.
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
        .user_agent("mm-defi-erc4626-collector/0.3")
        .build()
        .map_err(|source| LiveYieldFetchError::Http {
            endpoint: "reqwest_client_build",
            reason: source.without_url().to_string(),
        })?;

    // 1. Fetch exact head block number FIRST so Multicall3 is pinned to `BlockTag::Number(block_number)`.
    let (block_number, winner_conn_id, _rtt_ns) = rpc.eth_block_number().await?;
    let specs = build_eth_multicall_specs(strat_cfg);

    // 2. Run pinned Multicall3 + live KyberSwap buy/WETH quotes + Pendle markets + Morpho GraphQL concurrently.
    let (mc_res, buy_route_res, weth_route_res, pendle_res, morpho_res) = tokio::join!(
        rpc.multicall3_aggregate3_at_block(&specs, mm_defi_rpc::BlockTag::Number(block_number)),
        fetch_kyberswap_route(
            &http,
            &collector_cfg.kyberswap_routes_url,
            USDC_ETH,
            STRUSD_VAULT,
            collector_cfg.strusd_quote_clip_usdc_raw,
            Some("erc4626"),
        ),
        fetch_kyberswap_route(
            &http,
            &collector_cfg.kyberswap_routes_url,
            WETH_ETH,
            USDC_ETH,
            U256::from(ONE_E18),
            None,
        ),
        fetch_pendle_markets(&http, &collector_cfg.pendle_active_markets_url),
        fetch_morpho_markets(&http, &collector_cfg.morpho_graphql_url),
    );

    let mc_results = mc_res?;
    let buy_route = buy_route_res?;
    let weth_route = weth_route_res?;
    let pendle_map = pendle_res?;
    let morpho_map = morpho_res?;

    let recv_mono_ns = clock.now_mono_ns();
    let recv_wall_ns = clock.mono_to_wall_ns(recv_mono_ns);
    let timings = EventTimings::from_wire(recv_mono_ns, recv_wall_ns, winner_conn_id);

    // 3. Strictly decode EVERY required Multicall3 result (ZERO `continue` on failures!).
    if mc_results.len() != specs.len() {
        return Err(LiveYieldFetchError::Decode {
            context: "multicall3_aggregate3_at_block",
            reason: format!(
                "expected {} results, got {}",
                specs.len(),
                mc_results.len()
            ),
        });
    }

    let mut base_fee_wei: Option<Wei> = None;
    let mut block_timestamp_s: Option<u64> = None;
    let mut convert_to_assets_e18: Option<U256> = None;
    let mut preview_redeem_e18: Option<U256> = None;
    let mut cooldown_duration_s: Option<u64> = None;
    let mut total_assets_raw: Option<U256> = None;
    let mut remaining_daily_loss_raw: Option<U256> = None;
    let mut silo_trusd_raw: Option<U256> = None;
    let mut slot_cooldowns = Vec::with_capacity(7);
    let mut mc_morpho_markets: BTreeMap<B256, DecodedMorphoMarket> = BTreeMap::new();
    let mut mc_morpho_positions: BTreeMap<B256, DecodedMorphoPosition> = BTreeMap::new();
    let mut mc_pendle_yt: BTreeMap<Address, Address> = BTreeMap::new();
    let mut mc_underlying_nav_e8: BTreeMap<Address, i64> = BTreeMap::new();

    for (spec, (ok, raw)) in specs.iter().zip(mc_results.iter()) {
        if !ok || raw.is_empty() {
            return Err(LiveYieldFetchError::MulticallSubcallFailed {
                context: multicall_tag_name(spec.tag),
            });
        }
        match spec.tag {
            TAG_MULTICALL_BASEFEE => {
                let bf = decode_multicall3_u256("Multicall3::getBasefee", raw).map_err(|e| {
                    LiveYieldFetchError::Decode {
                        context: "Multicall3.getBasefee",
                        reason: e.to_string(),
                    }
                })?;
                let bf_u128 = u128::try_from(bf).map_err(|_| LiveYieldFetchError::Decode {
                    context: "Multicall3.getBasefee",
                    reason: format!("basefee {bf} overflows u128"),
                })?;
                base_fee_wei = Some(Wei(bf_u128));
            }
            TAG_MULTICALL_TIMESTAMP => {
                let ts = decode_multicall3_u256("Multicall3::getCurrentBlockTimestamp", raw)
                    .map_err(|e| LiveYieldFetchError::Decode {
                        context: "Multicall3.getCurrentBlockTimestamp",
                        reason: e.to_string(),
                    })?;
                let ts_u64 = u64::try_from(ts).map_err(|_| LiveYieldFetchError::Decode {
                    context: "Multicall3.getCurrentBlockTimestamp",
                    reason: format!("timestamp {ts} overflows u64"),
                })?;
                block_timestamp_s = Some(ts_u64);
            }
            TAG_STRUSD_CONVERT_TO_ASSETS => {
                let v = decode_strusd_u256("convertToAssets", raw).map_err(|e| {
                    LiveYieldFetchError::Decode {
                        context: "strUSD.convertToAssets",
                        reason: e.to_string(),
                    }
                })?;
                if v.is_zero() {
                    return Err(LiveYieldFetchError::Decode {
                        context: "strUSD.convertToAssets",
                        reason: "convertToAssets returned 0".into(),
                    });
                }
                convert_to_assets_e18 = Some(v);
            }
            TAG_STRUSD_PREVIEW_REDEEM => {
                let v = decode_strusd_u256("previewRedeem", raw).map_err(|e| {
                    LiveYieldFetchError::Decode {
                        context: "strUSD.previewRedeem",
                        reason: e.to_string(),
                    }
                })?;
                preview_redeem_e18 = Some(v);
            }
            TAG_STRUSD_COOLDOWN_DURATION => {
                let v = decode_strusd_cooldown_duration(raw).map_err(|e| {
                    LiveYieldFetchError::Decode {
                        context: "strUSD.cooldownDuration",
                        reason: e.to_string(),
                    }
                })?;
                cooldown_duration_s = Some(v);
            }
            TAG_STRUSD_TOTAL_ASSETS => {
                let v = decode_strusd_u256("totalAssets", raw).map_err(|e| {
                    LiveYieldFetchError::Decode {
                        context: "strUSD.totalAssets",
                        reason: e.to_string(),
                    }
                })?;
                if v.is_zero() {
                    return Err(LiveYieldFetchError::Decode {
                        context: "strUSD.totalAssets",
                        reason: "totalAssets returned 0".into(),
                    });
                }
                total_assets_raw = Some(v);
            }
            TAG_STRUSD_REMAINING_DAILY_LOSS => {
                let v = decode_strusd_u256("remainingDailyLoss", raw).map_err(|e| {
                    LiveYieldFetchError::Decode {
                        context: "strUSD.remainingDailyLoss",
                        reason: e.to_string(),
                    }
                })?;
                remaining_daily_loss_raw = Some(v);
            }
            TAG_SILO_TRUSD_BALANCE => {
                let v = decode_strusd_u256("trUSD.balanceOf(silo)", raw).map_err(|e| {
                    LiveYieldFetchError::Decode {
                        context: "trUSD.balanceOf",
                        reason: e.to_string(),
                    }
                })?;
                silo_trusd_raw = Some(v);
            }
            t if (TAG_SLOT_COOLDOWN_BASE..TAG_SLOT_COOLDOWN_BASE + 7).contains(&t) => {
                let cd = decode_strusd_cooldowns(raw).map_err(|e| LiveYieldFetchError::Decode {
                    context: "strUSD.cooldowns",
                    reason: e.to_string(),
                })?;
                slot_cooldowns.push(SlotCooldownSnapshot {
                    slot_index: (t - TAG_SLOT_COOLDOWN_BASE) as u8,
                    cooldown_end_s: cd.cooldown_end_s,
                    underlying_amount_raw: cd.underlying_amount,
                });
            }
            t if (TAG_MORPHO_MARKET_BASE..TAG_MORPHO_POSITION_BASE).contains(&t) => {
                let idx = (t - TAG_MORPHO_MARKET_BASE) as usize;
                let mkt = VERIFIED_CLEAN_PENDLE_MARKETS
                    .get(idx)
                    .ok_or_else(|| LiveYieldFetchError::Decode {
                        context: "morpho.market",
                        reason: format!("unknown market index {idx}"),
                    })?;
                let decoded =
                    decode_morpho_market(raw).map_err(|e| LiveYieldFetchError::Decode {
                        context: "morpho.market",
                        reason: e.to_string(),
                    })?;
                mc_morpho_markets.insert(mkt.morpho_market_id, decoded);
            }
            t if (TAG_MORPHO_POSITION_BASE..TAG_PENDLE_TOKENS_BASE).contains(&t) => {
                let idx = (t - TAG_MORPHO_POSITION_BASE) as usize;
                let mkt = VERIFIED_CLEAN_PENDLE_MARKETS
                    .get(idx)
                    .ok_or_else(|| LiveYieldFetchError::Decode {
                        context: "morpho.position",
                        reason: format!("unknown position index {idx}"),
                    })?;
                let decoded =
                    decode_morpho_position(raw).map_err(|e| LiveYieldFetchError::Decode {
                        context: "morpho.position",
                        reason: e.to_string(),
                    })?;
                mc_morpho_positions.insert(mkt.morpho_market_id, decoded);
            }
            t if (TAG_PENDLE_TOKENS_BASE..TAG_UNDERLYING_NAV_BASE).contains(&t) => {
                let idx = (t - TAG_PENDLE_TOKENS_BASE) as usize;
                let mkt = VERIFIED_CLEAN_PENDLE_MARKETS
                    .get(idx)
                    .ok_or_else(|| LiveYieldFetchError::Decode {
                        context: "pendle.readTokens",
                        reason: format!("unknown pendle market index {idx}"),
                    })?;
                let decoded =
                    decode_pendle_market_tokens(raw).map_err(|e| LiveYieldFetchError::Decode {
                        context: "pendle.readTokens",
                        reason: e.to_string(),
                    })?;
                if decoded.pt != mkt.pt_token || decoded.yt == Address::ZERO {
                    return Err(LiveYieldFetchError::Decode {
                        context: "pendle.readTokens",
                        reason: format!(
                            "PT mismatch or zero YT for {}: got pt={}, yt={}",
                            mkt.label, decoded.pt, decoded.yt
                        ),
                    });
                }
                mc_pendle_yt.insert(mkt.pendle_market, decoded.yt);
            }
            t if (TAG_UNDERLYING_NAV_BASE..TAG_MULTICALL_BASEFEE).contains(&t) => {
                let idx = (t - TAG_UNDERLYING_NAV_BASE) as usize;
                let mkt = VERIFIED_CLEAN_PENDLE_MARKETS
                    .get(idx)
                    .ok_or_else(|| LiveYieldFetchError::Decode {
                        context: "underlying.convertToAssets",
                        reason: format!("unknown underlying index {idx}"),
                    })?;
                let nav_e18 = decode_strusd_u256("underlying.convertToAssets", raw).map_err(|e| {
                    LiveYieldFetchError::Decode {
                        context: "underlying.convertToAssets",
                        reason: e.to_string(),
                    }
                })?;
                // Convert 18-dec fair NAV to 1e-8 USD (ceil so peg deviation below NAV is never understated).
                let nav_e8 = mul_div_ceil(
                    nav_e18,
                    U256::from(100_000_000u64),
                    U256::from(ONE_E18),
                )
                .map_err(|e| LiveYieldFetchError::Decode {
                    context: "underlying.convertToAssets",
                    reason: e.to_string(),
                })?;
                let nav_i64 = i64::try_from(nav_e8).map_err(|_| LiveYieldFetchError::Decode {
                    context: "underlying.convertToAssets",
                    reason: format!("NAV {nav_e8} overflows i64"),
                })?;
                if nav_i64 <= 0 {
                    return Err(LiveYieldFetchError::Decode {
                        context: "underlying.convertToAssets",
                        reason: format!("non-positive NAV for {}", mkt.label),
                    });
                }
                mc_underlying_nav_e8.insert(mkt.underlying_address, nav_i64);
            }
            _ => {}
        }
    }

    let base_fee_wei = base_fee_wei.ok_or(LiveYieldFetchError::MulticallSubcallFailed {
        context: "Multicall3.getBasefee",
    })?;
    let block_timestamp_s = block_timestamp_s.ok_or(LiveYieldFetchError::MulticallSubcallFailed {
        context: "Multicall3.getCurrentBlockTimestamp",
    })?;
    let convert_to_assets_e18 =
        convert_to_assets_e18.ok_or(LiveYieldFetchError::MulticallSubcallFailed {
            context: "strUSD.convertToAssets",
        })?;
    let preview_redeem_e18 =
        preview_redeem_e18.ok_or(LiveYieldFetchError::MulticallSubcallFailed {
            context: "strUSD.previewRedeem",
        })?;
    let cooldown_duration_s =
        cooldown_duration_s.ok_or(LiveYieldFetchError::MulticallSubcallFailed {
            context: "strUSD.cooldownDuration",
        })?;
    let total_assets_raw =
        total_assets_raw.ok_or(LiveYieldFetchError::MulticallSubcallFailed {
            context: "strUSD.totalAssets",
        })?;
    let remaining_daily_loss_raw =
        remaining_daily_loss_raw.ok_or(LiveYieldFetchError::MulticallSubcallFailed {
            context: "strUSD.remainingDailyLoss",
        })?;
    let silo_trusd_raw = silo_trusd_raw.ok_or(LiveYieldFetchError::MulticallSubcallFailed {
        context: "trUSD.balanceOf(silo)",
    })?;

    // 4. Derive REAL live ETH/USD price (ceil for conservative gas costing!) from WETH -> USDC quote.
    //    1 WETH (1e18) -> amount_out USDC (1e6) => price_e8 = amount_out * 100.
    let eth_usd_e8_u256 = weth_route
        .amount_out
        .checked_mul(U256::from(100u64))
        .ok_or_else(|| LiveYieldFetchError::Decode {
            context: "kyberswap.weth_usdc",
            reason: "WETH/USDC price overflow".into(),
        })?;
    let eth_usd_e8 = i64::try_from(eth_usd_e8_u256).map_err(|_| LiveYieldFetchError::Decode {
        context: "kyberswap.weth_usdc",
        reason: "WETH/USDC price overflows i64".into(),
    })?;
    if eth_usd_e8 <= 0 {
        return Err(LiveYieldFetchError::Decode {
            context: "kyberswap.weth_usdc",
            reason: "WETH/USDC quote returned non-positive price".into(),
        });
    }

    // 5. Query REAL live KyberSwap `trUSD -> USDC` route (excluding `erc4626`), build buy & sell
    //    router calldata for today's slot wallet, and query REAL Pendle SDK swap quotes concurrently!
    let slot_idx = Erc4626YieldArb::slot_index_for_timestamp(block_timestamp_s);
    let slot_wallet = strat_cfg.slot_wallets[slot_idx];
    let expected_trusd_raw = mul_div_floor(
        buy_route.amount_out,
        preview_redeem_e18,
        U256::from(ONE_E18),
    )
    .map_err(|e| LiveYieldFetchError::Decode {
        context: "strUSD.expected_trusd",
        reason: e.to_string(),
    })?;
    if expected_trusd_raw.is_zero() {
        return Err(LiveYieldFetchError::Decode {
            context: "strUSD.expected_trusd",
            reason: "expected trUSD output from strUSD quote is zero".into(),
        });
    }

    let sell_route = fetch_kyberswap_route(
        &http,
        &collector_cfg.kyberswap_routes_url,
        TRUSD_TOKEN,
        USDC_ETH,
        expected_trusd_raw,
        Some("erc4626"),
    )
    .await?;

    // Derive REAL live `trUSD` spot price (`1e-8` USD, conservative floor) directly from `trUSD -> USDC` quote:
    // (usdc_6 / 10^6) / (trusd_18 / 10^18) * 10^8 = usdc_6 * 10^20 / trusd_18.
    let trusd_spot_u256 = mul_div_floor(
        sell_route.amount_out,
        U256::from(100_000_000_000_000_000_000u128), // 10^20
        expected_trusd_raw,
    )
    .map_err(|e| LiveYieldFetchError::Decode {
        context: "kyberswap.trusd_spot",
        reason: e.to_string(),
    })?;
    let trusd_spot_usd_e8 =
        i64::try_from(trusd_spot_u256).map_err(|_| LiveYieldFetchError::Decode {
            context: "kyberswap.trusd_spot",
            reason: "trUSD spot overflows i64".into(),
        })?;
    if trusd_spot_usd_e8 <= 0 {
        return Err(LiveYieldFetchError::Decode {
            context: "kyberswap.trusd_spot",
            reason: "trUSD spot quote returned non-positive price".into(),
        });
    }

    // Build executable buy & sell router calldata via KyberSwap `/route/build` concurrently.
    let (buy_build_res, sell_build_res) = tokio::join!(
        build_kyberswap_route(
            &http,
            &collector_cfg.kyberswap_build_url,
            &buy_route.route_summary,
            slot_wallet,
            strat_cfg.max_slippage_bps,
        ),
        build_kyberswap_route(
            &http,
            &collector_cfg.kyberswap_build_url,
            &sell_route.route_summary,
            slot_wallet,
            strat_cfg.max_slippage_bps,
        ),
    );
    let (buy_router, buy_calldata) = buy_build_res?;
    let (sell_router, sell_calldata) = sell_build_res?;

    let mut updates = Vec::with_capacity(1 + VERIFIED_CLEAN_PENDLE_MARKETS.len());
    let strusd_snap = StrUsdSnapshot {
        convert_to_assets_e18,
        preview_redeem_e18,
        cooldown_duration_s,
        total_assets_raw,
        silo_trusd_raw,
        remaining_daily_loss_raw,
        trusd_spot_usd_e8,
        eth_usd_e8,
        quote_in_usdc_raw: collector_cfg.strusd_quote_clip_usdc_raw,
        quote_out_strusd_raw: buy_route.amount_out,
        quote_sell_trusd_in_raw: expected_trusd_raw,
        quote_exit_usdc_raw: sell_route.amount_out,
        buy_router,
        buy_calldata,
        sell_router,
        sell_calldata,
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

    // 6. Filter out expired or API-missing Pendle markets individually (H-J) so one matured
    //    market NEVER fails the entire poll or strands Leg A `strUSD` unstakes, then fetch REAL
    //    Pendle v2 SDK tradable swap quotes concurrently for remaining active markets!
    let mut active_markets = Vec::with_capacity(VERIFIED_CLEAN_PENDLE_MARKETS.len());
    for mkt in VERIFIED_CLEAN_PENDLE_MARKETS {
        if mkt.expiry_ts_s <= block_timestamp_s {
            warn!(
                market = mkt.label,
                pendle_market = %mkt.pendle_market,
                expiry_ts_s = mkt.expiry_ts_s,
                block_timestamp_s,
                "erc4626_yield_arb live collector skipping expired Pendle market (H-J)"
            );
            continue;
        }
        let Some(p_info) = pendle_map.get(&mkt.pendle_market) else {
            warn!(
                market = mkt.label,
                pendle_market = %mkt.pendle_market,
                "erc4626_yield_arb live collector skipping Pendle market absent from active markets API (H-J)"
            );
            continue;
        };
        let Some(m_info) = morpho_map.get(&mkt.morpho_market_id) else {
            warn!(
                market = mkt.label,
                morpho_market_id = %mkt.morpho_market_id,
                "erc4626_yield_arb live collector skipping Pendle market missing from Morpho GraphQL"
            );
            continue;
        };
        active_markets.push((mkt, p_info, m_info));
    }

    let pendle_sdk_futs: Vec<_> = active_markets
        .iter()
        .map(|(mkt, _, _)| {
            fetch_pendle_sdk_swap_quote(
                &http,
                &collector_cfg.pendle_sdk_base_url,
                mkt.pendle_market,
                mkt.loan_token,
                mkt.pt_token,
                collector_cfg.pendle_quote_clip_loan_raw,
                strat_cfg.main_wallet,
                strat_cfg.max_slippage_bps,
            )
        })
        .collect();
    let pendle_sdk_results = futures_util::future::join_all(pendle_sdk_futs).await;

    for ((mkt, p_info, m_info), sdk_res) in active_markets.into_iter().zip(pendle_sdk_results) {
        let sdk_quote = match sdk_res {
            Ok(q) => q,
            Err(LiveYieldFetchError::HttpStatus { status, endpoint })
                if status == 400 || status == 404 || status == 410 =>
            {
                warn!(
                    market = mkt.label,
                    pendle_market = %mkt.pendle_market,
                    status,
                    endpoint = %endpoint,
                    "erc4626_yield_arb live collector skipping unavailable/expired Pendle SDK market (H-J)"
                );
                continue;
            }
            Err(err) => return Err(err),
        };
        let mc_mkt = mc_morpho_markets
            .get(&mkt.morpho_market_id)
            .ok_or(LiveYieldFetchError::MulticallSubcallFailed {
                context: "morpho.market",
            })?;
        let mc_pos = mc_morpho_positions
            .get(&mkt.morpho_market_id)
            .ok_or(LiveYieldFetchError::MulticallSubcallFailed {
                context: "morpho.position",
            })?;
        let yt_addr = *mc_pendle_yt
            .get(&mkt.pendle_market)
            .ok_or(LiveYieldFetchError::MulticallSubcallFailed {
                context: "pendle.readTokens",
            })?;
        let fair_nav_e8 = *mc_underlying_nav_e8
            .get(&mkt.underlying_address)
            .ok_or(LiveYieldFetchError::MulticallSubcallFailed {
                context: "underlying.convertToAssets",
            })?;

        // Reconcile exact on-chain Morpho debt from Multicall3 `position()` + `market()` (ceil!).
        let open_debt_raw = morpho_borrow_shares_to_assets_up(
            U256::from(mc_pos.borrow_shares),
            U256::from(mc_mkt.total_borrow_assets),
            U256::from(mc_mkt.total_borrow_shares),
        )
        .map_err(|e| LiveYieldFetchError::Decode {
            context: "morpho.reconcile_debt",
            reason: e.to_string(),
        })?;
        // Conservative utilization: max of on-chain Multicall3 and Morpho GraphQL!
        let onchain_util_bps = morpho_utilization_bps_ceil(
            U256::from(mc_mkt.total_borrow_assets),
            U256::from(mc_mkt.total_supply_assets),
        )
        .map_err(|e| LiveYieldFetchError::Decode {
            context: "morpho.onchain_utilization",
            reason: e.to_string(),
        })?;

        let pm_snap = PendleMorphoMarketSnapshot {
            label: mkt.label.to_string(),
            pendle_market: mkt.pendle_market,
            pt_token: mkt.pt_token_meta(),
            loan_token: mkt.loan_token_meta(),
            underlying_symbol: mkt.underlying_symbol.to_string(),
            underlying_address: mkt.underlying_address,
            underlying_spot_usd_e8: p_info.underlying_spot_usd_e8,
            underlying_fair_nav_usd_e8: fair_nav_e8,
            expiry_ts_s: mkt.expiry_ts_s,
            implied_apy_bps: p_info.implied_apy_bps,
            morpho_market_id: mkt.morpho_market_id,
            morpho_oracle: mkt.morpho_oracle,
            morpho_irm: mkt.morpho_irm,
            morpho_lltv_bps: mkt.morpho_lltv_bps,
            morpho_borrow_apy_spot_bps: m_info.borrow_apy_spot_bps,
            morpho_borrow_apy_7d_bps: m_info.borrow_apy_7d_bps,
            morpho_util_bps: m_info.util_bps.max(onchain_util_bps),
            morpho_avail_liq_usd_e8: m_info.avail_liq_usd_e8,
            entry_slippage_bps: sdk_quote.entry_slippage_bps,
            sdk_quote_loan_in_raw: collector_cfg.pendle_quote_clip_loan_raw,
            sdk_quote_pt_out_raw: sdk_quote.pt_out_raw,
            eth_usd_e8,
            yt_token: Some(yt_addr),
            pendle_swap_router: Some(sdk_quote.router),
            pendle_swap_calldata: Some(sdk_quote.calldata),
            pendle_redeem_router: None,
            pendle_redeem_calldata: None,
            open_collateral_pt_raw: Some(U256::from(mc_pos.collateral)),
            open_debt_loan_raw: Some(open_debt_raw),
            open_borrow_shares: Some(mc_pos.borrow_shares),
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
        base_fee_wei,
        timings,
        payload: DefiPayload::StateBatch { updates },
    }])
}

fn multicall_tag_name(tag: u32) -> &'static str {
    match tag {
        TAG_MULTICALL_BASEFEE => "Multicall3.getBasefee",
        TAG_MULTICALL_TIMESTAMP => "Multicall3.getCurrentBlockTimestamp",
        TAG_STRUSD_CONVERT_TO_ASSETS => "strUSD.convertToAssets",
        TAG_STRUSD_PREVIEW_REDEEM => "strUSD.previewRedeem",
        TAG_STRUSD_COOLDOWN_DURATION => "strUSD.cooldownDuration",
        TAG_STRUSD_TOTAL_ASSETS => "strUSD.totalAssets",
        TAG_STRUSD_REMAINING_DAILY_LOSS => "strUSD.remainingDailyLoss",
        TAG_SILO_TRUSD_BALANCE => "trUSD.balanceOf(silo)",
        t if (TAG_SLOT_COOLDOWN_BASE..TAG_SLOT_COOLDOWN_BASE + 7).contains(&t) => {
            "strUSD.cooldowns(slot)"
        }
        t if (TAG_MORPHO_MARKET_BASE..TAG_MORPHO_POSITION_BASE).contains(&t) => "morpho.market",
        t if (TAG_MORPHO_POSITION_BASE..TAG_PENDLE_TOKENS_BASE).contains(&t) => "morpho.position",
        t if (TAG_PENDLE_TOKENS_BASE..TAG_UNDERLYING_NAV_BASE).contains(&t) => "pendle.readTokens",
        t if (TAG_UNDERLYING_NAV_BASE..TAG_MULTICALL_BASEFEE).contains(&t) => {
            "underlying.convertToAssets"
        }
        _ => "multicall3.unknown",
    }
}

#[derive(Debug, Clone)]
struct KyberRouteQuote {
    amount_out: U256,
    route_summary: serde_json::Value,
}

#[derive(Debug, Clone)]
struct PendleSdkSwapQuote {
    pt_out_raw: U256,
    entry_slippage_bps: u32,
    router: Address,
    calldata: Bytes,
}

#[derive(Debug, Clone, Copy)]
struct ParsedPendleMarket {
    implied_apy_bps: i32,
    underlying_spot_usd_e8: i64,
}

#[derive(Debug, Clone, Copy)]
struct ParsedMorphoMarket {
    borrow_apy_spot_bps: i32,
    borrow_apy_7d_bps: i32,
    util_bps: u32,
    avail_liq_usd_e8: i128,
}

/// Conservative directional conversion at external API boundaries: rounds **DOWN** (`floor`),
/// used for yields and inflows so revenues are never overstated.
fn ratio_f64_to_bps_i32_floor(val: f64, field: &'static str) -> Result<i32, LiveYieldFetchError> {
    if !val.is_finite() || !(-100.0..=100.0).contains(&val) {
        return Err(LiveYieldFetchError::Decode {
            context: field,
            reason: format!("non-finite or out-of-range ratio {val}"),
        });
    }
    Ok((val * 10_000.0).floor() as i32)
}

/// Conservative directional conversion at external API boundaries: rounds **UP** (`ceil`),
/// used for borrow costs, utilization, and slippage so risks/costs are never understated.
fn ratio_f64_to_bps_i32_ceil(val: f64, field: &'static str) -> Result<i32, LiveYieldFetchError> {
    if !val.is_finite() || !(-100.0..=100.0).contains(&val) {
        return Err(LiveYieldFetchError::Decode {
            context: field,
            reason: format!("non-finite or out-of-range ratio {val}"),
        });
    }
    Ok((val * 10_000.0).ceil() as i32)
}

/// Conservative USD conversion rounding **DOWN** (`floor`) for liquidity and spot prices.
fn usd_f64_to_e8_floor(val: f64, field: &'static str) -> Result<i128, LiveYieldFetchError> {
    if !val.is_finite() || !(0.0..=1e15).contains(&val) {
        return Err(LiveYieldFetchError::Decode {
            context: field,
            reason: format!("non-finite or out-of-range USD amount {val}"),
        });
    }
    Ok((val * 100_000_000.0).floor() as i128)
}

fn parse_u256_dec_or_hex(s: &str, context: &'static str) -> Result<U256, LiveYieldFetchError> {
    let trimmed = s.trim();
    let parsed = if let Some(hex_str) = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
    {
        U256::from_str_radix(hex_str, 16)
    } else {
        U256::from_str_radix(trimmed, 10)
    };
    parsed.map_err(|e| LiveYieldFetchError::Decode {
        context,
        reason: format!("invalid U256 '{trimmed}': {e}"),
    })
}

fn parse_hex_calldata(s: &str, context: &'static str) -> Result<Bytes, LiveYieldFetchError> {
    let trimmed = s.trim();
    let stripped = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
        .unwrap_or(trimmed);
    if stripped.is_empty() {
        return Err(LiveYieldFetchError::Decode {
            context,
            reason: "empty router calldata".into(),
        });
    }
    let decoded = alloy_primitives::hex::decode(stripped).map_err(|e| LiveYieldFetchError::Decode {
        context,
        reason: format!("invalid hex calldata: {e}"),
    })?;
    Ok(Bytes::from(decoded))
}

async fn fetch_kyberswap_route(
    http: &reqwest::Client,
    routes_url: &str,
    token_in: Address,
    token_out: Address,
    amount_in: U256,
    excluded_sources: Option<&str>,
) -> Result<KyberRouteQuote, LiveYieldFetchError> {
    let mut query = vec![
        ("tokenIn", format!("{token_in:#x}")),
        ("tokenOut", format!("{token_out:#x}")),
        ("amountIn", amount_in.to_string()),
    ];
    if let Some(excl) = excluded_sources {
        query.push(("excludedSources", excl.to_string()));
    }

    let resp = http
        .get(routes_url)
        .query(&query)
        .send()
        .await
        .map_err(|source| LiveYieldFetchError::Http {
            endpoint: "kyberswap_routes",
            reason: source.without_url().to_string(),
        })?;
    let status = resp.status().as_u16();
    if !resp.status().is_success() {
        return Err(LiveYieldFetchError::HttpStatus {
            endpoint: "kyberswap_routes",
            status,
        });
    }

    #[derive(Deserialize)]
    struct KyberResp {
        code: i64,
        #[serde(default)]
        message: String,
        data: Option<KyberData>,
    }
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct KyberData {
        route_summary: Option<serde_json::Value>,
    }

    let parsed: KyberResp = resp.json().await.map_err(|source| LiveYieldFetchError::Http {
        endpoint: "kyberswap_routes",
        reason: source.without_url().to_string(),
    })?;
    if parsed.code != 0 {
        return Err(LiveYieldFetchError::Decode {
            context: "kyberswap_routes",
            reason: format!("non-zero KyberSwap code {}: {}", parsed.code, parsed.message),
        });
    }
    let route_summary = parsed
        .data
        .and_then(|d| d.route_summary)
        .ok_or_else(|| LiveYieldFetchError::Decode {
            context: "kyberswap_routes",
            reason: "missing data.routeSummary in KyberSwap response".into(),
        })?;
    let amount_out_str = route_summary
        .get("amountOut")
        .and_then(|v| v.as_str())
        .ok_or_else(|| LiveYieldFetchError::Decode {
            context: "kyberswap_routes.amountOut",
            reason: "missing string amountOut in routeSummary".into(),
        })?;
    let amount_out = parse_u256_dec_or_hex(amount_out_str, "kyberswap_routes.amountOut")?;
    if amount_out.is_zero() {
        return Err(LiveYieldFetchError::Decode {
            context: "kyberswap_routes.amountOut",
            reason: "KyberSwap returned zero amountOut".into(),
        });
    }
    Ok(KyberRouteQuote {
        amount_out,
        route_summary,
    })
}

async fn build_kyberswap_route(
    http: &reqwest::Client,
    build_url: &str,
    route_summary: &serde_json::Value,
    sender_and_recipient: Address,
    slippage_bps: u32,
) -> Result<(Address, Bytes), LiveYieldFetchError> {
    let addr_hex = format!("{sender_and_recipient:#x}");
    let body = serde_json::json!({
        "routeSummary": route_summary,
        "sender": addr_hex,
        "recipient": addr_hex,
        "slippageTolerance": slippage_bps,
    });
    let resp = http
        .post(build_url)
        .json(&body)
        .send()
        .await
        .map_err(|source| LiveYieldFetchError::Http {
            endpoint: "kyberswap_route_build",
            reason: source.without_url().to_string(),
        })?;
    let status = resp.status().as_u16();
    if !resp.status().is_success() {
        return Err(LiveYieldFetchError::HttpStatus {
            endpoint: "kyberswap_route_build",
            status,
        });
    }

    #[derive(Deserialize)]
    struct BuildResp {
        code: i64,
        #[serde(default)]
        message: String,
        data: Option<BuildData>,
    }
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct BuildData {
        router_address: Option<String>,
        data: Option<String>,
    }

    let parsed: BuildResp = resp.json().await.map_err(|source| LiveYieldFetchError::Http {
        endpoint: "kyberswap_route_build",
        reason: source.without_url().to_string(),
    })?;
    if parsed.code != 0 {
        return Err(LiveYieldFetchError::Decode {
            context: "kyberswap_route_build",
            reason: format!("non-zero KyberSwap build code {}: {}", parsed.code, parsed.message),
        });
    }
    let data = parsed.data.ok_or_else(|| LiveYieldFetchError::Decode {
        context: "kyberswap_route_build",
        reason: "missing data object in KyberSwap build response".into(),
    })?;
    let router_str = data
        .router_address
        .ok_or_else(|| LiveYieldFetchError::Decode {
            context: "kyberswap_route_build.routerAddress",
            reason: "missing routerAddress".into(),
        })?;
    let router = router_str
        .parse::<Address>()
        .map_err(|e| LiveYieldFetchError::Decode {
            context: "kyberswap_route_build.routerAddress",
            reason: e.to_string(),
        })?;
    if router == Address::ZERO {
        return Err(LiveYieldFetchError::Decode {
            context: "kyberswap_route_build.routerAddress",
            reason: "routerAddress must be non-zero".into(),
        });
    }
    let calldata_hex = data.data.ok_or_else(|| LiveYieldFetchError::Decode {
        context: "kyberswap_route_build.data",
        reason: "missing calldata".into(),
    })?;
    let calldata = parse_hex_calldata(&calldata_hex, "kyberswap_route_build.data")?;
    Ok((router, calldata))
}

#[allow(clippy::too_many_arguments)]
async fn fetch_pendle_sdk_swap_quote(
    http: &reqwest::Client,
    sdk_base_url: &str,
    pendle_market: Address,
    token_in: Address,
    token_out: Address,
    amount_in: U256,
    receiver: Address,
    slippage_bps: u32,
) -> Result<PendleSdkSwapQuote, LiveYieldFetchError> {
    let base = sdk_base_url.trim_end_matches('/');
    let url = format!("{base}/markets/{pendle_market:#x}/swap");
    // Pendle SDK expects fractional slippage (e.g. 0.0025 for 25 bps).
    let slippage_str = format!("{:.6}", (slippage_bps as f64) / 10_000.0);
    let resp = http
        .get(&url)
        .query(&[
            ("receiver", format!("{receiver:#x}")),
            ("slippage", slippage_str),
            ("tokenIn", format!("{token_in:#x}")),
            ("tokenOut", format!("{token_out:#x}")),
            ("amountIn", amount_in.to_string()),
        ])
        .send()
        .await
        .map_err(|source| LiveYieldFetchError::Http {
            endpoint: "pendle_sdk_swap",
            reason: source.without_url().to_string(),
        })?;
    let status = resp.status().as_u16();
    if !resp.status().is_success() {
        return Err(LiveYieldFetchError::HttpStatus {
            endpoint: "pendle_sdk_swap",
            status,
        });
    }

    #[derive(Deserialize)]
    struct SdkResp {
        tx: Option<SdkTx>,
        data: Option<SdkData>,
    }
    #[derive(Deserialize)]
    struct SdkTx {
        to: Option<String>,
        data: Option<String>,
    }
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct SdkData {
        amount_out: Option<String>,
        price_impact: Option<f64>,
    }

    let parsed: SdkResp = resp.json().await.map_err(|source| LiveYieldFetchError::Http {
        endpoint: "pendle_sdk_swap",
        reason: source.without_url().to_string(),
    })?;
    let data = parsed.data.ok_or_else(|| LiveYieldFetchError::Decode {
        context: "pendle_sdk_swap.data",
        reason: "missing data in Pendle SDK swap response".into(),
    })?;
    let amount_out_str = data
        .amount_out
        .ok_or_else(|| LiveYieldFetchError::Decode {
            context: "pendle_sdk_swap.amountOut",
            reason: "missing amountOut".into(),
        })?;
    let pt_out_raw = parse_u256_dec_or_hex(&amount_out_str, "pendle_sdk_swap.amountOut")?;
    if pt_out_raw.is_zero() {
        return Err(LiveYieldFetchError::Decode {
            context: "pendle_sdk_swap.amountOut",
            reason: "Pendle SDK returned zero amountOut".into(),
        });
    }
    let price_impact = data
        .price_impact
        .ok_or_else(|| LiveYieldFetchError::Decode {
            context: "pendle_sdk_swap.priceImpact",
            reason: "missing priceImpact".into(),
        })?;
    let impact_bps_i32 =
        ratio_f64_to_bps_i32_ceil(price_impact.abs(), "pendle_sdk_swap.priceImpact")?;
    let entry_slippage_bps =
        u32::try_from(impact_bps_i32.max(0)).map_err(|_| LiveYieldFetchError::Decode {
            context: "pendle_sdk_swap.priceImpact",
            reason: format!("negative or overflowing priceImpact {impact_bps_i32}"),
        })?;

    let tx = parsed.tx.ok_or_else(|| LiveYieldFetchError::Decode {
        context: "pendle_sdk_swap.tx",
        reason: "missing tx object in Pendle SDK swap response".into(),
    })?;
    let router_str = tx.to.ok_or_else(|| LiveYieldFetchError::Decode {
        context: "pendle_sdk_swap.tx.to",
        reason: "missing tx.to".into(),
    })?;
    let router = router_str
        .parse::<Address>()
        .map_err(|e| LiveYieldFetchError::Decode {
            context: "pendle_sdk_swap.tx.to",
            reason: e.to_string(),
        })?;
    if router == Address::ZERO {
        return Err(LiveYieldFetchError::Decode {
            context: "pendle_sdk_swap.tx.to",
            reason: "tx.to must be non-zero".into(),
        });
    }
    let calldata_str = tx.data.ok_or_else(|| LiveYieldFetchError::Decode {
        context: "pendle_sdk_swap.tx.data",
        reason: "missing tx.data".into(),
    })?;
    let calldata = parse_hex_calldata(&calldata_str, "pendle_sdk_swap.tx.data")?;

    Ok(PendleSdkSwapQuote {
        pt_out_raw,
        entry_slippage_bps,
        router,
        calldata,
    })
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
            reason: source.without_url().to_string(),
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
    #[serde(rename_all = "camelCase")]
    struct PendleItem {
        address: String,
        details: Option<PendleDetails>,
        underlying_asset: Option<PendleAsset>,
    }
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct PendleDetails {
        implied_apy: Option<f64>,
        underlying_price: Option<f64>,
    }
    #[derive(Deserialize)]
    struct PendleAsset {
        price: Option<PendlePrice>,
    }
    #[derive(Deserialize)]
    struct PendlePrice {
        usd: Option<f64>,
    }

    let parsed: PendleResp = resp.json().await.map_err(|source| LiveYieldFetchError::Http {
        endpoint: "pendle_active_markets",
        reason: source.without_url().to_string(),
    })?;

    let mut out = BTreeMap::new();
    for item in parsed.markets {
        let Ok(addr) = item.address.parse::<Address>() else {
            continue;
        };
        let is_target = VERIFIED_CLEAN_PENDLE_MARKETS
            .iter()
            .any(|m| m.pendle_market == addr);
        if !is_target {
            continue;
        }
        let details = item.details.ok_or_else(|| LiveYieldFetchError::Decode {
            context: "pendle.details",
            reason: format!("missing details for Pendle market {addr}"),
        })?;
        let apy = details
            .implied_apy
            .ok_or_else(|| LiveYieldFetchError::Decode {
                context: "pendle.impliedApy",
                reason: format!("missing impliedApy for Pendle market {addr}"),
            })?;
        let implied_apy_bps = ratio_f64_to_bps_i32_floor(apy, "pendle.impliedApy")?;
        let spot_f64 = details
            .underlying_price
            .or_else(|| {
                item.underlying_asset
                    .and_then(|a| a.price)
                    .and_then(|p| p.usd)
            })
            .ok_or_else(|| LiveYieldFetchError::Decode {
                context: "pendle.underlyingPrice",
                reason: format!("missing underlying spot USD price for Pendle market {addr}"),
            })?;
        let spot_i128 = usd_f64_to_e8_floor(spot_f64, "pendle.underlyingPrice")?;
        let underlying_spot_usd_e8 =
            i64::try_from(spot_i128).map_err(|_| LiveYieldFetchError::Decode {
                context: "pendle.underlyingPrice",
                reason: format!("underlying price {spot_i128} overflows i64"),
            })?;
        if underlying_spot_usd_e8 <= 0 {
            return Err(LiveYieldFetchError::Decode {
                context: "pendle.underlyingPrice",
                reason: format!("non-positive underlying price for {addr}"),
            });
        }
        out.insert(
            addr,
            ParsedPendleMarket {
                implied_apy_bps,
                underlying_spot_usd_e8,
            },
        );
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
            reason: source.without_url().to_string(),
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
        errors: Option<Vec<serde_json::Value>>,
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
        reason: source.without_url().to_string(),
    })?;

    // Fail loudly on GraphQL errors!
    if let Some(errs) = parsed.errors
        && !errs.is_empty()
    {
        return Err(LiveYieldFetchError::Decode {
            context: "morpho_blue_graphql",
            reason: format!("GraphQL errors: {errs:?}"),
        });
    }

    let items = parsed
        .data
        .and_then(|d| d.markets)
        .map(|m| m.items)
        .ok_or_else(|| LiveYieldFetchError::Decode {
            context: "morpho_blue_graphql",
            reason: "missing data.markets in Morpho GraphQL response".into(),
        })?;

    let mut out = BTreeMap::new();
    for item in items {
        let mid = item
            .market_id
            .parse::<B256>()
            .map_err(|e| LiveYieldFetchError::Decode {
                context: "morpho.marketId",
                reason: e.to_string(),
            })?;
        let st = item.state.ok_or_else(|| LiveYieldFetchError::Decode {
            context: "morpho.state",
            reason: format!("missing state for Morpho market {mid:#x}"),
        })?;
        // ZERO `.unwrap_or(0.0)` silent defaults!
        let spot_apy = st
            .net_borrow_apy
            .or(st.borrow_apy)
            .ok_or_else(|| LiveYieldFetchError::Decode {
                context: "morpho.netBorrowApy",
                reason: format!("missing borrowApy/netBorrowApy for Morpho market {mid:#x}"),
            })?;
        let weekly_apy = st
            .weekly_net_borrow_apy
            .ok_or_else(|| LiveYieldFetchError::Decode {
                context: "morpho.weeklyNetBorrowApy",
                reason: format!("missing weeklyNetBorrowApy for Morpho market {mid:#x}"),
            })?;
        let util = st.utilization.ok_or_else(|| LiveYieldFetchError::Decode {
            context: "morpho.utilization",
            reason: format!("missing utilization for Morpho market {mid:#x}"),
        })?;
        let avail_usd = st
            .liquidity_assets_usd
            .ok_or_else(|| LiveYieldFetchError::Decode {
                context: "morpho.liquidityAssetsUsd",
                reason: format!("missing liquidityAssetsUsd for Morpho market {mid:#x}"),
            })?;

        // Conservative directional rounding: ceil for costs/utilization, floor for available liquidity!
        let borrow_apy_spot_bps = ratio_f64_to_bps_i32_ceil(spot_apy, "morpho.netBorrowApy")?;
        let borrow_apy_7d_bps =
            ratio_f64_to_bps_i32_ceil(weekly_apy, "morpho.weeklyNetBorrowApy")?;
        let util_bps_i32 = ratio_f64_to_bps_i32_ceil(util, "morpho.utilization")?;
        if util_bps_i32 < 0 {
            return Err(LiveYieldFetchError::Decode {
                context: "morpho.utilization",
                reason: format!("negative utilization {util_bps_i32}"),
            });
        }
        let util_bps = u32::try_from(util_bps_i32).map_err(|_| LiveYieldFetchError::Decode {
            context: "morpho.utilization",
            reason: format!("utilization {util_bps_i32} overflows u32"),
        })?;
        let avail_liq_usd_e8 = usd_f64_to_e8_floor(avail_usd, "morpho.liquidityAssetsUsd")?;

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
