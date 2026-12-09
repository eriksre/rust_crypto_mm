use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

use alloy_primitives::{Address, B256, Bytes, U256};
use alloy_sol_types::{SolCall, SolValue};
use mm_core::{EventTimings, MonotonicClock};
use mm_defi_core::{
    BroadcastMode, ChainId, DefiEvent, DefiExecutor, DefiIntent, DefiPayload, DefiRiskGuard,
    DefiRiskLimits, DefiStrategy, GuardedDefiExecutor, StateUpdate, TokenMeta, TxOutcome, TxStatus,
    UsdE8, Wei,
};
use mm_defi_evm::protocols::erc4626_pendle::{
    IMorphoBlue, IStakedTrUsd, MORPHO_ADAPTIVE_CURVE_IRM_ETH, MORPHO_BLUE_ETH,
    MORPHO_MARKET_PT_FXSAVE_29APR2027_USDC, MORPHO_ORACLE_PT_FXSAVE_29APR2027,
    PENDLE_MARKET_FXSAVE_29APR2027, PT_FXSAVE_29APR2027, SECONDS_PER_DAY,
    STRUSD_HARD_EXPOSURE_CAP_USD_E8, STRUSD_VAULT, TRUSD_TOKEN, USDC_ETH,
};
use mm_defi_replay::{
    PaperShadowExecutor, ReplayStressConfig, read_fixture_events, run_replay_with_delays,
};
use mm_defi_strategies::erc4626_yield_arb::{
    Erc4626YieldArb, Erc4626YieldArbConfig, PENDLE_MORPHO_SNAPSHOT_KIND, PendleMorphoMarketSnapshot,
    PendleRejectReason, STRUSD_SNAPSHOT_KIND, StrUsdBreakerReason, StrUsdSlotState, StrUsdSnapshot,
};
use mm_defi_strategies::{build_strategy, list_strategies};
use parking_lot::Mutex;

const BASE_BLOCK: u64 = 26_592_743;
const BASE_TS_S: u64 = 1_796_820_671; // 2026-12-09T12:51:24Z

fn fixture_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/erc4626_yield_arb_replay.jsonl")
}

fn example_config_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../config/defi_erc4626_yield_arb.example.yaml")
}

fn ethereum_yield_risk_limits() -> DefiRiskLimits {
    DefiRiskLimits {
        max_tx_notional_usd_e8: 500_000_000_000,         // $5,000 per tx
        max_strategy_inventory_usd_e8: 5_000_000_000_000, // $50,000 total pool
        max_daily_loss_e8: 4_000_000_000,                 // $40 hard loss cap
        max_daily_gas_burn_usd_e8: 2_500_000_000,         // $25 daily gas burn
        max_gas_usd_per_tx_e8: 1_000_000_000,             // $10 max gas per ETH tx
        max_gas_price_wei: 100_000_000_000,               // 100 gwei
        max_gas_limit: 1_800_000,
        min_net_profit_usd_e8: 50_000_000,                // $0.50 floor
        min_net_profit_bps: 10,                           // 10 bps floor
        max_slippage_bps: 30,
        max_consecutive_reverts: 3,
        max_pending_nonces: 2,
        max_txs_per_window: 10,
        rate_window_ns: 60_000_000_000,
        max_state_age_ns: 30_000_000_000,
        heartbeat_timeout_ns: 60_000_000_000,
        min_healthy_ws_providers: 1,
        max_head_skew_blocks: 2,
        require_eth_call_sim: true,
        allow_sim_waiver: false,
        allowed_fee_on_transfer_tokens: Vec::new(),
        allowed_rebasing_tokens: Vec::new(),
        ..DefiRiskLimits::default()
    }
}

fn healthy_strusd_snapshot() -> StrUsdSnapshot {
    StrUsdSnapshot {
        convert_to_assets_e18: U256::from(1_046_248_475_280_435_906u128),
        preview_redeem_e18: U256::from(1_046_248_475_280_435_906u128),
        cooldown_duration_s: 604_800,
        total_assets_raw: U256::from(54_924_047_086_269_404_581_118_974u128),
        silo_trusd_raw: U256::from(11_103_229_125_540_186_333_072_972u128), // 20.21%
        remaining_daily_loss_raw: U256::from(2_746_202_354_313_470_229_055_948u128),
        trusd_spot_usd_e8: 99_850_000, // $0.9985
        eth_usd_e8: 300_000_000_000,   // $3,000
        quote_in_usdc_raw: U256::from(25_000_000_000u64),
        quote_out_strusd_raw: U256::from(23_996_535_982_765_240_000_000u128),
        quote_exit_usdc_raw: U256::from(25_106_330_000u64), // +42.53 bps
        slot_cooldowns: Vec::new(),
    }
}

fn wrap_state_event(block: u64, ts_s: u64, kind: &str, payload_json: String) -> DefiEvent {
    DefiEvent {
        chain: ChainId::Ethereum,
        block_number: block,
        block_hash: B256::repeat_byte((block & 0xFF) as u8),
        block_timestamp_s: ts_s,
        base_fee_wei: Wei(691_579_979), // 0.69 gwei measured live
        timings: EventTimings::from_wire(
            (block - BASE_BLOCK + 1) * 12_000_000_000,
            (ts_s as i64) * 1_000_000_000,
            0,
        ),
        payload: DefiPayload::StateBatch {
            updates: vec![StateUpdate::CustomJson {
                kind: kind.to_string(),
                data_json: payload_json,
            }],
        },
    }
}

#[test]
fn registry_loads_example_yaml_and_rejects_invalid_caps_or_duplicate_slots() {
    let meta = list_strategies();
    assert!(meta.iter().any(|m| m.id == "erc4626_yield_arb"));

    let strat = build_strategy("erc4626_yield_arb", Some(&example_config_path()))
        .expect("example YAML must parse and validate cleanly");
    assert_eq!(strat.id(), "erc4626_yield_arb");
    assert_eq!(strat.required_chains(), &[ChainId::Ethereum]);
    assert!(
        !strat.state_read_specs(ChainId::Ethereum).is_empty(),
        "Ethereum Multicall3 read batch must be populated"
    );
    assert!(strat.state_read_specs(ChainId::HyperEvm).is_empty());

    // Hard cap violation (> $20,000) must fail loudly.
    let bad_cap = Erc4626YieldArbConfig {
        strusd_max_total_exposure_usd_e8: STRUSD_HARD_EXPOSURE_CAP_USD_E8 + 1,
        ..Erc4626YieldArbConfig::default()
    };
    assert!(Erc4626YieldArb::try_new(bad_cap).is_err());

    // Duplicate slot wallet would allow cooldownEnd resets -> must fail loudly.
    let mut dup_slot = Erc4626YieldArbConfig::default();
    dup_slot.slot_wallets[3] = dup_slot.slot_wallets[0];
    assert!(Erc4626YieldArb::try_new(dup_slot).is_err());

    // Non-HTTPS MEV RPC URL must fail loudly.
    let bad_rpc = Erc4626YieldArbConfig {
        mev_protect_rpc_url: "http://insecure.rpc".to_string(),
        ..Erc4626YieldArbConfig::default()
    };
    assert!(Erc4626YieldArb::try_new(bad_rpc).is_err());
}

#[test]
fn strusd_seven_slot_rotation_never_resets_active_cooldown_and_respects_20k_hard_cap() {
    // Configure $3,500/day tranche with $20,000 hard cap:
    // Days 0..4 enter $3,500 each ($17,500), Day 5 caps cleanly to remaining $2,500 ($20,000 exact),
    // Day 6 skips because headroom is $0 (< min_tranche), and same-day repeat never resets cooldownEnd!
    let cfg = Erc4626YieldArbConfig {
        strusd_tranche_size_usd_e8: UsdE8::from_dollars(3_500).0,
        strusd_max_total_exposure_usd_e8: STRUSD_HARD_EXPOSURE_CAP_USD_E8,
        ..Erc4626YieldArbConfig::default()
    };
    let mut strat = Erc4626YieldArb::try_new(cfg).unwrap();
    let snap = healthy_strusd_snapshot();
    let snap_json = serde_json::to_string(&snap).unwrap();

    let mut out = Vec::new();
    for day in 0u64..7 {
        out.clear();
        let ev = wrap_state_event(
            BASE_BLOCK + day * 10,
            BASE_TS_S + day * SECONDS_PER_DAY,
            STRUSD_SNAPSHOT_KIND,
            snap_json.clone(),
        );
        strat.on_event(&ev, &mut out);

        if day < 6 {
            assert_eq!(out.len(), 1, "day {day} should emit exactly one cooldownShares tx");
            let DefiIntent::EvmTx(tx) = &out[0] else {
                panic!("expected EvmTx");
            };
            assert_eq!(tx.to, STRUSD_VAULT);
            assert_eq!(&tx.calldata[..4], &IStakedTrUsd::cooldownSharesCall::SELECTOR);
            assert_eq!(tx.broadcast_mode, BroadcastMode::MevProtectOnly);
            assert!(tx.min_out_guard.is_some());
        } else {
            assert!(
                out.is_empty(),
                "day 6 must NOT exceed $20,000 hard cap across 7 slots"
            );
        }

        // Same-day repeat event MUST NOT emit a second cooldownShares (would reset cooldownEnd!).
        out.clear();
        let same_day_ev = wrap_state_event(
            BASE_BLOCK + day * 10 + 1,
            BASE_TS_S + day * SECONDS_PER_DAY + 600,
            STRUSD_SNAPSHOT_KIND,
            snap_json.clone(),
        );
        strat.on_event(&same_day_ev, &mut out);
        assert!(
            out.is_empty(),
            "same-day repeat on day {day} must never reset an active slot"
        );
    }

    assert_eq!(
        strat.active_strusd_exposure_usd_e8(),
        UsdE8(STRUSD_HARD_EXPOSURE_CAP_USD_E8),
        "total active strUSD exposure must cap at exactly $20,000"
    );
    assert!(strat.telemetry().strusd_slot_busy_skips >= 6);
    assert!(strat.telemetry().strusd_cap_skips >= 1);

    // Advance to Day 7 (`BASE_TS_S + 7d`): day-0 slot matures -> MUST emit `unstake(main_wallet)`!
    out.clear();
    let day7_ev = wrap_state_event(
        BASE_BLOCK + 100,
        BASE_TS_S + 7 * SECONDS_PER_DAY,
        STRUSD_SNAPSHOT_KIND,
        snap_json.clone(),
    );
    strat.on_event(&day7_ev, &mut out);
    assert_eq!(out.len(), 1, "day 7 must emit unstake for matured slot");
    let DefiIntent::EvmTx(unstake_tx) = &out[0] else {
        panic!("expected EvmTx");
    };
    assert_eq!(&unstake_tx.calldata[..4], &IStakedTrUsd::unstakeCall::SELECTOR);
    assert_eq!(unstake_tx.broadcast_mode, BroadcastMode::MevProtectOnly);
    assert!(!unstake_tx.is_inventory_expanding);
    let (guard_token, guard_amt) = unstake_tx.min_out_guard.expect("min_out_guard required");
    assert_eq!(guard_token, TRUSD_TOKEN);
    assert!(!guard_amt.is_zero());

    // Confirm unstake -> slot returns to Idle and exposure drops below $20k.
    strat.on_tx_outcome(&TxOutcome {
        intent_id: 0,
        strategy_id: strat.id().to_string(),
        venue: mm_defi_core::ExecutionVenue::Evm(ChainId::Ethereum),
        tx_hash: B256::repeat_byte(0xAA),
        status: TxStatus::Confirmed,
        block_number: Some(BASE_BLOCK + 101),
        gas_used: 140_000,
        realized_gas_cost_usd_e8: UsdE8::from_cents(30),
        realized_pnl_usd_e8: UsdE8::from_dollars(12),
        inventory_delta_usd_e8: UsdE8::from_dollars(-3_500),
        reason: None,
    });
    let day0_slot_idx = ((BASE_TS_S / SECONDS_PER_DAY) % 7) as usize;
    assert_eq!(strat.slots()[day0_slot_idx], StrUsdSlotState::Idle);
    assert!(strat.active_strusd_exposure_usd_e8().0 < STRUSD_HARD_EXPOSURE_CAP_USD_E8);
}

#[test]
fn strusd_all_five_credit_and_run_circuit_breakers_halt_entry_independently() {
    // 1. Silo ratio > 35% (40%)
    {
        let mut strat = Erc4626YieldArb::try_new(Erc4626YieldArbConfig::default()).unwrap();
        let mut snap = healthy_strusd_snapshot();
        snap.silo_trusd_raw = U256::from(21_969_618_834_507_761_832_447_590u128); // 40%
        let ev = wrap_state_event(
            BASE_BLOCK,
            BASE_TS_S,
            STRUSD_SNAPSHOT_KIND,
            serde_json::to_string(&snap).unwrap(),
        );
        let mut out = Vec::new();
        strat.on_event(&ev, &mut out);
        assert!(out.is_empty());
        assert!(matches!(
            strat.last_strusd_breaker(),
            Some(StrUsdBreakerReason::SiloRatioExceeded { ratio_bps, max_bps: 3500 })
                if *ratio_bps >= 4000
        ));
    }

    // 2. trUSD spot < $0.995
    {
        let mut strat = Erc4626YieldArb::try_new(Erc4626YieldArbConfig::default()).unwrap();
        let mut snap = healthy_strusd_snapshot();
        snap.trusd_spot_usd_e8 = 99_400_000; // $0.994
        let ev = wrap_state_event(
            BASE_BLOCK,
            BASE_TS_S,
            STRUSD_SNAPSHOT_KIND,
            serde_json::to_string(&snap).unwrap(),
        );
        let mut out = Vec::new();
        strat.on_event(&ev, &mut out);
        assert!(out.is_empty());
        assert!(matches!(
            strat.last_strusd_breaker(),
            Some(StrUsdBreakerReason::TrUsdDepegged {
                spot_usd_e8: 99_400_000,
                min_usd_e8: 99_500_000
            })
        ));
    }

    // 3. cooldownDuration > 604_800s
    {
        let mut strat = Erc4626YieldArb::try_new(Erc4626YieldArbConfig::default()).unwrap();
        let mut snap = healthy_strusd_snapshot();
        snap.cooldown_duration_s = 604_801;
        let ev = wrap_state_event(
            BASE_BLOCK,
            BASE_TS_S,
            STRUSD_SNAPSHOT_KIND,
            serde_json::to_string(&snap).unwrap(),
        );
        let mut out = Vec::new();
        strat.on_event(&ev, &mut out);
        assert!(out.is_empty());
        assert!(matches!(
            strat.last_strusd_breaker(),
            Some(StrUsdBreakerReason::CooldownDurationExtended {
                duration_s: 604_801,
                max_s: 604_800
            })
        ));
    }

    // 4. Hidden exit fee: previewRedeem < convertToAssets
    {
        let mut strat = Erc4626YieldArb::try_new(Erc4626YieldArbConfig::default()).unwrap();
        let mut snap = healthy_strusd_snapshot();
        snap.preview_redeem_e18 = snap.convert_to_assets_e18 - U256::from(1u64);
        let ev = wrap_state_event(
            BASE_BLOCK,
            BASE_TS_S,
            STRUSD_SNAPSHOT_KIND,
            serde_json::to_string(&snap).unwrap(),
        );
        let mut out = Vec::new();
        strat.on_event(&ev, &mut out);
        assert!(out.is_empty());
        assert!(matches!(
            strat.last_strusd_breaker(),
            Some(StrUsdBreakerReason::HiddenExitFeeDetected { .. })
        ));
    }

    // 5. ANY downward tick in convertToAssets (`reportLoss` sticky latch!)
    {
        let mut strat = Erc4626YieldArb::try_new(Erc4626YieldArbConfig::default()).unwrap();
        let healthy = healthy_strusd_snapshot();
        let mut out = Vec::new();
        strat.on_event(
            &wrap_state_event(
                BASE_BLOCK,
                BASE_TS_S,
                STRUSD_SNAPSHOT_KIND,
                serde_json::to_string(&healthy).unwrap(),
            ),
            &mut out,
        );
        assert_eq!(out.len(), 1, "initial healthy tick enters slot 0");

        // Next day: convertToAssets drops -50 bps (`reportLoss` event)
        let mut loss_snap = healthy.clone();
        loss_snap.convert_to_assets_e18 = U256::from(1_041_017_232_904_033_726u128);
        loss_snap.preview_redeem_e18 = loss_snap.convert_to_assets_e18;
        out.clear();
        strat.on_event(
            &wrap_state_event(
                BASE_BLOCK + 1,
                BASE_TS_S + SECONDS_PER_DAY,
                STRUSD_SNAPSHOT_KIND,
                serde_json::to_string(&loss_snap).unwrap(),
            ),
            &mut out,
        );
        assert!(out.is_empty());
        assert!(strat.is_strusd_loss_latched());
        assert!(matches!(
            strat.last_strusd_breaker(),
            Some(StrUsdBreakerReason::ReportLossLatched { .. })
        ));

        // Even if convertToAssets ticks back up on Day 2, latch MUST remain engaged!
        let mut recovery_snap = healthy;
        recovery_snap.convert_to_assets_e18 = U256::from(1_047_000_000_000_000_000u128);
        recovery_snap.preview_redeem_e18 = recovery_snap.convert_to_assets_e18;
        out.clear();
        strat.on_event(
            &wrap_state_event(
                BASE_BLOCK + 2,
                BASE_TS_S + 2 * SECONDS_PER_DAY,
                STRUSD_SNAPSHOT_KIND,
                serde_json::to_string(&recovery_snap).unwrap(),
            ),
            &mut out,
        );
        assert!(out.is_empty(), "sticky reportLoss latch must stay halted until operator reset");

        // Yet at Day 7, the already-cooling Day 0 tranche MUST still be allowed to unstake!
        out.clear();
        strat.on_event(
            &wrap_state_event(
                BASE_BLOCK + 3,
                BASE_TS_S + 7 * SECONDS_PER_DAY,
                STRUSD_SNAPSHOT_KIND,
                serde_json::to_string(&recovery_snap).unwrap(),
            ),
            &mut out,
        );
        assert_eq!(out.len(), 1, "mature cooldown must still unstake even when entry latch is tripped");
        let DefiIntent::EvmTx(tx) = &out[0] else {
            panic!("expected EvmTx");
        };
        assert_eq!(&tx.calldata[..4], &IStakedTrUsd::unstakeCall::SELECTOR);
    }
}

#[test]
fn pendle_6dec_vs_18dec_pt_normalization_and_spot_carry_deleverage_trigger() {
    let mut strat = Erc4626YieldArb::try_new(Erc4626YieldArbConfig::default()).unwrap();

    // 1. Clean 6-dec PT market (testing decimal normalization directly in strategy min_out_guard)
    let pt_6dec_addr = Address::repeat_byte(0x66);
    let mkt_6dec_id = B256::repeat_byte(0x66);
    let snap_6dec = PendleMorphoMarketSnapshot {
        label: "PT-clean6d-30JUN2027".to_string(),
        pendle_market: Address::repeat_byte(0x65),
        pt_token: TokenMeta::new(ChainId::Ethereum, pt_6dec_addr, 6, false, false).unwrap(),
        loan_token: TokenMeta::new(ChainId::Ethereum, USDC_ETH, 6, false, false).unwrap(),
        underlying_symbol: "clean6d".to_string(),
        underlying_address: Address::repeat_byte(0x64),
        underlying_spot_usd_e8: 100_000_000,
        underlying_fair_nav_usd_e8: 100_000_000,
        expiry_ts_s: BASE_TS_S + 120 * SECONDS_PER_DAY,
        implied_apy_bps: 750,
        morpho_market_id: mkt_6dec_id,
        morpho_oracle: Address::repeat_byte(0x63),
        morpho_irm: MORPHO_ADAPTIVE_CURVE_IRM_ETH,
        morpho_lltv_bps: 9_150,
        morpho_borrow_apy_spot_bps: 350,
        morpho_borrow_apy_7d_bps: 350,
        morpho_util_bps: 8_500,
        morpho_avail_liq_usd_e8: UsdE8::from_dollars(500_000).0,
        entry_slippage_bps: 10,
        // $10,000 USDC (6-dec) -> 10,200 PT (6-dec = 10_200_000_000)
        sdk_quote_loan_in_raw: U256::from(10_000_000_000u64),
        sdk_quote_pt_out_raw: U256::from(10_200_000_000u64),
        eth_usd_e8: 300_000_000_000,
        open_collateral_pt_raw: None,
        open_debt_loan_raw: None,
    };

    // 2. Clean 18-dec PT market (`PT-fxSAVE-29APR2027`)
    let snap_18dec = PendleMorphoMarketSnapshot {
        label: "PT-fxSAVE-29APR2027".to_string(),
        pendle_market: PENDLE_MARKET_FXSAVE_29APR2027,
        pt_token: TokenMeta::new(ChainId::Ethereum, PT_FXSAVE_29APR2027, 18, false, false).unwrap(),
        loan_token: TokenMeta::new(ChainId::Ethereum, USDC_ETH, 6, false, false).unwrap(),
        underlying_symbol: "fxSAVE".to_string(),
        underlying_address: Address::repeat_byte(0x77),
        underlying_spot_usd_e8: 113_136_800,
        underlying_fair_nav_usd_e8: 113_140_000,
        expiry_ts_s: BASE_TS_S + 140 * SECONDS_PER_DAY,
        implied_apy_bps: 608,
        morpho_market_id: MORPHO_MARKET_PT_FXSAVE_29APR2027_USDC,
        morpho_oracle: MORPHO_ORACLE_PT_FXSAVE_29APR2027,
        morpho_irm: MORPHO_ADAPTIVE_CURVE_IRM_ETH,
        morpho_lltv_bps: 9_150,
        morpho_borrow_apy_spot_bps: 340,
        morpho_borrow_apy_7d_bps: 430,
        morpho_util_bps: 8_859,
        morpho_avail_liq_usd_e8: UsdE8::from_dollars(262_347).0,
        entry_slippage_bps: 10,
        // $10,000 USDC (6-dec) -> 10,097.967 PT (18-dec)
        sdk_quote_loan_in_raw: U256::from(10_000_000_000u64),
        sdk_quote_pt_out_raw: U256::from(10_097_967_275_758_009_155_500u128),
        eth_usd_e8: 300_000_000_000,
        open_collateral_pt_raw: None,
        open_debt_loan_raw: None,
    };

    let mut out = Vec::new();
    strat.on_event(
        &wrap_state_event(
            BASE_BLOCK,
            BASE_TS_S,
            PENDLE_MORPHO_SNAPSHOT_KIND,
            serde_json::to_string(&snap_6dec).unwrap(),
        ),
        &mut out,
    );
    strat.on_event(
        &wrap_state_event(
            BASE_BLOCK + 1,
            BASE_TS_S + 12,
            PENDLE_MORPHO_SNAPSHOT_KIND,
            serde_json::to_string(&snap_18dec).unwrap(),
        ),
        &mut out,
    );
    assert_eq!(out.len(), 2);

    // For $2,500 equity clip:
    // - 6-dec PT min_out ~ 2,550 * 0.9975 * 10^6 = 2_543_625_000 (exact 6-dec scale!)
    // - 18-dec PT min_out ~ 2,524.49 * 0.9975 * 10^18 = ~2.518e21 (exact 18-dec scale!)
    let DefiIntent::EvmTx(tx6) = &out[0] else {
        panic!("expected EvmTx");
    };
    let DefiIntent::EvmTx(tx18) = &out[1] else {
        panic!("expected EvmTx");
    };
    let (tok6, min6) = tx6.min_out_guard.unwrap();
    let (tok18, min18) = tx18.min_out_guard.unwrap();
    assert_eq!(tok6, pt_6dec_addr);
    assert_eq!(min6.0, U256::from(2_543_625_000u64));
    assert_eq!(tok18, PT_FXSAVE_29APR2027);
    assert!(min18.0 > U256::from(2_500_000_000_000_000_000_000u128));
    assert!(min18.0 < U256::from(2_550_000_000_000_000_000_000u128));

    // Also test non-blocklisted short-expiry (<21d) rejection.
    let mut short_exp = snap_6dec.clone();
    short_exp.label = "PT-short-10d".to_string();
    short_exp.morpho_market_id = B256::repeat_byte(0x67);
    short_exp.expiry_ts_s = BASE_TS_S + 10 * SECONDS_PER_DAY;
    out.clear();
    strat.on_event(
        &wrap_state_event(
            BASE_BLOCK + 2,
            BASE_TS_S + 24,
            PENDLE_MORPHO_SNAPSHOT_KIND,
            serde_json::to_string(&short_exp).unwrap(),
        ),
        &mut out,
    );
    assert!(out.is_empty());
    assert!(matches!(
        strat.last_pendle_rejection("PT-short-10d"),
        Some(PendleRejectReason::ExpiryTooShort {
            days_to_expiry: 9 | 10,
            min_days: 21
        })
    ));

    // Trigger spot-carry compression deleverage (`spot_carry_bps = 608 - 590 = 18 < 30`)
    // even while utilization stays below 91.5%!
    let mut compressed = snap_18dec;
    compressed.morpho_borrow_apy_spot_bps = 590;
    compressed.morpho_util_bps = 8_900;
    out.clear();
    strat.on_event(
        &wrap_state_event(
            BASE_BLOCK + 3,
            BASE_TS_S + 36,
            PENDLE_MORPHO_SNAPSHOT_KIND,
            serde_json::to_string(&compressed).unwrap(),
        ),
        &mut out,
    );
    assert_eq!(out.len(), 2, "spot carry < 30 bps must emit repay + withdrawCollateral");
    let DefiIntent::EvmTx(repay_tx) = &out[0] else {
        panic!("expected EvmTx");
    };
    let DefiIntent::EvmTx(withdraw_tx) = &out[1] else {
        panic!("expected EvmTx");
    };
    assert_eq!(repay_tx.to, MORPHO_BLUE_ETH);
    assert_eq!(&repay_tx.calldata[..4], &IMorphoBlue::repayCall::SELECTOR);
    assert_eq!(repay_tx.broadcast_mode, BroadcastMode::MevProtectOnly);
    assert_eq!(withdraw_tx.to, MORPHO_BLUE_ETH);
    assert_eq!(
        &withdraw_tx.calldata[..4],
        &IMorphoBlue::withdrawCollateralCall::SELECTOR
    );
    assert_eq!(withdraw_tx.broadcast_mode, BroadcastMode::MevProtectOnly);
}

#[tokio::test]
async fn real_and_adversarial_jsonl_fixture_replay_guarded_executor_and_latency_bench() {
    let events = read_fixture_events(&fixture_path()).expect("JSONL replay fixture must parse cleanly");
    assert_eq!(events.len(), 13, "expected 13 real + adversarial + trailing events");

    // 1. Single-pass behavioral audit on the real + adversarial fixture:
    //    Verify every trap is caught and EVERY emitted tx enforces BroadcastMode::MevProtectOnly + min_out_guard!
    let mut audit_strat = Erc4626YieldArb::try_new(Erc4626YieldArbConfig::default()).unwrap();
    let mut all_emitted: Vec<DefiIntent> = Vec::new();
    for ev in &events {
        audit_strat.on_event(ev, &mut all_emitted);
    }

    // Expected legitimate intents across the 13 events:
    // - Event 0: strUSD entry (slot 5) + PT-fxSAVE-29APR2027 entry (2 txs)
    // - Event 1: PT-reUSD-20MAY2027 entry (1 tx; strUSD same-day skipped)
    // - Event 2: ALL 4 traps rejected (PT-USD3, PT-apxUSD, PT-apyUSD, PT-sUSDat) -> 0 txs
    // - Event 3: Morpho 92.6% kink spike on PT-fxSAVE -> repay + withdrawCollateral (2 txs)
    // - Event 4: strUSD silo_ratio 40% -> HALT -> 0 txs
    // - Event 5: strUSD convertToAssets -50 bps reportLoss -> LATCH HALT -> 0 txs
    // - Event 6: strUSD sticky latch stays halted -> 0 txs
    assert_eq!(all_emitted.len(), 5, "expected exactly 5 legitimate intents across fixture");
    assert_eq!(audit_strat.telemetry().strusd_entries_emitted, 1);
    assert_eq!(audit_strat.telemetry().pendle_entries_emitted, 2);
    assert_eq!(audit_strat.telemetry().pendle_deleveraging_steps_emitted, 1);
    assert!(audit_strat.is_strusd_loss_latched());
    assert_eq!(audit_strat.telemetry().strusd_breaker_trips, 3); // 40% silo + reportLoss + sticky latch
    assert_eq!(
        audit_strat.last_pendle_rejection("PT-USD3-17DEC2026"),
        Some(&PendleRejectReason::HardBlockedAsset)
    );
    assert_eq!(
        audit_strat.last_pendle_rejection("PT-apxUSD-11FEB2027"),
        Some(&PendleRejectReason::HardBlockedAsset)
    );
    assert_eq!(
        audit_strat.last_pendle_rejection("PT-apyUSD-11FEB2027"),
        Some(&PendleRejectReason::HardBlockedAsset)
    );
    assert!(matches!(
        audit_strat.last_pendle_rejection("PT-sUSDat-14JAN2027"),
        Some(PendleRejectReason::UnderlyingDepegged {
            deviation_bps: 474,
            max_bps: 50
        })
    ));

    // Mandatory MEV Hygiene invariant across 100% of emitted intents:
    for intent in &all_emitted {
        let DefiIntent::EvmTx(tx) = intent else {
            panic!("erc4626_yield_arb emits EvmTx intents only");
        };
        assert_eq!(
            tx.broadcast_mode,
            BroadcastMode::MevProtectOnly,
            "every Ethereum tx MUST enforce BroadcastMode::MevProtectOnly"
        );
        let (_, min_amt) = tx
            .min_out_guard
            .expect("every Ethereum tx MUST carry an explicit min_out_guard");
        assert!(!min_amt.is_zero());
    }

    // 2. Full delay-sensitivity replay through `run_replay_with_delays(&[0, 1, 2, 5])`
    let stress_cfg = ReplayStressConfig {
        gas_multiplier_bps: 15_000, // 1.5x gas spike stress
        profit_decay_per_delay_bps: 0,
        fallback_step_ns: 12_000_000_000,
        risk_limits: ethereum_yield_risk_limits(),
    };
    let mut replay_strat = Erc4626YieldArb::try_new(Erc4626YieldArbConfig::default()).unwrap();
    let report = run_replay_with_delays(&mut replay_strat, &events, &[0, 1, 2, 5], &stress_cfg)
        .expect("replay across delays [0, 1, 2, 5] must succeed");
    assert_eq!(report.strategy_id, "erc4626_yield_arb");
    assert_eq!(report.runs.len(), 4);

    for run in &report.runs {
        assert_eq!(run.events_processed, 13);
        assert_eq!(run.intents_emitted, 5);
        assert_eq!(run.risk_accepted + run.risk_rejected, 5);
        if run.delay_steps <= 1 {
            assert_eq!(
                run.risk_accepted, 5,
                "delay +{} blocks must survive Gate 1-10 without expiry or rejection (breakdown={:?})",
                run.delay_steps, run.reject_breakdown
            );
            assert_eq!(run.risk_rejected, 0);
        } else {
            // With genuine Gate 9b pending-nonce accounting across delayed blocks, concurrent
            // Ethereum emissions beyond `max_pending_nonces=2` exercise `gate9_nonce_lockout`.
            assert!(run.risk_accepted >= 2);
        }
        assert!(run.gross_profit_usd_e8.0 > 0);
        assert!(run.net_profit_usd_e8.0 > 0);
        println!(
            "[REPLAY delay=+{}] intents={} accepted={} rejected={} gross={} gas={} net={} p50={}ns p95={}ns p99={}ns max={}ns",
            run.delay_steps,
            run.intents_emitted,
            run.risk_accepted,
            run.risk_rejected,
            run.gross_profit_usd_e8,
            run.gas_and_fee_cost_usd_e8,
            run.net_profit_usd_e8,
            run.decision_latency_p50_ns,
            run.decision_latency_p95_ns,
            run.decision_latency_p99_ns,
            run.decision_latency_max_ns,
        );
    }

    // 3. End-to-end async execution through `GuardedDefiExecutor<PaperShadowExecutor>`
    let clock = MonotonicClock::new();
    let guard = Arc::new(Mutex::new(DefiRiskGuard::new(ethereum_yield_risk_limits())));
    let paper = PaperShadowExecutor::new(clock);
    let guarded = GuardedDefiExecutor::new(paper, Arc::clone(&guard), clock);

    let mut shadow_strat = Erc4626YieldArb::try_new(Erc4626YieldArbConfig::default()).unwrap();
    let mut step_out = Vec::new();
    let mut shadow_confirmed = 0u64;
    for ev in &events {
        let now_ns = clock.now_mono_ns();
        guard.lock().record_head_observation(
            ev.chain,
            ev.timings.winner_conn_id,
            ev.block_number,
            now_ns,
        );
        step_out.clear();
        shadow_strat.on_event(ev, &mut step_out);
        for intent in &step_out {
            let ack = guarded
                .submit(intent)
                .await
                .expect("GuardedDefiExecutor<PaperShadowExecutor> must accept valid MEV-protected intent");
            assert_eq!(ack.provider_name, "paper-shadow");
            let outcomes = guarded.poll_outcomes().await.unwrap();
            for outcome in &outcomes {
                assert_eq!(outcome.status, TxStatus::Confirmed);
                shadow_strat.on_tx_outcome(outcome);
                shadow_confirmed += 1;
            }
        }
    }
    assert_eq!(shadow_confirmed, 5);
    let g = guard.lock();
    assert_eq!(g.pending_nonces(ChainId::Ethereum), 0);
    // Honest paper accounting (C2): non-atomic open legs book realized gas cost until closed/MTM.
    assert!(g.daily_gas_burn_usd_e8().0 > 0);
    assert!(g.daily_realized_pnl_e8().0 <= 0);
    println!(
        "[SHADOW GuardedDefiExecutor<PaperShadowExecutor>] confirmed={} realized_net_pnl={} gas_burn={}",
        shadow_confirmed,
        g.daily_realized_pnl_e8(),
        g.daily_gas_burn_usd_e8(),
    );
    drop(g);

    // 4. Hot-path decision latency microbenchmark (ns per event across 2,000 events)
    let mut bench_strat = Erc4626YieldArb::try_new(Erc4626YieldArbConfig::default()).unwrap();
    let mut scratch = Vec::with_capacity(8);
    let iters = 2_000usize;
    let start = Instant::now();
    for i in 0..iters {
        scratch.clear();
        bench_strat.on_event(&events[i % events.len()], &mut scratch);
    }
    let total_ns = start.elapsed().as_nanos() as u64;
    let avg_ns = total_ns / (iters as u64);
    println!("[BENCH] erc4626_yield_arb hot-path avg={avg_ns}ns/event over {iters} events");
    assert!(
        avg_ns < 1_000_000,
        "hot-path decision latency must stay well below 1ms/event (got {avg_ns}ns)"
    );
}

#[test]
fn multicall3_raw_call_result_decodes_morpho_utilization_and_latches_report_loss() {
    let mut strat = Erc4626YieldArb::try_new(Erc4626YieldArbConfig::default()).unwrap();
    let (convert_spec, morpho_reusd_spec) = {
        let specs = strat.state_read_specs(ChainId::Ethereum);
        (
            specs.iter().find(|s| s.tag == 1).expect("convertToAssets spec").clone(),
            specs
                .iter()
                .find(|s| s.tag == 100)
                .expect("Morpho PT-reUSD market spec")
                .clone(),
        )
    };

    // Encode valid convertToAssets = 1.046248e18 + Morpho market with 90.01% utilization.
    let rate_high = U256::from(1_046_248_475_280_435_906u128).abi_encode();
    let morpho_ret = IMorphoBlue::marketCall::abi_encode_returns(&IMorphoBlue::marketReturn {
        totalSupplyAssets: 422_000_000_000,
        totalSupplyShares: 422_000_000_000,
        totalBorrowAssets: 379_842_000_000, // 90.01%
        totalBorrowShares: 379_842_000_000,
        lastUpdate: BASE_TS_S as u128,
        fee: 0,
    });

    let ev1 = DefiEvent {
        chain: ChainId::Ethereum,
        block_number: BASE_BLOCK,
        block_hash: B256::repeat_byte(0x01),
        block_timestamp_s: BASE_TS_S,
        base_fee_wei: Wei(691_579_979),
        timings: EventTimings::from_wire(1_000_000, (BASE_TS_S as i64) * 1_000_000_000, 0),
        payload: DefiPayload::StateBatch {
            updates: vec![
                StateUpdate::RawCallResult {
                    tag: convert_spec.tag,
                    target: convert_spec.target,
                    success: true,
                    return_data: Bytes::from(rate_high),
                },
                StateUpdate::RawCallResult {
                    tag: morpho_reusd_spec.tag,
                    target: morpho_reusd_spec.target,
                    success: true,
                    return_data: Bytes::from(morpho_ret),
                },
            ],
        },
    };
    let mut out = Vec::new();
    strat.on_event(&ev1, &mut out);
    assert!(!strat.is_strusd_loss_latched());
    assert_eq!(
        strat.last_morpho_util_bps(
            &mm_defi_evm::protocols::erc4626_pendle::MORPHO_MARKET_PT_REUSD_20MAY2027_USDT
        ),
        Some(9_001)
    );

    // Downward tick on Multicall3 convertToAssets must immediately latch reportLoss!
    let rate_drop = U256::from(1_041_017_232_904_033_726u128).abi_encode();
    let ev2 = DefiEvent {
        block_number: BASE_BLOCK + 1,
        payload: DefiPayload::StateBatch {
            updates: vec![StateUpdate::RawCallResult {
                tag: convert_spec.tag,
                target: convert_spec.target,
                success: true,
                return_data: Bytes::from(rate_drop),
            }],
        },
        ..ev1
    };
    strat.on_event(&ev2, &mut out);
    assert!(strat.is_strusd_loss_latched());
    assert!(matches!(
        strat.last_strusd_breaker(),
        Some(StrUsdBreakerReason::ReportLossLatched { .. })
    ));
}
