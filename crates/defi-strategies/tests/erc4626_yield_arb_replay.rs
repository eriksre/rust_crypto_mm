use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use alloy_primitives::{Address, B256, Bytes, U256, address};
use alloy_sol_types::{SolCall, SolValue};
use mm_core::{EventTimings, MonotonicClock};
use mm_defi_core::{
    BroadcastMode, ChainId, DefiEvent, DefiExecutor, DefiIntent, DefiPayload, DefiRiskGuard,
    DefiRiskLimits, DefiStrategy, ExecutionVenue, GuardedDefiExecutor, StateUpdate, TokenMeta,
    TxOutcome, TxStatus, UsdE8, Wei,
};
use mm_defi_evm::IMulticall3;
use mm_defi_evm::protocols::erc4626_pendle::{
    IMorphoBlue, IPendleMarket, IPendleRouterV4, IStakedTrUsd,
    KYBERSWAP_META_AGGREGATION_ROUTER_V2_ETH, MORPHO_ADAPTIVE_CURVE_IRM_ETH, MORPHO_BLUE_ETH,
    MORPHO_MARKET_PT_FXSAVE_29APR2027_USDC, MORPHO_MARKET_PT_REUSD_20MAY2027_USDT,
    MORPHO_ORACLE_PT_FXSAVE_29APR2027, PENDLE_MARKET_FXSAVE_29APR2027, PENDLE_ROUTER_V4_ETH,
    PT_FXSAVE_29APR2027, SECONDS_PER_DAY, STRUSD_HARD_EXPOSURE_CAP_USD_E8, STRUSD_VAULT,
    TRUSD_TOKEN, USDC_ETH, VERIFIED_CLEAN_PENDLE_MARKETS, WETH_ETH, compute_morpho_market_id,
    pendle_unlevered_holding_gross_profit_usd_e8_floor,
};
use mm_defi_replay::{
    PaperShadowExecutor, ReplayStressConfig, read_fixture_events, run_replay_with_delays,
};
use mm_defi_rpc::{HedgedRpcClient, HedgedRpcConfig, HttpProviderConfig};
use mm_defi_strategies::erc4626_yield_arb::{
    Erc4626YieldArb, Erc4626YieldArbConfig, LiveYieldCollectorConfig, LiveYieldFetchError,
    PENDLE_MORPHO_SNAPSHOT_KIND, PendleMorphoMarketSnapshot, PendleRejectReason,
    STRUSD_SNAPSHOT_KIND, SlotCooldownSnapshot, StrUsdBreakerReason, StrUsdSlotState,
    StrUsdSnapshot, fetch_live_yield_events,
};
use mm_defi_strategies::{build_strategy, list_strategies};
use parking_lot::Mutex;
use wiremock::matchers::{body_string_contains, method, path, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

const BASE_BLOCK: u64 = 26_592_743;
const BASE_TS_S: u64 = 1_796_820_671; // 2026-12-09T12:51:24Z

fn fixture_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/erc4626_yield_arb_replay.jsonl")
}

fn example_config_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../config/defi_erc4626_yield_arb.example.yaml")
}

fn example_risk_config_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../config/defi_risk_erc4626_yield_arb.example.yaml")
}

fn dummy_router_buy_calldata() -> Bytes {
    // KyberSwap MetaAggregationRouterV2 `swap` selector + 32-byte payload
    let mut v = vec![0xe2, 0x1f, 0xd0, 0xe9];
    v.extend_from_slice(&[0x01; 32]);
    Bytes::from(v)
}

fn dummy_router_sell_calldata() -> Bytes {
    let mut v = vec![0xe2, 0x1f, 0xd0, 0xe9];
    v.extend_from_slice(&[0x02; 32]);
    Bytes::from(v)
}

fn healthy_strusd_snapshot() -> StrUsdSnapshot {
    // Real-shaped quote: $25,000 USDC -> 23,996.536 strUSD -> 25,106.339 trUSD -> $25,106.33 USDC (+42.53 bps)
    let shares = U256::from(23_996_535_982_765_240_000_000u128);
    let rate = U256::from(1_046_248_475_280_435_906u128);
    let trusd_in = (shares * rate) / U256::from(1_000_000_000_000_000_000u128);
    StrUsdSnapshot {
        convert_to_assets_e18: rate,
        preview_redeem_e18: rate,
        cooldown_duration_s: 604_800,
        total_assets_raw: U256::from(54_924_047_086_269_404_581_118_974u128),
        silo_trusd_raw: U256::from(11_103_229_125_540_186_333_072_972u128), // 20.21%
        remaining_daily_loss_raw: U256::from(2_746_202_354_313_470_229_055_948u128),
        trusd_spot_usd_e8: 99_850_000, // $0.9985
        eth_usd_e8: 300_000_000_000,   // $3,000
        quote_in_usdc_raw: U256::from(25_000_000_000u64),
        quote_out_strusd_raw: shares,
        quote_sell_trusd_in_raw: trusd_in,
        quote_exit_usdc_raw: U256::from(25_106_330_000u64),
        buy_router: KYBERSWAP_META_AGGREGATION_ROUTER_V2_ETH,
        buy_calldata: dummy_router_buy_calldata(),
        sell_router: KYBERSWAP_META_AGGREGATION_ROUTER_V2_ETH,
        sell_calldata: dummy_router_sell_calldata(),
        slot_cooldowns: Vec::new(),
    }
}

fn wrap_state_event(block: u64, ts_s: u64, kind: &str, payload_json: String) -> DefiEvent {
    wrap_state_event_with_base_fee(block, ts_s, Wei(691_579_979), kind, payload_json)
}

fn wrap_state_event_with_base_fee(
    block: u64,
    ts_s: u64,
    base_fee_wei: Wei,
    kind: &str,
    payload_json: String,
) -> DefiEvent {
    DefiEvent {
        chain: ChainId::Ethereum,
        block_number: block,
        block_hash: B256::repeat_byte((block & 0xFF) as u8),
        block_timestamp_s: ts_s,
        base_fee_wei,
        timings: EventTimings::from_wire(
            (block.saturating_sub(BASE_BLOCK) + 1) * 12_000_000_000,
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

fn make_outcome(intent_id: u64, strategy_id: &str, status: TxStatus, block: u64) -> TxOutcome {
    TxOutcome {
        intent_id,
        strategy_id: strategy_id.to_string(),
        venue: ExecutionVenue::Evm(ChainId::Ethereum),
        tx_hash: B256::repeat_byte((intent_id & 0xFF) as u8),
        status,
        block_number: Some(block),
        gas_used: 180_000,
        realized_gas_cost_usd_e8: UsdE8::from_cents(40),
        realized_pnl_usd_e8: UsdE8::from_cents(-40),
        inventory_delta_usd_e8: UsdE8::ZERO,
        reason: None,
        filled_size_e8: None,
    }
}

#[test]
fn registry_loads_shipped_strategy_and_risk_configs_and_rejects_invalid_invariants() {
    let meta = list_strategies();
    assert!(meta.iter().any(|m| m.id == "erc4626_yield_arb"));

    let strat = build_strategy("erc4626_yield_arb", Some(&example_config_path()))
        .expect("example strategy YAML must parse and validate cleanly");
    assert_eq!(strat.id(), "erc4626_yield_arb");
    assert_eq!(strat.required_chains(), &[ChainId::Ethereum]);
    assert!(
        !strat.state_read_specs(ChainId::Ethereum).is_empty(),
        "Ethereum Multicall3 read batch must be populated"
    );
    assert!(strat.state_read_specs(ChainId::HyperEvm).is_empty());

    // Shipped per-strategy risk config must validate and enforce exact AGENTS.md $5k starting pool & Ethereum caps (M8)!
    let risk = DefiRiskLimits::from_yaml_file(&example_risk_config_path())
        .expect("per-strategy risk YAML must parse and validate cleanly");
    assert_eq!(risk.max_daily_loss_e8, 3_500_000_000); // $35.00
    assert_eq!(risk.max_tx_notional_usd_e8, 500_000_000_000); // $5,000.00
    assert_eq!(risk.max_strategy_inventory_usd_e8, 500_000_000_000); // $5,000.00
    assert_eq!(risk.max_gas_usd_per_tx_e8, 2_500_000_000); // $25.00
    assert!(risk.require_min_out_guard);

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

    // Empty key env var must fail loudly.
    let bad_env = Erc4626YieldArbConfig {
        main_wallet_key_env: "   ".to_string(),
        ..Erc4626YieldArbConfig::default()
    };
    assert!(Erc4626YieldArb::try_new(bad_env).is_err());
}

#[test]
fn leg_a_full_four_step_lifecycle_strict_intent_id_matching_and_retry_recovery() {
    let mut strat = Erc4626YieldArb::try_new(Erc4626YieldArbConfig::default()).unwrap();
    let slot_idx = Erc4626YieldArb::slot_index_for_timestamp(BASE_TS_S);
    let slot_wallet = strat.config().slot_wallets[slot_idx];
    let snap = healthy_strusd_snapshot();
    let mut out = Vec::new();

    // Step 1: Idle -> SwappingIn (USDC -> strUSD via KyberSwap router)
    strat.on_event(
        &wrap_state_event(
            BASE_BLOCK,
            BASE_TS_S,
            STRUSD_SNAPSHOT_KIND,
            serde_json::to_string(&snap).unwrap(),
        ),
        &mut out,
    );
    assert_eq!(out.len(), 1);
    let DefiIntent::EvmTx(buy_tx) = &out[0] else {
        panic!("expected EvmTx");
    };
    let buy_id = buy_tx.intent_id;
    assert!(buy_id > 0);
    assert_eq!(buy_tx.from, Some(slot_wallet));
    assert_eq!(buy_tx.to, KYBERSWAP_META_AGGREGATION_ROUTER_V2_ETH);
    assert_eq!(buy_tx.calldata, dummy_router_buy_calldata());
    assert_eq!(buy_tx.broadcast_mode, BroadcastMode::MevProtectOnly);
    assert!(buy_tx.is_inventory_expanding);
    assert!(!buy_tx.is_risk_reducing);
    let (buy_guard_tok, buy_guard_amt) = buy_tx.min_out_guard.expect("min_out_guard on strUSD");
    assert_eq!(buy_guard_tok, STRUSD_VAULT);
    assert!(!buy_guard_amt.is_zero());
    assert!(matches!(
        strat.slots()[slot_idx],
        StrUsdSlotState::SwappingIn {
            pending_intent_id,
            ..
        } if pending_intent_id == buy_id
    ));

    // Medium fix: zero-balance on-chain cooldown read while SwappingIn is in-flight MUST NOT reset slot!
    let mut zero_cd_snap = snap.clone();
    zero_cd_snap.slot_cooldowns = vec![SlotCooldownSnapshot {
        slot_index: slot_idx as u8,
        cooldown_end_s: 0,
        underlying_amount_raw: U256::ZERO,
    }];
    out.clear();
    strat.on_event(
        &wrap_state_event(
            BASE_BLOCK + 1,
            BASE_TS_S + 12,
            STRUSD_SNAPSHOT_KIND,
            serde_json::to_string(&zero_cd_snap).unwrap(),
        ),
        &mut out,
    );
    assert!(out.is_empty(), "must not double-enter while SwappingIn is in-flight");
    assert!(matches!(
        strat.slots()[slot_idx],
        StrUsdSlotState::SwappingIn { .. }
    ));

    // H8 fix: unrelated intent_id or different strategy MUST NOT touch the slot!
    strat.on_tx_outcome(&make_outcome(
        buy_id + 999,
        strat.id(),
        TxStatus::Confirmed,
        BASE_BLOCK + 1,
    ));
    strat.on_tx_outcome(&make_outcome(
        buy_id,
        "other_strategy",
        TxStatus::Confirmed,
        BASE_BLOCK + 1,
    ));
    assert_eq!(strat.telemetry().unmatched_outcomes_ignored, 2);
    assert!(matches!(
        strat.slots()[slot_idx],
        StrUsdSlotState::SwappingIn { .. }
    ));

    // Confirm Step 1 -> transitions to PendingCooldown
    strat.on_tx_outcome(&make_outcome(
        buy_id,
        strat.id(),
        TxStatus::Confirmed,
        BASE_BLOCK + 2,
    ));
    assert!(matches!(
        strat.slots()[slot_idx],
        StrUsdSlotState::PendingCooldown {
            pending_intent_id: None,
            ..
        }
    ));

    // Step 2: PendingCooldown emits `cooldownShares(shares)` from `slot_wallet`
    out.clear();
    strat.on_event(
        &wrap_state_event(
            BASE_BLOCK + 3,
            BASE_TS_S + 36,
            STRUSD_SNAPSHOT_KIND,
            serde_json::to_string(&zero_cd_snap).unwrap(),
        ),
        &mut out,
    );
    assert_eq!(out.len(), 1);
    let DefiIntent::EvmTx(cd_tx1) = &out[0] else {
        panic!("expected EvmTx");
    };
    let cd_id1 = cd_tx1.intent_id;
    assert_eq!(cd_tx1.from, Some(slot_wallet));
    assert_eq!(cd_tx1.to, STRUSD_VAULT);
    assert_eq!(&cd_tx1.calldata[..4], &IStakedTrUsd::cooldownSharesCall::SELECTOR);
    assert!(cd_tx1.is_risk_reducing);
    assert!(!cd_tx1.is_inventory_expanding);
    assert_eq!(cd_tx1.min_out_guard, None);

    // Reject Step 2 -> clears in-flight flag so it retries cleanly on next event!
    strat.on_tx_outcome(&make_outcome(
        cd_id1,
        strat.id(),
        TxStatus::Rejected {
            reason: "risk rejected".to_string(),
        },
        BASE_BLOCK + 3,
    ));
    assert!(matches!(
        strat.slots()[slot_idx],
        StrUsdSlotState::PendingCooldown {
            pending_intent_id: None,
            ..
        }
    ));
    out.clear();
    strat.on_event(
        &wrap_state_event(
            BASE_BLOCK + 4,
            BASE_TS_S + 48,
            STRUSD_SNAPSHOT_KIND,
            serde_json::to_string(&zero_cd_snap).unwrap(),
        ),
        &mut out,
    );
    assert_eq!(out.len(), 1, "rejected cooldownShares must retry cleanly");
    let DefiIntent::EvmTx(cd_tx2) = &out[0] else {
        panic!("expected EvmTx");
    };
    let cd_id2 = cd_tx2.intent_id;
    assert!(cd_id2 > cd_id1);

    // Confirm Step 2 -> transitions to CoolingDown
    strat.on_tx_outcome(&make_outcome(
        cd_id2,
        strat.id(),
        TxStatus::Confirmed,
        BASE_BLOCK + 5,
    ));
    assert!(matches!(
        strat.slots()[slot_idx],
        StrUsdSlotState::CoolingDown { .. }
    ));

    // Step 3 (Day 7): CoolingDown matures -> emits `unstake(slot_wallet)` with `is_risk_reducing = true`
    let day7_ts = BASE_TS_S + 48 + 604_800;
    out.clear();
    strat.on_event(
        &wrap_state_event(
            BASE_BLOCK + 100,
            day7_ts,
            STRUSD_SNAPSHOT_KIND,
            serde_json::to_string(&snap).unwrap(),
        ),
        &mut out,
    );
    assert_eq!(out.len(), 1);
    let DefiIntent::EvmTx(unstake_tx1) = &out[0] else {
        panic!("expected EvmTx");
    };
    let unstake_id1 = unstake_tx1.intent_id;
    assert_eq!(unstake_tx1.from, Some(slot_wallet));
    assert_eq!(unstake_tx1.to, STRUSD_VAULT);
    let decoded_unstake = IStakedTrUsd::unstakeCall::abi_decode(&unstake_tx1.calldata).unwrap();
    assert_eq!(decoded_unstake.receiver, slot_wallet);
    assert!(unstake_tx1.is_risk_reducing);
    assert!(!unstake_tx1.is_inventory_expanding);
    assert_eq!(unstake_tx1.expected_gross_profit_usd_e8, UsdE8::ZERO);
    let (u_tok, u_amt) = unstake_tx1.min_out_guard.expect("trUSD min_out_guard");
    assert_eq!(u_tok, TRUSD_TOKEN);
    assert!(!u_amt.is_zero());

    // Revert unstake -> returns to CoolingDown and retries on next block!
    strat.on_tx_outcome(&make_outcome(
        unstake_id1,
        strat.id(),
        TxStatus::Reverted,
        BASE_BLOCK + 101,
    ));
    assert!(matches!(
        strat.slots()[slot_idx],
        StrUsdSlotState::CoolingDown { .. }
    ));
    out.clear();
    strat.on_event(
        &wrap_state_event(
            BASE_BLOCK + 102,
            day7_ts + 12,
            STRUSD_SNAPSHOT_KIND,
            serde_json::to_string(&snap).unwrap(),
        ),
        &mut out,
    );
    assert_eq!(out.len(), 1, "reverted unstake must retry cleanly");
    let DefiIntent::EvmTx(unstake_tx2) = &out[0] else {
        panic!("expected EvmTx");
    };
    let unstake_id2 = unstake_tx2.intent_id;

    // Confirm unstake -> transitions to SwappingOut
    strat.on_tx_outcome(&make_outcome(
        unstake_id2,
        strat.id(),
        TxStatus::Confirmed,
        BASE_BLOCK + 103,
    ));
    assert!(matches!(
        strat.slots()[slot_idx],
        StrUsdSlotState::SwappingOut {
            pending_intent_id: None,
            ..
        }
    ));

    // Step 4: SwappingOut emits `trUSD -> USDC` exit swap with `min_out_guard` on USDC and `is_risk_reducing = true`
    out.clear();
    strat.on_event(
        &wrap_state_event(
            BASE_BLOCK + 104,
            day7_ts + 24,
            STRUSD_SNAPSHOT_KIND,
            serde_json::to_string(&snap).unwrap(),
        ),
        &mut out,
    );
    assert_eq!(out.len(), 1);
    let DefiIntent::EvmTx(sell_tx1) = &out[0] else {
        panic!("expected EvmTx");
    };
    let sell_id1 = sell_tx1.intent_id;
    assert_eq!(sell_tx1.from, Some(slot_wallet));
    assert_eq!(sell_tx1.to, KYBERSWAP_META_AGGREGATION_ROUTER_V2_ETH);
    assert_eq!(sell_tx1.calldata, dummy_router_sell_calldata());
    assert!(sell_tx1.is_risk_reducing);
    assert!(!sell_tx1.is_inventory_expanding);
    assert_eq!(sell_tx1.expected_gross_profit_usd_e8, UsdE8::ZERO);
    let (sell_tok, sell_min_out) = sell_tx1.min_out_guard.expect("USDC min_out_guard");
    assert_eq!(sell_tok, USDC_ETH);
    assert!(!sell_min_out.is_zero());

    // Reject sell -> clears in-flight and retries cleanly
    strat.on_tx_outcome(&make_outcome(
        sell_id1,
        strat.id(),
        TxStatus::Rejected {
            reason: "risk rejected".to_string(),
        },
        BASE_BLOCK + 104,
    ));
    out.clear();
    strat.on_event(
        &wrap_state_event(
            BASE_BLOCK + 105,
            day7_ts + 36,
            STRUSD_SNAPSHOT_KIND,
            serde_json::to_string(&snap).unwrap(),
        ),
        &mut out,
    );
    assert_eq!(out.len(), 1);
    let DefiIntent::EvmTx(sell_tx2) = &out[0] else {
        panic!("expected EvmTx");
    };
    let sell_id2 = sell_tx2.intent_id;

    // Confirm sell -> slot returns cleanly to Idle and exposure drops to $0!
    strat.on_tx_outcome(&make_outcome(
        sell_id2,
        strat.id(),
        TxStatus::Confirmed,
        BASE_BLOCK + 106,
    ));
    assert_eq!(strat.slots()[slot_idx], StrUsdSlotState::Idle);
    assert_eq!(strat.active_strusd_exposure_usd_e8(), UsdE8::ZERO);
    assert_eq!(strat.pending_intent_count(), 0);
}

#[test]
fn leg_a_accounts_for_total_four_tx_round_trip_gas_and_enforces_20k_cap_across_seven_slots() {
    // 1. Round-trip gas test:
    //    On a $2,500 tranche at +42 bps gross spread, cycle gross profit = ~$10.50.
    //    At base_fee = 4 gwei (+ 1 gwei priority = 5 gwei effective) and ETH = $3,000:
    //    - 1-tx buy swap (260k gas) = $3.90 (would PASS if we only checked entry gas!)
    //    - 4-tx round-trip (260k + 240k + 160k + 240k = 900k gas) = $13.50 (> $10.50 gross!)
    //    Therefore entry MUST be rejected!
    {
        let mut strat = Erc4626YieldArb::try_new(Erc4626YieldArbConfig::default()).unwrap();
        let snap = healthy_strusd_snapshot();
        let mut out = Vec::new();
        strat.on_event(
            &wrap_state_event_with_base_fee(
                BASE_BLOCK,
                BASE_TS_S,
                Wei::from_gwei(4),
                STRUSD_SNAPSHOT_KIND,
                serde_json::to_string(&snap).unwrap(),
            ),
            &mut out,
        );
        assert!(
            out.is_empty(),
            "must reject Leg A entry when gross profit covers buy gas ($3.90) but NOT 4-tx round-trip gas ($13.50)"
        );
    }

    // 2. Seven-slot weekday rotation + exact $20,000 hard cap + distinct `from` slot wallets:
    let cfg = Erc4626YieldArbConfig {
        strusd_tranche_size_usd_e8: UsdE8::from_dollars(3_500).0,
        strusd_max_total_exposure_usd_e8: STRUSD_HARD_EXPOSURE_CAP_USD_E8,
        ..Erc4626YieldArbConfig::default()
    };
    let mut strat = Erc4626YieldArb::try_new(cfg).unwrap();
    let snap = healthy_strusd_snapshot();
    let snap_json = serde_json::to_string(&snap).unwrap();

    // Verify Unix epoch 0 (1970-01-01) is Thursday => slot 0!
    assert_eq!(Erc4626YieldArb::slot_index_for_timestamp(0), 0);

    let mut out = Vec::new();
    for day in 0u64..7 {
        out.clear();
        let ts = BASE_TS_S + day * SECONDS_PER_DAY;
        let expected_slot = Erc4626YieldArb::slot_index_for_timestamp(ts);
        let ev = wrap_state_event(BASE_BLOCK + day * 10, ts, STRUSD_SNAPSHOT_KIND, snap_json.clone());
        strat.on_event(&ev, &mut out);

        if day < 6 {
            assert_eq!(out.len(), 1, "day {day} should emit SwappingIn");
            let DefiIntent::EvmTx(tx) = &out[0] else {
                panic!("expected EvmTx");
            };
            assert_eq!(tx.from, Some(strat.config().slot_wallets[expected_slot]));
            assert_eq!(tx.broadcast_mode, BroadcastMode::MevProtectOnly);
        } else {
            assert!(out.is_empty(), "day 6 must NOT exceed $20,000 hard cap");
        }

        // Same-day repeat MUST be skipped
        out.clear();
        strat.on_event(
            &wrap_state_event(
                BASE_BLOCK + day * 10 + 1,
                ts + 600,
                STRUSD_SNAPSHOT_KIND,
                snap_json.clone(),
            ),
            &mut out,
        );
        assert!(out.is_empty());
    }
    assert_eq!(
        strat.active_strusd_exposure_usd_e8(),
        UsdE8(STRUSD_HARD_EXPOSURE_CAP_USD_E8)
    );
    assert!(strat.telemetry().strusd_slot_busy_skips >= 6);
    assert!(strat.telemetry().strusd_cap_skips >= 1);
}

#[test]
fn strusd_all_five_credit_and_run_circuit_breakers_halt_entry_but_still_allow_exits() {
    // 1. Silo ratio > 35% (40%)
    {
        let mut strat = Erc4626YieldArb::try_new(Erc4626YieldArbConfig::default()).unwrap();
        let mut snap = healthy_strusd_snapshot();
        snap.silo_trusd_raw = U256::from(21_969_618_834_507_761_832_447_590u128);
        let mut out = Vec::new();
        strat.on_event(
            &wrap_state_event(
                BASE_BLOCK,
                BASE_TS_S,
                STRUSD_SNAPSHOT_KIND,
                serde_json::to_string(&snap).unwrap(),
            ),
            &mut out,
        );
        assert!(out.is_empty());
        assert!(matches!(
            strat.last_strusd_breaker(),
            Some(StrUsdBreakerReason::SiloRatioExceeded { ratio_bps, max_bps: 3500 }) if *ratio_bps >= 4000
        ));
    }

    // 2. trUSD spot < $0.995
    {
        let mut strat = Erc4626YieldArb::try_new(Erc4626YieldArbConfig::default()).unwrap();
        let mut snap = healthy_strusd_snapshot();
        snap.trusd_spot_usd_e8 = 99_400_000;
        let mut out = Vec::new();
        strat.on_event(
            &wrap_state_event(
                BASE_BLOCK,
                BASE_TS_S,
                STRUSD_SNAPSHOT_KIND,
                serde_json::to_string(&snap).unwrap(),
            ),
            &mut out,
        );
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
        let mut out = Vec::new();
        strat.on_event(
            &wrap_state_event(
                BASE_BLOCK,
                BASE_TS_S,
                STRUSD_SNAPSHOT_KIND,
                serde_json::to_string(&snap).unwrap(),
            ),
            &mut out,
        );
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
        let mut out = Vec::new();
        strat.on_event(
            &wrap_state_event(
                BASE_BLOCK,
                BASE_TS_S,
                STRUSD_SNAPSHOT_KIND,
                serde_json::to_string(&snap).unwrap(),
            ),
            &mut out,
        );
        assert!(out.is_empty());
        assert!(matches!(
            strat.last_strusd_breaker(),
            Some(StrUsdBreakerReason::HiddenExitFeeDetected { .. })
        ));
    }

    // 5. Sticky `reportLoss` latch halts new entry but STILL rescues cooling slot through unstake + sell!
    {
        let mut strat = Erc4626YieldArb::try_new(Erc4626YieldArbConfig::default()).unwrap();
        let healthy = healthy_strusd_snapshot();
        let mut out = Vec::new();

        // Enter & progress Day 0 slot into CoolingDown
        strat.on_event(
            &wrap_state_event(
                BASE_BLOCK,
                BASE_TS_S,
                STRUSD_SNAPSHOT_KIND,
                serde_json::to_string(&healthy).unwrap(),
            ),
            &mut out,
        );
        let buy_id = out[0].intent_id();
        strat.on_tx_outcome(&make_outcome(buy_id, strat.id(), TxStatus::Confirmed, BASE_BLOCK + 1));

        out.clear();
        strat.on_event(
            &wrap_state_event(
                BASE_BLOCK + 2,
                BASE_TS_S + 24,
                STRUSD_SNAPSHOT_KIND,
                serde_json::to_string(&healthy).unwrap(),
            ),
            &mut out,
        );
        let cd_id = out[0].intent_id();
        strat.on_tx_outcome(&make_outcome(cd_id, strat.id(), TxStatus::Confirmed, BASE_BLOCK + 3));

        // Day 1: convertToAssets drops -50 bps -> sticky latch trips!
        let mut loss_snap = healthy.clone();
        loss_snap.convert_to_assets_e18 = U256::from(1_041_017_232_904_033_726u128);
        loss_snap.preview_redeem_e18 = loss_snap.convert_to_assets_e18;
        out.clear();
        strat.on_event(
            &wrap_state_event(
                BASE_BLOCK + 10,
                BASE_TS_S + SECONDS_PER_DAY,
                STRUSD_SNAPSHOT_KIND,
                serde_json::to_string(&loss_snap).unwrap(),
            ),
            &mut out,
        );
        assert!(out.is_empty());
        assert!(strat.is_strusd_loss_latched());

        // Day 2: rate ticks back up, yet sticky latch MUST remain engaged!
        let mut recovery_snap = healthy;
        recovery_snap.convert_to_assets_e18 = U256::from(1_047_000_000_000_000_000u128);
        recovery_snap.preview_redeem_e18 = recovery_snap.convert_to_assets_e18;
        out.clear();
        strat.on_event(
            &wrap_state_event(
                BASE_BLOCK + 20,
                BASE_TS_S + 2 * SECONDS_PER_DAY,
                STRUSD_SNAPSHOT_KIND,
                serde_json::to_string(&recovery_snap).unwrap(),
            ),
            &mut out,
        );
        assert!(out.is_empty());

        // Day 7: cooling slot MUST still unstake AND sell back to USDC even while latched!
        out.clear();
        strat.on_event(
            &wrap_state_event(
                BASE_BLOCK + 30,
                BASE_TS_S + 24 + 7 * SECONDS_PER_DAY,
                STRUSD_SNAPSHOT_KIND,
                serde_json::to_string(&recovery_snap).unwrap(),
            ),
            &mut out,
        );
        assert_eq!(out.len(), 1);
        let DefiIntent::EvmTx(unstake_tx) = &out[0] else {
            panic!("expected EvmTx");
        };
        assert_eq!(&unstake_tx.calldata[..4], &IStakedTrUsd::unstakeCall::SELECTOR);
        let unstake_id = unstake_tx.intent_id;
        strat.on_tx_outcome(&make_outcome(
            unstake_id,
            strat.id(),
            TxStatus::Confirmed,
            BASE_BLOCK + 31,
        ));

        out.clear();
        strat.on_event(
            &wrap_state_event(
                BASE_BLOCK + 32,
                BASE_TS_S + 48 + 7 * SECONDS_PER_DAY,
                STRUSD_SNAPSHOT_KIND,
                serde_json::to_string(&recovery_snap).unwrap(),
            ),
            &mut out,
        );
        assert_eq!(out.len(), 1, "unstaked trUSD must still swap out to USDC under latch");
        let DefiIntent::EvmTx(sell_tx) = &out[0] else {
            panic!("expected EvmTx");
        };
        assert_eq!(sell_tx.to, KYBERSWAP_META_AGGREGATION_ROUTER_V2_ETH);
        assert!(sell_tx.is_risk_reducing);
    }
}

#[test]
fn leg_b_honest_1x_unlevered_carry_quote_apy_verification_market_id_and_post_maturity_redemption() {
    let mut strat = Erc4626YieldArb::try_new(Erc4626YieldArbConfig::default()).unwrap();

    // 1. Clean 6-dec PT market with real computed Morpho market ID!
    let pt_6dec_addr = Address::repeat_byte(0x66);
    let oracle_6dec = Address::repeat_byte(0x63);
    let yt_6dec = Address::repeat_byte(0x68);
    let params_6dec = IMorphoBlue::MarketParams {
        loanToken: USDC_ETH,
        collateralToken: pt_6dec_addr,
        oracle: oracle_6dec,
        irm: MORPHO_ADAPTIVE_CURVE_IRM_ETH,
        lltv: U256::from(9_150u64) * U256::from(100_000_000_000_000u64),
    };
    let mkt_6dec_id = compute_morpho_market_id(&params_6dec);
    // $10,000 USDC (6-dec) -> 10,246.575342 PT (6-dec) over 120d => quote APY = 749 bps (matches 750 bps!)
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
        morpho_oracle: oracle_6dec,
        morpho_irm: MORPHO_ADAPTIVE_CURVE_IRM_ETH,
        morpho_lltv_bps: 9_150,
        morpho_borrow_apy_spot_bps: 350,
        morpho_borrow_apy_7d_bps: 350,
        morpho_util_bps: 8_500,
        morpho_avail_liq_usd_e8: UsdE8::from_dollars(500_000).0,
        entry_slippage_bps: 10,
        sdk_quote_loan_in_raw: U256::from(10_000_000_000u64),
        sdk_quote_pt_out_raw: U256::from(10_246_575_342u64),
        eth_usd_e8: 300_000_000_000,
        yt_token: Some(yt_6dec),
        pendle_swap_router: None,
        pendle_swap_calldata: None,
        pendle_redeem_router: None,
        pendle_redeem_calldata: None,
        open_collateral_pt_raw: None,
        open_debt_loan_raw: None,
        open_borrow_shares: None,
    };

    // 2. Spoofed Morpho market ID MUST be rejected with MorphoMarketIdMismatch!
    let mut bad_id_snap = snap_6dec.clone();
    bad_id_snap.label = "PT-bad-morpho-id".to_string();
    bad_id_snap.morpho_market_id = B256::repeat_byte(0xDE);
    let mut out = Vec::new();
    strat.on_event(
        &wrap_state_event(
            BASE_BLOCK,
            BASE_TS_S,
            PENDLE_MORPHO_SNAPSHOT_KIND,
            serde_json::to_string(&bad_id_snap).unwrap(),
        ),
        &mut out,
    );
    assert!(out.is_empty());
    assert!(matches!(
        strat.last_pendle_rejection("PT-bad-morpho-id"),
        Some(PendleRejectReason::MorphoMarketIdMismatch { .. })
    ));

    // 3. Stale/mismatched PT-fxSAVE quote ($10k -> 10,097.967 PT at 140d = 254 bps vs API 608 bps)
    //    MUST be rejected with QuoteImpliedApyMismatch!
    let mismatch_snap = PendleMorphoMarketSnapshot {
        label: "PT-fxSAVE-mismatch".to_string(),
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
        sdk_quote_loan_in_raw: U256::from(10_000_000_000u64),
        sdk_quote_pt_out_raw: U256::from(10_097_967_275_758_009_155_500u128),
        eth_usd_e8: 300_000_000_000,
        yt_token: Some(Address::repeat_byte(0x79)),
        pendle_swap_router: None,
        pendle_swap_calldata: None,
        pendle_redeem_router: None,
        pendle_redeem_calldata: None,
        open_collateral_pt_raw: None,
        open_debt_loan_raw: None,
        open_borrow_shares: None,
    };
    strat.on_event(
        &wrap_state_event(
            BASE_BLOCK + 1,
            BASE_TS_S + 12,
            PENDLE_MORPHO_SNAPSHOT_KIND,
            serde_json::to_string(&mismatch_snap).unwrap(),
        ),
        &mut out,
    );
    assert!(out.is_empty());
    assert!(matches!(
        strat.last_pendle_rejection("PT-fxSAVE-mismatch"),
        Some(PendleRejectReason::QuoteImpliedApyMismatch {
            quote_apy_bps: 254 | 255,
            api_apy_bps: 608,
            max_diff_bps: 100
        })
    ));

    // 4. Valid 6-dec PT enters at HONEST 1x unlevered carry (ZERO fake 6x profit, ZERO debt!)
    strat.on_event(
        &wrap_state_event(
            BASE_BLOCK + 2,
            BASE_TS_S + 24,
            PENDLE_MORPHO_SNAPSHOT_KIND,
            serde_json::to_string(&snap_6dec).unwrap(),
        ),
        &mut out,
    );
    assert_eq!(out.len(), 1);
    let DefiIntent::EvmTx(entry_tx) = &out[0] else {
        panic!("expected EvmTx");
    };
    let entry_id = entry_tx.intent_id;
    assert_eq!(entry_tx.from, Some(strat.config().main_wallet));
    assert_eq!(entry_tx.to, PENDLE_ROUTER_V4_ETH);
    assert_eq!(
        &entry_tx.calldata[..4],
        &IPendleRouterV4::swapExactTokenForPtCall::SELECTOR
    );
    let (guard_tok, guard_amt) = entry_tx.min_out_guard.expect("PT min_out_guard");
    assert_eq!(guard_tok, pt_6dec_addr);
    assert!(!guard_amt.is_zero());

    // Verify profit is STRICTLY <= honest 1x unlevered 30d fixed-yield profit (NEVER 6x!)
    let max_1x_profit = pendle_unlevered_holding_gross_profit_usd_e8_floor(
        UsdE8::from_dollars(2_500),
        750,
        30 * SECONDS_PER_DAY,
    )
    .unwrap();
    assert!(entry_tx.expected_gross_profit_usd_e8.0 > 0);
    assert!(
        entry_tx.expected_gross_profit_usd_e8.0 <= max_1x_profit.0,
        "expected honest 1x profit <= {max_1x_profit}, got {}",
        entry_tx.expected_gross_profit_usd_e8
    );

    // Confirm entry -> stored position has ZERO fabricated Morpho debt!
    strat.on_tx_outcome(&make_outcome(
        entry_id,
        strat.id(),
        TxStatus::Confirmed,
        BASE_BLOCK + 3,
    ));
    let pos = strat.pendle_positions().get(&mkt_6dec_id).unwrap();
    assert_eq!(pos.debt_loan_raw, U256::ZERO);
    assert_eq!(pos.morpho_collateral_pt_raw, U256::ZERO);
    assert!(!pos.pt_balance_raw.is_zero());

    // 5. Explicit PT Post-Maturity Redemption (`block_timestamp_s >= expiry_ts_s`):
    let maturity_ev = DefiEvent {
        chain: ChainId::Ethereum,
        block_number: BASE_BLOCK + 500,
        block_hash: B256::repeat_byte(0x99),
        block_timestamp_s: snap_6dec.expiry_ts_s + 60,
        base_fee_wei: Wei(691_579_979),
        timings: EventTimings::from_wire(50_000_000_000, ((snap_6dec.expiry_ts_s + 60) as i64) * 1_000_000_000, 0),
        payload: DefiPayload::NewHead {
            parent_hash: B256::repeat_byte(0x98),
            gas_used: 15_000_000,
            gas_limit: 30_000_000,
        },
    };
    out.clear();
    strat.on_event(&maturity_ev, &mut out);
    assert_eq!(out.len(), 1, "matured PT position must emit redeemPyToToken");
    let DefiIntent::EvmTx(redeem_tx) = &out[0] else {
        panic!("expected EvmTx");
    };
    let redeem_id = redeem_tx.intent_id;
    assert_eq!(redeem_tx.from, Some(strat.config().main_wallet));
    assert_eq!(redeem_tx.to, PENDLE_ROUTER_V4_ETH);
    assert_eq!(
        &redeem_tx.calldata[..4],
        &IPendleRouterV4::redeemPyToTokenCall::SELECTOR
    );
    assert!(redeem_tx.is_risk_reducing);
    assert!(!redeem_tx.is_inventory_expanding);
    assert_eq!(redeem_tx.expected_gross_profit_usd_e8, UsdE8::ZERO);
    let (r_tok, r_amt) = redeem_tx.min_out_guard.expect("USDC min_out_guard on PT redeem");
    assert_eq!(r_tok, USDC_ETH);
    assert!(!r_amt.is_zero());

    // Confirm redemption -> position is cleanly closed!
    strat.on_tx_outcome(&make_outcome(
        redeem_id,
        strat.id(),
        TxStatus::Confirmed,
        BASE_BLOCK + 501,
    ));
    assert!(!strat.pendle_positions().contains_key(&mkt_6dec_id));
}

#[test]
fn leg_b_real_morpho_multicall3_reconciliation_and_convergent_risk_reducing_deleverage() {
    let mut strat = Erc4626YieldArb::try_new(Erc4626YieldArbConfig::default()).unwrap();
    let specs = strat.state_read_specs(ChainId::Ethereum).to_vec();
    let convert_spec = specs.iter().find(|s| s.tag == 1).unwrap().clone();
    // Index 1 in VERIFIED_CLEAN_PENDLE_MARKETS is PT-fxSAVE-29APR2027 (tag 101 market, tag 121 position)
    let mkt_spec = specs.iter().find(|s| s.tag == 101).unwrap().clone();
    let pos_spec = specs.iter().find(|s| s.tag == 121).unwrap().clone();

    let rate_high = U256::from(1_046_248_475_280_435_906u128).abi_encode();
    let morpho_mkt_ret = IMorphoBlue::marketCall::abi_encode_returns(&IMorphoBlue::marketReturn {
        totalSupplyAssets: 1_000_000_000_000, // $1M
        totalSupplyShares: 1_000_000_000_000,
        totalBorrowAssets: 926_100_000_000, // 92.61% kink!
        totalBorrowShares: 926_100_000_000_000_000,
        lastUpdate: BASE_TS_S as u128,
        fee: 0,
    });
    // Real existing on-chain Morpho position: $80 USDC debt (within 2 steps of $50 dust sweep!) + 200 PT collateral
    let morpho_pos_ret = IMorphoBlue::positionCall::abi_encode_returns(&IMorphoBlue::positionReturn {
        supplyShares: U256::ZERO,
        borrowShares: 80_000_000_000_000, // ~80 USDC
        collateral: 200_000_000_000_000_000_000, // 200 PT (18-dec)
    });

    let ev_mc = DefiEvent {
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
                    tag: mkt_spec.tag,
                    target: mkt_spec.target,
                    success: true,
                    return_data: Bytes::from(morpho_mkt_ret),
                },
                StateUpdate::RawCallResult {
                    tag: pos_spec.tag,
                    target: pos_spec.target,
                    success: true,
                    return_data: Bytes::from(morpho_pos_ret),
                },
            ],
        },
    };
    let mut out = Vec::new();
    strat.on_event(&ev_mc, &mut out);
    assert_eq!(
        strat.last_morpho_util_bps(&MORPHO_MARKET_PT_FXSAVE_29APR2027_USDC),
        Some(9_261)
    );
    let reconciled = strat
        .pendle_positions()
        .get(&MORPHO_MARKET_PT_FXSAVE_29APR2027_USDC)
        .expect("real on-chain Morpho position must be reconciled from Multicall3");
    assert!(reconciled.debt_loan_raw >= U256::from(80_000_000u64));
    assert_eq!(
        reconciled.morpho_collateral_pt_raw,
        U256::from(200_000_000_000_000_000_000u128)
    );

    // Snapshot with 92.61% kink triggers full dust-sweep deleverage (`$80 * 50% = $40 <= $50 dust` => 100% unwind!)
    let kink_snap = PendleMorphoMarketSnapshot {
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
        morpho_borrow_apy_spot_bps: 1_320,
        morpho_borrow_apy_7d_bps: 780,
        morpho_util_bps: 9_261,
        morpho_avail_liq_usd_e8: UsdE8::from_dollars(170_000).0,
        entry_slippage_bps: 10,
        sdk_quote_loan_in_raw: U256::from(10_000_000_000u64),
        sdk_quote_pt_out_raw: U256::from(10_234_000_000_000_000_000_000u128),
        eth_usd_e8: 300_000_000_000,
        yt_token: Some(Address::repeat_byte(0x79)),
        pendle_swap_router: None,
        pendle_swap_calldata: None,
        pendle_redeem_router: None,
        pendle_redeem_calldata: None,
        open_collateral_pt_raw: None,
        open_debt_loan_raw: None,
        open_borrow_shares: None,
    };
    strat.on_event(
        &wrap_state_event(
            BASE_BLOCK + 1,
            BASE_TS_S + 12,
            PENDLE_MORPHO_SNAPSHOT_KIND,
            serde_json::to_string(&kink_snap).unwrap(),
        ),
        &mut out,
    );
    assert_eq!(out.len(), 2, "must emit repay + withdrawCollateral");
    let DefiIntent::EvmTx(repay_tx) = &out[0] else {
        panic!("expected EvmTx");
    };
    let DefiIntent::EvmTx(withdraw_tx) = &out[1] else {
        panic!("expected EvmTx");
    };
    assert_eq!(repay_tx.from, Some(strat.config().main_wallet));
    assert_eq!(repay_tx.to, MORPHO_BLUE_ETH);
    assert!(repay_tx.is_risk_reducing);
    assert_eq!(repay_tx.expected_gross_profit_usd_e8, UsdE8::ZERO);
    assert_eq!(repay_tx.min_out_guard, None, "repay has no token output");
    // Full dust sweep repays by exact `borrowShares` (`assets = 0, shares = 80e12`)!
    let decoded_repay = IMorphoBlue::repayCall::abi_decode(&repay_tx.calldata).unwrap();
    assert_eq!(decoded_repay.assets, U256::ZERO);
    assert_eq!(decoded_repay.shares, U256::from(80_000_000_000_000u128));

    assert_eq!(withdraw_tx.from, Some(strat.config().main_wallet));
    assert_eq!(withdraw_tx.to, MORPHO_BLUE_ETH);
    assert!(withdraw_tx.is_risk_reducing);
    assert_eq!(withdraw_tx.expected_gross_profit_usd_e8, UsdE8::ZERO);
    assert_eq!(
        withdraw_tx.min_out_guard,
        Some((
            PT_FXSAVE_29APR2027,
            mm_defi_core::RawAmount(U256::from(200_000_000_000_000_000_000u128))
        ))
    );

    // Confirm both -> Morpho debt converges cleanly to ZERO!
    strat.on_tx_outcome(&make_outcome(
        repay_tx.intent_id,
        strat.id(),
        TxStatus::Confirmed,
        BASE_BLOCK + 2,
    ));
    strat.on_tx_outcome(&make_outcome(
        withdraw_tx.intent_id,
        strat.id(),
        TxStatus::Confirmed,
        BASE_BLOCK + 2,
    ));
    let after = strat
        .pendle_positions()
        .get(&MORPHO_MARKET_PT_FXSAVE_29APR2027_USDC)
        .unwrap();
    assert_eq!(after.debt_loan_raw, U256::ZERO);
    assert_eq!(after.morpho_collateral_pt_raw, U256::ZERO);
    assert_eq!(
        after.pt_balance_raw,
        U256::from(200_000_000_000_000_000_000u128),
        "withdrawn PT moves to unencumbered wallet balance for maturity redemption"
    );

    // Downward tick on Multicall3 convertToAssets latches reportLoss!
    let rate_drop = U256::from(1_041_017_232_904_033_726u128).abi_encode();
    let ev_loss = DefiEvent {
        block_number: BASE_BLOCK + 3,
        payload: DefiPayload::StateBatch {
            updates: vec![StateUpdate::RawCallResult {
                tag: convert_spec.tag,
                target: convert_spec.target,
                success: true,
                return_data: Bytes::from(rate_drop),
            }],
        },
        ..ev_mc
    };
    out.clear();
    strat.on_event(&ev_loss, &mut out);
    assert!(strat.is_strusd_loss_latched());
}

#[tokio::test]
async fn shipped_configs_and_fixture_replay_guarded_executor_and_latency_bench() {
    let events = read_fixture_events(&fixture_path()).expect("JSONL replay fixture must parse cleanly");
    assert_eq!(events.len(), 13);

    // Load BOTH shipped configs directly from disk!
    let risk_limits = DefiRiskLimits::from_yaml_file(&example_risk_config_path())
        .expect("shipped per-strategy risk YAML must load cleanly");

    // 1. Single-pass behavioral audit using the shipped strategy YAML
    let mut audit_strat = build_strategy("erc4626_yield_arb", Some(&example_config_path())).unwrap();
    let mut all_emitted: Vec<DefiIntent> = Vec::new();
    for ev in &events {
        audit_strat.on_event(ev, &mut all_emitted);
    }

    // Expected legitimate intents across the 13 events:
    // - Event 0: strUSD buy swap (SwappingIn) + PT-fxSAVE 1x entry (2 txs)
    // - Event 1: PT-reUSD 1x entry (1 tx; strUSD slot busy)
    // - Event 2: ALL 6 traps rejected (PT-USD3, PT-apxUSD, PT-apyUSD, PT-sUSDat, quote-mismatch, spoofed-morpho-id) -> 0 txs
    // - Event 3: Real reconciled Morpho kink spike on PT-fxSAVE -> repay + withdrawCollateral (2 txs, risk-reducing)
    // - Events 4..6: strUSD silo 40% + reportLoss + sticky latch -> 0 txs
    assert_eq!(all_emitted.len(), 5, "expected 5 legitimate intents across fixture");

    for intent in &all_emitted {
        let DefiIntent::EvmTx(tx) = intent else {
            panic!("erc4626_yield_arb emits EvmTx intents only");
        };
        assert!(tx.intent_id > 0);
        assert!(tx.from.is_some(), "every tx MUST carry explicit sender `from`");
        assert_eq!(tx.broadcast_mode, BroadcastMode::MevProtectOnly);
        if !tx.is_risk_reducing {
            let (_, min_amt) = tx
                .min_out_guard
                .expect("every non-risk-reducing tx MUST carry min_out_guard");
            assert!(!min_amt.is_zero());
        }
    }

    // 2. Full delay-sensitivity replay through shipped strategy YAML + shipped risk YAML!
    let stress_cfg = ReplayStressConfig {
        gas_multiplier_bps: 15_000, // 1.5x gas spike stress
        profit_decay_per_delay_bps: 0,
        fallback_step_ns: 12_000_000_000,
        risk_limits: risk_limits.clone(),
    };
    let mut replay_strat = build_strategy("erc4626_yield_arb", Some(&example_config_path())).unwrap();
    let report = run_replay_with_delays(replay_strat.as_mut(), &events, &[0, 1, 2, 5], &stress_cfg)
        .expect("shipped strategy + shipped risk config replay must succeed");
    assert_eq!(report.strategy_id, "erc4626_yield_arb");
    assert_eq!(report.runs.len(), 4);

    for run in &report.runs {
        assert_eq!(run.events_processed, 13);
        assert_eq!(run.intents_emitted, 5);
        assert_eq!(run.risk_accepted + run.risk_rejected, 5);
        if run.delay_steps <= 1 {
            // Under the shipped $5,000 starting-pool risk cap (M8), the first two $2,500 entries
            // plus both risk-reducing Morpho deleverage legs pass (4/5), and the 3rd $2,500 entry
            // ($7,500 > $5,000) is cleanly enforced by `gate6_inventory`!
            assert_eq!(
                run.risk_accepted, 4,
                "delay +{} blocks must accept 4/5 intents under $5k inventory cap (breakdown={:?})",
                run.delay_steps, run.reject_breakdown
            );
            assert_eq!(run.risk_rejected, 1);
            assert_eq!(run.reject_breakdown.get("gate6_inventory"), Some(&1));
        } else {
            assert!(run.risk_accepted >= 2);
        }
        assert!(run.gross_profit_usd_e8.0 > 0);
        assert!(run.net_profit_usd_e8.0 > 0);
    }

    // 3. End-to-end async execution through `GuardedDefiExecutor<PaperShadowExecutor>` using shipped risk YAML!
    let clock = MonotonicClock::new();
    let guard = Arc::new(Mutex::new(DefiRiskGuard::new(risk_limits)));
    let paper = PaperShadowExecutor::new(clock);
    let guarded = GuardedDefiExecutor::new(paper, Arc::clone(&guard), clock);

    let mut shadow_strat = build_strategy("erc4626_yield_arb", Some(&example_config_path())).unwrap();
    let mut step_out = Vec::new();
    let mut shadow_confirmed = 0u64;
    let mut shadow_inv_rejected = 0u64;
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
            match guarded.submit(intent).await {
                Ok(ack) => {
                    assert_eq!(ack.provider_name, "paper-shadow");
                    let outcomes = guarded.poll_outcomes().await.unwrap();
                    for outcome in &outcomes {
                        assert_eq!(outcome.status, TxStatus::Confirmed);
                        shadow_strat.on_tx_outcome(outcome);
                        shadow_confirmed += 1;
                    }
                }
                Err(mm_defi_core::DefiExecError::RiskRejected(
                    mm_defi_core::DefiRiskViolation::InventoryExceeded { .. },
                )) => {
                    shadow_inv_rejected += 1;
                    shadow_strat.on_tx_outcome(&TxOutcome {
                        intent_id: intent.intent_id(),
                        strategy_id: intent.strategy_id().to_string(),
                        venue: intent.venue(),
                        tx_hash: B256::ZERO,
                        status: TxStatus::Rejected {
                            reason: "inventory_exceeded".into(),
                        },
                        block_number: None,
                        gas_used: 0,
                        realized_gas_cost_usd_e8: UsdE8::ZERO,
                        realized_pnl_usd_e8: UsdE8::ZERO,
                        inventory_delta_usd_e8: UsdE8::ZERO,
                        reason: Some("inventory_exceeded".into()),
                        filled_size_e8: None,
                    });
                }
                Err(err) => panic!("unexpected GuardedDefiExecutor error on shipped YAML: {err}"),
            }
        }
    }
    // Under the shipped $5,000 starting-pool risk cap (M8):
    // Event 0: SwappingIn ($2,500, confirmed) + PT-fxSAVE ($2,500, confirmed) = $5,000 inventory
    // Event 1: cooldownShares (risk-reducing, confirmed) + PT-reUSD ($2,500 -> rejected by $5k cap!)
    // Event 3: repay + withdrawCollateral (risk-reducing, confirmed) -> 5 confirmed + 1 cap-rejected!
    assert_eq!(shadow_confirmed, 5);
    assert_eq!(shadow_inv_rejected, 1);
    assert_eq!(guard.lock().pending_nonces(ChainId::Ethereum), 0);

    // 4. Hot-path decision latency microbenchmark (< 1ms/event)
    let mut bench_strat = build_strategy("erc4626_yield_arb", Some(&example_config_path())).unwrap();
    let mut scratch = Vec::with_capacity(8);
    let iters = 2_000usize;
    let start = Instant::now();
    for i in 0..iters {
        scratch.clear();
        bench_strat.on_event(&events[i % events.len()], &mut scratch);
    }
    let avg_ns = (start.elapsed().as_nanos() as u64) / (iters as u64);
    assert!(
        avg_ns < 1_000_000,
        "hot-path decision latency must stay well below 1ms/event (got {avg_ns}ns)"
    );
}

/// Helper building an encoded `IMulticall3::aggregate3` return payload for the exact `Erc4626YieldArb`
/// Ethereum spec list, optionally failing a specific subcall index.
fn build_mock_multicall3_return_at_ts(fail_idx: Option<usize>, ts_s: u64) -> String {
    let mut results = Vec::new();
    // 0: getBasefee = 2 gwei
    results.push(IMulticall3::Result {
        success: true,
        returnData: Bytes::from(U256::from(2_000_000_000u64).abi_encode()),
    });
    // 1: getCurrentBlockTimestamp = ts_s
    results.push(IMulticall3::Result {
        success: true,
        returnData: Bytes::from(U256::from(ts_s).abi_encode()),
    });
    // 2: convertToAssets(1e18)
    let rate = U256::from(1_046_248_475_280_435_906u128);
    results.push(IMulticall3::Result {
        success: true,
        returnData: Bytes::from(rate.abi_encode()),
    });
    // 3: previewRedeem(1e18)
    results.push(IMulticall3::Result {
        success: true,
        returnData: Bytes::from(rate.abi_encode()),
    });
    // 4: cooldownDuration = 604800
    results.push(IMulticall3::Result {
        success: true,
        returnData: Bytes::from(
            IStakedTrUsd::cooldownDurationCall::abi_encode_returns(&alloy_primitives::Uint::<24, 1>::from(604_800u32)),
        ),
    });
    // 5: totalAssets
    results.push(IMulticall3::Result {
        success: true,
        returnData: Bytes::from(U256::from(54_924_047_086_269_404_581_118_974u128).abi_encode()),
    });
    // 6: remainingDailyLoss
    results.push(IMulticall3::Result {
        success: true,
        returnData: Bytes::from(U256::from(2_746_202_354_313_470_229_055_948u128).abi_encode()),
    });
    // 7: silo trUSD balance
    results.push(IMulticall3::Result {
        success: true,
        returnData: Bytes::from(U256::from(11_103_229_125_540_186_333_072_972u128).abi_encode()),
    });
    // 8..14: 7 slot cooldowns (all idle)
    for _ in 0..7 {
        results.push(IMulticall3::Result {
            success: true,
            returnData: Bytes::from(IStakedTrUsd::cooldownsCall::abi_encode_returns(
                &IStakedTrUsd::UserCooldown {
                    cooldownEnd: alloy_primitives::Uint::<104, 2>::ZERO,
                    underlyingAmount: U256::ZERO,
                },
            )),
        });
    }
    // 15..26: 3 verified markets x (market, position, readTokens, underlying.convertToAssets)
    for (i, mkt) in VERIFIED_CLEAN_PENDLE_MARKETS.iter().enumerate() {
        results.push(IMulticall3::Result {
            success: true,
            returnData: Bytes::from(IMorphoBlue::marketCall::abi_encode_returns(
                &IMorphoBlue::marketReturn {
                    totalSupplyAssets: 1_000_000_000_000,
                    totalSupplyShares: 1_000_000_000_000,
                    totalBorrowAssets: 850_000_000_000, // 85.00%
                    totalBorrowShares: 850_000_000_000_000_000,
                    lastUpdate: BASE_TS_S as u128,
                    fee: 0,
                },
            )),
        });
        results.push(IMulticall3::Result {
            success: true,
            returnData: Bytes::from(IMorphoBlue::positionCall::abi_encode_returns(
                &IMorphoBlue::positionReturn {
                    supplyShares: U256::ZERO,
                    borrowShares: 0,
                    collateral: 0,
                },
            )),
        });
        results.push(IMulticall3::Result {
            success: true,
            returnData: Bytes::from(IPendleMarket::readTokensCall::abi_encode_returns(
                &IPendleMarket::readTokensReturn {
                    sy: Address::repeat_byte(0x50 + (i as u8)),
                    pt: mkt.pt_token,
                    yt: Address::repeat_byte(0x60 + (i as u8)),
                },
            )),
        });
        results.push(IMulticall3::Result {
            success: true,
            returnData: Bytes::from(U256::from(1_120_000_000_000_000_000u128).abi_encode()),
        });
    }

    if let Some(idx) = fail_idx {
        results[idx].success = false;
        results[idx].returnData = Bytes::new();
    }

    let encoded = IMulticall3::aggregate3Call::abi_encode_returns(&results);
    format!("0x{}", alloy_primitives::hex::encode(encoded))
}

fn build_mock_multicall3_return(fail_idx: Option<usize>) -> String {
    build_mock_multicall3_return_at_ts(fail_idx, BASE_TS_S)
}

async fn mount_happy_external_mocks(server: &MockServer) {
    // KyberSwap USDC -> strUSD (MUST pass excludedSources=erc4626!)
    Mock::given(method("GET"))
        .and(path("/kyber/routes"))
        .and(query_param("tokenIn", format!("{USDC_ETH:#x}")))
        .and(query_param("tokenOut", format!("{STRUSD_VAULT:#x}")))
        .and(query_param("excludedSources", "erc4626"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "code": 0,
            "message": "successfully",
            "data": {
                "routeSummary": {
                    "amountIn": "2500000000",
                    "amountOut": "2399653598276524000000"
                }
            }
        })))
        .mount(server)
        .await;

    // KyberSwap WETH -> USDC (real ETH price = $3,125.00, NOT hardcoded $3,000!)
    Mock::given(method("GET"))
        .and(path("/kyber/routes"))
        .and(query_param("tokenIn", format!("{WETH_ETH:#x}")))
        .and(query_param("tokenOut", format!("{USDC_ETH:#x}")))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "code": 0,
            "message": "successfully",
            "data": {
                "routeSummary": {
                    "amountIn": "1000000000000000000",
                    "amountOut": "3125000000"
                }
            }
        })))
        .mount(server)
        .await;

    // KyberSwap trUSD -> USDC (MUST pass excludedSources=erc4626! Real trUSD spot = $0.9991, NOT hardcoded $0.9985!)
    Mock::given(method("GET"))
        .and(path("/kyber/routes"))
        .and(query_param("tokenIn", format!("{TRUSD_TOKEN:#x}")))
        .and(query_param("tokenOut", format!("{USDC_ETH:#x}")))
        .and(query_param("excludedSources", "erc4626"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "code": 0,
            "message": "successfully",
            "data": {
                "routeSummary": {
                    "amountIn": "2510633936114070641014",
                    "amountOut": "2508374365"
                }
            }
        })))
        .mount(server)
        .await;

    // KyberSwap /route/build
    Mock::given(method("POST"))
        .and(path("/kyber/build"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "code": 0,
            "message": "successfully",
            "data": {
                "routerAddress": format!("{KYBERSWAP_META_AGGREGATION_ROUTER_V2_ETH:#x}"),
                "data": "0xe21fd0e90000000000000000000000000000000000000000000000000000000000000001"
            }
        })))
        .mount(server)
        .await;

    // Pendle active markets API (with real underlying prices, NOT hardcoded $1.00!)
    let pendle_markets_json: Vec<_> = VERIFIED_CLEAN_PENDLE_MARKETS
        .iter()
        .map(|m| {
            serde_json::json!({
                "address": format!("{:#x}", m.pendle_market),
                "details": {
                    "impliedApy": 0.08079,
                    "underlyingPrice": 1.1195
                }
            })
        })
        .collect();
    Mock::given(method("GET"))
        .and(path("/pendle/markets/active"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "markets": pendle_markets_json
        })))
        .mount(server)
        .await;

    // Pendle SDK swap quotes for each verified market
    for m in VERIFIED_CLEAN_PENDLE_MARKETS {
        Mock::given(method("GET"))
            .and(path(format!("/pendle/sdk/markets/{:#x}/swap", m.pendle_market)))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "tx": {
                    "to": format!("{PENDLE_ROUTER_V4_ETH:#x}"),
                    "data": "0xabcd12340000000000000000000000000000000000000000000000000000000000000001"
                },
                "data": {
                    "amountOut": "2585653570321820172988",
                    "priceImpact": -0.00124
                }
            })))
            .mount(server)
            .await;
    }

    // Morpho Blue GraphQL
    let morpho_items: Vec<_> = VERIFIED_CLEAN_PENDLE_MARKETS
        .iter()
        .map(|m| {
            serde_json::json!({
                "marketId": format!("{:#x}", m.morpho_market_id),
                "state": {
                    "borrowApy": 0.04041,
                    "netBorrowApy": 0.04041,
                    "weeklyNetBorrowApy": 0.04101,
                    "liquidityAssetsUsd": 250000.99,
                    "utilization": 0.86121
                }
            })
        })
        .collect();
    Mock::given(method("POST"))
        .and(path("/morpho/graphql"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "data": { "markets": { "items": morpho_items } }
        })))
        .mount(server)
        .await;
}

fn collector_cfg_for_server(server: &MockServer) -> LiveYieldCollectorConfig {
    let base = server.uri();
    LiveYieldCollectorConfig {
        kyberswap_routes_url: format!("{base}/kyber/routes"),
        kyberswap_build_url: format!("{base}/kyber/build"),
        pendle_active_markets_url: format!("{base}/pendle/markets/active"),
        pendle_sdk_base_url: format!("{base}/pendle/sdk"),
        morpho_graphql_url: format!("{base}/morpho/graphql"),
        request_timeout: Duration::from_secs(5),
        strusd_quote_clip_usdc_raw: U256::from(2_500_000_000u64),
        pendle_quote_clip_loan_raw: U256::from(2_500_000_000u64),
    }
}

fn rpc_client_for_server(server: &MockServer, clock: MonotonicClock) -> HedgedRpcClient {
    let cfg = HedgedRpcConfig::new(
        ChainId::Ethereum,
        vec![HttpProviderConfig {
            id: 0,
            name: "mock-eth".to_string(),
            url: format!("{}/rpc", server.uri()),
        }],
    );
    HedgedRpcClient::new(cfg, clock).unwrap()
}

#[tokio::test]
async fn live_collector_pins_multicall3_block_uses_real_quotes_and_fails_loudly_on_errors() {
    let clock = MonotonicClock::new();
    let strat_cfg = Erc4626YieldArbConfig::default();

    // 1. Happy path: pinned BlockTag::Number(0x195c8c7), real KyberSwap + Pendle SDK + Morpho quotes!
    {
        let server = MockServer::start().await;
        let block_hex = format!("0x{BASE_BLOCK:x}");
        Mock::given(method("POST"))
            .and(path("/rpc"))
            .and(body_string_contains("eth_blockNumber"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "jsonrpc": "2.0",
                "id": 1,
                "result": block_hex
            })))
            .mount(&server)
            .await;

        // MUST pin eth_call to exact block hex (NOT "latest"!)
        Mock::given(method("POST"))
            .and(path("/rpc"))
            .and(body_string_contains("eth_call"))
            .and(body_string_contains(format!("\"0x{BASE_BLOCK:x}\"")))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "jsonrpc": "2.0",
                "id": 2,
                "result": build_mock_multicall3_return(None)
            })))
            .mount(&server)
            .await;

        mount_happy_external_mocks(&server).await;

        let rpc = rpc_client_for_server(&server, clock);
        let events = fetch_live_yield_events(
            &rpc,
            &strat_cfg,
            &collector_cfg_for_server(&server),
            clock,
        )
        .await
        .expect("happy live collector must succeed with pinned Multicall3 & real quotes");
        assert_eq!(events.len(), 1);
        let ev = &events[0];
        assert_eq!(ev.block_number, BASE_BLOCK);
        assert_eq!(ev.block_timestamp_s, BASE_TS_S);
        assert_eq!(ev.base_fee_wei, Wei::from_gwei(2));

        let DefiPayload::StateBatch { updates } = &ev.payload else {
            panic!("expected StateBatch");
        };
        assert_eq!(updates.len(), 1 + VERIFIED_CLEAN_PENDLE_MARKETS.len());

        // Verify REAL live quotes populated StrUsdSnapshot (no $3,000 / $0.9985 / +42 bps!)
        let StateUpdate::CustomJson { data_json, .. } = &updates[0] else {
            panic!("expected strUSD snapshot");
        };
        let strusd_snap: StrUsdSnapshot = serde_json::from_str(data_json).unwrap();
        assert_eq!(strusd_snap.eth_usd_e8, 312_500_000_000); // $3,125.00 live WETH/USDC!
        assert_eq!(strusd_snap.trusd_spot_usd_e8, 99_910_000); // $0.9991 live trUSD/USDC!
        assert_eq!(strusd_snap.buy_router, KYBERSWAP_META_AGGREGATION_ROUTER_V2_ETH);
        assert!(!strusd_snap.buy_calldata.is_empty());
        assert!(!strusd_snap.sell_calldata.is_empty());

        // Verify directional conservative rounding on Morpho & Pendle (ceil for costs/util/impact, floor for liq/apy)
        let StateUpdate::CustomJson { data_json, .. } = &updates[1] else {
            panic!("expected Pendle snapshot");
        };
        let pm_snap: PendleMorphoMarketSnapshot = serde_json::from_str(data_json).unwrap();
        assert_eq!(pm_snap.implied_apy_bps, 807); // floor(0.0807 * 10000)
        assert_eq!(pm_snap.morpho_borrow_apy_spot_bps, 405); // ceil(0.04041 * 10000) = 405!
        assert_eq!(pm_snap.morpho_util_bps, 8_613); // ceil(0.86121 * 10000) = 8613!
        assert_eq!(pm_snap.entry_slippage_bps, 13); // ceil(0.00124 * 10000) = 13!
        assert_eq!(pm_snap.underlying_spot_usd_e8, 111_950_000); // live spot, NOT $1.00!
        assert_eq!(pm_snap.underlying_fair_nav_usd_e8, 112_000_000); // live on-chain convertToAssets NAV!
        assert_eq!(pm_snap.open_debt_loan_raw, Some(U256::ZERO));
        assert!(pm_snap.yt_token.is_some());
    }

    // 2. Fail loudly when ANY required Multicall3 subcall fails (`cooldownDuration`, index 4)!
    {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/rpc"))
            .and(body_string_contains("eth_blockNumber"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "jsonrpc": "2.0",
                "id": 1,
                "result": format!("0x{BASE_BLOCK:x}")
            })))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/rpc"))
            .and(body_string_contains("eth_call"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "jsonrpc": "2.0",
                "id": 2,
                "result": build_mock_multicall3_return(Some(4)) // cooldownDuration failed!
            })))
            .mount(&server)
            .await;
        mount_happy_external_mocks(&server).await;

        let rpc = rpc_client_for_server(&server, clock);
        let err = fetch_live_yield_events(
            &rpc,
            &strat_cfg,
            &collector_cfg_for_server(&server),
            clock,
        )
        .await
        .expect_err("failed Multicall3 cooldownDuration MUST fail loudly (never default to 0!)");
        assert!(matches!(
            err,
            LiveYieldFetchError::MulticallSubcallFailed {
                context: "strUSD.cooldownDuration"
            }
        ));
    }

    // 3. Fail loudly when Morpho GraphQL returns `"errors": [...]`!
    {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/rpc"))
            .and(body_string_contains("eth_blockNumber"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "jsonrpc": "2.0",
                "id": 1,
                "result": format!("0x{BASE_BLOCK:x}")
            })))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/rpc"))
            .and(body_string_contains("eth_call"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "jsonrpc": "2.0",
                "id": 2,
                "result": build_mock_multicall3_return(None)
            })))
            .mount(&server)
            .await;
        // Mount everything except Morpho, then mount Morpho with GraphQL errors!
        Mock::given(method("POST"))
            .and(path("/morpho/graphql"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "data": null,
                "errors": [{"message": "rate limit exceeded"}]
            })))
            .mount(&server)
            .await;
        mount_happy_external_mocks(&server).await;

        let rpc = rpc_client_for_server(&server, clock);
        let err = fetch_live_yield_events(
            &rpc,
            &strat_cfg,
            &collector_cfg_for_server(&server),
            clock,
        )
        .await
        .expect_err("Morpho GraphQL errors MUST fail loudly");
        assert!(matches!(
            err,
            LiveYieldFetchError::Decode {
                context: "morpho_blue_graphql",
                ..
            }
        ));
    }

    // 4. Fail loudly when KyberSwap quote is unavailable (NEVER fabricate +42 bps)!
    {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/rpc"))
            .and(body_string_contains("eth_blockNumber"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "jsonrpc": "2.0",
                "id": 1,
                "result": format!("0x{BASE_BLOCK:x}")
            })))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/rpc"))
            .and(body_string_contains("eth_call"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "jsonrpc": "2.0",
                "id": 2,
                "result": build_mock_multicall3_return(None)
            })))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/kyber/routes"))
            .respond_with(ResponseTemplate::new(503))
            .mount(&server)
            .await;
        mount_happy_external_mocks(&server).await;

        let rpc = rpc_client_for_server(&server, clock);
        let err = fetch_live_yield_events(
            &rpc,
            &strat_cfg,
            &collector_cfg_for_server(&server),
            clock,
        )
        .await
        .expect_err("unavailable KyberSwap quote MUST return Err (never synthesize +42 bps!)");
        assert!(matches!(
            err,
            LiveYieldFetchError::HttpStatus {
                endpoint: "kyberswap_routes",
                status: 503
            }
        ));
    }

    // Ensure `address!` macro import isn't unused (keep verified address sanity check)
    assert_eq!(
        MORPHO_MARKET_PT_REUSD_20MAY2027_USDT,
        VERIFIED_CLEAN_PENDLE_MARKETS[0].morpho_market_id
    );
    assert_ne!(
        address!("0x280839980a7ed0d7717f64125fe241012e5f5815"),
        Address::ZERO
    );
}

#[tokio::test]
async fn live_collector_skips_expired_missing_and_404_pendle_markets_without_blocking_strusd_h_j() {
    let clock = MonotonicClock::new();
    let strat_cfg = Erc4626YieldArbConfig::default();

    // Case A: Block timestamp past PT-siUSD-7JAN2027 expiry (1_799_280_000) AND Pendle active
    // markets API omits the expired market -> collector MUST skip ONLY the expired market and
    // still return a valid snapshot containing strUSD + the 2 remaining active Pendle markets!
    {
        let server = MockServer::start().await;
        let expired_ts_s = 1_799_280_060u64; // 60s past PT-siUSD-7JAN2027 expiry!
        let expired_mkt = VERIFIED_CLEAN_PENDLE_MARKETS
            .iter()
            .find(|m| m.expiry_ts_s <= expired_ts_s)
            .expect("PT-siUSD-7JAN2027 must be expired at expired_ts_s");

        Mock::given(method("POST"))
            .and(path("/rpc"))
            .and(body_string_contains("eth_blockNumber"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "jsonrpc": "2.0",
                "id": 1,
                "result": format!("0x{BASE_BLOCK:x}")
            })))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/rpc"))
            .and(body_string_contains("eth_call"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "jsonrpc": "2.0",
                "id": 2,
                "result": build_mock_multicall3_return_at_ts(None, expired_ts_s)
            })))
            .mount(&server)
            .await;

        // Mount Pendle active markets API WITHOUT the expired market (exact real-world post-expiry behavior)
        let active_only_json: Vec<_> = VERIFIED_CLEAN_PENDLE_MARKETS
            .iter()
            .filter(|m| m.pendle_market != expired_mkt.pendle_market)
            .map(|m| {
                serde_json::json!({
                    "address": format!("{:#x}", m.pendle_market),
                    "details": {
                        "impliedApy": 0.08079,
                        "underlyingPrice": 1.1195
                    }
                })
            })
            .collect();
        Mock::given(method("GET"))
            .and(path("/pendle/markets/active"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "markets": active_only_json
            })))
            .mount(&server)
            .await;

        // Also return 404 if anything mistakenly tries to quote the expired market SDK endpoint
        Mock::given(method("GET"))
            .and(path(format!(
                "/pendle/sdk/markets/{:#x}/swap",
                expired_mkt.pendle_market
            )))
            .respond_with(ResponseTemplate::new(404))
            .mount(&server)
            .await;

        // Mount remaining happy mocks (KyberSwap, Morpho, active Pendle SDK quotes)
        mount_happy_external_mocks(&server).await;

        let rpc = rpc_client_for_server(&server, clock);
        let events = fetch_live_yield_events(
            &rpc,
            &strat_cfg,
            &collector_cfg_for_server(&server),
            clock,
        )
        .await
        .expect("H-J: expired Pendle market MUST be skipped cleanly without failing strUSD poll!");
        assert_eq!(events.len(), 1);
        let DefiPayload::StateBatch { updates } = &events[0].payload else {
            panic!("expected StateBatch");
        };
        // 1 strUSD snapshot + (N - 1) active Pendle markets!
        assert_eq!(updates.len(), VERIFIED_CLEAN_PENDLE_MARKETS.len());
        let StateUpdate::CustomJson { kind, .. } = &updates[0] else {
            panic!("expected strUSD CustomJson");
        };
        assert_eq!(kind, "erc4626_strusd_snapshot");
        for upd in &updates[1..] {
            let StateUpdate::CustomJson { data_json, .. } = upd else {
                panic!("expected Pendle CustomJson");
            };
            let snap: PendleMorphoMarketSnapshot = serde_json::from_str(data_json).unwrap();
            assert_ne!(
                snap.pendle_market, expired_mkt.pendle_market,
                "expired market must not be emitted"
            );
        }
    }

    // Case B: One unexpired Pendle market returns HTTP 404 from Pendle SDK swap endpoint ->
    // skip ONLY that market and still emit strUSD + remaining active markets!
    {
        let server = MockServer::start().await;
        let missing_mkt = &VERIFIED_CLEAN_PENDLE_MARKETS[0];

        Mock::given(method("POST"))
            .and(path("/rpc"))
            .and(body_string_contains("eth_blockNumber"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "jsonrpc": "2.0",
                "id": 1,
                "result": format!("0x{BASE_BLOCK:x}")
            })))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/rpc"))
            .and(body_string_contains("eth_call"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "jsonrpc": "2.0",
                "id": 2,
                "result": build_mock_multicall3_return(None)
            })))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path(format!(
                "/pendle/sdk/markets/{:#x}/swap",
                missing_mkt.pendle_market
            )))
            .respond_with(ResponseTemplate::new(404))
            .mount(&server)
            .await;
        mount_happy_external_mocks(&server).await;

        let rpc = rpc_client_for_server(&server, clock);
        let events = fetch_live_yield_events(
            &rpc,
            &strat_cfg,
            &collector_cfg_for_server(&server),
            clock,
        )
        .await
        .expect("H-J: single 404 Pendle SDK market MUST be skipped cleanly!");
        assert_eq!(events.len(), 1);
        let DefiPayload::StateBatch { updates } = &events[0].payload else {
            panic!("expected StateBatch");
        };
        assert_eq!(updates.len(), VERIFIED_CLEAN_PENDLE_MARKETS.len());
    }
}
