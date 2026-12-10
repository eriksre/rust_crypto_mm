use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

use alloy_primitives::{Address, B256, address};
use hdrhistogram::Histogram;
use mm_core::{EventTimings, MonotonicClock};
use mm_defi_core::{
    ChainId, DefiEvent, DefiExecutor, DefiIntent, DefiPayload, DefiRiskGuard, DefiRiskLimits,
    DefiStrategy, ExecutionVenue, GuardedDefiExecutor, HyperliquidActionKind, StateUpdate,
    TxOutcome, TxStatus, UsdE8, Wei,
};
use mm_defi_evm::LocalEvmSigner;
use mm_defi_evm::protocols::hyperliquid::{
    HlExchangeAction, hip3_asset_id, sign_l1_action,
};
use mm_defi_replay::{
    PaperShadowExecutor, ReplayStressConfig, read_fixture_events, run_replay_with_factory,
};
use mm_defi_strategies::hip3_cross_dex::{
    Hip3CollectorConfig, Hip3CrossDexConfig, Hip3CrossDexStrategy, Hip3DexMetaUpdate,
    Hip3MarginStateUpdate, KIND_HIP3_DEX_META, KIND_HIP3_MARGIN_STATE, fetch_live_hip3_events,
};
use mm_defi_strategies::{build_strategy, list_strategies};
use parking_lot::Mutex;

// Standard Hardhat / Anvil well-known public test key #0 (NEVER a real secret).
const TEST_KEY_0: &str = "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80";
const TEST_ADDR_0: Address = address!("0xf39Fd6e51aad88F6F4ce6aB8827279cffFb92266");

fn workspace_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("crates/")
        .parent()
        .expect("workspace root")
        .to_path_buf()
}

fn fixture_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join("hip3_cross_dex_replay.jsonl")
}

struct TestSnap<'a> {
    mono_ns: u64,
    dex: &'a str,
    coin: &'a str,
    bid_e8: i64,
    ask_e8: i64,
    sz_e8: i64,
    oracle_e8: i64,
    funding_hourly_e8: i64,
    growth_mode: bool,
    only_isolated: bool,
}

fn mk_snapshot(s: TestSnap<'_>) -> DefiEvent {
    let ts_s = 1_796_814_800 + (s.mono_ns / 1_000_000_000);
    DefiEvent {
        chain: ChainId::HyperEvm,
        block_number: 0,
        block_hash: B256::ZERO,
        block_timestamp_s: ts_s,
        base_fee_wei: Wei::ZERO,
        timings: EventTimings::from_wire(s.mono_ns, (ts_s as i64) * 1_000_000_000, 0),
        payload: DefiPayload::HyperliquidDexSnapshot {
            dex: s.dex.to_string(),
            coin: s.coin.to_string(),
            bid_e8: s.bid_e8,
            ask_e8: s.ask_e8,
            bid_sz_e8: s.sz_e8,
            ask_sz_e8: s.sz_e8,
            oracle_e8: s.oracle_e8,
            funding_hourly_e8: s.funding_hourly_e8,
            growth_mode: s.growth_mode,
            only_isolated: s.only_isolated,
        },
    }
}

fn mk_meta_event(mono_ns: u64, upd: Hip3DexMetaUpdate) -> DefiEvent {
    let ts_s = 1_796_814_800 + (mono_ns / 1_000_000_000);
    DefiEvent {
        chain: ChainId::HyperEvm,
        block_number: 0,
        block_hash: B256::ZERO,
        block_timestamp_s: ts_s,
        base_fee_wei: Wei::ZERO,
        timings: EventTimings::from_wire(mono_ns, (ts_s as i64) * 1_000_000_000, 0),
        payload: DefiPayload::StateBatch {
            updates: vec![StateUpdate::CustomJson {
                kind: KIND_HIP3_DEX_META.to_string(),
                data_json: serde_json::to_string(&upd).unwrap(),
            }],
        },
    }
}

fn load_shipped_hip3_config() -> Hip3CrossDexConfig {
    let cfg_path = workspace_root()
        .join("config")
        .join("defi_hip3_cross_dex.example.yaml");
    let raw = std::fs::read_to_string(&cfg_path).expect("shipped HIP-3 strategy YAML exists");
    serde_yaml::from_str(&raw).expect("shipped HIP-3 strategy YAML parses cleanly")
}

/// Replay/test config with growth-mode fees (`90/30 ppm`) and `allow_maker_taker: true` enabled
/// explicitly for verifying Wave 2 tight-spread & maker-taker lifecycle mechanics.
fn growth_mode_test_config() -> Hip3CrossDexConfig {
    Hip3CrossDexConfig {
        allow_maker_taker: true,
        growth_taker_fee_ppm: 90,
        growth_maker_fee_ppm: 30,
        ..Hip3CrossDexConfig::default()
    }
}

fn load_shipped_hip3_risk_limits() -> DefiRiskLimits {
    let risk_path = workspace_root()
        .join("config")
        .join("defi_risk_hip3_cross_dex.example.yaml");
    DefiRiskLimits::from_yaml_file(&risk_path)
        .expect("shipped HIP-3 risk YAML loads and validates cleanly")
}

fn mk_outcome(intent: &DefiIntent, status: TxStatus) -> TxOutcome {
    TxOutcome {
        intent_id: intent.intent_id(),
        strategy_id: intent.strategy_id().to_string(),
        venue: intent.venue(),
        tx_hash: B256::ZERO,
        status,
        block_number: None,
        gas_used: 0,
        realized_gas_cost_usd_e8: UsdE8::ZERO,
        realized_pnl_usd_e8: UsdE8::ZERO,
        inventory_delta_usd_e8: UsdE8::ZERO,
        reason: None,
        filled_size_e8: None,
    }
}

fn confirm_all(strat: &mut Hip3CrossDexStrategy, intents: &[DefiIntent]) {
    for intent in intents {
        assert!(
            intent.intent_id() > 0,
            "every emitted HIP-3 intent must have a non-zero monotonic intent_id"
        );
        strat.on_tx_outcome(&mk_outcome(intent, TxStatus::Confirmed));
    }
}

fn count_sig_figs(wire: &str) -> usize {
    let digits: String = wire.chars().filter(|c| c.is_ascii_digit()).collect();
    let trimmed_leading = digits.trim_start_matches('0');
    let trimmed = trimmed_leading.trim_end_matches('0');
    trimmed.len()
}

#[test]
fn example_yaml_config_loads_and_registers_via_build_strategy() {
    let all = list_strategies();
    assert!(all.iter().any(|m| m.id == "hip3_cross_dex"));

    let cfg_path = workspace_root()
        .join("config")
        .join("defi_hip3_cross_dex.example.yaml");
    let raw = std::fs::read_to_string(&cfg_path).expect("example yaml exists");
    assert!(raw.contains("DEFI_HIP3_AGENT_KEY"));
    assert!(raw.contains("[ASSUMPTION]"));
    assert!(!raw.contains("0xac0974"));

    let strat = build_strategy("hip3_cross_dex", Some(&cfg_path)).unwrap();
    assert_eq!(strat.id(), "hip3_cross_dex");
    assert_eq!(strat.required_chains(), &[ChainId::HyperEvm]);

    // C-A & M9: shipped config MUST default to IOC-only (`allow_maker_taker = false`) and
    // conservative measured base fees (`450 / 150 ppm`).
    let shipped_cfg = load_shipped_hip3_config();
    assert!(!shipped_cfg.allow_maker_taker);
    assert_eq!(shipped_cfg.growth_taker_fee_ppm, 450);
    assert_eq!(shipped_cfg.growth_maker_fee_ppm, 150);

    // M8: shipped risk config honors AGENTS.md $500-$5,000 starting pool & $35 daily loss cap.
    let limits = load_shipped_hip3_risk_limits();
    assert_eq!(limits.max_daily_loss_e8, 3_500_000_000);
    assert_eq!(limits.max_tx_notional_usd_e8, 500_000_000_000);
    assert_eq!(limits.max_strategy_inventory_usd_e8, 500_000_000_000);
    assert_eq!(limits.min_net_profit_bps, 2);
    assert_eq!(limits.min_net_profit_usd_e8, 10_000_000);
}

#[test]
fn real_live_and_wave2_fixture_captures_basis_funding_and_blocks_all_adversarial_traps() {
    let events = read_fixture_events(&fixture_path()).expect("valid replay jsonl fixture");
    assert!(events.len() >= 30, "expected >=30 real+adversarial events");

    // 0. First verify conservative shipped config (450/150 ppm, allow_maker_taker=false):
    //    blocks ALL sub-20.2 bps spreads & ALL maker-taker entries, while firing ONLY on the
    //    >= 20.2 bps taker-taker META dislocation!
    {
        let mut conservative = Hip3CrossDexStrategy::new(load_shipped_hip3_config()).unwrap();
        let mut tick_intents = Vec::new();
        for ev in &events {
            tick_intents.clear();
            conservative.on_event(ev, &mut tick_intents);
            confirm_all(&mut conservative, &tick_intents);
        }
        assert_eq!(
            conservative.stats().maker_taker_entries,
            0,
            "C-A: default allow_maker_taker=false must emit ZERO maker-taker entries"
        );
        assert_eq!(
            conservative.stats().taker_entries,
            1,
            "M9: conservative 450/150 ppm fees must only enter >= 20.2 bps taker cross"
        );
    }

    let mut strat = Hip3CrossDexStrategy::new(growth_mode_test_config()).unwrap();
    let initial_reserve = strat.idle_usdc_reserve_e8();
    assert_eq!(initial_reserve, UsdE8::from_dollars(6_000)); // 30% of $20,000

    let mut all_intents = Vec::new();
    let mut tick_intents = Vec::new();
    for ev in &events {
        tick_intents.clear();
        strat.on_event(ev, &mut tick_intents);
        confirm_all(&mut strat, &tick_intents);
        all_intents.append(&mut tick_intents);
    }

    let hl_actions: Vec<&HyperliquidActionKind> = all_intents
        .iter()
        .filter_map(|i| match i {
            DefiIntent::HyperliquidAction(a) => Some(&a.action),
            _ => None,
        })
        .collect();

    // 1. Real live NVDA (xyz:NVDA <-> io:NVDA) and Wave 2 NBIS (xyz:NBIS <-> io:NBIS) enter taker-taker
    assert!(
        strat.stats().taker_entries >= 2,
        "expected >=2 taker entries (NVDA, NBIS), got {:?}",
        strat.stats()
    );
    assert!(
        hl_actions.iter().any(|a| matches!(
            a,
            HyperliquidActionKind::PlaceOrder { coin, is_buy: true, post_only: false, reduce_only: false, .. }
            if coin == "xyz:NVDA"
        )),
        "expected IOC long xyz:NVDA leg"
    );
    assert!(
        hl_actions.iter().any(|a| matches!(
            a,
            HyperliquidActionKind::PlaceOrder { coin, is_buy: false, post_only: false, reduce_only: false, .. }
            if coin == "io:NVDA"
        )),
        "expected IOC short io:NVDA leg"
    );
    assert!(
        hl_actions.iter().any(|a| matches!(
            a,
            HyperliquidActionKind::PlaceOrder { coin, is_buy: true, post_only: false, reduce_only: false, .. }
            if coin == "io:NBIS"
        )),
        "expected IOC long io:NBIS leg"
    );
    assert!(
        hl_actions.iter().any(|a| matches!(
            a,
            HyperliquidActionKind::PlaceOrder { coin, is_buy: false, post_only: false, reduce_only: false, .. }
            if coin == "xyz:NBIS"
        )),
        "expected IOC short xyz:NBIS leg"
    );

    // 2. Real live NET (xyz:NET <-> para:NET) triggers maker-taker ALO on thinner para:NET
    //    and ONLY emits IOC xyz:NET hedge AFTER maker confirmation!
    assert!(
        strat.stats().maker_taker_entries >= 1,
        "expected >=1 maker-taker entry (para:NET ALO + deferred xyz:NET IOC), got {:?}",
        strat.stats()
    );
    assert!(
        strat.stats().maker_hedges_emitted >= 1,
        "expected >=1 deferred IOC hedge after maker confirm, got {:?}",
        strat.stats()
    );
    assert!(
        hl_actions.iter().any(|a| matches!(
            a,
            HyperliquidActionKind::PlaceOrder { coin, post_only: true, reduce_only: false, .. }
            if coin == "para:NET"
        )),
        "expected passive ALO maker order on para:NET"
    );
    assert!(
        hl_actions.iter().any(|a| matches!(
            a,
            HyperliquidActionKind::PlaceOrder { coin, is_buy: true, post_only: false, reduce_only: false, .. }
            if coin == "xyz:NET"
        )),
        "expected deferred IOC long hedge on xyz:NET"
    );

    // 3. Adversarial Trap (a): Oracle scale mismatch (xyz:ANT ~$115 vs io:ANTH ~$2,035) MUST be rejected
    assert!(
        strat.stats().rejected_oracle_parity >= 1,
        "oracle parity guard must reject xyz:ANT vs io:ANTH"
    );
    assert!(
        !hl_actions.iter().any(|a| matches!(
            a,
            HyperliquidActionKind::PlaceOrder { coin, .. } if coin == "io:ANTH"
        )),
        "io:ANTH must NEVER receive an order"
    );

    // 4. Adversarial Trap (b): growthMode = false on io:MU MUST be rejected
    assert!(
        strat.stats().rejected_growth_mode >= 1,
        "growthMode = false trap on MU must be rejected"
    );
    assert!(
        !hl_actions.iter().any(|a| matches!(
            a,
            HyperliquidActionKind::PlaceOrder { coin, .. } if coin.ends_with(":MU")
        )),
        "MU must NEVER receive an order when growthMode = false"
    );

    // 5. Adversarial Trap (c): Isolated margin ratio < 25% on short io:NVDA MUST emit UpdateIsolatedMargin top-up
    assert!(
        strat.stats().margin_topups_emitted >= 1,
        "expected UpdateIsolatedMargin top-up when margin ratio < 25%, stats={:?}",
        strat.stats()
    );
    let topup_total_e8: i128 = hl_actions
        .iter()
        .filter_map(|a| match a {
            HyperliquidActionKind::UpdateIsolatedMargin {
                coin,
                is_long,
                delta_usd_e8,
                ..
            } if coin == "io:NVDA" => {
                // The short io:NVDA leg must be topped up as a short (`isBuy: false`).
                assert!(!is_long, "io:NVDA short-leg top-up carried is_long = true");
                Some(delta_usd_e8.0)
            }
            _ => None,
        })
        .sum();
    assert!(topup_total_e8 > 0, "expected positive io:NVDA margin top-up");
    assert_eq!(
        strat.idle_usdc_reserve_e8().0,
        initial_reserve.0 - topup_total_e8,
        "idle USDC reserve must be debited by exact margin top-up amount"
    );

    // 6. Adversarial Trap (d): Earnings basis blowout > 100 bps on NBIS MUST flatten BOTH legs
    assert!(
        strat.stats().basis_blowout_flattens >= 1,
        "expected basis blowout emergency flatten on NBIS"
    );
    assert!(hl_actions.iter().any(|a| matches!(
        a,
        HyperliquidActionKind::PlaceOrder { coin, reduce_only: true, is_buy: false, .. }
        if coin == "io:NBIS"
    )));
    assert!(hl_actions.iter().any(|a| matches!(
        a,
        HyperliquidActionKind::PlaceOrder { coin, reduce_only: true, is_buy: true, .. }
        if coin == "xyz:NBIS"
    )));

    // 7. Adversarial Trap (e): Delisting flag on para:NET MUST flatten BOTH legs
    assert!(
        strat.stats().delist_halt_flattens >= 1,
        "expected delist emergency flatten on NET"
    );
    assert!(hl_actions.iter().any(|a| matches!(
        a,
        HyperliquidActionKind::PlaceOrder { coin, reduce_only: true, .. }
        if coin == "para:NET"
    )));
    assert!(hl_actions.iter().any(|a| matches!(
        a,
        HyperliquidActionKind::PlaceOrder { coin, reduce_only: true, .. }
        if coin == "xyz:NET"
    )));
    // After all confirmations, NVDA and META remain open & hedged; zero dangling pending intents!
    assert_eq!(strat.open_pair_count(), 2);
    assert_eq!(strat.hedged_pair_count(), 2);
    assert_eq!(strat.pending_intent_count(), 0);
}

#[test]
fn oracle_parity_guard_enforces_exact_15_bps_ceiling_and_blocks_scale_mismatch() {
    let mut strat = Hip3CrossDexStrategy::new(growth_mode_test_config()).unwrap();
    let mut out = Vec::new();

    // Case 1: 16 bps oracle divergence (100.00 vs 100.16) despite huge apparent cross -> REJECT
    strat.on_event(
        &mk_snapshot(TestSnap {
            mono_ns: 1_000_000_000,
            dex: "xyz",
            coin: "xyz:TEST",
            bid_e8: 99_99000000,
            ask_e8: 100_00000000,
            sz_e8: 500_00000000,
            oracle_e8: 100_00000000,
            funding_hourly_e8: 1_000,
            growth_mode: true,
            only_isolated: false,
        }),
        &mut out,
    );
    strat.on_event(
        &mk_snapshot(TestSnap {
            mono_ns: 1_100_000_000,
            dex: "io",
            coin: "io:TEST",
            bid_e8: 100_15000000,
            ask_e8: 100_17000000,
            sz_e8: 500_00000000,
            oracle_e8: 100_16000000, // +16 bps oracle mismatch
            funding_hourly_e8: 5_000,
            growth_mode: true,
            only_isolated: false,
        }),
        &mut out,
    );
    assert!(out.is_empty(), "16 bps oracle divergence must be rejected");
    assert_eq!(strat.stats().rejected_oracle_parity, 1);

    // Case 2: 15 bps oracle divergence (100.00 vs 100.15) with valid cross & funding -> ALLOW
    strat.on_event(
        &mk_snapshot(TestSnap {
            mono_ns: 2_000_000_000,
            dex: "io",
            coin: "io:TEST",
            bid_e8: 100_14000000,
            ask_e8: 100_16000000,
            sz_e8: 500_00000000,
            oracle_e8: 100_15000000, // exact 15 bps boundary
            funding_hourly_e8: 5_000,
            growth_mode: true,
            only_isolated: false,
        }),
        &mut out,
    );
    assert_eq!(out.len(), 2, "exact 15 bps oracle parity must pass");
}

#[test]
fn fail_closed_growth_mode_and_deployer_fee_scale_gate_blocks_elevated_fees() {
    let mut strat = Hip3CrossDexStrategy::new(Hip3CrossDexConfig::default()).unwrap();
    let mut out = Vec::new();

    // Elevate io:NVDA deployerFeeScale to 1.05x (10_500 bps > 10_000 limit)
    strat.on_event(
        &mk_meta_event(
            500_000_000,
            Hip3DexMetaUpdate {
                dex: "io".into(),
                coin: Some("io:NVDA".into()),
                deployer_fee_scale_bps: Some(10_500),
                is_delisted: Some(false),
                near_earnings_halt: Some(false),
                max_leverage: Some(25),
                sz_decimals: Some(2),
            },
        ),
        &mut out,
    );

    strat.on_event(
        &mk_snapshot(TestSnap {
            mono_ns: 1_000_000_000,
            dex: "xyz",
            coin: "xyz:NVDA",
            bid_e8: 128_67000000,
            ask_e8: 128_68000000,
            sz_e8: 300_00000000,
            oracle_e8: 128_65000000,
            funding_hourly_e8: 1_950,
            growth_mode: true,
            only_isolated: false,
        }),
        &mut out,
    );
    strat.on_event(
        &mk_snapshot(TestSnap {
            mono_ns: 1_100_000_000,
            dex: "io",
            coin: "io:NVDA",
            bid_e8: 128_77000000,
            ask_e8: 128_79000000,
            sz_e8: 300_00000000,
            oracle_e8: 128_67000000,
            funding_hourly_e8: 6_531,
            growth_mode: true,
            only_isolated: false,
        }),
        &mut out,
    );
    assert!(out.is_empty(), "deployerFeeScale > 1.0x must fail closed");
    assert_eq!(strat.stats().rejected_fee_scale, 1);

    // Lower back to 1.0x (10_000 bps), but set growth_mode = false on leg A -> still rejected!
    strat.on_event(
        &mk_meta_event(
            1_500_000_000,
            Hip3DexMetaUpdate {
                dex: "io".into(),
                coin: Some("io:NVDA".into()),
                deployer_fee_scale_bps: Some(10_000),
                is_delisted: None,
                near_earnings_halt: None,
                max_leverage: None,
                sz_decimals: None,
            },
        ),
        &mut out,
    );
    strat.on_event(
        &mk_snapshot(TestSnap {
            mono_ns: 1_600_000_000,
            dex: "xyz",
            coin: "xyz:NVDA",
            bid_e8: 128_67000000,
            ask_e8: 128_68000000,
            sz_e8: 300_00000000,
            oracle_e8: 128_65000000,
            funding_hourly_e8: 1_950,
            growth_mode: false, // growthMode disabled!
            only_isolated: false,
        }),
        &mut out,
    );
    assert!(out.is_empty(), "growthMode = false must fail closed");
    assert_eq!(strat.stats().rejected_growth_mode, 1);
}

#[test]
fn eip712_phantom_agent_signs_strategy_emitted_intents_deterministically() {
    let signer = LocalEvmSigner::from_hex_key(TEST_KEY_0, Some(TEST_ADDR_0)).unwrap();
    let events = read_fixture_events(&fixture_path()).unwrap();
    let mut strat = Hip3CrossDexStrategy::new(growth_mode_test_config()).unwrap();

    let mut intents = Vec::new();
    let mut tick_intents = Vec::new();
    for ev in &events {
        tick_intents.clear();
        strat.on_event(ev, &mut tick_intents);
        confirm_all(&mut strat, &tick_intents);
        intents.append(&mut tick_intents);
    }

    // Also include startup isolated-leverage actions (<= 2x)
    let startup_lev = strat.config().startup_leverage_actions(&[
        ("xyz".into(), "xyz:NVDA".into()),
        ("io".into(), "io:NVDA".into()),
    ]);
    assert_eq!(startup_lev.len(), 2);
    for act in &startup_lev {
        assert!(matches!(
            act,
            HyperliquidActionKind::UpdateLeverage { leverage: 2, is_cross: false, .. }
        ));
    }

    let mut signed_count = 0usize;
    let base_nonce = 1_796_814_800_000u64;
    for (idx, intent) in intents.iter().enumerate() {
        let DefiIntent::HyperliquidAction(hl_act) = intent else {
            continue;
        };
        let asset_id = match &hl_act.action {
            HyperliquidActionKind::PlaceOrder { dex, .. }
            | HyperliquidActionKind::CancelOrder { dex, .. }
            | HyperliquidActionKind::UpdateLeverage { dex, .. }
            | HyperliquidActionKind::UpdateIsolatedMargin { dex, .. } => match dex.as_str() {
                "xyz" => hip3_asset_id(1, 2).unwrap(),
                "para" => hip3_asset_id(8, 9).unwrap(),
                "io" => hip3_asset_id(10, 14).unwrap(),
                _ => hip3_asset_id(1, 0).unwrap(),
            },
        };
        let wire = HlExchangeAction::from_core_action(&hl_act.action, asset_id).unwrap();
        let s1 = sign_l1_action(&signer, &wire, None, base_nonce + idx as u64, None, true).unwrap();
        let s2 = sign_l1_action(&signer, &wire, None, base_nonce + idx as u64, None, true).unwrap();
        assert_eq!(s1, s2, "EIP-712 phantom-agent signature must be deterministic");
        assert_eq!(s1.recover_signer().unwrap(), TEST_ADDR_0);
        if let HlExchangeAction::Order { orders, .. } = &s1.request.action {
            for o in orders {
                assert!(!o.p.ends_with('.'));
                assert!(!o.s.ends_with('.'));
                assert!(
                    count_sig_figs(&o.p) <= 5,
                    "price wire string exceeds 5 sig figs: {}",
                    o.p
                );
                if let Some((_, frac)) = o.p.split_once('.') {
                    assert!(!frac.ends_with('0'), "price wire string has trailing zero: {}", o.p);
                    assert!(
                        frac.len() <= 4,
                        "price wire string exceeds 6 - sz_decimals(2) = 4 decimals: {}",
                        o.p
                    );
                }
                if let Some((_, frac)) = o.s.split_once('.') {
                    assert!(!frac.ends_with('0'), "size wire string has trailing zero: {}", o.s);
                    assert!(
                        frac.len() <= 2,
                        "size wire string exceeds sz_decimals(2): {}",
                        o.s
                    );
                }
            }
        }
        signed_count += 1;
    }
    assert!(signed_count >= 9, "expected >=9 signed HL actions across entries/topups/flattens, got {signed_count}");
}

#[tokio::test]
async fn replay_with_delays_0_1_2_5_guarded_shadow_executor_and_hot_path_latency() {
    let events = read_fixture_events(&fixture_path()).unwrap();
    let strategy_cfg = load_shipped_hip3_config();
    let limits = load_shipped_hip3_risk_limits();
    let stress = ReplayStressConfig {
        gas_multiplier_bps: 10_000,
        profit_decay_per_delay_bps: 0,
        fallback_step_ns: 1_000_000_000,
        risk_limits: limits.clone(),
    };

    // 1. Deterministic interactive delay-sensitivity replay across delays &[0, 1, 2, 5]
    //    using the ACTUAL shipped strategy YAML + shipped HIP-3 risk YAML together!
    let report = run_replay_with_factory(
        || Hip3CrossDexStrategy::new(strategy_cfg.clone()).unwrap(),
        &events,
        &[0, 1, 2, 5],
        &stress,
    )
    .unwrap();
    assert_eq!(report.strategy_id, "hip3_cross_dex");
    assert_eq!(report.runs.len(), 4);

    for run in &report.runs {
        eprintln!(
            "HIP3 REPLAY delay=+{} | events={} emitted={} accepted={} rejected={} outcomes={} gross={} cost={} net={} realized={} mtm={} | p50={}ns p95={}ns p99={}ns max={}ns | rejects={:?}",
            run.delay_steps,
            run.events_processed,
            run.intents_emitted,
            run.risk_accepted,
            run.risk_rejected,
            run.outcomes_delivered,
            run.gross_profit_usd_e8,
            run.gas_and_fee_cost_usd_e8,
            run.net_profit_usd_e8,
            run.realized_pnl_usd_e8,
            run.unrealized_pnl_usd_e8,
            run.decision_latency_p50_ns,
            run.decision_latency_p95_ns,
            run.decision_latency_p99_ns,
            run.decision_latency_max_ns,
            run.reject_breakdown,
        );
        assert!(run.intents_emitted >= 2);
        assert_eq!(
            run.risk_rejected, 0,
            "unexpected risk rejection with shipped YAML configs at delay +{}: {:?}",
            run.delay_steps, run.reject_breakdown
        );
        assert_eq!(run.risk_accepted, run.intents_emitted);
        assert_eq!(run.outcomes_delivered, run.intents_emitted);
        if run.delay_steps == 0 {
            assert!(
                run.net_profit_usd_e8.0 > 0,
                "expected strictly positive net PnL at delay +0, got {}",
                run.net_profit_usd_e8
            );
        }
    }
    // Genuine tape-price delay sensitivity: delayed execution against future quotes decays edge.
    assert!(report.runs[2].net_profit_usd_e8 < report.runs[0].net_profit_usd_e8);

    // 1b. Also verify full growth-mode replay (`90/30 ppm`, `allow_maker_taker = true`) still
    //     exercises all multi-pair entries, topups, and flattens cleanly!
    let growth_cfg = growth_mode_test_config();
    let growth_stress = ReplayStressConfig {
        risk_limits: DefiRiskLimits {
            max_strategy_inventory_usd_e8: 2_000_000_000_000,
            ..limits.clone()
        },
        ..stress.clone()
    };
    let growth_report = run_replay_with_factory(
        || Hip3CrossDexStrategy::new(growth_cfg.clone()).unwrap(),
        &events,
        &[0, 1],
        &growth_stress,
    )
    .unwrap();
    assert!(growth_report.runs[0].intents_emitted >= 9);
    assert!(growth_report.runs[1].net_profit_usd_e8 < growth_report.runs[0].net_profit_usd_e8);

    // 2. End-to-end execution through GuardedDefiExecutor<PaperShadowExecutor> with shipped configs
    let clock = MonotonicClock::new();
    let guard = Arc::new(Mutex::new(DefiRiskGuard::new(limits)));
    let paper = PaperShadowExecutor::new(clock);
    let guarded = GuardedDefiExecutor::new(paper, Arc::clone(&guard), clock);

    let mut live_strat = Hip3CrossDexStrategy::new(strategy_cfg.clone()).unwrap();
    let mut emitted = Vec::new();
    let mut confirmed_count = 0usize;
    let mut total_shadow_pnl_e8 = 0i128;

    for ev in &events {
        emitted.clear();
        let now_ns = clock.now_mono_ns();
        guarded.record_venue_heartbeat(ExecutionVenue::HyperliquidL1, now_ns);
        live_strat.on_event(ev, &mut emitted);
        for mut intent in emitted.drain(..) {
            // Rebase monotonic deadline onto the live MonotonicClock for async executor check.
            if let DefiIntent::HyperliquidAction(ref mut act) = intent {
                act.max_valid_mono_ns = now_ns.saturating_add(60_000_000_000);
            }
            let ack = guarded
                .submit(&intent)
                .await
                .expect("guarded shadow executor must accept valid HIP-3 action");
            assert_eq!(ack.provider_name, "paper-shadow");
            let outcomes = guarded.poll_outcomes().await.unwrap();
            assert_eq!(outcomes.len(), 1);
            assert_eq!(outcomes[0].status, TxStatus::Confirmed);
            total_shadow_pnl_e8 += outcomes[0].realized_pnl_usd_e8.0;
            live_strat.on_tx_outcome(&outcomes[0]);
            confirmed_count += 1;
        }
    }
    assert!(confirmed_count >= 2);
    // Honest paper accounting (C2): realized PnL reflects actual entry-vs-flatten fill prices
    // (including the adversarial basis-blowout stop-loss in the fixture) and matches risk guard.
    assert_eq!(guard.lock().daily_realized_pnl_e8(), UsdE8(total_shadow_pnl_e8));
    assert!(!guard.lock().is_halted());

    // 3. Hot-path decision latency micro-benchmark (10,000 steady-state snapshot evaluations)
    let mut bench_strat = Hip3CrossDexStrategy::new(Hip3CrossDexConfig::default()).unwrap();
    let mut bench_out = Vec::with_capacity(8);
    // Warm up maps with initial quotes
    for ev in &events[..16] {
        bench_out.clear();
        bench_strat.on_event(ev, &mut bench_out);
    }
    let mut hist = Histogram::<u64>::new_with_bounds(1, 60_000_000_000, 3).unwrap();
    let sample_ev = &events[16];
    for _ in 0..10_000 {
        bench_out.clear();
        let t0 = Instant::now();
        bench_strat.on_event(sample_ev, &mut bench_out);
        let ns = t0.elapsed().as_nanos().clamp(1, 60_000_000_000) as u64;
        let _ = hist.record(ns);
    }
    let p50 = hist.value_at_quantile(0.50);
    let p95 = hist.value_at_quantile(0.95);
    let p99 = hist.value_at_quantile(0.99);
    eprintln!(
        "HIP3 HOT-PATH BENCH (10,000 steady-state ticks): p50={p50}ns p95={p95}ns p99={p99}ns max={}ns",
        hist.max()
    );
    // Generous debug-build ceiling (typically < 10us in debug, < 500ns in release)
    assert!(
        p50 < 200_000,
        "hot-path decision p50 latency too high: {p50}ns"
    );
}

#[test]
fn isolated_margin_reserve_exhaustion_flattens_both_legs_and_invalid_books_fail_closed() {
    // Tight $2,000 capital -> 30% idle USDC reserve = $600; 2.0x isolated leverage on $1,000/leg
    let cfg = Hip3CrossDexConfig {
        total_capital_usd_e8: 200_000_000_000, // $2,000
        idle_usdc_reserve_bps: 3_000,          // $600 idle USDC buffer
        max_leg_notional_usd_e8: 100_000_000_000,
        ..growth_mode_test_config()
    };
    let mut strat = Hip3CrossDexStrategy::new(cfg).unwrap();
    let mut out = Vec::new();

    // Malformed / crossed book must be rejected cleanly with zero panics or silent coercions
    strat.on_event(
        &mk_snapshot(TestSnap {
            mono_ns: 500_000_000,
            dex: "xyz",
            coin: "xyz:BAD",
            bid_e8: 100_00000000,
            ask_e8: 99_00000000, // crossed!
            sz_e8: 10_00000000,
            oracle_e8: 100_00000000,
            funding_hourly_e8: 0,
            growth_mode: true,
            only_isolated: false,
        }),
        &mut out,
    );
    assert!(out.is_empty());
    assert_eq!(strat.stats().rejected_invalid_book, 1);

    // Open a clean NVDA pair ($700/leg at 2.0x => $350 isolated margin per leg)
    strat.on_event(
        &mk_snapshot(TestSnap {
            mono_ns: 1_000_000_000,
            dex: "xyz",
            coin: "xyz:NVDA",
            bid_e8: 100_00000000,
            ask_e8: 100_01000000,
            sz_e8: 500_00000000,
            oracle_e8: 100_00000000,
            funding_hourly_e8: 1_000,
            growth_mode: true,
            only_isolated: false,
        }),
        &mut out,
    );
    strat.on_event(
        &mk_snapshot(TestSnap {
            mono_ns: 1_050_000_000,
            dex: "io",
            coin: "io:NVDA",
            bid_e8: 100_10000000,
            ask_e8: 100_12000000,
            sz_e8: 500_00000000,
            oracle_e8: 100_05000000,
            funding_hourly_e8: 5_000,
            growth_mode: true,
            only_isolated: false,
        }),
        &mut out,
    );
    assert_eq!(out.len(), 2);
    assert_eq!(strat.open_pair_count(), 1);
    assert_eq!(strat.hedged_pair_count(), 0, "must remain PendingEntry until both legs confirm");
    confirm_all(&mut strat, &out);
    assert_eq!(strat.hedged_pair_count(), 1);
    out.clear();

    // Extreme +90% gap on both legs: short io:NVDA needs > $600 top-up (exceeds entire $600 idle reserve)
    // => MUST fall back to emergency reduce_only flatten on BOTH legs!
    strat.on_event(
        &mk_snapshot(TestSnap {
            mono_ns: 2_000_000_000,
            dex: "xyz",
            coin: "xyz:NVDA",
            bid_e8: 189_90000000,
            ask_e8: 189_95000000,
            sz_e8: 500_00000000,
            oracle_e8: 189_92000000,
            funding_hourly_e8: 1_000,
            growth_mode: true,
            only_isolated: false,
        }),
        &mut out,
    );
    strat.on_event(
        &mk_snapshot(TestSnap {
            mono_ns: 2_050_000_000,
            dex: "io",
            coin: "io:NVDA",
            bid_e8: 189_98000000,
            ask_e8: 190_02000000,
            sz_e8: 500_00000000,
            oracle_e8: 190_00000000,
            funding_hourly_e8: 5_000,
            growth_mode: true,
            only_isolated: false,
        }),
        &mut out,
    );
    assert_eq!(strat.stats().reserve_exhausted_flattens, 1);
    // C7: Position MUST stay tracked in Flattening until BOTH close orders confirm!
    assert_eq!(strat.open_pair_count(), 1);
    assert!(strat.is_pair_flattening("NVDA:io|xyz"));
    assert_eq!(out.len(), 2);
    for intent in &out {
        assert!(intent.is_risk_reducing());
        assert!(matches!(
            intent,
            DefiIntent::HyperliquidAction(a)
                if a.is_risk_reducing
                    && matches!(a.action, HyperliquidActionKind::PlaceOrder { reduce_only: true, .. })
        ));
    }
    confirm_all(&mut strat, &out);
    assert_eq!(strat.open_pair_count(), 0);
    assert_eq!(strat.allocated_margin_usd_e8(), UsdE8::ZERO);
}

#[test]
fn maker_taker_defers_ioc_hedge_until_maker_confirms_and_aborts_cleanly_on_reject() {
    // 0. C-A safety default: `allow_maker_taker` defaults to `false` -> wide-spread maker-taker
    //    candidate MUST NOT emit any ALO maker order!
    {
        let default_cfg = Hip3CrossDexConfig {
            growth_taker_fee_ppm: 90,
            growth_maker_fee_ppm: 30,
            ..Hip3CrossDexConfig::default()
        };
        assert!(!default_cfg.allow_maker_taker);
        let mut disabled_strat = Hip3CrossDexStrategy::new(default_cfg).unwrap();
        let mut disabled_out = Vec::new();
        disabled_strat.on_event(
            &mk_snapshot(TestSnap {
                mono_ns: 1_000_000_000,
                dex: "xyz",
                coin: "xyz:NET",
                bid_e8: 356_15000000,
                ask_e8: 356_19000000,
                sz_e8: 40_00000000,
                oracle_e8: 356_17000000,
                funding_hourly_e8: 625,
                growth_mode: true,
                only_isolated: true,
            }),
            &mut disabled_out,
        );
        disabled_strat.on_event(
            &mk_snapshot(TestSnap {
                mono_ns: 1_050_000_000,
                dex: "para",
                coin: "para:NET",
                bid_e8: 355_70000000,
                ask_e8: 356_80000000,
                sz_e8: 25_00000000,
                oracle_e8: 356_22000000,
                funding_hourly_e8: 3_250,
                growth_mode: true,
                only_isolated: true,
            }),
            &mut disabled_out,
        );
        assert!(
            disabled_out.is_empty(),
            "C-A: maker-taker MUST be disabled by default (allow_maker_taker = false)"
        );
        assert_eq!(disabled_strat.stats().maker_taker_entries, 0);
    }

    let mut strat = Hip3CrossDexStrategy::new(growth_mode_test_config()).unwrap();
    let mut out = Vec::new();

    // 1. Wide spread on para:NET (30 bps) vs tight xyz:NET -> triggers MakerTakerShortMaker
    strat.on_event(
        &mk_snapshot(TestSnap {
            mono_ns: 1_000_000_000,
            dex: "xyz",
            coin: "xyz:NET",
            bid_e8: 356_15000000,
            ask_e8: 356_19000000,
            sz_e8: 40_00000000,
            oracle_e8: 356_17000000,
            funding_hourly_e8: 625,
            growth_mode: true,
            only_isolated: true,
        }),
        &mut out,
    );
    strat.on_event(
        &mk_snapshot(TestSnap {
            mono_ns: 1_050_000_000,
            dex: "para",
            coin: "para:NET",
            bid_e8: 355_70000000,
            ask_e8: 356_80000000,
            sz_e8: 25_00000000,
            oracle_e8: 356_22000000,
            funding_hourly_e8: 3_250,
            growth_mode: true,
            only_isolated: true,
        }),
        &mut out,
    );

    // C7 invariant: ONLY the ALO post-only maker order is emitted — ZERO IOC taker hedge!
    assert_eq!(out.len(), 1, "maker-taker must submit ONLY the ALO maker order first");
    let maker_intent = out[0].clone();
    assert!(matches!(
        &maker_intent,
        DefiIntent::HyperliquidAction(a)
            if a.intent_id > 0
                && matches!(
                    &a.action,
                    HyperliquidActionKind::PlaceOrder {
                        coin,
                        is_buy: false,
                        post_only: true,
                        reduce_only: false,
                        ..
                    } if coin == "para:NET"
                )
    ));
    assert_eq!(strat.stats().maker_hedges_emitted, 0);
    assert_eq!(strat.hedged_pair_count(), 0);
    out.clear();

    // 2. Reject the maker order -> must clean up with ZERO taker hedge and release all margin!
    strat.on_tx_outcome(&mk_outcome(
        &maker_intent,
        TxStatus::Rejected {
            reason: "post-only would cross".into(),
        },
    ));
    assert_eq!(strat.open_pair_count(), 0);
    assert_eq!(strat.allocated_margin_usd_e8(), UsdE8::ZERO);
    assert_eq!(strat.stats().maker_entries_aborted, 1);

    // Next tick (within cooldown on NET, so no re-entry) must emit ZERO hedge!
    strat.on_event(
        &mk_snapshot(TestSnap {
            mono_ns: 2_000_000_000,
            dex: "xyz",
            coin: "xyz:NET",
            bid_e8: 356_15000000,
            ask_e8: 356_19000000,
            sz_e8: 40_00000000,
            oracle_e8: 356_17000000,
            funding_hourly_e8: 625,
            growth_mode: true,
            only_isolated: true,
        }),
        &mut out,
    );
    assert!(out.is_empty(), "rejected maker must NEVER trigger a taker hedge");
    assert_eq!(strat.stats().maker_hedges_emitted, 0);

    // 3. Re-enter after cooldown (>30s), CONFIRM maker -> next tick MUST emit offsetting IOC hedge!
    strat.on_event(
        &mk_snapshot(TestSnap {
            mono_ns: 35_000_000_000,
            dex: "xyz",
            coin: "xyz:NET",
            bid_e8: 356_15000000,
            ask_e8: 356_19000000,
            sz_e8: 40_00000000,
            oracle_e8: 356_17000000,
            funding_hourly_e8: 625,
            growth_mode: true,
            only_isolated: true,
        }),
        &mut out,
    );
    strat.on_event(
        &mk_snapshot(TestSnap {
            mono_ns: 35_050_000_000,
            dex: "para",
            coin: "para:NET",
            bid_e8: 355_70000000,
            ask_e8: 356_80000000,
            sz_e8: 25_00000000,
            oracle_e8: 356_22000000,
            funding_hourly_e8: 3_250,
            growth_mode: true,
            only_isolated: true,
        }),
        &mut out,
    );
    assert_eq!(out.len(), 1);
    let confirmed_maker = out.pop().unwrap();
    strat.on_tx_outcome(&mk_outcome(&confirmed_maker, TxStatus::Confirmed));

    // Next event flushes offsetting IOC buy hedge on xyz:NET!
    strat.on_event(
        &mk_snapshot(TestSnap {
            mono_ns: 35_100_000_000,
            dex: "xyz",
            coin: "xyz:NET",
            bid_e8: 356_16000000,
            ask_e8: 356_20000000,
            sz_e8: 40_00000000,
            oracle_e8: 356_18000000,
            funding_hourly_e8: 625,
            growth_mode: true,
            only_isolated: true,
        }),
        &mut out,
    );
    assert_eq!(out.len(), 1);
    let hedge = out.pop().unwrap();
    assert!(matches!(
        &hedge,
        DefiIntent::HyperliquidAction(a)
            if a.is_risk_reducing
                && matches!(
                    &a.action,
                    HyperliquidActionKind::PlaceOrder {
                        coin,
                        is_buy: true,
                        post_only: false,
                        reduce_only: false,
                        price_e8: 356_20000000,
                        ..
                    } if coin == "xyz:NET"
                )
    ));
    assert_eq!(strat.stats().maker_hedges_emitted, 1);

    strat.on_tx_outcome(&mk_outcome(&hedge, TxStatus::Confirmed));
    assert_eq!(strat.hedged_pair_count(), 1);
    assert_eq!(strat.pending_intent_count(), 0);
}

#[test]
fn taker_taker_leg_mismatch_flattens_exposed_leg_and_retries_until_confirmed_flat() {
    let mut strat = Hip3CrossDexStrategy::new(growth_mode_test_config()).unwrap();
    let mut out = Vec::new();

    strat.on_event(
        &mk_snapshot(TestSnap {
            mono_ns: 1_000_000_000,
            dex: "xyz",
            coin: "xyz:NVDA",
            bid_e8: 128_67000000,
            ask_e8: 128_68000000,
            sz_e8: 300_00000000,
            oracle_e8: 128_65000000,
            funding_hourly_e8: 1_950,
            growth_mode: true,
            only_isolated: false,
        }),
        &mut out,
    );
    strat.on_event(
        &mk_snapshot(TestSnap {
            mono_ns: 1_050_000_000,
            dex: "io",
            coin: "io:NVDA",
            bid_e8: 128_77000000,
            ask_e8: 128_79000000,
            sz_e8: 300_00000000,
            oracle_e8: 128_67000000,
            funding_hourly_e8: 6_531,
            growth_mode: true,
            only_isolated: false,
        }),
        &mut out,
    );
    assert_eq!(out.len(), 2);
    let long_intent = out[0].clone();
    let short_intent = out[1].clone();
    out.clear();

    // Long leg confirms, short leg is Rejected -> MUST enter LegMismatch!
    strat.on_tx_outcome(&mk_outcome(&long_intent, TxStatus::Confirmed));
    strat.on_tx_outcome(&mk_outcome(
        &short_intent,
        TxStatus::Rejected {
            reason: "IOC unfilled".into(),
        },
    ));
    assert!(strat.is_pair_in_leg_mismatch("NVDA:io|xyz"));
    assert_eq!(strat.stats().leg_mismatches_detected, 1);

    // Next tick emits an `is_risk_reducing = true` SELL reduce_only IOC flatten for xyz:NVDA!
    strat.on_event(
        &mk_snapshot(TestSnap {
            mono_ns: 1_100_000_000,
            dex: "xyz",
            coin: "xyz:NVDA",
            bid_e8: 128_66000000,
            ask_e8: 128_68000000,
            sz_e8: 300_00000000,
            oracle_e8: 128_65000000,
            funding_hourly_e8: 1_950,
            growth_mode: true,
            only_isolated: false,
        }),
        &mut out,
    );
    assert_eq!(out.len(), 1);
    let flatten_1 = out.pop().unwrap();
    let px_1 = match &flatten_1 {
        DefiIntent::HyperliquidAction(a) => {
            assert!(a.is_risk_reducing);
            match &a.action {
                HyperliquidActionKind::PlaceOrder {
                    coin,
                    is_buy: false,
                    post_only: false,
                    reduce_only: true,
                    price_e8,
                    ..
                } if coin == "xyz:NVDA" => *price_e8,
                other => panic!("unexpected mismatch flatten action: {other:?}"),
            }
        }
        other => panic!("unexpected intent: {other:?}"),
    };

    // First flatten attempt reverts -> MUST stay in LegMismatch and retry on next tick with wider slip!
    strat.on_tx_outcome(&mk_outcome(&flatten_1, TxStatus::Reverted));
    assert!(strat.is_pair_in_leg_mismatch("NVDA:io|xyz"));
    assert_eq!(strat.open_pair_count(), 1);
    assert_eq!(strat.stats().close_retries, 1);

    strat.on_event(
        &mk_snapshot(TestSnap {
            mono_ns: 1_200_000_000,
            dex: "xyz",
            coin: "xyz:NVDA",
            bid_e8: 128_66000000,
            ask_e8: 128_68000000,
            sz_e8: 300_00000000,
            oracle_e8: 128_65000000,
            funding_hourly_e8: 1_950,
            growth_mode: true,
            only_isolated: false,
        }),
        &mut out,
    );
    assert_eq!(out.len(), 1);
    let flatten_2 = out.pop().unwrap();
    let px_2 = match &flatten_2 {
        DefiIntent::HyperliquidAction(a) => {
            assert!(a.is_risk_reducing);
            match &a.action {
                HyperliquidActionKind::PlaceOrder {
                    is_buy: false,
                    reduce_only: true,
                    price_e8,
                    ..
                } => *price_e8,
                other => panic!("unexpected retry flatten action: {other:?}"),
            }
        }
        other => panic!("unexpected intent: {other:?}"),
    };
    assert!(
        px_2 < px_1,
        "retry sell flatten must widen limit price downward for fillability ({px_2} < {px_1})"
    );

    // Retry confirms -> position cleanly removed and margin released!
    strat.on_tx_outcome(&mk_outcome(&flatten_2, TxStatus::Confirmed));
    assert_eq!(strat.open_pair_count(), 0);
    assert_eq!(strat.allocated_margin_usd_e8(), UsdE8::ZERO);
    assert_eq!(strat.pending_intent_count(), 0);
}

fn nvda_tick(mono_ns: u64, dex: &str, bid_e8: i64, ask_e8: i64, oracle_e8: i64, funding: i64) -> DefiEvent {
    mk_snapshot(TestSnap {
        mono_ns,
        dex,
        coin: if dex == "xyz" { "xyz:NVDA" } else { "io:NVDA" },
        bid_e8,
        ask_e8,
        sz_e8: 300_00000000,
        oracle_e8,
        funding_hourly_e8: funding,
        growth_mode: true,
        only_isolated: false,
    })
}

#[test]
fn a_flatten_that_keeps_failing_stops_after_max_retries_and_requests_a_runner_halt() {
    let cfg = Hip3CrossDexConfig {
        max_flatten_retries: 2,
        ..growth_mode_test_config()
    };
    let mut strat = Hip3CrossDexStrategy::new(cfg).unwrap();
    let mut out = Vec::new();
    strat.on_event(&nvda_tick(1_000_000_000, "xyz", 128_67000000, 128_68000000, 128_65000000, 1_950), &mut out);
    strat.on_event(&nvda_tick(1_050_000_000, "io", 128_77000000, 128_79000000, 128_67000000, 6_531), &mut out);
    assert_eq!(out.len(), 2);
    let (long_leg, short_leg) = (out[0].clone(), out[1].clone());
    out.clear();

    // One-sided fill: the long is exposed and must be flattened.
    strat.on_tx_outcome(&mk_outcome(&long_leg, TxStatus::Confirmed));
    strat.on_tx_outcome(&mk_outcome(&short_leg, TxStatus::Rejected { reason: "IOC unfilled".into() }));
    assert!(strat.requested_halt().is_none());

    let mut mono_ns = 1_100_000_000;
    for _ in 0..2 {
        strat.on_event(&nvda_tick(mono_ns, "xyz", 128_66000000, 128_68000000, 128_65000000, 1_950), &mut out);
        assert_eq!(out.len(), 1, "a flatten is retried while under max_flatten_retries");
        let flatten = out.pop().unwrap();
        strat.on_tx_outcome(&mk_outcome(&flatten, TxStatus::Rejected { reason: "IOC unfilled".into() }));
        mono_ns += 100_000_000;
    }

    let reason = strat.requested_halt().expect("exhausted flatten must request a HALT");
    assert!(reason.contains("NVDA:io|xyz"), "{reason}");
    assert_eq!(strat.stats().flatten_retries_exhausted, 1);

    // No further flatten orders are emitted: the runner's venue flatten takes over.
    strat.on_event(&nvda_tick(mono_ns, "xyz", 128_66000000, 128_68000000, 128_65000000, 1_950), &mut out);
    assert!(out.is_empty(), "no unbounded retries after exhaustion, got {out:?}");
    assert!(strat.is_pair_in_leg_mismatch("NVDA:io|xyz"));
}

/// Size and side of a Hyperliquid order intent.
fn order_size(intent: &DefiIntent) -> (bool, i64, bool) {
    match intent {
        DefiIntent::HyperliquidAction(a) => match &a.action {
            HyperliquidActionKind::PlaceOrder {
                is_buy,
                size_e8,
                reduce_only,
                ..
            } => (*is_buy, *size_e8, *reduce_only),
            other => panic!("expected an order, got {other:?}"),
        },
        other => panic!("expected a Hyperliquid intent, got {other:?}"),
    }
}

/// A non-confirmed IOC outcome that still executed `filled_size_e8`.
fn partial_outcome(intent: &DefiIntent, filled_size_e8: i64) -> TxOutcome {
    TxOutcome {
        filled_size_e8: Some(filled_size_e8),
        ..mk_outcome(
            intent,
            TxStatus::Rejected {
                reason: "partial_fill".into(),
            },
        )
    }
}

/// Opens an NVDA xyz/io taker-taker pair and returns its `(long, short)` entry legs.
fn open_nvda_pair(strat: &mut Hip3CrossDexStrategy) -> (DefiIntent, DefiIntent) {
    let mut out = Vec::new();
    strat.on_event(&nvda_tick(1_000_000_000, "xyz", 128_67000000, 128_68000000, 128_65000000, 1_950), &mut out);
    strat.on_event(&nvda_tick(1_050_000_000, "io", 128_77000000, 128_79000000, 128_67000000, 6_531), &mut out);
    assert_eq!(out.len(), 2);
    (out[0].clone(), out[1].clone())
}

#[test]
fn a_partially_filled_first_leg_is_never_dropped_and_flattens_exactly_its_filled_size() {
    let mut strat = Hip3CrossDexStrategy::new(growth_mode_test_config()).unwrap();
    let (long_leg, short_leg) = open_nvda_pair(&mut strat);
    let (_, full_size, _) = order_size(&long_leg);
    let filled = full_size / 3;
    assert!(filled > 0 && filled < full_size);

    // The runner did not send leg 2 after leg 1's partial fill: it arrives as a rejection
    // first, then leg 1's own partial-fill outcome.
    strat.on_tx_outcome(&TxOutcome::rejected(&short_leg, "group aborted: leg 1 partial"));
    strat.on_tx_outcome(&partial_outcome(&long_leg, filled));

    assert_eq!(strat.open_pair_count(), 1, "the filled 1/3 of the long is live exposure");
    assert!(strat.is_pair_in_leg_mismatch("NVDA:io|xyz"));
    assert_eq!(strat.stats().partial_entry_fills, 1);

    let mut out = Vec::new();
    strat.on_event(&nvda_tick(1_100_000_000, "xyz", 128_66000000, 128_68000000, 128_65000000, 1_950), &mut out);
    assert_eq!(out.len(), 1);
    assert_eq!(
        order_size(&out[0]),
        (false, filled, true),
        "a reduce-only sell of exactly the filled size"
    );
}

/// A reduce-only flatten that fills only part of the exposed leg made progress: the next
/// flatten sells only what is left, and partial fills never count toward the HALT budget.
#[test]
fn a_partially_filled_mismatch_flatten_retries_only_the_rest_and_never_requests_a_halt() {
    let cfg = Hip3CrossDexConfig {
        // One counted failure would already request a HALT.
        max_flatten_retries: 1,
        ..growth_mode_test_config()
    };
    let mut strat = Hip3CrossDexStrategy::new(cfg).unwrap();
    let (long_leg, short_leg) = open_nvda_pair(&mut strat);
    let (_, full_size, _) = order_size(&long_leg);
    strat.on_tx_outcome(&mk_outcome(&long_leg, TxStatus::Confirmed));
    strat.on_tx_outcome(&mk_outcome(&short_leg, TxStatus::Rejected { reason: "IOC unfilled".into() }));
    assert!(strat.is_pair_in_leg_mismatch("NVDA:io|xyz"));

    let mut out = Vec::new();
    let mut remaining = full_size;
    let mut mono_ns = 1_100_000_000;
    for fraction in [3, 2] {
        strat.on_event(&nvda_tick(mono_ns, "xyz", 128_66000000, 128_68000000, 128_65000000, 1_950), &mut out);
        assert_eq!(out.len(), 1);
        let flatten = out.pop().unwrap();
        assert_eq!(order_size(&flatten), (false, remaining, true), "a reduce-only sell of what is still open");
        let filled = remaining / fraction;
        strat.on_tx_outcome(&partial_outcome(&flatten, filled));
        remaining -= filled;
        assert!(strat.is_pair_in_leg_mismatch("NVDA:io|xyz"));
        assert!(strat.requested_halt().is_none(), "a partial fill is progress, not a failed flatten");
        mono_ns += 100_000_000;
    }
    assert_eq!(strat.stats().partial_close_fills, 2);

    strat.on_event(&nvda_tick(mono_ns, "xyz", 128_66000000, 128_68000000, 128_65000000, 1_950), &mut out);
    assert_eq!(out.len(), 1);
    let last = out.pop().unwrap();
    assert_eq!(order_size(&last), (false, remaining, true));
    strat.on_tx_outcome(&mk_outcome(&last, TxStatus::Confirmed));

    assert_eq!(strat.open_pair_count(), 0);
    assert_eq!(strat.allocated_margin_usd_e8(), UsdE8::ZERO);
    assert_eq!(strat.pending_intent_count(), 0);
    assert!(strat.requested_halt().is_none());
    assert_eq!(strat.stats().flatten_retries_exhausted, 0);
}

/// A reduce-only close leg that fills only part of its size made progress: only that leg is
/// re-sent, for what is left, and a fill that covers the rest closes the pair.
#[test]
fn a_partially_filled_close_leg_closes_the_rest_and_never_requests_a_halt() {
    let cfg = Hip3CrossDexConfig {
        // One counted failure would already request a HALT.
        max_flatten_retries: 1,
        ..growth_mode_test_config()
    };
    let mut strat = Hip3CrossDexStrategy::new(cfg).unwrap();
    let (long_leg, short_leg) = open_nvda_pair(&mut strat);
    confirm_all(&mut strat, &[long_leg, short_leg.clone()]);
    assert_eq!(strat.hedged_pair_count(), 1);
    let (_, short_size, _) = order_size(&short_leg);

    let mut out = Vec::new();
    strat.on_event(
        &mk_meta_event(
            2_000_000_000,
            Hip3DexMetaUpdate {
                dex: "io".into(),
                coin: Some("io:NVDA".into()),
                deployer_fee_scale_bps: None,
                is_delisted: Some(true),
                near_earnings_halt: None,
                max_leverage: None,
                sz_decimals: None,
            },
        ),
        &mut out,
    );
    assert_eq!(out.len(), 2);
    let (close_long, close_short) = if order_size(&out[0]).0 {
        (out[1].clone(), out[0].clone())
    } else {
        (out[0].clone(), out[1].clone())
    };
    out.clear();
    assert_eq!(order_size(&close_short), (true, short_size, true));

    let first_fill = short_size / 3;
    strat.on_tx_outcome(&mk_outcome(&close_long, TxStatus::Confirmed));
    strat.on_tx_outcome(&partial_outcome(&close_short, first_fill));
    assert!(strat.is_pair_flattening("NVDA:io|xyz"));
    assert!(strat.requested_halt().is_none(), "a partial fill is progress, not a failed close");
    assert_eq!(strat.stats().partial_close_fills, 1);
    assert_eq!(strat.stats().close_retries, 0);

    strat.on_event(&nvda_tick(2_500_000_000, "io", 128_77000000, 128_80000000, 128_67000000, 6_531), &mut out);
    assert_eq!(out.len(), 1, "only the short is still open: {out:?}");
    let retry_short = out.pop().unwrap();
    let rest = short_size - first_fill;
    assert_eq!(order_size(&retry_short), (true, rest, true), "a reduce-only buy of what is still open");

    // The reply reports a fill of the whole remainder: the leg is closed.
    strat.on_tx_outcome(&partial_outcome(&retry_short, rest));
    assert_eq!(strat.open_pair_count(), 0);
    assert_eq!(strat.allocated_margin_usd_e8(), UsdE8::ZERO);
    assert_eq!(strat.pending_intent_count(), 0);
    assert!(strat.requested_halt().is_none());
    assert_eq!(strat.stats().flatten_retries_exhausted, 0);
}

#[test]
fn entry_legs_that_filled_unequal_sizes_close_both_legs_at_their_filled_sizes() {
    let mut strat = Hip3CrossDexStrategy::new(growth_mode_test_config()).unwrap();
    let (long_leg, short_leg) = open_nvda_pair(&mut strat);
    let (_, full_size, _) = order_size(&long_leg);
    let short_filled = full_size / 2;

    strat.on_tx_outcome(&mk_outcome(&long_leg, TxStatus::Confirmed));
    strat.on_tx_outcome(&partial_outcome(&short_leg, short_filled));
    assert_eq!(strat.hedged_pair_count(), 0, "a 1 : 0.5 pair is not a hedge");
    assert!(strat.is_pair_flattening("NVDA:io|xyz"));
    assert_eq!(strat.stats().unequal_entry_fill_flattens, 1);

    let mut out = Vec::new();
    strat.on_event(&nvda_tick(1_100_000_000, "xyz", 128_66000000, 128_68000000, 128_65000000, 1_950), &mut out);
    strat.on_event(&nvda_tick(1_110_000_000, "io", 128_76000000, 128_79000000, 128_67000000, 6_531), &mut out);
    let mut closes: Vec<(bool, i64, bool)> = out.iter().map(order_size).collect();
    closes.sort();
    assert_eq!(
        closes,
        vec![(false, full_size, true), (true, short_filled, true)],
        "sell the full long, buy back the half-filled short, both reduce-only"
    );
}

#[test]
fn flattening_retains_position_until_both_close_legs_confirm_and_retries_only_failed_leg() {
    let mut strat = Hip3CrossDexStrategy::new(growth_mode_test_config()).unwrap();
    let mut out = Vec::new();

    // Enter & confirm NVDA pair
    strat.on_event(
        &mk_snapshot(TestSnap {
            mono_ns: 1_000_000_000,
            dex: "xyz",
            coin: "xyz:NVDA",
            bid_e8: 128_67000000,
            ask_e8: 128_68000000,
            sz_e8: 300_00000000,
            oracle_e8: 128_65000000,
            funding_hourly_e8: 1_950,
            growth_mode: true,
            only_isolated: false,
        }),
        &mut out,
    );
    strat.on_event(
        &mk_snapshot(TestSnap {
            mono_ns: 1_050_000_000,
            dex: "io",
            coin: "io:NVDA",
            bid_e8: 128_77000000,
            ask_e8: 128_79000000,
            sz_e8: 300_00000000,
            oracle_e8: 128_67000000,
            funding_hourly_e8: 6_531,
            growth_mode: true,
            only_isolated: false,
        }),
        &mut out,
    );
    confirm_all(&mut strat, &out);
    assert_eq!(strat.hedged_pair_count(), 1);
    out.clear();

    // Trigger delist flatten -> emits 2 risk-reducing close orders, keeps pair in Flattening!
    strat.on_event(
        &mk_meta_event(
            2_000_000_000,
            Hip3DexMetaUpdate {
                dex: "io".into(),
                coin: Some("io:NVDA".into()),
                deployer_fee_scale_bps: None,
                is_delisted: Some(true),
                near_earnings_halt: None,
                max_leverage: None,
                sz_decimals: None,
            },
        ),
        &mut out,
    );
    assert_eq!(out.len(), 2);
    assert!(strat.is_pair_flattening("NVDA:io|xyz"));
    assert_eq!(strat.open_pair_count(), 1);

    let close_long = out[0].clone();
    let close_short = out[1].clone();
    out.clear();

    // Long close confirms, short close is Rejected -> position MUST stay in Flattening!
    strat.on_tx_outcome(&mk_outcome(&close_long, TxStatus::Confirmed));
    strat.on_tx_outcome(&mk_outcome(
        &close_short,
        TxStatus::Rejected {
            reason: "IOC expired".into(),
        },
    ));
    assert_eq!(strat.open_pair_count(), 1);
    assert!(strat.is_pair_flattening("NVDA:io|xyz"));
    assert_eq!(strat.stats().close_retries, 1);

    // Next tick MUST retry ONLY the failed short close leg (BUY io:NVDA), NOT re-close long!
    strat.on_event(
        &mk_snapshot(TestSnap {
            mono_ns: 2_500_000_000,
            dex: "io",
            coin: "io:NVDA",
            bid_e8: 128_77000000,
            ask_e8: 128_80000000,
            sz_e8: 300_00000000,
            oracle_e8: 128_67000000,
            funding_hourly_e8: 6_531,
            growth_mode: true,
            only_isolated: false,
        }),
        &mut out,
    );
    assert_eq!(out.len(), 1, "must retry ONLY the failed close leg");
    let retry_short = out.pop().unwrap();
    assert!(matches!(
        &retry_short,
        DefiIntent::HyperliquidAction(a)
            if a.is_risk_reducing
                && matches!(
                    &a.action,
                    HyperliquidActionKind::PlaceOrder {
                        coin,
                        is_buy: true,
                        reduce_only: true,
                        ..
                    } if coin == "io:NVDA"
                )
    ));

    strat.on_tx_outcome(&mk_outcome(&retry_short, TxStatus::Confirmed));
    assert_eq!(strat.open_pair_count(), 0);
    assert_eq!(strat.allocated_margin_usd_e8(), UsdE8::ZERO);
}

#[test]
fn quote_staleness_blocks_entry_and_never_fabricates_entry_price_on_stale_close() {
    let cfg = Hip3CrossDexConfig {
        max_quote_age_ns: 5_000_000_000, // 5s strict quote freshness
        max_leg_skew_ns: 30_000_000_000, // intentionally larger than max_quote_age_ns
        ..growth_mode_test_config()
    };
    let mut strat = Hip3CrossDexStrategy::new(cfg).unwrap();
    let mut out = Vec::new();

    // 1. Leg A at t=1s, Leg B at t=10s -> Leg A is 9s old (> 5s max_quote_age_ns) => REJECT!
    strat.on_event(
        &mk_snapshot(TestSnap {
            mono_ns: 1_000_000_000,
            dex: "xyz",
            coin: "xyz:NVDA",
            bid_e8: 128_67000000,
            ask_e8: 128_68000000,
            sz_e8: 300_00000000,
            oracle_e8: 128_65000000,
            funding_hourly_e8: 1_950,
            growth_mode: true,
            only_isolated: false,
        }),
        &mut out,
    );
    strat.on_event(
        &mk_snapshot(TestSnap {
            mono_ns: 10_000_000_000,
            dex: "io",
            coin: "io:NVDA",
            bid_e8: 128_77000000,
            ask_e8: 128_79000000,
            sz_e8: 300_00000000,
            oracle_e8: 128_67000000,
            funding_hourly_e8: 6_531,
            growth_mode: true,
            only_isolated: false,
        }),
        &mut out,
    );
    assert!(out.is_empty(), "stale quote (> max_quote_age_ns) must block entry");
    assert_eq!(strat.stats().rejected_stale_leg, 1);

    // 2. Refresh Leg A at t=10.1s -> both fresh, enters & confirms cleanly!
    strat.on_event(
        &mk_snapshot(TestSnap {
            mono_ns: 10_100_000_000,
            dex: "xyz",
            coin: "xyz:NVDA",
            bid_e8: 128_67000000,
            ask_e8: 128_68000000,
            sz_e8: 300_00000000,
            oracle_e8: 128_65000000,
            funding_hourly_e8: 1_950,
            growth_mode: true,
            only_isolated: false,
        }),
        &mut out,
    );
    assert_eq!(out.len(), 2);
    confirm_all(&mut strat, &out);
    out.clear();

    // 3. Trigger delist at t=30s when BOTH quotes are 20s stale (> 5s):
    //    MUST NOT emit close orders using fabricated entry_px_e8!
    strat.on_event(
        &mk_meta_event(
            30_000_000_000,
            Hip3DexMetaUpdate {
                dex: "io".into(),
                coin: Some("io:NVDA".into()),
                deployer_fee_scale_bps: None,
                is_delisted: Some(true),
                near_earnings_halt: None,
                max_leverage: None,
                sz_decimals: None,
            },
        ),
        &mut out,
    );
    assert!(
        out.is_empty(),
        "must NOT fabricate entry price when close quotes are stale"
    );
    assert!(strat.is_pair_flattening("NVDA:io|xyz"));
    assert!(strat.stats().close_skipped_missing_or_stale_quote >= 2);

    // 4. Fresh quotes arrive at $120.00 (different from $128.68/$128.77 entry) -> closes at live book!
    strat.on_event(
        &mk_snapshot(TestSnap {
            mono_ns: 31_000_000_000,
            dex: "xyz",
            coin: "xyz:NVDA",
            bid_e8: 120_00000000,
            ask_e8: 120_05000000,
            sz_e8: 300_00000000,
            oracle_e8: 120_02000000,
            funding_hourly_e8: 1_950,
            growth_mode: true,
            only_isolated: false,
        }),
        &mut out,
    );
    assert_eq!(out.len(), 1);
    assert!(matches!(
        &out[0],
        DefiIntent::HyperliquidAction(a)
            if matches!(
                &a.action,
                HyperliquidActionKind::PlaceOrder {
                    coin,
                    is_buy: false,
                    reduce_only: true,
                    price_e8: 120_00000000,
                    ..
                } if coin == "xyz:NVDA"
            )
    ));
    confirm_all(&mut strat, &out);
    out.clear();

    strat.on_event(
        &mk_snapshot(TestSnap {
            mono_ns: 31_050_000_000,
            dex: "io",
            coin: "io:NVDA",
            bid_e8: 120_00000000,
            ask_e8: 120_10000000,
            sz_e8: 300_00000000,
            oracle_e8: 120_05000000,
            funding_hourly_e8: 6_531,
            growth_mode: true,
            only_isolated: false,
        }),
        &mut out,
    );
    assert_eq!(out.len(), 1);
    assert!(matches!(
        &out[0],
        DefiIntent::HyperliquidAction(a)
            if matches!(
                &a.action,
                HyperliquidActionKind::PlaceOrder {
                    coin,
                    is_buy: true,
                    reduce_only: true,
                    price_e8: 120_10000000,
                    ..
                } if coin == "io:NVDA"
            )
    ));
    confirm_all(&mut strat, &out);
    assert_eq!(strat.open_pair_count(), 0);
}

#[test]
fn round_trip_fee_hurdle_rejects_sub_round_trip_cross_and_requires_2bps_net_edge() {
    // 1. Shipped conservative Tier-0 base fees (450/150 ppm): round-trip taker = 18.00 bps + 2.20 bps = 20.20 bps!
    let mut conservative = Hip3CrossDexStrategy::new(load_shipped_hip3_config()).unwrap();
    let mut out = Vec::new();
    conservative.on_event(
        &mk_snapshot(TestSnap {
            mono_ns: 1_000_000_000,
            dex: "xyz",
            coin: "xyz:FEE",
            bid_e8: 99_99000000,
            ask_e8: 100_00000000,
            sz_e8: 500_00000000,
            oracle_e8: 100_05000000,
            funding_hourly_e8: 1_000,
            growth_mode: true,
            only_isolated: false,
        }),
        &mut out,
    );
    // 18.00 bps cross (100.00 -> 100.18): breaks even on 18.00 bps base fees, < 20.20 bps hurdle -> REJECT!
    conservative.on_event(
        &mk_snapshot(TestSnap {
            mono_ns: 1_050_000_000,
            dex: "io",
            coin: "io:FEE",
            bid_e8: 100_18000000,
            ask_e8: 100_19000000,
            sz_e8: 500_00000000,
            oracle_e8: 100_10000000,
            funding_hourly_e8: 2_000,
            growth_mode: true,
            only_isolated: false,
        }),
        &mut out,
    );
    assert!(
        out.is_empty(),
        "M9: 18.00 bps cross (< 20.20 bps base-fee round-trip hurdle) must be rejected"
    );
    assert_eq!(conservative.stats().rejected_insufficient_edge, 1);

    // 22.00 bps cross (100.00 -> 100.22): +4.00 bps net AFTER 18.00 bps round-trip base fees -> ALLOW!
    conservative.on_event(
        &mk_snapshot(TestSnap {
            mono_ns: 1_100_000_000,
            dex: "io",
            coin: "io:FEE",
            bid_e8: 100_22000000,
            ask_e8: 100_23000000,
            sz_e8: 500_00000000,
            oracle_e8: 100_10000000,
            funding_hourly_e8: 2_000,
            growth_mode: true,
            only_isolated: false,
        }),
        &mut out,
    );
    assert_eq!(out.len(), 2, "22.00 bps cross must clear conservative 20.20 bps hurdle");

    // 2. Growth-mode fee schedule (90/30 ppm): round-trip taker = 3.60 bps + 2.20 bps = 5.80 bps!
    let mut strat = Hip3CrossDexStrategy::new(growth_mode_test_config()).unwrap();
    out.clear();

    // 4.00 bps cross (100.00 ask -> 100.04 bid): clears 3.60 bps round-trip fees by ONLY 0.40 bps (< 2.20 bps) -> REJECT!
    strat.on_event(
        &mk_snapshot(TestSnap {
            mono_ns: 1_000_000_000,
            dex: "xyz",
            coin: "xyz:FEE",
            bid_e8: 99_99000000,
            ask_e8: 100_00000000,
            sz_e8: 500_00000000,
            oracle_e8: 100_00000000,
            funding_hourly_e8: 1_000,
            growth_mode: true,
            only_isolated: false,
        }),
        &mut out,
    );
    strat.on_event(
        &mk_snapshot(TestSnap {
            mono_ns: 1_050_000_000,
            dex: "io",
            coin: "io:FEE",
            bid_e8: 100_04000000,
            ask_e8: 100_05000000,
            sz_e8: 500_00000000,
            oracle_e8: 100_02000000,
            funding_hourly_e8: 2_000,
            growth_mode: true,
            only_isolated: false,
        }),
        &mut out,
    );
    assert!(
        out.is_empty(),
        "4.00 bps gross cross (< 5.80 bps round-trip hurdle) must be rejected"
    );
    assert_eq!(strat.stats().rejected_insufficient_edge, 1);

    // 6.00 bps cross (100.00 ask -> 100.06 bid): +2.40 bps net AFTER 3.60 bps round-trip fees -> ALLOW!
    strat.on_event(
        &mk_snapshot(TestSnap {
            mono_ns: 1_100_000_000,
            dex: "io",
            coin: "io:FEE",
            bid_e8: 100_06000000,
            ask_e8: 100_07000000,
            sz_e8: 500_00000000,
            oracle_e8: 100_03000000,
            funding_hourly_e8: 2_000,
            growth_mode: true,
            only_isolated: false,
        }),
        &mut out,
    );
    assert_eq!(out.len(), 2, "6.00 bps gross cross must clear round-trip hurdle");
}

#[test]
fn external_clearinghouse_margin_state_event_triggers_automated_topup() {
    let mut strat = Hip3CrossDexStrategy::new(Hip3CrossDexConfig::default()).unwrap();
    let initial_reserve = strat.idle_usdc_reserve_e8().0;
    let mut out = Vec::new();

    // External clearinghouse reports $1,000 notional with $200 equity (20% < 25% floor)
    // Target 40% = $400 => MUST emit exactly +$200 UpdateIsolatedMargin top-up.
    let upd = Hip3MarginStateUpdate {
        dex: "io".to_string(),
        coin: "io:NVDA".to_string(),
        is_long: false,
        equity_usd_e8: 20_000_000_000,   // $200
        notional_usd_e8: 100_000_000_000, // $1,000
    };
    let ev = DefiEvent {
        chain: ChainId::HyperEvm,
        block_number: 0,
        block_hash: B256::ZERO,
        block_timestamp_s: 1_796_814_805,
        base_fee_wei: Wei::ZERO,
        timings: EventTimings::from_wire(5_000_000_000, 1_796_814_805_000_000_000, 0),
        payload: DefiPayload::StateBatch {
            updates: vec![StateUpdate::CustomJson {
                kind: KIND_HIP3_MARGIN_STATE.to_string(),
                data_json: serde_json::to_string(&upd).unwrap(),
            }],
        },
    };
    strat.on_event(&ev, &mut out);
    assert_eq!(strat.stats().margin_updates_applied, 1);
    assert_eq!(strat.stats().margin_topups_emitted, 1);
    assert_eq!(out.len(), 1);
    assert!(matches!(
        &out[0],
        DefiIntent::HyperliquidAction(a)
            if matches!(
                &a.action,
                HyperliquidActionKind::UpdateIsolatedMargin { dex, coin, is_long, delta_usd_e8 }
                if dex == "io" && coin == "io:NVDA" && !*is_long
                    && *delta_usd_e8 == UsdE8::from_dollars(200)
            )
    ));
    assert_eq!(
        strat.idle_usdc_reserve_e8().0,
        initial_reserve - UsdE8::from_dollars(200).0
    );
}

#[tokio::test]
#[ignore = "queries live https://api.hyperliquid.xyz/info; run explicitly with --ignored"]
async fn live_hyperliquid_hip3_collector_fetches_real_xyz_io_para_snapshots() {
    let cfg = Hip3CollectorConfig {
        target_symbols: vec![
            "NVDA".into(),
            "NBIS".into(),
            "MU".into(),
            "NET".into(),
            "ANT".into(),
        ],
        ..Hip3CollectorConfig::default()
    };
    let events = fetch_live_hip3_events(&cfg)
        .await
        .expect("live Hyperliquid HIP-3 fetch must succeed");
    assert!(
        events.len() >= 8,
        "expected metadata batch + >=7 live overlapping HIP-3 books, got {}",
        events.len()
    );
    let mut strat = Hip3CrossDexStrategy::new(Hip3CrossDexConfig::default()).unwrap();
    let mut out = Vec::new();
    for ev in &events {
        strat.on_event(ev, &mut out);
    }
    eprintln!(
        "LIVE COLLECTOR SMOKE: events={} stats={:?} emitted={}",
        events.len(),
        strat.stats(),
        out.len()
    );
    assert!(strat.stats().snapshots_processed >= 7);
    assert!(strat.stats().meta_updates_applied >= 7);
}
