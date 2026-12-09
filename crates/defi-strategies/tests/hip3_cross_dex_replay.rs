use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

use alloy_primitives::{Address, B256, address};
use hdrhistogram::Histogram;
use mm_core::{EventTimings, MonotonicClock};
use mm_defi_core::{
    ChainId, DefiEvent, DefiExecutor, DefiIntent, DefiPayload, DefiRiskGuard, DefiRiskLimits,
    DefiStrategy, GuardedDefiExecutor, HyperliquidActionKind, StateUpdate, TxStatus, UsdE8, Wei,
};
use mm_defi_evm::LocalEvmSigner;
use mm_defi_evm::protocols::hyperliquid::{
    HlExchangeAction, hip3_asset_id, sign_l1_action,
};
use mm_defi_replay::{
    PaperShadowExecutor, ReplayStressConfig, read_fixture_events, run_replay_with_delays,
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

fn hip3_risk_limits() -> DefiRiskLimits {
    DefiRiskLimits {
        max_tx_notional_usd_e8: 150_000_000_000,        // $1,500 per leg
        max_strategy_inventory_usd_e8: 2_000_000_000_000, // $20,000 total
        max_daily_loss_e8: 4_000_000_000,               // $40 hard loss cap
        max_daily_gas_burn_usd_e8: 2_500_000_000,
        max_gas_usd_per_tx_e8: 200_000_000,
        min_net_profit_usd_e8: 10_000_000,              // $0.10 per leg
        min_net_profit_bps: 2,                          // 2 bps per leg (0.90 bps HL growth fee)
        max_txs_per_window: 24,
        rate_window_ns: 60_000_000_000,
        max_state_age_ns: 15_000_000_000,
        heartbeat_timeout_ns: 60_000_000_000,
        ..DefiRiskLimits::default()
    }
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
    assert!(!raw.contains("0xac0974"));

    let strat = build_strategy("hip3_cross_dex", Some(&cfg_path)).unwrap();
    assert_eq!(strat.id(), "hip3_cross_dex");
    assert_eq!(strat.required_chains(), &[ChainId::HyperEvm]);
}

#[test]
fn real_live_and_wave2_fixture_captures_basis_funding_and_blocks_all_adversarial_traps() {
    let events = read_fixture_events(&fixture_path()).expect("valid replay jsonl fixture");
    assert!(events.len() >= 30, "expected >=30 real+adversarial events");

    let mut strat = Hip3CrossDexStrategy::new(Hip3CrossDexConfig::default()).unwrap();
    let initial_reserve = strat.idle_usdc_reserve_e8();
    assert_eq!(initial_reserve, UsdE8::from_dollars(6_000)); // 30% of $20,000

    let mut all_intents = Vec::new();
    for ev in &events {
        strat.on_event(ev, &mut all_intents);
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

    // 2. Real live NET (xyz:NET <-> para:NET) triggers maker-taker ALO on thinner para:NET + IOC on xyz:NET
    assert!(
        strat.stats().maker_taker_entries >= 1,
        "expected >=1 maker-taker entry (para:NET ALO + xyz:NET IOC), got {:?}",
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
            HyperliquidActionKind::UpdateIsolatedMargin { coin, delta_usd_e8, .. }
                if coin == "io:NVDA" =>
            {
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
}

#[test]
fn oracle_parity_guard_enforces_exact_15_bps_ceiling_and_blocks_scale_mismatch() {
    let mut strat = Hip3CrossDexStrategy::new(Hip3CrossDexConfig::default()).unwrap();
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
    let mut strat = Hip3CrossDexStrategy::new(Hip3CrossDexConfig::default()).unwrap();

    let mut intents = Vec::new();
    for ev in &events {
        strat.on_event(ev, &mut intents);
    }

    // Also include startup isolated-leverage actions (<= 2x)
    let startup_lev = strat.startup_leverage_actions(&[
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
        let wire = HlExchangeAction::from_core_action(&hl_act.action, asset_id, false).unwrap();
        let s1 = sign_l1_action(&signer, &wire, None, base_nonce + idx as u64, None, true).unwrap();
        let s2 = sign_l1_action(&signer, &wire, None, base_nonce + idx as u64, None, true).unwrap();
        assert_eq!(s1, s2, "EIP-712 phantom-agent signature must be deterministic");
        assert_eq!(s1.recover_signer().unwrap(), TEST_ADDR_0);
        if let HlExchangeAction::Order { orders, .. } = &s1.request.action {
            for o in orders {
                assert!(!o.p.ends_with('.'));
                assert!(!o.s.ends_with('.'));
                if o.p.contains('.') {
                    assert!(!o.p.ends_with('0'), "price wire string has trailing zero: {}", o.p);
                }
                if o.s.contains('.') {
                    assert!(!o.s.ends_with('0'), "size wire string has trailing zero: {}", o.s);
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
    let limits = hip3_risk_limits();
    let stress = ReplayStressConfig {
        gas_multiplier_bps: 10_000,
        profit_decay_per_delay_bps: 0,
        fallback_step_ns: 1_000_000_000,
        risk_limits: limits.clone(),
    };

    // 1. Deterministic delay-sensitivity replay across delays &[0, 1, 2, 5]
    let mut strat = Hip3CrossDexStrategy::new(Hip3CrossDexConfig::default()).unwrap();
    let report = run_replay_with_delays(&mut strat, &events, &[0, 1, 2, 5], &stress).unwrap();
    assert_eq!(report.strategy_id, "hip3_cross_dex");
    assert_eq!(report.runs.len(), 4);

    for run in &report.runs {
        eprintln!(
            "HIP3 REPLAY delay=+{} | events={} emitted={} accepted={} rejected={} gross={} cost={} net={} | p50={}ns p95={}ns p99={}ns max={}ns | rejects={:?}",
            run.delay_steps,
            run.events_processed,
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
            run.reject_breakdown,
        );
        assert!(run.intents_emitted >= 9);
        assert_eq!(run.risk_rejected, 0, "unexpected risk rejection at delay +{}: {:?}", run.delay_steps, run.reject_breakdown);
        assert_eq!(run.risk_accepted, run.intents_emitted);
        if run.delay_steps == 0 {
            assert!(
                run.net_profit_usd_e8.0 > 0,
                "expected strictly positive net PnL at delay +0, got {}",
                run.net_profit_usd_e8
            );
        }
    }
    // Genuine tape-price delay sensitivity: delayed execution against future quotes decays edge.
    assert!(report.runs[1].net_profit_usd_e8 < report.runs[0].net_profit_usd_e8);

    // 2. End-to-end execution through GuardedDefiExecutor<PaperShadowExecutor>
    let clock = MonotonicClock::new();
    let guard = Arc::new(Mutex::new(DefiRiskGuard::new(limits)));
    let paper = PaperShadowExecutor::new(clock);
    let guarded = GuardedDefiExecutor::new(paper, Arc::clone(&guard), clock);

    let mut live_strat = Hip3CrossDexStrategy::new(Hip3CrossDexConfig::default()).unwrap();
    let mut emitted = Vec::new();
    let mut confirmed_count = 0usize;
    let mut total_shadow_pnl_e8 = 0i128;

    for ev in &events {
        emitted.clear();
        let now_ns = clock.now_mono_ns();
        guarded.record_venue_heartbeat(mm_defi_core::ExecutionVenue::HyperliquidL1, now_ns);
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
    assert!(confirmed_count >= 9);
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
        ..Hip3CrossDexConfig::default()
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
    assert_eq!(strat.open_pair_count(), 0);
    assert_eq!(out.len(), 2);
    for intent in &out {
        assert!(matches!(
            intent,
            DefiIntent::HyperliquidAction(a)
                if matches!(a.action, HyperliquidActionKind::PlaceOrder { reduce_only: true, .. })
        ));
    }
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
                HyperliquidActionKind::UpdateIsolatedMargin { dex, coin, delta_usd_e8 }
                if dex == "io" && coin == "io:NVDA" && *delta_usd_e8 == UsdE8::from_dollars(200)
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
