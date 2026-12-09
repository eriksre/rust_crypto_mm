use std::path::PathBuf;
use std::sync::Arc;

use alloy_primitives::{Address, B256, Bytes, U256, address, aliases::I24, b256};
use alloy_sol_types::SolCall;
use mm_core::{EventTimings, MonotonicClock};
use mm_defi_core::{
    ChainId, DefiEvent, DefiExecutor, DefiIntent, DefiPayload, DefiRiskGuard, DefiRiskLimits,
    DefiStrategy, ExecutionVenue, GuardedDefiExecutor, KNOWN_DEV_CHAIN_ADDRESSES, StateUpdate,
    TxOutcome, TxStatus, UsdE8, Wei, mul_div_ceil, mul_div_floor,
};
use mm_defi_evm::protocols::lending::{
    HYPEREVM_POOL_KHYPE_WHYPE, HYPEREVM_POOL_USDC_USDT0, HYPEREVM_POOL_WHYPE_USDC,
    HYPEREVM_SMALL_BLOCK_GAS_CAP, HYPEREVM_TOKEN_KHYPE, HYPEREVM_TOKEN_USDC, HYPEREVM_TOKEN_USDT0,
    HYPEREVM_TOKEN_WHYPE, IFlashLiquidator, IHyperLendOracle, IHyperLendPool, IMorphoBlue,
    IMorphoOracle, LendingProtocol, MORPHO_FLASH_BUFFER_BPS, MORPHO_FLASH_MIN_BUFFER_WEI,
    MORPHO_MIN_SEIZED_MIN_TOLERANCE_WEI, MORPHO_MIN_SEIZED_TOLERANCE_BPS,
    morpho_borrow_shares_to_assets_down, morpho_borrow_shares_to_assets_up,
    morpho_flash_borrow_with_buffer, morpho_lif_wad, morpho_min_seized_collateral_down,
    morpho_oracle_price_scale, wad_u256,
};
use mm_defi_evm::{IAlgebraPool, IMulticall3, IUniswapV3Pool};
use mm_defi_replay::{
    PaperShadowExecutor, ReplayStressConfig, read_fixture_events, run_replay_with_delays,
};
use mm_defi_rpc::{HedgedRpcClient, HedgedRpcConfig, HttpProviderConfig};
use mm_defi_strategies::isolated_liquidator::{
    BORROWER_SNAPSHOT_KIND, BorrowerPositionSnapshot, IsolatedLiquidatorConfig,
    IsolatedLiquidatorStrategy, LiveSnapshotError, WatchedBorrowerConfig,
    fetch_live_snapshot_events,
};
use mm_defi_strategies::{build_strategy, list_strategies};
use parking_lot::Mutex;
use wiremock::matchers::{body_string_contains, method};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("crates dir")
        .parent()
        .expect("workspace root")
        .to_path_buf()
}

fn fixture_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join("isolated_liquidator_replay.jsonl")
}

fn example_config_path() -> PathBuf {
    repo_root()
        .join("config")
        .join("defi_isolated_liquidator.example.yaml")
}

fn example_risk_config_path() -> PathBuf {
    repo_root()
        .join("config")
        .join("defi_risk_isolated_liquidator.example.yaml")
}

fn parse_example_config_raw() -> IsolatedLiquidatorConfig {
    let raw = std::fs::read_to_string(example_config_path())
        .expect("example YAML config must exist");
    serde_yaml::from_str(&raw).expect("example YAML config must parse")
}

/// Loads the shipped example YAML and enables `allow_placeholder_executor = true` strictly for
/// offline replay/unit tests (the shipped YAML keeps `allow_placeholder_executor: false`).
fn load_example_config_for_replay() -> IsolatedLiquidatorConfig {
    let mut cfg = parse_example_config_raw();
    cfg.allow_placeholder_executor = true;
    cfg.validate()
        .expect("example YAML config with replay placeholder override must validate");
    cfg
}

fn load_example_risk_limits() -> DefiRiskLimits {
    DefiRiskLimits::from_yaml_file(&example_risk_config_path())
        .expect("per-strategy risk YAML must load and validate")
}

#[test]
fn example_yaml_rejects_placeholder_executor_by_default_and_validates_morpho_market_ids() {
    let meta_list = list_strategies();
    assert!(
        meta_list.iter().any(|m| m.id == "isolated_liquidator"),
        "isolated_liquidator must be registered in StrategyId::ALL"
    );

    // Shipped example YAML defaults `allow_placeholder_executor: false` and `allow_unverified_euler: false`.
    let raw_cfg = parse_example_config_raw();
    assert!(!raw_cfg.allow_placeholder_executor);
    assert!(!raw_cfg.allow_unverified_euler);

    // Building directly from the shipped example YAML MUST fail loudly because executor_contract is 0x1111...
    let path = example_config_path();
    assert!(
        build_strategy("isolated_liquidator", Some(&path)).is_err(),
        "unmodified example YAML with 0x1111... placeholder executor must fail validation"
    );
    assert!(raw_cfg.validate_for_live().is_err());

    // Replacing placeholder executor/sender/pools with real non-placeholder addresses passes validate() & validate_for_live().
    let mut real_cfg = raw_cfg.clone();
    let deployed_exec = address!("0x8f2A3c4b5d6E7f8091a2B3c4D5e6F708192a3B4c");
    let real_sender = address!("0x4b7C9d1E2f3A4b5c6D7e8F901234567890aBcDeF");
    real_cfg.sender_wallet = Some(real_sender);
    for c in &mut real_cfg.chains {
        c.executor_contract = deployed_exec;
    }
    real_cfg
        .validate()
        .expect("real executor + verified Morpho market IDs must validate");

    // Registry build works with real config written to a temp YAML file.
    let tmp_yaml = std::env::temp_dir().join("isolated_liquidator_real_test.yaml");
    std::fs::write(&tmp_yaml, serde_yaml::to_string(&real_cfg).unwrap()).unwrap();
    let strat = build_strategy("isolated_liquidator", Some(&tmp_yaml))
        .expect("real config YAML must build via registry");
    let _ = std::fs::remove_file(&tmp_yaml);
    assert_eq!(strat.id(), "isolated_liquidator");
    assert_eq!(
        strat.required_chains(),
        &[ChainId::HyperEvm, ChainId::Monad]
    );
    assert!(!strat.state_read_specs(ChainId::HyperEvm).is_empty());
    assert!(!strat.state_read_specs(ChainId::Monad).is_empty());

    // Tampered Morpho IRM / market_id MUST fail config validation loudly (H1 + Monad IRM check).
    let mut bad_morpho = real_cfg.clone();
    bad_morpho.allowed_markets[0].morpho_irm =
        Some(address!("0x0000000000000000000000000000000000000001"));
    assert!(
        bad_morpho.validate().is_err(),
        "mismatched Morpho market_id / placeholder IRM must fail validation"
    );

    // Even with allow_placeholder_executor=true, a mismatched market_id MUST still fail!
    let mut bad_id = load_example_config_for_replay();
    bad_id.allowed_markets[0].market_id = B256::repeat_byte(0xAA);
    assert!(
        bad_id.validate().is_err(),
        "Morpho market_id mismatch must always fail validation"
    );

    // HyperEVM max_gas_limit > 1.8M MUST fail config validation loudly.
    let mut bad_gas = load_example_config_for_replay();
    bad_gas.chains[0].max_gas_limit = HYPEREVM_SMALL_BLOCK_GAS_CAP + 1;
    assert!(IsolatedLiquidatorStrategy::new(bad_gas).is_err());

    // Invalid swap hop fee_ppm >= 1_000_000 MUST fail config validation loudly (no U24 panic).
    let mut bad_fee = load_example_config_for_replay();
    bad_fee.unwind_routes[0].hops[0].fee_ppm = 1_000_000;
    assert!(IsolatedLiquidatorStrategy::new(bad_fee).is_err());
}

#[test]
fn replay_fixture_enforces_h1_morpho_shares_h2_euler_guard_and_rejects_every_trap() {
    let events = read_fixture_events(&fixture_path()).expect("replay JSONL fixture must load");
    assert_eq!(events.len(), 100);

    // 1. Default config (`allow_unverified_euler = false`): blocks Monad Euler v2 intents by default!
    let default_cfg = load_example_config_for_replay();
    assert!(!default_cfg.allow_unverified_euler);
    let mut default_strat = IsolatedLiquidatorStrategy::new(default_cfg.clone()).unwrap();
    let mut default_emitted: Vec<DefiIntent> = Vec::new();
    for ev in &events {
        default_strat.on_event(ev, &mut default_emitted);
    }
    assert_eq!(
        default_emitted.len(),
        3,
        "with allow_unverified_euler=false, only the 3 HyperEVM intents should emit (stats: {:?})",
        default_strat.stats()
    );
    assert_eq!(default_strat.stats().rejected_euler_unverified, 2);

    // 2. With `allow_unverified_euler = true`: captures all 4 winning opportunities (3 HyperEVM + 1 Euler v2)
    //    and rejects all 7 adversarial traps for their exact named reasons!
    let mut euler_enabled_cfg = default_cfg;
    euler_enabled_cfg.allow_unverified_euler = true;
    let expected_sender = euler_enabled_cfg.sender_wallet.unwrap();
    let mut strat = IsolatedLiquidatorStrategy::new(euler_enabled_cfg).unwrap();

    let mut emitted: Vec<DefiIntent> = Vec::new();
    for ev in &events {
        strat.on_event(ev, &mut emitted);
    }

    assert_eq!(
        emitted.len(),
        4,
        "expected exactly 4 profitable intents, got {} (stats: {:?})",
        emitted.len(),
        strat.stats()
    );

    let st = strat.stats();
    assert_eq!(st.intents_emitted, 4);
    assert_eq!(st.rejected_bad_debt_or_unprofitable, 1);
    assert_eq!(st.rejected_dust_below_floor, 1);
    assert_eq!(st.rejected_unlisted, 1);
    assert_eq!(st.rejected_gas_limit_cap, 1);
    assert_eq!(st.rejected_gas_share_exceeded, 1);
    assert_eq!(st.rejected_healthy, 1);
    assert_eq!(st.rejected_euler_disabled, 1);
    assert_eq!(st.rejected_euler_unverified, 0);
    assert_eq!(st.rejected_parse_error, 0);

    // Verify Intent 0 (H1): HyperEVM Morpho kHYPE/USDT0 liquidates by repaidShares + buffered flash borrow!
    let DefiIntent::EvmTx(morpho_tx) = &emitted[0] else {
        panic!("expected EvmTx");
    };
    assert_eq!(morpho_tx.intent_id, 1);
    assert_eq!(morpho_tx.from, Some(expected_sender));
    assert_eq!(morpho_tx.chain, ChainId::HyperEvm);
    assert!(morpho_tx.gas_limit <= HYPEREVM_SMALL_BLOCK_GAS_CAP);
    assert_eq!(morpho_tx.max_valid_block, morpho_tx.target_block + 1);
    assert!(morpho_tx.min_out_guard.is_some());
    assert!(morpho_tx.slippage_bps.is_some());
    assert!(!morpho_tx.is_inventory_expanding);

    let morpho_call =
        IFlashLiquidator::executeMorphoLiquidationCall::abi_decode(&morpho_tx.calldata)
            .expect("valid executeMorphoLiquidation ABI calldata");
    assert_eq!(morpho_call.params.swapPath.len(), 3);
    assert_eq!(morpho_call.params.swapPath[0].pool, HYPEREVM_POOL_KHYPE_WHYPE);
    assert_eq!(morpho_call.params.swapPath[1].pool, HYPEREVM_POOL_WHYPE_USDC);
    assert!(
        morpho_call.params.repaidShares > U256::ZERO,
        "H1: Morpho liquidation must pass non-zero repaidShares"
    );
    let expected_repay_up = U256::from(145_000_000_000u64);
    let expected_flash_buf = morpho_flash_borrow_with_buffer(
        expected_repay_up,
        MORPHO_FLASH_BUFFER_BPS,
        U256::from(MORPHO_FLASH_MIN_BUFFER_WEI),
    )
    .unwrap();
    assert_eq!(morpho_call.params.flashBorrowAssets, expected_flash_buf);
    assert!(
        morpho_call.params.flashBorrowAssets > expected_repay_up,
        "H1: flashBorrowAssets must strictly exceed toAssetsUp(repaidShares) by safety buffer"
    );
    assert!(morpho_tx.expected_gross_profit_usd_e8 > UsdE8::from_dollars(10_000));

    // Verify Intent 1: HyperEVM HyperLend UBTC/USDC
    let DefiIntent::EvmTx(hl_ubtc) = &emitted[1] else {
        panic!("expected EvmTx");
    };
    assert_eq!(hl_ubtc.intent_id, 2);
    assert_eq!(hl_ubtc.from, Some(expected_sender));
    assert_eq!(hl_ubtc.chain, ChainId::HyperEvm);
    assert!(hl_ubtc.estimated_flash_fee_usd_e8.0 > 0);
    let hl_call =
        IFlashLiquidator::executeHyperLendLiquidationCall::abi_decode(&hl_ubtc.calldata)
            .expect("valid executeHyperLendLiquidation ABI calldata");
    assert_eq!(hl_call.params.swapPath.len(), 1);

    // Verify Intent 2: HyperEVM HyperLend WHYPE/USDC
    let DefiIntent::EvmTx(hl_whype) = &emitted[2] else {
        panic!("expected EvmTx");
    };
    assert_eq!(hl_whype.intent_id, 3);
    assert_eq!(hl_whype.from, Some(expected_sender));

    // Verify Intent 3 (H2): Monad Euler v2 converts minYieldShares via convertToShares rounded DOWN!
    let DefiIntent::EvmTx(euler_tx) = &emitted[3] else {
        panic!("expected EvmTx");
    };
    assert_eq!(euler_tx.intent_id, 4);
    assert_eq!(euler_tx.from, Some(expected_sender));
    assert_eq!(euler_tx.chain, ChainId::Monad);
    assert_eq!(euler_tx.max_valid_block, euler_tx.target_block + 3);
    let euler_call =
        IFlashLiquidator::executeEulerLiquidationCall::abi_decode(&euler_tx.calldata)
            .expect("valid executeEulerLiquidation ABI calldata");
    assert_eq!(euler_call.params.swapPath.len(), 1);
    // Fixture specifies 0.92 shares/asset on ewstETH-2; minYieldShares must be ~92% of seized collateral assets (< 1.77e18).
    assert!(euler_call.params.minYieldShares > U256::ZERO);
    let max_expected_shares = mul_div_floor(
        U256::from(2_000_000_000_000_000_000u128),
        U256::from(920_000_000_000_000_000u128),
        wad_u256(),
    )
    .unwrap();
    assert!(
        euler_call.params.minYieldShares < max_expected_shares,
        "H2: minYieldShares ({}) must be converted to collateral-vault shares (< asset units)",
        euler_call.params.minYieldShares
    );

    // Universal invariants across ALL emitted intents: monotonic intent_id, explicit sender, gas <= 15% of net.
    for (idx, intent) in emitted.iter().enumerate() {
        let DefiIntent::EvmTx(tx) = intent else {
            panic!("expected EvmTx");
        };
        assert_eq!(tx.intent_id, (idx + 1) as u64);
        assert_eq!(tx.from, Some(expected_sender));
        let net = tx.expected_gross_profit_usd_e8.0
            - tx.estimated_flash_fee_usd_e8.0
            - tx.estimated_gas_cost_usd_e8.0;
        assert!(net > 0);
        assert!(tx.estimated_gas_cost_usd_e8.0 * 100 <= net * 15);
        assert!(tx.min_out_guard.is_some());
    }
}

#[tokio::test]
async fn shipped_strategy_and_risk_configs_replay_cleanly_together_with_delays_and_paper_shadow() {
    let mut cfg = load_example_config_for_replay();
    let limits = load_example_risk_limits();

    // Verify per-strategy risk config enforces AGENTS.md $35 daily loss cap & liquidator sizing.
    assert_eq!(limits.max_daily_loss_e8, 3_500_000_000); // $35.00
    assert_eq!(limits.max_tx_notional_usd_e8, 25_000_000_000_000); // $250,000.00
    assert_eq!(limits.max_gas_usd_per_tx_e8, 1_500_000_000); // $15.00
    assert!(limits.require_min_out_guard);

    let events = read_fixture_events(&fixture_path()).expect("fixture loads");

    let stress = ReplayStressConfig {
        gas_multiplier_bps: 10_000,
        profit_decay_per_delay_bps: 0,
        fallback_step_ns: 500_000_000,
        risk_limits: limits.clone(),
    };

    // 1. Default shipped strategy config (`allow_unverified_euler: false`) + shipped risk config replay cleanly!
    let mut default_strat = IsolatedLiquidatorStrategy::new(cfg.clone()).unwrap();
    let default_report = run_replay_with_delays(&mut default_strat, &events, &[0, 1], &stress)
        .expect("shipped strategy + risk configs must replay cleanly together");
    assert_eq!(default_report.runs[0].risk_accepted, 3);
    assert_eq!(default_report.runs[0].risk_rejected, 0);
    assert!(default_report.runs[0].net_profit_usd_e8 > UsdE8::from_dollars(15_000));

    // 2. Enable Euler for full multi-chain delay-sensitivity check (+0, +1, +2, +5) with shipped risk config!
    cfg.allow_unverified_euler = true;
    let mut strat = IsolatedLiquidatorStrategy::new(cfg.clone()).unwrap();
    let report = run_replay_with_delays(&mut strat, &events, &[0, 1, 2, 5], &stress)
        .expect("replay across delays 0/1/2/5 must succeed");
    assert_eq!(report.strategy_id, "isolated_liquidator");
    assert_eq!(report.runs.len(), 4);

    // +0 and +1: all 4 intents (3 HyperEVM + 1 Monad Euler v2) accepted!
    assert_eq!(report.runs[0].risk_accepted, 4);
    assert_eq!(report.runs[0].risk_rejected, 0);
    assert!(report.runs[0].net_profit_usd_e8 > UsdE8::from_dollars(15_000));

    assert_eq!(report.runs[1].risk_accepted, 4);
    assert_eq!(report.runs[1].risk_rejected, 0);
    assert!(report.runs[1].net_profit_usd_e8 <= report.runs[0].net_profit_usd_e8);

    // +2: HyperEVM 1-block atomic races expire (3 rejected), Monad Euler v2 survives (1 accepted)!
    assert_eq!(report.runs[2].risk_accepted, 1);
    assert_eq!(report.runs[2].risk_rejected, 3);
    assert_eq!(
        report.runs[2].reject_breakdown.get("gate2_block_expired").copied(),
        Some(3)
    );

    // +5: all 4 intents rejected
    assert_eq!(report.runs[3].risk_accepted, 0);
    assert_eq!(report.runs[3].risk_rejected, 4);

    // Drive every emitted intent through `GuardedDefiExecutor<PaperShadowExecutor>` using shipped risk YAML!
    let clock = MonotonicClock::new();
    let guard = Arc::new(Mutex::new(DefiRiskGuard::new(limits)));
    let paper = PaperShadowExecutor::new(clock);
    let guarded = GuardedDefiExecutor::new(paper, Arc::clone(&guard), clock);

    let mut strat_shadow = IsolatedLiquidatorStrategy::new(cfg).unwrap();
    let mut shadow_emitted = Vec::new();
    for ev in &events {
        shadow_emitted.clear();
        strat_shadow.on_event(ev, &mut shadow_emitted);

        let now_ns = clock.now_mono_ns();
        guard
            .lock()
            .record_head_observation(ev.chain, ev.timings.winner_conn_id, ev.block_number, now_ns);

        for intent in &shadow_emitted {
            let ack = guarded
                .submit(intent)
                .await
                .expect("GuardedDefiExecutor<PaperShadowExecutor> must accept valid liquidation");
            assert_eq!(ack.provider_name, "paper-shadow");

            let outcomes = guarded.poll_outcomes().await.unwrap();
            assert_eq!(outcomes.len(), 1);
            assert_eq!(outcomes[0].status, TxStatus::Confirmed);
            assert_eq!(outcomes[0].intent_id, intent.intent_id());
            assert!(outcomes[0].realized_pnl_usd_e8.0 > 0);
            strat_shadow.on_tx_outcome(&outcomes[0]);
        }
    }

    assert_eq!(guard.lock().pending_nonces(ChainId::HyperEvm), 0);
    assert_eq!(guard.lock().pending_nonces(ChainId::Monad), 0);
    assert_eq!(
        guard.lock().daily_realized_pnl_e8(),
        report.runs[0].net_profit_usd_e8
    );
}

#[test]
fn hot_path_decision_latency_p99_is_under_50_microseconds() {
    let mut cfg = load_example_config_for_replay();
    cfg.allow_unverified_euler = true;
    let base_events = read_fixture_events(&fixture_path()).expect("fixture loads");

    let mut stream = Vec::with_capacity(base_events.len() * 10);
    for round in 0u64..10 {
        for ev in &base_events {
            let mut cloned = ev.clone();
            cloned.block_number = cloned.block_number.saturating_add(round * 200);
            cloned.timings.wire_recv_mono_ns = cloned
                .timings
                .wire_recv_mono_ns
                .saturating_add(round * 50_000_000_000);
            stream.push(cloned);
        }
    }

    let mut strat = IsolatedLiquidatorStrategy::new(cfg).unwrap();
    let mut risk_limits = load_example_risk_limits();
    risk_limits.max_txs_per_window = 500;
    let stress = ReplayStressConfig {
        risk_limits,
        ..ReplayStressConfig::default()
    };
    let report = run_replay_with_delays(&mut strat, &stream, &[0], &stress).unwrap();
    let run = &report.runs[0];

    #[cfg(not(debug_assertions))]
    const P99_BUDGET_NS: u64 = 50_000;
    #[cfg(debug_assertions)]
    const P99_BUDGET_NS: u64 = 250_000;

    assert!(
        run.decision_latency_p50_ns < 5_000,
        "hot-path p50 decision latency {}ns exceeded 5,000ns budget",
        run.decision_latency_p50_ns
    );
    assert!(
        run.decision_latency_p99_ns < P99_BUDGET_NS,
        "hot-path p99 decision latency {}ns exceeded {}ns budget",
        run.decision_latency_p99_ns,
        P99_BUDGET_NS
    );
}

#[tokio::test]
async fn h3_live_poller_pins_block_fetches_real_base_fee_and_triggers_morpho_and_hyperlend_intents()
{
    let mut cfg = load_example_config_for_replay();
    cfg.chains.retain(|c| c.chain == ChainId::HyperEvm);
    // Keep Morpho kHYPE/USDT0 (index 0) and HyperLend WHYPE/USDC (index 3 -> market 0x...0902).
    let morpho_mkt = cfg.allowed_markets[0].clone();
    let hl_mkt = cfg.allowed_markets[3].clone();
    let morpho_market_id = morpho_mkt.market_id;
    let hl_market_id = hl_mkt.market_id;
    cfg.allowed_markets = vec![morpho_mkt, hl_mkt];
    // Keep 3-hop kHYPE->WHYPE->USDC->USDT0 route and 1-hop WHYPE->USDC route.
    let route_3hop = cfg.unwind_routes[0].clone();
    let route_1hop = cfg.unwind_routes[2].clone();
    cfg.unwind_routes = vec![route_3hop, route_1hop];

    let morpho_borrower = address!("0x7100000000000000000000000000000000000001");
    let hl_borrower = address!("0x7100000000000000000000000000000000000002");
    cfg.watched_borrowers = vec![
        WatchedBorrowerConfig {
            chain: ChainId::HyperEvm,
            protocol: LendingProtocol::MorphoBlue,
            market_id: morpho_market_id,
            borrower: morpho_borrower,
        },
        WatchedBorrowerConfig {
            chain: ChainId::HyperEvm,
            protocol: LendingProtocol::HyperLend,
            market_id: hl_market_id,
            borrower: hl_borrower,
        },
    ];

    let strat_preview = IsolatedLiquidatorStrategy::new(cfg.clone()).unwrap();
    let specs = strat_preview.state_read_specs(ChainId::HyperEvm);
    // Expected Multicall3 plan:
    // 0,1: Algebra kHYPE/WHYPE globalState + liquidity
    // 2,3: UniV3 WHYPE/USDC slot0 + liquidity
    // 4,5: Algebra USDC/USDT0 globalState + liquidity
    // 6..9: HyperLend oracle prices for kHYPE, USDT0, WHYPE, USDC
    // 10: Morpho market(kHYPE/USDT0)
    // 11: Morpho oracle price() for kHYPE/USDT0
    // 12: Morpho position(kHYPE/USDT0, morpho_borrower)
    // 13: HyperLend getUserAccountData(hl_borrower)
    assert_eq!(specs.len(), 14);

    let total_borrow_assets: u128 = 2_500_000_000_000;
    let total_borrow_shares: u128 = 2_412_345_678_900_000_000;
    let borrow_shares: u128 = 139_916_049_376_202_033; // toAssetsUp == 145_000_000_000 ($145k)
    let collateral_khype: u128 = 2_540_000_000_000_000_000_000; // 2,540 kHYPE
    let morpho_oracle_px = U256::from(64_512_581u128) * U256::from(10u64).pow(U256::from(18u64));

    let ret_tuple = vec![
        // 0: Algebra kHYPE/WHYPE globalState
        IMulticall3::Result {
            success: true,
            returnData: Bytes::from(IAlgebraPool::globalStateCall::abi_encode_returns(
                &IAlgebraPool::globalStateReturn {
                    price: alloy_primitives::aliases::U160::from(0xfc5bd1069fb4f9f70c75a54eu128),
                    tick: I24::try_from(-287i32).unwrap(),
                    fee: 100u16,
                    timepointIndex: 0u16,
                    communityFeeToken0: 0u8,
                    communityFeeToken1: 0u8,
                    unlocked: true,
                },
            )),
        },
        // 1: Algebra kHYPE/WHYPE liquidity
        IMulticall3::Result {
            success: true,
            returnData: Bytes::from(IAlgebraPool::liquidityCall::abi_encode_returns(
                &20_645_138_761_216_424_120_232_953u128,
            )),
        },
        // 2: UniV3 WHYPE/USDC slot0
        IMulticall3::Result {
            success: true,
            returnData: Bytes::from(IUniswapV3Pool::slot0Call::abi_encode_returns(
                &IUniswapV3Pool::slot0Return {
                    sqrtPriceX96: alloy_primitives::aliases::U160::from(
                        0x84af6b6322dbac83d480u128,
                    ),
                    tick: I24::try_from(-234963i32).unwrap(),
                    observationIndex: 0u16,
                    observationCardinality: 1u16,
                    observationCardinalityNext: 1u16,
                    feeProtocol: 0u8,
                    unlocked: true,
                },
            )),
        },
        // 3: UniV3 WHYPE/USDC liquidity
        IMulticall3::Result {
            success: true,
            returnData: Bytes::from(IUniswapV3Pool::liquidityCall::abi_encode_returns(
                &7_796_985_237_869_785_313u128,
            )),
        },
        // 4: Algebra USDC/USDT0 globalState
        IMulticall3::Result {
            success: true,
            returnData: Bytes::from(IAlgebraPool::globalStateCall::abi_encode_returns(
                &IAlgebraPool::globalStateReturn {
                    price: alloy_primitives::aliases::U160::from(
                        0x1000d9a0e08c2acd6ab3ecef5u128,
                    ),
                    tick: I24::try_from(4i32).unwrap(),
                    fee: 20u16,
                    timepointIndex: 0u16,
                    communityFeeToken0: 0u8,
                    communityFeeToken1: 0u8,
                    unlocked: true,
                },
            )),
        },
        // 5: Algebra USDC/USDT0 liquidity
        IMulticall3::Result {
            success: true,
            returnData: Bytes::from(IAlgebraPool::liquidityCall::abi_encode_returns(
                &890_467_918_172_050u128,
            )),
        },
        // 6: Oracle kHYPE ($64.51)
        IMulticall3::Result {
            success: true,
            returnData: Bytes::from(IHyperLendOracle::getAssetPriceCall::abi_encode_returns(
                &U256::from(6_451_258_128u64),
            )),
        },
        // 7: Oracle USDT0 ($0.9992)
        IMulticall3::Result {
            success: true,
            returnData: Bytes::from(IHyperLendOracle::getAssetPriceCall::abi_encode_returns(
                &U256::from(99_921_000u64),
            )),
        },
        // 8: Oracle WHYPE ($62.66)
        IMulticall3::Result {
            success: true,
            returnData: Bytes::from(IHyperLendOracle::getAssetPriceCall::abi_encode_returns(
                &U256::from(6_266_225_269u64),
            )),
        },
        // 9: Oracle USDC ($0.9998)
        IMulticall3::Result {
            success: true,
            returnData: Bytes::from(IHyperLendOracle::getAssetPriceCall::abi_encode_returns(
                &U256::from(99_981_966u64),
            )),
        },
        // 10: Morpho market(kHYPE/USDT0)
        IMulticall3::Result {
            success: true,
            returnData: Bytes::from(IMorphoBlue::marketCall::abi_encode_returns(
                &IMorphoBlue::marketReturn {
                    totalSupplyAssets: 5_000_000_000_000u128,
                    totalSupplyShares: 5_000_000_000_000_000_000u128,
                    totalBorrowAssets: total_borrow_assets,
                    totalBorrowShares: total_borrow_shares,
                    lastUpdate: 1_796_820_700u128,
                    fee: 0u128,
                },
            )),
        },
        // 11: Morpho oracle price()
        IMulticall3::Result {
            success: true,
            returnData: Bytes::from(IMorphoOracle::priceCall::abi_encode_returns(
                &morpho_oracle_px,
            )),
        },
        // 12: Morpho position(kHYPE/USDT0, morpho_borrower) -> unhealthy ($163.8k collat * 0.625 = $102.4k < $145k)
        IMulticall3::Result {
            success: true,
            returnData: Bytes::from(IMorphoBlue::positionCall::abi_encode_returns(
                &IMorphoBlue::positionReturn {
                    supplyShares: U256::ZERO,
                    borrowShares: borrow_shares,
                    collateral: collateral_khype,
                },
            )),
        },
        // 13: HyperLend getUserAccountData(hl_borrower) -> unhealthy HF = 0.96, $6,266 collat, $3,328 debt
        IMulticall3::Result {
            success: true,
            returnData: Bytes::from(IHyperLendPool::getUserAccountDataCall::abi_encode_returns(
                &IHyperLendPool::getUserAccountDataReturn {
                    totalCollateralBase: U256::from(626_622_526_900u64), // $6,266.22
                    totalDebtBase: U256::from(332_800_000_000u64),       // $3,328.00
                    availableBorrowsBase: U256::ZERO,
                    currentLiquidationThreshold: U256::from(8000u64),
                    ltv: U256::from(7500u64),
                    healthFactor: U256::from(960_000_000_000_000_000u128),
                },
            )),
        },
    ];
    let encoded_mc = IMulticall3::aggregate3Call::abi_encode_returns(&ret_tuple);

    let real_block_hash =
        b256!("11223344556677889900aabbccddeeff11223344556677889900aabbccddeeff");
    let real_parent_hash =
        b256!("ffeeddccbbaa00998877665544332211ffeeddccbbaa00998877665544332211");
    let real_base_fee_wei: u128 = 2_500_000_000; // 2.5 gwei (NOT hardcoded 1 gwei!)

    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(body_string_contains("eth_blockNumber"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": "0x32f6cc3" // 53,439,683
        })))
        .mount(&server)
        .await;

    // Must fetch eth_getBlockByNumber pinned to exact block "0x32f6cc3"!
    Mock::given(method("POST"))
        .and(body_string_contains("eth_getBlockByNumber"))
        .and(body_string_contains("\"0x32f6cc3\""))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": {
                "number": "0x32f6cc3",
                "hash": format!("{real_block_hash:#x}"),
                "parentHash": format!("{real_parent_hash:#x}"),
                "timestamp": "0x6b1a8000",
                "gasUsed": "0x100000",
                "gasLimit": "0x1e8480",
                "baseFeePerGas": format!("0x{real_base_fee_wei:x}")
            }
        })))
        .mount(&server)
        .await;

    // Must pin Multicall3 eth_call to exact block "0x32f6cc3" (NOT "latest")!
    Mock::given(method("POST"))
        .and(body_string_contains("eth_call"))
        .and(body_string_contains("\"0x32f6cc3\""))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "jsonrpc": "2.0",
            "id": 2,
            "result": format!("0x{}", hex_encode(&encoded_mc))
        })))
        .mount(&server)
        .await;

    let clock = MonotonicClock::new();
    let rpc_cfg = HedgedRpcConfig::new(
        ChainId::HyperEvm,
        vec![HttpProviderConfig {
            id: 0,
            name: "mock-hyperevm".into(),
            url: server.uri(),
        }],
    );
    let client = HedgedRpcClient::new(rpc_cfg, clock).unwrap();

    let events = fetch_live_snapshot_events(&client, &cfg, &clock)
        .await
        .expect("block-pinned fetch_live_snapshot_events must succeed");
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].block_number, 53_439_683);
    assert_eq!(events[0].block_hash, real_block_hash);
    assert_eq!(events[0].base_fee_wei, Wei(real_base_fee_wei));
    assert_eq!(events[1].base_fee_wei, Wei(real_base_fee_wei));

    // Feed live polled events directly into IsolatedLiquidatorStrategy -> MUST emit BOTH live intents!
    let mut strat = IsolatedLiquidatorStrategy::new(cfg.clone()).unwrap();
    let mut intents = Vec::new();
    for ev in &events {
        strat.on_event(ev, &mut intents);
    }
    assert_eq!(
        intents.len(),
        2,
        "H3: live RawCallResult decoding must trigger BOTH Morpho and HyperLend intents (stats: {:?})",
        strat.stats()
    );
    assert_eq!(strat.stats().rejected_parse_error, 0);

    let DefiIntent::EvmTx(live_morpho) = &intents[0] else {
        panic!("expected EvmTx");
    };
    let live_morpho_call =
        IFlashLiquidator::executeMorphoLiquidationCall::abi_decode(&live_morpho.calldata)
            .expect("valid Morpho calldata from live poll");
    assert_eq!(live_morpho_call.params.borrower, morpho_borrower);
    assert_eq!(live_morpho_call.params.repaidShares, U256::from(borrow_shares));
    let expected_repay_up = morpho_borrow_shares_to_assets_up(
        U256::from(borrow_shares),
        U256::from(total_borrow_assets),
        U256::from(total_borrow_shares),
    )
    .unwrap();
    assert!(live_morpho_call.params.flashBorrowAssets > expected_repay_up);

    let DefiIntent::EvmTx(live_hl) = &intents[1] else {
        panic!("expected EvmTx");
    };
    let live_hl_call =
        IFlashLiquidator::executeHyperLendLiquidationCall::abi_decode(&live_hl.calldata)
            .expect("valid HyperLend calldata from live poll");
    assert_eq!(live_hl_call.params.borrower, hl_borrower);

    // Fail-loudly test 1: corrupt ABI bytes in Multicall3 MUST return Err(LiveSnapshotError::Decode), never drop silently!
    let bad_server = MockServer::start().await;
    let mut corrupt_tuple = ret_tuple.clone();
    corrupt_tuple[11] = IMulticall3::Result {
        success: true,
        returnData: Bytes::from_static(&[0xde, 0xad]),
    };
    let encoded_bad_mc = IMulticall3::aggregate3Call::abi_encode_returns(&corrupt_tuple);
    Mock::given(method("POST"))
        .and(body_string_contains("eth_blockNumber"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "jsonrpc": "2.0", "id": 1, "result": "0x32f6cc3"
        })))
        .mount(&bad_server)
        .await;
    Mock::given(method("POST"))
        .and(body_string_contains("eth_getBlockByNumber"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "jsonrpc": "2.0", "id": 1,
            "result": {
                "number": "0x32f6cc3",
                "hash": format!("{real_block_hash:#x}"),
                "parentHash": format!("{real_parent_hash:#x}"),
                "timestamp": "0x6b1a8000",
                "gasUsed": "0x100000",
                "gasLimit": "0x1e8480",
                "baseFeePerGas": "0x9502f900"
            }
        })))
        .mount(&bad_server)
        .await;
    Mock::given(method("POST"))
        .and(body_string_contains("eth_call"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "jsonrpc": "2.0", "id": 2, "result": format!("0x{}", hex_encode(&encoded_bad_mc))
        })))
        .mount(&bad_server)
        .await;
    let bad_client = HedgedRpcClient::new(
        HedgedRpcConfig::new(
            ChainId::HyperEvm,
            vec![HttpProviderConfig {
                id: 0,
                name: "corrupt-rpc".into(),
                url: bad_server.uri(),
            }],
        ),
        clock,
    )
    .unwrap();
    let err = fetch_live_snapshot_events(&bad_client, &cfg, &clock)
        .await
        .expect_err("corrupt Multicall3 ABI payload must fail loudly");
    assert!(matches!(err, LiveSnapshotError::Decode { .. }));

    // Fail-loudly test 2: missing baseFeePerGas in eth_getBlockByNumber MUST fail loudly (no 1 gwei default)!
    let no_basefee_server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(body_string_contains("eth_blockNumber"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "jsonrpc": "2.0", "id": 1, "result": "0x32f6cc3"
        })))
        .mount(&no_basefee_server)
        .await;
    Mock::given(method("POST"))
        .and(body_string_contains("eth_getBlockByNumber"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "jsonrpc": "2.0", "id": 1,
            "result": {
                "number": "0x32f6cc3",
                "hash": format!("{real_block_hash:#x}"),
                "parentHash": format!("{real_parent_hash:#x}"),
                "timestamp": "0x6b1a8000",
                "gasUsed": "0x100000",
                "gasLimit": "0x1e8480"
            }
        })))
        .mount(&no_basefee_server)
        .await;
    Mock::given(method("POST"))
        .and(body_string_contains("eth_call"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "jsonrpc": "2.0", "id": 2, "result": format!("0x{}", hex_encode(&encoded_mc))
        })))
        .mount(&no_basefee_server)
        .await;
    let no_basefee_client = HedgedRpcClient::new(
        HedgedRpcConfig::new(
            ChainId::HyperEvm,
            vec![HttpProviderConfig {
                id: 0,
                name: "no-basefee-rpc".into(),
                url: no_basefee_server.uri(),
            }],
        ),
        clock,
    )
    .unwrap();
    let err2 = fetch_live_snapshot_events(&no_basefee_client, &cfg, &clock)
        .await
        .expect_err("missing baseFeePerGas must fail loudly");
    assert!(matches!(err2, LiveSnapshotError::BlockHeaderDecode { .. }));

    // Fail-loudly test 3: corrupt or reverted RawCallResult fed directly to on_event increments rejected_parse_error.
    let bad_raw_event = DefiEvent {
        chain: ChainId::HyperEvm,
        block_number: 53_439_684,
        block_hash: real_block_hash,
        block_timestamp_s: 1_796_820_701,
        base_fee_wei: Wei(real_base_fee_wei),
        timings: EventTimings::from_wire(1_000_000, 1_796_820_701_000_000_000, 0),
        payload: DefiPayload::StateBatch {
            updates: vec![
                StateUpdate::RawCallResult {
                    tag: 1,
                    target: HYPEREVM_POOL_KHYPE_WHYPE,
                    success: false,
                    return_data: Bytes::new(),
                },
                StateUpdate::RawCallResult {
                    tag: 9999,
                    target: HYPEREVM_POOL_USDC_USDT0,
                    success: true,
                    return_data: Bytes::new(),
                },
            ],
        },
    };
    let mut bad_out = Vec::new();
    strat.on_event(&bad_raw_event, &mut bad_out);
    assert!(bad_out.is_empty());
    assert_eq!(strat.stats().rejected_parse_error, 2);
}

#[test]
fn medium_low_fixes_gas_in_min_profit_bounded_in_flight_and_strict_intent_id_outcome_matching() {
    let mut cfg = load_example_config_for_replay();
    cfg.max_in_flight_entries = 2;
    let mut strat = IsolatedLiquidatorStrategy::new(cfg.clone()).unwrap();

    // Seed HyperEVM oracles and WHYPE/USDC pool state.
    let seed_event = DefiEvent {
        chain: ChainId::HyperEvm,
        block_number: 100,
        block_hash: B256::repeat_byte(0x01),
        block_timestamp_s: 1_796_820_700,
        base_fee_wei: Wei::from_gwei(2),
        timings: EventTimings::from_wire(1_000, 1_796_820_700_000_000_000, 0),
        payload: DefiPayload::StateBatch {
            updates: vec![
                StateUpdate::OraclePrice {
                    oracle: Address::repeat_byte(0xaa),
                    asset: HYPEREVM_TOKEN_WHYPE,
                    price_e8: 6_266_225_269, // $62.66
                    updated_at_s: 1_796_820_700,
                },
                StateUpdate::OraclePrice {
                    oracle: Address::repeat_byte(0xaa),
                    asset: HYPEREVM_TOKEN_USDC,
                    price_e8: 100_000_000, // $1.00
                    updated_at_s: 1_796_820_700,
                },
                StateUpdate::UniV3Slot0 {
                    pool: HYPEREVM_POOL_WHYPE_USDC,
                    sqrt_price_x96: U256::from(0x84af6b6322dbac83d480u128),
                    tick: -234963,
                    liquidity: 7_796_985_237_869_785_313,
                    fee_ppm: 500,
                },
            ],
        },
    };
    let mut out = Vec::new();
    strat.on_event(&seed_event, &mut out);
    assert!(out.is_empty());

    let mk_hl_event = |block: u64, borrower: Address, priority_gwei: u64| {
        let snap = BorrowerPositionSnapshot {
            protocol: LendingProtocol::HyperLend,
            market_id: b256!(
                "0000000000000000000000000000000000000000000000000000000000000902"
            ),
            listed: true,
            borrower,
            collateral_token: HYPEREVM_TOKEN_WHYPE,
            debt_token: HYPEREVM_TOKEN_USDC,
            collateral_raw: U256::from(100u64) * wad_u256(),
            debt_raw: U256::from(3_328_000_000u64), // $3,328 USDC -> 50% close = $1,664
            morpho_oracle_price_e36: None,
            morpho_borrow_shares: None,
            morpho_total_borrow_assets: None,
            morpho_total_borrow_shares: None,
            lltv_wad: None,
            health_factor_wad: Some(U256::from(960_000_000_000_000_000u128)),
            liq_bonus_bps: Some(11_000),
            max_discount_bps: None,
            euler_collateral_shares_per_unit: None,
            euler_check_max_repay_raw: None,
            euler_check_max_yield_raw: None,
            estimated_gas_override: None,
            priority_fee_override_wei: Some((priority_gwei as u128) * 1_000_000_000),
            flash_fee_bps_override: None,
        };
        DefiEvent {
            chain: ChainId::HyperEvm,
            block_number: block,
            block_hash: B256::repeat_byte(0x02),
            block_timestamp_s: 1_796_820_701,
            base_fee_wei: Wei::from_gwei(2),
            timings: EventTimings::from_wire(2_000, 1_796_820_701_000_000_000, 0),
            payload: DefiPayload::StateBatch {
                updates: vec![StateUpdate::CustomJson {
                    kind: BORROWER_SNAPSHOT_KIND.to_string(),
                    data_json: serde_json::to_string(&snap).unwrap(),
                }],
            },
        }
    };

    let b1 = address!("0x8100000000000000000000000000000000000001");
    let b2 = address!("0x8100000000000000000000000000000000000002");
    let b3 = address!("0x8100000000000000000000000000000000000003");

    // Emit borrower 1 (intent_id = 1) with 60 gwei priority (~$3.50 gas): verify on-chain minProfit includes gas!
    strat.on_event(&mk_hl_event(100, b1, 60), &mut out);
    assert_eq!(out.len(), 1);
    let DefiIntent::EvmTx(tx1) = &out[0] else {
        panic!("expected EvmTx");
    };
    assert_eq!(tx1.intent_id, 1);
    let hl1 = IFlashLiquidator::executeHyperLendLiquidationCall::abi_decode(&tx1.calldata).unwrap();
    let expected_min_profit_usdc = mul_div_ceil(
        U256::from((cfg.min_net_profit_usd_e8 + tx1.estimated_gas_cost_usd_e8.0) as u128),
        U256::from(1_000_000u64),
        U256::from(100_000_000u64),
    )
    .unwrap();
    assert_eq!(
        hl1.params.minProfitDebtToken, expected_min_profit_usdc,
        "on-chain minProfitDebtToken must cover min_net_profit_usd_e8 + estimated_gas_cost_usd_e8"
    );
    assert!(
        hl1.params.minProfitDebtToken > U256::from(5_000_000u64),
        "minProfitDebtToken must strictly exceed $5.00 once gas cost is included"
    );

    // Emit borrower 2 (intent_id = 2) -> fills max_in_flight_entries = 2.
    strat.on_event(&mk_hl_event(100, b2, 2), &mut out);
    assert_eq!(out.len(), 2);
    assert_eq!(out[1].intent_id(), 2);

    // Borrower 3 while in-flight map is FULL -> MUST reject loudly and NEVER emit untracked!
    strat.on_event(&mk_hl_event(100, b3, 2), &mut out);
    assert_eq!(out.len(), 2);
    assert_eq!(strat.stats().rejected_in_flight, 1);

    // Outcome from another strategy MUST NOT release our locks.
    strat.on_tx_outcome(&TxOutcome {
        intent_id: 1,
        strategy_id: "dln_evm_filler".into(),
        venue: ExecutionVenue::Evm(ChainId::HyperEvm),
        tx_hash: B256::repeat_byte(0xAA),
        status: TxStatus::Reverted,
        block_number: Some(100),
        gas_used: 100_000,
        realized_gas_cost_usd_e8: UsdE8::from_dollars(1),
        realized_pnl_usd_e8: UsdE8(-100_000_000),
        inventory_delta_usd_e8: UsdE8::ZERO,
        reason: Some("other strategy revert".into()),
    });
    strat.on_event(&mk_hl_event(100, b1, 2), &mut out);
    assert_eq!(out.len(), 2, "foreign strategy outcome must not unlock b1");

    // Reverted outcome for intent_id = 1 MUST clear ONLY b1 while keeping b2 locked!
    strat.on_tx_outcome(&TxOutcome {
        intent_id: 1,
        strategy_id: "isolated_liquidator".into(),
        venue: ExecutionVenue::Evm(ChainId::HyperEvm),
        tx_hash: B256::repeat_byte(0xBB),
        status: TxStatus::Reverted,
        block_number: Some(100),
        gas_used: 100_000,
        realized_gas_cost_usd_e8: UsdE8::from_dollars(1),
        realized_pnl_usd_e8: UsdE8(-100_000_000),
        inventory_delta_usd_e8: UsdE8::ZERO,
        reason: Some("frontrun".into()),
    });

    // b2 MUST STILL be locked in-flight (not wiped by b1's revert!).
    strat.on_event(&mk_hl_event(100, b2, 2), &mut out);
    assert_eq!(
        out.len(),
        2,
        "reverting intent_id=1 must NOT clear unrelated borrower b2 on the same chain"
    );

    // b1 CAN retry now and gets monotonic intent_id = 3!
    strat.on_event(&mk_hl_event(100, b1, 2), &mut out);
    assert_eq!(out.len(), 3);
    assert_eq!(out[2].intent_id(), 3);
}

#[test]
fn h_h_morpho_downward_min_seized_collateral_capped_rejection_25bps_buffer_and_dev_addr_blacklist() {
    assert_eq!(MORPHO_FLASH_BUFFER_BPS, 25);

    // 1. All 10 well-known Hardhat/Anvil dev addresses must be rejected by validate_for_live() (C-C).
    let mut live_cfg = IsolatedLiquidatorConfig::default_hyperevm_monad();
    live_cfg.allow_placeholder_executor = false;
    live_cfg.sender_wallet = Some(address!("0xab12cd34ef567890ab12cd34ef567890ab12cd34"));
    for c in &mut live_cfg.chains {
        c.executor_contract = address!("0xcd34ef567890ab12cd34ef567890ab12cd34ef56");
    }
    for r in &mut live_cfg.unwind_routes {
        for h in &mut r.hops {
            h.pool = address!("0xef567890ab12cd34ef567890ab12cd34ef567890");
        }
    }
    assert!(live_cfg.validate_for_live().is_ok());
    for &dev_addr in &KNOWN_DEV_CHAIN_ADDRESSES {
        let mut bad_exec = live_cfg.clone();
        bad_exec.chains[0].executor_contract = dev_addr;
        assert!(
            bad_exec.validate_for_live().is_err(),
            "Hardhat/Anvil dev address {dev_addr} must be rejected as executor_contract"
        );
    }

    // 2. Replay fixture's Morpho liquidation uses downward minSeizedCollateral + 2 bps tolerance
    //    AND 25 bps flash-loan buffer!
    let events = read_fixture_events(&fixture_path()).unwrap();
    let mut strat =
        IsolatedLiquidatorStrategy::new(IsolatedLiquidatorConfig::default_hyperevm_monad()).unwrap();
    let mut out = Vec::new();
    for ev in &events {
        strat.on_event(ev, &mut out);
    }
    let DefiIntent::EvmTx(morpho_tx) = &out[0] else {
        panic!("expected Morpho EvmTx");
    };
    let morpho_call =
        IFlashLiquidator::executeMorphoLiquidationCall::abi_decode(&morpho_tx.calldata).unwrap();
    let total_borrow_assets = U256::from(0x246139ca800u128);
    let total_borrow_shares = U256::from(0x217a5f9d22487500u128);
    let oracle_e36 = U256::from(0x3567df098ef827d87a0000u128);
    let lltv_wad = U256::from(0x8ac7230489e8000u128);
    let borrow_shares = morpho_call.params.repaidShares;
    let exact_repay_down =
        morpho_borrow_shares_to_assets_down(borrow_shares, total_borrow_assets, total_borrow_shares)
            .unwrap();
    let lif_wad = morpho_lif_wad(lltv_wad).unwrap();
    let exact_seized_down = mul_div_floor(
        mul_div_floor(exact_repay_down, lif_wad, wad_u256()).unwrap(),
        morpho_oracle_price_scale(),
        oracle_e36,
    )
    .unwrap();
    let expected_min_seized = morpho_min_seized_collateral_down(
        borrow_shares,
        total_borrow_assets,
        total_borrow_shares,
        oracle_e36,
        lltv_wad,
        MORPHO_MIN_SEIZED_TOLERANCE_BPS,
        U256::from(MORPHO_MIN_SEIZED_MIN_TOLERANCE_WEI),
    )
    .unwrap();
    assert_eq!(morpho_call.params.minSeizedCollateral, expected_min_seized);
    assert!(
        morpho_call.params.minSeizedCollateral < exact_seized_down,
        "minSeizedCollateral must stay conservatively below Morpho downward seize so 1-wei rounding never reverts"
    );

    // 3. Solvent collateral-capped crash position (`debt <= collateral_value < debt * LIF`)
    //    MUST be rejected cleanly via `rejected_collateral_capped` (zero reverting tx emitted!).
    let mut cap_strat =
        IsolatedLiquidatorStrategy::new(IsolatedLiquidatorConfig::default_hyperevm_monad()).unwrap();
    let mut cap_out = Vec::new();
    cap_strat.on_event(&events[0], &mut cap_out);
    // Collateral = 2,300 kHYPE (~$148,378 at $64.51/kHYPE), Debt = $145,000 ->
    // solvent ($148,378 >= $145,000), unhealthy (HF = 0.625 * 148378 / 145000 = 0.639 < 1.0),
    // but LIF (1.108) * $145,000 = $160,660 > $148,378 -> COLLATERAL-CAPPED!
    let capped_snap = BorrowerPositionSnapshot {
        protocol: LendingProtocol::MorphoBlue,
        market_id: b256!("78f6b57d825ef01a5dc496ad1f426a6375c685047d07a30cd07ac5107ffc7976"),
        listed: true,
        borrower: address!("0xca99000000000000000000000000000000000001"),
        collateral_token: HYPEREVM_TOKEN_KHYPE,
        debt_token: HYPEREVM_TOKEN_USDT0,
        collateral_raw: U256::from(2_300u128) * U256::from(1_000_000_000_000_000_000u128),
        debt_raw: U256::from(145_000_000_000u64),
        morpho_oracle_price_e36: Some(oracle_e36),
        lltv_wad: Some(lltv_wad),
        morpho_borrow_shares: Some(borrow_shares),
        morpho_total_borrow_assets: Some(total_borrow_assets),
        morpho_total_borrow_shares: Some(total_borrow_shares),
        health_factor_wad: None,
        liq_bonus_bps: None,
        max_discount_bps: None,
        euler_collateral_shares_per_unit: None,
        euler_check_max_repay_raw: None,
        euler_check_max_yield_raw: None,
        estimated_gas_override: None,
        priority_fee_override_wei: None,
        flash_fee_bps_override: None,
    };
    let capped_ev = DefiEvent {
        chain: ChainId::HyperEvm,
        block_number: 53_439_645,
        block_hash: B256::repeat_byte(0x77),
        block_timestamp_s: 1_796_820_710,
        base_fee_wei: Wei::from_gwei(2),
        timings: EventTimings::from_wire(1_004_500_000_000, 1_796_820_710_000_000_000, 0),
        payload: DefiPayload::StateBatch {
            updates: vec![StateUpdate::CustomJson {
                kind: BORROWER_SNAPSHOT_KIND.into(),
                data_json: serde_json::to_string(&capped_snap).unwrap(),
            }],
        },
    };
    cap_strat.on_event(&capped_ev, &mut cap_out);
    assert!(
        cap_out.is_empty(),
        "H-H: collateral-capped Morpho position must NOT emit a reverting repaidShares tx"
    );
    assert_eq!(cap_strat.stats().rejected_collateral_capped, 1);
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        s.push(HEX[(b >> 4) as usize] as char);
        s.push(HEX[(b & 0x0f) as usize] as char);
    }
    s
}
