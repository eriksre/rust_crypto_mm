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
    HYPEREVM_HYPERLEND_POOL, HYPEREVM_MORPHO_BLUE, HYPEREVM_POOL_KHYPE_WHYPE,
    HYPEREVM_POOL_USDC_USDT0, HYPEREVM_POOL_WHYPE_USDC, HYPEREVM_SMALL_BLOCK_GAS_CAP,
    HYPEREVM_TOKEN_KHYPE, HYPEREVM_TOKEN_USDC, HYPEREVM_TOKEN_USDT0, HYPEREVM_TOKEN_WHYPE,
    IAlgebraIntegralPool, IFlashLiquidator, IHyperLendDataProvider, IHyperLendOracle,
    IHyperLendPool, IMorphoBlue, IMorphoOracle, LendingProtocol,
    MORPHO_MIN_SEIZED_MIN_TOLERANCE_WEI, MORPHO_MIN_SEIZED_TOLERANCE_BPS,
    morpho_borrow_shares_to_assets_down, morpho_borrow_shares_to_assets_up, morpho_lif_wad,
    morpho_min_seized_collateral_down, morpho_oracle_price_scale, morpho_repay_for_seized_assets,
    wad_u256,
};
use mm_defi_evm::{IMulticall3, IUniswapV3Pool, MULTICALL3_ADDRESS};
use mm_defi_replay::{
    PaperShadowExecutor, ReplayStressConfig, read_fixture_events, run_replay_with_delays,
};
use mm_defi_rpc::{HedgedRpcClient, HedgedRpcConfig, HttpProviderConfig};
use mm_defi_strategies::isolated_liquidator::{
    BORROWER_SNAPSHOT_KIND, BorrowerPositionSnapshot, BorrowerTier, IsolatedLiquidatorConfig,
    IsolatedLiquidatorStrategy, LiveSnapshotError, WatchedBorrowerConfig,
    discover_hyperevm_borrowers, fetch_live_snapshot_events,
};
use mm_defi_strategies::{build_strategy, list_strategies};
use parking_lot::Mutex;
use wiremock::matchers::{body_string_contains, method};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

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
    let raw =
        std::fs::read_to_string(example_config_path()).expect("example YAML config must exist");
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
    assert_eq!(
        morpho_call.params.swapPath[0].pool,
        HYPEREVM_POOL_KHYPE_WHYPE
    );
    assert_eq!(
        morpho_call.params.swapPath[1].pool,
        HYPEREVM_POOL_WHYPE_USDC
    );
    assert!(
        morpho_call.params.repaidShares > U256::ZERO,
        "H1: Morpho liquidation must pass non-zero repaidShares"
    );
    assert_eq!(
        morpho_call.params.seizedAssets,
        U256::ZERO,
        "share-mode liquidation leaves seizedAssets zero (Morpho requires exactly one non-zero)"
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
    let hl_call = IFlashLiquidator::executeHyperLendLiquidationCall::abi_decode(&hl_ubtc.calldata)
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
    let euler_call = IFlashLiquidator::executeEulerLiquidationCall::abi_decode(&euler_tx.calldata)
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
        report.runs[2]
            .reject_breakdown
            .get("gate2_block_expired")
            .copied(),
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
        guard.lock().record_head_observation(
            ev.chain,
            ev.timings.winner_conn_id,
            ev.block_number,
            now_ns,
        );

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

/// Live-poll fixture: a HyperEVM config watching one Morpho and one HyperLend borrower, plus the
/// Multicall3 results a node would return for its read plan (indices match `state_read_specs`).
struct LivePollFixture {
    cfg: IsolatedLiquidatorConfig,
    results: Vec<IMulticall3::Result>,
    morpho_borrower: Address,
    hl_borrower: Address,
    borrow_shares: u128,
    total_borrow_assets: u128,
    total_borrow_shares: u128,
    hl_usdc_debt: u64,
}

// Indices into `LivePollFixture::results`.
const LIVE_IDX_ALGEBRA_KHYPE_STATE: usize = 0;
const LIVE_IDX_HL_WHYPE_CONFIG: usize = 10;
const LIVE_IDX_MORPHO_ORACLE: usize = 12;
const LIVE_IDX_MORPHO_POSITION: usize = 13;
const LIVE_IDX_HL_ACCOUNT: usize = 14;
const LIVE_IDX_HL_COLLATERAL: usize = 15;
const LIVE_IDX_HL_DEBT: usize = 16;
const LIVE_BLOCK: u64 = 53_439_683;
const LIVE_BLOCK_HASH: B256 =
    b256!("11223344556677889900aabbccddeeff11223344556677889900aabbccddeeff");
const LIVE_PARENT_HASH: B256 =
    b256!("ffeeddccbbaa00998877665544332211ffeeddccbbaa00998877665544332211");
const LIVE_BASE_FEE_WEI: u128 = 2_500_000_000; // 2.5 gwei (NOT a hardcoded 1 gwei)

/// HyperLend `getConfiguration` bitmap: active, liquidation bonus and protocol fee set.
fn hyperlend_config_bitmap(bonus_bps: u64, protocol_fee_bps: u64) -> U256 {
    (U256::from(protocol_fee_bps) << 152)
        | (U256::from(1u64) << 56)
        | (U256::from(18u64) << 48)
        | (U256::from(bonus_bps) << 32)
}

fn hyperlend_reserve_result(
    a_token: U256,
    variable_debt: U256,
    collateral_enabled: bool,
) -> IMulticall3::Result {
    IMulticall3::Result {
        success: true,
        returnData: Bytes::from(
            IHyperLendDataProvider::getUserReserveDataCall::abi_encode_returns(
                &IHyperLendDataProvider::getUserReserveDataReturn {
                    currentATokenBalance: a_token,
                    currentStableDebt: U256::ZERO,
                    currentVariableDebt: variable_debt,
                    principalStableDebt: U256::ZERO,
                    scaledVariableDebt: variable_debt,
                    stableBorrowRate: U256::ZERO,
                    liquidityRate: U256::ZERO,
                    stableRateLastUpdated: alloy_primitives::aliases::U40::ZERO,
                    usageAsCollateralEnabled: collateral_enabled,
                },
            ),
        ),
    }
}

fn live_poll_fixture() -> LivePollFixture {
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

    let total_borrow_assets: u128 = 2_500_000_000_000;
    let total_borrow_shares: u128 = 2_412_345_678_900_000_000;
    let borrow_shares: u128 = 139_916_049_376_202_033; // toAssetsUp == 145_000_000_000 ($145k)
    let collateral_khype: u128 = 2_540_000_000_000_000_000_000; // 2,540 kHYPE
    let morpho_oracle_px = U256::from(64_512_581u128) * U256::from(10u64).pow(U256::from(18u64));
    let hl_usdc_debt: u64 = 3_328_000_000; // $3,328 USDC in the WHYPE/USDC market's debt reserve

    let mut results = vec![
        // 0: Algebra kHYPE/WHYPE globalState
        IMulticall3::Result {
            success: true,
            returnData: Bytes::from(IAlgebraIntegralPool::globalStateCall::abi_encode_returns(
                &IAlgebraIntegralPool::globalStateReturn {
                    price: alloy_primitives::aliases::U160::from(0xfc5bd1069fb4f9f70c75a54eu128),
                    tick: I24::try_from(-287i32).unwrap(),
                    lastFee: 100u16,
                    pluginConfig: 0xc1u8,
                    communityFee: 1_000u16,
                    unlocked: true,
                },
            )),
        },
        // 1: Algebra kHYPE/WHYPE liquidity
        IMulticall3::Result {
            success: true,
            returnData: Bytes::from(IAlgebraIntegralPool::liquidityCall::abi_encode_returns(
                &20_645_138_761_216_424_120_232_953u128,
            )),
        },
        // 2: UniV3 WHYPE/USDC slot0
        IMulticall3::Result {
            success: true,
            returnData: Bytes::from(IUniswapV3Pool::slot0Call::abi_encode_returns(
                &IUniswapV3Pool::slot0Return {
                    sqrtPriceX96: alloy_primitives::aliases::U160::from(0x84af6b6322dbac83d480u128),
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
            returnData: Bytes::from(IAlgebraIntegralPool::globalStateCall::abi_encode_returns(
                &IAlgebraIntegralPool::globalStateReturn {
                    price: alloy_primitives::aliases::U160::from(0x1000d9a0e08c2acd6ab3ecef5u128),
                    tick: I24::try_from(4i32).unwrap(),
                    lastFee: 20u16,
                    pluginConfig: 0xc1u8,
                    communityFee: 1_000u16,
                    unlocked: true,
                },
            )),
        },
        // 5: Algebra USDC/USDT0 liquidity
        IMulticall3::Result {
            success: true,
            returnData: Bytes::from(IAlgebraIntegralPool::liquidityCall::abi_encode_returns(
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
        // 10: HyperLend getConfiguration(WHYPE): 10% bonus, 10% protocol fee (live values)
        IMulticall3::Result {
            success: true,
            returnData: Bytes::from(IHyperLendPool::getConfigurationCall::abi_encode_returns(
                &hyperlend_config_bitmap(11_000, 1_000),
            )),
        },
        // 11: Morpho market(kHYPE/USDT0)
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
        // 12: Morpho oracle price()
        IMulticall3::Result {
            success: true,
            returnData: Bytes::from(IMorphoOracle::priceCall::abi_encode_returns(
                &morpho_oracle_px,
            )),
        },
        // 13: Morpho position(kHYPE/USDT0, morpho_borrower) -> unhealthy ($163.8k collat * 0.625 = $102.4k < $145k)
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
        // 14: HyperLend getUserAccountData(hl_borrower) -> HF 0.96. The account-wide totals
        //     ($40k collateral, $21k debt across several reserves) must NOT drive sizing (M16).
        IMulticall3::Result {
            success: true,
            returnData: Bytes::from(IHyperLendPool::getUserAccountDataCall::abi_encode_returns(
                &IHyperLendPool::getUserAccountDataReturn {
                    totalCollateralBase: U256::from(4_000_000_000_000u64),
                    totalDebtBase: U256::from(2_100_000_000_000u64),
                    availableBorrowsBase: U256::ZERO,
                    currentLiquidationThreshold: U256::from(8000u64),
                    ltv: U256::from(7500u64),
                    healthFactor: U256::from(960_000_000_000_000_000u128),
                },
            )),
        },
        // 15: getUserReserveData(WHYPE, hl_borrower): 100 WHYPE aTokens, enabled as collateral
        hyperlend_reserve_result(U256::from(100u64) * wad_u256(), U256::ZERO, true),
        // 16: getUserReserveData(USDC, hl_borrower): $3,328 variable debt
        hyperlend_reserve_result(U256::ZERO, U256::from(hl_usdc_debt), false),
    ];
    results.shrink_to_fit();
    LivePollFixture {
        cfg,
        results,
        morpho_borrower,
        hl_borrower,
        borrow_shares,
        total_borrow_assets,
        total_borrow_shares,
        hl_usdc_debt,
    }
}

/// Mock HyperEVM JSON-RPC node answering the poller's three calls (all pinned to `LIVE_BLOCK`).
async fn mount_live_poll_rpc(
    results: &[IMulticall3::Result],
    base_fee_wei: Option<u128>,
) -> MockServer {
    let server = MockServer::start().await;
    let block_hex = format!("0x{LIVE_BLOCK:x}");
    Mock::given(method("POST"))
        .and(body_string_contains("eth_blockNumber"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "jsonrpc": "2.0", "id": 1, "result": block_hex
        })))
        .mount(&server)
        .await;
    let mut header = serde_json::json!({
        "number": block_hex,
        "hash": format!("{LIVE_BLOCK_HASH:#x}"),
        "parentHash": format!("{LIVE_PARENT_HASH:#x}"),
        "timestamp": "0x6b1a8000",
        "gasUsed": "0x100000",
        "gasLimit": "0x1e8480",
    });
    if let Some(fee) = base_fee_wei {
        header["baseFeePerGas"] = serde_json::json!(format!("0x{fee:x}"));
    }
    // Header and Multicall3 reads must both be pinned to the exact head block (never "latest").
    Mock::given(method("POST"))
        .and(body_string_contains("eth_getBlockByNumber"))
        .and(body_string_contains(format!("\"{block_hex}\"")))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "jsonrpc": "2.0", "id": 1, "result": header
        })))
        .mount(&server)
        .await;
    let encoded = IMulticall3::aggregate3Call::abi_encode_returns(&results.to_vec());
    Mock::given(method("POST"))
        .and(body_string_contains("eth_call"))
        .and(body_string_contains(format!("\"{block_hex}\"")))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "jsonrpc": "2.0", "id": 2, "result": format!("0x{}", hex_encode(&encoded))
        })))
        .mount(&server)
        .await;
    server
}

fn mock_hyperevm_client(server: &MockServer, clock: MonotonicClock) -> HedgedRpcClient {
    HedgedRpcClient::new(
        HedgedRpcConfig::new(
            ChainId::HyperEvm,
            vec![HttpProviderConfig {
                id: 0,
                name: "mock-hyperevm".into(),
                url: server.uri(),
            }],
        ),
        clock,
    )
    .unwrap()
}

/// Polls the mock node and feeds both events to a fresh strategy.
async fn poll_and_evaluate(
    cfg: &IsolatedLiquidatorConfig,
    results: &[IMulticall3::Result],
) -> (IsolatedLiquidatorStrategy, Vec<DefiIntent>) {
    let clock = MonotonicClock::new();
    let server = mount_live_poll_rpc(results, Some(LIVE_BASE_FEE_WEI)).await;
    let client = mock_hyperevm_client(&server, clock);
    let events = fetch_live_snapshot_events(&client, cfg, &clock)
        .await
        .expect("block-pinned fetch_live_snapshot_events must succeed");
    let mut strat = IsolatedLiquidatorStrategy::new(cfg.clone()).unwrap();
    let mut intents = Vec::new();
    for ev in &events {
        strat.on_event(ev, &mut intents);
    }
    (strat, intents)
}

#[tokio::test]
async fn h3_live_poller_pins_block_fetches_real_base_fee_and_triggers_morpho_and_hyperlend_intents()
{
    let fx = live_poll_fixture();
    let strat_preview = IsolatedLiquidatorStrategy::new(fx.cfg.clone()).unwrap();
    // 0-5 pool states, 6-9 HyperLend oracle prices (kHYPE, USDT0, WHYPE, USDC), 10 WHYPE reserve
    // config, 11-12 Morpho market + oracle, 13 Morpho position, 14-16 HyperLend account + reserves.
    assert_eq!(
        strat_preview.state_read_specs(ChainId::HyperEvm).len(),
        fx.results.len()
    );

    let clock = MonotonicClock::new();
    let server = mount_live_poll_rpc(&fx.results, Some(LIVE_BASE_FEE_WEI)).await;
    let client = mock_hyperevm_client(&server, clock);
    let events = fetch_live_snapshot_events(&client, &fx.cfg, &clock)
        .await
        .expect("block-pinned fetch_live_snapshot_events must succeed");
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].block_number, LIVE_BLOCK);
    assert_eq!(events[0].block_hash, LIVE_BLOCK_HASH);
    assert_eq!(events[0].base_fee_wei, Wei(LIVE_BASE_FEE_WEI));
    assert_eq!(events[1].base_fee_wei, Wei(LIVE_BASE_FEE_WEI));

    let (strat, intents) = poll_and_evaluate(&fx.cfg, &fx.results).await;
    assert_eq!(
        intents.len(),
        2,
        "H3: live RawCallResult decoding must trigger BOTH Morpho and HyperLend intents (stats: {:?})",
        strat.stats()
    );
    assert_eq!(strat.stats().rejected_parse_error, 0);
    assert_eq!(strat.stats().failed_borrower_reads, 0);

    let DefiIntent::EvmTx(live_morpho) = &intents[0] else {
        panic!("expected EvmTx");
    };
    let live_morpho_call =
        IFlashLiquidator::executeMorphoLiquidationCall::abi_decode(&live_morpho.calldata)
            .expect("valid Morpho calldata from live poll");
    assert_eq!(live_morpho_call.params.borrower, fx.morpho_borrower);
    assert_eq!(
        live_morpho_call.params.repaidShares,
        U256::from(fx.borrow_shares)
    );
    assert_eq!(live_morpho_call.params.seizedAssets, U256::ZERO);
    let expected_repay_up = morpho_borrow_shares_to_assets_up(
        U256::from(fx.borrow_shares),
        U256::from(fx.total_borrow_assets),
        U256::from(fx.total_borrow_shares),
    )
    .unwrap();
    assert_eq!(expected_repay_up, U256::from(145_000_000_000u64));
    // The intent declares the configured 30 bps collar, which the shipped risk guard accepts.
    assert_eq!(live_morpho.slippage_bps, Some(30));

    let DefiIntent::EvmTx(live_hl) = &intents[1] else {
        panic!("expected EvmTx");
    };
    let live_hl_call =
        IFlashLiquidator::executeHyperLendLiquidationCall::abi_decode(&live_hl.calldata)
            .expect("valid HyperLend calldata from live poll");
    assert_eq!(live_hl_call.params.borrower, fx.hl_borrower);
    // M16: sized from the USDC reserve's own debt (50% close factor at HF 0.96), not from the
    // $21k account-wide debt total.
    assert_eq!(
        live_hl_call.params.debtToCover,
        U256::from(fx.hl_usdc_debt / 2)
    );

    // Fail loudly: a corrupt shared (oracle) read aborts the poll instead of being dropped.
    let mut corrupt = fx.results.clone();
    corrupt[LIVE_IDX_MORPHO_ORACLE] = IMulticall3::Result {
        success: true,
        returnData: Bytes::from_static(&[0xde, 0xad]),
    };
    let bad_server = mount_live_poll_rpc(&corrupt, Some(LIVE_BASE_FEE_WEI)).await;
    let err =
        fetch_live_snapshot_events(&mock_hyperevm_client(&bad_server, clock), &fx.cfg, &clock)
            .await
            .expect_err("corrupt Multicall3 oracle payload must fail loudly");
    assert!(matches!(err, LiveSnapshotError::Decode { .. }));

    // Fail loudly: missing baseFeePerGas in eth_getBlockByNumber (no 1 gwei default).
    let no_fee_server = mount_live_poll_rpc(&fx.results, None).await;
    let err2 = fetch_live_snapshot_events(
        &mock_hyperevm_client(&no_fee_server, clock),
        &fx.cfg,
        &clock,
    )
    .await
    .expect_err("missing baseFeePerGas must fail loudly");
    assert!(matches!(err2, LiveSnapshotError::BlockHeaderDecode { .. }));

    // Reverted shared reads and unknown tags fed directly to on_event are counted as parse errors.
    let bad_raw_event = DefiEvent {
        chain: ChainId::HyperEvm,
        block_number: LIVE_BLOCK + 1,
        block_hash: LIVE_BLOCK_HASH,
        block_timestamp_s: 1_796_820_701,
        base_fee_wei: Wei(LIVE_BASE_FEE_WEI),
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
    let mut strat = strat;
    let mut bad_out = Vec::new();
    strat.on_event(&bad_raw_event, &mut bad_out);
    assert!(bad_out.is_empty());
    assert_eq!(strat.stats().rejected_parse_error, 2);
}

/// M16: one watched borrower whose read reverts must cost only that borrower. Before this fix the
/// poller returned `Err(CallFailed)` and every healthy borrower on the chain went unwatched.
#[tokio::test]
async fn one_reverted_borrower_read_skips_only_that_borrower_but_pool_failures_still_abort() {
    let fx = live_poll_fixture();

    let mut morpho_reverts = fx.results.clone();
    morpho_reverts[LIVE_IDX_MORPHO_POSITION] = IMulticall3::Result {
        success: false,
        returnData: Bytes::from_static(&[0x08, 0xc3, 0x79, 0xa0]),
    };
    let (strat, intents) = poll_and_evaluate(&fx.cfg, &morpho_reverts).await;
    assert_eq!(strat.stats().failed_borrower_reads, 1);
    assert_eq!(strat.stats().rejected_parse_error, 0);
    assert_eq!(
        intents.len(),
        1,
        "the HyperLend borrower is still liquidated"
    );
    let DefiIntent::EvmTx(tx) = &intents[0] else {
        panic!("expected EvmTx");
    };
    assert!(IFlashLiquidator::executeHyperLendLiquidationCall::abi_decode(&tx.calldata).is_ok());

    // A malformed HyperLend reserve read skips only the HyperLend borrower.
    let mut hl_garbage = fx.results.clone();
    hl_garbage[LIVE_IDX_HL_DEBT] = IMulticall3::Result {
        success: true,
        returnData: Bytes::from_static(&[0x01]),
    };
    let (strat, intents) = poll_and_evaluate(&fx.cfg, &hl_garbage).await;
    assert_eq!(strat.stats().failed_borrower_reads, 1);
    assert_eq!(intents.len(), 1, "the Morpho borrower is still liquidated");
    let DefiIntent::EvmTx(tx) = &intents[0] else {
        panic!("expected EvmTx");
    };
    assert!(IFlashLiquidator::executeMorphoLiquidationCall::abi_decode(&tx.calldata).is_ok());

    // Shared state still fails loudly: a reverted pool read aborts the whole snapshot.
    let mut pool_reverts = fx.results.clone();
    pool_reverts[LIVE_IDX_ALGEBRA_KHYPE_STATE] = IMulticall3::Result {
        success: false,
        returnData: Bytes::new(),
    };
    let clock = MonotonicClock::new();
    let server = mount_live_poll_rpc(&pool_reverts, Some(LIVE_BASE_FEE_WEI)).await;
    let err = fetch_live_snapshot_events(&mock_hyperevm_client(&server, clock), &fx.cfg, &clock)
        .await
        .expect_err("a reverted pool read must abort the snapshot");
    assert!(matches!(err, LiveSnapshotError::CallFailed { .. }));
}

/// HyperLend reserve parameters are declared in YAML and re-read every poll: drift, or collateral
/// the borrower has not enabled, rejects that borrower without blocking Morpho.
#[tokio::test]
async fn hyperlend_reserve_config_drift_or_disabled_collateral_rejects_only_hyperlend() {
    let fx = live_poll_fixture();

    let mut fee_drift = fx.results.clone();
    fee_drift[LIVE_IDX_HL_WHYPE_CONFIG] = IMulticall3::Result {
        success: true,
        returnData: Bytes::from(IHyperLendPool::getConfigurationCall::abi_encode_returns(
            &hyperlend_config_bitmap(11_000, 2_000),
        )),
    };
    let (strat, intents) = poll_and_evaluate(&fx.cfg, &fee_drift).await;
    assert_eq!(strat.stats().rejected_hyperlend_reserve_config, 1);
    assert_eq!(intents.len(), 1);
    let DefiIntent::EvmTx(tx) = &intents[0] else {
        panic!("expected EvmTx");
    };
    assert!(IFlashLiquidator::executeMorphoLiquidationCall::abi_decode(&tx.calldata).is_ok());

    let mut disabled = fx.results.clone();
    disabled[LIVE_IDX_HL_COLLATERAL] =
        hyperlend_reserve_result(U256::from(100u64) * wad_u256(), U256::ZERO, false);
    let (strat, intents) = poll_and_evaluate(&fx.cfg, &disabled).await;
    assert_eq!(strat.stats().rejected_hyperlend_reserve_config, 1);
    assert_eq!(intents.len(), 1);
    // HF >= 1 on the account read means healthy regardless of reserve balances.
    let mut healthy = fx.results.clone();
    healthy[LIVE_IDX_HL_ACCOUNT] = IMulticall3::Result {
        success: true,
        returnData: Bytes::from(IHyperLendPool::getUserAccountDataCall::abi_encode_returns(
            &IHyperLendPool::getUserAccountDataReturn {
                totalCollateralBase: U256::from(4_000_000_000_000u64),
                totalDebtBase: U256::from(2_100_000_000_000u64),
                availableBorrowsBase: U256::ZERO,
                currentLiquidationThreshold: U256::from(8000u64),
                ltv: U256::from(7500u64),
                healthFactor: U256::from(1_200_000_000_000_000_000u128),
            },
        )),
    };
    let (strat, intents) = poll_and_evaluate(&fx.cfg, &healthy).await;
    assert_eq!(strat.stats().rejected_healthy, 1);
    assert_eq!(intents.len(), 1);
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
            market_id: b256!("0000000000000000000000000000000000000000000000000000000000000902"),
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
            hyperlend_protocol_fee_bps: None,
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
        filled_size_e8: None,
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
        filled_size_e8: None,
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
fn h_h_morpho_min_seized_rounding_capped_seize_by_assets_and_live_config_gates() {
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
    // Only HyperEVM Morpho + HyperLend passed fork tests; Euler v2 must never be enabled live.
    let mut euler_on = live_cfg.clone();
    euler_on.allow_unverified_euler = true;
    let euler_err = euler_on
        .validate_for_live()
        .expect_err("allow_unverified_euler must be refused for live trading");
    assert!(euler_err.to_string().contains("allow_unverified_euler"));
    for &dev_addr in &KNOWN_DEV_CHAIN_ADDRESSES {
        let mut bad_exec = live_cfg.clone();
        bad_exec.chains[0].executor_contract = dev_addr;
        assert!(
            bad_exec.validate_for_live().is_err(),
            "Hardhat/Anvil dev address {dev_addr} must be rejected as executor_contract"
        );
    }

    // 2. Replay fixture's Morpho liquidation uses downward minSeizedCollateral + 2 bps tolerance.
    let events = read_fixture_events(&fixture_path()).unwrap();
    let mut strat =
        IsolatedLiquidatorStrategy::new(IsolatedLiquidatorConfig::default_hyperevm_monad())
            .unwrap();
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
    let exact_repay_down = morpho_borrow_shares_to_assets_down(
        borrow_shares,
        total_borrow_assets,
        total_borrow_shares,
    )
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

    // 3. Solvent collateral-capped crash position (`debt <= collateral_value < debt * LIF`):
    //    repaying every share would seize more collateral than exists (Morpho underflow revert,
    //    reproduced on the HyperEVM fork), so the strategy seizes ALL collateral by assets.
    let mut cap_strat =
        IsolatedLiquidatorStrategy::new(IsolatedLiquidatorConfig::default_hyperevm_monad())
            .unwrap();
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
        hyperlend_protocol_fee_bps: None,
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
    assert_eq!(
        cap_out.len(),
        1,
        "H-H: collateral-capped Morpho position liquidates by seized assets (stats: {:?})",
        cap_strat.stats()
    );
    assert_eq!(cap_strat.stats().morpho_seize_by_assets_intents, 1);
    let DefiIntent::EvmTx(cap_tx) = &cap_out[0] else {
        panic!("expected Morpho EvmTx");
    };
    let cap_call =
        IFlashLiquidator::executeMorphoLiquidationCall::abi_decode(&cap_tx.calldata).unwrap();
    assert_eq!(cap_call.params.seizedAssets, capped_snap.collateral_raw);
    assert_eq!(cap_call.params.repaidShares, U256::ZERO);
    assert_eq!(
        cap_call.params.minSeizedCollateral,
        capped_snap.collateral_raw
    );
    // Sized with Morpho's own seize-by-assets rounding: the repay notional is what Morpho will
    // pull for 2,300 kHYPE, not the borrower's full $145k debt (the rest becomes bad debt).
    let repay = morpho_repay_for_seized_assets(
        capped_snap.collateral_raw,
        total_borrow_assets,
        total_borrow_shares,
        oracle_e36,
        lltv_wad,
    )
    .unwrap();
    assert!(repay.repaid_shares < borrow_shares);
    assert!(repay.repaid_assets < capped_snap.debt_raw);
    let usdt0_price_e8 = 99_921_000i64; // fixture's HyperLend oracle USDT0 price
    let expected_notional = mm_defi_core::RawAmount(repay.repaid_assets)
        .to_usd_e8_floor(6, usdt0_price_e8)
        .unwrap();
    assert_eq!(cap_tx.notional_usd_e8, expected_notional);
}

/// M16: `checkLiquidation().maxYield` is in collateral-vault SHARES. The live-read path used to
/// treat it as assets and convert it to shares a second time, so with more than one share per
/// asset `minYieldShares` exceeded what Euler can ever transfer and the liquidation always
/// reverted. Driven through the strategy's real Multicall3 read plan and decoder.
#[test]
fn euler_live_check_liquidation_converts_max_yield_shares_exactly_once() {
    use mm_defi_evm::protocols::lending::{IEulerVault, euler_convert_assets_to_shares_down};

    let euler_market = b256!("000000000000000000000000502e4a0b61deba3015eb9e51116b832003b22c2c");
    let monad_weth = address!("0xEE8c0E9f1BFFb4Eb878d8f15f368A02a35481242");
    let monad_wsteth = address!("0x10Aeaf63194db8d453d4D85a06E5eFE1dd0b5417");
    let violator = address!("0xe100000000000000000000000000000000000001");
    let mut cfg = IsolatedLiquidatorConfig::default_hyperevm_monad();
    cfg.allow_unverified_euler = true;
    cfg.watched_borrowers = vec![WatchedBorrowerConfig {
        chain: ChainId::Monad,
        protocol: LendingProtocol::EulerV2,
        market_id: euler_market,
        borrower: violator,
    }];
    let mut strat = IsolatedLiquidatorStrategy::new(cfg).unwrap();

    // 1.08 collateral-vault shares per wstETH; Euler offers 2.16 shares (= 2.0 wstETH) for 1.9 WETH.
    let shares_per_unit = U256::from(1_080_000_000_000_000_000u128);
    let max_yield_shares = U256::from(2_160_000_000_000_000_000u128);
    let max_repay = U256::from(1_900_000_000_000_000_000u128);
    let mut updates = vec![
        StateUpdate::OraclePrice {
            oracle: Address::repeat_byte(0xaa),
            asset: monad_weth,
            price_e8: 300_000_000_000, // $3,000
            updated_at_s: 1_796_820_700,
        },
        StateUpdate::OraclePrice {
            oracle: Address::repeat_byte(0xaa),
            asset: monad_wsteth,
            price_e8: 360_000_000_000, // $3,600
            updated_at_s: 1_796_820_700,
        },
    ];
    for spec in strat.state_read_specs(ChainId::Monad) {
        let sel: [u8; 4] = spec.calldata[..4].try_into().unwrap();
        let ret: Vec<u8> = if sel == IUniswapV3Pool::slot0Call::SELECTOR {
            IUniswapV3Pool::slot0Call::abi_encode_returns(&IUniswapV3Pool::slot0Return {
                // 1.2 WETH per wstETH
                sqrtPriceX96: alloy_primitives::aliases::U160::from(
                    86_790_103_597_495_589_788_630_435_724u128,
                ),
                tick: I24::try_from(1_823i32).unwrap(),
                observationIndex: 0u16,
                observationCardinality: 1u16,
                observationCardinalityNext: 1u16,
                feeProtocol: 0u8,
                unlocked: true,
            })
        } else if sel == IUniswapV3Pool::liquidityCall::SELECTOR {
            IUniswapV3Pool::liquidityCall::abi_encode_returns(
                &1_000_000_000_000_000_000_000_000u128,
            )
        } else if sel == IEulerVault::totalBorrowsCall::SELECTOR {
            IEulerVault::totalBorrowsCall::abi_encode_returns(
                &U256::from(10u64).pow(U256::from(20u64)),
            )
        } else if sel == IEulerVault::maxLiquidationDiscountCall::SELECTOR {
            IEulerVault::maxLiquidationDiscountCall::abi_encode_returns(&1_500u16)
        } else if sel == IEulerVault::convertToSharesCall::SELECTOR {
            IEulerVault::convertToSharesCall::abi_encode_returns(&shares_per_unit)
        } else if sel == IEulerVault::checkLiquidationCall::SELECTOR {
            IEulerVault::checkLiquidationCall::abi_encode_returns(
                &IEulerVault::checkLiquidationReturn {
                    maxRepay: max_repay,
                    maxYield: max_yield_shares,
                },
            )
        } else {
            panic!("unexpected Monad read {sel:02x?}");
        };
        updates.push(StateUpdate::RawCallResult {
            tag: spec.tag,
            target: spec.target,
            success: true,
            return_data: Bytes::from(ret),
        });
    }
    let event = DefiEvent {
        chain: ChainId::Monad,
        block_number: 40_000_000,
        block_hash: B256::repeat_byte(0x33),
        block_timestamp_s: 1_796_820_700,
        base_fee_wei: Wei::from_gwei(100),
        timings: EventTimings::from_wire(1_000, 1_796_820_700_000_000_000, 0),
        payload: DefiPayload::StateBatch { updates },
    };
    let mut out = Vec::new();
    strat.on_event(&event, &mut out);
    assert_eq!(out.len(), 1, "stats: {:?}", strat.stats());
    let DefiIntent::EvmTx(tx) = &out[0] else {
        panic!("expected EvmTx");
    };
    let call = IFlashLiquidator::executeEulerLiquidationCall::abi_decode(&tx.calldata).unwrap();
    assert_eq!(call.params.repayAssets, max_repay);
    assert!(
        call.params.minYieldShares <= max_yield_shares,
        "minYieldShares {} must not exceed the {} shares Euler transfers",
        call.params.minYieldShares,
        max_yield_shares
    );
    // 2.16 shares -> 2.0 wstETH -> back to 2.16 shares: one conversion each way.
    let yield_assets = U256::from(2_000_000_000_000_000_000u128);
    assert_eq!(
        call.params.minYieldShares,
        euler_convert_assets_to_shares_down(yield_assets, shares_per_unit, wad_u256()).unwrap()
    );
}

// ============================================================================
// Borrower discovery (indexer) tests
// ============================================================================

const KHYPE_USDT0_MARKET: B256 =
    b256!("78f6b57d825ef01a5dc496ad1f426a6375c685047d07a30cd07ac5107ffc7976");
const KHYPE_USDC_MARKET: B256 =
    b256!("96c47d3797394dd25e33f814216793a89d2e6edcc54d1dac3ab4c2b2d82a73b9");
const HL_WHYPE_USDC_MARKET: B256 =
    b256!("0000000000000000000000000000000000000000000000000000000000000902");

/// Local implementation of the HyperEVM JSON-RPC surface the indexer uses: `eth_blockNumber`,
/// `eth_getLogs` (honouring address/topic filters and rejecting spans above `max_log_range` the
/// way rpc.hyperliquid.xyz does), and Multicall3 `aggregate3` over a small fake chain state.
#[derive(Clone)]
struct FakeHyperEvmNode {
    head: u64,
    max_log_range: u64,
    failing_from_block: Option<u64>,
    /// When set, every `eth_getLogs` request gets a JSON-RPC error with this message.
    log_error: Option<&'static str>,
    logs: Vec<(u64, Address, Vec<B256>)>,
    morpho_markets: Vec<(B256, u128, u128)>,
    morpho_oracles: Vec<(Address, U256)>,
    morpho_positions: Vec<(B256, Address, u128, u128)>,
    hl_prices: Vec<(Address, u64)>,
    hl_accounts: Vec<(Address, U256)>,
    hl_reserves: Vec<(Address, Address, U256, U256, bool)>,
    log_requests: Arc<Mutex<Vec<(u64, u64)>>>,
    /// Blocks the chain advances between two `eth_blockNumber` reads (`0` = a frozen head).
    blocks_per_head_read: u64,
    /// Every head `eth_blockNumber` served, in order.
    served_heads: Arc<Mutex<Vec<u64>>>,
}

fn parse_hex_u64(v: &serde_json::Value) -> u64 {
    u64::from_str_radix(v.as_str().unwrap().trim_start_matches("0x"), 16).unwrap()
}

impl FakeHyperEvmNode {
    fn answer_call(&self, target: Address, data: &[u8]) -> IMulticall3::Result {
        let ok = |bytes: Vec<u8>| IMulticall3::Result {
            success: true,
            returnData: Bytes::from(bytes),
        };
        let sel: [u8; 4] = data[..4].try_into().unwrap();
        if sel == IMorphoBlue::marketCall::SELECTOR {
            let id = IMorphoBlue::marketCall::abi_decode(data).unwrap().id;
            let (_, tba, tbs) = *self.morpho_markets.iter().find(|m| m.0 == id).unwrap();
            return ok(IMorphoBlue::marketCall::abi_encode_returns(
                &IMorphoBlue::marketReturn {
                    totalSupplyAssets: tba * 2,
                    totalSupplyShares: tbs * 2,
                    totalBorrowAssets: tba,
                    totalBorrowShares: tbs,
                    lastUpdate: 1_796_820_700u128,
                    fee: 0u128,
                },
            ));
        }
        if sel == IMorphoOracle::priceCall::SELECTOR {
            let px = self
                .morpho_oracles
                .iter()
                .find(|o| o.0 == target)
                .unwrap()
                .1;
            return ok(IMorphoOracle::priceCall::abi_encode_returns(&px));
        }
        if sel == IHyperLendOracle::getAssetPriceCall::SELECTOR {
            let asset = IHyperLendOracle::getAssetPriceCall::abi_decode(data)
                .unwrap()
                .asset;
            let px = self.hl_prices.iter().find(|p| p.0 == asset).unwrap().1;
            return ok(IHyperLendOracle::getAssetPriceCall::abi_encode_returns(
                &U256::from(px),
            ));
        }
        if sel == IMorphoBlue::positionCall::SELECTOR {
            let c = IMorphoBlue::positionCall::abi_decode(data).unwrap();
            let (shares, collateral) = self
                .morpho_positions
                .iter()
                .find(|p| p.0 == c.id && p.1 == c.user)
                .map(|p| (p.2, p.3))
                .unwrap_or((0, 0));
            return ok(IMorphoBlue::positionCall::abi_encode_returns(
                &IMorphoBlue::positionReturn {
                    supplyShares: U256::ZERO,
                    borrowShares: shares,
                    collateral,
                },
            ));
        }
        if sel == IHyperLendPool::getUserAccountDataCall::SELECTOR {
            let user = IHyperLendPool::getUserAccountDataCall::abi_decode(data)
                .unwrap()
                .user;
            let hf = self
                .hl_accounts
                .iter()
                .find(|a| a.0 == user)
                .map(|a| a.1)
                .unwrap_or(U256::MAX);
            return ok(IHyperLendPool::getUserAccountDataCall::abi_encode_returns(
                &IHyperLendPool::getUserAccountDataReturn {
                    totalCollateralBase: U256::ZERO,
                    totalDebtBase: U256::ZERO,
                    availableBorrowsBase: U256::ZERO,
                    currentLiquidationThreshold: U256::ZERO,
                    ltv: U256::ZERO,
                    healthFactor: hf,
                },
            ));
        }
        if sel == IHyperLendDataProvider::getUserReserveDataCall::SELECTOR {
            let c = IHyperLendDataProvider::getUserReserveDataCall::abi_decode(data).unwrap();
            let (a_token, debt, enabled) = self
                .hl_reserves
                .iter()
                .find(|r| r.0 == c.asset && r.1 == c.user)
                .map(|r| (r.2, r.3, r.4))
                .unwrap_or((U256::ZERO, U256::ZERO, false));
            return hyperlend_reserve_result(a_token, debt, enabled);
        }
        panic!("fake node: unexpected call {sel:02x?} to {target}");
    }
}

impl Respond for FakeHyperEvmNode {
    fn respond(&self, req: &Request) -> ResponseTemplate {
        let body: serde_json::Value = serde_json::from_slice(&req.body).unwrap();
        let id = body["id"].clone();
        let reply = |result: serde_json::Value| {
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({"jsonrpc": "2.0", "id": id, "result": result}))
        };
        match body["method"].as_str().unwrap() {
            "eth_blockNumber" => {
                let mut served = self.served_heads.lock();
                let head = self.head + served.len() as u64 * self.blocks_per_head_read;
                served.push(head);
                reply(serde_json::json!(format!("0x{head:x}")))
            }
            "eth_getLogs" => {
                let f = &body["params"][0];
                let (from, to) = (parse_hex_u64(&f["fromBlock"]), parse_hex_u64(&f["toBlock"]));
                self.log_requests.lock().push((from, to));
                if let Some(message) = self.log_error {
                    return ResponseTemplate::new(200).set_body_json(serde_json::json!({
                        "jsonrpc": "2.0", "id": id,
                        "error": {"code": -32000, "message": message}
                    }));
                }
                if to - from + 1 > self.max_log_range {
                    return ResponseTemplate::new(200).set_body_json(serde_json::json!({
                        "jsonrpc": "2.0", "id": id,
                        "error": {"code": -32602, "message": "query exceeds max block range 1000"}
                    }));
                }
                if self.failing_from_block == Some(from) {
                    return ResponseTemplate::new(500);
                }
                let wanted = |key: &str, idx: usize| -> Vec<String> {
                    let v = if idx == usize::MAX {
                        &f[key]
                    } else {
                        &f["topics"][idx]
                    };
                    v.as_array()
                        .unwrap()
                        .iter()
                        .map(|x| x.as_str().unwrap().to_lowercase())
                        .collect()
                };
                let (addrs, t0, t1) = (wanted("address", usize::MAX), wanted("", 0), wanted("", 1));
                let logs: Vec<serde_json::Value> = self
                    .logs
                    .iter()
                    .filter(|(blk, addr, topics)| {
                        (from..=to).contains(blk)
                            && addrs.contains(&format!("{addr:#x}"))
                            && t0.contains(&format!("{:#x}", topics[0]))
                            && t1.contains(&format!("{:#x}", topics[1]))
                    })
                    .map(|(blk, addr, topics)| {
                        serde_json::json!({
                            "address": format!("{addr:#x}"),
                            "topics": topics.iter().map(|t| format!("{t:#x}")).collect::<Vec<_>>(),
                            "data": "0x",
                            "blockNumber": format!("0x{blk:x}"),
                            "removed": false,
                        })
                    })
                    .collect();
                reply(serde_json::json!(logs))
            }
            "eth_call" => {
                let call = &body["params"][0];
                assert_eq!(
                    call["to"].as_str().unwrap().to_lowercase(),
                    format!("{MULTICALL3_ADDRESS:#x}")
                );
                assert_eq!(
                    Some(parse_hex_u64(&body["params"][1])),
                    self.served_heads.lock().last().copied(),
                    "reads pinned to the latest head read"
                );
                let data = alloy_primitives::hex::decode(call["data"].as_str().unwrap()).unwrap();
                let calls = IMulticall3::aggregate3Call::abi_decode(&data)
                    .unwrap()
                    .calls;
                let results: Vec<IMulticall3::Result> = calls
                    .iter()
                    .map(|c| self.answer_call(c.target, &c.callData))
                    .collect();
                let encoded = IMulticall3::aggregate3Call::abi_encode_returns(&results);
                reply(serde_json::json!(format!("0x{}", hex_encode(&encoded))))
            }
            other => panic!("fake node: unexpected method {other}"),
        }
    }
}

fn morpho_borrow_topics(market_id: B256, borrower: Address) -> Vec<B256> {
    use alloy_sol_types::SolEvent;
    vec![
        IMorphoBlue::Borrow::SIGNATURE_HASH,
        market_id,
        borrower.into_word(),
        borrower.into_word(),
    ]
}

fn hyperlend_borrow_topics(reserve: Address, borrower: Address) -> Vec<B256> {
    use alloy_sol_types::SolEvent;
    vec![
        IHyperLendPool::Borrow::SIGNATURE_HASH,
        reserve.into_word(),
        borrower.into_word(),
        B256::ZERO,
    ]
}

/// kHYPE amount (18 dec) that puts a kHYPE/USDT0 (62.5% LLTV, $64.51 oracle) position with
/// `debt_usd` of debt at health factor `hf_bps / 10_000`.
fn khype_for_health_factor(debt_usd: u64, hf_bps: u64) -> u128 {
    // collateral = debt * hf / (lltv * price) = debt * hf_bps / 10_000 / (0.625 * 64.51)
    (debt_usd as u128) * (hf_bps as u128) * 1_000_000_000_000_000_000u128 / 10_000 * 1_000_000
        / 40_318_750
}

struct DiscoveryScenario {
    node: FakeHyperEvmNode,
    hl_borrower: Address,
    hot_morpho: Address,
    warm_morpho: Address,
}

fn discovery_scenario() -> DiscoveryScenario {
    let tba: u128 = 2_500_000_000_000;
    let tbs: u128 = 2_412_345_678_900_000_000;
    // Shares worth `usd` dollars of USDT0 debt in this market (rounded up by Morpho).
    let shares_for = |usd: u128| usd * 1_000_000 * tbs / tba;
    let hot_morpho = address!("0xa100000000000000000000000000000000000001"); // HF 1.05, $10k
    let warm_morpho = address!("0xa100000000000000000000000000000000000002"); // HF 1.30, $20k
    let healthy_morpho = address!("0xa100000000000000000000000000000000000003"); // HF 2.00
    let dust_morpho = address!("0xa100000000000000000000000000000000000004"); // $100 debt
    let no_debt_morpho = address!("0xa100000000000000000000000000000000000005");
    let missed_morpho = address!("0xa100000000000000000000000000000000000006"); // only in the failing log range
    let hl_borrower = address!("0xb100000000000000000000000000000000000001"); // HF 0.98, WHYPE/USDC
    let hl_usdt0_borrower = address!("0xb100000000000000000000000000000000000002"); // USDT0 debt: no allowlisted market

    let node = FakeHyperEvmNode {
        head: 10_000,
        max_log_range: 1_000,
        failing_from_block: Some(8_501),
        log_error: None,
        logs: vec![
            (
                7_600,
                HYPEREVM_MORPHO_BLUE,
                morpho_borrow_topics(KHYPE_USDT0_MARKET, hot_morpho),
            ),
            (
                7_700,
                HYPEREVM_MORPHO_BLUE,
                morpho_borrow_topics(KHYPE_USDT0_MARKET, warm_morpho),
            ),
            (
                9_000,
                HYPEREVM_MORPHO_BLUE,
                morpho_borrow_topics(KHYPE_USDT0_MARKET, missed_morpho),
            ),
            // Unlisted Morpho market: the topic filter must keep it out.
            (
                9_700,
                HYPEREVM_MORPHO_BLUE,
                morpho_borrow_topics(B256::repeat_byte(0x42), warm_morpho),
            ),
            (
                9_800,
                HYPEREVM_HYPERLEND_POOL,
                hyperlend_borrow_topics(HYPEREVM_TOKEN_USDC, hl_borrower),
            ),
            (
                9_900,
                HYPEREVM_HYPERLEND_POOL,
                hyperlend_borrow_topics(HYPEREVM_TOKEN_USDT0, hl_usdt0_borrower),
            ),
        ],
        morpho_markets: vec![
            (KHYPE_USDT0_MARKET, tba, tbs),
            (KHYPE_USDC_MARKET, tba, tbs),
        ],
        morpho_oracles: vec![
            (
                address!("0x5f5272eCaf3C9ef83697c7A0f560a8B8286108C7"),
                U256::from(64_510_000u128) * U256::from(10u64).pow(U256::from(18u64)),
            ),
            (
                address!("0x3939328B1Ca39683eF2C5EFBbEd14798F58c5283"),
                U256::from(64_510_000u128) * U256::from(10u64).pow(U256::from(18u64)),
            ),
        ],
        morpho_positions: vec![
            (
                KHYPE_USDT0_MARKET,
                hot_morpho,
                shares_for(10_000),
                khype_for_health_factor(10_000, 10_500),
            ),
            (
                KHYPE_USDT0_MARKET,
                warm_morpho,
                shares_for(20_000),
                khype_for_health_factor(20_000, 13_000),
            ),
            (
                KHYPE_USDT0_MARKET,
                healthy_morpho,
                shares_for(10_000),
                khype_for_health_factor(10_000, 20_000),
            ),
            (
                KHYPE_USDT0_MARKET,
                dust_morpho,
                shares_for(100),
                khype_for_health_factor(100, 10_500),
            ),
            (
                KHYPE_USDT0_MARKET,
                missed_morpho,
                shares_for(10_000),
                khype_for_health_factor(10_000, 10_100),
            ),
        ],
        hl_prices: vec![
            (HYPEREVM_TOKEN_USDT0, 100_000_000),
            (HYPEREVM_TOKEN_USDC, 100_000_000),
        ],
        hl_accounts: vec![(hl_borrower, U256::from(980_000_000_000_000_000u128))],
        hl_reserves: vec![
            (
                HYPEREVM_TOKEN_WHYPE,
                hl_borrower,
                U256::from(100u64) * wad_u256(),
                U256::ZERO,
                true,
            ),
            (
                HYPEREVM_TOKEN_USDC,
                hl_borrower,
                U256::ZERO,
                U256::from(3_000_000_000u64),
                false,
            ),
        ],
        log_requests: Arc::new(Mutex::new(Vec::new())),
        blocks_per_head_read: 0,
        served_heads: Arc::new(Mutex::new(Vec::new())),
    };
    // Unused borrowers are reachable only through the Morpho API mock below.
    let _ = (healthy_morpho, dust_morpho, no_debt_morpho);
    DiscoveryScenario {
        node,
        hl_borrower,
        hot_morpho,
        warm_morpho,
    }
}

fn discovery_config(api_url: Option<String>, log_rpc_url: String) -> IsolatedLiquidatorConfig {
    let mut cfg = load_example_config_for_replay();
    cfg.chains.retain(|c| c.chain == ChainId::HyperEvm);
    cfg.allowed_markets.retain(|m| m.chain == ChainId::HyperEvm);
    cfg.unwind_routes.retain(|r| r.chain == ChainId::HyperEvm);
    cfg.max_watched_borrowers = 2;
    cfg.borrower_discovery.morpho_api_url = api_url;
    cfg.borrower_discovery.log_rpc_urls = vec![log_rpc_url];
    cfg.borrower_discovery.log_lookback_blocks = 2_500;
    cfg.borrower_discovery.max_log_block_range = 1_000;
    cfg.borrower_discovery.max_concurrent_log_requests = 2;
    cfg.validate().expect("discovery config validates");
    cfg
}

async fn mount_fake_node(node: &FakeHyperEvmNode) -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(node.clone())
        .mount(&server)
        .await;
    server
}

/// Indexer end to end: Morpho API seed + chunked Borrow logs (one chunk failing every retry),
/// de-duplicated, verified at one pinned block, filtered by debt floor and health factor, tiered
/// and capped riskiest-first.
#[tokio::test]
async fn borrower_discovery_merges_api_and_logs_verifies_onchain_and_tiers_by_health_factor() {
    let sc = discovery_scenario();
    let node_server = mount_fake_node(&sc.node).await;

    let api = MockServer::start().await;
    let api_item = |market: B256, user: Address| serde_json::json!({"user": {"address": format!("{user:#x}")}, "market": {"marketId": format!("{market:#x}")}});
    Mock::given(method("POST"))
        .and(body_string_contains("\"chainIds\":[999]"))
        .and(body_string_contains(format!("{KHYPE_USDT0_MARKET:#x}")))
        .and(body_string_contains(format!("{KHYPE_USDC_MARKET:#x}")))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "data": {"marketPositions": {"items": [
                api_item(KHYPE_USDT0_MARKET, sc.hot_morpho),
                api_item(KHYPE_USDT0_MARKET, address!("0xa100000000000000000000000000000000000003")),
                api_item(KHYPE_USDT0_MARKET, address!("0xa100000000000000000000000000000000000004")),
                api_item(KHYPE_USDT0_MARKET, address!("0xa100000000000000000000000000000000000005")),
                // Not allowlisted: must never become a candidate even if the API returns it.
                api_item(B256::repeat_byte(0x42), sc.warm_morpho),
            ]}}
        })))
        .mount(&api)
        .await;

    let cfg = discovery_config(Some(format!("{}/graphql", api.uri())), node_server.uri());
    let client = mock_hyperevm_client(&node_server, MonotonicClock::new());
    let report = discover_hyperevm_borrowers(&client, &cfg)
        .await
        .expect("discovery succeeds even with one failing log chunk");

    assert_eq!(report.block_number, 10_000);
    assert_eq!(report.morpho_api_error, None);
    assert_eq!(
        report.morpho_api_candidates, 4,
        "hot, healthy, dust, no-debt"
    );
    // warm_morpho (Morpho log) + hl_borrower mapped to the 3 allowlisted USDC-debt HyperLend markets.
    assert_eq!(report.log_candidates, 4);
    assert_eq!(report.failed_log_ranges, vec![(8_501, 9_500)]);
    assert!(!report.is_complete());
    assert_eq!(report.below_min_debt, 1);
    assert_eq!(report.at_or_above_warm_health_factor, 1);
    assert_eq!(report.failed_borrower_reads, 0);

    // Riskiest first, capped at max_watched_borrowers = 2: HyperLend HF 0.98, Morpho HF ~1.05.
    assert_eq!(
        report.dropped_by_watch_cap, 1,
        "warm Morpho HF ~1.30 dropped by the cap"
    );
    let got: Vec<(LendingProtocol, B256, Address, BorrowerTier)> = report
        .borrowers
        .iter()
        .map(|b| {
            (
                b.watched.protocol,
                b.watched.market_id,
                b.watched.borrower,
                b.tier,
            )
        })
        .collect();
    assert_eq!(
        got,
        vec![
            (
                LendingProtocol::HyperLend,
                HL_WHYPE_USDC_MARKET,
                sc.hl_borrower,
                BorrowerTier::Hot
            ),
            (
                LendingProtocol::MorphoBlue,
                KHYPE_USDT0_MARKET,
                sc.hot_morpho,
                BorrowerTier::Hot
            ),
        ]
    );
    assert!(report.borrowers[0].health_factor_wad < U256::from(1_000_000_000_000_000_000u128));
    assert!(report.borrowers[1].debt_usd_e8 >= UsdE8::from_dollars(9_999));

    // Every eth_getLogs request respected the 1,000-block limit and the chunks tile the window.
    let mut ranges = sc.node.log_requests.lock().clone();
    ranges.sort();
    ranges.dedup();
    assert_eq!(
        ranges,
        vec![(7_501, 8_500), (8_501, 9_500), (9_501, 10_000)]
    );
    let attempts_on_failing = sc
        .node
        .log_requests
        .lock()
        .iter()
        .filter(|r| r.0 == 8_501)
        .count();
    assert_eq!(
        attempts_on_failing, 3,
        "failing chunk retried with backoff, bounded at 3 attempts"
    );

    // Merge into a fresh copy of the YAML config: explicit entries kept, duplicates skipped, capped.
    let mut merged = cfg.clone();
    merged.watched_borrowers = vec![WatchedBorrowerConfig {
        chain: ChainId::HyperEvm,
        protocol: LendingProtocol::MorphoBlue,
        market_id: KHYPE_USDT0_MARKET,
        borrower: sc.hot_morpho,
    }];
    let outcome = merged.merge_watched_borrowers(&report.watched_borrowers());
    assert_eq!(outcome.added, 1);
    assert_eq!(outcome.duplicates, 1);
    assert_eq!(merged.watched_borrowers.len(), 2);
    merged.validate().expect("merged config stays valid");
    let full = merged.merge_watched_borrowers(&[WatchedBorrowerConfig {
        chain: ChainId::HyperEvm,
        protocol: LendingProtocol::MorphoBlue,
        market_id: KHYPE_USDT0_MARKET,
        borrower: sc.warm_morpho,
    }]);
    assert_eq!(full.dropped_at_cap, 1);
    assert_eq!(merged.watched_borrowers.len(), 2);
}

/// The Morpho API is a retiring seed: when it fails, discovery says so and still returns every
/// borrower found in on-chain logs.
#[tokio::test]
async fn borrower_discovery_reports_morpho_api_failure_and_keeps_log_borrowers() {
    let mut sc = discovery_scenario();
    sc.node.failing_from_block = None;
    let node_server = mount_fake_node(&sc.node).await;
    let api = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "errors": [{"message": "Cannot query field \"marketPositions\" on type \"Query\"."}]
        })))
        .mount(&api)
        .await;

    let mut cfg = discovery_config(Some(api.uri()), node_server.uri());
    cfg.max_watched_borrowers = 10;
    let client = mock_hyperevm_client(&node_server, MonotonicClock::new());
    let report = discover_hyperevm_borrowers(&client, &cfg).await.unwrap();

    let api_err = report
        .morpho_api_error
        .as_deref()
        .expect("API failure is reported");
    assert!(api_err.contains("Cannot query field"), "{api_err}");
    assert!(report.failed_log_ranges.is_empty());
    assert!(!report.is_complete());
    let borrowers: Vec<Address> = report
        .borrowers
        .iter()
        .map(|b| b.watched.borrower)
        .collect();
    // From logs alone: HyperLend 0.98, the Morpho borrower in the now-healthy chunk (HF ~1.01),
    // hot Morpho (~1.05), warm Morpho (~1.30).
    assert_eq!(report.borrowers.len(), 4, "{borrowers:?}");
    assert_eq!(borrowers[0], sc.hl_borrower);
    assert_eq!(report.hot_count(), 3);
    assert_eq!(report.warm_count(), 1);
    assert_eq!(*borrowers.last().unwrap(), sc.warm_morpho);
}

/// Discovery takes long enough for the chain to move on: verification must read state at a
/// head fetched after the candidate scan (a pruning RPC may no longer serve the pre-scan head),
/// and many concurrent verification batches must still come back in order.
#[tokio::test]
async fn borrower_discovery_verifies_at_a_head_read_after_the_scan_and_keeps_batch_order() {
    let mut sc = discovery_scenario();
    sc.node.failing_from_block = None;
    sc.node.blocks_per_head_read = 37;
    let node_server = mount_fake_node(&sc.node).await;
    let mut cfg = discovery_config(None, node_server.uri());
    cfg.max_watched_borrowers = 10;
    cfg.borrower_discovery.multicall_batch_size = 2;
    cfg.validate().unwrap();
    let client = mock_hyperevm_client(&node_server, MonotonicClock::new());

    let report = discover_hyperevm_borrowers(&client, &cfg).await.unwrap();

    assert_eq!(*sc.node.served_heads.lock(), vec![10_000, 10_037]);
    assert_eq!(report.block_number, 10_037, "verified at the head read after the scan");
    // Log scan still covers the window ending at the pre-scan head.
    let mut ranges = sc.node.log_requests.lock().clone();
    ranges.sort();
    assert_eq!(ranges.first().unwrap().0, 7_501);
    assert_eq!(ranges.last().unwrap().1, 10_000);
    // Same verified set as a sequential run: HyperLend 0.98, Morpho ~1.01, ~1.05, ~1.30.
    let borrowers: Vec<Address> = report.borrowers.iter().map(|b| b.watched.borrower).collect();
    assert_eq!(borrowers.len(), 4, "{borrowers:?}");
    assert_eq!(borrowers[0], sc.hl_borrower);
    assert_eq!(*borrowers.last().unwrap(), sc.warm_morpho);
    assert!(report.candidates_verified > 0);
}

/// A provider that refuses a range as too large gets it split, never the same range again, and
/// no borrower in it is lost.
#[tokio::test]
async fn borrower_discovery_bisects_a_log_range_the_provider_refuses_as_too_large() {
    let mut sc = discovery_scenario();
    sc.node.failing_from_block = None;
    let node_server = mount_fake_node(&sc.node).await;
    let mut cfg = discovery_config(None, node_server.uri());
    cfg.max_watched_borrowers = 10;
    // One 2,500-block request against a node that serves at most 1,000 blocks per request.
    cfg.borrower_discovery.max_log_block_range = 2_500;
    cfg.validate().unwrap();
    let client = mock_hyperevm_client(&node_server, MonotonicClock::new());

    let report = discover_hyperevm_borrowers(&client, &cfg).await.unwrap();

    assert!(report.failed_log_ranges.is_empty(), "{:?}", report.failed_log_ranges);
    let requests = sc.node.log_requests.lock().clone();
    for range in [(7_501, 10_000), (7_501, 8_750), (8_751, 10_000)] {
        assert_eq!(
            requests.iter().filter(|r| **r == range).count(),
            1,
            "{range:?} refused as too large must be split, not retried as is: {requests:?}"
        );
    }
    let served: Vec<(u64, u64)> = requests.iter().copied().filter(|(lo, hi)| hi - lo < 1_000).collect();
    let mut served_sorted = served.clone();
    served_sorted.sort();
    assert_eq!(
        served_sorted,
        vec![(7_501, 8_125), (8_126, 8_750), (8_751, 9_375), (9_376, 10_000)]
    );
    // Both Morpho log borrowers and the HyperLend borrower are found.
    let borrowers: Vec<Address> = report.borrowers.iter().map(|b| b.watched.borrower).collect();
    assert_eq!(borrowers.len(), 4, "{borrowers:?}");
    assert!(borrowers.contains(&sc.warm_morpho) && borrowers.contains(&sc.hl_borrower));
}

/// A provider that has pruned the window answers every range with an error that names a
/// "block range" but is not a size limit. Smaller ranges of the same blocks fail the same way,
/// so each chunk is retried with backoff (bounded) and marked failed, never split.
#[tokio::test]
async fn borrower_discovery_does_not_split_a_pruned_log_range_and_bounds_its_retries() {
    let mut sc = discovery_scenario();
    sc.node.failing_from_block = None;
    sc.node.log_error = Some("pruned block range");
    let node_server = mount_fake_node(&sc.node).await;
    let mut cfg = discovery_config(None, node_server.uri());
    cfg.max_watched_borrowers = 10;
    cfg.validate().unwrap();
    let client = mock_hyperevm_client(&node_server, MonotonicClock::new());

    let report = discover_hyperevm_borrowers(&client, &cfg).await.unwrap();

    let chunks = vec![(7_501, 8_500), (8_501, 9_500), (9_501, 10_000)];
    assert_eq!(report.failed_log_ranges, chunks);
    assert!(!report.is_complete());
    assert_eq!(report.log_candidates, 0);
    let mut requests = sc.node.log_requests.lock().clone();
    requests.sort();
    let expected: Vec<(u64, u64)> = chunks.iter().flat_map(|c| [*c; 3]).collect();
    assert_eq!(
        requests, expected,
        "each chunk is tried 3 times (first try + 2 retries) and never split"
    );
}

/// A provider that refuses on result size at every span (here, every range at all) costs a
/// bounded number of requests: splits stop at the bisection budget, and the ranges given up on
/// still cover the whole window so the report says exactly which blocks are missing.
#[tokio::test]
async fn borrower_discovery_caps_splits_when_every_log_range_is_refused_as_too_large() {
    let mut sc = discovery_scenario();
    sc.node.failing_from_block = None;
    sc.node.head = 1_000_000;
    sc.node.log_error = Some("query returned more than 10000 results");
    let node_server = mount_fake_node(&sc.node).await;
    let mut cfg = discovery_config(None, node_server.uri());
    cfg.max_watched_borrowers = 10;
    // The shipped defaults: 8 chunks of 50,000 blocks.
    cfg.borrower_discovery.log_lookback_blocks = 400_000;
    cfg.borrower_discovery.max_log_block_range = 50_000;
    cfg.validate().unwrap();
    let client = mock_hyperevm_client(&node_server, MonotonicClock::new());

    let report = discover_hyperevm_borrowers(&client, &cfg).await.unwrap();

    // Splitting every chunk down to single blocks would be ~800,000 requests. The cap is 256
    // splits per scan: 8 chunks + 2 requests per split.
    let requests = sc.node.log_requests.lock().clone();
    assert!(requests.len() <= 8 + 2 * 256, "{} eth_getLogs requests", requests.len());
    let mut unique = requests.clone();
    unique.sort();
    unique.dedup();
    assert_eq!(unique.len(), requests.len(), "a range refused on size is never retried as is");

    let failed = &report.failed_log_ranges;
    assert!(failed.len() <= 8 + 256, "{} failed ranges", failed.len());
    assert!(!report.is_complete());
    // The failed ranges tile [600_001, 1_000_000]: no block is silently dropped.
    assert_eq!(failed.first().unwrap().0, 600_001);
    assert_eq!(failed.last().unwrap().1, 1_000_000);
    for pair in failed.windows(2) {
        assert_eq!(pair[1].0, pair[0].1 + 1, "gap or overlap between {:?} and {:?}", pair[0], pair[1]);
    }
}

/// One-shot live check against real HyperEVM and the Morpho API (read-only):
///
///   cargo test -p mm-defi-strategies --test isolated_liquidator_replay \
///     live_hyperevm_borrower_discovery -- --ignored --nocapture
///
/// Discovers risky borrowers for the shipped allowlist, merges them into the config, then runs one
/// real block-pinned poll + strategy pass over them. Prints a `watched_borrowers:` YAML block.
#[tokio::test]
#[ignore = "hits live HyperEVM RPC and the Morpho API"]
async fn live_hyperevm_borrower_discovery() {
    let mut cfg = parse_example_config_raw();
    cfg.allow_placeholder_executor = true; // read-only: no executor is ever called
    cfg.chains.retain(|c| c.chain == ChainId::HyperEvm);
    cfg.allowed_markets.retain(|m| m.chain == ChainId::HyperEvm);
    // Placeholder-pool routes (UBTC, wstHYPE) cannot be polled; keep the verified routes only.
    cfg.unwind_routes.retain(|r| {
        r.chain == ChainId::HyperEvm
            && r.hops.iter().all(|h| {
                [
                    HYPEREVM_POOL_KHYPE_WHYPE,
                    HYPEREVM_POOL_WHYPE_USDC,
                    HYPEREVM_POOL_USDC_USDT0,
                ]
                .contains(&h.pool)
            })
    });
    cfg.validate().unwrap();

    // Same public providers the shipped YAML lists (official RPC first, purroofgroup second).
    let providers: Vec<HttpProviderConfig> = cfg.chains[0]
        .http_urls
        .iter()
        .enumerate()
        .map(|(i, url)| HttpProviderConfig {
            id: i as u8,
            name: format!("hyperevm-{i}"),
            url: url.clone(),
        })
        .collect();
    let clock = MonotonicClock::new();
    let client =
        HedgedRpcClient::new(HedgedRpcConfig::new(ChainId::HyperEvm, providers), clock).unwrap();

    let started = std::time::Instant::now();
    let report = discover_hyperevm_borrowers(&client, &cfg)
        .await
        .expect("live discovery");
    println!(
        "block {} | {:.1}s | api candidates {} (error: {:?}) | log candidates {} over {} blocks, failed ranges {:?} | verified {} | below $500 {} | HF >= warm {} | failed reads {} | watched {} (hot {}, warm {}) | dropped by cap {}",
        report.block_number,
        started.elapsed().as_secs_f64(),
        report.morpho_api_candidates,
        report.morpho_api_error,
        report.log_candidates,
        report.log_blocks_scanned,
        report.failed_log_ranges,
        report.candidates_verified,
        report.below_min_debt,
        report.at_or_above_warm_health_factor,
        report.failed_borrower_reads,
        report.borrowers.len(),
        report.hot_count(),
        report.warm_count(),
        report.dropped_by_watch_cap,
    );
    println!("watched_borrowers:");
    for b in &report.borrowers {
        println!(
            "  - {{ chain: HyperEvm, protocol: {}, market_id: \"{:#x}\", borrower: \"{:#x}\" }}  # {:?} HF {:.4} debt ${:.0}",
            serde_json::to_value(b.watched.protocol)
                .unwrap()
                .as_str()
                .unwrap(),
            b.watched.market_id,
            b.watched.borrower,
            b.tier,
            b.health_factor_wad.to::<u128>() as f64 / 1e18,
            b.debt_usd_e8.0 as f64 / 1e8,
        );
    }
    assert!(
        !report.borrowers.is_empty(),
        "expected live risky HyperEVM borrowers"
    );

    // End to end: merge, poll the discovered borrowers at a real pinned block, evaluate.
    let merge = cfg.merge_watched_borrowers(&report.watched_borrowers());
    cfg.validate().unwrap();
    let events = fetch_live_snapshot_events(&client, &cfg, &clock)
        .await
        .expect("live poll of discovered borrowers");
    let mut strat = IsolatedLiquidatorStrategy::new(cfg.clone()).unwrap();
    let mut intents = Vec::new();
    for ev in &events {
        strat.on_event(ev, &mut intents);
    }
    println!(
        "merged {} borrowers ({:?}); live poll at block {} -> {} intents, stats {:?}",
        cfg.watched_borrowers.len(),
        merge,
        events[0].block_number,
        intents.len(),
        strat.stats()
    );
    assert_eq!(strat.stats().failed_borrower_reads, 0);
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
