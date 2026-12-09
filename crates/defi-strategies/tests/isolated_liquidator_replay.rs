use std::path::PathBuf;
use std::sync::Arc;

use alloy_primitives::{Bytes, U256, aliases::I24};
use alloy_sol_types::SolCall;
use mm_core::MonotonicClock;
use mm_defi_core::{
    ChainId, DefiExecutor, DefiIntent, DefiRiskGuard, DefiRiskLimits, DefiStrategy,
    GuardedDefiExecutor, TxStatus, UsdE8,
};
use mm_defi_evm::protocols::lending::{
    HYPEREVM_POOL_KHYPE_WHYPE, HYPEREVM_POOL_WHYPE_USDC, HYPEREVM_SMALL_BLOCK_GAS_CAP,
    HYPEREVM_TOKEN_WHYPE, IFlashLiquidator, IHyperLendOracle,
};
use mm_defi_evm::{IAlgebraPool, IMulticall3, IUniswapV3Pool};
use mm_defi_replay::{
    PaperShadowExecutor, ReplayStressConfig, read_fixture_events, run_replay_with_delays,
};
use mm_defi_rpc::{HedgedRpcClient, HedgedRpcConfig, HttpProviderConfig};
use mm_defi_strategies::isolated_liquidator::{
    IsolatedLiquidatorConfig, IsolatedLiquidatorStrategy, fetch_live_snapshot_events,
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

fn load_example_config() -> IsolatedLiquidatorConfig {
    let raw = std::fs::read_to_string(example_config_path())
        .expect("example YAML config must exist");
    let cfg: IsolatedLiquidatorConfig =
        serde_yaml::from_str(&raw).expect("example YAML config must parse");
    cfg.validate().expect("example YAML config must validate");
    cfg
}

#[test]
fn example_yaml_config_loads_validates_and_builds_via_registry() {
    let meta_list = list_strategies();
    assert!(
        meta_list.iter().any(|m| m.id == "isolated_liquidator"),
        "isolated_liquidator must be registered in StrategyId::ALL"
    );

    let path = example_config_path();
    let strat = build_strategy("isolated_liquidator", Some(&path))
        .expect("example YAML config must build isolated_liquidator cleanly");
    assert_eq!(strat.id(), "isolated_liquidator");
    assert_eq!(
        strat.required_chains(),
        &[ChainId::HyperEvm, ChainId::Monad]
    );
    assert!(
        !strat.state_read_specs(ChainId::HyperEvm).is_empty(),
        "HyperEVM Multicall3 state_read_specs must be populated"
    );
    assert!(
        !strat.state_read_specs(ChainId::Monad).is_empty(),
        "Monad Multicall3 state_read_specs must be populated"
    );

    // HyperEVM max_gas_limit > 1.8M MUST fail config validation loudly.
    let mut bad_cfg = load_example_config();
    bad_cfg.chains[0].max_gas_limit = HYPEREVM_SMALL_BLOCK_GAS_CAP + 1;
    assert!(IsolatedLiquidatorStrategy::new(bad_cfg).is_err());
}

#[test]
fn replay_fixture_captures_all_winning_liquidations_and_rejects_every_adversarial_trap() {
    let cfg = load_example_config();
    let mut strat = IsolatedLiquidatorStrategy::new(cfg).unwrap();
    let events = read_fixture_events(&fixture_path()).expect("replay JSONL fixture must load");
    assert_eq!(
        events.len(),
        100,
        "fixture should contain 100 real consecutive HyperEVM + Monad block events"
    );

    let mut emitted: Vec<DefiIntent> = Vec::new();
    for ev in &events {
        strat.on_event(ev, &mut emitted);
    }

    // Exactly 4 winning opportunities captured:
    // 1. HyperEVM Morpho kHYPE/USDT0 3-hop unwind (calibrated to blk 51257130)
    // 2. HyperEVM HyperLend UBTC/USDC (real blk 53088147)
    // 3. HyperEVM HyperLend WHYPE/USDC (real blk 53088595)
    // 4. Monad Euler v2 Reverse Dutch Auction eWETH-3/ewstETH-2
    assert_eq!(
        emitted.len(),
        4,
        "expected exactly 4 profitable intents, got {} (stats: {:?})",
        emitted.len(),
        strat.stats()
    );

    // Every single adversarial trap MUST be rejected for its exact named reason.
    let st = strat.stats();
    assert_eq!(st.intents_emitted, 4);
    assert_eq!(st.rejected_bad_debt_or_unprofitable, 1);
    assert_eq!(st.rejected_dust_below_floor, 1);
    assert_eq!(st.rejected_unlisted, 1);
    assert_eq!(st.rejected_gas_limit_cap, 1);
    assert_eq!(st.rejected_gas_share_exceeded, 1);
    assert_eq!(st.rejected_healthy, 1);
    assert_eq!(st.rejected_euler_disabled, 1);
    assert_eq!(st.rejected_parse_error, 0);

    // Verify Intent 0: HyperEVM Morpho kHYPE/USDT0 3-hop unwind
    let DefiIntent::EvmTx(morpho_tx) = &emitted[0] else {
        panic!("expected EvmTx");
    };
    assert_eq!(morpho_tx.chain, ChainId::HyperEvm);
    assert!(morpho_tx.gas_limit <= HYPEREVM_SMALL_BLOCK_GAS_CAP);
    assert_eq!(morpho_tx.max_valid_block, morpho_tx.target_block + 1);
    assert!(morpho_tx.min_out_guard.is_some());
    assert!(!morpho_tx.is_inventory_expanding);
    let morpho_call =
        IFlashLiquidator::executeMorphoLiquidationCall::abi_decode(&morpho_tx.calldata)
            .expect("valid executeMorphoLiquidation ABI calldata");
    assert_eq!(morpho_call.params.swapPath.len(), 3);
    assert_eq!(morpho_call.params.swapPath[0].pool, HYPEREVM_POOL_KHYPE_WHYPE);
    assert_eq!(morpho_call.params.swapPath[1].pool, HYPEREVM_POOL_WHYPE_USDC);
    assert!(
        morpho_tx.expected_gross_profit_usd_e8 > UsdE8::from_dollars(10_000),
        "kHYPE/USDT0 3-hop gross profit should exceed $10k (got {})",
        morpho_tx.expected_gross_profit_usd_e8
    );

    // Verify Intent 1: HyperEVM HyperLend UBTC/USDC (4 bps flash fee, 2000 bps bonus)
    let DefiIntent::EvmTx(hl_ubtc) = &emitted[1] else {
        panic!("expected EvmTx");
    };
    assert_eq!(hl_ubtc.chain, ChainId::HyperEvm);
    assert!(hl_ubtc.gas_limit <= HYPEREVM_SMALL_BLOCK_GAS_CAP);
    assert!(hl_ubtc.estimated_flash_fee_usd_e8.0 > 0);
    let hl_call =
        IFlashLiquidator::executeHyperLendLiquidationCall::abi_decode(&hl_ubtc.calldata)
            .expect("valid executeHyperLendLiquidation ABI calldata");
    assert_eq!(hl_call.params.swapPath.len(), 1);
    assert!(hl_ubtc.expected_gross_profit_usd_e8 > UsdE8::from_dollars(400));

    // Verify Intent 2: HyperEVM HyperLend WHYPE/USDC (1000 bps bonus)
    let DefiIntent::EvmTx(hl_whype) = &emitted[2] else {
        panic!("expected EvmTx");
    };
    assert_eq!(hl_whype.chain, ChainId::HyperEvm);
    assert!(hl_whype.expected_gross_profit_usd_e8 > UsdE8::from_dollars(100));

    // Verify Intent 3: Monad Euler v2 Reverse Dutch Auction (survives +2 block delay!)
    let DefiIntent::EvmTx(euler_tx) = &emitted[3] else {
        panic!("expected EvmTx");
    };
    assert_eq!(euler_tx.chain, ChainId::Monad);
    assert_eq!(euler_tx.max_valid_block, euler_tx.target_block + 3);
    let euler_call =
        IFlashLiquidator::executeEulerLiquidationCall::abi_decode(&euler_tx.calldata)
            .expect("valid executeEulerLiquidation ABI calldata");
    assert_eq!(euler_call.params.swapPath.len(), 1);
    assert!(euler_tx.expected_gross_profit_usd_e8 > UsdE8::from_dollars(150));

    // Universal invariant across ALL emitted intents: gas <= 15% of net profit & min_out_guard present.
    for intent in &emitted {
        let DefiIntent::EvmTx(tx) = intent else {
            panic!("expected EvmTx");
        };
        let net = tx.expected_gross_profit_usd_e8.0
            - tx.estimated_flash_fee_usd_e8.0
            - tx.estimated_gas_cost_usd_e8.0;
        assert!(net > 0);
        assert!(
            tx.estimated_gas_cost_usd_e8.0 * 100 <= net * 15,
            "gas {} must be <= 15% of net {}",
            tx.estimated_gas_cost_usd_e8,
            UsdE8(net)
        );
        assert!(tx.min_out_guard.is_some());
    }
}

#[tokio::test]
async fn replay_with_delays_0_1_2_5_and_guarded_paper_shadow_executor() {
    let cfg = load_example_config();
    let events = read_fixture_events(&fixture_path()).expect("fixture loads");

    // Configure risk limits sized for historical blk 51257130 flash-loan notional ($145k)
    // while keeping strict gas cap ($25/tx, 1.8M gas limit) and profit floors intact.
    let limits = DefiRiskLimits {
        max_tx_notional_usd_e8: 25_000_000_000_000, // $250,000 atomic flash-loan cap
        max_gas_usd_per_tx_e8: 2_500_000_000,       // $25.00 max gas per tx
        max_gas_limit: HYPEREVM_SMALL_BLOCK_GAS_CAP,
        min_net_profit_usd_e8: 500_000_000,         // $5.00 min net profit
        min_net_profit_bps: 15,
        min_healthy_ws_providers: 1,
        max_txs_per_window: 10,
        ..DefiRiskLimits::default()
    };

    let stress = ReplayStressConfig {
        gas_multiplier_bps: 10_000,
        profit_decay_per_delay_bps: 0,
        fallback_step_ns: 500_000_000,
        risk_limits: limits.clone(),
    };

    let mut strat = IsolatedLiquidatorStrategy::new(cfg.clone()).unwrap();
    let report = run_replay_with_delays(&mut strat, &events, &[0, 1, 2, 5], &stress)
        .expect("replay across delays 0/1/2/5 must succeed");
    assert_eq!(report.strategy_id, "isolated_liquidator");
    assert_eq!(report.runs.len(), 4);

    for r in &report.runs {
        eprintln!(
            "REPLAY delay=+{} accepted={}/{} rejected={} gross={} cost={} net={} p50={}ns p99={}ns max={}ns breakdown={:?}",
            r.delay_steps,
            r.risk_accepted,
            r.intents_emitted,
            r.risk_rejected,
            r.gross_profit_usd_e8,
            r.gas_and_fee_cost_usd_e8,
            r.net_profit_usd_e8,
            r.decision_latency_p50_ns,
            r.decision_latency_p99_ns,
            r.decision_latency_max_ns,
            r.reject_breakdown,
        );
    }

    // +0 and +1: all 4 intents (3 HyperEVM + 1 Monad Euler v2) accepted!
    assert_eq!(report.runs[0].risk_accepted, 4);
    assert_eq!(report.runs[0].risk_rejected, 0);
    assert!(report.runs[0].net_profit_usd_e8 > UsdE8::from_dollars(15_000));

    assert_eq!(report.runs[1].risk_accepted, 4);
    assert_eq!(report.runs[1].risk_rejected, 0);
    // Delayed execution reflects actual tape base_fee changes (never fabricates higher profit).
    assert!(report.runs[1].net_profit_usd_e8 <= report.runs[0].net_profit_usd_e8);
    assert!(report.runs[1].net_profit_usd_e8 > UsdE8::from_dollars(15_000));

    // +2: HyperEVM 1-block atomic races expire (3 rejected), Monad Euler v2 Reverse Dutch survives (1 accepted)!
    assert_eq!(report.runs[2].risk_accepted, 1);
    assert_eq!(report.runs[2].risk_rejected, 3);
    assert_eq!(
        report.runs[2].reject_breakdown.get("gate2_block_expired").copied(),
        Some(3)
    );
    assert!(report.runs[2].net_profit_usd_e8 > UsdE8::from_dollars(150));

    // +5: all 4 intents rejected (2 hit Gate 2 block expiry, 2 hit Gate 9b pending-nonce lockout)
    assert_eq!(report.runs[3].risk_accepted, 0);
    assert_eq!(report.runs[3].risk_rejected, 4);
    assert_eq!(
        report.runs[3].reject_breakdown.get("gate2_block_expired").copied(),
        Some(2)
    );
    assert_eq!(
        report.runs[3].reject_breakdown.get("gate9_nonce_lockout").copied(),
        Some(2)
    );

    // Now drive every emitted intent through `GuardedDefiExecutor<PaperShadowExecutor>` end-to-end!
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
    let cfg = load_example_config();
    let base_events = read_fixture_events(&fixture_path()).expect("fixture loads");

    // Expand the 100-block real captured fixture to 1,000 events (10x replay cycles with
    // advancing blocks) to obtain a statistically stable p99 hot-path latency measurement.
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
    let stress = ReplayStressConfig {
        risk_limits: DefiRiskLimits {
            max_tx_notional_usd_e8: 25_000_000_000_000,
            max_gas_usd_per_tx_e8: 2_500_000_000,
            max_gas_limit: HYPEREVM_SMALL_BLOCK_GAS_CAP,
            min_net_profit_usd_e8: 500_000_000,
            max_txs_per_window: 500,
            ..DefiRiskLimits::default()
        },
        ..ReplayStressConfig::default()
    };
    let report = run_replay_with_delays(&mut strat, &stream, &[0], &stress).unwrap();
    let run = &report.runs[0];
    eprintln!(
        "LATENCY BENCH (N={} events): p50={}ns p95={}ns p99={}ns max={}ns",
        run.events_processed,
        run.decision_latency_p50_ns,
        run.decision_latency_p95_ns,
        run.decision_latency_p99_ns,
        run.decision_latency_max_ns
    );
    // Release builds must hold strict p99 < 50 us (measured ~4 us); unoptimized debug builds
    // run software U512 division without inlining (~53-80 us p99) so allow 250 us debug headroom.
    #[cfg(not(debug_assertions))]
    const P99_BUDGET_NS: u64 = 50_000;
    #[cfg(debug_assertions)]
    const P99_BUDGET_NS: u64 = 250_000;

    assert!(
        run.decision_latency_p50_ns < 5_000,
        "hot-path p50 decision latency {}ns exceeded 5,000ns (5 us) budget!",
        run.decision_latency_p50_ns
    );
    assert!(
        run.decision_latency_p99_ns < P99_BUDGET_NS,
        "hot-path p99 decision latency {}ns exceeded {}ns budget!",
        run.decision_latency_p99_ns,
        P99_BUDGET_NS
    );
}

#[tokio::test]
async fn fetch_live_snapshot_events_decodes_multicall3_algebra_univ3_and_oracle_over_http() {
    // Trim config to 1 chain + 2 pools + 1 market so Multicall3 response vector matches 1-to-1.
    let mut cfg = load_example_config();
    cfg.chains.retain(|c| c.chain == ChainId::HyperEvm);
    cfg.allowed_markets.truncate(1); // kHYPE/USDT0 Morpho
    cfg.unwind_routes.truncate(1);
    cfg.unwind_routes[0].hops.truncate(2); // Algebra kHYPE/WHYPE + UniV3 WHYPE/USDC

    let strat_preview = IsolatedLiquidatorStrategy::new(cfg.clone()).unwrap();
    let specs = strat_preview.state_read_specs(ChainId::HyperEvm);
    // Expected calls:
    // 0: Algebra kHYPE/WHYPE globalState()
    // 1: Algebra kHYPE/WHYPE liquidity()
    // 2: UniV3 WHYPE/USDC slot0()
    // 3: UniV3 WHYPE/USDC liquidity()
    // 4: Oracle kHYPE
    // 5: Oracle USDT0
    // 6: Oracle WHYPE (native_price_oracle_token)
    // 7: Morpho market(kHYPE/USDT0)
    assert_eq!(specs.len(), 8);

    let ret_tuple = vec![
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
        IMulticall3::Result {
            success: true,
            returnData: Bytes::from(IAlgebraPool::liquidityCall::abi_encode_returns(
                &0x1113c736fdb540b5e92bf9u128,
            )),
        },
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
        IMulticall3::Result {
            success: true,
            returnData: Bytes::from(IUniswapV3Pool::liquidityCall::abi_encode_returns(
                &0x6c3474c37e3170e1u128,
            )),
        },
        IMulticall3::Result {
            success: true,
            returnData: Bytes::from(IHyperLendOracle::getAssetPriceCall::abi_encode_returns(
                &U256::from(6_451_258_128u64),
            )),
        },
        IMulticall3::Result {
            success: true,
            returnData: Bytes::from(IHyperLendOracle::getAssetPriceCall::abi_encode_returns(
                &U256::from(99_921_000u64),
            )),
        },
        IMulticall3::Result {
            success: true,
            returnData: Bytes::from(IHyperLendOracle::getAssetPriceCall::abi_encode_returns(
                &U256::from(6_266_225_269u64),
            )),
        },
        IMulticall3::Result {
            success: true,
            returnData: Bytes::from_static(&[0u8; 192]),
        },
    ];
    let encoded_mc = IMulticall3::aggregate3Call::abi_encode_returns(&ret_tuple);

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

    Mock::given(method("POST"))
        .and(body_string_contains("eth_call"))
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
        .expect("fetch_live_snapshot_events must succeed against Multicall3 RPC");
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].block_number, 53_439_683);
    assert_eq!(events[1].chain, ChainId::HyperEvm);

    // Feed fetched events directly into IsolatedLiquidatorStrategy and verify pool + oracle ingestion.
    let mut strat = IsolatedLiquidatorStrategy::new(cfg).unwrap();
    let mut intents = Vec::new();
    for ev in &events {
        strat.on_event(ev, &mut intents);
    }
    assert_eq!(strat.stats().events_processed, 2);
    assert!(intents.is_empty());

    // Confirm WHYPE oracle & both pools decoded cleanly in the StateBatch event.
    let mm_defi_core::DefiPayload::StateBatch { updates } = &events[1].payload else {
        panic!("expected StateBatch");
    };
    assert!(updates.iter().any(|u| matches!(
        u,
        mm_defi_core::StateUpdate::OraclePrice { asset, price_e8, .. }
            if *asset == HYPEREVM_TOKEN_WHYPE && *price_e8 == 6_266_225_269
    )));
    assert!(updates.iter().any(|u| matches!(
        u,
        mm_defi_core::StateUpdate::UniV3Slot0 { pool, fee_ppm, .. }
            if *pool == HYPEREVM_POOL_KHYPE_WHYPE && *fee_ppm == 100
    )));
    assert!(updates.iter().any(|u| matches!(
        u,
        mm_defi_core::StateUpdate::UniV3Slot0 { pool, fee_ppm, .. }
            if *pool == HYPEREVM_POOL_WHYPE_USDC && *fee_ppm == 500
    )));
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
