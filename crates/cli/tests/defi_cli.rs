use std::path::PathBuf;
use std::process::Command;

use alloy_primitives::B256;
use mm_core::EventTimings;
use mm_defi_core::{ChainId, DefiEvent, DefiPayload, Wei};
use mm_defi_replay::{DefiArchiveHeader, DefiTickWriter};

fn mm_bin() -> &'static str {
    env!("CARGO_BIN_EXE_mm")
}

fn workspace_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("crates dir")
        .parent()
        .expect("workspace root")
        .to_path_buf()
}

/// Parses the `+0` delay row from `mm defi replay` stdout and returns `(emitted, passed, rejected)`.
fn parse_delay_zero_counts(stdout: &str) -> (u64, u64, u64) {
    for line in stdout.lines() {
        let trimmed = line.trim_start();
        if trimmed.starts_with("+0") {
            let cols: Vec<&str> = trimmed.split_whitespace().collect();
            assert!(
                cols.len() >= 4,
                "unexpected replay table row format: '{line}'\nfull stdout:\n{stdout}"
            );
            let emitted: u64 = cols[1].parse().expect("emitted u64");
            let passed: u64 = cols[2].parse().expect("passed u64");
            let rejected: u64 = cols[3].parse().expect("rejected u64");
            return (emitted, passed, rejected);
        }
    }
    panic!("missing '+0' delay row in replay stdout:\n{stdout}");
}

#[test]
fn defi_cli_list_registers_all_five_strategies() {
    let out = Command::new(mm_bin())
        .args(["defi", "list"])
        .output()
        .expect("spawn mm defi list");
    assert!(
        out.status.success(),
        "mm defi list failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    for expected in [
        "dln_evm_filler",
        "erc4626_yield_arb",
        "hip3_cross_dex",
        "isolated_liquidator",
        "noop_smoke",
    ] {
        assert!(
            stdout.contains(expected),
            "expected strategy '{expected}' in `mm defi list` output:\n{stdout}"
        );
    }
}

#[test]
fn defi_cli_replay_passes_across_all_four_shipped_configs_risk_yamls_and_fixtures() {
    let root = workspace_root();
    let cases = [
        (
            "isolated_liquidator",
            "config/defi_isolated_liquidator.example.yaml",
            "config/defi_risk_isolated_liquidator.example.yaml",
            "crates/defi-strategies/tests/fixtures/isolated_liquidator_replay.jsonl",
        ),
        (
            "hip3_cross_dex",
            "config/defi_hip3_cross_dex.example.yaml",
            "config/defi_risk_hip3_cross_dex.example.yaml",
            "crates/defi-strategies/tests/fixtures/hip3_cross_dex_replay.jsonl",
        ),
        (
            "erc4626_yield_arb",
            "config/defi_erc4626_yield_arb.example.yaml",
            "config/defi_risk_erc4626_yield_arb.example.yaml",
            "crates/defi-strategies/tests/fixtures/erc4626_yield_arb_replay.jsonl",
        ),
        (
            "dln_evm_filler",
            "config/defi_dln_evm_filler.example.yaml",
            "config/defi_risk_dln_evm_filler.example.yaml",
            "crates/defi-strategies/tests/fixtures/dln_evm_filler_replay.jsonl",
        ),
    ];

    for (strategy, cfg_rel, risk_rel, fixture_rel) in cases {
        let cfg_path = root.join(cfg_rel);
        let risk_path = root.join(risk_rel);
        let fixture_path = root.join(fixture_rel);

        let out = Command::new(mm_bin())
            .args([
                "defi",
                "replay",
                "--strategy",
                strategy,
                "--config",
                cfg_path.to_str().unwrap(),
                "--risk-config",
                risk_path.to_str().unwrap(),
                "--input",
                fixture_path.to_str().unwrap(),
                "--delays",
                "0,1,2,5",
            ])
            .output()
            .unwrap_or_else(|e| panic!("failed to spawn mm defi replay for {strategy}: {e}"));

        let stdout = String::from_utf8_lossy(&out.stdout);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            out.status.success(),
            "mm defi replay failed for {strategy}:\nstdout:\n{stdout}\nstderr:\n{stderr}"
        );
        assert!(
            stdout.contains(&format!("strategy={strategy}")),
            "missing strategy banner for {strategy}:\n{stdout}"
        );
        assert!(
            stdout.contains("risk_config="),
            "expected active risk_config printed for {strategy}:\n{stdout}"
        );

        let (emitted, passed, _rejected) = parse_delay_zero_counts(&stdout);
        assert!(
            emitted > 0 && passed > 0,
            "expected non-zero emitted & passed intents at +0 delay for {strategy}, got emitted={emitted} passed={passed}\nstdout:\n{stdout}"
        );
    }
}

#[test]
fn defi_cli_smoke_replay_and_shadow_dry_run_end_to_end() {
    let tmp = std::env::temp_dir().join(format!("mm_defi_cli_smoke_{}", std::process::id()));
    std::fs::create_dir_all(&tmp).unwrap();
    let fixture = tmp.join("smoke.defitick.zst");
    let cfg_path = tmp.join("smoke.yaml");
    std::fs::write(
        &cfg_path,
        "chain: HyperEvm\nemit_smoke_intent: true\nmax_valid_blocks_ahead: 1\n",
    )
    .unwrap();

    let header = DefiArchiveHeader::new(vec![999], "cli e2e test");
    let mut writer = DefiTickWriter::create(&fixture, &header, 3).unwrap();
    for bn in 100u64..106 {
        let mono = (bn - 99) * 1_000_000_000;
        writer
            .write_event(&DefiEvent {
                chain: ChainId::HyperEvm,
                block_number: bn,
                block_hash: B256::repeat_byte(bn as u8),
                block_timestamp_s: 1_700_000_000 + bn,
                base_fee_wei: Wei::from_gwei(2),
                timings: EventTimings::from_wire(
                    mono,
                    (1_700_000_000 + bn) as i64 * 1_000_000_000,
                    0,
                ),
                payload: DefiPayload::NewHead {
                    parent_hash: B256::repeat_byte((bn - 1) as u8),
                    gas_used: 500_000,
                    gas_limit: 2_000_000,
                },
            })
            .unwrap();
    }
    writer.finish().unwrap();

    // Replay without --risk-config uses DefiRiskLimits::default() and prints it clearly
    let replay_out = Command::new(mm_bin())
        .args([
            "defi",
            "replay",
            "--strategy",
            "noop_smoke",
            "--config",
            cfg_path.to_str().unwrap(),
            "--input",
            fixture.to_str().unwrap(),
            "--delays",
            "0,1,2,5",
            "--gas-mult-bps",
            "20000",
        ])
        .output()
        .expect("spawn mm defi replay");
    assert!(
        replay_out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&replay_out.stderr)
    );
    let replay_stdout = String::from_utf8_lossy(&replay_out.stdout);
    assert!(replay_stdout.contains("strategy=noop_smoke"));
    assert!(replay_stdout.contains("risk_config=default"));
    assert!(replay_stdout.contains("+0"));
    assert!(replay_stdout.contains("+5"));
    assert!(replay_stdout.contains("gate2_block_expired"));

    // Shadow dry-run succeeds cleanly with zero private keys
    let shadow_out = Command::new(mm_bin())
        .args([
            "defi",
            "shadow",
            "--strategy",
            "isolated_liquidator",
            "--config",
            workspace_root()
                .join("config/defi_isolated_liquidator.example.yaml")
                .to_str()
                .unwrap(),
            "--dry-run",
            "--seconds",
            "1",
        ])
        .output()
        .expect("spawn mm defi shadow --dry-run");
    assert!(
        shadow_out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&shadow_out.stderr)
    );
    let shadow_stdout = String::from_utf8_lossy(&shadow_out.stdout);
    assert!(shadow_stdout.contains("Shadow dry-run OK"));

    let _ = std::fs::remove_dir_all(&tmp);
}

#[test]
fn defi_cli_live_run_enforces_all_safety_gates_before_connecting() {
    let root = workspace_root();
    let tmp = std::env::temp_dir().join(format!("mm_defi_cli_run_gates_{}", std::process::id()));
    std::fs::create_dir_all(&tmp).unwrap();

    let risk_ok = root.join("config/defi_risk.example.yaml");
    let smoke_cfg = tmp.join("smoke.yaml");
    std::fs::write(&smoke_cfg, "chain: HyperEvm\nemit_smoke_intent: false\n").unwrap();

    // (a) Missing `--i-accept-live-risk` -> MUST fail loudly
    let no_opt_in = Command::new(mm_bin())
        .args([
            "defi",
            "run",
            "--strategy",
            "noop_smoke",
            "--config",
            smoke_cfg.to_str().unwrap(),
            "--risk-config",
            risk_ok.to_str().unwrap(),
        ])
        .output()
        .expect("spawn mm defi run without opt-in");
    assert!(!no_opt_in.status.success());
    let stderr = String::from_utf8_lossy(&no_opt_in.stderr);
    assert!(
        stderr.contains("--i-accept-live-risk"),
        "expected --i-accept-live-risk refusal, got: {stderr}"
    );

    // (b) Missing mandatory `--risk-config` -> clap MUST exit non-zero loudly
    let no_risk = Command::new(mm_bin())
        .args([
            "defi",
            "run",
            "--strategy",
            "noop_smoke",
            "--config",
            smoke_cfg.to_str().unwrap(),
            "--i-accept-live-risk",
        ])
        .output()
        .expect("spawn mm defi run without --risk-config");
    assert!(!no_risk.status.success());
    let stderr = String::from_utf8_lossy(&no_risk.stderr);
    assert!(
        stderr.contains("--risk-config"),
        "expected missing --risk-config error, got: {stderr}"
    );

    // (c) Missing env-var private key -> MUST fail loudly naming the env var
    let missing_key = Command::new(mm_bin())
        .args([
            "defi",
            "run",
            "--strategy",
            "noop_smoke",
            "--config",
            smoke_cfg.to_str().unwrap(),
            "--risk-config",
            risk_ok.to_str().unwrap(),
            "--signer-key-env",
            "MM_DEFI_CLI_TEST_MISSING_KEY_999",
            "--i-accept-live-risk",
        ])
        .env_remove("MM_DEFI_CLI_TEST_MISSING_KEY_999")
        .output()
        .expect("spawn mm defi run with missing key");
    assert!(!missing_key.status.success());
    let stderr = String::from_utf8_lossy(&missing_key.stderr);
    assert!(
        stderr.contains("MM_DEFI_CLI_TEST_MISSING_KEY_999"),
        "expected missing env var name in stderr, got: {stderr}"
    );

    // (d) `max_daily_loss_e8 > $40.00` without `--allow-loss-cap-above-40` -> MUST fail loudly
    let risk_raw = std::fs::read_to_string(&risk_ok).unwrap();
    let risk_high_loss = tmp.join("risk_high_loss.yaml");
    std::fs::write(
        &risk_high_loss,
        risk_raw.replace("max_daily_loss_e8: 3500000000", "max_daily_loss_e8: 5000000000"),
    )
    .unwrap();
    let high_loss = Command::new(mm_bin())
        .args([
            "defi",
            "run",
            "--strategy",
            "noop_smoke",
            "--config",
            smoke_cfg.to_str().unwrap(),
            "--risk-config",
            risk_high_loss.to_str().unwrap(),
            "--i-accept-live-risk",
        ])
        .output()
        .expect("spawn mm defi run with loss cap > $40");
    assert!(!high_loss.status.success());
    let stderr = String::from_utf8_lossy(&high_loss.stderr);
    assert!(
        stderr.contains("allow-loss-cap-above-40"),
        "expected $40 loss cap refusal in stderr, got: {stderr}"
    );

    // (e1) Placeholder executor contract in `isolated_liquidator` -> MUST fail loudly BEFORE RPC/keys
    let liq_placeholder = Command::new(mm_bin())
        .args([
            "defi",
            "run",
            "--strategy",
            "isolated_liquidator",
            "--config",
            root.join("config/defi_isolated_liquidator.example.yaml")
                .to_str()
                .unwrap(),
            "--risk-config",
            root.join("config/defi_risk_isolated_liquidator.example.yaml")
                .to_str()
                .unwrap(),
            "--i-accept-live-risk",
        ])
        .output()
        .expect("spawn mm defi run with placeholder liquidator executor");
    assert!(!liq_placeholder.status.success());
    let stderr = String::from_utf8_lossy(&liq_placeholder.stderr);
    assert!(
        stderr.to_ascii_lowercase().contains("placeholder"),
        "expected placeholder executor refusal in stderr, got: {stderr}"
    );

    // (e2) Placeholder main/slot wallets in `erc4626_yield_arb` -> MUST fail loudly BEFORE RPC/keys
    let erc_placeholder = Command::new(mm_bin())
        .args([
            "defi",
            "run",
            "--strategy",
            "erc4626_yield_arb",
            "--config",
            root.join("config/defi_erc4626_yield_arb.example.yaml")
                .to_str()
                .unwrap(),
            "--risk-config",
            root.join("config/defi_risk_erc4626_yield_arb.example.yaml")
                .to_str()
                .unwrap(),
            "--i-accept-live-risk",
        ])
        .output()
        .expect("spawn mm defi run with placeholder erc4626 wallets");
    assert!(!erc_placeholder.status.success());
    let stderr = String::from_utf8_lossy(&erc_placeholder.stderr);
    assert!(
        stderr.to_ascii_lowercase().contains("placeholder"),
        "expected placeholder wallet refusal for erc4626_yield_arb, got: {stderr}"
    );

    // (e3) C-B safety gate: `mm defi run --strategy dln_evm_filler` MUST be refused loudly at startup
    //      until real per-chain finalized/safe WS+HTTP head & CreatedOrder log feeds replace stats-API poller!
    let dln_live_refused = Command::new(mm_bin())
        .args([
            "defi",
            "run",
            "--strategy",
            "dln_evm_filler",
            "--config",
            root.join("config/defi_dln_evm_filler.example.yaml")
                .to_str()
                .unwrap(),
            "--risk-config",
            root.join("config/defi_risk_dln_evm_filler.example.yaml")
                .to_str()
                .unwrap(),
            "--i-accept-live-risk",
        ])
        .output()
        .expect("spawn mm defi run for dln_evm_filler");
    assert!(!dln_live_refused.status.success());
    let stderr = String::from_utf8_lossy(&dln_live_refused.stderr);
    assert!(
        stderr.contains("C-B safety gate") && stderr.contains("CreatedOrder"),
        "expected C-B live DLN refusal naming CreatedOrder log feed, got: {stderr}"
    );

    // Confirm `mm defi shadow --dry-run --strategy dln_evm_filler` still succeeds cleanly!
    let dln_shadow_ok = Command::new(mm_bin())
        .args([
            "defi",
            "shadow",
            "--strategy",
            "dln_evm_filler",
            "--config",
            root.join("config/defi_dln_evm_filler.example.yaml")
                .to_str()
                .unwrap(),
            "--dry-run",
            "--seconds",
            "1",
        ])
        .output()
        .expect("spawn mm defi shadow --dry-run for dln_evm_filler");
    assert!(
        dln_shadow_ok.status.success(),
        "dln_evm_filler shadow dry-run must keep working: {}",
        String::from_utf8_lossy(&dln_shadow_ok.stderr)
    );

    // (e4) C-C: Well-known Hardhat/Anvil dev address in `erc4626_yield_arb` MUST be rejected loudly!
    let erc_raw =
        std::fs::read_to_string(root.join("config/defi_erc4626_yield_arb.example.yaml")).unwrap();
    let erc_anvil_cfg = tmp.join("erc_anvil.yaml");
    std::fs::write(
        &erc_anvil_cfg,
        erc_raw.replace(
            "0x1000000000000000000000000000000000000001",
            "0x70997970C51812dc3A010C7d01b50e0d17dc79C8",
        ),
    )
    .unwrap();
    let erc_anvil = Command::new(mm_bin())
        .args([
            "defi",
            "run",
            "--strategy",
            "erc4626_yield_arb",
            "--config",
            erc_anvil_cfg.to_str().unwrap(),
            "--risk-config",
            root.join("config/defi_risk_erc4626_yield_arb.example.yaml")
                .to_str()
                .unwrap(),
            "--i-accept-live-risk",
        ])
        .output()
        .expect("spawn mm defi run with Anvil dev address");
    assert!(!erc_anvil.status.success());
    let stderr = String::from_utf8_lossy(&erc_anvil.stderr);
    assert!(
        stderr.to_ascii_lowercase().contains("placeholder"),
        "expected Anvil dev address refusal for erc4626_yield_arb, got: {stderr}"
    );

    // (e5) M6/M16: `isolated_liquidator` with non-placeholder executor & sender but empty `watched_borrowers` MUST fail loudly!
    let liq_no_borrowers_cfg = tmp.join("liq_no_borrowers.yaml");
    std::fs::write(
        &liq_no_borrowers_cfg,
        r#"
sender_wallet: "0xcd34ef567890ab12cd34ef567890ab12cd34ef56"
allow_placeholder_executor: false
allow_unverified_euler: false
chains:
  - chain: HyperEvm
    executor_contract: "0xab12cd34ef567890ab12cd34ef567890ab12cd34"
    morpho_blue: "0x68e37dE8d93d3496ae143F2E900490f6280C57cD"
    native_token_price_usd_e8: 6266225269
    max_gas_limit: 1800000
    estimated_gas_morpho: 1580000
    estimated_gas_hyperlend: 900000
    estimated_gas_euler: 1200000
    max_fee_per_gas_wei: 300000000000
    priority_fee_wei: 2000000000
    max_valid_blocks_ahead: 1
    http_urls:
      - "http://127.0.0.1:1/rpc"
allowed_markets: []
unwind_routes: []
watched_borrowers: []
"#,
    )
    .unwrap();
    let liq_no_borrowers = Command::new(mm_bin())
        .args([
            "defi",
            "run",
            "--strategy",
            "isolated_liquidator",
            "--config",
            liq_no_borrowers_cfg.to_str().unwrap(),
            "--risk-config",
            root.join("config/defi_risk_isolated_liquidator.example.yaml")
                .to_str()
                .unwrap(),
            "--i-accept-live-risk",
        ])
        .output()
        .expect("spawn mm defi run with empty watched_borrowers");
    assert!(!liq_no_borrowers.status.success());
    let stderr = String::from_utf8_lossy(&liq_no_borrowers.stderr);
    assert!(
        stderr.contains("watched_borrowers is empty"),
        "expected empty watched_borrowers refusal, got: {stderr}"
    );

    let _ = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn defi_cli_live_isolated_liquidator_refuses_eoa_executor_with_empty_bytecode_m6() {
    use wiremock::matchers::{body_string_contains, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/rpc"))
        .and(body_string_contains("eth_getCode"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": "0x"
        })))
        .mount(&server)
        .await;

    // Non-Anvil deterministic test key used ONLY against local wiremock!
    let test_key_hex = "0x7b3e9c1a2f4d5e6b8a0c1d2e3f4a5b6c7d8e9f0a1b2c3d4e5f6a7b8c9d0e1f2a";
    let signer_addr = mm_defi_evm::LocalEvmSigner::from_hex_key(test_key_hex, None)
        .expect("valid test secp256k1 key")
        .address();

    let root = workspace_root();
    let tmp = std::env::temp_dir().join(format!("mm_defi_cli_m6_eoa_{}", std::process::id()));
    std::fs::create_dir_all(&tmp).unwrap();
    let liq_eoa_cfg = tmp.join("liq_eoa.yaml");
    let rpc_url = format!("{}/rpc", server.uri());
    std::fs::write(
        &liq_eoa_cfg,
        format!(
            r#"
sender_wallet: "{signer_addr:#x}"
allow_placeholder_executor: false
allow_unverified_euler: false
chains:
  - chain: HyperEvm
    executor_contract: "0xab12cd34ef567890ab12cd34ef567890ab12cd34"
    morpho_blue: "0x68e37dE8d93d3496ae143F2E900490f6280C57cD"
    native_token_price_usd_e8: 6266225269
    max_gas_limit: 1800000
    estimated_gas_morpho: 1580000
    estimated_gas_hyperlend: 900000
    estimated_gas_euler: 1200000
    max_fee_per_gas_wei: 300000000000
    priority_fee_wei: 2000000000
    max_valid_blocks_ahead: 1
    http_urls:
      - "{rpc_url}"
allowed_markets: []
unwind_routes: []
watched_borrowers:
  - chain: HyperEvm
    protocol: morpho_blue
    market_id: "0x78f6b57d825ef01a5dc496ad1f426a6375c685047d07a30cd07ac5107ffc7976"
    borrower: "0xcd34ef567890ab12cd34ef567890ab12cd34ef56"
"#
        ),
    )
    .unwrap();

    let cfg_path = liq_eoa_cfg.clone();
    let risk_path = root.join("config/defi_risk_isolated_liquidator.example.yaml");
    let out = tokio::task::spawn_blocking(move || {
        Command::new(mm_bin())
            .args([
                "defi",
                "run",
                "--strategy",
                "isolated_liquidator",
                "--config",
                cfg_path.to_str().unwrap(),
                "--risk-config",
                risk_path.to_str().unwrap(),
                "--signer-key-env",
                "MM_DEFI_CLI_M6_TEST_KEY",
                "--i-accept-live-risk",
            ])
            .env("MM_DEFI_CLI_M6_TEST_KEY", test_key_hex)
            .output()
            .expect("spawn mm defi run against wiremock EOA eth_getCode")
    })
    .await
    .unwrap();

    let _ = std::fs::remove_dir_all(&tmp);
    assert!(
        !out.status.success(),
        "M6: EOA executor_contract returning 0x bytecode MUST be refused!"
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("empty on-chain bytecode") && stderr.contains("EOA"),
        "expected M6 empty bytecode / EOA refusal, got: {stderr}"
    );
}

#[tokio::test]
async fn defi_cli_shadow_polls_live_hip3_collector_and_reports_structured_metrics() {
    use wiremock::matchers::{body_string_contains, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let server = MockServer::start().await;

    // Mock Hyperliquid `metaAndAssetCtxs` for xyz, io, para with an overlapping growth-mode NVDA pair
    // (negative funding on long leg `xyz`, positive funding on short leg `io` -> positive 24h carry)
    for (dex, oracle_px, funding) in [
        ("xyz", "128.50", "-0.000015"),
        ("io", "128.52", "0.000025"),
        ("para", "128.51", "0.000005"),
    ] {
        Mock::given(method("POST"))
            .and(path("/info"))
            .and(body_string_contains("metaAndAssetCtxs"))
            .and(body_string_contains(format!("\"dex\":\"{dex}\"")))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([
                {
                    "universe": [{
                        "name": format!("{dex}:NVDA"),
                        "szDecimals": 2,
                        "maxLeverage": 10,
                        "onlyIsolated": true,
                        "marginMode": "strictIsolated",
                        "growthMode": "enabled",
                        "deployerFeeScale": "1.0",
                        "isDelisted": false
                    }]
                },
                [{
                    "funding": funding,
                    "oraclePx": oracle_px
                }]
            ])))
            .mount(&server)
            .await;
    }

    // Mock `l2Book` for xyz:NVDA (cheaper ask = 128.35) and io:NVDA (higher bid = 128.65 -> ~23.4 bps cross,
    // clearing conservative 450/150 ppm round-trip base fees + 2.20 bps edge = 20.20 bps!)
    Mock::given(method("POST"))
        .and(path("/info"))
        .and(body_string_contains("l2Book"))
        .and(body_string_contains("xyz:NVDA"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "levels": [
                [{ "px": "128.33", "sz": "50.0", "n": 2 }],
                [{ "px": "128.35", "sz": "50.0", "n": 2 }]
            ]
        })))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/info"))
        .and(body_string_contains("l2Book"))
        .and(body_string_contains("io:NVDA"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "levels": [
                [{ "px": "128.65", "sz": "50.0", "n": 2 }],
                [{ "px": "128.68", "sz": "50.0", "n": 2 }]
            ]
        })))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/info"))
        .and(body_string_contains("l2Book"))
        .and(body_string_contains("para:NVDA"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "levels": [
                [{ "px": "128.48", "sz": "50.0", "n": 2 }],
                [{ "px": "128.54", "sz": "50.0", "n": 2 }]
            ]
        })))
        .mount(&server)
        .await;

    let root = workspace_root();
    let info_url = format!("{}/info", server.uri());
    let out = tokio::task::spawn_blocking(move || {
        Command::new(mm_bin())
            .args([
                "defi",
                "shadow",
                "--strategy",
                "hip3_cross_dex",
                "--config",
                root.join("config/defi_hip3_cross_dex.example.yaml")
                    .to_str()
                    .unwrap(),
                "--risk-config",
                root.join("config/defi_risk_hip3_cross_dex.example.yaml")
                    .to_str()
                    .unwrap(),
                "--http",
                &info_url,
                "--poll-ms",
                "250",
                "--seconds",
                "1",
            ])
            .output()
            .expect("spawn mm defi shadow")
    })
    .await
    .unwrap();

    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.success(),
        "mm defi shadow failed:\nstdout:\n{stdout}\nstderr:\n{stderr}"
    );
    assert!(
        stdout.contains("Shadow complete: strategy=hip3_cross_dex"),
        "expected real shadow run output (not dry-run), got:\n{stdout}"
    );
    for field in [
        "events=",
        "intents_emitted=",
        "accepted=",
        "rejected=",
        "estimated_pnl=",
        "realized_pnl=",
        "unrealized_pnl=",
        "reject_breakdown=",
    ] {
        assert!(
            stdout.contains(field),
            "missing structured metric '{field}' in shadow output:\n{stdout}"
        );
    }
    assert!(
        !stdout.contains("events=0"),
        "expected real events polled from mock Hyperliquid /info, got:\n{stdout}"
    );
    assert!(
        !stdout.contains("intents_emitted=0"),
        "expected strategy to emit intents on live cross-DEX spread, got:\n{stdout}"
    );
}

#[tokio::test]
async fn defi_cli_live_hip3_restart_keeps_a_persisted_halt_reconciles_the_venue_and_exits_42() {
    use wiremock::matchers::{body_string_contains, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/info"))
        .and(body_string_contains("perpDexs"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([
            null,
            { "name": "xyz" },
            { "name": "io" }
        ])))
        .mount(&server)
        .await;
    for dex in ["xyz", "io"] {
        Mock::given(method("POST"))
            .and(path("/info"))
            .and(body_string_contains(r#""type":"meta""#))
            .and(body_string_contains(format!("\"dex\":\"{dex}\"")))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "universe": [ { "name": format!("{dex}:NVDA"), "szDecimals": 2, "maxLeverage": 10 } ]
            })))
            .mount(&server)
            .await;
    }
    Mock::given(method("POST"))
        .and(path("/info"))
        .and(body_string_contains("openOrders"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([])))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/info"))
        .and(body_string_contains("clearinghouseState"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "assetPositions": [],
            "marginSummary": { "accountValue": "500.0", "totalNtlPos": "0.0", "totalRawUsd": "500.0", "totalMarginUsed": "0.0" },
            "crossMarginSummary": { "accountValue": "500.0", "totalNtlPos": "0.0", "totalRawUsd": "500.0", "totalMarginUsed": "0.0" },
            "crossMaintenanceMarginUsed": "0.0",
            "withdrawable": "500.0",
            "time": 1
        })))
        .mount(&server)
        .await;

    let tmp = std::env::temp_dir().join(format!("mm_defi_cli_hip3_halt_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp);
    std::fs::create_dir_all(&tmp).unwrap();
    let config = tmp.join("hip3.yaml");
    std::fs::write(
        &config,
        "dexes: [xyz, io]\nagent_key_env: MM_DEFI_CLI_HIP3_AGENT_KEY\nmain_address_env: MM_DEFI_CLI_HIP3_ACCOUNT\n",
    )
    .unwrap();
    // An earlier testnet run hit the $35 cap and persisted the HALT. It was days ago: a HALT
    // never expires with the UTC day, only the daily counters roll over.
    let state = tmp.join("hip3_cross_dex.testnet.risk.json");
    let halted = serde_json::json!({
        "schema_version": 1,
        "strategy_id": "hip3_cross_dex",
        "network": "testnet",
        "state": {
            "utc_day_index": 20_432,
            "daily_realized_pnl_e8": -3_600_000_000i64,
            "daily_gas_burn_usd_e8": 0,
            "consecutive_reverts": 0,
            "halted": true,
            "halt_reason": "gate 8 (daily loss): daily realized loss $36.00 >= max $35.00"
        },
        "updated_utc_ms": 1_765_324_800_000u64
    });
    std::fs::write(&state, serde_json::to_vec_pretty(&halted).unwrap()).unwrap();

    let root = workspace_root();
    let info_url = format!("{}/info", server.uri());
    let state_arg = state.clone();
    let out = tokio::task::spawn_blocking(move || {
        Command::new(mm_bin())
            .args([
                "defi",
                "run",
                "--strategy",
                "hip3_cross_dex",
                "--config",
                config.to_str().unwrap(),
                "--risk-config",
                root.join("config/defi_risk_hip3_cross_dex.example.yaml")
                    .to_str()
                    .unwrap(),
                "--http",
                &info_url,
                "--testnet",
                "--risk-state-file",
                state_arg.to_str().unwrap(),
                "--seconds",
                "5",
                "--i-accept-live-risk",
            ])
            // Public Hardhat/Anvil test key #0 as the API agent: never a real secret.
            .env(
                "MM_DEFI_CLI_HIP3_AGENT_KEY",
                "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80",
            )
            .env(
                "MM_DEFI_CLI_HIP3_ACCOUNT",
                "0x1234567890abcdef1234567890abcdef12345678",
            )
            .output()
            .expect("spawn mm defi run")
    })
    .await
    .unwrap();

    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(
        out.status.code(),
        Some(42),
        "a restored HALT must exit with the risk-halt code\nstdout:\n{stdout}\nstderr:\n{stderr}"
    );
    assert!(stdout.contains("halted=true"), "{stdout}");
    assert!(stdout.contains("daily realized loss $36.00"), "{stdout}");

    // Still halted on disk: the restart did not clear it.
    let after: serde_json::Value = serde_json::from_slice(&std::fs::read(&state).unwrap()).unwrap();
    assert_eq!(after["state"]["halted"], true, "{after}");
    assert!(
        after["state"]["halt_reason"]
            .as_str()
            .unwrap()
            .contains("daily realized loss $36.00"),
        "{after}"
    );

    // It reconciled the venue (open orders + positions) and never started the strategy feed.
    let kinds: Vec<String> = server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .filter_map(|r| serde_json::from_slice::<serde_json::Value>(&r.body).ok())
        .filter_map(|b| b["type"].as_str().map(ToString::to_string))
        .collect();
    assert!(kinds.iter().any(|k| k == "openOrders"), "{kinds:?}");
    assert!(kinds.iter().any(|k| k == "clearinghouseState"), "{kinds:?}");
    assert!(
        !kinds.iter().any(|k| k == "metaAndAssetCtxs" || k == "l2Book"),
        "a halted restart must not poll the strategy feed: {kinds:?}"
    );
    let _ = std::fs::remove_dir_all(&tmp);
}

#[test]
fn defi_cli_testnet_flag_is_refused_for_strategies_without_a_hyperliquid_testnet() {
    let root = workspace_root();
    let shadow = Command::new(mm_bin())
        .args([
            "defi",
            "shadow",
            "--strategy",
            "isolated_liquidator",
            "--config",
            root.join("config/defi_isolated_liquidator.example.yaml")
                .to_str()
                .unwrap(),
            "--testnet",
            "--dry-run",
        ])
        .output()
        .expect("spawn mm defi shadow --testnet");
    assert!(!shadow.status.success());
    assert!(
        String::from_utf8_lossy(&shadow.stderr).contains("--testnet is only supported for hip3_cross_dex"),
        "{}",
        String::from_utf8_lossy(&shadow.stderr)
    );

    let run = Command::new(mm_bin())
        .args([
            "defi",
            "run",
            "--strategy",
            "erc4626_yield_arb",
            "--config",
            root.join("config/defi_erc4626_yield_arb.example.yaml")
                .to_str()
                .unwrap(),
            "--risk-config",
            root.join("config/defi_risk_erc4626_yield_arb.example.yaml")
                .to_str()
                .unwrap(),
            "--testnet",
            "--i-accept-live-risk",
        ])
        .output()
        .expect("spawn mm defi run --testnet");
    assert!(!run.status.success());
    assert!(
        String::from_utf8_lossy(&run.stderr).contains("--testnet is only supported for hip3_cross_dex"),
        "{}",
        String::from_utf8_lossy(&run.stderr)
    );
}
