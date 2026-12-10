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

    // (e5) M6/M16: `isolated_liquidator` with non-placeholder executor & sender, empty
    // `watched_borrowers` and discovery switched off MUST fail loudly before keys or RPC!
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
            "--discover-borrowers=false",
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

/// Deterministic test-only secp256k1 key (`0x42` x 32). Not one of the public Hardhat/Anvil keys.
const NON_ANVIL_TEST_AGENT_KEY: &str =
    "0x4242424242424242424242424242424242424242424242424242424242424242";

/// Public Hardhat/Anvil test key #0 (address `0xf39F...2266`).
const ANVIL_KEY_0: &str = "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80";

#[test]
fn defi_cli_live_hip3_refuses_dev_chain_agent_keys_and_placeholder_accounts_before_any_network_call() {
    let root = workspace_root();
    let tmp = std::env::temp_dir().join(format!("mm_defi_cli_hip3_devkey_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp);
    std::fs::create_dir_all(&tmp).unwrap();
    let config = tmp.join("hip3.yaml");
    std::fs::write(
        &config,
        "dexes: [xyz, io]\nagent_key_env: MM_DEFI_CLI_DEVKEY_AGENT\nmain_address_env: MM_DEFI_CLI_DEVKEY_ACCOUNT\n",
    )
    .unwrap();
    let run = |agent_key: &str, account: &str| {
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
                // Closed port: reaching the network would fail with a connection error instead.
                "--http",
                "http://127.0.0.1:9/info",
                "--testnet",
                "--risk-state-file",
                tmp.join("state.json").to_str().unwrap(),
                "--seconds",
                "1",
                "--i-accept-live-risk",
            ])
            .env("MM_DEFI_CLI_DEVKEY_AGENT", agent_key)
            .env("MM_DEFI_CLI_DEVKEY_ACCOUNT", account)
            .output()
            .expect("spawn mm defi run")
    };

    let real_looking_account = "0x1234567890abcdef1234567890abcdef12345678";
    for (agent_key, account, expect) in [
        (ANVIL_KEY_0, real_looking_account, "API agent signer"),
        (NON_ANVIL_TEST_AGENT_KEY, "0xf39Fd6e51aad88F6F4ce6aB8827279cffFb92266", "trading account"),
        (NON_ANVIL_TEST_AGENT_KEY, "0x1111111111111111111111111111111111111111", "trading account"),
    ] {
        let out = run(agent_key, account);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success(), "{agent_key} / {account} must be refused");
        assert_ne!(out.status.code(), Some(42), "a pre-flight refusal is not a risk halt");
        assert!(
            stderr.contains("placeholder or well-known Hardhat/Anvil dev address") && stderr.contains(expect),
            "{agent_key} / {account}: {stderr}"
        );
    }
    assert!(
        !tmp.join("state.json").exists(),
        "refused before the risk state was opened"
    );
    let _ = std::fs::remove_dir_all(&tmp);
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
            // Deterministic test-only agent key (not a Hardhat/Anvil key, which live pre-flight
            // refuses); it never signs anything the mock venue executes.
            .env("MM_DEFI_CLI_HIP3_AGENT_KEY", NON_ANVIL_TEST_AGENT_KEY)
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

// ============================================================================
// isolated_liquidator startup borrower discovery, against a local fake HyperEVM node
// ============================================================================

mod borrower_discovery {
    use std::collections::HashMap;
    use std::process::Output;
    use std::time::{Duration, Instant};

    use alloy_primitives::{Address, B256, Bytes, U256, address, b256, hex};
    use alloy_sol_types::{SolCall, SolEvent};
    use mm_defi_evm::IMulticall3;
    use mm_defi_evm::protocols::lending::{
        HYPEREVM_HYPERLEND_PRICE_ORACLE, HYPEREVM_MORPHO_BLUE, HYPEREVM_TOKEN_USDT0,
        IHyperLendOracle, IMorphoBlue, IMorphoOracle,
    };
    use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate, matchers::method};

    use super::{mm_bin, workspace_root};

    const KHYPE_USDT0_MARKET: B256 =
        b256!("78f6b57d825ef01a5dc496ad1f426a6375c685047d07a30cd07ac5107ffc7976");
    const HEAD: u64 = 10_000;
    const TOTAL_BORROW_ASSETS: u128 = 2_500_000_000_000;
    const TOTAL_BORROW_SHARES: u128 = 2_412_345_678_900_000_000;
    /// Health factor 1.05 on $10k of USDT0 debt: hot tier, must be watched.
    const HOT_BORROWER: Address = address!("0xa100000000000000000000000000000000000001");
    /// Health factor 2.00: above the warm tier, must not be watched.
    const HEALTHY_BORROWER: Address = address!("0xa100000000000000000000000000000000000003");
    /// Non-Anvil deterministic test key, used ONLY against the local fake node.
    const TEST_KEY: &str = "0x7b3e9c1a2f4d5e6b8a0c1d2e3f4a5b6c7d8e9f0a1b2c3d4e5f6a7b8c9d0e1f2a";

    /// One borrower in the fake chain: a `Borrow` log in the scanned window plus a position of
    /// `debt_usd` USDT0 debt at health factor `hf_bps / 10_000`.
    #[derive(Clone, Copy)]
    struct Borrower {
        address: Address,
        debt_usd: u128,
        hf_bps: u128,
    }

    impl Borrower {
        fn borrow_shares(&self) -> u128 {
            self.debt_usd * 1_000_000 * TOTAL_BORROW_SHARES / TOTAL_BORROW_ASSETS
        }

        /// kHYPE (18 dec) at the $64.51 oracle price and 62.5% LLTV giving `hf_bps`.
        fn collateral(&self) -> u128 {
            self.debt_usd * self.hf_bps * 1_000_000_000_000_000_000 / 10_000 * 1_000_000
                / 40_318_750
        }
    }

    const HOT: Borrower = Borrower {
        address: HOT_BORROWER,
        debt_usd: 10_000,
        hf_bps: 10_500,
    };
    const HEALTHY: Borrower = Borrower {
        address: HEALTHY_BORROWER,
        debt_usd: 10_000,
        hf_bps: 20_000,
    };

    /// Local HyperEVM JSON-RPC surface for one Morpho market: `eth_blockNumber`, `eth_getLogs`
    /// (Morpho `Borrow`), `eth_getBlockByNumber`, `eth_getCode` (a deployed executor), and
    /// Multicall3 `aggregate3` over the market, both oracles and borrower positions. Every other
    /// method, `eth_sendRawTransaction` included, is refused.
    #[derive(Clone)]
    struct FakeHyperEvmNode {
        borrowers: Vec<Borrower>,
        /// Holds every `eth_call` (Multicall3) reply this long, so a poll stays in flight.
        call_delay: Duration,
    }

    impl FakeHyperEvmNode {
        fn answer_call(&self, target: Address, data: &[u8]) -> IMulticall3::Result {
            let ok = |bytes: Vec<u8>| IMulticall3::Result {
                success: true,
                returnData: Bytes::from(bytes),
            };
            let sel: [u8; 4] = data[..4].try_into().unwrap();
            if target == HYPEREVM_MORPHO_BLUE && sel == IMorphoBlue::marketCall::SELECTOR {
                return ok(IMorphoBlue::marketCall::abi_encode_returns(
                    &IMorphoBlue::marketReturn {
                        totalSupplyAssets: TOTAL_BORROW_ASSETS * 2,
                        totalSupplyShares: TOTAL_BORROW_SHARES * 2,
                        totalBorrowAssets: TOTAL_BORROW_ASSETS,
                        totalBorrowShares: TOTAL_BORROW_SHARES,
                        lastUpdate: 1_796_820_700,
                        fee: 0,
                    },
                ));
            }
            if sel == IMorphoOracle::priceCall::SELECTOR {
                // $64.51 per kHYPE in Morpho's 1e36-scaled loan-per-collateral units.
                let px = U256::from(64_510_000u128) * U256::from(10u64).pow(U256::from(18u64));
                return ok(IMorphoOracle::priceCall::abi_encode_returns(&px));
            }
            if target == HYPEREVM_HYPERLEND_PRICE_ORACLE
                && sel == IHyperLendOracle::getAssetPriceCall::SELECTOR
            {
                let asset = IHyperLendOracle::getAssetPriceCall::abi_decode(data)
                    .unwrap()
                    .asset;
                let px: u64 = if asset == HYPEREVM_TOKEN_USDT0 {
                    100_000_000
                } else {
                    6_451_000_000
                };
                return ok(IHyperLendOracle::getAssetPriceCall::abi_encode_returns(
                    &U256::from(px),
                ));
            }
            if target == HYPEREVM_MORPHO_BLUE && sel == IMorphoBlue::positionCall::SELECTOR {
                let c = IMorphoBlue::positionCall::abi_decode(data).unwrap();
                let (shares, collateral) = self
                    .borrowers
                    .iter()
                    .find(|b| c.id == KHYPE_USDT0_MARKET && b.address == c.user)
                    .map(|b| (b.borrow_shares(), b.collateral()))
                    .unwrap_or((0, 0));
                return ok(IMorphoBlue::positionCall::abi_encode_returns(
                    &IMorphoBlue::positionReturn {
                        supplyShares: U256::ZERO,
                        borrowShares: shares,
                        collateral,
                    },
                ));
            }
            IMulticall3::Result {
                success: false,
                returnData: Bytes::new(),
            }
        }
    }

    impl Respond for FakeHyperEvmNode {
        fn respond(&self, req: &Request) -> ResponseTemplate {
            let body: serde_json::Value = serde_json::from_slice(&req.body).unwrap();
            let id = body["id"].clone();
            let reply = |result: serde_json::Value| {
                ResponseTemplate::new(200).set_body_json(
                    serde_json::json!({"jsonrpc": "2.0", "id": id, "result": result}),
                )
            };
            match body["method"].as_str().unwrap_or_default() {
                "eth_blockNumber" => reply(serde_json::json!(format!("{HEAD:#x}"))),
                "eth_getLogs" => {
                    let logs: Vec<serde_json::Value> = self
                        .borrowers
                        .iter()
                        .map(|b| {
                            let topics = [
                                IMorphoBlue::Borrow::SIGNATURE_HASH,
                                KHYPE_USDT0_MARKET,
                                b.address.into_word(),
                                b.address.into_word(),
                            ];
                            serde_json::json!({
                                "address": format!("{HYPEREVM_MORPHO_BLUE:#x}"),
                                "topics": topics.iter().map(|t| format!("{t:#x}")).collect::<Vec<_>>(),
                                "data": "0x",
                                "blockNumber": format!("{:#x}", HEAD - 10),
                                "removed": false,
                            })
                        })
                        .collect();
                    reply(serde_json::json!(logs))
                }
                "eth_getBlockByNumber" => reply(serde_json::json!({
                    "number": format!("{HEAD:#x}"),
                    "hash": format!("{:#x}", B256::repeat_byte(0x11)),
                    "parentHash": format!("{:#x}", B256::repeat_byte(0x10)),
                    "timestamp": "0x6a000000",
                    "gasUsed": "0x10000",
                    "gasLimit": "0x1e8480",
                    "baseFeePerGas": "0x3b9aca00",
                })),
                "eth_getCode" => reply(serde_json::json!("0x6080604052")),
                "eth_call" => {
                    let data = hex::decode(body["params"][0]["data"].as_str().unwrap()).unwrap();
                    let calls = IMulticall3::aggregate3Call::abi_decode(&data)
                        .unwrap()
                        .calls;
                    let results: Vec<IMulticall3::Result> = calls
                        .iter()
                        .map(|c| self.answer_call(c.target, &c.callData))
                        .collect();
                    let encoded = IMulticall3::aggregate3Call::abi_encode_returns(&results);
                    reply(serde_json::json!(format!("0x{}", hex::encode(encoded))))
                        .set_delay(self.call_delay)
                }
                _ => ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "jsonrpc": "2.0", "id": id,
                    "error": {"code": -32601, "message": "method not available on the fake node"}
                })),
            }
        }
    }

    async fn start_node(borrowers: Vec<Borrower>) -> MockServer {
        start_node_with_call_delay(borrowers, Duration::ZERO).await
    }

    async fn start_node_with_call_delay(
        borrowers: Vec<Borrower>,
        call_delay: Duration,
    ) -> MockServer {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(FakeHyperEvmNode {
                borrowers,
                call_delay,
            })
            .mount(&server)
            .await;
        server
    }

    /// Live-valid single-chain config: one allowlisted Morpho market, no explicit borrowers, and
    /// every RPC (reads, logs) pointed at the fake node. The Morpho API seed is off.
    fn write_config(dir: &std::path::Path, rpc_url: &str, sender: Address) -> std::path::PathBuf {
        let path = dir.join("liquidator.yaml");
        std::fs::write(
            &path,
            format!(
                r#"
sender_wallet: "{sender:#x}"
allow_placeholder_executor: false
allow_unverified_euler: false
max_watched_borrowers: 10
borrower_discovery:
  morpho_api_url: null
  log_rpc_urls: ["{rpc_url}"]
  log_lookback_blocks: 1000
  max_log_block_range: 1000
chains:
  - chain: HyperEvm
    executor_contract: "0xab12cd34ef567890ab12cd34ef567890ab12cd34"
    morpho_blue: "{HYPEREVM_MORPHO_BLUE:#x}"
    hyperlend_oracle: "{HYPEREVM_HYPERLEND_PRICE_ORACLE:#x}"
    native_token_price_usd_e8: 6266225269
    max_gas_limit: 1800000
    estimated_gas_morpho: 1200000
    estimated_gas_hyperlend: 1000000
    estimated_gas_euler: 1200000
    max_fee_per_gas_wei: 300000000000
    priority_fee_wei: 2000000000
    max_valid_blocks_ahead: 1
    ws_urls: []
    http_urls: ["{rpc_url}"]
allowed_markets:
  - chain: HyperEvm
    protocol: morpho_blue
    market_id: "{KHYPE_USDT0_MARKET:#x}"
    label: "HyperEVM Morpho kHYPE/USDT0 62.5%"
    listed: true
    collateral_token: "0xfD739d4e423301CE9385c1fb8850539D657C296D"
    collateral_decimals: 18
    debt_token: "{HYPEREVM_TOKEN_USDT0:#x}"
    debt_decimals: 6
    morpho_oracle: "0x5f5272eCaf3C9ef83697c7A0f560a8B8286108C7"
    morpho_irm: "0xd4a426f010986dcad727e8dd6eed44ca4a9b7483"
    morpho_lltv_wad: "625000000000000000"
unwind_routes: []
watched_borrowers: []
"#
            ),
        )
        .unwrap();
        path
    }

    /// Every JSON-RPC request body the fake node received.
    async fn rpc_bodies(server: &MockServer) -> Vec<serde_json::Value> {
        server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .map(|r| serde_json::from_slice(&r.body).unwrap())
            .collect()
    }

    /// Morpho `position(market, borrower)` reads per borrower across all Multicall3 requests.
    fn position_reads(bodies: &[serde_json::Value]) -> HashMap<Address, usize> {
        let mut reads = HashMap::new();
        for body in bodies.iter().filter(|b| b["method"] == "eth_call") {
            let data = hex::decode(body["params"][0]["data"].as_str().unwrap()).unwrap();
            for call in IMulticall3::aggregate3Call::abi_decode(&data)
                .unwrap()
                .calls
            {
                if call
                    .callData
                    .starts_with(&IMorphoBlue::positionCall::SELECTOR)
                {
                    let user = IMorphoBlue::positionCall::abi_decode(&call.callData)
                        .unwrap()
                        .user;
                    *reads.entry(user).or_insert(0) += 1;
                }
            }
        }
        reads
    }

    fn sent_transactions(bodies: &[serde_json::Value]) -> usize {
        bodies
            .iter()
            .filter(|b| b["method"] == "eth_sendRawTransaction")
            .count()
    }

    async fn run_mm(args: Vec<String>) -> Output {
        tokio::task::spawn_blocking(move || {
            std::process::Command::new(mm_bin())
                .args(&args)
                .env("MM_DEFI_CLI_DISCOVERY_TEST_KEY", TEST_KEY)
                .output()
                .expect("spawn mm")
        })
        .await
        .unwrap()
    }

    fn live_args(config: &std::path::Path, risk_state: &std::path::Path) -> Vec<String> {
        let risk = workspace_root().join("config/defi_risk_isolated_liquidator.example.yaml");
        [
            "defi",
            "run",
            "--strategy",
            "isolated_liquidator",
            "--config",
            config.to_str().unwrap(),
            "--risk-config",
            risk.to_str().unwrap(),
            "--signer-key-env",
            "MM_DEFI_CLI_DISCOVERY_TEST_KEY",
            "--risk-state-file",
            risk_state.to_str().unwrap(),
            "--poll-ms",
            "200",
            "--seconds",
            "1",
            "--i-accept-live-risk",
        ]
        .map(String::from)
        .to_vec()
    }

    fn temp_dir(tag: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("mm_defi_cli_{tag}_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn signer_address() -> Address {
        mm_defi_evm::LocalEvmSigner::from_hex_key(TEST_KEY, None)
            .unwrap()
            .address()
    }

    /// Shadow with an empty YAML watchlist discovers the hot borrower at startup and then polls
    /// it every cycle; the healthy candidate is read once during discovery and never polled.
    #[tokio::test]
    async fn shadow_discovers_hyperevm_borrowers_at_startup_and_polls_only_the_risky_ones() {
        let node = start_node(vec![HOT, HEALTHY]).await;
        let dir = temp_dir("shadow_discovery");
        let config = write_config(&dir, &node.uri(), signer_address());

        let out = run_mm(
            [
                "defi",
                "shadow",
                "--strategy",
                "isolated_liquidator",
                "--config",
                config.to_str().unwrap(),
                "--poll-ms",
                "200",
                "--seconds",
                "1",
            ]
            .map(String::from)
            .to_vec(),
        )
        .await;
        let _ = std::fs::remove_dir_all(&dir);
        let stdout = String::from_utf8_lossy(&out.stdout);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success(), "stdout: {stdout}\nstderr: {stderr}");
        assert!(
            stdout.contains("log_candidates=2 verified=2 hot=1 warm=0")
                && stdout.contains("complete=true")
                && stdout.contains("watched_borrowers=1 (yaml=0 added=1"),
            "{stdout}"
        );

        let reads = position_reads(&rpc_bodies(&node).await);
        assert_eq!(reads.get(&HEALTHY_BORROWER), Some(&1), "{reads:?}");
        assert!(
            reads.get(&HOT_BORROWER).copied().unwrap_or(0) >= 2,
            "discovered borrower must be polled after discovery: {reads:?}"
        );
    }

    /// Live: discovery fills the empty watchlist before the strategy starts, so the run polls the
    /// discovered borrower (and sends nothing for a healthy-enough book). When discovery finds no
    /// risky borrower, the run refuses to start rather than watch nothing.
    #[tokio::test]
    async fn live_run_watches_discovered_borrowers_and_refuses_when_discovery_finds_none() {
        let dir = temp_dir("live_discovery");

        let node = start_node(vec![HOT, HEALTHY]).await;
        let config = write_config(&dir, &node.uri(), signer_address());
        let out = run_mm(live_args(&config, &dir.join("risk.json"))).await;
        let stdout = String::from_utf8_lossy(&out.stdout);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success(), "stdout: {stdout}\nstderr: {stderr}");
        assert!(
            stdout.contains("watched_borrowers=1 (yaml=0 added=1"),
            "{stdout}"
        );
        assert!(
            stdout.contains("Live run stopped:") && stdout.contains("halted=false"),
            "{stdout}"
        );
        let bodies = rpc_bodies(&node).await;
        let reads = position_reads(&bodies);
        assert_eq!(reads.get(&HEALTHY_BORROWER), Some(&1), "{reads:?}");
        assert!(
            reads.get(&HOT_BORROWER).copied().unwrap_or(0) >= 2,
            "live poller must read the discovered borrower: {reads:?}"
        );
        assert_eq!(sent_transactions(&bodies), 0);

        let quiet = start_node(vec![HEALTHY]).await;
        let config = write_config(&dir, &quiet.uri(), signer_address());
        let out = run_mm(live_args(&config, &dir.join("risk_quiet.json"))).await;
        let _ = std::fs::remove_dir_all(&dir);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success());
        assert!(
            stderr.contains("watched_borrowers is still empty after HyperEVM borrower discovery"),
            "{stderr}"
        );
        assert_eq!(sent_transactions(&rpc_bodies(&quiet).await), 0);
    }

    /// Ctrl-C / SIGTERM that lands while a poll is in flight stops `mm defi shadow` and
    /// `mm defi run` through their normal exit path, long before `--seconds 60`. The handlers
    /// are installed once before the loop: re-registering them every iteration lost a signal
    /// that arrived mid-poll, or killed the process outright before the exit sequence.
    #[cfg(unix)]
    #[tokio::test]
    async fn sigterm_during_an_in_flight_poll_stops_shadow_and_live_runs_cleanly() {
        for live in [false, true] {
            let mode = if live { "live" } else { "shadow" };
            let node =
                start_node_with_call_delay(vec![HOT, HEALTHY], Duration::from_millis(1_500)).await;
            let dir = temp_dir(&format!("sigterm_{mode}"));
            let config = write_config(&dir, &node.uri(), signer_address());
            let mut args = if live {
                live_args(&config, &dir.join("risk.json"))
            } else {
                [
                    "defi",
                    "shadow",
                    "--strategy",
                    "isolated_liquidator",
                    "--config",
                    config.to_str().unwrap(),
                    "--poll-ms",
                    "200",
                    "--seconds",
                    "1",
                ]
                .map(String::from)
                .to_vec()
            };
            let seconds = args.iter().position(|a| a == "--seconds").unwrap() + 1;
            args[seconds] = "60".to_string();

            let stdout_path = dir.join("stdout.log");
            let stderr_path = dir.join("stderr.log");
            let mut child = std::process::Command::new(mm_bin())
                .args(&args)
                .env("MM_DEFI_CLI_DISCOVERY_TEST_KEY", TEST_KEY)
                .stdout(std::fs::File::create(&stdout_path).unwrap())
                .stderr(std::fs::File::create(&stderr_path).unwrap())
                .spawn()
                .expect("spawn mm");
            let logs = || {
                format!(
                    "stdout:\n{}\nstderr:\n{}",
                    std::fs::read_to_string(&stdout_path).unwrap_or_default(),
                    std::fs::read_to_string(&stderr_path).unwrap_or_default()
                )
            };

            // Discovery reads the hot borrower once; the loop's first poll reads it again and
            // then waits 1.5 s on the node. Signal inside that wait.
            let startup = Instant::now();
            loop {
                let reads = position_reads(&rpc_bodies(&node).await);
                if reads.get(&HOT_BORROWER).copied().unwrap_or(0) >= 2 {
                    break;
                }
                if startup.elapsed() > Duration::from_secs(30)
                    || child.try_wait().unwrap().is_some()
                {
                    let _ = child.kill();
                    panic!("{mode}: the poll loop never started: {reads:?}\n{}", logs());
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            let signalled = Instant::now();
            let kill = std::process::Command::new("kill")
                .args(["-TERM", &child.id().to_string()])
                .status()
                .expect("run kill");
            assert!(kill.success());

            let status = loop {
                if let Some(status) = child.try_wait().unwrap() {
                    break status;
                }
                if signalled.elapsed() > Duration::from_secs(20) {
                    let _ = child.kill();
                    panic!(
                        "{mode}: SIGTERM did not stop the run within 20 s\n{}",
                        logs()
                    );
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            };
            let stdout = std::fs::read_to_string(&stdout_path).unwrap();
            assert!(status.success(), "{mode}: exited with {status}\n{}", logs());
            if live {
                assert!(
                    stdout.contains("Live run stopped:") && stdout.contains("halted=false"),
                    "{}",
                    logs()
                );
            } else {
                assert!(stdout.contains("Shadow complete:"), "{}", logs());
            }
            assert_eq!(sent_transactions(&rpc_bodies(&node).await), 0);
            let _ = std::fs::remove_dir_all(&dir);
        }
    }
}
