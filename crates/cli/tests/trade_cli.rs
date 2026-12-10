//! `mm trade` operator-gate promises, through the real binary (no venue, no credentials, no
//! network):
//! - live trading refuses to start unless BOTH `--i-accept-live-trading` and
//!   `MM_LIVE_TRADING_APPROVED=1` are present, and refusing writes no experiment state;
//! - a loss cap outside `$30..=$40`, or a risk config looser than the cap, is rejected;
//! - an experiment whose loss-cap latch already HALTED exits `42` (systemd's no-restart status)
//!   before any credential is loaded, live or `--dry-run`;
//! - a live Lighter symbol must quote USDC or USDT, refused before any credential is read;
//! - `--model` must be a readable `SignalModelArtifact` for exactly the traded venue and symbol,
//!   present for the stacked-signal strategies and absent for every other, checked before any
//!   credential is read.

use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};

use mm_core::{SCALE, VenueId};
use mm_pricing::{
    EnsembleKind, ModelFeatureSpec, ModelProvenance, RequiredStreams, SIGNAL_MODEL_SCHEMA_VERSION,
    SignalFeatureConfig, SignalModelArtifact,
};
use mm_risk::{ExperimentLatchConfig, ExperimentRiskLatch, RISK_HALT_EXIT_CODE};

/// Venue credentials, approvals and telemetry settings that must not leak in from the
/// developer's or CI's shell.
const SCRUBBED_ENV: [&str; 13] = [
    "MM_LIVE_TRADING_APPROVED",
    "LIGHTER_ACCOUNT_INDEX",
    "LIGHTER_API_KEY_INDEX",
    "LIGHTER_TAKER_API_KEY_INDEX",
    "LIGHTER_API_PRIVATE_KEY",
    "LIGHTER_TAKER_API_PRIVATE_KEY",
    "GATE_API_KEY",
    "GATE_API_SECRET",
    "MM_LOG_FILE",
    "MM_API_TOKEN",
    "MM_TELEMETRY_URL",
    "MM_CONTROL_PLANE_URL",
    "MM_HOST",
];

const CANARY_RISK_YAML: &str = "\
max_order_notional_e8: 10000000000
max_symbol_position_notional_e8: 25000000000
max_portfolio_gross_notional_e8: 50000000000
max_portfolio_net_notional_e8: 25000000000
max_daily_loss_e8: 3500000000
max_orders_per_window: 5
max_price_deviation_bps: 150
";

/// Unique state directory holding the risk config, removed on drop.
struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        static SEQ: AtomicUsize = AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!(
            "mm_trade_cli_{label}_{}_{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::SeqCst)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("risk.yaml"), CANARY_RISK_YAML).unwrap();
        Self(dir)
    }

    fn risk_config(&self) -> PathBuf {
        self.0.join("risk.yaml")
    }

    /// Files other than the risk config: experiment state the command wrote.
    fn state_files(&self) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(&self.0)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|name| name != "risk.yaml")
            .collect();
        names.sort();
        names
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Runs `mm trade` on Lighter for experiment `exp-cli` with the canary risk config in `dir`.
fn mm_trade(dir: &TempDir, extra: &[&str], approval: Option<&str>) -> Output {
    mm_trade_symbol(dir, "NET-USDC", extra, approval)
}

fn mm_trade_symbol(dir: &TempDir, symbol: &str, extra: &[&str], approval: Option<&str>) -> Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_mm"));
    for var in SCRUBBED_ENV {
        cmd.env_remove(var);
    }
    if let Some(value) = approval {
        cmd.env("MM_LIVE_TRADING_APPROVED", value);
    }
    cmd.args([
        "trade", "--venue", "lighter", "--symbol", symbol, "--feeds", "lighter",
    ])
    .args(["--experiment-id", "exp-cli", "--state-dir"])
    .arg(&dir.0)
    .arg("--risk-config")
    .arg(dir.risk_config())
    .args(extra)
    .output()
    .expect("spawn mm trade")
}

fn stderr(out: &Output) -> String {
    String::from_utf8_lossy(&out.stderr).into_owned()
}

fn halt_experiment(state_dir: &Path, file_name: &str) {
    let mut latch = ExperimentRiskLatch::open(ExperimentLatchConfig {
        state_path: state_dir.join(file_name),
        experiment_id: "exp-cli".into(),
        max_experiment_loss_e8: 35 * SCALE,
        start_equity_e8: 1_000 * SCALE as i128,
    })
    .unwrap();
    latch
        .latch_halt("experiment loss 3501000000 >= cap 3500000000")
        .unwrap();
}

#[test]
fn live_trading_refuses_to_start_without_both_the_flag_and_the_env_approval() {
    let dir = TempDir::new("signoff");
    let cases: [(&[&str], Option<&str>); 3] = [
        (&[], Some("1")),
        (&["--i-accept-live-trading"], None),
        (&["--i-accept-live-trading"], Some("true")),
    ];
    for (flags, approval) in cases {
        let out = mm_trade(&dir, flags, approval);
        let err = stderr(&out);
        assert_eq!(
            out.status.code(),
            Some(1),
            "flags={flags:?} env={approval:?}: {err}"
        );
        assert!(
            err.contains("REFUSING live trading")
                && err.contains("--i-accept-live-trading")
                && err.contains("MM_LIVE_TRADING_APPROVED=1"),
            "flags={flags:?} env={approval:?}: {err}"
        );
    }
    assert!(
        dir.state_files().is_empty(),
        "a refused start must not write experiment state: {:?}",
        dir.state_files()
    );

    let both = mm_trade(&dir, &["--i-accept-live-trading", "--dry-run"], Some("1"));
    assert_eq!(
        both.status.code(),
        Some(2),
        "live and dry-run are exclusive: {}",
        stderr(&both)
    );
}

#[test]
fn loss_caps_outside_30_to_40_dollars_and_looser_risk_configs_are_rejected() {
    let dir = TempDir::new("cap");
    for cap in ["40.01", "41", "29.99", "100"] {
        let out = mm_trade(&dir, &["--dry-run", "--max-loss-usd", cap], None);
        let err = stderr(&out);
        assert_eq!(out.status.code(), Some(1), "cap {cap}: {err}");
        assert!(err.contains("outside the canary range"), "cap {cap}: {err}");
    }

    // The guard's in-memory session limit must not be looser than the experiment cap.
    let loose = dir.0.join("loose.yaml");
    std::fs::write(
        &loose,
        CANARY_RISK_YAML.replace(
            "max_daily_loss_e8: 3500000000",
            "max_daily_loss_e8: 25000000000",
        ),
    )
    .unwrap();
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_mm"));
    for var in SCRUBBED_ENV {
        cmd.env_remove(var);
    }
    let out = cmd
        .args([
            "trade", "--venue", "lighter", "--symbol", "NET-USDC", "--feeds", "lighter",
        ])
        .args(["--experiment-id", "exp-cli", "--dry-run", "--state-dir"])
        .arg(&dir.0)
        .arg("--risk-config")
        .arg(&loose)
        .output()
        .unwrap();
    let err = stderr(&out);
    assert_eq!(out.status.code(), Some(1), "{err}");
    assert!(err.contains("looser than the experiment cap"), "{err}");
}

#[test]
fn a_halted_experiment_exits_42_before_loading_any_credentials() {
    let dir = TempDir::new("halted");
    halt_experiment(&dir.0, "exp_exp-cli.risk.json");

    // Live sign-off is complete but no Lighter credentials exist: the halt must win first.
    let live = mm_trade(&dir, &["--i-accept-live-trading"], Some("1"));
    let err = stderr(&live);
    assert_eq!(live.status.code(), Some(RISK_HALT_EXIT_CODE), "{err}");
    assert!(err.contains("already HALTED"), "{err}");
    assert!(
        !err.contains("LIGHTER"),
        "no credential may be looked up: {err}"
    );

    // The pre-flight dry run reports the same dead experiment, without writing a dry-run latch.
    let dry = mm_trade(&dir, &["--dry-run"], None);
    assert_eq!(
        dry.status.code(),
        Some(RISK_HALT_EXIT_CODE),
        "{}",
        stderr(&dry)
    );
    assert_eq!(
        dir.state_files(),
        vec!["exp_exp-cli.risk.json", "exp_exp-cli.risk.json.lock"]
    );
}

#[test]
fn a_live_start_without_venue_credentials_fails_loudly_and_writes_no_state() {
    let dir = TempDir::new("no_creds");
    let out = mm_trade(&dir, &["--i-accept-live-trading"], Some("1"));
    let err = stderr(&out);
    assert_eq!(out.status.code(), Some(1), "{err}");
    assert!(err.contains("--lighter-account-index"), "{err}");
    assert!(dir.state_files().is_empty(), "{:?}", dir.state_files());
}

#[test]
fn a_live_lighter_symbol_without_a_usd_stablecoin_quote_is_refused_before_credentials() {
    let dir = TempDir::new("quote");
    let out = mm_trade_symbol(&dir, "NET-EUR", &["--i-accept-live-trading"], Some("1"));
    let err = stderr(&out);
    assert_eq!(out.status.code(), Some(1), "{err}");
    assert!(err.contains("USDC or USDT"), "{err}");
    assert!(
        !err.contains("--lighter-account-index"),
        "the quote check must come before credentials: {err}"
    );
    assert!(dir.state_files().is_empty(), "{:?}", dir.state_files());
}

#[test]
fn misconfigured_telemetry_is_refused_before_any_credential_or_state() {
    let dir = TempDir::new("telemetry");
    // Live sign-off is complete and no Lighter credentials exist: the telemetry check (no
    // MM_API_TOKEN) must fail first.
    let out = mm_trade(
        &dir,
        &[
            "--i-accept-live-trading",
            "--telemetry-url",
            "https://mm.example.workers.dev",
            "--host",
            "mm-test",
        ],
        Some("1"),
    );
    let err = stderr(&out);
    assert_eq!(out.status.code(), Some(1), "{err}");
    assert!(err.contains("MM_API_TOKEN"), "{err}");
    assert!(
        !err.contains("--lighter-account-index"),
        "telemetry must be validated before credentials: {err}"
    );
    assert!(dir.state_files().is_empty(), "{:?}", dir.state_files());
}

/// Writes a minimal valid `SignalModelArtifact` for `venue` / `symbol` into `dir`.
fn write_model(dir: &TempDir, name: &str, venue: VenueId, symbol: &str) -> PathBuf {
    let artifact = SignalModelArtifact {
        schema_version: SIGNAL_MODEL_SCHEMA_VERSION,
        target_venue: venue,
        symbol: symbol.to_string(),
        primary_horizon_ms: 500,
        sample_ms: 250,
        ensemble_kind: EnsembleKind::Ridge,
        chosen_lambda: 0.5,
        intercept: 0.0,
        include_intercept_in_signal: false,
        features: vec![ModelFeatureSpec {
            name: "obi_l1".to_string(),
            mean: 0.0,
            std: 0.5,
            weight: 1.0,
        }],
        feature_config: SignalFeatureConfig::for_target(venue),
        required_streams: RequiredStreams { funding: false },
        regime_gates: None,
        provenance: ModelProvenance {
            git_sha: None,
            dataset_index_sha256: None,
            oos_ic: None,
            deflated_sharpe: None,
            psr_prob: None,
            ledger_trials: 1,
            train_samples: 500,
            val_samples: 250,
            test_samples: 250,
        },
    };
    let path = dir.0.join(name);
    artifact.write_json_file(&path).unwrap();
    path
}

#[test]
fn stacked_signal_strategies_take_a_validated_model_before_any_credential() {
    let dir = TempDir::new("model");
    let lighter = write_model(&dir, "lighter.json", VenueId::Lighter, "NET-USDC");
    let gate = write_model(&dir, "gate.json", VenueId::GateFutures, "NET-USDC");
    let btc = write_model(&dir, "btc.json", VenueId::Lighter, "BTC-USDC");
    let garbage = dir.0.join("garbage.json");
    std::fs::write(&garbage, "{not a model").unwrap();
    let (lighter, gate, btc, garbage) = (
        lighter.to_str().unwrap(),
        gate.to_str().unwrap(),
        btc.to_str().unwrap(),
        garbage.to_str().unwrap(),
    );

    // Live sign-off is complete and no Lighter credentials exist, so the model check must fail
    // first.
    let cases: [(&[&str], &str); 6] = [
        (&["--strategy", "stacked-signal-maker"], "requires --model"),
        (&["--strategy", "stacked-signal-taker"], "requires --model"),
        (
            &["--strategy", "lead-lag-maker", "--model", lighter],
            "only valid for model-backed strategies",
        ),
        (
            &["--strategy", "stacked-signal-maker", "--model", gate],
            "targets venue 'gate-futures'",
        ),
        (
            &["--strategy", "stacked-signal-taker", "--model", btc],
            "targets symbol 'BTC-USDC'",
        ),
        (
            &["--strategy", "stacked-signal-maker", "--model", garbage],
            "failed to load SignalModelArtifact",
        ),
    ];
    for (flags, expect) in cases {
        let args = [&["--i-accept-live-trading"], flags].concat();
        let out = mm_trade(&dir, &args, Some("1"));
        let err = stderr(&out);
        assert_eq!(out.status.code(), Some(1), "{flags:?}: {err}");
        assert!(err.contains(expect), "{flags:?}: {err}");
        assert!(
            !err.contains("--lighter-account-index"),
            "{flags:?}: the model must be checked before credentials: {err}"
        );
    }

    // A matching model builds either stacked strategy; the start then stops at credentials.
    for strategy in ["stacked-signal-maker", "stacked-signal-taker"] {
        let out = mm_trade(
            &dir,
            &[
                "--i-accept-live-trading",
                "--strategy",
                strategy,
                "--model",
                lighter,
            ],
            Some("1"),
        );
        let err = stderr(&out);
        assert_eq!(out.status.code(), Some(1), "{strategy}: {err}");
        assert!(err.contains("--lighter-account-index"), "{strategy}: {err}");
    }
    // Only the model files: no experiment state was written.
    assert_eq!(
        dir.state_files(),
        vec!["btc.json", "garbage.json", "gate.json", "lighter.json"]
    );
}
