//! End-to-end checks of `mm kb`, `mm ledger`, global log flags and telemetry fail-closed config,
//! run through the real `mm` binary.

use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU64, Ordering};

use serde_json::Value;

static SEQ: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let p = std::env::temp_dir().join(format!(
            "mm_cli_obs_{label}_{}_{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        Self(p)
    }
    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn knowledge_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../knowledge")
}

/// `mm` with every ambient observability env var cleared so the host shell can't leak in.
fn mm() -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_mm"));
    for var in [
        "MM_API_TOKEN",
        "MM_TELEMETRY_URL",
        "MM_CONTROL_PLANE_URL",
        "MM_HOST",
        "MM_LOG_FORMAT",
        "MM_LOG_FILE",
        "RUST_LOG",
    ] {
        cmd.env_remove(var);
    }
    cmd
}

fn run(cmd: &mut Command) -> Output {
    cmd.output().expect("spawn mm")
}

fn stdout(o: &Output) -> String {
    String::from_utf8_lossy(&o.stdout).into_owned()
}

fn stderr(o: &Output) -> String {
    String::from_utf8_lossy(&o.stderr).into_owned()
}

#[test]
fn kb_status_json_reports_all_statuses_and_validate_passes_on_repo() {
    let out = run(mm()
        .args(["kb", "status", "--json", "--dir"])
        .arg(knowledge_dir()));
    assert!(out.status.success(), "{}", stderr(&out));
    let summary: Value = serde_json::from_str(&stdout(&out)).expect("status --json is JSON");
    assert_eq!(summary["issues"], 0);
    let statuses: Vec<&str> = summary["by_status"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["status"].as_str().unwrap())
        .collect();
    assert_eq!(
        statuses,
        ["MEASURED", "ASSUMPTION", "HYPOTHESIS", "REFUTED"]
    );

    let out = run(mm().args(["kb", "validate", "--dir"]).arg(knowledge_dir()));
    assert!(out.status.success(), "{}{}", stdout(&out), stderr(&out));
}

#[test]
fn kb_validate_exits_nonzero_and_names_each_malformed_entry() {
    let dir = TempDir::new("kb_bad");
    for file in [
        "measured.md",
        "assumptions.md",
        "hypotheses.md",
        "refuted.md",
    ] {
        std::fs::copy(knowledge_dir().join(file), dir.path().join(file)).unwrap();
    }
    let measured = std::fs::read_to_string(dir.path().join("measured.md")).unwrap();
    std::fs::write(
        dir.path().join("measured.md"),
        measured.replacen("- **Git SHA:**", "- **Gitt SHA:**", 1)
            + "\n### M-001: Duplicate\n- **Status:** `MEASURED`\n",
    )
    .unwrap();

    let out = run(mm()
        .args(["kb", "validate", "--json", "--dir"])
        .arg(dir.path()));
    assert!(!out.status.success());
    let issues: Vec<Value> = serde_json::from_str(&stdout(&out)).unwrap();
    let messages: Vec<String> = issues
        .iter()
        .map(|i| {
            format!(
                "{} {}",
                i["id"].as_str().unwrap_or("-"),
                i["message"].as_str().unwrap()
            )
        })
        .collect();
    assert!(
        messages
            .iter()
            .any(|m| m.starts_with("M-001") && m.contains("Git SHA")),
        "{messages:#?}"
    );
    assert!(
        messages.iter().any(|m| m.contains("duplicate ID")),
        "{messages:#?}"
    );
    assert!(stderr(&out).contains("validation issue"));
}

#[test]
fn kb_sync_dry_run_prints_worker_payload_without_credentials() {
    let out = run(mm()
        .args(["kb", "sync", "--dry-run", "--dir"])
        .arg(knowledge_dir()));
    assert!(out.status.success(), "{}", stderr(&out));
    let payload: Value = serde_json::from_str(stdout(&out).trim()).expect("one JSON request body");
    let entries = payload["entries"].as_array().unwrap();
    assert!(entries.iter().any(|e| e["id"] == "M-010"));
    assert!(stderr(&out).contains("nothing sent"));
}

#[test]
fn kb_sync_fails_closed_without_token() {
    let out = run(mm()
        .args([
            "kb",
            "sync",
            "--url",
            "https://mm.example.workers.dev",
            "--dir",
        ])
        .arg(knowledge_dir()));
    assert!(!out.status.success());
    assert!(stderr(&out).contains("MM_API_TOKEN"), "{}", stderr(&out));
}

#[test]
fn kb_sync_checks_destination_and_token_before_reading_the_knowledge_base() {
    let out = run(mm().args([
        "kb",
        "sync",
        "--url",
        "https://mm.example.workers.dev",
        "--dir",
        "/nonexistent/knowledge",
    ]));
    assert!(!out.status.success());
    assert!(
        stderr(&out).contains("MM_API_TOKEN is not set"),
        "{}",
        stderr(&out)
    );
}

#[test]
fn mm_control_plane_url_is_accepted_wherever_mm_telemetry_url_is() {
    let token = "0123456789abcdef0123";
    // kb sync: the alias is the destination (and is validated like the flag).
    let out = run(mm()
        .env("MM_CONTROL_PLANE_URL", "http://mm.example.workers.dev")
        .env("MM_API_TOKEN", token)
        .args(["kb", "sync", "--dir"])
        .arg(knowledge_dir()));
    assert!(!out.status.success());
    let err = stderr(&out);
    assert!(err.contains("MM_CONTROL_PLANE_URL"), "{err}");
    assert!(
        err.contains("plain http is only allowed for loopback"),
        "{err}"
    );

    // record: the alias turns telemetry on, so the rest of its config is required.
    let out = run(mm()
        .env("MM_CONTROL_PLANE_URL", "https://mm.example.workers.dev")
        .env("MM_API_TOKEN", token)
        .args([
            "record",
            "--venues",
            "binance-futures",
            "--symbols",
            "BTC-USDT",
            "--seconds",
            "1",
        ]));
    assert!(!out.status.success());
    let err = stderr(&out);
    assert!(
        err.contains("--host") && err.contains("MM_CONTROL_PLANE_URL"),
        "{err}"
    );

    // Both names set to different Workers is ambiguous.
    let out = run(mm()
        .env("MM_CONTROL_PLANE_URL", "https://a.example.workers.dev")
        .env("MM_TELEMETRY_URL", "https://b.example.workers.dev")
        .env("MM_API_TOKEN", token)
        .args(["kb", "sync", "--dir"])
        .arg(knowledge_dir()));
    assert!(!out.status.success());
    assert!(stderr(&out).contains("differ"), "{}", stderr(&out));
}

#[test]
fn telemetry_interval_is_bounded_at_the_flag() {
    for bad in ["0", "86401", "18446744073709551615"] {
        let out = run(mm().args([
            "record",
            "--venues",
            "binance-futures",
            "--symbols",
            "BTC-USDT",
            "--telemetry-interval-secs",
            bad,
        ]));
        assert_eq!(out.status.code(), Some(2), "{bad}: {}", stderr(&out));
        assert!(
            stderr(&out).contains("--telemetry-interval-secs"),
            "{}",
            stderr(&out)
        );
    }
}

#[test]
fn ledger_log_then_list_round_trips_through_the_cli() {
    let dir = TempDir::new("ledger");
    let ledger = dir.path().join("experiments/ledger.jsonl");
    for (cmd, verdict) in [("mm replay a", "baseline"), ("mm replay b", "refuted")] {
        let out = run(mm()
            .args(["ledger", "log", "--command", cmd, "--verdict", verdict])
            .args([
                "--venue",
                "gate-futures",
                "--metrics-json",
                r#"{"net_bps":-0.4}"#,
            ])
            .arg("--ledger")
            .arg(&ledger));
        assert!(out.status.success(), "{}", stderr(&out));
    }

    let out = run(mm()
        .args([
            "ledger",
            "list",
            "--json",
            "--verdict",
            "refuted",
            "--ledger",
        ])
        .arg(&ledger));
    assert!(out.status.success(), "{}", stderr(&out));
    let runs: Vec<Value> = serde_json::from_str(&stdout(&out)).unwrap();
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0]["command"], "mm replay b");
    assert_eq!(runs[0]["metrics_json"]["net_bps"], -0.4);
    assert_eq!(
        runs[0]["git_sha"].as_str().unwrap().len(),
        40,
        "auto-detected from the checkout"
    );

    let out = run(mm()
        .args([
            "ledger",
            "log",
            "--command",
            "x",
            "--verdict",
            "maybe",
            "--ledger",
        ])
        .arg(&ledger));
    assert!(!out.status.success(), "unknown verdicts are rejected");
}

#[test]
fn json_log_file_captures_command_failures_as_jsonl() {
    let dir = TempDir::new("logs");
    let log = dir.path().join("logs/mm.jsonl");
    let out = run(mm()
        .args(["ledger", "list", "--log-format", "json", "--log-file"])
        .arg(&log)
        .arg("--ledger")
        .arg(dir.path().join("missing.jsonl")));
    assert!(!out.status.success());

    let text = std::fs::read_to_string(&log).expect("log file written");
    let lines: Vec<Value> = text
        .lines()
        .map(|l| serde_json::from_str(l).unwrap_or_else(|e| panic!("not JSONL ({e}): {l}")))
        .collect();
    let failure = lines
        .iter()
        .find(|l| l["message"] == "mm command failed")
        .unwrap_or_else(|| panic!("no failure line in {text}"));
    assert_eq!(failure["level"], "ERROR");
    assert!(
        failure["error"]
            .as_str()
            .unwrap()
            .contains("does not exist")
    );
    // The log went to a file, so the terminal still gets the plain error.
    assert!(stderr(&out).contains("Error: ledger"), "{}", stderr(&out));
}

#[test]
fn json_logs_on_stderr_stay_pure_jsonl_when_a_command_fails() {
    let dir = TempDir::new("json_stderr");
    let out = run(mm()
        .args(["--log-format", "json", "ledger", "list", "--ledger"])
        .arg(dir.path().join("missing.jsonl")));
    assert!(!out.status.success());
    assert_eq!(out.status.code(), Some(1));
    let err = stderr(&out);
    let lines: Vec<Value> = err
        .lines()
        .map(|l| serde_json::from_str(l).unwrap_or_else(|e| panic!("not JSONL ({e}): {l}")))
        .collect();
    assert_eq!(lines.len(), 1, "{err}");
    assert_eq!(lines[0]["message"], "mm command failed");
}

#[test]
fn an_empty_mm_log_file_means_unset() {
    let out = run(mm()
        .env("MM_LOG_FILE", "")
        .args(["kb", "status", "--dir"])
        .arg(knowledge_dir()));
    assert!(out.status.success(), "{}", stderr(&out));
}

#[test]
fn live_commands_refuse_misconfigured_telemetry_before_connecting() {
    let base = [
        "--venues",
        "binance-futures",
        "--symbols",
        "BTC-USDT",
        "--seconds",
        "1",
    ];

    let out = run(mm().arg("ingest").args(base).args([
        "--telemetry-url",
        "https://mm.example.workers.dev",
        "--host",
        "mm-test",
    ]));
    assert!(!out.status.success());
    assert!(
        stderr(&out).contains("MM_API_TOKEN is not set"),
        "{}",
        stderr(&out)
    );

    let out = run(mm()
        .arg("record")
        .args(base)
        .args(["--telemetry-url", "https://mm.example.workers.dev"])
        .env("MM_API_TOKEN", "0123456789abcdef0123"));
    assert!(!out.status.success());
    assert!(stderr(&out).contains("--host"), "{}", stderr(&out));

    let out = run(mm()
        .args([
            "shadow",
            "--venues",
            "binance-futures",
            "--target-venue",
            "gate-futures",
        ])
        .args([
            "--symbol",
            "BTC-USDT",
            "--seconds",
            "1",
            "--host",
            "mm-test",
        ])
        .args(["--telemetry-url", "http://mm.example.workers.dev"])
        .env("MM_API_TOKEN", "0123456789abcdef0123"));
    assert!(!out.status.success());
    assert!(
        stderr(&out).contains("plain http is only allowed for loopback"),
        "{}",
        stderr(&out)
    );
    assert!(
        !stderr(&out).contains("0123456789abcdef0123"),
        "token leaked"
    );
}
