//! Append-only experiment ledger invariants.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use mm_telemetry::ledger::{
    self, GitState, LedgerError, ListFilter, NewRun, Verdict, parse_metrics_json,
};

static SEQ: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let p = std::env::temp_dir().join(format!(
            "mm_ledger_test_{}_{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&p);
        Self(p)
    }
    fn ledger(&self) -> PathBuf {
        self.0.join("experiments/ledger.jsonl")
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn run(command: &str, verdict: Verdict) -> NewRun {
    NewRun {
        git: GitState::explicit("b2a699d").unwrap(),
        command: command.to_string(),
        dataset: Some("tokyo 2026-12-09..2026-12-10".into()),
        venue: Some("gate-futures".into()),
        symbol: Some("BTC-USDT".into()),
        metrics_json: Some(parse_metrics_json(r#"{"net_bps": -0.4, "n": 4310}"#).unwrap()),
        verdict,
        notes: None,
    }
}

fn all(path: &Path) -> Vec<ledger::LedgerEntry> {
    ledger::list(
        path,
        ListFilter {
            verdict: None,
            limit: usize::MAX,
        },
    )
    .unwrap()
}

#[test]
fn appended_run_round_trips_with_generated_id_and_utc_timestamp() {
    let dir = TempDir::new();
    let stored = ledger::append(
        &dir.ledger(),
        run("mm replay --strategy lead-lag-maker", Verdict::Refuted),
    )
    .unwrap();

    let read = all(&dir.ledger());
    assert_eq!(read, vec![stored.clone()]);
    let e = &read[0];
    assert_eq!(e.git_sha, "b2a699d");
    assert_eq!(e.git_dirty, None, "explicit SHA has unknown dirty state");
    assert_eq!(e.verdict, Verdict::Refuted);
    assert_eq!(e.metrics_json.as_ref().unwrap()["n"], 4310);
    assert_eq!(e.notes, None);
    assert_eq!(
        uuid::Uuid::parse_str(&e.run_id).unwrap().get_version_num(),
        7
    );
    assert!(
        e.ts_utc.len() == 24 && e.ts_utc.ends_with('Z'),
        "ts_utc {}",
        e.ts_utc
    );

    let raw = std::fs::read_to_string(dir.ledger()).unwrap();
    let line: serde_json::Value = serde_json::from_str(raw.trim_end()).unwrap();
    assert!(
        line["notes"].is_null(),
        "absent optional fields are explicit null"
    );
    assert_eq!(line["verdict"], "refuted");
}

#[test]
fn appends_never_modify_earlier_bytes() {
    let dir = TempDir::new();
    ledger::append(&dir.ledger(), run("first", Verdict::Baseline)).unwrap();
    let before = std::fs::read(dir.ledger()).unwrap();
    ledger::append(&dir.ledger(), run("second", Verdict::Confirmed)).unwrap();
    let after = std::fs::read(dir.ledger()).unwrap();
    assert!(after.starts_with(&before), "earlier runs were rewritten");
    assert_eq!(after.iter().filter(|&&b| b == b'\n').count(), 2);
}

#[test]
fn partial_trailing_line_blocks_appends_and_is_left_untouched() {
    let dir = TempDir::new();
    ledger::append(&dir.ledger(), run("ok", Verdict::Baseline)).unwrap();
    let mut bytes = std::fs::read(dir.ledger()).unwrap();
    bytes.extend_from_slice(b"{\"run_id\":\"crashed-mid-wri");
    std::fs::write(dir.ledger(), &bytes).unwrap();

    let err = ledger::append(&dir.ledger(), run("next", Verdict::Confirmed)).unwrap_err();
    assert!(matches!(err, LedgerError::PartialTail { .. }), "{err}");
    assert_eq!(
        std::fs::read(dir.ledger()).unwrap(),
        bytes,
        "refused append must not write"
    );

    let err = ledger::list(
        &dir.ledger(),
        ListFilter {
            verdict: None,
            limit: 10,
        },
    )
    .unwrap_err();
    assert!(
        matches!(err, LedgerError::Corrupt { line: 2, .. }),
        "readers must name the bad line: {err}"
    );
}

#[test]
fn list_filters_by_verdict_and_keeps_most_recent_in_order() {
    let dir = TempDir::new();
    let verdicts = [
        Verdict::Baseline,
        Verdict::Refuted,
        Verdict::Confirmed,
        Verdict::Refuted,
        Verdict::Inconclusive,
        Verdict::Refuted,
    ];
    for (i, v) in verdicts.into_iter().enumerate() {
        ledger::append(&dir.ledger(), run(&format!("run-{i}"), v)).unwrap();
    }

    let refuted = ledger::list(
        &dir.ledger(),
        ListFilter {
            verdict: Some(Verdict::Refuted),
            limit: 2,
        },
    )
    .unwrap();
    let cmds: Vec<&str> = refuted.iter().map(|e| e.command.as_str()).collect();
    assert_eq!(cmds, vec!["run-3", "run-5"]);

    let last_three = ledger::list(
        &dir.ledger(),
        ListFilter {
            verdict: None,
            limit: 3,
        },
    )
    .unwrap();
    let cmds: Vec<&str> = last_three.iter().map(|e| e.command.as_str()).collect();
    assert_eq!(cmds, vec!["run-3", "run-4", "run-5"]);

    let none = ledger::list(
        &dir.ledger(),
        ListFilter {
            verdict: Some(Verdict::Invalid),
            limit: 5,
        },
    )
    .unwrap();
    assert!(none.is_empty());
}

#[test]
fn concurrent_appends_produce_whole_unique_lines() {
    let dir = TempDir::new();
    let path = dir.ledger();
    let threads: Vec<_> = (0..8)
        .map(|t| {
            let path = path.clone();
            std::thread::spawn(move || {
                for i in 0..25 {
                    let mut r = run(&format!("t{t}-{i}"), Verdict::Inconclusive);
                    r.notes = Some("x".repeat(4096));
                    ledger::append(&path, r).unwrap();
                }
            })
        })
        .collect();
    for t in threads {
        t.join().unwrap();
    }
    let entries = all(&path);
    assert_eq!(entries.len(), 200);
    let ids: HashSet<_> = entries.iter().map(|e| e.run_id.clone()).collect();
    assert_eq!(ids.len(), 200, "run_id must be unique");
}

#[test]
fn bad_inputs_are_rejected_before_anything_is_written() {
    let dir = TempDir::new();
    assert!(
        parse_metrics_json("[1,2]").is_err(),
        "metrics must be an object"
    );
    assert!(parse_metrics_json("{not json").is_err());
    assert!(GitState::explicit("not-a-sha").is_err());

    let mut blank = run("   ", Verdict::Baseline);
    assert!(ledger::append(&dir.ledger(), blank.clone()).is_err());
    blank.command = "ok".into();
    blank.venue = Some(" ".into());
    assert!(ledger::append(&dir.ledger(), blank).is_err());
    assert!(
        !dir.ledger().exists(),
        "rejected runs must not create the ledger"
    );

    assert!("REFUTED".parse::<Verdict>().is_ok());
    assert!("maybe".parse::<Verdict>().is_err());
}

#[test]
fn missing_ledger_is_an_explicit_error() {
    let dir = TempDir::new();
    let err = ledger::list(
        &dir.ledger(),
        ListFilter {
            verdict: None,
            limit: 5,
        },
    )
    .unwrap_err();
    assert!(matches!(err, LedgerError::Missing { .. }), "{err}");
}

#[test]
fn git_state_detects_the_current_checkout() {
    let repo = Path::new(env!("CARGO_MANIFEST_DIR"));
    let git = GitState::detect(repo).unwrap();
    assert_eq!(git.sha.len(), 40);
    assert!(git.sha.bytes().all(|b| b.is_ascii_hexdigit()));
    assert!(git.dirty.is_some());
}
