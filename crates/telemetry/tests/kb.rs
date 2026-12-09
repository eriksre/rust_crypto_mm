//! Knowledge-base parsing/validation on the repository's real `knowledge/*.md`, malformed inputs,
//! and the `POST /api/knowledge/sync` contract against a local mock Worker.

use std::collections::{BTreeSet, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use mm_telemetry::control_plane::RetryPolicy;
use mm_telemetry::kb::{
    KbError, KnowledgeBase, KnowledgeStatus, MAX_ENTRIES_PER_SYNC, push_sync, sync_request_bodies,
};
use mm_telemetry::utc::days_from_civil;
use mm_telemetry::{ApiToken, ControlPlaneEndpoint};
use serde_json::Value;
use wiremock::matchers::{header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const DAY_MS: i64 = 86_400_000;

fn repo_knowledge() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../knowledge")
}

fn real_kb() -> KnowledgeBase {
    KnowledgeBase::load(&repo_knowledge()).expect("repository knowledge/ loads")
}

// --------------------------------------------------------------------------------------------
// The repository's real knowledge base
// --------------------------------------------------------------------------------------------

#[test]
fn repository_knowledge_base_validates_clean() {
    let issues = real_kb().validate();
    assert!(
        issues.is_empty(),
        "knowledge/ has validation issues:\n{}",
        issues
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("\n")
    );
}

#[test]
fn repository_entries_parse_with_ids_matching_their_files() {
    let kb = real_kb();
    let mut ids = HashSet::new();
    for status in KnowledgeStatus::ALL {
        let of_status: Vec<_> = kb.entries().iter().filter(|e| e.status == status).collect();
        assert!(!of_status.is_empty(), "no {status} entries parsed");
        for e in of_status {
            assert!(
                e.id.starts_with(status.id_prefix()),
                "{} in {}",
                e.id,
                status.file_name()
            );
            assert!(ids.insert(e.id.clone()), "duplicate {}", e.id);
            assert!(!e.title.is_empty() && !e.body.is_empty());
        }
    }
}

#[test]
fn m010_parses_completely_without_bleeding_into_neighbours() {
    let kb = real_kb();
    let m010 = kb
        .entries()
        .iter()
        .find(|e| e.id == "M-010")
        .expect("M-010 exists");
    assert_eq!(m010.status, KnowledgeStatus::Measured);
    assert!(
        m010.title.starts_with("Live AWS Tokyo"),
        "title: {}",
        m010.title
    );
    assert_eq!(
        m010.dated_at_ms(),
        Some(days_from_civil(2026, 12, 9) * DAY_MS)
    );
    assert!(m010.field("command").unwrap().value.contains("cyclictest"));
    assert!(m010.field("sample size").is_some());
    // Both "Finding — …" sections and the RTT table are kept in the body.
    let findings = m010
        .fields
        .iter()
        .filter(|f| f.name.starts_with("Finding"))
        .count();
    assert_eq!(findings, 2);
    assert!(m010.body.contains("| **Binance Futures** |"));
    assert!(m010.body.contains("Lighter"));

    // M-009's fenced bash block stays inside M-009 and does not leak into M-010.
    let m009 = kb.entries().iter().find(|e| e.id == "M-009").unwrap();
    assert!(
        m009.field("command")
            .unwrap()
            .value
            .contains("cargo bench -p mm-core")
    );
    assert!(!m009.body.contains("M-010"));
    assert!(!m010.body.contains("### "));
}

#[test]
fn real_sync_payload_matches_worker_knowledge_entry_input() {
    let kb = real_kb();
    let entries = kb.sync_entries().expect("valid KB produces sync entries");
    assert_eq!(entries.len(), kb.entries().len());

    let bodies = sync_request_bodies(&entries);
    assert_eq!(bodies.len(), 1, "current KB fits one request");
    let payload: Value = serde_json::from_slice(&bodies[0].1).unwrap();
    let rows = payload["entries"].as_array().unwrap();
    // KnowledgeEntryInput in infra/cloudflare/src/index.ts.
    let expected: BTreeSet<&str> = [
        "id",
        "status",
        "title",
        "body",
        "evidence_ref",
        "updated_at",
    ]
    .into();
    for row in rows {
        let keys: BTreeSet<&str> = row
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(keys, expected);
        let status = row["status"].as_str().unwrap();
        assert!(["MEASURED", "ASSUMPTION", "HYPOTHESIS", "REFUTED"].contains(&status));
    }

    let m010 = rows.iter().find(|r| r["id"] == "M-010").unwrap();
    assert_eq!(m010["status"], "MEASURED");
    assert_eq!(m010["updated_at"], days_from_civil(2026, 12, 9) * DAY_MS);
    assert!(
        m010["evidence_ref"]
            .as_str()
            .unwrap()
            .starts_with("knowledge/measured.md:")
    );

    // Undated statuses leave updated_at to the Worker (null), never a fabricated date.
    let a001 = rows.iter().find(|r| r["id"] == "A-001").unwrap();
    assert!(a001["updated_at"].is_null());
}

#[test]
fn status_summary_lists_highest_numbered_ids_first() {
    let summary = real_kb().summary(3);
    assert_eq!(summary.issues, 0);
    assert_eq!(summary.by_status.len(), 4);
    assert_eq!(
        summary.total,
        summary.by_status.iter().map(|s| s.count).sum::<usize>()
    );
    for s in &summary.by_status {
        assert!(s.recent_ids.len() <= 3);
        let nums: Vec<u32> = s
            .recent_ids
            .iter()
            .map(|id| id[2..].parse().unwrap())
            .collect();
        assert!(
            nums.windows(2).all(|w| w[0] > w[1]),
            "{:?} not descending",
            s.recent_ids
        );
    }
}

// --------------------------------------------------------------------------------------------
// Malformed knowledge bases
// --------------------------------------------------------------------------------------------

static SEQ: AtomicU64 = AtomicU64::new(0);

struct TempKb(PathBuf);

impl Drop for TempKb {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

const MEASURED: &str = "# Measured\n\n---\n\n### M-001: Probe\n- **Status:** `MEASURED`\n- **Date (UTC):** 2026-12-08\n- **Git SHA:** `abc1234`\n- **Command / Probe:** `probe.sh`\n- **Sample Size (N):** 100\n- **Finding:** 1 ms\n- **Implication:** fine\n";
const ASSUMPTIONS: &str = "### A-001: Belief\n- **Status:** `ASSUMPTION` (Priority: **High**)\n- **Claim:** x\n- **Basis:** docs\n- **Risk If Wrong:** loss\n- **Falsification Test:** measure it\n";
const HYPOTHESES: &str = "### H-001: Edge\n- **Status:** `HYPOTHESIS`\n- **Target Venues & Horizon:** gate, 1s\n- **Mechanism:** lag\n- **Expected Edge:** 2 bps\n- **Required Data / Features:** bbo\n- **Falsification Criterion:** net < 0 OOS\n";
const REFUTED: &str = "### R-001: Dead end\n- **Status:** `REFUTED`\n- **Original Claim:** y\n- **Date Refuted:** `2026-12-08`\n- **Evidence:** log\n- **Why It Failed:** fees\n- **What Replaced It:** nothing\n";

/// Writes a minimal valid KB with `measured.md` replaced by `measured`.
fn kb_with(measured: &str) -> (TempKb, KnowledgeBase) {
    kb_with_files([measured, ASSUMPTIONS, HYPOTHESES, REFUTED])
}

fn kb_with_files(contents: [&str; 4]) -> (TempKb, KnowledgeBase) {
    let dir = std::env::temp_dir().join(format!(
        "mm_kb_test_{}_{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).unwrap();
    for (status, content) in KnowledgeStatus::ALL.iter().zip(contents) {
        std::fs::write(dir.join(status.file_name()), content).unwrap();
    }
    let kb = KnowledgeBase::load(&dir).unwrap();
    (TempKb(dir), kb)
}

fn issue_messages(kb: &KnowledgeBase) -> Vec<String> {
    kb.validate().iter().map(ToString::to_string).collect()
}

fn assert_single_issue(kb: &KnowledgeBase, needle: &str) {
    let issues = issue_messages(kb);
    assert_eq!(
        issues.len(),
        1,
        "expected exactly one issue containing {needle:?}, got {issues:#?}"
    );
    assert!(
        issues[0].contains(needle),
        "{:?} does not mention {needle:?}",
        issues[0]
    );
}

#[test]
fn minimal_fixture_is_valid() {
    let (_d, kb) = kb_with(MEASURED);
    assert!(kb.validate().is_empty(), "{:#?}", issue_messages(&kb));
    assert_eq!(kb.entries().len(), 4);
}

#[test]
fn measured_entry_missing_sample_size_is_reported_with_location() {
    let (_d, kb) = kb_with(&MEASURED.replace("- **Sample Size (N):** 100\n", ""));
    assert_single_issue(
        &kb,
        "knowledge/measured.md:5 [M-001] missing required MEASURED field `Sample Size (N)`",
    );
}

#[test]
fn assumption_and_hypothesis_need_a_falsification_rule() {
    let (_d, kb) = kb_with_files([
        MEASURED,
        &ASSUMPTIONS.replace("- **Falsification Test:** measure it\n", ""),
        &HYPOTHESES.replace("- **Falsification Criterion:** net < 0 OOS\n", ""),
        REFUTED,
    ]);
    let issues = issue_messages(&kb);
    assert_eq!(issues.len(), 2, "{issues:#?}");
    assert!(issues[0].contains("[A-001] missing required ASSUMPTION field `Falsification Test`"));
    assert!(
        issues[1].contains("[H-001] missing required HYPOTHESIS field `Falsification Criterion`")
    );
}

#[test]
fn duplicate_ids_are_reported() {
    let dup = format!(
        "{MEASURED}\n{}",
        &MEASURED[MEASURED.find("### ").unwrap()..]
    );
    let (_d, kb) = kb_with(&dup);
    assert_single_issue(
        &kb,
        "duplicate ID (first defined at knowledge/measured.md:5)",
    );
}

#[test]
fn status_must_match_the_file() {
    let (_d, kb) = kb_with(&MEASURED.replace("`MEASURED`", "`HYPOTHESIS`"));
    assert_single_issue(&kb, "Status `HYPOTHESIS` does not match measured.md");
}

#[test]
fn id_prefix_must_match_the_file() {
    let (_d, kb) = kb_with(&MEASURED.replace("### M-001", "### A-099"));
    assert_single_issue(&kb, "[A-099] ID prefix does not match measured.md");
}

#[test]
fn malformed_heading_is_reported_once_without_cascading() {
    let (_d, kb) = kb_with(&MEASURED.replace("### M-001: Probe", "### M001 Probe"));
    assert_single_issue(
        &kb,
        "knowledge/measured.md:5 entry heading must be `### M-NNN: Title`",
    );
}

#[test]
fn field_outside_an_entry_is_reported() {
    let (_d, kb) = kb_with(&MEASURED.replace("---\n", "---\n- **Status:** `MEASURED`\n"));
    assert_single_issue(&kb, "field line outside of any `### ID: Title` entry");
}

#[test]
fn empty_field_and_undated_measurement_are_reported() {
    let (_d, kb) = kb_with(
        &MEASURED
            .replace("- **Finding:** 1 ms", "- **Finding:**")
            .replace("2026-12-08", "yesterday"),
    );
    let issues = issue_messages(&kb);
    assert_eq!(issues.len(), 2, "{issues:#?}");
    assert!(issues[0].contains("field `Date (UTC)` has no valid YYYY-MM-DD date"));
    assert!(issues[1].contains("field `Finding` is empty"));
}

#[test]
fn unclosed_code_fence_is_reported() {
    let (_d, kb) = kb_with(&MEASURED.replace(
        "- **Finding:** 1 ms",
        "- **Finding:**\n  ```bash\n  echo never closed",
    ));
    let issues = issue_messages(&kb);
    // The open fence swallows the rest of the file, so the later Implication field is gone too.
    assert_eq!(issues.len(), 2, "{issues:#?}");
    assert!(
        issues
            .iter()
            .any(|i| i.contains("measured.md:12 code fence opened here is never closed"))
    );
    assert!(
        issues
            .iter()
            .any(|i| i.contains("missing required MEASURED field `Implication`"))
    );
}

#[test]
fn invalid_knowledge_base_refuses_to_sync() {
    let (_d, kb) = kb_with(&MEASURED.replace("- **Git SHA:** `abc1234`\n", ""));
    match kb.sync_entries() {
        Err(KbError::Invalid(issues)) => {
            assert_eq!(issues.len(), 1);
            assert!(issues[0].message.contains("Git SHA"));
        }
        other => panic!("expected KbError::Invalid, got {other:?}"),
    }
}

#[test]
fn missing_status_file_is_an_error() {
    let (dir, _kb) = kb_with(MEASURED);
    std::fs::remove_file(dir.0.join("refuted.md")).unwrap();
    assert!(matches!(
        KnowledgeBase::load(&dir.0),
        Err(KbError::Read { .. })
    ));
}

#[test]
fn large_syncs_split_by_entry_count() {
    let mut measured = String::new();
    for i in 1..=(MAX_ENTRIES_PER_SYNC + 10) {
        measured.push_str(
            &MEASURED[MEASURED.find("### ").unwrap()..].replace("M-001", &format!("M-{i:03}")),
        );
        measured.push('\n');
    }
    let (_d, kb) = kb_with(&measured);
    let entries = kb.sync_entries().unwrap();
    let bodies = sync_request_bodies(&entries);
    let counts: Vec<usize> = bodies.iter().map(|(n, _)| *n).collect();
    assert_eq!(
        counts,
        vec![MAX_ENTRIES_PER_SYNC, entries.len() - MAX_ENTRIES_PER_SYNC]
    );
}

// --------------------------------------------------------------------------------------------
// Sync against a mock Worker
// --------------------------------------------------------------------------------------------

const TOKEN: &str = "kb-sync-token-0123456789";

fn fast_retry() -> RetryPolicy {
    RetryPolicy {
        max_attempts: 2,
        initial_backoff: Duration::from_millis(10),
        max_backoff: Duration::from_millis(20),
    }
}

#[tokio::test]
async fn sync_posts_real_entries_with_bearer_auth() {
    let server = MockServer::start().await;
    let entries = real_kb().sync_entries().unwrap();
    Mock::given(method("POST"))
        .and(path("/api/knowledge/sync"))
        .and(header("authorization", format!("Bearer {TOKEN}").as_str()))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({ "ok": true, "synced": entries.len() })),
        )
        .expect(1)
        .mount(&server)
        .await;

    let report = push_sync(
        &ControlPlaneEndpoint::parse(&server.uri()).unwrap(),
        &ApiToken::new(TOKEN).unwrap(),
        &entries,
        Duration::from_secs(2),
        fast_retry(),
    )
    .await
    .unwrap();
    assert_eq!((report.entries, report.requests), (entries.len(), 1));

    let sent: Value =
        serde_json::from_slice(&server.received_requests().await.unwrap()[0].body).unwrap();
    assert_eq!(sent["entries"].as_array().unwrap().len(), entries.len());
}

#[tokio::test]
async fn sync_fails_loudly_on_auth_rejection_and_count_mismatch() {
    let endpoint_for = |s: &MockServer| ControlPlaneEndpoint::parse(&s.uri()).unwrap();
    let token = ApiToken::new(TOKEN).unwrap();
    let entries = real_kb().sync_entries().unwrap();

    let unauthorized = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(401).set_body_json(
            serde_json::json!({ "error": "unauthorized", "message": "Invalid Bearer token" }),
        ))
        .expect(1)
        .mount(&unauthorized)
        .await;
    let err = push_sync(
        &endpoint_for(&unauthorized),
        &token,
        &entries,
        Duration::from_secs(2),
        fast_retry(),
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("HTTP 401"), "{err}");
    assert!(
        !err.to_string().contains(TOKEN),
        "token leaked into error: {err}"
    );

    let short = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({ "ok": true, "synced": 1 })),
        )
        .mount(&short)
        .await;
    let err = push_sync(
        &endpoint_for(&short),
        &token,
        &entries,
        Duration::from_secs(2),
        fast_retry(),
    )
    .await
    .unwrap_err();
    assert!(matches!(err, KbError::UnexpectedResponse { .. }), "{err}");
}

#[test]
fn dates_on_or_before_the_epoch_fail_validation_like_the_worker_would() {
    for date in ["1970-01-01", "0026-12-09"] {
        let (_d, kb) = kb_with(&MEASURED.replace("2026-12-08", date));
        assert_single_issue(&kb, "has no valid YYYY-MM-DD date after 1970-01-01");
        assert!(matches!(kb.sync_entries(), Err(KbError::Invalid(_))));
    }
}

#[test]
fn required_fields_match_by_name_not_by_prefix() {
    // `Status Notes` is not `Status`; `Date Refuted` is not `Date`.
    let (_d, kb) = kb_with(
        &MEASURED
            .replace("- **Status:**", "- **Status Notes:**")
            .replace("- **Date (UTC):**", "- **Date Refuted:**"),
    );
    let issues = issue_messages(&kb);
    assert!(
        issues
            .iter()
            .any(|i| i.contains("missing required MEASURED field `Status`")),
        "{issues:#?}"
    );
    assert!(
        issues
            .iter()
            .any(|i| i.contains("missing required MEASURED field `Date (UTC)`")),
        "{issues:#?}"
    );

    // Qualified names still count: `Finding — Host` is a Finding, `Command` a Command / Probe.
    let (_d, kb) = kb_with(
        &MEASURED
            .replace("- **Finding:**", "- **Finding — Host Tuning:**")
            .replace("- **Command / Probe:**", "- **Command:**"),
    );
    assert!(kb.validate().is_empty(), "{:#?}", issue_messages(&kb));
}

#[tokio::test]
async fn an_empty_knowledge_base_refuses_to_report_a_successful_sync() {
    let server = MockServer::start().await;
    let err = push_sync(
        &ControlPlaneEndpoint::parse(&server.uri()).unwrap(),
        &ApiToken::new(TOKEN).unwrap(),
        &[],
        Duration::from_secs(2),
        fast_retry(),
    )
    .await
    .unwrap_err();
    assert!(matches!(err, KbError::NothingToSync), "{err}");
}

#[tokio::test]
async fn an_unexpected_success_body_is_truncated_in_the_error() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_string("<html>".repeat(200_000)))
        .mount(&server)
        .await;
    let entries = real_kb().sync_entries().unwrap();
    let err = push_sync(
        &ControlPlaneEndpoint::parse(&server.uri()).unwrap(),
        &ApiToken::new(TOKEN).unwrap(),
        &entries,
        Duration::from_secs(5),
        fast_retry(),
    )
    .await
    .unwrap_err();
    let KbError::UnexpectedResponse { body, .. } = &err else {
        panic!("expected UnexpectedResponse, got {err}");
    };
    assert!(
        body.chars().count() <= 513,
        "{} chars kept",
        body.chars().count()
    );
}
