//! Epistemic knowledge base (`knowledge/{measured,assumptions,hypotheses,refuted}.md`).
//!
//! Each file holds entries of the form
//!
//! ```markdown
//! ### M-010: Title
//! - **Status:** `MEASURED`
//! - **Field Name:** inline value
//!   continuation lines, nested bullets, tables and fenced code belong to the field above
//! ```
//!
//! Parsing is structural (headings, fields, fences); validation applies the per-status rules from
//! `knowledge/README.md` plus the Worker's `POST /api/knowledge/sync` limits. Both report problems
//! as [`KbIssue`]s with file and line so every malformed entry surfaces in one run.

use std::collections::HashMap;
use std::fmt;
use std::io;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::control_plane::{
    ApiToken, ControlPlaneConfigError, ControlPlaneEndpoint, MAX_ERROR_BODY_CHARS, PostError,
    RetryPolicy, build_http_client, post_json, truncate_chars,
};
use crate::schema::utf16_len;
use crate::utc::find_iso_date_ms;

/// Worker limits (`LIMITS` / `knowledge_entries` CHECKs).
pub const MAX_ID_LEN: usize = 64;
pub const MAX_TITLE_LEN: usize = 256;
pub const MAX_BODY_LEN: usize = 32_768;
pub const MAX_EVIDENCE_REF_LEN: usize = 512;
pub const MAX_ENTRIES_PER_SYNC: usize = 250;
pub const KNOWLEDGE_MAX_BYTES: usize = 512 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum KnowledgeStatus {
    Measured,
    Assumption,
    Hypothesis,
    Refuted,
}

/// A field every entry of a status must carry, satisfied by a field with one of `names`
/// (exact, optionally qualified): `Command:` and `Command / Probe:` both satisfy
/// "Command / Probe", and `Finding — Host Tuning:` satisfies "Finding", but `Status Notes:`
/// does not satisfy "Status".
struct RequiredField {
    label: &'static str,
    names: &'static [&'static str],
}

const fn req(label: &'static str, names: &'static [&'static str]) -> RequiredField {
    RequiredField { label, names }
}

const MEASURED_FIELDS: &[RequiredField] = &[
    req("Status", &["status"]),
    req("Date (UTC)", &["date"]),
    req("Git SHA", &["git sha"]),
    req("Command / Probe", &["command", "probe"]),
    req("Sample Size (N)", &["sample size"]),
    req("Finding", &["finding"]),
    req("Implication", &["implication"]),
];
const ASSUMPTION_FIELDS: &[RequiredField] = &[
    req("Status", &["status"]),
    req("Claim", &["claim"]),
    req("Basis", &["basis"]),
    req("Risk If Wrong", &["risk if wrong"]),
    req(
        "Falsification Test",
        &["falsification test", "falsification criterion"],
    ),
];
const HYPOTHESIS_FIELDS: &[RequiredField] = &[
    req("Status", &["status"]),
    req("Target Venues & Horizon", &["target venues & horizon"]),
    req("Mechanism", &["mechanism"]),
    req("Expected Edge", &["expected edge"]),
    req("Required Data / Features", &["required data"]),
    req(
        "Falsification Criterion",
        &["falsification criterion", "falsification test"],
    ),
];
const REFUTED_FIELDS: &[RequiredField] = &[
    req("Status", &["status"]),
    req("Original Claim", &["original claim"]),
    req("Date Refuted", &["date refuted"]),
    req("Evidence", &["evidence"]),
    req("Why It Failed", &["why it failed"]),
    req("What Replaced It", &["what replaced it"]),
];

/// Separators that may follow a field's name to qualify it (`Date (UTC)`, `Finding — Host`,
/// `Command / Probe`).
const QUALIFIER_SEPARATORS: [&str; 5] = [" (", " — ", " – ", " - ", " / "];

/// `field_name` is `name` (ASCII case-insensitive), optionally followed by a qualifier.
fn field_name_matches(field_name: &str, name: &str) -> bool {
    let field_name = field_name.trim();
    let Some(head) = field_name.get(..name.len()) else {
        return false;
    };
    let rest = &field_name[name.len()..];
    head.eq_ignore_ascii_case(name)
        && (rest.is_empty() || QUALIFIER_SEPARATORS.iter().any(|sep| rest.starts_with(sep)))
}

impl KnowledgeStatus {
    pub const ALL: [Self; 4] = [
        Self::Measured,
        Self::Assumption,
        Self::Hypothesis,
        Self::Refuted,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Measured => "MEASURED",
            Self::Assumption => "ASSUMPTION",
            Self::Hypothesis => "HYPOTHESIS",
            Self::Refuted => "REFUTED",
        }
    }

    pub fn file_name(self) -> &'static str {
        match self {
            Self::Measured => "measured.md",
            Self::Assumption => "assumptions.md",
            Self::Hypothesis => "hypotheses.md",
            Self::Refuted => "refuted.md",
        }
    }

    pub fn id_prefix(self) -> char {
        match self {
            Self::Measured => 'M',
            Self::Assumption => 'A',
            Self::Hypothesis => 'H',
            Self::Refuted => 'R',
        }
    }

    fn parse(token: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|s| token.eq_ignore_ascii_case(s.as_str()))
    }

    fn required_fields(self) -> &'static [RequiredField] {
        match self {
            Self::Measured => MEASURED_FIELDS,
            Self::Assumption => ASSUMPTION_FIELDS,
            Self::Hypothesis => HYPOTHESIS_FIELDS,
            Self::Refuted => REFUTED_FIELDS,
        }
    }

    /// The field whose `YYYY-MM-DD` date stamps the entry (`updated_at`), if the status has one.
    fn date_field(self) -> Option<&'static str> {
        match self {
            Self::Measured => Some("date"),
            Self::Refuted => Some("date refuted"),
            Self::Assumption | Self::Hypothesis => None,
        }
    }
}

impl fmt::Display for KnowledgeStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct KnowledgeField {
    pub name: String,
    /// Inline value plus continuation lines, trimmed.
    pub value: String,
    pub line: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct KnowledgeEntry {
    pub id: String,
    pub number: u32,
    pub title: String,
    /// Status implied by the file the entry lives in.
    pub status: KnowledgeStatus,
    pub fields: Vec<KnowledgeField>,
    /// Raw markdown of the entry below its heading.
    pub body: String,
    pub file: String,
    pub line: usize,
}

impl KnowledgeEntry {
    /// First field called `name` (ASCII case-insensitive), optionally followed by a qualifier
    /// such as ` (UTC)`, ` — Host Tuning` or ` / Probe`.
    pub fn field(&self, name: &str) -> Option<&KnowledgeField> {
        self.fields
            .iter()
            .find(|f| field_name_matches(&f.name, name))
    }

    /// Repo-relative pointer to the entry's source line, shown as "Evidence:" on the dashboard.
    pub fn evidence_ref(&self) -> String {
        format!("knowledge/{}:{}", self.status.file_name(), self.line)
    }

    /// UTC-midnight epoch ms of the entry's date field (MEASURED / REFUTED only). Dates on or
    /// before 1970-01-01 are `None`: the Worker requires `updated_at >= 1`.
    pub fn dated_at_ms(&self) -> Option<i64> {
        let name = self.status.date_field()?;
        find_iso_date_ms(&self.field(name)?.value).filter(|&ms| ms >= 1)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct KbIssue {
    pub file: String,
    pub line: usize,
    pub id: Option<String>,
    pub message: String,
}

impl fmt::Display for KbIssue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.id {
            Some(id) => write!(f, "{}:{} [{id}] {}", self.file, self.line, self.message),
            None => write!(f, "{}:{} {}", self.file, self.line, self.message),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum KbError {
    #[error("cannot read knowledge file {path}: {source}")]
    Read { path: PathBuf, source: io::Error },
    #[error("knowledge base has {} validation issue(s); run `mm kb validate`:\n{}", .0.len(), join_issues(.0))]
    Invalid(Vec<KbIssue>),
    #[error("{0}")]
    Http(#[from] PostError),
    #[error(transparent)]
    Config(#[from] ControlPlaneConfigError),
    /// The Worker rejects an empty sync, so nothing could confirm the URL and token.
    #[error("knowledge base has no entries to sync (wrong --dir?)")]
    NothingToSync,
    /// `body` holds at most [`MAX_ERROR_BODY_CHARS`] characters of the response.
    #[error("unexpected knowledge sync response (sent {sent} entries): {body}")]
    UnexpectedResponse { sent: usize, body: String },
}

fn join_issues(issues: &[KbIssue]) -> String {
    issues
        .iter()
        .map(|i| format!("  {i}"))
        .collect::<Vec<_>>()
        .join("\n")
}

#[derive(Debug, Clone)]
pub struct KnowledgeBase {
    pub dir: PathBuf,
    entries: Vec<KnowledgeEntry>,
    parse_issues: Vec<KbIssue>,
}

impl KnowledgeBase {
    /// Reads and parses the four status files under `dir`. A missing file is an error; malformed
    /// content is recorded as issues so `validate` can report everything at once.
    pub fn load(dir: &Path) -> Result<Self, KbError> {
        let mut entries = Vec::new();
        let mut parse_issues = Vec::new();
        for status in KnowledgeStatus::ALL {
            let path = dir.join(status.file_name());
            let content = std::fs::read_to_string(&path).map_err(|source| KbError::Read {
                path: path.clone(),
                source,
            })?;
            let display = format!("knowledge/{}", status.file_name());
            parse_file(status, &display, &content, &mut entries, &mut parse_issues);
        }
        Ok(Self {
            dir: dir.to_path_buf(),
            entries,
            parse_issues,
        })
    }

    pub fn entries(&self) -> &[KnowledgeEntry] {
        &self.entries
    }

    /// All structural and semantic issues, in file order.
    pub fn validate(&self) -> Vec<KbIssue> {
        let mut issues = self.parse_issues.clone();
        let mut first_seen: HashMap<&str, &KnowledgeEntry> = HashMap::new();
        for entry in &self.entries {
            if let Some(prev) = first_seen.get(entry.id.as_str()) {
                issues.push(issue(
                    entry,
                    entry.line,
                    format!(
                        "duplicate ID (first defined at {}:{})",
                        prev.file, prev.line
                    ),
                ));
            } else {
                first_seen.insert(&entry.id, entry);
            }
            validate_entry(entry, &mut issues);
        }
        issues.sort_by_key(|i| (file_rank(&i.file), i.line));
        issues
    }

    /// Counts per status and the `recent` highest-numbered (most recently added) IDs.
    pub fn summary(&self, recent: usize) -> KbSummary {
        let by_status = KnowledgeStatus::ALL
            .into_iter()
            .map(|status| {
                let mut of_status: Vec<&KnowledgeEntry> =
                    self.entries.iter().filter(|e| e.status == status).collect();
                of_status.sort_by_key(|e| std::cmp::Reverse(e.number));
                StatusSummary {
                    status,
                    count: of_status.len(),
                    recent_ids: of_status
                        .iter()
                        .take(recent)
                        .map(|e| e.id.clone())
                        .collect(),
                }
            })
            .collect();
        KbSummary {
            total: self.entries.len(),
            issues: self.validate().len(),
            by_status,
        }
    }

    /// Builds the `POST /api/knowledge/sync` entries. Refuses (with every issue) if the knowledge
    /// base does not validate, so the dashboard never receives malformed entries.
    pub fn sync_entries(&self) -> Result<Vec<KnowledgeSyncEntry>, KbError> {
        let issues = self.validate();
        if !issues.is_empty() {
            return Err(KbError::Invalid(issues));
        }
        Ok(self
            .entries
            .iter()
            .map(|e| KnowledgeSyncEntry {
                id: e.id.clone(),
                status: e.status,
                title: e.title.clone(),
                body: e.body.clone(),
                evidence_ref: e.evidence_ref(),
                updated_at: e.dated_at_ms(),
            })
            .collect())
    }
}

fn file_rank(file: &str) -> usize {
    KnowledgeStatus::ALL
        .iter()
        .position(|s| file.ends_with(s.file_name()))
        .unwrap_or(usize::MAX)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct StatusSummary {
    pub status: KnowledgeStatus,
    pub count: usize,
    pub recent_ids: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct KbSummary {
    pub total: usize,
    pub issues: usize,
    pub by_status: Vec<StatusSummary>,
}

/// One element of the Worker's `KnowledgeEntryInput[]`. `updated_at: null` lets the Worker stamp
/// the sync time for undated statuses (ASSUMPTION / HYPOTHESIS).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KnowledgeSyncEntry {
    pub id: String,
    pub status: KnowledgeStatus,
    pub title: String,
    pub body: String,
    pub evidence_ref: String,
    pub updated_at: Option<i64>,
}

#[derive(Serialize)]
struct SyncPayload<'a> {
    entries: &'a [KnowledgeSyncEntry],
}

/// Splits entries into request bodies that respect both the Worker's per-sync entry cap and its
/// 512 KiB body limit.
pub fn sync_request_bodies(entries: &[KnowledgeSyncEntry]) -> Vec<(usize, Vec<u8>)> {
    let encode = |chunk: &[KnowledgeSyncEntry]| {
        serde_json::to_vec(&SyncPayload { entries: chunk })
            .expect("knowledge sync entries hold only strings and integers")
    };
    let mut bodies = Vec::new();
    let mut start = 0;
    while start < entries.len() {
        let mut end = (start + MAX_ENTRIES_PER_SYNC).min(entries.len());
        let mut body = encode(&entries[start..end]);
        // Each entry is <= ~100 KiB worst case (32 KiB UTF-16 body), so shrinking always converges.
        while body.len() > KNOWLEDGE_MAX_BYTES && end - start > 1 {
            end = start + (end - start) / 2;
            body = encode(&entries[start..end]);
        }
        bodies.push((end - start, body));
        start = end;
    }
    bodies
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct SyncReport {
    pub entries: usize,
    pub requests: usize,
}

#[derive(Deserialize)]
struct SyncResponse {
    ok: bool,
    synced: usize,
}

/// Pushes entries to `POST /api/knowledge/sync` (upsert-only on the Worker; nothing is deleted).
pub async fn push_sync(
    endpoint: &ControlPlaneEndpoint,
    token: &ApiToken,
    entries: &[KnowledgeSyncEntry],
    http_timeout: std::time::Duration,
    retry: RetryPolicy,
) -> Result<SyncReport, KbError> {
    if entries.is_empty() {
        return Err(KbError::NothingToSync);
    }
    let client = build_http_client(http_timeout)?;
    let url = endpoint.knowledge_sync_url();
    let mut report = SyncReport {
        entries: 0,
        requests: 0,
    };
    for (count, body) in sync_request_bodies(entries) {
        let ok = post_json(&client, &url, token, body, retry, "knowledge_sync").await?;
        match serde_json::from_str::<SyncResponse>(&ok.body) {
            Ok(SyncResponse { ok: true, synced }) if synced == count => {}
            _ => {
                return Err(KbError::UnexpectedResponse {
                    sent: count,
                    body: truncate_chars(&ok.body, MAX_ERROR_BODY_CHARS),
                });
            }
        }
        report.entries += count;
        report.requests += 1;
    }
    Ok(report)
}

// ---------------------------------------------------------------------------------------------
// Parsing
// ---------------------------------------------------------------------------------------------

struct EntryBuilder {
    entry: KnowledgeEntry,
    body_lines: Vec<String>,
}

impl EntryBuilder {
    fn push_continuation(&mut self, line: &str) {
        if let Some(field) = self.entry.fields.last_mut() {
            field.value.push('\n');
            field.value.push_str(line);
        }
        self.body_lines.push(line.to_string());
    }

    fn finish(mut self, entries: &mut Vec<KnowledgeEntry>) {
        while self.body_lines.last().is_some_and(|l| l.trim().is_empty()) {
            self.body_lines.pop();
        }
        self.entry.body = self.body_lines.join("\n").trim().to_string();
        for field in &mut self.entry.fields {
            field.value = field.value.trim().to_string();
        }
        entries.push(self.entry);
    }
}

/// `- **Name:** value` at column 0 (nested `  - **X:**` bullets are continuation content).
fn parse_field_line(line: &str) -> Option<(&str, &str)> {
    let rest = line.strip_prefix("- **")?;
    let (name, value) = rest.split_once(":**")?;
    let name = name.trim();
    (!name.is_empty()).then_some((name, value.trim()))
}

fn parse_id(raw: &str, status: KnowledgeStatus) -> Result<u32, String> {
    let (prefix, digits) = raw
        .split_once('-')
        .ok_or_else(|| format!("entry ID '{raw}' must look like {}-NNN", status.id_prefix()))?;
    let valid_prefix = prefix.len() == 1 && "MAHR".contains(prefix);
    if !valid_prefix || digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!(
            "entry ID '{raw}' must look like {}-NNN",
            status.id_prefix()
        ));
    }
    digits
        .parse::<u32>()
        .map_err(|_| format!("entry ID '{raw}' number is out of range"))
}

fn parse_file(
    status: KnowledgeStatus,
    file: &str,
    content: &str,
    entries: &mut Vec<KnowledgeEntry>,
    issues: &mut Vec<KbIssue>,
) {
    let mut current: Option<EntryBuilder> = None;
    // After a malformed heading, skip its content rather than cascading "field outside entry".
    let mut skipping = false;
    let mut fence_open_line: Option<usize> = None;

    for (idx, line) in content.lines().enumerate() {
        let lineno = idx + 1;

        if line.trim_start().starts_with("```") {
            fence_open_line = match fence_open_line {
                Some(_) => None,
                None => Some(lineno),
            };
            if let Some(b) = current.as_mut() {
                b.push_continuation(line);
            }
            continue;
        }
        if fence_open_line.is_some() {
            if let Some(b) = current.as_mut() {
                b.push_continuation(line);
            }
            continue;
        }

        if let Some(heading) = line.strip_prefix("### ") {
            if let Some(b) = current.take() {
                b.finish(entries);
            }
            skipping = false;
            match parse_heading(heading, status, file, lineno) {
                Ok(entry) => {
                    if !entry.id.starts_with(status.id_prefix()) {
                        issues.push(KbIssue {
                            file: file.to_string(),
                            line: lineno,
                            id: Some(entry.id.clone()),
                            message: format!(
                                "ID prefix does not match {} (expected {}-NNN)",
                                status.file_name(),
                                status.id_prefix()
                            ),
                        });
                    }
                    current = Some(EntryBuilder {
                        entry,
                        body_lines: Vec::new(),
                    });
                }
                Err(message) => {
                    issues.push(KbIssue {
                        file: file.to_string(),
                        line: lineno,
                        id: None,
                        message,
                    });
                    skipping = true;
                }
            }
            continue;
        }

        if line.starts_with("# ") || line.starts_with("## ") || line.trim() == "---" {
            if let Some(b) = current.take() {
                b.finish(entries);
            }
            skipping = false;
            continue;
        }

        match current.as_mut() {
            Some(b) => {
                if let Some((name, value)) = parse_field_line(line) {
                    b.entry.fields.push(KnowledgeField {
                        name: name.to_string(),
                        value: value.to_string(),
                        line: lineno,
                    });
                    b.body_lines.push(line.to_string());
                } else if b.entry.fields.is_empty() && !line.trim().is_empty() {
                    issues.push(KbIssue {
                        file: file.to_string(),
                        line: lineno,
                        id: Some(b.entry.id.clone()),
                        message: "text before the first `- **Field:**` line".to_string(),
                    });
                    b.body_lines.push(line.to_string());
                } else {
                    b.push_continuation(line);
                }
            }
            None if !skipping && parse_field_line(line).is_some() => {
                issues.push(KbIssue {
                    file: file.to_string(),
                    line: lineno,
                    id: None,
                    message: "field line outside of any `### ID: Title` entry".to_string(),
                });
            }
            None => {}
        }
    }

    if let Some(b) = current.take() {
        b.finish(entries);
    }
    if let Some(open) = fence_open_line {
        issues.push(KbIssue {
            file: file.to_string(),
            line: open,
            id: None,
            message: "code fence opened here is never closed".to_string(),
        });
    }
}

fn parse_heading(
    heading: &str,
    status: KnowledgeStatus,
    file: &str,
    lineno: usize,
) -> Result<KnowledgeEntry, String> {
    let (raw_id, raw_title) = heading.split_once(':').ok_or_else(|| {
        format!(
            "entry heading must be `### {}-NNN: Title`",
            status.id_prefix()
        )
    })?;
    let id = raw_id.trim().to_string();
    let number = parse_id(&id, status)?;
    Ok(KnowledgeEntry {
        id,
        number,
        title: raw_title.trim().to_string(),
        status,
        fields: Vec::new(),
        body: String::new(),
        file: file.to_string(),
        line: lineno,
    })
}

// ---------------------------------------------------------------------------------------------
// Validation
// ---------------------------------------------------------------------------------------------

fn issue(entry: &KnowledgeEntry, line: usize, message: String) -> KbIssue {
    KbIssue {
        file: entry.file.clone(),
        line,
        id: Some(entry.id.clone()),
        message,
    }
}

/// Status token from a `Status:` value such as `` `ASSUMPTION` (Priority: **High**) ``.
fn declared_status_token(value: &str) -> &str {
    if let Some(rest) = value.strip_prefix('`') {
        return rest.split('`').next().unwrap_or("").trim();
    }
    value
        .split(|c: char| c.is_whitespace() || c == '(')
        .next()
        .unwrap_or("")
        .trim_matches('*')
}

fn validate_entry(entry: &KnowledgeEntry, issues: &mut Vec<KbIssue>) {
    if utf16_len(&entry.id) > MAX_ID_LEN {
        issues.push(issue(
            entry,
            entry.line,
            format!("ID longer than {MAX_ID_LEN} characters"),
        ));
    }
    let title_len = utf16_len(&entry.title);
    if title_len == 0 {
        issues.push(issue(entry, entry.line, "entry title is empty".to_string()));
    } else if title_len > MAX_TITLE_LEN {
        issues.push(issue(
            entry,
            entry.line,
            format!("title is {title_len} characters (max {MAX_TITLE_LEN})"),
        ));
    }
    let body_len = utf16_len(&entry.body);
    if body_len > MAX_BODY_LEN {
        issues.push(issue(
            entry,
            entry.line,
            format!("entry body is {body_len} characters (max {MAX_BODY_LEN})"),
        ));
    }
    if utf16_len(&entry.evidence_ref()) > MAX_EVIDENCE_REF_LEN {
        issues.push(issue(
            entry,
            entry.line,
            "evidence_ref too long".to_string(),
        ));
    }

    let mut seen: HashMap<String, usize> = HashMap::new();
    for field in &entry.fields {
        let key = field.name.to_ascii_lowercase();
        if let Some(first) = seen.insert(key, field.line) {
            issues.push(issue(
                entry,
                field.line,
                format!("field `{}` repeated (first at line {first})", field.name),
            ));
        }
        if field.value.is_empty() {
            issues.push(issue(
                entry,
                field.line,
                format!("field `{}` is empty", field.name),
            ));
        }
    }

    for required in entry.status.required_fields() {
        let present = entry.fields.iter().any(|f| {
            required
                .names
                .iter()
                .any(|n| field_name_matches(&f.name, n))
        });
        if !present {
            issues.push(issue(
                entry,
                entry.line,
                format!(
                    "missing required {} field `{}`",
                    entry.status, required.label
                ),
            ));
        }
    }

    if let Some(status_field) = entry.field("status") {
        let token = declared_status_token(&status_field.value);
        match KnowledgeStatus::parse(token) {
            Some(s) if s == entry.status => {}
            Some(s) => issues.push(issue(
                entry,
                status_field.line,
                format!(
                    "Status `{s}` does not match {} (expected `{}`); move the entry to {}",
                    entry.status.file_name(),
                    entry.status,
                    s.file_name()
                ),
            )),
            None => issues.push(issue(
                entry,
                status_field.line,
                format!("unknown Status `{token}` (expected one of MEASURED, ASSUMPTION, HYPOTHESIS, REFUTED)"),
            )),
        }
    }

    if let Some(name) = entry.status.date_field()
        && let Some(field) = entry.field(name)
        && !field.value.is_empty()
        && entry.dated_at_ms().is_none()
    {
        issues.push(issue(
            entry,
            field.line,
            format!(
                "field `{}` has no valid YYYY-MM-DD date after 1970-01-01",
                field.name
            ),
        ));
    }
}
