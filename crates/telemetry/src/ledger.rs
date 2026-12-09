//! Append-only experiment ledger (`experiments/ledger.jsonl`).
//!
//! One JSON object per line. The writer only ever opens the file in append mode under an
//! exclusive advisory lock, writes a complete line in one call and `fsync`s it; nothing in this
//! module can rewrite, truncate or delete earlier runs. Readers are strict: a malformed line is an
//! error naming its line number, never skipped.

use std::collections::VecDeque;
use std::fmt;
use std::fs::OpenOptions;
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::str::FromStr;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::utc::format_rfc3339_millis;

pub const DEFAULT_LEDGER_PATH: &str = "experiments/ledger.jsonl";
const MAX_TEXT_BYTES: usize = 16 * 1024;
const MAX_METRICS_BYTES: usize = 256 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Verdict {
    /// Result supports the hypothesis / change under test.
    Confirmed,
    /// Result falsifies it (candidate for `knowledge/refuted.md`).
    Refuted,
    /// Not enough signal either way.
    Inconclusive,
    /// Reference run other runs compare against.
    Baseline,
    /// Run is unusable (bug, bad data, broken setup); kept for the record.
    Invalid,
}

impl Verdict {
    pub const ALL: [Self; 5] = [
        Self::Confirmed,
        Self::Refuted,
        Self::Inconclusive,
        Self::Baseline,
        Self::Invalid,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Confirmed => "confirmed",
            Self::Refuted => "refuted",
            Self::Inconclusive => "inconclusive",
            Self::Baseline => "baseline",
            Self::Invalid => "invalid",
        }
    }
}

impl fmt::Display for Verdict {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for Verdict {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let wanted = s.trim().to_ascii_lowercase();
        Self::ALL
            .into_iter()
            .find(|v| v.as_str() == wanted)
            .ok_or_else(|| {
                let all: Vec<&str> = Self::ALL.iter().map(|v| v.as_str()).collect();
                format!(
                    "unknown verdict '{s}' (expected one of: {})",
                    all.join(", ")
                )
            })
    }
}

/// One stored run.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LedgerEntry {
    /// UUIDv7: unique and time-ordered.
    pub run_id: String,
    pub ts_utc: String,
    pub git_sha: String,
    /// Uncommitted tracked changes at log time; `null` when the SHA was supplied explicitly.
    pub git_dirty: Option<bool>,
    pub command: String,
    pub dataset: Option<String>,
    pub venue: Option<String>,
    pub symbol: Option<String>,
    pub metrics_json: Option<Map<String, Value>>,
    pub verdict: Verdict,
    pub notes: Option<String>,
}

/// Source revision a run is attributed to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GitState {
    pub sha: String,
    pub dirty: Option<bool>,
}

impl GitState {
    /// `git rev-parse HEAD` plus a tracked-files dirty check in `dir`.
    pub fn detect(dir: &Path) -> Result<Self, LedgerError> {
        let sha = run_git(dir, &["rev-parse", "HEAD"])?;
        let status = run_git(dir, &["status", "--porcelain", "--untracked-files=no"])?;
        Ok(Self {
            sha: validate_sha(sha.trim())?,
            dirty: Some(!status.trim().is_empty()),
        })
    }

    /// Explicit SHA for runs logged outside a checkout (dirty state unknown).
    pub fn explicit(sha: &str) -> Result<Self, LedgerError> {
        Ok(Self {
            sha: validate_sha(sha.trim())?,
            dirty: None,
        })
    }
}

fn run_git(dir: &Path, args: &[&str]) -> Result<String, LedgerError> {
    let out = Command::new("git")
        .args(args)
        .current_dir(dir)
        .output()
        .map_err(|e| LedgerError::Git(format!("cannot run git {}: {e}", args.join(" "))))?;
    if !out.status.success() {
        return Err(LedgerError::Git(format!(
            "git {} failed ({}): {} (pass --git-sha when logging outside a checkout)",
            args.join(" "),
            out.status,
            String::from_utf8_lossy(&out.stderr).trim()
        )));
    }
    String::from_utf8(out.stdout).map_err(|_| LedgerError::Git("git output is not UTF-8".into()))
}

fn validate_sha(sha: &str) -> Result<String, LedgerError> {
    let ok = (7..=64).contains(&sha.len()) && sha.bytes().all(|b| b.is_ascii_hexdigit());
    if !ok {
        return Err(LedgerError::InvalidField {
            field: "git_sha",
            reason: format!("'{sha}' is not a 7..=64 character hex commit id"),
        });
    }
    Ok(sha.to_ascii_lowercase())
}

/// Caller-supplied part of a run; `append` adds `run_id` and `ts_utc`.
#[derive(Debug, Clone, PartialEq)]
pub struct NewRun {
    pub git: GitState,
    pub command: String,
    pub dataset: Option<String>,
    pub venue: Option<String>,
    pub symbol: Option<String>,
    pub metrics_json: Option<Map<String, Value>>,
    pub verdict: Verdict,
    pub notes: Option<String>,
}

#[derive(Debug, thiserror::Error)]
pub enum LedgerError {
    #[error("ledger I/O on {path}: {source}")]
    Io { path: PathBuf, source: io::Error },
    #[error("ledger {path} does not exist (log a run first with `mm ledger log`)")]
    Missing { path: PathBuf },
    #[error("ledger {path} line {line} is not a valid entry: {reason}")]
    Corrupt {
        path: PathBuf,
        line: usize,
        reason: String,
    },
    #[error(
        "ledger {path} ends with a partial line (no trailing newline); refusing to append until it is inspected"
    )]
    PartialTail { path: PathBuf },
    #[error("invalid {field}: {reason}")]
    InvalidField { field: &'static str, reason: String },
    #[error("{0}")]
    Git(String),
}

fn io_err(path: &Path) -> impl FnOnce(io::Error) -> LedgerError + '_ {
    move |source| LedgerError::Io {
        path: path.to_path_buf(),
        source,
    }
}

/// Parses `--metrics-json`; it must be a JSON object.
pub fn parse_metrics_json(raw: &str) -> Result<Map<String, Value>, LedgerError> {
    if raw.len() > MAX_METRICS_BYTES {
        return Err(LedgerError::InvalidField {
            field: "metrics_json",
            reason: format!("{} bytes exceeds {MAX_METRICS_BYTES}", raw.len()),
        });
    }
    match serde_json::from_str::<Value>(raw) {
        Ok(Value::Object(map)) => Ok(map),
        Ok(other) => Err(LedgerError::InvalidField {
            field: "metrics_json",
            reason: format!("must be a JSON object, got {}", json_kind(&other)),
        }),
        Err(e) => Err(LedgerError::InvalidField {
            field: "metrics_json",
            reason: e.to_string(),
        }),
    }
}

fn json_kind(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Bool(_) => "a boolean",
        Value::Number(_) => "a number",
        Value::String(_) => "a string",
        Value::Array(_) => "an array",
        Value::Object(_) => "an object",
    }
}

fn clean_text(field: &'static str, value: &str) -> Result<String, LedgerError> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(LedgerError::InvalidField {
            field,
            reason: "must not be empty".into(),
        });
    }
    if trimmed.len() > MAX_TEXT_BYTES {
        return Err(LedgerError::InvalidField {
            field,
            reason: format!("{} bytes exceeds {MAX_TEXT_BYTES}", trimmed.len()),
        });
    }
    Ok(trimmed.to_string())
}

fn clean_optional(field: &'static str, value: Option<&str>) -> Result<Option<String>, LedgerError> {
    value.map(|v| clean_text(field, v)).transpose()
}

/// Appends one run and returns the stored entry. Creates the file (and parent dirs) on first use.
pub fn append(path: &Path, run: NewRun) -> Result<LedgerEntry, LedgerError> {
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|e| LedgerError::InvalidField {
            field: "ts_utc",
            reason: format!("system clock before Unix epoch: {e}"),
        })?
        .as_millis() as i64;
    let entry = LedgerEntry {
        run_id: uuid::Uuid::now_v7().to_string(),
        ts_utc: format_rfc3339_millis(now_ms),
        git_sha: run.git.sha,
        git_dirty: run.git.dirty,
        command: clean_text("command", &run.command)?,
        dataset: clean_optional("dataset", run.dataset.as_deref())?,
        venue: clean_optional("venue", run.venue.as_deref())?,
        symbol: clean_optional("symbol", run.symbol.as_deref())?,
        metrics_json: run.metrics_json,
        verdict: run.verdict,
        notes: clean_optional("notes", run.notes.as_deref())?,
    };
    let mut line = serde_json::to_vec(&entry).expect("ledger entries hold only JSON-native values");
    line.push(b'\n');

    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::create_dir_all(parent).map_err(io_err(parent))?;
    }
    let mut file = OpenOptions::new()
        .read(true)
        .append(true)
        .create(true)
        .open(path)
        .map_err(io_err(path))?;
    // Serialises concurrent `mm ledger log` processes; released when `file` closes.
    file.lock().map_err(io_err(path))?;

    let len = file.metadata().map_err(io_err(path))?.len();
    if len > 0 {
        let mut last = [0u8; 1];
        file.seek(SeekFrom::End(-1)).map_err(io_err(path))?;
        file.read_exact(&mut last).map_err(io_err(path))?;
        if last[0] != b'\n' {
            return Err(LedgerError::PartialTail {
                path: path.to_path_buf(),
            });
        }
    }
    file.write_all(&line).map_err(io_err(path))?;
    file.sync_data().map_err(io_err(path))?;
    Ok(entry)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ListFilter {
    pub verdict: Option<Verdict>,
    /// Keep only the most recent `limit` matches.
    pub limit: usize,
}

/// Streams the ledger and returns the last `filter.limit` matching runs in file (chronological)
/// order. Memory is bounded by `limit`, not by ledger size.
pub fn list(path: &Path, filter: ListFilter) -> Result<Vec<LedgerEntry>, LedgerError> {
    let file = match std::fs::File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            return Err(LedgerError::Missing {
                path: path.to_path_buf(),
            });
        }
        Err(e) => return Err(io_err(path)(e)),
    };
    let mut kept: VecDeque<LedgerEntry> = VecDeque::with_capacity(filter.limit.min(4096));
    for (idx, line) in BufReader::new(file).lines().enumerate() {
        let line = line.map_err(io_err(path))?;
        let entry: LedgerEntry = serde_json::from_str(&line).map_err(|e| LedgerError::Corrupt {
            path: path.to_path_buf(),
            line: idx + 1,
            reason: e.to_string(),
        })?;
        if filter.verdict.is_some_and(|v| v != entry.verdict) || filter.limit == 0 {
            continue;
        }
        if kept.len() == filter.limit {
            kept.pop_front();
        }
        kept.push_back(entry);
    }
    Ok(kept.into())
}
