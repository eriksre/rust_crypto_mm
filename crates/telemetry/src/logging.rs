//! Process-wide structured logging.
//!
//! All output goes through `tracing-appender`'s non-blocking writer: call sites (including Tokio
//! I/O workers and the market-data loop) only format the line and push it onto a bounded
//! in-memory queue; a dedicated `mm-log-writer` thread does the file / stderr I/O. When that queue
//! is full the line is dropped and counted, and the count is reported on shutdown instead of
//! stalling the caller.

use std::fmt;
use std::fs::{File, OpenOptions};
use std::io::{self, IsTerminal, Write};
use std::path::{Path, PathBuf};
use std::str::FromStr;

use tracing::Subscriber;
use tracing_appender::non_blocking::{ErrorCounter, NonBlocking, NonBlockingBuilder, WorkerGuard};
use tracing_subscriber::EnvFilter;
use tracing_subscriber::filter::LevelFilter;
use tracing_subscriber::fmt::MakeWriter;
use tracing_subscriber::util::SubscriberInitExt;

/// Lines buffered between call sites and the writer thread before new lines are dropped.
pub const LOG_BUFFER_LINES: usize = 128_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogFormat {
    /// Human-readable single-line text.
    Text,
    /// One JSON object per line (JSONL) with event fields flattened to the top level.
    Json,
}

impl FromStr for LogFormat {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "text" => Ok(Self::Text),
            "json" => Ok(Self::Json),
            other => Err(format!("unknown log format '{other}' (expected text|json)")),
        }
    }
}

impl fmt::Display for LogFormat {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Text => "text",
            Self::Json => "json",
        })
    }
}

#[derive(Debug, Clone)]
pub struct LogConfig {
    pub format: LogFormat,
    /// Append to this file instead of writing to stderr.
    pub file: Option<PathBuf>,
}

#[derive(Debug, thiserror::Error)]
pub enum LoggingError {
    #[error("invalid RUST_LOG filter: {0}")]
    Filter(#[from] tracing_subscriber::filter::ParseError),
    #[error("RUST_LOG is not valid UTF-8")]
    NonUnicodeFilter,
    #[error("cannot open log file {path}: {source}")]
    File { path: PathBuf, source: io::Error },
    #[error("global tracing subscriber already installed: {0}")]
    AlreadyInitialized(#[from] tracing_subscriber::util::TryInitError),
}

/// Keeps the background writer alive. Dropping it flushes queued lines (bounded wait inside
/// `tracing-appender`) and reports any lines dropped for backpressure on stderr.
pub struct LogGuard {
    worker: Option<WorkerGuard>,
    dropped: ErrorCounter,
    destination: String,
    /// The drop report joins a JSONL stream on stderr, so it must be JSON too.
    json_on_stderr: bool,
}

impl Drop for LogGuard {
    fn drop(&mut self) {
        drop(self.worker.take());
        let dropped = self.dropped.dropped_lines();
        if dropped > 0 {
            eprintln!(
                "{}",
                drop_report(dropped, &self.destination, self.json_on_stderr)
            );
        }
    }
}

fn drop_report(dropped: usize, destination: &str, json: bool) -> String {
    let message = format!(
        "{dropped} log line(s) dropped because the non-blocking log buffer for {destination} was full"
    );
    if !json {
        return format!("mm: warning: {message}");
    }
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64);
    serde_json::json!({
        "timestamp": crate::utc::format_rfc3339_millis(now_ms),
        "level": "WARN",
        "message": message,
        "dropped_lines": dropped,
        "destination": destination,
    })
    .to_string()
}

/// Lossy non-blocking writer: `buffered_lines` lines of backlog, then drop-and-count.
pub fn non_blocking_writer<W: Write + Send + 'static>(
    sink: W,
    buffered_lines: usize,
) -> (NonBlocking, WorkerGuard) {
    NonBlockingBuilder::default()
        .lossy(true)
        .buffered_lines_limit(buffered_lines)
        .thread_name("mm-log-writer")
        .finish(sink)
}

/// Bytes held while waiting for a newline before they are written anyway.
const MAX_PENDING_LINE_BYTES: usize = 1 << 20;

/// File sink that only hands the kernel whole lines: each batch of complete lines is one
/// `write_all` on an `O_APPEND` file, so processes sharing a log file never interleave inside a
/// line. Bytes after the last newline wait for the rest of their line (up to
/// [`MAX_PENDING_LINE_BYTES`], then they are written as they are).
pub struct LineAppendFile {
    file: File,
    pending: Vec<u8>,
}

impl LineAppendFile {
    pub fn new(file: File) -> Self {
        Self {
            file,
            pending: Vec::new(),
        }
    }
}

impl Write for LineAppendFile {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.pending.extend_from_slice(buf);
        let complete = match self.pending.iter().rposition(|&b| b == b'\n') {
            Some(last_newline) => last_newline + 1,
            None if self.pending.len() > MAX_PENDING_LINE_BYTES => self.pending.len(),
            None => return Ok(buf.len()),
        };
        let written = self.file.write_all(&self.pending[..complete]);
        self.pending.drain(..complete);
        written.map(|()| buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

impl Drop for LineAppendFile {
    fn drop(&mut self) {
        if !self.pending.is_empty() {
            // An unterminated last line is still kept; nothing is left to interleave with.
            let _ = self.file.write_all(&self.pending);
        }
    }
}

/// Opens `path` for appending (never truncating), creating parent directories as needed.
pub fn open_log_file(path: &Path) -> io::Result<File> {
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::create_dir_all(parent)?;
    }
    OpenOptions::new().create(true).append(true).open(path)
}

/// `tracing` target for operator-facing lines that must be visible without `RUST_LOG`: live
/// status heartbeats, fills, startup and shutdown summaries. Use it as
/// `tracing::info!(target: OPERATOR_TARGET, ...)`.
pub const OPERATOR_TARGET: &str = "mm_operator";

/// Filter used when `RUST_LOG` is unset or empty: warnings and errors from everything, plus
/// [`OPERATOR_TARGET`] lines at `info`.
pub const DEFAULT_LOG_DIRECTIVES: &str = "warn,mm_operator=info";

/// `RUST_LOG` filter, [`DEFAULT_LOG_DIRECTIVES`] when unset or empty. A set-but-invalid (or
/// non-UTF-8) `RUST_LOG` is an error.
pub fn env_filter_from_env() -> Result<EnvFilter, LoggingError> {
    match std::env::var(EnvFilter::DEFAULT_ENV) {
        Ok(value) => env_filter(Some(&value)),
        Err(std::env::VarError::NotPresent) => env_filter(None),
        Err(std::env::VarError::NotUnicode(_)) => Err(LoggingError::NonUnicodeFilter),
    }
}

/// The filter for a `RUST_LOG` value: its directives as given, [`DEFAULT_LOG_DIRECTIVES`] when
/// `None` or blank. Anything the directives do not mention logs at `warn`.
pub fn env_filter(rust_log: Option<&str>) -> Result<EnvFilter, LoggingError> {
    let directives = rust_log
        .filter(|v| !v.trim().is_empty())
        .unwrap_or(DEFAULT_LOG_DIRECTIVES);
    Ok(EnvFilter::builder()
        .with_default_directive(LevelFilter::WARN.into())
        .parse(directives)?)
}

/// Builds (but does not install) a subscriber writing `format` lines to `writer`.
pub fn build_subscriber<W>(
    format: LogFormat,
    filter: EnvFilter,
    writer: W,
    ansi: bool,
) -> Box<dyn Subscriber + Send + Sync>
where
    W: for<'a> MakeWriter<'a> + Send + Sync + 'static,
{
    match format {
        LogFormat::Text => Box::new(
            tracing_subscriber::fmt()
                .with_env_filter(filter)
                .with_target(false)
                .with_ansi(ansi)
                .with_writer(writer)
                .finish(),
        ),
        LogFormat::Json => Box::new(
            tracing_subscriber::fmt()
                .json()
                .flatten_event(true)
                .with_current_span(true)
                .with_span_list(false)
                .with_env_filter(filter)
                .with_ansi(false)
                .with_writer(writer)
                .finish(),
        ),
    }
}

/// Installs the global subscriber (plus the `log` crate bridge) and returns the flush guard,
/// which must live until process exit.
pub fn init(cfg: &LogConfig) -> Result<LogGuard, LoggingError> {
    let filter = env_filter_from_env()?;
    let (writer, guard, ansi, destination) = match &cfg.file {
        Some(path) => {
            let file = open_log_file(path).map_err(|source| LoggingError::File {
                path: path.clone(),
                source,
            })?;
            let (writer, guard) = non_blocking_writer(LineAppendFile::new(file), LOG_BUFFER_LINES);
            (writer, guard, false, path.display().to_string())
        }
        None => {
            let ansi = io::stderr().is_terminal();
            let (writer, guard) = non_blocking_writer(io::stderr(), LOG_BUFFER_LINES);
            (writer, guard, ansi, "stderr".to_string())
        }
    };
    let dropped = writer.error_counter();
    build_subscriber(cfg.format, filter, writer, ansi).try_init()?;
    Ok(LogGuard {
        worker: Some(guard),
        dropped,
        destination,
        json_on_stderr: cfg.format == LogFormat::Json && cfg.file.is_none(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn drop_report_is_one_json_object_when_it_joins_a_jsonl_stream() {
        let line = drop_report(7, "stderr", true);
        let v: serde_json::Value = serde_json::from_str(&line).expect("JSON line");
        assert_eq!(v["level"], "WARN");
        assert_eq!(v["dropped_lines"], 7);
        assert!(!line.contains('\n'));
        assert!(
            drop_report(7, "/var/log/mm.jsonl", false).starts_with("mm: warning: 7 log line(s)")
        );
    }
}
