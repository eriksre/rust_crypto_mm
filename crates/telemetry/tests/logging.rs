//! Structured log output through the non-blocking writer.

use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use mm_telemetry::logging::{
    LineAppendFile, LogFormat, OPERATOR_TARGET, build_subscriber, env_filter, non_blocking_writer,
    open_log_file,
};
use serde_json::Value;
use tracing_subscriber::EnvFilter;

static SEQ: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let p = std::env::temp_dir().join(format!(
            "mm_telemetry_log_{label}_{}_{}",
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

/// Logs through the real file + non-blocking writer path, then flushes by dropping the guard.
fn log_to_file(path: &Path, format: LogFormat, emit: impl FnOnce()) -> String {
    log_to_file_filtered(path, format, EnvFilter::new("info"), emit)
}

fn log_to_file_filtered(
    path: &Path,
    format: LogFormat,
    filter: EnvFilter,
    emit: impl FnOnce(),
) -> String {
    let file = open_log_file(path).unwrap();
    let (writer, guard) = non_blocking_writer(file, 1024);
    let subscriber = build_subscriber(format, filter, writer, false);
    tracing::subscriber::with_default(subscriber, emit);
    drop(guard);
    std::fs::read_to_string(path).unwrap()
}

#[test]
fn without_rust_log_operator_lines_and_warnings_show_but_other_info_does_not() {
    let emit = || {
        tracing::info!(target: OPERATOR_TARGET, fills = 3_u64, "canary status");
        tracing::info!("internal detail");
        tracing::warn!("venue resync failed");
    };
    let messages = |out: &str| -> Vec<String> {
        out.lines()
            .map(|l| serde_json::from_str::<Value>(l).unwrap()["message"].to_string())
            .collect()
    };

    let dir = TempDir::new("default_filter");
    for (i, unset) in [None, Some(""), Some("  ")].into_iter().enumerate() {
        let path = dir.path().join(format!("unset_{i}.jsonl"));
        let out = log_to_file_filtered(&path, LogFormat::Json, env_filter(unset).unwrap(), emit);
        assert_eq!(
            messages(&out),
            [r#""canary status""#, r#""venue resync failed""#],
            "RUST_LOG={unset:?}:\n{out}"
        );
    }

    // An explicit RUST_LOG is the operator's choice and replaces the default entirely.
    let path = dir.path().join("explicit.jsonl");
    let out = log_to_file_filtered(
        &path,
        LogFormat::Json,
        env_filter(Some("error")).unwrap(),
        emit,
    );
    assert!(
        out.is_empty(),
        "RUST_LOG=error must hide warn and operator info:\n{out}"
    );
    assert!(env_filter(Some("mm_operator=notalevel")).is_err());
}

#[test]
fn json_format_writes_one_flat_object_per_line() {
    let dir = TempDir::new("json");
    let path = dir.path().join("nested/dir/mm.jsonl");
    let out = log_to_file(&path, LogFormat::Json, || {
        tracing::info!(
            venue = "binance-futures",
            accepted = 42_u64,
            "snapshot published"
        );
        tracing::debug!("below the info filter");
        tracing::warn!(
            attempt = 2_u32,
            reason = "timeout",
            "control-plane POST failed; retrying"
        );
    });

    let lines: Vec<Value> = out
        .lines()
        .map(|l| serde_json::from_str(l).unwrap_or_else(|e| panic!("not JSON ({e}): {l}")))
        .collect();
    assert_eq!(lines.len(), 2, "debug line must be filtered:\n{out}");

    assert_eq!(lines[0]["level"], "INFO");
    assert_eq!(lines[0]["message"], "snapshot published");
    assert_eq!(lines[0]["venue"], "binance-futures");
    assert_eq!(lines[0]["accepted"], 42);
    let ts = lines[0]["timestamp"].as_str().expect("timestamp string");
    assert!(
        ts.ends_with('Z') && ts.contains('T'),
        "RFC 3339 UTC timestamp, got {ts}"
    );

    assert_eq!(lines[1]["level"], "WARN");
    assert_eq!(lines[1]["attempt"], 2);
    assert_eq!(lines[1]["reason"], "timeout");
}

#[test]
fn text_format_is_human_readable_not_json() {
    let dir = TempDir::new("text");
    let path = dir.path().join("mm.log");
    let out = log_to_file(&path, LogFormat::Text, || {
        tracing::info!(venue = "okx-swap", "feed connected");
    });
    let line = out.lines().next().expect("one line");
    assert!(serde_json::from_str::<Value>(line).is_err());
    assert!(line.contains("INFO") && line.contains("feed connected") && line.contains("venue"));
    assert!(!line.contains('\u{1b}'), "no ANSI escapes in files");
}

#[test]
fn log_file_is_appended_never_truncated() {
    let dir = TempDir::new("append");
    let path = dir.path().join("mm.jsonl");
    std::fs::write(&path, "{\"previous\":\"run\"}\n").unwrap();
    let out = log_to_file(&path, LogFormat::Json, || tracing::error!("second run"));
    assert!(
        out.starts_with("{\"previous\":\"run\"}\n"),
        "prior content lost:\n{out}"
    );
    assert_eq!(out.lines().count(), 2);
}

/// Sink that takes `delay` per write, like a stalled disk or a back-pressured journald pipe.
struct SlowSink {
    delay: Duration,
    lines: Arc<AtomicUsize>,
}

impl Write for SlowSink {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        std::thread::sleep(self.delay);
        self.lines.fetch_add(
            buf.iter().filter(|&&b| b == b'\n').count(),
            Ordering::Relaxed,
        );
        Ok(buf.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn slow_sink_never_blocks_callers_and_every_line_is_written_or_counted_dropped() {
    const EVENTS: usize = 200;
    let written = Arc::new(AtomicUsize::new(0));
    let sink = SlowSink {
        delay: Duration::from_millis(10),
        lines: Arc::clone(&written),
    };
    let (writer, guard) = non_blocking_writer(sink, 4);
    let dropped = writer.error_counter();
    let subscriber = build_subscriber(LogFormat::Json, EnvFilter::new("info"), writer, false);

    let started = Instant::now();
    tracing::subscriber::with_default(subscriber, || {
        for i in 0..EVENTS {
            tracing::info!(i, "hot path event");
        }
    });
    let caller_time = started.elapsed();
    // A blocking writer would need EVENTS * 10ms = 2s here.
    assert!(
        caller_time < Duration::from_millis(500),
        "callers blocked for {caller_time:?}"
    );

    drop(guard);
    let (written, dropped) = (written.load(Ordering::Relaxed), dropped.dropped_lines());
    assert!(
        dropped > 0,
        "a 4-line buffer behind a 10ms sink must overflow"
    );
    assert_eq!(
        written + dropped,
        EVENTS,
        "written={written} dropped={dropped}"
    );
}

#[test]
fn the_file_sink_only_ever_receives_whole_lines() {
    let dir = TempDir::new("line_append");
    let path = dir.path().join("mm.jsonl");
    let mut sink = LineAppendFile::new(open_log_file(&path).unwrap());

    sink.write_all(b"{\"a\":").unwrap();
    assert_eq!(
        std::fs::read(&path).unwrap(),
        b"",
        "half a line must not reach the file"
    );
    sink.write_all(b"1}\n{\"b\":").unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), b"{\"a\":1}\n");
    sink.write_all(b"2}\n").unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), b"{\"a\":1}\n{\"b\":2}\n");
}
