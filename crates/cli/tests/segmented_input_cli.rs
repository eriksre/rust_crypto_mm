//! `mm lead-lag` and `mm signal-mine` read a rotated recording directory as the one continuous
//! stream that was recorded: segment 2+ checkpoint `BookSnapshot`s are skipped, so analysing the
//! directory gives exactly the result of analysing the same events written to a single file.

use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU64, Ordering};

use mm_core::{
    BookLevel, EventTimings, MarketEvent, NormalizedEvent, SCALE, Side, SymbolRegistry, TickSink,
    VenueId,
};
use mm_pricing::SignalMineReport;
use mm_recorder::{ArchiveHeader, AsyncTickRecorder, RecorderConfig, TickWriter};

static SEQ: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let n = SEQ.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "mm_segmented_cli_{label}_{}_{n}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).expect("create temp dir");
        Self(path)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

const ORIGIN_WALL: i64 = 1_796_800_000_000_000_000;
const STEP_MS: u64 = 100;
const STEPS: u64 = 1_200;
/// Lighter's delta-only book updates every 3s, so most rotations find it quiet for over a second
/// and its checkpoint carries a synthesized (later) arrival stamp.
const LIGHTER_EVERY_STEPS: u64 = 30;

fn e8(v: f64) -> i64 {
    (v * SCALE as f64).round() as i64
}

fn at(t_ms: u64) -> EventTimings {
    let mono = t_ms * 1_000_000 + 1;
    EventTimings {
        exchange_ts_ns: ORIGIN_WALL + mono as i64,
        wire_recv_mono_ns: mono,
        wire_recv_wall_ns: ORIGIN_WALL + mono as i64,
        parsed_mono_ns: mono,
        deduped_mono_ns: mono,
        winner_conn_id: 0,
    }
}

/// BTC-USDT tape: Binance BBO leads, Gate BBO follows one step later, and a snapshot-seeded
/// Lighter L2 book moves its top every 3s through delta batches (the book a rotating recorder
/// checkpoints).
fn tape(registry: &SymbolRegistry) -> Vec<NormalizedEvent> {
    let btc = registry.get("BTC-USDT").expect("BTC-USDT");
    let mut events = Vec::new();
    let mut seq = 0u64;
    let mut push = |venue: VenueId, t_ms: u64, payload: MarketEvent| {
        seq += 1;
        events.push(NormalizedEvent {
            venue,
            symbol: btc,
            seq,
            timings: at(t_ms),
            payload,
        });
    };
    let bbo = |mid: f64| MarketEvent::Bbo {
        bid_px: e8(mid - 0.5),
        bid_qty: e8(2.0),
        ask_px: e8(mid + 0.5),
        ask_qty: e8(2.0),
    };

    // Deterministic zig-zag walk with a slow drift.
    let mid_at = |i: u64| {
        let zig = if (i / 7).is_multiple_of(2) { 4.0 } else { -4.0 };
        65_000.0 + (i as f64) * 0.3 + zig
    };
    let (mut lighter_bid, mut lighter_ask) = (e8(mid_at(0) - 1.0), e8(mid_at(0) + 1.0));
    push(
        VenueId::Lighter,
        0,
        MarketEvent::BookSnapshot {
            bids: vec![BookLevel::new(lighter_bid, e8(3.0))],
            asks: vec![BookLevel::new(lighter_ask, e8(3.0))],
        },
    );
    for i in 0..STEPS {
        let t_ms = i * STEP_MS;
        push(VenueId::BinanceFutures, t_ms, bbo(mid_at(i)));
        if i > 0 {
            push(VenueId::GateFutures, t_ms + 20, bbo(mid_at(i - 1)));
        }
        if i > 0 && i.is_multiple_of(LIGHTER_EVERY_STEPS) {
            let (bid, ask) = (e8(mid_at(i) - 1.0), e8(mid_at(i) + 1.0));
            let t = t_ms + 40;
            for (side, price, qty, last) in [
                (Side::Bid, lighter_bid, 0, false),
                (Side::Ask, lighter_ask, 0, false),
                (Side::Bid, bid, e8(3.0), false),
                (Side::Ask, ask, e8(3.0), true),
            ] {
                push(
                    VenueId::Lighter,
                    t,
                    MarketEvent::BookDelta {
                        side,
                        price,
                        qty,
                        is_last_in_batch: last,
                    },
                );
            }
            (lighter_bid, lighter_ask) = (bid, ask);
        }
    }
    events
}

/// Writes the tape twice: as one file, and through a rotating recorder that opens every segment
/// after the first with checkpoints. Returns `(single_file, segment_dir, event_count)`.
fn write_both(dir: &Path) -> (PathBuf, PathBuf, usize) {
    let registry = SymbolRegistry::from_symbols(&["BTC-USDT"]).expect("registry");
    let events = tape(&registry);

    let single = dir.join("single.mmtick.zst");
    let mut writer = TickWriter::create(
        &single,
        &ArchiveHeader::from_registry(ORIGIN_WALL, &registry),
        3,
    )
    .expect("writer");
    for ev in &events {
        writer.write_event(ev).expect("write event");
    }
    writer.finish().expect("finish single file");

    let seg_dir = dir.join("segments");
    std::fs::create_dir_all(&seg_dir).expect("segment dir");
    let mut cfg = RecorderConfig::new(&seg_dir);
    cfg.max_segment_uncompressed_bytes = 16 * 1024;
    cfg.fsync_on_finalize = false;
    let recorder = AsyncTickRecorder::from_registry(cfg, &registry).expect("recorder");
    for ev in &events {
        assert!(recorder.try_record(ev.clone()), "queue sized for the test");
    }
    let stats = recorder.finish_blocking().expect("finish recorder");
    assert!(
        stats.segments.len() >= 3,
        "{} segments",
        stats.segments.len()
    );
    assert!(
        stats.checkpoint_events >= 2,
        "segments 2+ must open with checkpoints ({})",
        stats.checkpoint_events
    );
    (single, seg_dir, events.len())
}

fn mm(args: &[&str]) -> Output {
    let out = Command::new(env!("CARGO_BIN_EXE_mm"))
        .args(args)
        .output()
        .expect("run mm");
    assert!(
        out.status.success(),
        "mm {args:?} failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    out
}

#[test]
fn lead_lag_over_a_rotated_directory_matches_the_single_file_result() {
    let dir = TempDir::new("lead_lag");
    let (single, seg_dir, _) = write_both(&dir.0);
    let run = |input: &Path| -> serde_json::Value {
        let out = mm(&[
            "lead-lag",
            "--input",
            input.to_str().expect("utf8 path"),
            "--symbol",
            "BTC-USDT",
            "--step-ms",
            "100",
            "--max-staleness-ms",
            "500",
            "--json",
        ]);
        serde_json::from_slice(&out.stdout).expect("lead-lag JSON")
    };

    let from_file = run(&single);
    let from_dir = run(&seg_dir);
    assert_eq!(
        from_file["venues"],
        serde_json::json!(["BinanceFutures", "GateFutures", "Lighter"]),
    );
    assert_eq!(from_dir, from_file);
}

#[test]
fn signal_mine_over_a_rotated_directory_sees_every_recorded_event_exactly_once() {
    let dir = TempDir::new("signal_mine");
    let (single, seg_dir, recorded_events) = write_both(&dir.0);
    let run = |input: &Path| -> SignalMineReport {
        let out = mm(&[
            "signal-mine",
            "--input",
            input.to_str().expect("utf8 path"),
            "--target-venue",
            "gate-futures",
            "--symbol",
            "BTC-USDT",
            "--sample-ms",
            "250",
            "--horizons-ms",
            "250,500",
            "--json",
        ]);
        serde_json::from_slice(&out.stdout).expect("signal-mine JSON")
    };

    let from_file = run(&single);
    let from_dir = run(&seg_dir);
    assert_eq!(
        from_dir.diagnostics.total_events, recorded_events as u64,
        "no checkpoint frame may be fed to the miner a second time"
    );
    assert_eq!(
        serde_json::to_value(&from_dir.diagnostics).expect("diagnostics JSON"),
        serde_json::to_value(&from_file.diagnostics).expect("diagnostics JSON"),
    );
    assert_eq!(
        serde_json::to_value(&from_dir.splits).expect("splits JSON"),
        serde_json::to_value(&from_file.splits).expect("splits JSON"),
    );
}
