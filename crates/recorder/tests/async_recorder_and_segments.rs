use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use mm_core::{
    BookLevel, EventTimings, MarketEvent, NormalizedEvent, Side, SymbolId, SymbolRegistry, VenueId,
};
use mm_recorder::{
    AsyncTickRecorder, RecorderConfig, SEGMENT_EXTENSION, SEGMENT_TMP_EXTENSION, SegmentDirReader,
    export_to_ndjson_writer, inspect_path,
};

fn unique_test_dir(label: &str) -> PathBuf {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let id = COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "mm_recorder_async_{}_{}_{}",
        label,
        std::process::id(),
        id
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("create test temp dir");
    dir
}

fn make_event(seq: u64, symbol: SymbolId, venue: VenueId) -> NormalizedEvent {
    let base_wall = 1_733_673_600_000_000_000i64 + (seq as i64) * 100_000;
    let payload = match seq % 4 {
        0 => MarketEvent::Bbo {
            bid_px: 9_800_000_000_000 + (seq as i64 % 50) * 1_000_000,
            bid_qty: 100_000_000 + (seq as i64 % 10) * 10_000_000,
            ask_px: 9_800_100_000_000 + (seq as i64 % 50) * 1_000_000,
            ask_qty: 150_000_000 + (seq as i64 % 10) * 10_000_000,
        },
        1 => MarketEvent::BookDelta {
            side: if seq.is_multiple_of(2) { Side::Bid } else { Side::Ask },
            price: 9_800_050_000_000 + (seq as i64 % 25) * 500_000,
            qty: 250_000_000,
            is_last_in_batch: true,
        },
        2 => MarketEvent::Trade {
            price: 9_800_050_000_000 + (seq as i64 % 25) * 500_000,
            qty: 15_000_000,
            aggressor_side: Side::Bid,
            trade_id: 500_000 + seq,
        },
        _ => MarketEvent::MarkFunding {
            mark_px: 9_800_020_000_000,
            index_px: 9_800_000_000_000,
            funding_rate_e8: 10_000,
            next_funding_ts_ns: base_wall + 3_600_000_000_000,
        },
    };
    NormalizedEvent {
        venue,
        symbol,
        seq,
        timings: EventTimings {
            exchange_ts_ns: base_wall - 5_000_000,
            wire_recv_mono_ns: seq * 1_000,
            wire_recv_wall_ns: base_wall,
            parsed_mono_ns: seq * 1_000 + 250,
            deduped_mono_ns: seq * 1_000 + 400,
            winner_conn_id: (seq % 4) as u8,
        },
        payload,
    }
}

#[tokio::test]
async fn segment_rotation_by_bytes_atomic_finalize_and_chronological_dir_replay() {
    let dir = unique_test_dir("rotate_bytes");
    let registry = SymbolRegistry::with_defaults();

    // Place decoy files that SegmentDirReader must ignore.
    fs::write(dir.join("in_progress.mmtick.zst.tmp"), b"half-written").unwrap();
    fs::write(dir.join("uploaded.jsonl"), b"{}\n").unwrap();

    let mut cfg = RecorderConfig::new(&dir);
    cfg.file_prefix = "mkt".to_string();
    cfg.max_segment_uncompressed_bytes = 4 * 1024;
    cfg.max_segment_duration = Duration::from_secs(60);
    cfg.fsync_on_finalize = true;

    let recorder = AsyncTickRecorder::from_registry(cfg, &registry).expect("start recorder");
    let expected: Vec<NormalizedEvent> = (1..=600)
        .map(|seq| {
            let sym = SymbolId((seq % registry.len() as u64) as u16);
            let venue = match seq % 3 {
                0 => VenueId::BinanceFutures,
                1 => VenueId::BybitLinear,
                _ => VenueId::OkxSwap,
            };
            make_event(seq, sym, venue)
        })
        .collect();

    for ev in &expected {
        assert!(recorder.try_record(ev.clone()));
    }

    let stats = recorder.finish().await.expect("graceful finish");
    assert_eq!(stats.events_written, expected.len() as u64);
    assert_eq!(stats.dropped_events, 0);
    assert!(
        stats.segments.len() >= 3,
        "expected rotation into >= 3 segments, got {}",
        stats.segments.len()
    );

    // Every finalized segment exists as .mmtick.zst and no recorder .tmp files remain.
    for seg in &stats.segments {
        let name = seg.path.file_name().unwrap().to_str().unwrap();
        assert!(name.ends_with(SEGMENT_EXTENSION));
        assert!(seg.path.exists());
        let tmp_twin = seg
            .path
            .with_file_name(name.replace(SEGMENT_EXTENSION, SEGMENT_TMP_EXTENSION));
        assert!(!tmp_twin.exists(), "tmp file should have been renamed away");
    }

    // Chronological directory replay must recover all 600 events in exact order.
    let mut dir_reader = SegmentDirReader::open(&dir).expect("open segment dir");
    assert_eq!(dir_reader.segment_paths().len(), stats.segments.len());

    let mut replayed = Vec::with_capacity(expected.len());
    while let Some(ev) = dir_reader.next_event().expect("read dir event") {
        assert!(dir_reader.current_symbol_name(ev.symbol).is_some());
        replayed.push(ev);
    }
    assert_eq!(replayed, expected);

    // Directory-level inspect & export work seamlessly across all segments.
    let summary = inspect_path(&dir).expect("inspect dir");
    assert_eq!(summary.segments, stats.segments.len());
    assert_eq!(summary.total_events, expected.len() as u64);

    let mut ndjson_buf = Vec::new();
    let exported = export_to_ndjson_writer(&dir, &mut ndjson_buf).expect("export dir ndjson");
    assert_eq!(exported, expected.len() as u64);

    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn segment_rotation_by_duration_finalizes_while_idle() {
    let dir = unique_test_dir("rotate_duration");
    let registry = SymbolRegistry::with_defaults();

    let mut cfg = RecorderConfig::new(&dir);
    cfg.max_segment_uncompressed_bytes = 64 * 1024 * 1024;
    cfg.max_segment_duration = Duration::from_millis(80);
    cfg.fsync_on_finalize = false;

    let recorder = AsyncTickRecorder::from_registry(cfg, &registry).expect("start recorder");
    for seq in 1..=10 {
        assert!(recorder.try_record(make_event(seq, SymbolId(0), VenueId::BinanceFutures)));
    }

    // Wait while idle; writer thread should wake on duration deadline and atomically finalize segment 1.
    let deadline = Instant::now() + Duration::from_secs(2);
    while recorder.segments_finalized() < 1 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    assert!(
        recorder.segments_finalized() >= 1,
        "segment should rotate on max_segment_duration even when producer is idle"
    );

    for seq in 11..=20 {
        assert!(recorder.try_record(make_event(seq, SymbolId(1), VenueId::OkxSwap)));
    }

    let stats = recorder.finish().await.expect("finish");
    assert_eq!(stats.events_written, 20);
    assert!(stats.segments.len() >= 2);

    let replayed: Vec<NormalizedEvent> = SegmentDirReader::open(&dir)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(replayed.len(), 20);
    assert_eq!(replayed.first().unwrap().seq, 1);
    assert_eq!(replayed.last().unwrap().seq, 20);

    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn bounded_backpressure_counts_drops_never_blocks_or_panics() {
    let dir = unique_test_dir("backpressure");
    let registry = SymbolRegistry::with_defaults();

    // Small bounded queue + heavy zstd level 19 creates genuine writer backpressure without
    // any artificial test-only hooks in production code.
    let mut cfg = RecorderConfig::new(&dir);
    cfg.channel_capacity = 4;
    cfg.zstd_level = 19;
    cfg.max_segment_uncompressed_bytes = 16 * 1024 * 1024;
    cfg.drop_warn_interval = Duration::from_millis(100);
    cfg.fsync_on_finalize = false;

    let recorder = AsyncTickRecorder::from_registry(cfg, &registry).expect("start recorder");

    let large_snapshot = MarketEvent::BookSnapshot {
        bids: (0..25)
            .map(|i| BookLevel::new(9_800_000_000_000 - i * 10_000, 100_000_000 + i * 7))
            .collect(),
        asks: (0..25)
            .map(|i| BookLevel::new(9_800_100_000_000 + i * 10_000, 120_000_000 + i * 11))
            .collect(),
    };

    let total_attempted = 6_000u64;
    let start = Instant::now();
    let mut accepted = 0u64;
    let mut rejected = 0u64;

    for seq in 1..=total_attempted {
        let ev = NormalizedEvent {
            venue: VenueId::BinanceFutures,
            symbol: SymbolId(0),
            seq,
            timings: EventTimings {
                exchange_ts_ns: 1_733_673_600_000_000_000 + seq as i64,
                wire_recv_mono_ns: seq * 100,
                wire_recv_wall_ns: 1_733_673_600_000_000_000 + seq as i64,
                parsed_mono_ns: seq * 100 + 20,
                deduped_mono_ns: seq * 100 + 30,
                winner_conn_id: 0,
            },
            payload: large_snapshot.clone(),
        };
        if recorder.try_record(ev) {
            accepted += 1;
        } else {
            rejected += 1;
        }
    }
    let hot_path_elapsed = start.elapsed();

    let stats = recorder.finish().await.expect("finish");
    assert_eq!(accepted + rejected, total_attempted);
    assert_eq!(stats.events_written, accepted);
    assert_eq!(stats.dropped_events, rejected);
    assert!(
        stats.dropped_events > 0,
        "expected bounded queue to drop events under burst load (accepted={accepted}, rejected={rejected})"
    );
    assert!(
        stats.events_written > 0,
        "expected writer to persist accepted events"
    );
    assert!(
        hot_path_elapsed < Duration::from_secs(5),
        "producer hot path must remain non-blocking, took {hot_path_elapsed:?}"
    );

    // Every accepted event must be cleanly readable from disk.
    let replayed = SegmentDirReader::open(&dir)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(replayed.len() as u64, stats.events_written);

    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn throughput_and_compression_check() {
    let dir = unique_test_dir("throughput");
    let registry = SymbolRegistry::with_defaults();

    let mut cfg = RecorderConfig::new(&dir);
    cfg.channel_capacity = 65_536;
    cfg.zstd_level = 3;
    cfg.max_segment_uncompressed_bytes = 64 * 1024 * 1024;
    cfg.fsync_on_finalize = false;

    let n_events = 50_000u64;
    let events: Vec<NormalizedEvent> = (1..=n_events)
        .map(|seq| {
            make_event(
                seq,
                SymbolId((seq % registry.len() as u64) as u16),
                VenueId::BinanceFutures,
            )
        })
        .collect();

    let write_start = Instant::now();
    let recorder = AsyncTickRecorder::from_registry(cfg, &registry).expect("start recorder");
    for ev in events {
        assert!(recorder.try_record(ev));
    }
    let stats = recorder.finish().await.expect("finish");
    let write_elapsed = write_start.elapsed();

    assert_eq!(stats.events_written, n_events);
    assert_eq!(stats.dropped_events, 0);

    let read_start = Instant::now();
    let mut reader = SegmentDirReader::open(&dir).expect("open dir");
    let mut read_count = 0u64;
    while let Some(_ev) = reader.next_event().expect("read event") {
        read_count += 1;
    }
    let read_elapsed = read_start.elapsed();
    assert_eq!(read_count, n_events);

    let summary = inspect_path(&dir).expect("inspect");
    let write_eps = n_events as f64 / write_elapsed.as_secs_f64();
    let read_eps = n_events as f64 / read_elapsed.as_secs_f64();
    println!(
        "mm-recorder benchmark ({n_events} events, zstd=3): uncompressed={}B compressed={}B ratio={:.2}x bytes/ev={:.2} write={:.0} ev/s ({:.2}ms) read={:.0} ev/s ({:.2}ms)",
        summary.uncompressed_bytes,
        summary.compressed_bytes,
        summary.compression_ratio,
        summary.compressed_bytes_per_event,
        write_eps,
        write_elapsed.as_secs_f64() * 1000.0,
        read_eps,
        read_elapsed.as_secs_f64() * 1000.0,
    );
    assert!(summary.compression_ratio > 2.0);

    let _ = fs::remove_dir_all(&dir);
}
