//! Rotated segments are self-contained: each opens with reconstructed `BookSnapshot` checkpoints,
//! so a reader starting at any segment holds the same L2 books as one that read every earlier
//! segment, and `mm zoom` never discards a recorded delta as unseeded because of a rotation.

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use mm_core::{
    BookLevel, EventTimings, FeedStatusKind, L2Book, MarketEvent, NormalizedEvent, SCALE, Side,
    SymbolId, SymbolRegistry, VenueId,
};
use mm_metrics::{EventFilter, Recording, ScanConfig, scan_anomalies};
use mm_recorder::{AsyncTickRecorder, RecorderConfig, RecorderStats, TickReader};

const BASE_WALL_NS: i64 = 1_796_800_000_000_000_000;
const STEP_NS: i64 = 1_000_000; // 1 ms between generator steps

fn unique_test_dir(label: &str) -> PathBuf {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let id = COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "mm_recorder_checkpoints_{}_{}_{}",
        label,
        std::process::id(),
        id
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("create test temp dir");
    dir
}

fn timings(step: i64, conn: u8) -> EventTimings {
    let wall = BASE_WALL_NS + step * STEP_NS;
    let mono = 5_000_000_000 + (step * STEP_NS) as u64;
    EventTimings {
        exchange_ts_ns: wall - 2_000_000,
        wire_recv_mono_ns: mono,
        wire_recv_wall_ns: wall,
        parsed_mono_ns: mono + 3_000,
        deduped_mono_ns: mono + 3_500,
        winner_conn_id: conn,
    }
}

fn ev(
    venue: VenueId,
    symbol: SymbolId,
    seq: u64,
    step: i64,
    payload: MarketEvent,
) -> NormalizedEvent {
    NormalizedEvent {
        venue,
        symbol,
        seq,
        timings: timings(step, (step % 2) as u8),
        payload,
    }
}

/// Bid level `k` sits at `100 - k*0.01`, ask level `k` at `100.10 + k*0.01`: the sides never cross.
fn bid_px(k: i64) -> i64 {
    100 * SCALE - k * SCALE / 100
}
fn ask_px(k: i64) -> i64 {
    100 * SCALE + SCALE / 10 + k * SCALE / 100
}

fn snapshot(levels: i64, step: i64) -> MarketEvent {
    MarketEvent::BookSnapshot {
        bids: (0..levels)
            .map(|k| BookLevel::new(bid_px(k), SCALE + k + step))
            .collect(),
        asks: (0..levels)
            .map(|k| BookLevel::new(ask_px(k), 2 * SCALE + k + step))
            .collect(),
    }
}

/// Deterministic delta: touches one of the 14 levels per side; every 5th is a cancel.
fn delta(step: i64, salt: i64, is_last_in_batch: bool) -> MarketEvent {
    let k = (step * 7 + salt * 3) % 14;
    let side = if (step + salt) % 2 == 0 {
        Side::Bid
    } else {
        Side::Ask
    };
    let qty = ((step * 13 + salt) % 5) * SCALE / 10;
    MarketEvent::BookDelta {
        side,
        price: if side == Side::Bid {
            bid_px(k)
        } else {
            ask_px(k)
        },
        qty,
        is_last_in_batch,
    }
}

const LIGHTER_BTC: (VenueId, SymbolId) = (VenueId::Lighter, SymbolId(0));
const KRAKEN_ETH: (VenueId, SymbolId) = (VenueId::KrakenFutures, SymbolId(1));

/// Two delta-only books (Lighter BTC with 3-delta batches, Kraken ETH single deltas, both seeded
/// once by a 15-level snapshot) mixed with a Binance BBO stream and trades.
fn delta_only_feed(steps: i64) -> Vec<NormalizedEvent> {
    let mut out = vec![
        ev(LIGHTER_BTC.0, LIGHTER_BTC.1, 1_000, 0, snapshot(15, 0)),
        ev(KRAKEN_ETH.0, KRAKEN_ETH.1, 50_000, 0, snapshot(15, 0)),
    ];
    let mut lighter_seq = 1_000;
    let mut kraken_seq = 50_000;
    for step in 1..=steps {
        for salt in 0..3 {
            lighter_seq += 1;
            out.push(ev(
                LIGHTER_BTC.0,
                LIGHTER_BTC.1,
                lighter_seq,
                step,
                delta(step, salt, salt == 2),
            ));
        }
        kraken_seq += 1;
        out.push(ev(
            KRAKEN_ETH.0,
            KRAKEN_ETH.1,
            kraken_seq,
            step,
            delta(step, 5, true),
        ));
        out.push(ev(
            VenueId::BinanceFutures,
            SymbolId(0),
            step as u64,
            step,
            MarketEvent::Bbo {
                bid_px: bid_px(0),
                bid_qty: SCALE,
                ask_px: ask_px(0),
                ask_qty: SCALE,
            },
        ));
        if step % 4 == 0 {
            out.push(ev(
                VenueId::BinanceFutures,
                SymbolId(0),
                step as u64,
                step,
                MarketEvent::Trade {
                    price: bid_px(0),
                    qty: SCALE / 10,
                    aggressor_side: Side::Ask,
                    trade_id: step as u64,
                },
            ));
        }
    }
    out
}

async fn record(dir: &Path, events: &[NormalizedEvent], max_segment_bytes: u64) -> RecorderStats {
    let registry = SymbolRegistry::with_defaults();
    let mut cfg = RecorderConfig::new(dir);
    cfg.max_segment_uncompressed_bytes = max_segment_bytes;
    cfg.max_segment_duration = Duration::from_secs(60);
    cfg.fsync_on_finalize = false;
    let recorder = AsyncTickRecorder::from_registry(cfg, &registry).expect("start recorder");
    for e in events {
        assert!(
            recorder.try_record(e.clone()),
            "bounded queue sized for the test"
        );
    }
    recorder.finish().await.expect("finish")
}

fn read_segment(path: &Path) -> Vec<NormalizedEvent> {
    let mut reader = TickReader::open(path).expect("open segment");
    let mut out = Vec::new();
    while let Some(e) = reader.next_event().expect("read event") {
        out.push(e);
    }
    out
}

fn scan_cfg() -> ScanConfig {
    ScanConfig {
        top_k: 20,
        stall_ms: 1_000,
        move_bps: 5.0,
        move_window_ms: 500,
        follow_window_ms: 500,
        max_stale_ms: 2_000,
        reorder_window_ms: 250,
    }
}

fn unseeded_deltas(path: &Path) -> u64 {
    let rec = Recording::open(path).expect("open recording");
    scan_anomalies(&rec, &EventFilter::default(), scan_cfg())
        .expect("scan")
        .stats
        .unseeded_book_deltas
}

/// The book every downstream consumer holds after reading `events` in order.
fn replay_books(events: &[NormalizedEvent], books: &mut HashMap<(VenueId, SymbolId), L2Book<10>>) {
    for e in events {
        match &e.payload {
            MarketEvent::BookSnapshot { bids, asks } => {
                books
                    .entry((e.venue, e.symbol))
                    .or_default()
                    .apply_snapshot(bids, asks, e.seq);
            }
            MarketEvent::BookDelta {
                side, price, qty, ..
            } => {
                if let Some(book) = books.get_mut(&(e.venue, e.symbol)) {
                    book.apply_delta(*side, *price, *qty, e.seq);
                }
            }
            _ => {}
        }
    }
}

#[tokio::test]
async fn every_rotated_segment_replays_standalone_with_zero_unseeded_book_deltas() {
    let dir = unique_test_dir("standalone");
    let events = delta_only_feed(1_200);
    let stats = record(&dir, &events, 24 * 1024).await;

    assert!(
        stats.segments.len() >= 4,
        "expected several rotations, got {}",
        stats.segments.len()
    );
    assert_eq!(stats.events_written, events.len() as u64);
    assert_eq!(stats.forced_mid_batch_rotations, 0);
    assert_eq!(
        stats.segments[0].checkpoint_events, 0,
        "nothing to checkpoint yet"
    );

    let mut continuous: HashMap<(VenueId, SymbolId), L2Book<10>> = HashMap::new();
    for (idx, seg) in stats.segments.iter().enumerate() {
        let frames = read_segment(&seg.path);
        assert_eq!(
            frames.len() as u64,
            seg.checkpoint_events + seg.events_written,
            "segment {idx} frame count"
        );

        if idx > 0 {
            // The rotated segment alone, through the real `mm zoom` scanner.
            assert_eq!(unseeded_deltas(&seg.path), 0, "segment {idx} standalone");

            // Opens with one checkpoint per seeded book, each holding exactly the book a reader of
            // every earlier segment holds (15 snapshot levels already truncated to 10).
            assert_eq!(seg.checkpoint_events, 2, "segment {idx}");
            let mut checkpointed: Vec<(VenueId, SymbolId)> = Vec::new();
            for cp in &frames[..2] {
                let MarketEvent::BookSnapshot { bids, asks } = &cp.payload else {
                    panic!("segment {idx} must open with BookSnapshot checkpoints, got {cp:?}");
                };
                let expected = &continuous[&(cp.venue, cp.symbol)];
                assert_eq!(
                    bids.as_slice(),
                    expected.bids(),
                    "segment {idx} {}",
                    cp.venue
                );
                assert_eq!(
                    asks.as_slice(),
                    expected.asks(),
                    "segment {idx} {}",
                    cp.venue
                );
                assert_eq!(cp.seq, expected.last_seq());
                checkpointed.push((cp.venue, cp.symbol));
            }
            checkpointed.sort_by_key(|(v, s)| (v.as_u8(), s.as_u16()));
            let mut want = vec![LIGHTER_BTC, KRAKEN_ETH];
            want.sort_by_key(|(v, s)| (v.as_u8(), s.as_u16()));
            assert_eq!(checkpointed, want);
        }

        // No rotation splits a venue update: the last Lighter delta before every boundary closes
        // its batch.
        if idx + 1 < stats.segments.len() {
            let last_lighter_delta = frames
                .iter()
                .rev()
                .find_map(|e| match e.payload {
                    MarketEvent::BookDelta {
                        is_last_in_batch, ..
                    } if (e.venue, e.symbol) == LIGHTER_BTC => Some(is_last_in_batch),
                    _ => None,
                })
                .expect("every segment carries Lighter deltas");
            assert!(last_lighter_delta, "segment {idx} ends mid-batch");
        }

        replay_books(&frames, &mut continuous);
    }

    assert_eq!(unseeded_deltas(&dir), 0, "whole recording");
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_book_invalidated_by_a_sequence_gap_is_not_checkpointed_until_its_next_snapshot() {
    let dir = unique_test_dir("gap");
    let mut events = delta_only_feed(400);
    // Kraken loses updates at step 401: its books are unusable until it re-snapshots at step 801.
    events.push(ev(
        VenueId::KrakenFutures,
        KRAKEN_ETH.1,
        0,
        401,
        MarketEvent::FeedStatus {
            conn_id: 0,
            status: FeedStatusKind::SequenceGap {
                expected: 50_401,
                got: 50_405,
            },
        },
    ));
    let mut kraken_seq = 50_405;
    for step in 401..=1_200 {
        if step == 801 {
            kraken_seq += 1;
            events.push(ev(
                KRAKEN_ETH.0,
                KRAKEN_ETH.1,
                kraken_seq,
                step,
                snapshot(12, step),
            ));
        }
        kraken_seq += 1;
        events.push(ev(
            KRAKEN_ETH.0,
            KRAKEN_ETH.1,
            kraken_seq,
            step,
            delta(step, 5, true),
        ));
        // Lighter keeps streaming (its own batches are complete per step).
        for salt in 0..3 {
            events.push(ev(
                LIGHTER_BTC.0,
                LIGHTER_BTC.1,
                10_000 + (step as u64) * 3 + salt as u64,
                step,
                delta(step, salt, salt == 2),
            ));
        }
    }
    let stats = record(&dir, &events, 16 * 1024).await;
    assert!(stats.segments.len() >= 4, "{}", stats.segments.len());

    // Every rotated segment starting between the gap and the re-snapshot checkpoints only Lighter.
    let mut saw_gapped_rotation = false;
    for seg in stats.segments.iter().skip(1) {
        let frames = read_segment(&seg.path);
        let checkpoints = &frames[..seg.checkpoint_events as usize];
        let first_step = (frames[seg.checkpoint_events as usize]
            .timings
            .wire_recv_wall_ns
            - BASE_WALL_NS)
            / STEP_NS;
        let kraken_checkpointed = checkpoints
            .iter()
            .any(|c| c.venue == VenueId::KrakenFutures);
        if (402..801).contains(&first_step) {
            saw_gapped_rotation = true;
            assert!(
                !kraken_checkpointed,
                "gapped Kraken book checkpointed at step {first_step}"
            );
        } else if first_step > 801 {
            assert!(
                kraken_checkpointed,
                "re-seeded Kraken book missing at step {first_step}"
            );
        }
    }
    assert!(saw_gapped_rotation, "test must rotate inside the gap");

    // Standalone segments now see exactly the unseeded deltas a full replay sees: the Kraken
    // deltas between the gap and the re-snapshot, and nothing more.
    let continuous = unseeded_deltas(&dir);
    assert_eq!(continuous, 400, "Kraken deltas from step 401 through 800");
    let standalone_total: u64 = stats
        .segments
        .iter()
        .map(|s| unseeded_deltas(&s.path))
        .sum();
    assert_eq!(standalone_total, continuous);

    let _ = fs::remove_dir_all(&dir);
}
