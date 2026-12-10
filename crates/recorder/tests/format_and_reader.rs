use std::fs::{self, File};
use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use mm_core::{
    BookLevel, EventTimings, FeedStatusKind, MarketEvent, NormalizedEvent, Side, SymbolId,
    SymbolRegistry, TickSink, VenueId,
};
use mm_recorder::{
    ArchiveHeader, CSV_HEADER, FORMAT_VERSION_V1, MAGIC_V1, RecorderError, TickReader, TickWriter,
    export_to_csv, export_to_ndjson, inspect_path,
};

fn unique_test_dir(label: &str) -> PathBuf {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let id = COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "mm_recorder_test_{}_{}_{}",
        label,
        std::process::id(),
        id
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("create test temp dir");
    dir
}

fn sample_events(registry: &SymbolRegistry) -> Vec<NormalizedEvent> {
    let btc = registry.get("BTC-USDT").unwrap();
    let eth = registry.get("ETH-USDT").unwrap();
    let sol = registry.get("SOL-USDT").unwrap();
    let xmr = registry.get("XMR-USDT").unwrap();

    let base_wall = 1_733_673_600_000_000_000i64;
    vec![
        NormalizedEvent {
            venue: VenueId::BinanceFutures,
            symbol: btc,
            seq: 1001,
            timings: EventTimings {
                exchange_ts_ns: base_wall - 12_000_000,
                wire_recv_mono_ns: 10_000,
                wire_recv_wall_ns: base_wall,
                parsed_mono_ns: 12_500,
                deduped_mono_ns: 14_000,
                winner_conn_id: 2,
            },
            payload: MarketEvent::Bbo {
                bid_px: 9_800_050_000_000,
                bid_qty: 125_000_000,
                ask_px: 9_800_100_000_000,
                ask_qty: 250_000_000,
            },
        },
        NormalizedEvent {
            venue: VenueId::OkxSwap,
            symbol: eth,
            seq: 1002,
            timings: EventTimings {
                exchange_ts_ns: base_wall + 5_000_000,
                wire_recv_mono_ns: 20_000,
                wire_recv_wall_ns: base_wall + 10_000_000,
                parsed_mono_ns: 23_000,
                deduped_mono_ns: 24_500,
                winner_conn_id: 0,
            },
            payload: MarketEvent::BookSnapshot {
                bids: vec![
                    BookLevel::new(350_000_000_000, 1_500_000_000),
                    BookLevel::new(349_950_000_000, 3_200_000_000),
                ],
                asks: vec![
                    BookLevel::new(350_050_000_000, 900_000_000),
                    BookLevel::new(350_100_000_000, 2_100_000_000),
                ],
            },
        },
        NormalizedEvent {
            venue: VenueId::BybitLinear,
            symbol: sol,
            seq: 1003,
            timings: EventTimings {
                exchange_ts_ns: base_wall + 15_000_000,
                wire_recv_mono_ns: 30_000,
                wire_recv_wall_ns: base_wall + 20_000_000,
                parsed_mono_ns: 31_000,
                deduped_mono_ns: 32_000,
                winner_conn_id: 1,
            },
            payload: MarketEvent::BookDelta {
                side: Side::Bid,
                price: 24_050_000_000,
                qty: 42_000_000_000,
                is_last_in_batch: true,
            },
        },
        NormalizedEvent {
            venue: VenueId::GateFutures,
            symbol: btc,
            seq: 1004,
            timings: EventTimings {
                exchange_ts_ns: base_wall + 25_000_000,
                wire_recv_mono_ns: 40_000,
                wire_recv_wall_ns: base_wall + 30_000_000,
                parsed_mono_ns: 41_200,
                deduped_mono_ns: 42_300,
                winner_conn_id: 3,
            },
            payload: MarketEvent::Trade {
                price: 9_800_100_000_000,
                qty: 50_000_000,
                aggressor_side: Side::Ask,
                trade_id: 99_887_766,
            },
        },
        NormalizedEvent {
            venue: VenueId::Hyperliquid,
            symbol: xmr,
            seq: 1005,
            timings: EventTimings {
                exchange_ts_ns: base_wall + 35_000_000,
                wire_recv_mono_ns: 50_000,
                wire_recv_wall_ns: base_wall + 40_000_000,
                parsed_mono_ns: 52_000,
                deduped_mono_ns: 53_000,
                winner_conn_id: 0,
            },
            payload: MarketEvent::MarkFunding {
                mark_px: 19_500_000_000,
                index_px: 19_480_000_000,
                funding_rate_e8: 12_500,
                next_funding_ts_ns: base_wall + 3_600_000_000_000,
            },
        },
        NormalizedEvent {
            venue: VenueId::Lighter,
            symbol: btc,
            seq: 0,
            timings: EventTimings {
                exchange_ts_ns: 0,
                wire_recv_mono_ns: 60_000,
                wire_recv_wall_ns: base_wall + 50_000_000,
                parsed_mono_ns: 60_500,
                deduped_mono_ns: 61_000,
                winner_conn_id: 1,
            },
            payload: MarketEvent::FeedStatus {
                conn_id: 1,
                status: FeedStatusKind::SequenceGap {
                    expected: 500,
                    got: 504,
                },
            },
        },
        NormalizedEvent {
            venue: VenueId::Lighter,
            symbol: SymbolId(0),
            seq: 0,
            timings: EventTimings {
                exchange_ts_ns: 0,
                wire_recv_mono_ns: 70_000,
                wire_recv_wall_ns: base_wall + 60_000_000,
                parsed_mono_ns: 70_500,
                deduped_mono_ns: 71_000,
                winner_conn_id: 0,
            },
            payload: MarketEvent::FeedStatus {
                conn_id: 0,
                status: FeedStatusKind::Connected,
            },
        },
    ]
}

#[test]
fn round_trip_all_market_event_variants_and_symbol_table() {
    let dir = unique_test_dir("round_trip");
    let archive_path = dir.join("all_variants.mmtick.zst");

    let registry = SymbolRegistry::with_defaults();
    let header = ArchiveHeader::from_registry(1_733_673_600_000_000_000, &registry);
    let expected = sample_events(&registry);

    let mut writer = TickWriter::create(&archive_path, &header, 3).expect("create writer");
    for ev in &expected {
        writer.write_event(ev).expect("write event");
    }
    writer.flush().expect("flush");
    let written = writer.finish().expect("finish");
    assert_eq!(written, expected.len() as u64);

    let reader = TickReader::open(&archive_path).expect("open reader");
    assert_eq!(reader.header(), &header);
    assert_eq!(reader.header().version, FORMAT_VERSION_V1);
    assert_eq!(reader.symbol_name(SymbolId(0)), Some("BTC-USDT"));
    assert_eq!(reader.symbol_name(SymbolId(5)), Some("XMR-USDT"));

    let replayed: Vec<NormalizedEvent> = reader
        .collect::<Result<Vec<_>, _>>()
        .expect("lossless iteration");
    assert_eq!(replayed, expected);

    let _ = fs::remove_dir_all(&dir);
}

/// The `v1` header as written before the segment-continuity extension existed.
#[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq)]
struct PreContinuityHeader {
    version: u16,
    created_wall_ns: i64,
    symbols: Vec<String>,
}

#[test]
fn headers_before_and_after_the_continuity_extension_stay_mutually_readable() {
    let dir = unique_test_dir("header_compat");
    let registry = SymbolRegistry::with_defaults();
    let events = sample_events(&registry);
    let symbols: Vec<String> = vec!["BTC-USDT".to_string(), "ETH-USDT".to_string()];

    // A segment written by an older recorder reads as one that follows nothing and holds no
    // checkpoints.
    let old_path = dir.join("old.mmtick.zst");
    let old_header = PreContinuityHeader {
        version: FORMAT_VERSION_V1,
        created_wall_ns: 1_733_673_600_000_000_000,
        symbols: symbols.clone(),
    };
    let mut frames = Vec::new();
    for ev in &events {
        let bytes = bincode::serialize(ev).unwrap();
        frames.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
        frames.extend_from_slice(&bytes);
    }
    write_raw_zstd_archive(
        &old_path,
        &bincode::serialize(&old_header).unwrap(),
        &frames,
    );
    let reader = TickReader::open(&old_path).expect("old header reads");
    assert_eq!(
        reader.header(),
        &ArchiveHeader::new(old_header.created_wall_ns, symbols.clone())
    );
    assert_eq!(read_all_strict(&old_path).expect("old events"), events);

    // A header with the extension round-trips, and an older reader (which decodes only the base
    // fields and tolerates trailing header bytes) still reads it.
    let new_path = dir.join("new.mmtick.zst");
    let mut header = ArchiveHeader::new(1_733_673_600_000_000_001, symbols.clone());
    header.checkpoint_frames = 0;
    header.follows_segment_created_wall_ns = Some(old_header.created_wall_ns);
    let mut writer = TickWriter::create(&new_path, &header, 3).unwrap();
    for ev in &events {
        writer.write_event(ev).unwrap();
    }
    writer.finish().unwrap();
    assert_eq!(TickReader::read_header(&new_path).unwrap(), header);

    let raw = fs::read(&new_path).unwrap();
    let mut stream = zstd::stream::read::Decoder::new(&raw[MAGIC_V1.len()..]).unwrap();
    let mut len = [0u8; 4];
    std::io::Read::read_exact(&mut stream, &mut len).unwrap();
    let mut header_bytes = vec![0u8; u32::from_le_bytes(len) as usize];
    std::io::Read::read_exact(&mut stream, &mut header_bytes).unwrap();
    let as_seen_by_old_reader: PreContinuityHeader = bincode::deserialize(&header_bytes).unwrap();
    assert_eq!(
        as_seen_by_old_reader,
        PreContinuityHeader {
            version: FORMAT_VERSION_V1,
            created_wall_ns: header.created_wall_ns,
            symbols,
        }
    );

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn bad_magic_and_unsupported_version_fail_loudly() {
    let dir = unique_test_dir("bad_header");

    // 1. Bad magic
    let bad_magic_path = dir.join("bad_magic.mmtick.zst");
    fs::write(&bad_magic_path, b"NOTMAGIC12345678").unwrap();
    assert!(matches!(
        TickReader::open(&bad_magic_path),
        Err(RecorderError::InvalidMagic)
    ));

    // 2. Truncated magic (< 8 bytes)
    let short_magic_path = dir.join("short_magic.mmtick.zst");
    fs::write(&short_magic_path, b"MMTI").unwrap();
    assert!(matches!(
        TickReader::open(&short_magic_path),
        Err(RecorderError::TruncatedFrame {
            expected_bytes: 8,
            actual_bytes: 4
        })
    ));

    // 3. Unsupported schema version
    let bad_ver_path = dir.join("bad_version.mmtick.zst");
    let future_header = ArchiveHeader {
        version: 99,
        ..ArchiveHeader::new(12345, vec!["BTC-USDT".to_string()])
    };
    let writer = TickWriter::create(&bad_ver_path, &future_header, 1).unwrap();
    writer.finish().unwrap();
    assert!(matches!(
        TickReader::open(&bad_ver_path),
        Err(RecorderError::UnsupportedVersion(99))
    ));

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn truncated_and_corrupt_frames_fail_loudly_never_silent_eof() {
    let dir = unique_test_dir("corrupt");
    let registry = SymbolRegistry::with_defaults();
    let header = ArchiveHeader::from_registry(1_733_673_600_000_000_000, &registry);
    let events = sample_events(&registry);

    // Produce a valid reference archive first.
    let valid_path = dir.join("valid.mmtick.zst");
    let mut writer = TickWriter::create(&valid_path, &header, 3).unwrap();
    for _ in 0..20 {
        for ev in &events {
            writer.write_event(ev).unwrap();
        }
    }
    writer.finish().unwrap();
    let valid_bytes = fs::read(&valid_path).unwrap();

    // Case 1: Truncated compressed file (missing last 3 bytes — zstd checksum/epilogue cut off).
    let cut_tail_path = dir.join("cut_tail.mmtick.zst");
    fs::write(&cut_tail_path, &valid_bytes[..valid_bytes.len() - 3]).unwrap();
    let res = read_all_strict(&cut_tail_path);
    assert!(
        res.is_err(),
        "truncated zstd trailer must fail loudly, not silently return EOF"
    );

    // Case 2: Truncated halfway through the compressed payload.
    let cut_mid_path = dir.join("cut_mid.mmtick.zst");
    fs::write(&cut_mid_path, &valid_bytes[..valid_bytes.len() / 2]).unwrap();
    let res = read_all_strict(&cut_mid_path);
    assert!(
        res.is_err(),
        "mid-file truncation must fail loudly, not silently return EOF"
    );

    // Case 3: Bit flip inside compressed bytes (detected by zstd frame checksum/decoder).
    let mut flipped = valid_bytes.clone();
    let flip_idx = flipped.len() / 2;
    flipped[flip_idx] ^= 0xFF;
    let flipped_path = dir.join("flipped.mmtick.zst");
    fs::write(&flipped_path, &flipped).unwrap();
    let res = read_all_strict(&flipped_path);
    assert!(
        res.is_err(),
        "corrupted compressed byte must fail loudly"
    );

    // Case 4: Valid zstd frame with partial 2-byte trailing length prefix inside stream.
    let partial_len_path = dir.join("partial_len.mmtick.zst");
    write_raw_zstd_archive(
        &partial_len_path,
        &bincode::serialize(&header).unwrap(),
        &[0x10, 0x00],
    );
    let mut reader = TickReader::open(&partial_len_path).unwrap();
    assert!(matches!(
        reader.next_event(),
        Err(RecorderError::TruncatedFrame {
            expected_bytes: 4,
            actual_bytes: 2
        })
    ));

    // Case 5: Valid zstd frame declaring 100-byte event body, only 12 bytes present.
    let short_body_path = dir.join("short_body.mmtick.zst");
    let mut raw = Vec::new();
    raw.extend_from_slice(&100u32.to_le_bytes());
    raw.extend_from_slice(&[0xAB; 12]);
    write_raw_zstd_archive(
        &short_body_path,
        &bincode::serialize(&header).unwrap(),
        &raw,
    );
    let mut reader = TickReader::open(&short_body_path).unwrap();
    assert!(matches!(
        reader.next_event(),
        Err(RecorderError::TruncatedFrame {
            expected_bytes: 100,
            actual_bytes: 12
        })
    ));

    // Case 6: Oversized frame length (u32::MAX) rejected cleanly without OOM.
    let huge_len_path = dir.join("huge_len.mmtick.zst");
    write_raw_zstd_archive(
        &huge_len_path,
        &bincode::serialize(&header).unwrap(),
        &u32::MAX.to_le_bytes(),
    );
    let mut reader = TickReader::open(&huge_len_path).unwrap();
    assert!(matches!(
        reader.next_event(),
        Err(RecorderError::FrameTooLarge { .. })
    ));

    // Case 7: Corrupted bincode payload inside valid length-prefixed frame.
    let bad_bincode_path = dir.join("bad_bincode.mmtick.zst");
    let mut bad_frame = Vec::new();
    bad_frame.extend_from_slice(&6u32.to_le_bytes());
    bad_frame.extend_from_slice(&[0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF]);
    write_raw_zstd_archive(
        &bad_bincode_path,
        &bincode::serialize(&header).unwrap(),
        &bad_frame,
    );
    let mut reader = TickReader::open(&bad_bincode_path).unwrap();
    assert!(matches!(reader.next_event(), Err(RecorderError::Codec(_))));

    let _ = fs::remove_dir_all(&dir);
}

fn read_all_strict(path: &PathBuf) -> Result<Vec<NormalizedEvent>, RecorderError> {
    let mut reader = TickReader::open(path)?;
    let mut out = Vec::new();
    while let Some(ev) = reader.next_event()? {
        out.push(ev);
    }
    Ok(out)
}

fn write_raw_zstd_archive(path: &PathBuf, hdr_bytes: &[u8], trailing_payload: &[u8]) {
    let mut file = File::create(path).unwrap();
    file.write_all(MAGIC_V1).unwrap();
    let mut enc = zstd::stream::write::Encoder::new(file, 1).unwrap();
    enc.include_checksum(true).unwrap();
    enc.write_all(&(hdr_bytes.len() as u32).to_le_bytes())
        .unwrap();
    enc.write_all(hdr_bytes).unwrap();
    enc.write_all(trailing_payload).unwrap();
    enc.finish().unwrap();
}

/// Minimal RFC 4180 CSV line splitter for verifying exact column count and field values.
fn parse_csv_line(line: &str) -> Vec<String> {
    let mut fields = Vec::new();
    let mut cur = String::new();
    let mut chars = line.chars().peekable();
    let mut in_quotes = false;
    while let Some(ch) = chars.next() {
        if in_quotes {
            if ch == '"' {
                if chars.peek() == Some(&'"') {
                    chars.next();
                    cur.push('"');
                } else {
                    in_quotes = false;
                }
            } else {
                cur.push(ch);
            }
        } else if ch == '"' {
            in_quotes = true;
        } else if ch == ',' {
            fields.push(std::mem::take(&mut cur));
        } else {
            cur.push(ch);
        }
    }
    fields.push(cur);
    fields
}

#[test]
fn export_csv_ndjson_and_record_summary() {
    let dir = unique_test_dir("export");
    let archive_path = dir.join("sample.mmtick.zst");
    let csv_path = dir.join("sample.csv");
    let ndjson_path = dir.join("sample.ndjson");

    let registry = SymbolRegistry::with_defaults();
    let header = ArchiveHeader::from_registry(1_733_673_600_000_000_000, &registry);
    let events = sample_events(&registry);

    let mut writer = TickWriter::create(&archive_path, &header, 3).unwrap();
    for ev in &events {
        writer.write_event(ev).unwrap();
    }
    writer.finish().unwrap();

    // CSV export
    let csv_count = export_to_csv(&archive_path, &csv_path).expect("export CSV");
    assert_eq!(csv_count, events.len() as u64);
    let csv_text = fs::read_to_string(&csv_path).unwrap();
    let csv_lines: Vec<&str> = csv_text.lines().collect();
    assert_eq!(csv_lines.len(), events.len() + 1);
    assert_eq!(csv_lines[0], CSV_HEADER);
    let expected_cols = parse_csv_line(CSV_HEADER).len();
    assert_eq!(expected_cols, 29);

    for (idx, line) in csv_lines.iter().skip(1).enumerate() {
        let cols = parse_csv_line(line);
        assert_eq!(
            cols.len(),
            expected_cols,
            "CSV row {idx} has wrong column count: {line}"
        );
    }

    // Check specific exported fields on BBO row (row 0) and BookSnapshot row (row 1)
    let bbo_cols = parse_csv_line(csv_lines[1]);
    assert_eq!(bbo_cols[0], events[0].timings.exchange_ts_ns.to_string());
    assert_eq!(bbo_cols[1], "10000");
    assert_eq!(bbo_cols[2], events[0].timings.wire_recv_wall_ns.to_string());
    assert_eq!(bbo_cols[3], "12500");
    assert_eq!(bbo_cols[4], "14000");
    assert_eq!(bbo_cols[5], "2");
    assert_eq!(bbo_cols[6], "binance-futures");
    assert_eq!(bbo_cols[7], "BTC-USDT");
    assert_eq!(bbo_cols[8], "1001");
    assert_eq!(bbo_cols[9], "bbo");
    assert_eq!(bbo_cols[10], "9800050000000");

    let snap_cols = parse_csv_line(csv_lines[2]);
    assert_eq!(snap_cols[9], "book_snapshot");
    let snap_json: serde_json::Value =
        serde_json::from_str(&snap_cols[25]).expect("valid levels_json");
    assert_eq!(snap_json["bids"].as_array().unwrap().len(), 2);
    assert_eq!(snap_json["asks"].as_array().unwrap().len(), 2);

    // NDJSON export
    let ndjson_count = export_to_ndjson(&archive_path, &ndjson_path).expect("export NDJSON");
    assert_eq!(ndjson_count, events.len() as u64);
    let ndjson_text = fs::read_to_string(&ndjson_path).unwrap();
    let ndjson_lines: Vec<&str> = ndjson_text.lines().collect();
    assert_eq!(ndjson_lines.len(), events.len());

    let first_json: serde_json::Value = serde_json::from_str(ndjson_lines[0]).unwrap();
    assert_eq!(first_json["venue"], "binance-futures");
    assert_eq!(first_json["symbol"], "BTC-USDT");
    assert_eq!(first_json["winner_conn_id"], 2);
    assert_eq!(first_json["parsed_mono_ns"], 12500);
    assert_eq!(first_json["deduped_mono_ns"], 14000);
    assert_eq!(first_json["event_type"], "bbo");

    // RecordSummary inspection
    let summary = inspect_path(&archive_path).expect("inspect file");
    assert_eq!(summary.segments, 1);
    assert_eq!(summary.total_events, events.len() as u64);
    assert!(summary.compressed_bytes > 0);
    assert!(summary.uncompressed_bytes > 0);
    assert!(summary.compression_ratio > 0.0);
    assert!(summary.compressed_bytes_per_event > 0.0);
    assert_eq!(summary.events_by_venue.get("binance-futures"), Some(&1));
    assert_eq!(summary.events_by_venue.get("lighter"), Some(&2));
    assert_eq!(summary.events_by_symbol.get("BTC-USDT"), Some(&4));
    assert_eq!(summary.events_by_symbol.get("XMR-USDT"), Some(&1));
    assert_eq!(summary.span_ns(), Some(60_000_000));
    assert_eq!(
        summary.min_exchange_ts_ns,
        Some(1_733_673_600_000_000_000 - 12_000_000)
    );
    assert_eq!(
        summary.max_exchange_ts_ns,
        Some(1_733_673_600_000_000_000 + 35_000_000)
    );

    let _ = fs::remove_dir_all(&dir);
}
