//! `mm export --format parquet`: every recorded event decodes back exactly from the documented
//! columns (no float or timestamp loss), rows are sorted per row group as declared, and the file
//! beats the row-wise `.mmtick.zst` archive on size.

use std::collections::HashMap;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use mm_core::{
    BookLevel, EventTimings, FeedStatusKind, LiquidationPriceKind, MarketEvent, NormalizedEvent,
    SymbolId, TickSink, VenueId,
};
use mm_recorder::{ArchiveHeader, SegmentDirReader, TickWriter, export_to_parquet};
use parquet::basic::Compression;
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::record::{Field, List};

fn unique_test_dir(label: &str) -> PathBuf {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let id = COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "mm_recorder_parquet_{}_{}_{}",
        label,
        std::process::id(),
        id
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("create test temp dir");
    dir
}

// ---------------------------------------------------------------------------------------------
// Decoder for the documented `PARQUET_SCHEMA` contract (what a DuckDB/Polars user reconstructs).
// ---------------------------------------------------------------------------------------------

struct DecodedRow {
    venue: String,
    symbol: String,
    event_type: String,
    event: NormalizedEvent,
}

fn long(f: &HashMap<String, Field>, name: &str) -> Option<i64> {
    match &f[name] {
        Field::Null => None,
        Field::Long(v) => Some(*v),
        other => panic!("{name}: expected Long, got {other:?}"),
    }
}

fn ulong(f: &HashMap<String, Field>, name: &str) -> Option<u64> {
    match &f[name] {
        Field::Null => None,
        Field::ULong(v) => Some(*v),
        other => panic!("{name}: expected ULong, got {other:?}"),
    }
}

fn ubyte(f: &HashMap<String, Field>, name: &str) -> Option<u8> {
    match &f[name] {
        Field::Null => None,
        Field::UByte(v) => Some(*v),
        other => panic!("{name}: expected UByte, got {other:?}"),
    }
}

fn string(f: &HashMap<String, Field>, name: &str) -> Option<String> {
    match &f[name] {
        Field::Null => None,
        Field::Str(v) => Some(v.clone()),
        other => panic!("{name}: expected Str, got {other:?}"),
    }
}

fn longs(list: &List) -> Vec<i64> {
    list.elements()
        .iter()
        .map(|e| match e {
            Field::Long(v) => *v,
            other => panic!("list element: expected Long, got {other:?}"),
        })
        .collect()
}

fn levels(f: &HashMap<String, Field>, px: &str, qty: &str) -> Vec<BookLevel> {
    let (Field::ListInternal(p), Field::ListInternal(q)) = (&f[px], &f[qty]) else {
        panic!("{px}/{qty}: snapshot rows carry both level lists");
    };
    let (p, q) = (longs(p), longs(q));
    assert_eq!(p.len(), q.len(), "{px}/{qty} length");
    p.into_iter()
        .zip(q)
        .map(|(p, q)| BookLevel::new(p, q))
        .collect()
}

fn side(f: &HashMap<String, Field>) -> mm_core::Side {
    match string(f, "side").as_deref() {
        Some("bid") => mm_core::Side::Bid,
        Some("ask") => mm_core::Side::Ask,
        other => panic!("side: {other:?}"),
    }
}

fn read_parquet(path: &Path) -> Vec<DecodedRow> {
    let reader = SerializedFileReader::new(File::open(path).expect("open parquet")).unwrap();
    let mut out = Vec::new();
    for row in reader.get_row_iter(None).expect("row iter") {
        let row = row.expect("row");
        let f: HashMap<String, Field> = row
            .get_column_iter()
            .map(|(name, field)| (name.clone(), field.clone()))
            .collect();

        let wall = long(&f, "wire_recv_wall_ns").expect("required");
        let mono = wall.wrapping_sub(long(&f, "wall_minus_mono_ns").expect("required")) as u64;
        let parsed = long(&f, "parse_ns").map_or(0, |d| mono.wrapping_add(d as u64));
        let deduped = long(&f, "dedup_ns").map_or(0, |d| parsed.wrapping_add(d as u64));
        let timings = EventTimings {
            exchange_ts_ns: long(&f, "exchange_ts_ns").expect("required"),
            wire_recv_mono_ns: mono,
            wire_recv_wall_ns: wall,
            parsed_mono_ns: parsed,
            deduped_mono_ns: deduped,
            winner_conn_id: ubyte(&f, "winner_conn_id").expect("required"),
        };
        let event_type = string(&f, "event_type").expect("required");
        let payload = match event_type.as_str() {
            "bbo" => MarketEvent::Bbo {
                bid_px: long(&f, "bid_px").unwrap(),
                bid_qty: long(&f, "bid_qty").unwrap(),
                ask_px: long(&f, "ask_px").unwrap(),
                ask_qty: long(&f, "ask_qty").unwrap(),
            },
            "book_snapshot" => MarketEvent::BookSnapshot {
                bids: levels(&f, "bid_px_levels", "bid_qty_levels"),
                asks: levels(&f, "ask_px_levels", "ask_qty_levels"),
            },
            "book_delta" => MarketEvent::BookDelta {
                side: side(&f),
                price: long(&f, "price").unwrap(),
                qty: long(&f, "qty").unwrap(),
                is_last_in_batch: matches!(f["is_last_in_batch"], Field::Bool(true)),
            },
            "trade" => MarketEvent::Trade {
                price: long(&f, "price").unwrap(),
                qty: long(&f, "qty").unwrap(),
                aggressor_side: side(&f),
                trade_id: ulong(&f, "trade_id").unwrap(),
            },
            "mark_funding" => MarketEvent::MarkFunding {
                mark_px: long(&f, "mark_px").unwrap(),
                index_px: long(&f, "index_px").unwrap(),
                funding_rate_e8: long(&f, "funding_rate_e8").unwrap(),
                next_funding_ts_ns: long(&f, "next_funding_ts_ns").unwrap(),
            },
            "feed_status" => MarketEvent::FeedStatus {
                conn_id: ubyte(&f, "status_conn_id").unwrap(),
                status: match string(&f, "feed_status").unwrap().as_str() {
                    "connected" => FeedStatusKind::Connected,
                    "disconnected" => FeedStatusKind::Disconnected,
                    "resyncing" => FeedStatusKind::Resyncing,
                    "degraded" => FeedStatusKind::Degraded,
                    "sequence_gap" => FeedStatusKind::SequenceGap {
                        expected: ulong(&f, "gap_expected_seq").unwrap(),
                        got: ulong(&f, "gap_got_seq").unwrap(),
                    },
                    other => panic!("feed_status {other}"),
                },
            },
            "liquidation" => MarketEvent::Liquidation {
                side: side(&f),
                price: long(&f, "price").unwrap(),
                price_kind: match string(&f, "liq_price_kind").unwrap().as_str() {
                    "fill" => LiquidationPriceKind::Fill,
                    "bankruptcy" => LiquidationPriceKind::Bankruptcy,
                    other => panic!("liq_price_kind {other}"),
                },
                qty: long(&f, "qty").unwrap(),
                trade_id: ulong(&f, "trade_id"),
            },
            "open_interest" => MarketEvent::OpenInterest {
                open_interest: long(&f, "open_interest").unwrap(),
            },
            "volatility_index" => MarketEvent::VolatilityIndex {
                value: long(&f, "vol_index").unwrap(),
            },
            other => panic!("event_type {other}"),
        };
        let venue = string(&f, "venue").expect("required");
        let symbol_id = match f["symbol_id"] {
            Field::UShort(v) => v,
            ref other => panic!("symbol_id: {other:?}"),
        };
        out.push(DecodedRow {
            event: NormalizedEvent {
                venue: venue.parse().expect("venue name"),
                symbol: SymbolId(symbol_id),
                seq: ulong(&f, "seq").expect("required"),
                timings,
                payload,
            },
            venue,
            symbol: string(&f, "symbol").expect("required"),
            event_type,
        });
    }
    out
}

/// Order-insensitive identity: `Debug` covers every field of every event exactly.
fn canonical(events: impl IntoIterator<Item = NormalizedEvent>) -> Vec<String> {
    let mut v: Vec<String> = events.into_iter().map(|e| format!("{e:?}")).collect();
    v.sort();
    v
}

fn read_archive(input: &Path) -> Vec<NormalizedEvent> {
    SegmentDirReader::open(input)
        .expect("open segments")
        .collect::<Result<Vec<_>, _>>()
        .expect("read segments")
}

// ---------------------------------------------------------------------------------------------

fn timings(wall: i64, mono: u64, parse: u64, dedup: u64, conn: u8, exch: i64) -> EventTimings {
    EventTimings {
        exchange_ts_ns: exch,
        wire_recv_mono_ns: mono,
        wire_recv_wall_ns: wall,
        parsed_mono_ns: if parse == 0 { 0 } else { mono + parse },
        deduped_mono_ns: if dedup == 0 { 0 } else { mono + parse + dedup },
        winner_conn_id: conn,
    }
}

/// Every payload kind plus the edge values a lossy encoding would break.
fn edge_case_segment(segment: i64) -> Vec<NormalizedEvent> {
    let wall0 = 1_796_800_000_000_000_000 + segment * 10_000_000_000;
    let mono0 = 7_000_000_000 + (segment as u64) * 10_000_000_000;
    let t = |i: i64| {
        timings(
            wall0 + i * 1_000,
            mono0 + (i as u64) * 1_000,
            2_500,
            400,
            (i % 3) as u8,
            wall0 - 3_000_000,
        )
    };
    let mut evs = vec![
        NormalizedEvent {
            venue: VenueId::Lighter,
            symbol: SymbolId(1),
            seq: u64::MAX - 7, // above i64::MAX
            timings: t(0),
            payload: MarketEvent::BookSnapshot {
                bids: vec![
                    BookLevel::new(9_999_900_000_000, 12_345),
                    BookLevel::new(9_999_800_000_000, 1),
                ],
                asks: vec![], // one-sided snapshot
            },
        },
        NormalizedEvent {
            venue: VenueId::Lighter,
            symbol: SymbolId(1),
            seq: 3,
            timings: t(1),
            payload: MarketEvent::BookSnapshot {
                bids: vec![],
                asks: vec![],
            },
        },
        NormalizedEvent {
            venue: VenueId::Lighter,
            symbol: SymbolId(1),
            seq: 0,
            timings: t(2),
            payload: MarketEvent::BookDelta {
                side: mm_core::Side::Ask,
                price: 10_000_100_000_000,
                qty: 0, // cancel
                is_last_in_batch: false,
            },
        },
        NormalizedEvent {
            venue: VenueId::BinanceSpot,
            symbol: SymbolId(0),
            seq: 104_902_797_093,
            // Venue omitted the exchange timestamp; parse/dedup never stamped.
            timings: timings(wall0 + 5_000, mono0 + 5_000, 0, 0, 1, 0),
            payload: MarketEvent::Bbo {
                bid_px: 4_661_453_000_000,
                bid_qty: 73_767_000,
                ask_px: 4_661_454_000_000,
                ask_qty: 69_926_000,
            },
        },
        NormalizedEvent {
            venue: VenueId::BinanceFutures,
            symbol: SymbolId(0),
            seq: 77,
            timings: t(6),
            payload: MarketEvent::Trade {
                price: i64::MAX, // extreme fixed-point value survives exactly
                qty: 1,
                aggressor_side: mm_core::Side::Bid,
                trade_id: u64::MAX, // hashed UUID trade ids use the full u64 range
            },
        },
        NormalizedEvent {
            venue: VenueId::Hyperliquid,
            symbol: SymbolId(2),
            seq: 0,
            timings: t(7),
            payload: MarketEvent::MarkFunding {
                mark_px: 15_000_000_000,
                index_px: 14_999_000_000,
                funding_rate_e8: -1_250, // negative funding
                next_funding_ts_ns: wall0 + 3_600_000_000_000,
            },
        },
        NormalizedEvent {
            venue: VenueId::KrakenFutures,
            symbol: SymbolId(1),
            seq: 0,
            timings: t(8),
            payload: MarketEvent::FeedStatus {
                conn_id: 1,
                status: FeedStatusKind::SequenceGap {
                    expected: 50_401,
                    got: u64::MAX,
                },
            },
        },
        NormalizedEvent {
            venue: VenueId::KrakenFutures,
            symbol: SymbolId(0),
            seq: 0,
            timings: t(9),
            payload: MarketEvent::FeedStatus {
                conn_id: 0,
                status: FeedStatusKind::Connected,
            },
        },
    ];
    // A parse stamp earlier than the wire stamp (clock anomaly) must survive as-is, not be clamped.
    let mut anomaly = evs[3].clone();
    anomaly.seq += 1;
    anomaly.timings.parsed_mono_ns = anomaly.timings.wire_recv_mono_ns - 10;
    anomaly.timings.deduped_mono_ns = anomaly.timings.wire_recv_mono_ns + 5;
    evs.push(anomaly);
    // Interleave a few BBOs out of wire-time order (multi-connection write order, `M-010`).
    for i in [14i64, 11, 13, 12] {
        evs.push(NormalizedEvent {
            venue: VenueId::BinanceFutures,
            symbol: SymbolId(0),
            seq: 1_000 + i as u64,
            timings: t(i),
            payload: MarketEvent::Bbo {
                bid_px: 6_500_000_000_000 + i,
                bid_qty: 100_000_000 + i,
                ask_px: 6_500_100_000_000 + i,
                ask_qty: 200_000_000 + i,
            },
        });
    }
    // Liquidation reports (with and without a venue trade id), open interest, volatility index.
    evs.push(NormalizedEvent {
        venue: VenueId::OkxSwap,
        symbol: SymbolId(0),
        seq: 0,
        timings: t(15),
        payload: MarketEvent::Liquidation {
            side: mm_core::Side::Ask,
            price: 13_234_000_000,
            price_kind: LiquidationPriceKind::Bankruptcy,
            qty: 5_505_000_000,
            trade_id: None,
        },
    });
    evs.push(NormalizedEvent {
        venue: VenueId::Lighter,
        symbol: SymbolId(1),
        seq: 43_041_947_314,
        timings: t(16),
        payload: MarketEvent::Liquidation {
            side: mm_core::Side::Bid,
            price: 147_272_000_000,
            price_kind: LiquidationPriceKind::Fill,
            qty: 5_410_000,
            trade_id: Some(43_041_947_314),
        },
    });
    evs.push(NormalizedEvent {
        venue: VenueId::BybitLinear,
        symbol: SymbolId(0),
        seq: 0,
        timings: t(17),
        payload: MarketEvent::OpenInterest {
            open_interest: 7_040_285_600_000,
        },
    });
    evs.push(NormalizedEvent {
        venue: VenueId::Deribit,
        symbol: SymbolId(0),
        seq: 0,
        timings: t(18),
        payload: MarketEvent::VolatilityIndex {
            value: 7_510_000_000,
        },
    });
    evs
}

fn write_segment(dir: &Path, segment: i64, events: &[NormalizedEvent]) {
    let symbols = vec![
        "BTC-USDT".to_string(),
        "ETH-USDT".to_string(),
        "SOL-USDT".to_string(),
    ];
    let header = ArchiveHeader::new(1_796_800_000_000_000_000 + segment, symbols);
    let path = dir.join(format!(
        "ticks_{:020}_{:06}.mmtick.zst",
        1_796_800_000_000_000_000 + segment,
        segment
    ));
    let mut writer = TickWriter::create(&path, &header, 3).expect("create segment");
    for e in events {
        writer.write_event(e).expect("write event");
    }
    writer.finish().expect("finish segment");
}

#[test]
fn parquet_export_round_trips_every_event_exactly_sorted_per_row_group() {
    let dir = unique_test_dir("roundtrip");
    let input = dir.join("segments");
    fs::create_dir_all(&input).unwrap();
    write_segment(&input, 0, &edge_case_segment(0));
    write_segment(&input, 1, &edge_case_segment(1));
    let out = dir.join("export.parquet");

    let stats = export_to_parquet(&input, &out).expect("export");
    let original = read_archive(&input);
    assert_eq!(stats.segments, 2);
    assert_eq!(stats.events, original.len() as u64);
    assert_eq!(stats.row_groups, 2, "one row group per input segment");
    assert_eq!(stats.output_bytes, fs::metadata(&out).unwrap().len());
    assert!(!dir.join("export.parquet.tmp").exists());

    let decoded = read_parquet(&out);
    assert_eq!(
        canonical(decoded.iter().map(|r| r.event.clone())),
        canonical(original),
        "every event must decode back bit-exactly"
    );

    // Rows are sorted by (venue, symbol, event_type, wire time) inside each row group, and the
    // string columns name exactly what the decoded event says.
    let reader = SerializedFileReader::new(File::open(&out).unwrap()).unwrap();
    let mut start = 0usize;
    for rg in reader.metadata().row_groups() {
        let declared: Vec<i32> = rg
            .sorting_columns()
            .expect("sorting columns declared")
            .iter()
            .map(|c| c.column_idx)
            .collect();
        assert_eq!(declared, vec![0, 1, 2, 3]);
        // Parquet records the codec but not its level, so only zstd itself is checkable here.
        for col in rg.columns() {
            assert!(
                matches!(col.compression(), Compression::ZSTD(_)),
                "{} compression {:?}",
                col.column_path(),
                col.compression()
            );
        }
        let rows = &decoded[start..start + rg.num_rows() as usize];
        let keys: Vec<(&str, &str, &str, i64)> = rows
            .iter()
            .map(|r| {
                (
                    r.venue.as_str(),
                    r.symbol.as_str(),
                    r.event_type.as_str(),
                    r.event.timings.wire_recv_wall_ns,
                )
            })
            .collect();
        assert!(
            keys.windows(2).all(|w| w[0] <= w[1]),
            "row group not sorted: {keys:?}"
        );
        for r in rows {
            assert_eq!(r.venue, r.event.venue.as_str());
        }
        start += rg.num_rows() as usize;
    }
    assert_eq!(start, decoded.len());

    let symbols: Vec<&str> = decoded.iter().map(|r| r.symbol.as_str()).collect();
    assert!(
        symbols.contains(&"BTC-USDT")
            && symbols.contains(&"ETH-USDT")
            && symbols.contains(&"SOL-USDT")
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_failed_export_leaves_no_partial_output() {
    let dir = unique_test_dir("failed");
    let input = dir.join("segments");
    fs::create_dir_all(&input).unwrap();
    // A corrupt segment fails mid-read.
    fs::write(
        input.join("ticks_00000000000000000001_000000.mmtick.zst"),
        b"MMTICK01 not zstd",
    )
    .unwrap();
    let out = dir.join("export.parquet");

    assert!(export_to_parquet(&input, &out).is_err());
    assert!(!out.exists(), "no output file on failure");
    assert!(
        !dir.join("export.parquet.tmp").exists(),
        "temporary file cleaned up"
    );
    let _ = fs::remove_dir_all(&dir);
}

/// Real 18-venue capture (`recordings/live_proof`, not in git). Run with
/// `MM_LIVE_PROOF=<dir> cargo test -p mm-recorder --test parquet_export -- --ignored`.
#[test]
#[ignore = "needs the untracked recordings/live_proof capture (set MM_LIVE_PROOF)"]
fn live_proof_parquet_is_lossless_and_much_smaller_than_the_row_archive() {
    let input = PathBuf::from(
        std::env::var("MM_LIVE_PROOF").expect("set MM_LIVE_PROOF to the recordings/live_proof dir"),
    );
    let dir = unique_test_dir("live_proof");
    let out = dir.join("live_proof.parquet");

    let stats = export_to_parquet(&input, &out).expect("export live_proof");
    let original = read_archive(&input);
    assert_eq!(stats.events, original.len() as u64);
    assert_eq!(
        canonical(read_parquet(&out).into_iter().map(|r| r.event)),
        canonical(original),
        "live_proof must decode back bit-exactly"
    );
    let ratio = stats.compression_vs_input();
    println!(
        "live_proof: {} events, {} B .mmtick.zst -> {} B parquet = {ratio:.3}x smaller ({:.2} B/event)",
        stats.events,
        stats.input_bytes,
        stats.output_bytes,
        stats.output_bytes as f64 / stats.events as f64
    );
    assert!(
        ratio >= 2.0,
        "parquet must be >= 2x smaller than .mmtick.zst, got {ratio:.3}x"
    );
    let _ = fs::remove_dir_all(&dir);
}
