//! Liquidation, open-interest and volatility-index events in recordings and exports, and the
//! promise that recordings written before these variants existed still decode.

use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use mm_core::{
    EventTimings, FeedStatusKind, LiquidationPriceKind, MarketEvent, NormalizedEvent, Side,
    SymbolId, SymbolRegistry, TickSink, VenueId,
};
use mm_recorder::{ArchiveHeader, CSV_HEADER, TickReader, TickWriter, export_to_csv};

fn unique_test_dir(label: &str) -> PathBuf {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let id = COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "mm_recorder_ref_{label}_{}_{id}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("create test temp dir");
    dir
}

fn timings(i: u64) -> EventTimings {
    EventTimings {
        exchange_ts_ns: 1_796_826_482_559_000_000 + i as i64,
        wire_recv_mono_ns: 1_000 + i,
        wire_recv_wall_ns: 1_796_826_482_600_000_000 + i as i64,
        parsed_mono_ns: 1_100 + i,
        deduped_mono_ns: 1_200 + i,
        winner_conn_id: 1,
    }
}

/// bincode (v1) layout of a `NormalizedEvent` as written by every recording so far: enum tags
/// are little-endian `u32` variant indices, followed by the fields in declaration order.
fn old_layout_mark_funding_event() -> Vec<u8> {
    let mut b = Vec::new();
    b.extend_from_slice(&3u32.to_le_bytes()); // venue: VenueId::OkxSwap
    b.extend_from_slice(&7u16.to_le_bytes()); // symbol
    b.extend_from_slice(&0u64.to_le_bytes()); // seq
    b.extend_from_slice(&1_796_826_493_695_000_000i64.to_le_bytes()); // exchange_ts_ns
    b.extend_from_slice(&10u64.to_le_bytes()); // wire_recv_mono_ns
    b.extend_from_slice(&1_796_826_493_700_000_000i64.to_le_bytes()); // wire_recv_wall_ns
    b.extend_from_slice(&11u64.to_le_bytes()); // parsed_mono_ns
    b.extend_from_slice(&12u64.to_le_bytes()); // deduped_mono_ns
    b.push(2); // winner_conn_id
    b.extend_from_slice(&4u32.to_le_bytes()); // payload: MarketEvent::MarkFunding
    b.extend_from_slice(&4_960_480_000_000i64.to_le_bytes()); // mark_px
    b.extend_from_slice(&4_962_880_000_000i64.to_le_bytes()); // index_px
    b.extend_from_slice(&642i64.to_le_bytes()); // funding_rate_e8
    b.extend_from_slice(&1_796_832_000_000_000_000i64.to_le_bytes()); // next_funding_ts_ns
    b
}

#[test]
fn recordings_written_before_the_new_variants_still_decode() {
    let decoded: NormalizedEvent =
        bincode::deserialize(&old_layout_mark_funding_event()).expect("old layout decodes");
    assert_eq!(decoded.venue, VenueId::OkxSwap);
    assert_eq!(decoded.symbol, SymbolId(7));
    assert_eq!(decoded.timings.winner_conn_id, 2);
    assert_eq!(
        decoded.payload,
        MarketEvent::MarkFunding {
            mark_px: 4_960_480_000_000,
            index_px: 4_962_880_000_000,
            funding_rate_e8: 642,
            next_funding_ts_ns: 1_796_832_000_000_000_000,
        }
    );

    // The tags old files contain still mean the same variants, and new variants only add tags.
    let tag = |ev: &MarketEvent| {
        let bytes = bincode::serialize(ev).unwrap();
        u32::from_le_bytes(bytes[..4].try_into().unwrap())
    };
    let status = MarketEvent::FeedStatus {
        conn_id: 0,
        status: FeedStatusKind::Connected,
    };
    assert_eq!(tag(&status), 5);
    let liq = MarketEvent::Liquidation {
        side: Side::Ask,
        price: 1,
        price_kind: LiquidationPriceKind::Fill,
        qty: 1,
        trade_id: None,
    };
    assert_eq!(tag(&liq), 6);
    assert_eq!(tag(&MarketEvent::OpenInterest { open_interest: 1 }), 7);
    assert_eq!(tag(&MarketEvent::VolatilityIndex { value: 1 }), 8);

    let venue_tag =
        |v: VenueId| u32::from_le_bytes(bincode::serialize(&v).unwrap()[..4].try_into().unwrap());
    assert_eq!(venue_tag(VenueId::Extended), 19);
    assert_eq!(venue_tag(VenueId::SwissquoteEcn), 22);
}

#[test]
fn liquidation_open_interest_and_vol_index_survive_tick_files_and_csv_export() {
    let dir = unique_test_dir("roundtrip");
    let registry = SymbolRegistry::from_symbols(&["BTC-USDT", "ETH-USDT"]).unwrap();
    let btc = registry.get("BTC-USDT").unwrap();
    let eth = registry.get("ETH-USDT").unwrap();
    let events = vec![
        NormalizedEvent {
            venue: VenueId::OkxSwap,
            symbol: btc,
            seq: 0,
            timings: timings(0),
            payload: MarketEvent::Liquidation {
                side: Side::Ask,
                price: 13_234_000_000,
                price_kind: LiquidationPriceKind::Bankruptcy,
                qty: 5_505_000_000,
                trade_id: None,
            },
        },
        NormalizedEvent {
            venue: VenueId::Lighter,
            symbol: eth,
            seq: 43_041_947_314,
            timings: timings(1),
            payload: MarketEvent::Liquidation {
                side: Side::Bid,
                price: 147_272_000_000,
                price_kind: LiquidationPriceKind::Fill,
                qty: 5_410_000,
                trade_id: Some(43_041_947_314),
            },
        },
        NormalizedEvent {
            venue: VenueId::BybitLinear,
            symbol: btc,
            seq: 0,
            timings: timings(2),
            payload: MarketEvent::OpenInterest {
                open_interest: 7_040_285_600_000,
            },
        },
        NormalizedEvent {
            venue: VenueId::Deribit,
            symbol: btc,
            seq: 0,
            timings: timings(3),
            payload: MarketEvent::VolatilityIndex {
                value: 7_510_000_000,
            },
        },
    ];

    let path = dir.join("ref.mmtick.zst");
    let header = ArchiveHeader::from_registry(1_796_826_482_000_000_000, &registry);
    let mut writer = TickWriter::create(&path, &header, 3).unwrap();
    for ev in &events {
        writer.write_event(ev).unwrap();
    }
    writer.finish().unwrap();

    let mut reader = TickReader::open(&path).unwrap();
    let mut read_back = Vec::new();
    while let Some(ev) = reader.next_event().unwrap() {
        read_back.push(ev);
    }
    assert_eq!(read_back, events);

    let csv_path = dir.join("ref.csv");
    assert_eq!(
        export_to_csv(&path, &csv_path).unwrap(),
        events.len() as u64
    );
    let text = fs::read_to_string(&csv_path).unwrap();
    let header_cols: Vec<&str> = CSV_HEADER.split(',').collect();
    let col = |name: &str| header_cols.iter().position(|c| *c == name).unwrap();
    let rows: Vec<Vec<&str>> = text
        .lines()
        .skip(1)
        .map(|l| l.split(',').collect())
        .collect();
    for row in &rows {
        assert_eq!(row.len(), header_cols.len(), "{row:?}");
    }

    let okx = &rows[0];
    assert_eq!(okx[col("event_type")], "liquidation");
    assert_eq!(okx[col("price")], "13234000000");
    assert_eq!(okx[col("qty")], "5505000000");
    assert_eq!(okx[col("side")], "ask");
    assert_eq!(okx[col("trade_id")], "", "no id is an empty cell, never 0");
    assert_eq!(okx[col("liq_price_kind")], "bankruptcy");

    let lighter = &rows[1];
    assert_eq!(lighter[col("side")], "bid");
    assert_eq!(lighter[col("trade_id")], "43041947314");
    assert_eq!(lighter[col("liq_price_kind")], "fill");

    assert_eq!(rows[2][col("event_type")], "open_interest");
    assert_eq!(rows[2][col("open_interest")], "7040285600000");
    assert_eq!(rows[3][col("event_type")], "volatility_index");
    assert_eq!(rows[3][col("vol_index")], "7510000000");
    // Columns of other kinds stay empty on these rows.
    assert_eq!(rows[3][col("mark_px")], "");
    assert_eq!(rows[2][col("price")], "");

    let _ = fs::remove_dir_all(&dir);
}
