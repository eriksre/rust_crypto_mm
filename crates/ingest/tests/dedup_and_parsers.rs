use mm_core::{
    EventTimings, MarketEvent, NormalizedEvent, SCALE, Side, SymbolId, SymbolRegistry, VenueId,
};
use mm_ingest::{
    DedupOutcome, PacketDeduplicator, ParseOutcome, VenueAdapter,
    venues::{BinanceFuturesAdapter, BybitLinearAdapter, OkxSwapAdapter},
};

fn make_bbo(venue: VenueId, seq: u64, conn_id: u8, mono_ns: u64, exch_ts_ns: i64, bid: i64) -> NormalizedEvent {
    let mut timings = EventTimings::from_wire(mono_ns, exch_ts_ns + 1_000_000, conn_id);
    timings.exchange_ts_ns = exch_ts_ns;
    timings.parsed_mono_ns = mono_ns + 500;
    NormalizedEvent {
        venue,
        symbol: SymbolId(0),
        seq,
        timings,
        payload: MarketEvent::Bbo {
            bid_px: bid,
            bid_qty: SCALE,
            ask_px: bid + SCALE,
            ask_qty: SCALE,
        },
    }
}

#[test]
fn deduplicator_tracks_sequence_winners_gaps_and_exact_latency_saved() {
    let mut dedup = PacketDeduplicator::default();

    // Conn 0 wins seq 100 at t = 1_000_000 ns
    let e1 = make_bbo(VenueId::BinanceFutures, 100, 0, 1_000_000, 10_000, 95_000 * SCALE);
    assert_eq!(dedup.check_and_record(&e1), DedupOutcome::Accept { seq_gap: None });

    // Conn 1 arrives 250 us later with seq 100 -> duplicate saving 250_000 ns
    let e2 = make_bbo(VenueId::BinanceFutures, 100, 1, 1_250_000, 10_000, 95_000 * SCALE);
    assert_eq!(
        dedup.check_and_record(&e2),
        DedupOutcome::Duplicate {
            winner_conn_id: 0,
            latency_saved_ns: 250_000,
        }
    );

    // Conn 1 wins seq 105 (gap 101..105) at t = 2_000_000 ns
    let e3 = make_bbo(VenueId::BinanceFutures, 105, 1, 2_000_000, 11_000, 95_001 * SCALE);
    assert_eq!(
        dedup.check_and_record(&e3),
        DedupOutcome::Accept {
            seq_gap: Some((101, 105))
        }
    );

    // Stale BBO seq 102 arriving after 105 is dropped
    let e_stale = make_bbo(VenueId::BinanceFutures, 102, 0, 2_100_000, 10_500, 95_000 * SCALE);
    assert!(matches!(dedup.check_and_record(&e_stale), DedupOutcome::Duplicate { .. }));

    // Conn 0 delivers duplicate seq 105 1_500 us later
    let e4 = make_bbo(VenueId::BinanceFutures, 105, 0, 3_500_000, 11_000, 95_001 * SCALE);
    assert_eq!(
        dedup.check_and_record(&e4),
        DedupOutcome::Duplicate {
            winner_conn_id: 1,
            latency_saved_ns: 1_500_000,
        }
    );

    let snap = dedup.stats_for(VenueId::BinanceFutures, 2).unwrap();
    assert_eq!(snap.accepted, 2);
    assert_eq!(snap.duplicates_dropped, 3);
    assert_eq!(snap.seq_gaps, 1);
    assert_eq!(snap.conn_wins, vec![1, 1]);
    assert_eq!(snap.saved_samples, 2);
    assert!(snap.saved_max_us >= 1490.0 && snap.saved_max_us <= 1510.0);
}

#[test]
fn deduplicator_hash_fallback_dedups_seq_zero_events_by_ts_and_payload() {
    let mut dedup = PacketDeduplicator::default();

    let mut t0 = EventTimings::from_wire(5_000_000, 5_000_000, 0);
    t0.exchange_ts_ns = 1_700_000_000_000_000_000;
    let trade_a_conn0 = NormalizedEvent {
        venue: VenueId::BybitLinear,
        symbol: SymbolId(0),
        seq: 0,
        timings: t0,
        payload: MarketEvent::Trade {
            price: 100 * SCALE,
            qty: SCALE,
            aggressor_side: Side::Bid,
            trade_id: 42,
        },
    };
    assert_eq!(
        dedup.check_and_record(&trade_a_conn0),
        DedupOutcome::Accept { seq_gap: None }
    );

    // Distinct trade at the exact same exchange timestamp must NOT collide
    let mut trade_b_conn0 = trade_a_conn0.clone();
    if let MarketEvent::Trade { trade_id, .. } = &mut trade_b_conn0.payload {
        *trade_id = 43;
    }
    assert_eq!(
        dedup.check_and_record(&trade_b_conn0),
        DedupOutcome::Accept { seq_gap: None }
    );

    // Same trade arriving 400 us later on conn 1 MUST deduplicate and record 400 us saved
    let mut trade_a_conn1 = trade_a_conn0.clone();
    trade_a_conn1.timings.winner_conn_id = 1;
    trade_a_conn1.timings.wire_recv_mono_ns = 5_400_000;
    assert_eq!(
        dedup.check_and_record(&trade_a_conn1),
        DedupOutcome::Duplicate {
            winner_conn_id: 0,
            latency_saved_ns: 400_000,
        }
    );
}

#[test]
fn reference_adapters_parse_valid_frames_and_reject_malformed_loudly() {
    let reg = SymbolRegistry::with_defaults();
    let timings = EventTimings::from_wire(1000, 2000, 0);
    let mut out = Vec::new();

    // Binance Futures bookTicker
    let binance = BinanceFuturesAdapter;
    let raw_binance = br#"{"stream":"btcusdt@bookTicker","data":{"e":"bookTicker","u":12345,"s":"BTCUSDT","b":"95000.1","B":"1.25","a":"95000.2","A":"0.75","T":1700000000100,"E":1700000000102}}"#;
    assert_eq!(
        binance.parse_frame(raw_binance, &reg, timings, &mut out),
        ParseOutcome::Events(1)
    );
    assert_eq!(out[0].seq, 12345);
    assert_eq!(out[0].timings.exchange_ts_ns, 1_700_000_000_100_000_000);
    assert!(matches!(
        binance.parse_frame(br#"{"bad":true}"#, &reg, timings, &mut out),
        ParseOutcome::Error(_)
    ));

    // Bybit Linear orderbook.1 & subscribe ack
    out.clear();
    let bybit = BybitLinearAdapter;
    let raw_bybit_ack = br#"{"success":true,"ret_msg":"","conn_id":"abc","op":"subscribe"}"#;
    assert_eq!(
        bybit.parse_frame(raw_bybit_ack, &reg, timings, &mut out),
        ParseOutcome::Control
    );
    let raw_bybit_bbo = br#"{"topic":"orderbook.1.SOLUSDT","type":"snapshot","ts":1700000000500,"data":{"s":"SOLUSDT","b":[["180.25","12.5"]],"a":[["180.26","9.0"]],"u":88,"seq":999111},"cts":1700000000498}"#;
    assert_eq!(
        bybit.parse_frame(raw_bybit_bbo, &reg, timings, &mut out),
        ParseOutcome::Events(1)
    );
    assert_eq!(out[0].seq, 999111);

    // OKX Swap bbo-tbt & pong
    out.clear();
    let okx = OkxSwapAdapter;
    assert_eq!(
        okx.parse_frame(b"pong", &reg, timings, &mut out),
        ParseOutcome::Control
    );
    let raw_okx_bbo = br#"{"arg":{"channel":"bbo-tbt","instId":"BTC-USDT-SWAP"},"data":[{"asks":[["95001.5","10","0","2"]],"bids":[["95001.0","15","0","3"]],"ts":"1700000000777","seqId":555666}]}"#;
    assert_eq!(
        okx.parse_frame(raw_okx_bbo, &reg, timings, &mut out),
        ParseOutcome::Events(1)
    );
    assert_eq!(out[0].seq, 555666);

    // Reversed key order & trailing garbage must preserve strict JSON parity without leaking events.
    out.clear();
    let reversed_binance = br#"{"data":{"e":"bookTicker","u":777,"s":"BTCUSDT","b":"95000.1","B":"1.25","a":"95000.2","A":"0.75","T":1700000000100,"E":1700000000102},"stream":"btcusdt@bookTicker"}"#;
    assert_eq!(
        binance.parse_frame(reversed_binance, &reg, timings, &mut out),
        ParseOutcome::Events(1)
    );
    assert_eq!(out[0].seq, 777);

    out.clear();
    let trailing_garbage = br#"{"stream":"btcusdt@bookTicker","data":{"e":"bookTicker","u":778,"s":"BTCUSDT","b":"95000.1","B":"1.25","a":"95000.2","A":"0.75","T":1700000000100,"E":1700000000102}} trailing"#;
    assert!(matches!(
        binance.parse_frame(trailing_garbage, &reg, timings, &mut out),
        ParseOutcome::Error(_)
    ));
    assert!(out.is_empty(), "malformed trailing bytes must not leak events into out");
}
