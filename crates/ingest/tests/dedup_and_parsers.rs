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

    // Stale BBO seq 102 arriving after 105 is dropped; conn 0 trails conn 1, which set the
    // high-water mark.
    let e_stale = make_bbo(VenueId::BinanceFutures, 102, 0, 2_100_000, 10_500, 95_000 * SCALE);
    assert_eq!(
        dedup.check_and_record(&e_stale),
        DedupOutcome::Stale { leader_conn_id: 1 }
    );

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
fn a_socket_trailing_beyond_the_seen_window_is_reported_stale_against_the_leader() {
    let mut dedup = PacketDeduplicator::default();
    // Conn 0 delivers seq 1..=100, one per 10 us.
    for seq in 1..=100u64 {
        let ev = make_bbo(VenueId::BinanceFutures, seq, 0, seq * 10_000, seq as i64, 95_000 * SCALE);
        assert!(matches!(dedup.check_and_record(&ev), DedupOutcome::Accept { .. }));
    }
    // Conn 1 finally delivers seq 10, long after it left the 64-entry seen window: it trails
    // conn 0, which delivered the high-water update (seq 100).
    let late = make_bbo(VenueId::BinanceFutures, 10, 1, 1_400_000, 10, 95_000 * SCALE);
    assert_eq!(
        dedup.check_and_record(&late),
        DedupOutcome::Stale { leader_conn_id: 0 }
    );
    // The leader re-delivering an old update is a self-reorder, not a race it lost.
    let reorder = make_bbo(VenueId::BinanceFutures, 11, 0, 1_500_000, 11, 95_000 * SCALE);
    assert_eq!(
        dedup.check_and_record(&reorder),
        DedupOutcome::Stale { leader_conn_id: 0 }
    );

    let snap = dedup.stats_for(VenueId::BinanceFutures, 2).unwrap();
    assert_eq!(snap.accepted, 100);
    assert_eq!(snap.duplicates_dropped, 2);
    assert_eq!(
        snap.saved_samples, 0,
        "stale updates have no exact winner arrival, so they never enter the race-savings histogram"
    );
}

#[test]
fn an_unsequenced_state_update_older_than_the_newest_is_stale_but_trades_may_interleave() {
    let mut dedup = PacketDeduplicator::default();
    let venue = VenueId::BybitLinear;

    // Conn 1 delivers the BBO stamped 20_000 first.
    let newest = make_bbo(venue, 0, 1, 2_000_000, 20_000, 95_001 * SCALE);
    assert_eq!(
        dedup.check_and_record(&newest),
        DedupOutcome::Accept { seq_gap: None }
    );
    // Conn 0 then delivers an older BBO the winner's ring never saw: older state, never newer.
    let older = make_bbo(venue, 0, 0, 2_100_000, 19_000, 95_000 * SCALE);
    assert_eq!(
        dedup.check_and_record(&older),
        DedupOutcome::Stale { leader_conn_id: 1 }
    );
    // A different update at the newest timestamp is still news.
    let same_ts = make_bbo(venue, 0, 0, 2_200_000, 20_000, 95_002 * SCALE);
    assert_eq!(
        dedup.check_and_record(&same_ts),
        DedupOutcome::Accept { seq_gap: None }
    );
    // Without an exchange timestamp there is no order to judge by.
    let unstamped = make_bbo(venue, 0, 0, 2_300_000, 0, 95_003 * SCALE);
    assert_eq!(
        dedup.check_and_record(&unstamped),
        DedupOutcome::Accept { seq_gap: None }
    );

    // Trades interleave timestamps legitimately: an older, unseen print is accepted.
    let trade = |ts: i64, trade_id: u64| {
        let mut ev = make_bbo(venue, 0, 0, 2_400_000, ts, 0);
        ev.payload = MarketEvent::Trade {
            price: 95_000 * SCALE,
            qty: SCALE,
            aggressor_side: Side::Bid,
            trade_id,
        };
        ev
    };
    assert_eq!(
        dedup.check_and_record(&trade(20_000, 1)),
        DedupOutcome::Accept { seq_gap: None }
    );
    assert_eq!(
        dedup.check_and_record(&trade(19_000, 2)),
        DedupOutcome::Accept { seq_gap: None }
    );

    let snap = dedup.stats_for(venue, 2).unwrap();
    assert_eq!(snap.duplicates_dropped, 1);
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
    let binance = BinanceFuturesAdapter::default();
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
    let bybit = BybitLinearAdapter::default();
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
    let okx = OkxSwapAdapter::default();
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

#[tokio::test]
async fn racer_rejects_oversized_gzip_bomb_and_continues_processing_valid_frames() {
    use std::io::Write;
    use std::sync::Arc;
    use std::time::Duration;

    use flate2::{Compression, write::GzEncoder};
    use futures_util::{SinkExt, StreamExt};
    use mm_core::MonotonicClock;
    use mm_ingest::{MultiConnRacer, RacerConfig};
    use tokio::net::TcpListener;
    use tokio_tungstenite::tungstenite::Message;

    fn gzip_bytes(data: &[u8]) -> Vec<u8> {
        let mut enc = GzEncoder::new(Vec::new(), Compression::best());
        enc.write_all(data).unwrap();
        enc.finish().unwrap()
    }

    struct MockGzipAdapter {
        url: String,
    }

    impl VenueAdapter for MockGzipAdapter {
        fn venue_id(&self) -> VenueId {
            VenueId::HtxLinear
        }

        fn ws_urls(&self, _symbols: &[String]) -> Vec<String> {
            vec![self.url.clone()]
        }

        fn subscribe_messages(&self, _symbols: &[String]) -> Vec<String> {
            vec![r#"{"sub":"btc"}"#.to_string()]
        }

        fn needs_gzip_decompress(&self) -> bool {
            true
        }

        fn parse_frame(
            &self,
            bytes: &[u8],
            _registry: &SymbolRegistry,
            timings: EventTimings,
            out: &mut Vec<NormalizedEvent>,
        ) -> ParseOutcome {
            if bytes == b"VALID_BBO" {
                out.push(NormalizedEvent {
                    venue: VenueId::HtxLinear,
                    symbol: SymbolId(0),
                    seq: 1,
                    timings,
                    payload: MarketEvent::Bbo {
                        bid_px: 100 * SCALE,
                        bid_qty: SCALE,
                        ask_px: 101 * SCALE,
                        ask_qty: SCALE,
                    },
                });
                ParseOutcome::Events(1)
            } else {
                ParseOutcome::Error("unexpected payload".to_string())
            }
        }
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let bomb_gz = gzip_bytes(&vec![0u8; 2 * 1024 * 1024]); // 2 MiB bomb (~2 KiB on wire)
    let valid_gz = gzip_bytes(b"VALID_BBO");

    let srv = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        // Wait for subscribe message
        let _ = ws.next().await;
        // Send oversized gzip bomb first, then a valid gzipped frame
        ws.send(Message::Binary(bomb_gz.into())).await.unwrap();
        ws.send(Message::Binary(valid_gz.into())).await.unwrap();
        // Keep socket open briefly until racer shuts down
        while let Some(Ok(_)) = ws.next().await {}
    });

    let mut cfg = RacerConfig {
        conns_per_venue: 1,
        ..RacerConfig::default()
    };
    cfg.socket.max_frame_size = 4_096;

    let adapter: Arc<dyn VenueAdapter> = Arc::new(MockGzipAdapter {
        url: format!("ws://{addr}"),
    });
    let racer = MultiConnRacer::new(
        cfg,
        MonotonicClock::new(),
        Arc::new(SymbolRegistry::with_defaults()),
        vec!["BTC-USDT".to_string()],
        vec![adapter],
    )
    .unwrap();

    let (mut rx, handle) = racer.start();
    let mut got_valid_bbo = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(500), rx.recv()).await {
            Ok(Some(ev)) if matches!(ev.payload, MarketEvent::Bbo { .. }) => {
                assert_eq!(ev.venue, VenueId::HtxLinear);
                assert_eq!(ev.seq, 1);
                got_valid_bbo = true;
                break;
            }
            Ok(Some(_)) => continue, // FeedStatus::Connected
            _ => break,
        }
    }
    assert!(
        got_valid_bbo,
        "valid gzipped frame after rejected bomb must still be delivered"
    );

    let stats = handle.shutdown().await;
    srv.abort();
    let htx_stats = stats
        .get(&VenueId::HtxLinear)
        .expect("htx stats present");
    assert_eq!(
        htx_stats.parse_errors, 1,
        "oversized gzip bomb must be rejected and counted as a parse error"
    );
    assert_eq!(htx_stats.accepted, 1);
}
