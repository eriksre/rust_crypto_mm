use criterion::{Criterion, black_box, criterion_group, criterion_main};
use mm_core::{
    EventTimings, MarketEvent, NormalizedEvent, SCALE, SymbolRegistry, VenueId, parse_fixed_e8,
};
use mm_ingest::{
    PacketDeduplicator, VenueAdapter,
    venues::{
        BinanceFuturesAdapter, BybitLinearAdapter, GateFuturesAdapter, LighterAdapter,
        OkxSwapAdapter, ParadexAdapter,
    },
};

fn bench_dedup(c: &mut Criterion) {
    let mut group = c.benchmark_group("packet_dedup");
    let reg = SymbolRegistry::with_defaults();
    let sym = reg.get("BTC-USDT").unwrap();

    let base_event = NormalizedEvent {
        venue: VenueId::BinanceFutures,
        symbol: sym,
        seq: 1,
        timings: EventTimings {
            exchange_ts_ns: 1_796_744_680_073_000_000,
            wire_recv_mono_ns: 10_000_000,
            wire_recv_wall_ns: 1_796_744_680_075_000_000,
            parsed_mono_ns: 10_000_500,
            deduped_mono_ns: 0,
            winner_conn_id: 0,
        },
        payload: MarketEvent::Bbo {
            bid_px: 46_592 * SCALE,
            bid_qty: 800_000,
            ask_px: 46_592 * SCALE + 40_000_000,
            ask_qty: 139_300_000,
        },
    };

    group.bench_function("fresh_monotonic_seq", |b| {
        let mut dedup = PacketDeduplicator::default();
        let mut ev = base_event.clone();
        b.iter(|| {
            ev.seq += 1;
            ev.timings.wire_recv_mono_ns += 1_000;
            ev.timings.parsed_mono_ns = ev.timings.wire_recv_mono_ns + 500;
            black_box(dedup.check_and_record(black_box(&ev)))
        });
    });

    group.bench_function("duplicate_seq", |b| {
        let mut dedup = PacketDeduplicator::default();
        let mut winner = base_event.clone();
        winner.seq = 1_000_000;
        dedup.check_and_record(&winner);

        let mut dup = winner.clone();
        dup.timings.winner_conn_id = 1;
        dup.timings.wire_recv_mono_ns += 50_000;
        dup.timings.parsed_mono_ns = dup.timings.wire_recv_mono_ns + 500;

        b.iter(|| black_box(dedup.check_and_record(black_box(&dup))));
    });

    group.bench_function("fresh_hash_seq_zero", |b| {
        let mut dedup = PacketDeduplicator::default();
        let mut ev = base_event.clone();
        ev.venue = VenueId::Hyperliquid;
        ev.seq = 0;
        b.iter(|| {
            ev.timings.exchange_ts_ns += 1_000_000;
            ev.timings.wire_recv_mono_ns += 1_000;
            ev.timings.parsed_mono_ns = ev.timings.wire_recv_mono_ns + 500;
            black_box(dedup.check_and_record(black_box(&ev)))
        });
    });

    group.bench_function("duplicate_hash_seq_zero", |b| {
        let mut dedup = PacketDeduplicator::default();
        let mut winner = base_event.clone();
        winner.venue = VenueId::Hyperliquid;
        winner.seq = 0;
        dedup.check_and_record(&winner);

        let mut dup = winner.clone();
        dup.timings.winner_conn_id = 1;
        dup.timings.wire_recv_mono_ns += 50_000;
        dup.timings.parsed_mono_ns = dup.timings.wire_recv_mono_ns + 500;

        b.iter(|| black_box(dedup.check_and_record(black_box(&dup))));
    });

    group.finish();
}

fn build_paradex_sbe_bbo() -> Vec<u8> {
    let mut f = Vec::with_capacity(80);
    f.extend_from_slice(&48u16.to_le_bytes()); // blockLength
    f.extend_from_slice(&2u16.to_le_bytes()); // templateId = BboEvent
    f.extend_from_slice(&1u16.to_le_bytes()); // schemaId = 1
    f.extend_from_slice(&3u16.to_le_bytes()); // version = 3
    f.extend_from_slice(&1_796_744_761_584_072i64.to_le_bytes()); // ts (µs)
    f.extend_from_slice(&7_771_522_426i64.to_le_bytes()); // seq
    f.extend_from_slice(&parse_fixed_e8(b"46600.0").unwrap().to_le_bytes());
    f.extend_from_slice(&parse_fixed_e8(b"2.15").unwrap().to_le_bytes());
    f.extend_from_slice(&parse_fixed_e8(b"46600.5").unwrap().to_le_bytes());
    f.extend_from_slice(&parse_fixed_e8(b"1.75").unwrap().to_le_bytes());
    let market = b"BTC-USD-PERP";
    f.push(market.len() as u8);
    f.extend_from_slice(market);
    f
}

fn build_paradex_sbe_book_delta() -> Vec<u8> {
    let mut f = Vec::with_capacity(192);
    f.extend_from_slice(&89u16.to_le_bytes()); // blockLength = 89
    f.extend_from_slice(&3u16.to_le_bytes()); // templateId = BookEvent
    f.extend_from_slice(&1u16.to_le_bytes()); // schemaId = 1
    f.extend_from_slice(&3u16.to_le_bytes()); // version = 3
    f.extend_from_slice(&1_796_744_761_584_072i64.to_le_bytes()); // ts (µs)
    f.extend_from_slice(&7_771_522_426i64.to_le_bytes()); // seq
    f.push(1u8); // pkgType = DELTA
    for _ in 0..9 {
        f.extend_from_slice(&i64::MIN.to_le_bytes());
    }
    // 2 bid updates
    f.extend_from_slice(&16u16.to_le_bytes());
    f.extend_from_slice(&2u16.to_le_bytes());
    f.extend_from_slice(&(46_600 * SCALE).to_le_bytes());
    f.extend_from_slice(&(3 * SCALE).to_le_bytes());
    f.extend_from_slice(&(46_599 * SCALE).to_le_bytes());
    f.extend_from_slice(&(5 * SCALE).to_le_bytes());
    // 2 ask updates
    f.extend_from_slice(&16u16.to_le_bytes());
    f.extend_from_slice(&2u16.to_le_bytes());
    f.extend_from_slice(&(46_601 * SCALE).to_le_bytes());
    f.extend_from_slice(&(4 * SCALE).to_le_bytes());
    f.extend_from_slice(&(46_602 * SCALE).to_le_bytes());
    f.extend_from_slice(&(6 * SCALE).to_le_bytes());
    let market = b"BTC-USD-PERP";
    f.push(market.len() as u8);
    f.extend_from_slice(market);
    f
}

fn bench_venue_parsers(c: &mut Criterion) {
    let mut group = c.benchmark_group("venue_parse_frame");
    let reg = SymbolRegistry::with_defaults();
    let timings = EventTimings::from_wire(10_000_000, 1_796_744_680_075_000_000, 0);

    // 1. Binance Futures bookTicker (verbatim captured frame from docs/venue_ws_specs.md)
    let binance_adapter = BinanceFuturesAdapter::default();
    let binance_bbo = br#"{"stream":"btcusdt@bookTicker","data":{"e":"bookTicker","u":12381782280885,"s":"BTCUSDT","ps":"BTCUSDT","b":"46592.00","B":"0.008","a":"46592.40","A":"1.393","T":1796744680073,"E":1796744680074,"st":1}}"#;
    group.bench_function("binance_futures_bookTicker", |b| {
        let mut out = Vec::with_capacity(8);
        b.iter(|| {
            out.clear();
            let res = binance_adapter.parse_frame(black_box(binance_bbo), &reg, timings, &mut out);
            black_box((res, out.len()))
        });
    });

    // 2. Binance Futures aggTrade (verbatim captured frame)
    let binance_trade = br#"{"stream":"btcusdt@aggTrade","data":{"e":"aggTrade","E":1796744870227,"a":3611305061,"s":"BTCUSDT","p":"46688.70","q":"0.001","nq":"0.001","f":8481619961,"l":8481619961,"T":1796744870125,"m":true,"st":1}}"#;
    group.bench_function("binance_futures_aggTrade", |b| {
        let mut out = Vec::with_capacity(8);
        b.iter(|| {
            out.clear();
            let res =
                binance_adapter.parse_frame(black_box(binance_trade), &reg, timings, &mut out);
            black_box((res, out.len()))
        });
    });

    // 3. Bybit Linear orderbook.1 (verbatim captured frame)
    let bybit_adapter = BybitLinearAdapter::default();
    let bybit_ob1 = br#"{"topic":"orderbook.1.BTCUSDT","ts":1796744680246,"type":"snapshot","data":{"s":"BTCUSDT","b":[["46589.5","2.236"]],"a":[["46589.6","0.241"]],"u":61860861,"seq":866168356915},"cts":1796744680244}"#;
    group.bench_function("bybit_linear_orderbook_1", |b| {
        let mut out = Vec::with_capacity(8);
        b.iter(|| {
            out.clear();
            let res = bybit_adapter.parse_frame(black_box(bybit_ob1), &reg, timings, &mut out);
            black_box((res, out.len()))
        });
    });

    // 4. OKX Swap bbo-tbt (verbatim captured frame)
    let okx_adapter = OkxSwapAdapter::default();
    let okx_bbo = br#"{"arg":{"channel":"bbo-tbt","instId":"BTC-USDT-SWAP"},"data":[{"asks":[["46667.1","518.98","0","23"]],"bids":[["46667","340.96","0","12"]],"ts":"1796744761805","seqId":363475406089}]}"#;
    group.bench_function("okx_swap_bbo_tbt", |b| {
        let mut out = Vec::with_capacity(8);
        b.iter(|| {
            out.clear();
            let res = okx_adapter.parse_frame(black_box(okx_bbo), &reg, timings, &mut out);
            black_box((res, out.len()))
        });
    });

    // 5. Gate Futures futures.book_ticker (verbatim captured frame)
    let gate_adapter = GateFuturesAdapter::default();
    let gate_bbo = br#"{"time":1796744680,"time_ms":1796744680204,"channel":"futures.book_ticker","event":"update","result":{"t":1796744680197,"u":139110277629,"s":"BTC_USDT","b":"46587.4","B":4140,"a":"46587.5","A":630}}"#;
    group.bench_function("gate_futures_book_ticker", |b| {
        let mut out = Vec::with_capacity(8);
        b.iter(|| {
            out.clear();
            let res = gate_adapter.parse_frame(black_box(gate_bbo), &reg, timings, &mut out);
            black_box((res, out.len()))
        });
    });

    // 6. Lighter update/order_book (captured format, primed market_id=1 -> BTC-USDT)
    let lighter_adapter = LighterAdapter::new();
    let catalog = br#"{"code":200,"order_books":[{"symbol":"ETH","market_id":0,"market_type":"perp","status":"active"},{"symbol":"BTC","market_id":1,"market_type":"perp","status":"active"},{"symbol":"SOL","market_id":2,"market_type":"perp","status":"active"}]}"#;
    lighter_adapter
        .apply_order_books_catalog(
            catalog,
            &[
                "BTC-USDT".to_string(),
                "ETH-USDT".to_string(),
                "SOL-USDT".to_string(),
            ],
        )
        .expect("lighter catalog");
    let lighter_ob_delta = br#"{"type":"update/order_book","channel":"order_book:1","last_updated_at":1796744680251478,"offset":4717288,"order_book":{"code":0,"asks":[{"price":"46600.6","size":"0.24148"},{"price":"46600.8","size":"0.00074"}],"bids":[{"price":"46600.5","size":"1.50000"},{"price":"46600.2","size":"0.85000"}]}}"#;
    group.bench_function("lighter_update_order_book", |b| {
        let mut out = Vec::with_capacity(16);
        b.iter(|| {
            out.clear();
            let res =
                lighter_adapter.parse_frame(black_box(lighter_ob_delta), &reg, timings, &mut out);
            black_box((res, out.len()))
        });
    });

    // 7. Paradex SBE binary BboEvent & BookEvent
    let paradex_adapter = ParadexAdapter;
    let paradex_bbo = build_paradex_sbe_bbo();
    group.bench_function("paradex_sbe_bbo_event", |b| {
        let mut out = Vec::with_capacity(8);
        b.iter(|| {
            out.clear();
            let res = paradex_adapter.parse_frame(black_box(&paradex_bbo), &reg, timings, &mut out);
            black_box((res, out.len()))
        });
    });

    let paradex_book = build_paradex_sbe_book_delta();
    group.bench_function("paradex_sbe_book_event", |b| {
        let mut out = Vec::with_capacity(16);
        b.iter(|| {
            out.clear();
            let res =
                paradex_adapter.parse_frame(black_box(&paradex_book), &reg, timings, &mut out);
            black_box((res, out.len()))
        });
    });

    group.finish();
}

/// Tokyo-colo DEX hot paths (single-pass `JsonCursor`) and Bybit's per-connection top of book.
/// Adapters come from `adapter_for_venue` so the same cases run on older revisions too.
fn bench_dex_and_racing_parsers(c: &mut Criterion) {
    let mut group = c.benchmark_group("venue_parse_frame");
    let reg = SymbolRegistry::with_defaults();
    let timings = EventTimings::from_wire(10_000_000, 1_796_744_680_075_000_000, 0);
    let cases: [(&str, VenueId, &[u8]); 6] = [
        (
            "hyperliquid_bbo",
            VenueId::Hyperliquid,
            br#"{"channel":"bbo","data":{"coin":"BTC","time":1796744761429,"bbo":[{"px":"46668.0","sz":"18.39156","n":81},{"px":"46669.0","sz":"0.73936","n":4}]}}"#,
        ),
        (
            "hyperliquid_trades",
            VenueId::Hyperliquid,
            br#"{"channel":"trades","data":[{"coin":"BTC","side":"A","px":"49599.0","sz":"0.00565","time":1796826488918,"hash":"0xf5064c534933daf4f680044a96db8502028a0038e436f9c798cef7a60837b4df","tid":1118505303529764,"users":["0xffc03f2cfbc0b2dc47e84003800ad296eb6caf0b","0x75c3f082ac0a586f68a588bc4e3e3f790784bf44"]}]}"#,
        ),
        (
            "aevo_book_ticker",
            VenueId::Aevo,
            br#"{"channel":"book-ticker:BTC-PERP","data":{"timestamp":"1796826646147052249","tickers":[{"instrument_id":"3396","instrument_name":"BTC-PERP","instrument_type":"PERPETUAL","bid":{"price":"49718.7","amount":"0.15"},"ask":{"price":"50401","amount":"0.005"}}]}}"#,
        ),
        (
            "aevo_trade",
            VenueId::Aevo,
            br#"{"channel":"trades:BTC-PERP","data":{"trade_id":"FTzxCUj8QHsz8fBTuPn9UzrAshepSzkUoYgzt2dqJu9h","instrument_id":"3396","instrument_name":"BTC-PERP","instrument_type":"PERPETUAL","side":"buy","price":"49563.7","amount":"0.027","created_timestamp":"1796826475151685489"}}"#,
        ),
        (
            "extended_depth1_snapshot",
            VenueId::Extended,
            br#"{"type":"SNAPSHOT","data":{"t":"SNAPSHOT","m":"BTC-USD","b":[{"q":"1.34868","p":"49578"}],"a":[{"q":"0.05321","p":"49579"}],"d":"1"},"ts":1796826496641,"seq":35}"#,
        ),
        (
            "extended_live_trades",
            VenueId::Extended,
            br#"{"data":[{"i":2130671054501187585,"m":"BTC-USD","S":"SELL","tT":"TRADE","T":1796826540004,"p":"49533","q":"0.00010"},{"i":2130671054501187586,"m":"BTC-USD","S":"SELL","tT":"TRADE","T":1796826540004,"p":"49532","q":"0.00010"},{"i":2130671054501187587,"m":"BTC-USD","S":"SELL","tT":"TRADE","T":1796826540004,"p":"49528","q":"0.00014"}],"ts":1796826540011,"seq":2}"#,
        ),
    ];
    for (name, venue, frame) in cases {
        let adapter = mm_ingest::adapter_for_venue(venue).expect("adapter");
        let mut out = Vec::with_capacity(8);
        assert!(
            matches!(
                adapter.parse_frame(frame, &reg, timings, &mut out),
                mm_ingest::ParseOutcome::Events(_)
            ),
            "{name} must parse"
        );
        group.bench_function(name, |b| {
            b.iter(|| {
                out.clear();
                let res = adapter.parse_frame(black_box(frame), &reg, timings, &mut out);
                black_box((res, out.len()))
            });
        });
    }
    group.finish();

    // Two racing sockets (conn 0 and 1) parsing Bybit `orderbook.1` on two threads at once:
    // per-connection state must not serialize them.
    let mut racing = c.benchmark_group("racing_parse");
    let bybit = std::sync::Arc::new(BybitLinearAdapter::default());
    let frame: &'static [u8] = br#"{"topic":"orderbook.1.BTCUSDT","ts":1796744680246,"type":"snapshot","data":{"s":"BTCUSDT","b":[["46589.5","2.236"]],"a":[["46589.6","0.241"]],"u":61860861,"seq":866168356915},"cts":1796744680244}"#;
    let reg = std::sync::Arc::new(reg);
    racing.bench_function("bybit_orderbook_1_two_threads_x1000", |b| {
        b.iter_custom(|iters| {
            let start = std::time::Instant::now();
            let handles: Vec<_> = (0..2u8)
                .map(|conn_id| {
                    let bybit = bybit.clone();
                    let reg = reg.clone();
                    std::thread::spawn(move || {
                        let t = EventTimings::from_wire(10_000_000, 1_796_744_680_075_000_000, conn_id);
                        let mut out = Vec::with_capacity(8);
                        for _ in 0..iters * 1_000 {
                            out.clear();
                            black_box(bybit.parse_frame(black_box(frame), &reg, t, &mut out));
                        }
                    })
                })
                .collect();
            for h in handles {
                h.join().expect("bench thread");
            }
            start.elapsed()
        });
    });
    racing.finish();
}

criterion_group!(benches, bench_dedup, bench_venue_parsers, bench_dex_and_racing_parsers);
criterion_main!(benches);
