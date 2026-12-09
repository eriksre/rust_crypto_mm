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
    let binance_adapter = BinanceFuturesAdapter;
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
    let okx_adapter = OkxSwapAdapter;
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
    let gate_adapter = GateFuturesAdapter;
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

criterion_group!(benches, bench_dedup, bench_venue_parsers);
criterion_main!(benches);
