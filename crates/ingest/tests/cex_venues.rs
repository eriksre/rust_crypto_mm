use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use mm_core::{
    EventTimings, MarketEvent, MonotonicClock, SCALE, Side, SymbolRegistry, VenueId,
    parse_fixed_e8,
};
use mm_ingest::{
    DedupOutcome, MultiConnRacer, PacketDeduplicator, ParseOutcome, RacerConfig, VenueAdapter,
    adapter_for_venue, implemented_venues,
    venues::{
        BinanceSpotAdapter, BingxSwapAdapter, BitgetFuturesAdapter, GateFuturesAdapter,
        HtxLinearAdapter, KrakenFuturesAdapter, KucoinFuturesAdapter, MexcFuturesAdapter,
        OkxSwapAdapter,
    },
};

#[test]
fn all_11_cex_venues_are_registered_and_okx_uses_port_443() {
    let expected = [
        VenueId::BinanceFutures,
        VenueId::BinanceSpot,
        VenueId::BybitLinear,
        VenueId::OkxSwap,
        VenueId::GateFutures,
        VenueId::MexcFutures,
        VenueId::BitgetFutures,
        VenueId::KucoinFutures,
        VenueId::HtxLinear,
        VenueId::KrakenFutures,
        VenueId::BingxSwap,
    ];
    let wired = implemented_venues();
    for v in expected {
        assert!(wired.contains(&v), "missing {v} in implemented_venues()");
        let adapter = adapter_for_venue(v).expect("adapter registered");
        assert_eq!(adapter.venue_id(), v);
    }

    let okx_urls = OkxSwapAdapter.ws_urls(&["BTC-USDT".to_string()]);
    assert_eq!(okx_urls, vec!["wss://ws.okx.com/ws/v5/public"]);
}

#[test]
fn binance_spot_parses_captured_frames_and_preserves_missing_bbo_timestamp() {
    let reg = SymbolRegistry::with_defaults();
    let adapter = BinanceSpotAdapter;
    let timings = EventTimings::from_wire(1_000, 2_000, 0);
    let mut out = Vec::new();

    // Captured bookTicker (no exchange timestamp in payload)
    let raw_bbo = br#"{"stream":"btcusdt@bookTicker","data":{"u":104902797093,"s":"BTCUSDT","b":"46614.53000000","B":"0.73767000","a":"46614.54000000","A":"0.69926000"}}"#;
    assert_eq!(
        adapter.parse_frame(raw_bbo, &reg, timings, &mut out),
        ParseOutcome::Events(1)
    );
    assert_eq!(out[0].venue, VenueId::BinanceSpot);
    assert_eq!(out[0].seq, 104_902_797_093);
    assert_eq!(out[0].timings.exchange_ts_ns, 0);
    assert_eq!(out[0].timings.wire_vs_exchange_ns(), None);
    assert_eq!(
        out[0].payload,
        MarketEvent::Bbo {
            bid_px: parse_fixed_e8(b"46614.53").unwrap(),
            bid_qty: parse_fixed_e8(b"0.73767").unwrap(),
            ask_px: parse_fixed_e8(b"46614.54").unwrap(),
            ask_qty: parse_fixed_e8(b"0.69926").unwrap(),
        }
    );

    // Captured trade frame
    out.clear();
    let raw_trade = br#"{"stream":"btcusdt@trade","data":{"e":"trade","E":1796744761500,"s":"BTCUSDT","t":6998454291,"p":"46682.16000000","q":"0.00172000","T":1796744761499,"m":true,"M":true}}"#;
    assert_eq!(
        adapter.parse_frame(raw_trade, &reg, timings, &mut out),
        ParseOutcome::Events(1)
    );
    assert_eq!(out[0].seq, 6_998_454_291);
    assert_eq!(out[0].timings.exchange_ts_ns, 1_796_744_761_499_000_000);
    assert_eq!(
        out[0].payload,
        MarketEvent::Trade {
            price: parse_fixed_e8(b"46682.16").unwrap(),
            qty: parse_fixed_e8(b"0.00172").unwrap(),
            aggressor_side: Side::Ask,
            trade_id: 6_998_454_291,
        }
    );

    // aggTrade frame (m: false -> Buy aggressor)
    out.clear();
    let raw_agg = br#"{"stream":"ethusdt@aggTrade","data":{"e":"aggTrade","E":1796744761505,"s":"ETHUSDT","a":99112233,"p":"2500.50","q":"1.25","f":1,"l":1,"T":1796744761501,"m":false,"M":true}}"#;
    assert_eq!(
        adapter.parse_frame(raw_agg, &reg, timings, &mut out),
        ParseOutcome::Events(1)
    );
    assert_eq!(out[0].seq, 99_112_233);
    assert_eq!(out[0].symbol, reg.get("ETH-USDT").unwrap());
    assert!(matches!(
        out[0].payload,
        MarketEvent::Trade {
            aggressor_side: Side::Bid,
            trade_id: 99_112_233,
            ..
        }
    ));

    // Captured depth5 frame (also omits timestamp)
    out.clear();
    let raw_depth = br#"{"stream":"btcusdt@depth5@100ms","data":{"lastUpdateId":104902934492,"bids":[["46682.16000000","0.66836000"],["46681.67000000","0.00024000"]],"asks":[["46682.17000000","0.36175000"]]}}"#;
    assert_eq!(
        adapter.parse_frame(raw_depth, &reg, timings, &mut out),
        ParseOutcome::Events(1)
    );
    assert_eq!(out[0].seq, 104_902_934_492);
    assert_eq!(out[0].timings.exchange_ts_ns, 0);

    assert!(matches!(
        adapter.parse_frame(br#"{"bad":1}"#, &reg, timings, &mut out),
        ParseOutcome::Error(_)
    ));
}

#[test]
fn gate_futures_parses_captured_frames_and_signed_trade_sizes() {
    let reg = SymbolRegistry::with_defaults();
    let adapter = GateFuturesAdapter;
    let timings = EventTimings::from_wire(1_000, 2_000, 0);
    let mut out = Vec::new();

    // Control frames
    let raw_pong = br#"{"time":1796744680,"channel":"futures.pong","event":"","error":null,"result":null}"#;
    assert_eq!(
        adapter.parse_frame(raw_pong, &reg, timings, &mut out),
        ParseOutcome::Control
    );
    let raw_sub = br#"{"time":1796744680,"channel":"futures.book_ticker","event":"subscribe","error":null,"result":{"status":"success"}}"#;
    assert_eq!(
        adapter.parse_frame(raw_sub, &reg, timings, &mut out),
        ParseOutcome::Control
    );

    // Captured book_ticker
    let raw_bbo = br#"{"time":1796744680,"time_ms":1796744680204,"channel":"futures.book_ticker","event":"update","result":{"t":1796744680197,"u":139110277629,"s":"BTC_USDT","b":"46587.4","B":4140,"a":"46587.5","A":630}}"#;
    assert_eq!(
        adapter.parse_frame(raw_bbo, &reg, timings, &mut out),
        ParseOutcome::Events(1)
    );
    assert_eq!(out[0].seq, 139_110_277_629);
    assert_eq!(out[0].timings.exchange_ts_ns, 1_796_744_680_197_000_000);
    assert_eq!(
        out[0].payload,
        MarketEvent::Bbo {
            bid_px: parse_fixed_e8(b"46587.4").unwrap(),
            bid_qty: 4140 * SCALE,
            ask_px: parse_fixed_e8(b"46587.5").unwrap(),
            ask_qty: 630 * SCALE,
        }
    );

    // Captured trades (positive size = Buy, negative size = Sell with abs qty)
    out.clear();
    let raw_trades = br#"{"time":1796744801,"time_ms":1796744801212,"channel":"futures.trades","event":"update","result":[{"id":929843811,"size":1,"create_time":1796744801,"create_time_ms":1796744801211,"price":"46606.3","contract":"BTC_USDT"},{"id":929843812,"size":-15,"create_time":1796744801,"create_time_ms":1796744801212,"price":"46606.2","contract":"BTC_USDT"}]}"#;
    assert_eq!(
        adapter.parse_frame(raw_trades, &reg, timings, &mut out),
        ParseOutcome::Events(2)
    );
    assert_eq!(
        out[0].payload,
        MarketEvent::Trade {
            price: parse_fixed_e8(b"46606.3").unwrap(),
            qty: SCALE,
            aggressor_side: Side::Bid,
            trade_id: 929_843_811,
        }
    );
    assert_eq!(
        out[1].payload,
        MarketEvent::Trade {
            price: parse_fixed_e8(b"46606.2").unwrap(),
            qty: 15 * SCALE,
            aggressor_side: Side::Ask,
            trade_id: 929_843_812,
        }
    );
}

#[test]
fn mexc_futures_parses_captured_frames_and_dedups_multi_level_depth_without_self_collision() {
    let reg = SymbolRegistry::with_defaults();
    let adapter = MexcFuturesAdapter;
    let timings0 = EventTimings::from_wire(1_000_000, 2_000_000, 0);
    let mut out = Vec::new();

    // Control frames
    assert_eq!(
        adapter.parse_frame(br#"{"channel":"pong","data":1796744680000}"#, &reg, timings0, &mut out),
        ParseOutcome::Control
    );
    assert_eq!(
        adapter.parse_frame(br#"{"channel":"rs.sub.depth","data":"success","ts":1796744680000}"#, &reg, timings0, &mut out),
        ParseOutcome::Control
    );

    // Captured push.depth (5 delta levels sharing one version)
    let raw_depth = br#"{"symbol":"BTC_USDT","data":{"cts":1796744680064,"asks":[[46686.2,5,1],[46689.4,0,0]],"bids":[[46503.2,1966799,2],[46270.6,0,0],[46594.2,49538,3]],"end":44691681071,"begin":44691681067,"version":44691681071},"channel":"push.depth","ts":1796744680073}"#;
    assert_eq!(
        adapter.parse_frame(raw_depth, &reg, timings0, &mut out),
        ParseOutcome::Events(5)
    );
    assert!(out.iter().all(|e| e.seq == 0));
    assert!(out[..4].iter().all(|e| matches!(
        e.payload,
        MarketEvent::BookDelta {
            is_last_in_batch: false,
            ..
        }
    )));
    assert!(matches!(
        out[4].payload,
        MarketEvent::BookDelta {
            is_last_in_batch: true,
            ..
        }
    ));

    // Verify all 5 deltas from conn 0 are accepted and all 5 duplicates from conn 1 are dropped.
    let mut dedup = PacketDeduplicator::default();
    for ev in &out {
        assert_eq!(
            dedup.check_and_record(ev),
            DedupOutcome::Accept { seq_gap: None }
        );
    }
    let mut out1 = Vec::new();
    let timings1 = EventTimings::from_wire(1_300_000, 2_300_000, 1);
    assert_eq!(
        adapter.parse_frame(raw_depth, &reg, timings1, &mut out1),
        ParseOutcome::Events(5)
    );
    for ev in &out1 {
        assert_eq!(
            dedup.check_and_record(ev),
            DedupOutcome::Duplicate {
                winner_conn_id: 0,
                latency_saved_ns: 300_000,
            }
        );
    }

    // Captured push.deal
    out.clear();
    let raw_deal = br#"{"symbol":"BTC_USDT","data":[{"p":46596.4,"v":49,"T":1,"O":3,"M":2,"t":1796744680075,"i":"17332579246","cts":"1796744680075"}],"channel":"push.deal","ts":1796744680075}"#;
    assert_eq!(
        adapter.parse_frame(raw_deal, &reg, timings0, &mut out),
        ParseOutcome::Events(1)
    );
    assert_eq!(out[0].seq, 17_332_579_246);
    assert_eq!(out[0].timings.exchange_ts_ns, 1_796_744_680_075_000_000);
    assert_eq!(
        out[0].payload,
        MarketEvent::Trade {
            price: parse_fixed_e8(b"46596.4").unwrap(),
            qty: 49 * SCALE,
            aggressor_side: Side::Bid,
            trade_id: 17_332_579_246,
        }
    );

    // Captured push.ticker
    out.clear();
    let raw_ticker = br#"{"symbol":"BTC_USDT","data":{"symbol":"BTC_USDT","lastPrice":46689.5,"fairPrice":46687.5,"indexPrice":46704.4,"bid1":46689.0,"ask1":46689.5,"fundingRate":0.0001},"channel":"push.ticker","ts":1796744870256}"#;
    assert_eq!(
        adapter.parse_frame(raw_ticker, &reg, timings0, &mut out),
        ParseOutcome::Events(2)
    );
    assert!(matches!(out[0].payload, MarketEvent::Bbo { .. }));
    assert!(matches!(out[1].payload, MarketEvent::MarkFunding { .. }));
}

#[test]
fn bitget_futures_parses_captured_frames_and_text_ping_pong() {
    let reg = SymbolRegistry::with_defaults();
    let adapter = BitgetFuturesAdapter;
    let timings = EventTimings::from_wire(1_000, 2_000, 0);
    let mut out = Vec::new();

    assert_eq!(adapter.ping_message().as_deref(), Some("ping"));
    assert_eq!(adapter.pong_response(b"ping").as_deref(), Some("pong"));
    assert_eq!(
        adapter.parse_frame(b"pong", &reg, timings, &mut out),
        ParseOutcome::Control
    );

    // Captured books1
    let raw_bbo = br#"{"action":"snapshot","arg":{"instType":"USDT-FUTURES","channel":"books1","instId":"BTCUSDT"},"data":[{"asks":[["46593.1","0.2233"]],"bids":[["46593","1.3484"]],"ts":"1796744680404","seq":1378542648655,"pseq":0}],"ts":1796744680404}"#;
    assert_eq!(
        adapter.parse_frame(raw_bbo, &reg, timings, &mut out),
        ParseOutcome::Events(1)
    );
    assert_eq!(out[0].seq, 1_378_542_648_655);
    assert_eq!(out[0].timings.exchange_ts_ns, 1_796_744_680_404_000_000);
    assert_eq!(
        out[0].payload,
        MarketEvent::Bbo {
            bid_px: parse_fixed_e8(b"46593").unwrap(),
            bid_qty: parse_fixed_e8(b"1.3484").unwrap(),
            ask_px: parse_fixed_e8(b"46593.1").unwrap(),
            ask_qty: parse_fixed_e8(b"0.2233").unwrap(),
        }
    );

    // Captured trade
    out.clear();
    let raw_trade = br#"{"action":"update","arg":{"instType":"USDT-FUTURES","channel":"trade","instId":"BTCUSDT"},"data":[{"ts":"1796744801274","price":"46607.5","size":"0.0002","side":"buy","tradeId":"1514222934966419456"}],"ts":1796744801274}"#;
    assert_eq!(
        adapter.parse_frame(raw_trade, &reg, timings, &mut out),
        ParseOutcome::Events(1)
    );
    assert_eq!(out[0].seq, 1_514_222_934_966_419_456);
    assert_eq!(
        out[0].payload,
        MarketEvent::Trade {
            price: parse_fixed_e8(b"46607.5").unwrap(),
            qty: parse_fixed_e8(b"0.0002").unwrap(),
            aggressor_side: Side::Bid,
            trade_id: 1_514_222_934_966_419_456,
        }
    );
}

#[test]
fn kucoin_futures_maps_xbtusdtm_and_preserves_nanosecond_timestamps() {
    let reg = SymbolRegistry::with_defaults();
    let adapter = KucoinFuturesAdapter::new();
    let timings = EventTimings::from_wire(1_000, 2_000, 0);
    let mut out = Vec::new();

    let subs = adapter.subscribe_messages(&["BTC-USDT".to_string(), "ETH-USDT".to_string()]);
    assert!(subs.iter().any(|s| s.contains("tickerV2:XBTUSDTM")));
    assert!(subs.iter().any(|s| s.contains("execution:ETHUSDTM")));

    assert_eq!(
        adapter.parse_frame(br#"{"id":"mm-1","type":"welcome"}"#, &reg, timings, &mut out),
        ParseOutcome::Control
    );
    assert_eq!(
        adapter.parse_frame(br#"{"id":"t-0","type":"ack"}"#, &reg, timings, &mut out),
        ParseOutcome::Control
    );

    // Captured tickerV2 (19-digit nanosecond ts!)
    let raw_ticker = br#"{"topic":"/contractMarket/tickerV2:XBTUSDTM","type":"message","subject":"tickerV2","sn":1751309938487,"data":{"symbol":"XBTUSDTM","sequence":1751309938487,"bestBidSize":92,"bestBidPrice":"46588.7","bestAskPrice":"46588.8","bestAskSize":159,"ts":1796744680327000000}}"#;
    assert_eq!(
        adapter.parse_frame(raw_ticker, &reg, timings, &mut out),
        ParseOutcome::Events(1)
    );
    assert_eq!(out[0].symbol, reg.get("BTC-USDT").unwrap());
    assert_eq!(out[0].seq, 1_751_309_938_487);
    assert_eq!(out[0].timings.exchange_ts_ns, 1_796_744_680_327_000_000);
    assert_eq!(
        out[0].payload,
        MarketEvent::Bbo {
            bid_px: parse_fixed_e8(b"46588.7").unwrap(),
            bid_qty: 92 * SCALE,
            ask_px: parse_fixed_e8(b"46588.8").unwrap(),
            ask_qty: 159 * SCALE,
        }
    );

    // Captured execution
    out.clear();
    let raw_exec = br#"{"topic":"/contractMarket/execution:XBTUSDTM","type":"message","subject":"match","sn":1960773733300,"data":{"symbol":"XBTUSDTM","sequence":1960773733300,"side":"buy","size":1,"price":"46607.6","takerOrderId":"519806803215695878","makerOrderId":"519806798316896256","tradeId":"1960773733300","ts":1796744801433000000}}"#;
    assert_eq!(
        adapter.parse_frame(raw_exec, &reg, timings, &mut out),
        ParseOutcome::Events(1)
    );
    assert_eq!(out[0].symbol, reg.get("BTC-USDT").unwrap());
    assert_eq!(out[0].seq, 1_960_773_733_300);
    assert_eq!(out[0].timings.exchange_ts_ns, 1_796_744_801_433_000_000);

    // Captured level2Depth5
    out.clear();
    let raw_depth = br#"{"topic":"/contractMarket/level2Depth5:XBTUSDTM","type":"message","subject":"level2","sn":1796744680370,"data":{"sequence":1751309938509,"asks":[["46588.8",159],["46592",1]],"bids":[["46588.7",92],["46583.2",20]],"timestamp":1796744680370,"ts":1796744680370000000}}"#;
    assert_eq!(
        adapter.parse_frame(raw_depth, &reg, timings, &mut out),
        ParseOutcome::Events(1)
    );
    assert_eq!(out[0].seq, 1_751_309_938_509);
    assert_eq!(out[0].timings.exchange_ts_ns, 1_796_744_680_370_000_000);
}

#[test]
fn htx_linear_handles_gzip_ping_pong_and_captured_frames() {
    let reg = SymbolRegistry::with_defaults();
    let adapter = HtxLinearAdapter;
    let timings = EventTimings::from_wire(1_000, 2_000, 0);
    let mut out = Vec::new();

    assert!(adapter.needs_gzip_decompress());
    assert_eq!(
        adapter.pong_response(br#"{"ping":1796744685000}"#).as_deref(),
        Some(r#"{"pong":1796744685000}"#)
    );
    assert_eq!(
        adapter.parse_frame(
            br#"{"id":"bbo-0","status":"ok","subbed":"market.BTC-USDT.bbo","ts":1796744680000}"#,
            &reg,
            timings,
            &mut out
        ),
        ParseOutcome::Control
    );

    // Captured bbo
    let raw_bbo = br#"{"ch":"market.BTC-USDT.bbo","ts":1796744680244,"tick":{"mrid":100137180501023,"id":1796744680,"bid":[46589.7,1288],"ask":[46589.8,2630],"ts":1796744680241,"version":100137180501023,"ch":"market.BTC-USDT.bbo"}}"#;
    assert_eq!(
        adapter.parse_frame(raw_bbo, &reg, timings, &mut out),
        ParseOutcome::Events(1)
    );
    assert_eq!(out[0].seq, 100_137_180_501_023);
    assert_eq!(out[0].timings.exchange_ts_ns, 1_796_744_680_241_000_000);
    assert_eq!(
        out[0].payload,
        MarketEvent::Bbo {
            bid_px: parse_fixed_e8(b"46589.7").unwrap(),
            bid_qty: 1288 * SCALE,
            ask_px: parse_fixed_e8(b"46589.8").unwrap(),
            ask_qty: 2630 * SCALE,
        }
    );

    // Captured trade.detail (prefers base coin `quantity` over contract `amount`)
    out.clear();
    let raw_trade = br#"{"ch":"market.BTC-USDT.trade.detail","ts":1796744680092,"tick":{"id":100137180500609,"ts":1796744680090,"data":[{"amount":52,"quantity":0.052,"trade_turnover":2422.6696,"ts":1796744680090,"id":1001371805006090000,"price":46589.8,"direction":"sell","is_rpi_trade":false}]}}"#;
    assert_eq!(
        adapter.parse_frame(raw_trade, &reg, timings, &mut out),
        ParseOutcome::Events(1)
    );
    assert_eq!(out[0].seq, 1_001_371_805_006_090_000);
    assert_eq!(
        out[0].payload,
        MarketEvent::Trade {
            price: parse_fixed_e8(b"46589.8").unwrap(),
            qty: parse_fixed_e8(b"0.052").unwrap(),
            aggressor_side: Side::Ask,
            trade_id: 1_001_371_805_006_090_000,
        }
    );
}

#[test]
fn kraken_futures_subscribes_bbo_and_trades_only_never_the_full_book_firehose() {
    let subs = KrakenFuturesAdapter.subscribe_messages(&[
        "BTC-USDT".to_string(),
        "ETH-USDT".to_string(),
        "SOL-USDT".to_string(),
    ]);
    let feeds: Vec<String> = subs
        .iter()
        .map(|msg| {
            let v: serde_json::Value = serde_json::from_str(msg).expect("subscribe frame is JSON");
            assert_eq!(v["event"], "subscribe");
            v["feed"].as_str().expect("feed").to_string()
        })
        .collect();
    assert_eq!(feeds, vec!["trade", "ticker", "heartbeat"]);
    for msg in subs.iter().filter(|m| !m.contains("heartbeat")) {
        assert!(msg.contains("PF_XBTUSD") && msg.contains("PF_ETHUSD") && msg.contains("PF_SOLUSD"));
    }
}

#[test]
fn kraken_futures_maps_pf_xbtusd_and_parses_book_trade_and_ticker() {
    let reg = SymbolRegistry::with_defaults();
    let adapter = KrakenFuturesAdapter;
    let timings = EventTimings::from_wire(1_000, 2_000, 0);
    let mut out = Vec::new();

    assert_eq!(
        adapter.parse_frame(br#"{"event":"info","version":1}"#, &reg, timings, &mut out),
        ParseOutcome::Control
    );
    assert_eq!(
        adapter.parse_frame(br#"{"feed":"heartbeat","time":1796744680000}"#, &reg, timings, &mut out),
        ParseOutcome::Control
    );

    // Captured book delta
    let raw_book = br#"{"feed":"book","product_id":"PF_XBTUSD","side":"sell","seq":875562132,"price":46602.0,"qty":0.4912,"timestamp":1796744680785}"#;
    assert_eq!(
        adapter.parse_frame(raw_book, &reg, timings, &mut out),
        ParseOutcome::Events(1)
    );
    assert_eq!(out[0].symbol, reg.get("BTC-USDT").unwrap());
    assert_eq!(out[0].seq, 875_562_132);
    assert_eq!(out[0].timings.exchange_ts_ns, 1_796_744_680_785_000_000);
    assert_eq!(
        out[0].payload,
        MarketEvent::BookDelta {
            side: Side::Ask,
            price: parse_fixed_e8(b"46602.0").unwrap(),
            qty: parse_fixed_e8(b"0.4912").unwrap(),
            is_last_in_batch: true,
        }
    );

    // Captured trade_snapshot
    out.clear();
    let raw_trade_snap = br#"{"feed":"trade_snapshot","product_id":"PF_XBTUSD","trades":[{"product_id":"PF_XBTUSD","feed":"trade","uid":"c53b35f1-806b-4d95-b30f-bed4da059d3e","side":"buy","type":"fill","time":1796744679704,"qty":0.0322,"price":46585.0,"seq":2215713}]}"#;
    assert_eq!(
        adapter.parse_frame(raw_trade_snap, &reg, timings, &mut out),
        ParseOutcome::Events(1)
    );
    assert_eq!(out[0].seq, 2_215_713);
    assert!(matches!(
        out[0].payload,
        MarketEvent::Trade {
            aggressor_side: Side::Bid,
            ..
        }
    ));

    // Sized `ticker` (the subscribed BBO feed)
    out.clear();
    let raw_ticker = br#"{"time":1796744680901,"feed":"ticker","product_id":"PF_XBTUSD","bid":46584.0,"ask":46589.5,"bid_size":1.25,"ask_size":0.0342,"volume":9183.7573,"funding_rate":3.891007752e-9,"markPrice":46586.5}"#;
    assert_eq!(
        adapter.parse_frame(raw_ticker, &reg, timings, &mut out),
        ParseOutcome::Events(1)
    );
    assert_eq!(out[0].symbol, reg.get("BTC-USDT").unwrap());
    assert_eq!(out[0].timings.exchange_ts_ns, 1_796_744_680_901_000_000);
    assert_eq!(
        out[0].payload,
        MarketEvent::Bbo {
            bid_px: parse_fixed_e8(b"46584.0").unwrap(),
            bid_qty: parse_fixed_e8(b"1.25").unwrap(),
            ask_px: parse_fixed_e8(b"46589.5").unwrap(),
            ask_qty: parse_fixed_e8(b"0.0342").unwrap(),
        }
    );
}

#[test]
fn kraken_futures_ticker_with_missing_or_invalid_values_fails_loudly_instead_of_zero_filling() {
    let reg = SymbolRegistry::with_defaults();
    let adapter = KrakenFuturesAdapter;
    let timings = EventTimings::from_wire(1_000, 2_000, 0);

    let rejected: [(&[u8], &str); 5] = [
        (
            br#"{"time":1796744680901,"feed":"ticker","product_id":"PF_XBTUSD","bid":46584.0,"ask":46589.5,"ask_size":0.5}"#,
            "bid_size",
        ),
        (
            br#"{"time":1796744680901,"feed":"ticker","product_id":"PF_XBTUSD","bid":46584.0,"ask":46589.5,"bid_size":"abc","ask_size":0.5}"#,
            "abc",
        ),
        (
            br#"{"time":1796744680901,"feed":"ticker","product_id":"PF_XBTUSD","ask":46589.5,"bid_size":1.0,"ask_size":0.5}"#,
            "bid",
        ),
        (
            br#"{"feed":"ticker","product_id":"PF_XBTUSD","bid":46584.0,"ask":46589.5,"bid_size":1.0,"ask_size":0.5}"#,
            "time",
        ),
        // `ticker_lite` has no sizes at all, so it can never produce an honest sized BBO.
        (
            br#"{"premium":0.0,"product_id":"PF_XBTUSD","feed":"ticker_lite","bid":46584.0,"ask":46589.0,"change":-2.06,"volume":9183.7573}"#,
            "ticker_lite",
        ),
    ];
    for (raw, reason_mentions) in rejected {
        let mut out = Vec::new();
        match adapter.parse_frame(raw, &reg, timings, &mut out) {
            ParseOutcome::Error(reason) => assert!(
                reason.contains(reason_mentions),
                "error for {} should mention {reason_mentions}: {reason}",
                String::from_utf8_lossy(raw)
            ),
            other => panic!(
                "expected ParseOutcome::Error for {}, got {other:?} with {out:?}",
                String::from_utf8_lossy(raw)
            ),
        }
        assert!(out.is_empty(), "no event may be emitted from a rejected ticker");
    }
}

#[test]
fn bingx_swap_handles_gzip_ping_pong_and_seq_zero_depth5_hash_dedup() {
    let reg = SymbolRegistry::with_defaults();
    let adapter = BingxSwapAdapter;
    let timings0 = EventTimings::from_wire(1_000_000, 2_000_000, 0);
    let mut out = Vec::new();

    assert!(adapter.needs_gzip_decompress());
    assert_eq!(adapter.pong_response(b"Ping").as_deref(), Some("Pong"));
    assert_eq!(
        adapter
            .pong_response(br#"{"ping":"abc123","time":"1796744680"}"#)
            .as_deref(),
        Some(r#"{"pong":"abc123","time":"1796744680"}"#)
    );

    // Subscribe ack
    assert_eq!(
        adapter.parse_frame(
            br#"{"id":"d-0","code":0,"msg":"SUCCESS","dataType":"","data":null}"#,
            &reg,
            timings0,
            &mut out
        ),
        ParseOutcome::Control
    );

    // Captured depth5@100ms -> seq == 0, deduplicates across connections via hash
    let raw_depth5 = br#"{"code":0,"dataType":"BTC-USDT@depth5@100ms","ts":1796744680344,"data":{"bids":[["46593.4","18.6461"],["46593.1","0.0505"]],"asks":[["46593.5","6.9321"],["46594.0","0.7028"]]}}"#;
    assert_eq!(
        adapter.parse_frame(raw_depth5, &reg, timings0, &mut out),
        ParseOutcome::Events(1)
    );
    assert_eq!(out[0].seq, 0);
    assert_eq!(out[0].timings.exchange_ts_ns, 1_796_744_680_344_000_000);

    let mut dedup = PacketDeduplicator::default();
    assert_eq!(
        dedup.check_and_record(&out[0]),
        DedupOutcome::Accept { seq_gap: None }
    );
    let mut out1 = Vec::new();
    let timings1 = EventTimings::from_wire(1_450_000, 2_450_000, 1);
    assert_eq!(
        adapter.parse_frame(raw_depth5, &reg, timings1, &mut out1),
        ParseOutcome::Events(1)
    );
    assert_eq!(
        dedup.check_and_record(&out1[0]),
        DedupOutcome::Duplicate {
            winner_conn_id: 0,
            latency_saved_ns: 450_000,
        }
    );

    // Captured trade
    out.clear();
    let raw_trade = br#"{"code":0,"dataType":"BTC-USDT@trade","data":[{"t":"776759968","q":"0.0002","p":"46593.4","T":1796744680343,"m":true,"s":"BTC-USDT"}]}"#;
    assert_eq!(
        adapter.parse_frame(raw_trade, &reg, timings0, &mut out),
        ParseOutcome::Events(1)
    );
    assert_eq!(out[0].seq, 776_759_968);
    assert_eq!(
        out[0].payload,
        MarketEvent::Trade {
            price: parse_fixed_e8(b"46593.4").unwrap(),
            qty: parse_fixed_e8(b"0.0002").unwrap(),
            aggressor_side: Side::Ask,
            trade_id: 776_759_968,
        }
    );

    // Captured bookTicker
    out.clear();
    let raw_bbo = br#"{"code":0,"dataType":"BTC-USDT@bookTicker","data":{"e":"bookTicker","u":308878206,"E":1796744801392,"T":1796744801317,"s":"BTC-USDT","b":"46605.1","B":"11.7762","a":"46605.2","A":"29.7401"}}"#;
    assert_eq!(
        adapter.parse_frame(raw_bbo, &reg, timings0, &mut out),
        ParseOutcome::Events(1)
    );
    assert_eq!(out[0].seq, 308_878_206);
    assert_eq!(out[0].timings.exchange_ts_ns, 1_796_744_801_317_000_000);
}

#[tokio::test]
#[ignore = "hits live public exchange WebSockets for 10 seconds"]
async fn live_cex_venues() {
    let venues = vec![
        VenueId::BinanceFutures,
        VenueId::BinanceSpot,
        VenueId::BybitLinear,
        VenueId::OkxSwap,
        VenueId::GateFutures,
        VenueId::MexcFutures,
        VenueId::BitgetFutures,
        VenueId::KucoinFutures,
        VenueId::HtxLinear,
        VenueId::KrakenFutures,
        VenueId::BingxSwap,
    ];
    let symbols = vec![
        "BTC-USDT".to_string(),
        "ETH-USDT".to_string(),
        "SOL-USDT".to_string(),
    ];
    let registry = Arc::new(SymbolRegistry::from_symbols(&symbols).expect("valid symbols"));
    let adapters: Vec<Arc<dyn VenueAdapter>> = venues
        .iter()
        .map(|&v| adapter_for_venue(v).expect("adapter registered"))
        .collect();

    let cfg = RacerConfig {
        conns_per_venue: 2,
        event_channel_capacity: 65_536,
        ..RacerConfig::default()
    };
    let racer = MultiConnRacer::new(cfg, MonotonicClock::new(), registry, symbols, adapters)
        .expect("racer config valid");
    let (mut rx, handle) = racer.start();

    let mut per_venue_bbo: HashMap<VenueId, u64> = HashMap::new();
    let mut per_venue_book: HashMap<VenueId, u64> = HashMap::new();
    let mut per_venue_trades: HashMap<VenueId, u64> = HashMap::new();

    let deadline = tokio::time::sleep(Duration::from_secs(10));
    tokio::pin!(deadline);

    loop {
        tokio::select! {
            _ = &mut deadline => break,
            maybe_ev = rx.recv() => {
                let Some(ev) = maybe_ev else { break; };
                match ev.payload {
                    MarketEvent::Bbo { .. } => *per_venue_bbo.entry(ev.venue).or_default() += 1,
                    MarketEvent::BookSnapshot { .. } | MarketEvent::BookDelta { .. } => {
                        *per_venue_book.entry(ev.venue).or_default() += 1;
                    }
                    MarketEvent::Trade { .. } => {
                        *per_venue_trades.entry(ev.venue).or_default() += 1;
                    }
                    MarketEvent::MarkFunding { .. } | MarketEvent::FeedStatus { .. } => {}
                }
            }
        }
    }

    let stats = handle.shutdown().await;
    while let Ok(ev) = rx.try_recv() {
        match ev.payload {
            MarketEvent::Bbo { .. } => *per_venue_bbo.entry(ev.venue).or_default() += 1,
            MarketEvent::BookSnapshot { .. } | MarketEvent::BookDelta { .. } => {
                *per_venue_book.entry(ev.venue).or_default() += 1;
            }
            MarketEvent::Trade { .. } => *per_venue_trades.entry(ev.venue).or_default() += 1,
            MarketEvent::MarkFunding { .. } | MarketEvent::FeedStatus { .. } => {}
        }
    }

    println!();
    println!(
        "{:<16} {:>8} {:>8} {:>8} {:>8} {:>7} {:>6} {:>16} {:>26} {:>10}",
        "VENUE",
        "ACCEPTED",
        "BBO/BK",
        "TRADES",
        "DUPS",
        "DEDUP%",
        "P_ERR",
        "CONN_WINS",
        "SAVED p50/p95/p99 (us)",
        "PARSE p50"
    );
    println!("{}", "-".repeat(126));

    let mut failures = Vec::new();
    for venue in &venues {
        let Some(s) = stats.get(venue) else {
            failures.push(format!("{venue}: missing stats"));
            continue;
        };
        let bbo_bk = per_venue_bbo.get(venue).copied().unwrap_or(0)
            + per_venue_book.get(venue).copied().unwrap_or(0);
        let trades = per_venue_trades.get(venue).copied().unwrap_or(0);
        let wins_str = s
            .conn_wins
            .iter()
            .enumerate()
            .map(|(i, w)| format!("c{i}:{w}"))
            .collect::<Vec<_>>()
            .join("/");
        let saved_str = if s.saved_samples > 0 {
            format!(
                "{:.1}/{:.1}/{:.1}",
                s.saved_p50_us, s.saved_p95_us, s.saved_p99_us
            )
        } else {
            "-".to_string()
        };
        println!(
            "{:<16} {:>8} {:>8} {:>8} {:>8} {:>6.1}% {:>6} {:>16} {:>26} {:>8.1}us",
            venue.as_str(),
            s.accepted,
            bbo_bk,
            trades,
            s.duplicates_dropped,
            s.dedup_ratio * 100.0,
            s.parse_errors,
            wins_str,
            saved_str,
            s.parse_p50_us
        );

        if s.accepted == 0 {
            failures.push(format!("{venue}: accepted == 0"));
        }
        if s.parse_errors > 0 {
            failures.push(format!("{venue}: parse_errors == {}", s.parse_errors));
        }
        if s.duplicates_dropped == 0 {
            failures.push(format!("{venue}: duplicates_dropped == 0 (no multi-conn dedup)"));
        }
    }

    assert!(
        failures.is_empty(),
        "live CEX verification failed:\n{}",
        failures.join("\n")
    );
}
