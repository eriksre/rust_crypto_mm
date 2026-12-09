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
        BackpackAdapter, CoinbaseSpotAdapter, DeribitAdapter, DydxV4Adapter, HyperliquidAdapter,
        LighterAdapter, ParadexAdapter,
    },
};

#[test]
fn every_venue_is_implemented_and_registered() {
    let wired = implemented_venues();
    assert_eq!(wired.len(), VenueId::COUNT);
    for &venue in VenueId::all() {
        assert!(wired.contains(&venue), "missing {venue} in implemented_venues()");
        let adapter = adapter_for_venue(venue).expect("adapter registered");
        assert_eq!(adapter.venue_id(), venue);
    }
}

#[test]
fn hyperliquid_parses_bbo_trades_l2book_and_dedups_seq_zero_bbo() {
    let reg = SymbolRegistry::with_defaults();
    let adapter = HyperliquidAdapter;
    let timings0 = EventTimings::from_wire(1_000_000, 2_000_000, 0);
    let mut out = Vec::new();

    let subs = adapter.subscribe_messages(&["BTC-USDT".to_string(), "ETH-USDT".to_string()]);
    assert!(subs.iter().any(|s| s.contains(r#""type":"bbo","coin":"BTC""#)));
    assert!(subs.iter().any(|s| s.contains(r#""type":"trades","coin":"ETH""#)));
    assert_eq!(adapter.ping_message().as_deref(), Some(r#"{"method":"ping"}"#));

    assert_eq!(
        adapter.parse_frame(br#"{"channel":"pong"}"#, &reg, timings0, &mut out),
        ParseOutcome::Control
    );
    assert_eq!(
        adapter.parse_frame(
            br#"{"channel":"subscriptionResponse","data":{"method":"subscribe"}}"#,
            &reg,
            timings0,
            &mut out
        ),
        ParseOutcome::Control
    );

    // Captured BBO: no sequence number -> seq == 0 -> hash dedup across connections
    let raw_bbo = br#"{"channel":"bbo","data":{"coin":"BTC","time":1796744761429,"bbo":[{"px":"46668.0","sz":"18.39156","n":81},{"px":"46669.0","sz":"0.73936","n":4}]}}"#;
    assert_eq!(
        adapter.parse_frame(raw_bbo, &reg, timings0, &mut out),
        ParseOutcome::Events(1)
    );
    assert_eq!(out[0].venue, VenueId::Hyperliquid);
    assert_eq!(out[0].symbol, reg.get("BTC-USDT").unwrap());
    assert_eq!(out[0].seq, 0);
    assert_eq!(out[0].timings.exchange_ts_ns, 1_796_744_761_429_000_000);
    assert_eq!(
        out[0].payload,
        MarketEvent::Bbo {
            bid_px: parse_fixed_e8(b"46668.0").unwrap(),
            bid_qty: parse_fixed_e8(b"18.39156").unwrap(),
            ask_px: parse_fixed_e8(b"46669.0").unwrap(),
            ask_qty: parse_fixed_e8(b"0.73936").unwrap(),
        }
    );

    let mut dedup = PacketDeduplicator::default();
    assert_eq!(
        dedup.check_and_record(&out[0]),
        DedupOutcome::Accept { seq_gap: None }
    );
    let mut out1 = Vec::new();
    let timings1 = EventTimings::from_wire(1_400_000, 2_400_000, 1);
    assert_eq!(
        adapter.parse_frame(raw_bbo, &reg, timings1, &mut out1),
        ParseOutcome::Events(1)
    );
    assert_eq!(
        dedup.check_and_record(&out1[0]),
        DedupOutcome::Duplicate {
            winner_conn_id: 0,
            latency_saved_ns: 400_000,
        }
    );

    // One-sided null BBO handled without error
    out.clear();
    let raw_one_sided =
        br#"{"channel":"bbo","data":{"coin":"ETH","time":1796744761430,"bbo":[{"px":"2500.0","sz":"1.5","n":2},null]}}"#;
    assert_eq!(
        adapter.parse_frame(raw_one_sided, &reg, timings0, &mut out),
        ParseOutcome::Events(1)
    );
    assert_eq!(
        out[0].payload,
        MarketEvent::Bbo {
            bid_px: parse_fixed_e8(b"2500.0").unwrap(),
            bid_qty: parse_fixed_e8(b"1.5").unwrap(),
            ask_px: 0,
            ask_qty: 0,
        }
    );

    // Captured trades: Hyperliquid `tid` is a 50-bit non-monotonic hash -> seq == 0 so a lower
    // subsequent `tid` is NEVER dropped by monotonic high-water check, while conn 1 dups are dropped.
    out.clear();
    let raw_trade_hi = br#"{"channel":"trades","data":[{"coin":"BTC","side":"A","px":"46588.0","sz":"0.01","time":1796744670502,"hash":"0x1bd6941f","tid":927499684057770,"users":["0xf048","0xc887"]}]}"#;
    let raw_trade_lo = br#"{"channel":"trades","data":[{"coin":"BTC","side":"B","px":"46589.0","sz":"0.02","time":1796744670505,"hash":"0x2bd6941f","tid":127499684057770,"users":["0xf048","0xc887"]}]}"#;
    assert_eq!(
        adapter.parse_frame(raw_trade_hi, &reg, timings0, &mut out),
        ParseOutcome::Events(1)
    );
    assert_eq!(
        adapter.parse_frame(raw_trade_lo, &reg, timings0, &mut out),
        ParseOutcome::Events(1)
    );
    assert_eq!(out[0].seq, 0);
    assert_eq!(out[0].timings.exchange_ts_ns, 1_796_744_670_502_000_000);
    assert_eq!(
        out[0].payload,
        MarketEvent::Trade {
            price: parse_fixed_e8(b"46588.0").unwrap(),
            qty: parse_fixed_e8(b"0.01").unwrap(),
            aggressor_side: Side::Ask,
            trade_id: 927_499_684_057_770,
        }
    );
    assert_eq!(
        dedup.check_and_record(&out[0]),
        DedupOutcome::Accept { seq_gap: None }
    );
    assert_eq!(
        dedup.check_and_record(&out[1]),
        DedupOutcome::Accept { seq_gap: None }
    );
    let mut tr_c1 = Vec::new();
    assert_eq!(
        adapter.parse_frame(raw_trade_lo, &reg, timings1, &mut tr_c1),
        ParseOutcome::Events(1)
    );
    assert_eq!(
        dedup.check_and_record(&tr_c1[0]),
        DedupOutcome::Duplicate {
            winner_conn_id: 0,
            latency_saved_ns: 400_000,
        }
    );
}

#[test]
fn lighter_maps_dynamic_market_ids_and_normalizes_microsecond_timestamps() {
    let reg = SymbolRegistry::with_defaults();
    let adapter = LighterAdapter::new();
    let timings0 = EventTimings::from_wire(1_000_000, 2_000_000, 0);

    // Feed real `/api/v1/orderBooks` JSON shape into the dynamic catalog resolver
    let catalog_json = br#"{"code":200,"order_books":[
        {"symbol":"ETH","market_id":0,"market_type":"perp","status":"active"},
        {"symbol":"BTC","market_id":1,"market_type":"perp","status":"active"},
        {"symbol":"SOL","market_id":2,"market_type":"perp","status":"active"},
        {"symbol":"BTC","market_id":99,"market_type":"spot","status":"active"}
    ]}"#;
    let syms = vec![
        "BTC-USDT".to_string(),
        "ETH-USDT".to_string(),
        "SOL-USDT".to_string(),
    ];
    let resolved = adapter
        .apply_order_books_catalog(catalog_json, &syms)
        .expect("catalog resolution");
    assert_eq!(
        resolved,
        vec![
            (1, "BTC-USDT".to_string()),
            (0, "ETH-USDT".to_string()),
            (2, "SOL-USDT".to_string()),
        ]
    );

    let subs = adapter.subscribe_messages(&syms);
    assert!(subs.iter().any(|s| s.contains("order_book/1")));
    assert!(subs.iter().any(|s| s.contains("trade/2")));

    assert_eq!(
        adapter.pong_response(br#"{"type":"ping"}"#).as_deref(),
        Some(r#"{"type":"pong"}"#)
    );

    // Captured order_book snapshot with 16-digit microsecond `last_updated_at`
    let mut out = Vec::new();
    let raw_snap = br#"{"type":"subscribed/order_book","channel":"order_book:1","last_updated_at":1796744680251478,"offset":4717288,"order_book":{"code":0,"asks":[{"price":"46600.6","size":"0.24148"}],"bids":[{"price":"46600.5","size":"1.50000"}]}}"#;
    assert_eq!(
        adapter.parse_frame(raw_snap, &reg, timings0, &mut out),
        ParseOutcome::Events(1)
    );
    assert_eq!(out[0].symbol, reg.get("BTC-USDT").unwrap());
    let snap_seq = out[0].seq;
    assert!(snap_seq > 0);
    assert_eq!(out[0].timings.exchange_ts_ns, 1_796_744_680_251_478_000);
    assert!(matches!(out[0].payload, MarketEvent::BookSnapshot { .. }));

    // Multi-level delta gets strictly increasing per-level sequences above snap_seq so both
    // levels survive PacketDeduplicator while conn 1's duplicate batch is dropped completely.
    let mut dedup = PacketDeduplicator::default();
    assert_eq!(
        dedup.check_and_record(&out[0]),
        DedupOutcome::Accept { seq_gap: None }
    );
    out.clear();
    let raw_delta = br#"{"type":"update/order_book","channel":"order_book:1","last_updated_at":1796744680300000,"offset":4717289,"order_book":{"asks":[{"price":"46600.7","size":"0.1"}],"bids":[{"price":"46600.4","size":"0.2"}]}}"#;
    assert_eq!(
        adapter.parse_frame(raw_delta, &reg, timings0, &mut out),
        ParseOutcome::Events(2)
    );
    assert!(out[0].seq > snap_seq);
    assert!(out[1].seq > out[0].seq);
    for ev in &out {
        assert!(matches!(
            dedup.check_and_record(ev),
            DedupOutcome::Accept { .. }
        ));
    }
    let mut out1 = Vec::new();
    let timings1 = EventTimings::from_wire(1_350_000, 2_350_000, 1);
    assert_eq!(
        adapter.parse_frame(raw_delta, &reg, timings1, &mut out1),
        ParseOutcome::Events(2)
    );
    for ev in &out1 {
        assert_eq!(
            dedup.check_and_record(ev),
            DedupOutcome::Duplicate {
                winner_conn_id: 0,
                latency_saved_ns: 350_000,
            }
        );
    }

    // Captured trade frame (both regular `trades` and `liquidation_trades`)
    out.clear();
    let raw_trade = br#"{"type":"update/trade","channel":"trade:1","trades":[{"trade_id":43040021294,"market_id":1,"market_symbol":"BTC","size":"0.05","price":"46600.6","is_maker_ask":true,"timestamp":1796744680301}],"liquidation_trades":[{"trade_id":43040021293,"market_id":1,"market_symbol":"BTC","size":"0.07195","price":"46507.4","is_maker_ask":false,"timestamp":1796744680299}]}"#;
    assert_eq!(
        adapter.parse_frame(raw_trade, &reg, timings0, &mut out),
        ParseOutcome::Events(2)
    );
    assert_eq!(out[0].seq, 43_040_021_294);
    assert_eq!(out[0].timings.exchange_ts_ns, 1_796_744_680_301_000_000);
    assert!(matches!(
        out[0].payload,
        MarketEvent::Trade {
            aggressor_side: Side::Bid,
            ..
        }
    ));
    assert_eq!(out[1].seq, 43_040_021_293);
    assert!(matches!(
        out[1].payload,
        MarketEvent::Trade {
            aggressor_side: Side::Ask,
            ..
        }
    ));
}

#[test]
fn dydx_v4_never_uses_per_conn_message_id_as_seq_and_parses_iso8601() {
    let reg = SymbolRegistry::with_defaults();
    let adapter = DydxV4Adapter;
    let timings0 = EventTimings::from_wire(1_000_000, 2_000_000, 0);
    let timings1 = EventTimings::from_wire(1_250_000, 2_250_000, 1);

    // Orderbook snapshot from conn 0 (message_id=1) vs conn 1 (message_id=9) MUST dedup cleanly!
    let snap_c0 = br#"{"type":"subscribed","connection_id":"conn-a","message_id":1,"channel":"v4_orderbook","id":"BTC-USD","contents":{"bids":[{"price":"46550","size":"4.2028"}],"asks":[{"price":"46552","size":"1.5"}]}}"#;
    let snap_c1 = br#"{"type":"subscribed","connection_id":"conn-b","message_id":9,"channel":"v4_orderbook","id":"BTC-USD","contents":{"bids":[{"price":"46550","size":"4.2028"}],"asks":[{"price":"46552","size":"1.5"}]}}"#;

    let mut out0 = Vec::new();
    let mut out1 = Vec::new();
    assert_eq!(
        adapter.parse_frame(snap_c0, &reg, timings0, &mut out0),
        ParseOutcome::Events(1)
    );
    assert_eq!(
        adapter.parse_frame(snap_c1, &reg, timings1, &mut out1),
        ParseOutcome::Events(1)
    );
    assert_eq!(out0[0].seq, 0);
    assert_eq!(out1[0].seq, 0);
    assert_eq!(out0[0].timings.exchange_ts_ns, 0);
    assert_eq!(out0[0].symbol, reg.get("BTC-USDT").unwrap());

    let mut dedup = PacketDeduplicator::default();
    assert_eq!(
        dedup.check_and_record(&out0[0]),
        DedupOutcome::Accept { seq_gap: None }
    );
    assert_eq!(
        dedup.check_and_record(&out1[0]),
        DedupOutcome::Duplicate {
            winner_conn_id: 0,
            latency_saved_ns: 250_000,
        }
    );

    // Orderbook delta (2-element string arrays, NO timestamp, different per-conn message_id)
    out0.clear();
    out1.clear();
    let delta_c0 = br#"{"type":"channel_data","connection_id":"conn-a","message_id":4,"id":"BTC-USD","channel":"v4_orderbook","version":"1.0.0","contents":{"bids":[["46492","0"]]}}"#;
    let delta_c1 = br#"{"type":"channel_data","connection_id":"conn-b","message_id":42,"id":"BTC-USD","channel":"v4_orderbook","version":"1.0.0","contents":{"bids":[["46492","0"]]}}"#;
    assert_eq!(
        adapter.parse_frame(delta_c0, &reg, timings0, &mut out0),
        ParseOutcome::Events(1)
    );
    assert_eq!(
        adapter.parse_frame(delta_c1, &reg, timings1, &mut out1),
        ParseOutcome::Events(1)
    );
    assert_eq!(out0[0].seq, 0);
    assert_eq!(out0[0].timings.exchange_ts_ns, 0);
    assert_eq!(
        dedup.check_and_record(&out0[0]),
        DedupOutcome::Accept { seq_gap: None }
    );
    assert_eq!(
        dedup.check_and_record(&out1[0]),
        DedupOutcome::Duplicate {
            winner_conn_id: 0,
            latency_saved_ns: 250_000,
        }
    );

    // Trade frame with ISO-8601 ms timestamp & hex id
    out0.clear();
    let raw_trade = br#"{"type":"channel_data","connection_id":"conn-a","message_id":5,"channel":"v4_trades","id":"BTC-USD","contents":{"trades":[{"id":"06fb09fd0000000200000002","side":"SELL","size":"0.0001","price":"46550","type":"LIMIT","createdAt":"2026-12-08T15:42:47.649Z","createdAtHeight":"117115389"}]}}"#;
    assert_eq!(
        adapter.parse_frame(raw_trade, &reg, timings0, &mut out0),
        ParseOutcome::Events(1)
    );
    assert_eq!(out0[0].seq, 0);
    assert_eq!(out0[0].timings.exchange_ts_ns, 1_796_744_567_649_000_000);
    assert!(matches!(
        out0[0].payload,
        MarketEvent::Trade {
            price,
            qty,
            aggressor_side: Side::Ask,
            ..
        } if price == 46_550 * SCALE && qty == parse_fixed_e8(b"0.0001").unwrap()
    ));
}

#[test]
fn paradex_decodes_json_rpc_control_and_zero_copy_sbe_binary_frames() {
    let reg = SymbolRegistry::with_defaults();
    let adapter = ParadexAdapter;
    let timings = EventTimings::from_wire(1_000, 2_000, 0);
    let mut out = Vec::new();

    assert_eq!(
        adapter.ws_urls(&["BTC-USDT".to_string()]),
        vec!["wss://ws.api.prod.paradex.trade/v1?sbeSchemaId=1&sbeSchemaVersion=3"]
    );

    // JSON-RPC subscribe ack -> Control
    let ack = br#"{"jsonrpc":"2.0","id":1,"result":{"channel":"bbo.BTC-USD-PERP"},"usIn":1796744761543123,"usDiff":90,"usOut":1796744761543213}"#;
    assert_eq!(
        adapter.parse_frame(ack, &reg, timings, &mut out),
        ParseOutcome::Control
    );

    // Build SBE BboEvent (templateId=2, blockLength=48, schemaId=1, version=3)
    let mut bbo_frame = Vec::new();
    bbo_frame.extend_from_slice(&48u16.to_le_bytes()); // blockLength
    bbo_frame.extend_from_slice(&2u16.to_le_bytes()); // templateId = BboEvent
    bbo_frame.extend_from_slice(&1u16.to_le_bytes()); // schemaId = 1
    bbo_frame.extend_from_slice(&3u16.to_le_bytes()); // version = 3
    bbo_frame.extend_from_slice(&1_796_744_761_584_072i64.to_le_bytes()); // ts (µs)
    bbo_frame.extend_from_slice(&7_771_522_426i64.to_le_bytes()); // seq
    bbo_frame.extend_from_slice(&(46_600 * SCALE).to_le_bytes()); // bidPrice
    bbo_frame.extend_from_slice(&(2 * SCALE).to_le_bytes()); // bidSize
    bbo_frame.extend_from_slice(&(46_601 * SCALE).to_le_bytes()); // askPrice
    bbo_frame.extend_from_slice(&i64::MIN.to_le_bytes()); // askSize NULL -> 0
    let market = b"BTC-USD-PERP";
    bbo_frame.push(market.len() as u8);
    bbo_frame.extend_from_slice(market);

    assert_eq!(
        adapter.parse_frame(&bbo_frame, &reg, timings, &mut out),
        ParseOutcome::Events(1)
    );
    assert_eq!(out[0].venue, VenueId::Paradex);
    assert_eq!(out[0].symbol, reg.get("BTC-USDT").unwrap());
    assert_eq!(out[0].seq, 7_771_522_426);
    assert_eq!(out[0].timings.exchange_ts_ns, 1_796_744_761_584_072_000);
    assert_eq!(
        out[0].payload,
        MarketEvent::Bbo {
            bid_px: 46_600 * SCALE,
            bid_qty: 2 * SCALE,
            ask_px: 46_601 * SCALE,
            ask_qty: 0,
        }
    );

    // Build SBE TradeEvent (templateId=1, blockLength=50, schemaId=1, version=3) with tradeIdStr
    out.clear();
    let mut tr_frame = Vec::new();
    tr_frame.extend_from_slice(&50u16.to_le_bytes()); // blockLength
    tr_frame.extend_from_slice(&1u16.to_le_bytes()); // templateId = TradeEvent
    tr_frame.extend_from_slice(&1u16.to_le_bytes()); // schemaId = 1
    tr_frame.extend_from_slice(&3u16.to_le_bytes()); // version = 3
    tr_frame.extend_from_slice(&1_796_744_761_600_000i64.to_le_bytes()); // ts (µs)
    tr_frame.extend_from_slice(&7_771_522_427i64.to_le_bytes()); // seq
    tr_frame.extend_from_slice(&(-12345i64).to_le_bytes()); // deprecated wrapped tradeId
    tr_frame.push(2u8); // side = SELL
    tr_frame.extend_from_slice(&parse_fixed_e8(b"46600.5").unwrap().to_le_bytes()); // price
    tr_frame.extend_from_slice(&parse_fixed_e8(b"0.25").unwrap().to_le_bytes()); // size
    tr_frame.extend_from_slice(&1_796_744_761_599_123i64.to_le_bytes()); // createdAt (µs)
    tr_frame.push(1u8); // tradeType = FILL
    tr_frame.push(market.len() as u8);
    tr_frame.extend_from_slice(market);
    let trade_id_str = b"1796744761599123000000000001";
    tr_frame.push(trade_id_str.len() as u8);
    tr_frame.extend_from_slice(trade_id_str);

    assert_eq!(
        adapter.parse_frame(&tr_frame, &reg, timings, &mut out),
        ParseOutcome::Events(1)
    );
    assert_eq!(out[0].timings.exchange_ts_ns, 1_796_744_761_599_123_000);
    assert!(matches!(
        out[0].payload,
        MarketEvent::Trade {
            price,
            qty,
            aggressor_side: Side::Ask,
            trade_id,
        } if price == parse_fixed_e8(b"46600.5").unwrap()
            && qty == parse_fixed_e8(b"0.25").unwrap()
            && trade_id != (-12345i64 as u64)
    ));

    // Build SBE BookEvent SNAPSHOT (templateId=3, blockLength=89) matching live captured header layout
    out.clear();
    let mut bk_frame = Vec::new();
    bk_frame.extend_from_slice(&89u16.to_le_bytes()); // blockLength = 89
    bk_frame.extend_from_slice(&3u16.to_le_bytes()); // templateId = BookEvent
    bk_frame.extend_from_slice(&1u16.to_le_bytes()); // schemaId = 1
    bk_frame.extend_from_slice(&3u16.to_le_bytes()); // version = 3
    bk_frame.extend_from_slice(&1_796_744_761_584_072i64.to_le_bytes()); // ts (µs)
    bk_frame.extend_from_slice(&7_771_522_426i64.to_le_bytes()); // seq
    bk_frame.push(0u8); // pkgType = SNAPSHOT
    for _ in 0..9 {
        bk_frame.extend_from_slice(&i64::MIN.to_le_bytes()); // 9 nullable interactive/API fields (72 bytes)
    }
    // bids group: blockLength=16, numInGroup=1
    bk_frame.extend_from_slice(&16u16.to_le_bytes());
    bk_frame.extend_from_slice(&1u16.to_le_bytes());
    bk_frame.extend_from_slice(&(46_600 * SCALE).to_le_bytes());
    bk_frame.extend_from_slice(&(3 * SCALE).to_le_bytes());
    // asks group: blockLength=16, numInGroup=1
    bk_frame.extend_from_slice(&16u16.to_le_bytes());
    bk_frame.extend_from_slice(&1u16.to_le_bytes());
    bk_frame.extend_from_slice(&(46_601 * SCALE).to_le_bytes());
    bk_frame.extend_from_slice(&(4 * SCALE).to_le_bytes());
    bk_frame.push(market.len() as u8);
    bk_frame.extend_from_slice(market);

    assert_eq!(
        adapter.parse_frame(&bk_frame, &reg, timings, &mut out),
        ParseOutcome::Events(1)
    );
    assert_eq!(out[0].seq, 7_771_522_426);
    assert!(matches!(out[0].payload, MarketEvent::BookSnapshot { .. }));

    // HeartbeatEvent (templateId=40) -> Control
    let mut hb = Vec::new();
    hb.extend_from_slice(&16u16.to_le_bytes());
    hb.extend_from_slice(&40u16.to_le_bytes());
    hb.extend_from_slice(&1u16.to_le_bytes());
    hb.extend_from_slice(&3u16.to_le_bytes());
    hb.extend_from_slice(&1_796_744_761_700_000i64.to_le_bytes());
    hb.extend_from_slice(&1i64.to_le_bytes());
    assert_eq!(
        adapter.parse_frame(&hb, &reg, timings, &mut out),
        ParseOutcome::Control
    );

    // Truncated SBE frame rejected loudly
    assert!(matches!(
        adapter.parse_frame(&bbo_frame[..12], &reg, timings, &mut out),
        ParseOutcome::Error(_)
    ));
}

#[test]
fn backpack_parses_microsecond_timestamps_and_usdc_perp_streams() {
    let reg = SymbolRegistry::with_defaults();
    let adapter = BackpackAdapter;
    let timings = EventTimings::from_wire(1_000, 2_000, 0);
    let mut out = Vec::new();

    let subs = adapter.subscribe_messages(&["BTC-USDT".to_string(), "ETH-USDT".to_string()]);
    assert!(subs[0].contains("bookTicker.BTC_USDC_PERP"));
    assert!(subs[0].contains("trade.ETH_USDC_PERP"));

    // Captured bookTicker (16-digit microsecond T/E)
    let raw_bbo = br#"{"data":{"A":"0.00002","B":"2.23842","E":1796744761692431,"T":1796744761692023,"a":"46623.5","b":"46623.4","e":"bookTicker","s":"BTC_USDC_PERP","u":8760604131},"stream":"bookTicker.BTC_USDC_PERP"}"#;
    assert_eq!(
        adapter.parse_frame(raw_bbo, &reg, timings, &mut out),
        ParseOutcome::Events(1)
    );
    assert_eq!(out[0].symbol, reg.get("BTC-USDT").unwrap());
    assert_eq!(out[0].seq, 8_760_604_131);
    assert_eq!(out[0].timings.exchange_ts_ns, 1_796_744_761_692_023_000);
    assert_eq!(
        out[0].payload,
        MarketEvent::Bbo {
            bid_px: parse_fixed_e8(b"46623.4").unwrap(),
            bid_qty: parse_fixed_e8(b"2.23842").unwrap(),
            ask_px: parse_fixed_e8(b"46623.5").unwrap(),
            ask_qty: parse_fixed_e8(b"0.00002").unwrap(),
        }
    );

    // Captured trade (m: true -> sell aggressor)
    out.clear();
    let raw_trade = br#"{"data":{"E":1796744831850797,"T":1796744831843000,"a":"86275091348","b":"86275091197","e":"trade","m":true,"p":"1413.51","q":"0.0991","s":"ETH_USDC_PERP","t":60420864},"stream":"trade.ETH_USDC_PERP"}"#;
    assert_eq!(
        adapter.parse_frame(raw_trade, &reg, timings, &mut out),
        ParseOutcome::Events(1)
    );
    assert_eq!(out[0].symbol, reg.get("ETH-USDT").unwrap());
    assert_eq!(out[0].seq, 60_420_864);
    assert_eq!(out[0].timings.exchange_ts_ns, 1_796_744_831_843_000_000);
    assert_eq!(
        out[0].payload,
        MarketEvent::Trade {
            price: parse_fixed_e8(b"1413.51").unwrap(),
            qty: parse_fixed_e8(b"0.0991").unwrap(),
            aggressor_side: Side::Ask,
            trade_id: 60_420_864,
        }
    );
}

#[test]
fn coinbase_spot_uses_exchange_feed_global_sequence_and_parses_iso8601_microseconds() {
    let reg = SymbolRegistry::with_defaults();
    let adapter = CoinbaseSpotAdapter;
    let timings = EventTimings::from_wire(1_000, 2_000, 0);
    let mut out = Vec::new();

    assert_eq!(
        adapter.ws_urls(&["BTC-USDT".to_string()]),
        vec!["wss://ws-feed.exchange.coinbase.com"]
    );

    assert_eq!(
        adapter.parse_frame(
            br#"{"type":"subscriptions","channels":[]}"#,
            &reg,
            timings,
            &mut out
        ),
        ParseOutcome::Control
    );
    assert_eq!(
        adapter.parse_frame(
            br#"{"type":"heartbeat","sequence":1,"last_trade_id":1,"product_id":"BTC-USD","time":"2026-12-08T15:44:40.811900Z"}"#,
            &reg,
            timings,
            &mut out
        ),
        ParseOutcome::Control
    );

    // Captured ticker
    let raw_ticker = br#"{"type":"ticker","sequence":141463540194,"product_id":"BTC-USD","price":"46576.15","best_bid":"46575.14","best_bid_size":"0.07274753","best_ask":"46576.15","best_ask_size":"0.00000001","side":"buy","time":"2026-12-08T15:44:40.811900Z"}"#;
    assert_eq!(
        adapter.parse_frame(raw_ticker, &reg, timings, &mut out),
        ParseOutcome::Events(1)
    );
    assert_eq!(out[0].symbol, reg.get("BTC-USDT").unwrap());
    assert_eq!(out[0].seq, 141_463_540_194);
    assert_eq!(out[0].timings.exchange_ts_ns, 1_796_744_680_811_900_000);
    assert_eq!(
        out[0].payload,
        MarketEvent::Bbo {
            bid_px: parse_fixed_e8(b"46575.14").unwrap(),
            bid_qty: parse_fixed_e8(b"0.07274753").unwrap(),
            ask_px: parse_fixed_e8(b"46576.15").unwrap(),
            ask_qty: parse_fixed_e8(b"0.00000001").unwrap(),
        }
    );

    // Captured match: Coinbase `side: "buy"` is maker side -> taker aggressor is Ask (Sell)
    out.clear();
    let raw_match = br#"{"type":"match","trade_id":1176264117,"maker_order_id":"m1","taker_order_id":"t1","side":"buy","size":"0.00015995","price":"46576.08","product_id":"BTC-USD","sequence":141463540522,"time":"2026-12-08T15:44:40.811900Z"}"#;
    assert_eq!(
        adapter.parse_frame(raw_match, &reg, timings, &mut out),
        ParseOutcome::Events(1)
    );
    assert_eq!(out[0].seq, 1_176_264_117);
    assert_eq!(out[0].timings.exchange_ts_ns, 1_796_744_680_811_900_000);
    assert_eq!(
        out[0].payload,
        MarketEvent::Trade {
            price: parse_fixed_e8(b"46576.08").unwrap(),
            qty: parse_fixed_e8(b"0.00015995").unwrap(),
            aggressor_side: Side::Ask,
            trade_id: 1_176_264_117,
        }
    );
}

#[test]
fn deribit_handles_heartbeat_test_request_and_parses_quote_trades_and_sol_usdc() {
    let reg = SymbolRegistry::with_defaults();
    let adapter = DeribitAdapter;
    let timings = EventTimings::from_wire(1_000, 2_000, 0);
    let mut out = Vec::new();

    let subs = adapter.subscribe_messages(&[
        "BTC-USDT".to_string(),
        "ETH-USDT".to_string(),
        "SOL-USDT".to_string(),
    ]);
    assert!(subs[0].contains("public/set_heartbeat"));
    assert!(subs[1].contains("quote.BTC-PERPETUAL"));
    assert!(subs[1].contains("quote.ETH-PERPETUAL"));
    assert!(subs[1].contains("quote.SOL_USDC-PERPETUAL"));

    let test_req = br#"{"jsonrpc":"2.0","method":"heartbeat","params":{"type":"test_request"}}"#;
    assert_eq!(
        adapter.pong_response(test_req).as_deref(),
        Some(r#"{"jsonrpc":"2.0","id":999,"method":"public/test","params":{}}"#)
    );
    assert_eq!(
        adapter.parse_frame(
            br#"{"jsonrpc":"2.0","id":1,"result":"ok","usIn":1,"usOut":2,"usDiff":1}"#,
            &reg,
            timings,
            &mut out
        ),
        ParseOutcome::Control
    );

    // Captured quote
    let raw_quote = br#"{"jsonrpc":"2.0","method":"subscription","params":{"channel":"quote.BTC-PERPETUAL","data":{"timestamp":1796744680632,"instrument_name":"BTC-PERPETUAL","best_ask_price":46579.5,"best_bid_price":46575.5,"best_ask_amount":32080.0,"best_bid_amount":2370.0}}}"#;
    assert_eq!(
        adapter.parse_frame(raw_quote, &reg, timings, &mut out),
        ParseOutcome::Events(1)
    );
    assert_eq!(out[0].symbol, reg.get("BTC-USDT").unwrap());
    assert_eq!(out[0].seq, 0);
    assert_eq!(out[0].timings.exchange_ts_ns, 1_796_744_680_632_000_000);
    assert_eq!(
        out[0].payload,
        MarketEvent::Bbo {
            bid_px: parse_fixed_e8(b"46575.5").unwrap(),
            bid_qty: 2370 * SCALE,
            ask_px: parse_fixed_e8(b"46579.5").unwrap(),
            ask_qty: 32_080 * SCALE,
        }
    );

    // Captured trade (also verify SOL_USDC-PERPETUAL resolution)
    out.clear();
    let raw_trade = br#"{"jsonrpc":"2.0","method":"subscription","params":{"channel":"trades.SOL_USDC-PERPETUAL.100ms","data":[{"timestamp":1796744680576,"price":152.25,"direction":"buy","instrument_name":"SOL_USDC-PERPETUAL","trade_seq":336578817,"amount":200.0}]}}"#;
    assert_eq!(
        adapter.parse_frame(raw_trade, &reg, timings, &mut out),
        ParseOutcome::Events(1)
    );
    assert_eq!(out[0].symbol, reg.get("SOL-USDT").unwrap());
    assert_eq!(out[0].seq, 336_578_817);
    assert_eq!(
        out[0].payload,
        MarketEvent::Trade {
            price: parse_fixed_e8(b"152.25").unwrap(),
            qty: 200 * SCALE,
            aggressor_side: Side::Bid,
            trade_id: 336_578_817,
        }
    );
}

#[test]
fn deribit_filters_off_book_block_combo_and_rfq_trades_while_keeping_clob_prints() {
    let reg = SymbolRegistry::with_defaults();
    let adapter = DeribitAdapter;
    let timings = EventTimings::from_wire(1_000, 2_000, 0);
    let mut out = Vec::new();

    // Pure off-book prints (block trade, combo trade via combo_trade_id / combo_id, block RFQ)
    // must be skipped cleanly without parse errors.
    let block_trade = br#"{"jsonrpc":"2.0","method":"subscription","params":{"channel":"trades.BTC-PERPETUAL.100ms","data":[{"timestamp":1796744681000,"price":46200.0,"direction":"sell","instrument_name":"BTC-PERPETUAL","trade_seq":1001,"amount":50000.0,"block_trade_id":"BLOCK-9988"}]}}"#;
    assert_eq!(
        adapter.parse_frame(block_trade, &reg, timings, &mut out),
        ParseOutcome::Control
    );
    assert!(out.is_empty());

    let combo_trade_str = br#"{"jsonrpc":"2.0","method":"subscription","params":{"channel":"trades.BTC-PERPETUAL.100ms","data":[{"timestamp":1796744681100,"price":46300.0,"direction":"buy","instrument_name":"BTC-PERPETUAL","trade_seq":1002,"amount":10000.0,"combo_trade_id":"COMBO-42","combo_id":"BTC-FS-28MAR26_PERP"}]}}"#;
    assert_eq!(
        adapter.parse_frame(combo_trade_str, &reg, timings, &mut out),
        ParseOutcome::Control
    );
    assert!(out.is_empty());

    let combo_id_only = br#"{"jsonrpc":"2.0","method":"subscription","params":{"channel":"trades.BTC-PERPETUAL.100ms","data":[{"timestamp":1796744681150,"price":46310.0,"direction":"buy","instrument_name":"BTC-PERPETUAL","trade_seq":1003,"amount":5000.0,"combo_id":"BTC-FS-28MAR26_PERP"}]}}"#;
    assert_eq!(
        adapter.parse_frame(combo_id_only, &reg, timings, &mut out),
        ParseOutcome::Control
    );
    assert!(out.is_empty());

    let block_rfq_numeric = br#"{"jsonrpc":"2.0","method":"subscription","params":{"channel":"trades.BTC-PERPETUAL.100ms","data":[{"timestamp":1796744681200,"price":46900.0,"direction":"buy","instrument_name":"BTC-PERPETUAL","trade_seq":1004,"amount":25000.0,"block_rfq_id":771234}]}}"#;
    assert_eq!(
        adapter.parse_frame(block_rfq_numeric, &reg, timings, &mut out),
        ParseOutcome::Control
    );
    assert!(out.is_empty());

    let block_rfq_string = br#"{"jsonrpc":"2.0","method":"subscription","params":{"channel":"trades.BTC-PERPETUAL.100ms","data":[{"timestamp":1796744681250,"price":46910.0,"direction":"sell","instrument_name":"BTC-PERPETUAL","trade_seq":1005,"amount":25000.0,"block_rfq_id":"771235"}]}}"#;
    assert_eq!(
        adapter.parse_frame(block_rfq_string, &reg, timings, &mut out),
        ParseOutcome::Control
    );
    assert!(out.is_empty());

    // Mixed batch: off-book prints skipped, regular CLOB prints + on-book liquidation + explicit
    // null/empty off-book IDs all kept identically.
    let mixed_batch = br#"{"jsonrpc":"2.0","method":"subscription","params":{"channel":"trades.BTC-PERPETUAL.100ms","data":[
        {"timestamp":1796744682000,"price":46100.0,"direction":"sell","instrument_name":"BTC-PERPETUAL","trade_seq":2001,"amount":100000.0,"block_trade_id":"BLOCK-1"},
        {"timestamp":1796744682010,"price":46575.5,"direction":"buy","instrument_name":"BTC-PERPETUAL","trade_seq":2002,"amount":500.0},
        {"timestamp":1796744682020,"price":46580.0,"direction":"sell","instrument_name":"BTC-PERPETUAL","trade_seq":2003,"amount":1200.0,"combo_trade_id":991},
        {"timestamp":1796744682030,"price":46570.0,"direction":"sell","instrument_name":"BTC-PERPETUAL","trade_seq":2004,"amount":3500.0,"liquidation":"T"},
        {"timestamp":1796744682040,"price":46600.0,"direction":"buy","instrument_name":"BTC-PERPETUAL","trade_seq":2005,"amount":40000.0,"block_rfq_id":8801},
        {"timestamp":1796744682050,"price":46576.0,"direction":"buy","instrument_name":"BTC-PERPETUAL","trade_seq":2006,"amount":100.0,"block_trade_id":null,"combo_trade_id":"","combo_id":null,"block_rfq_id":null}
    ]}}"#;
    assert_eq!(
        adapter.parse_frame(mixed_batch, &reg, timings, &mut out),
        ParseOutcome::Events(3)
    );
    assert_eq!(out.len(), 3);
    assert_eq!(out[0].seq, 2002);
    assert_eq!(
        out[0].payload,
        MarketEvent::Trade {
            price: parse_fixed_e8(b"46575.5").unwrap(),
            qty: 500 * SCALE,
            aggressor_side: Side::Bid,
            trade_id: 2002,
        }
    );
    assert_eq!(out[1].seq, 2004);
    assert_eq!(
        out[1].payload,
        MarketEvent::Trade {
            price: parse_fixed_e8(b"46570.0").unwrap(),
            qty: 3500 * SCALE,
            aggressor_side: Side::Ask,
            trade_id: 2004,
        }
    );
    assert_eq!(out[2].seq, 2006);
    assert_eq!(
        out[2].payload,
        MarketEvent::Trade {
            price: parse_fixed_e8(b"46576.0").unwrap(),
            qty: 100 * SCALE,
            aggressor_side: Side::Bid,
            trade_id: 2006,
        }
    );
}

async fn run_live_suite(venues: &[VenueId], duration_secs: u64, suite_name: &str) {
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

    let deadline = tokio::time::sleep(Duration::from_secs(duration_secs));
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
    for venue in venues {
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
        "{suite_name} failed:\n{}",
        failures.join("\n")
    );
}

#[tokio::test]
#[ignore = "hits live public DEX & global exchange WebSockets for 10 seconds"]
async fn live_dex_and_global_venues() {
    let venues = [
        VenueId::Hyperliquid,
        VenueId::Lighter,
        VenueId::DydxV4,
        VenueId::Paradex,
        VenueId::Backpack,
        VenueId::CoinbaseSpot,
        VenueId::Deribit,
    ];
    run_live_suite(&venues, 10, "live_dex_and_global_venues").await;
}

#[tokio::test]
#[ignore = "hits live Aevo and Extended public WebSockets for 20 seconds"]
async fn live_tokyo_perp_dex_venues() {
    run_live_suite(&[VenueId::Aevo, VenueId::Extended], 20, "live_tokyo_perp_dex_venues").await;
}

#[tokio::test]
#[ignore = "hits every live public exchange WebSocket simultaneously for 10 seconds"]
async fn live_all_venues() {
    run_live_suite(VenueId::all(), 10, "live_all_venues").await;
}
