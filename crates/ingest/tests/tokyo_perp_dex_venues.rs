//! Aevo and Extended adapters against WebSocket text frames captured live on 2026-12-09 UTC.
//!
//! Every file under `tests/fixtures/{aevo,extended}/` is one frame exactly as the venue sent
//! it (see `docs/venue_ws_specs.md`). Error cases mutate a real frame in one place so the
//! rest of the payload stays realistic.

use std::time::Duration;

use mm_core::{
    EventTimings, MarketEvent, NormalizedEvent, Side, SymbolRegistry, VenueId, parse_fixed_e8,
};
use mm_ingest::venues::{AevoAdapter, ExtendedAdapter};
use mm_ingest::{DedupOutcome, PacketDeduplicator, ParseOutcome, VenueAdapter};

macro_rules! fixture {
    ($path:literal) => {
        include_str!(concat!("fixtures/", $path))
    };
}

fn e8(s: &str) -> i64 {
    parse_fixed_e8(s.as_bytes()).expect("valid fixed-point literal")
}

fn symbol(canonical: &str) -> mm_core::SymbolId {
    SymbolRegistry::with_defaults()
        .get(canonical)
        .expect("default symbol")
}

/// Parses `frame` as if it arrived on socket `conn_id` at monotonic time `recv_ns`.
fn parse(
    adapter: &dyn VenueAdapter,
    frame: &str,
    conn_id: u8,
    recv_ns: u64,
) -> (ParseOutcome, Vec<NormalizedEvent>) {
    let registry = SymbolRegistry::with_defaults();
    let mut out = Vec::new();
    let outcome = adapter.parse_frame(
        frame.as_bytes(),
        &registry,
        EventTimings::from_wire(recv_ns, 0, conn_id),
        &mut out,
    );
    (outcome, out)
}

/// Replaces `from` with `to` in a real frame, failing if `from` is absent so a typo cannot turn
/// an error-path test into a duplicate of the happy path.
fn mutate(frame: &str, from: &str, to: &str) -> String {
    assert!(frame.contains(from), "fixture does not contain {from:?}");
    frame.replacen(from, to, 1)
}

/// Runs one frame through the adapter and the deduplicator the way `racer.rs` does: control
/// frames are only counted, events go through `check_and_record`. Returns the parse outcome and
/// one dedup verdict per emitted event.
fn race(
    dedup: &mut PacketDeduplicator,
    adapter: &dyn VenueAdapter,
    frame: &str,
    conn_id: u8,
    recv_ns: u64,
) -> (ParseOutcome, Vec<DedupOutcome>) {
    let (outcome, events) = parse(adapter, frame, conn_id, recv_ns);
    match &outcome {
        ParseOutcome::Control => dedup.record_control_frame(adapter.venue_id()),
        ParseOutcome::Error(_) => dedup.record_parse_error(adapter.venue_id()),
        ParseOutcome::Events(_) => {}
    }
    let verdicts = events.iter().map(|ev| dedup.check_and_record(ev)).collect();
    (outcome, verdicts)
}

fn assert_error_mentions(adapter: &dyn VenueAdapter, frame: &str, needle: &str) {
    let (outcome, events) = parse(adapter, frame, 0, 1);
    match outcome {
        ParseOutcome::Error(msg) => {
            assert!(
                msg.contains(needle),
                "error {msg:?} should mention {needle:?}"
            )
        }
        other => panic!("expected error mentioning {needle:?}, got {other:?} for {frame}"),
    }
    assert!(
        events.is_empty(),
        "error must not leave partial events: {events:?}"
    );
}

// ---------------------------------------------------------------------------------------- Aevo

#[test]
fn aevo_subscribes_each_symbol_separately_and_pings_before_idle_timeout() {
    let subs = AevoAdapter.subscribe_messages(&["BTC-USDT".to_string(), "eth-usdt".to_string()]);
    // One message per symbol: Aevo rejects a whole batch if any channel in it is unknown.
    let channels: Vec<Vec<String>> = subs
        .iter()
        .map(|s| {
            let v: serde_json::Value = serde_json::from_str(s).expect("subscribe is JSON");
            assert_eq!(v["op"], "subscribe");
            v["data"]
                .as_array()
                .expect("channel list")
                .iter()
                .map(|c| c.as_str().unwrap().to_string())
                .collect()
        })
        .collect();
    assert_eq!(
        channels,
        [
            ["book-ticker:BTC-PERP", "trades:BTC-PERP"],
            ["book-ticker:ETH-PERP", "trades:ETH-PERP"],
        ]
    );

    // `BTC-USDT` and `BTC-USDC` are the same Aevo instrument: subscribe once, keep first-seen order.
    let deduped = AevoAdapter.subscribe_messages(&[
        "BTC-USDT".to_string(),
        "ETH-USDT".to_string(),
        "BTC-USDC".to_string(),
        "btc-usdt".to_string(),
    ]);
    assert_eq!(deduped, subs);

    assert_eq!(AevoAdapter.ws_urls(&[]), ["wss://ws.aevo.xyz"]);
    assert_eq!(
        AevoAdapter.ping_message().as_deref(),
        Some(r#"{"op":"ping"}"#)
    );
    let interval = AevoAdapter
        .heartbeat_interval()
        .expect("Aevo needs client pings");
    assert!(
        interval < Duration::from_secs(15 * 60),
        "Aevo drops sockets idle for 15 min"
    );
}

#[test]
fn aevo_book_ticker_becomes_bbo_with_nanosecond_exchange_time() {
    let (outcome, ev) = parse(&AevoAdapter, fixture!("aevo/book_ticker_btc.json"), 0, 1);
    assert_eq!(outcome, ParseOutcome::Events(1));
    assert_eq!(ev[0].venue, VenueId::Aevo);
    assert_eq!(ev[0].symbol, symbol("BTC-USDT"));
    assert_eq!(ev[0].seq, 0, "book-ticker has no exchange sequence");
    assert_eq!(ev[0].timings.exchange_ts_ns, 1_796_826_646_147_052_249);
    assert_eq!(
        ev[0].payload,
        MarketEvent::Bbo {
            bid_px: e8("49718.7"),
            bid_qty: e8("0.15"),
            ask_px: e8("50401"),
            ask_qty: e8("0.005"),
        }
    );

    // ETH and SOL frames also carry `write_ts`; `-PERP` instruments map to registry pairs.
    let cases = [
        (
            fixture!("aevo/book_ticker_eth_with_write_ts.json"),
            "ETH-USDT",
            ("1476.77", "1.67", "1477.28", "1.61"),
        ),
        (
            fixture!("aevo/book_ticker_sol_with_write_ts.json"),
            "SOL-USDT",
            ("61.82", "26.1", "61.866", "26.6"),
        ),
    ];
    for (frame, canonical, (bp, bq, ap, aq)) in cases {
        let (outcome, ev) = parse(&AevoAdapter, frame, 0, 1);
        assert_eq!(outcome, ParseOutcome::Events(1), "{canonical}");
        assert_eq!(ev[0].symbol, symbol(canonical));
        assert_eq!(ev[0].timings.exchange_ts_ns, 1_796_826_473_208_371_000);
        assert_eq!(
            ev[0].payload,
            MarketEvent::Bbo {
                bid_px: e8(bp),
                bid_qty: e8(bq),
                ask_px: e8(ap),
                ask_qty: e8(aq),
            }
        );
    }
}

#[test]
fn aevo_bbo_from_two_racing_sockets_dedups_on_shared_timestamp() {
    // This exact frame arrived on both live sockets.
    let frame = fixture!("aevo/book_ticker_btc.json");
    let (_, first) = parse(&AevoAdapter, frame, 0, 1_000_000);
    let (_, second) = parse(&AevoAdapter, frame, 1, 1_250_000);
    let mut dedup = PacketDeduplicator::default();
    assert_eq!(
        dedup.check_and_record(&first[0]),
        DedupOutcome::Accept { seq_gap: None }
    );
    assert_eq!(
        dedup.check_and_record(&second[0]),
        DedupOutcome::Duplicate {
            winner_conn_id: 0,
            latency_saved_ns: 250_000,
        }
    );
}

#[test]
fn aevo_trade_side_is_the_taker_side() {
    let (outcome, buy) = parse(&AevoAdapter, fixture!("aevo/trade_buy_btc.json"), 0, 1);
    assert_eq!(outcome, ParseOutcome::Events(1));
    let (outcome, sell) = parse(&AevoAdapter, fixture!("aevo/trade_sell_btc.json"), 0, 1);
    assert_eq!(outcome, ParseOutcome::Events(1));

    let MarketEvent::Trade {
        price,
        qty,
        aggressor_side,
        trade_id: buy_id,
    } = buy[0].payload
    else {
        panic!("expected trade, got {:?}", buy[0].payload);
    };
    // `buy` printed at the prevailing ask: the buyer was the taker.
    assert_eq!(
        (price, qty, aggressor_side),
        (e8("49563.7"), e8("0.027"), Side::Bid)
    );
    assert_eq!(buy[0].symbol, symbol("BTC-USDT"));
    assert_eq!(buy[0].timings.exchange_ts_ns, 1_796_826_475_151_685_489);
    assert_eq!(buy[0].seq, 0, "base58 trade ids carry no ordering");

    let MarketEvent::Trade {
        price,
        qty,
        aggressor_side,
        trade_id: sell_id,
    } = sell[0].payload
    else {
        panic!("expected trade, got {:?}", sell[0].payload);
    };
    assert_eq!(
        (price, qty, aggressor_side),
        (e8("49575.2"), e8("0.015"), Side::Ask)
    );
    assert_eq!(sell[0].timings.exchange_ts_ns, 1_796_826_484_294_661_129);

    // The opaque trade id hashes to a stable identity per trade.
    assert_ne!(buy_id, sell_id);
    let (_, again) = parse(&AevoAdapter, fixture!("aevo/trade_buy_btc.json"), 1, 2);
    assert!(matches!(again[0].payload, MarketEvent::Trade { trade_id, .. } if trade_id == buy_id));
}

#[test]
fn aevo_acks_and_ping_responses_are_control_frames() {
    for frame in [
        fixture!("aevo/subscribe_ack.json"),
        fixture!("aevo/ping_response.json"),
        fixture!("aevo/ping_response_with_id.json"),
    ] {
        let (outcome, events) = parse(&AevoAdapter, frame, 0, 1);
        assert_eq!(outcome, ParseOutcome::Control, "{frame}");
        assert!(events.is_empty());
    }
}

#[test]
fn aevo_rejects_venue_errors_and_malformed_frames_loudly() {
    let a = &AevoAdapter;
    let bbo = fixture!("aevo/book_ticker_btc.json");
    let trade = fixture!("aevo/trade_buy_btc.json");

    // Venue-side subscription failure names the channels.
    assert_error_mentions(
        a,
        fixture!("aevo/error_channel_not_found.json"),
        "NOPE-PERP",
    );
    assert_error_mentions(a, r#"{"data":{"success":false}}"#, "operation failed");
    // A real frame from a channel the adapter never subscribes is not silently dropped.
    assert_error_mentions(
        a,
        fixture!("aevo/orderbook_100ms_update_btc.json"),
        "orderbook-100ms",
    );
    // A millisecond timestamp means Aevo changed units; it must not pass as nanoseconds.
    assert_error_mentions(
        a,
        &mutate(bbo, "1796826646147052249", "1796826646147"),
        "epoch ns",
    );
    assert_error_mentions(
        a,
        &mutate(trade, "1796826475151685489", "1796826475151"),
        "epoch ns",
    );
    // Missing or invalid book fields are errors, never zeros.
    assert_error_mentions(
        a,
        &mutate(bbo, r#","ask":{"price":"50401","amount":"0.005"}"#, ""),
        "book-ticker",
    );
    assert_error_mentions(
        a,
        &mutate(bbo, r#""price":"49718.7""#, r#""price":"""#),
        "invalid",
    );
    assert_error_mentions(
        a,
        &mutate(
            bbo,
            "BTC-PERP\",\"instrument_type",
            "NOPE-PERP\",\"instrument_type",
        ),
        "NOPE-PERP",
    );
    assert_error_mentions(
        a,
        &mutate(trade, r#""side":"buy""#, r#""side":"hold""#),
        "hold",
    );
    assert_error_mentions(
        a,
        &mutate(trade, r#""amount":"0.027""#, r#""amount":"x""#),
        "invalid",
    );
    assert_error_mentions(a, &bbo[..bbo.len() / 2], "envelope");

    // A venue error without the channel list is still an error.
    assert_error_mentions(a, r#"{"error":"INVALID_OP"}"#, "INVALID_OP");
    assert_error_mentions(
        a,
        r#"{"channel":"book-ticker:BTC-PERP","data":{"timestamp":"1796826646147052249","tickers":[]}}"#,
        "empty tickers",
    );
    assert_error_mentions(
        a,
        &mutate(
            trade,
            r#""trade_id":"FTzxCUj8QHsz8fBTuPn9UzrAshepSzkUoYgzt2dqJu9h""#,
            r#""trade_id":"""#,
        ),
        "empty trade_id",
    );
}

#[test]
fn aevo_rejects_signed_or_zero_padded_nanosecond_timestamps() {
    let a = &AevoAdapter;
    let bbo = fixture!("aevo/book_ticker_btc.json");
    let trade = fixture!("aevo/trade_buy_btc.json");
    // All 19 characters long, so only the sign/digit/magnitude checks can reject them.
    for bad in [
        "-796826646147052249",
        "+796826646147052249",
        "0000000000000000000",
        "0796826646147052249",
    ] {
        assert_eq!(bad.len(), 19);
        assert_error_mentions(a, &mutate(bbo, "1796826646147052249", bad), "epoch ns");
        assert_error_mentions(a, &mutate(trade, "1796826475151685489", bad), "epoch ns");
    }
}

#[test]
fn aevo_rejects_zero_or_negative_prices_and_sizes() {
    let a = &AevoAdapter;
    let bbo = fixture!("aevo/book_ticker_btc.json");
    let trade = fixture!("aevo/trade_buy_btc.json");
    for (from, to) in [
        (r#""price":"49718.7""#, r#""price":"0""#),
        (r#""amount":"0.15""#, r#""amount":"0""#),
        (r#""price":"50401""#, r#""price":"-50401""#),
        (r#""amount":"0.005""#, r#""amount":"-0.005""#),
    ] {
        assert_error_mentions(a, &mutate(bbo, from, to), "non-positive");
    }
    for (from, to) in [
        (r#""price":"49563.7""#, r#""price":"0""#),
        (r#""amount":"0.027""#, r#""amount":"-0.027""#),
    ] {
        assert_error_mentions(a, &mutate(trade, from, to), "non-positive");
    }
}

// ------------------------------------------------------------------------------------ Extended

#[test]
fn extended_selects_live_streams_by_url_path_per_symbol() {
    let base = "wss://api.starknet.extended.exchange/stream.extended.exchange/v1";
    let symbols = ["BTC-USDT".to_string(), "sol-usdt".to_string()];
    assert_eq!(
        ExtendedAdapter::default().ws_urls(&symbols),
        [
            format!("{base}/orderbooks/BTC-USD?depth=1"),
            format!("{base}/publicTrades/BTC-USD"),
            format!("{base}/orderbooks/SOL-USD?depth=1"),
            format!("{base}/publicTrades/SOL-USD"),
        ]
    );
    assert!(ExtendedAdapter::default().subscribe_messages(&symbols).is_empty());

    // `BTC-USDT` and `BTC-USDC` are both Extended's `BTC-USD`: one pair of streams, not two.
    let overlapping = [
        "BTC-USDT".to_string(),
        "BTC-USDC".to_string(),
        "sol-usdt".to_string(),
        "btc-usdt".to_string(),
    ];
    assert_eq!(
        ExtendedAdapter::default().ws_urls(&overlapping),
        ExtendedAdapter::default().ws_urls(&symbols)
    );
}

#[test]
fn extended_accepts_its_former_x10_name() {
    assert_eq!("x10".parse::<VenueId>(), Ok(VenueId::Extended));
    assert_eq!("extended".parse::<VenueId>(), Ok(VenueId::Extended));
}

#[test]
fn extended_depth1_snapshot_becomes_bbo_with_millisecond_exchange_time() {
    let (outcome, ev) = parse(
        &ExtendedAdapter::default(),
        fixture!("extended/bbo_btc_conn_a.json"),
        0,
        1,
    );
    assert_eq!(outcome, ParseOutcome::Events(1));
    assert_eq!(ev[0].venue, VenueId::Extended);
    assert_eq!(ev[0].symbol, symbol("BTC-USDT"));
    assert_eq!(ev[0].timings.exchange_ts_ns, 1_796_826_496_641_000_000);
    assert_eq!(
        ev[0].payload,
        MarketEvent::Bbo {
            bid_px: e8("49578"),
            bid_qty: e8("1.34868"),
            ask_px: e8("49579"),
            ask_qty: e8("0.05321"),
        }
    );

    for (frame, canonical, ts_ns) in [
        (
            fixture!("extended/bbo_eth.json"),
            "ETH-USDT",
            1_796_826_525_271_000_000,
        ),
        (
            fixture!("extended/bbo_sol.json"),
            "SOL-USDT",
            1_796_826_525_291_000_000,
        ),
    ] {
        let (outcome, ev) = parse(&ExtendedAdapter::default(), frame, 0, 1);
        assert_eq!(outcome, ParseOutcome::Events(1), "{canonical}");
        assert_eq!(ev[0].symbol, symbol(canonical));
        assert_eq!(ev[0].timings.exchange_ts_ns, ts_ns);
    }
}

#[test]
fn extended_per_connection_seq_does_not_break_cross_socket_dedup() {
    // The same update arrived as `seq` 35 on socket A and `seq` 1 on socket B, which had just
    // connected. B's next update (`seq` 2) is new data and must survive dedup.
    let (_, a) = parse(
        &ExtendedAdapter::default(),
        fixture!("extended/bbo_btc_conn_a.json"),
        0,
        5_000_000,
    );
    let (_, b) = parse(
        &ExtendedAdapter::default(),
        fixture!("extended/bbo_btc_conn_b.json"),
        1,
        5_400_000,
    );
    let (_, b_next) = parse(
        &ExtendedAdapter::default(),
        fixture!("extended/bbo_btc_conn_b_next.json"),
        1,
        5_600_000,
    );

    let mut dedup = PacketDeduplicator::default();
    assert_eq!(
        dedup.check_and_record(&a[0]),
        DedupOutcome::Accept { seq_gap: None }
    );
    assert_eq!(
        dedup.check_and_record(&b[0]),
        DedupOutcome::Duplicate {
            winner_conn_id: 0,
            latency_saved_ns: 400_000,
        }
    );
    assert_eq!(
        dedup.check_and_record(&b_next[0]),
        DedupOutcome::Accept { seq_gap: None }
    );
    assert_eq!(
        b_next[0].payload,
        MarketEvent::Bbo {
            bid_px: e8("49578"),
            bid_qty: e8("1.34868"),
            ask_px: e8("49579"),
            ask_qty: e8("0.00201"),
        }
    );
}

#[test]
fn extended_trades_map_taker_side_and_keep_the_snowflake_id_as_trade_id() {
    let (outcome, sells) = parse(
        &ExtendedAdapter::default(),
        fixture!("extended/trades_btc_live_sells.json"),
        0,
        1,
    );
    assert_eq!(outcome, ParseOutcome::Events(3));
    let expected = [
        (2_130_671_054_501_187_585_u64, "49533", "0.00010"),
        (2_130_671_054_501_187_586, "49532", "0.00010"),
        (2_130_671_054_501_187_587, "49528", "0.00014"),
    ];
    for (ev, (id, px, qty)) in sells.iter().zip(expected) {
        assert_eq!(ev.symbol, symbol("BTC-USDT"));
        assert_eq!(ev.seq, 0, "snowflake ids are not a contiguous sequence");
        assert_eq!(ev.timings.exchange_ts_ns, 1_796_826_540_004_000_000);
        assert_eq!(
            ev.payload,
            MarketEvent::Trade {
                price: e8(px),
                qty: e8(qty),
                aggressor_side: Side::Ask,
                trade_id: id,
            }
        );
    }

    let (outcome, buys) = parse(
        &ExtendedAdapter::default(),
        fixture!("extended/trades_btc_live_buys.json"),
        0,
        1,
    );
    assert_eq!(outcome, ParseOutcome::Events(1));
    assert!(matches!(
        buys[0].payload,
        MarketEvent::Trade {
            aggressor_side: Side::Bid,
            ..
        }
    ));

    // Live frames do not need the envelope `ts`; trades carry their own match time `T`.
    let no_ts = mutate(
        fixture!("extended/trades_btc_live_sells.json"),
        r#","ts":1796826540011"#,
        "",
    );
    let (outcome, ev) = parse(&ExtendedAdapter::default(), &no_ts, 0, 1);
    assert_eq!(outcome, ParseOutcome::Events(3));
    assert_eq!(ev[0].timings.exchange_ts_ns, 1_796_826_540_004_000_000);
}

#[test]
fn extended_connect_replay_is_a_control_frame_and_never_counts_as_race_savings() {
    // Every (re)connect first sends the last 50 trades as one `seq` 1 frame.
    let replay = fixture!("extended/trades_btc_connect_replay.json");
    let replay_json: serde_json::Value = serde_json::from_str(replay).expect("fixture is JSON");
    assert_eq!(replay_json["seq"], 1);
    let replayed_trades = replay_json["data"].as_array().expect("trade list");
    assert_eq!(replayed_trades.len(), 50);

    let mut dedup = PacketDeduplicator::default();

    // Socket 0 connects: its replay is history, not live prints.
    let (outcome, verdicts) = race(&mut dedup, &ExtendedAdapter::default(), replay, 0, 1_000_000);
    assert_eq!(outcome, ParseOutcome::Control);
    assert!(verdicts.is_empty());

    // Socket 0 then receives the newest 20 of those trades live, one frame each (fewer than the
    // deduplicator's 64-entry window, so a replayed copy would still be matched as a duplicate).
    for (k, tr) in replayed_trades[30..].iter().enumerate() {
        let frame = serde_json::json!({
            "data": [tr],
            "ts": tr["T"].as_i64().expect("T") + 7,
            "seq": 2 + k,
        })
        .to_string();
        let (outcome, verdicts) = race(
            &mut dedup,
            &ExtendedAdapter::default(),
            &frame,
            0,
            2_000_000 + k as u64,
        );
        assert_eq!(outcome, ParseOutcome::Events(1));
        assert_eq!(verdicts, [DedupOutcome::Accept { seq_gap: None }]);
    }

    // Socket 1 connects 60 s later and gets the same replay. Emitting it would re-publish 30
    // stale prints and book 20 "wins" for socket 0 worth a minute of fake latency savings.
    let (outcome, verdicts) = race(&mut dedup, &ExtendedAdapter::default(), replay, 1, 60_000_000_000);
    assert_eq!(outcome, ParseOutcome::Control);
    assert!(verdicts.is_empty());

    let stats = dedup.stats_for(VenueId::Extended, 2).expect("stats");
    assert_eq!(stats.accepted, 20);
    assert_eq!(stats.duplicates_dropped, 0);
    assert_eq!(stats.saved_samples, 0);
    assert_eq!(stats.control_frames, 2);
    assert_eq!(stats.seq_gaps, 0);

    // A zero-history market's replay is empty; still a control frame, not a parse error.
    let (outcome, events) = parse(
        &ExtendedAdapter::default(),
        r#"{"data":[],"ts":1796826540011,"seq":1}"#,
        0,
        1,
    );
    assert_eq!(outcome, ParseOutcome::Control);
    assert!(events.is_empty());

    // A non-array data payload with seq=1 and no type must fail loudly, not be swallowed as Control.
    assert_error_mentions(
        &ExtendedAdapter::default(),
        r#"{"data":{"error":"bad stream"},"seq":1}"#,
        "non-array",
    );
    assert_error_mentions(&ExtendedAdapter::default(), r#"{"data":null,"seq":1}"#, "non-array");
}

/// A live `publicTrades` frame for trade `k` of a synthetic run built from a real live frame:
/// trades are 3 ms apart and their snowflake ids advance 2^22 per millisecond like the venue's.
fn extended_live_trade(k: u64, conn_seq: u64) -> String {
    const ID_STEP_PER_MS: u64 = 1 << 22;
    let live = fixture!("extended/trades_btc_live_buys.json");
    let frame = mutate(
        live,
        "2130673424853372931",
        &(2_130_673_424_853_372_931 + 3 * k * ID_STEP_PER_MS).to_string(),
    );
    let frame = mutate(
        &frame,
        "1796827105140",
        &(1_796_827_105_140 + 3 * k).to_string(),
    );
    let frame = mutate(
        &frame,
        "1796827105162",
        &(1_796_827_105_162 + 3 * k).to_string(),
    );
    mutate(&frame, r#""seq":3"#, &format!(r#""seq":{conn_seq}"#))
}

#[test]
fn extended_live_trades_race_without_seq_gaps_and_survive_cross_socket_reordering() {
    // Socket 0 lags the venue by 1 ms and socket 1 by 6 ms. Socket 0 drops after trade 2 and
    // reconnects; trade 3 reaches it only inside the (discarded) connect replay, so socket 1's
    // late copy of trade 3 lands after trade 4 and must still be accepted.
    let ms = 1_000_000_u64;
    let accept = DedupOutcome::Accept { seq_gap: None };
    let dup_won_by_0 = DedupOutcome::Duplicate {
        winner_conn_id: 0,
        latency_saved_ns: 5 * ms,
    };
    let replay_on_reconnect = {
        let mut frame: serde_json::Value =
            serde_json::from_str(&extended_live_trade(0, 1)).expect("JSON");
        frame["data"] = (0..4)
            .map(|k| {
                let tr: serde_json::Value =
                    serde_json::from_str(&extended_live_trade(k, 1)).expect("JSON");
                tr["data"][0].clone()
            })
            .collect();
        frame.to_string()
    };
    // (socket, frame, receive time, parse outcome, dedup verdicts)
    #[rustfmt::skip]
    let arrivals: [(u8, String, u64, ParseOutcome, &[DedupOutcome]); 10] = [
        (0, extended_live_trade(0, 2), ms, ParseOutcome::Events(1), &[accept]),
        (0, extended_live_trade(1, 3), 4 * ms, ParseOutcome::Events(1), &[accept]),
        (1, extended_live_trade(0, 2), 6 * ms, ParseOutcome::Events(1), &[dup_won_by_0]),
        (0, extended_live_trade(2, 4), 7 * ms, ParseOutcome::Events(1), &[accept]),
        (1, extended_live_trade(1, 3), 9 * ms, ParseOutcome::Events(1), &[dup_won_by_0]),
        (1, extended_live_trade(2, 4), 12 * ms, ParseOutcome::Events(1), &[dup_won_by_0]),
        (0, replay_on_reconnect, 12 * ms + 500_000, ParseOutcome::Control, &[]),
        (0, extended_live_trade(4, 2), 13 * ms, ParseOutcome::Events(1), &[accept]),
        // Older than the newest accepted trade, never seen before: accepted, not dropped.
        (1, extended_live_trade(3, 5), 15 * ms, ParseOutcome::Events(1), &[accept]),
        (1, extended_live_trade(4, 6), 18 * ms, ParseOutcome::Events(1), &[dup_won_by_0]),
    ];

    let mut dedup = PacketDeduplicator::default();
    for (i, (conn, frame, recv_ns, expected_outcome, expected_verdicts)) in
        arrivals.iter().enumerate()
    {
        let (outcome, verdicts) = race(&mut dedup, &ExtendedAdapter::default(), frame, *conn, *recv_ns);
        assert_eq!(&outcome, expected_outcome, "arrival {i}");
        assert_eq!(verdicts, *expected_verdicts, "arrival {i}");
    }

    let stats = dedup.stats_for(VenueId::Extended, 2).expect("stats");
    assert_eq!(stats.accepted, 5, "trades 0..=4 each accepted once");
    assert_eq!(stats.duplicates_dropped, 4);
    assert_eq!(stats.seq_gaps, 0, "snowflake id jumps are not gaps");
    assert_eq!(stats.saved_samples, 4);
    assert_eq!(stats.conn_wins[..2], [4, 1]);
}

#[test]
fn extended_same_millisecond_identical_prints_stay_distinct_by_trade_id() {
    // Three prints in one millisecond with identical price, size and side differ only in `i`.
    let sells = fixture!("extended/trades_btc_live_sells.json");
    let identical = sells
        .replace(r#""p":"49532""#, r#""p":"49533""#)
        .replace(r#""p":"49528""#, r#""p":"49533""#)
        .replace(r#""q":"0.00014""#, r#""q":"0.00010""#);

    let mut dedup = PacketDeduplicator::default();
    let (outcome, first) = race(&mut dedup, &ExtendedAdapter::default(), &identical, 0, 1_000_000);
    assert_eq!(outcome, ParseOutcome::Events(3));
    assert_eq!(first, [DedupOutcome::Accept { seq_gap: None }; 3]);

    let (_, second) = race(&mut dedup, &ExtendedAdapter::default(), &identical, 1, 1_300_000);
    assert_eq!(
        second,
        [DedupOutcome::Duplicate {
            winner_conn_id: 0,
            latency_saved_ns: 300_000,
        }; 3]
    );
}

fn trade_id(ev: &NormalizedEvent) -> u64 {
    match ev.payload {
        MarketEvent::Trade { trade_id, .. } => trade_id,
        ref other => panic!("expected trade, got {other:?}"),
    }
}

#[test]
fn extended_skips_off_book_deleverage_fills_but_keeps_liquidations() {
    let sells = fixture!("extended/trades_btc_live_sells.json");

    let liquidation = mutate(sells, r#""tT":"TRADE""#, r#""tT":"LIQUIDATION""#);
    let (outcome, ev) = parse(&ExtendedAdapter::default(), &liquidation, 0, 1);
    assert_eq!(outcome, ParseOutcome::Events(3));
    assert_eq!(trade_id(&ev[0]), 2_130_671_054_501_187_585);

    let one_adl = mutate(sells, r#""tT":"TRADE""#, r#""tT":"DELEVERAGE""#);
    let (outcome, ev) = parse(&ExtendedAdapter::default(), &one_adl, 0, 1);
    assert_eq!(outcome, ParseOutcome::Events(2));
    assert_eq!(
        ev.iter().map(trade_id).collect::<Vec<_>>(),
        [2_130_671_054_501_187_586, 2_130_671_054_501_187_587]
    );

    let all_adl = sells.replace(r#""tT":"TRADE""#, r#""tT":"DELEVERAGE""#);
    let (outcome, ev) = parse(&ExtendedAdapter::default(), &all_adl, 0, 1);
    assert_eq!(outcome, ParseOutcome::Control);
    assert!(ev.is_empty());
}

#[test]
fn extended_rejects_unexpected_and_malformed_frames_loudly() {
    let x = &ExtendedAdapter::default();
    let bbo = fixture!("extended/bbo_btc_conn_a.json");
    let sells = fixture!("extended/trades_btc_live_sells.json");

    // Full-depth stream frames would be misread as a BBO; the adapter only subscribes depth 1.
    assert_error_mentions(x, fixture!("extended/full_book_delta_sol.json"), "DELTA");
    assert_error_mentions(x, &mutate(bbo, r#""d":"1""#, r#""d":"f""#), "depth 'f'");
    assert_error_mentions(
        x,
        &mutate(
            bbo,
            r#""b":[{"q":"1.34868","p":"49578"}]"#,
            r#""b":[{"q":"1.34868","p":"49578"},{"q":"2","p":"49577"}]"#,
        ),
        "depth-1",
    );
    // A one-sided book is reported, never zero-filled.
    assert_error_mentions(
        x,
        &mutate(bbo, r#""b":[{"q":"1.34868","p":"49578"}]"#, r#""b":[]"#),
        "depth-1",
    );
    assert_error_mentions(x, &mutate(bbo, r#""p":"49579""#, r#""p":"abc""#), "invalid");
    // Seconds instead of milliseconds means the venue changed units.
    assert_error_mentions(x, &mutate(bbo, "1796826496641", "1796826496"), "epoch ms");
    assert_error_mentions(x, &mutate(sells, "1796826540004", "1796826540"), "epoch ms");
    assert_error_mentions(x, &mutate(bbo, "BTC-USD", "NOPE-USD"), "NOPE-USD");

    // A bad entry anywhere in a trade batch rejects the whole frame without partial events.
    let third = r#""i":2130671054501187587,"m":"BTC-USD","S":"SELL""#;
    assert_error_mentions(
        x,
        &mutate(
            sells,
            third,
            r#""i":2130671054501187587,"m":"BTC-USD","S":"HOLD""#,
        ),
        "HOLD",
    );
    assert_error_mentions(
        x,
        &mutate(sells, r#""tT":"TRADE""#, r#""tT":"FUNDING""#),
        "FUNDING",
    );
    assert_error_mentions(
        x,
        &mutate(sells, r#""q":"0.00014""#, r#""q":"""#),
        "invalid",
    );
    assert_error_mentions(x, r#"{"data":[],"ts":1796826540011,"seq":2}"#, "no trades");
    assert_error_mentions(x, &sells[..sells.len() / 2], "envelope");

    // Without the per-connection `seq` the connect replay cannot be told from live trades.
    assert_error_mentions(x, &mutate(sells, r#","seq":2"#, ""), "missing seq");
    assert_error_mentions(x, &mutate(sells, r#""seq":2"#, r#""seq":0"#), "seq 0");
    // Book frames still need the envelope `ts`: it is their only exchange time.
    assert_error_mentions(x, &mutate(bbo, r#","ts":1796826496641"#, ""), "missing ts");
    assert_error_mentions(x, &mutate(sells, "2130671054501187587", "0"), "id 0");
    // 13 digits, but `* 1e6` overflows i64: an error, not a panic or a negative timestamp.
    assert_error_mentions(
        x,
        &mutate(bbo, "1796826496641", "9500000000000"),
        "epoch ms",
    );
    assert_error_mentions(
        x,
        &mutate(sells, "1796826540004", "9500000000000"),
        "epoch ms",
    );
}

#[test]
fn extended_rejects_zero_or_negative_prices_and_sizes() {
    let x = &ExtendedAdapter::default();
    let bbo = fixture!("extended/bbo_btc_conn_a.json");
    let sells = fixture!("extended/trades_btc_live_sells.json");
    for (from, to) in [
        (r#""p":"49578""#, r#""p":"0""#),
        (r#""q":"1.34868""#, r#""q":"0""#),
        (r#""p":"49579""#, r#""p":"-49579""#),
        (r#""q":"0.05321""#, r#""q":"-0.05321""#),
    ] {
        assert_error_mentions(x, &mutate(bbo, from, to), "non-positive");
    }
    // The bad print is the last of three, so the whole batch must be rejected.
    for (from, to) in [
        (r#""p":"49528""#, r#""p":"0""#),
        (r#""q":"0.00014""#, r#""q":"-0.00014""#),
    ] {
        assert_error_mentions(x, &mutate(sells, from, to), "non-positive");
    }
}
