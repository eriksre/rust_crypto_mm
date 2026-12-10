//! Opt-in mark/funding, open-interest, volatility-index and liquidation streams on the existing
//! adapters, against wire frames captured live by Squad 4 on 2026-12-09
//! (`research/cex/raw/squad4/track2*_*.json`, `track3_deribit_options.json`). No network.

use mm_core::{
    EventTimings, LiquidationPriceKind, MarketEvent, NormalizedEvent, Side, SymbolRegistry,
    VenueId, parse_fixed_e8,
};
use mm_ingest::venues::{
    BinanceFuturesAdapter, BybitLinearAdapter, DeribitAdapter, ExtendedAdapter, GateFuturesAdapter,
    HyperliquidAdapter, LighterAdapter, OkxSwapAdapter,
};
use mm_ingest::{DedupOutcome, ExtraStreams, PacketDeduplicator, ParseOutcome, VenueAdapter};

fn e8(s: &str) -> i64 {
    parse_fixed_e8(s.as_bytes()).expect("valid fixed-point literal")
}

fn registry(symbols: &[&str]) -> SymbolRegistry {
    SymbolRegistry::from_symbols(symbols).expect("valid symbols")
}

fn parse_on(
    adapter: &dyn VenueAdapter,
    reg: &SymbolRegistry,
    frame: &str,
    conn_id: u8,
    recv_ns: u64,
) -> (ParseOutcome, Vec<NormalizedEvent>) {
    let mut out = Vec::new();
    let outcome = adapter.parse_frame(
        frame.as_bytes(),
        reg,
        EventTimings::from_wire(recv_ns, 0, conn_id),
        &mut out,
    );
    (outcome, out)
}

fn parse(
    adapter: &dyn VenueAdapter,
    reg: &SymbolRegistry,
    frame: &str,
) -> (ParseOutcome, Vec<NormalizedEvent>) {
    parse_on(adapter, reg, frame, 0, 1)
}

fn assert_error(outcome: &ParseOutcome, needle: &str) {
    match outcome {
        ParseOutcome::Error(msg) => assert!(msg.contains(needle), "{msg:?} lacks {needle:?}"),
        other => panic!("expected an error mentioning {needle:?}, got {other:?}"),
    }
}

// ------------------------------------------------------------------------------ Binance (M-002)

#[test]
fn binance_extra_streams_ride_the_market_stream_and_leave_the_bbo_socket_alone() {
    let symbols = vec!["BTC-USDT".to_string(), "ETH-USDT".to_string()];
    let default_urls = BinanceFuturesAdapter::default().ws_urls(&symbols);
    let extra_urls = BinanceFuturesAdapter::new(ExtraStreams::ALL).ws_urls(&symbols);

    // Same two sockets either way; the book socket is byte-identical.
    assert_eq!(default_urls.len(), 2);
    assert_eq!(extra_urls.len(), 2);
    assert_eq!(default_urls[0], extra_urls[0]);
    assert!(extra_urls[0].contains("/public/stream?"));
    assert!(!extra_urls[0].contains("markPrice") && !extra_urls[0].contains("forceOrder"));

    // markPrice and forceOrder only flow on /market/stream; nothing extra unless opted in.
    assert!(!default_urls[1].contains("markPrice") && !default_urls[1].contains("forceOrder"));
    assert!(extra_urls[1].starts_with("wss://fstream.binance.com/market/stream?streams="));
    assert!(extra_urls[1].contains("btcusdt@aggTrade"));
    assert!(extra_urls[1].contains("btcusdt@markPrice@1s"));
    assert!(extra_urls[1].contains("ethusdt@markPrice@1s"));
    assert_eq!(extra_urls[1].matches("!forceOrder@arr").count(), 1);
}

#[test]
fn binance_mark_price_becomes_mark_funding_stamped_with_event_time() {
    let reg = registry(&["BTC-USDT"]);
    let frame = r#"{"stream":"btcusdt@markPrice@1s","data":{"e":"markPriceUpdate","E":1796826553000,"s":"BTCUSDT","p":"49564.40000000","ap":"49564.40000000","P":"49594.41931379","i":"49581.66369565","r":"0.00003679","T":1796832000000,"st":1}}"#;
    let (outcome, out) = parse(&BinanceFuturesAdapter::default(), &reg, frame);
    assert_eq!(outcome, ParseOutcome::Events(1));
    assert_eq!(out[0].symbol, reg.get("BTC-USDT").unwrap());
    assert_eq!(out[0].timings.exchange_ts_ns, 1_796_826_553_000_000_000);
    assert_eq!(
        out[0].payload,
        MarketEvent::MarkFunding {
            mark_px: e8("49564.4"),
            index_px: e8("49581.66369565"),
            funding_rate_e8: 3_679, // 0.00003679 of notional per 8h
            next_funding_ts_ns: 1_796_832_000_000_000_000,
        }
    );
}

#[test]
fn binance_force_orders_become_fill_priced_liquidations_for_registered_symbols_only() {
    let reg = registry(&["STRK-USDT"]);
    let strk = r#"{"stream":"!forceOrder@arr","data":{"e":"forceOrder","E":1796826565196,"o":{"s":"STRKUSDT","S":"SELL","o":"LIMIT","f":"IOC","q":"119.7","p":"0.0432300","ap":"0.0436500","X":"FILLED","l":"119.7","z":"119.7","T":1796826564187,"ps":"STRKUSDT","st":1}}}"#;
    let (outcome, out) = parse(&BinanceFuturesAdapter::default(), &reg, strk);
    assert_eq!(outcome, ParseOutcome::Events(1));
    assert_eq!(out[0].timings.exchange_ts_ns, 1_796_826_564_187_000_000);
    assert_eq!(
        out[0].payload,
        MarketEvent::Liquidation {
            side: Side::Ask, // forced SELL closes a long
            price: e8("0.04365"),
            price_kind: LiquidationPriceKind::Fill,
            qty: e8("119.7"),
            trade_id: None,
        }
    );

    // The all-market stream also carries symbols nobody asked for: filtered, not an error.
    let tria = r#"{"stream":"!forceOrder@arr","data":{"e":"forceOrder","E":1796826571179,"o":{"s":"TRIAUSDT","S":"SELL","o":"LIMIT","f":"IOC","q":"53011","p":"0.0023860","ap":"0.0024089","X":"FILLED","l":"3256","z":"53011","T":1796826570173,"ps":"TRIAUSDT","st":1}}}"#;
    let (outcome, out) = parse(&BinanceFuturesAdapter::default(), &reg, tria);
    assert_eq!(outcome, ParseOutcome::Control);
    assert!(out.is_empty());

    // An unfilled forced order has no fill price to report.
    let unfilled = strk.replace(r#""ap":"0.0436500""#, r#""ap":"0""#);
    assert_error(
        &parse(&BinanceFuturesAdapter::default(), &reg, &unfilled).0,
        "ap=0",
    );
}

// ---------------------------------------------------------------------------------------- Bybit

const BYBIT_TICKER_SNAPSHOT: &str = r#"{"topic":"tickers.BTCUSDT","type":"snapshot","data":{"symbol":"BTCUSDT","tickDirection":"ZeroPlusTick","price24hPcnt":"0.043839","lastPrice":"49600.00","prevPrice24h":"47516.90","highPrice24h":"49890.00","lowPrice24h":"46165.60","prevPrice1h":"49671.40","markPrice":"49600.61","indexPrice":"49626.12","openInterest":"70402.856","openInterestValue":"3492024603.34","turnover24h":"5808793664.1833","volume24h":"121413.2300","fundingIntervalHour":"8","fundingCap":"0.00333","singleOpenInterest":"35201.428","singleOpenInterestValue":"1746012301.67","nextFundingTime":"1796832000000","fundingRate":"0.00002857","bid1Price":"49599.90","bid1Size":"2.360","ask1Price":"49600.00","ask1Size":"1.934","preOpenPrice":"","preQty":"","curPreListingPhase":""},"cs":867042085572,"ts":1796826493459}"#;
/// Live delta that only moved last price, volume and the touch.
const BYBIT_TICKER_DELTA_UNTRACKED: &str = r#"{"topic":"tickers.BTCUSDT","type":"delta","data":{"symbol":"BTCUSDT","tickDirection":"MinusTick","price24hPcnt":"0.043837","lastPrice":"49599.90","turnover24h":"5808794755.3811","volume24h":"121413.2520","bid1Price":"49599.90","bid1Size":"0.672","ask1Price":"49600.00","ask1Size":"3.343"},"cs":867042086190,"ts":1796826493559}"#;
/// Live delta that moved the index price.
const BYBIT_TICKER_DELTA_INDEX: &str = r#"{"topic":"tickers.BTCUSDT","type":"delta","data":{"symbol":"BTCUSDT","tickDirection":"ZeroMinusTick","indexPrice":"49626.43","turnover24h":"5808796689.7772","volume24h":"121413.2910","bid1Price":"49599.90","bid1Size":"1.723","ask1Price":"49600.00","ask1Size":"2.127"},"cs":867042086523,"ts":1796826493659}"#;

#[test]
fn bybit_extra_topics_subscribe_per_symbol_so_one_bad_symbol_cannot_kill_the_bbo_feed() {
    let symbols = vec!["BTC-USDT".to_string(), "PEPE-USDT".to_string()];
    let plain = BybitLinearAdapter::default().subscribe_messages(&symbols);
    assert_eq!(plain.len(), 1);
    assert!(!plain[0].contains("tickers") && !plain[0].contains("allLiquidation"));

    let extra = BybitLinearAdapter::new(ExtraStreams::ALL).subscribe_messages(&symbols);
    // The BBO/trade frame is unchanged; each symbol's extra topics travel alone.
    assert_eq!(extra[0], plain[0]);
    assert_eq!(extra.len(), 3);
    assert!(extra[1].contains("tickers.BTCUSDT") && extra[1].contains("allLiquidation.BTCUSDT"));
    assert!(extra[2].contains("allLiquidation.PEPEUSDT") && !extra[2].contains("BTCUSDT"));
}

#[test]
fn bybit_ticker_snapshot_and_deltas_merge_into_mark_funding_per_connection() {
    let reg = registry(&["BTC-USDT"]);
    let bybit = BybitLinearAdapter::new(ExtraStreams::ALL);

    let (outcome, out) = parse_on(&bybit, &reg, BYBIT_TICKER_SNAPSHOT, 0, 1);
    assert_eq!(outcome, ParseOutcome::Events(2));
    let snapshot_mf = MarketEvent::MarkFunding {
        mark_px: e8("49600.61"),
        index_px: e8("49626.12"),
        funding_rate_e8: 2_857,
        next_funding_ts_ns: 1_796_832_000_000_000_000,
    };
    assert_eq!(out[0].payload, snapshot_mf);
    assert_eq!(out[0].timings.exchange_ts_ns, 1_796_826_493_459_000_000);
    assert_eq!(
        out[1].payload,
        MarketEvent::OpenInterest {
            open_interest: e8("70402.856")
        }
    );

    // A delta that moved nothing tracked emits nothing.
    let (outcome, out) = parse_on(&bybit, &reg, BYBIT_TICKER_DELTA_UNTRACKED, 0, 2);
    assert_eq!(outcome, ParseOutcome::Control);
    assert!(out.is_empty());

    // An index move is completed with the snapshot's mark/funding from the same connection.
    let (outcome, out) = parse_on(&bybit, &reg, BYBIT_TICKER_DELTA_INDEX, 0, 3);
    assert_eq!(outcome, ParseOutcome::Events(1));
    assert_eq!(
        out[0].payload,
        MarketEvent::MarkFunding {
            mark_px: e8("49600.61"),
            index_px: e8("49626.43"),
            funding_rate_e8: 2_857,
            next_funding_ts_ns: 1_796_832_000_000_000_000,
        }
    );
    assert_eq!(out[0].timings.exchange_ts_ns, 1_796_826_493_659_000_000);

    // Another socket never saw a snapshot: its delta cannot borrow conn 0's state.
    let (outcome, out) = parse_on(&bybit, &reg, BYBIT_TICKER_DELTA_INDEX, 1, 4);
    assert_eq!(outcome, ParseOutcome::Control);
    assert!(out.is_empty());

    // After conn 0 disconnects, its old state is gone too.
    bybit.on_disconnect(0);
    let (outcome, _) = parse_on(&bybit, &reg, BYBIT_TICKER_DELTA_INDEX, 0, 5);
    assert_eq!(outcome, ParseOutcome::Control);
}

#[test]
fn bybit_racing_sockets_deliver_one_mark_funding_per_ticker_update() {
    let reg = registry(&["BTC-USDT"]);
    let bybit = BybitLinearAdapter::new(ExtraStreams::ALL);
    let mut dedup = PacketDeduplicator::default();
    let (_, a) = parse_on(&bybit, &reg, BYBIT_TICKER_SNAPSHOT, 0, 1_000);
    let (_, b) = parse_on(&bybit, &reg, BYBIT_TICKER_SNAPSHOT, 1, 1_700);
    assert_eq!(
        dedup.check_and_record(&a[0]),
        DedupOutcome::Accept { seq_gap: None }
    );
    assert_eq!(
        dedup.check_and_record(&b[0]),
        DedupOutcome::Duplicate {
            winner_conn_id: 0,
            latency_saved_ns: 700
        }
    );
}

#[test]
fn bybit_all_liquidation_reports_position_side_as_the_opposite_forced_order() {
    let reg = registry(&["BTC-USDT"]);
    let frame = r#"{"topic":"allLiquidation.BTCUSDT","type":"snapshot","ts":1796826644757,"data":[{"T":1796826644281,"s":"BTCUSDT","S":"Sell","v":"0.003","p":"49934.60"},{"T":1796826644704,"s":"BTCUSDT","S":"Buy","v":"0.001","p":"49934.40"}]}"#;
    let (outcome, out) = parse(&BybitLinearAdapter::new(ExtraStreams::ALL), &reg, frame);
    assert_eq!(outcome, ParseOutcome::Events(2));
    // `S: Sell` = a short was liquidated = forced buy.
    assert_eq!(
        out[0].payload,
        MarketEvent::Liquidation {
            side: Side::Bid,
            price: e8("49934.6"),
            price_kind: LiquidationPriceKind::Bankruptcy,
            qty: e8("0.003"),
            trade_id: None,
        }
    );
    assert_eq!(out[0].timings.exchange_ts_ns, 1_796_826_644_281_000_000);
    // `S: Buy` = a long was liquidated = forced sell.
    assert!(matches!(
        out[1].payload,
        MarketEvent::Liquidation {
            side: Side::Ask,
            ..
        }
    ));
}

#[test]
fn bybit_state_on_a_connection_id_beyond_the_racer_limit_is_an_error_not_a_panic() {
    let reg = registry(&["BTC-USDT"]);
    let bybit = BybitLinearAdapter::new(ExtraStreams::ALL);
    let (outcome, out) = parse_on(&bybit, &reg, BYBIT_TICKER_SNAPSHOT, 200, 1);
    assert_error(&outcome, "conn_id 200");
    assert!(out.is_empty());
}

// ------------------------------------------------------------------------------------------ OKX

const OKX_MARK: &str = r#"{"arg":{"channel":"mark-price","instId":"BTC-USDT-SWAP"},"data":[{"instId":"BTC-USDT-SWAP","instType":"SWAP","markPx":"49604.8","ts":"1796826493695"}]}"#;
const OKX_INDEX: &str = r#"{"arg":{"channel":"index-tickers","instId":"BTC-USDT"},"data":[{"instId":"BTC-USDT","idxPx":"49628.8","open24h":"47540.5","high24h":"49906.3","low24h":"46201.3","sodUtc0":"47327.8","sodUtc8":"46374","ts":"1796826493604"}]}"#;
const OKX_FUNDING: &str = r#"{"arg":{"channel":"funding-rate","instId":"BTC-USDT-SWAP"},"data":[{"formulaType":"withRate","fundingRate":"0.0000064231445545","fundingTime":"1796832000000","impactValue":"20000.0000000000000000","instId":"BTC-USDT-SWAP","instType":"SWAP","interestRate":"0.0001000000000000","maxFundingRate":"0.00375","method":"current_period","minFundingRate":"-0.00375","nextFundingRate":"","nextFundingTime":"1796860800000","premium":"-0.0004260939102900","prevFundingTime":"1796803200000","settFundingRate":"0.0000073752166779","settState":"settled","ts":"1796826429760"}]}"#;

#[test]
fn okx_subscribes_reference_channels_only_when_opted_in() {
    let symbols = vec!["BTC-USDT".to_string()];
    let plain = OkxSwapAdapter::default()
        .subscribe_messages(&symbols)
        .join("");
    assert!(!plain.contains("mark-price") && !plain.contains("liquidation-orders"));
    let extra = OkxSwapAdapter::new(ExtraStreams::ALL)
        .subscribe_messages(&symbols)
        .join("");
    for needle in [
        r#"{"channel":"mark-price","instId":"BTC-USDT-SWAP"}"#,
        r#"{"channel":"index-tickers","instId":"BTC-USDT"}"#,
        r#"{"channel":"funding-rate","instId":"BTC-USDT-SWAP"}"#,
        r#"{"channel":"open-interest","instId":"BTC-USDT-SWAP"}"#,
        r#"{"channel":"liquidation-orders","instType":"SWAP"}"#,
    ] {
        assert!(extra.contains(needle), "missing {needle}");
    }
}

#[test]
fn okx_mark_index_and_funding_channels_merge_once_all_three_arrive() {
    let reg = registry(&["BTC-USDT"]);
    let okx = OkxSwapAdapter::new(ExtraStreams::ALL);

    assert_eq!(parse(&okx, &reg, OKX_MARK).0, ParseOutcome::Control);
    assert_eq!(parse(&okx, &reg, OKX_INDEX).0, ParseOutcome::Control);
    let (outcome, out) = parse(&okx, &reg, OKX_FUNDING);
    assert_eq!(outcome, ParseOutcome::Events(1));
    assert_eq!(
        out[0].payload,
        MarketEvent::MarkFunding {
            mark_px: e8("49604.8"),
            index_px: e8("49628.8"),
            funding_rate_e8: 642, // 0.0000064231445545 at 1e-8
            next_funding_ts_ns: 1_796_832_000_000_000_000,
        }
    );
    // The funding push is older than the mark/index it completes: the merged state is as of
    // the newest component, so events never step back in time.
    assert_eq!(out[0].timings.exchange_ts_ns, 1_796_826_493_695_000_000);

    let next_mark = OKX_MARK
        .replace("49604.8", "49610.0")
        .replace("1796826493695", "1796826493895");
    let (outcome, out) = parse(&okx, &reg, &next_mark);
    assert_eq!(outcome, ParseOutcome::Events(1));
    assert!(matches!(
        out[0].payload,
        MarketEvent::MarkFunding { mark_px, .. } if mark_px == e8("49610")
    ));

    // A reconnect starts from nothing again.
    okx.on_disconnect(0);
    assert_eq!(parse(&okx, &reg, &next_mark).0, ParseOutcome::Control);
}

#[test]
fn okx_liquidation_orders_carry_the_bankruptcy_price_and_skip_unregistered_swaps() {
    let reg = registry(&["SPCX-USDT"]);
    let okx = OkxSwapAdapter::new(ExtraStreams::ALL);
    let frame = r#"{"arg":{"channel":"liquidation-orders","instType":"SWAP"},"data":[{"details":[{"bkLoss":"0","bkPx":"132.34","ccy":"","posSide":"long","side":"sell","sz":"55.05","ts":"1796826482559"}],"instFamily":"SPCX-USDT","instId":"SPCX-USDT-SWAP","instType":"SWAP","uly":"SPCX-USDT"}]}"#;
    let (outcome, out) = parse(&okx, &reg, frame);
    assert_eq!(outcome, ParseOutcome::Events(1));
    assert_eq!(out[0].timings.exchange_ts_ns, 1_796_826_482_559_000_000);
    assert_eq!(
        out[0].payload,
        MarketEvent::Liquidation {
            side: Side::Ask,
            price: e8("132.34"),
            price_kind: LiquidationPriceKind::Bankruptcy,
            qty: e8("55.05"),
            trade_id: None,
        }
    );

    let other = r#"{"arg":{"channel":"liquidation-orders","instType":"SWAP"},"data":[{"details":[{"bkLoss":"0","bkPx":"88.11","ccy":"","posSide":"short","side":"buy","sz":"11.101","ts":"1796826488244"}],"instFamily":"SNDK-USDT","instId":"SNDK-USDT-SWAP","instType":"SWAP","uly":"SNDK-USDT"}]}"#;
    assert_eq!(parse(&okx, &reg, other).0, ParseOutcome::Control);
}

#[test]
fn okx_open_interest_is_emitted_in_contracts() {
    let reg = registry(&["BTC-USDT"]);
    let frame = r#"{"arg":{"channel":"open-interest","instId":"BTC-USDT-SWAP"},"data":[{"instId":"BTC-USDT-SWAP","instType":"SWAP","oi":"3246560.50000001148","oiCcy":"32465.6050000001148","oiUsd":"1609888187.937505692645","ts":"1796826490013"}]}"#;
    let (outcome, out) = parse(&OkxSwapAdapter::new(ExtraStreams::ALL), &reg, frame);
    assert_eq!(outcome, ParseOutcome::Events(1));
    assert_eq!(
        out[0].payload,
        MarketEvent::OpenInterest {
            open_interest: e8("3246560.50000001")
        }
    );
}

// ----------------------------------------------------------------------------------------- Gate

#[test]
fn gate_tickers_carry_mark_index_funding_next_settlement_and_open_interest() {
    let reg = registry(&["BTC-USDT"]);
    let gate = GateFuturesAdapter::new(ExtraStreams::ALL);
    assert!(
        gate.subscribe_messages(&["BTC-USDT".to_string()])
            .iter()
            .any(|m| m.contains("futures.tickers"))
    );
    assert!(
        !GateFuturesAdapter::default()
            .subscribe_messages(&["BTC-USDT".to_string()])
            .iter()
            .any(|m| m.contains("futures.tickers"))
    );

    let frame = r#"{"time":1796826494,"time_ms":1796826494725,"channel":"futures.tickers","event":"update","result":[{"contract":"BTC_USDT","last":"49609.8","change_percentage":"4.3558","total_size":"714688994","volume_24h":"741940389","volume_24h_base":"74194.0389","volume_24h_quote":"3680751434","volume_24h_settle":"3680751434","mark_price":"49606.5","funding_rate":"-0.0000041","funding_rate_indicative":"-0.0000041","funding_interval":28800,"funding_offset":0,"funding_next_apply":1796832000,"index_price":"49622.59","quanto_base_rate":"","low_24h":"46183.0","high_24h":"49888.0","price_type":"last","change_from":"24h","change_price":"2070.7","t":1796826494506}]}"#;
    let (outcome, out) = parse(&gate, &reg, frame);
    assert_eq!(outcome, ParseOutcome::Events(2));
    assert_eq!(out[0].timings.exchange_ts_ns, 1_796_826_494_506_000_000);
    assert_eq!(
        out[0].payload,
        MarketEvent::MarkFunding {
            mark_px: e8("49606.5"),
            index_px: e8("49622.59"),
            funding_rate_e8: -410,
            next_funding_ts_ns: 1_796_832_000_000_000_000,
        }
    );
    assert_eq!(
        out[1].payload,
        MarketEvent::OpenInterest {
            open_interest: 71_468_899_400_000_000
        }
    );
}

// ---------------------------------------------------------------------------------- Hyperliquid

const HL_CTX: &str = r#"{"channel":"activeAssetCtx","data":{"coin":"BTC","ctx":{"funding":"0.0000043996","openInterest":"44963.0715000001","prevDayPx":"47520.0","dayNtlVlm":"3197482365.7047891617","premium":"-0.0003969693","oraclePx":"49626.0","markPx":"49605.0","midPx":"49604.5","impactPxs":["49604.0","49606.3"],"dayBaseVlm":"66915.06459"}}}"#;

#[test]
fn hyperliquid_active_asset_ctx_emits_changes_only_with_unknown_time_left_at_zero() {
    let reg = registry(&["BTC-USDT"]);
    let hl = HyperliquidAdapter::new(ExtraStreams::ALL);
    assert!(
        hl.subscribe_messages(&["BTC-USDT".to_string()])
            .iter()
            .any(|m| m.contains(r#""type":"activeAssetCtx","coin":"BTC""#))
    );

    let (outcome, out) = parse(&hl, &reg, HL_CTX);
    assert_eq!(outcome, ParseOutcome::Events(2));
    assert_eq!(
        out[0].timings.exchange_ts_ns, 0,
        "activeAssetCtx carries no timestamp"
    );
    assert_eq!(
        out[0].payload,
        MarketEvent::MarkFunding {
            mark_px: e8("49605"),
            index_px: e8("49626"), // oracle price
            funding_rate_e8: 440,  // 0.0000043996 per hour at 1e-8
            next_funding_ts_ns: 0,
        }
    );
    assert_eq!(
        out[1].payload,
        MarketEvent::OpenInterest {
            open_interest: e8("44963.0715")
        }
    );

    // The 1 Hz repeat of an unchanged context is not a new event.
    assert_eq!(parse(&hl, &reg, HL_CTX).0, ParseOutcome::Control);
    let moved = HL_CTX.replace(r#""markPx":"49605.0""#, r#""markPx":"49606.0""#);
    let (outcome, out) = parse(&hl, &reg, &moved);
    assert_eq!(outcome, ParseOutcome::Events(1));
    assert!(matches!(out[0].payload, MarketEvent::MarkFunding { .. }));
}

#[test]
fn hyperliquid_fast_path_defers_reordered_and_escaped_frames_to_the_typed_parser() {
    let reg = registry(&["BTC-USDT"]);
    let hl = HyperliquidAdapter::default();
    let canonical = r#"{"channel":"trades","data":[{"coin":"BTC","side":"A","px":"49599.0","sz":"0.00565","time":1796826488918,"hash":"0xf506","tid":1118505303529764,"users":["0xffc0","0x75c3"]}]}"#;
    // `data` before `channel`: the typed parser takes over and yields the same events.
    let reordered = r#"{"data":[{"coin":"BTC","side":"A","px":"49599.0","sz":"0.00565","time":1796826488918,"hash":"0xf506","tid":1118505303529764,"users":["0xffc0","0x75c3"]}],"channel":"trades"}"#;
    // `BT\u0043` is `BTC` with a JSON escape in a field the fast path reads. It hands the frame
    // to the typed parser, whose borrowed fields reject escapes too (as before the fast path):
    // a counted error, never a silently different symbol.
    let escaped = canonical.replace(r#""coin":"BTC""#, "\"coin\":\"BT\\u0043\"");
    assert!(escaped.contains(r#""coin":"BT\u0043""#));
    let (o1, a) = parse(&hl, &reg, canonical);
    let (o2, b) = parse(&hl, &reg, reordered);
    let (o3, c) = parse(&hl, &reg, &escaped);
    assert_eq!(o1, ParseOutcome::Events(1));
    assert_eq!(o2, ParseOutcome::Events(1));
    assert_eq!(a, b);
    assert_error(&o3, "hyperliquid trades");
    assert!(c.is_empty());
    assert_eq!(
        a[0].payload,
        MarketEvent::Trade {
            price: e8("49599"),
            qty: e8("0.00565"),
            aggressor_side: Side::Ask,
            trade_id: 1_118_505_303_529_764,
        }
    );

    // Bad values are reported the same way on either path.
    let bad = canonical.replace(r#""side":"A""#, r#""side":"X""#);
    assert_error(
        &parse(&hl, &reg, &bad).0,
        "unknown hyperliquid trade side 'X'",
    );
}

// --------------------------------------------------------------------------------------- Lighter

fn lighter_with(extra: ExtraStreams) -> LighterAdapter {
    let adapter = LighterAdapter::with_extra_streams(extra);
    let catalog = br#"{"code":200,"order_books":[
        {"symbol":"ETH","market_id":0,"market_type":"perp","status":"active"},
        {"symbol":"BTC","market_id":1,"market_type":"perp","status":"active"}
    ]}"#;
    adapter
        .apply_order_books_catalog(catalog, &["BTC-USDT".to_string(), "ETH-USDT".to_string()])
        .expect("catalog");
    adapter
}

#[test]
fn lighter_market_stats_converts_percent_funding_and_schedules_the_next_hourly_settlement() {
    let reg = registry(&["BTC-USDT", "ETH-USDT"]);
    let lighter = lighter_with(ExtraStreams::ALL);
    let frame = r#"{"channel":"market_stats:0","market_stats":{"symbol":"ETH","market_id":0,"index_price":"1479.95","mark_price":"1479.33","mid_price":"1479.19","best_ask_price":"1479.24","best_bid_price":"1479.13","open_interest":"52875099.866268","open_interest_limit":"72057594037927936.000000","open_interest_usd":"105750199.732536","funding_clamp_small":"0.0500","funding_clamp_big":"4.0000","last_trade_price":"1479.13","current_funding_rate":"0.0012","funding_rate":"0.0012","funding_timestamp":1796824800000,"daily_base_token_volume":175706.8037,"daily_quote_token_volume":251529076.433966,"daily_price_low":1401.82,"daily_price_high":1482.23,"daily_price_change":4.840435710084123,"base_interest_rate":"0.0100","premium":"-0.0310"},"timestamp":1796826493922,"type":"update/market_stats"}"#;
    let (outcome, out) = parse(&lighter, &reg, frame);
    assert_eq!(outcome, ParseOutcome::Events(1));
    assert_eq!(out[0].symbol, reg.get("ETH-USDT").unwrap());
    assert_eq!(out[0].timings.exchange_ts_ns, 1_796_826_493_922_000_000);
    assert_eq!(
        out[0].payload,
        MarketEvent::MarkFunding {
            mark_px: e8("1479.33"),
            index_px: e8("1479.95"),
            // "0.0012" percent per hour = 0.000012 of notional.
            funding_rate_e8: 1_200,
            next_funding_ts_ns: 1_796_828_400_000_000_000,
        }
    );
}

const LIGHTER_LIQ_ENTRY: &str = r#"{"trade_id":43041947314,"trade_id_str":"43041947314","tx_hash":"00000026c7b2","type":"liquidation","market_id":0,"market_symbol":"ETH","market_kind":"perps","size":"0.0541","price":"1472.72","usd_amount":"79.674152","ask_id":281478643439323,"bid_id":562946163197427,"ask_account_id":281474976509475,"bid_account_id":281474976555567,"is_maker_ask":true,"block_height":422286947,"timestamp":1796820555010,"taker_fee":10000,"taker_position_size_before":"-0.0541","taker_entry_quote_before":"76.672143","taker_position_sign_changed":true,"maker_fee":28,"transaction_time":1796820555026839,"taker_allocated_margin_usdc_before":3834175}"#;

#[test]
fn lighter_live_liquidation_fills_stay_on_the_tape_and_also_report_the_liquidation() {
    let reg = registry(&["BTC-USDT", "ETH-USDT"]);
    let frame = format!(
        r#"{{"channel":"trade:0","liquidation_trades":[{LIGHTER_LIQ_ENTRY}],"nonce":30622812167,"trades":[],"type":"update/trade"}}"#
    );

    let (outcome, out) = parse(&lighter_with(ExtraStreams::ALL), &reg, &frame);
    assert_eq!(outcome, ParseOutcome::Events(2));
    assert!(matches!(
        out[0].payload,
        MarketEvent::Trade {
            aggressor_side: Side::Bid,
            trade_id: 43_041_947_314,
            ..
        }
    ));
    // Maker was the ask, so the liquidated taker (a short) was force-bought.
    assert_eq!(
        out[1].payload,
        MarketEvent::Liquidation {
            side: Side::Bid,
            price: e8("1472.72"),
            price_kind: LiquidationPriceKind::Fill,
            qty: e8("0.0541"),
            trade_id: Some(43_041_947_314),
        }
    );

    // Without the opt-in only the trade print is emitted, exactly as before.
    let (outcome, out) = parse(&lighter_with(ExtraStreams::NONE), &reg, &frame);
    assert_eq!(outcome, ParseOutcome::Events(1));
    assert!(matches!(out[0].payload, MarketEvent::Trade { .. }));
}

#[test]
fn lighter_subscribe_snapshot_liquidation_history_is_not_a_new_liquidation() {
    let reg = registry(&["BTC-USDT", "ETH-USDT"]);
    let snapshot = format!(
        r#"{{"channel":"trade:0","liquidation_trades":[{LIGHTER_LIQ_ENTRY}],"nonce":30622812167,"trades":[],"type":"subscribed/trade"}}"#
    );
    let (_, out) = parse(&lighter_with(ExtraStreams::ALL), &reg, &snapshot);
    assert!(
        out.iter()
            .all(|e| !matches!(e.payload, MarketEvent::Liquidation { .. })),
        "{out:?}"
    );
}

#[test]
fn lighter_trade_without_a_taker_side_is_an_error_not_a_guessed_buy() {
    let reg = registry(&["BTC-USDT", "ETH-USDT"]);
    let frame = r#"{"type":"update/trade","channel":"trade:1","trades":[{"trade_id":43040021294,"market_id":1,"market_symbol":"BTC","size":"0.05","price":"46600.6","timestamp":1796744680301}]}"#;
    let (outcome, out) = parse(&lighter_with(ExtraStreams::NONE), &reg, frame);
    assert_error(&outcome, "no taker side");
    assert!(out.is_empty());
}

// --------------------------------------------------------------------------------------- Deribit

#[test]
fn deribit_perp_ticker_and_dvol_ride_the_existing_socket_only_when_opted_in() {
    let symbols = vec!["BTC-USDT".to_string(), "SOL-USDT".to_string()];
    let plain = DeribitAdapter::default()
        .subscribe_messages(&symbols)
        .join("");
    assert!(!plain.contains("ticker.") && !plain.contains("volatility_index"));
    let extra = DeribitAdapter::new(ExtraStreams::ALL)
        .subscribe_messages(&symbols)
        .join("");
    assert!(
        extra.contains("\"quote.BTC-PERPETUAL\"")
            && extra.contains("\"trades.BTC-PERPETUAL.100ms\"")
    );
    assert!(extra.contains("\"ticker.BTC-PERPETUAL.100ms\""));
    assert!(extra.contains("\"ticker.SOL_USDC-PERPETUAL.100ms\""));
    assert!(extra.contains("\"deribit_volatility_index.btc_usd\""));
    // No SOL DVOL exists.
    assert!(!extra.contains("sol_usd"));

    let reg = registry(&["BTC-USDT"]);
    let ticker = r#"{"jsonrpc":"2.0","method":"subscription","params":{"channel":"ticker.BTC-PERPETUAL.100ms","data":{"timestamp":1796826500503,"state":"open","stats":{"high":49888.0,"low":46150.5,"price_change":4.3776,"volume":17695.74199839},"index_price":49612.86,"instrument_name":"BTC-PERPETUAL","last_price":49600.5,"settlement_price":48219.51,"min_price":48870.0,"max_price":50359.0,"open_interest":805353960,"mark_price":49614.35,"interest_value":-0.001140434434844485,"best_ask_price":49605.0,"best_bid_price":49604.5,"current_funding":0.0,"estimated_delivery_price":49612.86,"funding_8h":-1.87e-06,"best_ask_amount":5660.0,"best_bid_amount":15740.0}}}"#;
    let (outcome, out) = parse(&DeribitAdapter::default(), &reg, ticker);
    assert_eq!(outcome, ParseOutcome::Events(2));
    assert_eq!(out[0].timings.exchange_ts_ns, 1_796_826_500_503_000_000);
    assert_eq!(
        out[0].payload,
        MarketEvent::MarkFunding {
            mark_px: e8("49614.35"),
            index_px: e8("49612.86"),
            funding_rate_e8: -187, // scientific notation on the wire
            next_funding_ts_ns: 0,
        }
    );
    assert_eq!(
        out[1].payload,
        MarketEvent::OpenInterest {
            open_interest: e8("805353960")
        }
    );

    let dvol = r#"{"jsonrpc":"2.0","method":"subscription","params":{"channel":"deribit_volatility_index.btc_usd","data":{"timestamp":1796826500048,"index_name":"btc_usd","volatility":75.1}}}"#;
    let (outcome, out) = parse(&DeribitAdapter::default(), &reg, dvol);
    assert_eq!(outcome, ParseOutcome::Events(1));
    assert_eq!(out[0].venue, VenueId::Deribit);
    assert_eq!(out[0].symbol, reg.get("BTC-USDT").unwrap());
    assert_eq!(
        out[0].payload,
        MarketEvent::VolatilityIndex { value: e8("75.1") }
    );

    // An ETH DVOL with no ETH symbol registered is reported, not silently attached elsewhere.
    let eth = dvol.replace("btc_usd", "eth_usd");
    assert_error(
        &parse(&DeribitAdapter::default(), &reg, &eth).0,
        "no registered ETH symbol",
    );
}

// -------------------------------------------------------------------------------------- Extended

#[test]
fn extended_liquidation_prints_also_report_a_liquidation_when_opted_in() {
    let reg = SymbolRegistry::with_defaults();
    let frame = r#"{"data":[{"i":2130671054501187585,"m":"BTC-USD","S":"SELL","tT":"LIQUIDATION","T":1796826540004,"p":"49533","q":"0.00010"}],"ts":1796826540011,"seq":2}"#;
    let (outcome, out) = parse(&ExtendedAdapter::new(ExtraStreams::ALL), &reg, frame);
    assert_eq!(outcome, ParseOutcome::Events(2));
    assert!(matches!(out[0].payload, MarketEvent::Trade { .. }));
    assert_eq!(
        out[1].payload,
        MarketEvent::Liquidation {
            side: Side::Ask,
            price: e8("49533"),
            price_kind: LiquidationPriceKind::Fill,
            qty: e8("0.0001"),
            trade_id: Some(2_130_671_054_501_187_585),
        }
    );
    let (outcome, out) = parse(&ExtendedAdapter::default(), &reg, frame);
    assert_eq!(outcome, ParseOutcome::Events(1));
    assert!(matches!(out[0].payload, MarketEvent::Trade { .. }));
}

// ------------------------------------------- subscribe acks interleaved with the first snapshots

#[test]
fn bybit_extra_topic_ack_after_a_ticker_snapshot_does_not_strand_that_symbol() {
    let reg = registry(&["BTC-USDT", "ETH-USDT"]);
    let bybit = BybitLinearAdapter::new(ExtraStreams::ALL);
    let subs = bybit.subscribe_messages(&["BTC-USDT".to_string(), "ETH-USDT".to_string()]);
    assert!(
        subs[2].contains(r#""req_id":"extra-ETHUSDT""#),
        "{}",
        subs[2]
    );

    assert_eq!(
        parse_on(&bybit, &reg, BYBIT_TICKER_SNAPSHOT, 0, 1).0,
        ParseOutcome::Events(2)
    );
    // ETH's extra-topic ack lands after BTC's ticker snapshot on the same socket (live order).
    let eth_ack = r#"{"success":true,"ret_msg":"","conn_id":"dcbq529m53a39ngl3np0-ltfw","req_id":"extra-ETHUSDT","op":"subscribe"}"#;
    assert_eq!(
        parse_on(&bybit, &reg, eth_ack, 0, 2).0,
        ParseOutcome::Control
    );
    // BTC's next index move still completes from its snapshot.
    let (outcome, out) = parse_on(&bybit, &reg, BYBIT_TICKER_DELTA_INDEX, 0, 3);
    assert_eq!(outcome, ParseOutcome::Events(1));
    assert!(matches!(
        out[0].payload,
        MarketEvent::MarkFunding { index_px, .. } if index_px == e8("49626.43")
    ));
}

#[test]
fn okx_per_channel_subscribe_acks_do_not_reset_merged_mark_funding() {
    let reg = registry(&["BTC-USDT"]);
    let okx = OkxSwapAdapter::new(ExtraStreams::ALL);
    parse(&okx, &reg, OKX_MARK);
    parse(&okx, &reg, OKX_INDEX);
    assert_eq!(parse(&okx, &reg, OKX_FUNDING).0, ParseOutcome::Events(1));
    let late_ack = r#"{"event":"subscribe","arg":{"channel":"open-interest","instId":"BTC-USDT-SWAP"},"connId":"10c505d4"}"#;
    assert_eq!(parse(&okx, &reg, late_ack).0, ParseOutcome::Control);
    let next_mark = OKX_MARK
        .replace("49604.8", "49611.0")
        .replace("1796826493695", "1796826493995");
    let (outcome, out) = parse(&okx, &reg, &next_mark);
    assert_eq!(outcome, ParseOutcome::Events(1));
    assert!(matches!(
        out[0].payload,
        MarketEvent::MarkFunding { mark_px, .. } if mark_px == e8("49611")
    ));
}

#[test]
fn lighter_liquidations_listed_newest_first_are_all_delivered_once() {
    let reg = registry(&["BTC-USDT", "ETH-USDT"]);
    let older = LIGHTER_LIQ_ENTRY
        .replace("43041947314", "43041905242")
        .replace(r#""size":"0.0541""#, r#""size":"0.0041""#)
        .replace(r#""timestamp":1796820555010"#, r#""timestamp":1796819890723"#);
    // Lighter lists liquidation_trades newest first.
    let frame = format!(
        r#"{{"channel":"trade:0","liquidation_trades":[{LIGHTER_LIQ_ENTRY},{older}],"nonce":30622812167,"trades":[],"type":"update/trade"}}"#
    );
    let lighter = lighter_with(ExtraStreams::ALL);
    let mut dedup = PacketDeduplicator::default();
    let (_, conn0) = parse_on(&lighter, &reg, &frame, 0, 1_000);
    let (_, conn1) = parse_on(&lighter, &reg, &frame, 1, 1_500);
    let delivered: Vec<_> = conn0
        .iter()
        .chain(conn1.iter())
        .filter(|ev| matches!(ev.payload, MarketEvent::Liquidation { .. }))
        .filter(|ev| matches!(dedup.check_and_record(ev), DedupOutcome::Accept { .. }))
        .map(|ev| match ev.payload {
            MarketEvent::Liquidation { trade_id, .. } => trade_id,
            _ => unreachable!("filtered to liquidations"),
        })
        .collect();
    assert_eq!(delivered, vec![Some(43_041_947_314), Some(43_041_905_242)]);
}
