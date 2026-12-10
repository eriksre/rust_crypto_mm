//! SIGNAL_ONLY external feeds (Upbit, Bithumb, Swissquote), the racer's HTTP poll transport,
//! and Aevo's one-sided book handling. Frames are live captures from Squad 4
//! (`research/cex/raw/squad4/track1_krw_jpy.json`) and a 2026-12-10 Swissquote response
//! (`tests/fixtures/swissquote/xau_usd.json`). The poll transport runs against a local HTTP
//! server; nothing here touches the network.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use mm_core::{
    EventTimings, FeedStatusKind, MarketEvent, MonotonicClock, NormalizedEvent, Side,
    SymbolRegistry, VenueId, parse_fixed_e8,
};
use mm_ingest::venues::{AevoAdapter, BithumbSpotAdapter, SwissquoteEcnAdapter, UpbitSpotAdapter};
use mm_ingest::{MultiConnRacer, ParseOutcome, RacerConfig, VenueAdapter, adapter_for_venue};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

const SWISSQUOTE_XAU: &str = include_str!("fixtures/swissquote/xau_usd.json");

fn e8(s: &str) -> i64 {
    parse_fixed_e8(s.as_bytes()).expect("valid fixed-point literal")
}

fn registry(symbols: &[&str]) -> SymbolRegistry {
    SymbolRegistry::from_symbols(symbols).expect("valid symbols")
}

fn parse(
    adapter: &dyn VenueAdapter,
    reg: &SymbolRegistry,
    frame: &str,
) -> (ParseOutcome, Vec<NormalizedEvent>) {
    let mut out = Vec::new();
    let outcome = adapter.parse_frame(
        frame.as_bytes(),
        reg,
        EventTimings::from_wire(1, 0, 0),
        &mut out,
    );
    (outcome, out)
}

fn assert_error(outcome: &ParseOutcome, needle: &str) {
    match outcome {
        ParseOutcome::Error(msg) => assert!(msg.contains(needle), "{msg:?} lacks {needle:?}"),
        other => panic!("expected an error mentioning {needle:?}, got {other:?}"),
    }
}

#[test]
fn signal_only_venues_are_wired_and_flagged() {
    for venue in [
        VenueId::UpbitSpot,
        VenueId::BithumbSpot,
        VenueId::SwissquoteEcn,
    ] {
        assert!(venue.is_signal_only(), "{venue}");
        assert_eq!(adapter_for_venue(venue).expect("adapter").venue_id(), venue);
        assert_eq!(venue.as_str().parse::<VenueId>(), Ok(venue));
    }
    assert!(!VenueId::BinanceFutures.is_signal_only());
}

// --------------------------------------------------------------------------------- Upbit format

/// Upbit `orderbook` (first unit verbatim from the capture; the second shows only the top is read).
const UPBIT_BOOK: &str = r#"{"type":"orderbook","code":"KRW-BTC","timestamp":1796826431002,"total_ask_size":2.34443764,"total_bid_size":4.56971224,"orderbook_units":[{"ask_price":66599000,"bid_price":66580000,"ask_size":0.02690121,"bid_size":0.00090116},{"ask_price":66600000,"bid_price":66570000,"ask_size":0.5,"bid_size":0.7}],"stream_type":"REALTIME","level":0}"#;
const UPBIT_TRADE_SNAPSHOT: &str = r#"{"type":"trade","code":"KRW-BTC","timestamp":1796826426760,"trade_date":"2026-12-09","trade_time":"14:27:06","trade_timestamp":1796826426714,"trade_price":66553000.00000000,"trade_volume":0.00506559,"ask_bid":"ASK","prev_closing_price":63791000.00000000,"change":"RISE","change_price":2762000.00000000,"sequential_id":17968264267140005,"best_ask_price":66599000,"best_ask_size":0.02690121,"best_bid_price":66553000,"best_bid_size":0.05347307,"stream_type":"SNAPSHOT"}"#;

#[test]
fn upbit_subscribes_quote_base_codes_in_one_frame() {
    let subs =
        UpbitSpotAdapter.subscribe_messages(&["BTC-KRW".to_string(), "ETH-USDT".to_string()]);
    assert_eq!(subs.len(), 1);
    assert!(
        subs[0].contains(r#"{"type":"trade","codes":["KRW-BTC","USDT-ETH"]}"#),
        "{}",
        subs[0]
    );
    assert!(
        subs[0].contains(r#"{"type":"orderbook","codes":["KRW-BTC.5","USDT-ETH.5"]}"#),
        "{}",
        subs[0]
    );
    assert_eq!(
        UpbitSpotAdapter.ws_urls(&[]),
        vec!["wss://api.upbit.com/websocket/v1".to_string()]
    );
}

#[test]
fn upbit_orderbook_top_becomes_bbo_on_the_krw_symbol() {
    let reg = registry(&["BTC-KRW"]);
    let (outcome, out) = parse(&UpbitSpotAdapter, &reg, UPBIT_BOOK);
    assert_eq!(outcome, ParseOutcome::Events(1));
    assert_eq!(out[0].venue, VenueId::UpbitSpot);
    assert_eq!(out[0].symbol, reg.get("BTC-KRW").unwrap());
    assert_eq!(out[0].timings.exchange_ts_ns, 1_796_826_431_002_000_000);
    assert_eq!(
        out[0].payload,
        MarketEvent::Bbo {
            bid_px: e8("66580000"),
            bid_qty: e8("0.00090116"),
            ask_px: e8("66599000"),
            ask_qty: e8("0.02690121"),
        }
    );
}

#[test]
fn upbit_krw_prices_never_land_on_a_usdt_symbol() {
    // Only BTC-USDT registered: a KRW-BTC frame is an unknown market, not BTC-USDT.
    let reg = registry(&["BTC-USDT"]);
    assert_error(
        &parse(&UpbitSpotAdapter, &reg, UPBIT_BOOK).0,
        "unknown upbit-spot market code 'KRW-BTC'",
    );
}

#[test]
fn upbit_live_trades_carry_aggressor_and_id_while_the_subscribe_snapshot_trade_is_history() {
    let reg = registry(&["BTC-KRW"]);
    let (outcome, out) = parse(&UpbitSpotAdapter, &reg, UPBIT_TRADE_SNAPSHOT);
    assert_eq!(outcome, ParseOutcome::Control);
    assert!(out.is_empty());

    let live =
        UPBIT_TRADE_SNAPSHOT.replace(r#""stream_type":"SNAPSHOT""#, r#""stream_type":"REALTIME""#);
    let (outcome, out) = parse(&UpbitSpotAdapter, &reg, &live);
    assert_eq!(outcome, ParseOutcome::Events(1));
    assert_eq!(
        out[0].seq, 0,
        "sparse sequential_id is a trade id, not a sequence"
    );
    assert_eq!(out[0].timings.exchange_ts_ns, 1_796_826_426_714_000_000);
    assert_eq!(
        out[0].payload,
        MarketEvent::Trade {
            price: e8("66553000"),
            qty: e8("0.00506559"),
            // Printed at the best bid with ask_bid ASK: a sell hit the bid.
            aggressor_side: Side::Ask,
            trade_id: 17_968_264_267_140_005,
        }
    );
}

#[test]
fn upbit_control_and_error_frames() {
    let reg = registry(&["BTC-KRW"]);
    assert_eq!(
        parse(&UpbitSpotAdapter, &reg, r#"{"status":"UP"}"#).0,
        ParseOutcome::Control
    );
    assert_error(
        &parse(
            &UpbitSpotAdapter,
            &reg,
            r#"{"error":{"name":"INVALID_PARAM","message":"bad codes"}}"#,
        )
        .0,
        "INVALID_PARAM",
    );
    // Missing or non-positive top-of-book values are errors, never zeros.
    let no_bid = UPBIT_BOOK.replacen(r#""bid_price":66580000,"#, "", 1);
    assert_error(
        &parse(&UpbitSpotAdapter, &reg, &no_bid).0,
        "invalid upbit-spot orderbook",
    );
    let crossed = UPBIT_BOOK.replacen(r#""bid_price":66580000"#, r#""bid_price":66600000"#, 1);
    assert_error(&parse(&UpbitSpotAdapter, &reg, &crossed).0, "crossed");
    let seconds = UPBIT_BOOK.replace("1796826431002", "1796826431");
    assert_error(
        &parse(&UpbitSpotAdapter, &reg, &seconds).0,
        "not epoch ms or µs",
    );
}

#[test]
fn bithumb_microsecond_orderbook_and_millisecond_trades_on_one_socket_share_a_clock() {
    let reg = registry(&["DOGE-KRW", "TRUST-KRW"]);
    let book = r#"{"type":"orderbook","code":"KRW-DOGE","total_ask_size":892376.8859,"total_bid_size":1187289.4854,"level":1,"timestamp":1796826431730158,"stream_type":"SNAPSHOT","orderbook_units":[{"ask_price":66.6,"bid_price":66.54,"ask_size":1501.5015,"bid_size":3393.9721}]}"#;
    let (outcome, out) = parse(&BithumbSpotAdapter, &reg, book);
    assert_eq!(outcome, ParseOutcome::Events(1));
    assert_eq!(out[0].venue, VenueId::BithumbSpot);
    assert_eq!(out[0].timings.exchange_ts_ns, 1_796_826_431_730_158_000);
    assert_eq!(
        out[0].payload,
        MarketEvent::Bbo {
            bid_px: e8("66.54"),
            bid_qty: e8("3393.9721"),
            ask_px: e8("66.6"),
            ask_qty: e8("1501.5015"),
        }
    );

    let trade = r#"{"type":"trade","code":"KRW-TRUST","trade_price":105,"trade_volume":3006.4,"ask_bid":"ASK","prev_closing_price":90.63,"change":"RISE","change_price":14.37,"trade_date":"2026-12-09","trade_time":"23:27:05","trade_timestamp":1796826425363,"sequential_id":1304530058341572512,"timestamp":1796826425403,"stream_type":"REALTIME"}"#;
    let (outcome, out) = parse(&BithumbSpotAdapter, &reg, trade);
    assert_eq!(outcome, ParseOutcome::Events(1));
    assert_eq!(out[0].timings.exchange_ts_ns, 1_796_826_425_363_000_000);
    assert!(matches!(
        out[0].payload,
        MarketEvent::Trade {
            aggressor_side: Side::Ask,
            trade_id: 1_304_530_058_341_572_512,
            ..
        }
    ));
    assert_eq!(
        BithumbSpotAdapter.ws_urls(&[]),
        vec!["wss://ws-api.bithumb.com/websocket/v1".to_string()]
    );
}

// ----------------------------------------------------------------------------------- Swissquote

const XAU_URL: &str =
    "https://forex-data-feed.swissquote.com/public-quotes/bboquotes/instrument/XAU/USD";

fn parse_poll(reg: &SymbolRegistry, url: &str, body: &str) -> (ParseOutcome, Vec<NormalizedEvent>) {
    let mut out = Vec::new();
    let outcome = SwissquoteEcnAdapter.parse_poll_response(
        url,
        body.as_bytes(),
        reg,
        EventTimings::from_wire(1, 0, 0),
        &mut out,
    );
    (outcome, out)
}

#[test]
fn swissquote_polls_one_url_per_instrument() {
    let urls = SwissquoteEcnAdapter.ws_urls(&["XAU-USD".to_string(), "USD-JPY".to_string()]);
    assert_eq!(
        urls,
        vec![XAU_URL.to_string(), XAU_URL.replace("XAU/USD", "USD/JPY")]
    );
    assert!(SwissquoteEcnAdapter.http_poll_interval().is_some());
}

#[test]
fn swissquote_quote_is_the_tightest_profile_of_the_newest_platform_with_unknown_size() {
    let reg = registry(&["XAU-USD"]);
    let (outcome, out) = parse_poll(&reg, XAU_URL, SWISSQUOTE_XAU);
    assert_eq!(outcome, ParseOutcome::Events(1));
    assert_eq!(out[0].venue, VenueId::SwissquoteEcn);
    assert_eq!(out[0].symbol, reg.get("XAU-USD").unwrap());
    assert_eq!(out[0].timings.exchange_ts_ns, 1_796_866_054_383_000_000);
    assert_eq!(
        out[0].payload,
        MarketEvent::Bbo {
            bid_px: e8("3784.763"),
            bid_qty: 0,
            ask_px: e8("3785.267"),
            ask_qty: 0,
        }
    );
}

#[test]
fn swissquote_unknown_instruments_and_broken_quotes_fail_loudly() {
    let reg = registry(&["XAU-USD", "NOPE-USD"]);
    assert_error(
        &parse_poll(&reg, &XAU_URL.replace("XAU", "NOPE"), "[]").0,
        "no quotes for 'NOPE-USD'",
    );
    // Corrupt a profile of the platform the quote is taken from (all share one `ts`; the
    // last newest entry wins).
    assert_eq!(SWISSQUOTE_XAU.matches(r#""bid":3784.686"#).count(), 1);
    let crossed = SWISSQUOTE_XAU.replacen(r#""bid":3784.686"#, r#""bid":3786.0"#, 1);
    assert_error(&parse_poll(&reg, XAU_URL, &crossed).0, "not a valid quote");
    // A body never names its instrument, so a bare frame cannot be attributed.
    assert_error(
        &parse(&SwissquoteEcnAdapter, &reg, SWISSQUOTE_XAU).0,
        "needs the URL",
    );
}

/// Serves `body` (HTTP 200) to every request on a local port, counting requests.
async fn serve_http(body: &'static str) -> (SocketAddr, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let hits = Arc::new(AtomicUsize::new(0));
    let counter = hits.clone();
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            let counter = counter.clone();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 4096];
                let mut read = 0;
                while !buf[..read].windows(4).any(|w| w == b"\r\n\r\n") {
                    match stream.read(&mut buf[read..]).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => read += n,
                    }
                }
                counter.fetch_add(1, Ordering::SeqCst);
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            });
        }
    });
    (addr, hits)
}

/// Swissquote's parser behind a local URL with the same `/instrument/XAU/USD` path.
struct LocalSwissquote {
    url: String,
}

impl VenueAdapter for LocalSwissquote {
    fn venue_id(&self) -> VenueId {
        VenueId::SwissquoteEcn
    }
    fn ws_urls(&self, _symbols: &[String]) -> Vec<String> {
        vec![self.url.clone()]
    }
    fn subscribe_messages(&self, _symbols: &[String]) -> Vec<String> {
        Vec::new()
    }
    fn http_poll_interval(&self) -> Option<Duration> {
        Some(Duration::from_millis(40))
    }
    fn parse_poll_response(
        &self,
        url: &str,
        body: &[u8],
        registry: &SymbolRegistry,
        timings: EventTimings,
        out: &mut Vec<NormalizedEvent>,
    ) -> ParseOutcome {
        SwissquoteEcnAdapter.parse_poll_response(url, body, registry, timings, out)
    }
    fn parse_frame(
        &self,
        bytes: &[u8],
        registry: &SymbolRegistry,
        timings: EventTimings,
        out: &mut Vec<NormalizedEvent>,
    ) -> ParseOutcome {
        SwissquoteEcnAdapter.parse_frame(bytes, registry, timings, out)
    }
}

#[tokio::test]
async fn racer_polls_rest_quotes_on_every_connection_and_forwards_each_quote_once() {
    let (addr, hits) = serve_http(SWISSQUOTE_XAU).await;
    let adapter: Arc<dyn VenueAdapter> = Arc::new(LocalSwissquote {
        url: format!("http://{addr}/public-quotes/bboquotes/instrument/XAU/USD"),
    });
    let reg = Arc::new(registry(&["XAU-USD"]));
    let cfg = RacerConfig {
        conns_per_venue: 2,
        shard_churn: None,
        ..RacerConfig::default()
    };
    let racer = MultiConnRacer::new(
        cfg,
        MonotonicClock::new(),
        reg.clone(),
        vec!["XAU-USD".to_string()],
        vec![adapter],
    )
    .expect("racer config");
    let (mut rx, handle) = racer.start();

    // Let both connections poll the (unchanging) quote several times.
    tokio::time::sleep(Duration::from_millis(400)).await;
    let stats = handle.shutdown().await;
    let mut connected = 0;
    let mut bbos = Vec::new();
    while let Ok(ev) = rx.try_recv() {
        match ev.payload {
            MarketEvent::FeedStatus {
                status: FeedStatusKind::Connected,
                ..
            } => connected += 1,
            MarketEvent::Bbo { .. } => bbos.push(ev),
            _ => {}
        }
    }

    assert!(
        hits.load(Ordering::SeqCst) >= 4,
        "both connections keep polling"
    );
    assert_eq!(
        connected, 2,
        "each polling connection reports Connected once"
    );
    // Every poll returned the same quote (same `ts`): it is forwarded once, the rest are
    // duplicates of it.
    assert_eq!(bbos.len(), 1, "{bbos:?}");
    assert_eq!(bbos[0].symbol, reg.get("XAU-USD").unwrap());
    assert_eq!(bbos[0].timings.exchange_ts_ns, 1_796_866_054_383_000_000);
    let s = &stats[&VenueId::SwissquoteEcn];
    assert_eq!(s.parse_errors, 0);
    assert!(s.duplicates_dropped >= 3, "{}", s.duplicates_dropped);
}

// ----------------------------------------------------------------------------------------- Aevo

const AEVO_BBO: &str = r#"{"channel":"book-ticker:DOGE-PERP","data":{"timestamp":"1796826646147052249","tickers":[{"instrument_id":"11969","instrument_name":"DOGE-PERP","instrument_type":"PERPETUAL","bid":{"price":"0.048596","amount":"4120"},"ask":{"price":"0.048621","amount":"2057"}}]}}"#;

#[test]
fn aevo_empty_book_side_is_a_one_sided_quote_not_a_parse_error() {
    let reg = SymbolRegistry::with_defaults();
    for empty_ask in [r#""ask":{"price":"0","amount":"0"}"#, r#""ask":null"#] {
        let frame = AEVO_BBO.replace(r#""ask":{"price":"0.048621","amount":"2057"}"#, empty_ask);
        let (outcome, out) = parse(&AevoAdapter, &reg, &frame);
        assert_eq!(outcome, ParseOutcome::Events(1), "{empty_ask}");
        // The empty side is (0, 0): every consumer reads it as "no two-sided quote", so the
        // last two-sided quote is cleared instead of left standing.
        assert_eq!(
            out[0].payload,
            MarketEvent::Bbo {
                bid_px: e8("0.048596"),
                bid_qty: e8("4120"),
                ask_px: 0,
                ask_qty: 0,
            }
        );
    }
    // Half-empty levels are still malformed.
    let zero_price = AEVO_BBO.replace(r#""price":"0.048621""#, r#""price":"0""#);
    assert_error(&parse(&AevoAdapter, &reg, &zero_price).0, "non-positive");
}

#[test]
fn aevo_fast_path_matches_the_typed_parser_for_reordered_frames() {
    let reg = SymbolRegistry::with_defaults();
    let reordered = r#"{"data":{"tickers":[{"instrument_id":"11969","instrument_name":"DOGE-PERP","instrument_type":"PERPETUAL","bid":{"price":"0.048596","amount":"4120"},"ask":{"price":"0.048621","amount":"2057"}}],"timestamp":"1796826646147052249"},"channel":"book-ticker:DOGE-PERP"}"#;
    let (o1, a) = parse(&AevoAdapter, &reg, AEVO_BBO);
    let (o2, b) = parse(&AevoAdapter, &reg, reordered);
    assert_eq!(o1, ParseOutcome::Events(1));
    assert_eq!(o2, ParseOutcome::Events(1));
    assert_eq!(a, b);
    assert_eq!(a[0].timings.exchange_ts_ns, 1_796_826_646_147_052_249);
}
