//! Behavioral tests for the microscope: synthetic `.mmtick.zst` recordings are written to disk
//! and read back through the same streaming path the CLI uses.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use mm_core::{
    BookLevel, EventTimings, MarketEvent, NormalizedEvent, Side, SymbolId, TickSink, VenueId,
    parse_fixed_e8,
};
use mm_metrics::microscope::{
    ArbCloseReason, EventFilter, EventKind, MicroscopeError, MoveDirection, NS_PER_MS, Recording,
    ScanConfig, StallEnd, TapePayload, TimeWindow, TradeSide, WindowQuery, extract_window,
    scan_anomalies,
};
use mm_recorder::{ArchiveHeader, TickWriter};

/// Recording epoch (wall ns). Test times are written as offsets from it.
const BASE_NS: i64 = 1_800_000_000_000_000_000;
const MONO_BASE_NS: u64 = 5_000_000_000;
const BTC: SymbolId = SymbolId(0);
const ETH: SymbolId = SymbolId(1);

static DIR_SEQ: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let seq = DIR_SEQ.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "mm_microscope_{label}_{}_{seq}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).expect("create temp dir");
        Self(path)
    }

    fn file(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn ms(n: i64) -> i64 {
    n * NS_PER_MS
}

fn at(offset_ns: i64) -> i64 {
    BASE_NS + offset_ns
}

fn e8(s: &str) -> i64 {
    parse_fixed_e8(s.as_bytes()).expect("valid decimal")
}

/// Default timings: exchange 1ms before wire, 2us parse, 0.5us dedup, conn 0.
fn timings(offset_ns: i64) -> EventTimings {
    let mono = MONO_BASE_NS + offset_ns as u64;
    EventTimings {
        exchange_ts_ns: at(offset_ns) - ms(1),
        wire_recv_mono_ns: mono,
        wire_recv_wall_ns: at(offset_ns),
        parsed_mono_ns: mono + 2_000,
        deduped_mono_ns: mono + 2_500,
        winner_conn_id: 0,
    }
}

/// BBO from exact `1e-8` values `[bid_px, bid_qty, ask_px, ask_qty]`.
fn bbo_e8(venue: VenueId, symbol: SymbolId, offset_ns: i64, quote: [i64; 4]) -> NormalizedEvent {
    NormalizedEvent {
        venue,
        symbol,
        seq: 0,
        timings: timings(offset_ns),
        payload: MarketEvent::Bbo {
            bid_px: quote[0],
            bid_qty: quote[1],
            ask_px: quote[2],
            ask_qty: quote[3],
        },
    }
}

fn bbo(venue: VenueId, symbol: SymbolId, offset_ns: i64, quote: [&str; 4]) -> NormalizedEvent {
    bbo_e8(venue, symbol, offset_ns, quote.map(e8))
}

/// BBO with a 0.02 wide spread around `mid` and unit sizes.
fn bbo_mid(venue: VenueId, symbol: SymbolId, offset_ns: i64, mid: &str) -> NormalizedEvent {
    let (m, half, one) = (e8(mid), e8("0.01"), e8("1"));
    bbo_e8(venue, symbol, offset_ns, [m - half, one, m + half, one])
}

fn write_segment(
    path: &Path,
    symbols: &[&str],
    created_offset_ns: i64,
    events: &[NormalizedEvent],
) {
    let header = ArchiveHeader::new(
        at(created_offset_ns),
        symbols.iter().map(|s| s.to_string()).collect(),
    );
    let mut writer = TickWriter::create(path, &header, 1).expect("create segment");
    for ev in events {
        writer.write_event(ev).expect("write event");
    }
    writer.finish().expect("finish segment");
}

fn write_recording(dir: &TempDir, events: &[NormalizedEvent]) -> Recording {
    let path = dir.file("rec.mmtick.zst");
    write_segment(&path, &["BTC-USDT", "ETH-USDT"], 0, events);
    Recording::open(&path).expect("open recording")
}

fn scan_cfg() -> ScanConfig {
    ScanConfig {
        top_k: 20,
        stall_ms: 1_000,
        move_bps: 5.0,
        move_window_ms: 500,
        follow_window_ms: 500,
        max_stale_ms: 2_000,
    }
}

fn btc_only() -> EventFilter {
    EventFilter {
        symbol: Some("BTC-USDT".to_string()),
        ..EventFilter::default()
    }
}

fn assert_close(actual: f64, expected: f64, what: &str) {
    assert!(
        (actual - expected).abs() < 1e-9,
        "{what}: expected {expected}, got {actual}"
    );
}

// -------------------------------------------------------------------------------------------
// Crossed books
// -------------------------------------------------------------------------------------------

#[test]
fn crossed_book_window_reports_exact_duration_peak_edge_fees_and_size() {
    let dir = TempDir::new("arb");
    let bn = VenueId::BinanceFutures; // 5.0 bps taker
    let lt = VenueId::Lighter; // 0.0 bps taker
    let events = vec![
        bbo(bn, BTC, ms(0), ["100.00", "3", "100.10", "2"]),
        bbo(lt, BTC, ms(1), ["99.90", "5", "100.05", "4"]),
        // Lighter bid crosses Binance ask: sell Lighter, buy Binance.
        bbo(lt, BTC, ms(10), ["100.20", "1.5", "100.30", "4"]),
        bbo(lt, BTC, ms(20), ["100.35", "0.7", "100.40", "4"]), // peak edge 0.25
        bbo(lt, BTC, ms(28), ["100.30", "9", "100.40", "4"]),   // smaller edge, still crossed
        bbo(lt, BTC, ms(35), ["100.05", "1", "100.15", "4"]),   // uncrossed
        // Second, thinner cross: 2 bps gross does not cover 5 bps of fees.
        bbo(lt, BTC, ms(100), ["100.12", "1", "100.30", "4"]),
        bbo(lt, BTC, ms(110), ["100.05", "1", "100.15", "4"]),
        bbo(bn, BTC, ms(120), ["100.00", "3", "100.10", "2"]),
    ];
    let rec = write_recording(&dir, &events);

    let report = scan_anomalies(&rec, &btc_only(), scan_cfg()).expect("scan");
    let arbs = &report.crossed_books;
    assert_eq!(arbs.total_windows, 2);
    assert_eq!(arbs.net_positive_windows, 1);
    assert_eq!(arbs.top.len(), 2);

    let w = &arbs.top[0];
    assert_eq!((w.sell_venue, w.buy_venue), (lt, bn));
    assert_eq!(w.open_ns, at(ms(10)));
    assert_eq!(w.zoom_ns, w.open_ns);
    assert_eq!(w.close_ns, at(ms(35)));
    assert_eq!(w.duration_ns, ms(25));
    assert_eq!(w.close_reason, ArbCloseReason::Uncrossed);
    assert_eq!(w.peak_ns, at(ms(20)));
    assert_eq!(w.peak_bid_px_e8, e8("100.35"));
    assert_eq!(w.peak_ask_px_e8, e8("100.10"));
    assert_eq!(w.peak_edge_e8, e8("0.25"));
    assert_close(w.peak_gross_bps, 0.25 / 100.10 * 10_000.0, "gross bps");
    assert_close(w.taker_fees_bps, 5.0, "fees");
    assert_close(w.peak_net_bps, 0.25 / 100.10 * 10_000.0 - 5.0, "net bps");
    assert_eq!(w.size_at_peak_e8, Some(e8("0.7")));
    assert_eq!(w.notional_at_peak_e8, Some(e8("70.07") as i128));

    let thin = &arbs.top[1];
    assert_eq!(thin.open_ns, at(ms(100)));
    assert_eq!(thin.duration_ns, ms(10));
    assert_close(thin.peak_gross_bps, 0.02 / 100.10 * 10_000.0, "thin gross");
    assert!(
        thin.peak_net_bps < 0.0,
        "2 bps gross must be net negative after 5 bps fees"
    );

    assert_eq!(arbs.pairs.len(), 1);
    let pair = &arbs.pairs[0];
    assert_eq!((pair.windows, pair.net_positive_windows), (2, 1));
    assert_eq!(pair.total_crossed_ns, ms(35));
}

#[test]
fn stale_quote_never_opens_a_phantom_window() {
    let dir = TempDir::new("stale_phantom");
    let bn = VenueId::BinanceFutures;
    let lt = VenueId::Lighter;
    let events = vec![
        bbo(bn, BTC, ms(0), ["100.00", "1", "100.10", "1"]),
        // Binance went silent; by 2.5s its quote is 500ms past max_stale (2s).
        bbo(lt, BTC, ms(2_500), ["100.50", "1", "100.60", "1"]),
        bbo(lt, BTC, ms(3_000), ["100.55", "1", "100.65", "1"]),
    ];
    let rec = write_recording(&dir, &events);

    let report = scan_anomalies(&rec, &btc_only(), scan_cfg()).expect("scan");
    assert_eq!(report.crossed_books.total_windows, 0);
    assert!(report.crossed_books.top.is_empty());
    // The same quotes with a longer staleness allowance do cross.
    let lenient = ScanConfig {
        max_stale_ms: 5_000,
        ..scan_cfg()
    };
    let report = scan_anomalies(&rec, &btc_only(), lenient).expect("scan");
    assert_eq!(report.crossed_books.total_windows, 1);
}

#[test]
fn open_window_closes_at_the_exact_instant_a_quote_goes_stale() {
    let dir = TempDir::new("stale_close");
    let bn = VenueId::BinanceFutures;
    let lt = VenueId::Lighter;
    let events = vec![
        bbo(bn, BTC, ms(0), ["100.00", "1", "100.10", "1"]),
        bbo(lt, BTC, ms(1_000), ["100.50", "1", "100.60", "1"]),
        // Still above Binance's last ask, but that quote expired at 2.0s.
        bbo(lt, BTC, ms(2_500), ["100.90", "1", "101.00", "1"]),
    ];
    let rec = write_recording(&dir, &events);

    let report = scan_anomalies(&rec, &btc_only(), scan_cfg()).expect("scan");
    let arbs = &report.crossed_books;
    assert_eq!(
        arbs.total_windows, 1,
        "the stale update must not reopen the window"
    );
    let w = &arbs.top[0];
    assert_eq!(w.open_ns, at(ms(1_000)));
    assert_eq!(w.close_ns, at(ms(2_000)));
    assert_eq!(w.duration_ns, ms(1_000));
    assert_eq!(w.close_reason, ArbCloseReason::QuoteStale);
    assert_eq!(
        w.peak_edge_e8,
        e8("0.40"),
        "peak must ignore the post-expiry update"
    );
}

#[test]
fn unknown_sizes_are_reported_as_unknown_not_zero() {
    let dir = TempDir::new("arb_nosize");
    let events = vec![
        bbo(
            VenueId::BinanceFutures,
            BTC,
            ms(0),
            ["100.00", "1", "100.10", "1"],
        ),
        // MEXC tickers publish prices without sizes.
        bbo(
            VenueId::MexcFutures,
            BTC,
            ms(5),
            ["100.30", "0", "100.40", "0"],
        ),
        bbo(
            VenueId::MexcFutures,
            BTC,
            ms(9),
            ["100.00", "0", "100.20", "0"],
        ),
    ];
    let rec = write_recording(&dir, &events);

    let report = scan_anomalies(&rec, &btc_only(), scan_cfg()).expect("scan");
    let w = &report.crossed_books.top[0];
    assert_eq!(w.peak_edge_e8, e8("0.20"));
    assert_eq!(w.size_at_peak_e8, None);
    assert_eq!(w.notional_at_peak_e8, None);
}

// -------------------------------------------------------------------------------------------
// Sharp moves and leader arrival order
// -------------------------------------------------------------------------------------------

#[test]
fn move_episode_lists_leader_then_followers_with_exact_lags() {
    let dir = TempDir::new("moves");
    let leader = VenueId::BinanceFutures;
    let follower_a = VenueId::OkxSwap;
    let follower_b = VenueId::BybitLinear;
    let never = VenueId::GateFutures;
    let too_late = VenueId::HtxLinear;

    let mut events = Vec::new();
    for (i, v) in [leader, follower_a, follower_b, never, too_late]
        .into_iter()
        .enumerate()
    {
        events.push(bbo_mid(v, BTC, ms(i as i64), "100.00"));
    }
    let t0 = ms(1_000);
    events.push(bbo_mid(leader, BTC, t0, "100.10")); // +10 bps
    events.push(bbo_mid(follower_a, BTC, t0 + ms(12), "100.10"));
    events.push(bbo_mid(follower_b, BTC, t0 + ms(45), "100.10"));
    // 600ms after t0: outside the 500ms follow window, so it starts its own episode.
    events.push(bbo_mid(too_late, BTC, t0 + ms(600), "100.10"));
    let rec = write_recording(&dir, &events);

    let report = scan_anomalies(&rec, &btc_only(), scan_cfg()).expect("scan");
    assert_eq!(report.moves.total_episodes, 2);

    let ep = report
        .moves
        .top
        .iter()
        .find(|e| e.leader == leader)
        .expect("episode led by binance");
    assert_eq!(ep.direction, MoveDirection::Up);
    assert_eq!(ep.t0_ns, at(t0));
    assert_eq!(ep.zoom_ns, at(t0));
    assert_close(ep.leader_move_bps, 10.0, "leader move");
    let order: Vec<(VenueId, i64)> = ep.arrivals.iter().map(|a| (a.venue, a.lag_ns)).collect();
    assert_eq!(
        order,
        vec![(leader, 0), (follower_a, ms(12)), (follower_b, ms(45))]
    );
    assert_eq!(ep.arrivals[0].from_mid_e8, e8("100.00"));
    assert_eq!(ep.arrivals[0].to_mid_e8, e8("100.10"));
    assert_eq!(ep.non_followers, vec![never, too_late]);
    assert!(!ep.follow_window_truncated);

    let late = report
        .moves
        .top
        .iter()
        .find(|e| e.leader == too_late)
        .expect("late venue starts its own episode");
    assert_eq!(late.arrivals.len(), 1);
    assert!(
        late.follow_window_truncated,
        "recording ends 0ms after its t0"
    );

    let stats = |v: VenueId| {
        report
            .moves
            .venues
            .iter()
            .find(|s| s.venue == v)
            .unwrap_or_else(|| panic!("stats for {v}"))
    };
    assert_eq!(stats(leader).led, 1);
    assert_eq!(stats(follower_a).followed, 1);
    assert_eq!(stats(follower_a).mean_follow_lag_ns, Some(ms(12) as f64));
    assert_eq!(stats(follower_b).mean_follow_lag_ns, Some(ms(45) as f64));
    assert_eq!(stats(never).missed, 2);
}

#[test]
fn a_venue_resuming_after_going_stale_is_not_a_sharp_move() {
    let dir = TempDir::new("moves_stale");
    let events = vec![
        bbo_mid(VenueId::BinanceFutures, BTC, ms(0), "100.00"),
        // 3s of silence (> max_stale 2s), then a quote 50 bps away.
        bbo_mid(VenueId::BinanceFutures, BTC, ms(3_000), "100.50"),
    ];
    let rec = write_recording(&dir, &events);
    let report = scan_anomalies(&rec, &btc_only(), scan_cfg()).expect("scan");
    assert_eq!(report.moves.total_episodes, 0);
}

// -------------------------------------------------------------------------------------------
// Latency spikes
// -------------------------------------------------------------------------------------------

#[test]
fn latency_spikes_rank_worst_first_with_zoomable_context() {
    let dir = TempDir::new("latency");
    let mut events = Vec::new();
    for i in 0..30i64 {
        let mut ev = bbo_mid(VenueId::OkxSwap, BTC, ms(i), "100.00");
        ev.seq = i as u64;
        let t = &mut ev.timings;
        let parse_ns = match i {
            7 => 900_000,
            19 => 500_000,
            25 => 700_000,
            _ => 1_000 + i as u64,
        };
        t.parsed_mono_ns = t.wire_recv_mono_ns + parse_ns;
        t.deduped_mono_ns = t.parsed_mono_ns + 300;
        if matches!(i, 7 | 19 | 25) {
            t.winner_conn_id = 2;
        }
        match i {
            3 => t.exchange_ts_ns = t.wire_recv_wall_ns + ms(50), // exchange clock 50ms ahead
            11 => t.exchange_ts_ns = t.wire_recv_wall_ns - ms(30),
            12 => t.exchange_ts_ns = 0, // venue omitted it
            _ => {}
        }
        if i == 13 {
            t.deduped_mono_ns = 0; // never stamped
        }
        events.push(ev);
    }
    let rec = write_recording(&dir, &events);

    let cfg = ScanConfig {
        top_k: 3,
        ..scan_cfg()
    };
    let report = scan_anomalies(&rec, &btc_only(), cfg).expect("scan");

    let parse: Vec<(i64, i64, u8, u64)> = report
        .latency
        .wire_to_parse
        .iter()
        .map(|s| (s.zoom_ns, s.value_ns, s.conn_id, s.seq))
        .collect();
    assert_eq!(
        parse,
        vec![
            (at(ms(7)), 900_000, 2, 7),
            (at(ms(25)), 700_000, 2, 25),
            (at(ms(19)), 500_000, 2, 19),
        ]
    );
    let spike = &report.latency.wire_to_parse[0];
    assert_eq!(spike.venue, VenueId::OkxSwap);
    assert_eq!(spike.symbol, "BTC-USDT");
    assert_eq!(spike.kind, EventKind::Bbo);

    let skew: Vec<i64> = report
        .latency
        .clock_skew
        .iter()
        .map(|s| s.value_ns)
        .collect();
    assert_eq!(
        skew,
        vec![-ms(50), ms(30), ms(1)],
        "ranked by magnitude, sign kept"
    );
    assert_eq!(report.stats.missing_exchange_ts, 1);
    assert_eq!(report.stats.missing_dedup_ts, 1);
    assert!(
        report
            .latency
            .parse_to_dedup
            .iter()
            .all(|s| s.value_ns == 300),
        "an unstamped dedup time must not show up as a latency"
    );
}

// -------------------------------------------------------------------------------------------
// Stalls
// -------------------------------------------------------------------------------------------

#[test]
fn stalls_are_tracked_per_venue_and_symbol_with_inclusive_threshold() {
    let dir = TempDir::new("stalls");
    let bn = VenueId::BinanceFutures;
    let mut events = vec![
        bbo_mid(bn, BTC, ms(0), "100.00"),
        bbo_mid(bn, BTC, ms(1_000), "100.00"), // gap == stall_ms: a stall
        bbo_mid(bn, BTC, ms(2_000) - 1, "100.00"), // gap 1ns short: not a stall
    ];
    // ETH on the same venue stays busy, so a venue-level clock would see no silence.
    for i in 0..=50 {
        events.push(bbo_mid(bn, ETH, ms(i * 100) + 1, "3.00"));
    }
    events.sort_by_key(|e| e.timings.wire_recv_wall_ns);
    let rec = write_recording(&dir, &events);

    let report = scan_anomalies(&rec, &EventFilter::default(), scan_cfg()).expect("scan");
    let stalls = &report.stalls;
    assert_eq!(stalls.total, 2);
    let end_ns = at(ms(5_000) + 1);
    let top: Vec<(&str, i64, i64, i64, StallEnd)> = stalls
        .top
        .iter()
        .map(|s| (s.symbol.as_str(), s.start_ns, s.end_ns, s.gap_ns, s.end))
        .collect();
    assert_eq!(
        top,
        vec![
            (
                "BTC-USDT",
                at(ms(2_000) - 1),
                end_ns,
                end_ns - at(ms(2_000) - 1),
                StallEnd::EndOfData
            ),
            (
                "BTC-USDT",
                at(0),
                at(ms(1_000)),
                ms(1_000),
                StallEnd::Resumed
            ),
        ]
    );
    assert_eq!(stalls.streams.len(), 1);
    assert_eq!(stalls.streams[0].venue, bn);
    assert_eq!(stalls.streams[0].stalls, 2);
}

// -------------------------------------------------------------------------------------------
// Window tape
// -------------------------------------------------------------------------------------------

fn tape_recording(dir: &TempDir) -> Recording {
    let bn = VenueId::BinanceFutures;
    let mut events = Vec::new();
    // Bybit L2: snapshot long before the window, one delta inside it.
    events.push(NormalizedEvent {
        venue: VenueId::BybitLinear,
        symbol: BTC,
        seq: 1,
        timings: timings(ms(100) + 7),
        payload: MarketEvent::BookSnapshot {
            bids: vec![
                BookLevel::new(e8("100.00"), e8("1")),
                BookLevel::new(e8("99.90"), e8("2")),
            ],
            asks: vec![
                BookLevel::new(e8("100.10"), e8("1")),
                BookLevel::new(e8("100.20"), e8("3")),
            ],
        },
    });
    // 4s of data: the window and limit tests read well under half of it.
    for i in 0..=4_000i64 {
        let mut ev = bbo(bn, BTC, ms(i), ["100.00", "1.5", "100.02", "2.25"]);
        ev.seq = i as u64;
        events.push(ev);
        events.push(bbo(
            VenueId::OkxSwap,
            BTC,
            ms(i) + 3,
            ["99.99", "1", "100.01", "1"],
        ));
        events.push(bbo(bn, ETH, ms(i) + 5, ["3.00", "1", "3.01", "1"]));
    }
    events.push(NormalizedEvent {
        venue: VenueId::BybitLinear,
        symbol: BTC,
        seq: 2,
        timings: timings(ms(500) + 7),
        payload: MarketEvent::BookDelta {
            side: Side::Ask,
            price: e8("100.10"),
            qty: 0,
            is_last_in_batch: true,
        },
    });
    events.push(NormalizedEvent {
        venue: VenueId::BybitLinear,
        symbol: BTC,
        seq: 3,
        timings: timings(ms(505) + 7),
        payload: MarketEvent::Trade {
            price: e8("100.20"),
            qty: e8("0.125"),
            aggressor_side: Side::Bid,
            trade_id: 42,
        },
    });
    events.sort_by_key(|e| e.timings.wire_recv_wall_ns);
    write_recording(dir, &events)
}

#[test]
fn window_tape_returns_exactly_the_events_inside_inclusive_bounds() {
    let dir = TempDir::new("tape_bounds");
    let rec = tape_recording(&dir);
    let query = WindowQuery {
        filter: EventFilter {
            symbol: Some("btc-usdt".to_string()),
            venues: Some(vec![VenueId::BinanceFutures]),
            window: TimeWindow::around(at(ms(500)), 10).expect("window"),
        },
        limit: 200,
    };
    let tape = extract_window(&rec, &query).expect("tape");
    let ts: Vec<i64> = tape.rows.iter().map(|r| r.wire_recv_ns).collect();
    let expected: Vec<i64> = (490..=510).map(|i| at(ms(i))).collect();
    assert_eq!(ts, expected);
    assert!(!tape.truncated);
    assert!(
        tape.rows
            .iter()
            .all(|r| r.venue == VenueId::BinanceFutures && r.symbol == "BTC-USDT")
    );

    let first = &tape.rows[0];
    assert_eq!(first.delta_prev_ns, None);
    assert_eq!(tape.rows[1].delta_prev_ns, Some(ms(1)));
    assert_eq!(first.seq, 490);
    assert_eq!(first.parse_ns, Some(2_000));
    assert_eq!(first.dedup_ns, Some(500));
    assert_eq!(first.skew_ns, Some(ms(1)));
    let TapePayload::Bbo { book } = &first.payload else {
        panic!("expected BBO row, got {:?}", first.payload);
    };
    assert_eq!(book.bid_px_e8, e8("100.00"));
    assert_eq!(book.bid_qty_e8, e8("1.5"));
    assert_eq!(book.ask_px_e8, e8("100.02"));
    assert_eq!(book.ask_qty_e8, e8("2.25"));
    assert_eq!(book.mid_e8, e8("100.01"));
    assert_eq!(book.spread_e8, e8("0.02"));

    // Reading stops REORDER_GUARD_NS (2s) after the window end instead of decoding all 4s.
    assert!(tape.stream.stopped_early);
    assert!(!tape.stream.stopped_by_consumer);
    let total_events = 3 * 4_001 + 3;
    assert!(
        tape.stream.events_read < total_events * 3 / 4,
        "read {} of {total_events} events",
        tape.stream.events_read
    );
}

#[test]
fn window_tape_shows_l2_book_rebuilt_from_before_the_window_and_trades() {
    let dir = TempDir::new("tape_l2");
    let rec = tape_recording(&dir);
    let query = WindowQuery {
        filter: EventFilter {
            symbol: None,
            venues: Some(vec![VenueId::BybitLinear]),
            window: TimeWindow::around(at(ms(500)), 10).expect("window"),
        },
        limit: 200,
    };
    let tape = extract_window(&rec, &query).expect("tape");
    assert_eq!(tape.rows.len(), 2);

    let TapePayload::L2Delta {
        book: Some(book),
        last_in_batch: true,
        ..
    } = &tape.rows[0].payload
    else {
        panic!("expected settled L2 delta, got {:?}", tape.rows[0].payload);
    };
    // The 100.10 ask was removed, exposing the 100.20 level from the pre-window snapshot.
    assert_eq!(book.bid_px_e8, e8("100.00"));
    assert_eq!(book.ask_px_e8, e8("100.20"));
    assert_eq!(book.ask_qty_e8, e8("3"));
    assert_eq!(book.mid_e8, e8("100.10"));

    assert_eq!(tape.rows[1].kind(), EventKind::Trade);
    assert_eq!(
        tape.rows[1].payload,
        TapePayload::Trade {
            aggressor: TradeSide::Buy,
            px_e8: e8("100.20"),
            qty_e8: e8("0.125"),
            trade_id: 42,
        }
    );
}

#[test]
fn window_tape_limit_truncates_and_reports_it() {
    let dir = TempDir::new("tape_limit");
    let rec = tape_recording(&dir);
    let query = WindowQuery {
        filter: EventFilter {
            window: TimeWindow::between(Some(at(ms(995))), None).expect("window"),
            ..btc_only()
        },
        limit: 5,
    };
    let tape = extract_window(&rec, &query).expect("tape");
    assert_eq!(tape.rows.len(), 5);
    assert!(tape.truncated);
    assert!(tape.rows.iter().all(|r| r.wire_recv_ns >= at(ms(995))));
}

// -------------------------------------------------------------------------------------------
// Streaming across segments and bounded output
// -------------------------------------------------------------------------------------------

#[test]
fn segments_with_different_symbol_tables_resolve_by_name() {
    let dir = TempDir::new("segments");
    let bn = VenueId::BinanceFutures;
    // Segment 1: [BTC, ETH] -> BTC is id 0. Segment 2: [ETH, BTC] -> BTC is id 1.
    write_segment(
        &dir.file("a.mmtick.zst"),
        &["BTC-USDT", "ETH-USDT"],
        0,
        &[
            bbo_mid(bn, SymbolId(0), ms(0), "100.00"),
            bbo_mid(bn, SymbolId(1), ms(1), "3.00"),
        ],
    );
    write_segment(
        &dir.file("b.mmtick.zst"),
        &["ETH-USDT", "BTC-USDT"],
        ms(2),
        &[
            bbo_mid(bn, SymbolId(1), ms(2), "100.00"),
            bbo_mid(bn, SymbolId(0), ms(3), "3.00"),
        ],
    );
    let rec = Recording::open(&dir.0).expect("open dir");
    assert_eq!(rec.segments().len(), 2);

    let tape = extract_window(
        &rec,
        &WindowQuery {
            filter: btc_only(),
            limit: 10,
        },
    )
    .expect("tape");
    let rows: Vec<(i64, &str)> = tape
        .rows
        .iter()
        .map(|r| (r.wire_recv_ns, r.symbol.as_str()))
        .collect();
    assert_eq!(rows, vec![(at(0), "BTC-USDT"), (at(ms(2)), "BTC-USDT")]);
    for row in &tape.rows {
        let TapePayload::Bbo { book } = &row.payload else {
            panic!("expected BBO");
        };
        assert_eq!(
            book.mid_e8,
            e8("100.00"),
            "ETH prices leaked into the BTC tape"
        );
    }
}

#[test]
fn ranked_lists_stay_at_top_k_while_totals_count_everything() {
    let dir = TempDir::new("bounded");
    let bn = VenueId::BinanceFutures;
    let lt = VenueId::Lighter;
    let mut events = Vec::new();
    // 200 separate crossings, each 1ms long, with growing edges.
    for i in 0..200i64 {
        let t = ms(i * 10);
        events.push(bbo(bn, BTC, t, ["100.00", "1", "100.10", "1"]));
        let bid = e8("100.11") + i * e8("0.01");
        events.push(bbo_e8(
            lt,
            BTC,
            t + ms(1),
            [bid, e8("1"), e8("200.00"), e8("1")],
        ));
        events.push(bbo(lt, BTC, t + ms(2), ["99.00", "1", "200.00", "1"]));
    }
    let rec = write_recording(&dir, &events);

    let cfg = ScanConfig {
        top_k: 5,
        ..scan_cfg()
    };
    let report = scan_anomalies(&rec, &btc_only(), cfg).expect("scan");
    let arbs = &report.crossed_books;
    assert_eq!(arbs.total_windows, 200);
    assert_eq!(arbs.top.len(), 5);
    let opens: Vec<i64> = arbs.top.iter().map(|w| w.open_ns).collect();
    let expected: Vec<i64> = (195..200).rev().map(|i| at(ms(i * 10) + ms(1))).collect();
    assert_eq!(opens, expected, "largest edges first");
    assert!(report.latency.wire_to_parse.len() <= 5);
    assert_eq!(report.stats.stream.events_in_window, 600);
}

// -------------------------------------------------------------------------------------------
// Input boundaries
// -------------------------------------------------------------------------------------------

#[test]
fn unknown_symbol_fails_loudly_with_available_symbols() {
    let dir = TempDir::new("unknown_symbol");
    let rec = write_recording(&dir, &[bbo_mid(VenueId::OkxSwap, BTC, 0, "100.00")]);
    let filter = EventFilter {
        symbol: Some("SOL-USDT".to_string()),
        ..EventFilter::default()
    };
    let err = scan_anomalies(&rec, &filter, scan_cfg()).expect_err("unknown symbol");
    let MicroscopeError::UnknownSymbol { available, .. } = &err else {
        panic!("expected UnknownSymbol, got {err}");
    };
    assert_eq!(available, "BTC-USDT, ETH-USDT");
}

#[test]
fn invalid_windows_and_configs_are_rejected() {
    assert!(TimeWindow::between(Some(10), Some(9)).is_err());
    assert!(TimeWindow::around(at(0), 0).is_err());
    assert!(TimeWindow::around(i64::MAX - 1, 1).is_err());
    for bad in [
        ScanConfig {
            top_k: 0,
            ..scan_cfg()
        },
        ScanConfig {
            move_bps: f64::NAN,
            ..scan_cfg()
        },
        ScanConfig {
            max_stale_ms: 0,
            ..scan_cfg()
        },
    ] {
        assert!(bad.validate().is_err(), "{bad:?} should be rejected");
    }
}
