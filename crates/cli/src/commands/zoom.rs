//! `mm zoom`: nanosecond tape around a moment, or a ranked list of moments worth zooming into.

use std::path::PathBuf;

use anyhow::{Context, Result};
use clap::Args;
use mm_core::{Price, Qty, Side};
use mm_metrics::microscope::{
    AnomalyReport, BookView, EventFilter, NS_PER_MS, NS_PER_US, REORDER_GUARD_NS, Recording,
    ScanConfig, StreamStats, TapePayload, TapeRow, TimeWindow, TradeSide, WindowQuery, WindowTape,
    extract_window, scan_anomalies,
};

use crate::common::{canonicalize_symbol_arg, fmt_e8, resolve_venues};

/// Half-width of an `--around-ns` window when `--window-ms` is not given.
const DEFAULT_WINDOW_MS: u64 = 500;

#[derive(Args, Debug)]
pub struct ZoomArgs {
    /// Path to a single `.mmtick.zst` file or a directory of segments.
    #[arg(long)]
    pub input: PathBuf,

    /// Canonical symbol to keep (e.g. BTC-USDT). All symbols when omitted.
    #[arg(long)]
    pub symbol: Option<String>,

    /// Venues or presets to keep (`all`, `leaders`, `long-tail`, or comma-separated names).
    /// All venues when omitted.
    #[arg(long, value_delimiter = ',')]
    pub venues: Option<Vec<String>>,

    /// Rank anomalies (latency spikes, stalls, crossed books, sharp moves) instead of
    /// printing the event tape.
    #[arg(long)]
    pub anomalies: bool,

    /// Center of the window in wire UTC ns, e.g. a `zoom_ns` from `--anomalies --json`.
    #[arg(long, conflicts_with_all = ["from_ns", "to_ns"])]
    pub around_ns: Option<i64>,

    /// Window start in wire UTC ns (inclusive).
    #[arg(long)]
    pub from_ns: Option<i64>,

    /// Window end in wire UTC ns (inclusive).
    #[arg(long)]
    pub to_ns: Option<i64>,

    /// Half-width of the `--around-ns` window: shows [ts - N ms, ts + N ms]. [default: 500]
    #[arg(long, requires = "around_ns")]
    pub window_ms: Option<u64>,

    /// Silence on one (venue, symbol) book/trade stream counted as a stall (gap >= this).
    #[arg(long, default_value_t = 1_000, requires = "anomalies")]
    pub stall_ms: u64,

    /// Mid move (bps) within --move-window-ms that counts as a sharp move.
    #[arg(long, default_value_t = 5.0, requires = "anomalies")]
    pub move_bps: f64,

    /// Trailing window for sharp-move detection.
    #[arg(long, default_value_t = 500, requires = "anomalies")]
    pub move_window_ms: u64,

    /// How long after the first mover other venues still count as followers.
    #[arg(long, default_value_t = 500, requires = "anomalies")]
    pub follow_window_ms: u64,

    /// Entries kept per ranked anomaly list.
    #[arg(long, default_value_t = 20, requires = "anomalies")]
    pub top_k: usize,

    /// Quotes older than this are ignored for crossed books and moves.
    #[arg(long, default_value_t = 2_000, requires = "anomalies")]
    pub max_stale_ms: u64,

    /// Events are scanned in wire order after waiting this long for later-written, earlier-stamped
    /// events from other venues' tasks; anything later is dropped and counted.
    #[arg(long, default_value_t = 250, requires = "anomalies")]
    pub reorder_ms: u64,

    /// Maximum tape rows.
    #[arg(long, default_value_t = 200, conflicts_with = "anomalies")]
    pub limit: usize,

    /// Emit machine-readable JSON instead of tables.
    #[arg(long)]
    pub json: bool,
}

/// Decoding and scanning are synchronous zstd + CPU work, so they run on Tokio's blocking pool.
pub async fn run(args: ZoomArgs) -> Result<()> {
    tokio::task::spawn_blocking(move || run_blocking(args))
        .await
        .context("mm zoom worker thread panicked")?
}

fn run_blocking(args: ZoomArgs) -> Result<()> {
    let recording = Recording::open(&args.input)
        .with_context(|| format!("failed to open recording {}", args.input.display()))?;
    let symbol = args
        .symbol
        .as_deref()
        .map(canonicalize_symbol_arg)
        .transpose()?;
    let venues = args.venues.as_deref().map(resolve_venues).transpose()?;
    let window = match args.around_ns {
        Some(center) => TimeWindow::around(center, args.window_ms.unwrap_or(DEFAULT_WINDOW_MS))?,
        None => TimeWindow::between(args.from_ns, args.to_ns)?,
    };
    let filter = EventFilter {
        symbol,
        venues,
        window,
    };

    if args.anomalies {
        let cfg = ScanConfig {
            top_k: args.top_k,
            stall_ms: args.stall_ms,
            move_bps: args.move_bps,
            move_window_ms: args.move_window_ms,
            follow_window_ms: args.follow_window_ms,
            max_stale_ms: args.max_stale_ms,
            reorder_window_ms: args.reorder_ms,
        };
        let report = scan_anomalies(&recording, &filter, cfg)
            .with_context(|| format!("anomaly scan of {} failed", args.input.display()))?;
        if args.json {
            println!("{}", serde_json::to_string_pretty(&report)?);
        } else {
            print_anomalies(&args, &report);
        }
    } else {
        let query = WindowQuery {
            filter,
            limit: args.limit,
        };
        let tape = extract_window(&recording, &query)
            .with_context(|| format!("tape extraction from {} failed", args.input.display()))?;
        if args.json {
            println!("{}", serde_json::to_string_pretty(&tape)?);
        } else {
            print_tape(&args, &tape);
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// Formatting helpers
// ---------------------------------------------------------------------------------------------

fn px(v: i64) -> String {
    Price(v).to_string()
}

fn qty(v: i64) -> String {
    Qty(v).to_string()
}

fn us(ns: i64) -> f64 {
    ns as f64 / NS_PER_US as f64
}

fn ms(ns: i64) -> f64 {
    ns as f64 / NS_PER_MS as f64
}

fn opt<T>(v: Option<T>, f: impl FnOnce(T) -> String) -> String {
    v.map_or_else(|| "-".to_string(), f)
}

fn fmt_window(w: &TimeWindow) -> String {
    format!(
        "[{} .. {}]",
        opt(w.from_ns, |v| v.to_string()),
        opt(w.to_ns, |v| v.to_string())
    )
}

fn fmt_book(b: &BookView) -> String {
    format!(
        "bid {} x {} | ask {} x {} | mid {} | spr {}",
        px(b.bid_px_e8),
        qty(b.bid_qty_e8),
        px(b.ask_px_e8),
        qty(b.ask_qty_e8),
        px(b.mid_e8),
        opt(b.spread_bps, |v| format!("{v:.2}bps")),
    )
}

fn fmt_opt_book(b: &Option<BookView>) -> String {
    b.as_ref()
        .map_or_else(|| "book: one side empty".to_string(), fmt_book)
}

fn fmt_detail(row: &TapeRow) -> String {
    match &row.payload {
        TapePayload::Bbo { book } => fmt_book(book),
        TapePayload::L2Snapshot {
            bid_levels,
            ask_levels,
            book,
        } => format!("levels {bid_levels}/{ask_levels} | {}", fmt_opt_book(book)),
        TapePayload::L2Delta {
            side,
            px_e8,
            qty_e8,
            last_in_batch,
            book,
        } => format!(
            "{} {} -> {}{} | {}",
            match side {
                Side::Bid => "bid",
                Side::Ask => "ask",
            },
            px(*px_e8),
            qty(*qty_e8),
            if *last_in_batch { "" } else { " (mid-batch)" },
            fmt_opt_book(book)
        ),
        TapePayload::Trade {
            aggressor,
            px_e8,
            qty_e8,
            trade_id,
        } => format!(
            "{} {} @ {} id {trade_id}",
            match aggressor {
                TradeSide::Buy => "BUY",
                TradeSide::Sell => "SELL",
            },
            qty(*qty_e8),
            px(*px_e8)
        ),
        TapePayload::Funding {
            mark_px_e8,
            index_px_e8,
            funding_rate_e8,
            next_funding_ts_ns,
        } => format!(
            "mark {} index {} rate {} next {next_funding_ts_ns}",
            px(*mark_px_e8),
            px(*index_px_e8),
            px(*funding_rate_e8)
        ),
        TapePayload::Status {
            status_conn_id,
            status,
        } => format!("{status:?} (conn {status_conn_id})"),
        TapePayload::Liquidation {
            side,
            px_e8,
            price_kind,
            qty_e8,
            trade_id,
        } => format!(
            "LIQ forced {} {} @ {} ({price_kind:?}){}",
            match side {
                TradeSide::Buy => "BUY",
                TradeSide::Sell => "SELL",
            },
            qty(*qty_e8),
            px(*px_e8),
            trade_id.map_or_else(String::new, |id| format!(" id {id}"))
        ),
        TapePayload::OpenInterest { open_interest_e8 } => {
            format!("open interest {}", qty(*open_interest_e8))
        }
        TapePayload::VolatilityIndex { value_e8 } => format!("vol index {}", px(*value_e8)),
    }
}

fn print_stream_footer(stream: &StreamStats) {
    println!(
        "read {} events from {} segment(s) | in window {} | warm-up/outside {} | missing wire ts {}",
        stream.events_read,
        stream.segments_read,
        stream.events_in_window,
        stream.events_outside_window,
        stream.missing_wire_ts
    );
    if stream.out_of_order_events > 0 {
        println!(
            "out-of-order writes: {} (max backward {:.3} ms)",
            stream.out_of_order_events,
            ms(stream.max_backward_ns)
        );
    }
    if stream.stopped_early {
        println!(
            "stopped reading {:.0} ms past the window end (later events not decoded)",
            ms(REORDER_GUARD_NS)
        );
    }
    if stream.stopped_by_consumer {
        println!("stopped reading at the row limit (later events not decoded)");
    }
}

// ---------------------------------------------------------------------------------------------
// Tape
// ---------------------------------------------------------------------------------------------

fn print_tape(args: &ZoomArgs, tape: &WindowTape) {
    println!(
        "=== Tape {} | window {} | {} row(s){} ===",
        args.input.display(),
        fmt_window(&tape.window),
        tape.rows.len(),
        if tape.truncated {
            format!(" | TRUNCATED at --limit {}", tape.limit)
        } else {
            String::new()
        }
    );
    println!(
        "{:<19} {:>12} {:<19} {:>9} {:>9} {:>8} {:>1} {:<15} {:<10} {:<11} DETAIL",
        "WIRE_RECV_NS",
        "DPREV_US",
        "EXCH_TS_NS",
        "SKEW_MS",
        "PARSE_US",
        "DEDUP_US",
        "C",
        "VENUE",
        "SYMBOL",
        "KIND"
    );
    for row in &tape.rows {
        println!(
            "{:<19} {:>12} {:<19} {:>9} {:>9} {:>8} {:>1} {:<15} {:<10} {:<11} {}",
            row.wire_recv_ns,
            opt(row.delta_prev_ns, |v| format!("{:+.3}", us(v))),
            opt(row.exch_ts_ns, |v| v.to_string()),
            opt(row.skew_ns, |v| format!("{:+.3}", ms(v))),
            opt(row.parse_ns, |v| format!(
                "{:.3}",
                v as f64 / NS_PER_US as f64
            )),
            opt(row.dedup_ns, |v| format!(
                "{:.3}",
                v as f64 / NS_PER_US as f64
            )),
            row.conn_id,
            row.venue.as_str(),
            row.symbol,
            row.kind().as_str(),
            fmt_detail(row)
        );
    }
    if tape.rows.is_empty() {
        println!("(no events in window)");
    }
    println!();
    print_stream_footer(&tape.stream);
}

// ---------------------------------------------------------------------------------------------
// Anomalies
// ---------------------------------------------------------------------------------------------

fn print_anomalies(args: &ZoomArgs, r: &AnomalyReport) {
    let s = &r.stats;
    println!("=== Microscope anomalies: {} ===", args.input.display());
    if let (Some(first), Some(last)) = (s.first_ns, s.last_ns) {
        println!(
            "span {first} .. {last} ns ({:.3}s) | status events {} (feed resets {}) | invalid quotes {} | unseeded L2 deltas {}",
            (last - first) as f64 / 1e9,
            s.status_events,
            s.feed_resets,
            s.invalid_quotes,
            s.unseeded_book_deltas
        );
    }
    println!(
        "missing stamps: parse {} | dedup {} | exchange ts {} | move-window overflows {}",
        s.missing_parse_ts, s.missing_dedup_ts, s.missing_exchange_ts, s.move_window_overflows
    );
    println!(
        "wire-order scan (reorder window {}ms): late events dropped {} | early releases (buffer full) {}",
        r.config.reorder_window_ms, s.late_events, s.reorder_overflows
    );
    print_stream_footer(&s.stream);

    let lat = &r.latency;
    for (title, unit, spikes) in [
        ("wire -> parse", "US", &lat.wire_to_parse),
        ("parse -> dedup", "US", &lat.parse_to_dedup),
        (
            "clock skew: wire - exchange, ranked by |value|",
            "MS",
            &lat.clock_skew,
        ),
    ] {
        println!();
        println!("-- Latency spikes: {title} (top {}) --", spikes.len());
        if spikes.is_empty() {
            println!("(none)");
            continue;
        }
        println!(
            "{:<19} {:>12} {:<15} {:<10} {:>1} {:<11} SEQ",
            "ZOOM_NS",
            format!("VALUE_{unit}"),
            "VENUE",
            "SYMBOL",
            "C",
            "KIND"
        );
        for sp in spikes {
            let value = if unit == "MS" {
                format!("{:+.3}", ms(sp.value_ns))
            } else {
                format!("{:.3}", us(sp.value_ns))
            };
            println!(
                "{:<19} {:>12} {:<15} {:<10} {:>1} {:<11} {}",
                sp.zoom_ns,
                value,
                sp.venue.as_str(),
                sp.symbol,
                sp.conn_id,
                sp.kind.as_str(),
                sp.seq
            );
        }
    }

    println!();
    println!(
        "-- Feed stalls (gap >= {}ms): {} total, top {} --",
        r.config.stall_ms,
        r.stalls.total,
        r.stalls.top.len()
    );
    if r.stalls.top.is_empty() {
        println!("(none)");
    } else {
        println!(
            "{:<19} {:<19} {:>11} {:<15} {:<10} END",
            "ZOOM_NS(START)", "END_NS", "GAP_MS", "VENUE", "SYMBOL"
        );
        for st in &r.stalls.top {
            println!(
                "{:<19} {:<19} {:>11.3} {:<15} {:<10} {:?}",
                st.zoom_ns,
                st.end_ns,
                ms(st.gap_ns),
                st.venue.as_str(),
                st.symbol,
                st.end
            );
        }
        println!("stalled streams:");
        for stream in &r.stalls.streams {
            println!(
                "  {:<15} {:<10} events {:>9} stalls {:>5} max gap {:>11.3} ms",
                stream.venue.as_str(),
                stream.symbol,
                stream.events,
                stream.stalls,
                ms(stream.max_gap_ns)
            );
        }
    }

    let cb = &r.crossed_books;
    println!();
    println!(
        "-- Crossed books across venues (quotes <= {}ms old): {} window(s), {} net-positive after taker fees --",
        r.config.max_stale_ms, cb.total_windows, cb.net_positive_windows
    );
    if cb.top.is_empty() {
        println!("(none)");
    } else {
        println!(
            "{:<19} {:>11} {:<15} {:<15} {:<10} {:>12} {:>12} {:>8} {:>8} {:>12} {:>14} CLOSE",
            "ZOOM_NS(OPEN)",
            "DUR_US",
            "SELL(BID)",
            "BUY(ASK)",
            "SYMBOL",
            "PEAK_BID",
            "PEAK_ASK",
            "GROSS",
            "NET",
            "SIZE",
            "NOTIONAL"
        );
        for w in &cb.top {
            println!(
                "{:<19} {:>11.3} {:<15} {:<15} {:<10} {:>12} {:>12} {:>8.2} {:>8.2} {:>12} {:>14} {:?}",
                w.zoom_ns,
                us(w.duration_ns),
                w.sell_venue.as_str(),
                w.buy_venue.as_str(),
                w.symbol,
                px(w.peak_bid_px_e8),
                px(w.peak_ask_px_e8),
                w.peak_gross_bps,
                w.peak_net_bps,
                opt(w.size_at_peak_e8, qty),
                opt(w.notional_at_peak_e8, fmt_e8),
                w.close_reason
            );
        }
        println!("pairs by total crossed time:");
        for p in &cb.pairs {
            println!(
                "  {:<10} sell {:<15} buy {:<15} windows {:>6} net+ {:>6} crossed {:>12.3} ms | max gross {:>7.2} bps net {:>7.2} bps",
                p.symbol,
                p.sell_venue.as_str(),
                p.buy_venue.as_str(),
                p.windows,
                p.net_positive_windows,
                ms(p.total_crossed_ns),
                p.max_gross_bps,
                p.max_net_bps
            );
        }
    }

    let mv = &r.moves;
    println!();
    println!(
        "-- Sharp moves (>= {} bps within {}ms, followers within {}ms): {} episode(s) --",
        r.config.move_bps, r.config.move_window_ms, r.config.follow_window_ms, mv.total_episodes
    );
    if mv.top.is_empty() {
        println!("(none)");
    } else {
        println!(
            "{:<19} {:<10} {:<4} {:<15} {:>8}  ARRIVALS (venue +lag_ms) | MISSED",
            "ZOOM_NS(T0)", "SYMBOL", "DIR", "LEADER", "MOVE_BPS"
        );
        for ep in &mv.top {
            let arrivals = ep.arrivals[1..]
                .iter()
                .map(|a| format!("{} +{:.3}", a.venue.as_str(), ms(a.lag_ns)))
                .collect::<Vec<_>>()
                .join(", ");
            let missed = ep
                .non_followers
                .iter()
                .map(|v| v.as_str())
                .collect::<Vec<_>>()
                .join(", ");
            println!(
                "{:<19} {:<10} {:<4} {:<15} {:>8.2}  {} | {}{}",
                ep.zoom_ns,
                ep.symbol,
                format!("{:?}", ep.direction).to_lowercase(),
                ep.leader.as_str(),
                ep.leader_move_bps,
                if arrivals.is_empty() { "-" } else { &arrivals },
                if missed.is_empty() { "-" } else { &missed },
                if ep.follow_window_truncated {
                    " (recording ended inside follow window)"
                } else {
                    ""
                }
            );
        }
        println!("venue roles:");
        for v in &mv.venues {
            println!(
                "  {:<15} led {:>5} followed {:>5} (mean lag {:>9} ms) missed {:>5}",
                v.venue.as_str(),
                v.led,
                v.followed,
                opt(v.mean_follow_lag_ns, |ns| format!(
                    "{:.3}",
                    ns / NS_PER_MS as f64
                )),
                v.missed
            );
        }
    }

    println!();
    println!(
        "zoom in: mm zoom --input {} --around-ns <ZOOM_NS> --window-ms 50",
        args.input.display()
    );
}
