use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use anyhow::Result;
use clap::Args;
use mm_core::{MarketEvent, MonotonicClock, VenueId};
use mm_ingest::{MultiConnRacer, RacerConfig};
use mm_telemetry::logging::OPERATOR_TARGET;

use crate::common::{
    ExtraStreamArgs, PinWsArgs, ShutdownSignal, build_symbol_registry, resolve_venues_and_adapters,
    validate_conns,
};
use crate::observability::{self, LiveTelemetry, StatusOutput, TelemetryArgs};

#[derive(Args, Debug)]
pub struct IngestArgs {
    /// Venues or presets: `all`, `leaders`, `long-tail`, or comma-separated venue names.
    #[arg(long, value_delimiter = ',', required = true)]
    pub venues: Vec<String>,

    /// Comma-separated canonical symbols (e.g. BTC-USDT,ETH-USDT,SOL-USDT).
    #[arg(long, value_delimiter = ',', required = true)]
    pub symbols: Vec<String>,

    /// Independent WS connections raced per venue (`1..=4`).
    #[arg(long, default_value_t = 2)]
    pub conns: u8,

    /// Duration in seconds to run (`0` = run until Ctrl-C / SIGTERM).
    #[arg(long, default_value_t = 15)]
    pub seconds: u64,

    #[command(flatten)]
    pub extra: ExtraStreamArgs,

    #[command(flatten)]
    pub pin_ws: PinWsArgs,

    #[command(flatten)]
    pub telemetry: TelemetryArgs,
}

pub async fn run(args: IngestArgs, status: StatusOutput) -> Result<()> {
    validate_conns(args.conns)?;
    let (venues, adapters) = resolve_venues_and_adapters(&args.venues, args.extra.streams())?;
    let (registry, canonical_symbols) = build_symbol_registry(&args.symbols)?;
    let mut shutdown = ShutdownSignal::install()?;
    let mut telemetry = LiveTelemetry::start(&args.telemetry)?;

    let clock = MonotonicClock::new();
    let cfg = RacerConfig {
        conns_per_venue: args.conns,
        pinned_ws_addrs: args.pin_ws.pinned_ws_addrs()?,
        ..RacerConfig::default()
    };

    println!(
        "Starting multi-venue ingest: venues={} [{}] symbols=[{}] conns/venue={} duration={}",
        venues.len(),
        venues
            .iter()
            .map(|v| v.as_str())
            .collect::<Vec<_>>()
            .join(","),
        canonical_symbols.join(","),
        args.conns,
        if args.seconds == 0 {
            "until-signal".to_string()
        } else {
            format!("{}s", args.seconds)
        }
    );

    let racer = MultiConnRacer::new(cfg, clock, registry, canonical_symbols, adapters)
        .map_err(|e| anyhow::anyhow!(e))?;
    let (mut rx, handle) = racer.start();

    let mut per_venue_bbo: HashMap<VenueId, u64> = HashMap::new();
    let mut per_venue_book: HashMap<VenueId, u64> = HashMap::new();
    let mut per_venue_trades: HashMap<VenueId, u64> = HashMap::new();
    let mut per_venue_extra: HashMap<VenueId, u64> = HashMap::new();
    let mut total_events: u64 = 0;
    let started_at = Instant::now();

    let mut status_tick = tokio::time::interval(Duration::from_secs(5));
    status_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    status_tick.tick().await; // consume immediate tick

    let run_deadline = if args.seconds > 0 {
        Some(tokio::time::sleep(Duration::from_secs(args.seconds)))
    } else {
        None
    };
    tokio::pin!(run_deadline);

    loop {
        tokio::select! {
            sig = shutdown.recv() => {
                println!("Received {sig}, shutting down ingest...");
                break;
            }
            _ = async {
                if let Some(ref mut d) = run_deadline.as_mut().as_pin_mut() {
                    d.await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {
                break;
            }
            _ = status_tick.tick() => {
                let elapsed_s = started_at.elapsed().as_secs_f64().max(0.001);
                let active_venues = active_venue_count([
                    &per_venue_bbo,
                    &per_venue_book,
                    &per_venue_trades,
                    &per_venue_extra,
                ]);
                let rate_per_s = total_events as f64 / elapsed_s;
                match status {
                    StatusOutput::Text => println!(
                        "[ingest {:>5.1}s] events={} ({:.0}/s) active_venues={}/{}",
                        elapsed_s,
                        total_events,
                        rate_per_s,
                        active_venues,
                        venues.len()
                    ),
                    StatusOutput::Structured => tracing::info!(
                        target: OPERATOR_TARGET,
                        elapsed_s,
                        events = total_events,
                        rate_per_s,
                        active_venues,
                        venues = venues.len(),
                        "ingest status"
                    ),
                }
            }
            _ = observability::tick(&mut telemetry) => {
                if let Some(t) = telemetry.as_mut() {
                    t.publish_venue_stats(observability::wall_ms(&clock), &handle.take_interval_snapshot());
                }
            }
            maybe_ev = rx.recv() => {
                let Some(ev) = maybe_ev else {
                    break;
                };
                total_events += 1;
                if let Some(t) = telemetry.as_mut() {
                    t.observe(&ev);
                }
                count_event(&ev.venue, &ev.payload, &mut per_venue_bbo, &mut per_venue_book, &mut per_venue_trades, &mut per_venue_extra);
            }
        }
    }

    let final_stats = handle.shutdown().await;
    while let Ok(ev) = rx.try_recv() {
        total_events += 1;
        if let Some(t) = telemetry.as_mut() {
            t.observe(&ev);
        }
        count_event(
            &ev.venue,
            &ev.payload,
            &mut per_venue_bbo,
            &mut per_venue_book,
            &mut per_venue_trades,
            &mut per_venue_extra,
        );
    }

    let elapsed_s = started_at.elapsed().as_secs_f64().max(0.001);
    println!();
    println!(
        "Ingest Summary: elapsed={:.2}s total_events={} ({:.1}/s)",
        elapsed_s,
        total_events,
        total_events as f64 / elapsed_s
    );
    println!(
        "{:<16} {:>8} {:>8} {:>8} {:>8} {:>8} {:>7} {:>6} {:>16} {:>6} {:>26} {:>10}",
        "VENUE",
        "ACCEPTED",
        "BBO/BK",
        "TRADES",
        "FUND/LIQ",
        "DUPS",
        "DEDUP%",
        "P_ERR",
        "CONN_WINS",
        "CHURNS",
        "SAVED p50/p95/p99 (us)",
        "PARSE p50"
    );
    println!("{}", "-".repeat(142));

    for venue in &venues {
        let Some(s) = final_stats.get(venue) else {
            continue;
        };
        let bbo_bk = per_venue_bbo.get(venue).copied().unwrap_or(0)
            + per_venue_book.get(venue).copied().unwrap_or(0);
        let trades = per_venue_trades.get(venue).copied().unwrap_or(0);
        let extra = per_venue_extra.get(venue).copied().unwrap_or(0);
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
            "{:<16} {:>8} {:>8} {:>8} {:>8} {:>8} {:>6.1}% {:>6} {:>16} {:>6} {:>26} {:>8.1}us",
            venue.as_str(),
            s.accepted,
            bbo_bk,
            trades,
            extra,
            s.duplicates_dropped,
            s.dedup_ratio * 100.0,
            s.parse_errors,
            wins_str,
            s.shard_churns,
            saved_str,
            s.parse_p50_us
        );
    }

    if let Some(mut t) = telemetry {
        t.publish_venue_stats(observability::wall_ms(&clock), &final_stats);
        t.finish().await;
    }

    Ok(())
}

/// Venues that delivered any market data so far (book, BBO, trades or extra streams).
fn active_venue_count(per_venue: [&HashMap<VenueId, u64>; 4]) -> usize {
    per_venue
        .iter()
        .flat_map(|counts| counts.keys())
        .collect::<HashSet<_>>()
        .len()
}

fn count_event(
    venue: &VenueId,
    payload: &MarketEvent,
    bbo: &mut HashMap<VenueId, u64>,
    book: &mut HashMap<VenueId, u64>,
    trades: &mut HashMap<VenueId, u64>,
    extra: &mut HashMap<VenueId, u64>,
) {
    match payload {
        MarketEvent::Bbo { .. } => *bbo.entry(*venue).or_default() += 1,
        MarketEvent::BookSnapshot { .. } | MarketEvent::BookDelta { .. } => {
            *book.entry(*venue).or_default() += 1;
        }
        MarketEvent::Trade { .. } => *trades.entry(*venue).or_default() += 1,
        MarketEvent::MarkFunding { .. }
        | MarketEvent::Liquidation { .. }
        | MarketEvent::OpenInterest { .. }
        | MarketEvent::VolatilityIndex { .. } => *extra.entry(*venue).or_default() += 1,
        MarketEvent::FeedStatus { .. } => {}
    }
}
