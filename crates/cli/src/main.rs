use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use clap::{Args, Parser, Subcommand};
use mm_core::{MarketEvent, MonotonicClock, SymbolRegistry, VenueId};
use mm_ingest::{MultiConnRacer, RacerConfig, adapter_for_venue, implemented_venues};
use tracing_subscriber::EnvFilter;

#[derive(Parser, Debug)]
#[command(
    name = "mm",
    version,
    about = "Ultra-low-latency multi-venue crypto market data & market-making CLI"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Stream live market data with N-way WS connection racing and O(1) packet deduplication.
    Ingest(IngestArgs),
    /// Record deduplicated live market data into a zstd-framed `.mmtick` archive.
    Record(RecordArgs),
    /// Replay a `.mmtick` archive through a deterministic strategy/fill simulator.
    Replay(ReplayArgs),
    /// Inspect latency histograms and wire/parse/dedup timings on a `.mmtick` recording.
    Profile(ProfileArgs),
    /// Estimate cross-venue lead-lag structure from a `.mmtick` recording.
    LeadLag(LeadLagArgs),
    /// Compute post-fill markout curves across horizons.
    Markouts(MarkoutsArgs),
}

#[derive(Args, Debug)]
struct IngestArgs {
    /// Comma-separated venues (e.g. binance-futures,bybit-linear,okx-swap).
    #[arg(long, value_delimiter = ',', required = true)]
    venues: Vec<String>,

    /// Comma-separated canonical symbols (e.g. BTC-USDT,SOL-USDT).
    #[arg(long, value_delimiter = ',', required = true)]
    symbols: Vec<String>,

    /// Independent WS connections raced per venue (`1..=4`).
    #[arg(long, default_value_t = 2)]
    conns: u8,

    /// Duration in seconds to run (`0` = run until Ctrl-C).
    #[arg(long, default_value_t = 10)]
    seconds: u64,
}

#[derive(Args, Debug)]
struct RecordArgs {
    #[arg(long, value_delimiter = ',', required = true)]
    venues: Vec<String>,
    #[arg(long, value_delimiter = ',', required = true)]
    symbols: Vec<String>,
    #[arg(long, default_value_t = 2)]
    conns: u8,
    #[arg(long, default_value_t = 60)]
    seconds: u64,
    #[arg(long)]
    output: PathBuf,
    #[arg(long, default_value_t = 3)]
    zstd_level: i32,
}

#[derive(Args, Debug)]
struct ReplayArgs {
    #[arg(long)]
    input: PathBuf,
}

#[derive(Args, Debug)]
struct ProfileArgs {
    #[arg(long)]
    input: PathBuf,
}

#[derive(Args, Debug)]
struct LeadLagArgs {
    #[arg(long)]
    input: PathBuf,
}

#[derive(Args, Debug)]
struct MarkoutsArgs {
    #[arg(long)]
    input: PathBuf,
}

#[tokio::main]
async fn main() -> Result<()> {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("warn"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .init();

    let cli = Cli::parse();
    match cli.command {
        Command::Ingest(args) => run_ingest(args).await,
        Command::Record(args) => run_record(args).await,
        Command::Replay(args) => {
            bail!(
                "replay subcommand shell ready for Wave 3 (input: {})",
                args.input.display()
            )
        }
        Command::Profile(args) => run_profile(args),
        Command::LeadLag(args) => {
            bail!(
                "lead-lag subcommand shell ready for Wave 3 (input: {})",
                args.input.display()
            )
        }
        Command::Markouts(args) => {
            bail!(
                "markouts subcommand shell ready for Wave 3 (input: {})",
                args.input.display()
            )
        }
    }
}

fn resolve_venues_and_adapters(
    venue_names: &[String],
) -> Result<(Vec<VenueId>, Vec<Arc<dyn mm_ingest::VenueAdapter>>)> {
    let mut venues = Vec::with_capacity(venue_names.len());
    let mut adapters = Vec::with_capacity(venue_names.len());
    for raw in venue_names {
        let venue: VenueId = raw
            .parse()
            .with_context(|| format!("unknown venue '{raw}'"))?;
        let adapter = adapter_for_venue(venue).ok_or_else(|| {
            let avail: Vec<&str> = implemented_venues().iter().map(|v| v.as_str()).collect();
            anyhow::anyhow!(
                "venue '{}' adapter not yet wired (currently available: {})",
                venue,
                avail.join(", ")
            )
        })?;
        venues.push(venue);
        adapters.push(adapter);
    }
    Ok((venues, adapters))
}

async fn run_ingest(args: IngestArgs) -> Result<()> {
    if args.conns == 0 || args.conns > 4 {
        bail!("--conns must be in 1..=4, got {}", args.conns);
    }
    let (venues, adapters) = resolve_venues_and_adapters(&args.venues)?;
    let registry = Arc::new(
        SymbolRegistry::from_symbols(&args.symbols)
            .context("invalid symbol in --symbols (expected canonical BASE-USDT)")?,
    );
    let canonical_symbols: Vec<String> = registry
        .all_ids()
        .into_iter()
        .filter_map(|id| registry.name(id).map(ToString::to_string))
        .collect();

    let clock = MonotonicClock::new();
    let cfg = RacerConfig {
        conns_per_venue: args.conns,
        ..RacerConfig::default()
    };

    println!(
        "Starting multi-venue ingest: venues=[{}] symbols=[{}] conns/venue={} duration={}s",
        venues
            .iter()
            .map(|v| v.as_str())
            .collect::<Vec<_>>()
            .join(","),
        canonical_symbols.join(","),
        args.conns,
        args.seconds
    );

    let racer = MultiConnRacer::new(cfg, clock, registry.clone(), canonical_symbols, adapters)
        .map_err(|e| anyhow::anyhow!(e))?;
    let (mut rx, handle) = racer.start();

    let mut per_venue_bbo: HashMap<VenueId, u64> = HashMap::new();
    let mut per_venue_book: HashMap<VenueId, u64> = HashMap::new();
    let mut per_venue_trades: HashMap<VenueId, u64> = HashMap::new();

    let run_deadline = if args.seconds > 0 {
        Some(tokio::time::sleep(Duration::from_secs(args.seconds)))
    } else {
        None
    };
    tokio::pin!(run_deadline);

    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                println!("Received Ctrl-C, shutting down...");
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
            maybe_ev = rx.recv() => {
                let Some(ev) = maybe_ev else {
                    break;
                };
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

    let final_stats = handle.shutdown().await;
    // Drain any buffered events left in channel.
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

    for venue in &venues {
        let Some(s) = final_stats.get(venue) else {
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
    }

    Ok(())
}

async fn run_record(args: RecordArgs) -> Result<()> {
    use mm_core::TickSink;
    use mm_recorder::{ArchiveHeader, FORMAT_VERSION_V1, TickWriter};

    let (venues, adapters) = resolve_venues_and_adapters(&args.venues)?;
    let registry = Arc::new(
        SymbolRegistry::from_symbols(&args.symbols)
            .context("invalid symbol in --symbols (expected canonical BASE-USDT)")?,
    );
    let canonical_symbols: Vec<String> = registry
        .all_ids()
        .into_iter()
        .filter_map(|id| registry.name(id).map(ToString::to_string))
        .collect();

    let clock = MonotonicClock::new();
    let header = ArchiveHeader {
        version: FORMAT_VERSION_V1,
        created_wall_ns: clock.origin_wall_ns(),
        symbols: canonical_symbols.clone(),
    };
    let mut writer = TickWriter::create(&args.output, &header, args.zstd_level)
        .with_context(|| format!("failed to create {}", args.output.display()))?;

    let cfg = RacerConfig {
        conns_per_venue: args.conns,
        ..RacerConfig::default()
    };
    let racer = MultiConnRacer::new(cfg, clock, registry, canonical_symbols, adapters)
        .map_err(|e| anyhow::anyhow!(e))?;
    let (mut rx, handle) = racer.start();

    let deadline = tokio::time::sleep(Duration::from_secs(args.seconds));
    tokio::pin!(deadline);

    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => break,
            _ = &mut deadline => break,
            maybe_ev = rx.recv() => {
                let Some(ev) = maybe_ev else { break; };
                writer.write_event(&ev).context("failed to write tick event")?;
            }
        }
    }

    let _stats = handle.shutdown().await;
    while let Ok(ev) = rx.try_recv() {
        writer.write_event(&ev).context("failed to write buffered tick event")?;
    }
    let total = writer.finish().context("failed to finalize mmtick archive")?;
    println!(
        "Recorded {total} events from {} venue(s) to {}",
        venues.len(),
        args.output.display()
    );
    Ok(())
}

fn run_profile(args: ProfileArgs) -> Result<()> {
    use mm_metrics::LatencySummary;
    use mm_recorder::TickReader;

    let mut reader = TickReader::open(&args.input)
        .with_context(|| format!("failed to open {}", args.input.display()))?;
    let mut parse_lat = LatencySummary::new();
    let mut dedup_lat = LatencySummary::new();
    let mut total_events: u64 = 0;

    while let Some(ev) = reader.next_event().context("failed to read tick event")? {
        total_events += 1;
        let parse_ns = ev.timings.parse_latency_ns();
        if parse_ns > 0 {
            parse_lat.record_ns(parse_ns);
        }
        let dedup_ns = ev.timings.dedup_latency_ns();
        if dedup_ns > 0 {
            dedup_lat.record_ns(dedup_ns);
        }
    }

    let p = parse_lat.snapshot();
    let d = dedup_lat.snapshot();
    println!(
        "Archive: {} (v{}, symbols={:?}, events={total_events})",
        args.input.display(),
        reader.header().version,
        reader.header().symbols
    );
    println!(
        "Parse latency (us): p50={:.2} p95={:.2} p99={:.2} max={:.2} (n={})",
        p.p50_us, p.p95_us, p.p99_us, p.max_us, p.count
    );
    println!(
        "Dedup latency (us): p50={:.2} p95={:.2} p99={:.2} max={:.2} (n={})",
        d.p50_us, d.p95_us, d.p99_us, d.max_us, d.count
    );
    Ok(())
}
