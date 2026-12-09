mod commands;
mod common;
mod observability;

use std::process::ExitCode;

use anyhow::Result;
use clap::{Parser, Subcommand};

#[derive(Parser, Debug)]
#[command(
    name = "mm",
    version,
    about = "Ultra-low-latency multi-venue crypto market data, recording, replay & shadow-trading CLI"
)]
struct Cli {
    #[command(flatten)]
    log: observability::LogArgs,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// List all 18 implemented venues, leader/long-tail categories, and default retail fees.
    Venues(commands::venues::VenuesArgs),
    /// Stream live market data with N-way WS connection racing and O(1) packet deduplication.
    Ingest(commands::ingest::IngestArgs),
    /// Record live deduplicated market data into rotated `.mmtick.zst` zstd segments.
    Record(commands::record::RecordArgs),
    /// Upload finalized `.mmtick.zst` segments to Cloudflare R2 (strictly from env, never deletes data).
    #[command(name = "ship-r2")]
    ShipR2(commands::ship::ShipR2Args),
    /// Inspect per-venue/symbol counts, time range, compression ratio, and bytes/event.
    Inspect(commands::analyze::InspectArgs),
    /// Stream `.mmtick.zst` segments to CSV or NDJSON for DuckDB/Polars/Python research.
    Export(commands::analyze::ExportArgs),
    /// Profile stage latencies (wire->parse, parse->dedup, clock skew), conn race wins, and stalls.
    Profile(commands::analyze::ProfileArgs),
    /// Estimate cross-venue price discovery leaderboard and directed leader -> follower pairs.
    #[command(name = "lead-lag")]
    LeadLag(commands::analyze::LeadLagArgs),
    /// Deterministically replay `.mmtick.zst` recordings through strategies, simulator, and stress suite.
    Replay(commands::replay::ReplayArgs),
    /// Run live shadow trading against real multi-venue feeds with HardRiskGuard and MarkoutEngine.
    Shadow(commands::shadow::ShadowArgs),
    /// Mine microstructure & cross-venue weak signals and test orthogonal Ridge/greedy stacking OOS.
    #[command(name = "signal-mine")]
    SignalMine(commands::signal_mine::SignalMineArgs),
    /// Zoom into a recording: nanosecond event tape around a moment, or `--anomalies` to rank
    /// latency spikes, stalls, cross-venue crossed books, and sharp moves with follower order.
    Zoom(commands::zoom::ZoomArgs),
    /// Inspect, validate and sync the epistemic knowledge base (`knowledge/*.md`).
    Kb(commands::kb::KbArgs),
    /// Append-only experiment ledger (`experiments/ledger.jsonl`).
    Ledger(commands::ledger::LedgerArgs),
    /// Endpoint discovery, per-IP fingerprinting, WS racing, market scanning, exec-surface modeling.
    Probe(commands::probe::ProbeArgs),
    /// Pure-Rust DeFi engine: strategy listing, multi-RPC probing, offline replay, shadow & live execution.
    Defi(commands::defi::DefiArgs),
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    let log = cli.log.resolve();
    let _log_guard = match observability::init_logging(&log) {
        Ok(guard) => guard,
        Err(err) => {
            eprintln!("Error: {err:?}");
            return ExitCode::FAILURE;
        }
    };
    match run(cli.command).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            observability::report_failure(&log, &err);
            ExitCode::FAILURE
        }
    }
}

async fn run(command: Command) -> Result<()> {
    match command {
        Command::Venues(args) => commands::venues::run(args),
        Command::Ingest(args) => commands::ingest::run(args).await,
        Command::Record(args) => commands::record::run(args).await,
        Command::ShipR2(args) => commands::ship::run(args).await,
        Command::Inspect(args) => commands::analyze::run_inspect(args),
        Command::Export(args) => commands::analyze::run_export(args),
        Command::Profile(args) => commands::analyze::run_profile(args),
        Command::LeadLag(args) => commands::analyze::run_lead_lag(args),
        Command::Replay(args) => commands::replay::run(args),
        Command::Shadow(args) => commands::shadow::run(args).await,
        Command::SignalMine(args) => commands::signal_mine::run(args),
        Command::Zoom(args) => commands::zoom::run(args).await,
        Command::Kb(args) => commands::kb::run(args).await,
        Command::Ledger(args) => commands::ledger::run(args),
        Command::Probe(args) => commands::probe::run(args).await,
        Command::Defi(args) => commands::defi::run(args).await,
    }
}
