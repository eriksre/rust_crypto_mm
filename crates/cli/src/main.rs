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
    /// List all implemented venues, leader/long-tail categories, and default retail fees.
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
    /// `$30-$40`-capped live canary on Lighter or Gate (or `--dry-run` on paper fills). Live needs
    /// `--i-accept-live-trading` AND `MM_LIVE_TRADING_APPROVED=1`; any risk halt exits 42.
    Trade(commands::trade::TradeArgs),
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
    let status = observability::StatusOutput::for_format(log.format);
    match run(cli.command, status).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            observability::report_failure(&log, &err);
            ExitCode::from(exit_status_for(&err))
        }
    }
}

const _: () = assert!(
    mm_risk::RISK_HALT_EXIT_CODE > 1 && mm_risk::RISK_HALT_EXIT_CODE <= u8::MAX as i32,
    "RISK_HALT_EXIT_CODE must be a distinct non-failure u8 process status"
);

/// A live command stopped because a risk kill-switch halted trading. `main` exits with
/// [`mm_risk::RISK_HALT_EXIT_CODE`] (`42`) so `RestartPreventExitStatus=42` in
/// `mm-engine.service` keeps a halted engine down instead of restarting it every few seconds.
#[derive(Debug)]
pub(crate) struct RiskHaltExit {
    pub(crate) reason: String,
}

impl std::fmt::Display for RiskHaltExit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "risk kill-switch halted live trading ({}); exiting with status {} so it is not restarted",
            self.reason,
            mm_risk::RISK_HALT_EXIT_CODE
        )
    }
}

impl std::error::Error for RiskHaltExit {}

/// Process status for a failed command: [`mm_risk::RISK_HALT_EXIT_CODE`] for a risk halt
/// (also when wrapped in context), `1` for every other failure.
fn exit_status_for(err: &anyhow::Error) -> u8 {
    if err.downcast_ref::<RiskHaltExit>().is_some() {
        mm_risk::RISK_HALT_EXIT_CODE as u8
    } else {
        1
    }
}

async fn run(command: Command, status: observability::StatusOutput) -> Result<()> {
    match command {
        Command::Venues(args) => commands::venues::run(args),
        Command::Ingest(args) => commands::ingest::run(args, status).await,
        Command::Record(args) => commands::record::run(args, status).await,
        Command::ShipR2(args) => commands::ship::run(args).await,
        Command::Inspect(args) => commands::analyze::run_inspect(args),
        Command::Export(args) => commands::analyze::run_export(args),
        Command::Profile(args) => commands::analyze::run_profile(args),
        Command::LeadLag(args) => commands::analyze::run_lead_lag(args),
        Command::Replay(args) => commands::replay::run(args),
        Command::Shadow(args) => commands::shadow::run(args, status).await,
        Command::SignalMine(args) => commands::signal_mine::run(args),
        Command::Zoom(args) => commands::zoom::run(args).await,
        Command::Kb(args) => commands::kb::run(args).await,
        Command::Ledger(args) => commands::ledger::run(args),
        Command::Probe(args) => commands::probe::run(args).await,
        Command::Defi(args) => commands::defi::run(args).await,
        Command::Trade(args) => commands::trade::run(args, status).await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::Context;

    #[test]
    fn risk_halts_exit_with_the_systemd_no_restart_status_and_other_failures_with_1() {
        let halt: anyhow::Error = RiskHaltExit {
            reason: "daily loss reached $35".into(),
        }
        .into();
        assert_eq!(exit_status_for(&halt), 42);

        let wrapped = Err::<(), _>(halt).context("mm defi run").unwrap_err();
        assert_eq!(
            exit_status_for(&wrapped),
            42,
            "context must not hide a risk halt"
        );

        let other = anyhow::anyhow!("RPC connection refused");
        assert_eq!(exit_status_for(&other), 1);
    }
}
