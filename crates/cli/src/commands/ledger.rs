use std::path::PathBuf;

use anyhow::Result;
use clap::{Args, Subcommand};
use mm_telemetry::ledger::{
    self, DEFAULT_LEDGER_PATH, GitState, LedgerEntry, ListFilter, NewRun, Verdict,
    parse_metrics_json,
};

#[derive(Args, Debug)]
pub struct LedgerArgs {
    #[command(subcommand)]
    pub command: LedgerCommand,
}

#[derive(Subcommand, Debug)]
pub enum LedgerCommand {
    /// Append one experiment run (never rewrites or deletes earlier runs).
    Log(LedgerLogArgs),
    /// Show the most recent runs, optionally filtered by verdict.
    List(LedgerListArgs),
}

#[derive(Args, Debug)]
pub struct LedgerLogArgs {
    /// Ledger file (JSONL, append-only).
    #[arg(long, default_value = DEFAULT_LEDGER_PATH)]
    pub ledger: PathBuf,
    /// Exact command that produced the result.
    #[arg(long)]
    pub command: String,
    /// Verdict: confirmed | refuted | inconclusive | baseline | invalid.
    #[arg(long)]
    pub verdict: Verdict,
    /// Dataset / recording window the run used.
    #[arg(long)]
    pub dataset: Option<String>,
    #[arg(long)]
    pub venue: Option<String>,
    #[arg(long)]
    pub symbol: Option<String>,
    /// Result metrics as a JSON object, e.g. '{"net_bps":1.2,"n":4310}'.
    #[arg(long)]
    pub metrics_json: Option<String>,
    #[arg(long)]
    pub notes: Option<String>,
    /// Commit to attribute the run to (default: `git rev-parse HEAD` of the current directory).
    #[arg(long)]
    pub git_sha: Option<String>,
}

#[derive(Args, Debug)]
pub struct LedgerListArgs {
    #[arg(long, default_value = DEFAULT_LEDGER_PATH)]
    pub ledger: PathBuf,
    /// Most recent N matching runs.
    #[arg(long, default_value_t = 20)]
    pub limit: usize,
    #[arg(long)]
    pub verdict: Option<Verdict>,
    /// Emit a JSON array.
    #[arg(long)]
    pub json: bool,
}

pub fn run(args: LedgerArgs) -> Result<()> {
    match args.command {
        LedgerCommand::Log(a) => log(a),
        LedgerCommand::List(a) => list(a),
    }
}

fn log(args: LedgerLogArgs) -> Result<()> {
    let git = match args.git_sha.as_deref() {
        Some(sha) => GitState::explicit(sha)?,
        None => GitState::detect(&std::env::current_dir()?)?,
    };
    let metrics_json = args
        .metrics_json
        .as_deref()
        .map(parse_metrics_json)
        .transpose()?;
    let entry = ledger::append(
        &args.ledger,
        NewRun {
            git,
            command: args.command,
            dataset: args.dataset,
            venue: args.venue,
            symbol: args.symbol,
            metrics_json,
            verdict: args.verdict,
            notes: args.notes,
        },
    )?;
    println!("{}", serde_json::to_string(&entry)?);
    eprintln!("logged run {} to {}", entry.run_id, args.ledger.display());
    Ok(())
}

fn list(args: LedgerListArgs) -> Result<()> {
    let entries = ledger::list(
        &args.ledger,
        ListFilter {
            verdict: args.verdict,
            limit: args.limit,
        },
    )?;
    if args.json {
        println!("{}", serde_json::to_string_pretty(&entries)?);
        return Ok(());
    }
    println!(
        "{:<24} {:<36} {:<12} {:<9} {:<16} {:<10} COMMAND",
        "TS_UTC", "RUN_ID", "VERDICT", "GIT", "VENUE", "SYMBOL"
    );
    for e in &entries {
        print_row(e);
    }
    println!(
        "{} run(s) shown from {}",
        entries.len(),
        args.ledger.display()
    );
    Ok(())
}

fn print_row(e: &LedgerEntry) {
    let short_sha: String = e.git_sha.chars().take(7).collect();
    let git = match e.git_dirty {
        Some(true) => format!("{short_sha}+"),
        _ => short_sha,
    };
    let command: String = e.command.chars().take(80).collect();
    println!(
        "{:<24} {:<36} {:<12} {:<9} {:<16} {:<10} {}",
        e.ts_utc,
        e.run_id,
        e.verdict.as_str(),
        git,
        e.venue.as_deref().unwrap_or("-"),
        e.symbol.as_deref().unwrap_or("-"),
        command
    );
}
