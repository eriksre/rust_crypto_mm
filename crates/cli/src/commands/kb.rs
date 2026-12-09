use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use clap::{Args, Subcommand};
use mm_telemetry::control_plane::RetryPolicy;
use mm_telemetry::kb::{KnowledgeBase, push_sync, sync_request_bodies};
use mm_telemetry::{ApiToken, ControlPlaneEndpoint};

use crate::observability::{CONTROL_PLANE_URL_ENV, TELEMETRY_URL_ENV, control_plane_url};

#[derive(Args, Debug)]
pub struct KbArgs {
    #[command(subcommand)]
    pub command: KbCommand,
}

#[derive(Subcommand, Debug)]
pub enum KbCommand {
    /// Count entries per epistemic status and list the most recently added IDs.
    Status(KbStatusArgs),
    /// Validate IDs, required per-status fields, dates and Worker size limits; non-zero exit on any issue.
    Validate(KbValidateArgs),
    /// Push validated entries to the control plane (`POST /api/knowledge/sync`, upsert-only).
    Sync(KbSyncArgs),
}

#[derive(Args, Debug)]
pub struct KbStatusArgs {
    /// Knowledge directory containing measured.md, assumptions.md, hypotheses.md, refuted.md.
    #[arg(long, default_value = "knowledge")]
    pub dir: PathBuf,
    /// Recent IDs to show per status.
    #[arg(long, default_value_t = 5)]
    pub recent: usize,
    /// Emit machine-readable JSON.
    #[arg(long)]
    pub json: bool,
}

#[derive(Args, Debug)]
pub struct KbValidateArgs {
    #[arg(long, default_value = "knowledge")]
    pub dir: PathBuf,
    /// Emit issues as a JSON array.
    #[arg(long)]
    pub json: bool,
}

#[derive(Args, Debug)]
pub struct KbSyncArgs {
    #[arg(long, default_value = "knowledge")]
    pub dir: PathBuf,
    /// Control-plane Worker base URL (same Worker as telemetry), else MM_TELEMETRY_URL or
    /// MM_CONTROL_PLANE_URL. Token comes from MM_API_TOKEN.
    #[arg(long)]
    pub url: Option<String>,
    /// Print the exact request payload(s) to stdout instead of sending.
    #[arg(long)]
    pub dry_run: bool,
    /// Per-request HTTP timeout in seconds.
    #[arg(long, default_value_t = 15)]
    pub timeout_secs: u64,
}

pub async fn run(args: KbArgs) -> Result<()> {
    match args.command {
        KbCommand::Status(a) => status(a),
        KbCommand::Validate(a) => validate(a),
        KbCommand::Sync(a) => sync(a).await,
    }
}

fn status(args: KbStatusArgs) -> Result<()> {
    let kb = KnowledgeBase::load(&args.dir)?;
    let summary = kb.summary(args.recent);
    if args.json {
        println!("{}", serde_json::to_string_pretty(&summary)?);
        return Ok(());
    }
    println!(
        "Knowledge base: {} ({} entries)",
        args.dir.display(),
        summary.total
    );
    println!("{:<12} {:>5}  RECENT", "STATUS", "COUNT");
    for s in &summary.by_status {
        println!(
            "{:<12} {:>5}  {}",
            s.status.as_str(),
            s.count,
            s.recent_ids.join(", ")
        );
    }
    if summary.issues > 0 {
        println!(
            "\n{} validation issue(s): run `mm kb validate` for details",
            summary.issues
        );
    } else {
        println!("\nValidation: clean");
    }
    Ok(())
}

fn validate(args: KbValidateArgs) -> Result<()> {
    let kb = KnowledgeBase::load(&args.dir)?;
    let issues = kb.validate();
    if args.json {
        println!("{}", serde_json::to_string_pretty(&issues)?);
    } else {
        for issue in &issues {
            println!("{issue}");
        }
    }
    if !issues.is_empty() {
        bail!(
            "knowledge base {} has {} validation issue(s)",
            args.dir.display(),
            issues.len()
        );
    }
    if !args.json {
        println!(
            "OK: {} entries valid in {}",
            kb.entries().len(),
            args.dir.display()
        );
    }
    Ok(())
}

async fn sync(args: KbSyncArgs) -> Result<()> {
    if args.timeout_secs == 0 {
        bail!("--timeout-secs must be >= 1");
    }
    if args.dry_run {
        let entries = KnowledgeBase::load(&args.dir)?.sync_entries()?;
        let bodies = sync_request_bodies(&entries);
        for (_, body) in &bodies {
            println!("{}", String::from_utf8_lossy(body));
        }
        eprintln!(
            "dry-run: {} entries in {} request(s); nothing sent",
            entries.len(),
            bodies.len()
        );
        return Ok(());
    }

    // Destination and credentials are checked before the knowledge base is read, so a
    // misconfigured sync fails the same way whatever the knowledge base holds.
    let url = control_plane_url(args.url.as_deref(), "--url")?.with_context(|| {
        format!(
            "--url (or {TELEMETRY_URL_ENV} / {CONTROL_PLANE_URL_ENV}) is required unless --dry-run"
        )
    })?;
    let endpoint = ControlPlaneEndpoint::parse(&url.url)
        .with_context(|| format!("control-plane URL from {}", url.source))?;
    let token = ApiToken::from_env()?;
    let entries = KnowledgeBase::load(&args.dir)?.sync_entries()?;
    let report = push_sync(
        &endpoint,
        &token,
        &entries,
        Duration::from_secs(args.timeout_secs),
        RetryPolicy {
            max_attempts: 3,
            initial_backoff: Duration::from_millis(500),
            max_backoff: Duration::from_secs(5),
        },
    )
    .await?;
    println!(
        "Synced {} knowledge entries to {} in {} request(s)",
        report.entries,
        endpoint.knowledge_sync_url(),
        report.requests
    );
    Ok(())
}
