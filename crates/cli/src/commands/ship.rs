use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use clap::Args;
use mm_recorder::{R2Config, R2Shipper, ShipReport};
use tokio::sync::watch;

use crate::common::{fmt_bytes, shutdown_signal};

#[derive(Args, Debug)]
pub struct ShipR2Args {
    /// Local directory containing finalized `.mmtick.zst` segments.
    #[arg(long, default_value = "./recordings")]
    pub dir: PathBuf,

    /// Logical object key prefix inside the R2 bucket (e.g. `ticks` or `ticks/tokyo-1`).
    #[arg(long, default_value = "ticks")]
    pub prefix: String,

    /// Continuously watch `--dir` and upload newly finalized segments until Ctrl-C / SIGTERM.
    #[arg(long)]
    pub watch: bool,

    /// Poll interval in seconds when `--watch` is enabled.
    #[arg(long, default_value_t = 30)]
    pub interval_secs: u64,
}

pub async fn run(args: ShipR2Args) -> Result<()> {
    if args.interval_secs == 0 {
        bail!("--interval-secs must be >= 1");
    }
    if !args.dir.exists() {
        bail!("recording directory does not exist: {}", args.dir.display());
    }
    if !args.dir.is_dir() {
        bail!("--dir must be a directory: {}", args.dir.display());
    }

    // Load R2 credentials strictly from environment variables; fail loudly if any are missing.
    let cfg = R2Config::from_env(&args.prefix).context(
        "R2 configuration invalid or incomplete (required env vars: R2_ACCOUNT_ID, R2_ACCESS_KEY_ID, R2_SECRET_ACCESS_KEY, R2_BUCKET; optional: R2_ENDPOINT)",
    )?;
    let bucket = cfg.bucket.clone();
    let prefix = cfg.prefix.clone();

    let shipper = R2Shipper::for_dir(cfg, &args.dir)
        .with_context(|| format!("failed to initialize R2Shipper for {}", args.dir.display()))?;

    println!(
        "R2 shipper initialized: dir={} bucket={} prefix={} mode={} (local files are never deleted)",
        args.dir.display(),
        bucket,
        if prefix.is_empty() { "<root>" } else { &prefix },
        if args.watch {
            format!("watch ({}s)", args.interval_secs)
        } else {
            "once".to_string()
        }
    );

    let report = if args.watch {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let sig_task = tokio::spawn(async move {
            let sig = shutdown_signal().await;
            println!("Received {sig}, running final R2 sweep before exit...");
            let _ = shutdown_tx.send(true);
        });

        let res = shipper
            .run_watch_loop(
                args.dir.clone(),
                Duration::from_secs(args.interval_secs),
                shutdown_rx,
            )
            .await
            .context("R2 watch loop failed");
        sig_task.abort();
        res?
    } else {
        shipper
            .ship_dir_once(&args.dir)
            .await
            .context("R2 directory upload pass failed")?
    };

    print_ship_report(&report);

    if !report.failed.is_empty() {
        bail!(
            "{} segment upload(s) failed (see errors above)",
            report.failed.len()
        );
    }

    Ok(())
}

fn print_ship_report(report: &ShipReport) {
    let total_bytes: u64 = report.uploaded.iter().map(|r| r.size_bytes).sum();
    println!(
        "R2 Ship Summary: uploaded={} ({}) | skipped={} | failed={}",
        report.uploaded.len(),
        fmt_bytes(total_bytes),
        report.skipped,
        report.failed.len()
    );
    for rec in &report.uploaded {
        println!(
            "  [OK]   {} -> {} ({})",
            rec.filename,
            rec.object_key,
            fmt_bytes(rec.size_bytes)
        );
    }
    for (path, err) in &report.failed {
        eprintln!("  [FAIL] {}: {err}", path.display());
    }
}
