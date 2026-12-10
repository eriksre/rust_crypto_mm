use std::path::PathBuf;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use clap::Args;
use mm_core::MonotonicClock;
use mm_ingest::{MultiConnRacer, RacerConfig};
use mm_recorder::{AsyncTickRecorder, RecorderConfig};
use mm_telemetry::logging::OPERATOR_TARGET;

use crate::common::{
    ExtraStreamArgs, PinWsArgs, build_symbol_registry, fmt_bytes, resolve_venues_and_adapters,
    shutdown_signal, validate_conns,
};
use crate::observability::{self, LiveTelemetry, StatusOutput, TelemetryArgs};

#[derive(Args, Debug)]
pub struct RecordArgs {
    /// Venues or presets: `all`, `leaders`, `long-tail`, or comma-separated venue names.
    #[arg(long, value_delimiter = ',', required = true)]
    pub venues: Vec<String>,

    /// Comma-separated canonical symbols (e.g. BTC-USDT,ETH-USDT,SOL-USDT).
    #[arg(long, value_delimiter = ',', required = true)]
    pub symbols: Vec<String>,

    /// Independent WS connections raced per venue (`1..=4`).
    #[arg(long, default_value_t = 2)]
    pub conns: u8,

    /// Output directory where rotated `.mmtick.zst` segments are finalized.
    #[arg(long, default_value = "./recordings")]
    pub out_dir: PathBuf,

    /// Rotate segment once uncompressed bytes reach this size in MiB.
    #[arg(long, default_value_t = 64)]
    pub segment_mb: u64,

    /// Rotate segment once open duration reaches this many seconds.
    #[arg(long, default_value_t = 300)]
    pub segment_secs: u64,

    /// Total duration in seconds to record (`0` = run until Ctrl-C / SIGTERM).
    #[arg(long, default_value_t = 30)]
    pub seconds: u64,

    /// Zstd compression level (`1..=22`).
    #[arg(long, default_value_t = 3)]
    pub zstd_level: i32,

    /// Filename prefix for rotated segments (ASCII alphanumeric, `-`, `_`).
    #[arg(long, default_value = "ticks")]
    pub prefix: String,

    #[command(flatten)]
    pub extra: ExtraStreamArgs,

    #[command(flatten)]
    pub pin_ws: PinWsArgs,

    #[command(flatten)]
    pub telemetry: TelemetryArgs,
}

pub async fn run(args: RecordArgs, status: StatusOutput) -> Result<()> {
    validate_conns(args.conns)?;
    if args.segment_mb == 0 {
        bail!("--segment-mb must be >= 1");
    }
    if args.segment_secs == 0 {
        bail!("--segment-secs must be >= 1");
    }
    if !(1..=22).contains(&args.zstd_level) {
        bail!("--zstd-level must be in 1..=22, got {}", args.zstd_level);
    }

    let (venues, adapters) = resolve_venues_and_adapters(&args.venues, args.extra.streams())?;
    let (registry, canonical_symbols) = build_symbol_registry(&args.symbols)?;
    // Fail closed on telemetry and racer misconfiguration before creating any segment files.
    let telemetry_plan = args.telemetry.plan()?;
    let clock = MonotonicClock::new();
    let cfg = RacerConfig {
        conns_per_venue: args.conns,
        pinned_ws_addrs: args.pin_ws.pinned_ws_addrs()?,
        ..RacerConfig::default()
    };
    let racer = MultiConnRacer::new(
        cfg,
        clock,
        registry.clone(),
        canonical_symbols.clone(),
        adapters,
    )
    .map_err(|e| anyhow::anyhow!(e))?;

    let mut rec_cfg = RecorderConfig::new(&args.out_dir);
    rec_cfg.file_prefix = args.prefix.clone();
    rec_cfg.zstd_level = args.zstd_level;
    rec_cfg.max_segment_uncompressed_bytes = args
        .segment_mb
        .checked_mul(1024 * 1024)
        .context("--segment-mb overflowed u64 bytes")?;
    rec_cfg.max_segment_duration = Duration::from_secs(args.segment_secs);

    let recorder = AsyncTickRecorder::from_registry(rec_cfg, &registry).with_context(|| {
        format!(
            "failed to start AsyncTickRecorder in {}",
            args.out_dir.display()
        )
    })?;

    println!(
        "Starting live tick recorder: venues={} symbols=[{}] conns/venue={} out_dir={} rotate={}MiB/{}s zstd={} duration={}",
        venues.len(),
        canonical_symbols.join(","),
        args.conns,
        args.out_dir.display(),
        args.segment_mb,
        args.segment_secs,
        args.zstd_level,
        if args.seconds == 0 {
            "until-signal".to_string()
        } else {
            format!("{}s", args.seconds)
        }
    );

    // Started after every fallible setup step, so an early error never strands its sender task.
    let mut telemetry = telemetry_plan.map(LiveTelemetry::launch).transpose()?;
    let (mut rx, racer_handle) = racer.start();

    let started_at = Instant::now();
    let mut submitted_events: u64 = 0;

    let mut status_tick = tokio::time::interval(Duration::from_secs(5));
    status_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    status_tick.tick().await;

    let run_deadline = if args.seconds > 0 {
        Some(tokio::time::sleep(Duration::from_secs(args.seconds)))
    } else {
        None
    };
    tokio::pin!(run_deadline);

    let shutdown = shutdown_signal();
    tokio::pin!(shutdown);

    loop {
        tokio::select! {
            sig = &mut shutdown => {
                println!("Received {sig}, finalizing active segment...");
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
                let written = recorder.events_written();
                let rate_per_s = written as f64 / elapsed_s;
                match status {
                    StatusOutput::Text => println!(
                        "[record {:>5.1}s] written={} ({:.0}/s) drops={} segments={} queue={}",
                        elapsed_s,
                        written,
                        rate_per_s,
                        recorder.dropped_events(),
                        recorder.segments_finalized(),
                        recorder.queue_len(),
                    ),
                    StatusOutput::Structured => tracing::info!(
                        target: OPERATOR_TARGET,
                        elapsed_s,
                        written,
                        rate_per_s,
                        dropped = recorder.dropped_events(),
                        segments = recorder.segments_finalized(),
                        queue = recorder.queue_len(),
                        "record status"
                    ),
                }
            }
            _ = observability::tick(&mut telemetry) => {
                if let Some(t) = telemetry.as_mut() {
                    t.publish_venue_stats(observability::wall_ms(&clock), &racer_handle.take_interval_snapshot());
                }
            }
            maybe_ev = rx.recv() => {
                let Some(ev) = maybe_ev else {
                    break;
                };
                submitted_events += 1;
                if let Some(t) = telemetry.as_mut() {
                    t.observe(&ev);
                }
                let _ = recorder.try_record(ev);
            }
        }
    }

    let racer_stats = racer_handle.shutdown().await;
    while let Ok(ev) = rx.try_recv() {
        submitted_events += 1;
        if let Some(t) = telemetry.as_mut() {
            t.observe(&ev);
        }
        let _ = recorder.try_record(ev);
    }

    let stats = match recorder.finish().await {
        Ok(stats) => stats,
        Err(err) => {
            // Deliver what telemetry already queued before reporting the recorder failure.
            if let Some(t) = telemetry {
                t.finish().await;
            }
            return Err(err).context("failed to finalize AsyncTickRecorder");
        }
    };

    let elapsed_s = started_at.elapsed().as_secs_f64().max(0.001);
    let compression_ratio = if stats.compressed_bytes > 0 {
        stats.uncompressed_bytes as f64 / stats.compressed_bytes as f64
    } else {
        0.0
    };
    let compressed_bpe = if stats.events_written > 0 {
        stats.compressed_bytes as f64 / stats.events_written as f64
    } else {
        0.0
    };
    let uncompressed_bpe = if stats.events_written > 0 {
        stats.uncompressed_bytes as f64 / stats.events_written as f64
    } else {
        0.0
    };

    println!();
    println!("=== Recording Summary ===");
    println!("Output dir:          {}", args.out_dir.display());
    println!("Elapsed:             {elapsed_s:.2}s");
    println!("Venues:              {}", venues.len());
    println!("Segments finalized:  {}", stats.segments.len());
    println!(
        "Events recorded:     {} (received={}, dropped={}, rate={:.1}/s)",
        stats.events_written,
        submitted_events,
        stats.dropped_events,
        stats.events_written as f64 / elapsed_s
    );
    println!(
        "Storage:             compressed={} | uncompressed={} | ratio={:.2}x",
        fmt_bytes(stats.compressed_bytes),
        fmt_bytes(stats.uncompressed_bytes),
        compression_ratio
    );
    println!(
        "Bytes/event:         {:.2} B compressed ({:.2} B uncompressed)",
        compressed_bpe, uncompressed_bpe
    );

    if !stats.segments.is_empty() {
        println!("Segments:");
        for seg in &stats.segments {
            println!(
                "  - {} (events={}, compressed={}, uncompressed={})",
                seg.path.display(),
                seg.events_written,
                fmt_bytes(seg.compressed_bytes),
                fmt_bytes(seg.uncompressed_bytes),
            );
        }
    }

    if let Some(mut t) = telemetry {
        t.publish_venue_stats(observability::wall_ms(&clock), &racer_stats);
        t.finish().await;
    }

    Ok(())
}
