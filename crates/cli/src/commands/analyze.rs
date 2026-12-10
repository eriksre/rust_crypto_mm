use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use clap::{Args, ValueEnum};
use mm_core::VenueId;
use mm_metrics::{LeadLagAnalyzer, LeadLagConfig, LeadLagMatrix, StageProfiler};
use mm_recorder::{
    ArchiveHeader, PARQUET_ZSTD_LEVEL, SegmentDirReader, TickReader, export_to_csv,
    export_to_ndjson, export_to_parquet, inspect_path,
};
use serde::Serialize;

use crate::common::{
    canonicalize_symbol_arg, find_symbol_in_header, fmt_bytes, resolve_symbol_id_from_path,
};

#[derive(Args, Debug)]
pub struct InspectArgs {
    /// Path to a single `.mmtick.zst` file or a directory of segments.
    #[arg(long)]
    pub input: PathBuf,

    /// Emit machine-readable JSON instead of human-readable summary tables.
    #[arg(long)]
    pub json: bool,
}

#[derive(ValueEnum, Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExportFormat {
    Csv,
    Ndjson,
    /// zstd columnar Parquet sorted by (venue, symbol, event_type, wire time); exact `i64` values.
    Parquet,
}

#[derive(Args, Debug)]
pub struct ExportArgs {
    /// Path to a single `.mmtick.zst` file or a directory of segments.
    #[arg(long)]
    pub input: PathBuf,

    /// Output file format (`csv`, `ndjson`, or `parquet`).
    #[arg(long, value_enum)]
    pub format: ExportFormat,

    /// Output file path.
    #[arg(long)]
    pub out: PathBuf,
}

#[derive(Args, Debug)]
pub struct ProfileArgs {
    /// Path to a single `.mmtick.zst` file or a directory of segments.
    #[arg(long)]
    pub input: PathBuf,

    /// Feed silence gap threshold (ms) counted as a stall.
    #[arg(long, default_value_t = 1_000)]
    pub stall_ms: u64,

    /// Emit machine-readable JSON instead of formatted tables.
    #[arg(long)]
    pub json: bool,
}

#[derive(Args, Debug)]
pub struct LeadLagArgs {
    /// Path to a single `.mmtick.zst` file or a directory of segments.
    #[arg(long)]
    pub input: PathBuf,

    /// Canonical symbol to analyze (e.g. BTC-USDT).
    #[arg(long)]
    pub symbol: String,

    /// Resampling grid spacing in milliseconds.
    #[arg(long, default_value_t = 100)]
    pub step_ms: u64,

    /// Maximum quote age (ms) before a grid point is masked as stale.
    #[arg(long, default_value_t = 5_000)]
    pub max_staleness_ms: u64,

    /// Mid-price samples kept per venue; later ones are dropped and reported as
    /// `dropped_samples` / `truncated` (the matrix then covers only the start of the recording).
    #[arg(long, default_value_t = 500_000, value_parser = clap::value_parser!(u64).range(1..))]
    pub max_samples: u64,

    /// Emit machine-readable JSON instead of formatted tables.
    #[arg(long)]
    pub json: bool,
}

/// `mm lead-lag --json`: the matrix plus how much of the input it saw, so a script cannot
/// silently consume stats computed from a truncated series.
#[derive(Serialize)]
struct LeadLagOutput<'a> {
    #[serde(flatten)]
    matrix: &'a LeadLagMatrix,
    max_samples_per_venue: usize,
    /// Mid samples dropped because a venue's series reached `max_samples_per_venue`.
    dropped_samples: u64,
    /// `true` when any venue dropped samples.
    truncated: bool,
    /// Venues that dropped samples, with how many.
    truncated_venues: Vec<TruncatedVenue>,
}

#[derive(Serialize)]
struct TruncatedVenue {
    venue: VenueId,
    dropped_samples: u64,
}

pub fn run_inspect(args: InspectArgs) -> Result<()> {
    let summary = inspect_path(&args.input)
        .with_context(|| format!("failed to inspect {}", args.input.display()))?;

    if args.json {
        println!("{}", serde_json::to_string_pretty(&summary)?);
        return Ok(());
    }

    println!("=== Archive Inspection: {} ===", args.input.display());
    println!("Segments:            {}", summary.segments);
    println!("Total events:        {}", summary.total_events);
    println!(
        "Storage:             compressed={} | uncompressed={} | ratio={:.2}x",
        fmt_bytes(summary.compressed_bytes),
        fmt_bytes(summary.uncompressed_bytes),
        summary.compression_ratio
    );
    println!(
        "Bytes/event:         {:.2} B compressed ({:.2} B uncompressed)",
        summary.compressed_bytes_per_event, summary.uncompressed_bytes_per_event
    );

    if let (Some(min_w), Some(max_w)) = (summary.min_wire_wall_ns, summary.max_wire_wall_ns) {
        let span_s = summary.span_ns().unwrap_or(0) as f64 / 1_000_000_000.0;
        println!("Wire wall range:     {min_w} .. {max_w} ns (span={span_s:.3}s)");
    } else {
        println!("Wire wall range:     <empty>");
    }
    if let (Some(min_e), Some(max_e)) = (summary.min_exchange_ts_ns, summary.max_exchange_ts_ns) {
        let span_s = max_e.saturating_sub(min_e) as f64 / 1_000_000_000.0;
        println!("Exchange ts range:   {min_e} .. {max_e} ns (span={span_s:.3}s)");
    }

    if !summary.events_by_venue.is_empty() {
        println!();
        println!("Events by Venue:");
        for (venue, count) in &summary.events_by_venue {
            let pct = if summary.total_events > 0 {
                (*count as f64 / summary.total_events as f64) * 100.0
            } else {
                0.0
            };
            println!("  {:<18} {:>10} ({:>5.1}%)", venue, count, pct);
        }
    }

    if !summary.events_by_symbol.is_empty() {
        println!();
        println!("Events by Symbol:");
        for (sym, count) in &summary.events_by_symbol {
            let pct = if summary.total_events > 0 {
                (*count as f64 / summary.total_events as f64) * 100.0
            } else {
                0.0
            };
            println!("  {:<18} {:>10} ({:>5.1}%)", sym, count, pct);
        }
    }

    if !summary.events_by_kind.is_empty() {
        println!();
        println!("Events by Kind:");
        for (kind, count) in &summary.events_by_kind {
            println!("  {:<18} {:>10}", kind, count);
        }
    }

    Ok(())
}

pub fn run_export(args: ExportArgs) -> Result<()> {
    if let Some(parent) = args.out.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent).with_context(|| {
            format!(
                "failed to create parent directory for {}",
                args.out.display()
            )
        })?;
    }

    let (fmt_label, count) = match args.format {
        ExportFormat::Csv => (
            "CSV",
            export_to_csv(&args.input, &args.out).with_context(|| {
                format!(
                    "failed to export {} to CSV {}",
                    args.input.display(),
                    args.out.display()
                )
            })?,
        ),
        ExportFormat::Ndjson => (
            "NDJSON",
            export_to_ndjson(&args.input, &args.out).with_context(|| {
                format!(
                    "failed to export {} to NDJSON {}",
                    args.input.display(),
                    args.out.display()
                )
            })?,
        ),
        ExportFormat::Parquet => {
            let stats = export_to_parquet(&args.input, &args.out).with_context(|| {
                format!(
                    "failed to export {} to Parquet {}",
                    args.input.display(),
                    args.out.display()
                )
            })?;
            println!(
                "Parquet zstd-{PARQUET_ZSTD_LEVEL}: {} segment(s) -> {} row group(s); {} -> {} ({:.2}x smaller than .mmtick.zst, {:.2} B/event)",
                stats.segments,
                stats.row_groups,
                fmt_bytes(stats.input_bytes),
                fmt_bytes(stats.output_bytes),
                stats.compression_vs_input(),
                if stats.events > 0 {
                    stats.output_bytes as f64 / stats.events as f64
                } else {
                    0.0
                },
            );
            ("Parquet", stats.events)
        }
    };

    println!(
        "Exported {count} event(s) as {fmt_label} from {} -> {}",
        args.input.display(),
        args.out.display()
    );
    Ok(())
}

pub fn run_profile(args: ProfileArgs) -> Result<()> {
    if args.stall_ms == 0 {
        bail!("--stall-ms must be >= 1");
    }

    let mut profiler = StageProfiler::with_stall_threshold_ms(args.stall_ms);
    stream_events(&args.input, |ev| {
        profiler.record_event(&ev);
    })?;

    let report = profiler.report();
    if args.json {
        println!("{}", report.to_json_pretty()?);
        return Ok(());
    }

    print!("{report}");
    if !report.venues.is_empty() {
        println!();
        println!(
            "=== Race Winner Splits & Feed Health (stall >= {}ms) ===",
            report.stall_threshold_ms
        );
        println!(
            "{:<16} {:>7} {:>8} {:>9} {:>11}  CONN_WINNER_SPLITS",
            "Venue", "Stalls", "Anom", "MissExTs", "NegSkew%"
        );
        println!("{}", "-".repeat(92));
        for v in &report.venues {
            let splits = if v.winner_connections.is_empty() {
                "-".to_string()
            } else {
                v.winner_connections
                    .iter()
                    .map(|c| format!("c{}:{}({:.1}%)", c.conn_id, c.wins, c.share_pct))
                    .collect::<Vec<_>>()
                    .join(" ")
            };
            println!(
                "{:<16} {:>7} {:>8} {:>9} {:>10.1}%  {}",
                v.venue.as_str(),
                v.stall_count,
                v.monotonic_anomalies,
                v.exchange_to_wire.missing_exchange_ts_count,
                v.exchange_to_wire.negative_ratio * 100.0,
                splits
            );
        }
    }

    Ok(())
}

pub fn run_lead_lag(args: LeadLagArgs) -> Result<()> {
    if args.step_ms == 0 {
        bail!("--step-ms must be >= 1");
    }
    if args.max_staleness_ms < args.step_ms {
        bail!(
            "--max-staleness-ms ({}) must be >= --step-ms ({})",
            args.max_staleness_ms,
            args.step_ms
        );
    }

    let canonical_symbol = canonicalize_symbol_arg(&args.symbol)?;
    let (target_sym_id, _) = resolve_symbol_id_from_path(&args.input, &canonical_symbol)?;

    let mut cfg = LeadLagConfig::new(target_sym_id);
    cfg.step_ms = args.step_ms;
    cfg.max_staleness_ms = args.max_staleness_ms;
    cfg.max_samples_per_venue = usize::try_from(args.max_samples)
        .context("--max-samples does not fit this platform's usize")?;

    let mut analyzer = LeadLagAnalyzer::new(cfg).context("invalid lead-lag configuration")?;

    // One continuous read: a segment that directly follows the previous one opens past its
    // checkpoint frames, so no book state is replayed twice. A segment lacking the symbol holds
    // none of its events, so reading past it unread keeps the stream continuous.
    let segments = resolve_segments(&args.input)?;
    let mut previous: Option<ArchiveHeader> = None;
    for seg_path in segments {
        let mut reader = TickReader::open_continuing(&seg_path, previous.as_ref())
            .with_context(|| format!("failed to open {}", seg_path.display()))?;
        let header = reader.header().clone();
        if let Ok((seg_sym_id, _)) = find_symbol_in_header(&header, &canonical_symbol) {
            while let Some(mut ev) = reader
                .next_event()
                .with_context(|| format!("failed to read event from {}", seg_path.display()))?
            {
                if ev.symbol == seg_sym_id {
                    ev.symbol = target_sym_id;
                    analyzer.on_event(&ev);
                }
            }
        }
        previous = Some(header);
    }

    let matrix = analyzer.compute().with_context(|| {
        format!(
            "failed to compute lead-lag matrix for '{}' from {}",
            canonical_symbol,
            args.input.display()
        )
    })?;

    let dropped_samples = analyzer.dropped_samples();
    let truncated_venues: Vec<TruncatedVenue> = analyzer
        .dropped_samples_by_venue()
        .iter()
        .map(|(&venue, &dropped_samples)| TruncatedVenue {
            venue,
            dropped_samples,
        })
        .collect();
    if !truncated_venues.is_empty() {
        tracing::warn!(
            dropped_samples,
            max_samples_per_venue = analyzer.config().max_samples_per_venue,
            venues = %truncated_venues
                .iter()
                .map(|v| format!("{}={}", v.venue, v.dropped_samples))
                .collect::<Vec<_>>()
                .join(","),
            "lead-lag input truncated: the matrix covers only the start of these venues' recordings; raise --max-samples or slice the input"
        );
    }

    if args.json {
        let output = LeadLagOutput {
            matrix: &matrix,
            max_samples_per_venue: analyzer.config().max_samples_per_venue,
            dropped_samples,
            truncated: !truncated_venues.is_empty(),
            truncated_venues,
        };
        println!("{}", serde_json::to_string_pretty(&output)?);
        return Ok(());
    }

    println!("Symbol: {canonical_symbol} (dropped_samples={dropped_samples})");
    print!("{matrix}");
    Ok(())
}

fn resolve_segments(input: &Path) -> Result<Vec<PathBuf>> {
    if input.is_dir() {
        let dir_reader = SegmentDirReader::open(input)
            .with_context(|| format!("failed to open segment directory {}", input.display()))?;
        let paths = dir_reader.segment_paths().to_vec();
        if paths.is_empty() {
            bail!("no finalized .mmtick.zst segments found in {}", input.display());
        }
        Ok(paths)
    } else {
        Ok(vec![input.to_path_buf()])
    }
}

fn stream_events<F>(input: &Path, mut on_event: F) -> Result<()>
where
    F: FnMut(mm_core::NormalizedEvent),
{
    if input.is_dir() {
        let mut reader = SegmentDirReader::open(input)
            .with_context(|| format!("failed to open segment directory {}", input.display()))?;
        if reader.segment_paths().is_empty() {
            bail!("no finalized .mmtick.zst segments found in {}", input.display());
        }
        while let Some(ev) = reader
            .next_event()
            .with_context(|| format!("failed to read event from {}", input.display()))?
        {
            on_event(ev);
        }
    } else {
        let mut reader = TickReader::open(input)
            .with_context(|| format!("failed to open {}", input.display()))?;
        while let Some(ev) = reader
            .next_event()
            .with_context(|| format!("failed to read event from {}", input.display()))?
        {
            on_event(ev);
        }
    }
    Ok(())
}
