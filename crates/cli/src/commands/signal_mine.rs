use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use clap::Args;
use mm_core::VenueId;
use mm_pricing::{SignalMiner, SignalMinerConfig};
use mm_recorder::{SegmentDirReader, TickReader};

use crate::common::{
    canonicalize_symbol_arg, find_symbol_in_header, resolve_symbol_id_from_path,
};

#[derive(Args, Debug)]
pub struct SignalMineArgs {
    /// Path to a single `.mmtick.zst` file or a directory of recorded segments.
    #[arg(long)]
    pub input: PathBuf,

    /// Target venue whose forward returns are predicted (e.g. `gate-futures`, `lighter`).
    #[arg(long)]
    pub target_venue: String,

    /// Canonical symbol to mine signals for (e.g. `BTC-USDT`).
    #[arg(long)]
    pub symbol: String,

    /// Uniform sampling grid cadence in milliseconds.
    #[arg(long, default_value_t = 250)]
    pub sample_ms: u64,

    /// Comma-separated forward return horizons in milliseconds.
    #[arg(long, default_value = "100,500,1000,5000,30000")]
    pub horizons_ms: String,

    /// Chronological fraction of usable span allocated to Train split.
    #[arg(long, default_value_t = 0.5)]
    pub train_frac: f64,

    /// Chronological fraction of usable span allocated to Validation split.
    #[arg(long, default_value_t = 0.25)]
    pub val_frac: f64,

    /// Optional embargo gap in milliseconds between Train/Val and Val/Test (defaults to max horizon).
    #[arg(long)]
    pub embargo_ms: Option<u64>,

    /// Emit machine-readable JSON instead of formatted summary tables.
    #[arg(long)]
    pub json: bool,

    /// Optional output path to write the report (JSON if `--json` or `.json` extension, else tables).
    #[arg(long)]
    pub out: Option<PathBuf>,
}

pub fn run(args: SignalMineArgs) -> Result<()> {
    let target_venue: VenueId = args.target_venue.parse().with_context(|| {
        format!(
            "unknown target venue '{}' (run `mm venues` to list valid venues)",
            args.target_venue
        )
    })?;
    let horizons_ms = parse_horizons_csv(&args.horizons_ms)?;
    let canonical_symbol = canonicalize_symbol_arg(&args.symbol)?;
    let (target_sym_id, _) = resolve_symbol_id_from_path(&args.input, &canonical_symbol)?;

    let mut cfg = SignalMinerConfig::new(target_venue, target_sym_id);
    cfg.sample_ms = args.sample_ms;
    cfg.horizons_ms = horizons_ms;
    cfg.train_frac = args.train_frac;
    cfg.val_frac = args.val_frac;
    cfg.embargo_ms = args.embargo_ms;

    let mut miner = SignalMiner::new(cfg).context("invalid signal-mine configuration")?;

    let segments = resolve_segments(&args.input)?;
    for seg_path in segments {
        let mut reader = TickReader::open(&seg_path)
            .with_context(|| format!("failed to open {}", seg_path.display()))?;
        let Ok((seg_sym_id, _)) = find_symbol_in_header(reader.header(), &canonical_symbol) else {
            continue;
        };
        while let Some(mut ev) = reader
            .next_event()
            .with_context(|| format!("failed to read event from {}", seg_path.display()))?
        {
            if ev.symbol == seg_sym_id {
                ev.symbol = target_sym_id;
                miner.on_event(&ev);
            }
        }
    }

    let mut report = miner.finalize().with_context(|| {
        format!(
            "failed to mine signals for {} on {} from {}",
            canonical_symbol,
            target_venue.as_str(),
            args.input.display()
        )
    })?;
    report.symbol_name = Some(canonical_symbol);

    if let Some(out_path) = &args.out {
        if let Some(parent) = out_path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent).with_context(|| {
                format!(
                    "failed to create parent directory for {}",
                    out_path.display()
                )
            })?;
        }
        let write_json = args.json
            || out_path
                .extension()
                .and_then(|e| e.to_str())
                .is_some_and(|ext| ext.eq_ignore_ascii_case("json"));
        let contents = if write_json {
            report.to_json_pretty()?
        } else {
            report.to_string()
        };
        std::fs::write(out_path, contents)
            .with_context(|| format!("failed to write report to {}", out_path.display()))?;
    }

    if args.json {
        if args.out.is_none() {
            println!("{}", report.to_json_pretty()?);
        }
    } else {
        print!("{report}");
    }

    Ok(())
}

fn parse_horizons_csv(raw: &str) -> Result<Vec<u64>> {
    let mut out = Vec::new();
    for part in raw.split(',') {
        let trimmed = part.trim();
        if trimmed.is_empty() {
            bail!("empty entry in --horizons-ms '{raw}'");
        }
        let ms: u64 = trimmed.parse().with_context(|| {
            format!("invalid horizon '{trimmed}' in --horizons-ms (expected positive integer ms)")
        })?;
        if ms == 0 {
            bail!("horizon in --horizons-ms must be > 0, got 0");
        }
        out.push(ms);
    }
    if out.is_empty() {
        bail!("--horizons-ms must contain at least one positive integer");
    }
    Ok(out)
}

fn resolve_segments(input: &Path) -> Result<Vec<PathBuf>> {
    if input.is_dir() {
        let dir_reader = SegmentDirReader::open(input)
            .with_context(|| format!("failed to open segment directory {}", input.display()))?;
        let paths = dir_reader.segment_paths().to_vec();
        if paths.is_empty() {
            bail!(
                "no finalized .mmtick.zst segments found in {}",
                input.display()
            );
        }
        Ok(paths)
    } else {
        Ok(vec![input.to_path_buf()])
    }
}
