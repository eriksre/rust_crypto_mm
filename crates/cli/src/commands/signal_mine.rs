use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{Context, Result, bail};
use clap::Args;
use mm_core::{SymbolId, VenueId};
use mm_pricing::signal_miner::DEFAULT_MAX_QUOTE_STALENESS_MS;
use mm_pricing::{
    ExportProvenanceContext, SignalMiner, SignalMinerConfig, SignalModelArtifact,
};
use mm_recorder::{ArchiveHeader, SegmentDirReader, TickReader};
use sha2::{Digest, Sha256};

use crate::common::{canonicalize_symbol_arg, find_symbol_in_header};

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

    /// Maximum age (ms) of a venue quote before it is treated as stale (features & forward targets).
    #[arg(long, default_value_t = DEFAULT_MAX_QUOTE_STALENESS_MS)]
    pub max_quote_staleness_ms: u64,

    /// Optional one-way maker fee override in bps (defaults to target venue retail schedule).
    #[arg(long, allow_hyphen_values = true)]
    pub maker_fee_bps: Option<f64>,

    /// Optional one-way taker fee override in bps (defaults to target venue retail schedule).
    #[arg(long, allow_hyphen_values = true)]
    pub taker_fee_bps: Option<f64>,

    /// Optional upper bound on materialized sample rows (defaults to 500,000).
    #[arg(long)]
    pub max_samples: Option<usize>,

    /// Cumulative number of strategy/signal trials evaluated across the research ledger (`>= 1`)
    /// used to compute Bailey & López de Prado Deflated Sharpe Ratio (`deflated_sharpe`).
    #[arg(long, default_value_t = 1)]
    pub ledger_trials: u64,

    /// Optional output path to export the trained `SignalModelArtifact` JSON
    /// (fitted strictly on Train/Val, never Test) for `mm replay --model` / `mm shadow --model`.
    #[arg(long)]
    pub model_out: Option<PathBuf>,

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
    let segments = resolve_segments(&args.input)?;
    let total_segments = segments.len();

    // Resolve target SymbolId from the first segment whose header contains `canonical_symbol`
    // (don't fail just because the first segment in a multi-segment directory lacks this symbol).
    // Every segment's header is kept (with its own id for the symbol, if any) so the read pass
    // below can chain segments as one continuous stream.
    let mut target_sym_id = None;
    let mut ordered_segments: Vec<(PathBuf, ArchiveHeader, Option<SymbolId>)> =
        Vec::with_capacity(total_segments);
    for seg_path in segments {
        let header = TickReader::read_header(&seg_path)
            .with_context(|| format!("failed to open {}", seg_path.display()))?;
        let seg_sym_id = find_symbol_in_header(&header, &canonical_symbol)
            .ok()
            .map(|(id, _)| id);
        if target_sym_id.is_none() {
            target_sym_id = seg_sym_id;
        }
        ordered_segments.push((seg_path, header, seg_sym_id));
    }

    let skipped_segments: Vec<&Path> = ordered_segments
        .iter()
        .filter(|(_, _, seg_sym_id)| seg_sym_id.is_none())
        .map(|(seg_path, _, _)| seg_path.as_path())
        .collect();
    if !skipped_segments.is_empty() {
        eprintln!(
            "warning: skipped {}/{} segment(s) lacking symbol '{}' (first: {})",
            skipped_segments.len(),
            total_segments,
            canonical_symbol,
            skipped_segments[0].display()
        );
    }

    let Some(target_sym_id) = target_sym_id else {
        bail!(
            "symbol '{}' not found in any of the {} segment(s) under {}",
            canonical_symbol,
            total_segments,
            args.input.display()
        );
    };

    if args.ledger_trials == 0 {
        bail!("--ledger-trials must be >= 1, got 0");
    }

    let mut cfg = SignalMinerConfig::new(target_venue, target_sym_id);
    cfg.sample_ms = args.sample_ms;
    cfg.horizons_ms = horizons_ms;
    cfg.train_frac = args.train_frac;
    cfg.val_frac = args.val_frac;
    cfg.embargo_ms = args.embargo_ms;
    cfg.max_quote_staleness_ms = args.max_quote_staleness_ms;
    cfg.ledger_trials = args.ledger_trials;
    cfg.maker_fee_bps = args.maker_fee_bps;
    cfg.taker_fee_bps = args.taker_fee_bps;
    if let Some(cap) = args.max_samples {
        cfg.max_samples = cap;
    }

    let dataset_index_sha256 = compute_dataset_index_sha256(&ordered_segments)?;

    let mut miner = SignalMiner::new(cfg).context("invalid signal-mine configuration")?;

    // One continuous read: a segment that directly follows the previous one opens past its
    // checkpoint frames, so no book state is replayed twice. A segment lacking the symbol holds
    // none of its events, so skipping it unread keeps the stream continuous.
    let mut previous: Option<ArchiveHeader> = None;
    for (seg_path, header, seg_sym_id) in ordered_segments {
        if let Some(seg_sym_id) = seg_sym_id {
            let mut reader = TickReader::open_continuing(&seg_path, previous.as_ref())
                .with_context(|| format!("failed to open {}", seg_path.display()))?;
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
        previous = Some(header);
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

    emit_diagnostic_warnings(&report);

    if let Some(model_path) = &args.model_out {
        let ctx = ExportProvenanceContext {
            git_sha: detect_git_sha(),
            dataset_index_sha256,
            regime_gates: None,
        };
        let artifact = SignalModelArtifact::from_report(&report, ctx)
            .context("failed to build SignalModelArtifact from signal-mine report")?;
        artifact
            .write_json_file(model_path)
            .with_context(|| format!("failed to write SignalModelArtifact to {}", model_path.display()))?;
    }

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

fn emit_diagnostic_warnings(report: &mm_pricing::SignalMineReport) {
    let d = &report.diagnostics;
    if d.dropped_samples_cap > 0 {
        eprintln!(
            "warning: sample cap hit ({} samples captured, {} subsequent grid samples dropped — recording tail was truncated)",
            d.total_samples_captured, d.dropped_samples_cap
        );
    }
    if d.ooo_clamped_events > 0 {
        let ratio_pct = if d.total_events > 0 {
            (d.ooo_clamped_events as f64) * 100.0 / (d.total_events as f64)
        } else {
            0.0
        };
        if ratio_pct >= 1.0 || d.ooo_clamped_events >= 100 || d.max_ooo_inversion_ms >= 500 {
            eprintln!(
                "warning: high out-of-order clamping: {} / {} events ({:.2}%, max inversion={}ms) causally clamped to prev_ts",
                d.ooo_clamped_events, d.total_events, ratio_pct, d.max_ooo_inversion_ms
            );
        }
    }
    if d.future_jump_rejected_events > 0 {
        eprintln!(
            "warning: rejected {} event(s) with pathological forward timestamp jump (>24h)",
            d.future_jump_rejected_events
        );
    }
    if let Some(warning) = format_stale_target_warning(report) {
        eprintln!("{warning}");
    }
    if !report.excluded_horizons.is_empty() {
        for ex in &report.excluded_horizons {
            eprintln!("warning: excluded horizon {}ms: {}", ex.horizon_ms, ex.reason);
        }
    }
}

fn format_stale_target_warning(report: &mm_pricing::SignalMineReport) -> Option<String> {
    let any_h_stale = report.diagnostics.dropped_stale_target_samples;
    if any_h_stale == 0 {
        return None;
    }
    let mut per_horizon: Vec<(u64, u64)> = report
        .horizons
        .iter()
        .map(|h| (h.horizon_ms, h.dropped_stale_samples))
        .chain(
            report
                .excluded_horizons
                .iter()
                .map(|ex| (ex.horizon_ms, ex.dropped_stale_samples)),
        )
        .collect();
    per_horizon.sort_by_key(|&(h_ms, _)| h_ms);
    let per_h_summary = per_horizon
        .iter()
        .map(|(h_ms, stale)| format!("{h_ms}ms={stale}"))
        .collect::<Vec<_>>()
        .join(", ");
    Some(format!(
        "warning: {any_h_stale} sample(s) had a stale in-force target quote at t+h for at least one horizon (per-horizon stale drops: {per_h_summary})"
    ))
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

fn compute_dataset_index_sha256(
    ordered_segments: &[(PathBuf, ArchiveHeader, Option<SymbolId>)],
) -> Result<Option<String>> {
    if ordered_segments.is_empty() {
        return Ok(None);
    }
    let mut hasher = Sha256::new();
    for (seg_path, header, _) in ordered_segments {
        let name = seg_path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or_default();
        let file_len = std::fs::metadata(seg_path)
            .with_context(|| format!("failed to stat recording segment {}", seg_path.display()))?
            .len();
        hasher.update(name.as_bytes());
        hasher.update(b"\0");
        hasher.update(file_len.to_le_bytes());
        hasher.update(header.created_wall_ns.to_le_bytes());
        hasher.update((header.symbols.len() as u64).to_le_bytes());
        for sym in &header.symbols {
            hasher.update(sym.as_bytes());
            hasher.update(b"\0");
        }
    }
    Ok(Some(hex::encode(hasher.finalize())))
}

fn detect_git_sha() -> Option<String> {
    let out = Command::new("git")
        .args(["rev-parse", "HEAD"])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let sha = String::from_utf8(out.stdout).ok()?.trim().to_string();
    if sha.is_empty() {
        return None;
    }
    let dirty = Command::new("git")
        .args(["status", "--porcelain", "--untracked-files=no"])
        .output()
        .ok()
        .is_some_and(|st| st.status.success() && !st.stdout.is_empty());
    if dirty {
        Some(format!("{sha}-dirty"))
    } else {
        Some(sha)
    }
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

#[cfg(test)]
mod tests {
    use super::*;
    use mm_core::{EventTimings, MarketEvent, NormalizedEvent, SCALE, SymbolId};

    #[test]
    fn stale_target_warning_lists_per_horizon_counts_for_evaluated_and_excluded_horizons() {
        let btc = SymbolId(0);
        let base_ns: i64 = 1_796_800_000_000_000_000;
        let ns_per_ms: i64 = 1_000_000;
        let cycle_ns = 50_000 * ns_per_ms;
        let step_ns = 500 * ns_per_ms;

        let mut cfg = SignalMinerConfig::new(VenueId::GateFutures, btc);
        cfg.sample_ms = 500;
        cfg.horizons_ms = vec![100, 500, 30_000];
        cfg.embargo_ms = Some(30_000);
        cfg.max_quote_staleness_ms = 5_000;

        let mut miner = SignalMiner::new(cfg).expect("valid config");
        let mut seq = 1u64;
        let mut mid = 65_000 * SCALE;
        for c in 0..8_i64 {
            let start = base_ns + c * cycle_ns;
            for step in 0..76_i64 {
                let ts = start + step * step_ns;
                let obi_shift = if step % 2 == 0 { 2 * SCALE } else { -2 * SCALE };
                miner.on_event(&NormalizedEvent {
                    venue: VenueId::GateFutures,
                    symbol: btc,
                    seq,
                    timings: EventTimings::from_wire((ts - base_ns + 1) as u64, ts, 0),
                    payload: MarketEvent::Bbo {
                        bid_px: mid - 10 * SCALE,
                        bid_qty: 10 * SCALE + obi_shift,
                        ask_px: mid + 10 * SCALE,
                        ask_qty: 10 * SCALE - obi_shift,
                    },
                });
                seq += 1;
                mid += if step % 2 == 0 { SCALE } else { -SCALE };
                let ts2 = ts + 100 * ns_per_ms;
                miner.on_event(&NormalizedEvent {
                    venue: VenueId::GateFutures,
                    symbol: btc,
                    seq,
                    timings: EventTimings::from_wire((ts2 - base_ns + 1) as u64, ts2, 0),
                    payload: MarketEvent::Bbo {
                        bid_px: mid - 10 * SCALE,
                        bid_qty: 10 * SCALE,
                        ask_px: mid + 10 * SCALE,
                        ask_qty: 10 * SCALE,
                    },
                });
                seq += 1;
            }
        }

        let report = miner.finalize().expect("report with excluded 30s horizon");
        assert_eq!(report.horizons_ms, vec![100, 500]);
        assert_eq!(report.excluded_horizons.len(), 1);
        let msg = format_stale_target_warning(&report).expect("stale warning expected");
        let h100_stale = report.horizon(100).unwrap().dropped_stale_samples;
        let h500_stale = report.horizon(500).unwrap().dropped_stale_samples;
        let h30s_stale = report.excluded_horizons[0].dropped_stale_samples;
        let expected_list = format!("100ms={h100_stale}, 500ms={h500_stale}, 30000ms={h30s_stale}");
        assert!(
            msg.contains(&expected_list),
            "expected per-horizon stale breakdown '{expected_list}' in warning: {msg}"
        );
        assert!(
            msg.contains(&format!(
                "{} sample(s)",
                report.diagnostics.dropped_stale_target_samples
            )),
            "expected any-horizon stale count in warning: {msg}"
        );
    }
}
