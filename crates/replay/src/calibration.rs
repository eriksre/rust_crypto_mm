//! Shadow-vs-replay calibration (Gate #2): compares the fills a live `mm shadow` session produced
//! against the fills `mm replay` produces on the exact tick stream that session recorded.
//!
//! A shadow capture directory holds:
//! - `ticks_*.mmtick.zst` — every market event the shadow strategy saw (replayable as-is);
//! - [`SHADOW_FILLS_FILE`] — one JSON [`Fill`] per line;
//! - [`SHADOW_SESSION_FILE`] — the [`ShadowSessionManifest`], written last.
//!
//! Both fill sets are marked out by one offline pass over the recorded ticks with the same
//! [`MarkoutEngine`] configuration, so identical fills always give an exact `0.0` markout gap.

use std::collections::BTreeSet;
use std::fs::File;
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};

use mm_core::{Fill, NormalizedEvent, VenueId};
use mm_metrics::{MarkoutConfig, MarkoutEngine, MarkoutReport};
use mm_recorder::{RecorderError, SegmentDirReader, TickReader};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::instrument::InstrumentSpec;
use crate::sim::event_timestamps;

pub const SHADOW_FILLS_FILE: &str = "shadow_fills.jsonl";
pub const SHADOW_SESSION_FILE: &str = "shadow_session.json";
pub const SHADOW_CAPTURE_FORMAT_VERSION: u32 = 1;
/// Maximum fills one shadow capture keeps (bounds memory while capturing and while reading).
pub const MAX_SHADOW_FILLS: usize = 1_000_000;

#[derive(Debug, Error)]
pub enum CalibrationError {
    #[error("I/O error on {path}: {source}")]
    Io {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("invalid shadow capture {path}: {reason}")]
    InvalidCapture { path: PathBuf, reason: String },
    #[error("shadow capture does not match this replay: {0}")]
    Mismatch(String),
    #[error("recorder error: {0}")]
    Recorder(#[from] RecorderError),
}

fn io_err(path: &Path) -> impl FnOnce(std::io::Error) -> CalibrationError + '_ {
    move |source| CalibrationError::Io {
        path: path.to_path_buf(),
        source,
    }
}

/// Everything needed to reproduce a shadow session in replay and to trust its fill counts.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ShadowSessionManifest {
    pub format_version: u32,
    pub strategy: String,
    pub target_venue: VenueId,
    /// Canonical symbol name (e.g. `BTC-USDT`).
    pub symbol: String,
    pub instrument: InstrumentSpec,
    /// Market events delivered to the shadow strategy.
    pub events_observed: u64,
    /// Events the tick recorder dropped under backpressure. Calibration requires `0`.
    pub tick_events_dropped: u64,
    /// Non-cancel order intents the strategy emitted (same definition as
    /// [`crate::ReplayStats::intents_emitted`]).
    pub orders_submitted: u64,
    pub fills_recorded: u64,
    /// Fills beyond [`MAX_SHADOW_FILLS`] that could not be kept. Calibration requires `0`.
    pub fills_dropped: u64,
}

impl ShadowSessionManifest {
    /// Fails unless this capture was produced by the same strategy on the same instrument.
    pub fn check_matches(
        &self,
        strategy: &str,
        target_venue: VenueId,
        symbol: &str,
        instrument: &InstrumentSpec,
    ) -> Result<(), CalibrationError> {
        let mut diffs = Vec::new();
        if self.strategy != strategy {
            diffs.push(format!("strategy {} != {strategy}", self.strategy));
        }
        if self.target_venue != target_venue {
            diffs.push(format!("venue {} != {target_venue}", self.target_venue));
        }
        if self.symbol != symbol {
            diffs.push(format!("symbol {} != {symbol}", self.symbol));
        }
        if self.instrument != *instrument {
            diffs.push(format!(
                "instrument {:?} != {instrument:?}",
                self.instrument
            ));
        }
        if diffs.is_empty() {
            Ok(())
        } else {
            Err(CalibrationError::Mismatch(diffs.join("; ")))
        }
    }
}

/// A shadow session's manifest plus its recorded fills.
#[derive(Debug, Clone, PartialEq)]
pub struct ShadowCapture {
    pub manifest: ShadowSessionManifest,
    pub fills: Vec<Fill>,
}

/// Writes `capture` into `dir` (fills first, manifest last so a manifest marks a complete write).
/// Blocking file I/O: call from a blocking context, never a Tokio worker.
pub fn write_shadow_capture(dir: &Path, capture: &ShadowCapture) -> Result<(), CalibrationError> {
    std::fs::create_dir_all(dir).map_err(io_err(dir))?;

    let fills_path = dir.join(SHADOW_FILLS_FILE);
    let file = File::create(&fills_path).map_err(io_err(&fills_path))?;
    let mut w = BufWriter::new(file);
    for fill in &capture.fills {
        serde_json::to_writer(&mut w, fill).map_err(|e| CalibrationError::Io {
            path: fills_path.clone(),
            source: e.into(),
        })?;
        w.write_all(b"\n").map_err(io_err(&fills_path))?;
    }
    w.flush().map_err(io_err(&fills_path))?;
    w.get_ref().sync_all().map_err(io_err(&fills_path))?;

    let manifest_path = dir.join(SHADOW_SESSION_FILE);
    let json = serde_json::to_vec_pretty(&capture.manifest).map_err(|e| CalibrationError::Io {
        path: manifest_path.clone(),
        source: e.into(),
    })?;
    std::fs::write(&manifest_path, json).map_err(io_err(&manifest_path))?;
    Ok(())
}

/// Reads and validates a complete shadow capture from `dir`.
///
/// Fails closed when the capture is incomplete (dropped ticks or fills), its fill file disagrees
/// with the manifest, or it reports more filled orders than submitted orders.
pub fn read_shadow_capture(dir: &Path) -> Result<ShadowCapture, CalibrationError> {
    let manifest_path = dir.join(SHADOW_SESSION_FILE);
    let invalid = |path: &Path, reason: String| CalibrationError::InvalidCapture {
        path: path.to_path_buf(),
        reason,
    };

    let raw = std::fs::read(&manifest_path).map_err(io_err(&manifest_path))?;
    let manifest: ShadowSessionManifest = serde_json::from_slice(&raw)
        .map_err(|e| invalid(&manifest_path, format!("malformed manifest: {e}")))?;
    if manifest.format_version != SHADOW_CAPTURE_FORMAT_VERSION {
        return Err(invalid(
            &manifest_path,
            format!(
                "unsupported format_version {} (expected {SHADOW_CAPTURE_FORMAT_VERSION})",
                manifest.format_version
            ),
        ));
    }
    if manifest.tick_events_dropped > 0 || manifest.fills_dropped > 0 {
        return Err(invalid(
            &manifest_path,
            format!(
                "incomplete capture ({} tick events and {} fills dropped); replay would not see the stream the shadow saw",
                manifest.tick_events_dropped, manifest.fills_dropped
            ),
        ));
    }

    let fills_path = dir.join(SHADOW_FILLS_FILE);
    let file = File::open(&fills_path).map_err(io_err(&fills_path))?;
    let mut fills = Vec::new();
    for (idx, line) in BufReader::new(file).lines().enumerate() {
        let line = line.map_err(io_err(&fills_path))?;
        if line.trim().is_empty() {
            continue;
        }
        if fills.len() >= MAX_SHADOW_FILLS {
            return Err(invalid(
                &fills_path,
                format!("more than {MAX_SHADOW_FILLS} fills"),
            ));
        }
        let fill: Fill = serde_json::from_str(&line)
            .map_err(|e| invalid(&fills_path, format!("line {}: {e}", idx + 1)))?;
        fills.push(fill);
    }
    if fills.len() as u64 != manifest.fills_recorded {
        return Err(invalid(
            &fills_path,
            format!(
                "{} fills on disk but manifest records {}",
                fills.len(),
                manifest.fills_recorded
            ),
        ));
    }
    let filled_orders = distinct_orders(&fills);
    if filled_orders > manifest.orders_submitted {
        return Err(invalid(
            &fills_path,
            format!(
                "{filled_orders} filled orders exceed {} submitted orders",
                manifest.orders_submitted
            ),
        ));
    }
    Ok(ShadowCapture { manifest, fills })
}

/// One side of the comparison: how many orders were sent and which fills came back.
#[derive(Debug, Clone, Copy)]
pub struct CalibrationSide<'a> {
    pub orders_submitted: u64,
    pub fills: &'a [Fill],
}

/// Markout agreement at one horizon.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HorizonCalibration {
    pub horizon_ms: u64,
    pub shadow_samples: u64,
    pub replay_samples: u64,
    pub shadow_mean_net_markout_bps: Option<f64>,
    pub replay_mean_net_markout_bps: Option<f64>,
    /// `|shadow - replay|`, present only when both sides have samples at this horizon.
    pub abs_shadow_minus_replay_markout_bps: Option<f64>,
}

/// Shadow-vs-replay calibration error on one recorded stream.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CalibrationReport {
    pub shadow_orders_submitted: u64,
    pub replay_orders_submitted: u64,
    pub shadow_fill_count: u64,
    pub replay_fill_count: u64,
    /// Distinct orders with at least one fill.
    pub shadow_filled_orders: u64,
    pub replay_filled_orders: u64,
    /// `filled_orders / orders_submitted * 100`; `None` when no orders were submitted.
    pub shadow_fill_rate_pct: Option<f64>,
    pub replay_fill_rate_pct: Option<f64>,
    /// `|shadow_fill_rate_pct - replay_fill_rate_pct|` in percentage points.
    pub abs_shadow_minus_replay_fill_rate_pct: Option<f64>,
    pub horizons: Vec<HorizonCalibration>,
    /// Worst per-horizon net markout gap (bps) over horizons where both sides have samples.
    pub abs_shadow_minus_replay_markout_bps: Option<f64>,
}

/// Calibrates over an in-memory event stream.
pub fn calibrate_events<'e>(
    events: impl IntoIterator<Item = &'e NormalizedEvent>,
    markout_cfg: &MarkoutConfig,
    shadow: CalibrationSide<'_>,
    replay: CalibrationSide<'_>,
) -> CalibrationReport {
    let mut shadow_mk = FillMarkoutReplay::new(markout_cfg, shadow.fills);
    let mut replay_mk = FillMarkoutReplay::new(markout_cfg, replay.fills);
    for ev in events {
        shadow_mk.on_event(ev);
        replay_mk.on_event(ev);
    }
    build_report(shadow, replay, &shadow_mk.finish(), &replay_mk.finish())
}

/// Calibrates over a recorded `.mmtick.zst` file or segment directory (streamed, not loaded).
pub fn calibrate_path(
    path: &Path,
    markout_cfg: &MarkoutConfig,
    shadow: CalibrationSide<'_>,
    replay: CalibrationSide<'_>,
) -> Result<CalibrationReport, CalibrationError> {
    let mut shadow_mk = FillMarkoutReplay::new(markout_cfg, shadow.fills);
    let mut replay_mk = FillMarkoutReplay::new(markout_cfg, replay.fills);
    let mut feed = |ev: &NormalizedEvent| {
        shadow_mk.on_event(ev);
        replay_mk.on_event(ev);
    };
    if path.is_dir() {
        let mut reader = SegmentDirReader::open(path)?;
        while let Some(ev) = reader.next_event()? {
            feed(&ev);
        }
    } else {
        let mut reader = TickReader::open(path)?;
        while let Some(ev) = reader.next_event()? {
            feed(&ev);
        }
    }
    Ok(build_report(
        shadow,
        replay,
        &shadow_mk.finish(),
        &replay_mk.finish(),
    ))
}

/// Feeds one fill set into a [`MarkoutEngine`] interleaved with the tick stream: each fill is
/// recorded just before the first event stamped strictly after it, so its entry mid is the mid
/// in force when it happened.
struct FillMarkoutReplay<'a> {
    engine: MarkoutEngine,
    fills: Vec<&'a Fill>,
    next: usize,
}

impl<'a> FillMarkoutReplay<'a> {
    fn new(cfg: &MarkoutConfig, fills: &'a [Fill]) -> Self {
        let mut sorted: Vec<&Fill> = fills.iter().collect();
        sorted.sort_by_key(|f| f.fill_wall_ns);
        Self {
            engine: MarkoutEngine::new(cfg.clone()),
            fills: sorted,
            next: 0,
        }
    }

    fn on_event(&mut self, ev: &NormalizedEvent) {
        let (_, wall_ns) = event_timestamps(ev);
        while let Some(fill) = self.fills.get(self.next)
            && fill.fill_wall_ns < wall_ns
        {
            self.engine.record_fill((*fill).clone());
            self.next += 1;
        }
        self.engine.on_event(ev);
    }

    fn finish(mut self) -> MarkoutReport {
        for fill in &self.fills[self.next..] {
            self.engine.record_fill((*fill).clone());
        }
        self.engine.report()
    }
}

fn distinct_orders(fills: &[Fill]) -> u64 {
    fills
        .iter()
        .map(|f| f.client_order_id)
        .collect::<BTreeSet<_>>()
        .len() as u64
}

fn fill_rate_pct(filled_orders: u64, orders_submitted: u64) -> Option<f64> {
    (orders_submitted > 0).then(|| filled_orders as f64 / orders_submitted as f64 * 100.0)
}

fn build_report(
    shadow: CalibrationSide<'_>,
    replay: CalibrationSide<'_>,
    shadow_mk: &MarkoutReport,
    replay_mk: &MarkoutReport,
) -> CalibrationReport {
    let shadow_filled_orders = distinct_orders(shadow.fills);
    let replay_filled_orders = distinct_orders(replay.fills);
    let shadow_fill_rate_pct = fill_rate_pct(shadow_filled_orders, shadow.orders_submitted);
    let replay_fill_rate_pct = fill_rate_pct(replay_filled_orders, replay.orders_submitted);
    let abs_fill_rate = shadow_fill_rate_pct
        .zip(replay_fill_rate_pct)
        .map(|(s, r)| (s - r).abs());

    // Both engines share one config, so their horizon lists are identical and aligned.
    let horizons: Vec<HorizonCalibration> = shadow_mk
        .overall
        .iter()
        .zip(&replay_mk.overall)
        .map(|(s, r)| {
            let s_mean = (s.sample_count > 0).then_some(s.mean_net_markout_bps);
            let r_mean = (r.sample_count > 0).then_some(r.mean_net_markout_bps);
            HorizonCalibration {
                horizon_ms: s.horizon_ms,
                shadow_samples: s.sample_count,
                replay_samples: r.sample_count,
                shadow_mean_net_markout_bps: s_mean,
                replay_mean_net_markout_bps: r_mean,
                abs_shadow_minus_replay_markout_bps: s_mean.zip(r_mean).map(|(a, b)| (a - b).abs()),
            }
        })
        .collect();
    let worst_markout_gap = horizons
        .iter()
        .filter_map(|h| h.abs_shadow_minus_replay_markout_bps)
        .reduce(f64::max);

    CalibrationReport {
        shadow_orders_submitted: shadow.orders_submitted,
        replay_orders_submitted: replay.orders_submitted,
        shadow_fill_count: shadow.fills.len() as u64,
        replay_fill_count: replay.fills.len() as u64,
        shadow_filled_orders,
        replay_filled_orders,
        shadow_fill_rate_pct,
        replay_fill_rate_pct,
        abs_shadow_minus_replay_fill_rate_pct: abs_fill_rate,
        horizons,
        abs_shadow_minus_replay_markout_bps: worst_markout_gap,
    }
}

impl std::fmt::Display for CalibrationReport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let pct = |v: Option<f64>| v.map_or_else(|| "n/a".to_string(), |x| format!("{x:.2}%"));
        let bps = |v: Option<f64>| v.map_or_else(|| "n/a".to_string(), |x| format!("{x:+.3}bp"));
        writeln!(f, "=== Shadow-vs-Replay Calibration ===")?;
        writeln!(
            f,
            "Orders: shadow={} replay={} | Fills: shadow={} replay={} | Filled orders: shadow={} replay={}",
            self.shadow_orders_submitted,
            self.replay_orders_submitted,
            self.shadow_fill_count,
            self.replay_fill_count,
            self.shadow_filled_orders,
            self.replay_filled_orders,
        )?;
        writeln!(
            f,
            "Fill rate: shadow={} replay={} | abs_shadow_minus_replay_fill_rate_pct={}",
            pct(self.shadow_fill_rate_pct),
            pct(self.replay_fill_rate_pct),
            self.abs_shadow_minus_replay_fill_rate_pct
                .map_or_else(|| "n/a".to_string(), |x| format!("{x:.2}")),
        )?;
        writeln!(
            f,
            "{:>9} {:>8} {:>8} {:>12} {:>12} {:>10}",
            "Horizon", "N_shadow", "N_replay", "ShadowNetMk", "ReplayNetMk", "AbsDiff"
        )?;
        for h in &self.horizons {
            writeln!(
                f,
                "{:>7}ms {:>8} {:>8} {:>12} {:>12} {:>10}",
                h.horizon_ms,
                h.shadow_samples,
                h.replay_samples,
                bps(h.shadow_mean_net_markout_bps),
                bps(h.replay_mean_net_markout_bps),
                h.abs_shadow_minus_replay_markout_bps
                    .map_or_else(|| "n/a".to_string(), |x| format!("{x:.3}bp")),
            )?;
        }
        writeln!(
            f,
            "abs_shadow_minus_replay_markout_bps (worst horizon) = {}",
            self.abs_shadow_minus_replay_markout_bps
                .map_or_else(|| "n/a".to_string(), |x| format!("{x:.3}"))
        )
    }
}
