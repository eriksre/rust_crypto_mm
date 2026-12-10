use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use clap::{Args, ValueEnum};
use mm_core::{VenueId, parse_fixed_e8};
use mm_pricing::SignalModelArtifact;
use mm_replay::{
    CalibrationReport, CalibrationSide, FillModel, InstrumentConfig, InstrumentOverride,
    InstrumentSpec, LatencyModel, ReplayConfig, ReplayEngine, ReplayReport, StrategyBuildConfig,
    StrategyFactory, StrategyKind, calibrate_path, read_shadow_capture,
};
use mm_risk::RiskLimits;
use serde::Serialize;

use crate::common::resolve_symbol_id_from_path;

#[derive(ValueEnum, Debug, Clone, Copy, PartialEq, Eq)]
pub enum StrategyArg {
    #[value(name = "lead-lag-maker")]
    LeadLagMaker,
    #[value(name = "lead-lag-taker")]
    LeadLagTaker,
    #[value(name = "mean-reversion-fade")]
    MeanReversionFade,
    #[value(name = "stacked-signal-maker")]
    StackedSignalMaker,
    #[value(name = "stacked-signal-taker")]
    StackedSignalTaker,
}

impl StrategyArg {
    pub const fn to_kind(self) -> StrategyKind {
        match self {
            Self::LeadLagMaker => StrategyKind::LeadLagMaker,
            Self::LeadLagTaker => StrategyKind::LeadLagTaker,
            Self::MeanReversionFade => StrategyKind::MeanReversionFade,
            Self::StackedSignalMaker => StrategyKind::StackedSignalMaker,
            Self::StackedSignalTaker => StrategyKind::StackedSignalTaker,
        }
    }

    pub const fn as_str(self) -> &'static str {
        self.to_kind().as_str()
    }

    pub const fn requires_model(self) -> bool {
        self.to_kind().requires_model()
    }
}

/// Fail-closed loader for `--model <PATH>` shared by `mm replay`, `mm shadow`, and `mm trade`.
pub fn load_validated_signal_model(
    strategy: StrategyArg,
    model_path: Option<&Path>,
    target_venue: VenueId,
    canonical_symbol: &str,
) -> Result<Option<SignalModelArtifact>> {
    match (strategy.requires_model(), model_path) {
        (true, None) => bail!(
            "strategy '{}' requires --model <PATH> pointing to a SignalModelArtifact JSON",
            strategy.as_str()
        ),
        (false, Some(path)) => bail!(
            "--model {} is only valid for model-backed strategies (stacked-signal-maker, stacked-signal-taker), not '{}'",
            path.display(),
            strategy.as_str()
        ),
        (false, None) => Ok(None),
        (true, Some(path)) => {
            let artifact = SignalModelArtifact::from_json_file(path).with_context(|| {
                format!("failed to load SignalModelArtifact from {}", path.display())
            })?;
            if artifact.target_venue != target_venue {
                bail!(
                    "model {} targets venue '{}', but CLI requested '{}'",
                    path.display(),
                    artifact.target_venue.as_str(),
                    target_venue.as_str()
                );
            }
            if !artifact.symbol.eq_ignore_ascii_case(canonical_symbol) {
                bail!(
                    "model {} targets symbol '{}', but CLI requested '{}'",
                    path.display(),
                    artifact.symbol,
                    canonical_symbol
                );
            }
            Ok(Some(artifact))
        }
    }
}

#[derive(ValueEnum, Debug, Clone, Copy, PartialEq, Eq)]
pub enum FillModelArg {
    Pessimistic,
    Touch,
}

impl From<FillModelArg> for FillModel {
    fn from(value: FillModelArg) -> Self {
        match value {
            FillModelArg::Pessimistic => FillModel::Pessimistic,
            FillModelArg::Touch => FillModel::Touch,
        }
    }
}

/// Venue order filters for the traded instrument, as plain decimals (e.g. `--tick-size 0.1`).
/// Defaults are a conservative placeholder; pass the venue's real spec for production backtests.
#[derive(Args, Debug, Clone)]
pub struct InstrumentArgs {
    /// Price tick size of the traded instrument.
    #[arg(long, default_value = "0.0001")]
    pub tick_size: String,

    /// Quantity lot (step) size of the traded instrument.
    #[arg(long, default_value = "0.0001")]
    pub lot_size: String,

    /// Minimum order notional in quote currency (reduce-only orders are exempt).
    #[arg(long, default_value = "5")]
    pub min_notional: String,
}

impl InstrumentArgs {
    pub fn to_spec(&self) -> Result<InstrumentSpec> {
        let parse = |flag: &str, raw: &str| -> Result<i64> {
            parse_fixed_e8(raw.trim().as_bytes())
                .with_context(|| format!("--{flag} '{raw}' is not a decimal number"))
        };
        let spec = InstrumentSpec {
            tick_e8: parse("tick-size", &self.tick_size)?,
            lot_e8: parse("lot-size", &self.lot_size)?,
            min_notional_e8: parse("min-notional", &self.min_notional)?,
        };
        spec.validate().context("invalid instrument spec")?;
        Ok(spec)
    }
}

#[derive(Args, Debug)]
pub struct ReplayArgs {
    /// Path to a `.mmtick.zst` file or directory of recorded segments.
    #[arg(long)]
    pub input: PathBuf,

    /// Target execution venue (e.g. `gate-futures`, `lighter`, `mexc-futures`).
    #[arg(long)]
    pub venue: String,

    /// Canonical symbol to trade (e.g. `BTC-USDT`).
    #[arg(long)]
    pub symbol: String,

    /// Baseline or stacked-signal strategy to replay.
    #[arg(long, value_enum)]
    pub strategy: StrategyArg,

    /// Path to a `SignalModelArtifact` JSON exported by `mm signal-mine --model-out`
    /// (required for `stacked-signal-maker` / `stacked-signal-taker`).
    #[arg(long)]
    pub model: Option<PathBuf>,

    /// Passive maker fill model (`pessimistic` default or `touch` upper bound).
    #[arg(long, value_enum, default_value_t = FillModelArg::Pessimistic)]
    pub fill_model: FillModelArg,

    /// Simulated one-way order submit latency in milliseconds.
    #[arg(long, default_value_t = 15)]
    pub submit_ms: u64,

    /// Simulated one-way order cancel latency in milliseconds.
    #[arg(long, default_value_t = 15)]
    pub cancel_ms: u64,

    /// Optional YAML file matching `mm_risk::RiskLimits` (defaults to `RiskLimits::default()`).
    #[arg(long)]
    pub risk_config: Option<PathBuf>,

    /// Run the full 4-scenario stress suite (Baseline, 2x Fee, +50ms Latency, Combined) with PromotionVerdict.
    #[arg(long)]
    pub stress: bool,

    /// Emit machine-readable JSON instead of formatted summary tables.
    #[arg(long)]
    pub json: bool,

    #[command(flatten)]
    pub instrument: InstrumentArgs,

    /// Shadow capture directory (`mm shadow --record-out`) to calibrate against: replays
    /// `--input` (normally the same directory) and diffs replay fills against the shadow fills.
    #[arg(long, conflicts_with = "stress")]
    pub calibrate_shadow: Option<PathBuf>,
}

#[derive(Serialize)]
struct CalibratedReplay<'a> {
    replay: &'a ReplayReport,
    calibration: &'a CalibrationReport,
}

pub fn run(args: ReplayArgs) -> Result<()> {
    let target_venue: VenueId = args.venue.parse().with_context(|| {
        format!(
            "unknown target venue '{}' (run `mm venues` to list valid venues)",
            args.venue
        )
    })?;
    let (symbol_id, canonical_symbol) = resolve_symbol_id_from_path(&args.input, &args.symbol)?;

    let risk_limits = match &args.risk_config {
        Some(path) => RiskLimits::from_yaml_file(path)
            .with_context(|| format!("failed to load risk config {}", path.display()))?,
        None => RiskLimits::default(),
    };

    let instrument = args.instrument.to_spec()?;
    let strat_kind = args.strategy.to_kind();
    let strat_name = strat_kind.as_str();
    let signal_model = load_validated_signal_model(
        args.strategy,
        args.model.as_deref(),
        target_venue,
        &canonical_symbol,
    )?;

    // Load and validate the shadow capture before any replay work, so a mismatched or
    // incomplete capture fails fast.
    let shadow_capture = match &args.calibrate_shadow {
        Some(dir) => {
            let capture = read_shadow_capture(dir)
                .with_context(|| format!("failed to load shadow capture {}", dir.display()))?;
            capture.manifest.check_matches(
                strat_name,
                target_venue,
                &canonical_symbol,
                &instrument,
            )?;
            Some(capture)
        }
        None => None,
    };

    let cfg = ReplayConfig {
        target_venue,
        fill_model: args.fill_model.into(),
        latency: LatencyModel::fixed(
            args.submit_ms.saturating_mul(1_000_000),
            args.cancel_ms.saturating_mul(1_000_000),
        ),
        risk_limits,
        instruments: InstrumentConfig {
            per_instrument: vec![InstrumentOverride {
                venue: target_venue,
                symbol: symbol_id,
                spec: instrument,
            }],
            ..InstrumentConfig::default()
        },
        ..ReplayConfig::default()
    };

    let engine = ReplayEngine::try_new(cfg).context("invalid replay configuration")?;

    let strat_cfg = StrategyBuildConfig {
        instrument,
        signal_model,
    };

    // Validate strategy creation up front before streaming the archive.
    let mut strategy = StrategyFactory::build_strategy_from_kind(
        strat_kind,
        target_venue,
        symbol_id,
        strat_cfg.clone(),
    )
    .context("failed to initialize replay strategy")?;

    if args.stress {
        let suite = engine
            .run_stress_suite_path(&args.input, || {
                StrategyFactory::build_strategy_from_kind(
                    strat_kind,
                    target_venue,
                    symbol_id,
                    strat_cfg.clone(),
                )
                .expect("strategy validated before stress suite")
            })
            .with_context(|| format!("stress replay failed on {}", args.input.display()))?;

        if args.json {
            println!("{}", suite.to_json_pretty()?);
        } else {
            println!("Input: {} | Symbol: {canonical_symbol}", args.input.display());
            print!("{suite}");
        }
    } else {
        let report = engine
            .run_path(&args.input, strategy.as_mut())
            .with_context(|| format!("replay failed on {}", args.input.display()))?;

        let calibration = match &shadow_capture {
            Some(capture) => {
                if capture.manifest.events_observed != report.stats.events_processed {
                    bail!(
                        "shadow session observed {} events but replay of {} processed {}; \
                         --input must be the shadow capture's own tick stream",
                        capture.manifest.events_observed,
                        args.input.display(),
                        report.stats.events_processed
                    );
                }
                Some(
                    calibrate_path(
                        &args.input,
                        &engine.config().markout_config,
                        CalibrationSide {
                            orders_submitted: capture.manifest.orders_submitted,
                            fills: &capture.fills,
                        },
                        CalibrationSide {
                            orders_submitted: report.stats.intents_emitted,
                            fills: &report.fills,
                        },
                    )
                    .context("shadow-vs-replay calibration failed")?,
                )
            }
            None => None,
        };

        match (&calibration, args.json) {
            (Some(calibration), true) => println!(
                "{}",
                serde_json::to_string_pretty(&CalibratedReplay {
                    replay: &report,
                    calibration,
                })?
            ),
            (None, true) => println!("{}", report.to_json_pretty()?),
            (calibration, false) => {
                println!("Input: {} | Symbol: {canonical_symbol}", args.input.display());
                print!("{report}");
                if let Some(calibration) = calibration {
                    println!();
                    print!("{calibration}");
                }
            }
        }
    }

    Ok(())
}
