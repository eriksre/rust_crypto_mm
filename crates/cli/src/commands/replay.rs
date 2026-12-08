use std::path::PathBuf;

use anyhow::{Context, Result};
use clap::{Args, ValueEnum};
use mm_core::VenueId;
use mm_replay::{FillModel, LatencyModel, ReplayConfig, ReplayEngine, build_strategy};
use mm_risk::RiskLimits;

use crate::common::resolve_symbol_id_from_path;

#[derive(ValueEnum, Debug, Clone, Copy, PartialEq, Eq)]
pub enum StrategyArg {
    #[value(name = "lead-lag-maker")]
    LeadLagMaker,
    #[value(name = "lead-lag-taker")]
    LeadLagTaker,
    #[value(name = "mean-reversion-fade")]
    MeanReversionFade,
}

impl StrategyArg {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::LeadLagMaker => "lead-lag-maker",
            Self::LeadLagTaker => "lead-lag-taker",
            Self::MeanReversionFade => "mean-reversion-fade",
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

    /// Baseline strategy to replay.
    #[arg(long, value_enum)]
    pub strategy: StrategyArg,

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

    let cfg = ReplayConfig {
        target_venue,
        fill_model: args.fill_model.into(),
        latency: LatencyModel::fixed(
            args.submit_ms.saturating_mul(1_000_000),
            args.cancel_ms.saturating_mul(1_000_000),
        ),
        risk_limits,
        ..ReplayConfig::default()
    };

    let engine = ReplayEngine::try_new(cfg).context("invalid replay configuration")?;
    let strat_name = args.strategy.as_str();

    // Validate strategy creation up front before streaming the archive.
    let mut strategy = build_strategy(strat_name, target_venue, symbol_id)
        .context("failed to initialize replay strategy")?;

    if args.stress {
        let suite = engine
            .run_stress_suite_path(&args.input, || {
                build_strategy(strat_name, target_venue, symbol_id)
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

        if args.json {
            println!("{}", report.to_json_pretty()?);
        } else {
            println!("Input: {} | Symbol: {canonical_symbol}", args.input.display());
            print!("{report}");
        }
    }

    Ok(())
}
