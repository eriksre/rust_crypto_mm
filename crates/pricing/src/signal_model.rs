//! Serializable `SignalModelArtifact`, fail-closed schema validator, zero-heap-allocation
//! `<1 µs` online `StackedSignalEvaluator`, and zero-skew `OnlineSignalFeatureTracker`.

use std::collections::HashSet;
use std::fmt;
use std::path::Path;

use mm_core::{MarketEvent, NormalizedEvent, Side, SymbolId, VenueId};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::fair_value::{FairValueError, FairValueEstimator};
use crate::features::{
    FeatureError, microprice_offset_bps, orderbook_imbalance_l1, orderbook_imbalance_l5,
};
use crate::signal_miner::{EnsembleKind, SignalMineReport};
use crate::signal_trackers::{
    LEADER_RET_100MS_NS, LEADER_RET_2S_NS, LEADER_RET_500MS_NS, LEADER_TFI_WINDOW_MS, NS_PER_MS,
    SignalFeatureConfig, SignalVenueState, SingleWindowTfi, TRADE_LEAD_WINDOW_NS,
    VenueApplyOutcome,
};

/// Current serialized schema version for [`SignalModelArtifact`].
///
/// v2 adds explicit [`SignalFeatureConfig`] (feature FV config, staleness bounds, and EWMA
/// half-lives) and [`RequiredStreams`] so offline training and online serving share one contract.
pub const SIGNAL_MODEL_SCHEMA_VERSION: u32 = 2;

/// Maximum number of features compiled into a stack-allocated [`StackedSignalEvaluator`].
/// Covers all 19 base+diagnostic features + 4 per-leader features across all 23 venues (107 total).
pub const MAX_MODEL_FEATURES: usize = 128;

/// Errors returned when building, deserializing, or validating a [`SignalModelArtifact`]
/// or [`StackedSignalEvaluator`].
#[derive(Debug, Error, Clone, PartialEq)]
pub enum SignalModelError {
    #[error("unsupported signal model schema_version {got} (expected {expected})")]
    UnsupportedSchemaVersion { got: u32, expected: u32 },
    #[error("signal model symbol must not be empty")]
    EmptySymbol,
    #[error("primary_horizon_ms must be > 0")]
    InvalidHorizonMs,
    #[error("sample_ms must be > 0")]
    InvalidSampleMs,
    #[error("signal model has no active features")]
    EmptyFeatures,
    #[error("signal model has {got} features, exceeding evaluator capacity {max}")]
    TooManyFeatures { got: usize, max: usize },
    #[error("unknown feature '{0}' in signal model schema")]
    UnknownFeature(String),
    #[error("duplicate feature '{0}' in signal model schema")]
    DuplicateFeature(String),
    #[error("non-finite {field} ({value}) for feature '{feature}'")]
    NonFiniteFeatureParam {
        feature: String,
        field: &'static str,
        value: f64,
    },
    #[error("feature '{feature}' must have finite std > 0, got {std}")]
    NonPositiveStd { feature: String, std: f64 },
    #[error("non-finite model parameter '{field}' ({value})")]
    NonFiniteModelParam { field: &'static str, value: f64 },
    #[error("invalid regime gate '{field}': must be finite and > 0")]
    InvalidRegimeGate { field: &'static str },
    #[error("invalid feature_config parameter '{field}'")]
    InvalidFeatureConfig { field: &'static str },
    #[error("feature_config missing from SignalMineReport")]
    MissingFeatureConfig,
    #[error(
        "feature_config.feature_fv_config targets venue '{fv_venue}', but model targets '{model_venue}'"
    )]
    FeatureFvVenueMismatch {
        fv_venue: VenueId,
        model_venue: VenueId,
    },
    #[error(
        "required_streams.{stream} is {declared}, but active model features require {required}"
    )]
    RequiredStreamsMismatch {
        stream: &'static str,
        declared: bool,
        required: bool,
    },
    #[error("ledger_trials must be >= 1, got {0}")]
    InvalidLedgerTrials(u64),
    #[error("primary horizon {0}ms not found in SignalMineReport")]
    MissingPrimaryHorizon(u64),
    #[error("standardization stats missing for feature '{0}' in SignalMineReport")]
    MissingStandardizationStats(String),
    #[error("signal model targets venue '{model_venue}', but strategy targets '{expected_venue}'")]
    VenueMismatch {
        model_venue: VenueId,
        expected_venue: VenueId,
    },
    #[error("invalid feature FairValueConfig: {0}")]
    FairValue(#[from] FairValueError),
    #[error("invalid feature tracker configuration: {0}")]
    Feature(#[from] FeatureError),
    #[error("JSON parse error: {0}")]
    Json(String),
    #[error("I/O error: {0}")]
    Io(String),
}

/// Canonical typed feature identifier shared between offline [`crate::SignalMiner`] and online
/// [`StackedSignalEvaluator`] (zero string allocation or hashing on the hot path).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FeatureId {
    ObiL1,
    ObiL5,
    MicropriceSkewBps,
    SpreadBps,
    Tfi250ms,
    Tfi2s,
    Tfi10s,
    QuoteImb1s,
    TradeLead200ms,
    VolEwma,
    LeaderConsensusBps,
    SpreadRatioXvenue,
    LeaderTfi1s,
    FundingRateBps,
    MarkVsMidBps,
    FvDispersionBps,
    FvExcessWireLagMs,
    FvMoveLagVarBps2,
    FvTradeThroughActive,
    LeaderBasisDemeaned(VenueId),
    LeaderRet100ms(VenueId),
    LeaderRet500ms(VenueId),
    LeaderRet2s(VenueId),
}

impl FeatureId {
    /// Parses a canonical feature name emitted by [`crate::SignalMiner`] into a typed [`FeatureId`].
    /// Fails loudly with [`SignalModelError::UnknownFeature`] on any unrecognized name.
    pub fn from_canonical_name(name: &str) -> Result<Self, SignalModelError> {
        match name {
            "obi_l1" => return Ok(Self::ObiL1),
            "obi_l5" => return Ok(Self::ObiL5),
            "microprice_skew_bps" => return Ok(Self::MicropriceSkewBps),
            "spread_bps" => return Ok(Self::SpreadBps),
            "tfi_250ms" => return Ok(Self::Tfi250ms),
            "tfi_2s" => return Ok(Self::Tfi2s),
            "tfi_10s" => return Ok(Self::Tfi10s),
            "quote_imb_1s" => return Ok(Self::QuoteImb1s),
            "trade_lead_200ms" => return Ok(Self::TradeLead200ms),
            "vol_ewma" => return Ok(Self::VolEwma),
            "leader_consensus_bps" => return Ok(Self::LeaderConsensusBps),
            "spread_ratio_xvenue" => return Ok(Self::SpreadRatioXvenue),
            "leader_tfi_1s" => return Ok(Self::LeaderTfi1s),
            "funding_rate_bps" => return Ok(Self::FundingRateBps),
            "mark_vs_mid_bps" => return Ok(Self::MarkVsMidBps),
            "fv_dispersion_bps" => return Ok(Self::FvDispersionBps),
            "fv_excess_wire_lag_ms" => return Ok(Self::FvExcessWireLagMs),
            "fv_move_lag_var_bps2" => return Ok(Self::FvMoveLagVarBps2),
            "fv_trade_through_active" => return Ok(Self::FvTradeThroughActive),
            _ => {}
        }

        if let Some(slug) = name.strip_prefix("basis_demeaned_")
            && let Some(venue) = parse_venue_slug(slug)
        {
            return Ok(Self::LeaderBasisDemeaned(venue));
        }

        if let Some(rest) = name.strip_prefix("ret_") {
            if let Some(slug) = rest.strip_suffix("_100ms")
                && let Some(venue) = parse_venue_slug(slug)
            {
                return Ok(Self::LeaderRet100ms(venue));
            }
            if let Some(slug) = rest.strip_suffix("_500ms")
                && let Some(venue) = parse_venue_slug(slug)
            {
                return Ok(Self::LeaderRet500ms(venue));
            }
            if let Some(slug) = rest.strip_suffix("_2s")
                && let Some(venue) = parse_venue_slug(slug)
            {
                return Ok(Self::LeaderRet2s(venue));
            }
        }

        Err(SignalModelError::UnknownFeature(name.to_string()))
    }

    /// Returns the canonical string name matching [`crate::SignalMiner`].
    pub fn canonical_name(self) -> String {
        match self {
            Self::ObiL1 => "obi_l1".to_string(),
            Self::ObiL5 => "obi_l5".to_string(),
            Self::MicropriceSkewBps => "microprice_skew_bps".to_string(),
            Self::SpreadBps => "spread_bps".to_string(),
            Self::Tfi250ms => "tfi_250ms".to_string(),
            Self::Tfi2s => "tfi_2s".to_string(),
            Self::Tfi10s => "tfi_10s".to_string(),
            Self::QuoteImb1s => "quote_imb_1s".to_string(),
            Self::TradeLead200ms => "trade_lead_200ms".to_string(),
            Self::VolEwma => "vol_ewma".to_string(),
            Self::LeaderConsensusBps => "leader_consensus_bps".to_string(),
            Self::SpreadRatioXvenue => "spread_ratio_xvenue".to_string(),
            Self::LeaderTfi1s => "leader_tfi_1s".to_string(),
            Self::FundingRateBps => "funding_rate_bps".to_string(),
            Self::MarkVsMidBps => "mark_vs_mid_bps".to_string(),
            Self::FvDispersionBps => "fv_dispersion_bps".to_string(),
            Self::FvExcessWireLagMs => "fv_excess_wire_lag_ms".to_string(),
            Self::FvMoveLagVarBps2 => "fv_move_lag_var_bps2".to_string(),
            Self::FvTradeThroughActive => "fv_trade_through_active".to_string(),
            Self::LeaderBasisDemeaned(v) => {
                format!("basis_demeaned_{}", v.as_str().replace('-', "_"))
            }
            Self::LeaderRet100ms(v) => format!("ret_{}_100ms", v.as_str().replace('-', "_")),
            Self::LeaderRet500ms(v) => format!("ret_{}_500ms", v.as_str().replace('-', "_")),
            Self::LeaderRet2s(v) => format!("ret_{}_2s", v.as_str().replace('-', "_")),
        }
    }

    /// Returns `true` if this feature depends on cross-venue leader feeds.
    #[inline]
    pub const fn uses_leader_venue(self) -> bool {
        matches!(
            self,
            Self::LeaderConsensusBps
                | Self::SpreadRatioXvenue
                | Self::LeaderTfi1s
                | Self::FvDispersionBps
                | Self::FvTradeThroughActive
                | Self::LeaderBasisDemeaned(_)
                | Self::LeaderRet100ms(_)
                | Self::LeaderRet500ms(_)
                | Self::LeaderRet2s(_)
        )
    }

    /// Returns `true` if this feature requires live `MarketEvent::MarkFunding` telemetry.
    #[inline]
    pub const fn uses_funding_stream(self) -> bool {
        matches!(self, Self::FundingRateBps | Self::MarkVsMidBps)
    }

    /// Returns the specific leader venue referenced by a per-leader feature, if any.
    #[inline]
    pub const fn leader_venue(self) -> Option<VenueId> {
        match self {
            Self::LeaderBasisDemeaned(v)
            | Self::LeaderRet100ms(v)
            | Self::LeaderRet500ms(v)
            | Self::LeaderRet2s(v) => Some(v),
            _ => None,
        }
    }
}

fn parse_venue_slug(slug: &str) -> Option<VenueId> {
    if slug.is_empty() {
        return None;
    }
    let hyphenated = slug.replace('_', "-");
    hyphenated.parse::<VenueId>().ok()
}

/// Optional market-data streams declared by a [`SignalModelArtifact`] so `mm shadow` and
/// `mm trade` automatically subscribe to them (or fail closed when unsupported).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct RequiredStreams {
    /// True when any active feature reads `MarketEvent::MarkFunding` (`funding_rate_bps` /
    /// `mark_vs_mid_bps`).
    pub funding: bool,
}

/// Ordered per-feature z-score standardization and linear weight specification.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ModelFeatureSpec {
    pub name: String,
    /// Train-split feature mean.
    pub mean: f64,
    /// Train-split feature standard deviation (must be finite and strictly `> 0.0`).
    pub std: f64,
    /// Standardized linear weight `w_j` fitted strictly on Train/Val.
    pub weight: f64,
}

/// Optional live regime gate bounds enforced fail-closed by [`StackedSignalEvaluator`].
#[derive(Debug, Clone, Copy, PartialEq, Default, Serialize, Deserialize)]
pub struct RegimeGateConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_spread_bps: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_dispersion_bps: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_staleness_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_excess_wire_lag_ms: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_move_lag_var_bps2: Option<f64>,
}

impl RegimeGateConfig {
    pub fn validate(&self) -> Result<(), SignalModelError> {
        if let Some(v) = self.max_spread_bps
            && (!v.is_finite() || v <= 0.0)
        {
            return Err(SignalModelError::InvalidRegimeGate {
                field: "max_spread_bps",
            });
        }
        if let Some(v) = self.max_dispersion_bps
            && (!v.is_finite() || v <= 0.0)
        {
            return Err(SignalModelError::InvalidRegimeGate {
                field: "max_dispersion_bps",
            });
        }
        if let Some(v) = self.max_staleness_ms
            && v == 0
        {
            return Err(SignalModelError::InvalidRegimeGate {
                field: "max_staleness_ms",
            });
        }
        if let Some(v) = self.max_excess_wire_lag_ms
            && (!v.is_finite() || v <= 0.0)
        {
            return Err(SignalModelError::InvalidRegimeGate {
                field: "max_excess_wire_lag_ms",
            });
        }
        if let Some(v) = self.max_move_lag_var_bps2
            && (!v.is_finite() || v <= 0.0)
        {
            return Err(SignalModelError::InvalidRegimeGate {
                field: "max_move_lag_var_bps2",
            });
        }
        Ok(())
    }
}

/// Read-only audit provenance recorded on [`SignalModelArtifact`] at export time.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ModelProvenance {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git_sha: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dataset_index_sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oos_ic: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deflated_sharpe: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub psr_prob: Option<f64>,
    pub ledger_trials: u64,
    pub train_samples: usize,
    pub val_samples: usize,
    pub test_samples: usize,
}

/// Optional provenance metadata supplied by the CLI when exporting a [`SignalModelArtifact`].
#[derive(Debug, Clone, Default)]
pub struct ExportProvenanceContext {
    pub git_sha: Option<String>,
    pub dataset_index_sha256: Option<String>,
    pub regime_gates: Option<RegimeGateConfig>,
}

fn validate_feature_config(
    cfg: &SignalFeatureConfig,
    expected_target: VenueId,
) -> Result<(), SignalModelError> {
    if cfg.max_quote_staleness_ms == 0 {
        return Err(SignalModelError::InvalidFeatureConfig {
            field: "max_quote_staleness_ms",
        });
    }
    if cfg.mark_funding_max_age_ms == 0 {
        return Err(SignalModelError::InvalidFeatureConfig {
            field: "mark_funding_max_age_ms",
        });
    }
    if !cfg.basis_halflife_ms.is_finite() || cfg.basis_halflife_ms <= 0.0 {
        return Err(SignalModelError::InvalidFeatureConfig {
            field: "basis_halflife_ms",
        });
    }
    if !cfg.vol_halflife_ms.is_finite() || cfg.vol_halflife_ms <= 0.0 {
        return Err(SignalModelError::InvalidFeatureConfig {
            field: "vol_halflife_ms",
        });
    }
    if cfg.feature_fv_config.target_venue != expected_target {
        return Err(SignalModelError::FeatureFvVenueMismatch {
            fv_venue: cfg.feature_fv_config.target_venue,
            model_venue: expected_target,
        });
    }
    cfg.feature_fv_config.validate()?;
    Ok(())
}

/// Versioned, fail-closed serialized stacked weak-signal model exported by `mm signal-mine`
/// (fitted strictly on Train/Validation, never Test) and loaded by `mm replay` / `mm shadow` / `mm trade`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SignalModelArtifact {
    pub schema_version: u32,
    pub target_venue: VenueId,
    pub symbol: String,
    pub primary_horizon_ms: u64,
    pub sample_ms: u64,
    pub ensemble_kind: EnsembleKind,
    pub chosen_lambda: f64,
    pub intercept: f64,
    /// When `false` (default), live inference evaluates the zero-intercept directional signal
    /// `sum_j w_j * z_j`, matching `SignalMiner` H3 so training-period price drift never biases
    /// live trade direction.
    #[serde(default)]
    pub include_intercept_in_signal: bool,
    pub features: Vec<ModelFeatureSpec>,
    /// Exact offline feature-extraction settings (staleness bounds, EWMA half-lives, and
    /// dedicated feature `FairValueConfig`) used to initialize [`OnlineSignalFeatureTracker`].
    pub feature_config: SignalFeatureConfig,
    /// Optional streams required by the active features in this artifact.
    pub required_streams: RequiredStreams,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub regime_gates: Option<RegimeGateConfig>,
    pub provenance: ModelProvenance,
}

impl SignalModelArtifact {
    /// Returns `true` when any active feature in this artifact requires live `MarkFunding` events.
    #[inline]
    pub const fn requires_funding(&self) -> bool {
        self.required_streams.funding
    }

    /// Builds a validated [`SignalModelArtifact`] from a finalized [`SignalMineReport`].
    ///
    /// Strictly uses the Train standardization parameters (`mean`, `std`) and Validation-selected
    /// primary horizon / ensemble weights (`Ridge` or `GreedyOrthogonal`) — OOS Test metrics
    /// (`oos_ic`, `deflated_sharpe`, `psr_prob`) are recorded strictly as read-only provenance.
    pub fn from_report(
        report: &SignalMineReport,
        ctx: ExportProvenanceContext,
    ) -> Result<Self, SignalModelError> {
        let primary_h = report.verdict.primary_horizon_ms;
        let hr = report
            .horizon(primary_h)
            .ok_or(SignalModelError::MissingPrimaryHorizon(primary_h))?;
        let ens = match hr.primary_ensemble_kind {
            EnsembleKind::Ridge => &hr.ridge,
            EnsembleKind::GreedyOrthogonal => &hr.greedy.ensemble,
        };

        let symbol = report
            .symbol_name
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or(SignalModelError::EmptySymbol)?
            .to_string();

        let feature_config = report
            .feature_config
            .ok_or(SignalModelError::MissingFeatureConfig)?;

        let mut features = Vec::with_capacity(ens.feature_weights.len());
        let mut requires_funding = false;
        for fw in &ens.feature_weights {
            let fid = FeatureId::from_canonical_name(&fw.name)?;
            if fid.uses_funding_stream() {
                requires_funding = true;
            }
            let (mean, std, constant) = if let Some(h_std) = &hr.train_standardization {
                let st = h_std
                    .iter()
                    .find(|s| s.name == fw.name)
                    .ok_or_else(|| SignalModelError::MissingStandardizationStats(fw.name.clone()))?;
                (st.train_mean, st.train_std, st.constant_in_train)
            } else {
                let st = report
                    .signals
                    .iter()
                    .find(|s| s.name == fw.name)
                    .ok_or_else(|| SignalModelError::MissingStandardizationStats(fw.name.clone()))?;
                (st.train_mean, st.train_std, st.constant_in_train)
            };
            if constant || !std.is_finite() || std <= 0.0 {
                return Err(SignalModelError::NonPositiveStd {
                    feature: fw.name.clone(),
                    std,
                });
            }
            features.push(ModelFeatureSpec {
                name: fw.name.clone(),
                mean,
                std,
                weight: fw.weight,
            });
        }

        let artifact = Self {
            schema_version: SIGNAL_MODEL_SCHEMA_VERSION,
            target_venue: report.target_venue,
            symbol,
            primary_horizon_ms: hr.horizon_ms,
            sample_ms: report.sample_ms,
            ensemble_kind: hr.primary_ensemble_kind,
            chosen_lambda: ens.chosen_lambda,
            intercept: ens.intercept,
            include_intercept_in_signal: false,
            features,
            feature_config,
            required_streams: RequiredStreams {
                funding: requires_funding,
            },
            regime_gates: ctx.regime_gates,
            provenance: ModelProvenance {
                git_sha: ctx.git_sha,
                dataset_index_sha256: ctx.dataset_index_sha256,
                oos_ic: ens.test.pearson_ic.is_finite().then_some(ens.test.pearson_ic),
                deflated_sharpe: ens.test_edge.dsr.map(|d| d.deflated_sharpe),
                psr_prob: ens.test_edge.dsr.map(|d| d.psr_prob),
                ledger_trials: report.ledger_trials,
                train_samples: ens.train.samples,
                val_samples: ens.val.samples,
                test_samples: ens.test.samples,
            },
        };
        artifact.validate()?;
        Ok(artifact)
    }

    /// Validates schema version, feature names, feature config, required streams, finiteness,
    /// positive std, and regime gate bounds.
    pub fn validate(&self) -> Result<(), SignalModelError> {
        if self.schema_version != SIGNAL_MODEL_SCHEMA_VERSION {
            return Err(SignalModelError::UnsupportedSchemaVersion {
                got: self.schema_version,
                expected: SIGNAL_MODEL_SCHEMA_VERSION,
            });
        }
        if self.symbol.trim().is_empty() {
            return Err(SignalModelError::EmptySymbol);
        }
        if self.primary_horizon_ms == 0 {
            return Err(SignalModelError::InvalidHorizonMs);
        }
        if self.sample_ms == 0 {
            return Err(SignalModelError::InvalidSampleMs);
        }
        if !self.chosen_lambda.is_finite() || self.chosen_lambda <= 0.0 {
            return Err(SignalModelError::NonFiniteModelParam {
                field: "chosen_lambda",
                value: self.chosen_lambda,
            });
        }
        if !self.intercept.is_finite() {
            return Err(SignalModelError::NonFiniteModelParam {
                field: "intercept",
                value: self.intercept,
            });
        }
        if self.provenance.ledger_trials == 0 {
            return Err(SignalModelError::InvalidLedgerTrials(
                self.provenance.ledger_trials,
            ));
        }
        validate_feature_config(&self.feature_config, self.target_venue)?;
        if let Some(gates) = &self.regime_gates {
            gates.validate()?;
        }
        if self.features.is_empty() {
            return Err(SignalModelError::EmptyFeatures);
        }
        if self.features.len() > MAX_MODEL_FEATURES {
            return Err(SignalModelError::TooManyFeatures {
                got: self.features.len(),
                max: MAX_MODEL_FEATURES,
            });
        }

        let mut seen = HashSet::with_capacity(self.features.len());
        let mut derived_funding = false;
        for f in &self.features {
            let fid = FeatureId::from_canonical_name(&f.name)?;
            if !seen.insert(fid) {
                return Err(SignalModelError::DuplicateFeature(f.name.clone()));
            }
            if fid.uses_funding_stream() {
                derived_funding = true;
            }
            if !f.mean.is_finite() {
                return Err(SignalModelError::NonFiniteFeatureParam {
                    feature: f.name.clone(),
                    field: "mean",
                    value: f.mean,
                });
            }
            if !f.std.is_finite() || f.std <= 0.0 {
                return Err(SignalModelError::NonPositiveStd {
                    feature: f.name.clone(),
                    std: f.std,
                });
            }
            if !f.weight.is_finite() {
                return Err(SignalModelError::NonFiniteFeatureParam {
                    feature: f.name.clone(),
                    field: "weight",
                    value: f.weight,
                });
            }
            let inv_std = 1.0 / f.std;
            let eff_w = f.weight * inv_std;
            if !inv_std.is_finite() || !eff_w.is_finite() {
                return Err(SignalModelError::NonPositiveStd {
                    feature: f.name.clone(),
                    std: f.std,
                });
            }
        }
        if self.required_streams.funding != derived_funding {
            return Err(SignalModelError::RequiredStreamsMismatch {
                stream: "funding",
                declared: self.required_streams.funding,
                required: derived_funding,
            });
        }
        Ok(())
    }

    pub fn to_json_pretty(&self) -> Result<String, SignalModelError> {
        self.validate()?;
        serde_json::to_string_pretty(self).map_err(|e| SignalModelError::Json(e.to_string()))
    }

    pub fn from_json_str(raw: &str) -> Result<Self, SignalModelError> {
        let artifact: Self =
            serde_json::from_str(raw).map_err(|e| SignalModelError::Json(e.to_string()))?;
        artifact.validate()?;
        Ok(artifact)
    }

    pub fn write_json_file(&self, path: &Path) -> Result<(), SignalModelError> {
        let json = self.to_json_pretty()?;
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent).map_err(|e| SignalModelError::Io(e.to_string()))?;
        }
        std::fs::write(path, json).map_err(|e| SignalModelError::Io(e.to_string()))
    }

    pub fn from_json_file(path: &Path) -> Result<Self, SignalModelError> {
        let raw = std::fs::read_to_string(path).map_err(|e| SignalModelError::Io(e.to_string()))?;
        Self::from_json_str(&raw)
    }

    /// Returns the distinct explicit leader venues referenced by per-leader features
    /// (`basis_demeaned_*`, `ret_*_100ms`, `ret_*_500ms`, `ret_*_2s`).
    pub fn required_leader_venues(&self) -> Vec<VenueId> {
        let mut out = Vec::new();
        for f in &self.features {
            if let Ok(id) = FeatureId::from_canonical_name(&f.name)
                && let Some(venue) = id.leader_venue()
                && venue != self.target_venue
                && !out.contains(&venue)
            {
                out.push(venue);
            }
        }
        out
    }

    /// Returns `true` if any active feature in this artifact depends on cross-venue leader feeds.
    pub fn uses_leader_venues(&self) -> bool {
        self.features.iter().any(|f| {
            FeatureId::from_canonical_name(&f.name).is_ok_and(FeatureId::uses_leader_venue)
        })
    }
}

// ============================================================================
// Zero-Heap-Allocation Hot-Path Evaluator (<1 µs)
// ============================================================================

/// Compact, `Copy`, zero-allocation per-leader feature snapshot for online inference.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct LeaderFeatureSnapshot {
    pub fresh: bool,
    pub basis_demeaned_bps: f64,
    pub ret_100ms_bps: f64,
    pub ret_500ms_bps: f64,
    pub ret_2s_bps: f64,
}

/// Complete, `Copy`, stack-allocated live feature snapshot passed to [`StackedSignalEvaluator::predict`].
///
/// Optional diagnostics (`funding_rate_bps`, `mark_vs_mid_bps`, `fv_*`) use `Option<...>` so
/// missing or stale readings are never coerced to raw `0.0`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct FeatureSnapshot {
    pub mono_ns: u64,
    /// Age of target venue's latest quote in milliseconds (`None` if unobserved).
    pub target_quote_age_ms: Option<u64>,
    // Target microstructure (10)
    pub obi_l1: f64,
    pub obi_l5: f64,
    pub microprice_skew_bps: f64,
    pub spread_bps: f64,
    pub tfi_250ms: f64,
    pub tfi_2s: f64,
    pub tfi_10s: f64,
    pub quote_imb_1s: f64,
    pub trade_lead_200ms: f64,
    pub vol_ewma: f64,
    // Cross-venue aggregates (3)
    pub leader_consensus_bps: f64,
    pub spread_ratio_xvenue: f64,
    pub leader_tfi_1s: f64,
    // Optional MarkFunding & FairValueEstimator diagnostics (6)
    pub funding_rate_bps: Option<f64>,
    pub mark_vs_mid_bps: Option<f64>,
    pub fv_dispersion_bps: Option<f64>,
    pub fv_excess_wire_lag_ms: Option<f64>,
    pub fv_move_lag_var_bps2: Option<f64>,
    pub fv_trade_through_active: Option<bool>,
    // Per-leader features indexed by `VenueId::as_u8() as usize` (O(1), zero hashing)
    pub leaders: [LeaderFeatureSnapshot; VenueId::COUNT],
}

impl Default for FeatureSnapshot {
    fn default() -> Self {
        Self {
            mono_ns: 0,
            target_quote_age_ms: None,
            obi_l1: 0.0,
            obi_l5: 0.0,
            microprice_skew_bps: 0.0,
            spread_bps: 0.0,
            tfi_250ms: 0.0,
            tfi_2s: 0.0,
            tfi_10s: 0.0,
            quote_imb_1s: 0.0,
            trade_lead_200ms: 0.0,
            vol_ewma: 0.0,
            leader_consensus_bps: 0.0,
            spread_ratio_xvenue: 1.0,
            leader_tfi_1s: 0.0,
            funding_rate_bps: None,
            mark_vs_mid_bps: None,
            fv_dispersion_bps: None,
            fv_excess_wire_lag_ms: None,
            fv_move_lag_var_bps2: None,
            fv_trade_through_active: None,
            leaders: [LeaderFeatureSnapshot::default(); VenueId::COUNT],
        }
    }
}

impl FeatureSnapshot {
    #[inline(always)]
    pub fn get_feature(&self, id: FeatureId) -> Option<f64> {
        match id {
            FeatureId::ObiL1 => Some(self.obi_l1),
            FeatureId::ObiL5 => Some(self.obi_l5),
            FeatureId::MicropriceSkewBps => Some(self.microprice_skew_bps),
            FeatureId::SpreadBps => Some(self.spread_bps),
            FeatureId::Tfi250ms => Some(self.tfi_250ms),
            FeatureId::Tfi2s => Some(self.tfi_2s),
            FeatureId::Tfi10s => Some(self.tfi_10s),
            FeatureId::QuoteImb1s => Some(self.quote_imb_1s),
            FeatureId::TradeLead200ms => Some(self.trade_lead_200ms),
            FeatureId::VolEwma => Some(self.vol_ewma),
            FeatureId::LeaderConsensusBps => Some(self.leader_consensus_bps),
            FeatureId::SpreadRatioXvenue => Some(self.spread_ratio_xvenue),
            FeatureId::LeaderTfi1s => Some(self.leader_tfi_1s),
            FeatureId::FundingRateBps => self.funding_rate_bps,
            FeatureId::MarkVsMidBps => self.mark_vs_mid_bps,
            FeatureId::FvDispersionBps => self.fv_dispersion_bps,
            FeatureId::FvExcessWireLagMs => self.fv_excess_wire_lag_ms,
            FeatureId::FvMoveLagVarBps2 => self.fv_move_lag_var_bps2,
            FeatureId::FvTradeThroughActive => {
                self.fv_trade_through_active.map(|b| if b { 1.0 } else { 0.0 })
            }
            FeatureId::LeaderBasisDemeaned(v) => {
                let l = &self.leaders[v.as_u8() as usize];
                Some(if l.fresh { l.basis_demeaned_bps } else { 0.0 })
            }
            FeatureId::LeaderRet100ms(v) => {
                let l = &self.leaders[v.as_u8() as usize];
                Some(if l.fresh { l.ret_100ms_bps } else { 0.0 })
            }
            FeatureId::LeaderRet500ms(v) => {
                let l = &self.leaders[v.as_u8() as usize];
                Some(if l.fresh { l.ret_500ms_bps } else { 0.0 })
            }
            FeatureId::LeaderRet2s(v) => {
                let l = &self.leaders[v.as_u8() as usize];
                Some(if l.fresh { l.ret_2s_bps } else { 0.0 })
            }
        }
    }
}

/// Reason a [`StackedSignalEvaluator`] refused to emit a live signal under [`RegimeGateConfig`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RegimeGateReason {
    SpreadExceeded,
    DispersionExceeded,
    QuoteStale,
    WireLagExceeded,
    MoveLagVarExceeded,
}

impl fmt::Display for RegimeGateReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SpreadExceeded => f.write_str("spread_exceeded"),
            Self::DispersionExceeded => f.write_str("dispersion_exceeded"),
            Self::QuoteStale => f.write_str("quote_stale"),
            Self::WireLagExceeded => f.write_str("wire_lag_exceeded"),
            Self::MoveLagVarExceeded => f.write_str("move_lag_var_bps2_exceeded"),
        }
    }
}

/// Result of a single hot-path [`StackedSignalEvaluator::predict`] call.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum SignalPrediction {
    /// Model produced a finite forward return forecast in basis points.
    Ready {
        predicted_return_bps: f64,
        /// Count of model terms whose optional feature was missing/stale (`None` -> neutral z = 0).
        missing_features: u16,
    },
    /// Blocked fail-closed by an explicit regime gate bound.
    Gated(RegimeGateReason),
    /// Non-finite intermediate or output value — fail closed, never emit NaN/Inf.
    Invalid,
}

impl SignalPrediction {
    #[inline]
    pub const fn predicted_return_bps(self) -> Option<f64> {
        match self {
            Self::Ready {
                predicted_return_bps,
                ..
            } => Some(predicted_return_bps),
            Self::Gated(_) | Self::Invalid => None,
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct CompiledTerm {
    feature: FeatureId,
    mean: f64,
    /// Precomputed `weight / std` so hot-path scoring is a single subtract + FMA.
    eff_weight: f64,
}

impl Default for CompiledTerm {
    fn default() -> Self {
        Self {
            feature: FeatureId::ObiL1,
            mean: 0.0,
            eff_weight: 0.0,
        }
    }
}

/// Zero-heap-allocation hot-path evaluator compiled from a validated [`SignalModelArtifact`].
#[derive(Debug, Clone)]
pub struct StackedSignalEvaluator {
    target_venue: VenueId,
    primary_horizon_ms: u64,
    intercept: f64,
    include_intercept: bool,
    regime_gates: Option<RegimeGateConfig>,
    terms: [CompiledTerm; MAX_MODEL_FEATURES],
    term_count: usize,
    uses_leader_features: bool,
    uses_funding_stream: bool,
}

impl StackedSignalEvaluator {
    /// Compiles and validates a [`SignalModelArtifact`] into a flat stack-backed evaluator.
    /// Fails loudly on unsupported schema version, unknown/duplicate features, NaN/Inf weights,
    /// non-positive standard deviations, or mismatched feature/stream contracts.
    pub fn try_from_artifact(artifact: &SignalModelArtifact) -> Result<Self, SignalModelError> {
        artifact.validate()?;
        let mut terms = [CompiledTerm::default(); MAX_MODEL_FEATURES];
        let mut uses_leader_features = false;
        let mut uses_funding_stream = false;

        for (i, f) in artifact.features.iter().enumerate() {
            let feature = FeatureId::from_canonical_name(&f.name)?;
            if feature.uses_leader_venue() {
                uses_leader_features = true;
            }
            if feature.uses_funding_stream() {
                uses_funding_stream = true;
            }
            terms[i] = CompiledTerm {
                feature,
                mean: f.mean,
                eff_weight: f.weight / f.std,
            };
        }

        Ok(Self {
            target_venue: artifact.target_venue,
            primary_horizon_ms: artifact.primary_horizon_ms,
            intercept: artifact.intercept,
            include_intercept: artifact.include_intercept_in_signal,
            regime_gates: artifact.regime_gates,
            terms,
            term_count: artifact.features.len(),
            uses_leader_features,
            uses_funding_stream,
        })
    }

    #[inline]
    pub const fn target_venue(&self) -> VenueId {
        self.target_venue
    }

    #[inline]
    pub const fn primary_horizon_ms(&self) -> u64 {
        self.primary_horizon_ms
    }

    #[inline]
    pub const fn feature_count(&self) -> usize {
        self.term_count
    }

    #[inline]
    pub const fn uses_leader_features(&self) -> bool {
        self.uses_leader_features
    }

    #[inline]
    pub const fn requires_funding(&self) -> bool {
        self.uses_funding_stream
    }

    #[inline]
    pub const fn regime_gates(&self) -> Option<RegimeGateConfig> {
        self.regime_gates
    }

    /// Evaluates the compiled linear stacked signal on `snap` with zero heap allocations.
    ///
    /// Every explicitly configured regime gate (`Some(bound)`) fails closed when its diagnostic
    /// value is missing (`None`), non-finite, or exceeds `bound`.
    #[inline]
    pub fn predict(&self, snap: &FeatureSnapshot) -> SignalPrediction {
        if let Some(gates) = &self.regime_gates {
            if let Some(max_spread) = gates.max_spread_bps
                && (!snap.spread_bps.is_finite() || snap.spread_bps > max_spread)
            {
                return SignalPrediction::Gated(RegimeGateReason::SpreadExceeded);
            }
            if let Some(max_disp) = gates.max_dispersion_bps
                && snap
                    .fv_dispersion_bps
                    .is_none_or(|d| !d.is_finite() || d > max_disp)
            {
                return SignalPrediction::Gated(RegimeGateReason::DispersionExceeded);
            }
            if let Some(max_stale) = gates.max_staleness_ms
                && snap
                    .target_quote_age_ms
                    .is_none_or(|age| age > max_stale)
            {
                return SignalPrediction::Gated(RegimeGateReason::QuoteStale);
            }
            if let Some(max_lag) = gates.max_excess_wire_lag_ms
                && snap
                    .fv_excess_wire_lag_ms
                    .is_none_or(|lag| !lag.is_finite() || lag > max_lag)
            {
                return SignalPrediction::Gated(RegimeGateReason::WireLagExceeded);
            }
            if let Some(max_var) = gates.max_move_lag_var_bps2
                && snap
                    .fv_move_lag_var_bps2
                    .is_none_or(|v| !v.is_finite() || v > max_var)
            {
                return SignalPrediction::Gated(RegimeGateReason::MoveLagVarExceeded);
            }
        }

        let mut acc = if self.include_intercept {
            self.intercept
        } else {
            0.0
        };
        let mut missing_features: u16 = 0;

        for term in &self.terms[..self.term_count] {
            match snap.get_feature(term.feature) {
                Some(raw) if raw.is_finite() => {
                    acc = (raw - term.mean).mul_add(term.eff_weight, acc);
                }
                _ => {
                    // Missing optional feature or non-finite value: neutral z = 0.0 (Train mean).
                    missing_features = missing_features.saturating_add(1);
                }
            }
        }

        if !acc.is_finite() {
            return SignalPrediction::Invalid;
        }
        SignalPrediction::Ready {
            predicted_return_bps: acc,
            missing_features,
        }
    }
}

// ============================================================================
// Online Zero-Skew Feature Tracker (shares trackers + feature FV with SignalMiner)
// ============================================================================

/// Explicit fail-loud counters for [`OnlineSignalFeatureTracker`] mirroring
/// [`crate::StreamDiagnostics`] (zero silent drops or uncounted zero-fills).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct OnlineTrackerDiagnostics {
    pub total_events: u64,
    pub rejected_events: u64,
    pub rejected_mark_funding_events: u64,
    pub mark_funding_events: u64,
    pub ooo_clamped_events: u64,
    pub stale_leader_feature_fills: u64,
    pub missing_basis_fills: u64,
    pub missing_history_return_fills: u64,
    pub missing_optional_feature_fills: u64,
    pub mid_history_evictions: u64,
    pub non_finite_feature_fallbacks: u64,
}

/// Online causal feature builder for a single `(target_venue, symbol)` sharing the exact state
/// trackers, staleness/half-life config, and dedicated feature [`FairValueEstimator`] with
/// [`crate::SignalMiner`] for zero train/serve skew.
#[derive(Debug, Clone)]
pub struct OnlineSignalFeatureTracker {
    target_venue: VenueId,
    symbol: SymbolId,
    feature_config: SignalFeatureConfig,
    max_staleness_ns: u64,
    mark_funding_max_age_ns: u64,
    venues: Vec<SignalVenueState>,
    feature_fv: FairValueEstimator,
    fv_epoch_mono_ns: Option<u64>,
    last_event_mono_ns: Option<u64>,
    active_leader_mask: u32,
    leader_tfi: SingleWindowTfi,
    diagnostics: OnlineTrackerDiagnostics,
}

impl OnlineSignalFeatureTracker {
    /// Builds a tracker with default feature-extraction parameters for `(target_venue, symbol)`.
    pub fn new(target_venue: VenueId, symbol: SymbolId) -> Self {
        Self::from_config(
            target_venue,
            symbol,
            SignalFeatureConfig::for_target(target_venue),
        )
        .expect("default SignalFeatureConfig is valid")
    }

    /// Builds a tracker initialized directly from a validated [`SignalModelArtifact`]'s persisted
    /// [`SignalFeatureConfig`] (eliminating hardcoded staleness, half-life, and FV skew).
    pub fn from_artifact(
        artifact: &SignalModelArtifact,
        symbol: SymbolId,
    ) -> Result<Self, SignalModelError> {
        artifact.validate()?;
        Self::from_config(artifact.target_venue, symbol, artifact.feature_config)
    }

    /// Builds a tracker from an explicit [`SignalFeatureConfig`].
    pub fn from_config(
        target_venue: VenueId,
        symbol: SymbolId,
        feature_config: SignalFeatureConfig,
    ) -> Result<Self, SignalModelError> {
        validate_feature_config(&feature_config, target_venue)?;
        let feature_fv = feature_config.build_feature_fv()?;
        let mut venues = Vec::with_capacity(VenueId::COUNT);
        for _ in 0..VenueId::COUNT {
            venues.push(SignalVenueState::new(
                feature_config.basis_halflife_ms,
                feature_config.vol_halflife_ms,
            )?);
        }
        Ok(Self {
            target_venue,
            symbol,
            feature_config,
            max_staleness_ns: feature_config
                .max_quote_staleness_ms
                .saturating_mul(NS_PER_MS),
            mark_funding_max_age_ns: feature_config
                .mark_funding_max_age_ms
                .saturating_mul(NS_PER_MS),
            venues,
            feature_fv,
            fv_epoch_mono_ns: None,
            last_event_mono_ns: None,
            active_leader_mask: 0,
            leader_tfi: SingleWindowTfi::new(LEADER_TFI_WINDOW_MS),
            diagnostics: OnlineTrackerDiagnostics::default(),
        })
    }

    #[inline]
    pub const fn feature_config(&self) -> &SignalFeatureConfig {
        &self.feature_config
    }

    #[inline]
    pub const fn diagnostics(&self) -> OnlineTrackerDiagnostics {
        self.diagnostics
    }

    #[inline]
    fn fv_mono_ns_for(&mut self, mono_ns: u64) -> u64 {
        let epoch = *self.fv_epoch_mono_ns.get_or_insert(mono_ns);
        mono_ns.saturating_sub(epoch).saturating_add(1_000_000_000)
    }

    #[inline]
    fn fv_mono_ns_readonly(&self, mono_ns: u64) -> u64 {
        let epoch = self.fv_epoch_mono_ns.unwrap_or(mono_ns);
        mono_ns.saturating_sub(epoch).saturating_add(1_000_000_000)
    }

    /// Consumes a normalized market event (filtering to `self.symbol`) and updates causal state
    /// and the dedicated feature [`FairValueEstimator`]. Every invalid update is counted in
    /// [`OnlineTrackerDiagnostics`].
    pub fn on_event(&mut self, event: &NormalizedEvent, now_mono_ns: u64) {
        if event.symbol != self.symbol {
            return;
        }
        self.diagnostics.total_events = self.diagnostics.total_events.saturating_add(1);

        let eff_now_ns = if let Some(prev) = self.last_event_mono_ns {
            if now_mono_ns < prev {
                self.diagnostics.ooo_clamped_events =
                    self.diagnostics.ooo_clamped_events.saturating_add(1);
                prev
            } else {
                now_mono_ns
            }
        } else {
            now_mono_ns
        };
        self.last_event_mono_ns = Some(eff_now_ns);

        let v_idx = event.venue.as_u8() as usize;
        let is_target = event.venue == self.target_venue;

        let outcome = self.venues[v_idx].apply_event(event, eff_now_ns, self.max_staleness_ns);
        let is_quote_update = match outcome {
            VenueApplyOutcome::QuoteUpdated {
                mid_history_evictions,
            } => {
                if mid_history_evictions > 0 {
                    self.diagnostics.mid_history_evictions = self
                        .diagnostics
                        .mid_history_evictions
                        .saturating_add(mid_history_evictions);
                }
                true
            }
            VenueApplyOutcome::TradeUpdated => false,
            VenueApplyOutcome::MarkFundingUpdated => {
                self.diagnostics.mark_funding_events =
                    self.diagnostics.mark_funding_events.saturating_add(1);
                false
            }
            VenueApplyOutcome::MarkFundingRejected => {
                self.diagnostics.rejected_events =
                    self.diagnostics.rejected_events.saturating_add(1);
                self.diagnostics.rejected_mark_funding_events = self
                    .diagnostics
                    .rejected_mark_funding_events
                    .saturating_add(1);
                return;
            }
            VenueApplyOutcome::BookCrossedOrEmpty => {
                self.diagnostics.rejected_events =
                    self.diagnostics.rejected_events.saturating_add(1);
                // Keep feature_fv's L2 book in sync across mid-batch crossings (e.g. Lighter
                // sending new higher bids before removing old asks) and crossed snapshots.
                let fv_mono_ns = self.fv_mono_ns_for(eff_now_ns);
                let _ = self.feature_fv.on_event_at(event, fv_mono_ns);
                return;
            }
            VenueApplyOutcome::Rejected => {
                self.diagnostics.rejected_events =
                    self.diagnostics.rejected_events.saturating_add(1);
                return;
            }
            VenueApplyOutcome::Ignored => false,
        };

        // Feed the dedicated feature FairValueEstimator causally using the exact same epoch
        // anchoring as SignalMiner (completely isolated from any quoting FV estimator).
        let fv_mono_ns = self.fv_mono_ns_for(eff_now_ns);
        let _ = self.feature_fv.on_event_at(event, fv_mono_ns);

        if !is_target {
            if self.venues[v_idx].observed {
                self.active_leader_mask |= 1u32 << v_idx;
            }
            if let MarketEvent::Trade {
                qty,
                aggressor_side,
                ..
            } = &event.payload
            {
                self.leader_tfi.on_trade(*aggressor_side, *qty, eff_now_ns);
            }
        }

        if is_quote_update {
            let target_idx = self.target_venue.as_u8() as usize;
            let target_mid = self.venues[target_idx].mid_e8;
            if is_target {
                let mut mask = self.active_leader_mask;
                while mask != 0 {
                    let l_idx = mask.trailing_zeros() as usize;
                    mask &= mask - 1;
                    if self.venues[l_idx].is_quote_fresh(eff_now_ns, self.max_staleness_ns) {
                        let l_mid = self.venues[l_idx].mid_e8;
                        self.venues[l_idx]
                            .basis
                            .update(l_mid, target_mid, eff_now_ns);
                    }
                }
            } else if target_mid > 0
                && self.venues[target_idx].is_quote_fresh(eff_now_ns, self.max_staleness_ns)
            {
                let l_mid = self.venues[v_idx].mid_e8;
                self.venues[v_idx]
                    .basis
                    .update(l_mid, target_mid, eff_now_ns);
            }
        }
    }

    /// Builds a zero-allocation [`FeatureSnapshot`] at `now_mono_ns`, reading live `fv_*`
    /// diagnostics from the tracker's own dedicated feature [`FairValueEstimator`].
    /// Returns `None` until the target venue has a valid top-of-book quote.
    ///
    /// Every stale-leader, uninitialized-basis, missing-history, missing-optional, and non-finite
    /// fallback is explicitly counted in [`OnlineTrackerDiagnostics`].
    pub fn snapshot(&mut self, now_mono_ns: u64) -> Option<FeatureSnapshot> {
        let eff_now_ns = self
            .last_event_mono_ns
            .map_or(now_mono_ns, |last| now_mono_ns.max(last));
        let target_idx = self.target_venue.as_u8() as usize;
        let target = &self.venues[target_idx];
        let (bid, ask) = target.bbo?;
        let target_mid = target.mid_e8;
        if target_mid <= 0 {
            return None;
        }

        let mut non_finite_count = 0u64;
        let mut sanitize = |v: f64| -> f64 {
            if v.is_finite() {
                v
            } else {
                non_finite_count += 1;
                0.0
            }
        };

        let target_quote_age_ms =
            Some(eff_now_ns.saturating_sub(target.last_quote_ns) / NS_PER_MS);
        let obi_l1 = sanitize(orderbook_imbalance_l1(bid.qty, ask.qty));
        let obi_l5 = sanitize(
            if !target.book.bids().is_empty() && !target.book.asks().is_empty() {
                orderbook_imbalance_l5(target.book.bids(), target.book.asks())
            } else {
                obi_l1
            },
        );
        let microprice_skew_bps =
            sanitize(microprice_offset_bps(bid.price, bid.qty, ask.price, ask.qty));
        let target_spread_bps = target.spread_bps;
        let spread_bps = sanitize(target_spread_bps);
        let tfi_vals = target.tfi.values_at(eff_now_ns);
        let tfi_250ms = sanitize(tfi_vals[0]);
        let tfi_2s = sanitize(tfi_vals[1]);
        let tfi_10s = sanitize(tfi_vals[2]);
        let quote_imb_1s = sanitize(target.quote_imb.value_at(eff_now_ns));
        let trade_lead_200ms = sanitize(
            if target.has_trade
                && target.last_trade_ns > target.last_mid_change_ns
                && eff_now_ns.saturating_sub(target.last_trade_ns) <= TRADE_LEAD_WINDOW_NS
            {
                let age_ns = eff_now_ns.saturating_sub(target.last_trade_ns) as f64;
                let recency = (1.0 - age_ns / (TRADE_LEAD_WINDOW_NS as f64)).clamp(0.0, 1.0);
                let sign = match target.last_trade_side {
                    Side::Bid => 1.0,
                    Side::Ask => -1.0,
                };
                sign * recency
            } else {
                0.0
            },
        );
        let vol_ewma = sanitize(target.vol.ewma_vol_bps());

        let mut leaders = [LeaderFeatureSnapshot::default(); VenueId::COUNT];
        let mut consensus_num = 0.0_f64;
        let mut consensus_den = 0.0_f64;
        let mut leader_spread_sum = 0.0_f64;
        let mut fresh_leader_spread_cnt = 0usize;
        let mut stale_leader_fills = 0u64;
        let mut missing_basis_fills = 0u64;
        let mut missing_hist_fills = 0u64;

        let mut mask = self.active_leader_mask;
        while mask != 0 {
            let l_idx = mask.trailing_zeros() as usize;
            mask &= mask - 1;
            let lv = &self.venues[l_idx];
            if lv.is_quote_fresh(eff_now_ns, self.max_staleness_ns) {
                let basis_dm = match lv.basis.demeaned_bps(lv.mid_e8, target_mid) {
                    Some(v) => v,
                    None => {
                        missing_basis_fills += 1;
                        0.0
                    }
                };
                let ret_100 = match lv.mid_history.return_bps_over(
                    eff_now_ns,
                    lv.mid_e8,
                    LEADER_RET_100MS_NS,
                    self.max_staleness_ns,
                ) {
                    Some(v) => v,
                    None => {
                        missing_hist_fills += 1;
                        0.0
                    }
                };
                let ret_500 = match lv.mid_history.return_bps_over(
                    eff_now_ns,
                    lv.mid_e8,
                    LEADER_RET_500MS_NS,
                    self.max_staleness_ns,
                ) {
                    Some(v) => v,
                    None => {
                        missing_hist_fills += 1;
                        0.0
                    }
                };
                let ret_2s = match lv.mid_history.return_bps_over(
                    eff_now_ns,
                    lv.mid_e8,
                    LEADER_RET_2S_NS,
                    self.max_staleness_ns,
                ) {
                    Some(v) => v,
                    None => {
                        missing_hist_fills += 1;
                        0.0
                    }
                };
                leaders[l_idx] = LeaderFeatureSnapshot {
                    fresh: true,
                    basis_demeaned_bps: sanitize(basis_dm),
                    ret_100ms_bps: sanitize(ret_100),
                    ret_500ms_bps: sanitize(ret_500),
                    ret_2s_bps: sanitize(ret_2s),
                };
                if lv.basis.is_initialized() {
                    let age_ms =
                        eff_now_ns.saturating_sub(lv.last_quote_ns) as f64 / 1_000_000.0;
                    let freshness_w = 0.5_f64.powf(age_ms / 1_000.0);
                    consensus_num += freshness_w * basis_dm;
                    consensus_den += freshness_w;
                }
                if lv.spread_bps.is_finite() && lv.spread_bps > 0.0 {
                    leader_spread_sum += lv.spread_bps;
                    fresh_leader_spread_cnt += 1;
                }
            } else {
                stale_leader_fills += 1;
            }
        }

        let leader_consensus_bps = if consensus_den > 1e-12 {
            sanitize(consensus_num / consensus_den)
        } else {
            0.0
        };
        let spread_ratio_xvenue = sanitize(if fresh_leader_spread_cnt > 0 {
            let mean_leader_spread = leader_spread_sum / (fresh_leader_spread_cnt as f64);
            if mean_leader_spread > 1e-6 && target_spread_bps.is_finite() {
                (target_spread_bps / mean_leader_spread).clamp(0.0, 100.0)
            } else {
                1.0
            }
        } else {
            1.0
        });
        let leader_tfi_1s = sanitize(self.leader_tfi.value_at(eff_now_ns));

        let funding_rate_bps = target
            .mark_funding
            .funding_rate_bps(eff_now_ns, self.mark_funding_max_age_ns);
        let mark_vs_mid_bps = target.mark_funding.mark_vs_mid_bps(
            target_mid,
            eff_now_ns,
            self.mark_funding_max_age_ns,
        );

        let fv_now_ns = self.fv_mono_ns_readonly(eff_now_ns);
        let diag = self.feature_fv.diagnostics(fv_now_ns);
        let fv_dispersion_bps = diag.dispersion_bps.filter(|v| v.is_finite());
        let fv_excess_wire_lag_ms = diag
            .excess_wire_lag_ns
            .map(|ns| (ns as f64) / 1_000_000.0)
            .filter(|v| v.is_finite());
        let fv_move_lag_var_bps2 = diag.move_lag_var_bps2.filter(|v| v.is_finite());
        let fv_trade_through_active = diag.dispersion_bps.map(|_| diag.trade_through_active);

        let missing_opt = usize::from(funding_rate_bps.is_none())
            + usize::from(mark_vs_mid_bps.is_none())
            + usize::from(fv_dispersion_bps.is_none())
            + usize::from(fv_excess_wire_lag_ms.is_none())
            + usize::from(fv_move_lag_var_bps2.is_none())
            + usize::from(fv_trade_through_active.is_none());

        self.diagnostics.non_finite_feature_fallbacks = self
            .diagnostics
            .non_finite_feature_fallbacks
            .saturating_add(non_finite_count);
        self.diagnostics.stale_leader_feature_fills = self
            .diagnostics
            .stale_leader_feature_fills
            .saturating_add(stale_leader_fills);
        self.diagnostics.missing_basis_fills = self
            .diagnostics
            .missing_basis_fills
            .saturating_add(missing_basis_fills);
        self.diagnostics.missing_history_return_fills = self
            .diagnostics
            .missing_history_return_fills
            .saturating_add(missing_hist_fills);
        self.diagnostics.missing_optional_feature_fills = self
            .diagnostics
            .missing_optional_feature_fills
            .saturating_add(missing_opt as u64);

        Some(FeatureSnapshot {
            mono_ns: eff_now_ns,
            target_quote_age_ms,
            obi_l1,
            obi_l5,
            microprice_skew_bps,
            spread_bps,
            tfi_250ms,
            tfi_2s,
            tfi_10s,
            quote_imb_1s,
            trade_lead_200ms,
            vol_ewma,
            leader_consensus_bps,
            spread_ratio_xvenue,
            leader_tfi_1s,
            funding_rate_bps,
            mark_vs_mid_bps,
            fv_dispersion_bps,
            fv_excess_wire_lag_ms,
            fv_move_lag_var_bps2,
            fv_trade_through_active,
            leaders,
        })
    }
}
