//! DeFi strategy registry and isolated strategy module seam.
//!
//! Wave 3B parallel strategy builders register new strategies by adding ONLY:
//! 1. Their isolated module file `src/<strategy>.rs`
//! 2. One alphabetical `pub mod <strategy>;` + `StrategyId` variant + `build_strategy` match arm here.

pub mod erc4626_yield_arb;
pub mod noop_smoke;

use std::fmt;
use std::path::Path;
use std::str::FromStr;

use mm_defi_core::{ChainId, DefiStrategy};
use thiserror::Error;

/// Canonical identifiers for registered DeFi strategies.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StrategyId {
    Erc4626YieldArb,
    NoopSmoke,
}

impl StrategyId {
    pub const ALL: &'static [Self] = &[Self::Erc4626YieldArb, Self::NoopSmoke];

    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Erc4626YieldArb => "erc4626_yield_arb",
            Self::NoopSmoke => "noop_smoke",
        }
    }

    pub fn meta(self) -> StrategyMeta {
        match self {
            Self::Erc4626YieldArb => StrategyMeta {
                id: "erc4626_yield_arb",
                name: "Ethereum ERC-4626 Silo Cooldown & Clean Pendle-Morpho Yield Arb",
                summary: "Ethereum strUSD 7-day rolling Silo cooldown rotation (<= $20k cap) + clean Pendle v2 PT <-> Morpho Blue carry & kink auto-deleverage.",
                chains: &[ChainId::Ethereum],
            },
            Self::NoopSmoke => StrategyMeta {
                id: "noop_smoke",
                name: "No-op Smoke Strategy",
                summary: "Foundation smoke-test strategy for verifying replay, shadow, and CLI wiring.",
                chains: &[ChainId::HyperEvm, ChainId::Ethereum],
            },
        }
    }
}

impl fmt::Display for StrategyId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for StrategyId {
    type Err = StrategyBuildError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "erc4626_yield_arb" | "erc4626-yield-arb" => Ok(Self::Erc4626YieldArb),
            "noop_smoke" | "noop-smoke" | "smoke" => Ok(Self::NoopSmoke),
            other => Err(StrategyBuildError::UnknownStrategy(other.to_string())),
        }
    }
}

/// Descriptive metadata returned by [`list_strategies`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StrategyMeta {
    pub id: &'static str,
    pub name: &'static str,
    pub summary: &'static str,
    pub chains: &'static [ChainId],
}

#[derive(Debug, Error)]
pub enum StrategyBuildError {
    #[error("unknown DeFi strategy '{0}' (run `mm defi list` to see registered strategies)")]
    UnknownStrategy(String),
    #[error("failed to read strategy config '{path}': {source}")]
    ConfigIo {
        path: String,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to parse strategy config YAML: {0}")]
    ConfigYaml(#[from] serde_yaml::Error),
    #[error("invalid strategy config: {0}")]
    InvalidConfig(String),
}

/// Lists all registered DeFi strategies and their target chains.
pub fn list_strategies() -> Vec<StrategyMeta> {
    StrategyId::ALL.iter().map(|id| id.meta()).collect()
}

/// Instantiates a registered [`DefiStrategy`] by canonical name and optional YAML config path.
pub fn build_strategy(
    name: &str,
    config_path: Option<&Path>,
) -> Result<Box<dyn DefiStrategy>, StrategyBuildError> {
    let id = StrategyId::from_str(name)?;
    match id {
        StrategyId::Erc4626YieldArb => {
            let cfg = match config_path {
                Some(path) => {
                    let raw = std::fs::read_to_string(path).map_err(|source| {
                        StrategyBuildError::ConfigIo {
                            path: path.display().to_string(),
                            source,
                        }
                    })?;
                    serde_yaml::from_str(&raw)?
                }
                None => erc4626_yield_arb::Erc4626YieldArbConfig::default(),
            };
            let strat = erc4626_yield_arb::Erc4626YieldArb::try_new(cfg)
                .map_err(StrategyBuildError::InvalidConfig)?;
            Ok(Box::new(strat))
        }
        StrategyId::NoopSmoke => {
            let cfg = match config_path {
                Some(path) => {
                    let raw = std::fs::read_to_string(path).map_err(|source| {
                        StrategyBuildError::ConfigIo {
                            path: path.display().to_string(),
                            source,
                        }
                    })?;
                    serde_yaml::from_str(&raw)?
                }
                None => noop_smoke::NoopSmokeConfig::default(),
            };
            Ok(Box::new(noop_smoke::NoopSmokeStrategy::new(cfg)))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_primitives::B256;
    use mm_core::EventTimings;
    use mm_defi_core::{DefiEvent, DefiPayload, Wei};
    use mm_defi_replay::{ReplayStressConfig, run_replay_with_delays};

    #[test]
    fn registry_lists_and_builds_noop_smoke_and_rejects_unknown() {
        let all = list_strategies();
        assert!(!all.is_empty());
        assert!(all.iter().any(|m| m.id == "noop_smoke"));

        let mut strat = build_strategy("noop_smoke", None).unwrap();
        assert_eq!(strat.id(), "noop_smoke");

        assert!(matches!(
            build_strategy("nonexistent_strategy", None),
            Err(StrategyBuildError::UnknownStrategy(_))
        ));

        let events = vec![DefiEvent {
            chain: ChainId::HyperEvm,
            block_number: 1,
            block_hash: B256::repeat_byte(0x01),
            block_timestamp_s: 1_700_000_001,
            base_fee_wei: Wei::from_gwei(1),
            timings: EventTimings::from_wire(1_000_000, 1_700_000_001_000_000_000, 0),
            payload: DefiPayload::NewHead {
                parent_hash: B256::ZERO,
                gas_used: 500_000,
                gas_limit: 2_000_000,
            },
        }];
        let report =
            run_replay_with_delays(strat.as_mut(), &events, &[0, 1], &ReplayStressConfig::default())
                .unwrap();
        assert_eq!(report.strategy_id, "noop_smoke");
        assert_eq!(report.runs.len(), 2);
        assert_eq!(report.runs[0].events_processed, 1);
        assert_eq!(report.runs[0].intents_emitted, 0);
    }
}
