use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::time::Duration;

use alloy_primitives::Address;
use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use clap::{Args, Subcommand};
use futures_util::future::join_all;
use mm_core::{MarketEvent, MonotonicClock};
use mm_defi_core::{
    ChainId, DefiEvent, DefiExecError, DefiExecutor, DefiIntent, DefiPayload, DefiRiskDurableState,
    DefiRiskGuard, DefiRiskLimits, DefiRiskStateStore, DefiStrategy, ExecutionVenue,
    GuardedDefiExecutor, HyperliquidActionKind, HyperliquidOrderAction, RpcStatusKind, SimOutcome,
    TxOutcome, TxSubmissionAck, UsdE8, is_known_dev_chain_address,
};
use mm_defi_evm::LocalEvmSigner;
use mm_defi_evm::protocols::hyperliquid::hip3_asset_id;
use mm_defi_replay::{
    PaperShadowExecutor, ReplayStressConfig, read_fixture_events, run_replay_with_delays,
};
use mm_defi_rpc::{
    BlockTag, BroadcastConfig, ChainExecutionEndpoints, DefiWsRacer,
    HYPERLIQUID_TESTNET_INFO_URL, HedgedRpcClient, HedgedRpcConfig, HlClearinghouseState,
    HlVenuePosition, HttpProviderConfig, LiveEvmExecutor, LiveHyperliquidConfig, LiveHyperliquidExecutor,
    NonceManager, RpcProbeConfig, TxBroadcaster, WsProviderConfig, WsRacerConfig, WsRacerHandle,
    format_reqwest_error, probe_rpc, redact_url, scrub_url_secrets,
};
use mm_defi_strategies::dln_evm_filler::{LiveDlnCollectorConfig, fetch_live_dln_events};
use mm_defi_strategies::erc4626_yield_arb::{
    Erc4626YieldArbConfig, LiveYieldCollectorConfig, fetch_live_yield_events,
};
use mm_defi_strategies::hip3_cross_dex::{
    Hip3CollectorConfig, Hip3CrossDexConfig, fetch_live_hip3_events_with_client,
};
use mm_defi_strategies::isolated_liquidator::{
    IsolatedLiquidatorConfig, IsolatedLiquidatorStrategy, discover_hyperevm_borrowers,
    fetch_live_snapshot_events,
};
use mm_defi_strategies::{StrategyId, build_strategy, list_strategies};
use parking_lot::Mutex;
use serde::Deserialize;
use tokio::time::Instant;
use tracing::{error, info, warn};

/// Hard daily loss cap enforced by default in `mm defi run` per AGENTS.md ($40.00 in `1e-8` USD).
const MAX_DEFAULT_LIVE_DAILY_LOSS_E8: i128 = 4_000_000_000;

#[derive(Args, Debug)]
pub struct DefiArgs {
    #[command(subcommand)]
    pub command: DefiSubcommand,
}

#[derive(Subcommand, Debug)]
pub enum DefiSubcommand {
    /// List all registered DeFi strategies and target chains.
    List,
    /// Probe HTTP (`eth_blockNumber` + Multicall3 `eth_call`) and N-way WS `newHeads` race latency.
    #[command(name = "probe-rpc")]
    ProbeRpc(ProbeRpcArgs),
    /// Deterministically replay a `.defitick.zst` or JSON/JSONL fixture across delay & gas stress.
    Replay(DefiReplayArgs),
    /// Run a DeFi strategy in read-only shadow mode (zero private keys, zero live tx submission).
    Shadow(DefiShadowArgs),
    /// Run a DeFi strategy live (STRICTLY requires `--i-accept-live-risk`, `--risk-config`, and env-var signer keys).
    Run(DefiRunArgs),
}

#[derive(Args, Debug)]
pub struct ProbeRpcArgs {
    /// Target EVM chain slug or numeric ID (e.g. `hyperevm`, `base`, `arbitrum`, `ethereum`, `monad`).
    #[arg(long)]
    pub chain: String,
    /// Comma-separated HTTP RPC URLs to benchmark.
    #[arg(long, value_delimiter = ',')]
    pub http: Vec<String>,
    /// Comma-separated WebSocket RPC URLs to race on `newHeads`.
    #[arg(long, value_delimiter = ',')]
    pub ws: Vec<String>,
    /// Duration of the WS arrival race in seconds.
    #[arg(long, default_value_t = 15)]
    pub seconds: u64,
    /// Number of warm HTTP samples per method (`eth_blockNumber` and Multicall3 `eth_call`).
    #[arg(long, default_value_t = 10)]
    pub samples: usize,
}

#[derive(Args, Debug)]
pub struct DefiReplayArgs {
    /// Registered strategy ID (see `mm defi list`).
    #[arg(long)]
    pub strategy: String,
    /// Optional strategy YAML config path.
    #[arg(long)]
    pub config: Option<PathBuf>,
    /// Input `.defitick.zst`, `.jsonl`, or `.json` fixture path.
    #[arg(long)]
    pub input: PathBuf,
    /// Comma-separated delay horizons in blocks/ticks (default `0,1,2,5`).
    #[arg(long, value_delimiter = ',', default_values_t = vec![0usize, 1, 2, 5])]
    pub delays: Vec<usize>,
    /// Gas cost multiplier in basis points (`10000` = 1.0x, `20000` = 2.0x gas spike).
    #[arg(long, default_value_t = 10_000)]
    pub gas_mult_bps: u32,
    /// Gross profit decay per delay step in basis points (`0` = none).
    #[arg(long, default_value_t = 0)]
    pub decay_per_delay_bps: u32,
    /// Optional risk limits YAML file (defaults to `DefiRiskLimits::default()`).
    #[arg(long)]
    pub risk_config: Option<PathBuf>,
}

#[derive(Args, Debug)]
pub struct DefiShadowArgs {
    /// Registered strategy ID (see `mm defi list`).
    #[arg(long)]
    pub strategy: String,
    /// Optional strategy YAML config path.
    #[arg(long)]
    pub config: Option<PathBuf>,
    /// Optional risk limits YAML file.
    #[arg(long)]
    pub risk_config: Option<PathBuf>,
    /// Optional chain override for live WS/HTTP feeds in shadow mode.
    #[arg(long)]
    pub chain: Option<String>,
    /// Optional comma-separated HTTP RPC/API URLs override (otherwise uses config or safe public defaults).
    #[arg(long, value_delimiter = ',')]
    pub http: Vec<String>,
    /// Optional comma-separated WS RPC URLs for live read-only shadow heads.
    #[arg(long, value_delimiter = ',')]
    pub ws: Vec<String>,
    /// Live collector polling cadence in milliseconds.
    #[arg(long, default_value_t = 2_000)]
    pub poll_ms: u64,
    /// Maximum runtime duration in seconds.
    #[arg(long, default_value_t = 30)]
    pub seconds: u64,
    /// Explicit offline wiring dry-run (validates strategy/risk config with zero network calls).
    #[arg(long, default_value_t = false)]
    pub dry_run: bool,
    /// Read Hyperliquid testnet (`api.hyperliquid-testnet.xyz`) instead of mainnet
    /// (`hip3_cross_dex` only).
    #[arg(long, default_value_t = false)]
    pub testnet: bool,
    /// `isolated_liquidator` only: discover risky HyperEVM borrowers at startup (Morpho API seed +
    /// on-chain `Borrow` logs, verified at one pinned block) and add them to `watched_borrowers`.
    /// On by default when the config's `watched_borrowers` is empty; `--discover-borrowers=false`
    /// turns it off, `--discover-borrowers` turns it on alongside explicit entries.
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    pub discover_borrowers: Option<bool>,
}

#[derive(Args, Debug)]
pub struct DefiRunArgs {
    /// Registered strategy ID (see `mm defi list`).
    #[arg(long)]
    pub strategy: String,
    /// Strategy YAML config path.
    #[arg(long)]
    pub config: PathBuf,
    /// Risk limits YAML path (MANDATORY for live mode).
    #[arg(long)]
    pub risk_config: PathBuf,
    /// Environment variable name holding the primary 32-byte hex private key (never pass keys via CLI!).
    #[arg(long, default_value = "DEFI_STRATEGY_PRIVATE_KEY")]
    pub signer_key_env: String,
    /// Optional environment variable name holding the Hyperliquid L1 API Agent key
    /// (defaults to strategy config `agent_key_env` for `hip3_cross_dex`, or `DEFI_HIP3_AGENT_KEY` for DLN HL hedges).
    #[arg(long)]
    pub hl_agent_key_env: Option<String>,
    /// Optional expected public wallet address (`0x...`); startup fails loudly on mismatch.
    #[arg(long)]
    pub expected_wallet: Option<String>,
    /// Optional comma-separated HTTP RPC/API URLs override.
    #[arg(long, value_delimiter = ',')]
    pub http: Vec<String>,
    /// Optional comma-separated WebSocket RPC URLs override for `newHeads` racing.
    #[arg(long, value_delimiter = ',')]
    pub ws: Vec<String>,
    /// Live collector polling cadence in milliseconds.
    #[arg(long, default_value_t = 1_000)]
    pub poll_ms: u64,
    /// Optional maximum runtime duration in seconds (omit to run until Ctrl-C / SIGTERM).
    #[arg(long)]
    pub seconds: Option<u64>,
    /// Explicit override permitting `max_daily_loss_e8 > $40.00` (AGENTS.md early live cap).
    #[arg(long, default_value_t = false)]
    pub allow_loss_cap_above_40: bool,
    /// Explicit operator opt-in acknowledging real capital at risk. Required for live mode.
    #[arg(long, default_value_t = false)]
    pub i_accept_live_risk: bool,
    /// Trade on Hyperliquid testnet (`api.hyperliquid-testnet.xyz`, phantom agent source `b`)
    /// instead of mainnet (`hip3_cross_dex` only).
    #[arg(long, default_value_t = false)]
    pub testnet: bool,
    /// Durable risk state file (daily loss, gas burn, revert streak, HALT latch), locked by this
    /// process and restored on restart so a `$35` halt survives it. Defaults to
    /// `$XDG_STATE_HOME/mm/defi/<strategy>[.testnet].risk.json` (else `~/.local/state/...`).
    #[arg(long)]
    pub risk_state_file: Option<PathBuf>,
    /// `isolated_liquidator` only: discover risky HyperEVM borrowers at startup (Morpho API seed +
    /// on-chain `Borrow` logs, verified at one pinned block) and add them to `watched_borrowers`.
    /// On by default when the config's `watched_borrowers` is empty; `--discover-borrowers=false`
    /// turns it off, `--discover-borrowers` turns it on alongside explicit entries.
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    pub discover_borrowers: Option<bool>,
}

pub async fn run(args: DefiArgs) -> Result<()> {
    match args.command {
        DefiSubcommand::List => run_list(),
        DefiSubcommand::ProbeRpc(a) => run_probe_rpc(a).await,
        DefiSubcommand::Replay(a) => run_replay(a),
        DefiSubcommand::Shadow(a) => run_shadow(a).await,
        DefiSubcommand::Run(a) => run_live(a).await,
    }
}

/// Wrapper delegating [`DefiExecutor`] through `Arc<E>` so shadow mode can share
/// `PaperShadowExecutor` for mark-to-market accounting while `GuardedDefiExecutor` owns execution.
struct SharedExecutor<E>(Arc<E>);

#[async_trait]
impl<E: DefiExecutor> DefiExecutor for SharedExecutor<E> {
    async fn simulate(&self, intent: &DefiIntent) -> Result<SimOutcome, DefiExecError> {
        self.0.simulate(intent).await
    }

    async fn submit(&self, intent: &DefiIntent) -> Result<TxSubmissionAck, DefiExecError> {
        self.0.submit(intent).await
    }

    async fn poll_outcomes(&self) -> Result<Vec<TxOutcome>, DefiExecError> {
        self.0.poll_outcomes().await
    }

    async fn emergency_cancel_pending(&self, chain: ChainId) -> Result<(), DefiExecError> {
        self.0.emergency_cancel_pending(chain).await
    }
}

/// Composite live executor routing every [`DefiIntent`] variant to its real live venue executor:
/// - [`DefiIntent::EvmTx`] -> [`LiveEvmExecutor`] (multi-wallet `HashMap<Address, Arc<LocalEvmSigner>>`)
/// - [`DefiIntent::HyperliquidAction`] -> [`LiveHyperliquidExecutor`]
/// - [`DefiIntent::CexOrder`] -> fails loudly with explicit unsupported error (never silently drops!)
pub struct LiveCompositeExecutor {
    evm: Option<Arc<LiveEvmExecutor>>,
    hyperliquid: Option<Arc<LiveHyperliquidExecutor>>,
}

impl LiveCompositeExecutor {
    pub fn new(
        evm: Option<Arc<LiveEvmExecutor>>,
        hyperliquid: Option<Arc<LiveHyperliquidExecutor>>,
    ) -> Result<Self, DefiExecError> {
        if evm.is_none() && hyperliquid.is_none() {
            return Err(DefiExecError::InvalidIntent(
                "LiveCompositeExecutor requires at least one live venue executor (EVM or Hyperliquid)"
                    .into(),
            ));
        }
        Ok(Self { evm, hyperliquid })
    }
}

#[async_trait]
impl DefiExecutor for LiveCompositeExecutor {
    async fn simulate(&self, intent: &DefiIntent) -> Result<SimOutcome, DefiExecError> {
        match intent {
            DefiIntent::EvmTx(tx) => {
                let Some(evm) = &self.evm else {
                    return Err(DefiExecError::InvalidIntent(format!(
                        "cannot simulate EvmTx intent_id={} on {}: LiveEvmExecutor is not configured",
                        tx.intent_id, tx.chain
                    )));
                };
                evm.simulate(intent).await
            }
            DefiIntent::HyperliquidAction(act) => {
                let Some(hl) = &self.hyperliquid else {
                    return Err(DefiExecError::InvalidIntent(format!(
                        "cannot simulate HyperliquidAction intent_id={}: LiveHyperliquidExecutor is not configured",
                        act.intent_id
                    )));
                };
                hl.simulate(intent).await
            }
            DefiIntent::CexOrder(ord) => Err(DefiExecError::InvalidIntent(format!(
                "unsupported live CexOrder client_order_id={} for venue {:?} symbol {}: no CEX execution gateway is wired into LiveCompositeExecutor",
                ord.client_order_id.0, ord.venue, ord.symbol.0
            ))),
        }
    }

    async fn submit(&self, intent: &DefiIntent) -> Result<TxSubmissionAck, DefiExecError> {
        match intent {
            DefiIntent::EvmTx(tx) => {
                let Some(evm) = &self.evm else {
                    return Err(DefiExecError::InvalidIntent(format!(
                        "cannot submit EvmTx intent_id={} on {}: LiveEvmExecutor is not configured",
                        tx.intent_id, tx.chain
                    )));
                };
                evm.submit(intent).await
            }
            DefiIntent::HyperliquidAction(act) => {
                let Some(hl) = &self.hyperliquid else {
                    return Err(DefiExecError::InvalidIntent(format!(
                        "cannot submit HyperliquidAction intent_id={}: LiveHyperliquidExecutor is not configured",
                        act.intent_id
                    )));
                };
                hl.submit(intent).await
            }
            DefiIntent::CexOrder(ord) => Err(DefiExecError::InvalidIntent(format!(
                "unsupported live CexOrder client_order_id={} for venue {:?} symbol {}: no CEX execution gateway is wired into LiveCompositeExecutor",
                ord.client_order_id.0, ord.venue, ord.symbol.0
            ))),
        }
    }

    async fn poll_outcomes(&self) -> Result<Vec<TxOutcome>, DefiExecError> {
        let mut all = Vec::new();
        if let Some(evm) = &self.evm {
            all.extend(evm.poll_outcomes().await?);
        }
        if let Some(hl) = &self.hyperliquid {
            all.extend(hl.poll_outcomes().await?);
        }
        Ok(all)
    }

    async fn emergency_cancel_pending(&self, chain: ChainId) -> Result<(), DefiExecError> {
        let mut first_err: Option<DefiExecError> = None;
        if let Some(evm) = &self.evm
            && let Err(e) = evm.emergency_cancel_pending(chain).await
        {
            warn!(chain = %chain, error = %e, "LiveEvmExecutor emergency_cancel_pending failed");
            first_err = Some(e);
        }
        if let Some(hl) = &self.hyperliquid
            && let Err(e) = hl.emergency_cancel_pending(chain).await
        {
            warn!(chain = %chain, error = %e, "LiveHyperliquidExecutor emergency_cancel_pending failed");
            if first_err.is_none() {
                first_err = Some(e);
            }
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }
}

fn run_list() -> Result<()> {
    let strategies = list_strategies();
    println!("{:<24} {:<30} SUMMARY", "STRATEGY ID", "CHAINS");
    println!("{}", "-".repeat(96));
    for meta in strategies {
        let chains = meta
            .chains
            .iter()
            .map(|c| c.slug())
            .collect::<Vec<_>>()
            .join(",");
        println!("{:<24} {:<30} {}", meta.id, chains, meta.summary);
    }
    Ok(())
}

async fn run_probe_rpc(args: ProbeRpcArgs) -> Result<()> {
    let chain = ChainId::from_slug(&args.chain)
        .with_context(|| format!("invalid --chain '{}'", args.chain))?;
    let report = probe_rpc(RpcProbeConfig {
        chain,
        http_urls: args.http,
        ws_urls: args.ws,
        duration: Duration::from_secs(args.seconds.max(1)),
        http_samples: args.samples.max(1),
    })
    .await
    .map_err(|e| anyhow::anyhow!("RPC probe failed: {}", scrub_url_secrets(&e.to_string(), "")))?;

    println!("=== DeFi RPC Probe: {} ===", report.chain);
    if !report.http_reports.is_empty() {
        println!(
            "\n{:<42} {:>7} {:>9} {:>9} {:>10} {:>10} {:>5} {:>10}",
            "HTTP ENDPOINT", "OK_BN", "BN_p50ms", "BN_p95ms", "CALL_p50ms", "CALL_p95ms", "429s", "HEAD"
        );
        for h in &report.http_reports {
            let head_str = h
                .latest_block
                .map(|b| b.to_string())
                .unwrap_or_else(|| "-".into());
            let redacted = redact_url(&h.url);
            println!(
                "{:<42} {:>3}/{:<3} {:>9.1} {:>9.1} {:>10.1} {:>10.1} {:>5} {:>10}",
                truncate_str(&redacted, 42),
                h.ok_block_num,
                h.total_block_num,
                h.block_num_p50_ms,
                h.block_num_p95_ms,
                h.eth_call_p50_ms,
                h.eth_call_p95_ms,
                h.http_429_count,
                head_str,
            );
            if let Some(err) = &h.last_error {
                println!("    last_error: {}", scrub_url_secrets(err, &h.url));
            }
        }
    }

    if let Some(ws) = &report.ws_report {
        println!(
            "\nWS Race: unique={} duplicates={} contested={} lead_p50={:.1}ms lead_p95={:.1}ms lead_max={:.1}ms",
            ws.summary.unique_accepted,
            ws.summary.duplicates_dropped,
            ws.summary.contested_samples,
            ws.summary.lead_p50_ms,
            ws.summary.lead_p95_ms,
            ws.summary.lead_max_ms,
        );
        for (idx, p) in ws.summary.providers.iter().enumerate() {
            let raw_url = ws.urls.get(idx).map(String::as_str).unwrap_or("-");
            let redacted = if raw_url == "-" {
                "-".to_string()
            } else {
                redact_url(raw_url)
            };
            println!(
                "  [{}] {:<42} wins={:<4} ({:>5.1}%) dups={:<4} disc={} errs={} head={}",
                p.provider_id,
                truncate_str(&redacted, 42),
                p.wins,
                p.win_pct,
                p.duplicates_dropped,
                p.disconnects,
                p.parse_errors,
                p.latest_block,
            );
        }
    }
    Ok(())
}

/// Builds a strategy strictly for offline `replay` or read-only `shadow` mode.
///
/// For `isolated_liquidator`, the shipped `config/defi_isolated_liquidator.example.yaml` keeps
/// `allow_placeholder_executor: false` with `0x1111...` so `mm defi run` (and `build_strategy`)
/// refuse live execution by default; offline replay/shadow enables `allow_placeholder_executor`
/// solely for simulation while still validating Morpho market IDs, gas ceilings, and decimals.
fn build_strategy_for_offline(
    strategy_id: StrategyId,
    config_path: Option<&Path>,
) -> Result<Box<dyn DefiStrategy>> {
    if strategy_id == StrategyId::IsolatedLiquidator
        && let Some(path) = config_path
    {
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("failed to read strategy config '{}'", path.display()))?;
        let mut cfg: IsolatedLiquidatorConfig = serde_yaml::from_str(&raw)
            .with_context(|| format!("failed to parse strategy config '{}'", path.display()))?;
        if !cfg.allow_placeholder_executor && cfg.validate().is_err() {
            cfg.allow_placeholder_executor = true;
            cfg.validate().with_context(|| {
                format!(
                    "strategy config '{}' failed validation even with offline placeholder allowance",
                    path.display()
                )
            })?;
            info!(
                strategy = "isolated_liquidator",
                config = %path.display(),
                "allowing placeholder executor/sender strictly for offline replay/shadow mode"
            );
        }
        let strat = IsolatedLiquidatorStrategy::new(cfg)
            .map_err(|e| anyhow::anyhow!("invalid isolated_liquidator config: {e}"))?;
        return Ok(Box::new(strat));
    }

    build_strategy(strategy_id.as_str(), config_path)
        .with_context(|| format!("failed to build strategy '{}'", strategy_id.as_str()))
}

fn run_replay(args: DefiReplayArgs) -> Result<()> {
    let strategy_id = StrategyId::from_str(&args.strategy)
        .with_context(|| format!("unknown strategy '{}'", args.strategy))?;
    if args.delays.is_empty() {
        bail!("--delays must specify at least one delay horizon");
    }

    let events = read_fixture_events(&args.input)
        .with_context(|| format!("failed to load replay fixture '{}'", args.input.display()))?;
    let (risk_limits, risk_label) = match &args.risk_config {
        Some(path) => {
            let limits = DefiRiskLimits::from_yaml_file(path)
                .with_context(|| format!("failed to load risk config '{}'", path.display()))?;
            (limits, path.display().to_string())
        }
        None => {
            let limits = DefiRiskLimits::default();
            (
                limits,
                format!(
                    "default (DefiRiskLimits::default(), max_daily_loss={})",
                    UsdE8(DefiRiskLimits::default().max_daily_loss_e8)
                ),
            )
        }
    };
    let stress_cfg = ReplayStressConfig {
        gas_multiplier_bps: args.gas_mult_bps,
        profit_decay_per_delay_bps: args.decay_per_delay_bps,
        risk_limits,
        ..ReplayStressConfig::default()
    };

    // Run each delay horizon on a fresh strategy instance so multi-step strategies (DLN post-fill
    // hedge/unlock, HIP-3 leg tracking, ERC-4626 cooldown state machine) receive interactive
    // `TxOutcome` feedback on every horizon.
    let mut runs = Vec::with_capacity(args.delays.len());
    for &delay in &args.delays {
        let mut strategy = build_strategy_for_offline(strategy_id, args.config.as_deref())?;
        let suite = run_replay_with_delays(strategy.as_mut(), &events, &[delay], &stress_cfg)
            .context("replay simulation failed")?;
        if let Some(r) = suite.runs.into_iter().next() {
            runs.push(r);
        }
    }

    println!(
        "=== DeFi Replay: strategy={} events={} gas_mult_bps={} risk_config={} ===",
        strategy_id.as_str(),
        events.len(),
        args.gas_mult_bps,
        risk_label
    );
    println!(
        "{:<8} {:>8} {:>8} {:>8} {:>12} {:>12} {:>12} {:>12} {:>12} {:>10} {:>10}",
        "DELAY",
        "EMITTED",
        "PASS",
        "REJECT",
        "GROSS_USD",
        "COST_USD",
        "NET_USD",
        "REAL_USD",
        "MTM_USD",
        "DEC_p50ns",
        "DEC_p99ns"
    );
    for run in &runs {
        println!(
            "+{:<7} {:>8} {:>8} {:>8} {:>12} {:>12} {:>12} {:>12} {:>12} {:>10} {:>10}",
            run.delay_steps,
            run.intents_emitted,
            run.risk_accepted,
            run.risk_rejected,
            run.gross_profit_usd_e8,
            run.gas_and_fee_cost_usd_e8,
            run.net_profit_usd_e8,
            run.realized_pnl_usd_e8,
            run.unrealized_pnl_usd_e8,
            run.decision_latency_p50_ns,
            run.decision_latency_p99_ns,
        );
        if !run.reject_breakdown.is_empty() {
            let breakdown: Vec<String> = run
                .reject_breakdown
                .iter()
                .map(|(k, v)| format!("{k}={v}"))
                .collect();
            println!("    rejections: {}", breakdown.join(", "));
        }
    }
    Ok(())
}

/// Live read-only state collector bound to a specific [`StrategyId`].
enum StrategyPoller {
    IsolatedLiquidator {
        cfg: IsolatedLiquidatorConfig,
        clients: Vec<Arc<HedgedRpcClient>>,
        clock: MonotonicClock,
    },
    Hip3CrossDex {
        http: reqwest::Client,
        collector_cfg: Hip3CollectorConfig,
        clock: MonotonicClock,
    },
    Erc4626YieldArb {
        eth_rpc: Arc<HedgedRpcClient>,
        strat_cfg: Box<Erc4626YieldArbConfig>,
        collector_cfg: LiveYieldCollectorConfig,
        clock: MonotonicClock,
    },
    DlnEvmFiller {
        collector_cfg: LiveDlnCollectorConfig,
    },
    NoopSmoke,
}

impl StrategyPoller {
    fn build(
        strategy_id: StrategyId,
        config_path: Option<&Path>,
        http_overrides: &[String],
        chain_override: Option<ChainId>,
        clock: MonotonicClock,
        offline_mode: bool,
        testnet: bool,
    ) -> Result<Self> {
        match strategy_id {
            StrategyId::IsolatedLiquidator => {
                let mut cfg = load_liquidator_config(config_path)?;
                if offline_mode && !cfg.allow_placeholder_executor && cfg.validate().is_err() {
                    cfg.allow_placeholder_executor = true;
                }
                Self::isolated_liquidator(cfg, http_overrides, chain_override, clock)
            }
            StrategyId::Hip3CrossDex => {
                let cfg = load_hip3_config(config_path)?;
                let mut collector_cfg = Hip3CollectorConfig {
                    dexes: cfg.dexes.clone(),
                    symbol_aliases: cfg.symbol_aliases.clone(),
                    ..Hip3CollectorConfig::default()
                };
                if testnet {
                    collector_cfg.info_url = HYPERLIQUID_TESTNET_INFO_URL.to_string();
                }
                if let Some(first_http) = http_overrides.first() {
                    collector_cfg.info_url = first_http.clone();
                }
                let timeout = Duration::from_millis(collector_cfg.timeout_ms.max(1_000));
                let http = reqwest::Client::builder()
                    .tcp_nodelay(true)
                    .connect_timeout(timeout)
                    .timeout(timeout)
                    .user_agent("rust-crypto-mm-hip3/0.3")
                    .build()
                    .map_err(|e| {
                        anyhow::anyhow!(
                            "failed to build HIP-3 reqwest client: {}",
                            format_reqwest_error(e)
                        )
                    })?;
                Ok(Self::Hip3CrossDex {
                    http,
                    collector_cfg,
                    clock,
                })
            }
            StrategyId::Erc4626YieldArb => {
                let strat_cfg = load_erc4626_config(config_path)?;
                let urls = if !http_overrides.is_empty() {
                    http_overrides.to_vec()
                } else {
                    env_csv_urls("DEFI_ETH_HTTP_URLS")
                        .unwrap_or_else(|| default_public_http_rpcs(ChainId::Ethereum))
                };
                let eth_rpc = Arc::new(build_hedged_rpc_client(ChainId::Ethereum, &urls, clock)?);
                Ok(Self::Erc4626YieldArb {
                    eth_rpc,
                    strat_cfg: Box::new(strat_cfg),
                    collector_cfg: LiveYieldCollectorConfig::default(),
                    clock,
                })
            }
            StrategyId::DlnEvmFiller => {
                let mut collector_cfg = LiveDlnCollectorConfig::default();
                for &chain in &mm_defi_evm::protocols::dln::DLN_PHASE1_CHAINS {
                    let urls = if !http_overrides.is_empty() && chain_override == Some(chain) {
                        http_overrides.to_vec()
                    } else if let Some(env_urls) = env_chain_http_urls(chain) {
                        env_urls
                    } else {
                        default_public_http_rpcs(chain)
                    };
                    if let Some(first) = urls.first() {
                        collector_cfg.rpc_urls.insert(chain, first.clone());
                    }
                }
                Ok(Self::DlnEvmFiller { collector_cfg })
            }
            StrategyId::NoopSmoke => Ok(Self::NoopSmoke),
        }
    }

    /// Polls `cfg` (already loaded, and in live mode already merged with discovered borrowers)
    /// on one hedged RPC client per configured chain.
    fn isolated_liquidator(
        cfg: IsolatedLiquidatorConfig,
        http_overrides: &[String],
        chain_override: Option<ChainId>,
        clock: MonotonicClock,
    ) -> Result<Self> {
        let mut clients = Vec::new();
        for c in &cfg.chains {
            if let Some(filter) = chain_override
                && c.chain != filter
            {
                continue;
            }
            let urls = if !http_overrides.is_empty()
                && (chain_override == Some(c.chain) || cfg.chains.len() == 1)
            {
                http_overrides.to_vec()
            } else if !c.http_urls.is_empty() {
                c.http_urls.clone()
            } else {
                default_public_http_rpcs(c.chain)
            };
            if urls.is_empty() {
                continue;
            }
            clients.push(Arc::new(build_hedged_rpc_client(c.chain, &urls, clock)?));
        }
        if clients.is_empty() {
            bail!(
                "isolated_liquidator has no configured HTTP RPC URLs (pass --http or set http_urls in config)"
            );
        }
        Ok(Self::IsolatedLiquidator {
            cfg,
            clients,
            clock,
        })
    }

    fn has_poller(&self) -> bool {
        !matches!(self, Self::NoopSmoke)
    }

    async fn poll(&self) -> Vec<DefiEvent> {
        match self {
            Self::IsolatedLiquidator {
                cfg,
                clients,
                clock,
            } => {
                let futs = clients.iter().map(|client| {
                    let client = Arc::clone(client);
                    async move {
                        let chain = client.chain();
                        match fetch_live_snapshot_events(&client, cfg, clock).await {
                            Ok(evs) => evs,
                            Err(err) => {
                                warn!(
                                    strategy = "isolated_liquidator",
                                    chain = %chain,
                                    error = %scrub_url_secrets(&err.to_string(), ""),
                                    "live snapshot poll failed"
                                );
                                Vec::new()
                            }
                        }
                    }
                });
                join_all(futs).await.into_iter().flatten().collect()
            }
            Self::Hip3CrossDex {
                http,
                collector_cfg,
                clock,
            } => match fetch_live_hip3_events_with_client(http, clock, collector_cfg).await {
                Ok(evs) => evs,
                Err(err) => {
                    warn!(
                        strategy = "hip3_cross_dex",
                        error = %scrub_url_secrets(&err.to_string(), ""),
                        "live HIP-3 poll failed"
                    );
                    Vec::new()
                }
            },
            Self::Erc4626YieldArb {
                eth_rpc,
                strat_cfg,
                collector_cfg,
                clock,
            } => match fetch_live_yield_events(eth_rpc, strat_cfg, collector_cfg, *clock).await {
                Ok(evs) => evs,
                Err(err) => {
                    warn!(
                        strategy = "erc4626_yield_arb",
                        error = %scrub_url_secrets(&err.to_string(), ""),
                        "live ERC-4626/Pendle poll failed"
                    );
                    Vec::new()
                }
            },
            Self::DlnEvmFiller { collector_cfg } => {
                match fetch_live_dln_events(collector_cfg).await {
                    Ok(evs) => evs,
                    Err(err) => {
                        warn!(
                            strategy = "dln_evm_filler",
                            error = %scrub_url_secrets(&err.to_string(), ""),
                            "live DLN order poll failed"
                        );
                        Vec::new()
                    }
                }
            }
            Self::NoopSmoke => Vec::new(),
        }
    }
}

#[derive(Default)]
struct LoopMetrics {
    events_seen: u64,
    polls_completed: u64,
    intents_emitted: u64,
    accepted: u64,
    rejected: u64,
    reject_breakdown: BTreeMap<String, u64>,
}

async fn run_shadow(args: DefiShadowArgs) -> Result<()> {
    let strategy_id = StrategyId::from_str(&args.strategy)
        .with_context(|| format!("unknown strategy '{}'", args.strategy))?;
    ensure_testnet_supported(strategy_id, args.testnet)?;
    ensure_borrower_discovery_supported(strategy_id, args.discover_borrowers)?;
    let mut strategy = build_strategy_for_offline(strategy_id, args.config.as_deref())?;
    let (risk_limits, risk_label) = match &args.risk_config {
        Some(path) => (
            DefiRiskLimits::from_yaml_file(path)
                .with_context(|| format!("failed to load risk config '{}'", path.display()))?,
            path.display().to_string(),
        ),
        None => (
            DefiRiskLimits::default(),
            "default (DefiRiskLimits::default())".to_string(),
        ),
    };
    risk_limits.validate()?;

    let chain_override = match &args.chain {
        Some(s) => Some(ChainId::from_slug(s).with_context(|| format!("invalid --chain '{s}'"))?),
        None => None,
    };
    let primary_chain = chain_override.unwrap_or_else(|| {
        strategy
            .required_chains()
            .first()
            .copied()
            .unwrap_or(ChainId::HyperEvm)
    });

    // Explicit `--dry-run` (or `noop_smoke` without `--ws`) validates wiring without touching the network.
    // Real strategies NEVER silently skip their live poller unless `--dry-run` is explicitly passed!
    if args.dry_run || (strategy_id == StrategyId::NoopSmoke && args.ws.is_empty()) {
        info!(
            strategy = strategy.id(),
            chain = %primary_chain,
            risk_config = %risk_label,
            "shadow dry-run wiring check passed (zero network calls, zero live txs)"
        );
        println!(
            "Shadow dry-run OK: strategy={} chain={} risk_config={} (offline wiring check only; omit --dry-run to poll live feeds)",
            strategy.id(),
            primary_chain,
            risk_label
        );
        return Ok(());
    }

    let clock = MonotonicClock::new();
    let guard = Arc::new(Mutex::new(DefiRiskGuard::new(risk_limits)));
    let paper = Arc::new(PaperShadowExecutor::new(clock));
    let guarded = GuardedDefiExecutor::new(SharedExecutor(Arc::clone(&paper)), Arc::clone(&guard), clock);

    let mut poller = StrategyPoller::build(
        strategy_id,
        args.config.as_deref(),
        &args.http,
        chain_override,
        clock,
        true,
        args.testnet,
    )?;
    if let StrategyPoller::IsolatedLiquidator { cfg, clients, .. } = &mut poller
        && wants_borrower_discovery(args.discover_borrowers, cfg)
    {
        let hyperevm = clients.iter().find(|c| c.chain() == ChainId::HyperEvm);
        merge_discovered_borrowers(cfg, hyperevm.map(Arc::as_ref)).await?;
        // The strategy must evaluate exactly the borrowers the poller reads.
        strategy = Box::new(
            IsolatedLiquidatorStrategy::new(cfg.clone())
                .map_err(|e| anyhow::anyhow!("invalid isolated_liquidator config: {e}"))?,
        );
    }

    let mut racer = spawn_optional_ws_racer(primary_chain, &args.ws, Arc::clone(&guard), clock)?;

    let poll_ms = args.poll_ms.max(100);
    let mut poll_interval = tokio::time::interval(Duration::from_millis(poll_ms));
    poll_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    let deadline = Instant::now() + Duration::from_secs(args.seconds.max(1));
    let mut metrics = LoopMetrics::default();
    let mut price_map: HashMap<String, i64> = HashMap::new();
    let mut out_buf = Vec::new();

    info!(
        strategy = strategy.id(),
        chain = %primary_chain,
        poll_ms,
        seconds = args.seconds.max(1),
        ws_providers = args.ws.len(),
        risk_config = %risk_label,
        "starting live read-only shadow runner (zero private keys, zero tx broadcast)"
    );

    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            break;
        }
        let sleep_deadline = tokio::time::sleep(remaining);
        tokio::pin!(sleep_deadline);

        tokio::select! {
            _ = &mut sleep_deadline => {
                break;
            }
            _ = shutdown_signal() => {
                info!(strategy = strategy.id(), "shadow mode received shutdown signal");
                break;
            }
            maybe_ev = recv_ws_event(&mut racer), if racer.is_some() => {
                match maybe_ev {
                    Some(ev) => {
                        process_event_step(
                            &ev,
                            strategy.as_mut(),
                            &guarded,
                            Some(paper.as_ref()),
                            &mut price_map,
                            &mut out_buf,
                            &mut metrics,
                        ).await?;
                    }
                    None => {
                        warn!(strategy = strategy.id(), "WS racer stream closed in shadow mode");
                        racer = None;
                    }
                }
            }
            _ = poll_interval.tick(), if poller.has_poller() => {
                let events = poller.poll().await;
                metrics.polls_completed += 1;
                for ev in events {
                    process_event_step(
                        &ev,
                        strategy.as_mut(),
                        &guarded,
                        Some(paper.as_ref()),
                        &mut price_map,
                        &mut out_buf,
                        &mut metrics,
                    ).await?;
                }
            }
        }
    }

    let ws_summary = if let Some(r) = racer {
        let s = r.race_summary();
        r.shutdown().await;
        Some(s)
    } else {
        None
    };

    let summary = paper.summary();
    let reject_str = if metrics.reject_breakdown.is_empty() {
        "none".to_string()
    } else {
        metrics
            .reject_breakdown
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join(",")
    };

    println!(
        "Shadow complete: strategy={} chain={} polls={} events={} intents_emitted={} accepted={} rejected={} estimated_pnl={} realized_pnl={} unrealized_pnl={} reject_breakdown={}",
        strategy.id(),
        primary_chain,
        metrics.polls_completed,
        metrics.events_seen,
        metrics.intents_emitted,
        metrics.accepted,
        metrics.rejected,
        summary.estimated_pnl_usd_e8,
        summary.realized_pnl_usd_e8,
        summary.unrealized_pnl_usd_e8,
        reject_str,
    );
    if let Some(race) = ws_summary {
        println!(
            "  ws_race: unique_heads={} duplicates={} lead_p50={:.1}ms lead_p95={:.1}ms",
            race.unique_accepted, race.duplicates_dropped, race.lead_p50_ms, race.lead_p95_ms
        );
    }
    Ok(())
}

async fn run_live(args: DefiRunArgs) -> Result<()> {
    // 1. Hard opt-in gate: NEVER allow live execution without explicit `--i-accept-live-risk`.
    if !args.i_accept_live_risk {
        bail!(
            "REFUSING live execution for strategy '{}': pass `--i-accept-live-risk` to acknowledge real capital at risk (use `mm defi shadow` for read-only testing).",
            args.strategy
        );
    }

    // 2. Load & validate mandatory `--risk-config` and enforce AGENTS.md <= $40.00 loss cap.
    let risk_limits = DefiRiskLimits::from_yaml_file(&args.risk_config).with_context(|| {
        format!(
            "failed to load mandatory live --risk-config '{}'",
            args.risk_config.display()
        )
    })?;
    risk_limits.validate()?;
    if risk_limits.max_daily_loss_e8 > MAX_DEFAULT_LIVE_DAILY_LOSS_E8
        && !args.allow_loss_cap_above_40
    {
        bail!(
            "REFUSING live execution: risk config max_daily_loss_e8 ({}) exceeds AGENTS.md $40.00 cap ($40.00 max for early live experiments); lower max_daily_loss_e8 <= 4000000000 or pass --allow-loss-cap-above-40",
            UsdE8(risk_limits.max_daily_loss_e8)
        );
    }

    let expected_addr: Option<Address> = match &args.expected_wallet {
        Some(s) => Some(
            s.parse::<Address>()
                .with_context(|| format!("invalid --expected-wallet '{s}'"))?,
        ),
        None => None,
    };

    let strategy_id = StrategyId::from_str(&args.strategy)
        .with_context(|| format!("unknown strategy '{}'", args.strategy))?;
    ensure_testnet_supported(strategy_id, args.testnet)?;
    ensure_borrower_discovery_supported(strategy_id, args.discover_borrowers)?;

    let clock = MonotonicClock::new();

    // 3. Validate strategy config strictly for live mode & load ALL required signers BEFORE
    //    opening any RPC/WS network connection!
    let mut live_wiring =
        prepare_live_wiring(strategy_id, &args, &risk_limits, expected_addr, clock).await?;

    // `isolated_liquidator` builds both from its pre-flight config so the strategy evaluates
    // exactly the borrowers the poller reads, discovered ones included.
    let (mut strategy, poller): (Box<dyn DefiStrategy>, StrategyPoller) =
        match live_wiring.liquidator_cfg.take() {
            Some(cfg) => (
                Box::new(
                    IsolatedLiquidatorStrategy::new(cfg.clone())
                        .map_err(|e| anyhow::anyhow!("invalid isolated_liquidator config: {e}"))?,
                ),
                StrategyPoller::isolated_liquidator(cfg, &args.http, None, clock)?,
            ),
            None => (
                build_strategy(strategy_id.as_str(), Some(&args.config)).with_context(|| {
                    format!("failed to build live strategy '{}'", args.strategy)
                })?,
                StrategyPoller::build(
                    strategy_id,
                    Some(&args.config),
                    &args.http,
                    None,
                    clock,
                    false,
                    args.testnet,
                )?,
            ),
        };

    // 4. Durable risk state (M2): lock it before any order and restore the daily counters and
    //    HALT latch of earlier runs, so a restart never resets the $35 cap or a halt.
    let state_path = match &args.risk_state_file {
        Some(path) => path.clone(),
        None => default_risk_state_path(strategy_id, args.testnet)?,
    };
    let network = if args.testnet { "testnet" } else { "mainnet" };
    let (mut persister, saved) = RiskStatePersister::open(&state_path, strategy_id, network).await?;
    let guard = Arc::new(Mutex::new(DefiRiskGuard::new(risk_limits)));
    {
        let mut g = guard.lock();
        g.restore_durable_state(&saved, utc_now_s(clock));
        if let Some(reason) = g.halt_reason() {
            error!(
                strategy = strategy_id.as_str(),
                risk_state = %state_path.display(),
                reason,
                "risk state is HALTED from an earlier run: cancelling and flattening at the venue, then exiting (move the state file aside only after operator review)"
            );
        }
    }
    persister.persist(&guard).await?;
    info!(
        strategy = strategy_id.as_str(),
        risk_state = %state_path.display(),
        network,
        restored_daily_realized_pnl = %UsdE8(saved.daily_realized_pnl_e8),
        restored_daily_gas_burn = %UsdE8(saved.daily_gas_burn_usd_e8),
        restored_halt = saved.halted,
        "durable risk state locked and restored"
    );

    let mut hip3 = live_wiring.hip3;
    let composite = LiveCompositeExecutor::new(live_wiring.evm_executor, live_wiring.hl_executor)
        .map_err(|e| anyhow::anyhow!("failed to construct LiveCompositeExecutor: {e}"))?;
    let guarded = GuardedDefiExecutor::new(composite, Arc::clone(&guard), clock);

    let primary_chain = strategy
        .required_chains()
        .first()
        .copied()
        .unwrap_or(ChainId::HyperEvm);
    let ws_urls = if !args.ws.is_empty() {
        args.ws.clone()
    } else {
        live_wiring.default_ws_urls
    };
    let mut racer = spawn_optional_ws_racer(primary_chain, &ws_urls, Arc::clone(&guard), clock)?;

    let poll_ms = args.poll_ms.max(100);
    let mut poll_interval = tokio::time::interval(Duration::from_millis(poll_ms));
    poll_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut mtm_interval = tokio::time::interval(HL_MTM_REFRESH_INTERVAL);
    mtm_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    let deadline = args
        .seconds
        .map(|s| Instant::now() + Duration::from_secs(s.max(1)));
    let mut metrics = LoopMetrics::default();
    let mut price_map: HashMap<String, i64> = HashMap::new();
    let mut out_buf = Vec::new();
    let mut halt_triggered = false;
    // A failed step still falls through to the emergency cancel below before it is returned.
    let mut step_error: Option<anyhow::Error> = None;

    // 5. Hyperliquid startup reconcile (H-A, H-B, H-K): read the account, cancel resting orders,
    //    flatten positions nothing in this process owns, and set isolated leverage, all before
    //    the strategy can trade. A halted restart skips straight to the exit cancel + flatten.
    if let Err(err) =
        reconcile_hip3_and_persist(hip3.as_mut(), &guarded, &guard, &poller, &mut persister).await
    {
        step_error = Some(err);
    }

    info!(
        strategy = strategy.id(),
        wallets = live_wiring.loaded_wallets.len(),
        primary_chain = %primary_chain,
        poll_ms,
        risk_config = %args.risk_config.display(),
        "starting LIVE DeFi execution loop (GuardedDefiExecutor active)"
    );

    while step_error.is_none() {
        latch_strategy_halt(strategy.as_ref(), &guard);
        if guard.lock().is_halted() {
            halt_triggered = true;
            break;
        }
        if let Some(dl) = deadline
            && Instant::now() >= dl
        {
            info!(strategy = strategy.id(), "live run reached --seconds deadline");
            break;
        }

        let remaining_opt = deadline.map(|dl| dl.saturating_duration_since(Instant::now()));

        tokio::select! {
            _ = async {
                match remaining_opt {
                    Some(rem) => tokio::time::sleep(rem).await,
                    None => std::future::pending::<()>().await,
                }
            } => {
                info!(strategy = strategy.id(), "live run reached --seconds deadline");
                break;
            }
            _ = shutdown_signal() => {
                info!(strategy = strategy.id(), "live runner received Ctrl-C / SIGTERM; cancelling and flattening before exit");
                break;
            }
            maybe_ev = recv_ws_event(&mut racer), if racer.is_some() => {
                match maybe_ev {
                    Some(ev) => {
                        if let Err(err) = process_event_step(
                            &ev,
                            strategy.as_mut(),
                            &guarded,
                            None,
                            &mut price_map,
                            &mut out_buf,
                            &mut metrics,
                        ).await {
                            step_error = Some(err);
                        }
                    }
                    None => {
                        warn!(strategy = strategy.id(), "WS racer stream closed during live run");
                        racer = None;
                    }
                }
            }
            _ = mtm_interval.tick(), if hip3.is_some() => {
                if let Some(h) = hip3.as_mut() {
                    h.refresh_mtm_or_halt(&guarded, &guard).await;
                }
            }
            _ = poll_interval.tick(), if poller.has_poller() => {
                let mut events = poller.poll().await;
                metrics.polls_completed += 1;
                if let Some(h) = hip3.as_mut() {
                    h.withhold_coins_without_leverage(&mut events).await;
                }
                for ev in events {
                    if let Err(err) = process_event_step(
                        &ev,
                        strategy.as_mut(),
                        &guarded,
                        None,
                        &mut price_map,
                        &mut out_buf,
                        &mut metrics,
                    ).await {
                        step_error = Some(err);
                        break;
                    }
                    if guard.lock().is_halted() || strategy.requested_halt().is_some() {
                        break;
                    }
                }
            }
        }

        if let Err(err) = persister.persist(&guard).await {
            guard.lock().halt(format!("risk state persist failed: {err:#}"));
            step_error.get_or_insert(err);
        }
    }

    // 6. Exit sequence on every path (halt, loop-step failure, signal, deadline).
    shut_down_live_run(
        strategy.as_ref(),
        &guarded,
        hip3.as_ref(),
        &mut persister,
        &mut step_error,
    )
    .await;
    if let Some(r) = racer {
        r.shutdown().await;
    }

    let halt_reason = guard.lock().halt_reason().map(ToString::to_string);
    println!(
        "Live run stopped: strategy={} halted={} halt_reason={} polls={} events={} intents_emitted={} accepted={} rejected={} risk_state={}",
        strategy.id(),
        halt_triggered || halt_reason.is_some(),
        halt_reason.as_deref().unwrap_or("none"),
        metrics.polls_completed,
        metrics.events_seen,
        metrics.intents_emitted,
        metrics.accepted,
        metrics.rejected,
        state_path.display(),
    );
    live_run_result(halt_reason, step_error)
}

/// Runs the Hyperliquid startup reconcile (skipped on a halted restart), then persists the risk
/// state, so the equity baseline the reconcile sets (`start_equity_usd_e8`) is on disk before
/// the loop's first tick can submit an order. Without it, a crash in tick 0 restarts with no
/// baseline and re-baselines at the post-loss equity. A failed persist latches HALT; either
/// error is returned for the caller's exit sequence (cancel, flatten, final persist).
async fn reconcile_hip3_and_persist<E: DefiExecutor>(
    hip3: Option<&mut Hip3Live>,
    guarded: &GuardedDefiExecutor<E>,
    guard: &Mutex<DefiRiskGuard>,
    poller: &StrategyPoller,
    persister: &mut RiskStatePersister,
) -> Result<()> {
    if let Some(h) = hip3
        && !guard.lock().is_halted()
    {
        h.startup(guarded, guard, poller)
            .await
            .context("hip3_cross_dex startup reconcile failed")?;
    }
    if let Err(err) = persister.persist(guard).await {
        guard.lock().halt(format!("risk state persist failed: {err:#}"));
        return Err(err.context("persisting the risk state after startup failed"));
    }
    Ok(())
}

/// Latches the guard's HALT when the strategy asked for one (first reason kept).
fn latch_strategy_halt(strategy: &dyn DefiStrategy, guard: &Mutex<DefiRiskGuard>) {
    if let Some(reason) = strategy.requested_halt() {
        let mut g = guard.lock();
        if !g.is_halted() {
            g.halt(format!("strategy requested halt: {reason}"));
        }
    }
}

/// Exit sequence of a live run: latch a halt the strategy requested (even in the step that
/// failed, M3), cancel resting orders, flatten Hyperliquid positions, and persist the risk
/// state. A failed cancel or flatten latches HALT, keeping any earlier root cause, so the run
/// exits with `RISK_HALT_EXIT_CODE` and systemd does not restart it into the open orders (H2).
async fn shut_down_live_run<E: DefiExecutor>(
    strategy: &dyn DefiStrategy,
    guarded: &GuardedDefiExecutor<E>,
    hip3: Option<&Hip3Live>,
    persister: &mut RiskStatePersister,
    step_error: &mut Option<anyhow::Error>,
) {
    let guard = guarded.guard();
    latch_strategy_halt(strategy, &guard);
    for &chain in strategy.required_chains() {
        if let Err(err) = guarded.emergency_cancel_pending(chain).await {
            error!(
                strategy = strategy.id(),
                chain = %chain,
                error = %err,
                "shutdown emergency_cancel_pending FAILED; orders may still rest on the venue"
            );
            guard
                .lock()
                .halt(format!("shutdown cancel of resting orders failed on {chain}: {err}"));
        }
    }
    // Exposure that cannot be flattened latches HALT, so nothing restarts into it unattended.
    if let Some(h) = hip3
        && let Err(err) = h.flatten_venue_positions(guarded).await
    {
        let reason = format!("exit flatten incomplete: {err:#}");
        error!(strategy = strategy.id(), error = %reason, "Hyperliquid positions may still be open");
        guard.lock().halt(reason);
    }
    if let Err(err) = persister.persist(&guard).await {
        guard.lock().halt(format!("risk state persist failed: {err:#}"));
        error!(
            strategy = strategy.id(),
            error = %format!("{err:#}"),
            "FINAL risk state persist failed; the next run may not see this run's losses"
        );
        step_error.get_or_insert(err);
    }
}

/// Only `hip3_cross_dex` has a testnet (Hyperliquid's); every other strategy refuses `--testnet`
/// rather than silently running against mainnet.
fn ensure_testnet_supported(strategy_id: StrategyId, testnet: bool) -> Result<()> {
    if testnet && strategy_id != StrategyId::Hip3CrossDex {
        bail!(
            "--testnet is only supported for hip3_cross_dex (Hyperliquid testnet), not '{}'",
            strategy_id.as_str()
        );
    }
    Ok(())
}

/// `--discover-borrowers` feeds `isolated_liquidator`'s watchlist; any other strategy refuses it
/// rather than silently ignoring it.
fn ensure_borrower_discovery_supported(strategy_id: StrategyId, flag: Option<bool>) -> Result<()> {
    if flag.is_some() && strategy_id != StrategyId::IsolatedLiquidator {
        bail!(
            "--discover-borrowers is only supported for isolated_liquidator, not '{}'",
            strategy_id.as_str()
        );
    }
    Ok(())
}

/// Startup borrower discovery runs when asked, and by default when the YAML lists no borrowers
/// (the liquidator would otherwise watch nothing).
fn wants_borrower_discovery(flag: Option<bool>, cfg: &IsolatedLiquidatorConfig) -> bool {
    flag.unwrap_or(cfg.watched_borrowers.is_empty())
}

/// Discovers risky HyperEVM borrowers for `cfg`'s allowlisted markets and appends them after the
/// YAML's explicit `watched_borrowers` (riskiest first, up to `max_watched_borrowers`).
///
/// A discovery that cannot read shared chain state is an error: the caller asked for it because
/// the watchlist depends on it. A partial one (Morpho API seed down, or an `eth_getLogs` range
/// failed every retry) is still merged, with a warning naming what is missing.
async fn merge_discovered_borrowers(
    cfg: &mut IsolatedLiquidatorConfig,
    hyperevm: Option<&HedgedRpcClient>,
) -> Result<()> {
    let client = hyperevm.ok_or_else(|| {
        anyhow::anyhow!(
            "isolated_liquidator borrower discovery reads HyperEVM, but no hyperevm chain is configured or selected; list watched_borrowers and pass --discover-borrowers=false"
        )
    })?;
    let yaml_borrowers = cfg.watched_borrowers.len();
    let started = Instant::now();
    let report = discover_hyperevm_borrowers(client, cfg).await.map_err(|e| {
        anyhow::anyhow!(
            "isolated_liquidator HyperEVM borrower discovery failed: {}",
            scrub_url_secrets(&e.to_string(), "")
        )
    })?;
    let merge = cfg.merge_watched_borrowers(&report.watched_borrowers());
    info!(
        strategy = "isolated_liquidator",
        block = report.block_number,
        elapsed_ms = started.elapsed().as_millis() as u64,
        morpho_api_candidates = report.morpho_api_candidates,
        log_candidates = report.log_candidates,
        log_blocks_scanned = report.log_blocks_scanned,
        candidates_verified = report.candidates_verified,
        hot = report.hot_count(),
        warm = report.warm_count(),
        below_min_debt = report.below_min_debt,
        at_or_above_warm_health_factor = report.at_or_above_warm_health_factor,
        failed_borrower_reads = report.failed_borrower_reads,
        failed_log_ranges = report.failed_log_ranges.len(),
        complete = report.is_complete(),
        yaml_borrowers,
        added = merge.added,
        duplicates = merge.duplicates,
        dropped_at_cap = merge.dropped_at_cap,
        watched_borrowers = cfg.watched_borrowers.len(),
        "HyperEVM borrower discovery merged into watched_borrowers"
    );
    println!(
        "Borrower discovery: block={} api_candidates={} log_candidates={} verified={} hot={} warm={} failed_log_ranges={} complete={} watched_borrowers={} (yaml={} added={} duplicates={} dropped_at_cap={})",
        report.block_number,
        report.morpho_api_candidates,
        report.log_candidates,
        report.candidates_verified,
        report.hot_count(),
        report.warm_count(),
        report.failed_log_ranges.len(),
        report.is_complete(),
        cfg.watched_borrowers.len(),
        yaml_borrowers,
        merge.added,
        merge.duplicates,
        merge.dropped_at_cap,
    );
    if !report.is_complete() {
        warn!(
            strategy = "isolated_liquidator",
            morpho_api_error = report.morpho_api_error.as_deref().unwrap_or("none"),
            failed_log_ranges = ?report.failed_log_ranges,
            "INCOMPLETE borrower discovery: risky borrowers from the failed source or block ranges may be missing from watched_borrowers until restart"
        );
    }
    Ok(())
}

/// Default durable risk state path:
/// `$XDG_STATE_HOME/mm/defi/<strategy>[.testnet].risk.json`, else `$HOME/.local/state/...`.
fn default_risk_state_path(strategy_id: StrategyId, testnet: bool) -> Result<PathBuf> {
    let base = match std::env::var_os("XDG_STATE_HOME").filter(|v| !v.is_empty()) {
        Some(dir) => PathBuf::from(dir),
        None => {
            let home = std::env::var_os("HOME").filter(|v| !v.is_empty()).ok_or_else(|| {
                anyhow::anyhow!(
                    "cannot derive the default --risk-state-file: neither XDG_STATE_HOME nor HOME is set; pass --risk-state-file"
                )
            })?;
            PathBuf::from(home).join(".local").join("state")
        }
    };
    let network = if testnet { ".testnet" } else { "" };
    Ok(base
        .join("mm")
        .join("defi")
        .join(format!("{}{network}.risk.json", strategy_id.as_str())))
}

fn utc_now_s(clock: MonotonicClock) -> u64 {
    (clock.mono_to_wall_ns(clock.now_mono_ns()).max(0) as u64) / 1_000_000_000
}

/// Owns the locked [`DefiRiskStateStore`] and writes the guard's durable state off the Tokio
/// I/O workers (the store `fsync`s), only when it changed.
struct RiskStatePersister {
    /// `None` only if a persist task panicked; every later persist then fails loudly.
    store: Option<DefiRiskStateStore>,
    last: DefiRiskDurableState,
}

impl RiskStatePersister {
    async fn open(
        path: &Path,
        strategy_id: StrategyId,
        network: &'static str,
    ) -> Result<(Self, DefiRiskDurableState)> {
        let path_buf = path.to_path_buf();
        let (store, saved) = tokio::task::spawn_blocking(move || {
            DefiRiskStateStore::open(&path_buf, strategy_id.as_str(), network)
        })
        .await
        .context("risk state open task panicked")?
        .with_context(|| format!("REFUSING live execution: cannot open risk state '{}'", path.display()))?;
        Ok((
            Self {
                store: Some(store),
                last: saved.clone(),
            },
            saved,
        ))
    }

    async fn persist(&mut self, guard: &Mutex<DefiRiskGuard>) -> Result<()> {
        let snapshot = guard.lock().durable_state();
        if snapshot == self.last {
            return Ok(());
        }
        let mut store = self.store.take().ok_or_else(|| {
            anyhow::anyhow!("risk state store was lost after an earlier persist task panicked")
        })?;
        let to_write = snapshot.clone();
        let (store, res) = tokio::task::spawn_blocking(move || {
            let res = store.persist(&to_write);
            (store, res)
        })
        .await
        .context("risk state persist task panicked")?;
        self.store = Some(store);
        res.context("risk state persist failed")?;
        self.last = snapshot;
        Ok(())
    }
}

/// Outcome of a finished live run: a risk halt wins over any other failure, because only the
/// halt exit status keeps systemd from restarting a halted strategy.
fn live_run_result(halt_reason: Option<String>, step_error: Option<anyhow::Error>) -> Result<()> {
    if let Some(reason) = halt_reason {
        if let Some(err) = step_error {
            error!(error = %format!("{err:#}"), "live loop step failed while the risk guard was halted");
        }
        return Err(crate::RiskHaltExit { reason }.into());
    }
    match step_error {
        Some(err) => Err(err.context("live DeFi loop step failed (pending orders were cancelled)")),
        None => Ok(()),
    }
}

struct LiveWiring {
    evm_executor: Option<Arc<LiveEvmExecutor>>,
    hl_executor: Option<Arc<LiveHyperliquidExecutor>>,
    loaded_wallets: Vec<Address>,
    default_ws_urls: Vec<String>,
    /// Venue-level reconcile, mark-to-market and flatten for `hip3_cross_dex`.
    hip3: Option<Hip3Live>,
    /// `isolated_liquidator`'s pre-flight config, including borrowers discovered at startup; the
    /// live strategy and poller are both built from it.
    liquidator_cfg: Option<IsolatedLiquidatorConfig>,
}

async fn prepare_live_wiring(
    strategy_id: StrategyId,
    args: &DefiRunArgs,
    risk_limits: &DefiRiskLimits,
    expected_addr: Option<Address>,
    clock: MonotonicClock,
) -> Result<LiveWiring> {
    match strategy_id {
        StrategyId::IsolatedLiquidator => {
            let mut cfg = load_liquidator_config(Some(&args.config))?;
            // Reject placeholder executors/senders/pools, dev-chain accounts, and
            // `allow_placeholder_executor: true` BEFORE loading keys/RPCs!
            cfg.validate_for_live()
                .map_err(|e| anyhow::anyhow!("isolated_liquidator live pre-flight rejected: {e}"))?;
            if let Some(sender) = cfg.sender_wallet
                && is_placeholder_evm_address(sender)
            {
                bail!(
                    "REFUSING live isolated_liquidator: sender_wallet {sender} is a placeholder or well-known Hardhat/Anvil dev address"
                );
            }
            for c in &cfg.chains {
                if is_placeholder_evm_address(c.executor_contract) {
                    bail!(
                        "REFUSING live isolated_liquidator on {}: executor_contract {} is a placeholder or well-known Hardhat/Anvil dev address",
                        c.chain,
                        c.executor_contract
                    );
                }
                if let Some(sender) = c.sender_wallet
                    && is_placeholder_evm_address(sender)
                {
                    bail!(
                        "REFUSING live isolated_liquidator on {}: sender_wallet {sender} is a placeholder or well-known Hardhat/Anvil dev address",
                        c.chain
                    );
                }
            }
            // M6 / M16 safety gate: never run live watching zero borrowers. With discovery off
            // that is known now; with it on, it is re-checked after discovery below.
            let discover = wants_borrower_discovery(args.discover_borrowers, &cfg);
            if !discover && cfg.watched_borrowers.is_empty() {
                bail!(
                    "REFUSING live isolated_liquidator: watched_borrowers is empty and --discover-borrowers=false (zero positions would be monitored)"
                );
            }

            let signer = Arc::new(
                LocalEvmSigner::from_env(&args.signer_key_env, expected_addr).with_context(|| {
                    format!(
                        "failed to initialize live EVM signer from env var '{}'",
                        args.signer_key_env
                    )
                })?,
            );
            let wallet = signer.address();
            if is_placeholder_evm_address(wallet) {
                bail!(
                    "REFUSING live isolated_liquidator: signer wallet {wallet} from env '{}' is a placeholder or well-known Hardhat/Anvil dev address",
                    args.signer_key_env
                );
            }
            for c in &cfg.chains {
                let configured_sender = c.sender_wallet.or(cfg.sender_wallet);
                if let Some(expected_sender) = configured_sender
                    && expected_sender != wallet
                {
                    bail!(
                        "isolated_liquidator chain {} configured sender_wallet {} does not match signer {} loaded from env '{}'",
                        c.chain,
                        expected_sender,
                        wallet,
                        args.signer_key_env
                    );
                }
            }

            let mut signers = HashMap::new();
            signers.insert(wallet, signer);

            let mut chains = HashMap::new();
            let mut default_ws = Vec::new();
            for c in &cfg.chains {
                if default_ws.is_empty() && !c.ws_urls.is_empty() {
                    default_ws = c.ws_urls.clone();
                }
                let http_urls = if !args.http.is_empty() && cfg.chains.len() == 1 {
                    args.http.clone()
                } else if !c.http_urls.is_empty() {
                    c.http_urls.clone()
                } else {
                    default_public_http_rpcs(c.chain)
                };
                let mev_urls = env_chain_mev_protect_urls(c.chain).unwrap_or_default();
                let endpoints = build_chain_endpoints(
                    c.chain,
                    &http_urls,
                    &mev_urls,
                    Some(c.native_token_price_usd_e8),
                    clock,
                )?;
                // M6 safety gate: verify deployed bytecode exists on-chain at `executor_contract`
                // so an EOA or undeployed address can NEVER silently accept simulation & book fake profit!
                let code = endpoints
                    .rpc_client
                    .get_code(c.executor_contract, BlockTag::Latest)
                    .await
                    .map_err(|e| {
                        anyhow::anyhow!(
                            "REFUSING live isolated_liquidator on {}: eth_getCode({}) failed: {}",
                            c.chain,
                            c.executor_contract,
                            scrub_url_secrets(&e.to_string(), "")
                        )
                    })?;
                if code.is_empty() {
                    bail!(
                        "REFUSING live isolated_liquidator on {}: executor_contract {} has empty on-chain bytecode (EOA or undeployed contract — deploy FlashLiquidator.sol first!)",
                        c.chain,
                        c.executor_contract
                    );
                }
                chains.insert(c.chain, endpoints);
            }

            // Discovery is slow (tens of seconds of reads), so it runs after every cheap refusal.
            if discover {
                let hyperevm = chains
                    .get(&ChainId::HyperEvm)
                    .map(|e| e.rpc_client.as_ref());
                merge_discovered_borrowers(&mut cfg, hyperevm).await?;
                if cfg.watched_borrowers.is_empty() {
                    bail!(
                        "REFUSING live isolated_liquidator: watched_borrowers is still empty after HyperEVM borrower discovery (no hot/warm borrower above min_debt_usd_e8 in the allowlisted markets; zero positions would be monitored)"
                    );
                }
            }

            let nonce_mgr = Arc::new(NonceManager::new(risk_limits.max_pending_nonces.max(1)));
            let evm_exec = Arc::new(
                LiveEvmExecutor::new(signers, Some(wallet), chains, nonce_mgr, clock)
                    .map_err(|e| anyhow::anyhow!("LiveEvmExecutor init failed: {e}"))?,
            );
            Ok(LiveWiring {
                evm_executor: Some(evm_exec),
                hl_executor: None,
                loaded_wallets: vec![wallet],
                default_ws_urls: default_ws,
                hip3: None,
                liquidator_cfg: Some(cfg),
            })
        }
        StrategyId::Erc4626YieldArb => {
            let cfg = load_erc4626_config(Some(&args.config))?;
            cfg.validate()
                .map_err(|e| anyhow::anyhow!("erc4626_yield_arb config validation failed: {e}"))?;

            // Strictly reject placeholder main_wallet and slot_wallets BEFORE touching env/RPC!
            if is_placeholder_evm_address(cfg.main_wallet) {
                bail!(
                    "REFUSING live erc4626_yield_arb: main_wallet {} is a placeholder address; configure your real Ethereum EOA address",
                    cfg.main_wallet
                );
            }
            for (idx, &slot_addr) in cfg.slot_wallets.iter().enumerate() {
                if is_placeholder_evm_address(slot_addr) {
                    bail!(
                        "REFUSING live erc4626_yield_arb: slot_wallets[{idx}] ({slot_addr}) is a placeholder address; configure 7 real distinct weekday EOA addresses"
                    );
                }
            }
            if let Some(exp) = expected_addr
                && exp != cfg.main_wallet
            {
                bail!(
                    "--expected-wallet ({exp}) does not match configured main_wallet ({})",
                    cfg.main_wallet
                );
            }

            // Load ALL 8 required wallet keys (main wallet + 7 weekday slot wallets) and verify
            // every derived address matches its configured address (Fixes C5!).
            let mut signers = HashMap::with_capacity(8);
            let mut loaded_wallets = Vec::with_capacity(8);

            let main_signer = Arc::new(
                LocalEvmSigner::from_env(&cfg.main_wallet_key_env, Some(cfg.main_wallet))
                    .with_context(|| {
                        format!(
                            "failed to load erc4626_yield_arb main_wallet signer from env '{}' (expected {})",
                            cfg.main_wallet_key_env, cfg.main_wallet
                        )
                    })?,
            );
            loaded_wallets.push(main_signer.address());
            signers.insert(main_signer.address(), main_signer);

            for idx in 0..7 {
                let env_name = &cfg.slot_wallet_key_envs[idx];
                let slot_addr = cfg.slot_wallets[idx];
                let slot_signer = Arc::new(
                    LocalEvmSigner::from_env(env_name, Some(slot_addr)).with_context(|| {
                        format!(
                            "failed to load erc4626_yield_arb slot[{idx}] signer from env '{env_name}' (expected {slot_addr})"
                        )
                    })?,
                );
                loaded_wallets.push(slot_signer.address());
                signers.insert(slot_signer.address(), slot_signer);
            }

            let http_urls = if !args.http.is_empty() {
                args.http.clone()
            } else {
                env_csv_urls("DEFI_ETH_HTTP_URLS")
                    .unwrap_or_else(|| default_public_http_rpcs(ChainId::Ethereum))
            };
            let mev_urls = vec![cfg.mev_protect_rpc_url.clone()];
            let mut chains = HashMap::new();
            chains.insert(
                ChainId::Ethereum,
                build_chain_endpoints(ChainId::Ethereum, &http_urls, &mev_urls, None, clock)?,
            );

            let nonce_mgr = Arc::new(NonceManager::new(risk_limits.max_pending_nonces.max(1)));
            let evm_exec = Arc::new(
                LiveEvmExecutor::new(signers, Some(cfg.main_wallet), chains, nonce_mgr, clock)
                    .map_err(|e| anyhow::anyhow!("LiveEvmExecutor init failed: {e}"))?,
            );
            Ok(LiveWiring {
                evm_executor: Some(evm_exec),
                hl_executor: None,
                loaded_wallets,
                default_ws_urls: env_csv_urls("DEFI_ETH_WS_URLS").unwrap_or_default(),
                hip3: None,
                liquidator_cfg: None,
            })
        }
        StrategyId::DlnEvmFiller => {
            // C-B hard safety gate: live DLN currently relies on the stats-API poller which
            // fabricates block numbers, hashes, and static base fees. Refuse live execution
            // unconditionally until real per-chain finalized/safe WS+HTTP block head &
            // `CreatedOrder` log feeds replace the stats-API poller. Offline `mm defi replay`
            // and read-only `mm defi shadow` remain available.
            bail!(
                "REFUSING live execution for strategy 'dln_evm_filler' (C-B safety gate): live DLN execution is gated until real per-chain finalized/safe WS+HTTP block head and on-chain `CreatedOrder` log feeds replace the stats-API poller (use `mm defi replay` or `mm defi shadow` for read-only evaluation)."
            );
        }
        StrategyId::Hip3CrossDex => {
            let cfg = load_hip3_config(Some(&args.config))?;
            cfg.validate()
                .map_err(|e| anyhow::anyhow!("hip3_cross_dex config validation failed: {e}"))?;

            // The trading account (not the API agent signer) is what `/info openOrders` reports
            // on; without it the kill-switch could not see, and so could not cancel, venue orders.
            let account = hl_account_address_from_env(&cfg.main_address_env)?;
            if is_placeholder_evm_address(account) {
                bail!(
                    "REFUSING live hip3_cross_dex: trading account {account} from env '{}' is a placeholder or well-known Hardhat/Anvil dev address",
                    cfg.main_address_env
                );
            }
            let hl_key_env = args
                .hl_agent_key_env
                .as_deref()
                .unwrap_or(cfg.agent_key_env.as_str());
            let hl_signer = Arc::new(
                LocalEvmSigner::from_env(hl_key_env, expected_addr).with_context(|| {
                    format!(
                        "failed to load Hyperliquid API Agent signer from env '{hl_key_env}'"
                    )
                })?,
            );
            let wallet = hl_signer.address();
            // Hardhat/Anvil keys are public: an agent signing with one can be used by anyone.
            if is_placeholder_evm_address(wallet) {
                bail!(
                    "REFUSING live hip3_cross_dex: API agent signer {wallet} from env '{hl_key_env}' is a placeholder or well-known Hardhat/Anvil dev address"
                );
            }

            let network_cfg = LiveHyperliquidConfig::for_network(args.testnet);
            let info_url = args
                .http
                .first()
                .cloned()
                .unwrap_or_else(|| network_cfg.info_url.clone());
            let hl_exec =
                build_hip3_live_executor(&cfg, hl_signer, account, &info_url, args.testnet, clock)
                    .await?;
            Ok(LiveWiring {
                evm_executor: None,
                hl_executor: Some(Arc::clone(&hl_exec)),
                loaded_wallets: vec![wallet],
                default_ws_urls: Vec::new(),
                hip3: Some(Hip3Live::new(hl_exec, account, cfg, clock)),
                liquidator_cfg: None,
            })
        }
        StrategyId::NoopSmoke => {
            let signer = Arc::new(
                LocalEvmSigner::from_env(&args.signer_key_env, expected_addr).with_context(|| {
                    format!(
                        "failed to initialize live EVM signer from env var '{}'",
                        args.signer_key_env
                    )
                })?,
            );
            let wallet = signer.address();
            let mut signers = HashMap::new();
            signers.insert(wallet, signer);
            let http_urls = if !args.http.is_empty() {
                args.http.clone()
            } else {
                default_public_http_rpcs(ChainId::HyperEvm)
            };
            let mut chains = HashMap::new();
            chains.insert(
                ChainId::HyperEvm,
                build_chain_endpoints(ChainId::HyperEvm, &http_urls, &[], None, clock)?,
            );
            let nonce_mgr = Arc::new(NonceManager::new(risk_limits.max_pending_nonces.max(1)));
            let evm_exec = Arc::new(
                LiveEvmExecutor::new(signers, Some(wallet), chains, nonce_mgr, clock)
                    .map_err(|e| anyhow::anyhow!("LiveEvmExecutor init failed: {e}"))?,
            );
            Ok(LiveWiring {
                evm_executor: Some(evm_exec),
                hl_executor: None,
                loaded_wallets: vec![wallet],
                default_ws_urls: Vec::new(),
                hip3: None,
                liquidator_cfg: None,
            })
        }
    }
}

/// Reads the Hyperliquid trading account address from `env_var` (the strategy config's
/// `main_address_env`), failing loudly when it is unset, blank, or not an address.
fn hl_account_address_from_env(env_var: &str) -> Result<Address> {
    let raw = std::env::var(env_var).map_err(|_| {
        anyhow::anyhow!(
            "REFUSING live hip3_cross_dex: env '{env_var}' (strategy config `main_address_env`) must hold the Hyperliquid trading account address (HL_ACCOUNT_ADDRESS, not the API agent signer) so emergency cancels can query /info openOrders"
        )
    })?;
    let raw = raw.trim();
    if raw.is_empty() {
        bail!(
            "REFUSING live hip3_cross_dex: env '{env_var}' (Hyperliquid trading account address) is empty"
        );
    }
    raw.parse::<Address>().with_context(|| {
        format!("REFUSING live hip3_cross_dex: env '{env_var}' is not a valid 0x account address")
    })
}

/// Discovers asset ids / `szDecimals` from `info_url` and builds the live Hyperliquid executor
/// for `account` on mainnet or testnet (exchange host and phantom-agent source follow the
/// network), querying the same `info_url` for open orders, positions and order statuses.
async fn build_hip3_live_executor(
    cfg: &Hip3CrossDexConfig,
    signer: Arc<LocalEvmSigner>,
    account: Address,
    info_url: &str,
    testnet: bool,
    clock: MonotonicClock,
) -> Result<Arc<LiveHyperliquidExecutor>> {
    let HlAssetMeta {
        asset_ids,
        sz_decimals,
    } = discover_hyperliquid_assets(info_url, &cfg.dexes, false).await?;
    let hl_cfg = LiveHyperliquidConfig {
        info_url: info_url.to_string(),
        account_address: Some(account),
        asset_ids,
        sz_decimals,
        ..LiveHyperliquidConfig::for_network(testnet)
    };
    Ok(Arc::new(
        LiveHyperliquidExecutor::new(hl_cfg, signer, clock)
            .map_err(|e| anyhow::anyhow!("LiveHyperliquidExecutor init failed: {e}"))?,
    ))
}

/// Account mark-to-market cadence for live `hip3_cross_dex` (H-B).
const HL_MTM_REFRESH_INTERVAL: Duration = Duration::from_secs(2);

/// Limit-price distance from mark for each venue-flatten round: bounded attempts with widening
/// slippage, then the run reports the positions it could not close (H-A, M11).
const VENUE_FLATTEN_SLIPPAGE_BPS: [i128; 3] = [20, 50, 100];

/// Pause between venue-flatten rounds so the book and `clearinghouseState` catch up.
const VENUE_FLATTEN_ROUND_PAUSE: Duration = Duration::from_millis(500);

/// Pause between outcome polls while orders with an unknown outcome are reconciled.
const UNRESOLVED_SETTLE_POLL: Duration = Duration::from_millis(250);

/// Strategy id on venue-flatten orders, so no strategy mistakes their outcomes for its own.
const VENUE_FLATTEN_STRATEGY_ID: &str = "hip3_venue_flatten";

/// Risk-guard key under which the account's live unrealized PnL is recorded.
const HIP3_STRATEGY_ID: &str = "hip3_cross_dex";

/// Venue-authoritative safety around the in-memory `hip3_cross_dex` strategy: it reads the
/// trading account's `clearinghouseState` to mark positions to market, reconcile at startup,
/// and flatten on exit, independent of what the strategy believes it holds.
struct Hip3Live {
    hl: Arc<LiveHyperliquidExecutor>,
    account: Address,
    cfg: Hip3CrossDexConfig,
    clock: MonotonicClock,
    /// `(dex, coin)` whose isolated leverage this process has set.
    leveraged: BTreeSet<(String, String)>,
    last_mtm_ok_mono_ns: u64,
    next_flatten_intent_id: AtomicU64,
}

impl Hip3Live {
    fn new(
        hl: Arc<LiveHyperliquidExecutor>,
        account: Address,
        cfg: Hip3CrossDexConfig,
        clock: MonotonicClock,
    ) -> Self {
        Self {
            hl,
            account,
            cfg,
            last_mtm_ok_mono_ns: clock.now_mono_ns(),
            clock,
            leveraged: BTreeSet::new(),
            next_flatten_intent_id: AtomicU64::new(1 << 62),
        }
    }

    /// `clearinghouseState` of the trading account on every configured dex.
    async fn fetch_states(&self) -> Result<Vec<HlClearinghouseState>> {
        let replies = join_all(
            self.cfg
                .dexes
                .iter()
                .map(|dex| self.hl.fetch_clearinghouse_state(self.account, dex)),
        )
        .await;
        replies
            .into_iter()
            .zip(&self.cfg.dexes)
            .map(|(reply, dex)| {
                reply.map_err(|e| anyhow::anyhow!("clearinghouseState for dex '{dex}' failed: {e}"))
            })
            .collect()
    }

    /// Records the account's total unrealized PnL and its live equity (summed over the traded
    /// dexes) in the guard, which re-checks the daily and experiment loss caps immediately. The
    /// equity check catches losses no fill reports: liquidation, ADL, funding, fees above their
    /// estimate (C2). A transfer into the traded dexes during an experiment raises equity and can
    /// mask an equity drawdown (the ledger loss still counts); a transfer out reads as a loss.
    fn record_mtm<E: DefiExecutor>(
        &self,
        guarded: &GuardedDefiExecutor<E>,
        states: &[HlClearinghouseState],
    ) {
        let total: i128 = states
            .iter()
            .map(HlClearinghouseState::total_unrealized_pnl_usd_e8)
            .sum();
        guarded.record_unrealized_pnl_e8(HIP3_STRATEGY_ID, UsdE8(total));
        guarded.record_live_equity_usd_e8(total_account_value(states));
    }

    /// Live mark-to-market (H-B). If the account cannot be read for longer than the guard's
    /// heartbeat timeout the loss is invisible, so the guard HALTs.
    async fn refresh_mtm_or_halt<E: DefiExecutor>(
        &mut self,
        guarded: &GuardedDefiExecutor<E>,
        guard: &Mutex<DefiRiskGuard>,
    ) {
        match self.fetch_states().await {
            Ok(states) => {
                self.record_mtm(guarded, &states);
                self.last_mtm_ok_mono_ns = self.clock.now_mono_ns();
            }
            Err(err) => {
                let silent_ns = self
                    .clock
                    .now_mono_ns()
                    .saturating_sub(self.last_mtm_ok_mono_ns);
                let limit_ns = guard.lock().limits().heartbeat_timeout_ns;
                warn!(
                    strategy = HIP3_STRATEGY_ID,
                    silent_ns,
                    limit_ns,
                    error = %format!("{err:#}"),
                    "live mark-to-market refresh failed"
                );
                if silent_ns > limit_ns {
                    guard.lock().halt(format!(
                        "live mark-to-market (clearinghouseState) unavailable for {silent_ns}ns > {limit_ns}ns: {err:#}"
                    ));
                }
            }
        }
    }

    /// Startup reconcile before the strategy can trade: mark the account to market, cancel
    /// every resting order, flatten positions no strategy state owns (the strategy starts flat),
    /// and set isolated leverage on every coin the feed offers (H-A, H-B, H-K).
    async fn startup<E: DefiExecutor>(
        &mut self,
        guarded: &GuardedDefiExecutor<E>,
        guard: &Mutex<DefiRiskGuard>,
        poller: &StrategyPoller,
    ) -> Result<()> {
        let states = self
            .fetch_states()
            .await
            .context("cannot read the trading account at startup")?;
        self.record_mtm(guarded, &states);
        self.last_mtm_ok_mono_ns = self.clock.now_mono_ns();

        guarded
            .emergency_cancel_pending(ChainId::HyperEvm)
            .await
            .map_err(|e| anyhow::anyhow!("startup cancel of resting orders failed: {e}"))?;

        let open: Vec<&HlVenuePosition> = states.iter().flat_map(|s| &s.positions).collect();
        let flat_states = if open.is_empty() {
            states
        } else {
            for p in &open {
                error!(
                    dex = %p.dex,
                    coin = %p.coin,
                    szi = %UsdE8(p.szi_e8 as i128),
                    entry_px = %UsdE8(p.entry_px_e8 as i128),
                    unrealized_pnl = %UsdE8(p.unrealized_pnl_usd_e8 as i128),
                    "open Hyperliquid position at startup that no strategy state owns; flattening it"
                );
            }
            self.flatten_venue_positions(guarded)
                .await
                .context("startup flatten of positions left by an earlier run failed")?
        };
        // The experiment's equity baseline is the account when first seen flat; a restart of the
        // same experiment keeps the persisted one (C2).
        let equity = total_account_value(&flat_states);
        let start = guard.lock().record_start_equity_if_unset(equity);
        info!(
            strategy = HIP3_STRATEGY_ID,
            start_equity = %start,
            live_equity = %equity,
            "experiment equity baseline"
        );
        if guard.lock().is_halted() {
            return Ok(());
        }

        let events = poller.poll().await;
        let coins = snapshot_coins(&events);
        for (key, action) in coins.iter().zip(self.cfg.startup_leverage_actions(&coins)) {
            self.hl.apply_leverage(&action).await.map_err(|e| {
                anyhow::anyhow!("startup updateLeverage for {}:{} failed: {e}", key.0, key.1)
            })?;
            self.leveraged.insert(key.clone());
        }
        info!(
            strategy = HIP3_STRATEGY_ID,
            leverage = self.cfg.startup_isolated_leverage_u32(),
            coins = self.leveraged.len(),
            "Hyperliquid startup reconcile complete (orders cancelled, account flat, isolated leverage set)"
        );
        Ok(())
    }

    /// Sets isolated leverage on coins the feed shows for the first time, before the strategy
    /// sees them; a coin whose leverage cannot be set is withheld (retried next poll), so no
    /// position ever opens at the account's default leverage (H-K).
    async fn withhold_coins_without_leverage(&mut self, events: &mut Vec<DefiEvent>) {
        let new: Vec<(String, String)> = snapshot_coins(events)
            .into_iter()
            .filter(|k| !self.leveraged.contains(k))
            .collect();
        if new.is_empty() {
            return;
        }
        let mut failed = BTreeSet::new();
        for (key, action) in new.iter().zip(self.cfg.startup_leverage_actions(&new)) {
            match self.hl.apply_leverage(&action).await {
                Ok(()) => {
                    self.leveraged.insert(key.clone());
                }
                Err(err) => {
                    warn!(
                        dex = %key.0,
                        coin = %key.1,
                        error = %err,
                        "updateLeverage failed; withholding this coin from the strategy until it succeeds"
                    );
                    failed.insert(key.clone());
                }
            }
        }
        if !failed.is_empty() {
            events.retain(|ev| match &ev.payload {
                DefiPayload::HyperliquidDexSnapshot { dex, coin, .. } => {
                    !failed.contains(&(dex.clone(), coin.clone()))
                }
                _ => true,
            });
        }
    }

    /// Closes every position the account holds on the configured dexes with reduce-only IOC
    /// orders, re-reading the venue each round and widening the limit from mark per
    /// [`VENUE_FLATTEN_SLIPPAGE_BPS`]. The orders are risk-reducing, so a HALT does not block
    /// them, and they bypass the rate window (H1): the bounded rounds are their limit.
    ///
    /// Once the venue shows the account flat it waits for every order whose outcome is still
    /// unknown to be reconciled, so a flatten fill behind a lost reply is booked (and its loss
    /// persisted) before the account is reported flat (C1). Returns the flat account; fails with
    /// the positions still open after the last round or the orders still unresolved.
    async fn flatten_venue_positions<E: DefiExecutor>(
        &self,
        guarded: &GuardedDefiExecutor<E>,
    ) -> Result<Vec<HlClearinghouseState>> {
        for (round, &slip_bps) in VENUE_FLATTEN_SLIPPAGE_BPS.iter().enumerate() {
            let states = self.fetch_states().await?;
            self.record_mtm(guarded, &states);
            let open: Vec<&HlVenuePosition> = states.iter().flat_map(|s| &s.positions).collect();
            if open.is_empty() {
                self.settle_unresolved_orders(guarded).await?;
                return Ok(states);
            }
            warn!(round, positions = open.len(), slip_bps, "flattening Hyperliquid positions at the venue");
            for p in open {
                let intent = match self.flatten_intent(p, slip_bps) {
                    Ok(intent) => intent,
                    Err(err) => {
                        error!(dex = %p.dex, coin = %p.coin, error = %format!("{err:#}"), "cannot build a flatten order");
                        continue;
                    }
                };
                if let Err(err) = guarded.submit_emergency_flatten(&intent).await {
                    error!(
                        dex = %p.dex,
                        coin = %p.coin,
                        intent_id = intent.intent_id(),
                        error = %err,
                        "venue flatten order refused"
                    );
                }
            }
            self.poll_and_log_outcomes(guarded).await;
            tokio::time::sleep(VENUE_FLATTEN_ROUND_PAUSE).await;
        }
        let states = self.fetch_states().await?;
        self.record_mtm(guarded, &states);
        let left: Vec<String> = states
            .iter()
            .flat_map(|s| &s.positions)
            .map(|p| format!("{} szi={}", p.coin, UsdE8(p.szi_e8 as i128)))
            .collect();
        if left.is_empty() {
            self.settle_unresolved_orders(guarded).await?;
            return Ok(states);
        }
        bail!(
            "{} Hyperliquid position(s) still open after {} flatten rounds: {}",
            left.len(),
            VENUE_FLATTEN_SLIPPAGE_BPS.len(),
            left.join(", ")
        )
    }

    /// Books every outcome the executor has (reconciling unknown ones) in the guard.
    async fn poll_and_log_outcomes<E: DefiExecutor>(&self, guarded: &GuardedDefiExecutor<E>) {
        match guarded.poll_outcomes().await {
            Ok(outcomes) => {
                for o in outcomes {
                    info!(
                        intent_id = o.intent_id,
                        strategy = %o.strategy_id,
                        status = ?o.status,
                        realized_pnl = %o.realized_pnl_usd_e8,
                        "venue flatten outcome"
                    );
                }
            }
            Err(err) => error!(error = %err, "polling venue flatten outcomes failed"),
        }
    }

    /// Polls outcomes until no order has an unknown outcome, so every fill is booked in the
    /// guard. Bounded by the executor's [`LiveHyperliquidExecutor::max_unresolved_lifetime`]:
    /// past it an order still unresolved means `/info orderStatus` is unreachable.
    async fn settle_unresolved_orders<E: DefiExecutor>(
        &self,
        guarded: &GuardedDefiExecutor<E>,
    ) -> Result<()> {
        let deadline = Instant::now() + self.hl.max_unresolved_lifetime();
        loop {
            if self.hl.unresolved_order_count() == 0 {
                return Ok(());
            }
            self.poll_and_log_outcomes(guarded).await;
            let left = self.hl.unresolved_order_count();
            if left == 0 {
                return Ok(());
            }
            if Instant::now() >= deadline {
                bail!(
                    "{left} Hyperliquid order(s) still have an unknown outcome after {:?}; their fills may not be booked",
                    self.hl.max_unresolved_lifetime()
                );
            }
            tokio::time::sleep(UNRESOLVED_SETTLE_POLL).await;
        }
    }

    /// Reduce-only IOC closing `p` with its limit `slip_bps` beyond the venue mark.
    fn flatten_intent(&self, p: &HlVenuePosition, slip_bps: i128) -> Result<DefiIntent> {
        if p.asset_id.is_none() {
            bail!(
                "{} on dex {} is not a configured asset; flatten it by hand",
                p.coin,
                p.dex
            );
        }
        let mark = p.mark_px_e8().ok_or_else(|| {
            anyhow::anyhow!("{}: no mark price (positionValue={})", p.coin, p.position_value_usd_e8)
        })? as i128;
        let is_buy = p.szi_e8 < 0;
        let px = if is_buy {
            (mark * (10_000 + slip_bps) + 9_999) / 10_000
        } else {
            mark * (10_000 - slip_bps) / 10_000
        };
        let notional = (p.position_value_usd_e8 as i128).abs();
        let fee = (notional * self.cfg.growth_taker_fee_ppm as i128 + 999_999) / 1_000_000;
        Ok(DefiIntent::HyperliquidAction(HyperliquidOrderAction {
            intent_id: self.next_flatten_intent_id.fetch_add(1, AtomicOrdering::Relaxed),
            strategy_id: VENUE_FLATTEN_STRATEGY_ID.to_string(),
            action: HyperliquidActionKind::PlaceOrder {
                dex: p.dex.clone(),
                coin: p.coin.clone(),
                is_buy,
                price_e8: i64::try_from(px).context("flatten price overflows i64")?,
                size_e8: p.szi_e8.checked_abs().context("flatten size overflows i64")?,
                post_only: false,
                reduce_only: true,
            },
            expected_gross_profit_usd_e8: UsdE8::ZERO,
            estimated_fee_usd_e8: UsdE8(fee),
            notional_usd_e8: UsdE8(notional),
            slippage_bps: None,
            max_valid_mono_ns: 0,
            is_inventory_expanding: false,
            is_risk_reducing: true,
        }))
    }
}

/// Account equity summed over the traded dexes' `marginSummary.accountValue`.
fn total_account_value(states: &[HlClearinghouseState]) -> UsdE8 {
    UsdE8(states.iter().map(|s| s.account_value_usd_e8 as i128).sum())
}

/// Distinct `(dex, coin)` of the Hyperliquid book snapshots in `events`.
fn snapshot_coins(events: &[DefiEvent]) -> Vec<(String, String)> {
    events
        .iter()
        .filter_map(|ev| match &ev.payload {
            DefiPayload::HyperliquidDexSnapshot { dex, coin, .. } => {
                Some((dex.clone(), coin.clone()))
            }
            _ => None,
        })
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

async fn process_event_step<E: DefiExecutor>(
    ev: &DefiEvent,
    strategy: &mut dyn DefiStrategy,
    guarded: &GuardedDefiExecutor<E>,
    paper: Option<&PaperShadowExecutor>,
    price_map: &mut HashMap<String, i64>,
    out_buf: &mut Vec<DefiIntent>,
    metrics: &mut LoopMetrics,
) -> Result<()> {
    metrics.events_seen += 1;
    update_guard_and_prices(ev, guarded, price_map);

    out_buf.clear();
    strategy.on_event(ev, out_buf);
    // Hyperliquid entry orders emitted by one event (e.g. both legs of a cross-dex pair) are
    // risk-checked all-or-nothing, so the guard can never accept leg 1 and reject leg 2 (M11).
    // Everything else, exits first, goes out one by one.
    let (entries, others): (Vec<DefiIntent>, Vec<DefiIntent>) =
        out_buf.drain(..).partition(is_paired_hl_entry);
    let mut results = Vec::with_capacity(entries.len() + others.len());
    for intent in others {
        let res = guarded.submit(&intent).await;
        results.push((intent, res));
    }
    if !entries.is_empty() {
        let group = guarded.submit_group(&entries).await;
        results.extend(entries.into_iter().zip(group));
    }
    for (intent, res) in results {
        metrics.intents_emitted += 1;
        match res {
            Ok(_ack) => {
                metrics.accepted += 1;
            }
            Err(err) => {
                metrics.rejected += 1;
                let bucket = classify_exec_error(&err);
                *metrics.reject_breakdown.entry(bucket).or_insert(0) += 1;
                warn!(
                    strategy = strategy.id(),
                    intent_id = intent.intent_id(),
                    error = %scrub_url_secrets(&err.to_string(), ""),
                    "intent rejected or failed"
                );
                strategy.on_tx_outcome(&TxOutcome::rejected(&intent, err.to_string()));
            }
        }
    }

    for outcome in guarded.poll_outcomes().await? {
        strategy.on_tx_outcome(&outcome);
    }

    if let Some(paper_exec) = paper {
        let by_strat = paper_exec.mark_to_market_by_strategy(price_map);
        for (strat_id, mtm) in by_strat {
            guarded.record_unrealized_pnl_e8(strat_id, mtm);
        }
    }
    Ok(())
}

/// A Hyperliquid order that opens exposure (not risk-reducing).
fn is_paired_hl_entry(intent: &DefiIntent) -> bool {
    matches!(
        intent,
        DefiIntent::HyperliquidAction(act)
            if matches!(act.action, HyperliquidActionKind::PlaceOrder { .. }) && !act.is_risk_reducing()
    )
}

fn update_guard_and_prices<E: DefiExecutor>(
    ev: &DefiEvent,
    guarded: &GuardedDefiExecutor<E>,
    price_map: &mut HashMap<String, i64>,
) {
    match &ev.payload {
        DefiPayload::RpcHealth {
            provider_id,
            status,
        } => {
            let healthy = matches!(status, RpcStatusKind::Connected | RpcStatusKind::Recovered);
            guarded.record_provider_health(ev.chain, *provider_id, healthy);
        }
        DefiPayload::HyperliquidDexSnapshot {
            dex,
            coin,
            bid_e8,
            ask_e8,
            oracle_e8,
            ..
        } => {
            guarded.record_venue_heartbeat(
                ExecutionVenue::HyperliquidL1,
                ev.timings.wire_recv_mono_ns,
            );
            let key = format!("{dex}:{coin}");
            if *bid_e8 > 0 && *ask_e8 > 0 {
                if let Ok(mid) = i64::try_from((*bid_e8 as i128 + *ask_e8 as i128) / 2)
                    && mid > 0
                {
                    price_map.insert(key, mid);
                }
            } else if *oracle_e8 > 0 {
                price_map.insert(key, *oracle_e8);
            }
        }
        DefiPayload::CexRef(norm) => {
            guarded.record_venue_heartbeat(ExecutionVenue::Cex, ev.timings.wire_recv_mono_ns);
            let px_opt = match &norm.payload {
                MarketEvent::Bbo { bid_px, ask_px, .. } if *bid_px > 0 && *ask_px > 0 => {
                    i64::try_from((*bid_px as i128 + *ask_px as i128) / 2).ok()
                }
                MarketEvent::Trade { price, .. } if *price > 0 => Some(*price),
                MarketEvent::MarkFunding { mark_px, .. } if *mark_px > 0 => Some(*mark_px),
                _ => None,
            };
            if let Some(px) = px_opt
                && px > 0
            {
                let key = format!("cex:{:?}:{}", norm.venue, norm.symbol.0);
                price_map.insert(key, px);
            }
        }
        _ => {}
    }

    if ev.block_number > 0 {
        guarded.record_provider_head_observation(
            ev.chain,
            ev.timings.winner_conn_id,
            ev.block_number,
            ev.timings.wire_recv_mono_ns,
        );
    }
}

fn classify_exec_error(err: &DefiExecError) -> String {
    match err {
        DefiExecError::RiskRejected(v) => v.category().to_string(),
        DefiExecError::SimulationReverted(_) => "sim_reverted".to_string(),
        DefiExecError::MevProtectUnavailable(_) => "mev_protect_unavailable".to_string(),
        DefiExecError::NonceExhausted { .. } => "nonce_exhausted".to_string(),
        DefiExecError::InvalidIntent(_) => "invalid_intent".to_string(),
        DefiExecError::Signer(_) => "signer_error".to_string(),
        DefiExecError::Rpc(_) => "rpc_error".to_string(),
        DefiExecError::Other(_) => "other_exec_error".to_string(),
    }
}

fn spawn_optional_ws_racer(
    chain: ChainId,
    ws_urls: &[String],
    guard: Arc<Mutex<DefiRiskGuard>>,
    clock: MonotonicClock,
) -> Result<Option<WsRacerHandle>> {
    if ws_urls.is_empty() {
        return Ok(None);
    }
    let providers: Vec<WsProviderConfig> = ws_urls
        .iter()
        .enumerate()
        .map(|(i, url)| WsProviderConfig {
            id: i as u8,
            name: format!("ws-{i}"),
            url: url.clone(),
        })
        .collect();
    let racer = DefiWsRacer::spawn(
        WsRacerConfig::evm_new_heads(chain, providers).with_head_observer(Arc::new(
            move |obs_chain, pid, block, mono_ns| {
                guard
                    .lock()
                    .record_provider_head_observation(obs_chain, pid, block, mono_ns);
            },
        )),
        clock,
    )
    .map_err(|e| anyhow::anyhow!("failed to spawn WS racer: {}", scrub_url_secrets(&e.to_string(), "")))?;
    Ok(Some(racer))
}

async fn recv_ws_event(racer: &mut Option<WsRacerHandle>) -> Option<DefiEvent> {
    match racer {
        Some(r) => r.events.recv().await,
        None => std::future::pending().await,
    }
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm = signal(SignalKind::terminate()).ok();
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = async {
                if let Some(ref mut s) = sigterm {
                    s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

/// Detects zero, repeated-byte (`0x1111...`), low-numeric/precompile (`0x0000...XXXX`),
/// sequential example placeholder addresses (`0x1000...0001`, `0x1000...0010..0016`), and all
/// 10 well-known public-key Hardhat/Anvil dev-chain addresses (C-C).
fn is_placeholder_evm_address(addr: Address) -> bool {
    if addr == Address::ZERO || is_known_dev_chain_address(addr) {
        return true;
    }
    let bytes = addr.as_slice();
    if bytes.iter().all(|&b| b == bytes[0]) {
        return true;
    }
    if bytes[..18].iter().all(|&b| b == 0) {
        return true;
    }
    if bytes[1..18].iter().all(|&b| b == 0) {
        return true;
    }
    false
}

fn build_hedged_rpc_client(
    chain: ChainId,
    urls: &[String],
    clock: MonotonicClock,
) -> Result<HedgedRpcClient> {
    let providers: Vec<HttpProviderConfig> = urls
        .iter()
        .enumerate()
        .map(|(i, url)| HttpProviderConfig {
            id: i as u8,
            name: format!("{}-http-{i}", chain.slug()),
            url: url.clone(),
        })
        .collect();
    HedgedRpcClient::new(HedgedRpcConfig::new(chain, providers), clock).map_err(|e| {
        anyhow::anyhow!(
            "failed to build HedgedRpcClient for {chain}: {}",
            scrub_url_secrets(&e.to_string(), "")
        )
    })
}

fn build_chain_endpoints(
    chain: ChainId,
    http_urls: &[String],
    mev_protect_urls: &[String],
    native_price_usd_e8: Option<i64>,
    clock: MonotonicClock,
) -> Result<ChainExecutionEndpoints> {
    let rpc_client = Arc::new(build_hedged_rpc_client(chain, http_urls, clock)?);
    let public_rpcs: Vec<HttpProviderConfig> = http_urls
        .iter()
        .enumerate()
        .map(|(i, url)| HttpProviderConfig {
            id: i as u8,
            name: format!("{}-pub-{i}", chain.slug()),
            url: url.clone(),
        })
        .collect();
    let mev_protect_rpcs: Vec<HttpProviderConfig> = mev_protect_urls
        .iter()
        .enumerate()
        .map(|(i, url)| HttpProviderConfig {
            id: (100 + i) as u8,
            name: format!("{}-mev-{i}", chain.slug()),
            url: url.clone(),
        })
        .collect();
    let broadcaster = Arc::new(
        TxBroadcaster::new(
            BroadcastConfig {
                chain,
                public_rpcs,
                mev_protect_rpcs,
                request_timeout: Duration::from_secs(10),
            },
            clock,
        )
        .map_err(|e| {
            anyhow::anyhow!(
                "failed to build TxBroadcaster for {chain}: {}",
                scrub_url_secrets(&e.to_string(), "")
            )
        })?,
    );
    Ok(ChainExecutionEndpoints {
        rpc_client,
        broadcaster,
        native_price_usd_e8,
    })
}

fn load_liquidator_config(path: Option<&Path>) -> Result<IsolatedLiquidatorConfig> {
    match path {
        Some(p) => {
            let raw = std::fs::read_to_string(p)
                .with_context(|| format!("failed to read '{}'", p.display()))?;
            serde_yaml::from_str(&raw).with_context(|| format!("failed to parse '{}'", p.display()))
        }
        None => Ok(IsolatedLiquidatorConfig::default()),
    }
}

fn load_hip3_config(path: Option<&Path>) -> Result<Hip3CrossDexConfig> {
    match path {
        Some(p) => {
            let raw = std::fs::read_to_string(p)
                .with_context(|| format!("failed to read '{}'", p.display()))?;
            serde_yaml::from_str(&raw).with_context(|| format!("failed to parse '{}'", p.display()))
        }
        None => Ok(Hip3CrossDexConfig::default()),
    }
}

fn load_erc4626_config(path: Option<&Path>) -> Result<Erc4626YieldArbConfig> {
    match path {
        Some(p) => {
            let raw = std::fs::read_to_string(p)
                .with_context(|| format!("failed to read '{}'", p.display()))?;
            serde_yaml::from_str(&raw).with_context(|| format!("failed to parse '{}'", p.display()))
        }
        None => Ok(Erc4626YieldArbConfig::default()),
    }
}

fn env_csv_urls(var: &str) -> Option<Vec<String>> {
    let val = std::env::var(var).ok()?;
    let urls: Vec<String> = val
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .collect();
    if urls.is_empty() { None } else { Some(urls) }
}

fn env_chain_http_urls(chain: ChainId) -> Option<Vec<String>> {
    let key = match chain {
        ChainId::Ethereum => "DEFI_ETH_HTTP_URLS",
        ChainId::Arbitrum => "DEFI_ARB_HTTP_URLS",
        ChainId::Base => "DEFI_BASE_HTTP_URLS",
        ChainId::Bsc => "DEFI_BSC_HTTP_URLS",
        ChainId::Polygon => "DEFI_POLY_HTTP_URLS",
        ChainId::Avalanche => "DEFI_AVAX_HTTP_URLS",
        ChainId::HyperEvm => "DEFI_HYPEREVM_HTTP_URLS",
        ChainId::Monad => "DEFI_MONAD_HTTP_URLS",
        ChainId::Unichain => "DEFI_UNICHAIN_HTTP_URLS",
        ChainId::Sonic => "DEFI_SONIC_HTTP_URLS",
    };
    env_csv_urls(key)
}

fn env_chain_mev_protect_urls(chain: ChainId) -> Option<Vec<String>> {
    let key = match chain {
        ChainId::Ethereum => "DEFI_ETH_MEV_PROTECT_URLS",
        ChainId::Arbitrum => "DEFI_ARB_MEV_PROTECT_URLS",
        ChainId::Base => "DEFI_BASE_MEV_PROTECT_URLS",
        ChainId::Bsc => "DEFI_BSC_MEV_PROTECT_URLS",
        ChainId::Polygon => "DEFI_POLY_MEV_PROTECT_URLS",
        ChainId::Avalanche => "DEFI_AVAX_MEV_PROTECT_URLS",
        ChainId::HyperEvm => "DEFI_HYPEREVM_MEV_PROTECT_URLS",
        ChainId::Monad => "DEFI_MONAD_MEV_PROTECT_URLS",
        ChainId::Unichain => "DEFI_UNICHAIN_MEV_PROTECT_URLS",
        ChainId::Sonic => "DEFI_SONIC_MEV_PROTECT_URLS",
    };
    env_csv_urls(key)
}

fn default_public_http_rpcs(chain: ChainId) -> Vec<String> {
    match chain {
        ChainId::Ethereum => vec![
            "https://ethereum-rpc.publicnode.com".into(),
            "https://mainnet.gateway.tenderly.co".into(),
        ],
        ChainId::HyperEvm => vec![
            "https://rpc.hyperliquid.xyz/evm".into(),
            "https://rpc.purroofgroup.com".into(),
        ],
        ChainId::Monad => vec![
            "https://rpc.monad.xyz".into(),
            "https://monad.drpc.org".into(),
        ],
        ChainId::Arbitrum => vec!["https://arbitrum-one-rpc.publicnode.com".into()],
        ChainId::Base => vec!["https://base-rpc.publicnode.com".into()],
        ChainId::Bsc => vec!["https://bsc-rpc.publicnode.com".into()],
        ChainId::Polygon => vec!["https://polygon-bor-rpc.publicnode.com".into()],
        ChainId::Avalanche => vec!["https://avalanche-c-chain-rpc.publicnode.com".into()],
        ChainId::Unichain => vec!["https://unichain-rpc.publicnode.com".into()],
        ChainId::Sonic => vec!["https://sonic-rpc.publicnode.com".into()],
    }
}

#[derive(Debug, Deserialize)]
struct HlInfoMetaResp {
    universe: Vec<HlInfoAsset>,
}

#[derive(Debug, Deserialize)]
struct HlInfoAsset {
    name: String,
    #[serde(rename = "szDecimals")]
    sz_decimals: u8,
}

#[derive(Debug, Deserialize)]
struct HlPerpDexEntry {
    name: String,
}

/// Order-routing metadata for [`LiveHyperliquidConfig`], discovered from `/info meta`.
#[derive(Debug)]
struct HlAssetMeta {
    asset_ids: HashMap<(String, String), u32>,
    /// Asset ID -> `szDecimals`; the executor refuses orders on an asset without it.
    sz_decimals: HashMap<u32, u8>,
}

/// Discovers canonical Hyperliquid L1 numeric asset IDs and their `szDecimals` from `/info`:
/// - Core perps (`dex == ""`) -> `0..universe.len()`
/// - HIP-3 DEXs (`dexes`) -> `100_000 + perp_dex_index * 10_000 + asset_index`
async fn discover_hyperliquid_assets(
    info_url: &str,
    hip3_dexes: &[String],
    include_core_perps: bool,
) -> Result<HlAssetMeta> {
    let client = reqwest::Client::builder()
        .tcp_nodelay(true)
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(10))
        .user_agent("rust-crypto-mm-live/0.3")
        .build()
        .map_err(|e| anyhow::anyhow!("failed to build HL info client: {}", format_reqwest_error(e)))?;

    let mut asset_ids = HashMap::new();
    let mut sz_decimals = HashMap::new();

    if include_core_perps {
        let resp = client
            .post(info_url)
            .json(&serde_json::json!({ "type": "meta" }))
            .send()
            .await
            .map_err(|e| {
                anyhow::anyhow!(
                    "Hyperliquid core meta request failed ({}): {}",
                    redact_url(info_url),
                    format_reqwest_error(e)
                )
            })?;
        let meta: HlInfoMetaResp = resp
            .json()
            .await
            .context("failed to decode Hyperliquid core meta response")?;
        for (idx, asset) in meta.universe.into_iter().enumerate() {
            asset_ids.insert((String::new(), asset.name), idx as u32);
            sz_decimals.insert(idx as u32, asset.sz_decimals);
        }
    }

    if !hip3_dexes.is_empty() {
        let dex_resp = client
            .post(info_url)
            .json(&serde_json::json!({ "type": "perpDexs" }))
            .send()
            .await
            .map_err(|e| {
                anyhow::anyhow!(
                    "Hyperliquid perpDexs request failed ({}): {}",
                    redact_url(info_url),
                    format_reqwest_error(e)
                )
            })?;
        let dex_list: Vec<Option<HlPerpDexEntry>> = dex_resp
            .json()
            .await
            .context("failed to decode Hyperliquid perpDexs response")?;

        let mut dex_index_map: HashMap<String, u32> = HashMap::new();
        for (idx, entry) in dex_list.into_iter().enumerate() {
            if let Some(d) = entry
                && idx > 0
            {
                dex_index_map.insert(d.name, idx as u32);
            }
        }

        for dex in hip3_dexes {
            let Some(&perp_dex_index) = dex_index_map.get(dex) else {
                bail!("HIP-3 dex '{dex}' not found in live Hyperliquid perpDexs registry");
            };
            let meta_resp = client
                .post(info_url)
                .json(&serde_json::json!({ "type": "meta", "dex": dex }))
                .send()
                .await
                .map_err(|e| {
                    anyhow::anyhow!(
                        "Hyperliquid meta request failed for dex '{dex}': {}",
                        format_reqwest_error(e)
                    )
                })?;
            let meta: HlInfoMetaResp = meta_resp
                .json()
                .await
                .with_context(|| format!("failed to decode Hyperliquid meta for dex '{dex}'"))?;
            for (asset_idx, asset) in meta.universe.into_iter().enumerate() {
                let id = hip3_asset_id(perp_dex_index, asset_idx as u32).map_err(|e| {
                    anyhow::anyhow!("invalid HIP-3 asset id for {dex}:{}: {e}", asset.name)
                })?;
                // Store both raw (`"xyz:NVDA"`) and stripped (`"NVDA"`) coin forms for unambiguous lookup.
                asset_ids.insert((dex.clone(), asset.name.clone()), id);
                sz_decimals.insert(id, asset.sz_decimals);
                if let Some((_, stripped)) = asset.name.split_once(':') {
                    asset_ids.insert((dex.clone(), stripped.to_string()), id);
                }
            }
        }
    }

    if asset_ids.is_empty() {
        bail!("Hyperliquid asset ID discovery returned zero assets");
    }
    Ok(HlAssetMeta {
        asset_ids,
        sz_decimals,
    })
}

fn truncate_str(s: &str, max: usize) -> String {
    if s.len() <= max {
        s.to_string()
    } else {
        format!("{}...", &s[..max.saturating_sub(3)])
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_primitives::{Bytes, address};
    use mm_core::{ClientOrderId, OrderIntent, Price, Qty, Side, SymbolId, TimeInForce, VenueId};
    use mm_core::EventTimings;
    use mm_defi_core::{BroadcastMode, DefiTxIntent, Wei};
    use mm_defi_evm::protocols::hyperliquid::{HlExchangeAction, HlExchangeRequest, TimeInForce as HlTif};
    use wiremock::matchers::{body_string_contains, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    const TEST_KEY_0: &str = "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80";
    const TEST_ADDR_0: Address = address!("0xf39Fd6e51aad88F6F4ce6aB8827279cffFb92266");
    const TEST_KEY_1: &str = "0x59c6995e998f97a5a0044966f0945389dc9e86dae88c7a8412f4603b6b78690d";
    const TEST_ADDR_1: Address = address!("0x70997970C51812dc3A010C7d01b50e0d17dc79C8");

    fn example_risk_path() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../config/defi_risk.example.yaml")
    }

    #[tokio::test]
    async fn live_run_refuses_loudly_without_explicit_opt_in_and_missing_env_key() {
        let missing_opt_in = DefiRunArgs {
            strategy: "noop_smoke".into(),
            config: PathBuf::from("nonexistent.yaml"),
            risk_config: example_risk_path(),
            signer_key_env: "MM_DEFI_TEST_UNSET_KEY_XYZ".into(),
            hl_agent_key_env: None,
            expected_wallet: None,
            http: Vec::new(),
            ws: Vec::new(),
            poll_ms: 1_000,
            seconds: Some(1),
            allow_loss_cap_above_40: false,
            i_accept_live_risk: false,
            testnet: false,
            risk_state_file: None,
            discover_borrowers: None,
        };
        let err = run_live(missing_opt_in).await.unwrap_err();
        assert!(err.to_string().contains("--i-accept-live-risk"));

        // With opt-in and valid risk config but missing env var -> MUST fail loudly on missing key
        let missing_key = DefiRunArgs {
            strategy: "noop_smoke".into(),
            config: PathBuf::from("nonexistent.yaml"),
            risk_config: example_risk_path(),
            signer_key_env: "MM_DEFI_TEST_UNSET_KEY_XYZ".into(),
            hl_agent_key_env: None,
            expected_wallet: None,
            http: Vec::new(),
            ws: Vec::new(),
            poll_ms: 1_000,
            seconds: Some(1),
            allow_loss_cap_above_40: false,
            i_accept_live_risk: true,
            testnet: false,
            risk_state_file: None,
            discover_borrowers: None,
        };
        let err2 = run_live(missing_key).await.unwrap_err();
        assert!(err2.to_string().contains("MM_DEFI_TEST_UNSET_KEY_XYZ"));
    }

    fn hip3_run_args(config: PathBuf, http: Vec<String>) -> DefiRunArgs {
        DefiRunArgs {
            strategy: "hip3_cross_dex".into(),
            config,
            risk_config: example_risk_path(),
            signer_key_env: "MM_DEFI_TEST_UNSET_KEY_XYZ".into(),
            hl_agent_key_env: None,
            expected_wallet: None,
            http,
            ws: Vec::new(),
            poll_ms: 1_000,
            seconds: Some(1),
            allow_loss_cap_above_40: false,
            i_accept_live_risk: true,
            testnet: false,
            risk_state_file: None,
            discover_borrowers: None,
        }
    }

    #[tokio::test]
    async fn live_hip3_refuses_to_start_without_the_trading_account_address() {
        let dir = std::env::temp_dir().join(format!("mm-cli-hip3-acct-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let config = dir.join("hip3.yaml");
        std::fs::write(
            &config,
            "agent_key_env: MM_DEFI_TEST_UNSET_HL_AGENT_XYZ\nmain_address_env: MM_DEFI_TEST_UNSET_HL_ACCOUNT_XYZ\n",
        )
        .unwrap();
        let args = hip3_run_args(config, Vec::new());
        let limits = DefiRiskLimits::from_yaml_file(&example_risk_path()).unwrap();

        let err = match prepare_live_wiring(
            StrategyId::Hip3CrossDex,
            &args,
            &limits,
            None,
            MonotonicClock::new(),
        )
        .await
        {
            Ok(_) => panic!("live hip3 must not start without the trading account address"),
            Err(err) => format!("{err:#}"),
        };
        let _ = std::fs::remove_dir_all(&dir);
        assert!(err.contains("MM_DEFI_TEST_UNSET_HL_ACCOUNT_XYZ"), "{err}");
        assert!(err.contains("HL_ACCOUNT_ADDRESS"), "{err}");
    }

    #[tokio::test]
    async fn live_hip3_executor_queries_the_trading_account_on_the_configured_info_host() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/info"))
            .and(body_string_contains("perpDexs"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([
                null,
                { "name": "xyz" }
            ])))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/info"))
            .and(body_string_contains(r#""meta""#))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "universe": [ { "name": "xyz:NVDA", "szDecimals": 2, "maxLeverage": 10 } ]
            })))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/info"))
            .and(body_string_contains("openOrders"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([])))
            .mount(&server)
            .await;

        let cfg = Hip3CrossDexConfig {
            dexes: vec!["xyz".into()],
            ..Hip3CrossDexConfig::default()
        };
        let signer = Arc::new(LocalEvmSigner::from_hex_key(TEST_KEY_0, Some(TEST_ADDR_0)).unwrap());
        let info_url = format!("{}/info", server.uri());
        let exec =
            build_hip3_live_executor(&cfg, signer, TEST_ADDR_1, &info_url, false, MonotonicClock::new())
                .await
                .unwrap();

        // The kill-switch path reaches the configured `--http` info host for the trading account
        // (never the API agent signer, never a hard-coded default host).
        exec.emergency_cancel_pending(ChainId::HyperEvm)
            .await
            .expect("account configured and no open orders: emergency cancel succeeds");
        let open_orders: Vec<serde_json::Value> = server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .filter_map(|r| serde_json::from_slice::<serde_json::Value>(&r.body).ok())
            .filter(|body| body["type"] == "openOrders")
            .collect();
        assert_eq!(open_orders.len(), 1, "{open_orders:?}");
        assert_eq!(open_orders[0]["user"], format!("{TEST_ADDR_1:#x}"));
        assert_eq!(open_orders[0]["dex"], "xyz");
    }

    #[test]
    fn a_halted_live_run_returns_the_risk_halt_exit_even_after_a_step_failure() {
        let halted = live_run_result(
            Some("daily loss reached cap".into()),
            Some(anyhow::anyhow!("poll_outcomes failed")),
        )
        .unwrap_err();
        assert!(
            halted.downcast_ref::<crate::RiskHaltExit>().is_some(),
            "{halted:#}"
        );

        let failed =
            live_run_result(None, Some(anyhow::anyhow!("poll_outcomes failed"))).unwrap_err();
        assert!(failed.downcast_ref::<crate::RiskHaltExit>().is_none());
        assert!(format!("{failed:#}").contains("poll_outcomes failed"));

        live_run_result(None, None).unwrap();
    }

    #[tokio::test]
    async fn hl_executor_built_from_discovered_assets_places_hip3_orders() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/info"))
            .and(body_string_contains("perpDexs"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([
                null,
                { "name": "xyz" }
            ])))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/info"))
            .and(body_string_contains(r#""meta""#))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "universe": [
                    { "name": "xyz:TSLA", "szDecimals": 3, "maxLeverage": 10 },
                    { "name": "xyz:XYZ100", "szDecimals": 4, "maxLeverage": 20 },
                    { "name": "xyz:NVDA", "szDecimals": 2, "maxLeverage": 10 }
                ]
            })))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/exchange"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "status": "ok",
                "response": {
                    "type": "order",
                    "data": { "statuses": [ { "resting": { "oid": 7 } } ] }
                }
            })))
            .mount(&server)
            .await;

        let HlAssetMeta {
            asset_ids,
            sz_decimals,
        } = discover_hyperliquid_assets(&format!("{}/info", server.uri()), &["xyz".into()], false)
            .await
            .unwrap();
        assert_eq!(asset_ids[&("xyz".to_string(), "NVDA".to_string())], 110_002);
        assert_eq!(asset_ids[&("xyz".to_string(), "xyz:NVDA".to_string())], 110_002);
        assert_eq!(sz_decimals[&110_002], 2);
        assert_eq!(sz_decimals[&110_000], 3);

        let hl_cfg = LiveHyperliquidConfig {
            exchange_url: format!("{}/exchange", server.uri()),
            is_mainnet: true,
            request_timeout: Duration::from_secs(2),
            asset_ids,
            sz_decimals,
            ..LiveHyperliquidConfig::default()
        };
        let signer = Arc::new(LocalEvmSigner::from_hex_key(TEST_KEY_0, Some(TEST_ADDR_0)).unwrap());
        let exec = LiveHyperliquidExecutor::new(hl_cfg, signer, MonotonicClock::new()).unwrap();
        let order = DefiIntent::HyperliquidAction(HyperliquidOrderAction {
            intent_id: 1,
            strategy_id: "hip3_cross_dex".into(),
            action: HyperliquidActionKind::PlaceOrder {
                dex: "xyz".into(),
                coin: "NVDA".into(),
                is_buy: true,
                price_e8: 128 * 100_000_000,
                size_e8: 150_000_000,
                post_only: true,
                reduce_only: false,
            },
            expected_gross_profit_usd_e8: UsdE8::from_dollars(2),
            estimated_fee_usd_e8: UsdE8::from_cents(10),
            notional_usd_e8: UsdE8::from_dollars(192),
            slippage_bps: Some(10),
            max_valid_mono_ns: 0,
            is_inventory_expanding: true,
            is_risk_reducing: false,
        });
        let ack = exec
            .submit(&order)
            .await
            .expect("discovered szDecimals let the executor encode and place the order");
        assert_eq!(ack.venue, ExecutionVenue::HyperliquidL1);
    }

    #[tokio::test]
    async fn live_composite_executor_routes_evm_and_hl_and_fails_loudly_on_cex_order() {
        let evm_server = MockServer::start().await;
        let hl_server = MockServer::start().await;

        Mock::given(method("POST"))
            .and(body_string_contains("eth_call"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "jsonrpc": "2.0", "id": 1, "result": "0x01"
            })))
            .mount(&evm_server)
            .await;
        Mock::given(method("POST"))
            .and(body_string_contains("eth_getTransactionCount"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "jsonrpc": "2.0", "id": 2, "result": "0x1"
            })))
            .mount(&evm_server)
            .await;
        Mock::given(method("POST"))
            .and(body_string_contains("eth_sendRawTransaction"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "jsonrpc": "2.0",
                "id": 1,
                "result": "0x2222222222222222222222222222222222222222222222222222222222222222"
            })))
            .mount(&evm_server)
            .await;

        Mock::given(method("POST"))
            .and(path("/exchange"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "status": "ok",
                "response": {
                    "type": "order",
                    "data": { "statuses": [ { "filled": { "totalSz": "1", "avgPx": "100.0", "oid": 99 } } ] }
                }
            })))
            .mount(&hl_server)
            .await;

        let clock = MonotonicClock::new();
        let s0 = Arc::new(LocalEvmSigner::from_hex_key(TEST_KEY_0, Some(TEST_ADDR_0)).unwrap());
        let s1 = Arc::new(LocalEvmSigner::from_hex_key(TEST_KEY_1, Some(TEST_ADDR_1)).unwrap());
        let mut signers = HashMap::new();
        signers.insert(TEST_ADDR_0, Arc::clone(&s0));
        signers.insert(TEST_ADDR_1, s1);

        let mut chains = HashMap::new();
        chains.insert(
            ChainId::HyperEvm,
            build_chain_endpoints(ChainId::HyperEvm, &[evm_server.uri()], &[], None, clock)
                .unwrap(),
        );
        let evm_exec = Arc::new(
            LiveEvmExecutor::new(signers, Some(TEST_ADDR_0), chains, Arc::new(NonceManager::new(1)), clock)
                .unwrap(),
        );
        let hl_cfg = LiveHyperliquidConfig {
            exchange_url: format!("{}/exchange", hl_server.uri()),
            is_mainnet: true,
            request_timeout: Duration::from_secs(2),
            ..LiveHyperliquidConfig::default()
        }
        .with_asset("xyz", "NVDA", 110_002, 2);
        let hl_exec = Arc::new(LiveHyperliquidExecutor::new(hl_cfg, s0, clock).unwrap());

        let composite = LiveCompositeExecutor::new(Some(evm_exec), Some(hl_exec)).unwrap();

        // 1. EvmTx routes to LiveEvmExecutor using wallet #1 (`from = Some(TEST_ADDR_1)`)
        let evm_intent = DefiIntent::EvmTx(DefiTxIntent {
            intent_id: 1,
            strategy_id: "test".into(),
            from: Some(TEST_ADDR_1),
            chain: ChainId::HyperEvm,
            target_block: 100,
            max_valid_block: 105,
            to: Address::repeat_byte(0x42),
            calldata: Bytes::from_static(&[0x01, 0x02, 0x03, 0x04]),
            value_wei: Wei::ZERO,
            gas_limit: 210_000,
            max_fee_per_gas: Wei::from_gwei(5),
            max_priority_fee_per_gas: Wei::from_gwei(1),
            expected_gross_profit_usd_e8: UsdE8::from_dollars(10),
            estimated_gas_cost_usd_e8: UsdE8::from_dollars(1),
            estimated_flash_fee_usd_e8: UsdE8::ZERO,
            notional_usd_e8: UsdE8::from_dollars(500),
            min_out_guard: None,
            slippage_bps: None,
            broadcast_mode: BroadcastMode::PublicFanout,
            involved_tokens: Vec::new(),
            approval_amount: None,
            is_inventory_expanding: false,
            is_risk_reducing: false,
            waive_eth_call_sim: false,
        });
        let sim = composite.simulate(&evm_intent).await.unwrap();
        assert!(sim.success);
        let evm_ack = composite.submit(&evm_intent).await.unwrap();
        assert_eq!(evm_ack.venue, ExecutionVenue::Evm(ChainId::HyperEvm));

        // 2. HyperliquidAction routes to LiveHyperliquidExecutor
        let hl_intent = DefiIntent::HyperliquidAction(HyperliquidOrderAction {
            intent_id: 2,
            strategy_id: "hip3_cross_dex".into(),
            action: HyperliquidActionKind::PlaceOrder {
                dex: "xyz".into(),
                coin: "NVDA".into(),
                is_buy: true,
                price_e8: 100 * 100_000_000,
                size_e8: 100_000_000,
                post_only: false,
                reduce_only: false,
            },
            expected_gross_profit_usd_e8: UsdE8::from_dollars(2),
            estimated_fee_usd_e8: UsdE8::from_cents(10),
            notional_usd_e8: UsdE8::from_dollars(100),
            slippage_bps: Some(10),
            max_valid_mono_ns: 0,
            is_inventory_expanding: true,
            is_risk_reducing: false,
        });
        let hl_ack = composite.submit(&hl_intent).await.unwrap();
        assert_eq!(hl_ack.venue, ExecutionVenue::HyperliquidL1);

        // 3. CexOrder MUST fail loudly with explicit unsupported error (never silently drop!)
        let cex_intent = DefiIntent::CexOrder(OrderIntent {
            client_order_id: ClientOrderId(3),
            venue: VenueId::BinanceFutures,
            symbol: SymbolId(1),
            side: Side::Bid,
            price: Price::from_raw(3000 * 100_000_000),
            qty: Qty::from_raw(100_000_000),
            tif: TimeInForce::Ioc,
            reduce_only: true,
            created_mono_ns: 1,
        });
        let cex_err = composite.submit(&cex_intent).await.unwrap_err();
        assert!(matches!(cex_err, DefiExecError::InvalidIntent(_)));
        assert!(cex_err.to_string().contains("unsupported live CexOrder"));
    }

    #[test]
    fn example_defi_risk_yaml_parses_and_validates_cleanly() {
        let yaml_path = example_risk_path();
        let limits = DefiRiskLimits::from_yaml_file(&yaml_path)
            .expect("config/defi_risk.example.yaml must parse and validate cleanly");
        assert_eq!(limits.max_daily_loss_e8, 3_500_000_000);
        assert_eq!(limits.max_consecutive_reverts, 3);
        assert_eq!(limits.max_pending_nonces, 1);
        assert!(limits.require_eth_call_sim);
        assert_eq!(limits.min_net_profit_bps, 15);
    }

    /// `Hip3Live` on xyz + the guarded live executor, all pointed at `server`.
    fn hip3_live_on(
        server: &MockServer,
        dexes: &[&str],
    ) -> (Hip3Live, GuardedDefiExecutor<SharedExecutor<LiveHyperliquidExecutor>>, Arc<Mutex<DefiRiskGuard>>) {
        hip3_live_with_timeout(server, dexes, Duration::from_secs(2))
    }

    /// [`hip3_live_on`] with an explicit HTTP request timeout (a slower reply is a lost reply).
    fn hip3_live_with_timeout(
        server: &MockServer,
        dexes: &[&str],
        request_timeout: Duration,
    ) -> (Hip3Live, GuardedDefiExecutor<SharedExecutor<LiveHyperliquidExecutor>>, Arc<Mutex<DefiRiskGuard>>) {
        let hl_cfg = LiveHyperliquidConfig {
            exchange_url: format!("{}/exchange", server.uri()),
            info_url: format!("{}/info", server.uri()),
            account_address: Some(TEST_ADDR_1),
            request_timeout,
            ..LiveHyperliquidConfig::default()
        }
        .with_asset("xyz", "xyz:NVDA", 110_002, 2)
        .with_asset("io", "io:NVDA", 120_000, 2);
        let signer = Arc::new(LocalEvmSigner::from_hex_key(TEST_KEY_0, Some(TEST_ADDR_0)).unwrap());
        let clock = MonotonicClock::new();
        let hl = Arc::new(LiveHyperliquidExecutor::new(hl_cfg, signer, clock).unwrap());
        let guard = Arc::new(Mutex::new(DefiRiskGuard::new(DefiRiskLimits::default())));
        let guarded =
            GuardedDefiExecutor::new(SharedExecutor(Arc::clone(&hl)), Arc::clone(&guard), clock);
        let cfg = Hip3CrossDexConfig {
            dexes: dexes.iter().map(|d| d.to_string()).collect(),
            ..Hip3CrossDexConfig::default()
        };
        (Hip3Live::new(hl, TEST_ADDR_1, cfg, clock), guarded, guard)
    }

    fn clearinghouse_body(positions: serde_json::Value) -> ResponseTemplate {
        clearinghouse_with_equity(positions, "1000.0")
    }

    fn clearinghouse_with_equity(positions: serde_json::Value, account_value: &str) -> ResponseTemplate {
        ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "assetPositions": positions,
            "marginSummary": { "accountValue": account_value, "totalNtlPos": "0.0", "totalRawUsd": account_value, "totalMarginUsed": "0.0" },
            "crossMarginSummary": { "accountValue": account_value, "totalNtlPos": "0.0", "totalRawUsd": account_value, "totalMarginUsed": "0.0" },
            "crossMaintenanceMarginUsed": "0.0",
            "withdrawable": account_value,
            "time": 1
        }))
    }

    /// A long `szi` xyz:NVDA position with entry 130, mark 128.
    fn nvda_long(szi: &str, position_value: &str, upnl: &str) -> serde_json::Value {
        serde_json::json!([{
            "type": "oneWay",
            "position": {
                "coin": "xyz:NVDA", "szi": szi, "entryPx": "130.0",
                "positionValue": position_value, "unrealizedPnl": upnl, "marginUsed": "128.0",
                "liquidationPx": null, "maxLeverage": 10, "returnOnEquity": "0.0",
                "cumFunding": { "allTime": "0.0", "sinceChange": "0.0", "sinceOpen": "0.0" },
                "leverage": { "type": "isolated", "value": 2, "rawUsd": "-128.0" }
            }
        }])
    }

    async fn sent_exchange_actions(server: &MockServer) -> Vec<HlExchangeAction> {
        server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .filter(|r| r.url.path() == "/exchange")
            .map(|r| serde_json::from_slice::<HlExchangeRequest>(&r.body).unwrap().action)
            .collect()
    }

    #[tokio::test]
    async fn exit_flatten_closes_venue_positions_reduce_only_through_a_halt_and_books_the_loss() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/info"))
            .and(body_string_contains("clearinghouseState"))
            .respond_with(clearinghouse_body(nvda_long("2.0", "256.0", "-4.0")))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/info"))
            .and(body_string_contains("clearinghouseState"))
            .respond_with(clearinghouse_body(serde_json::json!([])))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/exchange"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "status": "ok",
                "response": { "type": "order", "data": { "statuses": [
                    { "filled": { "totalSz": "2", "avgPx": "127.8", "oid": 5 } }
                ] } }
            })))
            .mount(&server)
            .await;
        let (h, guarded, guard) = hip3_live_on(&server, &["xyz"]);
        guard.lock().halt("daily loss cap reached");

        h.flatten_venue_positions(&guarded).await.unwrap();

        let actions = sent_exchange_actions(&server).await;
        assert_eq!(actions.len(), 1);
        let HlExchangeAction::Order { orders, .. } = &actions[0] else {
            panic!("expected a flatten order, got {actions:?}");
        };
        assert_eq!((orders[0].a, orders[0].b, orders[0].r, orders[0].s.as_str()), (110_002, false, true, "2"));
        assert_eq!(orders[0].t.limit.tif, HlTif::Ioc);
        // Sold 2 @ 127.8 against the venue's 130 entry: -$4.40, minus the taker fee estimate.
        assert_eq!(
            guard.lock().daily_realized_pnl_e8(),
            UsdE8(-440_000_000 - 11_520_000)
        );
    }

    #[tokio::test]
    async fn exit_flatten_gives_up_after_bounded_rounds_and_names_the_open_position() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/info"))
            .and(body_string_contains("clearinghouseState"))
            .respond_with(clearinghouse_body(nvda_long("2.0", "256.0", "-4.0")))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/exchange"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "status": "ok",
                "response": { "type": "order", "data": { "statuses": [
                    { "error": "Order could not immediately match against any resting orders." }
                ] } }
            })))
            .mount(&server)
            .await;
        let (h, guarded, _guard) = hip3_live_on(&server, &["xyz"]);

        let err = h.flatten_venue_positions(&guarded).await.unwrap_err();
        assert!(format!("{err:#}").contains("xyz:NVDA"), "{err:#}");
        assert_eq!(
            sent_exchange_actions(&server).await.len(),
            VENUE_FLATTEN_SLIPPAGE_BPS.len(),
            "one attempt per bounded round, never unbounded retries"
        );
    }

    #[tokio::test]
    async fn live_mark_to_market_feeds_the_loss_cap_and_a_dark_account_feed_halts() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/info"))
            .and(body_string_contains("clearinghouseState"))
            .respond_with(clearinghouse_body(nvda_long("2.0", "256.0", "-36.0")))
            .mount(&server)
            .await;
        let (mut h, guarded, guard) = hip3_live_on(&server, &["xyz"]);
        h.refresh_mtm_or_halt(&guarded, &guard).await;
        assert!(
            guard.lock().is_halted(),
            "a $36 unrealized loss on the venue must trip the $35 cap"
        );

        let dark = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/info"))
            .respond_with(ResponseTemplate::new(503))
            .mount(&dark)
            .await;
        let (mut h, guarded, guard) = hip3_live_on(&dark, &["xyz"]);
        h.refresh_mtm_or_halt(&guarded, &guard).await;
        assert!(!guard.lock().is_halted(), "a failed read within the heartbeat timeout is tolerated");
        // The same silence measured against a 1 ns heartbeat timeout is past it.
        *guard.lock() = DefiRiskGuard::new(DefiRiskLimits {
            heartbeat_timeout_ns: 1,
            ..DefiRiskLimits::default()
        });
        h.refresh_mtm_or_halt(&guarded, &guard).await;
        assert!(
            guard.lock().halt_reason().unwrap().contains("mark-to-market"),
            "an account feed dark past the heartbeat timeout must halt"
        );
    }

    fn nvda_snapshot(dex: &str) -> DefiEvent {
        DefiEvent {
            chain: ChainId::HyperEvm,
            block_number: 0,
            block_hash: alloy_primitives::B256::ZERO,
            block_timestamp_s: 1,
            base_fee_wei: Wei::ZERO,
            timings: EventTimings::from_wire(1, 1, 0),
            payload: DefiPayload::HyperliquidDexSnapshot {
                dex: dex.into(),
                coin: format!("{dex}:NVDA"),
                bid_e8: 128_00000000,
                ask_e8: 128_10000000,
                bid_sz_e8: 1_00000000,
                ask_sz_e8: 1_00000000,
                oracle_e8: 128_00000000,
                funding_hourly_e8: 0,
                growth_mode: true,
                only_isolated: true,
            },
        }
    }

    #[tokio::test]
    async fn a_coin_is_withheld_from_the_strategy_until_its_isolated_leverage_is_set() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/exchange"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "status": "err", "response": "Cannot switch leverage type with open position."
            })))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/exchange"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "status": "ok", "response": { "type": "default" }
            })))
            .mount(&server)
            .await;
        let (mut h, _guarded, _guard) = hip3_live_on(&server, &["xyz"]);

        let mut events = vec![nvda_snapshot("xyz")];
        h.withhold_coins_without_leverage(&mut events).await;
        assert!(events.is_empty(), "no leverage set: the strategy must not see the coin");

        let mut events = vec![nvda_snapshot("xyz")];
        h.withhold_coins_without_leverage(&mut events).await;
        assert_eq!(events.len(), 1);
        let mut events = vec![nvda_snapshot("xyz")];
        h.withhold_coins_without_leverage(&mut events).await;
        assert_eq!(events.len(), 1);
        assert_eq!(
            sent_exchange_actions(&server).await,
            vec![
                HlExchangeAction::UpdateLeverage { asset: 110_002, is_cross: false, leverage: 2 };
                2
            ],
            "set once on success, never re-sent for a coin already configured"
        );
    }

    #[tokio::test]
    async fn startup_reconcile_flattens_leftover_positions_and_sets_isolated_leverage_before_trading() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/info"))
            .and(body_string_contains("clearinghouseState"))
            .and(body_string_contains(r#""dex":"xyz""#))
            .respond_with(clearinghouse_body(nvda_long("2.0", "256.0", "-4.0")))
            // Read once by the startup mark-to-market and once by the flatten's first round.
            .up_to_n_times(2)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/info"))
            .and(body_string_contains("clearinghouseState"))
            .respond_with(clearinghouse_body(serde_json::json!([])))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/info"))
            .and(body_string_contains("openOrders"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([])))
            .mount(&server)
            .await;
        for (dex, oracle) in [("xyz", "128.50"), ("io", "128.52")] {
            Mock::given(method("POST"))
                .and(path("/info"))
                .and(body_string_contains("metaAndAssetCtxs"))
                .and(body_string_contains(format!("\"dex\":\"{dex}\"")))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([
                    { "universe": [{
                        "name": format!("{dex}:NVDA"), "szDecimals": 2, "maxLeverage": 10,
                        "onlyIsolated": true, "marginMode": "strictIsolated",
                        "growthMode": "enabled", "deployerFeeScale": "1.0", "isDelisted": false
                    }] },
                    [{ "funding": "0.00001", "oraclePx": oracle }]
                ])))
                .mount(&server)
                .await;
        }
        Mock::given(method("POST"))
            .and(path("/info"))
            .and(body_string_contains("l2Book"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "levels": [[{ "px": "128.40", "sz": "5.0", "n": 1 }], [{ "px": "128.60", "sz": "5.0", "n": 1 }]]
            })))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/exchange"))
            .and(body_string_contains(r#""type":"order""#))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "status": "ok",
                "response": { "type": "order", "data": { "statuses": [
                    { "filled": { "totalSz": "2", "avgPx": "128", "oid": 8 } }
                ] } }
            })))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/exchange"))
            .and(body_string_contains("updateLeverage"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "status": "ok", "response": { "type": "default" }
            })))
            .mount(&server)
            .await;

        let (mut h, guarded, guard) = hip3_live_on(&server, &["xyz", "io"]);
        let poller = StrategyPoller::Hip3CrossDex {
            http: reqwest::Client::new(),
            collector_cfg: Hip3CollectorConfig {
                info_url: format!("{}/info", server.uri()),
                dexes: vec!["xyz".into(), "io".into()],
                ..Hip3CollectorConfig::default()
            },
            clock: MonotonicClock::new(),
        };

        let dir = std::env::temp_dir().join(format!("mm-cli-startup-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let path = dir.join("hip3_cross_dex.risk.json");
        let (mut persister, saved) = RiskStatePersister::open(&path, StrategyId::Hip3CrossDex, "testnet")
            .await
            .unwrap();
        assert_eq!(saved.start_equity_usd_e8, None, "a fresh state has no baseline yet");

        reconcile_hip3_and_persist(Some(&mut h), &guarded, &guard, &poller, &mut persister)
            .await
            .unwrap();

        // The baseline is on disk before the loop's first tick could submit an order.
        drop(persister);
        let (_store, on_disk) = DefiRiskStateStore::open(&path, "hip3_cross_dex", "testnet").unwrap();
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(on_disk.start_equity_usd_e8, Some(UsdE8::from_dollars(2_000).0));

        let actions = sent_exchange_actions(&server).await;
        assert!(
            matches!(&actions[0], HlExchangeAction::Order { orders, .. } if orders[0].r && !orders[0].b),
            "the leftover long is flattened reduce-only first, got {actions:?}"
        );
        let leverage: BTreeSet<(u32, bool, u32)> = actions[1..]
            .iter()
            .map(|a| match a {
                HlExchangeAction::UpdateLeverage { asset, is_cross, leverage } => (*asset, *is_cross, *leverage),
                other => panic!("expected only updateLeverage after the flatten, got {other:?}"),
            })
            .collect();
        assert_eq!(leverage, BTreeSet::from([(110_002, false, 2), (120_000, false, 2)]));
        // The experiment's equity baseline is the flat account over both dexes.
        assert_eq!(guard.lock().start_equity_usd_e8(), Some(UsdE8::from_dollars(2_000)));
    }

    #[test]
    fn the_hip3_feed_reads_testnet_only_when_asked_and_http_still_overrides_it() {
        let info_url = |http: &[String], testnet: bool| {
            match StrategyPoller::build(
                StrategyId::Hip3CrossDex,
                None,
                http,
                None,
                MonotonicClock::new(),
                true,
                testnet,
            )
            .unwrap()
            {
                StrategyPoller::Hip3CrossDex { collector_cfg, .. } => collector_cfg.info_url,
                _ => unreachable!("hip3 builds the hip3 poller"),
            }
        };
        assert_eq!(info_url(&[], true), HYPERLIQUID_TESTNET_INFO_URL);
        assert!(!info_url(&[], false).contains("testnet"));
        let mock = vec!["http://127.0.0.1:9/info".to_string()];
        assert_eq!(info_url(&mock, true), mock[0]);
    }

    #[tokio::test]
    async fn exit_flatten_waits_for_a_flatten_fill_behind_a_lost_reply_and_books_its_loss() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/info"))
            .and(body_string_contains("clearinghouseState"))
            .respond_with(clearinghouse_body(nvda_long("2.0", "256.0", "-4.0")))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/info"))
            .and(body_string_contains("clearinghouseState"))
            .respond_with(clearinghouse_body(serde_json::json!([])))
            .mount(&server)
            .await;
        // The flatten fills on the venue but its reply is lost...
        Mock::given(method("POST"))
            .and(path("/exchange"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({
                        "status": "ok",
                        "response": { "type": "order", "data": { "statuses": [
                            { "filled": { "totalSz": "2", "avgPx": "127.74", "oid": 5 } }
                        ] } }
                    }))
                    .set_delay(Duration::from_secs(3)),
            )
            .mount(&server)
            .await;
        // ...and orderStatus reports it filled.
        Mock::given(method("POST"))
            .and(path("/info"))
            .and(body_string_contains("orderStatus"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "status": "order",
                "order": {
                    "order": { "coin": "xyz:NVDA", "side": "A", "limitPx": "127.74", "sz": "0.0",
                               "oid": 5, "timestamp": 1, "origSz": "2.0", "cloid": null },
                    "status": "filled", "statusTimestamp": 2
                }
            })))
            .mount(&server)
            .await;
        let (h, guarded, guard) = hip3_live_with_timeout(&server, &["xyz"], Duration::from_millis(300));

        h.flatten_venue_positions(&guarded).await.unwrap();

        assert_eq!(h.hl.unresolved_order_count(), 0);
        assert_eq!(sent_exchange_actions(&server).await.len(), 1, "the lost-reply flatten is not resent");
        // Sold 2 @ 127.74 against the venue's 130 entry: -$4.52, minus the taker fee estimate.
        assert_eq!(
            guard.lock().daily_realized_pnl_e8(),
            UsdE8(-452_000_000 - 11_520_000),
            "the exit loss is booked before the account is reported flat"
        );
    }

    #[tokio::test]
    async fn exit_flatten_goes_out_even_when_the_rate_window_is_full() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/info"))
            .and(body_string_contains("clearinghouseState"))
            .respond_with(clearinghouse_body(nvda_long("2.0", "256.0", "-4.0")))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/info"))
            .and(body_string_contains("clearinghouseState"))
            .respond_with(clearinghouse_body(serde_json::json!([])))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/exchange"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "status": "ok",
                "response": { "type": "order", "data": { "statuses": [
                    { "filled": { "totalSz": "2", "avgPx": "127.8", "oid": 5 } }
                ] } }
            })))
            .mount(&server)
            .await;
        let (h, guarded, guard) = hip3_live_on(&server, &["xyz"]);
        // Entries and the strategy's own flatten retries used up the window, exit headroom
        // included (stamped far ahead so they never age out during the test).
        {
            let mut g = guard.lock();
            let cap = g.limits().max_txs_per_window * mm_defi_core::RISK_REDUCING_RATE_HEADROOM_FACTOR;
            for _ in 0..cap {
                g.record_replay_submission(u64::MAX / 2);
            }
            g.halt("daily loss cap reached");
        }

        h.flatten_venue_positions(&guarded).await.unwrap();

        assert_eq!(sent_exchange_actions(&server).await.len(), 1);
    }

    #[tokio::test]
    async fn a_venue_equity_drawdown_below_the_experiment_baseline_halts_without_any_fill() {
        let server = MockServer::start().await;
        // Flat account, $964.99 left of a $1,000 baseline: funding and fees ate $35.01.
        Mock::given(method("POST"))
            .and(path("/info"))
            .and(body_string_contains("clearinghouseState"))
            .respond_with(clearinghouse_with_equity(serde_json::json!([]), "964.99"))
            .mount(&server)
            .await;
        let (mut h, guarded, guard) = hip3_live_on(&server, &["xyz"]);
        // Baseline recorded at startup by an earlier process of this experiment.
        guard.lock().record_start_equity_if_unset(UsdE8::from_dollars(1_000));

        h.refresh_mtm_or_halt(&guarded, &guard).await;

        let g = guard.lock();
        assert_eq!(g.daily_realized_pnl_e8(), UsdE8::ZERO);
        assert!(g.is_halted(), "a $35.01 equity drawdown must trip the $35 cap");
        assert!(g.halt_reason().unwrap().contains("equity drawdown"), "{:?}", g.halt_reason());
    }

    /// Strategy double for the exit sequence: optionally asks the runner to halt.
    struct ExitTestStrategy {
        halt: Option<String>,
        chains: [ChainId; 1],
    }

    impl DefiStrategy for ExitTestStrategy {
        fn id(&self) -> &'static str {
            "hip3_cross_dex"
        }
        fn required_chains(&self) -> &[ChainId] {
            &self.chains
        }
        fn state_read_specs(&self, _chain: ChainId) -> &[mm_defi_core::MulticallReadSpec] {
            &[]
        }
        fn on_event(&mut self, _event: &DefiEvent, _out: &mut Vec<DefiIntent>) {}
        fn on_tx_outcome(&mut self, _outcome: &TxOutcome) {}
        fn requested_halt(&self) -> Option<&str> {
            self.halt.as_deref()
        }
    }

    /// Executor double whose emergency cancel succeeds or fails.
    struct CancelDouble {
        cancel_fails: bool,
    }

    #[async_trait]
    impl DefiExecutor for CancelDouble {
        async fn simulate(&self, _intent: &DefiIntent) -> Result<SimOutcome, DefiExecError> {
            unreachable!("the exit sequence never simulates")
        }
        async fn submit(&self, _intent: &DefiIntent) -> Result<TxSubmissionAck, DefiExecError> {
            unreachable!("the exit sequence sends no order without a hip3 venue")
        }
        async fn poll_outcomes(&self) -> Result<Vec<TxOutcome>, DefiExecError> {
            Ok(Vec::new())
        }
        async fn emergency_cancel_pending(&self, _chain: ChainId) -> Result<(), DefiExecError> {
            if self.cancel_fails {
                Err(DefiExecError::Rpc("openOrders dex='xyz' failed: HTTP 503".into()))
            } else {
                Ok(())
            }
        }
    }

    /// Runs the exit sequence against a fresh risk state file and returns the run's result and
    /// the state persisted on disk.
    async fn run_exit_sequence(
        tag: &str,
        strategy_halt: Option<&str>,
        prior_halt: Option<&str>,
        cancel_fails: bool,
        step_error: Option<anyhow::Error>,
    ) -> (Result<()>, DefiRiskDurableState) {
        let dir = std::env::temp_dir().join(format!("mm-cli-exit-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let path = dir.join("hip3_cross_dex.risk.json");
        let (mut persister, _) = RiskStatePersister::open(&path, StrategyId::Hip3CrossDex, "testnet")
            .await
            .unwrap();
        let guard = Arc::new(Mutex::new(DefiRiskGuard::new(DefiRiskLimits::default())));
        if let Some(reason) = prior_halt {
            guard.lock().halt(reason);
        }
        let guarded = GuardedDefiExecutor::new(
            CancelDouble { cancel_fails },
            Arc::clone(&guard),
            MonotonicClock::new(),
        );
        let strategy = ExitTestStrategy {
            halt: strategy_halt.map(ToString::to_string),
            chains: [ChainId::HyperEvm],
        };
        let mut step_error = step_error;

        shut_down_live_run(&strategy, &guarded, None, &mut persister, &mut step_error).await;

        let result = live_run_result(guard.lock().halt_reason().map(ToString::to_string), step_error);
        drop(persister);
        let (_store, saved) = DefiRiskStateStore::open(&path, "hip3_cross_dex", "testnet").unwrap();
        let _ = std::fs::remove_dir_all(&dir);
        (result, saved)
    }

    #[tokio::test]
    async fn a_halt_the_strategy_requested_in_a_failed_step_still_latches_and_exits_42() {
        let (result, saved) = run_exit_sequence(
            "m3",
            Some("hip3_cross_dex: flatten of pair NVDA:io|xyz failed 5 times"),
            None,
            false,
            Some(anyhow::anyhow!("poll_outcomes failed")),
        )
        .await;
        let err = result.unwrap_err();
        assert!(err.downcast_ref::<crate::RiskHaltExit>().is_some(), "{err:#}");
        assert!(saved.halted, "the halt is persisted for the next restart");
        assert!(
            saved.halt_reason.as_deref().unwrap().contains("flatten of pair NVDA:io|xyz"),
            "{saved:?}"
        );
    }

    #[tokio::test]
    async fn a_failed_shutdown_cancel_exits_42_and_never_replaces_the_root_cause() {
        // Graceful stop, nothing halted: the failed cancel alone must halt the run.
        let (result, saved) = run_exit_sequence("h2-clean", None, None, true, None).await;
        let err = result.unwrap_err();
        assert!(err.downcast_ref::<crate::RiskHaltExit>().is_some(), "{err:#}");
        assert!(
            saved.halt_reason.as_deref().unwrap().contains("shutdown cancel"),
            "{saved:?}"
        );

        // Already halted on the loss cap: the cancel failure must not overwrite that reason.
        let root = "gate 8 (daily loss): daily realized loss $36.00 >= max $35.00";
        let (result, saved) = run_exit_sequence("h2-halted", None, Some(root), true, None).await;
        assert!(result.unwrap_err().downcast_ref::<crate::RiskHaltExit>().is_some());
        assert_eq!(saved.halt_reason.as_deref(), Some(root));
    }
}
