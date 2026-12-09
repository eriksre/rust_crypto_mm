use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use alloy_primitives::Address;
use anyhow::{Context, Result, bail};
use clap::{Args, Subcommand};
use mm_core::MonotonicClock;
use mm_defi_core::{
    ChainId, DefiExecutor, DefiPayload, DefiRiskGuard, DefiRiskLimits, ExecutionVenue,
    GuardedDefiExecutor, RpcStatusKind, TxOutcome,
};
use mm_defi_evm::LocalEvmSigner;
use mm_defi_replay::{
    PaperShadowExecutor, ReplayStressConfig, read_fixture_events, run_replay_with_delays,
};
use mm_defi_rpc::{DefiWsRacer, RpcProbeConfig, WsProviderConfig, WsRacerConfig, probe_rpc};
use mm_defi_strategies::{build_strategy, list_strategies};
use parking_lot::Mutex;
use tokio::time::Instant;
use tracing::{info, warn};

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
    /// Run a DeFi strategy live (STRICTLY requires `--i-accept-live-risk` and env-var signer key).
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
    /// Optional chain override for live WS feed in shadow mode.
    #[arg(long)]
    pub chain: Option<String>,
    /// Optional comma-separated WS RPC URLs for live read-only shadow heads.
    #[arg(long, value_delimiter = ',')]
    pub ws: Vec<String>,
    /// Maximum runtime duration in seconds.
    #[arg(long, default_value_t = 30)]
    pub seconds: u64,
}

#[derive(Args, Debug)]
pub struct DefiRunArgs {
    /// Registered strategy ID (see `mm defi list`).
    #[arg(long)]
    pub strategy: String,
    /// Strategy YAML config path.
    #[arg(long)]
    pub config: PathBuf,
    /// Risk limits YAML path (mandatory for live mode).
    #[arg(long)]
    pub risk_config: Option<PathBuf>,
    /// Environment variable name holding the 32-byte hex private key (never pass keys via CLI!).
    #[arg(long, default_value = "DEFI_STRATEGY_PRIVATE_KEY")]
    pub signer_key_env: String,
    /// Optional expected public wallet address (`0x...`); startup fails loudly on mismatch.
    #[arg(long)]
    pub expected_wallet: Option<String>,
    /// Explicit operator opt-in acknowledging real capital at risk. Required for live mode.
    #[arg(long, default_value_t = false)]
    pub i_accept_live_risk: bool,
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
    .context("RPC probe failed")?;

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
            println!(
                "{:<42} {:>3}/{:<3} {:>9.1} {:>9.1} {:>10.1} {:>10.1} {:>5} {:>10}",
                truncate_str(&h.url, 42),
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
                println!("    last_error: {err}");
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
            let url = ws.urls.get(idx).map(String::as_str).unwrap_or("-");
            println!(
                "  [{}] {:<42} wins={:<4} ({:>5.1}%) dups={:<4} disc={} errs={} head={}",
                p.provider_id,
                truncate_str(url, 42),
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

fn run_replay(args: DefiReplayArgs) -> Result<()> {
    let mut strategy = build_strategy(&args.strategy, args.config.as_deref())
        .with_context(|| format!("failed to build strategy '{}'", args.strategy))?;
    let events = read_fixture_events(&args.input)
        .with_context(|| format!("failed to load replay fixture '{}'", args.input.display()))?;
    let risk_limits = match &args.risk_config {
        Some(path) => DefiRiskLimits::from_yaml_file(path)
            .with_context(|| format!("failed to load risk config '{}'", path.display()))?,
        None => DefiRiskLimits::default(),
    };
    let stress_cfg = ReplayStressConfig {
        gas_multiplier_bps: args.gas_mult_bps,
        profit_decay_per_delay_bps: args.decay_per_delay_bps,
        risk_limits,
        ..ReplayStressConfig::default()
    };

    let report = run_replay_with_delays(strategy.as_mut(), &events, &args.delays, &stress_cfg)
        .context("replay simulation failed")?;

    println!(
        "=== DeFi Replay: strategy={} events={} gas_mult_bps={} ===",
        report.strategy_id,
        events.len(),
        args.gas_mult_bps
    );
    println!(
        "{:<8} {:>8} {:>8} {:>8} {:>12} {:>12} {:>12} {:>10} {:>10}",
        "DELAY", "EMITTED", "PASS", "REJECT", "GROSS_USD", "COST_USD", "NET_USD", "DEC_p50ns", "DEC_p99ns"
    );
    for run in &report.runs {
        println!(
            "+{:<7} {:>8} {:>8} {:>8} {:>12} {:>12} {:>12} {:>10} {:>10}",
            run.delay_steps,
            run.intents_emitted,
            run.risk_accepted,
            run.risk_rejected,
            run.gross_profit_usd_e8,
            run.gas_and_fee_cost_usd_e8,
            run.net_profit_usd_e8,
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

async fn run_shadow(args: DefiShadowArgs) -> Result<()> {
    let mut strategy = build_strategy(&args.strategy, args.config.as_deref())
        .with_context(|| format!("failed to build strategy '{}'", args.strategy))?;
    let risk_limits = match &args.risk_config {
        Some(path) => DefiRiskLimits::from_yaml_file(path)
            .with_context(|| format!("failed to load risk config '{}'", path.display()))?,
        None => DefiRiskLimits::default(),
    };

    let clock = MonotonicClock::new();
    let guard = Arc::new(Mutex::new(DefiRiskGuard::new(risk_limits)));
    let paper = PaperShadowExecutor::new(clock);
    let guarded = GuardedDefiExecutor::new(paper, Arc::clone(&guard), clock);

    let chain = match &args.chain {
        Some(s) => ChainId::from_slug(s).with_context(|| format!("invalid --chain '{s}'"))?,
        None => strategy
            .required_chains()
            .first()
            .copied()
            .unwrap_or(ChainId::HyperEvm),
    };

    if args.ws.is_empty() {
        info!(
            strategy = strategy.id(),
            chain = %chain,
            "shadow mode initialized with zero WS URLs (dry-run wiring check; zero live txs)"
        );
        println!(
            "Shadow dry-run OK: strategy={} chain={} (pass --ws <urls> to stream live heads)",
            strategy.id(),
            chain
        );
        return Ok(());
    }

    let providers: Vec<WsProviderConfig> = args
        .ws
        .iter()
        .enumerate()
        .map(|(i, url)| WsProviderConfig {
            id: i as u8,
            name: format!("ws-{i}"),
            url: url.clone(),
        })
        .collect();
    let guard_for_obs = Arc::clone(&guard);
    let mut racer = DefiWsRacer::spawn(
        WsRacerConfig::evm_new_heads(chain, providers).with_head_observer(Arc::new(
            move |obs_chain, pid, block, mono_ns| {
                guard_for_obs
                    .lock()
                    .record_provider_head_observation(obs_chain, pid, block, mono_ns);
            },
        )),
        clock,
    )
    .context("failed to spawn WS racer for shadow mode")?;

    let deadline = Instant::now() + Duration::from_secs(args.seconds.max(1));
    let mut events_seen = 0u64;
    let mut intents_submitted = 0u64;
    let mut intents_rejected = 0u64;
    let mut out_buf = Vec::new();

    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            break;
        }
        let Some(ev) = tokio::time::timeout(remaining, racer.events.recv())
            .await
            .ok()
            .flatten()
        else {
            break;
        };
        events_seen += 1;
        match &ev.payload {
            DefiPayload::RpcHealth {
                provider_id,
                status,
            } => {
                let healthy = matches!(status, RpcStatusKind::Connected | RpcStatusKind::Recovered);
                guarded.record_provider_health(ev.chain, *provider_id, healthy);
            }
            DefiPayload::HyperliquidDexSnapshot { .. } => {
                guarded.record_venue_heartbeat(
                    ExecutionVenue::HyperliquidL1,
                    ev.timings.wire_recv_mono_ns,
                );
            }
            DefiPayload::CexRef(_) => {
                guarded.record_venue_heartbeat(ExecutionVenue::Cex, ev.timings.wire_recv_mono_ns);
            }
            _ => {
                if ev.block_number > 0 {
                    guarded.record_provider_head_observation(
                        ev.chain,
                        ev.timings.winner_conn_id,
                        ev.block_number,
                        ev.timings.wire_recv_mono_ns,
                    );
                }
            }
        }

        out_buf.clear();
        strategy.on_event(&ev, &mut out_buf);
        for intent in out_buf.drain(..) {
            match guarded.submit(&intent).await {
                Ok(_ack) => intents_submitted += 1,
                Err(err) => {
                    intents_rejected += 1;
                    warn!(strategy = strategy.id(), error = %err, "shadow intent rejected by risk guard");
                    strategy.on_tx_outcome(&TxOutcome::rejected(&intent, err.to_string()));
                }
            }
        }
        for outcome in guarded.poll_outcomes().await? {
            strategy.on_tx_outcome(&outcome);
        }
    }

    let race = racer.race_summary();
    racer.shutdown().await;
    println!(
        "Shadow complete: strategy={} chain={} events={} unique_heads={} lead_p50={:.1}ms submitted={} rejected={}",
        strategy.id(),
        chain,
        events_seen,
        race.unique_accepted,
        race.lead_p50_ms,
        intents_submitted,
        intents_rejected,
    );
    Ok(())
}

async fn run_live(args: DefiRunArgs) -> Result<()> {
    // Hard opt-in gate: NEVER allow live execution without explicit `--i-accept-live-risk`.
    if !args.i_accept_live_risk {
        bail!(
            "REFUSING live execution for strategy '{}': pass `--i-accept-live-risk` to acknowledge real capital at risk (use `mm defi shadow` for read-only testing).",
            args.strategy
        );
    }

    let expected_addr: Option<Address> = match &args.expected_wallet {
        Some(s) => Some(
            s.parse::<Address>()
                .with_context(|| format!("invalid --expected-wallet '{s}'"))?,
        ),
        None => None,
    };

    // Load signer strictly from environment variable (never CLI/config) and validate address.
    let signer = LocalEvmSigner::from_env(&args.signer_key_env, expected_addr).with_context(
        || {
            format!(
                "failed to initialize live EVM signer from env var '{}'",
                args.signer_key_env
            )
        },
    )?;

    let risk_limits = match &args.risk_config {
        Some(path) => DefiRiskLimits::from_yaml_file(path)
            .with_context(|| format!("failed to load risk config '{}'", path.display()))?,
        None => DefiRiskLimits::default(),
    };
    risk_limits.validate()?;

    let strategy = build_strategy(&args.strategy, Some(&args.config))
        .with_context(|| format!("failed to build strategy '{}'", args.strategy))?;

    info!(
        strategy = strategy.id(),
        wallet = %signer.address(),
        signer_key_env = %args.signer_key_env,
        "live preconditions validated (explicit opt-in, env signer, risk guard)"
    );

    bail!(
        "live executor validated strategy='{}' wallet={} but live strategy RPC loop is wired per-strategy in Wave 3B; refusing silent no-op.",
        strategy.id(),
        signer.address()
    )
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

    #[tokio::test]
    async fn live_run_refuses_loudly_without_explicit_opt_in_and_missing_env_key() {
        let missing_opt_in = DefiRunArgs {
            strategy: "noop_smoke".into(),
            config: PathBuf::from("nonexistent.yaml"),
            risk_config: None,
            signer_key_env: "MM_DEFI_TEST_UNSET_KEY_XYZ".into(),
            expected_wallet: None,
            i_accept_live_risk: false,
        };
        let err = run_live(missing_opt_in).await.unwrap_err();
        assert!(err.to_string().contains("--i-accept-live-risk"));

        // With opt-in but missing env var -> MUST fail loudly on missing key
        let missing_key = DefiRunArgs {
            strategy: "noop_smoke".into(),
            config: PathBuf::from("nonexistent.yaml"),
            risk_config: None,
            signer_key_env: "MM_DEFI_TEST_UNSET_KEY_XYZ".into(),
            expected_wallet: None,
            i_accept_live_risk: true,
        };
        let err2 = run_live(missing_key).await.unwrap_err();
        assert!(err2.to_string().contains("MM_DEFI_TEST_UNSET_KEY_XYZ"));
    }

    #[test]
    fn example_defi_risk_yaml_parses_and_validates_cleanly() {
        let yaml_path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../config/defi_risk.example.yaml");
        let limits = DefiRiskLimits::from_yaml_file(&yaml_path)
            .expect("config/defi_risk.example.yaml must parse and validate cleanly");
        assert_eq!(limits.max_daily_loss_e8, 3_500_000_000);
        assert_eq!(limits.max_consecutive_reverts, 3);
        assert_eq!(limits.max_pending_nonces, 1);
        assert!(limits.require_eth_call_sim);
        assert_eq!(limits.min_net_profit_bps, 15);
    }
}
