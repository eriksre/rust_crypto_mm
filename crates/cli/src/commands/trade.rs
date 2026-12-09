//! `mm trade`: the fail-closed, `$35`-capped live canary runner.
//!
//! Wires the Wave 2D safety pieces end to end. Startup runs in this order, and every step fails
//! loudly before the next one can touch the venue:
//! 1. **Operator gate.** Live trading needs BOTH `--i-accept-live-trading` and
//!    `MM_LIVE_TRADING_APPROVED=1`. Every run needs an experiment id, a loss cap within `$30..=$40`
//!    and a risk config whose session loss limit is not looser than that cap. `--dry-run` runs
//!    the same loop against [`PaperGateway`] and never sends a live order.
//! 2. **Halted pre-flight.** An experiment whose state file is already HALTED exits
//!    [`RISK_HALT_EXIT_CODE`] before any credential is loaded or connection opened.
//! 3. **Venue.** Lighter or Gate gateway (or paper), market metadata, nonces, private WS.
//! 4. **Latch.** The venue's equity becomes the experiment's baseline on its first run. The state
//!    file is locked (another engine already running the experiment exits 42) and attached to
//!    [`RiskGuardedGateway`] (a halted experiment exits 42).
//! 5. **Reconciliation.** Orders left resting on the market are cancelled and must read back as
//!    zero; the venue position seeds the guard's ledger.
//! 6. **Loop.** Market data drives the guard and the strategy, and every order goes through
//!    [`RiskGuardedGateway`]. Every second: dead-man's switch and execution reports. Every 5s:
//!    the exchange-authoritative equity check against the persistent latch. Any halt cancels all
//!    orders, logs a halt summary and exits 42 so `RestartPreventExitStatus=42` keeps the engine
//!    down.

use std::fs;
use std::future::Future;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use async_trait::async_trait;
use clap::{Args, ValueEnum};
use mm_core::{
    CancelRequest, ExecutionGateway, ExecutionReport, Fill, GatewayError, MarketEvent,
    MonotonicClock, NormalizedEvent, OrderAck, OrderIntent, OrderStatus, Price, Qty, RiskGuard,
    Strategy, SymbolId, SymbolRegistry, VenueId, parse_fixed_e8,
};
use mm_execution::{
    GateConfig, GateCredentials, GateExecutionGateway, LighterApiKey, LighterConfig,
    LighterExecutionGateway, LighterMarketMeta, LighterNativeSigner, LighterSigner, PaperGateway,
    RiskGuardedGateway, resolve_signer_library_path, symbol_to_gate_contract,
};
use mm_ingest::{MultiConnRacer, RacerConfig};
use mm_replay::{build_strategy, is_cancel_intent};
use mm_risk::{
    ExperimentLatchConfig, ExperimentLatchError, ExperimentLatchStatus, ExperimentRiskLatch,
    ExperimentRiskState, HardRiskGuard, MAX_EXPERIMENT_LOSS_CAP_E8, MIN_EXPERIMENT_LOSS_CAP_E8,
    PositionLedger, RISK_HALT_EXIT_CODE, RiskLimits,
};
use parking_lot::Mutex;
use tokio::sync::mpsc;
use tracing::{error, info, warn};

use crate::RiskHaltExit;
use crate::commands::replay::{InstrumentArgs, StrategyArg};
use crate::common::{
    PinWsArgs, adapters_for_venues, build_symbol_registry, fmt_e8, resolve_venues, shutdown_signal,
    validate_conns,
};

/// Environment variable the operator sets to exactly `1` on the host after signing off live
/// trading. Required together with `--i-accept-live-trading`.
pub const LIVE_APPROVAL_ENV: &str = "MM_LIVE_TRADING_APPROVED";
/// Private key of the Lighter maker/cancel API key.
const LIGHTER_PRIVATE_KEY_ENV: &str = "LIGHTER_API_PRIVATE_KEY";
/// Private key of the optional dedicated Lighter taker API key.
const LIGHTER_TAKER_PRIVATE_KEY_ENV: &str = "LIGHTER_TAKER_API_PRIVATE_KEY";
/// The latch's experiment id rule, checked here too because the id names the state file.
const MAX_EXPERIMENT_ID_LEN: usize = 96;

#[derive(ValueEnum, Debug, Clone, Copy, PartialEq, Eq)]
pub enum TradeVenueArg {
    Lighter,
    Gate,
}

impl TradeVenueArg {
    const fn venue_id(self) -> VenueId {
        match self {
            Self::Lighter => VenueId::Lighter,
            Self::Gate => VenueId::GateFutures,
        }
    }
}

#[derive(Args, Debug)]
pub struct TradeArgs {
    /// Venue to trade on.
    #[arg(long, value_enum)]
    pub venue: TradeVenueArg,

    /// Canonical symbol to trade (e.g. `NET-USDC`). Lighter resolves its perp by base asset.
    #[arg(long)]
    pub symbol: String,

    /// Market-data feed venues or presets driving the strategy (the traded venue is always added).
    #[arg(long, value_delimiter = ',', required = true)]
    pub feeds: Vec<String>,

    /// Strategy generating the orders.
    #[arg(long, value_enum, default_value_t = StrategyArg::LeadLagMaker)]
    pub strategy: StrategyArg,

    /// Operator-signed experiment id (`[A-Za-z0-9._-]`, max 96 bytes). Names the loss-cap state
    /// file; a halted experiment can only trade again under a new id.
    #[arg(long)]
    pub experiment_id: String,

    /// Risk limits YAML (`mm_risk::RiskLimits`). Its `max_daily_loss_e8` must not exceed the cap.
    #[arg(long)]
    pub risk_config: PathBuf,

    /// Cumulative experiment loss cap in USD across restarts (`30..=40`).
    #[arg(long, default_value = "35")]
    pub max_loss_usd: String,

    /// Existing directory holding `exp_<id>.risk.json` (`mm-engine` owns it on hosts).
    #[arg(long, default_value = "/var/lib/mm/state")]
    pub state_dir: PathBuf,

    /// Acknowledge that real capital is at risk. Live trading ALSO requires
    /// `MM_LIVE_TRADING_APPROVED=1` in the environment.
    #[arg(long, conflicts_with = "dry_run")]
    pub i_accept_live_trading: bool,

    /// Run the exact runner on live feeds with simulated paper fills: zero live orders. Uses its
    /// own state file (`exp_<id>.dryrun.risk.json`) and only reads the live one.
    #[arg(long)]
    pub dry_run: bool,

    /// Starting simulated account equity in USD for `--dry-run`.
    #[arg(long, default_value = "1000", requires = "dry_run")]
    pub paper_equity_usd: String,

    /// Independent WS connections raced per feed venue (`1..=4`).
    #[arg(long, default_value_t = 2)]
    pub conns: u8,

    /// Seconds to run (`0` = until SIGINT / SIGTERM).
    #[arg(long, default_value_t = 0)]
    pub seconds: u64,

    #[command(flatten)]
    pub instrument: InstrumentArgs,

    #[command(flatten)]
    pub lighter: LighterTradeArgs,

    #[command(flatten)]
    pub pin_ws: PinWsArgs,
}

/// Lighter account settings for live `--venue lighter`. Private keys come only from the
/// environment (`LIGHTER_API_PRIVATE_KEY`, `LIGHTER_TAKER_API_PRIVATE_KEY`), never from flags.
#[derive(Args, Debug)]
pub struct LighterTradeArgs {
    /// Lighter account index.
    #[arg(long, env = "LIGHTER_ACCOUNT_INDEX")]
    pub lighter_account_index: Option<i64>,

    /// API key index signing maker orders, cancels and auth tokens.
    #[arg(long, env = "LIGHTER_API_KEY_INDEX")]
    pub lighter_api_key_index: Option<i32>,

    /// Dedicated API key index for IOC taker orders, so they never queue ahead of the maker key's
    /// cancels. Without it IOC orders sign with the maker key (logged as a warning).
    #[arg(long, env = "LIGHTER_TAKER_API_KEY_INDEX")]
    pub lighter_taker_api_key_index: Option<i32>,

    /// Directory with the native Lighter signer libraries (`signer-*.so` / `.dylib`).
    #[arg(long, default_value = "libs/lighter")]
    pub lighter_libs_dir: PathBuf,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RunMode {
    Live,
    DryRun,
}

/// Operator inputs, validated before any credential, connection or state write.
#[derive(Debug, Clone)]
struct CanaryPlan {
    mode: RunMode,
    venue: VenueId,
    experiment_id: String,
    max_loss_e8: i64,
    risk_limits: RiskLimits,
    /// Latch file this run reads and writes.
    state_path: PathBuf,
    /// The experiment's live latch file. A dry run only reads it, in the halted pre-flight.
    live_state_path: PathBuf,
}

impl CanaryPlan {
    /// `live_approval` is the value of [`LIVE_APPROVAL_ENV`], if set.
    fn from_args(args: &TradeArgs, live_approval: Option<&str>) -> Result<Self> {
        let mode = if args.dry_run {
            RunMode::DryRun
        } else {
            check_live_sign_off(args.i_accept_live_trading, live_approval)?;
            RunMode::Live
        };
        let experiment_id = validate_experiment_id(&args.experiment_id)?;
        let max_loss_e8 = parse_loss_cap(&args.max_loss_usd)?;
        let risk_limits = RiskLimits::from_yaml_file(&args.risk_config).with_context(|| {
            format!(
                "failed to load --risk-config {}",
                args.risk_config.display()
            )
        })?;
        if risk_limits.max_daily_loss_e8 > max_loss_e8 {
            bail!(
                "--risk-config {} sets max_daily_loss_e8 {} (${}), looser than the experiment cap ${}; lower it to <= {max_loss_e8}",
                args.risk_config.display(),
                risk_limits.max_daily_loss_e8,
                fmt_e8(risk_limits.max_daily_loss_e8.into()),
                fmt_e8(max_loss_e8.into())
            );
        }
        if !args.state_dir.is_dir() {
            bail!(
                "--state-dir {} is not an existing directory (it holds the persistent loss-cap latch)",
                args.state_dir.display()
            );
        }
        let live_state_path = args
            .state_dir
            .join(format!("exp_{experiment_id}.risk.json"));
        let state_path = match mode {
            RunMode::Live => live_state_path.clone(),
            RunMode::DryRun => args
                .state_dir
                .join(format!("exp_{experiment_id}.dryrun.risk.json")),
        };
        Ok(Self {
            mode,
            venue: args.venue.venue_id(),
            experiment_id,
            max_loss_e8,
            risk_limits,
            state_path,
            live_state_path,
        })
    }
}

/// Live trading needs both the flag and the host-level env approval, so neither a stray flag in
/// a unit file nor a leftover env var alone can start it.
fn check_live_sign_off(accepted: bool, approval: Option<&str>) -> Result<()> {
    if accepted && approval == Some("1") {
        return Ok(());
    }
    bail!(
        "REFUSING live trading: it requires BOTH --i-accept-live-trading (given: {accepted}) AND {LIVE_APPROVAL_ENV}=1 in the environment (found: {approval:?}), set only after the operator's explicit sign-off; use --dry-run to exercise the runner with zero live orders"
    )
}

fn validate_experiment_id(raw: &str) -> Result<String> {
    let valid = !raw.is_empty()
        && raw.len() <= MAX_EXPERIMENT_ID_LEN
        && raw
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
    if !valid {
        bail!(
            "--experiment-id {raw:?} must be 1..={MAX_EXPERIMENT_ID_LEN} bytes of [A-Za-z0-9._-]"
        );
    }
    Ok(raw.to_string())
}

fn parse_loss_cap(raw: &str) -> Result<i64> {
    let cap = parse_fixed_e8(raw.trim().as_bytes())
        .with_context(|| format!("--max-loss-usd '{raw}' is not a decimal number"))?;
    if !(MIN_EXPERIMENT_LOSS_CAP_E8..=MAX_EXPERIMENT_LOSS_CAP_E8).contains(&cap) {
        bail!(
            "--max-loss-usd {raw} is outside the canary range ${}..=${} (operator hard cap per experiment)",
            fmt_e8(MIN_EXPERIMENT_LOSS_CAP_E8.into()),
            fmt_e8(MAX_EXPERIMENT_LOSS_CAP_E8.into())
        );
    }
    Ok(cap)
}

/// Fast pre-flight before credentials or connections: an experiment whose state file is already
/// HALTED exits 42 right away. [`ExperimentRiskLatch::open`] (locked) stays the authoritative gate.
fn ensure_not_already_halted(path: &Path) -> Result<()> {
    let bytes = match fs::read(path) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
        Err(err) => {
            return Err(err)
                .with_context(|| format!("failed to read experiment state {}", path.display()));
        }
    };
    let state: ExperimentRiskState = serde_json::from_slice(&bytes)
        .with_context(|| format!("experiment state {} is corrupt", path.display()))?;
    if state.halted {
        let reason = format!(
            "experiment '{}' is already HALTED ({}); start a new signed-off experiment id",
            state.experiment_id,
            state.halt_reason.as_deref().unwrap_or("no reason recorded")
        );
        error!(state_path = %path.display(), reason = %reason, "refusing to start a halted experiment");
        return Err(RiskHaltExit { reason }.into());
    }
    Ok(())
}

// ============================================================================
// Venues
// ============================================================================

/// Signed venue position on the traded market.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct VenuePosition {
    qty: Qty,
    avg_entry_price: Price,
}

/// What the canary needs from a venue beyond order entry. Implemented by the live Lighter and
/// Gate gateways and by the paper venue behind `--dry-run`.
#[async_trait]
trait CanaryVenue: Send + Sync + 'static {
    /// Order entry; wrapped by [`RiskGuardedGateway`] through [`SharedVenue`].
    fn gateway(&self) -> &dyn ExecutionGateway;
    /// Exchange-authoritative account equity in quote `1e-8` units.
    async fn fetch_equity_e8(&self) -> Result<i128, GatewayError>;
    /// Orders resting on the traded market.
    async fn open_order_count(&self) -> Result<usize, GatewayError>;
    /// Position on the traded market (zero qty when flat).
    async fn position(&self) -> Result<VenuePosition, GatewayError>;
    /// Fills the venue delivers separately from its cumulative execution reports.
    fn drain_fills(&self) -> Vec<Fill>;
    /// Live market data (paper matching); live venues ignore it.
    fn on_market_event(&self, event: &NormalizedEvent);
    /// Repairs connection-scoped state, e.g. nonces left stale by a WS reconnect.
    async fn resync(&self) -> Result<(), GatewayError>;
}

/// Lets [`RiskGuardedGateway`] own order entry while the runner keeps a handle to the venue for
/// equity polls and reconciliation.
struct SharedVenue<V>(Arc<V>);

#[async_trait]
impl<V: CanaryVenue> ExecutionGateway for SharedVenue<V> {
    async fn submit(&self, intents: &[OrderIntent]) -> Result<Vec<OrderAck>, GatewayError> {
        self.0.gateway().submit(intents).await
    }

    async fn cancel(&self, cancels: &[CancelRequest]) -> Result<(), GatewayError> {
        self.0.gateway().cancel(cancels).await
    }

    async fn cancel_all(&self, venue: VenueId, symbol: SymbolId) -> Result<(), GatewayError> {
        self.0.gateway().cancel_all(venue, symbol).await
    }

    async fn poll_reports(&self) -> Result<Vec<ExecutionReport>, GatewayError> {
        self.0.gateway().poll_reports().await
    }
}

fn parse_venue_decimal(field: &str, raw: &str) -> Result<i64, GatewayError> {
    parse_fixed_e8(raw.as_bytes())
        .ok_or_else(|| GatewayError::Internal(format!("venue {field} {raw:?} is not a decimal")))
}

struct LighterVenue {
    gw: LighterExecutionGateway,
    market: LighterMarketMeta,
}

#[async_trait]
impl CanaryVenue for LighterVenue {
    fn gateway(&self) -> &dyn ExecutionGateway {
        &self.gw
    }

    async fn fetch_equity_e8(&self) -> Result<i128, GatewayError> {
        self.gw.fetch_account_equity_e8().await
    }

    async fn open_order_count(&self) -> Result<usize, GatewayError> {
        Ok(self
            .gw
            .reconcile_active_orders(self.market.market_index)
            .await?
            .len())
    }

    async fn position(&self) -> Result<VenuePosition, GatewayError> {
        let mut traded = VenuePosition {
            qty: Qty::ZERO,
            avg_entry_price: Price::ZERO,
        };
        for pos in self.gw.reconcile_positions().await? {
            let size = parse_venue_decimal("position", &pos.position)?;
            if size < 0 || !matches!(pos.sign, -1..=1) {
                return Err(GatewayError::Internal(format!(
                    "Lighter position on market {} has invalid size {:?} / sign {}",
                    pos.market_id, pos.position, pos.sign
                )));
            }
            if pos.market_id != self.market.market_index {
                if size != 0 {
                    warn!(
                        market_id = pos.market_id,
                        symbol = %pos.symbol,
                        position = %pos.position,
                        "open Lighter position on another market; its PnL moves the account equity the loss cap watches"
                    );
                }
                continue;
            }
            traded = VenuePosition {
                qty: Qty::from_raw(size * i64::from(pos.sign)),
                avg_entry_price: Price::from_raw(parse_venue_decimal(
                    "avg_entry_price",
                    &pos.avg_entry_price,
                )?),
            };
        }
        Ok(traded)
    }

    fn drain_fills(&self) -> Vec<Fill> {
        // Lighter delivers fills only as cumulative `account_orders` execution reports.
        Vec::new()
    }

    fn on_market_event(&self, _event: &NormalizedEvent) {}

    async fn resync(&self) -> Result<(), GatewayError> {
        self.gw.reconcile_stale_nonces().await.map(|_| ())
    }
}

struct GateVenue {
    gw: GateExecutionGateway,
    contract: String,
    quanto_multiplier_e8: i64,
}

#[async_trait]
impl CanaryVenue for GateVenue {
    fn gateway(&self) -> &dyn ExecutionGateway {
        &self.gw
    }

    async fn fetch_equity_e8(&self) -> Result<i128, GatewayError> {
        self.gw.fetch_account_equity_e8().await
    }

    async fn open_order_count(&self) -> Result<usize, GatewayError> {
        Ok(self
            .gw
            .reconcile_open_orders(Some(&self.contract))
            .await?
            .len())
    }

    async fn position(&self) -> Result<VenuePosition, GatewayError> {
        let mut traded = VenuePosition {
            qty: Qty::ZERO,
            avg_entry_price: Price::ZERO,
        };
        for pos in self.gw.reconcile_positions(Some(&self.contract)).await? {
            if pos.contract != self.contract || pos.size == 0 {
                continue;
            }
            let qty_e8 = i128::from(pos.size) * i128::from(self.quanto_multiplier_e8);
            let qty_e8 = i64::try_from(qty_e8).map_err(|_| {
                GatewayError::Internal(format!(
                    "Gate position {} contracts on {} overflows the 1e-8 quantity range",
                    pos.size, pos.contract
                ))
            })?;
            traded = VenuePosition {
                qty: Qty::from_raw(qty_e8),
                avg_entry_price: Price::from_raw(parse_venue_decimal(
                    "entry_price",
                    &pos.entry_price,
                )?),
            };
        }
        Ok(traded)
    }

    fn drain_fills(&self) -> Vec<Fill> {
        self.gw.poll_fills()
    }

    fn on_market_event(&self, _event: &NormalizedEvent) {}

    async fn resync(&self) -> Result<(), GatewayError> {
        Ok(())
    }
}

/// `--dry-run` venue: [`PaperGateway`] fills against live market data, and an account equity
/// computed from its own ledger of those fills (independent of the risk guard's), marked at the
/// latest BBO mid.
struct PaperVenue {
    paper: PaperGateway,
    venue: VenueId,
    symbol: SymbolId,
    start_equity_e8: i128,
    ledger: Mutex<PositionLedger>,
}

#[async_trait]
impl CanaryVenue for PaperVenue {
    fn gateway(&self) -> &dyn ExecutionGateway {
        &self.paper
    }

    async fn fetch_equity_e8(&self) -> Result<i128, GatewayError> {
        Ok(self
            .start_equity_e8
            .saturating_add(self.ledger.lock().total_net_pnl_e8()))
    }

    async fn open_order_count(&self) -> Result<usize, GatewayError> {
        Ok(self.paper.open_order_count())
    }

    async fn position(&self) -> Result<VenuePosition, GatewayError> {
        let ledger = self.ledger.lock();
        let pos = ledger.position(self.venue, self.symbol);
        Ok(VenuePosition {
            qty: pos.map_or(Qty::ZERO, |p| p.qty()),
            avg_entry_price: pos.map_or(Price::ZERO, |p| p.avg_entry_price()),
        })
    }

    fn drain_fills(&self) -> Vec<Fill> {
        let fills = self.paper.poll_fills();
        let mut ledger = self.ledger.lock();
        for fill in &fills {
            ledger.apply_fill(fill);
        }
        fills
    }

    fn on_market_event(&self, event: &NormalizedEvent) {
        self.paper.on_market_event(event);
        if event.venue == self.venue
            && event.symbol == self.symbol
            && let MarketEvent::Bbo { bid_px, ask_px, .. } = event.payload
            && bid_px > 0
            && ask_px >= bid_px
        {
            let mid = ((i128::from(bid_px) + i128::from(ask_px)) / 2) as i64;
            self.ledger
                .lock()
                .update_mark_price(self.venue, self.symbol, Price::from_raw(mid));
        }
    }

    async fn resync(&self) -> Result<(), GatewayError> {
        Ok(())
    }
}

fn required_env(name: &str) -> Result<String> {
    match std::env::var(name) {
        Ok(value) if !value.trim().is_empty() => Ok(value),
        _ => bail!("missing required environment variable {name}"),
    }
}

/// Loads the Lighter signer key(s) on one FFI thread, resolves the market by base asset, syncs
/// every key's nonce and connects the private WS.
async fn connect_lighter(
    args: &LighterTradeArgs,
    registry: &SymbolRegistry,
    symbol: SymbolId,
    clock: MonotonicClock,
) -> Result<LighterVenue> {
    let account_index = args
        .lighter_account_index
        .context("live --venue lighter needs --lighter-account-index (or LIGHTER_ACCOUNT_INDEX)")?;
    let api_key_index = args
        .lighter_api_key_index
        .context("live --venue lighter needs --lighter-api-key-index (or LIGHTER_API_KEY_INDEX)")?;
    let mut keys = vec![LighterApiKey {
        api_key_index,
        private_key_hex: required_env(LIGHTER_PRIVATE_KEY_ENV)?,
    }];
    let taker_key = std::env::var(LIGHTER_TAKER_PRIVATE_KEY_ENV)
        .ok()
        .filter(|k| !k.trim().is_empty());
    match (args.lighter_taker_api_key_index, taker_key) {
        (Some(taker_index), Some(private_key_hex)) => keys.push(LighterApiKey {
            api_key_index: taker_index,
            private_key_hex,
        }),
        (None, None) => warn!(
            api_key_index,
            "no dedicated Lighter taker key: IOC orders sign with the maker key and queue (~140 ms) ahead of its cancels"
        ),
        (Some(_), None) => bail!(
            "--lighter-taker-api-key-index is set but {LIGHTER_TAKER_PRIVATE_KEY_ENV} is missing"
        ),
        (None, Some(_)) => bail!(
            "{LIGHTER_TAKER_PRIVATE_KEY_ENV} is set but --lighter-taker-api-key-index is missing"
        ),
    }
    let config = LighterConfig {
        account_index,
        api_key_index,
        taker_api_key_index: args.lighter_taker_api_key_index,
        ..LighterConfig::default()
    };
    let library = resolve_signer_library_path(&args.lighter_libs_dir)?;
    let (base_url, chain_id) = (config.rest_base_url.clone(), config.chain_id);
    // dlopen + CheckClient (a network call) block: keep them off the Tokio workers.
    let signers = tokio::task::spawn_blocking(move || {
        LighterNativeSigner::load_keys(library, base_url, chain_id, account_index, keys)
    })
    .await
    .context("Lighter signer loader task failed")??;
    let mut signers = signers
        .into_iter()
        .map(|s| Arc::new(s) as Arc<dyn LighterSigner>);
    let maker = signers
        .next()
        .context("Lighter signer loader returned no signer")?;
    let gw = LighterExecutionGateway::new(config, maker, signers.next(), clock)?;

    let base = registry
        .split_base_quote(symbol)
        .map(|(base, _)| base.to_ascii_uppercase())
        .context("traded symbol missing from the registry")?;
    let matching: Vec<LighterMarketMeta> = gw
        .fetch_market_details()
        .await?
        .into_iter()
        .filter(|(name, _)| name.eq_ignore_ascii_case(&base))
        .map(|(_, meta)| meta)
        .collect();
    let [market] = matching.as_slice() else {
        bail!(
            "Lighter lists {} perp markets for base {base}; expected exactly 1",
            matching.len()
        );
    };
    gw.register_market(symbol, *market);
    gw.reconcile_stale_nonces().await?;
    gw.connect().await?;
    info!(
        venue = "lighter",
        account_index,
        api_key_index,
        taker_api_key_index = ?args.lighter_taker_api_key_index,
        market_index = market.market_index,
        "Lighter live gateway connected"
    );
    Ok(LighterVenue {
        gw,
        market: *market,
    })
}

/// Loads Gate credentials from the environment, fetches the contract size and connects the
/// private WS.
async fn connect_gate(
    registry: &SymbolRegistry,
    symbol: SymbolId,
    clock: MonotonicClock,
) -> Result<GateVenue> {
    let credentials = GateCredentials::from_env()?;
    let contract = symbol_to_gate_contract(registry, symbol)?;
    let gw =
        GateExecutionGateway::new(GateConfig::default(), credentials, registry.clone(), clock)?;
    let meta = gw.fetch_contract_meta(&contract).await?;
    gw.register_contract_meta(symbol, meta.quanto_multiplier_e8);
    gw.connect().await?;
    info!(venue = "gate", contract = %contract, "Gate live gateway connected");
    Ok(GateVenue {
        gw,
        contract,
        quanto_multiplier_e8: meta.quanto_multiplier_e8,
    })
}

// ============================================================================
// Startup
// ============================================================================

/// Loop intervals and deadlines (shortened in tests).
#[derive(Debug, Clone, Copy)]
struct CanaryTimings {
    /// Exchange-authoritative equity check.
    equity_poll: Duration,
    /// A venue equity read failing for longer than this halts: the cap can no longer be verified.
    equity_stale_after: Duration,
    /// Dead-man's switch, execution reports, pending kill-switch cancels.
    risk_tick: Duration,
    /// How long a halt keeps retrying an unconfirmed `cancel_all` before exiting anyway.
    halt_cancel_deadline: Duration,
    /// Spacing of `cancel_all` attempts (startup orphans, shutdown, halt retries).
    cancel_retry_delay: Duration,
    /// `cancel_all` attempts for startup orphans and graceful shutdown.
    cancel_attempts: u32,
}

const PRODUCTION_TIMINGS: CanaryTimings = CanaryTimings {
    equity_poll: Duration::from_secs(5),
    equity_stale_after: Duration::from_secs(30),
    risk_tick: Duration::from_secs(1),
    halt_cancel_deadline: Duration::from_secs(15),
    cancel_retry_delay: Duration::from_secs(1),
    cancel_attempts: 5,
};

/// A started canary: venue connected, experiment latch locked and attached, market reconciled.
struct Canary<V: CanaryVenue> {
    venue: Arc<V>,
    guarded: RiskGuardedGateway<SharedVenue<V>, HardRiskGuard>,
    guard: Arc<Mutex<HardRiskGuard>>,
    venue_id: VenueId,
    symbol: SymbolId,
    experiment_id: String,
    max_loss_e8: i64,
    state_path: PathBuf,
    clock: MonotonicClock,
    started: Instant,
}

/// Opens (locks) the experiment latch off the Tokio workers. Another engine holding the lock
/// exits 42 like a halt: systemd must not keep restarting a second engine next to it.
async fn open_latch(plan: &CanaryPlan, start_equity_e8: i128) -> Result<ExperimentRiskLatch> {
    let cfg = ExperimentLatchConfig {
        state_path: plan.state_path.clone(),
        experiment_id: plan.experiment_id.clone(),
        max_experiment_loss_e8: plan.max_loss_e8,
        start_equity_e8,
    };
    match tokio::task::spawn_blocking(move || ExperimentRiskLatch::open(cfg))
        .await
        .context("experiment latch task failed")?
    {
        Ok(latch) => Ok(latch),
        Err(ExperimentLatchError::Locked { lock_path }) => Err(RiskHaltExit {
            reason: format!(
                "experiment '{}' is locked by another running engine ({lock_path})",
                plan.experiment_id
            ),
        }
        .into()),
        Err(err) => Err(anyhow!(err).context("failed to open the experiment loss-cap latch")),
    }
}

async fn start_canary<V: CanaryVenue>(
    venue: Arc<V>,
    plan: &CanaryPlan,
    symbol: SymbolId,
    clock: MonotonicClock,
    timings: &CanaryTimings,
) -> Result<Canary<V>> {
    let start_equity_e8 = venue
        .fetch_equity_e8()
        .await
        .context("startup venue equity read failed")?;
    let latch = open_latch(plan, start_equity_e8).await?;
    let guard = Arc::new(Mutex::new(
        HardRiskGuard::try_new(plan.risk_limits.clone()).context("invalid risk limits")?,
    ));
    let guarded = match RiskGuardedGateway::with_experiment_latch(
        SharedVenue(Arc::clone(&venue)),
        Arc::clone(&guard),
        clock,
        latch,
    ) {
        Ok(guarded) => guarded,
        Err(ExperimentLatchError::Halted { reason, .. }) => {
            return Err(RiskHaltExit { reason }.into());
        }
        Err(err) => return Err(anyhow!(err).context("failed to attach the experiment latch")),
    };
    guarded.register_instrument(plan.venue, symbol);
    let canary = Canary {
        venue,
        guarded,
        guard,
        venue_id: plan.venue,
        symbol,
        experiment_id: plan.experiment_id.clone(),
        max_loss_e8: plan.max_loss_e8,
        state_path: plan.state_path.clone(),
        clock,
        started: Instant::now(),
    };

    let resting = canary
        .venue
        .open_order_count()
        .await
        .context("startup open-order reconciliation failed")?;
    if resting > 0 {
        warn!(
            resting,
            "orders from an earlier run are resting on the traded market; cancelling them before trading"
        );
        canary
            .cancel_all_confirmed(timings)
            .await
            .context("cancelling resting orders at startup failed")?;
        let left = canary
            .venue
            .open_order_count()
            .await
            .context("startup open-order re-check failed")?;
        if left > 0 {
            bail!(
                "{left} order(s) still rest on the market after cancel_all; refusing to trade next to orders the risk guard does not track"
            );
        }
    }

    let position = canary
        .venue
        .position()
        .await
        .context("startup position reconciliation failed")?;
    if !position.qty.is_zero() {
        warn!(
            qty = %position.qty,
            avg_entry_price = %position.avg_entry_price,
            "seeding the risk guard with the venue's open position"
        );
        canary.guard.lock().ledger_mut().reconcile_position(
            plan.venue,
            symbol,
            position.qty,
            position.avg_entry_price,
            Price::ZERO,
        );
    }
    info!(
        experiment_id = %plan.experiment_id,
        venue = %plan.venue,
        mode = ?plan.mode,
        start_equity = %fmt_e8(start_equity_e8),
        max_loss = %fmt_e8(plan.max_loss_e8.into()),
        state_path = %plan.state_path.display(),
        "canary started: latch attached, market reconciled"
    );
    Ok(canary)
}

// ============================================================================
// Loop
// ============================================================================

#[derive(Debug, Default, Clone, Copy)]
struct CanaryStats {
    events: u64,
    submits: u64,
    cancels: u64,
    risk_rejects: u64,
    gateway_errors: u64,
    fills: u64,
}

/// How the loop ended without a halt.
enum LoopEnd {
    Stopped(String),
    FeedEnded,
}

impl<V: CanaryVenue> Canary<V> {
    fn halt_reason(&self) -> Option<String> {
        self.guard.lock().halted_reason().map(ToString::to_string)
    }

    /// Runs until stopped (`Ok`) or halted (`Err(RiskHaltExit)`).
    async fn run(
        &self,
        strategy: &mut dyn Strategy,
        events: &mut mpsc::Receiver<NormalizedEvent>,
        stop: impl Future<Output = String>,
        timings: &CanaryTimings,
    ) -> Result<CanaryStats> {
        let mut stats = CanaryStats::default();
        self.guarded.arm_dead_mans_switch(self.clock.now_mono_ns());
        // The first equity tick fires immediately: it is the startup equity check.
        let mut equity_tick = tokio::time::interval(timings.equity_poll);
        equity_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut risk_tick = tokio::time::interval(timings.risk_tick);
        risk_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        risk_tick.tick().await;
        let mut last_equity_ok = Instant::now();
        // Equity reads (REST with retries, up to ~20s) run beside the loop so they never stall
        // market data, the strategy or the dead-man's switch. At most one is in flight.
        let (equity_tx, mut equity_rx) = mpsc::channel::<Result<i128, GatewayError>>(1);
        let mut equity_read_in_flight = false;
        let mut intents: Vec<OrderIntent> = Vec::with_capacity(16);
        tokio::pin!(stop);

        let end = loop {
            if let Some(reason) = self.halt_reason() {
                return Err(self.halt_and_exit(reason, timings, &stats).await);
            }
            tokio::select! {
                reason = &mut stop => break LoopEnd::Stopped(reason),
                _ = equity_tick.tick() => {
                    if equity_read_in_flight {
                        let detail = "the previous venue equity read is still in flight";
                        self.halt_if_equity_stale(last_equity_ok, timings, detail);
                    } else {
                        if let Err(err) = self.venue.resync().await {
                            error!(
                                error = %err,
                                "venue resync failed; affected submits stay rejected until it succeeds"
                            );
                        }
                        equity_read_in_flight = true;
                        let venue = Arc::clone(&self.venue);
                        let tx = equity_tx.clone();
                        tokio::spawn(async move {
                            // Fails only once the loop returned and no longer needs the reading.
                            let _ = tx.send(venue.fetch_equity_e8().await).await;
                        });
                    }
                }
                Some(read) = equity_rx.recv() => {
                    equity_read_in_flight = false;
                    self.on_equity_read(read, &mut last_equity_ok, timings, &stats).await;
                }
                _ = risk_tick.tick() => {
                    let now_mono_ns = self.clock.now_mono_ns();
                    if let Err(err) = self.guarded.check_dead_mans_switch(now_mono_ns).await {
                        stats.gateway_errors += 1;
                        error!(error = %err, "kill-switch cancel_all failed; retried every risk tick");
                    }
                    self.drain(strategy, &mut stats).await;
                }
                maybe_event = events.recv() => {
                    let Some(event) = maybe_event else {
                        break LoopEnd::FeedEnded;
                    };
                    stats.events += 1;
                    self.guarded.on_market_event(&event);
                    self.venue.on_market_event(&event);
                    self.drain(strategy, &mut stats).await;
                    if self.halt_reason().is_some() {
                        continue;
                    }
                    intents.clear();
                    strategy.on_event(&event, &mut intents);
                    for intent in intents.drain(..) {
                        self.route(strategy, intent, &mut stats).await;
                    }
                    self.drain(strategy, &mut stats).await;
                }
            }
        };

        let (reason, feed_ended) = match end {
            LoopEnd::Stopped(reason) => (reason, false),
            LoopEnd::FeedEnded => ("market data stream ended".to_string(), true),
        };
        self.stop(strategy, &mut stats, &reason, timings).await?;
        if let Some(halt) = self.halt_reason() {
            return Err(self.halt_and_exit(halt, timings, &stats).await);
        }
        if feed_ended {
            bail!("market data stream ended; all orders cancelled");
        }
        Ok(stats)
    }

    /// Checks a venue equity reading against the persistent latch: a breach halts the guard (and
    /// dispatches `cancel_all`) inside `check_exchange_equity`. A failed read only halts once the
    /// last good reading is older than `equity_stale_after`.
    async fn on_equity_read(
        &self,
        read: Result<i128, GatewayError>,
        last_ok: &mut Instant,
        timings: &CanaryTimings,
        stats: &CanaryStats,
    ) {
        let equity = match read {
            Ok(equity) => equity,
            Err(err) => {
                error!(error = %err, silent_ms = last_ok.elapsed().as_millis() as u64, "venue equity read failed");
                self.halt_if_equity_stale(*last_ok, timings, &err.to_string());
                return;
            }
        };
        *last_ok = Instant::now();
        match self.guarded.check_exchange_equity(equity).await {
            Ok(ExperimentLatchStatus::Trading { effective_loss_e8 }) => {
                let position = self
                    .guard
                    .lock()
                    .ledger()
                    .position(self.venue_id, self.symbol)
                    .map_or(Qty::ZERO, |p| p.qty());
                // Operator status line (stdout) on every equity check.
                println!(
                    "[canary {:>7.1}s] equity={} loss={}/{} pos={} events={} submits={} fills={} risk_rejects={} gateway_errors={}",
                    self.started.elapsed().as_secs_f64(),
                    fmt_e8(equity),
                    fmt_e8(effective_loss_e8),
                    fmt_e8(self.max_loss_e8.into()),
                    position,
                    stats.events,
                    stats.submits,
                    stats.fills,
                    stats.risk_rejects,
                    stats.gateway_errors,
                );
            }
            Ok(ExperimentLatchStatus::Halted { reason }) => {
                error!(equity = %fmt_e8(equity), reason = %reason, "experiment loss cap breached");
            }
            Err(err) => {
                error!(error = %err, "experiment latch failed; the guard failed closed");
            }
        }
    }

    /// Halts once no venue equity reading succeeded for `equity_stale_after`: the cap can no
    /// longer be verified against the exchange.
    fn halt_if_equity_stale(&self, last_ok: Instant, timings: &CanaryTimings, detail: &str) {
        let silent = last_ok.elapsed();
        if silent > timings.equity_stale_after {
            self.guard.lock().halt(format!(
                "venue equity unverifiable for {silent:?} (> {:?}): {detail}",
                timings.equity_stale_after
            ));
        }
    }

    /// Applies venue fills and reports to the guard and hands reports to the strategy.
    async fn drain(&self, strategy: &mut dyn Strategy, stats: &mut CanaryStats) {
        for fill in self.venue.drain_fills() {
            stats.fills += 1;
            info!(
                client_order_id = %fill.client_order_id,
                side = ?fill.side,
                px = %fill.price,
                qty = %fill.qty,
                maker = fill.is_maker,
                fee_e8 = fill.fee_e8,
                "fill"
            );
            self.guarded.on_fill(&fill);
        }
        match self.guarded.poll_reports().await {
            Ok(reports) => {
                for report in &reports {
                    strategy.on_execution_report(report);
                }
            }
            Err(err) => {
                stats.gateway_errors += 1;
                error!(error = %err, "execution report poll failed");
            }
        }
    }

    /// Sends one strategy intent through the risk-guarded gateway.
    async fn route(
        &self,
        strategy: &mut dyn Strategy,
        intent: OrderIntent,
        stats: &mut CanaryStats,
    ) {
        if is_cancel_intent(&intent) {
            stats.cancels += 1;
            let res = if intent.client_order_id.0 != 0 {
                self.guarded
                    .cancel(&[CancelRequest {
                        client_order_id: intent.client_order_id,
                        venue: intent.venue,
                        symbol: intent.symbol,
                    }])
                    .await
            } else {
                self.guarded.cancel_all(intent.venue, intent.symbol).await
            };
            if let Err(err) = res {
                stats.gateway_errors += 1;
                warn!(client_order_id = %intent.client_order_id, error = %err, "cancel failed");
            }
            return;
        }
        stats.submits += 1;
        if let Err(err) = self.guarded.submit(std::slice::from_ref(&intent)).await {
            if matches!(err, GatewayError::Rejected(_)) {
                stats.risk_rejects += 1;
            } else {
                stats.gateway_errors += 1;
            }
            warn!(client_order_id = %intent.client_order_id, error = %err, "order not accepted");
            // Frees the strategy's slot; the guard keeps the exposure of an unknown outcome
            // reserved until a report or cancel resolves it.
            strategy.on_execution_report(&ExecutionReport {
                client_order_id: intent.client_order_id,
                exchange_order_id: None,
                venue: intent.venue,
                symbol: intent.symbol,
                status: OrderStatus::Rejected,
                filled_qty: Qty::ZERO,
                avg_fill_price: None,
                fee_e8: 0,
                reject_reason: Some(err.to_string()),
                ts_wall_ns: self.clock.now_pair().1,
            });
        }
    }

    /// `cancel_all` on the traded market through the guard, retried until the venue confirms.
    async fn cancel_all_confirmed(&self, timings: &CanaryTimings) -> Result<(), GatewayError> {
        let mut attempt = 0;
        loop {
            attempt += 1;
            match self.guarded.cancel_all(self.venue_id, self.symbol).await {
                Ok(()) => return Ok(()),
                Err(err) if attempt >= timings.cancel_attempts => return Err(err),
                Err(err) => {
                    warn!(attempt, error = %err, "cancel_all not confirmed; retrying");
                    tokio::time::sleep(timings.cancel_retry_delay).await;
                }
            }
        }
    }

    /// Graceful stop: cancel everything, apply the last reports, and persist the final ledger and
    /// venue equity to the latch. Fails if the cancel is not confirmed, so the next start (which
    /// cancels orphans) is not skipped by a clean exit.
    async fn stop(
        &self,
        strategy: &mut dyn Strategy,
        stats: &mut CanaryStats,
        reason: &str,
        timings: &CanaryTimings,
    ) -> Result<()> {
        info!(reason, "stopping canary: cancelling all orders");
        let cancelled = self.cancel_all_confirmed(timings).await;
        self.drain(strategy, stats).await;
        match self.venue.fetch_equity_e8().await {
            Ok(equity) => {
                if let Err(err) = self.guarded.check_exchange_equity(equity).await {
                    error!(error = %err, "final experiment latch update failed");
                }
            }
            Err(err) => {
                error!(error = %err, "final venue equity read failed; latch keeps the previous reading")
            }
        }
        cancelled.map_err(|err| {
            anyhow!(
                "shutdown cancel_all was not confirmed; orders may still rest on the venue: {err}"
            )
        })
    }

    /// Halt path: cancel every order (retrying until confirmed or the deadline), log the halt
    /// summary, and return the error that makes `mm` exit [`RISK_HALT_EXIT_CODE`].
    async fn halt_and_exit(
        &self,
        reason: String,
        timings: &CanaryTimings,
        stats: &CanaryStats,
    ) -> anyhow::Error {
        if let Err(err) = self.guarded.halt_and_cancel_all(reason.clone()).await {
            error!(error = %err, "halt cancel_all failed; retrying until the deadline");
        }
        let deadline = tokio::time::Instant::now() + timings.halt_cancel_deadline;
        let confirmed = loop {
            match self
                .guarded
                .retry_pending_cancel_all(self.clock.now_mono_ns())
                .await
            {
                Ok(true) => break true,
                Ok(false) => {}
                Err(err) => error!(error = %err, "halt cancel_all retry failed"),
            }
            if tokio::time::Instant::now() >= deadline {
                break false;
            }
            tokio::time::sleep(timings.cancel_retry_delay).await;
        };
        self.log_halt_summary(&reason, confirmed, stats);
        RiskHaltExit { reason }.into()
    }

    fn log_halt_summary(&self, reason: &str, cancel_confirmed: bool, stats: &CanaryStats) {
        let pending = self.guarded.pending_cancel_all();
        let g = self.guard.lock();
        let ledger = g.ledger();
        let position = ledger
            .position(self.venue_id, self.symbol)
            .map_or(Qty::ZERO, |p| p.qty());
        error!(
            experiment_id = %self.experiment_id,
            venue = %self.venue_id,
            symbol = %self.symbol,
            reason,
            state_path = %self.state_path.display(),
            experiment_halted = self.guarded.is_experiment_halted(),
            realized_pnl = %fmt_e8(ledger.total_realized_pnl_e8()),
            fees = %fmt_e8(ledger.total_fees_e8()),
            unrealized_pnl = %fmt_e8(ledger.total_unrealized_pnl_e8()),
            position = %position,
            open_order_reservations = g.open_order_count(),
            cancel_all_confirmed = cancel_confirmed,
            pending_cancel_all = ?pending,
            events = stats.events,
            submits = stats.submits,
            fills = stats.fills,
            exit_code = RISK_HALT_EXIT_CODE,
            "CANARY HALTED: trading stopped and will not restart under this experiment id"
        );
        if !cancel_confirmed {
            error!(
                pending_cancel_all = ?pending,
                "cancel_all was NOT confirmed before exit: orders may still rest on the venue; cancel them manually now"
            );
        }
    }
}

// ============================================================================
// Command
// ============================================================================

async fn stop_signal(seconds: u64) -> String {
    if seconds == 0 {
        return shutdown_signal().await.to_string();
    }
    tokio::select! {
        sig = shutdown_signal() => sig.to_string(),
        _ = tokio::time::sleep(Duration::from_secs(seconds)) => format!("--seconds {seconds} elapsed"),
    }
}

/// Market data for the strategy: the feed venues raced through [`MultiConnRacer`].
struct FeedPlan {
    registry: Arc<SymbolRegistry>,
    canonical_symbols: Vec<String>,
    venues: Vec<VenueId>,
    racer_cfg: RacerConfig,
}

pub async fn run(args: TradeArgs) -> Result<()> {
    validate_conns(args.conns)?;
    let approval = std::env::var(LIVE_APPROVAL_ENV).ok();
    let plan = CanaryPlan::from_args(&args, approval.as_deref())?;
    ensure_not_already_halted(&plan.live_state_path)?;
    if plan.state_path != plan.live_state_path {
        ensure_not_already_halted(&plan.state_path)?;
    }

    let instrument = args.instrument.to_spec()?;
    let (registry, canonical_symbols) = build_symbol_registry(std::slice::from_ref(&args.symbol))?;
    let symbol = registry
        .all_ids()
        .into_iter()
        .next()
        .context("symbol registry unexpectedly empty")?;
    let mut venues = resolve_venues(&args.feeds)?;
    if !venues.contains(&plan.venue) {
        venues.push(plan.venue);
    }
    let strategy = build_strategy(args.strategy.as_str(), plan.venue, symbol, instrument)
        .context("failed to build the strategy")?;
    let feeds = FeedPlan {
        registry,
        canonical_symbols,
        venues,
        racer_cfg: RacerConfig {
            conns_per_venue: args.conns,
            pinned_ws_addrs: args.pin_ws.pinned_ws_addrs()?,
            ..RacerConfig::default()
        },
    };
    let clock = MonotonicClock::new();

    match (plan.mode, args.venue) {
        (RunMode::DryRun, _) => {
            let start_equity_e8 = parse_fixed_e8(args.paper_equity_usd.trim().as_bytes())
                .filter(|v| *v > 0)
                .with_context(|| {
                    format!(
                        "--paper-equity-usd '{}' must be a positive decimal",
                        args.paper_equity_usd
                    )
                })?;
            let venue = PaperVenue {
                paper: PaperGateway::new(clock),
                venue: plan.venue,
                symbol,
                start_equity_e8: start_equity_e8.into(),
                ledger: Mutex::new(PositionLedger::new()),
            };
            trade(
                Arc::new(venue),
                &plan,
                symbol,
                strategy,
                feeds,
                args.seconds,
                clock,
            )
            .await
        }
        (RunMode::Live, TradeVenueArg::Lighter) => {
            let venue = connect_lighter(&args.lighter, &feeds.registry, symbol, clock).await?;
            trade(
                Arc::new(venue),
                &plan,
                symbol,
                strategy,
                feeds,
                args.seconds,
                clock,
            )
            .await
        }
        (RunMode::Live, TradeVenueArg::Gate) => {
            let venue = connect_gate(&feeds.registry, symbol, clock).await?;
            trade(
                Arc::new(venue),
                &plan,
                symbol,
                strategy,
                feeds,
                args.seconds,
                clock,
            )
            .await
        }
    }
}

async fn trade<V: CanaryVenue>(
    venue: Arc<V>,
    plan: &CanaryPlan,
    symbol: SymbolId,
    mut strategy: Box<dyn Strategy>,
    feeds: FeedPlan,
    seconds: u64,
    clock: MonotonicClock,
) -> Result<()> {
    let timings = PRODUCTION_TIMINGS;
    let canary = start_canary(venue, plan, symbol, clock, &timings).await?;
    let adapters = adapters_for_venues(&feeds.venues)?;
    let racer = MultiConnRacer::new(
        feeds.racer_cfg,
        clock,
        feeds.registry,
        feeds.canonical_symbols,
        adapters,
    )
    .map_err(|e| anyhow!(e))?;
    let (mut events, racer_handle) = racer.start();
    println!(
        "Canary trading ({:?}): experiment={} venue={} strategy={} cap=${} state={}",
        plan.mode,
        plan.experiment_id,
        plan.venue,
        strategy.name(),
        fmt_e8(plan.max_loss_e8.into()),
        plan.state_path.display()
    );

    let result = canary
        .run(
            strategy.as_mut(),
            &mut events,
            stop_signal(seconds),
            &timings,
        )
        .await;
    racer_handle.shutdown().await;

    let (pnl, position) = {
        let g = canary.guard.lock();
        let position = g
            .ledger()
            .position(plan.venue, symbol)
            .map_or(Qty::ZERO, |p| p.qty());
        (g.ledger().total_net_pnl_e8(), position)
    };
    println!(
        "Canary stopped: experiment={} net_pnl={} position={} untracked_fill_reports={} outcome={}",
        plan.experiment_id,
        fmt_e8(pnl),
        position,
        canary.guarded.untracked_fill_reports(),
        match &result {
            Ok(stats) => format!(
                "stopped (events={} submits={} cancels={} fills={} risk_rejects={} gateway_errors={})",
                stats.events,
                stats.submits,
                stats.cancels,
                stats.fills,
                stats.risk_rejects,
                stats.gateway_errors
            ),
            Err(err) => format!("{err:#}"),
        }
    );
    result.map(|_| ())
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use mm_core::{ClientOrderId, EventTimings, SCALE, Side, TimeInForce};

    use super::*;

    const VENUE: VenueId = VenueId::Lighter;
    const SYMBOL: SymbolId = SymbolId(0);
    const USD: i128 = SCALE as i128;

    const FAST: CanaryTimings = CanaryTimings {
        equity_poll: Duration::from_millis(10),
        equity_stale_after: Duration::from_millis(60),
        risk_tick: Duration::from_millis(10),
        halt_cancel_deadline: Duration::from_millis(100),
        cancel_retry_delay: Duration::from_millis(5),
        cancel_attempts: 3,
    };

    /// Unique empty state directory, removed on drop.
    struct TempDir(PathBuf);

    impl TempDir {
        fn new(label: &str) -> Self {
            static SEQ: AtomicUsize = AtomicUsize::new(0);
            let dir = std::env::temp_dir().join(format!(
                "mm_trade_{label}_{}_{}",
                std::process::id(),
                SEQ.fetch_add(1, Ordering::SeqCst)
            ));
            fs::create_dir_all(&dir).unwrap();
            Self(dir)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn plan(dir: &TempDir) -> CanaryPlan {
        let state_path = dir.0.join("exp_t.risk.json");
        CanaryPlan {
            mode: RunMode::Live,
            venue: VENUE,
            experiment_id: "t".into(),
            max_loss_e8: 35 * SCALE,
            risk_limits: RiskLimits::default(),
            live_state_path: state_path.clone(),
            state_path,
        }
    }

    /// Venue whose equity, resting orders and position follow a script, recording every call.
    struct ScriptedVenue {
        /// Equity readings; the last one repeats. `None` is a failed read.
        equity: Mutex<VecDeque<Option<i128>>>,
        /// Equity once the first order was submitted (simulates a losing trade).
        equity_after_submit: Option<i128>,
        /// Every read after the first (startup) one never returns.
        hang_after_first_read: bool,
        reads: AtomicUsize,
        resting_orders: Mutex<usize>,
        cancel_all_clears_orders: bool,
        position: VenuePosition,
        submits: Mutex<Vec<OrderIntent>>,
        cancel_alls: AtomicUsize,
    }

    impl ScriptedVenue {
        fn with_equity(equity: Vec<Option<i128>>) -> Self {
            Self {
                equity: Mutex::new(equity.into()),
                equity_after_submit: None,
                hang_after_first_read: false,
                reads: AtomicUsize::new(0),
                resting_orders: Mutex::new(0),
                cancel_all_clears_orders: true,
                position: VenuePosition {
                    qty: Qty::ZERO,
                    avg_entry_price: Price::ZERO,
                },
                submits: Mutex::new(Vec::new()),
                cancel_alls: AtomicUsize::new(0),
            }
        }
    }

    #[async_trait]
    impl ExecutionGateway for ScriptedVenue {
        async fn submit(&self, intents: &[OrderIntent]) -> Result<Vec<OrderAck>, GatewayError> {
            self.submits.lock().extend_from_slice(intents);
            Ok(intents
                .iter()
                .map(|i| OrderAck {
                    client_order_id: i.client_order_id,
                    exchange_order_id: None,
                    ack_mono_ns: 1,
                })
                .collect())
        }

        async fn cancel(&self, _cancels: &[CancelRequest]) -> Result<(), GatewayError> {
            Ok(())
        }

        async fn cancel_all(&self, _venue: VenueId, _symbol: SymbolId) -> Result<(), GatewayError> {
            self.cancel_alls.fetch_add(1, Ordering::SeqCst);
            if self.cancel_all_clears_orders {
                *self.resting_orders.lock() = 0;
            }
            Ok(())
        }

        async fn poll_reports(&self) -> Result<Vec<ExecutionReport>, GatewayError> {
            Ok(Vec::new())
        }
    }

    #[async_trait]
    impl CanaryVenue for ScriptedVenue {
        fn gateway(&self) -> &dyn ExecutionGateway {
            self
        }

        async fn fetch_equity_e8(&self) -> Result<i128, GatewayError> {
            if self.reads.fetch_add(1, Ordering::SeqCst) > 0 && self.hang_after_first_read {
                std::future::pending::<()>().await;
            }
            if let Some(after) = self.equity_after_submit
                && !self.submits.lock().is_empty()
            {
                return Ok(after);
            }
            let mut script = self.equity.lock();
            let reading = if script.len() > 1 {
                script.pop_front().flatten()
            } else {
                script.front().copied().flatten()
            };
            reading.ok_or_else(|| GatewayError::Timeout("scripted equity read failure".into()))
        }

        async fn open_order_count(&self) -> Result<usize, GatewayError> {
            Ok(*self.resting_orders.lock())
        }

        async fn position(&self) -> Result<VenuePosition, GatewayError> {
            Ok(self.position)
        }

        fn drain_fills(&self) -> Vec<Fill> {
            Vec::new()
        }

        fn on_market_event(&self, _event: &NormalizedEvent) {}

        async fn resync(&self) -> Result<(), GatewayError> {
            Ok(())
        }
    }

    /// Bids once, 0.1 below the first BBO's bid, for 1 unit; then only watches.
    #[derive(Default)]
    struct BidOnce {
        sent: bool,
    }

    impl Strategy for BidOnce {
        fn name(&self) -> &str {
            "bid-once"
        }

        fn on_event(&mut self, event: &NormalizedEvent, out: &mut Vec<OrderIntent>) {
            if let MarketEvent::Bbo { bid_px, .. } = event.payload
                && !self.sent
            {
                self.sent = true;
                out.push(OrderIntent {
                    client_order_id: ClientOrderId(1),
                    venue: VENUE,
                    symbol: SYMBOL,
                    side: Side::Bid,
                    price: Price::from_raw(bid_px - SCALE / 10),
                    qty: Qty::from_raw(SCALE),
                    tif: TimeInForce::PostOnly,
                    reduce_only: false,
                    created_mono_ns: 1,
                });
            }
        }

        fn on_execution_report(&mut self, _report: &ExecutionReport) {}
    }

    fn bbo(clock: &MonotonicClock) -> NormalizedEvent {
        let (mono, wall) = clock.now_pair();
        NormalizedEvent {
            venue: VENUE,
            symbol: SYMBOL,
            seq: 1,
            timings: EventTimings::from_wire(mono, wall, 0),
            payload: MarketEvent::Bbo {
                bid_px: 100 * SCALE,
                bid_qty: 5 * SCALE,
                ask_px: 100 * SCALE + SCALE / 10,
                ask_qty: 5 * SCALE,
            },
        }
    }

    /// Fails the test instead of hanging when the canary never halts or stops.
    async fn within_5s<T>(fut: impl Future<Output = T>) -> T {
        tokio::time::timeout(Duration::from_secs(5), fut)
            .await
            .expect("canary loop did not finish within 5s")
    }

    fn read_state(path: &Path) -> ExperimentRiskState {
        serde_json::from_slice(&fs::read(path).unwrap()).unwrap()
    }

    fn halt_reason(err: &anyhow::Error) -> Option<&str> {
        err.downcast_ref::<RiskHaltExit>()
            .map(|h| h.reason.as_str())
    }

    #[tokio::test]
    async fn an_equity_drop_past_the_cap_cancels_all_orders_exits_42_and_blocks_restarts() {
        let dir = TempDir::new("equity_drop");
        let plan = plan(&dir);
        let clock = MonotonicClock::new();
        let venue = Arc::new(ScriptedVenue {
            // $1000 at start; the venue reports $964.99 once the order is live: a $35.01 loss.
            equity_after_submit: Some(96_499 * USD / 100),
            ..ScriptedVenue::with_equity(vec![Some(1000 * USD)])
        });
        let canary = start_canary(Arc::clone(&venue), &plan, SYMBOL, clock, &FAST)
            .await
            .unwrap();
        let (tx, mut events) = mpsc::channel(8);
        tx.send(bbo(&clock)).await.unwrap();

        let err = within_5s(canary.run(
            &mut BidOnce::default(),
            &mut events,
            std::future::pending(),
            &FAST,
        ))
        .await
        .expect_err("a $35.01 loss must halt");

        let reason = halt_reason(&err).expect("halt must exit with RISK_HALT_EXIT_CODE");
        assert!(reason.contains("experiment loss"), "{reason}");
        assert_eq!(
            venue.submits.lock().len(),
            1,
            "only the pre-breach order was sent"
        );
        assert!(
            venue.cancel_alls.load(Ordering::SeqCst) >= 1,
            "halt must cancel_all"
        );
        assert!(canary.guarded.pending_cancel_all().is_empty());
        let state = read_state(&plan.state_path);
        assert!(state.halted, "the halt must be persisted: {state:?}");
        assert_eq!(state.latest_equity_e8, Some(96_499 * USD / 100));
        drop(canary);

        // A restart of the same experiment is refused before touching the venue, and the locked
        // open path refuses it too.
        let preflight = ensure_not_already_halted(&plan.state_path).unwrap_err();
        assert!(halt_reason(&preflight).is_some());
        let restarted = Arc::new(ScriptedVenue::with_equity(vec![Some(1000 * USD)]));
        let refused = start_canary(Arc::clone(&restarted), &plan, SYMBOL, clock, &FAST)
            .await
            .err()
            .expect("a halted experiment must not start");
        assert!(halt_reason(&refused).is_some(), "{refused:#}");
        assert_eq!(restarted.cancel_alls.load(Ordering::SeqCst), 0);
        assert!(restarted.submits.lock().is_empty());
    }

    #[tokio::test]
    async fn an_equity_read_failing_past_the_staleness_window_halts_and_cancels() {
        let dir = TempDir::new("equity_stale");
        let plan = plan(&dir);
        let clock = MonotonicClock::new();
        let venue = Arc::new(ScriptedVenue::with_equity(vec![Some(1000 * USD), None]));
        let canary = start_canary(Arc::clone(&venue), &plan, SYMBOL, clock, &FAST)
            .await
            .unwrap();
        let (_tx, mut events) = mpsc::channel::<NormalizedEvent>(8);

        let err = within_5s(canary.run(
            &mut BidOnce::default(),
            &mut events,
            std::future::pending(),
            &FAST,
        ))
        .await
        .expect_err("an unverifiable cap must halt");

        let reason = halt_reason(&err).expect("exit 42");
        assert!(reason.contains("equity unverifiable"), "{reason}");
        assert!(venue.cancel_alls.load(Ordering::SeqCst) >= 1);
        assert!(venue.submits.lock().is_empty());
    }

    #[tokio::test]
    async fn a_hung_equity_read_never_stalls_trading_and_halts_once_stale() {
        let dir = TempDir::new("equity_hung");
        let plan = plan(&dir);
        let clock = MonotonicClock::new();
        let venue = Arc::new(ScriptedVenue {
            hang_after_first_read: true,
            ..ScriptedVenue::with_equity(vec![Some(1000 * USD)])
        });
        let canary = start_canary(Arc::clone(&venue), &plan, SYMBOL, clock, &FAST)
            .await
            .unwrap();
        let (tx, mut events) = mpsc::channel(8);
        tx.send(bbo(&clock)).await.unwrap();

        let err = within_5s(canary.run(
            &mut BidOnce::default(),
            &mut events,
            std::future::pending(),
            &FAST,
        ))
        .await
        .expect_err("a venue equity read that never returns must halt");

        let reason = halt_reason(&err).expect("exit 42");
        assert!(reason.contains("still in flight"), "{reason}");
        assert_eq!(
            venue.submits.lock().len(),
            1,
            "market data kept driving the strategy while the read hung"
        );
        assert!(venue.cancel_alls.load(Ordering::SeqCst) >= 1);
    }

    #[tokio::test]
    async fn startup_cancels_resting_orders_and_seeds_the_venue_position_before_any_order() {
        let dir = TempDir::new("startup_reconcile");
        let plan = plan(&dir);
        let clock = MonotonicClock::new();
        let venue = Arc::new(ScriptedVenue {
            resting_orders: Mutex::new(2),
            position: VenuePosition {
                qty: Qty::from_raw(-SCALE / 2),
                avg_entry_price: Price::from_raw(100 * SCALE),
            },
            ..ScriptedVenue::with_equity(vec![Some(1000 * USD)])
        });

        let canary = start_canary(Arc::clone(&venue), &plan, SYMBOL, clock, &FAST)
            .await
            .unwrap();

        assert_eq!(venue.cancel_alls.load(Ordering::SeqCst), 1);
        assert!(venue.submits.lock().is_empty());
        let seeded = canary
            .guard
            .lock()
            .ledger()
            .position(VENUE, SYMBOL)
            .map(|p| p.qty());
        assert_eq!(seeded, Some(Qty::from_raw(-SCALE / 2)));
    }

    #[tokio::test]
    async fn startup_refuses_to_trade_next_to_orders_that_survive_cancel_all() {
        let dir = TempDir::new("startup_orphans");
        let plan = plan(&dir);
        let venue = Arc::new(ScriptedVenue {
            resting_orders: Mutex::new(1),
            cancel_all_clears_orders: false,
            ..ScriptedVenue::with_equity(vec![Some(1000 * USD)])
        });

        let err = start_canary(
            Arc::clone(&venue),
            &plan,
            SYMBOL,
            MonotonicClock::new(),
            &FAST,
        )
        .await
        .err()
        .expect("orders that survive cancel_all must block startup");

        assert!(format!("{err:#}").contains("still rest"), "{err:#}");
        assert!(
            halt_reason(&err).is_none(),
            "a fixable startup failure is not a halt"
        );
        assert!(venue.submits.lock().is_empty());
    }

    #[tokio::test]
    async fn a_second_engine_on_a_running_experiment_exits_42_without_touching_orders() {
        let dir = TempDir::new("locked");
        let plan = plan(&dir);
        let _running = ExperimentRiskLatch::open(ExperimentLatchConfig {
            state_path: plan.state_path.clone(),
            experiment_id: plan.experiment_id.clone(),
            max_experiment_loss_e8: plan.max_loss_e8,
            start_equity_e8: 1000 * USD,
        })
        .unwrap();
        let venue = Arc::new(ScriptedVenue {
            resting_orders: Mutex::new(3),
            ..ScriptedVenue::with_equity(vec![Some(1000 * USD)])
        });

        let err = start_canary(
            Arc::clone(&venue),
            &plan,
            SYMBOL,
            MonotonicClock::new(),
            &FAST,
        )
        .await
        .err()
        .expect("a locked experiment must not start");

        assert!(
            halt_reason(&err).is_some_and(|r| r.contains("locked")),
            "{err:#}"
        );
        assert_eq!(
            venue.cancel_alls.load(Ordering::SeqCst),
            0,
            "must not cancel the running engine's orders"
        );
    }

    #[tokio::test]
    async fn a_stop_signal_cancels_all_orders_and_persists_the_final_equity() {
        let dir = TempDir::new("graceful_stop");
        let plan = plan(&dir);
        let clock = MonotonicClock::new();
        let venue = Arc::new(ScriptedVenue::with_equity(vec![
            Some(1000 * USD),
            Some(1000 * USD),
            Some(990 * USD),
        ]));
        let canary = start_canary(Arc::clone(&venue), &plan, SYMBOL, clock, &FAST)
            .await
            .unwrap();
        let (tx, mut events) = mpsc::channel(8);
        tx.send(bbo(&clock)).await.unwrap();

        let stop = async {
            tokio::time::sleep(Duration::from_millis(30)).await;
            "SIGTERM".to_string()
        };
        let stats = within_5s(canary.run(&mut BidOnce::default(), &mut events, stop, &FAST))
            .await
            .unwrap();

        assert_eq!(stats.submits, 1);
        assert!(
            venue.cancel_alls.load(Ordering::SeqCst) >= 1,
            "stop must cancel_all"
        );
        let state = read_state(&plan.state_path);
        assert!(!state.halted);
        assert_eq!(state.latest_equity_e8, Some(990 * USD));
    }

    #[test]
    fn live_sign_off_needs_the_flag_and_the_env_value_exactly_1() {
        assert!(check_live_sign_off(true, Some("1")).is_ok());
        for (flag, env) in [
            (false, Some("1")),
            (true, None),
            (true, Some("true")),
            (true, Some(" 1")),
            (false, None),
        ] {
            assert!(
                check_live_sign_off(flag, env).is_err(),
                "flag={flag} env={env:?} must refuse"
            );
        }
    }
}
