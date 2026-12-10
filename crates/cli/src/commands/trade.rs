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
//!    zero. The startup equity is checked against the latch (a loss booked while the engine was
//!    down exits 42), and an open venue position refuses the start: the strategy cannot inherit
//!    inventory, so the operator flattens it first. All of this happens before market data starts.
//! 6. **Loop.** Market data drives the guard and the strategy, and every order goes through
//!    [`RiskGuardedGateway`] under a client order id unique to this run ([`CidMap`]). Orders go
//!    out beside the loop, in emission order, so venue round trips never stall market data
//!    ([`Canary::run`]). Every second: dead-man's switch and execution reports. Every 5s: the
//!    exchange-authoritative equity check against the persistent latch, and a venue resync, both
//!    off the loop. Any halt waits for the order in flight, cancels all orders, flushes the
//!    ledger to the latch, logs a halt summary and exits 42 so `RestartPreventExitStatus=42`
//!    keeps the engine down.
//!
//! Beside trading, and unable to stop, slow or reorder it: optional control-plane telemetry
//! (venue stats, risk state, live 1s/10s/60s markouts), an optional tick tape
//! (`--record-out`), per-order submit / cancel / first-fill latency histograms, and operator
//! status lines (structured with `--log-format json`; fills and startup log without `RUST_LOG`).

use std::collections::{HashMap, VecDeque};
use std::fs;
use std::future::Future;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use async_trait::async_trait;
use clap::{Args, ValueEnum};
use mm_core::{
    CancelRequest, ClientOrderId, ExecutionGateway, ExecutionReport, Fill, GatewayError, L2Book,
    MarketEvent, MonotonicClock, NormalizedEvent, OrderAck, OrderIntent, OrderStatus, Price, Qty,
    RiskGuard, Strategy, SymbolId, SymbolRegistry, VenueId, parse_fixed_e8,
};
use mm_execution::{
    GateConfig, GateCredentials, GateExecutionGateway, GateRestPosition, LighterAccountPosition,
    LighterApiKey, LighterConfig, LighterExecutionGateway, LighterMarketMeta, LighterNativeSigner,
    LighterSigner, PaperGateway, RiskGuardedGateway, resolve_signer_library_path,
    symbol_to_gate_contract,
};
use mm_ingest::{ExtraStreams, MultiConnRacer, RaceStatsSnapshot, RacerConfig, RacerHandle};
use mm_metrics::{LatencySnapshot, LatencySummary, MarkoutConfig, MarkoutEngine};
use mm_recorder::{AsyncTickRecorder, RecorderConfig};
use mm_replay::{StrategyBuildConfig, build_strategy_with_config, is_cancel_intent};
use mm_risk::{
    ExperimentLatchConfig, ExperimentLatchError, ExperimentLatchStatus, ExperimentRiskLatch,
    ExperimentRiskState, HardRiskGuard, MAX_EXPERIMENT_LOSS_CAP_E8, MIN_EXPERIMENT_LOSS_CAP_E8,
    PositionLedger, RISK_HALT_EXIT_CODE, RiskLimits,
};
use mm_telemetry::logging::OPERATOR_TARGET;
use parking_lot::Mutex;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tracing::{debug, error, info, warn};

use crate::RiskHaltExit;
use crate::commands::replay::{InstrumentArgs, StrategyArg, load_validated_signal_model};
use crate::commands::shadow::{ensure_model_venues, resolve_model_extra_streams};
use crate::common::{
    PinWsArgs, ShutdownSignal, adapters_for_venues_with, build_symbol_registry, fmt_e8,
    resolve_venues, validate_conns,
};
use crate::observability::{self, LiveTelemetry, StatusOutput, TelemetryArgs, TelemetryPlan};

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

    /// Path to a `SignalModelArtifact` JSON exported by `mm signal-mine --model-out`
    /// (required for `stacked-signal-maker` / `stacked-signal-taker`, refused otherwise).
    #[arg(long)]
    pub model: Option<PathBuf>,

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

    /// Record the tick stream the strategy saw into rotated `.mmtick.zst` segments in this
    /// directory (for `mm replay`, `mm zoom`, `mm lead-lag`).
    #[arg(long)]
    pub record_out: Option<PathBuf>,

    #[command(flatten)]
    pub telemetry: TelemetryArgs,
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

/// Reads an experiment state file without locking it (`None` when it does not exist yet).
fn read_latch_state(path: &Path) -> Result<Option<ExperimentRiskState>> {
    let bytes = match fs::read(path) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
        Err(err) => {
            return Err(err)
                .with_context(|| format!("failed to read experiment state {}", path.display()));
        }
    };
    serde_json::from_slice(&bytes)
        .map(Some)
        .with_context(|| format!("experiment state {} is corrupt", path.display()))
}

/// Fast pre-flight before credentials or connections: an experiment whose state file is already
/// HALTED exits 42 right away. [`ExperimentRiskLatch::open`] (locked) stays the authoritative gate.
fn ensure_not_already_halted(path: &Path) -> Result<()> {
    let Some(state) = read_latch_state(path)? else {
        return Ok(());
    };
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
// Client order ids
// ============================================================================

/// Bits of a wire client order id that carry the strategy's own id.
const CID_LOCAL_BITS: u32 = 20;
/// Strategy-local ids must lie in `1..CID_LOCAL_SPAN`.
const CID_LOCAL_SPAN: u64 = 1 << CID_LOCAL_BITS;

/// Maps the strategy's client order ids onto ids unique to this run.
///
/// Every strategy numbers its orders from 1 again in each process, so a restart would reuse the
/// ids of the previous run's orders: the venue could refuse them as duplicates or credit their
/// late reports to the new orders. On the wire, an order carries
/// `(startup_unix_ms << 20) + local_id`, so runs started in different milliseconds never share
/// an id. Wire ids stay within `1..=i64::MAX` (Lighter's `client_order_index`), which also keeps
/// Gate's `t-<id>` text within its 28 bytes (at most 21), until the year 2248.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct CidMap {
    base: u64,
}

impl CidMap {
    fn for_startup(startup_unix_ms: u64) -> Result<Self> {
        let base = startup_unix_ms
            .checked_mul(CID_LOCAL_SPAN)
            .filter(|base| *base > 0 && base + (CID_LOCAL_SPAN - 1) <= i64::MAX as u64)
            .with_context(|| {
                format!(
                    "startup time {startup_unix_ms} ms gives no client order id range within 1..=i64::MAX"
                )
            })?;
        Ok(Self { base })
    }

    /// The wire id for a strategy-local id, `None` outside `1..CID_LOCAL_SPAN`.
    fn to_wire(self, local: ClientOrderId) -> Option<ClientOrderId> {
        (1..CID_LOCAL_SPAN)
            .contains(&local.0)
            .then(|| ClientOrderId(self.base + local.0))
    }

    /// The strategy-local id of a wire id this run sent, `None` for any other id (e.g. an
    /// earlier run's order).
    fn to_local(self, wire: ClientOrderId) -> Option<ClientOrderId> {
        let local = wire.0.checked_sub(self.base)?;
        (1..CID_LOCAL_SPAN)
            .contains(&local)
            .then_some(ClientOrderId(local))
    }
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

const FLAT: VenuePosition = VenuePosition {
    qty: Qty::ZERO,
    avg_entry_price: Price::ZERO,
};

/// The position on Lighter market `market_index` from `/api/v1/account` positions. Lighter
/// reports an unsigned `position` plus a `sign`; a non-zero size without a `±1` sign, or two
/// non-zero entries for the traded market, fail loudly instead of guessing a direction.
fn lighter_traded_position(
    market_index: u16,
    positions: &[LighterAccountPosition],
) -> Result<VenuePosition, GatewayError> {
    let mut traded: Option<VenuePosition> = None;
    for pos in positions {
        let size = parse_venue_decimal("position", &pos.position)?;
        if size < 0 {
            return Err(GatewayError::Internal(format!(
                "Lighter position on market {} has negative size {:?}",
                pos.market_id, pos.position
            )));
        }
        if size == 0 {
            continue;
        }
        if !matches!(pos.sign, -1 | 1) {
            return Err(GatewayError::Internal(format!(
                "Lighter position on market {} has size {:?} but sign {} (expected -1 or 1)",
                pos.market_id, pos.position, pos.sign
            )));
        }
        if pos.market_id != market_index {
            warn!(
                market_id = pos.market_id,
                symbol = %pos.symbol,
                position = %pos.position,
                "open Lighter position on another market; its PnL moves the account equity the loss cap watches"
            );
            continue;
        }
        if traded.is_some() {
            return Err(GatewayError::Internal(format!(
                "Lighter lists more than one open position for market {market_index}; refusing to pick one"
            )));
        }
        traded = Some(VenuePosition {
            qty: Qty::from_raw(size * i64::from(pos.sign)),
            avg_entry_price: Price::from_raw(parse_venue_decimal(
                "avg_entry_price",
                &pos.avg_entry_price,
            )?),
        });
    }
    Ok(traded.unwrap_or(FLAT))
}

/// The position on Gate futures `contract` (signed size in contracts times the quanto
/// multiplier). Two non-zero entries for the contract mean a dual-mode (hedged) account, whose
/// long and short legs the canary cannot net safely: fail loudly.
fn gate_traded_position(
    contract: &str,
    quanto_multiplier_e8: i64,
    positions: &[GateRestPosition],
) -> Result<VenuePosition, GatewayError> {
    let mut traded: Option<VenuePosition> = None;
    for pos in positions {
        if pos.contract != contract || pos.size == 0 {
            continue;
        }
        if traded.is_some() {
            return Err(GatewayError::Internal(format!(
                "Gate lists more than one open position for {contract} (dual-mode account?); switch the account to single position mode"
            )));
        }
        let qty_e8 = i128::from(pos.size) * i128::from(quanto_multiplier_e8);
        let qty_e8 = i64::try_from(qty_e8).map_err(|_| {
            GatewayError::Internal(format!(
                "Gate position {} contracts on {} overflows the 1e-8 quantity range",
                pos.size, pos.contract
            ))
        })?;
        traded = Some(VenuePosition {
            qty: Qty::from_raw(qty_e8),
            avg_entry_price: Price::from_raw(parse_venue_decimal("entry_price", &pos.entry_price)?),
        });
    }
    Ok(traded.unwrap_or(FLAT))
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
        let positions = self.gw.reconcile_positions().await?;
        lighter_traded_position(self.market.market_index, &positions)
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
        let positions = self.gw.reconcile_positions(Some(&self.contract)).await?;
        gate_traded_position(&self.contract, self.quanto_multiplier_e8, &positions)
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
/// traded market's latest mid, from BBO updates or its own L2 book (venues such as Lighter only
/// publish book snapshots and deltas).
struct PaperVenue {
    paper: PaperGateway,
    venue: VenueId,
    symbol: SymbolId,
    start_equity_e8: i128,
    account: Mutex<PaperAccount>,
}

#[derive(Default)]
struct PaperAccount {
    ledger: PositionLedger,
    book: L2Book<10>,
}

impl PaperVenue {
    fn new(paper: PaperGateway, venue: VenueId, symbol: SymbolId, start_equity_e8: i128) -> Self {
        Self {
            paper,
            venue,
            symbol,
            start_equity_e8,
            account: Mutex::new(PaperAccount::default()),
        }
    }
}

impl PaperAccount {
    /// Applies a traded-market event and returns the new mid, if it yields one: a sane BBO, a
    /// snapshot, or the last delta of a batch, on an uncrossed book.
    fn mid_after(&mut self, seq: u64, payload: &MarketEvent) -> Option<i64> {
        let book_mid = |book: &L2Book<10>| {
            (!book.is_crossed())
                .then(|| book.mid_e8())
                .flatten()
                .filter(|mid| *mid > 0)
        };
        match payload {
            MarketEvent::Bbo { bid_px, ask_px, .. } if *bid_px > 0 && ask_px >= bid_px => {
                Some(((i128::from(*bid_px) + i128::from(*ask_px)) / 2) as i64)
            }
            MarketEvent::BookSnapshot { bids, asks } => {
                self.book.apply_snapshot(bids, asks, seq);
                book_mid(&self.book)
            }
            MarketEvent::BookDelta {
                side,
                price,
                qty,
                is_last_in_batch,
            } => {
                self.book.apply_delta(*side, *price, *qty, seq);
                if *is_last_in_batch {
                    book_mid(&self.book)
                } else {
                    None
                }
            }
            _ => None,
        }
    }
}

#[async_trait]
impl CanaryVenue for PaperVenue {
    fn gateway(&self) -> &dyn ExecutionGateway {
        &self.paper
    }

    async fn fetch_equity_e8(&self) -> Result<i128, GatewayError> {
        Ok(self
            .start_equity_e8
            .saturating_add(self.account.lock().ledger.total_net_pnl_e8()))
    }

    async fn open_order_count(&self) -> Result<usize, GatewayError> {
        Ok(self.paper.open_order_count())
    }

    async fn position(&self) -> Result<VenuePosition, GatewayError> {
        let account = self.account.lock();
        let pos = account.ledger.position(self.venue, self.symbol);
        Ok(VenuePosition {
            qty: pos.map_or(Qty::ZERO, |p| p.qty()),
            avg_entry_price: pos.map_or(Price::ZERO, |p| p.avg_entry_price()),
        })
    }

    fn drain_fills(&self) -> Vec<Fill> {
        let fills = self.paper.poll_fills();
        let mut account = self.account.lock();
        for fill in &fills {
            account.ledger.apply_fill(fill);
        }
        fills
    }

    fn on_market_event(&self, event: &NormalizedEvent) {
        self.paper.on_market_event(event);
        if event.venue != self.venue || event.symbol != self.symbol {
            return;
        }
        let mut account = self.account.lock();
        if let Some(mid) = account.mid_after(event.seq, &event.payload) {
            account
                .ledger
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

/// Base asset of a Lighter perp symbol. Lighter perps are USD-margined and listed by base asset
/// alone, so only a USDC or USDT quote names one of them; any other quote is refused rather
/// than silently trading the base's USD perp.
fn lighter_perp_base(registry: &SymbolRegistry, symbol: SymbolId) -> Result<String> {
    let (base, quote) = registry
        .split_base_quote(symbol)
        .context("traded symbol missing from the registry")?;
    if !(quote.eq_ignore_ascii_case("USDC") || quote.eq_ignore_ascii_case("USDT")) {
        bail!(
            "--symbol {base}-{quote}: Lighter perps are USD-margined; use a USDC or USDT quote (e.g. {base}-USDC)"
        );
    }
    Ok(base.to_ascii_uppercase())
}

/// Loads the Lighter signer key(s) on one FFI thread, resolves the market by base asset, syncs
/// every key's nonce and connects the private WS.
async fn connect_lighter(
    args: &LighterTradeArgs,
    registry: &SymbolRegistry,
    symbol: SymbolId,
    clock: MonotonicClock,
) -> Result<LighterVenue> {
    let base = lighter_perp_base(registry, symbol)?;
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
        target: OPERATOR_TARGET,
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
    info!(target: OPERATOR_TARGET, venue = "gate", contract = %contract, "Gate live gateway connected");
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
    /// The guard and the venue only ever see wire ids; the strategy only its own.
    cids: CidMap,
    experiment_id: String,
    max_loss_e8: i64,
    state_path: PathBuf,
    clock: MonotonicClock,
    started: Instant,
    /// Order round trips; only touched between awaits (never locked across one).
    latency: Mutex<OrderLatency>,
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
    let startup_unix_ms = u64::try_from(clock.now_pair().1 / 1_000_000)
        .context("wall clock reads before the Unix epoch")?;
    let cids = CidMap::for_startup(startup_unix_ms)?;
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
    // Every fill the guard books (also Lighter's report-only fills) feeds markouts and logs.
    guarded.enable_booked_fill_tap();
    let canary = Canary {
        venue,
        guarded,
        guard,
        venue_id: plan.venue,
        symbol,
        cids,
        experiment_id: plan.experiment_id.clone(),
        max_loss_e8: plan.max_loss_e8,
        state_path: plan.state_path.clone(),
        clock,
        started: Instant::now(),
        latency: Mutex::new(OrderLatency::default()),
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

    // A loss booked while the engine was down (positions marked against the experiment's
    // original baseline) must halt before market data or the strategy start, not on the first
    // equity tick.
    let startup_halt = match canary.guarded.check_exchange_equity(start_equity_e8).await {
        Ok(ExperimentLatchStatus::Trading { .. }) => None,
        Ok(ExperimentLatchStatus::Halted { reason }) => Some(reason),
        Err(err) => Some(format!("startup experiment latch check failed: {err}")),
    };
    if let Some(reason) = startup_halt {
        error!(
            start_equity = %fmt_e8(start_equity_e8),
            reason = %reason,
            "experiment loss cap breached at startup"
        );
        return Err(canary
            .halt_and_exit(reason, timings, &mut CanaryStats::default())
            .await);
    }

    let position = canary
        .venue
        .position()
        .await
        .context("startup position reconciliation failed")?;
    if !position.qty.is_zero() {
        bail!(
            "the venue shows an open position of {} @ {} on the traded market; the strategy cannot inherit it (its order bookkeeping always starts flat, so it would quote as if flat and could add to the exposure). Flatten the position on the venue, then restart the canary",
            position.qty,
            position.avg_entry_price
        );
    }
    info!(
        target: OPERATOR_TARGET,
        experiment_id = %plan.experiment_id,
        venue = %plan.venue,
        mode = ?plan.mode,
        start_equity = %fmt_e8(start_equity_e8),
        max_loss = %fmt_e8(plan.max_loss_e8.into()),
        state_path = %plan.state_path.display(),
        "canary started: latch attached and checked, market reconciled and flat"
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
    /// Orders the guard or the venue definitively refused; the strategy is told `Rejected`.
    rejects: u64,
    /// Submits whose outcome is unknown (timeout, dropped connection, internal error): the
    /// strategy keeps tracking the order and the market is cancelled to settle it.
    unknown_submits: u64,
    gateway_errors: u64,
    fills: u64,
    /// Execution reports for ids this run never sent (e.g. an earlier run's orders); they are
    /// not handed to the strategy.
    foreign_reports: u64,
    /// Strategy intents never sent: the guard halted first, trading stopped while they were
    /// queued behind the order in flight, or a submit with an unknown outcome was still being
    /// settled by `cancel_all` (held-back submits are reported `Rejected` to the strategy).
    intents_not_sent: u64,
}

impl CanaryStats {
    /// Adds one dispatch's counts.
    fn absorb(&mut self, report: &DispatchReport) {
        self.submits += report.submits;
        self.cancels += report.cancels;
        self.rejects += report.rejects;
        self.unknown_submits += report.unknown_submits;
        self.gateway_errors += report.gateway_errors;
        self.intents_not_sent += report.skipped_after_halt + report.held_for_unknown;
    }
}

/// How the loop ended.
enum LoopEnd {
    Stopped(String),
    FeedEnded,
    Halted(String),
}

/// What routing one strategy intent did.
enum RouteOutcome {
    /// The venue acked the order.
    Submitted,
    /// The venue confirmed the cancel (or `cancel_all`).
    Cancelled,
    /// The cancel was not confirmed (logged); the order may still rest.
    CancelFailed,
    /// The guard or the venue definitively refused the order: the strategy gets this report.
    Rejected(ExecutionReport),
    /// A submit whose outcome is unknown: the market needs a confirmed `cancel_all`.
    OutcomeUnknown,
}

/// What one dispatch of queued intents did, for the loop to apply.
#[derive(Debug, Default)]
struct DispatchReport {
    submits: u64,
    cancels: u64,
    rejects: u64,
    unknown_submits: u64,
    gateway_errors: u64,
    /// Intents not sent because the guard had halted (the halt cancels everything anyway).
    skipped_after_halt: u64,
    /// Intents not sent because a submit's outcome was unknown (see [`Canary::hold_back`]).
    held_for_unknown: u64,
    /// Rejected reports for the strategy, in routing order.
    rejected: Vec<ExecutionReport>,
    /// An order with an unknown submit outcome may still rest unmanaged: the market-wide cancel
    /// that settles it was not confirmed (or not tried because the guard halted).
    unknown_outstanding: bool,
}

/// A dispatch in flight beside the loop. It borrows the canary, never the strategy.
type DispatchFuture<'a> = Pin<Box<dyn Future<Output = DispatchReport> + 'a>>;

/// Resolves when the dispatch in flight finishes; never resolves when none is.
async fn next_dispatch(in_flight: &mut Option<DispatchFuture<'_>>) -> DispatchReport {
    match in_flight.as_mut() {
        Some(dispatch) => dispatch.await,
        None => std::future::pending().await,
    }
}

/// Why a strategy submit held back next to an unsettled unknown submit is reported `Rejected`.
const HELD_FOR_UNKNOWN: &str =
    "not sent: a submit with an unknown outcome awaits a confirmed cancel_all";

/// Strategy intents waiting behind the dispatch in flight. Once this many are queued the loop
/// stops reading market data (backpressure; the racer's bounded channel counts what it then
/// drops) instead of letting the strategy run ever further ahead of the venue.
const MAX_QUEUED_INTENTS: usize = 256;

/// Most orders whose submit time is kept for time-to-first-fill; the oldest is evicted (and
/// counted) once full.
const MAX_FILL_CLOCKS: usize = 4_096;

/// Order round trips of this run, in monotonic time.
#[derive(Default)]
struct OrderLatency {
    /// Submit through the guard until the venue acked it.
    submit: LatencySummary,
    /// Cancel (or `cancel_all`) through the guard until the venue confirmed it.
    cancel: LatencySummary,
    /// Submit sent until the first fill the guard booked for it was observed (maker queue time
    /// included).
    first_fill: LatencySummary,
    /// `(wire id, submit sent)` of orders with no fill or terminal report yet, oldest first.
    awaiting_fill: VecDeque<(ClientOrderId, u64)>,
    evicted: u64,
}

impl OrderLatency {
    fn on_submit_sent(&mut self, wire: ClientOrderId, sent_mono_ns: u64) {
        if self.awaiting_fill.len() >= MAX_FILL_CLOCKS {
            self.awaiting_fill.pop_front();
            self.evicted += 1;
        }
        self.awaiting_fill.push_back((wire, sent_mono_ns));
    }

    /// Removes `wire`'s clock, returning its submit time.
    fn take_clock(&mut self, wire: ClientOrderId) -> Option<u64> {
        let pos = self.awaiting_fill.iter().rposition(|(id, _)| *id == wire)?;
        self.awaiting_fill.remove(pos).map(|(_, sent)| sent)
    }

    fn on_fill(&mut self, wire: ClientOrderId, observed_mono_ns: u64) {
        if let Some(sent) = self.take_clock(wire) {
            self.first_fill
                .record_ns(observed_mono_ns.saturating_sub(sent));
        }
    }

    fn snapshot(&self) -> OrderLatencySnapshot {
        OrderLatencySnapshot {
            submit: self.submit.snapshot(),
            cancel: self.cancel.snapshot(),
            first_fill: self.first_fill.snapshot(),
            fill_clocks_evicted: self.evicted,
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct OrderLatencySnapshot {
    submit: LatencySnapshot,
    cancel: LatencySnapshot,
    first_fill: LatencySnapshot,
    fill_clocks_evicted: u64,
}

/// A quantile in microseconds, `None` (not 0) before the first sample.
fn known_us(snapshot: &LatencySnapshot, quantile_us: f64) -> Option<f64> {
    (snapshot.count > 0).then_some(quantile_us)
}

/// `p50/p99 us (n)` for status lines, `-` before the first sample.
fn fmt_latency(snapshot: &LatencySnapshot) -> String {
    if snapshot.count == 0 {
        return "-".to_string();
    }
    format!(
        "{:.0}/{:.0}us(n={})",
        snapshot.p50_us, snapshot.p99_us, snapshot.count
    )
}

/// The tick tape behind `--record-out`: exactly the market events the strategy saw.
struct TickTape {
    dir: PathBuf,
    recorder: AsyncTickRecorder,
    /// Events offered to the recorder; a full queue is counted in its `dropped_events`.
    offered: u64,
}

impl TickTape {
    fn start(dir: &Path, registry: &SymbolRegistry) -> Result<Self> {
        let cfg = RecorderConfig {
            // The tape must hold exactly the events the strategy saw: no synthesized checkpoints.
            write_checkpoints: false,
            ..RecorderConfig::new(dir)
        };
        let recorder = AsyncTickRecorder::from_registry(cfg, registry).with_context(|| {
            format!(
                "failed to start --record-out tick tape in {}",
                dir.display()
            )
        })?;
        Ok(Self {
            dir: dir.to_path_buf(),
            recorder,
            offered: 0,
        })
    }

    /// Finalizes the segments; an incomplete tape is reported loudly.
    async fn finish(self) -> Result<()> {
        let stats = self.recorder.finish().await.with_context(|| {
            format!("failed to finalize the tick tape in {}", self.dir.display())
        })?;
        if stats.dropped_events > 0 {
            warn!(
                dir = %self.dir.display(),
                dropped_events = stats.dropped_events,
                offered = self.offered,
                "tick tape is incomplete: the recorder queue was full"
            );
        }
        info!(
            target: OPERATOR_TARGET,
            dir = %self.dir.display(),
            events_written = stats.events_written,
            offered = self.offered,
            dropped_events = stats.dropped_events,
            segments = stats.segments.len(),
            "tick tape finalized"
        );
        Ok(())
    }
}

/// What the loop reports beside trading: telemetry, live markouts and the tick tape. Every call
/// is synchronous and non-blocking, so none of it can stop, slow or reorder trading.
struct CanaryObservers {
    telemetry: Option<LiveTelemetry>,
    markouts: MarkoutEngine,
    tape: Option<TickTape>,
    status: StatusOutput,
    /// Canonical traded symbol (telemetry rows name it).
    symbol_name: String,
}

impl CanaryObservers {
    fn new(
        telemetry: Option<LiveTelemetry>,
        tape: Option<TickTape>,
        status: StatusOutput,
        symbol_name: String,
    ) -> Self {
        // The Worker's markout rows need the 1s/10s/60s horizons.
        let mut markout_cfg = MarkoutConfig::default();
        markout_cfg
            .horizons_ms
            .extend(observability::TELEMETRY_MARKOUT_HORIZONS_MS);
        Self {
            telemetry,
            markouts: MarkoutEngine::new(markout_cfg),
            tape,
            status,
            symbol_name,
        }
    }

    fn on_market_event(&mut self, event: &NormalizedEvent) {
        if let Some(t) = self.telemetry.as_mut() {
            t.observe(event);
        }
        self.markouts.on_event(event);
    }

    /// Records an event the strategy has just processed.
    fn record_tape(&mut self, event: NormalizedEvent) {
        if let Some(tape) = self.tape.as_mut() {
            tape.offered += 1;
            // A full queue is counted in the recorder's `dropped_events`.
            let _ = tape.recorder.try_record(event);
        }
    }

    /// Queues venue stats (when racing), the guard's risk state and the markouts.
    fn publish_telemetry<V: CanaryVenue>(
        &mut self,
        canary: &Canary<V>,
        race_stats: Option<&HashMap<VenueId, RaceStatsSnapshot>>,
    ) {
        let Some(t) = self.telemetry.as_mut() else {
            return;
        };
        let ts_ms = observability::wall_ms(&canary.clock);
        if let Some(race_stats) = race_stats {
            t.publish_venue_stats(ts_ms, race_stats);
        }
        t.publish_risk(
            ts_ms,
            &canary.guard.lock(),
            canary.venue_id,
            canary.symbol,
            canary.clock.now_mono_ns(),
        );
        t.publish_markouts(
            ts_ms,
            canary.venue_id,
            &self.symbol_name,
            &self.markouts.report(),
        );
    }
}

/// `true` when a submit error proves the venue never took the order (the same split the guard
/// uses to release a reservation). A timeout, a dropped connection or an internal error may
/// have reached the venue, so the order may be live.
fn is_definitive_rejection(err: &GatewayError) -> bool {
    match err {
        GatewayError::Rejected(_)
        | GatewayError::InvalidRequest(_)
        | GatewayError::RateLimited(_)
        | GatewayError::Auth(_) => true,
        GatewayError::Timeout(_) | GatewayError::Connection(_) | GatewayError::Internal(_) => false,
    }
}

impl<V: CanaryVenue> Canary<V> {
    fn halt_reason(&self) -> Option<String> {
        self.guard.lock().halted_reason().map(ToString::to_string)
    }

    /// Runs until stopped (`Ok`) or halted (`Err(RiskHaltExit)`).
    ///
    /// Orders go out beside the loop: the strategy's intents queue in emission order and one
    /// dispatch at a time routes them through the guard (each intent checked and reserved
    /// exactly as before), while market data, the dead-man's switch, reports and equity checks
    /// keep running. Every other order action (the strategy's cancels, the cancel that settles
    /// an unknown submit) rides the same queue, so nothing overtakes an order in flight. A halt
    /// or stop waits for the dispatch in flight before its `cancel_all`, so that cancel always
    /// comes after the last order sent; intents still queued are dropped (and counted).
    async fn run(
        &self,
        strategy: &mut dyn Strategy,
        events: &mut mpsc::Receiver<NormalizedEvent>,
        stop: impl Future<Output = String>,
        timings: &CanaryTimings,
        obs: &mut CanaryObservers,
        racer: Option<&RacerHandle>,
    ) -> Result<CanaryStats> {
        let mut stats = CanaryStats::default();
        self.guarded.arm_dead_mans_switch(self.clock.now_mono_ns());
        // `start_canary` already checked the startup equity; the first tick fires immediately.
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
        // So does the venue resync (REST reads under a nonce lock on Lighter). At most one.
        let mut resync_task: Option<JoinHandle<()>> = None;
        let mut queued: Vec<OrderIntent> = Vec::with_capacity(16);
        let mut in_flight: Option<DispatchFuture<'_>> = None;
        // Set by a submit with an unknown outcome until a market-wide cancel_all is confirmed.
        // Until then no strategy submit is sent (each is held back and reported rejected), and
        // the cancel_all is retried at most once per risk tick, after the strategy's cancels.
        let mut unknown_submit_cancel_pending = false;
        let mut settle_retry_due = false;
        let mut intents: Vec<OrderIntent> = Vec::with_capacity(16);
        tokio::pin!(stop);

        let end = loop {
            if let Some(reason) = self.halt_reason() {
                break LoopEnd::Halted(reason);
            }
            if in_flight.is_none() {
                if unknown_submit_cancel_pending {
                    let mut rejected = Vec::new();
                    queued.retain(|intent| {
                        let keep = is_cancel_intent(intent);
                        if !keep {
                            rejected.push(self.rejected_report(intent, HELD_FOR_UNKNOWN.into()));
                        }
                        keep
                    });
                    if !rejected.is_empty() {
                        stats.intents_not_sent += rejected.len() as u64;
                        warn!(
                            intents = rejected.len(),
                            "strategy submits not sent: a submit with an unknown outcome awaits a confirmed cancel_all"
                        );
                        for report in &rejected {
                            strategy.on_execution_report(report);
                        }
                    }
                    // The strategy's cancels (they only reduce risk) go out first.
                    if settle_retry_due {
                        settle_retry_due = false;
                        in_flight =
                            Some(Box::pin(self.dispatch(std::mem::take(&mut queued), true)));
                    }
                } else if !queued.is_empty() {
                    // Should this dispatch leave a submit unsettled, its retry waits for the
                    // next risk tick, not one that fired while it was in flight.
                    settle_retry_due = false;
                    in_flight = Some(Box::pin(self.dispatch(std::mem::take(&mut queued), false)));
                }
            }
            tokio::select! {
                reason = &mut stop => break LoopEnd::Stopped(reason),
                report = next_dispatch(&mut in_flight) => {
                    in_flight = None;
                    unknown_submit_cancel_pending = self.absorb_dispatch(strategy, report, &mut stats);
                    self.drain(strategy, &mut stats, obs).await;
                }
                _ = equity_tick.tick() => {
                    if resync_task.as_ref().is_none_or(JoinHandle::is_finished) {
                        resync_task = Some(self.spawn_resync());
                    }
                    if equity_read_in_flight {
                        let detail = "the previous venue equity read is still in flight";
                        self.halt_if_equity_stale(last_equity_ok, timings, detail);
                    } else {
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
                    self.on_equity_read(read, &mut last_equity_ok, timings, &stats, obs.status)
                        .await;
                }
                _ = risk_tick.tick() => {
                    let now_mono_ns = self.clock.now_mono_ns();
                    if let Err(err) = self.guarded.check_dead_mans_switch(now_mono_ns).await {
                        stats.gateway_errors += 1;
                        error!(error = %err, "kill-switch cancel_all failed; retried every risk tick");
                    }
                    if unknown_submit_cancel_pending && in_flight.is_none() {
                        settle_retry_due = true;
                    }
                    self.drain(strategy, &mut stats, obs).await;
                }
                _ = observability::tick(&mut obs.telemetry) => {
                    let race_stats = racer.map(RacerHandle::take_interval_snapshot);
                    obs.publish_telemetry(self, race_stats.as_ref());
                }
                maybe_event = events.recv(), if queued.len() < MAX_QUEUED_INTENTS => {
                    let Some(event) = maybe_event else {
                        break LoopEnd::FeedEnded;
                    };
                    stats.events += 1;
                    self.guarded.on_market_event(&event);
                    self.venue.on_market_event(&event);
                    obs.on_market_event(&event);
                    self.drain(strategy, &mut stats, obs).await;
                    if self.halt_reason().is_some() {
                        continue;
                    }
                    intents.clear();
                    strategy.on_event(&event, &mut intents);
                    queued.append(&mut intents);
                    // The strategy saw this event: it belongs to the tape.
                    obs.record_tape(event);
                }
            }
        };
        // The dispatch in flight finishes first: the stop's or the halt's cancel_all must come
        // after the last order it may have sent. Its remaining intents are skipped once halted.
        if let Some(dispatch) = in_flight.take() {
            let report = dispatch.await;
            self.absorb_dispatch(strategy, report, &mut stats);
        }
        if !queued.is_empty() {
            stats.intents_not_sent += queued.len() as u64;
            warn!(
                intents = queued.len(),
                "strategy intents queued behind the last dispatch were not sent: trading stopped"
            );
        }
        // An aborted resync leaves a stale nonce stale; the shutdown or halt cancel_all re-syncs
        // it itself instead of queueing behind a slow REST read.
        if let Some(task) = resync_task {
            task.abort();
        }

        let (reason, feed_ended) = match end {
            LoopEnd::Halted(reason) => {
                return Err(self.halt_and_exit(reason, timings, &mut stats).await);
            }
            LoopEnd::Stopped(reason) => (reason, false),
            LoopEnd::FeedEnded => ("market data stream ended".to_string(), true),
        };
        let stopped = self.stop(strategy, &mut stats, &reason, timings, obs).await;
        // A halt raised while stopping (e.g. the final equity reading breaches the cap) wins over
        // a failed stop: it must still retry its cancels and exit 42, never 1.
        if let Some(halt) = self.halt_reason() {
            if let Err(err) = &stopped {
                error!(error = %format!("{err:#}"), "graceful stop failed; the halt takes over");
            }
            return Err(self.halt_and_exit(halt, timings, &mut stats).await);
        }
        stopped?;
        if feed_ended {
            bail!("market data stream ended; all orders cancelled");
        }
        Ok(stats)
    }

    /// Routes `intents` in order through the guard, then, if a submit's outcome is unknown (or
    /// `settle_unknown` carries one from an earlier dispatch), cancels the market so that order
    /// cannot rest unmanaged. Stops sending once the guard halts: the halt cancels everything.
    /// Stops sending at the first unknown outcome too: nothing goes out next to an order that may
    /// rest unmanaged, so the rest of the batch is held back (see [`Canary::hold_back`]) and the
    /// market-wide cancel follows at once.
    async fn dispatch(&self, intents: Vec<OrderIntent>, settle_unknown: bool) -> DispatchReport {
        let mut report = DispatchReport::default();
        let mut needs_settle = settle_unknown;
        let mut intents = intents.into_iter();
        while let Some(intent) = intents.next() {
            if self.halt_reason().is_some() {
                report.skipped_after_halt += 1;
                continue;
            }
            match self.route(intent).await {
                RouteOutcome::Submitted => report.submits += 1,
                RouteOutcome::Cancelled => report.cancels += 1,
                RouteOutcome::CancelFailed => {
                    report.cancels += 1;
                    report.gateway_errors += 1;
                }
                RouteOutcome::Rejected(rejected) => {
                    report.submits += 1;
                    report.rejects += 1;
                    report.rejected.push(rejected);
                }
                RouteOutcome::OutcomeUnknown => {
                    report.submits += 1;
                    report.unknown_submits += 1;
                    needs_settle = true;
                    let held = self.hold_back(intents.by_ref(), &mut report.rejected);
                    report.held_for_unknown += held;
                    break;
                }
            }
        }
        report.unknown_outstanding = needs_settle;
        if needs_settle && self.halt_reason().is_none() {
            if self.cancel_market_after_unknown_submit().await {
                report.unknown_outstanding = false;
            } else {
                report.gateway_errors += 1;
            }
        }
        report
    }

    /// Applies a finished dispatch to the stats and the strategy; returns whether an unknown
    /// submit still needs its market-wide cancel.
    fn absorb_dispatch(
        &self,
        strategy: &mut dyn Strategy,
        report: DispatchReport,
        stats: &mut CanaryStats,
    ) -> bool {
        stats.absorb(&report);
        if report.skipped_after_halt > 0 {
            warn!(
                intents = report.skipped_after_halt,
                "strategy intents not sent: the risk guard halted"
            );
        }
        if report.held_for_unknown > 0 {
            warn!(
                intents = report.held_for_unknown,
                "strategy intents not sent: an earlier submit in the batch had an unknown outcome"
            );
        }
        for rejected in &report.rejected {
            strategy.on_execution_report(rejected);
        }
        report.unknown_outstanding
    }

    /// Holds back the rest of a batch after a submit with an unknown outcome, returning how many
    /// intents that was. A held submit never reached the venue, so the strategy gets it back as
    /// `Rejected` (pushed to `rejected`) and frees its slot; a held cancel is dropped, because the
    /// market-wide `cancel_all` that follows at once covers it (and is retried until confirmed).
    fn hold_back(
        &self,
        intents: impl Iterator<Item = OrderIntent>,
        rejected: &mut Vec<ExecutionReport>,
    ) -> u64 {
        let mut held = 0;
        for intent in intents {
            held += 1;
            if !is_cancel_intent(&intent) {
                rejected.push(self.rejected_report(&intent, HELD_FOR_UNKNOWN.into()));
            }
        }
        held
    }

    /// The `Rejected` report the strategy gets for `intent` (under its own id).
    fn rejected_report(&self, intent: &OrderIntent, reason: String) -> ExecutionReport {
        ExecutionReport {
            client_order_id: intent.client_order_id,
            exchange_order_id: None,
            venue: intent.venue,
            symbol: intent.symbol,
            status: OrderStatus::Rejected,
            filled_qty: Qty::ZERO,
            avg_fill_price: None,
            fee_e8: 0,
            reject_reason: Some(reason),
            ts_wall_ns: self.clock.now_pair().1,
        }
    }

    /// Starts a venue resync beside the loop: it may wait on REST reads (and on Lighter hold a
    /// key's nonce lock across them) that must never stall market data or the strategy.
    fn spawn_resync(&self) -> JoinHandle<()> {
        let venue = Arc::clone(&self.venue);
        tokio::spawn(async move {
            if let Err(err) = venue.resync().await {
                error!(
                    error = %err,
                    "venue resync failed; affected submits stay rejected until it succeeds"
                );
            }
        })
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
        status: StatusOutput,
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
                self.log_status(status, equity, effective_loss_e8, stats);
            }
            Ok(ExperimentLatchStatus::Halted { reason }) => {
                error!(equity = %fmt_e8(equity), reason = %reason, "experiment loss cap breached");
            }
            Err(err) => {
                error!(error = %err, "experiment latch failed; the guard failed closed");
            }
        }
    }

    /// Operator status heartbeat on every equity check: a stdout line in text mode, one
    /// structured `info` event on [`OPERATOR_TARGET`] with `--log-format json`.
    fn log_status(
        &self,
        status: StatusOutput,
        equity_e8: i128,
        effective_loss_e8: i128,
        stats: &CanaryStats,
    ) {
        let position = self
            .guard
            .lock()
            .ledger()
            .position(self.venue_id, self.symbol)
            .map_or(Qty::ZERO, |p| p.qty());
        let latency = self.latency.lock().snapshot();
        let elapsed_s = self.started.elapsed().as_secs_f64();
        match status {
            StatusOutput::Text => println!(
                "[canary {:>7.1}s] equity={} loss={}/{} pos={} events={} submits={} fills={} rejects={} unknown_submits={} gateway_errors={} submit_rtt={} cancel_rtt={} first_fill={}",
                elapsed_s,
                fmt_e8(equity_e8),
                fmt_e8(effective_loss_e8),
                fmt_e8(self.max_loss_e8.into()),
                position,
                stats.events,
                stats.submits,
                stats.fills,
                stats.rejects,
                stats.unknown_submits,
                stats.gateway_errors,
                fmt_latency(&latency.submit),
                fmt_latency(&latency.cancel),
                fmt_latency(&latency.first_fill),
            ),
            StatusOutput::Structured => info!(
                target: OPERATOR_TARGET,
                experiment_id = %self.experiment_id,
                elapsed_s,
                equity = %fmt_e8(equity_e8),
                effective_loss = %fmt_e8(effective_loss_e8),
                max_loss = %fmt_e8(self.max_loss_e8.into()),
                position = %position,
                events = stats.events,
                submits = stats.submits,
                cancels = stats.cancels,
                fills = stats.fills,
                rejects = stats.rejects,
                unknown_submits = stats.unknown_submits,
                gateway_errors = stats.gateway_errors,
                submit_rtt_count = latency.submit.count,
                submit_rtt_p50_us = known_us(&latency.submit, latency.submit.p50_us),
                submit_rtt_p99_us = known_us(&latency.submit, latency.submit.p99_us),
                cancel_rtt_count = latency.cancel.count,
                cancel_rtt_p50_us = known_us(&latency.cancel, latency.cancel.p50_us),
                cancel_rtt_p99_us = known_us(&latency.cancel, latency.cancel.p99_us),
                first_fill_count = latency.first_fill.count,
                first_fill_p50_us = known_us(&latency.first_fill, latency.first_fill.p50_us),
                "canary status"
            ),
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

    /// Applies venue fills and reports to the guard, hands reports for this run's orders to the
    /// strategy under its own ids, and passes every fill the guard booked to the markouts.
    async fn drain(
        &self,
        strategy: &mut dyn Strategy,
        stats: &mut CanaryStats,
        obs: &mut CanaryObservers,
    ) {
        self.apply_venue_fills();
        let mut finished: Vec<ClientOrderId> = Vec::new();
        match self.guarded.poll_reports().await {
            Ok(reports) => {
                for mut report in reports {
                    if report.status.is_terminal() {
                        finished.push(report.client_order_id);
                    }
                    let Some(local) = self.cids.to_local(report.client_order_id) else {
                        stats.foreign_reports += 1;
                        warn!(
                            client_order_id = %report.client_order_id,
                            status = ?report.status,
                            foreign_reports = stats.foreign_reports,
                            "execution report for an order this run did not send; not passed to the strategy"
                        );
                        continue;
                    };
                    report.client_order_id = local;
                    strategy.on_execution_report(&report);
                }
            }
            Err(err) => {
                stats.gateway_errors += 1;
                error!(error = %err, "execution report poll failed");
            }
        }
        // Booked fills first: a terminal report's fill still times its order.
        for fill in self.take_booked_fills(stats) {
            obs.markouts.record_fill(fill);
        }
        if !finished.is_empty() {
            let mut latency = self.latency.lock();
            for wire in finished {
                latency.take_clock(wire);
            }
        }
    }

    /// Applies the fills the venue delivers outside its execution reports to the guard, which
    /// books each exactly once (see [`Self::take_booked_fills`]).
    fn apply_venue_fills(&self) {
        for fill in self.venue.drain_fills() {
            debug!(client_order_id = %fill.client_order_id, qty = %fill.qty, "venue fill");
            self.guarded.on_fill(&fill);
        }
    }

    /// Takes the fills the guard booked since the last call (venue fills and report-derived
    /// fills alike), logs each on [`OPERATOR_TARGET`] and times the order's first fill.
    fn take_booked_fills(&self, stats: &mut CanaryStats) -> Vec<Fill> {
        let fills = self.guarded.take_booked_fills();
        if fills.is_empty() {
            return fills;
        }
        let observed_mono_ns = self.clock.now_mono_ns();
        let mut latency = self.latency.lock();
        for fill in &fills {
            stats.fills += 1;
            latency.on_fill(fill.client_order_id, observed_mono_ns);
            info!(
                target: OPERATOR_TARGET,
                client_order_id = %fill.client_order_id,
                strategy_order_id = ?self.cids.to_local(fill.client_order_id).map(|c| c.0),
                venue = %fill.venue,
                side = ?fill.side,
                px = %fill.price,
                qty = %fill.qty,
                maker = fill.is_maker,
                fee_e8 = fill.fee_e8,
                "fill"
            );
        }
        fills
    }

    /// Sends one strategy intent through the risk-guarded gateway under its wire id.
    async fn route(&self, intent: OrderIntent) -> RouteOutcome {
        let local = intent.client_order_id;
        let out_of_range = || {
            GatewayError::InvalidRequest(format!(
                "strategy client_order_id {local} is outside this run's id range 1..{CID_LOCAL_SPAN}; restart the canary for a fresh range"
            ))
        };
        let started_mono_ns = self.clock.now_mono_ns();
        if is_cancel_intent(&intent) {
            let res = if local.0 == 0 {
                self.guarded.cancel_all(intent.venue, intent.symbol).await
            } else {
                match self.cids.to_wire(local) {
                    Some(wire) => {
                        self.guarded
                            .cancel(&[CancelRequest {
                                client_order_id: wire,
                                venue: intent.venue,
                                symbol: intent.symbol,
                            }])
                            .await
                    }
                    None => Err(out_of_range()),
                }
            };
            return match res {
                Ok(()) => {
                    let rtt_ns = self.clock.now_mono_ns().saturating_sub(started_mono_ns);
                    self.latency.lock().cancel.record_ns(rtt_ns);
                    RouteOutcome::Cancelled
                }
                Err(err) => {
                    warn!(client_order_id = %local, error = %err, "cancel failed");
                    RouteOutcome::CancelFailed
                }
            };
        }
        let result = match self.cids.to_wire(local) {
            Some(wire) => {
                // Clocked before the send: a fill can be booked before the ack returns.
                self.latency.lock().on_submit_sent(wire, started_mono_ns);
                let result = self
                    .guarded
                    .submit(&[OrderIntent {
                        client_order_id: wire,
                        ..intent
                    }])
                    .await;
                if matches!(&result, Err(err) if is_definitive_rejection(err)) {
                    self.latency.lock().take_clock(wire);
                }
                result.map(|_| ())
            }
            None => Err(out_of_range()),
        };
        let err = match result {
            Ok(()) => {
                let rtt_ns = self.clock.now_mono_ns().saturating_sub(started_mono_ns);
                self.latency.lock().submit.record_ns(rtt_ns);
                return RouteOutcome::Submitted;
            }
            Err(err) => err,
        };
        if !is_definitive_rejection(&err) {
            error!(
                client_order_id = %local,
                error = %err,
                "submit outcome unknown: the strategy keeps tracking the order and the market is cancelled so it cannot rest unmanaged"
            );
            return RouteOutcome::OutcomeUnknown;
        }
        warn!(client_order_id = %local, error = %err, "order rejected");
        // The venue never took the order (and the guard released its reservation): free the
        // strategy's slot.
        RouteOutcome::Rejected(self.rejected_report(&intent, err.to_string()))
    }

    /// Cancels every order on the traded market after a submit with an unknown outcome: if the
    /// order did reach the venue it cannot rest unmanaged (its terminal report reaches the
    /// strategy), and the guard releases the reservation it kept once the venue shows the market
    /// clear. Returns `true` once confirmed; it is retried until then.
    async fn cancel_market_after_unknown_submit(&self) -> bool {
        match self.guarded.cancel_all(self.venue_id, self.symbol).await {
            Ok(()) => {
                info!(
                    target: OPERATOR_TARGET,
                    "market cancelled after a submit with an unknown outcome; the venue shows no resting orders"
                );
                true
            }
            Err(err) => {
                error!(
                    error = %err,
                    "cancel_all after a submit with an unknown outcome failed; retrying"
                );
                false
            }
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
        obs: &mut CanaryObservers,
    ) -> Result<()> {
        info!(target: OPERATOR_TARGET, reason, "stopping canary: cancelling all orders");
        let cancelled = self.cancel_all_confirmed(timings).await;
        self.drain(strategy, stats, obs).await;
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

    /// Halt path: cancel every order (retrying until confirmed or the deadline), flush the last
    /// fills to the latch, log the halt summary, and return the error that makes `mm` exit
    /// [`RISK_HALT_EXIT_CODE`].
    async fn halt_and_exit(
        &self,
        reason: String,
        timings: &CanaryTimings,
        stats: &mut CanaryStats,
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
        self.flush_ledger_to_latch(stats).await;
        let path = self.state_path.clone();
        let latch_on_disk = tokio::task::spawn_blocking(move || read_latch_state(&path))
            .await
            .context("experiment state read task failed")
            .and_then(|read| read)
            .and_then(|state| state.context("experiment state file is missing"));
        self.log_halt_summary(&reason, confirmed, stats, latch_on_disk);
        RiskHaltExit { reason }.into()
    }

    /// Applies the venue's last fills and reports (e.g. fills that raced the halt's cancels) to
    /// the guard; `poll_reports` then persists the dirty ledger to the latch. The reports are not
    /// handed to the strategy: trading is over.
    async fn flush_ledger_to_latch(&self, stats: &mut CanaryStats) {
        self.apply_venue_fills();
        if let Err(err) = self.guarded.poll_reports().await {
            stats.gateway_errors += 1;
            error!(error = %err, "final execution report poll failed; the latch keeps the ledger it last persisted");
        }
        // Logged and counted; markouts no longer matter once trading is over.
        self.take_booked_fills(stats);
    }

    fn log_halt_summary(
        &self,
        reason: &str,
        cancel_confirmed: bool,
        stats: &CanaryStats,
        latch_on_disk: Result<ExperimentRiskState>,
    ) {
        let latch_on_disk = match latch_on_disk {
            Ok(state) if state.halted => format!(
                "HALTED ({}): this experiment id never trades again",
                state.halt_reason.as_deref().unwrap_or("no reason recorded")
            ),
            Ok(state) => format!(
                "NOT halted (effective loss {} of cap {}): this halt is in-memory only; exit 42 keeps systemd from restarting the engine, but a manual restart may trade this experiment id again",
                fmt_e8(state.effective_loss_e8()),
                fmt_e8(state.max_experiment_loss_e8.into())
            ),
            Err(err) => format!("UNREADABLE ({err:#}); inspect the state file by hand"),
        };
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
            latch_on_disk = %latch_on_disk,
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
            unknown_submits = stats.unknown_submits,
            exit_code = RISK_HALT_EXIT_CODE,
            "CANARY HALTED: trading stopped (see latch_on_disk for whether this experiment id can trade again)"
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

/// Resolves on `SIGINT`/`SIGTERM`, or once `seconds` (`0` = never) have elapsed.
async fn stop_signal(shutdown: &mut ShutdownSignal, seconds: u64) -> String {
    if seconds == 0 {
        return shutdown.recv().await.to_string();
    }
    tokio::select! {
        sig = shutdown.recv() => sig.to_string(),
        _ = tokio::time::sleep(Duration::from_secs(seconds)) => format!("--seconds {seconds} elapsed"),
    }
}

/// Market data for the strategy: the feed venues raced through [`MultiConnRacer`].
struct FeedPlan {
    registry: Arc<SymbolRegistry>,
    canonical_symbols: Vec<String>,
    venues: Vec<VenueId>,
    extra_streams: ExtraStreams,
    racer_cfg: RacerConfig,
}

pub async fn run(args: TradeArgs, status: StatusOutput) -> Result<()> {
    validate_conns(args.conns)?;
    let approval = std::env::var(LIVE_APPROVAL_ENV).ok();
    let plan = CanaryPlan::from_args(&args, approval.as_deref())?;
    ensure_not_already_halted(&plan.live_state_path)?;
    if plan.state_path != plan.live_state_path {
        ensure_not_already_halted(&plan.state_path)?;
    }
    // Fail closed on telemetry misconfiguration before any credential or connection.
    let telemetry = args.telemetry.plan()?;

    let instrument = args.instrument.to_spec()?;
    let (registry, canonical_symbols) = build_symbol_registry(std::slice::from_ref(&args.symbol))?;
    let symbol = registry
        .all_ids()
        .into_iter()
        .next()
        .context("symbol registry unexpectedly empty")?;
    let symbol_name = canonical_symbols
        .first()
        .cloned()
        .context("symbol registry unexpectedly empty")?;
    let mut venues = resolve_venues(&args.feeds)?;
    if !venues.contains(&plan.venue) {
        venues.push(plan.venue);
    }
    // The model must target exactly this venue and symbol; checked before any credential load.
    let signal_model = load_validated_signal_model(
        args.strategy,
        args.model.as_deref(),
        plan.venue,
        &symbol_name,
    )?;
    let extra_streams = resolve_model_extra_streams(plan.venue, signal_model.as_ref())?;
    ensure_model_venues(&mut venues, plan.venue, signal_model.as_ref(), status)?;
    if extra_streams.funding {
        match status {
            StatusOutput::Text => println!(
                "Note: auto-enabling live funding/mark stream for funding-dependent signal model on '{}'",
                plan.venue.as_str()
            ),
            StatusOutput::Structured => tracing::info!(
                target: OPERATOR_TARGET,
                event = "model_funding_stream_enabled",
                venue = plan.venue.as_str(),
                "auto-enabling live funding/mark stream for funding-dependent signal model"
            ),
        }
    }
    let strategy = build_strategy_with_config(
        args.strategy.as_str(),
        plan.venue,
        symbol,
        StrategyBuildConfig {
            instrument,
            signal_model,
        },
    )
    .context("failed to build the strategy")?;
    let feeds = FeedPlan {
        registry,
        canonical_symbols,
        venues,
        extra_streams,
        racer_cfg: RacerConfig {
            conns_per_venue: args.conns,
            pinned_ws_addrs: args.pin_ws.pinned_ws_addrs()?,
            ..RacerConfig::default()
        },
    };
    let clock = MonotonicClock::new();
    let reporting = Reporting {
        telemetry,
        record_out: args.record_out.clone(),
        status,
        symbol_name,
    };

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
            let venue = PaperVenue::new(
                PaperGateway::new(clock),
                plan.venue,
                symbol,
                start_equity_e8.into(),
            );
            trade(
                Arc::new(venue),
                &plan,
                symbol,
                strategy,
                feeds,
                reporting,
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
                reporting,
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
                reporting,
                args.seconds,
                clock,
            )
            .await
        }
    }
}

/// Reporting settings for [`trade`], validated before any credential or connection.
struct Reporting {
    telemetry: Option<TelemetryPlan>,
    record_out: Option<PathBuf>,
    status: StatusOutput,
    symbol_name: String,
}

#[allow(clippy::too_many_arguments)]
async fn trade<V: CanaryVenue>(
    venue: Arc<V>,
    plan: &CanaryPlan,
    symbol: SymbolId,
    mut strategy: Box<dyn Strategy>,
    feeds: FeedPlan,
    reporting: Reporting,
    seconds: u64,
    clock: MonotonicClock,
) -> Result<()> {
    let timings = PRODUCTION_TIMINGS;
    // Installed before the venue is touched: a signal during startup is held until the loop,
    // which then stops through its cancel_all instead of the process dying mid-startup.
    let mut shutdown = ShutdownSignal::install()?;
    // Before the venue is touched, so a bad --record-out fails before any order action.
    let tape = reporting
        .record_out
        .as_deref()
        .map(|dir| TickTape::start(dir, &feeds.registry))
        .transpose()?;
    let canary = start_canary(venue, plan, symbol, clock, &timings).await?;
    let adapters = adapters_for_venues_with(&feeds.venues, feeds.extra_streams)?;
    let racer = MultiConnRacer::new(
        feeds.racer_cfg,
        clock,
        feeds.registry,
        feeds.canonical_symbols,
        adapters,
    )
    .map_err(|e| anyhow!(e))?;
    // Started after every fallible setup step, so an early error never strands its sender task.
    let telemetry = reporting.telemetry.map(LiveTelemetry::launch).transpose()?;
    let status = reporting.status;
    let mut obs = CanaryObservers::new(telemetry, tape, status, reporting.symbol_name);
    let (mut events, racer_handle) = racer.start();
    match status {
        StatusOutput::Text => println!(
            "Canary trading ({:?}): experiment={} venue={} strategy={} cap=${} state={}",
            plan.mode,
            plan.experiment_id,
            plan.venue,
            strategy.name(),
            fmt_e8(plan.max_loss_e8.into()),
            plan.state_path.display()
        ),
        StatusOutput::Structured => info!(
            target: OPERATOR_TARGET,
            mode = ?plan.mode,
            experiment_id = %plan.experiment_id,
            venue = %plan.venue,
            strategy = strategy.name(),
            max_loss = %fmt_e8(plan.max_loss_e8.into()),
            state_path = %plan.state_path.display(),
            "canary trading"
        ),
    }

    let result = canary
        .run(
            strategy.as_mut(),
            &mut events,
            stop_signal(&mut shutdown, seconds),
            &timings,
            &mut obs,
            Some(&racer_handle),
        )
        .await;
    let race_stats = racer_handle.shutdown().await;
    // The last telemetry interval, then everything queued is flushed (bounded wait).
    obs.publish_telemetry(&canary, Some(&race_stats));
    if let Some(t) = obs.telemetry.take() {
        t.finish().await;
    }
    let tape = match obs.tape.take() {
        Some(tape) => tape.finish().await,
        None => Ok(()),
    };

    log_summary(&canary, plan, status, &result);
    result?;
    // Trading ended cleanly; a tape that failed to finalize still fails the command.
    tape
}

/// Final operator summary: outcome, PnL, counters and order latency.
fn log_summary<V: CanaryVenue>(
    canary: &Canary<V>,
    plan: &CanaryPlan,
    status: StatusOutput,
    result: &Result<CanaryStats>,
) {
    let (pnl, position) = {
        let g = canary.guard.lock();
        let position = g
            .ledger()
            .position(plan.venue, canary.symbol)
            .map_or(Qty::ZERO, |p| p.qty());
        (g.ledger().total_net_pnl_e8(), position)
    };
    let latency = canary.latency.lock().snapshot();
    let untracked = canary.guarded.untracked_fill_reports();
    let dropped_fills = canary.guarded.dropped_booked_fills();
    // A halt returns no counters (its halt summary logs them); a clean stop does.
    let (outcome, stats) = match result {
        Ok(stats) => ("stopped".to_string(), Some(stats)),
        Err(err) => (format!("{err:#}"), None),
    };
    match status {
        StatusOutput::Text => {
            let counters = stats.map_or_else(String::new, |s| {
                format!(
                    " (events={} submits={} cancels={} fills={} rejects={} unknown_submits={} gateway_errors={} foreign_reports={} intents_not_sent={})",
                    s.events,
                    s.submits,
                    s.cancels,
                    s.fills,
                    s.rejects,
                    s.unknown_submits,
                    s.gateway_errors,
                    s.foreign_reports,
                    s.intents_not_sent
                )
            });
            println!(
                "Canary stopped: experiment={} net_pnl={} position={} untracked_fill_reports={untracked} dropped_booked_fills={dropped_fills} outcome={outcome}{counters} submit_rtt={} cancel_rtt={} first_fill={}",
                plan.experiment_id,
                fmt_e8(pnl),
                position,
                fmt_latency(&latency.submit),
                fmt_latency(&latency.cancel),
                fmt_latency(&latency.first_fill),
            );
        }
        StatusOutput::Structured => info!(
            target: OPERATOR_TARGET,
            experiment_id = %plan.experiment_id,
            net_pnl = %fmt_e8(pnl),
            position = %position,
            untracked_fill_reports = untracked,
            dropped_booked_fills = dropped_fills,
            outcome = %outcome,
            events = stats.map(|s| s.events),
            submits = stats.map(|s| s.submits),
            cancels = stats.map(|s| s.cancels),
            fills = stats.map(|s| s.fills),
            rejects = stats.map(|s| s.rejects),
            unknown_submits = stats.map(|s| s.unknown_submits),
            gateway_errors = stats.map(|s| s.gateway_errors),
            foreign_reports = stats.map(|s| s.foreign_reports),
            intents_not_sent = stats.map(|s| s.intents_not_sent),
            submit_rtt_count = latency.submit.count,
            submit_rtt_p50_us = known_us(&latency.submit, latency.submit.p50_us),
            submit_rtt_p99_us = known_us(&latency.submit, latency.submit.p99_us),
            cancel_rtt_count = latency.cancel.count,
            cancel_rtt_p50_us = known_us(&latency.cancel, latency.cancel.p50_us),
            cancel_rtt_p99_us = known_us(&latency.cancel, latency.cancel.p99_us),
            first_fill_count = latency.first_fill.count,
            first_fill_p50_us = known_us(&latency.first_fill, latency.first_fill.p50_us),
            fill_clocks_evicted = latency.fill_clocks_evicted,
            "canary stopped"
        ),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use mm_core::{BookLevel, EventTimings, SCALE, Side, TimeInForce};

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
        /// Equity once `cancel_all` was called (simulates a loss surfacing during shutdown).
        equity_after_cancel_all: Option<i128>,
        /// Every read after the first (startup) one never returns.
        hang_after_first_read: bool,
        reads: AtomicUsize,
        resting_orders: Mutex<usize>,
        cancel_all_clears_orders: bool,
        /// `cancel_all` never confirms.
        cancel_all_fails: bool,
        /// The next this-many `cancel_all` calls fail (then they confirm).
        cancel_all_failures: AtomicUsize,
        /// When each `cancel_all` was called.
        cancel_all_times: Mutex<Vec<Instant>>,
        position: VenuePosition,
        /// Every submit fails with this error (nothing is recorded as sent).
        submit_error: Option<fn() -> GatewayError>,
        /// Every resync never returns.
        resync_hangs: bool,
        /// Venue fills delivered once `cancel_all` was called (fills racing a halt's cancels).
        fills_after_cancel_all: Mutex<Vec<Fill>>,
        /// Reports `poll_reports` returns next; every accepted order queues a `New` report.
        reports: Mutex<Vec<ExecutionReport>>,
        submits: Mutex<Vec<OrderIntent>>,
        cancel_alls: AtomicUsize,
        /// How long each submit takes once recorded as sent (a venue round trip).
        submit_delay: Duration,
        /// Every accepted order also fills completely, reported only through a cumulative
        /// `Filled` execution report (Lighter-style: no separate `Fill`).
        fill_on_submit: bool,
        /// Order of venue calls, shared with the test strategy's market-data log.
        timeline: Arc<Mutex<Vec<String>>>,
    }

    impl ScriptedVenue {
        fn with_equity(equity: Vec<Option<i128>>) -> Self {
            Self {
                equity: Mutex::new(equity.into()),
                equity_after_submit: None,
                equity_after_cancel_all: None,
                hang_after_first_read: false,
                reads: AtomicUsize::new(0),
                resting_orders: Mutex::new(0),
                cancel_all_clears_orders: true,
                cancel_all_fails: false,
                cancel_all_failures: AtomicUsize::new(0),
                cancel_all_times: Mutex::new(Vec::new()),
                position: FLAT,
                submit_error: None,
                resync_hangs: false,
                fills_after_cancel_all: Mutex::new(Vec::new()),
                reports: Mutex::new(Vec::new()),
                submits: Mutex::new(Vec::new()),
                cancel_alls: AtomicUsize::new(0),
                submit_delay: Duration::ZERO,
                fill_on_submit: false,
                timeline: Arc::default(),
            }
        }

        fn timeline(&self) -> Vec<String> {
            self.timeline.lock().clone()
        }
    }

    /// Index of the first `entry` in `timeline`.
    fn at(timeline: &[String], entry: &str) -> usize {
        timeline
            .iter()
            .position(|e| e == entry)
            .unwrap_or_else(|| panic!("{entry:?} missing from {timeline:?}"))
    }

    fn report(cid: ClientOrderId, status: OrderStatus) -> ExecutionReport {
        ExecutionReport {
            client_order_id: cid,
            exchange_order_id: None,
            venue: VENUE,
            symbol: SYMBOL,
            status,
            filled_qty: Qty::ZERO,
            avg_fill_price: None,
            fee_e8: 0,
            reject_reason: None,
            ts_wall_ns: 1,
        }
    }

    #[async_trait]
    impl ExecutionGateway for ScriptedVenue {
        async fn submit(&self, intents: &[OrderIntent]) -> Result<Vec<OrderAck>, GatewayError> {
            if let Some(error) = self.submit_error {
                self.timeline.lock().push("submit:error".into());
                return Err(error());
            }
            self.submits.lock().extend_from_slice(intents);
            self.timeline.lock().push("submit:start".into());
            if !self.submit_delay.is_zero() {
                tokio::time::sleep(self.submit_delay).await;
            }
            self.timeline.lock().push("submit:end".into());
            let mut reports = self.reports.lock();
            Ok(intents
                .iter()
                .map(|i| {
                    reports.push(report(i.client_order_id, OrderStatus::New));
                    if self.fill_on_submit {
                        reports.push(ExecutionReport {
                            filled_qty: i.qty,
                            avg_fill_price: Some(i.price),
                            fee_e8: SCALE / 100,
                            ..report(i.client_order_id, OrderStatus::Filled)
                        });
                    }
                    OrderAck {
                        client_order_id: i.client_order_id,
                        exchange_order_id: None,
                        ack_mono_ns: 1,
                    }
                })
                .collect())
        }

        async fn cancel(&self, _cancels: &[CancelRequest]) -> Result<(), GatewayError> {
            self.timeline.lock().push("cancel".into());
            Ok(())
        }

        async fn cancel_all(&self, _venue: VenueId, _symbol: SymbolId) -> Result<(), GatewayError> {
            self.timeline.lock().push("cancel_all".into());
            self.cancel_all_times.lock().push(Instant::now());
            self.cancel_alls.fetch_add(1, Ordering::SeqCst);
            let scripted_failure = self
                .cancel_all_failures
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok();
            if self.cancel_all_fails || scripted_failure {
                return Err(GatewayError::Timeout("scripted cancel_all failure".into()));
            }
            if self.cancel_all_clears_orders {
                *self.resting_orders.lock() = 0;
            }
            Ok(())
        }

        async fn poll_reports(&self) -> Result<Vec<ExecutionReport>, GatewayError> {
            Ok(std::mem::take(&mut *self.reports.lock()))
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
            if let Some(after) = self.equity_after_cancel_all
                && self.cancel_alls.load(Ordering::SeqCst) > 0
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
            if self.cancel_alls.load(Ordering::SeqCst) == 0 {
                return Vec::new();
            }
            std::mem::take(&mut *self.fills_after_cancel_all.lock())
        }

        fn on_market_event(&self, _event: &NormalizedEvent) {}

        async fn resync(&self) -> Result<(), GatewayError> {
            if self.resync_hangs {
                std::future::pending::<()>().await;
            }
            Ok(())
        }
    }

    /// Bids once (strategy-local id 1), 0.1 below the first BBO's bid, for 1 unit; then only
    /// watches, recording every execution report it receives.
    #[derive(Default)]
    struct BidOnce {
        sent: bool,
        reports: Vec<ExecutionReport>,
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

        fn on_execution_report(&mut self, report: &ExecutionReport) {
            self.reports.push(report.clone());
        }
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

    fn quiet_observers() -> CanaryObservers {
        CanaryObservers::new(None, None, StatusOutput::Text, "NET-USDC".into())
    }

    impl<V: CanaryVenue> Canary<V> {
        /// [`Canary::run`] with no telemetry, tape or racer.
        async fn run_unobserved(
            &self,
            strategy: &mut dyn Strategy,
            events: &mut mpsc::Receiver<NormalizedEvent>,
            stop: impl Future<Output = String>,
            timings: &CanaryTimings,
        ) -> Result<CanaryStats> {
            self.run(
                strategy,
                events,
                stop,
                timings,
                &mut quiet_observers(),
                None,
            )
            .await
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

        let err = within_5s(canary.run_unobserved(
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

        let err = within_5s(canary.run_unobserved(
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

        let err = within_5s(canary.run_unobserved(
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
    async fn startup_cancels_resting_orders_then_refuses_an_inherited_position() {
        let dir = TempDir::new("startup_inherited");
        let plan = plan(&dir);
        let venue = Arc::new(ScriptedVenue {
            resting_orders: Mutex::new(2),
            position: VenuePosition {
                qty: Qty::from_raw(-SCALE / 2),
                avg_entry_price: Price::from_raw(100 * SCALE),
            },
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
        .expect("an open venue position must block startup");

        assert!(
            format!("{err:#}").contains("Flatten the position"),
            "{err:#}"
        );
        assert!(
            halt_reason(&err).is_none(),
            "flattening fixes it: not a halt"
        );
        assert_eq!(
            venue.cancel_alls.load(Ordering::SeqCst),
            1,
            "orphans are still cancelled"
        );
        assert!(venue.submits.lock().is_empty());
    }

    #[tokio::test]
    async fn a_loss_booked_while_the_engine_was_down_exits_42_at_startup_without_an_order() {
        let dir = TempDir::new("startup_loss");
        let plan = plan(&dir);
        // An earlier run fixed the experiment's baseline at $1000 ...
        drop(
            ExperimentRiskLatch::open(ExperimentLatchConfig {
                state_path: plan.state_path.clone(),
                experiment_id: plan.experiment_id.clone(),
                max_experiment_loss_e8: plan.max_loss_e8,
                start_equity_e8: 1000 * USD,
            })
            .unwrap(),
        );
        // ... and the account lost $40 while the engine was down.
        let venue = Arc::new(ScriptedVenue::with_equity(vec![Some(960 * USD)]));

        let err = start_canary(
            Arc::clone(&venue),
            &plan,
            SYMBOL,
            MonotonicClock::new(),
            &FAST,
        )
        .await
        .err()
        .expect("a $40 loss must not start trading");

        assert_eq!(crate::exit_status_for(&err), 42, "{err:#}");
        assert!(halt_reason(&err).is_some_and(|r| r.contains("experiment loss")));
        assert!(venue.submits.lock().is_empty());
        let state = read_state(&plan.state_path);
        assert!(state.halted, "the breach must be persisted: {state:?}");
        assert_eq!(state.latest_equity_e8, Some(960 * USD));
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
        let stats =
            within_5s(canary.run_unobserved(&mut BidOnce::default(), &mut events, stop, &FAST))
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

    /// Starts a canary on `venue`, feeds it one BBO and stops it after 50ms.
    async fn bid_once_then_stop(
        venue: &Arc<ScriptedVenue>,
        plan: &CanaryPlan,
    ) -> (Result<CanaryStats>, BidOnce) {
        let clock = MonotonicClock::new();
        let canary = start_canary(Arc::clone(venue), plan, SYMBOL, clock, &FAST)
            .await
            .unwrap();
        let (tx, mut events) = mpsc::channel(8);
        tx.send(bbo(&clock)).await.unwrap();
        let mut strategy = BidOnce::default();
        let stop = async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            "SIGTERM".to_string()
        };
        let result =
            within_5s(canary.run_unobserved(&mut strategy, &mut events, stop, &FAST)).await;
        (result, strategy)
    }

    #[test]
    fn runs_started_a_millisecond_apart_use_disjoint_wire_ids_that_fit_both_venues() {
        let first = CidMap::for_startup(1_765_000_000_000).unwrap();
        let next = CidMap::for_startup(1_765_000_000_001).unwrap();
        let last_local = ClientOrderId(CID_LOCAL_SPAN - 1);
        let first_max = first.to_wire(last_local).unwrap();
        let next_min = next.to_wire(ClientOrderId(1)).unwrap();
        assert!(first_max < next_min, "{first_max} vs {next_min}");
        assert_eq!(
            first.to_local(next_min),
            None,
            "never credited to the other run"
        );
        assert_eq!(next.to_local(first_max), None);
        for local in [ClientOrderId(1), ClientOrderId(77), last_local] {
            assert_eq!(first.to_local(first.to_wire(local).unwrap()), Some(local));
        }
        assert_eq!(first.to_wire(ClientOrderId(0)), None);
        assert_eq!(first.to_wire(ClientOrderId(CID_LOCAL_SPAN)), None);

        // The latest start that still has a full range tops out at exactly i64::MAX (Lighter),
        // which Gate's `t-<id>` text also fits in 28 bytes.
        let last_ms = (i64::MAX as u64) / CID_LOCAL_SPAN;
        let wire = CidMap::for_startup(last_ms)
            .unwrap()
            .to_wire(last_local)
            .unwrap();
        assert_eq!(wire.0, i64::MAX as u64);
        assert!(format!("t-{}", wire.0).len() <= 28);
        assert!(CidMap::for_startup(last_ms + 1).is_err());
        assert!(CidMap::for_startup(0).is_err());
    }

    #[tokio::test]
    async fn every_run_sends_its_own_wire_ids_and_the_strategy_gets_reports_under_its_ids() {
        let dir = TempDir::new("cid_runs");
        let plan = plan(&dir);
        let mut wire_ids = Vec::new();
        for run in 0..2 {
            let venue = Arc::new(ScriptedVenue::with_equity(vec![Some(1000 * USD)]));
            // A late report for an order this run never sent (e.g. the previous run's).
            venue
                .reports
                .lock()
                .push(report(ClientOrderId(1), OrderStatus::Canceled));

            let (result, strategy) = bid_once_then_stop(&venue, &plan).await;

            let stats = result.unwrap();
            let sent = venue.submits.lock()[0].client_order_id;
            assert_ne!(
                sent,
                ClientOrderId(1),
                "run {run}: the strategy's id went out raw"
            );
            assert!(sent.0 <= i64::MAX as u64);
            assert_eq!(
                strategy
                    .reports
                    .iter()
                    .map(|r| (r.client_order_id, r.status))
                    .collect::<Vec<_>>(),
                vec![(ClientOrderId(1), OrderStatus::New)],
                "run {run}: only this run's report, under the strategy's own id"
            );
            assert_eq!(stats.foreign_reports, 1);
            wire_ids.push(sent);
            // A restart takes far longer than a millisecond.
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        assert_ne!(wire_ids[0], wire_ids[1], "a restart reused a wire id");
    }

    #[tokio::test]
    async fn a_submit_with_an_unknown_outcome_stays_with_the_strategy_and_cancels_the_market() {
        let dir = TempDir::new("unknown_submit");
        let venue = Arc::new(ScriptedVenue {
            submit_error: Some(|| GatewayError::Timeout("sendtxbatch reply lost".into())),
            ..ScriptedVenue::with_equity(vec![Some(1000 * USD)])
        });

        let (result, strategy) = bid_once_then_stop(&venue, &plan(&dir)).await;

        let stats = result.unwrap();
        assert_eq!((stats.unknown_submits, stats.rejects), (1, 0));
        assert!(
            strategy.reports.is_empty(),
            "the order may be live: it must not be reported rejected: {:?}",
            strategy.reports
        );
        assert_eq!(
            venue.cancel_alls.load(Ordering::SeqCst),
            2,
            "one cancel_all settles the unknown order, one is the shutdown's"
        );
    }

    /// Bids 0.1 below every BBO's bid under a fresh strategy-local id (1, 2, ...), first
    /// cancelling its first bid on the BBO with `seq == 3`; records every execution report.
    #[derive(Default)]
    struct BidEveryBbo {
        last_id: u64,
        reports: Vec<ExecutionReport>,
    }

    impl Strategy for BidEveryBbo {
        fn name(&self) -> &str {
            "bid-every-bbo"
        }

        fn on_event(&mut self, event: &NormalizedEvent, out: &mut Vec<OrderIntent>) {
            if let MarketEvent::Bbo { bid_px, .. } = event.payload {
                if event.seq == 3 {
                    out.push(OrderIntent {
                        client_order_id: ClientOrderId(1),
                        venue: VENUE,
                        symbol: SYMBOL,
                        side: Side::Bid,
                        price: Price::from_raw(0),
                        qty: Qty::from_raw(0),
                        tif: TimeInForce::PostOnly,
                        reduce_only: false,
                        created_mono_ns: 1,
                    });
                }
                self.last_id += 1;
                out.push(OrderIntent {
                    client_order_id: ClientOrderId(self.last_id),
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

        fn on_execution_report(&mut self, report: &ExecutionReport) {
            self.reports.push(report.clone());
        }
    }

    #[tokio::test]
    async fn an_unknown_submit_holds_new_orders_until_its_cancel_all_confirms_retrying_per_risk_tick()
     {
        let dir = TempDir::new("unknown_hold");
        let plan = plan(&dir);
        let clock = MonotonicClock::new();
        // Every submit times out (outcome unknown) and the first cancel_all that should settle
        // it fails in the same venue hiccup.
        let venue = Arc::new(ScriptedVenue {
            submit_error: Some(|| GatewayError::Timeout("order reply lost".into())),
            cancel_all_failures: AtomicUsize::new(1),
            ..ScriptedVenue::with_equity(vec![Some(1000 * USD)])
        });
        let timings = CanaryTimings {
            risk_tick: Duration::from_millis(60),
            ..FAST
        };
        let canary = start_canary(Arc::clone(&venue), &plan, SYMBOL, clock, &timings)
            .await
            .unwrap();
        // Three more BBOs arrive right behind the first, long before the next risk tick.
        let (tx, mut events) = mpsc::channel(8);
        for seq in 1..=4 {
            tx.send(bbo_seq(&clock, seq)).await.unwrap();
        }
        let mut strategy = BidEveryBbo::default();
        let stop = async {
            tokio::time::sleep(Duration::from_millis(90)).await;
            "SIGTERM".to_string()
        };

        let stats = within_5s(canary.run_unobserved(&mut strategy, &mut events, stop, &timings))
            .await
            .unwrap();

        // One submit, then only cancels: the failed settle is retried on the next risk tick,
        // after the strategy's own cancel (it only reduces risk), then the shutdown's cancel_all.
        assert_eq!(
            venue.timeline(),
            [
                "submit:error",
                "cancel_all",
                "cancel",
                "cancel_all",
                "cancel_all"
            ],
            "nothing may be submitted next to an order whose outcome is unknown"
        );
        let times = venue.cancel_all_times.lock().clone();
        assert!(
            times[1] - times[0] >= Duration::from_millis(40),
            "the settle retry waits for a risk tick: {:?}",
            times[1] - times[0]
        );
        assert_eq!(
            (
                stats.submits,
                stats.unknown_submits,
                stats.cancels,
                stats.intents_not_sent
            ),
            (1, 1, 1, 3)
        );
        // The held submits never left: the strategy gets them back to free its slots; the
        // unknown one stays with it.
        let rejected: Vec<_> = strategy
            .reports
            .iter()
            .map(|r| (r.client_order_id.0, r.status))
            .collect();
        assert_eq!(
            rejected,
            [2, 3, 4].map(|id| (id, OrderStatus::Rejected)),
            "{:?}",
            strategy.reports
        );
    }

    #[tokio::test]
    async fn the_rest_of_a_batch_after_an_unknown_submit_is_held_back_and_the_market_cancelled() {
        let dir = TempDir::new("unknown_batch");
        let plan = plan(&dir);
        let clock = MonotonicClock::new();
        let venue = Arc::new(ScriptedVenue {
            submit_error: Some(|| GatewayError::Connection("socket reset mid-submit".into())),
            ..ScriptedVenue::with_equity(vec![Some(1000 * USD)])
        });
        let canary = start_canary(Arc::clone(&venue), &plan, SYMBOL, clock, &FAST)
            .await
            .unwrap();
        let (tx, mut events) = mpsc::channel(8);
        tx.send(bbo(&clock)).await.unwrap();
        // One event emits [cancel_all, bid 1, ask 2].
        let mut strategy = CancelThenQuote::new(&venue);
        let stop = async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            "SIGTERM".to_string()
        };

        let stats = within_5s(canary.run_unobserved(&mut strategy, &mut events, stop, &FAST))
            .await
            .unwrap();

        let calls: Vec<_> = venue
            .timeline()
            .into_iter()
            .filter(|e| !e.starts_with("event:"))
            .collect();
        assert_eq!(
            calls,
            ["cancel_all", "submit:error", "cancel_all", "cancel_all"],
            "the ask never went out; the settle cancel_all came straight after the bid"
        );
        assert_eq!((stats.unknown_submits, stats.intents_not_sent), (1, 1));
        let reports: Vec<_> = strategy
            .reports
            .iter()
            .map(|r| (r.client_order_id.0, r.status))
            .collect();
        assert_eq!(reports, [(2, OrderStatus::Rejected)]);
    }

    #[tokio::test]
    async fn a_definitive_submit_rejection_frees_the_strategy_slot_without_cancelling() {
        let dir = TempDir::new("rejected_submit");
        let venue = Arc::new(ScriptedVenue {
            submit_error: Some(|| GatewayError::Rejected("post-only would cross".into())),
            ..ScriptedVenue::with_equity(vec![Some(1000 * USD)])
        });

        let (result, strategy) = bid_once_then_stop(&venue, &plan(&dir)).await;

        let stats = result.unwrap();
        assert_eq!((stats.rejects, stats.unknown_submits), (1, 0));
        assert_eq!(
            strategy
                .reports
                .iter()
                .map(|r| (r.client_order_id, r.status))
                .collect::<Vec<_>>(),
            vec![(ClientOrderId(1), OrderStatus::Rejected)]
        );
        assert_eq!(
            venue.cancel_alls.load(Ordering::SeqCst),
            1,
            "only the shutdown cancels"
        );
    }

    #[tokio::test]
    async fn a_venue_resync_that_never_returns_does_not_stall_trading_or_shutdown() {
        let dir = TempDir::new("resync_hung");
        let venue = Arc::new(ScriptedVenue {
            resync_hangs: true,
            ..ScriptedVenue::with_equity(vec![Some(1000 * USD)])
        });

        let (result, _) = bid_once_then_stop(&venue, &plan(&dir)).await;

        assert_eq!(result.unwrap().submits, 1);
        assert_eq!(venue.submits.lock().len(), 1);
    }

    #[tokio::test]
    async fn a_cap_breach_found_while_stopping_exits_42_even_though_the_stop_failed() {
        let dir = TempDir::new("stop_breach");
        let plan = plan(&dir);
        let clock = MonotonicClock::new();
        let venue = Arc::new(ScriptedVenue {
            cancel_all_fails: true,
            // The shutdown's final equity read shows a $40 loss.
            equity_after_cancel_all: Some(960 * USD),
            ..ScriptedVenue::with_equity(vec![Some(1000 * USD)])
        });
        let canary = start_canary(Arc::clone(&venue), &plan, SYMBOL, clock, &FAST)
            .await
            .unwrap();
        let (_tx, mut events) = mpsc::channel::<NormalizedEvent>(8);
        let stop = async {
            tokio::time::sleep(Duration::from_millis(30)).await;
            "SIGTERM".to_string()
        };

        let err =
            within_5s(canary.run_unobserved(&mut BidOnce::default(), &mut events, stop, &FAST))
                .await
                .expect_err("an unconfirmed shutdown with a breached cap must fail");

        assert_eq!(crate::exit_status_for(&err), 42, "{err:#}");
        assert!(halt_reason(&err).is_some_and(|r| r.contains("experiment loss")));
        assert!(read_state(&plan.state_path).halted);
        assert!(
            venue.cancel_alls.load(Ordering::SeqCst) > FAST.cancel_attempts as usize,
            "the halt kept retrying the cancel after the stop gave up"
        );
    }

    #[tokio::test]
    async fn a_halt_persists_fills_that_raced_its_cancels_before_exiting() {
        let dir = TempDir::new("halt_flush");
        let plan = plan(&dir);
        let clock = MonotonicClock::new();
        let venue = Arc::new(ScriptedVenue {
            fills_after_cancel_all: Mutex::new(vec![Fill {
                client_order_id: ClientOrderId(1),
                exchange_order_id: None,
                venue: VENUE,
                symbol: SYMBOL,
                side: Side::Bid,
                price: Price::from_raw(100 * SCALE),
                qty: Qty::from_raw(SCALE),
                fee_e8: SCALE / 4,
                is_maker: true,
                fill_wall_ns: 1,
            }]),
            // Equity becomes unverifiable: an in-memory halt, below the persistent cap.
            ..ScriptedVenue::with_equity(vec![Some(1000 * USD), None])
        });
        let canary = start_canary(Arc::clone(&venue), &plan, SYMBOL, clock, &FAST)
            .await
            .unwrap();
        let (_tx, mut events) = mpsc::channel::<NormalizedEvent>(8);

        let err = within_5s(canary.run_unobserved(
            &mut BidOnce::default(),
            &mut events,
            std::future::pending(),
            &FAST,
        ))
        .await
        .expect_err("an unverifiable cap must halt");

        assert!(halt_reason(&err).is_some_and(|r| r.contains("equity unverifiable")));
        let state = read_state(&plan.state_path);
        assert_eq!(
            state.cumulative_fees_e8,
            i128::from(SCALE / 4),
            "the fill that arrived during the halt must reach the latch"
        );
        assert!(
            !state.halted,
            "a staleness halt does not latch the experiment"
        );
    }

    fn lighter_positions(json: &str) -> Vec<LighterAccountPosition> {
        serde_json::from_str(json).unwrap()
    }

    #[test]
    fn lighter_positions_are_signed_by_their_sign_and_ambiguous_ones_fail_loudly() {
        let short = lighter_positions(
            r#"[{"market_id":2,"symbol":"ETH","position":"3.0","sign":1,"avg_entry_price":"2000"},
                {"market_id":14793,"symbol":"NET","position":"0.50","sign":-1,"avg_entry_price":"100.5"}]"#,
        );
        assert_eq!(
            lighter_traded_position(14_793, &short).unwrap(),
            VenuePosition {
                qty: Qty::from_raw(-SCALE / 2),
                avg_entry_price: Price::from_raw(10_050_000_000),
            }
        );

        // Flat: no sign and no entry price to read.
        let flat = lighter_positions(
            r#"[{"market_id":1,"position":"0.00","sign":0,"avg_entry_price":""}]"#,
        );
        assert_eq!(lighter_traded_position(1, &flat).unwrap(), FLAT);

        let unsigned = lighter_positions(
            r#"[{"market_id":1,"position":"0.5","sign":0,"avg_entry_price":"100"}]"#,
        );
        let twice = lighter_positions(
            r#"[{"market_id":1,"position":"0.5","sign":1,"avg_entry_price":"100"},
                {"market_id":1,"position":"0.2","sign":-1,"avg_entry_price":"101"}]"#,
        );
        for (name, positions) in [("size without sign", unsigned), ("two entries", twice)] {
            let res = lighter_traded_position(1, &positions);
            assert!(
                matches!(res, Err(GatewayError::Internal(_))),
                "{name}: {res:?}"
            );
        }
    }

    #[test]
    fn gate_positions_scale_by_the_contract_size_and_a_hedged_account_fails_loudly() {
        let gate = |json: &str| serde_json::from_str::<Vec<GateRestPosition>>(json).unwrap();
        let tenth = SCALE / 10;

        let short = gate(r#"[{"contract":"NET_USDT","size":-3,"entry_price":"100"}]"#);
        assert_eq!(
            gate_traded_position("NET_USDT", tenth, &short).unwrap(),
            VenuePosition {
                qty: Qty::from_raw(-3 * tenth),
                avg_entry_price: Price::from_raw(100 * SCALE),
            }
        );

        let one_leg_open = gate(
            r#"[{"contract":"NET_USDT","size":2,"entry_price":"100","mode":"dual_long"},
                {"contract":"NET_USDT","size":0,"entry_price":"0","mode":"dual_short"}]"#,
        );
        assert_eq!(
            gate_traded_position("NET_USDT", tenth, &one_leg_open)
                .unwrap()
                .qty,
            Qty::from_raw(2 * tenth)
        );

        let hedged = gate(
            r#"[{"contract":"NET_USDT","size":2,"entry_price":"100","mode":"dual_long"},
                {"contract":"NET_USDT","size":-1,"entry_price":"101","mode":"dual_short"}]"#,
        );
        let res = gate_traded_position("NET_USDT", tenth, &hedged);
        assert!(matches!(res, Err(GatewayError::Internal(_))), "{res:?}");
    }

    #[tokio::test]
    async fn dry_run_equity_marks_to_book_snapshots_and_completed_delta_batches() {
        let clock = MonotonicClock::new();
        let venue = PaperVenue::new(PaperGateway::new(clock), VENUE, SYMBOL, 1000 * USD);
        venue.account.lock().ledger.apply_fill(&Fill {
            client_order_id: ClientOrderId(1),
            exchange_order_id: None,
            venue: VENUE,
            symbol: SYMBOL,
            side: Side::Bid,
            price: Price::from_raw(100 * SCALE),
            qty: Qty::from_raw(SCALE),
            fee_e8: 0,
            is_maker: true,
            fill_wall_ns: 1,
        });
        let px = |cents: i64| cents * SCALE / 100;
        let event = |seq, payload| NormalizedEvent {
            venue: VENUE,
            symbol: SYMBOL,
            seq,
            timings: EventTimings::from_wire(1, 1, 0),
            payload,
        };
        let delta = |side, price, qty, is_last_in_batch| MarketEvent::BookDelta {
            side,
            price,
            qty,
            is_last_in_batch,
        };

        venue.on_market_event(&event(
            1,
            MarketEvent::BookSnapshot {
                bids: vec![BookLevel {
                    price: px(10_090),
                    qty: SCALE,
                }],
                asks: vec![BookLevel {
                    price: px(10_110),
                    qty: SCALE,
                }],
            },
        ));
        assert_eq!(
            venue.fetch_equity_e8().await.unwrap(),
            1001 * USD,
            "mid 101.00"
        );

        // A half-applied batch is not a book: the mark waits for its last delta.
        venue.on_market_event(&event(2, delta(Side::Bid, px(10_150), SCALE, false)));
        venue.on_market_event(&event(3, delta(Side::Ask, px(10_210), SCALE, false)));
        assert_eq!(venue.fetch_equity_e8().await.unwrap(), 1001 * USD);
        venue.on_market_event(&event(4, delta(Side::Ask, px(10_110), 0, true)));
        assert_eq!(
            venue.fetch_equity_e8().await.unwrap(),
            1001 * USD + 80 * USD / 100,
            "mid (101.50 + 102.10) / 2 = 101.80"
        );
    }

    #[test]
    fn lighter_symbols_must_quote_a_usd_stablecoin() {
        let (registry, _) = build_symbol_registry(&[
            "NET-USDC".to_string(),
            "NET-USDT".to_string(),
            "NET-EUR".to_string(),
        ])
        .unwrap();
        let id = |name: &str| {
            registry
                .all_ids()
                .into_iter()
                .find(|id| registry.name(*id) == Some(name))
                .unwrap()
        };
        assert_eq!(lighter_perp_base(&registry, id("NET-USDC")).unwrap(), "NET");
        assert_eq!(lighter_perp_base(&registry, id("NET-USDT")).unwrap(), "NET");
        let err = lighter_perp_base(&registry, id("NET-EUR")).unwrap_err();
        assert!(format!("{err:#}").contains("USDC or USDT"), "{err:#}");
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

    /// On the first BBO cancels everything, then quotes both sides (local ids 1 and 2); logs
    /// every market event it sees into the venue's timeline.
    struct CancelThenQuote {
        timeline: Arc<Mutex<Vec<String>>>,
        quoted: bool,
        reports: Vec<ExecutionReport>,
    }

    impl CancelThenQuote {
        fn new(venue: &ScriptedVenue) -> Self {
            Self {
                timeline: Arc::clone(&venue.timeline),
                quoted: false,
                reports: Vec::new(),
            }
        }
    }

    impl Strategy for CancelThenQuote {
        fn name(&self) -> &str {
            "cancel-then-quote"
        }

        fn on_event(&mut self, event: &NormalizedEvent, out: &mut Vec<OrderIntent>) {
            self.timeline.lock().push(format!("event:{}", event.seq));
            let MarketEvent::Bbo { bid_px, ask_px, .. } = event.payload else {
                return;
            };
            if std::mem::replace(&mut self.quoted, true) {
                return;
            }
            let order = |cid: u64, side, price: i64, qty: i64| OrderIntent {
                client_order_id: ClientOrderId(cid),
                venue: VENUE,
                symbol: SYMBOL,
                side,
                price: Price::from_raw(price),
                qty: Qty::from_raw(qty),
                tif: TimeInForce::PostOnly,
                reduce_only: false,
                created_mono_ns: 1,
            };
            out.push(order(0, Side::Bid, 0, 0));
            out.push(order(1, Side::Bid, bid_px - SCALE / 10, SCALE / 10));
            out.push(order(2, Side::Ask, ask_px + SCALE / 10, SCALE / 10));
        }

        fn on_execution_report(&mut self, report: &ExecutionReport) {
            self.reports.push(report.clone());
        }
    }

    fn bbo_seq(clock: &MonotonicClock, seq: u64) -> NormalizedEvent {
        NormalizedEvent { seq, ..bbo(clock) }
    }

    #[tokio::test]
    async fn market_data_keeps_flowing_while_orders_wait_on_the_venue_and_go_out_in_order() {
        let dir = TempDir::new("nonblocking_dispatch");
        let plan = plan(&dir);
        let clock = MonotonicClock::new();
        let venue = Arc::new(ScriptedVenue {
            submit_delay: Duration::from_millis(80),
            ..ScriptedVenue::with_equity(vec![Some(1000 * USD)])
        });
        let canary = start_canary(Arc::clone(&venue), &plan, SYMBOL, clock, &FAST)
            .await
            .unwrap();
        let (tx, mut events) = mpsc::channel(8);
        for seq in 1..=4 {
            tx.send(bbo_seq(&clock, seq)).await.unwrap();
        }
        let mut strategy = CancelThenQuote::new(&venue);
        let stop = async {
            tokio::time::sleep(Duration::from_millis(400)).await;
            "SIGTERM".to_string()
        };

        let stats = within_5s(canary.run_unobserved(&mut strategy, &mut events, stop, &FAST))
            .await
            .unwrap();

        let timeline = venue.timeline();
        // The strategy saw every later event while the first quote waited on the venue.
        assert!(
            at(&timeline, "event:4") < at(&timeline, "submit:end"),
            "market data stalled behind a venue round trip: {timeline:?}"
        );
        // Emission order is kept: the cancel_all, then the bid, then the ask.
        assert!(at(&timeline, "cancel_all") < at(&timeline, "submit:start"));
        let sent: Vec<_> = venue
            .submits
            .lock()
            .iter()
            .map(|i| canary.cids.to_local(i.client_order_id))
            .collect();
        assert_eq!(sent, vec![Some(ClientOrderId(1)), Some(ClientOrderId(2))]);
        assert_eq!((stats.events, stats.submits, stats.cancels), (4, 2, 1));
        assert_eq!(stats.intents_not_sent, 0);
        let latency = canary.latency.lock().snapshot();
        assert_eq!((latency.submit.count, latency.cancel.count), (2, 1));
        assert!(
            latency.submit.p50_us >= 80_000.0,
            "submit RTT covers the venue round trip: {:?}",
            latency.submit
        );
    }

    #[tokio::test]
    async fn a_halt_during_an_order_in_flight_waits_for_it_then_cancels_and_sends_nothing_more() {
        let dir = TempDir::new("halt_in_flight");
        let plan = plan(&dir);
        let clock = MonotonicClock::new();
        let venue = Arc::new(ScriptedVenue {
            submit_delay: Duration::from_millis(150),
            // The bid is live on the venue: equity reads show a $40 loss while it is in flight.
            equity_after_submit: Some(960 * USD),
            ..ScriptedVenue::with_equity(vec![Some(1000 * USD)])
        });
        let canary = start_canary(Arc::clone(&venue), &plan, SYMBOL, clock, &FAST)
            .await
            .unwrap();
        let (tx, mut events) = mpsc::channel(8);
        tx.send(bbo(&clock)).await.unwrap();
        let mut strategy = CancelThenQuote::new(&venue);

        let err = within_5s(canary.run_unobserved(
            &mut strategy,
            &mut events,
            std::future::pending(),
            &FAST,
        ))
        .await
        .expect_err("a $40 loss must halt");

        assert_eq!(crate::exit_status_for(&err), 42, "{err:#}");
        assert_eq!(
            venue.submits.lock().len(),
            1,
            "the ask queued behind the bid must never be sent once halted"
        );
        let timeline = venue.timeline();
        let last_cancel_all = timeline
            .iter()
            .rposition(|e| e == "cancel_all")
            .expect("the halt cancels");
        assert!(
            at(&timeline, "submit:end") < last_cancel_all,
            "the halt's final cancel_all must come after the order in flight landed: {timeline:?}"
        );
        assert!(read_state(&plan.state_path).halted);
    }

    #[tokio::test]
    async fn report_only_fills_reach_markouts_and_time_the_first_fill() {
        let dir = TempDir::new("report_fills");
        let plan = plan(&dir);
        let clock = MonotonicClock::new();
        let venue = Arc::new(ScriptedVenue {
            fill_on_submit: true,
            ..ScriptedVenue::with_equity(vec![Some(1000 * USD)])
        });
        let canary = start_canary(Arc::clone(&venue), &plan, SYMBOL, clock, &FAST)
            .await
            .unwrap();
        let (tx, mut events) = mpsc::channel(8);
        tx.send(bbo(&clock)).await.unwrap();
        let mut obs = quiet_observers();
        let stop = async {
            tokio::time::sleep(Duration::from_millis(60)).await;
            "SIGTERM".to_string()
        };

        let stats = within_5s(canary.run(
            &mut BidOnce::default(),
            &mut events,
            stop,
            &FAST,
            &mut obs,
            None,
        ))
        .await
        .unwrap();

        assert_eq!(stats.fills, 1, "the report-derived fill is booked once");
        let markouts = obs.markouts.report();
        let fills: u64 = markouts.by_venue.iter().map(|v| v.fill_count).sum();
        assert_eq!(fills, 1, "{markouts:?}");
        let latency = canary.latency.lock().snapshot();
        assert_eq!(latency.first_fill.count, 1);
        assert!(latency.first_fill.p50_us > 0.0);
        assert_eq!(canary.guarded.dropped_booked_fills(), 0);
        let position = canary
            .guard
            .lock()
            .ledger()
            .position(VENUE, SYMBOL)
            .map(|p| p.qty());
        assert_eq!(position, Some(Qty::from_raw(SCALE)));
    }

    #[tokio::test]
    async fn the_tick_tape_holds_exactly_the_events_the_strategy_saw() {
        let dir = TempDir::new("tape");
        let plan = plan(&dir);
        let tape_dir = dir.0.join("tape");
        let (registry, _) = build_symbol_registry(&["NET-USDC".to_string()]).unwrap();
        let clock = MonotonicClock::new();
        let venue = Arc::new(ScriptedVenue::with_equity(vec![Some(1000 * USD)]));
        let canary = start_canary(Arc::clone(&venue), &plan, SYMBOL, clock, &FAST)
            .await
            .unwrap();
        let (tx, mut events) = mpsc::channel(8);
        for seq in 1..=3 {
            tx.send(bbo_seq(&clock, seq)).await.unwrap();
        }
        let tape = TickTape::start(&tape_dir, &registry).unwrap();
        let mut obs = CanaryObservers::new(None, Some(tape), StatusOutput::Text, "NET-USDC".into());
        let stop = async {
            tokio::time::sleep(Duration::from_millis(60)).await;
            "SIGTERM".to_string()
        };

        within_5s(canary.run(
            &mut BidOnce::default(),
            &mut events,
            stop,
            &FAST,
            &mut obs,
            None,
        ))
        .await
        .unwrap();
        obs.tape.take().unwrap().finish().await.unwrap();

        let summary = mm_recorder::inspect_path(&tape_dir).unwrap();
        assert_eq!(summary.total_events, 3);
    }

    /// `io::Write` into a shared buffer, for capturing log lines.
    #[derive(Clone, Default)]
    struct SharedBuf(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for SharedBuf {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// JSON log lines `emit` produces under the default filter (no `RUST_LOG`).
    fn json_lines_without_rust_log(emit: impl FnOnce()) -> Vec<serde_json::Value> {
        use mm_telemetry::logging::{LogFormat, build_subscriber, env_filter, non_blocking_writer};
        let buf = SharedBuf::default();
        let (writer, guard) = non_blocking_writer(buf.clone(), 64);
        let subscriber =
            build_subscriber(LogFormat::Json, env_filter(None).unwrap(), writer, false);
        tracing::subscriber::with_default(subscriber, emit);
        drop(guard);
        let out = String::from_utf8(buf.0.lock().clone()).unwrap();
        out.lines()
            .map(|l| serde_json::from_str(l).unwrap_or_else(|e| panic!("not JSON ({e}): {l}")))
            .collect()
    }

    #[tokio::test]
    async fn json_status_heartbeats_are_structured_and_shown_without_rust_log() {
        let dir = TempDir::new("status_json");
        let plan = plan(&dir);
        let venue = Arc::new(ScriptedVenue::with_equity(vec![Some(1000 * USD)]));
        let canary = start_canary(venue, &plan, SYMBOL, MonotonicClock::new(), &FAST)
            .await
            .unwrap();
        canary.latency.lock().submit.record_ns(2_000_000);
        let stats = CanaryStats {
            events: 7,
            submits: 1,
            ..CanaryStats::default()
        };

        let lines = json_lines_without_rust_log(|| {
            canary.log_status(StatusOutput::Structured, 990 * USD, 10 * USD, &stats);
        });
        let [line] = lines.as_slice() else {
            panic!("one status line expected: {lines:?}");
        };
        assert_eq!(line["message"], "canary status");
        assert_eq!(line["target"], OPERATOR_TARGET);
        assert_eq!(line["level"], "INFO");
        assert_eq!(
            (line["events"].as_u64(), line["submits"].as_u64()),
            (Some(7), Some(1))
        );
        assert_eq!(line["submit_rtt_count"], 1);
        let p50 = line["submit_rtt_p50_us"].as_f64().unwrap();
        assert!((p50 - 2_000.0).abs() < 2.0, "{line}");
        assert!(
            line.get("first_fill_p50_us").is_none(),
            "no fill yet: unknown, not 0: {line}"
        );

        // Text mode prints to stdout instead and adds nothing to the log stream.
        let text = json_lines_without_rust_log(|| {
            canary.log_status(StatusOutput::Text, 990 * USD, 10 * USD, &stats);
        });
        assert!(text.is_empty(), "{text:?}");
    }
}
