use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use clap::Args;
use mm_core::{
    CancelRequest, ExecutionGateway, ExecutionReport, Fill, GatewayError, MonotonicClock, OrderAck,
    OrderIntent, OrderStatus, Qty, RiskGuard, Side, SymbolId, VenueId,
};
use mm_execution::{PaperGateway, RiskGuardedGateway};
use mm_ingest::{ExtraStreams, MultiConnRacer, RacerConfig};
use mm_metrics::{MarkoutConfig, MarkoutEngine, MarkoutReport};
use mm_pricing::SignalModelArtifact;
use mm_recorder::{AsyncTickRecorder, RecorderConfig};
use mm_replay::{
    InstrumentSpec, MAX_SHADOW_FILLS, SHADOW_CAPTURE_FORMAT_VERSION, ShadowCapture,
    ShadowSessionManifest, StrategyBuildConfig, StrategyFactory, is_cancel_intent,
    write_shadow_capture,
};
use mm_risk::{HardRiskGuard, RiskLimits};
use mm_telemetry::logging::OPERATOR_TARGET;
use parking_lot::Mutex;

use crate::commands::replay::{InstrumentArgs, StrategyArg, load_validated_signal_model};
use crate::common::{
    PinWsArgs, adapters_for_venues_with, build_symbol_registry, fmt_e8, resolve_venues,
    shutdown_signal, validate_conns,
};
use crate::observability::{self, LiveTelemetry, StatusOutput, TelemetryArgs};

#[derive(Args, Debug)]
pub struct ShadowArgs {
    /// Feed venues or presets (`all`, `leaders`, `long-tail`, or comma-separated venue names).
    #[arg(long, value_delimiter = ',', required = true)]
    pub venues: Vec<String>,

    /// Target venue where shadow orders are simulated (automatically added to feeds if omitted).
    #[arg(long)]
    pub target_venue: String,

    /// Canonical symbol to trade in shadow mode (e.g. `BTC-USDT`).
    #[arg(long)]
    pub symbol: String,

    /// Strategy to drive live shadow orders.
    #[arg(long, value_enum, default_value_t = StrategyArg::LeadLagMaker)]
    pub strategy: StrategyArg,

    /// Path to a `SignalModelArtifact` JSON exported by `mm signal-mine --model-out`
    /// (required for `stacked-signal-maker` / `stacked-signal-taker`).
    #[arg(long)]
    pub model: Option<PathBuf>,

    /// Independent WS connections raced per venue (`1..=4`).
    #[arg(long, default_value_t = 2)]
    pub conns: u8,

    /// Duration in seconds to run (`0` = run until Ctrl-C / SIGTERM).
    #[arg(long, default_value_t = 30)]
    pub seconds: u64,

    /// Optional YAML file matching `mm_risk::RiskLimits` (defaults to `RiskLimits::default()`).
    #[arg(long)]
    pub risk_config: Option<PathBuf>,

    #[command(flatten)]
    pub instrument: InstrumentArgs,

    /// Record the exact tick stream the strategy saw plus every shadow fill into this directory,
    /// for `mm replay --input <dir> --calibrate-shadow <dir>` (shadow-vs-replay calibration).
    #[arg(long)]
    pub record_out: Option<PathBuf>,

    #[command(flatten)]
    pub pin_ws: PinWsArgs,

    #[command(flatten)]
    pub telemetry: TelemetryArgs,
}

/// Tick + fill capture for shadow-vs-replay calibration. Market events go to the bounded
/// background [`AsyncTickRecorder`]; fills are kept in a bounded buffer and written once, off the
/// async workers, at shutdown. Overflow is counted, never silent, and makes the capture fail
/// calibration.
struct ShadowRecording {
    dir: PathBuf,
    recorder: AsyncTickRecorder,
    /// Market events delivered to the strategy (and offered to the recorder).
    events_seen: u64,
    fills: Vec<Fill>,
    fills_dropped: u64,
}

impl ShadowRecording {
    /// Records an event the strategy has just processed. Non-blocking: a full recorder queue is
    /// counted in the recorder's `dropped_events`, which makes the capture fail calibration.
    fn record_event(&mut self, ev: mm_core::NormalizedEvent) {
        self.events_seen += 1;
        let _ = self.recorder.try_record(ev);
    }

    fn record_fill(&mut self, fill: &Fill) {
        if self.fills.len() < MAX_SHADOW_FILLS {
            self.fills.push(fill.clone());
        } else {
            self.fills_dropped += 1;
        }
    }

    async fn finish(
        self,
        strategy: &str,
        target_venue: VenueId,
        symbol: &str,
        instrument: InstrumentSpec,
        orders_submitted: u64,
    ) -> Result<ShadowSessionManifest> {
        let tick_stats = self
            .recorder
            .finish()
            .await
            .context("failed to finalize shadow tick recording")?;
        let manifest = ShadowSessionManifest {
            format_version: SHADOW_CAPTURE_FORMAT_VERSION,
            strategy: strategy.to_string(),
            target_venue,
            symbol: symbol.to_string(),
            instrument,
            events_observed: self.events_seen,
            tick_events_dropped: tick_stats.dropped_events,
            orders_submitted,
            fills_recorded: self.fills.len() as u64,
            fills_dropped: self.fills_dropped,
        };
        let capture = ShadowCapture {
            manifest: manifest.clone(),
            fills: self.fills,
        };
        let dir = self.dir;
        tokio::task::spawn_blocking(move || write_shadow_capture(&dir, &capture))
            .await
            .context("shadow capture writer task panicked")?
            .context("failed to write shadow capture")?;
        Ok(manifest)
    }
}

/// Recorder settings for `--record-out`: the capture must hold exactly the events the strategy
/// saw, so rotated segments get no synthesized checkpoint frames.
fn shadow_recorder_config(dir: &std::path::Path) -> RecorderConfig {
    RecorderConfig {
        write_checkpoints: false,
        ..RecorderConfig::new(dir)
    }
}

/// Thin forwarding wrapper allowing the shadow loop to feed live market data into
/// [`PaperGateway::on_market_event`] while keeping ALL order submission structurally routed
/// through [`RiskGuardedGateway`].
struct SharedPaperGateway(Arc<PaperGateway>);

#[async_trait]
impl ExecutionGateway for SharedPaperGateway {
    async fn submit(&self, intents: &[OrderIntent]) -> Result<Vec<OrderAck>, GatewayError> {
        self.0.submit(intents).await
    }

    async fn cancel(&self, cancels: &[CancelRequest]) -> Result<(), GatewayError> {
        self.0.cancel(cancels).await
    }

    async fn cancel_all(&self, venue: VenueId, symbol: SymbolId) -> Result<(), GatewayError> {
        self.0.cancel_all(venue, symbol).await
    }

    async fn poll_reports(&self) -> Result<Vec<ExecutionReport>, GatewayError> {
        self.0.poll_reports().await
    }
}

/// Venues whose live market-data adapter publishes `MarketEvent::MarkFunding` when subscribed
/// with `ExtraStreams { funding: true, .. }`.
fn venue_supports_funding_stream(venue: VenueId) -> bool {
    matches!(
        venue,
        VenueId::BinanceFutures
            | VenueId::BybitLinear
            | VenueId::OkxSwap
            | VenueId::GateFutures
            | VenueId::MexcFutures
            | VenueId::Hyperliquid
            | VenueId::Lighter
            | VenueId::Deribit
    )
}

/// Resolves opt-in [`ExtraStreams`] required by a loaded [`SignalModelArtifact`], automatically
/// subscribing to funding when needed or failing closed if `target_venue` lacks a live
/// `MarkFunding` stream.
pub(crate) fn resolve_model_extra_streams(
    target_venue: VenueId,
    signal_model: Option<&SignalModelArtifact>,
) -> Result<ExtraStreams> {
    if signal_model.is_some_and(SignalModelArtifact::requires_funding) {
        if !venue_supports_funding_stream(target_venue) {
            bail!(
                "signal model requires the funding/mark stream (`funding_rate_bps` / `mark_vs_mid_bps`), \
                 but target venue '{}' does not publish a live MarkFunding stream",
                target_venue.as_str()
            );
        }
        return Ok(ExtraStreams {
            funding: true,
            liquidations: false,
        });
    }
    Ok(ExtraStreams::NONE)
}

/// Ensures every leader venue required by a loaded [`SignalModelArtifact`] is present in
/// `venues`, and fails closed if the model uses cross-venue leader features while only
/// `target_venue` is subscribed.
pub(crate) fn ensure_model_venues(
    venues: &mut Vec<VenueId>,
    target_venue: VenueId,
    signal_model: Option<&SignalModelArtifact>,
    status: StatusOutput,
) -> Result<()> {
    let Some(model) = signal_model else {
        return Ok(());
    };
    for leader in model.required_leader_venues() {
        if !venues.contains(&leader) {
            match status {
                StatusOutput::Text => println!(
                    "Note: auto-adding required model leader venue '{}' to live feed subscriptions",
                    leader.as_str()
                ),
                StatusOutput::Structured => tracing::info!(
                    target: OPERATOR_TARGET,
                    event = "model_leader_venue_added",
                    venue = leader.as_str(),
                    "auto-adding required model leader venue to live feed subscriptions"
                ),
            }
            venues.push(leader);
        }
    }
    if model.uses_leader_venues() && !venues.iter().any(|&v| v != target_venue) {
        bail!(
            "signal model uses cross-venue leader features, but only target venue '{}' is subscribed; \
             include at least one leader venue via --venues",
            target_venue.as_str()
        );
    }
    Ok(())
}

pub async fn run(args: ShadowArgs, status: StatusOutput) -> Result<()> {
    validate_conns(args.conns)?;
    let target_venue: VenueId = args.target_venue.parse().with_context(|| {
        format!(
            "unknown --target-venue '{}' (run `mm venues` to list valid venues)",
            args.target_venue
        )
    })?;

    let (registry, canonical_symbols) = build_symbol_registry(std::slice::from_ref(&args.symbol))?;
    let symbol_id = registry
        .all_ids()
        .into_iter()
        .next()
        .context("symbol registry unexpectedly empty")?;
    let canonical_symbol = canonical_symbols[0].clone();
    let instrument = args.instrument.to_spec()?;

    let signal_model = load_validated_signal_model(
        args.strategy,
        args.model.as_deref(),
        target_venue,
        &canonical_symbol,
    )?;
    let extra_streams = resolve_model_extra_streams(target_venue, signal_model.as_ref())?;
    if extra_streams.funding {
        match status {
            StatusOutput::Text => println!(
                "Note: auto-enabling live funding/mark stream for funding-dependent signal model on '{}'",
                target_venue.as_str()
            ),
            StatusOutput::Structured => tracing::info!(
                target: OPERATOR_TARGET,
                event = "model_funding_stream_enabled",
                venue = target_venue.as_str(),
                "auto-enabling live funding/mark stream for funding-dependent signal model"
            ),
        }
    }

    let mut venues = resolve_venues(&args.venues)?;
    if !venues.contains(&target_venue) {
        println!(
            "Note: adding target venue '{}' to live feed subscriptions",
            target_venue.as_str()
        );
        venues.push(target_venue);
    }
    ensure_model_venues(&mut venues, target_venue, signal_model.as_ref(), status)?;
    let adapters = adapters_for_venues_with(&venues, extra_streams)?;

    let risk_limits = match &args.risk_config {
        Some(path) => RiskLimits::from_yaml_file(path)
            .with_context(|| format!("failed to load risk config {}", path.display()))?,
        None => RiskLimits::default(),
    };
    let risk_guard = Arc::new(Mutex::new(
        HardRiskGuard::try_new(risk_limits).context("invalid risk limits")?,
    ));
    // Fail closed on telemetry misconfiguration before any other setup.
    let telemetry_plan = args.telemetry.plan()?;

    let clock = MonotonicClock::new();
    let paper = Arc::new(PaperGateway::new(clock));
    let guarded = RiskGuardedGateway::new(
        SharedPaperGateway(Arc::clone(&paper)),
        Arc::clone(&risk_guard),
        clock,
    );
    guarded.register_instrument(target_venue, symbol_id);

    let mut strategy = StrategyFactory::build_strategy_from_kind(
        args.strategy.to_kind(),
        target_venue,
        symbol_id,
        StrategyBuildConfig {
            instrument,
            signal_model,
        },
    )
    .context("failed to initialize shadow strategy")?;
    // Engine sorts + dedups horizons; telemetry needs the 1s/10s/60s markouts.
    let mut markout_cfg = MarkoutConfig::default();
    markout_cfg
        .horizons_ms
        .extend(observability::TELEMETRY_MARKOUT_HORIZONS_MS);
    let mut markout = MarkoutEngine::new(markout_cfg);

    let racer_cfg = RacerConfig {
        conns_per_venue: args.conns,
        pinned_ws_addrs: args.pin_ws.pinned_ws_addrs()?,
        ..RacerConfig::default()
    };

    println!(
        "Starting live shadow trading: strategy={} target={} symbol={} feeds={} conns/venue={} duration={}",
        strategy.name(),
        target_venue.as_str(),
        canonical_symbol,
        venues.len(),
        args.conns,
        if args.seconds == 0 {
            "until-signal".to_string()
        } else {
            format!("{}s", args.seconds)
        }
    );

    // Started before the racer takes ownership of the symbol registry.
    let mut recording = match &args.record_out {
        Some(dir) => Some(ShadowRecording {
            dir: dir.clone(),
            recorder: AsyncTickRecorder::from_registry(shadow_recorder_config(dir), &registry)
                .with_context(|| format!("failed to start tick recorder in {}", dir.display()))?,
            events_seen: 0,
            fills: Vec::new(),
            fills_dropped: 0,
        }),
        None => None,
    };

    let racer = MultiConnRacer::new(racer_cfg, clock, registry, canonical_symbols, adapters)
        .map_err(|e| anyhow::anyhow!(e))?;
    // Started after every fallible setup step, so an early error never strands its sender task.
    let mut telemetry = telemetry_plan.map(LiveTelemetry::launch).transpose()?;
    let (mut rx, racer_handle) = racer.start();

    // Anchor dead-man's switch grace period to loop start so WS handshakes do not trip t=1s halt.
    guarded.arm_dead_mans_switch(clock.now_mono_ns());

    let started_at = Instant::now();
    let mut events_processed: u64 = 0;
    let mut intents_submitted: u64 = 0;
    let mut cancels_sent: u64 = 0;
    let mut risk_rejects: u64 = 0;
    let mut gateway_errors: u64 = 0;
    let mut maker_fills: u64 = 0;
    let mut taker_fills: u64 = 0;
    let mut intent_buf: Vec<OrderIntent> = Vec::with_capacity(16);

    let mut dms_tick = tokio::time::interval(Duration::from_secs(1));
    dms_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    dms_tick.tick().await;

    let mut status_tick = tokio::time::interval(Duration::from_secs(5));
    status_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    status_tick.tick().await;

    let run_deadline = if args.seconds > 0 {
        Some(tokio::time::sleep(Duration::from_secs(args.seconds)))
    } else {
        None
    };
    tokio::pin!(run_deadline);

    let shutdown = shutdown_signal();
    tokio::pin!(shutdown);

    loop {
        tokio::select! {
            sig = &mut shutdown => {
                println!("Received {sig}, cancelling shadow orders and computing markouts...");
                break;
            }
            _ = async {
                if let Some(ref mut d) = run_deadline.as_mut().as_pin_mut() {
                    d.await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {
                break;
            }
            _ = dms_tick.tick() => {
                match guarded.check_dead_mans_switch(clock.now_mono_ns()).await {
                    Ok(true) => {
                        tracing::warn!("HardRiskGuard dead-man's switch tripped; cancel_all dispatched");
                    }
                    Ok(false) => {}
                    Err(err) => {
                        gateway_errors += 1;
                        tracing::error!(error = %err, "dead-man's switch cancel_all failed");
                    }
                }
            }
            _ = status_tick.tick() => {
                let elapsed_s = started_at.elapsed().as_secs_f64().max(0.001);
                let (pos_e8, total_pnl_e8, halted) = {
                    let g = risk_guard.lock();
                    let pos = g
                        .ledger()
                        .position(target_venue, symbol_id)
                        .map_or(0, |p| p.qty().raw() as i128);
                    (pos, g.ledger().total_net_pnl_e8(), g.is_halted())
                };
                match status {
                    StatusOutput::Text => println!(
                        "[shadow {:>5.1}s] ev={} intents={} fills={} risk_rej={} open={} pos={} pnl={} halted={}",
                        elapsed_s,
                        events_processed,
                        intents_submitted,
                        maker_fills + taker_fills,
                        risk_rejects,
                        paper.open_order_count(),
                        fmt_e8(pos_e8),
                        fmt_e8(total_pnl_e8),
                        halted,
                    ),
                    StatusOutput::Structured => tracing::info!(
                        target: OPERATOR_TARGET,
                        elapsed_s,
                        events = events_processed,
                        intents = intents_submitted,
                        fills = maker_fills + taker_fills,
                        risk_rejects,
                        open_orders = paper.open_order_count(),
                        position = %fmt_e8(pos_e8),
                        pnl = %fmt_e8(total_pnl_e8),
                        halted,
                        "shadow status"
                    ),
                }
            }
            _ = observability::tick(&mut telemetry) => {
                if let Some(t) = telemetry.as_mut() {
                    publish_shadow_telemetry(
                        t,
                        &clock,
                        &racer_handle.take_interval_snapshot(),
                        &risk_guard,
                        &markout.report(),
                        (target_venue, symbol_id, &canonical_symbol),
                    );
                }
            }
            maybe_ev = rx.recv() => {
                let Some(ev) = maybe_ev else {
                    break;
                };
                events_processed += 1;
                if let Some(t) = telemetry.as_mut() {
                    t.observe(&ev);
                }

                // 1. Update risk guard market-data freshness / MTM and markout mid-prices.
                guarded.on_market_event(&ev);
                markout.on_event(&ev);

                // 2. Match resting paper orders against the live market update.
                let _ = paper.on_market_event(&ev);
                drain_fills_and_reports(
                    &paper,
                    &guarded,
                    strategy.as_mut(),
                    &mut markout,
                    &mut maker_fills,
                    &mut taker_fills,
                    &mut recording,
                )
                .await;

                // 3. Drive strategy and route every intent through RiskGuardedGateway.
                intent_buf.clear();
                strategy.on_event(&ev, &mut intent_buf);

                for intent in intent_buf.drain(..) {
                    if is_cancel_intent(&intent) {
                        cancels_sent += 1;
                        let res = if intent.client_order_id.0 != 0 {
                            guarded
                                .cancel(&[CancelRequest {
                                    client_order_id: intent.client_order_id,
                                    venue: intent.venue,
                                    symbol: intent.symbol,
                                }])
                                .await
                        } else {
                            guarded.cancel_all(intent.venue, intent.symbol).await
                        };
                        if let Err(err) = res {
                            gateway_errors += 1;
                            tracing::warn!(error = %err, "shadow cancel failed");
                        }
                    } else {
                        intents_submitted += 1;
                        let submitted_cid = intent.client_order_id;
                        let submitted_venue = intent.venue;
                        let submitted_symbol = intent.symbol;
                        match guarded.submit(&[intent]).await {
                            Ok(_) => {}
                            Err(GatewayError::Rejected(reason)) => {
                                risk_rejects += 1;
                                // Notify strategy with terminal Rejected report so active quote slots clear cleanly.
                                strategy.on_execution_report(&ExecutionReport {
                                    client_order_id: submitted_cid,
                                    exchange_order_id: None,
                                    venue: submitted_venue,
                                    symbol: submitted_symbol,
                                    status: OrderStatus::Rejected,
                                    filled_qty: Qty::ZERO,
                                    avg_fill_price: None,
                                    fee_e8: 0,
                                    reject_reason: Some(reason),
                                    ts_wall_ns: clock.now_pair().1,
                                });
                            }
                            Err(err) => {
                                gateway_errors += 1;
                                tracing::warn!(error = %err, "shadow submit error");
                                strategy.on_execution_report(&ExecutionReport {
                                    client_order_id: submitted_cid,
                                    exchange_order_id: None,
                                    venue: submitted_venue,
                                    symbol: submitted_symbol,
                                    status: OrderStatus::Rejected,
                                    filled_qty: Qty::ZERO,
                                    avg_fill_price: None,
                                    fee_e8: 0,
                                    reject_reason: Some(err.to_string()),
                                    ts_wall_ns: clock.now_pair().1,
                                });
                            }
                        }
                    }
                }

                // 4. Drain any immediate IOC/crossing fills and ack/reject reports.
                drain_fills_and_reports(
                    &paper,
                    &guarded,
                    strategy.as_mut(),
                    &mut markout,
                    &mut maker_fills,
                    &mut taker_fills,
                    &mut recording,
                )
                .await;

                // 5. The strategy saw this event: it belongs to the replayable capture.
                if let Some(rec) = recording.as_mut() {
                    rec.record_event(ev);
                }
            }
        }
    }

    if let Err(err) = guarded.cancel_all(target_venue, symbol_id).await {
        gateway_errors += 1;
        tracing::error!(
            venue = %target_venue,
            symbol = %canonical_symbol,
            error = %err,
            "shutdown cancel_all failed; paper orders may still be resting"
        );
    }
    let racer_stats = racer_handle.shutdown().await;
    while let Ok(ev) = rx.try_recv() {
        events_processed += 1;
        if let Some(t) = telemetry.as_mut() {
            t.observe(&ev);
        }
        // Not recorded: the strategy no longer sees post-shutdown events, so replay must not either.
        guarded.on_market_event(&ev);
        markout.on_event(&ev);
        let _ = paper.on_market_event(&ev);
    }
    // Fills from post-shutdown events stay out of the capture for the same reason.
    drain_fills_and_reports(
        &paper,
        &guarded,
        strategy.as_mut(),
        &mut markout,
        &mut maker_fills,
        &mut taker_fills,
        &mut None,
    )
    .await;

    let elapsed_s = started_at.elapsed().as_secs_f64().max(0.001);
    let report = markout.report();
    let (halted, halt_reason) = {
        let g = risk_guard.lock();
        (g.is_halted(), g.halted_reason().map(ToString::to_string))
    };

    println!();
    println!("=== Live Shadow Trading Summary ===");
    println!(
        "Strategy: {} | Target: {} | Symbol: {} | Elapsed: {:.2}s",
        strategy.name(),
        target_venue.as_str(),
        canonical_symbol,
        elapsed_s
    );
    println!(
        "Events: {} | Submits: {} | Cancels: {} | RiskRejects: {} | GwErrors: {}",
        events_processed, intents_submitted, cancels_sent, risk_rejects, gateway_errors
    );
    println!(
        "Fills: {} (maker={}, taker={}) | OpenOrdersRemaining: {} | RiskHalted: {}{}",
        maker_fills + taker_fills,
        maker_fills,
        taker_fills,
        paper.open_order_count(),
        halted,
        halt_reason
            .as_deref()
            .map(|r| format!(" ({r})"))
            .unwrap_or_default()
    );

    if !report.positions.is_empty() {
        println!();
        println!("Inventory:");
        for p in &report.positions {
            println!(
                "  {} {} qty={} avg_entry={} latest_mid={} realized={} unrealized={}",
                p.venue.as_str(),
                canonical_symbol,
                fmt_e8(p.position_qty_e8),
                fmt_e8(p.avg_entry_price_e8 as i128),
                fmt_e8(p.latest_mid_e8 as i128),
                fmt_e8(p.realized_pnl_e8),
                fmt_e8(p.unrealized_pnl_e8),
            );
        }
    }

    println!();
    print!("{report}");

    if let Some(rec) = recording {
        let dir = rec.dir.clone();
        let manifest = rec
            .finish(
                strategy.name(),
                target_venue,
                &canonical_symbol,
                instrument,
                intents_submitted,
            )
            .await?;
        println!();
        println!(
            "Shadow capture: {} (events={} ticks_dropped={} orders={} fills={} fills_dropped={})",
            dir.display(),
            manifest.events_observed,
            manifest.tick_events_dropped,
            manifest.orders_submitted,
            manifest.fills_recorded,
            manifest.fills_dropped,
        );
        if manifest.tick_events_dropped > 0 || manifest.fills_dropped > 0 {
            tracing::error!(
                dir = %dir.display(),
                tick_events_dropped = manifest.tick_events_dropped,
                fills_dropped = manifest.fills_dropped,
                "shadow capture is incomplete and will be rejected by calibration"
            );
        } else {
            let model_hint = args
                .model
                .as_ref()
                .map(|p| format!(" --model {}", p.display()))
                .unwrap_or_default();
            println!(
                "Calibrate with: mm replay --input {0} --calibrate-shadow {0} --venue {1} --symbol {2} --strategy {3}{4} --tick-size {5} --lot-size {6} --min-notional {7}",
                dir.display(),
                target_venue.as_str(),
                canonical_symbol,
                args.strategy.as_str(),
                model_hint,
                args.instrument.tick_size,
                args.instrument.lot_size,
                args.instrument.min_notional,
            );
        }
    }

    if let Some(mut t) = telemetry {
        publish_shadow_telemetry(
            &mut t,
            &clock,
            &racer_stats,
            &risk_guard,
            &report,
            (target_venue, symbol_id, &canonical_symbol),
        );
        t.finish().await;
    }

    Ok(())
}

/// Queues venue health, risk-guard state and markouts for one telemetry tick. Synchronous and
/// non-blocking; the risk lock is held only while reading the guard.
fn publish_shadow_telemetry(
    t: &mut LiveTelemetry,
    clock: &MonotonicClock,
    race_stats: &std::collections::HashMap<VenueId, mm_ingest::RaceStatsSnapshot>,
    risk_guard: &Mutex<HardRiskGuard>,
    markouts: &MarkoutReport,
    (venue, symbol, symbol_name): (VenueId, SymbolId, &str),
) {
    let ts_ms = observability::wall_ms(clock);
    t.publish_venue_stats(ts_ms, race_stats);
    t.publish_risk(
        ts_ms,
        &risk_guard.lock(),
        venue,
        symbol,
        clock.now_mono_ns(),
    );
    t.publish_markouts(ts_ms, venue, symbol_name, markouts);
}

async fn drain_fills_and_reports(
    paper: &PaperGateway,
    guarded: &RiskGuardedGateway<SharedPaperGateway, HardRiskGuard>,
    strategy: &mut dyn mm_core::Strategy,
    markout: &mut MarkoutEngine,
    maker_fills: &mut u64,
    taker_fills: &mut u64,
    recording: &mut Option<ShadowRecording>,
) {
    for fill in paper.poll_fills() {
        if fill.is_maker {
            *maker_fills += 1;
        } else {
            *taker_fills += 1;
        }
        if let Some(rec) = recording.as_mut() {
            rec.record_fill(&fill);
        }
        guarded.on_fill(&fill);
        markout.record_fill(fill.clone());
        let side_label = match fill.side {
            Side::Bid => "BUY ",
            Side::Ask => "SELL",
        };
        tracing::info!(
            venue = %fill.venue,
            side = side_label,
            px = %fill.price,
            qty = %fill.qty,
            maker = fill.is_maker,
            fee_e8 = fill.fee_e8,
            "shadow fill"
        );
    }
    if let Ok(reports) = guarded.poll_reports().await {
        for r in &reports {
            strategy.on_execution_report(r);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mm_pricing::{
        EnsembleKind, ModelFeatureSpec, ModelProvenance, RequiredStreams,
        SIGNAL_MODEL_SCHEMA_VERSION, SignalFeatureConfig,
    };

    fn model_with_funding(target: VenueId, funding: bool) -> SignalModelArtifact {
        let feat = if funding { "funding_rate_bps" } else { "obi_l1" };
        SignalModelArtifact {
            schema_version: SIGNAL_MODEL_SCHEMA_VERSION,
            target_venue: target,
            symbol: "BTC-USDT".to_string(),
            primary_horizon_ms: 500,
            sample_ms: 250,
            ensemble_kind: EnsembleKind::Ridge,
            chosen_lambda: 1.0,
            intercept: 0.0,
            include_intercept_in_signal: false,
            features: vec![ModelFeatureSpec {
                name: feat.to_string(),
                mean: 0.0,
                std: 1.0,
                weight: 0.5,
            }],
            feature_config: SignalFeatureConfig::for_target(target),
            required_streams: RequiredStreams { funding },
            regime_gates: None,
            provenance: ModelProvenance {
                git_sha: None,
                dataset_index_sha256: None,
                oos_ic: None,
                deflated_sharpe: None,
                psr_prob: None,
                ledger_trials: 1,
                train_samples: 100,
                val_samples: 50,
                test_samples: 50,
            },
        }
    }

    #[test]
    fn shadow_extra_streams_auto_enables_funding_and_fails_closed_when_unsupported() {
        // Non-funding model leaves ExtraStreams::NONE.
        let plain = model_with_funding(VenueId::GateFutures, false);
        assert_eq!(
            resolve_model_extra_streams(VenueId::GateFutures, Some(&plain)).unwrap(),
            ExtraStreams::NONE
        );
        assert_eq!(
            resolve_model_extra_streams(VenueId::Paradex, None).unwrap(),
            ExtraStreams::NONE
        );

        // Funding-dependent model on supported venue auto-enables `funding: true`.
        let gate_funding = model_with_funding(VenueId::GateFutures, true);
        let extra =
            resolve_model_extra_streams(VenueId::GateFutures, Some(&gate_funding)).unwrap();
        assert!(extra.funding);
        assert!(!extra.liquidations);

        // Funding-dependent model on unsupported venue MUST fail closed!
        let paradex_funding = model_with_funding(VenueId::Paradex, true);
        let err = resolve_model_extra_streams(VenueId::Paradex, Some(&paradex_funding))
            .expect_err("unsupported funding venue must fail closed");
        assert!(
            err.to_string().contains("MarkFunding"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn ensure_model_venues_auto_adds_required_leaders_and_refuses_target_only_cross_venue_model() {
        let mut model = model_with_funding(VenueId::Lighter, false);
        model.features.push(ModelFeatureSpec {
            name: "ret_binance_futures_500ms".to_string(),
            mean: 0.0,
            std: 1.0,
            weight: 0.2,
        });
        let mut venues = vec![VenueId::Lighter];
        ensure_model_venues(&mut venues, VenueId::Lighter, Some(&model), StatusOutput::Structured)
            .unwrap();
        assert!(venues.contains(&VenueId::BinanceFutures));

        // Aggregate leader feature with target-only subscription must fail closed.
        let mut agg = model_with_funding(VenueId::Lighter, false);
        agg.features.push(ModelFeatureSpec {
            name: "leader_consensus_bps".to_string(),
            mean: 0.0,
            std: 1.0,
            weight: 0.3,
        });
        let mut target_only = vec![VenueId::Lighter];
        let err = ensure_model_venues(
            &mut target_only,
            VenueId::Lighter,
            Some(&agg),
            StatusOutput::Structured,
        )
        .expect_err("target-only cross-venue model must fail closed");
        assert!(err.to_string().contains("leader"));
    }
}
