use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use async_trait::async_trait;
use clap::Args;
use mm_core::{
    CancelRequest, ExecutionGateway, ExecutionReport, GatewayError, MonotonicClock, OrderAck,
    OrderIntent, OrderStatus, Qty, RiskGuard, Side, SymbolId, VenueId,
};
use mm_execution::{PaperGateway, RiskGuardedGateway};
use mm_ingest::{MultiConnRacer, RacerConfig};
use mm_metrics::{MarkoutConfig, MarkoutEngine, MarkoutReport};
use mm_replay::{build_strategy, is_cancel_intent};
use mm_risk::{HardRiskGuard, RiskLimits};
use parking_lot::Mutex;

use crate::commands::replay::StrategyArg;
use crate::common::{
    adapters_for_venues, build_symbol_registry, fmt_e8, resolve_venues, shutdown_signal,
    validate_conns,
};
use crate::observability::{self, LiveTelemetry, TelemetryArgs};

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
    pub telemetry: TelemetryArgs,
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

pub async fn run(args: ShadowArgs) -> Result<()> {
    validate_conns(args.conns)?;
    let target_venue: VenueId = args.target_venue.parse().with_context(|| {
        format!(
            "unknown --target-venue '{}' (run `mm venues` to list valid venues)",
            args.target_venue
        )
    })?;

    let mut venues = resolve_venues(&args.venues)?;
    if !venues.contains(&target_venue) {
        println!(
            "Note: adding target venue '{}' to live feed subscriptions",
            target_venue.as_str()
        );
        venues.push(target_venue);
    }
    let adapters = adapters_for_venues(&venues)?;

    let (registry, canonical_symbols) = build_symbol_registry(std::slice::from_ref(&args.symbol))?;
    let symbol_id = registry
        .all_ids()
        .into_iter()
        .next()
        .context("symbol registry unexpectedly empty")?;
    let canonical_symbol = canonical_symbols[0].clone();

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

    let mut strategy = build_strategy(args.strategy.as_str(), target_venue, symbol_id)
        .context("failed to initialize shadow strategy")?;
    // Engine sorts + dedups horizons; telemetry needs the 1s/10s/60s markouts.
    let mut markout_cfg = MarkoutConfig::default();
    markout_cfg
        .horizons_ms
        .extend(observability::TELEMETRY_MARKOUT_HORIZONS_MS);
    let mut markout = MarkoutEngine::new(markout_cfg);

    let racer_cfg = RacerConfig {
        conns_per_venue: args.conns,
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
                let elapsed = started_at.elapsed().as_secs_f64().max(0.001);
                let (pos_e8, total_pnl_e8, halted) = {
                    let g = risk_guard.lock();
                    let pos = g
                        .ledger()
                        .position(target_venue, symbol_id)
                        .map_or(0, |p| p.qty().raw() as i128);
                    (pos, g.ledger().total_net_pnl_e8(), g.is_halted())
                };
                println!(
                    "[shadow {:>5.1}s] ev={} intents={} fills={} risk_rej={} open={} pos={} pnl={} halted={}",
                    elapsed,
                    events_processed,
                    intents_submitted,
                    maker_fills + taker_fills,
                    risk_rejects,
                    paper.open_order_count(),
                    fmt_e8(pos_e8),
                    fmt_e8(total_pnl_e8),
                    halted,
                );
            }
            _ = observability::tick(&mut telemetry) => {
                if let Some(t) = telemetry.as_mut() {
                    publish_shadow_telemetry(
                        t,
                        &clock,
                        &racer_handle.stats_snapshot(),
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
                )
                .await;
            }
        }
    }

    let _ = guarded.cancel_all(target_venue, symbol_id).await;
    let racer_stats = racer_handle.shutdown().await;
    while let Ok(ev) = rx.try_recv() {
        events_processed += 1;
        if let Some(t) = telemetry.as_mut() {
            t.observe(&ev);
        }
        guarded.on_market_event(&ev);
        markout.on_event(&ev);
        let _ = paper.on_market_event(&ev);
    }
    drain_fills_and_reports(
        &paper,
        &guarded,
        strategy.as_mut(),
        &mut markout,
        &mut maker_fills,
        &mut taker_fills,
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
) {
    for fill in paper.poll_fills() {
        if fill.is_maker {
            *maker_fills += 1;
        } else {
            *taker_fills += 1;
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
