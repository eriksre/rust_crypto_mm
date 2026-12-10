use std::collections::{BTreeMap, HashMap};
use std::time::Instant;

use alloy_primitives::{B256, U256};
use hdrhistogram::Histogram;
use mm_core::Side;
use mm_defi_core::{
    ChainId, DefiEvent, DefiIntent, DefiPayload, DefiRiskGuard, DefiRiskLimits, DefiStrategy,
    ExecutionVenue, HyperliquidActionKind, TxOutcome, TxStatus, USD_E8_SCALE, UsdE8, Wei,
    mul_div_ceil,
};
use serde::{Deserialize, Serialize};

use crate::format::DefiReplayError;
use crate::paper::{PaperPosition, apply_position_fill};

/// Stress parameters applied during deterministic offline replay.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplayStressConfig {
    /// Multiplier on estimated gas cost in basis points (`10_000` = 1.0x, `20_000` = 2.0x gas spike).
    pub gas_multiplier_bps: u32,
    /// Optional gross-profit decay applied per delay step in basis points (`0` = no extra synthetic
    /// decay; delay still evaluates actual future block expiry, base fees, and tape prices!).
    pub profit_decay_per_delay_bps: u32,
    /// Synthetic monotonic time step (ns) used if a delay extends beyond the final event timestamp.
    pub fallback_step_ns: u64,
    /// Risk limits enforced identically to live `GuardedDefiExecutor`.
    pub risk_limits: DefiRiskLimits,
}

impl Default for ReplayStressConfig {
    fn default() -> Self {
        Self {
            gas_multiplier_bps: 10_000,
            profit_decay_per_delay_bps: 0,
            fallback_step_ns: 1_000_000_000, // 1s
            risk_limits: DefiRiskLimits::default(),
        }
    }
}

/// Metrics for one delay horizon (`+0`, `+1`, `+2`, `+5` blocks/ticks).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DelayRunReport {
    pub delay_steps: usize,
    pub gas_multiplier_bps: u32,
    pub profit_decay_per_delay_bps: u32,
    /// Explicit note reporting whether synthetic decay was applied (`0 bps` vs stressed) alongside
    /// actual tape block/base_fee/price evolution.
    pub delay_stress_note: String,
    pub events_processed: u64,
    pub intents_emitted: u64,
    pub risk_accepted: u64,
    pub risk_rejected: u64,
    pub dropped_or_reverted: u64,
    pub outcomes_delivered: u64,
    pub reject_breakdown: BTreeMap<String, u64>,
    pub gross_profit_usd_e8: UsdE8,
    pub gas_and_fee_cost_usd_e8: UsdE8,
    pub net_profit_usd_e8: UsdE8,
    /// Honest realized PnL accounting (atomic single-tx EVM = verified net; non-atomic / HL / CEX
    /// = fees on open + price PnL on close).
    pub realized_pnl_usd_e8: UsdE8,
    /// End-of-tape mark-to-market unrealized PnL on remaining open positions.
    pub unrealized_pnl_usd_e8: UsdE8,
    pub decision_latency_p50_ns: u64,
    pub decision_latency_p95_ns: u64,
    pub decision_latency_p99_ns: u64,
    pub decision_latency_max_ns: u64,
}

/// Aggregated replay report across all tested delay horizons.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplaySuiteReport {
    pub strategy_id: String,
    pub runs: Vec<DelayRunReport>,
}

/// Scheduled in-flight simulated intent awaiting landing at `land_idx`.
struct ScheduledReplayIntent {
    intent: DefiIntent,
    emit_block: u64,
    emit_base_fee_wei: Wei,
    emit_chain: ChainId,
    land_idx: usize,
}

/// Runs a deterministic delay-sensitivity & gas-stress replay on `&mut strategy` across all
/// `delays` (e.g. `&[0, 1, 2, 5]`), evaluating strategy decision latency in nanoseconds and
/// enforcing all integer [`DefiRiskGuard`] gates (including Gates 8 & 9b pending nonces & MTM loss).
///
/// When `delays.len() == 1` (including every horizon executed via [`run_replay_with_factory`]),
/// runs interactively and delivers every [`TxOutcome`] (including [`TxStatus::Rejected`] on risk
/// rejection) back into [`DefiStrategy::on_tx_outcome`].
pub fn run_replay_with_delays<S: DefiStrategy + ?Sized>(
    strategy: &mut S,
    events: &[DefiEvent],
    delays: &[usize],
    stress_cfg: &ReplayStressConfig,
) -> Result<ReplaySuiteReport, DefiReplayError> {
    if delays.is_empty() {
        return Err(DefiReplayError::Replay(
            "delays slice must contain at least one delay horizon".into(),
        ));
    }

    if delays.len() == 1 {
        let run = evaluate_horizon(Some(strategy), events, None, delays[0], stress_cfg)?;
        return Ok(ReplaySuiteReport {
            strategy_id: strategy.id().to_string(),
            runs: vec![run],
        });
    }

    // Multi-delay mode on a single `&mut strategy`: collect emitted intents once (measuring exact
    // decision latency), then evaluate each delay horizon independently through a fresh
    // `DefiRiskGuard` with full Gate 8/9b pending-nonce, MTM, and future-tape block/price physics.
    let mut latency_hist = Histogram::<u64>::new_with_bounds(1, 60_000_000_000, 3)
        .expect("valid hdrhistogram bounds");
    let mut emitted_by_idx: Vec<Vec<DefiIntent>> = Vec::with_capacity(events.len());
    let mut scratch = Vec::new();

    for ev in events {
        scratch.clear();
        let t0 = Instant::now();
        strategy.on_event(ev, &mut scratch);
        let elapsed_ns = t0.elapsed().as_nanos().clamp(1, 60_000_000_000) as u64;
        let _ = latency_hist.record(elapsed_ns);
        emitted_by_idx.push(std::mem::take(&mut scratch));
    }

    let p50 = hist_ns(&latency_hist, 0.50);
    let p95 = hist_ns(&latency_hist, 0.95);
    let p99 = hist_ns(&latency_hist, 0.99);
    let max_ns = if latency_hist.is_empty() {
        0
    } else {
        latency_hist.max()
    };

    let mut runs = Vec::with_capacity(delays.len());
    for &delay in delays {
        let mut run = evaluate_horizon::<S>(None, events, Some(&emitted_by_idx), delay, stress_cfg)?;
        run.decision_latency_p50_ns = p50;
        run.decision_latency_p95_ns = p95;
        run.decision_latency_p99_ns = p99;
        run.decision_latency_max_ns = max_ns;
        runs.push(run);
    }

    Ok(ReplaySuiteReport {
        strategy_id: strategy.id().to_string(),
        runs,
    })
}

/// Runs completely isolated fresh strategy instances for each delay horizon, delivering every
/// simulated [`TxOutcome`] (including [`TxStatus::Rejected`]) back into `strategy.on_tx_outcome`.
pub fn run_replay_with_factory<F, S>(
    mut make_strategy: F,
    events: &[DefiEvent],
    delays: &[usize],
    stress_cfg: &ReplayStressConfig,
) -> Result<ReplaySuiteReport, DefiReplayError>
where
    F: FnMut() -> S,
    S: DefiStrategy,
{
    if delays.is_empty() {
        return Err(DefiReplayError::Replay(
            "delays slice must contain at least one delay horizon".into(),
        ));
    }

    let mut strategy_id = String::new();
    let mut runs = Vec::with_capacity(delays.len());
    for &delay in delays {
        let mut strat = make_strategy();
        strategy_id = strat.id().to_string();
        let single = run_replay_with_delays(&mut strat, events, &[delay], stress_cfg)?;
        if let Some(r) = single.runs.into_iter().next() {
            runs.push(r);
        }
    }

    Ok(ReplaySuiteReport { strategy_id, runs })
}

struct ReplayAccounting {
    intents_emitted: u64,
    risk_accepted: u64,
    risk_rejected: u64,
    dropped_or_reverted: u64,
    outcomes_delivered: u64,
    reject_breakdown: BTreeMap<String, u64>,
    total_gross: UsdE8,
    total_cost: UsdE8,
    total_net: UsdE8,
    total_realized: UsdE8,
    positions: HashMap<(String, ExecutionVenue, String), PaperPosition>,
    /// Latest observed tape quotes `(bid_e8, ask_e8)` for Hyperliquid `(dex, coin)`.
    hl_quotes: HashMap<String, (i64, i64)>,
    /// Latest observed mid prices (`instrument -> price_e8`) for MTM valuation.
    mark_prices: HashMap<String, i64>,
    /// Latest observed `base_fee_wei` per EVM chain (so cross-chain events never mix base fees).
    latest_base_fee_by_chain: HashMap<ChainId, Wei>,
}

impl ReplayAccounting {
    fn new() -> Self {
        Self {
            intents_emitted: 0,
            risk_accepted: 0,
            risk_rejected: 0,
            dropped_or_reverted: 0,
            outcomes_delivered: 0,
            reject_breakdown: BTreeMap::new(),
            total_gross: UsdE8::ZERO,
            total_cost: UsdE8::ZERO,
            total_net: UsdE8::ZERO,
            total_realized: UsdE8::ZERO,
            positions: HashMap::new(),
            hl_quotes: HashMap::new(),
            mark_prices: HashMap::new(),
            latest_base_fee_by_chain: HashMap::new(),
        }
    }

    fn update_tape_prices(&mut self, ev: &DefiEvent) {
        if ev.base_fee_wei.0 > 0 {
            self.latest_base_fee_by_chain
                .insert(ev.chain, ev.base_fee_wei);
        }
        match &ev.payload {
            DefiPayload::HyperliquidDexSnapshot {
                dex,
                coin,
                bid_e8,
                ask_e8,
                oracle_e8,
                ..
            } => {
                let key = format!("{dex}:{coin}");
                if *bid_e8 > 0 && *ask_e8 > 0 {
                    self.hl_quotes.insert(key.clone(), (*bid_e8, *ask_e8));
                    let mid = (*bid_e8 as i128 + *ask_e8 as i128) / 2;
                    if let Ok(mid_i64) = i64::try_from(mid)
                        && mid_i64 > 0
                    {
                        self.mark_prices.insert(key, mid_i64);
                    }
                } else if *oracle_e8 > 0 {
                    self.mark_prices.insert(key, *oracle_e8);
                }
            }
            DefiPayload::CexRef(norm) => {
                let px_opt = match &norm.payload {
                    mm_core::MarketEvent::Bbo { bid_px, ask_px, .. }
                        if *bid_px > 0 && *ask_px > 0 =>
                    {
                        i64::try_from((*bid_px as i128 + *ask_px as i128) / 2).ok()
                    }
                    mm_core::MarketEvent::Trade { price, .. } if *price > 0 => Some(*price),
                    mm_core::MarketEvent::MarkFunding { mark_px, .. } if *mark_px > 0 => {
                        Some(*mark_px)
                    }
                    _ => None,
                };
                if let Some(px) = px_opt
                    && px > 0
                {
                    let key = format!("cex:{:?}:{}", norm.venue, norm.symbol.0);
                    self.mark_prices.insert(key, px);
                }
            }
            _ => {}
        }
    }

    fn compute_mtm_by_strategy(&self) -> (UsdE8, HashMap<String, UsdE8>) {
        let mut total = 0i128;
        let mut by_strat: HashMap<String, i128> = HashMap::new();
        for pos in self.positions.values() {
            if pos.signed_qty_e8 == 0 {
                continue;
            }
            let Some(&mark_px_e8) = self.mark_prices.get(&pos.instrument) else {
                continue;
            };
            if mark_px_e8 <= 0 {
                continue;
            }
            let delta = (mark_px_e8 as i128).saturating_sub(pos.avg_entry_price_e8 as i128);
            let mtm = pos.signed_qty_e8.saturating_mul(delta) / USD_E8_SCALE;
            total = total.saturating_add(mtm);
            *by_strat.entry(pos.strategy_id.clone()).or_insert(0) += mtm;
        }
        (
            UsdE8(total),
            by_strat.into_iter().map(|(k, v)| (k, UsdE8(v))).collect(),
        )
    }

    fn settle_intent<S: DefiStrategy + ?Sized>(
        &mut self,
        sched: ScheduledReplayIntent,
        land_ev: Option<&DefiEvent>,
        delay_steps: usize,
        events: &[DefiEvent],
        guard: &mut DefiRiskGuard,
        strategy: &mut Option<&mut S>,
    ) -> Result<(), DefiReplayError> {
        let intent = sched.intent;
        let venue = intent.venue();
        let intent_id = intent.intent_id();
        let strategy_id = intent.strategy_id().to_string();

        // Determine actual landing block & base fee strictly on `sched.emit_chain` (never mix
        // base fees across different chains on multi-chain tapes!).
        let chain_base_fee = self
            .latest_base_fee_by_chain
            .get(&sched.emit_chain)
            .copied()
            .unwrap_or(sched.emit_base_fee_wei);
        let (land_block, land_base_fee) = match land_ev {
            Some(ev) if ev.chain == sched.emit_chain && ev.block_number > 0 => (
                ev.block_number,
                if ev.base_fee_wei.0 > 0 {
                    ev.base_fee_wei
                } else {
                    chain_base_fee
                },
            ),
            Some(_) => {
                let latest_on_chain = guard
                    .chain_health(sched.emit_chain)
                    .map(|h| h.latest_block)
                    .unwrap_or(sched.emit_block);
                (latest_on_chain, chain_base_fee)
            }
            None => {
                let extra = sched
                    .land_idx
                    .saturating_add(1)
                    .saturating_sub(events.len()) as u64;
                let base_block = guard
                    .chain_health(sched.emit_chain)
                    .map(|h| h.latest_block)
                    .unwrap_or(sched.emit_block);
                (base_block.saturating_add(extra), chain_base_fee)
            }
        };

        // Evaluate actual future block expiry & base-fee inclusion physics on delayed EVM txs.
        if let DefiIntent::EvmTx(ref tx) = intent {
            if delay_steps > 0 && land_block > tx.max_valid_block {
                self.risk_accepted = self.risk_accepted.saturating_sub(1);
                self.risk_rejected += 1;
                self.dropped_or_reverted += 1;
                *self
                    .reject_breakdown
                    .entry("gate2_block_expired".to_string())
                    .or_insert(0) += 1;
                let inv_release = if tx.is_inventory_expanding && !tx.is_risk_reducing {
                    UsdE8(-tx.notional_usd_e8.0.max(0))
                } else {
                    UsdE8::ZERO
                };
                let outcome = TxOutcome {
                    intent_id,
                    strategy_id,
                    venue,
                    tx_hash: B256::ZERO,
                    status: TxStatus::Dropped,
                    block_number: Some(land_block),
                    gas_used: 0,
                    realized_gas_cost_usd_e8: UsdE8::ZERO,
                    realized_pnl_usd_e8: UsdE8::ZERO,
                    inventory_delta_usd_e8: inv_release,
                    reason: Some(format!(
                        "expired before delayed landing block {land_block} > max_valid_block {}",
                        tx.max_valid_block
                    )),
                    filled_size_e8: None,
                };
                guard.record_tx_outcome(&outcome);
                if let Some(s) = strategy.as_deref_mut() {
                    s.on_tx_outcome(&outcome);
                    self.outcomes_delivered += 1;
                }
                return Ok(());
            }

            if delay_steps > 0
                && land_base_fee.0 > 0
                && land_base_fee.0 > tx.max_fee_per_gas.0
            {
                self.risk_accepted = self.risk_accepted.saturating_sub(1);
                self.risk_rejected += 1;
                self.dropped_or_reverted += 1;
                *self
                    .reject_breakdown
                    .entry("delay_base_fee_exceeded_max_fee".to_string())
                    .or_insert(0) += 1;
                let inv_release = if tx.is_inventory_expanding && !tx.is_risk_reducing {
                    UsdE8(-tx.notional_usd_e8.0.max(0))
                } else {
                    UsdE8::ZERO
                };
                let outcome = TxOutcome {
                    intent_id,
                    strategy_id,
                    venue,
                    tx_hash: B256::ZERO,
                    status: TxStatus::Dropped,
                    block_number: Some(land_block),
                    gas_used: 0,
                    realized_gas_cost_usd_e8: UsdE8::ZERO,
                    realized_pnl_usd_e8: UsdE8::ZERO,
                    inventory_delta_usd_e8: inv_release,
                    reason: Some(format!(
                        "delayed block base_fee {} > max_fee_per_gas {}",
                        land_base_fee.0, tx.max_fee_per_gas.0
                    )),
                    filled_size_e8: None,
                };
                guard.record_tx_outcome(&outcome);
                if let Some(s) = strategy.as_deref_mut() {
                    s.on_tx_outcome(&outcome);
                    self.outcomes_delivered += 1;
                }
                return Ok(());
            }
        }

        // Compute settled gross, gas/fee cost (including actual future base_fee rise on tape!),
        // and honest realized PnL via open position tracking.
        let (gross, cost, realized_pnl, inv_delta, gas_used) = match &intent {
            DefiIntent::EvmTx(tx) => {
                let mut gas_usd = tx.estimated_gas_cost_usd_e8;
                // If actual future block on the tape had a higher base fee, scale realized gas UP!
                if delay_steps > 0
                    && sched.emit_base_fee_wei.0 > 0
                    && land_base_fee.0 > sched.emit_base_fee_wei.0
                    && gas_usd.0 > 0
                {
                    let scaled = mul_div_ceil(
                        U256::from(gas_usd.0 as u128),
                        U256::from(land_base_fee.0),
                        U256::from(sched.emit_base_fee_wei.0),
                    )
                    .map_err(|e| DefiReplayError::Replay(e.to_string()))?;
                    let as_u128 = u128::try_from(scaled)
                        .map_err(|_| DefiReplayError::Replay("gas scaling overflow".into()))?;
                    let as_i128 = i128::try_from(as_u128)
                        .map_err(|_| DefiReplayError::Replay("gas scaling overflow".into()))?;
                    gas_usd = UsdE8(as_i128);
                }
                let cost = UsdE8(
                    gas_usd
                        .0
                        .saturating_add(tx.estimated_flash_fee_usd_e8.0),
                );
                let est_net = UsdE8(tx.expected_gross_profit_usd_e8.0.saturating_sub(cost.0));
                let realized = if !tx.is_inventory_expanding && !tx.is_risk_reducing {
                    est_net
                } else {
                    UsdE8(-cost.0)
                };
                (
                    tx.expected_gross_profit_usd_e8,
                    cost,
                    realized,
                    UsdE8::ZERO,
                    tx.gas_limit,
                )
            }
            DefiIntent::HyperliquidAction(act) => match &act.action {
                HyperliquidActionKind::PlaceOrder {
                    dex,
                    coin,
                    is_buy,
                    price_e8,
                    size_e8,
                    ..
                } => {
                    let instrument = format!("{dex}:{coin}");
                    // On delayed execution, fill against actual future tape BBO if available!
                    let mut fill_px_e8 = *price_e8;
                    let mut adjusted_gross = act.expected_gross_profit_usd_e8;
                    if delay_steps > 0
                        && let Some(&(future_bid, future_ask)) = self.hl_quotes.get(&instrument)
                    {
                        let market_px = if *is_buy { future_ask } else { future_bid };
                        if market_px > 0 {
                            let adverse_px_delta = if *is_buy {
                                (market_px as i128).saturating_sub(*price_e8 as i128)
                            } else {
                                (*price_e8 as i128).saturating_sub(market_px as i128)
                            };
                            if adverse_px_delta > 0 {
                                let slippage_usd = adverse_px_delta
                                    .saturating_mul(*size_e8 as i128)
                                    / USD_E8_SCALE;
                                adjusted_gross = UsdE8(
                                    adjusted_gross.0.saturating_sub(slippage_usd),
                                );
                            }
                            fill_px_e8 = market_px;
                        }
                    }

                    let key = (strategy_id.clone(), venue, instrument.clone());
                    let pos = self.positions.entry(key).or_insert_with(|| PaperPosition {
                        strategy_id: strategy_id.clone(),
                        venue,
                        instrument,
                        signed_qty_e8: 0,
                        avg_entry_price_e8: 0,
                        fees_paid_usd_e8: UsdE8::ZERO,
                    });
                    let (realized, inv_delta) = apply_replay_fill(
                        pos,
                        *is_buy,
                        fill_px_e8,
                        *size_e8,
                        act.estimated_fee_usd_e8,
                    );
                    (
                        adjusted_gross,
                        act.estimated_fee_usd_e8,
                        realized,
                        inv_delta,
                        0,
                    )
                }
                _ => (
                    act.expected_gross_profit_usd_e8,
                    act.estimated_fee_usd_e8,
                    UsdE8(-act.estimated_fee_usd_e8.0),
                    UsdE8::ZERO,
                    0,
                ),
            },
            DefiIntent::CexOrder(ord) => {
                let instrument = format!("cex:{:?}:{}", ord.venue, ord.symbol.0);
                let fill_px = if delay_steps > 0 {
                    self.mark_prices
                        .get(&instrument)
                        .copied()
                        .unwrap_or_else(|| ord.price.raw())
                } else {
                    ord.price.raw()
                };
                let key = (strategy_id.clone(), venue, instrument.clone());
                let pos = self.positions.entry(key).or_insert_with(|| PaperPosition {
                    strategy_id: strategy_id.clone(),
                    venue,
                    instrument,
                    signed_qty_e8: 0,
                    avg_entry_price_e8: 0,
                    fees_paid_usd_e8: UsdE8::ZERO,
                });
                let (realized, inv_delta) = apply_replay_fill(
                    pos,
                    ord.side == Side::Bid,
                    fill_px,
                    ord.qty.raw(),
                    UsdE8::ZERO,
                );
                (UsdE8::ZERO, UsdE8::ZERO, realized, inv_delta, 0)
            }
        };

        let net = gross
            .checked_sub(cost)
            .map_err(|e| DefiReplayError::Replay(e.to_string()))?;
        self.total_gross = self
            .total_gross
            .checked_add(gross)
            .map_err(|e| DefiReplayError::Replay(e.to_string()))?;
        self.total_cost = self
            .total_cost
            .checked_add(cost)
            .map_err(|e| DefiReplayError::Replay(e.to_string()))?;
        self.total_net = self
            .total_net
            .checked_add(net)
            .map_err(|e| DefiReplayError::Replay(e.to_string()))?;
        self.total_realized = self
            .total_realized
            .checked_add(realized_pnl)
            .map_err(|e| DefiReplayError::Replay(e.to_string()))?;

        let outcome = TxOutcome {
            intent_id,
            strategy_id,
            venue,
            tx_hash: B256::ZERO,
            status: TxStatus::Confirmed,
            block_number: venue.evm_chain().map(|_| land_block),
            gas_used,
            realized_gas_cost_usd_e8: cost,
            realized_pnl_usd_e8: realized_pnl,
            inventory_delta_usd_e8: inv_delta,
            reason: None,
            filled_size_e8: None,
        };
        guard.record_tx_outcome(&outcome);
        if let Some(s) = strategy.as_deref_mut() {
            s.on_tx_outcome(&outcome);
            self.outcomes_delivered += 1;
        }
        Ok(())
    }
}

fn evaluate_horizon<S: DefiStrategy + ?Sized>(
    mut strategy: Option<&mut S>,
    events: &[DefiEvent],
    precollected: Option<&[Vec<DefiIntent>]>,
    delay_steps: usize,
    stress_cfg: &ReplayStressConfig,
) -> Result<DelayRunReport, DefiReplayError> {
    let mut guard = DefiRiskGuard::new(stress_cfg.risk_limits.clone());
    let mut acc = ReplayAccounting::new();
    let mut in_flight: Vec<ScheduledReplayIntent> = Vec::new();
    let mut latency_hist = Histogram::<u64>::new_with_bounds(1, 60_000_000_000, 3)
        .expect("valid hdrhistogram bounds");
    let mut scratch = Vec::new();

    for (idx, ev) in events.iter().enumerate() {
        feed_event_to_guard(&mut guard, ev);
        acc.update_tape_prices(ev);

        // Update unrealized MTM PnL in `DefiRiskGuard` on every tick so Gate 8 MTM loss cap works!
        let (_, mtm_by_strat) = acc.compute_mtm_by_strategy();
        for (sid, mtm) in mtm_by_strat {
            guard.record_unrealized_pnl_e8(sid, mtm);
        }

        // Settle any in-flight intents landing on or before `idx`.
        let mut ready = Vec::new();
        let mut still_pending = Vec::new();
        for item in in_flight.drain(..) {
            if item.land_idx <= idx {
                ready.push(item);
            } else {
                still_pending.push(item);
            }
        }
        in_flight = still_pending;
        for item in ready {
            acc.settle_intent(
                item,
                Some(ev),
                delay_steps,
                events,
                &mut guard,
                &mut strategy,
            )?;
        }

        // Collect intents for `idx` either interactively or from precollected slice.
        scratch.clear();
        if let Some(s) = strategy.as_deref_mut() {
            let t0 = Instant::now();
            s.on_event(ev, &mut scratch);
            let elapsed_ns = t0.elapsed().as_nanos().clamp(1, 60_000_000_000) as u64;
            let _ = latency_hist.record(elapsed_ns);
        } else if let Some(all) = precollected {
            scratch.extend(all[idx].iter().cloned());
        }

        for raw_intent in scratch.drain(..) {
            acc.intents_emitted += 1;
            let stressed = apply_stress(&raw_intent, delay_steps, stress_cfg)?;
            let emit_mono_ns = ev.timings.wire_recv_mono_ns;

            match guard.check_and_reserve(&stressed, emit_mono_ns) {
                Ok(()) => {
                    acc.risk_accepted += 1;
                    let emit_chain = stressed.venue().evm_chain().unwrap_or(ev.chain);
                    let emit_block = guard
                        .chain_health(emit_chain)
                        .map(|h| h.latest_block)
                        .unwrap_or(ev.block_number);
                    let sched = ScheduledReplayIntent {
                        intent: stressed,
                        emit_block,
                        emit_base_fee_wei: if ev.chain == emit_chain && ev.base_fee_wei.0 > 0 {
                            ev.base_fee_wei
                        } else {
                            acc.latest_base_fee_by_chain
                                .get(&emit_chain)
                                .copied()
                                .unwrap_or(Wei::ZERO)
                        },
                        emit_chain,
                        land_idx: idx.saturating_add(delay_steps),
                    };
                    if delay_steps == 0 {
                        acc.settle_intent(
                            sched,
                            Some(ev),
                            0,
                            events,
                            &mut guard,
                            &mut strategy,
                        )?;
                    } else {
                        in_flight.push(sched);
                    }
                }
                Err(violation) => {
                    acc.risk_rejected += 1;
                    *acc.reject_breakdown
                        .entry(violation.category().to_string())
                        .or_insert(0) += 1;
                    if let Some(s) = strategy.as_deref_mut() {
                        let rejected_outcome = TxOutcome::rejected(&stressed, violation.to_string());
                        s.on_tx_outcome(&rejected_outcome);
                        acc.outcomes_delivered += 1;
                    }
                }
            }
        }
    }

    // Flush any remaining in-flight intents whose delayed landing index fell beyond end of tape.
    for item in in_flight.drain(..) {
        acc.settle_intent(
            item,
            None,
            delay_steps,
            events,
            &mut guard,
            &mut strategy,
        )?;
    }

    let (end_mtm, _) = acc.compute_mtm_by_strategy();
    let delay_stress_note = if stress_cfg.profit_decay_per_delay_bps == 0 {
        "unstressed_decay_0bps (actual tape block/base_fee/price evolution only)".to_string()
    } else {
        format!(
            "stressed_decay_{}bps_per_step + actual tape block/base_fee/price evolution",
            stress_cfg.profit_decay_per_delay_bps
        )
    };

    Ok(DelayRunReport {
        delay_steps,
        gas_multiplier_bps: stress_cfg.gas_multiplier_bps,
        profit_decay_per_delay_bps: stress_cfg.profit_decay_per_delay_bps,
        delay_stress_note,
        events_processed: events.len() as u64,
        intents_emitted: acc.intents_emitted,
        risk_accepted: acc.risk_accepted,
        risk_rejected: acc.risk_rejected,
        dropped_or_reverted: acc.dropped_or_reverted,
        outcomes_delivered: acc.outcomes_delivered,
        reject_breakdown: acc.reject_breakdown,
        gross_profit_usd_e8: acc.total_gross,
        gas_and_fee_cost_usd_e8: acc.total_cost,
        net_profit_usd_e8: acc.total_net,
        realized_pnl_usd_e8: acc.total_realized,
        unrealized_pnl_usd_e8: end_mtm,
        decision_latency_p50_ns: hist_ns(&latency_hist, 0.50),
        decision_latency_p95_ns: hist_ns(&latency_hist, 0.95),
        decision_latency_p99_ns: hist_ns(&latency_hist, 0.99),
        decision_latency_max_ns: if latency_hist.is_empty() {
            0
        } else {
            latency_hist.max()
        },
    })
}

fn feed_event_to_guard(guard: &mut DefiRiskGuard, ev: &DefiEvent) {
    let utc_ts_s = if ev.block_timestamp_s > 0 {
        ev.block_timestamp_s
    } else if ev.timings.wire_recv_wall_ns > 0 {
        (ev.timings.wire_recv_wall_ns as u64) / 1_000_000_000
    } else {
        0
    };
    guard.advance_utc_timestamp_s(utc_ts_s);

    match &ev.payload {
        DefiPayload::NewHead { .. }
        | DefiPayload::StateBatch { .. }
        | DefiPayload::LogEvent { .. }
        | DefiPayload::DlnOrderCreated { .. } => {
            if ev.block_number > 0 {
                guard.record_provider_head_observation(
                    ev.chain,
                    ev.timings.winner_conn_id,
                    ev.block_number,
                    ev.timings.wire_recv_mono_ns,
                );
            }
        }
        DefiPayload::HyperliquidDexSnapshot { .. } => {
            guard.record_venue_heartbeat(
                ExecutionVenue::HyperliquidL1,
                ev.timings.wire_recv_mono_ns,
            );
        }
        DefiPayload::CexRef(_) => {
            guard.record_venue_heartbeat(ExecutionVenue::Cex, ev.timings.wire_recv_mono_ns);
        }
        DefiPayload::RpcHealth {
            provider_id,
            status,
        } => {
            let healthy = matches!(
                status,
                mm_defi_core::RpcStatusKind::Connected | mm_defi_core::RpcStatusKind::Recovered
            );
            guard.record_provider_health(ev.chain, *provider_id, healthy);
        }
    }
}

fn apply_stress(
    intent: &DefiIntent,
    delay_steps: usize,
    stress_cfg: &ReplayStressConfig,
) -> Result<DefiIntent, DefiReplayError> {
    let decay_bps = stress_cfg
        .profit_decay_per_delay_bps
        .saturating_mul(delay_steps as u32)
        .min(10_000);
    let retain_bps = 10_000u32.saturating_sub(decay_bps);

    match intent {
        DefiIntent::EvmTx(tx) => {
            let mut stressed = tx.clone();
            if stressed.estimated_gas_cost_usd_e8.0 > 0 {
                stressed.estimated_gas_cost_usd_e8 = stressed
                    .estimated_gas_cost_usd_e8
                    .scale_bps_ceil(stress_cfg.gas_multiplier_bps)
                    .map_err(|e| DefiReplayError::Replay(e.to_string()))?;
            }
            if delay_steps > 0 && decay_bps > 0 && stressed.expected_gross_profit_usd_e8.0 > 0 {
                stressed.expected_gross_profit_usd_e8 = stressed
                    .expected_gross_profit_usd_e8
                    .scale_bps_floor(retain_bps)
                    .map_err(|e| DefiReplayError::Replay(e.to_string()))?;
            }
            Ok(DefiIntent::EvmTx(stressed))
        }
        DefiIntent::HyperliquidAction(act) => {
            let mut stressed = act.clone();
            if delay_steps > 0 && decay_bps > 0 && stressed.expected_gross_profit_usd_e8.0 > 0 {
                stressed.expected_gross_profit_usd_e8 = stressed
                    .expected_gross_profit_usd_e8
                    .scale_bps_floor(retain_bps)
                    .map_err(|e| DefiReplayError::Replay(e.to_string()))?;
            }
            Ok(DefiIntent::HyperliquidAction(stressed))
        }
        DefiIntent::CexOrder(ord) => Ok(DefiIntent::CexOrder(ord.clone())),
    }
}

fn apply_replay_fill(
    pos: &mut PaperPosition,
    is_buy: bool,
    price_e8: i64,
    size_e8: i64,
    fee_usd_e8: UsdE8,
) -> (UsdE8, UsdE8) {
    apply_position_fill(pos, is_buy, price_e8, size_e8, fee_usd_e8)
        .unwrap_or((UsdE8(-fee_usd_e8.0), UsdE8::ZERO))
}

fn hist_ns(h: &Histogram<u64>, q: f64) -> u64 {
    if h.is_empty() {
        0
    } else {
        h.value_at_quantile(q)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_primitives::{Address, B256, Bytes};
    use mm_core::EventTimings;
    use mm_defi_core::{BroadcastMode, ChainId, DefiTxIntent, MulticallReadSpec, TxOutcome, Wei};

    struct OneShotStrategy {
        emitted: bool,
    }

    impl DefiStrategy for OneShotStrategy {
        fn id(&self) -> &'static str {
            "one_shot_test"
        }

        fn required_chains(&self) -> &[ChainId] {
            &[ChainId::HyperEvm]
        }

        fn state_read_specs(&self, _chain: ChainId) -> &[MulticallReadSpec] {
            &[]
        }

        fn on_event(&mut self, event: &DefiEvent, out: &mut Vec<DefiIntent>) {
            if !self.emitted && event.block_number == 100 {
                self.emitted = true;
                out.push(DefiIntent::EvmTx(DefiTxIntent {
                    intent_id: 1,
                    strategy_id: self.id().to_string(),
                    from: Some(Address::repeat_byte(0x01)),
                    chain: event.chain,
                    target_block: 100,
                    // Valid through block 101 (+0 and +1 pass; +2 and +5 MUST expire!)
                    max_valid_block: 101,
                    to: Address::repeat_byte(0x11),
                    calldata: Bytes::from_static(&[1, 2, 3, 4]),
                    value_wei: Wei::ZERO,
                    gas_limit: 400_000,
                    max_fee_per_gas: Wei::from_gwei(10),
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
                }));
            }
        }

        fn on_tx_outcome(&mut self, _outcome: &TxOutcome) {}
    }

    struct MultiEmitTrackingStrategy {
        next_id: u64,
        received_outcomes: Vec<TxOutcome>,
    }

    impl DefiStrategy for MultiEmitTrackingStrategy {
        fn id(&self) -> &'static str {
            "multi_emit_test"
        }

        fn required_chains(&self) -> &[ChainId] {
            &[ChainId::HyperEvm]
        }

        fn state_read_specs(&self, _chain: ChainId) -> &[MulticallReadSpec] {
            &[]
        }

        fn on_event(&mut self, event: &DefiEvent, out: &mut Vec<DefiIntent>) {
            if event.block_number == 100 || event.block_number == 101 {
                self.next_id += 1;
                out.push(DefiIntent::EvmTx(DefiTxIntent {
                    intent_id: self.next_id,
                    strategy_id: self.id().to_string(),
                    from: Some(Address::repeat_byte(0x01)),
                    chain: event.chain,
                    target_block: event.block_number,
                    max_valid_block: event.block_number + 5,
                    to: Address::repeat_byte(0x11),
                    calldata: Bytes::from_static(&[1, 2, 3, 4]),
                    value_wei: Wei::ZERO,
                    gas_limit: 400_000,
                    max_fee_per_gas: Wei::from_gwei(20),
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
                }));
            }
        }

        fn on_tx_outcome(&mut self, outcome: &TxOutcome) {
            self.received_outcomes.push(outcome.clone());
        }
    }

    fn make_block_events(base_fees_gwei: &[u64]) -> Vec<DefiEvent> {
        base_fees_gwei
            .iter()
            .enumerate()
            .map(|(i, &gwei)| {
                let bn = 100 + i as u64;
                let mono = (i as u64 + 1) * 1_000_000_000;
                DefiEvent {
                    chain: ChainId::HyperEvm,
                    block_number: bn,
                    block_hash: B256::repeat_byte(bn as u8),
                    block_timestamp_s: 1_700_000_000 + bn,
                    base_fee_wei: Wei::from_gwei(gwei),
                    timings: EventTimings::from_wire(
                        mono,
                        (1_700_000_000 + bn) as i64 * 1_000_000_000,
                        0,
                    ),
                    payload: DefiPayload::NewHead {
                        parent_hash: B256::repeat_byte((bn - 1) as u8),
                        gas_used: 1_000_000,
                        gas_limit: 2_000_000,
                    },
                }
            })
            .collect()
    }

    #[test]
    fn delay_sensitivity_replay_enforces_expiry_and_gas_spike_stress() {
        let events = make_block_events(&[2, 2, 2, 2, 2, 2, 2]);
        let stress = ReplayStressConfig {
            gas_multiplier_bps: 20_000, // 2x gas spike: $1 -> $2 (still <= $2 limit)
            risk_limits: DefiRiskLimits {
                min_healthy_ws_providers: 1,
                ..DefiRiskLimits::default()
            },
            ..ReplayStressConfig::default()
        };

        let mut strat = OneShotStrategy { emitted: false };
        let report = run_replay_with_delays(&mut strat, &events, &[0, 1, 2, 5], &stress).unwrap();
        assert_eq!(report.runs.len(), 4);

        // +0 and +1 succeed with 2x gas ($10 gross - $2 gas = $8 net)
        assert_eq!(report.runs[0].risk_accepted, 1);
        assert_eq!(report.runs[0].net_profit_usd_e8, UsdE8::from_dollars(8));
        assert!(report.runs[0].delay_stress_note.contains("unstressed_decay_0bps"));
        assert_eq!(report.runs[1].risk_accepted, 1);
        assert_eq!(report.runs[1].net_profit_usd_e8, UsdE8::from_dollars(8));

        // +2 and +5 MUST be rejected by Gate 2 block expiry (block 102 / 105 > max_valid_block 101)
        assert_eq!(report.runs[2].risk_accepted, 0);
        assert_eq!(report.runs[2].risk_rejected, 1);
        assert_eq!(
            report.runs[2].reject_breakdown.get("gate2_block_expired").copied(),
            Some(1)
        );
        assert_eq!(report.runs[3].risk_accepted, 0);
        assert_eq!(report.runs[3].risk_rejected, 1);
        assert!(report.runs[0].decision_latency_p50_ns >= 1);
    }

    #[test]
    fn simulator_exercises_gate9b_pending_nonces_delivers_rejected_outcomes_and_reflects_tape_base_fee_rise()
    {
        // Tape where base_fee doubles from 2 gwei at block 100 to 4 gwei at block 102!
        let events = make_block_events(&[2, 3, 4, 4, 4]);
        let stress = ReplayStressConfig {
            gas_multiplier_bps: 10_000,
            profit_decay_per_delay_bps: 0,
            risk_limits: DefiRiskLimits {
                max_pending_nonces: 1,
                min_healthy_ws_providers: 1,
                ..DefiRiskLimits::default()
            },
            ..ReplayStressConfig::default()
        };

        // Run interactive single-delay (+2 blocks):
        // - Intent 1 emitted at block 100 reserves the 1 pending nonce and lands at block 102
        //   (where base_fee doubled from 2 -> 4 gwei, doubling realized gas from $1 -> $2!).
        // - Intent 2 emitted at block 101 while Intent 1 is in-flight hits Gate 9b nonce lockout
        //   and delivers `TxStatus::Rejected` back into `strategy.on_tx_outcome()`!
        let mut strat = MultiEmitTrackingStrategy {
            next_id: 0,
            received_outcomes: Vec::new(),
        };
        let report = run_replay_with_delays(&mut strat, &events, &[2], &stress).unwrap();
        let run = &report.runs[0];

        assert_eq!(run.intents_emitted, 2);
        assert_eq!(run.risk_accepted, 1);
        assert_eq!(run.risk_rejected, 1);
        assert_eq!(
            run.reject_breakdown.get("gate9_nonce_lockout").copied(),
            Some(1)
        );
        // Realized gas doubled to $2 from actual tape base_fee spike (2 -> 4 gwei), so net = $8!
        assert_eq!(run.gas_and_fee_cost_usd_e8, UsdE8::from_dollars(2));
        assert_eq!(run.net_profit_usd_e8, UsdE8::from_dollars(8));
        assert_eq!(run.outcomes_delivered, 2);

        // Verify strategy received BOTH the Rejected outcome (intent 2) AND Confirmed outcome (intent 1)!
        assert_eq!(strat.received_outcomes.len(), 2);
        assert_eq!(strat.received_outcomes[0].intent_id, 2);
        assert!(matches!(
            strat.received_outcomes[0].status,
            TxStatus::Rejected { .. }
        ));
        assert_eq!(strat.received_outcomes[1].intent_id, 1);
        assert_eq!(strat.received_outcomes[1].status, TxStatus::Confirmed);
    }
}
