use std::collections::BTreeMap;
use std::time::Instant;

use hdrhistogram::Histogram;
use mm_defi_core::{
    DefiEvent, DefiIntent, DefiPayload, DefiRiskGuard, DefiRiskLimits, DefiStrategy, UsdE8,
};
use serde::{Deserialize, Serialize};

use crate::format::DefiReplayError;

/// Stress parameters applied during deterministic offline replay.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplayStressConfig {
    /// Multiplier on estimated gas cost in basis points (`10_000` = 1.0x, `20_000` = 2.0x gas spike).
    pub gas_multiplier_bps: u32,
    /// Optional gross-profit decay applied per delay step in basis points (`0` = no extra decay;
    /// e.g. `1_000` = 10% gross edge decay per delayed tick/block).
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
    pub events_processed: u64,
    pub intents_emitted: u64,
    pub risk_accepted: u64,
    pub risk_rejected: u64,
    pub reject_breakdown: BTreeMap<String, u64>,
    pub gross_profit_usd_e8: UsdE8,
    pub gas_and_fee_cost_usd_e8: UsdE8,
    pub net_profit_usd_e8: UsdE8,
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

/// Runs a deterministic delay-sensitivity & gas-stress replay on `&mut strategy` across all
/// `delays` (e.g. `&[0, 1, 2, 5]`), evaluating strategy decision latency in nanoseconds and
/// enforcing all integer [`DefiRiskGuard`] gates at each delayed execution horizon.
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

    // Single synchronous strategy pass to collect emitted intents per event index and exact
    // decision-latency histogram (ns).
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
        let mut run = evaluate_delay_horizon(events, &emitted_by_idx, delay, stress_cfg)?;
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

/// Runs completely isolated fresh strategy instances for each delay horizon (useful when a
/// strategy mutates internal inventory/cooldown state on `on_tx_outcome`).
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

fn evaluate_delay_horizon(
    events: &[DefiEvent],
    emitted_by_idx: &[Vec<DefiIntent>],
    delay_steps: usize,
    stress_cfg: &ReplayStressConfig,
) -> Result<DelayRunReport, DefiReplayError> {
    let mut guard = DefiRiskGuard::new(stress_cfg.risk_limits.clone());
    let mut intents_emitted = 0u64;
    let mut risk_accepted = 0u64;
    let mut risk_rejected = 0u64;
    let mut reject_breakdown: BTreeMap<String, u64> = BTreeMap::new();
    let mut total_gross = UsdE8::ZERO;
    let mut total_cost = UsdE8::ZERO;
    let mut total_net = UsdE8::ZERO;

    for (idx, ev) in events.iter().enumerate() {
        feed_event_to_guard(&mut guard, ev);

        let intents = &emitted_by_idx[idx];
        if intents.is_empty() {
            continue;
        }

        // Determine delayed execution horizon (block number & monotonic timestamp at `idx + delay_steps`).
        let (exec_block, exec_mono_ns) = if idx + delay_steps < events.len() {
            let land_ev = &events[idx + delay_steps];
            // Advance guard's observed head to the landing event for expiry/freshness checks
            // if it's on the same chain.
            if land_ev.chain == ev.chain && delay_steps > 0 {
                guard.record_head_observation(
                    land_ev.chain,
                    land_ev.timings.winner_conn_id,
                    land_ev.block_number,
                    land_ev.timings.wire_recv_mono_ns,
                );
            }
            (land_ev.block_number, land_ev.timings.wire_recv_mono_ns)
        } else {
            let extra = (idx + delay_steps + 1 - events.len()) as u64;
            let last = events.last().expect("events non-empty");
            let synth_block = last.block_number.saturating_add(extra);
            let synth_mono = last
                .timings
                .wire_recv_mono_ns
                .saturating_add(extra.saturating_mul(stress_cfg.fallback_step_ns));
            if delay_steps > 0 {
                guard.record_head_observation(
                    ev.chain,
                    ev.timings.winner_conn_id,
                    synth_block,
                    synth_mono,
                );
            }
            (synth_block, synth_mono)
        };

        for raw_intent in intents {
            intents_emitted += 1;
            let stressed = apply_stress(raw_intent, delay_steps, exec_block, stress_cfg)?;
            match guard.check_intent(&stressed, exec_mono_ns) {
                Ok(()) => {
                    risk_accepted += 1;
                    guard.record_replay_submission(exec_mono_ns);
                    let (gross, cost) = extract_intent_pnl(&stressed);
                    let net = gross
                        .checked_sub(cost)
                        .map_err(|e| DefiReplayError::Replay(e.to_string()))?;
                    total_gross = total_gross
                        .checked_add(gross)
                        .map_err(|e| DefiReplayError::Replay(e.to_string()))?;
                    total_cost = total_cost
                        .checked_add(cost)
                        .map_err(|e| DefiReplayError::Replay(e.to_string()))?;
                    total_net = total_net
                        .checked_add(net)
                        .map_err(|e| DefiReplayError::Replay(e.to_string()))?;
                }
                Err(violation) => {
                    risk_rejected += 1;
                    *reject_breakdown
                        .entry(violation.category().to_string())
                        .or_insert(0) += 1;
                }
            }
        }
    }

    Ok(DelayRunReport {
        delay_steps,
        gas_multiplier_bps: stress_cfg.gas_multiplier_bps,
        events_processed: events.len() as u64,
        intents_emitted,
        risk_accepted,
        risk_rejected,
        reject_breakdown,
        gross_profit_usd_e8: total_gross,
        gas_and_fee_cost_usd_e8: total_cost,
        net_profit_usd_e8: total_net,
        decision_latency_p50_ns: 0,
        decision_latency_p95_ns: 0,
        decision_latency_p99_ns: 0,
        decision_latency_max_ns: 0,
    })
}

fn feed_event_to_guard(guard: &mut DefiRiskGuard, ev: &DefiEvent) {
    match &ev.payload {
        DefiPayload::NewHead { .. }
        | DefiPayload::StateBatch { .. }
        | DefiPayload::LogEvent { .. }
        | DefiPayload::DlnOrderCreated { .. } => {
            if ev.block_number > 0 {
                guard.record_head_observation(
                    ev.chain,
                    ev.timings.winner_conn_id,
                    ev.block_number,
                    ev.timings.wire_recv_mono_ns,
                );
            } else {
                guard.record_feed_heartbeat(ev.timings.wire_recv_mono_ns);
            }
        }
        DefiPayload::HyperliquidDexSnapshot { .. } | DefiPayload::CexRef(_) => {
            guard.record_feed_heartbeat(ev.timings.wire_recv_mono_ns);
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
    _exec_block: u64,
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

fn extract_intent_pnl(intent: &DefiIntent) -> (UsdE8, UsdE8) {
    match intent {
        DefiIntent::EvmTx(tx) => {
            let cost = UsdE8(
                tx.estimated_gas_cost_usd_e8
                    .0
                    .saturating_add(tx.estimated_flash_fee_usd_e8.0),
            );
            (tx.expected_gross_profit_usd_e8, cost)
        }
        DefiIntent::HyperliquidAction(act) => {
            (act.expected_gross_profit_usd_e8, act.estimated_fee_usd_e8)
        }
        DefiIntent::CexOrder(_) => (UsdE8::ZERO, UsdE8::ZERO),
    }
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
                    strategy_id: self.id().to_string(),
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
                    broadcast_mode: BroadcastMode::PublicFanout,
                    involved_tokens: Vec::new(),
                    approval_amount: None,
                    is_inventory_expanding: false,
                    waive_eth_call_sim: false,
                }));
            }
        }

        fn on_tx_outcome(&mut self, _outcome: &TxOutcome) {}
    }

    #[test]
    fn delay_sensitivity_replay_enforces_expiry_and_gas_spike_stress() {
        let events: Vec<DefiEvent> = (100u64..107)
            .map(|bn| {
                let mono = (bn - 99) * 1_000_000_000;
                DefiEvent {
                    chain: ChainId::HyperEvm,
                    block_number: bn,
                    block_hash: B256::repeat_byte(bn as u8),
                    block_timestamp_s: 1_700_000_000 + bn,
                    base_fee_wei: Wei::from_gwei(2),
                    timings: EventTimings::from_wire(mono, (1_700_000_000 + bn) as i64 * 1_000_000_000, 0),
                    payload: DefiPayload::NewHead {
                        parent_hash: B256::repeat_byte((bn - 1) as u8),
                        gas_used: 1_000_000,
                        gas_limit: 2_000_000,
                    },
                }
            })
            .collect();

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
}
