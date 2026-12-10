use std::collections::HashMap;

use alloy_primitives::{B256, Bytes, keccak256};
use async_trait::async_trait;
use mm_core::{MonotonicClock, Side};
use mm_defi_core::{
    ChainId, DefiExecError, DefiExecutor, DefiIntent, ExecutionVenue, HyperliquidActionKind,
    SimOutcome, SubmitFill, TxOutcome, TxStatus, TxSubmissionAck, USD_E8_SCALE, UsdE8,
};
use parking_lot::Mutex;
use tracing::info;

/// Open simulated paper position tracked by [`PaperShadowExecutor`] for honest MTM & close PnL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PaperPosition {
    pub strategy_id: String,
    pub venue: ExecutionVenue,
    pub instrument: String,
    /// Signed position quantity in `1e-8` units (`> 0` long, `< 0` short).
    /// For non-atomic EVM inventory legs without explicit unit price, represents USD notional (`1e-8`)
    /// at unit entry price `100_000_000` ($1.00).
    pub signed_qty_e8: i128,
    /// Weighted average entry price in `1e-8` USD.
    pub avg_entry_price_e8: i64,
    /// Cumulative fees/gas paid on this position.
    pub fees_paid_usd_e8: UsdE8,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct PaperShadowSummary {
    pub simulated_count: u64,
    pub submitted_count: u64,
    pub confirmed_count: u64,
    pub emergency_cancels: u64,
    /// Sum of strategy-claimed gross profits (informational only; NOT realized PnL!).
    pub estimated_gross_profit_usd_e8: UsdE8,
    /// Cumulative gas and exchange fee costs incurred.
    pub gas_and_fee_cost_usd_e8: UsdE8,
    /// Strategy-claimed net profit (`estimated_gross - cost`).
    pub estimated_pnl_usd_e8: UsdE8,
    /// Honest realized PnL: atomic single-tx EVM intents book verified net; non-atomic /
    /// directional / exchange legs book only `-cost` on open and realize price PnL on close.
    pub realized_pnl_usd_e8: UsdE8,
    /// Latest mark-to-market unrealized PnL across open positions from [`PaperShadowExecutor::mark_to_market`].
    pub unrealized_pnl_usd_e8: UsdE8,
}

#[derive(Debug, Default)]
struct PaperShadowState {
    /// Separate monotonic nonce counters per venue so non-EVM actions never corrupt EVM nonces.
    next_nonce_by_venue: HashMap<ExecutionVenue, u64>,
    pending_outcomes: Vec<TxOutcome>,
    positions: HashMap<(String, ExecutionVenue, String), PaperPosition>,
    summary: PaperShadowSummary,
}

/// Pure in-memory shadow executor implementing [`DefiExecutor`].
///
/// Key invariants (C2 fix):
/// - Zero network tx submission and zero private keys required.
/// - Every `TxOutcome` carries exact `intent_id`, `strategy_id`, and `ExecutionVenue` so
///   Hyperliquid / CEX outcomes NEVER touch HyperEVM or Ethereum pending nonces.
/// - Never blindly books `expected_gross_profit` as realized profit for non-atomic / inventory
///   legs; tracks open paper positions and computes honest close PnL & `mark_to_market(price_map)`.
pub struct PaperShadowExecutor {
    clock: MonotonicClock,
    state: Mutex<PaperShadowState>,
}

impl PaperShadowExecutor {
    pub fn new(clock: MonotonicClock) -> Self {
        Self {
            clock,
            state: Mutex::new(PaperShadowState::default()),
        }
    }

    pub fn summary(&self) -> PaperShadowSummary {
        self.state.lock().summary.clone()
    }

    pub fn open_positions(&self) -> Vec<PaperPosition> {
        self.state
            .lock()
            .positions
            .values()
            .filter(|p| p.signed_qty_e8 != 0)
            .cloned()
            .collect()
    }

    /// Marks all open paper positions to market against `price_map` (`instrument -> price_e8`),
    /// updates `summary.unrealized_pnl_usd_e8`, and returns total unrealized PnL.
    pub fn mark_to_market(&self, price_map: &HashMap<String, i64>) -> UsdE8 {
        let by_strat = self.mark_to_market_by_strategy(price_map);
        let total = by_strat
            .values()
            .fold(0i128, |acc, v| acc.saturating_add(v.0));
        let total_usd = UsdE8(total);
        self.state.lock().summary.unrealized_pnl_usd_e8 = total_usd;
        total_usd
    }

    /// Computes per-strategy mark-to-market unrealized PnL so callers can feed each strategy's
    /// unrealized PnL directly into `DefiRiskGuard::record_unrealized_pnl_e8`.
    pub fn mark_to_market_by_strategy(
        &self,
        price_map: &HashMap<String, i64>,
    ) -> HashMap<String, UsdE8> {
        let mut st = self.state.lock();
        let mut per_strategy: HashMap<String, i128> = HashMap::new();
        let mut total = 0i128;

        for pos in st.positions.values() {
            if pos.signed_qty_e8 == 0 {
                continue;
            }
            let Some(&mark_px_e8) = price_map.get(&pos.instrument) else {
                continue;
            };
            if mark_px_e8 <= 0 {
                continue;
            }
            let delta_px = (mark_px_e8 as i128).saturating_sub(pos.avg_entry_price_e8 as i128);
            let mtm_e8 = pos
                .signed_qty_e8
                .saturating_mul(delta_px)
                / USD_E8_SCALE;
            total = total.saturating_add(mtm_e8);
            *per_strategy.entry(pos.strategy_id.clone()).or_insert(0) += mtm_e8;
        }

        st.summary.unrealized_pnl_usd_e8 = UsdE8(total);
        per_strategy
            .into_iter()
            .map(|(k, v)| (k, UsdE8(v)))
            .collect()
    }
}

/// Applies a simulated fill `(is_buy, price_e8, size_e8, fee_usd_e8)` to a [`PaperPosition`]
/// using exact integer arithmetic, returning `(realized_pnl_usd_e8, inventory_delta_usd_e8)`.
pub(crate) fn apply_position_fill(
    pos: &mut PaperPosition,
    is_buy: bool,
    price_e8: i64,
    size_e8: i64,
    fee_usd_e8: UsdE8,
) -> Result<(UsdE8, UsdE8), DefiExecError> {
    if price_e8 <= 0 || size_e8 <= 0 {
        return Err(DefiExecError::InvalidIntent(format!(
            "paper fill requires positive price ({price_e8}) and size ({size_e8})"
        )));
    }
    let signed_fill: i128 = if is_buy {
        size_e8 as i128
    } else {
        -(size_e8 as i128)
    };
    let old_qty = pos.signed_qty_e8;
    let new_qty = old_qty.saturating_add(signed_fill);
    pos.fees_paid_usd_e8 = UsdE8(pos.fees_paid_usd_e8.0.saturating_add(fee_usd_e8.0));

    let same_dir = old_qty == 0 || (old_qty > 0) == (signed_fill > 0);
    if same_dir {
        // Opening or increasing position: update weighted average entry price; realize ONLY fee!
        let old_abs = old_qty.unsigned_abs();
        let fill_abs = signed_fill.unsigned_abs();
        let total_abs = old_abs.saturating_add(fill_abs);
        if let Some(weighted) = old_abs
            .saturating_mul(pos.avg_entry_price_e8.max(0) as u128)
            .saturating_add(fill_abs.saturating_mul(price_e8 as u128))
            .checked_div(total_abs)
        {
            pos.avg_entry_price_e8 = i64::try_from(weighted).unwrap_or(price_e8);
        }
        pos.signed_qty_e8 = new_qty;
        return Ok((UsdE8(-fee_usd_e8.0), UsdE8::ZERO));
    }

    // Reducing, closing, or flipping position: realize exact integer price PnL on closed qty!
    let closed_abs = old_qty.unsigned_abs().min(signed_fill.unsigned_abs()) as i128;
    let px_diff = if old_qty > 0 {
        // Closing long at `price_e8` vs `avg_entry_price_e8`
        (price_e8 as i128).saturating_sub(pos.avg_entry_price_e8 as i128)
    } else {
        // Closing short at `price_e8` vs `avg_entry_price_e8`
        (pos.avg_entry_price_e8 as i128).saturating_sub(price_e8 as i128)
    };
    let gross_realized_e8 = closed_abs.saturating_mul(px_diff) / USD_E8_SCALE;
    let net_realized = UsdE8(gross_realized_e8.saturating_sub(fee_usd_e8.0));
    let closed_notional_e8 = closed_abs.saturating_mul(pos.avg_entry_price_e8 as i128) / USD_E8_SCALE;

    pos.signed_qty_e8 = new_qty;
    if new_qty == 0 {
        pos.avg_entry_price_e8 = 0;
    } else if (new_qty > 0) != (old_qty > 0) {
        // Flipped through zero: remaining quantity opens at `price_e8`.
        pos.avg_entry_price_e8 = price_e8;
    }

    Ok((net_realized, UsdE8(-closed_notional_e8)))
}

#[async_trait]
impl DefiExecutor for PaperShadowExecutor {
    async fn simulate(&self, intent: &DefiIntent) -> Result<SimOutcome, DefiExecError> {
        let (gas_used, net) = match intent {
            DefiIntent::EvmTx(tx) => {
                let net = tx
                    .expected_gross_profit_usd_e8
                    .checked_sub(tx.estimated_gas_cost_usd_e8)
                    .and_then(|v| v.checked_sub(tx.estimated_flash_fee_usd_e8))
                    .map_err(|e| {
                        DefiExecError::InvalidIntent(format!(
                            "paper simulate EVM profit arithmetic error: {e}"
                        ))
                    })?;
                (tx.gas_limit, net)
            }
            DefiIntent::HyperliquidAction(act) => {
                let net = act
                    .expected_gross_profit_usd_e8
                    .checked_sub(act.estimated_fee_usd_e8)
                    .map_err(|e| {
                        DefiExecError::InvalidIntent(format!(
                            "paper simulate HL profit arithmetic error: {e}"
                        ))
                    })?;
                (0, net)
            }
            DefiIntent::CexOrder(ord) => {
                if ord.price.raw() <= 0 || ord.qty.raw() <= 0 {
                    return Err(DefiExecError::InvalidIntent(
                        "paper simulate CEX order requires positive price and qty".into(),
                    ));
                }
                (0, UsdE8::ZERO)
            }
        };
        self.state.lock().summary.simulated_count += 1;
        Ok(SimOutcome {
            success: true,
            gas_used,
            simulated_net_profit_usd_e8: net,
            return_data: Bytes::new(),
            revert_reason: None,
        })
    }

    async fn submit(&self, intent: &DefiIntent) -> Result<TxSubmissionAck, DefiExecError> {
        let now_ns = self.clock.now_mono_ns();
        let venue = intent.venue();
        let intent_id = intent.intent_id();
        let strategy_id = intent.strategy_id().to_string();

        let mut st = self.state.lock();
        let nonce_slot = st.next_nonce_by_venue.entry(venue).or_insert(0);
        let nonce = *nonce_slot;
        *nonce_slot = nonce_slot.saturating_add(1);
        st.summary.submitted_count += 1;

        // Paper orders always fill in full at their limit price.
        let filled_size_e8 = match intent {
            DefiIntent::HyperliquidAction(act) => match &act.action {
                HyperliquidActionKind::PlaceOrder { size_e8, .. } => Some(*size_e8),
                _ => None,
            },
            DefiIntent::CexOrder(ord) => Some(ord.qty.raw()),
            DefiIntent::EvmTx(_) => None,
        };
        let (est_gross, cost, realized_pnl, inv_delta, gas_used, block_number) = match intent {
            DefiIntent::EvmTx(tx) => {
                let cost = UsdE8(
                    tx.estimated_gas_cost_usd_e8
                        .0
                        .saturating_add(tx.estimated_flash_fee_usd_e8.0),
                );
                let est_net = UsdE8(tx.expected_gross_profit_usd_e8.0.saturating_sub(cost.0));

                if !tx.is_inventory_expanding && !tx.is_risk_reducing {
                    // Atomic single-tx EVM intent (e.g. flash liquidation): realized == verified net.
                    (
                        tx.expected_gross_profit_usd_e8,
                        cost,
                        est_net,
                        UsdE8::ZERO,
                        tx.gas_limit,
                        Some(tx.target_block),
                    )
                } else if tx.is_inventory_expanding && !tx.is_risk_reducing {
                    // Non-atomic inventory-expanding leg: record open paper position and book ONLY
                    // realized gas/fees now (do NOT fabricate unclosed profit!).
                    let instrument = format!("evm:{}:{:#x}", tx.chain.slug(), tx.to);
                    let key = (strategy_id.clone(), venue, instrument.clone());
                    let pos = st.positions.entry(key).or_insert_with(|| PaperPosition {
                        strategy_id: strategy_id.clone(),
                        venue,
                        instrument,
                        signed_qty_e8: 0,
                        avg_entry_price_e8: USD_E8_SCALE as i64,
                        fees_paid_usd_e8: UsdE8::ZERO,
                    });
                    pos.signed_qty_e8 = pos
                        .signed_qty_e8
                        .saturating_add(tx.notional_usd_e8.0.max(0));
                    pos.avg_entry_price_e8 = USD_E8_SCALE as i64;
                    pos.fees_paid_usd_e8 = UsdE8(pos.fees_paid_usd_e8.0.saturating_add(cost.0));
                    (
                        tx.expected_gross_profit_usd_e8,
                        cost,
                        UsdE8(-cost.0),
                        UsdE8::ZERO,
                        tx.gas_limit,
                        Some(tx.target_block),
                    )
                } else {
                    // Risk-reducing EVM tx (unlock, unstake, repay/deleverage): book gas cost only.
                    (
                        tx.expected_gross_profit_usd_e8,
                        cost,
                        UsdE8(-cost.0),
                        UsdE8::ZERO,
                        tx.gas_limit,
                        Some(tx.target_block),
                    )
                }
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
                    let key = (strategy_id.clone(), venue, instrument.clone());
                    let pos = st.positions.entry(key).or_insert_with(|| PaperPosition {
                        strategy_id: strategy_id.clone(),
                        venue,
                        instrument,
                        signed_qty_e8: 0,
                        avg_entry_price_e8: 0,
                        fees_paid_usd_e8: UsdE8::ZERO,
                    });
                    let (realized, inv_delta) = apply_position_fill(
                        pos,
                        *is_buy,
                        *price_e8,
                        *size_e8,
                        act.estimated_fee_usd_e8,
                    )?;
                    (
                        act.expected_gross_profit_usd_e8,
                        act.estimated_fee_usd_e8,
                        realized,
                        inv_delta,
                        0,
                        None,
                    )
                }
                HyperliquidActionKind::CancelOrder { .. }
                | HyperliquidActionKind::UpdateLeverage { .. }
                | HyperliquidActionKind::UpdateIsolatedMargin { .. } => (
                    act.expected_gross_profit_usd_e8,
                    act.estimated_fee_usd_e8,
                    UsdE8(-act.estimated_fee_usd_e8.0),
                    UsdE8::ZERO,
                    0,
                    None,
                ),
            },
            DefiIntent::CexOrder(ord) => {
                let instrument = format!("cex:{:?}:{}", ord.venue, ord.symbol.0);
                let key = (strategy_id.clone(), venue, instrument.clone());
                let pos = st.positions.entry(key).or_insert_with(|| PaperPosition {
                    strategy_id: strategy_id.clone(),
                    venue,
                    instrument,
                    signed_qty_e8: 0,
                    avg_entry_price_e8: 0,
                    fees_paid_usd_e8: UsdE8::ZERO,
                });
                let (realized, inv_delta) = apply_position_fill(
                    pos,
                    ord.side == Side::Bid,
                    ord.price.raw(),
                    ord.qty.raw(),
                    UsdE8::ZERO,
                )?;
                (UsdE8::ZERO, UsdE8::ZERO, realized, inv_delta, 0, None)
            }
        };

        let est_net = UsdE8(est_gross.0.saturating_sub(cost.0));
        st.summary.estimated_gross_profit_usd_e8 = UsdE8(
            st.summary
                .estimated_gross_profit_usd_e8
                .0
                .saturating_add(est_gross.0),
        );
        st.summary.gas_and_fee_cost_usd_e8 = UsdE8(
            st.summary
                .gas_and_fee_cost_usd_e8
                .0
                .saturating_add(cost.0),
        );
        st.summary.estimated_pnl_usd_e8 = UsdE8(
            st.summary
                .estimated_pnl_usd_e8
                .0
                .saturating_add(est_net.0),
        );
        st.summary.realized_pnl_usd_e8 = UsdE8(
            st.summary
                .realized_pnl_usd_e8
                .0
                .saturating_add(realized_pnl.0),
        );
        st.summary.confirmed_count += 1;

        let venue_tag: u64 = match venue {
            ExecutionVenue::Evm(c) => c.chain_id(),
            ExecutionVenue::HyperliquidL1 => 0xFFFF_0001,
            ExecutionVenue::Cex => 0xFFFF_0002,
        };
        let mut hash_input = Vec::with_capacity(32);
        hash_input.extend_from_slice(&venue_tag.to_le_bytes());
        hash_input.extend_from_slice(&intent_id.to_le_bytes());
        hash_input.extend_from_slice(&nonce.to_le_bytes());
        hash_input.extend_from_slice(&now_ns.to_le_bytes());
        let tx_hash: B256 = keccak256(&hash_input);

        st.pending_outcomes.push(TxOutcome {
            intent_id,
            strategy_id: strategy_id.clone(),
            venue,
            tx_hash,
            status: TxStatus::Confirmed,
            block_number,
            gas_used,
            realized_gas_cost_usd_e8: cost,
            realized_pnl_usd_e8: realized_pnl,
            inventory_delta_usd_e8: inv_delta,
            reason: None,
            filled_size_e8,
        });

        info!(
            mode = "shadow",
            strategy = %strategy_id,
            intent_id,
            venue = %venue,
            tx_hash = %tx_hash,
            nonce,
            estimated_net = %est_net,
            realized_pnl = %realized_pnl,
            cost = %cost,
            "PaperShadowExecutor recorded simulated execution (zero network submission)"
        );

        Ok(TxSubmissionAck {
            intent_id,
            venue,
            tx_hash,
            nonce: Some(nonce),
            submitted_mono_ns: now_ns,
            provider_name: "paper-shadow".to_string(),
            // Paper executions complete synchronously.
            fill: SubmitFill::Full,
        })
    }

    async fn poll_outcomes(&self) -> Result<Vec<TxOutcome>, DefiExecError> {
        let mut st = self.state.lock();
        Ok(std::mem::take(&mut st.pending_outcomes))
    }

    async fn emergency_cancel_pending(&self, chain: ChainId) -> Result<(), DefiExecError> {
        let mut st = self.state.lock();
        st.summary.emergency_cancels += 1;
        info!(
            mode = "shadow",
            chain = %chain,
            "PaperShadowExecutor emergency_cancel_pending invoked"
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use alloy_primitives::Address;
    use mm_defi_core::{
        BroadcastMode, DefiRiskGuard, DefiRiskLimits, DefiTxIntent, GuardedDefiExecutor,
        HyperliquidOrderAction, Wei,
    };

    #[tokio::test]
    async fn guarded_paper_shadow_executor_accounts_atomic_pnl_and_releases_nonce_on_poll() {
        let clock = MonotonicClock::new();
        let now_ns = clock.now_mono_ns();
        let guard = Arc::new(Mutex::new(DefiRiskGuard::new(DefiRiskLimits::default())));
        guard
            .lock()
            .record_provider_head_observation(ChainId::HyperEvm, 0, 500, now_ns);

        let paper = PaperShadowExecutor::new(clock);
        let guarded = GuardedDefiExecutor::new(paper, Arc::clone(&guard), clock);

        let tx = DefiIntent::EvmTx(DefiTxIntent {
            intent_id: 77,
            strategy_id: "shadow_test".into(),
            from: Some(Address::repeat_byte(0xAA)),
            chain: ChainId::HyperEvm,
            target_block: 500,
            max_valid_block: 502,
            to: Address::repeat_byte(0x01),
            calldata: Bytes::from_static(&[1, 2, 3, 4]),
            value_wei: Wei::ZERO,
            gas_limit: 200_000,
            max_fee_per_gas: Wei::from_gwei(5),
            max_priority_fee_per_gas: Wei::from_gwei(1),
            expected_gross_profit_usd_e8: UsdE8::from_dollars(10),
            estimated_gas_cost_usd_e8: UsdE8::from_dollars(1),
            estimated_flash_fee_usd_e8: UsdE8::from_cents(50),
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

        let ack = guarded.submit(&tx).await.unwrap();
        assert_eq!(ack.provider_name, "paper-shadow");
        assert_eq!(ack.intent_id, 77);
        assert_eq!(ack.venue, ExecutionVenue::Evm(ChainId::HyperEvm));
        assert_eq!(guard.lock().pending_nonces(ChainId::HyperEvm), 1);

        let outcomes = guarded.poll_outcomes().await.unwrap();
        assert_eq!(outcomes.len(), 1);
        assert_eq!(outcomes[0].intent_id, 77);
        assert_eq!(outcomes[0].strategy_id, "shadow_test");
        assert_eq!(outcomes[0].venue, ExecutionVenue::Evm(ChainId::HyperEvm));
        assert_eq!(outcomes[0].status, TxStatus::Confirmed);
        assert_eq!(outcomes[0].realized_pnl_usd_e8, UsdE8::from_cents(850));
        assert_eq!(guard.lock().pending_nonces(ChainId::HyperEvm), 0);
    }

    #[tokio::test]
    async fn c2_paper_executor_does_not_fabricate_profit_on_open_and_marks_positions_to_market() {
        let clock = MonotonicClock::new();
        let paper = PaperShadowExecutor::new(clock);

        // Open long 4.0 NVDA at $100.00 with $0.25 fee, claiming $10.00 expected gross profit
        let open_intent = DefiIntent::HyperliquidAction(HyperliquidOrderAction {
            intent_id: 1,
            strategy_id: "hip3".into(),
            action: HyperliquidActionKind::PlaceOrder {
                dex: "xyz".into(),
                coin: "NVDA".into(),
                is_buy: true,
                price_e8: 100 * 100_000_000,
                size_e8: 4 * 100_000_000,
                post_only: false,
                reduce_only: false,
            },
            expected_gross_profit_usd_e8: UsdE8::from_dollars(10),
            estimated_fee_usd_e8: UsdE8::from_cents(25),
            notional_usd_e8: UsdE8::from_dollars(400),
            slippage_bps: None,
            max_valid_mono_ns: 0,
            is_inventory_expanding: true,
            is_risk_reducing: false,
        });
        let ack = paper.submit(&open_intent).await.unwrap();
        assert_eq!(ack.venue, ExecutionVenue::HyperliquidL1);
        let outcomes = paper.poll_outcomes().await.unwrap();
        // Realized PnL on open MUST be -$0.25 (fee only), NOT the strategy's claimed +$9.75!
        assert_eq!(outcomes[0].realized_pnl_usd_e8, UsdE8::from_cents(-25));
        assert_eq!(outcomes[0].venue, ExecutionVenue::HyperliquidL1);
        assert_eq!(paper.summary().estimated_pnl_usd_e8, UsdE8::from_cents(975));
        assert_eq!(paper.summary().realized_pnl_usd_e8, UsdE8::from_cents(-25));

        // Mark to market when NVDA drops to $95.00 => unrealized MTM loss = 4 * -$5 = -$20.00!
        let mut marks = HashMap::new();
        marks.insert("xyz:NVDA".to_string(), 95 * 100_000_000);
        let mtm = paper.mark_to_market(&marks);
        assert_eq!(mtm, UsdE8::from_dollars(-20));
        assert_eq!(paper.summary().unrealized_pnl_usd_e8, UsdE8::from_dollars(-20));

        // Close all 4.0 NVDA at $102.00 with $0.25 fee => realizes +$8.00 - $0.25 = +$7.75!
        let close_intent = DefiIntent::HyperliquidAction(HyperliquidOrderAction {
            intent_id: 2,
            strategy_id: "hip3".into(),
            action: HyperliquidActionKind::PlaceOrder {
                dex: "xyz".into(),
                coin: "NVDA".into(),
                is_buy: false,
                price_e8: 102 * 100_000_000,
                size_e8: 4 * 100_000_000,
                post_only: false,
                reduce_only: true,
            },
            expected_gross_profit_usd_e8: UsdE8::ZERO,
            estimated_fee_usd_e8: UsdE8::from_cents(25),
            notional_usd_e8: UsdE8::from_dollars(408),
            slippage_bps: None,
            max_valid_mono_ns: 0,
            is_inventory_expanding: false,
            is_risk_reducing: true,
        });
        paper.submit(&close_intent).await.unwrap();
        let close_outcomes = paper.poll_outcomes().await.unwrap();
        assert_eq!(close_outcomes[0].realized_pnl_usd_e8, UsdE8::from_cents(775));
        // Net total realized = -$0.25 (open fee) + $7.75 (close net) = +$7.50!
        assert_eq!(paper.summary().realized_pnl_usd_e8, UsdE8::from_cents(750));
        assert!(paper.open_positions().is_empty());
    }
}
