//! Behavioral & delay-sensitivity replay test suite for Strategy 4 (`dln_evm_filler`).
//!
//! Protects all Wave 4B hardened behavioral invariants:
//! - YAML config & per-strategy risk YAML (`config/defi_dln_evm_filler.example.yaml` +
//!   `config/defi_risk_dln_evm_filler.example.yaml`) + strict placeholder-address rejection
//! - C6: Strict `intent_id` outcome matching (NO FIFO!), `Unclaimed -> UnlockPending(intent_id)`
//!   state machine (requeue on revert/reject, remove ONLY on confirm), unlock deduplication,
//!   `is_risk_reducing = true` & `expected_gross_profit_usd_e8 = 0`, explicit destination head height
//! - H5: Post-confirmation hedging ONLY (NEVER simultaneous with `fulfillOrder`), `strategy_id ==
//!   "dln_evm_filler"`, `is_risk_reducing == true`, exercising BOTH `Bid` and `Ask` hedge sides
//! - H4 + H6: Source-chain reorg detection & pending-order cancellation, unverified block rejection,
//!   unfinalized exposure cap, exact local `DlnOrderLib.getOrderId` verification, `takeOrders`
//!   multicall cross-check, `"orderStates": ["Created"]` filter, and zero fake collector placeholders
//! - H7 & Medium/Low: Non-zero `unlock_execution_fee_wei` + unlock/claim gas in `evaluate_dln_order`,
//!   worst-case single-order unlock viability (`unlock_batch_target = 1`), zero static native price
//!   fallbacks, live-only `globalFixedNativeFee()`, `from: Some(filler_wallet)`, destination-chain
//!   `min_out_guard`, and per-chain `BroadcastMode` (`MevProtectOnly` on BSC/Polygon/Avalanche)

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use alloy_primitives::{Address, B256, Bytes, U256, address, hex};
use alloy_sol_types::{SolCall, SolEvent, SolValue};
use mm_core::{EventTimings, MarketEvent, MonotonicClock, NormalizedEvent, SCALE, VenueId};
use mm_defi_core::{
    BroadcastMode, ChainId, DefiEvent, DefiExecutor, DefiIntent, DefiPayload, DefiRiskGuard,
    DefiRiskLimits, DefiStrategy, ExecutionVenue, GuardedDefiExecutor, HyperliquidActionKind,
    KNOWN_DEV_CHAIN_ADDRESSES, RawAmount, StateUpdate, TxOutcome, TxStatus, UsdE8, Wei,
};
use mm_defi_evm::protocols::dln::{
    DLN_DESTINATION_ADDRESS, DLN_PHASE1_CHAINS, DLN_SOURCE_ADDRESS, DlnOrder, IDlnDestination,
    IDlnSource, MAX_BATCH_EVM_UNLOCK_ORDERS, chain_to_dln_chain_id, debridge_gate_address,
    decode_dln_order, decode_fulfill_order_calldata, decode_send_batch_evm_unlock_calldata,
    default_gate_fixed_native_fee, encode_dln_order, get_order_id,
};
use mm_defi_replay::{
    PaperShadowExecutor, ReplayStressConfig, read_fixture_events, run_replay_with_factory,
};
use mm_defi_strategies::dln_evm_filler::{
    DlnAssetKind, DlnEvmFiller, DlnEvmFillerConfig, LiveDlnCollectorConfig,
    TAG_GATE_FIXED_NATIVE_FEE, dln_asset_symbol_id, fetch_live_dln_events_with_stats,
};
use mm_defi_strategies::{build_strategy, list_strategies};
use parking_lot::Mutex;
use wiremock::matchers::{body_partial_json, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const MAKER_ADDR: Address = address!("0x3c44cdddb6a900fa2b585dd299e03d12fa4293bc");
const RECEIVER_ADDR: Address = address!("0x90f79bf6eb2c4f870365e785982e1f101e93b906");
const TEST_FILLER_WALLET: Address = address!("0xab12cd34ef567890ab12cd34ef567890ab12cd34");

fn test_dln_config() -> DlnEvmFillerConfig {
    DlnEvmFillerConfig {
        filler_wallet: TEST_FILLER_WALLET,
        unlock_authority: TEST_FILLER_WALLET,
        unlock_beneficiary: TEST_FILLER_WALLET,
        ..DlnEvmFillerConfig::default()
    }
}

fn workspace_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("crates dir")
        .parent()
        .expect("workspace root")
        .to_path_buf()
}

fn fixture_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/dln_evm_filler_replay.jsonl")
}

fn block_hash_for(block: u64) -> B256 {
    B256::repeat_byte(((block % 240) + 1) as u8)
}

fn make_head_event_with_hashes(
    chain: ChainId,
    block: u64,
    block_hash: B256,
    parent_hash: B256,
    ts_s: u64,
    mono_ns: u64,
) -> DefiEvent {
    DefiEvent {
        chain,
        block_number: block,
        block_hash,
        block_timestamp_s: ts_s,
        base_fee_wei: Wei::from_gwei(1),
        timings: EventTimings::from_wire(mono_ns, (ts_s as i64) * 1_000_000_000, 0),
        payload: DefiPayload::NewHead {
            parent_hash,
            gas_used: 500_000,
            gas_limit: 2_000_000,
        },
    }
}

fn make_head_event(chain: ChainId, block: u64, ts_s: u64, mono_ns: u64) -> DefiEvent {
    let bh = block_hash_for(block);
    let ph = if block > 0 {
        block_hash_for(block - 1)
    } else {
        B256::ZERO
    };
    make_head_event_with_hashes(chain, block, bh, ph, ts_s, mono_ns)
}

fn make_gate_fee_event(
    chain: ChainId,
    block: u64,
    fee_wei: Wei,
    ts_s: u64,
    mono_ns: u64,
) -> DefiEvent {
    DefiEvent {
        chain,
        block_number: block,
        block_hash: block_hash_for(block),
        block_timestamp_s: ts_s,
        base_fee_wei: Wei::ZERO,
        timings: EventTimings::from_wire(mono_ns, (ts_s as i64) * 1_000_000_000, 0),
        payload: DefiPayload::StateBatch {
            updates: vec![StateUpdate::RawCallResult {
                tag: TAG_GATE_FIXED_NATIVE_FEE,
                target: debridge_gate_address(chain).unwrap(),
                success: true,
                return_data: Bytes::from(U256::from(fee_wei.0).abi_encode()),
            }],
        },
    }
}

fn make_cex_event(asset: DlnAssetKind, mid_e8: i64, ts_s: u64, mono_ns: u64) -> DefiEvent {
    let timings = EventTimings::from_wire(mono_ns, (ts_s as i64) * 1_000_000_000, 0);
    DefiEvent {
        chain: ChainId::Arbitrum,
        block_number: 280_000_000,
        block_hash: B256::ZERO,
        block_timestamp_s: ts_s,
        base_fee_wei: Wei::ZERO,
        timings,
        payload: DefiPayload::CexRef(NormalizedEvent {
            venue: VenueId::Hyperliquid,
            symbol: dln_asset_symbol_id(asset).expect("non-stable symbol"),
            seq: mono_ns,
            timings,
            payload: MarketEvent::Bbo {
                bid_px: mid_e8,
                bid_qty: 100 * SCALE,
                ask_px: mid_e8,
                ask_qty: 100 * SCALE,
            },
        }),
    }
}

fn seed_all_live_gate_fees_and_cex(
    strat: &mut DlnEvmFiller,
    block: u64,
    ts_s: u64,
    mono_ns: u64,
) {
    let mut scratch = Vec::new();
    for (idx, &chain) in DLN_PHASE1_CHAINS.iter().enumerate() {
        let fee = default_gate_fixed_native_fee(chain).unwrap();
        strat.on_event(
            &make_gate_fee_event(chain, block, fee, ts_s, mono_ns + (idx as u64) * 1_000),
            &mut scratch,
        );
    }
    let prices = [
        (DlnAssetKind::Eth, 144_713_000_000i64),
        (DlnAssetKind::Btc, 4_962_950_000_000),
        (DlnAssetKind::Bnb, 45_697_000_000),
        (DlnAssetKind::Avax, 562_000_000),
        (DlnAssetKind::Hype, 6_284_050_000),
        (DlnAssetKind::Pol, 6_136_400),
    ];
    for (idx, (asset, px)) in prices.into_iter().enumerate() {
        strat.on_event(
            &make_cex_event(asset, px, ts_s, mono_ns + 50_000 + (idx as u64) * 1_000),
            &mut scratch,
        );
    }
}

#[allow(clippy::too_many_arguments)]
fn build_verified_order(
    nonce: u64,
    src_chain: ChainId,
    dst_chain: ChainId,
    give_token: Address,
    give_amount: u128,
    take_token: Address,
    take_amount: u128,
) -> (DlnOrder, B256) {
    let dln_order = DlnOrder {
        makerOrderNonce: nonce,
        makerSrc: Bytes::copy_from_slice(MAKER_ADDR.as_slice()),
        giveChainId: U256::from(chain_to_dln_chain_id(src_chain).unwrap()),
        giveTokenAddress: Bytes::copy_from_slice(give_token.as_slice()),
        giveAmount: U256::from(give_amount),
        takeChainId: U256::from(chain_to_dln_chain_id(dst_chain).unwrap()),
        takeTokenAddress: Bytes::copy_from_slice(take_token.as_slice()),
        takeAmount: U256::from(take_amount),
        receiverDst: Bytes::copy_from_slice(RECEIVER_ADDR.as_slice()),
        givePatchAuthoritySrc: Bytes::copy_from_slice(MAKER_ADDR.as_slice()),
        orderAuthorityAddressDst: Bytes::copy_from_slice(RECEIVER_ADDR.as_slice()),
        allowedTakerDst: Bytes::new(),
        allowedCancelBeneficiarySrc: Bytes::new(),
        externalCall: Bytes::new(),
    };
    let order_id = get_order_id(&dln_order).expect("valid order ID");
    (dln_order, order_id)
}

#[allow(clippy::too_many_arguments)]
fn make_verified_order_event(
    nonce: u64,
    src_chain: ChainId,
    dst_chain: ChainId,
    give_token: Address,
    give_amount: u128,
    take_token: Address,
    take_amount: u128,
    origin_block: u64,
    origin_block_hash: B256,
    ts_s: u64,
    mono_ns: u64,
) -> (DefiEvent, B256) {
    let (dln_order, order_id) = build_verified_order(
        nonce,
        src_chain,
        dst_chain,
        give_token,
        give_amount,
        take_token,
        take_amount,
    );
    let ev = DefiEvent {
        chain: src_chain,
        block_number: origin_block,
        block_hash: origin_block_hash,
        block_timestamp_s: ts_s,
        base_fee_wei: Wei::from_gwei(1),
        timings: EventTimings::from_wire(mono_ns, (ts_s as i64) * 1_000_000_000, 0),
        payload: DefiPayload::DlnOrderCreated {
            order_id,
            src_chain,
            dst_chain,
            give_token,
            give_amount: RawAmount::from_u128(give_amount),
            take_token,
            take_amount: RawAmount::from_u128(take_amount),
            allowed_taker_dst: None,
            has_external_call: false,
            created_ts_s: ts_s,
            raw_order_data: encode_dln_order(&dln_order),
        },
    };
    (ev, order_id)
}

fn make_outcome(
    intent_id: u64,
    venue: ExecutionVenue,
    status: TxStatus,
) -> TxOutcome {
    TxOutcome {
        intent_id,
        strategy_id: "dln_evm_filler".to_string(),
        venue,
        tx_hash: B256::repeat_byte((intent_id % 250 + 1) as u8),
        status,
        block_number: venue.evm_chain().map(|_| 100),
        gas_used: 200_000,
        realized_gas_cost_usd_e8: UsdE8::from_cents(5),
        realized_pnl_usd_e8: UsdE8(-5_000_000),
        inventory_delta_usd_e8: UsdE8::ZERO,
        reason: None,
        filled_size_e8: None,
    }
}

#[test]
fn config_example_yaml_and_risk_yaml_load_validate_and_reject_placeholders() {
    let all = list_strategies();
    let meta = all
        .iter()
        .find(|m| m.id == "dln_evm_filler")
        .expect("dln_evm_filler must be registered");
    assert_eq!(meta.chains, &DLN_PHASE1_CHAINS);

    let cfg_path = workspace_root().join("config/defi_dln_evm_filler.example.yaml");
    let strat = build_strategy("dln_evm_filler", Some(&cfg_path))
        .expect("example YAML must parse and validate cleanly");
    assert_eq!(strat.id(), "dln_evm_filler");
    assert_eq!(strat.required_chains(), &DLN_PHASE1_CHAINS);

    for &chain in &DLN_PHASE1_CHAINS {
        let specs = strat.state_read_specs(chain);
        assert_eq!(specs.len(), 1, "expected gate fee read spec on {chain}");
    }

    // Verify per-strategy risk config enforces AGENTS.md $35 loss cap, $5k starting pool, $10 gas (M8)
    let risk_path = workspace_root().join("config/defi_risk_dln_evm_filler.example.yaml");
    let risk_limits = DefiRiskLimits::from_yaml_file(&risk_path)
        .expect("config/defi_risk_dln_evm_filler.example.yaml must parse and validate");
    assert_eq!(risk_limits.max_daily_loss_e8, 3_500_000_000);
    assert_eq!(risk_limits.max_tx_notional_usd_e8, 500_000_000_000);
    assert_eq!(risk_limits.max_strategy_inventory_usd_e8, 500_000_000_000);
    assert_eq!(risk_limits.max_gas_usd_per_tx_e8, 1_000_000_000);

    // C-C: Default config (unset wallets) defaults to Address::ZERO and MUST fail loudly!
    let default_cfg = DlnEvmFillerConfig::default();
    assert_eq!(default_cfg.filler_wallet, Address::ZERO);
    assert_eq!(default_cfg.unlock_authority, Address::ZERO);
    assert_eq!(default_cfg.unlock_beneficiary, Address::ZERO);
    assert!(default_cfg.validate().is_err());
    assert!(default_cfg.validate_for_live().is_err());

    // C-C: YAML omitting unlock_beneficiary defaults to Address::ZERO and fails loudly!
    let partial_yaml = format!(
        "filler_wallet: \"{TEST_FILLER_WALLET}\"\nunlock_authority: \"{TEST_FILLER_WALLET}\"\n"
    );
    let partial_cfg: DlnEvmFillerConfig = serde_yaml::from_str(&partial_yaml).unwrap();
    assert_eq!(partial_cfg.unlock_beneficiary, Address::ZERO);
    assert!(partial_cfg.validate().is_err());
    assert!(partial_cfg.validate_for_live().is_err());

    // Reject placeholder addresses (`0x0000...`, `0x1111...`, `0x2222...`, `0x0000...d1a0`)
    // AND ALL 10 well-known public-key Hardhat/Anvil dev addresses (C-C)!
    let mut bad_addrs = vec![
        Address::ZERO,
        address!("0x1111111111111111111111111111111111111111"),
        address!("0x2222222222222222222222222222222222222222"),
        address!("0x000000000000000000000000000000000000d1a0"),
    ];
    bad_addrs.extend_from_slice(&KNOWN_DEV_CHAIN_ADDRESSES);
    for bad in bad_addrs {
        let bad_cfg = DlnEvmFillerConfig {
            filler_wallet: bad,
            unlock_authority: bad,
            unlock_beneficiary: bad,
            ..test_dln_config()
        };
        assert!(
            DlnEvmFiller::new(bad_cfg.clone()).is_err(),
            "placeholder/dev-chain address {bad} must be rejected by validate()"
        );
        assert!(
            bad_cfg.validate_for_live().is_err(),
            "placeholder/dev-chain address {bad} must be rejected by validate_for_live()"
        );
    }

    // C-C: Example sequential placeholder (0x1000...0001) passes offline replay validate(),
    //      but MUST be rejected by validate_for_live()!
    let example_cfg: DlnEvmFillerConfig =
        serde_yaml::from_str(&std::fs::read_to_string(&cfg_path).unwrap()).unwrap();
    assert!(example_cfg.validate().is_ok());
    assert!(
        example_cfg.validate_for_live().is_err(),
        "example placeholder wallet must be rejected in live pre-flight"
    );

    // C-C: unlock_beneficiary != filler_wallet MUST be rejected by validate_for_live()!
    let diverted_beneficiary = DlnEvmFillerConfig {
        unlock_beneficiary: address!("0xde34ef56ab12cd34ef567890ab12cd34ef567890"),
        ..test_dln_config()
    };
    assert!(
        diverted_beneficiary.validate_for_live().is_err(),
        "unlock_beneficiary != filler_wallet must be rejected in live mode"
    );
    assert!(test_dln_config().validate_for_live().is_ok());

    // Reject unlock_authority != filler_wallet (would revert Unauthorized() in sendBatchEvmUnlock)
    let mismatch_auth = DlnEvmFillerConfig {
        unlock_authority: address!("0xde34ef56ab12cd34ef567890ab12cd34ef567890"),
        ..test_dln_config()
    };
    assert!(DlnEvmFiller::new(mismatch_auth).is_err());

    // Reject unlock_execution_fee_wei == 0 (H7)
    let mut zero_exec_fee = test_dln_config();
    zero_exec_fee
        .chain_configs
        .get_mut(&ChainId::Base)
        .unwrap()
        .unlock_execution_fee_wei = 0;
    assert!(DlnEvmFiller::new(zero_exec_fee).is_err());
}

#[test]
fn fixture_events_round_trip_and_carry_cryptographically_verified_order_ids() {
    let events = read_fixture_events(&fixture_path()).expect("fixture JSONL must parse");
    assert!(events.len() >= 90, "expected rich replay fixture");

    let mut dln_order_count = 0usize;
    let mut matched_ids = 0usize;
    let mut forged_ids = 0usize;
    for ev in &events {
        if let DefiPayload::DlnOrderCreated {
            order_id,
            give_amount,
            take_amount,
            raw_order_data,
            ..
        } = &ev.payload
        {
            dln_order_count += 1;
            let decoded =
                decode_dln_order(raw_order_data).expect("fixture raw_order_data must ABI-decode");
            assert_eq!(decoded.giveAmount, give_amount.0);
            assert_eq!(decoded.takeAmount, take_amount.0);
            let computed = get_order_id(&decoded).expect("valid order hash");
            if computed == *order_id {
                matched_ids += 1;
            } else {
                forged_ids += 1;
            }
        }
    }
    assert!(dln_order_count >= 21, "expected >= 21 DLN orders");
    assert!(matched_ids >= 20, "expected >= 20 verified order IDs");
    assert_eq!(forged_ids, 1, "expected exactly 1 forged orderId trap");
}

#[test]
fn profitable_fills_emit_only_fulfill_until_confirmed_then_emit_bid_and_ask_hedges_and_reject_all_traps()
{
    let events = read_fixture_events(&fixture_path()).unwrap();
    let cfg = test_dln_config();
    let expected_wallet = cfg.filler_wallet;
    let mut strat = DlnEvmFiller::new(cfg).unwrap();
    let mut pre_confirm_intents = Vec::new();
    let mut scratch = Vec::new();

    for ev in &events {
        scratch.clear();
        strat.on_event(ev, &mut scratch);
        pre_confirm_intents.append(&mut scratch);
    }

    let stats = strat.stats().clone();

    // 1. H5 invariant: ZERO hedges emitted before on-chain fill confirmation!
    assert_eq!(
        stats.cex_hedges_emitted, 0,
        "H5: MUST NEVER emit CEX/HL hedges simultaneously with fulfillOrder!"
    );

    // 2. All 6 adversarial traps + unlisted tokens + thin-spread/single-unlock-unviable orders rejected:
    assert_eq!(stats.rejected_restricted_taker, 1);
    assert_eq!(stats.rejected_external_call, 1);
    assert!(stats.rejected_dust >= 3);
    assert_eq!(stats.rejected_already_taken, 1);
    assert_eq!(stats.rejected_stale_cex_price, 1);
    assert_eq!(
        stats.rejected_order_id_mismatch, 1,
        "Trap 6 (forged orderId != getOrderId) MUST be rejected loudly"
    );
    assert!(stats.rejected_unlisted_token >= 2);
    assert!(
        stats.rejected_below_profit_floor >= 4,
        "thin-spread orders + $937 Base order failing single-order unlock viability must be rejected, got {}",
        stats.rejected_below_profit_floor
    );
    assert_eq!(
        stats.rejected_unfinalized_exposure_cap, 1,
        "H4: $24k BSC->Polygon order exceeding $15k unfinalized exposure cap must be rejected"
    );

    // 3. Expected profitable fills:
    // - 1 HyperEVM:USDC -> Base:ETH (Bid ETH hedge after confirm)
    // - 1 Base:USDC -> Avalanche:AVAX (Bid AVAX hedge after confirm)
    // - 1 Arbitrum:WETH -> Base:USDC (Ask ETH hedge after confirm!)
    // - 3 Polygon:USDC -> BSC:USDC/USDT stables
    // - 1 BSC:USDC -> Arbitrum:USDT0 $6k (>3 confs)
    // = 7 fills + 1 batch unlock (from 10-order StateBatch) = 8 EVM txs, ZERO hedges yet!
    assert_eq!(stats.orders_filled, 7);
    assert_eq!(stats.batch_unlocks_emitted, 1);
    assert_eq!(stats.orders_unlocked_total, 10);

    let mut fill_intents: Vec<(u64, ChainId)> = Vec::new();
    let mut unlock_txs = 0usize;

    for intent in &pre_confirm_intents {
        match intent {
            DefiIntent::EvmTx(tx) => {
                assert!(tx.intent_id > 0, "every tx must carry non-zero intent_id");
                assert_eq!(
                    tx.from,
                    Some(expected_wallet),
                    "every tx must carry explicit from == filler_wallet"
                );
                assert_eq!(tx.to, DLN_DESTINATION_ADDRESS);

                // Verify per-chain BroadcastMode (MevProtectOnly on BSC/Polygon/Avalanche)
                if matches!(
                    tx.chain,
                    ChainId::Bsc | ChainId::Polygon | ChainId::Avalanche
                ) {
                    assert_eq!(tx.broadcast_mode, BroadcastMode::MevProtectOnly);
                } else {
                    assert_eq!(tx.broadcast_mode, BroadcastMode::PublicFanout);
                }

                if let Ok(call) = decode_fulfill_order_calldata(&tx.calldata) {
                    fill_intents.push((tx.intent_id, tx.chain));
                    assert_eq!(call._unlockAuthority, expected_wallet);
                    assert_eq!(get_order_id(&call._order).unwrap(), call._orderId);
                    if call._order.takeTokenAddress.as_ref() == Address::ZERO.as_slice() {
                        assert_eq!(U256::from(tx.value_wei.0), call._fulFillAmount);
                        assert_eq!(tx.min_out_guard, None);
                    } else {
                        assert_eq!(tx.value_wei, Wei::ZERO);
                        let expected_take_tok =
                            Address::from_slice(&call._order.takeTokenAddress);
                        assert_eq!(
                            tx.min_out_guard,
                            Some((expected_take_tok, RawAmount(call._fulFillAmount))),
                            "min_out_guard must guard destination-chain take_token, NEVER source give_token!"
                        );
                    }
                } else if let Ok(unlock) = decode_send_batch_evm_unlock_calldata(&tx.calldata) {
                    unlock_txs += 1;
                    assert!(tx.is_risk_reducing, "unlock MUST set is_risk_reducing = true");
                    assert_eq!(
                        tx.expected_gross_profit_usd_e8,
                        UsdE8::ZERO,
                        "unlock MUST NOT double-count fill spread as profit"
                    );
                    assert!(unlock._executionFee > U256::ZERO, "H7: executionFee must be > 0");
                    let expected_gate = default_gate_fixed_native_fee(tx.chain).unwrap().0;
                    assert_eq!(
                        U256::from(tx.value_wei.0),
                        U256::from(expected_gate) + unlock._executionFee,
                        "unlock msg.value must equal gate_fee + execution_fee"
                    );
                } else {
                    panic!("unexpected EvmTx calldata");
                }
            }
            DefiIntent::CexOrder(_) | DefiIntent::HyperliquidAction(_) => {
                panic!("H5 violation: hedge emitted before fill confirmation!");
            }
        }
    }

    assert_eq!(fill_intents.len(), 7);
    assert_eq!(unlock_txs, 1);

    // 4. Now confirm all 7 fills via exact `intent_id` and drain post-confirmation hedges!
    for (fill_id, dst_chain) in fill_intents {
        strat.on_tx_outcome(&make_outcome(
            fill_id,
            ExecutionVenue::Evm(dst_chain),
            TxStatus::Confirmed,
        ));
    }

    let mut post_confirm_hedges = Vec::new();
    let last_mono = events.last().unwrap().timings.wire_recv_mono_ns;
    strat.drain_ready_hedges(last_mono, &mut post_confirm_hedges);

    assert_eq!(post_confirm_hedges.len(), 3, "expected 3 post-confirm hedges (2 Bid + 1 Ask)");
    assert_eq!(strat.stats().cex_hedges_emitted, 3);

    let mut eth_bid = 0usize;
    let mut eth_ask = 0usize;
    let mut avax_bid = 0usize;
    for hedge in &post_confirm_hedges {
        assert_eq!(
            hedge.strategy_id(),
            "dln_evm_filler",
            "hedge MUST attribute to dln_evm_filler, NOT cex-hedge!"
        );
        assert!(
            hedge.is_risk_reducing(),
            "post-fill hedge MUST set is_risk_reducing = true"
        );
        match hedge {
            DefiIntent::HyperliquidAction(act) => match &act.action {
                HyperliquidActionKind::PlaceOrder {
                    coin,
                    is_buy,
                    post_only,
                    price_e8,
                    size_e8,
                    ..
                } => {
                    assert!(!post_only, "hedge must be IOC taker (post_only = false)");
                    assert!(*price_e8 > 0 && *size_e8 > 0);
                    match (coin.as_str(), *is_buy) {
                        ("ETH", true) => eth_bid += 1,
                        ("ETH", false) => eth_ask += 1,
                        ("AVAX", true) => avax_bid += 1,
                        other => panic!("unexpected hedge leg: {other:?}"),
                    }
                }
                other => panic!("unexpected HL action: {other:?}"),
            },
            other => panic!("expected HyperliquidAction hedge, got {other:?}"),
        }
    }
    assert_eq!(eth_bid, 1, "expected 1 ETH Bid hedge (HyperEVM USDC -> Base ETH)");
    assert_eq!(avax_bid, 1, "expected 1 AVAX Bid hedge (Base USDC -> Avax AVAX)");
    assert_eq!(eth_ask, 1, "expected 1 ETH Ask hedge (Arbitrum WETH -> Base USDC)");
}

#[test]
fn c6_outcome_matching_is_strictly_by_intent_id_and_never_loses_unlock_order_ids() {
    let mut strat = DlnEvmFiller::new(test_dln_config()).unwrap();
    let mut out = Vec::new();
    let ts = 1_796_820_000u64;
    let mut mono = 1_000_000_000u64;

    for &c in &DLN_PHASE1_CHAINS {
        strat.on_event(&make_head_event(c, 1_000, ts, mono), &mut out);
        mono += 1_000_000;
    }
    seed_all_live_gate_fees_and_cex(&mut strat, 1_000, ts, mono);
    mono += 100_000_000;

    let arb_usdc = address!("0xaf88d065e77c8cc2239327c5edb3a432268e5831");
    let base_usdc = address!("0x833589fcd6edb6e08f4c7c32d4f71b54bda02913");

    // Emit TWO fills on the SAME destination chain (Base): Order A (USDC -> ETH) and Order B (USDC -> USDC)
    let (ev_a, oid_a) = make_verified_order_event(
        1,
        ChainId::Arbitrum,
        ChainId::Base,
        arb_usdc,
        1_750_000_000,
        Address::ZERO,
        1_170_000_000_000_000_000, // ~$1,693 ETH -> +$57 spread
        1_000,
        block_hash_for(1_000),
        ts,
        mono,
    );
    let (ev_b, oid_b) = make_verified_order_event(
        2,
        ChainId::Arbitrum,
        ChainId::Base,
        arb_usdc,
        2_500_000_000,
        base_usdc,
        2_480_000_000, // +$20 spread
        1_000,
        block_hash_for(1_000),
        ts,
        mono + 1_000_000,
    );
    strat.on_event(&ev_a, &mut out);
    strat.on_event(&ev_b, &mut out);
    assert!(out.is_empty());

    // Advance Arbitrum by +1 block -> both Order A and Order B emit `fulfillOrder` on Base!
    mono += 100_000_000;
    strat.on_event(&make_head_event(ChainId::Arbitrum, 1_001, ts + 1, mono), &mut out);
    assert_eq!(out.len(), 2, "only 2 fulfillOrder txs, ZERO premature hedges");

    let fill_a_id = out[0].intent_id();
    let fill_b_id = out[1].intent_id();
    assert_ne!(fill_a_id, fill_b_id);
    assert_eq!(strat.pending_fills_len(), 2);
    out.clear();

    // OUT-OF-ORDER outcomes: confirm fill_b FIRST, then revert fill_a!
    // FIFO matching would have mistakenly queued Order A and dropped Order B!
    strat.on_tx_outcome(&make_outcome(
        fill_b_id,
        ExecutionVenue::Evm(ChainId::Base),
        TxStatus::Confirmed,
    ));
    assert_eq!(strat.pending_fills_len(), 1);
    assert_eq!(strat.corridor_unclaimed_count(ChainId::Arbitrum, ChainId::Base), 1);

    strat.on_tx_outcome(&make_outcome(
        fill_a_id,
        ExecutionVenue::Evm(ChainId::Base),
        TxStatus::Reverted,
    ));
    assert_eq!(strat.pending_fills_len(), 0);
    assert_eq!(
        strat.ready_hedges_len(),
        0,
        "reverted volatile fill A MUST NEVER emit a naked hedge!"
    );
    assert_eq!(strat.corridor_unclaimed_count(ChainId::Arbitrum, ChainId::Base), 1);

    // Duplicate unlock registration for oid_b MUST be ignored!
    assert!(!strat.record_confirmed_fill_for_unlock(
        oid_b,
        ChainId::Arbitrum,
        ChainId::Base,
        UsdE8::from_dollars(2_480),
        1_000,
        ts,
    ));
    assert_eq!(strat.stats().duplicate_unlock_ignored, 1);
    assert_eq!(strat.corridor_unclaimed_count(ChainId::Arbitrum, ChainId::Base), 1);

    // Advance Base head + refresh CEX -> $2,480 >= 20% of $10,000 budget triggers sendBatchEvmUnlock!
    mono += 100_000_000;
    strat.on_event(&make_head_event(ChainId::Base, 1_001, ts + 2, mono), &mut out);
    assert_eq!(out.len(), 1, "expected 1 sendBatchEvmUnlock for Order B");

    let unlock_id_1 = out[0].intent_id();
    let DefiIntent::EvmTx(unlock_tx) = &out[0] else {
        panic!("expected EvmTx");
    };
    let dec = decode_send_batch_evm_unlock_calldata(&unlock_tx.calldata).unwrap();
    assert_eq!(dec._orderIds, vec![oid_b], "ONLY confirmed Order B must be unlocked (NOT reverted Order A!)");
    assert_ne!(dec._orderIds[0], oid_a);
    assert!(unlock_tx.is_risk_reducing);
    assert_eq!(unlock_tx.expected_gross_profit_usd_e8, UsdE8::ZERO);

    // Order B is in UnlockPending(unlock_id_1), NOT deleted!
    assert_eq!(strat.corridor_unclaimed_count(ChainId::Arbitrum, ChainId::Base), 0);
    assert_eq!(strat.pending_unlock_orders_len(), 1);

    // Verify Gate 4 risk guard ACCEPTS this risk-reducing unlock despite 0 gross profit!
    let risk_path = workspace_root().join("config/defi_risk_dln_evm_filler.example.yaml");
    let mut guard = DefiRiskGuard::new(DefiRiskLimits::from_yaml_file(&risk_path).unwrap());
    guard.record_head_observation(ChainId::Base, 0, 1_001, mono);
    guard
        .check_intent(&out[0], mono)
        .expect("is_risk_reducing = true unlock MUST bypass Gate 4 profit floor!");
    out.clear();

    // Simulate unlock REVERT -> Order B MUST return to `Unclaimed` for retry!
    strat.on_tx_outcome(&make_outcome(
        unlock_id_1,
        ExecutionVenue::Evm(ChainId::Base),
        TxStatus::Reverted,
    ));
    assert_eq!(strat.pending_unlock_orders_len(), 0);
    assert_eq!(strat.corridor_unclaimed_count(ChainId::Arbitrum, ChainId::Base), 1);
    assert_eq!(strat.stats().batch_unlocks_failed_requeued, 1);

    // H-F: Backoff is monotonic time (`min_unlock_retry_interval_ns = 15s`), NOT block height!
    // Within 100ms (even on a newer block 1_002), retry stays backed off to prevent spam.
    mono += 100_000_000;
    strat.on_event(&make_head_event(ChainId::Base, 1_002, ts + 3, mono), &mut out);
    assert!(
        out.is_empty(),
        "unlock retry must remain backed off before min_unlock_retry_interval_ns elapses"
    );

    // After >= 15s monotonic time, retry fires EVEN WHEN destination block height is UNCHANGED (1_002)!
    mono += 15_100_000_000;
    seed_all_live_gate_fees_and_cex(&mut strat, 1_002, ts + 18, mono);
    mono += 100_000;
    strat.on_event(&make_head_event(ChainId::Base, 1_002, ts + 18, mono), &mut out);
    assert_eq!(out.len(), 1, "H-F: monotonic retry must fire even on unchanged block height");
    let unlock_id_2 = out[0].intent_id();
    assert_ne!(unlock_id_2, unlock_id_1);
    out.clear();

    // Simulate unlock REJECTED by risk guard -> Order B AGAIN returns to `Unclaimed`!
    strat.on_tx_outcome(&make_outcome(
        unlock_id_2,
        ExecutionVenue::Evm(ChainId::Base),
        TxStatus::Rejected {
            reason: "rate limit".into(),
        },
    ));
    assert_eq!(strat.corridor_unclaimed_count(ChainId::Arbitrum, ChainId::Base), 1);
    assert_eq!(strat.stats().batch_unlocks_failed_requeued, 2);

    // Retry #3 after another 15s succeeds -> ONLY NOW is Order B permanently removed from unlock tracking!
    mono += 15_100_000_000;
    seed_all_live_gate_fees_and_cex(&mut strat, 1_002, ts + 33, mono);
    mono += 100_000;
    strat.on_event(&make_head_event(ChainId::Base, 1_002, ts + 33, mono), &mut out);
    assert_eq!(out.len(), 1);
    let unlock_id_3 = out[0].intent_id();
    strat.on_tx_outcome(&make_outcome(
        unlock_id_3,
        ExecutionVenue::Evm(ChainId::Base),
        TxStatus::Confirmed,
    ));
    assert_eq!(strat.corridor_unclaimed_count(ChainId::Arbitrum, ChainId::Base), 0);
    assert_eq!(strat.pending_unlock_orders_len(), 0);
    assert_eq!(strat.stats().batch_unlocks_confirmed, 1);
    assert_eq!(strat.stats().orders_unlocked_confirmed, 1);
}

#[test]
fn missing_dst_head_missing_gate_fee_and_stale_native_price_fail_closed() {
    let mut strat = DlnEvmFiller::new(test_dln_config()).unwrap();
    let mut out = Vec::new();
    let ts = 1_796_820_000u64;
    let mono = 1_000_000_000u64;

    let arb_usdc = address!("0xaf88d065e77c8cc2239327c5edb3a432268e5831");
    let base_usdc = address!("0x833589fcd6edb6e08f4c7c32d4f71b54bda02913");

    // Seed ONLY Arbitrum (src) head — Base (dst) head is UNKNOWN!
    strat.on_event(&make_head_event(ChainId::Arbitrum, 280_000_100, ts, mono), &mut out);
    strat.on_event(&make_cex_event(DlnAssetKind::Eth, 144_713_000_000, ts, mono + 1_000), &mut out);

    // Submit order on Arbitrum -> Base
    let (ord_ev, _) = make_verified_order_event(
        10,
        ChainId::Arbitrum,
        ChainId::Base,
        arb_usdc,
        3_000_000_000,
        base_usdc,
        2_980_000_000,
        280_000_100,
        block_hash_for(280_000_100),
        ts,
        mono + 2_000,
    );
    strat.on_event(&ord_ev, &mut out);
    // Advance Arbitrum to 1 conf — MUST STAY DEFERRED because Base head is unknown!
    strat.on_event(
        &make_head_event(ChainId::Arbitrum, 280_000_101, ts + 1, mono + 10_000_000),
        &mut out,
    );
    assert!(
        out.is_empty(),
        "C6: MUST NOT emit fill with source block number or 1 when destination head is unknown!"
    );
    assert!(strat.stats().deferred_missing_dst_head >= 1);
    assert_eq!(strat.pending_finality_len(), 1);

    // Now Base head arrives (block 24_000_500), WITHOUT live globalFixedNativeFee() -> MUST FAIL CLOSED!
    strat.on_event(
        &make_head_event(ChainId::Base, 24_000_500, ts + 1, mono + 20_000_000),
        &mut out,
    );
    assert!(
        out.is_empty(),
        "MUST fail closed when live deBridgeGate.globalFixedNativeFee() has not been observed!"
    );
    assert_eq!(strat.stats().rejected_missing_gate_fee, 1);

    // Now deliver live Base globalFixedNativeFee(), submit another order, and make ETH CEX quote STALE (> 2s)
    strat.on_event(
        &make_gate_fee_event(
            ChainId::Base,
            24_000_500,
            default_gate_fixed_native_fee(ChainId::Base).unwrap(),
            ts + 1,
            mono + 25_000_000,
        ),
        &mut out,
    );
    let stale_mono = mono + 5_000_000_000; // +5s (> 2s max_cex_price_age_ns)
    let (ord_stale, _) = make_verified_order_event(
        11,
        ChainId::Arbitrum,
        ChainId::Base,
        arb_usdc,
        3_000_000_000,
        base_usdc,
        2_980_000_000,
        280_000_100,
        block_hash_for(280_000_100),
        ts + 5,
        stale_mono,
    );
    strat.on_event(&ord_stale, &mut out);
    assert!(
        out.is_empty(),
        "MUST fail closed when native ETH gas price is stale (zero static native price fallbacks)!"
    );
    assert_eq!(strat.stats().rejected_stale_cex_price, 1);

    // Refresh ETH CEX quote -> fresh order NOW fills with exact destination block `24_000_500`!
    strat.on_event(
        &make_cex_event(DlnAssetKind::Eth, 144_713_000_000, ts + 6, stale_mono + 10_000),
        &mut out,
    );
    let (ord_ok, _) = make_verified_order_event(
        12,
        ChainId::Arbitrum,
        ChainId::Base,
        arb_usdc,
        3_000_000_000,
        base_usdc,
        2_980_000_000,
        280_000_100,
        block_hash_for(280_000_100),
        ts + 6,
        stale_mono + 20_000,
    );
    strat.on_event(&ord_ok, &mut out);
    assert_eq!(out.len(), 1);
    let DefiIntent::EvmTx(tx) = &out[0] else {
        panic!("expected EvmTx");
    };
    assert_eq!(
        tx.target_block, 24_000_500,
        "target_block MUST be destination chain head (24_000_500), NEVER source block (280_000_100)!"
    );
}

#[test]
fn reorg_shield_cancels_reorged_orders_enforces_confirmations_and_caps_unfinalized_exposure() {
    let cfg = DlnEvmFillerConfig {
        max_unfinalized_exposure_usd_e8: UsdE8::from_dollars(10_000).0,
        ..test_dln_config()
    };
    let mut strat = DlnEvmFiller::new(cfg).unwrap();
    let mut out = Vec::new();
    let base_ts = 1_796_820_000u64;
    let mut mono = 1_000_000_000u64;

    strat.on_event(&make_head_event(ChainId::Bsc, 45_000_100, base_ts, mono), &mut out);
    strat.on_event(&make_head_event(ChainId::Polygon, 65_000_100, base_ts, mono + 1_000), &mut out);
    strat.on_event(&make_head_event(ChainId::Arbitrum, 280_000_100, base_ts, mono + 2_000), &mut out);
    seed_all_live_gate_fees_and_cex(&mut strat, 100, base_ts, mono + 10_000);
    mono += 100_000_000;

    let bsc_usdc = address!("0x8ac76a51cc950d9822d68b83fe1ad97b32cd580d");
    let poly_usdc = address!("0x3c499c542cef5e3811e1192ce70d8cc03d5c3359");
    let arb_usdt0 = address!("0xfd086bc7cd5c481dcc9c85ebe478a1c0b69fcbb9");

    // 1. Unverified source block (block_hash == B256::ZERO) MUST be rejected loudly (H4)
    let (unverified_ev, _) = make_verified_order_event(
        100,
        ChainId::Bsc,
        ChainId::Arbitrum,
        bsc_usdc,
        1_000u128 * 10u128.pow(18),
        arb_usdt0,
        990_000_000,
        45_000_100,
        B256::ZERO,
        base_ts,
        mono,
    );
    strat.on_event(&unverified_ev, &mut out);
    assert_eq!(strat.stats().rejected_unverified_source_block, 1);

    // 2. BSC $6,000 (> $5k) waits for 3 confs; BSC $1,000 (<= $5k) fills at 1 conf
    let (bsc_large, bsc_large_oid) = make_verified_order_event(
        101,
        ChainId::Bsc,
        ChainId::Arbitrum,
        bsc_usdc,
        6_000u128 * 10u128.pow(18),
        arb_usdt0,
        5_975_000_000,
        45_000_100,
        block_hash_for(45_000_100),
        base_ts,
        mono + 1_000,
    );
    let (bsc_small, bsc_small_oid) = make_verified_order_event(
        102,
        ChainId::Bsc,
        ChainId::Arbitrum,
        bsc_usdc,
        1_000u128 * 10u128.pow(18),
        arb_usdt0,
        990_000_000,
        45_000_100,
        block_hash_for(45_000_100),
        base_ts,
        mono + 2_000,
    );
    strat.on_event(&bsc_large, &mut out);
    strat.on_event(&bsc_small, &mut out);
    assert!(out.is_empty());
    assert_eq!(strat.pending_finality_len(), 2);

    mono += 100_000_000;
    strat.on_event(&make_head_event(ChainId::Bsc, 45_000_101, base_ts + 1, mono), &mut out);
    assert_eq!(out.len(), 1);
    if let DefiIntent::EvmTx(tx) = &out[0] {
        assert_eq!(decode_fulfill_order_calldata(&tx.calldata).unwrap()._orderId, bsc_small_oid);
    }
    out.clear();

    mono += 100_000_000;
    strat.on_event(&make_head_event(ChainId::Bsc, 45_000_102, base_ts + 2, mono), &mut out);
    assert!(out.is_empty(), "BSC >$5k must wait at 2 confs");

    mono += 100_000_000;
    strat.on_event(&make_head_event(ChainId::Bsc, 45_000_103, base_ts + 3, mono), &mut out);
    assert_eq!(out.len(), 1, "BSC >$5k fills at 3 confs");
    if let DefiIntent::EvmTx(tx) = &out[0] {
        assert_eq!(decode_fulfill_order_calldata(&tx.calldata).unwrap()._orderId, bsc_large_oid);
    }
    out.clear();

    // 3. Unfinalized exposure cap ($10k): current unfinalized exposure is $990 + $5,975 = $6,965.
    // A second $6,000 order ($12,965 > $10,000 cap) MUST be rejected until finalized_block advances!
    let (bsc_cap_ev, _) = make_verified_order_event(
        103,
        ChainId::Bsc,
        ChainId::Arbitrum,
        bsc_usdc,
        6_000u128 * 10u128.pow(18),
        arb_usdt0,
        5_975_000_000,
        45_000_100,
        block_hash_for(45_000_100),
        base_ts + 3,
        mono + 1_000,
    );
    strat.on_event(&bsc_cap_ev, &mut out);
    assert!(out.is_empty(), "order exceeding unfinalized exposure cap must be rejected");
    assert_eq!(strat.stats().rejected_unfinalized_exposure_cap, 1);

    // 4. REORG TEST (H4): submit a Polygon $8k order at block 65_000_100 (hash H100),
    // then deliver a REORGED head at 65_000_101 whose parent_hash != H100!
    // Even after advancing to 65_000_105, the reorged order MUST NEVER fill!
    let (poly_reorg_ev, _) = make_verified_order_event(
        104,
        ChainId::Polygon,
        ChainId::Arbitrum,
        poly_usdc,
        8_000_000_000,
        arb_usdt0,
        7_960_000_000,
        65_000_100,
        block_hash_for(65_000_100),
        base_ts + 4,
        mono + 5_000,
    );
    strat.on_event(&poly_reorg_ev, &mut out);
    assert_eq!(strat.pending_finality_len(), 1);

    // Deliver forked block 65_000_101 with DIFFERENT parent_hash (0xEE.. != hash(65_000_100))!
    let forked_hash_101 = B256::repeat_byte(0xE1);
    strat.on_event(
        &make_head_event_with_hashes(
            ChainId::Polygon,
            65_000_101,
            forked_hash_101,
            B256::repeat_byte(0xEE),
            base_ts + 5,
            mono + 100_000_000,
        ),
        &mut out,
    );
    assert_eq!(strat.stats().reorgs_detected, 1);
    assert_eq!(strat.stats().dropped_reorged_orders, 1);
    assert_eq!(strat.pending_finality_len(), 0);

    // Advance Polygon to +5 blocks — reorged order is GONE and NEVER fills!
    let mut prev_h = forked_hash_101;
    for step in 2u64..=5 {
        let next_h = B256::repeat_byte(0xE0 + step as u8);
        strat.on_event(
            &make_head_event_with_hashes(
                ChainId::Polygon,
                65_000_100 + step,
                next_h,
                prev_h,
                base_ts + 4 + step,
                mono + step * 100_000_000,
            ),
            &mut out,
        );
        prev_h = next_h;
    }
    assert!(out.is_empty(), "reorged order MUST NEVER gain confirmations or fill!");

    // 5. `takeOrders` Multicall3 cross-check marks a queued order as taken and evicts it!
    let (taken_ev, taken_oid) = make_verified_order_event(
        105,
        ChainId::Polygon,
        ChainId::Arbitrum,
        poly_usdc,
        1_000_000_000,
        arb_usdt0,
        990_000_000,
        65_000_105,
        prev_h,
        base_ts + 10,
        mono + 600_000_000,
    );
    strat.on_event(&taken_ev, &mut out);
    assert_eq!(strat.pending_finality_len(), 1);
    let read_spec = strat.register_take_order_read_spec(taken_oid);
    let ret_bytes = IDlnDestination::takeOrdersCall::abi_encode_returns(
        &IDlnDestination::takeOrdersReturn {
            status: 1, // Fulfilled by another taker!
            takerAddress: MAKER_ADDR,
            giveChainId: 137,
            bigGiveChainId: U256::ZERO,
        },
    );
    strat.on_event(
        &DefiEvent {
            chain: ChainId::Arbitrum,
            block_number: 280_000_101,
            block_hash: block_hash_for(280_000_101),
            block_timestamp_s: base_ts + 10,
            base_fee_wei: Wei::ZERO,
            timings: EventTimings::from_wire(mono + 610_000_000, (base_ts as i64) * 1_000_000_000, 0),
            payload: DefiPayload::StateBatch {
                updates: vec![StateUpdate::RawCallResult {
                    tag: read_spec.tag,
                    target: read_spec.target,
                    success: true,
                    return_data: Bytes::from(ret_bytes),
                }],
            },
        },
        &mut out,
    );
    assert_eq!(
        strat.pending_finality_len(),
        0,
        "takeOrders multicall showing Fulfilled must evict queued order immediately"
    );
}

#[test]
fn batch_unlock_scheduler_fires_on_count_capital_age_and_enforces_50_order_cap() {
    let cfg = DlnEvmFillerConfig {
        default_corridor_budget_usd_e8: UsdE8::from_dollars(10_000).0, // 20% trigger = $2,000
        ..test_dln_config()
    };
    let mut strat = DlnEvmFiller::new(cfg.clone()).unwrap();
    let mut out = Vec::new();
    let t0 = 1_796_820_000u64;
    let mut mono = 1_000_000_000u64;

    for &c in &DLN_PHASE1_CHAINS {
        strat.on_event(&make_head_event(c, 1_000, t0, mono), &mut out);
        mono += 1_000_000;
    }
    seed_all_live_gate_fees_and_cex(&mut strat, 1_000, t0, mono);
    mono += 100_000_000;

    // 1. Count trigger (>= 10): 9 small fills ($150 each = $1,350 < $2,000 capital) do NOT trigger
    for i in 0u8..9 {
        assert!(strat.record_confirmed_fill_for_unlock(
            B256::repeat_byte(i + 1),
            ChainId::Arbitrum,
            ChainId::Base,
            UsdE8::from_dollars(150),
            1_000,
            t0,
        ));
    }
    strat.on_event(&make_head_event(ChainId::Base, 1_001, t0 + 10, mono), &mut out);
    assert!(out.is_empty(), "9 fills below 20% budget and <15m must not unlock yet");
    assert_eq!(strat.corridor_unclaimed_count(ChainId::Arbitrum, ChainId::Base), 9);

    // 10th fill triggers sendBatchEvmUnlock with 10 order IDs + non-zero executionFee!
    assert!(strat.record_confirmed_fill_for_unlock(
        B256::repeat_byte(10),
        ChainId::Arbitrum,
        ChainId::Base,
        UsdE8::from_dollars(150),
        1_000,
        t0,
    ));
    mono += 100_000_000;
    strat.on_event(&make_head_event(ChainId::Base, 1_002, t0 + 20, mono), &mut out);
    assert_eq!(out.len(), 1);
    if let DefiIntent::EvmTx(tx) = &out[0] {
        let dec = decode_send_batch_evm_unlock_calldata(&tx.calldata).unwrap();
        assert_eq!(dec._orderIds.len(), 10);
        let expected_exec = cfg.chain_configs[&ChainId::Base].unlock_execution_fee_wei;
        let expected_gate = default_gate_fixed_native_fee(ChainId::Base).unwrap().0;
        assert_eq!(dec._executionFee, U256::from(expected_exec));
        assert_eq!(tx.value_wei, Wei(expected_gate + expected_exec));
        assert!(tx.is_risk_reducing);
        assert_eq!(tx.expected_gross_profit_usd_e8, UsdE8::ZERO);
    } else {
        panic!("expected EvmTx");
    }
    strat.on_tx_outcome(&make_outcome(
        out[0].intent_id(),
        ExecutionVenue::Evm(ChainId::Base),
        TxStatus::Confirmed,
    ));
    assert_eq!(strat.corridor_unclaimed_count(ChainId::Arbitrum, ChainId::Base), 0);
    out.clear();

    // 2. Capital trigger (>= 20% of $10,000 = $2,000): single $2,000 fill triggers immediately!
    assert!(strat.record_confirmed_fill_for_unlock(
        B256::repeat_byte(0xAA),
        ChainId::HyperEvm,
        ChainId::Arbitrum,
        UsdE8::from_dollars(2_000),
        1_000,
        t0 + 20,
    ));
    mono += 100_000_000;
    strat.on_event(&make_head_event(ChainId::Arbitrum, 1_001, t0 + 25, mono), &mut out);
    assert_eq!(out.len(), 1, "locked capital >= 20% of budget must trigger batch unlock");
    strat.on_tx_outcome(&make_outcome(
        out[0].intent_id(),
        ExecutionVenue::Evm(ChainId::Arbitrum),
        TxStatus::Confirmed,
    ));
    out.clear();

    // 3. Age trigger (>= 900s = 15 min) using destination chain's own timestamp:
    assert!(strat.record_confirmed_fill_for_unlock(
        B256::repeat_byte(0xBB),
        ChainId::Base,
        ChainId::Avalanche,
        UsdE8::from_dollars(500),
        1_000,
        t0 + 30,
    ));
    mono += 100_000_000;
    strat.on_event(&make_head_event(ChainId::Avalanche, 1_001, t0 + 30 + 899, mono), &mut out);
    assert!(out.is_empty(), "899s age must NOT trigger yet");
    mono += 100_000_000;
    strat.on_event(&make_head_event(ChainId::Avalanche, 1_002, t0 + 30 + 900, mono), &mut out);
    assert_eq!(out.len(), 1, "900s age must trigger batch unlock");
    strat.on_tx_outcome(&make_outcome(
        out[0].intent_id(),
        ExecutionVenue::Evm(ChainId::Avalanche),
        TxStatus::Confirmed,
    ));
    out.clear();

    // 4. Hard 50-order on-chain cap: 63 queued orders split into [50, 13] batches!
    for i in 0u8..63 {
        let mut bytes = [0u8; 32];
        bytes[0] = 0xEE;
        bytes[31] = i;
        assert!(strat.record_confirmed_fill_for_unlock(
            B256::from(bytes),
            ChainId::Polygon,
            ChainId::Bsc,
            UsdE8::from_dollars(100),
            1_000,
            t0 + 1_000,
        ));
    }
    mono += 100_000_000;
    strat.on_event(&make_head_event(ChainId::Bsc, 1_001, t0 + 1_005, mono), &mut out);
    assert_eq!(out.len(), 2, "63 queued orders must split into two batches [50, 13]");
    let batch_lens: Vec<usize> = out
        .iter()
        .map(|intent| match intent {
            DefiIntent::EvmTx(tx) => decode_send_batch_evm_unlock_calldata(&tx.calldata)
                .unwrap()
                ._orderIds
                .len(),
            _ => panic!("expected EvmTx"),
        })
        .collect();
    assert_eq!(batch_lens, vec![MAX_BATCH_EVM_UNLOCK_ORDERS, 13]);
    assert_eq!(strat.pending_unlock_orders_len(), 63);
}

#[test]
fn created_order_log_event_path_verifies_get_order_id_and_hedges_only_after_confirm() {
    let mut strat = DlnEvmFiller::new(test_dln_config()).unwrap();
    let mut out = Vec::new();
    let ts = 1_796_820_500u64;
    let mut mono = 1_000_000_000u64;

    strat.on_event(&make_head_event(ChainId::HyperEvm, 51_500_000, ts, mono), &mut out);
    strat.on_event(&make_head_event(ChainId::Base, 24_000_000, ts, mono + 1_000), &mut out);
    seed_all_live_gate_fees_and_cex(&mut strat, 24_000_000, ts, mono + 10_000);
    mono += 100_000_000;

    let (order, valid_order_id) = build_verified_order(
        777,
        ChainId::HyperEvm,
        ChainId::Base,
        address!("0xb88339cb7199b77e23db6e890353e22632ba630f"),
        1_703_504_097,
        Address::ZERO,
        1_170_583_666_150_557_570,
    );

    // 1. Forged orderId in CreatedOrder log MUST be rejected loudly
    let forged_log = IDlnSource::CreatedOrder {
        order: order.clone(),
        orderId: B256::repeat_byte(0x99),
        affiliateFee: Bytes::new(),
        nativeFixFee: U256::from(50_000_000_000_000_000u128),
        percentFee: U256::from(681_401u64),
        referralCode: 0,
        metadata: Bytes::new(),
    }
    .encode_log_data();
    strat.on_event(
        &DefiEvent {
            chain: ChainId::HyperEvm,
            block_number: 51_500_000,
            block_hash: block_hash_for(51_500_000),
            block_timestamp_s: ts,
            base_fee_wei: Wei::from_gwei(1),
            timings: EventTimings::from_wire(mono, (ts as i64) * 1_000_000_000, 0),
            payload: DefiPayload::LogEvent {
                address: DLN_SOURCE_ADDRESS,
                topics: forged_log.topics().to_vec(),
                data: forged_log.data,
                tx_hash: B256::repeat_byte(0x21),
                log_index: 0,
            },
        },
        &mut out,
    );
    assert_eq!(strat.stats().rejected_order_id_mismatch, 1);
    assert_eq!(strat.pending_finality_len(), 0);

    // 2. Valid CreatedOrder log queues for 1 conf, then emits ONLY fulfillOrder!
    let valid_log = IDlnSource::CreatedOrder {
        order,
        orderId: valid_order_id,
        affiliateFee: Bytes::new(),
        nativeFixFee: U256::from(50_000_000_000_000_000u128),
        percentFee: U256::from(681_401u64),
        referralCode: 0,
        metadata: Bytes::new(),
    }
    .encode_log_data();
    strat.on_event(
        &DefiEvent {
            chain: ChainId::HyperEvm,
            block_number: 51_500_000,
            block_hash: block_hash_for(51_500_000),
            block_timestamp_s: ts,
            base_fee_wei: Wei::from_gwei(1),
            timings: EventTimings::from_wire(mono + 1_000, (ts as i64) * 1_000_000_000, 0),
            payload: DefiPayload::LogEvent {
                address: DLN_SOURCE_ADDRESS,
                topics: valid_log.topics().to_vec(),
                data: valid_log.data,
                tx_hash: B256::repeat_byte(0x22),
                log_index: 0,
            },
        },
        &mut out,
    );
    assert!(out.is_empty());

    mono += 100_000_000;
    strat.on_event(&make_head_event(ChainId::HyperEvm, 51_500_001, ts + 1, mono), &mut out);
    assert_eq!(out.len(), 1, "H5: ONLY fulfillOrder emitted before on-chain confirmation");
    assert!(matches!(out[0], DefiIntent::EvmTx(_)));
    let fill_id = out[0].intent_id();
    out.clear();

    // 3. Confirm fill -> next event drains the ETH Bid hedge with strategy attribution & risk_reducing = true!
    strat.on_tx_outcome(&make_outcome(
        fill_id,
        ExecutionVenue::Evm(ChainId::Base),
        TxStatus::Confirmed,
    ));
    strat.on_event(&make_head_event(ChainId::Base, 24_000_001, ts + 2, mono + 50_000_000), &mut out);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].strategy_id(), "dln_evm_filler");
    assert!(out[0].is_risk_reducing());
    assert!(matches!(out[0], DefiIntent::HyperliquidAction(_)));
}

#[tokio::test]
async fn shipped_strategy_and_risk_yaml_replay_cleanly_across_delays_and_guarded_paper_executor() {
    let events = read_fixture_events(&fixture_path()).unwrap();

    // Load BOTH shipped example YAMLs directly from disk (Requirement 5!)
    let strat_yaml_path = workspace_root().join("config/defi_dln_evm_filler.example.yaml");
    let risk_yaml_path = workspace_root().join("config/defi_risk_dln_evm_filler.example.yaml");
    let risk_limits = DefiRiskLimits::from_yaml_file(&risk_yaml_path)
        .expect("shipped defi_risk_dln_evm_filler.example.yaml must load cleanly");

    let strat_cfg_str = std::fs::read_to_string(&strat_yaml_path).unwrap();
    let strat_cfg: DlnEvmFillerConfig = serde_yaml::from_str(&strat_cfg_str).unwrap();

    let stress = ReplayStressConfig {
        gas_multiplier_bps: 10_000,
        profit_decay_per_delay_bps: 250,
        fallback_step_ns: 500_000_000,
        risk_limits: risk_limits.clone(),
    };

    // Interactive factory replay across delays [0, 1, 2, 5] delivering EVERY TxOutcome back!
    let report = run_replay_with_factory(
        || DlnEvmFiller::new(strat_cfg.clone()).unwrap(),
        &events,
        &[0, 1, 2, 5],
        &stress,
    )
    .expect("shipped strategy + risk YAML replay across delays [0, 1, 2, 5] must succeed");

    assert_eq!(report.strategy_id, "dln_evm_filler");
    assert_eq!(report.runs.len(), 4);

    for run in &report.runs {
        eprintln!(
            "DLN_REPLAY delay={} events={} emitted={} accepted={} rejected={} outcomes={} gross={} cost={} net={} p50_ns={} rejects={:?}",
            run.delay_steps,
            run.events_processed,
            run.intents_emitted,
            run.risk_accepted,
            run.risk_rejected,
            run.outcomes_delivered,
            run.gross_profit_usd_e8,
            run.gas_and_fee_cost_usd_e8,
            run.net_profit_usd_e8,
            run.decision_latency_p50_ns,
            run.reject_breakdown,
        );
    }

    // At delay 0: shipped $5k starting-pool risk YAML (M8) accepts all fills <= $5k notional/inventory,
    // all post-confirm hedges, and all risk-reducing batch unlocks; any rejections are strictly
    // Gate 6 notional/inventory caps (zero profit/gas/head/halt rejections!).
    assert_eq!(report.runs[0].events_processed, events.len() as u64);
    assert!(report.runs[0].intents_emitted >= 11);
    assert!(report.runs[0].risk_accepted >= 8);
    for (reason, &cnt) in &report.runs[0].reject_breakdown {
        assert!(
            reason == "gate6_notional" || reason == "gate6_inventory",
            "unexpected non-Gate-6 rejection under shipped $5k risk YAML: {reason}={cnt}"
        );
    }
    assert!(report.runs[0].net_profit_usd_e8 > UsdE8::from_dollars(20));

    for run in &report.runs {
        assert_eq!(run.events_processed, events.len() as u64);
        assert_eq!(run.risk_accepted + run.risk_rejected, run.intents_emitted);
        assert!(run.net_profit_usd_e8 > UsdE8::ZERO);
        assert!(
            run.decision_latency_p50_ns < 1_000_000,
            "p50 decision latency too slow: {} ns",
            run.decision_latency_p50_ns
        );
    }
    assert!(report.runs[0].net_profit_usd_e8 > report.runs[1].net_profit_usd_e8);
    assert!(report.runs[0].net_profit_usd_e8 > report.runs[2].net_profit_usd_e8);
    assert!(report.runs[0].net_profit_usd_e8 > report.runs[3].net_profit_usd_e8);

    // End-to-end execution through GuardedDefiExecutor<PaperShadowExecutor> with shipped YAMLs!
    let clock = MonotonicClock::new();
    let guard = Arc::new(Mutex::new(DefiRiskGuard::new(risk_limits)));
    let paper = PaperShadowExecutor::new(clock);
    let guarded = GuardedDefiExecutor::new(paper, Arc::clone(&guard), clock);

    let mut live_strat = DlnEvmFiller::new(strat_cfg).unwrap();
    let mut emitted = Vec::new();
    let mut submitted_ok = 0u64;
    let mut confirmed_count = 0u64;
    let mut bid_hedges = 0u64;
    let mut ask_hedges = 0u64;

    let mut rejected_by_cap = 0u64;
    for ev in &events {
        let now_ns = clock.now_mono_ns();
        if matches!(ev.payload, DefiPayload::CexRef(_)) {
            guard
                .lock()
                .record_venue_heartbeat(ExecutionVenue::Cex, now_ns);
        } else if ev.block_number > 0 {
            guard
                .lock()
                .record_head_observation(ev.chain, 0, ev.block_number, now_ns);
        }

        emitted.clear();
        live_strat.on_event(ev, &mut emitted);
        for intent in &emitted {
            match guarded.submit(intent).await {
                Ok(ack) => {
                    if let DefiIntent::HyperliquidAction(act) = intent
                        && let HyperliquidActionKind::PlaceOrder { is_buy, .. } = &act.action
                    {
                        if *is_buy {
                            bid_hedges += 1;
                        } else {
                            ask_hedges += 1;
                        }
                    }
                    assert_eq!(ack.provider_name, "paper-shadow");
                    submitted_ok += 1;

                    let outcomes = guarded.poll_outcomes().await.unwrap();
                    for outcome in &outcomes {
                        assert_eq!(outcome.status, TxStatus::Confirmed);
                        confirmed_count += 1;
                        live_strat.on_tx_outcome(outcome);
                    }
                }
                Err(mm_defi_core::DefiExecError::RiskRejected(v))
                    if matches!(
                        v,
                        mm_defi_core::DefiRiskViolation::TxNotionalExceeded { .. }
                            | mm_defi_core::DefiRiskViolation::InventoryExceeded { .. }
                    ) =>
                {
                    rejected_by_cap += 1;
                    live_strat.on_tx_outcome(&TxOutcome {
                        intent_id: intent.intent_id(),
                        strategy_id: intent.strategy_id().to_string(),
                        venue: intent.venue(),
                        tx_hash: B256::ZERO,
                        status: TxStatus::Rejected {
                            reason: v.to_string(),
                        },
                        block_number: None,
                        gas_used: 0,
                        realized_gas_cost_usd_e8: UsdE8::ZERO,
                        realized_pnl_usd_e8: UsdE8::ZERO,
                        inventory_delta_usd_e8: UsdE8::ZERO,
                        reason: Some(v.to_string()),
                        filled_size_e8: None,
                    });
                }
                Err(err) => panic!("unexpected GuardedDefiExecutor error on shipped YAML: {err}"),
            }
        }
    }

    assert_eq!(submitted_ok, confirmed_count);
    assert!(rejected_by_cap >= 1, "shipped $5k cap must reject over-cap fills cleanly");
    assert!(live_strat.stats().fills_confirmed >= 4);
    assert!(live_strat.stats().cex_hedges_confirmed >= 2);
    assert!(bid_hedges >= 1);
    assert!(ask_hedges >= 1);
    assert!(live_strat.stats().batch_unlocks_confirmed >= 1);
    assert_eq!(live_strat.pending_fills_len(), 0);
    assert_eq!(live_strat.pending_unlock_orders_len(), 0);

    for &c in &DLN_PHASE1_CHAINS {
        assert_eq!(guard.lock().pending_nonces(c), 0);
    }
}

#[tokio::test]
async fn live_collector_filters_created_states_rejects_incomplete_placeholders_and_verifies_take_orders()
{
    let server = MockServer::start().await;

    // Build two cryptographically valid orders: one open (NotSet on-chain), one already taken (Fulfilled)
    let (open_order, open_oid) = build_verified_order(
        42_001,
        ChainId::HyperEvm,
        ChainId::Base,
        address!("0xb88339cb7199b77e23db6e890353e22632ba630f"),
        1_703_504_097,
        Address::ZERO,
        1_170_583_666_150_557_570,
    );
    let (taken_order, taken_oid) = build_verified_order(
        42_002,
        ChainId::HyperEvm,
        ChainId::Base,
        address!("0xb88339cb7199b77e23db6e890353e22632ba630f"),
        2_000_000_000,
        Address::ZERO,
        1_370_000_000_000_000_000,
    );
    let _ = (open_order, taken_order);

    // Require `"orderStates": ["Created"]` in POST body! (H6)
    Mock::given(method("POST"))
        .and(path("/Orders/filteredList"))
        .and(body_partial_json(serde_json::json!({
            "orderStates": ["Created"]
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "orders": [
                // 1. Valid complete order with verified getOrderId (open on-chain)
                {
                    "orderId": { "stringValue": format!("{open_oid:#x}") },
                    "state": "Created",
                    "creationTimestamp": 1796815860u64,
                    "externalCallState": "NoExtCall",
                    "giveOfferWithMetadata": {
                        "chainId": { "bigIntegerValue": 100000022u64 },
                        "tokenAddress": { "stringValue": "0xb88339cb7199b77e23db6e890353e22632ba630f" },
                        "amount": { "stringValue": "1703504097" }
                    },
                    "takeOfferWithMetadata": {
                        "chainId": { "bigIntegerValue": 8453u64 },
                        "tokenAddress": { "stringValue": "0x0000000000000000000000000000000000000000" },
                        "amount": { "stringValue": "1170583666150557570" }
                    },
                    "orderStruct": {
                        "makerOrderNonce": 42001u64,
                        "makerSrc": { "stringValue": format!("{MAKER_ADDR:#x}") },
                        "receiverDst": { "stringValue": format!("{RECEIVER_ADDR:#x}") },
                        "givePatchAuthoritySrc": { "stringValue": format!("{MAKER_ADDR:#x}") },
                        "orderAuthorityAddressDst": { "stringValue": format!("{RECEIVER_ADDR:#x}") },
                        "allowedTakerDst": { "stringValue": "0x" },
                        "allowedCancelBeneficiarySrc": { "stringValue": "0x" }
                    }
                },
                // 2. Incomplete order missing orderStruct (MUST skip, ZERO 0xAA/0xBB/idx+1 placeholders!)
                {
                    "orderId": { "stringValue": format!("{:#x}", B256::repeat_byte(0x11)) },
                    "state": "Created",
                    "externalCallState": "NoExtCall",
                    "giveOfferWithMetadata": {
                        "chainId": { "bigIntegerValue": 100000022u64 },
                        "tokenAddress": { "stringValue": "0xb88339cb7199b77e23db6e890353e22632ba630f" },
                        "amount": { "stringValue": "1703504097" }
                    },
                    "takeOfferWithMetadata": {
                        "chainId": { "bigIntegerValue": 8453u64 },
                        "tokenAddress": { "stringValue": "0x0000000000000000000000000000000000000000" },
                        "amount": { "stringValue": "1170583666150557570" }
                    }
                },
                // 3. Unparseable allowedTakerDst (MUST skip, NEVER coerce to None!)
                {
                    "orderId": { "stringValue": format!("{open_oid:#x}") },
                    "state": "Created",
                    "externalCallState": "NoExtCall",
                    "giveOfferWithMetadata": {
                        "chainId": { "bigIntegerValue": 100000022u64 },
                        "tokenAddress": { "stringValue": "0xb88339cb7199b77e23db6e890353e22632ba630f" },
                        "amount": { "stringValue": "1703504097" }
                    },
                    "takeOfferWithMetadata": {
                        "chainId": { "bigIntegerValue": 8453u64 },
                        "tokenAddress": { "stringValue": "0x0000000000000000000000000000000000000000" },
                        "amount": { "stringValue": "1170583666150557570" }
                    },
                    "orderStruct": {
                        "makerOrderNonce": 42001u64,
                        "makerSrc": { "stringValue": format!("{MAKER_ADDR:#x}") },
                        "receiverDst": { "stringValue": format!("{RECEIVER_ADDR:#x}") },
                        "givePatchAuthoritySrc": { "stringValue": format!("{MAKER_ADDR:#x}") },
                        "orderAuthorityAddressDst": { "stringValue": format!("{RECEIVER_ADDR:#x}") },
                        "allowedTakerDst": { "stringValue": "not-a-valid-address" }
                    }
                },
                // 4. Missing externalCallState (MUST skip, NEVER coerce to false!)
                {
                    "orderId": { "stringValue": format!("{open_oid:#x}") },
                    "state": "Created",
                    "giveOfferWithMetadata": {
                        "chainId": { "bigIntegerValue": 100000022u64 },
                        "tokenAddress": { "stringValue": "0xb88339cb7199b77e23db6e890353e22632ba630f" },
                        "amount": { "stringValue": "1703504097" }
                    },
                    "takeOfferWithMetadata": {
                        "chainId": { "bigIntegerValue": 8453u64 },
                        "tokenAddress": { "stringValue": "0x0000000000000000000000000000000000000000" },
                        "amount": { "stringValue": "1170583666150557570" }
                    },
                    "orderStruct": {
                        "makerOrderNonce": 42001u64,
                        "makerSrc": { "stringValue": format!("{MAKER_ADDR:#x}") },
                        "receiverDst": { "stringValue": format!("{RECEIVER_ADDR:#x}") },
                        "givePatchAuthoritySrc": { "stringValue": format!("{MAKER_ADDR:#x}") },
                        "orderAuthorityAddressDst": { "stringValue": format!("{RECEIVER_ADDR:#x}") }
                    }
                },
                // 5. Forged orderId mismatch (complete fields, wrong orderId -> MUST skip!)
                {
                    "orderId": { "stringValue": format!("{:#x}", B256::repeat_byte(0xFE)) },
                    "state": "Created",
                    "externalCallState": "NoExtCall",
                    "giveOfferWithMetadata": {
                        "chainId": { "bigIntegerValue": 100000022u64 },
                        "tokenAddress": { "stringValue": "0xb88339cb7199b77e23db6e890353e22632ba630f" },
                        "amount": { "stringValue": "1703504097" }
                    },
                    "takeOfferWithMetadata": {
                        "chainId": { "bigIntegerValue": 8453u64 },
                        "tokenAddress": { "stringValue": "0x0000000000000000000000000000000000000000" },
                        "amount": { "stringValue": "1170583666150557570" }
                    },
                    "orderStruct": {
                        "makerOrderNonce": 42001u64,
                        "makerSrc": { "stringValue": format!("{MAKER_ADDR:#x}") },
                        "receiverDst": { "stringValue": format!("{RECEIVER_ADDR:#x}") },
                        "givePatchAuthoritySrc": { "stringValue": format!("{MAKER_ADDR:#x}") },
                        "orderAuthorityAddressDst": { "stringValue": format!("{RECEIVER_ADDR:#x}") }
                    }
                },
                // 6. Complete valid order that is ALREADY TAKEN on-chain via takeOrders RPC!
                {
                    "orderId": { "stringValue": format!("{taken_oid:#x}") },
                    "state": "Created",
                    "externalCallState": "NoExtCall",
                    "giveOfferWithMetadata": {
                        "chainId": { "bigIntegerValue": 100000022u64 },
                        "tokenAddress": { "stringValue": "0xb88339cb7199b77e23db6e890353e22632ba630f" },
                        "amount": { "stringValue": "2000000000" }
                    },
                    "takeOfferWithMetadata": {
                        "chainId": { "bigIntegerValue": 8453u64 },
                        "tokenAddress": { "stringValue": "0x0000000000000000000000000000000000000000" },
                        "amount": { "stringValue": "1370000000000000000" }
                    },
                    "orderStruct": {
                        "makerOrderNonce": 42002u64,
                        "makerSrc": { "stringValue": format!("{MAKER_ADDR:#x}") },
                        "receiverDst": { "stringValue": format!("{RECEIVER_ADDR:#x}") },
                        "givePatchAuthoritySrc": { "stringValue": format!("{MAKER_ADDR:#x}") },
                        "orderAuthorityAddressDst": { "stringValue": format!("{RECEIVER_ADDR:#x}") }
                    }
                }
            ]
        })))
        .mount(&server)
        .await;

    // Mock Base JSON-RPC: responds to globalFixedNativeFee(), takeOrders(open_oid) -> NotSet,
    // and takeOrders(taken_oid) -> Fulfilled!
    let base_fee_hex = format!(
        "0x{}",
        hex::encode(U256::from(default_gate_fixed_native_fee(ChainId::Base).unwrap().0).abi_encode())
    );
    let open_take_hex = format!(
        "0x{}",
        hex::encode(IDlnDestination::takeOrdersCall::abi_encode_returns(
            &IDlnDestination::takeOrdersReturn {
                status: 0,
                takerAddress: Address::ZERO,
                giveChainId: 0,
                bigGiveChainId: U256::ZERO,
            }
        ))
    );
    let fulfilled_take_hex = format!(
        "0x{}",
        hex::encode(IDlnDestination::takeOrdersCall::abi_encode_returns(
            &IDlnDestination::takeOrdersReturn {
                status: 1,
                takerAddress: MAKER_ADDR,
                giveChainId: 100_000_022,
                bigGiveChainId: U256::ZERO,
            }
        ))
    );

    let open_call_data = format!(
        "0x{}",
        hex::encode(mm_defi_evm::protocols::dln::encode_take_orders_calldata(open_oid))
    );
    let taken_call_data = format!(
        "0x{}",
        hex::encode(mm_defi_evm::protocols::dln::encode_take_orders_calldata(taken_oid))
    );
    let gate_fee_call_data = format!(
        "0x{}",
        hex::encode(mm_defi_evm::protocols::dln::encode_global_fixed_native_fee_calldata())
    );

    Mock::given(method("POST"))
        .and(path("/rpc/base"))
        .and(body_partial_json(serde_json::json!({
            "params": [{ "data": gate_fee_call_data }, "latest"]
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "jsonrpc": "2.0", "id": 1, "result": base_fee_hex
        })))
        .mount(&server)
        .await;

    Mock::given(method("POST"))
        .and(path("/rpc/base"))
        .and(body_partial_json(serde_json::json!({
            "params": [{ "data": open_call_data }, "latest"]
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "jsonrpc": "2.0", "id": 1, "result": open_take_hex
        })))
        .mount(&server)
        .await;

    Mock::given(method("POST"))
        .and(path("/rpc/base"))
        .and(body_partial_json(serde_json::json!({
            "params": [{ "data": taken_call_data }, "latest"]
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "jsonrpc": "2.0", "id": 1, "result": fulfilled_take_hex
        })))
        .mount(&server)
        .await;

    // Simulate Hyperliquid 503 outage -> must cleanly fall back to Binance bookTicker!
    Mock::given(method("POST"))
        .and(path("/hl/info"))
        .respond_with(ResponseTemplate::new(503))
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path("/binance/bookTicker"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([
            { "symbol": "ETHUSDT", "bidPrice": "1447.10", "askPrice": "1447.16" },
            { "symbol": "BTCUSDT", "bidPrice": "49500.00", "askPrice": "49501.00" }
        ])))
        .mount(&server)
        .await;

    let mut rpc_urls = BTreeMap::new();
    rpc_urls.insert(ChainId::Base, format!("{}/rpc/base", server.uri()));

    let collector_cfg = LiveDlnCollectorConfig {
        stats_api_url: format!("{}/Orders/filteredList", server.uri()),
        hyperliquid_info_url: format!("{}/hl/info", server.uri()),
        binance_ticker_url: format!("{}/binance/bookTicker", server.uri()),
        rpc_urls,
        take_orders: 10,
        http_timeout: Duration::from_secs(5),
    };

    let (events, cstats) = fetch_live_dln_events_with_stats(&collector_cfg)
        .await
        .expect("live collector must succeed via Binance fallback");

    assert_eq!(cstats.raw_orders_received, 6);
    assert_eq!(cstats.orders_emitted, 1, "ONLY the 1 valid, complete, open order must emit");
    assert_eq!(
        cstats.skipped_missing_or_invalid_field, 3,
        "incomplete order + unparseable allowedTakerDst + missing externalCallState must skip loudly"
    );
    assert_eq!(cstats.skipped_order_id_mismatch, 1);
    assert_eq!(cstats.skipped_already_taken_onchain, 1);
    assert_eq!(cstats.gate_fees_fetched, 1);

    // Feed collected events (+ HYPE price for HyperEVM source claim gas) into DlnEvmFiller!
    let mut strat = DlnEvmFiller::new(test_dln_config()).unwrap();
    let mut intents = Vec::new();
    let mut scratch = Vec::new();
    let base_mono = events[0].timings.wire_recv_mono_ns;
    strat.on_event(
        &make_cex_event(DlnAssetKind::Hype, 6_284_050_000, 1_796_820_000, base_mono),
        &mut scratch,
    );
    for ev in &events {
        scratch.clear();
        strat.on_event(ev, &mut scratch);
        intents.append(&mut scratch);
    }

    // ONLY fulfillOrder emitted pre-confirmation!
    assert_eq!(strat.stats().orders_filled, 1);
    assert_eq!(strat.stats().cex_hedges_emitted, 0);
    assert_eq!(intents.len(), 1);
    let fill_id = intents[0].intent_id();

    // Confirm fill -> ETH Bid hedge emits cleanly!
    strat.on_tx_outcome(&make_outcome(
        fill_id,
        ExecutionVenue::Evm(ChainId::Base),
        TxStatus::Confirmed,
    ));
    let mut hedges = Vec::new();
    strat.drain_ready_hedges(events.last().unwrap().timings.wire_recv_mono_ns, &mut hedges);
    assert_eq!(hedges.len(), 1);
    assert_eq!(hedges[0].strategy_id(), "dln_evm_filler");
    assert!(hedges[0].is_risk_reducing());
}
