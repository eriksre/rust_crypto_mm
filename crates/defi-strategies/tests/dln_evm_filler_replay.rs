//! Behavioral & delay-sensitivity replay test suite for Strategy 4 (`dln_evm_filler`).
//!
//! Covers:
//! - YAML config & strategy registry wiring (`config/defi_dln_evm_filler.example.yaml`)
//! - Real captured 6-chain EVM->EVM DLN orders + all 5 adversarial traps in `dln_evm_filler_replay.jsonl`
//! - Paired `DlnDestination.fulfillOrder` + `DefiIntent::CexOrder` perp delta hedge emission
//! - Origin-chain finality / reorg shield (`>= 1` fast chain; `>= 3` on BSC/Polygon for `>$5,000`)
//! - Batched `sendBatchEvmUnlock` scheduler (count `>= 10`, capital `>= 20%`, age `>= 900s`, hard cap `50`)
//! - `run_replay_with_delays(&[0, 1, 2, 5])`, `GuardedDefiExecutor<PaperShadowExecutor>`, and hot-path latency (`ns`)

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use alloy_primitives::{Address, B256, Bytes, U256, address};
use alloy_sol_types::SolEvent;
use mm_core::{
    EventTimings, MarketEvent, MonotonicClock, NormalizedEvent, SCALE, Side, TimeInForce, VenueId,
};
use mm_defi_core::{
    ChainId, DefiEvent, DefiExecutor, DefiIntent, DefiPayload, DefiRiskGuard, DefiRiskLimits,
    DefiStrategy, GuardedDefiExecutor, RawAmount, TxStatus, UsdE8, Wei,
};
use mm_defi_evm::protocols::dln::{
    DLN_DESTINATION_ADDRESS, DLN_PHASE1_CHAINS, DLN_SOURCE_ADDRESS, DlnOrder, IDlnSource,
    MAX_BATCH_EVM_UNLOCK_ORDERS, chain_to_dln_chain_id, decode_dln_order,
    decode_fulfill_order_calldata, decode_send_batch_evm_unlock_calldata,
    default_gate_fixed_native_fee, encode_dln_order,
};
use mm_defi_replay::{
    PaperShadowExecutor, ReplayStressConfig, read_fixture_events, run_replay_with_delays,
};
use mm_defi_strategies::dln_evm_filler::{
    DlnAssetKind, DlnEvmFiller, DlnEvmFillerConfig, LiveDlnCollectorConfig, dln_asset_symbol_id,
    fetch_live_dln_events,
};
use mm_defi_strategies::{build_strategy, list_strategies};
use parking_lot::Mutex;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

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

fn make_head_event(chain: ChainId, block: u64, ts_s: u64, mono_ns: u64) -> DefiEvent {
    DefiEvent {
        chain,
        block_number: block,
        block_hash: B256::repeat_byte((block % 250 + 1) as u8),
        block_timestamp_s: ts_s,
        base_fee_wei: Wei::from_gwei(1),
        timings: EventTimings::from_wire(mono_ns, (ts_s as i64) * 1_000_000_000, 0),
        payload: DefiPayload::NewHead {
            parent_hash: B256::ZERO,
            gas_used: 500_000,
            gas_limit: 2_000_000,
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

#[allow(clippy::too_many_arguments)]
fn make_order_event(
    order_id: B256,
    src_chain: ChainId,
    dst_chain: ChainId,
    give_token: Address,
    give_amount: u128,
    take_token: Address,
    take_amount: u128,
    origin_block: u64,
    ts_s: u64,
    mono_ns: u64,
) -> DefiEvent {
    let dln_order = DlnOrder {
        makerOrderNonce: origin_block,
        makerSrc: Bytes::copy_from_slice(
            address!("0x1111111111111111111111111111111111111111").as_slice(),
        ),
        giveChainId: U256::from(chain_to_dln_chain_id(src_chain).unwrap()),
        giveTokenAddress: Bytes::copy_from_slice(give_token.as_slice()),
        giveAmount: U256::from(give_amount),
        takeChainId: U256::from(chain_to_dln_chain_id(dst_chain).unwrap()),
        takeTokenAddress: Bytes::copy_from_slice(take_token.as_slice()),
        takeAmount: U256::from(take_amount),
        receiverDst: Bytes::copy_from_slice(
            address!("0x2222222222222222222222222222222222222222").as_slice(),
        ),
        givePatchAuthoritySrc: Bytes::copy_from_slice(
            address!("0x1111111111111111111111111111111111111111").as_slice(),
        ),
        orderAuthorityAddressDst: Bytes::copy_from_slice(
            address!("0x2222222222222222222222222222222222222222").as_slice(),
        ),
        allowedTakerDst: Bytes::new(),
        allowedCancelBeneficiarySrc: Bytes::new(),
        externalCall: Bytes::new(),
    };

    DefiEvent {
        chain: src_chain,
        block_number: origin_block,
        block_hash: B256::repeat_byte(0xAA),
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
    }
}

#[test]
fn config_example_yaml_loads_and_registers_in_strategy_registry() {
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

    // Every Phase-1 chain exposes a Multicall3 read for deBridgeGate.globalFixedNativeFee()
    for &chain in &DLN_PHASE1_CHAINS {
        let specs = strat.state_read_specs(chain);
        assert_eq!(specs.len(), 1, "expected gate fee read spec on {chain}");
    }
}

#[test]
fn fixture_events_round_trip_and_carry_valid_abi_dln_orders() {
    let events = read_fixture_events(&fixture_path()).expect("fixture JSONL must parse");
    assert!(events.len() >= 60, "expected rich replay fixture");

    let mut dln_order_count = 0usize;
    for ev in &events {
        if let DefiPayload::DlnOrderCreated {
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
        }
    }
    assert!(
        dln_order_count >= 19,
        "expected >= 19 real + adversarial DLN orders, got {dln_order_count}"
    );
}

#[test]
fn profitable_cross_asset_fills_emit_paired_hedges_and_reject_all_five_traps() {
    let events = read_fixture_events(&fixture_path()).unwrap();
    let mut strat = DlnEvmFiller::new(DlnEvmFillerConfig::default()).unwrap();
    let mut all_intents = Vec::new();
    let mut scratch = Vec::new();

    for ev in &events {
        scratch.clear();
        strat.on_event(ev, &mut scratch);
        all_intents.append(&mut scratch);
    }

    let stats = strat.stats();

    // 1. All 5 adversarial traps MUST be explicitly rejected and counted:
    assert_eq!(
        stats.rejected_restricted_taker, 1,
        "Trap 1 (allowedTakerDst != empty) must be rejected"
    );
    assert_eq!(
        stats.rejected_external_call, 1,
        "Trap 2 (externalCallState != NoExtCall) must be rejected"
    );
    assert!(
        stats.rejected_dust >= 3,
        "Trap 3 (dust < $250: real $10.59, real $199.32, synthetic $120) must be rejected, got {}",
        stats.rejected_dust
    );
    assert_eq!(
        stats.rejected_already_taken, 1,
        "Trap 4 (already-filled order) must be rejected"
    );
    assert_eq!(
        stats.rejected_stale_cex_price, 1,
        "Trap 5 (stale CEX feed > 2,000 ms) must be rejected"
    );
    assert!(
        stats.rejected_unlisted_token >= 2,
        "Real unlisted tokens (BMT, TRUST) must be rejected, got {}",
        stats.rejected_unlisted_token
    );
    assert!(
        stats.rejected_below_profit_floor >= 4,
        "Real thin-spread orders (< 12 bps) must be rejected, got {}",
        stats.rejected_below_profit_floor
    );

    // 2. Profitable real cross-asset fills + stable fills + BSC >$5k fill MUST succeed:
    // Expected fills: 3 cross-asset (HyperEVM->Base ETH x2, Base->Avax AVAX) + 3 real Poly->BSC stables + 1 BSC->Arb $6k = 7 fills
    assert_eq!(stats.orders_filled, 7, "expected 7 profitable fills");
    assert_eq!(
        stats.cex_hedges_emitted, 3,
        "expected 3 paired CEX perp hedges for the 3 cross-asset fills"
    );
    assert_eq!(
        stats.batch_unlocks_emitted, 1,
        "expected 1 sendBatchEvmUnlock triggered by 10 confirmed Polygon->BSC fills"
    );
    assert_eq!(stats.orders_unlocked_total, 10);

    // 3. Validate every emitted EVM tx calldata and paired CEX hedge intent:
    let mut fulfill_txs = 0usize;
    let mut unlock_txs = 0usize;
    let mut eth_buy_hedges = 0usize;
    let mut avax_buy_hedges = 0usize;

    for intent in &all_intents {
        match intent {
            DefiIntent::EvmTx(tx) => {
                assert_eq!(tx.to, DLN_DESTINATION_ADDRESS);
                if let Ok(call) = decode_fulfill_order_calldata(&tx.calldata) {
                    fulfill_txs += 1;
                    assert!(call._order.allowedTakerDst.is_empty());
                    assert!(call._order.externalCall.is_empty());
                    // Native token takes must pass msg.value == takeAmount
                    if call._order.takeTokenAddress.as_ref() == Address::ZERO.as_slice() {
                        assert_eq!(U256::from(tx.value_wei.0), call._fulFillAmount);
                    } else {
                        assert_eq!(tx.value_wei, Wei::ZERO);
                    }
                    // Every fill must meet net >= max($1.50, 12 bps)
                    let net = UsdE8(
                        tx.expected_gross_profit_usd_e8.0
                            - tx.estimated_gas_cost_usd_e8.0
                            - tx.estimated_flash_fee_usd_e8.0,
                    );
                    assert!(net >= UsdE8::from_cents(150), "fill net {net} < $1.50");
                } else if let Ok(unlock) = decode_send_batch_evm_unlock_calldata(&tx.calldata) {
                    unlock_txs += 1;
                    assert_eq!(unlock._orderIds.len(), 10);
                    assert_eq!(tx.chain, ChainId::Bsc);
                    assert_eq!(
                        tx.value_wei,
                        default_gate_fixed_native_fee(ChainId::Bsc).unwrap()
                    );
                } else {
                    panic!("unexpected calldata in EvmTx");
                }
            }
            DefiIntent::CexOrder(ord) => {
                assert_eq!(ord.venue, VenueId::Hyperliquid);
                assert_eq!(ord.side, Side::Bid);
                assert_eq!(ord.tif, TimeInForce::Ioc);
                assert!(ord.qty.raw() > 0);
                assert!(ord.price.raw() > 0);
                if ord.symbol == dln_asset_symbol_id(DlnAssetKind::Eth).unwrap() {
                    eth_buy_hedges += 1;
                } else if ord.symbol == dln_asset_symbol_id(DlnAssetKind::Avax).unwrap() {
                    avax_buy_hedges += 1;
                }
            }
            DefiIntent::HyperliquidAction(_) => panic!("unexpected HyperliquidAction"),
        }
    }

    assert_eq!(fulfill_txs, 7);
    assert_eq!(unlock_txs, 1);
    assert_eq!(eth_buy_hedges, 2);
    assert_eq!(avax_buy_hedges, 1);
}

#[test]
fn bsc_and_polygon_reorg_shield_holds_large_tickets_until_three_confirmations() {
    let mut strat = DlnEvmFiller::new(DlnEvmFillerConfig::default()).unwrap();
    let mut out = Vec::new();
    let base_ts = 1_796_820_000u64;

    // Seed initial heads on BSC, Polygon, Arbitrum
    strat.on_event(&make_head_event(ChainId::Bsc, 45_000_100, base_ts, 1_000_000_000), &mut out);
    strat.on_event(&make_head_event(ChainId::Polygon, 65_000_100, base_ts, 1_010_000_000), &mut out);
    strat.on_event(&make_head_event(ChainId::Arbitrum, 280_000_100, base_ts, 1_020_000_000), &mut out);
    assert!(out.is_empty());

    let bsc_usdc = address!("0x8ac76a51cc950d9822d68b83fe1ad97b32cd580d");
    let poly_usdc = address!("0x3c499c542cef5e3811e1192ce70d8cc03d5c3359");
    let arb_usdt0 = address!("0xfd086bc7cd5c481dcc9c85ebe478a1c0b69fcbb9");

    // 1. BSC $6,000 ticket (> $5,000): must wait for >= 3 confirmations!
    let bsc_large_oid = B256::repeat_byte(0xB1);
    let bsc_large = make_order_event(
        bsc_large_oid,
        ChainId::Bsc,
        ChainId::Arbitrum,
        bsc_usdc,
        6_000u128 * 1_000_000_000_000_000_000u128,
        arb_usdt0,
        5_980_000_000, // +33 bps
        45_000_100,
        base_ts,
        1_030_000_000,
    );
    strat.on_event(&bsc_large, &mut out);
    assert!(out.is_empty(), "0 confs on BSC >$5k must NOT fill");
    assert_eq!(strat.pending_finality_len(), 1);

    // Also add a small BSC $1,000 ticket (<= $5,000) at the same block -> fills at 1 conf!
    let bsc_small_oid = B256::repeat_byte(0xB2);
    let bsc_small = make_order_event(
        bsc_small_oid,
        ChainId::Bsc,
        ChainId::Arbitrum,
        bsc_usdc,
        1_000u128 * 1_000_000_000_000_000_000u128,
        arb_usdt0,
        995_000_000, // +50 bps
        45_000_100,
        base_ts,
        1_040_000_000,
    );
    strat.on_event(&bsc_small, &mut out);
    assert_eq!(strat.pending_finality_len(), 2);

    // Block +1 (1 confirmation): small BSC ticket fills; large BSC ticket stays queued!
    strat.on_event(&make_head_event(ChainId::Bsc, 45_000_101, base_ts + 1, 1_100_000_000), &mut out);
    assert_eq!(out.len(), 1, "only the <=$5k BSC ticket should fill at 1 conf");
    if let DefiIntent::EvmTx(tx) = &out[0] {
        let dec = decode_fulfill_order_calldata(&tx.calldata).unwrap();
        assert_eq!(dec._orderId, bsc_small_oid);
    }
    assert_eq!(strat.pending_finality_len(), 1);
    out.clear();

    // Block +2 (2 confirmations): large BSC ticket MUST STILL be held!
    strat.on_event(&make_head_event(ChainId::Bsc, 45_000_102, base_ts + 2, 1_200_000_000), &mut out);
    assert!(out.is_empty(), "BSC >$5k ticket must still wait at 2 confs");
    assert_eq!(strat.pending_finality_len(), 1);

    // Block +3 (3 confirmations): large BSC ticket NOW fills!
    strat.on_event(&make_head_event(ChainId::Bsc, 45_000_103, base_ts + 3, 1_300_000_000), &mut out);
    assert_eq!(out.len(), 1, "BSC >$5k ticket must fill at 3 confs");
    if let DefiIntent::EvmTx(tx) = &out[0] {
        let dec = decode_fulfill_order_calldata(&tx.calldata).unwrap();
        assert_eq!(dec._orderId, bsc_large_oid);
    }
    assert_eq!(strat.pending_finality_len(), 0);
    out.clear();

    // 2. Polygon $8,000 ticket (> $5,000): also requires >= 3 confirmations!
    let poly_large_oid = B256::repeat_byte(0xC1);
    let poly_large = make_order_event(
        poly_large_oid,
        ChainId::Polygon,
        ChainId::Arbitrum,
        poly_usdc,
        8_000_000_000,
        arb_usdt0,
        7_970_000_000,
        65_000_100,
        base_ts + 3,
        1_310_000_000,
    );
    strat.on_event(&poly_large, &mut out);
    strat.on_event(&make_head_event(ChainId::Polygon, 65_000_101, base_ts + 4, 1_400_000_000), &mut out);
    strat.on_event(&make_head_event(ChainId::Polygon, 65_000_102, base_ts + 5, 1_500_000_000), &mut out);
    assert!(out.is_empty(), "Polygon >$5k must not fill before 3 confs");
    strat.on_event(&make_head_event(ChainId::Polygon, 65_000_103, base_ts + 6, 1_600_000_000), &mut out);
    assert_eq!(out.len(), 1, "Polygon >$5k must fill at 3 confs");
}

#[test]
fn batch_unlock_scheduler_fires_on_count_capital_age_and_enforces_50_order_cap() {
    let cfg = DlnEvmFillerConfig {
        default_corridor_budget_usd_e8: UsdE8::from_dollars(10_000).0, // 20% trigger = $2,000
        ..DlnEvmFillerConfig::default()
    };
    let mut strat = DlnEvmFiller::new(cfg).unwrap();
    let mut out = Vec::new();
    let t0 = 1_796_820_000u64;

    for &c in &DLN_PHASE1_CHAINS {
        strat.on_event(&make_head_event(c, 1_000, t0, 1_000_000_000), &mut out);
    }

    // 1. Count trigger (>= 10): 9 small fills ($150 each = $1,350 < $2,000 capital) do NOT trigger
    for i in 0u8..9 {
        strat.record_confirmed_fill_for_unlock(
            B256::repeat_byte(i + 1),
            ChainId::Arbitrum,
            ChainId::Base,
            UsdE8::from_dollars(150),
            UsdE8::from_dollars(2),
            t0,
        );
    }
    strat.on_event(&make_head_event(ChainId::Base, 1_001, t0 + 10, 1_100_000_000), &mut out);
    assert!(out.is_empty(), "9 fills below 20% budget and <15m must not unlock yet");
    assert_eq!(strat.corridor_unclaimed_count(ChainId::Arbitrum, ChainId::Base), 9);

    // 10th fill triggers sendBatchEvmUnlock with 10 order IDs!
    strat.record_confirmed_fill_for_unlock(
        B256::repeat_byte(10),
        ChainId::Arbitrum,
        ChainId::Base,
        UsdE8::from_dollars(150),
        UsdE8::from_dollars(2),
        t0,
    );
    strat.on_event(&make_head_event(ChainId::Base, 1_002, t0 + 20, 1_200_000_000), &mut out);
    assert_eq!(out.len(), 1);
    if let DefiIntent::EvmTx(tx) = &out[0] {
        let dec = decode_send_batch_evm_unlock_calldata(&tx.calldata).unwrap();
        assert_eq!(dec._orderIds.len(), 10);
        assert_eq!(tx.value_wei, default_gate_fixed_native_fee(ChainId::Base).unwrap());
    } else {
        panic!("expected EvmTx");
    }
    assert_eq!(strat.corridor_unclaimed_count(ChainId::Arbitrum, ChainId::Base), 0);
    out.clear();

    // 2. Capital trigger (>= 20% of $10,000 = $2,000): single $2,000 fill triggers immediately!
    strat.record_confirmed_fill_for_unlock(
        B256::repeat_byte(0xAA),
        ChainId::HyperEvm,
        ChainId::Arbitrum,
        UsdE8::from_dollars(2_000),
        UsdE8::from_dollars(10),
        t0 + 20,
    );
    strat.on_event(&make_head_event(ChainId::Arbitrum, 1_003, t0 + 25, 1_300_000_000), &mut out);
    assert_eq!(out.len(), 1, "locked capital >= 20% of budget must trigger batch unlock");
    assert_eq!(strat.corridor_unclaimed_count(ChainId::HyperEvm, ChainId::Arbitrum), 0);
    out.clear();

    // 3. Age trigger (>= 900s = 15 min): single $500 fill held at +899s, fires at +900s!
    strat.record_confirmed_fill_for_unlock(
        B256::repeat_byte(0xBB),
        ChainId::Base,
        ChainId::Avalanche,
        UsdE8::from_dollars(500),
        UsdE8::from_dollars(3),
        t0 + 30,
    );
    strat.on_event(&make_head_event(ChainId::Avalanche, 1_004, t0 + 30 + 899, 1_400_000_000), &mut out);
    assert!(out.is_empty(), "899s age must NOT trigger yet");
    strat.on_event(&make_head_event(ChainId::Avalanche, 1_005, t0 + 30 + 900, 1_500_000_000), &mut out);
    assert_eq!(out.len(), 1, "900s age must trigger batch unlock");
    out.clear();

    // 4. Hard 50-order on-chain cap: 63 queued orders split into [50, 13] batches (never > 50!)
    for i in 0u8..63 {
        let mut bytes = [0u8; 32];
        bytes[0] = 0xEE;
        bytes[31] = i;
        strat.record_confirmed_fill_for_unlock(
            B256::from(bytes),
            ChainId::Polygon,
            ChainId::Bsc,
            UsdE8::from_dollars(100),
            UsdE8::from_dollars(2),
            t0 + 1_000,
        );
    }
    strat.on_event(&make_head_event(ChainId::Bsc, 1_006, t0 + 1_005, 1_600_000_000), &mut out);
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
    assert_eq!(strat.corridor_unclaimed_count(ChainId::Polygon, ChainId::Bsc), 0);
}

#[test]
fn created_order_log_event_path_matches_normalized_order_path() {
    let mut strat = DlnEvmFiller::new(DlnEvmFillerConfig::default()).unwrap();
    let mut out = Vec::new();
    let ts = 1_796_820_500u64;

    strat.on_event(&make_head_event(ChainId::HyperEvm, 51_500_000, ts, 1_000_000_000), &mut out);
    strat.on_event(&make_head_event(ChainId::Base, 24_000_000, ts, 1_010_000_000), &mut out);
    strat.on_event(&make_cex_event(DlnAssetKind::Eth, 144_713_000_000, ts, 1_020_000_000), &mut out);

    let order = DlnOrder {
        makerOrderNonce: 777,
        makerSrc: Bytes::copy_from_slice(address!("0x1111111111111111111111111111111111111111").as_slice()),
        giveChainId: U256::from(chain_to_dln_chain_id(ChainId::HyperEvm).unwrap()),
        giveTokenAddress: Bytes::copy_from_slice(address!("0xb88339cb7199b77e23db6e890353e22632ba630f").as_slice()),
        giveAmount: U256::from(1_703_504_097u64),
        takeChainId: U256::from(chain_to_dln_chain_id(ChainId::Base).unwrap()),
        takeTokenAddress: Bytes::copy_from_slice(Address::ZERO.as_slice()),
        takeAmount: U256::from(1_170_583_666_150_557_570u128),
        receiverDst: Bytes::copy_from_slice(address!("0x2222222222222222222222222222222222222222").as_slice()),
        givePatchAuthoritySrc: Bytes::copy_from_slice(address!("0x1111111111111111111111111111111111111111").as_slice()),
        orderAuthorityAddressDst: Bytes::copy_from_slice(address!("0x2222222222222222222222222222222222222222").as_slice()),
        allowedTakerDst: Bytes::new(),
        allowedCancelBeneficiarySrc: Bytes::new(),
        externalCall: Bytes::new(),
    };
    let order_id = B256::repeat_byte(0x99);
    let log_ev = IDlnSource::CreatedOrder {
        order,
        orderId: order_id,
        affiliateFee: Bytes::new(),
        nativeFixFee: U256::from(50_000_000_000_000_000u128),
        percentFee: U256::from(681_401u64),
        referralCode: 0,
        metadata: Bytes::new(),
    };
    let encoded_log = log_ev.encode_log_data();

    let raw_log_event = DefiEvent {
        chain: ChainId::HyperEvm,
        block_number: 51_500_000,
        block_hash: B256::repeat_byte(0x11),
        block_timestamp_s: ts,
        base_fee_wei: Wei::from_gwei(1),
        timings: EventTimings::from_wire(1_030_000_000, (ts as i64) * 1_000_000_000, 0),
        payload: DefiPayload::LogEvent {
            address: DLN_SOURCE_ADDRESS,
            topics: encoded_log.topics().to_vec(),
            data: encoded_log.data,
            tx_hash: B256::repeat_byte(0x22),
            log_index: 0,
        },
    };
    strat.on_event(&raw_log_event, &mut out);
    assert!(out.is_empty(), "queued for 1 conf on HyperEVM");

    strat.on_event(&make_head_event(ChainId::HyperEvm, 51_500_001, ts + 1, 1_100_000_000), &mut out);
    assert_eq!(out.len(), 2, "must emit fulfillOrder + paired CEX ETH Bid hedge");
    assert!(matches!(out[0], DefiIntent::EvmTx(_)));
    assert!(matches!(out[1], DefiIntent::CexOrder(_)));
}

#[tokio::test]
async fn replay_with_delays_0_1_2_5_and_guarded_paper_shadow_executor_and_latency_benchmark() {
    let events = read_fixture_events(&fixture_path()).unwrap();

    // Configure DLN filler risk limits matching Wave-2 $50k working inventory profile
    let risk_limits = DefiRiskLimits {
        max_tx_notional_usd_e8: UsdE8::from_dollars(10_000).0,
        max_strategy_inventory_usd_e8: UsdE8::from_dollars(50_000).0,
        max_daily_loss_e8: UsdE8::from_dollars(40).0,
        max_daily_gas_burn_usd_e8: UsdE8::from_dollars(25).0,
        max_gas_usd_per_tx_e8: UsdE8::from_dollars(2).0,
        min_net_profit_usd_e8: UsdE8::from_cents(150).0,
        min_net_profit_bps: 12,
        max_txs_per_window: 50,
        rate_window_ns: 60_000_000_000,
        max_state_age_ns: 10_000_000_000,
        heartbeat_timeout_ns: 30_000_000_000,
        min_healthy_ws_providers: 1,
        ..DefiRiskLimits::default()
    };

    let stress = ReplayStressConfig {
        gas_multiplier_bps: 10_000,
        profit_decay_per_delay_bps: 250, // 2.5% gross spread decay per delayed step
        fallback_step_ns: 500_000_000,
        risk_limits: risk_limits.clone(),
    };

    let mut strat = DlnEvmFiller::new(DlnEvmFillerConfig::default()).unwrap();
    let report = run_replay_with_delays(&mut strat, &events, &[0, 1, 2, 5], &stress)
        .expect("replay across delays [0, 1, 2, 5] must succeed");

    assert_eq!(report.strategy_id, "dln_evm_filler");
    assert_eq!(report.runs.len(), 4);

    for run in &report.runs {
        eprintln!(
            "DLN_REPLAY delay={} events={} emitted={} accepted={} rejected={} gross={} cost={} net={} p50_ns={} p95_ns={} p99_ns={} max_ns={} rejects={:?}",
            run.delay_steps,
            run.events_processed,
            run.intents_emitted,
            run.risk_accepted,
            run.risk_rejected,
            run.gross_profit_usd_e8,
            run.gas_and_fee_cost_usd_e8,
            run.net_profit_usd_e8,
            run.decision_latency_p50_ns,
            run.decision_latency_p95_ns,
            run.decision_latency_p99_ns,
            run.decision_latency_max_ns,
            run.reject_breakdown,
        );
    }

    // At delay 0, all 11 intents pass risk guard; at delay >= 1, genuine Gate 9b pending-nonce
    // lockout applies on same-chain consecutive fills when `max_pending_nonces == 1`.
    assert_eq!(report.runs[0].events_processed, events.len() as u64);
    assert_eq!(report.runs[0].intents_emitted, 11);
    assert_eq!(report.runs[0].risk_accepted, 11, "all emitted intents should pass risk guard at delay 0");
    assert_eq!(report.runs[0].risk_rejected, 0);
    assert!(report.runs[0].net_profit_usd_e8 > UsdE8::from_dollars(50));
    for run in &report.runs {
        assert_eq!(run.events_processed, events.len() as u64);
        assert_eq!(run.intents_emitted, 11);
        assert_eq!(run.risk_accepted + run.risk_rejected, 11);
        assert!(run.net_profit_usd_e8 > UsdE8::ZERO);
        // Hot-path decision latency must be well under 1 ms (1_000_000 ns) even in debug builds
        assert!(
            run.decision_latency_p50_ns < 1_000_000,
            "p50 decision latency too slow: {} ns",
            run.decision_latency_p50_ns
        );
    }
    // Delayed execution net profit decays relative to +0 baseline
    assert!(report.runs[0].net_profit_usd_e8 > report.runs[1].net_profit_usd_e8);
    assert!(report.runs[0].net_profit_usd_e8 > report.runs[2].net_profit_usd_e8);
    assert!(report.runs[0].net_profit_usd_e8 > report.runs[3].net_profit_usd_e8);

    // End-to-end execution through GuardedDefiExecutor<PaperShadowExecutor>
    let clock = MonotonicClock::new();
    let guard = Arc::new(Mutex::new(DefiRiskGuard::new(risk_limits)));
    let paper = PaperShadowExecutor::new(clock);
    let guarded = GuardedDefiExecutor::new(paper, Arc::clone(&guard), clock);

    let mut live_strat = DlnEvmFiller::new(DlnEvmFillerConfig::default()).unwrap();
    let mut emitted = Vec::new();
    let mut submitted_ok = 0u64;
    let mut confirmed_count = 0u64;
    let mut shadow_realized_pnl_e8 = UsdE8::ZERO;

    for ev in &events {
        // Keep shared guard's chain heads fresh using live clock for GuardedDefiExecutor
        let now_ns = clock.now_mono_ns();
        if matches!(ev.payload, mm_defi_core::DefiPayload::CexRef(_)) {
            guard
                .lock()
                .record_venue_heartbeat(mm_defi_core::ExecutionVenue::Cex, now_ns);
        } else if ev.block_number > 0 {
            guard
                .lock()
                .record_head_observation(ev.chain, 0, ev.block_number, now_ns);
        }

        emitted.clear();
        live_strat.on_event(ev, &mut emitted);
        for intent in &emitted {
            let ack = guarded
                .submit(intent)
                .await
                .expect("valid strategy intent must pass GuardedDefiExecutor");
            assert_eq!(ack.provider_name, "paper-shadow");
            submitted_ok += 1;

            // Poll outcomes immediately and feed back into strategy to release nonces & queue unlocks
            let outcomes = guarded.poll_outcomes().await.unwrap();
            for outcome in &outcomes {
                assert_eq!(outcome.status, TxStatus::Confirmed);
                confirmed_count += 1;
                shadow_realized_pnl_e8 = UsdE8(
                    shadow_realized_pnl_e8
                        .0
                        .saturating_add(outcome.realized_pnl_usd_e8.0),
                );
                live_strat.on_tx_outcome(outcome);
            }
        }
    }

    // 7 fills + 3 CEX hedges + 4 sendBatchEvmUnlock (3 auto-fired via live on_tx_outcome
    // when HyperEVM->Base, Polygon->BSC, and BSC->Arbitrum crossed >=20% locked capital, plus 1
    // from the 10-order StateBatch) = 14 intents total!
    assert_eq!(submitted_ok, 14);
    assert_eq!(confirmed_count, 14);
    assert_eq!(live_strat.stats().orders_filled, 7);
    assert_eq!(live_strat.stats().cex_hedges_emitted, 3);
    assert_eq!(live_strat.stats().batch_unlocks_emitted, 4);
    // Honest paper accounting (C2): non-atomic fills/unlocks book realized gas/fees until closed/MTM.
    assert!(shadow_realized_pnl_e8.0 <= 0);
    assert_eq!(guard.lock().daily_realized_pnl_e8(), shadow_realized_pnl_e8);

    // Confirm pending nonces returned to 0 across all 6 chains
    for &c in &DLN_PHASE1_CHAINS {
        assert_eq!(guard.lock().pending_nonces(c), 0);
    }
    // The $423 Base->Avalanche fill stays queued (<20% of $10k budget, <10 orders, <15m)
    assert_eq!(
        live_strat.corridor_unclaimed_count(ChainId::Base, ChainId::Avalanche),
        1
    );
    // Corridors that crossed >=20% locked capital were automatically unlocked to 0 unclaimed
    assert_eq!(
        live_strat.corridor_unclaimed_count(ChainId::HyperEvm, ChainId::Base),
        0
    );
}

#[tokio::test]
async fn live_collector_fetches_orders_and_falls_back_to_binance_on_hl_error() {
    let server = MockServer::start().await;

    // Serve real Wave-2 HyperEVM:USDC -> Base:ETH order shape from /Orders/filteredList
    Mock::given(method("POST"))
        .and(path("/Orders/filteredList"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "orders": [{
                "orderId": { "stringValue": "0x58a5d7d953d90b611a37ee274abf9c79a801917eae01431d2ba572d8554320d8" },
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
                }
            }]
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

    let collector_cfg = LiveDlnCollectorConfig {
        stats_api_url: format!("{}/Orders/filteredList", server.uri()),
        hyperliquid_info_url: format!("{}/hl/info", server.uri()),
        binance_ticker_url: format!("{}/binance/bookTicker", server.uri()),
        take_orders: 10,
        http_timeout: Duration::from_secs(5),
    };

    let events = fetch_live_dln_events(&collector_cfg)
        .await
        .expect("live collector must succeed via Binance fallback");

    // Feed collected events directly into DlnEvmFiller and verify fill + CEX hedge emit!
    let mut strat = DlnEvmFiller::new(DlnEvmFillerConfig::default()).unwrap();
    let mut intents = Vec::new();
    let mut scratch = Vec::new();
    for ev in &events {
        scratch.clear();
        strat.on_event(ev, &mut scratch);
        intents.append(&mut scratch);
    }

    assert_eq!(strat.stats().orders_filled, 1);
    assert_eq!(strat.stats().cex_hedges_emitted, 1);
    assert_eq!(intents.len(), 2);
}
