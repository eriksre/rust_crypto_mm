//! Behavioral promises of the `$30–$40` experiment loss cap:
//! - the cumulative loss and HALT latch survive process restarts (state file on disk);
//! - the venue's equity is authoritative whenever it shows more loss than the local ledger;
//! - resting exposure accumulates across separate `check_and_reserve_batch` calls;
//! - prior-run losses count toward the in-memory pre-trade kill-switch.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use mm_core::{
    ClientOrderId, Fill, OrderIntent, Price, Qty, RiskGuard, SCALE, Side, SymbolId, TimeInForce,
    VenueId,
};
use mm_risk::{
    DEFAULT_MAX_EXPERIMENT_LOSS_E8, DetailedRiskDecision, DetailedRiskViolation,
    ExperimentLatchConfig, ExperimentLatchError, ExperimentLatchStatus, ExperimentRiskLatch,
    HaltPolicy, HardRiskGuard, RISK_HALT_EXIT_CODE, RiskLimits,
};

const SEC_NS: u64 = 1_000_000_000;
const USD: i128 = SCALE as i128;

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "mm-risk-{tag}-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn latch_cfg(dir: &Path, id: &str) -> ExperimentLatchConfig {
    ExperimentLatchConfig {
        state_path: dir.join(format!("exp_{id}.risk.json")),
        experiment_id: id.to_string(),
        max_experiment_loss_e8: DEFAULT_MAX_EXPERIMENT_LOSS_E8,
        start_equity_e8: 1_000 * USD,
    }
}

#[test]
fn defaults_match_the_operator_canary_cap_and_systemd_contract() {
    assert_eq!(RiskLimits::default().max_daily_loss_e8, 35 * SCALE);
    assert_eq!(DEFAULT_MAX_EXPERIMENT_LOSS_E8, 35 * SCALE);
    assert_eq!(RISK_HALT_EXIT_CODE, 42);
    let unit = std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../infra/aws/systemd/mm-engine.service"),
    )
    .unwrap();
    assert!(
        unit.lines()
            .any(|l| l.trim() == format!("RestartPreventExitStatus={RISK_HALT_EXIT_CODE}")),
        "mm-engine.service must never auto-restart after a risk-halt exit"
    );
}

#[test]
fn cumulative_loss_and_halt_latch_survive_process_restarts() {
    let tmp = TempDir::new("restart");
    let cfg = latch_cfg(tmp.path(), "exp-restart-01");

    // Run 1: loses $20 realized (incl. $1 fees) and crashes without halting.
    {
        let mut latch = ExperimentRiskLatch::open(cfg.clone()).unwrap();
        latch.ensure_can_trade().unwrap();
        let status = latch.record_ledger_pnl(-19 * USD, USD, 0).unwrap();
        assert_eq!(
            status,
            ExperimentLatchStatus::Trading {
                effective_loss_e8: 20 * USD
            }
        );
    }

    // Run 2 (restart): starts from the persisted -$20, NOT from $0. Losing $15 more breaches $35.
    {
        let mut latch = ExperimentRiskLatch::open(cfg.clone()).unwrap();
        latch.ensure_can_trade().unwrap();
        assert_eq!(latch.carried_net_pnl_e8(), -20 * USD);
        let status = latch.record_ledger_pnl(-15 * USD, 0, 0).unwrap();
        assert!(
            status.is_halted(),
            "cumulative $35 loss must halt, got {status:?}"
        );
    }

    // Run 3 (systemd or operator restart): the latch refuses to trade.
    let latch = ExperimentRiskLatch::open(cfg.clone()).unwrap();
    assert!(latch.is_halted());
    match latch.ensure_can_trade() {
        Err(ExperimentLatchError::Halted { experiment_id, .. }) => {
            assert_eq!(experiment_id, "exp-restart-01");
        }
        other => panic!("halted experiment must refuse to trade, got {other:?}"),
    }
    assert_eq!(latch.state().cumulative_realized_pnl_e8, -34 * USD);
    assert_eq!(latch.state().cumulative_fees_e8, USD);

    // The atomic write leaves no temp file behind (only the state file and its advisory lock).
    let mut names: Vec<String> = std::fs::read_dir(tmp.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    assert_eq!(
        names,
        vec![
            "exp_exp-restart-01.risk.json".to_string(),
            "exp_exp-restart-01.risk.json.lock".to_string()
        ]
    );

    // A new experiment id (new sign-off) gets a fresh budget in its own file.
    let fresh = ExperimentRiskLatch::open(latch_cfg(tmp.path(), "exp-restart-02")).unwrap();
    fresh.ensure_can_trade().unwrap();
}

#[test]
fn corrupt_or_mismatched_state_fails_loudly_instead_of_resetting_the_budget() {
    let tmp = TempDir::new("corrupt");
    let cfg = latch_cfg(tmp.path(), "exp-corrupt-01");
    std::fs::write(&cfg.state_path, b"{\"schema_version\": 1, \"truncated").unwrap();
    assert!(matches!(
        ExperimentRiskLatch::open(cfg.clone()),
        Err(ExperimentLatchError::Corrupt { .. })
    ));
    // The corrupt file is left for the operator, never overwritten with a fresh $0 state.
    assert!(
        std::fs::read_to_string(&cfg.state_path)
            .unwrap()
            .contains("truncated")
    );

    let tmp2 = TempDir::new("mismatch");
    let cfg2 = latch_cfg(tmp2.path(), "exp-cap-01");
    ExperimentRiskLatch::open(cfg2.clone()).unwrap();
    let raised = ExperimentLatchConfig {
        max_experiment_loss_e8: 40 * SCALE,
        ..cfg2
    };
    assert!(matches!(
        ExperimentRiskLatch::open(raised),
        Err(ExperimentLatchError::Mismatch { .. })
    ));

    let too_big = ExperimentLatchConfig {
        max_experiment_loss_e8: 41 * SCALE,
        ..latch_cfg(tmp2.path(), "exp-cap-02")
    };
    assert!(matches!(
        ExperimentRiskLatch::open(too_big),
        Err(ExperimentLatchError::Config { .. })
    ));
}

#[test]
fn exchange_equity_drawdown_halts_even_when_the_local_ledger_shows_no_loss() {
    let tmp = TempDir::new("equity");
    let mut latch = ExperimentRiskLatch::open(latch_cfg(tmp.path(), "exp-equity-01")).unwrap();

    // Ledger sees nothing (missed fills, funding, ADL), venue equity fell $34.99: still trading.
    latch.record_ledger_pnl(0, 0, 0).unwrap();
    let status = latch
        .check_exchange_equity(1_000 * USD - (34 * USD + 99_000_000))
        .unwrap();
    assert!(!status.is_halted(), "{status:?}");

    // Exactly $35.00 of venue drawdown latches HALT and persists it.
    let status = latch.check_exchange_equity(965 * USD).unwrap();
    assert!(status.is_halted(), "{status:?}");
    // Equity recovering afterwards never clears the latch.
    let status = latch.check_exchange_equity(2_000 * USD).unwrap();
    assert!(status.is_halted());
    drop(latch);
    let reopened = ExperimentRiskLatch::open(latch_cfg(tmp.path(), "exp-equity-01")).unwrap();
    assert!(reopened.ensure_can_trade().is_err());

    // The ledger is authoritative too: flat venue equity but a $36 ledger loss halts.
    let tmp2 = TempDir::new("ledger");
    let mut latch2 = ExperimentRiskLatch::open(latch_cfg(tmp2.path(), "exp-ledger-01")).unwrap();
    latch2.check_exchange_equity(1_000 * USD).unwrap();
    let status = latch2.record_ledger_pnl(-30 * USD, 0, -6 * USD).unwrap();
    assert!(status.is_halted(), "{status:?}");
}

fn limits() -> RiskLimits {
    RiskLimits {
        max_order_notional_e8: 500 * USD,
        max_symbol_position_notional_e8: 1_000 * USD,
        max_portfolio_gross_notional_e8: 2_000 * USD,
        max_portfolio_net_notional_e8: 1_500 * USD,
        max_daily_loss_e8: 35 * SCALE,
        max_orders_per_window: 1_000,
        rate_window_ns: SEC_NS,
        max_price_deviation_bps: 100,
        max_market_data_age_ns: 60 * SEC_NS,
        heartbeat_timeout_ns: 60 * SEC_NS,
        halt_policy: HaltPolicy::RejectAll,
    }
}

fn bid(cid: u64, price_usd: i64, qty_units: i64) -> OrderIntent {
    OrderIntent {
        client_order_id: ClientOrderId(cid),
        venue: VenueId::GateFutures,
        symbol: SymbolId(0),
        side: Side::Bid,
        price: Price::from_raw(price_usd * SCALE),
        qty: Qty::from_raw(qty_units * SCALE),
        tif: TimeInForce::PostOnly,
        reduce_only: false,
        created_mono_ns: SEC_NS,
    }
}

fn guard_with_mid(mid_usd: i64) -> HardRiskGuard {
    let mut guard = HardRiskGuard::try_new(limits()).unwrap();
    guard.record_market_data(
        VenueId::GateFutures,
        SymbolId(0),
        Price::from_raw(mid_usd * SCALE),
        SEC_NS,
    );
    guard
}

fn is_symbol_cap_reject(decision: &DetailedRiskDecision) -> bool {
    matches!(
        decision,
        DetailedRiskDecision::Reject {
            violation: DetailedRiskViolation::MaxSymbolPositionNotionalExceeded { .. },
            ..
        }
    )
}

#[test]
fn sequential_single_order_submissions_cannot_stack_resting_exposure_past_the_symbol_cap() {
    let mut guard = guard_with_mid(100);

    // Two separate $500 bids fill the $1,000 symbol cap; the third separate call must fail.
    assert!(
        guard
            .check_and_reserve_batch(&[bid(1, 100, 5)], SEC_NS)
            .is_allowed()
    );
    assert!(
        guard
            .check_and_reserve_batch(&[bid(2, 100, 5)], SEC_NS)
            .is_allowed()
    );
    let third = guard.check_and_reserve_batch(&[bid(3, 100, 5)], SEC_NS);
    assert!(is_symbol_cap_reject(&third), "{third:?}");
    assert_eq!(guard.open_order_count(), 2);

    // A reused open client order id is rejected outright.
    let dup = guard.check_and_reserve_batch(&[bid(1, 100, 1)], SEC_NS);
    assert!(matches!(
        dup,
        DetailedRiskDecision::Reject {
            violation: DetailedRiskViolation::DuplicateClientOrderId { .. },
            ..
        }
    ));

    // Cancel confirmed for order 2 -> its exposure is released and a new $500 bid fits again.
    assert!(guard.release_open_order(ClientOrderId(2)).is_some());
    assert!(
        guard
            .check_and_reserve_batch(&[bid(4, 100, 5)], SEC_NS)
            .is_allowed()
    );

    // A fill moves exposure from resting into the position without double counting:
    // order 1 fully fills (5 @ $100) -> position $500 + resting order 4 $500 = $1,000 (at cap).
    guard.on_fill(&Fill {
        client_order_id: ClientOrderId(1),
        exchange_order_id: None,
        venue: VenueId::GateFutures,
        symbol: SymbolId(0),
        side: Side::Bid,
        price: Price::from_raw(100 * SCALE),
        qty: Qty::from_raw(5 * SCALE),
        fee_e8: 0,
        is_maker: true,
        fill_wall_ns: 1,
    });
    assert!(guard.open_order(ClientOrderId(1)).is_none());
    let over = guard.check_and_reserve_batch(&[bid(5, 100, 1)], SEC_NS);
    assert!(is_symbol_cap_reject(&over), "{over:?}");

    // Confirmed cancel_all on the instrument releases every remaining reservation.
    assert_eq!(
        guard.release_open_orders_for(VenueId::GateFutures, SymbolId(0)),
        1
    );
    assert!(
        guard
            .check_and_reserve_batch(&[bid(6, 100, 5)], SEC_NS)
            .is_allowed()
    );
}

#[test]
fn prior_run_losses_count_toward_the_pre_trade_loss_kill_switch() {
    let mut guard = guard_with_mid(100);
    // Earlier runs of this experiment already lost $30 net.
    guard.carry_prior_session_pnl(-30 * USD);
    assert!(guard.check_batch(&[bid(1, 100, 1)], SEC_NS).is_allowed());

    // This run loses another $6 realized: cumulative $36 > $35 -> latched halt.
    for (side, px) in [(Side::Bid, 100), (Side::Ask, 94)] {
        guard.on_fill(&Fill {
            client_order_id: ClientOrderId(9),
            exchange_order_id: None,
            venue: VenueId::GateFutures,
            symbol: SymbolId(0),
            side,
            price: Price::from_raw(px * SCALE),
            qty: Qty::from_raw(SCALE),
            fee_e8: 0,
            is_maker: true,
            fill_wall_ns: 1,
        });
    }
    let decision = guard.check_batch(&[bid(2, 100, 1)], SEC_NS);
    assert!(
        matches!(
            decision,
            DetailedRiskDecision::Reject {
                violation: DetailedRiskViolation::DailyLossKillSwitch { .. },
                requires_cancel_all: true,
            }
        ),
        "{decision:?}"
    );
    assert!(guard.is_halted());
}

#[test]
fn a_second_engine_cannot_open_an_experiment_another_process_owns() {
    let tmp = TempDir::new("lock");
    let cfg = latch_cfg(tmp.path(), "exp-lock-01");
    let owner = ExperimentRiskLatch::open(cfg.clone()).unwrap();

    // A second open (a separate file description, exactly like another process) is refused
    // loudly instead of racing the owner's writes.
    match ExperimentRiskLatch::open(cfg.clone()) {
        Err(ExperimentLatchError::Locked { lock_path }) => {
            assert!(
                lock_path.ends_with("exp_exp-lock-01.risk.json.lock"),
                "{lock_path}"
            );
        }
        other => panic!("concurrent open must fail with Locked, got {other:?}"),
    }

    // The owner exiting (or crashing) releases the lock.
    drop(owner);
    ExperimentRiskLatch::open(cfg).unwrap();
}

#[test]
fn a_state_file_with_a_non_positive_start_equity_is_corrupt() {
    let tmp = TempDir::new("baseline");
    let cfg = latch_cfg(tmp.path(), "exp-baseline-01");
    drop(ExperimentRiskLatch::open(cfg.clone()).unwrap());
    let text = std::fs::read_to_string(&cfg.state_path).unwrap();
    let mut state: serde_json::Value = serde_json::from_str(&text).unwrap();
    state["start_equity_e8"] = serde_json::json!(0);
    std::fs::write(&cfg.state_path, state.to_string()).unwrap();

    // A zero baseline would make every equity reading look like a gain; never trade on it.
    assert!(matches!(
        ExperimentRiskLatch::open(cfg),
        Err(ExperimentLatchError::Corrupt { .. })
    ));
}

#[test]
fn ledger_and_equity_are_recorded_together_in_one_persisted_snapshot() {
    let tmp = TempDir::new("combined");
    let cfg = latch_cfg(tmp.path(), "exp-combined-01");
    let mut latch = ExperimentRiskLatch::open(cfg.clone()).unwrap();

    // Ledger -$10 realized, -$1 fees; venue equity down $20: the venue is authoritative.
    let status = latch
        .record_pnl_and_equity(-10 * USD, USD, 0, Some(980 * USD))
        .unwrap();
    assert_eq!(
        status,
        ExperimentLatchStatus::Trading {
            effective_loss_e8: 20 * USD
        }
    );
    drop(latch);
    let reopened = ExperimentRiskLatch::open(cfg.clone()).unwrap();
    assert_eq!(reopened.state().cumulative_realized_pnl_e8, -10 * USD);
    assert_eq!(reopened.state().cumulative_fees_e8, USD);
    assert_eq!(reopened.state().latest_equity_e8, Some(980 * USD));
    drop(reopened);

    // A ledger-only update keeps the last equity reading; a breach in either source halts.
    let mut latch = ExperimentRiskLatch::open(cfg).unwrap();
    let status = latch
        .record_pnl_and_equity(-10 * USD, USD, 0, Some(965 * USD))
        .unwrap();
    assert!(status.is_halted(), "{status:?}");
}

#[test]
fn guard_and_latch_both_halt_at_exactly_the_35_dollar_cap() {
    // Buy 1 @ $100, sell 1 @ $65: exactly -$35.00 realized.
    let mut guard = guard_with_mid(100);
    for (side, px) in [(Side::Bid, 100), (Side::Ask, 65)] {
        guard.on_fill(&Fill {
            client_order_id: ClientOrderId(1),
            exchange_order_id: None,
            venue: VenueId::GateFutures,
            symbol: SymbolId(0),
            side,
            price: Price::from_raw(px * SCALE),
            qty: Qty::from_raw(SCALE),
            fee_e8: 0,
            is_maker: true,
            fill_wall_ns: 1,
        });
    }
    assert_eq!(guard.ledger().total_net_pnl_e8(), -35 * USD);
    assert!(
        guard.check_loss_kill_switch(),
        "a loss equal to the cap must halt"
    );
    assert!(guard.is_halted());

    // The pre-trade path agrees on the same boundary.
    let mut fresh = guard_with_mid(100);
    fresh.carry_prior_session_pnl(-35 * USD);
    let decision = fresh.check_batch(&[bid(2, 100, 1)], SEC_NS);
    assert!(
        matches!(
            decision,
            DetailedRiskDecision::Reject {
                violation: DetailedRiskViolation::DailyLossKillSwitch { .. },
                ..
            }
        ),
        "{decision:?}"
    );

    let tmp = TempDir::new("boundary");
    let mut latch = ExperimentRiskLatch::open(latch_cfg(tmp.path(), "exp-boundary-01")).unwrap();
    assert!(
        latch
            .record_ledger_pnl(-35 * USD, 0, 0)
            .unwrap()
            .is_halted()
    );
}
