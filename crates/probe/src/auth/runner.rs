//! Scenario runner for the authenticated execution-surface probe.
//!
//! One run drives one keyed venue through:
//! - account read (fee tier + quota, `A-003`),
//! - single vs batch (`k`) place + cancel over REST and over the WS order API,
//! - native amend (price, size-down) vs cancel + replace,
//! - rate-limit cost per request and per order, single vs batch.
//!
//! Every placement step fetches a fresh BBO and prices through [`FarFromMidGuard`]. The run
//! stops on the first refusal, unexpected fill, throttle, or too many failed steps, and cleanup
//! (per-order cancels, cancel-all, verified-empty open orders) runs on every exit path,
//! including Ctrl-C.

use std::future::Future;
use std::net::SocketAddr;
use std::str::FromStr;
use std::time::Duration;

use mm_core::{MonotonicClock, Side, VenueId};
use serde::Serialize;
use tracing::{error, info, warn};

use super::guard::{FarFromMidGuard, MIN_DISTANCE_BPS, Refusal};
use super::ledger::ProbeLedger;
use super::{
    AccountSnapshot, AmendKind, AmendTo, AuthError, AuthErrorKind, AuthVenue, CancelOutcome,
    Capabilities, Instrument, OpenOrder, OrderRef, OrderSpec, PlaceOutcome, QuotaReading,
    QuotaSource, Timed, Via,
};
use crate::stats::{NsSummary, SignedNsSummary};

/// Extra distance between orders of one batch, so every order has its own price.
const BATCH_PRICE_STEP_BPS: u32 = 10;
/// A price amend moves the order this much further away.
const AMEND_EXTRA_BPS: u32 = 100;
const E8: i64 = 100_000_000;
const CLEANUP_ATTEMPTS: u32 = 3;
const CLEANUP_BACKOFF: Duration = Duration::from_millis(500);
const MAX_FAILURE_TEXTS: usize = 20;
/// Rate-limit cost is read this many times per (transport, k) at most.
const MAX_RATE_LIMIT_ATTEMPTS: u32 = 5;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Scenario {
    RestSingle,
    RestBatch,
    WsSingle,
    WsBatch,
    Amend,
    CancelReplace,
    RateLimitCost,
}

impl Scenario {
    pub const ALL: [Scenario; 7] = [
        Self::RestSingle,
        Self::RestBatch,
        Self::WsSingle,
        Self::WsBatch,
        Self::Amend,
        Self::CancelReplace,
        Self::RateLimitCost,
    ];
}

impl FromStr for Scenario {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(match s.trim().replace('-', "_").as_str() {
            "rest_single" => Self::RestSingle,
            "rest_batch" => Self::RestBatch,
            "ws_single" => Self::WsSingle,
            "ws_batch" => Self::WsBatch,
            "amend" => Self::Amend,
            "cancel_replace" => Self::CancelReplace,
            "rate_limit_cost" => Self::RateLimitCost,
            other => {
                return Err(format!(
                    "unknown scenario '{other}' (rest_single, rest_batch, ws_single, ws_batch, amend, cancel_replace, rate_limit_cost)"
                ));
            }
        })
    }
}

#[derive(Debug, Clone)]
pub struct AuthProbeConfig {
    /// Samples per scenario variant.
    pub samples: u32,
    /// Distance from the touch in basis points (>= [`MIN_DISTANCE_BPS`]).
    pub distance_bps: u32,
    pub max_bbo_age: Duration,
    /// Per-order notional cap in `1e-8` quote units.
    pub max_order_notional_e8: i64,
    /// Pause between steps (keeps the probe far inside venue rate limits).
    pub pace: Duration,
    pub scenarios: Vec<Scenario>,
    pub batch_sizes: Vec<usize>,
    /// Failed steps tolerated (each followed by a verified cleanup) before the run aborts.
    pub max_step_failures: u32,
}

impl Default for AuthProbeConfig {
    fn default() -> Self {
        Self {
            samples: 20,
            distance_bps: super::guard::DEFAULT_DISTANCE_BPS,
            max_bbo_age: Duration::from_secs(3),
            max_order_notional_e8: 25 * E8,
            pace: Duration::from_millis(100),
            scenarios: Scenario::ALL.to_vec(),
            batch_sizes: vec![2, 5],
            max_step_failures: 3,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum ProbeStatus {
    Completed,
    /// A safety check refused to place an order; nothing more was sent.
    Refused {
        reason: String,
    },
    Aborted {
        reason: String,
    },
    Interrupted {
        signal: String,
    },
}

#[derive(Debug, Clone, Serialize)]
pub struct SafetyEcho {
    pub distance_bps: u32,
    pub floor_bps: u32,
    pub max_bbo_age_ms: u64,
    pub max_order_notional_e8: i64,
    pub post_only: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct AccountReport {
    pub snapshot: Option<AccountSnapshot>,
    pub error: Option<AuthError>,
    /// `VenueId::default_retail_fees()` (what the rest of the system assumes).
    pub catalog_maker_bps: f64,
    pub catalog_taker_bps: f64,
    pub observed_maker_bps: Option<f64>,
    pub observed_taker_bps: Option<f64>,
    /// `false` falsifies `A-003` for this venue/key.
    pub matches_catalog: Option<bool>,
}

/// Single vs batch place + cancel on one transport.
#[derive(Debug, Clone, Serialize)]
pub struct ScenarioReport {
    pub scenario: String,
    pub via: Via,
    pub k: usize,
    pub samples_ok: u32,
    /// Request written -> reply (REST: first response byte; WS: reply frame).
    pub place_rtt: Option<NsSummary>,
    pub cancel_rtt: Option<NsSummary>,
    /// `place_rtt.p50 / k`.
    pub place_p50_per_order_ns: Option<u64>,
    /// Venue gateway in -> out (Gate `X-In-Time`/`X-Out-Time`), free of clock offset.
    pub server_processing: Option<NsSummary>,
    /// Matching-engine order timestamp minus local send (includes clock offset).
    pub ingress: Option<SignedNsSummary>,
    /// Local ack minus matching-engine order timestamp (includes clock offset, opposite sign).
    pub egress: Option<SignedNsSummary>,
    /// `max - min` of the matching-engine timestamps inside one batch.
    pub intra_batch_spread: Option<NsSummary>,
    pub exchange_ts_unit_ns: u64,
    pub orders_missing_exchange_ts: u32,
    pub rejected_orders: u32,
    pub reject_reasons: Vec<String>,
    pub failures: Vec<String>,
    pub skipped: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct AmendReport {
    pub via: Via,
    pub kind: AmendKind,
    pub samples_ok: u32,
    pub amend_rtt: Option<NsSummary>,
    pub id_preserved: u32,
    pub id_changed: u32,
    /// Creation timestamp read back from the open-orders list before and after the amend.
    pub create_ts_preserved: u32,
    pub create_ts_changed: u32,
    pub create_ts_unknown: u32,
    pub priority_note: &'static str,
    pub failures: Vec<String>,
    pub skipped: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CancelReplaceReport {
    pub via: Via,
    pub samples_ok: u32,
    pub cancel_rtt: Option<NsSummary>,
    pub replace_place_rtt: Option<NsSummary>,
    /// `cancel + place`, per sample: the sequential cost native amend competes with.
    pub cancel_plus_place: Option<NsSummary>,
    pub failures: Vec<String>,
    pub skipped: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct RateLimitCostReport {
    pub via: Via,
    pub k: usize,
    pub source: QuotaSource,
    pub bucket: Option<String>,
    pub limit: Option<i64>,
    /// Quota consumed by one request of `k` orders, per clean reading.
    pub cost_per_request: Vec<i64>,
    /// Readings discarded because the window rolled over between them.
    pub window_rollovers: u32,
    /// Median cost / k.
    pub cost_per_order: Option<f64>,
    pub failures: Vec<String>,
    pub skipped: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct CleanupReport {
    /// Nothing was ever sent, so nothing could rest (cancel-all is not run).
    pub nothing_sent: bool,
    pub per_order_cancels: u32,
    pub cancel_all_attempts: u32,
    /// The final open-orders read on the probe symbol came back empty.
    pub verified_empty: bool,
    pub still_open: Vec<OpenOrder>,
    /// Probe client ids not proven gone.
    pub unconfirmed_client_ids: Vec<String>,
    pub errors: Vec<AuthError>,
}

#[derive(Debug, Clone, Serialize)]
pub struct AuthProbeReport {
    pub venue: VenueId,
    pub rest_base: String,
    pub addr: Option<SocketAddr>,
    pub run_tag: String,
    pub safety: SafetyEcho,
    pub capabilities: Capabilities,
    pub instrument: Option<Instrument>,
    pub account: Option<AccountReport>,
    pub single_vs_batch: Vec<ScenarioReport>,
    pub amend: Vec<AmendReport>,
    pub cancel_replace: Vec<CancelReplaceReport>,
    pub rate_limit_cost: Vec<RateLimitCostReport>,
    pub refusal: Option<Refusal>,
    /// Fills, and orders that vanished before their own cancel (possible fills).
    pub unexpected_fills: Vec<String>,
    pub step_errors: Vec<AuthError>,
    pub orders_sent: usize,
    pub status: ProbeStatus,
    pub cleanup: CleanupReport,
}

impl AuthProbeReport {
    /// Completed with every probe order verifiably gone.
    /// Completed, every probe order verifiably gone, and no (possible) fill seen.
    pub fn is_clean_success(&self) -> bool {
        self.status == ProbeStatus::Completed
            && self.cleanup_confirmed()
            && self.unexpected_fills.is_empty()
    }

    pub fn cleanup_confirmed(&self) -> bool {
        self.cleanup.nothing_sent || self.cleanup.verified_empty
    }
}

/// Why a step stopped.
enum StepError {
    Refused(Refusal),
    Op(AuthError),
    Fill(String),
    CancelFailed(String),
    LedgerFull(usize),
}

impl StepError {
    fn text(&self) -> String {
        match self {
            Self::Refused(r) => format!("refused: {r}"),
            Self::Op(e) => e.to_string(),
            Self::Fill(d) => format!("unexpected fill: {d}"),
            Self::CancelFailed(d) => format!("cancel failed: {d}"),
            Self::LedgerFull(c) => format!("order ledger full ({c} entries)"),
        }
    }
}

/// How the scenario phase ended.
enum Halt {
    Refused(Refusal),
    Aborted(String),
    Interrupted(String),
}

/// Logs loudly if the run future is dropped between sending orders and finishing cleanup.
struct CleanupPendingGuard {
    armed: bool,
    venue: VenueId,
    run_tag: String,
    symbol: String,
}

impl Drop for CleanupPendingGuard {
    fn drop(&mut self) {
        if self.armed {
            error!(
                venue = %self.venue,
                symbol = %self.symbol,
                run_tag = %self.run_tag,
                "auth probe dropped before cleanup finished: probe orders may still rest; cancel open orders on this symbol manually"
            );
        }
    }
}

#[derive(Default)]
struct SvbAcc {
    place: Vec<u64>,
    cancel: Vec<u64>,
    server: Vec<u64>,
    ingress: Vec<i64>,
    egress: Vec<i64>,
    spread: Vec<u64>,
    missing_ts: u32,
    rejected: u32,
    reject_reasons: Vec<String>,
    ok: u32,
    failures: Vec<String>,
}

struct Run<'a> {
    venue: &'a mut dyn AuthVenue,
    cfg: &'a AuthProbeConfig,
    clock: MonotonicClock,
    guard: FarFromMidGuard,
    caps: Capabilities,
    instrument: Option<Instrument>,
    ledger: ProbeLedger,
    run_tag: u32,
    seq: u32,
    flip: bool,
    failed_steps: u32,
    svb: Vec<(String, Via, usize, SvbAcc, Option<String>)>,
    amend: Vec<AmendReport>,
    amend_samples: Vec<Vec<u64>>,
    cancel_replace: Vec<CancelReplaceReport>,
    cr_samples: Vec<(Vec<u64>, Vec<u64>, Vec<u64>)>,
    rate: Vec<RateLimitCostReport>,
    fills: Vec<String>,
    step_errors: Vec<AuthError>,
}

/// What one cleanup open-orders read found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OpenRead {
    Empty,
    Open,
    Failed,
}

/// Runs the auth probe on `venue` until done, refused, aborted, or `shutdown` resolves, then
/// cleans up. Never returns before cleanup has finished.
pub async fn run_auth_probe(
    venue: &mut dyn AuthVenue,
    cfg: &AuthProbeConfig,
    clock: MonotonicClock,
    run_tag: u32,
    shutdown: impl Future<Output = String>,
) -> AuthProbeReport {
    let caps = venue.capabilities();
    let (rest_base, addr) = venue.endpoint();
    let safety = SafetyEcho {
        distance_bps: cfg.distance_bps,
        floor_bps: MIN_DISTANCE_BPS,
        max_bbo_age_ms: cfg.max_bbo_age.as_millis() as u64,
        max_order_notional_e8: cfg.max_order_notional_e8,
        post_only: true,
    };
    let venue_id = venue.venue();
    let mut report = AuthProbeReport {
        venue: venue_id,
        rest_base,
        addr,
        run_tag: format!("{run_tag:08x}"),
        safety,
        capabilities: caps.clone(),
        instrument: None,
        account: None,
        single_vs_batch: Vec::new(),
        amend: Vec::new(),
        cancel_replace: Vec::new(),
        rate_limit_cost: Vec::new(),
        refusal: None,
        unexpected_fills: Vec::new(),
        step_errors: Vec::new(),
        orders_sent: 0,
        status: ProbeStatus::Completed,
        cleanup: CleanupReport {
            nothing_sent: true,
            ..CleanupReport::default()
        },
    };
    let guard =
        match FarFromMidGuard::new(cfg.distance_bps, cfg.max_bbo_age, cfg.max_order_notional_e8) {
            Ok(g) => g,
            Err(r) => {
                report.status = ProbeStatus::Refused {
                    reason: r.to_string(),
                };
                report.refusal = Some(r);
                return report;
            }
        };
    // A batch of 0 orders measures nothing (and divides per-order figures by zero).
    if cfg.batch_sizes.contains(&0) {
        report.status = ProbeStatus::Refused {
            reason: format!("batch sizes must be >= 1, got {:?}", cfg.batch_sizes),
        };
        return report;
    }

    let ledger_capacity = (cfg.samples as usize)
        .saturating_mul(128)
        .saturating_add(256)
        .min(50_000);
    let mut run = Run {
        venue,
        cfg,
        clock,
        guard,
        caps,
        instrument: None,
        ledger: ProbeLedger::new(ledger_capacity),
        run_tag,
        seq: 0,
        flip: false,
        failed_steps: 0,
        svb: Vec::new(),
        amend: Vec::new(),
        amend_samples: Vec::new(),
        cancel_replace: Vec::new(),
        cr_samples: Vec::new(),
        rate: Vec::new(),
        fills: Vec::new(),
        step_errors: Vec::new(),
    };
    let mut pending = CleanupPendingGuard {
        armed: true,
        venue: venue_id,
        run_tag: report.run_tag.clone(),
        symbol: String::new(),
    };

    let outcome: Result<(), Halt> = {
        let body = run.body(&mut report, &mut pending.symbol);
        tokio::pin!(body);
        tokio::pin!(shutdown);
        tokio::select! {
            biased;
            signal = &mut shutdown => Err(Halt::Interrupted(signal)),
            r = &mut body => r,
        }
    };
    match outcome {
        Ok(()) => {}
        Err(Halt::Interrupted(signal)) => {
            warn!(venue = %venue_id, %signal, "auth probe interrupted; cleaning up");
            report.status = ProbeStatus::Interrupted { signal };
        }
        Err(Halt::Refused(r)) => {
            error!(venue = %venue_id, refusal = %r, "auth probe refused to place an order");
            report.status = ProbeStatus::Refused {
                reason: r.to_string(),
            };
            report.refusal = Some(r);
        }
        Err(Halt::Aborted(reason)) => {
            error!(venue = %venue_id, %reason, "auth probe aborted");
            report.status = ProbeStatus::Aborted { reason };
        }
    }

    report.cleanup = run.cleanup().await;
    pending.armed = false;
    if !report.cleanup_confirmed() {
        error!(
            venue = %venue_id,
            still_open = report.cleanup.still_open.len(),
            unconfirmed = ?report.cleanup.unconfirmed_client_ids,
            "auth probe cleanup UNCONFIRMED: probe orders may still rest"
        );
    }
    run.finish(&mut report);
    report
}

impl Run<'_> {
    async fn body(
        &mut self,
        report: &mut AuthProbeReport,
        symbol_out: &mut String,
    ) -> Result<(), Halt> {
        let instrument = self
            .venue
            .instrument()
            .await
            .map_err(|e| Halt::Aborted(format!("instrument read failed: {e}")))?;
        *symbol_out = instrument.symbol.clone();
        report.instrument = Some(instrument.clone());
        self.instrument = Some(instrument);

        report.account = Some(self.account().await);

        let open = self
            .venue
            .open_orders()
            .await
            .map_err(|e| Halt::Aborted(format!("pre-flight open-orders read failed: {e}")))?;
        if !open.is_empty() {
            return Err(Halt::Aborted(format!(
                "pre-flight: {} open order(s) on the probe symbol; the probe needs an empty book there so cancel-all only touches probe orders",
                open.len()
            )));
        }

        let scenarios = self.cfg.scenarios.clone();
        for scenario in scenarios {
            match scenario {
                Scenario::RestSingle => self.svb_scenario(Via::Rest, 1).await?,
                Scenario::RestBatch => {
                    for k in self.cfg.batch_sizes.clone() {
                        self.svb_scenario(Via::Rest, k).await?;
                    }
                }
                Scenario::WsSingle => self.svb_scenario(Via::Ws, 1).await?,
                Scenario::WsBatch => {
                    for k in self.cfg.batch_sizes.clone() {
                        self.svb_scenario(Via::Ws, k).await?;
                    }
                }
                Scenario::Amend => {
                    for via in [Via::Rest, Via::Ws] {
                        for kind in [AmendKind::Price, AmendKind::SizeDown] {
                            self.amend_scenario(via, kind).await?;
                        }
                    }
                }
                Scenario::CancelReplace => {
                    for via in [Via::Rest, Via::Ws] {
                        self.cancel_replace_scenario(via).await?;
                    }
                }
                Scenario::RateLimitCost => {
                    let mut ks = vec![1];
                    ks.extend(self.cfg.batch_sizes.iter().copied());
                    for via in [Via::Rest, Via::Ws] {
                        for &k in &ks {
                            self.rate_limit_scenario(via, k).await?;
                        }
                    }
                }
            }
        }
        Ok(())
    }

    fn instrument(&self) -> &Instrument {
        self.instrument
            .as_ref()
            .expect("instrument read before scenarios")
    }

    async fn account(&mut self) -> AccountReport {
        let catalog = self.venue.venue().default_retail_fees();
        let mut rep = AccountReport {
            snapshot: None,
            error: None,
            catalog_maker_bps: catalog.maker_bps,
            catalog_taker_bps: catalog.taker_bps,
            observed_maker_bps: None,
            observed_taker_bps: None,
            matches_catalog: None,
        };
        match self.venue.account().await {
            Ok(s) => {
                // rate_e8 / 1e4 = basis points (0.0002 = 20_000e-8 = 2 bps); analytics only.
                let maker = s.maker_fee_rate_e8 as f64 / 10_000.0;
                let taker = s.taker_fee_rate_e8 as f64 / 10_000.0;
                rep.observed_maker_bps = Some(maker);
                rep.observed_taker_bps = Some(taker);
                rep.matches_catalog = Some(
                    (maker - catalog.maker_bps).abs() < 0.01
                        && (taker - catalog.taker_bps).abs() < 0.01,
                );
                rep.snapshot = Some(s);
            }
            Err(e) => {
                warn!(venue = %self.venue.venue(), error = %e, "account fee/quota read failed");
                rep.error = Some(e);
            }
        }
        rep
    }

    // ------------------------------------------------------------------ building blocks

    async fn pace(&self) {
        if !self.cfg.pace.is_zero() {
            tokio::time::sleep(self.cfg.pace).await;
        }
    }

    /// Fresh quote, checked by the guard.
    async fn quote(&mut self) -> Result<(i64, i64), StepError> {
        let bbo = self.venue.bbo().await.map_err(StepError::Op)?;
        self.guard
            .check_bbo(&bbo, &self.clock)
            .map_err(StepError::Refused)
    }

    fn next_client_id(&mut self) -> String {
        let id = self.venue.client_id(self.run_tag, self.seq);
        self.seq += 1;
        id
    }

    /// Alternates the first side of successive steps so both sides get probed.
    fn next_side(&mut self) -> Side {
        self.flip = !self.flip;
        if self.flip { Side::Bid } else { Side::Ask }
    }

    /// `k` guarded orders alternating sides from `first`, each a further 10 bps out, each the
    /// smallest valid size at its price plus `extra_steps` size increments.
    fn build_orders(
        &mut self,
        first: Side,
        k: usize,
        (bid, ask): (i64, i64),
        extra_bps: u32,
        extra_steps: i64,
    ) -> Result<Vec<OrderSpec>, StepError> {
        let rule = self.instrument().price_rule;
        let mut out = Vec::with_capacity(k);
        for i in 0..k {
            let side = match (first, i % 2) {
                (s, 0) => s,
                (Side::Bid, _) => Side::Ask,
                (Side::Ask, _) => Side::Bid,
            };
            let price = self
                .guard
                .price(
                    side,
                    bid,
                    ask,
                    extra_bps + BATCH_PRICE_STEP_BPS * i as u32,
                    rule,
                )
                .map_err(StepError::Refused)?;
            let qty = self
                .instrument()
                .order_qty(price, extra_steps)
                .ok_or(StepError::Refused(Refusal::NotionalUnknown))?;
            self.guard
                .check_notional(self.instrument(), price, qty)
                .map_err(StepError::Refused)?;
            out.push((side, price, qty));
        }
        Ok(out
            .into_iter()
            .map(|(side, price_e8, qty_e8)| OrderSpec {
                client_id: self.next_client_id(),
                side,
                price_e8,
                qty_e8,
            })
            .collect())
    }

    async fn place(
        &mut self,
        via: Via,
        orders: &[OrderSpec],
    ) -> Result<(Timed<Vec<PlaceOutcome>>, Vec<OrderRef>), StepError> {
        self.ledger
            .record_sent(orders.iter().map(|o| o.client_id.as_str()))
            .map_err(|f| StepError::LedgerFull(f.capacity))?;
        let res = self.venue.place(via, orders).await;
        let timed = match res {
            Ok(t) => t,
            Err(e) => {
                self.ledger.on_place_error();
                return Err(StepError::Op(e));
            }
        };
        self.ledger.on_place(&timed.value);
        let mut refs = Vec::new();
        for o in &timed.value {
            match o {
                PlaceOutcome::Resting {
                    client_id,
                    exchange_id,
                    ..
                } => refs.push(OrderRef {
                    client_id: Some(client_id.clone()),
                    exchange_id: exchange_id.clone(),
                }),
                PlaceOutcome::Filled {
                    client_id,
                    exchange_id,
                    detail,
                } => {
                    let d = format!("{client_id} ({exchange_id}): {detail}");
                    self.fills.push(d.clone());
                    return Err(StepError::Fill(d));
                }
                PlaceOutcome::Rejected { .. } => {}
            }
        }
        Ok((timed, refs))
    }

    async fn cancel(
        &mut self,
        via: Via,
        refs: &[OrderRef],
    ) -> Result<Timed<Vec<CancelOutcome>>, StepError> {
        let timed = self.venue.cancel(via, refs).await.map_err(StepError::Op)?;
        self.ledger.on_cancel(&timed.value);
        for o in &timed.value {
            match o {
                CancelOutcome::Filled {
                    exchange_id,
                    detail,
                } => {
                    let d = format!("{exchange_id}: {detail}");
                    self.fills.push(d.clone());
                    return Err(StepError::Fill(d));
                }
                CancelOutcome::Failed {
                    exchange_id,
                    reason,
                } => return Err(StepError::CancelFailed(format!("{exchange_id}: {reason}"))),
                // A far-from-mid order gone before its own cancel may have been filled (on
                // Hyperliquid the venue's text for this case covers fills too): flag it for the
                // operator and fail the step so cleanup re-verifies the book.
                CancelOutcome::NotOpen {
                    exchange_id,
                    reason,
                } => {
                    let d = format!(
                        "possible fill: {exchange_id} was no longer open before its cancel ({reason}); check positions"
                    );
                    self.fills.push(d.clone());
                    return Err(StepError::CancelFailed(d));
                }
                CancelOutcome::Canceled { .. } => {}
            }
        }
        if timed.value.len() != refs.len() {
            return Err(StepError::CancelFailed(format!(
                "cancel reply covers {} of {} orders",
                timed.value.len(),
                refs.len()
            )));
        }
        Ok(timed)
    }

    /// Creation timestamps by exchange id, read from the open-orders list.
    async fn open_order_ts(&mut self) -> Result<Vec<(String, Option<i64>)>, StepError> {
        let open = self.venue.open_orders().await.map_err(StepError::Op)?;
        Ok(open
            .into_iter()
            .map(|o| (o.exchange_id, o.create_ts_ns))
            .collect())
    }

    /// Handles a failed step: records it, decides whether the run can continue, and if so
    /// first proves the book is clean again.
    async fn on_step_error(
        &mut self,
        e: StepError,
        failures: &mut Vec<String>,
    ) -> Result<(), Halt> {
        let text = e.text();
        if failures.len() < MAX_FAILURE_TEXTS {
            failures.push(text.clone());
        }
        match e {
            StepError::Refused(r) => return Err(Halt::Refused(r)),
            StepError::Fill(d) => return Err(Halt::Aborted(format!("unexpected fill: {d}"))),
            StepError::LedgerFull(_) => return Err(Halt::Aborted(text)),
            StepError::Op(ref err) => {
                self.step_errors.push(err.clone());
                if matches!(err.kind, AuthErrorKind::Throttled | AuthErrorKind::Config) {
                    return Err(Halt::Aborted(text));
                }
            }
            StepError::CancelFailed(_) => {}
        }
        warn!(venue = %self.venue.venue(), error = %text, "auth probe step failed; verifying cleanup before continuing");
        self.failed_steps += 1;
        let c = self.cleanup().await;
        if !(c.nothing_sent || c.verified_empty) {
            return Err(Halt::Aborted(format!(
                "step failed ({text}) and the follow-up cleanup could not verify an empty book"
            )));
        }
        if self.failed_steps > self.cfg.max_step_failures {
            return Err(Halt::Aborted(format!(
                "{} failed steps (max {})",
                self.failed_steps, self.cfg.max_step_failures
            )));
        }
        Ok(())
    }

    fn supports(&self, via: Via, k: usize) -> Option<String> {
        match via {
            Via::Rest if k > self.caps.rest_batch_max => Some(format!(
                "REST batch of {k} exceeds the driver's batch max {}",
                self.caps.rest_batch_max
            )),
            Via::Ws if !self.caps.ws_order_entry => {
                Some("venue/driver has no WS order entry".into())
            }
            Via::Ws if k > self.caps.ws_batch_max => Some(format!(
                "WS batch of {k} exceeds the driver's batch max {}",
                self.caps.ws_batch_max
            )),
            _ => None,
        }
    }

    // ------------------------------------------------------------------ single vs batch

    async fn svb_scenario(&mut self, via: Via, k: usize) -> Result<(), Halt> {
        let name = format!(
            "{}_{}",
            match via {
                Via::Rest => "rest",
                Via::Ws => "ws",
            },
            if k == 1 {
                "single".to_string()
            } else {
                format!("batch_k{k}")
            }
        );
        let skip = self.supports(via, k);
        self.svb
            .push((name, via, k, SvbAcc::default(), skip.clone()));
        if skip.is_some() {
            return Ok(());
        }
        let idx = self.svb.len() - 1;
        for _ in 0..self.cfg.samples {
            match self.svb_step(via, k, idx).await {
                Ok(()) => self.svb[idx].3.ok += 1,
                Err(e) => {
                    let mut f = std::mem::take(&mut self.svb[idx].3.failures);
                    let r = self.on_step_error(e, &mut f).await;
                    self.svb[idx].3.failures = f;
                    r?;
                }
            }
            self.pace().await;
        }
        Ok(())
    }

    async fn svb_step(&mut self, via: Via, k: usize, idx: usize) -> Result<(), StepError> {
        let quote = self.quote().await?;
        let side = self.next_side();
        let orders = self.build_orders(side, k, quote, 0, 0)?;
        let (placed, refs) = self.place(via, &orders).await?;

        let mut ts: Vec<Option<i64>> = Vec::with_capacity(refs.len());
        let mut rejects = Vec::new();
        for o in &placed.value {
            match o {
                PlaceOutcome::Resting { exchange_ts_ns, .. } => ts.push(*exchange_ts_ns),
                PlaceOutcome::Rejected { reason, .. } => rejects.push(reason.clone()),
                PlaceOutcome::Filled { .. } => {}
            }
        }
        if self.caps.ts_from_open_orders && ts.iter().any(Option::is_none) && !refs.is_empty() {
            let listed = self.open_order_ts().await?;
            for (i, r) in refs.iter().enumerate() {
                if ts[i].is_none() {
                    ts[i] = listed
                        .iter()
                        .find(|(id, _)| *id == r.exchange_id)
                        .and_then(|(_, t)| *t);
                }
            }
        }
        let cancel = if refs.is_empty() {
            None
        } else {
            Some(self.cancel(via, &refs).await?)
        };

        let acc = &mut self.svb[idx].3;
        acc.rejected += rejects.len() as u32;
        for r in rejects {
            if acc.reject_reasons.len() < MAX_FAILURE_TEXTS && !acc.reject_reasons.contains(&r) {
                acc.reject_reasons.push(r);
            }
        }
        if refs.is_empty() {
            return Err(StepError::Op(AuthError::new(
                "place",
                AuthErrorKind::Rejected,
                "every order of the step was rejected",
            )));
        }
        acc.place.push(placed.rtt_ns());
        if let Some(c) = &cancel {
            acc.cancel.push(c.rtt_ns());
        }
        if let (Some(i), Some(o)) = (placed.server.in_ns, placed.server.out_ns)
            && o >= i
        {
            acc.server.push((o - i) as u64);
        }
        let sent_wall = self.clock.mono_to_wall_ns(placed.sent_mono_ns);
        let ack_wall = self.clock.mono_to_wall_ns(placed.ack_mono_ns);
        let known: Vec<i64> = ts.iter().flatten().copied().collect();
        acc.missing_ts += (ts.len() - known.len()) as u32;
        for t in &known {
            acc.ingress.push(t - sent_wall);
            acc.egress.push(ack_wall - t);
        }
        if k > 1 && known.len() == ts.len() && known.len() == k {
            let max = known.iter().max().copied().unwrap_or_default();
            let min = known.iter().min().copied().unwrap_or_default();
            acc.spread.push((max - min) as u64);
        }
        Ok(())
    }

    // ------------------------------------------------------------------ amend

    async fn amend_scenario(&mut self, via: Via, kind: AmendKind) -> Result<(), Halt> {
        let skip = match (via, self.caps.native_amend_rest, self.caps.native_amend_ws) {
            (Via::Rest, false, _) | (Via::Ws, _, false) => Some(
                self.caps
                    .amend_unsupported_reason
                    .unwrap_or("driver has no native amend on this transport")
                    .to_string(),
            ),
            _ => self.supports(via, 1),
        };
        self.amend.push(AmendReport {
            via,
            kind,
            samples_ok: 0,
            amend_rtt: None,
            id_preserved: 0,
            id_changed: 0,
            create_ts_preserved: 0,
            create_ts_changed: 0,
            create_ts_unknown: 0,
            priority_note: "queue priority is not directly observable without a fill; id and creation-time preservation are the venue's own markers",
            failures: Vec::new(),
            skipped: skip.clone(),
        });
        self.amend_samples.push(Vec::new());
        if skip.is_some() {
            return Ok(());
        }
        let idx = self.amend.len() - 1;
        for _ in 0..self.cfg.samples {
            match self.amend_step(via, kind, idx).await {
                Ok(()) => self.amend[idx].samples_ok += 1,
                Err(e) => {
                    let mut f = std::mem::take(&mut self.amend[idx].failures);
                    let r = self.on_step_error(e, &mut f).await;
                    self.amend[idx].failures = f;
                    r?;
                }
            }
            self.pace().await;
        }
        Ok(())
    }

    async fn amend_step(&mut self, via: Via, kind: AmendKind, idx: usize) -> Result<(), StepError> {
        let quote = self.quote().await?;
        let inst = self.instrument().clone();
        let extra_steps = match kind {
            AmendKind::Price => 0,
            AmendKind::SizeDown => 1,
        };
        let side = self.next_side();
        let orders = self.build_orders(side, 1, quote, 0, extra_steps)?;
        let qty = orders[0].qty_e8;
        let (_, refs) = self.place(via, &orders).await?;
        let Some(original) = refs.first().cloned() else {
            return Err(StepError::Op(AuthError::new(
                "place",
                AuthErrorKind::Rejected,
                "amend setup order was rejected",
            )));
        };
        let before = self.open_order_ts().await?;
        let ts_before = before
            .iter()
            .find(|(id, _)| *id == original.exchange_id)
            .and_then(|(_, t)| *t);

        // A price amend re-prices from a fresh quote, further out; size-down keeps the price.
        let to = match kind {
            AmendKind::Price => {
                let (bid, ask) = self.quote().await?;
                let p = self
                    .guard
                    .price(side, bid, ask, AMEND_EXTRA_BPS, inst.price_rule)
                    .map_err(StepError::Refused)?;
                // Further out is a higher price for a sell: the same size can exceed the cap.
                self.guard
                    .check_notional(&inst, p, qty)
                    .map_err(StepError::Refused)?;
                AmendTo {
                    side,
                    price_e8: p,
                    qty_e8: qty,
                }
            }
            AmendKind::SizeDown => AmendTo {
                side,
                price_e8: orders[0].price_e8,
                qty_e8: qty - inst.qty_step_e8,
            },
        };
        let amended = self
            .venue
            .amend(via, &original, to)
            .await
            .map_err(StepError::Op)?;
        let after_id = amended.value.exchange_id_after.clone();
        self.ledger.on_amend(&original.exchange_id, &after_id);
        let after = self.open_order_ts().await?;
        let ts_after = after
            .iter()
            .find(|(id, _)| *id == after_id)
            .and_then(|(_, t)| *t);
        self.cancel(
            via,
            &[OrderRef {
                client_id: original.client_id.clone(),
                exchange_id: after_id.clone(),
            }],
        )
        .await?;

        let rep = &mut self.amend[idx];
        self.amend_samples[idx].push(amended.rtt_ns());
        if after_id == original.exchange_id {
            rep.id_preserved += 1;
        } else {
            rep.id_changed += 1;
        }
        match (ts_before, ts_after) {
            (Some(a), Some(b)) if a == b => rep.create_ts_preserved += 1,
            (Some(_), Some(_)) => rep.create_ts_changed += 1,
            _ => rep.create_ts_unknown += 1,
        }
        Ok(())
    }

    // ------------------------------------------------------------------ cancel + replace

    async fn cancel_replace_scenario(&mut self, via: Via) -> Result<(), Halt> {
        let skip = self.supports(via, 1);
        self.cancel_replace.push(CancelReplaceReport {
            via,
            samples_ok: 0,
            cancel_rtt: None,
            replace_place_rtt: None,
            cancel_plus_place: None,
            failures: Vec::new(),
            skipped: skip.clone(),
        });
        self.cr_samples.push((Vec::new(), Vec::new(), Vec::new()));
        if skip.is_some() {
            return Ok(());
        }
        let idx = self.cancel_replace.len() - 1;
        for _ in 0..self.cfg.samples {
            match self.cancel_replace_step(via, idx).await {
                Ok(()) => self.cancel_replace[idx].samples_ok += 1,
                Err(e) => {
                    let mut f = std::mem::take(&mut self.cancel_replace[idx].failures);
                    let r = self.on_step_error(e, &mut f).await;
                    self.cancel_replace[idx].failures = f;
                    r?;
                }
            }
            self.pace().await;
        }
        Ok(())
    }

    async fn cancel_replace_step(&mut self, via: Via, idx: usize) -> Result<(), StepError> {
        let quote = self.quote().await?;
        let side = self.next_side();
        let first = self.build_orders(side, 1, quote, 0, 0)?;
        let (_, refs) = self.place(via, &first).await?;
        if refs.is_empty() {
            return Err(StepError::Op(AuthError::new(
                "place",
                AuthErrorKind::Rejected,
                "cancel-replace setup order was rejected",
            )));
        }
        let c = self.cancel(via, &refs).await?;
        // The replacement: same side, priced from a fresh quote one amend step further out.
        let quote = self.quote().await?;
        let second = self.build_orders(side, 1, quote, AMEND_EXTRA_BPS, 0)?;
        let (p, refs2) = self.place(via, &second).await?;
        if !refs2.is_empty() {
            self.cancel(via, &refs2).await?;
        } else {
            return Err(StepError::Op(AuthError::new(
                "place",
                AuthErrorKind::Rejected,
                "replacement order was rejected",
            )));
        }
        let s = &mut self.cr_samples[idx];
        s.0.push(c.rtt_ns());
        s.1.push(p.rtt_ns());
        s.2.push(c.rtt_ns() + p.rtt_ns());
        Ok(())
    }

    // ------------------------------------------------------------------ rate-limit cost

    async fn rate_limit_scenario(&mut self, via: Via, k: usize) -> Result<(), Halt> {
        let skip = self.supports(via, k);
        self.rate.push(RateLimitCostReport {
            via,
            k,
            source: self.caps.quota_source,
            bucket: None,
            limit: None,
            cost_per_request: Vec::new(),
            window_rollovers: 0,
            cost_per_order: None,
            failures: Vec::new(),
            skipped: skip.clone(),
        });
        if skip.is_some() {
            return Ok(());
        }
        let idx = self.rate.len() - 1;
        let attempts = self.cfg.samples.clamp(1, MAX_RATE_LIMIT_ATTEMPTS);
        for _ in 0..attempts {
            match self.rate_limit_step(via, k, idx).await {
                Ok(()) => {}
                Err(e) => {
                    let mut f = std::mem::take(&mut self.rate[idx].failures);
                    let r = self.on_step_error(e, &mut f).await;
                    self.rate[idx].failures = f;
                    r?;
                }
            }
            self.pace().await;
        }
        Ok(())
    }

    async fn rate_limit_step(&mut self, via: Via, k: usize, idx: usize) -> Result<(), StepError> {
        let side = self.next_side();
        let mut resting = Vec::new();
        // Every batch is priced from a quote read right before it: a slow first placement or
        // quota read must not leave the next batch priced off a stale book.
        let reading: Result<Option<(QuotaReading, QuotaReading)>, StepError> = async {
            match self.caps.quota_source {
                QuotaSource::ResponseHeaders => {
                    let quote = self.quote().await?;
                    let a = self.build_orders(side, k, quote, 0, 0)?;
                    let (ta, ra) = self.place(via, &a).await?;
                    resting.extend(ra);
                    let quote = self.quote().await?;
                    let b = self.build_orders(side, k, quote, 0, 0)?;
                    let (tb, rb) = self.place(via, &b).await?;
                    resting.extend(rb);
                    Ok(ta.quota.zip(tb.quota))
                }
                QuotaSource::AccountQuery => {
                    let q0 = self.venue.quota().await.map_err(StepError::Op)?;
                    let quote = self.quote().await?;
                    let a = self.build_orders(side, k, quote, 0, 0)?;
                    let (_, ra) = self.place(via, &a).await?;
                    resting.extend(ra);
                    let q1 = self.venue.quota().await.map_err(StepError::Op)?;
                    Ok(Some((q0, q1)))
                }
            }
        }
        .await;
        // Cancel whatever rests before judging the reading.
        let chunk = match via {
            Via::Rest => self.caps.rest_batch_max,
            Via::Ws => self.caps.ws_batch_max,
        }
        .max(1);
        let mut cancel_err = None;
        for c in resting.chunks(chunk) {
            if let Err(e) = self.cancel(via, c).await {
                cancel_err = Some(e);
                break;
            }
        }
        let reading = reading?;
        if let Some(e) = cancel_err {
            return Err(e);
        }
        let rep = &mut self.rate[idx];
        let Some((before, after)) = reading else {
            if rep.failures.len() < MAX_FAILURE_TEXTS {
                rep.failures
                    .push("order replies carried no rate-limit headers".into());
            }
            return Ok(());
        };
        rep.bucket.get_or_insert_with(|| after.bucket.clone());
        rep.limit = rep.limit.or(after.limit);
        let same_window = before.bucket == after.bucket && before.reset == after.reset;
        let cost = match self.caps.quota_source {
            QuotaSource::ResponseHeaders => {
                before.remaining.zip(after.remaining).map(|(a, b)| a - b)
            }
            QuotaSource::AccountQuery => before.used.zip(after.used).map(|(a, b)| b - a),
        };
        match cost {
            Some(c) if same_window && c >= 0 => rep.cost_per_request.push(c),
            Some(_) => rep.window_rollovers += 1,
            None => {
                if rep.failures.len() < MAX_FAILURE_TEXTS {
                    rep.failures
                        .push(format!("bucket '{}' has no numeric counter", after.bucket));
                }
            }
        }
        Ok(())
    }

    // ------------------------------------------------------------------ cleanup

    async fn cleanup(&mut self) -> CleanupReport {
        let mut rep = CleanupReport::default();
        if self.ledger.is_empty() {
            rep.nothing_sent = true;
            return rep;
        }
        self.venue.reset_connections();
        for r in self.ledger.cancellable() {
            rep.per_order_cancels += 1;
            self.cleanup_cancel(&r, &mut rep).await;
        }
        for attempt in 1..=CLEANUP_ATTEMPTS {
            rep.cancel_all_attempts = attempt;
            let last = attempt == CLEANUP_ATTEMPTS;
            match self.venue.cancel_all().await {
                Ok(t) => self.ledger.on_cancel(&t.value),
                Err(e) => {
                    warn!(venue = %self.venue.venue(), attempt, error = %e, "cleanup cancel-all failed");
                    rep.errors.push(e);
                }
            }
            match self.read_open_orders(attempt, &mut rep).await {
                OpenRead::Empty => break,
                OpenRead::Failed => {}
                OpenRead::Open => {
                    for o in rep.still_open.clone() {
                        let r = OrderRef {
                            client_id: o.client_id,
                            exchange_id: o.exchange_id,
                        };
                        rep.per_order_cancels += 1;
                        self.cleanup_cancel(&r, &mut rep).await;
                    }
                    // The next attempt's read confirms these cancels; after the last attempt
                    // only one more read can.
                    if last && self.read_open_orders(attempt, &mut rep).await == OpenRead::Empty {
                        break;
                    }
                }
            }
            if last {
                break;
            }
            self.venue.reset_connections();
            tokio::time::sleep(CLEANUP_BACKOFF).await;
        }
        if rep.verified_empty {
            info!(venue = %self.venue.venue(), orders = self.ledger.len(), "auth probe cleanup verified: no open orders on the probe symbol");
        } else {
            rep.unconfirmed_client_ids = self
                .ledger
                .open()
                .iter()
                .map(|e| e.client_id.clone())
                .collect();
        }
        rep
    }

    /// Reads the probe symbol's open orders during cleanup. `Empty` verifies the cleanup and
    /// retires every ledger order; `Open` leaves them in `rep.still_open`; `Failed` is recorded
    /// in `rep.errors` and keeps the previous read's `still_open`.
    async fn read_open_orders(&mut self, attempt: u32, rep: &mut CleanupReport) -> OpenRead {
        match self.venue.open_orders().await {
            Ok(open) if open.is_empty() => {
                rep.verified_empty = true;
                rep.still_open.clear();
                self.ledger.close_all();
                OpenRead::Empty
            }
            Ok(open) => {
                warn!(venue = %self.venue.venue(), attempt, open = open.len(), "orders still open after cancel-all");
                rep.still_open = open;
                OpenRead::Open
            }
            Err(e) => {
                warn!(venue = %self.venue.venue(), attempt, error = %e, "cleanup open-orders read failed");
                rep.errors.push(e);
                OpenRead::Failed
            }
        }
    }

    /// One cleanup cancel. A transport error or a `Failed` outcome is logged and recorded; the
    /// order stays open in the ledger until an empty open-orders read retires it.
    async fn cleanup_cancel(&mut self, r: &OrderRef, rep: &mut CleanupReport) {
        match self.venue.cancel(Via::Rest, std::slice::from_ref(r)).await {
            Ok(t) => {
                self.ledger.on_cancel(&t.value);
                for o in &t.value {
                    if let CancelOutcome::Failed {
                        exchange_id,
                        reason,
                    } = o
                    {
                        warn!(venue = %self.venue.venue(), order = %exchange_id, %reason, "cleanup cancel refused");
                        rep.errors.push(AuthError::new(
                            "cleanup_cancel",
                            AuthErrorKind::Rejected,
                            format!("{exchange_id}: {reason}"),
                        ));
                    }
                }
            }
            Err(e) => {
                warn!(venue = %self.venue.venue(), order = %r.exchange_id, error = %e, "cleanup cancel failed");
                rep.errors.push(e);
            }
        }
    }

    fn finish(self, report: &mut AuthProbeReport) {
        let unit = self.caps.exchange_ts_unit_ns;
        report.single_vs_batch = self
            .svb
            .into_iter()
            .map(|(scenario, via, k, a, skipped)| {
                let place = NsSummary::from_samples(&a.place);
                ScenarioReport {
                    scenario,
                    via,
                    k,
                    samples_ok: a.ok,
                    place_p50_per_order_ns: place.map(|p| p.p50_ns / k as u64),
                    place_rtt: place,
                    cancel_rtt: NsSummary::from_samples(&a.cancel),
                    server_processing: NsSummary::from_samples(&a.server),
                    ingress: SignedNsSummary::from_samples(&a.ingress),
                    egress: SignedNsSummary::from_samples(&a.egress),
                    intra_batch_spread: NsSummary::from_samples(&a.spread),
                    exchange_ts_unit_ns: unit,
                    orders_missing_exchange_ts: a.missing_ts,
                    rejected_orders: a.rejected,
                    reject_reasons: a.reject_reasons,
                    failures: a.failures,
                    skipped,
                }
            })
            .collect();
        report.amend = self
            .amend
            .into_iter()
            .zip(self.amend_samples)
            .map(|(mut r, s)| {
                r.amend_rtt = NsSummary::from_samples(&s);
                r
            })
            .collect();
        report.cancel_replace = self
            .cancel_replace
            .into_iter()
            .zip(self.cr_samples)
            .map(|(mut r, (c, p, cp))| {
                r.cancel_rtt = NsSummary::from_samples(&c);
                r.replace_place_rtt = NsSummary::from_samples(&p);
                r.cancel_plus_place = NsSummary::from_samples(&cp);
                r
            })
            .collect();
        report.rate_limit_cost = self
            .rate
            .into_iter()
            .map(|mut r| {
                if !r.cost_per_request.is_empty() {
                    let mut s = r.cost_per_request.clone();
                    s.sort_unstable();
                    let median = s[(s.len() - 1) / 2];
                    r.cost_per_order = Some(median as f64 / r.k as f64);
                }
                r
            })
            .collect();
        report.unexpected_fills = self.fills;
        report.step_errors = self.step_errors;
        report.orders_sent = self.ledger.len();
    }
}
