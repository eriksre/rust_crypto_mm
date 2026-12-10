//! `mm probe exec-model --auth-probe`: authenticated execution-surface measurement.
//!
//! Places real post-only limit orders far from the market on a keyed account, cancels them, and
//! times every step: single vs batch submit/cancel over REST and the WS order API, native amend
//! vs cancel + replace, the rate-limit cost of each, and the account's actual fee tier.
//!
//! Safety contract (each point is enforced in code, not by convention):
//! - Opt-in only: the CLI needs `--auth-probe` and `--confirm-far-from-mid`.
//! - Every placement step fetches a fresh BBO first. A missing side, a non-positive price, a
//!   crossed or locked book, or a quote older than `max_bbo_age` refuses the step and ends the
//!   run ([`guard`]).
//! - Every order is post-only, priced at least [`guard::MIN_DISTANCE_BPS`] (15%) beyond the
//!   same-side touch after tick rounding (which only ever moves the price further away), and
//!   capped in notional.
//! - The probe symbol must have no open orders when the run starts, so the venue's symbol-scoped
//!   cancel-all only ever touches probe orders.
//! - Every client order id is recorded before its request is sent ([`ledger`]). Cleanup runs on
//!   every exit path (completion, error, refusal, Ctrl-C): per-order cancels, then cancel-all,
//!   then an open-orders read that must come back empty. Anything still open is reported as an
//!   error and fails the command.
//! - Every byte read from a venue passes through [`secrets::Redactor`] before it is parsed, so
//!   API keys and secrets never reach errors, logs, or the report.

pub mod bybit;
pub mod gate;
pub mod guard;
pub mod hyperliquid;
pub mod ledger;
pub mod runner;
pub mod secrets;
pub mod session;

use std::fmt;

use async_trait::async_trait;
use mm_core::{Side, VenueId, parse_fixed_e8};
use serde::Serialize;

pub use runner::{AuthProbeConfig, AuthProbeReport, ProbeStatus, Scenario, run_auth_probe};

/// Which order-entry transport an operation uses.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Via {
    Rest,
    Ws,
}

/// How the venue's prices are rounded. Rounding always moves a probe price away from the touch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PriceRule {
    /// Fixed price increment in `1e-8` units.
    Tick { tick_e8: i64 },
    /// Hyperliquid perps: 5 significant figures and `6 - sz_decimals` decimals.
    HyperliquidPerp { sz_decimals: u8 },
}

/// Instrument facts needed to build a valid minimum-size probe order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Instrument {
    /// Venue-native symbol (`DOGE_USDT`, `DOGEUSDT`, `DOGE`).
    pub symbol: String,
    pub price_rule: PriceRule,
    /// Smallest order quantity, in the venue's order units (`1e-8`).
    pub min_qty_e8: i64,
    /// Quantity increment, in the venue's order units (`1e-8`).
    pub qty_step_e8: i64,
    /// Base-asset amount per order unit (`1e-8`): Gate contracts carry a quanto multiplier,
    /// base-quantity venues use `1e8`.
    pub base_per_unit_e8: i64,
    /// Venue minimum order value in quote units (`1e-8`), when it has one.
    pub min_notional_e8: Option<i64>,
}

impl Instrument {
    /// Smallest valid quantity at `price_e8` plus `extra_steps` increments. Clears the minimum
    /// size and the minimum notional with a 3% margin, so a 1% price amend further from the
    /// market still clears it.
    pub fn order_qty(&self, price_e8: i64, extra_steps: i64) -> Option<i64> {
        if price_e8 <= 0 || self.qty_step_e8 <= 0 || self.base_per_unit_e8 <= 0 {
            return None;
        }
        let step = self.qty_step_e8 as i128;
        let mut q = self.min_qty_e8 as i128;
        if let Some(min_notional) = self.min_notional_e8 {
            // price * q * base_per_unit / 1e16 >= min_notional * 1.03
            let num = (min_notional as i128)
                .checked_mul(103)?
                .checked_mul(100_000_000_000_000)?;
            let den = (price_e8 as i128).checked_mul(self.base_per_unit_e8 as i128)?;
            q = q.max((num + den - 1) / den);
        }
        let q = ((q + step - 1) / step) * step + extra_steps as i128 * step;
        i64::try_from(q).ok()
    }

    /// Quote notional of `qty_e8` order units at `price_e8`, in `1e-8` quote units.
    pub fn notional_e8(&self, price_e8: i64, qty_e8: i64) -> Option<i64> {
        let n = (price_e8 as i128)
            .checked_mul(qty_e8 as i128)?
            .checked_mul(self.base_per_unit_e8 as i128)?
            / 10_000_000_000_000_000i128;
        i64::try_from(n).ok()
    }
}

/// Best bid and offer as read from the venue just before a placement step.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct Bbo {
    pub bid_e8: Option<i64>,
    pub ask_e8: Option<i64>,
    /// Venue timestamp of the book snapshot (UTC ns). `None` means the venue did not stamp it,
    /// which the guard treats as stale.
    pub exchange_ts_ns: Option<i64>,
    /// Local monotonic stamp when the response arrived.
    pub recv_mono_ns: u64,
}

/// One probe order. Always post-only, always a limit order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderSpec {
    pub client_id: String,
    pub side: Side,
    pub price_e8: i64,
    pub qty_e8: i64,
}

/// A resting order as the probe knows it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct OrderRef {
    pub client_id: Option<String>,
    pub exchange_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlaceOutcome {
    Resting {
        client_id: String,
        exchange_id: String,
        /// Matching-engine creation time when the ack carries it (UTC ns).
        exchange_ts_ns: Option<i64>,
    },
    Rejected {
        client_id: String,
        reason: String,
    },
    /// The venue reports a (partial) fill on a post-only probe order. The run stops.
    Filled {
        client_id: String,
        exchange_id: String,
        detail: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CancelOutcome {
    Canceled {
        exchange_id: String,
    },
    /// The venue no longer knows the order as open. Cleanup still verifies by listing.
    NotOpen {
        exchange_id: String,
        reason: String,
    },
    Filled {
        exchange_id: String,
        detail: String,
    },
    Failed {
        exchange_id: String,
        reason: String,
    },
}

/// What a native amend changes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AmendKind {
    /// Move the price further from the touch (size unchanged).
    Price,
    /// Reduce size (price unchanged).
    SizeDown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AmendTo {
    /// The order's side, unchanged by the amend (Gate signs its new size by side).
    pub side: Side,
    pub price_e8: i64,
    pub qty_e8: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AmendOutcome {
    pub exchange_id_after: String,
}

/// Venue timestamps carried by a response (UTC ns), separate from per-order stamps.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct ServerStamps {
    /// Gateway receive time (Gate `X-In-Time`).
    pub in_ns: Option<i64>,
    /// Gateway send time (Gate `X-Out-Time`).
    pub out_ns: Option<i64>,
}

/// One rate-limit bucket reading.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct QuotaReading {
    pub bucket: String,
    pub remaining: Option<i64>,
    pub used: Option<i64>,
    pub limit: Option<i64>,
    /// Window identity (reset timestamp), when the venue reports one.
    pub reset: Option<i64>,
}

/// A timed venue exchange.
#[derive(Debug, Clone)]
pub struct Timed<T> {
    /// Monotonic stamp right before the request bytes were written.
    pub sent_mono_ns: u64,
    /// Monotonic stamp when the reply arrived (REST: first response byte; WS: reply frame read).
    pub ack_mono_ns: u64,
    pub server: ServerStamps,
    pub quota: Option<QuotaReading>,
    pub value: T,
}

impl<T> Timed<T> {
    pub fn rtt_ns(&self) -> u64 {
        self.ack_mono_ns.saturating_sub(self.sent_mono_ns)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct OpenOrder {
    pub exchange_id: String,
    pub client_id: Option<String>,
    pub side: Option<Side>,
    pub price_e8: Option<i64>,
    pub create_ts_ns: Option<i64>,
}

/// Fee tier and quota as the venue reports them for this key (`A-003` falsification).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AccountSnapshot {
    /// Fee rate in `1e-8` units (`0.0002` -> `20_000`); negative means a rebate.
    pub maker_fee_rate_e8: i64,
    pub taker_fee_rate_e8: i64,
    pub tier: Option<String>,
    pub quotas: Vec<QuotaReading>,
    /// Secondary reads that failed or were absent; each names the endpoint.
    pub notes: Vec<String>,
}

/// Where per-request rate-limit cost can be read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum QuotaSource {
    /// Each order response carries the bucket state in headers.
    ResponseHeaders,
    /// A separate account query reports a request counter ([`AuthVenue::quota`]).
    AccountQuery,
}

/// What a venue driver supports. Scenarios a venue lacks are reported as skipped with a reason.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Capabilities {
    pub rest_batch_max: usize,
    pub ws_order_entry: bool,
    pub ws_batch_max: usize,
    pub native_amend_rest: bool,
    pub native_amend_ws: bool,
    /// Why native amend is unavailable, when it is.
    pub amend_unsupported_reason: Option<&'static str>,
    /// Unit of the per-order matching-engine timestamps (`1_000_000` = milliseconds).
    pub exchange_ts_unit_ns: u64,
    /// Order acks carry no creation time; read it from the open-orders list instead.
    pub ts_from_open_orders: bool,
    pub quota_source: QuotaSource,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthErrorKind {
    /// Bad local configuration or credentials (nothing was sent).
    Config,
    /// Connect / TLS / DNS failure before the request was written.
    Connect,
    /// The request may have reached the venue but no usable reply came back.
    Ambiguous,
    /// HTTP status or venue error code rejecting the request.
    Rejected,
    /// The venue throttled us (429 / 418 / venue rate-limit code). Stops the run.
    Throttled,
    /// A reply that does not parse or lacks a required field.
    Parse,
    /// The driver does not implement this operation.
    Unsupported,
}

/// An operation failure. `detail` is built only from redacted venue bytes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AuthError {
    pub op: &'static str,
    pub kind: AuthErrorKind,
    pub detail: String,
}

impl AuthError {
    pub fn new(op: &'static str, kind: AuthErrorKind, detail: impl Into<String>) -> Self {
        Self {
            op,
            kind,
            detail: detail.into(),
        }
    }
}

impl fmt::Display for AuthError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {:?}: {}", self.op, self.kind, self.detail)
    }
}

impl std::error::Error for AuthError {}

/// A keyed venue the auth probe can drive.
///
/// Every order-mutating call is one request (single or batch endpoint by `orders.len()`), and
/// timing comes from the transport, not the caller. After any error the driver drops the
/// affected connection so a late reply is never credited to the next request.
#[async_trait]
pub trait AuthVenue: Send {
    fn venue(&self) -> VenueId;
    fn capabilities(&self) -> Capabilities;
    /// REST base URL and the address actually dialled (`--resolve` pin or DNS).
    fn endpoint(&self) -> (String, Option<std::net::SocketAddr>);
    /// Venue-valid client order id for probe order `seq` of run `run_tag`.
    fn client_id(&self, run_tag: u32, seq: u32) -> String;
    async fn instrument(&mut self) -> Result<Instrument, AuthError>;
    async fn bbo(&mut self) -> Result<Bbo, AuthError>;
    async fn account(&mut self) -> Result<AccountSnapshot, AuthError>;
    /// Account-level request counter, for [`QuotaSource::AccountQuery`] venues.
    async fn quota(&mut self) -> Result<QuotaReading, AuthError>;
    /// Open orders on the probe symbol.
    async fn open_orders(&mut self) -> Result<Vec<OpenOrder>, AuthError>;
    async fn place(
        &mut self,
        via: Via,
        orders: &[OrderSpec],
    ) -> Result<Timed<Vec<PlaceOutcome>>, AuthError>;
    async fn cancel(
        &mut self,
        via: Via,
        orders: &[OrderRef],
    ) -> Result<Timed<Vec<CancelOutcome>>, AuthError>;
    async fn amend(
        &mut self,
        via: Via,
        order: &OrderRef,
        to: AmendTo,
    ) -> Result<Timed<AmendOutcome>, AuthError>;
    /// Cancels every open order on the probe symbol (venue-native or list + cancel).
    async fn cancel_all(&mut self) -> Result<Timed<Vec<CancelOutcome>>, AuthError>;
    /// Drops every connection (cleanup starts from fresh sockets).
    fn reset_connections(&mut self);
}

/// Formats a positive `1e-8` value as a plain decimal (`12_50000000` -> `"12.5"`).
pub fn format_e8(v: i64) -> String {
    let neg = v < 0;
    let a = v.unsigned_abs();
    let int = a / 100_000_000;
    let frac = a % 100_000_000;
    let mut s = if frac == 0 {
        int.to_string()
    } else {
        let f = format!("{frac:08}");
        format!("{int}.{}", f.trim_end_matches('0'))
    };
    if neg {
        s.insert(0, '-');
    }
    s
}

/// Parses a decimal string into `1e-8` units, failing loudly on anything else.
pub fn parse_e8(op: &'static str, field: &str, text: &str) -> Result<i64, AuthError> {
    parse_fixed_e8(text.trim().as_bytes()).ok_or_else(|| {
        AuthError::new(
            op,
            AuthErrorKind::Parse,
            format!(
                "field '{field}' is not a decimal: '{}'",
                crate::stage::snippet(text.as_bytes(), 40)
            ),
        )
    })
}

/// Seconds as a decimal (`1700000000.123`) -> UTC ns, without `f64`.
pub fn decimal_secs_to_ns(op: &'static str, field: &str, text: &str) -> Result<i64, AuthError> {
    let e8 = parse_e8(op, field, text)?;
    e8.checked_mul(10).ok_or_else(|| {
        AuthError::new(
            op,
            AuthErrorKind::Parse,
            format!("field '{field}' overflows"),
        )
    })
}

/// Integer milliseconds -> UTC ns.
pub fn ms_to_ns(op: &'static str, field: &str, ms: i64) -> Result<i64, AuthError> {
    if ms <= 0 {
        return Err(AuthError::new(
            op,
            AuthErrorKind::Parse,
            format!("field '{field}' is not a positive timestamp: {ms}"),
        ));
    }
    ms.checked_mul(1_000_000).ok_or_else(|| {
        AuthError::new(
            op,
            AuthErrorKind::Parse,
            format!("field '{field}' overflows"),
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn e8_formatting_round_trips() {
        assert_eq!(format_e8(12_50000000), "12.5");
        assert_eq!(format_e8(100_00000000), "100");
        assert_eq!(format_e8(1), "0.00000001");
        assert_eq!(parse_e8("t", "p", "0.1234").unwrap(), 12_340_000);
        assert!(parse_e8("t", "p", "abc").is_err());
    }

    #[test]
    fn decimal_seconds_convert_without_float() {
        assert_eq!(
            decimal_secs_to_ns("t", "create_time", "1700000000.123").unwrap(),
            1_700_000_000_123_000_000
        );
        assert!(
            ms_to_ns("t", "ts", 0).is_err(),
            "a zero timestamp is unknown, not epoch"
        );
    }

    #[test]
    fn notional_uses_contract_multiplier() {
        let gate = Instrument {
            symbol: "DOGE_USDT".into(),
            price_rule: PriceRule::Tick { tick_e8: 10_000 },
            min_qty_e8: 100_000_000,
            qty_step_e8: 100_000_000,
            base_per_unit_e8: 10 * 100_000_000,
            min_notional_e8: None,
        };
        // 1 contract of 10 DOGE at 0.1 USDT = 1 USDT.
        assert_eq!(gate.notional_e8(10_000_000, 100_000_000), Some(100_000_000));
        assert_eq!(gate.order_qty(10_000_000, 1), Some(200_000_000));
    }

    #[test]
    fn order_qty_clears_minimum_notional_with_margin() {
        let hl = Instrument {
            symbol: "DOGE".into(),
            price_rule: PriceRule::HyperliquidPerp { sz_decimals: 0 },
            min_qty_e8: 100_000_000,
            qty_step_e8: 100_000_000,
            base_per_unit_e8: 100_000_000,
            min_notional_e8: Some(10 * 100_000_000),
        };
        // $10 * 1.03 at 0.08 = 128.75 DOGE -> 129 whole DOGE.
        let q = hl.order_qty(8_000_000, 0).unwrap();
        assert_eq!(q, 129 * 100_000_000);
        assert!(hl.notional_e8(8_000_000, q).unwrap() >= 10 * 100_000_000);
        assert!(hl.notional_e8(8_000_000 * 99 / 100, q).unwrap() >= 10 * 100_000_000);
    }
}
