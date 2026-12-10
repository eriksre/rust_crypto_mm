//! `mm probe exec-model`: read-only model of each venue's order-entry surfaces.
//!
//! What it measures, per venue:
//! - REST time endpoint on every IP (reuses the endpoint probe): warm RTT, clock offset,
//!   timestamp resolution, rate-limit headers.
//! - WS-API: handshake time and application-level round trip (a ping/time request the venue
//!   answers without authentication), so REST and WS order paths can be compared.
//! - Optional `--reject-probes`: unsigned requests with no API key to each documented order
//!   path. They cannot place orders. The status code tells whether the path exists (`404` vs an
//!   auth error), the rejection RTT shows which gateway handles it, and rate-limit headers show
//!   whether single and batch endpoints share a budget. Stops on the first `429`/`418`.
//!
//! The surface catalog comes from public docs and is labeled as such: it is an assumption until
//! a reject probe or an authenticated run observes it.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use mm_core::VenueId;
use mm_ingest::{WsStream, WsTransport, connect_ws_at};
use serde::Serialize;
use tokio::time::{Instant, timeout, timeout_at};
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, warn};

use crate::catalog::{EndpointRole, builtin_candidates};
use crate::conn::{map_ws_connect_error, open_conn, probe_socket_config};
use crate::endpoints::{EndpointReport, MAX_CONSECUTIVE_FAILURES, ProbeContext, probe_endpoints};
use crate::fingerprint::{Edge, RateLimitHeader, fingerprint};
use crate::http1::{HttpConn, HttpLimits, HttpRequest};
use crate::resolve::resolve_all;
use crate::stage::{FailureKind, SampleFailure, Stage, StageError, snippet};
use crate::stats::NsSummary;
use crate::target::Target;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SurfaceKind {
    PlaceSingle,
    PlaceBatch,
    Cancel,
    CancelBatch,
    CancelAll,
    Amend,
    AmendBatch,
    /// Cancel-on-timeout / dead-man switch.
    DeadMan,
    /// From a `--paths` file.
    Custom,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Transport {
    Rest,
    WsApi,
    /// gRPC over HTTP/2 (Cosmos `BroadcastTx`); never reject-probed.
    Grpc,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Evidence {
    /// From public documentation; not yet observed by us.
    Docs,
    /// Supplied by the operator.
    Operator,
}

/// One order-entry surface.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Surface {
    pub kind: SurfaceKind,
    pub transport: Transport,
    /// HTTP method, or the WS-API operation name.
    pub method: String,
    pub url: String,
    pub max_batch: Option<u32>,
    pub evidence: Evidence,
    pub note: String,
}

struct StaticSurface(
    SurfaceKind,
    Transport,
    &'static str,
    &'static str,
    Option<u32>,
    &'static str,
);

/// Unauthenticated WS-API request used to time the application round trip.
/// `{n}` in `request` / `expect` is replaced by the sample index; an `expect` containing `{n}`
/// matches only the reply to that sample.
#[derive(Debug, Clone, Copy)]
pub struct WsPing {
    pub url: &'static str,
    pub request: &'static str,
    pub expect: &'static str,
}

pub struct VenueExecSpec {
    pub venue: VenueId,
    pub ws_ping: Option<WsPing>,
    surfaces: &'static [StaticSurface],
    pub notes: &'static str,
}

impl VenueExecSpec {
    pub fn surfaces(&self) -> Vec<Surface> {
        self.surfaces
            .iter()
            .map(|s| Surface {
                kind: s.0,
                transport: s.1,
                method: s.2.to_string(),
                url: s.3.to_string(),
                max_batch: s.4,
                evidence: Evidence::Docs,
                note: s.5.to_string(),
            })
            .collect()
    }
}

use SurfaceKind as K;
use Transport::{Grpc, Rest, WsApi};

#[rustfmt::skip]
const BINANCE_FUTURES: &[StaticSurface] = &[
    StaticSurface(K::PlaceSingle, Rest, "POST", "https://fapi.binance.com/fapi/v1/order", None, ""),
    StaticSurface(K::PlaceBatch, Rest, "POST", "https://fapi.binance.com/fapi/v1/batchOrders", Some(5), "orders run in parallel, not atomic"),
    StaticSurface(K::Cancel, Rest, "DELETE", "https://fapi.binance.com/fapi/v1/order", None, ""),
    StaticSurface(K::CancelBatch, Rest, "DELETE", "https://fapi.binance.com/fapi/v1/batchOrders", Some(10), ""),
    StaticSurface(K::CancelAll, Rest, "DELETE", "https://fapi.binance.com/fapi/v1/allOpenOrders", None, ""),
    StaticSurface(K::Amend, Rest, "PUT", "https://fapi.binance.com/fapi/v1/order", None, "LIMIT only; keeps queue priority only if qty decreases"),
    StaticSurface(K::AmendBatch, Rest, "PUT", "https://fapi.binance.com/fapi/v1/batchOrders", Some(5), ""),
    StaticSurface(K::DeadMan, Rest, "POST", "https://fapi.binance.com/fapi/v1/countdownCancelAll", None, ""),
    StaticSurface(K::PlaceSingle, WsApi, "order.place", "wss://ws-fapi.binance.com/ws-fapi/v1", None, "session.logon then unsigned requests"),
    StaticSurface(K::Cancel, WsApi, "order.cancel", "wss://ws-fapi.binance.com/ws-fapi/v1", None, ""),
    StaticSurface(K::Amend, WsApi, "order.modify", "wss://ws-fapi.binance.com/ws-fapi/v1", None, ""),
];

#[rustfmt::skip]
const BINANCE_SPOT: &[StaticSurface] = &[
    StaticSurface(K::PlaceSingle, Rest, "POST", "https://api.binance.com/api/v3/order", None, "no batch place on spot REST"),
    StaticSurface(K::Cancel, Rest, "DELETE", "https://api.binance.com/api/v3/order", None, ""),
    StaticSurface(K::CancelAll, Rest, "DELETE", "https://api.binance.com/api/v3/openOrders", None, ""),
    StaticSurface(K::Amend, Rest, "POST", "https://api.binance.com/api/v3/order/cancelReplace", None, "atomic cancel-replace"),
    StaticSurface(K::PlaceSingle, WsApi, "order.place", "wss://ws-api.binance.com:443/ws-api/v3", None, ""),
];

#[rustfmt::skip]
const BYBIT: &[StaticSurface] = &[
    StaticSurface(K::PlaceSingle, Rest, "POST", "https://api.bybit.com/v5/order/create", None, ""),
    StaticSurface(K::PlaceBatch, Rest, "POST", "https://api.bybit.com/v5/order/create-batch", Some(20), "linear limit per request"),
    StaticSurface(K::Cancel, Rest, "POST", "https://api.bybit.com/v5/order/cancel", None, ""),
    StaticSurface(K::CancelBatch, Rest, "POST", "https://api.bybit.com/v5/order/cancel-batch", Some(20), ""),
    StaticSurface(K::CancelAll, Rest, "POST", "https://api.bybit.com/v5/order/cancel-all", None, ""),
    StaticSurface(K::Amend, Rest, "POST", "https://api.bybit.com/v5/order/amend", None, ""),
    StaticSurface(K::AmendBatch, Rest, "POST", "https://api.bybit.com/v5/order/amend-batch", Some(20), ""),
    StaticSurface(K::PlaceSingle, WsApi, "order.create", "wss://stream.bybit.com/v5/trade", None, ""),
    StaticSurface(K::PlaceBatch, WsApi, "order.create-batch", "wss://stream.bybit.com/v5/trade", Some(20), ""),
    StaticSurface(K::CancelBatch, WsApi, "order.cancel-batch", "wss://stream.bybit.com/v5/trade", Some(20), ""),
    StaticSurface(K::Amend, WsApi, "order.amend", "wss://stream.bybit.com/v5/trade", None, ""),
    StaticSurface(K::PlaceSingle, WsApi, "order.create", "wss://stream.bytick.com/v5/trade", None, "alternate domain: 91.5% race wins, 2.8 vs 5.4 ms ping (Squad 2)"),
    StaticSurface(K::PlaceSingle, Rest, "POST", "https://api.bytick.com/v5/order/create", None, "alternate REST domain; keyed requests still reach the Singapore backend (Squad 2)"),
    StaticSurface(K::PlaceBatch, Rest, "POST", "https://api.bytick.com/v5/order/create-batch", Some(20), "alternate REST domain"),
];

#[rustfmt::skip]
const OKX: &[StaticSurface] = &[
    StaticSurface(K::PlaceSingle, Rest, "POST", "https://www.okx.com/api/v5/trade/order", None, ""),
    StaticSurface(K::PlaceBatch, Rest, "POST", "https://www.okx.com/api/v5/trade/batch-orders", Some(20), ""),
    StaticSurface(K::Cancel, Rest, "POST", "https://www.okx.com/api/v5/trade/cancel-order", None, ""),
    StaticSurface(K::CancelBatch, Rest, "POST", "https://www.okx.com/api/v5/trade/cancel-batch-orders", Some(20), ""),
    StaticSurface(K::CancelAll, Rest, "POST", "https://www.okx.com/api/v5/trade/mass-cancel", None, "per instrument family"),
    StaticSurface(K::Amend, Rest, "POST", "https://www.okx.com/api/v5/trade/amend-order", None, ""),
    StaticSurface(K::AmendBatch, Rest, "POST", "https://www.okx.com/api/v5/trade/amend-batch-orders", Some(20), ""),
    StaticSurface(K::DeadMan, Rest, "POST", "https://www.okx.com/api/v5/trade/cancel-all-after", None, ""),
    StaticSurface(K::PlaceSingle, WsApi, "order", "wss://ws.okx.com/ws/v5/private", None, ""),
    StaticSurface(K::PlaceBatch, WsApi, "batch-orders", "wss://ws.okx.com/ws/v5/private", Some(20), ""),
    StaticSurface(K::Amend, WsApi, "amend-order", "wss://ws.okx.com/ws/v5/private", None, ""),
];

#[rustfmt::skip]
const GATE: &[StaticSurface] = &[
    StaticSurface(K::PlaceSingle, Rest, "POST", "https://fx-api.gateio.ws/api/v4/futures/usdt/orders", None, "futures-dedicated host (0.67 ms on the same-AZ IP vs 3.9-14 ms elsewhere, Squad 2)"),
    StaticSurface(K::PlaceBatch, Rest, "POST", "https://fx-api.gateio.ws/api/v4/futures/usdt/batch_orders", Some(10), "shares the 100 r/s place/amend budget"),
    StaticSurface(K::Cancel, Rest, "DELETE", "https://fx-api.gateio.ws/api/v4/futures/usdt/orders/{id}", None, "cancels: separate 200 r/s budget"),
    StaticSurface(K::CancelBatch, Rest, "POST", "https://fx-api.gateio.ws/api/v4/futures/usdt/batch_cancel_orders", Some(20), "body is a JSON array of id strings"),
    StaticSurface(K::CancelAll, Rest, "DELETE", "https://fx-api.gateio.ws/api/v4/futures/usdt/orders", None, "per contract"),
    StaticSurface(K::Amend, Rest, "PUT", "https://fx-api.gateio.ws/api/v4/futures/usdt/orders/{id}", None, "size (incl. filled) / price"),
    StaticSurface(K::DeadMan, Rest, "POST", "https://fx-api.gateio.ws/api/v4/futures/usdt/countdown_cancel_all", None, ""),
    StaticSurface(K::PlaceSingle, Rest, "POST", "https://api.gateio.ws/api/v4/futures/usdt/orders", None, "general host; same 100 r/s UID bucket as fx-api"),
    StaticSurface(K::PlaceSingle, WsApi, "futures.order_place", "wss://fx-ws.gateio.ws/v4/ws/usdt", None, "ack:true frame precedes the result"),
    StaticSurface(K::PlaceBatch, WsApi, "futures.order_batch_place", "wss://fx-ws.gateio.ws/v4/ws/usdt", Some(10), "used by our Gate gateway"),
    StaticSurface(K::Cancel, WsApi, "futures.order_cancel", "wss://fx-ws.gateio.ws/v4/ws/usdt", None, ""),
    StaticSurface(K::CancelBatch, WsApi, "futures.order_cancel_ids", "wss://fx-ws.gateio.ws/v4/ws/usdt", Some(20), ""),
    StaticSurface(K::Amend, WsApi, "futures.order_amend", "wss://fx-ws.gateio.ws/v4/ws/usdt", None, ""),
];

#[rustfmt::skip]
const BITGET: &[StaticSurface] = &[
    StaticSurface(K::PlaceSingle, Rest, "POST", "https://api.bitget.com/api/v2/mix/order/place-order", None, ""),
    StaticSurface(K::PlaceBatch, Rest, "POST", "https://api.bitget.com/api/v2/mix/order/batch-place-order", None, ""),
    StaticSurface(K::Cancel, Rest, "POST", "https://api.bitget.com/api/v2/mix/order/cancel-order", None, ""),
    StaticSurface(K::CancelBatch, Rest, "POST", "https://api.bitget.com/api/v2/mix/order/batch-cancel-orders", None, ""),
    StaticSurface(K::CancelAll, Rest, "POST", "https://api.bitget.com/api/v2/mix/order/cancel-all-orders", None, ""),
    StaticSurface(K::Amend, Rest, "POST", "https://api.bitget.com/api/v2/mix/order/modify-order", None, ""),
    StaticSurface(K::PlaceSingle, WsApi, "trade", "wss://ws.bitget.com/v2/ws/private", None, "WS trading availability varies by account"),
];

#[rustfmt::skip]
const KUCOIN: &[StaticSurface] = &[
    StaticSurface(K::PlaceSingle, Rest, "POST", "https://api-futures.kucoin.com/api/v1/orders", None, ""),
    StaticSurface(K::PlaceBatch, Rest, "POST", "https://api-futures.kucoin.com/api/v1/orders/multi", None, ""),
    StaticSurface(K::Cancel, Rest, "DELETE", "https://api-futures.kucoin.com/api/v1/orders/{id}", None, ""),
    StaticSurface(K::CancelAll, Rest, "DELETE", "https://api-futures.kucoin.com/api/v1/orders", None, ""),
];

#[rustfmt::skip]
const MEXC: &[StaticSurface] = &[
    StaticSurface(K::PlaceSingle, Rest, "POST", "https://contract.mexc.com/api/v1/private/order/submit", None, "futures API order entry has been restricted for many accounts"),
    StaticSurface(K::PlaceBatch, Rest, "POST", "https://contract.mexc.com/api/v1/private/order/submit_batch", None, ""),
    StaticSurface(K::Cancel, Rest, "POST", "https://contract.mexc.com/api/v1/private/order/cancel", None, ""),
    StaticSurface(K::CancelAll, Rest, "POST", "https://contract.mexc.com/api/v1/private/order/cancel_all", None, ""),
];

#[rustfmt::skip]
const HTX: &[StaticSurface] = &[
    StaticSurface(K::PlaceSingle, Rest, "POST", "https://api.hbdm.com/linear-swap-api/v1/swap_cross_order", None, "cross margin"),
    StaticSurface(K::PlaceBatch, Rest, "POST", "https://api.hbdm.com/linear-swap-api/v1/swap_cross_batchorder", None, ""),
    StaticSurface(K::Cancel, Rest, "POST", "https://api.hbdm.com/linear-swap-api/v1/swap_cross_cancel", None, ""),
    StaticSurface(K::CancelAll, Rest, "POST", "https://api.hbdm.com/linear-swap-api/v1/swap_cross_cancelall", None, ""),
];

#[rustfmt::skip]
const KRAKEN: &[StaticSurface] = &[
    StaticSurface(K::PlaceSingle, Rest, "POST", "https://futures.kraken.com/derivatives/api/v3/sendorder", None, ""),
    StaticSurface(K::PlaceBatch, Rest, "POST", "https://futures.kraken.com/derivatives/api/v3/batchorder", None, "mixes place / cancel / edit"),
    StaticSurface(K::Cancel, Rest, "POST", "https://futures.kraken.com/derivatives/api/v3/cancelorder", None, ""),
    StaticSurface(K::CancelAll, Rest, "POST", "https://futures.kraken.com/derivatives/api/v3/cancelallorders", None, ""),
    StaticSurface(K::Amend, Rest, "POST", "https://futures.kraken.com/derivatives/api/v3/editorder", None, ""),
    StaticSurface(K::DeadMan, Rest, "POST", "https://futures.kraken.com/derivatives/api/v3/cancelallordersafter", None, ""),
];

#[rustfmt::skip]
const BINGX: &[StaticSurface] = &[
    StaticSurface(K::PlaceSingle, Rest, "POST", "https://open-api.bingx.com/openApi/swap/v2/trade/order", None, ""),
    StaticSurface(K::PlaceBatch, Rest, "POST", "https://open-api.bingx.com/openApi/swap/v2/trade/batchOrders", None, ""),
    StaticSurface(K::Cancel, Rest, "DELETE", "https://open-api.bingx.com/openApi/swap/v2/trade/order", None, ""),
    StaticSurface(K::CancelBatch, Rest, "DELETE", "https://open-api.bingx.com/openApi/swap/v2/trade/batchOrders", None, ""),
    StaticSurface(K::CancelAll, Rest, "DELETE", "https://open-api.bingx.com/openApi/swap/v2/trade/allOpenOrders", None, ""),
    StaticSurface(K::DeadMan, Rest, "POST", "https://open-api.bingx.com/openApi/swap/v2/trade/cancelAllAfter", None, ""),
];

#[rustfmt::skip]
const COINBASE: &[StaticSurface] = &[
    StaticSurface(K::PlaceSingle, Rest, "POST", "https://api.exchange.coinbase.com/orders", None, "no batch place"),
    StaticSurface(K::Cancel, Rest, "DELETE", "https://api.exchange.coinbase.com/orders/{id}", None, ""),
    StaticSurface(K::CancelAll, Rest, "DELETE", "https://api.exchange.coinbase.com/orders", None, ""),
];

#[rustfmt::skip]
const HYPERLIQUID: &[StaticSurface] = &[
    StaticSurface(K::PlaceBatch, Rest, "POST", "https://api-ui.hyperliquid.xyz/exchange", None, "one signed endpoint; `order` takes an orders array (single = batch of 1); IP weight 1 + floor(n/40) of 1200/min, address limit counts n"),
    StaticSurface(K::CancelBatch, Rest, "POST", "https://api-ui.hyperliquid.xyz/exchange", None, "`cancel` / `cancelByCloid` actions; no symbol-scoped cancel-all (list openOrders, cancel)"),
    StaticSurface(K::AmendBatch, Rest, "POST", "https://api-ui.hyperliquid.xyz/exchange", None, "`batchModify` action"),
    StaticSurface(K::DeadMan, Rest, "POST", "https://api-ui.hyperliquid.xyz/exchange", None, "`scheduleCancel` action (cancels every open order on the account)"),
    StaticSurface(K::PlaceBatch, Rest, "POST", "https://api.hyperliquid.xyz/exchange", None, "documented host; tail spikes to 118 ms from Tokyo (Squad 2)"),
    StaticSurface(K::PlaceBatch, WsApi, "post", "wss://api-ui.hyperliquid.xyz/ws", None, "same signed actions over WS `post`; at most 100 in flight"),
];

#[rustfmt::skip]
const LIGHTER: &[StaticSurface] = &[
    StaticSurface(K::PlaceSingle, Rest, "POST", "https://mainnet.zklighter.elliot.ai/api/v1/sendTx", None, "Standard tier: sendtx quota + intentional delay"),
    StaticSurface(K::PlaceBatch, Rest, "POST", "https://mainnet.zklighter.elliot.ai/api/v1/sendTxBatch", None, ""),
    StaticSurface(K::PlaceSingle, WsApi, "jsonapi/sendtx", "wss://mainnet.zklighter.elliot.ai/stream", None, ""),
    StaticSurface(K::PlaceBatch, WsApi, "jsonapi/sendtxbatch", "wss://mainnet.zklighter.elliot.ai/stream", None, ""),
];

#[rustfmt::skip]
const PARADEX: &[StaticSurface] = &[
    StaticSurface(K::PlaceSingle, Rest, "POST", "https://api.prod.paradex.trade/v1/orders", None, ""),
    StaticSurface(K::PlaceBatch, Rest, "POST", "https://api.prod.paradex.trade/v1/orders/batch", None, ""),
    StaticSurface(K::Cancel, Rest, "DELETE", "https://api.prod.paradex.trade/v1/orders/{id}", None, ""),
    StaticSurface(K::CancelAll, Rest, "DELETE", "https://api.prod.paradex.trade/v1/orders", None, ""),
    StaticSurface(K::Amend, Rest, "PUT", "https://api.prod.paradex.trade/v1/orders/{id}", None, ""),
];

#[rustfmt::skip]
const BACKPACK: &[StaticSurface] = &[
    StaticSurface(K::PlaceSingle, Rest, "POST", "https://api.backpack.exchange/api/v1/order", None, ""),
    StaticSurface(K::PlaceBatch, Rest, "POST", "https://api.backpack.exchange/api/v1/orders", None, ""),
    StaticSurface(K::Cancel, Rest, "DELETE", "https://api.backpack.exchange/api/v1/order", None, ""),
    StaticSurface(K::CancelAll, Rest, "DELETE", "https://api.backpack.exchange/api/v1/orders", None, ""),
];

#[rustfmt::skip]
const DERIBIT: &[StaticSurface] = &[
    StaticSurface(K::PlaceSingle, Rest, "GET", "https://www.deribit.com/api/v2/private/buy", None, "JSON-RPC over HTTP; sell is private/sell"),
    StaticSurface(K::Amend, Rest, "GET", "https://www.deribit.com/api/v2/private/edit", None, ""),
    StaticSurface(K::Cancel, Rest, "GET", "https://www.deribit.com/api/v2/private/cancel", None, ""),
    StaticSurface(K::CancelAll, Rest, "GET", "https://www.deribit.com/api/v2/private/cancel_all", None, ""),
    StaticSurface(K::PlaceSingle, WsApi, "private/buy", "wss://www.deribit.com/ws/api/v2", None, ""),
    StaticSurface(K::DeadMan, WsApi, "private/enable_cancel_on_disconnect", "wss://www.deribit.com/ws/api/v2", None, ""),
];

#[rustfmt::skip]
const AEVO: &[StaticSurface] = &[
    StaticSurface(K::PlaceSingle, Rest, "POST", "https://api.aevo.xyz/orders", None, "EIP-712 signed order; order id = payload hash"),
    StaticSurface(K::PlaceBatch, Rest, "POST", "https://api.aevo.xyz/batch-orders", None, "GTC limit only, one instrument/side/post_only/reduce_only per batch; reply is {success} only; no documented max"),
    StaticSurface(K::Amend, Rest, "POST", "https://api.aevo.xyz/orders/{id}", None, "edit creates a new order id"),
    StaticSurface(K::Cancel, Rest, "DELETE", "https://api.aevo.xyz/orders/{id}", None, ""),
    StaticSurface(K::CancelAll, Rest, "DELETE", "https://api.aevo.xyz/orders-all", None, "optional asset / instrument_type"),
    StaticSurface(K::DeadMan, Rest, "POST", "https://api.aevo.xyz/account/cancel-on-disconnect", None, "cancels only orders placed on the WS connection that closed"),
    StaticSurface(K::PlaceSingle, WsApi, "create_order", "wss://ws.aevo.xyz", None, "after the `auth` op"),
    StaticSurface(K::Amend, WsApi, "edit_order", "wss://ws.aevo.xyz", None, ""),
    StaticSurface(K::Cancel, WsApi, "cancel_order", "wss://ws.aevo.xyz", None, ""),
    StaticSurface(K::CancelAll, WsApi, "cancel_all_orders", "wss://ws.aevo.xyz", None, ""),
];

#[rustfmt::skip]
const EXTENDED: &[StaticSurface] = &[
    StaticSurface(K::PlaceSingle, Rest, "POST", "https://api.starknet.extended.exchange/api/v1/user/order", None, "Stark-signed order; rejects requests without a User-Agent (M-014)"),
    StaticSurface(K::Amend, Rest, "POST", "https://api.starknet.extended.exchange/api/v1/user/order", None, "edit = replace via cancelId: new id (prevOrderId kept); both orders cancelled if the replace fails in matching"),
    StaticSurface(K::Cancel, Rest, "DELETE", "https://api.starknet.extended.exchange/api/v1/user/order/{id}", None, "asynchronous; ?externalId= cancels by client id"),
    StaticSurface(K::CancelBatch, Rest, "POST", "https://api.starknet.extended.exchange/api/v1/user/order/massCancel", None, "orderIds / externalOrderIds / markets / cancelAll"),
    StaticSurface(K::CancelAll, Rest, "POST", "https://api.starknet.extended.exchange/api/v1/user/order/massCancel", None, "cancelAll=true or per market"),
    StaticSurface(K::DeadMan, Rest, "POST", "https://api.starknet.extended.exchange/api/v1/user/deadmanswitch?countdownTime=60", None, "countdownTime=0 disarms"),
];

#[rustfmt::skip]
const DYDX_V4: &[StaticSurface] = &[
    StaticSurface(K::PlaceSingle, Rest, "POST", "https://dydx-rest.publicnode.com/cosmos/tx/v1beta1/txs", None, "MsgPlaceOrder in a Cosmos tx (BROADCAST_MODE_SYNC); short-term orders are gossiped, stored only if filled"),
    StaticSurface(K::Cancel, Rest, "POST", "https://dydx-rest.publicnode.com/cosmos/tx/v1beta1/txs", None, "MsgCancelOrder"),
    StaticSurface(K::CancelBatch, Rest, "POST", "https://dydx-rest.publicnode.com/cosmos/tx/v1beta1/txs", Some(100), "MsgBatchCancel: short-term only, not atomic, rate-limit weight 2"),
    StaticSurface(K::Amend, Rest, "POST", "https://dydx-rest.publicnode.com/cosmos/tx/v1beta1/txs", None, "no native amend: resend the same short-term order id with a higher GoodTilBlock"),
    StaticSurface(K::PlaceSingle, Grpc, "cosmos.tx.v1beta1.Service/BroadcastTx", "https://oegs.dydx.trade:443", None, "official Order Entry Gateway Service"),
];

/// Documented execution surfaces for `venue`.
pub fn exec_spec(venue: VenueId) -> VenueExecSpec {
    let (ws_ping, surfaces, notes): (Option<WsPing>, &'static [StaticSurface], &'static str) =
        match venue {
            VenueId::BinanceFutures => (
                Some(WsPing {
                    url: "wss://ws-fapi.binance.com/ws-fapi/v1",
                    request: r#"{"id":"mmprobe-{n}","method":"time"}"#,
                    expect: r#""mmprobe-{n}""#,
                }),
                BINANCE_FUTURES,
                "fapi-mm.binance.com is the MM-program REST host; compare with `mm probe endpoints --venues binance-futures`",
            ),
            VenueId::BinanceSpot => (
                Some(WsPing {
                    url: "wss://ws-api.binance.com:443/ws-api/v3",
                    request: r#"{"id":"mmprobe-{n}","method":"ping"}"#,
                    expect: r#""mmprobe-{n}""#,
                }),
                BINANCE_SPOT,
                "",
            ),
            VenueId::BybitLinear => (
                Some(WsPing {
                    url: "wss://stream.bybit.com/v5/trade",
                    request: r#"{"op":"ping","req_id":"mmprobe-{n}"}"#,
                    expect: r#""mmprobe-{n}""#,
                }),
                BYBIT,
                "keyed REST orders reach the Singapore backend (~80 ms from Tokyo) even via api.bytick.com (Squad 2); linear limits 10 r/s per endpoint per UID, batches cost one unit per order",
            ),
            VenueId::OkxSwap => (
                Some(WsPing {
                    url: "wss://ws.okx.com/ws/v5/private",
                    request: "ping",
                    expect: "pong",
                }),
                OKX,
                "",
            ),
            VenueId::GateFutures => (
                Some(WsPing {
                    url: "wss://fx-ws.gateio.ws/v4/ws/usdt",
                    request: r#"{"time":{n},"channel":"futures.ping"}"#,
                    expect: "futures.pong",
                }),
                GATE,
                "place/batch/amend share 100 r/s per UID, cancels 200 r/s; pin fx-api.gateio.ws to the same-AZ gateway with --resolve fx-api.gateio.ws=52.69.217.12 (0.67 ms single and batch, Squad 2)",
            ),
            VenueId::BitgetFutures => (
                Some(WsPing {
                    url: "wss://ws.bitget.com/v2/ws/private",
                    request: "ping",
                    expect: "pong",
                }),
                BITGET,
                "",
            ),
            VenueId::KucoinFutures => (
                None,
                KUCOIN,
                "WS order entry requires a private bullet token; REST only here",
            ),
            VenueId::MexcFutures => (None, MEXC, ""),
            VenueId::HtxLinear => (
                None,
                HTX,
                "WS order entry not modeled; api.hbdm.vn is the AWS-routed domain",
            ),
            VenueId::KrakenFutures => (None, KRAKEN, ""),
            VenueId::BingxSwap => (None, BINGX, ""),
            VenueId::CoinbaseSpot => (None, COINBASE, "FIX order entry exists but is not probed"),
            VenueId::Hyperliquid => (
                Some(WsPing {
                    url: "wss://api-ui.hyperliquid.xyz/ws",
                    request: r#"{"method":"ping"}"#,
                    expect: "pong",
                }),
                HYPERLIQUID,
                "",
            ),
            VenueId::Lighter => (
                None,
                LIGHTER,
                "WS app ping not modeled; handshake only via `mm probe endpoints`",
            ),
            VenueId::DydxV4 => (
                None,
                DYDX_V4,
                "orders are Cosmos transactions broadcast to a full node (gRPC/REST), not an exchange gateway; choose a node near the proposers. Per-account block limits: GET /dydxprotocol/clob/block_rate (publicnode 2026-12: 4000 short-term places+cancels per 5 blocks, 50 stateful per 100 blocks)",
            ),
            VenueId::Paradex => (None, PARADEX, ""),
            VenueId::Backpack => (None, BACKPACK, ""),
            VenueId::Deribit => (
                Some(WsPing {
                    url: "wss://www.deribit.com/ws/api/v2",
                    request: r#"{"jsonrpc":"2.0","id":{n},"method":"public/test"}"#,
                    expect: r#""id":{n}"#,
                }),
                DERIBIT,
                "",
            ),
            VenueId::Aevo => (
                Some(WsPing {
                    url: "wss://ws.aevo.xyz",
                    request: r#"{"op":"ping"}"#,
                    expect: r#""success":true"#,
                }),
                AEVO,
                "rate limits are per account (per IP unauthenticated) with unpublished numbers; 429 carries X-RETRY-AFTER in ns; every WS op except ping is limited",
            ),
            VenueId::Extended => (
                None,
                EXTENDED,
                "no batch place and no WS order entry (WS is streams only); REST limit 1,000 req/min per IP (tiers 4k/8k/12k by request/volume); settlement moved Starknet -> Arc on 2026-10-22, API host unchanged",
            ),
            VenueId::UpbitSpot | VenueId::BithumbSpot | VenueId::SwissquoteEcn => (
                None,
                &[],
                "SIGNAL_ONLY reference feed: never an execution venue (AGENTS.md AU constraint)",
            ),
        };
    VenueExecSpec {
        venue,
        ws_ping,
        surfaces,
        notes,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PathVerdict {
    /// Non-404 response: the path is routed (auth/validation rejected it).
    Exists,
    /// `3xx`: the gateway sends the request elsewhere; says nothing about the path itself.
    Redirect,
    NotFound,
    MethodNotAllowed,
    Throttled,
    ServerError,
    /// 2xx without credentials: inspect the body.
    UnexpectedSuccess,
    /// No HTTP response (connect/TLS/timeout).
    NoResponse,
}

impl PathVerdict {
    pub fn from_status(status: u16) -> Self {
        match status {
            404 => Self::NotFound,
            405 => Self::MethodNotAllowed,
            418 | 429 => Self::Throttled,
            200..=299 => Self::UnexpectedSuccess,
            300..=399 => Self::Redirect,
            500..=599 => Self::ServerError,
            _ => Self::Exists,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct PathObservation {
    pub addr: Option<SocketAddr>,
    pub status: Option<u16>,
    pub verdict: PathVerdict,
    /// Time to first byte of the rejection.
    pub rtt: Option<NsSummary>,
    pub edge: Option<Edge>,
    pub rate_limits: Vec<RateLimitHeader>,
    pub body_snippet: String,
    pub failures: Vec<SampleFailure>,
}

/// Target for a surface URL, with the `{id}` order-id placeholder replaced by `0` (before URL
/// parsing, which would otherwise percent-encode the braces).
pub fn surface_target(url: &str) -> Result<Target, crate::target::TargetError> {
    Target::parse(&url.replace("{id}", "0"))
}

/// Sends `samples` unsigned requests (no API key, `{}` body for POST/PUT/PATCH) to `target`
/// pinned at `addr` over one keep-alive connection and records the rejection. Stops after
/// [`MAX_CONSECUTIVE_FAILURES`] failures in a row or the first throttle response.
pub async fn probe_path(
    ctx: &ProbeContext,
    method: &str,
    target: &Target,
    addr: SocketAddr,
    samples: u32,
) -> PathObservation {
    let mut obs = PathObservation {
        addr: Some(addr),
        status: None,
        verdict: PathVerdict::NoResponse,
        rtt: None,
        edge: None,
        rate_limits: Vec::new(),
        body_snippet: String::new(),
        failures: Vec::new(),
    };
    let socket = probe_socket_config(ctx.cfg.stage_timeout);
    let path = target.path_and_query.as_str();
    let host_header = target.host_header();
    let (body, headers): (&[u8], &[(&str, &str)]) = if matches!(method, "POST" | "PUT" | "PATCH") {
        (b"{}", &[("Content-Type", "application/json")])
    } else {
        (b"", &[])
    };
    let mut conn: Option<HttpConn<WsTransport>> = None;
    let mut rtts = Vec::new();
    let mut consecutive_failures = 0u32;
    for i in 0..samples.max(1) {
        if consecutive_failures >= MAX_CONSECUTIVE_FAILURES {
            break;
        }
        if conn.is_none() {
            match open_conn(target, addr, &socket, &ctx.tls, &ctx.clock).await {
                Ok(c) => conn = Some(HttpConn::new(c.stream)),
                Err(error) => {
                    obs.failures.push(SampleFailure {
                        sample: Some(i),
                        error,
                    });
                    consecutive_failures += 1;
                    continue;
                }
            }
        }
        let c = conn.as_mut().expect("ensured above");
        let req = HttpRequest {
            method,
            path,
            host_header: &host_header,
            extra_headers: headers,
            body,
        };
        match c
            .round_trip(
                &req,
                HttpLimits::default(),
                &ctx.clock,
                ctx.cfg.stage_timeout,
                Stage::HttpRequest,
            )
            .await
        {
            Ok((resp, timing)) => {
                consecutive_failures = 0;
                rtts.push(timing.ttfb_ns());
                let fp = fingerprint(&resp.headers);
                obs.status = Some(resp.status);
                obs.verdict = PathVerdict::from_status(resp.status);
                obs.edge = Some(fp.edge);
                obs.rate_limits = fp.rate_limits;
                obs.body_snippet = snippet(&resp.body, 200);
                if !resp.reusable {
                    conn = None;
                }
                if obs.verdict == PathVerdict::Throttled {
                    break;
                }
            }
            Err(error) => {
                obs.failures.push(SampleFailure {
                    sample: Some(i),
                    error,
                });
                consecutive_failures += 1;
                conn = None;
            }
        }
    }
    obs.rtt = NsSummary::from_samples(&rtts);
    obs
}

#[derive(Debug, Clone, Serialize)]
pub struct WsApiReport {
    pub url: String,
    pub addr: Option<SocketAddr>,
    /// TCP + TLS + WS upgrade.
    pub handshake_us: Option<f64>,
    /// Application request -> matching response.
    pub app_rtt: Option<NsSummary>,
    pub failures: Vec<SampleFailure>,
}

/// Bound on a WebSocket `Close` when abandoning or finishing a WS-API connection.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(1);

type WsSink = SplitSink<WsStream, Message>;
type WsRead = SplitStream<WsStream>;

/// Connects to a WS-API at `addr` and times `samples` sequential unauthenticated requests.
///
/// A failed or timed-out sample replaces the connection, so a late reply to one request can
/// never be matched to the next one. Stops after [`MAX_CONSECUTIVE_FAILURES`] in a row.
pub async fn ws_app_ping(
    ctx: &ProbeContext,
    ping: &WsPing,
    addr: SocketAddr,
    samples: u32,
) -> WsApiReport {
    let mut report = WsApiReport {
        url: ping.url.to_string(),
        addr: Some(addr),
        handshake_us: None,
        app_rtt: None,
        failures: Vec::new(),
    };
    let socket = probe_socket_config(ctx.cfg.stage_timeout);
    let mut conn: Option<(WsSink, WsRead)> = None;
    let mut rtts = Vec::new();
    let mut consecutive_failures = 0u32;
    for i in 0..samples.max(1) {
        if consecutive_failures >= MAX_CONSECUTIVE_FAILURES {
            break;
        }
        if conn.is_none() {
            let t0 = ctx.clock.now_mono_ns();
            match connect_ws_at(ping.url, addr, &socket, ctx.tls.clone()).await {
                Ok(ws) => {
                    report
                        .handshake_us
                        .get_or_insert(ctx.clock.now_mono_ns().saturating_sub(t0) as f64 / 1_000.0);
                    conn = Some(ws.split());
                }
                Err(e) => {
                    report.failures.push(SampleFailure {
                        sample: Some(i),
                        error: map_ws_connect_error(&e),
                    });
                    consecutive_failures += 1;
                    continue;
                }
            }
        }
        let (sink, stream) = conn.as_mut().expect("connected above");
        match ws_ping_once(ctx, ping, i, sink, stream).await {
            Ok(rtt_ns) => {
                consecutive_failures = 0;
                rtts.push(rtt_ns);
            }
            Err(error) => {
                report.failures.push(SampleFailure {
                    sample: Some(i),
                    error,
                });
                consecutive_failures += 1;
                if let Some((mut sink, _)) = conn.take() {
                    close_bounded(&mut sink).await;
                }
            }
        }
    }
    if let Some((mut sink, _)) = conn {
        close_bounded(&mut sink).await;
    }
    report.app_rtt = NsSummary::from_samples(&rtts);
    report
}

/// Sends sample `i` and waits for its reply, all within one `stage_timeout`.
async fn ws_ping_once(
    ctx: &ProbeContext,
    ping: &WsPing,
    i: u32,
    sink: &mut WsSink,
    stream: &mut WsRead,
) -> Result<u64, StageError> {
    let n = i.to_string();
    let request = ping.request.replace("{n}", &n);
    let expect = ping.expect.replace("{n}", &n);
    let budget = ctx.cfg.stage_timeout;
    let deadline = Instant::now() + budget;
    let timed_out = || StageError::timeout(Stage::WsAppPing, budget.as_millis());
    let reset = |detail: String| StageError::new(Stage::WsAppPing, FailureKind::Reset, detail);
    let sent = ctx.clock.now_mono_ns();
    match timeout_at(deadline, sink.send(Message::Text(request.into()))).await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => return Err(reset(format!("request send failed: {e}"))),
        Err(_) => return Err(timed_out()),
    }
    loop {
        match timeout_at(deadline, stream.next()).await {
            Err(_) => return Err(timed_out()),
            Ok(Some(Ok(Message::Text(t)))) if t.as_str().contains(&expect) => {
                return Ok(ctx.clock.now_mono_ns().saturating_sub(sent));
            }
            Ok(Some(Ok(Message::Ping(p)))) => {
                match timeout_at(deadline, sink.send(Message::Pong(p))).await {
                    Ok(Ok(())) => {}
                    Ok(Err(e)) => return Err(reset(format!("pong send failed: {e}"))),
                    Err(_) => return Err(timed_out()),
                }
            }
            Ok(Some(Ok(Message::Close(f)))) => return Err(reset(format!("closed: {f:?}"))),
            Ok(Some(Ok(_))) => {}
            Ok(Some(Err(e))) => return Err(reset(e.to_string())),
            Ok(None) => return Err(reset("stream ended".to_string())),
        }
    }
}

/// Best-effort `Close`; the connection is dropped either way.
async fn close_bounded(sink: &mut WsSink) {
    match timeout(CLOSE_TIMEOUT, sink.send(Message::Close(None))).await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => debug!(error = %e, "WS-API close not delivered"),
        Err(_) => debug!("WS-API close timed out"),
    }
}

/// First address of `target`'s host in the configured address family.
async fn resolve_first(ctx: &ProbeContext, target: &Target) -> Result<SocketAddr, StageError> {
    let res = resolve_all(
        &target.host,
        target.port,
        1,
        ctx.cfg.stage_timeout,
        ctx.cfg.family,
    )
    .await?;
    Ok(SocketAddr::new(res.ips[0], target.port))
}

#[derive(Debug, Clone, Serialize)]
pub struct SurfaceReport {
    #[serde(flatten)]
    pub surface: Surface,
    pub observed: Option<PathObservation>,
}

/// Single vs batch placement as observed by reject probes on the same venue.
#[derive(Debug, Clone, Serialize)]
pub struct SingleVsBatch {
    pub single_status: Option<u16>,
    pub batch_status: Option<u16>,
    pub single_min_us: Option<f64>,
    pub batch_min_us: Option<f64>,
    /// `batch - single`; positive means the batch path is answered later.
    pub batch_minus_single_us: Option<f64>,
    pub single_rate_limit_headers: Vec<String>,
    pub batch_rate_limit_headers: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct VenueExecReport {
    pub venue: VenueId,
    pub notes: String,
    pub rest_time: Option<EndpointReport>,
    /// Alternate REST hosts with a server-time endpoint (e.g. `fx-api.gateio.ws`,
    /// `api.bytick.com`), probed alongside `rest_time` so the faster host is visible.
    pub rest_time_alternates: Vec<EndpointReport>,
    pub ws_api: Option<WsApiReport>,
    /// Best REST warm TTFB p50 minus WS-API app RTT p50 (positive: WS is faster).
    pub rest_minus_ws_us: Option<f64>,
    pub surfaces: Vec<SurfaceReport>,
    pub single_vs_batch: Option<SingleVsBatch>,
    pub throttled: bool,
    /// Authenticated far-from-mid probe (`--auth-probe`); `None` when not requested.
    pub auth_probe: Option<crate::auth::AuthProbeReport>,
}

#[derive(Debug, Clone)]
pub struct ExecModelConfig {
    pub venues: Vec<VenueId>,
    pub reject_probes: bool,
    pub reject_samples: u32,
    /// Operator-supplied `(venue, method, url)` paths to probe in addition to the catalog.
    pub extra_paths: Vec<(VenueId, String, String)>,
}

/// Parses a `--paths` file: `VENUE METHOD URL` per line, `#` comments.
pub fn parse_paths_file(text: &str) -> Result<Vec<(VenueId, String, String)>, String> {
    let mut out = Vec::new();
    for (idx, raw) in text.lines().enumerate() {
        let line = raw.split('#').next().unwrap_or("").trim();
        if line.is_empty() {
            continue;
        }
        let parts: Vec<&str> = line.split_whitespace().collect();
        let [venue, method, url] = parts.as_slice() else {
            return Err(format!("line {}: expected 'VENUE METHOD URL'", idx + 1));
        };
        let venue: VenueId = venue
            .parse()
            .map_err(|e| format!("line {}: {e}", idx + 1))?;
        let method = method.to_ascii_uppercase();
        if !matches!(method.as_str(), "GET" | "POST" | "PUT" | "DELETE" | "PATCH") {
            return Err(format!("line {}: unsupported method '{method}'", idx + 1));
        }
        let target = Target::parse(url).map_err(|e| format!("line {}: {e}", idx + 1))?;
        if target.scheme.is_ws() {
            return Err(format!(
                "line {}: '{url}' is a WebSocket URL; reject probes are REST-only",
                idx + 1
            ));
        }
        out.push((venue, method, url.to_string()));
    }
    Ok(out)
}

/// Runs the exec model for every configured venue (venues sequentially, so reject probes
/// against one venue never overlap; IPs within the time probe still fan out).
pub async fn run_exec_model(ctx: Arc<ProbeContext>, cfg: &ExecModelConfig) -> Vec<VenueExecReport> {
    let mut out = Vec::with_capacity(cfg.venues.len());
    for &venue in &cfg.venues {
        out.push(model_venue(ctx.clone(), cfg, venue).await);
    }
    out
}

async fn model_venue(
    ctx: Arc<ProbeContext>,
    cfg: &ExecModelConfig,
    venue: VenueId,
) -> VenueExecReport {
    let spec = exec_spec(venue);
    let mut surfaces = spec.surfaces();
    for (v, method, url) in &cfg.extra_paths {
        if *v == venue {
            surfaces.push(Surface {
                kind: SurfaceKind::Custom,
                transport: Transport::Rest,
                method: method.clone(),
                url: url.clone(),
                max_batch: None,
                evidence: Evidence::Operator,
                note: String::new(),
            });
        }
    }

    // REST time endpoint on every IP: the primary host plus alternate hosts, concurrently.
    let timed: Vec<_> = builtin_candidates(&[venue])
        .into_iter()
        .filter(|c| c.time.is_some())
        .filter(|c| matches!(c.role, EndpointRole::Primary | EndpointRole::Alternate))
        .collect();
    let primary_url = timed
        .iter()
        .find(|c| c.role == EndpointRole::Primary)
        .map(|c| c.target.url.clone());
    let candidates: Vec<_> = timed
        .into_iter()
        .filter(|c| {
            c.role == EndpointRole::Alternate || Some(&c.target.url) == primary_url.as_ref()
        })
        .collect();
    let (mut rest_time, mut rest_time_alternates) = (None, Vec::new());
    if !candidates.is_empty() {
        for r in probe_endpoints(ctx.clone(), candidates).await {
            if Some(&r.url) == primary_url.as_ref() && rest_time.is_none() {
                rest_time = Some(r);
            } else {
                rest_time_alternates.push(r);
            }
        }
    }

    let ws_api = match &spec.ws_ping {
        Some(p) => {
            let addr = match Target::parse(p.url) {
                Ok(t) => resolve_first(&ctx, &t).await,
                Err(e) => Err(StageError::new(
                    Stage::WsUpgrade,
                    FailureKind::Protocol,
                    e.to_string(),
                )),
            };
            Some(match addr {
                Ok(addr) => ws_app_ping(&ctx, p, addr, ctx.cfg.samples).await,
                Err(error) => WsApiReport {
                    url: p.url.to_string(),
                    addr: None,
                    handshake_us: None,
                    app_rtt: None,
                    failures: vec![SampleFailure {
                        sample: None,
                        error,
                    }],
                },
            })
        }
        None => None,
    };
    let rest_minus_ws_us = match (
        rest_time
            .as_ref()
            .and_then(|r| r.best_ip())
            .and_then(|ip| ip.http_warm),
        ws_api.as_ref().and_then(|w| w.app_rtt),
    ) {
        (Some(rest), Some(ws)) => Some((rest.p50_ns as f64 - ws.p50_ns as f64) / 1_000.0),
        _ => None,
    };

    let mut reports: Vec<SurfaceReport> = surfaces
        .into_iter()
        .map(|surface| SurfaceReport {
            surface,
            observed: None,
        })
        .collect();
    let mut throttled = false;
    if cfg.reject_probes {
        let mut addr_cache: HashMap<(String, u16), Result<SocketAddr, StageError>> = HashMap::new();
        for r in reports
            .iter_mut()
            .filter(|r| r.surface.transport == Transport::Rest)
        {
            let target = match surface_target(&r.surface.url) {
                Ok(t) => t,
                Err(e) => {
                    warn!(venue = %venue, url = %r.surface.url, error = %e, "invalid surface URL");
                    continue;
                }
            };
            let key = (target.host.clone(), target.port);
            if !addr_cache.contains_key(&key) {
                let addr = resolve_first(&ctx, &target).await;
                addr_cache.insert(key.clone(), addr);
            }
            let addr = match &addr_cache[&key] {
                Ok(addr) => *addr,
                Err(error) => {
                    r.observed = Some(PathObservation {
                        addr: None,
                        status: None,
                        verdict: PathVerdict::NoResponse,
                        rtt: None,
                        edge: None,
                        rate_limits: Vec::new(),
                        body_snippet: String::new(),
                        failures: vec![SampleFailure {
                            sample: None,
                            error: error.clone(),
                        }],
                    });
                    continue;
                }
            };
            let obs = probe_path(&ctx, &r.surface.method, &target, addr, cfg.reject_samples).await;
            let hit_limit = obs.verdict == PathVerdict::Throttled;
            r.observed = Some(obs);
            if hit_limit {
                warn!(venue = %venue, url = %r.surface.url, "reject probe throttled; stopping probes for this venue");
                throttled = true;
                break;
            }
        }
    }

    let single_vs_batch = single_vs_batch(&reports);
    VenueExecReport {
        venue,
        notes: spec.notes.to_string(),
        rest_time,
        rest_time_alternates,
        ws_api,
        rest_minus_ws_us,
        surfaces: reports,
        single_vs_batch,
        throttled,
        auth_probe: None,
    }
}

fn single_vs_batch(reports: &[SurfaceReport]) -> Option<SingleVsBatch> {
    let find = |kind| {
        reports
            .iter()
            .find(|r| r.surface.kind == kind && r.surface.transport == Transport::Rest)
            .and_then(|r| r.observed.as_ref())
    };
    let (single, batch) = (
        find(SurfaceKind::PlaceSingle)?,
        find(SurfaceKind::PlaceBatch)?,
    );
    let min_us = |o: &PathObservation| o.rtt.map(|s| s.min_ns as f64 / 1_000.0);
    let names = |o: &PathObservation| {
        o.rate_limits
            .iter()
            .map(|h| h.name.clone())
            .collect::<Vec<_>>()
    };
    Some(SingleVsBatch {
        single_status: single.status,
        batch_status: batch.status,
        single_min_us: min_us(single),
        batch_min_us: min_us(batch),
        batch_minus_single_us: match (min_us(single), min_us(batch)) {
            (Some(s), Some(b)) => Some(b - s),
            _ => None,
        },
        single_rate_limit_headers: names(single),
        batch_rate_limit_headers: names(batch),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_venue_has_a_spec_and_valid_urls() {
        for &v in VenueId::all() {
            let spec = exec_spec(v);
            for s in spec.surfaces() {
                Target::parse(&s.url).unwrap_or_else(|e| panic!("{v}: {e}"));
            }
            if let Some(p) = spec.ws_ping {
                assert!(Target::parse(p.url).unwrap().scheme.is_ws());
            }
        }
    }

    #[test]
    fn verdicts_from_status() {
        assert_eq!(PathVerdict::from_status(401), PathVerdict::Exists);
        assert_eq!(PathVerdict::from_status(400), PathVerdict::Exists);
        assert_eq!(PathVerdict::from_status(404), PathVerdict::NotFound);
        assert_eq!(PathVerdict::from_status(405), PathVerdict::MethodNotAllowed);
        assert_eq!(PathVerdict::from_status(429), PathVerdict::Throttled);
        assert_eq!(PathVerdict::from_status(418), PathVerdict::Throttled);
        assert_eq!(PathVerdict::from_status(503), PathVerdict::ServerError);
        assert_eq!(PathVerdict::from_status(301), PathVerdict::Redirect);
        assert_eq!(PathVerdict::from_status(308), PathVerdict::Redirect);
        assert_eq!(
            PathVerdict::from_status(200),
            PathVerdict::UnexpectedSuccess
        );
    }

    #[test]
    fn paths_file_parsing() {
        let p = parse_paths_file(
            "# hidden\nbinance-futures post https://fapi.binance.com/fapi/v2/order\n",
        )
        .unwrap();
        assert_eq!(
            p,
            vec![(
                VenueId::BinanceFutures,
                "POST".into(),
                "https://fapi.binance.com/fapi/v2/order".into()
            )]
        );
        assert!(parse_paths_file("binance-futures FETCH https://x.com/\n").is_err());
        assert!(parse_paths_file("binance-futures GET wss://x.com/ws\n").is_err());
        assert_eq!(
            parse_paths_file("bybit-linear patch https://x.com/o\n").unwrap()[0].1,
            "PATCH"
        );
        assert!(parse_paths_file("https://x.com/\n").is_err());
    }
}
