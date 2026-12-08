use std::fmt;

use serde::{Deserialize, Serialize};

use crate::book::Side;
use crate::fixed::{Price, Qty};
use crate::symbol::SymbolId;
use crate::venue::VenueId;

/// Zero-alloc locally generated order identifier.
/// Gate adapters format as `"t-{id}"`; Lighter passes `id as i64`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Default, Serialize, Deserialize)]
#[repr(transparent)]
pub struct ClientOrderId(pub u64);

impl fmt::Display for ClientOrderId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ExchangeOrderId(pub String);

impl fmt::Display for ExchangeOrderId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TimeInForce {
    PostOnly = 0,
    Gtc = 1,
    Ioc = 2,
    Fok = 3,
}

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum OrderStatus {
    PendingNew = 0,
    New = 1,
    PartiallyFilled = 2,
    Filled = 3,
    Canceled = 4,
    Rejected = 5,
    Expired = 6,
}

impl OrderStatus {
    #[inline]
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Filled | Self::Canceled | Self::Rejected | Self::Expired)
    }
}

/// Strategy-emitted order intent checked by `RiskGuard` before submission to `ExecutionGateway`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderIntent {
    pub client_order_id: ClientOrderId,
    pub venue: VenueId,
    pub symbol: SymbolId,
    pub side: Side,
    pub price: Price,
    pub qty: Qty,
    pub tif: TimeInForce,
    pub reduce_only: bool,
    pub created_mono_ns: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CancelRequest {
    pub client_order_id: ClientOrderId,
    pub venue: VenueId,
    pub symbol: SymbolId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderAck {
    pub client_order_id: ClientOrderId,
    pub exchange_order_id: Option<ExchangeOrderId>,
    pub ack_mono_ns: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Fill {
    pub client_order_id: ClientOrderId,
    pub exchange_order_id: Option<ExchangeOrderId>,
    pub venue: VenueId,
    pub symbol: SymbolId,
    pub side: Side,
    pub price: Price,
    pub qty: Qty,
    /// Fee in quote-currency `1e-8` units (positive = fee paid, negative = maker rebate).
    pub fee_e8: i64,
    pub is_maker: bool,
    pub fill_wall_ns: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionReport {
    pub client_order_id: ClientOrderId,
    pub exchange_order_id: Option<ExchangeOrderId>,
    pub venue: VenueId,
    pub symbol: SymbolId,
    pub status: OrderStatus,
    pub filled_qty: Qty,
    pub avg_fill_price: Option<Price>,
    pub fee_e8: i64,
    pub reject_reason: Option<String>,
    pub ts_wall_ns: i64,
}
