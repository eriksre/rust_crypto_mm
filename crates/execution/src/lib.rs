use std::collections::{HashMap, VecDeque};

use async_trait::async_trait;
use mm_core::{
    CancelRequest, ClientOrderId, ExchangeOrderId, ExecutionGateway, ExecutionReport, GatewayError,
    MonotonicClock, OrderAck, OrderIntent, OrderStatus, Qty, SymbolId, VenueId,
};
use parking_lot::Mutex;

const MAX_PENDING_REPORTS: usize = 4096;

/// In-memory paper execution gateway implementing [`ExecutionGateway`].
/// Wave 3 adds `GateGateway` and `LighterGateway` alongside this (see `docs/legacy_protocol_notes.md`).
pub struct PaperGateway {
    clock: MonotonicClock,
    state: Mutex<PaperState>,
}

struct PaperState {
    next_exchange_id: u64,
    open_orders: HashMap<ClientOrderId, OrderIntent>,
    reports: VecDeque<ExecutionReport>,
}

impl PaperGateway {
    pub fn new(clock: MonotonicClock) -> Self {
        Self {
            clock,
            state: Mutex::new(PaperState {
                next_exchange_id: 1,
                open_orders: HashMap::new(),
                reports: VecDeque::with_capacity(256),
            }),
        }
    }

    pub fn open_order_count(&self) -> usize {
        self.state.lock().open_orders.len()
    }

    fn push_report(state: &mut PaperState, report: ExecutionReport) {
        if state.reports.len() >= MAX_PENDING_REPORTS {
            state.reports.pop_front();
        }
        state.reports.push_back(report);
    }
}

#[async_trait]
impl ExecutionGateway for PaperGateway {
    async fn submit(&self, intents: &[OrderIntent]) -> Result<Vec<OrderAck>, GatewayError> {
        let (mono_ns, wall_ns) = self.clock.now_pair();
        let mut guard = self.state.lock();
        let mut acks = Vec::with_capacity(intents.len());

        for intent in intents {
            if !intent.price.is_positive() || !intent.qty.is_positive() {
                return Err(GatewayError::InvalidRequest(format!(
                    "non-positive price/qty for order {}",
                    intent.client_order_id
                )));
            }
            let eid = ExchangeOrderId(format!("paper-{}", guard.next_exchange_id));
            guard.next_exchange_id += 1;
            guard
                .open_orders
                .insert(intent.client_order_id, intent.clone());

            Self::push_report(
                &mut guard,
                ExecutionReport {
                    client_order_id: intent.client_order_id,
                    exchange_order_id: Some(eid.clone()),
                    venue: intent.venue,
                    symbol: intent.symbol,
                    status: OrderStatus::New,
                    filled_qty: Qty::ZERO,
                    avg_fill_price: None,
                    fee_e8: 0,
                    reject_reason: None,
                    ts_wall_ns: wall_ns,
                },
            );

            acks.push(OrderAck {
                client_order_id: intent.client_order_id,
                exchange_order_id: Some(eid),
                ack_mono_ns: mono_ns,
            });
        }
        Ok(acks)
    }

    async fn cancel(&self, cancels: &[CancelRequest]) -> Result<(), GatewayError> {
        let (_, wall_ns) = self.clock.now_pair();
        let mut guard = self.state.lock();
        for req in cancels {
            if let Some(order) = guard.open_orders.remove(&req.client_order_id) {
                Self::push_report(
                    &mut guard,
                    ExecutionReport {
                        client_order_id: order.client_order_id,
                        exchange_order_id: None,
                        venue: order.venue,
                        symbol: order.symbol,
                        status: OrderStatus::Canceled,
                        filled_qty: Qty::ZERO,
                        avg_fill_price: None,
                        fee_e8: 0,
                        reject_reason: None,
                        ts_wall_ns: wall_ns,
                    },
                );
            }
        }
        Ok(())
    }

    async fn cancel_all(&self, venue: VenueId, symbol: SymbolId) -> Result<(), GatewayError> {
        let (_, wall_ns) = self.clock.now_pair();
        let mut guard = self.state.lock();
        let to_cancel: Vec<ClientOrderId> = guard
            .open_orders
            .iter()
            .filter(|(_, o)| o.venue == venue && o.symbol == symbol)
            .map(|(&id, _)| id)
            .collect();
        for id in to_cancel {
            if let Some(order) = guard.open_orders.remove(&id) {
                Self::push_report(
                    &mut guard,
                    ExecutionReport {
                        client_order_id: order.client_order_id,
                        exchange_order_id: None,
                        venue: order.venue,
                        symbol: order.symbol,
                        status: OrderStatus::Canceled,
                        filled_qty: Qty::ZERO,
                        avg_fill_price: None,
                        fee_e8: 0,
                        reject_reason: None,
                        ts_wall_ns: wall_ns,
                    },
                );
            }
        }
        Ok(())
    }

    async fn poll_reports(&self) -> Result<Vec<ExecutionReport>, GatewayError> {
        let mut guard = self.state.lock();
        Ok(guard.reports.drain(..).collect())
    }
}
