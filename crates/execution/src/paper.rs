use std::collections::{HashMap, VecDeque};

use async_trait::async_trait;
use mm_core::{
    CancelRequest, ClientOrderId, ExchangeOrderId, ExecutionGateway, ExecutionReport, FeeSchedule,
    Fill, GatewayError, L2Book, MarketEvent, MonotonicClock, NormalizedEvent, OrderAck,
    OrderIntent, OrderStatus, Price, Qty, SCALE, Side, SymbolId, TimeInForce, VenueId,
};
use parking_lot::Mutex;
use tokio::sync::broadcast;

const MAX_PENDING_REPORTS: usize = 4096;
const MAX_PENDING_FILLS: usize = 4096;
const BROADCAST_CAP: usize = 1024;
const SCALE_I128: i128 = SCALE as i128;

#[derive(Debug, Clone, Copy, Default)]
struct TopOfBook {
    bid_px: i64,
    bid_qty: i64,
    ask_px: i64,
    ask_qty: i64,
}

impl TopOfBook {
    #[inline]
    fn has_bid(&self) -> bool {
        self.bid_px > 0 && self.bid_qty > 0
    }

    #[inline]
    fn has_ask(&self) -> bool {
        self.ask_px > 0 && self.ask_qty > 0
    }

    #[inline]
    fn crosses(&self, side: Side, price_e8: i64) -> bool {
        match side {
            Side::Bid => self.has_ask() && price_e8 >= self.ask_px,
            Side::Ask => self.has_bid() && price_e8 <= self.bid_px,
        }
    }

    #[inline]
    fn opposite_level(&self, side: Side) -> Option<(i64, i64)> {
        match side {
            Side::Bid if self.has_ask() => Some((self.ask_px, self.ask_qty)),
            Side::Ask if self.has_bid() => Some((self.bid_px, self.bid_qty)),
            _ => None,
        }
    }
}

#[derive(Debug, Clone)]
struct OpenPaperOrder {
    intent: OrderIntent,
    exchange_order_id: ExchangeOrderId,
    remaining_qty: i64,
    filled_qty: i64,
    cum_notional_raw: i128, // sum(fill_qty_e8 * fill_price_e8) for exact avg_fill_price
    cum_fee_e8: i64,
}

impl OpenPaperOrder {
    fn avg_fill_price(&self) -> Option<Price> {
        if self.filled_qty <= 0 {
            return None;
        }
        let avg = self.cum_notional_raw / (self.filled_qty as i128);
        Some(Price::from_raw(avg as i64))
    }

    fn apply_fill(&mut self, fill_qty: i64, fill_px: i64, fee_e8: i64) {
        self.remaining_qty = self.remaining_qty.saturating_sub(fill_qty);
        self.filled_qty = self.filled_qty.saturating_add(fill_qty);
        self.cum_notional_raw = self
            .cum_notional_raw
            .saturating_add((fill_qty as i128).saturating_mul(fill_px as i128));
        self.cum_fee_e8 = self.cum_fee_e8.saturating_add(fee_e8);
    }
}

/// Shadow-live / paper execution gateway implementing [`ExecutionGateway`].
///
/// Tracks live market state from [`NormalizedEvent`]s and enforces pessimistic fill simulation:
/// - `PostOnly` orders crossing live opposite top-of-book are immediately rejected.
/// - `Ioc` / `Fok` / crossing `Gtc` orders take liquidity at live opposite top-of-book with taker fees.
/// - Resting passive limit orders fill ONLY when a market trade strictly trades through the quote
///   (`trade_px < bid_px` or `trade_px > ask_px`) or live opposite top-of-book crosses the quote,
///   applying configurable per-venue [`FeeSchedule`] in exact integer fixed-point arithmetic.
pub struct PaperGateway {
    clock: MonotonicClock,
    state: Mutex<PaperState>,
    report_tx: broadcast::Sender<ExecutionReport>,
    fill_tx: broadcast::Sender<Fill>,
}

struct PaperState {
    next_exchange_id: u64,
    open_orders: HashMap<ClientOrderId, OpenPaperOrder>,
    order_sequence: Vec<ClientOrderId>,
    books: HashMap<(VenueId, SymbolId), L2Book>,
    bbo: HashMap<(VenueId, SymbolId), TopOfBook>,
    fee_overrides: HashMap<VenueId, FeeSchedule>,
    reports: VecDeque<ExecutionReport>,
    fills: VecDeque<Fill>,
}

impl PaperGateway {
    pub fn new(clock: MonotonicClock) -> Self {
        let (report_tx, _) = broadcast::channel(BROADCAST_CAP);
        let (fill_tx, _) = broadcast::channel(BROADCAST_CAP);
        Self {
            clock,
            state: Mutex::new(PaperState {
                next_exchange_id: 1,
                open_orders: HashMap::new(),
                order_sequence: Vec::new(),
                books: HashMap::new(),
                bbo: HashMap::new(),
                fee_overrides: HashMap::new(),
                reports: VecDeque::with_capacity(256),
                fills: VecDeque::with_capacity(256),
            }),
            report_tx,
            fill_tx,
        }
    }

    /// Builder helper to override a venue's maker/taker fee schedule.
    pub fn with_fee_schedule(self, venue: VenueId, fees: FeeSchedule) -> Self {
        self.set_fee_schedule(venue, fees);
        self
    }

    /// Updates the maker/taker fee schedule for `venue`.
    pub fn set_fee_schedule(&self, venue: VenueId, fees: FeeSchedule) {
        self.state.lock().fee_overrides.insert(venue, fees);
    }

    /// Returns the effective fee schedule for `venue` (override or venue default retail schedule).
    pub fn fee_schedule(&self, venue: VenueId) -> FeeSchedule {
        self.state
            .lock()
            .fee_overrides
            .get(&venue)
            .copied()
            .unwrap_or_else(|| venue.default_retail_fees())
    }

    /// Subscribes to live [`ExecutionReport`] stream emissions.
    pub fn subscribe_reports(&self) -> broadcast::Receiver<ExecutionReport> {
        self.report_tx.subscribe()
    }

    /// Subscribes to live [`Fill`] stream emissions.
    pub fn subscribe_fills(&self) -> broadcast::Receiver<Fill> {
        self.fill_tx.subscribe()
    }

    /// Drains all buffered simulated [`Fill`]s since the last call.
    pub fn poll_fills(&self) -> Vec<Fill> {
        self.state.lock().fills.drain(..).collect()
    }

    pub fn open_order_count(&self) -> usize {
        self.state.lock().open_orders.len()
    }

    /// Drives the shadow-live simulator with a live [`NormalizedEvent`] (BBO, book, or trade).
    /// Returns any fills triggered by this market update.
    pub fn on_market_event(&self, event: &NormalizedEvent) -> Vec<Fill> {
        let wall_ns = if event.timings.wire_recv_wall_ns > 0 {
            event.timings.wire_recv_wall_ns
        } else {
            self.clock.now_pair().1
        };
        let key = (event.venue, event.symbol);

        let mut guard = self.state.lock();
        let mut emitted_fills = Vec::new();
        let mut emitted_reports = Vec::new();

        match &event.payload {
            MarketEvent::Bbo {
                bid_px,
                bid_qty,
                ask_px,
                ask_qty,
            } => {
                let tob = TopOfBook {
                    bid_px: *bid_px,
                    bid_qty: *bid_qty,
                    ask_px: *ask_px,
                    ask_qty: *ask_qty,
                };
                guard.bbo.insert(key, tob);
                Self::match_resting_against_bbo(
                    &mut guard,
                    key,
                    tob,
                    wall_ns,
                    &mut emitted_fills,
                    &mut emitted_reports,
                );
            }
            MarketEvent::BookSnapshot { bids, asks } => {
                let book = guard.books.entry(key).or_default();
                book.apply_snapshot(bids, asks, event.seq);
                let tob = top_of_book_from_l2(book);
                guard.bbo.insert(key, tob);
                Self::match_resting_against_bbo(
                    &mut guard,
                    key,
                    tob,
                    wall_ns,
                    &mut emitted_fills,
                    &mut emitted_reports,
                );
            }
            MarketEvent::BookDelta {
                side, price, qty, ..
            } => {
                let book = guard.books.entry(key).or_default();
                book.apply_delta(*side, *price, *qty, event.seq);
                let tob = top_of_book_from_l2(book);
                guard.bbo.insert(key, tob);
                Self::match_resting_against_bbo(
                    &mut guard,
                    key,
                    tob,
                    wall_ns,
                    &mut emitted_fills,
                    &mut emitted_reports,
                );
            }
            MarketEvent::Trade { price, qty, .. } => {
                if *price > 0 && *qty > 0 {
                    Self::match_resting_against_trade(
                        &mut guard,
                        key,
                        *price,
                        *qty,
                        wall_ns,
                        &mut emitted_fills,
                        &mut emitted_reports,
                    );
                }
            }
            // Forced-order reports and reference state never fill paper orders: a liquidation's
            // price may be a bankruptcy price rather than a print, and the fill itself (where the
            // venue shows it) arrives on the trade stream.
            MarketEvent::MarkFunding { .. }
            | MarketEvent::FeedStatus { .. }
            | MarketEvent::Liquidation { .. }
            | MarketEvent::OpenInterest { .. }
            | MarketEvent::VolatilityIndex { .. } => {}
        }

        drop(guard);

        for report in emitted_reports {
            let _ = self.report_tx.send(report);
        }
        for fill in &emitted_fills {
            let _ = self.fill_tx.send(fill.clone());
        }

        emitted_fills
    }

    fn match_resting_against_bbo(
        state: &mut PaperState,
        key: (VenueId, SymbolId),
        tob: TopOfBook,
        wall_ns: i64,
        out_fills: &mut Vec<Fill>,
        out_reports: &mut Vec<ExecutionReport>,
    ) {
        let fees = fee_for(state, key.0);
        let order_ids: Vec<ClientOrderId> = state.order_sequence.clone();
        let mut completed = Vec::new();

        for cid in order_ids {
            let Some(order) = state.open_orders.get_mut(&cid) else {
                continue;
            };
            if (order.intent.venue, order.intent.symbol) != key {
                continue;
            }
            let crosses = match order.intent.side {
                Side::Bid => tob.has_ask() && tob.ask_px <= order.intent.price.raw(),
                Side::Ask => tob.has_bid() && tob.bid_px >= order.intent.price.raw(),
            };
            if !crosses {
                continue;
            }

            // Pessimistic maker fill at our resting limit price:
            // If market moved strictly through our price, full remaining fills; if touching exact
            // opposite level, fill bounded by live opposite top quantity.
            let fill_qty = match order.intent.side {
                Side::Bid if tob.ask_px < order.intent.price.raw() => order.remaining_qty,
                Side::Bid => order.remaining_qty.min(tob.ask_qty),
                Side::Ask if tob.bid_px > order.intent.price.raw() => order.remaining_qty,
                Side::Ask => order.remaining_qty.min(tob.bid_qty),
            };
            if fill_qty <= 0 {
                continue;
            }

            let fill_px = order.intent.price.raw();
            let fee_e8 = compute_fee_e8(fill_qty, fill_px, fees.maker_bps);
            order.apply_fill(fill_qty, fill_px, fee_e8);

            let status = if order.remaining_qty == 0 {
                completed.push(cid);
                OrderStatus::Filled
            } else {
                OrderStatus::PartiallyFilled
            };

            let fill = Fill {
                client_order_id: cid,
                exchange_order_id: Some(order.exchange_order_id.clone()),
                venue: order.intent.venue,
                symbol: order.intent.symbol,
                side: order.intent.side,
                price: Price::from_raw(fill_px),
                qty: Qty::from_raw(fill_qty),
                fee_e8,
                is_maker: true,
                fill_wall_ns: wall_ns,
            };
            let report = ExecutionReport {
                client_order_id: cid,
                exchange_order_id: Some(order.exchange_order_id.clone()),
                venue: order.intent.venue,
                symbol: order.intent.symbol,
                status,
                filled_qty: Qty::from_raw(order.filled_qty),
                avg_fill_price: order.avg_fill_price(),
                fee_e8: order.cum_fee_e8,
                reject_reason: None,
                ts_wall_ns: wall_ns,
            };
            out_fills.push(fill);
            out_reports.push(report);
        }

        for cid in completed {
            state.open_orders.remove(&cid);
            state.order_sequence.retain(|&id| id != cid);
        }
        for fill in out_fills.iter() {
            Self::push_fill(state, fill.clone());
        }
        for report in out_reports.iter() {
            Self::push_report(state, report.clone());
        }
    }

    fn match_resting_against_trade(
        state: &mut PaperState,
        key: (VenueId, SymbolId),
        trade_px: i64,
        trade_qty: i64,
        wall_ns: i64,
        out_fills: &mut Vec<Fill>,
        out_reports: &mut Vec<ExecutionReport>,
    ) {
        let fees = fee_for(state, key.0);
        let order_ids: Vec<ClientOrderId> = state.order_sequence.clone();
        let mut remaining_trade = trade_qty;
        let mut completed = Vec::new();

        for cid in order_ids {
            if remaining_trade <= 0 {
                break;
            }
            let Some(order) = state.open_orders.get_mut(&cid) else {
                continue;
            };
            if (order.intent.venue, order.intent.symbol) != key {
                continue;
            }
            // Pessimistic trade-through rule: passive limit fills ONLY when market trades
            // strictly through our quote (not merely at our price level).
            let traded_through = match order.intent.side {
                Side::Bid => trade_px < order.intent.price.raw(),
                Side::Ask => trade_px > order.intent.price.raw(),
            };
            if !traded_through {
                continue;
            }

            let fill_qty = order.remaining_qty.min(remaining_trade);
            if fill_qty <= 0 {
                continue;
            }
            remaining_trade -= fill_qty;

            let fill_px = order.intent.price.raw();
            let fee_e8 = compute_fee_e8(fill_qty, fill_px, fees.maker_bps);
            order.apply_fill(fill_qty, fill_px, fee_e8);

            let status = if order.remaining_qty == 0 {
                completed.push(cid);
                OrderStatus::Filled
            } else {
                OrderStatus::PartiallyFilled
            };

            let fill = Fill {
                client_order_id: cid,
                exchange_order_id: Some(order.exchange_order_id.clone()),
                venue: order.intent.venue,
                symbol: order.intent.symbol,
                side: order.intent.side,
                price: Price::from_raw(fill_px),
                qty: Qty::from_raw(fill_qty),
                fee_e8,
                is_maker: true,
                fill_wall_ns: wall_ns,
            };
            let report = ExecutionReport {
                client_order_id: cid,
                exchange_order_id: Some(order.exchange_order_id.clone()),
                venue: order.intent.venue,
                symbol: order.intent.symbol,
                status,
                filled_qty: Qty::from_raw(order.filled_qty),
                avg_fill_price: order.avg_fill_price(),
                fee_e8: order.cum_fee_e8,
                reject_reason: None,
                ts_wall_ns: wall_ns,
            };
            out_fills.push(fill);
            out_reports.push(report);
        }

        for cid in completed {
            state.open_orders.remove(&cid);
            state.order_sequence.retain(|&id| id != cid);
        }
        for fill in out_fills.iter() {
            Self::push_fill(state, fill.clone());
        }
        for report in out_reports.iter() {
            Self::push_report(state, report.clone());
        }
    }

    fn push_report(state: &mut PaperState, report: ExecutionReport) {
        if state.reports.len() >= MAX_PENDING_REPORTS {
            state.reports.pop_front();
        }
        state.reports.push_back(report);
    }

    fn push_fill(state: &mut PaperState, fill: Fill) {
        if state.fills.len() >= MAX_PENDING_FILLS {
            state.fills.pop_front();
        }
        state.fills.push_back(fill);
    }
}

#[async_trait]
impl ExecutionGateway for PaperGateway {
    async fn submit(&self, intents: &[OrderIntent]) -> Result<Vec<OrderAck>, GatewayError> {
        let (mono_ns, wall_ns) = self.clock.now_pair();
        let mut acks = Vec::with_capacity(intents.len());
        let mut emitted_reports = Vec::new();
        let mut emitted_fills = Vec::new();

        {
            let mut guard = self.state.lock();

            for intent in intents {
                if !intent.price.is_positive() || !intent.qty.is_positive() {
                    return Err(GatewayError::InvalidRequest(format!(
                        "non-positive price/qty for order {}",
                        intent.client_order_id
                    )));
                }
                if guard.open_orders.contains_key(&intent.client_order_id) {
                    return Err(GatewayError::Rejected(format!(
                        "duplicate open client_order_id {}",
                        intent.client_order_id
                    )));
                }
            }

            for intent in intents {
                let key = (intent.venue, intent.symbol);
                let tob = guard.bbo.get(&key).copied().unwrap_or_default();
                let fees = fee_for(&guard, intent.venue);
                let crosses = tob.crosses(intent.side, intent.price.raw());

                match intent.tif {
                    TimeInForce::PostOnly if crosses => {
                        let report = ExecutionReport {
                            client_order_id: intent.client_order_id,
                            exchange_order_id: None,
                            venue: intent.venue,
                            symbol: intent.symbol,
                            status: OrderStatus::Rejected,
                            filled_qty: Qty::ZERO,
                            avg_fill_price: None,
                            fee_e8: 0,
                            reject_reason: Some(
                                "ORDER_POST_ONLY_FAILED: order would cross live top-of-book"
                                    .to_string(),
                            ),
                            ts_wall_ns: wall_ns,
                        };
                        Self::push_report(&mut guard, report.clone());
                        emitted_reports.push(report);
                        acks.push(OrderAck {
                            client_order_id: intent.client_order_id,
                            exchange_order_id: None,
                            ack_mono_ns: mono_ns,
                        });
                    }
                    TimeInForce::Ioc => {
                        let eid = next_eid(&mut guard);
                        if crosses {
                            let (opp_px, opp_qty) = tob.opposite_level(intent.side).unwrap();
                            let fill_qty = intent.qty.raw().min(opp_qty);
                            let fee_e8 = compute_fee_e8(fill_qty, opp_px, fees.taker_bps);
                            let status = if fill_qty == intent.qty.raw() {
                                OrderStatus::Filled
                            } else {
                                OrderStatus::Expired
                            };
                            let fill = Fill {
                                client_order_id: intent.client_order_id,
                                exchange_order_id: Some(eid.clone()),
                                venue: intent.venue,
                                symbol: intent.symbol,
                                side: intent.side,
                                price: Price::from_raw(opp_px),
                                qty: Qty::from_raw(fill_qty),
                                fee_e8,
                                is_maker: false,
                                fill_wall_ns: wall_ns,
                            };
                            let report = ExecutionReport {
                                client_order_id: intent.client_order_id,
                                exchange_order_id: Some(eid.clone()),
                                venue: intent.venue,
                                symbol: intent.symbol,
                                status,
                                filled_qty: Qty::from_raw(fill_qty),
                                avg_fill_price: Some(Price::from_raw(opp_px)),
                                fee_e8,
                                reject_reason: None,
                                ts_wall_ns: wall_ns,
                            };
                            Self::push_fill(&mut guard, fill.clone());
                            Self::push_report(&mut guard, report.clone());
                            emitted_fills.push(fill);
                            emitted_reports.push(report);
                        } else {
                            let report = ExecutionReport {
                                client_order_id: intent.client_order_id,
                                exchange_order_id: Some(eid.clone()),
                                venue: intent.venue,
                                symbol: intent.symbol,
                                status: OrderStatus::Expired,
                                filled_qty: Qty::ZERO,
                                avg_fill_price: None,
                                fee_e8: 0,
                                reject_reason: None,
                                ts_wall_ns: wall_ns,
                            };
                            Self::push_report(&mut guard, report.clone());
                            emitted_reports.push(report);
                        }
                        acks.push(OrderAck {
                            client_order_id: intent.client_order_id,
                            exchange_order_id: Some(eid),
                            ack_mono_ns: mono_ns,
                        });
                    }
                    TimeInForce::Fok => {
                        let eid = next_eid(&mut guard);
                        if let Some((opp_px, opp_qty)) =
                            tob.opposite_level(intent.side).filter(|_| crosses)
                            && opp_qty >= intent.qty.raw()
                        {
                            let fill_qty = intent.qty.raw();
                            let fee_e8 = compute_fee_e8(fill_qty, opp_px, fees.taker_bps);
                            let fill = Fill {
                                client_order_id: intent.client_order_id,
                                exchange_order_id: Some(eid.clone()),
                                venue: intent.venue,
                                symbol: intent.symbol,
                                side: intent.side,
                                price: Price::from_raw(opp_px),
                                qty: Qty::from_raw(fill_qty),
                                fee_e8,
                                is_maker: false,
                                fill_wall_ns: wall_ns,
                            };
                            let report = ExecutionReport {
                                client_order_id: intent.client_order_id,
                                exchange_order_id: Some(eid.clone()),
                                venue: intent.venue,
                                symbol: intent.symbol,
                                status: OrderStatus::Filled,
                                filled_qty: Qty::from_raw(fill_qty),
                                avg_fill_price: Some(Price::from_raw(opp_px)),
                                fee_e8,
                                reject_reason: None,
                                ts_wall_ns: wall_ns,
                            };
                            Self::push_fill(&mut guard, fill.clone());
                            Self::push_report(&mut guard, report.clone());
                            emitted_fills.push(fill);
                            emitted_reports.push(report);
                        } else {
                            let report = ExecutionReport {
                                client_order_id: intent.client_order_id,
                                exchange_order_id: Some(eid.clone()),
                                venue: intent.venue,
                                symbol: intent.symbol,
                                status: OrderStatus::Expired,
                                filled_qty: Qty::ZERO,
                                avg_fill_price: None,
                                fee_e8: 0,
                                reject_reason: None,
                                ts_wall_ns: wall_ns,
                            };
                            Self::push_report(&mut guard, report.clone());
                            emitted_reports.push(report);
                        }
                        acks.push(OrderAck {
                            client_order_id: intent.client_order_id,
                            exchange_order_id: Some(eid),
                            ack_mono_ns: mono_ns,
                        });
                    }
                    TimeInForce::Gtc if crosses => {
                        let eid = next_eid(&mut guard);
                        let (opp_px, opp_qty) = tob.opposite_level(intent.side).unwrap();
                        let fill_qty = intent.qty.raw().min(opp_qty);
                        let fee_e8 = compute_fee_e8(fill_qty, opp_px, fees.taker_bps);

                        let mut order = OpenPaperOrder {
                            intent: intent.clone(),
                            exchange_order_id: eid.clone(),
                            remaining_qty: intent.qty.raw(),
                            filled_qty: 0,
                            cum_notional_raw: 0,
                            cum_fee_e8: 0,
                        };
                        order.apply_fill(fill_qty, opp_px, fee_e8);

                        let status = if order.remaining_qty == 0 {
                            OrderStatus::Filled
                        } else {
                            OrderStatus::PartiallyFilled
                        };

                        let fill = Fill {
                            client_order_id: intent.client_order_id,
                            exchange_order_id: Some(eid.clone()),
                            venue: intent.venue,
                            symbol: intent.symbol,
                            side: intent.side,
                            price: Price::from_raw(opp_px),
                            qty: Qty::from_raw(fill_qty),
                            fee_e8,
                            is_maker: false,
                            fill_wall_ns: wall_ns,
                        };
                        let report = ExecutionReport {
                            client_order_id: intent.client_order_id,
                            exchange_order_id: Some(eid.clone()),
                            venue: intent.venue,
                            symbol: intent.symbol,
                            status,
                            filled_qty: Qty::from_raw(order.filled_qty),
                            avg_fill_price: order.avg_fill_price(),
                            fee_e8: order.cum_fee_e8,
                            reject_reason: None,
                            ts_wall_ns: wall_ns,
                        };
                        if order.remaining_qty > 0 {
                            guard.open_orders.insert(intent.client_order_id, order);
                            guard.order_sequence.push(intent.client_order_id);
                        }
                        Self::push_fill(&mut guard, fill.clone());
                        Self::push_report(&mut guard, report.clone());
                        emitted_fills.push(fill);
                        emitted_reports.push(report);

                        acks.push(OrderAck {
                            client_order_id: intent.client_order_id,
                            exchange_order_id: Some(eid),
                            ack_mono_ns: mono_ns,
                        });
                    }
                    TimeInForce::PostOnly | TimeInForce::Gtc => {
                        let eid = next_eid(&mut guard);
                        let order = OpenPaperOrder {
                            intent: intent.clone(),
                            exchange_order_id: eid.clone(),
                            remaining_qty: intent.qty.raw(),
                            filled_qty: 0,
                            cum_notional_raw: 0,
                            cum_fee_e8: 0,
                        };
                        guard.open_orders.insert(intent.client_order_id, order);
                        guard.order_sequence.push(intent.client_order_id);

                        let report = ExecutionReport {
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
                        };
                        Self::push_report(&mut guard, report.clone());
                        emitted_reports.push(report);

                        acks.push(OrderAck {
                            client_order_id: intent.client_order_id,
                            exchange_order_id: Some(eid),
                            ack_mono_ns: mono_ns,
                        });
                    }
                }
            }
        }

        for report in emitted_reports {
            let _ = self.report_tx.send(report);
        }
        for fill in emitted_fills {
            let _ = self.fill_tx.send(fill);
        }

        Ok(acks)
    }

    async fn cancel(&self, cancels: &[CancelRequest]) -> Result<(), GatewayError> {
        let (_, wall_ns) = self.clock.now_pair();
        let mut emitted = Vec::new();
        {
            let mut guard = self.state.lock();
            for req in cancels {
                if let Some(order) = guard.open_orders.remove(&req.client_order_id) {
                    guard.order_sequence.retain(|&id| id != req.client_order_id);
                    let report = ExecutionReport {
                        client_order_id: order.intent.client_order_id,
                        exchange_order_id: Some(order.exchange_order_id.clone()),
                        venue: order.intent.venue,
                        symbol: order.intent.symbol,
                        status: OrderStatus::Canceled,
                        filled_qty: Qty::from_raw(order.filled_qty),
                        avg_fill_price: order.avg_fill_price(),
                        fee_e8: order.cum_fee_e8,
                        reject_reason: None,
                        ts_wall_ns: wall_ns,
                    };
                    Self::push_report(&mut guard, report.clone());
                    emitted.push(report);
                }
            }
        }
        for report in emitted {
            let _ = self.report_tx.send(report);
        }
        Ok(())
    }

    async fn cancel_all(&self, venue: VenueId, symbol: SymbolId) -> Result<(), GatewayError> {
        let (_, wall_ns) = self.clock.now_pair();
        let mut emitted = Vec::new();
        {
            let mut guard = self.state.lock();
            let to_cancel: Vec<ClientOrderId> = guard
                .order_sequence
                .iter()
                .copied()
                .filter(|id| {
                    guard
                        .open_orders
                        .get(id)
                        .is_some_and(|o| o.intent.venue == venue && o.intent.symbol == symbol)
                })
                .collect();

            for id in to_cancel {
                if let Some(order) = guard.open_orders.remove(&id) {
                    guard.order_sequence.retain(|&cid| cid != id);
                    let report = ExecutionReport {
                        client_order_id: order.intent.client_order_id,
                        exchange_order_id: Some(order.exchange_order_id.clone()),
                        venue: order.intent.venue,
                        symbol: order.intent.symbol,
                        status: OrderStatus::Canceled,
                        filled_qty: Qty::from_raw(order.filled_qty),
                        avg_fill_price: order.avg_fill_price(),
                        fee_e8: order.cum_fee_e8,
                        reject_reason: None,
                        ts_wall_ns: wall_ns,
                    };
                    Self::push_report(&mut guard, report.clone());
                    emitted.push(report);
                }
            }
        }
        for report in emitted {
            let _ = self.report_tx.send(report);
        }
        Ok(())
    }

    async fn poll_reports(&self) -> Result<Vec<ExecutionReport>, GatewayError> {
        let mut guard = self.state.lock();
        Ok(guard.reports.drain(..).collect())
    }
}

fn next_eid(state: &mut PaperState) -> ExchangeOrderId {
    let id = ExchangeOrderId(format!("paper-{}", state.next_exchange_id));
    state.next_exchange_id += 1;
    id
}

fn fee_for(state: &PaperState, venue: VenueId) -> FeeSchedule {
    state
        .fee_overrides
        .get(&venue)
        .copied()
        .unwrap_or_else(|| venue.default_retail_fees())
}

fn top_of_book_from_l2(book: &L2Book) -> TopOfBook {
    let (bid_px, bid_qty) = book.best_bid().map_or((0, 0), |l| (l.price, l.qty));
    let (ask_px, ask_qty) = book.best_ask().map_or((0, 0), |l| (l.price, l.qty));
    TopOfBook {
        bid_px,
        bid_qty,
        ask_px,
        ask_qty,
    }
}

/// Computes exact fixed-point fee in quote `1e-8` units from `(qty_e8, price_e8, fee_bps)`.
///
/// Converts `fee_bps` once at the schedule boundary into integer `1e-4 bps` units (`bps_e4`),
/// then computes `(notional_e8 * bps_e4) / 1e8` in exact `i128` arithmetic (half-away-from-zero).
pub fn compute_fee_e8(qty_e8: i64, price_e8: i64, fee_bps: f64) -> i64 {
    if !fee_bps.is_finite() || fee_bps == 0.0 || qty_e8 <= 0 || price_e8 <= 0 {
        return 0;
    }
    let bps_e4 = (fee_bps * 10_000.0).round() as i128;
    let notional_e8 = (qty_e8 as i128).saturating_mul(price_e8 as i128) / SCALE_I128;
    let num = notional_e8.saturating_mul(bps_e4);
    let rounded = if num >= 0 {
        (num.saturating_add(SCALE_I128 / 2)) / SCALE_I128
    } else {
        (num.saturating_sub(SCALE_I128 / 2)) / SCALE_I128
    };
    rounded.clamp(i64::MIN as i128, i64::MAX as i128) as i64
}
