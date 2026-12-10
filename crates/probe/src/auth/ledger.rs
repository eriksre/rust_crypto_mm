//! Every probe order the run has ever sent, so cleanup can find all of them.
//!
//! A client id is recorded *before* its request is written. If the reply never arrives the order
//! stays `Unknown` (it may be resting under an exchange id we never learned), and cleanup's
//! cancel-all plus open-orders check is what retires it.

use serde::Serialize;

use super::{CancelOutcome, OrderRef, PlaceOutcome};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum EntryState {
    /// Request about to be sent / in flight.
    Pending,
    /// Request sent, reply lost: the order may or may not rest.
    Unknown,
    Resting,
    /// Venue confirmed it is gone (cancelled, rejected, or no longer open).
    Closed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Entry {
    pub client_id: String,
    pub exchange_id: Option<String>,
    pub state: EntryState,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LedgerFull {
    pub capacity: usize,
}

/// Bounded record of probe orders.
#[derive(Debug)]
pub struct ProbeLedger {
    entries: Vec<Entry>,
    capacity: usize,
}

impl ProbeLedger {
    pub fn new(capacity: usize) -> Self {
        Self {
            entries: Vec::new(),
            capacity,
        }
    }

    /// Records `client_ids` as pending. Refuses (before anything is sent) when full.
    pub fn record_sent<'a>(
        &mut self,
        client_ids: impl IntoIterator<Item = &'a str>,
    ) -> Result<(), LedgerFull> {
        let ids: Vec<&str> = client_ids.into_iter().collect();
        if self.entries.len() + ids.len() > self.capacity {
            return Err(LedgerFull {
                capacity: self.capacity,
            });
        }
        self.entries.extend(ids.into_iter().map(|c| Entry {
            client_id: c.to_string(),
            exchange_id: None,
            state: EntryState::Pending,
        }));
        Ok(())
    }

    fn by_client(&mut self, client_id: &str) -> Option<&mut Entry> {
        self.entries
            .iter_mut()
            .rev()
            .find(|e| e.client_id == client_id)
    }

    fn by_exchange(&mut self, exchange_id: &str) -> Option<&mut Entry> {
        self.entries
            .iter_mut()
            .rev()
            .find(|e| e.exchange_id.as_deref() == Some(exchange_id))
    }

    pub fn on_place(&mut self, outcomes: &[PlaceOutcome]) {
        for o in outcomes {
            match o {
                PlaceOutcome::Resting {
                    client_id,
                    exchange_id,
                    ..
                }
                | PlaceOutcome::Filled {
                    client_id,
                    exchange_id,
                    ..
                } => {
                    if let Some(e) = self.by_client(client_id) {
                        e.exchange_id = Some(exchange_id.clone());
                        e.state = EntryState::Resting;
                    }
                }
                PlaceOutcome::Rejected { client_id, .. } => {
                    if let Some(e) = self.by_client(client_id) {
                        e.state = EntryState::Closed;
                    }
                }
            }
        }
        // A pending id the reply did not mention may still rest.
        for e in &mut self.entries {
            if e.state == EntryState::Pending {
                e.state = EntryState::Unknown;
            }
        }
    }

    /// The place request failed. Its orders may rest (the reply could have been lost).
    pub fn on_place_error(&mut self) {
        for e in &mut self.entries {
            if e.state == EntryState::Pending {
                e.state = EntryState::Unknown;
            }
        }
    }

    pub fn on_amend(&mut self, before: &str, after: &str) {
        if let Some(e) = self.by_exchange(before) {
            e.exchange_id = Some(after.to_string());
        }
    }

    pub fn on_cancel(&mut self, outcomes: &[CancelOutcome]) {
        for o in outcomes {
            if let CancelOutcome::Canceled { exchange_id }
            | CancelOutcome::NotOpen { exchange_id, .. } = o
                && let Some(e) = self.by_exchange(exchange_id)
            {
                e.state = EntryState::Closed;
            }
        }
    }

    /// After a verified-empty open-orders read: nothing of ours rests any more.
    pub fn close_all(&mut self) {
        for e in &mut self.entries {
            e.state = EntryState::Closed;
        }
    }

    /// Orders cleanup must deal with.
    pub fn open(&self) -> Vec<&Entry> {
        self.entries
            .iter()
            .filter(|e| e.state != EntryState::Closed)
            .collect()
    }

    /// Resting orders with a known exchange id, for per-order cancels.
    pub fn cancellable(&self) -> Vec<OrderRef> {
        self.entries
            .iter()
            .filter(|e| matches!(e.state, EntryState::Resting | EntryState::Unknown))
            .filter_map(|e| {
                e.exchange_id.as_ref().map(|x| OrderRef {
                    client_id: Some(e.client_id.clone()),
                    exchange_id: x.clone(),
                })
            })
            .collect()
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_are_tracked_before_the_reply_and_lost_replies_stay_open() {
        let mut l = ProbeLedger::new(10);
        l.record_sent(["a", "b"]).unwrap();
        l.on_place_error();
        assert_eq!(
            l.open().len(),
            2,
            "a lost reply leaves both orders possibly resting"
        );
        l.record_sent(["c", "d", "e"]).unwrap();
        l.on_place(&[
            PlaceOutcome::Resting {
                client_id: "c".into(),
                exchange_id: "9".into(),
                exchange_ts_ns: None,
            },
            PlaceOutcome::Rejected {
                client_id: "d".into(),
                reason: "x".into(),
            },
        ]);
        // e was not mentioned in the reply: unknown, still open.
        let open: Vec<_> = l.open().iter().map(|e| e.client_id.clone()).collect();
        assert_eq!(open, ["a", "b", "c", "e"]);
        assert_eq!(l.cancellable().len(), 1);
        l.on_cancel(&[CancelOutcome::Canceled {
            exchange_id: "9".into(),
        }]);
        assert_eq!(l.open().len(), 3);
        l.close_all();
        assert!(l.open().is_empty());
    }

    #[test]
    fn a_full_ledger_refuses_before_sending() {
        let mut l = ProbeLedger::new(2);
        l.record_sent(["a"]).unwrap();
        assert_eq!(l.record_sent(["b", "c"]), Err(LedgerFull { capacity: 2 }));
        assert_eq!(l.len(), 1);
    }

    #[test]
    fn a_failed_cancel_leaves_the_order_open() {
        let mut l = ProbeLedger::new(4);
        l.record_sent(["a"]).unwrap();
        l.on_place(&[PlaceOutcome::Resting {
            client_id: "a".into(),
            exchange_id: "1".into(),
            exchange_ts_ns: None,
        }]);
        l.on_cancel(&[CancelOutcome::Failed {
            exchange_id: "1".into(),
            reason: "busy".into(),
        }]);
        assert_eq!(l.open().len(), 1);
        l.on_amend("1", "2");
        assert_eq!(l.cancellable()[0].exchange_id, "2");
    }
}
