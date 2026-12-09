//! Bybit `orderbook.1` always yields complete, uncrossed BBOs: one-sided deltas carry the unchanged
//! side forward from the same connection's last top of book.

use mm_core::{EventTimings, MarketEvent, NormalizedEvent, SymbolRegistry, parse_fixed_e8};
use mm_ingest::venues::BybitLinearAdapter;
use mm_ingest::{DedupOutcome, PacketDeduplicator, ParseOutcome, VenueAdapter};

type Level<'a> = (&'a str, &'a str);

/// Field order `topic` → `data` takes the zero-copy fast path; `data` first forces the `serde`
/// fallback. Both must behave identically.
#[derive(Clone, Copy, Debug)]
enum Encoding {
    Fast,
    Fallback,
}

fn frame(enc: Encoding, kind: &str, seq: u64, bids: &[Level<'_>], asks: &[Level<'_>]) -> Vec<u8> {
    let side = |levels: &[Level<'_>]| {
        levels
            .iter()
            .map(|(p, q)| format!(r#"["{p}","{q}"]"#))
            .collect::<Vec<_>>()
            .join(",")
    };
    let data = format!(
        r#"{{"s":"BTCUSDT","b":[{}],"a":[{}],"u":{},"seq":{seq}}}"#,
        side(bids),
        side(asks),
        seq - 1_000
    );
    match enc {
        Encoding::Fast => format!(
            r#"{{"topic":"orderbook.1.BTCUSDT","ts":1796744680246,"type":"{kind}","data":{data},"cts":1796744680244}}"#
        ),
        Encoding::Fallback => format!(
            r#"{{"data":{data},"topic":"orderbook.1.BTCUSDT","type":"{kind}","ts":1796744680246,"cts":1796744680244}}"#
        ),
    }
    .into_bytes()
}

fn bbo(bid_px: &str, bid_qty: &str, ask_px: &str, ask_qty: &str) -> MarketEvent {
    let e8 = |s: &str| parse_fixed_e8(s.as_bytes()).unwrap();
    MarketEvent::Bbo {
        bid_px: e8(bid_px),
        bid_qty: e8(bid_qty),
        ask_px: e8(ask_px),
        ask_qty: e8(ask_qty),
    }
}

struct Conn<'a> {
    adapter: &'a BybitLinearAdapter,
    registry: &'a SymbolRegistry,
    conn_id: u8,
}

impl Conn<'_> {
    fn feed(&self, raw: &[u8]) -> (ParseOutcome, Vec<NormalizedEvent>) {
        let mut out = Vec::new();
        let timings = EventTimings::from_wire(1_000 + self.conn_id as u64, 2_000, self.conn_id);
        let outcome = self
            .adapter
            .parse_frame(raw, self.registry, timings, &mut out);
        (outcome, out)
    }

    /// Feeds `raw` and returns the single BBO it must produce.
    fn bbo(&self, raw: &[u8]) -> NormalizedEvent {
        let (outcome, mut out) = self.feed(raw);
        assert_eq!(
            outcome,
            ParseOutcome::Events(1),
            "{}",
            String::from_utf8_lossy(raw)
        );
        out.pop().unwrap()
    }

    /// Feeds `raw`, which must be withheld loudly (counted parse error, nothing emitted).
    fn withheld(&self, raw: &[u8]) -> String {
        let (outcome, out) = self.feed(raw);
        assert!(out.is_empty(), "withheld frame emitted {out:?}");
        match outcome {
            ParseOutcome::Error(reason) => reason,
            other => panic!("expected withheld error, got {other:?}"),
        }
    }
}

const ENCODINGS: [Encoding; 2] = [Encoding::Fast, Encoding::Fallback];

#[test]
fn one_sided_deltas_carry_the_unchanged_side_into_complete_bbos() {
    for enc in ENCODINGS {
        let registry = SymbolRegistry::with_defaults();
        let adapter = BybitLinearAdapter::default();
        let c = Conn {
            adapter: &adapter,
            registry: &registry,
            conn_id: 0,
        };

        let snap = c.bbo(&frame(
            enc,
            "snapshot",
            5_000,
            &[("46589.5", "2.236")],
            &[("46589.6", "0.241")],
        ));
        assert_eq!(
            snap.payload,
            bbo("46589.5", "2.236", "46589.6", "0.241"),
            "{enc:?}"
        );
        assert_eq!(snap.seq, 5_000);
        assert_eq!(snap.timings.exchange_ts_ns, 1_796_744_680_244_000_000);

        // Ask-only delta: bid carried forward.
        let ev = c.bbo(&frame(enc, "delta", 5_001, &[], &[("46589.7", "1.5")]));
        assert_eq!(
            ev.payload,
            bbo("46589.5", "2.236", "46589.7", "1.5"),
            "{enc:?}"
        );
        assert_eq!(ev.seq, 5_001);

        // Bid-only delta that also removes the old best: ask carried forward.
        let ev = c.bbo(&frame(
            enc,
            "delta",
            5_002,
            &[("46589.5", "0"), ("46589.6", "0.9")],
            &[],
        ));
        assert_eq!(
            ev.payload,
            bbo("46589.6", "0.9", "46589.7", "1.5"),
            "{enc:?}"
        );

        // A new snapshot replaces both sides.
        let ev = c.bbo(&frame(
            enc,
            "snapshot",
            5_003,
            &[("46590", "1")],
            &[("46591", "2")],
        ));
        assert_eq!(ev.payload, bbo("46590", "1", "46591", "2"), "{enc:?}");
    }
}

#[test]
fn deltas_are_withheld_until_both_sides_have_been_seen() {
    for enc in ENCODINGS {
        let registry = SymbolRegistry::with_defaults();
        let adapter = BybitLinearAdapter::default();
        let c = Conn {
            adapter: &adapter,
            registry: &registry,
            conn_id: 0,
        };

        let reason = c.withheld(&frame(enc, "delta", 7_000, &[], &[("46589.7", "1.5")]));
        assert!(reason.contains("bid side unknown"), "{enc:?}: {reason}");

        // A snapshot with an empty side cannot seed a BBO either.
        let reason = c.withheld(&frame(enc, "snapshot", 7_001, &[("46589.5", "1")], &[]));
        assert!(reason.contains("ask side unknown"), "{enc:?}: {reason}");

        // The delta that supplies the missing side completes the book.
        let ev = c.bbo(&frame(enc, "delta", 7_002, &[], &[("46589.7", "1.5")]));
        assert_eq!(ev.payload, bbo("46589.5", "1", "46589.7", "1.5"), "{enc:?}");

        // Removing the best level with no replacement leaves that side unknown again.
        let reason = c.withheld(&frame(enc, "delta", 7_003, &[("46589.5", "0")], &[]));
        assert!(reason.contains("bid side unknown"), "{enc:?}: {reason}");
    }
}

#[test]
fn a_carried_side_that_would_cross_is_dropped_instead_of_emitted() {
    for enc in ENCODINGS {
        let registry = SymbolRegistry::with_defaults();
        let adapter = BybitLinearAdapter::default();
        let c = Conn {
            adapter: &adapter,
            registry: &registry,
            conn_id: 0,
        };

        c.bbo(&frame(
            enc,
            "snapshot",
            9_000,
            &[("100", "1")],
            &[("101", "1")],
        ));
        // The bid moved through the cached ask: that ask is stale.
        let reason = c.withheld(&frame(enc, "delta", 9_001, &[("101.5", "2")], &[]));
        assert!(reason.contains("stale side: ask"), "{enc:?}: {reason}");
        // The stale ask stays dropped: more bid updates cannot resurrect it.
        let reason = c.withheld(&frame(enc, "delta", 9_002, &[("101.6", "3")], &[]));
        assert!(reason.contains("ask side unknown"), "{enc:?}: {reason}");
        // The fresh ask restores a valid book with the latest bid.
        let ev = c.bbo(&frame(enc, "delta", 9_003, &[], &[("101.7", "4")]));
        assert_eq!(ev.payload, bbo("101.6", "3", "101.7", "4"), "{enc:?}");
    }
}

#[test]
fn each_racing_connection_keeps_its_own_book_and_duplicates_still_dedup() {
    let registry = SymbolRegistry::with_defaults();
    let adapter = BybitLinearAdapter::default();
    let c0 = Conn {
        adapter: &adapter,
        registry: &registry,
        conn_id: 0,
    };
    let c1 = Conn {
        adapter: &adapter,
        registry: &registry,
        conn_id: 1,
    };

    let snapshot = frame(
        Encoding::Fast,
        "snapshot",
        11_000,
        &[("100", "1")],
        &[("101", "1")],
    );
    let delta = frame(Encoding::Fast, "delta", 11_001, &[], &[("100.5", "2")]);

    c0.bbo(&snapshot);
    // conn 0's snapshot must not seed conn 1.
    assert!(c1.withheld(&delta).contains("bid side unknown"));
    c1.bbo(&snapshot);

    let mut dedup = PacketDeduplicator::default();
    let first = c0.bbo(&delta);
    let second = c1.bbo(&delta);
    assert_eq!(first.payload, second.payload);
    assert_eq!(first.payload, bbo("100", "1", "100.5", "2"));
    assert_eq!(
        dedup.check_and_record(&first),
        DedupOutcome::Accept { seq_gap: None }
    );
    assert!(matches!(
        dedup.check_and_record(&second),
        DedupOutcome::Duplicate {
            winner_conn_id: 0,
            ..
        }
    ));
}

const SUBSCRIBE_ACK: &[u8] = br#"{"success":true,"ret_msg":"","conn_id":"d30fdpbboasp1pjbe7r0","req_id":"","op":"subscribe"}"#;

#[test]
fn a_reconnected_connection_never_completes_a_delta_with_the_previous_sessions_book() {
    for enc in ENCODINGS {
        let registry = SymbolRegistry::with_defaults();
        let adapter = BybitLinearAdapter::default();
        let c0 = Conn {
            adapter: &adapter,
            registry: &registry,
            conn_id: 0,
        };
        let c1 = Conn {
            adapter: &adapter,
            registry: &registry,
            conn_id: 1,
        };
        let snapshot = frame(enc, "snapshot", 13_000, &[("100", "1")], &[("101", "1")]);
        let ask_delta = frame(enc, "delta", 13_001, &[], &[("100.5", "2")]);
        c0.bbo(&snapshot);
        c1.bbo(&snapshot);

        // Conn 0's socket closes; its replacement on the same conn_id has seen no snapshot.
        adapter.on_disconnect(0);
        let reason = c0.withheld(&ask_delta);
        assert!(reason.contains("bid side unknown"), "{enc:?}: {reason}");

        // Conn 1 is a different socket and keeps its book.
        assert_eq!(
            c1.bbo(&ask_delta).payload,
            bbo("100", "1", "100.5", "2"),
            "{enc:?}"
        );

        // A subscription ack opens a new session on that connection too (for callers that
        // parse frames without the racer's disconnect hook).
        let (outcome, out) = c1.feed(SUBSCRIBE_ACK);
        assert_eq!((outcome, out.len()), (ParseOutcome::Control, 0), "{enc:?}");
        let reason = c1.withheld(&frame(enc, "delta", 13_002, &[], &[("100.6", "1")]));
        assert!(reason.contains("bid side unknown"), "{enc:?}: {reason}");
    }
}

#[test]
fn non_positive_prices_and_negative_sizes_are_rejected_without_touching_the_book() {
    for enc in ENCODINGS {
        let registry = SymbolRegistry::with_defaults();
        let adapter = BybitLinearAdapter::default();
        let c = Conn {
            adapter: &adapter,
            registry: &registry,
            conn_id: 0,
        };
        c.bbo(&frame(
            enc,
            "snapshot",
            15_000,
            &[("100", "1")],
            &[("101", "1")],
        ));

        let bad: [(&[Level<'_>], &[Level<'_>]); 5] = [
            (&[("0", "1")], &[]),
            (&[("-10", "1")], &[]),
            (&[], &[("101", "-1")]),
            (&[("100", "-1")], &[]),
            (&[("100.1", "1")], &[("0", "2")]),
        ];
        for (seq, (bids, asks)) in (15_001..).zip(bad) {
            for kind in ["delta", "snapshot"] {
                let reason = c.withheld(&frame(enc, kind, seq, bids, asks));
                assert!(
                    reason.contains("invalid bybit") && reason.contains("price > 0"),
                    "{enc:?} {kind} {bids:?} {asks:?}: {reason}"
                );
            }
        }

        // Nothing above changed the book: an ask-only delta still carries the original bid.
        let ev = c.bbo(&frame(enc, "delta", 15_100, &[], &[("101", "2")]));
        assert_eq!(ev.payload, bbo("100", "1", "101", "2"), "{enc:?}");
    }
}

#[test]
fn multi_level_deltas_take_the_best_level_and_apply_every_removal() {
    for enc in ENCODINGS {
        let registry = SymbolRegistry::with_defaults();
        let adapter = BybitLinearAdapter::default();
        let c = Conn {
            adapter: &adapter,
            registry: &registry,
            conn_id: 0,
        };
        c.bbo(&frame(
            enc,
            "snapshot",
            17_000,
            &[("100", "1")],
            &[("101", "1")],
        ));

        // Bid levels listed best-first: the highest price is the new best bid.
        let ev = c.bbo(&frame(
            enc,
            "delta",
            17_001,
            &[("100.5", "1"), ("100.2", "2")],
            &[],
        ));
        assert_eq!(ev.payload, bbo("100.5", "1", "101", "1"), "{enc:?}");

        // Ask levels listed best-first: the lowest price is the new best ask.
        let ev = c.bbo(&frame(
            enc,
            "delta",
            17_002,
            &[],
            &[("100.7", "4"), ("100.9", "3")],
        ));
        assert_eq!(ev.payload, bbo("100.5", "1", "100.7", "4"), "{enc:?}");

        // A snapshot listing several levels per side keeps the best of each.
        let ev = c.bbo(&frame(
            enc,
            "snapshot",
            17_003,
            &[("99", "5"), ("100.4", "6")],
            &[("100.8", "7"), ("100.6", "8")],
        ));
        assert_eq!(ev.payload, bbo("100.4", "6", "100.6", "8"), "{enc:?}");

        // The cached best bid is the second of two removed levels: it must not survive.
        let reason = c.withheld(&frame(
            enc,
            "delta",
            17_004,
            &[("99", "0"), ("100.4", "0")],
            &[],
        ));
        assert!(reason.contains("bid side unknown"), "{enc:?}: {reason}");
    }
}

#[test]
fn a_cross_blames_the_side_without_a_new_best_even_if_the_frame_removed_a_level_there() {
    for enc in ENCODINGS {
        let registry = SymbolRegistry::with_defaults();
        let adapter = BybitLinearAdapter::default();
        let c = Conn {
            adapter: &adapter,
            registry: &registry,
            conn_id: 0,
        };
        c.bbo(&frame(
            enc,
            "snapshot",
            19_000,
            &[("100", "1")],
            &[("101", "1")],
        ));

        // The bid list only removes an unrelated level; the new ask crosses the carried bid.
        let reason = c.withheld(&frame(
            enc,
            "delta",
            19_001,
            &[("98", "0")],
            &[("99.5", "2")],
        ));
        assert!(reason.contains("stale side: bid"), "{enc:?}: {reason}");
        // The fresh ask was kept, so a fresh bid completes the book.
        let ev = c.bbo(&frame(enc, "delta", 19_002, &[("99.4", "3")], &[]));
        assert_eq!(ev.payload, bbo("99.4", "3", "99.5", "2"), "{enc:?}");
    }
}
