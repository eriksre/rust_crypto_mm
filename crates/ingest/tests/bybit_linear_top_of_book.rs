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
