//! End-to-end `MultiConnRacer` behavior against a local WebSocket server: book sequence gaps are
//! announced with `FeedStatus::SequenceGap` only on venues whose book `seq` is contiguous.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use mm_core::{
    BookLevel, EventTimings, FeedStatusKind, MarketEvent, MonotonicClock, NormalizedEvent, SCALE,
    Side, SymbolId, SymbolRegistry, VenueId,
};
use mm_ingest::{MultiConnRacer, ParseOutcome, RacerConfig, VenueAdapter};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message;

/// Test venue speaking `snap:<seq>`, `delta:<seq>`, and `bbo:<seq>` text frames.
struct ScriptedAdapter {
    url: String,
    book_seq_contiguous: bool,
}

impl VenueAdapter for ScriptedAdapter {
    fn venue_id(&self) -> VenueId {
        VenueId::KrakenFutures
    }

    fn ws_urls(&self, _symbols: &[String]) -> Vec<String> {
        vec![self.url.clone()]
    }

    fn subscribe_messages(&self, _symbols: &[String]) -> Vec<String> {
        vec!["sub".to_string()]
    }

    fn book_seq_contiguous(&self) -> bool {
        self.book_seq_contiguous
    }

    fn parse_frame(
        &self,
        bytes: &[u8],
        _registry: &SymbolRegistry,
        timings: EventTimings,
        out: &mut Vec<NormalizedEvent>,
    ) -> ParseOutcome {
        let text = std::str::from_utf8(bytes).expect("utf8 test frame");
        let Some((kind, seq)) = text.split_once(':') else {
            return ParseOutcome::Error(format!("bad test frame {text}"));
        };
        let seq: u64 = seq.parse().expect("numeric seq");
        let px = 100 * SCALE + seq as i64;
        let payload = match kind {
            "snap" => MarketEvent::BookSnapshot {
                bids: vec![BookLevel::new(px, SCALE)],
                asks: vec![BookLevel::new(px + SCALE, SCALE)],
            },
            "delta" => MarketEvent::BookDelta {
                side: Side::Bid,
                price: px,
                qty: SCALE,
                is_last_in_batch: true,
            },
            "bbo" => MarketEvent::Bbo {
                bid_px: px,
                bid_qty: SCALE,
                ask_px: px + SCALE,
                ask_qty: SCALE,
            },
            other => return ParseOutcome::Error(format!("unknown test frame kind {other}")),
        };
        out.push(NormalizedEvent {
            venue: VenueId::KrakenFutures,
            symbol: SymbolId(0),
            seq,
            timings,
            payload,
        });
        ParseOutcome::Events(1)
    }
}

fn single_conn_cfg() -> RacerConfig {
    RacerConfig {
        conns_per_venue: 1,
        shard_churn: None,
        ..RacerConfig::default()
    }
}

/// Serves `frames` to one client after its subscribe message, then idles until closed.
async fn serve_script(frames: Vec<&'static str>) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        let _ = ws.next().await; // subscribe
        for frame in frames {
            ws.send(Message::Text(frame.into())).await.unwrap();
        }
        while let Some(Ok(_)) = ws.next().await {}
    });
    (addr, srv)
}

/// Runs the scripted feed through a 1-socket racer and returns every non-connection event.
async fn race_script(book_seq_contiguous: bool, frames: Vec<&'static str>) -> Vec<MarketEvent> {
    let expected_market_events = frames.len();
    let (addr, srv) = serve_script(frames).await;
    let adapter: Arc<dyn VenueAdapter> = Arc::new(ScriptedAdapter {
        url: format!("ws://{addr}"),
        book_seq_contiguous,
    });
    let racer = MultiConnRacer::new(
        single_conn_cfg(),
        MonotonicClock::new(),
        Arc::new(SymbolRegistry::with_defaults()),
        vec!["BTC-USDT".to_string()],
        vec![adapter],
    )
    .unwrap();
    let (mut rx, handle) = racer.start();

    let mut got = Vec::new();
    let mut market_events = 0;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while market_events < expected_market_events {
        let ev = tokio::time::timeout_at(deadline, rx.recv())
            .await
            .expect("racer delivered the whole script in time")
            .expect("racer channel open");
        match ev.payload {
            MarketEvent::FeedStatus {
                status: FeedStatusKind::Connected | FeedStatusKind::Disconnected,
                ..
            } => {}
            MarketEvent::FeedStatus { .. } => {
                assert_eq!(ev.symbol, SymbolId(0), "gap status names the gapped symbol");
                got.push(ev.payload);
            }
            other => {
                market_events += 1;
                got.push(other);
            }
        }
    }
    handle.shutdown().await;
    srv.abort();
    got
}

fn kinds(events: &[MarketEvent]) -> Vec<String> {
    events
        .iter()
        .map(|e| match e {
            MarketEvent::BookSnapshot { .. } => "snap".to_string(),
            MarketEvent::BookDelta { price, .. } => format!("delta@{}", price - 100 * SCALE),
            MarketEvent::Bbo { .. } => "bbo".to_string(),
            MarketEvent::FeedStatus {
                status: FeedStatusKind::SequenceGap { expected, got },
                ..
            } => format!("gap {expected}->{got}"),
            other => format!("{other:?}"),
        })
        .collect()
}

#[tokio::test]
async fn a_skipped_book_delta_sequence_is_announced_before_the_delta_on_contiguous_venues() {
    let frames = vec![
        "snap:1", "delta:2", "delta:5", // 3 and 4 lost
        "snap:10", // a snapshot after a jump re-seeds the whole book: no announcement
        "delta:11", "bbo:20", "bbo:40", // BBO sequence jumps are normal
    ];
    let events = race_script(true, frames).await;
    assert_eq!(
        kinds(&events),
        vec![
            "snap", "delta@2", "gap 3->5", "delta@5", "snap", "delta@11", "bbo", "bbo"
        ]
    );
}

#[tokio::test]
async fn venues_whose_book_seq_legitimately_jumps_never_emit_sequence_gaps() {
    let frames = vec!["snap:1", "delta:2", "delta:5", "delta:900"];
    let events = race_script(false, frames).await;
    assert_eq!(
        kinds(&events),
        vec!["snap", "delta@2", "delta@5", "delta@900"]
    );
}
