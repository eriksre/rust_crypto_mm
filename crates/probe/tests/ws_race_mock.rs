//! `mm probe ws-race` end to end against two local WebSocket servers fed by one source.
//! Server B forwards every frame 30 ms after server A. Contenders connect IP-pinned under a
//! fake hostname and frames go through the production Binance futures parser.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use mm_core::SymbolRegistry;
use mm_ingest::venues::BinanceFuturesAdapter;
use mm_probe::race::{ContenderEndpoint, ContenderSpec, RaceConfig, run_race};
use tokio::net::TcpListener;
use tokio::sync::broadcast;
use tokio::time::{Instant, sleep_until};
use tokio_tungstenite::tungstenite::Message;

const FRAMES: u64 = 200;
const B_DELAY: Duration = Duration::from_millis(30);

fn book_ticker(u: u64) -> String {
    format!(
        r#"{{"stream":"btcusdt@bookTicker","data":{{"e":"bookTicker","u":{u},"s":"BTCUSDT","b":"97000.10","B":"1.500","a":"97000.20","A":"2.000","T":1733700000000,"E":1733700000001}}}}"#
    )
}

/// WS server that forwards source frames `delay` after they were emitted.
async fn spawn_ws(
    tx: broadcast::Sender<(Instant, String)>,
    delay: Duration,
    connected: Arc<AtomicUsize>,
) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((sock, _)) = listener.accept().await {
            let mut rx = tx.subscribe();
            let connected = connected.clone();
            tokio::spawn(async move {
                let Ok(ws) = tokio_tungstenite::accept_async(sock).await else {
                    return;
                };
                let (mut sink, mut stream) = ws.split();
                // Drain client frames (subscriptions, pongs) in the background.
                tokio::spawn(async move { while stream.next().await.is_some() {} });
                connected.fetch_add(1, Ordering::SeqCst);
                while let Ok((emitted, frame)) = rx.recv().await {
                    sleep_until(emitted + delay).await;
                    if sink.send(Message::Text(frame.into())).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    addr
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn race_attributes_winner_and_measures_lead() {
    let (tx, _) = broadcast::channel::<(Instant, String)>(4096);
    let connected = Arc::new(AtomicUsize::new(0));
    let a = spawn_ws(tx.clone(), Duration::ZERO, connected.clone()).await;
    let b = spawn_ws(tx.clone(), B_DELAY, connected.clone()).await;

    // Source: wait for both contenders, then emit one bookTicker every 2 ms.
    let source_tx = tx.clone();
    let source_connected = connected.clone();
    tokio::spawn(async move {
        while source_connected.load(Ordering::SeqCst) < 2 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        for u in 1..=FRAMES {
            let _ = source_tx.send((Instant::now(), book_ticker(u)));
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    });

    let url = "ws://race.mock/public/stream?streams=btcusdt@bookTicker".to_string();
    let specs = vec![
        ContenderSpec {
            label: "fast".into(),
            endpoint: ContenderEndpoint::Url { url: url.clone() },
            addr: Some(a),
        },
        ContenderSpec {
            label: "slow".into(),
            endpoint: ContenderEndpoint::Url { url },
            addr: Some(b),
        },
    ];
    let symbols = vec!["BTC-USDT".to_string()];
    let registry = Arc::new(SymbolRegistry::from_symbols(&symbols).unwrap());
    let report = run_race(
        Arc::new(BinanceFuturesAdapter),
        registry,
        specs,
        RaceConfig::new(symbols, Duration::from_millis(2500)),
        std::future::pending::<()>(),
    )
    .await
    .unwrap();

    assert_eq!(
        report.contested_keys, FRAMES,
        "every update delivered by both"
    );
    assert_eq!(report.uncontested_keys, 0);
    let fast = &report.contenders[0];
    let slow = &report.contenders[1];
    assert_eq!(fast.conn.frames, FRAMES);
    assert_eq!(slow.conn.frames, FRAMES);
    assert_eq!(fast.conn.parse_errors + slow.conn.parse_errors, 0);
    assert_eq!(fast.conn.channel_dropped + slow.conn.channel_dropped, 0);

    // The undelayed server wins (allow a couple of scheduler hiccups on a loaded machine).
    assert!(fast.race.win_rate.unwrap() >= 0.99, "{:?}", fast.race);
    assert_eq!(fast.race.wins + slow.race.wins, FRAMES);
    assert_eq!(report.leader, Some(0));

    // Lead tracks the injected 30 ms delay.
    let lead = fast.race.lead.unwrap();
    assert!(
        (20_000.0..=200_000.0).contains(&lead.p50_us),
        "lead p50 {} us",
        lead.p50_us
    );
    let lag = slow.race.lag.unwrap();
    assert!(
        (20_000.0..=200_000.0).contains(&lag.p50_us),
        "lag p50 {} us",
        lag.p50_us
    );
}
