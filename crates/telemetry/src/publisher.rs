//! Non-blocking telemetry shipping to the control plane.
//!
//! Producers (`mm ingest` / `mm record` / `mm shadow` loops) call [`TelemetryPublisher::try_publish`],
//! which validates the record and does a single `try_send` into a bounded channel: it never awaits,
//! never touches the network and never blocks. When the queue is full the record is dropped and
//! counted. A background Tokio task owns the receiver, coalesces records into Worker-sized batches,
//! and `POST`s them with an explicit timeout and bounded jittered retries.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use url::Url;

use crate::control_plane::{
    ApiToken, ControlPlaneConfigError, ControlPlaneEndpoint, MAX_ERROR_BODY_CHARS, PostError,
    RetryPolicy, build_http_client, post_json, truncate_chars,
};
use crate::schema::{TELEMETRY_MAX_BYTES, TelemetryBatch, TelemetryRecord};

#[derive(Debug, Clone)]
pub struct TelemetryConfig {
    pub endpoint: ControlPlaneEndpoint,
    pub token: ApiToken,
    /// Bounded queue capacity in records; overflow drops the new record and counts it.
    pub queue_capacity: usize,
    /// How long the sender waits for more records after the first one before sending a batch.
    pub linger: Duration,
    /// Per-request total timeout (connect + send + response).
    pub http_timeout: Duration,
    pub retry: RetryPolicy,
}

impl TelemetryConfig {
    pub const DEFAULT_QUEUE_CAPACITY: usize = 1024;
    pub const DEFAULT_LINGER: Duration = Duration::from_millis(250);
    pub const DEFAULT_HTTP_TIMEOUT: Duration = Duration::from_secs(5);
    pub const DEFAULT_RETRY: RetryPolicy = RetryPolicy {
        max_attempts: 3,
        initial_backoff: Duration::from_millis(500),
        max_backoff: Duration::from_secs(5),
    };

    pub fn new(endpoint: ControlPlaneEndpoint, token: ApiToken) -> Self {
        Self {
            endpoint,
            token,
            queue_capacity: Self::DEFAULT_QUEUE_CAPACITY,
            linger: Self::DEFAULT_LINGER,
            http_timeout: Self::DEFAULT_HTTP_TIMEOUT,
            retry: Self::DEFAULT_RETRY,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PublishError {
    #[error("telemetry queue full; record dropped")]
    QueueFull,
    #[error("telemetry publisher has stopped; record dropped")]
    Closed,
    #[error("invalid telemetry record (not queued): {0}")]
    Invalid(String),
}

#[derive(Debug, thiserror::Error)]
pub enum PublisherStartError {
    #[error("telemetry queue_capacity must be >= 1")]
    ZeroCapacity,
    #[error(transparent)]
    Config(#[from] ControlPlaneConfigError),
}

/// Point-in-time publisher counters. Every record handed to `try_publish` ends up in exactly one
/// of `rejected_invalid`, `dropped_queue_full`, `dropped_closed`, `sent_records` or `lost_records`
/// once the publisher has shut down.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct PublisherStats {
    pub enqueued: u64,
    pub dropped_queue_full: u64,
    pub dropped_closed: u64,
    pub rejected_invalid: u64,
    pub sent_records: u64,
    pub sent_batches: u64,
    pub failed_batches: u64,
    /// Records in batches that failed permanently, or still queued when a shutdown deadline hit.
    pub lost_records: u64,
    /// Extra HTTP attempts beyond the first, across all batches.
    pub retries: u64,
}

#[derive(Default)]
struct Counters {
    enqueued: AtomicU64,
    dropped_queue_full: AtomicU64,
    dropped_closed: AtomicU64,
    rejected_invalid: AtomicU64,
    sent_records: AtomicU64,
    sent_batches: AtomicU64,
    failed_batches: AtomicU64,
    lost_records: AtomicU64,
    retries: AtomicU64,
}

impl Counters {
    fn snapshot(&self) -> PublisherStats {
        let r = |c: &AtomicU64| c.load(Ordering::Relaxed);
        PublisherStats {
            enqueued: r(&self.enqueued),
            dropped_queue_full: r(&self.dropped_queue_full),
            dropped_closed: r(&self.dropped_closed),
            rejected_invalid: r(&self.rejected_invalid),
            sent_records: r(&self.sent_records),
            sent_batches: r(&self.sent_batches),
            failed_batches: r(&self.failed_batches),
            lost_records: r(&self.lost_records),
            retries: r(&self.retries),
        }
    }
}

fn bump(c: &AtomicU64, n: u64) {
    c.fetch_add(n, Ordering::Relaxed);
}

pub struct TelemetryPublisher {
    tx: mpsc::Sender<TelemetryRecord>,
    counters: Arc<Counters>,
    task: JoinHandle<()>,
}

impl TelemetryPublisher {
    /// Starts the background sender on the current Tokio runtime.
    pub fn spawn(cfg: TelemetryConfig) -> Result<Self, PublisherStartError> {
        if cfg.queue_capacity == 0 {
            return Err(PublisherStartError::ZeroCapacity);
        }
        cfg.retry.validate()?;
        let client = build_http_client(cfg.http_timeout)?;
        let (tx, rx) = mpsc::channel(cfg.queue_capacity);
        let counters = Arc::new(Counters::default());
        let sender = Sender {
            client,
            url: cfg.endpoint.telemetry_url(),
            token: cfg.token,
            retry: cfg.retry,
            linger: cfg.linger,
            counters: Arc::clone(&counters),
            reported_drops: 0,
        };
        let task = tokio::spawn(sender.run(rx));
        Ok(Self { tx, counters, task })
    }

    /// Validates and enqueues without blocking or awaiting. Failures are counted; the caller may
    /// ignore the error on hot paths because the counters (and the sender's periodic warnings)
    /// already account for it.
    pub fn try_publish(&self, record: impl Into<TelemetryRecord>) -> Result<(), PublishError> {
        let record = record.into();
        if let Err(reason) = record.validate() {
            bump(&self.counters.rejected_invalid, 1);
            return Err(PublishError::Invalid(reason));
        }
        match self.tx.try_send(record) {
            Ok(()) => {
                bump(&self.counters.enqueued, 1);
                Ok(())
            }
            Err(mpsc::error::TrySendError::Full(_)) => {
                bump(&self.counters.dropped_queue_full, 1);
                Err(PublishError::QueueFull)
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                bump(&self.counters.dropped_closed, 1);
                Err(PublishError::Closed)
            }
        }
    }

    pub fn stats(&self) -> PublisherStats {
        self.counters.snapshot()
    }

    /// Closes the queue, lets the sender flush what is queued, and waits at most `deadline`.
    /// Anything still unsent when the deadline hits is aborted and counted in `lost_records`.
    pub async fn shutdown(self, deadline: Duration) -> PublisherStats {
        let Self {
            tx,
            counters,
            mut task,
        } = self;
        drop(tx);
        match tokio::time::timeout(deadline, &mut task).await {
            Ok(Ok(())) => {}
            Ok(Err(join_err)) => {
                tracing::error!(error = %join_err, "telemetry sender task failed");
            }
            Err(_) => {
                tracing::warn!(
                    deadline_ms = deadline.as_millis() as u64,
                    "telemetry flush exceeded shutdown deadline; aborting sender"
                );
                task.abort();
                // Wait until the abort has landed: a `post` finishing on another worker thread
                // could otherwise still bump `sent_records` / `lost_records` after the tally.
                if let Err(join_err) = task.await
                    && !join_err.is_cancelled()
                {
                    tracing::error!(error = %join_err, "telemetry sender task failed");
                }
            }
        }
        // Whatever was enqueued but neither sent nor already counted lost did not make it out.
        let s = counters.snapshot();
        let unaccounted = s.enqueued.saturating_sub(s.sent_records + s.lost_records);
        bump(&counters.lost_records, unaccounted);
        counters.snapshot()
    }
}

/// `POST /api/telemetry` success body (`handlePostTelemetry` in `index.ts`).
#[derive(Deserialize)]
struct IngestResponse {
    ok: bool,
    ingested: IngestedCounts,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
struct IngestedCounts {
    snapshots: usize,
    markouts: usize,
    risk: usize,
}

/// A 2xx only counts as delivered when the Worker confirms every row of `batch`; anything else
/// (a proxy or login page answering 200, a misrouted URL) is a failed batch, not a retry.
fn check_ingested(
    batch: &TelemetryBatch,
    ok: crate::control_plane::PostSuccess,
) -> Result<u32, PostError> {
    let expected = IngestedCounts {
        snapshots: batch.snapshots.len(),
        markouts: batch.markouts.len(),
        risk: batch.risk.len(),
    };
    match serde_json::from_str::<IngestResponse>(&ok.body) {
        Ok(IngestResponse { ok: true, ingested }) if ingested == expected => Ok(ok.attempts),
        _ => Err(PostError::Rejected {
            op: "telemetry",
            status: ok.status,
            attempts: ok.attempts,
            body: format!(
                "unexpected success body (expected {{\"ok\":true,\"ingested\":{expected:?}}}): {}",
                truncate_chars(&ok.body, MAX_ERROR_BODY_CHARS)
            ),
        }),
    }
}

/// Background task state; sole owner of the receiver and the HTTP client.
struct Sender {
    client: reqwest::Client,
    url: Url,
    token: ApiToken,
    retry: RetryPolicy,
    linger: Duration,
    counters: Arc<Counters>,
    reported_drops: u64,
}

impl Sender {
    async fn run(mut self, mut rx: mpsc::Receiver<TelemetryRecord>) {
        let mut batch = TelemetryBatch::default();
        let mut closed = false;
        while !closed {
            let Some(first) = rx.recv().await else {
                break;
            };
            batch.push(first);
            let linger = tokio::time::sleep(self.linger);
            tokio::pin!(linger);
            while !batch.is_full() {
                tokio::select! {
                    biased;
                    next = rx.recv() => match next {
                        Some(record) => batch.push(record),
                        None => {
                            closed = true;
                            break;
                        }
                    },
                    () = &mut linger => break,
                }
            }
            self.send(std::mem::take(&mut batch)).await;
            self.report_drops();
        }
        self.report_drops();
    }

    /// Sends `batch`, halving it until each request body fits the Worker's byte limit. Every
    /// split leaves two non-empty halves, so this ends after at most `batch.len()` requests.
    async fn send(&self, batch: TelemetryBatch) {
        let mut pending = vec![batch];
        while let Some(batch) = pending.pop() {
            let body = serde_json::to_vec(&batch)
                .expect("telemetry records hold only strings, bools, integers and finite floats");
            if body.len() <= TELEMETRY_MAX_BYTES {
                self.post(&batch, body).await;
            } else if batch.len() > 1 {
                let (first, second) = batch.split_in_half();
                pending.push(second);
                pending.push(first);
            } else {
                // The Worker would only answer 413; keep the loss local and visible.
                bump(&self.counters.failed_batches, 1);
                bump(&self.counters.lost_records, 1);
                tracing::error!(
                    bytes = body.len(),
                    limit = TELEMETRY_MAX_BYTES,
                    "telemetry record exceeds the Worker body limit; dropped"
                );
            }
        }
    }

    async fn post(&self, batch: &TelemetryBatch, body: Vec<u8>) {
        let records = batch.len() as u64;
        let bytes = body.len();
        let result = post_json(
            &self.client,
            &self.url,
            &self.token,
            body,
            self.retry,
            "telemetry",
        )
        .await
        .and_then(|ok| check_ingested(batch, ok));
        match result {
            Ok(attempts) => {
                bump(&self.counters.sent_records, records);
                bump(&self.counters.sent_batches, 1);
                bump(&self.counters.retries, u64::from(attempts - 1));
                tracing::debug!(records, bytes, attempts, "telemetry batch accepted");
            }
            Err(err) => {
                bump(&self.counters.failed_batches, 1);
                bump(&self.counters.lost_records, records);
                bump(
                    &self.counters.retries,
                    u64::from(err.attempts().saturating_sub(1)),
                );
                // A Worker without its secret answers 503; that is retried as transient and its
                // body ("MM_API_TOKEN is not configured") is already carried in `err`.
                let hint = match &err {
                    PostError::Rejected { status: 401, .. } => {
                        " (check MM_API_TOKEN matches the Worker secret)"
                    }
                    _ => "",
                };
                tracing::error!(
                    records,
                    snapshots = batch.snapshots.len(),
                    markouts = batch.markouts.len(),
                    risk = batch.risk.len(),
                    error = %err,
                    "telemetry batch dropped{hint}"
                );
            }
        }
    }

    /// Queue-full drops are only counted on the hot path; they are surfaced here, off it.
    fn report_drops(&mut self) {
        let dropped = self.counters.dropped_queue_full.load(Ordering::Relaxed);
        if dropped > self.reported_drops {
            tracing::warn!(
                dropped_since_last_report = dropped - self.reported_drops,
                dropped_total = dropped,
                "telemetry queue full; records dropped"
            );
            self.reported_drops = dropped;
        }
    }
}
