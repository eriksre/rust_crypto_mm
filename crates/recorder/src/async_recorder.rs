use std::collections::VecDeque;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use mm_core::{EventTimings, NormalizedEvent, SinkError, SymbolRegistry, TickSink, VenueId};
use parking_lot::{Condvar, Mutex};
use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;

use crate::checkpoint::BookCheckpoints;
use crate::format::{
    ArchiveHeader, RecorderError, SEGMENT_EXTENSION, SEGMENT_TMP_EXTENSION, TickWriter, now_wall_ns,
};

const DRAIN_BATCH_SIZE: usize = 512;

/// A due rotation waits for in-flight delta batches to complete (a checkpoint taken mid-batch
/// would hand readers a half-applied venue update) for at most this long...
const ROTATION_DEFER_GRACE: Duration = Duration::from_millis(50);
/// ...or this many further events, whichever comes first. Batches normally complete within a
/// few events; one left open (e.g. its tail was dropped under backpressure) forces rotation.
const MAX_ROTATION_DEFER_EVENTS: u64 = 8_192;

/// Configuration for [`AsyncTickRecorder`].
#[derive(Debug, Clone)]
pub struct RecorderConfig {
    /// Directory where finalized `.mmtick.zst` segments are written.
    pub output_dir: PathBuf,
    /// Filename prefix for rotated segments (ASCII alphanumeric, `-`, or `_`).
    pub file_prefix: String,
    /// Bounded in-memory queue capacity between producers and the writer thread.
    pub channel_capacity: usize,
    /// Zstd compression level (`1..=22`, typically `1..=6` for live capture).
    pub zstd_level: i32,
    /// Rotate to a new segment once uncompressed bytes written reach this threshold.
    pub max_segment_uncompressed_bytes: u64,
    /// Rotate to a new segment once an open segment exceeds this wall duration.
    pub max_segment_duration: Duration,
    /// Minimum interval between rate-limited backpressure drop warning logs.
    pub drop_warn_interval: Duration,
    /// Call `File::sync_all()` before atomically renaming `.tmp` -> `.mmtick.zst`.
    pub fsync_on_finalize: bool,
    /// Open every rotated segment with reconstructed `BookSnapshot` checkpoints so it replays
    /// standalone (default `true`). Disable for captures that must hold exactly the events a
    /// consumer saw, such as `mm shadow --record-out`.
    pub write_checkpoints: bool,
}

impl RecorderConfig {
    pub fn new(output_dir: impl Into<PathBuf>) -> Self {
        Self {
            output_dir: output_dir.into(),
            file_prefix: "ticks".to_string(),
            channel_capacity: 65_536,
            zstd_level: 3,
            max_segment_uncompressed_bytes: 64 * 1024 * 1024,
            max_segment_duration: Duration::from_secs(300),
            drop_warn_interval: Duration::from_secs(5),
            fsync_on_finalize: true,
            write_checkpoints: true,
        }
    }

    fn validate(&self) -> Result<(), RecorderError> {
        if self.channel_capacity == 0 {
            return Err(RecorderError::InvalidConfig(
                "channel_capacity must be > 0".to_string(),
            ));
        }
        if self.max_segment_uncompressed_bytes == 0 {
            return Err(RecorderError::InvalidConfig(
                "max_segment_uncompressed_bytes must be > 0".to_string(),
            ));
        }
        if self.max_segment_duration.is_zero() {
            return Err(RecorderError::InvalidConfig(
                "max_segment_duration must be > 0".to_string(),
            ));
        }
        if self.file_prefix.is_empty()
            || !self
                .file_prefix
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        {
            return Err(RecorderError::InvalidConfig(format!(
                "invalid file_prefix '{}': must be non-empty ASCII alphanumeric, '-', or '_'",
                self.file_prefix
            )));
        }
        Ok(())
    }
}

/// Metadata for a single finalized `.mmtick.zst` segment.
///
/// A segment holds `checkpoint_events + events_written` frames: first the reconstructed
/// `BookSnapshot` checkpoints (declared in its header's `checkpoint_frames`), then the recorded
/// market events.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SegmentInfo {
    pub path: PathBuf,
    pub created_wall_ns: i64,
    /// Recorded market events (excludes checkpoints).
    pub events_written: u64,
    /// Reconstructed `BookSnapshot` checkpoints written at the start of the segment, one per
    /// seeded L2 book, so the segment replays standalone.
    #[serde(default)]
    pub checkpoint_events: u64,
    pub uncompressed_bytes: u64,
    pub compressed_bytes: u64,
}

/// Cumulative statistics returned when [`AsyncTickRecorder`] finishes.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecorderStats {
    /// Recorded market events (excludes checkpoints).
    pub events_written: u64,
    /// Reconstructed `BookSnapshot` checkpoints written at segment starts.
    #[serde(default)]
    pub checkpoint_events: u64,
    /// Rotations that could not wait for an in-flight delta batch to complete (its checkpoint
    /// carries the half-applied state actually recorded).
    #[serde(default)]
    pub forced_mid_batch_rotations: u64,
    pub dropped_events: u64,
    pub uncompressed_bytes: u64,
    pub compressed_bytes: u64,
    pub segments: Vec<SegmentInfo>,
}

struct QueueState {
    queue: VecDeque<NormalizedEvent>,
    closed: bool,
    failed: bool,
    flush_requested: bool,
}

struct SharedQueue {
    state: Mutex<QueueState>,
    not_empty: Condvar,
    capacity: usize,
    dropped_events: AtomicU64,
    events_written: AtomicU64,
    segments_finalized: AtomicU64,
    started_at: Instant,
    drop_warn_interval_ms: u64,
    last_drop_warn_ms: AtomicU64,
}

impl SharedQueue {
    fn new(capacity: usize, drop_warn_interval: Duration) -> Self {
        Self {
            state: Mutex::new(QueueState {
                queue: VecDeque::with_capacity(capacity.min(4096)),
                closed: false,
                failed: false,
                flush_requested: false,
            }),
            not_empty: Condvar::new(),
            capacity,
            dropped_events: AtomicU64::new(0),
            events_written: AtomicU64::new(0),
            segments_finalized: AtomicU64::new(0),
            started_at: Instant::now(),
            drop_warn_interval_ms: drop_warn_interval
                .as_millis()
                .min(u64::MAX as u128) as u64,
            last_drop_warn_ms: AtomicU64::new(u64::MAX),
        }
    }

    fn try_record(&self, event: NormalizedEvent) -> bool {
        let mut guard = self.state.lock();
        if guard.closed || guard.failed || guard.queue.len() >= self.capacity {
            let reason = if guard.failed {
                "worker_failed"
            } else if guard.closed {
                "recorder_closed"
            } else {
                "queue_full"
            };
            drop(guard);
            self.record_drop(reason);
            return false;
        }
        let was_empty = guard.queue.is_empty();
        guard.queue.push_back(event);
        drop(guard);
        if was_empty {
            self.not_empty.notify_one();
        }
        true
    }

    fn record_drop(&self, reason: &'static str) {
        let total_dropped = self.dropped_events.fetch_add(1, Ordering::Relaxed) + 1;
        let now_ms = self.started_at.elapsed().as_millis().min(u64::MAX as u128) as u64;
        let prev_ms = self.last_drop_warn_ms.load(Ordering::Relaxed);
        let should_warn = prev_ms == u64::MAX
            || now_ms.saturating_sub(prev_ms) >= self.drop_warn_interval_ms;
        if should_warn
            && self
                .last_drop_warn_ms
                .compare_exchange(prev_ms, now_ms, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
        {
            tracing::warn!(
                reason,
                dropped_events = total_dropped,
                channel_capacity = self.capacity,
                "AsyncTickRecorder dropped market event under backpressure"
            );
        }
    }

    fn request_flush(&self) {
        let mut guard = self.state.lock();
        if !guard.closed && !guard.failed {
            guard.flush_requested = true;
            drop(guard);
            self.not_empty.notify_one();
        }
    }

    fn close(&self) {
        let mut guard = self.state.lock();
        guard.closed = true;
        drop(guard);
        self.not_empty.notify_one();
    }

    fn is_failed(&self) -> bool {
        self.state.lock().failed
    }

    fn queue_len(&self) -> usize {
        self.state.lock().queue.len()
    }
}

/// Cheap clonable producer handle for submitting events into an [`AsyncTickRecorder`]
/// from multiple concurrent ingestion tasks without blocking.
#[derive(Clone)]
pub struct RecorderHandle {
    shared: Arc<SharedQueue>,
}

impl RecorderHandle {
    /// Non-blocking hot-path submit. Returns `true` if queued, or `false` if dropped
    /// because the bounded queue is full (or the recorder has closed/failed).
    #[inline]
    pub fn try_record(&self, event: NormalizedEvent) -> bool {
        self.shared.try_record(event)
    }

    /// Requests an asynchronous zstd stream flush on the writer thread.
    pub fn request_flush(&self) {
        self.shared.request_flush();
    }

    #[inline]
    pub fn dropped_events(&self) -> u64 {
        self.shared.dropped_events.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn events_written(&self) -> u64 {
        self.shared.events_written.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn segments_finalized(&self) -> u64 {
        self.shared.segments_finalized.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn queue_len(&self) -> usize {
        self.shared.queue_len()
    }
}

impl TickSink for RecorderHandle {
    fn write_event(&mut self, event: &NormalizedEvent) -> Result<(), SinkError> {
        if self.shared.is_failed() {
            return Err(SinkError::Io(std::io::Error::other(
                "AsyncTickRecorder background writer failed",
            )));
        }
        let _ = self.try_record(event.clone());
        Ok(())
    }

    fn flush(&mut self) -> Result<(), SinkError> {
        self.request_flush();
        Ok(())
    }
}

/// High-throughput non-blocking segmented binary tick recorder.
///
/// Market-data producers call [`Self::try_record`] (or use a cloned [`RecorderHandle`]) which
/// pushes onto a bounded queue in O(1) without ever touching disk or blocking Tokio workers.
/// A dedicated OS writer thread compresses batches into `.mmtick.zst.tmp` segments, rotates on
/// uncompressed byte size or duration thresholds, fsyncs, and atomically renames to `.mmtick.zst`.
///
/// Segments are self-contained (unless [`RecorderConfig::write_checkpoints`] is off): the writer
/// thread folds every recorded L2 event into a per `(venue, symbol)` `L2Book<10>` and opens each
/// new segment with one reconstructed `BookSnapshot` checkpoint per seeded book (see
/// [`SegmentInfo::checkpoint_events`]), so a reader starting at any segment reconstructs the same
/// books as one that replayed every earlier segment. Each segment header links the segment it
/// follows, so continuous readers skip those checkpoints.
pub struct AsyncTickRecorder {
    shared: Arc<SharedQueue>,
    done_rx: Option<oneshot::Receiver<Result<RecorderStats, RecorderError>>>,
    join_handle: Option<JoinHandle<()>>,
}

impl AsyncTickRecorder {
    /// Starts the background segmented writer thread for the given `symbols` table snapshot.
    pub fn start(cfg: RecorderConfig, symbols: Vec<String>) -> Result<Self, RecorderError> {
        cfg.validate()?;
        std::fs::create_dir_all(&cfg.output_dir)?;

        let shared = Arc::new(SharedQueue::new(
            cfg.channel_capacity,
            cfg.drop_warn_interval,
        ));
        let (done_tx, done_rx) = oneshot::channel();
        let worker_shared = Arc::clone(&shared);

        let join_handle = std::thread::Builder::new()
            .name("mm-tick-writer".to_string())
            .spawn(move || {
                let result = run_writer_loop(cfg, symbols, worker_shared);
                let _ = done_tx.send(result);
            })?;

        Ok(Self {
            shared,
            done_rx: Some(done_rx),
            join_handle: Some(join_handle),
        })
    }

    /// Convenience constructor that snapshots canonical symbol names from a [`SymbolRegistry`].
    pub fn from_registry(
        cfg: RecorderConfig,
        registry: &SymbolRegistry,
    ) -> Result<Self, RecorderError> {
        let symbols = registry
            .all_ids()
            .into_iter()
            .filter_map(|id| registry.name(id).map(ToString::to_string))
            .collect();
        Self::start(cfg, symbols)
    }

    /// Returns a clonable handle for concurrent producer tasks.
    pub fn handle(&self) -> RecorderHandle {
        RecorderHandle {
            shared: Arc::clone(&self.shared),
        }
    }

    /// Non-blocking hot-path submit. Returns `true` if enqueued, `false` if dropped due to
    /// backpressure (incrementing [`Self::dropped_events`]).
    #[inline]
    pub fn try_record(&self, event: NormalizedEvent) -> bool {
        self.shared.try_record(event)
    }

    /// Signals the writer thread to flush the active zstd encoder buffer.
    pub fn request_flush(&self) {
        self.shared.request_flush();
    }

    #[inline]
    pub fn dropped_events(&self) -> u64 {
        self.shared.dropped_events.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn events_written(&self) -> u64 {
        self.shared.events_written.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn segments_finalized(&self) -> u64 {
        self.shared.segments_finalized.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn queue_len(&self) -> usize {
        self.shared.queue_len()
    }

    /// Gracefully drains all buffered events, flushes and fsyncs the active zstd segment,
    /// atomically renames it to `.mmtick.zst`, and awaits writer thread completion without
    /// blocking Tokio worker threads.
    pub async fn finish(mut self) -> Result<RecorderStats, RecorderError> {
        self.shared.close();
        let rx = self
            .done_rx
            .take()
            .ok_or_else(|| RecorderError::WorkerFailed("recorder already finished".to_string()))?;
        let res = rx.await.map_err(|_| {
            RecorderError::WorkerFailed("writer thread terminated unexpectedly".to_string())
        })?;
        if let Some(jh) = self.join_handle.take() {
            let _ = tokio::task::spawn_blocking(move || jh.join()).await;
        }
        res
    }

    /// Blocking variant of [`Self::finish`] for synchronous callers.
    pub fn finish_blocking(mut self) -> Result<RecorderStats, RecorderError> {
        self.shared.close();
        let rx = self
            .done_rx
            .take()
            .ok_or_else(|| RecorderError::WorkerFailed("recorder already finished".to_string()))?;
        let res = rx.blocking_recv().map_err(|_| {
            RecorderError::WorkerFailed("writer thread terminated unexpectedly".to_string())
        })?;
        if let Some(jh) = self.join_handle.take() {
            let _ = jh.join();
        }
        res
    }
}

impl Drop for AsyncTickRecorder {
    fn drop(&mut self) {
        if self.join_handle.is_some() {
            self.shared.close();
        }
    }
}

impl TickSink for AsyncTickRecorder {
    fn write_event(&mut self, event: &NormalizedEvent) -> Result<(), SinkError> {
        if self.shared.is_failed() {
            return Err(SinkError::Io(std::io::Error::other(
                "AsyncTickRecorder background writer failed",
            )));
        }
        let _ = self.try_record(event.clone());
        Ok(())
    }

    fn flush(&mut self) -> Result<(), SinkError> {
        self.request_flush();
        Ok(())
    }
}

struct ActiveSegment {
    writer: TickWriter,
    tmp_path: PathBuf,
    final_path: PathBuf,
    created_wall_ns: i64,
    opened_at: Instant,
    checkpoint_events: u64,
    /// When a due rotation first waited for an in-flight delta batch.
    deferred_since: Option<Instant>,
    /// Events written while a due rotation waited.
    deferred_events: u64,
}

impl ActiveSegment {
    fn rotation_due(&self, cfg: &RecorderConfig) -> bool {
        self.writer.uncompressed_bytes_written() >= cfg.max_segment_uncompressed_bytes
            || self.opened_at.elapsed() >= cfg.max_segment_duration
    }

    /// The waiting rotation has exhausted its grace (time or events) and must happen now.
    fn deferral_exhausted(&self) -> bool {
        self.deferred_events >= MAX_ROTATION_DEFER_EVENTS
            || self
                .deferred_since
                .is_some_and(|t| t.elapsed() >= ROTATION_DEFER_GRACE)
    }

    /// When the idle writer must wake to rotate this segment.
    fn wake_at(&self, cfg: &RecorderConfig) -> Instant {
        let rotate_at = self.opened_at + cfg.max_segment_duration;
        match self.deferred_since {
            Some(t) => rotate_at.max(t + ROTATION_DEFER_GRACE),
            None => rotate_at,
        }
    }
}

/// Rotates now unless a delta batch is in flight and the rotation may still wait for it (only
/// relevant when checkpoints are written). Returns `true` when the caller must finalize the
/// segment.
fn rotate_now(
    seg: &mut ActiveSegment,
    books: Option<&BookCheckpoints>,
    stats: &mut RecorderStats,
) -> bool {
    let Some(books) = books.filter(|b| b.has_open_batch()) else {
        return true;
    };
    if seg.deferral_exhausted() {
        stats.forced_mid_batch_rotations += 1;
        tracing::warn!(
            deferred_events = seg.deferred_events,
            open_batches = ?books.open_batch_books(),
            "rotating segment while delta batches are still open; their checkpoints carry the half-applied recorded state"
        );
        return true;
    }
    seg.deferred_since.get_or_insert_with(Instant::now);
    false
}

/// Opens the segment that will hold `opening` as its first recorded event, after
/// `follows_created_wall_ns` (the previous segment of this run, if any).
fn open_next_segment(
    cfg: &RecorderConfig,
    symbols: &[String],
    segment_seq: &mut u64,
    books: Option<&BookCheckpoints>,
    follows_created_wall_ns: Option<i64>,
    opening: &EventTimings,
) -> Result<ActiveSegment, RecorderError> {
    let created_wall_ns = now_wall_ns();
    // Ensure we never collide with or overwrite an existing finalized or in-progress segment.
    let (tmp_path, final_path) = loop {
        let seq = *segment_seq;
        *segment_seq = segment_seq.wrapping_add(1);
        let stem = format!("{}_{:020}_{:06}", cfg.file_prefix, created_wall_ns.max(0), seq);
        let final_path = cfg.output_dir.join(format!("{stem}{SEGMENT_EXTENSION}"));
        let tmp_path = cfg.output_dir.join(format!("{stem}{SEGMENT_TMP_EXTENSION}"));
        if !final_path.exists() && !tmp_path.exists() {
            break (tmp_path, final_path);
        }
    };

    let checkpoints = books
        .map(|b| b.checkpoint_events(opening))
        .unwrap_or_default();
    let mut header = ArchiveHeader::new(created_wall_ns, symbols.to_vec());
    header.checkpoint_frames = checkpoints.len() as u64;
    header.follows_segment_created_wall_ns = follows_created_wall_ns;
    let mut writer = TickWriter::create(&tmp_path, &header, cfg.zstd_level)?;
    for checkpoint in &checkpoints {
        writer.write_event(checkpoint).map_err(sink_to_recorder_error)?;
    }
    Ok(ActiveSegment {
        writer,
        tmp_path,
        final_path,
        created_wall_ns,
        opened_at: Instant::now(),
        checkpoint_events: checkpoints.len() as u64,
        deferred_since: None,
        deferred_events: 0,
    })
}

fn sink_to_recorder_error(err: SinkError) -> RecorderError {
    match err {
        SinkError::Io(io_err) => RecorderError::Io(io_err),
        SinkError::Encode(msg) => RecorderError::Codec(msg),
    }
}

fn finalize_segment(
    seg: ActiveSegment,
    fsync: bool,
    output_dir: &Path,
) -> Result<SegmentInfo, RecorderError> {
    let checkpoint_events = seg.checkpoint_events;
    let finish_stats = seg.writer.finish_with_stats(fsync)?;
    std::fs::rename(&seg.tmp_path, &seg.final_path)?;
    if fsync {
        // Best-effort parent directory sync so the rename entry is durable across power loss.
        if let Ok(dir_file) = File::open(output_dir) {
            let _ = dir_file.sync_all();
        }
    }
    Ok(SegmentInfo {
        path: seg.final_path,
        created_wall_ns: seg.created_wall_ns,
        events_written: finish_stats.events_written - checkpoint_events,
        checkpoint_events,
        uncompressed_bytes: finish_stats.uncompressed_bytes,
        compressed_bytes: finish_stats.compressed_bytes,
    })
}

fn run_writer_loop(
    cfg: RecorderConfig,
    symbols: Vec<String>,
    shared: Arc<SharedQueue>,
) -> Result<RecorderStats, RecorderError> {
    let mut active: Option<ActiveSegment> = None;
    let mut segment_seq: u64 = 0;
    let mut batch: Vec<NormalizedEvent> = Vec::with_capacity(DRAIN_BATCH_SIZE);
    let mut stats = RecorderStats::default();
    let mut books = cfg
        .write_checkpoints
        .then(|| BookCheckpoints::new(VenueId::COUNT * symbols.len().max(1)));

    let result: Result<(), RecorderError> = (|| {
        loop {
            let (do_flush, should_exit) = {
                let mut guard = shared.state.lock();
                while guard.queue.is_empty() && !guard.closed && !guard.flush_requested {
                    if let Some(seg) = active.as_ref() {
                        let wake_at = seg.wake_at(&cfg);
                        if Instant::now() >= wake_at {
                            break;
                        }
                        shared.not_empty.wait_until(&mut guard, wake_at);
                    } else {
                        shared.not_empty.wait(&mut guard);
                    }
                }

                let drain_count = guard.queue.len().min(DRAIN_BATCH_SIZE);
                batch.extend(guard.queue.drain(..drain_count));
                let flush = std::mem::take(&mut guard.flush_requested);
                let exit = guard.closed && guard.queue.is_empty();
                (flush, exit)
            };

            // Duration-based rotation while the market is quiet (nothing drained to write).
            if batch.is_empty()
                && let Some(seg) = active.as_mut()
                && seg.rotation_due(&cfg)
                && rotate_now(seg, books.as_ref(), &mut stats)
            {
                let seg = active.take().expect("checked Some");
                let info = finalize_segment(seg, cfg.fsync_on_finalize, &cfg.output_dir)?;
                record_finalized_segment(&mut stats, &shared, info);
            }

            for event in batch.drain(..) {
                if active.is_none() {
                    active = Some(open_next_segment(
                        &cfg,
                        &symbols,
                        &mut segment_seq,
                        books.as_ref(),
                        stats.segments.last().map(|s| s.created_wall_ns),
                        &event.timings,
                    )?);
                }

                let should_rotate = {
                    let seg = active.as_mut().expect("opened above");
                    seg.writer
                        .write_event(&event)
                        .map_err(sink_to_recorder_error)?;
                    shared.events_written.fetch_add(1, Ordering::Relaxed);
                    if let Some(books) = books.as_mut() {
                        books.observe(&event);
                    }
                    if seg.rotation_due(&cfg) {
                        let rotate = rotate_now(seg, books.as_ref(), &mut stats);
                        if !rotate {
                            seg.deferred_events += 1;
                        }
                        rotate
                    } else {
                        false
                    }
                };

                if should_rotate {
                    let seg = active.take().expect("checked Some");
                    let info = finalize_segment(seg, cfg.fsync_on_finalize, &cfg.output_dir)?;
                    record_finalized_segment(&mut stats, &shared, info);
                }
            }

            if do_flush && let Some(seg) = active.as_mut() {
                seg.writer.flush().map_err(sink_to_recorder_error)?;
            }

            if should_exit {
                if let Some(seg) = active.take() {
                    let info = finalize_segment(seg, cfg.fsync_on_finalize, &cfg.output_dir)?;
                    record_finalized_segment(&mut stats, &shared, info);
                }
                break;
            }
        }
        Ok(())
    })();

    if let Err(err) = result {
        tracing::error!(error = %err, output_dir = %cfg.output_dir.display(), "AsyncTickRecorder writer failed");
        let mut guard = shared.state.lock();
        guard.failed = true;
        return Err(err);
    }

    stats.dropped_events = shared.dropped_events.load(Ordering::Acquire);
    Ok(stats)
}

fn record_finalized_segment(stats: &mut RecorderStats, shared: &SharedQueue, info: SegmentInfo) {
    stats.events_written += info.events_written;
    stats.checkpoint_events += info.checkpoint_events;
    stats.uncompressed_bytes += info.uncompressed_bytes;
    stats.compressed_bytes += info.compressed_bytes;
    stats.segments.push(info);
    shared.segments_finalized.fetch_add(1, Ordering::Relaxed);
}
