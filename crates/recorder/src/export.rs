use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use mm_core::{
    BookLevel, FeedStatusKind, LiquidationPriceKind, MarketEvent, NormalizedEvent, Side, SymbolId,
    VenueId,
};
use parquet::basic::{Compression, Encoding, ZstdLevel};
use parquet::data_type::{BoolType, ByteArray, ByteArrayType, Int32Type, Int64Type};
use parquet::file::metadata::{KeyValue, SortingColumn};
use parquet::file::properties::{WriterProperties, WriterVersion};
use parquet::file::writer::{SerializedColumnWriter, SerializedFileWriter, SerializedRowGroupWriter};
use parquet::schema::parser::parse_message_type;
use parquet::schema::types::ColumnPath;
use serde::{Deserialize, Serialize};

use crate::format::{ArchiveHeader, RecorderError};
use crate::reader::{SegmentDirReader, TickReader};

/// CSV header written by [`export_to_csv`] and [`export_to_csv_writer`].
///
/// Prices and quantities are emitted in exact integer `1e-8` fixed-point units (never floats)
/// for lossless DuckDB / Polars ingestion.
pub const CSV_HEADER: &str = "exchange_ts_ns,wire_recv_mono_ns,wire_recv_wall_ns,parsed_mono_ns,deduped_mono_ns,winner_conn_id,venue,symbol,seq,event_type,bid_px,bid_qty,ask_px,ask_qty,price,qty,side,is_last_in_batch,trade_id,mark_px,index_px,funding_rate_e8,next_funding_ts_ns,status_conn_id,feed_status,levels_json,liq_price_kind,open_interest,vol_index";

/// Summary statistics produced by [`inspect_path`] for a single `.mmtick.zst` file or a
/// directory of segments.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RecordSummary {
    pub segments: usize,
    pub total_events: u64,
    pub compressed_bytes: u64,
    pub uncompressed_bytes: u64,
    /// `uncompressed_bytes / compressed_bytes` (`0.0` if `compressed_bytes == 0`).
    pub compression_ratio: f64,
    /// `compressed_bytes / total_events` (`0.0` if `total_events == 0`).
    pub compressed_bytes_per_event: f64,
    /// `uncompressed_bytes / total_events` (`0.0` if `total_events == 0`).
    pub uncompressed_bytes_per_event: f64,
    pub min_wire_wall_ns: Option<i64>,
    pub max_wire_wall_ns: Option<i64>,
    pub min_exchange_ts_ns: Option<i64>,
    pub max_exchange_ts_ns: Option<i64>,
    pub events_by_venue: BTreeMap<String, u64>,
    pub events_by_symbol: BTreeMap<String, u64>,
    pub events_by_kind: BTreeMap<String, u64>,
}

impl RecordSummary {
    /// Total wall-clock time span covered by recorded events (`max - min`), if any events exist.
    pub fn span_ns(&self) -> Option<i64> {
        Some(self.max_wire_wall_ns?.saturating_sub(self.min_wire_wall_ns?))
    }
}

fn resolve_input_segments(input: &Path) -> Result<Vec<PathBuf>, RecorderError> {
    if input.is_dir() {
        let dir_reader = SegmentDirReader::open(input)?;
        Ok(dir_reader.segment_paths().to_vec())
    } else {
        Ok(vec![input.to_path_buf()])
    }
}

#[inline]
fn resolve_symbol<'a>(header: &'a ArchiveHeader, id: SymbolId) -> Cow<'a, str> {
    match header.symbol_name(id) {
        Some(name) => Cow::Borrowed(name),
        None => Cow::Owned(format!("sym#{}", id.as_u16())),
    }
}

#[inline]
fn event_type_str(payload: &MarketEvent) -> &'static str {
    match payload {
        MarketEvent::Bbo { .. } => "bbo",
        MarketEvent::BookSnapshot { .. } => "book_snapshot",
        MarketEvent::BookDelta { .. } => "book_delta",
        MarketEvent::Trade { .. } => "trade",
        MarketEvent::MarkFunding { .. } => "mark_funding",
        MarketEvent::FeedStatus { .. } => "feed_status",
        MarketEvent::Liquidation { .. } => "liquidation",
        MarketEvent::OpenInterest { .. } => "open_interest",
        MarketEvent::VolatilityIndex { .. } => "volatility_index",
    }
}

#[inline]
fn liq_price_kind_str(kind: LiquidationPriceKind) -> &'static str {
    match kind {
        LiquidationPriceKind::Fill => "fill",
        LiquidationPriceKind::Bankruptcy => "bankruptcy",
    }
}

#[inline]
fn side_str(side: Side) -> &'static str {
    match side {
        Side::Bid => "bid",
        Side::Ask => "ask",
    }
}

fn feed_status_str(status: FeedStatusKind) -> Cow<'static, str> {
    match status {
        FeedStatusKind::Connected => Cow::Borrowed("connected"),
        FeedStatusKind::Disconnected => Cow::Borrowed("disconnected"),
        FeedStatusKind::Resyncing => Cow::Borrowed("resyncing"),
        FeedStatusKind::Degraded => Cow::Borrowed("degraded"),
        FeedStatusKind::SequenceGap { expected, got } => {
            Cow::Owned(format!("sequence_gap:{expected}:{got}"))
        }
    }
}

fn write_csv_escaped<W: Write>(out: &mut W, value: &str) -> std::io::Result<()> {
    if value
        .bytes()
        .any(|b| b == b',' || b == b'"' || b == b'\n' || b == b'\r')
    {
        out.write_all(b"\"")?;
        for ch in value.chars() {
            if ch == '"' {
                out.write_all(b"\"\"")?;
            } else {
                write!(out, "{ch}")?;
            }
        }
        out.write_all(b"\"")
    } else {
        out.write_all(value.as_bytes())
    }
}

fn format_levels_json(bids: &[BookLevel], asks: &[BookLevel], buf: &mut String) {
    use std::fmt::Write as _;
    buf.clear();
    buf.push_str("{\"bids\":[");
    for (idx, lvl) in bids.iter().enumerate() {
        if idx > 0 {
            buf.push(',');
        }
        let _ = write!(buf, "[{},{}]", lvl.price, lvl.qty);
    }
    buf.push_str("],\"asks\":[");
    for (idx, lvl) in asks.iter().enumerate() {
        if idx > 0 {
            buf.push(',');
        }
        let _ = write!(buf, "[{},{}]", lvl.price, lvl.qty);
    }
    buf.push_str("]}");
}

fn write_csv_row<W: Write>(
    out: &mut W,
    header: &ArchiveHeader,
    event: &NormalizedEvent,
    levels_buf: &mut String,
) -> std::io::Result<()> {
    let t = &event.timings;
    let sym = resolve_symbol(header, event.symbol);

    // Columns 1..=9
    write!(
        out,
        "{},{},{},{},{},{},{},",
        t.exchange_ts_ns,
        t.wire_recv_mono_ns,
        t.wire_recv_wall_ns,
        t.parsed_mono_ns,
        t.deduped_mono_ns,
        t.winner_conn_id,
        event.venue.as_str(),
    )?;
    write_csv_escaped(out, sym.as_ref())?;
    write!(out, ",{},", event.seq)?;

    // Columns 10..=29
    // 10:event_type, 11:bid_px, 12:bid_qty, 13:ask_px, 14:ask_qty,
    // 15:price, 16:qty, 17:side, 18:is_last_in_batch, 19:trade_id,
    // 20:mark_px, 21:index_px, 22:funding_rate_e8, 23:next_funding_ts_ns,
    // 24:status_conn_id, 25:feed_status, 26:levels_json,
    // 27:liq_price_kind, 28:open_interest, 29:vol_index
    match &event.payload {
        MarketEvent::Bbo {
            bid_px,
            bid_qty,
            ask_px,
            ask_qty,
        } => {
            writeln!(
                out,
                "bbo,{bid_px},{bid_qty},{ask_px},{ask_qty},,,,,,,,,,,,,,,"
            )?;
        }
        MarketEvent::BookSnapshot { bids, asks } => {
            format_levels_json(bids, asks, levels_buf);
            let (bpx, bqty) = bids
                .first()
                .map(|l| (Some(l.price), Some(l.qty)))
                .unwrap_or((None, None));
            let (apx, aqty) = asks
                .first()
                .map(|l| (Some(l.price), Some(l.qty)))
                .unwrap_or((None, None));
            out.write_all(b"book_snapshot,")?;
            if let (Some(p), Some(q)) = (bpx, bqty) {
                write!(out, "{p},{q}")?;
            } else {
                out.write_all(b",")?;
            }
            out.write_all(b",")?;
            if let (Some(p), Some(q)) = (apx, aqty) {
                write!(out, "{p},{q}")?;
            } else {
                out.write_all(b",")?;
            }
            out.write_all(b",,,,,,,,,,,,")?;
            write_csv_escaped(out, levels_buf)?;
            out.write_all(b",,,\n")?;
        }
        MarketEvent::BookDelta {
            side,
            price,
            qty,
            is_last_in_batch,
        } => {
            writeln!(
                out,
                "book_delta,,,,,{price},{qty},{},{is_last_in_batch},,,,,,,,,,,",
                side_str(*side)
            )?;
        }
        MarketEvent::Trade {
            price,
            qty,
            aggressor_side,
            trade_id,
        } => {
            writeln!(
                out,
                "trade,,,,,{price},{qty},{},,{trade_id},,,,,,,,,,",
                side_str(*aggressor_side)
            )?;
        }
        MarketEvent::MarkFunding {
            mark_px,
            index_px,
            funding_rate_e8,
            next_funding_ts_ns,
        } => {
            writeln!(
                out,
                "mark_funding,,,,,,,,,,{mark_px},{index_px},{funding_rate_e8},{next_funding_ts_ns},,,,,,"
            )?;
        }
        MarketEvent::FeedStatus { conn_id, status } => {
            let status_label = feed_status_str(*status);
            writeln!(
                out,
                "feed_status,,,,,,,,,,,,,,{conn_id},{status_label},,,,"
            )?;
        }
        MarketEvent::Liquidation {
            side,
            price,
            price_kind,
            qty,
            trade_id,
        } => {
            write!(out, "liquidation,,,,,{price},{qty},{},,", side_str(*side))?;
            if let Some(id) = trade_id {
                write!(out, "{id}")?;
            }
            writeln!(out, ",,,,,,,,{},,", liq_price_kind_str(*price_kind))?;
        }
        MarketEvent::OpenInterest { open_interest } => {
            writeln!(out, "open_interest,,,,,,,,,,,,,,,,,,{open_interest},")?;
        }
        MarketEvent::VolatilityIndex { value } => {
            writeln!(out, "volatility_index,,,,,,,,,,,,,,,,,,,{value}")?;
        }
    }
    Ok(())
}

/// Streams a `.mmtick.zst` file or directory of segments to a DuckDB/Polars-friendly CSV file.
///
/// Returns the number of exported events.
pub fn export_to_csv(
    input: impl AsRef<Path>,
    output: impl AsRef<Path>,
) -> Result<u64, RecorderError> {
    let file = File::create(output)?;
    let mut writer = BufWriter::with_capacity(64 * 1024, file);
    let count = export_to_csv_writer(input, &mut writer)?;
    writer.flush()?;
    Ok(count)
}

/// Streams a `.mmtick.zst` file or directory of segments as CSV into any [`Write`] sink.
///
/// A directory reads as one continuous stream: a segment's checkpoint frames are skipped when
/// it directly follows the segment before it (see [`TickReader::open_continuing`]).
pub fn export_to_csv_writer<W: Write>(
    input: impl AsRef<Path>,
    mut out: W,
) -> Result<u64, RecorderError> {
    let segments = resolve_input_segments(input.as_ref())?;
    writeln!(out, "{CSV_HEADER}")?;

    let mut count = 0u64;
    let mut levels_buf = String::with_capacity(256);

    let mut previous: Option<ArchiveHeader> = None;
    for seg_path in segments {
        let mut reader = TickReader::open_continuing(&seg_path, previous.as_ref())?;
        let header = reader.header().clone();
        while let Some(event) = reader.next_event()? {
            write_csv_row(&mut out, &header, &event, &mut levels_buf)?;
            count += 1;
        }
        previous = Some(header);
    }
    out.flush()?;
    Ok(count)
}

#[derive(Serialize)]
struct NdjsonRow<'a> {
    exchange_ts_ns: i64,
    wire_recv_mono_ns: u64,
    wire_recv_wall_ns: i64,
    parsed_mono_ns: u64,
    deduped_mono_ns: u64,
    winner_conn_id: u8,
    venue: &'static str,
    symbol_id: u16,
    symbol: Cow<'a, str>,
    seq: u64,
    event_type: &'static str,
    event: &'a MarketEvent,
}

/// Streams a `.mmtick.zst` file or directory of segments to newline-delimited JSON (NDJSON).
///
/// Returns the number of exported events.
pub fn export_to_ndjson(
    input: impl AsRef<Path>,
    output: impl AsRef<Path>,
) -> Result<u64, RecorderError> {
    let file = File::create(output)?;
    let mut writer = BufWriter::with_capacity(64 * 1024, file);
    let count = export_to_ndjson_writer(input, &mut writer)?;
    writer.flush()?;
    Ok(count)
}

/// Streams a `.mmtick.zst` file or directory of segments as NDJSON into any [`Write`] sink.
///
/// A directory reads as one continuous stream: a segment's checkpoint frames are skipped when
/// it directly follows the segment before it (see [`TickReader::open_continuing`]).
pub fn export_to_ndjson_writer<W: Write>(
    input: impl AsRef<Path>,
    mut out: W,
) -> Result<u64, RecorderError> {
    let segments = resolve_input_segments(input.as_ref())?;
    let mut count = 0u64;

    let mut previous: Option<ArchiveHeader> = None;
    for seg_path in segments {
        let mut reader = TickReader::open_continuing(&seg_path, previous.as_ref())?;
        let header = reader.header().clone();
        while let Some(event) = reader.next_event()? {
            let t = &event.timings;
            let row = NdjsonRow {
                exchange_ts_ns: t.exchange_ts_ns,
                wire_recv_mono_ns: t.wire_recv_mono_ns,
                wire_recv_wall_ns: t.wire_recv_wall_ns,
                parsed_mono_ns: t.parsed_mono_ns,
                deduped_mono_ns: t.deduped_mono_ns,
                winner_conn_id: t.winner_conn_id,
                venue: event.venue.as_str(),
                symbol_id: event.symbol.as_u16(),
                symbol: resolve_symbol(&header, event.symbol),
                seq: event.seq,
                event_type: event_type_str(&event.payload),
                event: &event.payload,
            };
            serde_json::to_writer(&mut out, &row)
                .map_err(|e| RecorderError::Codec(e.to_string()))?;
            out.write_all(b"\n")?;
            count += 1;
        }
        previous = Some(header);
    }
    out.flush()?;
    Ok(count)
}

/// Inspects a single `.mmtick.zst` file or a directory of segments in streaming fashion,
/// returning per-venue/symbol/kind counts, time spans, compression ratio, and bytes per event.
///
/// A directory reads as one continuous stream: a segment's checkpoint frames are skipped when
/// it directly follows the segment before it (see [`TickReader::open_continuing`]).
pub fn inspect_path(path: impl AsRef<Path>) -> Result<RecordSummary, RecorderError> {
    let segments = resolve_input_segments(path.as_ref())?;
    let mut total_events = 0u64;
    let mut compressed_bytes = 0u64;
    let mut uncompressed_bytes = 0u64;
    let mut min_wire_wall_ns: Option<i64> = None;
    let mut max_wire_wall_ns: Option<i64> = None;
    let mut min_exchange_ts_ns: Option<i64> = None;
    let mut max_exchange_ts_ns: Option<i64> = None;
    let mut events_by_venue: BTreeMap<String, u64> = BTreeMap::new();
    let mut events_by_symbol: BTreeMap<String, u64> = BTreeMap::new();
    let mut events_by_kind: BTreeMap<String, u64> = BTreeMap::new();

    let mut previous: Option<ArchiveHeader> = None;
    for seg_path in &segments {
        let mut reader = TickReader::open_continuing(seg_path, previous.as_ref())?;
        let header = reader.header().clone();
        while let Some(event) = reader.next_event()? {
            total_events += 1;

            let wall = event.timings.wire_recv_wall_ns;
            min_wire_wall_ns = Some(min_wire_wall_ns.map_or(wall, |m| m.min(wall)));
            max_wire_wall_ns = Some(max_wire_wall_ns.map_or(wall, |m| m.max(wall)));

            let exch = event.timings.exchange_ts_ns;
            if exch > 0 {
                min_exchange_ts_ns = Some(min_exchange_ts_ns.map_or(exch, |m| m.min(exch)));
                max_exchange_ts_ns = Some(max_exchange_ts_ns.map_or(exch, |m| m.max(exch)));
            }

            let venue_key = event.venue.as_str();
            if let Some(c) = events_by_venue.get_mut(venue_key) {
                *c += 1;
            } else {
                events_by_venue.insert(venue_key.to_string(), 1);
            }

            let sym = resolve_symbol(&header, event.symbol);
            if let Some(c) = events_by_symbol.get_mut(sym.as_ref()) {
                *c += 1;
            } else {
                events_by_symbol.insert(sym.into_owned(), 1);
            }

            let kind = event_type_str(&event.payload);
            if let Some(c) = events_by_kind.get_mut(kind) {
                *c += 1;
            } else {
                events_by_kind.insert(kind.to_string(), 1);
            }
        }
        compressed_bytes += reader.compressed_bytes();
        uncompressed_bytes += reader.uncompressed_bytes_read();
        previous = Some(header);
    }

    let compression_ratio = if compressed_bytes > 0 {
        uncompressed_bytes as f64 / compressed_bytes as f64
    } else {
        0.0
    };
    let compressed_bytes_per_event = if total_events > 0 {
        compressed_bytes as f64 / total_events as f64
    } else {
        0.0
    };
    let uncompressed_bytes_per_event = if total_events > 0 {
        uncompressed_bytes as f64 / total_events as f64
    } else {
        0.0
    };

    Ok(RecordSummary {
        segments: segments.len(),
        total_events,
        compressed_bytes,
        uncompressed_bytes,
        compression_ratio,
        compressed_bytes_per_event,
        uncompressed_bytes_per_event,
        min_wire_wall_ns,
        max_wire_wall_ns,
        min_exchange_ts_ns,
        max_exchange_ts_ns,
        events_by_venue,
        events_by_symbol,
        events_by_kind,
    })
}

// -------------------------------------------------------------------------------------------------
// Columnar Parquet export
// -------------------------------------------------------------------------------------------------

/// Parquet schema written by [`export_to_parquet`]: one row per recorded event.
///
/// Every price, quantity, rate, and timestamp is the exact recorded `i64` (`1e-8` fixed point for
/// money, nanoseconds for time); nothing passes through floats, and every event reconstructs
/// exactly. `exchange_ts_ns = 0` means the venue omitted it. Payload columns are null where the
/// `event_type` has no such field; `book_snapshot` rows carry their full depth in the four
/// `*_levels` lists (top of book is also in `bid_px`/`bid_qty`/`ask_px`/`ask_qty`).
///
/// The monotonic stamps are stored in their analytic form, because wall and monotonic arrival
/// times move together (`wall = clock origin + mono`) and storing both doubled the file:
/// - `wire_recv_mono_ns = wire_recv_wall_ns - wall_minus_mono_ns` (constant per recording process)
/// - `parse_ns = parsed_mono_ns - wire_recv_mono_ns`, null when `parsed_mono_ns` was not stamped (0)
/// - `dedup_ns = deduped_mono_ns - parsed_mono_ns`, null when `deduped_mono_ns` was not stamped (0)
pub const PARQUET_SCHEMA: &str = "
message mmtick_event {
    required binary venue (STRING);
    required binary symbol (STRING);
    required binary event_type (STRING);
    required int64 wire_recv_wall_ns;
    required int64 exchange_ts_ns;
    required int64 wall_minus_mono_ns;
    optional int64 parse_ns;
    optional int64 dedup_ns;
    required int32 winner_conn_id (INTEGER(8, false));
    required int32 symbol_id (INTEGER(16, false));
    required int64 seq (INTEGER(64, false));
    optional int64 bid_px;
    optional int64 bid_qty;
    optional int64 ask_px;
    optional int64 ask_qty;
    optional int64 price;
    optional int64 qty;
    optional binary side (STRING);
    optional boolean is_last_in_batch;
    optional int64 trade_id (INTEGER(64, false));
    optional int64 mark_px;
    optional int64 index_px;
    optional int64 funding_rate_e8;
    optional int64 next_funding_ts_ns;
    optional int32 status_conn_id (INTEGER(8, false));
    optional binary feed_status (STRING);
    optional int64 gap_expected_seq (INTEGER(64, false));
    optional int64 gap_got_seq (INTEGER(64, false));
    optional group bid_px_levels (LIST) { repeated group list { required int64 element; } }
    optional group bid_qty_levels (LIST) { repeated group list { required int64 element; } }
    optional group ask_px_levels (LIST) { repeated group list { required int64 element; } }
    optional group ask_qty_levels (LIST) { repeated group list { required int64 element; } }
    optional binary liq_price_kind (STRING);
    optional int64 open_interest;
    optional int64 vol_index;
}
";

/// Zstd level for Parquet pages (Squad 5 measured 2.55x smaller than row-wise `zstd -3` at this
/// level once rows are sorted).
pub const PARQUET_ZSTD_LEVEL: i32 = 6;

/// Rows buffered per row group. One row group never spans two input segments, so memory stays
/// bounded by the smaller of this and the largest segment.
const PARQUET_MAX_ROWS_PER_GROUP: usize = 1 << 20;

/// Row order inside every row group (indices into [`PARQUET_SCHEMA`] columns).
const PARQUET_SORT_COLUMNS: [i32; 4] = [0, 1, 2, 3]; // venue, symbol, event_type, wire_recv_wall_ns

/// Per-column encodings chosen by measurement on `recordings/live_proof` (164,438 events; every
/// other column keeps dictionary encoding, which measured best for prices, stage durations and
/// strings). Monotone-within-group columns delta-encode; near-random quantities compress best as
/// plain values under zstd.
const PARQUET_DELTA_COLUMNS: [&[&str]; 6] = [
    &["wire_recv_wall_ns"],
    &["exchange_ts_ns"],
    &["seq"],
    &["trade_id"],
    &["bid_px_levels", "list", "element"],
    &["ask_px_levels", "list", "element"],
];
const PARQUET_PLAIN_COLUMNS: [&[&str]; 5] = [
    &["qty"],
    &["bid_qty"],
    &["ask_qty"],
    &["bid_qty_levels", "list", "element"],
    &["ask_qty_levels", "list", "element"],
];

/// Outcome of [`export_to_parquet`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ParquetExportStats {
    pub segments: usize,
    pub events: u64,
    pub row_groups: u64,
    /// Total size of the input `.mmtick.zst` segment files.
    pub input_bytes: u64,
    pub output_bytes: u64,
}

impl ParquetExportStats {
    /// `input_bytes / output_bytes` (`0.0` for an empty output).
    pub fn compression_vs_input(&self) -> f64 {
        if self.output_bytes == 0 {
            0.0
        } else {
            self.input_bytes as f64 / self.output_bytes as f64
        }
    }
}

/// Exports a `.mmtick.zst` file or directory of segments to one zstd-compressed columnar Parquet
/// file ([`PARQUET_SCHEMA`]) that DuckDB / Polars query directly. A directory exports as one
/// continuous stream: a segment's checkpoint frames are skipped when it directly follows the
/// segment before it (see [`TickReader::open_continuing`]).
///
/// Each input segment becomes one or more row groups sorted by
/// `(venue, symbol, event_type, wire_recv_wall_ns)` (recorded order breaks ties), declared in the
/// row-group sorting metadata. The file is written to `<output>.tmp` and renamed on success, so a
/// failed export never leaves a truncated `<output>`.
pub fn export_to_parquet(
    input: impl AsRef<Path>,
    output: impl AsRef<Path>,
) -> Result<ParquetExportStats, RecorderError> {
    let output = output.as_ref();
    let mut tmp_name = output.as_os_str().to_owned();
    tmp_name.push(".tmp");
    let tmp_path = PathBuf::from(tmp_name);

    let result = write_parquet_file(input.as_ref(), &tmp_path);
    match result {
        Ok(mut stats) => {
            std::fs::rename(&tmp_path, output)?;
            stats.output_bytes = std::fs::metadata(output)?.len();
            Ok(stats)
        }
        Err(err) => {
            if let Err(rm_err) = std::fs::remove_file(&tmp_path)
                && rm_err.kind() != std::io::ErrorKind::NotFound
            {
                tracing::warn!(path = %tmp_path.display(), error = %rm_err, "failed to remove partial parquet export");
            }
            Err(err)
        }
    }
}

fn parquet_writer_properties(segments: usize) -> Result<WriterProperties, RecorderError> {
    let mut props = WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_2_0)
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(PARQUET_ZSTD_LEVEL)?))
        .set_max_row_group_row_count(Some(PARQUET_MAX_ROWS_PER_GROUP))
        .set_sorting_columns(Some(
            PARQUET_SORT_COLUMNS
                .iter()
                .map(|&column_idx| SortingColumn {
                    column_idx,
                    descending: false,
                    nulls_first: false,
                })
                .collect(),
        ))
        .set_key_value_metadata(Some(vec![
            KeyValue::new("mm.format".to_string(), "mmtick-parquet-v1".to_string()),
            KeyValue::new("mm.fixed_point_scale".to_string(), "100000000".to_string()),
            KeyValue::new("mm.source_segments".to_string(), segments.to_string()),
        ]));
    let encodings = PARQUET_DELTA_COLUMNS
        .iter()
        .map(|c| (c, Encoding::DELTA_BINARY_PACKED))
        .chain(PARQUET_PLAIN_COLUMNS.iter().map(|c| (c, Encoding::PLAIN)));
    for (column, encoding) in encodings {
        let path = ColumnPath::new(column.iter().map(|part| part.to_string()).collect());
        props = props
            .set_column_dictionary_enabled(path.clone(), false)
            .set_column_encoding(path, encoding);
    }
    Ok(props.build())
}

fn write_parquet_file(input: &Path, tmp_path: &Path) -> Result<ParquetExportStats, RecorderError> {
    let segments = resolve_input_segments(input)?;
    let schema = Arc::new(parse_message_type(PARQUET_SCHEMA)?);
    let props = Arc::new(parquet_writer_properties(segments.len())?);
    let mut writer = SerializedFileWriter::new(File::create(tmp_path)?, schema, props)?;

    let mut stats = ParquetExportStats {
        segments: segments.len(),
        events: 0,
        row_groups: 0,
        input_bytes: 0,
        output_bytes: 0,
    };
    let mut rows: Vec<NormalizedEvent> = Vec::new();
    let mut previous: Option<ArchiveHeader> = None;
    for seg_path in &segments {
        stats.input_bytes += std::fs::metadata(seg_path)?.len();
        let mut reader = TickReader::open_continuing(seg_path, previous.as_ref())?;
        let header = reader.header().clone();
        while let Some(event) = reader.next_event()? {
            rows.push(event);
            if rows.len() >= PARQUET_MAX_ROWS_PER_GROUP {
                write_parquet_row_group(&mut writer, &header, &mut rows, &mut stats)?;
            }
        }
        if !rows.is_empty() {
            write_parquet_row_group(&mut writer, &header, &mut rows, &mut stats)?;
        }
        previous = Some(header);
    }

    let file = writer.into_inner()?;
    file.sync_all()?;
    Ok(stats)
}

/// Sorts `rows` by `(venue, symbol, event_type, wire_recv_wall_ns)` (names compared as strings,
/// recorded order breaking ties), writes them as one row group, and clears `rows`.
fn write_parquet_row_group<W: Write + Send>(
    writer: &mut SerializedFileWriter<W>,
    header: &ArchiveHeader,
    rows: &mut Vec<NormalizedEvent>,
    stats: &mut ParquetExportStats,
) -> Result<(), RecorderError> {
    // String values and their sort ranks, computed once per row group.
    let mut symbol_names: Vec<(SymbolId, String)> = {
        let mut ids: Vec<SymbolId> = rows.iter().map(|e| e.symbol).collect();
        ids.sort_by_key(|id| id.as_u16());
        ids.dedup();
        ids.into_iter()
            .map(|id| (id, resolve_symbol(header, id).into_owned()))
            .collect()
    };
    symbol_names.sort_by(|a, b| a.1.cmp(&b.1));
    let symbol_cols: HashMap<SymbolId, (u32, ByteArray)> = symbol_names
        .into_iter()
        .enumerate()
        .map(|(rank, (id, name))| (id, (rank as u32, ByteArray::from(name.into_bytes()))))
        .collect();
    let mut venues_by_name: Vec<VenueId> = VenueId::all().to_vec();
    venues_by_name.sort_by_key(|v| v.as_str());
    let mut venue_rank = [0u8; VenueId::COUNT];
    for (rank, v) in venues_by_name.iter().enumerate() {
        venue_rank[v.as_u8() as usize] = rank as u8;
    }

    let mut order: Vec<(u8, u32, &'static str, i64, usize)> = rows
        .iter()
        .enumerate()
        .map(|(idx, e)| {
            (
                venue_rank[e.venue.as_u8() as usize],
                symbol_cols[&e.symbol].0,
                event_type_str(&e.payload),
                e.timings.wire_recv_wall_ns,
                idx,
            )
        })
        .collect();
    order.sort_unstable();
    let sorted: Vec<&NormalizedEvent> = order.iter().map(|k| &rows[k.4]).collect();

    let mut rg = writer.next_row_group()?;
    write_parquet_columns(&mut rg, &sorted, &symbol_cols)?;
    rg.close()?;

    stats.events += sorted.len() as u64;
    stats.row_groups += 1;
    rows.clear();
    Ok(())
}

/// Writes every [`PARQUET_SCHEMA`] column, in schema order, for `rows`.
fn write_parquet_columns<W: Write + Send>(
    rg: &mut SerializedRowGroupWriter<'_, W>,
    rows: &[&NormalizedEvent],
    symbol_cols: &HashMap<SymbolId, (u32, ByteArray)>,
) -> Result<(), RecorderError> {
    let str_col = |s: &str| ByteArray::from(s.as_bytes().to_vec());
    let venue_cols: HashMap<VenueId, ByteArray> = VenueId::all()
        .iter()
        .map(|v| (*v, str_col(v.as_str())))
        .collect();
    // Built from the rows themselves so `event_type_str` stays the only list of kinds.
    let mut kind_col: HashMap<&'static str, ByteArray> = HashMap::new();
    for e in rows {
        let kind = event_type_str(&e.payload);
        kind_col.entry(kind).or_insert_with(|| str_col(kind));
    }
    let side_col = |side: Side| str_col(side_str(side));

    // Envelope.
    write_bytes(rg, "venue", rows.iter().map(|e| Some(venue_cols[&e.venue].clone())), false)?;
    write_bytes(rg, "symbol", rows.iter().map(|e| Some(symbol_cols[&e.symbol].1.clone())), false)?;
    write_bytes(
        rg,
        "event_type",
        rows.iter().map(|e| Some(kind_col[event_type_str(&e.payload)].clone())),
        false,
    )?;
    write_i64(rg, "wire_recv_wall_ns", rows.iter().map(|e| Some(e.timings.wire_recv_wall_ns)), false)?;
    write_i64(rg, "exchange_ts_ns", rows.iter().map(|e| Some(e.timings.exchange_ts_ns)), false)?;
    write_i64(
        rg,
        "wall_minus_mono_ns",
        rows.iter().map(|e| {
            Some(e.timings.wire_recv_wall_ns.wrapping_sub(e.timings.wire_recv_mono_ns as i64))
        }),
        false,
    )?;
    write_i64(
        rg,
        "parse_ns",
        rows.iter().map(|e| {
            let t = &e.timings;
            (t.parsed_mono_ns != 0)
                .then(|| t.parsed_mono_ns.wrapping_sub(t.wire_recv_mono_ns) as i64)
        }),
        true,
    )?;
    write_i64(
        rg,
        "dedup_ns",
        rows.iter().map(|e| {
            let t = &e.timings;
            (t.deduped_mono_ns != 0).then(|| t.deduped_mono_ns.wrapping_sub(t.parsed_mono_ns) as i64)
        }),
        true,
    )?;
    write_i32(rg, "winner_conn_id", rows.iter().map(|e| Some(i32::from(e.timings.winner_conn_id))), false)?;
    write_i32(rg, "symbol_id", rows.iter().map(|e| Some(i32::from(e.symbol.as_u16()))), false)?;
    write_i64(rg, "seq", rows.iter().map(|e| Some(e.seq as i64)), false)?;

    // Top of book (BBO, or level 0 of a snapshot).
    let top = |e: &NormalizedEvent| -> Option<(Option<BookLevel>, Option<BookLevel>)> {
        match &e.payload {
            MarketEvent::Bbo {
                bid_px,
                bid_qty,
                ask_px,
                ask_qty,
            } => Some((
                Some(BookLevel::new(*bid_px, *bid_qty)),
                Some(BookLevel::new(*ask_px, *ask_qty)),
            )),
            MarketEvent::BookSnapshot { bids, asks } => {
                Some((bids.first().copied(), asks.first().copied()))
            }
            _ => None,
        }
    };
    write_i64(rg, "bid_px", rows.iter().map(|e| top(e).and_then(|t| t.0).map(|l| l.price)), true)?;
    write_i64(rg, "bid_qty", rows.iter().map(|e| top(e).and_then(|t| t.0).map(|l| l.qty)), true)?;
    write_i64(rg, "ask_px", rows.iter().map(|e| top(e).and_then(|t| t.1).map(|l| l.price)), true)?;
    write_i64(rg, "ask_qty", rows.iter().map(|e| top(e).and_then(|t| t.1).map(|l| l.qty)), true)?;

    // Book deltas and trades.
    let px_qty_side = |e: &NormalizedEvent| match &e.payload {
        MarketEvent::BookDelta {
            side, price, qty, ..
        } => Some((*price, *qty, *side)),
        MarketEvent::Trade {
            price,
            qty,
            aggressor_side,
            ..
        } => Some((*price, *qty, *aggressor_side)),
        MarketEvent::Liquidation {
            side, price, qty, ..
        } => Some((*price, *qty, *side)),
        _ => None,
    };
    write_i64(rg, "price", rows.iter().map(|e| px_qty_side(e).map(|t| t.0)), true)?;
    write_i64(rg, "qty", rows.iter().map(|e| px_qty_side(e).map(|t| t.1)), true)?;
    write_bytes(rg, "side", rows.iter().map(|e| px_qty_side(e).map(|t| side_col(t.2))), true)?;
    write_bool(
        rg,
        "is_last_in_batch",
        rows.iter().map(|e| match &e.payload {
            MarketEvent::BookDelta {
                is_last_in_batch, ..
            } => Some(*is_last_in_batch),
            _ => None,
        }),
    )?;
    write_i64(
        rg,
        "trade_id",
        rows.iter().map(|e| match &e.payload {
            MarketEvent::Trade { trade_id, .. } => Some(*trade_id as i64),
            MarketEvent::Liquidation { trade_id, .. } => trade_id.map(|id| id as i64),
            _ => None,
        }),
        true,
    )?;

    // Mark / funding.
    let funding = |e: &NormalizedEvent| match &e.payload {
        MarketEvent::MarkFunding {
            mark_px,
            index_px,
            funding_rate_e8,
            next_funding_ts_ns,
        } => Some([*mark_px, *index_px, *funding_rate_e8, *next_funding_ts_ns]),
        _ => None,
    };
    for (i, name) in ["mark_px", "index_px", "funding_rate_e8", "next_funding_ts_ns"]
        .into_iter()
        .enumerate()
    {
        write_i64(rg, name, rows.iter().map(|e| funding(e).map(|f| f[i])), true)?;
    }

    // Feed status.
    let status = |e: &NormalizedEvent| match &e.payload {
        MarketEvent::FeedStatus { conn_id, status } => Some((*conn_id, *status)),
        _ => None,
    };
    let status_label = |s: FeedStatusKind| match s {
        FeedStatusKind::Connected => "connected",
        FeedStatusKind::Disconnected => "disconnected",
        FeedStatusKind::Resyncing => "resyncing",
        FeedStatusKind::Degraded => "degraded",
        FeedStatusKind::SequenceGap { .. } => "sequence_gap",
    };
    let gap = |e: &NormalizedEvent| match status(e) {
        Some((_, FeedStatusKind::SequenceGap { expected, got })) => Some((expected, got)),
        _ => None,
    };
    write_i32(rg, "status_conn_id", rows.iter().map(|e| status(e).map(|s| i32::from(s.0))), true)?;
    write_bytes(rg, "feed_status", rows.iter().map(|e| status(e).map(|s| str_col(status_label(s.1)))), true)?;
    write_i64(rg, "gap_expected_seq", rows.iter().map(|e| gap(e).map(|g| g.0 as i64)), true)?;
    write_i64(rg, "gap_got_seq", rows.iter().map(|e| gap(e).map(|g| g.1 as i64)), true)?;

    // Full snapshot depth.
    write_i64_list(rg, "bid_px_levels", rows.iter().map(|e| snapshot_side(e, Side::Bid).map(|l| l.iter().map(|x| x.price))))?;
    write_i64_list(rg, "bid_qty_levels", rows.iter().map(|e| snapshot_side(e, Side::Bid).map(|l| l.iter().map(|x| x.qty))))?;
    write_i64_list(rg, "ask_px_levels", rows.iter().map(|e| snapshot_side(e, Side::Ask).map(|l| l.iter().map(|x| x.price))))?;
    write_i64_list(rg, "ask_qty_levels", rows.iter().map(|e| snapshot_side(e, Side::Ask).map(|l| l.iter().map(|x| x.qty))))?;

    // Liquidations, open interest, volatility index.
    write_bytes(
        rg,
        "liq_price_kind",
        rows.iter().map(|e| match &e.payload {
            MarketEvent::Liquidation { price_kind, .. } => {
                Some(str_col(liq_price_kind_str(*price_kind)))
            }
            _ => None,
        }),
        true,
    )?;
    write_i64(
        rg,
        "open_interest",
        rows.iter().map(|e| match &e.payload {
            MarketEvent::OpenInterest { open_interest } => Some(*open_interest),
            _ => None,
        }),
        true,
    )?;
    write_i64(
        rg,
        "vol_index",
        rows.iter().map(|e| match &e.payload {
            MarketEvent::VolatilityIndex { value } => Some(*value),
            _ => None,
        }),
        true,
    )?;

    if rg.next_column()?.is_some() {
        return Err(RecorderError::Codec(
            "parquet schema has more columns than the exporter writes".to_string(),
        ));
    }
    Ok(())
}

fn snapshot_side(e: &NormalizedEvent, side: Side) -> Option<&[BookLevel]> {
    match &e.payload {
        MarketEvent::BookSnapshot { bids, asks } => Some(match side {
            Side::Bid => bids.as_slice(),
            Side::Ask => asks.as_slice(),
        }),
        _ => None,
    }
}

fn next_parquet_column<'a, W: Write + Send>(
    rg: &'a mut SerializedRowGroupWriter<'_, W>,
    name: &str,
) -> Result<SerializedColumnWriter<'a>, RecorderError> {
    let col = rg.next_column()?.ok_or_else(|| {
        RecorderError::Codec(format!("parquet schema has no column left for '{name}'"))
    })?;
    Ok(col)
}

/// Splits optional values into dense values + definition levels (`None` for required columns).
fn dense_with_levels<T>(
    values: impl Iterator<Item = Option<T>>,
    optional: bool,
    name: &str,
) -> Result<(Vec<T>, Option<Vec<i16>>), RecorderError> {
    let mut dense = Vec::new();
    let mut defs = Vec::new();
    for v in values {
        match v {
            Some(v) => {
                dense.push(v);
                defs.push(1);
            }
            None if optional => defs.push(0),
            None => {
                return Err(RecorderError::Codec(format!(
                    "required parquet column '{name}' got a null"
                )));
            }
        }
    }
    Ok((dense, optional.then_some(defs)))
}

fn write_i64<W: Write + Send>(
    rg: &mut SerializedRowGroupWriter<'_, W>,
    name: &str,
    values: impl Iterator<Item = Option<i64>>,
    optional: bool,
) -> Result<(), RecorderError> {
    let (dense, defs) = dense_with_levels(values, optional, name)?;
    let mut col = next_parquet_column(rg, name)?;
    col.typed::<Int64Type>()
        .write_batch(&dense, defs.as_deref(), None)?;
    col.close()?;
    Ok(())
}

fn write_i32<W: Write + Send>(
    rg: &mut SerializedRowGroupWriter<'_, W>,
    name: &str,
    values: impl Iterator<Item = Option<i32>>,
    optional: bool,
) -> Result<(), RecorderError> {
    let (dense, defs) = dense_with_levels(values, optional, name)?;
    let mut col = next_parquet_column(rg, name)?;
    col.typed::<Int32Type>()
        .write_batch(&dense, defs.as_deref(), None)?;
    col.close()?;
    Ok(())
}

fn write_bool<W: Write + Send>(
    rg: &mut SerializedRowGroupWriter<'_, W>,
    name: &str,
    values: impl Iterator<Item = Option<bool>>,
) -> Result<(), RecorderError> {
    let (dense, defs) = dense_with_levels(values, true, name)?;
    let mut col = next_parquet_column(rg, name)?;
    col.typed::<BoolType>()
        .write_batch(&dense, defs.as_deref(), None)?;
    col.close()?;
    Ok(())
}

fn write_bytes<W: Write + Send>(
    rg: &mut SerializedRowGroupWriter<'_, W>,
    name: &str,
    values: impl Iterator<Item = Option<ByteArray>>,
    optional: bool,
) -> Result<(), RecorderError> {
    let (dense, defs) = dense_with_levels(values, optional, name)?;
    let mut col = next_parquet_column(rg, name)?;
    col.typed::<ByteArrayType>()
        .write_batch(&dense, defs.as_deref(), None)?;
    col.close()?;
    Ok(())
}

/// Writes an `optional group (LIST) { repeated group list { required int64 element } }` column:
/// definition level 0 = null list, 1 = empty list, 2 = element; repetition level 1 continues a list.
fn write_i64_list<W: Write + Send, L: Iterator<Item = i64>>(
    rg: &mut SerializedRowGroupWriter<'_, W>,
    name: &str,
    lists: impl Iterator<Item = Option<L>>,
) -> Result<(), RecorderError> {
    let mut dense = Vec::new();
    let mut defs = Vec::new();
    let mut reps = Vec::new();
    for list in lists {
        match list {
            None => {
                defs.push(0);
                reps.push(0);
            }
            Some(items) => {
                let start = dense.len();
                for (i, v) in items.enumerate() {
                    dense.push(v);
                    defs.push(2);
                    reps.push(if i == 0 { 0 } else { 1 });
                }
                if dense.len() == start {
                    defs.push(1);
                    reps.push(0);
                }
            }
        }
    }
    let mut col = next_parquet_column(rg, name)?;
    col.typed::<Int64Type>()
        .write_batch(&dense, Some(&defs), Some(&reps))?;
    col.close()?;
    Ok(())
}
