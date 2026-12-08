use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};

use mm_core::{BookLevel, FeedStatusKind, MarketEvent, NormalizedEvent, Side, SymbolId};
use serde::{Deserialize, Serialize};

use crate::format::{ArchiveHeader, RecorderError};
use crate::reader::{SegmentDirReader, TickReader};

/// CSV header written by [`export_to_csv`] and [`export_to_csv_writer`].
///
/// Prices and quantities are emitted in exact integer `1e-8` fixed-point units (never floats)
/// for lossless DuckDB / Polars ingestion.
pub const CSV_HEADER: &str = "exchange_ts_ns,wire_recv_mono_ns,wire_recv_wall_ns,parsed_mono_ns,deduped_mono_ns,winner_conn_id,venue,symbol,seq,event_type,bid_px,bid_qty,ask_px,ask_qty,price,qty,side,is_last_in_batch,trade_id,mark_px,index_px,funding_rate_e8,next_funding_ts_ns,status_conn_id,feed_status,levels_json";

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

    // Columns 10..=26
    // 10:event_type, 11:bid_px, 12:bid_qty, 13:ask_px, 14:ask_qty,
    // 15:price, 16:qty, 17:side, 18:is_last_in_batch, 19:trade_id,
    // 20:mark_px, 21:index_px, 22:funding_rate_e8, 23:next_funding_ts_ns,
    // 24:status_conn_id, 25:feed_status, 26:levels_json
    match &event.payload {
        MarketEvent::Bbo {
            bid_px,
            bid_qty,
            ask_px,
            ask_qty,
        } => {
            writeln!(
                out,
                "bbo,{bid_px},{bid_qty},{ask_px},{ask_qty},,,,,,,,,,,,"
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
            out.write_all(b"\n")?;
        }
        MarketEvent::BookDelta {
            side,
            price,
            qty,
            is_last_in_batch,
        } => {
            writeln!(
                out,
                "book_delta,,,,,{price},{qty},{},{is_last_in_batch},,,,,,,,",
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
                "trade,,,,,{price},{qty},{},,{trade_id},,,,,,,",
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
                "mark_funding,,,,,,,,,,{mark_px},{index_px},{funding_rate_e8},{next_funding_ts_ns},,,"
            )?;
        }
        MarketEvent::FeedStatus { conn_id, status } => {
            let status_label = feed_status_str(*status);
            writeln!(
                out,
                "feed_status,,,,,,,,,,,,,,{conn_id},{status_label},"
            )?;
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
pub fn export_to_csv_writer<W: Write>(
    input: impl AsRef<Path>,
    mut out: W,
) -> Result<u64, RecorderError> {
    let segments = resolve_input_segments(input.as_ref())?;
    writeln!(out, "{CSV_HEADER}")?;

    let mut count = 0u64;
    let mut levels_buf = String::with_capacity(256);

    for seg_path in segments {
        let mut reader = TickReader::open(&seg_path)?;
        let header = reader.header().clone();
        while let Some(event) = reader.next_event()? {
            write_csv_row(&mut out, &header, &event, &mut levels_buf)?;
            count += 1;
        }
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
pub fn export_to_ndjson_writer<W: Write>(
    input: impl AsRef<Path>,
    mut out: W,
) -> Result<u64, RecorderError> {
    let segments = resolve_input_segments(input.as_ref())?;
    let mut count = 0u64;

    for seg_path in segments {
        let mut reader = TickReader::open(&seg_path)?;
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
    }
    out.flush()?;
    Ok(count)
}

/// Inspects a single `.mmtick.zst` file or a directory of segments in streaming fashion,
/// returning per-venue/symbol/kind counts, time spans, compression ratio, and bytes per event.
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

    for seg_path in &segments {
        let mut reader = TickReader::open(seg_path)?;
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
