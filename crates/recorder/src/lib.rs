//! High-speed segmented binary tick recorder, streaming reader, export utilities, and
//! Cloudflare R2 S3-SigV4 shipper for `MMTICK01` v1 zstd-framed market-data archives.

pub mod async_recorder;
mod checkpoint;
pub mod export;
pub mod format;
pub mod r2;
pub mod reader;

pub use async_recorder::{
    AsyncTickRecorder, RecorderConfig, RecorderHandle, RecorderStats, SegmentInfo,
};
pub use export::{
    CSV_HEADER, PARQUET_SCHEMA, PARQUET_ZSTD_LEVEL, ParquetExportStats, RecordSummary,
    export_to_csv, export_to_csv_writer, export_to_ndjson, export_to_ndjson_writer,
    export_to_parquet, inspect_path,
};
pub use format::{
    ArchiveHeader, FORMAT_VERSION_V1, MAGIC_V1, MAX_FRAME_BYTES, MAX_HEADER_BYTES, RecorderError,
    SEGMENT_EXTENSION, SEGMENT_TMP_EXTENSION, TickWriter, WriterFinishStats, now_wall_ns,
};
pub use r2::{
    DEFAULT_MANIFEST_FILENAME, R2Config, R2Error, R2Shipper, ShipReport, UploadManifest,
    UploadOutcome, UploadedSegmentRecord, sigv4,
};
pub use reader::{SegmentDirReader, TickReader, list_segment_paths};
