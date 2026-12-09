//! Observability and research bookkeeping for `rust_crypto_mm`, kept off the trading hot path:
//!
//! - [`logging`]: process-wide text/JSONL logging through a non-blocking background writer.
//! - [`publisher`]: bounded, drop-counting [`TelemetryPublisher`] shipping venue health, markouts
//!   and risk state to the Cloudflare control plane (`POST /api/telemetry`).
//! - [`lag`]: O(1)-per-event exchange-to-wire lag window feeding venue snapshots.
//! - [`kb`]: parser/validator for `knowledge/*.md` and its `POST /api/knowledge/sync` payload.
//! - [`ledger`]: append-only JSONL experiment ledger.

pub mod control_plane;
pub mod kb;
pub mod lag;
pub mod ledger;
pub mod logging;
pub mod publisher;
pub mod schema;
pub mod utc;

pub use control_plane::{ApiToken, ControlPlaneConfigError, ControlPlaneEndpoint, RetryPolicy};
pub use lag::ExchangeLagWindow;
pub use publisher::{PublishError, PublisherStats, TelemetryConfig, TelemetryPublisher};
pub use schema::{
    MarkoutSide, MarkoutSummary, RiskState, TelemetryBatch, TelemetryRecord, VenueSnapshot,
};
