//! `mm-probe`: endpoint discovery, per-IP latency fingerprinting, live WS racing,
//! direct-from-source market scanning, read-only execution-surface modeling, and an opt-in
//! authenticated execution probe (far-from-mid post-only orders, always cleaned up).
//!
//! Every probe here talks to exchanges directly (no aggregators), uses the same tuned sockets
//! as production ingest, stamps latency with the monotonic clock, bounds its concurrency and
//! timeouts, and reports each failure with the stage it happened in.

pub mod auth;
pub mod aws;
pub mod catalog;
pub mod conn;
pub mod endpoints;
pub mod exec;
pub mod fingerprint;
pub mod http1;
pub mod markets;
pub mod race;
pub mod resolve;
pub mod search;
pub mod servertime;
pub mod stage;
pub mod stats;
pub mod target;
