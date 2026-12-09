//! CLI glue for structured logging flags and live control-plane telemetry.
//!
//! Live commands (`ingest`, `record`, `shadow`) hold an `Option<LiveTelemetry>`: `None` unless
//! `--telemetry-url` / `MM_TELEMETRY_URL` is set. Per event they only call [`LiveTelemetry::observe`]
//! (one array write); on each telemetry tick they hand over engine stats, which are converted into
//! Worker records and queued without blocking.

use std::collections::HashMap;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use clap::Args;
use mm_core::{MonotonicClock, NormalizedEvent, RiskGuard, SCALE, SymbolId, VenueId};
use mm_ingest::RaceStatsSnapshot;
use mm_metrics::MarkoutReport;
use mm_risk::HardRiskGuard;
use mm_telemetry::logging::{LogConfig, LogFormat, LogGuard};
use mm_telemetry::schema::utf16_len;
use mm_telemetry::{
    ApiToken, ControlPlaneEndpoint, ExchangeLagWindow, MarkoutSide, MarkoutSummary, PublishError,
    RiskState, TelemetryConfig, TelemetryPublisher, TelemetryRecord, VenueSnapshot,
};

/// Global logging flags (valid before or after the subcommand).
#[derive(Args, Debug, Clone)]
pub struct LogArgs {
    /// Log format: `text` (human-readable) or `json` (one JSON object per line).
    #[arg(long, global = true, env = "MM_LOG_FORMAT", default_value = "text")]
    pub log_format: LogFormat,

    /// Append logs to this file (via a non-blocking background writer) instead of stderr.
    #[arg(long, global = true, env = "MM_LOG_FILE")]
    pub log_file: Option<PathBuf>,
}

impl LogArgs {
    /// Whether logs go somewhere other than the terminal's plain-text stderr, so a fatal command
    /// error must also be logged there (on plain stderr it would just repeat `Error: ...`).
    pub fn is_structured(&self) -> bool {
        self.log_file.is_some() || self.log_format == LogFormat::Json
    }
}

/// Installs the global subscriber; keep the guard alive until exit so queued lines flush.
pub fn init_logging(args: &LogArgs) -> Result<LogGuard> {
    mm_telemetry::logging::init(&LogConfig {
        format: args.log_format,
        file: args.log_file.clone(),
    })
    .context("failed to initialise logging")
}

/// Optional live telemetry to the Cloudflare control plane.
#[derive(Args, Debug, Clone)]
pub struct TelemetryArgs {
    /// Control-plane Worker base URL (e.g. https://mm-control-plane.<sub>.workers.dev). Enables
    /// telemetry; requires MM_API_TOKEN (>= 16 chars) in the environment and --host.
    #[arg(long, env = "MM_TELEMETRY_URL")]
    pub telemetry_url: Option<String>,

    /// Host label attached to telemetry rows (e.g. mm-tokyo-1). Required with --telemetry-url.
    #[arg(long, env = "MM_HOST")]
    pub host: Option<String>,

    /// Seconds between telemetry snapshots (>= 1).
    #[arg(long, default_value_t = 10)]
    pub telemetry_interval_secs: u64,
}

/// Markout horizons the Worker schema needs (`net_1s_bps`, `net_10s_bps`, `net_60s_bps`).
pub const TELEMETRY_MARKOUT_HORIZONS_MS: [u64; 3] = [1_000, 10_000, 60_000];

const SHUTDOWN_FLUSH_DEADLINE: Duration = Duration::from_secs(5);
const MAX_HOST_LEN: usize = 128;
const MAX_HALT_REASON_CHARS: usize = 512;
const SCALE_F64: f64 = SCALE as f64;

pub struct LiveTelemetry {
    publisher: TelemetryPublisher,
    host: String,
    interval: tokio::time::Interval,
    lag: ExchangeLagWindow,
    /// Rows not sent because a required value was unknown this interval (never faked as 0).
    withheld_snapshots: u64,
    withheld_markouts: u64,
    withheld_risk: u64,
}

impl LiveTelemetry {
    /// Validates telemetry flags and starts the publisher. Fails closed on any misconfiguration
    /// before the caller opens market-data connections.
    pub fn start(args: &TelemetryArgs) -> Result<Option<Self>> {
        if args.telemetry_interval_secs == 0 {
            bail!("--telemetry-interval-secs must be >= 1");
        }
        let Some(raw_url) = args.telemetry_url.as_deref() else {
            return Ok(None);
        };
        let endpoint = ControlPlaneEndpoint::parse(raw_url)?;
        let token = ApiToken::from_env()?;
        let host = args
            .host
            .as_deref()
            .map(str::trim)
            .filter(|h| !h.is_empty())
            .context("--host (or MM_HOST) is required when --telemetry-url is set")?
            .to_string();
        if utf16_len(&host) > MAX_HOST_LEN {
            bail!("--host must be at most {MAX_HOST_LEN} characters");
        }

        let publisher = TelemetryPublisher::spawn(TelemetryConfig::new(endpoint.clone(), token))
            .context("failed to start telemetry publisher")?;
        let period = Duration::from_secs(args.telemetry_interval_secs);
        let mut interval = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        println!(
            "Telemetry: publishing to {} as host '{}' every {}s",
            endpoint.base(),
            host,
            args.telemetry_interval_secs
        );
        Ok(Some(Self {
            publisher,
            host,
            interval,
            lag: ExchangeLagWindow::new(),
            withheld_snapshots: 0,
            withheld_markouts: 0,
            withheld_risk: 0,
        }))
    }

    /// Per-event hook: records exchange-to-wire lag. O(1), no allocation.
    #[inline]
    pub fn observe(&mut self, ev: &NormalizedEvent) {
        self.lag.observe(ev);
    }

    /// Queues one snapshot per venue that produced exchange-timestamped events this interval.
    pub fn publish_venue_stats(&mut self, ts_ms: i64, stats: &HashMap<VenueId, RaceStatsSnapshot>) {
        let mut venues: Vec<VenueId> = stats.keys().copied().collect();
        venues.sort_by_key(|v| v.as_u8());
        for venue in venues {
            let s = &stats[&venue];
            let Some(exchange_lag_p50_ms) = self.lag.take_p50_ms(venue) else {
                self.withheld_snapshots += 1;
                tracing::debug!(venue = %venue, "venue snapshot withheld: no exchange-timestamped events this interval");
                continue;
            };
            self.publish(VenueSnapshot {
                ts_ms,
                host: self.host.clone(),
                venue: venue.as_str().to_string(),
                accepted: s.accepted,
                dups: s.duplicates_dropped,
                dedup_pct: s.dedup_ratio * 100.0,
                parse_errors: s.parse_errors,
                parse_p50_us: s.parse_p50_us,
                // Zero when no duplicate pairs were raced yet: no latency was saved.
                saved_p95_us: s.saved_p95_us,
                exchange_lag_p50_ms,
            });
        }
    }

    /// Queues the guard's halt / notional / daily-PnL state. Call with the guard lock held only
    /// for this synchronous, non-blocking call.
    pub fn publish_risk(
        &mut self,
        ts_ms: i64,
        guard: &HardRiskGuard,
        venue: VenueId,
        symbol: SymbolId,
        now_mono_ns: u64,
    ) {
        let ledger = guard.ledger();
        let (Some(gross_e8), Some(net_e8)) =
            (ledger.gross_notional_e8(), ledger.signed_net_notional_e8())
        else {
            self.withheld_risk += 1;
            tracing::warn!("risk telemetry withheld: ledger notional overflowed i128");
            return;
        };
        let daily_pnl_e8 = guard
            .risk_context_for(venue, symbol, now_mono_ns)
            .daily_pnl_e8;
        let halt_reason = guard.halted_reason().map(|r| {
            if r.chars().count() > MAX_HALT_REASON_CHARS {
                let cut: String = r.chars().take(MAX_HALT_REASON_CHARS - 1).collect();
                format!("{cut}…")
            } else {
                r.to_string()
            }
        });
        self.publish(RiskState {
            ts_ms,
            host: self.host.clone(),
            halted: guard.is_halted(),
            halt_reason,
            gross_notional_usd: gross_e8 as f64 / SCALE_F64,
            net_notional_usd: net_e8 as f64 / SCALE_F64,
            daily_pnl_usd: daily_pnl_e8 as f64 / SCALE_F64,
        });
    }

    /// Queues the cumulative `BOTH`-side markout row for `venue`/`symbol` once every required
    /// horizon has at least one resolved fill.
    pub fn publish_markouts(
        &mut self,
        ts_ms: i64,
        venue: VenueId,
        symbol: &str,
        report: &MarkoutReport,
    ) {
        match markout_row(ts_ms, venue, symbol, report) {
            MarkoutRow::NoFills => {}
            MarkoutRow::Unresolved => self.withheld_markouts += 1,
            MarkoutRow::Ready(row) => self.publish(row),
        }
    }

    fn publish(&self, record: impl Into<TelemetryRecord>) {
        // Queue-full / closed drops are counted by the publisher and warned about off the hot path.
        if let Err(PublishError::Invalid(reason)) = self.publisher.try_publish(record) {
            tracing::warn!(reason, "telemetry record rejected before queueing");
        }
    }

    /// Flushes queued telemetry (bounded wait) and prints delivery accounting.
    pub async fn finish(self) {
        let s = self.publisher.shutdown(SHUTDOWN_FLUSH_DEADLINE).await;
        println!(
            "Telemetry: sent={} records in {} batches | queue_drops={} invalid={} failed_batches={} lost={} retries={} | withheld snapshots/markouts/risk={}/{}/{}",
            s.sent_records,
            s.sent_batches,
            s.dropped_queue_full + s.dropped_closed,
            s.rejected_invalid,
            s.failed_batches,
            s.lost_records,
            s.retries,
            self.withheld_snapshots,
            self.withheld_markouts,
            self.withheld_risk,
        );
    }
}

#[derive(Debug, PartialEq)]
enum MarkoutRow {
    NoFills,
    /// Fills exist but a required horizon has no resolved sample yet (unknown, not zero).
    Unresolved,
    Ready(MarkoutSummary),
}

/// Maps `venue`'s cumulative markout breakdown onto the Worker's `MarkoutSummaryInput`.
fn markout_row(ts_ms: i64, venue: VenueId, symbol: &str, report: &MarkoutReport) -> MarkoutRow {
    let Some(vb) = report
        .by_venue
        .iter()
        .find(|b| b.venue == venue && b.fill_count > 0)
    else {
        return MarkoutRow::NoFills;
    };
    let horizon = |ms: u64| {
        vb.horizons
            .iter()
            .find(|h| h.horizon_ms == ms && h.sample_count > 0)
    };
    let [h1, h10, h60] = TELEMETRY_MARKOUT_HORIZONS_MS;
    let (Some(h1), Some(h10), Some(h60)) = (horizon(h1), horizon(h10), horizon(h60)) else {
        return MarkoutRow::Unresolved;
    };
    MarkoutRow::Ready(MarkoutSummary {
        ts_ms,
        venue: venue.as_str().to_string(),
        symbol: symbol.to_string(),
        side: MarkoutSide::Both,
        fills: vb.fill_count,
        gross_edge_bps: h1.mean_gross_edge_bps,
        net_1s_bps: h1.mean_net_markout_bps,
        net_10s_bps: h10.mean_net_markout_bps,
        net_60s_bps: h60.mean_net_markout_bps,
        realized_pnl_usd: vb.realized_pnl_e8 as f64 / SCALE_F64,
    })
}

/// Resolves when the next telemetry tick is due; never resolves when telemetry is off.
/// Cancel-safe, so it can sit in a `tokio::select!` loop.
pub async fn tick(telemetry: &mut Option<LiveTelemetry>) {
    match telemetry {
        Some(t) => {
            t.interval.tick().await;
        }
        None => std::future::pending::<()>().await,
    }
}

/// Calibrated UTC wall-clock milliseconds (no `SystemTime::now()` syscall).
pub fn wall_ms(clock: &MonotonicClock) -> i64 {
    clock.now_pair().1 / 1_000_000
}

#[cfg(test)]
mod tests {
    use mm_core::{ClientOrderId, Fill, Price, Qty, Side};
    use mm_metrics::{MarkoutConfig, MarkoutEngine};

    use super::*;

    const SEC_NS: i64 = 1_000_000_000;

    fn px(v: f64) -> Price {
        Price::from_f64_checked(v).unwrap()
    }

    #[test]
    fn markout_row_waits_for_every_required_horizon_then_maps_bps_and_pnl() {
        let mut cfg = MarkoutConfig::default();
        cfg.horizons_ms.extend(TELEMETRY_MARKOUT_HORIZONS_MS);
        let mut engine = MarkoutEngine::new(cfg);
        let (venue, sym) = (VenueId::GateFutures, SymbolId(0));
        let t0 = 1_796_800_000 * SEC_NS;

        assert_eq!(
            markout_row(1, venue, "BTC-USDT", &engine.report()),
            MarkoutRow::NoFills
        );

        // Buy 1 @ 100.00 at mid 100.00 paying 0.01 USDT (= 1 bps of 100 notional).
        engine.on_mid_update(venue, sym, t0, px(100.0));
        engine.record_fill(Fill {
            client_order_id: ClientOrderId(1),
            exchange_order_id: None,
            venue,
            symbol: sym,
            side: Side::Bid,
            price: px(100.0),
            qty: Qty::from_f64_checked(1.0).unwrap(),
            fee_e8: 1_000_000,
            is_maker: false,
            fill_wall_ns: t0,
        });
        engine.on_mid_update(venue, sym, t0 + SEC_NS, px(100.01)); // +1 bps raw
        engine.on_mid_update(venue, sym, t0 + 10 * SEC_NS, px(100.02)); // +2 bps raw
        assert_eq!(
            markout_row(2, venue, "BTC-USDT", &engine.report()),
            MarkoutRow::Unresolved
        );

        engine.on_mid_update(venue, sym, t0 + 60 * SEC_NS, px(99.97)); // -3 bps raw
        let MarkoutRow::Ready(row) = markout_row(3, venue, "BTC-USDT", &engine.report()) else {
            panic!("all horizons resolved");
        };
        let close = |a: f64, b: f64| (a - b).abs() < 1e-6;
        assert_eq!(
            (row.ts_ms, row.venue.as_str(), row.symbol.as_str()),
            (3, "gate-futures", "BTC-USDT")
        );
        assert_eq!((row.side, row.fills), (MarkoutSide::Both, 1));
        assert!(close(row.gross_edge_bps, 0.0), "{row:?}");
        assert!(close(row.net_1s_bps, 0.0), "net = raw - 1bps fee: {row:?}");
        assert!(close(row.net_10s_bps, 1.0), "{row:?}");
        assert!(close(row.net_60s_bps, -4.0), "{row:?}");
        assert!(
            close(row.realized_pnl_usd, -0.01),
            "open long: realized = -fee: {row:?}"
        );
        assert!(TelemetryRecord::from(row).validate().is_ok());

        assert_eq!(
            markout_row(4, VenueId::OkxSwap, "BTC-USDT", &engine.report()),
            MarkoutRow::NoFills
        );
    }
}
