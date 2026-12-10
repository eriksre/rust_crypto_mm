//! CLI glue for structured logging flags and live control-plane telemetry.
//!
//! Live commands (`ingest`, `record`, `shadow`) hold an `Option<LiveTelemetry>`: `None` unless
//! `--telemetry-url`, `MM_TELEMETRY_URL` or `MM_CONTROL_PLANE_URL` is set. Per event they only call [`LiveTelemetry::observe`]
//! (one array write); on each telemetry tick they hand over engine stats, which are converted into
//! Worker records and queued without blocking.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::OnceLock;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use clap::Args;
use mm_core::{MonotonicClock, NormalizedEvent, RiskGuard, SCALE, SymbolId, VenueId};
use mm_ingest::RaceStatsSnapshot;
use mm_metrics::MarkoutReport;
use mm_risk::HardRiskGuard;
use mm_telemetry::logging::{LogConfig, LogFormat, LogGuard, OPERATOR_TARGET};
use mm_telemetry::schema::utf16_len;
use mm_telemetry::{
    ApiToken, ControlPlaneEndpoint, ExchangeLagWindow, MarkoutSide, MarkoutSummary, PublishError,
    RiskState, TelemetryConfig, TelemetryPublisher, TelemetryRecord, VenueSnapshot,
};

/// Environment fallback for `--log-file`; an empty value means unset.
pub const LOG_FILE_ENV: &str = "MM_LOG_FILE";

/// Global logging flags (valid before or after the subcommand).
#[derive(Args, Debug, Clone)]
pub struct LogArgs {
    /// Log format: `text` (human-readable) or `json` (one JSON object per line).
    #[arg(long, global = true, env = "MM_LOG_FORMAT", default_value = "text")]
    pub log_format: LogFormat,

    /// Append logs to this file (via a non-blocking background writer) instead of stderr.
    /// Defaults to MM_LOG_FILE when that is set and non-empty.
    #[arg(long, global = true)]
    pub log_file: Option<PathBuf>,
}

impl LogArgs {
    /// Where logs go: `--log-file`, else a non-empty `MM_LOG_FILE`, else stderr.
    pub fn resolve(&self) -> LogConfig {
        LogConfig {
            format: self.log_format,
            file: self.log_file.clone().or_else(|| {
                std::env::var_os(LOG_FILE_ENV)
                    .filter(|v| !v.is_empty())
                    .map(PathBuf::from)
            }),
        }
    }
}

/// How a live command prints its periodic status heartbeat and summary lines.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatusOutput {
    /// A human-readable line on stdout (`--log-format text`).
    Text,
    /// One structured `info` event on [`mm_telemetry::logging::OPERATOR_TARGET`]
    /// (`--log-format json`), which the default filter shows without `RUST_LOG`.
    Structured,
}

impl StatusOutput {
    pub fn for_format(format: LogFormat) -> Self {
        match format {
            LogFormat::Text => Self::Text,
            LogFormat::Json => Self::Structured,
        }
    }

    /// The status output for the log format [`init_logging`] installed: `Text` until it runs
    /// (unit tests). For code that cannot take the command's `status`, such as
    /// [`LiveTelemetry`], whose launch and finish lines must follow `--log-format` too.
    pub fn installed() -> Self {
        INSTALLED_STATUS.get().copied().unwrap_or(Self::Text)
    }
}

/// Set once by [`init_logging`], beside the process-wide subscriber it mirrors.
static INSTALLED_STATUS: OnceLock<StatusOutput> = OnceLock::new();

/// Installs the global subscriber; keep the guard alive until exit so queued lines flush.
pub fn init_logging(cfg: &LogConfig) -> Result<LogGuard> {
    let guard = mm_telemetry::logging::init(cfg).context("failed to initialise logging")?;
    // Only one subscriber can be installed per process, so this runs at most once.
    if INSTALLED_STATUS
        .set(StatusOutput::for_format(cfg.format))
        .is_err()
    {
        bail!("logging was initialised twice");
    }
    Ok(guard)
}

/// Reports a failed command once per destination: as a structured log line when logs are JSON or
/// go to a file, and as plain `Error: ...` on stderr unless stderr is itself the JSONL stream that
/// already carries it.
pub fn report_failure(cfg: &LogConfig, err: &anyhow::Error) {
    let structured = cfg.file.is_some() || cfg.format == LogFormat::Json;
    let logged = structured && tracing::enabled!(tracing::Level::ERROR);
    if logged {
        tracing::error!(error = format!("{err:#}"), "mm command failed");
    }
    let stderr_is_jsonl = cfg.format == LogFormat::Json && cfg.file.is_none();
    if !(logged && stderr_is_jsonl) {
        eprintln!("Error: {err:?}");
    }
}

/// Primary environment variable for the control-plane Worker base URL.
pub const TELEMETRY_URL_ENV: &str = "MM_TELEMETRY_URL";
/// Alias used by the research and probe scripts (`scripts/lib/common.sh`).
pub const CONTROL_PLANE_URL_ENV: &str = "MM_CONTROL_PLANE_URL";

/// A control-plane URL and where it came from (named in configuration errors).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ControlPlaneUrl {
    pub url: String,
    pub source: String,
}

/// The Worker base URL: `flag` if given, else `MM_TELEMETRY_URL`, else `MM_CONTROL_PLANE_URL`.
/// Empty values count as unset; the two variables set to different URLs is an error.
pub fn control_plane_url(flag: Option<&str>, flag_name: &str) -> Result<Option<ControlPlaneUrl>> {
    let env = |name: &str| -> Result<Option<String>> {
        match std::env::var(name) {
            Ok(v) if v.trim().is_empty() => Ok(None),
            Ok(v) => Ok(Some(v)),
            Err(std::env::VarError::NotPresent) => Ok(None),
            Err(std::env::VarError::NotUnicode(_)) => Err(anyhow!("{name} is not valid UTF-8")),
        }
    };
    resolve_control_plane_url(
        flag,
        flag_name,
        env(TELEMETRY_URL_ENV)?,
        env(CONTROL_PLANE_URL_ENV)?,
    )
}

fn resolve_control_plane_url(
    flag: Option<&str>,
    flag_name: &str,
    telemetry_env: Option<String>,
    control_plane_env: Option<String>,
) -> Result<Option<ControlPlaneUrl>> {
    let found = |url: String, source: &str| {
        Some(ControlPlaneUrl {
            url,
            source: source.to_string(),
        })
    };
    if let Some(url) = flag {
        return Ok(found(url.to_string(), flag_name));
    }
    match (telemetry_env, control_plane_env) {
        (Some(a), Some(b)) if a.trim() != b.trim() => bail!(
            "{TELEMETRY_URL_ENV} and {CONTROL_PLANE_URL_ENV} are both set but differ; unset one or pass {flag_name}"
        ),
        (Some(url), _) => Ok(found(url, TELEMETRY_URL_ENV)),
        (None, Some(url)) => Ok(found(url, CONTROL_PLANE_URL_ENV)),
        (None, None) => Ok(None),
    }
}

/// Optional live telemetry to the Cloudflare control plane.
#[derive(Args, Debug, Clone)]
pub struct TelemetryArgs {
    /// Control-plane Worker base URL (e.g. https://mm-control-plane.<sub>.workers.dev), else
    /// MM_TELEMETRY_URL or MM_CONTROL_PLANE_URL. Enables telemetry; requires MM_API_TOKEN
    /// (>= 16 chars) in the environment and --host.
    #[arg(long)]
    pub telemetry_url: Option<String>,

    /// Host label attached to telemetry rows (e.g. mm-tokyo-1). Required with --telemetry-url.
    #[arg(long, env = "MM_HOST")]
    pub host: Option<String>,

    /// Seconds between telemetry snapshots (1..=86400).
    #[arg(long, default_value_t = 10, value_parser = clap::value_parser!(u64).range(1..=86_400))]
    pub telemetry_interval_secs: u64,
}

/// Validated telemetry settings; nothing is spawned or connected yet.
pub struct TelemetryPlan {
    endpoint: ControlPlaneEndpoint,
    token: ApiToken,
    host: String,
    period: Duration,
}

impl TelemetryArgs {
    /// Validates every telemetry setting without side effects, so a live command can fail closed
    /// before opening files or connections. `None` when no control-plane URL is configured.
    pub fn plan(&self) -> Result<Option<TelemetryPlan>> {
        let Some(ControlPlaneUrl { url, source }) =
            control_plane_url(self.telemetry_url.as_deref(), "--telemetry-url")?
        else {
            return Ok(None);
        };
        let endpoint = ControlPlaneEndpoint::parse(&url)
            .with_context(|| format!("telemetry URL from {source}"))?;
        let token = ApiToken::from_env()?;
        let host = self
            .host
            .as_deref()
            .map(str::trim)
            .filter(|h| !h.is_empty())
            .with_context(|| {
                format!("--host (or MM_HOST) is required when telemetry is enabled (by {source})")
            })?
            .to_string();
        if utf16_len(&host) > MAX_HOST_LEN {
            bail!("--host must be at most {MAX_HOST_LEN} characters");
        }
        Ok(Some(TelemetryPlan {
            endpoint,
            token,
            host,
            period: Duration::from_secs(self.telemetry_interval_secs),
        }))
    }
}

/// Markout horizons the Worker schema needs (`net_1s_bps`, `net_10s_bps`, `net_60s_bps`).
pub const TELEMETRY_MARKOUT_HORIZONS_MS: [u64; 3] = [1_000, 10_000, 60_000];

/// Leaves room for one full HTTP timeout plus the retry backoff after it, so a single slow
/// request cannot use up the whole flush.
const SHUTDOWN_FLUSH_DEADLINE: Duration =
    TelemetryConfig::DEFAULT_HTTP_TIMEOUT.saturating_add(Duration::from_secs(2));
const MAX_HOST_LEN: usize = 128;
/// Worker limit on `halt_reason`, in UTF-16 code units (JavaScript string length).
const MAX_HALT_REASON_UNITS: usize = 512;
const SCALE_F64: f64 = SCALE as f64;

pub struct LiveTelemetry {
    publisher: TelemetryPublisher,
    /// How the launch and delivery-accounting lines are written (`--log-format`).
    status: StatusOutput,
    host: String,
    interval: tokio::time::Interval,
    lag: ExchangeLagWindow,
    /// Rows not sent because a required value was unknown this interval (never faked as 0).
    withheld_snapshots: u64,
    withheld_markouts: u64,
    withheld_risk: u64,
}

impl LiveTelemetry {
    /// [`TelemetryArgs::plan`] then [`LiveTelemetry::launch`] in one step. Commands with fallible
    /// setup of their own should call the two separately, launching last.
    pub fn start(args: &TelemetryArgs) -> Result<Option<Self>> {
        args.plan()?.map(Self::launch).transpose()
    }

    /// Starts the publisher for an already validated plan.
    pub fn launch(plan: TelemetryPlan) -> Result<Self> {
        let TelemetryPlan {
            endpoint,
            token,
            host,
            period,
        } = plan;
        let publisher = TelemetryPublisher::spawn(TelemetryConfig::new(endpoint.clone(), token))
            .context("failed to start telemetry publisher")?;
        let mut interval = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        let status = StatusOutput::installed();
        match status {
            StatusOutput::Text => println!(
                "Telemetry: publishing to {} as host '{}' every {}s",
                endpoint.base(),
                host,
                period.as_secs()
            ),
            StatusOutput::Structured => tracing::info!(
                target: OPERATOR_TARGET,
                endpoint = %endpoint.base(),
                host = %host,
                interval_s = period.as_secs(),
                "telemetry publishing"
            ),
        }
        Ok(Self {
            publisher,
            status,
            host,
            interval,
            lag: ExchangeLagWindow::new(),
            withheld_snapshots: 0,
            withheld_markouts: 0,
            withheld_risk: 0,
        })
    }

    /// Per-event hook: records exchange-to-wire lag. O(1), no allocation.
    #[inline]
    pub fn observe(&mut self, ev: &NormalizedEvent) {
        self.lag.observe(ev);
    }

    /// Queues one snapshot per venue that produced exchange-timestamped events this interval.
    ///
    /// `stats` must come from [`mm_ingest::RacerHandle::take_interval_snapshot`] (or the final
    /// [`mm_ingest::RacerHandle::shutdown`]): `parse_p50_us` and `saved_p95_us` are taken from
    /// the snapshot's `interval`, so they describe this telemetry interval rather than a lifetime
    /// average that hides a spike after hours of uptime. Counters stay cumulative.
    pub fn publish_venue_stats(&mut self, ts_ms: i64, stats: &HashMap<VenueId, RaceStatsSnapshot>) {
        let mut venues: Vec<VenueId> = stats.keys().copied().collect();
        venues.sort_by_key(|v| v.as_u8());
        for venue in venues {
            if let Some(snapshot) = self.venue_snapshot(ts_ms, venue, &stats[&venue]) {
                self.publish(snapshot);
            }
        }
    }

    /// The Worker row for `venue`, or `None` (counted) when a required value is unknown this
    /// interval: no exchange-timestamped event (lag) or no parsed event (parse latency).
    fn venue_snapshot(
        &mut self,
        ts_ms: i64,
        venue: VenueId,
        s: &RaceStatsSnapshot,
    ) -> Option<VenueSnapshot> {
        // Taken first so the lag window restarts every interval, published or not.
        let lag = self.lag.take_p50_ms(venue);
        let (Some(exchange_lag_p50_ms), Some(parse_p50_us)) = (lag, s.interval.parse_p50_us) else {
            self.withheld_snapshots += 1;
            tracing::debug!(
                venue = %venue,
                has_lag = lag.is_some(),
                parse_samples = s.interval.parse_samples,
                "venue snapshot withheld: no exchange-timestamped or parsed events this interval"
            );
            return None;
        };
        Some(VenueSnapshot {
            ts_ms,
            host: self.host.clone(),
            venue: venue.as_str().to_string(),
            accepted: s.accepted,
            dups: s.duplicates_dropped,
            dedup_pct: s.dedup_ratio * 100.0,
            parse_errors: s.parse_errors,
            parse_p50_us,
            // Zero when no duplicate pair was raced this interval: no latency was saved.
            saved_p95_us: s.interval.saved_p95_us.unwrap_or(0.0),
            exchange_lag_p50_ms,
        })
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
        let halt_reason = guard.halted_reason().map(halt_reason_for_wire);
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

    /// Flushes queued telemetry (bounded wait) and reports delivery accounting.
    pub async fn finish(self) {
        let s = self.publisher.shutdown(SHUTDOWN_FLUSH_DEADLINE).await;
        let queue_drops = s.dropped_queue_full + s.dropped_closed;
        match self.status {
            StatusOutput::Text => println!(
                "Telemetry: sent={} records in {} batches | queue_drops={} invalid={} failed_batches={} lost={} retries={} | withheld snapshots/markouts/risk={}/{}/{}",
                s.sent_records,
                s.sent_batches,
                queue_drops,
                s.rejected_invalid,
                s.failed_batches,
                s.lost_records,
                s.retries,
                self.withheld_snapshots,
                self.withheld_markouts,
                self.withheld_risk,
            ),
            StatusOutput::Structured => tracing::info!(
                target: OPERATOR_TARGET,
                sent_records = s.sent_records,
                sent_batches = s.sent_batches,
                queue_drops,
                invalid = s.rejected_invalid,
                failed_batches = s.failed_batches,
                lost = s.lost_records,
                retries = s.retries,
                withheld_snapshots = self.withheld_snapshots,
                withheld_markouts = self.withheld_markouts,
                withheld_risk = self.withheld_risk,
                "telemetry delivery"
            ),
        }
    }
}

/// `reason` cut to the Worker's [`MAX_HALT_REASON_UNITS`] UTF-16 code units, ending in `…` when
/// cut, so a long kill-switch reason never gets the halt record itself rejected.
fn halt_reason_for_wire(reason: &str) -> String {
    if utf16_len(reason) <= MAX_HALT_REASON_UNITS {
        return reason.to_string();
    }
    let budget = MAX_HALT_REASON_UNITS - '…'.len_utf16();
    let mut units = 0;
    let mut cut = String::new();
    for c in reason.chars() {
        units += c.len_utf16();
        if units > budget {
            break;
        }
        cut.push(c);
    }
    cut.push('…');
    cut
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

    fn race_snapshot(interval: mm_ingest::IntervalLatency) -> RaceStatsSnapshot {
        RaceStatsSnapshot {
            accepted: 1_000,
            duplicates_dropped: 900,
            seq_gaps: 0,
            parse_errors: 0,
            control_frames: 0,
            channel_dropped: 0,
            shard_churns: 0,
            stream_cap_bypassed: 0,
            dedup_ratio: 0.47,
            conn_wins: vec![600, 400],
            saved_samples: 900,
            saved_p50_us: 250.0,
            saved_p95_us: 300.0,
            saved_p99_us: 310.0,
            saved_max_us: 320.0,
            // Lifetime: hours of calm parsing.
            parse_p50_us: 2.0,
            parse_p99_us: 3.0,
            interval,
        }
    }

    #[tokio::test]
    async fn venue_rows_carry_this_intervals_latency_and_an_interval_without_parses_is_withheld() {
        let mut telemetry = LiveTelemetry::launch(TelemetryPlan {
            endpoint: ControlPlaneEndpoint::parse("http://127.0.0.1:9").unwrap(),
            token: ApiToken::new("test-token-0123456789abcdef").unwrap(),
            host: "mm-test".into(),
            period: Duration::from_secs(10),
        })
        .unwrap();
        let venue = VenueId::BinanceFutures;
        let observe = |t: &mut LiveTelemetry| {
            let mut timings = mm_core::EventTimings::from_wire(1, 1_796_800_000_005_000_000, 0);
            timings.exchange_ts_ns = 1_796_800_000_000_000_000;
            t.observe(&NormalizedEvent {
                venue,
                symbol: SymbolId(0),
                seq: 1,
                timings,
                payload: mm_core::MarketEvent::Bbo {
                    bid_px: SCALE,
                    bid_qty: SCALE,
                    ask_px: 2 * SCALE,
                    ask_qty: SCALE,
                },
            });
        };

        // A spike interval: the row reports it, not the calm lifetime median.
        observe(&mut telemetry);
        let spike = mm_ingest::IntervalLatency {
            parse_samples: 20,
            parse_p50_us: Some(5_000.0),
            parse_p99_us: Some(5_100.0),
            saved_samples: 10,
            saved_p50_us: Some(39_000.0),
            saved_p95_us: Some(40_000.0),
        };
        let row = telemetry
            .venue_snapshot(1, venue, &race_snapshot(spike))
            .expect("lag and parse latency are known");
        assert_eq!((row.parse_p50_us, row.saved_p95_us), (5_000.0, 40_000.0));
        assert_eq!(
            (row.accepted, row.dups),
            (1_000, 900),
            "counters stay cumulative"
        );

        // No duplicate raced this interval: nothing was saved.
        observe(&mut telemetry);
        let no_dups = mm_ingest::IntervalLatency {
            saved_samples: 0,
            saved_p50_us: None,
            saved_p95_us: None,
            ..spike
        };
        let row = telemetry
            .venue_snapshot(2, venue, &race_snapshot(no_dups))
            .unwrap();
        assert_eq!(row.saved_p95_us, 0.0);

        // No parsed event this interval: unknown, withheld rather than sent as 0 or as the
        // lifetime value.
        observe(&mut telemetry);
        let row = telemetry.venue_snapshot(3, venue, &race_snapshot(Default::default()));
        assert!(row.is_none(), "{row:?}");
        assert_eq!(telemetry.withheld_snapshots, 1);
    }

    #[test]
    fn long_halt_reasons_are_cut_to_the_workers_utf16_limit() {
        let risk = |reason: String| {
            TelemetryRecord::from(mm_telemetry::RiskState {
                ts_ms: 1_796_800_000_000,
                host: "mm-test".into(),
                halted: true,
                halt_reason: Some(reason),
                gross_notional_usd: 0.0,
                net_notional_usd: 0.0,
                daily_pnl_usd: 0.0,
            })
        };
        // Each emoji is one `char` but two UTF-16 units.
        for raw in [
            "🚨".repeat(600),
            "x".repeat(600),
            format!("{}🚨", "x".repeat(511)),
        ] {
            let wire = halt_reason_for_wire(&raw);
            assert!(
                utf16_len(&wire) <= MAX_HALT_REASON_UNITS,
                "{} units",
                utf16_len(&wire)
            );
            assert!(wire.ends_with('…'));
            assert!(risk(wire).validate().is_ok());
        }
        assert_eq!(halt_reason_for_wire("daily loss limit"), "daily loss limit");
    }

    #[test]
    fn control_plane_url_falls_back_to_either_env_name_and_rejects_conflicts() {
        let url = |u: &str| Some(u.to_string());
        let resolve = |flag, a, b| resolve_control_plane_url(flag, "--url", a, b);
        assert_eq!(resolve(None, None, None).unwrap(), None);
        let got = resolve(None, None, url("https://cp.example.workers.dev"))
            .unwrap()
            .unwrap();
        assert_eq!(
            (got.url.as_str(), got.source.as_str()),
            ("https://cp.example.workers.dev", CONTROL_PLANE_URL_ENV)
        );
        let got = resolve(
            Some("https://flag.example"),
            url("https://a"),
            url("https://b"),
        )
        .unwrap()
        .unwrap();
        assert_eq!(got.source, "--url", "an explicit flag wins over both");
        assert!(resolve(None, url("https://a"), url("https://b")).is_err());
        let same = resolve(None, url("https://a"), url("https://a"))
            .unwrap()
            .unwrap();
        assert_eq!(same.source, TELEMETRY_URL_ENV);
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
