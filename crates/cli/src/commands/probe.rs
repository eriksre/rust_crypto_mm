//! `mm probe`: endpoint discovery, WS racing, long-tail market scanning, exec-surface modeling.

use std::collections::{HashMap, HashSet};
use std::fmt::Display;
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use clap::{Args, Subcommand};
use mm_core::{MonotonicClock, VenueId};
use mm_ingest::adapter_for_venue;
use mm_probe::auth::bybit::{BYBIT_KEY_ENV, BYBIT_SECRET_ENV, BybitAuthConfig, BybitAuthVenue};
use mm_probe::auth::gate::{GATE_KEY_ENV, GATE_SECRET_ENV, GateAuthConfig, GateAuthVenue};
use mm_probe::auth::guard::{MAX_ORDER_NOTIONAL_CEILING, MIN_DISTANCE_BPS};
use mm_probe::auth::hyperliquid::{HlAuthConfig, HlAuthVenue, HlCredentials};
use mm_probe::auth::secrets::ApiKeyPair;
use mm_probe::auth::{
    AuthProbeConfig, AuthProbeReport, AuthVenue, ProbeStatus, Scenario, run_auth_probe,
};
use mm_probe::aws::AwsRanges;
use mm_probe::catalog::{Candidate, EndpointRole, builtin_candidates, parse_candidates};
use mm_probe::endpoints::{
    EndpointProbeConfig, EndpointReport, PinnedAddr, ProbeContext, probe_endpoints,
};
use mm_probe::exec::{ExecModelConfig, VenueExecReport, parse_paths_file, run_exec_model};
use mm_probe::fingerprint::Edge;
use mm_probe::markets::{
    MarketScanConfig, MarketsReport, ScoreParams, default_base_url, parse_base_url, scan_markets,
};
use mm_probe::race::{ContenderOptions, RaceConfig, RaceReport, build_contenders, run_race};
use mm_probe::resolve::AddrFamily;
use mm_probe::search::{DEFAULT_WORDS, SearchConfig, SearchReport, dns_search, parse_wordlist};
use mm_probe::stats::NsSummary;
use mm_probe::target::{Target, redact_url_arg};
use serde::Serialize;

use crate::common::{ShutdownSignal, build_symbol_registry, resolve_venues};

/// Clap parser for counts, limits, and durations where `0` has no meaning.
fn positive<T>(s: &str) -> Result<T, String>
where
    T: FromStr + PartialOrd + From<u8>,
    T::Err: Display,
{
    let v: T = s.parse().map_err(|e: T::Err| e.to_string())?;
    if v < T::from(1u8) {
        return Err("must be at least 1".to_string());
    }
    Ok(v)
}

#[derive(Args, Debug)]
pub struct ProbeArgs {
    #[command(subcommand)]
    pub command: ProbeCommand,
}

#[derive(Subcommand, Debug)]
pub enum ProbeCommand {
    /// Resolve every IP behind primary + alternate/MM/WS-API/regional hosts and fingerprint each
    /// (TCP, TLS, warm HTTPS TTFB, WS upgrade, edge/PoP, AWS region, rate limits, clock offset).
    Endpoints(EndpointsArgs),
    /// Race N endpoints or pinned IPs for one venue live; report who delivers each event first.
    #[command(name = "ws-race")]
    WsRace(WsRaceArgs),
    /// Scan perp markets directly on each venue's API and rank long-tail maker/taker opportunities.
    Markets(MarketsArgs),
    /// Model order-entry surfaces: REST vs WS-API RTT, single vs batch, rate limits, server clock.
    #[command(name = "exec-model")]
    ExecModel(ExecModelArgs),
}

#[derive(Args, Debug)]
pub struct OutputArgs {
    /// Print the full JSON report to stdout instead of tables.
    #[arg(long)]
    pub json: bool,
    /// Also write the JSON report to this file, or into this directory as `<command>-<UTC>.json`.
    #[arg(long)]
    pub out: Option<PathBuf>,
    /// Vantage label stored in the report (e.g. `tokyo-apne1a-c7a`).
    #[arg(long)]
    pub vantage: Option<String>,
}

#[derive(Args, Debug)]
pub struct EndpointsArgs {
    /// Venues or presets (`all`, `leaders`, `long-tail`) for the built-in catalog and DNS search.
    #[arg(long, value_delimiter = ',', default_value = "all")]
    pub venues: Vec<String>,
    /// Extra candidate files (`.txt`: `URL` or `VENUE URL` per line; `.yaml`: list of entries).
    #[arg(long)]
    pub candidates: Vec<PathBuf>,
    /// Skip the built-in catalog (probe only `--candidates` / `--search` hits).
    #[arg(long)]
    pub no_builtin: bool,
    /// Only built-in entries with these roles (e.g. `primary,market_maker,ws_api`).
    #[arg(long, value_delimiter = ',')]
    pub roles: Vec<String>,
    /// DNS-search `<word>.<venue domain>` for undocumented hosts and probe the ones that resolve.
    #[arg(long)]
    pub search: bool,
    /// Wordlist for `--search` (one DNS label per line); default is the built-in list.
    #[arg(long)]
    pub wordlist: Option<PathBuf>,
    /// Samples per stage per IP.
    #[arg(long, default_value_t = 5, value_parser = positive::<u32>)]
    pub samples: u32,
    /// DNS lookups per host (union of all answers).
    #[arg(long, default_value_t = 3, value_parser = positive::<u32>)]
    pub dns_rounds: u32,
    /// Address family: v4, v6, any.
    #[arg(long, default_value = "v4")]
    pub family: AddrFamily,
    /// Maximum IP probes in flight.
    #[arg(long, default_value_t = 16, value_parser = positive::<usize>)]
    pub concurrency: usize,
    /// Per-stage timeout in milliseconds.
    #[arg(long, default_value_t = 3000, value_parser = positive::<u64>)]
    pub timeout_ms: u64,
    /// Maximum IPs probed per host.
    #[arg(long, default_value_t = 16, value_parser = positive::<usize>)]
    pub max_ips: usize,
    /// Skip WebSocket upgrade timing.
    #[arg(long)]
    pub no_ws_upgrade: bool,
    /// Pin hosts to addresses instead of DNS: `host=ip[:port][;ip...]` (repeatable).
    #[arg(long)]
    pub resolve: Vec<String>,
    /// AWS ip-ranges.json path, or `download` to fetch it, to label IPs with region/service.
    #[arg(long)]
    pub aws_ranges: Option<String>,
    #[command(flatten)]
    pub output: OutputArgs,
}

#[derive(Args, Debug)]
pub struct WsRaceArgs {
    /// Venue to race (one).
    #[arg(long)]
    pub venue: String,
    /// Canonical symbols (e.g. BTC-USDT).
    #[arg(long, value_delimiter = ',', default_value = "BTC-USDT")]
    pub symbols: Vec<String>,
    /// Which of the adapter's stream URLs to race (Binance futures: 0 = book/BBO, 1 = trades).
    #[arg(long, default_value_t = 0)]
    pub url_index: usize,
    /// Alternate `host[:port]`s serving the same path (e.g. fstream-mm.binance.com).
    #[arg(long, value_delimiter = ',')]
    pub alt_hosts: Vec<String>,
    /// Fully custom WS URL (subscriptions still come from the venue adapter); repeatable.
    /// Not comma-split: query strings may contain commas.
    #[arg(long)]
    pub urls: Vec<String>,
    /// Do not include the adapter's primary endpoint.
    #[arg(long)]
    pub no_primary: bool,
    /// One contender per resolved IP of each endpoint host (SNI/Host unchanged).
    #[arg(long)]
    pub fanout_ips: bool,
    #[arg(long, default_value = "v4")]
    pub family: AddrFamily,
    #[arg(long, default_value_t = 8, value_parser = positive::<usize>)]
    pub max_ips: usize,
    /// Independent connections per endpoint/IP.
    #[arg(long, default_value_t = 1, value_parser = positive::<usize>)]
    pub conns_per_endpoint: usize,
    #[arg(long, default_value_t = 30, value_parser = positive::<u64>)]
    pub seconds: u64,
    /// How long an event waits for slower contenders before it is attributed.
    #[arg(long, default_value_t = 5000, value_parser = positive::<u64>)]
    pub settle_ms: u64,
    #[command(flatten)]
    pub output: OutputArgs,
}

#[derive(Args, Debug)]
pub struct MarketsArgs {
    /// Venues to rank (presets drop spot venues, which have no perp scanner).
    #[arg(long, value_delimiter = ',', default_value = "all")]
    pub venues: Vec<String>,
    /// Do not add leader venues as an unranked reference set.
    #[arg(long)]
    pub no_leader_reference: bool,
    #[arg(long, default_value_t = 15_000, value_parser = positive::<u64>)]
    pub timeout_ms: u64,
    /// Per-symbol book requests per venue lacking a bulk BBO endpoint (top by volume).
    #[arg(long, default_value_t = 60)]
    pub book_limit: usize,
    #[arg(long, default_value_t = 4, value_parser = positive::<usize>)]
    pub book_concurrency: usize,
    /// REST base override `venue=https://host` (alternate/regional host), repeatable.
    #[arg(long)]
    pub base_url: Vec<String>,
    /// Share of 24h volume a maker could capture, for the USD/day capacity estimate.
    #[arg(long, default_value_t = 0.01)]
    pub participation: f64,
    #[arg(long, default_value_t = 250_000)]
    pub min_volume_usd: i64,
    #[arg(long, default_value_t = 1)]
    pub min_leader_overlap: u32,
    /// Exclude books wider than this from ranking (volume on a 40%-wide book is not capturable).
    #[arg(long, default_value_t = 200.0)]
    pub max_spread_bps: f64,
    /// Exclude markets priced further than this from the leader median (dislocated or a
    /// different token sharing the ticker).
    #[arg(long, default_value_t = 500.0)]
    pub max_leader_basis_bps: f64,
    /// Rows per ranking table.
    #[arg(long, default_value_t = 25)]
    pub top: usize,
    #[command(flatten)]
    pub output: OutputArgs,
}

#[derive(Args, Debug)]
pub struct ExecModelArgs {
    #[arg(long, value_delimiter = ',', default_value = "all")]
    pub venues: Vec<String>,
    /// Samples per stage (default 5), or per auth-probe scenario with --auth-probe (default 20).
    #[arg(long, value_parser = positive::<u32>)]
    pub samples: Option<u32>,
    #[arg(long, default_value_t = 3000, value_parser = positive::<u64>)]
    pub timeout_ms: u64,
    #[arg(long, default_value = "v4")]
    pub family: AddrFamily,
    #[arg(long, default_value_t = 16, value_parser = positive::<usize>)]
    pub concurrency: usize,
    /// Send unsigned, key-less requests to documented order paths to observe status, rejection
    /// RTT, and rate-limit headers. Cannot place orders. Stops a venue on 429/418.
    #[arg(long)]
    pub reject_probes: bool,
    #[arg(long, default_value_t = 2, value_parser = positive::<u32>)]
    pub reject_samples: u32,
    /// Extra paths to reject-probe: `VENUE METHOD URL` per line.
    #[arg(long)]
    pub paths: Option<PathBuf>,
    #[arg(long)]
    pub aws_ranges: Option<String>,
    /// Pin hosts to addresses instead of DNS: `host=ip[:port][;ip...]` (repeatable), e.g.
    /// `fx-api.gateio.ws=52.69.217.12` (same-AZ Gate gateway, M-011).
    #[arg(long)]
    pub resolve: Vec<String>,
    #[command(flatten)]
    pub auth: AuthProbeArgs,
    #[command(flatten)]
    pub output: OutputArgs,
}

/// `--auth-probe`: places and cancels REAL post-only orders far from the market.
#[derive(Args, Debug)]
pub struct AuthProbeArgs {
    /// Measure authenticated order entry with real post-only orders >= 15% from the touch on
    /// keyed venues (gate-futures, bybit-linear, hyperliquid). Needs --confirm-far-from-mid and
    /// --auth-symbol; keys come from GATE_API_KEY/GATE_API_SECRET, BYBIT_API_KEY/BYBIT_API_SECRET,
    /// HL_API_WALLET_PRIVATE_KEY/HL_ACCOUNT_ADDRESS (the names `mmkeys.py write-env` exports).
    /// Every probe order is cancelled on exit, including Ctrl-C.
    #[arg(long)]
    pub auth_probe: bool,
    /// Acknowledge that --auth-probe places real orders (post-only, far from the market).
    #[arg(long)]
    pub confirm_far_from_mid: bool,
    /// Canonical `BASE-QUOTE` symbol to probe (e.g. DOGE-USDT). The account must have no other
    /// open orders on it: cleanup cancels everything on this symbol.
    #[arg(long)]
    pub auth_symbol: Option<String>,
    /// Distance from the same-side touch, percent. Hard floor 15.
    #[arg(long, default_value_t = 20.0, value_parser = distance_pct)]
    pub distance_pct: f64,
    /// Per-order notional cap in quote units (USDT/USDC), at most 100.
    #[arg(long, default_value_t = 25, value_parser = notional_cap)]
    pub max_order_notional: i64,
    /// Refuse a quote older than this (venue stamp vs local clock, and local fetch age).
    #[arg(long, default_value_t = 3000, value_parser = positive::<u64>)]
    pub max_bbo_age_ms: u64,
    /// Pause between probe steps.
    #[arg(long, default_value_t = 100)]
    pub pace_ms: u64,
    /// Scenarios (default all): rest_single, rest_batch, ws_single, ws_batch, amend,
    /// cancel_replace, rate_limit_cost.
    #[arg(long, value_delimiter = ',')]
    pub auth_scenarios: Vec<Scenario>,
    /// Batch sizes for the batch and rate-limit scenarios.
    #[arg(long, value_delimiter = ',', default_value = "2,5", value_parser = batch_size)]
    pub batch_sizes: Vec<usize>,
    /// REST base override `venue=URL` (e.g. `hyperliquid=https://api.hyperliquid.xyz`,
    /// `bybit-linear=https://api.bytick.com`), repeatable.
    #[arg(long)]
    pub auth_rest_base: Vec<String>,
    /// WS order-API override `venue=URL` (e.g. `bybit-linear=wss://stream.bytick.com/v5/trade`).
    #[arg(long)]
    pub auth_ws_url: Vec<String>,
}

fn distance_pct(s: &str) -> Result<f64, String> {
    let v: f64 = s.parse().map_err(|e| format!("{e}"))?;
    let floor = MIN_DISTANCE_BPS as f64 / 100.0;
    if !v.is_finite() || v < floor || v > 90.0 {
        return Err(format!("must be between {floor} and 90 percent"));
    }
    Ok(v)
}

fn notional_cap(s: &str) -> Result<i64, String> {
    let v: i64 = s.parse().map_err(|e| format!("{e}"))?;
    if !(1..=MAX_ORDER_NOTIONAL_CEILING).contains(&v) {
        return Err(format!("must be 1..={MAX_ORDER_NOTIONAL_CEILING}"));
    }
    Ok(v)
}

fn batch_size(s: &str) -> Result<usize, String> {
    let v: usize = s.parse().map_err(|e| format!("{e}"))?;
    if !(2..=10).contains(&v) {
        return Err("batch sizes must be 2..=10".into());
    }
    Ok(v)
}

pub async fn run(args: ProbeArgs) -> Result<()> {
    match args.command {
        ProbeCommand::Endpoints(a) => run_endpoints(a).await,
        ProbeCommand::WsRace(a) => run_ws_race(a).await,
        ProbeCommand::Markets(a) => run_markets(a).await,
        ProbeCommand::ExecModel(a) => run_exec(a).await,
    }
}

// ------------------------------------------------------------------------------ output

#[derive(Serialize)]
struct Envelope<'a, T: Serialize> {
    tool: &'static str,
    version: &'static str,
    command: &'static str,
    argv: Vec<String>,
    vantage: Option<&'a str>,
    started_utc_ns: i64,
    finished_utc_ns: i64,
    report: &'a T,
}

/// Reads a small input file off the async worker threads.
async fn read_text(path: &Path) -> Result<String> {
    let owned = path.to_path_buf();
    tokio::task::spawn_blocking(move || std::fs::read_to_string(owned))
        .await
        .context("file read task panicked")?
        .with_context(|| format!("read {}", path.display()))
}

async fn emit<T: Serialize>(
    command: &'static str,
    out: &OutputArgs,
    clock: &MonotonicClock,
    report: &T,
    print_tables: impl FnOnce(),
) -> Result<()> {
    if !out.json && out.out.is_none() {
        print_tables();
        return Ok(());
    }
    let env = Envelope {
        tool: "mm-probe",
        version: env!("CARGO_PKG_VERSION"),
        command,
        argv: std::env::args().map(|a| redact_url_arg(&a)).collect(),
        vantage: out.vantage.as_deref(),
        started_utc_ns: clock.origin_wall_ns(),
        finished_utc_ns: clock.now_pair().1,
        report,
    };
    let json = serde_json::to_string_pretty(&env).context("serialize report")?;
    if out.json {
        println!("{json}");
    } else {
        print_tables();
    }
    if let Some(path) = out.out.clone() {
        let started = clock.origin_wall_ns();
        let file = tokio::task::spawn_blocking(move || -> Result<PathBuf> {
            let file = resolve_out_path(&path, command, started)?;
            std::fs::write(&file, json.as_bytes())
                .with_context(|| format!("write report to {}", file.display()))?;
            Ok(file)
        })
        .await
        .context("report write task panicked")??;
        eprintln!("report written to {}", file.display());
    }
    Ok(())
}

fn resolve_out_path(path: &Path, command: &str, utc_ns: i64) -> Result<PathBuf> {
    let is_dir = path.is_dir() || path.as_os_str().to_string_lossy().ends_with('/');
    if !is_dir {
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("create {}", parent.display()))?;
        }
        return Ok(path.to_path_buf());
    }
    std::fs::create_dir_all(path).with_context(|| format!("create {}", path.display()))?;
    Ok(path.join(format!("{command}-{}.json", utc_stamp(utc_ns))))
}

/// `YYYYMMDDTHHMMSSZ` from UTC nanoseconds (civil-from-days, Howard Hinnant).
fn utc_stamp(utc_ns: i64) -> String {
    let secs = utc_ns.div_euclid(1_000_000_000);
    let days = secs.div_euclid(86_400);
    let sod = secs.rem_euclid(86_400);
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!(
        "{y:04}{m:02}{d:02}T{:02}{:02}{:02}Z",
        sod / 3600,
        (sod % 3600) / 60,
        sod % 60
    )
}

/// Microseconds: one decimal below 10 ms (same-region numbers), whole µs above.
fn us(ns: u64) -> String {
    let v = ns as f64 / 1_000.0;
    if v < 10_000.0 {
        format!("{v:.1}")
    } else {
        format!("{v:.0}")
    }
}

fn p50(s: &Option<NsSummary>) -> String {
    s.map(|s| us(s.p50_ns)).unwrap_or_else(|| "-".into())
}

fn edge_label(e: &Edge) -> String {
    match e {
        Edge::Cloudflare { colo } => format!("cf:{}", colo.as_deref().unwrap_or("?")),
        Edge::CloudFront { pop } => format!("cfront:{}", pop.as_deref().unwrap_or("?")),
        Edge::Akamai => "akamai".into(),
        Edge::Fastly { pop } => format!("fastly:{}", pop.as_deref().unwrap_or("?")),
        Edge::TencentEdgeOne => "edgeone".into(),
        Edge::AwsElb => "aws-elb".into(),
        Edge::AwsApiGateway => "aws-apigw".into(),
        Edge::Unknown => "-".into(),
    }
}

// ---------------------------------------------------------------------------- endpoints

#[derive(Serialize)]
struct EndpointsOutput {
    search: Option<SearchReport>,
    endpoints: Vec<EndpointReport>,
}

async fn run_endpoints(args: EndpointsArgs) -> Result<()> {
    let clock = MonotonicClock::new();
    let venues = resolve_venues(&args.venues)?;
    let timeout = Duration::from_millis(args.timeout_ms);

    let roles: Vec<EndpointRole> = args
        .roles
        .iter()
        .map(|r| {
            serde_json::from_value(serde_json::Value::String(r.trim().to_string()))
                .with_context(|| format!("unknown role '{r}' (primary, alternate, market_maker, ws_api, regional, sbe, market_data_only, authenticated, speculative, custom)"))
        })
        .collect::<Result<_>>()?;

    let mut candidates: Vec<Candidate> = Vec::new();
    if !args.no_builtin {
        candidates.extend(
            builtin_candidates(&venues)
                .into_iter()
                .filter(|c| roles.is_empty() || roles.contains(&c.role)),
        );
    }
    for path in &args.candidates {
        let text = read_text(path).await?;
        let yaml = matches!(
            path.extension().and_then(|e| e.to_str()),
            Some("yaml" | "yml")
        );
        candidates.extend(
            parse_candidates(&text, yaml)
                .with_context(|| format!("parse candidates {}", path.display()))?,
        );
    }

    let search = if args.search {
        let words = match &args.wordlist {
            Some(p) => parse_wordlist(&read_text(p).await?)
                .map_err(|e| anyhow::anyhow!("{}: {e}", p.display()))?,
            None => DEFAULT_WORDS.iter().map(|w| w.to_string()).collect(),
        };
        let known: HashSet<String> = builtin_candidates(&[])
            .into_iter()
            .map(|c| c.target.host)
            .collect();
        eprintln!(
            "DNS search: {} words x {} venues' domains...",
            words.len(),
            venues.len()
        );
        let report = dns_search(
            &venues,
            &known,
            &SearchConfig {
                words,
                concurrency: args.concurrency.saturating_mul(2),
                timeout,
                family: args.family,
            },
        )
        .await;
        let mut already: HashSet<String> =
            candidates.iter().map(|c| c.target.host.clone()).collect();
        for hit in report
            .hits
            .iter()
            .filter(|h| !h.wildcard && already.insert(h.fqdn.clone()))
        {
            candidates.push(Candidate {
                venue: Some(hit.venue),
                target: Target::parse(&hit.fqdn)?,
                role: EndpointRole::Custom,
                note: "found by DNS search".into(),
                time: None,
            });
        }
        Some(report)
    } else {
        None
    };

    if candidates.is_empty() {
        bail!("no endpoint candidates (check --venues / --roles / --candidates)");
    }

    let mut pinned: HashMap<String, Vec<PinnedAddr>> = HashMap::new();
    for spec in &args.resolve {
        let (host, addrs) = parse_resolve(spec)?;
        pinned.entry(host).or_default().extend(addrs);
    }

    let aws = match &args.aws_ranges {
        Some(src) => Some(Arc::new(
            AwsRanges::load(src, Duration::from_secs(20))
                .await
                .with_context(|| format!("load AWS ranges from {src}"))?,
        )),
        None => None,
    };

    let cfg = EndpointProbeConfig {
        samples: args.samples,
        dns_rounds: args.dns_rounds,
        family: args.family,
        concurrency: args.concurrency,
        stage_timeout: timeout,
        max_ips_per_host: args.max_ips,
        ws_upgrade: !args.no_ws_upgrade,
        pinned,
    };
    eprintln!(
        "Probing {} endpoints ({} samples/stage/IP, concurrency {})...",
        candidates.len(),
        cfg.samples,
        cfg.concurrency
    );
    let ctx = Arc::new(ProbeContext::new(cfg, aws));
    let endpoints = probe_endpoints(ctx, candidates).await;
    let output = EndpointsOutput { search, endpoints };
    emit("endpoints", &args.output, &clock, &output, || {
        print_endpoints(&output)
    })
    .await
}

/// Parses one `--resolve host=ip[:port][;ip...]`. The host is normalized the way probe targets
/// are (lowercase; IPv6 without brackets, canonical form) so the pin always matches.
fn parse_resolve(spec: &str) -> Result<(String, Vec<PinnedAddr>)> {
    let (host, addrs) = spec
        .split_once('=')
        .with_context(|| format!("--resolve '{spec}' must be host=ip[:port][;ip...]"))?;
    let host = host.trim();
    let host = host
        .strip_prefix('[')
        .and_then(|h| h.strip_suffix(']'))
        .unwrap_or(host);
    if host.is_empty() {
        bail!("--resolve '{spec}' has an empty host");
    }
    let host = match host.parse::<IpAddr>() {
        Ok(ip) => ip.to_string(),
        Err(_) => host.to_ascii_lowercase(),
    };
    let parsed: Vec<PinnedAddr> = addrs
        .split(';')
        .map(|a| {
            a.parse::<PinnedAddr>()
                .map_err(|e| anyhow::anyhow!("--resolve '{spec}': {e}"))
        })
        .collect::<Result<_>>()?;
    Ok((host, parsed))
}

fn print_endpoints(out: &EndpointsOutput) {
    if let Some(s) = &out.search {
        println!(
            "DNS search: {} names queried, {} misses, {} timeouts, {} hits ({} new, {} wildcard)",
            s.queried,
            s.misses,
            s.timeouts,
            s.hits.len(),
            s.hits.iter().filter(|h| !h.known && !h.wildcard).count(),
            s.hits.iter().filter(|h| h.wildcard).count()
        );
        for h in s.hits.iter().filter(|h| !h.known && !h.wildcard) {
            let ips: Vec<String> = h.ips.iter().map(ToString::to_string).collect();
            println!(
                "  new  {:<16} {:<40} {}",
                h.venue.as_str(),
                h.fqdn,
                ips.join(",")
            );
        }
        println!();
    }

    println!(
        "{:<15} {:<26} {:<16} {:<16} {:>8} {:>8} {:>9} {:>9} {:>8} {:>5} {:>12} {:>14} FAILS",
        "IP",
        "AWS REGION/SERVICE",
        "EDGE",
        "SERVER",
        "TCP p50",
        "TLS p50",
        "1ST p50",
        "WARM p50",
        "WS101",
        "HTTP",
        "BEHIND-EDGE",
        "CLOCK ms±"
    );
    println!("(latencies in µs)");
    for ep in &out.endpoints {
        let venue = ep.venue.map(|v| v.as_str()).unwrap_or("custom");
        println!(
            "\n[{venue}] {:?} {}  {}",
            ep.role,
            ep.url,
            if ep.note.is_empty() {
                String::new()
            } else {
                format!("({})", ep.note)
            }
        );
        if let Some(err) = &ep.dns_error {
            println!("  DNS FAILED: {err}");
            continue;
        }
        if !ep.ips_truncated.is_empty() {
            println!(
                "  ({} more IPs not probed; raise --max-ips)",
                ep.ips_truncated.len()
            );
        }
        for ip in &ep.per_ip {
            let aws = ip
                .aws
                .as_ref()
                .map(|a| {
                    let svc: Vec<&str> = a
                        .services
                        .iter()
                        .map(String::as_str)
                        .filter(|s| *s != "AMAZON")
                        .collect();
                    format!(
                        "{}/{}",
                        a.region,
                        if svc.is_empty() {
                            "AMAZON".to_string()
                        } else {
                            svc.join("+")
                        }
                    )
                })
                .unwrap_or_else(|| "-".into());
            let (edge, server) = match &ip.fingerprint {
                Some(f) => (
                    edge_label(&f.edge),
                    f.server.clone().unwrap_or_else(|| "-".into()),
                ),
                None => ("-".into(), "-".into()),
            };
            let clock = ip
                .clock
                .map(|c| {
                    format!(
                        "{:+.2}±{:.2}",
                        c.offset_ns as f64 / 1e6,
                        c.uncertainty_ns as f64 / 1e6
                    )
                })
                .unwrap_or_else(|| "-".into());
            let fails = if ip.failures.is_empty() {
                String::new()
            } else {
                let f = &ip.failures[0];
                format!("{}x first={}", ip.failures.len(), f.error)
            };
            println!(
                "  {:<15} {:<26} {:<16} {:<16} {:>8} {:>8} {:>9} {:>9} {:>8} {:>5} {:>12} {:>14} {}",
                ip.addr.ip().to_string(),
                truncate(&aws, 26),
                truncate(&edge, 16),
                truncate(&server, 16),
                p50(&ip.tcp_connect),
                p50(&ip.tls_handshake),
                p50(&ip.http_first_request),
                p50(&ip.http_warm),
                p50(&ip.ws_upgrade),
                ip.http_status
                    .map(|s| s.to_string())
                    .unwrap_or_else(|| "-".into()),
                ip.behind_edge_ns
                    .map(|n| if n < 0 {
                        format!("-{}", us(n.unsigned_abs()))
                    } else {
                        us(n as u64)
                    })
                    .unwrap_or_else(|| "-".into()),
                clock,
                truncate(&fails, 90),
            );
        }
        let warm: Vec<u64> = ep
            .per_ip
            .iter()
            .filter_map(|i| i.http_warm.map(|w| w.p50_ns))
            .collect();
        if warm.len() >= 2 {
            let (min, max) = (warm.iter().min().unwrap(), warm.iter().max().unwrap());
            println!(
                "  -> {} IPs answered; warm TTFB p50 spread fastest vs slowest: {} us",
                warm.len(),
                us(max - min)
            );
        }
    }
}

fn truncate(s: &str, n: usize) -> String {
    if s.chars().count() <= n {
        s.to_string()
    } else {
        let mut t: String = s.chars().take(n.saturating_sub(1)).collect();
        t.push('…');
        t
    }
}

// ----------------------------------------------------------------------------- ws-race

async fn run_ws_race(args: WsRaceArgs) -> Result<()> {
    let clock = MonotonicClock::new();
    let venue: VenueId = args
        .venue
        .parse()
        .with_context(|| format!("unknown venue '{}'", args.venue))?;
    let adapter =
        adapter_for_venue(venue).with_context(|| format!("no market-data adapter for {venue}"))?;
    let (registry, symbols) = build_symbol_registry(&args.symbols)?;
    let opts = ContenderOptions {
        url_idx: args.url_index,
        include_primary: !args.no_primary,
        alt_hosts: args.alt_hosts.clone(),
        urls: args.urls.clone(),
        fanout_ips: args.fanout_ips,
        family: args.family,
        max_ips_per_host: args.max_ips,
        conns_per_endpoint: args.conns_per_endpoint,
        dns_timeout: Duration::from_secs(3),
    };
    let specs = build_contenders(adapter.as_ref(), &symbols, &opts)
        .await
        .map_err(|e| anyhow::anyhow!(e))?;
    if specs.len() < 2 {
        bail!(
            "only {} contender(s); add --fanout-ips, --alt-hosts, --urls, or --conns-per-endpoint 2",
            specs.len()
        );
    }
    eprintln!(
        "Racing {} contenders on {venue} [{}] for {}s:",
        specs.len(),
        symbols.join(","),
        args.seconds
    );
    for (i, s) in specs.iter().enumerate() {
        eprintln!("  c{i}: {}", s.label);
    }
    let mut cfg = RaceConfig::new(symbols, Duration::from_secs(args.seconds));
    cfg.settle = Duration::from_millis(args.settle_ms);
    let mut shutdown = ShutdownSignal::install()?;
    let stop = async move {
        let sig = shutdown.recv().await;
        eprintln!("received {sig}; stopping race early");
    };
    let report = run_race(adapter, registry, specs, cfg, stop)
        .await
        .map_err(|e| anyhow::anyhow!(e))?;
    emit("ws-race", &args.output, &clock, &report, || {
        print_race(&report)
    })
    .await
}

fn print_race(r: &RaceReport) {
    println!(
        "\nRace {} [{}] {:.1}s: contested={} (tied={}) uncontested={} evicted={} repeats={} late={}",
        r.venue,
        r.symbols.join(","),
        r.duration_s,
        r.contested_keys,
        r.tied_keys,
        r.uncontested_keys,
        r.evicted_incomplete,
        r.same_contender_repeats,
        r.late_arrivals
    );
    println!(
        "{:<3} {:<44} {:>7} {:>7} {:>6} {:>6} {:>26} {:>26} {:>8} {:>5} {:>6} {:>7}",
        "#",
        "CONTENDER",
        "WINS",
        "LOSSES",
        "TIES",
        "WIN%",
        "LEAD p50/p95/p99 us",
        "LAG p50/p95/p99 us",
        "FRAMES",
        "PERR",
        "RECONN",
        "DROPPED"
    );
    for (i, c) in r.contenders.iter().enumerate() {
        let q = |x: &Option<mm_probe::race::UsQuantiles>| {
            x.map(|q| format!("{:.0}/{:.0}/{:.0}", q.p50_us, q.p95_us, q.p99_us))
                .unwrap_or_else(|| "-".into())
        };
        println!(
            "c{:<2} {:<44} {:>7} {:>7} {:>6} {:>6} {:>26} {:>26} {:>8} {:>5} {:>6} {:>7}{}",
            i,
            truncate(&c.label, 44),
            c.race.wins,
            c.race.losses,
            c.race.ties,
            c.race
                .win_rate
                .map(|w| format!("{:.1}", w * 100.0))
                .unwrap_or_else(|| "-".into()),
            q(&c.race.lead),
            q(&c.race.lag),
            c.conn.frames,
            c.conn.parse_errors,
            c.conn.disconnects,
            c.conn.channel_dropped,
            c.conn
                .last_error
                .as_ref()
                .filter(|_| c.conn.frames == 0)
                .map(|e| format!("  ERR {e}"))
                .unwrap_or_default()
        );
    }
    match r.leader {
        Some(i) => println!("Leader: c{i} {}", r.contenders[i].label),
        None => println!("Leader: none (needs >= 100 contested events)"),
    }
}

// ----------------------------------------------------------------------------- markets

async fn run_markets(args: MarketsArgs) -> Result<()> {
    let clock = MonotonicClock::new();
    let mut venues = resolve_venues(&args.venues)?;
    let explicit: HashSet<VenueId> = args.venues.iter().filter_map(|v| v.parse().ok()).collect();
    venues.retain(|v| default_base_url(*v).is_some() || explicit.contains(v));

    let mut base_urls = HashMap::new();
    for spec in &args.base_url {
        let (v, url) = spec
            .split_once('=')
            .with_context(|| format!("--base-url '{spec}' must be venue=https://host"))?;
        let venue: VenueId = v.parse().with_context(|| format!("unknown venue '{v}'"))?;
        let url =
            parse_base_url(url).map_err(|e| anyhow::anyhow!("--base-url for {venue}: {e}"))?;
        base_urls.insert(venue, url);
    }
    let params = score_params(&args)?;
    eprintln!(
        "Scanning {} venues directly (no aggregators)...",
        venues.len()
    );
    let reference_venues: Vec<VenueId> = if args.no_leader_reference {
        Vec::new()
    } else {
        VenueId::all()
            .iter()
            .copied()
            .filter(|v| !v.is_long_tail() && default_base_url(*v).is_some())
            .collect()
    };
    let report = scan_markets(MarketScanConfig {
        venues,
        reference_venues,
        timeout: Duration::from_millis(args.timeout_ms),
        book_limit: args.book_limit,
        book_concurrency: args.book_concurrency,
        base_urls,
        params,
    })
    .await?;
    let top = args.top;
    emit("markets", &args.output, &clock, &report, || {
        print_markets(&report, top)
    })
    .await
}

/// Ranking gates from the CLI; a NaN or negative threshold would silently disable its gate.
fn score_params(args: &MarketsArgs) -> Result<ScoreParams> {
    if !(args.participation > 0.0 && args.participation <= 1.0) {
        bail!("--participation must be in (0, 1]");
    }
    for (flag, v) in [
        ("--max-spread-bps", args.max_spread_bps),
        ("--max-leader-basis-bps", args.max_leader_basis_bps),
    ] {
        if !(v.is_finite() && v >= 0.0) {
            bail!("{flag} must be a finite number >= 0, got {v}");
        }
    }
    Ok(ScoreParams {
        participation: args.participation,
        min_volume_usd: args.min_volume_usd,
        min_leader_overlap: args.min_leader_overlap,
        max_spread_bps: args.max_spread_bps,
        max_leader_basis_bps: args.max_leader_basis_bps,
    })
}

fn fmt_px(e8: Option<i64>) -> String {
    e8.map(|v| {
        let f = v as f64 / 1e8;
        if f >= 100.0 {
            format!("{f:.2}")
        } else if f >= 1.0 {
            format!("{f:.4}")
        } else {
            format!("{f:.8}")
        }
    })
    .unwrap_or_else(|| "-".into())
}

fn fmt_opt(v: Option<f64>, prec: usize) -> String {
    v.map(|x| format!("{x:.prec$}"))
        .unwrap_or_else(|| "-".into())
}

fn fmt_usd(v: Option<i64>) -> String {
    match v {
        Some(x) if x >= 1_000_000_000 => format!("{:.2}B", x as f64 / 1e9),
        Some(x) if x >= 1_000_000 => format!("{:.2}M", x as f64 / 1e6),
        Some(x) if x >= 1_000 => format!("{:.1}K", x as f64 / 1e3),
        Some(x) => x.to_string(),
        None => "-".into(),
    }
}

fn print_markets(r: &MarketsReport, top: usize) {
    println!(
        "{:<16} {:>6} {:>8} {:>7}  NOTES",
        "VENUE", "STATUS", "MARKETS", "MS"
    );
    for v in &r.venues {
        let status = if !v.ok {
            "ERROR"
        } else if v.ranked {
            "ok"
        } else {
            "ref"
        };
        let note = match (&v.error, v.warnings.len()) {
            (Some(e), _) => truncate(e, 140),
            (None, 0) => String::new(),
            (None, n) => format!("{n} warning(s): {}", truncate(&v.warnings[0], 120)),
        };
        println!(
            "{:<16} {:>6} {:>8} {:>7}  {}",
            v.venue.as_str(),
            status,
            v.markets,
            v.elapsed_ms,
            note
        );
    }

    let header = || {
        println!(
            "{:>4} {:<15} {:<20} {:>14} {:>9} {:>8} {:>6} {:>9} {:>9} {:>4} {:>9} {:>9} {:>10} {:>9}",
            "RANK",
            "VENUE",
            "SYMBOL",
            "MID",
            "SPRD bps",
            "TICK bps",
            "TICKS",
            "VOL 24h",
            "FUND 8h",
            "LDR",
            "BASIS bp",
            "EDGE bps",
            "$/day",
            "TAKE bps"
        );
    };
    let row = |rank: u32, m: &mm_probe::markets::MarketMetrics| {
        println!(
            "{:>4} {:<15} {:<20} {:>14} {:>9} {:>8} {:>6} {:>9} {:>9} {:>4} {:>9} {:>9} {:>10} {:>9}",
            rank,
            m.row.venue.as_str(),
            truncate(&m.row.symbol, 20),
            fmt_px(m.mid_e8.or(m.row.last_e8)),
            fmt_opt(m.spread_bps, 2),
            fmt_opt(m.tick_bps, 2),
            fmt_opt(m.spread_ticks, 1),
            fmt_usd(m.row.volume_24h_usd),
            fmt_opt(m.funding_bps_8h.or(m.funding_bps), 2),
            m.leader_overlap,
            fmt_opt(m.leader_basis_bps, 1),
            fmt_opt(m.maker_edge_bps, 2),
            fmt_opt(m.maker_capacity_usd_day, 0),
            fmt_opt(m.taker_cost_bps, 2),
        );
    };

    println!(
        "\nMAKER: half-spread minus maker fee, x 24h volume x {:.1}% participation (gates: >= {} leader venues, >= ${} volume, spread <= {} bps, |leader basis| <= {} bps)",
        r.params.participation * 100.0,
        r.params.min_leader_overlap,
        r.params.min_volume_usd,
        r.params.max_spread_bps,
        r.params.max_leader_basis_bps
    );
    header();
    let mut maker: Vec<_> = r
        .markets
        .iter()
        .filter(|m| m.maker_rank.is_some())
        .collect();
    maker.sort_by_key(|m| m.maker_rank);
    for m in maker.iter().take(top) {
        row(m.maker_rank.unwrap(), m);
    }

    println!(
        "\nTAKER: half-spread plus taker fee = leader move needed before taking here breaks even (lower is better)"
    );
    header();
    let mut taker: Vec<_> = r
        .markets
        .iter()
        .filter(|m| m.taker_rank.is_some())
        .collect();
    taker.sort_by_key(|m| m.taker_rank);
    for m in taker.iter().take(top) {
        row(m.taker_rank.unwrap(), m);
    }
    println!(
        "\n{} markets scanned; fees are VenueId retail defaults (VIP/MM tiers differ). FUND column is per 8h when the venue states its interval, else per venue interval.",
        r.markets.len()
    );
}

// --------------------------------------------------------------------------- exec-model

async fn run_exec(args: ExecModelArgs) -> Result<()> {
    let clock = MonotonicClock::new();
    let venues = resolve_venues(&args.venues)?;
    // Everything an auth probe needs is checked before any network call.
    let auth_plan = if args.auth.auth_probe {
        Some(plan_auth_probe(&args, &venues)?)
    } else {
        None
    };
    let mut pinned: HashMap<String, Vec<PinnedAddr>> = HashMap::new();
    for spec in &args.resolve {
        let (host, addrs) = parse_resolve(spec)?;
        pinned.entry(host).or_default().extend(addrs);
    }
    let extra_paths = match &args.paths {
        Some(p) => parse_paths_file(&read_text(p).await?)
            .map_err(|e| anyhow::anyhow!("{}: {e}", p.display()))?,
        None => Vec::new(),
    };
    let aws = match &args.aws_ranges {
        Some(src) => Some(Arc::new(
            AwsRanges::load(src, Duration::from_secs(20))
                .await
                .with_context(|| format!("load AWS ranges from {src}"))?,
        )),
        None => None,
    };
    let ctx = Arc::new(ProbeContext::new(
        EndpointProbeConfig {
            samples: args.samples.unwrap_or(5),
            family: args.family,
            concurrency: args.concurrency,
            stage_timeout: Duration::from_millis(args.timeout_ms),
            ws_upgrade: false,
            pinned,
            ..EndpointProbeConfig::default()
        },
        aws,
    ));
    if args.reject_probes {
        eprintln!(
            "--reject-probes: sending unsigned, key-less requests to documented order paths (cannot place orders)"
        );
    }
    let mut report = run_exec_model(
        ctx.clone(),
        &ExecModelConfig {
            venues,
            reject_probes: args.reject_probes,
            reject_samples: args.reject_samples,
            extra_paths,
        },
    )
    .await;
    let mut unclean = Vec::new();
    if let Some(plan) = auth_plan {
        // Installed before the first order, so a signal always reaches the probe's cleanup.
        let shutdown = ShutdownSignal::install()?;
        run_auth_plan(&ctx, &clock, plan, shutdown, &mut report, &mut unclean).await;
    }
    emit("exec-model", &args.output, &clock, &report, || {
        print_exec(&report)
    })
    .await?;
    if !unclean.is_empty() {
        bail!("auth probe did not finish cleanly: {}", unclean.join("; "));
    }
    Ok(())
}

/// Credentials loaded and settings validated for an `--auth-probe` run.
struct AuthPlan {
    cfg: AuthProbeConfig,
    venues: Vec<(VenueId, AuthCreds)>,
    symbol: String,
    rest_base: HashMap<VenueId, String>,
    ws_url: HashMap<VenueId, String>,
}

enum AuthCreds {
    Keys(ApiKeyPair),
    Hyperliquid(HlCredentials),
}

fn venue_url_overrides(specs: &[String], flag: &str) -> Result<HashMap<VenueId, String>> {
    let mut out = HashMap::new();
    for spec in specs {
        let (v, url) = spec
            .split_once('=')
            .with_context(|| format!("{flag} '{spec}' must be venue=URL"))?;
        let venue: VenueId = v
            .trim()
            .parse()
            .map_err(|e| anyhow::anyhow!("{flag} '{spec}': {e}"))?;
        Target::parse(url.trim()).map_err(|e| anyhow::anyhow!("{flag} '{spec}': {e}"))?;
        out.insert(venue, url.trim().to_string());
    }
    Ok(out)
}

fn plan_auth_probe(args: &ExecModelArgs, venues: &[VenueId]) -> Result<AuthPlan> {
    let a = &args.auth;
    if !a.confirm_far_from_mid {
        bail!(
            "--auth-probe places REAL post-only orders on your account; re-run with --confirm-far-from-mid to acknowledge (they rest >= {}% from the touch and are cancelled on exit)",
            MIN_DISTANCE_BPS / 100
        );
    }
    let Some(symbol) = a.auth_symbol.clone() else {
        bail!("--auth-probe needs --auth-symbol BASE-QUOTE (a cheap, liquid perp, e.g. DOGE-USDT)");
    };
    let mut loaded = Vec::with_capacity(venues.len());
    for &v in venues {
        let creds = match v {
            VenueId::GateFutures => {
                AuthCreds::Keys(ApiKeyPair::from_env(GATE_KEY_ENV, GATE_SECRET_ENV)?)
            }
            VenueId::BybitLinear => {
                AuthCreds::Keys(ApiKeyPair::from_env(BYBIT_KEY_ENV, BYBIT_SECRET_ENV)?)
            }
            VenueId::Hyperliquid => AuthCreds::Hyperliquid(HlCredentials::from_env()?),
            VenueId::Lighter => bail!(
                "--auth-probe: lighter is not supported yet (sendTx acks are tx hashes, orders need nonce leasing and account-index lookups through the signer FFI); use gate-futures, bybit-linear, hyperliquid"
            ),
            other => bail!(
                "--auth-probe: no authenticated driver for {other}; supported: gate-futures, bybit-linear, hyperliquid"
            ),
        };
        loaded.push((v, creds));
    }
    let scenarios = if a.auth_scenarios.is_empty() {
        Scenario::ALL.to_vec()
    } else {
        a.auth_scenarios.clone()
    };
    Ok(AuthPlan {
        cfg: AuthProbeConfig {
            samples: args.samples.unwrap_or(20),
            distance_bps: (a.distance_pct * 100.0).round() as u32,
            max_bbo_age: Duration::from_millis(a.max_bbo_age_ms),
            max_order_notional_e8: a.max_order_notional * 100_000_000,
            pace: Duration::from_millis(a.pace_ms),
            scenarios,
            batch_sizes: a.batch_sizes.clone(),
            ..AuthProbeConfig::default()
        },
        venues: loaded,
        symbol,
        rest_base: venue_url_overrides(&a.auth_rest_base, "--auth-rest-base")?,
        ws_url: venue_url_overrides(&a.auth_ws_url, "--auth-ws-url")?,
    })
}

async fn build_auth_venue(
    ctx: &ProbeContext,
    plan: &AuthPlan,
    venue: VenueId,
    creds: AuthCreds,
) -> Result<Box<dyn AuthVenue>, mm_probe::auth::AuthError> {
    let rest = plan.rest_base.get(&venue).cloned();
    let ws = plan.ws_url.get(&venue).cloned();
    Ok(match (venue, creds) {
        (VenueId::GateFutures, AuthCreds::Keys(k)) => {
            let mut c = GateAuthConfig::for_symbol(&plan.symbol)?;
            c.rest_base = rest.unwrap_or(c.rest_base);
            c.ws_url = ws.unwrap_or(c.ws_url);
            Box::new(GateAuthVenue::new(ctx, c, k).await?)
        }
        (VenueId::BybitLinear, AuthCreds::Keys(k)) => {
            let mut c = BybitAuthConfig::for_symbol(&plan.symbol)?;
            c.rest_base = rest.unwrap_or(c.rest_base);
            c.ws_url = ws.unwrap_or(c.ws_url);
            Box::new(BybitAuthVenue::new(ctx, c, k).await?)
        }
        (VenueId::Hyperliquid, AuthCreds::Hyperliquid(h)) => {
            let mut c = HlAuthConfig::for_symbol(&plan.symbol)?;
            c.rest_base = rest.unwrap_or(c.rest_base);
            c.ws_url = ws.unwrap_or(c.ws_url);
            c.mainnet = !c.rest_base.contains("testnet");
            Box::new(HlAuthVenue::new(ctx, c, h).await?)
        }
        (v, _) => unreachable!("plan_auth_probe only admits supported venues, got {v}"),
    })
}

/// Runs the auth probe venue by venue. A Ctrl-C/SIGTERM ends the current venue's scenarios
/// (its cleanup still runs) and skips the remaining venues. Any venue that does not complete
/// with a verified-empty book is named in `unclean`.
async fn run_auth_plan(
    ctx: &ProbeContext,
    clock: &MonotonicClock,
    mut plan: AuthPlan,
    mut shutdown: ShutdownSignal,
    report: &mut [VenueExecReport],
    unclean: &mut Vec<String>,
) {
    let (stop_tx, stop_rx) = tokio::sync::watch::channel::<Option<String>>(None);
    tokio::spawn(async move {
        let sig = shutdown.recv().await;
        // Fails only once every venue finished and no receiver is left to stop.
        let _ = stop_tx.send(Some(sig.to_string()));
    });
    let run_tag = (clock.now_pair().1 as u64 ^ ((std::process::id() as u64) << 20)) as u32;
    eprintln!(
        "AUTH PROBE: placing REAL post-only orders on {} ({}), {:.1}% beyond the touch (floor {}%), <= {} quote units each, run tag {run_tag:08x}; every order is cancelled on exit",
        plan.venues
            .iter()
            .map(|(v, _)| v.to_string())
            .collect::<Vec<_>>()
            .join(","),
        plan.symbol,
        plan.cfg.distance_bps as f64 / 100.0,
        MIN_DISTANCE_BPS / 100,
        plan.cfg.max_order_notional_e8 / 100_000_000,
    );
    for (venue, creds) in std::mem::take(&mut plan.venues) {
        if stop_rx.borrow().is_some() {
            unclean.push(format!("{venue}: skipped after interrupt"));
            continue;
        }
        let mut driver = match build_auth_venue(ctx, &plan, venue, creds).await {
            Ok(d) => d,
            Err(e) => {
                unclean.push(format!("{venue}: {e}"));
                continue;
            }
        };
        let mut rx = stop_rx.clone();
        let shutdown = async move {
            loop {
                if let Some(sig) = rx.borrow_and_update().clone() {
                    return sig;
                }
                if rx.changed().await.is_err() {
                    return std::future::pending().await;
                }
            }
        };
        let r = run_auth_probe(driver.as_mut(), &plan.cfg, *clock, run_tag, shutdown).await;
        if !r.is_clean_success() {
            unclean.push(format!(
                "{venue}: status {} cleanup {}",
                status_text(&r.status),
                if r.cleanup_confirmed() {
                    "verified"
                } else {
                    "UNCONFIRMED (probe orders may still rest)"
                }
            ));
        }
        if let Some(slot) = report.iter_mut().find(|x| x.venue == venue) {
            slot.auth_probe = Some(r);
        }
    }
}

fn status_text(s: &ProbeStatus) -> String {
    match s {
        ProbeStatus::Completed => "completed".into(),
        ProbeStatus::Refused { reason } => format!("REFUSED ({reason})"),
        ProbeStatus::Aborted { reason } => format!("ABORTED ({reason})"),
        ProbeStatus::Interrupted { signal } => format!("interrupted by {signal}"),
    }
}

fn print_exec(reports: &[VenueExecReport]) {
    for r in reports {
        println!("\n== {} ==", r.venue);
        if !r.notes.is_empty() {
            println!("  note: {}", r.notes);
        }
        match r
            .rest_time
            .as_ref()
            .and_then(|t| t.best_ip().map(|ip| (t, ip)))
        {
            Some((t, ip)) => {
                let clock = ip
                    .clock
                    .map(|c| {
                        format!(
                            "offset {:+.3} ms ± {:.3} ms, server ts resolution {}",
                            c.offset_ns as f64 / 1e6,
                            c.uncertainty_ns as f64 / 1e6,
                            fmt_resolution(c.effective_resolution_ns)
                        )
                    })
                    .unwrap_or_else(|| "clock: n/a".into());
                println!(
                    "  REST {} best IP {} ({} IPs): TCP p50 {} us, warm TTFB p50 {} us; {}",
                    t.host,
                    ip.addr.ip(),
                    t.per_ip.len(),
                    p50(&ip.tcp_connect),
                    p50(&ip.http_warm),
                    clock
                );
                if let Some(fp) = &ip.fingerprint
                    && !fp.rate_limits.is_empty()
                {
                    let rl: Vec<String> = fp
                        .rate_limits
                        .iter()
                        .map(|h| format!("{}={}", h.name, h.value))
                        .collect();
                    println!("  REST rate-limit headers: {}", rl.join(", "));
                }
            }
            None => match &r.rest_time {
                Some(t) => println!(
                    "  REST {}: no successful probe ({})",
                    t.host,
                    t.dns_error
                        .as_ref()
                        .map(ToString::to_string)
                        .or_else(|| t
                            .per_ip
                            .first()
                            .and_then(|i| i.failures.first())
                            .map(|f| f.error.to_string()))
                        .unwrap_or_default()
                ),
                None => println!("  REST: no time endpoint in catalog"),
            },
        }
        for alt in &r.rest_time_alternates {
            match alt.best_ip() {
                Some(ip) => println!(
                    "  REST alt {} best IP {} ({} IPs, {:?}): TCP p50 {} us, warm TTFB p50 {} us",
                    alt.host,
                    ip.addr.ip(),
                    alt.per_ip.len(),
                    alt.ip_source,
                    p50(&ip.tcp_connect),
                    p50(&ip.http_warm),
                ),
                None => println!("  REST alt {}: no successful probe", alt.host),
            }
        }
        if let Some(w) = &r.ws_api {
            println!(
                "  WS-API {}: handshake {} us, app RTT p50 {} us (min {}){}",
                w.url,
                w.handshake_us
                    .map(|h| format!("{h:.0}"))
                    .unwrap_or_else(|| "-".into()),
                p50(&w.app_rtt),
                w.app_rtt
                    .map(|s| us(s.min_ns))
                    .unwrap_or_else(|| "-".into()),
                w.failures
                    .first()
                    .map(|f| format!("  [{}x fail: {}]", w.failures.len(), f.error))
                    .unwrap_or_default()
            );
        }
        if let Some(d) = r.rest_minus_ws_us {
            println!(
                "  REST minus WS-API p50: {d:+.1} us ({})",
                if d > 0.0 { "WS faster" } else { "REST faster" }
            );
        }
        println!(
            "  {:<12} {:<7} {:<36} {:>5} {:<60} {:>6} {:>10}  RATE-LIMIT HEADERS",
            "SURFACE", "VIA", "METHOD/OP", "BATCH", "URL", "STATUS", "RTT min us"
        );
        for s in &r.surfaces {
            let (status, rtt, rl) = match &s.observed {
                Some(o) => (
                    o.status
                        .map(|x| x.to_string())
                        .unwrap_or_else(|| format!("{:?}", o.verdict)),
                    o.rtt.map(|x| us(x.min_ns)).unwrap_or_else(|| "-".into()),
                    o.rate_limits
                        .iter()
                        .map(|h| h.name.clone())
                        .collect::<Vec<_>>()
                        .join(","),
                ),
                None => ("-".into(), "-".into(), String::new()),
            };
            println!(
                "  {:<12} {:<7} {:<36} {:>5} {:<60} {:>6} {:>10}  {}",
                format!("{:?}", s.surface.kind),
                format!("{:?}", s.surface.transport),
                truncate(&s.surface.method, 36),
                s.surface
                    .max_batch
                    .map(|b| b.to_string())
                    .unwrap_or_else(|| "-".into()),
                truncate(&s.surface.url, 60),
                status,
                rtt,
                rl
            );
        }
        if let Some(sb) = &r.single_vs_batch {
            println!(
                "  single vs batch: status {}/{}, min RTT {} vs {} us (batch-single {}), rate-limit headers {}",
                sb.single_status
                    .map(|s| s.to_string())
                    .unwrap_or_else(|| "-".into()),
                sb.batch_status
                    .map(|s| s.to_string())
                    .unwrap_or_else(|| "-".into()),
                fmt_opt(sb.single_min_us, 1),
                fmt_opt(sb.batch_min_us, 1),
                fmt_opt(sb.batch_minus_single_us, 1),
                if sb.single_rate_limit_headers == sb.batch_rate_limit_headers {
                    "identical"
                } else {
                    "DIFFER"
                }
            );
        }
        if r.throttled {
            println!("  THROTTLED during reject probes; remaining surfaces skipped");
        }
        if let Some(a) = &r.auth_probe {
            print_auth(a);
        }
    }
    println!(
        "\nSurface catalog is from public docs (evidence=docs) until observed; batch limits are documented maxima."
    );
}

fn print_auth(a: &AuthProbeReport) {
    let q = |s: &Option<NsSummary>| match s {
        Some(s) => format!("{}/{}/{}", us(s.p50_ns), us(s.p95_ns), us(s.p99_ns)),
        None => "-".into(),
    };
    println!(
        "  AUTH PROBE {} via {} ({}): {}; {} orders sent; cleanup {}",
        a.instrument
            .as_ref()
            .map(|i| i.symbol.as_str())
            .unwrap_or("?"),
        a.rest_base,
        a.addr.map(|x| x.to_string()).unwrap_or_else(|| "-".into()),
        status_text(&a.status),
        a.orders_sent,
        if a.cleanup.nothing_sent {
            "not needed (nothing sent)".to_string()
        } else if a.cleanup.verified_empty {
            "VERIFIED (no open orders on the symbol)".to_string()
        } else {
            format!(
                "UNCONFIRMED: {} still open, client ids {:?}",
                a.cleanup.still_open.len(),
                a.cleanup.unconfirmed_client_ids
            )
        }
    );
    if let Some(acct) = &a.account {
        match (&acct.snapshot, &acct.error) {
            (Some(s), _) => println!(
                "  fees: maker {} / taker {} bps (catalog {} / {}){}{}",
                fmt_opt(acct.observed_maker_bps, 2),
                fmt_opt(acct.observed_taker_bps, 2),
                acct.catalog_maker_bps,
                acct.catalog_taker_bps,
                if acct.matches_catalog == Some(false) {
                    "  <- DIFFERS from catalog (A-003)"
                } else {
                    ""
                },
                s.tier
                    .as_ref()
                    .map(|t| format!("; tier {t}"))
                    .unwrap_or_default()
            ),
            (None, Some(e)) => println!("  fees: read failed: {e}"),
            (None, None) => {}
        }
    }
    if !a.unexpected_fills.is_empty() {
        println!(
            "  UNEXPECTED FILLS (check positions): {:?}",
            a.unexpected_fills
        );
    }
    println!(
        "  {:<16} {:>4} {:>26} {:>26} {:>12} {:>12}",
        "SCENARIO",
        "OK",
        "PLACE p50/p95/p99 us",
        "CANCEL p50/p95/p99 us",
        "SPREAD us",
        "GATEWAY us"
    );
    for s in &a.single_vs_batch {
        if let Some(why) = &s.skipped {
            println!("  {:<16} skipped: {why}", s.scenario);
            continue;
        }
        println!(
            "  {:<16} {:>4} {:>26} {:>26} {:>12} {:>12}{}",
            s.scenario,
            s.samples_ok,
            q(&s.place_rtt),
            q(&s.cancel_rtt),
            p50(&s.intra_batch_spread),
            p50(&s.server_processing),
            s.failures
                .first()
                .map(|f| format!("  [{}x fail: {f}]", s.failures.len()))
                .unwrap_or_default()
        );
    }
    for m in &a.amend {
        match &m.skipped {
            Some(why) => println!("  amend {:?}/{:?} skipped: {why}", m.via, m.kind),
            None => println!(
                "  amend {:?}/{:?}: {} ok, RTT {} us; id kept {}/changed {}; create time kept {}/changed {}/unknown {}",
                m.via,
                m.kind,
                m.samples_ok,
                q(&m.amend_rtt),
                m.id_preserved,
                m.id_changed,
                m.create_ts_preserved,
                m.create_ts_changed,
                m.create_ts_unknown
            ),
        }
    }
    for c in &a.cancel_replace {
        match &c.skipped {
            Some(why) => println!("  cancel+replace {:?} skipped: {why}", c.via),
            None => println!(
                "  cancel+replace {:?}: {} ok, cancel+place {} us",
                c.via,
                c.samples_ok,
                q(&c.cancel_plus_place)
            ),
        }
    }
    for r in &a.rate_limit_cost {
        if r.skipped.is_some() {
            continue;
        }
        println!(
            "  rate-limit {:?} k={}: cost/request {:?} -> {} per order ({}; {} window rollovers)",
            r.via,
            r.k,
            r.cost_per_request,
            fmt_opt(r.cost_per_order, 2),
            r.bucket.as_deref().unwrap_or("no bucket"),
            r.window_rollovers
        );
    }
}

fn fmt_resolution(ns: u64) -> String {
    match ns {
        n if n >= 1_000_000_000 => format!("{}s", n / 1_000_000_000),
        n if n >= 1_000_000 => format!("{}ms", n / 1_000_000),
        n if n >= 1_000 => format!("{}us", n / 1_000),
        n => format!("{n}ns"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[derive(Parser, Debug)]
    struct Cli {
        #[command(subcommand)]
        command: ProbeCommand,
    }

    fn parse(args: &[&str]) -> Result<ProbeCommand, clap::Error> {
        Cli::try_parse_from(std::iter::once("probe").chain(args.iter().copied())).map(|c| c.command)
    }

    #[test]
    fn zero_counts_and_durations_are_rejected_not_clamped() {
        for args in [
            &["endpoints", "--samples", "0"][..],
            &["endpoints", "--timeout-ms", "0"],
            &["endpoints", "--concurrency", "0"],
            &["endpoints", "--dns-rounds", "0"],
            &["endpoints", "--max-ips", "0"],
            &["ws-race", "--venue", "binance-futures", "--seconds", "0"],
            &["ws-race", "--venue", "binance-futures", "--settle-ms", "0"],
            &[
                "ws-race",
                "--venue",
                "binance-futures",
                "--conns-per-endpoint",
                "0",
            ],
            &["markets", "--book-concurrency", "0"],
            &["markets", "--timeout-ms", "0"],
            &["exec-model", "--reject-samples", "0"],
            &["exec-model", "--samples", "0"],
        ] {
            let err = parse(args).unwrap_err();
            assert!(err.to_string().contains("at least 1"), "{args:?}: {err}");
        }
        let ProbeCommand::Endpoints(e) = parse(&["endpoints", "--samples", "1"]).unwrap() else {
            panic!("endpoints");
        };
        assert_eq!((e.samples, e.timeout_ms), (1, 3000));
    }

    fn exec_args(extra: &[&str]) -> ExecModelArgs {
        let mut args = vec!["exec-model"];
        args.extend_from_slice(extra);
        let ProbeCommand::ExecModel(a) = parse(&args).unwrap() else {
            panic!("exec-model");
        };
        a
    }

    #[test]
    fn auth_probe_needs_explicit_confirmation_and_a_symbol_before_any_network() {
        let a = exec_args(&[
            "--venues",
            "gate-futures",
            "--auth-probe",
            "--auth-symbol",
            "DOGE-USDT",
        ]);
        let err = plan_auth_probe(&a, &[VenueId::GateFutures])
            .err()
            .unwrap()
            .to_string();
        assert!(err.contains("--confirm-far-from-mid"), "{err}");
        let a = exec_args(&[
            "--venues",
            "gate-futures",
            "--auth-probe",
            "--confirm-far-from-mid",
        ]);
        let err = plan_auth_probe(&a, &[VenueId::GateFutures])
            .err()
            .unwrap()
            .to_string();
        assert!(err.contains("--auth-symbol"), "{err}");
    }

    #[test]
    fn auth_probe_refuses_venues_without_a_driver() {
        let a = exec_args(&[
            "--venues",
            "lighter",
            "--auth-probe",
            "--confirm-far-from-mid",
            "--auth-symbol",
            "ETH-USDC",
        ]);
        let err = plan_auth_probe(&a, &[VenueId::Lighter])
            .err()
            .unwrap()
            .to_string();
        assert!(err.contains("lighter is not supported"), "{err}");
        let err = plan_auth_probe(&a, &[VenueId::OkxSwap])
            .err()
            .unwrap()
            .to_string();
        assert!(err.contains("no authenticated driver"), "{err}");
    }

    #[test]
    fn auth_probe_limits_are_enforced_by_the_parser() {
        for bad in [
            &["--distance-pct", "14.99"][..],
            &["--distance-pct", "NaN"],
            &["--distance-pct", "95"],
            &["--max-order-notional", "101"],
            &["--max-order-notional", "0"],
            &["--batch-sizes", "1"],
            &["--batch-sizes", "11"],
            &["--auth-scenarios", "yolo"],
        ] {
            let mut args = vec!["exec-model"];
            args.extend_from_slice(bad);
            assert!(parse(&args).is_err(), "{bad:?} accepted");
        }
        let a = exec_args(&["--distance-pct", "15"]);
        assert_eq!(a.auth.distance_pct, 15.0);
        assert_eq!(a.samples, None, "samples default depends on the mode");
        let a = exec_args(&["--auth-scenarios", "rest_single,ws-batch"]);
        assert_eq!(
            a.auth.auth_scenarios,
            vec![Scenario::RestSingle, Scenario::WsBatch]
        );
    }

    #[test]
    fn auth_url_overrides_are_venue_keyed_and_validated() {
        let m = venue_url_overrides(
            &["hyperliquid=https://api.hyperliquid.xyz".to_string()],
            "--auth-rest-base",
        )
        .unwrap();
        assert_eq!(m[&VenueId::Hyperliquid], "https://api.hyperliquid.xyz");
        assert!(venue_url_overrides(&["nope=https://x".to_string()], "--x").is_err());
        assert!(venue_url_overrides(&["hyperliquid".to_string()], "--x").is_err());
    }

    #[test]
    fn ws_race_urls_keep_commas_in_query_strings() {
        let ProbeCommand::WsRace(a) = parse(&[
            "ws-race",
            "--venue",
            "binance-futures",
            "--urls",
            "wss://a.example/stream?streams=btcusdt@bookTicker,ethusdt@bookTicker",
            "--urls",
            "wss://b.example/ws",
        ])
        .unwrap() else {
            panic!("ws-race");
        };
        assert_eq!(
            a.urls,
            vec![
                "wss://a.example/stream?streams=btcusdt@bookTicker,ethusdt@bookTicker",
                "wss://b.example/ws"
            ]
        );
    }

    #[test]
    fn non_finite_or_negative_ranking_gates_are_rejected() {
        let markets = |extra: &[&str]| {
            let mut args = vec!["markets"];
            args.extend_from_slice(extra);
            let ProbeCommand::Markets(m) = parse(&args).unwrap() else {
                panic!("markets");
            };
            score_params(&m)
        };
        assert!(markets(&[]).is_ok());
        for bad in [
            "--max-spread-bps=NaN",
            "--max-spread-bps=-5",
            "--max-spread-bps=inf",
            "--max-leader-basis-bps=NaN",
            "--participation=NaN",
        ] {
            assert!(markets(&[bad]).is_err(), "{bad}");
        }
    }

    #[test]
    fn resolve_pins_match_normalized_target_hosts() {
        let (host, addrs) = parse_resolve("FAPI.Binance.com=1.2.3.4;5.6.7.8:8443").unwrap();
        assert_eq!(
            host,
            Target::parse("https://FAPI.Binance.com/x").unwrap().host
        );
        assert_eq!(addrs.len(), 2);
        let (host, _) = parse_resolve("[2001:DB8:0::1]=::1").unwrap();
        assert_eq!(host, Target::parse("https://[2001:db8::1]/").unwrap().host);
        assert!(parse_resolve("=1.2.3.4").is_err());
        assert!(parse_resolve("[]=1.2.3.4").is_err());
        assert!(parse_resolve("host=").is_err());
        assert!(parse_resolve("host").is_err());
    }

    #[test]
    fn utc_stamp_formats_known_instants() {
        assert_eq!(utc_stamp(0), "19700101T000000Z");
        // 2026-12-09T13:45:07Z
        assert_eq!(utc_stamp(1_796_823_907_000_000_000), "20261209T134507Z");
    }

    #[test]
    fn out_dir_gets_timestamped_file() {
        let dir = std::env::temp_dir().join(format!("mm-probe-out-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let p = resolve_out_path(
            &PathBuf::from(format!("{}/", dir.display())),
            "endpoints",
            0,
        )
        .unwrap();
        assert_eq!(p, dir.join("endpoints-19700101T000000Z.json"));
        assert!(dir.is_dir());
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
