use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use clap::Args;
use mm_core::{SCALE, SymbolId, SymbolRegistry, VenueId};
use mm_ingest::{ExtraStreams, VenueAdapter, adapter_for_venue_with, implemented_venues};
use mm_recorder::{ArchiveHeader, SegmentDirReader, TickReader};

const SCALE_I128: i128 = SCALE as i128;

/// Validates `--conns` is within `1..=4`.
pub fn validate_conns(conns: u8) -> Result<()> {
    if conns == 0 || conns > 4 {
        bail!("--conns must be in 1..=4, got {conns}");
    }
    Ok(())
}

/// `--pin-ws` for commands that race venue WebSockets through `MultiConnRacer`.
#[derive(Args, Debug, Default)]
pub struct PinWsArgs {
    /// Dial a WS hostname at a fixed edge address instead of DNS (`HOST=IP:PORT`, repeatable;
    /// e.g. a same-AZ IP found with `mm probe`). TLS SNI and the HTTP `Host` header keep the
    /// hostname; racing sockets spread across a host's pinned addresses like DNS A records.
    #[arg(long = "pin-ws", value_name = "HOST=IP:PORT")]
    pub pin_ws: Vec<String>,
}

impl PinWsArgs {
    /// Groups the `--pin-ws` flags into per-host address lists (hosts lowercased, as in URLs).
    pub fn pinned_ws_addrs(&self) -> Result<HashMap<String, Vec<SocketAddr>>> {
        let mut out: HashMap<String, Vec<SocketAddr>> = HashMap::new();
        for entry in &self.pin_ws {
            let Some((host, addr)) = entry.split_once('=') else {
                bail!("--pin-ws expects HOST=IP:PORT, got '{entry}'");
            };
            let host = host.trim();
            if host.is_empty() {
                bail!("--pin-ws '{entry}' has an empty HOST");
            }
            let addr: SocketAddr = addr.trim().parse().with_context(|| {
                format!("--pin-ws '{entry}': '{addr}' is not an IP:PORT socket address")
            })?;
            out.entry(host.to_ascii_lowercase()).or_default().push(addr);
        }
        Ok(out)
    }
}

/// `--funding` / `--liquidations`: opt-in derivatives streams on venues that publish them.
#[derive(Args, Debug, Default, Clone, Copy)]
pub struct ExtraStreamArgs {
    /// Also stream mark/index/funding (`MarkFunding`), open interest and, on Deribit, the DVOL
    /// volatility index where the venue publishes them (Binance, Bybit, OKX, Gate, Hyperliquid,
    /// Lighter, Deribit). Off by default: adds ~1-10 events/s per symbol.
    #[arg(long)]
    pub funding: bool,

    /// Also stream forced-order (`Liquidation`) reports where the venue publishes them
    /// (Binance `!forceOrder@arr`, Bybit `allLiquidation`, OKX `liquidation-orders`, Lighter and
    /// Extended liquidation fills).
    #[arg(long)]
    pub liquidations: bool,
}

impl ExtraStreamArgs {
    pub fn streams(&self) -> ExtraStreams {
        ExtraStreams {
            funding: self.funding,
            liquidations: self.liquidations,
        }
    }
}

/// Expands venue tokens (`all`, `leaders`, `long-tail`, or explicit venue names) into a
/// deduplicated, order-preserving list of [`VenueId`]s.
///
/// Presets cover the crypto venues only: `SIGNAL_ONLY` reference feeds (Upbit, Bithumb,
/// Swissquote) quote other markets (`BTC-KRW`, `XAU-USD`) and are added by name.
pub fn resolve_venues(raw_venues: &[String]) -> Result<Vec<VenueId>> {
    if raw_venues.is_empty() {
        bail!("at least one venue or preset (all|leaders|long-tail) must be provided");
    }

    let mut out = Vec::new();
    let mut seen = HashSet::new();

    let mut push_unique = |v: VenueId| {
        if seen.insert(v) {
            out.push(v);
        }
    };

    for raw in raw_venues {
        let token = raw.trim().to_ascii_lowercase().replace('_', "-");
        match token.as_str() {
            "all" => {
                for &v in implemented_venues() {
                    if !v.is_signal_only() {
                        push_unique(v);
                    }
                }
            }
            "leaders" | "tier-1" | "tier1" => {
                for &v in implemented_venues() {
                    if !v.is_long_tail() && !v.is_signal_only() {
                        push_unique(v);
                    }
                }
            }
            "long-tail" | "longtail" => {
                for &v in implemented_venues() {
                    if v.is_long_tail() && !v.is_signal_only() {
                        push_unique(v);
                    }
                }
            }
            "" => bail!("empty venue token in --venues"),
            _ => {
                let venue: VenueId = raw
                    .parse()
                    .with_context(|| format!("unknown venue '{raw}' (run `mm venues` to list valid venues, or use all|leaders|long-tail)"))?;
                push_unique(venue);
            }
        }
    }

    if out.is_empty() {
        bail!("no venues matched --venues");
    }
    Ok(out)
}

pub type AdapterList = Vec<Arc<dyn VenueAdapter>>;

/// Resolves venue tokens and constructs their corresponding [`VenueAdapter`] instances.
pub fn resolve_venues_and_adapters(
    raw_venues: &[String],
    extra: ExtraStreams,
) -> Result<(Vec<VenueId>, AdapterList)> {
    let venues = resolve_venues(raw_venues)?;
    let adapters = adapters_for_venues_with(&venues, extra)?;
    Ok((venues, adapters))
}

/// Builds [`VenueAdapter`] instances (BBO + trades only) for an explicit slice of [`VenueId`]s.
pub fn adapters_for_venues(venues: &[VenueId]) -> Result<AdapterList> {
    adapters_for_venues_with(venues, ExtraStreams::NONE)
}

/// Builds [`VenueAdapter`] instances that also subscribe the opt-in `extra` streams.
pub fn adapters_for_venues_with(venues: &[VenueId], extra: ExtraStreams) -> Result<AdapterList> {
    let mut adapters = Vec::with_capacity(venues.len());
    for &venue in venues {
        let adapter = adapter_for_venue_with(venue, extra).ok_or_else(|| {
            let avail: Vec<&str> = implemented_venues().iter().map(|v| v.as_str()).collect();
            anyhow::anyhow!(
                "venue '{}' adapter is not wired (available: {})",
                venue,
                avail.join(", ")
            )
        })?;
        adapters.push(adapter);
    }
    Ok(adapters)
}

/// Builds a [`SymbolRegistry`] from canonical symbol strings and returns `(registry, canonical_names)`.
pub fn build_symbol_registry(symbols: &[String]) -> Result<(Arc<SymbolRegistry>, Vec<String>)> {
    if symbols.is_empty() {
        bail!("at least one canonical symbol (e.g. BTC-USDT) must be provided");
    }
    let registry = Arc::new(
        SymbolRegistry::from_symbols(symbols)
            .context("invalid symbol in --symbols (expected canonical BASE-QUOTE, e.g. BTC-USDT)")?,
    );
    let canonical_symbols: Vec<String> = registry
        .all_ids()
        .into_iter()
        .filter_map(|id| registry.name(id).map(ToString::to_string))
        .collect();
    Ok((registry, canonical_symbols))
}

/// Reads the header from a `.mmtick.zst` file or the first segment in a recording directory,
/// resolving `symbol` (case-insensitive canonical `BASE-QUOTE`) to its [`SymbolId`].
pub fn resolve_symbol_id_from_path(path: &Path, symbol: &str) -> Result<(SymbolId, String)> {
    let wanted = canonicalize_symbol_arg(symbol)?;
    let header = read_first_header(path)?;
    find_symbol_in_header(&header, &wanted).with_context(|| {
        format!(
            "symbol '{}' not found in {} (available symbols: [{}])",
            wanted,
            path.display(),
            header.symbols.join(", ")
        )
    })
}

/// Normalizes a user-supplied symbol string (`btc-usdt` -> `BTC-USDT`) and validates `BASE-QUOTE`.
pub fn canonicalize_symbol_arg(raw: &str) -> Result<String> {
    let mut reg = SymbolRegistry::new();
    let id = reg
        .register(raw)
        .with_context(|| format!("invalid symbol '{raw}' (expected canonical BASE-QUOTE, e.g. BTC-USDT)"))?;
    Ok(reg
        .name(id)
        .expect("just registered symbol")
        .to_string())
}

/// Reads the [`ArchiveHeader`] from a single `.mmtick.zst` file or the earliest segment in a directory.
pub fn read_first_header(path: &Path) -> Result<ArchiveHeader> {
    if path.is_dir() {
        let reader = SegmentDirReader::open(path)
            .with_context(|| format!("failed to scan segment directory {}", path.display()))?;
        let first = reader.segment_paths().first().ok_or_else(|| {
            anyhow::anyhow!("no finalized .mmtick.zst segments found in {}", path.display())
        })?;
        TickReader::read_header(first)
            .with_context(|| format!("failed to read archive header from {}", first.display()))
    } else {
        TickReader::read_header(path)
            .with_context(|| format!("failed to read archive header from {}", path.display()))
    }
}

/// Looks up a canonical symbol name inside an [`ArchiveHeader`].
pub fn find_symbol_in_header(header: &ArchiveHeader, canonical: &str) -> Result<(SymbolId, String)> {
    for (idx, sym) in header.symbols.iter().enumerate() {
        if sym.eq_ignore_ascii_case(canonical) {
            let id = u16::try_from(idx)
                .map(SymbolId)
                .context("archive symbol index exceeds u16::MAX")?;
            return Ok((id, sym.clone()));
        }
    }
    bail!("symbol '{canonical}' not present in archive header")
}

/// Ctrl-C (`SIGINT`) and `SIGTERM` listeners, installed when constructed.
///
/// Install once before an event loop and `select!` on [`ShutdownSignal::recv`] every iteration.
/// The handlers stay registered between polls, so a signal that lands while the loop is busy (a
/// slow RPC poll, an order submit) is delivered at the next `recv`. Calling [`shutdown_signal`]
/// afresh inside a loop instead re-registers each iteration: a signal between two registrations
/// is lost, and one before the first poll kills the process before its exit sequence runs.
pub struct ShutdownSignal {
    #[cfg(unix)]
    sigint: tokio::signal::unix::Signal,
    #[cfg(unix)]
    sigterm: tokio::signal::unix::Signal,
}

impl ShutdownSignal {
    /// Installs the handlers now; fails loudly if the OS refuses one.
    pub fn install() -> Result<Self> {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{SignalKind, signal};
            Ok(Self {
                sigint: signal(SignalKind::interrupt())
                    .context("failed to install the SIGINT handler")?,
                sigterm: signal(SignalKind::terminate())
                    .context("failed to install the SIGTERM handler")?,
            })
        }
        #[cfg(not(unix))]
        {
            Ok(Self {})
        }
    }

    /// Resolves with the name of the first signal received. Cancel-safe: a `select!` that drops
    /// this future loses no signal.
    pub async fn recv(&mut self) -> &'static str {
        #[cfg(unix)]
        {
            tokio::select! {
                _ = self.sigint.recv() => "SIGINT",
                _ = self.sigterm.recv() => "SIGTERM",
            }
        }
        #[cfg(not(unix))]
        {
            // No persistent listener off Unix: a Ctrl-C between two polls is lost.
            let _ = tokio::signal::ctrl_c().await;
            "SIGINT"
        }
    }
}

/// One-shot [`ShutdownSignal`], installed when first polled, for commands that await a single
/// stop (`ship`, `shadow`). Prefer [`ShutdownSignal::install`] before an event loop: it fails
/// the command when a handler cannot be installed, where this can only log it and fall back to
/// Ctrl-C.
pub async fn shutdown_signal() -> &'static str {
    match ShutdownSignal::install() {
        Ok(mut signals) => signals.recv().await,
        Err(err) => {
            tracing::error!(
                error = %format!("{err:#}"),
                "shutdown signal handlers not installed: only Ctrl-C (if it can register) stops this command"
            );
            let _ = tokio::signal::ctrl_c().await;
            "SIGINT"
        }
    }
}

/// Formats an exact `1e-8` fixed-point `i128` quantity/value to 4 decimal places for display.
pub fn fmt_e8(v: i128) -> String {
    let neg = v < 0;
    let abs = v.abs();
    let whole = abs / SCALE_I128;
    let frac = (abs % SCALE_I128) / 10_000;
    if neg {
        format!("-{whole}.{frac:04}")
    } else {
        format!("{whole}.{frac:04}")
    }
}

/// Formats byte counts cleanly for terminal summaries.
pub fn fmt_bytes(bytes: u64) -> String {
    const KIB: f64 = 1024.0;
    const MIB: f64 = 1024.0 * 1024.0;
    const GIB: f64 = 1024.0 * 1024.0 * 1024.0;
    let b = bytes as f64;
    if b >= GIB {
        format!("{:.2} GiB", b / GIB)
    } else if b >= MIB {
        format!("{:.2} MiB", b / MIB)
    } else if b >= KIB {
        format!("{:.2} KiB", b / KIB)
    } else {
        format!("{bytes} B")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pins(flags: &[&str]) -> Result<HashMap<String, Vec<SocketAddr>>> {
        PinWsArgs {
            pin_ws: flags.iter().map(|f| f.to_string()).collect(),
        }
        .pinned_ws_addrs()
    }

    #[test]
    fn pin_ws_groups_repeated_hosts_and_rejects_malformed_entries() {
        let got = pins(&[
            "FStream.Binance.com=13.230.1.2:443",
            "fstream.binance.com=13.230.1.3:443",
            "stream.bytick.com=[2600:9000::1]:443",
        ])
        .unwrap();
        assert_eq!(
            got["fstream.binance.com"],
            vec![
                "13.230.1.2:443".parse::<SocketAddr>().unwrap(),
                "13.230.1.3:443".parse().unwrap()
            ]
        );
        assert_eq!(
            got["stream.bytick.com"],
            vec!["[2600:9000::1]:443".parse::<SocketAddr>().unwrap()]
        );

        for bad in [
            "fstream.binance.com",
            "=13.230.1.2:443",
            "fstream.binance.com=13.230.1.2",
            "fstream.binance.com=not-an-ip:443",
        ] {
            assert!(pins(&[bad]).is_err(), "'{bad}' must be rejected");
        }
    }
}
