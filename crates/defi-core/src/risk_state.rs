//! Crash-safe, cross-restart persistence of [`DefiRiskGuard`](crate::DefiRiskGuard) daily
//! counters and its HALT latch (M2).
//!
//! Without it every `mm defi run` process starts from `$0` daily loss, `$0` gas burn and no
//! halt, so the `$35` cap is per process rather than per day, and a halted strategy restarted by
//! systemd (or by hand) trades again. [`DefiRiskStateStore`] keeps one JSON file per strategy and
//! network holding a [`DefiRiskDurableState`]:
//!
//! - Writes are atomic: `<path>.<pid>.<seq>.tmp` (mode `0600`) -> `fsync` -> `rename` ->
//!   `fsync(parent dir)`, so a crash leaves either the old or the new complete file.
//! - Only one process may own a state file: [`DefiRiskStateStore::open`] takes an exclusive
//!   non-blocking advisory lock on the sibling `<path>.lock` and holds it for the store's
//!   lifetime; a second engine on the same strategy fails loudly instead of racing writes.
//! - A missing file starts fresh; an unreadable, corrupt, or foreign (other strategy or network)
//!   file fails loudly and is never re-initialized.
//!
//! The file layout and locking mirror `mm_risk::ExperimentRiskLatch`, whose helpers are private
//! to `crates/risk`.
//!
//! Every method performs blocking file I/O (`fsync`); call it from
//! `tokio::task::spawn_blocking` or a dedicated thread, never on a Tokio I/O worker.

use std::ffi::OsString;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::risk::DefiRiskDurableState;

const STATE_SCHEMA_VERSION: u32 = 1;

#[derive(Debug, Error)]
pub enum DefiRiskStateError {
    #[error("risk state file '{path}': {op} failed: {source}")]
    Io {
        path: String,
        op: &'static str,
        #[source]
        source: std::io::Error,
    },
    #[error("risk state file '{path}' is corrupt: {reason}")]
    Corrupt { path: String, reason: String },
    #[error("risk state file '{path}' belongs to another run: {reason}")]
    Mismatch { path: String, reason: String },
    #[error(
        "risk state lock '{lock_path}' is held by another process; only one engine may run a strategy's risk state at a time"
    )]
    Locked { lock_path: String },
}

/// On-disk risk state (schema v1).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DefiRiskStateFile {
    pub schema_version: u32,
    pub strategy_id: String,
    /// `"mainnet"` or `"testnet"`: a testnet halt never blocks mainnet and vice versa.
    pub network: String,
    pub state: DefiRiskDurableState,
    pub updated_utc_ms: u64,
}

/// Exclusive owner of one strategy's persisted risk state (see module docs).
#[derive(Debug)]
pub struct DefiRiskStateStore {
    path: PathBuf,
    /// Exclusive advisory lock on `<path>.lock`, released when the store is dropped.
    _lock: File,
    strategy_id: String,
    network: String,
    last_written: DefiRiskDurableState,
}

impl DefiRiskStateStore {
    /// Locks and loads `path`, or creates and persists a fresh state when it does not exist
    /// (creating missing parent directories). Returns the store and the state to restore.
    pub fn open(
        path: &Path,
        strategy_id: &str,
        network: &str,
    ) -> Result<(Self, DefiRiskDurableState), DefiRiskStateError> {
        let io_err = |op: &'static str, source: std::io::Error| DefiRiskStateError::Io {
            path: path.display().to_string(),
            op,
            source,
        };
        if path.file_name().is_none() {
            return Err(DefiRiskStateError::Corrupt {
                path: path.display().to_string(),
                reason: "path has no file name".into(),
            });
        }
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent).map_err(|e| io_err("create parent dir", e))?;
        }
        let lock = acquire_lock(path)?;
        let state = match fs::read(path) {
            Ok(bytes) => {
                let file = parse_state(path, &bytes)?;
                if file.strategy_id != strategy_id || file.network != network {
                    return Err(DefiRiskStateError::Mismatch {
                        path: path.display().to_string(),
                        reason: format!(
                            "file is for strategy {:?} on {:?}, this run is {strategy_id:?} on {network:?}",
                            file.strategy_id, file.network
                        ),
                    });
                }
                file.state
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                let fresh = DefiRiskDurableState::default();
                write_state_atomic(path, &state_file(strategy_id, network, &fresh))?;
                fresh
            }
            Err(source) => return Err(io_err("read", source)),
        };
        Ok((
            Self {
                path: path.to_path_buf(),
                _lock: lock,
                strategy_id: strategy_id.to_string(),
                network: network.to_string(),
                last_written: state.clone(),
            },
            state,
        ))
    }

    #[inline]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Atomically writes `state` unless it equals the last written state. Returns whether a
    /// write happened.
    pub fn persist(&mut self, state: &DefiRiskDurableState) -> Result<bool, DefiRiskStateError> {
        if *state == self.last_written {
            return Ok(false);
        }
        write_state_atomic(
            &self.path,
            &state_file(&self.strategy_id, &self.network, state),
        )?;
        self.last_written = state.clone();
        Ok(true)
    }
}

fn state_file(strategy_id: &str, network: &str, state: &DefiRiskDurableState) -> DefiRiskStateFile {
    DefiRiskStateFile {
        schema_version: STATE_SCHEMA_VERSION,
        strategy_id: strategy_id.to_string(),
        network: network.to_string(),
        state: state.clone(),
        updated_utc_ms: now_utc_ms(),
    }
}

fn parse_state(path: &Path, bytes: &[u8]) -> Result<DefiRiskStateFile, DefiRiskStateError> {
    let corrupt = |reason: String| DefiRiskStateError::Corrupt {
        path: path.display().to_string(),
        reason,
    };
    let file: DefiRiskStateFile =
        serde_json::from_slice(bytes).map_err(|e| corrupt(format!("invalid JSON: {e}")))?;
    if file.schema_version != STATE_SCHEMA_VERSION {
        return Err(corrupt(format!(
            "unsupported schema_version {} (expected {STATE_SCHEMA_VERSION})",
            file.schema_version
        )));
    }
    match (file.state.halted, file.state.halt_reason.as_deref()) {
        (true, Some(reason)) if !reason.is_empty() => {}
        (false, None) => {}
        (halted, reason) => {
            return Err(corrupt(format!(
                "inconsistent halt fields (halted={halted}, halt_reason={reason:?})"
            )));
        }
    }
    if file.state.daily_gas_burn_usd_e8 < 0 {
        return Err(corrupt(format!(
            "daily_gas_burn_usd_e8 must be >= 0, got {}",
            file.state.daily_gas_burn_usd_e8
        )));
    }
    Ok(file)
}

/// Opens (creating if needed, mode `0600`) `<state_path>.lock` and takes an exclusive
/// non-blocking advisory lock on it. The lock file is never renamed or deleted, so every process
/// opening the same state contends on the same inode; the OS drops the lock when the handle
/// closes (store dropped, process exit, or crash).
fn acquire_lock(state_path: &Path) -> Result<File, DefiRiskStateError> {
    let mut lock_name = OsString::from(state_path.as_os_str());
    lock_name.push(".lock");
    let lock_path = PathBuf::from(lock_name);
    let mut opts = OpenOptions::new();
    opts.read(true).write(true).create(true).truncate(false);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let file = opts.open(&lock_path).map_err(|source| DefiRiskStateError::Io {
        path: lock_path.display().to_string(),
        op: "open lock file",
        source,
    })?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(fs::TryLockError::WouldBlock) => Err(DefiRiskStateError::Locked {
            lock_path: lock_path.display().to_string(),
        }),
        Err(fs::TryLockError::Error(source)) => Err(DefiRiskStateError::Io {
            path: lock_path.display().to_string(),
            op: "lock",
            source,
        }),
    }
}

/// Writes `file` to `path` atomically (see module docs). The PID + per-process sequence makes
/// every temp name unique, so two writers can never truncate each other's temp file even if the
/// advisory lock were bypassed.
fn write_state_atomic(path: &Path, file: &DefiRiskStateFile) -> Result<(), DefiRiskStateError> {
    let io_err = |op: &'static str, source: std::io::Error| DefiRiskStateError::Io {
        path: path.display().to_string(),
        op,
        source,
    };
    let bytes = serde_json::to_vec_pretty(file).map_err(|e| DefiRiskStateError::Corrupt {
        path: path.display().to_string(),
        reason: format!("serialize state: {e}"),
    })?;
    static TMP_SEQ: AtomicU64 = AtomicU64::new(0);
    let mut tmp_name = OsString::from(path.as_os_str());
    tmp_name.push(format!(
        ".{}.{}.tmp",
        std::process::id(),
        TMP_SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let tmp_path = PathBuf::from(tmp_name);

    let mut opts = OpenOptions::new();
    opts.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut tmp = opts.open(&tmp_path).map_err(|e| io_err("create tmp", e))?;
    tmp.write_all(&bytes).map_err(|e| io_err("write tmp", e))?;
    tmp.write_all(b"\n").map_err(|e| io_err("write tmp", e))?;
    tmp.sync_all().map_err(|e| io_err("fsync tmp", e))?;
    drop(tmp);
    fs::rename(&tmp_path, path).map_err(|e| io_err("rename", e))?;
    let parent = match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    };
    File::open(parent)
        .and_then(|dir| dir.sync_all())
        .map_err(|e| io_err("fsync parent dir", e))?;
    Ok(())
}

fn now_utc_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis().min(u64::MAX as u128) as u64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::events::{DefiIntent, HyperliquidActionKind, HyperliquidOrderAction};
    use crate::risk::{DefiRiskGuard, DefiRiskLimits, DefiRiskViolation, SECS_PER_UTC_DAY};
    use crate::{ExecutionVenue, UsdE8};

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(tag: &str) -> Self {
            static SEQ: AtomicU64 = AtomicU64::new(0);
            let dir = std::env::temp_dir().join(format!(
                "mm-defi-risk-state-{tag}-{}-{}",
                std::process::id(),
                SEQ.fetch_add(1, Ordering::Relaxed)
            ));
            let _ = fs::remove_dir_all(&dir);
            fs::create_dir_all(&dir).unwrap();
            Self(dir)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    const DAY_100_NOON_S: u64 = 100 * SECS_PER_UTC_DAY + 43_200;

    fn hl_entry(intent_id: u64) -> DefiIntent {
        DefiIntent::HyperliquidAction(HyperliquidOrderAction {
            intent_id,
            strategy_id: "hip3_cross_dex".into(),
            action: HyperliquidActionKind::PlaceOrder {
                dex: "xyz".into(),
                coin: "NVDA".into(),
                is_buy: true,
                price_e8: 100_00000000,
                size_e8: 1_00000000,
                post_only: false,
                reduce_only: false,
            },
            expected_gross_profit_usd_e8: UsdE8::from_dollars(5),
            estimated_fee_usd_e8: UsdE8::from_cents(5),
            notional_usd_e8: UsdE8::from_dollars(100),
            slippage_bps: None,
            max_valid_mono_ns: 0,
            is_inventory_expanding: true,
            is_risk_reducing: false,
        })
    }

    /// A guard as `mm defi run` builds it at startup: restored from the store, HL feed alive.
    fn restored_guard(saved: &DefiRiskDurableState, now_utc_s: u64) -> DefiRiskGuard {
        let mut guard = DefiRiskGuard::new(DefiRiskLimits::default());
        guard.restore_durable_state(saved, now_utc_s);
        guard.record_venue_heartbeat(ExecutionVenue::HyperliquidL1, 1_000);
        guard
    }

    #[test]
    fn a_halt_and_same_day_loss_survive_a_restart_and_block_new_entries() {
        let dir = TempDir::new("restart");
        let path = dir.0.join("defi").join("hip3_cross_dex.risk.json");

        // Run 1: books a $30 loss and 2 reverts, then latches HALT.
        {
            let (mut store, saved) = DefiRiskStateStore::open(&path, "hip3_cross_dex", "mainnet").unwrap();
            assert_eq!(saved, DefiRiskDurableState::default(), "first run starts fresh");
            let mut guard = restored_guard(&saved, DAY_100_NOON_S);
            guard.advance_utc_timestamp_s(DAY_100_NOON_S);
            guard.record_tx_outcome(&crate::TxOutcome {
                realized_pnl_usd_e8: UsdE8::from_dollars(-30),
                ..crate::TxOutcome::rejected(&hl_entry(1), "partial fill")
            });
            guard.halt("operator kill switch");
            assert!(store.persist(&guard.durable_state()).unwrap());
        }

        // Run 2 (same UTC day): the store reopens after the first process released its lock.
        let (mut store, saved) = DefiRiskStateStore::open(&path, "hip3_cross_dex", "mainnet").unwrap();
        let mut guard = restored_guard(&saved, DAY_100_NOON_S + 60);
        assert!(guard.is_halted(), "a restart must never clear a latched HALT");
        assert_eq!(guard.halt_reason(), Some("operator kill switch"));
        assert_eq!(guard.daily_realized_pnl_e8(), UsdE8::from_dollars(-30));
        assert!(matches!(
            guard.check_intent(&hl_entry(2), 1_000),
            Err(DefiRiskViolation::Halted { .. })
        ));

        // Restarting again and again keeps the same state (the reason does not accumulate).
        store.persist(&guard.durable_state()).unwrap();
        drop(store);
        let (_store, again) = DefiRiskStateStore::open(&path, "hip3_cross_dex", "mainnet").unwrap();
        assert_eq!(again, guard.durable_state());
    }

    #[test]
    fn a_restored_loss_near_the_cap_still_trips_it_and_a_new_utc_day_resets_counters_but_not_the_halt()
    {
        // A $34 same-day loss is restored: $1 more of unrealized loss hits the $35 cap.
        let saved = DefiRiskDurableState {
            utc_day_index: Some(100),
            daily_realized_pnl_e8: UsdE8::from_dollars(-34).0,
            daily_gas_burn_usd_e8: UsdE8::from_dollars(3).0,
            consecutive_reverts: 1,
            halted: false,
            halt_reason: None,
            start_equity_usd_e8: Some(UsdE8::from_dollars(1_000).0),
            experiment_realized_pnl_e8: UsdE8::from_dollars(-34).0,
        };
        let mut guard = restored_guard(&saved, DAY_100_NOON_S);
        assert!(guard.check_intent(&hl_entry(1), 1_000).is_ok());
        guard.record_unrealized_pnl_e8("hip3_cross_dex", UsdE8::from_dollars(-1));
        assert!(guard.is_halted(), "restored $34 + $1 unrealized must trip the $35 cap");

        // Next UTC day: daily counters roll over, the revert streak does not...
        let mut next_day = restored_guard(&saved, DAY_100_NOON_S + SECS_PER_UTC_DAY);
        assert_eq!(next_day.daily_realized_pnl_e8(), UsdE8::ZERO);
        assert_eq!(next_day.daily_gas_burn_usd_e8(), UsdE8::ZERO);
        assert_eq!(next_day.consecutive_reverts(), 1);
        assert!(!next_day.is_halted());
        // ...and neither does the experiment loss: $1 more on the new day still hits the cap.
        next_day.record_unrealized_pnl_e8("hip3_cross_dex", UsdE8::from_dollars(-1));
        assert!(next_day.is_halted(), "the experiment cap spans UTC days");

        // ...but a persisted HALT survives the rollover.
        let halted = DefiRiskDurableState {
            halted: true,
            halt_reason: Some("gate 8 (daily loss)".into()),
            ..saved
        };
        assert!(restored_guard(&halted, DAY_100_NOON_S + SECS_PER_UTC_DAY).is_halted());
    }

    #[test]
    fn a_state_file_written_before_the_experiment_fields_still_loads() {
        let dir = TempDir::new("legacy");
        let path = dir.0.join("hip3_cross_dex.risk.json");
        fs::write(
            &path,
            r#"{"schema_version":1,"strategy_id":"hip3_cross_dex","network":"mainnet","updated_utc_ms":1,
               "state":{"utc_day_index":100,"daily_realized_pnl_e8":-500000000,"daily_gas_burn_usd_e8":0,
                        "consecutive_reverts":0,"halted":true,"halt_reason":"gate 8 (daily loss)"}}"#,
        )
        .unwrap();
        let (_store, saved) = DefiRiskStateStore::open(&path, "hip3_cross_dex", "mainnet").unwrap();
        assert!(saved.halted);
        assert_eq!(saved.start_equity_usd_e8, None);
        assert_eq!(saved.experiment_realized_pnl_e8, 0);
    }

    #[test]
    fn a_second_engine_cannot_open_a_locked_state_and_foreign_or_corrupt_files_fail_loudly() {
        let dir = TempDir::new("lock");
        let path = dir.0.join("hip3_cross_dex.risk.json");
        let (first, _) = DefiRiskStateStore::open(&path, "hip3_cross_dex", "mainnet").unwrap();
        let err = DefiRiskStateStore::open(&path, "hip3_cross_dex", "mainnet").unwrap_err();
        assert!(matches!(err, DefiRiskStateError::Locked { .. }), "{err}");
        drop(first);

        // A testnet run can never load (and so never clear) the mainnet file.
        let err = DefiRiskStateStore::open(&path, "hip3_cross_dex", "testnet").unwrap_err();
        assert!(matches!(err, DefiRiskStateError::Mismatch { .. }), "{err}");

        // A truncated file is reported, never silently re-initialized to a fresh $0 state.
        fs::write(&path, b"{\"schema_version\": 1, \"strat").unwrap();
        let err = DefiRiskStateStore::open(&path, "hip3_cross_dex", "mainnet").unwrap_err();
        assert!(matches!(err, DefiRiskStateError::Corrupt { .. }), "{err}");
        assert_eq!(fs::read(&path).unwrap(), b"{\"schema_version\": 1, \"strat");
    }
}
