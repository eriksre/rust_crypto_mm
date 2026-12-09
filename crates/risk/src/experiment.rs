//! Crash-safe cumulative experiment loss-cap latch for `$30–$40` live canaries.
//!
//! [`HardRiskGuard`](crate::HardRiskGuard) keeps session PnL in memory, so a crash, a systemd
//! restart, or a fresh process would start again from `$0` and could lose another full budget.
//! [`ExperimentRiskLatch`] persists the experiment's cumulative realized PnL, fees, starting
//! venue equity and the HALT latch to a single JSON state file written atomically
//! (tmp file + `fsync` + `rename` + parent-directory `fsync`), and evaluates the
//! exchange-authoritative loss
//!
//! `effective_loss = max(ledger_loss, start_equity - live_equity)`
//!
//! against `max_experiment_loss_e8` (default `$35`). Once halted, the latch can only be cleared
//! by starting a new experiment id (new operator sign-off); the engine must exit with
//! [`RISK_HALT_EXIT_CODE`] so `RestartPreventExitStatus=42` keeps systemd from restarting it.
//!
//! Only one process may own an experiment at a time: [`ExperimentRiskLatch::open`] takes an
//! exclusive non-blocking advisory lock on the sibling `<state file>.lock` and holds it for the
//! latch's lifetime, so a second engine started on the same experiment fails loudly instead of
//! racing the first one's writes.
//!
//! Every method that changes state persists before returning and performs blocking file I/O
//! (`fsync`). Call them from `tokio::task::spawn_blocking` or a dedicated risk thread, never
//! directly on a Tokio I/O worker.

use std::ffi::OsString;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use mm_core::SCALE;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tracing::{error, warn};

/// Process exit code for "experiment loss cap breached; do not restart".
///
/// `infra/aws/systemd/mm-engine.service` sets `RestartPreventExitStatus=42`.
pub const RISK_HALT_EXIT_CODE: i32 = 42;

/// Default per-experiment loss cap: `$35.00`.
pub const DEFAULT_MAX_EXPERIMENT_LOSS_E8: i64 = 35 * SCALE;
/// Smallest allowed per-experiment loss cap: `$30.00`.
pub const MIN_EXPERIMENT_LOSS_CAP_E8: i64 = 30 * SCALE;
/// Largest allowed per-experiment loss cap: `$40.00` (operator's hard canary ceiling).
pub const MAX_EXPERIMENT_LOSS_CAP_E8: i64 = 40 * SCALE;

const STATE_SCHEMA_VERSION: u32 = 1;
const MAX_EXPERIMENT_ID_LEN: usize = 96;

#[derive(Debug, Error)]
pub enum ExperimentLatchError {
    #[error("invalid experiment latch config '{field}': {reason}")]
    Config { field: &'static str, reason: String },
    #[error("experiment state file '{path}': {op} failed: {source}")]
    Io {
        path: String,
        op: &'static str,
        #[source]
        source: std::io::Error,
    },
    #[error("experiment state file '{path}' is corrupt: {reason}")]
    Corrupt { path: String, reason: String },
    #[error("experiment state file '{path}' does not match this run: {reason}")]
    Mismatch { path: String, reason: String },
    #[error(
        "experiment lock '{lock_path}' is held by another process; only one engine may run an experiment at a time"
    )]
    Locked { lock_path: String },
    #[error(
        "experiment '{experiment_id}' is permanently HALTED ({reason}); exit with code {RISK_HALT_EXIT_CODE} and start a new signed-off experiment"
    )]
    Halted {
        experiment_id: String,
        reason: String,
    },
}

/// Startup parameters for [`ExperimentRiskLatch::open`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExperimentLatchConfig {
    /// Absolute state file path, e.g. `/var/lib/mm/state/exp_<id>.risk.json`.
    pub state_path: PathBuf,
    /// Operator-signed experiment identifier (`[A-Za-z0-9._-]`, max 96 bytes).
    pub experiment_id: String,
    /// Loss cap in quote `1e-8` units; must be within `$30..=$40`.
    pub max_experiment_loss_e8: i64,
    /// Venue equity measured before the first order of the experiment. Only used when the
    /// state file does not exist yet; an existing file keeps its original baseline.
    pub start_equity_e8: i128,
}

impl ExperimentLatchConfig {
    fn validate(&self) -> Result<(), ExperimentLatchError> {
        let id = &self.experiment_id;
        if id.is_empty()
            || id.len() > MAX_EXPERIMENT_ID_LEN
            || !id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
        {
            return Err(ExperimentLatchError::Config {
                field: "experiment_id",
                reason: format!(
                    "must be 1..={MAX_EXPERIMENT_ID_LEN} bytes of [A-Za-z0-9._-], got {id:?}"
                ),
            });
        }
        if !(MIN_EXPERIMENT_LOSS_CAP_E8..=MAX_EXPERIMENT_LOSS_CAP_E8)
            .contains(&self.max_experiment_loss_e8)
        {
            return Err(ExperimentLatchError::Config {
                field: "max_experiment_loss_e8",
                reason: format!(
                    "must be within {MIN_EXPERIMENT_LOSS_CAP_E8}..={MAX_EXPERIMENT_LOSS_CAP_E8} ($30-$40), got {}",
                    self.max_experiment_loss_e8
                ),
            });
        }
        if self.start_equity_e8 <= 0 {
            return Err(ExperimentLatchError::Config {
                field: "start_equity_e8",
                reason: format!("must be > 0, got {}", self.start_equity_e8),
            });
        }
        if self.state_path.file_name().is_none() {
            return Err(ExperimentLatchError::Config {
                field: "state_path",
                reason: format!("'{}' has no file name", self.state_path.display()),
            });
        }
        Ok(())
    }
}

/// On-disk experiment risk state (schema v1). All money fields are `1e-8` fixed-point integers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExperimentRiskState {
    pub schema_version: u32,
    pub experiment_id: String,
    pub max_experiment_loss_e8: i64,
    pub start_equity_e8: i128,
    /// Gross realized trading PnL (before fees) summed across every process run.
    pub cumulative_realized_pnl_e8: i128,
    /// Fees summed across every process run (`>0` paid, `<0` rebate).
    pub cumulative_fees_e8: i128,
    /// Latest mark-to-market unrealized PnL of the current run's ledger.
    pub latest_unrealized_pnl_e8: i128,
    /// Latest exchange-reported account equity (`None` until the first equity check).
    pub latest_equity_e8: Option<i128>,
    pub halted: bool,
    pub halt_reason: Option<String>,
    pub updated_utc_ms: u64,
}

impl ExperimentRiskState {
    /// `-(realized - fees + unrealized)`: positive means the local ledger shows a loss.
    pub fn ledger_loss_e8(&self) -> i128 {
        self.cumulative_realized_pnl_e8
            .saturating_sub(self.cumulative_fees_e8)
            .saturating_add(self.latest_unrealized_pnl_e8)
            .saturating_neg()
    }

    /// `start_equity - latest_equity`: positive means the venue shows a loss.
    pub fn equity_loss_e8(&self) -> Option<i128> {
        self.latest_equity_e8
            .map(|eq| self.start_equity_e8.saturating_sub(eq))
    }

    /// `max(ledger_loss, equity_loss)`: the venue is authoritative whenever it reports more loss.
    pub fn effective_loss_e8(&self) -> i128 {
        let ledger = self.ledger_loss_e8();
        self.equity_loss_e8().map_or(ledger, |eq| ledger.max(eq))
    }
}

/// Result of a latch evaluation that persisted successfully.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExperimentLatchStatus {
    Trading { effective_loss_e8: i128 },
    Halted { reason: String },
}

impl ExperimentLatchStatus {
    #[inline]
    pub fn is_halted(&self) -> bool {
        matches!(self, Self::Halted { .. })
    }
}

/// Persistent, cross-restart experiment loss-cap latch (see module docs).
#[derive(Debug)]
pub struct ExperimentRiskLatch {
    path: PathBuf,
    /// Exclusive advisory lock on `<path>.lock`, released when the latch is dropped.
    _lock: File,
    state: ExperimentRiskState,
    /// Realized PnL and fees accumulated by earlier process runs, captured at `open()`.
    carried_realized_pnl_e8: i128,
    carried_fees_e8: i128,
}

impl ExperimentRiskLatch {
    /// Loads the experiment state file, or creates and persists a fresh one on the first run.
    ///
    /// Fails loudly (never re-initializes) when the file is unreadable, corrupt, from another
    /// experiment, or records a different loss cap. A halted file loads successfully so callers
    /// can report it; use [`Self::ensure_can_trade`] as the startup gate.
    pub fn open(cfg: ExperimentLatchConfig) -> Result<Self, ExperimentLatchError> {
        cfg.validate()?;
        let path = cfg.state_path.clone();
        let lock = acquire_experiment_lock(&path)?;
        let state = match fs::read(&path) {
            Ok(bytes) => {
                let state = parse_state(&path, &bytes)?;
                if state.experiment_id != cfg.experiment_id {
                    return Err(ExperimentLatchError::Mismatch {
                        path: path.display().to_string(),
                        reason: format!(
                            "file experiment_id {:?} != configured {:?}",
                            state.experiment_id, cfg.experiment_id
                        ),
                    });
                }
                if state.max_experiment_loss_e8 != cfg.max_experiment_loss_e8 {
                    return Err(ExperimentLatchError::Mismatch {
                        path: path.display().to_string(),
                        reason: format!(
                            "file max_experiment_loss_e8 {} != configured {}; a cap cannot change mid-experiment",
                            state.max_experiment_loss_e8, cfg.max_experiment_loss_e8
                        ),
                    });
                }
                if state.start_equity_e8 != cfg.start_equity_e8 {
                    warn!(
                        experiment_id = %state.experiment_id,
                        file_start_equity_e8 = state.start_equity_e8,
                        configured_start_equity_e8 = cfg.start_equity_e8,
                        "keeping the experiment's original start equity baseline from the state file"
                    );
                }
                state
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                let state = ExperimentRiskState {
                    schema_version: STATE_SCHEMA_VERSION,
                    experiment_id: cfg.experiment_id.clone(),
                    max_experiment_loss_e8: cfg.max_experiment_loss_e8,
                    start_equity_e8: cfg.start_equity_e8,
                    cumulative_realized_pnl_e8: 0,
                    cumulative_fees_e8: 0,
                    latest_unrealized_pnl_e8: 0,
                    latest_equity_e8: None,
                    halted: false,
                    halt_reason: None,
                    updated_utc_ms: now_utc_ms(),
                };
                write_state_atomic(&path, &state)?;
                state
            }
            Err(source) => {
                return Err(ExperimentLatchError::Io {
                    path: path.display().to_string(),
                    op: "read",
                    source,
                });
            }
        };
        Ok(Self {
            path,
            _lock: lock,
            carried_realized_pnl_e8: state.cumulative_realized_pnl_e8,
            carried_fees_e8: state.cumulative_fees_e8,
            state,
        })
    }

    #[inline]
    pub fn path(&self) -> &Path {
        &self.path
    }

    #[inline]
    pub fn state(&self) -> &ExperimentRiskState {
        &self.state
    }

    #[inline]
    pub fn is_halted(&self) -> bool {
        self.state.halted
    }

    #[inline]
    pub fn halt_reason(&self) -> Option<&str> {
        self.state.halt_reason.as_deref()
    }

    /// Net PnL (`realized - fees`) booked by earlier process runs. Seed the in-memory
    /// `HardRiskGuard` with it so its pre-trade loss check sees the whole experiment.
    #[inline]
    pub fn carried_net_pnl_e8(&self) -> i128 {
        self.carried_realized_pnl_e8
            .saturating_sub(self.carried_fees_e8)
    }

    /// Startup gate: `Err(Halted)` if this experiment already breached its cap.
    pub fn ensure_can_trade(&self) -> Result<(), ExperimentLatchError> {
        match &self.state.halt_reason {
            Some(reason) if self.state.halted => Err(ExperimentLatchError::Halted {
                experiment_id: self.state.experiment_id.clone(),
                reason: reason.clone(),
            }),
            _ => Ok(()),
        }
    }

    /// Records the current run's ledger totals (`realized` before fees, `fees`, `unrealized`),
    /// re-evaluates the cap, and persists.
    pub fn record_ledger_pnl(
        &mut self,
        run_realized_pnl_e8: i128,
        run_fees_e8: i128,
        run_unrealized_pnl_e8: i128,
    ) -> Result<ExperimentLatchStatus, ExperimentLatchError> {
        self.apply_ledger(run_realized_pnl_e8, run_fees_e8, run_unrealized_pnl_e8);
        self.evaluate_and_persist()
    }

    /// Records exchange-reported account equity (e.g. HL `marginSummary.accountValue`), latching
    /// HALT when `max(ledger_loss, start_equity - live_equity) >= max_experiment_loss_e8`.
    pub fn check_exchange_equity(
        &mut self,
        live_equity_e8: i128,
    ) -> Result<ExperimentLatchStatus, ExperimentLatchError> {
        self.state.latest_equity_e8 = Some(live_equity_e8);
        self.evaluate_and_persist()
    }

    /// Records the current run's ledger totals and, when given, exchange-reported equity, then
    /// evaluates the cap and persists ONCE, so one snapshot never needs two `fsync`s and a ledger
    /// update can never be written without the equity reading taken with it.
    pub fn record_pnl_and_equity(
        &mut self,
        run_realized_pnl_e8: i128,
        run_fees_e8: i128,
        run_unrealized_pnl_e8: i128,
        live_equity_e8: Option<i128>,
    ) -> Result<ExperimentLatchStatus, ExperimentLatchError> {
        self.apply_ledger(run_realized_pnl_e8, run_fees_e8, run_unrealized_pnl_e8);
        if let Some(equity) = live_equity_e8 {
            self.state.latest_equity_e8 = Some(equity);
        }
        self.evaluate_and_persist()
    }

    fn apply_ledger(
        &mut self,
        run_realized_pnl_e8: i128,
        run_fees_e8: i128,
        run_unrealized_pnl_e8: i128,
    ) {
        self.state.cumulative_realized_pnl_e8 = self
            .carried_realized_pnl_e8
            .saturating_add(run_realized_pnl_e8);
        self.state.cumulative_fees_e8 = self.carried_fees_e8.saturating_add(run_fees_e8);
        self.state.latest_unrealized_pnl_e8 = run_unrealized_pnl_e8;
    }

    /// Latches HALT with `reason` (the first reason is kept) and persists it.
    pub fn latch_halt(&mut self, reason: impl Into<String>) -> Result<(), ExperimentLatchError> {
        self.set_halted(reason.into());
        self.persist()
    }

    fn evaluate_and_persist(&mut self) -> Result<ExperimentLatchStatus, ExperimentLatchError> {
        let effective_loss_e8 = self.state.effective_loss_e8();
        if !self.state.halted && effective_loss_e8 >= self.state.max_experiment_loss_e8 as i128 {
            self.set_halted(format!(
                "experiment loss {effective_loss_e8} >= cap {} (ledger_loss={}, equity_loss={:?})",
                self.state.max_experiment_loss_e8,
                self.state.ledger_loss_e8(),
                self.state.equity_loss_e8()
            ));
        }
        self.persist()?;
        Ok(match &self.state.halt_reason {
            Some(reason) if self.state.halted => ExperimentLatchStatus::Halted {
                reason: reason.clone(),
            },
            _ => ExperimentLatchStatus::Trading { effective_loss_e8 },
        })
    }

    fn set_halted(&mut self, reason: String) {
        if self.state.halted {
            return;
        }
        error!(
            experiment_id = %self.state.experiment_id,
            reason = %reason,
            state_path = %self.path.display(),
            "experiment loss-cap latch HALTED (persisting; process must exit {RISK_HALT_EXIT_CODE})"
        );
        self.state.halted = true;
        self.state.halt_reason = Some(reason);
    }

    fn persist(&mut self) -> Result<(), ExperimentLatchError> {
        self.state.updated_utc_ms = now_utc_ms();
        if let Err(err) = write_state_atomic(&self.path, &self.state) {
            // The latch can no longer guarantee cross-restart safety: halt in memory too, so the
            // caller fails closed even if it ignores the error.
            self.set_halted(format!("experiment state persist failed: {err}"));
            return Err(err);
        }
        Ok(())
    }
}

fn parse_state(path: &Path, bytes: &[u8]) -> Result<ExperimentRiskState, ExperimentLatchError> {
    let corrupt = |reason: String| ExperimentLatchError::Corrupt {
        path: path.display().to_string(),
        reason,
    };
    let state: ExperimentRiskState =
        serde_json::from_slice(bytes).map_err(|e| corrupt(format!("invalid JSON: {e}")))?;
    if state.schema_version != STATE_SCHEMA_VERSION {
        return Err(corrupt(format!(
            "unsupported schema_version {} (expected {STATE_SCHEMA_VERSION})",
            state.schema_version
        )));
    }
    if state.start_equity_e8 <= 0 {
        return Err(corrupt(format!(
            "start_equity_e8 must be > 0, got {}",
            state.start_equity_e8
        )));
    }
    match (state.halted, state.halt_reason.as_deref()) {
        (true, Some(reason)) if !reason.is_empty() => {}
        (false, None) => {}
        (halted, reason) => {
            return Err(corrupt(format!(
                "inconsistent halt fields (halted={halted}, halt_reason={reason:?})"
            )));
        }
    }
    Ok(state)
}

/// Opens (creating if needed, mode `0600`) `<state_path>.lock` and takes an exclusive
/// non-blocking advisory lock on it. The lock file is never renamed or deleted, so every process
/// opening the same experiment contends on the same inode; the OS drops the lock when the file
/// handle closes (latch dropped, process exit, or crash).
fn acquire_experiment_lock(state_path: &Path) -> Result<File, ExperimentLatchError> {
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
    let file = opts
        .open(&lock_path)
        .map_err(|source| ExperimentLatchError::Io {
            path: lock_path.display().to_string(),
            op: "open lock file",
            source,
        })?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(fs::TryLockError::WouldBlock) => Err(ExperimentLatchError::Locked {
            lock_path: lock_path.display().to_string(),
        }),
        Err(fs::TryLockError::Error(source)) => Err(ExperimentLatchError::Io {
            path: lock_path.display().to_string(),
            op: "lock",
            source,
        }),
    }
}

/// Writes `state` to `path` atomically: `<path>.<pid>.<seq>.tmp` (mode `0600`) -> `fsync` ->
/// `rename` -> `fsync(parent dir)`, so a crash leaves either the old or the new complete file.
/// The PID + per-process sequence makes every temp name unique, so two writers can never
/// truncate each other's temp file even if the advisory lock were bypassed.
fn write_state_atomic(
    path: &Path,
    state: &ExperimentRiskState,
) -> Result<(), ExperimentLatchError> {
    let io_err = |op: &'static str, source: std::io::Error| ExperimentLatchError::Io {
        path: path.display().to_string(),
        op,
        source,
    };
    let bytes = serde_json::to_vec_pretty(state).map_err(|e| ExperimentLatchError::Corrupt {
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
    let mut file = opts.open(&tmp_path).map_err(|e| io_err("create tmp", e))?;
    file.write_all(&bytes).map_err(|e| io_err("write tmp", e))?;
    file.write_all(b"\n").map_err(|e| io_err("write tmp", e))?;
    file.sync_all().map_err(|e| io_err("fsync tmp", e))?;
    drop(file);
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
